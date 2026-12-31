//! The leader goes away at each point of a mutation, and the client asks on. The operation is
//! decided once, its rows are there once, and the caller is told what its record says. Also when
//! what was sent to the old leader is applied only later.
use super::silent_coordinator::{CALLER, Kind, Operation, client_at, holder_of_append};
use super::snapshot_catch_up::elect_source;
use super::*;
use crate::client::{TableWriteRequest, WendelonClient};
use crate::consensus::decisions::DecisionResult;
use crate::network::data_server::child_writes::PauseStage;
use crate::network::decision_proposals::{ForwardedDecision, ForwardedHold};
use crate::schema::{ClientWriteId, WriteResponseMeta};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const ENDS_WITHIN: Duration = Duration::from_secs(30);

/// Where the coordinator is, a node that does not lead, when the leader is closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Closed {
	BeforeReserve,
	AfterReserve,
	BeforeFinalize,
}

/// What the leader has and has not answered when another one takes over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unanswered {
	/// It leads again and applies the Reserve, after a lookup has said that there is no record.
	ReserveAppliedLate,
	ReserveNeverApplied,
	/// Another Finalize has decided when it is applied.
	FinalizeAppliedLate,
}

/// The mutations that a client sends by itself, and a CTAS chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum What {
	Of(Kind),
	DeleteOfNothing,
	Chunk,
}

pub(super) struct Case {
	pub(super) cluster: Cluster,
	pub(super) leader: u32,
	pub(super) descriptor: TableSchemaDescriptor,
	what: What,
	/// Every row that should be there.
	expected: Vec<(i64, &'static str)>,
	next_row: i64,
}

/// One operation, ready to be sent to `holder`.
pub(super) struct Ready {
	pub(super) operation: Arc<Operation>,
	client: Arc<WendelonClient>,
	pub(super) holder: u32,
}

impl Case {
	pub(super) async fn start(what: What) -> Self {
		Self::start_in(what, Cluster::start()).await
	}

	/// For a test that changes leaders. No leader renews a lease meanwhile. One that ended would
	/// have its range taken over, and the write refused: true, but not what is asked there.
	pub(super) async fn start_with_long_leases(what: What) -> Self {
		let start = Cluster::start_with(|_, config| {
			config.data_ring_lease_ttl = Duration::from_secs(30);
			None
		});
		Self::start_in(what, start).await
	}

	async fn start_in(what: What, start: impl std::future::Future<Output = Cluster>) -> Self {
		let (cluster, leader, descriptor) = match what {
			What::Of(Kind::Append) => super::append_only::append_only_cluster_with(start).await,
			What::Chunk => {
				let (cluster, leader, _) = ready_with(start).await;
				(cluster, leader, super::ctas::target(0x91, "across_leaders"))
			}
			_ => ready_with(start).await,
		};
		if what != What::Chunk {
			until_settled(&cluster, &descriptor).await;
		}
		Self {
			cluster,
			leader,
			descriptor,
			what,
			expected: Vec::new(),
			next_row: 1,
		}
	}

	pub(super) async fn prepare(&mut self) -> Ready {
		let row = self.next_row;
		self.next_row += 1;
		let off = NODES.into_iter().find(|id| *id != self.leader).unwrap();
		let (cluster, descriptor) = (&self.cluster, &self.descriptor);
		let literal = |kind, row, id| Operation {
			kind,
			descriptor: descriptor.clone(),
			row,
			id,
			fence: None,
			within: CALLER,
		};
		let (operation, holder) = match self.what {
			What::Of(Kind::Append) => {
				let (client, _) = client_at(cluster, off);
				let kind = Kind::Append;
				let one = Operation::prepared(kind, cluster, &client, descriptor, row, off).await;
				(one, off)
			}
			What::Of(kind) => {
				let (row, holder) = row_off_the_leader(cluster, self.leader, descriptor, row).await;
				self.next_row = row + 1;
				let (client, _) = client_at(cluster, holder);
				let one =
					Operation::prepared(kind, cluster, &client, descriptor, row, holder).await;
				(one, holder)
			}
			What::DeleteOfNothing => {
				let (row, holder) = row_off_the_leader(cluster, self.leader, descriptor, row).await;
				self.next_row = row + 1;
				let id = write_meta(descriptor, 1, uuid_v7()).parent_write_id;
				(literal(Kind::Delete, row, id), holder)
			}
			What::Chunk => {
				let (id, holder) = self.begin_a_chunk(row).await;
				(literal(Kind::Append, row, id), holder)
			}
		};
		match self.what {
			What::Of(Kind::Delete) | What::DeleteOfNothing => {}
			_ => self.expected.push((operation.row, "new")),
		}
		Ready {
			client: client_at(&self.cluster, holder).0,
			operation: Arc::new(operation),
			holder,
		}
	}

	/// A chain with one chunk of one row whose range a node other than the leader has.
	async fn begin_a_chunk(&self, row: i64) -> (ClientWriteId, u32) {
		for _ in 0..200 {
			let op = uuid_v7();
			let mut meta = super::ctas::chunk_meta_at(&self.descriptor, op, 1);
			meta.row_count = crate::schema::encode_table_write_row_count(1).unwrap();
			let holder =
				holder_of_append(&self.cluster, self.leader, &self.descriptor, &meta).await;
			if holder == self.leader {
				continue;
			}
			let begin = super::ctas::begin_chunks_in(
				TenantId::ZERO,
				&self.descriptor,
				op,
				&[&[(row, "new")]],
			);
			let begun = super::ctas::ctas_command(&self.cluster, self.leader, &begin).await;
			let begun = super::ctas::decided(begun, "Begin");
			assert!(
				matches!(begun, DecisionResult::CtasBegun { .. }),
				"{begun:?}"
			);
			return (meta.parent_write_id, holder);
		}
		panic!("every chunk's first row is the leader's");
	}

	pub(super) fn send(&self, ready: &Ready) -> tokio::task::JoinHandle<WriteResponseMeta> {
		let (operation, client) = (ready.operation.clone(), ready.client.clone());
		let chunk = self.what == What::Chunk;
		tokio::spawn(async move {
			if !chunk {
				return operation.send(&client).await;
			}
			let mut meta = super::ctas::chunk_meta_at(
				&operation.descriptor,
				operation.id.client_uuid,
				operation.id.sequence_no,
			);
			meta.row_count = crate::schema::encode_table_write_row_count(1).unwrap();
			let request = TableWriteRequest {
				meta,
				descriptor: operation.descriptor.clone(),
				payload: named_rows(&operation.descriptor, &[(operation.row, "new")]),
				deadline: Some(Instant::now() + CALLER),
			};
			let credential = crate::client::core::CtasChunkCredential {
				op: operation.id.client_uuid,
				secret: super::ctas::SECRET,
			};
			let answer = client.ctas_chunk_write(request, credential).await;
			answer.unwrap().response.write
		})
	}

	/// The records that say it deleted nothing.
	async fn noops_of(&self, ready: &Ready) -> usize {
		let uuid = ready.operation.id.client_uuid;
		self.cluster
			.node(self.cluster.leader().await)
			.state_machine
			.read_state(move |state| {
				let noops = state.decisions.as_ref().unwrap().noops().values();
				noops
					.filter(|noop| noop.body.key.client_uuid == uuid)
					.count()
			})
			.await
	}

	pub(super) async fn is_recorded(&self, ready: &Ready) -> bool {
		self.noops_of(ready).await > 0 || ready.operation.record(&self.cluster).await.is_some()
	}

	/// Committed, as its one record says, within the time.
	pub(super) async fn decided_once(&self, ready: &Ready, answer: &WriteResponseMeta, at: &str) {
		let what = format!("{:?}, {at}", self.what);
		assert_eq!(answer.status, WriteStatus::OK, "{what}: {answer:?}");
		let record = ready.operation.record(&self.cluster).await;
		if self.what == What::DeleteOfNothing {
			assert_eq!(self.noops_of(ready).await, 1, "{what}");
			assert!(record.is_none(), "{what}: {record:?}");
			return;
		}
		let record = record.unwrap_or_else(|| panic!("{what}: no record"));
		assert!(
			matches!(record.status, ParentStatus::Accepted { .. }),
			"{what}: {:?}",
			record.status
		);
		assert_eq!(answer.commit_hlc, record.claim.commit_hlc, "{what}");
	}

	async fn rows_are_there_once(&self, ready: &Ready, at: &str) {
		let what = format!("{:?}, {at}", self.what);
		let (cluster, descriptor) = (&self.cluster, &self.descriptor);
		match self.what {
			What::Chunk => {
				let leader = cluster.leader().await;
				let op = ready.operation.id.client_uuid;
				super::ctas::publish_as_owner(cluster, leader, op).await;
				super::ctas::read_multiset_everywhere(cluster, descriptor, &self.expected, &what)
					.await;
			}
			What::Of(Kind::Append) => {
				super::ctas::read_multiset_everywhere(cluster, descriptor, &self.expected, &what)
					.await;
			}
			_ => {
				let rows = self.expected.iter();
				let expected: Expected = rows.map(|(row, value)| (*row, (*value).into())).collect();
				for node in NODES {
					let there = cluster.read_once_validated(node, descriptor).await;
					assert_eq!(there, expected, "{what}: at {node}");
				}
			}
		}
	}

	pub(super) async fn end(self) {
		for node in self.cluster.nodes {
			let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
		}
	}
}

async fn the_leader_is_closed(what: What) {
	for at in [
		Closed::BeforeReserve,
		Closed::AfterReserve,
		Closed::BeforeFinalize,
	] {
		let deletes = matches!(what, What::Of(Kind::Delete) | What::DeleteOfNothing);
		let stage = match at {
			Closed::BeforeReserve if deletes => PauseStage::DeleteAfterAbsent,
			Closed::BeforeReserve => PauseStage::AfterAbsent,
			// A delete goes on to its children without a stop, and one of nothing has none.
			Closed::AfterReserve if deletes => continue,
			Closed::AfterReserve => PauseStage::AfterReserve,
			Closed::BeforeFinalize if what == What::DeleteOfNothing => continue,
			Closed::BeforeFinalize => PauseStage::BeforeFinalize,
		};
		let mut case = Case::start_with_long_leases(what).await;
		let ready = case.prepare().await;
		let server = case.cluster.node(ready.holder).data_server.clone();
		let (reached, release) = server.pause_coordinator_for_test(stage);
		let sending = case.send(&ready);
		tokio::time::timeout(BOUND, reached.notified())
			.await
			.unwrap_or_else(|_| panic!("{what:?}, {at:?}: never held"));
		let gone = case.leader;
		case.cluster.close(gone).await;
		let began = Instant::now();
		release.notify_one();
		let answer = sending.await.unwrap();
		let took = began.elapsed();
		eprintln!(
			"across leaders: {what:?}, {at:?}: {:?} after {took:?}",
			answer.status
		);
		let told = format!("closed {at:?}");
		assert!(took < ENDS_WITHIN, "{what:?}, {told}: {took:?}");
		case.decided_once(&ready, &answer, &told).await;
		case.cluster.reopen(gone).await;
		case.rows_are_there_once(&ready, &told).await;
		case.end().await;
	}
}

async fn an_ask_of_the_old_leader_is_unanswered(what: What) {
	for at in [
		Unanswered::ReserveAppliedLate,
		Unanswered::ReserveNeverApplied,
		Unanswered::FinalizeAppliedLate,
	] {
		if at == Unanswered::FinalizeAppliedLate && what == What::DeleteOfNothing {
			continue;
		}
		let told = format!("{at:?}");
		let mut case = Case::start_with_long_leases(what).await;
		let ready = case.prepare().await;
		let (old, holder) = (case.leader, ready.holder);
		let next = NODES
			.into_iter()
			.find(|id| *id != old && *id != holder)
			.unwrap();
		let (reached, release, held) = (
			Arc::new(Notify::new()),
			Arc::new(Notify::new()),
			Arc::new(std::sync::Mutex::new(None)),
		);
		let finalize = at == Unanswered::FinalizeAppliedLate;
		let proposals = case.cluster.node(old).data_server.clone();
		proposals
			.decision_proposals_for_test()
			.hold_forwarded_for_test(ForwardedHold {
				sender: holder,
				matches: if finalize {
					|request| matches!(request, ForwardedDecision::Finalize { .. })
				} else {
					|request| {
						matches!(
							request,
							ForwardedDecision::Reserve { .. }
								| ForwardedDecision::RecordNoop { .. }
						)
					}
				},
				reached: reached.clone(),
				release: release.clone(),
				held: held.clone(),
			});
		let sending = case.send(&ready);
		tokio::time::timeout(BOUND, reached.notified())
			.await
			.unwrap_or_else(|_| panic!("{what:?}, {told}: never held"));
		let late = at == Unanswered::ReserveAppliedLate;
		let coordinator = case.cluster.node(holder).data_server.clone();
		// The next look finds no record, and is held there.
		let again = late.then(|| {
			coordinator.pause_coordinator_for_test(match what {
				What::Of(Kind::Delete) | What::DeleteOfNothing => PauseStage::DeleteAfterAbsent,
				_ => PauseStage::AfterAbsent,
			})
		});
		elect_source(&case.cluster, next).await;
		let began = Instant::now();
		// Past here an ask of the old leader is not waited for any longer.
		if let Some((looked, go_on)) = again {
			tokio::time::timeout(BOUND, looked.notified())
				.await
				.unwrap_or_else(|_| panic!("{what:?}, {told}: never looked again"));
			assert!(!case.is_recorded(&ready).await, "premise");
			elect_source(&case.cluster, old).await;
			release.notify_one();
			let deadline = Instant::now() + BOUND;
			while !case.is_recorded(&ready).await {
				assert!(
					Instant::now() < deadline,
					"{what:?}, {told}: never applied late"
				);
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
			go_on.notify_one();
		}
		let answer = sending.await.unwrap();
		let took = began.elapsed();
		eprintln!(
			"across leaders: {what:?}, {told}: {:?} after {took:?}",
			answer.status
		);
		assert!(took < ENDS_WITHIN, "{what:?}, {told}: {took:?}");
		assert!(held.lock().unwrap().is_some(), "{told}: premise");
		case.decided_once(&ready, &answer, &told).await;
		if !late {
			// The old leader goes on with it: as a follower, or leading again.
			if finalize {
				elect_source(&case.cluster, old).await;
			}
			release.notify_one();
			tokio::time::sleep(Duration::from_millis(300)).await;
			let after = format!("{told}, after it went on");
			case.decided_once(&ready, &answer, &after).await;
		}
		case.rows_are_there_once(&ready, &told).await;
		case.end().await;
	}
}

macro_rules! each {
	($($closed:ident $unanswered:ident $what:expr;)*) => {$(
		#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
		async fn $closed() {
			the_leader_is_closed($what).await;
		}

		#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
		async fn $unanswered() {
			an_ask_of_the_old_leader_is_unanswered($what).await;
		}
	)*};
}

each! {
	an_insert_whose_leader_is_closed an_insert_whose_leader_is_replaced What::Of(Kind::Insert);
	an_append_whose_leader_is_closed an_append_whose_leader_is_replaced What::Of(Kind::Append);
	an_update_whose_leader_is_closed an_update_whose_leader_is_replaced What::Of(Kind::Update);
	a_delete_whose_leader_is_closed a_delete_whose_leader_is_replaced What::Of(Kind::Delete);
	a_delete_of_nothing_whose_leader_is_closed a_delete_of_nothing_whose_leader_is_replaced
		What::DeleteOfNothing;
	a_ctas_chunk_whose_leader_is_closed a_ctas_chunk_whose_leader_is_replaced What::Chunk;
}
