//! What ends a mutation while its client asks on: its table is dropped, its identity becomes too
//! old for a new record, or the node that has its range comes back.
use super::decided_across_leaders::{Case, Ready, What};
use super::silent_coordinator::{CALLER, Kind, client_at};
use super::snapshot_catch_up::elect_source;
use super::*;
use crate::client::TableWriteRequest;
use crate::consensus::{TableDropPrepareRequest, WendelonRequest, WendelonResponse};
use crate::integration::compute::DropOperationId;
use crate::network::data_server::child_writes::PauseStage;
use crate::network::decision_proposals::{ForwardedDecision, ForwardedHold};
use crate::schema::WriteResponseMeta;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Well below its caller's time.
const AT_ONCE: Duration = Duration::from_secs(5);

async fn drop_table(cluster: &Cluster, descriptor: &TableSchemaDescriptor) {
	let drop_id = DropOperationId {
		tenant_id: TenantId::ZERO,
		table_object_id: descriptor.table_object_id,
		schema_generation: SchemaGeneration::new(descriptor.schema_generation),
	};
	let prepare = TableDropPrepareRequest::current(drop_id, drop_id.schema_generation);
	let prepared = cluster
		.node(cluster.leader().await)
		.raft
		.client_write(WendelonRequest::TableDropPrepare(prepare))
		.await
		.unwrap();
	assert!(matches!(prepared.data, WendelonResponse::Success));
}

fn absent_stage(what: What) -> PauseStage {
	match what {
		What::Of(Kind::Delete) | What::DeleteOfNothing => PauseStage::DeleteAfterAbsent,
		_ => PauseStage::AfterAbsent,
	}
}

fn ends(answer: &WriteResponseMeta) -> (WriteStatus, MutationCommitKnowledge) {
	(answer.status, answer.mutation_commit_knowledge())
}

/// Its table is dropped while it is under way, before anything of it is reserved. Without a stall
/// before, the refusal is the answer; after one, an earlier ask may be on record, so the same
/// refusal says "unknown". Either way the call ends at once.
async fn the_table_is_dropped(what: What, after_a_stall: bool) {
	let told = format!("{what:?}, after a stall: {after_a_stall}");
	let mut case = if after_a_stall {
		Case::start_with_long_leases(what).await
	} else {
		Case::start(what).await
	};
	let ready = case.prepare().await;
	let server = case.cluster.node(ready.holder).data_server.clone();
	let mut old_ask = None;
	let sending;
	let looked;
	if after_a_stall {
		let (reached, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
		let old = case.cluster.node(case.leader).data_server.clone();
		old.decision_proposals_for_test()
			.hold_forwarded_for_test(ForwardedHold {
				sender: ready.holder,
				matches: |request| {
					matches!(
						request,
						ForwardedDecision::Reserve { .. } | ForwardedDecision::RecordNoop { .. }
					)
				},
				reached: reached.clone(),
				release: release.clone(),
				held: Arc::default(),
			});
		sending = case.send(&ready);
		tokio::time::timeout(BOUND, reached.notified())
			.await
			.unwrap_or_else(|_| panic!("{told}: never sent"));
		// The coordinator looks again once another node leads.
		looked = server.pause_coordinator_for_test(absent_stage(what));
		let next = NODES
			.into_iter()
			.find(|id| *id != case.leader && *id != ready.holder);
		elect_source(&case.cluster, next.unwrap()).await;
		old_ask = Some(release);
	} else {
		looked = server.pause_coordinator_for_test(absent_stage(what));
		sending = case.send(&ready);
	}
	tokio::time::timeout(BOUND, looked.0.notified())
		.await
		.unwrap_or_else(|_| panic!("{told}: never looked"));
	drop_table(&case.cluster, &case.descriptor).await;
	let began = Instant::now();
	looked.1.notify_one();
	let answer = sending.await.unwrap();
	let took = began.elapsed();
	eprintln!("ends: {told}: {:?} after {took:?}", ends(&answer));
	assert!(took < AT_ONCE, "{told}: {took:?}");
	if after_a_stall {
		assert_eq!(
			ends(&answer),
			(
				WriteStatus::WRITE_STALLED,
				MutationCommitKnowledge::INDETERMINATE
			),
			"{told}"
		);
	} else {
		assert_eq!(answer.status, WriteStatus::INTERNAL_ERROR, "{told}");
	}
	if let Some(release) = old_ask {
		release.notify_one();
		tokio::time::sleep(Duration::from_millis(300)).await;
	}
	assert!(!case.is_recorded(&ready).await, "{told}: refused");
	case.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_table_dropped_before_the_reserve_ends_the_call() {
	for what in [
		What::Of(Kind::Insert),
		What::Of(Kind::Update),
		What::Of(Kind::Delete),
		What::DeleteOfNothing,
	] {
		the_table_is_dropped(what, false).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_table_dropped_while_a_call_asks_on_ends_it() {
	for what in [
		What::Of(Kind::Insert),
		What::Of(Kind::Update),
		What::Of(Kind::Delete),
		What::DeleteOfNothing,
	] {
		the_table_is_dropped(what, true).await;
	}
}

/// An UPDATE whose fence was taken before the drop, sent after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn an_update_sent_after_the_drop_is_refused_at_once() {
	let mut case = Case::start(What::Of(Kind::Update)).await;
	let Ready {
		operation, holder, ..
	} = case.prepare().await;
	let (client, way) = client_at(&case.cluster, holder);
	drop_table(&case.cluster, &case.descriptor).await;
	let answer = operation.send(&client).await;
	assert_eq!(answer.status, WriteStatus::INTERNAL_ERROR, "{answer:?}");
	assert_eq!(*way.asked.lock().unwrap(), [holder]);
	case.end().await;
}

/// The identity becomes too old for a new record while the call is under way. What is not
/// recorded can no longer be, and the call ends unknown; what is, is decided as ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn an_identity_that_becomes_too_old_ends_the_call_or_is_decided() {
	for kind in [Kind::Insert, Kind::Update, Kind::Delete] {
		for reserved in [false, true] {
			let told = format!("{kind:?}, reserved: {reserved}");
			let mut case = Case::start(What::Of(kind)).await;
			// The jump of the clock is also past the time after which a write that is still
			// reserved is refused, and past every lease. Neither is asked here.
			for id in NODES {
				let server = &case.cluster.node(id).data_server;
				let proposals = server.decision_proposals_for_test();
				proposals.settle_paused.store(true, Ordering::Release);
				let peer = server.decision_peer_for_test();
				peer.pause_takeover.store(true, Ordering::Release);
			}
			let ready = case.prepare().await;
			let stage = match (reserved, kind) {
				(false, _) => absent_stage(What::Of(kind)),
				(true, Kind::Delete) => PauseStage::BeforeFinalize,
				(true, _) => PauseStage::AfterReserve,
			};
			let server = case.cluster.node(ready.holder).data_server.clone();
			let (reached, release) = server.pause_coordinator_for_test(stage);
			let sending = case.send(&ready);
			tokio::time::timeout(BOUND, reached.notified())
				.await
				.unwrap_or_else(|_| panic!("{told}: never held"));
			let issued = crate::schema::uuid_v7_unix_millis(ready.operation.id.client_uuid);
			jump_floor(&case.cluster, issued.expect("a version 7 id")).await;
			let began = Instant::now();
			release.notify_one();
			let answer = sending.await.unwrap();
			let took = began.elapsed();
			eprintln!("ends: too old, {told}: {:?} after {took:?}", ends(&answer));
			assert!(took < AT_ONCE, "{told}: {took:?}");
			if reserved {
				case.decided_once(&ready, &answer, "too old").await;
			} else {
				assert_eq!(
					ends(&answer),
					(
						WriteStatus::WRITE_OPERATION_EXPIRED,
						MutationCommitKnowledge::INDETERMINATE
					),
					"{told}"
				);
				assert!(!case.is_recorded(&ready).await, "{told}");
			}
			case.end().await;
		}
	}
}

/// Its range's holder is closed and opened again within its lease. The writes that were sent
/// while it was away find it.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn writes_to_a_holder_that_comes_back_commit() {
	let (mut cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let (row, holder) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
	let (client, _) = client_at(&cluster, holder);
	cluster.close(holder).await;
	let mut writes = Vec::new();
	for (n, id) in [row, row + 1_000, row + 2_000].into_iter().enumerate() {
		let (client, descriptor) = (client.clone(), descriptor.clone());
		writes.push(tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(100 * n as u64)).await;
			let request = TableWriteRequest {
				meta: write_meta(&descriptor, 1, uuid_v7()),
				payload: named_rows(&descriptor, &[(id, "x")]),
				descriptor,
				deadline: Some(Instant::now() + CALLER),
			};
			let write = client.table_write(request).await.unwrap().response.write;
			(id, write)
		}));
	}
	tokio::time::sleep(Duration::from_millis(300)).await;
	cluster.reopen(holder).await;
	let began = Instant::now();
	let mut expected = Expected::new();
	for write in writes {
		let (id, write) = write.await.unwrap();
		assert_eq!(write.status, WriteStatus::OK, "row {id}: {write:?}");
		expected.insert(id, "x".to_owned());
	}
	eprintln!("ends: the holder came back: {:?}", began.elapsed());
	for node in NODES {
		let there = cluster.read_once_validated(node, &descriptor).await;
		assert_eq!(there, expected, "at {node}");
	}
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

async fn send_one(
	client: Arc<crate::client::WendelonClient>,
	descriptor: TableSchemaDescriptor,
	row: i64,
	within: Duration,
) -> WriteResponseMeta {
	let request = TableWriteRequest {
		meta: write_meta(&descriptor, 1, uuid_v7()),
		payload: named_rows(&descriptor, &[(row, "x")]),
		descriptor,
		deadline: Some(Instant::now() + within),
	};
	client.table_write(request).await.unwrap().response.write
}

/// A backup holds new writes. One sent meanwhile commits when the hold is over; one whose time is
/// over before says that it does not know.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_write_sent_during_a_backup_hold_waits_for_its_end() {
	let (cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let (client, way) = client_at(&cluster, leader);
	let hold = begin_hold_through_raft(&cluster, 0x391).await;
	let short = send_one(
		client.clone(),
		descriptor.clone(),
		1,
		Duration::from_secs(1),
	);
	let waits = tokio::spawn(send_one(client.clone(), descriptor.clone(), 2, CALLER));
	assert_eq!(
		ends(&short.await),
		(
			WriteStatus::WRITE_DEADLINE_EXCEEDED,
			MutationCommitKnowledge::INDETERMINATE
		)
	);
	if waits.is_finished() {
		panic!(
			"nothing is admitted during the hold: {:?}; asked {:?}",
			waits.await,
			way.asked.lock().unwrap()
		);
	}
	release_hold_through_raft(&cluster, hold).await;
	let began = Instant::now();
	let write = waits.await.unwrap();
	assert_eq!(write.status, WriteStatus::OK, "{write:?}");
	assert!(began.elapsed() < AT_ONCE, "{:?}", began.elapsed());
	let expected = Expected::from([(2, "x".to_owned())]);
	expect_everywhere(&cluster, &descriptor, &expected, "after the hold").await;
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

/// Nothing refuses a suspended tenant's write for good here (RT-4), so it is asked on. It commits
/// when the tenant is resumed; one whose time is over before says that it does not know.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_write_of_a_suspended_tenant_goes_on_when_it_is_resumed() {
	let (cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let (client, way) = client_at(&cluster, leader);
	let apply = async |request: WendelonRequest| {
		let leader = cluster.node(cluster.leader().await);
		let answer = leader.raft.client_write(request).await.unwrap().data;
		assert!(matches!(answer, WendelonResponse::Success));
	};
	apply(WendelonRequest::SuspendTenant(TenantId::ZERO)).await;
	let short = Duration::from_secs(1);
	let short = send_one(client.clone(), descriptor.clone(), 1, short);
	let waits = tokio::spawn(send_one(client.clone(), descriptor.clone(), 2, CALLER));
	assert_eq!(
		ends(&short.await),
		(
			WriteStatus::WRITE_DEADLINE_EXCEEDED,
			MutationCommitKnowledge::INDETERMINATE
		)
	);
	if waits.is_finished() {
		panic!(
			"a suspended tenant writes nothing: {:?}; asked {:?}",
			waits.await,
			way.asked.lock().unwrap()
		);
	}
	apply(WendelonRequest::ResumeTenant(TenantId::ZERO)).await;
	let began = Instant::now();
	let write = waits.await.unwrap();
	assert_eq!(write.status, WriteStatus::OK, "{write:?}");
	assert!(began.elapsed() < AT_ONCE, "{:?}", began.elapsed());
	let expected = Expected::from([(2, "x".to_owned())]);
	expect_everywhere(&cluster, &descriptor, &expected, "after it is resumed").await;
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

/// As many children as a claim can have, one row each.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_write_over_as_many_ranges_as_a_claim_can_have_commits() {
	let (cluster, _, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let most = crate::consensus::decisions::MAX_CHILDREN;
	let mut by_range = std::collections::BTreeMap::new();
	for id in 0..2_000 {
		let one = named_rows(&descriptor, &[(id, "x")]);
		let server = &cluster.node(NODES[0]).data_server;
		let lineage = server.lineage_for_test(TenantId::ZERO, &descriptor, &one);
		let (start, lineage) = lineage.await.expect("every position is leased");
		by_range.entry(start).or_insert((id, lineage.holder.id));
		if by_range.len() == most {
			break;
		}
	}
	assert_eq!(by_range.len(), most, "premise");
	let rows: Vec<(i64, &str)> = by_range.values().map(|(id, _)| (*id, "x")).collect();
	let (client, way) = client_at(&cluster, by_range.values().next().unwrap().1);
	let request = TableWriteRequest {
		meta: write_meta(&descriptor, rows.len(), uuid_v7()),
		payload: named_rows(&descriptor, &rows),
		descriptor: descriptor.clone(),
		deadline: Some(Instant::now() + CALLER),
	};
	let write = client.table_write(request).await.unwrap().response.write;
	assert_eq!(write.status, WriteStatus::OK, "{write:?}");
	eprintln!("ends: {most} ranges: asked {:?}", way.asked.lock().unwrap());
	let expected = rows.iter().map(|(id, v)| (*id, (*v).to_owned())).collect();
	expect_everywhere(&cluster, &descriptor, &expected, "every range's row").await;
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}
