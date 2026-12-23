//! Wendelon ADR 0739: a Reserved parent is settled by its recorded coordinator a grace
//! period after its reservation. Production paths only: the public client, the coordinator,
//! the maintenance loop's Settle step, forwarding and the reducer, on the cluster's
//! controlled wall clock (ADR 0110). The stranding fault is the store's own retirement fence
//! (`raise_retirement_fence_for_test`), raised so that a write's attempts end exhausted and
//! INDETERMINATE, then cleared. No decision state is injected.

use super::one_voter::{one_voter, until_settled as one_voter_settled};
use super::time_advance::{Record, advance_to};
use super::*;
use crate::client::{
	ClusterPeerWire, ClusterStatusWire, StaticTopologySource, TableWriteRequest, WendelonClient,
	WendelonClientConfig,
};
use crate::consensus::decisions::{
	DecisionCommand, Lookup, PARENT_SETTLEMENT_GRACE_MS, ParentRecord, RefusalCause,
};
use crate::network::transport::{
	NodeRole, NodeRoleSet, TransportProvider, TransportTier, TransportTierSet,
};
use crate::node::test_time::TestTime;
use crate::schema::SlabId;
use std::collections::BTreeSet;
use std::time::Duration;

/// The whole real budget for one advance of the controlled clock past a threshold.
const ADVANCE_BOUND: Duration = Duration::from_secs(600);
/// The retention window of the controls that observe a cut pass a settled parent.
const CUT_WINDOW: Duration = Duration::from_secs(15);
/// The fence that strands a write.
fn fence() -> SlabId {
	SlabId::new(0x7739)
}

/// A one-voter store on `time`, with the shared fixture's table applied (the Disabled window).
async fn one_voter_on(time: &TestTime) -> (Cluster, u32, TableSchemaDescriptor) {
	one_voter_with(time, Duration::ZERO).await
}

/// As [`one_voter_on`], with retention `window`: a positive window lets a generation start
/// for its age and settlement triggers, so a cut can pass a parent that becomes terminal
/// without waiting for its key to retire (wendelon ADR 0121, ADR 0123).
async fn one_voter_with(
	time: &TestTime,
	window: Duration,
) -> (Cluster, u32, TableSchemaDescriptor) {
	let (dir, mut cfg) = one_voter();
	cfg.test_time = Some(time.clone());
	cfg.parent_decisions_retention_window = window;
	let id = cfg.node_id;
	let mut cluster = Cluster {
		nodes: Vec::new(),
		_dirs: vec![dir],
		network: Arc::new(SimulatedTransportNetwork::default()),
		configs: [(id, cfg)].into_iter().collect(),
	};
	cluster.reopen(id).await;
	let descriptor = descriptor();
	cluster
		.node(id)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&descriptor),
		))
		.await
		.unwrap();
	one_voter_settled(cluster.node(id), Some(descriptor.table_object_id)).await;
	(cluster, id, descriptor)
}

/// The public client, as node 99 of the cluster's network, knowing `peers` with `enter`
/// believed to lead.
fn public_client(cluster: &Cluster, peers: &[u32], enter: u32) -> Arc<WendelonClient> {
	let tier = TransportTier::QuicIoUring;
	let status = ClusterStatusWire {
		epoch: cluster.node(enter).ring.current_epoch(),
		leader: Some(enter),
		replication_factor: peers.len() as u32,
		peers: peers
			.iter()
			.map(|node_id| ClusterPeerWire {
				node_id: *node_id,
				address: address(*node_id),
				tier_bits: TransportTierSet::empty().with(tier).as_u8(),
				role_bits: NodeRoleSet::empty().with(NodeRole::Data).as_u8(),
				capability_bits: 0,
			})
			.collect(),
	};
	let provider: Arc<dyn TransportProvider> = Arc::new(SimulatedTransportProvider::new(
		crate::schema::NodeId {
			id: 99,
			_reserved: 0,
		},
		cluster.network.clone(),
		crate::network::pool::BufPool::new(64, 1024 * 1024),
		tier,
	));
	WendelonClient::new(WendelonClientConfig {
		local_tiers: TransportTierSet::empty().with(tier),
		providers: [(tier, provider)].into(),
		bootstrap: status.clone(),
		topology: Arc::new(StaticTopologySource::new(status)),
		pool_max_retained: 64,
		pool_max_cap_bytes: 1024 * 1024,
	})
}

/// One public `table_write` call: its answer.
async fn client_write(
	client: &WendelonClient,
	descriptor: &TableSchemaDescriptor,
	meta: TableWriteRequestMeta,
	ids: &[i64],
) -> crate::schema::WriteResponseMeta {
	tokio::time::timeout(
		BOUND,
		client.table_write(TableWriteRequest {
			meta,
			payload: rows(descriptor, ids),
			descriptor: descriptor.clone(),
			deadline: None,
		}),
	)
	.await
	.expect("the call returns")
	.unwrap()
	.response
	.write
}

/// The applied lookup of `key` at `node` (its record, or its receipt once erased).
async fn lookup_at(cluster: &Cluster, node: u32, key: ParentKey) -> Option<Lookup> {
	let digest = record_digest(cluster, node, key).await;
	cluster
		.node(node)
		.state_machine
		.read_state(move |state| {
			let decisions = state.decisions.as_ref()?;
			Some(crate::consensus::decisions::lookup_parent(
				decisions, &key, &digest?,
			))
		})
		.await
}

/// The request digest `key` is recorded under at `node`, read from its key entry.
async fn record_digest(cluster: &Cluster, node: u32, key: ParentKey) -> Option<[u8; 32]> {
	cluster
		.node(node)
		.state_machine
		.read_state(move |state| {
			state
				.decisions
				.as_ref()?
				.key_entry_for_test(&key)
				.map(|entry| entry.request_digest)
		})
		.await
}

/// The terminal status `key` has at `node`, from its record or its settled receipt.
async fn terminal_at(
	cluster: &Cluster,
	node: u32,
	key: ParentKey,
) -> Option<crate::consensus::decisions::ParentStatus> {
	match lookup_at(cluster, node, key).await? {
		Lookup::Recorded { record } if record.status.is_terminal() => Some(record.status),
		Lookup::Settled {
			reservation,
			settlement,
		} => Some(settlement.status(reservation)),
		_ => None,
	}
}

/// Polls until `key` is terminal at `node`, within `bound`.
async fn until_terminal(
	cluster: &Cluster,
	node: u32,
	key: ParentKey,
	bound: Duration,
) -> crate::consensus::decisions::ParentStatus {
	let deadline = tokio::time::Instant::now() + bound;
	loop {
		if let Some(status) = terminal_at(cluster, node, key).await {
			return status;
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"{key:?} never became terminal"
		);
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
}

/// Strands one write of `ids` under a fresh identity through the public client: the store's
/// retirement fence stands for every attempt, so each stalls; the client's own exhaustion
/// answers WRITE_ATTEMPTS_EXHAUSTED + INDETERMINATE. The fence is then cleared. Returns the
/// identity's request and its binding Reserved record.
async fn strand(
	cluster: &Cluster,
	node: u32,
	client: &WendelonClient,
	descriptor: &TableSchemaDescriptor,
	meta: TableWriteRequestMeta,
	ids: &[i64],
) -> ParentRecord {
	let slab = cluster.node(node).slab.clone();
	slab.raise_retirement_fence_for_test(fence());
	let answer = client_write(client, descriptor, meta, ids).await;
	slab.clear_retirement_fence_for_test(fence());
	assert_eq!(
		answer.status,
		WriteStatus::WRITE_ATTEMPTS_EXHAUSTED,
		"{answer:?}"
	);
	assert_eq!(
		answer.mutation_commit_knowledge(),
		MutationCommitKnowledge::INDETERMINATE,
		"{answer:?}"
	);
	let record = record_of(cluster, key_of(descriptor, &meta))
		.await
		.expect("the exhausted identity is recorded");
	assert_eq!(
		record.status,
		crate::consensus::decisions::ParentStatus::Reserved
	);
	record
}

/// Advances the controlled clock to `target_ms` in restored steps, `full` being every Full
/// member.
async fn advance(cluster: &Cluster, time: &TestTime, full: &BTreeSet<u32>, target_ms: u64) {
	let mut record = Record::default();
	advance_to(
		cluster,
		time,
		full,
		target_ms,
		tokio::time::Instant::now() + ADVANCE_BOUND,
		&mut record,
	)
	.await
	.unwrap_or_else(|why| panic!("the clock did not advance: {why}; {record:?}"));
}

/// The leader's applied decision clock, certified cut and blocking point below its applied
/// index.
async fn cut_view(cluster: &Cluster, node: u32) -> (u64, u64, u64, Option<u64>) {
	cluster
		.node(node)
		.state_machine
		.read_state(|state| {
			let decisions = state.decisions.as_ref().unwrap();
			let applied = state.last_applied_log_id.map_or(0, |id| id.index);
			(
				decisions.clock_ms(),
				decisions.generations().fr(),
				decisions.generations().current_gid(),
				crate::consensus::decisions::generations::blocking_point_for_test(
					state,
					applied.saturating_sub(1),
				),
			)
		})
		.await
}

async fn shut_down_on(mut cluster: Cluster, time: &TestTime) {
	for node in cluster.nodes.drain(..) {
		let id = node.local_node.id;
		tokio::time::timeout(Duration::from_secs(30), node.shutdown())
			.await
			.unwrap_or_else(|_| panic!("node {id} did not shut down within its bound"))
			.unwrap_or_else(|error| panic!("node {id} shutdown: {error}"));
	}
	assert!(
		time.abort.latched().is_empty(),
		"{:?}",
		time.abort.latched()
	);
}

/// Control 1, the deterministic reproduction (one voter). A table write `k` is stranded at
/// `R` with no later submission. Before `T` its parent is Reserved at `R`, its coordinator
/// lineage open and renewing, and the cut held at `R - 1`. After `T` it is
/// `Refused(D, GraceElapsed)` with `D > R`, applied from a `SettleReserved` and nothing else
/// naming `k`; a later certified cut passes `R` and the next generation commits. Afterwards
/// an identical retry answers KNOWN_NOT_COMMITTED, the table query WRITE_REFUSED +
/// KNOWN_NOT_COMMITTED, no row of `k` is visible, and a new identity with the same rows
/// commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stranded_write_is_settled_after_its_grace_and_the_cut_passes_it() {
	let time = TestTime::new();
	let (cluster, node, descriptor) = one_voter_with(&time, CUT_WINDOW).await;
	let client = public_client(&cluster, &[node], node);
	let ids = [7_391_i64, 7_392];
	let meta = write_meta(&descriptor, ids.len(), uuid_v7_at(time.clock.now_ms()));
	let key = key_of(&descriptor, &meta);
	let record = strand(&cluster, node, &client, &descriptor, meta, &ids).await;
	let r = record.rsv;
	// The applied index when the call ended exhausted: every later entry naming `k` is checked.
	let exhausted_at = cluster
		.node(node)
		.state_machine
		.read_state(|state| state.last_applied_log_id.map_or(0, |id| id.index))
		.await;
	let threshold = record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS;
	// Before `T`: Reserved at R, the coordinator lineage open, the cut held at R - 1.
	let coordinator = record.claim.children[usize::from(record.claim.coordinator)].clone();
	let open = cluster
		.node(node)
		.state_machine
		.read_state(move |state| {
			crate::consensus::decisions::lineage_is_open(
				state,
				coordinator.lineage,
				coordinator.holder,
			)
		})
		.await;
	assert!(open, "the coordinator lineage is open");
	let (_, fr, _, blocking) = cut_view(&cluster, node).await;
	assert!(fr < r, "the certified cut {fr} is below R {r}");
	assert_eq!(blocking, Some(r), "R holds the closed cut at R - 1");
	// Advance to just below `T`: still Reserved, and the cut still held.
	let full: BTreeSet<u32> = [node].into();
	advance(&cluster, &time, &full, threshold - 5_000).await;
	tokio::time::sleep(Duration::from_secs(2)).await;
	assert_eq!(
		terminal_at(&cluster, node, key).await,
		None,
		"nothing settles before T"
	);
	let (clock, fr, _, blocking) = cut_view(&cluster, node).await;
	assert!(clock < threshold);
	assert!(
		fr < r && blocking == Some(r),
		"the cut is still held at R - 1"
	);
	// The renewal kept the lineage: the same generation, still open, at a later time.
	let open = cluster
		.node(node)
		.state_machine
		.read_state(move |state| {
			crate::consensus::decisions::lineage_is_open(
				state,
				coordinator.lineage,
				coordinator.holder,
			)
		})
		.await;
	assert!(open, "the coordinator lineage stayed open and renewing");
	// Past `T`: the coordinator's Settle step concludes it.
	advance(&cluster, &time, &full, threshold + 2_000).await;
	let status = until_terminal(&cluster, node, key, BOUND).await;
	let crate::consensus::decisions::ParentStatus::Refused {
		cause: RefusalCause::GraceElapsed,
		dec,
	} = status
	else {
		panic!("settled GraceElapsed: {status:?}");
	};
	assert!(dec > r, "D {dec} > R {r}");
	// After the exhausted call, nothing but the settlement names `k` up to D: no new caller
	// submission.
	assert!(exhausted_at < dec);
	let entries = log_entries(&cluster, node, (exhausted_at + 1)..=dec).await;
	let naming: Vec<&DecisionCommand> = entries
		.iter()
		.filter_map(decision_of)
		.filter(|command| match command {
			DecisionCommand::Reserve { claim, .. } => claim.body.key == key,
			DecisionCommand::Finalize { key: named, .. }
			| DecisionCommand::Resolve { key: named, .. } => *named == key,
			DecisionCommand::Abort { abort } => abort.body.key == key,
			DecisionCommand::SettleReserved { settlement, .. } => settlement.body.key == key,
			_ => false,
		})
		.collect();
	assert!(
		naming
			.iter()
			.all(|command| matches!(command, DecisionCommand::SettleReserved { .. })),
		"{naming:?}"
	);
	assert!(
		matches!(
			decision_of(entries.last().unwrap()),
			Some(DecisionCommand::SettleReserved { settlement, .. }) if settlement.body.key == key
		),
		"the entry at D is the settlement"
	);
	// The cut passes R and the next generation commits.
	let (_, _, gid_at_settle, _) = cut_view(&cluster, node).await;
	let deadline = tokio::time::Instant::now() + BOUND;
	let (fr, gid) = loop {
		let (_, fr, gid, _) = cut_view(&cluster, node).await;
		if fr >= dec {
			break (fr, gid);
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"no certified cut passed R {r} (fr {fr})"
		);
		tokio::time::sleep(Duration::from_millis(200)).await;
	};
	assert!(
		fr > r && gid > gid_at_settle.min(gid - 1),
		"cut {fr}, gid {gid}"
	);
	eprintln!(
		"ADR0739 control 1: R {r}, reserved_ms {}, T {threshold}, D {dec}, certified cut {fr} at gid {gid}",
		record.reserved_ms
	);
	// Afterwards: an identical retry answers KNOWN_NOT_COMMITTED.
	let retry = client_write(&client, &descriptor, meta, &ids).await;
	assert_eq!(
		retry.mutation_commit_knowledge(),
		MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
		"{retry:?}"
	);
	// The table outcome query answers WRITE_REFUSED + KNOWN_NOT_COMMITTED.
	let outcome = client
		.resolve_mutation_outcome(crate::client::core::MutationOutcomeRequest {
			tenant_id: TenantId::ZERO,
			operation_id: meta.parent_write_id,
		})
		.await
		.unwrap();
	assert_eq!(
		outcome.response.write.status,
		WriteStatus::WRITE_REFUSED,
		"{outcome:?}"
	);
	assert_eq!(
		outcome.response.write.mutation_commit_knowledge(),
		MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
		"{outcome:?}"
	);
	// No row of `k` is visible.
	let why = Some(crate::client::WriteRefusal::Recorded(
		RefusalCause::GraceElapsed,
	));
	assert_eq!(retry.write_refusal().unwrap(), why);
	assert_eq!(outcome.response.write.write_refusal().unwrap(), why);
	let visible = answered(&read_at(&cluster, node, &descriptor).await);
	assert!(
		ids.iter().all(|id| !visible.contains_key(id)),
		"{visible:?}"
	);
	// A new identity with the same rows commits.
	let fresh = write_meta(&descriptor, ids.len(), uuid_v7_at(time.clock.now_ms()));
	let committed = client_write(&client, &descriptor, fresh, &ids).await;
	assert_eq!(committed.status, WriteStatus::OK, "{committed:?}");
	assert_eq!(
		committed.mutation_commit_knowledge(),
		MutationCommitKnowledge::COMMITTED
	);
	let visible = answered(&read_at(&cluster, node, &descriptor).await);
	assert!(ids.iter().all(|id| visible.contains_key(id)), "{visible:?}");
	// The coordinator's own counts: one transition, GraceElapsed.
	let counts = cluster
		.node(node)
		.data_server
		.decision_proposals_for_test()
		.settlement_counts();
	assert_eq!(
		counts.transitions.get("grace_elapsed"),
		Some(&1),
		"{counts:?}"
	);
	shut_down_on(cluster, &time).await;
}

/// Pauses or resumes `node`'s Settle step.
fn settle_paused(cluster: &Cluster, node: u32, paused: bool) {
	cluster
		.node(node)
		.data_server
		.decision_proposals_for_test()
		.settle_paused
		.store(paused, std::sync::atomic::Ordering::Release);
}

/// Queues a hold of `node`'s Settle step before its proposal for `rsv`.
fn hold_settlement(
	cluster: &Cluster,
	node: u32,
	rsv: u64,
) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
	let (reached, release) = (
		Arc::new(tokio::sync::Notify::new()),
		Arc::new(tokio::sync::Notify::new()),
	);
	cluster
		.node(node)
		.data_server
		.decision_proposals_for_test()
		.hold_settlement_for_test(crate::network::decision_proposals::SettleHold {
			rsv,
			reached: reached.clone(),
			release: release.clone(),
		});
	(reached, release)
}

async fn reached(what: &str, notify: &tokio::sync::Notify) {
	tokio::time::timeout(BOUND, notify.notified())
		.await
		.unwrap_or_else(|_| panic!("never reached: {what}"));
}

/// The settlement proposals `node` recorded for `rsv`.
fn proposals_for(
	cluster: &Cluster,
	node: u32,
	rsv: u64,
) -> Vec<crate::network::decision_proposals::SettlementProposal> {
	cluster
		.node(node)
		.data_server
		.decision_proposals_for_test()
		.settlement_proposals_for_test()
		.into_iter()
		.filter(|proposal| proposal.rsv == rsv)
		.collect()
}

/// Control 2, both orders (one voter). Two writes `k1`, `k2` are stranded; the Settle step is
/// paused while the clock passes both thresholds, then held before each one's proposal.
/// - Retry first (`k1`): a retry of `k1` held at `BeforeFinalize` is released first and
///   answers COMMITTED; the held settlement then answers the existing Accepted (`dec` below
///   its own index), changing nothing; the row is visible once and the cut passes `R1`.
/// - Settlement first (`k2`): a retry of `k2` held at `BeforeFinalize`; the settlement is
///   released first and concludes GraceElapsed; the retry then answers KNOWN_NOT_COMMITTED and
///   no row of `k2` is visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_retry_and_a_settlement_race_and_the_first_terminal_wins() {
	use crate::network::data_server::child_writes::PauseStage;
	use crate::network::decision_proposals::SettlementReply;
	let time = TestTime::new();
	let (cluster, node, descriptor) = one_voter_with(&time, CUT_WINDOW).await;
	let client = public_client(&cluster, &[node], node);
	let (ids1, ids2) = ([7_201_i64], [7_202_i64]);
	let meta1 = write_meta(&descriptor, 1, uuid_v7_at(time.clock.now_ms()));
	let meta2 = write_meta(&descriptor, 1, uuid_v7_at(time.clock.now_ms()));
	let r1 = strand(&cluster, node, &client, &descriptor, meta1, &ids1).await;
	let r2 = strand(&cluster, node, &client, &descriptor, meta2, &ids2).await;
	settle_paused(&cluster, node, true);
	let threshold = r1.reserved_ms.max(r2.reserved_ms) + PARENT_SETTLEMENT_GRACE_MS;
	let full: BTreeSet<u32> = [node].into();
	advance(&cluster, &time, &full, threshold + 2_000).await;
	let (settle1, release_settle1) = hold_settlement(&cluster, node, r1.rsv);
	let (settle2, release_settle2) = hold_settlement(&cluster, node, r2.rsv);
	let server = cluster.node(node).data_server.clone();
	// Retry first: k1's retry reaches BeforeFinalize while k1's settlement is held.
	settle_paused(&cluster, node, false);
	reached("k1's settlement, held", &settle1).await;
	let (retry1_at, release_retry1) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let retry1 = {
		let client = client.clone();
		let descriptor = descriptor.clone();
		tokio::spawn(async move { client_write(&client, &descriptor, meta1, &ids1).await })
	};
	reached("k1's retry before Finalize", &retry1_at).await;
	release_retry1.notify_one();
	let answer1 = tokio::time::timeout(BOUND, retry1).await.unwrap().unwrap();
	assert_eq!(answer1.status, WriteStatus::OK, "{answer1:?}");
	assert_eq!(
		answer1.mutation_commit_knowledge(),
		MutationCommitKnowledge::COMMITTED
	);
	release_settle1.notify_one();
	// Settlement first: k2's settlement, held, is released before k2's retry Finalizes.
	reached("k2's settlement, held", &settle2).await;
	let (retry2_at, release_retry2) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let retry2 = {
		let client = client.clone();
		let descriptor = descriptor.clone();
		tokio::spawn(async move { client_write(&client, &descriptor, meta2, &ids2).await })
	};
	reached("k2's retry before Finalize", &retry2_at).await;
	release_settle2.notify_one();
	let status2 = until_terminal(&cluster, node, key_of(&descriptor, &meta2), BOUND).await;
	assert!(
		matches!(
			status2,
			crate::consensus::decisions::ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				..
			}
		),
		"{status2:?}"
	);
	release_retry2.notify_one();
	let answer2 = tokio::time::timeout(BOUND, retry2).await.unwrap().unwrap();
	assert_eq!(
		answer2.mutation_commit_knowledge(),
		MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
		"{answer2:?}"
	);
	// k1's settlement answered the existing Accepted; k2's was the transition.
	let deadline = tokio::time::Instant::now() + BOUND;
	let (first, second) = loop {
		let (first, second) = (
			proposals_for(&cluster, node, r1.rsv),
			proposals_for(&cluster, node, r2.rsv),
		);
		if !first.is_empty() && !second.is_empty() {
			break (first, second);
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"no settlement reply"
		);
		tokio::time::sleep(Duration::from_millis(100)).await;
	};
	assert!(
		matches!(
			first[0].reply,
			SettlementReply::ExistingTerminal {
				log_index,
				status: crate::consensus::decisions::ParentStatus::Accepted { dec },
			} if dec < log_index
		),
		"{first:?}"
	);
	assert!(
		matches!(
			second[0].reply,
			SettlementReply::Transition {
				status: crate::consensus::decisions::ParentStatus::Refused {
					cause: RefusalCause::GraceElapsed,
					..
				},
				..
			}
		),
		"{second:?}"
	);
	// Visibility: k1's row once, k2's never; the cut passes R1.
	let visible = answered(&read_at(&cluster, node, &descriptor).await);
	assert!(visible.contains_key(&ids1[0]), "{visible:?}");
	assert!(!visible.contains_key(&ids2[0]), "{visible:?}");
	let deadline = tokio::time::Instant::now() + BOUND;
	loop {
		let (_, fr, _, _) = cut_view(&cluster, node).await;
		if fr > r1.rsv.max(r2.rsv) {
			break;
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"the cut never passed R"
		);
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
	shut_down_on(cluster, &time).await;
}

/// Strands `n` writes, one after another, through the coordinator's own entry (one attempt
/// each, answered WRITE_STALLED under the fence): their Reserved records, oldest first.
async fn strand_many(
	cluster: &Cluster,
	node: u32,
	descriptor: &TableSchemaDescriptor,
	time: &TestTime,
	first_id: i64,
	n: usize,
) -> Vec<ParentRecord> {
	let server = cluster.node(node).data_server.clone();
	let slab = cluster.node(node).slab.clone();
	slab.raise_retirement_fence_for_test(fence());
	let mut records = Vec::new();
	for at in 0..n {
		let id = first_id + at as i64;
		let meta = write_meta(descriptor, 1, uuid_v7_at(time.clock.now_ms()));
		let (answer, _) = server
			.table_write_for_test(meta, rows(descriptor, &[id]))
			.await
			.unwrap();
		assert_eq!(
			answer.write.status,
			WriteStatus::WRITE_STALLED,
			"{answer:?}"
		);
		records.push(
			record_of(cluster, key_of(descriptor, &meta))
				.await
				.expect("reserved"),
		);
	}
	slab.clear_retirement_fence_for_test(fence());
	records.sort_by_key(|record| record.rsv);
	records
}

/// One Settle step of `node`, driven by the control with its own laps (the loop's step is
/// paused): the visits it made.
async fn settle_step(
	cluster: &Cluster,
	node: u32,
	laps: &mut crate::network::decision_proposals::SettleLaps,
) -> usize {
	let server = &cluster.node(node).data_server;
	let proposals = server.decision_proposals_for_test();
	let signer = server
		.decision_peer_for_test()
		.signer
		.clone()
		.expect("a decision signer");
	let (_stop, stop) = tokio::sync::watch::channel(false);
	let maintenance = crate::network::decision_proposals::MaintenanceProposals::new(
		&proposals,
		stop,
		crate::network::decision_proposals::MaintenanceStepCell::default(),
	);
	maintenance
		.settle_step(laps, &signer.key, signer.signer)
		.await
}

fn counts(cluster: &Cluster, node: u32) -> crate::network::decision_proposals::SettlementCounts {
	cluster
		.node(node)
		.data_server
		.decision_proposals_for_test()
		.settlement_counts()
}

/// Whether the body at `rsv` is still Reserved at `node`.
async fn still_reserved(cluster: &Cluster, node: u32, rsv: u64) -> bool {
	cluster
		.node(node)
		.state_machine
		.read_state(move |state| {
			state
				.decisions
				.as_ref()
				.and_then(|decisions| decisions.body(rsv))
				.is_some_and(|body| !body.status.is_terminal())
		})
		.await
}

/// Control 10, the lap edges (one voter). An empty capture starts no lap and closes none; a
/// singleton (the only, lowest entry) is visited and settles in its first lap; and when the
/// lap's end `e` concludes by another path during its lap, the lap closes on finding no
/// entry after the cursor at or below `e`, without visiting it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lap_starts_before_its_lowest_entry_and_closes_when_its_end_is_gone() {
	use crate::network::decision_proposals::SettleLaps;
	let time = TestTime::new();
	let (cluster, node, descriptor) = one_voter_on(&time).await;
	settle_paused(&cluster, node, true);
	// An empty capture: nothing is eligible yet.
	let records = strand_many(&cluster, node, &descriptor, &time, 7_100, 4).await;
	let mut laps = SettleLaps::default();
	assert_eq!(settle_step(&cluster, node, &mut laps).await, 0);
	assert_eq!(laps.open_lap_for_test(), None, "no lap");
	assert_eq!(laps.begun_for_test(), 0);
	assert_eq!(counts(&cluster, node).laps_completed, 0);
	// The singleton: only the lowest entry is due.
	let full: BTreeSet<u32> = [node].into();
	let due = |record: &ParentRecord| record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS;
	assert!(
		due(&records[0]) < due(&records[1]),
		"distinct reservation clocks"
	);
	advance(&cluster, &time, &full, due(&records[0])).await;
	let singleton = if time.clock.now_ms() < due(&records[1]) {
		assert_eq!(settle_step(&cluster, node, &mut laps).await, 1);
		assert_eq!(laps.open_lap_for_test(), None, "the lap closed on its end");
		assert_eq!(counts(&cluster, node).laps_completed, 1);
		assert!(!still_reserved(&cluster, node, records[0].rsv).await);
		true
	} else {
		false
	};
	// Endpoint deletion: the rest are due; the lap's end concludes by an Abort while the
	// step is held before the proposal of the entry just below it.
	advance(&cluster, &time, &full, due(&records[3]) + 1_000).await;
	let start = usize::from(singleton);
	let end = records[3].rsv;
	let (held, release) = hold_settlement(&cluster, node, records[2].rsv);
	let before = counts(&cluster, node).laps_completed;
	let visits = {
		let step = settle_step(&cluster, node, &mut laps);
		let conclude_end = async {
			reached("the entry below the end, held", &held).await;
			abort(&cluster, &records[3]).await;
			assert!(!still_reserved(&cluster, node, end).await, "e concluded");
			release.notify_one();
		};
		let (visits, ()) = tokio::join!(step, conclude_end);
		visits
	};
	assert_eq!(
		visits,
		3 - start,
		"every entry below the end, and not the end"
	);
	assert_eq!(laps.open_lap_for_test(), None, "the lap closed");
	assert_eq!(counts(&cluster, node).laps_completed, before + 1);
	assert!(
		proposals_for(&cluster, node, end).is_empty(),
		"e was never visited"
	);
	for record in &records[..3] {
		assert!(!still_reserved(&cluster, node, record.rsv).await);
	}
	shut_down_on(cluster, &time).await;
}

/// Control 14, starvation (one voter): 40 own eligible bodies, one key's forwards dropped by
/// the test hook. The other 39 are terminal within one lap of `ceil(40/16) = 3` steps, and
/// the hooked key is visited once per lap.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_dropped_forward_never_starves_the_rest_and_is_visited_once_per_lap() {
	use crate::network::decision_proposals::{SettleLaps, SettlementReply};
	let time = TestTime::new();
	let (cluster, node, descriptor) = one_voter_on(&time).await;
	settle_paused(&cluster, node, true);
	let records = strand_many(&cluster, node, &descriptor, &time, 7_400, 40).await;
	let full: BTreeSet<u32> = [node].into();
	let last_due = records
		.iter()
		.map(|record| record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS)
		.max()
		.unwrap();
	advance(&cluster, &time, &full, last_due + 1_000).await;
	let hooked = records[4].rsv;
	cluster
		.node(node)
		.data_server
		.decision_proposals_for_test()
		.settle_drops
		.lock()
		.unwrap()
		.insert(hooked);
	let mut laps = SettleLaps::default();
	let mut visits = Vec::new();
	for _ in 0..3 {
		visits.push(settle_step(&cluster, node, &mut laps).await);
	}
	assert_eq!(visits, vec![16, 16, 8], "one lap in three steps");
	assert_eq!(laps.open_lap_for_test(), None, "the lap closed on its end");
	for record in &records {
		assert_eq!(
			still_reserved(&cluster, node, record.rsv).await,
			record.rsv == hooked,
			"rsv {}",
			record.rsv
		);
	}
	let hooked_visits = proposals_for(&cluster, node, hooked);
	assert_eq!(hooked_visits.len(), 1, "{hooked_visits:?}");
	assert!(matches!(
		hooked_visits[0].reply,
		SettlementReply::Unconfirmed(_)
	));
	// The next lap: only the hooked key remains; it is visited once more.
	assert_eq!(settle_step(&cluster, node, &mut laps).await, 1);
	assert_eq!(proposals_for(&cluster, node, hooked).len(), 2);
	let observed = counts(&cluster, node);
	assert_eq!(observed.laps_completed, 2, "{observed:?}");
	assert_eq!(observed.unconfirmed, 2, "{observed:?}");
	assert_eq!(observed.transitions.get("grace_elapsed"), Some(&39));
	assert_eq!(observed.not_submitted, 0);
	shut_down_on(cluster, &time).await;
}

/// Control 9, an old key behind the cursor while new keys arrive (one voter; cursor
/// progression only, no skew). In lap 1, K's forward is dropped by the test hook, so K is
/// unconfirmed and the cursor passes it. Bodies keep becoming eligible on each step after
/// lap 1's capture; lap 1's end stays fixed and none of them is visited in it. Once the hook
/// is released, K is visited in the next lap and becomes terminal there, within the sum of
/// the two laps' bounds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_old_key_behind_the_cursor_is_served_in_the_next_lap_while_keys_arrive() {
	use crate::network::decision_proposals::SettleLaps;
	let time = TestTime::new();
	let (cluster, node, descriptor) = one_voter_on(&time).await;
	settle_paused(&cluster, node, true);
	let records = strand_many(&cluster, node, &descriptor, &time, 7_600, 24).await;
	let due = |record: &ParentRecord| record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS;
	let full: BTreeSet<u32> = [node].into();
	// Lap 1 captures the first 20 (K the lowest); four arrive one per later step.
	let lap1 = 20;
	assert!(
		due(&records[lap1 - 1]) < due(&records[lap1]),
		"premise: the 21st becomes due after the 20th"
	);
	advance(&cluster, &time, &full, due(&records[lap1 - 1])).await;
	assert!(
		time.clock.now_ms() < due(&records[lap1]),
		"premise: exactly 20 due"
	);
	let k = records[0].rsv;
	let proposals = cluster.node(node).data_server.decision_proposals_for_test();
	proposals.settle_drops.lock().unwrap().insert(k);
	let mut laps = SettleLaps::default();
	let mut steps = 0usize;
	let mut lap_end = None;
	let mut arrived = 0usize;
	let mut k_terminal_at = None;
	while k_terminal_at.is_none() {
		assert!(steps < 4, "K was not served within two laps' bounds");
		let visited = settle_step(&cluster, node, &mut laps).await;
		steps += 1;
		assert!(visited > 0, "step {steps} visited nothing");
		match laps.open_lap_for_test() {
			// Lap 1 open after step 1: its end is the 20th entry, fixed.
			Some((1, end, _)) => {
				assert_eq!(end, (records[lap1 - 1].reserved_ms, records[lap1 - 1].rsv));
				assert!(
					lap_end.is_none_or(|fixed| fixed == end),
					"lap 1's end moved"
				);
				lap_end = Some(end);
			}
			Some((number, ..)) => panic!("lap {number} still open after step {steps}"),
			None => {}
		}
		if laps.begun_for_test() == 1 && laps.open_lap_for_test().is_none() {
			// Lap 1 closed: no arrival was visited in it, and K was unconfirmed.
			for record in &records[lap1..] {
				assert!(proposals_for(&cluster, node, record.rsv).is_empty());
			}
			assert_eq!(proposals_for(&cluster, node, k).len(), 1);
			assert!(still_reserved(&cluster, node, k).await);
			proposals.settle_drops.lock().unwrap().remove(&k);
		}
		if !still_reserved(&cluster, node, k).await {
			k_terminal_at = Some(steps);
		}
		// One more body becomes due before each later step.
		if arrived < records.len() - lap1 {
			advance(&cluster, &time, &full, due(&records[lap1 + arrived])).await;
			arrived += 1;
		}
	}
	let steps_to_k = k_terminal_at.unwrap();
	let bound = 20usize.div_ceil(16) + (records.len()).div_ceil(16);
	assert!(
		steps_to_k <= bound,
		"K terminal at step {steps_to_k} > {bound}"
	);
	assert_eq!(laps.begun_for_test(), 2, "K was served in the next lap");
	eprintln!("ADR0739 control 9: K terminal at step {steps_to_k} (bound {bound})");
	shut_down_on(cluster, &time).await;
}

/// A ready three-voter cluster on `time`.
async fn three_voters_on(time: &TestTime) -> (Cluster, u32, TableSchemaDescriptor) {
	ready_with({
		let time = time.clone();
		Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			None
		})
	})
	.await
}

/// A write stranded at a follower coordinator through the public client: the follower, its
/// request and its Reserved record.
async fn strand_at_a_follower(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	time: &TestTime,
	from: i64,
) -> (u32, TableWriteRequestMeta, i64, ParentRecord) {
	let (id, follower) = row_off_the_leader(cluster, leader, descriptor, from).await;
	let client = public_client(cluster, &NODES, follower);
	let meta = write_meta(descriptor, 1, uuid_v7_at(time.clock.now_ms()));
	let record = strand(cluster, follower, &client, descriptor, meta, &[id]).await;
	assert_eq!(
		record.claim.children[usize::from(record.claim.coordinator)]
			.holder
			.node,
		follower,
		"the coordinator is the follower"
	);
	(follower, meta, id, record)
}

/// Control 4, an idle non-leader coordinator without inbound peer samples (three voters).
/// The coordinator of `k` is a follower and nothing is written after the stranding. Its own
/// gated `decision_clock_now` answers ClockUnhealthy throughout (followers receive no
/// samples) while the leader's gate is healthy from the followers' probes; `k` still reaches
/// `Refused(GraceElapsed)` through a forward authenticated as the coordinator and stamped by
/// the leader at or past `T`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_idle_follower_coordinator_settles_through_the_leaders_stamp() {
	use crate::network::decision_proposals::ProposalRefusal;
	let time = TestTime::new();
	let (cluster, leader, descriptor) = three_voters_on(&time).await;
	let (follower, meta, _, record) =
		strand_at_a_follower(&cluster, leader, &descriptor, &time, 7_800).await;
	let key = key_of(&descriptor, &meta);
	let threshold = record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS;
	let follower_gate = cluster
		.node(follower)
		.data_server
		.decision_proposals_for_test();
	let leader_gate = cluster
		.node(leader)
		.data_server
		.decision_proposals_for_test();
	assert_eq!(
		follower_gate.decision_clock_now().await,
		Err(ProposalRefusal::ClockUnhealthy)
	);
	assert!(leader_gate.decision_clock_now().await.is_ok());
	// Sampled while the clock passes `T`: the follower's gate never passes.
	let sampler = {
		let gate = follower_gate.clone();
		tokio::spawn(async move {
			let mut samples = 0u32;
			loop {
				if gate.decision_clock_now().await.is_ok() {
					return Err::<(), u32>(samples);
				}
				samples += 1;
				tokio::time::sleep(Duration::from_millis(200)).await;
			}
		})
	};
	let full: BTreeSet<u32> = NODES.into_iter().collect();
	advance(&cluster, &time, &full, threshold + 2_000).await;
	let status = until_terminal(&cluster, leader, key, BOUND).await;
	assert!(
		!sampler.is_finished(),
		"the follower's gate passed at some point"
	);
	sampler.abort();
	assert_eq!(
		follower_gate.decision_clock_now().await,
		Err(ProposalRefusal::ClockUnhealthy)
	);
	assert!(leader_gate.decision_clock_now().await.is_ok());
	let crate::consensus::decisions::ParentStatus::Refused {
		cause: RefusalCause::GraceElapsed,
		dec,
	} = status
	else {
		panic!("{status:?}");
	};
	let entry = log_entries(&cluster, leader, dec..=dec).await;
	let Some(DecisionCommand::SettleReserved {
		settlement,
		stamp_ms,
	}) = decision_of(&entry[0])
	else {
		panic!("the entry at D is a settlement: {entry:?}");
	};
	assert_eq!(
		settlement.signer.node, follower,
		"signed as the coordinator"
	);
	assert_eq!(settlement.body.coordinator.node, follower);
	assert!(
		*stamp_ms >= threshold,
		"the leader's stamp {stamp_ms} is at or past T"
	);
	let observed = counts(&cluster, follower);
	assert_eq!(
		observed.transitions.get("grace_elapsed"),
		Some(&1),
		"{observed:?}"
	);
	shut_down_on(cluster, &time).await;
}

/// Control 5, local fast and leader early (three voters; the coordinator is a real
/// follower). The follower coordinator's hint leads the leader's clock by `delta`. The first
/// visit after its hint passes `T` commits `NotYetSettleable`: the record stays Reserved and
/// the visit is counted committed and no-effect, never terminal. The first visit after the
/// leader's stamp reaches `T` concludes GraceElapsed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_fast_coordinator_clock_commits_no_effect_until_the_leaders_stamp_reaches_t() {
	use crate::consensus::decisions::DecisionRefusal;
	use crate::network::decision_proposals::SettlementReply;
	const DELTA: u64 = 60_000;
	// Codex 01a23a4d, 01a23a78: the read-confirmation observer, before the fixture builds its
	// Raft cores, in this test's own child process (it claims the global subscriber); it is
	// reported only in a directed sample's failure, and its absence is reported there.
	let test = concat!(
		module_path!(),
		"::a_fast_coordinator_clock_commits_no_effect_until_the_leaders_stamp_reaches_t"
	)
	.trim_start_matches("wendelon::");
	if !crate::consensus::read_confirmation_witness::isolated(test).await {
		return;
	}
	let _ = crate::consensus::read_confirmation_witness::install();
	let time = TestTime::new();
	let (cluster, leader, descriptor) = three_voters_on(&time).await;
	let (follower, meta, _, record) =
		strand_at_a_follower(&cluster, leader, &descriptor, &time, 7_900).await;
	let key = key_of(&descriptor, &meta);
	let threshold = record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS;
	cluster
		.node(follower)
		.data_server
		.decision_proposals_for_test()
		.settle_hint_lead_ms
		.store(DELTA, std::sync::atomic::Ordering::Release);
	let full: BTreeSet<u32> = NODES.into_iter().collect();
	advance(&cluster, &time, &full, threshold - DELTA / 2).await;
	// The hint has passed `T`; the leader's stamp has not.
	let deadline = tokio::time::Instant::now() + BOUND;
	let early = loop {
		let proposed = proposals_for(&cluster, follower, record.rsv);
		if let Some(first) = proposed.first() {
			break first.clone();
		}
		assert!(tokio::time::Instant::now() < deadline, "no visit proposed");
		tokio::time::sleep(Duration::from_millis(100)).await;
	};
	assert!(
		time.clock.now_ms() < threshold,
		"premise: the leader is still before T"
	);
	assert!(
		matches!(
			early.reply,
			SettlementReply::NoEffect {
				result: crate::consensus::decisions::DecisionResult::Refused(
					DecisionRefusal::NotYetSettleable
				),
				..
			}
		),
		"{early:?}"
	);
	assert!(still_reserved(&cluster, leader, record.rsv).await);
	let observed = counts(&cluster, follower);
	assert!(
		observed.transitions.is_empty() && observed.existing_terminal == 0,
		"{observed:?}"
	);
	assert!(
		observed
			.no_effect
			.keys()
			.any(|refusal| refusal.contains("NotYetSettleable")),
		"{observed:?}"
	);
	// The leader's stamp reaches `T`.
	advance(&cluster, &time, &full, threshold + 2_000).await;
	let status = until_terminal(&cluster, leader, key, BOUND).await;
	assert!(
		matches!(
			status,
			crate::consensus::decisions::ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				..
			}
		),
		"{status:?}"
	);
	let observed = counts(&cluster, follower);
	assert_eq!(
		observed.transitions.get("grace_elapsed"),
		Some(&1),
		"{observed:?}"
	);
	shut_down_on(cluster, &time).await;
}

/// Holds the leader's handling of the next settlement `sender` forwards.
fn hold_forwarded_settlement(
	cluster: &Cluster,
	leader: u32,
	sender: u32,
) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
	use crate::network::decision_proposals::{ForwardedDecision, ForwardedHold};
	let (reached, release) = (
		Arc::new(tokio::sync::Notify::new()),
		Arc::new(tokio::sync::Notify::new()),
	);
	cluster
		.node(leader)
		.data_server
		.decision_proposals_for_test()
		.hold_forwarded_for_test(ForwardedHold {
			sender,
			matches: |request| matches!(request, ForwardedDecision::SettleReserved { .. }),
			reached: reached.clone(),
			release: release.clone(),
			held: Arc::new(std::sync::Mutex::new(None)),
		});
	(reached, release)
}

/// The leader's applied settlement entries naming `key`, as `(index, applied status after)`.
async fn settlement_entries(cluster: &Cluster, leader: u32, key: ParentKey) -> Vec<u64> {
	let applied = cluster
		.node(leader)
		.state_machine
		.read_state(|state| state.last_applied_log_id.map_or(0, |id| id.index))
		.await;
	log_entries(cluster, leader, 1..=applied)
		.await
		.iter()
		.filter(|entry| {
			matches!(
				decision_of(entry),
				Some(DecisionCommand::SettleReserved { settlement, .. }) if settlement.body.key == key
			)
		})
		.map(|entry| entry.log_id.index)
		.collect()
}

/// Control 3, a delayed apply and a lost reply (three voters), both orders. The follower
/// coordinator's loop Settle step is paused and its steps are driven by the control.
/// - One order: its settlement forward of `k` is held at the leader and its reply lost (the
///   visit ends unconfirmed, never "not applied"); the coordinator restarts at the same
///   incarnation (its Settle step held from start); a retry of `k` commits; the held
///   proposal is then released, applies, answers the existing Accepted and changes nothing.
/// - The mirror order (`k2`): a settlement applies between the retry's children and its
///   Finalize, and the retry answers KNOWN_NOT_COMMITTED.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_delayed_or_lost_settlement_applies_under_first_terminal_wins() {
	use crate::network::data_server::child_writes::PauseStage;
	use crate::network::decision_proposals::{SettleLaps, SettlementReply};
	let time = TestTime::new();
	let (mut cluster, leader, descriptor) = three_voters_on(&time).await;
	let (follower, meta, id, record) =
		strand_at_a_follower(&cluster, leader, &descriptor, &time, 8_000).await;
	let key = key_of(&descriptor, &meta);
	let (follower2, meta2, id2, record2) =
		strand_at_a_follower(&cluster, leader, &descriptor, &time, 8_200).await;
	assert_eq!(
		follower2, follower,
		"premise: one follower coordinates both"
	);
	let key2 = key_of(&descriptor, &meta2);
	settle_paused(&cluster, follower, true);
	let threshold = record.reserved_ms.max(record2.reserved_ms) + PARENT_SETTLEMENT_GRACE_MS;
	let full: BTreeSet<u32> = NODES.into_iter().collect();
	advance(&cluster, &time, &full, threshold + 2_000).await;
	// One visit to k, its forward held at the leader; k2's forward dropped by the hook.
	let (held, release) = hold_forwarded_settlement(&cluster, leader, follower);
	cluster
		.node(follower)
		.data_server
		.decision_proposals_for_test()
		.settle_drops
		.lock()
		.unwrap()
		.insert(record2.rsv);
	let mut laps = SettleLaps::default();
	let (visits, ()) = tokio::join!(settle_step(&cluster, follower, &mut laps), async {
		reached("k's settlement, held at the leader", &held).await;
	});
	assert_eq!(visits, 2, "k and k2 visited");
	let lost = proposals_for(&cluster, follower, record.rsv);
	assert_eq!(lost.len(), 1);
	assert!(
		matches!(lost[0].reply, SettlementReply::Unconfirmed(_)),
		"the lost reply is unconfirmed: {lost:?}"
	);
	let observed = counts(&cluster, follower);
	assert_eq!(observed.not_submitted, 0, "{observed:?}");
	assert_eq!(
		observed.unconfirmed, 2,
		"k's lost reply and k2's dropped forward"
	);
	assert!(still_reserved(&cluster, leader, record.rsv).await);
	// The coordinator restarts at the same incarnation, its Settle step held from start.
	cluster
		.configs
		.get_mut(&follower)
		.unwrap()
		.hold_settlement_at_start_for_test = true;
	cluster.stop(follower, false).await;
	cluster.reopen(follower).await;
	until_settled(&cluster, &descriptor).await;
	// A retry of k commits.
	let client = public_client(&cluster, &NODES, follower);
	let retried = client_write(&client, &descriptor, meta, &[id]).await;
	assert_eq!(retried.status, WriteStatus::OK, "{retried:?}");
	let accepted = until_terminal(&cluster, leader, key, BOUND).await;
	assert!(matches!(
		accepted,
		crate::consensus::decisions::ParentStatus::Accepted { .. }
	));
	// The held proposal is released: it applies, answers the existing Accepted, changes nothing.
	release.notify_one();
	let deadline = tokio::time::Instant::now() + BOUND;
	let applied = loop {
		let entries = settlement_entries(&cluster, leader, key).await;
		if let Some(index) = entries.first() {
			break *index;
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"the held proposal never applied"
		);
		tokio::time::sleep(Duration::from_millis(200)).await;
	};
	assert!(
		accepted.dec().is_some_and(|dec| dec < applied),
		"the Finalize ({accepted:?}) applied before the settlement ({applied})"
	);
	assert_eq!(
		terminal_at(&cluster, leader, key).await,
		Some(accepted),
		"the settlement changed nothing"
	);
	// C-2 (Codex 01a22918), this order: the retry's Finalize precedes the settlement by log index;
	// the retry returned COMMITTED; the settlement was stamped at or past `T` by the leader;
	// the row is visible once at every node.
	assert_eq!(
		retried.mutation_commit_knowledge(),
		MutationCommitKnowledge::COMMITTED
	);
	assert!(settlement_stamp(&cluster, leader, applied).await >= threshold);
	// Each node answers once its certified base is validated (a restarted node refuses with the
	// retryable BACKPRESSURED until then).
	for node in NODES {
		let visible = cluster.read_once_validated(node, &descriptor).await;
		assert!(
			visible.contains_key(&id),
			"the row of k at {node}: {visible:?}"
		);
	}
	// The mirror order: k2's settlement applies between the retry's children and its Finalize.
	let server = cluster.node(follower).data_server.clone();
	let (retry_at, release_retry) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let retry2 = {
		let client = client.clone();
		let descriptor = descriptor.clone();
		tokio::spawn(async move { client_write(&client, &descriptor, meta2, &[id2]).await })
	};
	reached("k2's retry before Finalize", &retry_at).await;
	// The coordinator's applied view decides whether k (Accepted at the leader) is still in its
	// index: if this follower has not applied k's Finalize yet, k is visited too and its
	// settlement answers the existing Accepted. Either way k2 is visited and settles.
	let mut laps = SettleLaps::default();
	let visits = settle_step(&cluster, follower, &mut laps).await;
	assert!(
		(1..=2).contains(&visits),
		"k2, and k only while its Finalize is unapplied here: {visits}"
	);
	for proposal in proposals_for(&cluster, follower, record.rsv) {
		assert!(
			!matches!(proposal.reply, SettlementReply::Transition { .. }),
			"k's settlement never transitions after its Finalize: {proposal:?}"
		);
	}
	let settled = until_terminal(&cluster, leader, key2, BOUND).await;
	assert!(
		matches!(
			settled,
			crate::consensus::decisions::ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				..
			}
		),
		"{settled:?}"
	);
	release_retry.notify_one();
	let answer2 = tokio::time::timeout(BOUND, retry2).await.unwrap().unwrap();
	assert_eq!(
		answer2.mutation_commit_knowledge(),
		MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
		"{answer2:?}"
	);
	// C-2, the mirror order: the settlement's GraceElapsed transition, stamped at or past `T`,
	// precedes the retry's Finalize by log index; the retry returned KNOWN_NOT_COMMITTED; no row
	// of k2 is visible at any node.
	let crate::consensus::decisions::ParentStatus::Refused {
		dec: settled_at, ..
	} = settled
	else {
		unreachable!()
	};
	let replies = proposals_for(&cluster, follower, record2.rsv);
	assert!(
		replies.iter().any(|proposal| matches!(
			proposal.reply,
			SettlementReply::Transition { dec, .. } if dec == settled_at
		)),
		"{replies:?}"
	);
	assert!(settlement_stamp(&cluster, leader, settled_at).await >= threshold);
	let finalized_at = finalize_entries(&cluster, leader, key2).await;
	assert!(
		finalized_at.iter().any(|index| *index > settled_at),
		"the retry's Finalize {finalized_at:?} follows the settlement at {settled_at}"
	);
	for node in NODES {
		let visible = cluster.read_once_validated(node, &descriptor).await;
		assert!(
			!visible.contains_key(&id2),
			"no row of k2 at {node}: {visible:?}"
		);
	}
	shut_down_on(cluster, &time).await;
}

/// The KV parent key of `meta`.
fn kv_key(meta: &crate::schema::WriteRequestMeta) -> ParentKey {
	ParentKey {
		tenant: TenantId::ZERO,
		namespace: crate::consensus::decisions::ParentNamespace::Kv,
		client_uuid: meta.write_id.client_uuid,
		sequence_no: meta.write_id.sequence_no,
	}
}

/// The stamp of the Reserve entry at `rsv`.
async fn reserve_stamp(cluster: &Cluster, node: u32, rsv: u64) -> u64 {
	let entry = log_entries(cluster, node, rsv..=rsv).await;
	match decision_of(&entry[0]) {
		Some(DecisionCommand::Reserve { stamp_ms, .. }) => *stamp_ms,
		other => panic!("the entry at rsv {rsv} is not a Reserve: {other:?}"),
	}
}

/// Control 6, an old UUID (one voter): a table write with a caller-supplied identity and a
/// KV write, each under an identity issued ten minutes earlier with a fresh sequence, and
/// each with a twin, are stranded (their attempts exhausted). Each record's `reserved_ms` is
/// its Reserve's admission clock (the entry's stamp, ten minutes after issuance), not its
/// issuance; nothing settles before `T`; a retry at `T - 1 s` commits; the twins, never
/// retried, settle at a leader stamp of `T` or later.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_old_identity_is_given_its_whole_grace_from_its_reservation() {
	const AGE_MS: u64 = 600_000;
	let time = TestTime::new();
	let (cluster, node, descriptor) = one_voter_on(&time).await;
	let client = public_client(&cluster, &[node], node);
	let issued = time.clock.now_ms() - AGE_MS;
	let aged = |n: u8| {
		let mut uuid = uuid_v7_at(issued);
		uuid[15] = n;
		uuid
	};
	// Table writes with caller-supplied identities, sequence 2.
	let mut table = Vec::new();
	for (n, id) in [(1u8, 7_701_i64), (2, 7_702)] {
		let mut meta = write_meta(&descriptor, 1, aged(n));
		meta.parent_write_id.sequence_no = 2;
		let record = strand(&cluster, node, &client, &descriptor, meta, &[id]).await;
		table.push((meta, id, record));
	}
	// KV writes through the node's KV write handler (`WendelonDataServer::write`, the handler the
	// public `Client::write` WRITE_REQ reaches), called directly, sequence 2: one attempt each,
	// stalled. The client's incarnation-UUID reuse is the client-side control
	// `wendelon-client --test kv_write_identity`.
	let slab = cluster.node(node).slab.clone();
	let mut kv = Vec::new();
	for n in [3u8, 4] {
		let (mut meta, payload) = kv_write_meta(format!("old-uuid-{n}").as_bytes(), b"v");
		meta.write_id.client_uuid = aged(n);
		meta.write_id.sequence_no = 2;
		slab.raise_retirement_fence_for_test(fence());
		let answer = cluster
			.node(node)
			.data_server
			.kv_write_for_test(meta, payload.clone())
			.await;
		assert_eq!(answer.status, WriteStatus::WRITE_STALLED, "{answer:?}");
		slab.clear_retirement_fence_for_test(fence());
		assert_eq!(
			answer.mutation_commit_knowledge(),
			MutationCommitKnowledge::INDETERMINATE,
			"{answer:?}"
		);
		let record = record_of(&cluster, kv_key(&meta))
			.await
			.expect("the KV identity is recorded");
		kv.push((meta, payload, record));
	}
	let records: Vec<ParentRecord> = table
		.iter()
		.map(|(_, _, record)| record.clone())
		.chain(kv.iter().map(|(_, _, record)| record.clone()))
		.collect();
	for record in &records {
		let stamp = reserve_stamp(&cluster, node, record.rsv).await;
		assert!(
			record.reserved_ms >= stamp,
			"reserved_ms {} is the entry's max(clock, stamp {stamp})",
			record.reserved_ms
		);
		assert!(
			record.reserved_ms >= issued + AGE_MS,
			"the grace is anchored at the reservation, not the issuance"
		);
		assert_eq!(record.claim.key.issued_ms(), Some(issued));
	}
	let first_due = records
		.iter()
		.map(|record| record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS)
		.min()
		.unwrap();
	let full: BTreeSet<u32> = [node].into();
	advance(&cluster, &time, &full, first_due - 1_000).await;
	assert!(time.clock.now_ms() < first_due);
	for record in &records {
		assert!(
			still_reserved(&cluster, node, record.rsv).await,
			"nothing settles before T"
		);
	}
	// A retry at T - 1 s commits (the table write and the KV write).
	let (meta, id, _) = &table[0];
	let retried = client_write(&client, &descriptor, *meta, &[*id]).await;
	assert_eq!(retried.status, WriteStatus::OK, "{retried:?}");
	let (meta, payload, _) = &kv[0];
	let retried = kv_write_through(&cluster, node, *meta, payload.clone()).await;
	assert_eq!(retried.status, WriteStatus::OK, "{retried:?}");
	assert!(
		time.clock.now_ms() < first_due + 5_000,
		"the retries came before T"
	);
	// The twins settle at a leader stamp of T or later.
	let last_due = records
		.iter()
		.map(|record| record.reserved_ms + PARENT_SETTLEMENT_GRACE_MS)
		.max()
		.unwrap();
	advance(&cluster, &time, &full, last_due + 2_000).await;
	for (twin, key) in [
		(&table[1].2, key_of(&descriptor, &table[1].0)),
		(&kv[1].2, kv_key(&kv[1].0)),
	] {
		let status = until_terminal(&cluster, node, key, BOUND).await;
		let crate::consensus::decisions::ParentStatus::Refused {
			cause: RefusalCause::GraceElapsed,
			dec,
		} = status
		else {
			panic!("{status:?}");
		};
		let entry = log_entries(&cluster, node, dec..=dec).await;
		let Some(DecisionCommand::SettleReserved { stamp_ms, .. }) = decision_of(&entry[0]) else {
			panic!("{entry:?}");
		};
		assert!(
			*stamp_ms >= twin.reserved_ms + PARENT_SETTLEMENT_GRACE_MS,
			"settled at {stamp_ms}, T {}",
			twin.reserved_ms + PARENT_SETTLEMENT_GRACE_MS
		);
	}
	for (meta, _, _) in &table[..1] {
		assert!(matches!(
			terminal_at(&cluster, node, key_of(&descriptor, meta)).await,
			Some(crate::consensus::decisions::ParentStatus::Accepted { .. })
		));
	}
	assert!(matches!(
		terminal_at(&cluster, node, kv_key(&kv[0].0)).await,
		Some(crate::consensus::decisions::ParentStatus::Accepted { .. })
	));
	shut_down_on(cluster, &time).await;
}

/// The leader stamp of the settlement entry at `index`.
async fn settlement_stamp(cluster: &Cluster, leader: u32, index: u64) -> u64 {
	let entry = log_entries(cluster, leader, index..=index).await;
	match decision_of(&entry[0]) {
		Some(DecisionCommand::SettleReserved { stamp_ms, .. }) => *stamp_ms,
		other => panic!("the entry at {index} is not a settlement: {other:?}"),
	}
}

/// The leader's applied Finalize entries naming `key`.
async fn finalize_entries(cluster: &Cluster, leader: u32, key: ParentKey) -> Vec<u64> {
	let applied = cluster
		.node(leader)
		.state_machine
		.read_state(|state| state.last_applied_log_id.map_or(0, |id| id.index))
		.await;
	log_entries(cluster, leader, 1..=applied)
		.await
		.iter()
		.filter(|entry| {
			matches!(
				decision_of(entry),
				Some(DecisionCommand::Finalize { key: named, .. }) if *named == key
			)
		})
		.map(|entry| entry.log_id.index)
		.collect()
}

/// ADR 0162. Hold a real build of an earlier row at its signed report.
/// The retry leaves its child Complete while control settles its parent.
/// The first data sweep after the hold must find and refuse that child.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn split_tasks_settle_and_advance_floor_during_build_then_refuse_on_next_pass() {
	use crate::network::data_server::child_writes::PauseStage;
	use crate::storage::index::parent_intents::ParentIntentState::{Complete, Refused};
	use std::sync::atomic::Ordering;
	let time = TestTime::new();
	let (cluster, node, descriptor) = one_voter_with(&time, CUT_WINDOW).await;
	let client = public_client(&cluster, &[node], node);
	let server = cluster.node(node).data_server.clone();
	let proposals = server.decision_proposals_for_test();
	proposals.generations_paused.store(true, Ordering::Release);
	let seed = write_meta(&descriptor, 1, uuid_v7_at(time.clock.now_ms()));
	assert_eq!(
		client_write(&client, &descriptor, seed, &[7_301])
			.await
			.status,
		WriteStatus::OK
	);
	let ids = [7_302_i64];
	let meta = write_meta(&descriptor, 1, uuid_v7_at(time.clock.now_ms()));
	let key = key_of(&descriptor, &meta);
	let r = strand(&cluster, node, &client, &descriptor, meta, &ids).await;
	settle_paused(&cluster, node, true);
	advance(
		&cluster,
		&time,
		&[node].into(),
		r.reserved_ms + PARENT_SETTLEMENT_GRACE_MS + 2_000,
	)
	.await;
	let (report, release_report) =
		server.pause_coordinator_for_test(PauseStage::CertificationBeforeReport);
	proposals.generations_paused.store(false, Ordering::Release);
	reached("earlier row staged for certification", &report).await;
	let (finalize, release_retry) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let retry = tokio::spawn(async move { client_write(&client, &descriptor, meta, &ids).await });
	reached("retry before Finalize", &finalize).await;
	let index = cluster.node(node).slab.persistent_index().unwrap();
	let intent = || async { index.parent_intent(r.rsv, 0).await.unwrap().unwrap().state };
	let floor = || {
		cluster
			.node(node)
			.state_machine
			.read_state(|s| s.decisions.as_ref().unwrap().floor_ms())
	};
	assert_eq!(intent().await, Complete);
	let before = floor().await;
	// The floor proposal uses whole milliseconds. Wait for a strictly later stamp.
	tokio::time::timeout(BOUND, async {
		while time.clock.now_ms() <= before + crate::consensus::decisions::DECISION_EXPIRY_MS {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.unwrap();
	settle_paused(&cluster, node, false);
	let wakes = time.wakes(node);
	let ticket = wakes.control.request();
	wakes
		.control
		.completed(ticket, tokio::time::Instant::now() + BOUND)
		.await
		.unwrap();
	let status = until_terminal(&cluster, node, key, BOUND).await;
	assert!(
		matches!(
			status,
			crate::consensus::decisions::ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				..
			}
		),
		"{status:?}"
	);
	assert!(floor().await > before);
	assert_eq!(intent().await, Complete);
	let (swept, release_data) = server.pause_coordinator_for_test(PauseStage::CertificationStep);
	release_report.notify_one();
	reached("first certification after the held build", &swept).await;
	assert_eq!(intent().await, Refused);
	release_data.notify_one();
	release_retry.notify_one();
	let answer = tokio::time::timeout(BOUND, retry).await.unwrap().unwrap();
	assert_eq!(
		answer.mutation_commit_knowledge(),
		MutationCommitKnowledge::KNOWN_NOT_COMMITTED
	);
	drop(server);
	shut_down_on(cluster, &time).await;
}

// ADR 0171. The first Finalize belongs to an owned write even if the
// caller has already been answered. A proof round has no such exemption.
async fn held_before_finalize(rival: bool) {
	use super::write_deadline::{ReleaseOnDrop, StreamedWrite, handler_end, until_reached};
	use crate::network::data_server::{
		child_writes::PauseStage,
		proof::{proof_fault, proof_round_counts},
	};
	let time = TestTime::new();
	let (cluster, leader, d) = three_voters_on(&time).await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &d, 7310).await;
	let mut meta = write_meta(&d, 1, uuid_v7_at(time.clock.now_ms()));
	meta.deadline_remaining_millis = 1000;
	let key = key_of(&d, &meta);
	let (held, release) = cluster
		.node(primary)
		.data_server
		.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let release = ReleaseOnDrop(release);
	let mut stream = StreamedWrite::send(&cluster, primary, meta, rows(&d, &[id]), false).await;
	until_reached("before Finalize", &held).await;
	let answer = tokio::time::timeout(BOUND, stream.response(&cluster.node(primary).pool))
		.await
		.unwrap()
		.unwrap();
	assert_eq!(answer.write.status, WriteStatus::WRITE_DEADLINE_EXCEEDED);
	assert_eq!(
		answer.write.mutation_commit_knowledge(),
		MutationCommitKnowledge::INDETERMINATE
	);
	assert!(!stream.handler.is_finished());
	let parent = record_of(&cluster, key).await.unwrap();
	assert_eq!(parent.status, ParentStatus::Reserved);
	if rival {
		let newer = write_meta(&d, 1, uuid_v7_at(time.clock.now_ms()));
		let inserted =
			write_through(&cluster, primary, newer, named_rows(&d, &[(id, "winner")])).await;
		assert_committed(&inserted, "newer version");
		assert!(inserted.write.commit_hlc > parent.claim.commit_hlc);
	}
	proof_fault(key.client_uuid, 0);
	drop(release);
	handler_end("released Finalize", &mut stream).await.unwrap();
	let after = record_of(&cluster, key).await.unwrap();
	assert_eq!(after.rsv, parent.rsv);
	assert_eq!(
		proof_round_counts(key.client_uuid),
		(usize::from(rival), 0),
		"MissingProof replies and spawned requests"
	);
	if rival {
		assert_eq!(after.status, ParentStatus::Reserved);
		advance(
			&cluster,
			&time,
			&NODES.into(),
			parent.reserved_ms + PARENT_SETTLEMENT_GRACE_MS + 2_000,
		)
		.await;
		let status = until_terminal(&cluster, primary, key, BOUND).await;
		assert!(
			matches!(
				status,
				ParentStatus::Refused {
					cause: RefusalCause::GraceElapsed,
					..
				}
			),
			"{status:?}"
		);
	} else {
		assert!(
			matches!(after.status, ParentStatus::Accepted { .. }),
			"{:?}",
			after.status
		);
	}
	shut_down_on(cluster, &time).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_owned_write_still_finalizes_after_answering_the_deadline() {
	held_before_finalize(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_expired_write_needing_proof_sends_nothing_and_settles_after_grace() {
	held_before_finalize(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_expired_delete_cannot_start_its_first_finalize() {
	use super::write_deadline::ReleaseOnDrop;
	use crate::network::data_server::child_writes::PauseStage;
	let time = TestTime::new();
	let (cluster, node, d) = one_voter_on(&time).await;
	let seed = write_meta(&d, 1, uuid_v7_at(time.clock.now_ms()));
	let batch = rows(&d, &[7311]);
	let server = cluster.node(node).data_server.clone();
	let row = server
		.row_identity_and_locality_for_test(TenantId::ZERO, &d, &batch)
		.0;
	assert_committed(&write_through(&cluster, node, seed, batch).await, "seed");
	let mut delete = delete_meta(&d);
	delete.parent_write_id.client_uuid = uuid_v7_at(time.clock.now_ms());
	delete.deadline_remaining_millis = 1000;
	let key = ParentKey {
		tenant: delete.tenant_id,
		namespace: ParentNamespace::Table(d.table_object_id),
		client_uuid: delete.parent_write_id.client_uuid,
		sequence_no: delete.parent_write_id.sequence_no,
	};
	let (held, release) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let release = ReleaseOnDrop(release);
	let pending =
		tokio::spawn(async move { server.table_delete_for_test(delete, vec![row]).await });
	reached("delete before Finalize", &held).await;
	let parent = record_of(&cluster, key).await.unwrap();
	assert_eq!(parent.status, ParentStatus::Reserved);
	tokio::time::sleep(Duration::from_millis(delete.deadline_remaining_millis + 1)).await;
	drop(release);
	let answer = tokio::time::timeout(BOUND, pending).await.unwrap().unwrap();
	assert_eq!(answer.write.status, WriteStatus::WRITE_DEADLINE_EXCEEDED);
	assert_eq!(
		answer.write.mutation_commit_knowledge(),
		MutationCommitKnowledge::INDETERMINATE
	);
	assert_eq!(super::counts(&answer), [0, 0, 0]);
	let after = record_of(&cluster, key).await.unwrap();
	assert_eq!(after.rsv, parent.rsv);
	assert_eq!(after.status, ParentStatus::Reserved);
	shut_down_on(cluster, &time).await;
}
