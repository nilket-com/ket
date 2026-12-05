//! A member replaying a historical epoch edge (a restored replacement catching
//! up from its fallback epoch) compares the re-derived seed batch with the
//! replicated Migration Ledger. These controls drive that comparison through
//! the real producer (`advance_membership_epoch`: AdvanceEpoch, then
//! `build_seed_batch` committed as SeedMigration), the real reducer
//! (MigrationComplete through Raft) and the real replay path
//! (`reconcile_pending_epoch` on a control view whose visible epoch lags).
//! The bootstrap selector (`select_bootstrap_epoch`) runs the same comparison
//! over the latest edge of a recovered state, and its controls share the
//! fixture. Today mode only: ParentDecisions skips the live comparison.
//!
//! Two edge-admission controls share the quiet node: an edge whose derived
//! batch collides with the ledger on its last candidate, refused as a whole;
//! and the producer's duplicate fast path on a member configured with another
//! ring replication factor.

use super::*;
use crate::consensus::MigrationComplete;
use crate::consensus::raft_storage::SmState;
use crate::network::transport::{EpochCapabilityResolver, TransportProvider};
use crate::node::{NoDialTransportProvider, NodeBootstrapConfig, WendelonNode};
use openraft::storage::RaftLogReader;

/// The restored-replacement fixture's replication factor.
const REPLICATION_FACTOR: usize = 3;

fn n(id: u32) -> NodeId {
	NodeId { id, _reserved: 0 }
}

/// A single-node Today-mode cluster on which only the test writes ledger
/// entries: no background seeding, no sweeper completion, no lease traffic.
async fn bootstrap_quiet_node(tag: &str) -> (crate::test_support::TestDir, WendelonNode) {
	let dir = crate::test_support::TestDir::new(tag);
	let mut config = NodeBootstrapConfig::dev(1, dir.to_path_buf(), "127.0.0.1:0".into());
	config.rf = REPLICATION_FACTOR;
	let node = WendelonNode::bootstrap_single_node(config).await.unwrap();
	node.handles.epoch_reconciler.abort();
	node.handles.migration_sweeper.abort();
	node.handles.lease_manager.abort();
	(dir, node)
}

/// A control server over the node's Raft and state machine with its own view
/// of the visible epoch.
fn control_view(
	node: &WendelonNode,
	epoch_tx: watch::Sender<Arc<MembershipEpoch>>,
	epoch_rx: watch::Receiver<Arc<MembershipEpoch>>,
) -> WendelonControlServer {
	control_view_with_replication_factor(node, epoch_tx, epoch_rx, REPLICATION_FACTOR as u32)
}

/// [`control_view`] whose control server is configured with
/// `replication_factor`, as a member configured with that ring RF holds it.
fn control_view_with_replication_factor(
	node: &WendelonNode,
	epoch_tx: watch::Sender<Arc<MembershipEpoch>>,
	epoch_rx: watch::Receiver<Arc<MembershipEpoch>>,
	replication_factor: u32,
) -> WendelonControlServer {
	let resolver = Arc::new(EpochCapabilityResolver::new(epoch_rx.clone()));
	let mut providers: HashMap<TransportTier, Arc<dyn TransportProvider>> = HashMap::new();
	providers.insert(
		TransportTier::QuicIoUring,
		Arc::new(NoDialTransportProvider),
	);
	let factory = TransportProviderFactory::new(
		TransportTierSet::empty().with(TransportTier::QuicIoUring),
		providers,
		resolver,
		epoch_rx.clone(),
	);
	WendelonControlServer::new(
		node.raft.clone(),
		node.state_machine.clone(),
		node.crypto.clone(),
		node.local_node,
		epoch_tx,
		epoch_rx,
		factory,
		node.pool.clone(),
		replication_factor,
		crate::node::LEASE_TTL_MS,
		node.audit_sink.clone(),
	)
}

/// The view a lagging member holds: visible epoch `epoch`, as replicated.
fn lagging_view(
	node: &WendelonNode,
	history: &BTreeMap<u64, EpochConfig>,
	epoch: u64,
) -> (WendelonControlServer, watch::Receiver<Arc<MembershipEpoch>>) {
	let visible = membership_from_epoch_config(&history[&epoch]);
	let (epoch_tx, epoch_rx) = watch::channel(Arc::new(visible));
	let observer = epoch_rx.clone();
	(control_view(node, epoch_tx, epoch_rx), observer)
}

fn members(epoch: u64, node_one: &PeerCapabilities, others: &[u32]) -> MembershipEpoch {
	let mut peers = HashMap::new();
	peers.insert(n(1), node_one.clone());
	for id in others {
		peers.insert(
			n(*id),
			PeerCapabilities {
				address: format!("127.0.0.1:{id}"),
				tiers: TransportTierSet::empty().with(TransportTier::QuicIoUring),
				roles: NodeRoleSet::empty()
					.with(NodeRole::Data)
					.with(NodeRole::Control),
				capabilities: NodeCapabilitySet::empty(),
			},
		);
	}
	MembershipEpoch { epoch, peers }
}

/// Names of the fields in which a stored entry and a re-derived seed differ.
fn differing_fields(
	stored: &MigrationLedgerEntry,
	seed: &MigrationLedgerEntry,
) -> Vec<&'static str> {
	let MigrationLedgerEntry {
		migration_id,
		range_start,
		range_end,
		from_epoch,
		to_epoch,
		logical_owner,
		upstream_migration_id,
		source_replicas,
		migration_hlc_floor,
		state,
		completed_by,
		completed_at_hlc,
	} = stored;
	let mut fields = Vec::new();
	if *migration_id != seed.migration_id {
		fields.push("migration_id");
	}
	if *range_start != seed.range_start {
		fields.push("range_start");
	}
	if *range_end != seed.range_end {
		fields.push("range_end");
	}
	if *from_epoch != seed.from_epoch {
		fields.push("from_epoch");
	}
	if *to_epoch != seed.to_epoch {
		fields.push("to_epoch");
	}
	if *logical_owner != seed.logical_owner {
		fields.push("logical_owner");
	}
	if *upstream_migration_id != seed.upstream_migration_id {
		fields.push("upstream_migration_id");
	}
	if *source_replicas != seed.source_replicas {
		fields.push("source_replicas");
	}
	if *migration_hlc_floor != seed.migration_hlc_floor {
		fields.push("migration_hlc_floor");
	}
	if *state != seed.state {
		fields.push("state");
	}
	if *completed_by != seed.completed_by {
		fields.push("completed_by");
	}
	if *completed_at_hlc != seed.completed_at_hlc {
		fields.push("completed_at_hlc");
	}
	fields
}

/// Every re-derived seed that the stored ledger lacks or holds differently.
fn seed_comparison_report(
	expected: &[SeedMigration],
	stored: &HashMap<u64, MigrationLedgerEntry>,
) -> String {
	let mut report = String::new();
	for seed in expected {
		match stored.get(&seed.entry.migration_id) {
			Some(entry) if entry == &seed.entry => {}
			Some(entry) => report.push_str(&format!(
				"  id {} differs in {:?}\n    stored:     {entry:?}\n    re-derived: {:?}\n",
				seed.entry.migration_id,
				differing_fields(entry, &seed.entry),
				seed.entry
			)),
			None => report.push_str(&format!(
				"  id {} has no stored entry\n    re-derived: {:?}\n",
				seed.entry.migration_id, seed.entry
			)),
		}
	}
	if report.is_empty() {
		report.push_str("  every re-derived seed equals its stored entry\n");
	}
	report
}

/// The pinned descendant: the 4→5 entry over
/// [`ADVANCED_DESCENDANT_RANGE`], owned by replacement node 4.
const ADVANCED_DESCENDANT_ID: u64 = 13_126_950_735_716_632_712;
const ADVANCED_DESCENDANT_RANGE: (u64, u64) = (40_975_770_837_942_145, 44_706_428_780_052_792);
/// The pinned predecessor: the pending 3→4 entry, owned by node 1, from which
/// [`ADVANCED_DESCENDANT_ID`] chains.
const COMPLETED_PREDECESSOR_ID: u64 = 3_878_075_480_008_519_902;

/// The restored-replacement shape, deterministically: membership {1} → {1,2} →
/// {1,2,3} → {1,2} (node 3 removed) → {1,2,4} (replacement node 4), rf 3, each
/// edge seeded by the real producer. The producer view is returned so that it
/// lives as long as the test.
async fn restored_replacement_ledger(
	tag: &str,
) -> (
	crate::test_support::TestDir,
	WendelonNode,
	WendelonControlServer,
) {
	let (dir, node) = bootstrap_quiet_node(tag).await;
	let producer = control_view(&node, node.epoch_tx.clone(), node.epoch_tx.subscribe());
	let node_one = node.epoch_tx.borrow().peers[&n(1)].clone();
	for (epoch, others) in [
		(2, &[2][..]),
		(3, &[2, 3][..]),
		(4, &[2][..]),
		(5, &[2, 4][..]),
	] {
		producer
			.advance_membership_epoch(members(epoch, &node_one, others))
			.await
			.unwrap_or_else(|error| panic!("advance to epoch {epoch}: {error}"));
	}
	assert_eq!(
		node.epoch_tx.borrow().epoch,
		5,
		"premise: epoch 5 is visible"
	);
	(dir, node, producer)
}

/// The pinned descendant and predecessor as the producer seeded them. Fails
/// loudly if the fixture no longer produces that exact pair.
fn pinned_chain(seeded: &SmState) -> (MigrationLedgerEntry, MigrationLedgerEntry) {
	let (range_start, range_end) = ADVANCED_DESCENDANT_RANGE;
	assert_eq!(
		ADVANCED_DESCENDANT_ID,
		deterministic_migration_id(5, range_start, range_end),
		"premise: the pinned id is the 4→5 derivation of the pinned range"
	);
	let target = seeded
		.migrations
		.get(&ADVANCED_DESCENDANT_ID)
		.cloned()
		.unwrap_or_else(|| {
			panic!("premise: the producer seeded the pinned 4→5 entry {ADVANCED_DESCENDANT_ID}")
		});
	assert_eq!(
		(
			target.from_epoch,
			target.to_epoch,
			target.range_start,
			target.range_end,
			target.logical_owner,
			target.upstream_migration_id,
			target.state,
		),
		(
			4,
			5,
			range_start,
			range_end,
			n(4),
			Some(COMPLETED_PREDECESSOR_ID),
			MigrationState::Pending,
		),
		"premise: the pinned 4→5 entry, owned by node 4, chains from the pinned predecessor\n{target:?}"
	);
	let predecessor = seeded
		.migrations
		.get(&COMPLETED_PREDECESSOR_ID)
		.cloned()
		.unwrap_or_else(|| {
			panic!("premise: the producer seeded the pinned 3→4 entry {COMPLETED_PREDECESSOR_ID}")
		});
	assert_eq!(
		(
			predecessor.from_epoch,
			predecessor.to_epoch,
			predecessor.logical_owner,
			predecessor.state,
		),
		(3, 4, n(1), MigrationState::Pending),
		"premise: the pinned 3→4 predecessor is pending and owned by node 1\n{predecessor:?}"
	);
	assert!(
		predecessor.range_start <= target.range_end && target.range_start <= predecessor.range_end,
		"premise: the predecessor's range overlaps the descendant's\n\
		 predecessor: {predecessor:?}\n  descendant: {target:?}"
	);
	(target, predecessor)
}

/// Commit the real MigrationComplete for `entry` through Raft, by its logical
/// owner.
async fn complete_through_raft(node: &WendelonNode, entry: &MigrationLedgerEntry) {
	let completed_by = entry.logical_owner;
	node.raft
		.client_write(WendelonRequest::MigrationComplete(MigrationComplete {
			migration_id: entry.migration_id,
			range_start: entry.range_start,
			range_end: entry.range_end,
			to_epoch: entry.to_epoch,
			completed_by,
			completed_at_hlc: HybridTimestamp {
				physical_ms: 1_000,
				logical: 0,
				node_id: completed_by.id,
			},
			migration_hlc_floor: entry.migration_hlc_floor,
		}))
		.await
		.unwrap();
}

/// Complete the pinned predecessor and return the descendant as the reducer
/// rewrote it: sources collapsed onto node 1, upstream cleared.
async fn complete_pinned_predecessor(node: &WendelonNode) -> MigrationLedgerEntry {
	let (target, predecessor) = pinned_chain(&node.state_machine.state_snapshot().await);
	complete_through_raft(node, &predecessor).await;
	let advanced = node.state_machine.state_snapshot().await;
	assert_eq!(
		advanced.migrations[&predecessor.migration_id].state,
		MigrationState::Completed,
		"premise: the predecessor is completed"
	);
	let stored_target = advanced.migrations[&target.migration_id].clone();
	assert_eq!(
		(
			stored_target.state,
			stored_target.upstream_migration_id,
			stored_target.source_replicas.clone()
		),
		(MigrationState::Pending, None, vec![n(1)]),
		"premise: the reducer advanced the descendant onto the completed predecessor"
	);
	stored_target
}

/// A 4→5 entry is seeded while its 3→4 predecessor is pending, so it chains
/// from it; both are pinned by id. The predecessor's logical owner (node 1)
/// then commits MigrationComplete through Raft, and the reducer rewrites the
/// descendant's sources and upstream. That ordering is deliberate here; on a
/// live cluster nothing orders the leader's sweeper against a joiner's replay.
///
/// A member whose visible epoch is 4 then replays the historical 4→5 edge
/// through `reconcile_pending_epoch`. Intended behaviour: the replay succeeds
/// and the stored, advanced entry is preserved unchanged. The completion is of
/// the PREDECESSOR (3→4) entry, not a direct completion of the 4→5 entry.
#[tokio::test]
async fn replay_of_a_historical_edge_preserves_an_entry_advanced_by_its_predecessors_completion() {
	let (_dir, node, producer) = restored_replacement_ledger("seed-replay-advanced-entry").await;
	let stored_target = complete_pinned_predecessor(&node).await;

	let advanced = node.state_machine.state_snapshot().await;
	let history = advanced.epoch_history.clone();
	let stored_before = advanced.migrations.clone();
	// The same derivation the replay performs.
	let rederived = build_seed_batch(
		&membership_from_epoch_config(&history[&4]),
		&membership_from_epoch_config(&history[&5]),
		REPLICATION_FACTOR,
		&advanced,
	)
	.unwrap();
	drop(advanced);
	let target_seed = rederived
		.iter()
		.find(|seed| seed.entry.migration_id == ADVANCED_DESCENDANT_ID)
		.map(|seed| &seed.entry);
	let record = |replay: &str| {
		format!(
			"replay of the 4→5 edge from visible epoch 4: {replay}\n\
			 completed predecessor (3→4, by node 1): id {COMPLETED_PREDECESSOR_ID}\n\
			 target id {ADVANCED_DESCENDANT_ID}\n  stored:     {stored_target:?}\n  \
			 re-derived: {target_seed:?}\n  differing fields: {:?}\n\
			 every re-derived 4→5 seed against the advanced ledger:\n{}",
			target_seed.map(|seed| differing_fields(&stored_target, seed)),
			seed_comparison_report(&rederived, &stored_before),
		)
	};
	let seed = target_seed.unwrap_or_else(|| {
		panic!(
			"premise: the re-derivation yields the pinned id\n{}",
			record("not yet run")
		)
	});
	assert_eq!(
		(
			differing_fields(&stored_target, seed),
			stored_target.source_replicas.clone(),
			seed.source_replicas.clone(),
		),
		(vec!["source_replicas"], vec![n(1)], vec![n(1), n(2)]),
		"premise: the stored and re-derived entries differ only in source_replicas, \
		 [1] stored against [1, 2] re-derived\n{}",
		record("not yet run")
	);

	let (replaying, visible) = lagging_view(&node, &history, 4);
	let replay = replaying.reconcile_pending_epoch().await;
	let stored_after = node
		.state_machine
		.state_snapshot()
		.await
		.migrations
		.get(&ADVANCED_DESCENDANT_ID)
		.cloned();
	let record = record(&format!("{replay:?}"));
	assert!(replay.is_ok(), "the replay must succeed\n{record}");
	assert_eq!(
		stored_after.as_ref(),
		Some(&stored_target),
		"the advanced entry must be preserved unchanged\n{record}"
	);
	assert_eq!(
		visible.borrow().epoch,
		5,
		"the replay publishes epoch 5\n{record}"
	);

	drop(replaying);
	drop(producer);
	node.shutdown().await.unwrap();
}

/// A stored entry under a re-derived seed's id whose logical owner differs is a
/// genuine identity conflict, not a lifecycle advance: the same replay refuses
/// it with InvalidData and leaves the ledger and the visible epoch alone.
#[tokio::test]
async fn replay_of_a_historical_edge_refuses_a_stored_entry_with_another_owner() {
	let (_dir, node) = bootstrap_quiet_node("seed-replay-owner-conflict").await;
	let node_one = node.epoch_tx.borrow().peers[&n(1)].clone();
	let genesis = node.state_machine.state_snapshot().await;
	let from_cfg = genesis.epoch_history[&1].clone();
	let next = members(2, &node_one, &[2]);
	let expected = build_seed_batch(
		&membership_from_epoch_config(&from_cfg),
		&next,
		REPLICATION_FACTOR,
		&genesis,
	)
	.unwrap();
	drop(genesis);
	let mut conflicting = expected
		.first()
		.cloned()
		.expect("premise: adding node 2 moves ranges");
	assert_eq!(
		conflicting.entry.logical_owner,
		n(2),
		"premise: node 2 takes the range"
	);
	conflicting.entry.logical_owner = n(1);

	node.raft
		.client_write(WendelonRequest::SeedMigration(conflicting.clone()))
		.await
		.unwrap();
	node.raft
		.client_write(WendelonRequest::AdvanceEpoch(AdvanceEpochRecord {
			from: from_cfg,
			to: epoch_config_from_membership(&next),
		}))
		.await
		.unwrap();

	let history = node.state_machine.state_snapshot().await.epoch_history;
	let (replaying, visible) = lagging_view(&node, &history, 1);
	let error = replaying
		.reconcile_pending_epoch()
		.await
		.expect_err("a different logical owner under the same id is refused");
	assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
	assert_eq!(
		error.to_string(),
		format!(
			"migration_id {} already exists with different contents",
			conflicting.entry.migration_id
		)
	);
	let stored = node.state_machine.state_snapshot().await.migrations;
	assert_eq!(
		stored.get(&conflicting.entry.migration_id),
		Some(&conflicting.entry),
		"the refused replay leaves the stored entry alone"
	);
	assert_eq!(
		visible.borrow().epoch,
		1,
		"the refused replay publishes nothing"
	);

	drop(replaying);
	node.shutdown().await.unwrap();
}

/// `select_bootstrap_epoch` as node bootstrap calls it: over the recovered
/// state machine snapshot, with the node's replication factor. The history is
/// non-empty, so the fallback (a fresh store's single-node genesis) is never
/// consulted; genesis epoch 1 stands in for it.
fn select_on_recovered_state(snapshot: &SmState) -> std::io::Result<MembershipEpoch> {
	let fallback = membership_from_epoch_config(&snapshot.epoch_history[&1]);
	select_bootstrap_epoch(snapshot, &fallback, REPLICATION_FACTOR)
}

/// Asserts the selector returned the latest epoch (5). The message records the
/// selector's outcome and every re-derived 4→5 seed against the recovered
/// ledger, with the fields in which each differs.
fn assert_selects_latest(
	snapshot: &SmState,
	selected: std::io::Result<MembershipEpoch>,
	context: &str,
) {
	let rederived = build_seed_batch(
		&membership_from_epoch_config(&snapshot.epoch_history[&4]),
		&membership_from_epoch_config(&snapshot.epoch_history[&5]),
		REPLICATION_FACTOR,
		snapshot,
	);
	let record = format!(
		"{context}\n\
		 select_bootstrap_epoch over the latest edge 4→5: {:?}\n\
		 every re-derived 4→5 seed against the recovered ledger:\n{}",
		selected.as_ref().map(|epoch| epoch.epoch),
		match rederived {
			Ok(batch) => seed_comparison_report(&batch, &snapshot.migrations),
			Err(error) => format!("  the re-derivation failed: {error}\n"),
		}
	);
	let selected =
		selected.unwrap_or_else(|_| panic!("the selector must return the latest epoch\n{record}"));
	let latest = membership_from_epoch_config(&snapshot.epoch_history[&5]);
	assert!(
		selected.epoch == 5 && membership_eq(&selected, &latest),
		"the selector must return the latest epoch, got epoch {}\n{record}",
		selected.epoch
	);
}

/// Positive control for the bootstrap selector: every latest-edge (4→5) seed is
/// stored exactly as the producer wrote it, so the selector returns epoch 5.
///
/// A selector refusal in this group establishes a bootstrap-path defect at the
/// selector (node bootstrap propagates it through `?`). It is NOT an observed
/// same-store restart: no node is reopened here.
#[tokio::test]
async fn bootstrap_selector_returns_the_latest_epoch_over_an_untouched_latest_edge() {
	let (_dir, node, producer) = restored_replacement_ledger("bootstrap-selector-untouched").await;
	let recovered = node.state_machine.state_snapshot().await;
	assert!(
		recovered
			.migrations
			.values()
			.any(|entry| entry.to_epoch == 5),
		"premise: the latest edge seeds entries"
	);
	assert!(
		recovered
			.migrations
			.values()
			.all(|entry| entry.state == MigrationState::Pending),
		"premise: no entry is completed"
	);
	let selected = select_on_recovered_state(&recovered);
	assert_selects_latest(
		&recovered,
		selected,
		"positive control: every latest-edge seed as the producer wrote it",
	);

	drop(producer);
	node.shutdown().await.unwrap();
}

/// The pinned directly completed latest-edge entry: the unchained 4→5 entry
/// over [`DIRECTLY_COMPLETED_RANGE`], owned by replacement node 4.
const DIRECTLY_COMPLETED_ID: u64 = 7_003_007_240_141_632_515;
const DIRECTLY_COMPLETED_RANGE: (u64, u64) = (1_291_848_899_651_641_690, 1_454_563_632_565_281_735);

/// The latest edge's entry is completed directly: its logical owner (node 4)
/// commits MigrationComplete through Raft for the pinned unchained 4→5 seed
/// [`DIRECTLY_COMPLETED_ID`]. Intended behaviour: the selector still returns
/// epoch 5, since the edge's seeds are durable.
///
/// A selector refusal here establishes a bootstrap-path defect at the selector
/// (node bootstrap propagates it through `?`). It is NOT an observed same-store
/// restart: no node is reopened here.
#[tokio::test]
async fn bootstrap_selector_returns_the_latest_epoch_after_a_latest_edge_entry_completes() {
	let (_dir, node, producer) =
		restored_replacement_ledger("bootstrap-selector-latest-completed").await;
	let seeded = node.state_machine.state_snapshot().await;
	let (range_start, range_end) = DIRECTLY_COMPLETED_RANGE;
	assert_eq!(
		DIRECTLY_COMPLETED_ID,
		deterministic_migration_id(5, range_start, range_end),
		"premise: the pinned id is the 4→5 derivation of the pinned range"
	);
	let completed = seeded
		.migrations
		.get(&DIRECTLY_COMPLETED_ID)
		.cloned()
		.unwrap_or_else(|| {
			panic!("premise: the producer seeded the pinned 4→5 entry {DIRECTLY_COMPLETED_ID}")
		});
	assert_eq!(
		(
			completed.from_epoch,
			completed.to_epoch,
			completed.range_start,
			completed.range_end,
			completed.logical_owner,
			completed.upstream_migration_id,
			completed.state,
		),
		(
			4,
			5,
			range_start,
			range_end,
			n(4),
			None,
			MigrationState::Pending,
		),
		"premise: the pinned entry is a pending, unchained 4→5 seed owned by node 4\n{completed:?}"
	);
	drop(seeded);

	complete_through_raft(&node, &completed).await;
	let recovered = node.state_machine.state_snapshot().await;
	assert_eq!(
		recovered.migrations[&completed.migration_id].state,
		MigrationState::Completed,
		"premise: the latest-edge entry is completed"
	);
	let selected = select_on_recovered_state(&recovered);
	assert_selects_latest(
		&recovered,
		selected,
		&format!(
			"directly completed latest-edge entry: id {} (4→5, range {}..{}, by node {})",
			completed.migration_id,
			completed.range_start,
			completed.range_end,
			completed.logical_owner.id
		),
	);

	drop(producer);
	node.shutdown().await.unwrap();
}

/// A latest-edge entry is rewritten by its predecessor's completion: the pinned
/// 3→4 predecessor completes (by node 1), and the reducer collapses the pinned
/// 4→5 descendant's sources onto node 1 and clears its upstream. Intended
/// behaviour: the selector still returns epoch 5, since the edge's seeds are
/// durable.
///
/// A selector refusal here establishes a bootstrap-path defect at the selector
/// (node bootstrap propagates it through `?`). It is NOT an observed same-store
/// restart: no node is reopened here.
#[tokio::test]
async fn bootstrap_selector_returns_the_latest_epoch_after_a_completion_rewrites_a_latest_edge_entry()
 {
	let (_dir, node, producer) =
		restored_replacement_ledger("bootstrap-selector-descendant-rewritten").await;
	complete_pinned_predecessor(&node).await;
	let recovered = node.state_machine.state_snapshot().await;
	let selected = select_on_recovered_state(&recovered);
	assert_selects_latest(
		&recovered,
		selected,
		&format!(
			"completed predecessor {COMPLETED_PREDECESSOR_ID} (3→4, by node 1) rewrote \
			 latest-edge entry {ADVANCED_DESCENDANT_ID} (4→5)"
		),
	);

	drop(producer);
	node.shutdown().await.unwrap();
}

/// Names of the state machine fields in which `after` differs from `before`,
/// every field but the Raft bookkeeping position `last_applied_log_id`. Map
/// fields compare by content (`HashMap` equality ignores iteration order). The
/// destructuring is exhaustive, so a new field must be placed here.
fn differing_domain_fields(before: &SmState, after: &SmState) -> Vec<&'static str> {
	let SmState {
		last_applied_log_id: _,
		last_membership,
		epoch_history,
		leases,
		e_safe_watermarks,
		last_e_safe_index,
		tiered_slabs,
		incarnations,
		op_tables,
		slab_terminal,
		migrations,
		tombstones,
		tenants,
		tenant_keysets,
		revoked_actor_keys,
		table_schemas,
		logical_types,
		secondary_indexes,
		table_lifecycle,
		table_drop_fences,
		table_drop_outcomes,
		ctas_sagas,
		materialization_certificates,
		table_drop_tombstones,
		table_drop_reclaim_debts,
		decisions,
		root_check,
		pd_finalize_indices,
	} = before;
	let mut fields = Vec::new();
	macro_rules! compare {
		($($field:ident),* $(,)?) => {
			$(
				if *$field != after.$field {
					fields.push(stringify!($field));
				}
			)*
		};
	}
	compare!(
		last_membership,
		epoch_history,
		leases,
		e_safe_watermarks,
		last_e_safe_index,
		tiered_slabs,
		incarnations,
		op_tables,
		slab_terminal,
		migrations,
		tombstones,
		tenants,
		tenant_keysets,
		revoked_actor_keys,
		table_schemas,
		logical_types,
		secondary_indexes,
		table_lifecycle,
		table_drop_fences,
		table_drop_outcomes,
		ctas_sagas,
		materialization_certificates,
		table_drop_tombstones,
		table_drop_reclaim_debts,
		decisions,
		root_check,
		pd_finalize_indices,
	);
	fields
}

/// The ledger ids added, removed and changed between two states, in sorted
/// order.
fn ledger_delta(before: &SmState, after: &SmState) -> String {
	let before: BTreeMap<u64, &MigrationLedgerEntry> =
		before.migrations.iter().map(|(id, e)| (*id, e)).collect();
	let after: BTreeMap<u64, &MigrationLedgerEntry> =
		after.migrations.iter().map(|(id, e)| (*id, e)).collect();
	let added: Vec<u64> = after
		.keys()
		.filter(|id| !before.contains_key(id))
		.copied()
		.collect();
	let removed: Vec<u64> = before
		.keys()
		.filter(|id| !after.contains_key(id))
		.copied()
		.collect();
	let changed: Vec<u64> = before
		.iter()
		.filter(|(id, entry)| after.get(id).is_some_and(|now| now != *entry))
		.map(|(id, _)| *id)
		.collect();
	format!("added {added:?}; removed {removed:?}; changed {changed:?}")
}

/// The pinned late collision: the last 1→2 seed in sorted-id order on the quiet
/// node (rf 3, membership {1} → {1, 2}).
const LATE_COLLISION_ID: u64 = 18_082_749_945_015_079_470;

/// Each log entry by index and kind; an AdvanceEpoch with its edge.
fn describe_entries(
	entries: &[openraft::Entry<crate::consensus::core::WendelonTypeConfig>],
) -> Vec<String> {
	entries
		.iter()
		.map(|entry| {
			let kind = match &entry.payload {
				openraft::EntryPayload::Blank => "Blank".to_owned(),
				openraft::EntryPayload::Membership(_) => "Membership".to_owned(),
				openraft::EntryPayload::Normal(WendelonRequest::AdvanceEpoch(record)) => {
					format!("AdvanceEpoch {}→{}", record.from.epoch, record.to.epoch)
				}
				openraft::EntryPayload::Normal(request) => format!("{request:?}")
					.split(['(', ' ', '{'])
					.next()
					.unwrap_or_default()
					.to_owned(),
			};
			format!("{}: {kind}", entry.log_id.index)
		})
		.collect()
}

/// An epoch edge whose derived seed batch collides with the ledger on its LAST
/// candidate (sorted-id order, the order admission checks them) is refused as
/// a whole. The collision is placed with the test hook: an entry under the id
/// the last derived seed takes, with a different logical owner. The edge is
/// then applied through the real producer (`advance_membership_epoch`, which
/// commits AdvanceEpoch through Raft).
///
/// Intended behaviour: the producer returns the refusal, naming the colliding
/// id; the whole domain state (every state machine field but
/// `last_applied_log_id`: epoch history, ledger, recorded Raft membership,
/// E_safe watermarks and the rest) equals the state before the entry; the
/// refused entry still advances `last_applied_log_id`; the visible epoch is
/// unchanged.
///
/// The comparison is bound to the one AdvanceEpoch entry. The node's two
/// runtime Finalize producers (the CDC locality heartbeat, which commits a
/// heartbeat Finalize per quiet primary locality each interval, and the
/// pending-finalization reconciler) are stopped and drained first, and the
/// applied interval between the two snapshots is read back from the Raft log
/// and must hold exactly that AdvanceEpoch.
#[tokio::test]
async fn an_epoch_edge_whose_last_derived_seed_collides_is_refused_with_the_domain_state_unchanged()
{
	let (_dir, node) = bootstrap_quiet_node("edge-late-collision").await;
	node.handles.cdc_locality_heartbeat.abort();
	node.handles.pending_finalization_reconciler.abort();
	// Drain: a proposal either producer queued before it stopped is appended
	// ahead of this barrier and applied before the wait below returns.
	node.raft.ensure_linearizable().await.unwrap();
	let appended = node.raft.metrics().borrow().last_log_index.unwrap_or(0);
	node.raft
		.wait(Some(std::time::Duration::from_secs(30)))
		.applied_index_at_least(Some(appended), "drain the stopped producers")
		.await
		.unwrap();
	let producer = control_view(&node, node.epoch_tx.clone(), node.epoch_tx.subscribe());
	let node_one = node.epoch_tx.borrow().peers[&n(1)].clone();
	let genesis = node.state_machine.state_snapshot().await;
	assert_eq!(
		(
			genesis.epoch_history.keys().next_back().copied(),
			node.epoch_tx.borrow().epoch,
			genesis.migrations.len(),
		),
		(Some(1), 1, 0),
		"premise: epoch 1 is the latest recorded and visible epoch, and the ledger is empty"
	);
	let next = members(2, &node_one, &[2]);
	let batch = build_seed_batch(
		&membership_from_epoch_config(&genesis.epoch_history[&1]),
		&next,
		REPLICATION_FACTOR,
		&genesis,
	)
	.unwrap();
	let ids: BTreeSet<u64> = batch.iter().map(|seed| seed.entry.migration_id).collect();
	assert!(
		batch.len() >= 2 && ids.len() == batch.len(),
		"premise: the 1→2 edge derives at least two seeds with distinct ids; {} seeds, {} ids",
		batch.len(),
		ids.len()
	);
	let last_id = *ids.last().unwrap();
	assert_eq!(
		last_id, LATE_COLLISION_ID,
		"premise: the last 1→2 seed in sorted-id order is the pinned id"
	);
	let derivation_position = batch
		.iter()
		.position(|seed| seed.entry.migration_id == last_id)
		.unwrap();
	let derived = batch[derivation_position].entry.clone();
	let mut colliding = derived.clone();
	colliding.logical_owner = if derived.logical_owner == n(1) {
		n(2)
	} else {
		n(1)
	};
	assert_eq!(
		differing_fields(&colliding, &derived),
		vec!["logical_owner"],
		"premise: the colliding entry differs from the derived seed only in its logical owner"
	);
	drop(genesis);

	node.state_machine
		.seed_migration_for_test(colliding.clone())
		.await;
	let before = node.state_machine.state_snapshot().await;
	assert_eq!(
		before.migrations,
		HashMap::from([(last_id, colliding.clone())]),
		"premise: the ledger holds exactly the colliding entry"
	);

	let result = producer.advance_membership_epoch(next).await;
	let after = node.state_machine.state_snapshot().await;
	let changed = differing_domain_fields(&before, &after);
	let visible_epoch = node.epoch_tx.borrow().epoch;
	let before_index = before.last_applied_log_id.map_or(0, |id| id.index);
	let after_index = after.last_applied_log_id.map_or(0, |id| id.index);
	let mut reader = node.log_store.clone();
	let interval = reader
		.try_get_log_entries(before_index + 1..=after_index)
		.await
		.unwrap();
	let whole_log = reader.try_get_log_entries(1..=after_index).await.unwrap();
	let record = format!(
		"advance_membership_epoch 1→2: {result:?}\n\
		 derived batch: {} seeds; colliding id {last_id} is last in sorted-id order \
		 (position {derivation_position} of {} in derivation order)\n\
		 colliding entry: {colliding:?}\n\
		 derived seed:    {derived:?}\n\
		 domain fields changed: {changed:?}\n\
		 epoch history before: {:?}\n\
		 epoch history after:  {:?}\n\
		 ledger: {}\n\
		 last_applied_log_id: {:?} -> {:?}\n\
		 applied interval: {:?}\n\
		 whole log: {:?}\n\
		 visible epoch: {visible_epoch}",
		batch.len(),
		batch.len(),
		before.epoch_history.keys().collect::<Vec<_>>(),
		after.epoch_history.keys().collect::<Vec<_>>(),
		ledger_delta(&before, &after),
		before.last_applied_log_id,
		after.last_applied_log_id,
		describe_entries(&interval),
		describe_entries(&whole_log),
	);
	assert!(
		matches!(
			interval.as_slice(),
			[entry] if matches!(
				&entry.payload,
				openraft::EntryPayload::Normal(WendelonRequest::AdvanceEpoch(edge))
					if edge.from.epoch == 1 && edge.to.epoch == 2
			)
		),
		"premise: the applied interval between the snapshots is exactly the 1→2 \
		 AdvanceEpoch\n{record}"
	);
	// On this base the refusal is the producer's InvalidData, whose text names
	// the id. Once the reducer refuses the edge, the typed
	// `MigrationIdCollision { migration_id }` response is required instead.
	assert!(
		result
			.as_ref()
			.is_err_and(|error| error.to_string().contains(&LATE_COLLISION_ID.to_string())),
		"the producer must return the refusal, naming colliding id {LATE_COLLISION_ID}\n{record}"
	);
	assert!(
		changed.is_empty(),
		"the refused edge must leave the whole domain state as it was\n{record}"
	);
	assert!(
		after.last_applied_log_id > before.last_applied_log_id,
		"the refused entry still advances last_applied_log_id\n{record}"
	);
	assert_eq!(
		visible_epoch, 1,
		"the refused edge publishes nothing\n{record}"
	);

	drop(producer);
	node.shutdown().await.unwrap();
}

/// The producer's duplicate fast path (`commit_epoch_transition_locked` finds
/// the edge already recorded and returns before any Raft write) on a member
/// configured with a ring replication factor other than the cluster's. The
/// cluster forms and records 1→2 with rf 3; a control server over the same Raft
/// and state machine, configured with rf 2, then commits the same edge.
///
/// Intended behaviour: the rf 2 member is refused (a replication factor
/// mismatch), not confirmed, and nothing is written to Raft. Positive control:
/// the same call from an rf 3 control server returns `Ok` with no Raft write.
#[tokio::test]
async fn a_recorded_edge_is_not_confirmed_to_a_member_configured_with_another_replication_factor() {
	let (_dir, node) = bootstrap_quiet_node("edge-duplicate-rf-mismatch").await;
	let producer = control_view(&node, node.epoch_tx.clone(), node.epoch_tx.subscribe());
	let node_one = node.epoch_tx.borrow().peers[&n(1)].clone();
	let next = members(2, &node_one, &[2]);
	producer
		.advance_membership_epoch(next.clone())
		.await
		.unwrap();
	let history = node.state_machine.state_snapshot().await.epoch_history;
	assert_eq!(
		(
			history.get(&2),
			history.keys().next_back().copied(),
			node.epoch_tx.borrow().epoch
		),
		(Some(&epoch_config_from_membership(&next)), Some(2), 2),
		"premise: the 1→2 edge is recorded, latest and visible"
	);
	let from = membership_from_epoch_config(&history[&1]);
	let raft_position = || async {
		let last_log_index = node.raft.metrics().borrow().last_log_index;
		(
			last_log_index,
			node.state_machine.last_applied_log_index().await,
		)
	};
	let view = |replication_factor: u32| {
		let (epoch_tx, epoch_rx) = watch::channel(Arc::new(next.clone()));
		control_view_with_replication_factor(&node, epoch_tx, epoch_rx, replication_factor)
	};

	let matching = view(REPLICATION_FACTOR as u32);
	let position_before = raft_position().await;
	let confirmed = matching.commit_epoch_transition_locked(&from, &next).await;
	let position_after = raft_position().await;
	assert!(
		confirmed.is_ok() && position_after == position_before,
		"positive control: the rf {REPLICATION_FACTOR} member is confirmed with no Raft write; \
		 {confirmed:?}, (last log index, last applied) {position_before:?} -> {position_after:?}"
	);

	let mismatched_rf = REPLICATION_FACTOR as u32 - 1;
	let mismatched = view(mismatched_rf);
	let result = mismatched
		.commit_epoch_transition_locked(&from, &next)
		.await;
	let position_after_mismatch = raft_position().await;
	let record = format!(
		"commit_epoch_transition_locked 1→2 on an rf {mismatched_rf} member of an rf \
		 {REPLICATION_FACTOR} cluster: {result:?}\n\
		 (last log index, last applied): {position_after:?} -> {position_after_mismatch:?}"
	);
	assert!(
		result.is_err(),
		"a member configured with another replication factor must be refused\n{record}"
	);
	assert_eq!(
		position_after_mismatch, position_after,
		"the refusal writes nothing to Raft\n{record}"
	);

	drop(mismatched);
	drop(matching);
	drop(producer);
	node.shutdown().await.unwrap();
}
