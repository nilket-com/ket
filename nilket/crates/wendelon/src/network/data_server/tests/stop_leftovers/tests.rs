//! A node stopped in the middle of its own compaction (Wendelon ADR 0176).
use super::*;
use crate::schema::ManifestEpoch;
use crate::storage::index::LsmInstallKind;
use crate::storage::manager::fence_tests::wait_for_what_the_stop_left;
use tokio::time::Instant;

/// `before` is the epoch the stopped node had in memory. An accepted job raises it there first
/// and on disk after, so right after the reopen it may be lower, by at most one for each job the
/// stop left. Once those are finished it is not lower.
pub(super) async fn the_epoch_survives_the_stop(
	slab: &SlabManager,
	before: ManifestEpoch,
	deadline: Instant,
) {
	let jobs = slab.startup_lsm_seed_for_test().len() as u64;
	let at_open = slab.compaction_manifest_snapshot().manifest_epoch;
	assert!(
		at_open.get() + jobs >= before.get(),
		"the {jobs} jobs the stop left do not explain the epoch: {before:?} before the restart, {at_open:?} after"
	);
	wait_for_what_the_stop_left(slab, deadline).await;
	let settled = slab.compaction_manifest_snapshot().manifest_epoch;
	assert!(
		settled >= before,
		"the epoch is not lower: {before:?} before the restart, {settled:?} after"
	);
}

/// The node's own service compacts real writes and is held inside its first install. The node is
/// stopped there and a fresh one opens on the same directory. Its ordinary resolver finishes the
/// install or cancels it; the epoch and every row are as before the stop.
async fn a_compaction_cut_by_the_stop_ends_after_the_reopen(accepted: bool) {
	let deadline = Instant::now() + Duration::from_secs(240);
	let dir = bootstrap_tempdir("stop-in-compaction");
	let mut cfg = NodeBootstrapConfig::dev(38, dir.to_path_buf(), "127.0.0.1:0".into());
	cfg.slab_max_bytes = 8 * 1024;
	let node = WendelonNode::bootstrap_single_node(cfg.clone())
		.await
		.unwrap();
	leads_and_holds_its_leases(&node, deadline).await;
	let descriptor = typed_table_descriptor();
	node.raft
		.client_write(WendelonRequest::SchemaUpdate(typed_table_schema_update(
			&descriptor,
		)))
		.await
		.unwrap();
	let (entered, release) = node.slab.hold_compaction_install_for_test(accepted);

	let mut expected = std::collections::BTreeMap::new();
	let mut as_of = hlc(1, 0, 1);
	let mut id = 0_i64;
	while entered.try_acquire().is_err() {
		assert!(Instant::now() < deadline, "no compaction after {id} writes");
		id += 1;
		let name = format!("value-{id}-{}", "x".repeat(256));
		let batch = typed_table_batch_with_names(vec![(id, name.as_str())]);
		let mut meta = typed_table_meta(&descriptor, batch.num_rows());
		meta.parent_write_id.sequence_no = 10_000 + id as u64;
		let (written, _) = node.data_server.table_write(meta, batch).await.unwrap();
		assert_eq!(written.write.status, WriteStatus::OK, "{written:?}");
		as_of = written.write.commit_hlc;
		expected.insert(id, name);
		tokio::time::sleep(Duration::from_millis(5)).await;
	}

	// Held: its intent is on disk. If the ring accepted it, memory is one epoch ahead of disk.
	let before = node.slab.compaction_manifest_snapshot().manifest_epoch;
	let intents = node
		.slab
		.durable_index_snapshot_for_test()
		.await
		.lsm_install_intents;
	let [intent] = intents.as_slice() else {
		panic!("premise: one install in progress: {intents:?}");
	};
	assert_eq!(intent.kind, LsmInstallKind::Control, "premise");
	assert!(!intent.commit.is_lsm_gc_lifecycle_commit(), "premise");
	assert_eq!(
		before.get(),
		intent.commit.manifest_epoch_pre.get() + u64::from(accepted),
		"premise: the held install, accepted {accepted}"
	);
	let job = intent.commit.job_id;
	shutdown_lease_node(node).await;
	drop(release);

	let reopened = WendelonNode::bootstrap_single_node(cfg).await.unwrap();
	let seeds = reopened.slab.startup_lsm_seed_for_test();
	assert!(
		matches!(seeds.as_slice(), [seed] if seed.job == job),
		"premise: the reopen found the install: {seeds:?}"
	);
	the_epoch_survives_the_stop(&reopened.slab, before, deadline).await;
	leads_and_holds_its_leases(&reopened, deadline).await;
	assert_eq!(
		all_rows_through_the_query_path(&reopened, &descriptor, as_of).await,
		expected,
		"every row, exactly, after the reopen"
	);
	shutdown_lease_node(reopened).await;
}

async fn leads_and_holds_its_leases(node: &WendelonNode, deadline: Instant) {
	while node.raft.current_leader().await != Some(node.local_node.id) {
		assert!(Instant::now() < deadline, "no leader");
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	node.data_server
		.refresh_leases_once(&node.ring, &*node.clock, 600_000)
		.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_right_after_the_ring_accepted_a_compaction_loses_no_epoch_and_no_row() {
	a_compaction_cut_by_the_stop_ends_after_the_reopen(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_before_the_ring_was_asked_for_a_compaction_loses_no_epoch_and_no_row() {
	a_compaction_cut_by_the_stop_ends_after_the_reopen(false).await;
}
