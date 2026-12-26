use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn excluding_generation_uses_the_sweepers_applied_finalize() {
	assert_generation_excludes_drop(true).await;
}

pub(super) async fn assert_stored_finalize(cluster: &Cluster, drop_id: DropOperationId, f: u64) {
	until_applied(cluster, &NODES[..1], f).await;
	let (outcome, tombstone) = cluster
		.node(NODES[0])
		.state_machine
		.read_state(|state| {
			(
				state
					.table_drop_outcomes
					.get(drop_id.tenant_id, drop_id.table_object_id)
					.copied(),
				state
					.table_drop_tombstones
					.get(drop_id.tenant_id, drop_id.table_object_id)
					.copied(),
			)
		})
		.await;
	assert_eq!(
		outcome,
		Some(TableDropOutcome {
			operation_id: drop_id,
			finalize_log_index: f,
		})
	);
	let tombstone = tombstone.expect("the logical finalize stored its tombstone");
	assert_eq!(tombstone.operation_id, drop_id);
	assert_eq!(tombstone.finalize_log_index, f);
	assert!(f > tombstone.fence_log_index);
	eprintln!(
		"ADR 0145 GREEN: stored F = {f} for {drop_id:?} after Prepare {}",
		tombstone.fence_log_index
	);
}

pub(in crate::node::parent_decisions_cluster_tests) struct DropRollForwardHold(
	Vec<Arc<AtomicBool>>,
);

impl DropRollForwardHold {
	pub(in crate::node::parent_decisions_cluster_tests) fn arm(cluster: &Cluster) -> Self {
		let hold = Self(
			NODES
				.iter()
				.map(|&node| {
					cluster
						.node(node)
						.data_server
						.decision_peer_for_test()
						.skip_drop_roll_forward
						.clone()
				})
				.collect(),
		);
		for flag in &hold.0 {
			assert!(!flag.swap(true, Ordering::AcqRel));
		}
		hold
	}
}

impl Drop for DropRollForwardHold {
	fn drop(&mut self) {
		for flag in &self.0 {
			flag.store(false, Ordering::Release);
		}
	}
}

async fn assert_prepared_without_outcome(
	cluster: &Cluster,
	drop_id: DropOperationId,
	prepare_index: u64,
) {
	for node in NODES {
		let (fence, outcome) = cluster
			.node(node)
			.state_machine
			.read_state(|state| {
				(
					state
						.table_drop_fences
						.get(drop_id.tenant_id, drop_id.table_object_id)
						.copied(),
					state
						.table_drop_outcomes
						.get(drop_id.tenant_id, drop_id.table_object_id)
						.copied(),
				)
			})
			.await;
		let fence = fence.unwrap_or_else(|| panic!("node {node} lost the applied Prepare"));
		assert_eq!(fence.operation_id, drop_id, "node {node}");
		assert_eq!(fence.fence_log_index, prepare_index, "node {node}");
		assert_eq!(outcome, None, "node {node}");
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_applied_prepare_without_finalize_reaches_the_named_deadline() {
	let Certified {
		mut cluster,
		table_t,
		..
	} = certified(2).await;
	let hold = DropRollForwardHold::arm(&cluster);
	let (drop_id, prepare_index) = prepare_drop(&cluster, &table_t).await;
	until_applied(&cluster, &NODES, prepare_index).await;
	assert_prepared_without_outcome(&cluster, drop_id, prepare_index).await;

	let deadline = Instant::now() + Duration::from_millis(750);
	let result = wait_for_drop_outcome(&cluster, drop_id, prepare_index, deadline).await;
	let expired = Instant::now() >= deadline;
	assert_prepared_without_outcome(&cluster, drop_id, prepare_index).await;
	assert!(hold.0.iter().all(|flag| flag.load(Ordering::Acquire)));
	for node in NODES {
		cluster.stop(node, false).await;
	}
	drop(hold);

	assert!(expired);
	let error = result.expect_err("the held Prepare must time out");
	assert_eq!(error, DropFinalizeWaitError::Deadline);
	assert_eq!(error.to_string(), "drop never finalized");
	eprintln!("ADR 0145 deadline: {error} for {drop_id:?} at Prepare {prepare_index}");
}
