//! ADR 0173. Change admission after the coordinator has finished its local checks.
use super::*;
use crate::client::WriteRefusal;
use crate::network::data_server::child_writes::{MutationCutFault, PauseStage};

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn insert_reports_the_minimum_that_rose_after_building_the_claim() {
	minimum_race(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn delete_reports_the_minimum_that_rose_after_building_the_claim() {
	minimum_race(true).await;
}

async fn minimum_race(delete: bool) {
	let (cluster, leader, d) = ready().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &d, 0).await;
	let server = cluster.node(primary).data_server.clone();
	let (ready, release) = server.pause_coordinator_for_test(PauseStage::StampedBeforeReserve);
	let row = multi_row_delete::identity_of(&cluster, leader, &d, id);
	let write = write_meta(&d, 1, uuid_v7());
	let remove = delete_meta(&d);
	let operation = if delete {
		remove.parent_write_id
	} else {
		write.parent_write_id
	};
	let task = tokio::spawn(async move {
		if delete {
			// A real preceding INSERT would already have fixed the placement.
			// Substitute just the winner. Both placement reads, signing, proposal,
			// Raft apply and the returned wire answer use the normal DELETE path.
			*server
				.decision_peer_for_test()
				.mutation_cut_fault
				.lock()
				.unwrap() = Some(MutationCutFault::DeleteMatch);
			let result = server.table_delete_for_test(remove, vec![row]).await;
			assert_eq!(
				[
					result.deleted_count,
					result.already_deleted_count,
					result.not_found_count
				],
				[0; 3]
			);
			result.write
		} else {
			server
				.table_write_for_test(write, rows(&d, &[id]))
				.await
				.unwrap()
				.0
				.write
		}
	});
	tokio::time::timeout(BOUND, ready.notified())
		.await
		.expect("signed Reserve reached before the new minimum");
	let node = cluster.node(leader);
	let raised = TenantId::new(91);
	let tenant = node.create_tenant(raised, 1 << 20, 4).await;
	release.notify_one();
	tenant.unwrap();
	// No retry: a second attempt might see the change at the local check.
	let answer = tokio::time::timeout(BOUND, task).await.unwrap().unwrap();
	assert_eq!(
		answer.echoed_write_id.canonical_idempotency_bytes(),
		operation.canonical_idempotency_bytes()
	);
	assert_eq!(answer.status, WriteStatus::WRITE_REFUSED, "{answer:?}");
	assert_eq!(
		answer.mutation_commit_knowledge(),
		MutationCommitKnowledge::KNOWN_NOT_COMMITTED
	);
	assert_eq!(
		answer.write_refusal().unwrap(),
		Some(WriteRefusal::BelowRequestedReplication)
	);
	node.state_machine
		.read_state(move |s| {
			assert_eq!(s.tenants[&raised].replication_factor, 4);
			let d = s.decisions.as_ref().unwrap();
			assert!(d.placement().is_none());
			assert!(d.bodies().is_empty() && d.noops().is_empty());
			assert_eq!(
				(
					d.retry_keys(),
					d.retained_claim_bytes(),
					d.retained_key_bytes()
				),
				(0, 0, 0)
			);
		})
		.await;
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}
