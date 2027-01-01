//! A cluster that loses a node before anybody has written to it. No placement is recorded then,
//! and the lost node's ranges go to the others all the same.

use super::super::super::primary_down::{
	a_lineage_of, rows_in_lineage, until_leased_by, until_taken_over,
};
use super::*;

async fn placement_recorded(cluster: &Cluster) -> bool {
	let leader = cluster.leader().await;
	cluster
		.node(leader)
		.state_machine
		.read_state(|state| state.decisions.as_ref().unwrap().placement().is_some())
		.await
}

/// A formed cluster with a table and no write, its leader, and a follower to lose.
async fn unwritten() -> (Cluster, u32, TableSchemaDescriptor, u32) {
	let (cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	assert!(
		!placement_recorded(&cluster).await,
		"premise: nobody has written"
	);
	let lost = *NODES[1..].iter().find(|id| **id != leader).unwrap();
	(cluster, leader, descriptor, lost)
}

/// The node stays away. Its range is taken over, which records no placement, and the first
/// write goes there, which records one.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_ranges_of_a_node_lost_before_the_first_write_are_taken_over() {
	let (mut cluster, leader, descriptor, lost) = unwritten().await;
	let (start, before) = a_lineage_of(&cluster, leader, lost).await;
	let row = rows_in_lineage(&cluster, leader, &descriptor, start, 1).await[0];
	cluster.stop(lost, false).await;
	let went = std::time::Instant::now();
	let after = until_taken_over(&cluster, leader, start, lost).await;
	eprintln!("taken over {:?} after the stop", went.elapsed());
	assert!(after.generation > before.generation, "{before:?} {after:?}");
	assert!(
		!placement_recorded(&cluster).await,
		"a takeover records no placement"
	);

	let holder = after.holder.id;
	until_leased_by(&cluster, holder, start, holder).await;
	let answer = write_through(
		&cluster,
		holder,
		write_meta(&descriptor, 1, uuid_v7()),
		named_rows(&descriptor, &[(row, "first")]),
	)
	.await;
	assert_committed(&answer, "the first write, to the lost node's range");
	eprintln!("written {:?} after the stop", went.elapsed());
	assert!(
		placement_recorded(&cluster).await,
		"the first write records the placement"
	);
}

/// The node lost its disk and is replaced. The replacement is activated and serves, and the
/// first write commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_lost_before_the_first_write_is_replaced() {
	let (cluster, leader, descriptor, _) = unwritten().await;
	let began = std::time::Instant::now();
	let (
		Replaced {
			mut cluster,
			descriptor,
			lost,
			cfg,
			..
		},
		control,
		_,
	) = replace_after_writes(cluster, leader, descriptor, 0, false, false).await;
	ACTIVATION_ENABLED
		.lock()
		.unwrap()
		.insert(cfg.data_dir.clone());
	until_activated(&control).await;
	eprintln!("activated {:?} after the loss", began.elapsed());
	assert!(
		!placement_recorded(&cluster).await,
		"a replacement records no placement"
	);
	let store = activation_record(&cluster)
		.await
		.expect("an activation")
		.incarnation;
	control.hand_over().await.unwrap();
	cluster.reopen(lost).await;
	until_ready_as(&cluster, lost, store).await;

	let deadline = tokio::time::Instant::now() + BOUND;
	let answer = loop {
		let meta = write_meta(&descriptor, 1, uuid_v7());
		let answer = attempt(&cluster, meta, &named_rows(&descriptor, &[(1, "first")])).await;
		if answer.write.status != WriteStatus::WRITE_STALLED
			|| tokio::time::Instant::now() >= deadline
		{
			break answer;
		}
		tokio::time::sleep(TICK).await;
	};
	assert_committed(&answer, "the first write");
	eprintln!("written {:?} after the loss", began.elapsed());
}
