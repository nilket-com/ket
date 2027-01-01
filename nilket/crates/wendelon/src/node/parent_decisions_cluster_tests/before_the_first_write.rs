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

	first_write_commits(&cluster, &descriptor).await;
	eprintln!("written {:?} after the loss", began.elapsed());
}

/// The first write, asked again while it stalls, commits and records the placement.
async fn first_write_commits(cluster: &Cluster, descriptor: &TableSchemaDescriptor) {
	let deadline = tokio::time::Instant::now() + BOUND;
	let answer = loop {
		let meta = write_meta(descriptor, 1, uuid_v7());
		let answer = attempt(cluster, meta, &named_rows(descriptor, &[(1, "first")])).await;
		if answer.write.status != WriteStatus::WRITE_STALLED
			|| tokio::time::Instant::now() >= deadline
		{
			break answer;
		}
		tokio::time::sleep(TICK).await;
	};
	assert_committed(&answer, "the first write");
	assert!(
		placement_recorded(cluster).await,
		"the first write records the placement"
	);
}

const FOURTH: u32 = 44;

fn trust_the_fourth(cfg: &mut NodeBootstrapConfig) {
	cfg.trusted_lease_signers.insert(
		FOURTH,
		lease_verifying_key_bytes(dev_lease_signing_secret(FOURTH)),
	);
	cfg.trusted_transfer_signers.insert(
		FOURTH,
		transfer_verifying_key_bytes(dev_transfer_signing_secret(FOURTH)),
	);
}

/// `unwritten`, where every member trusts a fourth node's keys.
async fn unwritten_with_room() -> (Cluster, u32, TableSchemaDescriptor, u32) {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, cfg| {
		trust_the_fourth(cfg);
		None
	}))
	.await;
	until_settled(&cluster, &descriptor).await;
	let lost = *NODES[1..].iter().find(|id| **id != leader).unwrap();
	(cluster, leader, descriptor, lost)
}

async fn join_the_fourth(cluster: &mut Cluster) {
	let (dir, mut cfg) = member(FOURTH);
	trust_the_fourth(&mut cfg);
	crate::crypto::test_support::enroll_root_artifact(
		&cluster.configs[&NODES[0]].data_dir,
		&cfg.data_dir,
	)
	.unwrap();
	cluster.configs.insert(FOURTH, cfg);
	cluster._dirs.push(dir);
	cluster.reopen(FOURTH).await;
}

/// How many primary ranges of the latest epoch's ring nobody holds, for an epoch of `members`
/// nodes whose other ranges are all held by their primaries. `None` if it is not that yet.
fn unheld(state: &crate::consensus::SmState, members: usize) -> Option<usize> {
	let (_, config) = state.epoch_history.last_key_value()?;
	if config.peers.len() != members {
		return None;
	}
	let lineages = state.decisions.as_ref()?.lineages();
	let ring = crate::network::ring::RingState::build(
		&crate::network::ring::membership_from_epoch_config(config),
		1,
	);
	let mut missing = 0;
	for peer in config.peers.values() {
		for (start, _) in ring.primary_ranges_for(peer.node_id) {
			match lineages.get(&start) {
				None => missing += 1,
				Some(lineage) if lineage.holder == peer.node_id => {}
				Some(_) => return None,
			}
		}
	}
	Some(missing)
}

/// A takeover without a write leaves the cluster able to grow: the lost node returns, a fourth
/// joins, every range goes to its primary in the new epoch, and the first write names all four.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_joins_after_a_takeover_without_a_write() {
	let (mut cluster, leader, descriptor, lost) = unwritten_with_room().await;
	let (start, _) = a_lineage_of(&cluster, leader, lost).await;
	cluster.stop(lost, false).await;
	until_taken_over(&cluster, leader, start, lost).await;
	cluster.reopen(lost).await;
	join_the_fourth(&mut cluster).await;
	cluster
		.until("every range at its primary among four", |state| {
			unheld(state, 4) == Some(0)
		})
		.await;
	assert!(!placement_recorded(&cluster).await);
	first_write_commits(&cluster, &descriptor).await;
	let leader = cluster.leader().await;
	let named = cluster
		.node(leader)
		.state_machine
		.read_state(|state| {
			let record = state.decisions.as_ref().unwrap().placement().unwrap();
			record.placement().len()
		})
		.await;
	assert_eq!(named, 4);
}

/// What ADR 0199 leaves to RZ-2: a node joins while another is away, before the first write. The
/// ranges of the absent one have no holder in the new epoch. It ends when the node is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_was_away_while_another_joined_gets_its_ranges_on_return() {
	let (mut cluster, _, descriptor, lost) = unwritten_with_room().await;
	cluster.stop(lost, false).await;
	join_the_fourth(&mut cluster).await;
	cluster
		.until("the ranges of the living at their primaries", |state| {
			unheld(state, 4).is_some_and(|missing| missing > 0)
		})
		.await;
	cluster.reopen(lost).await;
	cluster
		.until("every range at its primary among four", |state| {
			unheld(state, 4) == Some(0)
		})
		.await;
	first_write_commits(&cluster, &descriptor).await;
}

/// The same, and the absent one has lost its disk and is replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replacement_of_a_node_that_was_away_while_another_joined_gets_its_ranges() {
	let (mut cluster, _, descriptor, lost) = unwritten_with_room().await;
	cluster.stop(lost, true).await;
	join_the_fourth(&mut cluster).await;
	cluster
		.until("the ranges of the living at their primaries", |state| {
			unheld(state, 4).is_some_and(|missing| missing > 0)
		})
		.await;
	let cfg = cluster.configs[&lost].clone();
	lose_disk(&cfg.data_dir);
	crate::crypto::test_support::enroll_root_artifact(
		&cluster.configs[&NODES[0]].data_dir,
		&cfg.data_dir,
	)
	.unwrap();
	assert!(matches!(
		decide(
			&cluster,
			DecisionCommand::BeginReplacement {
				token: TOKEN,
				slot: lost,
			}
		)
		.await,
		DecisionResult::ReplacementRecorded { .. }
	));
	crate::node::provision_replacement_token(&cfg.data_dir, TOKEN).unwrap();
	ACTIVATION_ENABLED
		.lock()
		.unwrap()
		.insert(cfg.data_dir.clone());
	let control = ControlOnlyNode::bootstrap_with_provider(cfg, provider(&cluster, lost))
		.await
		.unwrap();
	until_activated(&control).await;
	control.hand_over().await.unwrap();
	cluster.reopen(lost).await;
	cluster
		.until("every range at its primary among four", |state| {
			unheld(state, 4) == Some(0)
		})
		.await;
	first_write_commits(&cluster, &descriptor).await;
}

/// A range taken over before the first write is in the snapshot: a node that starts from it, with
/// the log before it purged, holds the same lineage and no placement.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_takeover_before_the_first_write_outlives_a_snapshot_and_a_restart() {
	let (mut cluster, leader, descriptor, lost) = unwritten().await;
	let (start, _) = a_lineage_of(&cluster, leader, lost).await;
	cluster.stop(lost, false).await;
	let after = until_taken_over(&cluster, leader, start, lost).await;
	cluster.reopen(lost).await;
	let at = cluster
		.node(cluster.leader().await)
		.raft
		.metrics()
		.borrow()
		.last_applied
		.unwrap()
		.index;
	super::super::super::snapshot_catch_up::prepare(&cluster, at).await;
	// The returned node starts again, now from a snapshot that holds the takeover.
	cluster.stop(lost, true).await;
	cluster.reopen(lost).await;
	let (seen, recorded) = cluster
		.node(lost)
		.state_machine
		.read_state(move |state| {
			let decisions = state.decisions.as_ref().unwrap();
			(
				decisions.lineages().get(&start).copied(),
				decisions.placement().is_some(),
			)
		})
		.await;
	let seen = seen.expect("the range has a lineage");
	assert!(seen.generation >= after.generation, "{seen:?} {after:?}");
	assert_ne!(seen.holder.id, lost, "{seen:?}");
	assert!(!recorded, "no placement without a write");
	first_write_commits(&cluster, &descriptor).await;
}
