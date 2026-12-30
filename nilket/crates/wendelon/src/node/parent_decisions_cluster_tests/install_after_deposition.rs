//! A leader that is deposed while an LSM installation of its is not yet submitted. The
//! installation fails, and its durable intent is left for the recovery to resolve. That recovery
//! is leader-only (ADR 0697 section 6), and while the intent stands the store refuses every append.

use super::multi_row_delete::identity_of;
use super::*;
use crate::consensus::decisions::delete_row_position;
use std::time::Duration;

/// How long the deposed member may refuse appends: far above the time one recovery pass takes.
const ACCEPTS_WITHIN: Duration = Duration::from_secs(60);

/// Leadership moved to `next`; the others may not stand meanwhile.
async fn elect(cluster: &Cluster, next: u32) {
	let candidate = cluster.node(next);
	let instance = candidate.raft.metrics().borrow().id;
	let follows =
		|node: &WendelonNode| node.raft.metrics().borrow().current_leader == Some(instance);
	let lease = Duration::from_millis(candidate.consensus_timing.election_max_millis);
	let deadline = tokio::time::Instant::now() + BOUND;
	let _barred = setup_leadership::guard_members(cluster, Some(next))
		.await
		.unwrap();
	while !cluster.nodes.iter().all(follows) {
		assert!(
			tokio::time::Instant::now() < deadline,
			"node {next} never led: {:?}",
			setup_leadership::views(cluster)
		);
		if !follows(candidate) {
			candidate.raft.trigger().elect().await.unwrap();
		}
		tokio::time::sleep(lease).await;
	}
}

/// The node whose lineage holds row `id`, as the leader applied it.
async fn holder_of(cluster: &Cluster, descriptor: &TableSchemaDescriptor, id: i64) -> u32 {
	let leader = cluster.leader().await;
	let row = identity_of(cluster, leader, descriptor, id);
	let position =
		delete_row_position(TenantId::ZERO, descriptor, row).expect("an identity-placed row");
	cluster
		.node(leader)
		.state_machine
		.read_state(move |state| {
			let lineages = state.decisions.as_ref().unwrap().lineages();
			let (_, lineage) = lineages.range(..=position).next_back().unwrap();
			lineage.holder.id
		})
		.await
}

/// Writes row `id` through the leader until a write commits: how long that took, and how many
/// writes did not commit first. `None`: none committed within `bound`.
async fn commits_within(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	id: i64,
	bound: Duration,
) -> (Option<Duration>, u32) {
	let start = tokio::time::Instant::now();
	let mut refused = 0;
	while start.elapsed() < bound {
		let response = write_through(
			cluster,
			cluster.leader().await,
			write_meta(descriptor, 1, uuid_v7()),
			named_rows(descriptor, &[(id, "after")]),
		)
		.await;
		if response.write.mutation_commit_knowledge() == MutationCommitKnowledge::COMMITTED {
			return (Some(start.elapsed()), refused);
		}
		refused += 1;
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
	(None, refused)
}

/// The member is ready, and every node answers with each row once, in its last version.
async fn assert_ready_and_read(
	cluster: &Cluster,
	member: u32,
	descriptor: &TableSchemaDescriptor,
	row: i64,
	what: &str,
) {
	let store = &cluster.node(member).slab;
	let deadline = tokio::time::Instant::now() + BOUND;
	while let Some(reason) = store.tier_authority_readiness_reason() {
		assert!(
			tokio::time::Instant::now() < deadline,
			"{what}: not ready: {reason}"
		);
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	assert_reads(
		what,
		reads_everywhere(cluster, descriptor).await,
		&[(1, "c".to_string()), (row, "after".to_string())].into(),
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_deposed_leader_accepts_writes_with_its_lsm_install_unsubmitted() {
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	// The member's own certified steps stay out: the one below is the only installation.
	server
		.decision_peer_for_test()
		.pause_cleanup
		.store(true, Release);
	let slab = cluster.node(leader).slab.clone();
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	for value in ["a", "b", "c"] {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, 1, uuid_v7()),
				named_rows(&descriptor, &[(1, value)]),
			)
			.await,
			"an overwrite",
		);
		until_copies_sent(&cluster).await;
		slab.force_seal_active_for_test().await;
	}
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	until_base_reclaimed(&slab.persistent_index().unwrap()).await;

	let mut held_row = None;
	for id in 2..=200 {
		if holder_of(&cluster, &descriptor, id).await == leader {
			held_row = Some(id);
			break;
		}
	}
	let row = held_row.expect("the leader holds a range of the table");
	let (before, _) = commits_within(&cluster, &descriptor, row, ACCEPTS_WITHIN).await;
	assert!(before.is_some(), "premise: row {row} is writable");

	let (reached, release) = slab.hold_lsm_install_before_submit_for_test();
	let committer = crate::storage::RaftCommitter::new(cluster.node(leader).raft.clone())
		.with_state_machine(cluster.node(leader).state_machine.clone())
		.with_owner_authority(server.owner_authority());
	let mut install = {
		let (server, slab) = (server.clone(), slab.clone());
		tokio::spawn(async move {
			let worker = crate::storage::LsmCompactionWorker::new(
				crate::storage::LsmConfig {
					max_l0_slab_count: 1,
					lsm_l0_max_age_millis: 0,
					..crate::storage::LsmConfig::default()
				},
				slab.slab_pin_table(),
			)
			.unwrap();
			let at = HybridTimestamp {
				physical_ms: now + 120_000,
				logical: 0,
				node_id: 0,
			};
			loop {
				match server
					.certified_lsm_step_unpaused(&worker, at, &committer)
					.await
				{
					Ok(None) => tokio::time::sleep(Duration::from_millis(100)).await,
					Ok(Some(_)) => return Ok(()),
					Err(error) => return Err(error.to_string()),
				}
			}
		})
	};
	tokio::select! {
		permit = reached.acquire() => permit.unwrap().forget(),
		ended = &mut install => panic!("the installation ended before its submission: {ended:?}"),
		_ = tokio::time::sleep(BOUND) => panic!("no installation reached its submission"),
	}
	slab.hold_no_lsm_install_for_test();

	let next = NODES.into_iter().find(|node| *node != leader).unwrap();
	elect(&cluster, next).await;
	release.add_permits(1);
	let ended = install.await.unwrap();
	eprintln!("deposed {leader}, leading {next}; the installation ended: {ended:?}");
	assert!(
		ended.is_err(),
		"premise: a follower's submission is refused"
	);
	let left = slab.lsm_install_unresolved_for_test();
	eprintln!("left behind (job, in_flight, keys_unknown, gc): {left:?}");
	assert!(
		left.iter().any(|(_, in_flight, _, _)| !in_flight),
		"premise: the installation is left without a workflow"
	);

	let (following, refused) = commits_within(&cluster, &descriptor, row, ACCEPTS_WITHIN).await;
	eprintln!(
		"following: row {row} (held by {}) committed after {following:?}, {refused} writes refused; store: {:?}; unresolved: {:?}",
		holder_of(&cluster, &descriptor, row).await,
		slab.tier_authority_readiness_reason(),
		slab.lsm_install_unresolved_for_test(),
	);

	if following.is_some() {
		assert_ready_and_read(&cluster, leader, &descriptor, row, "following").await;
	}

	// What clears it: the same member, leading again.
	elect(&cluster, leader).await;
	let (leading, refused_leading) =
		commits_within(&cluster, &descriptor, row, ACCEPTS_WITHIN).await;
	eprintln!(
		"leading again: committed after {leading:?}, {refused_leading} writes refused; unresolved: {:?}",
		slab.lsm_install_unresolved_for_test(),
	);
	assert!(
		leading.is_some(),
		"leading again, the member accepts writes"
	);
	assert_ready_and_read(&cluster, leader, &descriptor, row, "leading again").await;
	assert!(
		following.is_some(),
		"the deposed member refused every write of its range for {ACCEPTS_WITHIN:?} ({refused} writes)"
	);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}
