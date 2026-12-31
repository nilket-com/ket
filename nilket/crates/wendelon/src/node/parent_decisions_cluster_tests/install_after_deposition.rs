//! A leader that is deposed while an LSM installation of its is not yet submitted. The
//! installation fails, and its durable intent is left for the recovery to resolve. That recovery
//! is leader-only (ADR 0697 section 6), and while the intent stands the store refuses every append.

use super::multi_row_delete::identity_of;
use super::snapshot_catch_up::elect_source;
use super::*;
use crate::consensus::decisions::delete_row_position;
use std::collections::BTreeMap;
use std::time::Duration;

/// How long the deposed member may refuse appends: far above the time one recovery pass takes.
const ACCEPTS_WITHIN: Duration = Duration::from_secs(60);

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

/// Writes row `row` through the leader until a write commits: how long that took, and how many
/// writes did not commit first. `None`: none committed within `bound`.
///
/// `jump_floor` moved the ring clock ahead. A range taken over since then begins with a floor that
/// far ahead, and every write there is refused `CommitFromFuture`: a fixture artifact (Wendelon ADR
/// 0107). `row` then becomes one of a range that is still current, of `member`'s if it has one. Each
/// committed row is in `rows`.
async fn commits_within(
	cluster: &Cluster,
	member: u32,
	descriptor: &TableSchemaDescriptor,
	row: &mut i64,
	rows: &mut BTreeMap<i64, String>,
	bound: Duration,
) -> (Option<Duration>, u32) {
	let start = tokio::time::Instant::now();
	let (mut refused, mut without_a_row) = (0, 0);
	while start.elapsed() < bound {
		if !floor_is_current(cluster, descriptor, *row).await {
			let mut current = None;
			for id in 2..=200 {
				if floor_is_current(cluster, descriptor, id).await {
					current = current.or(Some(id));
					if holder_of(cluster, descriptor, id).await == member {
						current = Some(id);
						break;
					}
				}
			}
			eprintln!("row {row}: its range was taken over after the jump; now {current:?}");
			let Some(current) = current else {
				without_a_row += 1;
				tokio::time::sleep(Duration::from_millis(200)).await;
				continue;
			};
			*row = current;
		}
		let response = write_through(
			cluster,
			cluster.leader().await,
			write_meta(descriptor, 1, uuid_v7()),
			named_rows(descriptor, &[(*row, "after")]),
		)
		.await;
		if response.write.mutation_commit_knowledge() == MutationCommitKnowledge::COMMITTED {
			rows.insert(*row, "after".to_string());
			return (Some(start.elapsed()), refused);
		}
		refused += 1;
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
	assert!(
		refused > 0 || without_a_row == 0,
		"premise: every range was taken over after the clock jump, so no write was tried"
	);
	(None, refused)
}

/// Whether the tenure floor of row `id`'s range, as the leader applied it, is not ahead of the
/// real clock.
async fn floor_is_current(cluster: &Cluster, descriptor: &TableSchemaDescriptor, id: i64) -> bool {
	let (_, lineage) = cluster
		.node(cluster.leader().await)
		.data_server
		.lineage_for_test(
			TenantId::ZERO,
			descriptor,
			&named_rows(descriptor, &[(id, "after")]),
		)
		.await
		.expect("a sealed placement");
	let real = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	lineage.floor_ms <= real
}

/// The member is ready, and every node answers with each row once, in its last version.
async fn assert_ready_and_read(
	cluster: &Cluster,
	member: u32,
	descriptor: &TableSchemaDescriptor,
	rows: &BTreeMap<i64, String>,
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
	assert_reads(what, reads_everywhere(cluster, descriptor).await, rows);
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
	let mut row = held_row.expect("the leader holds a range of the table");
	let mut rows = BTreeMap::from([(1, "c".to_string())]);
	let (before, _) = commits_within(
		&cluster,
		leader,
		&descriptor,
		&mut row,
		&mut rows,
		ACCEPTS_WITHIN,
	)
	.await;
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
	elect_source(&cluster, next).await;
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

	let (following, refused) = commits_within(
		&cluster,
		leader,
		&descriptor,
		&mut row,
		&mut rows,
		ACCEPTS_WITHIN,
	)
	.await;
	eprintln!(
		"following: row {row} (held by {}) committed after {following:?}, {refused} writes refused; store: {:?}; unresolved: {:?}",
		holder_of(&cluster, &descriptor, row).await,
		slab.tier_authority_readiness_reason(),
		slab.lsm_install_unresolved_for_test(),
	);

	if following.is_some() {
		assert_ready_and_read(&cluster, leader, &descriptor, &rows, "following").await;
	}

	// What clears it: the same member, leading again.
	elect_source(&cluster, leader).await;
	let (leading, refused_leading) = commits_within(
		&cluster,
		leader,
		&descriptor,
		&mut row,
		&mut rows,
		ACCEPTS_WITHIN,
	)
	.await;
	eprintln!(
		"leading again: committed after {leading:?}, {refused_leading} writes refused; unresolved: {:?}",
		slab.lsm_install_unresolved_for_test(),
	);
	assert!(
		leading.is_some(),
		"leading again, the member accepts writes"
	);
	assert_ready_and_read(&cluster, leader, &descriptor, &rows, "leading again").await;
	assert!(
		following.is_some(),
		"following, no write to row {row} was accepted for {ACCEPTS_WITHIN:?} ({refused} refused)"
	);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}
