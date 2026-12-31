//! DC-402: one failed log write ends a node's Raft core, and the process stays. Such a node
//! must say what is wrong with it: its readiness names the ended core, soon and for good.
use super::*;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

/// Longer than any lease or election here, so what is seen at its end is what stays.
const WATCHED: Duration = Duration::from_secs(40);
/// How soon a node must report that its core has ended.
const SOON: Duration = Duration::from_secs(5);

async fn reason(cluster: &Cluster, id: u32) -> Option<String> {
	let snapshot = cluster.node(id).readiness_reporter().snapshot().await;
	(!snapshot.is_ready()).then(|| snapshot.degraded_reason.unwrap_or_else(|| "unnamed".into()))
}

/// Fails the next log write of the leader or of a follower, waits for the end of its core, and
/// returns what the node says of itself from then on: each change, with its time.
async fn reasons_after_the_core_ended(of_leader: bool) -> Vec<(Duration, Option<String>)> {
	let (cluster, leader, _descriptor) = ready().await;
	let id = if of_leader {
		leader
	} else {
		*NODES.iter().find(|id| **id != leader).unwrap()
	};
	let deadline = tokio::time::Instant::now() + BOUND;
	while let Some(why) = reason(&cluster, id).await {
		assert!(
			tokio::time::Instant::now() < deadline,
			"premise: ready: {why}"
		);
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	cluster
		.node(id)
		.log_store
		.fail_appends_for_test()
		.store(true, SeqCst);
	let mut metrics = cluster.node(id).raft.metrics();
	// The leases' renewals are written to the log all the time.
	tokio::time::timeout(BOUND, metrics.wait_for(|m| m.running_state.is_err()))
		.await
		.expect("premise: the failed write ends the core")
		.unwrap();
	let ended = tokio::time::Instant::now();
	let mut seen: Vec<(Duration, Option<String>)> = Vec::new();
	while ended.elapsed() < WATCHED {
		let now = reason(&cluster, id).await;
		if seen.last().map(|(_, last)| last) != Some(&now) {
			println!("DC402 node {id} {:?} {now:?}", ended.elapsed());
			seen.push((ended.elapsed(), now));
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	println!(
		"DC402 node {id} in the end: leader {:?}, the others' leader {:?}",
		cluster.node(id).raft.metrics().borrow().current_leader,
		cluster
			.node(*NODES.iter().find(|other| **other != id).unwrap())
			.raft
			.metrics()
			.borrow()
			.current_leader,
	);
	seen
}

fn assert_named(seen: &[(Duration, Option<String>)]) {
	let named = seen
		.iter()
		.find(|(_, why)| why.as_deref() == Some("RaftCoreEnded"));
	assert!(
		named.is_some_and(|(at, _)| *at <= SOON),
		"the node does not say within {SOON:?} that its core has ended: {seen:?}"
	);
	assert_eq!(
		seen.last().unwrap().1.as_deref(),
		Some("RaftCoreEnded"),
		"it says so for good: {seen:?}"
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_follower_whose_core_ended_says_so() {
	assert_named(&reasons_after_the_core_ended(false).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_leader_whose_core_ended_says_so() {
	assert_named(&reasons_after_the_core_ended(true).await);
}
