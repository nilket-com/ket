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

/// A Raft that this node stopped itself, as a start behind the persisted distrust fence does, has
/// not ended on a fault: the node does not say so, and its daemon does not stop for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_core_that_was_stopped_on_purpose_is_no_fault() {
	let (cluster, leader, _descriptor) = ready().await;
	let id = *NODES.iter().find(|id| **id != leader).unwrap();
	cluster.node(id).raft.shutdown().await.unwrap();
	assert!(
		cluster
			.node(id)
			.raft
			.metrics()
			.borrow()
			.running_state
			.is_err(),
		"premise: the core has ended"
	);
	let raft = cluster.node(id).raft.clone();
	let told = tokio::time::timeout(
		Duration::from_secs(5),
		crate::consensus::core_end::ended_on_a_fault(&raft),
	)
	.await;
	assert!(told.is_err(), "{told:?}");
	assert_ne!(reason(&cluster, id).await.as_deref(), Some("RaftCoreEnded"));
}

/// DC-414: a stopping node ends its Raft and then waits for the requests in flight. One that still
/// needs a reservation this node has not applied is refused at once: it can never be met here.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_request_does_not_wait_for_an_ended_core_to_catch_up() {
	let (cluster, leader, _descriptor) = ready().await;
	let id = *NODES.iter().find(|id| **id != leader).unwrap();
	let server = cluster.node(id).data_server.clone();
	let applied = cluster
		.node(id)
		.raft
		.metrics()
		.borrow()
		.last_applied
		.expect("premise: the node has applied the cluster's formation")
		.index;
	let never = applied + 1_000_000;
	let asked = tokio::time::Instant::now();
	assert!(server.await_applied(never).await.is_err());
	assert!(
		asked.elapsed() >= Duration::from_secs(2),
		"a node that can still catch up is given its time: {:?}",
		asked.elapsed()
	);

	let waits = tokio::spawn({
		let server = server.clone();
		async move { server.await_applied(never).await.is_err() }
	});
	tokio::time::sleep(Duration::from_millis(100)).await;
	assert!(!waits.is_finished(), "premise: the request waits");
	cluster.node(id).raft.shutdown().await.unwrap();
	let ended = tokio::time::Instant::now();
	assert!(waits.await.unwrap(), "it is refused");
	assert!(
		ended.elapsed() < Duration::from_millis(500),
		"the request held the stop for {:?}",
		ended.elapsed()
	);
	assert!(
		server.await_applied(applied).await.is_ok(),
		"what was applied before the end is still there"
	);
}
