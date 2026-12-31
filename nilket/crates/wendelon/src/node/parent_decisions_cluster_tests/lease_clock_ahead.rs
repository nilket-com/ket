//! DC-409: a holder whose clock is ahead for one lease request. The request carries that clock, and
//! a lease granted from it ends as far in the future as the clock was ahead: nobody can take the
//! range over before that time, and the holder's own next renewal, asked with a right clock, would
//! shorten the lease and is denied.
//!
//! Staged, not timed: the holder's own lease manager is stopped, and the test asks for the one
//! renewal with a clock that is ahead.
use super::*;
use crate::consensus::monitor::PhysicalClock;

const TTL_MS: u32 = 3_000;
/// Longer than every wait here, so that a lease granted ahead cannot run out meanwhile.
const AHEAD_MS: u64 = 600_000;
/// For the two nodes that are left to take a stopped holder's ranges.
const TAKEN_WITHIN: std::time::Duration = std::time::Duration::from_secs(40);

/// This host's clock, moved ahead.
struct Ahead(u64);

impl PhysicalClock for Ahead {
	fn now_ms(&self) -> u64 {
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap();
		now.as_millis() as u64 + self.0
	}
}

/// A cluster, its leader, and a follower that renews only when the test asks for it.
async fn with_a_quiet_holder() -> (Cluster, u32, u32) {
	let (cluster, leader, descriptor) = ready().await;
	// No range is taken over before a first write has fixed the placement.
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let written = write_through(&cluster, leader, meta, rows(&descriptor, &[1])).await;
	assert_committed(&written, "the first write");
	let holder = NODES.into_iter().find(|node| *node != leader).unwrap();
	cluster.node(holder).handles.lease_manager.abort();
	// A request of the stopped manager that is still on its way.
	tokio::time::sleep(std::time::Duration::from_millis(500)).await;
	(cluster, leader, holder)
}

/// One renewal pass of `node` with a clock that is `ahead_ms` ahead: the leases granted.
async fn renewed(cluster: &Cluster, node: u32, ahead_ms: u64) -> usize {
	let node = cluster.node(node);
	node.data_server
		.refresh_leases_once(&node.ring, &Ahead(ahead_ms), TTL_MS)
		.await
}

/// The ranges `holder` holds, as `asked` has applied them.
async fn held(cluster: &Cluster, asked: u32, holder: u32) -> usize {
	cluster
		.node(asked)
		.state_machine
		.read_state(move |state| {
			let decisions = state.decisions.as_ref().unwrap();
			let lineages = decisions.lineages().values();
			lineages
				.filter(|lineage| lineage.holder.id == holder)
				.count()
		})
		.await
}

/// The latest end of a lease of `holder` that `asked` has applied, in milliseconds from now.
async fn ends_in(cluster: &Cluster, asked: u32, holder: u32) -> i128 {
	let last = cluster
		.node(asked)
		.state_machine
		.read_state(move |state| {
			let leases = state.leases.values();
			leases
				.filter(|lease| lease.holder.id == holder)
				.map(|lease| lease.lease_expiry.physical_ms)
				.max()
		})
		.await
		.expect("the holder has a lease");
	i128::from(last) - i128::from(Ahead(0).now_ms())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lease_asked_with_a_clock_ahead_is_refused_and_the_next_one_is_granted() {
	let (cluster, leader, holder) = with_a_quiet_holder().await;
	let ranges = held(&cluster, leader, holder).await;
	assert!(ranges > 0, "the follower holds ranges");
	// The control: with a right clock every range is renewed.
	assert_eq!(renewed(&cluster, holder, 0).await, ranges);

	let ahead = renewed(&cluster, holder, AHEAD_MS).await;
	let end = ends_in(&cluster, leader, holder).await;
	let limit = Ahead(0).now_ms() + AHEAD_MS / 2;
	let cached = cluster
		.node(holder)
		.data_server
		.cached_leases_for_test()
		.iter()
		.filter(|lease| lease.lease_expiry.physical_ms > limit)
		.count();
	let again = renewed(&cluster, holder, 0).await;
	eprintln!(
		"DC-409: {ranges} ranges; ahead: {ahead} granted, {cached} cached, the last ends in {end} ms; then with a right clock: {again} granted"
	);
	assert_eq!(
		(ahead, cached, again),
		(0, 0, ranges),
		"granted and cached with the clock ahead, then granted with a right clock"
	);
	assert!(end <= i128::from(TTL_MS), "a lease ends in {end} ms");
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
}

/// The holder asks once with a clock that is `ahead_ms` ahead and stops. How long until the
/// others have taken all its ranges, or `None`.
async fn taken_after_a_stop(ahead_ms: u64) -> Option<std::time::Duration> {
	let (mut cluster, leader, holder) = with_a_quiet_holder().await;
	assert!(held(&cluster, leader, holder).await > 0);
	let granted = renewed(&cluster, holder, ahead_ms).await;
	cluster.stop(holder, false).await;
	let began = tokio::time::Instant::now();
	let mut taken = None;
	while taken.is_none() && began.elapsed() < TAKEN_WITHIN {
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		if held(&cluster, leader, holder).await == 0 {
			taken = Some(began.elapsed());
		}
	}
	eprintln!("DC-409: {ahead_ms} ms ahead, {granted} granted; all taken after {taken:?}");
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
	taken
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_ranges_of_a_stopped_holder_are_taken_when_its_clock_was_right() {
	assert!(taken_after_a_stop(0).await.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_ranges_of_a_stopped_holder_are_taken_when_its_clock_was_ahead() {
	assert!(taken_after_a_stop(AHEAD_MS).await.is_some());
}
