//! DC-409, ADR 0198: a holder whose clock is ahead for one lease request. The request carries that
//! clock. A lease granted from it would end as far in the future as the clock was ahead: nobody
//! could take the range over before that time, and the holder's own next renewal, asked with a
//! right clock, would shorten the lease and be denied. So the leader refuses the request.
//!
//! Staged, not timed: the node's own lease manager is stopped, and the test asks for the one
//! renewal with a clock that is ahead or behind.
use super::*;
use crate::consensus::monitor::PhysicalClock;

// DC-410, ADR 0200: what the refused holder says.
#[path = "lease_refusal_said.rs"]
mod said;

const TTL_MS: u32 = 3_000;
/// Longer than every wait here, so that a lease granted ahead cannot run out meanwhile.
const AHEAD_MS: i64 = 600_000;
/// For the two nodes that are left to take a stopped holder's ranges.
const TAKEN_WITHIN: std::time::Duration = std::time::Duration::from_secs(40);

/// This host's clock, moved ahead by so many milliseconds, or behind.
struct Moved(i64);

impl PhysicalClock for Moved {
	fn now_ms(&self) -> u64 {
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap();
		(now.as_millis() as u64).saturating_add_signed(self.0)
	}
}

/// A cluster, its leader, and a node that renews only when the test asks for it: a follower, or
/// the leader itself.
async fn with_a_quiet_holder(leads: bool) -> (Cluster, u32, u32) {
	let (cluster, leader, descriptor) = ready().await;
	// No range is taken over before a first write has fixed the placement.
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let written = write_through(&cluster, leader, meta, rows(&descriptor, &[1])).await;
	assert_committed(&written, "the first write");
	let holder = NODES
		.into_iter()
		.find(|node| (*node == leader) == leads)
		.unwrap();
	cluster.node(holder).handles.lease_manager.abort();
	// A request of the stopped manager that is still on its way.
	tokio::time::sleep(std::time::Duration::from_millis(500)).await;
	(cluster, leader, holder)
}

/// One renewal pass of `node` with a clock that is `ahead_ms` ahead: the leases granted.
async fn renewed(cluster: &Cluster, node: u32, ahead_ms: i64) -> usize {
	let node = cluster.node(node);
	node.data_server
		.refresh_leases_once(&node.ring, &Moved(ahead_ms), TTL_MS)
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
	i128::from(last) - i128::from(Moved(0).now_ms())
}

/// One request with a clock that is ahead is refused whole and leaves nothing behind; the next one,
/// with a right clock, is granted whole.
async fn refused_ahead_then_granted(leads: bool) {
	let (cluster, leader, holder) = with_a_quiet_holder(leads).await;
	let ranges = held(&cluster, leader, holder).await;
	assert!(ranges > 0, "the node holds ranges");
	// The control: with a right clock every range is renewed.
	assert_eq!(renewed(&cluster, holder, 0).await, ranges);

	let ahead = renewed(&cluster, holder, AHEAD_MS).await;
	let end = ends_in(&cluster, leader, holder).await;
	let limit = Moved(AHEAD_MS / 2).now_ms();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lease_asked_with_a_clock_ahead_is_refused_and_the_next_one_is_granted() {
	refused_ahead_then_granted(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_leaders_own_lease_asked_with_a_clock_ahead_is_refused_too() {
	refused_ahead_then_granted(true).await;
}

/// A clock that is behind, or a request that is late: refused only when the lease would be over.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lease_asked_with_a_clock_behind_is_granted_while_it_is_not_over() {
	let (cluster, leader, holder) = with_a_quiet_holder(false).await;
	let ranges = held(&cluster, leader, holder).await;
	for node in &cluster.nodes {
		let peer = node.data_server.decision_peer_for_test();
		peer.pause_takeover
			.store(true, std::sync::atomic::Ordering::Release);
	}
	// The last lease of the stopped manager is over, so that none would be shortened.
	tokio::time::sleep(std::time::Duration::from_millis(u64::from(TTL_MS))).await;
	assert_eq!(renewed(&cluster, holder, -i64::from(TTL_MS)).await, 0);
	assert_eq!(renewed(&cluster, holder, -1_500).await, ranges);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
}

#[test]
fn a_lease_is_proposed_up_to_each_bound_and_not_past_it() {
	use crate::consensus::decisions::TAKEOVER_GRACE_MS;
	use crate::consensus::monitor::MAX_OFFSET_MS;
	use crate::network::decision_proposals::lease_outside_clock;
	const STAMP: u64 = 1_000_000;
	let ttl = u64::from(TTL_MS);
	let proposed = |start: u64| lease_outside_clock(start, start + ttl, STAMP).is_none();
	assert_eq!(TAKEOVER_GRACE_MS, 2 * MAX_OFFSET_MS);
	assert!(proposed(STAMP));
	assert!(proposed(STAMP + TAKEOVER_GRACE_MS));
	assert!(!proposed(STAMP + TAKEOVER_GRACE_MS + 1));
	assert!(proposed(STAMP - ttl + 1));
	assert!(!proposed(STAMP - ttl));
}

/// The holder asks once with a clock that is `ahead_ms` ahead and stops. How long until the
/// others have taken all its ranges, or `None`.
async fn taken_after_a_stop(ahead_ms: i64) -> Option<std::time::Duration> {
	let (mut cluster, leader, holder) = with_a_quiet_holder(false).await;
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
