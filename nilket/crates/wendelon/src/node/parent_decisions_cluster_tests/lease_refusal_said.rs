//! DC-410, ADR 0200: a holder whose lease requests are refused whole says so: once when it begins,
//! and once when it ends, by a grant or because the node has no range left to ask for.
//!
//! Staged like the tests of ADR 0198 beside it: the node's own lease manager is stopped and each
//! renewal pass is asked for with a clock of the test's choosing. What the node wrote is read
//! from the node, since the metrics are one set for every node of the test process; of the
//! counter only a rise is asked.
use super::*;
use crate::metrics::global as metrics;
use crate::network::data_server::lease_pass::lease_refusal::Line;
use crate::schema::{LeaseStatus, MAX_LEASES_PER_BATCH};

/// The lines `node` has written since the first `skip` of them, and its gauge.
fn written(cluster: &Cluster, node: u32, skip: usize) -> (Vec<Line>, Option<u64>) {
	let (lines, gauge) = cluster
		.node(node)
		.data_server
		.lease_refusal_written_for_test();
	(lines[skip..].to_vec(), gauge)
}

/// A quiet follower that holds ranges and is in no spell: the cluster, the leader, the holder,
/// its ranges, and how many lines it has written before.
async fn a_holder_in_no_spell() -> (Cluster, u32, u32, usize, usize) {
	let (cluster, leader, holder) = with_a_quiet_holder(false).await;
	let ranges = held(&cluster, leader, holder).await;
	assert!(ranges > 0, "the node holds ranges");
	// The control: with a right clock every range is renewed, which also ends a spell of the
	// cluster's start.
	assert_eq!(renewed(&cluster, holder, 0).await, ranges);
	let (before, gauge) = written(&cluster, holder, 0);
	assert!(
		matches!(gauge, None | Some(0)),
		"premise: no spell: {gauge:?}"
	);
	(cluster, leader, holder, ranges, before.len())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refused_holder_says_so_once_and_then_that_it_is_granted_again() {
	let (cluster, _, holder, ranges, before) = a_holder_in_no_spell().await;
	let targets = cluster
		.node(holder)
		.data_server
		.decision_lease_targets_for_test()
		.await;
	assert_eq!(targets.len(), ranges, "premise: it asks for what it holds");
	let first = targets.iter().map(|target| target.0).min().unwrap();
	let last = targets.iter().map(|target| target.0).max().unwrap();
	let counted = metrics().data_ring_lease_refusals_total.get();

	assert_eq!(renewed(&cluster, holder, AHEAD_MS).await, 0);
	let risen = metrics().data_ring_lease_refusals_total.get() - counted;
	assert!(
		risen >= ranges.div_ceil(MAX_LEASES_PER_BATCH) as u64,
		"{risen} refused requests counted for {ranges} ranges"
	);
	let refused = Line::Refused {
		reason: LeaseStatus::INTERNAL_ERROR,
		ranges,
		first,
		last,
		seconds: 1,
	};
	assert_eq!(written(&cluster, holder, before), (vec![refused], Some(1)));

	// Five more refused passes, well inside the minute: nothing more is written.
	for _ in 0..5 {
		assert_eq!(renewed(&cluster, holder, AHEAD_MS).await, 0);
	}
	let (lines, gauge) = written(&cluster, holder, before);
	assert_eq!(lines, vec![refused]);
	assert!(gauge.is_some_and(|seconds| seconds >= 1), "{gauge:?}");

	// With a right clock it is granted, and says so once.
	assert_eq!(renewed(&cluster, holder, 0).await, ranges);
	assert_eq!(renewed(&cluster, holder, 0).await, ranges);
	let (lines, gauge) = written(&cluster, holder, before);
	assert!(
		matches!(
			lines.as_slice(),
			[
				first,
				Line::GrantedAgain {
					reason: LeaseStatus::INTERNAL_ERROR,
					seconds: 1..
				}
			] if *first == refused
		),
		"{lines:?}"
	);
	assert_eq!(gauge, Some(0));
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
}

/// A pass that reaches its budget before it has its targets never comes to the end of a batched
/// pass. It is judged all the same, as one that settles nothing: the spell stays, nothing is
/// said, and the time is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pass_that_ends_before_it_asks_is_judged_and_leaves_the_spell() {
	use crate::network::data_server::lease_pass::RenewalPass;
	let (cluster, _, holder, ranges, before) = a_holder_in_no_spell().await;
	assert_eq!(renewed(&cluster, holder, AHEAD_MS).await, 0);
	let server = &cluster.node(holder).data_server;
	let (lines, judged) = (
		written(&cluster, holder, before).0,
		server.lease_passes_judged_for_test(),
	);
	assert_eq!(lines.len(), 1, "premise: in a spell: {lines:?}");
	for waited_on in ["reading the control leader", "reading the applied lineages"] {
		server.renewal_pass_unbegun(&RenewalPass::begin(TTL_MS), 0, waited_on, ranges);
	}
	assert_eq!(server.lease_passes_judged_for_test(), judged + 2);
	let (after, gauge) = written(&cluster, holder, before);
	assert_eq!(after, lines, "nothing said, and the spell not ended");
	assert!(gauge.is_some_and(|seconds| seconds >= 1), "{gauge:?}");
	// The spell is still the one that a grant ends.
	assert_eq!(renewed(&cluster, holder, 0).await, ranges);
	let (after, gauge) = written(&cluster, holder, before);
	assert!(
		matches!(after.as_slice(), [_, Line::GrantedAgain { .. }]),
		"{after:?}"
	);
	assert_eq!(gauge, Some(0));
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
}

/// The clock stays ahead. The leases run out, the others take the ranges over, and the node has
/// nothing left to ask for. It must not say that it is granted again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_holder_that_lost_its_ranges_says_that_it_asks_no_more_and_not_granted() {
	let (cluster, _, holder, _, before) = a_holder_in_no_spell().await;
	let began = tokio::time::Instant::now();
	let mut passes = 0;
	// By the holder's own applied state, which is what its passes read.
	while held(&cluster, holder, holder).await > 0 {
		assert!(
			began.elapsed() < TAKEN_WITHIN,
			"the ranges of a refused holder were not taken over"
		);
		assert_eq!(renewed(&cluster, holder, AHEAD_MS).await, 0);
		passes += 1;
		tokio::time::sleep(std::time::Duration::from_millis(250)).await;
	}
	assert!(passes > 0, "premise: it was refused while it held ranges");
	let targets = cluster
		.node(holder)
		.data_server
		.decision_lease_targets_for_test()
		.await;
	assert!(
		targets.is_empty(),
		"premise: nothing to ask for: {targets:?}"
	);
	assert_eq!(renewed(&cluster, holder, AHEAD_MS).await, 0);
	assert_eq!(renewed(&cluster, holder, AHEAD_MS).await, 0);
	let (lines, gauge) = written(&cluster, holder, before);
	eprintln!(
		"DC-410: {passes} refused passes in {:?}; written: {lines:?}",
		began.elapsed()
	);
	let (ends, warnings): (Vec<Line>, Vec<Line>) = lines
		.iter()
		.partition(|line| !matches!(line, Line::Refused { .. }));
	assert!(!warnings.is_empty(), "it said that it was refused");
	assert!(
		matches!(
			ends.as_slice(),
			[Line::AsksNoMore {
				reason: LeaseStatus::INTERNAL_ERROR,
				seconds: 1..
			}]
		) && lines.last() == ends.last(),
		"one end, the last line, and not a grant: {lines:?}"
	);
	assert_eq!(gauge, Some(0));
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
}
