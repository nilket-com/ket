use super::*;
use crate::network::data_server::certification::reference_progress::Published;

fn progress(began: Instant, proved: u64, last_progress: Instant, max_gap: Duration) -> Snapshot {
	Snapshot {
		invocation: 1,
		began,
		proved,
		last_progress,
		max_gap,
		first_after: (proved != 0).then_some(Duration::from_secs(1)),
		published: None,
	}
}

fn published(mut snapshot: Snapshot, at: Instant) -> Snapshot {
	let after_last_proof = at - snapshot.last_progress;
	snapshot.published = Some(Published {
		at,
		equal: true,
		after_last_proof,
	});
	snapshot.max_gap = snapshot.max_gap.max(after_last_proof);
	snapshot
}

#[test]
fn the_comparison_only_charges_its_overlap_to_its_own_budget() {
	let seconds = Duration::from_secs;
	let before_bound = BOUND - Duration::from_millis(1);
	let zero = Duration::ZERO;
	let wait = Instant::now() + seconds(100);
	let phase = |now, progress| comparison_phase(wait, now, progress, REFERENCE_LIMITS);
	assert_eq!(
		phase(wait + before_bound, None),
		Ok([before_bound, zero, zero])
	);
	assert!(
		phase(wait + BOUND, None)
			.unwrap_err()
			.contains("had not begun")
	);

	let began = wait + seconds(10);
	let active = progress(began, 100, began + seconds(100), seconds(1));
	assert_eq!(
		phase(active.last_progress, Some(active)),
		Ok([seconds(10), seconds(100), zero])
	);
	let end = began + seconds(101);
	let completed = published(active, end);
	assert_eq!(
		phase(end + seconds(1), Some(completed)),
		Ok([seconds(10), seconds(101), seconds(1)])
	);
	let staging_left = BOUND - seconds(10);
	assert_eq!(
		phase(
			end + staging_left - Duration::from_millis(1),
			Some(completed)
		),
		Ok([
			seconds(10),
			seconds(101),
			staging_left - Duration::from_millis(1)
		])
	);
	assert!(
		phase(end + staging_left, Some(completed))
			.unwrap_err()
			.starts_with("production budget: no candidate")
	);
	let late_start = progress(wait + BOUND, 1, wait + BOUND + seconds(1), seconds(1));
	assert!(
		phase(wait + BOUND + seconds(2), Some(late_start))
			.unwrap_err()
			.contains("began")
	);

	let began = wait - seconds(2);
	let end = wait + seconds(50);
	let crossing = published(progress(began, 51, end - seconds(1), seconds(1)), end);
	assert_eq!(
		phase(end + before_bound, Some(crossing)),
		Ok([zero, seconds(52), before_bound])
	);
	assert!(
		phase(end + BOUND, Some(crossing))
			.unwrap_err()
			.contains("no candidate")
	);

	let began = wait - seconds(70);
	let end = wait - seconds(20);
	let earlier = published(progress(began, 49, end - seconds(1), seconds(1)), end);
	assert_eq!(
		phase(wait + before_bound, Some(earlier)),
		Ok([zero, seconds(50), before_bound])
	);
	assert!(
		phase(wait + BOUND, Some(earlier))
			.unwrap_err()
			.contains("no candidate")
	);
}

#[test]
fn a_published_reference_cannot_hide_a_missed_progress_bound() {
	let seconds = Duration::from_secs;
	let began = Instant::now();
	let last = began + seconds(32);
	let short_gap_left_behind = published(progress(began, 2, last, seconds(30)), last + seconds(1));
	assert!(
		comparison_phase(
			began,
			last + seconds(2),
			Some(short_gap_left_behind),
			REFERENCE_LIMITS
		)
		.unwrap_err()
		.contains("gap 30s")
	);
	let final_gap = published(progress(began, 50, last, seconds(1)), last + seconds(30));
	assert!(
		comparison_phase(began, last + seconds(31), Some(final_gap), REFERENCE_LIMITS)
			.unwrap_err()
			.contains("gap 30s")
	);
}

#[test]
fn a_progressing_reference_still_hits_its_hard_cap() {
	let began = Instant::now();
	let hard = began + REFERENCE_LIMITS.hard;
	let live = progress(
		began,
		900,
		hard - Duration::from_millis(1),
		Duration::from_secs(1),
	);
	assert!(
		comparison_phase(
			began,
			hard - Duration::from_millis(1),
			Some(live),
			REFERENCE_LIMITS
		)
		.is_ok()
	);
	assert!(
		comparison_phase(began, hard, Some(live), REFERENCE_LIMITS)
			.unwrap_err()
			.contains("hit the hard cap 600s at 900 proved")
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_live_reference_passes_with_the_same_candidate() {
	let mut store = store().await;
	store.write(32).await;
	let versions = store.versions().await;
	store
		.node
		.data_server
		.reference_progress_for_test()
		.delay_proofs_for_test(Duration::from_millis(20));
	let invocation = store.node.data_server.compare_ungrouped_for_test();
	store.due().await;
	let result = store
		.outcome_around_the_comparison(invocation, REFERENCE_LIMITS)
		.await;
	// The RED pin stops the observer early. Let the reference finish during teardown.
	store
		.node
		.data_server
		.reference_progress_for_test()
		.delay_proofs_for_test(Duration::ZERO);
	tokio::time::timeout(BOUND, store.node.shutdown())
		.await
		.unwrap()
		.unwrap();
	let (entries, [_, comparison, _], reference) =
		result.expect("slow-live reference and equivalence");
	assert_candidate(&entries, &versions);
	assert_eq!(reference.proved, versions.len() as u64);
	assert_eq!(reference.published.map(|result| result.equal), Some(true));
	assert!(
		comparison >= Duration::from_millis(640),
		"the per-proof delays were observed"
	);
	eprintln!(
		"ADR 0141 slow-live reference: {comparison:?}, {} proved, max gap {:?}",
		reference.proved, reference.max_gap
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_watch_reports_a_park_before_during_and_after_the_proofs() {
	for at in [0, 3, 16] {
		let mut store = store().await;
		store.write(16).await;
		let reference = store.node.data_server.reference_progress_for_test();
		let held = reference.park_after_for_test(at);
		let invocation = store.node.data_server.compare_ungrouped_for_test();
		store.due().await;
		tokio::time::timeout(BOUND, held.reached())
			.await
			.expect("the reference reached its named hold");
		let snapshot = reference.snapshot().unwrap();
		assert_eq!((snapshot.invocation, snapshot.proved), (invocation, at));
		assert!(snapshot.published.is_none());
		let limits = ComparisonLimits {
			no_progress: Duration::from_millis(250),
			..REFERENCE_LIMITS
		};
		let result = store
			.outcome_around_the_comparison(invocation, limits)
			.await;
		drop(held);
		tokio::time::timeout(BOUND, store.node.shutdown())
			.await
			.unwrap()
			.unwrap();
		let failure = result.unwrap_err();
		assert!(
			failure.contains(&format!("stalled at {at} proved")),
			"{failure}"
		);
	}
}
