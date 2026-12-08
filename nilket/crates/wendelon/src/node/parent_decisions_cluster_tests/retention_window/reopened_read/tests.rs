//! Wendelon ADR 0148 controls. The seam answers a member's next table queries with a leaderless
//! cut, after their ordinary read barrier: the reader's retryable refusal (BACKPRESSURED, nothing
//! in it), on demand. The scripted reads drive the member order and the reopened slot's own
//! deadline under paused time.

use super::*;
use crate::schema::ReadStatus;
use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::Ordering::Relaxed;

/// The next `cuts` table queries at `slot` are answered with a leaderless cut (`usize::MAX`:
/// every one until disarmed).
fn leaderless_cuts(cluster: &Cluster, slot: u32, cuts: usize) {
	cluster
		.node(slot)
		.data_server
		.decision_peer_for_test()
		.leaderless_table_cuts_left
		.store(cuts, Relaxed);
}

/// How many leaderless cuts `slot` has made.
fn leaderless_cuts_made(cluster: &Cluster, slot: u32) -> usize {
	cluster
		.node(slot)
		.data_server
		.decision_peer_for_test()
		.leaderless_table_cuts_made
		.load(Relaxed)
}

/// RED and GREEN: the reopened leader refuses a read retryably, once, by injection. Read once it
/// serves, it answers exactly the expected rows, and exactly one reported refusal is the injected
/// one. A refusal of its own under load is reported too and does not fail the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_reopened_leader_refused_once_is_read_once_it_serves() {
	let fx = aged_rows_through_the_reopen().await;
	leaderless_cuts(&fx.cluster, fx.leader, 1);
	let retried = append_rows_once_served(
		&fx.cluster,
		&fx.append,
		&[(4, "n")],
		fx.leader,
		"after the reopen",
	)
	.await;
	assert_eq!(
		leaderless_cuts_made(&fx.cluster, fx.leader),
		1,
		"one substitution"
	);
	let injected: Vec<&String> = retried
		.iter()
		.filter(|report| report.contains("CutOverridden"))
		.collect();
	assert_eq!(injected.len(), 1, "one injected refusal: {retried:?}");
	assert!(
		injected[0].contains("no cut"),
		"the injected refusal names the no-cut path: {}",
		injected[0]
	);
	shut_down(fx.cluster, &fx.time).await;
}

/// A reopened leader that never serves fails at its deadline, naming itself and the last
/// refusal it reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_reopened_leader_never_serving_fails_at_the_deadline() {
	let fx = aged_rows_through_the_reopen().await;
	leaderless_cuts(&fx.cluster, fx.leader, usize::MAX);
	let failure = rows_once_served(
		&fx.cluster,
		&fx.append,
		&[(4, "n")],
		fx.leader,
		Duration::from_secs(5),
		"after the reopen",
	)
	.await
	.expect_err("a leader that never serves");
	leaderless_cuts(&fx.cluster, fx.leader, 0);
	assert!(
		failure.contains(&format!("never served after the reopen: at {},", fx.leader))
			&& failure.contains("no cut"),
		"{failure}"
	);
	assert!(leaderless_cuts_made(&fx.cluster, fx.leader) >= 1);
	shut_down(fx.cluster, &fx.time).await;
}

/// A member that kept running gets no retry: the same retryable refusal fails at once, on its
/// first attempt, with its own capture.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_running_member_refusing_after_the_reopen_fails_at_once() {
	let fx = aged_rows_through_the_reopen().await;
	let running = NODES
		.into_iter()
		.find(|slot| *slot != fx.leader)
		.expect("a member that kept running");
	leaderless_cuts(&fx.cluster, running, 1);
	let failure = rows_once_served(
		&fx.cluster,
		&fx.append,
		&[(4, "n")],
		fx.leader,
		BOUND,
		"after the reopen",
	)
	.await
	.expect_err("a running member's refusal");
	assert_eq!(
		leaderless_cuts_made(&fx.cluster, running),
		1,
		"one substitution"
	);
	assert!(
		failure.contains(&format!("at {running}, attempt 1, after 0 retries:"))
			&& failure.contains("ReadStatus(13)")
			&& failure.contains("batches: []")
			&& failure.contains("CutOverridden"),
		"{failure}"
	);
	shut_down(fx.cluster, &fx.time).await;
}

/// An answer with `status`, holding one (empty) batch if `batch`.
fn answer(status: Option<ReadStatus>, batch: bool) -> std::io::Result<TestQueryAnswer> {
	Ok(TestQueryAnswer {
		status,
		batches: if batch {
			vec![arrow::record_batch::RecordBatch::new_empty(
				std::sync::Arc::new(arrow::datatypes::Schema::empty()),
			)]
		} else {
			Vec::new()
		},
	})
}

/// Each answer, by slot role: only an empty BACKPRESSURED at the reopened slot is retried.
#[test]
fn reopened_read_answers_are_classified_by_slot_role() {
	let cases = [
		(
			"OK",
			answer(Some(ReadStatus::OK), false),
			ReopenedRead::Served,
			ReopenedRead::Served,
		),
		(
			"BACKPRESSURED, empty",
			answer(Some(ReadStatus::BACKPRESSURED), false),
			ReopenedRead::Retry,
			ReopenedRead::Refused,
		),
		(
			"BACKPRESSURED, with a batch",
			answer(Some(ReadStatus::BACKPRESSURED), true),
			ReopenedRead::Refused,
			ReopenedRead::Refused,
		),
		(
			"QUERY_EXECUTION_FAILED",
			answer(Some(ReadStatus::QUERY_EXECUTION_FAILED), false),
			ReopenedRead::Refused,
			ReopenedRead::Refused,
		),
		(
			"no terminal",
			answer(None, false),
			ReopenedRead::Refused,
			ReopenedRead::Refused,
		),
		(
			"a query Err",
			Err(std::io::Error::other("the query failed")),
			ReopenedRead::Refused,
			ReopenedRead::Refused,
		),
	];
	for (what, answer, at_reopened, at_running) in cases {
		assert_eq!(
			classify_reopened_read(&answer, true),
			at_reopened,
			"{what} at the reopened slot"
		);
		assert_eq!(
			classify_reopened_read(&answer, false),
			at_running,
			"{what} at a running slot"
		);
	}
}

/// A scripted read: after a delay in milliseconds, an answer.
type Scripted = (u64, std::io::Result<TestQueryAnswer>);

/// Reads answered from `script`, per member in order. Each capture report is
/// "capture <member> #<attempt>".
fn scripted(
	script: Vec<(u32, Vec<Scripted>)>,
) -> impl FnMut(u32) -> Pin<Box<dyn Future<Output = Read>>> {
	let mut script: HashMap<u32, VecDeque<Scripted>> = script
		.into_iter()
		.map(|(member, reads)| (member, reads.into()))
		.collect();
	let mut attempts: HashMap<u32, u32> = HashMap::new();
	move |member: u32| -> Pin<Box<dyn Future<Output = Read>>> {
		let attempt = attempts.entry(member).or_default();
		*attempt += 1;
		let attempt = *attempt;
		let (delay_ms, answer) = script
			.get_mut(&member)
			.and_then(VecDeque::pop_front)
			.unwrap_or_else(|| panic!("no scripted read {attempt} at {member}"));
		Box::pin(async move {
			tokio::time::sleep(Duration::from_millis(delay_ms)).await;
			(answer, format!("capture {member} #{attempt}"))
		})
	}
}

fn ok() -> std::io::Result<TestQueryAnswer> {
	answer(Some(ReadStatus::OK), false)
}

fn backpressured() -> std::io::Result<TestQueryAnswer> {
	answer(Some(ReadStatus::BACKPRESSURED), false)
}

/// A slow member read before the reopened slot spends none of its budget: the reopened slot's
/// deadline starts with its own first read.
#[tokio::test(start_paused = true)]
async fn a_slow_member_before_the_reopened_slot_spends_none_of_its_budget() {
	let mut served = Vec::new();
	let retried = serve_in_order(
		&[41, 42, 43],
		42,
		Duration::from_secs(1),
		"ordering",
		scripted(vec![
			(41, vec![(10_000, ok())]),
			(
				42,
				vec![(0, backpressured()), (0, backpressured()), (0, ok())],
			),
			(43, vec![(0, ok())]),
		]),
		|member, _| served.push(member),
	)
	.await
	.expect("each member serves");
	assert_eq!(served, [41, 42, 43]);
	assert_eq!(retried, ["capture 42 #1", "capture 42 #2"]);
}

/// A member that kept running and is read after the reopened slot fails on its own read, with
/// its own attempt and capture, never with the reopened slot's.
#[tokio::test(start_paused = true)]
async fn a_running_member_after_the_reopened_slot_fails_with_its_own_capture() {
	let failure = serve_in_order(
		&[42, 43],
		42,
		Duration::from_secs(1),
		"ordering",
		scripted(vec![
			(42, vec![(0, backpressured()), (0, ok())]),
			(43, vec![(0, backpressured())]),
		]),
		|_, _| {},
	)
	.await
	.expect_err("a running member's refusal");
	assert!(
		failure.starts_with("ordering: at 43, attempt 1, after 0 retries:")
			&& failure.ends_with("capture 43 #1")
			&& !failure.contains("never served")
			&& !failure.contains("capture 42"),
		"{failure}"
	);
}

/// The deadline passing while an attempt is in flight names that attempt; with no attempt
/// completed, it says so.
#[tokio::test(start_paused = true)]
async fn a_deadline_with_an_attempt_in_flight_names_the_attempt() {
	let failure = serve_in_order(
		&[42],
		42,
		Duration::from_secs(1),
		"in flight",
		scripted(vec![(42, vec![(2_000, ok())])]),
		|_, _| panic!("a late answer is not served"),
	)
	.await
	.expect_err("the deadline passes");
	assert!(
		failure.contains("at 42, the deadline passed with attempt 1 in flight, after 0 retries")
			&& failure.ends_with("last: no attempt completed"),
		"{failure}"
	);
}

/// The deadline passing in the pause after a retried refusal is told apart from one in flight,
/// and names the last retried capture.
#[tokio::test(start_paused = true)]
async fn a_deadline_in_the_pause_after_a_refusal_names_the_last_capture() {
	let failure = serve_in_order(
		&[42],
		42,
		Duration::from_secs(1),
		"in the pause",
		scripted(vec![(42, vec![(950, backpressured())])]),
		|_, _| panic!("nothing is served"),
	)
	.await
	.expect_err("the deadline passes");
	assert!(
		failure
			.contains("at 42, the deadline passed in the pause after attempt 1, after 1 retries")
			&& failure.ends_with("last: capture 42 #1"),
		"{failure}"
	);
}

/// A pause that ends before the deadline but is polled after it starts no further read: the
/// failure names the pause and the last retried capture. The clock is moved past the deadline
/// while the pause is pending; a second read would find nothing scripted and panic.
#[tokio::test(start_paused = true)]
async fn a_pause_polled_after_the_deadline_starts_no_further_read() {
	let oversleep = tokio::spawn(async {
		tokio::time::sleep(Duration::from_millis(900)).await;
		tokio::time::advance(Duration::from_millis(200)).await;
	});
	let failure = serve_in_order(
		&[42],
		42,
		Duration::from_secs(1),
		"oversleep",
		scripted(vec![(42, vec![(850, backpressured())])]),
		|_, _| panic!("nothing is served"),
	)
	.await
	.expect_err("the deadline passes in the pause");
	oversleep.await.expect("the clock moved");
	assert!(
		failure
			.contains("at 42, the deadline passed in the pause after attempt 1, after 1 retries")
			&& failure.ends_with("last: capture 42 #1"),
		"{failure}"
	);
}

/// A deadline already passed starts no read at all.
#[tokio::test(start_paused = true)]
async fn a_zero_bound_starts_no_read() {
	let failure = serve_in_order(
		&[42],
		42,
		Duration::ZERO,
		"zero",
		scripted(vec![(42, Vec::new())]),
		|_, _| panic!("nothing is served"),
	)
	.await
	.expect_err("no time at all");
	assert!(
		failure.contains("at 42, the deadline passed before attempt 1 started, after 0 retries")
			&& failure.ends_with("last: no attempt completed"),
		"{failure}"
	);
}

/// An OK that completes at the deadline earns no credit, and its own capture is kept.
#[tokio::test(start_paused = true)]
async fn an_answer_at_the_deadline_earns_no_credit_and_keeps_its_capture() {
	let failure = serve_in_order(
		&[42],
		42,
		Duration::from_secs(1),
		"late",
		scripted(vec![(42, vec![(1_000, ok())])]),
		|_, _| panic!("a late answer is not served"),
	)
	.await
	.expect_err("a late answer");
	assert!(
		failure.contains("at 42, attempt 1 answered at the deadline and earns no credit")
			&& failure.ends_with("last: capture 42 #1"),
		"{failure}"
	);
}
