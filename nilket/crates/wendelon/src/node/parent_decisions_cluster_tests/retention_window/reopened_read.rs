//! Wendelon ADR 0148: the read at every member after one member's clean reopen. The members
//! that kept running answer OK at once. The reopened slot may refuse retryably until it serves,
//! within its own deadline, which starts with its first read. Every failure names its own
//! member, attempt and capture.

use super::*;
use crate::network::data_server::reader::TestQueryAnswer;
use std::future::Future;

/// The pause between two reads of the reopened slot.
const PAUSE: Duration = Duration::from_millis(100);

/// One completed read: what it answered, and its capture report.
type Read = (std::io::Result<TestQueryAnswer>, String);

/// `append_rows_everywhere` after `reopened` was reopened. The report of each refusal retried at
/// the reopened slot, in order.
pub(super) async fn append_rows_once_served(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	expected: &[(i64, &str)],
	reopened: u32,
	what: &str,
) -> Vec<String> {
	rows_once_served(cluster, descriptor, expected, reopened, BOUND, what)
		.await
		.unwrap_or_else(|why| panic!("{why}"))
}

/// `append_rows_once_served` with the reopened slot's deadline `bound`; a failure is returned.
async fn rows_once_served(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	expected: &[(i64, &str)],
	reopened: u32,
	bound: Duration,
	what: &str,
) -> Result<Vec<String>, String> {
	let mut expected: Vec<(i64, String)> = expected
		.iter()
		.map(|(id, value)| (*id, (*value).to_owned()))
		.collect();
	expected.sort();
	serve_in_order(
		&NODES,
		reopened,
		bound,
		what,
		|member| async move {
			let (answer, capture) = cluster
				.node(member)
				.data_server
				.table_query_captured_for_test(query_meta(cluster, member, descriptor))
				.await;
			(answer, capture.report())
		},
		|member, answer| assert_eq!(multiset(&answer), expected, "{what}: at {member}"),
	)
	.await
}

/// What one read after the reopen answered, for the slot it was read at.
#[derive(Debug, PartialEq, Eq)]
enum ReopenedRead {
	/// OK: its rows are checked exactly.
	Served,
	/// BACKPRESSURED with nothing in it, at the reopened slot only: read again.
	Retry,
	/// Anything else: fails at once.
	Refused,
}

/// A refusal is retried only at the reopened slot, and only the reader's retryable one
/// (BACKPRESSURED) with nothing in it.
fn classify_reopened_read(
	answer: &std::io::Result<TestQueryAnswer>,
	reopened: bool,
) -> ReopenedRead {
	match answer {
		Ok(answer) if answer.status == Some(crate::schema::ReadStatus::OK) => ReopenedRead::Served,
		Ok(answer)
			if reopened
				&& answer.status == Some(crate::schema::ReadStatus::BACKPRESSURED)
				&& answer.batches.is_empty() =>
		{
			ReopenedRead::Retry
		}
		_ => ReopenedRead::Refused,
	}
}

/// Each member in `members`' order. A member that kept running is read once and must serve; the
/// reopened slot is read until it serves, within `bound` from its own first read. `served`
/// receives every OK answer. The report of each refusal retried at the reopened slot, in order.
async fn serve_in_order<R, F>(
	members: &[u32],
	reopened: u32,
	bound: Duration,
	what: &str,
	mut read: R,
	mut served: impl FnMut(u32, TestQueryAnswer),
) -> Result<Vec<String>, String>
where
	R: FnMut(u32) -> F,
	F: Future<Output = Read>,
{
	let mut retried = Vec::new();
	for &member in members {
		if member == reopened {
			retried = read_until_served(member, bound, what, &mut read, &mut served).await?;
			continue;
		}
		let (answer, report) = read(member).await;
		match classify_reopened_read(&answer, false) {
			ReopenedRead::Served => served(member, answer.unwrap()),
			_ => {
				return Err(format!(
					"{what}: at {member}, attempt 1, after 0 retries: {answer:?}{report}"
				));
			}
		}
	}
	Ok(retried)
}

/// The reopened slot, read until it serves within `bound` from now. Its retried refusals' reports.
async fn read_until_served<R, F>(
	member: u32,
	bound: Duration,
	what: &str,
	read: &mut R,
	served: &mut impl FnMut(u32, TestQueryAnswer),
) -> Result<Vec<String>, String>
where
	R: FnMut(u32) -> F,
	F: Future<Output = Read>,
{
	let deadline = tokio::time::Instant::now() + bound;
	let never = |how: String, retries: usize, last: Option<&str>| {
		format!(
			"{what}: never served after the reopen: at {member}, {how}, after {retries} retries; \
			 last: {}",
			last.unwrap_or("no attempt completed")
		)
	};
	let mut retried: Vec<String> = Vec::new();
	let mut attempt: u32 = 0;
	loop {
		attempt += 1;
		// No read starts at or after the deadline.
		if tokio::time::Instant::now() >= deadline {
			return Err(never(
				format!("the deadline passed before attempt {attempt} started"),
				retried.len(),
				retried.last().map(String::as_str),
			));
		}
		let Ok((answer, report)) = tokio::time::timeout_at(deadline, read(member)).await else {
			return Err(never(
				format!("the deadline passed with attempt {attempt} in flight"),
				retried.len(),
				retried.last().map(String::as_str),
			));
		};
		if tokio::time::Instant::now() >= deadline {
			// Completed, but at or after the deadline: no credit. Its capture is the last one.
			return Err(never(
				format!(
					"attempt {attempt} answered at the deadline and earns no credit: {answer:?}"
				),
				retried.len(),
				Some(report.as_str()),
			));
		}
		match classify_reopened_read(&answer, true) {
			ReopenedRead::Served => {
				served(member, answer.unwrap());
				return Ok(retried);
			}
			ReopenedRead::Retry => {
				eprintln!(
					"ADR 0148: {what}: at {member}, attempt {attempt} refused retryably: \
					 {answer:?}{report}"
				);
				retried.push(report);
				tokio::time::sleep_until(std::cmp::min(
					deadline,
					tokio::time::Instant::now() + PAUSE,
				))
				.await;
				// However late the pause is polled, no read starts at or after the deadline.
				if tokio::time::Instant::now() >= deadline {
					return Err(never(
						format!("the deadline passed in the pause after attempt {attempt}"),
						retried.len(),
						retried.last().map(String::as_str),
					));
				}
			}
			ReopenedRead::Refused => {
				return Err(format!(
					"{what}: at {member}, attempt {attempt}, after {} retries: {answer:?}{report}",
					retried.len()
				));
			}
		}
	}
}

#[path = "reopened_read/tests.rs"]
mod tests;
