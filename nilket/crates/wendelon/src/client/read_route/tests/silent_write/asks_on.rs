//! A write that is told to try again, on the scripted nodes: where and when it asks on, what
//! ends it, and what it says then.

use super::*;
use crate::client::rounds::NO_DEADLINE_LIMIT;

const UNDECIDED: Read = Read::Says(Duration::ZERO, Say::Undecided);
/// When the rounds of a call begin whose asks take no time.
const BEGIN: [u64; 7] = [0, 50, 150, 350, 750, 1_250, 1_750];

/// Every node decides one identity once and does this with its writes.
fn all(steps: [Vec<Read>; 3]) -> Setup {
	Setup {
		reads: (1..).zip(steps).collect(),
		parent_decisions: true,
		..Setup::default()
	}
}

fn undecided() -> Vec<Read> {
	vec![UNDECIDED; 1_000]
}

impl Fixture {
	/// When and where the write `sequence_no` was received.
	fn wrote_at(&self, sequence_no: u64) -> Vec<(u64, u32)> {
		self.seen()
			.iter()
			.filter(|seen| seen.got == Got::Write(write_id(sequence_no)))
			.map(|seen| (seen.at, seen.node))
			.collect()
	}
}

fn ends(result: &TableWriteResult) -> (WriteStatus, MutationCommitKnowledge) {
	(result.response.write.status, knowledge(result))
}

#[tokio::test(start_paused = true)]
async fn a_write_that_is_not_decided_asks_every_replica_in_rounds() {
	let mut steps = [undecided(), undecided(), undecided()];
	steps[1].truncate(BEGIN.len() - 1);
	let fixture = start(all(steps));
	let (result, _) = fixture.write_within(1, LONG).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	let seen = fixture.wrote_at(1);
	for (round, begins) in BEGIN.into_iter().enumerate() {
		let mut nodes: Vec<_> = seen
			.iter()
			.filter(|(at, _)| (begins..begins + 50).contains(at))
			.map(|(_, node)| *node)
			.collect();
		nodes.sort_unstable();
		if round + 1 < BEGIN.len() {
			assert_eq!(nodes, [1, 2, 3], "round {round}: {seen:?}");
		}
	}
	let last = BEGIN[BEGIN.len() - 1];
	assert!(
		seen.last()
			.is_some_and(|(at, node)| (last..last + 50).contains(at) && *node == 2),
		"{seen:?}"
	);
}

/// Its caller's deadline ends the call, or the limit of a call that has none.
#[tokio::test(start_paused = true)]
async fn a_write_that_is_never_decided_ends_at_its_limit() {
	let limit = NO_DEADLINE_LIMIT.as_millis() as u64;
	let stops = [
		(Some(5_000), 5_000, MutationStopReason::DEADLINE),
		(Some(30_000), 30_000, MutationStopReason::DEADLINE),
		(None, limit, MutationStopReason::ATTEMPT_EXHAUSTION),
	];
	for (deadline, ends_at, reason) in stops {
		let fixture = start(all([undecided(), undecided(), undecided()]));
		let mut request = write_request(1, deadline.unwrap_or(0));
		request.deadline = request.deadline.filter(|_| deadline.is_some());
		let began = fixture.elapsed();
		let result = fixture.client.table_write(request).await.unwrap();
		let took = fixture.elapsed() - began;
		assert!(
			(ends_at..=ends_at + 500).contains(&took),
			"{deadline:?} after {took} ms"
		);
		assert_eq!(result.response.write.mutation_stop_reason(), reason);
		assert_eq!(knowledge(&result), MutationCommitKnowledge::INDETERMINATE);
		let sent = fixture.wrote(1).len() as u64;
		let rounds = BEGIN.len() as u64 + (ends_at - BEGIN[6]).div_ceil(500);
		assert!(sent <= 3 * rounds, "{deadline:?}: {sent} sends");
		assert!(sent >= 3 * (rounds - 2), "{deadline:?}: {sent} sends");
		fixture.expect_nothing_more().await;
	}
}

/// Every other answer spends an attempt, as before; and so does this one where one identity
/// could be decided twice.
#[tokio::test(start_paused = true)]
async fn every_other_answer_is_asked_again_as_often_as_before() {
	let three = DATA_RETRY_BUDGET;
	for (say, parent_decisions, sent) in [
		(Say::Backpressured, false, three),
		(Say::NotLeader(0), true, three),
		(Say::NotLeader(2), true, three),
		(Say::Stalled, true, three),
		(Say::Undecided, false, three),
		(Say::Unrecorded, true, 1),
		(Say::Recorded, true, 1),
		(Say::Conflict, true, 1),
		(Say::Internal, true, 1),
		(Say::TooLarge, true, 1),
		(Say::Rejected, true, 1),
	] {
		let steps = vec![Read::Says(ms(0), say); 10];
		let fixture = start(Setup {
			parent_decisions,
			..all([steps.clone(), steps.clone(), steps])
		});
		let (_, took) = fixture.write_within(1, LONG).await;
		let wrote = fixture.wrote(1);
		assert_eq!(wrote.len(), sent, "{say:?}, {parent_decisions}: {wrote:?}");
		assert!(near(took, 0), "{say:?} after {took} ms");
	}
}

/// A stall does not spend the attempts of the answers that do.
#[tokio::test(start_paused = true)]
async fn a_stall_leaves_the_attempts_of_other_answers() {
	let steps = || {
		let mut steps = vec![UNDECIDED; 20];
		steps.extend([Read::Says(ms(0), Say::NotLeader(0)); 5]);
		steps
	};
	let fixture = start(all([steps(), steps(), steps()]));
	let (result, _) = fixture.write_within(1, LONG).await;
	assert_eq!(
		ends(&result),
		(
			WriteStatus::WRITE_ATTEMPTS_EXHAUSTED,
			MutationCommitKnowledge::INDETERMINATE
		)
	);
	assert_eq!(fixture.wrote(1).len(), 3 * 20 + DATA_RETRY_BUDGET);
}

/// After a stall an attempt may be on record. A refusal that is not out of the record then ends
/// the call at once and unknown, under a status that a caller reads so.
#[tokio::test(start_paused = true)]
async fn a_refusal_after_a_stall_does_not_say_that_nothing_was_written() {
	let unknown = (
		WriteStatus::WRITE_STALLED,
		MutationCommitKnowledge::INDETERMINATE,
	);
	let not_committed = MutationCommitKnowledge::KNOWN_NOT_COMMITTED;
	for (say, first, after_a_stall) in [
		(Say::Unrecorded, WriteStatus::WRITE_REFUSED, unknown),
		(Say::Internal, WriteStatus::INTERNAL_ERROR, unknown),
		(Say::TooLarge, WriteStatus::PAYLOAD_TOO_LARGE, unknown),
		(Say::Rejected, WriteStatus::OK, unknown),
		(
			Say::Recorded,
			WriteStatus::WRITE_REFUSED,
			(WriteStatus::WRITE_REFUSED, not_committed),
		),
		(
			Say::Conflict,
			WriteStatus::WRITE_KEY_CONFLICT,
			(WriteStatus::WRITE_KEY_CONFLICT, not_committed),
		),
	] {
		let says = Read::Says(ms(0), say);
		let fixture = start(all([vec![says], vec![says], vec![says]]));
		let (result, _) = fixture.write(1).await;
		assert_eq!(ends(&result), (first, not_committed), "{say:?} at first");
		assert_eq!(
			result.response.reject_code != PbcRejectCode::NONE.0,
			say == Say::Rejected
		);

		let fixture = start(all([vec![UNDECIDED], vec![says], vec![says]]));
		let (result, took) = fixture.write(1).await;
		assert_eq!(ends(&result), after_a_stall, "{say:?} after a stall");
		assert_eq!(result.response.reject_code, PbcRejectCode::NONE.0);
		assert_eq!(fixture.wrote(1).len(), 2, "{say:?}");
		assert!(near(took, 0), "{say:?} after {took} ms");
	}
}

/// The node that stalls is not where the next write begins, though it named itself.
#[tokio::test(start_paused = true)]
async fn the_next_write_begins_where_the_last_one_was_settled() {
	let fixture = start(all([undecided(), Vec::new(), undecided()]));
	assert_eq!(fixture.client.leader(), Some(node(1)), "premise");
	fixture.write(1).await;
	assert_eq!(fixture.wrote(1)[0], 1);
	assert_eq!(fixture.wrote(1).last(), Some(&2));
	assert_eq!(
		fixture.client.leader(),
		None,
		"the stalled leader is forgotten"
	);
	fixture.client.remember_leader(node(2));
	fixture.write(2).await;
	assert_eq!(fixture.wrote(2), [2]);
}

/// Unless another node named the one that stalls: it has the range, and the next write begins there.
#[tokio::test(start_paused = true)]
async fn the_next_write_begins_at_the_node_that_others_name() {
	let named = vec![Read::Says(ms(0), Say::NotLeader(2)); 1_000];
	let fixture = start(all([undecided(), undecided(), named]));
	fixture.client.remember_leader(node(3));
	let (result, _) = fixture.write_within(1, 3_000).await;
	assert_eq!(
		result.response.write.status,
		WriteStatus::WRITE_DEADLINE_EXCEEDED
	);
	fixture.write_within(2, 3_000).await;
	assert_eq!(fixture.wrote(2)[0], 2);
}

/// Living nodes name one that refuses its connect. That ends nothing, and once it takes streams
/// again it gets the write.
#[tokio::test(start_paused = true)]
async fn a_redirect_to_a_node_that_cannot_be_reached_ends_nothing() {
	let to = |id| vec![Read::Redirect(id); 1_000];
	let fixture = start(Setup {
		statuses: vec![
			(2, vec![Status::Names(Some(1))]),
			(3, vec![Status::Names(Some(1))]),
		],
		..all([Vec::new(), to(1), to(1)])
	});
	fixture.lives.kill(1);
	let back = async {
		tokio::time::sleep(ms(20_000)).await;
		assert!(fixture.wrote(1).len() > 2 * DATA_RETRY_BUDGET);
		assert!(!fixture.wrote(1).contains(&1));
		fixture.lives.restart(1);
	};
	let ((result, took), ()) = tokio::join!(fixture.write_within(1, LONG), back);
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert_eq!(fixture.wrote(1).last(), Some(&1));
	// The client asks its silent nodes a second after the last ask, for a second.
	assert!((20_000..23_000).contains(&took), "after {took} ms");
}

/// The holder of the range stalls, for a backup's hold say, and the others name it. That tells
/// the call nothing new: it asks on as when every node stalls.
#[tokio::test(start_paused = true)]
async fn a_node_that_stalls_and_that_the_others_name_is_asked_on() {
	let mut steps = undecided();
	steps.truncate(BEGIN.len() - 1);
	let named = vec![Read::Says(ms(0), Say::NotLeader(1)); 1_000];
	for first in [1, 2] {
		let fixture = start(all([steps.clone(), named.clone(), named.clone()]));
		fixture.client.remember_leader(node(first));
		let (result, took) = fixture.write_within(1, LONG).await;
		let seen = fixture.wrote_at(1);
		assert_eq!(
			result.response.write.status,
			WriteStatus::OK,
			"{first}: {seen:?}"
		);
		assert!(near(took, BEGIN[BEGIN.len() - 1]), "{first}: {took} ms");
		assert!(seen.len() <= 3 * BEGIN.len(), "{first}: {seen:?}");
	}
}

/// Another call's holder is the remembered leader whenever this call begins a round, so each round
/// begins with a redirect to its own. The redirects are given back with the holder's stall.
#[tokio::test(start_paused = true)]
async fn a_redirect_to_a_node_that_then_stalls_spends_nothing() {
	let mut steps = undecided();
	steps.truncate(BEGIN.len() - 1);
	let named = vec![Read::Says(ms(0), Say::NotLeader(1)); 1_000];
	let fixture = start(all([steps, named.clone(), named]));
	fixture.client.remember_leader(node(2));
	let others = async {
		loop {
			fixture.client.remember_leader(node(2));
			tokio::time::sleep(ms(7)).await;
		}
	};
	let (result, took) = tokio::select! {
		written = fixture.write_within(1, LONG) => written,
		() = others => unreachable!(),
	};
	let seen = fixture.wrote_at(1);
	assert_eq!(result.response.write.status, WriteStatus::OK, "{seen:?}");
	assert!(near(took, BEGIN[BEGIN.len() - 1]), "{took} ms");
	assert!(seen.iter().filter(|(_, node)| *node == 2).count() >= BEGIN.len() - 1);
	assert!(seen.len() <= 3 * BEGIN.len(), "{seen:?}");
}

/// Nodes that only name each other say nothing of trying again, and end the call as before.
#[tokio::test(start_paused = true)]
async fn nodes_that_name_each_other_end_a_call() {
	let names = |id| vec![Read::Says(ms(0), Say::NotLeader(id)); 10];
	let fixture = start(all([names(2), names(1), names(1)]));
	let (result, took) = fixture.write_within(1, LONG).await;
	assert_eq!(
		result.response.write.status,
		WriteStatus::WRITE_ATTEMPTS_EXHAUSTED
	);
	assert_eq!(fixture.wrote(1), [1, 2, 1]);
	assert!(near(took, 0), "{took} ms");
}

/// Two nodes name each other for good and the third stalls. Which of them has the range nobody
/// knows, but two that go on naming each other end the call as they do alone. It says "unknown"
/// only if the third was asked.
#[tokio::test(start_paused = true)]
async fn a_third_node_that_stalls_does_not_prolong_two_that_name_each_other() {
	let names = |id| vec![Read::Says(ms(0), Say::NotLeader(id)); 1_000];
	let not_committed = MutationCommitKnowledge::KNOWN_NOT_COMMITTED;
	let unknown = MutationCommitKnowledge::INDETERMINATE;
	for (first, asks, knows) in [
		(1, vec![1, 2, 1], not_committed),
		(3, vec![3, 1, 2, 1], unknown),
	] {
		let fixture = start(all([names(2), names(1), undecided()]));
		fixture.client.remember_leader(node(first));
		let (result, took) = fixture.write_within(1, 5_000).await;
		assert_eq!(
			ends(&result),
			(WriteStatus::WRITE_ATTEMPTS_EXHAUSTED, knows)
		);
		assert!(near(took, 0), "{took} ms");
		assert_eq!(fixture.wrote(1), asks);
	}
}

/// A full node is asked again, later each time, and nobody else is. It spends no attempt, also
/// when only one is left.
#[tokio::test(start_paused = true)]
async fn a_full_node_is_asked_again_after_each_pause() {
	let full = Read::Says(ms(0), Say::Backpressured);
	let steps = vec![full; BEGIN.len() - 1];
	let fixture = start(all([steps.clone(), Vec::new(), Vec::new()]));
	let (result, _) = fixture.write_within(1, LONG).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	let seen = fixture.wrote_at(1);
	assert_eq!(seen.len(), BEGIN.len(), "{seen:?}");
	for ((at, node), begins) in seen.iter().zip(BEGIN) {
		assert!((begins..begins + 50).contains(at) && *node == 1, "{seen:?}");
	}

	// Two nodes that know no leader spend two of the three attempts first.
	let nobody = vec![Read::Says(ms(0), Say::NotLeader(0)); 10];
	let fixture = start(all([nobody.clone(), steps.clone(), nobody]));
	let (result, _) = fixture.write_within(1, LONG).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	let mut wrote = vec![1, 3];
	wrote.extend(vec![2; steps.len() + 1]);
	assert_eq!(fixture.wrote(1), wrote);
}

/// The call that was refused first gets the slot that another call of its client frees, before its
/// pause is over. The next one gets the slot of the first, though it began to wait in between.
#[tokio::test(start_paused = true)]
async fn a_freed_slot_goes_to_the_call_that_has_waited_longest() {
	let full = Read::Says(ms(0), Say::Backpressured);
	let answers = Read::AnswerAfter(ms(10));
	let steps = vec![answers, full, full, answers, answers];
	let fixture = start(all([steps, Vec::new(), Vec::new()]));
	fixture.client.remember_leader(node(1));
	let after = async |wait: u64, sequence_no| {
		tokio::time::sleep(ms(wait)).await;
		fixture.write_within(sequence_no, LONG).await.1
	};
	let (has_it, first, second) = tokio::join!(after(0, 1), after(1, 2), after(2, 3));
	assert_eq!(
		(has_it, first, second),
		(10, 19, 28),
		"{:?}",
		fixture.seen()
	);
	assert_eq!(fixture.wrote_at(2).last(), Some(&(10, 1)));
	assert_eq!(fixture.wrote_at(3).last(), Some(&(20, 1)));

	// Somebody else took the slot: the first is refused again, and keeps its turn.
	let steps = vec![answers, full, full, full, answers, answers, answers];
	let fixture = start(all([steps, Vec::new(), Vec::new()]));
	fixture.client.remember_leader(node(1));
	let after = async |wait: u64, sequence_no| {
		tokio::time::sleep(ms(wait)).await;
		fixture.write_within(sequence_no, LONG).await.1
	};
	let (_, first, second, _) = tokio::join!(after(0, 1), after(1, 2), after(2, 3), after(20, 4));
	assert_eq!((first, second), (39, 48), "{:?}", fixture.seen());

	// One that is given up leaves its place, and the slot goes to the next.
	let fixture = start(all([
		vec![answers, full, full, answers],
		Vec::new(),
		Vec::new(),
	]));
	fixture.client.remember_leader(node(1));
	let given_up = async {
		tokio::time::sleep(ms(1)).await;
		let write = fixture.client.table_write(write_request(2, LONG));
		assert!(tokio::time::timeout(ms(5), write).await.is_err());
	};
	let (_, (), second) = tokio::join!(fixture.write(1), given_up, async {
		tokio::time::sleep(ms(2)).await;
		fixture.write(3).await.1
	});
	assert_eq!(second, 18, "{:?}", fixture.seen());
}

/// What a call knows that meets a full node until its limit.
#[tokio::test(start_paused = true)]
async fn a_call_that_never_gets_in_says_what_its_attempts_knew() {
	let full = Read::Says(ms(0), Say::Backpressured);
	let not_committed = MutationCommitKnowledge::KNOWN_NOT_COMMITTED;
	let unknown = MutationCommitKnowledge::INDETERMINATE;
	for (what, first, has_deadline, knows) in [
		("only full", full, true, not_committed),
		("only full, no deadline", full, false, not_committed),
		("a stall before", UNDECIDED, true, unknown),
		("a stall before, no deadline", UNDECIDED, false, unknown),
	] {
		// Whoever is asked after the stall is full.
		let mut steps = vec![full; 1_000];
		steps[0] = first;
		let others = vec![full; 1_000];
		let fixture = start(all([steps, others.clone(), others]));
		let mut request = write_request(1, 10_000);
		request.deadline = request.deadline.filter(|_| has_deadline);
		let result = fixture.client.table_write(request).await.unwrap();
		let (status, reason) = if has_deadline {
			(
				WriteStatus::WRITE_DEADLINE_EXCEEDED,
				MutationStopReason::DEADLINE,
			)
		} else {
			(
				WriteStatus::WRITE_ATTEMPTS_EXHAUSTED,
				MutationStopReason::ATTEMPT_EXHAUSTION,
			)
		};
		assert_eq!(ends(&result), (status, knows), "{what}");
		assert_eq!(result.response.write.mutation_stop_reason(), reason);
		let sent = fixture.wrote(1).len();
		assert!((20..=26).contains(&sent), "{what}: {sent} sends");
	}
	// The last ask got in and was not answered.
	let fixture = start(all([
		vec![full, full, Read::AnswerAfter(ms(60_000))],
		Vec::new(),
		Vec::new(),
	]));
	let (result, _) = fixture.write(1).await;
	assert_eq!(
		ends(&result),
		(WriteStatus::WRITE_DEADLINE_EXCEEDED, unknown)
	);
	assert_eq!(fixture.wrote(1), [1, 1, 1]);
}

/// The others send the write to the node that was left with it. It has it already: the call asks
/// on, and that node's answer is the call's.
#[tokio::test(start_paused = true)]
async fn a_redirect_to_the_node_that_has_the_write_is_not_followed() {
	let to = || vec![Read::Redirect(1); 1_000];
	let mut setup = writes(vec![Read::AnswerAfter(ms(30_000))], to());
	setup.statuses[0] = (1, vec![Status::Silence, Status::Names(Some(1))]);
	let fixture = start(setup);
	let (result, took) = fixture.write_within(1, LONG).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 30_000), "after {took} ms");
	let nodes = fixture.wrote(1);
	assert_eq!(nodes.iter().filter(|node| **node == 1).count(), 1);
	assert!(nodes.len() > 2 * DATA_RETRY_BUDGET, "{nodes:?}");
}

/// One node is left silent, and the others stall. It gets the write once and costs one quiet
/// second, over many rounds.
#[tokio::test(start_paused = true)]
async fn a_silent_node_costs_a_write_one_wait() {
	for back in [false, true] {
		let mut statuses = vec![Status::Silence];
		// Alive again, on the connection of the exchange too.
		statuses.extend(back.then_some(Status::Names(Some(1))));
		let fixture = start(Setup {
			statuses: vec![
				(1, statuses),
				(2, vec![Status::Names(Some(1))]),
				(3, vec![Status::Names(Some(1))]),
			],
			..all([vec![Read::Silence; 8], undecided(), undecided()])
		});
		let (result, took) = fixture.write_within(1, 60_000).await;
		assert_eq!(
			ends(&result),
			(
				WriteStatus::WRITE_DEADLINE_EXCEEDED,
				MutationCommitKnowledge::INDETERMINATE
			)
		);
		assert!(near(took, 60_000), "after {took} ms");
		assert_eq!(fixture.client.silent_nodes.holds(node(1)), !back, "premise");
		let seen = fixture.wrote_at(1);
		let first: Vec<_> = seen.iter().filter(|(_, node)| *node == 1).collect();
		assert_eq!(first.len(), 1, "back: {back}: {first:?}");
		// No gap between two asks but the first quiet time is longer than a pause.
		let gap = seen.windows(2).skip(1).map(|two| two[1].0 - two[0].0).max();
		assert!(gap.unwrap() <= 501, "back: {back}: {gap:?}");
		if !back {
			// The next call knows of it, and has no exchange there.
			fixture.write_within(2, 4_000).await;
			let nodes = fixture.wrote(2);
			assert!(nodes.len() > 2 * DATA_RETRY_BUDGET, "{nodes:?}");
			assert!(!nodes.contains(&1), "{nodes:?}");
		}
	}
}

/// The node was started again, or its connection is dead. It answers, but its exchange cannot
/// be heard any longer: it is asked again, beside others that stall and with all others silent.
#[tokio::test(start_paused = true)]
async fn a_node_that_lost_its_exchange_is_asked_again() {
	for others in [undecided(), vec![Read::Silence; 8]] {
		let silent = matches!(others[0], Read::Silence);
		let say = if silent {
			Status::Silence
		} else {
			Status::Names(Some(1))
		};
		let fixture = start(Setup {
			statuses: vec![(2, vec![say]), (3, vec![say])],
			..all([Vec::new(), others.clone(), others])
		});
		// So that the next write goes on a connection of its first life.
		fixture.write(1).await;
		assert_eq!(fixture.wrote(1), [1]);
		fixture.lives.kill(1);
		let restart = async {
			tokio::time::sleep(ms(3_000)).await;
			fixture.lives.restart(1);
		};
		let ((result, took), ()) = tokio::join!(fixture.write_within(2, LONG), restart);
		assert_eq!(
			result.response.write.status,
			WriteStatus::OK,
			"others silent: {silent}, after {took} ms: {:?}",
			fixture.seen()
		);
		assert_eq!(fixture.wrote(2).last(), Some(&1));
		assert!(took < 20_000, "others silent: {silent}, after {took} ms");
	}
}

/// The node answers on a new connection, and the old one is only late, as after a break in the
/// network. The node is asked again, and the first exchange still settles the write.
#[tokio::test(start_paused = true)]
async fn an_exchange_that_was_not_heard_can_still_settle_the_write() {
	for (others, answers_at) in [
		(undecided(), 3_500),
		(undecided(), 30_000),
		(vec![Read::Silence; 8], 30_000),
	] {
		let silent = matches!(others[0], Read::Silence);
		let what = format!("others silent: {silent}, answers at {answers_at}");
		let say = if silent {
			Status::Silence
		} else {
			Status::Names(Some(1))
		};
		// Silent when it is left, there on a new connection, and not heard on the old one.
		let alive = Status::Names(Some(1));
		let one = vec![Status::Silence, alive, Status::Silence, alive];
		let mut first = vec![Read::AnswerAfter(ms(answers_at))];
		first.extend([Read::Silence; 8]);
		let fixture = start(Setup {
			statuses: vec![(1, one), (2, vec![say]), (3, vec![say])],
			..all([first, others.clone(), others])
		});
		let (result, took) = fixture.write_within(1, 60_000).await;
		assert_eq!(result.response.write.status, WriteStatus::OK, "{what}");
		assert!(near(took, answers_at), "{what}: after {took} ms");
		let nodes = fixture.wrote(1);
		let there = nodes.iter().filter(|node| **node == 1).count();
		assert_eq!(there, 2, "{what}: {nodes:?}");
	}
}

/// The connection is late twice in one call. The last exchange that was not heard is kept and
/// settles the write; the one before it is given up, so that a call has two at a node at most.
#[tokio::test(start_paused = true)]
async fn of_two_exchanges_that_were_not_heard_the_last_is_kept() {
	const LATE: u64 = 30_000;
	for last_answers in [true, false] {
		// Left, there on a new connection, not heard on the old one: twice.
		let alive = Status::Names(Some(1));
		let lost = [Status::Silence, alive, Status::Silence];
		let one = [&lost[..], &lost[..], &[alive]].concat();
		let late = Read::AnswerAfter(ms(LATE));
		let mut asks = if last_answers {
			vec![Read::Silence, late]
		} else {
			vec![late, Read::Silence]
		};
		asks.extend([Read::Silence; 8]);
		let fixture = start(Setup {
			statuses: vec![(1, one), (2, vec![alive]), (3, vec![alive])],
			..all([asks, undecided(), undecided()])
		});
		let (result, took) = fixture.write_within(1, 60_000).await;
		let seen = fixture.wrote_at(1);
		let there: Vec<_> = seen.iter().filter(|(_, node)| *node == 1).collect();
		assert_eq!(there.len(), 3, "last answers: {last_answers}: {there:?}");
		assert!(there[2].0 < LATE, "premise: {there:?}");
		if last_answers {
			assert_eq!(result.response.write.status, WriteStatus::OK, "{there:?}");
			assert!(near(took, there[1].0 + LATE), "after {took} ms: {there:?}");
		} else {
			let unknown = MutationCommitKnowledge::INDETERMINATE;
			assert_eq!(
				ends(&result),
				(WriteStatus::WRITE_DEADLINE_EXCEEDED, unknown),
				"{there:?}"
			);
			assert!(near(took, 60_000), "after {took} ms: {there:?}");
		}
	}
}

#[tokio::test(start_paused = true)]
async fn nothing_of_a_write_that_asks_on_runs_after_its_caller() {
	for given_up_at in [20, 100, 1_000, 7_000] {
		let fixture = start(all([undecided(), undecided(), undecided()]));
		let write = tokio::time::timeout(ms(given_up_at), fixture.write(1)).await;
		assert!(write.is_err(), "given up at {given_up_at} ms");
		let sent = fixture.wrote(1).len();
		tokio::time::sleep(ms(60_000)).await;
		assert_eq!(fixture.wrote(1).len(), sent, "given up at {given_up_at} ms");
		assert_eq!(Arc::strong_count(&fixture.client), 1);
	}
}
