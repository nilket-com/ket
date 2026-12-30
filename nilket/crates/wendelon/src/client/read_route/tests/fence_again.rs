//! DC-395: a read barrier that no node could give is asked for again while the call's ten
//! seconds last. Two questions are open at the most, never two to one node, and a silent node
//! does not keep a place from one that could answer.
use super::*;
use crate::client::UpdateFenceOutcome;

/// More questions than one node can get in a call.
const ALWAYS: usize = 40;

/// Node `i + 1` does `steps[i]` with every question.
fn nodes_that(steps: &[Read]) -> Setup {
	Setup {
		reads: steps
			.iter()
			.enumerate()
			.map(|(i, step)| (i as u32 + 1, vec![*step; ALWAYS]))
			.collect(),
		..Setup::default()
	}
}

fn able_from(millis: u64) -> Read {
	Read::AbleFrom(ms(millis))
}

struct Asked {
	result: std::io::Result<UpdateFenceOutcome>,
	took: Duration,
	/// The questions, as their time in ms and their node.
	questions: Vec<(u64, u32)>,
	/// The most streams that were open at one time, looked at every 5 ms.
	most_open: usize,
}

impl Asked {
	fn to(&self, node: u32) -> Vec<u64> {
		self.questions
			.iter()
			.filter(|(_, to)| *to == node)
			.map(|(at, _)| *at)
			.collect()
	}

	/// The call was answered no later than `by`.
	fn answered_by(&self, by: u64) {
		assert_eq!(
			self.result.as_ref().ok(),
			Some(&UpdateFenceOutcome::Retired),
			"after {:?}: {:?}, asked {:?}",
			self.took,
			self.result,
			self.questions
		);
		assert!(
			self.took <= ms(by),
			"{:?}, asked {:?}",
			self.took,
			self.questions
		);
		assert!(self.most_open <= 2, "{} open", self.most_open);
	}
}

fn barrier(fixture: &Fixture) -> impl Future<Output = std::io::Result<UpdateFenceOutcome>> + '_ {
	let id = crate::schema::ClientWriteId {
		client_uuid: [3; 16],
		sequence_no: 1,
		idempotency_ttl_ms: 1000,
		_pad: 0,
	};
	fixture
		.client
		.update_fence(TenantId::ZERO, TableObjectId::new([4; 16]), 1, id)
}

fn questions(fixture: &Fixture) -> Vec<(u64, u32)> {
	fixture
		.seen()
		.iter()
		.filter(|seen| seen.got == Got::Read)
		.map(|seen| (seen.at, seen.node))
		.collect()
}

async fn ask(fixture: &Fixture) -> Asked {
	let mut most_open = 0;
	let mut call = Box::pin(barrier(fixture));
	let result = loop {
		tokio::select! {
			biased;
			result = &mut call => break result,
			_ = tokio::time::sleep(ms(5)) => {
				most_open = most_open.max(fixture.active_streams.load(Ordering::SeqCst));
			}
		}
	};
	drop(call);
	assert_eq!(
		fixture.active_streams.load(Ordering::SeqCst),
		0,
		"a question is left open"
	);
	Asked {
		result,
		took: fixture.script.started.elapsed(),
		questions: questions(fixture),
		most_open,
	}
}

#[test]
fn a_barrier_that_no_node_could_give_is_given_once_one_can() {
	for able in 1..=3 {
		paused(async move {
			let mut steps = [Read::Stopping; 3];
			steps[able - 1] = able_from(1500);
			let fixture = start(nodes_that(&steps));
			ask(&fixture).await.answered_by(2100);
		});
	}
}

#[test]
fn a_silent_node_does_not_hold_up_the_others() {
	for silent in [1, 3] {
		paused(async move {
			let mut steps = [able_from(1500); 3];
			steps[silent - 1] = Read::Silence;
			let fixture = start(nodes_that(&steps));
			let asked = ask(&fixture).await;
			asked.answered_by(2100);
			assert_eq!(asked.to(silent as u32).len(), 1, "{:?}", asked.questions);
		});
	}
}

#[test]
fn two_silent_nodes_do_not_keep_the_third_from_being_asked_again() {
	paused(async {
		let fixture = start(nodes_that(&[able_from(1500), Read::Silence, Read::Silence]));
		ask(&fixture).await.answered_by(3600);
	});
}

/// Both fall silent only when they are asked again. The third can answer after that.
#[test]
fn nodes_that_fall_silent_later_do_not_hold_both_places_to_the_end() {
	paused(async {
		let falls_silent = || {
			let mut steps = vec![Read::Stopping];
			steps.extend([Read::Silence; ALWAYS]);
			steps
		};
		let fixture = start(Setup {
			reads: vec![
				(1, falls_silent()),
				(2, falls_silent()),
				(3, vec![able_from(4000); ALWAYS]),
			],
			..Setup::default()
		});
		// One limit of a question, and the longest pause, after the node is able.
		ask(&fixture).await.answered_by(4000 + 3500 + 500);
	});
}

/// With more nodes than places the order decides. Four nodes take their time to say that they
/// have no barrier, and could hold both places in turn: the fifth is asked before any of them is
/// asked again, and once more before any of them is asked a third time.
#[test]
fn the_node_that_was_asked_longest_ago_is_next() {
	paused(async {
		let slow = Read::UnavailableAfter(ms(600));
		let mut reads: Vec<_> = (1..=4).map(|id| (id, vec![slow; ALWAYS])).collect();
		// Not at once, or the next node is asked at the same instant and neither is the older.
		reads.push((5, vec![Read::UnavailableAfter(ms(10)), ANSWER]));
		let fixture = start(Setup {
			members: [1, 2, 3, 4, 5].map(|id| (id, both())).into(),
			reads,
			..Setup::default()
		});
		let asked = ask(&fixture).await;
		asked.answered_by(2500);
		let order: Vec<u32> = asked.questions.iter().map(|(_, node)| *node).collect();
		assert_eq!(
			order,
			[1, 2, 3, 4, 5, 1, 2, 3, 4, 5],
			"{:?}",
			asked.questions
		);
	});
}

/// A server may take three seconds to say that it has no barrier. It is heard.
#[test]
fn a_node_that_says_unavailable_after_three_seconds_is_not_cut_off() {
	paused(async {
		let fixture = start(Setup {
			members: vec![(1, both())],
			reads: vec![(
				1,
				vec![Read::Stopping, Read::UnavailableAfter(ms(3000)), ANSWER],
			)],
			..Setup::default()
		});
		let asked = ask(&fixture).await;
		asked.answered_by(3300);
		let at = asked.to(1);
		assert_eq!(at.len(), 3, "{at:?}");
		assert!(
			at[2] >= at[1] + 3000,
			"asked again before it had said so: {at:?}"
		);
	});
}

#[test]
fn a_barrier_that_no_node_ever_gives_ends_at_ten_seconds() {
	for steps in [
		[Read::Stopping; 3],
		[Read::Silence; 3],
		[Read::Cut, Read::Silence, Read::Silence],
	] {
		paused(async move {
			let fixture = start(nodes_that(&steps));
			let asked = ask(&fixture).await;
			assert!(asked.result.is_err(), "{:?}", asked.result);
			assert!(
				(ms(9400)..ms(10_010)).contains(&asked.took),
				"{steps:?}: {:?}",
				asked.took
			);
			assert!(asked.most_open <= 2, "{} open", asked.most_open);
			for (step, node) in steps.iter().zip(1..) {
				let at = asked.to(node);
				if matches!(step, Read::Silence) {
					assert!(
						at.windows(2).all(|two| two[1] - two[0] >= 3333),
						"two questions open to node {node}: {at:?}"
					);
				} else {
					assert!(at.len() <= 24, "node {node}: {at:?}");
					assert!(
						at.windows(2).all(|two| two[1] - two[0] >= 50),
						"no pause at node {node}: {at:?}"
					);
				}
			}
			fixture.expect_nothing_more().await;
		});
	}
}

/// Node 1 says "unavailable" `before` times and then fails for good. The others are never able.
async fn a_final_failure(last: Read, denies_after: Option<usize>, kind: ErrorKind, before: usize) {
	let mut steps = vec![Read::Stopping; before];
	steps.push(last);
	let fixture = start(Setup {
		reads: vec![
			(1, steps),
			(2, vec![Read::Stopping; ALWAYS]),
			(3, vec![Read::Stopping; ALWAYS]),
		],
		denies_stream: denies_after.map(|after| (1, after)),
		..Setup::default()
	});
	let asked = ask(&fixture).await;
	assert_eq!(
		asked.result.as_ref().map_err(|error| error.kind()),
		Err(kind),
		"{last:?} after {before}: asked {:?}",
		asked.questions
	);
	// A denied stream carries no question.
	let heard = before + usize::from(denies_after.is_none());
	assert_eq!(asked.to(1).len(), heard, "{:?}", asked.questions);
	assert!(asked.took <= ms(100), "{:?}", asked.took);
	fixture.expect_nothing_more().await;
}

#[test]
fn a_final_failure_ends_the_call_at_the_first_question() {
	paused(a_final_failure(
		Read::Malformed,
		None,
		ErrorKind::InvalidData,
		0,
	));
	paused(a_final_failure(
		Read::WrongStream,
		None,
		ErrorKind::InvalidData,
		0,
	));
	paused(a_final_failure(
		Read::Stopping,
		Some(0),
		ErrorKind::PermissionDenied,
		0,
	));
}

#[test]
fn a_malformed_answer_ends_the_call_when_a_node_is_asked_again() {
	paused(a_final_failure(
		Read::Malformed,
		None,
		ErrorKind::InvalidData,
		1,
	));
}

#[test]
fn an_answer_on_a_wrong_stream_ends_the_call_when_a_node_is_asked_again() {
	paused(a_final_failure(
		Read::WrongStream,
		None,
		ErrorKind::InvalidData,
		1,
	));
}

#[test]
fn a_denied_stream_ends_the_call_when_a_node_is_asked_again() {
	paused(a_final_failure(
		Read::Stopping,
		Some(1),
		ErrorKind::PermissionDenied,
		1,
	));
}

#[test]
fn a_caller_that_goes_away_ends_the_questions() {
	paused(async {
		let fixture = start(nodes_that(&[Read::Stopping, Read::Silence, Read::Stopping]));
		let ended = tokio::time::timeout(ms(2000), barrier(&fixture)).await;
		assert!(
			ended.is_err(),
			"the call ended before its caller: {ended:?}"
		);
		assert_eq!(fixture.active_streams.load(Ordering::SeqCst), 0);
		fixture.expect_nothing_more().await;
	});
}

#[test]
fn a_node_that_joins_during_the_call_is_asked() {
	paused(async {
		let fixture = start(Setup {
			reads: vec![(1, vec![Read::Stopping; ALWAYS])],
			knows_only: Some(1),
			..Setup::default()
		});
		let joins = async {
			tokio::time::sleep(ms(700)).await;
			let all = fixture.script.status_wire(Some(1), None);
			fixture.client.apply_snapshot(&all);
			std::future::pending::<()>().await
		};
		let asked = tokio::select! {
			asked = ask(&fixture) => asked,
			_ = joins => unreachable!(),
		};
		asked.answered_by(1300);
		assert!(asked.to(2).iter().chain(&asked.to(3)).all(|at| *at >= 700));
	});
}

#[test]
fn a_cluster_without_a_data_node_fails_the_call_at_once() {
	paused(async {
		let control = NodeRoleSet::empty().with(NodeRole::Control);
		let fixture = start(Setup {
			members: [1, 2, 3].map(|id| (id, control)).into(),
			..Setup::default()
		});
		let asked = ask(&fixture).await;
		assert_eq!(
			asked.result.as_ref().map_err(|error| error.kind()),
			Err(ErrorKind::NotConnected)
		);
		assert!(asked.took <= ms(10), "{:?}", asked.took);
	});
}
