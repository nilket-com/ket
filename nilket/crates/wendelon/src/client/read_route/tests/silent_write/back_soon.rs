//! DC-397: a node that was silent is used again soon after it is back. The rows that it holds can
//! be written nowhere else, and the other nodes go on naming it.

use super::*;

impl Fixture {
	/// The client found out that `id` gives no stream.
	fn lists(&self, id: u32) {
		self.client.found_silent(node(id), None);
		assert!(self.client.silent_nodes.holds(node(id)));
	}

	/// When node `id` was asked for STATUS.
	fn asked(&self, id: u32) -> Vec<u64> {
		let seen = self.script.seen.lock().unwrap();
		seen.iter()
			.filter(|seen| seen.node == id && seen.got == Got::Status)
			.map(|seen| seen.at)
			.collect()
	}
}

/// The others name node 1 as the place for the write, and it is back.
#[tokio::test(start_paused = true)]
async fn a_write_whose_holder_is_back_after_a_second_commits_there() {
	let names_it = || vec![Read::Says(ms(0), Say::NotLeader(1)); 9];
	let fixture = start(Setup {
		reads: vec![(2, names_it()), (3, names_it())],
		parent_decisions: true,
		..Setup::default()
	});
	fixture.lists(1);
	tokio::time::sleep(ms(1_000)).await;
	let (result, took) = fixture.write(1).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert_eq!(fixture.wrote(1).last(), Some(&1));
	assert!(near(took, 0), "after {took} ms");
}

/// The node is back already when the client finds an old exchange with it silent. Until it is
/// asked, the others name it, and that spends nothing.
#[tokio::test(start_paused = true)]
async fn a_write_just_after_its_holder_was_listed_commits_there() {
	let names_it = || vec![Read::Says(ms(0), Say::SendsTo(1)); 1_000];
	let fixture = start(Setup {
		reads: vec![(2, names_it()), (3, names_it())],
		parent_decisions: true,
		..Setup::default()
	});
	fixture.lists(1);
	let (result, took) = fixture.write(1).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert_eq!(fixture.wrote(1).last(), Some(&1));
	assert!((50..=400).contains(&took), "after {took} ms");
}

/// A node that fails each ask at once is asked again after a quarter of its absence: 100 ms at
/// least, a second at most.
#[tokio::test(start_paused = true)]
async fn a_node_is_seen_soon_after_a_short_absence() {
	for (away, seen_by) in [(50, 100), (760, 950), (2_000, 2_500), (30_000, 31_000)] {
		let fixture = start(Setup {
			statuses: vec![(1, vec![Status::Cut])],
			parent_decisions: true,
			..Setup::default()
		});
		fixture.lists(1);
		tokio::time::sleep(ms(away)).await;
		assert!(fixture.client.silent_nodes.holds(node(1)), "away {away} ms");
		let answers = [Status::Names(Some(1))].into();
		fixture.script.statuses.lock().unwrap().insert(1, answers);
		tokio::time::sleep(ms(seen_by - away + 10)).await;
		let still = fixture.client.silent_nodes.holds(node(1));
		assert!(!still, "away {away} ms: {:?}", fixture.asked(1));
	}
}

/// However long it was away: a dial of the dead node can still run for a second, and the longest
/// pause is another.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_back_leaves_the_list_within_two_seconds() {
	for away in [0, 50, 300, 1_000, 3_000, 10_000, 100_000] {
		let fixture = start(Setup {
			parent_decisions: true,
			..Setup::default()
		});
		fixture.lives.kill(1);
		fixture.lists(1);
		tokio::time::sleep(ms(away)).await;
		assert!(fixture.client.silent_nodes.holds(node(1)), "away {away} ms");
		fixture.lives.restart(1);
		tokio::time::sleep(ms(2_050)).await;
		assert!(
			!fixture.client.silent_nodes.holds(node(1)),
			"away {away} ms"
		);
	}
}

/// A node that stays silent is asked often at first and then at most once a second.
#[tokio::test(start_paused = true)]
async fn a_node_that_stays_silent_is_asked_less_often() {
	let fixture = start(Setup {
		statuses: vec![(1, vec![Status::Silence])],
		parent_decisions: true,
		..Setup::default()
	});
	fixture.lists(1);
	tokio::time::sleep(ms(60_000)).await;
	let asked = fixture.asked(1);
	assert!(near(asked[0], 100), "{asked:?}");
	for two in asked.windows(2) {
		// Each ask waits a second for its answer.
		let ended = two[0] + 1_000;
		let pause = (ended / 4).clamp(100, 1_000);
		assert!(near(two[1], ended + pause), "{asked:?}");
	}
	assert!((25..=33).contains(&asked.len()), "{asked:?}");
}

/// A node that is found silent while another one has been so for long is asked as soon.
#[tokio::test(start_paused = true)]
async fn every_silent_node_is_asked_in_its_own_time() {
	let fixture = start(Setup {
		statuses: vec![(1, vec![Status::Silence])],
		parent_decisions: true,
		..Setup::default()
	});
	fixture.lists(1);
	for wait in [20_000, 20_350, 20_700] {
		tokio::time::sleep(ms(wait)).await;
		fixture.lists(2);
		tokio::time::sleep(ms(150)).await;
		assert!(!fixture.client.silent_nodes.holds(node(2)));
		assert!(fixture.client.silent_nodes.holds(node(1)));
	}
}

/// Once a node is off the list it is not asked, whatever took it off, and the other one is.
#[tokio::test(start_paused = true)]
async fn a_node_that_was_heard_is_not_asked_any_longer() {
	let fixture = start(Setup {
		statuses: [1, 2].map(|id| (id, vec![Status::Silence])).into(),
		parent_decisions: true,
		..Setup::default()
	});
	fixture.lists(1);
	fixture.lists(2);
	tokio::time::sleep(ms(10_000)).await;
	fixture.client.silent_nodes.heard(node(2));
	let (first, second) = (fixture.asked(1).len(), fixture.asked(2).len());
	assert!(second > 0, "premise: it was asked");
	tokio::time::sleep(ms(20_000)).await;
	assert!(fixture.asked(1).len() > first);
	assert_eq!(fixture.asked(2).len(), second);
}
