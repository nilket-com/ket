//! ADR 0190, owed: a leader that stands again while the others still follow it. It has saved a
//! newer vote of its own, and its streams were created under the vote it leads by. They go on
//! sending under that vote, and the store gives them no notice: the newer vote is not committed.
//! When the node wins, the streams are joined and rebuilt, and what they sent meanwhile commits.
//!
//! Staged: the vote requests of the candidacy are lost, so that nobody grants or refuses it.
//! Not here: a change of the membership during the candidacy. While the node stands nothing it
//! proposes commits (seen here), so such a change cannot be made through the API in this ring.
use super::*;
use std::collections::BTreeSet;

#[tokio::test]
async fn streams_of_a_leader_that_stands_again_go_on_and_are_rebuilt_at_its_win() {
	let ring = Ring::start_with(
		history::build(64, false),
		ConsensusTiming::from_base_millis(1000).unwrap(),
		false,
		Some(stale::Pause::open()),
	)
	.await;
	let leader = ring.leader();
	let led = Vote::<u32>::new_committed(4, 2);
	let all_applied = |index: u64| {
		ring.voters.iter().all(|v| {
			let applied = v.raft.metrics().borrow().last_applied;
			applied.is_some_and(|id| id.index >= index)
		})
	};
	let sent = |i: usize| ring.peers[i].lock().unwrap().ranges.clone();
	let unhurt = |i: usize| {
		let peer = ring.peers[i].lock().unwrap();
		assert!(
			peer.higher.is_empty() && peer.refused.is_empty(),
			"{peer:?}"
		);
	};
	let write = || async {
		let writing = leader.client_write(ring.next.clone());
		let Ok(reply) = tokio::time::timeout(WATCHDOG, writing).await else {
			panic!(
				"no write: leader {:?}, peers {:?}",
				leader.metrics().borrow().clone(),
				ring.peers
			)
		};
		reply.unwrap().log_id
	};
	let first = write().await;
	assert_eq!(first.index, 258, "after node 2's own tail and its blank");
	ring.wait(|| all_applied(258)).await;

	let stood = stale::stand(&ring).await;
	assert_eq!(stood, Vote::new(5, 2));
	// A write while it stands. The old streams carry it to both others under the old vote.
	let answered = FOLLOWERS.map(|i| ring.peers[i].lock().unwrap().answered);
	let pending = {
		let (leader, next) = (leader.clone(), ring.next.clone());
		tokio::spawn(async move { leader.client_write(next).await })
	};
	// Answered, so that the entry is in the other's log and not only on its way.
	ring.wait(|| {
		FOLLOWERS.iter().enumerate().all(|(at, &i)| {
			let peer = ring.peers[i].lock().unwrap();
			peer.answered > answered[at] && peer.ranges.last().is_some_and(|r| r.2 == 259)
		})
	})
	.await;
	for i in FOLLOWERS {
		let ranges = sent(i);
		let last = ranges.last().unwrap();
		assert_eq!(
			(last.0, last.1, last.2),
			(led.leader_id.term, Some(258), 259),
			"sent under the vote it leads by"
		);
		unhurt(i);
		let mut theirs = ring.voters[i].log.clone();
		let held = theirs.try_get_log_entries(259..=259).await.unwrap();
		assert_eq!(held.len(), 1, "node {} has the entry", i + 1);
	}
	let mut store = ring.voters[1].log.clone();
	assert_eq!(
		store.read_vote().await.unwrap(),
		Some(stood),
		"premise: all of it while the node stands"
	);
	let standing = (
		pending.is_finished(),
		leader.metrics().borrow().last_applied.map(|id| id.index),
	);
	assert_eq!(
		standing,
		(false, Some(258)),
		"while it stands the write is sent and kept, but neither committed nor answered"
	);

	// The win: the requests arrive again.
	stale::hear(&ring);
	let before_win = FOLLOWERS.map(|i| sent(i).len());
	let won = tokio::time::timeout(WATCHDOG, async {
		loop {
			let vote = leader.metrics().borrow().vote;
			if vote.is_committed() && vote.leader_id > led.leader_id {
				break vote;
			}
			let _ = leader.trigger().elect().await;
			tokio::time::sleep(Duration::from_millis(250)).await;
		}
	})
	.await
	.expect("node 2 wins");
	let last = write().await;
	assert!(
		last.index > 260,
		"after the entry sent while standing and the blank"
	);
	ring.wait(|| all_applied(last.index)).await;
	let answer = tokio::time::timeout(WATCHDOG, pending).await;
	for (at, i) in FOLLOWERS.into_iter().enumerate() {
		let ranges = sent(i);
		let terms: BTreeSet<u64> = ranges[before_win[at]..].iter().map(|r| r.0).collect();
		// The loop above may ask for an election once more while a win is being committed, so
		// the node can win twice; `won` is then the later one.
		assert!(
			terms.iter().all(|term| *term > led.leader_id.term)
				&& terms.last() == Some(&won.leader_id.term),
			"the rebuilt streams send under a vote of a win, at last the one it leads by, and never the old one: {ranges:?}"
		);
		unhurt(i);
		// The entry of the candidacy is the one every node kept.
		let mut theirs = ring.voters[i].log.clone();
		let mut ours = ring.voters[1].log.clone();
		assert_eq!(
			theirs.try_get_log_entries(259..=259).await.unwrap()[0].log_id,
			ours.try_get_log_entries(259..=259).await.unwrap()[0].log_id
		);
	}
	let answer = match answer {
		Ok(Ok(Ok(reply))) => format!("{:?}", reply.log_id),
		Ok(Ok(Err(error))) => format!("{error:?}"),
		Ok(Err(error)) => format!("{error:?}"),
		Err(_) => "none in time".to_owned(),
	};
	eprintln!(
		"ADR 0190: stood with {stood:?} while leading under {led:?}; while it stood, the write had ended: {}, applied: {:?}; won with {won:?}; the write's answer: {answer}; last write at {last:?}",
		standing.0, standing.1
	);
	ring.close().await;
}
