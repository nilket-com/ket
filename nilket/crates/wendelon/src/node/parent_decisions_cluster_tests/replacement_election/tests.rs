//! The outer election wait records its two sequential observations. Keep all
//! diagnostic reads of other nodes off the polling path.
use super::*;
use crate::consensus::raft_network::vote_observation::Recording;
use openraft::{BasicNode, LogId, RaftMetrics, ServerState, Vote};
use std::collections::VecDeque;
use std::fmt::Write;
use std::sync::{Arc, Mutex};
use tokio::task::JoinSet;
use tokio::time::Instant;

const CAPACITY: usize = 640;
const FAILURE: &str = "the replacement never led";

struct History<T> {
	rows: VecDeque<T>,
	dropped: usize,
}

impl<T> Default for History<T> {
	fn default() -> Self {
		Self {
			rows: VecDeque::new(),
			dropped: 0,
		}
	}
}

impl<T> History<T> {
	fn push(&mut self, row: T) {
		if self.rows.len() == CAPACITY {
			self.rows.pop_front();
			self.dropped += 1;
		}
		self.rows.push_back(row);
	}
}

#[derive(Debug, PartialEq, Eq)]
struct View {
	id: u32,
	term: u64,
	vote: Vote<u32>,
	state: ServerState,
	leader: Option<u32>,
	last_log_index: Option<u64>,
	last_applied: Option<LogId<u32>>,
	voters: Vec<u32>,
}

impl From<&RaftMetrics<u32, BasicNode>> for View {
	fn from(m: &RaftMetrics<u32, BasicNode>) -> Self {
		Self {
			id: m.id,
			term: m.current_term,
			vote: m.vote,
			state: m.state,
			leader: m.current_leader,
			last_log_index: m.last_log_index,
			last_applied: m.last_applied,
			voters: m.membership_config.membership().voter_ids().collect(),
		}
	}
}

struct Sample {
	begin: Instant,
	end: Instant,
	view: View,
}

struct Poll {
	begin: Instant,
	own_end: Instant,
	end: Instant,
	own: Option<u32>,
	mapped: Option<u32>, // None only when the second check was skipped.
}

pub(super) struct LeadershipWatch {
	start: Instant,
	lost: u32,
	replacement: u32,
	map_source: u32,
	tasks: JoinSet<()>,
	views: Vec<(u32, Arc<Mutex<History<Sample>>>)>,
	polls: History<Poll>,
	votes: Recording,
}

impl LeadershipWatch {
	pub(super) fn start(cluster: &Cluster, lost: u32) -> Self {
		let start = Instant::now();
		let votes = cluster.node(lost).vote_observer.arm();
		let mut tasks = JoinSet::new();
		let mut views = Vec::new();
		for node in &cluster.nodes {
			let mut rx = node.raft.metrics();
			let mut rows = History::default();
			// Capture the initial sample synchronously, before the election is enqueued.
			let begin = Instant::now();
			let view = View::from(&*rx.borrow_and_update());
			rows.push(Sample {
				begin,
				end: Instant::now(),
				view,
			});
			let samples = Arc::new(Mutex::new(rows));
			views.push((node.local_node.id, samples.clone()));
			tasks.spawn(async move {
				while rx.changed().await.is_ok() {
					let begin = Instant::now();
					let view = View::from(&*rx.borrow_and_update());
					let end = Instant::now();
					let mut samples = samples.lock().unwrap_or_else(|e| e.into_inner());
					if !samples.rows.back().is_some_and(|s| s.view == view) {
						samples.push(Sample { begin, end, view });
					}
				}
			});
		}
		Self {
			start,
			lost,
			replacement: ALLOCATED_BASE,
			map_source: cluster.nodes[0].local_node.id,
			tasks,
			views,
			polls: History::default(),
			votes,
		}
	}

	pub(super) fn poll(
		&mut self,
		begin: Instant,
		own_end: Instant,
		own: Option<u32>,
		mapped: Option<u32>,
	) {
		self.polls.push(Poll {
			begin,
			own_end,
			end: Instant::now(),
			own,
			mapped,
		});
	}

	pub(super) fn check_deadline(&mut self, deadline: Instant, elect: (Instant, Instant)) {
		if Instant::now() < deadline {
			return;
		}
		self.tasks.abort_all();
		panic!("{FAILURE}\n{}", self.report(elect));
	}

	fn report(&self, elect: (Instant, Instant)) -> String {
		let at = |t: Instant| t.saturating_duration_since(self.start);
		let mut out = format!(
			"Elect enqueue +{:?}..+{:?}; sequential reads. Watch updates coalesce; intermediate states may be missing. Membership near Elect is not membership at handling.\n",
			at(elect.0),
			at(elect.1)
		);
		let _ = writeln!(
			out,
			"checks: {} retained, {} dropped; own slot {} instance {}, mapped slot returned by source {}",
			self.polls.rows.len(),
			self.polls.dropped,
			self.lost,
			self.replacement,
			self.map_source
		);
		// Compress consecutive identical answers, preserving the number of
		// iterations and the first and last call brackets for each run.
		let rows = &self.polls.rows;
		let mut i = 0;
		while i < rows.len() {
			let first = &rows[i];
			let mut j = i + 1;
			while j < rows.len() && (rows[j].own, rows[j].mapped) == (first.own, first.mapped) {
				j += 1;
			}
			let bracket = |p: &Poll| {
				let b = match p.mapped {
					Some(slot) => format!("slot {slot} +{:?}..+{:?}", at(p.own_end), at(p.end)),
					None => "skipped (own check missed)".to_owned(),
				};
				format!(
					"(a) {:?} +{:?}..+{:?}, (b) {b}",
					p.own,
					at(p.begin),
					at(p.own_end)
				)
			};
			let _ = write!(out, "  {}x {}", j - i, bracket(first));
			if j - i > 1 {
				let _ = write!(out, " ... {}", bracket(&rows[j - 1]));
			}
			out.push('\n');
			i = j;
		}
		for (slot, history) in &self.views {
			let Ok(samples) = history.try_lock() else {
				let _ = writeln!(out, "slot {slot}: history unavailable at failure");
				continue;
			};
			let _ = writeln!(
				out,
				"slot {slot} watch: {} retained changes, {} dropped",
				samples.rows.len(),
				samples.dropped
			);
			for s in &samples.rows {
				let _ = writeln!(out, "  +{:?}..+{:?} {:?}", at(s.begin), at(s.end), s.view);
			}
			if *slot == self.lost {
				if let Some(leader) = samples
					.rows
					.iter()
					.find(|s| s.view.id == self.replacement && s.view.state == ServerState::Leader)
				{
					let _ = writeln!(
						out,
						"first retained observation of replacement as Leader at term {} +{:?}..+{:?}",
						leader.view.term,
						at(leader.begin),
						at(leader.end)
					);
				} else {
					out.push_str(
						"no positive observation of replacement leading in retained watch samples\n",
					);
				}
				for (leader, follower) in samples.rows.iter().zip(samples.rows.iter().skip(1)) {
					if leader.view.state != ServerState::Leader
						|| leader.view.id != self.replacement
						|| follower.view.state != ServerState::Follower
						|| follower.view.id != self.replacement
					{
						continue;
					}
					if rows.iter().zip(rows.iter().skip(1)).any(|(a, b)| {
						a.own != Some(self.replacement)
							&& b.own != Some(self.replacement)
							&& a.own_end < leader.begin
							&& follower.end < b.begin
					}) {
						let _ = writeln!(
							out,
							"replacement observed as Leader at term {}, then Follower between two own-check samples",
							leader.view.term
						);
					}
				}
			}
		}
		match self.votes.try_lock() {
			Ok(votes) => out.push_str(&votes.report(self.start)),
			Err(_) => out.push_str("outgoing vote history unavailable at failure\n"),
		}
		out
	}
}

fn scripted(start: Instant) -> LeadershipWatch {
	LeadershipWatch {
		start,
		lost: 43,
		replacement: ALLOCATED_BASE,
		map_source: 41,
		tasks: JoinSet::new(),
		views: Vec::new(),
		polls: History::default(),
		votes: Default::default(),
	}
}

#[tokio::test]
async fn replacement_election_witness_distinguishes_the_two_checks_and_watched_leadership() {
	use std::time::Duration;
	let start = Instant::now();
	let t = |i| start + Duration::from_millis(i);
	let mut w = scripted(start);
	let sample = |i, role, term| Sample {
		begin: t(i),
		end: t(i + 1),
		view: View {
			id: ALLOCATED_BASE,
			term,
			vote: Vote::new_committed(
				term,
				if role == ServerState::Leader {
					ALLOCATED_BASE
				} else {
					41
				},
			),
			state: role,
			leader: Some(if role == ServerState::Leader {
				ALLOCATED_BASE
			} else {
				41
			}),
			last_log_index: Some(3),
			last_applied: None,
			voters: vec![41, 42, ALLOCATED_BASE],
		},
	};
	let mut samples = History::default();
	samples.push(sample(2, ServerState::Leader, 5));
	samples.push(sample(4, ServerState::Follower, 6));
	w.views.push((43, Arc::new(Mutex::new(samples))));
	for (i, own, mapped) in [
		(0, Some(41), None),
		(6, Some(41), None),
		(8, Some(ALLOCATED_BASE), Some(42)),
	] {
		w.polls.push(Poll {
			begin: t(i),
			own_end: t(i + 1),
			end: t(i + 2),
			own,
			mapped,
		});
	}
	let report = w.report((start, start));
	assert!(report.contains("first retained observation of replacement as Leader at term 5"));
	assert!(report.contains("2x (a) Some(41)"));
	assert!(report.contains("(b) skipped (own check missed)"));
	assert!(report.contains("(b) slot 42"));
	assert!(report.contains("Leader at term 5, then Follower between two own-check samples"));
	w.polls.rows[1].begin = t(5); // simultaneous bracket edge does not establish order
	assert!(
		!w.report((start, start))
			.contains("between two own-check samples")
	);
}

#[tokio::test]
async fn replacement_election_deadline_preserves_the_original_panic_with_empty_or_full_history() {
	let now = Instant::now();
	for count in [0, CAPACITY + 3] {
		let mut w = scripted(now);
		for _ in 0..count {
			w.poll(now, now, None, None);
		}
		let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
			w.check_deadline(now, (now, now))
		}))
		.unwrap_err();
		let message = panic.downcast_ref::<String>().unwrap();
		assert_eq!(message.lines().next(), Some(FAILURE));
		let dropped = count.saturating_sub(CAPACITY);
		assert!(message.contains(&format!(
			"checks: {} retained, {dropped} dropped",
			count.min(CAPACITY)
		)));
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn replacement_election_vote_witness_binds_real_calls_to_the_sending_factory() {
	let cluster = Cluster::start().await;
	until_ready(&cluster, None).await;
	let leader = cluster.leader().await;
	let source = cluster.node(leader);
	let peer = cluster
		.nodes
		.iter()
		.find(|n| n.local_node.id != leader)
		.unwrap();
	let votes = source.vote_observer.arm();
	let independent = peer.vote_observer.arm();
	let start = Instant::now();
	source.raft.trigger().elect().await.unwrap();
	tokio::time::timeout(BOUND, async {
		loop {
			if votes
				.lock()
				.unwrap()
				.attempts
				.iter()
				.any(|call| call.has_return())
			{
				break;
			}
			tokio::time::sleep(TICK).await;
		}
	})
	.await
	.expect("a real outgoing vote call must return");
	{
		let log = votes.lock().unwrap();
		assert!(
			log.attempts
				.iter()
				.all(|c| c.serving == leader && c.target != leader)
		);
		eprintln!("binding control: {}", log.report(start));
	}
	let other = independent.lock().unwrap();
	assert!(
		other
			.attempts
			.iter()
			.all(|c| c.serving == peer.local_node.id && c.serving != leader)
	);
}
