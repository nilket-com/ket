//! DC-297. An armed lease owner records only its own awaited refresh. A direct test
//! call, a different node, or an overlapping transport task cannot write its record.
//!
//! While a pass runs, its record is published as the owner's `current` pass (D1), so a
//! sample can tell a pass that was still running from one that completed. Each reading
//! carries the instant taken while its lock was held: the counters, the history (with
//! `current`), and the pass itself, in that order, never two locks at once and never a
//! lock across an await. A marker is the last point the pass reached, not a wait.
use super::PassWake;
use crate::consensus::StoreIncarnation;
use crate::schema::{LeaseDescriptor, LeaseStatus};
use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::time::Instant;

/// The completed passes kept per owner; older ones are evicted and counted.
pub(crate) const CAPACITY: usize = 2048;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Target {
	pub(crate) range: u64,
	pub(crate) holder: u32,
	pub(crate) generation: Option<u64>,
	pub(crate) incarnation: Option<StoreIncarnation>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
	/// The chunk was selected and no outcome has been observed for it yet. Whether it
	/// was submitted is not observed: the pass budget may refuse it before any poll.
	Selected,
	Unanswered,
	Error(String),
	Refused(LeaseStatus),
	Answered {
		granted: BTreeSet<u64>,
		denied: BTreeSet<u64>,
	},
}

#[derive(Clone, Debug)]
pub(crate) struct Chunk {
	pub(crate) leader: u32,
	pub(crate) selected_at: Instant,
	pub(crate) targets: Vec<Target>,
	pub(crate) outcome: Outcome,
}

/// Where a pass is in its life. The owner moves it out of `Running` exactly once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum State {
	#[default]
	Running,
	Finished,
	Cancelled,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Pass {
	pub(crate) leader: Option<u32>,
	pub(crate) targets: Option<usize>,
	pub(crate) stop: &'static str,
	pub(crate) chunks: Vec<Chunk>,
	/// The last marker the pass reached, and when. Not a claim about a wait.
	pub(crate) marker: Option<(&'static str, Instant)>,
	pub(crate) state: State,
}

tokio::task_local! { static ACTIVE: Arc<Mutex<Pass>>; }

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn note(f: impl FnOnce(&mut Pass)) {
	let _ = ACTIVE.try_with(|pass| f(&mut locked(pass)));
}

/// The pass reached `name`, immediately before the call it names.
pub(crate) fn marker(name: &'static str) {
	note(|pass| pass.marker = Some((name, Instant::now())));
}

/// The pass read `leader` and is about to read its targets.
pub(crate) fn targets_read(leader: Option<u32>) {
	note(|pass| {
		pass.leader = leader;
		pass.stop = "targets read expired";
		pass.marker = Some(("targets read", Instant::now()));
	});
}

pub(crate) fn start_chunk(holder: u32, leader: u32, chunk: &[(u64, u64, Option<u64>)]) {
	note(|pass| {
		let selected_at = Instant::now();
		pass.marker = Some(("chunk selected", selected_at));
		pass.chunks.push(Chunk {
			leader,
			selected_at,
			targets: chunk
				.iter()
				.map(|&(range, _, generation)| Target {
					range,
					generation,
					holder,
					incarnation: None,
				})
				.collect(),
			outcome: Outcome::Selected,
		});
	});
}

pub(crate) fn built(incarnation: StoreIncarnation, generations: impl Iterator<Item = Option<u64>>) {
	note(|pass| {
		if let Some(chunk) = pass.chunks.last_mut() {
			for (target, generation) in chunk.targets.iter_mut().zip(generations) {
				target.incarnation = Some(incarnation);
				target.generation = generation;
			}
		}
	});
}

pub(crate) fn refused(status: LeaseStatus) {
	note(|pass| {
		if let Some(chunk) = pass.chunks.last_mut() {
			chunk.outcome = Outcome::Refused(status);
		}
	});
}

pub(crate) fn finished_chunk(result: Option<&std::io::Result<Vec<LeaseDescriptor>>>) {
	note(|pass| {
		let chunk = pass.chunks.last_mut().expect("this owner began the chunk");
		chunk.outcome = match result {
			None => {
				pass.stop = "unanswered";
				Outcome::Unanswered
			}
			Some(Err(e)) => Outcome::Error(e.to_string()),
			Some(Ok(_)) if matches!(chunk.outcome, Outcome::Refused(_)) => return,
			Some(Ok(leases)) => {
				// Both decoders have validated all entries. A whole-request refusal
				// was recorded separately before returning an empty lease list.
				let granted: BTreeSet<_> = leases.iter().map(|l| l.range_start).collect();
				let denied = chunk
					.targets
					.iter()
					.map(|t| t.range)
					.filter(|r| !granted.contains(r))
					.collect();
				Outcome::Answered { granted, denied }
			}
		};
	});
}

#[derive(Debug)]
pub(crate) struct Finished {
	pub(crate) seq: u64,
	pub(crate) prior: u64,
	pub(crate) begun: u64,
	pub(crate) start: Instant,
	pub(crate) end: Instant,
	pub(crate) pass: Pass,
}

/// The pass the owner is running, as published when it began.
#[derive(Clone, Debug)]
pub(crate) struct Current {
	pub(crate) seq: u64,
	pub(crate) begun: u64,
	pub(crate) start: Instant,
	pass: Arc<Mutex<Pass>>,
}

#[derive(Default, Clone, Debug)]
pub(crate) struct History {
	pub(crate) records: VecDeque<Arc<Finished>>,
	pub(crate) evicted: u64,
	/// The last sequence number given to a pass; a cancelled pass leaves a gap.
	pub(crate) last_seq: u64,
	pub(crate) current: Option<Current>,
}

/// What the pass published as current at the history read was, when read under its own lock.
#[derive(Clone, Debug)]
pub(crate) enum InFlight {
	/// No pass was published as current at the history read.
	None,
	/// The pass was Running when read at `read_at`, under its lock.
	Running {
		seq: u64,
		begun: u64,
		start: Instant,
		read_at: Instant,
		pass: Pass,
	},
	/// The pass was already finished or cancelled when read at `read_at`, under its lock.
	/// It may have been so already at the history read.
	Terminal {
		seq: u64,
		begun: u64,
		start: Instant,
		read_at: Instant,
		state: State,
	},
}

/// The first half of a sample: the counters, then the history with its current pass.
#[derive(Clone, Debug)]
pub(crate) struct Captured {
	pub(crate) requested: u64,
	pub(crate) completed: u64,
	/// Taken right after both counters were loaded.
	pub(crate) counters_at: Instant,
	pub(crate) history: History,
	/// Taken while the history lock was held.
	pub(crate) history_at: Instant,
}

#[derive(Clone, Debug)]
pub(crate) struct Sample {
	pub(crate) requested: u64,
	pub(crate) completed: u64,
	pub(crate) counters_at: Instant,
	pub(crate) history: History,
	pub(crate) history_at: Instant,
	pub(crate) in_flight: InFlight,
}

impl Captured {
	/// The second half: the current pass, read with the history lock already released;
	/// its state and the instant are taken under the pass's own lock.
	pub(crate) fn read(self) -> Sample {
		let in_flight = match &self.history.current {
			None => InFlight::None,
			Some(current) => {
				let (pass, read_at) = {
					let pass = locked(&current.pass);
					(pass.clone(), Instant::now())
				};
				match pass.state {
					State::Running => InFlight::Running {
						seq: current.seq,
						begun: current.begun,
						start: current.start,
						read_at,
						pass,
					},
					state => InFlight::Terminal {
						seq: current.seq,
						begun: current.begun,
						start: current.start,
						read_at,
						state,
					},
				}
			}
		};
		Sample {
			requested: self.requested,
			completed: self.completed,
			counters_at: self.counters_at,
			history: self.history,
			history_at: self.history_at,
			in_flight,
		}
	}
}

impl PassWake {
	pub(crate) fn watch_leases(&self) -> &Mutex<History> {
		self.lease_passes.get_or_init(Mutex::default)
	}

	/// The counters, then the history; the current pass is not read yet.
	pub(crate) fn capture_leases(&self) -> Captured {
		let requested = self.requested.load(Ordering::Acquire);
		let completed = self.completed.load(Ordering::Acquire);
		let counters_at = Instant::now();
		let (history, history_at) = {
			let history = locked(self.watch_leases());
			(history.clone(), Instant::now())
		};
		Captured {
			requested,
			completed,
			counters_at,
			history,
			history_at,
		}
	}

	pub(crate) fn sample_leases(&self) -> Sample {
		self.capture_leases().read()
	}
}

/// Clears the owner's current pass if the pass is dropped before it is recorded: a
/// cancelled or unwinding pass marks itself first, then clears only its own entry.
struct Owned<'a> {
	history: &'a Mutex<History>,
	pass: &'a Arc<Mutex<Pass>>,
	seq: u64,
	recorded: bool,
}

impl Drop for Owned<'_> {
	fn drop(&mut self) {
		if self.recorded {
			return;
		}
		locked(self.pass).state = State::Cancelled;
		let mut history = locked(self.history);
		if history.current.as_ref().is_some_and(|c| c.seq == self.seq) {
			history.current = None;
		}
	}
}

/// Called for both the seed and subsequent passes, immediately before the owner
/// publishes completion. The interval (prior, begun] answers exactly those tickets.
pub(crate) async fn observed(
	wake: &Option<Arc<PassWake>>,
	begun: u64,
	refresh: impl Future<Output = ()>,
) {
	if let Some(wake) = wake {
		wake.lease_pass_may_refresh().await;
	}
	let Some((wake, history)) = wake.as_ref().and_then(|w| Some((w, w.lease_passes.get()?))) else {
		return refresh.await;
	};
	let start = Instant::now();
	let pass = Arc::new(Mutex::new(Pass::default()));
	let seq = {
		let mut history = locked(history);
		history.last_seq += 1;
		let seq = history.last_seq;
		history.current = Some(Current {
			seq,
			begun,
			start,
			pass: pass.clone(),
		});
		seq
	};
	let mut owned = Owned {
		history,
		pass: &pass,
		seq,
		recorded: false,
	};
	ACTIVE.scope(pass.clone(), refresh).await;
	// Out of Running before the record exists: a later read of the pass, through a
	// `current` cloned earlier, reads it as terminal, never as running.
	let mut done = std::mem::replace(
		&mut *locked(&pass),
		Pass {
			state: State::Finished,
			..Pass::default()
		},
	);
	done.state = State::Finished;
	let prior = wake.completed.load(Ordering::Acquire);
	{
		let mut history = locked(history);
		if history.records.len() == CAPACITY {
			history.records.pop_front();
			history.evicted += 1;
		}
		history.records.push_back(Arc::new(Finished {
			seq,
			prior,
			begun,
			start,
			end: Instant::now(),
			pass: done,
		}));
		if history.current.as_ref().is_some_and(|c| c.seq == seq) {
			history.current = None;
		}
	}
	owned.recorded = true;
}
