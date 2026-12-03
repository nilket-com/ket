//! DC-297. An armed lease owner records only its own awaited refresh. A direct test
//! call, a different node, or an overlapping transport task cannot write its record.
//!
//! While a pass runs, its record is published as the owner's `current` pass (D1), so a
//! sample can tell a pass that is still running, and the stage it is in, from one that
//! completed. A sample reads `current` under the history lock, releases it, and only then
//! reads the pass; a pass that finished or was cancelled in between reads as changed,
//! never as running. No lock is held across an await or inside another.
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
	/// The chunk was sent and its answer has not been handled yet. Only a running or
	/// cancelled pass can hold one; it is never a completed outcome.
	Pending,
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
	pub(crate) start: Instant,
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
	/// The awaited stage the pass entered last, and when.
	pub(crate) stage: Option<(&'static str, Instant)>,
	pub(crate) state: State,
}

tokio::task_local! { static ACTIVE: Arc<Mutex<Pass>>; }

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn note(f: impl FnOnce(&mut Pass)) {
	let _ = ACTIVE.try_with(|pass| f(&mut locked(pass)));
}

/// The pass is about to await `name`.
pub(crate) fn stage(name: &'static str) {
	note(|pass| pass.stage = Some((name, Instant::now())));
}

/// The pass read `leader` and is about to read its targets.
pub(crate) fn targets_read(leader: Option<u32>) {
	note(|pass| {
		pass.leader = leader;
		pass.stop = "targets read expired";
		pass.stage = Some(("targets read", Instant::now()));
	});
}

pub(crate) fn start_chunk(holder: u32, leader: u32, chunk: &[(u64, u64, Option<u64>)]) {
	note(|pass| {
		let start = Instant::now();
		pass.stage = Some((
			if leader == holder {
				"own chunk"
			} else {
				"remote rpc"
			},
			start,
		));
		pass.chunks.push(Chunk {
			leader,
			start,
			targets: chunk
				.iter()
				.map(|&(range, _, generation)| Target {
					range,
					generation,
					holder,
					incarnation: None,
				})
				.collect(),
			outcome: Outcome::Pending,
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

/// What a sample found running, read after the history lock was released.
#[derive(Clone, Debug)]
pub(crate) enum InFlight {
	/// No pass was current when the history was read.
	None,
	/// The current pass was still running when it was read at `read_at`.
	Running {
		seq: u64,
		begun: u64,
		start: Instant,
		read_at: Instant,
		pass: Pass,
	},
	/// The pass current at the history read had finished or been cancelled by `read_at`.
	Changed {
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
	pub(crate) captured_at: Instant,
	pub(crate) history: History,
}

#[derive(Clone, Debug)]
pub(crate) struct Sample {
	pub(crate) requested: u64,
	pub(crate) completed: u64,
	pub(crate) captured_at: Instant,
	pub(crate) history: History,
	pub(crate) in_flight: InFlight,
}

impl Captured {
	/// The second half: the current pass, read with the history lock already released.
	pub(crate) fn read(self) -> Sample {
		let in_flight = match &self.history.current {
			None => InFlight::None,
			Some(current) => {
				let pass = locked(&current.pass).clone();
				let read_at = Instant::now();
				match pass.state {
					State::Running => InFlight::Running {
						seq: current.seq,
						begun: current.begun,
						start: current.start,
						read_at,
						pass,
					},
					state => InFlight::Changed {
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
			captured_at: self.captured_at,
			history: self.history,
			in_flight,
		}
	}
}

impl PassWake {
	pub(crate) fn watch_leases(&self) -> &Mutex<History> {
		self.lease_passes.get_or_init(Mutex::default)
	}

	/// The counters and the history, each read once; the current pass is not read yet.
	pub(crate) fn capture_leases(&self) -> Captured {
		let requested = self.requested.load(Ordering::Acquire);
		let completed = self.completed.load(Ordering::Acquire);
		let captured_at = Instant::now();
		let history = locked(self.watch_leases()).clone();
		Captured {
			requested,
			completed,
			captured_at,
			history,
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
	let Some((wake, history)) = wake.as_ref().and_then(|w| Some((w, w.lease_passes.get()?))) else {
		return refresh.await;
	};
	let start = Instant::now();
	// A lease pass's first await is its control-leader read; only synchronous work precedes it.
	let pass = Arc::new(Mutex::new(Pass {
		stage: Some(("leader read", start)),
		..Pass::default()
	}));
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
	// Out of Running before the record exists: a sample that read `current` earlier
	// now reads the pass as changed, never as running.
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
