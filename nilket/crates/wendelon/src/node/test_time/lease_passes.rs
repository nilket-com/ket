//! DC-297. An armed lease owner records only its own awaited refresh. A direct test
//! call, a different node, or an overlapping transport task cannot write its record.
use super::PassWake;
use crate::consensus::StoreIncarnation;
use crate::schema::{LeaseDescriptor, LeaseStatus};
use std::cell::RefCell;
use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Target {
	pub(crate) range: u64,
	pub(crate) holder: u32,
	pub(crate) generation: Option<u64>,
	pub(crate) incarnation: Option<StoreIncarnation>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
	Unanswered,
	Error(String),
	Refused(LeaseStatus),
	Answered {
		granted: BTreeSet<u64>,
		denied: BTreeSet<u64>,
	},
}

#[derive(Debug)]
pub(crate) struct Chunk {
	pub(crate) leader: u32,
	pub(crate) targets: Vec<Target>,
	pub(crate) outcome: Outcome,
}

#[derive(Debug, Default)]
pub(crate) struct Pass {
	pub(crate) leader: Option<u32>,
	pub(crate) targets: Option<usize>,
	pub(crate) stop: &'static str,
	pub(crate) chunks: Vec<Chunk>,
}

tokio::task_local! { static ACTIVE: RefCell<Pass>; }

pub(crate) fn note(f: impl FnOnce(&mut Pass)) {
	let _ = ACTIVE.try_with(|pass| f(&mut pass.borrow_mut()));
}

pub(crate) fn start_chunk(holder: u32, leader: u32, chunk: &[(u64, u64, Option<u64>)]) {
	note(|pass| {
		pass.chunks.push(Chunk {
			leader,
			targets: chunk
				.iter()
				.map(|&(range, _, generation)| Target {
					range,
					generation,
					holder,
					incarnation: None,
				})
				.collect(),
			outcome: Outcome::Unanswered,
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

#[derive(Default, Clone, Debug)]
pub(crate) struct History {
	pub(crate) records: VecDeque<Arc<Finished>>,
	pub(crate) evicted: u64,
}

impl PassWake {
	pub(crate) fn watch_leases(&self) -> &Mutex<History> {
		self.lease_passes.get_or_init(Mutex::default)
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
	let pass = ACTIVE
		.scope(RefCell::new(Pass::default()), async {
			refresh.await;
			ACTIVE.with(|v| v.take())
		})
		.await;
	let prior = wake.completed.load(Ordering::Acquire);
	let mut history = history.lock().unwrap();
	let seq = history.records.back().map_or(1, |r| r.seq + 1);
	if history.records.len() == 2048 {
		history.records.pop_front();
		history.evicted += 1;
	}
	history.records.push_back(Arc::new(Finished {
		seq,
		prior,
		begun,
		start,
		end: Instant::now(),
		pass,
	}));
}
