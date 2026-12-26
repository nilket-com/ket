//! Wendelon ADR 0149 (test only): a pause in a dense write's row work, and one store's
//! observation of one lease batch apply, numbered on one sequence.
//!
//! The pause is armed for one site, one store and one parent key, and is consumed by the
//! first row work that matches. It blocks the planning thread on a std primitive, because the
//! site may run inside a synchronous `read_state` closure. Dropping its handle releases it, so
//! an error, a timeout or a panic on the controlling side never leaves the thread blocked.
//!
//! Wendelon ADR 0178 (test only): what one control runs where the facts of that row work have
//! been read, while the read still holds the state's guard.

use crate::consensus::decisions::ParentKey;
use std::sync::{Arc, Condvar, Mutex};

/// The row-proportional step a pause is armed at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Site {
	/// A child's versions and manifest, in its admission plan.
	ChildAdmission,
	/// A claim's per-child row selection, versions and manifest.
	ClaimConstruction,
}

/// One numbered event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Event {
	/// The armed row work began and is held.
	Announced,
	/// The controller released the held row work.
	Released,
	/// The observed lease batch's apply reached the state write guard (its first entry's index).
	Attempt(u64),
	/// The observed lease batch's apply holds the state write guard.
	Acquired(u64),
	/// The observed lease entry's response was produced.
	Applied(u64),
	/// Another lease entry applied while the observation was armed; never credited.
	OtherLeaseApply(u64),
}

impl Event {
	/// The log index of the lease entry the event concerns; `None` for a pause event.
	pub(crate) fn lease_index(&self) -> Option<u64> {
		match self {
			Self::Announced | Self::Released => None,
			Self::Attempt(index)
			| Self::Acquired(index)
			| Self::Applied(index)
			| Self::OtherLeaseApply(index) => Some(*index),
		}
	}
}

/// The events of one control, in the order they happened.
#[derive(Debug, Default)]
pub(crate) struct Sequence {
	events: Mutex<Vec<(u64, Event)>>,
}

impl Sequence {
	pub(crate) fn new() -> Arc<Self> {
		Arc::default()
	}

	/// Numbers and records one event; its number.
	pub(crate) fn record(&self, event: Event) -> u64 {
		let mut events = self.events.lock().unwrap_or_else(|e| e.into_inner());
		let seq = events.len() as u64 + 1;
		events.push((seq, event));
		seq
	}

	pub(crate) fn events(&self) -> Vec<(u64, Event)> {
		self.events
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.clone()
	}

	/// The number of the first event `matches` accepts.
	pub(crate) fn first(&self, matches: impl Fn(&Event) -> bool) -> Option<u64> {
		self.events()
			.into_iter()
			.find(|(_, event)| matches(event))
			.map(|(seq, _)| seq)
	}
}

#[derive(Debug, Default)]
struct Held {
	announced: bool,
	released: bool,
}

#[derive(Debug)]
struct Pause {
	site: Site,
	node: u32,
	key: ParentKey,
	sequence: Arc<Sequence>,
	held: Mutex<Held>,
	changed: Condvar,
}

impl Pause {
	fn release(&self) {
		let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
		if !held.released {
			if held.announced {
				self.sequence.record(Event::Released);
			}
			held.released = true;
			self.changed.notify_all();
		}
	}
}

static ARMED: Mutex<Vec<Arc<Pause>>> = Mutex::new(Vec::new());

/// The controller's side of one armed pause. Dropping it releases and disarms the pause.
#[derive(Debug)]
pub(crate) struct PauseHandle(Arc<Pause>);

/// Arms one pause at `site` for store `node` and parent `key`.
pub(crate) fn arm(site: Site, node: u32, key: ParentKey, sequence: Arc<Sequence>) -> PauseHandle {
	let pause = Arc::new(Pause {
		site,
		node,
		key,
		sequence,
		held: Mutex::default(),
		changed: Condvar::new(),
	});
	ARMED
		.lock()
		.unwrap_or_else(|e| e.into_inner())
		.push(pause.clone());
	PauseHandle(pause)
}

impl PauseHandle {
	/// Whether the armed row work has begun and is held.
	pub(crate) fn announced(&self) -> bool {
		self.0
			.held
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.announced
	}

	/// Releases the held row work; recorded once, and only if it was held.
	pub(crate) fn release(&self) {
		self.0.release();
	}
}

impl Drop for PauseHandle {
	fn drop(&mut self) {
		ARMED
			.lock()
			.unwrap_or_else(|e| e.into_inner())
			.retain(|armed| !Arc::ptr_eq(armed, &self.0));
		self.0.release();
	}
}

/// Called where the row work at `site` begins. Blocks while a matching armed pause holds.
pub(crate) fn reached(site: Site, node: u32, key: ParentKey) {
	let pause = {
		let mut armed = ARMED.lock().unwrap_or_else(|e| e.into_inner());
		let Some(at) = armed
			.iter()
			.position(|pause| pause.site == site && pause.node == node && pause.key == key)
		else {
			return;
		};
		armed.remove(at)
	};
	let mut held = pause.held.lock().unwrap_or_else(|e| e.into_inner());
	if held.released {
		return;
	}
	pause.sequence.record(Event::Announced);
	held.announced = true;
	pause.changed.notify_all();
	while !held.released {
		held = pause.changed.wait(held).unwrap_or_else(|e| e.into_inner());
	}
}

/// What a control runs at the end of one facts read.
pub(crate) type AtFacts = Box<dyn FnOnce() + Send>;

static AT_FACTS: Mutex<Vec<(Site, u32, ParentKey, AtFacts)>> = Mutex::new(Vec::new());

/// Arms `run` for the next read of the facts of the row work at `site`, for store `node` and
/// parent `key`. It runs once, in that read, under the state's read guard.
pub(crate) fn at_facts(site: Site, node: u32, key: ParentKey, run: AtFacts) {
	AT_FACTS
		.lock()
		.unwrap_or_else(|e| e.into_inner())
		.push((site, node, key, run));
}

/// Called where the facts of the row work at `site` have been read, under the state guard.
pub(crate) fn facts_read(site: Site, node: u32, key: ParentKey) {
	let run = {
		let mut armed = AT_FACTS.lock().unwrap_or_else(|e| e.into_inner());
		armed
			.iter()
			.position(|(at, store, parent, _)| *at == site && *store == node && *parent == key)
			.map(|at| armed.remove(at).3)
	};
	if let Some(run) = run {
		run();
	}
}

#[path = "row_work_pause/tests.rs"]
mod tests;
