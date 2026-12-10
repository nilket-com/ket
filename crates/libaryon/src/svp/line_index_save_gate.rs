//! Test-only gate on line-index sidecar saves (ADR 0014). A test parks the first save of one
//! exact sidecar path, observes what the engine does meanwhile, then releases it. Saves of every
//! other path pass straight through, so tests running in parallel do not interfere.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

#[derive(Default)]
struct GateState {
	entered: bool,
	released: bool,
	saves_completed: usize,
}

#[derive(Default)]
struct Gate {
	state: Mutex<GateState>,
	changed: Condvar,
}

static GATES: Mutex<Vec<(PathBuf, Arc<Gate>)>> = Mutex::new(Vec::new());

fn gate_for(sidecar: &Path) -> Option<Arc<Gate>> {
	GATES
		.lock()
		.unwrap_or_else(PoisonError::into_inner)
		.iter()
		.find(|(path, _)| path == sidecar)
		.map(|(_, gate)| gate.clone())
}

/// A registered gate. Dropping it releases a parked save and unregisters the path.
pub(crate) struct SaveGate {
	sidecar: PathBuf,
	gate: Arc<Gate>,
}

/// Parks the first save of `sidecar` until the returned gate is released or dropped.
pub(crate) fn park(sidecar: PathBuf) -> SaveGate {
	let gate = Arc::new(Gate::default());
	let mut gates = GATES.lock().unwrap_or_else(PoisonError::into_inner);
	assert!(
		gates.iter().all(|(path, _)| *path != sidecar),
		"one gate per sidecar path"
	);
	gates.push((sidecar.clone(), gate.clone()));
	SaveGate { sidecar, gate }
}

impl SaveGate {
	fn wait_until(&self, timeout: Duration, done: impl Fn(&GateState) -> bool) -> bool {
		let deadline = Instant::now() + timeout;
		let mut state = self
			.gate
			.state
			.lock()
			.unwrap_or_else(PoisonError::into_inner);
		while !done(&state) {
			let Some(left) = deadline.checked_duration_since(Instant::now()) else {
				return false;
			};
			state = self
				.gate
				.changed
				.wait_timeout(state, left)
				.unwrap_or_else(PoisonError::into_inner)
				.0;
		}
		true
	}

	/// Whether the first save entered the gate within `timeout`.
	pub(crate) fn wait_entered(&self, timeout: Duration) -> bool {
		self.wait_until(timeout, |state| state.entered)
	}

	/// Whether a save of this path completed within `timeout`.
	pub(crate) fn wait_saved(&self, timeout: Duration) -> bool {
		self.wait_until(timeout, |state| state.saves_completed > 0)
	}

	pub(crate) fn saves_completed(&self) -> usize {
		self.gate
			.state
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.saves_completed
	}

	pub(crate) fn release(&self) {
		self.gate
			.state
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.released = true;
		self.gate.changed.notify_all();
	}
}

impl Drop for SaveGate {
	fn drop(&mut self) {
		self.release();
		GATES
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.retain(|(path, _)| *path != self.sidecar);
	}
}

/// Called before a sidecar save. Parks the first save of a gated path until its release.
pub(crate) fn before_save(sidecar: &Path) {
	let Some(gate) = gate_for(sidecar) else {
		return;
	};
	let mut state = gate.state.lock().unwrap_or_else(PoisonError::into_inner);
	if state.entered {
		return;
	}
	state.entered = true;
	gate.changed.notify_all();
	while !state.released {
		state = gate
			.changed
			.wait(state)
			.unwrap_or_else(PoisonError::into_inner);
	}
}

/// Called after a sidecar save finished, whatever its result.
pub(crate) fn after_save(sidecar: &Path) {
	let Some(gate) = gate_for(sidecar) else {
		return;
	};
	gate.state
		.lock()
		.unwrap_or_else(PoisonError::into_inner)
		.saves_completed += 1;
	gate.changed.notify_all();
}
