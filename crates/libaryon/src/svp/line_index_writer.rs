//! Line-index persistence off the render loop (ADR 0014). The loop builds each index from
//! registry state and hands it over as owned, immutable data. One writer thread per engine
//! saves it. The queue is coalesced by sidecar path and bounded, so the loop never waits on I/O.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;

use crate::svp::line_index::SparseLineIndex;

/// The most distinct sidecar paths waiting at once. At the bound a new path is dropped; the
/// cache is best-effort, and a later inflation queues it again.
pub(crate) const PENDING_PATH_BOUND: usize = 64;

/// Creates the sidecar's directory and saves `index` atomically. The render loop never calls
/// this; the writer and the synchronous test path do.
pub(crate) fn persist_sidecar(sidecar: &Path, index: &SparseLineIndex) -> io::Result<()> {
	#[cfg(test)]
	crate::svp::line_index_save_gate::before_save(sidecar);
	let result = create_parent_and_save(sidecar, index);
	#[cfg(test)]
	crate::svp::line_index_save_gate::after_save(sidecar);
	result
}

fn create_parent_and_save(sidecar: &Path, index: &SparseLineIndex) -> io::Result<()> {
	if let Some(parent) = sidecar.parent() {
		std::fs::create_dir_all(parent)?;
	}
	index.save_atomic(sidecar)
}

#[derive(Default)]
struct Queue {
	pending: BTreeMap<PathBuf, SparseLineIndex>,
	stopping: bool,
}

#[derive(Default)]
struct Shared {
	queue: Mutex<Queue>,
	wake: Condvar,
}

impl Shared {
	fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
		self.queue.lock().unwrap_or_else(PoisonError::into_inner)
	}
}

struct Running {
	shared: Arc<Shared>,
	thread: JoinHandle<()>,
}

/// One engine's line-index writer. Its thread starts with the first handoff. Dropping the
/// writer stops it without waiting on a sync: queued work is discarded, an idle thread exits at
/// once, and a save in progress finishes first.
#[derive(Default)]
pub(crate) struct LineIndexWriter {
	running: Option<Running>,
}

impl LineIndexWriter {
	/// Hands one index to the writer. A newer index for a queued path replaces it. Returns
	/// false when the index was dropped: at the bound, or when the thread could not start.
	pub(crate) fn submit(&mut self, sidecar: PathBuf, index: SparseLineIndex) -> bool {
		let Some(running) = self.running() else {
			return false;
		};
		let mut queue = running.shared.lock();
		if !queue.pending.contains_key(&sidecar) && queue.pending.len() >= PENDING_PATH_BOUND {
			return false;
		}
		queue.pending.insert(sidecar, index);
		drop(queue);
		running.shared.wake.notify_one();
		true
	}

	fn running(&mut self) -> Option<&Running> {
		if self.running.is_none() {
			let shared = Arc::new(Shared::default());
			let worker = shared.clone();
			let thread = std::thread::Builder::new()
				.name("baryon-line-index".to_string())
				.spawn(move || write_until_stopped(&worker))
				.ok()?;
			self.running = Some(Running { shared, thread });
		}
		self.running.as_ref()
	}

	/// Stops the writer and returns its thread, which a test may join.
	fn stop(&mut self) -> Option<JoinHandle<()>> {
		let running = self.running.take()?;
		let mut queue = running.shared.lock();
		queue.stopping = true;
		queue.pending.clear();
		drop(queue);
		running.shared.wake.notify_all();
		Some(running.thread)
	}
}

impl Drop for LineIndexWriter {
	fn drop(&mut self) {
		// The thread is detached, not joined: shutdown never waits on a sync.
		drop(self.stop());
	}
}

fn write_until_stopped(shared: &Shared) {
	loop {
		let (sidecar, index) = {
			let mut queue = shared.lock();
			loop {
				if queue.stopping {
					return;
				}
				if let Some(entry) = queue.pending.pop_first() {
					break entry;
				}
				queue = shared
					.wake
					.wait(queue)
					.unwrap_or_else(PoisonError::into_inner);
			}
		};
		// Best-effort: a failed save leaves the old sidecar, or none, and a cold ingest.
		let _ = persist_sidecar(&sidecar, &index);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::svp::backing_store::BackingIdentity;
	use crate::svp::line_index_save_gate::{SaveGate, park};
	use std::time::{Duration, SystemTime, UNIX_EPOCH};

	fn scratch_dir(name: &str) -> PathBuf {
		let nonce = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.unwrap()
			.as_nanos();
		let dir = std::env::temp_dir().join(format!(
			"baryon-line-index-writer-{name}-{}-{nonce}",
			std::process::id()
		));
		std::fs::create_dir_all(&dir).unwrap();
		dir
	}

	fn index(newlines: u32) -> (BackingIdentity, SparseLineIndex) {
		let identity = BackingIdentity {
			length: 4,
			modified_nanos: u128::from(newlines),
			file_id: None,
		};
		(
			identity,
			SparseLineIndex::new(identity, 4, vec![newlines], vec![true]).unwrap(),
		)
	}

	fn pending(writer: &LineIndexWriter) -> BTreeMap<PathBuf, SparseLineIndex> {
		writer
			.running
			.as_ref()
			.unwrap()
			.shared
			.lock()
			.pending
			.clone()
	}

	/// Runs `shutdown` (a stop or a drop) on another thread, so a regression that waits on the
	/// parked save fails here instead of deadlocking the only thread that can release it. On
	/// timeout the gate is released first, then the test fails.
	fn shut_down_without_waiting<T: Send + 'static>(
		shutdown: impl FnOnce() -> T + Send + 'static,
		gate: &SaveGate,
		timeout: Duration,
	) -> T {
		let (sent, returned) = std::sync::mpsc::channel();
		std::thread::spawn(move || {
			let _ = sent.send(shutdown());
		});
		match returned.recv_timeout(timeout) {
			Ok(value) => value,
			Err(_) => {
				gate.release();
				panic!("shutting the writer down waited on its save");
			}
		}
	}

	/// Joins the writer's thread within `timeout`. A worker panic is a failure, not an exit.
	fn join_within(worker: JoinHandle<()>, timeout: Duration) -> Result<(), String> {
		let (sent, joined) = std::sync::mpsc::channel();
		std::thread::spawn(move || {
			let _ = sent.send(worker.join().is_ok());
		});
		match joined.recv_timeout(timeout) {
			Ok(true) => Ok(()),
			Ok(false) => Err("the writer's thread panicked".to_string()),
			Err(_) => Err("the writer's thread did not exit".to_string()),
		}
	}

	#[test]
	fn the_writer_saves_a_handed_off_index_that_loads_validated() {
		let dir = scratch_dir("save");
		let sidecar = dir.join("nested").join("a.idx");
		let gate = park(sidecar.clone());
		gate.release();
		let (identity, index) = index(1);
		let mut writer = LineIndexWriter::default();
		assert!(writer.submit(sidecar.clone(), index.clone()));
		assert!(gate.wait_saved(Duration::from_secs(10)));
		assert_eq!(
			SparseLineIndex::load_validated(&sidecar, identity).unwrap(),
			index
		);
		drop(gate);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn a_parked_writer_coalesces_by_path_and_drops_new_paths_at_the_bound() {
		let dir = scratch_dir("bound");
		let parked = dir.join("parked.idx");
		let gate = park(parked.clone());
		let mut writer = LineIndexWriter::default();
		assert!(writer.submit(parked.clone(), index(1).1));
		assert!(gate.wait_entered(Duration::from_secs(10)));

		// The parked save is out of the queue; fill the queue to its bound.
		for n in 0..PENDING_PATH_BOUND {
			assert!(writer.submit(dir.join(format!("{n}.idx")), index(1).1));
		}
		assert!(!writer.submit(dir.join("past-the-bound.idx"), index(1).1));
		assert_eq!(pending(&writer).len(), PENDING_PATH_BOUND);

		// A queued path takes a newer index in place, even at the bound.
		let (_, newer) = index(3);
		assert!(writer.submit(dir.join("0.idx"), newer.clone()));
		let queued = pending(&writer);
		assert_eq!(queued.len(), PENDING_PATH_BOUND);
		assert_eq!(queued.get(&dir.join("0.idx")), Some(&newer));
		assert!(!queued.contains_key(&dir.join("past-the-bound.idx")));

		let worker =
			shut_down_without_waiting(move || writer.stop(), &gate, Duration::from_secs(5))
				.expect("a started writer");
		gate.release();
		join_within(worker, Duration::from_secs(10)).unwrap();
		assert!(!dir.join("0.idx").exists(), "stopping discards queued work");
		drop(gate);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn an_idle_writer_exits_when_stopped() {
		let dir = scratch_dir("idle");
		let sidecar = dir.join("idle.idx");
		let gate = park(sidecar.clone());
		gate.release();
		let mut writer = LineIndexWriter::default();
		assert!(writer.submit(sidecar, index(1).1));
		assert!(gate.wait_saved(Duration::from_secs(10)));
		let worker =
			shut_down_without_waiting(move || writer.stop(), &gate, Duration::from_secs(5))
				.expect("a started writer");
		join_within(worker, Duration::from_secs(5)).unwrap();
		drop(gate);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn a_writer_parked_in_a_save_exits_after_its_release() {
		let dir = scratch_dir("in-flight");
		let sidecar = dir.join("in-flight.idx");
		let gate = park(sidecar.clone());
		let mut writer = LineIndexWriter::default();
		assert!(writer.submit(sidecar.clone(), index(1).1));
		assert!(gate.wait_entered(Duration::from_secs(10)));
		// Stopping returns while the save is still parked; it does not wait on it.
		let worker =
			shut_down_without_waiting(move || writer.stop(), &gate, Duration::from_secs(5))
				.expect("a started writer");
		assert!(!worker.is_finished());
		assert_eq!(gate.saves_completed(), 0);
		gate.release();
		join_within(worker, Duration::from_secs(10)).unwrap();
		assert_eq!(gate.saves_completed(), 1);
		drop(gate);
		let _ = std::fs::remove_dir_all(dir);
	}

	/// The production path: the session drops its writer. Dropping must not wait on the save.
	#[test]
	fn dropping_a_writer_parked_in_a_save_does_not_wait_on_it() {
		let dir = scratch_dir("drop-in-flight");
		let sidecar = dir.join("drop-in-flight.idx");
		let gate = park(sidecar.clone());
		let mut writer = LineIndexWriter::default();
		assert!(writer.submit(sidecar, index(1).1));
		assert!(gate.wait_entered(Duration::from_secs(10)));
		shut_down_without_waiting(move || drop(writer), &gate, Duration::from_secs(5));
		assert_eq!(gate.saves_completed(), 0);
		gate.release();
		assert!(gate.wait_saved(Duration::from_secs(10)));
		drop(gate);
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn dropping_a_writer_that_never_started_spawns_nothing() {
		let writer = LineIndexWriter::default();
		assert!(writer.running.is_none());
		drop(writer);
	}
}
