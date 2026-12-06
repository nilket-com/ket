//! Timing and progress of the fixture's second, ordinary survivor-proof build.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Published {
	pub(crate) at: Instant,
	pub(crate) equal: bool,
	pub(crate) after_last_proof: Duration,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Snapshot {
	pub(crate) invocation: u64,
	pub(crate) began: Instant,
	pub(crate) proved: u64,
	pub(crate) last_progress: Instant,
	pub(crate) max_gap: Duration,
	pub(crate) first_after: Option<Duration>,
	pub(crate) published: Option<Published>,
}

impl Snapshot {
	pub(crate) fn duration(self, now: Instant) -> Duration {
		self.published.map_or(now, |result| result.at) - self.began
	}
}

#[derive(Default)]
pub(crate) struct ReferenceProgress {
	state: Mutex<Option<Snapshot>>,
	controls: Mutex<Controls>,
}

#[derive(Default)]
struct Controls {
	delay: Duration,
	park: Option<Park>,
}

struct Park {
	after: u64,
	entered: Arc<Notify>,
	release: Arc<Notify>,
}

/// The fixture's release handle for an armed comparison hold.
pub(crate) struct HeldReference {
	entered: Arc<Notify>,
	release: Arc<Notify>,
}

impl HeldReference {
	pub(crate) async fn reached(&self) {
		self.entered.notified().await;
	}
}

impl Drop for HeldReference {
	fn drop(&mut self) {
		self.release.notify_one();
	}
}

impl ReferenceProgress {
	pub(crate) fn next_invocation(&self) -> u64 {
		self.snapshot()
			.map_or(1, |previous| previous.invocation + 1)
	}

	pub(crate) fn begin(&self) {
		let mut state = self.state.lock().unwrap();
		assert!(state.is_none_or(|previous| previous.published.is_some()));
		let invocation = state.map_or(1, |previous| previous.invocation + 1);
		let began = Instant::now();
		*state = Some(Snapshot {
			invocation,
			began,
			proved: 0,
			last_progress: began,
			max_gap: Duration::ZERO,
			first_after: None,
			published: None,
		});
	}

	pub(crate) fn snapshot(&self) -> Option<Snapshot> {
		*self.state.lock().unwrap()
	}

	pub(super) fn publish(&self, equal: bool) {
		let mut state = self.state.lock().unwrap();
		let state = state.as_mut().expect("reference build began");
		assert!(state.published.is_none());
		let at = Instant::now();
		let after_last_proof = at - state.last_progress;
		state.max_gap = state.max_gap.max(after_last_proof);
		state.published = Some(Published {
			at,
			equal,
			after_last_proof,
		});
	}

	pub(crate) fn delay_proofs_for_test(&self, delay: Duration) {
		self.controls.lock().unwrap().delay = delay;
	}

	pub(crate) fn park_after_for_test(&self, proved: u64) -> HeldReference {
		let entered = Arc::new(Notify::new());
		let release = Arc::new(Notify::new());
		let mut controls = self.controls.lock().unwrap();
		assert!(controls.park.is_none());
		controls.park = Some(Park {
			after: proved,
			entered: entered.clone(),
			release: release.clone(),
		});
		HeldReference { entered, release }
	}

	async fn controls_at(&self, proved: u64) {
		let (delay, park) = {
			let mut controls = self.controls.lock().unwrap();
			let park = controls.park.take_if(|park| park.after == proved);
			(controls.delay, park)
		};
		if let Some(park) = park {
			park.entered.notify_one();
			park.release.notified().await;
		}
		if proved != 0 && !delay.is_zero() {
			tokio::time::sleep(delay).await;
		}
	}

	pub(super) async fn before_first(&self) {
		self.controls_at(0).await;
	}

	/// Only called from the ordinary leg, after a survivor is successfully proved.
	pub(super) async fn after_proof(&self) {
		let proved = {
			let mut state = self.state.lock().unwrap();
			let Some(state) = state.as_mut().filter(|state| state.published.is_none()) else {
				return;
			};
			let at = Instant::now();
			let gap = at - state.last_progress;
			state.first_after.get_or_insert(gap);
			state.max_gap = state.max_gap.max(gap);
			state.last_progress = at;
			state.proved += 1;
			state.proved
		};
		self.controls_at(proved).await;
	}
}
