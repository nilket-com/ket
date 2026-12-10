//! One round of clock observations from distinct voting slots. Requests and replies
//! share a fresh authenticated stream. Event timestamps and probe traffic are never
//! inputs to eviction. All child tasks belong to the monitor's current JoinSet.
use super::{DRIFT_MIN_SAMPLES, NodeTracker, PhysicalClock};
use crate::consensus::{
	WendelonRaft,
	raft_network::{WendelonRaftNetwork, WendelonRaftNetworkFactory},
};
use openraft::network::RaftNetworkFactory;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

const MAX_PEERS_PER_ROUND: usize = 8;
const MAX_AGE: Duration = Duration::from_secs(1);
const PROBE_BUDGET: Duration = Duration::from_millis(750);
// Wall readings have millisecond precision. Reject brackets spanning an apparent
// step, with two milliseconds for quantization and ordinary short-term slew.
const STEP_TOLERANCE_MS: u64 = 2;

#[derive(Clone, Copy)]
pub struct Reading {
	wall: u64,
	tick: Instant,
	precise: bool,
}

impl Reading {
	pub(super) fn wall_ms(self) -> u64 {
		self.wall
	}
	#[cfg(test)]
	fn at(wall: u64) -> Self {
		Self {
			wall,
			tick: Instant::now(),
			precise: true,
		}
	}
	pub fn take(clock: &dyn PhysicalClock) -> Self {
		for attempt in 0..3 {
			let before = clock.monotonic_now();
			let wall = clock.now_ms();
			let tick = clock.monotonic_now();
			let precise = tick
				.checked_duration_since(before)
				.is_some_and(|d| d <= Duration::from_millis(1));
			let reading = Self {
				wall,
				tick,
				precise,
			};
			if reading.precise || attempt == 2 {
				return reading;
			}
		}
		unreachable!()
	}
	fn consistent_since(self, earlier: Self) -> bool {
		let Some(age) = self.tick.checked_duration_since(earlier.tick) else {
			return false;
		};
		let Some(delta) = self.wall.checked_sub(earlier.wall) else {
			return false;
		};
		self.precise
			&& earlier.precise
			&& age <= MAX_AGE
			&& delta.abs_diff(age.as_millis() as u64) <= STEP_TOLERANCE_MS
	}
}

#[derive(Clone, Copy)]
pub(crate) struct Observation {
	#[cfg(test)]
	pub(crate) started: Instant,
	end: Reading,
	low: i128,
	high: i128,
}
impl Observation {
	pub(super) fn current_at(&self, at: Reading) -> bool {
		at.consistent_since(self.end)
	}
	pub(crate) fn new(start: Reading, end: Reading, remote: u64) -> Option<Self> {
		end.consistent_since(start).then_some(Self {
			#[cfg(test)]
			started: start.tick,
			end,
			low: i128::from(remote) - i128::from(end.wall),
			high: i128::from(remote) - i128::from(start.wall),
		})
	}
}

/// Twice the nearest endpoint, retaining the half millisecond for an even count.
pub(super) fn median(samples: impl Iterator<Item = Observation>, at: Reading) -> Option<i128> {
	let (mut lows, mut highs): (Vec<_>, Vec<_>) = samples
		.filter(|s| at.consistent_since(s.end))
		.map(|s| (s.low, s.high))
		.unzip();
	if lows.len() < DRIFT_MIN_SAMPLES {
		return None;
	}
	// Include the judge's own zero offset only after two independent remote
	// clocks are present. One outlier cannot condemn the two agreeing voters.
	lows.push(0);
	highs.push(0);
	fn middle_sum(values: &mut [i128]) -> i128 {
		values.sort_unstable();
		values[(values.len() - 1) / 2] + values[values.len() / 2]
	}
	let low = middle_sum(&mut lows);
	let high = middle_sum(&mut highs);
	Some(if low > 0 {
		low
	} else if high < 0 {
		high
	} else {
		0
	})
}

struct PeerClient {
	network: WendelonRaftNetwork,
	slot: Option<crate::schema::NodeId>,
	retry_at: Instant,
	failures: u32,
}
impl Drop for PeerClient {
	fn drop(&mut self) {
		if let Some(slot) = self.slot {
			self.network.discard_interrupted_clock_call(slot);
		}
	}
}

impl PeerClient {
	fn failed(&mut self) {
		if let Some(slot) = self.slot {
			self.network.discard_clock_session(slot);
		}
		self.failures = self.failures.saturating_add(1);
		self.retry_at =
			Instant::now() + Duration::from_secs((1u64 << self.failures.min(6)).min(60));
	}
}

pub(crate) struct Sampler {
	clients: BTreeMap<u32, PeerClient>,
	membership: Option<Arc<openraft::StoredMembership<u32, openraft::BasicNode>>>,
	raft: WendelonRaft,
	factory: WendelonRaftNetworkFactory,
	next: usize,
}
impl Sampler {
	pub(crate) fn new(raft: WendelonRaft, factory: WendelonRaftNetworkFactory) -> Self {
		Self {
			raft,
			factory,
			next: 0,
			clients: BTreeMap::new(),
			membership: None,
		}
	}
	pub(super) async fn refresh(&mut self, tracker: &NodeTracker, clock: Arc<dyn PhysicalClock>) {
		let metrics = self.raft.metrics();
		let (local, membership) = {
			let m = metrics.borrow();
			(m.id, m.membership_config.clone())
		};
		if self.membership.as_ref() != Some(&membership) {
			tracker.observations.lock().unwrap().clear();
			self.clients.clear();
			self.membership = Some(membership.clone());
		}
		let peers: Vec<_> = membership
			.voter_ids()
			.filter(|id| *id != local)
			.filter_map(|id| membership.membership().get_node(&id).map(|node| (id, node)))
			.collect();
		if peers.is_empty() {
			tracker.observations.lock().unwrap().clear();
			return;
		}
		let take = peers.len().min(MAX_PEERS_PER_ROUND);
		let deadline = tokio::time::Instant::now() + PROBE_BUDGET;
		let mut tasks = JoinSet::new();
		for i in 0..take {
			let (id, node) = peers[(self.next + i) % peers.len()];
			if self
				.clients
				.get(&id)
				.is_some_and(|c| c.retry_at > Instant::now())
			{
				continue;
			}
			let mut client = match self.clients.remove(&id) {
				Some(client) => client,
				None => PeerClient {
					network: self.factory.new_client(id, node).await,
					slot: None,
					retry_at: Instant::now(),
					failures: 0,
				},
			};
			let clock = clock.clone();
			tasks.spawn(async move {
				let result = tokio::time::timeout_at(
					deadline,
					client
						.network
						.observe_clock(local, clock.as_ref(), &mut client.slot),
				)
				.await;
				let observation = match result {
					Ok(Ok((slot, sample))) => {
						client.failures = 0;
						sample.map(|s| (slot, s))
					}
					_ => {
						client.failed();
						None
					}
				};
				(id, client, observation)
			});
		}
		self.next = (self.next + take) % peers.len();
		let mut fresh = BTreeMap::new();
		while let Some(result) = tasks.join_next().await {
			if let Ok((id, client, observation)) = result {
				self.clients.insert(id, client);
				if let Some((slot, sample)) = observation
					&& slot != tracker.local_node().id
				{
					fresh.insert(slot, sample);
				}
			}
		}
		// A changed voter configuration invalidates the entire round. Each request
		// has its own deadline and the JoinSet cancels children on owner shutdown.
		if metrics.borrow().membership_config == membership {
			*tracker.observations.lock().unwrap() = fresh;
		} else {
			tracker.observations.lock().unwrap().clear();
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn the_nearest_bound_preserves_half_milliseconds_and_both_strict_edges() {
		let now = Reading::at(10_000);
		let probe = |delta: i64| {
			Observation::new(now, now, now.wall.checked_add_signed(delta).unwrap()).unwrap()
		};
		for (a, b, expected) in [
			(500, 500, 1000),
			(500, 501, 1001),
			(-500, -500, -1000),
			(-500, -501, -1001),
		] {
			assert_eq!(
				median(
					[probe(a), probe(b), probe(if a > 0 { 2000 } else { -2000 })].into_iter(),
					now
				),
				Some(expected)
			);
		}
	}

	#[test]
	fn a_single_outlier_cannot_abort_its_healthy_peers() {
		let at = Reading::at(10000);
		let probe = |stamp| Observation::new(at, at, stamp).unwrap();
		assert_eq!(
			median([probe(10000), probe(14000)].into_iter(), at),
			Some(0)
		);
		assert_eq!(
			median([probe(6000), probe(6000)].into_iter(), at),
			Some(-8000)
		);
		assert_eq!(median([probe(14000)].into_iter(), at), None);
	}

	#[test]
	fn delayed_stale_or_stepped_clock_observations_cannot_assert_drift() {
		let start = Reading::at(10_000);
		let end = Reading {
			wall: 10_700,
			tick: start.tick + Duration::from_millis(700),
			..start
		};
		let high_delay = Observation::new(start, end, 10_010).unwrap();
		assert_eq!(median([high_delay; 2].into_iter(), end), Some(0));
		assert!(
			Observation::new(
				start,
				Reading {
					wall: 11_000,
					..end
				},
				10_010
			)
			.is_none()
		);
		assert!(
			median(
				[high_delay; 2].into_iter(),
				Reading {
					wall: 11_000,
					..end
				}
			)
			.is_none()
		);
		assert!(
			median(
				[high_delay; 2].into_iter(),
				Reading {
					wall: 11_701,
					tick: end.tick + Duration::from_millis(1001),
					..end
				}
			)
			.is_none()
		);
	}
}
