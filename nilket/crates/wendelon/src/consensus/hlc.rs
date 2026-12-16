use crate::consensus::monitor::PhysicalClock;
use crate::schema::{HybridTimestamp, NodeId};
use std::sync::{Arc, Mutex};

/// Shared Hybrid Logical Clock driver.
///
/// The driver is the single monotonic timestamp authority for one
/// node. Callers either mint a fresh local timestamp or merge a
/// remote/client timestamp into the local timeline; both paths keep
/// the returned HLC strictly monotonic even if the wall clock steps
/// backward.
pub struct HybridLogicalClockDriver {
	local_node: NodeId,
	clock: Arc<dyn PhysicalClock>,
	last: Mutex<HybridTimestamp>,
}

impl HybridLogicalClockDriver {
	pub fn new(local_node: NodeId, clock: Arc<dyn PhysicalClock>) -> Self {
		Self {
			local_node,
			clock,
			last: Mutex::new(HybridTimestamp {
				physical_ms: 0,
				logical: 0,
				node_id: local_node.id,
			}),
		}
	}

	pub fn local_node(&self) -> NodeId {
		self.local_node
	}

	pub fn current(&self) -> HybridTimestamp {
		*self.last.lock().expect("hlc mutex poisoned")
	}

	pub fn now(&self) -> HybridTimestamp {
		self.merge(HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		})
	}

	/// Test-only: forget every timestamp issued so far, as a node whose clock
	/// is behind a version another clock wrote.
	#[cfg(test)]
	pub(crate) fn rewind_for_test(&self) {
		*self.last.lock().expect("hlc mutex poisoned") = HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		};
	}

	pub fn merge(&self, remote: HybridTimestamp) -> HybridTimestamp {
		let now_hlc = HybridTimestamp {
			physical_ms: self.clock.now_ms(),
			logical: 0,
			node_id: self.local_node.id,
		};
		let mut guard = self.last.lock().expect("hlc mutex poisoned");
		let base = (*guard).max(now_hlc).max(remote);
		let next = if base.logical == u32::MAX {
			HybridTimestamp {
				physical_ms: base.physical_ms.saturating_add(1),
				logical: 0,
				node_id: self.local_node.id,
			}
		} else {
			HybridTimestamp {
				physical_ms: base.physical_ms,
				logical: base.logical + 1,
				node_id: self.local_node.id,
			}
		};
		*guard = next;
		next
	}

	/// Wendelon ADR 0157 D3: one merge, with the greater of `remote` and `bound`. `None` when the
	/// result is not strictly above `bound`, compared as the full HLC: the clock has no later HLC
	/// to give.
	pub fn merge_above(
		&self,
		remote: HybridTimestamp,
		bound: HybridTimestamp,
	) -> Option<HybridTimestamp> {
		let stamped = self.merge(remote.max(bound));
		(stamped > bound).then_some(stamped)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::consensus::monitor::FakeClock;

	fn nid(id: u32) -> NodeId {
		NodeId { id, _reserved: 0 }
	}

	#[test]
	fn now_is_monotonic_when_wall_clock_stalls() {
		let clock = Arc::new(FakeClock::new(1_000));
		let hlc = HybridLogicalClockDriver::new(nid(7), clock.clone());
		let first = hlc.now();
		let second = hlc.now();
		assert!(second > first);
		assert_eq!(second.physical_ms, first.physical_ms);
		assert_eq!(second.logical, first.logical + 1);
	}

	#[test]
	fn merge_remote_future_advances_physical_component() {
		let clock = Arc::new(FakeClock::new(1_000));
		let hlc = HybridLogicalClockDriver::new(nid(7), clock.clone());
		let merged = hlc.merge(HybridTimestamp {
			physical_ms: 5_000,
			logical: 4,
			node_id: 99,
		});
		assert_eq!(merged.physical_ms, 5_000);
		assert_eq!(merged.logical, 5);
		assert_eq!(merged.node_id, 7);
	}

	/// Wendelon ADR 0157 D3: a stamp is strictly above its bound, compared as the full HLC,
	/// whichever of the clock, the remote HLC and the bound is greatest; a clock with no later
	/// HLC to give says so.
	#[test]
	fn a_merge_above_a_bound_is_above_it_or_refused() {
		let at = |physical_ms, logical, node_id| HybridTimestamp {
			physical_ms,
			logical,
			node_id,
		};
		let behind = || HybridLogicalClockDriver::new(nid(7), Arc::new(FakeClock::new(1_000)));
		// The clock's own time passes the bound.
		let stamped = behind().merge_above(at(10, 0, 0), at(900, 5, 9)).unwrap();
		assert_eq!(stamped, at(1_000, 1, 7));
		// The bound passes the clock and the remote HLC, by a logical counter or a node alone.
		let bound = at(5_000, 4, 9);
		assert_eq!(
			behind().merge_above(at(5_000, 3, 99), bound),
			Some(at(5_000, 5, 7))
		);
		// The remote HLC passes the bound.
		assert_eq!(
			behind().merge_above(at(6_000, 0, 0), bound),
			Some(at(6_000, 1, 7))
		);
		// The logical counter's end rolls the physical time.
		assert_eq!(
			behind().merge_above(at(0, 0, 0), at(5_000, u32::MAX, 9)),
			Some(at(5_001, 0, 7))
		);
		// The end of both has nothing above it.
		let last = at(u64::MAX, u32::MAX, u32::MAX);
		assert_eq!(behind().merge_above(at(0, 0, 0), last), None);
	}

	#[test]
	fn logical_overflow_rolls_physical_component() {
		let clock = Arc::new(FakeClock::new(42));
		let hlc = HybridLogicalClockDriver::new(nid(7), clock.clone());
		{
			let mut guard = hlc.last.lock().unwrap();
			*guard = HybridTimestamp {
				physical_ms: 42,
				logical: u32::MAX,
				node_id: 7,
			};
		}
		let next = hlc.now();
		assert_eq!(next.physical_ms, 43);
		assert_eq!(next.logical, 0);
		assert_eq!(next.node_id, 7);
	}
}
