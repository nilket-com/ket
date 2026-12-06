//! Test-only observation of a deadline answer, separate from answered stalls.

use super::{AttemptTrace, CAPACITY};
use crate::schema::ClientWriteId;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DeadlineRecord {
	pub(crate) seq: u64,
	pub(crate) identity: ClientWriteId,
	pub(crate) attempts_remaining: u8,
	pub(crate) budget_ms: u64,
	pub(crate) entered: Instant,
	pub(crate) answered: Instant,
	pub(crate) claimed: bool,
	pub(crate) children_started: Option<(Instant, u16)>,
	pub(crate) children_done: Option<Instant>,
	pub(crate) completed_after_answer: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct DeadlineTrace {
	ring: Mutex<Ring>,
}

#[derive(Default)]
struct Ring {
	recorded: u64,
	slots: [Option<DeadlineRecord>; CAPACITY],
}

impl DeadlineTrace {
	fn push(&self, mut record: DeadlineRecord) -> u64 {
		let mut ring = self.ring.lock().unwrap_or_else(|error| error.into_inner());
		ring.recorded += 1;
		record.seq = ring.recorded;
		ring.slots[(record.seq - 1) as usize % CAPACITY] = Some(record);
		record.seq
	}

	fn complete(&self, seq: u64, completed: Instant) {
		let mut ring = self.ring.lock().unwrap_or_else(|error| error.into_inner());
		if let Some(record) = &mut ring.slots[(seq - 1) as usize % CAPACITY]
			&& record.seq == seq
		{
			record.completed_after_answer = Some(completed);
		}
	}

	pub(crate) fn snapshot(&self) -> (u64, Vec<DeadlineRecord>) {
		let ring = self.ring.lock().unwrap_or_else(|error| error.into_inner());
		let mut records: Vec<_> = ring.slots.iter().flatten().copied().collect();
		records.sort_unstable_by_key(|record| record.seq);
		(ring.recorded, records)
	}
}

impl AttemptTrace<'_> {
	pub(crate) fn observe_deadline(&self, claimed: bool) -> Option<u64> {
		let (trace, entered) = self.trace?;
		Some(trace.deadlines.push(DeadlineRecord {
			seq: 0,
			identity: self.meta.parent_write_id,
			attempts_remaining: self.meta.attempts_remaining(),
			budget_ms: self.meta.deadline_remaining_millis,
			entered,
			answered: Instant::now(),
			claimed,
			children_started: self.children.get().copied(),
			children_done: self.children_done.get().copied(),
			completed_after_answer: None,
		}))
	}

	pub(crate) fn finish_after_deadline(&self, seq: u64) {
		if let Some((trace, _)) = self.trace {
			trace.deadlines.complete(seq, Instant::now());
		}
	}
}
