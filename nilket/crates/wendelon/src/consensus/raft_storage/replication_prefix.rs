//! DC-399 (ADR 0190): what one replication read hands to OpenRaft.
//!
//! OpenRaft asks for a range of up to 300 entries and sends what it is given as one request. A
//! request larger than the receiver's section cap is never accepted, and the receiver's append
//! takes longer the more entries it has. So a read gives the longest run from its start that
//! keeps to both bounds below. OpenRaft acknowledges only the last entry it was given and asks
//! for the rest of its range under the same request.
//!
//! The bounds keep a request small. They do not keep its append under the sender's call
//! time-out: measured beside a flushing writer, 32 entries and a single one both exceed it at
//! times. The count is decided again once an append is one write.
use crate::consensus::WendelonTypeConfig;
use openraft::Entry;

/// Entries in one read.
pub(super) const MAX_ENTRIES: usize = 32;
/// Encoded bytes of one read's entries, with [`ENVELOPE_BYTES`] counted once.
pub(super) const MAX_BYTES: usize = 256 * 1024;
/// For the route, the vote, the two optional log ids and the vector's length.
pub(super) const ENVELOPE_BYTES: usize = 128;

/// The longest consecutive run from `start` within the bounds, cloned. `entries` are those of
/// the asked range in order, under the map's guard; only the chosen ones are cloned and nothing
/// waits. The first entry is always given, alone if it exceeds the byte bound by itself: it is
/// never skipped or split, and an empty answer is never a signal. A missing start, a gap inside
/// the run and an entry whose size cannot be told are errors: the caller has already dealt with
/// a stream that is obsolete or whose start is purged.
pub(super) fn select<'a>(
	start: u64,
	entries: impl Iterator<Item = (&'a u64, &'a Entry<WendelonTypeConfig>)>,
	clone: impl Fn(&Entry<WendelonTypeConfig>) -> Entry<WendelonTypeConfig>,
) -> Result<Vec<Entry<WendelonTypeConfig>>, String> {
	let mut chosen = Vec::new();
	let mut bytes = ENVELOPE_BYTES;
	let mut next = start;
	for (&index, entry) in entries {
		// A run that is already full looks no further, so nothing beyond it is judged.
		if chosen.len() == MAX_ENTRIES {
			break;
		}
		if index != next {
			return Err(format!(
				"a replication read from {start} found {index} where {next} should be"
			));
		}
		let size = postcard::experimental::serialized_size(entry)
			.map_err(|e| format!("the size of log entry {index} cannot be told: {e}"))?;
		let with = bytes
			.checked_add(size)
			.ok_or_else(|| format!("the size of log entry {index} overflows"))?;
		if !chosen.is_empty() && with > MAX_BYTES {
			break;
		}
		chosen.push(clone(entry));
		bytes = with;
		next = index + 1;
	}
	if chosen.is_empty() {
		return Err(format!(
			"a replication read from {start} found no entry there"
		));
	}
	Ok(chosen)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::consensus::WendelonRequest;
	use openraft::{CommittedLeaderId, EntryPayload, LogId};
	use std::collections::BTreeMap;

	type Log = BTreeMap<u64, Entry<WendelonTypeConfig>>;

	fn entry(index: u64, payload_bytes: usize) -> Entry<WendelonTypeConfig> {
		Entry {
			log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
			payload: EntryPayload::Normal(WendelonRequest::SchemaUpdate(vec![7; payload_bytes])),
		}
	}

	fn log(sizes: impl IntoIterator<Item = (u64, usize)>) -> Log {
		sizes
			.into_iter()
			.map(|(index, bytes)| (index, entry(index, bytes)))
			.collect()
	}

	fn read(log: &Log, start: u64, end: u64) -> Result<Vec<u64>, String> {
		select(start, log.range(start..end), Clone::clone)
			.map(|chosen| chosen.iter().map(|e| e.log_id.index).collect())
	}

	fn size(entry: &Entry<WendelonTypeConfig>) -> usize {
		postcard::experimental::serialized_size(entry).unwrap()
	}

	#[test]
	fn small_entries_are_bound_by_their_number() {
		let log = log((10..=60).map(|i| (i, 100)));
		for (end, last) in [(11, 10), (41, 40), (42, 41), (43, 41), (61, 41)] {
			assert_eq!(
				read(&log, 10, end).unwrap(),
				(10..=last).collect::<Vec<_>>()
			);
		}
		assert_eq!(read(&log, 42, 61).unwrap(), (42..=60).collect::<Vec<_>>());
	}

	#[test]
	fn large_entries_are_bound_by_their_bytes() {
		let each = size(&entry(1, 60_000));
		let fit = (MAX_BYTES - ENVELOPE_BYTES) / each;
		assert!(
			(2..MAX_ENTRIES).contains(&fit),
			"premise: bytes bind first: {fit}"
		);
		let log = log((1..=20).map(|i| (i, 60_000)));
		assert_eq!(
			read(&log, 1, 21).unwrap(),
			(1..=fit as u64).collect::<Vec<_>>()
		);
	}

	#[test]
	fn the_bound_is_exact_at_the_last_byte() {
		// Two entries whose sizes and the allowance are exactly the bound, then one byte more.
		let small = size(&entry(1, 1_000));
		let room = MAX_BYTES - ENVELOPE_BYTES - small;
		let mut payload = room - 16;
		while size(&entry(2, payload)) < room {
			payload += 1;
		}
		assert_eq!(
			size(&entry(2, payload)),
			room,
			"premise: an entry of exactly the room"
		);
		let exact = log([(1, 1_000), (2, payload), (3, 10)]);
		assert_eq!(read(&exact, 1, 4).unwrap(), vec![1, 2]);
		let over = log([(1, 1_000), (2, payload + 1), (3, 10)]);
		assert_eq!(read(&over, 1, 4).unwrap(), vec![1]);
	}

	#[test]
	fn an_entry_over_the_bound_goes_alone_and_is_never_skipped() {
		let first = log([(5, MAX_BYTES), (6, 10)]);
		assert_eq!(read(&first, 5, 7).unwrap(), vec![5]);
		assert_eq!(read(&first, 6, 7).unwrap(), vec![6]);
		let second = log([(5, 10), (6, MAX_BYTES), (7, 10)]);
		assert_eq!(read(&second, 5, 8).unwrap(), vec![5]);
		assert_eq!(read(&second, 6, 8).unwrap(), vec![6]);
	}

	#[test]
	fn successive_reads_give_the_range_once_and_in_order() {
		let log = log((1..=300).map(|i| (i, if i % 7 == 0 { 50_000 } else { 200 })));
		let mut got = Vec::new();
		let mut start = 1;
		while start < 301 {
			let part = read(&log, start, 301).unwrap();
			assert!(part.len() <= MAX_ENTRIES);
			start = part.last().unwrap() + 1;
			got.extend(part);
		}
		assert_eq!(got, (1..=300).collect::<Vec<_>>());
	}

	#[test]
	fn a_short_tail_gives_what_is_there() {
		let log = log((1..=5).map(|i| (i, 10)));
		assert_eq!(read(&log, 3, 100).unwrap(), vec![3, 4, 5]);
	}

	#[test]
	fn a_missing_start_and_a_gap_are_errors() {
		let log = log([(1, 10), (2, 10), (4, 10)]);
		assert!(read(&log, 3, 5).is_err(), "the start is missing");
		assert!(read(&log, 6, 9).is_err(), "nothing is there");
		assert!(read(&log, 1, 5).is_err(), "a gap inside the run");
		assert_eq!(read(&log, 1, 3).unwrap(), vec![1, 2]);
		// A gap after a full run is not this read's to judge.
		let mut full = self::log((1..=32).map(|i| (i, 10)));
		full.insert(34, entry(34, 10));
		assert_eq!(read(&full, 1, 40).unwrap(), (1..=32).collect::<Vec<_>>());
		assert!(read(&full, 33, 40).is_err(), "the next read finds it");
	}
}
