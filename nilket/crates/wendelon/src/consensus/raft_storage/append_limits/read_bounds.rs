//! ADR 0190, owed for the bounded replication read: the purged start; the allowance against the
//! requests the real encoders make, routed and unrouted; the numbers themselves; mixed payloads.
use super::*;
use crate::consensus::obsolete_read::ObsoleteAnswer;
use crate::consensus::raft_storage::replication_prefix::{
	ENVELOPE_BYTES, MAX_BYTES, MAX_ENTRIES, select,
};
use crate::network::wire;
use openraft::{CommittedLeaderId, LogId};
use std::collections::BTreeMap;

/// The stream of every read here: node 2 leads under (4, 2).
const STREAM: (u64, u32) = (4, 2);

fn stream_vote() -> Vote<u32> {
	Vote::new_committed(STREAM.0, STREAM.1)
}

/// A store with entries 0..=64, purged through 20. With `leads`, node 2's committed vote is saved
/// before, so that a reader is a replication stream of that leadership.
async fn purged_through_20(name: &str, leads: bool) -> (TestDir, WendelonLogStore) {
	let dir = TestDir::new(name);
	let mut log = WendelonLogStore::open_in_mode_for_test(&dir, 128 * 1024 * 1024, MODE)
		.await
		.unwrap();
	let history = history::build(64, false);
	assert_eq!(history.entries.len(), 65);
	log.blocking_append(history.entries.clone()).await.unwrap();
	if leads {
		log.save_vote(&stream_vote()).await.unwrap();
	}
	log.purge(history.entries[20].log_id).await.unwrap();
	(dir, log)
}

/// What a read gave, if it is the one notice in place of entries: the index it carries and the
/// answer it has for a frame of its own stream.
fn notice(got: &[Entry<Config>]) -> Option<(LogId<u32>, Option<ObsoleteAnswer>)> {
	match got {
		[
			Entry {
				log_id,
				payload: EntryPayload::Normal(WendelonRequest::ObsoleteRead(read)),
			},
		] => Some((*log_id, read.answers(&stream_vote()))),
		_ => None,
	}
}

#[tokio::test]
async fn a_read_from_a_purged_start_gets_one_notice_and_no_entry() {
	let (_dir, mut log) = purged_through_20("adr0190-purged-start", true).await;
	let mut reader = log.get_log_reader().await;
	let created = CommittedLeaderId::new(STREAM.0, STREAM.1);
	// At and below the boundary.
	for start in [1, 19, 20] {
		let got = reader.limited_get_log_entries(start, 65).await.unwrap();
		assert_eq!(
			notice(&got),
			Some((LogId::new(created, start), Some(ObsoleteAnswer::Purged))),
			"from {start}: {got:?}"
		);
	}
	// The first entry above it is read as any other.
	let got = reader.limited_get_log_entries(21, 65).await.unwrap();
	assert_eq!(
		got.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
		(21..21 + MAX_ENTRIES as u64).collect::<Vec<_>>()
	);
	assert!(notice(&got).is_none());
	// An empty range asks for nothing, purged or not.
	assert!(
		reader
			.limited_get_log_entries(20, 20)
			.await
			.unwrap()
			.is_empty()
	);
}

#[tokio::test]
async fn a_later_leader_is_told_before_the_purge_is() {
	let (_dir, mut log) = purged_through_20("adr0190-purged-later-leader", true).await;
	let mut reader = log.get_log_reader().await;
	let later = Vote::new_committed(5, 1);
	log.save_vote(&later).await.unwrap();
	let got = reader.limited_get_log_entries(20, 65).await.unwrap();
	assert_eq!(
		notice(&got).and_then(|(_, answer)| answer),
		Some(ObsoleteAnswer::HigherVote(later)),
		"{got:?}"
	);
}

#[tokio::test]
async fn a_reader_that_is_no_stream_gets_an_error_for_a_purged_start() {
	let (_dir, mut log) = purged_through_20("adr0190-purged-no-stream", false).await;
	let mut reader = log.get_log_reader().await;
	let got = reader.limited_get_log_entries(20, 65).await;
	assert!(got.is_err(), "{got:?}");
	let got = reader.limited_get_log_entries(21, 65).await.unwrap();
	assert_eq!(got.len(), MAX_ENTRIES);
}

/// These are voted numbers. A test that computes its expectation from them does not notice when
/// one is changed.
#[test]
fn the_bounds_are_the_numbers_of_adr_0190() {
	assert_eq!((MAX_ENTRIES, MAX_BYTES, ENVELOPE_BYTES), (32, 262_144, 128));
	// One read's request is far below what a receiver accepts as one section.
	assert_eq!(MAX_SECTION_BYTES, 5 * 1024 * 1024);
}

/// The largest numbers a request can carry beside its entries, so that each takes its most bytes.
fn request_of(entries: Vec<Entry<Config>>) -> (RaftRoute, AppendEntriesRequest<Config>) {
	let far = LogId::new(CommittedLeaderId::new(u64::MAX, u32::MAX), u64::MAX);
	let route = RaftRoute {
		sender_instance: u32::MAX,
		sender_slot: u32::MAX,
		target_instance: u32::MAX,
	};
	let request = AppendEntriesRequest::<Config> {
		vote: Vote::new_committed(u64::MAX, u32::MAX),
		prev_log_id: Some(far),
		entries,
		leader_commit: Some(far),
	};
	(route, request)
}

/// The bytes of the request as the network client encodes it with a route (ParentDecisions) and
/// without (Today), and the sizes the read counted for its entries.
fn encoded(pool: &Arc<BufPool>, run: Vec<Entry<Config>>) -> (usize, usize, usize) {
	let counted: usize = run
		.iter()
		.map(|entry| postcard::experimental::serialized_size(entry).unwrap())
		.sum();
	let (route, request) = request_of(run);
	let unrouted = wire::encode_into(pool, &request).unwrap().len();
	let routed = wire::encode_into(pool, &(route, &request)).unwrap().len();
	(routed, unrouted, counted)
}

fn kind(entry: &Entry<Config>) -> &'static str {
	match &entry.payload {
		EntryPayload::Blank => "blank",
		EntryPayload::Membership(_) => "membership",
		EntryPayload::Normal(WendelonRequest::AcquireLeases(_)) => "leases",
		EntryPayload::Normal(_) => "record",
	}
}

/// The history of the election tests: a blank, the membership, lease grants, small decision
/// records, and 300 wide ones from 512. Read from its start to its end as OpenRaft asks, 300 at
/// most from where the last read ended.
#[test]
fn reads_of_mixed_payloads_keep_to_the_bounds_as_the_real_encoders_count() {
	let history = history::build(1023, true);
	let log: BTreeMap<u64, Entry<Config>> = history
		.entries
		.iter()
		.map(|entry| (entry.log_id.index, entry.clone()))
		.collect();
	let pool = BufPool::new(8, 1 << 20);
	// What the read counts for an entry is what the encoder writes for it, of every kind.
	let mut kinds = BTreeMap::new();
	for entry in log.values() {
		let counted = postcard::experimental::serialized_size(entry).unwrap();
		assert_eq!(counted, wire::encode(entry).unwrap().len(), "{entry:?}");
		let sizes = kinds.entry(kind(entry)).or_insert((usize::MAX, 0));
		*sizes = (sizes.0.min(counted), sizes.1.max(counted));
	}
	assert_eq!(
		kinds.keys().copied().collect::<Vec<_>>(),
		["blank", "leases", "membership", "record"],
		"premise: the payloads are mixed"
	);

	let end = log.len() as u64;
	let (mut start, mut given) = (0, Vec::new());
	let (mut by_number, mut by_bytes, mut most_added) = (0, 0, 0);
	let mut mixed_runs = 0;
	while start < end {
		let asked_to = end.min(start + 300);
		let run = select(start, log.range(start..asked_to), Clone::clone).unwrap();
		let indices: Vec<u64> = run.iter().map(|entry| entry.log_id.index).collect();
		let last = *indices.last().unwrap();
		let runs_kinds: std::collections::BTreeSet<_> = run.iter().map(kind).collect();
		mixed_runs += usize::from(runs_kinds.len() > 1);
		let (routed, unrouted, counted) = encoded(&pool, run);
		assert!(unrouted < routed);
		assert!(
			routed - counted <= ENVELOPE_BYTES,
			"from {start}: the encoders add {} bytes to the entries",
			routed - counted
		);
		most_added = most_added.max(routed - counted);
		assert!(indices.len() <= MAX_ENTRIES);
		assert!(
			routed <= MAX_BYTES || indices.len() == 1,
			"from {start}: {} entries in {routed} bytes",
			indices.len()
		);
		assert!(routed <= MAX_SECTION_BYTES as usize);
		// Which bound ended the run, if it did not reach what was asked.
		if last + 1 < asked_to {
			if indices.len() == MAX_ENTRIES {
				by_number += 1;
			} else {
				by_bytes += 1;
				let next = postcard::experimental::serialized_size(&log[&(last + 1)]).unwrap();
				assert!(
					counted + ENVELOPE_BYTES + next > MAX_BYTES,
					"from {start}: the run ended at {last} with room for the next entry"
				);
			}
		}
		given.extend(indices);
		start = last + 1;
	}
	assert_eq!(given, (0..end).collect::<Vec<_>>(), "once and in order");
	eprintln!(
		"ADR 0190: {end} entries {kinds:?}; runs ended by the number: {by_number}, by the bytes: {by_bytes}; of mixed kinds: {mixed_runs}; the encoders added at most {most_added} bytes"
	);
	assert!(
		by_number > 0 && by_bytes > 0 && mixed_runs > 0,
		"premise: both bounds ended runs, and a run had more than one kind"
	);
}

fn update(index: u64, payload_bytes: usize) -> Entry<Config> {
	Entry {
		log_id: LogId::new(CommittedLeaderId::new(u64::MAX, u32::MAX), index),
		payload: EntryPayload::Normal(WendelonRequest::SchemaUpdate(vec![7; payload_bytes])),
	}
}

/// A run that the read counts as exactly the byte bound is a request within it, routed and
/// unrouted, with every number beside the entries at its largest. This is what the allowance is
/// for: without it the same run would be a request over the bound.
#[test]
fn a_run_counted_to_the_last_byte_is_a_request_within_the_bound() {
	let size = |entry: &Entry<Config>| postcard::experimental::serialized_size(entry).unwrap();
	let far = u64::MAX - 40;
	let each = size(&update(far, 9_000));
	let mut entries: Vec<_> = (0..20).map(|i| update(far + i, 9_000)).collect();
	// The last one fills the bound exactly.
	let room = MAX_BYTES - ENVELOPE_BYTES - 20 * each;
	let mut payload = room - 64;
	while size(&update(far + 20, payload)) < room {
		payload += 1;
	}
	assert_eq!(size(&update(far + 20, payload)), room, "premise: exact");
	entries.push(update(far + 20, payload));
	entries.push(update(far + 21, 1));
	let log: BTreeMap<u64, Entry<Config>> = entries
		.iter()
		.map(|e| (e.log_id.index, e.clone()))
		.collect();
	let run = select(far, log.range(far..far + 22), Clone::clone).unwrap();
	assert_eq!(run.len(), 21, "all but the one that no longer fits");
	let (routed, unrouted, counted) = encoded(&BufPool::new(8, 1 << 20), run);
	assert_eq!(counted + ENVELOPE_BYTES, MAX_BYTES);
	assert!(unrouted < routed && routed <= MAX_BYTES, "{routed} bytes");
	assert!(routed > counted, "premise: the encoders add bytes");
	eprintln!(
		"ADR 0190: a run counted as {counted} + {ENVELOPE_BYTES} is {routed} bytes routed and {unrouted} unrouted"
	);
}
