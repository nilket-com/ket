//! Wendelon ADR 0180: what a proved scan's held frame says in the scan's audit and phases.

use super::*;
use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};

fn frame() -> Arc<RecordBatch> {
	Arc::new(
		RecordBatch::try_new(
			Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
			vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
		)
		.unwrap(),
	)
}

/// A frame read now is one decoded record, resident alone; a row served by the frame already
/// held is a coalesced hit. The executor is told which, as it is for its own set.
#[test]
fn a_held_frames_read_is_a_decode_and_a_row_it_serves_is_a_hit() {
	let mut decoded = DecodedRecordCache::new();
	let mut phases = PostPackingScanPhaseTrace::new(true);
	let decode = Duration::from_millis(7);

	let read = ScanFrame {
		batch: frame(),
		fresh: Some((4096, decode)),
	};
	let started = phases.started();
	let (batch, fresh) = read.noted(&mut decoded, &mut phases, started);
	assert_eq!((batch.num_rows(), fresh), (3, true));
	assert_eq!(
		decoded.audit,
		ScanDecodeAudit {
			distinct_records_decoded: 1,
			coalesced_hits: 0,
			max_resident_records: 1,
		}
	);
	assert_eq!(phases.decode, decode, "the decode's own time");

	for hits in 1..=2 {
		let held = ScanFrame {
			batch: frame(),
			fresh: None,
		};
		let started = phases.started();
		let (_, fresh) = held.noted(&mut decoded, &mut phases, started);
		assert!(!fresh);
		assert_eq!(
			decoded.audit,
			ScanDecodeAudit {
				distinct_records_decoded: 1,
				coalesced_hits: hits,
				max_resident_records: 1,
			}
		);
	}
	assert_eq!(phases.decode, decode, "a served row decodes nothing");
	assert!(decoded.entries.is_empty(), "no decoded record is kept here");
}

/// A read that also decoded: the decode's time is the decode phase and the rest is the
/// physical read, never less than nothing.
#[test]
fn a_read_and_its_decode_are_timed_apart() {
	let mut phases = PostPackingScanPhaseTrace::new(true);
	let started = Instant::now()
		.checked_sub(Duration::from_millis(40))
		.expect("a clock that has run 40 ms");
	phases.record_read_and_decode(Some(started), Duration::from_millis(15));
	assert_eq!(phases.decode, Duration::from_millis(15));
	assert!(
		phases.physical_read >= Duration::from_millis(25),
		"{:?}",
		phases.physical_read
	);

	let mut phases = PostPackingScanPhaseTrace::new(true);
	phases.record_read_and_decode(Some(Instant::now()), Duration::from_secs(60));
	assert_eq!(phases.decode, Duration::from_secs(60));
	assert_eq!(phases.physical_read, Duration::ZERO);

	let mut phases = PostPackingScanPhaseTrace::new(false);
	phases.record_read_and_decode(None, Duration::from_secs(1));
	assert_eq!(
		(phases.decode, phases.physical_read),
		(Duration::ZERO, Duration::ZERO),
		"a trace that is off records nothing"
	);
}
