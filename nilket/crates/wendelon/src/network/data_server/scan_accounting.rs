//! Per-request accounting for the whole-record scan.
//!
//! ADR 0089 made one physical read and one decode serve every row of a packed
//! record, and ADR 077's root cap is what keeps that machinery from accreting
//! back into the dispatch root. Three things live here because they answer the
//! same question — what did this one scan actually do: the decode audit that
//! makes the amortization checkable, the bounded cache that produces it, and
//! the sampled phase trace that attributes the time the amortization left
//! behind. Wendelon ADR 0180 adds the fourth: the one decoded frame a proved
//! scan holds in place of that cache.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::record_batch::RecordBatch;
use tokio_util::sync::CancellationToken;

use super::proved_rows::RangeRows;
use super::query_clocks::QueryClocks;
use super::reader::{listed_location_left, prove_again};
use crate::metrics::global as metrics;
use crate::schema::{ReadStatus, SlabId};
use crate::storage::core::RecordLocation;
use crate::storage::manager::{FrameReuse, QueryTails, SlabManager};
use crate::storage::multirow::{decode_batch, has_storage_synthetic_columns};

/// ADR 0089: per-request accounting for the whole-record scan's physical
/// reads. Rows of one packed record share a read and a decode, so the audit
/// counts distinct physical records — the amortization the packing exists to
/// buy — and the cache's high-water mark, so bounded memory is checkable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ScanDecodeAudit {
	pub(crate) distinct_records_decoded: u64,
	pub(crate) coalesced_hits: u64,
	pub(crate) max_resident_records: u64,
}

// `QueryRequestMeta` is the shared internal scan envelope. Its first padding
// byte already carries the stats-pruning control; this private bit carries a
// verified sampled TableQuery carrier through to the shared scan planner.
pub(crate) const QUERY_REQUEST_FLAG_SAMPLED_POST_PACKING_PHASE_TRACE: u8 = 0b0000_0010;

/// A request-local attribution trace for the post-ADR-0089 scan. The original
/// profile's dominant read/decode phases are now amortized per physical record,
/// so it cannot identify the owner of the remaining per-index-entry budget.
///
/// This is deliberately enabled only by a valid sampled table-query trace
/// carrier. Normal requests pay one disabled branch, not an `Instant` per row.
#[derive(Default)]
pub(crate) struct PostPackingScanPhaseTrace {
	enabled: bool,
	index_entries: Duration,
	stats_prune: Duration,
	projected_read: Duration,
	cache_lookup: Duration,
	physical_read: Duration,
	decode: Duration,
	placement: Duration,
	synthetic_probe: Duration,
	materialize: Duration,
	descriptor_match: Duration,
	pbc: Duration,
	accumulator_push: Duration,
}

#[derive(Clone, Copy)]
pub(crate) enum ScanPhase {
	IndexEntries,
	StatsPrune,
	ProjectedRead,
	CacheLookup,
	PhysicalRead,
	Decode,
	Placement,
	SyntheticProbe,
	Materialize,
	DescriptorMatch,
	Pbc,
	AccumulatorPush,
}

impl PostPackingScanPhaseTrace {
	pub(crate) fn new(enabled: bool) -> Self {
		Self {
			enabled,
			..Self::default()
		}
	}

	pub(crate) fn started(&self) -> Option<Instant> {
		self.enabled.then(Instant::now)
	}

	pub(crate) fn record(&mut self, phase: ScanPhase, started: Option<Instant>) {
		let Some(started) = started else {
			return;
		};
		self.add(phase, started.elapsed());
	}

	/// A read that also decoded (Wendelon ADR 0180: a proved scan's frame comes decoded from
	/// its frame set): the decode's own time is its phase, the rest is the physical read.
	pub(crate) fn record_read_and_decode(&mut self, started: Option<Instant>, decode: Duration) {
		let Some(started) = started else {
			return;
		};
		self.add(
			ScanPhase::PhysicalRead,
			started.elapsed().saturating_sub(decode),
		);
		self.add(ScanPhase::Decode, decode);
	}

	fn add(&mut self, phase: ScanPhase, elapsed: Duration) {
		let target = match phase {
			ScanPhase::IndexEntries => &mut self.index_entries,
			ScanPhase::StatsPrune => &mut self.stats_prune,
			ScanPhase::ProjectedRead => &mut self.projected_read,
			ScanPhase::CacheLookup => &mut self.cache_lookup,
			ScanPhase::PhysicalRead => &mut self.physical_read,
			ScanPhase::Decode => &mut self.decode,
			ScanPhase::Placement => &mut self.placement,
			ScanPhase::SyntheticProbe => &mut self.synthetic_probe,
			ScanPhase::Materialize => &mut self.materialize,
			ScanPhase::DescriptorMatch => &mut self.descriptor_match,
			ScanPhase::Pbc => &mut self.pbc,
			ScanPhase::AccumulatorPush => &mut self.accumulator_push,
		};
		*target = target.saturating_add(elapsed);
	}

	pub(crate) fn emit(&self, rows: u64, scanned_locations: usize) {
		if !self.enabled {
			return;
		}
		tracing::info!(
			rows,
			scanned_locations,
			index_entries_micros = self.index_entries.as_micros(),
			stats_prune_micros = self.stats_prune.as_micros(),
			projected_read_micros = self.projected_read.as_micros(),
			cache_lookup_micros = self.cache_lookup.as_micros(),
			physical_read_micros = self.physical_read.as_micros(),
			decode_micros = self.decode.as_micros(),
			placement_micros = self.placement.as_micros(),
			synthetic_probe_micros = self.synthetic_probe.as_micros(),
			materialize_micros = self.materialize.as_micros(),
			descriptor_match_micros = self.descriptor_match.as_micros(),
			pbc_micros = self.pbc.as_micros(),
			accumulator_push_micros = self.accumulator_push.as_micros(),
			"sampled table query post-packing phase trace"
		);
	}
}

/// ADR 0089: the scan's bounded cache of decoded records. Locality-index
/// entries for one packed record interleave with other records sharing the
/// prefix, so a single-slot cache would thrash; a small bounded set is kept and
/// the oldest entry evicted. A scan's memory must never grow with its size.
pub(crate) const SCAN_DECODED_CACHE_MAX_RECORDS: usize = 8;
pub(crate) const SCAN_DECODED_CACHE_MAX_BYTES: usize = 32 << 20;

pub(crate) struct DecodedRecordCache {
	entries: Vec<((SlabId, u64), Arc<RecordBatch>, usize)>,
	resident_bytes: usize,
	pub(crate) audit: ScanDecodeAudit,
}

impl DecodedRecordCache {
	pub(crate) fn new() -> Self {
		Self {
			entries: Vec::new(),
			resident_bytes: 0,
			audit: ScanDecodeAudit::default(),
		}
	}

	pub(crate) fn get(&mut self, location: RecordLocation) -> Option<Arc<RecordBatch>> {
		let key = (location.slab_id, location.offset);
		let hit = self
			.entries
			.iter()
			.find(|(entry_key, _, _)| *entry_key == key)
			.map(|(_, batch, _)| Arc::clone(batch));
		if hit.is_some() {
			self.audit.coalesced_hits = self.audit.coalesced_hits.saturating_add(1);
		}
		hit
	}

	/// [`Self::get`], timed as the scan's cache look-up: the record and "not decoded now".
	pub(crate) fn cached(
		&mut self,
		location: RecordLocation,
		phases: &mut PostPackingScanPhaseTrace,
		started: Option<Instant>,
	) -> Option<(Arc<RecordBatch>, bool)> {
		let cached = self.get(location);
		phases.record(ScanPhase::CacheLookup, started);
		cached.map(|batch| (batch, false))
	}

	/// Decodes the record just read at `location`, counts the decode and keeps the record.
	pub(crate) fn decoded(
		&mut self,
		location: RecordLocation,
		bytes: &[u8],
		phases: &mut PostPackingScanPhaseTrace,
	) -> std::io::Result<Arc<RecordBatch>> {
		let phase_started = phases.started();
		let decode_started = Instant::now();
		let batch = Arc::new(decode_batch(bytes)?);
		phases.record(ScanPhase::Decode, phase_started);
		if has_storage_synthetic_columns(&batch) {
			metrics().observe_storage_multirow_decode(
				batch.num_rows() as u64,
				bytes.len() as u64,
				decode_started.elapsed(),
			);
		}
		self.insert(location, Arc::clone(&batch));
		Ok(batch)
	}

	pub(crate) fn insert(&mut self, location: RecordLocation, batch: Arc<RecordBatch>) {
		self.audit.distinct_records_decoded = self.audit.distinct_records_decoded.saturating_add(1);
		let bytes = batch.get_array_memory_size();
		self.entries
			.push(((location.slab_id, location.offset), batch, bytes));
		self.resident_bytes = self.resident_bytes.saturating_add(bytes);
		while self.entries.len() > SCAN_DECODED_CACHE_MAX_RECORDS
			|| self.resident_bytes > SCAN_DECODED_CACHE_MAX_BYTES
		{
			if self.entries.len() <= 1 {
				break;
			}
			let (_, _, evicted) = self.entries.remove(0);
			self.resident_bytes = self.resident_bytes.saturating_sub(evicted);
		}
		self.audit.max_resident_records = self
			.audit
			.max_resident_records
			.max(self.entries.len() as u64);
	}

	/// Wendelon ADR 0180: a proved scan keeps no decoded record here; its one frame is held by
	/// its frame set. The audit still says what the scan did: a frame read and decoded, or a
	/// row served by the frame already held.
	fn note_held_frame(&mut self, fresh: bool) {
		if fresh {
			self.audit.distinct_records_decoded =
				self.audit.distinct_records_decoded.saturating_add(1);
			self.audit.max_resident_records = self.audit.max_resident_records.max(1);
		} else {
			self.audit.coalesced_hits = self.audit.coalesced_hits.saturating_add(1);
		}
	}
}

/// Wendelon ADR 0180: the one decoded frame the execution of a proved scan holds. Its rows
/// come in frame order, range by range, so the frame that holds a row is the one held, or it
/// is read and decoded now and held in its place. No second set of decoded records is kept.
/// It ends with the execution on every path: an answer, a refusal, an error, or the caller
/// dropping the query.
pub(crate) struct HeldScanFrame<'a> {
	slab: &'a SlabManager,
	frames: FrameReuse,
	tails: &'a QueryTails,
	/// The rows after which a second proof gives the runtime its turn (Wendelon ADR 0181).
	yield_every: usize,
	/// The statement's cancellation, which is also the end of the reads at a node's stop.
	cancel: Option<&'a CancellationToken>,
	#[cfg(test)]
	_alive: Box<dyn Send + 'a>,
}

impl<'a> HeldScanFrame<'a> {
	pub(crate) fn of(
		slab: &'a SlabManager,
		tails: &'a QueryTails,
		yield_every: usize,
		cancel: Option<&'a CancellationToken>,
	) -> Self {
		Self {
			slab,
			frames: FrameReuse::default(),
			tails,
			yield_every,
			cancel,
			#[cfg(test)]
			_alive: slab.execution_alive_for_test(),
		}
	}

	/// The decoded frame that holds `location`'s row, read through the query's tails and
	/// under the statement's `clocks`: an expired clock is the outer error.
	///
	/// Wendelon ADR 0181: `location` is the place the proof listed. When it no longer reads
	/// because the row moved, the row and the unanswered rows of its slab are taken from
	/// `rows` and proved again where they are now, `location` becomes the row's new place,
	/// and its frame is read there. The frame held from the old place answers none of them.
	/// A version is listed again a bounded number of times, so this ends. The execution
	/// looks for a cancellation between rows; a second proof is many reads, so it is
	/// dropped at its next await when the statement is cancelled, as the first proof is.
	pub(crate) async fn frame(
		&mut self,
		location: &mut RecordLocation,
		rows: &mut RangeRows<'_>,
		clocks: &mut QueryClocks,
	) -> Result<std::io::Result<ScanFrame>, ReadStatus> {
		let slab = self.slab;
		#[cfg(test)]
		slab.execution_row_pause_point().await;
		loop {
			let read = slab.stored_frame_reusing_in_query(*location, &mut self.frames, self.tails);
			let left = match clocks.bound(read).await? {
				Ok(read) => {
					return Ok(Ok(ScanFrame {
						batch: Arc::new(read.batch),
						fresh: read.fresh.map(|fresh| (fresh.bytes, fresh.decode)),
					}));
				}
				Err(error) if listed_location_left(&error) => error,
				Err(error) => return Ok(Err(error)),
			};
			// A base scan has no proof to repeat: the error is its answer, as before.
			let Some(moved) = rows.take_moved() else {
				return Ok(Err(left));
			};
			let proving = prove_again(slab, self.tails, self.yield_every, clocks, moved);
			let proved = match self.cancel {
				Some(cancel) => tokio::select! {
					biased;
					() = cancel.cancelled() => return Err(ReadStatus::QUERY_CANCELLED),
					proved = proving => proved,
				},
				None => proving.await,
			};
			match proved {
				Ok((first, others)) => *location = rows.put_back(first, others),
				Err(refusal) => return refusal.in_execution().map(Err),
			}
		}
	}
}

/// One answer of a [`HeldScanFrame`]: the frame's decoded batch, and for a frame read now
/// its stored bytes and its decode's time.
pub(crate) struct ScanFrame {
	batch: Arc<RecordBatch>,
	fresh: Option<(u64, Duration)>,
}

impl ScanFrame {
	/// Says in the scan's audit, phases and metrics what this read was, and gives the batch
	/// and whether it was decoded now.
	pub(crate) fn noted(
		self,
		decoded: &mut DecodedRecordCache,
		phases: &mut PostPackingScanPhaseTrace,
		started: Option<Instant>,
	) -> (Arc<RecordBatch>, bool) {
		decoded.note_held_frame(self.fresh.is_some());
		match self.fresh {
			None => phases.record(ScanPhase::CacheLookup, started),
			Some((bytes, decode)) => {
				phases.record_read_and_decode(started, decode);
				if has_storage_synthetic_columns(&self.batch) {
					metrics().observe_storage_multirow_decode(
						self.batch.num_rows() as u64,
						bytes,
						decode,
					);
				}
			}
		}
		(self.batch, self.fresh.is_some())
	}
}

#[cfg(test)]
mod tests;
