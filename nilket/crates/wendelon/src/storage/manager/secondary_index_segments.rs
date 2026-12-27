use super::*;
use crate::storage::tier_object_layout::{SlabView, TierObjectLayout};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SidecarDataErrorReason {
	IdentityMismatch,
	PayloadMismatch,
	MissingFile,
	MissingCoveredRow,
	PathUnstable,
}
#[derive(Debug)]
pub(super) struct SidecarDataError {
	pub(super) reason: SidecarDataErrorReason,
	key: PersistentSecondaryIndexSegmentKey,
}
impl std::fmt::Display for SidecarDataError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(
			f,
			"secondary index sidecar {:?} for {:?}",
			self.reason, self.key
		)
	}
}
impl std::error::Error for SidecarDataError {}
enum SidecarRowGuard<'a> {
	Read {
		_guard: tokio::sync::RwLockReadGuard<'a, ()>,
	},
	Write {
		_guard: tokio::sync::RwLockWriteGuard<'a, ()>,
	},
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecondaryIndexSegmentInfo {
	pub tenant_id: TenantId,
	pub table_object_id: TableObjectId,
	pub index_object_id: IndexObjectId,
	pub logical_schema_fingerprint: LogicalSchemaFingerprint,
	pub source_slab_id: SlabId,
	pub segment_path: String,
	pub l2_uri: Option<String>,
	pub payload_hash: [u8; 32],
	pub state_digest: [u8; 32],
	pub format_version: u16,
	pub entry_count: u64,
}

impl SecondaryIndexSegmentInfo {
	fn key(&self) -> PersistentSecondaryIndexSegmentKey {
		PersistentSecondaryIndexSegmentKey {
			tenant_id: self.tenant_id,
			table_object_id: self.table_object_id,
			index_object_id: self.index_object_id,
			logical_schema_fingerprint: self.logical_schema_fingerprint,
			source_slab_id: self.source_slab_id,
		}
	}

	pub fn coverage_key(&self) -> SecondaryIndexCoverageKey {
		SecondaryIndexCoverageKey {
			tenant_id: self.tenant_id,
			table_object_id: self.table_object_id,
			index_object_id: self.index_object_id,
			logical_schema_fingerprint: self.logical_schema_fingerprint,
		}
	}
}

impl From<PersistentSecondaryIndexSegmentRow> for SecondaryIndexSegmentInfo {
	fn from(row: PersistentSecondaryIndexSegmentRow) -> Self {
		Self {
			tenant_id: row.key.tenant_id,
			table_object_id: row.key.table_object_id,
			index_object_id: row.key.index_object_id,
			logical_schema_fingerprint: row.key.logical_schema_fingerprint,
			source_slab_id: row.key.source_slab_id,
			segment_path: row.segment_path,
			l2_uri: row.l2_uri,
			payload_hash: row.payload_hash,
			state_digest: row.state_digest,
			format_version: row.format_version,
			entry_count: row.entry_count,
		}
	}
}

impl From<SecondaryIndexSegmentInfo> for PersistentSecondaryIndexSegmentRow {
	fn from(info: SecondaryIndexSegmentInfo) -> Self {
		Self {
			key: info.key(),
			segment_path: info.segment_path,
			l2_uri: info.l2_uri,
			payload_hash: info.payload_hash,
			state_digest: info.state_digest,
			format_version: info.format_version,
			entry_count: info.entry_count,
		}
	}
}

pub(super) fn secondary_index_coverage_key_from_persistent(
	key: &PersistentSecondaryIndexSegmentKey,
) -> SecondaryIndexCoverageKey {
	SecondaryIndexCoverageKey {
		tenant_id: key.tenant_id,
		table_object_id: key.table_object_id,
		index_object_id: key.index_object_id,
		logical_schema_fingerprint: key.logical_schema_fingerprint,
	}
}

pub(super) fn secondary_index_backfill_reason_from_io(
	err: &std::io::Error,
) -> SecondaryIndexBackfillErrorReason {
	match err.kind() {
		ErrorKind::NotFound => SecondaryIndexBackfillErrorReason::MissingSegment,
		ErrorKind::InvalidData | ErrorKind::UnexpectedEof => {
			SecondaryIndexBackfillErrorReason::CorruptSegment
		}
		_ => SecondaryIndexBackfillErrorReason::EncodeFailure,
	}
}

#[derive(Clone, Copy)]
pub(super) struct SecondaryIndexCompactionContext<'a> {
	pub(super) table_schemas: &'a TableSchemaCatalog,
	pub(super) secondary_indexes: &'a SecondaryIndexCatalog,
}

/// What reconciliation proved about a retiring source slab. Slab retirement consumes
/// this proof; the compaction paths cannot express "reconciliation skipped", because a
/// required input modeled as optional — where absence silently reports success — is
/// the exact shape that produced the ADR 0539 wedge. "Nothing to reconcile" is a
/// proven conclusion from the catalogs and the durable segment registry, never a
/// default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SecondaryIndexReconciliation {
	Reconciled { retired: usize, rebuilt: usize },
	NothingToReconcile,
}

pub(super) struct LsmPreparedSecondaryIndexSegments {
	pub(super) old_sidecars: Vec<SecondaryIndexSegmentInfo>,
	pub(super) old_descriptors: Vec<(SlabId, SecondaryIndexCoverageKey)>,
	pub(super) output_segments: Vec<LsmPreparedSecondaryIndexSegment>,
}

pub(super) struct LsmPreparedSecondaryIndexSegment {
	pub(super) key: SecondaryIndexCoverageKey,
	pub(super) output_slab_id: SlabId,
	pub(super) index_object_id: IndexObjectId,
	pub(super) segment: SecondaryIndexSegment,
}

pub(super) fn secondary_index_sidecar_path(dir: &Path, relative: &str) -> std::io::Result<PathBuf> {
	let relative_path = Path::new(relative);
	if relative_path.is_absolute()
		|| relative_path.components().any(|component| {
			matches!(
				component,
				std::path::Component::ParentDir
					| std::path::Component::RootDir
					| std::path::Component::Prefix(_)
			)
		}) {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!("secondary index sidecar path is not relative-safe: {relative}"),
		));
	}
	Ok(dir.join(relative_path))
}

/// A temp name owned by one persist, so no other writer can unlink, rewrite or
/// rename it.
pub(super) fn secondary_index_sidecar_tmp_path(path: &Path) -> PathBuf {
	let mut tmp = path.as_os_str().to_os_string();
	tmp.push(format!(".{}.tmp", uuid::Uuid::new_v4().simple()));
	PathBuf::from(tmp)
}

/// Lock stripes for sidecar publication: bounded memory, and two different
/// sidecars share a stripe only by hash collision, which merely orders them.
pub(super) const SECONDARY_INDEX_PERSIST_STRIPES: usize = 64;

pub(super) fn secondary_index_persist_stripe(path: &Path) -> usize {
	use std::hash::{Hash, Hasher};
	let mut hasher = std::collections::hash_map::DefaultHasher::new();
	path.hash(&mut hasher);
	(hasher.finish() % SECONDARY_INDEX_PERSIST_STRIPES as u64) as usize
}

/// ADR 0097: where the slab a backfill is about to read came from.
///
/// This is the whole basis for classifying a missing source. `Enumerated` carries
/// an unforgeable `SecondaryIndexBackfillCandidate`, which exists only because
/// this process saw that source live while deciding candidacy; if it is gone by
/// the time the read claim is taken, another maintenance job replaced it.
/// `Explicit` carries a bare id a caller named, with no such history, so its
/// absence is an integrity failure.
pub(super) enum BackfillSource<'a> {
	Explicit(SlabId),
	Enumerated(&'a SecondaryIndexBackfillCandidate),
}

impl BackfillSource<'_> {
	fn slab_id(&self) -> SlabId {
		match self {
			Self::Explicit(slab_id) => *slab_id,
			Self::Enumerated(candidate) => candidate.source_slab_id(),
		}
	}

	/// Only an enumerated source may report staleness.
	fn may_be_stale(&self) -> bool {
		matches!(self, Self::Enumerated(_))
	}
}

/// ADR 0097: what one backfill candidate's tick produced.
///
/// `StaleCandidate` is NOT a coverage gap and NOT an integrity failure. It means
/// the source this tick enumerated was replaced by another maintenance job before
/// this one took its read claim - ordinary concurrency, whose correct response is
/// to discard the stale work and re-enumerate. Recording it as uncovered spent
/// retry budget and, worse, reported a healthy store as damaged.
///
/// A slab missing behind a DURABLE PUBLISHED REFERENCE is a different fact and
/// stays a hard error: nothing enumerated it, so nothing can re-enumerate it.
#[derive(Debug)]
pub(super) enum SecondaryIndexBackfillOutcome {
	Completed(SecondaryIndexSegmentInfo),
	StaleCandidate { source_slab_id: SlabId },
}

#[cfg(test)]
thread_local! {
	static FIRST_TIER_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// ADR 0111 D1: a first tier's held rewrite claim on its sealed source.
pub(crate) struct FirstTierClaim {
	slab_id: SlabId,
	_guard: OwnedRwLockWriteGuard<()>,
}

impl FirstTierClaim {
	/// The slab whose rewrite claim this is.
	pub(crate) fn slab_id(&self) -> SlabId {
		self.slab_id
	}
}

/// ADR 0111 D1: the source's manifest run is known non-Live; it is never a first tier.
#[derive(Debug)]
pub(crate) struct FirstTierSourceRetired;
impl std::fmt::Display for FirstTierSourceRetired {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("FirstTierSourceRetired")
	}
}
impl std::error::Error for FirstTierSourceRetired {}

/// ADR 0111 D1: an unresolved first tier of this owner already names the source.
#[derive(Debug)]
pub(crate) struct FirstTierAlreadyPending;
impl std::fmt::Display for FirstTierAlreadyPending {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("FirstTierAlreadyPending")
	}
}
impl std::error::Error for FirstTierAlreadyPending {}

/// ADR 0111 D2: the outcome of admitting one sealed slab to maintenance under its claim.
pub(super) enum SealedMaintenanceAdmission {
	Claimed(MaintenanceClaims, Arc<LocalSlabStore>),
	/// No longer sealed, or a known non-Live run (ADR 0097).
	NotEligible,
	/// An unresolved first tier of this store's owner names the slab.
	FirstTierPending,
	/// The op index could not be read to rule a first tier out.
	Deferred(std::io::Error),
}

/// ADR 0097: proof that a maintenance job owns the slabs it is about to rewrite.
///
/// Constructed only by `SlabManager::acquire_maintenance_claims`, which sorts and
/// dedups INTERNALLY before taking the per-slab exclusive locks - the caller's
/// order is not relied upon - so a job cannot deadlock against a peer by taking an
/// overlapping set in a different order, nor against itself by claiming one slab
/// twice.
///
/// Passing one is a compile-time requirement of every rewrite path; that the token
/// actually covers the slab being rewritten is checked at RUNTIME by `covers`.
pub(super) struct MaintenanceClaims {
	/// Held for the lifetime of the job and released on drop.
	_guards: Vec<OwnedRwLockWriteGuard<()>>,
	slabs: Vec<SlabId>,
}

impl MaintenanceClaims {
	pub(super) fn covers(&self, slab_id: SlabId) -> bool {
		self.slabs.binary_search(&slab_id).is_ok()
	}

	pub(super) fn slabs(&self) -> &[SlabId] {
		&self.slabs
	}
}

impl SlabManager {
	pub async fn acquire_secondary_index_admission_guard(&self) -> OwnedRwLockReadGuard<()> {
		self.secondary_index_admission_gate
			.clone()
			.read_owned()
			.await
	}

	/// Establish the declaration boundary on this replica.
	///
	/// The write guard makes the catalog-observation/append path and this cut one
	/// serialized order: a concurrent write either finishes in the old slab (and
	/// is included in historical backfill) or observes the descriptor and enters
	/// the new active buffer. It can never fall between those two sets.
	pub async fn establish_secondary_index_declaration_cut(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
		table_indexes: &[SecondaryIndexDescriptor],
		max_buffer_bytes: usize,
	) -> std::io::Result<SlabId> {
		let key = SecondaryIndexCoverageKey::from(SecondaryIndexIdentity::from_descriptor(
			tenant_id, descriptor,
		));
		let _admission = self
			.secondary_index_admission_gate
			.clone()
			.write_owned()
			.await;
		if self.secondary_index_declaration_cuts.contains(&key) {
			return Ok(self.active_slab_id().await);
		}
		// DC-248: an empty active slab holds no row a buffer could miss, so the cut
		// is made on it without rotating. Rotating would seal an empty slab, and a
		// later open drops an empty slab file while its index segment remains, which
		// fences the table. Proved sibling buffers stay; any other buffer is discarded.
		let empty_active = {
			let state = self.state.lock().await;
			(state.active.write_cursor() == 0).then(|| state.active.slab_id())
		};
		if let Some(active_id) = empty_active {
			for sibling in table_indexes {
				let sibling_key = SecondaryIndexCoverageKey::from(
					SecondaryIndexIdentity::from_descriptor(tenant_id, sibling),
				);
				if !self.secondary_index_declaration_cuts.contains(&sibling_key)
					&& let Some(mut tracker) = self.secondary_index_coverage.get_mut(&sibling_key)
				{
					let _ = tracker.take_active_buffer();
				}
			}
			for sibling in table_indexes {
				self.ensure_secondary_index_coverage(tenant_id, sibling, max_buffer_bytes)
					.await?;
				self.secondary_index_declaration_cuts
					.insert(SecondaryIndexCoverageKey::from(
						SecondaryIndexIdentity::from_descriptor(tenant_id, sibling),
					));
			}
			self.secondary_index_declaration_cuts.insert(key);
			return Ok(active_id);
		}
		// Preserve already-established indexes before rotating their source slab.
		// A buffer with no process-local cut proof may be only a suffix (notably
		// after restart), so discard it and let full-slab backfill repair coverage.
		// A buffer whose cut is known was populated from this slab's first admitted
		// row and can be sealed without manufacturing incomplete coverage.
		for sibling in table_indexes {
			let sibling_key = SecondaryIndexCoverageKey::from(
				SecondaryIndexIdentity::from_descriptor(tenant_id, sibling),
			);
			if sibling.index_object_id != descriptor.index_object_id
				&& self.secondary_index_declaration_cuts.contains(&sibling_key)
			{
				self.seal_secondary_index_active_buffer(tenant_id, sibling)
					.await?;
			} else if let Some(mut tracker) = self.secondary_index_coverage.get_mut(&sibling_key) {
				let _ = tracker.take_active_buffer();
			}
		}

		let sealed_id = {
			let mut state = self.state.lock().await;
			state.active.fsync().await?;
			let sealed = state.active.clone();
			let sealed_id = sealed.slab_id();
			let sealed_size = sealed.write_cursor();
			let next_id = state.next_slab_id;
			let next_end = self.cover_slab_ids_through(&mut state, next_id).await?;
			let next = Arc::new(
				LocalSlabStore::open(
					&slab_path(&self.config.dir, next_id),
					next_id,
					self.file_ops.clone(),
					self.config.group_commit.clone(),
				)
				.await?,
			);
			let _replaced = state.replace_active(next);
			state.install_sealed(&self.tier_budget, sealed_id, sealed);
			state.advance_slab_allocator(next_end)?;
			self.record_l0_compaction_run(sealed_id, sealed_size);
			sealed_id
		};

		// Installs the empty buffer on the new active slab and emits the declared
		// metric series before the lifecycle driver can report completion.
		for sibling in table_indexes {
			self.ensure_secondary_index_coverage(tenant_id, sibling, max_buffer_bytes)
				.await?;
			self.secondary_index_declaration_cuts
				.insert(SecondaryIndexCoverageKey::from(
					SecondaryIndexIdentity::from_descriptor(tenant_id, sibling),
				));
		}
		self.secondary_index_declaration_cuts.insert(key);
		Ok(sealed_id)
	}

	pub async fn ensure_secondary_index_coverage(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
		max_buffer_bytes: usize,
	) -> std::io::Result<SecondaryIndexBackfillPlan> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let key = SecondaryIndexCoverageKey::from(identity);
		let (active_slab_id, historical_slabs) = self.secondary_index_source_slabs().await;
		let mut tracker = self
			.secondary_index_coverage
			.get(&key)
			.map(|entry| entry.value().clone())
			.unwrap_or_else(|| SecondaryIndexCoverageTracker::new(key));

		for row in self.secondary_index_segments.iter() {
			if secondary_index_coverage_key_from_persistent(&row.key) == key {
				// A registered row is not proof after a read-side integrity failure.
				// Only successful replacement/persist may clear that downgrade.
				let corrupt = tracker.uncovered_slabs().any(|(slab, error)| {
					slab == row.key.source_slab_id
						&& error.reason == SecondaryIndexBackfillErrorReason::CorruptSegment
				});
				if !corrupt {
					tracker.mark_covered(row.key.source_slab_id);
				}
			}
		}
		if tracker.active_buffer().is_none() {
			tracker.mark_active(SecondaryIndexActiveBuffer::new(
				identity,
				active_slab_id,
				max_buffer_bytes,
			))?;
		}

		let active_buffer_slab = tracker
			.active_buffer()
			.map(SecondaryIndexActiveBuffer::source_slab_id);
		// The invariant-axis gauge: durable gaps before the buffer and budget filters,
		// on the driver's cadence, so the read gate's refusals are observable without
		// waiting for a refused query to say so.
		let durable_gaps = historical_slabs
			.iter()
			.filter(|slab_id| !tracker.is_covered(**slab_id))
			.count() as u64;
		metrics().set_storage_secondary_index_coverage_gap_slabs(
			tenant_id,
			descriptor.table_object_id,
			descriptor.index_object_id,
			durable_gaps,
		);
		// Declaration initializes the declared series once; a restart recovers indexes
		// from the durable catalog without replaying it. Re-asserting every declared
		// per-index series here is idempotent and keeps a recovered index observable,
		// so absence never has to be read as zero. Both confirmation axes are covered:
		// the gap gauge above, and the failure-record gauge plus refusal counter here.
		metrics().set_storage_secondary_index_uncovered_slabs(
			tenant_id,
			descriptor.table_object_id,
			descriptor.index_object_id,
			tracker.uncovered_slabs().count() as u64,
		);
		metrics().initialize_storage_secondary_index_series(
			tenant_id,
			descriptor.table_object_id,
			descriptor.index_object_id,
		);
		let candidates = historical_slabs
			.into_iter()
			.filter(|slab_id| !tracker.is_covered(*slab_id))
			.filter(|slab_id| Some(*slab_id) != active_buffer_slab)
			// A prior failure does not exclude a slab from candidacy — only a spent
			// retry budget does. Predicting transient-versus-structural is exactly
			// where the expensive mistake would live.
			.filter(|slab_id| !tracker.is_backfill_exhausted(*slab_id))
			.map(|source_slab_id| SecondaryIndexBackfillCandidate::enumerated(key, source_slab_id))
			.collect::<Vec<_>>();
		let snapshot = tracker.snapshot();
		self.secondary_index_coverage.insert(key, tracker);
		Ok(SecondaryIndexBackfillPlan {
			snapshot,
			candidates,
		})
	}

	/// The read-side integrity gate: which historical source slabs have no durable
	/// segment for this index. Derived from the segment registry (rebuilt from durable
	/// rows at every open) against the live slab inventory — never from the in-memory
	/// failure record, so it survives restart by construction. Deliberately no
	/// exemption for an open active buffer whose slab has already sealed: those rows
	/// are index-invisible until the buffer seals into a segment, and answering
	/// through that window is the silently-incomplete success this gate exists to
	/// refuse. The window closes when the buffer seals or backfill covers the slab.
	pub(crate) async fn secondary_index_durable_coverage_gaps(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
	) -> Vec<SlabId> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let key = SecondaryIndexCoverageKey::from(identity);
		let (_active_slab_id, historical_slabs) = self.secondary_index_source_slabs().await;
		let covered: BTreeSet<SlabId> = self
			.secondary_index_segments
			.iter()
			.filter(|row| secondary_index_coverage_key_from_persistent(&row.key) == key)
			.map(|row| row.key.source_slab_id)
			.collect();
		historical_slabs
			.into_iter()
			.filter(|slab_id| !covered.contains(slab_id))
			.collect()
	}

	pub fn secondary_index_coverage_snapshot(
		&self,
		key: SecondaryIndexCoverageKey,
	) -> Option<SecondaryIndexCoverageSnapshot> {
		self.secondary_index_coverage
			.get(&key)
			.map(|entry| entry.value().snapshot())
	}

	pub async fn secondary_index_tail_source_slabs(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
	) -> BTreeSet<SlabId> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let key = SecondaryIndexCoverageKey::from(identity);
		let (active_slab_id, historical_slabs) = self.secondary_index_source_slabs().await;
		let tracker = self
			.secondary_index_coverage
			.get(&key)
			.map(|entry| entry.value().clone());
		let covered_slabs = tracker
			.as_ref()
			.map(|tracker| tracker.covered_slabs().collect::<BTreeSet<_>>())
			.unwrap_or_default();
		let mut tail = BTreeSet::new();
		// The active slab can receive more writes after any buffered
		// entries are sealed, so it remains a scan tail until rotation.
		tail.insert(active_slab_id);
		for source_slab_id in historical_slabs {
			if !covered_slabs.contains(&source_slab_id) {
				tail.insert(source_slab_id);
			}
		}
		if let Some(tracker) = tracker {
			if let Some(buffer) = tracker.active_buffer() {
				tail.insert(buffer.source_slab_id());
			}
			tail.extend(
				tracker
					.uncovered_slabs()
					.map(|(source_slab_id, _)| source_slab_id),
			);
		}
		tail
	}

	pub fn list_secondary_index_coverage_snapshots(&self) -> Vec<SecondaryIndexCoverageSnapshot> {
		let mut out = self
			.secondary_index_coverage
			.iter()
			.map(|entry| entry.value().snapshot())
			.collect::<Vec<_>>();
		out.sort_by_key(|snapshot| {
			(
				snapshot.key.tenant_id,
				snapshot.key.table_object_id,
				snapshot.key.index_object_id,
			)
		});
		out
	}

	pub fn append_secondary_index_active_buffer_batch(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
		batch: &RecordBatch,
		base_location: RecordLocation,
		max_buffer_bytes: usize,
	) -> std::io::Result<usize> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let key = SecondaryIndexCoverageKey::from(identity);
		let mut tracker = self
			.secondary_index_coverage
			.entry(key)
			.or_insert_with(|| SecondaryIndexCoverageTracker::new(key));
		if tracker
			.active_buffer()
			.is_some_and(|buffer| buffer.source_slab_id() != base_location.slab_id)
		{
			let old_slab_id = tracker
				.active_buffer()
				.expect("checked Some above")
				.source_slab_id();
			tracker.mark_uncovered(
				old_slab_id,
				SecondaryIndexBackfillError::new(
					SecondaryIndexBackfillErrorReason::SealFailure,
					"active buffer moved to a different slab before seal",
				),
			);
		}
		if tracker.active_buffer().is_none() {
			tracker.mark_active(SecondaryIndexActiveBuffer::new(
				identity,
				base_location.slab_id,
				max_buffer_bytes,
			))?;
		}
		let result = tracker
			.active_buffer_mut()
			.expect("active buffer installed above")
			.append_storage_batch(descriptor, batch, base_location);
		if let Err(err) = result {
			let failure = tracker
				.active_buffer()
				.and_then(|buffer| buffer.failure().cloned())
				.unwrap_or_else(|| {
					SecondaryIndexBackfillError::new(
						SecondaryIndexBackfillErrorReason::EncodeFailure,
						err.to_string(),
					)
				});
			metrics().observe_storage_secondary_index_active_buffer_failure(
				tenant_id,
				descriptor.table_object_id,
				descriptor.index_object_id,
				failure.reason.label(),
			);
			tracker.mark_uncovered(base_location.slab_id, failure);
			return Err(err);
		}
		result
	}

	pub fn append_secondary_index_active_buffer_entries(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
		entries: Vec<SecondaryIndexEntry>,
		source_slab_id: SlabId,
		max_buffer_bytes: usize,
	) -> std::io::Result<usize> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let key = SecondaryIndexCoverageKey::from(identity);
		let mut tracker = self
			.secondary_index_coverage
			.entry(key)
			.or_insert_with(|| SecondaryIndexCoverageTracker::new(key));
		if tracker
			.active_buffer()
			.is_some_and(|buffer| buffer.source_slab_id() != source_slab_id)
		{
			let old_slab_id = tracker
				.active_buffer()
				.expect("checked Some above")
				.source_slab_id();
			tracker.mark_uncovered(
				old_slab_id,
				SecondaryIndexBackfillError::new(
					SecondaryIndexBackfillErrorReason::SealFailure,
					"active buffer moved to a different slab before seal",
				),
			);
		}
		if tracker.active_buffer().is_none() {
			tracker.mark_active(SecondaryIndexActiveBuffer::new(
				identity,
				source_slab_id,
				max_buffer_bytes,
			))?;
		}
		let result = tracker
			.active_buffer_mut()
			.expect("active buffer installed above")
			.append_entries(descriptor, entries, source_slab_id);
		if let Err(err) = result {
			let failure = tracker
				.active_buffer()
				.and_then(|buffer| buffer.failure().cloned())
				.unwrap_or_else(|| {
					SecondaryIndexBackfillError::new(
						SecondaryIndexBackfillErrorReason::EncodeFailure,
						err.to_string(),
					)
				});
			metrics().observe_storage_secondary_index_active_buffer_failure(
				tenant_id,
				descriptor.table_object_id,
				descriptor.index_object_id,
				failure.reason.label(),
			);
			tracker.mark_uncovered(source_slab_id, failure);
			return Err(err);
		}
		result
	}

	pub async fn seal_secondary_index_active_buffer(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
	) -> std::io::Result<Option<SecondaryIndexSegmentInfo>> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let key = SecondaryIndexCoverageKey::from(identity);
		let buffer = {
			let mut tracker = self
				.secondary_index_coverage
				.entry(key)
				.or_insert_with(|| SecondaryIndexCoverageTracker::new(key));
			tracker.take_active_buffer()
		};
		let Some(buffer) = buffer else {
			return Ok(None);
		};
		let source_slab_id = buffer.source_slab_id();
		let segment = match buffer.seal(descriptor) {
			Ok(segment) => segment,
			Err(err) => {
				if err.kind() == ErrorKind::NotFound {
					self.record_missing_published_references_for_slab(
						source_slab_id,
						PublishedReferenceOrigin::Compaction,
					);
				}
				self.mark_secondary_index_uncovered(
					key,
					source_slab_id,
					SecondaryIndexBackfillError::new(
						SecondaryIndexBackfillErrorReason::SealFailure,
						err.to_string(),
					),
				);
				metrics().observe_storage_secondary_index_active_buffer_failure(
					tenant_id,
					descriptor.table_object_id,
					descriptor.index_object_id,
					SecondaryIndexBackfillErrorReason::SealFailure.label(),
				);
				return Err(err);
			}
		};
		match self.persist_secondary_index_segment(&segment).await {
			Ok(info) => Ok(Some(info)),
			Err(err) => {
				self.mark_secondary_index_uncovered(
					key,
					source_slab_id,
					SecondaryIndexBackfillError::new(
						SecondaryIndexBackfillErrorReason::PersistFailure,
						err.to_string(),
					),
				);
				metrics().observe_storage_secondary_index_segment_failed(
					tenant_id,
					descriptor.table_object_id,
					descriptor.index_object_id,
					SecondaryIndexBackfillErrorReason::PersistFailure.label(),
				);
				Err(err)
			}
		}
	}

	pub async fn seal_secondary_index_active_buffer_if_source_changed(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
		next_source_slab_id: SlabId,
	) -> std::io::Result<Option<SecondaryIndexSegmentInfo>> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let key = SecondaryIndexCoverageKey::from(identity);
		let should_seal = self
			.secondary_index_coverage
			.get(&key)
			.and_then(|tracker| {
				tracker
					.value()
					.active_buffer()
					.map(|buffer| buffer.source_slab_id() != next_source_slab_id)
			})
			.unwrap_or(false);
		if !should_seal {
			return Ok(None);
		}
		// DC-248: only a buffer begun under this process's declaration cut is known to
		// start at its slab's first admitted row. Any other buffer may be a suffix
		// (open keeps the highest slab active), and persisting it would count the
		// whole slab as covered. Discard it, as the cut itself does: with no segment
		// the slab stays in the query's scan tail and a durable gap that backfill
		// rebuilds from the full slab. A discard is not a failure.
		if !self.secondary_index_declaration_cuts.contains(&key) {
			let discarded = self
				.secondary_index_coverage
				.get_mut(&key)
				.and_then(|mut tracker| tracker.take_active_buffer());
			if let Some(buffer) = discarded {
				tracing::debug!(
					tenant_id = tenant_id.get(),
					source_slab_id = buffer.source_slab_id().get(),
					"secondary index buffer without this process's declaration cut discarded at rotation; the slab is left to backfill"
				);
			}
			return Ok(None);
		}
		self.seal_secondary_index_active_buffer(tenant_id, descriptor)
			.await
	}

	/// Whether this process has established the declaration cut for this index.
	pub fn secondary_index_declaration_cut_established(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
	) -> bool {
		self.secondary_index_declaration_cuts
			.contains(&SecondaryIndexCoverageKey::from(
				SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor),
			))
	}

	pub async fn backfill_secondary_index_source_slab(
		&self,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		source_slab_id: SlabId,
	) -> std::io::Result<SecondaryIndexSegmentInfo> {
		match self
			.backfill_secondary_index_source_slab_inner(
				tenant_id,
				table,
				descriptor,
				BackfillSource::Explicit(source_slab_id),
			)
			.await?
		{
			SecondaryIndexBackfillOutcome::Completed(info) => Ok(info),
			// Unreachable: `BackfillSource::Explicit` never reports staleness. Kept
			// as a loud failure rather than an `unreachable!` so a future change to
			// that rule surfaces here instead of silently skipping a named slab.
			SecondaryIndexBackfillOutcome::StaleCandidate { source_slab_id } => Err(Error::new(
				ErrorKind::Other,
				format!(
					"explicitly named source slab {source_slab_id} reported staleness, \
					 which only an enumerated candidate may do"
				),
			)),
		}
	}

	pub(super) async fn backfill_secondary_index_candidate(
		&self,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		candidate: &SecondaryIndexBackfillCandidate,
	) -> std::io::Result<SecondaryIndexBackfillOutcome> {
		let expected_key = SecondaryIndexCoverageKey::from(
			SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor),
		);
		if candidate.key() != expected_key {
			return Err(Error::new(
				ErrorKind::InvalidInput,
				"secondary index backfill candidate does not match descriptor identity",
			));
		}
		self.backfill_secondary_index_source_slab_inner(
			tenant_id,
			table,
			descriptor,
			BackfillSource::Enumerated(candidate),
		)
		.await
	}

	pub async fn run_secondary_index_backfill_once(
		&self,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		max_slabs: usize,
		max_buffer_bytes: usize,
	) -> std::io::Result<SecondaryIndexBackfillTickReport> {
		let before = self
			.ensure_secondary_index_coverage(tenant_id, descriptor, max_buffer_bytes)
			.await?;
		let mut completed = Vec::new();
		let mut failures = Vec::new();

		for candidate in before.candidates.iter().take(max_slabs) {
			// ADR 0097 decision 4: one candidate is one policed attempt over its
			// source slab. A refusal is neither success nor failure - move on. A
			// candidate replaced before its claim rewrote nothing.
			let attempt = self
				.maintenance_policy
				.execute(
					MaintenanceOperation::SecondaryIndexBackfill,
					&[candidate.source_slab_id()],
					classify_io_error,
					|outcome: &SecondaryIndexBackfillOutcome| match outcome {
						SecondaryIndexBackfillOutcome::Completed(_) => SuccessDisposition::Rewrote,
						SecondaryIndexBackfillOutcome::StaleCandidate { .. } => {
							SuccessDisposition::Unclaimed
						}
					},
					|| {
						self.backfill_secondary_index_candidate(
							tenant_id, table, descriptor, candidate,
						)
					},
				)
				.await;
			match attempt {
				MaintenanceAttempt::Skipped(refusal) => {
					tracing::debug!(
						source_slab_id = candidate.source_slab_id().get(),
						?refusal,
						"secondary index backfill candidate not admitted this tick"
					);
					continue;
				}
				MaintenanceAttempt::Completed(SecondaryIndexBackfillOutcome::Completed(info)) => {
					completed.push(SecondaryIndexBackfillSuccess {
						candidate: candidate.clone(),
						entry_count: info.entry_count,
					})
				}
				// ADR 0097: this tick's enumeration is stale - a maintenance job
				// replaced the source under it. Stop here rather than working through
				// the rest of a candidate list built from the same stale view, and
				// re-enumerate on the next tick. Recorded as neither success nor
				// failure, because it is neither.
				MaintenanceAttempt::Completed(SecondaryIndexBackfillOutcome::StaleCandidate {
					source_slab_id,
				}) => {
					tracing::debug!(
						source_slab_id = source_slab_id.get(),
						"secondary index backfill candidate was replaced before its claim; \
						 re-enumerating next tick"
					);
					break;
				}
				MaintenanceAttempt::Failed(err) => failures.push(SecondaryIndexBackfillFailure {
					candidate: candidate.clone(),
					error: SecondaryIndexBackfillError::new(
						secondary_index_backfill_reason_from_io(&err),
						err.to_string(),
					),
				}),
			}
		}

		let after = self
			.ensure_secondary_index_coverage(tenant_id, descriptor, max_buffer_bytes)
			.await?;
		let attempted = completed.len() + failures.len();
		let historical_complete =
			after.candidates.is_empty() && after.snapshot.uncovered_slabs.is_empty();

		Ok(SecondaryIndexBackfillTickReport {
			before,
			after,
			attempted,
			completed,
			failures,
			historical_complete,
		})
	}

	pub(super) async fn backfill_secondary_index_source_slab_inner(
		&self,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		source: BackfillSource<'_>,
	) -> std::io::Result<SecondaryIndexBackfillOutcome> {
		let source_slab_id = source.slab_id();
		let started_at = Instant::now();
		descriptor.validate_against_table(table)?;
		let key = SecondaryIndexCoverageKey::from(SecondaryIndexIdentity::from_descriptor(
			tenant_id, descriptor,
		));
		// ADR 0097: an ENUMERATED source was live when candidacy was decided, so if
		// it is gone now another maintenance job replaced it while this one waited
		// for the claim - stale work, discarded silently, re-enumerated next tick.
		// An explicitly named slab has no such history and keeps the strict path.
		let source_slab_lease =
			match self
				.acquire_backfill_read_claim(&source)
				.await
				.map_err(|err| {
					self.mark_secondary_index_uncovered(
						key,
						source_slab_id,
						SecondaryIndexBackfillError::new(
							secondary_index_backfill_reason_from_io(&err),
							err.to_string(),
						),
					);
					err
				})? {
				Some(lease) => lease,
				None => {
					return Ok(SecondaryIndexBackfillOutcome::StaleCandidate { source_slab_id });
				}
			};
		let segment = match self
			.build_secondary_index_segment_for_source_slab(
				tenant_id,
				table,
				descriptor,
				source_slab_id,
			)
			.await
		{
			Ok(segment) => segment,
			Err(err) => {
				self.mark_secondary_index_uncovered(
					key,
					source_slab_id,
					SecondaryIndexBackfillError::new(
						secondary_index_backfill_reason_from_io(&err),
						err.to_string(),
					),
				);
				metrics().observe_storage_secondary_index_segment_failed(
					tenant_id,
					descriptor.table_object_id,
					descriptor.index_object_id,
					secondary_index_backfill_reason_from_io(&err).label(),
				);
				return Err(err);
			}
		};
		if let Err(err) = self
			.ensure_secondary_index_source_slab_available(source_slab_id)
			.await
		{
			// A source slab that is still active is an ordinary seal race: the next
			// backfill tick succeeds. Recording it as a failure would spend retry
			// budget on scheduling noise.
			if err.kind() != ErrorKind::NotFound {
				return Err(err);
			}
			// ADR 0097: staleness is ordinary only BEFORE the read claim is held.
			// Reaching here means the source vanished while this job HELD its read
			// guard, which no correct owner may do: that is a broken ownership
			// invariant or corruption, and it stays an integrity failure.
			self.record_missing_published_references_for_slab(
				source_slab_id,
				PublishedReferenceOrigin::Compaction,
			);
			self.mark_secondary_index_uncovered(
				key,
				source_slab_id,
				SecondaryIndexBackfillError::new(
					secondary_index_backfill_reason_from_io(&err),
					err.to_string(),
				),
			);
			metrics().observe_storage_secondary_index_segment_failed(
				tenant_id,
				descriptor.table_object_id,
				descriptor.index_object_id,
				secondary_index_backfill_reason_from_io(&err).label(),
			);
			return Err(err);
		}
		let result = match self.persist_secondary_index_segment(&segment).await {
			Ok(info) => {
				metrics().observe_storage_secondary_index_backfill_seconds(
					tenant_id,
					descriptor.table_object_id,
					descriptor.index_object_id,
					started_at.elapsed(),
				);
				Ok(info)
			}
			Err(err) => {
				self.mark_secondary_index_uncovered(
					key,
					source_slab_id,
					SecondaryIndexBackfillError::new(
						SecondaryIndexBackfillErrorReason::PersistFailure,
						err.to_string(),
					),
				);
				metrics().observe_storage_secondary_index_segment_failed(
					tenant_id,
					descriptor.table_object_id,
					descriptor.index_object_id,
					SecondaryIndexBackfillErrorReason::PersistFailure.label(),
				);
				Err(err)
			}
		};
		// Held until after sidecar persistence so compaction cannot
		// retire the source slab underneath a committed sidecar.
		// Explicitly name the guard for the ADR 052 read-lease grep.
		drop(source_slab_lease);
		result.map(SecondaryIndexBackfillOutcome::Completed)
	}

	pub fn mark_secondary_index_backfill_uncovered(
		&self,
		key: SecondaryIndexCoverageKey,
		source_slab_id: SlabId,
		error: SecondaryIndexBackfillError,
	) {
		self.mark_secondary_index_uncovered(key, source_slab_id, error);
	}

	async fn lock_secondary_index_row(
		&self,
		key: PersistentSecondaryIndexSegmentKey,
		shared: bool,
	) -> std::io::Result<(
		Vec<SidecarRowGuard<'_>>,
		Option<PersistentSecondaryIndexSegmentRow>,
	)> {
		let canonical = secondary_index_sidecar_path(
			&self.config.dir,
			&secondary_index_segment_storage_path(&key),
		)?;
		let canonical_stripe = secondary_index_persist_stripe(&canonical);
		for _ in 0..8 {
			let before = self
				.secondary_index_segments
				.get(&key)
				.map(|entry| entry.value().clone());
			let mut indices = vec![canonical_stripe];
			if let Some(row) = &before {
				indices.push(secondary_index_persist_stripe(
					&secondary_index_sidecar_path(&self.config.dir, &row.segment_path)?,
				));
			}
			indices.sort_unstable();
			indices.dedup();
			let mut guards = Vec::with_capacity(indices.len());
			for index in &indices {
				guards.push(if shared {
					SidecarRowGuard::Read {
						_guard: self.secondary_index_persist_stripes[*index].read().await,
					}
				} else {
					SidecarRowGuard::Write {
						_guard: self.secondary_index_persist_stripes[*index].write().await,
					}
				});
			}
			let current = self
				.secondary_index_segments
				.get(&key)
				.map(|entry| entry.value().clone());
			if let Some(row) = &current {
				let physical = secondary_index_persist_stripe(&secondary_index_sidecar_path(
					&self.config.dir,
					&row.segment_path,
				)?);
				if !indices.contains(&physical) {
					drop(guards);
					continue;
				}
			}
			// Canonical locking serializes replacement of this key; physical
			// locking serializes aliases of legacy/noncanonical stored paths.
			// Production only moves a legacy stored path to its canonical path.
			// The cap also fails typed if a future path writer breaks that rule.
			return Ok((guards, current));
		}
		Err(Error::new(
			ErrorKind::WouldBlock,
			SidecarDataError {
				reason: SidecarDataErrorReason::PathUnstable,
				key,
			},
		))
	}
	fn other_secondary_index_row_references(
		&self,
		key: &PersistentSecondaryIndexSegmentKey,
		path: &str,
	) -> std::io::Result<bool> {
		let physical = secondary_index_sidecar_path(&self.config.dir, path)?;
		for entry in self.secondary_index_segments.iter() {
			if entry.key() != key
				&& secondary_index_sidecar_path(&self.config.dir, &entry.value().segment_path)?
					== physical
			{
				return Ok(true);
			}
		}
		Ok(false)
	}
	fn sidecar_data_error(
		&self,
		key: PersistentSecondaryIndexSegmentKey,
		reason: SidecarDataErrorReason,
	) -> Error {
		let error = Error::new(ErrorKind::InvalidData, SidecarDataError { reason, key });
		self.record_sidecar_corruption(key, &error);
		error
	}
	fn record_sidecar_corruption(&self, key: PersistentSecondaryIndexSegmentKey, error: &Error) {
		metrics().observe_storage_secondary_index_corruption_failure(
			key.tenant_id,
			key.table_object_id,
			key.index_object_id,
		);
		self.mark_secondary_index_uncovered(
			secondary_index_coverage_key_from_persistent(&key),
			key.source_slab_id,
			SecondaryIndexBackfillError::new(
				SecondaryIndexBackfillErrorReason::CorruptSegment,
				error.to_string(),
			),
		);
	}

	pub async fn persist_secondary_index_segment(
		&self,
		segment: &SecondaryIndexSegment,
	) -> std::io::Result<SecondaryIndexSegmentInfo> {
		let slab_id = segment.header.source_slab_id;
		let tier_lock = self.tier_publication_lock(slab_id);
		let _tier_guard = tier_lock.lock().await;
		self.persist_secondary_index_segment_locked(segment).await
	}

	async fn persist_secondary_index_segment_locked(
		&self,
		segment: &SecondaryIndexSegment,
	) -> std::io::Result<SecondaryIndexSegmentInfo> {
		self.bump_slab_publication_revision(segment.header.source_slab_id)?;
		let index = self
			.persistent_index
			.as_ref()
			.ok_or_else(|| Error::new(ErrorKind::WouldBlock, "persistent index unavailable"))?;
		let identity = segment.identity();
		// Every attempt owns a distinct final name. A failed replacement must
		// never overwrite or unlink the previously published sidecar.
		let segment_path = format!(
			"{}.{}",
			secondary_index_segment_storage_path(&segment.catalog_key()),
			uuid::Uuid::new_v4().simple()
		);
		let info = SecondaryIndexSegmentInfo {
			tenant_id: segment.header.tenant_id,
			table_object_id: segment.header.table_object_id,
			index_object_id: segment.header.index_object_id,
			logical_schema_fingerprint: identity.logical_schema_fingerprint,
			source_slab_id: segment.header.source_slab_id,
			segment_path,
			l2_uri: None,
			payload_hash: segment.header.payload_hash,
			state_digest: *segment.header.state_digest.as_bytes(),
			format_version: segment.header.format_version,
			entry_count: segment.header.entry_count,
		};
		let row = PersistentSecondaryIndexSegmentRow::from(info.clone());
		let encoded = segment.encode()?;
		let path = secondary_index_sidecar_path(&self.config.dir, &info.segment_path)?;
		// One publication per path at a time: the file rename and the catalog row
		// below must describe the same segment, which two interleaved writers of
		// one source slab (an active-buffer seal and a backfill) cannot promise.
		let (_publication, previous) = self.lock_secondary_index_row(row.key, false).await?;
		let previous_size = if let Some(previous) = &previous {
			let old_path = secondary_index_sidecar_path(&self.config.dir, &previous.segment_path)?;
			self.file_ops.file_len(&old_path).await?
		} else {
			None
		};
		let tmp_path = secondary_index_sidecar_tmp_path(&path);
		if let Some(parent) = path.parent() {
			self.file_ops.create_dir_all(parent).await?;
		}
		let staged = async {
			let tmp = self
				.file_ops
				.open(
					&tmp_path,
					OpenFlags {
						read: true,
						write: true,
						create: true,
						create_new: true,
						truncate: false,
						direct: false,
					},
				)
				.await?;
			let mut offset = 0usize;
			while offset < encoded.len() {
				let written = self
					.file_ops
					.write_plain_at(&tmp, offset as u64, encoded[offset..].to_vec())
					.await?;
				if written == 0 {
					return Err(Error::new(ErrorKind::WriteZero, "short sidecar write"));
				}
				offset += written;
			}
			self.file_ops.fsync(&tmp).await?;
			// Hard-link creation cannot replace an existing final name.
			self.file_ops.link_no_replace(&tmp_path, &path).await?;
			fsync_parent_dir(self.file_ops.as_ref(), &path).await?;
			unlink_local_file(self.file_ops.as_ref(), &tmp_path).await
		}
		.await;
		if let Err(err) = staged {
			let _ = unlink_local_file(self.file_ops.as_ref(), &tmp_path).await;
			return Err(err);
		}
		fsync_parent_dir(self.file_ops.as_ref(), &path).await?;
		let publication = self
			.begin_index_publication(vec![info.source_slab_id])
			.await?;
		if let Err(err) = index
			.apply_with_publication_guard(
				PersistentIndexUpdate {
					put_secondary_index_segments: vec![row.clone()],
					..Default::default()
				},
				Some(publication.gate.clone()),
			)
			.await
		{
			// An error is not proof of no commit. Only remove this new file if
			// redb still equals the observed previous row and no row names it.
			if let Ok(snapshot) = index.load_snapshot().await {
				let durable_previous = snapshot
					.secondary_index_segments
					.iter()
					.find(|candidate| candidate.key == row.key)
					.cloned();
				let new_is_unreferenced = snapshot
					.secondary_index_segments
					.iter()
					.all(|candidate| candidate.segment_path != info.segment_path);
				if durable_previous == previous
					&& new_is_unreferenced
					&& unlink_local_file(self.file_ops.as_ref(), &path)
						.await
						.is_ok()
				{
					// This error cleanup need not fsync the parent. After a crash the
					// unreferenced final can reappear; startup retains and counts it.
					publication.complete();
					return Err(err);
				}
			}
			// The outcome is unresolved, so keep both the new bytes and the
			// orphan mark. Account for the possibly retained final immediately;
			// startup reclassifies it from the durable snapshot after reopen.
			self.retained_secondary_sidecars
				.record(PathBuf::from(&info.segment_path), encoded.len() as u64);
			return Err(err);
		}
		// Count the new segment's source reference before the previous one is
		// released, so the slab is never momentarily unreferenced.
		self.add_secondary_index_source_reference(
			info.tenant_id,
			info.table_object_id,
			info.source_slab_id,
		);
		if let Some(previous) = self.secondary_index_segments.insert(row.key, row) {
			self.remove_secondary_index_source_reference(
				previous.key.tenant_id,
				previous.key.table_object_id,
				previous.key.source_slab_id,
			);
		}
		// Superseded bytes are retained until owned inventory/GC is available.
		if let (Some(previous), Some(bytes)) = (previous, previous_size) {
			if previous.segment_path != info.segment_path
				&& !self
					.other_secondary_index_row_references(&previous.key, &previous.segment_path)?
			{
				self.retained_secondary_sidecars
					.record(PathBuf::from(previous.segment_path), bytes);
			}
		}
		self.mark_secondary_index_covered(info.coverage_key(), info.source_slab_id);
		publication.complete();
		metrics().observe_storage_secondary_index_segment_built(
			info.tenant_id,
			info.table_object_id,
			info.index_object_id,
			info.entry_count,
		);
		Ok(info)
	}

	pub async fn load_secondary_index_segment(
		&self,
		info: &SecondaryIndexSegmentInfo,
	) -> std::io::Result<Option<SecondaryIndexSegment>> {
		let (_read, row) = self.lock_secondary_index_row(info.key(), true).await?;
		let Some(row) = row else {
			let covered = self
				.secondary_index_coverage_snapshot(info.coverage_key())
				.is_some_and(|coverage| coverage.covered_slabs.contains(&info.source_slab_id));
			return if covered {
				Err(self.sidecar_data_error(info.key(), SidecarDataErrorReason::MissingCoveredRow))
			} else {
				Ok(None)
			};
		};
		let path = secondary_index_sidecar_path(&self.config.dir, &row.segment_path)?;
		let bytes = match self.file_ops.read_all(&path).await {
			Ok(bytes) => bytes,
			Err(error) if error.kind() == ErrorKind::NotFound => {
				return Err(self.sidecar_data_error(row.key, SidecarDataErrorReason::MissingFile));
			}
			Err(error) => return Err(error),
		};
		let segment = match SecondaryIndexSegment::decode(&bytes) {
			Ok(segment) => segment,
			Err(error) => {
				self.record_sidecar_corruption(row.key, &error);
				return Err(error);
			}
		};
		if segment.catalog_key() != row.key {
			return Err(self.sidecar_data_error(row.key, SidecarDataErrorReason::IdentityMismatch));
		}
		if segment.header.payload_hash != row.payload_hash {
			return Err(self.sidecar_data_error(row.key, SidecarDataErrorReason::PayloadMismatch));
		}
		Ok(Some(segment))
	}

	pub async fn delete_secondary_index_segment(
		&self,
		key: &SecondaryIndexSegmentInfo,
	) -> std::io::Result<bool> {
		let tier_lock = self.tier_publication_lock(key.source_slab_id);
		let _tier_guard = tier_lock.lock().await;
		self.bump_slab_publication_revision(key.source_slab_id)?;
		let (_publication, row) = self.lock_secondary_index_row(key.key(), false).await?;
		let Some(row) = row else {
			return Ok(false);
		};
		// A restored row may retain a format-valid noncanonical relative path.
		// Publication still locks by canonical identity; unlink the stored path.
		let path = secondary_index_sidecar_path(&self.config.dir, &row.segment_path)?;
		let index = self
			.persistent_index
			.as_ref()
			.ok_or_else(|| Error::new(ErrorKind::WouldBlock, "persistent index unavailable"))?;
		let publication = self
			.begin_index_publication(vec![row.key.source_slab_id])
			.await?;
		index
			.apply_with_publication_guard(
				PersistentIndexUpdate {
					delete_secondary_index_segments: vec![row.key],
					..Default::default()
				},
				Some(publication.gate.clone()),
			)
			.await?;
		if !self.other_secondary_index_row_references(&row.key, &row.segment_path)? {
			unlink_local_file(self.file_ops.as_ref(), &path).await?;
		}
		self.secondary_index_segments.remove(&row.key);
		self.remove_secondary_index_source_reference(
			row.key.tenant_id,
			row.key.table_object_id,
			row.key.source_slab_id,
		);
		// Deletion is lifecycle, not failure: removing the durable row re-opens the
		// gap for the completeness gate and returns the slab to backfill candidacy.
		// A failure record here would spend retry budget on an intentional act.
		if let Some(mut tracker) = self
			.secondary_index_coverage
			.get_mut(&secondary_index_coverage_key_from_persistent(&row.key))
		{
			tracker.forget_slab(row.key.source_slab_id);
		}
		publication.complete();
		Ok(true)
	}

	pub async fn gc_secondary_index_segments_for_dropping_index(
		&self,
		tenant_id: TenantId,
		descriptor: &SecondaryIndexDescriptor,
	) -> std::io::Result<usize> {
		let started_at = Instant::now();
		let segments = self.list_secondary_index_segments(
			tenant_id,
			descriptor.table_object_id,
			descriptor.index_object_id,
			descriptor.logical_schema_fingerprint,
		);
		let mut removed = 0usize;
		for info in segments {
			if self
				.retire_secondary_index_segment_for_replaced_slab(&info)
				.await?
			{
				removed = removed.saturating_add(1);
			}
		}
		let coverage_key = SecondaryIndexCoverageKey::from(
			SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor),
		);
		self.secondary_index_coverage.remove(&coverage_key);
		self.secondary_index_declaration_cuts.remove(&coverage_key);
		metrics().set_storage_secondary_index_uncovered_slabs(
			tenant_id,
			descriptor.table_object_id,
			descriptor.index_object_id,
			0,
		);
		metrics().set_storage_secondary_index_coverage_gap_slabs(
			tenant_id,
			descriptor.table_object_id,
			descriptor.index_object_id,
			0,
		);
		metrics().observe_storage_secondary_index_drop_gc_seconds(
			tenant_id,
			descriptor.table_object_id,
			descriptor.index_object_id,
			started_at.elapsed(),
		);
		Ok(removed)
	}

	pub fn list_secondary_index_segments(
		&self,
		tenant_id: TenantId,
		table_object_id: TableObjectId,
		index_object_id: IndexObjectId,
		logical_schema_fingerprint: LogicalSchemaFingerprint,
	) -> Vec<SecondaryIndexSegmentInfo> {
		let mut out = self
			.secondary_index_segments
			.iter()
			.filter_map(|entry| {
				let key = entry.key();
				(key.tenant_id == tenant_id
					&& key.table_object_id == table_object_id
					&& key.index_object_id == index_object_id
					&& key.logical_schema_fingerprint == logical_schema_fingerprint)
					.then(|| SecondaryIndexSegmentInfo::from(entry.value().clone()))
			})
			.collect::<Vec<_>>();
		out.sort_by_key(|info| info.source_slab_id);
		out
	}

	pub(super) fn list_secondary_index_segments_for_source_slab(
		&self,
		source_slab_id: SlabId,
	) -> Vec<SecondaryIndexSegmentInfo> {
		let mut out = self
			.secondary_index_segments
			.iter()
			.filter_map(|entry| {
				(entry.key().source_slab_id == source_slab_id)
					.then(|| SecondaryIndexSegmentInfo::from(entry.value().clone()))
			})
			.collect::<Vec<_>>();
		out.sort_by(|left, right| {
			(left.tenant_id, left.table_object_id, left.index_object_id)
				.cmp(&(
					right.tenant_id,
					right.table_object_id,
					right.index_object_id,
				))
				.then_with(|| {
					left.logical_schema_fingerprint
						.as_bytes()
						.cmp(right.logical_schema_fingerprint.as_bytes())
				})
		});
		out
	}

	pub(super) fn forget_secondary_index_source_slab(
		&self,
		key: SecondaryIndexCoverageKey,
		source_slab_id: SlabId,
	) {
		if let Some(mut tracker) = self.secondary_index_coverage.get_mut(&key) {
			tracker.forget_slab(source_slab_id);
			let uncovered = tracker.uncovered_slabs().count() as u64;
			drop(tracker);
			self.observe_secondary_index_uncovered_slabs(key, uncovered);
		}
	}

	pub(super) async fn retire_secondary_index_segment_for_replaced_slab(
		&self,
		info: &SecondaryIndexSegmentInfo,
	) -> std::io::Result<bool> {
		let tier_lock = self.tier_publication_lock(info.source_slab_id);
		let _tier_guard = tier_lock.lock().await;
		self.retire_secondary_index_segment_for_replaced_slab_locked(info)
			.await
	}

	pub(super) async fn retire_secondary_index_segment_for_replaced_slab_locked(
		&self,
		info: &SecondaryIndexSegmentInfo,
	) -> std::io::Result<bool> {
		self.bump_slab_publication_revision(info.source_slab_id)?;
		let (_publication, row) = self.lock_secondary_index_row(info.key(), false).await?;
		let Some(row) = row else {
			self.forget_secondary_index_source_slab(info.coverage_key(), info.source_slab_id);
			return Ok(false);
		};
		// A restored row may retain a format-valid noncanonical relative path.
		// Publication still locks by canonical identity; unlink the stored path.
		let path = secondary_index_sidecar_path(&self.config.dir, &row.segment_path)?;
		let index = self
			.persistent_index
			.as_ref()
			.ok_or_else(|| Error::new(ErrorKind::WouldBlock, "persistent index unavailable"))?;
		let publication = self
			.begin_index_publication(vec![row.key.source_slab_id])
			.await?;
		index
			.apply_with_publication_guard(
				PersistentIndexUpdate {
					delete_secondary_index_segments: vec![row.key],
					..Default::default()
				},
				Some(publication.gate.clone()),
			)
			.await?;
		if !self.other_secondary_index_row_references(&row.key, &row.segment_path)? {
			unlink_local_file(self.file_ops.as_ref(), &path).await?;
		}
		self.secondary_index_segments.remove(&row.key);
		self.remove_secondary_index_source_reference(
			row.key.tenant_id,
			row.key.table_object_id,
			row.key.source_slab_id,
		);
		self.forget_secondary_index_source_slab(info.coverage_key(), info.source_slab_id);
		publication.complete();
		Ok(true)
	}

	pub(super) fn secondary_index_table_ids_from_plaintext(
		&self,
		source_slab_id: SlabId,
		plaintext: SlabView<'_>,
	) -> std::io::Result<BTreeSet<(TenantId, TableObjectId)>> {
		let mut table_ids = BTreeSet::new();
		for recovered_frame in crate::storage::core::recovered_frames(
			&recover_slab_entries_from_blob_skipping_counters(
				plaintext,
				&self.acknowledged_offsets_in_slab(source_slab_id),
			)?,
		) {
			if !recovered_frame
				.entries()
				.iter()
				.any(|entry| entry.is_arrow_frame)
			{
				continue;
			}
			let frame = extract_record_from_blob(plaintext, recovered_frame.location())?;
			let storage_batch = decode_record_batch(&frame)?;
			for recovered in recovered_frame.entries() {
				if !recovered.is_arrow_frame {
					continue;
				}
				if let Some(table_object_id) = storage_row_table_object_id_at(
					&storage_batch,
					recovered.location.record_row_index,
				)? {
					table_ids.insert((recovered.tenant_id, table_object_id));
				}
			}
		}
		Ok(table_ids)
	}

	pub(super) async fn secondary_index_compaction_descriptors_for_source_slab(
		&self,
		source_slab_id: SlabId,
		context: SecondaryIndexCompactionContext<'_>,
	) -> std::io::Result<Vec<(TenantId, TableSchemaDescriptor, SecondaryIndexDescriptor)>> {
		let plaintext = self
			.secondary_index_source_slab_plaintext_unfenced(source_slab_id)
			.await?;
		self.secondary_index_compaction_descriptors_for_plaintext(
			source_slab_id,
			plaintext.view()?,
			context,
		)
	}

	pub(super) fn secondary_index_compaction_descriptors_for_plaintext(
		&self,
		source_slab_id: SlabId,
		plaintext: SlabView<'_>,
		context: SecondaryIndexCompactionContext<'_>,
	) -> std::io::Result<Vec<(TenantId, TableSchemaDescriptor, SecondaryIndexDescriptor)>> {
		let mut descriptors = Vec::new();
		for (tenant_id, table_object_id) in
			self.secondary_index_table_ids_from_plaintext(source_slab_id, plaintext)?
		{
			for row in context
				.secondary_indexes
				.for_table(tenant_id, table_object_id)
			{
				if !matches!(
					row.state,
					SecondaryIndexState::Building | SecondaryIndexState::Ready
				) {
					continue;
				}
				let Some(table) = context.table_schemas.get(
					tenant_id,
					row.descriptor.table_object_id,
					row.descriptor.table_schema_generation,
				) else {
					continue;
				};
				if row.descriptor.validate_against_table(table).is_ok() {
					descriptors.push((tenant_id, table.clone(), row.descriptor.clone()));
				}
			}
		}
		descriptors.sort_by_key(|(tenant_id, _table, descriptor)| {
			(
				*tenant_id,
				descriptor.table_object_id,
				descriptor.index_object_id,
			)
		});
		descriptors.dedup_by_key(|(tenant_id, _table, descriptor)| {
			(
				*tenant_id,
				descriptor.table_object_id,
				descriptor.index_object_id,
			)
		});
		Ok(descriptors)
	}

	pub(super) async fn reconcile_secondary_index_segments_after_compaction(
		&self,
		old_slab_id: SlabId,
		new_slab_id: Option<SlabId>,
		context: SecondaryIndexCompactionContext<'_>,
		old_descriptors: Vec<(TenantId, TableSchemaDescriptor, SecondaryIndexDescriptor)>,
	) -> std::io::Result<SecondaryIndexReconciliation> {
		let mut retired_keys = HashSet::new();
		let mut retired = 0usize;
		let old_segments = self.list_secondary_index_segments_for_source_slab(old_slab_id);
		for old_info in &old_segments {
			let Some(row) = context
				.secondary_indexes
				.get(old_info.tenant_id, old_info.index_object_id)
			else {
				// A durable segment names the retiring slab but the catalog no longer
				// knows the index. Retiring anyway would strand the sidecar; refuse.
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"secondary index segment names retiring slab {} but its index \
						 is absent from the catalog",
						old_slab_id.get()
					),
				));
			};
			if !matches!(
				row.state,
				SecondaryIndexState::Building | SecondaryIndexState::Ready
			) {
				// Transitional index state: its own lifecycle owns the sidecar right
				// now. Defer retirement rather than racing it.
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"secondary index for retiring slab {} is in a transitional \
						 state; retirement deferred",
						old_slab_id.get()
					),
				));
			}
			self.retire_secondary_index_segment_for_replaced_slab(old_info)
				.await
				.map_err(|err| {
					Error::new(
						err.kind(),
						format!(
							"retire secondary index sidecar for slab {}: {err}",
							old_slab_id.get()
						),
					)
				})?;
			retired = retired.saturating_add(1);
			retired_keys.insert(old_info.coverage_key());
		}
		// Coverage forgets the retiring source only alongside proof: every reachable
		// segment above either retired or errored out of this function.
		let had_old_descriptors = !old_descriptors.is_empty();
		for (tenant_id, _table, descriptor) in old_descriptors {
			let key = SecondaryIndexCoverageKey::from(SecondaryIndexIdentity::from_descriptor(
				tenant_id,
				&descriptor,
			));
			if retired_keys.insert(key) {
				self.forget_secondary_index_source_slab(key, old_slab_id);
			}
		}

		let Some(new_slab_id) = new_slab_id else {
			return Ok(if retired == 0 && !had_old_descriptors {
				SecondaryIndexReconciliation::NothingToReconcile
			} else {
				SecondaryIndexReconciliation::Reconciled {
					retired,
					rebuilt: 0,
				}
			});
		};
		// Enumeration failure is a failure: returning "nothing" here is exactly the
		// silent-skip ambiguity this type exists to collapse.
		let descriptors = self
			.secondary_index_compaction_descriptors_for_source_slab(new_slab_id, context)
			.await
			.map_err(|err| {
				Error::new(
					err.kind(),
					format!(
						"enumerate secondary index descriptors for compacted slab {}: {err}",
						new_slab_id.get()
					),
				)
			})?;

		let mut rebuilt = 0usize;
		let had_rebuild_descriptors = !descriptors.is_empty();
		for (tenant_id, table, descriptor) in descriptors {
			let key = SecondaryIndexCoverageKey::from(SecondaryIndexIdentity::from_descriptor(
				tenant_id,
				&descriptor,
			));
			if retired_keys.insert(key) {
				self.forget_secondary_index_source_slab(key, old_slab_id);
			}
			// Rebuild failures stay non-fatal for RETIREMENT: retirement safety only
			// needs the old references gone. But the resulting uncovered state is
			// permanent absent operator action — uncovered slabs are excluded from
			// backfill candidacy — so the lookup refuses to answer over the gap
			// (`table_lookup_by_index`) rather than silently under-reporting.
			let segment = match self
				.build_secondary_index_segment_for_source_slab(
					tenant_id,
					&table,
					&descriptor,
					new_slab_id,
				)
				.await
			{
				Ok(segment) => segment,
				Err(err) => {
					self.mark_secondary_index_uncovered(
						key,
						new_slab_id,
						SecondaryIndexBackfillError::new(
							secondary_index_backfill_reason_from_io(&err),
							err.to_string(),
						),
					);
					tracing::warn!(
						new_slab_id = new_slab_id.get(),
						index_object_id = ?descriptor.index_object_id,
						error = %err,
						"failed to rebuild secondary index sidecar after compaction"
					);
					continue;
				}
			};
			if let Err(err) = self.persist_secondary_index_segment(&segment).await {
				self.mark_secondary_index_uncovered(
					key,
					new_slab_id,
					SecondaryIndexBackfillError::new(
						SecondaryIndexBackfillErrorReason::PersistFailure,
						err.to_string(),
					),
				);
				tracing::warn!(
					new_slab_id = new_slab_id.get(),
					index_object_id = ?descriptor.index_object_id,
					error = %err,
					"failed to persist rebuilt secondary index sidecar after compaction"
				);
				continue;
			}
			rebuilt = rebuilt.saturating_add(1);
		}
		Ok(
			if retired == 0 && rebuilt == 0 && !had_old_descriptors && !had_rebuild_descriptors {
				SecondaryIndexReconciliation::NothingToReconcile
			} else {
				SecondaryIndexReconciliation::Reconciled { retired, rebuilt }
			},
		)
	}

	pub(super) async fn prepare_lsm_secondary_index_segments_for_compaction(
		&self,
		plan: &CompactionPlan,
		written: &[LsmWrittenOutputRun],
		context: Option<SecondaryIndexCompactionContext<'_>>,
		temp_outputs: bool,
	) -> Result<Option<LsmPreparedSecondaryIndexSegments>, CompactionFailure> {
		let Some(context) = context else {
			return Ok(None);
		};

		let mut old_sidecars = Vec::new();
		let mut old_descriptors = Vec::new();
		for old_slab_id in plan.touched_slabs() {
			for old_info in self.list_secondary_index_segments_for_source_slab(old_slab_id) {
				old_sidecars.push(old_info);
			}
			for (tenant_id, _table, descriptor) in self
				.secondary_index_compaction_descriptors_for_source_slab(old_slab_id, context)
				.await?
			{
				old_descriptors.push((
					old_slab_id,
					SecondaryIndexCoverageKey::from(SecondaryIndexIdentity::from_descriptor(
						tenant_id,
						&descriptor,
					)),
				));
			}
		}

		let mut output_segments = Vec::new();
		for run in written {
			let path = if temp_outputs {
				run.temp_path.clone()
			} else {
				slab_path(&self.config.dir, run.slab_id)
			};
			let plaintext = self.file_ops.read_all(&path).await?;
			// A freshly written local run: dense.
			let plaintext = SlabView::dense(run.slab_id, &plaintext)?;
			for (tenant_id, table, descriptor) in self
				.secondary_index_compaction_descriptors_for_plaintext(
					run.slab_id,
					plaintext,
					context,
				)? {
				let key = SecondaryIndexCoverageKey::from(SecondaryIndexIdentity::from_descriptor(
					tenant_id,
					&descriptor,
				));
				let segment = self.build_secondary_index_segment_unfenced(
					tenant_id,
					&table,
					&descriptor,
					run.slab_id,
					plaintext,
				)?;
				self.verify_lsm_secondary_index_segment_cold_rebuild(
					&segment,
					tenant_id,
					&table,
					&descriptor,
					run.slab_id,
					plaintext,
				)?;
				output_segments.push(LsmPreparedSecondaryIndexSegment {
					key,
					output_slab_id: run.slab_id,
					index_object_id: descriptor.index_object_id,
					segment,
				});
			}
		}

		Ok(Some(LsmPreparedSecondaryIndexSegments {
			old_sidecars,
			old_descriptors,
			output_segments,
		}))
	}

	pub(super) fn verify_lsm_secondary_index_segment_cold_rebuild(
		&self,
		segment: &SecondaryIndexSegment,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		source_slab_id: SlabId,
		plaintext: SlabView<'_>,
	) -> Result<(), CompactionFailure> {
		let cold_rebuild = self.build_secondary_index_segment_unfenced(
			tenant_id,
			table,
			descriptor,
			source_slab_id,
			plaintext,
		)?;
		if &cold_rebuild != segment {
			return Err(CompactionFailure::SidecarDigestMismatch);
		}
		Ok(())
	}

	pub(super) async fn publish_prepared_lsm_secondary_index_segments_locked(
		&self,
		prepared: Option<LsmPreparedSecondaryIndexSegments>,
	) -> usize {
		self.publish_prepared_lsm_secondary_index_segments_inner(prepared, true)
			.await
	}

	async fn publish_prepared_lsm_secondary_index_segments_inner(
		&self,
		prepared: Option<LsmPreparedSecondaryIndexSegments>,
		locks_held: bool,
	) -> usize {
		let Some(prepared) = prepared else {
			return 0;
		};
		let mut coverage_by_slab: BTreeMap<SlabId, (usize, usize)> = BTreeMap::new();

		for old_info in prepared.old_sidecars {
			let retired = if locks_held {
				self.retire_secondary_index_segment_for_replaced_slab_locked(&old_info)
					.await
			} else {
				self.retire_secondary_index_segment_for_replaced_slab(&old_info)
					.await
			};
			if let Err(err) = retired {
				tracing::warn!(
					old_slab_id = old_info.source_slab_id.get(),
					index_object_id = ?old_info.index_object_id,
					error = %err,
					"failed to retire old secondary index sidecar after LSM compaction"
				);
			}
		}
		for (old_slab_id, key) in prepared.old_descriptors {
			self.forget_secondary_index_source_slab(key, old_slab_id);
		}

		let mut rebuilt = 0usize;
		for prepared_segment in prepared.output_segments {
			let coverage = coverage_by_slab
				.entry(prepared_segment.output_slab_id)
				.or_default();
			coverage.0 = coverage.0.saturating_add(1);
			let persisted = if locks_held {
				self.persist_secondary_index_segment_locked(&prepared_segment.segment)
					.await
			} else {
				self.persist_secondary_index_segment(&prepared_segment.segment)
					.await
			};
			if let Err(err) = persisted {
				self.mark_secondary_index_uncovered(
					prepared_segment.key,
					prepared_segment.output_slab_id,
					SecondaryIndexBackfillError::new(
						SecondaryIndexBackfillErrorReason::PersistFailure,
						err.to_string(),
					),
				);
				tracing::warn!(
					output_slab_id = prepared_segment.output_slab_id.get(),
					index_object_id = ?prepared_segment.index_object_id,
					error = %err,
					"failed to persist prepared secondary index sidecar after LSM compaction"
				);
				continue;
			}
			let coverage = coverage_by_slab
				.entry(prepared_segment.output_slab_id)
				.or_default();
			coverage.1 = coverage.1.saturating_add(1);
			rebuilt = rebuilt.saturating_add(1);
		}
		if let Err(error) = self
			.update_lsm_sidecar_coverage_after_publish(coverage_by_slab)
			.await
		{
			tracing::warn!(%error, "LSM sidecar coverage publication remains unresolved");
		}
		rebuilt
	}

	pub(super) async fn update_lsm_sidecar_coverage_after_publish(
		&self,
		coverage_by_slab: BTreeMap<SlabId, (usize, usize)>,
	) -> std::io::Result<()> {
		let updates = coverage_by_slab
			.into_iter()
			.filter_map(|(slab_id, (attempted, succeeded))| {
				if attempted == 0 {
					return None;
				}
				let coverage = if attempted == succeeded {
					crate::storage::SidecarCoverage::Complete
				} else {
					crate::storage::SidecarCoverage::Partial
				};
				Some((slab_id, coverage))
			})
			.collect::<Vec<_>>();
		if updates.is_empty() {
			return Ok(());
		}

		// Prepare without exposing new coverage before its durable update.
		let changes = {
			let manifest = recover_rwlock_read(&self.compaction_manifest, "compaction_manifest");
			updates
				.into_iter()
				.filter_map(|(slab_id, coverage)| {
					let old = manifest.get_run(slab_id)?.clone();
					if !old.state.is_live() || old.sidecar_coverage == coverage {
						return None;
					}
					let mut new = old.clone();
					new.sidecar_coverage = coverage;
					Some((old, new))
				})
				.collect::<Vec<_>>()
		};
		if changes.is_empty() {
			return Ok(());
		}
		let slabs = changes.iter().map(|(_, new)| new.slab_id).collect();
		let publication = self.begin_index_publication(slabs).await?;
		let index = self
			.persistent_index
			.as_ref()
			.ok_or_else(|| Error::new(ErrorKind::WouldBlock, "persistent index unavailable"))?;
		index
			.apply_with_publication_guard(
				PersistentIndexUpdate {
					put_lsm_runs: changes.iter().map(|(_, new)| new.clone()).collect(),
					..Default::default()
				},
				Some(publication.gate.clone()),
			)
			.await?;
		{
			let mut manifest =
				recover_rwlock_write(&self.compaction_manifest, "compaction_manifest");
			if changes
				.iter()
				.any(|(old, _)| manifest.get_run(old.slab_id) != Some(old))
			{
				return Err(Error::new(
					ErrorKind::WouldBlock,
					"LSM coverage changed during publication",
				));
			}
			for (_, new) in changes {
				manifest.insert_live_run(new);
			}
			let snapshot = manifest.snapshot();
			drop(manifest);
			refresh_lsm_level_metrics(&snapshot);
		}
		publication.complete();
		Ok(())
	}

	#[allow(dead_code)]
	pub(super) async fn reconcile_lsm_secondary_index_segments_after_compaction(
		&self,
		plan: &CompactionPlan,
		written: &[LsmWrittenOutputRun],
		context: Option<SecondaryIndexCompactionContext<'_>>,
	) -> usize {
		match self
			.prepare_lsm_secondary_index_segments_for_compaction(plan, written, context, false)
			.await
		{
			Ok(prepared) => {
				self.publish_prepared_lsm_secondary_index_segments_inner(prepared, false)
					.await
			}
			Err(err) => {
				tracing::warn!(
					error = %err,
					"failed to prepare secondary index sidecars after LSM compaction"
				);
				0
			}
		}
	}

	pub(super) async fn secondary_index_source_slabs(&self) -> (SlabId, Vec<SlabId>) {
		let state = self.state.lock().await;
		let active_slab_id = state.active.slab_id();
		let mut historical = state
			.sealed
			.iter()
			.map(|entry| *entry.key())
			.chain(state.tiered.iter().map(|entry| *entry.key()))
			.collect::<Vec<_>>();
		historical.sort_unstable();
		historical.dedup();
		(active_slab_id, historical)
	}

	pub(super) fn slab_rewrite_claim(&self, source_slab_id: SlabId) -> Arc<AsyncRwLock<()>> {
		self.slab_rewrite_claims
			.entry(source_slab_id)
			.or_insert_with(|| Arc::new(AsyncRwLock::new(())))
			.clone()
	}

	pub(super) async fn acquire_slab_rewrite_read_claim(
		&self,
		source_slab_id: SlabId,
	) -> std::io::Result<OwnedRwLockReadGuard<()>> {
		let source_slab_lease = self.slab_rewrite_claim(source_slab_id);
		let guard = source_slab_lease.read_owned().await;
		self.ensure_secondary_index_source_slab_available(source_slab_id)
			.await?;
		Ok(guard)
	}

	/// ADR 0097: take the backfill's read claim, translating a missing source to
	/// `Ok(None)` only for an ENUMERATED candidate.
	///
	/// The provenance is structural - `BackfillSource::Enumerated` holds a candidate
	/// external code cannot construct - because no evidence survives to prove it
	/// otherwise: a retired run's successors are overwritten at `DeletePending` and
	/// the run is removed when the backing is disposed, so at the moment a backfill
	/// finds its source gone, a genuinely superseded slab and one that never existed
	/// look identical in the manifest.
	pub(super) async fn acquire_backfill_read_claim(
		&self,
		source: &BackfillSource<'_>,
	) -> std::io::Result<Option<OwnedRwLockReadGuard<()>>> {
		match self.acquire_slab_rewrite_read_claim(source.slab_id()).await {
			Ok(guard) => Ok(Some(guard)),
			Err(err) if err.kind() == ErrorKind::NotFound && source.may_be_stale() => Ok(None),
			Err(err) => Err(err),
		}
	}

	pub(crate) async fn acquire_slab_rewrite_exclusive_claim(
		&self,
		source_slab_id: SlabId,
	) -> OwnedRwLockWriteGuard<()> {
		self.slab_rewrite_claim(source_slab_id).write_owned().await
	}

	/// ADR 0097: claim one sealed slab and hand back the slab as it is NOW.
	///
	/// Every local maintenance path is handed an `Arc<LocalSlabStore>` chosen before
	/// it waits for ownership. If it waits behind a rewrite, the lock it then takes
	/// is the freed lock of a slab id whose backing has already been replaced, and
	/// scanning the handle it arrived with would read the superseded image. This is
	/// the same pick -> claim -> revalidate rule the LSM plan follows.
	///
	/// `None` means the id is no longer sealed - the job it waited for retired it -
	/// and the caller has nothing left to do for that candidate.
	/// ADR 0111 D2: it is also `None` while an unresolved first tier of this store's owner names
	/// the slab, or while the op index cannot rule one out; the candidate is not retired now.
	pub(super) async fn claim_sealed_slab_for_maintenance(
		&self,
		slab_id: SlabId,
	) -> Option<(MaintenanceClaims, Arc<LocalSlabStore>)> {
		let claims = self.acquire_maintenance_claims(&[slab_id]).await;
		match self
			.admit_sealed_slab_for_maintenance(claims, slab_id)
			.await
		{
			SealedMaintenanceAdmission::Claimed(claims, slab) => Some((claims, slab)),
			SealedMaintenanceAdmission::Deferred(error) => {
				tracing::debug!(
					slab_id = slab_id.get(),
					error = %error,
					"maintenance deferred: the op index could not rule out a first tier"
				);
				None
			}
			SealedMaintenanceAdmission::NotEligible
			| SealedMaintenanceAdmission::FirstTierPending => None,
		}
	}

	/// ADR 0111 D2: RetentionPrune's non-blocking claim. `None` means the slab's rewrite claim is
	/// held (a first tier or another job owns it): the pass skips it before reading.
	pub(super) fn try_claim_sealed_slab_for_maintenance(
		&self,
		slab_id: SlabId,
	) -> Option<MaintenanceClaims> {
		let guard = self.slab_rewrite_claim(slab_id).try_write_owned().ok()?;
		Some(MaintenanceClaims {
			_guards: vec![guard],
			slabs: vec![slab_id],
		})
	}

	/// ADR 0111 D2: the one admission every sealed-maintenance variant takes, under the slab's
	/// claim and before any read or effect (the full-prune path's delete-pending pin and
	/// secondary-index reconciliation included). ADR 0097's revalidation first (no longer sealed,
	/// or a known non-Live run, is `NotEligible`; a missing legacy run stays eligible), then the
	/// first-tier fence: while an unresolved first tier of this store's owner names the slab, no
	/// maintenance retires it. An op index that cannot be read defers (fail closed).
	pub(super) async fn admit_sealed_slab_for_maintenance(
		&self,
		claims: MaintenanceClaims,
		slab_id: SlabId,
	) -> SealedMaintenanceAdmission {
		let current = {
			let state = self.state.lock().await;
			state.sealed.get(&slab_id).map(|slab| slab.value().clone())
		};
		let Some(current) = current else {
			return SealedMaintenanceAdmission::NotEligible;
		};
		// A NON-Live run means a retired source that a replacement deliberately
		// left sealed for stale readers until the delete-pending sweep disposes of
		// it. A missing run is different: defer the legacy adoption until after the
		// caller's physical admission scan, so a malformed source cannot mutate
		// manifest state merely by being inspected.
		{
			let manifest = recover_rwlock_read(&self.compaction_manifest, "compaction_manifest");
			if manifest
				.get_run(slab_id)
				.is_some_and(|run| !run.state.is_live())
			{
				return SealedMaintenanceAdmission::NotEligible;
			}
		}
		match self.first_tier_pending(&[slab_id]).await {
			Ok(false) => SealedMaintenanceAdmission::Claimed(claims, current),
			Ok(true) => {
				tracing::debug!(
					slab_id = slab_id.get(),
					"maintenance deferred: an unresolved first tier names this slab"
				);
				SealedMaintenanceAdmission::FirstTierPending
			}
			Err(error) => SealedMaintenanceAdmission::Deferred(error),
		}
	}

	/// ADR 0111 D1: whether the slab's manifest run is KNOWN non-Live (`Retired` or
	/// `DeletePending`): a source local maintenance already replaced or retired. A missing
	/// legacy run is not known non-Live and stays a first-tier candidate.
	pub(crate) fn sealed_run_known_non_live(&self, slab_id: SlabId) -> bool {
		recover_rwlock_read(&self.compaction_manifest, "compaction_manifest")
			.get_run(slab_id)
			.is_some_and(|run| !run.state.is_live())
	}

	/// ADR 0111 D1: a first tier's non-blocking claim on its source, held from before it reads
	/// the slab through its proposal and apply. `None` means another job owns the slab.
	pub(crate) fn try_claim_first_tier_source(&self, slab_id: SlabId) -> Option<FirstTierClaim> {
		Some(FirstTierClaim {
			slab_id,
			_guard: self.slab_rewrite_claim(slab_id).try_write_owned().ok()?,
		})
	}

	/// ADR 0111 D1: re-validate a first-tier source under its claim, before anything is read
	/// or uploaded (a listing is only a hint): sealed, quiescent and not tiered; its run not
	/// known non-Live; and no unresolved first tier of this owner already naming it (an
	/// earlier attempt cancelled before it recorded its cleanup marker included). A refusal
	/// has read and uploaded nothing.
	pub(crate) async fn admit_first_tier_source(
		&self,
		claim: &FirstTierClaim,
		slab_id: SlabId,
	) -> std::io::Result<()> {
		if claim.slab_id != slab_id {
			return Err(Error::new(
				ErrorKind::InvalidInput,
				"a first-tier claim names another slab",
			));
		}
		{
			let state = self.state.lock().await;
			if state.tiered.contains_key(&slab_id)
				|| !state
					.sealed
					.get(&slab_id)
					.is_some_and(|slab| slab.manager_appends_quiescent())
			{
				return Err(Error::new(
					ErrorKind::WouldBlock,
					"slab is not a quiescent sealed tier candidate",
				));
			}
		}
		if self.sealed_run_known_non_live(slab_id) {
			return Err(Error::new(ErrorKind::WouldBlock, FirstTierSourceRetired));
		}
		if self.first_tier_pending(&[slab_id]).await? {
			return Err(Error::new(ErrorKind::WouldBlock, FirstTierAlreadyPending));
		}
		Ok(())
	}

	/// ADR 0111 D5: whether an unresolved first tier of this store's current owner names one of
	/// `slabs`. A store with no persistent op index, or not bound to a control node, has no
	/// first-tier producer (a first tier needs both), so nothing can be pending. A bound store
	/// whose owner cannot be read is an error, never a silent "no".
	pub(super) async fn first_tier_pending(&self, slabs: &[SlabId]) -> std::io::Result<bool> {
		let Some(index) = self.persistent_index.as_deref() else {
			return Ok(false);
		};
		if slabs.is_empty() || !self.control_node_bound() {
			return Ok(false);
		}
		let owner = self.owner_ref()?;
		#[cfg(test)]
		FIRST_TIER_READS.with(|reads| reads.set(reads.get() + 1));
		index.first_tier_row_names(owner, slabs.to_vec()).await
	}

	/// Test-only: how many op-index first-tier reads this thread has started.
	#[cfg(test)]
	pub(crate) fn first_tier_reads_for_test() -> u64 {
		FIRST_TIER_READS.with(std::cell::Cell::get)
	}

	/// ADR 0097: take the exclusive rewrite claim on EVERY slab a maintenance job
	/// will touch, before it reads any of them, and hold the guards for the whole
	/// job.
	///
	/// The claims are per-slab, so jobs over disjoint slabs stay concurrent; a
	/// global maintenance lock would serialize maintenance that never conflicts.
	/// The set is sorted and deduped INTERNALLY - the caller's order is not relied
	/// upon - so two jobs contending for an overlapping set cannot deadlock by
	/// taking the same pair in opposite orders, and a job cannot hang against
	/// itself by naming one slab twice on a non-reentrant lock.
	///
	/// Holding a claim and then discovering the slab is gone is NOT what this
	/// prevents; it prevents the rewrite that makes it go. A job must still
	/// revalidate after acquisition - both its plan and any slab handle it picked
	/// up beforehand - because both were chosen before the claims were held.
	pub(super) async fn acquire_maintenance_claims(&self, slabs: &[SlabId]) -> MaintenanceClaims {
		// Sorted and deduped HERE rather than required of the caller: the ordering
		// is what prevents two jobs with overlapping sets from taking the same pair
		// in opposite orders, and asserting it would leave a release build to
		// deadlock. Deduping matters on its own - these locks are not reentrant, so
		// claiming one slab twice in a single job would hang it against itself.
		let mut ordered = slabs.to_vec();
		ordered.sort_unstable();
		ordered.dedup();
		let mut guards = Vec::with_capacity(ordered.len());
		for slab_id in &ordered {
			guards.push(self.acquire_slab_rewrite_exclusive_claim(*slab_id).await);
		}
		MaintenanceClaims {
			_guards: guards,
			slabs: ordered,
		}
	}

	pub(super) async fn ensure_secondary_index_source_slab_available(
		&self,
		source_slab_id: SlabId,
	) -> std::io::Result<()> {
		let state = self.state.lock().await;
		if state.active.slab_id() == source_slab_id {
			return Err(Error::new(
				ErrorKind::InvalidInput,
				"secondary index backfill source slab is still active",
			));
		}
		if state.sealed.contains_key(&source_slab_id) || state.tiered.contains_key(&source_slab_id)
		{
			return Ok(());
		}
		Err(Error::new(
			ErrorKind::NotFound,
			format!("secondary index backfill source slab {source_slab_id} not found"),
		))
	}

	pub(super) async fn build_secondary_index_segment_for_source_slab(
		&self,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		source_slab_id: SlabId,
	) -> std::io::Result<SecondaryIndexSegment> {
		let plaintext = self
			.secondary_index_source_slab_plaintext(source_slab_id)
			.await?;
		self.build_secondary_index_segment_from_plaintext(
			tenant_id,
			table,
			descriptor,
			source_slab_id,
			plaintext.view()?,
		)
	}

	pub(super) fn build_secondary_index_segment_from_plaintext(
		&self,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		source_slab_id: SlabId,
		plaintext: SlabView<'_>,
	) -> std::io::Result<SecondaryIndexSegment> {
		self.require_tier_authority_ready()?;
		self.build_secondary_index_segment_unfenced(
			tenant_id,
			table,
			descriptor,
			source_slab_id,
			plaintext,
		)
	}

	/// For a caller holding its own authority: a live install checked readiness on entry,
	/// and a recovered one is why this store is fenced.
	pub(super) fn build_secondary_index_segment_unfenced(
		&self,
		tenant_id: TenantId,
		table: &TableSchemaDescriptor,
		descriptor: &SecondaryIndexDescriptor,
		source_slab_id: SlabId,
		plaintext: SlabView<'_>,
	) -> std::io::Result<SecondaryIndexSegment> {
		let identity = SecondaryIndexIdentity::from_descriptor(tenant_id, descriptor);
		let mut index_entries = Vec::new();
		for recovered_frame in crate::storage::core::recovered_frames(
			&recover_slab_entries_from_blob_skipping_counters(
				plaintext,
				&self.acknowledged_offsets_in_slab(source_slab_id),
			)?,
		) {
			let wanted = |recovered: &crate::storage::core::RecoveredSlabEntry| {
				recovered.tenant_id == tenant_id
					&& !recovered.location.is_tombstone
					&& recovered.is_arrow_frame
			};
			if !recovered_frame.entries().iter().any(wanted) {
				continue;
			}
			let frame = extract_record_from_blob(plaintext, recovered_frame.location())?;
			let storage_batch = decode_record_batch(&frame)?;
			for recovered in recovered_frame.entries().iter().copied() {
				if !wanted(&recovered) {
					continue;
				}
				let stored_table_object_id = storage_row_table_object_id_at(
					&storage_batch,
					recovered.location.record_row_index,
				)?;
				let materialized = match materialize_record_location_batch(
					&storage_batch,
					recovered.location.record_row_index,
				) {
					Ok(batch) if batch.num_rows() == 1 => batch,
					Ok(_) => continue,
					Err(err) => return Err(err),
				};
				let routing_locality = self.recovered_entry_routing_locality(&recovered);
				if !descriptor_matches_tiered_row(
					table,
					tenant_id,
					recovered.key_identity,
					routing_locality,
					stored_table_object_id,
					&materialized,
				)? {
					continue;
				}
				let Some(encoded_key) = encode_secondary_index_key(&materialized, 0, descriptor)?
				else {
					continue;
				};
				index_entries.push(SecondaryIndexEntry {
					encoded_key,
					row_key_id: recovered.key_identity,
					row_hlc: recovered.location.hlc,
					record_location: RecordLocation {
						is_tombstone: false,
						..recovered.location
					},
				});
			}
		}
		SecondaryIndexSegment::build(
			identity,
			source_slab_id,
			descriptor.table_schema_generation,
			descriptor.key.arrow_type_tag,
			index_entries,
		)
	}

	pub(super) async fn secondary_index_source_slab_plaintext(
		&self,
		source_slab_id: SlabId,
	) -> std::io::Result<TieredPlaintext> {
		self.require_tier_authority_ready()?;
		self.secondary_index_source_slab_plaintext_unfenced(source_slab_id)
			.await
	}

	/// The source slab's bytes with their layout: a tiered slab's published
	/// object, or a sealed slab's dense local file.
	async fn secondary_index_source_slab_plaintext_unfenced(
		&self,
		source_slab_id: SlabId,
	) -> std::io::Result<TieredPlaintext> {
		let tier_pointer = {
			let state = self.state.lock().await;
			if state.active.slab_id() == source_slab_id {
				return Err(Error::new(
					ErrorKind::InvalidInput,
					"secondary index backfill source slab is still active",
				));
			}
			if state.sealed.contains_key(&source_slab_id) {
				None
			} else if let Some(pointer) = state.tiered.get(&source_slab_id) {
				Some(pointer.clone())
			} else {
				return Err(Error::new(
					ErrorKind::NotFound,
					format!("secondary index backfill source slab {source_slab_id} not found"),
				));
			}
		};
		if let Some(pointer) = tier_pointer {
			self.tiered_plaintext_from_l2(&pointer).await
		} else {
			// Sealed and claimed by this caller, whose exclusions hold it still: the file is
			// its bytes, and `read_sealed_raw`'s readiness is what recovery is restoring.
			let bytes = self
				.file_ops
				.read_all(&slab_path(&self.config.dir, source_slab_id))
				.await?;
			let layout = TierObjectLayout::dense(source_slab_id, &bytes)?;
			Ok(TieredPlaintext {
				bytes,
				layout,
				record_offsets: self.acknowledged_offsets_in_slab(source_slab_id),
			})
		}
	}

	pub(super) fn mark_secondary_index_covered(
		&self,
		key: SecondaryIndexCoverageKey,
		source_slab_id: SlabId,
	) {
		let mut tracker = self
			.secondary_index_coverage
			.entry(key)
			.or_insert_with(|| SecondaryIndexCoverageTracker::new(key));
		tracker.mark_covered(source_slab_id);
		let uncovered = tracker.uncovered_slabs().count() as u64;
		drop(tracker);
		self.observe_secondary_index_uncovered_slabs(key, uncovered);
	}

	pub(super) fn mark_secondary_index_uncovered(
		&self,
		key: SecondaryIndexCoverageKey,
		source_slab_id: SlabId,
		error: SecondaryIndexBackfillError,
	) {
		let mut tracker = self
			.secondary_index_coverage
			.entry(key)
			.or_insert_with(|| SecondaryIndexCoverageTracker::new(key));
		tracker.mark_uncovered(source_slab_id, error);
		let uncovered = tracker.uncovered_slabs().count() as u64;
		drop(tracker);
		self.observe_secondary_index_uncovered_slabs(key, uncovered);
	}

	pub(super) fn observe_secondary_index_uncovered_slabs(
		&self,
		key: SecondaryIndexCoverageKey,
		uncovered: u64,
	) {
		metrics().set_storage_secondary_index_uncovered_slabs(
			key.tenant_id,
			key.table_object_id,
			key.index_object_id,
			uncovered,
		);
	}
}
