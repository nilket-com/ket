//! Logical version identity, by record class.
//!
//! An ordinary row version is named by `(tenant, key, hlc)`; a counter
//! tentative by `(tenant, key, hlc, origin)`. Byte-identical copies are the
//! version. A different payload under the same identity is a conflict: a
//! producer refuses it, recovery records every conflicting copy so reads refuse
//! it, and rewrites never prune or merge it. Persisted carriers of a physical
//! location (secondary-index segments) are resolved by identity, never by the
//! saved offset.
use super::tiered_io::TieredRowRefreshPlan;
use super::*;

/// The payload a producer is about to publish at an existing identity.
pub(super) enum IncomingVersion<'a> {
	/// A single-record frame.
	Record(&'a [u8]),
	/// One row of a multi-row frame.
	Row { batch: &'a RecordBatch, row: usize },
	/// A counter tentative, identified with its origin.
	Counter { value: u64, origin: NodeId },
}

/// Whether row `left_row` of `left` and row `right_row` of `right` carry the
/// same uniquely named columns and equal row values, independent of column order.
pub(super) fn same_row(
	left: &RecordBatch,
	left_row: usize,
	right: &RecordBatch,
	right_row: usize,
) -> bool {
	if left_row >= left.num_rows() || right_row >= right.num_rows() {
		return false;
	}
	let left_schema = left.schema();
	let right_schema = right.schema();
	let left_fields = left_schema
		.fields()
		.iter()
		.map(|field| field.name())
		.collect::<std::collections::BTreeSet<_>>();
	let right_fields = right_schema
		.fields()
		.iter()
		.map(|field| field.name())
		.collect::<std::collections::BTreeSet<_>>();
	if left_fields != right_fields
		|| left_fields.len() != left.num_columns()
		|| right_fields.len() != right.num_columns()
	{
		return false;
	}
	right_schema
		.fields()
		.iter()
		.enumerate()
		.all(|(index, field)| {
			left.column_by_name(field.name()).is_some_and(|stored| {
				stored.data_type() == field.data_type()
					&& stored.slice(left_row, 1).as_ref()
						== right.column(index).slice(right_row, 1).as_ref()
			})
		})
}

impl SlabManager {
	/// A rewrite keeps every copy of a conflicting version.
	pub(super) fn keep_conflicting_versions(
		&self,
		records: &mut [super::compaction::CompactionRecord],
	) {
		for record in records.iter_mut() {
			if record.reclaim && self.conflicted_locations.contains(&record.old_location) {
				record.reclaim = false;
			}
		}
	}

	/// ADR 0699 S4: from now on, keep every stored version through rewrites.
	/// Set once at startup in ParentDecisions and never cleared: no rewrite may
	/// drop a stored version until S5's certified survivor rule exists.
	/// Lossless moves continue.
	pub(crate) fn contain_version_reclamation(&self) {
		self.versions_contained
			.store(true, std::sync::atomic::Ordering::Release);
	}

	pub(crate) fn versions_contained(&self) -> bool {
		self.versions_contained
			.load(std::sync::atomic::Ordering::Acquire)
	}

	/// Under containment no record of a rewrite is reclaimed, so a tombstone,
	/// retention or prune rewrite drops nothing.
	pub(super) fn keep_contained_versions(
		&self,
		records: &mut [super::compaction::CompactionRecord],
	) {
		if self.versions_contained() {
			for record in records.iter_mut() {
				record.reclaim = false;
			}
		}
	}

	/// ADR 0699 S4: every indexed location of the version `(tenant, key, hlc)`,
	/// read for a reader that selected the version itself. Its routing
	/// locality is the reader's to derive from the version's own bytes.
	pub(crate) fn version_locations(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
	) -> std::io::Result<Vec<RecordLocation>> {
		let locations = self.same_hlc_locations(tenant_id, key_identity, hlc)?;
		let slabs: Vec<_> = locations.iter().map(|location| location.slab_id).collect();
		self.require_tier_read_scope(&slabs)?;
		Ok(locations)
	}

	/// Test-only: the key's current routing locality, one per key.
	#[cfg(test)]
	pub(crate) fn routing_locality_for_test(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
	) -> Option<Locality> {
		self.key_localities
			.get(&(tenant_id, key_identity))
			.map(|entry| *entry.value())
	}

	/// Test-only: list one more location for `(tenant, key)`, first or last among its copies,
	/// as an index that names a copy the ordinary write path would never store. The read path
	/// is untouched: the listed location is resolved, pinned and read like any other.
	#[cfg(test)]
	pub(crate) fn list_location_for_test(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		location: RecordLocation,
		first: bool,
	) {
		let mut chain = self.key_index.entry((tenant_id, key_identity)).or_default();
		if first {
			chain.insert(0, location);
		} else {
			chain.push(location);
		}
	}

	/// Test-only: drop every indexed location of one version, as a store that
	/// lost it.
	#[cfg(test)]
	pub(crate) fn forget_version_for_test(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
	) {
		if let Some(mut chain) = self.key_index.get_mut(&(tenant_id, key_identity)) {
			chain.retain(|location| location.hlc != hlc);
		}
	}

	/// Every indexed location of `(tenant, key)` at exactly `hlc`.
	pub(super) fn same_hlc_locations(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
	) -> std::io::Result<Vec<RecordLocation>> {
		self.require_tier_authority_ready()?;
		Ok(self.same_hlc_locations_admitted(tenant_id, key_identity, hlc))
	}

	/// The locations themselves, once an authority admission has admitted the read.
	fn same_hlc_locations_admitted(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
	) -> Vec<RecordLocation> {
		self.key_index
			.get(&(tenant_id, key_identity))
			.map(|chain| {
				chain
					.iter()
					.filter(|location| location.hlc == hlc)
					.copied()
					.collect()
			})
			.unwrap_or_default()
	}

	/// Refuse a payload that differs from an indexed version with the same
	/// identity. Returns how many same-HLC locations were checked, for the
	/// re-check at index time.
	pub(super) async fn refuse_conflicting_version(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
		incoming: IncomingVersion<'_>,
	) -> std::io::Result<usize> {
		#[cfg(test)]
		self.raise_fence_at_version_check_for_test();
		// Every caller runs this ahead of its append's first effect.
		self.require_tier_authority_ready()
			.map_err(|cause| self.refused_before_effects(cause))?;
		let candidates = self
			.same_hlc_locations(tenant_id, key_identity, hlc)
			.map_err(|cause| self.refused_before_effects(cause))?;
		for candidate in &candidates {
			let stored = self.read(*candidate).await.map_err(|error| {
				let fenced = stale_location(&error)
					.is_some_and(|stale| matches!(stale.reason, StaleLocationReason::Fenced));
				if fenced {
					self.refused_before_effects(error)
				} else {
					error
				}
			})?;
			let same = match &incoming {
				IncomingVersion::Counter { value, origin } => {
					match super::super::counter::decode_origin_frame(&stored) {
						// Another origin is another counter version.
						Ok((stored_value, stored_origin)) if stored_origin == *origin => {
							stored_value == *value
						}
						Ok(_) => true,
						Err(_) => false,
					}
				}
				IncomingVersion::Record(bytes) => stored.as_slice() == *bytes,
				IncomingVersion::Row { batch, row } => match decode_record_batch(&stored) {
					Ok(stored_batch) => same_row(
						&stored_batch,
						candidate.record_row_index.get() as usize,
						batch,
						*row,
					),
					Err(_) => false,
				},
			};
			if !same {
				metrics().observe_storage_version_conflict_refused();
				return Err(stale_location_error(
					candidate.slab_id,
					StaleLocationReason::ConflictingVersion,
				));
			}
		}
		Ok(candidates.len())
	}

	/// Index an appended version, unless a same-HLC location appeared after the
	/// producer's check: under the key's guard, the number of same-HLC
	/// locations must still equal what the check compared against.
	pub(super) fn index_checked_version(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		routing_locality: Locality,
		location: RecordLocation,
		checked_same_hlc: usize,
	) -> std::io::Result<()> {
		let mut raced = false;
		self.key_index
			.entry((tenant_id, key_identity))
			.and_modify(|versions| {
				let same_hlc = versions
					.iter()
					.filter(|stored| stored.hlc == location.hlc)
					.count();
				if same_hlc > checked_same_hlc {
					raced = true;
				} else {
					insert_version_sorted(versions, location);
				}
			})
			.or_insert_with(|| vec![location]);
		if raced {
			metrics().observe_storage_version_conflict_refused();
			return Err(stale_location_error(
				location.slab_id,
				StaleLocationReason::ConflictingVersion,
			));
		}
		self.insert_locality_membership_with_locality(tenant_id, key_identity, routing_locality);
		Ok(())
	}

	/// At open: compare every group of same-HLC copies by class identity and
	/// record each copy of a conflicting identity. Rebuilt at every open from
	/// slab bytes and tiered rows, so nothing is persisted. An unreadable copy
	/// leaves the identity unresolved; it is never omitted from the comparison.
	pub(super) fn version_conflict_groups_for_recovery(&self) -> Vec<Vec<RecordLocation>> {
		self.key_index
			.iter()
			.flat_map(|entry| {
				let mut by_hlc: BTreeMap<HybridTimestamp, Vec<RecordLocation>> = BTreeMap::new();
				for location in entry.value() {
					by_hlc.entry(location.hlc).or_default().push(*location);
				}
				by_hlc
					.into_values()
					.filter(|group| group.len() > 1)
					.collect::<Vec<_>>()
			})
			.collect::<Vec<_>>()
	}

	pub(super) async fn recover_version_conflicts(&self) -> std::io::Result<()> {
		for group in self.version_conflict_groups_for_recovery() {
			let mut payloads = Vec::with_capacity(group.len());
			for location in &group {
				match self.read_recovery_frame(*location).await {
					Ok((header, bytes)) => payloads.push((*location, header, bytes)),
					Err(error) if error.kind() == ErrorKind::Unsupported => return Err(error),
					Err(_) => {
						return Err(stale_location_error(
							location.slab_id,
							StaleLocationReason::AmbiguousVersion,
						));
					}
				}
			}
			self.record_recovered_version_conflicts(&group, payloads)?;
		}
		Ok(())
	}

	pub(super) fn record_recovered_version_conflicts(
		&self,
		group: &[RecordLocation],
		payloads: Vec<(RecordLocation, SlabRecordHeader, Vec<u8>)>,
	) -> std::io::Result<()> {
		// Class is part of the version's meaning, not a namespace that
		// permits two meanings at one (tenant, key, HLC). Once classes
		// agree, only a counter's origin divides that identity further.
		if let Some((_, first, _)) = payloads.first()
			&& payloads
				.iter()
				.any(|(_, header, _)| header.record_class != first.record_class)
		{
			metrics().observe_storage_version_conflict_recovered(group.len() as u64);
			for location in group {
				self.conflicted_locations.insert(*location);
			}
			return Ok(());
		}
		// Group by class identity: counter tentatives by origin, everything
		// else by the triple alone.
		let mut identities: BTreeMap<Option<u32>, Vec<(RecordLocation, Vec<u8>)>> = BTreeMap::new();
		for (location, header, bytes) in payloads {
			let origin = match header.record_class {
				crate::schema::record_class::STANDARD => None,
				crate::schema::record_class::COUNTER_TENTATIVE_V2 => {
					Some(super::super::counter::decode_origin_frame(&bytes)?.1.id)
				}
				_ => {
					return Err(Error::new(
						ErrorKind::InvalidData,
						"an indexed version has a non-version record class",
					));
				}
			};
			identities
				.entry(origin)
				.or_default()
				.push((location, bytes));
		}
		for copies in identities.into_values() {
			let Some((first_location, first)) = copies.first() else {
				continue;
			};
			let first_batch = decode_record_batch(first).ok();
			let conflicting = copies.iter().skip(1).any(|(location, bytes)| {
				match (&first_batch, decode_record_batch(bytes).ok()) {
					(Some(first_batch), Some(batch)) => !same_row(
						&batch,
						location.record_row_index.get() as usize,
						first_batch,
						first_location.record_row_index.get() as usize,
					),
					_ => bytes != first,
				}
			});
			if conflicting {
				metrics().observe_storage_version_conflict_recovered(copies.len() as u64);
				for (location, _) in &copies {
					self.conflicted_locations.insert(*location);
				}
			}
		}
		Ok(())
	}

	/// The current location of a persisted carrier's version: resolved by
	/// `(tenant, key, hlc)` against the key's chain. The saved location is used
	/// only to name the slab in a refusal.
	pub(crate) fn resolve_logical_version(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
		saved: RecordLocation,
	) -> std::io::Result<RecordLocation> {
		self.require_tier_authority_ready()?;
		let candidates = self.same_hlc_locations(tenant_id, key_identity, hlc)?;
		let Some(current) = candidates.last().copied() else {
			return Err(stale_location_error(
				saved.slab_id,
				StaleLocationReason::VersionGone,
			));
		};
		if candidates
			.iter()
			.any(|location| self.conflicted_locations.contains(location))
		{
			return Err(stale_location_error(
				saved.slab_id,
				StaleLocationReason::ConflictingVersion,
			));
		}
		Ok(current)
	}

	/// Resolve secondary-index lookup rows to their versions' current locations.
	pub(crate) fn resolve_secondary_index_rows(
		&self,
		tenant_id: TenantId,
		rows: &[crate::storage::SecondaryIndexLookupRow],
	) -> std::io::Result<Vec<crate::storage::SecondaryIndexLookupRow>> {
		self.require_tier_authority_ready()?;
		rows.iter()
			.map(|row| {
				let mut resolved = row.clone();
				resolved.record_location = self.resolve_logical_version(
					tenant_id,
					row.row_key_id,
					row.row_hlc,
					row.record_location,
				)?;
				Ok(resolved)
			})
			.collect()
	}

	/// Persist a tier pointer with its row delta in one transaction, publish
	/// the next generation history with the pointer, and relocate the index.
	/// The caller holds the slab's tier publication lock.
	pub(super) async fn publish_tier_generation(
		&self,
		pointer: &TieredSlabPointer,
		plan: &TieredRowRefreshPlan,
		last_control_log_index: Option<u64>,
		authority_epoch: u64,
	) -> std::io::Result<()> {
		let _cleanup_guard = self.cleanup_claim(pointer.slab_id).lock_owned().await;
		if let Some(error) = self.tier_authority.integrity_error() {
			return Err(error);
		}
		let _scope = self.lsm_intent_scope_gate.read().await;
		let touched = plan
			.old_rows
			.iter()
			.chain(&plan.new_rows)
			.cloned()
			.collect::<Vec<_>>();
		let own_dirty = self
			.pending_index_publications
			.iter()
			.any(|entry| entry.key().0 == pointer.slab_id);
		if self.index_authority_unavailable.load(Ordering::Acquire)
			|| own_dirty
			|| self
				.check_tier_publication_lsm_scope(pointer.slab_id, &touched)
				.await
				.is_err()
		{
			return Err(Error::new(
				ErrorKind::WouldBlock,
				StaleLocation {
					slab_id: pointer.slab_id,
					reason: StaleLocationReason::Fenced,
				},
			));
		}
		let (current, base) = {
			let state = self.state.lock().await;
			(
				state
					.tier_layouts
					.get(&pointer.slab_id)
					.map(|layout| layout.value().clone()),
				self.tier_publication_base(&state, pointer.slab_id),
			)
		};
		// Verification republishes committed authority; it resolves no
		// proposal, so it never uses a proposer token.
		let (next, _) = self.build_observed_tier_layout(
			&current.unwrap_or_default(),
			pointer,
			&base,
			plan,
			false,
		)?;
		let next = Arc::new(next);
		// Every covered allocation of the row refresh happens before the durable
		// boundary; after it the refresh only applies.
		let prepared = self
			.prepare_tiered_row_refresh(plan)
			.map_err(|error| self.observed_publication_error(pointer.slab_id, error))?;
		let (delete_records, put_records) = plan
			.try_copy_rows(pointer.slab_id)
			.map_err(|error| self.observed_publication_error(pointer.slab_id, error))?;
		self.bump_slab_publication_revision(pointer.slab_id)?;
		let publication = self.begin_index_publication(vec![pointer.slab_id]).await?;
		if !self.tier_authority.current(authority_epoch) {
			publication.complete();
			return Err(stale_location_error(
				pointer.slab_id,
				StaleLocationReason::Fenced,
			));
		}
		let index = self
			.persistent_index
			.as_ref()
			.ok_or_else(|| Error::new(ErrorKind::WouldBlock, "persistent index unavailable"))?;
		index
			.apply_with_publication_guard(
				PersistentIndexUpdate {
					put_tiered_slabs: vec![pointer.clone()],
					tier_republication_index: last_control_log_index,
					delete_records,
					put_records,
					retained_charge: plan.scratch.retain(),
					last_control_log_index,
					..Default::default()
				},
				Some(publication.gate.clone()),
			)
			.await?;
		{
			let state = self.state.lock().await;
			state.install_tiered(&self.tier_budget, pointer.slab_id, pointer.clone());
			state.install_tier_layout(&self.tier_budget, pointer.slab_id, next);
		}
		// The durable transaction succeeded. Mirror it under the publication
		// gate even if newer authority invalidated this verification flight.
		self.apply_prepared_tiered_row_refresh(plan, prepared, false)
			.await;
		// These mirrors are bounded by the committed index; they cannot
		// clear authority from a newer snapshot while this flight finishes.
		if let Some(index) = last_control_log_index {
			self.tier_authority
				.cancel_snapshot_retirement_before_control(pointer.slab_id, index);
			if self.require_cleanup_authority().is_ok() {
				self.note_tier_republished(pointer.slab_id, &pointer.l2_uri, index);
			}
		}
		publication.complete();
		if !self.tier_authority.current(authority_epoch) {
			return Err(stale_location_error(
				pointer.slab_id,
				StaleLocationReason::Fenced,
			));
		}
		Ok(())
	}
}

/// ADR 0090: placement resolution helpers that live outside the storage-engine
/// trait surface.
impl SlabManager {
	/// ADR 0090: the placement authority for one row version. Durable carriers
	/// that predate placement — the V1 secondary-index segment format — decode
	/// their locations as raw-locality, so a reader holding such a location
	/// must resolve the version's true placement from the key chain rather
	/// than trusting the segment's reconstruction.
	pub(crate) fn version_placement_at(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
	) -> std::io::Result<Option<(PlacementSemantics, Option<crate::schema::PartitionId>)>> {
		self.require_tier_authority_ready()?;
		let Some(versions) = self.key_index.get(&(tenant_id, key_identity)) else {
			return Ok(None);
		};
		Ok(versions
			.value()
			.iter()
			.find(|location| location.hlc == hlc)
			.map(|location| (location.placement, location.partition)))
	}
}

impl SlabManager {
	/// Idempotent migration ingest (Plan 019).
	///
	/// Distinct from [`StorageEngine::append`] so the correctness
	/// boundary for lazy migration lives at a dedicated API rather
	/// than piggybacking on the hot write path:
	///
	/// * **Fast path** — if a version with the same
	///   `(key_identity, hlc)`
	///   already exists locally, read its frame, blake3 it, and
	///   compare to `payload_hash`. A match is a no-op and returns
	///   [`MigrationIngestOutcome::Duplicate`]. A mismatch is a
	///   fatal invariant violation: two nodes claim different bytes
	///   for the same MVCC slot, which would make MVCC history
	///   non-deterministic if silently accepted.
	/// * **Slow path** — otherwise append the frame through the
	///   same slab machinery the hot write path uses and return
	///   [`MigrationIngestOutcome::Inserted`]. The append is indexed only
	///   if no same-HLC version appeared after the check, as for every
	///   producer.
	///
	/// The `migration_id` argument is currently only used for
	/// diagnostic framing in the mismatch error — retained so the
	/// signature stays stable once the migration registry and
	/// sweeper surfaces wire it through.
	pub async fn append_migration(
		&self,
		migration_id: u64,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
		payload_hash: [u8; 32],
		frame: &[u8],
	) -> std::io::Result<MigrationIngestOutcome> {
		self.require_tier_authority_ready()?;
		self.append_migration_with_locality(
			migration_id,
			tenant_id,
			key_identity,
			Locality::from(key_identity),
			hlc,
			payload_hash,
			frame,
		)
		.await
	}

	/// Idempotent migration ingest for records whose routing
	/// locality is not the identity projection. Table-spread rows
	/// use this path so range migration preserves their table arc
	/// placement across replica-set movement.
	pub async fn append_migration_with_locality(
		&self,
		migration_id: u64,
		tenant_id: TenantId,
		key_identity: Identity,
		routing_locality: Locality,
		hlc: HybridTimestamp,
		payload_hash: [u8; 32],
		frame: &[u8],
	) -> std::io::Result<MigrationIngestOutcome> {
		self.require_tier_authority_ready()?;
		self.counter_unsupported.insert((tenant_id, key_identity));
		self.counter_eligible.refuse(
			&(tenant_id, key_identity),
			super::counter::CounterVisibilityError::Unsupported,
		);
		// Fast-path collision check before touching disk: walk the
		// key's existing version chain under a short-lived read
		// guard and look for an exact HLC match. DashMap's read
		// guard is cheap and the chain is O(versions-per-key),
		// which is bounded by retention.
		// Every same-HLC location is compared, not only the first: the version
		// is a duplicate only if each existing copy is byte-identical.
		let existing = self.same_hlc_locations(tenant_id, key_identity, hlc)?;
		let mut stored_hash = payload_hash;
		for location in &existing {
			let stored = self.read(*location).await?;
			let hash = crate::hash::content::digest(&stored);
			if hash != payload_hash {
				stored_hash = hash;
				break;
			}
		}
		if let Some(location) = existing.first().copied() {
			if stored_hash == payload_hash {
				self.insert_locality_membership_with_locality(
					tenant_id,
					key_identity,
					routing_locality,
				);
				let publication = self.begin_index_publication(vec![location.slab_id]).await?;
				self.persist_record_row_strict(
					tenant_id,
					key_identity,
					routing_locality,
					location,
					&publication,
				)
				.await?;
				publication.complete();
				return Ok(MigrationIngestOutcome::Duplicate(location));
			}
			// Different bytes claim the same MVCC slot. Refuse
			// loudly — accepting either side would make historical
			// reads depend on which replica answered the pull.
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"append_migration payload_hash mismatch: migration_id={migration_id} \
                     key_identity={key_identity} hlc={hlc:?} stored_hash={stored_hash:?} \
                     incoming_hash={payload_hash:?}"
				),
			));
		}
		#[cfg(test)]
		self.migration_after_same_hlc_check_pause_point().await;

		if let Some(entries) = storage_multirow_index_entries_from_frame(frame)? {
			let Some(requested_entry) = entries
				.iter()
				.find(|entry| entry.key_identity == key_identity && entry.row_hlc == hlc)
				.copied()
			else {
				return Err(Error::new(
					ErrorKind::InvalidData,
					"multi-row migration frame does not contain the requested row identity/HLC",
				));
			};
			if requested_entry.routing_locality != routing_locality {
				return Err(Error::new(
					ErrorKind::InvalidData,
					"multi-row migration frame routing locality mismatch",
				));
			}
			let base_location = self
				.append_durable_multirow_with_locality(tenant_id, frame, &entries)
				.await?;
			return Ok(MigrationIngestOutcome::Inserted(RecordLocation {
				hlc: requested_entry.row_hlc,
				record_row_index: requested_entry.record_row_index,
				is_tombstone: requested_entry.is_tombstone,
				..base_location
			}));
		}

		// No prior version at this exact HLC — append to the same
		// slab machinery as hot writes, but publish the caller's
		// routing locality instead of deriving it from identity.
		let (slab, location, _append_guard) = self
			.append_on_target(tenant_id, key_identity, hlc, frame)
			.await?;
		let publication = self.begin_index_publication(vec![location.slab_id]).await?;
		if let Err(err) = self
			.persist_record_row_strict(
				tenant_id,
				key_identity,
				routing_locality,
				location,
				&publication,
			)
			.await
		{
			slab.rollback_index_entry(tenant_id, key_identity, location);
			return Err(err);
		}
		// The same-HLC check above ran before the append awaited: a version
		// published at this slot since then is a conflict, as for any producer.
		if let Err(err) = self.index_checked_version(
			tenant_id,
			key_identity,
			routing_locality,
			location,
			existing.len(),
		) {
			slab.rollback_index_entry(tenant_id, key_identity, location);
			return Err(err);
		}
		publication.complete();
		Ok(MigrationIngestOutcome::Inserted(location))
	}
}

/// Tests: the whole frames that `rows_at_locations` read and decoded for one row each, at the stores
/// a test watches. A store that no test watches is not counted.
#[cfg(test)]
pub(crate) mod whole_frames {
	use std::collections::HashMap;
	use std::path::{Path, PathBuf};
	use std::sync::Mutex;

	/// For a watched store: frames read and decoded, and the rows those frames held.
	static WATCHED: Mutex<Option<HashMap<PathBuf, (u64, u64)>>> = Mutex::new(None);

	/// Counts at `store` from zero, from now on.
	pub(crate) fn watch(store: &Path) {
		WATCHED
			.lock()
			.unwrap()
			.get_or_insert_with(HashMap::new)
			.insert(store.to_path_buf(), (0, 0));
	}

	/// What was counted at `store`, which is watched no longer.
	pub(crate) fn taken(store: &Path) -> (u64, u64) {
		WATCHED
			.lock()
			.unwrap()
			.as_mut()
			.and_then(|watched| watched.remove(store))
			.expect("the store is watched")
	}

	pub(super) fn count(store: &Path, rows: usize) {
		if let Some(watched) = WATCHED.lock().unwrap().as_mut()
			&& let Some((frames, held)) = watched.get_mut(store)
		{
			*frames += 1;
			*held += rows as u64;
		}
	}
}

impl SlabManager {
	/// ADR 0699 S3b: every stored copy of the version `(tenant, key, hlc)`, as
	/// the one-row batch its frame holds at its record index. Read through the
	/// same location read the conflict check uses; a frame that does not decode
	/// or lacks the row is an error, never an absent copy.
	pub(crate) async fn stored_rows_at_version(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
		tails: Option<&QueryTails>,
	) -> std::io::Result<Vec<RecordBatch>> {
		let locations = self.same_hlc_locations(tenant_id, key_identity, hlc)?;
		self.rows_at_locations(locations, tails).await
	}

	/// ADR 0126 D3: `stored_rows_at_version` for a holder's own child. Its location-list admission
	/// waits out a sole log-indexed retirement fence until `wait`'s end, then lists the locations
	/// and runs the same reads; every other answer is today's.
	pub(crate) async fn stored_rows_at_version_for_holder(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
		wait: super::tier_authority::RetirementWait,
	) -> std::io::Result<Vec<RecordBatch>> {
		self.holder_location_admission_waiting(wait).await?;
		let locations = self.same_hlc_locations_admitted(tenant_id, key_identity, hlc);
		self.rows_at_locations(locations, None).await
	}

	/// ADR 0166. Admit and list once, in manifest order. Unlike version_locations,
	/// the verifier does not add a tier read scope check to list admission.
	pub(crate) async fn verifier_locations(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		hlc: HybridTimestamp,
		wait: super::tier_authority::RetirementWait,
	) -> std::io::Result<Vec<RecordLocation>> {
		if wait == super::tier_authority::RetirementWait::NONE {
			return self.same_hlc_locations(tenant_id, key_identity, hlc);
		}
		self.holder_location_admission_waiting(wait).await?;
		Ok(self.same_hlc_locations_admitted(tenant_id, key_identity, hlc))
	}

	/// Wendelon ADR 0128: a verification call's frame set, charged to this node's allowance.
	pub(crate) fn verifier_frames(&self) -> super::lsm_driver::FrameReuse {
		super::lsm_driver::FrameReuse::charged(
			super::lsm_driver::VERIFIER_FRAME_ENTRIES,
			self.verifier_frames.clone(),
		)
	}

	/// Wendelon ADR 0128: the node's verification frame allowance.
	#[cfg(test)]
	pub(crate) fn verifier_frame_allowance(&self) -> &Arc<super::lsm_driver::FrameAllowance> {
		&self.verifier_frames
	}

	/// Each location's one-row batch, read and decoded.
	async fn rows_at_locations(
		&self,
		locations: Vec<RecordLocation>,
		tails: Option<&QueryTails>,
	) -> std::io::Result<Vec<RecordBatch>> {
		let mut rows = Vec::new();
		for location in locations {
			let stored = self.read_reusing(location, tails).await?;
			let batch = decode_record_batch(&stored)?;
			#[cfg(test)]
			whole_frames::count(self.data_dir(), batch.num_rows());
			let row = location.record_row_index.get() as usize;
			if row >= batch.num_rows() {
				return Err(Error::new(
					ErrorKind::InvalidData,
					"a stored version's record index is outside its frame",
				));
			}
			rows.push(batch.slice(row, 1));
		}
		Ok(rows)
	}
}

impl SlabManager {
	/// Certified content evidence (Codex 01a20599 and 01a205cd): every given copy, each version's
	/// copies being its indexed locations as the caller listed them (`version_locations`, scope
	/// checked), read with one physical frame shared at a time ([`super::lsm_driver::FrameReuse`]).
	/// Copies are visited in location order, so a frame's copies meet its one read and decode.
	/// `each(version, copy, location, row)` sees every copy's own location and one-row slice and
	/// keeps only what it returns; the slice (and the frame buffers it shares) is released when it
	/// returns. Each copy is read exactly as [`SlabManager::stored_rows_at_version`] reads it, and
	/// the call is `None` where that would fail.
	pub(crate) async fn stored_copies_reusing_frames<T>(
		&self,
		versions: &[Vec<RecordLocation>],
		each: impl FnMut(usize, usize, RecordLocation, &RecordBatch) -> T,
	) -> (Option<Vec<Vec<T>>>, super::lsm_driver::FrameReuseStats) {
		let (copies, stats) = self
			.stored_copies_reusing_frames_until(versions, || Ok(()), each)
			.await;
		(copies.ok(), stats)
	}

	/// [`Self::stored_copies_reusing_frames`] for a pass that can be stopped: `look` is asked
	/// before every copy, so before every frame that is read, and its `Err` ends the call there.
	/// The two ends are told apart: a stop is the pass's, a copy that could not be read is not
	/// an answer about any version (the reader goes in location order and keeps no error).
	pub(crate) async fn stored_copies_reusing_frames_until<T>(
		&self,
		versions: &[Vec<RecordLocation>],
		mut look: impl FnMut() -> Result<(), crate::storage::index::certified_base::Stopped>,
		mut each: impl FnMut(usize, usize, RecordLocation, &RecordBatch) -> T,
	) -> (
		Result<Vec<Vec<T>>, CopiesNotRead>,
		super::lsm_driver::FrameReuseStats,
	) {
		let mut reuse = super::lsm_driver::FrameReuse::default();
		let mut work: Vec<(RecordLocation, usize, usize)> =
			Vec::with_capacity(versions.iter().map(Vec::len).sum());
		let mut out: Vec<Vec<Option<T>>> = Vec::with_capacity(versions.len());
		for (version, locations) in versions.iter().enumerate() {
			out.push(locations.iter().map(|_| None).collect());
			work.extend(
				locations
					.iter()
					.enumerate()
					.map(|(copy, location)| (*location, version, copy)),
			);
		}
		reuse.stats.scratch_bytes = (work.capacity()
			* std::mem::size_of::<(RecordLocation, usize, usize)>()
			+ out.capacity() * std::mem::size_of::<Vec<Option<T>>>()
			+ out
				.iter()
				.map(|copies| copies.capacity() * std::mem::size_of::<Option<T>>())
				.sum::<usize>()) as u64;
		work.sort_by_key(|(location, version, copy)| {
			(
				location.slab_id,
				location.offset,
				location.record_row_index.get(),
				*version,
				*copy,
			)
		});
		for (location, version, copy) in work {
			if look().is_err() {
				return (Err(CopiesNotRead::Stopped), reuse.stats);
			}
			#[cfg(test)]
			if stale_once::taken(self.data_dir()) {
				return (Err(CopiesNotRead::Unreadable), reuse.stats);
			}
			match self.stored_row_reusing_frame(location, &mut reuse).await {
				Ok(row) => out[version][copy] = Some(each(version, copy, location, &row)),
				Err(_) => return (Err(CopiesNotRead::Unreadable), reuse.stats),
			}
		}
		let copies = out
			.into_iter()
			.map(|copies| {
				copies
					.into_iter()
					.map(|copy| copy.expect("every listed copy was visited"))
					.collect()
			})
			.collect();
		(Ok(copies), reuse.stats)
	}
}

/// Why [`SlabManager::stored_copies_reusing_frames_until`] has no copies to give.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CopiesNotRead {
	/// The pass was stopped.
	Stopped,
	/// A copy could not be read. Which one, and why, the reader does not say.
	Unreadable,
}

/// Tests: the next copy the stopping reader comes to at a store is not readable, once, as a
/// location that went stale between its listing and its read.
#[cfg(test)]
pub(crate) mod stale_once {
	use std::path::{Path, PathBuf};
	use std::sync::Mutex;

	static ARMED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

	pub(crate) fn arm(store: &Path) {
		ARMED.lock().unwrap().push(store.to_path_buf());
	}

	/// Whether an armed one is still waiting at `store`.
	pub(crate) fn waits(store: &Path) -> bool {
		ARMED.lock().unwrap().iter().any(|armed| armed == store)
	}

	pub(super) fn taken(store: &Path) -> bool {
		let mut armed = ARMED.lock().unwrap();
		match armed.iter().position(|armed| armed == store) {
			Some(at) => {
				armed.remove(at);
				true
			}
			None => false,
		}
	}
}
