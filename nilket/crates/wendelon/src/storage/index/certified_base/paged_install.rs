//! Read-side certification followed by a constant-size root flip.

use super::*;
use redb::ReadableTableMetadata;

pub(crate) struct VerifiedStage {
	// Keeping the owned guard in the database job also covers cancellation of
	// the caller while redb is committing the flip.
	guard: std::sync::Arc<StagedSlotGuard>,
	revision: u64,
	meta: BaseMeta,
	t: u64,
}

impl StagedCandidate {
	fn matches_activation(&self, activation: &Activation) -> bool {
		self.gid == activation.gid
			&& self.target_digest == activation.target_digest
			&& self.predecessor_gid == activation.predecessor_gid
			&& self.chunks == activation.chunks
	}
}

impl PublishedStage {
	pub(super) fn covers(&self, candidate: &StagedCandidate, revision: u64, t: u64) -> bool {
		revision != u64::MAX
			&& self.revision == revision
			&& self.t == t
			&& &self.candidate == candidate
	}
}

impl PersistentLocalIndex {
	/// Close admission at the certificate's cut before reading the intent stripe
	/// set. The staged-slot guard held by `verified` serializes activations.
	pub(crate) async fn raise_cut_barrier(
		&self,
		verified: &VerifiedStage,
		activation: &Activation,
	) -> std::io::Result<CutBarrier> {
		if !verified.guard.belongs_to(self)
			|| verified.t != activation.t
			|| !verified
				.meta
				.staged
				.as_ref()
				.is_some_and(|s| s.matches_activation(activation))
		{
			return Err(Error::new(ErrorKind::InvalidData, "wrong verified stage"));
		}
		let _write = self.write_lock.lock().await;
		let mut state = self.activation_cut_barrier.lock().unwrap();
		if state.is_some() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"activation cut barrier already raised",
			));
		}
		*state = Some((activation.gid, activation.t));
		Ok(CutBarrier {
			state: self.activation_cut_barrier.clone(),
			gid: activation.gid,
			t: activation.t,
		})
	}

	pub(crate) async fn closed_intent_stripes(
		&self,
		barrier: &CutBarrier,
		stripes: usize,
	) -> std::io::Result<ClosedIntentStripes> {
		if !std::sync::Arc::ptr_eq(&barrier.state, &self.activation_cut_barrier)
			|| *self.activation_cut_barrier.lock().unwrap() != Some((barrier.gid(), barrier.t()))
		{
			return Err(Error::new(
				ErrorKind::InvalidData,
				"activation cut barrier lost",
			));
		}
		let mask = self
			.validated_intent_stripes_through(barrier.t(), stripes)
			.await?;
		Ok(ClosedIntentStripes {
			gid: barrier.gid(),
			t: barrier.t(),
			state: barrier.state.clone(),
			mask,
		})
	}

	#[cfg(test)]
	pub(crate) async fn preverify_activation(
		&self,
		activation: &Activation,
	) -> std::io::Result<Result<VerifiedStage, ActivateRefusal>> {
		self.verify_stage(activation, None, PassStop::never()).await
	}

	/// The committed activation's verification for a test, which nothing stops.
	#[cfg(test)]
	pub(crate) async fn preverify_committed(
		&self,
		activation: &Activation,
		oldest_visible: Option<HybridTimestamp>,
		validated: bool,
	) -> std::io::Result<Result<VerifiedStage, ActivateRefusal>> {
		self.preverify_committed_until(activation, oldest_visible, validated, &PassStop::never())
			.await
	}

	/// Verifies the staged candidate against the committed certificate; `Stopped` once `stop`
	/// is seen while the staged rows are read.
	pub(crate) async fn preverify_committed_until(
		&self,
		activation: &Activation,
		oldest_visible: Option<HybridTimestamp>,
		validated: bool,
		stop: &PassStop,
	) -> std::io::Result<Result<VerifiedStage, ActivateRefusal>> {
		self.verify_stage(activation, Some((oldest_visible, validated)), stop.clone())
			.await
	}

	async fn verify_stage(
		&self,
		activation: &Activation,
		certificate: Option<(Option<HybridTimestamp>, bool)>,
		stop: PassStop,
	) -> std::io::Result<Result<VerifiedStage, ActivateRefusal>> {
		let guard = self.lock_staged_slot().await;
		// One use, including refusal, cancellation, or a later failed flip.
		let published = guard.take_proof();
		let t = activation.t;
		let snapshot_guard = guard.clone();
		let activation = activation.clone();
		#[cfg(test)]
		let pause = self.base_verify_pause.lock().unwrap().take();
		#[cfg(test)]
		let peak = self.base_verify_peak_buffer_rows.clone();
		#[cfg(test)]
		let visits = self.dc345_visits.clone();
		let result = self
			.db
			.run(move |db| {
				let _slot = snapshot_guard;
				let tx = db.begin_read().map_err(redb_to_io)?;
				let meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let meta = read_meta(&meta_table)?;
				// Check the active root's type before the short rename transaction.
				// redb's rename operates on table names and cannot validate its schema.
				match tx.open_table(BASE_ACTIVE_TABLE) {
					Ok(_) => {}
					Err(redb::TableError::TableDoesNotExist(_)) if meta.active_gid == 0 => {}
					Err(error) => return Err(redb_to_io(error)),
				}
				let Some(candidate) = meta.staged.as_ref() else {
					return Ok(Err(ActivateRefusal::NoMatchingCandidate));
				};
				if !candidate.matches_activation(&activation)
					|| meta.active_gid != activation.predecessor_gid
					|| certificate.is_some_and(|(oldest, _)| candidate.oldest_visible != oldest)
				{
					return Ok(Err(ActivateRefusal::NoMatchingCandidate));
				}
				match tx.open_table(RECLAIM_PROGRESS_TABLE) {
					Ok(progress) => {
						if progress.get("pending_gid").map_err(redb_to_io)?.is_some() {
							return Err(Error::new(
								ErrorKind::WouldBlock,
								"previous base reclaim is pending",
							));
						}
					}
					Err(redb::TableError::TableDoesNotExist(_)) => {}
					Err(error) => return Err(redb_to_io(error)),
				}
				let progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let revision = progress
					.get("stage_revision")
					.map_err(redb_to_io)?
					.map(|value| value.value())
					.unwrap_or(0);
				let staged = read_staged_table(&tx, BASE_STAGED_TABLE)?;
				let aged = read_staged_table(&tx, BASE_AGED_STAGED_TABLE)?;
				let eligible = matches!(certificate, Some((_, true)));
				#[cfg(test)]
				let eligible = eligible && !staged_scan_faults::armed(db);
				if eligible && let Some(proof) = published {
					if proof.t != t {
						return Ok(Err(ActivateRefusal::NoMatchingCandidate));
					}
					if proof.covers(candidate, revision, t) {
						return Ok(Ok((revision, meta)));
					}
				}
				let mut chunks = crate::consensus::decisions::generations::ChunkAccumulator::new();
				let mut first_decode_error = None;
				#[cfg(test)]
				let (fault, mut at) = (
					staged_scan_faults::take(db, staged_scan_faults::Scan::Check),
					0,
				);
				// The stop ends this pass also after a decode error was seen: nothing is installed
				// either way, and a stopped pass reports nothing about the rows.
				for row in stop.computed(Pass::VerifyStage, staged.iter().map_err(redb_to_io)?) {
					let Ok(row) = row else {
						return Ok(Err(ActivateRefusal::Stopped));
					};
					#[cfg(test)]
					visits[2].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
					let row = row.map_err(redb_to_io);
					#[cfg(test)]
					let row = staged_scan_faults::inject(
						row,
						fault,
						staged_scan_faults::Scan::Check,
						&mut at,
					);
					let (_, value) = row?;
					#[cfg(test)]
					if at == 1 {
						if let Some(pause) = &pause {
							pause.pause();
						}
					}
					if first_decode_error.is_none() {
						match decode_entry(value.value()) {
							Ok(entry) => {
								chunks.add(entry.chunk(), &entry.preimage());
								#[cfg(test)]
								peak.fetch_max(1, std::sync::atomic::Ordering::Relaxed);
							}
							Err(error) => first_decode_error = Some(error),
						}
					}
				}
				if let Some(error) = first_decode_error {
					return Err(error);
				}
				if chunks.finish() != activation.chunks {
					return Ok(Err(ActivateRefusal::StagedRowsMismatch));
				}
				let mut aged_hash = blake3::Hasher::new_derive_key("wendelon aged evidence v1");
				let mut aged_count = 0u64;
				for row in stop.computed(Pass::VerifyStage, aged.iter().map_err(redb_to_io)?) {
					let Ok(row) = row else {
						return Ok(Err(ActivateRefusal::Stopped));
					};
					#[cfg(test)]
					visits[3].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
					let (key, value) = row.map_err(redb_to_io)?;
					let entry = decode_entry(value.value())?;
					aged_hash.update(key.value());
					aged_hash.update(&entry.row_digest);
					aged_hash.update(&[u8::from(entry.tombstone)]);
					aged_count += 1;
				}
				let aged_ok = match meta.staged.as_ref().and_then(|staged| staged.aged) {
					None => aged_count == 0,
					Some(expected) => {
						AgedEvidence {
							count: aged_count,
							digest: *aged_hash.finalize().as_bytes(),
						} == expected
					}
				};
				if !aged_ok {
					return Ok(Err(ActivateRefusal::AgedEvidenceMismatch));
				}
				// The former copy scan's storage fault remains an independent, read-only
				// guard. It must fail before any root can be changed.
				#[cfg(test)]
				{
					let (fault, mut at) = (
						staged_scan_faults::take(db, staged_scan_faults::Scan::Copy),
						0,
					);
					if fault.is_some() {
						for row in staged.iter().map_err(redb_to_io)? {
							let row = row.map_err(redb_to_io);
							staged_scan_faults::inject(
								row,
								fault,
								staged_scan_faults::Scan::Copy,
								&mut at,
							)?;
						}
					}
				}
				Ok(Ok((revision, meta)))
			})
			.await?;
		#[cfg(test)]
		if result.is_ok() {
			let pause = { self.base_install_pause.lock().unwrap().take() };
			if let Some(pause) = pause {
				tokio::task::spawn_blocking(move || pause.pause())
					.await
					.unwrap();
			}
		}
		Ok(result.map(|(revision, meta)| VerifiedStage {
			guard,
			revision,
			meta,
			t,
		}))
	}

	pub(crate) async fn activate_verified(
		&self,
		activation: Activation,
		barrier: CutBarrier,
		fence: crate::network::data_server::child_writes::ProducerFence,
		verified: VerifiedStage,
	) -> std::io::Result<Result<(), ActivateRefusal>> {
		if !verified.guard.belongs_to(self)
			|| verified.t != activation.t
			|| (barrier.gid(), barrier.t()) != (activation.gid, activation.t)
			|| !std::sync::Arc::ptr_eq(&barrier.state, &self.activation_cut_barrier)
			|| *self.activation_cut_barrier.lock().unwrap() != Some((activation.gid, activation.t))
			|| !fence.matches_cut(activation.gid, activation.t, &self.activation_cut_barrier)
		{
			return Err(Error::new(
				ErrorKind::InvalidData,
				"activation fence does not match cut",
			));
		}
		let _write = self.write_lock.lock().await;
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		let result = self
			.db
			.run(move |db| {
				let _slot = verified.guard;
				let _barrier = barrier;
				let _fence = fence;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let mut meta = read_meta(&meta_table)?;
				let revision = tx
					.open_table(STAGE_PROGRESS_TABLE)
					.map_err(redb_to_io)?
					.get("stage_revision")
					.map_err(redb_to_io)?
					.map(|value| value.value())
					.unwrap_or(0);
				if revision != verified.revision {
					return Ok(Err(ActivateRefusal::StagedRowsMismatch));
				}
				if meta != verified.meta
					|| meta.active_gid != activation.predecessor_gid
					|| !meta
						.staged
						.as_ref()
						.is_some_and(|s| s.matches_activation(&activation))
				{
					return Ok(Err(ActivateRefusal::NoMatchingCandidate));
				}
				// Write-side opens can create missing tables. Require existence
				// as well as type before a name-only redb rename.
				let mut base = false;
				let mut aged = false;
				let mut active = false;
				for table in tx.list_tables().map_err(redb_to_io)? {
					base |= table.name() == BASE_STAGED_TABLE.name();
					aged |= table.name() == BASE_AGED_STAGED_TABLE.name();
					active |= table.name() == BASE_ACTIVE_TABLE.name();
				}
				if !base || !aged || (!active && meta.active_gid != 0) {
					return Err(Error::new(ErrorKind::InvalidData, "missing base root"));
				}
				guarded_stage_table(&tx, &_slot, BASE_STAGED_TABLE)?;
				guarded_stage_table(&tx, &_slot, BASE_AGED_STAGED_TABLE)?;
				if active {
					tx.open_table(BASE_ACTIVE_TABLE).map_err(redb_to_io)?;
				}
				if tx
					.open_table(RECLAIM_PROGRESS_TABLE)
					.map_err(redb_to_io)?
					.get("pending_gid")
					.map_err(redb_to_io)?
					.is_some()
				{
					return Err(Error::new(
						ErrorKind::WouldBlock,
						"previous base reclaim is pending",
					));
				}
				let old_gid = meta.active_gid;
				if tx
					.list_tables()
					.map_err(redb_to_io)?
					.any(|t| t.name() == PARKED_BASE_TABLE.name())
				{
					let parked = tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
					if !parked.is_empty().map_err(redb_to_io)? {
						return Err(Error::new(
							ErrorKind::InvalidData,
							"parked base without pending marker",
						));
					}
					drop(parked);
					tx.delete_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				}
				if active {
					tx.rename_table(BASE_ACTIVE_TABLE, PARKED_BASE_TABLE)
						.map_err(redb_to_io)?;
				} else {
					tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				}
				guarded_stage_rename(&tx, &_slot, BASE_STAGED_TABLE, BASE_ACTIVE_TABLE)?;
				meta.active_gid = activation.gid;
				meta.active_chunks = activation.chunks;
				meta.staged = None;
				let meta_bytes = encode(&meta)?;
				meta_table
					.insert(BASE_META_KEY, meta_bytes.as_slice())
					.map_err(redb_to_io)?;
				write_cut(
					&mut meta_table,
					InstalledCut {
						gid: activation.gid,
						t: activation.t,
					},
				)?;
				drop(meta_table);
				let mut stage_progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				stage_progress
					.insert("stage_revision", revision.saturating_add(1))
					.map_err(redb_to_io)?;
				drop(stage_progress);
				let mut progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				progress
					.insert("pending_gid", old_gid)
					.map_err(redb_to_io)?;
				progress.insert("cut", activation.t).map_err(redb_to_io)?;
				progress.insert("cursor_rows", 0).map_err(redb_to_io)?;
				progress.insert("page_number", 0).map_err(redb_to_io)?;
				progress.insert("phase", 0).map_err(redb_to_io)?;
				progress
					.insert("intent_byte_offset", 0)
					.map_err(redb_to_io)?;
				drop(progress);
				tx.commit().map_err(redb_to_io)?;
				#[cfg(test)]
				{
					let mut record = WriteTxRecord::new("activate", true);
					record.insert(BASE_META_KEY.as_bytes(), &meta_bytes);
					record.insert(
						BASE_CUT_KEY.as_bytes(),
						&encode(&InstalledCut {
							gid: activation.gid,
							t: activation.t,
						})?,
					);
					record.insert(
						"stage_revision".as_bytes(),
						&revision.saturating_add(1).to_le_bytes(),
					);
					for (key, value) in [
						("pending_gid", old_gid),
						("cut", activation.t),
						("cursor_rows", 0),
						("page_number", 0),
						("phase", 0),
						("intent_byte_offset", 0),
					] {
						record.insert(key.as_bytes(), &value.to_le_bytes());
					}
					budget.record(record);
				}
				Ok(Ok(()))
			})
			.await?;
		drop(_write);
		if let Err(refusal) = result {
			return Ok(Err(refusal));
		}
		#[cfg(test)]
		if self
			.stop_install_after_flip_for_test
			.swap(false, std::sync::atomic::Ordering::SeqCst)
		{
			return Err(Error::new(
				ErrorKind::Interrupted,
				"install stopped after root flip",
			));
		}
		self.reclaim_base_burst(RECLAIM_BURST_PAGES).await?;
		Ok(Ok(()))
	}
}
