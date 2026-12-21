//! Read-side certification followed by a constant-size root flip.

use super::*;
use redb::ReadableTableMetadata;

pub(crate) struct VerifiedStage {
	// Keeping the owned guard in the database job also covers cancellation of
	// the caller while redb is committing the flip.
	guard: std::sync::Arc<StagedSlotGuard>,
	revision: u64,
}

impl PersistentLocalIndex {
	/// Close admission at the certificate's cut before reading the intent stripe
	/// set. The staged-slot guard held by `verified` serializes activations.
	pub(crate) async fn raise_cut_barrier(
		&self,
		_verified: &VerifiedStage,
		activation: &Activation,
	) -> std::io::Result<CutBarrier> {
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

	pub(crate) async fn preverify_activation(
		&self,
		activation: &Activation,
	) -> std::io::Result<Result<VerifiedStage, ActivateRefusal>> {
		let guard = self.lock_staged_slot().await;
		let activation = activation.clone();
		#[cfg(test)]
		let pause = self.base_verify_pause.lock().unwrap().take();
		#[cfg(test)]
		let peak = self.base_verify_peak_buffer_rows.clone();
		let result = self
			.db
			.run(move |db| {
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
				let matches = meta.staged.as_ref().is_some_and(|staged| {
					staged.gid == activation.gid
						&& staged.target_digest == activation.target_digest
						&& staged.predecessor_gid == activation.predecessor_gid
						&& staged.chunks == activation.chunks
				}) && meta.active_gid == activation.predecessor_gid;
				if !matches {
					return Ok(Err(ActivateRefusal::NoMatchingCandidate));
				}
				let progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let revision = progress
					.get("stage_revision")
					.map_err(redb_to_io)?
					.map(|value| value.value())
					.unwrap_or(0);
				let staged = read_staged_table(&tx, BASE_STAGED_TABLE)?;
				let mut chunks = crate::consensus::decisions::generations::ChunkAccumulator::new();
				let mut first_decode_error = None;
				#[cfg(test)]
				let (fault, mut at) = (
					staged_scan_faults::take(db, staged_scan_faults::Scan::Check),
					0,
				);
				for row in staged.iter().map_err(redb_to_io)? {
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
				let aged = read_staged_table(&tx, BASE_AGED_STAGED_TABLE)?;
				let mut aged_hash = blake3::Hasher::new_derive_key("wendelon aged evidence v1");
				let mut aged_count = 0u64;
				for row in aged.iter().map_err(redb_to_io)? {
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
				Ok(Ok(revision))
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
		Ok(result.map(|revision| VerifiedStage { guard, revision }))
	}

	pub(crate) async fn activate_verified(
		&self,
		activation: Activation,
		barrier: CutBarrier,
		fence: crate::network::data_server::child_writes::ProducerFence,
		verified: VerifiedStage,
	) -> std::io::Result<Result<(), ActivateRefusal>> {
		if (barrier.gid(), barrier.t()) != (activation.gid, activation.t)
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
				let matches = meta.staged.as_ref().is_some_and(|staged| {
					staged.gid == activation.gid
						&& staged.target_digest == activation.target_digest
						&& staged.predecessor_gid == activation.predecessor_gid
						&& staged.chunks == activation.chunks
				}) && meta.active_gid == activation.predecessor_gid;
				if !matches {
					return Ok(Err(ActivateRefusal::NoMatchingCandidate));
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
				if tx
					.list_tables()
					.map_err(redb_to_io)?
					.any(|t| t.name() == BASE_ACTIVE_TABLE.name())
				{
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
