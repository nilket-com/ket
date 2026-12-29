//! Bounded, resumable staging for the next certified base.

use super::*;
use crate::storage::sweeper::cpu_bound_off_the_runtime_worker;
use redb::ReadableTableMetadata;

const STAGE_OBSOLETE_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("base_stage_obsolete_v2");
const AGED_PROVISIONAL_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("base_aged_provisional_v2");
const AGED_OBSOLETE_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("base_aged_obsolete_v2");
const PROVISIONAL_CANDIDATE_KEY: &str = "provisional_candidate";
const STAGE_CURSOR_KEY: &str = "cursor_rows";
const STAGE_PAGE_KEY: &str = "page_number";
const STAGE_REVISION_KEY: &str = "stage_revision";
const PAGE_ROW_LIMIT: usize = 2_048;
const PAGE_BYTE_LIMIT: usize = 512 * 1_024;

/// What a stage checks of its rows before its first page: the entries in key order with no key
/// twice, the aged rows in debt-key order with no key twice and equal to the candidate's aged
/// evidence, and on a restage the entries' sums. Rows that arrive in order, as a build hands them
/// over, are not sorted: a sort is one library call and cannot look at the stop.
fn ordered_before_stage(
	stop: &PassStop,
	candidate: &StagedCandidate,
	entries: &mut [BaseEntry],
	aged: &mut [BaseEntry],
	restage: bool,
) -> Result<(), StageRefusal> {
	let stopped = |Stopped| StageRefusal::Stopped;
	if twice_after_order(stop, entries, BaseEntry::key).map_err(stopped)? {
		return Err(StageRefusal::DuplicateKey);
	}
	if twice_after_order(stop, aged, aged_key).map_err(stopped)?
		|| match candidate.aged {
			None => !aged.is_empty(),
			Some(expected) => {
				aged_evidence_until(stop, Pass::StageOrder, aged).map_err(stopped)? != expected
			}
		} {
		return Err(StageRefusal::Conflicting);
	}
	if restage
		&& chunk_sums_until(stop.computed(Pass::StageOrder, entries.iter())).map_err(stopped)?
			!= candidate.chunks
	{
		return Err(StageRefusal::Conflicting);
	}
	Ok(())
}

/// How rows stand in the order of their keys.
#[derive(PartialEq, Eq)]
enum KeyOrder {
	/// Every key is above the one before it: in order, and no key twice.
	Strict,
	/// No key is below the one before it, and two neighbours have one key.
	Twice,
	/// A key is below the one before it.
	Unordered,
}

/// One question for the order and the duplicate scan: how `rows` stand in key order.
fn key_order<K: Ord>(
	stop: &PassStop,
	rows: &[BaseEntry],
	key: impl Fn(&BaseEntry) -> K,
) -> Result<KeyOrder, Stopped> {
	let mut twice = false;
	for pair in stop.computed(Pass::StageOrder, rows.windows(2)) {
		let pair = pair?;
		match key(&pair[0]).cmp(&key(&pair[1])) {
			std::cmp::Ordering::Less => {}
			std::cmp::Ordering::Equal => twice = true,
			std::cmp::Ordering::Greater => return Ok(KeyOrder::Unordered),
		}
	}
	Ok(if twice {
		KeyOrder::Twice
	} else {
		KeyOrder::Strict
	})
}

/// Puts `rows` in key order and says whether a key is there twice. Rows already in order are
/// asked once and not sorted; rows out of order are sorted and asked again.
fn twice_after_order<K: Ord>(
	stop: &PassStop,
	rows: &mut [BaseEntry],
	key: impl Fn(&BaseEntry) -> K + Copy,
) -> Result<bool, Stopped> {
	Ok(match key_order(stop, rows, key)? {
		KeyOrder::Strict => false,
		KeyOrder::Twice => true,
		KeyOrder::Unordered => {
			rows.sort_unstable_by_key(key);
			key_order(stop, rows, key)? == KeyOrder::Twice
		}
	})
}

fn table_exists(tx: &redb::WriteTransaction, name: &str) -> std::io::Result<bool> {
	Ok(tx
		.list_tables()
		.map_err(redb_to_io)?
		.any(|table| table.name() == name))
}

fn page_rows(
	entries: &[BaseEntry],
	start: usize,
	aged: bool,
) -> std::io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
	let mut page = Vec::new();
	let mut bytes = 0;
	for entry in entries.iter().skip(start) {
		let key = if aged {
			aged_key(entry).to_vec()
		} else {
			entry.key().to_vec()
		};
		let value = encode(entry)?;
		let cost = key.len() + value.len();
		if cost + 64 > PAGE_BYTE_LIMIT {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"one base row exceeds a stage page",
			));
		}
		if page.len() >= PAGE_ROW_LIMIT - 3 || bytes + cost + 64 > PAGE_BYTE_LIMIT {
			break;
		}
		bytes += cost;
		page.push((key, value));
	}
	Ok(page)
}

impl PersistentLocalIndex {
	#[cfg(test)]
	pub(crate) async fn stage_progress_for_test(&self) -> std::io::Result<(u64, u64)> {
		self.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let cursor = progress
					.get(STAGE_CURSOR_KEY)
					.map_err(redb_to_io)?
					.map(|value| value.value())
					.unwrap_or(0);
				let provisional = read_staged_table(&tx, STAGE_PROVISIONAL_TABLE)?;
				Ok((cursor, provisional.len().map_err(redb_to_io)?))
			})
			.await
	}

	pub(crate) async fn pending_base_work(&self) -> std::io::Result<bool> {
		self.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = match tx.open_table(RECLAIM_PROGRESS_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(false),
					Err(error) => return Err(redb_to_io(error)),
				};
				Ok(progress.get("pending_gid").map_err(redb_to_io)?.is_some())
			})
			.await
	}

	/// All staged and aged writers take this guard before opening a read
	/// snapshot or a write transaction. Parent-intent writers never take it.
	pub(super) async fn stage_candidate_pages(
		&self,
		candidate: StagedCandidate,
		mut entries: Vec<BaseEntry>,
		mut aged: Vec<BaseEntry>,
		restage: bool,
		cut: Option<u64>,
		stop: &PassStop,
	) -> std::io::Result<Result<(), StageRefusal>> {
		let slot = self.lock_staged_slot().await;
		if stop.seen() {
			return Ok(Err(StageRefusal::Stopped));
		}
		if let Err(refusal) = /* ADR0170:helper-16 */
			cpu_bound_off_the_runtime_worker(|| {
				ordered_before_stage(stop, &candidate, &mut entries, &mut aged, restage)
			}) {
			return Ok(Err(refusal));
		}
		let meta = self.base_meta().await?;
		if restage {
			if meta.staged.as_ref() != Some(&candidate) {
				return Ok(Err(StageRefusal::Conflicting));
			}
		} else {
			if meta.active_gid != candidate.predecessor_gid {
				return Ok(Err(StageRefusal::PredecessorMoved));
			}
			if let Some(staged) = &meta.staged {
				if staged.gid > candidate.gid {
					return Ok(Err(StageRefusal::Superseded));
				}
				if staged.gid == candidate.gid && staged != &candidate {
					return Ok(Err(StageRefusal::Conflicting));
				}
				if staged == &candidate {
					match self.staged_rows_match_until(stop.clone()).await? {
						Err(Stopped) => return Ok(Err(StageRefusal::Stopped)),
						Ok(true) => return Ok(Ok(())),
						Ok(false) => {}
					}
				}
			}
		}
		if self.pending_base_work().await? {
			return Ok(Err(StageRefusal::PendingReclaim));
		}
		if stop.seen() {
			return Ok(Err(StageRefusal::Stopped));
		}

		// Even an interrupted reset or partial clear invalidates prior evidence.
		slot.revoke();
		// A prior, interrupted staging attempt is discarded a bounded page at
		// a time. The previously reported stage stays intact until reset below.
		for definition in [
			STAGE_OBSOLETE_TABLE,
			AGED_OBSOLETE_TABLE,
			STAGE_PROVISIONAL_TABLE,
			AGED_PROVISIONAL_TABLE,
		] {
			if !self
				.clear_stage_table(&slot, definition, restage, stop)
				.await?
			{
				return Ok(Err(StageRefusal::Stopped));
			}
		}
		let _write = self.write_lock.lock().await;
		if stop.seen() {
			return Ok(Err(StageRefusal::Stopped));
		}
		let initial = candidate.clone();
		let slot_for_reset = slot.clone();
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		self.db
			.run(move |db| {
				let _slot = slot_for_reset;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let mut meta = read_meta(&meta_table)?;
				if table_exists(&tx, BASE_STAGED_TABLE.name())? {
					guarded_stage_rename(&tx, &_slot, BASE_STAGED_TABLE, STAGE_OBSOLETE_TABLE)?;
				}
				if table_exists(&tx, BASE_AGED_STAGED_TABLE.name())? {
					guarded_stage_rename(&tx, &_slot, BASE_AGED_STAGED_TABLE, AGED_OBSOLETE_TABLE)?;
				}
				meta.staged = None;
				let meta_bytes = encode(&meta)?;
				meta_table
					.insert(BASE_META_KEY, meta_bytes.as_slice())
					.map_err(redb_to_io)?;
				let candidate_bytes = encode(&initial)?;
				meta_table
					.insert(PROVISIONAL_CANDIDATE_KEY, candidate_bytes.as_slice())
					.map_err(redb_to_io)?;
				drop(meta_table);
				let mut progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let revision = progress
					.get(STAGE_REVISION_KEY)
					.map_err(redb_to_io)?
					.map(|value| value.value())
					.unwrap_or(0)
					.saturating_add(1);
				progress.insert(STAGE_CURSOR_KEY, 0).map_err(redb_to_io)?;
				progress.insert(STAGE_PAGE_KEY, 0).map_err(redb_to_io)?;
				progress
					.insert(STAGE_REVISION_KEY, revision)
					.map_err(redb_to_io)?;
				drop(progress);
				guarded_stage_table(&tx, &_slot, STAGE_PROVISIONAL_TABLE)?;
				guarded_stage_table(&tx, &_slot, AGED_PROVISIONAL_TABLE)?;
				tx.commit().map_err(redb_to_io)?;
				#[cfg(test)]
				{
					let mut record =
						WriteTxRecord::new(if restage { "restage" } else { "stage" }, true);
					record.insert(BASE_META_KEY.as_bytes(), &meta_bytes);
					record.insert(PROVISIONAL_CANDIDATE_KEY.as_bytes(), &candidate_bytes);
					record.insert(STAGE_CURSOR_KEY.as_bytes(), &0u64.to_le_bytes());
					record.insert(STAGE_PAGE_KEY.as_bytes(), &0u64.to_le_bytes());
					record.insert(STAGE_REVISION_KEY.as_bytes(), &revision.to_le_bytes());
					budget.record(record);
				}
				Ok(())
			})
			.await?;
		drop(_write);
		for definition in [STAGE_OBSOLETE_TABLE, AGED_OBSOLETE_TABLE] {
			if !self
				.clear_stage_table(&slot, definition, restage, stop)
				.await?
			{
				return Ok(Err(StageRefusal::Stopped));
			}
		}

		let mut cursor = 0usize;
		let mut aged_cursor = 0usize;
		let mut page_number = 0u32;
		#[cfg(test)]
		let mut hold = self.stage_page_pause.lock().unwrap().take();
		while cursor < entries.len() || aged_cursor < aged.len() {
			if stop.seen() {
				return Ok(Err(StageRefusal::Stopped));
			}
			let writing_aged = cursor == entries.len();
			let (page, advance) = if writing_aged {
				let page = page_rows(&aged, aged_cursor, true)?;
				let count = page.len();
				(page, count)
			} else {
				let page = page_rows(&entries, cursor, false)?;
				let count = page.len();
				(page, count)
			};
			if advance == 0 {
				return Err(Error::new(ErrorKind::InvalidData, "empty stage page"));
			}
			let next_cursor = cursor + if writing_aged { 0 } else { advance };
			let next_page = page_number + 1;
			let immediate = next_page % 4 == 0;
			#[cfg(test)]
			let budget = self.write_tx_budget.clone();
			#[cfg(test)]
			let crash = self.crash_after_page.clone();
			let _write = self.write_lock.lock().await;
			if stop.seen() {
				return Ok(Err(StageRefusal::Stopped));
			}
			let slot_for_page = slot.clone();
			self.db
				.run(move |db| {
					let _slot = slot_for_page;
					let mut tx = db.begin_write().map_err(redb_to_io)?;
					tx.set_durability(if immediate {
						redb::Durability::Immediate
					} else {
						redb::Durability::None
					})
					.map_err(redb_to_io)?;
					#[cfg(test)]
					let mut record =
						WriteTxRecord::new(if restage { "restage" } else { "stage" }, immediate);
					let definition = if writing_aged {
						AGED_PROVISIONAL_TABLE
					} else {
						STAGE_PROVISIONAL_TABLE
					};
					{
						let mut table = guarded_stage_table(&tx, &_slot, definition)?;
						for (key, value) in &page {
							if table
								.insert(key.as_slice(), value.as_slice())
								.map_err(redb_to_io)?
								.is_some()
							{
								return Err(Error::new(
									ErrorKind::InvalidData,
									"duplicate provisional base key",
								));
							}
							#[cfg(test)]
							record.insert(key, value);
						}
					}
					let mut progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
					let revision = progress
						.get(STAGE_REVISION_KEY)
						.map_err(redb_to_io)?
						.map(|value| value.value())
						.unwrap_or(0)
						.saturating_add(1);
					progress
						.insert(STAGE_CURSOR_KEY, next_cursor as u64)
						.map_err(redb_to_io)?;
					progress
						.insert(STAGE_PAGE_KEY, next_page as u64)
						.map_err(redb_to_io)?;
					progress
						.insert(STAGE_REVISION_KEY, revision)
						.map_err(redb_to_io)?;
					drop(progress);
					tx.commit().map_err(redb_to_io)?;
					#[cfg(test)]
					{
						record.insert(
							STAGE_CURSOR_KEY.as_bytes(),
							&(next_cursor as u64).to_le_bytes(),
						);
						record.insert(STAGE_PAGE_KEY.as_bytes(), &(next_page as u64).to_le_bytes());
						record.insert(STAGE_REVISION_KEY.as_bytes(), &revision.to_le_bytes());
						page_committed(&crash, PagePhase::Stage, next_page, next_cursor as u64);
						budget.record(record);
					}
					Ok(())
				})
				.await?;
			drop(_write);
			cursor = next_cursor;
			if writing_aged {
				aged_cursor += advance;
			}
			page_number = next_page;
			#[cfg(test)]
			if page_number == 1 {
				if let Some(hold) = hold.take() {
					tokio::task::spawn_blocking(move || hold.pause())
						.await
						.unwrap();
				}
				if self
					.stop_stage_after_page_for_test
					.swap(false, std::sync::atomic::Ordering::SeqCst)
				{
					return Err(Error::new(
						ErrorKind::Interrupted,
						"stage stopped after first page",
					));
				}
			}
			if stop.seen() {
				return Ok(Err(StageRefusal::Stopped));
			}
		}
		if stop.seen() {
			return Ok(Err(StageRefusal::Stopped));
		}

		// Read back the exact provisional inventory before publishing it. A
		// changed row or an incomplete cursor cannot become reportable.
		let verified = candidate.clone();
		let expected_rows = entries.len() as u64;
		#[cfg(test)]
		let visits = self.dc345_visits.clone();
		#[cfg(test)]
		let readback = self.stage_readback_watch.clone();
		#[cfg(test)]
		readback.begin(entries.len());
		let pass = stop.clone();
		let matches = self
			.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let cursor = progress
					.get(STAGE_CURSOR_KEY)
					.map_err(redb_to_io)?
					.map(|v| v.value());
				if cursor != Some(expected_rows) {
					return Ok(Ok(false));
				}
				let table = read_staged_table(&tx, STAGE_PROVISIONAL_TABLE)?;
				if table.len().map_err(redb_to_io)? != expected_rows {
					return Ok(Ok(false));
				}
				let mut chunks = crate::consensus::decisions::generations::ChunkAccumulator::new();
				for row in pass.computed(Pass::StageReadback, table.iter().map_err(redb_to_io)?) {
					let Ok(row) = row else {
						return Ok(Err(Stopped));
					};
					#[cfg(test)]
					visits[0].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
					#[cfg(test)]
					readback.visit();
					let (_, value) = row.map_err(redb_to_io)?;
					let entry = decode_entry(value.value())?;
					chunks.add(entry.chunk(), &entry.preimage());
				}
				let aged = read_staged_table(&tx, AGED_PROVISIONAL_TABLE)?;
				let mut hash = blake3::Hasher::new_derive_key("wendelon aged evidence v1");
				let mut count = 0u64;
				for row in pass.computed(Pass::StageReadback, aged.iter().map_err(redb_to_io)?) {
					let Ok(row) = row else {
						return Ok(Err(Stopped));
					};
					#[cfg(test)]
					visits[1].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
					let (key, value) = row.map_err(redb_to_io)?;
					let entry = decode_entry(value.value())?;
					hash.update(key.value());
					hash.update(&entry.row_digest);
					hash.update(&[u8::from(entry.tombstone)]);
					count += 1;
				}
				let aged_ok = match verified.aged {
					None => count == 0,
					Some(expected) => {
						AgedEvidence {
							count,
							digest: *hash.finalize().as_bytes(),
						} == expected
					}
				};
				Ok(Ok(chunks.finish() == verified.chunks && aged_ok))
			})
			.await?;
		match matches {
			// The provisional rows stay; the next stage discards them, as after a stop
			// between two pages.
			Err(Stopped) => return Ok(Err(StageRefusal::Stopped)),
			Ok(true) => {}
			Ok(false) => {
				return Err(Error::new(
					ErrorKind::InvalidData,
					"provisional stage differs from candidate",
				));
			}
		}
		if stop.seen() {
			return Ok(Err(StageRefusal::Stopped));
		}

		#[cfg(test)]
		let publish_hold = { self.stage_publish_pause.lock().unwrap().take() };
		#[cfg(test)]
		if let Some(hold) = publish_hold {
			tokio::task::spawn_blocking(move || hold.pause())
				.await
				.unwrap();
		}

		let _write = self.write_lock.lock().await;
		if stop.seen() {
			return Ok(Err(StageRefusal::Stopped));
		}
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		#[cfg(test)]
		let commit_hold = self.stage_commit_pause.lock().unwrap().take();
		#[cfg(test)]
		let fail_publication = self
			.fail_stage_publication
			.swap(false, std::sync::atomic::Ordering::SeqCst);
		self.db
			.run(move |db| {
				// Keep the slot locked if the async caller is cancelled while the
				// final publication transaction is still running.
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				if table_exists(&tx, BASE_STAGED_TABLE.name())? {
					let table = guarded_stage_table(&tx, &_slot, BASE_STAGED_TABLE)?;
					if table.len().map_err(redb_to_io)? != 0 {
						return Err(Error::new(
							ErrorKind::InvalidData,
							"staged slot was not cleared",
						));
					}
					drop(table);
					guarded_stage_delete(&tx, &_slot, BASE_STAGED_TABLE)?;
				}
				if table_exists(&tx, BASE_AGED_STAGED_TABLE.name())? {
					let table = guarded_stage_table(&tx, &_slot, BASE_AGED_STAGED_TABLE)?;
					if table.len().map_err(redb_to_io)? != 0 {
						return Err(Error::new(
							ErrorKind::InvalidData,
							"aged staged slot was not cleared",
						));
					}
					drop(table);
					guarded_stage_delete(&tx, &_slot, BASE_AGED_STAGED_TABLE)?;
				}
				guarded_stage_rename(&tx, &_slot, STAGE_PROVISIONAL_TABLE, BASE_STAGED_TABLE)?;
				guarded_stage_rename(&tx, &_slot, AGED_PROVISIONAL_TABLE, BASE_AGED_STAGED_TABLE)?;
				let mut meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let mut meta = read_meta(&meta_table)?;
				meta.staged = Some(candidate.clone());
				let bytes = encode(&meta)?;
				meta_table
					.insert(BASE_META_KEY, bytes.as_slice())
					.map_err(redb_to_io)?;
				#[cfg(test)]
				let candidate_bytes = meta_table
					.get(PROVISIONAL_CANDIDATE_KEY)
					.map_err(redb_to_io)?
					.map(|value| value.value().to_vec())
					.unwrap_or_default();
				meta_table
					.remove(PROVISIONAL_CANDIDATE_KEY)
					.map_err(redb_to_io)?;
				drop(meta_table);
				let mut progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let revision = progress
					.get(STAGE_REVISION_KEY)
					.map_err(redb_to_io)?
					.map(|value| value.value())
					.unwrap_or(0)
					.saturating_add(1);
				progress
					.insert(STAGE_REVISION_KEY, revision)
					.map_err(redb_to_io)?;
				drop(progress);
				#[cfg(test)]
				if fail_publication {
					return Err(Error::other("injected stage publication failure"));
				}
				tx.commit().map_err(redb_to_io)?;
				#[cfg(test)]
				if let Some(hold) = commit_hold {
					hold.pause();
				}
				// This job owns both root renames and the proof, even if the
				// future waiting for its result has already been dropped.
				if let Some(t) = cut
					&& revision != u64::MAX
				{
					*_slot.slot.proof.lock().unwrap() = Some(PublishedStage {
						candidate,
						t,
						revision,
					});
				}
				#[cfg(test)]
				{
					let mut record =
						WriteTxRecord::new(if restage { "restage" } else { "stage" }, true);
					record.publication = true;
					record.insert(BASE_META_KEY.as_bytes(), &bytes);
					record.remove(PROVISIONAL_CANDIDATE_KEY.as_bytes(), &candidate_bytes);
					record.insert(STAGE_REVISION_KEY.as_bytes(), &revision.to_le_bytes());
					budget.record(record);
				}
				Ok(())
			})
			.await?;
		Ok(Ok(()))
	}

	async fn clear_stage_table(
		&self,
		slot: &std::sync::Arc<StagedSlotGuard>,
		definition: TableDefinition<'static, &'static [u8], &'static [u8]>,
		restage: bool,
		stop: &PassStop,
	) -> std::io::Result<bool> {
		let _ = restage;
		let mut clear_page = 0usize;
		loop {
			if stop.seen() {
				return Ok(false);
			}
			let rows = self
				.db
				.run(move |db| {
					let tx = db.begin_read().map_err(redb_to_io)?;
					let table = match tx.open_table(definition) {
						Ok(table) => table,
						Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
						Err(error) => return Err(redb_to_io(error)),
					};
					let mut rows = Vec::new();
					let mut bytes = 0;
					for row in table.iter().map_err(redb_to_io)? {
						let (key, value) = row.map_err(redb_to_io)?;
						let cost = key.value().len() + value.value().len();
						if rows.is_empty() && cost + 64 > PAGE_BYTE_LIMIT {
							return Err(Error::new(
								ErrorKind::InvalidData,
								"stage clear row exceeds page byte budget",
							));
						}
						if rows.len() >= PAGE_ROW_LIMIT - 1 || bytes + cost + 64 > PAGE_BYTE_LIMIT {
							break;
						}
						bytes += cost;
						rows.push((key.value().to_vec(), value.value().to_vec()));
					}
					Ok(rows)
				})
				.await?;
			let _write = self.write_lock.lock().await;
			if stop.seen() {
				return Ok(false);
			}
			#[cfg(test)]
			let budget = self.write_tx_budget.clone();
			let done = rows.is_empty();
			clear_page += 1;
			let immediate = done || clear_page.is_multiple_of(4);
			let slot_for_clear = slot.clone();
			self.db
				.run(move |db| {
					let _slot = slot_for_clear;
					let mut tx = db.begin_write().map_err(redb_to_io)?;
					tx.set_durability(if immediate {
						redb::Durability::Immediate
					} else {
						redb::Durability::None
					})
					.map_err(redb_to_io)?;
					#[cfg(test)]
					let mut record =
						WriteTxRecord::new(if restage { "restage" } else { "stage" }, immediate);
					if table_exists(&tx, definition.name())? {
						let mut table = guarded_stage_table(&tx, &_slot, definition)?;
						for (key, _value) in &rows {
							table.remove(key.as_slice()).map_err(redb_to_io)?;
							#[cfg(test)]
							record.remove(key, _value);
						}
						if done {
							#[cfg(test)]
							record.whole_table_clear(&table)?;
							if table.len().map_err(redb_to_io)? != 0 {
								return Err(Error::new(
									ErrorKind::InvalidData,
									"stage clear raced",
								));
							}
							drop(table);
							guarded_stage_delete(&tx, &_slot, definition)?;
						}
					}
					if !done {
						let mut progress =
							tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
						let revision = progress
							.get(STAGE_REVISION_KEY)
							.map_err(redb_to_io)?
							.map(|value| value.value())
							.unwrap_or(0)
							.saturating_add(1);
						progress
							.insert(STAGE_REVISION_KEY, revision)
							.map_err(redb_to_io)?;
						#[cfg(test)]
						{
							record.insert(STAGE_REVISION_KEY.as_bytes(), &revision.to_le_bytes());
						}
					}
					tx.commit().map_err(redb_to_io)?;
					#[cfg(test)]
					budget.record(record);
					Ok(())
				})
				.await?;
			drop(_write);
			if done {
				return Ok(true);
			}
		}
	}
}
