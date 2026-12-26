//! Bounded pages of old-base debt and cut-scoped parent retirement.

use super::*;
use redb::ReadableTableMetadata;

const RECLAIM_PAGE_ROWS: usize = 1_000;
pub(in crate::storage::index) const RECLAIM_INTENT_VERSIONS: usize = 512;
const RECLAIM_PAGE_BYTES: usize = 512 * 1024;
pub(crate) const RECLAIM_BURST_PAGES: usize = 32;

#[derive(Debug, Default)]
pub(crate) struct ReclaimBurst {
	pub pages: usize,
	pub remaining_pages: usize,
	pub requeued: bool,
	/// D9: intent retirement awaits a read-only manifest capture. No page
	/// failed and the owner must wait for a ticker or stop, not spin.
	pub blocked_on_proofs: bool,
}

enum ReclaimPage {
	Committed,
	Advanced,
	BlockedOnProofs,
}

struct IntentPage {
	key: [u8; 10],
	number: u64,
	tenant: TenantId,
	rsv: u64,
	ordinal: u16,
	versions: Vec<super::super::parent_intents::OwnedVersion>,
	next_byte_offset: usize,
	finished: bool,
}

impl PersistentLocalIndex {
	pub(crate) async fn reclaim_base_burst(
		&self,
		max_pages: usize,
	) -> std::io::Result<ReclaimBurst> {
		let _reclaim = self.reclaim_lock.lock().await;
		#[cfg(test)]
		let limits = *self.base_reclaim_limits_for_test.lock().unwrap();
		#[cfg(test)]
		let max_pages = limits.map_or(max_pages, |limits| max_pages.min(limits.pages_per_burst));
		#[cfg(test)]
		let rows_per_page = limits.map_or(RECLAIM_PAGE_ROWS, |limits| {
			limits.rows_per_page.max(1).min(RECLAIM_PAGE_ROWS)
		});
		#[cfg(not(test))]
		let rows_per_page = RECLAIM_PAGE_ROWS;
		let mut pages = 0;
		let mut no_page_transitions = 0;
		let mut blocked_on_proofs = false;
		while pages < max_pages {
			if !self.pending_base_work().await? {
				break;
			}
			match self.reclaim_base_page(rows_per_page).await? {
				ReclaimPage::Committed => {
					pages += 1;
					no_page_transitions = 0;
					#[cfg(test)]
					if pages == 1 {
						let hold = { self.reclaim_page_hold.lock().unwrap().take() };
						if let Some(hold) = hold {
							tokio::task::spawn_blocking(move || hold.pause())
								.await
								.unwrap();
						}
					}
				}
				ReclaimPage::Advanced => {
					no_page_transitions += 1;
					if no_page_transitions > 4 {
						return Err(Error::other("reclaim made no page or phase progress"));
					}
				}
				ReclaimPage::BlockedOnProofs => {
					blocked_on_proofs = true;
					break;
				}
			}
			// Yield after every redb writer so a parent intent can take the next
			// transaction. The caller may requeue immediately after this burst.
			tokio::task::yield_now().await;
		}
		let remaining_pages = self
			.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = match tx.open_table(RECLAIM_PROGRESS_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(0),
					Err(error) => return Err(redb_to_io(error)),
				};
				if progress.get("pending_gid").map_err(redb_to_io)?.is_none() {
					return Ok(0);
				}
				let parked = tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				let rows = parked.len().map_err(redb_to_io)? as usize;
				Ok(rows.div_ceil(rows_per_page) + 1)
			})
			.await?;
		Ok(ReclaimBurst {
			pages,
			remaining_pages,
			requeued: remaining_pages > 0,
			blocked_on_proofs,
		})
	}

	async fn reclaim_base_page(&self, rows_per_page: usize) -> std::io::Result<ReclaimPage> {
		let phase = self
			.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				Ok(progress
					.get("phase")
					.map_err(redb_to_io)?
					.map(|v| v.value()))
			})
			.await?;
		match phase {
			None => Ok(ReclaimPage::Advanced),
			Some(0) => self.reclaim_parked_page(rows_per_page).await.map(|page| {
				if page {
					ReclaimPage::Committed
				} else {
					ReclaimPage::Advanced
				}
			}),
			Some(1) => self.reclaim_intent_page().await,
			Some(2) => self.reclaim_aged_page().await.map(|page| {
				if page {
					ReclaimPage::Committed
				} else {
					ReclaimPage::Advanced
				}
			}),
			Some(_) => self.finish_reclaim().await.map(|page| {
				if page {
					ReclaimPage::Committed
				} else {
					ReclaimPage::Advanced
				}
			}),
		}
	}

	async fn advance_reclaim_phase(&self, old: u64, new: u64) -> std::io::Result<()> {
		let _write = self.write_lock.lock().await;
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		self.db
			.run(move |db| {
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				if progress
					.get("phase")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					== Some(old)
				{
					progress.insert("phase", new).map_err(redb_to_io)?;
					drop(progress);
					tx.commit().map_err(redb_to_io)?;
					#[cfg(test)]
					{
						let mut record = WriteTxRecord::new("reclaim_phase", true);
						record.insert("phase".as_bytes(), &new.to_le_bytes());
						budget.record(record);
					}
				}
				Ok(())
			})
			.await
	}

	async fn reclaim_parked_page(&self, rows_per_page: usize) -> std::io::Result<bool> {
		let slot = self.lock_stage_mutation().await;
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		#[cfg(test)]
		let crash = self.crash_after_page.clone();
		#[cfg(test)]
		let fail_at = self
			.fail_reclaim_before_page
			.load(std::sync::atomic::Ordering::SeqCst);
		let _write = self.write_lock.lock().await;
		let page = self
			.db
			.run(move |db| {
				let _slot = slot;
				let mut tx = db.begin_write().map_err(redb_to_io)?;
				let progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				let number = progress
					.get("page_number")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0)
					+ 1;
				let cursor = progress
					.get("cursor_rows")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0);
				let parked = tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				let mut rows = Vec::new();
				let mut bytes = 0usize;
				for row in parked.iter().map_err(redb_to_io)?.take(rows_per_page) {
					let (key, value) = row.map_err(redb_to_io)?;
					let cost = key.value().len() + value.value().len();
					if rows.is_empty() && cost + 128 > RECLAIM_PAGE_BYTES {
						return Err(Error::new(
							ErrorKind::InvalidData,
							"parked row exceeds reclaim page byte budget",
						));
					}
					if bytes + cost + 128 > RECLAIM_PAGE_BYTES {
						break;
					}
					bytes += cost;
					rows.push((
						key.value().to_vec(),
						decode_entry(value.value())?,
						value.value().to_vec(),
					));
				}
				if rows.is_empty() {
					return Ok(None);
				}
				let page_len = rows.len();
				let immediate = number % 32 == 0;
				drop(progress);
				drop(parked);
				tx.set_durability(if immediate {
					redb::Durability::Immediate
				} else {
					redb::Durability::None
				})
				.map_err(redb_to_io)?;
				let mut progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				let mut parked = tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				let active = tx.open_table(BASE_ACTIVE_TABLE).map_err(redb_to_io)?;
				let aged = guarded_stage_table(&tx, &_slot, BASE_AGED_STAGED_TABLE)?;
				let mut debt = tx.open_table(CLEANUP_DEBT_TABLE).map_err(redb_to_io)?;
				let gid =
					read_meta(&tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?)?.active_gid;
				#[cfg(test)]
				let mut record = WriteTxRecord::new("reclaim", immediate);
				for (base_key_bytes, entry, _encoded) in rows {
					let replacement = active
						.get(base_key_bytes.as_slice())
						.map_err(redb_to_io)?
						.map(|value| decode_entry(value.value()))
						.transpose()?;
					let displaced = replacement
						.is_none_or(|new| new.hlc != entry.hlc || new.tombstone != entry.tombstone);
					if displaced {
						let key = VersionKey {
							tenant: entry.tenant,
							table: entry.table,
							key_identity: entry.key_identity,
							hlc: entry.hlc,
						};
						let aged_exact = aged
							.get(key.debt_bytes().as_slice())
							.map_err(redb_to_io)?
							.map(|value| decode_entry(value.value()))
							.transpose()?
							.is_some_and(|old| {
								old.row_digest == entry.row_digest
									&& old.tombstone == entry.tombstone
							});
						let value = encode(&DebtRecord {
							gid,
							row_digest: entry.row_digest,
							source: DebtSource::DisplacedBase {
								tombstone: entry.tombstone,
							},
							aged: aged_exact,
						})?;
						debt.insert(key.debt_bytes().as_slice(), value.as_slice())
							.map_err(redb_to_io)?;
						#[cfg(test)]
						record.insert(key.debt_bytes().as_slice(), &value);
					}
					parked
						.remove(base_key_bytes.as_slice())
						.map_err(redb_to_io)?;
					#[cfg(test)]
					record.remove(&base_key_bytes, &_encoded);
				}
				// The parked root's shrink is authoritative; the cursor is a monotone
				// count used to prove the durable prefix across a crash.
				let next_cursor = cursor + page_len as u64;
				progress
					.insert("cursor_rows", next_cursor)
					.map_err(redb_to_io)?;
				progress.insert("page_number", number).map_err(redb_to_io)?;
				// The injected failure occurs after row removals, debt changes and
				// cursor writes, but before commit. Dropping this transaction must
				// roll back all three together.
				#[cfg(test)]
				if fail_at == number as u32 {
					return Err(Error::new(
						ErrorKind::Interrupted,
						"injected reclaim page error",
					));
				}
				drop(progress);
				drop(debt);
				drop(aged);
				drop(active);
				drop(parked);
				tx.commit().map_err(redb_to_io)?;
				#[cfg(test)]
				{
					record.insert("cursor_rows".as_bytes(), &next_cursor.to_le_bytes());
					record.insert("page_number".as_bytes(), &number.to_le_bytes());
					page_committed(&crash, PagePhase::Reclaim, number as u32, next_cursor);
					budget.record(record);
				}
				Ok(Some(number as u32))
			})
			.await;
		#[cfg(test)]
		if page.is_err() && fail_at != 0 {
			self.fail_reclaim_before_page
				.store(0, std::sync::atomic::Ordering::SeqCst);
		}
		let page = page?;
		drop(_write);
		match page {
			Some(_number) => {
				#[cfg(test)]
				if self
					.stop_reclaim_after_page
					.compare_exchange(
						_number,
						0,
						std::sync::atomic::Ordering::SeqCst,
						std::sync::atomic::Ordering::SeqCst,
					)
					.is_ok()
				{
					return Err(Error::new(
						ErrorKind::Interrupted,
						"reclaim stopped after page",
					));
				}
				Ok(true)
			}
			None => {
				self.advance_reclaim_phase(0, 1).await?;
				Ok(false)
			}
		}
	}

	async fn reclaim_intent_page(&self) -> std::io::Result<ReclaimPage> {
		// The read-only successor has already folded every accepted manifest
		// and owner proof into its winner map before this write can retire them.
		let Ok(_proofs_captured) = self.intent_proof_lease.clone().try_write_owned() else {
			return Ok(ReclaimPage::BlockedOnProofs);
		};
		let slot = self.lock_stage_mutation().await;
		let intent_page = self
			.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				let cut = progress
					.get("cut")
					.map_err(redb_to_io)?
					.ok_or_else(|| Error::other("missing reclaim cut"))?
					.value();
				let offset = progress
					.get("intent_offset")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0) as usize;
				let byte_offset = progress
					.get("intent_byte_offset")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0) as usize;
				let number = progress
					.get("page_number")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0)
					+ 1;
				let intents =
					match tx.open_table(super::super::parent_intents::PARENT_INTENTS_TABLE) {
						Ok(intents) => intents,
						Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
						Err(error) => return Err(redb_to_io(error)),
					};
				let high = {
					let mut high = [0u8; 10];
					high[..8].copy_from_slice(&cut.to_be_bytes());
					high[8..].fill(0xff);
					high
				};
				let Some(row) = intents
					.range(..=high.as_slice())
					.map_err(redb_to_io)?
					.next()
				else {
					return Ok(None);
				};
				let (key, value) = row.map_err(redb_to_io)?;
				let mut intent_key = [0u8; 10];
				intent_key.copy_from_slice(key.value());
				let intent = super::super::parent_intents::decode_intent_page_for_base(
					value.value(),
					offset,
					byte_offset,
					RECLAIM_INTENT_VERSIONS,
				)?;
				if intent.rsv != u64::from_be_bytes(intent_key[..8].try_into().unwrap())
					|| intent.ordinal != u16::from_be_bytes(intent_key[8..].try_into().unwrap())
				{
					return Err(Error::new(
						ErrorKind::InvalidData,
						"retirement intent key mismatch",
					));
				}
				Ok(Some(IntentPage {
					key: intent_key,
					number,
					tenant: intent.tenant,
					rsv: intent.rsv,
					ordinal: intent.ordinal,
					versions: intent.versions,
					next_byte_offset: intent.next_byte_offset,
					finished: intent.finished,
				}))
			})
			.await?;
		let Some(page) = intent_page else {
			self.advance_reclaim_phase(1, 2).await?;
			return Ok(ReclaimPage::Advanced);
		};
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		let _write = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let mut tx = db.begin_write().map_err(redb_to_io)?;
				let immediate = page.number % 32 == 0;
				tx.set_durability(if immediate {
					redb::Durability::Immediate
				} else {
					redb::Durability::None
				})
				.map_err(redb_to_io)?;
				let mut progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				let offset = progress
					.get("intent_offset")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0);
				let number = progress
					.get("page_number")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0)
					+ 1;
				if number != page.number {
					return Err(Error::new(ErrorKind::WouldBlock, "retirement page moved"));
				}
				let gid =
					read_meta(&tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?)?.active_gid;
				let mut intents = tx
					.open_table(super::super::parent_intents::PARENT_INTENTS_TABLE)
					.map_err(redb_to_io)?;
				let mut owners = tx
					.open_table(super::super::parent_intents::PARENT_ROW_OWNERS_TABLE)
					.map_err(redb_to_io)?;
				let active = tx.open_table(BASE_ACTIVE_TABLE).map_err(redb_to_io)?;
				let aged = guarded_stage_table(&tx, &_slot, BASE_AGED_STAGED_TABLE)?;
				let mut debt = tx.open_table(CLEANUP_DEBT_TABLE).map_err(redb_to_io)?;
				let mine =
					super::super::parent_intents::owner_value_for_base(page.rsv, page.ordinal);
				#[cfg(test)]
				let mut record = WriteTxRecord::new("reclaim", immediate);
				for version in &page.versions {
					let owner_key =
						super::super::parent_intents::owner_key_for_base(page.tenant, version);
					let owned = owners
						.get(owner_key.as_slice())
						.map_err(redb_to_io)?
						.is_some_and(|value| value.value() == mine.as_slice());
					if !owned {
						continue;
					}
					let key = VersionKey {
						tenant: page.tenant,
						table: version.table,
						key_identity: version.key_identity,
						hlc: version.hlc,
					};
					let winner_key = base_key(page.tenant, version.table, &version.key_identity);
					let winner = active
						.get(winner_key.as_slice())
						.map_err(redb_to_io)?
						.map(|value| decode_entry(value.value()))
						.transpose()?
						.is_some_and(|entry| entry.hlc == version.hlc);
					if !winner {
						let aged_exact = aged
							.get(key.debt_bytes().as_slice())
							.map_err(redb_to_io)?
							.map(|value| decode_entry(value.value()))
							.transpose()?
							.is_some_and(|entry| entry.row_digest == version.row_digest);
						let value = encode(&DebtRecord {
							gid,
							row_digest: version.row_digest,
							source: DebtSource::RetiredIntent {
								rsv: page.rsv,
								ordinal: page.ordinal,
							},
							aged: aged_exact,
						})?;
						debt.insert(key.debt_bytes().as_slice(), value.as_slice())
							.map_err(redb_to_io)?;
						#[cfg(test)]
						record.insert(key.debt_bytes().as_slice(), &value);
					}
					owners.remove(owner_key.as_slice()).map_err(redb_to_io)?;
					#[cfg(test)]
					record.remove(&owner_key, &mine);
				}
				if page.finished {
					let removed = intents.remove(page.key.as_slice()).map_err(redb_to_io)?;
					#[cfg(test)]
					if let Some(value) = removed {
						record.remove(&page.key, value.value());
					}
					#[cfg(not(test))]
					let _ = removed;
					progress.insert("intent_offset", 0).map_err(redb_to_io)?;
					progress
						.insert("intent_byte_offset", 0)
						.map_err(redb_to_io)?;
				} else {
					progress
						.insert("intent_offset", offset + page.versions.len() as u64)
						.map_err(redb_to_io)?;
					progress
						.insert("intent_byte_offset", page.next_byte_offset as u64)
						.map_err(redb_to_io)?;
				}
				progress.insert("page_number", number).map_err(redb_to_io)?;
				drop(progress);
				drop(debt);
				drop(aged);
				drop(active);
				drop(owners);
				drop(intents);
				tx.commit().map_err(redb_to_io)?;
				#[cfg(test)]
				{
					record.insert(
						"intent_offset".as_bytes(),
						&if page.finished {
							0
						} else {
							offset + page.versions.len() as u64
						}
						.to_le_bytes(),
					);
					record.insert(
						"intent_byte_offset".as_bytes(),
						&if page.finished {
							0
						} else {
							page.next_byte_offset as u64
						}
						.to_le_bytes(),
					);
					record.insert("page_number".as_bytes(), &number.to_le_bytes());
					budget.record(record);
				}
				Ok(())
			})
			.await?;
		Ok(ReclaimPage::Committed)
	}

	async fn reclaim_aged_page(&self) -> std::io::Result<bool> {
		let slot = self.lock_stage_mutation().await;
		let _write = self.write_lock.lock().await;
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		let did_page = self
			.db
			.run(move |db| {
				let _slot = slot;
				let mut tx = db.begin_write().map_err(redb_to_io)?;
				let progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				let number = progress
					.get("page_number")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0)
					+ 1;
				let cursor = progress
					.get("aged_cursor_rows")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0);
				drop(progress);
				let immediate = number % 32 == 0;
				tx.set_durability(if immediate {
					redb::Durability::Immediate
				} else {
					redb::Durability::None
				})
				.map_err(redb_to_io)?;
				let mut aged = guarded_stage_table(&tx, &_slot, BASE_AGED_STAGED_TABLE)?;
				let rows: Vec<(Vec<u8>, Vec<u8>)> = aged
					.iter()
					.map_err(redb_to_io)?
					.take(RECLAIM_PAGE_ROWS)
					.map(|row| {
						row.map(|(key, value)| (key.value().to_vec(), value.value().to_vec()))
							.map_err(redb_to_io)
					})
					.collect::<std::io::Result<_>>()?;
				if rows.is_empty() {
					return Ok(false);
				}
				#[cfg(test)]
				let mut record = WriteTxRecord::new("reclaim", immediate);
				for (key, _value) in &rows {
					aged.remove(key.as_slice()).map_err(redb_to_io)?;
					#[cfg(test)]
					record.remove(key, _value);
				}
				drop(aged);
				let mut progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				progress.insert("page_number", number).map_err(redb_to_io)?;
				progress
					.insert("aged_cursor_rows", cursor + rows.len() as u64)
					.map_err(redb_to_io)?;
				drop(progress);
				let mut stage_progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let revision = stage_progress
					.get("stage_revision")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0)
					.saturating_add(1);
				stage_progress
					.insert("stage_revision", revision)
					.map_err(redb_to_io)?;
				drop(stage_progress);
				tx.commit().map_err(redb_to_io)?;
				#[cfg(test)]
				{
					record.insert("page_number".as_bytes(), &number.to_le_bytes());
					record.insert(
						"aged_cursor_rows".as_bytes(),
						&(cursor + rows.len() as u64).to_le_bytes(),
					);
					record.insert("stage_revision".as_bytes(), &revision.to_le_bytes());
					budget.record(record);
				}
				Ok(true)
			})
			.await?;
		drop(_write);
		if !did_page {
			self.advance_reclaim_phase(2, 3).await?;
		}
		Ok(did_page)
	}

	async fn finish_reclaim(&self) -> std::io::Result<bool> {
		let slot = self.lock_stage_mutation().await;
		let _write = self.write_lock.lock().await;
		#[cfg(test)]
		let budget = self.write_tx_budget.clone();
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let parked = tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				#[cfg(test)]
				let mut record = WriteTxRecord::new("reclaim", true);
				#[cfg(test)]
				record.whole_table_clear(&parked)?;
				if !parked.is_empty().map_err(redb_to_io)? {
					return Err(Error::other("parked base not drained"));
				}
				drop(parked);
				tx.delete_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				let aged = guarded_stage_table(&tx, &_slot, BASE_AGED_STAGED_TABLE)?;
				if !aged.is_empty().map_err(redb_to_io)? {
					return Err(Error::other("aged staging not drained"));
				}
				drop(aged);
				let mut progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				for key in [
					"pending_gid",
					"cut",
					"cursor_rows",
					"page_number",
					"phase",
					"intent_offset",
					"intent_byte_offset",
					"aged_cursor_rows",
				] {
					let removed = progress.remove(key).map_err(redb_to_io)?;
					#[cfg(test)]
					if let Some(value) = removed {
						record.remove(key.as_bytes(), &value.value().to_le_bytes());
					}
					#[cfg(not(test))]
					let _ = removed;
				}
				drop(progress);
				tx.commit().map_err(redb_to_io)?;
				#[cfg(test)]
				if record.rows > 0 {
					budget.record(record);
				}
				Ok(true)
			})
			.await
	}
}
