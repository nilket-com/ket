//! ADR 542 durable terminal mutation outcomes.
//!
//! Pending finalizations remain in their purpose-built store. This ledger begins at
//! the terminal/expiry boundary and retains the exact typed response so restart replay
//! does not depend on the process-lifetime DashMaps.

use crate::schema::{ClientWriteId, TenantId, WriteResponseMeta};
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{Error, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

const OUTCOMES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("mutation_outcomes_v1");
const OUTCOME_EXPIRY: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("mutation_outcome_expiry_v1");
const EXPIRED: TableDefinition<&[u8], u64> = TableDefinition::new("mutation_expired_v1");
/// ADR 548 acknowledgement-based retention. A pin may precede the outcome: the
/// CTAS coordinator installs it before dispatching the row mutation, then removes
/// it only after the Control Ring ledger durably attests the terminal row result.
const PINS: TableDefinition<&[u8], u64> = TableDefinition::new("mutation_outcome_pins_v1");
/// The finalization a completed pending witness recorded with its outcome, keyed like
/// `OUTCOMES`. It lives beside the outcome row so the outcome's own encoding, which
/// pinned rows keep past their TTL, never changes. A row without one reads as `None`.
const FINALIZATION_IDENTITIES: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("mutation_outcome_finalization_identity_v1");
const FINALIZATION_IDENTITY_LEN: usize = 32;
const WRITE_KEY_LEN: usize = 32;
pub(crate) const OUTCOME_CAPACITY: usize = 4_096;
pub(crate) const EXPIRED_TOMBSTONE_CAPACITY: usize = 4_096;
pub(crate) const EXPIRED_TOMBSTONE_HORIZON_MS: u64 = 15 * 60 * 1_000;
pub(crate) const OUTCOME_PIN_CAPACITY: usize = 1_024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DurableMutationOutcome {
	pub(crate) write_id: ClientWriteId,
	pub(crate) tenant_id: TenantId,
	#[serde(with = "serde_bytes")]
	response: Vec<u8>,
	#[serde(default)]
	finalization: Option<Vec<u8>>,
	pub(crate) delete_counts: Option<[u32; 3]>,
	pub(crate) expires_at_ms: u64,
}

impl DurableMutationOutcome {
	pub(crate) fn new(
		write_id: ClientWriteId,
		tenant_id: TenantId,
		response: WriteResponseMeta,
		finalization: Option<crate::schema::FinalizationMarker>,
		delete_counts: Option<[u32; 3]>,
	) -> Self {
		let ttl = u64::from(write_id.idempotency_ttl_ms.clamp(1_000, 300_000));
		Self {
			write_id,
			tenant_id,
			response: bytemuck::bytes_of(&response).to_vec(),
			finalization: finalization.map(|marker| bytemuck::bytes_of(&marker).to_vec()),
			delete_counts,
			expires_at_ms: now_ms().saturating_add(ttl),
		}
	}

	pub(crate) fn finalization(
		&self,
	) -> std::io::Result<Option<crate::schema::FinalizationMarker>> {
		self.finalization
			.as_deref()
			.map(|bytes| {
				if bytes.len() != std::mem::size_of::<crate::schema::FinalizationMarker>() {
					return Err(Error::new(
						ErrorKind::InvalidData,
						"durable finalization marker width mismatch",
					));
				}
				Ok(*bytemuck::from_bytes(bytes))
			})
			.transpose()
	}

	pub(crate) fn response(&self) -> std::io::Result<WriteResponseMeta> {
		if self.response.len() != std::mem::size_of::<WriteResponseMeta>() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"durable mutation response width mismatch: expected={} actual={}",
					std::mem::size_of::<WriteResponseMeta>(),
					self.response.len()
				),
			));
		}
		Ok(*bytemuck::from_bytes(&self.response))
	}
}

/// Which finalization a completion recorded: a digest of every field that
/// `finalization_matches` compares. The log coordinates (`log_index`, `term`,
/// `e_safe_index`) are excluded, since a pending witness carries them as zero and
/// the canonical marker fills them in at completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FinalizationIdentity([u8; FINALIZATION_IDENTITY_LEN]);

impl FinalizationIdentity {
	pub(crate) fn of(finalization: &crate::consensus::TenantFinalization) -> Self {
		let marker = &finalization.marker;
		let mut hasher = crate::hash::blake3::Context::new();
		hasher.update(b"wendelon.finalization-identity.v1");
		hasher.update(&finalization.tenant_id.get().to_le_bytes());
		hasher.update(finalization.key_identity.as_bytes());
		hasher.update(&finalization.charged_bytes.to_le_bytes());
		hasher.update(&finalization.record_count.to_le_bytes());
		hasher.update(&marker.epoch.to_le_bytes());
		hasher.update(&marker.commit_hlc.physical_ms.to_le_bytes());
		hasher.update(&marker.commit_hlc.logical.to_le_bytes());
		hasher.update(&marker.commit_hlc.node_id.to_le_bytes());
		hasher.update(&marker.payload_hash);
		hasher.update(&[marker.durability.0]);
		Self(hasher.finish())
	}

	fn decode(bytes: &[u8]) -> std::io::Result<Self> {
		let bytes: [u8; FINALIZATION_IDENTITY_LEN] = bytes.try_into().map_err(|_| {
			Error::new(
				ErrorKind::InvalidData,
				format!(
					"finalization identity width is {}, expected {FINALIZATION_IDENTITY_LEN}",
					bytes.len()
				),
			)
		})?;
		Ok(Self(bytes))
	}
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum MutationResolution {
	/// The stored outcome, with the finalization it recorded when a completion wrote it.
	Present(DurableMutationOutcome, Option<FinalizationIdentity>),
	Expired,
	Unknown,
}

/// What a conditional write yielded to instead of storing (ADR 0153 D8): the key as
/// `resolve` classifies it, in the same transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PriorOutcome {
	/// A committed outcome `resolve` would serve (`Present`): pinned, or within its TTL.
	/// It is kept, with its counts and identity.
	Committed(DurableMutationOutcome),
	/// An operation `resolve` would answer `Expired`: a row past its TTL and unpinned,
	/// which the write expired exactly as `resolve` does (tombstone included); a retained
	/// expiry tombstone; or, with no row, a provably expired UUIDv7 identity. Nothing is
	/// stored, so an expired operation is never revived.
	Expired,
}

pub(crate) struct MutationOutcomeStore {
	db: crate::storage::owned_redb::OwnedRedb,
	write_lock: Mutex<()>,
}

impl MutationOutcomeStore {
	pub(crate) fn bind_owner(
		&self,
		owner: crate::storage::ownership::DataDirectoryOwner,
	) -> std::io::Result<()> {
		self.db.bind_owner(owner)
	}
	pub(crate) fn open(path: impl Into<PathBuf>) -> std::io::Result<Arc<Self>> {
		let path = path.into();
		let mut registry = outcome_store_registry()
			.lock()
			.expect("mutation outcome registry poisoned");
		if let Some(existing) = registry
			.get(&path)
			.and_then(Weak::upgrade)
			.filter(|store| !store.db.is_closed())
		{
			return Ok(existing);
		}
		// Keep the registry lock through open/publication. Two concurrent node fixtures
		// may share a profile path; releasing it after the lookup lets both call redb
		// `Database::create`, and the loser reports "Database already open" despite the
		// process intentionally sharing one store.
		let db = Database::create(path.clone()).map_err(redb_to_io)?;
		let txn = db.begin_write().map_err(redb_to_io)?;
		{
			let _ = txn.open_table(OUTCOMES).map_err(redb_to_io)?;
			let _ = txn.open_table(OUTCOME_EXPIRY).map_err(redb_to_io)?;
			let _ = txn.open_table(EXPIRED).map_err(redb_to_io)?;
			let _ = txn.open_table(PINS).map_err(redb_to_io)?;
			let _ = txn
				.open_table(FINALIZATION_IDENTITIES)
				.map_err(redb_to_io)?;
		}
		txn.commit().map_err(redb_to_io)?;
		let store = Arc::new(Self {
			db: crate::storage::owned_redb::OwnedRedb::new(db, "mutation outcome store"),
			write_lock: Mutex::new(()),
		});
		registry.insert(path, Arc::downgrade(&store));
		Ok(store)
	}

	/// Store `outcome` in place of any previous one for its key. The identity row
	/// follows in the same transaction: `Some` records it, `None` removes a
	/// previous one, so a replacement never inherits another finalization.
	pub(crate) async fn upsert(
		&self,
		outcome: DurableMutationOutcome,
		identity: Option<FinalizationIdentity>,
	) -> std::io::Result<()> {
		self.store(outcome, identity, false).await.map(|_| ())
	}

	/// `upsert` for an attempt's own outcome, only where `resolve` would let the attempt
	/// proceed: the key is classified exactly as `resolve` classifies it, in the same
	/// transaction. A live committed outcome is kept; an expired operation stays expired;
	/// `outcome` is stored only over nothing (`Unknown`) or over a live outcome that is not
	/// committed. Returns what the write yielded to, or `None` when `outcome` was stored.
	/// Completion, which records the outcome of the finalization it proved, uses `upsert`.
	pub(crate) async fn upsert_attempt_outcome(
		&self,
		outcome: DurableMutationOutcome,
		identity: Option<FinalizationIdentity>,
	) -> std::io::Result<Option<PriorOutcome>> {
		self.store(outcome, identity, true).await
	}

	async fn store(
		&self,
		outcome: DurableMutationOutcome,
		identity: Option<FinalizationIdentity>,
		conditional: bool,
	) -> std::io::Result<Option<PriorOutcome>> {
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let encoded = postcard::to_stdvec(&outcome)
					.map_err(|err| Error::other(format!("encode mutation outcome: {err}")))?;
				let now = now_ms();
				let txn = db.begin_write().map_err(redb_to_io)?;
				let prior = {
					let key = key(outcome.write_id, outcome.tenant_id);
					let mut outcomes = txn.open_table(OUTCOMES).map_err(redb_to_io)?;
					let mut expiry = txn.open_table(OUTCOME_EXPIRY).map_err(redb_to_io)?;
					let mut identities = txn
						.open_table(FINALIZATION_IDENTITIES)
						.map_err(redb_to_io)?;
					let mut expired = txn.open_table(EXPIRED).map_err(redb_to_io)?;
					let pins = txn.open_table(PINS).map_err(redb_to_io)?;
					let previous = outcomes
						.get(key.as_slice())
						.map_err(redb_to_io)?
						.map(|value| decode(value.value()))
						.transpose()?;
					// `resolve`'s classification of the key, for the conditional write only.
					let prior = if !conditional {
						None
					} else {
						let pinned = pins.get(key.as_slice()).map_err(redb_to_io)?.is_some();
						match &previous {
							Some(previous) if pinned || previous.expires_at_ms > now => {
								if is_committed(previous)? {
									// Dropping the transaction uncommitted leaves the store as it was.
									return Ok(Some(PriorOutcome::Committed(previous.clone())));
								}
								None
							}
							Some(previous) => {
								// `resolve`'s expiry of the same row, tombstone included.
								let _ = outcomes.remove(key.as_slice()).map_err(redb_to_io)?;
								let _ = identities.remove(key.as_slice()).map_err(redb_to_io)?;
								let previous_expiry = expiry_key(previous.expires_at_ms, key);
								let _ = expiry
									.remove(previous_expiry.as_slice())
									.map_err(redb_to_io)?;
								expired.insert(key.as_slice(), now).map_err(redb_to_io)?;
								prune_expired(&mut expired, now)?;
								Some(PriorOutcome::Expired)
							}
							None => {
								prune_expired(&mut expired, now)?;
								if expired.get(key.as_slice()).map_err(redb_to_io)?.is_some()
									|| operation_identity_is_expired(outcome.write_id, now)
								{
									Some(PriorOutcome::Expired)
								} else {
									None
								}
							}
						}
					};
					if prior.is_none() {
						if let Some(previous) = previous {
							let previous_expiry = expiry_key(previous.expires_at_ms, key);
							let _ = expiry
								.remove(previous_expiry.as_slice())
								.map_err(redb_to_io)?;
						}
						outcomes
							.insert(key.as_slice(), encoded.as_slice())
							.map_err(redb_to_io)?;
						match identity {
							Some(identity) => {
								identities
									.insert(key.as_slice(), identity.0.as_slice())
									.map_err(redb_to_io)?;
							}
							None => {
								let _ = identities.remove(key.as_slice()).map_err(redb_to_io)?;
							}
						}
						let outcome_expiry = expiry_key(outcome.expires_at_ms, key);
						let empty: &[u8] = &[];
						expiry
							.insert(outcome_expiry.as_slice(), empty)
							.map_err(redb_to_io)?;
						let _ = expired.remove(key.as_slice()).map_err(redb_to_io)?;
						prune_outcomes(
							&mut outcomes,
							&mut expiry,
							&mut expired,
							&mut identities,
							&pins,
							now_ms(),
							OUTCOME_CAPACITY,
						)?;
						prune_expired(&mut expired, now_ms())?;
					}
					prior
				};
				txn.commit().map_err(redb_to_io)?;
				Ok(prior)
			})
			.await
	}

	/// Retain this operation's terminal evidence independently of its ordinary
	/// idempotency TTL. The operation need not have completed yet.
	pub(crate) async fn pin(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
	) -> std::io::Result<()> {
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let txn = db.begin_write().map_err(redb_to_io)?;
				{
					let key = key(write_id, tenant_id);
					let mut pins = txn.open_table(PINS).map_err(redb_to_io)?;
					if pins.get(key.as_slice()).map_err(redb_to_io)?.is_none()
						&& pins.len().map_err(redb_to_io)?
							>= u64::try_from(OUTCOME_PIN_CAPACITY).unwrap_or(u64::MAX)
					{
						return Err(Error::new(
							ErrorKind::WouldBlock,
							format!(
								"mutation outcome pin capacity {} exhausted",
								OUTCOME_PIN_CAPACITY
							),
						));
					}
					pins.insert(key.as_slice(), now_ms()).map_err(redb_to_io)?;
				}
				txn.commit().map_err(redb_to_io)
			})
			.await
	}

	/// Acknowledge that the Control Ring saga ledger now carries the row outcome.
	/// Ordinary outcome TTL/capacity reclamation may resume after this succeeds.
	pub(crate) async fn acknowledge_pin(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
	) -> std::io::Result<()> {
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let txn = db.begin_write().map_err(redb_to_io)?;
				{
					let key = key(write_id, tenant_id);
					let mut pins = txn.open_table(PINS).map_err(redb_to_io)?;
					let _ = pins.remove(key.as_slice()).map_err(redb_to_io)?;
				}
				txn.commit().map_err(redb_to_io)
			})
			.await
	}

	pub(crate) async fn resolve(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
	) -> std::io::Result<MutationResolution> {
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let now = now_ms();
				let key = key(write_id, tenant_id);
				let txn = db.begin_write().map_err(redb_to_io)?;
				let resolution = {
					let mut outcomes = txn.open_table(OUTCOMES).map_err(redb_to_io)?;
					let mut expiry = txn.open_table(OUTCOME_EXPIRY).map_err(redb_to_io)?;
					let pins = txn.open_table(PINS).map_err(redb_to_io)?;
					let pinned = pins.get(key.as_slice()).map_err(redb_to_io)?.is_some();
					let decoded = outcomes
						.get(key.as_slice())
						.map_err(redb_to_io)?
						.map(|value| decode(value.value()))
						.transpose()?;
					let mut identities = txn
						.open_table(FINALIZATION_IDENTITIES)
						.map_err(redb_to_io)?;
					match decoded {
						Some(outcome) if pinned || outcome.expires_at_ms > now => {
							let identity = identities
								.get(key.as_slice())
								.map_err(redb_to_io)?
								.map(|value| FinalizationIdentity::decode(value.value()))
								.transpose()?;
							MutationResolution::Present(outcome, identity)
						}
						Some(_) => {
							let removed = outcomes
								.remove(key.as_slice())
								.map_err(redb_to_io)?
								.expect("decoded mutation outcome remains present");
							let removed = decode(removed.value())?;
							let _ = identities.remove(key.as_slice()).map_err(redb_to_io)?;
							let expiry_key = expiry_key(removed.expires_at_ms, key);
							let _ = expiry.remove(expiry_key.as_slice()).map_err(redb_to_io)?;
							let mut expired = txn.open_table(EXPIRED).map_err(redb_to_io)?;
							expired.insert(key.as_slice(), now).map_err(redb_to_io)?;
							prune_expired(&mut expired, now)?;
							MutationResolution::Expired
						}
						None => {
							let mut expired = txn.open_table(EXPIRED).map_err(redb_to_io)?;
							prune_expired(&mut expired, now)?;
							if expired.get(key.as_slice()).map_err(redb_to_io)?.is_some() {
								MutationResolution::Expired
							} else if operation_identity_is_expired(write_id, now) {
								// Toron mutation identities use the SQL/Rune UUIDv7 query id.
								// Its issuance time is self-authenticating identity material, so
								// expiry remains provable even after bounded detail and tombstone
								// retention have both reclaimed their rows. Without this check an
								// old replay becomes indistinguishable from a new mutation at the
								// retention horizon and can double-apply.
								MutationResolution::Expired
							} else {
								MutationResolution::Unknown
							}
						}
					}
				};
				txn.commit().map_err(redb_to_io)?;
				Ok(resolution)
			})
			.await
	}
}

#[cfg(test)]
impl MutationOutcomeStore {
	pub(crate) fn stored_outcome_for_test(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
	) -> Option<DurableMutationOutcome> {
		use redb::ReadableDatabase;
		let db = self.db.test_handle();
		let txn = db.begin_read().unwrap();
		let outcomes = txn.open_table(OUTCOMES).unwrap();
		outcomes
			.get(key(write_id, tenant_id).as_slice())
			.unwrap()
			.map(|value| decode(value.value()).unwrap())
	}

	/// The stored deadline of an outcome, for fixtures that check the TTL the
	/// write path recorded without waiting for it on a wall clock.
	pub(crate) fn expires_at_ms_for_test(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
	) -> Option<u64> {
		self.stored_outcome_for_test(write_id, tenant_id)
			.map(|outcome| outcome.expires_at_ms)
	}

	/// Move a stored outcome's deadline into the past, as elapsed time would.
	pub(crate) async fn expire_for_test(&self, write_id: ClientWriteId, tenant_id: TenantId) {
		let mut outcome = self
			.stored_outcome_for_test(write_id, tenant_id)
			.expect("an outcome to expire");
		let identity = self.stored_identity_for_test(write_id, tenant_id);
		outcome.expires_at_ms = now_ms().saturating_sub(1);
		self.upsert(outcome, identity).await.unwrap();
	}

	/// The finalization identity stored beside an outcome row, read without the
	/// expiry handling `resolve` applies.
	pub(crate) fn stored_identity_for_test(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
	) -> Option<FinalizationIdentity> {
		use redb::ReadableDatabase;
		let db = self.db.test_handle();
		let txn = db.begin_read().unwrap();
		let identities = txn.open_table(FINALIZATION_IDENTITIES).unwrap();
		identities
			.get(key(write_id, tenant_id).as_slice())
			.unwrap()
			.map(|value| FinalizationIdentity::decode(value.value()).unwrap())
	}

	/// Set or clear an identity row directly, beside whatever outcome row the key holds.
	pub(crate) fn put_raw_identity_for_test(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
		identity: Option<FinalizationIdentity>,
	) {
		let txn = self.db.test_handle().begin_write().unwrap();
		{
			let mut identities = txn.open_table(FINALIZATION_IDENTITIES).unwrap();
			let key = key(write_id, tenant_id);
			match identity {
				Some(identity) => {
					identities
						.insert(key.as_slice(), identity.0.as_slice())
						.unwrap();
				}
				None => {
					identities.remove(key.as_slice()).unwrap();
				}
			}
		}
		txn.commit().unwrap();
	}

	/// Replace an outcome row's bytes directly, as a damaged store would hold them.
	/// The identity row is left as it is.
	pub(crate) fn put_raw_outcome_for_test(
		&self,
		write_id: ClientWriteId,
		tenant_id: TenantId,
		bytes: &[u8],
	) {
		let txn = self.db.test_handle().begin_write().unwrap();
		{
			let mut outcomes = txn.open_table(OUTCOMES).unwrap();
			outcomes
				.insert(key(write_id, tenant_id).as_slice(), bytes)
				.unwrap();
		}
		txn.commit().unwrap();
	}
}

#[cfg(test)]
pub(crate) fn now_ms_for_test() -> u64 {
	now_ms()
}

fn outcome_store_registry() -> &'static StdMutex<HashMap<PathBuf, Weak<MutationOutcomeStore>>> {
	static REGISTRY: OnceLock<StdMutex<HashMap<PathBuf, Weak<MutationOutcomeStore>>>> =
		OnceLock::new();
	REGISTRY.get_or_init(|| StdMutex::new(HashMap::new()))
}

fn operation_identity_is_expired(write_id: ClientWriteId, now_ms: u64) -> bool {
	let Some(issued_at_ms) = write_id.issued_unix_millis() else {
		// Legacy SDK identities are UUIDv4 session ids. They retain their historical
		// cache semantics; ADR 542's permanent post-reclaim rejection applies to the
		// Toron SQL/Rune mutation identities, which are UUIDv7 by construction.
		return false;
	};
	let ttl = u64::from(write_id.idempotency_ttl_ms.clamp(1_000, 300_000));
	issued_at_ms.saturating_add(ttl) <= now_ms
}

fn prune_expired(table: &mut redb::Table<'_, &[u8], u64>, now: u64) -> std::io::Result<()> {
	let horizon = now.saturating_sub(EXPIRED_TOMBSTONE_HORIZON_MS);
	let mut rows = table
		.iter()
		.map_err(redb_to_io)?
		.map(|entry| {
			let (key, value) = entry.map_err(redb_to_io)?;
			Ok((key.value().to_vec(), value.value()))
		})
		.collect::<std::io::Result<Vec<_>>>()?;
	rows.sort_by_key(|(_, expired_at)| *expired_at);
	let capacity_drop = rows.len().saturating_sub(EXPIRED_TOMBSTONE_CAPACITY);
	for (index, (key, expired_at)) in rows.into_iter().enumerate() {
		if index < capacity_drop || expired_at <= horizon {
			let _ = table.remove(key.as_slice()).map_err(redb_to_io)?;
		}
	}
	Ok(())
}

fn prune_outcomes(
	outcomes: &mut redb::Table<'_, &[u8], &[u8]>,
	expiry: &mut redb::Table<'_, &[u8], &[u8]>,
	expired: &mut redb::Table<'_, &[u8], u64>,
	identities: &mut redb::Table<'_, &[u8], &[u8]>,
	pins: &redb::Table<'_, &[u8], u64>,
	now: u64,
	capacity: usize,
) -> std::io::Result<()> {
	let pinned_outcomes = pins
		.iter()
		.map_err(redb_to_io)?
		.filter_map(|entry| entry.ok())
		.filter(|(pin_key, _)| outcomes.get(pin_key.value()).ok().flatten().is_some())
		.count() as u64;
	let mut capacity_drop = outcomes
		.len()
		.map_err(redb_to_io)?
		.saturating_sub(pinned_outcomes)
		.saturating_sub(u64::try_from(capacity).unwrap_or(u64::MAX));
	loop {
		let Some((expiry_row, outcome_key, expires_at)) =
			oldest_unpinned_outcome_expiry(expiry, pins)?
		else {
			break;
		};
		if capacity_drop == 0 && expires_at > now {
			break;
		}
		let _ = expiry.remove(expiry_row.as_slice()).map_err(redb_to_io)?;
		let _ = outcomes
			.remove(outcome_key.as_slice())
			.map_err(redb_to_io)?;
		let _ = identities
			.remove(outcome_key.as_slice())
			.map_err(redb_to_io)?;
		expired
			.insert(outcome_key.as_slice(), now)
			.map_err(redb_to_io)?;
		capacity_drop = capacity_drop.saturating_sub(1);
	}
	Ok(())
}

fn oldest_unpinned_outcome_expiry(
	expiry: &redb::Table<'_, &[u8], &[u8]>,
	pins: &redb::Table<'_, &[u8], u64>,
) -> std::io::Result<Option<(Vec<u8>, [u8; WRITE_KEY_LEN], u64)>> {
	let mut rows = expiry.iter().map_err(redb_to_io)?;
	for entry in &mut rows {
		let (key, _) = entry.map_err(redb_to_io)?;
		let encoded = key.value().to_vec();
		let (expires_at, outcome_key) = decode_expiry_key(&encoded)?;
		if pins
			.get(outcome_key.as_slice())
			.map_err(redb_to_io)?
			.is_none()
		{
			return Ok(Some((encoded, outcome_key, expires_at)));
		}
	}
	Ok(None)
}

pub(crate) fn mutation_outcomes_path(dir: &Path) -> PathBuf {
	dir.join("mutation_outcomes.redb")
}

fn key(write_id: ClientWriteId, tenant_id: TenantId) -> [u8; WRITE_KEY_LEN] {
	let mut key = [0_u8; WRITE_KEY_LEN];
	key[..8].copy_from_slice(&tenant_id.get().to_le_bytes());
	key[8..].copy_from_slice(&write_id.canonical_idempotency_bytes());
	key
}

fn expiry_key(expires_at_ms: u64, outcome_key: [u8; WRITE_KEY_LEN]) -> [u8; 40] {
	let mut key = [0_u8; 40];
	key[..8].copy_from_slice(&expires_at_ms.to_be_bytes());
	key[8..].copy_from_slice(&outcome_key);
	key
}

fn decode_expiry_key(key: &[u8]) -> std::io::Result<(u64, [u8; WRITE_KEY_LEN])> {
	if key.len() != 40 {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"mutation outcome expiry key width is {}, expected 40",
				key.len()
			),
		));
	}
	let expires_at_ms = u64::from_be_bytes(key[..8].try_into().expect("eight-byte expiry"));
	let mut outcome_key = [0_u8; WRITE_KEY_LEN];
	outcome_key.copy_from_slice(&key[8..]);
	Ok((expires_at_ms, outcome_key))
}

pub(crate) fn is_committed(outcome: &DurableMutationOutcome) -> std::io::Result<bool> {
	let response = outcome.response()?;
	Ok(response.status == crate::schema::WriteStatus::OK
		&& response.mutation_commit_knowledge()
			== crate::schema::MutationCommitKnowledge::COMMITTED)
}

fn decode(bytes: &[u8]) -> std::io::Result<DurableMutationOutcome> {
	postcard::from_bytes(bytes).map_err(|err| {
		Error::new(
			ErrorKind::InvalidData,
			format!("decode mutation outcome: {err}"),
		)
	})
}

fn now_ms() -> u64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or_default()
		.as_millis()
		.try_into()
		.unwrap_or(u64::MAX)
}

fn redb_to_io(error: impl std::fmt::Display) -> std::io::Error {
	Error::other(format!("redb mutation outcome error: {error}"))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::schema::{
		HybridTimestamp, MutationCommitKnowledge, MutationStopReason, NodeId, WriteStatus,
	};
	use redb::ReadableDatabase;

	fn write_id(sequence_no: u64, ttl: u32) -> ClientWriteId {
		ClientWriteId {
			client_uuid: [7; 16],
			sequence_no,
			idempotency_ttl_ms: ttl,
			_pad: 0,
		}
	}

	fn v7_write_id(issued_at_ms: u64, ttl: u32) -> ClientWriteId {
		let mut client_uuid = [0_u8; 16];
		client_uuid[..6].copy_from_slice(&issued_at_ms.to_be_bytes()[2..]);
		client_uuid[6] = 0x70;
		client_uuid[8] = 0x80;
		ClientWriteId {
			client_uuid,
			sequence_no: 0,
			idempotency_ttl_ms: ttl,
			_pad: 0,
		}
	}

	fn response(id: ClientWriteId) -> WriteResponseMeta {
		WriteResponseMeta {
			status: WriteStatus::WRITE_DEADLINE_EXCEEDED,
			_pad1: [0; 7],
			log_index: 0,
			term: 0,
			epoch: 1,
			commit_hlc: HybridTimestamp {
				physical_ms: 1,
				logical: 0,
				node_id: 1,
			},
			leader_hint: NodeId {
				id: 1,
				_reserved: 0,
			},
			echoed_write_id: id,
			has_finalization: 0,
			_pad2: [0; 7],
		}
		.with_mutation_outcome(
			MutationCommitKnowledge::INDETERMINATE,
			MutationStopReason::DEADLINE,
		)
	}

	#[tokio::test]
	async fn durable_outcome_survives_reopen_with_both_axes() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes");
		let path = path_dir.join("store.redb");
		let id = write_id(1, 60_000);
		let store = MutationOutcomeStore::open(&path).unwrap();
		store
			.upsert(
				DurableMutationOutcome::new(id, TenantId::new(1), response(id), None, None),
				None,
			)
			.await
			.unwrap();
		drop(store);
		let reopened = MutationOutcomeStore::open(&path).unwrap();
		let MutationResolution::Present(outcome, _) =
			reopened.resolve(id, TenantId::new(1)).await.unwrap()
		else {
			panic!("outcome must survive restart");
		};
		let response = outcome.response().unwrap();
		assert_eq!(
			response.mutation_stop_reason(),
			MutationStopReason::DEADLINE
		);
		assert_eq!(
			response.mutation_commit_knowledge(),
			MutationCommitKnowledge::INDETERMINATE
		);
	}

	#[tokio::test]
	async fn adr548_pin_survives_restart_and_retains_expired_outcome_until_acknowledged() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes-pin");
		let path = path_dir.join("store.redb");
		let id = write_id(548, 1_000);
		let tenant = TenantId::new(1);
		let store = MutationOutcomeStore::open(&path).unwrap();
		store.pin(id, tenant).await.unwrap();
		let mut outcome = DurableMutationOutcome::new(id, tenant, response(id), None, None);
		outcome.expires_at_ms = now_ms().saturating_sub(1);
		store.upsert(outcome, None).await.unwrap();
		drop(store);

		let reopened = MutationOutcomeStore::open(&path).unwrap();
		assert!(matches!(
			reopened.resolve(id, tenant).await.unwrap(),
			MutationResolution::Present(_, None)
		));
		reopened.acknowledge_pin(id, tenant).await.unwrap();
		assert_eq!(
			reopened.resolve(id, tenant).await.unwrap(),
			MutationResolution::Expired
		);
	}

	#[tokio::test]
	async fn adr548_pin_capacity_refuses_independently_of_outcome_capacity() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes-pin-capacity");
		let path = path_dir.join("store.redb");
		let tenant = TenantId::new(1);
		let store = MutationOutcomeStore::open(&path).unwrap();
		let txn = store.db.test_handle().begin_write().unwrap();
		{
			let mut pins = txn.open_table(PINS).unwrap();
			for sequence in 0..OUTCOME_PIN_CAPACITY {
				let key = key(write_id(sequence as u64, 1_000), tenant);
				pins.insert(key.as_slice(), 0).unwrap();
			}
		}
		txn.commit().unwrap();

		let error = store
			.pin(write_id(OUTCOME_PIN_CAPACITY as u64, 1_000), tenant)
			.await
			.expect_err("the independent pin ceiling must refuse before insertion");
		assert_eq!(error.kind(), ErrorKind::WouldBlock);
		let txn = store.db.test_handle().begin_read().unwrap();
		assert_eq!(
			txn.open_table(PINS).unwrap().len().unwrap(),
			OUTCOME_PIN_CAPACITY as u64
		);
	}

	#[tokio::test]
	async fn reclaimed_v7_operation_never_becomes_a_new_mutation() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes-expired");
		let path = path_dir.join("store.redb");
		let now = now_ms();
		let id = v7_write_id(now.saturating_sub(2_000), 1_000);
		let store = MutationOutcomeStore::open(&path).unwrap();
		assert_eq!(
			store.resolve(id, TenantId::new(1)).await.unwrap(),
			MutationResolution::Expired,
			"bounded tombstone reclamation must never authorize an old UUIDv7 mutation"
		);
	}

	#[tokio::test]
	async fn tenant_scope_cannot_resolve_another_tenants_operation() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes-tenant");
		let path = path_dir.join("store.redb");
		let id = write_id(9, 60_000);
		let store = MutationOutcomeStore::open(&path).unwrap();
		store
			.upsert(
				DurableMutationOutcome::new(id, TenantId::new(1), response(id), None, None),
				None,
			)
			.await
			.unwrap();
		assert_eq!(
			store.resolve(id, TenantId::new(2)).await.unwrap(),
			MutationResolution::Unknown
		);
		store
			.upsert(
				DurableMutationOutcome::new(
					id,
					TenantId::new(2),
					response(id),
					None,
					Some([1, 2, 3]),
				),
				None,
			)
			.await
			.unwrap();
		assert!(matches!(
			store.resolve(id, TenantId::new(1)).await.unwrap(),
			MutationResolution::Present(_, _)
		));
		assert!(matches!(
			store.resolve(id, TenantId::new(2)).await.unwrap(),
			MutationResolution::Present(_, _)
		));
	}

	#[test]
	fn terminal_capacity_evicts_oldest_into_expired_evidence() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes-capacity");
		let path = path_dir.join("store.redb");
		let store = MutationOutcomeStore::open(path).unwrap();
		let tenant = TenantId::new(1);
		let txn = store.db.test_handle().begin_write().unwrap();
		{
			let mut outcomes = txn.open_table(OUTCOMES).unwrap();
			let mut expiry = txn.open_table(OUTCOME_EXPIRY).unwrap();
			let mut expired = txn.open_table(EXPIRED).unwrap();
			let mut identities = txn.open_table(FINALIZATION_IDENTITIES).unwrap();
			let pins = txn.open_table(PINS).unwrap();
			for sequence in 0..3 {
				let id = write_id(sequence, 60_000);
				let mut outcome = DurableMutationOutcome::new(id, tenant, response(id), None, None);
				outcome.expires_at_ms = 10_000 + sequence;
				let encoded = postcard::to_stdvec(&outcome).unwrap();
				let key = key(id, tenant);
				outcomes.insert(key.as_slice(), encoded.as_slice()).unwrap();
				let expiry_key = expiry_key(outcome.expires_at_ms, key);
				let empty: &[u8] = &[];
				expiry.insert(expiry_key.as_slice(), empty).unwrap();
			}
			prune_outcomes(
				&mut outcomes,
				&mut expiry,
				&mut expired,
				&mut identities,
				&pins,
				1,
				2,
			)
			.unwrap();
			assert_eq!(outcomes.len().unwrap(), 2);
			assert!(
				expired
					.get(key(write_id(0, 60_000), tenant).as_slice())
					.unwrap()
					.is_some()
			);
		}
		txn.commit().unwrap();
	}

	fn finalization(physical_ms: u64) -> crate::consensus::TenantFinalization {
		crate::consensus::TenantFinalization {
			marker: crate::schema::FinalizationMarker {
				log_index: 0,
				term: 0,
				epoch: 3,
				commit_hlc: HybridTimestamp {
					physical_ms,
					logical: 1,
					node_id: 1,
				},
				payload_hash: [9; 32],
				e_safe_index: 0,
				durability: crate::schema::DurabilityLevel(0),
				_pad: [0; 7],
			},
			tenant_id: TenantId::new(1),
			key_identity: crate::schema::Identity::new([5; 32]),
			charged_bytes: 64,
			record_count: 1,
		}
	}

	fn identities_len(store: &MutationOutcomeStore) -> u64 {
		let txn = store.db.test_handle().begin_read().unwrap();
		txn.open_table(FINALIZATION_IDENTITIES)
			.unwrap()
			.len()
			.unwrap()
	}

	#[test]
	fn adr0153_identity_covers_each_matched_field_and_ignores_coordinates() {
		let base = finalization(100);
		let identity = FinalizationIdentity::of(&base);
		let mut coordinates = base.clone();
		coordinates.marker.log_index = 41;
		coordinates.marker.term = 7;
		coordinates.marker.e_safe_index = 41;
		assert_eq!(FinalizationIdentity::of(&coordinates), identity);

		let variants: Vec<(&str, crate::consensus::TenantFinalization)> = vec![
			("tenant", {
				let mut f = base.clone();
				f.tenant_id = TenantId::new(2);
				f
			}),
			("key identity", {
				let mut f = base.clone();
				f.key_identity = crate::schema::Identity::new([6; 32]);
				f
			}),
			("charged bytes", {
				let mut f = base.clone();
				f.charged_bytes = 65;
				f
			}),
			("record count", {
				let mut f = base.clone();
				f.record_count = 2;
				f
			}),
			("epoch", {
				let mut f = base.clone();
				f.marker.epoch = 4;
				f
			}),
			("commit hlc physical", {
				let mut f = base.clone();
				f.marker.commit_hlc.physical_ms = 101;
				f
			}),
			("commit hlc logical", {
				let mut f = base.clone();
				f.marker.commit_hlc.logical = 2;
				f
			}),
			("commit hlc node", {
				let mut f = base.clone();
				f.marker.commit_hlc.node_id = 2;
				f
			}),
			("payload hash", {
				let mut f = base.clone();
				f.marker.payload_hash = [8; 32];
				f
			}),
			("durability", {
				let mut f = base.clone();
				f.marker.durability = crate::schema::DurabilityLevel(1);
				f
			}),
		];
		for (field, variant) in variants {
			assert_ne!(
				FinalizationIdentity::of(&variant),
				identity,
				"changing the {field} must change the identity"
			);
		}
	}

	#[tokio::test]
	async fn adr0153_identity_row_follows_its_outcome_row() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes-identity");
		let store = MutationOutcomeStore::open(path_dir.join("store.redb")).unwrap();
		let tenant = TenantId::new(1);
		let identity = FinalizationIdentity::of(&finalization(100));

		// An upsert with an identity records it.
		let replaced = write_id(1, 60_000);
		store
			.upsert(
				DurableMutationOutcome::new(
					replaced,
					tenant,
					response(replaced),
					None,
					Some([1, 0, 0]),
				),
				Some(identity),
			)
			.await
			.unwrap();
		assert_eq!(
			store.stored_identity_for_test(replaced, tenant),
			Some(identity)
		);
		assert!(matches!(
			store.resolve(replaced, tenant).await.unwrap(),
			MutationResolution::Present(_, Some(found)) if found == identity
		));

		// A replacement without one removes it.
		store
			.upsert(
				DurableMutationOutcome::new(replaced, tenant, response(replaced), None, None),
				None,
			)
			.await
			.unwrap();
		assert_eq!(store.stored_identity_for_test(replaced, tenant), None);
		assert!(matches!(
			store.resolve(replaced, tenant).await.unwrap(),
			MutationResolution::Present(_, None)
		));

		// The expiry removal in `resolve` removes it with the outcome. The row is pinned while it
		// is expired, since a store write prunes an unpinned expired row at once; acknowledging
		// the pin leaves it awaiting `resolve`.
		let expiring = write_id(2, 60_000);
		store
			.upsert(
				DurableMutationOutcome::new(
					expiring,
					tenant,
					response(expiring),
					None,
					Some([1, 0, 0]),
				),
				Some(identity),
			)
			.await
			.unwrap();
		store.pin(expiring, tenant).await.unwrap();
		store.expire_for_test(expiring, tenant).await;
		store.acknowledge_pin(expiring, tenant).await.unwrap();
		assert!(store.stored_outcome_for_test(expiring, tenant).is_some());
		assert_eq!(
			store.stored_identity_for_test(expiring, tenant),
			Some(identity)
		);
		assert_eq!(
			store.resolve(expiring, tenant).await.unwrap(),
			MutationResolution::Expired
		);
		assert!(store.stored_outcome_for_test(expiring, tenant).is_none());
		assert_eq!(store.stored_identity_for_test(expiring, tenant), None);
		assert_eq!(identities_len(&store), 0);

		// Capacity pruning removes it with the outcome it evicts.
		let txn = store.db.test_handle().begin_write().unwrap();
		{
			let mut outcomes = txn.open_table(OUTCOMES).unwrap();
			let mut expiry = txn.open_table(OUTCOME_EXPIRY).unwrap();
			let mut expired = txn.open_table(EXPIRED).unwrap();
			let mut identities = txn.open_table(FINALIZATION_IDENTITIES).unwrap();
			let pins = txn.open_table(PINS).unwrap();
			for sequence in 10..13 {
				let id = write_id(sequence, 60_000);
				let mut outcome = DurableMutationOutcome::new(id, tenant, response(id), None, None);
				outcome.expires_at_ms = 10_000 + sequence;
				let encoded = postcard::to_stdvec(&outcome).unwrap();
				let key = key(id, tenant);
				outcomes.insert(key.as_slice(), encoded.as_slice()).unwrap();
				identities
					.insert(key.as_slice(), identity.0.as_slice())
					.unwrap();
				let expiry_key = expiry_key(outcome.expires_at_ms, key);
				let empty: &[u8] = &[];
				expiry.insert(expiry_key.as_slice(), empty).unwrap();
			}
			prune_outcomes(
				&mut outcomes,
				&mut expiry,
				&mut expired,
				&mut identities,
				&pins,
				1,
				3,
			)
			.unwrap();
			assert!(
				outcomes
					.get(key(write_id(10, 60_000), tenant).as_slice())
					.unwrap()
					.is_none()
			);
			assert!(
				identities
					.get(key(write_id(10, 60_000), tenant).as_slice())
					.unwrap()
					.is_none()
			);
		}
		txn.commit().unwrap();

		// No identity row remains without its outcome row.
		let txn = store.db.test_handle().begin_read().unwrap();
		let outcomes = txn.open_table(OUTCOMES).unwrap();
		let identities = txn.open_table(FINALIZATION_IDENTITIES).unwrap();
		for entry in identities.iter().unwrap() {
			let (identity_key, _) = entry.unwrap();
			assert!(
				outcomes.get(identity_key.value()).unwrap().is_some(),
				"an identity row outlived its outcome row"
			);
		}
	}

	#[tokio::test]
	async fn adr0153_an_attempts_own_outcome_is_stored_only_where_resolve_finds_the_operation_open()
	{
		let path_dir =
			crate::test_support::TestDir::new("wendelon-mutation-outcomes-keep-committed");
		let store = MutationOutcomeStore::open(path_dir.join("store.redb")).unwrap();
		let tenant = TenantId::new(1);
		let id = write_id(154, 60_000);
		let mut committed = response(id);
		committed.status = WriteStatus::OK;
		let committed = committed
			.with_mutation_outcome(MutationCommitKnowledge::COMMITTED, MutationStopReason::NONE);
		let identity = FinalizationIdentity([0x15; FINALIZATION_IDENTITY_LEN]);
		let winner = DurableMutationOutcome::new(id, tenant, committed, None, Some([1, 0, 0]));
		store.upsert(winner.clone(), Some(identity)).await.unwrap();

		// An attempt's own outcome does not replace the committed one; it is handed back.
		let late = DurableMutationOutcome::new(id, tenant, response(id), None, Some([0, 1, 0]));
		assert_eq!(
			store
				.upsert_attempt_outcome(late.clone(), None)
				.await
				.unwrap(),
			Some(PriorOutcome::Committed(winner.clone()))
		);
		assert_eq!(
			store.stored_outcome_for_test(id, tenant),
			Some(winner.clone())
		);
		assert_eq!(store.stored_identity_for_test(id, tenant), Some(identity));

		// Over an outcome that is not committed, the conditional write stores as `upsert` does.
		let other = write_id(155, 60_000);
		let unresolved = DurableMutationOutcome::new(other, tenant, response(other), None, None);
		store.upsert(unresolved, Some(identity)).await.unwrap();
		let replacement =
			DurableMutationOutcome::new(other, tenant, response(other), None, Some([0, 0, 1]));
		assert_eq!(
			store
				.upsert_attempt_outcome(replacement.clone(), None)
				.await
				.unwrap(),
			None
		);
		assert_eq!(
			store.stored_outcome_for_test(other, tenant),
			Some(replacement)
		);
		assert_eq!(store.stored_identity_for_test(other, tenant), None);

		// `upsert`, the completion's write, still replaces a committed outcome.
		store.upsert(late.clone(), None).await.unwrap();
		assert_eq!(store.stored_outcome_for_test(id, tenant), Some(late));

		// A committed outcome past its TTL is judged as `resolve` judges it. Pinned, it is live:
		// it is kept, and returned.
		let aged = write_id(156, 60_000);
		let aged_winner =
			DurableMutationOutcome::new(aged, tenant, committed, None, Some([1, 0, 0]));
		store.upsert(aged_winner, Some(identity)).await.unwrap();
		store.pin(aged, tenant).await.unwrap();
		store.expire_for_test(aged, tenant).await;
		let aged_winner = store
			.stored_outcome_for_test(aged, tenant)
			.expect("a pinned row outlives its TTL");
		assert!(aged_winner.expires_at_ms < now_ms());
		let aged_late =
			DurableMutationOutcome::new(aged, tenant, response(aged), None, Some([0, 1, 0]));
		assert_eq!(
			store
				.upsert_attempt_outcome(aged_late.clone(), None)
				.await
				.unwrap(),
			Some(PriorOutcome::Committed(aged_winner.clone()))
		);
		assert_eq!(
			store.stored_outcome_for_test(aged, tenant),
			Some(aged_winner.clone())
		);
		assert_eq!(store.stored_identity_for_test(aged, tenant), Some(identity));

		// Unpinned, the row is still present, awaiting pruning, but `resolve` would answer it
		// as expired. The conditional write expires it as `resolve` does, and neither serves
		// it nor stores the late outcome over it.
		store.acknowledge_pin(aged, tenant).await.unwrap();
		assert_eq!(
			store.stored_outcome_for_test(aged, tenant),
			Some(aged_winner)
		);
		assert_eq!(
			store.upsert_attempt_outcome(aged_late, None).await.unwrap(),
			Some(PriorOutcome::Expired)
		);
		assert_eq!(store.stored_outcome_for_test(aged, tenant), None);
		assert_eq!(store.stored_identity_for_test(aged, tenant), None);

		// With only the expiry tombstone left, a later attempt's committed no-op is not stored
		// either: the operation stays expired.
		let mut noop = response(aged);
		noop.status = WriteStatus::OK;
		let noop = noop
			.with_mutation_outcome(MutationCommitKnowledge::COMMITTED, MutationStopReason::NONE);
		assert_eq!(
			store
				.upsert_attempt_outcome(
					DurableMutationOutcome::new(aged, tenant, noop, None, Some([0, 1, 0])),
					None,
				)
				.await
				.unwrap(),
			Some(PriorOutcome::Expired)
		);
		assert_eq!(store.stored_outcome_for_test(aged, tenant), None);
		assert_eq!(store.stored_identity_for_test(aged, tenant), None);
		assert_eq!(
			store.resolve(aged, tenant).await.unwrap(),
			MutationResolution::Expired
		);

		// With no row and no tombstone, a UUIDv7 identity past its TTL is expired too, as
		// `resolve` classifies it; one within its TTL is stored.
		let now = now_ms();
		let stale = v7_write_id(now.saturating_sub(2_000), 1_000);
		assert_eq!(
			store
				.upsert_attempt_outcome(
					DurableMutationOutcome::new(stale, tenant, noop, None, Some([0, 1, 0])),
					None,
				)
				.await
				.unwrap(),
			Some(PriorOutcome::Expired)
		);
		assert_eq!(store.stored_outcome_for_test(stale, tenant), None);
		assert_eq!(
			store.resolve(stale, tenant).await.unwrap(),
			MutationResolution::Expired
		);
		let fresh = v7_write_id(now, 60_000);
		let fresh_noop = DurableMutationOutcome::new(fresh, tenant, noop, None, Some([0, 1, 0]));
		assert_eq!(
			store
				.upsert_attempt_outcome(fresh_noop.clone(), None)
				.await
				.unwrap(),
			None
		);
		assert_eq!(
			store.stored_outcome_for_test(fresh, tenant),
			Some(fresh_noop)
		);

		// A row past its TTL that is not committed is expired the same way, and not replaced.
		let lapsed = write_id(157, 60_000);
		store
			.upsert(
				DurableMutationOutcome::new(lapsed, tenant, response(lapsed), None, None),
				None,
			)
			.await
			.unwrap();
		store.pin(lapsed, tenant).await.unwrap();
		store.expire_for_test(lapsed, tenant).await;
		store.acknowledge_pin(lapsed, tenant).await.unwrap();
		assert!(store.stored_outcome_for_test(lapsed, tenant).is_some());
		assert_eq!(
			store
				.upsert_attempt_outcome(
					DurableMutationOutcome::new(lapsed, tenant, noop, None, Some([0, 1, 0])),
					None,
				)
				.await
				.unwrap(),
			Some(PriorOutcome::Expired)
		);
		assert_eq!(store.stored_outcome_for_test(lapsed, tenant), None);
		assert_eq!(
			store.resolve(lapsed, tenant).await.unwrap(),
			MutationResolution::Expired
		);
	}

	#[tokio::test]
	async fn adr0153_a_pinned_row_from_before_identities_still_resolves() {
		let path_dir = crate::test_support::TestDir::new("wendelon-mutation-outcomes-pre-identity");
		let store = MutationOutcomeStore::open(path_dir.join("store.redb")).unwrap();
		let tenant = TenantId::new(1);
		let id = write_id(153, 1_000);
		store.pin(id, tenant).await.unwrap();
		// The outcome's encoding is unchanged, so a row written before this change is
		// exactly a row stored with no identity row.
		let mut outcome =
			DurableMutationOutcome::new(id, tenant, response(id), None, Some([1, 0, 0]));
		outcome.expires_at_ms = now_ms().saturating_sub(1);
		let encoded_before = postcard::to_stdvec(&outcome).unwrap();
		store.upsert(outcome.clone(), None).await.unwrap();
		let txn = store.db.test_handle().begin_read().unwrap();
		let stored = txn
			.open_table(OUTCOMES)
			.unwrap()
			.get(key(id, tenant).as_slice())
			.unwrap()
			.unwrap()
			.value()
			.to_vec();
		drop(txn);
		assert_eq!(stored, encoded_before);

		let MutationResolution::Present(resolved, None) = store.resolve(id, tenant).await.unwrap()
		else {
			panic!("a pinned row past its TTL must still resolve, with no identity");
		};
		assert_eq!(resolved.delete_counts, Some([1, 0, 0]));
		assert_eq!(
			bytemuck::bytes_of(&resolved.response().unwrap()),
			bytemuck::bytes_of(&response(id))
		);

		store.put_raw_outcome_for_test(id, tenant, &[0xff, 0x01]);
		assert_eq!(
			store
				.resolve(id, tenant)
				.await
				.expect_err("malformed outcome bytes must not decode")
				.kind(),
			ErrorKind::InvalidData
		);
	}
}
