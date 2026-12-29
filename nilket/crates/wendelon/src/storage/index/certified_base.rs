//! ADR 0699 S5a: a store's certified base inventory.
//!
//! `base_active_v1` is the positive inventory of the current generation: one
//! entry per key, the key's certified winning version (a winning tombstone
//! included). `base_staged_v1` is the candidate for exactly one pending
//! target, durable before the store reports it. Activation, after the
//! generation commits, checks the staged candidate against the certificate
//! in a read snapshot and flips the table roots in one short transaction.
//! Intents and owner entries of erased parents are logically cut at the flip
//! and physically retired in bounded later transactions. An unowned version
//! is never a member; only an entry here is.
//!
//! Fencing: a candidate is staged only on the active predecessor it was built
//! from, and never replaces a candidate for a later target. A candidate stays
//! until a later target supersedes it or it is activated. Activation first
//! verifies the staged inventory in a read snapshot, then atomically flips
//! roots and records a cut and pending reclaim marker. Old-base debt and
//! cut-scoped intents are retired in bounded transactions after the flip.

#![cfg_attr(not(test), allow(dead_code))]

use super::*;
use crate::consensus::decisions::generations::{ChunkSum, chunk_sums_of};
#[cfg(test)]
use redb::ReadableTableMetadata;
use serde::{Deserialize, Serialize};

mod paged_install;
mod paged_reclaim;
pub(crate) use paged_reclaim::RECLAIM_BURST_PAGES;
pub(super) use paged_reclaim::RECLAIM_INTENT_VERSIONS;
#[cfg(test)]
#[path = "certified_base/dc351_tests.rs"]
mod dc351_tests;
mod paged_stage;
pub(crate) mod pass_stop;
pub(crate) use pass_stop::{Pass, PassStop, Stopped};

/// Proof that staged and aged table mutations are excluded from a concurrent
/// verification and root flip. Only this module can construct the token.
struct StagedSlotGuard {
	slot: tokio::sync::OwnedMutexGuard<StageSlot>,
}

/// Volatile and private to a single open. The async lock excludes other jobs.
/// The inner lock permits a shared guard to update the proof in a blocking
/// job without assuming the submitting future is still alive.
#[derive(Default)]
pub(super) struct StageSlot {
	proof: std::sync::Mutex<Option<PublishedStage>>,
}

struct PublishedStage {
	candidate: StagedCandidate,
	t: u64,
	revision: u64,
}

impl StagedSlotGuard {
	fn take_proof(&self) -> Option<PublishedStage> {
		self.slot.proof.lock().unwrap().take()
	}

	fn revoke(&self) {
		drop(self.take_proof());
	}

	fn belongs_to(&self, index: &PersistentLocalIndex) -> bool {
		std::sync::Arc::ptr_eq(
			tokio::sync::OwnedMutexGuard::mutex(&self.slot),
			&index.staged_slot_guard,
		)
	}
}

/// Raised after staged verification and before the closed intent-stripe read.
/// Its drop releases the admission barrier on every exit, including cancellation.
pub(crate) struct CutBarrier {
	state: std::sync::Arc<std::sync::Mutex<Option<(u64, u64)>>>,
	gid: u64,
	t: u64,
}

impl CutBarrier {
	pub(crate) fn gid(&self) -> u64 {
		self.gid
	}
	pub(crate) fn t(&self) -> u64 {
		self.t
	}
}

impl Drop for CutBarrier {
	fn drop(&mut self) {
		let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
		if *state == Some((self.gid, self.t)) {
			*state = None;
		}
	}
}

/// Only an index holding a raised cut barrier can create this stripe set.
/// A producer fence consumes it; callers cannot supply an arbitrary mask.
pub(crate) struct ClosedIntentStripes {
	gid: u64,
	t: u64,
	state: std::sync::Arc<std::sync::Mutex<Option<(u64, u64)>>>,
	mask: Vec<bool>,
}

/// Opaque index identity carried from the closed read into the producer fence.
pub(crate) struct CutBarrierIdentity(std::sync::Arc<std::sync::Mutex<Option<(u64, u64)>>>);

impl CutBarrierIdentity {
	pub(crate) fn matches(
		&self,
		state: &std::sync::Arc<std::sync::Mutex<Option<(u64, u64)>>>,
	) -> bool {
		std::sync::Arc::ptr_eq(&self.0, state)
	}
}

impl ClosedIntentStripes {
	pub(crate) fn gid(&self) -> u64 {
		self.gid
	}
	pub(crate) fn t(&self) -> u64 {
		self.t
	}
	pub(crate) fn identity(&self) -> CutBarrierIdentity {
		CutBarrierIdentity(self.state.clone())
	}
	pub(crate) fn mask(&self) -> &[bool] {
		&self.mask
	}
}

impl PersistentLocalIndex {
	/// D9: begin protecting the accepted-child manifests and owners before
	/// the worker's first proof read. The guard is released at the typed
	/// manifest-to-survivor transition, not at the end of the build.
	pub(crate) async fn hold_intent_proofs(&self) -> tokio::sync::OwnedRwLockReadGuard<()> {
		self.intent_proof_lease.clone().read_owned().await
	}

	/// D9: protect proof inputs from cleanup and refused/debt sweeps until the
	/// serial owner consumes or discards the worker result.
	pub(crate) async fn hold_result_proofs(&self) -> tokio::sync::OwnedRwLockReadGuard<()> {
		self.result_proof_guard.clone().read_owned().await
	}

	/// A proof-retiring step skips this pass while a worker or retained result
	/// exists. Holding this write guard through the step also orders a newly
	/// starting worker behind an already running sweep.
	pub(crate) fn try_retire_proofs(&self) -> Option<tokio::sync::OwnedRwLockWriteGuard<()>> {
		self.result_proof_guard.clone().try_write_owned().ok()
	}

	async fn lock_staged_slot(&self) -> std::sync::Arc<StagedSlotGuard> {
		std::sync::Arc::new(StagedSlotGuard {
			slot: self.staged_slot_guard.clone().lock_owned().await,
		})
	}

	async fn lock_stage_mutation(&self) -> std::sync::Arc<StagedSlotGuard> {
		let slot = self.lock_staged_slot().await;
		slot.revoke();
		slot
	}
}

fn guarded_stage_table<'txn>(
	tx: &'txn redb::WriteTransaction,
	_slot: &StagedSlotGuard,
	definition: TableDefinition<'static, &'static [u8], &'static [u8]>,
) -> std::io::Result<redb::Table<'txn, &'static [u8], &'static [u8]>> {
	_slot.revoke();
	tx.open_table(definition).map_err(redb_to_io)
}

fn read_staged_table(
	tx: &redb::ReadTransaction,
	definition: TableDefinition<'static, &'static [u8], &'static [u8]>,
) -> std::io::Result<redb::ReadOnlyTable<&'static [u8], &'static [u8]>> {
	tx.open_table(definition).map_err(redb_to_io)
}

fn guarded_stage_rename(
	tx: &redb::WriteTransaction,
	_slot: &StagedSlotGuard,
	from: TableDefinition<'static, &'static [u8], &'static [u8]>,
	to: TableDefinition<'static, &'static [u8], &'static [u8]>,
) -> std::io::Result<()> {
	_slot.revoke();
	tx.rename_table(from, to).map_err(redb_to_io)
}

fn guarded_stage_delete(
	tx: &redb::WriteTransaction,
	_slot: &StagedSlotGuard,
	definition: TableDefinition<'static, &'static [u8], &'static [u8]>,
) -> std::io::Result<bool> {
	_slot.revoke();
	tx.delete_table(definition).map_err(redb_to_io)
}

/// Test-only (DC-301): read faults injected into `activate_base`'s scans of the staged table,
/// standing in for a storage error on one row. Each is keyed by the database it applies to
/// and consumed once.
#[cfg(test)]
pub(crate) mod staged_scan_faults {
	use std::sync::Mutex;

	/// The scan a fault applies to: the check that decodes the rows, or the copy into the
	/// active table.
	#[derive(Clone, Copy, Debug, PartialEq, Eq)]
	pub(crate) enum Scan {
		Check,
		Copy,
	}

	static FAULTS: Mutex<Vec<(usize, Scan, usize)>> = Mutex::new(Vec::new());

	fn database(db: &redb::Database) -> usize {
		std::ptr::from_ref(db) as usize
	}

	/// Fails `scan`'s read of row `row` (counted from 0) in the next activation on `db`.
	pub(crate) fn arm(db: &redb::Database, scan: Scan, row: usize) {
		FAULTS
			.lock()
			.expect("staged scan faults")
			.push((database(db), scan, row));
	}

	pub(super) fn armed(db: &redb::Database) -> bool {
		FAULTS
			.lock()
			.unwrap()
			.iter()
			.any(|fault| fault.0 == database(db))
	}

	/// The row armed for `scan` on `db`, if any, consumed: taken once, before the scan.
	pub(crate) fn take(db: &redb::Database, scan: Scan) -> Option<usize> {
		let mut faults = FAULTS.lock().ok()?;
		let at = faults
			.iter()
			.position(|fault| (fault.0, fault.1) == (database(db), scan))?;
		Some(faults.swap_remove(at).2)
	}

	/// `read`, the result of the scan's next row (`*row`, then counted), or the storage error
	/// that stands for it when that row is `fault`. The caller propagates it as any row's read.
	pub(crate) fn inject<T>(
		read: std::io::Result<T>,
		fault: Option<usize>,
		scan: Scan,
		row: &mut usize,
	) -> std::io::Result<T> {
		let this = *row;
		*row += 1;
		if fault == Some(this) {
			Err(std::io::Error::other(format!(
				"injected staged-table read fault: {scan:?} row {this}"
			)))
		} else {
			read
		}
	}
}

pub(super) const BASE_ACTIVE_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("base_active_v1");
const BASE_STAGED_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("base_staged_v1");
pub(super) const BASE_META_TABLE: TableDefinition<&str, &[u8]> =
	TableDefinition::new("base_meta_v1");
/// ADR 0106 (wendelon): a replacement's recovered base pages, staged before
/// one publication. Separate from the generation's own staging.
pub(super) const BASE_RECOVERY_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("base_recovery_v1");
/// ADR 0699 S5b: positive evidence that a version is obsolete, written only by
/// the activation that made it so.
pub(super) const CLEANUP_DEBT_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("cleanup_debt_v1");

/// Wendelon ADR 0122 D3: the winners a staged candidate omitted by age, keyed by
/// their debt key, each its full base entry (key, HLC, digest and kind). Staged and
/// cleared with the candidate's own rows; never replicated.
const BASE_AGED_STAGED_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("base_aged_staged_v1");

// ADR 0168: active and verified staged roots retain their public table names;
// the explicit format marker distinguishes their new paged lifecycle from v1.
pub(super) const BASE_FORMAT_KEY: &str = "base_format";
const BASE_FORMAT_V2: &[u8] = b"2";
const STAGE_PROGRESS_TABLE: TableDefinition<&str, u64> =
	TableDefinition::new("base_stage_progress_v2");
const STAGE_PROVISIONAL_TABLE: TableDefinition<&[u8], &[u8]> =
	TableDefinition::new("base_stage_provisional_v2");
const RECLAIM_PROGRESS_TABLE: TableDefinition<&str, u64> =
	TableDefinition::new("base_reclaim_progress_v2");
const PARKED_BASE_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("base_parked_v2");

pub(super) fn ensure_base_format(
	tx: &redb::WriteTransaction,
	initialize_new: bool,
) -> std::io::Result<()> {
	let mut meta = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
	let format = meta
		.get(BASE_FORMAT_KEY)
		.map_err(redb_to_io)?
		.map(|value| value.value().to_vec());
	match format.as_deref() {
		Some(value) if value == BASE_FORMAT_V2 => Ok(()),
		Some(_) => Err(Error::new(
			ErrorKind::InvalidData,
			"unsupported base index format",
		)),
		None if initialize_new => {
			meta.insert(BASE_FORMAT_KEY, BASE_FORMAT_V2)
				.map_err(redb_to_io)?;
			Ok(())
		}
		None => Err(Error::new(ErrorKind::InvalidData, "old base index format")),
	}
}

/// DC-340 RED: stop a blocking database worker at a known point. The test
/// releases it even when its writer-progress assertion fails.
#[cfg(test)]
pub(crate) struct BasePagePause {
	pub(crate) reached: std::sync::mpsc::Sender<()>,
	pub(crate) release: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
impl BasePagePause {
	fn pause(&self) {
		let _ = self.reached.send(());
		let _ = self.release.recv();
	}
}

/// DC-339 RED: one whole-base pass under watch. It counts the rows the pass
/// visits and, when armed, holds the pass once at the next row it visits until
/// the test releases it. The hold is the same for a base of any size.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct PassWatch {
	rows: std::sync::atomic::AtomicUsize,
	visits: std::sync::atomic::AtomicUsize,
	hold: std::sync::Mutex<Option<BasePagePause>>,
}

#[cfg(test)]
impl PassWatch {
	/// Arms one hold. The receiver tells that a pass reached it; the sender
	/// releases that pass, and dropping the sender releases it too.
	pub(crate) fn arm(&self) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
		let (reached, arrived) = std::sync::mpsc::channel();
		let (release, resume) = std::sync::mpsc::channel();
		*self.hold.lock().unwrap() = Some(BasePagePause {
			reached,
			release: resume,
		});
		(arrived, release)
	}

	/// The pass begins over `rows` rows.
	pub(crate) fn begin(&self, rows: usize) {
		self.rows.store(rows, std::sync::atomic::Ordering::SeqCst);
	}

	/// The pass visits one row.
	pub(crate) fn visit(&self) {
		self.visits
			.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
		let hold = self.hold.lock().unwrap().take();
		if let Some(hold) = hold {
			hold.pause();
		}
	}

	/// The rows of the pass last begun.
	pub(crate) fn rows(&self) -> usize {
		self.rows.load(std::sync::atomic::Ordering::SeqCst)
	}

	/// Every row visited so far, by every pass under this watch.
	pub(crate) fn visits(&self) -> usize {
		self.visits.load(std::sync::atomic::Ordering::SeqCst)
	}
}

/// A source-visible observation of one completed index write transaction.
/// GREEN records every page, flip and reclaim transaction through guarded
/// helpers; a missing transaction is a source-review failure.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct WriteTxRecord {
	pub(crate) phase: &'static str,
	pub(crate) publication: bool,
	pub(crate) rows: usize,
	pub(crate) bytes: usize,
	pub(crate) freed_value_bytes: usize,
	pub(crate) nonempty_whole_table_ops: usize,
	pub(crate) immediate: bool,
}

#[cfg(test)]
impl WriteTxRecord {
	fn new(phase: &'static str, immediate: bool) -> Self {
		Self {
			phase,
			immediate,
			..Self::default()
		}
	}

	fn insert(&mut self, key: &[u8], value: &[u8]) {
		self.rows += 1;
		self.bytes += key.len() + value.len();
	}

	fn remove(&mut self, key: &[u8], value: &[u8]) {
		// redb 4.1.0 frees a single large-value leaf by its PageNumber; a
		// removal writes the key/path, not the freed value bytes. Keep the
		// freed size separately visible in the diagnostic census.
		self.rows += 1;
		self.bytes += key.len();
		self.freed_value_bytes += value.len();
	}

	fn whole_table_clear(
		&mut self,
		table: &redb::Table<'_, &'static [u8], &'static [u8]>,
	) -> std::io::Result<()> {
		let removed = table.len().map_err(redb_to_io)? as usize;
		self.rows = self.rows.saturating_add(removed);
		self.nonempty_whole_table_ops += usize::from(removed > 0);
		Ok(())
	}
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct WriteTxBudget {
	/// DC-341: record only on the index armed by the cluster control.
	pub(crate) stage_attempts: std::sync::OnceLock<std::sync::Mutex<Vec<StageAttempt>>>,
	pub(crate) records: std::sync::Mutex<Vec<WriteTxRecord>>,
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StageAttempt {
	pub(crate) gid: u64,
	pub(crate) target: [u8; 32],
	pub(crate) result: Result<(), StageRefusal>,
}

#[cfg(test)]
impl WriteTxBudget {
	fn record(&self, record: WriteTxRecord) {
		self.records.lock().unwrap().push(record);
	}

	pub(crate) fn snapshot(&self) -> Vec<WriteTxRecord> {
		self.records.lock().unwrap().clone()
	}
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PagePhase {
	Stage,
	Reclaim,
}

#[cfg(test)]
pub(crate) fn page_committed(
	crash_after_page: &std::sync::Arc<std::sync::Mutex<Option<(PagePhase, u32)>>>,
	phase: PagePhase,
	page: u32,
	cursor_rows: u64,
) {
	if crash_after_page.lock().unwrap().is_some() && (page == 32 || page == 35) {
		eprintln!("DC340_PAGE{page}={cursor_rows}");
	}
	if *crash_after_page.lock().unwrap() == Some((phase, page)) {
		// This is a child test process. Skip redb's Drop and its durable close.
		unsafe { libc::_exit(86) }
	}
}

/// Wendelon ADR 0122 D3: the count and canonical digest of a candidate's aged
/// omissions, staged with its metadata and re-proved before restaging, signing and
/// activation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgedEvidence {
	pub count: u64,
	pub digest: [u8; 32],
}

/// Wendelon ADR 0122 D3: the evidence of `aged`: every entry's debt key, digest and
/// kind, in debt-key order.
pub fn aged_evidence(aged: &[BaseEntry]) -> AgedEvidence {
	let mut keyed: Vec<([u8; 72], &BaseEntry)> =
		aged.iter().map(|entry| (aged_key(entry), entry)).collect();
	keyed.sort_unstable_by(|a, b| a.0.cmp(&b.0));
	let mut hasher = blake3::Hasher::new_derive_key("wendelon aged evidence v1");
	for (key, entry) in &keyed {
		hasher.update(key);
		hasher.update(&entry.row_digest);
		hasher.update(&[u8::from(entry.tombstone)]);
	}
	AgedEvidence {
		count: keyed.len() as u64,
		digest: *hasher.finalize().as_bytes(),
	}
}

/// Wendelon ADR 0122 D3: the staged aged rows, as stored.
#[cfg(test)]
fn read_aged(tx: &redb::WriteTransaction) -> std::io::Result<Vec<BaseEntry>> {
	let table = tx.open_table(BASE_AGED_STAGED_TABLE).map_err(redb_to_io)?;
	let mut aged = Vec::new();
	for row in table.iter().map_err(redb_to_io)? {
		let (_, value) = row.map_err(redb_to_io)?;
		aged.push(decode_entry(value.value())?);
	}
	Ok(aged)
}

/// [`aged_evidence`] as a pass: `Err` once `stop` is seen, and never a part of the evidence.
/// Rows already in debt-key order, as a stage and a build hand them over, are not sorted again:
/// the sort is one library call and cannot look at the stop.
pub(crate) fn aged_evidence_until(
	stop: &PassStop,
	pass: Pass,
	aged: &[BaseEntry],
) -> Result<AgedEvidence, Stopped> {
	let mut keyed: Vec<([u8; 72], &BaseEntry)> = Vec::with_capacity(aged.len());
	let mut ordered = true;
	for entry in stop.computed(pass, aged) {
		let entry = entry?;
		let key = aged_key(entry);
		ordered &= keyed.last().is_none_or(|last| last.0 <= key);
		keyed.push((key, entry));
	}
	if !ordered {
		keyed.sort_unstable_by_key(|row| row.0);
	}
	let mut hasher = blake3::Hasher::new_derive_key("wendelon aged evidence v1");
	for row in stop.computed(pass, &keyed) {
		let (key, entry) = row?;
		hasher.update(key);
		hasher.update(&entry.row_digest);
		hasher.update(&[u8::from(entry.tombstone)]);
	}
	Ok(AgedEvidence {
		count: keyed.len() as u64,
		digest: *hasher.finalize().as_bytes(),
	})
}

/// The debt key an aged entry's debt would carry.
fn aged_key(entry: &BaseEntry) -> [u8; 72] {
	VersionKey {
		tenant: entry.tenant,
		table: entry.table,
		key_identity: entry.key_identity,
		hlc: entry.hlc,
	}
	.debt_bytes()
}

/// One version's identity: tenant, table, key and full HLC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VersionKey {
	pub tenant: TenantId,
	pub table: TableObjectId,
	pub key_identity: [u8; 32],
	pub hlc: HybridTimestamp,
}

/// A stored version as the index knows it: tenant, key identity and full
/// HLC. A row identity is derived from its table, so this names one version;
/// the table comes from positive evidence (the debt record).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VersionRef {
	pub tenant: TenantId,
	pub key_identity: [u8; 32],
	pub hlc: HybridTimestamp,
}

impl VersionRef {
	/// The debt-table key prefix of every table's debt for this version.
	fn debt_prefix(&self) -> [u8; 56] {
		let mut prefix = [0u8; 56];
		prefix[..8].copy_from_slice(&self.tenant.get().to_le_bytes());
		prefix[8..40].copy_from_slice(&self.key_identity);
		prefix[40..48].copy_from_slice(&self.hlc.physical_ms.to_le_bytes());
		prefix[48..52].copy_from_slice(&self.hlc.logical.to_le_bytes());
		prefix[52..56].copy_from_slice(&self.hlc.node_id.to_le_bytes());
		prefix
	}
}

impl VersionKey {
	pub fn version_ref(&self) -> VersionRef {
		VersionRef {
			tenant: self.tenant,
			key_identity: self.key_identity,
			hlc: self.hlc,
		}
	}

	/// The owner-table key of this version.
	fn owner_bytes(&self) -> [u8; 72] {
		super::parent_intents::owner_key_for_base(self.tenant, &self.as_owned([0; 32]))
	}

	/// The debt-table key: tenant, key, HLC, then table, so one version's debt
	/// is found by prefix.
	fn debt_bytes(&self) -> [u8; 72] {
		let mut key = [0u8; 72];
		key[..56].copy_from_slice(&self.version_ref().debt_prefix());
		key[56..].copy_from_slice(self.table.as_bytes());
		key
	}

	fn from_debt_bytes(bytes: &[u8]) -> std::io::Result<Self> {
		let bytes: &[u8; 72] = bytes
			.try_into()
			.map_err(|_| Error::new(ErrorKind::InvalidData, "a debt key is not 72 bytes"))?;
		fn take<const N: usize>(bytes: &[u8; 72], at: usize) -> [u8; N] {
			bytes[at..at + N].try_into().expect("in range")
		}
		Ok(Self {
			tenant: TenantId::new(u64::from_le_bytes(take(bytes, 0))),
			key_identity: take(bytes, 8),
			hlc: HybridTimestamp {
				physical_ms: u64::from_le_bytes(take(bytes, 40)),
				logical: u32::from_le_bytes(take(bytes, 48)),
				node_id: u32::from_le_bytes(take(bytes, 52)),
			},
			table: TableObjectId::new(take(bytes, 56)),
		})
	}

	pub fn as_owned(&self, row_digest: [u8; 32]) -> super::parent_intents::OwnedVersion {
		super::parent_intents::OwnedVersion {
			table: self.table,
			key_identity: self.key_identity,
			hlc: self.hlc,
			row_digest,
		}
	}
}

/// Why a version is obsolete, with the evidence that identifies its content.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DebtRecord {
	/// The generation whose activation recorded it.
	pub gid: u64,
	/// The retired content's digest, from the manifest or the base entry.
	pub row_digest: [u8; 32],
	pub source: DebtSource,
	/// Wendelon ADR 0122 D3: the version left its base by age: its full key,
	/// digest and kind are in the activated candidate's verified aged evidence.
	/// Attribution only; the source, its producer stripe and the survivor rule are
	/// unchanged.
	pub aged: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DebtSource {
	/// A version of an erased parent that is not its key's new base entry; the
	/// intent `(rsv, ordinal)` owned it when activation retired it. Its kind
	/// follows from the version and its table's schema.
	RetiredIntent { rsv: u64, ordinal: u16 },
	/// A previous base entry displaced by another version of its key.
	DisplacedBase { tombstone: bool },
}

/// What the survivor rule reads for one stored version: its debt (with the
/// table the debt names), that table's active base entry for the key, and
/// whether an owner entry names it. Debt under more than one table is
/// ambiguous and protects the version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionFacts {
	pub debt: Option<(VersionKey, DebtRecord)>,
	pub ambiguous: bool,
	pub base: Option<BaseEntry>,
	pub owned: bool,
}

/// Facts read for exactly `candidates` in ONE index read transaction. Only
/// [`PersistentLocalIndex::version_facts`] constructs it, so a decision can
/// never pair facts from two reads, or facts read for other versions.
#[derive(Clone, Debug)]
pub struct CoherentFacts {
	active_gid: u64,
	candidates: Vec<VersionRef>,
	facts: Vec<VersionFacts>,
}

#[cfg(test)]
impl CoherentFacts {
	/// Test-only: facts as one read would return them, for a pure decision.
	pub(crate) fn for_test(
		active_gid: u64,
		candidates: Vec<VersionRef>,
		facts: Vec<VersionFacts>,
	) -> Self {
		Self {
			active_gid,
			candidates,
			facts,
		}
	}
}

impl CoherentFacts {
	/// The active generation the transaction saw.
	pub fn active_gid(&self) -> u64 {
		self.active_gid
	}

	/// The versions these facts were read for, in order.
	pub fn candidates(&self) -> &[VersionRef] {
		&self.candidates
	}

	/// The facts of `candidates()[at]`.
	pub fn get(&self, at: usize) -> &VersionFacts {
		&self.facts[at]
	}
}
const BASE_META_KEY: &str = "meta";
/// DC-269: the installed certificate's cut ([`InstalledCut`]).
const BASE_CUT_KEY: &str = "installed_cut";
/// ADR 0106 (wendelon): the certificate a recovery is installing.
const BASE_RECOVERY_KEY: &str = "recovery";
/// ADR 0106 (wendelon): the exact recovery statement, saved before first sent.
const RECOVERY_SUBMISSION_KEY: &str = "recovery_submission";

/// ADR 0106 (wendelon): a replacement's recovery statement as it will be (or
/// was) submitted: saved once, before the first send, and never re-sampled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoverySubmission {
	pub token: u128,
	pub r_new: u32,
	pub birth: [u8; 16],
	pub store: crate::consensus::StoreIncarnation,
	pub gid: u64,
	pub target_digest: Option<[u8; 32]>,
	pub k: u64,
}

/// ADR 0106 (wendelon): why a recovered base page or publication was refused.
/// Each refusal changes nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstallRefusal {
	/// The store already holds a base, a generation's staging, or active rows:
	/// only a pristine promoted store installs a recovered base.
	NotPristine,
	/// A recovery for another certificate is staged here.
	OtherCertificate,
	/// A page names a key already staged with different content.
	ConflictingEntry,
	/// The staged entries do not hash to the certificate's chunks.
	SumsMismatch,
	/// A corrected position lies in another chunk than the staged one, which the
	/// certificate binds (wendelon ADR 0156 Amendment 3).
	PositionOutsideChunk,
}

/// A key's certified version.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseEntry {
	pub tenant: TenantId,
	pub table: TableObjectId,
	pub key_identity: [u8; 32],
	pub hlc: HybridTimestamp,
	pub row_digest: [u8; 32],
	pub tombstone: bool,
	/// The version's ring position; its high byte is its chunk.
	pub position: u64,
}

impl BaseEntry {
	pub(crate) fn key(&self) -> [u8; 56] {
		base_key(self.tenant, self.table, &self.key_identity)
	}

	pub fn chunk(&self) -> usize {
		(self.position >> 56) as usize
	}

	/// The survivor's digest preimage: fixed-width fields, every one bound.
	pub fn preimage(&self) -> Vec<u8> {
		let mut preimage = Vec::with_capacity(8 + 16 + 32 + 16 + 32 + 1);
		preimage.extend_from_slice(&self.tenant.get().to_le_bytes());
		preimage.extend_from_slice(self.table.as_bytes());
		preimage.extend_from_slice(&self.key_identity);
		preimage.extend_from_slice(&self.hlc.physical_ms.to_le_bytes());
		preimage.extend_from_slice(&self.hlc.logical.to_le_bytes());
		preimage.extend_from_slice(&self.hlc.node_id.to_le_bytes());
		preimage.extend_from_slice(&self.row_digest);
		preimage.push(u8::from(self.tombstone));
		preimage
	}
}

fn base_key(tenant: TenantId, table: TableObjectId, key_identity: &[u8; 32]) -> [u8; 56] {
	let mut key = [0u8; 56];
	key[..8].copy_from_slice(&tenant.get().to_be_bytes());
	key[8..24].copy_from_slice(table.as_bytes());
	key[24..].copy_from_slice(key_identity);
	key
}

/// Every chunk's count and root over `entries`, empty chunks included.
pub fn chunk_sums<'a>(entries: impl IntoIterator<Item = &'a BaseEntry>) -> Vec<ChunkSum> {
	chunk_sums_of(
		entries
			.into_iter()
			.map(|entry| (entry.chunk(), entry.preimage())),
	)
}

/// [`chunk_sums`] as a pass: `rows` are a pass's rows, and the sums are `Err` once its stop is
/// seen. The accumulator never leaves this function unfinished.
pub(crate) fn chunk_sums_until<'a>(
	rows: impl Iterator<Item = Result<&'a BaseEntry, Stopped>>,
) -> Result<Vec<ChunkSum>, Stopped> {
	let mut chunks = crate::consensus::decisions::generations::ChunkAccumulator::new();
	for entry in rows {
		let entry = entry?;
		chunks.add(entry.chunk(), &entry.preimage());
	}
	Ok(chunks.finish())
}

/// The staged candidate for one target. Its durable encoding excludes the
/// cut, which only a live publication can bind to the inventory read-back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedCandidate {
	pub gid: u64,
	pub target_digest: [u8; 32],
	pub predecessor_gid: u64,
	pub chunks: Vec<ChunkSum>,
	/// Wendelon ADR 0121 D3: the least HLC of the candidate's governed, live
	/// entries at or above its target's floor, staged with the chunks so a
	/// reopened member reports the same value.
	pub oldest_visible: Option<crate::schema::HybridTimestamp>,
	/// Wendelon ADR 0122 D3: the evidence of the winners its build omitted by age,
	/// staged in `base_aged_staged_v1`; `None` when its policy omits nothing by age.
	pub aged: Option<AgedEvidence>,
}

/// The base's durable metadata.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseMeta {
	pub active_gid: u64,
	pub active_chunks: Vec<ChunkSum>,
	pub staged: Option<StagedCandidate>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StageRefusal {
	/// The maintenance owner stopped before the candidate was published.
	Stopped,
	/// The active base is not the predecessor the candidate was built from.
	PredecessorMoved,
	/// A candidate for a later target is staged: this worker is stale.
	Superseded,
	/// A different candidate for the same target is already staged.
	Conflicting,
	/// Two entries for one key.
	DuplicateKey,
	/// An installed old base is still being reclaimed; a second parked root
	/// cannot be admitted until its bounded worker finishes.
	PendingReclaim,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActivateRefusal {
	/// No staged candidate matches the committed certificate: behind boundary.
	NoMatchingCandidate,
	/// The staged rows do not hash to the certificate's chunks (damaged or
	/// changed staged evidence): behind boundary, nothing installed.
	StagedRowsMismatch,
	/// Wendelon ADR 0122 D3: the staged aged rows do not reproduce the staged
	/// candidate's aged evidence (count and canonical digest). Nothing installed,
	/// labelled or cleared: the old base, debt and staging stay.
	AgedEvidenceMismatch,
	/// The maintenance owner stopped while the staged rows were verified. Nothing is installed
	/// and the staged candidate stays for the next start. This says nothing about the rows: it
	/// is NOT damaged staging, and the store is not behind the boundary by it.
	Stopped,
}

/// What activation checks the staged candidate against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Activation {
	pub gid: u64,
	pub target_digest: [u8; 32],
	pub predecessor_gid: u64,
	pub chunks: Vec<ChunkSum>,
	/// Every parent reserved at or before this was erased: its intents and
	/// owner entries are retired with the activation.
	pub t: u64,
}

/// DC-269: the cut of the certificate whose base is installed here. Every
/// parent reserved at or before `t` was erased by that certificate, so no intent
/// may be begun for one. It is written in the same transaction that installs the
/// base (activation or recovered publication). A base installed without it (by
/// an earlier build) is unconfirmed: no intent is admitted until a
/// certificate-aware step confirms or writes it from the trusted certificate of
/// the installed generation and chunks ([`PersistentLocalIndex::confirm_installed_cut`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstalledCut {
	pub gid: u64,
	pub t: u64,
}

/// DC-269: the installed cut's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutState {
	/// Nothing installed (generation 0): nothing was erased.
	Genesis,
	/// The installed generation's own cut.
	Current(InstalledCut),
	/// A generation is installed, with no cut or an earlier generation's (an
	/// earlier build installed it): no intent is admitted until it is confirmed.
	Unconfirmed,
}

/// DC-269: what [`PersistentLocalIndex::confirm_installed_cut`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CutConfirmation {
	/// Another generation is installed: nothing was checked or written.
	NotInstalled,
	/// The generation is installed with other chunks: nothing was written.
	OtherBase,
	/// The installed cut equals the certificate's.
	Confirmed,
	/// The unconfirmed cut was written from the certificate.
	Upgraded,
}

/// DC-269: the cut's state against `active_gid`. A cut at genesis or for a later
/// generation than the installed one is damage, refused.
fn read_cut(
	table: &impl ReadableTable<&'static str, &'static [u8]>,
	active_gid: u64,
) -> std::io::Result<CutState> {
	let cut: Option<InstalledCut> = match table.get(BASE_CUT_KEY).map_err(redb_to_io)? {
		None => None,
		Some(bytes) => Some(
			postcard::from_bytes(bytes.value())
				.map_err(|error| Error::new(ErrorKind::InvalidData, error))?,
		),
	};
	match cut {
		None if active_gid == 0 => Ok(CutState::Genesis),
		Some(cut) if active_gid != 0 && cut.gid == active_gid => Ok(CutState::Current(cut)),
		None => Ok(CutState::Unconfirmed),
		Some(cut) if active_gid != 0 && cut.gid < active_gid => Ok(CutState::Unconfirmed),
		Some(cut) => Err(Error::new(
			ErrorKind::InvalidData,
			format!("the installed base (generation {active_gid}) has the installed cut {cut:?}"),
		)),
	}
}

/// The installed cut is the logical retirement boundary even while physical
/// intent and owner pages are still pending reclamation.
pub(super) fn logical_cut_in(tx: &redb::ReadTransaction) -> std::io::Result<Option<u64>> {
	let table = match tx.open_table(BASE_META_TABLE) {
		Ok(table) => table,
		Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
		Err(error) => return Err(redb_to_io(error)),
	};
	Ok(match read_cut(&table, installed_gid(&table)?)? {
		CutState::Current(cut) => Some(cut.t),
		CutState::Genesis | CutState::Unconfirmed => None,
	})
}

/// DC-269: the admission read, in the transaction that would begin an intent:
/// the installed generation alone (the first field of the stored metadata, a
/// varint) and the small cut row; never the chunk vectors.
pub(super) fn admission_cut_in(tx: &redb::WriteTransaction) -> std::io::Result<CutState> {
	let table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
	let active_gid = match table.get(BASE_META_KEY).map_err(redb_to_io)? {
		None => 0,
		Some(bytes) => {
			postcard::take_from_bytes::<u64>(bytes.value())
				.map_err(|error| Error::new(ErrorKind::InvalidData, error))?
				.0
		}
	};
	read_cut(&table, active_gid)
}

/// DC-269: records `cut` with the base installed in the same transaction.
fn write_cut(
	table: &mut redb::Table<&'static str, &'static [u8]>,
	cut: InstalledCut,
) -> std::io::Result<()> {
	table
		.insert(BASE_CUT_KEY, encode(&cut)?.as_slice())
		.map_err(redb_to_io)?;
	Ok(())
}

/// DC-269: an installed generation's cut against a trusted `t` for it: equal
/// confirms; unconfirmed is written; another is refused (fail closed).
fn settle_cut(
	table: &mut redb::Table<&'static str, &'static [u8]>,
	gid: u64,
	t: u64,
) -> std::io::Result<CutConfirmation> {
	match read_cut(table, gid)? {
		CutState::Current(cut) if cut.t == t => Ok(CutConfirmation::Confirmed),
		CutState::Current(cut) => Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"generation {gid} is installed with the installed cut t {}, not the certificate's {t}",
				cut.t
			),
		)),
		CutState::Unconfirmed => {
			write_cut(table, InstalledCut { gid, t })?;
			Ok(CutConfirmation::Upgraded)
		}
		CutState::Genesis => Ok(CutConfirmation::NotInstalled),
	}
}

/// ADR 0703: the active generation, read in the caller's write transaction.
pub(super) fn active_gid_in(tx: &redb::WriteTransaction) -> std::io::Result<u64> {
	let table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
	let gid = installed_gid(&table)?;
	read_cut(&table, gid)?;
	Ok(gid)
}

/// The installed generation is the first stored field. Narrow readers do not
/// materialize the chunk vectors, including genesis's empty projections.
fn installed_gid(table: &impl ReadableTable<&'static str, &'static [u8]>) -> std::io::Result<u64> {
	match table.get(BASE_META_KEY).map_err(redb_to_io)? {
		None => Ok(0),
		Some(bytes) => postcard::take_from_bytes::<u64>(bytes.value())
			.map(|(gid, _)| gid)
			.map_err(|error| Error::new(ErrorKind::InvalidData, error)),
	}
}

/// The base metadata. DC-269: every read also checks the installed cut against
/// it, so an inconsistent store fails closed wherever its base is consulted.
fn read_meta(table: &impl ReadableTable<&'static str, &'static [u8]>) -> std::io::Result<BaseMeta> {
	#[cfg(test)]
	dc351_tests::full_meta_read();
	let meta: BaseMeta = match table.get(BASE_META_KEY).map_err(redb_to_io)? {
		None => BaseMeta {
			active_gid: 0,
			active_chunks: chunk_sums(std::iter::empty()),
			staged: None,
		},
		Some(bytes) => postcard::from_bytes(bytes.value())
			.map_err(|error| Error::new(ErrorKind::InvalidData, error))?,
	};
	read_cut(table, meta.active_gid)?;
	Ok(meta)
}

fn encode<T: Serialize>(value: &T) -> std::io::Result<Vec<u8>> {
	postcard::to_stdvec(value).map_err(|error| Error::new(ErrorKind::InvalidData, error))
}

fn decode_entry(bytes: &[u8]) -> std::io::Result<BaseEntry> {
	postcard::from_bytes(bytes).map_err(|error| Error::new(ErrorKind::InvalidData, error))
}

impl PersistentLocalIndex {
	pub(crate) async fn base_meta(&self) -> std::io::Result<BaseMeta> {
		self.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				match tx.open_table(BASE_META_TABLE) {
					Ok(table) => read_meta(&table),
					Err(redb::TableError::TableDoesNotExist(_)) => Ok(BaseMeta {
						active_gid: 0,
						active_chunks: chunk_sums(std::iter::empty()),
						staged: None,
					}),
					Err(error) => Err(redb_to_io(error)),
				}
			})
			.await
	}

	/// ADR 0106 (wendelon): the saved recovery statement, if any.
	pub(crate) async fn recovery_submission(&self) -> std::io::Result<Option<RecoverySubmission>> {
		self.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let table = match tx.open_table(BASE_META_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
					Err(error) => return Err(redb_to_io(error)),
				};
				match table.get(RECOVERY_SUBMISSION_KEY).map_err(redb_to_io)? {
					None => Ok(None),
					Some(bytes) => postcard::from_bytes(bytes.value())
						.map(Some)
						.map_err(|error| Error::new(ErrorKind::InvalidData, error)),
				}
			})
			.await
	}

	/// ADR 0106 (wendelon): saves `submission` once. Saving it again is a
	/// no-op; saving another is refused (`Ok(false)`) and changes nothing.
	pub(crate) async fn save_recovery_submission(
		&self,
		submission: RecoverySubmission,
	) -> std::io::Result<bool> {
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				if let Some(bytes) = table.get(RECOVERY_SUBMISSION_KEY).map_err(redb_to_io)? {
					let saved: RecoverySubmission = postcard::from_bytes(bytes.value())
						.map_err(|error| Error::new(ErrorKind::InvalidData, error))?;
					return Ok(saved == submission);
				}
				table
					.insert(RECOVERY_SUBMISSION_KEY, encode(&submission)?.as_slice())
					.map_err(redb_to_io)?;
				drop(table);
				tx.commit().map_err(redb_to_io)?;
				Ok(true)
			})
			.await
	}

	/// ADR 0106 (wendelon): up to `limit` active entries after `after`, in key
	/// order: one page of the certified base for a recovering replacement.
	pub(crate) async fn base_page(
		&self,
		after: Option<[u8; 56]>,
		limit: usize,
	) -> std::io::Result<Vec<BaseEntry>> {
		self.entry_page(BASE_ACTIVE_TABLE, after, limit).await
	}

	/// ADR 0106 (wendelon): up to `limit` staged recovered entries after the
	/// key `after`, in key order (the order a source's pages walk).
	pub(crate) async fn recovered_page(
		&self,
		after: Option<[u8; 56]>,
		limit: usize,
	) -> std::io::Result<Vec<BaseEntry>> {
		self.entry_page(BASE_RECOVERY_TABLE, after, limit).await
	}

	async fn entry_page(
		&self,
		definition: redb::TableDefinition<'static, &'static [u8], &'static [u8]>,
		after: Option<[u8; 56]>,
		limit: usize,
	) -> std::io::Result<Vec<BaseEntry>> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let table = match tx.open_table(definition) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
					Err(error) => return Err(redb_to_io(error)),
				};
				let rows = match &after {
					Some(after) => table
						.range::<&[u8]>((
							std::ops::Bound::Excluded(after.as_slice()),
							std::ops::Bound::Unbounded,
						))
						.map_err(redb_to_io)?,
					None => table.iter().map_err(redb_to_io)?,
				};
				let mut page = Vec::new();
				for row in rows.take(limit) {
					let (_, value) = row.map_err(redb_to_io)?;
					page.push(decode_entry(value.value())?);
				}
				Ok(page)
			})
			.await
	}

	/// Every active entry, or every staged one, for a caller that nothing stops: a read request,
	/// a replaced member's recovery, a test.
	pub(crate) async fn base_entries(&self, staged: bool) -> std::io::Result<Vec<BaseEntry>> {
		self.base_entries_until(staged, PassStop::never())
			.await?
			.map_err(|Stopped| Error::other("a pass that nothing stops was stopped"))
	}

	/// Every active entry, or every staged one; `Err` once `stop` is seen, and the rows read so
	/// far are dropped here.
	pub(crate) async fn base_entries_until(
		&self,
		staged: bool,
		stop: PassStop,
	) -> std::io::Result<Result<Vec<BaseEntry>, Stopped>> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let definition = if staged {
					BASE_STAGED_TABLE
				} else {
					BASE_ACTIVE_TABLE
				};
				let table = match tx.open_table(definition) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Ok(Vec::new())),
					Err(error) => return Err(redb_to_io(error)),
				};
				let mut entries = Vec::new();
				for row in stop.computed(Pass::BaseEntries, table.iter().map_err(redb_to_io)?) {
					let Ok(row) = row else {
						return Ok(Err(Stopped));
					};
					let (_, value) = row.map_err(redb_to_io)?;
					entries.push(decode_entry(value.value())?);
				}
				Ok(Ok(entries))
			})
			.await
	}

	/// The active entry of one key.
	pub(crate) async fn base_entry(
		&self,
		tenant: TenantId,
		table: TableObjectId,
		key_identity: [u8; 32],
	) -> std::io::Result<Option<BaseEntry>> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let active = match tx.open_table(BASE_ACTIVE_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
					Err(error) => return Err(redb_to_io(error)),
				};
				let key = base_key(tenant, table, &key_identity);
				active
					.get(key.as_slice())
					.map_err(redb_to_io)?
					.map(|value| decode_entry(value.value()))
					.transpose()
			})
			.await
	}

	/// Direct, unbound callers cannot carry verification into activation.
	pub(crate) async fn stage_base(
		&self,
		candidate: StagedCandidate,
		entries: Vec<BaseEntry>,
		aged: Vec<BaseEntry>,
	) -> std::io::Result<Result<(), StageRefusal>> {
		self.stage_base_with_stop(candidate, entries, aged, None, &PassStop::never())
			.await
	}

	pub(crate) async fn stage_base_with_stop(
		&self,
		candidate: StagedCandidate,
		entries: Vec<BaseEntry>,
		aged: Vec<BaseEntry>,
		cut: Option<u64>,
		stop: &PassStop,
	) -> std::io::Result<Result<(), StageRefusal>> {
		#[cfg(test)]
		let (gid, target) = (candidate.gid, candidate.target_digest);
		let outcome = self
			.stage_candidate_pages(candidate, entries, aged, false, cut, stop)
			.await;
		#[cfg(test)]
		if let (Some(trace), Ok(result)) = (self.write_tx_budget.stage_attempts.get(), &outcome) {
			trace.lock().unwrap().push(StageAttempt {
				gid,
				target,
				result: result.clone(),
			});
		}
		outcome
	}

	/// ADR 0106 (wendelon): stages one verified page of a recovered base for
	/// `certificate` (its gid, digest, predecessor and chunks), on a pristine
	/// store only. The page's rows must already be durable in this store's
	/// slabs. A key staged again with equal content is accepted; with other
	/// content, refused. The ordinary generation staging is not touched.
	pub(crate) async fn stage_recovered_page(
		&self,
		certificate: StagedCandidate,
		entries: Vec<BaseEntry>,
	) -> std::io::Result<Result<(), InstallRefusal>> {
		let slot = self.lock_stage_mutation().await;
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let meta = read_meta(&meta_table)?;
				let active_empty = tx
					.open_table(BASE_ACTIVE_TABLE)
					.map_err(redb_to_io)?
					.first()
					.map_err(redb_to_io)?
					.is_none();
				if meta.active_gid != 0 || meta.staged.is_some() || !active_empty {
					return Ok(Err(InstallRefusal::NotPristine));
				}
				match meta_table.get(BASE_RECOVERY_KEY).map_err(redb_to_io)? {
					Some(bytes) => {
						let staged: StagedCandidate = postcard::from_bytes(bytes.value())
							.map_err(|error| Error::new(ErrorKind::InvalidData, error))?;
						if staged != certificate {
							return Ok(Err(InstallRefusal::OtherCertificate));
						}
					}
					None => {}
				}
				let mut recovery = tx.open_table(BASE_RECOVERY_TABLE).map_err(redb_to_io)?;
				for entry in &entries {
					let encoded = encode(entry)?;
					if let Some(previous) = recovery
						.insert(entry.key().as_slice(), encoded.as_slice())
						.map_err(redb_to_io)?
						&& previous.value() != encoded.as_slice()
					{
						return Ok(Err(InstallRefusal::ConflictingEntry));
					}
				}
				drop(recovery);
				meta_table
					.insert(BASE_RECOVERY_KEY, encode(&certificate)?.as_slice())
					.map_err(redb_to_io)?;
				drop(meta_table);
				tx.commit().map_err(redb_to_io)?;
				Ok(Ok(()))
			})
			.await
	}

	/// Wendelon ADR 0156 Amendment 3: gives each staged recovered entry of `corrections` the
	/// position recomputed from its verified row, all in one durable transaction.
	///
	/// A certificate binds a position only by its chunk, so a wrong one can be staged under
	/// matching sums, and every honest page then differs from the staging. Nothing changes
	/// unless the store is pristine, the staging is `certificate`'s, each entry is staged
	/// exactly as given and no position leaves its chunk: the staging still hashes to the
	/// certificate afterwards. [`Self::stage_recovered_page`] keeps refusing a changed entry.
	pub(crate) async fn correct_recovered_positions(
		&self,
		certificate: StagedCandidate,
		corrections: Vec<(BaseEntry, u64)>,
	) -> std::io::Result<Result<(), InstallRefusal>> {
		let slot = self.lock_stage_mutation().await;
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let meta = read_meta(&meta_table)?;
				let active_empty = tx
					.open_table(BASE_ACTIVE_TABLE)
					.map_err(redb_to_io)?
					.first()
					.map_err(redb_to_io)?
					.is_none();
				if meta.active_gid != 0 || meta.staged.is_some() || !active_empty {
					return Ok(Err(InstallRefusal::NotPristine));
				}
				let staged: Option<StagedCandidate> = meta_table
					.get(BASE_RECOVERY_KEY)
					.map_err(redb_to_io)?
					.map(|bytes| postcard::from_bytes(bytes.value()))
					.transpose()
					.map_err(|error| Error::new(ErrorKind::InvalidData, error))?;
				if staged.as_ref() != Some(&certificate) {
					return Ok(Err(InstallRefusal::OtherCertificate));
				}
				let mut recovery = tx.open_table(BASE_RECOVERY_TABLE).map_err(redb_to_io)?;
				for (expected, position) in &corrections {
					let corrected = BaseEntry {
						position: *position,
						..*expected
					};
					if corrected.chunk() != expected.chunk() {
						return Ok(Err(InstallRefusal::PositionOutsideChunk));
					}
					let as_staged = encode(expected)?;
					let replaced = recovery
						.insert(corrected.key().as_slice(), encode(&corrected)?.as_slice())
						.map_err(redb_to_io)?;
					if replaced.is_none_or(|replaced| replaced.value() != as_staged.as_slice()) {
						return Ok(Err(InstallRefusal::ConflictingEntry));
					}
				}
				drop(recovery);
				drop(meta_table);
				tx.commit().map_err(redb_to_io)?;
				Ok(Ok(()))
			})
			.await
	}

	/// ADR 0106 (wendelon): whether the staged recovered entries for
	/// `certificate` hash exactly to its chunks (counts included), streamed.
	pub(crate) async fn recovered_staging_matches(
		&self,
		certificate: StagedCandidate,
	) -> std::io::Result<bool> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let meta = match tx.open_table(BASE_META_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(false),
					Err(error) => return Err(redb_to_io(error)),
				};
				let staged: Option<StagedCandidate> =
					match meta.get(BASE_RECOVERY_KEY).map_err(redb_to_io)? {
						Some(bytes) => Some(
							postcard::from_bytes(bytes.value())
								.map_err(|error| Error::new(ErrorKind::InvalidData, error))?,
						),
						None => None,
					};
				if staged.as_ref() != Some(&certificate) {
					return Ok(false);
				}
				let mut sums = crate::consensus::decisions::generations::ChunkAccumulator::new();
				match tx.open_table(BASE_RECOVERY_TABLE) {
					Ok(table) => {
						for row in table.iter().map_err(redb_to_io)? {
							let (_, value) = row.map_err(redb_to_io)?;
							let entry = decode_entry(value.value())?;
							sums.add(entry.chunk(), &entry.preimage());
						}
					}
					Err(redb::TableError::TableDoesNotExist(_)) => {}
					Err(error) => return Err(redb_to_io(error)),
				}
				Ok(sums.finish() == certificate.chunks)
			})
			.await
	}

	/// ADR 0106 (wendelon): discards the staged recovered entries and their
	/// certificate, on a pristine store only: an untrusted attempt's metadata,
	/// before any of its rows was stored. Nothing published is touched.
	pub(crate) async fn discard_recovered_staging(
		&self,
	) -> std::io::Result<Result<(), InstallRefusal>> {
		let slot = self.lock_stage_mutation().await;
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let meta = read_meta(&meta_table)?;
				let active_empty = tx
					.open_table(BASE_ACTIVE_TABLE)
					.map_err(redb_to_io)?
					.first()
					.map_err(redb_to_io)?
					.is_none();
				if meta.active_gid != 0 || meta.staged.is_some() || !active_empty {
					return Ok(Err(InstallRefusal::NotPristine));
				}
				tx.open_table(BASE_RECOVERY_TABLE)
					.map_err(redb_to_io)?
					.retain(|_, _| false)
					.map_err(redb_to_io)?;
				meta_table.remove(BASE_RECOVERY_KEY).map_err(redb_to_io)?;
				drop(meta_table);
				tx.commit().map_err(redb_to_io)?;
				Ok(Ok(()))
			})
			.await
	}

	/// ADR 0106 (wendelon): publishes the staged recovered base as this store's
	/// active base at `certificate`'s gid, in one transaction, only if the
	/// staged entries hash to its chunks (recomputed as they are read, never
	/// trusted from the pages). The recovery staging is cleared in the same
	/// transaction. Publishing an already published certificate is answered
	/// as done.
	///
	/// DC-269: `t` is the trusted certificate's cut, installed with the base.
	pub(crate) async fn publish_recovered(
		&self,
		certificate: StagedCandidate,
		t: u64,
	) -> std::io::Result<Result<(), InstallRefusal>> {
		let slot = self.lock_stage_mutation().await;
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let meta = read_meta(&meta_table)?;
				if meta.active_gid == certificate.gid
					&& meta.active_chunks == certificate.chunks
					&& meta_table
						.get(BASE_RECOVERY_KEY)
						.map_err(redb_to_io)?
						.is_none()
				{
					// DC-269: the installed cut is the certificate's (written if
					// unconfirmed), or the repeat is refused.
					if settle_cut(&mut meta_table, meta.active_gid, t)? == CutConfirmation::Upgraded
					{
						drop(meta_table);
						tx.commit().map_err(redb_to_io)?;
					}
					return Ok(Ok(()));
				}
				let mut active = tx.open_table(BASE_ACTIVE_TABLE).map_err(redb_to_io)?;
				if meta.active_gid != 0
					|| meta.staged.is_some()
					|| active.first().map_err(redb_to_io)?.is_some()
				{
					return Ok(Err(InstallRefusal::NotPristine));
				}
				match meta_table.get(BASE_RECOVERY_KEY).map_err(redb_to_io)? {
					Some(bytes) => {
						let staged: StagedCandidate = postcard::from_bytes(bytes.value())
							.map_err(|error| Error::new(ErrorKind::InvalidData, error))?;
						if staged != certificate {
							return Ok(Err(InstallRefusal::OtherCertificate));
						}
					}
					None => return Ok(Err(InstallRefusal::OtherCertificate)),
				}
				let mut recovery = tx.open_table(BASE_RECOVERY_TABLE).map_err(redb_to_io)?;
				let mut decode_error = None;
				let sums =
					chunk_sums_of(recovery.iter().map_err(redb_to_io)?.filter_map(
						|row| match row {
							Ok((_, value)) => match decode_entry(value.value()) {
								Ok(entry) => Some((entry.chunk(), entry.preimage())),
								Err(error) => {
									decode_error.get_or_insert(error);
									None
								}
							},
							Err(error) => {
								decode_error.get_or_insert(redb_to_io(error));
								None
							}
						},
					));
				if let Some(error) = decode_error {
					return Err(error);
				}
				if sums != certificate.chunks {
					return Ok(Err(InstallRefusal::SumsMismatch));
				}
				for row in recovery.iter().map_err(redb_to_io)? {
					let (key, value) = row.map_err(redb_to_io)?;
					active
						.insert(key.value(), value.value())
						.map_err(redb_to_io)?;
				}
				recovery.retain(|_, _| false).map_err(redb_to_io)?;
				drop(recovery);
				drop(active);
				meta_table.remove(BASE_RECOVERY_KEY).map_err(redb_to_io)?;
				let published = BaseMeta {
					active_gid: certificate.gid,
					active_chunks: certificate.chunks,
					staged: None,
				};
				meta_table
					.insert(BASE_META_KEY, encode(&published)?.as_slice())
					.map_err(redb_to_io)?;
				write_cut(
					&mut meta_table,
					InstalledCut {
						gid: certificate.gid,
						t,
					},
				)?;
				drop(meta_table);
				tx.commit().map_err(redb_to_io)?;
				Ok(Ok(()))
			})
			.await
	}

	/// DC-269: the certificate-aware check of an already installed generation,
	/// in one transaction. With `gid` and `chunks` installed, the installed cut
	/// must equal the trusted certificate's `t`: equal confirms, unconfirmed is
	/// written from it, another fails closed (`InvalidData`). Another installed
	/// generation, or other chunks, are reported and nothing is written.
	pub(crate) async fn confirm_installed_cut(
		&self,
		gid: u64,
		chunks: Vec<ChunkSum>,
		t: u64,
	) -> std::io::Result<CutConfirmation> {
		let slot = self.lock_staged_slot().await;
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut meta_table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let meta = read_meta(&meta_table)?;
				if gid == 0 || meta.active_gid != gid {
					return Ok(CutConfirmation::NotInstalled);
				}
				if meta.active_chunks != chunks {
					return Ok(CutConfirmation::OtherBase);
				}
				if read_cut(&meta_table, gid)? == CutState::Unconfirmed {
					_slot.revoke();
				}
				let confirmation = settle_cut(&mut meta_table, gid, t)?;
				if confirmation == CutConfirmation::Upgraded {
					drop(meta_table);
					tx.commit().map_err(redb_to_io)?;
				}
				Ok(confirmation)
			})
			.await
	}

	/// DC-351: observe the cold metadata premise without a full metadata read.
	#[cfg(test)]
	pub(crate) async fn dc351_metadata_presence_for_test(&self) -> std::io::Result<(bool, bool)> {
		self.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let table = match tx.open_table(BASE_META_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok((false, false)),
					Err(error) => return Err(redb_to_io(error)),
				};
				let present = table.get(BASE_META_KEY).map_err(redb_to_io)?.is_some();
				Ok((true, present))
			})
			.await
	}

	/// DC-269 (test only): replaces or removes the installed cut row, as an
	/// earlier build or damage would leave it.
	#[cfg(test)]
	pub(crate) async fn set_installed_cut_for_test(
		&self,
		cut: Option<InstalledCut>,
	) -> std::io::Result<()> {
		let slot = self.lock_stage_mutation().await;
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let mut table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
					match cut {
						Some(cut) => write_cut(&mut table, cut)?,
						None => {
							table.remove(BASE_CUT_KEY).map_err(redb_to_io)?;
						}
					}
				}
				tx.commit().map_err(redb_to_io)?;
				Ok(())
			})
			.await
	}

	/// DC-269 (test only): replaces the installed generation's recorded chunks,
	/// as damage would leave them; the rows are not touched.
	#[cfg(test)]
	pub(crate) async fn set_active_chunks_for_test(
		&self,
		chunks: Vec<ChunkSum>,
	) -> std::io::Result<()> {
		let slot = self.lock_stage_mutation().await;
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let mut table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
					let mut meta = read_meta(&table)?;
					meta.active_chunks = chunks;
					table
						.insert(BASE_META_KEY, encode(&meta)?.as_slice())
						.map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)?;
				Ok(())
			})
			.await
	}

	/// DC-269: the installed cut's state, read with the metadata it is checked
	/// against.
	pub(crate) async fn installed_cut(&self) -> std::io::Result<CutState> {
		self.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				match tx.open_table(BASE_META_TABLE) {
					Ok(table) => read_cut(&table, read_meta(&table)?.active_gid),
					Err(redb::TableError::TableDoesNotExist(_)) => Ok(CutState::Genesis),
					Err(error) => Err(redb_to_io(error)),
				}
			})
			.await
	}

	/// Rewrites the staged rows of the already staged candidate `candidate`
	/// (equal metadata required) with `entries`, which must hash to its
	/// chunks: a recovered candidate whose rebuild on this start matches its
	/// recorded evidence gets exactly that inventory back. Anything else is
	/// refused and changes nothing; a reported candidate is never replaced by
	/// different evidence.
	pub(crate) async fn restage_base(
		&self,
		candidate: StagedCandidate,
		entries: Vec<BaseEntry>,
		aged: Vec<BaseEntry>,
	) -> std::io::Result<Result<(), StageRefusal>> {
		self.stage_candidate_pages(candidate, entries, aged, true, None, &PassStop::never())
			.await
	}

	pub(crate) async fn restage_base_with_stop(
		&self,
		candidate: StagedCandidate,
		entries: Vec<BaseEntry>,
		aged: Vec<BaseEntry>,
		cut: Option<u64>,
		stop: &PassStop,
	) -> std::io::Result<Result<(), StageRefusal>> {
		self.stage_candidate_pages(candidate, entries, aged, true, cut, stop)
			.await
	}

	/// Whether the staged rows hash to the staged candidate's chunks, for a test.
	#[cfg(test)]
	pub(crate) async fn staged_rows_match(&self) -> std::io::Result<bool> {
		Ok(self
			.staged_rows_match_until(PassStop::never())
			.await?
			.expect("a pass that nothing stops"))
	}

	/// Whether the staged rows hash to the staged candidate's chunks; `Err` once `stop` is seen.
	pub(crate) async fn staged_rows_match_until(
		&self,
		stop: PassStop,
	) -> std::io::Result<Result<bool, Stopped>> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let meta = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
				let Some(staged) = read_meta(&meta)?.staged else {
					return Ok(Ok(false));
				};
				let table = tx.open_table(BASE_STAGED_TABLE).map_err(redb_to_io)?;
				let mut chunks = crate::consensus::decisions::generations::ChunkAccumulator::new();
				for row in stop.computed(Pass::StagedRowsMatch, table.iter().map_err(redb_to_io)?) {
					let Ok(row) = row else {
						return Ok(Err(Stopped));
					};
					let (_, value) = row.map_err(redb_to_io)?;
					let entry = decode_entry(value.value())?;
					chunks.add(entry.chunk(), &entry.preimage());
				}
				if chunks.finish() != staged.chunks {
					return Ok(Ok(false));
				}
				let aged = tx.open_table(BASE_AGED_STAGED_TABLE).map_err(redb_to_io)?;
				let mut hash = blake3::Hasher::new_derive_key("wendelon aged evidence v1");
				let mut count = 0u64;
				for row in stop.computed(Pass::StagedRowsMatch, aged.iter().map_err(redb_to_io)?) {
					let Ok(row) = row else {
						return Ok(Err(Stopped));
					};
					let (key, value) = row.map_err(redb_to_io)?;
					let entry = decode_entry(value.value())?;
					hash.update(key.value());
					hash.update(&entry.row_digest);
					hash.update(&[u8::from(entry.tombstone)]);
					count += 1;
				}
				Ok(Ok(match staged.aged {
					None => count == 0,
					Some(expected) => {
						AgedEvidence {
							count,
							digest: *hash.finalize().as_bytes(),
						} == expected
					}
				}))
			})
			.await
	}

	/// Verify the staged inventory in a read snapshot before touching the
	/// shared index writer, then install its root with the staged-slot guard.
	#[cfg(test)]
	pub(crate) async fn activate_base(
		&self,
		activation: Activation,
		fence: crate::network::data_server::child_writes::ProducerFence,
	) -> std::io::Result<Result<(), ActivateRefusal>> {
		let meta = self.base_meta().await?;
		if meta.active_gid == activation.gid {
			if meta.active_chunks != activation.chunks {
				return Err(Error::new(
					ErrorKind::InvalidData,
					"installed generation has different chunks",
				));
			}
			self.confirm_installed_cut(activation.gid, activation.chunks, activation.t)
				.await?;
			return Ok(Ok(()));
		}
		let verified = match self.preverify_activation(&activation).await? {
			Ok(verified) => verified,
			Err(refusal) => return Ok(Err(refusal)),
		};
		let barrier = self.raise_cut_barrier(&verified, &activation).await?;
		// The direct index fixture has an uncontended test fence. Keep its
		// post-barrier validation in the same position as certification's
		// closed-stripe snapshot.
		let _closed = self.closed_intent_stripes(&barrier, 256).await?;
		self.activate_verified(activation, barrier, fence, verified)
			.await
	}
}

/// ADR 0699 S5b: the cleanup debt.
impl PersistentLocalIndex {
	/// The survivor rule's facts for `candidates`, read in ONE transaction:
	/// the active generation, and per candidate its debt record, its key's
	/// active base entry and whether an owner entry names it. A missing table
	/// reads as empty; any other error fails the whole read.
	pub(crate) async fn version_facts(
		&self,
		candidates: Vec<VersionRef>,
	) -> std::io::Result<CoherentFacts> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let installed_cut = logical_cut_in(&tx)?;
				let active_gid = match tx.open_table(BASE_META_TABLE) {
					Ok(table) => read_meta(&table)?.active_gid,
					Err(redb::TableError::TableDoesNotExist(_)) => 0,
					Err(error) => return Err(redb_to_io(error)),
				};
				let debt = optional_table(&tx, CLEANUP_DEBT_TABLE)?;
				let base = optional_table(&tx, BASE_ACTIVE_TABLE)?;
				let owners = optional_table(&tx, super::parent_intents::PARENT_ROW_OWNERS_TABLE)?;
				let mut facts = Vec::with_capacity(candidates.len());
				for candidate in &candidates {
					let mut listed = Vec::new();
					if let Some(table) = &debt {
						let prefix = candidate.debt_prefix();
						let mut low = [0u8; 72];
						let mut high = [0xFFu8; 72];
						low[..56].copy_from_slice(&prefix);
						high[..56].copy_from_slice(&prefix);
						for row in table
							.range(low.as_slice()..=high.as_slice())
							.map_err(redb_to_io)?
						{
							let (key, value) = row.map_err(redb_to_io)?;
							listed.push((
								VersionKey::from_debt_bytes(key.value())?,
								decode_debt(value.value())?,
							));
						}
					}
					let ambiguous = listed.len() > 1;
					let debt = if ambiguous { None } else { listed.pop() };
					let (base, owned) = match &debt {
						Some((key, _)) => {
							let base = match &base {
								Some(table) => match table
									.get(
										base_key(key.tenant, key.table, &key.key_identity)
											.as_slice(),
									)
									.map_err(redb_to_io)?
								{
									Some(value) => Some(decode_entry(value.value())?),
									None => None,
								},
								None => None,
							};
							let owned = match &owners {
								Some(table) => table
									.get(key.owner_bytes().as_slice())
									.map_err(redb_to_io)?
									.is_some_and(|value| {
										let bytes = value.value();
										let rsv = u64::from_be_bytes(
											bytes[..8].try_into().expect("owner value"),
										);
										installed_cut.is_none_or(|cut| rsv > cut)
									}),
								None => false,
							};
							(base, owned)
						}
						None => (None, false),
					};
					facts.push(VersionFacts {
						debt,
						ambiguous,
						base,
						owned,
					});
				}
				Ok(CoherentFacts {
					active_gid,
					candidates,
					facts,
				})
			})
			.await
	}

	/// Up to `limit` debt entries after `after`, in key order.
	pub(crate) async fn debt_page(
		&self,
		after: Option<VersionKey>,
		limit: usize,
	) -> std::io::Result<Vec<(VersionKey, DebtRecord)>> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let Some(debt) = optional_table(&tx, CLEANUP_DEBT_TABLE)? else {
					return Ok(Vec::new());
				};
				let low = after.map(|key| key.debt_bytes());
				let mut page = Vec::new();
				let rows = match &low {
					Some(low) => debt.range::<&[u8]>((
						std::ops::Bound::Excluded(low.as_slice()),
						std::ops::Bound::Unbounded,
					)),
					None => debt.range::<&[u8]>(..),
				}
				.map_err(redb_to_io)?;
				for row in rows.take(limit) {
					let (key, value) = row.map_err(redb_to_io)?;
					page.push((
						VersionKey::from_debt_bytes(key.value())?,
						decode_debt(value.value())?,
					));
				}
				Ok(page)
			})
			.await
	}

	/// Retires one debt entry iff, in one write transaction, it is still
	/// exactly `expected` (never a newer incarnation), no active base entry is
	/// at its HLC, no owner names it and the index has no copy of it. Returns
	/// whether it was retired.
	pub(crate) async fn retire_debt(
		&self,
		key: VersionKey,
		expected: DebtRecord,
	) -> std::io::Result<bool> {
		self.retire_debt_holding(key, expected, ()).await
	}

	/// DC-276: [`Self::retire_debt`], with `held` (the guards its caller's
	/// absence check relies on) moved into the database job, so they last until
	/// the job commits or aborts even if the awaiting future is cancelled.
	pub(crate) async fn retire_debt_holding<G: Send + 'static>(
		&self,
		key: VersionKey,
		expected: DebtRecord,
		held: G,
	) -> std::io::Result<bool> {
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let _held = held;
				let tx = db.begin_write().map_err(redb_to_io)?;
				let retired = {
					let mut debt = tx.open_table(CLEANUP_DEBT_TABLE).map_err(redb_to_io)?;
					let exact = match debt.get(key.debt_bytes().as_slice()).map_err(redb_to_io)? {
						Some(value) => decode_debt(value.value())? == expected,
						None => false,
					};
					let protected_by_base = tx
						.open_table(BASE_ACTIVE_TABLE)
						.map_err(redb_to_io)?
						.get(base_key(key.tenant, key.table, &key.key_identity).as_slice())
						.map_err(redb_to_io)?
						.map(|value| decode_entry(value.value()))
						.transpose()?
						.is_some_and(|entry| entry.hlc == key.hlc);
					let cut = match admission_cut_in(&tx)? {
						CutState::Current(cut) => Some(cut.t),
						CutState::Genesis | CutState::Unconfirmed => None,
					};
					let owners = tx
						.open_table(super::parent_intents::PARENT_ROW_OWNERS_TABLE)
						.map_err(redb_to_io)?;
					let owner = owners
						.get(key.owner_bytes().as_slice())
						.map_err(redb_to_io)?;
					let owned = match owner {
						Some(value) => {
							let bytes = value.value();
							let rsv = bytes.get(..8).ok_or_else(|| {
								Error::new(ErrorKind::InvalidData, "short parent owner")
							})?;
							let rsv = u64::from_be_bytes(rsv.try_into().unwrap());
							cut.is_none_or(|cut| rsv > cut)
						}
						None => false,
					};
					let copies = super::parent_intents::record_copies_for_base(
						&tx.open_table(RECORDS_TABLE).map_err(redb_to_io)?,
						key.tenant,
						&key.as_owned(expected.row_digest),
					)?;
					let retire = exact && !protected_by_base && !owned && copies == 0;
					if retire {
						debt.remove(key.debt_bytes().as_slice())
							.map_err(redb_to_io)?;
					}
					retire
				};
				// Nothing retired: abort, so a sweep over debt that still has
				// copies writes (and syncs) nothing.
				if retired {
					tx.commit().map_err(redb_to_io)?;
				} else {
					tx.abort().map_err(redb_to_io)?;
				}
				Ok(retired)
			})
			.await
	}
}

fn decode_debt(bytes: &[u8]) -> std::io::Result<DebtRecord> {
	postcard::from_bytes(bytes).map_err(|error| Error::new(ErrorKind::InvalidData, error))
}

/// A table of a read transaction, or `None` if it was never created.
fn optional_table<K: redb::Key + 'static, V: redb::Value + 'static>(
	tx: &redb::ReadTransaction,
	definition: TableDefinition<K, V>,
) -> std::io::Result<Option<redb::ReadOnlyTable<K, V>>> {
	match tx.open_table(definition) {
		Ok(table) => Ok(Some(table)),
		Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
		Err(error) => Err(redb_to_io(error)),
	}
}

#[cfg(test)]
impl PersistentLocalIndex {
	/// DC-341: a debt with no base, owner or record copy is a positive
	/// retirement control for the overlapping proof's result guard.
	pub(crate) async fn seed_retirable_debt_for_test(
		&self,
		key: VersionKey,
		record: DebtRecord,
	) -> std::io::Result<()> {
		let _guard = self.write_lock.lock().await;
		self.db
			.run(move |db| {
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let mut debt = tx.open_table(CLEANUP_DEBT_TABLE).map_err(redb_to_io)?;
					let encoded = postcard::to_stdvec(&record).map_err(Error::other)?;
					debt.insert(key.debt_bytes().as_slice(), encoded.as_slice())
						.map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)
			})
			.await
	}

	pub(crate) async fn published_slot_free_for_test(&self) -> bool {
		let guard = self.lock_staged_slot().await;
		guard.slot.proof.lock().unwrap().is_some()
	}

	/// Count actual waits and revoke even if the test leaves the revision intact.
	async fn staged_mutation_guard_for_test(&self) -> StagedSlotGuard {
		let slot = match self.staged_slot_guard.clone().try_lock_owned() {
			Ok(guard) => guard,
			Err(_) => {
				self.staged_mutation_waiters_for_test
					.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				self.staged_slot_guard.clone().lock_owned().await
			}
		};
		let guard = StagedSlotGuard { slot };
		guard.revoke();
		guard
	}

	/// Test-only: remove one staged row and leave the metadata, as damage to
	/// the staged evidence would.
	pub(crate) async fn drop_staged_row_for_test(&self) -> std::io::Result<()> {
		let slot = self.staged_mutation_guard_for_test().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let mut staged = tx.open_table(BASE_STAGED_TABLE).map_err(redb_to_io)?;
					let key = {
						let mut rows = staged.iter().map_err(redb_to_io)?;
						let (key, _) = rows
							.next()
							.ok_or_else(|| Error::other("no staged row"))?
							.map_err(redb_to_io)?;
						key.value().to_vec()
					};
					staged.remove(key.as_slice()).map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)
			})
			.await
	}

	/// Test-only: alter one active entry's row digest and leave the metadata,
	/// as physical damage to the base would.
	pub(crate) async fn tamper_base_entry_for_test(&self) -> std::io::Result<()> {
		let slot = self.staged_mutation_guard_for_test().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let mut active = tx.open_table(BASE_ACTIVE_TABLE).map_err(redb_to_io)?;
					let (key, mut entry) = {
						let mut rows = active.iter().map_err(redb_to_io)?;
						let (key, value) = rows
							.next()
							.ok_or_else(|| Error::other("no base entry"))?
							.map_err(redb_to_io)?;
						(key.value().to_vec(), decode_entry(value.value())?)
					};
					entry.row_digest[0] ^= 0xFF;
					active
						.insert(key.as_slice(), encode(&entry)?.as_slice())
						.map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)
			})
			.await
	}

	/// Test-only (wendelon ADR 0122 D3): the staged aged rows, as stored.
	pub(crate) async fn aged_staged_for_test(&self) -> std::io::Result<Vec<BaseEntry>> {
		self.db
			.run(|db| {
				let tx = db.begin_write().map_err(redb_to_io)?;
				let rows = read_aged(&tx)?;
				tx.abort().map_err(redb_to_io)?;
				Ok(rows)
			})
			.await
	}

	/// Test-only (wendelon ADR 0122 D3): changes one staged aged row's digest,
	/// offline, leaving the staged candidate's metadata as it is.
	pub(crate) async fn tamper_aged_staged_for_test(&self) -> std::io::Result<()> {
		let slot = self.staged_mutation_guard_for_test().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let mut table = tx.open_table(BASE_AGED_STAGED_TABLE).map_err(redb_to_io)?;
					let (key, mut entry) = {
						let mut rows = table.iter().map_err(redb_to_io)?;
						let (key, value) = rows
							.next()
							.ok_or_else(|| Error::other("no staged aged row"))?
							.map_err(redb_to_io)?;
						(key.value().to_vec(), decode_entry(value.value())?)
					};
					entry.row_digest[0] ^= 0xFF;
					table
						.insert(key.as_slice(), encode(&entry)?.as_slice())
						.map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)
			})
			.await
	}

	/// Test-only (wendelon ADR 0121 R2): rewrites only the staged candidate's
	/// least visible row, offline, leaving its rows, chunks and digests.
	pub(crate) async fn set_staged_oldest_for_test(
		&self,
		oldest_visible: Option<crate::schema::HybridTimestamp>,
	) -> std::io::Result<()> {
		let slot = self.staged_mutation_guard_for_test().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let mut table = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
					let mut meta = read_meta(&table)?;
					let staged = meta
						.staged
						.as_mut()
						.ok_or_else(|| Error::other("no staged candidate"))?;
					staged.oldest_visible = oldest_visible;
					table
						.insert(BASE_META_KEY, encode(&meta)?.as_slice())
						.map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)
			})
			.await
	}

	/// Test-only (DC-301): rewrites the first staged row's value with `damage`, leaving the
	/// metadata, as damage to the staged rows would.
	pub(crate) async fn damage_staged_row_for_test(
		&self,
		damage: impl FnOnce(&mut Vec<u8>) + Send + 'static,
	) -> std::io::Result<()> {
		let slot = self.staged_mutation_guard_for_test().await;
		self.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				{
					let names: Vec<_> = tx
						.list_tables()
						.map_err(redb_to_io)?
						.map(|name| name.name().to_owned())
						.collect();
					let definition = if names.iter().any(|name| name == BASE_STAGED_TABLE.name())
						&& !tx
							.open_table(BASE_STAGED_TABLE)
							.map_err(redb_to_io)?
							.is_empty()
							.map_err(redb_to_io)?
					{
						BASE_STAGED_TABLE
					} else if names
						.iter()
						.any(|name| name == STAGE_PROVISIONAL_TABLE.name())
					{
						STAGE_PROVISIONAL_TABLE
					} else {
						return Err(Error::other("no staged row"));
					};
					let mut staged = tx.open_table(definition).map_err(redb_to_io)?;
					let (key, mut value) = {
						let mut rows = staged.iter().map_err(redb_to_io)?;
						let (key, value) = rows
							.next()
							.ok_or_else(|| Error::other("no staged row"))?
							.map_err(redb_to_io)?;
						(key.value().to_vec(), value.value().to_vec())
					};
					damage(&mut value);
					staged
						.insert(key.as_slice(), value.as_slice())
						.map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)
			})
			.await
	}

	/// Test-only (DC-301): the raw rows, in key order, of every table an activation reads or
	/// writes: active, staged, aged staged, debt, intents, owners, and the base's metadata.
	pub(crate) async fn activation_tables_for_test(
		&self,
	) -> std::io::Result<Vec<Vec<(Vec<u8>, Vec<u8>)>>> {
		self.db
			.run(|db| {
				let tx = db.begin_write().map_err(redb_to_io)?;
				let mut tables = Vec::new();
				for definition in [
					BASE_ACTIVE_TABLE,
					BASE_STAGED_TABLE,
					BASE_AGED_STAGED_TABLE,
					CLEANUP_DEBT_TABLE,
					super::parent_intents::PARENT_INTENTS_TABLE,
					super::parent_intents::PARENT_ROW_OWNERS_TABLE,
				] {
					let table = tx.open_table(definition).map_err(redb_to_io)?;
					let mut rows = Vec::new();
					for row in table.iter().map_err(redb_to_io)? {
						let (key, value) = row.map_err(redb_to_io)?;
						rows.push((key.value().to_vec(), value.value().to_vec()));
					}
					tables.push(rows);
				}
				{
					let meta = tx.open_table(BASE_META_TABLE).map_err(redb_to_io)?;
					let mut rows = Vec::new();
					for row in meta.iter().map_err(redb_to_io)? {
						let (key, value) = row.map_err(redb_to_io)?;
						rows.push((key.value().as_bytes().to_vec(), value.value().to_vec()));
					}
					tables.push(rows);
				}
				tx.abort().map_err(redb_to_io)?;
				Ok(tables)
			})
			.await
	}

	/// DC-341: read the marker, committed cursor and parked row count in one snapshot.
	pub(crate) async fn parked_cursor_for_test(
		&self,
	) -> std::io::Result<Option<(u64, u64, u64, u64)>> {
		self.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				let Some(gid) = progress.get("pending_gid").map_err(redb_to_io)? else {
					return Ok(None);
				};
				let get = |key: &'static str| {
					progress
						.get(key)
						.map_err(redb_to_io)?
						.map(|v| v.value())
						.ok_or_else(|| Error::new(ErrorKind::InvalidData, key))
				};
				let parked = tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				Ok(Some((
					gid.value(),
					get("page_number")?,
					get("cursor_rows")?,
					parked.len().map_err(redb_to_io)?,
				)))
			})
			.await
	}

	/// Test-only (DC-340): smaller reclaim limits for this open.
	pub(crate) fn set_base_reclaim_limits_for_test(&self, limits: BaseReclaimLimits) {
		*self.base_reclaim_limits_for_test.lock().unwrap() = Some(limits);
	}

	/// Test-only (DC-340): the same durable pending cursor observed by the
	/// cooperative worker, plus committed page records from this process.
	pub(crate) async fn base_reclaim_progress_for_test(&self) -> BaseReclaimProgress {
		let limits = *self.base_reclaim_limits_for_test.lock().unwrap();
		let rows_per_page = limits.map_or(1_000, |limits| limits.rows_per_page.max(1).min(1_000));
		let pending_pages = self
			.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				if progress.get("pending_gid").map_err(redb_to_io)?.is_none() {
					return Ok(0);
				}
				let phase = progress
					.get("phase")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0);
				let cut = progress
					.get("cut")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0);
				let intent_offset = progress
					.get("intent_offset")
					.map_err(redb_to_io)?
					.map(|v| v.value())
					.unwrap_or(0) as usize;
				let mut pages = 1u64; // final removal of the pending marker
				let parked = tx.open_table(PARKED_BASE_TABLE).map_err(redb_to_io)?;
				if phase == 0 {
					pages += parked
						.len()
						.map_err(redb_to_io)?
						.div_ceil(rows_per_page as u64);
				}
				if phase <= 1 {
					if let Ok(intents) = tx.open_table(super::parent_intents::PARENT_INTENTS_TABLE)
					{
						let mut first = true;
						for row in intents.iter().map_err(redb_to_io)? {
							let (key, value) = row.map_err(redb_to_io)?;
							let rsv = u64::from_be_bytes(key.value()[..8].try_into().unwrap());
							if rsv > cut {
								break;
							}
							let intent =
								super::parent_intents::decode_intent_for_base(value.value())?;
							let remaining = intent.manifest.len().saturating_sub(if first {
								intent_offset
							} else {
								0
							});
							pages += remaining.div_ceil(512) as u64;
							first = false;
						}
					}
				}
				if phase <= 2 {
					let aged = tx.open_table(BASE_AGED_STAGED_TABLE).map_err(redb_to_io)?;
					pages += aged.len().map_err(redb_to_io)?.div_ceil(1_000);
				}
				Ok(pages)
			})
			.await
			.unwrap_or(0);
		BaseReclaimProgress {
			committed_pages: self
				.write_tx_budget
				.snapshot()
				.into_iter()
				.filter(|record| record.phase == "reclaim")
				.count() as u64,
			pending_pages,
			limits,
		}
	}
}

/// Test-only (DC-340): a smaller page and burst for the paged reclaim of a parked base, so a
/// cluster control sees several passes from a few rows. The real page and burst constants
/// are proved by their own controls.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BaseReclaimLimits {
	pub(crate) rows_per_page: usize,
	pub(crate) pages_per_burst: usize,
}

/// Test-only (DC-340): paged reclaim progress of a parked base, read by the data maintenance
/// owner at the start and the end of each pass.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BaseReclaimProgress {
	/// Reclaim pages committed since this open.
	pub(crate) committed_pages: u64,
	/// Reclaim pages still pending.
	pub(crate) pending_pages: u64,
	/// The limits in force, if a test set them.
	pub(crate) limits: Option<BaseReclaimLimits>,
}

#[cfg(test)]
#[path = "certified_base_snapshot_tests.rs"]
mod snapshot_tests;

#[cfg(test)]
mod tests {
	use super::*;
	use crate::consensus::decisions::generations::GENERATION_CHUNKS;
	use crate::storage::index::parent_intents::{OwnedVersion, ParentIntent, ParentIntentState};
	use redb::ReadableTableMetadata;

	const TENANT: TenantId = TenantId(7);

	fn entry(key: u8, at: u64, chunk: u8) -> BaseEntry {
		BaseEntry {
			tenant: TENANT,
			table: TableObjectId::new([3; 16]),
			key_identity: [key; 32],
			hlc: HybridTimestamp {
				physical_ms: at,
				logical: 0,
				node_id: 1,
			},
			row_digest: [key ^ 0x5A; 32],
			tombstone: false,
			position: u64::from(chunk) << 56,
		}
	}

	fn candidate(gid: u64, predecessor_gid: u64, entries: &[BaseEntry]) -> StagedCandidate {
		StagedCandidate {
			oldest_visible: None,
			aged: None,
			gid,
			target_digest: [gid as u8; 32],
			predecessor_gid,
			chunks: chunk_sums(entries),
		}
	}

	#[tokio::test]
	async fn conditional_base_proof_checks_table_hlc_and_tombstones() {
		let (_dir, index) = open("proof-clock").await;
		let older = entry(1, 9, 0);
		let equal = entry(2, 10, 0);
		let newer = entry(3, 11, 0);
		let tombstone = BaseEntry {
			tombstone: true,
			..entry(4, 11, 0)
		};
		let other = BaseEntry {
			table: TableObjectId::new([4; 16]),
			..entry(5, 11, 0)
		};
		activate(&index, 1, 0, 8, vec![older, equal, newer, tombstone, other]).await;
		for (version, expected) in [
			(older, true),
			(equal, false),
			(newer, false),
			(tombstone, false),
			(other, true),
		] {
			let clear = index
				.proof_base_clear(TENANT, equal.table, vec![version.key_identity], equal.hlc)
				.await
				.unwrap();
			assert_eq!(clear, expected, "key {:?}", version.key_identity);
		}
	}

	async fn open(tag: &str) -> (crate::test_support::TestDir, PersistentLocalIndex) {
		let dir = crate::test_support::TestDir::new(&format!("wendelon-certified-base-{tag}"));
		let index = PersistentLocalIndex::initialize_new(dir.join("index.redb"), None)
			.await
			.unwrap();
		(dir, index)
	}

	#[tokio::test]
	async fn dc340_base_format_refuses_old_and_unknown_stores() {
		for (tag, format) in [
			("missing-format", None),
			("unknown-format", Some(b"99".as_slice())),
		] {
			let (dir, index) = open(tag).await;
			drop(index);
			let path = dir.join("index.redb");
			let db = redb::Database::open(&path).unwrap();
			let tx = db.begin_write().unwrap();
			{
				let mut meta = tx.open_table(BASE_META_TABLE).unwrap();
				match format {
					Some(format) => {
						meta.insert(BASE_FORMAT_KEY, format).unwrap();
					}
					None => {
						meta.remove(BASE_FORMAT_KEY).unwrap();
					}
				}
			}
			tx.commit().unwrap();
			drop(db);
			let error = match PersistentLocalIndex::open(path).await {
				Ok(_) => panic!("{tag} opened despite unsupported format"),
				Err(error) => error,
			};
			assert_eq!(
				error.kind(),
				ErrorKind::InvalidData,
				"{tag} must refuse before serving data",
			);
		}
	}

	// The RED source fixes the observable cursor and root names. GREEN must
	// write these from the same page transaction as the rows they describe.
	const STAGE_PROGRESS_TABLE: TableDefinition<&str, u64> =
		TableDefinition::new("base_stage_progress_v2");
	const STAGE_PROVISIONAL_TABLE: TableDefinition<&[u8], &[u8]> =
		TableDefinition::new("base_stage_provisional_v2");
	const RECLAIM_PROGRESS_TABLE: TableDefinition<&str, u64> =
		TableDefinition::new("base_reclaim_progress_v2");
	const PARKED_BASE_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("base_parked_v2");

	#[tokio::test]
	async fn dc340_absent_reclaim_progress_is_idle_but_wrong_type_is_an_error() {
		let (_dir, index) = open("reclaim-progress-shape").await;
		index
			.db
			.run(|db| {
				let tx = db.begin_write().map_err(redb_to_io)?;
				if tx
					.list_tables()
					.map_err(redb_to_io)?
					.any(|table| table.name() == RECLAIM_PROGRESS_TABLE.name())
				{
					tx.delete_table(RECLAIM_PROGRESS_TABLE)
						.map_err(redb_to_io)?;
				}
				tx.commit().map_err(redb_to_io)
			})
			.await
			.unwrap();
		let idle = index.reclaim_base_burst(1).await.unwrap();
		assert_eq!(idle.pages, 0);
		assert_eq!(idle.remaining_pages, 0);
		assert!(!idle.requeued);
		index
			.db
			.run(|db| {
				let tx = db.begin_write().map_err(redb_to_io)?;
				tx.open_table(TableDefinition::<&str, &[u8]>::new(
					"base_reclaim_progress_v2",
				))
				.map_err(redb_to_io)?;
				tx.commit().map_err(redb_to_io)
			})
			.await
			.unwrap();
		assert!(index.reclaim_base_burst(1).await.is_err());
	}

	async fn dc340_stage_prefix(index: &PersistentLocalIndex) -> std::io::Result<(u64, u64)> {
		index
			.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(STAGE_PROGRESS_TABLE).map_err(redb_to_io)?;
				let cursor = progress
					.get("cursor_rows")
					.map_err(redb_to_io)?
					.ok_or_else(|| Error::other("missing stage cursor"))?
					.value();
				let rows = tx
					.open_table(STAGE_PROVISIONAL_TABLE)
					.map_err(redb_to_io)?
					.len()
					.map_err(redb_to_io)?;
				Ok((cursor, rows))
			})
			.await
	}

	async fn dc340_reclaim_prefix(
		index: &PersistentLocalIndex,
	) -> std::io::Result<(u64, u64, u64)> {
		index
			.db
			.run(|db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let progress = tx.open_table(RECLAIM_PROGRESS_TABLE).map_err(redb_to_io)?;
				let cursor = progress
					.get("cursor_rows")
					.map_err(redb_to_io)?
					.ok_or_else(|| Error::other("missing reclaim cursor"))?
					.value();
				let pending_gid = progress
					.get("pending_gid")
					.map_err(redb_to_io)?
					.ok_or_else(|| Error::other("missing pending generation"))?
					.value();
				let parked = tx
					.open_table(PARKED_BASE_TABLE)
					.map_err(redb_to_io)?
					.len()
					.map_err(redb_to_io)?;
				Ok((cursor, parked, pending_gid))
			})
			.await
	}

	async fn dc340_crash_child(
		test_name: &str,
		path: &std::path::Path,
		phase: &str,
	) -> std::process::Output {
		let name = format!("{}::{test_name}", module_path!());
		let mut command = std::process::Command::new(std::env::current_exe().unwrap());
		command
			.args([
				name.trim_start_matches("wendelon::"),
				"--exact",
				"--nocapture",
			])
			.env("WENDELON_BASE_CRASH_CHILD", phase)
			.env("WENDELON_BASE_CRASH_INDEX", path);
		crate::test_support::run_test_child(&mut command, std::time::Duration::from_secs(120))
			.await
			.unwrap()
	}

	fn dc340_page_marker(output: &std::process::Output, page: u32) -> u64 {
		let stderr = String::from_utf8_lossy(&output.stderr);
		let prefix = format!("DC340_PAGE{page}=");
		let values: Vec<_> = stderr
			.lines()
			.filter_map(|line| line.strip_prefix(&prefix))
			.collect();
		assert_eq!(values.len(), 1, "DC340_PAGE_MARKER: {prefix} in {stderr}");
		values[0].parse().expect("DC340_PAGE_MARKER: cursor is u64")
	}

	// Drive the same bounded page step as the cooperative worker until its
	// durable pending cursor says there is no parked base left to reclaim.
	async fn dc340_resume_pending_reclaim(index: &PersistentLocalIndex) -> std::io::Result<()> {
		for _ in 0..1_000_000 {
			let report = dc340_drive_pending_reclaim(index, 32).await?;
			if report.pages > 32 {
				return Err(Error::other("DC340_RECLAIM_BURST_OVER_BUDGET"));
			}
			if report.remaining_pages == 0 {
				if report.requeued {
					return Err(Error::other("DC340_RECLAIM_REQUEUE_AFTER_DONE"));
				}
				return Ok(());
			}
			if report.pages == 0 || !report.requeued {
				return Err(Error::other("DC340_RECLAIM_NO_PROGRESS"));
			}
		}
		Err(Error::other("DC340_RECLAIM_TOO_MANY_BURSTS"))
	}

	#[derive(Debug, PartialEq, Eq)]
	struct ReclaimBurstReport {
		pages: usize,
		remaining_pages: usize,
		requeued: bool,
	}

	// The fixture drives the same bounded worker step as the node.
	async fn dc340_drive_pending_reclaim(
		index: &PersistentLocalIndex,
		max_pages: usize,
	) -> std::io::Result<ReclaimBurstReport> {
		let burst = index.reclaim_base_burst(max_pages).await?;
		Ok(ReclaimBurstReport {
			pages: burst.pages,
			remaining_pages: burst.remaining_pages,
			requeued: burst.requeued,
		})
	}

	fn dc340_hold() -> (
		BasePagePause,
		std::sync::mpsc::Receiver<()>,
		std::sync::mpsc::Sender<()>,
	) {
		let (reached, arrived) = std::sync::mpsc::channel();
		let (release, resume) = std::sync::mpsc::channel();
		(
			BasePagePause {
				reached,
				release: resume,
			},
			arrived,
			release,
		)
	}

	async fn dc340_arrived(arrived: std::sync::mpsc::Receiver<()>) {
		tokio::task::spawn_blocking(move || {
			arrived.recv_timeout(std::time::Duration::from_secs(10))
		})
		.await
		.unwrap()
		.expect("DC-340 premise: worker reached pause");
	}

	async fn dc340_writer_progress(index: std::sync::Arc<PersistentLocalIndex>) {
		begin(&index, 101, vec![owned(43, 11, 2)]).await;
		index
			.set_parent_intent_state(
				100,
				0,
				&[ParentIntentState::Intent],
				ParentIntentState::Complete,
			)
			.await
			.unwrap()
			.unwrap();
	}

	/// DC-340 RED 1: the stage worker currently owns both the index lock and
	/// redb's only write transaction while it scans the whole candidate.
	#[tokio::test]
	async fn dc340_stage_writer_finishes_while_stage_is_paused() {
		let (_dir, index) = open("dc340-stage-writer").await;
		let index = std::sync::Arc::new(index);
		begin(&index, 100, vec![owned(42, 10, 1)]).await;
		let entries = dc340_entries(2_500);
		let staged = candidate(1, 0, &entries);
		let (hold, arrived, release) = dc340_hold();
		*index.stage_page_pause.lock().unwrap() = Some(hold);
		let stage_index = index.clone();
		let stage = tokio::spawn(async move {
			stage_index
				.stage_base(staged, entries, Vec::new())
				.await
				.unwrap()
				.unwrap();
		});
		dc340_arrived(arrived).await;
		let mut writer = tokio::spawn(dc340_writer_progress(index));
		let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), &mut writer).await;
		let completed_while_paused = outcome.is_ok();
		let task_finished_before_release = writer.is_finished();
		let _ = release.send(());
		stage.await.unwrap();
		match outcome {
			Ok(done) => done.unwrap(),
			Err(_) => writer.await.unwrap(),
		}
		assert!(
			completed_while_paused && task_finished_before_release,
			"DC340_STAGE_WRITER_PROGRESS: writer must finish before the stage pause is released"
		);
	}

	/// DC-340 RED 2: verification currently runs inside activate_base's index
	/// lock and write transaction. The cluster control separately checks the
	/// actual producer stripe registry and fence order.
	#[tokio::test]
	async fn dc340_writer_finishes_while_staged_verification_is_paused() {
		let (_dir, index) = open("dc340-verify-writer").await;
		let index = std::sync::Arc::new(index);
		begin(&index, 100, vec![owned(42, 10, 1)]).await;
		let entries = vec![entry(1, 5, 0), entry(2, 6, 7)];
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		let (hold, arrived, release) = dc340_hold();
		*index.base_verify_pause.lock().unwrap() = Some(hold);
		let activate_index = index.clone();
		let activation =
			tokio::spawn(async move {
				activate_index
				.activate_base(
					Activation {
						gid: 1,
						target_digest: staged.target_digest,
						predecessor_gid: 0,
						chunks: staged.chunks,
						t: 0,
					},
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test().await,
				)
				.await
				.unwrap()
				.unwrap();
			});
		dc340_arrived(arrived).await;
		let mut writer = tokio::spawn(dc340_writer_progress(index));
		let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), &mut writer).await;
		let completed_while_paused = outcome.is_ok();
		let task_finished_before_release = writer.is_finished();
		let _ = release.send(());
		activation.await.unwrap();
		match outcome {
			Ok(done) => done.unwrap(),
			Err(_) => writer.await.unwrap(),
		}
		assert!(
			completed_while_paused && task_finished_before_release,
			"DC340_VERIFY_WRITER_PROGRESS: writer must finish before verification pause is released"
		);
	}

	/// DC-340 RED 3: the final install must be a short root flip. This pause
	/// currently falls before the full staged-to-active copy, while the sole
	/// redb write transaction and index lock are already held.
	#[tokio::test]
	async fn dc340_writer_finishes_while_install_is_paused() {
		let (_dir, index) = open("dc340-install-writer").await;
		let index = std::sync::Arc::new(index);
		begin(&index, 100, vec![owned(42, 10, 1)]).await;
		let entries = vec![entry(1, 5, 0), entry(2, 6, 7)];
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		let (hold, arrived, release) = dc340_hold();
		*index.base_install_pause.lock().unwrap() = Some(hold);
		let activate_index = index.clone();
		let activation =
			tokio::spawn(async move {
				activate_index
				.activate_base(
					Activation {
						gid: 1,
						target_digest: staged.target_digest,
						predecessor_gid: 0,
						chunks: staged.chunks,
						t: 0,
					},
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test().await,
				)
				.await
				.unwrap()
				.unwrap();
			});
		dc340_arrived(arrived).await;
		let mut writer = tokio::spawn(dc340_writer_progress(index));
		let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), &mut writer).await;
		let completed_while_paused = outcome.is_ok();
		let task_finished_before_release = writer.is_finished();
		let _ = release.send(());
		activation.await.unwrap();
		match outcome {
			Ok(done) => done.unwrap(),
			Err(_) => writer.await.unwrap(),
		}
		assert!(
			completed_while_paused && task_finished_before_release,
			"DC340_INSTALL_WRITER_PROGRESS: writer must finish before install pause is released"
		);
	}

	fn dc340_entries(n: usize) -> Vec<BaseEntry> {
		(0..n)
			.map(|i| {
				let mut row = entry(1, 5, 0);
				row.key_identity[..8].copy_from_slice(&(i as u64).to_be_bytes());
				row.row_digest[..8].copy_from_slice(&(i as u64).to_be_bytes());
				row
			})
			.collect()
	}

	/// DC-339 measurement, not a control: how long each pass over the whole base takes at
	/// `DC339_ROWS` rows (1,000,000 if unset), on the index alone, each under a live stop that
	/// is never set. It asserts nothing about time. Run it by name, alone, from an optimized
	/// build. The order question stands where the sort of ordered rows and the duplicate scan
	/// stood, and the map and the list are built by a pass's loop, as a build does it now.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	#[ignore = "DC-339 measurement of the whole-base passes; run by name"]
	async fn dc339_whole_base_pass_times() {
		use std::time::Instant;
		let rows: usize = std::env::var("DC339_ROWS")
			.ok()
			.and_then(|value| value.parse().ok())
			.unwrap_or(1_000_000);
		let (_dir, index) = open("dc339-pass-times").await;
		let index = std::sync::Arc::new(index);
		let mut entries = dc340_entries(rows);
		for (i, row) in entries.iter_mut().enumerate() {
			row.position = ((i % GENERATION_CHUNKS) as u64) << 56;
		}
		let ms = |since: Instant| since.elapsed().as_secs_f64() * 1_000.0;
		let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
		let stop = PassStop::of(&stop_rx);

		let began = Instant::now();
		let sums = chunk_sums_until(stop.computed(Pass::ReportHash, &entries)).unwrap();
		let chunk_sums_ms = ms(began);
		let sorted = entries.clone();
		// One question now stands where the sort of ordered rows and the duplicate scan stood:
		// its time is the first of the two columns, and the second is nothing.
		let began = Instant::now();
		let (mut ordered, mut duplicate) = (true, false);
		for pair in stop.computed(Pass::StageOrder, sorted.windows(2)) {
			let pair = pair.unwrap();
			match pair[0].key().cmp(&pair[1].key()) {
				std::cmp::Ordering::Less => {}
				std::cmp::Ordering::Equal => duplicate = true,
				std::cmp::Ordering::Greater => ordered = false,
			}
		}
		let sort_ordered_ms = ms(began);
		let duplicate_scan_ms = 0.0;
		assert!(ordered && !duplicate);
		let began = Instant::now();
		let mut winners: std::collections::BTreeMap<
			(TenantId, TableObjectId, [u8; 32]),
			BaseEntry,
		> = std::collections::BTreeMap::new();
		for entry in stop.computed(Pass::BuildCandidate, sorted) {
			let entry = entry.unwrap();
			winners.insert((entry.tenant, entry.table, entry.key_identity), entry);
		}
		let collect_map_ms = ms(began);
		let began = Instant::now();
		let mut back: Vec<BaseEntry> = Vec::with_capacity(winners.len());
		for entry in stop.computed(Pass::BuildCandidate, winners.into_values()) {
			back.push(entry.unwrap());
		}
		let collect_back_ms = ms(began);
		assert_eq!(back.len(), rows);
		drop(back);

		let staged = StagedCandidate {
			oldest_visible: None,
			aged: None,
			gid: 1,
			target_digest: [1; 32],
			predecessor_gid: 0,
			chunks: sums,
		};
		let (arrived, release) = index.stage_readback_watch.arm();
		let stage_index = index.clone();
		let stage_candidate = staged.clone();
		let began = Instant::now();
		let stage_stop = stop.clone();
		let stage = tokio::spawn(async move {
			stage_index
				.stage_base_with_stop(stage_candidate, entries, Vec::new(), None, &stage_stop)
				.await
		});
		tokio::task::spawn_blocking(move || arrived.recv())
			.await
			.unwrap()
			.expect("the stage reaches its read-back");
		let stage_to_readback_ms = ms(began);
		let began = Instant::now();
		release.send(()).unwrap();
		stage.await.unwrap().unwrap().unwrap();
		let readback_and_publish_ms = ms(began);
		assert_eq!(index.stage_readback_watch.visits(), rows);

		let began = Instant::now();
		assert_eq!(
			index.staged_rows_match_until(stop.clone()).await.unwrap(),
			Ok(true)
		);
		let staged_rows_match_ms = ms(began);
		let began = Instant::now();
		let loaded = index
			.base_entries_until(true, stop.clone())
			.await
			.unwrap()
			.unwrap();
		let base_entries_ms = ms(began);
		assert_eq!(loaded.len(), rows);
		drop(loaded);
		let began = Instant::now();
		let verified = index
			.preverify_committed_until(
				&Activation {
					gid: 1,
					target_digest: staged.target_digest,
					predecessor_gid: 0,
					chunks: staged.chunks.clone(),
					t: 8,
				},
				None,
				// Not validated: no published proof stands in for the pass.
				false,
				&stop,
			)
			.await
			.unwrap();
		let verify_stage_ms = ms(began);
		assert!(verified.is_ok());
		eprintln!(
			"DC339_PASS_TIMES rows={rows} chunk_sums_ms={chunk_sums_ms:.1} sort_ordered_ms={sort_ordered_ms:.1} duplicate_scan_ms={duplicate_scan_ms:.1} collect_map_ms={collect_map_ms:.1} collect_back_ms={collect_back_ms:.1} stage_to_readback_ms={stage_to_readback_ms:.1} readback_and_publish_ms={readback_and_publish_ms:.1} staged_rows_match_ms={staged_rows_match_ms:.1} base_entries_ms={base_entries_ms:.1} verify_stage_ms={verify_stage_ms:.1}"
		);
	}

	/// DC-339, the stop at scale: on the index alone, at `DC339_ROWS` rows (3,000,000 if unset),
	/// a stop set while the read-back is held at its first row ends the stage with `Stopped`
	/// within 250 ms of the release. Run it by name, alone, from an optimized build.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	#[ignore = "DC-339 stop at scale; run by name"]
	async fn dc339_a_stop_at_scale_ends_the_read_back_within_its_bound() {
		use std::time::Instant;
		let rows: usize = std::env::var("DC339_ROWS")
			.ok()
			.and_then(|value| value.parse().ok())
			.unwrap_or(3_000_000);
		let (_dir, index) = open("dc339-stop-at-scale").await;
		let index = std::sync::Arc::new(index);
		let mut entries = dc340_entries(rows);
		for (i, row) in entries.iter_mut().enumerate() {
			row.position = ((i % GENERATION_CHUNKS) as u64) << 56;
		}
		let staged = candidate(1, 0, &entries);
		let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
		let stop = PassStop::of(&stop_rx);
		let (arrived, release) = index.stage_readback_watch.arm();
		let stage_index = index.clone();
		let stage = tokio::spawn(async move {
			stage_index
				.stage_base_with_stop(staged, entries, Vec::new(), None, &stop)
				.await
		});
		tokio::task::spawn_blocking(move || arrived.recv())
			.await
			.unwrap()
			.expect("the stage reaches its read-back");
		assert_eq!(index.stage_readback_watch.visits(), 1);
		stop_tx.send(true).unwrap();
		let began = Instant::now();
		release.send(()).unwrap();
		let outcome = stage.await.unwrap().unwrap();
		let ended_ms = began.elapsed().as_secs_f64() * 1_000.0;
		let visited = index.stage_readback_watch.visits() - 1;
		eprintln!(
			"DC339_STOP_AT_SCALE rows={rows} ended_ms={ended_ms:.1} limit_ms=250 visited_after_stop={visited} outcome={outcome:?}"
		);
		assert_eq!(outcome, Err(StageRefusal::Stopped));
		assert!(visited <= 1_024, "the declared limit of rows after a stop");
		assert_eq!(index.base_meta().await.unwrap().staged, None);
		assert!(
			ended_ms <= 250.0,
			"DC339_STOP_AT_SCALE: the stage ended {ended_ms:.1} ms after the release"
		);
	}

	/// DC-339: the stoppable chunk sums and aged evidence are the old ones on the same rows, with
	/// no stop and with a stop that is never set; rows in order and out of order; and a stop
	/// that is set gives `Stopped` and no part of either.
	#[test]
	fn dc339_the_stoppable_evidence_equals_the_old_one_on_the_same_rows() {
		let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
		for rows in [0, 1, 1_023, 1_024, 1_025, 5_000] {
			let mut ordered = dc340_entries(rows);
			for (i, row) in ordered.iter_mut().enumerate() {
				row.position = ((i % GENERATION_CHUNKS) as u64) << 56;
				row.tombstone = i % 7 == 0;
			}
			let mut reversed = ordered.clone();
			reversed.reverse();
			for entries in [&ordered, &reversed] {
				let sums = chunk_sums(entries);
				let aged = aged_evidence(entries);
				assert_eq!(aged.count, rows as u64);
				for stop in [PassStop::never(), PassStop::of(&stop_rx)] {
					for pass in Pass::ALL {
						assert_eq!(
							chunk_sums_until(stop.computed(pass, entries)),
							Ok(sums.clone())
						);
						assert_eq!(aged_evidence_until(&stop, pass, entries), Ok(aged));
					}
				}
			}
			assert_eq!(aged_evidence(&ordered), aged_evidence(&reversed));
		}
		stop_tx.send(true).unwrap();
		let stop = PassStop::of(&stop_rx);
		for rows in [0, 1, 5_000] {
			let entries = dc340_entries(rows);
			assert_eq!(
				chunk_sums_until(stop.computed(Pass::ReportHash, &entries)),
				Err(Stopped)
			);
			assert_eq!(
				aged_evidence_until(&stop, Pass::RecoveredReport, &entries),
				Err(Stopped)
			);
		}
	}

	/// DC-339: a stop during the verification before an activation ends it as `Stopped` also when
	/// a damaged row was already seen: a stopped pass reports nothing about the rows. With no
	/// stop the same verification reports the damage.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn dc339_a_stop_during_the_verification_ends_it_also_after_a_damaged_row() {
		use pass_stop::PassWatches;
		const LIMIT: usize = 1_024;
		const ROWS: usize = 8 * LIMIT;
		let (_dir, index) = open("dc339-verify-after-damage").await;
		let index = std::sync::Arc::new(index);
		let entries = dc340_entries(ROWS);
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		index
			.damage_staged_row_for_test(|value| *value = vec![0xff, 0x00])
			.await
			.unwrap();
		let activation = Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks: staged.chunks.clone(),
			t: 8,
		};
		for stop_it in [true, false] {
			let watches = std::sync::Arc::new(PassWatches::default());
			let (arrived, release) = watches.of(Pass::VerifyStage).arm();
			let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
			let stop = PassStop::of(&stop_rx).watched(&watches);
			let (verify_index, verify_activation) = (index.clone(), activation.clone());
			let verify = tokio::spawn(async move {
				verify_index
					.preverify_committed_until(&verify_activation, None, false, &stop)
					.await
			});
			tokio::task::spawn_blocking(move || arrived.recv())
				.await
				.unwrap()
				.expect("the verification reaches its first row");
			if stop_it {
				stop_tx.send(true).unwrap();
			}
			release.send(()).unwrap();
			let outcome = verify.await.unwrap();
			let visited = watches.of(Pass::VerifyStage).visits() - 1;
			eprintln!(
				"DC339_VERIFY_AFTER_DAMAGE stop={stop_it} visited_after={visited} outcome={:?}",
				outcome.as_ref().map(|inner| inner.as_ref().map(|_| ()))
			);
			if stop_it {
				// First, so that a verification that runs on fails here, whatever it returned.
				assert!(
					visited <= LIMIT,
					"DC339_PASS_RAN_ON: the verification visited {visited} more rows after the stop"
				);
				assert!(
					matches!(outcome, Ok(Err(ActivateRefusal::Stopped))),
					"a stopped verification reports nothing about the rows"
				);
			} else {
				assert!(outcome.is_err(), "with no stop the damage is reported");
				assert_eq!(visited, ROWS - 1);
			}
		}
	}

	/// DC-339: the staged rows hashed against their staged candidate, when a stage finds its own
	/// candidate already staged. No path of the maintenance service reaches this pass today (a
	/// serial build restages, and the overlap worker starts only with nothing staged), so it is
	/// held here, on the index: a stop inside it ends the stage with `Stopped` within the row
	/// limit and changes nothing; with no stop the same stage finds its rows and returns `Ok`.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn dc339_a_stop_during_the_staged_rows_check_ends_it_within_the_row_limit() {
		use pass_stop::PassWatches;
		// The declared limit of rows after a stop, as a number: not the product's constant.
		const LIMIT: usize = 1_024;
		const ROWS: usize = 8 * LIMIT;
		let (_dir, index) = open("dc339-staged-rows-match").await;
		let index = std::sync::Arc::new(index);
		let entries = dc340_entries(ROWS);
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let transactions = index.write_tx_budget.snapshot().len();
		for stop_it in [true, false] {
			let watches = std::sync::Arc::new(PassWatches::default());
			let (arrived, release) = watches.of(Pass::StagedRowsMatch).arm();
			let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
			let stop = PassStop::of(&stop_rx).watched(&watches);
			let (stage_index, again, rows) = (index.clone(), staged.clone(), entries.clone());
			let stage = tokio::spawn(async move {
				stage_index
					.stage_base_with_stop(again, rows, Vec::new(), None, &stop)
					.await
			});
			tokio::task::spawn_blocking(move || arrived.recv())
				.await
				.unwrap()
				.expect("the stage reaches its staged-rows check");
			assert_eq!(watches.of(Pass::StagedRowsMatch).visits(), 1);
			if stop_it {
				stop_tx.send(true).unwrap();
			}
			release.send(()).unwrap();
			let outcome = stage.await.unwrap().unwrap();
			let visited = watches.of(Pass::StagedRowsMatch).visits() - 1;
			eprintln!(
				"DC339_STAGED_ROWS_MATCH stop={stop_it} visited_after={visited} outcome={outcome:?}"
			);
			assert_eq!(index.write_tx_budget.snapshot().len(), transactions);
			assert_eq!(
				index.base_meta().await.unwrap().staged,
				Some(staged.clone())
			);
			assert!(index.staged_rows_match().await.unwrap());
			if stop_it {
				// First, so that a check that runs on fails here, whatever it then returned.
				assert!(
					visited <= LIMIT,
					"DC339_PASS_RAN_ON: the staged-rows check visited {visited} more rows after the stop"
				);
				assert_eq!(outcome, Err(StageRefusal::Stopped));
			} else {
				assert_eq!(outcome, Ok(()));
				assert_eq!(visited, ROWS - 1, "the watch counts every staged row");
			}
		}
	}

	fn dc340_ordered_rows(rows: &[BaseEntry]) -> Vec<BaseEntry> {
		let mut ordered = rows.to_vec();
		ordered.sort_unstable_by_key(BaseEntry::key);
		ordered
	}

	/// DC-340 RED 3b: count the actual rows and encoded bytes written in one
	/// index-DB transaction, at two base sizes. Wall time is checked only in
	/// the release diagnostic.
	async fn dc340_budget_fixture(
		n: usize,
	) -> (crate::test_support::TestDir, PersistentLocalIndex) {
		let (dir, index) = open(&format!("dc340-page-budget-{n}")).await;
		activate(&index, 1, 0, 0, dc340_entries(n)).await;
		let mut next = dc340_entries(n);
		for (i, entry) in next.iter_mut().take(n / 2).enumerate() {
			let replacement = ((n + i) as u64).to_be_bytes();
			entry.key_identity[..8].copy_from_slice(&replacement);
			entry.row_digest[..8].copy_from_slice(&replacement);
		}
		let staged = candidate(2, 1, &next);
		index
			.stage_base(staged.clone(), next.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		// A populated stage is replaced, so clearing the old rows must also be paged.
		index
			.restage_base(staged.clone(), next, Vec::new())
			.await
			.unwrap()
			.unwrap();
		index
			.activate_base(
				Activation {
					gid: 2,
					target_digest: staged.target_digest,
					predecessor_gid: 1,
					chunks: staged.chunks,
					t: 0,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		if dc340_reclaim_prefix(&index).await.is_ok() {
			dc340_resume_pending_reclaim(&index).await.unwrap();
		}
		(dir, index)
	}

	#[tokio::test]
	async fn dc340_stage_uses_bounded_write_transactions() {
		let mut observed = Vec::new();
		for n in [1_000, 50_000] {
			let (_dir, index) = dc340_budget_fixture(n).await;
			let records: Vec<_> = index
				.write_tx_budget
				.snapshot()
				.into_iter()
				.filter(|r| r.phase == "stage" || r.phase == "restage")
				.collect();
			let staged_rows: usize = records
				.iter()
				.filter(|r| r.phase == "stage")
				.map(|r| r.rows)
				.sum();
			let restaged_rows: usize = records
				.iter()
				.filter(|r| r.phase == "restage")
				.map(|r| r.rows)
				.sum();
			assert!(
				staged_rows >= 2 * n && restaged_rows >= n,
				"DC340_STAGE_COUNTER_ARMED: {n}-row fixture counted stage={staged_rows} restage={restaged_rows}"
			);
			assert!(
				records.iter().any(|r| r.bytes > 0),
				"DC340_STAGE_COUNTER_ARMED: stage encoded bytes were not counted"
			);
			observed.extend(records);
		}
		assert!(
			!observed.is_empty(),
			"DC340_STAGE_COUNTER_ARMED: no stage write transaction observed"
		);
		assert!(
			observed.iter().any(|r| r.rows > 0 && r.bytes > 0),
			"DC340_STAGE_COUNTER_ARMED: stage rows and bytes were not counted"
		);
		let worst = observed.iter().max_by_key(|r| (r.rows, r.bytes)).unwrap();
		assert!(
			observed
				.iter()
				.all(|r| r.rows <= 2_048 && r.bytes <= 512 * 1024),
			"DC340_STAGE_PAGE_BUDGET: one tx wrote {} rows / {} encoded bytes",
			worst.rows,
			worst.bytes
		);
	}

	#[tokio::test]
	async fn dc340_install_uses_bounded_write_transactions() {
		let mut observed = Vec::new();
		let mut copied = 0;
		for n in [1_000, 50_000] {
			let (_dir, index) = dc340_budget_fixture(n).await;
			let records: Vec<_> = index
				.write_tx_budget
				.snapshot()
				.into_iter()
				.filter(|r| r.phase == "activate")
				.collect();
			assert!(
				records.iter().any(|r| r.rows > 0 && r.bytes > 0),
				"DC340_INSTALL_COUNTER_ARMED: {n}-row install was not counted"
			);
			observed.extend(records);
			copied = copied.max(
				index
					.base_install_max_tx_rows
					.load(std::sync::atomic::Ordering::Relaxed),
			);
		}
		assert!(
			!observed.is_empty(),
			"DC340_INSTALL_COUNTER_ARMED: no install write transaction observed"
		);
		assert!(
			observed.iter().any(|r| r.rows > 0 && r.bytes > 0),
			"DC340_INSTALL_COUNTER_ARMED: install rows and bytes were not counted"
		);
		let worst = observed.iter().max_by_key(|r| (r.rows, r.bytes)).unwrap();
		assert!(
			observed
				.iter()
				.all(|r| r.rows <= 2_048 && r.bytes <= 512 * 1024),
			"DC340_INSTALL_PAGE_BUDGET: one tx changed {} rows / {} encoded bytes",
			worst.rows,
			worst.bytes
		);
		assert_eq!(
			copied, 0,
			"DC340_FLIP_COPIED_ROWS: root flip copied {copied} base rows"
		);
	}

	#[tokio::test]
	async fn dc340_verification_uses_bounded_decode_buffer() {
		let mut peak = 0;
		for n in [1_000, 50_000] {
			let (_dir, index) = dc340_budget_fixture(n).await;
			peak = peak.max(
				index
					.base_verify_peak_buffer_rows
					.load(std::sync::atomic::Ordering::Relaxed),
			);
		}
		assert!(
			peak <= 2_048,
			"DC340_VERIFY_BUFFER_BUDGET: retained {peak} decoded base rows"
		);
	}

	#[tokio::test]
	async fn dc340_no_nonempty_whole_table_operation_in_write_transactions() {
		let mut observed = Vec::new();
		for n in [1_000, 50_000] {
			let (_dir, index) = dc340_budget_fixture(n).await;
			observed.extend(index.write_tx_budget.snapshot());
		}
		let count: usize = observed.iter().map(|r| r.nonempty_whole_table_ops).sum();
		assert_eq!(
			count, 0,
			"DC340_NONEMPTY_WHOLE_TABLE_OP: {count} nonempty retain/delete operations in write transactions"
		);
	}

	#[tokio::test]
	async fn dc340_stage_checkpoints_after_at_most_four_pages() {
		let (_dir, index) = open("dc340-stage-checkpoint").await;
		let entries = dc340_entries(100_000);
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let records: Vec<_> = index
			.write_tx_budget
			.snapshot()
			.into_iter()
			.filter(|r| r.phase == "stage")
			.collect();
		assert!(
			records.len() >= 49,
			"DC340_STAGE_PAGE_COUNT: expected at least 49 write pages for 100000 rows, got {}",
			records.len()
		);
		let mut none_run = 0;
		let mut max_none_run = 0;
		let mut span_bytes = 0;
		let mut max_span_bytes = 0;
		for record in records {
			span_bytes += record.bytes;
			if record.immediate {
				max_span_bytes = max_span_bytes.max(span_bytes);
				span_bytes = 0;
				none_run = 0;
			} else {
				none_run += 1;
				max_none_run = max_none_run.max(none_run);
			}
		}
		assert!(
			max_none_run <= 3,
			"DC340_CHECKPOINT_SPACING: {max_none_run} None commits without an Immediate checkpoint"
		);
		assert!(
			max_span_bytes.max(span_bytes) <= 2 * 1024 * 1024,
			"DC340_CHECKPOINT_BYTES: {} encoded bytes in one checkpoint span",
			max_span_bytes.max(span_bytes)
		);
	}

	#[tokio::test]
	async fn dc340_restage_clear_checkpoints_after_at_most_four_pages() {
		let (_dir, index) = open("dc340-restage-clear-checkpoint").await;
		let entries = dc340_entries(100_000);
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let previous_records = index.write_tx_budget.snapshot().len();
		index
			.restage_base(staged, entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		let clear_records: Vec<_> = index
			.write_tx_budget
			.snapshot()
			.into_iter()
			.skip(previous_records)
			.filter(|r| r.phase == "restage" && r.freed_value_bytes > 0)
			.collect();
		assert!(
			clear_records.len() >= 49,
			"DC340_CLEAR_PAGE_COUNT: expected at least 49 clear pages, got {}",
			clear_records.len()
		);
		let mut none_run = 0;
		let mut max_none_run = 0;
		let mut span_bytes = 0;
		let mut max_span_bytes = 0;
		for record in clear_records {
			span_bytes += record.bytes + record.freed_value_bytes;
			if record.immediate {
				max_span_bytes = max_span_bytes.max(span_bytes);
				span_bytes = 0;
				none_run = 0;
			} else {
				none_run += 1;
				max_none_run = max_none_run.max(none_run);
			}
		}
		assert!(
			max_none_run <= 3,
			"DC340_CLEAR_CHECKPOINT_SPACING: {max_none_run} None clear commits without an Immediate checkpoint"
		);
		assert!(
			max_span_bytes.max(span_bytes) <= 2 * 1024 * 1024,
			"DC340_CLEAR_CHECKPOINT_BYTES: {} encoded bytes in one checkpoint span",
			max_span_bytes.max(span_bytes)
		);
	}

	#[tokio::test]
	async fn dc340_restage_write_checkpoints_after_at_most_four_pages() {
		let (_dir, index) = open("dc340-restage-write-checkpoint").await;
		let entries = dc340_entries(100_000);
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let previous_records = index.write_tx_budget.snapshot().len();
		index
			.restage_base(staged, entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		let records: Vec<_> = index
			.write_tx_budget
			.snapshot()
			.into_iter()
			.skip(previous_records)
			.filter(|r| r.phase == "restage" && r.freed_value_bytes == 0 && r.rows > 100)
			.collect();
		assert!(
			records.len() >= 49,
			"DC340_RESTAGE_PAGE_COUNT: expected at least 49 write pages, got {}",
			records.len()
		);
		let mut none_run = 0;
		let mut max_none_run = 0;
		let mut span_bytes = 0;
		let mut max_span_bytes = 0;
		for record in records {
			span_bytes += record.bytes;
			if record.immediate {
				max_span_bytes = max_span_bytes.max(span_bytes);
				span_bytes = 0;
				none_run = 0;
			} else {
				none_run += 1;
				max_none_run = max_none_run.max(none_run);
			}
		}
		assert!(
			max_none_run <= 3,
			"DC340_RESTAGE_CHECKPOINT_SPACING: {max_none_run} None commits without an Immediate checkpoint"
		);
		assert!(
			max_span_bytes.max(span_bytes) <= 2 * 1024 * 1024,
			"DC340_RESTAGE_CHECKPOINT_BYTES: {} encoded bytes in one checkpoint span",
			max_span_bytes.max(span_bytes)
		);
	}

	/// DC-340 RED 4: a process stops after one durable stage page, before its
	/// candidate is reportable. The index file is really closed and reopened.
	/// Main has one atomic stage transaction, so it cannot reach this boundary.
	#[tokio::test]
	async fn dc340_reopen_between_stage_pages_keeps_candidate_unpublished() {
		use std::sync::atomic::Ordering::SeqCst;
		let (dir, index) = open("dc340-reopen-stage-page").await;
		let path = dir.join("index.redb");
		let entries = dc340_entries(3_000);
		let staged = candidate(1, 0, &entries);
		index.stop_stage_after_page_for_test.store(true, SeqCst);
		let result = index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await;
		assert!(
			result
				.as_ref()
				.err()
				.is_some_and(|e| e.kind() == ErrorKind::Interrupted),
			"DC340_STAGE_PAGE_REOPEN: stop after a committed page before candidate publication"
		);
		index
			.damage_staged_row_for_test(|value| *value = vec![0xff, 0x00])
			.await
			.unwrap();
		drop(index);
		let reopened = PersistentLocalIndex::open(path).await.unwrap();
		assert_eq!(reopened.base_meta().await.unwrap().active_gid, 0);
		assert!(reopened.base_meta().await.unwrap().staged.is_none());
		assert!(reopened.base_entries(false).await.unwrap().is_empty());
		reopened
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		assert!(reopened.staged_rows_match().await.unwrap());
		let activation = Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks: staged.chunks.clone(),
			t: 8,
		};
		reopened.drop_staged_row_for_test().await.unwrap();
		let before = reopened.activation_tables_for_test().await.unwrap();
		assert_eq!(
			reopened
				.activate_base(
					activation.clone(),
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test(
					)
					.await,
				)
				.await
				.unwrap(),
			Err(ActivateRefusal::StagedRowsMismatch)
		);
		assert_eq!(reopened.activation_tables_for_test().await.unwrap(), before);
		reopened
			.restage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		reopened
			.activate_base(
				activation.clone(),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		let (_reference_dir, reference) = open("dc340-uninterrupted-stage-reference").await;
		reference
			.stage_base(staged, entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		reference
			.activate_base(
				activation,
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			reopened.base_meta().await.unwrap(),
			reference.base_meta().await.unwrap()
		);
		assert_eq!(reopened.base_entries(false).await.unwrap(), entries);
		assert_eq!(
			reopened.base_entries(false).await.unwrap(),
			reference.base_entries(false).await.unwrap()
		);
		assert_eq!(
			reopened.installed_cut().await.unwrap(),
			reference.installed_cut().await.unwrap()
		);
	}

	/// DC-339: a maintenance stop after a durable stage page leaves an
	/// unpublished prefix that a real reopen can discard and stage exactly.
	#[tokio::test]
	async fn dc339_stopped_stage_reopens_and_restarts_exactly() {
		let (dir, index) = open("dc339-stopped-stage-reopen").await;
		let index = std::sync::Arc::new(index);
		let path = dir.join("index.redb");
		let entries = dc340_entries(3_000);
		let staged = candidate(1, 0, &entries);
		let (hold, arrived, release) = dc340_hold();
		*index.stage_page_pause.lock().unwrap() = Some(hold);
		let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
		let stage_index = index.clone();
		let stage_candidate = staged.clone();
		let stage_entries = entries.clone();
		let stage = tokio::spawn(async move {
			stage_index
				.stage_base_with_stop(
					stage_candidate,
					stage_entries,
					Vec::new(),
					None,
					&PassStop::of(&stop_rx),
				)
				.await
		});
		dc340_arrived(arrived).await;
		let (cursor, rows) = dc340_stage_prefix(&index).await.unwrap();
		if cursor == 0 || cursor >= entries.len() as u64 || rows != cursor {
			let _ = release.send(());
			panic!("DC339 stopped-stage prefix premise: {cursor} {rows}");
		}
		stop_tx.send(true).unwrap();
		release.send(()).unwrap();
		assert_eq!(
			stage.await.unwrap().unwrap(),
			Err(StageRefusal::Stopped),
			"DC339 stage observes stop before a second page"
		);
		assert!(index.base_meta().await.unwrap().staged.is_none());
		drop(index);
		let reopened = PersistentLocalIndex::open(path).await.unwrap();
		assert!(reopened.base_meta().await.unwrap().staged.is_none());
		assert!(reopened.base_entries(false).await.unwrap().is_empty());
		reopened
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		assert_eq!(reopened.base_entries(true).await.unwrap(), entries);
		let activation = Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks: staged.chunks.clone(),
			t: 8,
		};
		reopened
			.activate_base(
				activation.clone(),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		let (_reference_dir, reference) = open("dc339-stopped-stage-reference").await;
		reference
			.stage_base(staged, entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		reference
			.activate_base(
				activation,
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			reopened.base_meta().await.unwrap(),
			reference.base_meta().await.unwrap()
		);
		assert_eq!(reopened.base_entries(false).await.unwrap(), entries);
		assert_eq!(
			reopened.installed_cut().await.unwrap(),
			reference.installed_cut().await.unwrap()
		);
		assert_eq!(
			reopened.activation_tables_for_test().await.unwrap(),
			reference.activation_tables_for_test().await.unwrap()
		);
	}

	/// DC-340 RED 5: install commits the active root and cut first; the old
	/// base and cut-scoped debt remain durable pending work across a real reopen.
	#[tokio::test]
	async fn dc340_reopen_between_flip_and_reclaim_keeps_new_base_visible() {
		use std::sync::atomic::Ordering::SeqCst;
		let (dir, index) = open("dc340-reopen-flip").await;
		let path = dir.join("index.redb");
		let entries = vec![entry(1, 5, 0), entry(2, 6, 7)];
		let staged = candidate(1, 0, &entries);
		begin(&index, 3, vec![owned(43, 7, 2)]).await;
		index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		index.stop_install_after_flip_for_test.store(true, SeqCst);
		let result = index
			.activate_base(
				Activation {
					gid: 1,
					target_digest: staged.target_digest,
					predecessor_gid: 0,
					chunks: staged.chunks.clone(),
					t: 8,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await;
		assert!(
			result
				.as_ref()
				.err()
				.is_some_and(|e| e.kind() == ErrorKind::Interrupted),
			"DC340_FLIP_REOPEN: stop after committed root flip before paged reclaim"
		);
		drop(index);
		let reopened = PersistentLocalIndex::open(path).await.unwrap();
		let meta = reopened.base_meta().await.unwrap();
		assert_eq!(meta.active_gid, 1);
		assert_eq!(meta.active_chunks, staged.chunks);
		assert_eq!(reopened.base_entries(false).await.unwrap(), entries);
		assert!(reopened.base_meta().await.unwrap().staged.is_none());
		assert_eq!(
			reopened.installed_cut().await.unwrap(),
			CutState::Current(InstalledCut { gid: 1, t: 8 })
		);
		assert!(reopened.parent_intent(3, 0).await.unwrap().is_none());
		assert_eq!(
			reopened
				.version_owner(TENANT, owned(43, 7, 2))
				.await
				.unwrap(),
			None
		);
		assert!(
			reopened
				.validated_intent_stripes_through(8, 256)
				.await
				.unwrap()
				.iter()
				.all(|v| !v)
		);
	}

	/// The first reclaim page is committed with its cursor, then the process
	/// closes. The old root has three pages, so one page cannot empty it.
	#[tokio::test]
	async fn dc340_populated_flip_reclaim_reopen_matches_uninterrupted() {
		use std::sync::atomic::Ordering::SeqCst;
		let (dir, index) = open("dc340-populated-flip-reclaim").await;
		let path = dir.join("index.redb");
		activate(&index, 1, 0, 1, dc340_entries(5_000)).await;
		begin(&index, 3, vec![owned(43, 7, 2)]).await;
		let mut next = dc340_entries(5_000);
		for (i, row) in next.iter_mut().take(2_500).enumerate() {
			let key = (5_000 + i as u64).to_be_bytes();
			row.key_identity[..8].copy_from_slice(&key);
			row.row_digest[..8].copy_from_slice(&key);
		}
		let staged = candidate(2, 1, &next);
		index
			.stage_base(staged.clone(), next.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let activation = Activation {
			gid: 2,
			target_digest: staged.target_digest,
			predecessor_gid: 1,
			chunks: staged.chunks.clone(),
			t: 8,
		};
		index.stop_reclaim_after_page.store(1, SeqCst);
		let result = index
			.activate_base(
				activation.clone(),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await;
		assert!(
			result
				.as_ref()
				.err()
				.is_some_and(|e| e.kind() == ErrorKind::Interrupted),
			"DC340_RECLAIM_PAGE_REOPEN: first reclaim page must be a resumable boundary"
		);
		drop(index);
		let reopened = PersistentLocalIndex::open(path).await.unwrap();
		assert_eq!(reopened.base_meta().await.unwrap().active_gid, 2);
		assert_eq!(
			reopened.base_entries(false).await.unwrap(),
			dc340_ordered_rows(&next),
			"DC340_FLIP_VISIBLE_ROWS"
		);
		assert_eq!(
			reopened.installed_cut().await.unwrap(),
			CutState::Current(InstalledCut { gid: 2, t: 8 })
		);
		let prefix = dc340_reclaim_prefix(&reopened).await.unwrap();
		assert!(
			prefix.0 > 0
				&& prefix.0 <= 2_048
				&& prefix.1 > 0
				&& prefix.0 + prefix.1 == 5_000
				&& prefix.2 == 1,
			"DC340_RECLAIM_ONE_PAGE_CURSOR: {prefix:?}"
		);
		assert!(
			reopened.parent_intent(3, 0).await.unwrap().is_none(),
			"DC340_CUT_OVERLAY_INTENT"
		);
		assert!(
			reopened
				.version_owner(TENANT, owned(43, 7, 2))
				.await
				.unwrap()
				.is_none(),
			"DC340_CUT_OVERLAY_OWNER"
		);
		assert!(
			reopened
				.validated_intent_stripes_through(8, 256)
				.await
				.unwrap()
				.iter()
				.all(|v| !v),
			"DC340_CUT_OVERLAY_STRIPES"
		);
		// Abort the next reclaim page before its transaction commits. The
		// committed cursor and active root must survive the error and retry.
		reopened.fail_reclaim_before_page.store(2, SeqCst);
		assert!(
			dc340_drive_pending_reclaim(&reopened, 1).await.is_err(),
			"DC340_RECLAIM_INJECTED_PAGE_ERROR"
		);
		assert_eq!(
			dc340_reclaim_prefix(&reopened).await.unwrap(),
			prefix,
			"DC340_RECLAIM_ERROR_CURSOR"
		);
		assert_eq!(
			reopened.base_entries(false).await.unwrap(),
			dc340_ordered_rows(&next),
			"DC340_RECLAIM_ERROR_ACTIVE_ROWS"
		);
		dc340_resume_pending_reclaim(&reopened).await.unwrap();
		let (_ref_dir, reference) = open("dc340-populated-flip-reference").await;
		activate(&reference, 1, 0, 1, dc340_entries(5_000)).await;
		begin(&reference, 3, vec![owned(43, 7, 2)]).await;
		reference
			.stage_base(staged, next, Vec::new())
			.await
			.unwrap()
			.unwrap();
		reference
			.activate_base(
				activation,
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		dc340_resume_pending_reclaim(&reference).await.unwrap();
		assert_eq!(
			reopened.activation_tables_for_test().await.unwrap(),
			reference.activation_tables_for_test().await.unwrap(),
			"DC340_RECLAIM_REOPEN_ALL_TABLES"
		);
	}

	#[tokio::test]
	async fn dc340_large_intent_removal_counts_freed_bytes_and_yields_to_writers() {
		const VERSIONS: usize = 60_000;
		let (_dir, index) = open("dc340-large-intent-removal").await;
		let index = std::sync::Arc::new(index);
		let manifest: Vec<OwnedVersion> = (0..VERSIONS)
			.map(|i| {
				let mut version = owned(0, 10, 7);
				version.key_identity[..8].copy_from_slice(&(i as u64).to_be_bytes());
				version
			})
			.collect();
		let encoded = encode(&ParentIntent {
			tenant: TENANT,
			rsv: 40,
			ordinal: 0,
			claim_digest: [40; 32],
			range_start: 0,
			range_end: u64::MAX,
			content: [9; 32],
			manifest: manifest.clone(),
			state: ParentIntentState::Intent,
		})
		.unwrap();
		assert!(
			encoded.len() >= 4 * 1024 * 1024,
			"large-row premise: {} bytes",
			encoded.len()
		);
		begin(&index, 40, manifest).await;
		let staged = candidate(1, 0, &[]);
		index
			.stage_base(staged.clone(), Vec::new(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let (hold, arrived, release) = dc340_hold();
		*index.reclaim_page_hold.lock().unwrap() = Some(hold);
		let activation_index = index.clone();
		let activation = tokio::spawn(async move {
			activation_index
				.activate_base(
					Activation {
						gid: 1,
						target_digest: staged.target_digest,
						predecessor_gid: 0,
						chunks: staged.chunks,
						t: 40,
					},
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test(
					)
					.await,
				)
				.await
		});
		dc340_arrived(arrived).await;
		let writer_index = index.clone();
		let mut writer =
			tokio::spawn(
				async move { begin(&writer_index, 100_000, vec![owned(254, 20, 1)]).await },
			);
		let wrote_while_paused =
			tokio::time::timeout(std::time::Duration::from_secs(10), &mut writer).await;
		let _ = release.send(());
		wrote_while_paused
			.expect("parent writer finishes between reclaim pages")
			.unwrap();
		activation.await.unwrap().unwrap().unwrap();
		dc340_resume_pending_reclaim(&index).await.unwrap();
		let records = index.write_tx_budget.snapshot();
		let reclaim: Vec<_> = records
			.iter()
			.filter(|record| record.phase == "reclaim")
			.collect();
		let large: Vec<_> = reclaim
			.iter()
			.filter(|record| record.freed_value_bytes >= 4 * 1024 * 1024)
			.collect();
		assert_eq!(
			large.len(),
			1,
			"exactly one large intent row is removed: {large:?}"
		);
		assert!(
			reclaim.iter().all(|record| record.rows <= 2_048
				&& record.bytes <= 512 * 1024
				&& record.nonempty_whole_table_ops == 0),
			"every reclaim transaction stays within the write budget: {reclaim:?}"
		);
		assert!(
			large[0].freed_value_bytes >= encoded.len(),
			"the full freed value is reported"
		);
		eprintln!(
			"DC340_LARGE_INTENT: encoded={} freed={} write_rows={} write_bytes={} reclaim_transactions={}",
			encoded.len(),
			large[0].freed_value_bytes,
			large[0].rows,
			large[0].bytes,
			reclaim.len()
		);
	}

	#[tokio::test]
	async fn dc340_reclaim_bursts_without_waiting_for_maintenance_tick() {
		use std::sync::atomic::Ordering::SeqCst;
		let (_dir, index) = open("dc340-cooperative-reclaim-burst").await;
		activate(&index, 1, 0, 0, dc340_entries(80_000)).await;
		let mut next = dc340_entries(80_000);
		for (i, row) in next.iter_mut().take(40_000).enumerate() {
			let key = (80_000 + i as u64).to_be_bytes();
			row.key_identity[..8].copy_from_slice(&key);
			row.row_digest[..8].copy_from_slice(&key);
		}
		let staged = candidate(2, 1, &next);
		index
			.stage_base(staged.clone(), next.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		index.stop_install_after_flip_for_test.store(true, SeqCst);
		let result = index
			.activate_base(
				Activation {
					gid: 2,
					target_digest: staged.target_digest,
					predecessor_gid: 1,
					chunks: staged.chunks,
					t: 8,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await;
		assert!(
			result
				.as_ref()
				.err()
				.is_some_and(|e| e.kind() == ErrorKind::Interrupted),
			"DC340_BURST_PENDING_PREMISE: stop after flip with 80000 parked rows"
		);
		assert_eq!(dc340_reclaim_prefix(&index).await.unwrap(), (0, 80_000, 1));
		begin(&index, 100, vec![owned(42, 10, 1)]).await;
		let (hold, arrived, release) = dc340_hold();
		*index.reclaim_page_hold.lock().unwrap() = Some(hold);
		let index = std::sync::Arc::new(index);
		let before = index.write_tx_budget.snapshot().len();
		let work_index = index.clone();
		let first = tokio::spawn(async move { dc340_drive_pending_reclaim(&work_index, 32).await });
		dc340_arrived(arrived).await;
		let mut writer = tokio::spawn(dc340_writer_progress(index.clone()));
		let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), &mut writer).await;
		let finished_before_release = writer.is_finished();
		let _ = release.send(());
		match outcome {
			Ok(done) => done.unwrap(),
			Err(_) => writer.await.unwrap(),
		};
		assert!(
			finished_before_release,
			"DC340_RECLAIM_WRITER_PROGRESS: parent writer must finish between page transactions"
		);
		let first = first.await.unwrap().unwrap();
		assert!(
			first.pages == 32 && first.remaining_pages > 0 && first.requeued,
			"DC340_RECLAIM_BURST_32: one driver call must process 32 pages and requeue: {first:?}"
		);
		let prefix = dc340_reclaim_prefix(&index).await.unwrap();
		assert!(
			prefix.0 > 0 && prefix.1 > 0 && prefix.0 + prefix.1 == 80_000 && prefix.2 == 1,
			"DC340_RECLAIM_BURST_CURSOR: {prefix:?}"
		);
		let records: Vec<_> = index
			.write_tx_budget
			.snapshot()
			.into_iter()
			.skip(before)
			.filter(|r| r.phase == "reclaim")
			.collect();
		assert_eq!(records.len(), 32, "DC340_RECLAIM_PAGE_CENSUS");
		assert!(
			records.iter().all(|r| r.rows <= 2_048
				&& r.bytes <= 512 * 1024
				&& r.nonempty_whole_table_ops == 0),
			"DC340_RECLAIM_PAGE_BUDGET"
		);
		let mut total_pages = first.pages;
		let mut complete = false;
		for _ in 0..4 {
			let burst = dc340_drive_pending_reclaim(&index, 32).await.unwrap();
			assert!(
				(1..=32).contains(&burst.pages),
				"DC340_RECLAIM_FINAL_BURST: {burst:?}"
			);
			total_pages += burst.pages;
			if burst.remaining_pages == 0 {
				assert!(!burst.requeued, "DC340_RECLAIM_REQUEUE_AFTER_DONE");
				complete = true;
				break;
			}
			assert!(burst.requeued, "DC340_RECLAIM_MISSING_REQUEUE");
		}
		assert!(complete && total_pages > 32, "DC340_RECLAIM_FINAL_BURST");
		assert_eq!(index.base_meta().await.unwrap().active_gid, 2);
		assert_eq!(
			index.base_entries(false).await.unwrap(),
			dc340_ordered_rows(&next)
		);
	}

	/// A child exits with _exit after page 35. This bypasses redb Drop, which
	/// otherwise makes a graceful close an implicit durability checkpoint.
	#[tokio::test]
	async fn dc340_crash_after_stage_page_35_recovers_checkpoint_32() {
		if std::env::var_os("WENDELON_BASE_CRASH_CHILD").as_deref()
			== Some(std::ffi::OsStr::new("stage"))
		{
			let path =
				std::path::PathBuf::from(std::env::var_os("WENDELON_BASE_CRASH_INDEX").unwrap());
			let index = PersistentLocalIndex::open(path).await.unwrap();
			index
				.crash_after_page
				.lock()
				.unwrap()
				.replace((PagePhase::Stage, 35));
			let entries = dc340_entries(80_000);
			let staged = candidate(1, 0, &entries);
			let _ = index.stage_base(staged, entries, Vec::new()).await;
			unsafe { libc::_exit(87) }
		}
		let (dir, index) = open("dc340-stage-crash-page35").await;
		let path = dir.join("index.redb");
		drop(index);
		let output = dc340_crash_child(
			"dc340_crash_after_stage_page_35_recovers_checkpoint_32",
			&path,
			"stage",
		)
		.await;
		assert_eq!(
			output.status.code(),
			Some(86),
			"DC340_STAGE_CRASH_BOUNDARY: child did not commit page 35; stderr={}",
			String::from_utf8_lossy(&output.stderr)
		);
		let page32 = dc340_page_marker(&output, 32);
		let page35 = dc340_page_marker(&output, 35);
		assert!(
			0 < page32 && page32 < page35 && page35 < 80_000,
			"DC340_STAGE_CRASH_PAGE_ORDER: {page32} {page35}"
		);
		let reopened = PersistentLocalIndex::open(path).await.unwrap();
		assert_eq!(
			dc340_stage_prefix(&reopened).await.unwrap(),
			(page32, page32),
			"DC340_STAGE_DURABLE_PREFIX"
		);
		assert_eq!(reopened.base_meta().await.unwrap().active_gid, 0);
		assert!(
			reopened.base_meta().await.unwrap().staged.is_none(),
			"DC340_STAGE_EARLY_PUBLICATION"
		);
		let entries = dc340_entries(80_000);
		let staged = candidate(1, 0, &entries);
		reopened
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let activation = Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks: staged.chunks.clone(),
			t: 8,
		};
		reopened
			.activate_base(
				activation.clone(),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		let (_reference_dir, reference) = open("dc340-stage-crash-reference").await;
		reference
			.stage_base(staged, entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		reference
			.activate_base(
				activation,
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			reopened.activation_tables_for_test().await.unwrap(),
			reference.activation_tables_for_test().await.unwrap(),
			"DC340_STAGE_CRASH_RESUME_TABLES"
		);
	}

	#[tokio::test]
	async fn dc340_crash_after_reclaim_page_35_recovers_checkpoint_32() {
		if std::env::var_os("WENDELON_BASE_CRASH_CHILD").as_deref()
			== Some(std::ffi::OsStr::new("reclaim"))
		{
			let path =
				std::path::PathBuf::from(std::env::var_os("WENDELON_BASE_CRASH_INDEX").unwrap());
			let index = PersistentLocalIndex::open(path).await.unwrap();
			index
				.crash_after_page
				.lock()
				.unwrap()
				.replace((PagePhase::Reclaim, 35));
			let mut next = dc340_entries(80_000);
			for (i, row) in next.iter_mut().take(40_000).enumerate() {
				let key = (80_000 + i as u64).to_be_bytes();
				row.key_identity[..8].copy_from_slice(&key);
				row.row_digest[..8].copy_from_slice(&key);
			}
			let second = candidate(2, 1, &next);
			let _ = index
				.activate_base(
					Activation {
						gid: 2,
						target_digest: second.target_digest,
						predecessor_gid: 1,
						chunks: second.chunks,
						t: 8,
					},
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test(
					)
					.await,
				)
				.await;
			let _ = dc340_resume_pending_reclaim(&index).await;
			unsafe { libc::_exit(87) }
		}
		let (dir, index) = open("dc340-reclaim-crash-page35").await;
		let path = dir.join("index.redb");
		let old = dc340_entries(80_000);
		let first = candidate(1, 0, &old);
		index
			.stage_base(first.clone(), old, Vec::new())
			.await
			.unwrap()
			.unwrap();
		index
			.activate_base(
				Activation {
					gid: 1,
					target_digest: first.target_digest,
					predecessor_gid: 0,
					chunks: first.chunks,
					t: 1,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		let mut next = dc340_entries(80_000);
		for (i, row) in next.iter_mut().take(40_000).enumerate() {
			let key = (80_000 + i as u64).to_be_bytes();
			row.key_identity[..8].copy_from_slice(&key);
			row.row_digest[..8].copy_from_slice(&key);
		}
		let second = candidate(2, 1, &next);
		index
			.stage_base(second.clone(), next.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		drop(index);
		let output = dc340_crash_child(
			"dc340_crash_after_reclaim_page_35_recovers_checkpoint_32",
			&path,
			"reclaim",
		)
		.await;
		assert_eq!(
			output.status.code(),
			Some(86),
			"DC340_RECLAIM_CRASH_BOUNDARY: child did not commit page 35; stderr={}",
			String::from_utf8_lossy(&output.stderr)
		);
		let page32 = dc340_page_marker(&output, 32);
		let page35 = dc340_page_marker(&output, 35);
		assert!(
			0 < page32 && page32 < page35 && page35 < 80_000,
			"DC340_RECLAIM_CRASH_PAGE_ORDER: {page32} {page35}"
		);
		let reopened = PersistentLocalIndex::open(path).await.unwrap();
		assert_eq!(
			reopened.base_meta().await.unwrap().active_gid,
			2,
			"DC340_RECLAIM_ACTIVE_ROOT"
		);
		assert_eq!(
			reopened.base_entries(false).await.unwrap(),
			dc340_ordered_rows(&next),
			"DC340_RECLAIM_ACTIVE_ROWS"
		);
		assert_eq!(
			dc340_reclaim_prefix(&reopened).await.unwrap(),
			(page32, 80_000 - page32, 1),
			"DC340_RECLAIM_DURABLE_PREFIX"
		);
		dc340_resume_pending_reclaim(&reopened).await.unwrap();
		let (_reference_dir, reference) = open("dc340-reclaim-crash-reference").await;
		let old = dc340_entries(80_000);
		let first = candidate(1, 0, &old);
		reference
			.stage_base(first.clone(), old, Vec::new())
			.await
			.unwrap()
			.unwrap();
		reference
			.activate_base(
				Activation {
					gid: 1,
					target_digest: first.target_digest,
					predecessor_gid: 0,
					chunks: first.chunks,
					t: 1,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		reference
			.stage_base(second.clone(), next, Vec::new())
			.await
			.unwrap()
			.unwrap();
		reference
			.activate_base(
				Activation {
					gid: 2,
					target_digest: second.target_digest,
					predecessor_gid: 1,
					chunks: second.chunks,
					t: 8,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		dc340_resume_pending_reclaim(&reference).await.unwrap();
		assert_eq!(
			reopened.activation_tables_for_test().await.unwrap(),
			reference.activation_tables_for_test().await.unwrap(),
			"DC340_RECLAIM_CRASH_RESUME_TABLES"
		);
	}

	/// DC-340 integrity control: a direct test-helper mutation that begins
	/// after verification starts cannot alter the inventory installed by this
	/// activation. The old pre-read tamper clauses remain in the test below.
	async fn dc340_delayed_staged_mutation(changed_value: bool) {
		let tag = if changed_value {
			"dc340-delayed-staged-change"
		} else {
			"dc340-delayed-staged-drop"
		};
		let (_dir, index) = open(tag).await;
		let index = std::sync::Arc::new(index);
		let entries = vec![entry(1, 5, 0), entry(2, 6, 7)];
		let staged = candidate(1, 0, &entries);
		let expected_chunks = staged.chunks.clone();
		index
			.stage_base(staged.clone(), entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		let (hold, arrived, release) = dc340_hold();
		*index.base_verify_pause.lock().unwrap() = Some(hold);
		let activate_index = index.clone();
		let activation =
			tokio::spawn(async move {
				activate_index
				.activate_base(
					Activation {
						gid: 1,
						target_digest: staged.target_digest,
						predecessor_gid: 0,
						chunks: staged.chunks,
						t: 0,
					},
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test().await,
				)
				.await
				.unwrap()
				.unwrap();
			});
		dc340_arrived(arrived).await;
		let damage_index = index.clone();
		let damage = tokio::spawn(async move {
			if changed_value {
				damage_index
					.damage_staged_row_for_test(|value| {
						let mut row = decode_entry(value).unwrap();
						row.row_digest[0] ^= 1;
						*value = encode(&row).unwrap();
					})
					.await
			} else {
				damage_index.drop_staged_row_for_test().await
			}
		});
		let waited_on_guard = tokio::time::timeout(std::time::Duration::from_secs(10), async {
			while index
				.staged_mutation_waiters_for_test
				.load(std::sync::atomic::Ordering::SeqCst)
				== 0
			{
				tokio::task::yield_now().await;
			}
		})
		.await
		.is_ok();
		let committed_before_flip = damage.is_finished();
		let _ = release.send(());
		let activation_result = activation.await;
		let damage_result = damage.await.unwrap();
		assert!(
			waited_on_guard && !committed_before_flip,
			"DC340_STAGED_GUARD: helper must wait on the held staged-mutation lock until the flip"
		);
		activation_result.unwrap();
		assert!(damage_result.is_err(), "post-flip staged slot is empty");
		let active = index.base_entries(false).await.unwrap();
		assert_eq!(chunk_sums(&active), expected_chunks);
	}

	#[tokio::test]
	async fn dc340_delayed_staged_drop_cannot_change_installed_rows() {
		dc340_delayed_staged_mutation(false).await;
	}

	#[tokio::test]
	async fn dc340_delayed_staged_value_change_cannot_change_installed_rows() {
		dc340_delayed_staged_mutation(true).await;
	}

	#[tokio::test]
	async fn dc340_changed_staged_value_before_verification_changes_no_activation_table() {
		let (_dir, index) = open("dc340-changed-staged-value").await;
		let entries = vec![entry(1, 5, 0), entry(2, 6, 7)];
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		index
			.damage_staged_row_for_test(|value| {
				let mut row = decode_entry(value).unwrap();
				row.row_digest[0] ^= 1;
				*value = encode(&row).unwrap();
			})
			.await
			.unwrap();
		let before = index.activation_tables_for_test().await.unwrap();
		let refused = index
			.activate_base(
				Activation {
					gid: 1,
					target_digest: staged.target_digest,
					predecessor_gid: 0,
					chunks: staged.chunks,
					t: 8,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap();
		assert_eq!(refused, Err(ActivateRefusal::StagedRowsMismatch));
		assert_eq!(index.activation_tables_for_test().await.unwrap(), before);
	}

	/// CODEX-4: staged rows changed under unchanged metadata are never
	/// installed; a recovered candidate's rows are restored only by a rebuild
	/// that hashes to its staged evidence.
	#[tokio::test]
	async fn changed_staged_rows_never_activate_and_restore_only_from_matching_evidence() {
		let (_dir, index) = open("staged-rows").await;
		let entries = vec![entry(1, 5, 0), entry(2, 6, 7)];
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		assert!(index.staged_rows_match().await.unwrap());
		index.drop_staged_row_for_test().await.unwrap();
		assert!(!index.staged_rows_match().await.unwrap());
		let activation = Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks: staged.chunks.clone(),
			t: 8,
		};
		let before = index.base_meta().await.unwrap();
		assert_eq!(
			index
				.activate_base(
					activation.clone(),
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test(
					)
					.await
				)
				.await
				.unwrap(),
			Err(ActivateRefusal::StagedRowsMismatch)
		);
		assert_eq!(
			index.base_meta().await.unwrap(),
			before,
			"nothing installed"
		);
		assert!(index.base_entries(false).await.unwrap().is_empty());
		// A rebuild with other evidence is refused and changes nothing.
		assert_eq!(
			index
				.restage_base(staged.clone(), vec![entry(1, 5, 0)], Vec::new())
				.await
				.unwrap(),
			Err(StageRefusal::Conflicting)
		);
		assert!(!index.staged_rows_match().await.unwrap());
		// A rebuild that reproduces the staged evidence restores its rows.
		index
			.restage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		assert!(index.staged_rows_match().await.unwrap());
		index
			.activate_base(
				activation,
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(index.base_entries(false).await.unwrap().len(), 2);
	}

	fn owned(key: u8, at: u64, digest: u8) -> OwnedVersion {
		OwnedVersion {
			table: TableObjectId::new([3; 16]),
			key_identity: [key; 32],
			hlc: HybridTimestamp {
				physical_ms: at,
				logical: 0,
				node_id: 1,
			},
			row_digest: [digest; 32],
		}
	}

	fn version_key(version: &OwnedVersion) -> VersionKey {
		VersionKey {
			tenant: TENANT,
			table: version.table,
			key_identity: version.key_identity,
			hlc: version.hlc,
		}
	}

	async fn begin(index: &PersistentLocalIndex, rsv: u64, manifest: Vec<OwnedVersion>) {
		index
			.begin_parent_intent(ParentIntent {
				tenant: TENANT,
				rsv,
				ordinal: 0,
				claim_digest: [rsv as u8; 32],
				range_start: 0,
				range_end: u64::MAX,
				content: [9; 32],
				manifest,
				state: ParentIntentState::Intent,
			})
			.await
			.unwrap()
			.unwrap();
	}

	async fn activate(
		index: &PersistentLocalIndex,
		gid: u64,
		predecessor: u64,
		t: u64,
		entries: Vec<BaseEntry>,
	) {
		let staged = candidate(gid, predecessor, &entries);
		index
			.stage_base(staged.clone(), entries, Vec::new())
			.await
			.unwrap()
			.unwrap();
		index
			.activate_base(
				Activation {
					gid,
					target_digest: staged.target_digest,
					predecessor_gid: predecessor,
					chunks: staged.chunks,
					t,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
	}

	#[tokio::test]
	async fn a_large_cut_intent_retires_across_multiple_pages() {
		let (_dir, index) = open("large-cut-intent").await;
		let manifest: Vec<_> = (0..1_200u64)
			.map(|i| {
				let mut version = cut_version(0);
				version.key_identity[..8].copy_from_slice(&i.to_be_bytes());
				version.hlc.physical_ms = i + 100;
				version.row_digest[..8].copy_from_slice(&i.to_be_bytes());
				version
			})
			.collect();
		begin(&index, 5, manifest.clone()).await;
		activate(&index, 1, 0, 5, Vec::new()).await;
		assert!(!index.pending_base_work().await.unwrap());
		assert_eq!(index.raw_parent_intent_count_for_test().await.unwrap(), 0);
		for &position in &[0, 511, 512, 1_199] {
			assert_eq!(
				index
					.version_owner(TENANT, manifest[position])
					.await
					.unwrap(),
				None
			);
		}
		assert_eq!(index.debt_page(None, 2_000).await.unwrap().len(), 1_200);
	}

	/// ADR 0699 S5b: activation records, in its own transaction, positive debt
	/// for exactly the versions it makes obsolete; facts come from one read;
	/// debt retires only from its exact record with no owner, base entry or
	/// copy; a stale debt version owned again is protected.
	#[tokio::test]
	async fn activation_records_exactly_the_obsolete_versions_as_debt() {
		let (_dir, index) = open("debt").await;
		// Generation 1: key 3 at 1 in the base.
		let old = entry(3, 1, 0);
		activate(&index, 1, 0, 0, vec![old]).await;
		assert!(index.debt_page(None, 100).await.unwrap().is_empty());
		// Retained parents: rsv 5 owns key 1 (the next winner) and key 2 (a
		// loser); rsv 7 named key 4, whose owner entry now names another
		// producer.
		let winner = owned(1, 5, 0x11);
		let loser = owned(2, 5, 0x22);
		let never_appended = owned(5, 5, 0x55);
		begin(&index, 5, vec![winner, loser, never_appended]).await;
		let foreign = owned(4, 7, 0x44);
		begin(&index, 7, vec![foreign]).await;
		index
			.set_version_owner_for_test(TENANT, foreign, (99, 0))
			.await
			.unwrap();
		// Generation 2 (T = 8): key 1 at 5 wins, key 3 moves to 6.
		let mut new_winner = entry(1, 5, 0);
		new_winner.row_digest = winner.row_digest;
		activate(&index, 2, 1, 8, vec![new_winner, entry(3, 6, 0)]).await;
		let debt = index.debt_page(None, 100).await.unwrap();
		let listed: Vec<(VersionKey, DebtSource)> = debt
			.iter()
			.map(|(key, record)| (*key, record.source))
			.collect();
		let displaced = VersionKey {
			tenant: TENANT,
			table: old.table,
			key_identity: old.key_identity,
			hlc: old.hlc,
		};
		assert_eq!(
			listed.len(),
			3,
			"only the losers and the displaced entry: {listed:?}"
		);
		assert!(listed.contains(&(
			version_key(&never_appended),
			DebtSource::RetiredIntent { rsv: 5, ordinal: 0 }
		)));
		assert!(listed.contains(&(
			version_key(&loser),
			DebtSource::RetiredIntent { rsv: 5, ordinal: 0 }
		)));
		assert!(listed.contains(&(displaced, DebtSource::DisplacedBase { tombstone: false })));
		assert!(
			debt.iter().all(|(_, record)| record.gid == 2),
			"recorded by generation 2"
		);
		// A retry of the activation invents nothing.
		activate_again(&index, 2).await;
		assert_eq!(index.debt_page(None, 100).await.unwrap(), debt);

		// One coherent read of the facts.
		let facts = index
			.version_facts(vec![
				version_key(&winner).version_ref(),
				version_key(&loser).version_ref(),
			])
			.await
			.unwrap();
		assert_eq!(facts.active_gid(), 2);
		assert!(facts.get(0).debt.is_none(), "the winner is not debt");
		assert!(facts.get(1).debt.is_some() && !facts.get(1).owned);
		assert_eq!(
			facts.get(1).debt.as_ref().map(|(key, _)| key.table),
			Some(loser.table),
			"the debt names the version's table"
		);
		assert_eq!(
			index.version_owner(TENANT, foreign).await.unwrap(),
			Some((99, 0)),
			"another producer's ownership survives the activation"
		);

		// Retirement: only the exact record, never an owned version.
		let (loser_key, loser_debt) = debt
			.iter()
			.find(|(key, _)| *key == version_key(&loser))
			.cloned()
			.unwrap();
		let mut wrong = loser_debt.clone();
		wrong.gid = 3;
		assert!(!index.retire_debt(loser_key, wrong).await.unwrap());
		// The loser's identity owned again by a new parent: protected.
		begin(&index, 20, vec![loser]).await;
		assert!(
			!index
				.retire_debt(loser_key, loser_debt.clone())
				.await
				.unwrap()
		);
		assert!(
			index
				.version_facts(vec![loser_key.version_ref()])
				.await
				.unwrap()
				.get(0)
				.owned
		);
		// The displaced entry: no copy, no owner, base at another HLC.
		let (displaced_key, displaced_debt) = debt
			.iter()
			.find(|(key, _)| *key == displaced)
			.cloned()
			.unwrap();
		assert!(
			index
				.retire_debt(displaced_key, displaced_debt)
				.await
				.unwrap()
		);
		// A retired intent's version that was never appended: no copy, so it
		// retires without any rewrite.
		let (never_key, never_debt) = debt
			.iter()
			.find(|(key, _)| *key == version_key(&never_appended))
			.cloned()
			.unwrap();
		assert!(index.retire_debt(never_key, never_debt).await.unwrap());
		assert_eq!(
			index.debt_page(None, 100).await.unwrap().len(),
			1,
			"only the re-owned loser's debt stays"
		);
	}

	/// DC-301: the two new-base decisions compare different facts. A displaced entry whose
	/// key keeps its HLC but changes kind is debt; a retired intent's version is protected by
	/// an equal HLC whatever the new entry's kind, and only by an equal HLC.
	#[tokio::test]
	async fn a_kind_change_at_the_same_hlc_is_debt_and_only_an_equal_hlc_protects_an_intent() {
		let (_dir, index) = open("kind-vs-hlc").await;
		let flipped = entry(1, 1, 0);
		let kept = entry(2, 2, 0);
		activate(&index, 1, 0, 0, vec![flipped, kept]).await;
		let protected = owned(3, 4, 0x33);
		let superseded = owned(4, 5, 0x44);
		begin(&index, 5, vec![protected, superseded]).await;
		let new_base = vec![
			BaseEntry {
				tombstone: true,
				..flipped
			},
			kept,
			BaseEntry {
				tombstone: true,
				..as_entry(&protected)
			},
			entry(4, 6, 0),
		];
		activate(&index, 2, 1, 8, new_base).await;
		let listed: Vec<(VersionKey, DebtSource)> = index
			.debt_page(None, 100)
			.await
			.unwrap()
			.iter()
			.map(|(key, record)| (*key, record.source))
			.collect();
		let displaced = VersionKey {
			tenant: TENANT,
			table: flipped.table,
			key_identity: flipped.key_identity,
			hlc: flipped.hlc,
		};
		assert!(
			listed.contains(&(displaced, DebtSource::DisplacedBase { tombstone: false })),
			"a kind change at the same HLC is debt: {listed:?}"
		);
		assert!(
			listed.contains(&(
				version_key(&superseded),
				DebtSource::RetiredIntent { rsv: 5, ordinal: 0 }
			)),
			"another HLC does not protect an intent's version: {listed:?}"
		);
		assert_eq!(
			listed.len(),
			2,
			"an equal HLC and kind, and an equal HLC of either kind, owe nothing: {listed:?}"
		);
	}

	async fn activate_again(index: &PersistentLocalIndex, gid: u64) {
		let meta = index.base_meta().await.unwrap();
		index
			.activate_base(
				Activation {
					gid,
					target_digest: [gid as u8; 32],
					predecessor_gid: gid - 1,
					chunks: meta.active_chunks,
					t: 8,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
	}

	/// Wendelon ADR 0122 D3: stages `entries` with `aged` as gid 2 over gid 1.
	async fn stage_aged(
		index: &PersistentLocalIndex,
		entries: Vec<BaseEntry>,
		aged: Vec<BaseEntry>,
	) -> StagedCandidate {
		let staged = StagedCandidate {
			aged: Some(aged_evidence(&aged)),
			..candidate(2, 1, &entries)
		};
		index
			.stage_base(staged.clone(), entries, aged)
			.await
			.unwrap()
			.unwrap();
		staged
	}

	fn activation_of(staged: &StagedCandidate, t: u64) -> Activation {
		Activation {
			gid: staged.gid,
			target_digest: staged.target_digest,
			predecessor_gid: staged.predecessor_gid,
			chunks: staged.chunks.clone(),
			t,
		}
	}

	fn dc345_rows(gid: u64) -> (StagedCandidate, Vec<BaseEntry>, Vec<BaseEntry>) {
		let rows = vec![entry(1, 10, 0), entry(2, 12, 1)];
		let aged = vec![entry(3, 5, 1)];
		let staged = StagedCandidate {
			oldest_visible: Some(rows[0].hlc),
			aged: Some(aged_evidence(&aged)),
			..candidate(gid, 0, &rows)
		};
		(staged, rows, aged)
	}

	async fn dc345_publish(index: &PersistentLocalIndex, gid: u64) -> StagedCandidate {
		let (staged, rows, aged) = dc345_rows(gid);
		index
			.stage_base_with_stop(staged.clone(), rows, aged, Some(10), &PassStop::never())
			.await
			.unwrap()
			.unwrap();
		staged
	}

	fn dc345_scans(index: &PersistentLocalIndex) -> [usize; 4] {
		std::array::from_fn(|i| index.dc345_visits[i].load(std::sync::atomic::Ordering::SeqCst))
	}

	#[tokio::test]
	async fn dc345_publication_binds_every_field() {
		let (_dir, index) = open("dc345-fields").await;
		let staged = dc345_publish(&index, 1).await;
		let slot = index.lock_staged_slot().await;
		let proof = slot.take_proof().expect("DC345_PROOF_MISSING");
		let revision = proof.revision;
		assert!(proof.covers(&staged, revision, 10));
		assert!(!proof.covers(&staged, revision + 1, 10), "DC345_REVISION");
		assert!(!proof.covers(&staged, revision, 11), "DC345_CUT");
		for field in 0..8 {
			let mut wrong = staged.clone();
			match field {
				0 => wrong.gid += 1,
				1 => wrong.predecessor_gid += 1,
				2 => wrong.target_digest[0] ^= 1,
				3 => wrong.chunks[0].root[0] ^= 1,
				4 => wrong.oldest_visible = None,
				5 => wrong.aged = None,
				6 => wrong.aged.as_mut().unwrap().count += 1,
				_ => wrong.aged.as_mut().unwrap().digest[0] ^= 1,
			}
			assert!(!proof.covers(&wrong, revision, 10), "DC345_BINDING {field}");
		}
		let exhausted = PublishedStage {
			revision: u64::MAX,
			..proof
		};
		assert!(!exhausted.covers(&staged, u64::MAX, 10), "DC345_EXHAUSTED");
	}

	#[tokio::test]
	async fn dc345_certificate_mismatches_refuse_before_the_barrier() {
		for field in 0..6 {
			let (_dir, index) = open(&format!("dc345-cert-{field}")).await;
			let staged = dc345_publish(&index, 1).await;
			let mut request = activation_of(&staged, 10);
			let mut oldest = staged.oldest_visible;
			match field {
				0 => request.gid += 1,
				1 => request.predecessor_gid += 1,
				2 => request.target_digest[0] ^= 1,
				3 => request.chunks[0].root[0] ^= 1,
				4 => request.t += 1,
				_ => oldest = None,
			}
			let result = index
				.preverify_committed(&request, oldest, true)
				.await
				.unwrap();
			assert!(
				matches!(result, Err(ActivateRefusal::NoMatchingCandidate)),
				"DC345_CERTIFICATE {field}"
			);
			drop(result);
			assert_eq!(index.base_meta().await.unwrap().staged, Some(staged));
			assert_eq!(index.installed_cut().await.unwrap(), CutState::Genesis);
			assert!(!index.pending_base_work().await.unwrap());
			assert!(index.lock_staged_slot().await.take_proof().is_none());
		}
	}

	#[tokio::test]
	async fn dc345_a_proof_is_local_consumable_and_replaced_only_by_publication() {
		let (_dir, index) = open("dc345-consume").await;
		let (_other_dir, other) = open("dc345-other").await;
		let staged = dc345_publish(&index, 1).await;
		dc345_publish(&other, 1).await;
		let request = activation_of(&staged, 10);
		let verified = index
			.preverify_committed(&request, staged.oldest_visible, true)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(dc345_scans(&index), [2, 1, 0, 0], "DC345_HIT");
		assert!(
			other.raise_cut_barrier(&verified, &request).await.is_err(),
			"DC345_OTHER_OPEN"
		);
		drop(verified);
		// A no-op retry sees matching metadata and rows, but minted no proof.
		dc345_publish(&index, 1).await;
		drop(
			index
				.preverify_committed(&request, staged.oldest_visible, true)
				.await
				.unwrap()
				.unwrap(),
		);
		assert_eq!(dc345_scans(&index), [2, 1, 2, 1], "DC345_REPLAY");
		let (_, rows, aged) = dc345_rows(1);
		index
			.restage_base_with_stop(staged.clone(), rows, aged, Some(10), &PassStop::never())
			.await
			.unwrap()
			.unwrap();
		drop(
			index
				.preverify_committed(&request, staged.oldest_visible, true)
				.await
				.unwrap()
				.unwrap(),
		);
		assert_eq!(dc345_scans(&index), [4, 2, 2, 1], "DC345_RESTAGE");
		let next = dc345_publish(&other, 2).await;
		assert!(
			other
				.preverify_committed(&request, staged.oldest_visible, true)
				.await
				.unwrap()
				.is_err(),
			"DC345_SUPERSEDED"
		);
		assert_eq!(other.base_meta().await.unwrap().staged, Some(next));
	}

	#[tokio::test]
	async fn dc345_direct_unvalidated_and_faulted_reads_cannot_skip_verification() {
		use staged_scan_faults::{Scan, arm};
		for mode in 0..4 {
			let (_dir, index) = open(&format!("dc345-fallback-{mode}")).await;
			let staged = dc345_publish(&index, 1).await;
			let request = activation_of(&staged, 10);
			if mode >= 2 {
				arm(
					&index.db.test_handle(),
					if mode == 2 { Scan::Check } else { Scan::Copy },
					1,
				);
			}
			let result = if mode == 0 {
				index.preverify_activation(&request).await
			} else {
				index
					.preverify_committed(&request, staged.oldest_visible, mode != 1)
					.await
			};
			if mode < 2 {
				drop(result.unwrap().unwrap());
				assert_eq!(dc345_scans(&index), [2, 1, 2, 1], "DC345_FALLBACK {mode}");
			} else {
				assert!(
					result
						.is_err_and(|e| e.to_string().contains("injected staged-table read fault")),
					"DC345_FAULT {mode}"
				);
				assert_eq!(index.base_meta().await.unwrap().staged, Some(staged));
			}
		}
	}

	#[tokio::test]
	async fn dc345_reopen_never_reconstructs_a_publication_from_metadata() {
		let (dir, index) = open("dc345-no-inheritance").await;
		let staged = dc345_publish(&index, 1).await;
		drop(index);
		let reopened = PersistentLocalIndex::open(dir.join("index.redb"))
			.await
			.unwrap();
		// Even a caller claiming validation cannot manufacture a same-open proof.
		drop(
			reopened
				.preverify_committed(&activation_of(&staged, 10), staged.oldest_visible, true)
				.await
				.unwrap()
				.unwrap(),
		);
		assert_eq!(dc345_scans(&reopened), [0, 0, 2, 1], "DC345_REOPEN_SCAN");
	}

	#[tokio::test]
	async fn dc345_exhausted_revision_never_carries_a_proof() {
		let (_dir, index) = open("dc345-exhausted").await;
		let slot = index.staged_mutation_guard_for_test().await;
		index
			.db
			.run(move |db| {
				let _slot = slot;
				let tx = db.begin_write().map_err(redb_to_io)?;
				tx.open_table(STAGE_PROGRESS_TABLE)
					.map_err(redb_to_io)?
					.insert("stage_revision", u64::MAX - 1)
					.map_err(redb_to_io)?;
				tx.commit().map_err(redb_to_io)
			})
			.await
			.unwrap();
		let staged = dc345_publish(&index, 1).await;
		assert!(
			!index.published_slot_free_for_test().await,
			"DC345_EXHAUSTED_PUBLISH"
		);
		drop(
			index
				.preverify_committed(&activation_of(&staged, 10), staged.oldest_visible, true)
				.await
				.unwrap()
				.unwrap(),
		);
		assert_eq!(dc345_scans(&index), [2, 1, 2, 1], "DC345_EXHAUSTED_SCAN");
	}

	#[tokio::test]
	async fn dc345_publication_failure_and_cancelled_waiter() {
		let (_dir, index) = open("dc345-cancel").await;
		dc345_publish(&index, 1).await;
		let (staged, rows, aged) = dc345_rows(2);
		index
			.fail_stage_publication
			.store(true, std::sync::atomic::Ordering::SeqCst);
		let err = index
			.stage_base_with_stop(staged, rows, aged, Some(10), &PassStop::never())
			.await
			.unwrap_err();
		assert_eq!(err.to_string(), "injected stage publication failure");
		assert!(index.base_meta().await.unwrap().staged.is_none());
		assert!(
			index.lock_staged_slot().await.take_proof().is_none(),
			"DC345_FAILED_PUBLISH"
		);
		let index = std::sync::Arc::new(index);
		let (hold, arrived, release) = dc340_hold();
		*index.stage_commit_pause.lock().unwrap() = Some(hold);
		let worker = index.clone();
		let waiter = tokio::spawn(async move { dc345_publish(&worker, 2).await });
		dc340_arrived(arrived).await;
		waiter.abort();
		assert!(waiter.await.unwrap_err().is_cancelled());
		assert!(
			index.staged_slot_guard.try_lock().is_err(),
			"DC345_JOB_RELEASED_SLOT"
		);
		release.send(()).unwrap();
		let (staged, _, _) = dc345_rows(2);
		let verified = index
			.preverify_committed(&activation_of(&staged, 10), staged.oldest_visible, true)
			.await
			.unwrap()
			.unwrap();
		drop(verified);
		assert_eq!(dc345_scans(&index), [6, 3, 0, 0], "DC345_CANCELLED_PUBLISH");
	}

	fn as_entry(version: &OwnedVersion) -> BaseEntry {
		BaseEntry {
			tenant: TENANT,
			table: version.table,
			key_identity: version.key_identity,
			hlc: version.hlc,
			row_digest: version.row_digest,
			tombstone: false,
			position: 0,
		}
	}

	/// Wendelon ADR 0122 D3: activation labels debt aged exactly from its verified
	/// evidence, by full key, digest and kind. An inherited aged entry (displaced) and an
	/// aged intent winner are aged; an unrelated losing version of the same table and a
	/// refused version at an evidence key with another digest are not credited (their
	/// `RetiredIntent` source is kept); a kept entry owes nothing.
	#[tokio::test]
	async fn activation_labels_aged_debt_exactly_from_its_verified_evidence() {
		let (_dir, index) = open("aged-labels").await;
		let inherited = entry(3, 1, 0);
		let kept = entry(6, 9, 0);
		activate(&index, 1, 0, 0, vec![inherited, kept]).await;
		let winner = owned(1, 2, 0x11);
		let loser = owned(2, 2, 0x22);
		begin(&index, 5, vec![winner, loser]).await;
		let refused = owned(9, 4, 0x77);
		begin(&index, 7, vec![refused]).await;
		let other_content = BaseEntry {
			row_digest: [0x99; 32],
			..as_entry(&refused)
		};
		let aged = vec![inherited, as_entry(&winner), other_content];
		let staged = stage_aged(&index, vec![kept], aged.clone()).await;
		assert_eq!(index.aged_staged_for_test().await.unwrap().len(), 3);
		index
			.activate_base(
				activation_of(&staged, 8),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		let debt = index.debt_page(None, 100).await.unwrap();
		let label = |key: VersionKey| {
			debt.iter()
				.find(|(listed, _)| *listed == key)
				.map(|(_, record)| (record.source, record.aged))
		};
		let inherited_key = VersionKey {
			tenant: TENANT,
			table: inherited.table,
			key_identity: inherited.key_identity,
			hlc: inherited.hlc,
		};
		assert_eq!(
			label(inherited_key),
			Some((DebtSource::DisplacedBase { tombstone: false }, true))
		);
		assert_eq!(
			label(version_key(&winner)),
			Some((DebtSource::RetiredIntent { rsv: 5, ordinal: 0 }, true))
		);
		assert_eq!(
			label(version_key(&loser)),
			Some((DebtSource::RetiredIntent { rsv: 5, ordinal: 0 }, false)),
			"an unrelated loser is not aged"
		);
		assert_eq!(
			label(version_key(&refused)),
			Some((DebtSource::RetiredIntent { rsv: 7, ordinal: 0 }, false)),
			"another digest at an evidence key is not credited"
		);
		assert_eq!(
			debt.iter().filter(|(_, record)| record.aged).count(),
			2,
			"exactly the aged versions"
		);
		assert!(
			index.aged_staged_for_test().await.unwrap().is_empty(),
			"the evidence goes with the staging"
		);
	}

	/// Wendelon ADR 0122 D3, the committed path: a staged aged row changed under unchanged
	/// metadata refuses the activation before anything is labelled or cleared; the old base,
	/// the debt and the staging (rows and evidence) stay.
	#[tokio::test]
	async fn changed_aged_evidence_refuses_the_activation_and_changes_nothing() {
		let (_dir, index) = open("aged-committed").await;
		let inherited = entry(3, 1, 0);
		let kept = entry(6, 9, 0);
		activate(&index, 1, 0, 0, vec![inherited, kept]).await;
		let staged = stage_aged(&index, vec![kept], vec![inherited]).await;
		index.tamper_aged_staged_for_test().await.unwrap();
		let (meta, base, debt, aged) = (
			index.base_meta().await.unwrap(),
			index.base_entries(false).await.unwrap(),
			index.debt_page(None, 100).await.unwrap(),
			index.aged_staged_for_test().await.unwrap(),
		);
		assert_eq!(
			index
				.activate_base(
					activation_of(&staged, 8),
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test(
					)
					.await,
				)
				.await
				.unwrap(),
			Err(ActivateRefusal::AgedEvidenceMismatch)
		);
		assert_eq!(index.base_meta().await.unwrap(), meta, "the staging stays");
		assert_eq!(
			index.base_entries(false).await.unwrap(),
			base,
			"the old base stays"
		);
		assert_eq!(
			index.debt_page(None, 100).await.unwrap(),
			debt,
			"no debt written"
		);
		assert_eq!(
			index.aged_staged_for_test().await.unwrap(),
			aged,
			"the evidence stays"
		);
		assert_eq!(
			chunk_sums(&index.base_entries(true).await.unwrap()),
			staged.chunks,
			"the staged rows still match their certificate chunks"
		);
		assert!(
			!index.staged_rows_match().await.unwrap(),
			"tampered aged evidence still differs from the staged certificate"
		);
	}

	/// Wendelon ADR 0122 D3: staging a newer gid replaces a superseded one's aged evidence
	/// atomically, an empty set included; a restage must reproduce the staged evidence.
	#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
	async fn staging_replaces_aged_evidence_and_a_restage_must_reproduce_it() {
		let adr0170_workers =
			crate::storage::sweeper::cpu_worker_observations::Capture::new(&["helper-16"]);
		tokio::spawn(async move {
			let (_dir, index) = open("aged-restage").await;
			let inherited = entry(3, 1, 0);
			let kept = entry(6, 9, 0);
			activate(&index, 1, 0, 0, vec![inherited, kept]).await;
			let staged = stage_aged(&index, vec![kept], vec![inherited]).await;
			// A rebuild whose omission differs is refused, and changes nothing.
			assert_eq!(
				index
					.restage_base(staged.clone(), vec![kept], Vec::new())
					.await
					.unwrap(),
				Err(StageRefusal::Conflicting)
			);
			assert_eq!(index.aged_staged_for_test().await.unwrap(), vec![inherited]);
			// The same rebuild restores it.
			index
				.restage_base(staged.clone(), vec![kept], vec![inherited])
				.await
				.unwrap()
				.unwrap();
			// A newer gid with no aged omission replaces the evidence: empty.
			let newer = StagedCandidate {
				aged: Some(aged_evidence(&[])),
				..candidate(3, 1, &[inherited, kept])
			};
			index
				.stage_base(newer, vec![inherited, kept], Vec::new())
				.await
				.unwrap()
				.unwrap();
			assert!(index.aged_staged_for_test().await.unwrap().is_empty());
			// Evidence that does not match its metadata is never staged.
			let lying = StagedCandidate {
				aged: Some(aged_evidence(&[])),
				..candidate(4, 1, &[kept])
			};
			assert_eq!(
				index
					.stage_base(lying, vec![kept], vec![inherited])
					.await
					.unwrap(),
				Err(StageRefusal::Conflicting)
			);
		})
		.await
		.expect("ADR0170 real path worker task");
		adr0170_workers.assert_handoffs();
	}

	#[test]
	fn chunk_sums_cover_every_chunk_and_depend_on_content() {
		let empty = chunk_sums(std::iter::empty());
		assert_eq!(empty.len(), GENERATION_CHUNKS);
		let one = chunk_sums(&[entry(1, 10, 4)]);
		assert_eq!(one[4].count, 1);
		assert_ne!(one[4].root, empty[4].root);
		assert_eq!(one[5], empty[5], "other chunks are the empty chunk");
		let mut other = entry(1, 10, 4);
		other.tombstone = true;
		assert_ne!(
			chunk_sums(&[other])[4].root,
			one[4].root,
			"the tombstone flag is bound"
		);
	}

	#[tokio::test]
	async fn staging_is_fenced_by_predecessor_and_by_later_targets() {
		let (_dir, index) = open("fence").await;
		let entries = vec![entry(1, 10, 0), entry(2, 11, 1)];
		// Built on a predecessor that is not active: refused.
		assert_eq!(
			index
				.stage_base(candidate(2, 1, &entries), entries.clone(), Vec::new())
				.await
				.unwrap(),
			Err(StageRefusal::PredecessorMoved)
		);
		// Target 3 staged first; a late worker for abandoned target 2 is refused.
		index
			.stage_base(candidate(3, 0, &entries), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			index
				.stage_base(candidate(2, 0, &entries), entries.clone(), Vec::new())
				.await
				.unwrap(),
			Err(StageRefusal::Superseded)
		);
		// The same candidate again is idempotent; a different one conflicts.
		index
			.stage_base(candidate(3, 0, &entries), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let fewer = vec![entry(1, 10, 0)];
		assert_eq!(
			index
				.stage_base(candidate(3, 0, &fewer), fewer, Vec::new())
				.await
				.unwrap(),
			Err(StageRefusal::Conflicting)
		);
		assert_eq!(index.base_meta().await.unwrap().staged.unwrap().gid, 3);
		assert_eq!(index.base_entries(true).await.unwrap().len(), 2);
	}

	#[tokio::test]
	async fn activation_swaps_in_the_matching_candidate_and_retires_erased_intents() {
		let (_dir, index) = open("activate").await;
		// An intent at rsv 5 (erased by T = 8) and one at rsv 9 (retained).
		for (rsv, key) in [(5u64, 1u8), (9, 2)] {
			let version = OwnedVersion {
				table: TableObjectId::new([3; 16]),
				key_identity: [key; 32],
				hlc: HybridTimestamp {
					physical_ms: rsv,
					logical: 0,
					node_id: 1,
				},
				row_digest: [key; 32],
			};
			let intent = ParentIntent {
				tenant: TENANT,
				rsv,
				ordinal: 0,
				claim_digest: [rsv as u8; 32],
				range_start: 0,
				range_end: u64::MAX,
				content: [9; 32],
				manifest: vec![version],
				state: ParentIntentState::Intent,
			};
			index.begin_parent_intent(intent).await.unwrap().unwrap();
		}
		let entries = vec![entry(1, 5, 0)];
		let staged = candidate(1, 0, &entries);
		index
			.stage_base(staged.clone(), entries.clone(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let activation = |chunks: Vec<ChunkSum>| Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks,
			t: 8,
		};
		// A certificate the candidate does not match: refused, nothing changes.
		assert_eq!(
			index
				.activate_base(
					activation(chunk_sums(std::iter::empty())),
					crate::network::data_server::child_writes::ProducerFence::uncontended_for_test(
					)
					.await
				)
				.await
				.unwrap(),
			Err(ActivateRefusal::NoMatchingCandidate)
		);
		assert!(index.parent_intent(5, 0).await.unwrap().is_some());
		// The matching certificate: active is the candidate; rsv 5 retires.
		index
			.activate_base(
				activation(staged.chunks.clone()),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		let meta = index.base_meta().await.unwrap();
		assert_eq!(meta.active_gid, 1);
		assert!(meta.staged.is_none());
		assert_eq!(index.base_entries(false).await.unwrap(), entries);
		assert!(index.base_entries(true).await.unwrap().is_empty());
		assert!(index.parent_intent(5, 0).await.unwrap().is_none());
		assert!(index.parent_intent(9, 0).await.unwrap().is_some());
		// Idempotent once active.
		index
			.activate_base(
				activation(staged.chunks.clone()),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
	}

	// ---- DC-269: the installed cut ----

	fn cut_version(key: u8) -> OwnedVersion {
		OwnedVersion {
			table: TableObjectId::new([3; 16]),
			key_identity: [key; 32],
			hlc: HybridTimestamp {
				physical_ms: 100 + u64::from(key),
				logical: 0,
				node_id: 1,
			},
			row_digest: [key; 32],
		}
	}

	async fn try_begin(
		index: &PersistentLocalIndex,
		rsv: u64,
		key: u8,
	) -> Result<ParentIntentState, crate::storage::index::parent_intents::IntentRefusal> {
		index
			.begin_parent_intent(ParentIntent {
				tenant: TENANT,
				rsv,
				ordinal: 0,
				claim_digest: [rsv as u8; 32],
				range_start: 0,
				range_end: u64::MAX,
				content: [9; 32],
				manifest: vec![cut_version(key)],
				state: ParentIntentState::Intent,
			})
			.await
			.unwrap()
	}

	/// Refused at and below the cut, with nothing recorded; admitted above it.
	async fn assert_cut(index: &PersistentLocalIndex, t: u64, key: u8, admit: u64) {
		assert!(admit > t);
		use crate::storage::index::parent_intents::IntentRefusal::ErasedByInstalledCut;
		for rsv in [t - 1, t] {
			assert_eq!(
				try_begin(index, rsv, key).await,
				Err(ErasedByInstalledCut),
				"rsv {rsv}"
			);
			assert!(index.parent_intent(rsv, 0).await.unwrap().is_none());
		}
		assert_eq!(
			index.version_owner(TENANT, cut_version(key)).await.unwrap(),
			None
		);
		assert_eq!(
			try_begin(index, admit, key).await,
			Ok(ParentIntentState::Intent)
		);
		assert_eq!(
			index.version_owner(TENANT, cut_version(key)).await.unwrap(),
			Some((admit, 0))
		);
	}

	/// DC-269: an activated generation installs its certificate's cut with the
	/// base; an intent at or below it is refused, above it admitted; the cut
	/// survives a real reopen; re-activating the same generation with another cut
	/// fails closed.
	#[tokio::test]
	async fn an_activated_cut_refuses_erased_intents_across_a_reopen() {
		let (dir, index) = open("installed-cut").await;
		// Genesis has no cut: any reservation may begin.
		assert_eq!(try_begin(&index, 3, 1).await, Ok(ParentIntentState::Intent));
		activate(&index, 1, 0, 10, Vec::new()).await;
		assert!(
			index.parent_intent(3, 0).await.unwrap().is_none(),
			"retired"
		);
		assert_cut(&index, 10, 2, 11).await;
		let error = index
			.activate_base(
				Activation {
					gid: 1,
					target_digest: [1; 32],
					predecessor_gid: 0,
					chunks: chunk_sums(std::iter::empty()),
					t: 9,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.err()
			.expect("another cut for the installed generation fails closed");
		assert_eq!(error.kind(), ErrorKind::InvalidData);
		drop(index);
		let index = PersistentLocalIndex::open(dir.join("index.redb"))
			.await
			.unwrap();
		assert_cut(&index, 10, 3, 12).await;
		// The next generation raises the cut.
		activate(&index, 2, 1, 20, Vec::new()).await;
		assert_cut(&index, 20, 4, 21).await;
	}

	/// DC-269: a recovered base is published with the trusted certificate's cut,
	/// atomically; the repeat with the same cut is done, with another fails
	/// closed; the cut survives a real reopen.
	#[tokio::test]
	async fn a_recovered_base_publishes_its_cut_across_a_reopen() {
		let (dir, index) = open("recovered-cut").await;
		let certificate = candidate(4, 3, &[]);
		assert_eq!(
			index
				.stage_recovered_page(certificate.clone(), Vec::new())
				.await
				.unwrap(),
			Ok(())
		);
		assert_eq!(
			index
				.publish_recovered(certificate.clone(), 7)
				.await
				.unwrap(),
			Ok(())
		);
		assert_eq!(index.base_meta().await.unwrap().active_gid, 4);
		assert_cut(&index, 7, 1, 8).await;
		assert_eq!(
			index
				.publish_recovered(certificate.clone(), 7)
				.await
				.unwrap(),
			Ok(())
		);
		let error = index.publish_recovered(certificate, 6).await.err().unwrap();
		assert_eq!(error.kind(), ErrorKind::InvalidData);
		drop(index);
		let index = PersistentLocalIndex::open(dir.join("index.redb"))
			.await
			.unwrap();
		assert_cut(&index, 7, 2, 9).await;
	}

	/// Wendelon ADR 0156 Amendment 3: a staged position is corrected durably, whether the
	/// store stops before or after the correction, and the published base holds it exactly.
	/// Every refusal changes nothing, also when another correction of the same call is good:
	/// another certificate, an entry not staged as given, a key never staged, and a position
	/// in another chunk.
	#[tokio::test]
	async fn a_staged_position_is_corrected_durably_and_only_within_its_chunk() {
		let (dir, mut index) = open("corrected-position").await;
		let right = vec![
			entry(1, 5, 0),
			BaseEntry {
				position: (7 << 56) | 0x1234,
				..entry(2, 6, 7)
			},
		];
		let wrong = BaseEntry {
			position: right[1].position ^ 1,
			..right[1]
		};
		let certificate = candidate(4, 3, &right);
		index
			.stage_recovered_page(certificate.clone(), vec![right[0], wrong])
			.await
			.unwrap()
			.unwrap();
		let good = (wrong, right[1].position);
		let expect_staged = async |index: &PersistentLocalIndex, entry: BaseEntry| {
			assert_eq!(
				index.recovered_page(None, 8).await.unwrap(),
				[right[0], entry]
			);
			assert!(
				index
					.recovered_staging_matches(certificate.clone())
					.await
					.unwrap(),
				"the certificate does not bind the rest of a position"
			);
		};
		let not_as_staged = BaseEntry {
			row_digest: [0xEE; 32],
			..right[0]
		};
		for (what, named, corrections, refusal) in [
			(
				"another certificate",
				candidate(5, 4, &right),
				vec![good],
				InstallRefusal::OtherCertificate,
			),
			(
				"an entry not staged as given",
				certificate.clone(),
				vec![good, (not_as_staged, 1)],
				InstallRefusal::ConflictingEntry,
			),
			(
				"a key never staged",
				certificate.clone(),
				vec![good, (entry(9, 5, 0), 1)],
				InstallRefusal::ConflictingEntry,
			),
			(
				"another chunk",
				certificate.clone(),
				vec![good, (right[0], 1 << 56)],
				InstallRefusal::PositionOutsideChunk,
			),
		] {
			assert_eq!(
				index
					.correct_recovered_positions(named, corrections)
					.await
					.unwrap(),
				Err(refusal),
				"{what}"
			);
			expect_staged(&index, wrong).await;
		}
		let reopen = async |index: PersistentLocalIndex| {
			drop(index);
			PersistentLocalIndex::open(dir.join("index.redb"))
				.await
				.unwrap()
		};
		index = reopen(index).await;
		expect_staged(&index, wrong).await;
		index
			.correct_recovered_positions(certificate.clone(), vec![good])
			.await
			.unwrap()
			.unwrap();
		index = reopen(index).await;
		expect_staged(&index, right[1]).await;
		assert_eq!(
			index
				.correct_recovered_positions(certificate.clone(), vec![good])
				.await
				.unwrap(),
			Err(InstallRefusal::ConflictingEntry),
			"the staged entry is no longer the wrong one"
		);
		index
			.publish_recovered(certificate.clone(), 7)
			.await
			.unwrap()
			.unwrap();
		index = reopen(index).await;
		assert_eq!(index.base_entries(false).await.unwrap(), right);
		assert_eq!(
			index
				.correct_recovered_positions(certificate, vec![(right[1], right[1].position)])
				.await
				.unwrap(),
			Err(InstallRefusal::NotPristine)
		);
	}

	/// DC-269: the compatibility boundary. A base installed by an earlier build
	/// has no cut: the store opens (its clean record and data are untouched), no
	/// intent is admitted until the trusted certificate of the installed
	/// generation and chunks confirms the cut, which is then written; other
	/// chunks or another generation write nothing; a cut other than the
	/// certificate's fails closed. A stale cut (an earlier generation's, left by an
	/// earlier build's activation) is unconfirmed the same way.
	#[tokio::test]
	async fn an_unconfirmed_installed_cut_admits_nothing_until_its_certificate_confirms_it() {
		use crate::storage::index::parent_intents::IntentRefusal::{
			ErasedByInstalledCut, InstalledCutUnconfirmed,
		};
		let (dir, mut index) = open("cut-upgrade").await;
		activate(&index, 1, 0, 5, Vec::new()).await;
		activate(&index, 2, 1, 9, Vec::new()).await;
		let chunks = index.base_meta().await.unwrap().active_chunks;
		for (earlier, left) in [
			("missing", None),
			("stale", Some(InstalledCut { gid: 1, t: 5 })),
		] {
			index.set_installed_cut_for_test(left).await.unwrap();
			drop(index);
			// The earlier build's store opens.
			let reopened = PersistentLocalIndex::open(dir.join("index.redb"))
				.await
				.unwrap();
			assert_eq!(
				reopened.installed_cut().await.unwrap(),
				CutState::Unconfirmed,
				"{earlier}"
			);
			for rsv in [3, 9, 50] {
				assert_eq!(
					try_begin(&reopened, rsv, 7).await,
					Err(InstalledCutUnconfirmed),
					"{earlier}: rsv {rsv}"
				);
				assert!(reopened.parent_intent(rsv, 0).await.unwrap().is_none());
			}
			assert_eq!(
				reopened
					.version_owner(TENANT, cut_version(7))
					.await
					.unwrap(),
				None
			);
			// Another generation or other chunks write nothing.
			assert_eq!(
				reopened
					.confirm_installed_cut(1, chunks.clone(), 5)
					.await
					.unwrap(),
				CutConfirmation::NotInstalled
			);
			assert_eq!(
				reopened
					.confirm_installed_cut(2, chunk_sums(&[entry(1, 1, 0)]), 9)
					.await
					.unwrap(),
				CutConfirmation::OtherBase
			);
			assert_eq!(
				reopened.installed_cut().await.unwrap(),
				CutState::Unconfirmed
			);
			// The trusted certificate of the installed generation writes it.
			assert_eq!(
				reopened
					.confirm_installed_cut(2, chunks.clone(), 9)
					.await
					.unwrap(),
				CutConfirmation::Upgraded,
				"{earlier}"
			);
			assert_eq!(
				reopened.installed_cut().await.unwrap(),
				CutState::Current(InstalledCut { gid: 2, t: 9 })
			);
			assert_eq!(try_begin(&reopened, 9, 7).await, Err(ErasedByInstalledCut));
			assert_eq!(
				reopened
					.confirm_installed_cut(2, chunks.clone(), 9)
					.await
					.unwrap(),
				CutConfirmation::Confirmed
			);
			// The same generation and chunks with another t fail closed.
			let error = reopened
				.confirm_installed_cut(2, chunks.clone(), 8)
				.await
				.err()
				.unwrap();
			assert_eq!(error.kind(), ErrorKind::InvalidData, "{earlier}");
			index = reopened;
		}
		// A cut for a later generation than the installed one is damage: every
		// read of the base and every begin fail closed.
		index
			.set_installed_cut_for_test(Some(InstalledCut { gid: 3, t: 12 }))
			.await
			.unwrap();
		assert_eq!(
			index.base_meta().await.err().unwrap().kind(),
			ErrorKind::InvalidData
		);
		assert_eq!(
			index
				.begin_parent_intent(ParentIntent {
					tenant: TENANT,
					rsv: 40,
					ordinal: 0,
					claim_digest: [40; 32],
					range_start: 0,
					range_end: u64::MAX,
					content: [9; 32],
					manifest: vec![cut_version(8)],
					state: ParentIntentState::Intent,
				})
				.await
				.err()
				.unwrap()
				.kind(),
			ErrorKind::InvalidData
		);
		// Genesis has no cut and admits.
		let (_genesis_dir, genesis) = open("cut-genesis").await;
		assert_eq!(genesis.installed_cut().await.unwrap(), CutState::Genesis);
		assert_eq!(
			try_begin(&genesis, 1, 1).await,
			Ok(ParentIntentState::Intent)
		);
	}

	/// DC-269 r2: the same generation with other chunks is not the certificate's
	/// base: the repeat activation fails closed, confirmation reports it, and
	/// neither changes a row or backfills the cut.
	#[tokio::test]
	async fn the_same_generation_with_other_chunks_fails_closed_and_writes_nothing() {
		let (_dir, index) = open("cut-other-chunks").await;
		let entries = vec![entry(1, 5, 0)];
		activate(&index, 1, 0, 6, entries.clone()).await;
		index.set_installed_cut_for_test(None).await.unwrap();
		let before = index.base_entries(false).await.unwrap();
		let other = chunk_sums(&[entry(2, 5, 0)]);
		let error = index
			.activate_base(
				Activation {
					gid: 1,
					target_digest: [1; 32],
					predecessor_gid: 0,
					chunks: other.clone(),
					t: 6,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.err()
			.expect("other chunks fail closed");
		assert_eq!(error.kind(), ErrorKind::InvalidData);
		assert_eq!(
			index.confirm_installed_cut(1, other, 6).await.unwrap(),
			CutConfirmation::OtherBase
		);
		assert_eq!(
			index.base_entries(false).await.unwrap(),
			before,
			"rows unchanged"
		);
		assert_eq!(
			index.base_meta().await.unwrap().active_chunks,
			chunk_sums(&entries)
		);
		assert_eq!(
			index.installed_cut().await.unwrap(),
			CutState::Unconfirmed,
			"no backfill"
		);
		// The repeat with the certificate's own chunks writes its cut.
		index
			.activate_base(
				Activation {
					gid: 1,
					target_digest: [1; 32],
					predecessor_gid: 0,
					chunks: chunk_sums(&entries),
					t: 6,
				},
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(
			index.installed_cut().await.unwrap(),
			CutState::Current(InstalledCut { gid: 1, t: 6 })
		);
	}

	/// DC-272/DC-340: the closed fence waits for an existing intent producer,
	/// while the barrier refuses a new intent below the cut and permits one above.
	#[tokio::test]
	async fn a_closed_fence_waits_for_recorded_intent_only() {
		use crate::network::data_server::child_writes::ParentLocks;
		let (_dir, index) = open("producer-fence").await;
		let index = std::sync::Arc::new(index);
		let locks = std::sync::Arc::new(ParentLocks::new());
		let stripes = locks.stripe_count();
		assert_ne!(3 % stripes, 4 % stripes, "premise: distinct stripes");
		begin(&index, 3, vec![cut_version(30)]).await;
		let staged = candidate(1, 0, &[]);
		index
			.stage_base(staged.clone(), Vec::new(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let activation = Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks: staged.chunks.clone(),
			t: 10,
		};
		let wanted = index
			.validated_intent_stripes_through(10, stripes)
			.await
			.unwrap();
		assert_eq!(wanted.iter().filter(|stripe| **stripe).count(), 1);
		let producer = locks.lock_for_test(3).await;
		let waits_before = locks.fence_waits.load(std::sync::atomic::Ordering::SeqCst);
		let activation_task = {
			let index = index.clone();
			let locks = locks.clone();
			tokio::spawn(async move {
				let verified = index.preverify_activation(&activation).await?.unwrap();
				let barrier = index.raise_cut_barrier(&verified, &activation).await?;
				let closed = index.closed_intent_stripes(&barrier, stripes).await?;
				let fence = locks.fence_closed(closed).await;
				index
					.activate_verified(activation, barrier, fence, verified)
					.await
			})
		};
		tokio::time::timeout(std::time::Duration::from_secs(10), async {
			while locks.fence_waits.load(std::sync::atomic::Ordering::SeqCst) == waits_before {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("DC340_CLOSED_FENCE_WAIT: activation reaches the recorded producer stripe");
		assert!(
			!activation_task.is_finished(),
			"DC340_CLOSED_FENCE_WAIT: the closed mask waits for the recorded intent"
		);
		let meta = index.base_meta().await.unwrap();
		assert_eq!(
			(meta.active_gid, meta.staged.as_ref()),
			(0, Some(&staged)),
			"activation waits without changing the base"
		);
		assert!(index.parent_intent(3, 0).await.unwrap().is_some());
		assert_eq!(index.installed_cut().await.unwrap(), CutState::Genesis);
		for unrelated in [1, 4] {
			let guard = tokio::time::timeout(
				std::time::Duration::from_millis(250),
				locks.lock_for_test(unrelated),
			)
			.await
			.expect("DC340_UNRELATED_STRIPE_PROGRESS: the closed fence leaves other stripes free");
			drop(guard);
		}
		let unrelated = tokio::time::timeout(
			std::time::Duration::from_millis(250),
			locks.lock_for_test(258),
		)
		.await
		.expect("DC340_UNRELATED_STRIPE_PROGRESS: an above-cut producer can take stripe 2");
		begin(&index, 258, vec![cut_version(42)]).await;
		drop(unrelated);
		let refused = index
			.begin_parent_intent(ParentIntent {
				tenant: TENANT,
				rsv: 4,
				ordinal: 0,
				claim_digest: [4; 32],
				range_start: 0,
				range_end: u64::MAX,
				content: [9; 32],
				manifest: vec![cut_version(40)],
				state: ParentIntentState::Intent,
			})
			.await
			.unwrap();
		assert_eq!(
			refused,
			Err(crate::storage::index::parent_intents::IntentRefusal::ErasedByInstalledCut),
			"DC340_BARRIER_ADMISSION: a new below-cut intent is refused before the flip"
		);
		begin(&index, 11, vec![cut_version(110)]).await;
		assert!(index.parent_intent(11, 0).await.unwrap().is_some());
		drop(producer);
		tokio::time::timeout(std::time::Duration::from_secs(10), activation_task)
			.await
			.expect("the closed fence finishes after producer release")
			.unwrap()
			.unwrap()
			.unwrap();
		assert_eq!(index.base_meta().await.unwrap().active_gid, 1);
		for (rsv, key) in [(3, 30)] {
			assert!(
				index.parent_intent(rsv, 0).await.unwrap().is_none(),
				"intent {rsv} retired"
			);
			assert_eq!(
				index.version_owner(TENANT, cut_version(key)).await.unwrap(),
				None
			);
		}
		assert!(index.parent_intent(4, 0).await.unwrap().is_none());
		assert!(index.parent_intent(11, 0).await.unwrap().is_some());
		assert!(index.parent_intent(258, 0).await.unwrap().is_some());
		assert_eq!(
			index.installed_cut().await.unwrap(),
			CutState::Current(InstalledCut { gid: 1, t: 10 })
		);
	}

	#[tokio::test]
	async fn a_cut_barrier_clears_after_refusal_error_and_cancelled_fence_wait() {
		use crate::network::data_server::child_writes::{ParentLocks, ProducerFence};
		let (_dir, index) = open("cut-barrier-error").await;
		let staged = candidate(1, 0, &[]);
		index
			.stage_base(staged.clone(), Vec::new(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let activation = Activation {
			gid: 1,
			target_digest: staged.target_digest,
			predecessor_gid: 0,
			chunks: staged.chunks.clone(),
			t: 10,
		};
		let verified = index
			.preverify_activation(&activation)
			.await
			.unwrap()
			.unwrap();
		let barrier = index
			.raise_cut_barrier(&verified, &activation)
			.await
			.unwrap();
		let mut wrong = activation.clone();
		wrong.target_digest = [2; 32];
		assert_eq!(
			index
				.activate_verified(
					wrong,
					barrier,
					ProducerFence::uncontended_for_test().await,
					verified
				)
				.await
				.unwrap(),
			Err(ActivateRefusal::NoMatchingCandidate),
			"premise: the changed target refuses in the flip transaction"
		);
		assert_eq!(
			*index.activation_cut_barrier.lock().unwrap(),
			None,
			"DC340_BARRIER_DROP: refusal releases the cut barrier"
		);
		let verified = index
			.preverify_activation(&activation)
			.await
			.unwrap()
			.unwrap();
		let barrier = index
			.raise_cut_barrier(&verified, &activation)
			.await
			.unwrap();
		let mut wrong = activation.clone();
		wrong.gid = 2;
		assert!(
			index
				.activate_verified(
					wrong,
					barrier,
					ProducerFence::uncontended_for_test().await,
					verified
				)
				.await
				.is_err(),
			"premise: a mismatched cut errors before the flip"
		);
		assert_eq!(*index.activation_cut_barrier.lock().unwrap(), None);
		begin(&index, 4, vec![cut_version(40)]).await;
		assert_eq!(index.base_meta().await.unwrap().active_gid, 0);

		let (_dir2, index2) = open("cut-barrier-cancel").await;
		let index2 = std::sync::Arc::new(index2);
		let locks = std::sync::Arc::new(ParentLocks::new());
		begin(&index2, 3, vec![cut_version(30)]).await;
		index2
			.stage_base(staged, Vec::new(), Vec::new())
			.await
			.unwrap()
			.unwrap();
		let producer = locks.lock_for_test(3).await;
		let task = {
			let index = index2.clone();
			let locks = locks.clone();
			tokio::spawn(async move {
				let verified = index
					.preverify_activation(&activation)
					.await
					.unwrap()
					.unwrap();
				let barrier = index
					.raise_cut_barrier(&verified, &activation)
					.await
					.unwrap();
				let closed = index
					.closed_intent_stripes(&barrier, locks.stripe_count())
					.await
					.unwrap();
				let _fence = locks.fence_closed(closed).await;
			})
		};
		tokio::time::timeout(std::time::Duration::from_secs(10), async {
			while locks.fence_waits.load(std::sync::atomic::Ordering::SeqCst) == 0 {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("the closed fence is waiting for the recorded producer");
		assert_eq!(
			*index2.activation_cut_barrier.lock().unwrap(),
			Some((1, 10))
		);
		task.abort();
		assert!(task.await.unwrap_err().is_cancelled());
		assert_eq!(
			*index2.activation_cut_barrier.lock().unwrap(),
			None,
			"DC340_BARRIER_DROP: cancellation releases the cut barrier"
		);
		begin(&index2, 4, vec![cut_version(41)]).await;
		drop(producer);
	}

	// DC-301: an activation empties its active, staged and aged tables by table (`emptied`).
	// The fixture: generation 1 installed with forty entries; three intents, two the activation
	// retires and one past its cut; generation 2 staged with twenty-two rows and eight aged rows.

	/// What the activation may change or must leave: the active rows, the staged rows, the
	/// aged rows, the debt and the base's metadata.
	type BaseState = (
		Vec<BaseEntry>,
		Vec<BaseEntry>,
		Vec<BaseEntry>,
		Vec<(VersionKey, DebtRecord)>,
		BaseMeta,
	);

	async fn base_state(index: &PersistentLocalIndex) -> BaseState {
		(
			index.base_entries(false).await.unwrap(),
			index.base_entries(true).await.unwrap(),
			index.aged_staged_for_test().await.unwrap(),
			index.debt_page(None, 10_000).await.unwrap(),
			index.base_meta().await.unwrap(),
		)
	}

	async fn a_populated_base_with_generation_two_staged(
		tag: &str,
	) -> (
		crate::test_support::TestDir,
		PersistentLocalIndex,
		StagedCandidate,
	) {
		let (dir, index) = open(tag).await;
		let base: Vec<BaseEntry> = (1u8..=40).map(|key| entry(key, 1, key % 4)).collect();
		activate(&index, 1, 0, 0, base.clone()).await;
		// A manifest lists its versions in ascending key order.
		let winner = owned(41, 2, 0x11);
		begin(&index, 5, vec![winner, owned(43, 2, 0x22)]).await;
		begin(&index, 7, vec![owned(45, 4, 0x77)]).await;
		// Past the activation's cut (8): not retired by it.
		begin(&index, 9, vec![owned(46, 5, 0x55)]).await;
		// The new base keeps the even keys, replaces key 3 and adds the first intent's winner.
		let mut next: Vec<BaseEntry> = base
			.iter()
			.copied()
			.filter(|entry| entry.key_identity[0] % 2 == 0)
			.collect();
		next.push(entry(3, 6, 1));
		next.push(as_entry(&winner));
		let aged: Vec<BaseEntry> = base
			.iter()
			.copied()
			.filter(|entry| entry.key_identity[0] % 5 == 0)
			.collect();
		let staged = stage_aged(&index, next, aged).await;
		(dir, index, staged)
	}

	async fn activate_staged(
		index: &PersistentLocalIndex,
		staged: &StagedCandidate,
	) -> std::io::Result<Result<(), ActivateRefusal>> {
		index
			.activate_base(
				activation_of(staged, 8),
				crate::network::data_server::child_writes::ProducerFence::uncontended_for_test()
					.await,
			)
			.await
	}

	/// The activation installs the staged rows over a populated base, leaves the staging tables
	/// empty and present, records exactly the debt it owes, retires the intents at or under its
	/// cut and keeps the one past it; all of it holds across a reopen, and the emptied tables
	/// take the next generation.
	#[tokio::test]
	async fn an_activation_over_a_populated_base_empties_its_tables_and_keeps_its_debt_and_intents()
	{
		let (dir, index, staged) = a_populated_base_with_generation_two_staged("emptied").await;
		let before = base_state(&index).await;
		assert_eq!(
			(before.0.len(), before.1.len(), before.2.len()),
			(40, 22, 8)
		);
		activate_staged(&index, &staged).await.unwrap().unwrap();
		let after = base_state(&index).await;
		assert_eq!(after.0, before.1, "the staged rows are the active rows");
		assert!(
			after.1.is_empty() && after.2.is_empty(),
			"the staged and aged tables are empty"
		);
		assert_eq!(
			(after.4.active_gid, after.4.staged.is_none()),
			(2, true),
			"generation 2 is active and nothing is staged"
		);
		// Debt: the twenty displaced odd keys (key 3 replaced, the rest absent) and the two
		// intent versions that did not win; the winner and the kept even keys owe nothing.
		let displaced = after
			.3
			.iter()
			.filter(|(_, record)| matches!(record.source, DebtSource::DisplacedBase { .. }))
			.count();
		let retired: Vec<(u64, bool)> = after
			.3
			.iter()
			.filter_map(|(_, record)| match record.source {
				DebtSource::RetiredIntent { rsv, .. } => Some((rsv, record.aged)),
				_ => None,
			})
			.collect();
		assert_eq!(after.3.len(), 22, "{:?}", after.3);
		assert_eq!(displaced, 20);
		assert_eq!(retired, vec![(5, false), (7, false)]);
		assert_eq!(
			after.3.iter().filter(|(_, record)| record.aged).count(),
			4,
			"the displaced keys 5, 15, 25 and 35 are in the aged evidence"
		);
		assert!(
			after.3.iter().all(|(_, record)| record.gid == 2),
			"the debt is this generation's"
		);
		// Intents: the two at or under the cut are retired, the one past it stays.
		assert!(index.parent_intent(5, 0).await.unwrap().is_none());
		assert!(index.parent_intent(7, 0).await.unwrap().is_none());
		assert!(index.parent_intent(9, 0).await.unwrap().is_some());
		drop(index);
		let index = PersistentLocalIndex::open(dir.join("index.redb"))
			.await
			.unwrap();
		assert_eq!(
			base_state(&index).await,
			after,
			"the state survives a reopen"
		);
		assert!(index.parent_intent(5, 0).await.unwrap().is_none());
		assert!(index.parent_intent(9, 0).await.unwrap().is_some());
		// The emptied tables exist and take the next generation.
		activate(&index, 3, 2, 9, vec![entry(50, 9, 0)]).await;
		assert_eq!(
			index.base_entries(false).await.unwrap(),
			vec![entry(50, 9, 0)]
		);
	}

	/// A read snapshot opened before the activation reads the previous base, the staged rows
	/// and the aged rows after its commit; a reader opened afterwards reads the new base and
	/// empty staging tables.
	#[tokio::test]
	async fn a_snapshot_from_before_an_activation_keeps_the_tables_it_emptied() {
		let (_dir, index, staged) = a_populated_base_with_generation_two_staged("snapshot").await;
		let before = base_state(&index).await;
		let old = index
			.db
			.run(|db| db.begin_read().map_err(redb_to_io))
			.await
			.unwrap();
		activate_staged(&index, &staged).await.unwrap().unwrap();
		let rows = |definition: TableDefinition<&[u8], &[u8]>| -> Vec<BaseEntry> {
			let table = old.open_table(definition).unwrap();
			table
				.iter()
				.unwrap()
				.map(|row| decode_entry(row.unwrap().1.value()).unwrap())
				.collect()
		};
		assert_eq!(rows(BASE_ACTIVE_TABLE), before.0, "the previous base");
		assert_eq!(rows(BASE_STAGED_TABLE), before.1, "the staged rows");
		assert_eq!(rows(BASE_AGED_STAGED_TABLE), before.2, "the aged rows");
		drop(old);
		let after = base_state(&index).await;
		assert_eq!(after.0, before.1, "a later reader reads the new base");
		assert!(after.1.is_empty() && after.2.is_empty());
	}

	/// An activation that fails after it has emptied its tables changes nothing, also across a
	/// reopen, and succeeds once its cause is gone. The failure is a retired intent whose stored
	/// value no longer decodes: post-barrier validation rejects it before the root flip.
	#[tokio::test]
	async fn an_activation_that_fails_after_emptying_its_tables_changes_nothing_and_can_be_retried()
	{
		use crate::storage::index::parent_intents::PARENT_INTENTS_TABLE;
		let (dir, index, staged) = a_populated_base_with_generation_two_staged("abort").await;
		let before = base_state(&index).await;
		// Replaces the value of the intent at reservation 5 and returns the one it had.
		async fn swap(index: &PersistentLocalIndex, value: Vec<u8>) -> Vec<u8> {
			index
				.db
				.run(move |db| {
					let tx = db.begin_write().map_err(redb_to_io)?;
					let previous = {
						let mut intents =
							tx.open_table(PARENT_INTENTS_TABLE).map_err(redb_to_io)?;
						let key = intents
							.iter()
							.map_err(redb_to_io)?
							.map(|row| row.unwrap().0.value().to_vec())
							.find(|key| key[..8] == 5u64.to_be_bytes())
							.expect("the intent at reservation 5");
						let previous = intents
							.insert(key.as_slice(), value.as_slice())
							.map_err(redb_to_io)?
							.expect("its value")
							.value()
							.to_vec();
						previous
					};
					tx.commit().map_err(redb_to_io)?;
					Ok(previous)
				})
				.await
				.unwrap()
		}
		let sound = swap(&index, b"not an intent".to_vec()).await;
		let failed = activate_staged(&index, &staged).await;
		assert!(
			failed.is_err(),
			"the undecodable intent fails it: {failed:?}"
		);
		assert_eq!(base_state(&index).await, before, "nothing changed");
		assert!(index.parent_intent(7, 0).await.unwrap().is_some());
		drop(index);
		let index = PersistentLocalIndex::open(dir.join("index.redb"))
			.await
			.unwrap();
		assert_eq!(
			base_state(&index).await,
			before,
			"nothing changed across a reopen"
		);
		swap(&index, sound).await;
		activate_staged(&index, &staged).await.unwrap().unwrap();
		let after = base_state(&index).await;
		assert_eq!(after.0, before.1);
		assert_eq!(after.3.len(), 22);
		assert!(index.parent_intent(5, 0).await.unwrap().is_none());
	}

	/// A base table stored under another type refuses the activation and is left as it is: the
	/// emptying deletes by name only after the typed open has passed.
	#[tokio::test]
	async fn an_activation_refuses_a_table_of_another_type_and_leaves_it() {
		const AGED_AS_NUMBERS: TableDefinition<u64, u64> =
			TableDefinition::new("base_aged_staged_v1");
		const ACTIVE_AS_NUMBERS: TableDefinition<u64, u64> = TableDefinition::new("base_active_v1");
		const STAGED_AS_NUMBERS: TableDefinition<u64, u64> = TableDefinition::new("base_staged_v1");
		for which in 0..3usize {
			let (_dir, index, staged) =
				a_populated_base_with_generation_two_staged(&format!("other-type-{which}")).await;
			let meta = index.base_meta().await.unwrap();
			let (typed, other) = [
				(BASE_AGED_STAGED_TABLE, AGED_AS_NUMBERS),
				(BASE_ACTIVE_TABLE, ACTIVE_AS_NUMBERS),
				(BASE_STAGED_TABLE, STAGED_AS_NUMBERS),
			][which];
			let slot = index.staged_mutation_guard_for_test().await;
			index
				.db
				.run(move |db| {
					let _slot = slot;
					let tx = db.begin_write().map_err(redb_to_io)?;
					tx.delete_table(typed).map_err(redb_to_io)?;
					tx.open_table(other)
						.map_err(redb_to_io)?
						.insert(1, 1)
						.map_err(redb_to_io)?;
					tx.commit().map_err(redb_to_io)
				})
				.await
				.unwrap();
			let refused = activate_staged(&index, &staged).await;
			assert!(refused.is_err(), "table {which}: {refused:?}");
			assert_eq!(index.base_meta().await.unwrap(), meta, "table {which}");
			let kept = index
				.db
				.run(move |db| {
					let tx = db.begin_read().map_err(redb_to_io)?;
					let table = tx.open_table(other).map_err(redb_to_io)?;
					Ok(table.get(1).map_err(redb_to_io)?.map(|value| value.value()))
				})
				.await
				.unwrap();
			assert_eq!(kept, Some(1), "table {which} was not deleted by name");
		}
	}

	/// DC-301: the activation reads its staged rows once to check them and once to copy them,
	/// with no owned copy. An undecodable row alone fails as it did with the copy (the decode
	/// error, `InvalidData`); a storage error on a later row still wins over an earlier
	/// undecodable row, as when every row was read before any was decoded. Nothing changes.
	#[tokio::test]
	async fn a_staged_storage_error_wins_over_an_earlier_undecodable_row() {
		use staged_scan_faults::{Scan, arm};
		let garbage = || vec![0xFF; 3];
		let expected = decode_entry(&garbage()).unwrap_err().to_string();

		let (_dir, index, staged) =
			a_populated_base_with_generation_two_staged("undecodable-alone").await;
		index
			.damage_staged_row_for_test(move |value| *value = garbage())
			.await
			.unwrap();
		let before = index.activation_tables_for_test().await.unwrap();
		let error = activate_staged(&index, &staged)
			.await
			.expect_err("an undecodable staged row fails the activation");
		assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
		assert_eq!(error.to_string(), expected, "the row's decode error");
		assert!(
			index.activation_tables_for_test().await.unwrap() == before,
			"an undecodable row changes nothing"
		);

		let (_dir, index, staged) =
			a_populated_base_with_generation_two_staged("undecodable-then-storage").await;
		index
			.damage_staged_row_for_test(move |value| *value = garbage())
			.await
			.unwrap();
		let before = index.activation_tables_for_test().await.unwrap();
		arm(&index.db.test_handle(), Scan::Check, 5);
		let error = activate_staged(&index, &staged)
			.await
			.expect_err("a storage error fails the activation");
		assert_eq!(
			error.to_string(),
			"injected staged-table read fault: Check row 5",
			"the later storage error wins over the earlier undecodable row"
		);
		assert!(
			index.activation_tables_for_test().await.unwrap() == before,
			"a storage error changes nothing"
		);
	}

	/// DC-301: a storage error partway through the copy, after rows were already inserted into
	/// the emptied active table, fails the activation and commits nothing: after a real reopen
	/// every table an activation touches is as it was, and the same activation then succeeds.
	#[tokio::test]
	async fn a_copy_that_fails_partway_changes_nothing_across_a_reopen_and_the_retry_installs() {
		use staged_scan_faults::{Scan, arm};
		let (dir, index, staged) = a_populated_base_with_generation_two_staged("copy-fault").await;
		let before = index.activation_tables_for_test().await.unwrap();
		assert!(before[1].len() > 3, "premise: rows copied before the fault");
		arm(&index.db.test_handle(), Scan::Copy, 3);
		let error = activate_staged(&index, &staged)
			.await
			.expect_err("a storage error during the copy fails the activation");
		assert_eq!(
			error.to_string(),
			"injected staged-table read fault: Copy row 3",
			"the copy's error is returned"
		);
		drop(index);
		let index = PersistentLocalIndex::open(dir.join("index.redb"))
			.await
			.unwrap();
		let reopened = index.activation_tables_for_test().await.unwrap();
		for (table, name) in [
			"active", "staged", "aged", "debt", "intents", "owners", "meta",
		]
		.iter()
		.enumerate()
		{
			assert!(
				reopened[table] == before[table],
				"{name}: changed by the failed activation"
			);
		}
		activate_staged(&index, &staged).await.unwrap().unwrap();
		let after = index.activation_tables_for_test().await.unwrap();
		assert!(after[0] == before[1], "the retry installs the staged rows");
		assert!(
			after[1].is_empty() && after[2].is_empty(),
			"the retry empties the staging"
		);
		assert!(!after[3].is_empty(), "the retry records its debt");
	}
}

impl PersistentLocalIndex {
	/// One read transaction for the entire set, including tombstones.
	pub(crate) async fn proof_base_clear(
		&self,
		tenant: TenantId,
		table: TableObjectId,
		keys: Vec<[u8; 32]>,
		hlc: HybridTimestamp,
	) -> std::io::Result<bool> {
		if keys.is_empty() {
			return Ok(true);
		}
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let active = match tx.open_table(BASE_ACTIVE_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => {
						let gid = match tx.open_table(BASE_META_TABLE) {
							Ok(meta) => read_meta(&meta)?.active_gid,
							Err(redb::TableError::TableDoesNotExist(_)) => 0,
							Err(error) => return Err(redb_to_io(error)),
						};
						if gid != 0 {
							return Err(std::io::Error::other("activated proof base absent"));
						}
						return Ok(true);
					}
					Err(error) => return Err(redb_to_io(error)),
				};
				for identity in keys {
					let key = base_key(tenant, table, &identity);
					if let Some(v) = active.get(key.as_slice()).map_err(redb_to_io)? {
						let row = decode_entry(v.value())?;
						if (row.tenant, row.table, row.key_identity) != (tenant, table, identity) {
							return Err(std::io::Error::other("base identity mismatch"));
						}
						if row.hlc >= hlc {
							return Ok(false);
						}
					}
				}
				Ok(true)
			})
			.await
	}
}
