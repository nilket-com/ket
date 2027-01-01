use crate::distributed::downstream_cancellation::DownstreamCancellationContext;
use crate::error::StorageError;
use crate::ir::{ColumnOrdinal, MorselId, QueryId, QueryProfileHint, SessionId, TableId};
use arrow::array::{Array, ArrayRef, FixedSizeBinaryBuilder, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use nilket_primitives::schema::{
	Identity, PhysicalDescriptorFingerprint, RuntimeFilterDescriptor, STORAGE_ROW_KEY_ID_COLUMN,
	TableObjectId, build_runtime_filter_mask_for_batch, validate_runtime_filter_descriptor,
};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TenantId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HlcBound(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TraceContext {
	pub trace_id: [u8; 16],
	pub span_id: [u8; 8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScanTablePin {
	pub table_object_id: TableObjectId,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RowIdentityProjection {
	#[default]
	None,
	Append,
}

#[derive(Debug, Clone)]
pub struct ScanRequest {
	pub(crate) update_fence: Option<ScanFence>,
	pub session_id: SessionId,
	pub query_id: QueryId,
	pub tenant_id: TenantId,
	pub table_id: TableId,
	pub table_object_id: TableObjectId,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	pub read_bound: HlcBound,
	pub projected_columns: Option<Vec<ColumnOrdinal>>,
	pub pbc_predicate: Option<Vec<u8>>,
	pub runtime_filter: Option<RuntimeFilterDescriptor>,
	pub row_identity: RowIdentityProjection,
	pub profile_hint: Option<QueryProfileHint>,
	pub trace_context: Option<TraceContext>,
	pub morsel: Option<(MorselId, u32)>,
	pub row_limit: Option<usize>,
	/// In-process cooperative stop for local reads. Wake pending reads and reap work before returning.
	pub local_cancel: Option<crate::exec::local::LocalCancel>,
	pub downstream_cancellation: Option<DownstreamCancellationContext>,
	/// ADR 541: the caller's absolute end-to-end deadline. Propagated to Wendelon as a
	/// remaining duration per attempt; None means the caller imposed no total cap.
	pub deadline: Option<std::time::Instant>,
}

/// Statement-local update fence. The adapter owns the encoding. Keeping
/// the payload inline bounds its size in a task and permits copying a task context.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScanFence {
	target: TableObjectId,
	len: u8,
	payload: [u8; 96],
}

impl std::fmt::Debug for ScanFence {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("ScanFence")
			.field("target", &self.target)
			.finish_non_exhaustive()
	}
}

impl ScanFence {
	pub fn new(target: TableObjectId, bytes: &[u8]) -> Result<Self, StorageError> {
		let mut payload = [0; 96];
		if bytes.is_empty() || bytes.len() > payload.len() {
			return Err(StorageError::Internal {
				message: "invalid update fence length".into(),
			});
		}
		payload[..bytes.len()].copy_from_slice(bytes);
		Ok(Self {
			target,
			len: bytes.len() as u8,
			payload,
		})
	}
	pub fn target(&self) -> TableObjectId {
		self.target
	}
	pub fn bytes(&self) -> &[u8] {
		&self.payload[..usize::from(self.len)]
	}
}

impl ScanRequest {
	/// Base request before the executor attaches any statement fence.
	pub fn unfenced(
		session_id: SessionId,
		query_id: QueryId,
		tenant_id: TenantId,
		table_id: TableId,
		pin: ScanTablePin,
		read_bound: HlcBound,
		row_identity: RowIdentityProjection,
	) -> Self {
		Self {
			session_id,
			query_id,
			tenant_id,
			table_id,
			table_object_id: pin.table_object_id,
			physical_descriptor_fingerprint: pin.physical_descriptor_fingerprint,
			read_bound,
			row_identity,
			projected_columns: None,
			pbc_predicate: None,
			runtime_filter: None,
			profile_hint: None,
			trace_context: None,
			morsel: None,
			row_limit: None,
			local_cancel: None,
			downstream_cancellation: None,
			deadline: None,
			update_fence: None,
		}
	}

	pub fn update_fence(&self) -> Option<&ScanFence> {
		self.update_fence.as_ref()
	}
}

/// Immutable binding of a single statement. Reuse it for the post-scan
/// zero-row barrier, never to acquire a replacement cut for materialized rows.
#[derive(Debug, Clone, Copy)]
pub struct UpdateTarget {
	pub tenant_id: TenantId,
	pub table_id: TableId,
	pub table_object_id: TableObjectId,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	pub operation_id: nilket_primitives::schema::ClientWriteId,
	pub deadline: Option<std::time::Instant>,
}

/// One operation at its table, for the look-up of its record. It names no statement and
/// binds no descriptor: a record is answered whatever has become of the table since.
#[derive(Debug, Clone, Copy)]
pub struct OperationTarget {
	pub tenant_id: TenantId,
	pub table_id: TableId,
	pub table_object_id: TableObjectId,
	pub operation_id: nilket_primitives::schema::ClientWriteId,
	pub deadline: Option<std::time::Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateAuthority {
	Today,
	Conditional(ScanFence),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteConflictCause {
	NewerVersion,
	RowChanged,
	CutExpired,
	/// ADR 0636: ended before it was decided, by a takeover of a range, by its coordinator, or
	/// because its time was up. Nothing conflicts with it.
	PlaceLost,
}

impl std::fmt::Display for WriteConflictCause {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(match self {
			Self::NewerVersion => "P1: a newer version came first",
			Self::RowChanged => "P2: a row changed since the read",
			Self::CutExpired => "expired cut: the read is too old",
			Self::PlaceLost => "place lost: the write was ended before it was decided",
		})
	}
}

/// What the sends of one operation carry. A request names one of the two: there is no
/// default, so a new writer has to choose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadOrigin {
	/// The caller holds the rows. Every send of the operation carries the same payload, and
	/// another payload under its operation id is refused.
	Fixed,
	/// The caller computed the rows, and a later send of the operation may compute other
	/// rows. A payload refused for its operation id is answered from the operation's record.
	Derived,
}

#[derive(Debug)]
pub struct WriteRequest {
	pub session_id: SessionId,
	pub query_id: QueryId,
	pub tenant_id: TenantId,
	pub table_id: TableId,
	pub table_object_id: TableObjectId,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	pub payload: RecordBatch,
	pub payload_origin: PayloadOrigin,
	pub profile_hint: Option<QueryProfileHint>,
	pub trace_context: Option<TraceContext>,
	/// ADR 542: caller-minted identity for this logical mutation. Every retry carries
	/// the same value; `None` is reserved for the explicitly-excluded CTAS path and
	/// compatibility callers outside Toron's statement boundary.
	pub operation_id: Option<nilket_primitives::schema::ClientWriteId>,
	/// ADR 542: the caller's absolute end-to-end deadline. Wendelon receives the
	/// remaining duration on each attempt, so retries consume rather than renew it.
	pub deadline: Option<std::time::Instant>,
}

#[derive(Debug)]
pub struct DeleteRowsRequest {
	pub session_id: SessionId,
	pub query_id: QueryId,
	pub tenant_id: TenantId,
	pub table_id: TableId,
	pub table_object_id: TableObjectId,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	pub row_key_ids: Vec<Identity>,
	pub profile_hint: Option<QueryProfileHint>,
	pub trace_context: Option<TraceContext>,
	/// ADR 542: stable caller-minted identity for the whole delete batch.
	pub operation_id: nilket_primitives::schema::ClientWriteId,
	/// ADR 542: absolute end-to-end deadline shared by candidate scan and mutation.
	pub deadline: Option<std::time::Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationResolution {
	Present,
	Expired,
	Unknown,
}

/// Storage-neutral representation of Wendelon's durable outcome. The three
/// numeric axes remain independent so Toron never reconstructs commit knowledge
/// from a stop status or loses a newer Wendelon code it does not yet name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedMutationOutcome {
	pub refusal_cause: Option<WriteConflictCause>,
	pub resolution: MutationResolution,
	pub write_status: u8,
	pub stop_reason: u8,
	pub commit_knowledge: u8,
	pub delete_counts: Option<[u32; 3]>,
}

#[derive(Debug)]
pub struct DropTableStorageRequest {
	pub session_id: SessionId,
	pub query_id: QueryId,
	pub tenant_id: TenantId,
	pub table_id: TableId,
	pub table_object_id: TableObjectId,
	pub schema_generation: u64,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	pub profile_hint: Option<QueryProfileHint>,
	pub trace_context: Option<TraceContext>,
}

#[derive(Debug, Clone)]
pub struct CreateLogicalTypeRequest {
	pub tenant_id: TenantId,
	pub name: String,
	pub physical: nilket_primitives::integration::compute::LogicalTypePhysical,
	pub refinement: Option<nilket_primitives::integration::compute::LogicalTypeRefinementPredicate>,
	pub unit: Option<nilket_primitives::integration::compute::LogicalTypeUnit>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateLogicalTypeOutcome {
	pub definition: nilket_primitives::integration::compute::LogicalTypeDefinition,
}

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteOutcome {
	pub rows: usize,
}

impl WriteOutcome {
	pub fn new(rows: usize) -> Self {
		Self { rows }
	}
}

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteRowsOutcome {
	pub requested: usize,
	pub deleted: usize,
	pub already_deleted: usize,
	pub not_found: usize,
}

impl DeleteRowsOutcome {
	pub fn new(requested: usize, deleted: usize, already_deleted: usize, not_found: usize) -> Self {
		Self {
			requested,
			deleted,
			already_deleted,
			not_found,
		}
	}
}

#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DropTableStorageOutcome {
	pub reclaimed_tables: usize,
}

impl DropTableStorageOutcome {
	pub fn new(reclaimed_tables: usize) -> Self {
		Self { reclaimed_tables }
	}
}

/// Where a `ScanStream`'s rows actually come from.
///
/// ADR 551: attribution follows this, not the storage decorator that produced the
/// stream. `TaskInputStorageScan` and `LiveInputStorageScan` both delegate to base
/// storage when they miss, so the installed wrapper does not determine what a
/// stream carries. Only `BaseRelation` time is `scan`; exchange input belongs to
/// `shuffle`/`transport`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanOrigin {
	/// Rows read from a stored base relation.
	BaseRelation,
	/// Rows replayed from an exchange partition already materialized into memory.
	MaterializedExchangeInput,
	/// Rows pulled from a live producer partition as it is published.
	LiveExchangeInput,
}

pub struct ScanStream {
	pub schema: SchemaRef,
	pub session_id: SessionId,
	pub query_id: QueryId,
	origin: ScanOrigin,
	batches: BoxStream<'static, Result<RecordBatch, StorageError>>,
}

impl ScanStream {
	pub fn new(
		schema: SchemaRef,
		session_id: SessionId,
		query_id: QueryId,
		origin: ScanOrigin,
		batches: BoxStream<'static, Result<RecordBatch, StorageError>>,
	) -> Self {
		Self {
			schema,
			session_id,
			query_id,
			origin,
			batches,
		}
	}

	pub fn from_batches(
		schema: SchemaRef,
		session_id: SessionId,
		query_id: QueryId,
		origin: ScanOrigin,
		batches: Vec<RecordBatch>,
	) -> Self {
		Self::new(
			schema,
			session_id,
			query_id,
			origin,
			stream::iter(batches.into_iter().map(Ok)).boxed(),
		)
	}

	pub fn origin(&self) -> ScanOrigin {
		self.origin
	}

	/// The single transition out of a `ScanStream`, into the metered stream.
	///
	/// ADR 551: this is deliberately the **only** raw-stream extractor, and
	/// `MeteredScanStream` is deliberately its only caller — an architecture guard
	/// proves both. The previous `into_batches` returned a bare `BoxStream` to
	/// thirty-three call sites, which is how provenance was erased exactly where
	/// it was needed and how thirty read routes went unattributed. Coverage is a
	/// property of there being one door, not of a list of callers being kept up to
	/// date.
	pub(crate) fn into_metered_parts(
		self,
	) -> (
		ScanOrigin,
		BoxStream<'static, Result<RecordBatch, StorageError>>,
	) {
		(self.origin, self.batches)
	}
}

#[async_trait::async_trait]
pub trait StorageScan: Send + Sync {
	async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError>;
}

#[async_trait::async_trait]
pub trait StorageWrite: Send + Sync {
	/// A backend must explicitly identify its authority before any UPDATE scan.
	async fn begin_update(&self, _target: UpdateTarget) -> Result<UpdateAuthority, StorageError> {
		Err(StorageError::Internal {
			message: "UPDATE authority unavailable".into(),
		})
	}

	/// Only the authority that minted a token can compare two different cuts.
	/// An opaque token by itself proves continuity only if it is unchanged.
	fn validate_empty_update(
		&self,
		before: ScanFence,
		after: ScanFence,
	) -> Result<(), StorageError> {
		if before != after {
			return Err(StorageError::MutationUnknown);
		}
		Ok(())
	}

	async fn conditional_write(
		&self,
		_request: WriteRequest,
		_fence: ScanFence,
	) -> Result<WriteOutcome, StorageError> {
		Err(StorageError::Internal {
			message: "conditional UPDATE unavailable".into(),
		})
	}

	/// The one write. A backend that keeps a record of each operation answers a `Derived`
	/// payload it refused for its operation id from that record (Toron ADR 0634).
	async fn write(&self, request: WriteRequest) -> Result<WriteOutcome, StorageError>;

	/// The look-up of one operation's record (Toron ADR 0634). `Ok` says that the operation
	/// has no record. A recorded operation is `OperationRecorded`. A look-up that cannot
	/// answer is an error and never `Ok`. A backend must say itself that it keeps no records:
	/// the default cannot look anything up.
	async fn operation_unrecorded(&self, _target: OperationTarget) -> Result<(), StorageError> {
		Err(StorageError::Internal {
			message: "operation record look-up unavailable".into(),
		})
	}

	/// Pin row-mutation evidence for a cross-ring CTAS saga. Non-Wendelon test
	/// storage has no bounded outcome ledger, so the default is intentionally a
	/// no-op; the production adapter must override both halves of the handoff.
	async fn pin_mutation_outcome(
		&self,
		_tenant_id: TenantId,
		_operation_id: nilket_primitives::schema::ClientWriteId,
	) -> Result<(), StorageError> {
		Ok(())
	}

	async fn acknowledge_mutation_outcome(
		&self,
		_tenant_id: TenantId,
		_operation_id: nilket_primitives::schema::ClientWriteId,
	) -> Result<(), StorageError> {
		Ok(())
	}

	async fn resolve_mutation(
		&self,
		_tenant_id: TenantId,
		_operation_id: nilket_primitives::schema::ClientWriteId,
	) -> Result<ResolvedMutationOutcome, StorageError> {
		Err(StorageError::Internal {
			message: "mutation outcome resolution requires Wendelon storage".to_owned(),
		})
	}
}

#[async_trait::async_trait]
pub trait StorageDeleteRows: Send + Sync {
	async fn delete_rows(
		&self,
		request: DeleteRowsRequest,
	) -> Result<DeleteRowsOutcome, StorageError>;
}

#[async_trait::async_trait]
pub trait StorageAdmin: Send + Sync {
	async fn drop_table_storage(
		&self,
		request: DropTableStorageRequest,
	) -> Result<DropTableStorageOutcome, StorageError>;

	async fn create_logical_type(
		&self,
		_request: CreateLogicalTypeRequest,
	) -> Result<CreateLogicalTypeOutcome, StorageError> {
		Err(StorageError::Internal {
			message: "CREATE LOGICAL TYPE requires a configured Wendelon catalog admin client"
				.to_string(),
		})
	}
}

pub struct InMemoryStorageScan {
	pub table_data: RecordBatch,
}

#[async_trait::async_trait]
impl StorageScan for InMemoryStorageScan {
	async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
		scan_in_memory_batch(self.table_data.clone(), None, request)
	}
}

struct InMemoryTableData {
	table_object_id: TableObjectId,
	physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	batch: RecordBatch,
	row_key_ids: Vec<Identity>,
	deleted_row_key_ids: HashSet<Identity>,
	next_row_key_ordinal: u64,
}

pub struct InMemoryTableStorage {
	tables: Mutex<HashMap<TableId, InMemoryTableData>>,
}

impl InMemoryTableStorage {
	pub fn new() -> Self {
		Self {
			tables: Mutex::new(HashMap::new()),
		}
	}

	pub fn table_count(&self) -> usize {
		self.tables
			.lock()
			.expect("InMemoryTableStorage lock poisoned")
			.len()
	}
}

impl Default for InMemoryTableStorage {
	fn default() -> Self {
		Self::new()
	}
}

#[async_trait::async_trait]
impl StorageWrite for InMemoryTableStorage {
	async fn begin_update(
		&self,
		_target: UpdateTarget,
	) -> Result<UpdateAuthority, crate::error::StorageError> {
		Ok(UpdateAuthority::Today)
	}
	/// This storage keeps no record of an operation.
	async fn operation_unrecorded(&self, _target: OperationTarget) -> Result<(), StorageError> {
		Ok(())
	}
	async fn write(&self, request: WriteRequest) -> Result<WriteOutcome, StorageError> {
		let mut tables = self
			.tables
			.lock()
			.expect("InMemoryTableStorage lock poisoned");
		let rows = request.payload.num_rows();
		match tables.entry(request.table_id) {
			Entry::Vacant(entry) => {
				let row_key_ids = in_memory_row_identities(request.table_object_id, 1, rows);
				entry.insert(InMemoryTableData {
					table_object_id: request.table_object_id,
					physical_descriptor_fingerprint: request.physical_descriptor_fingerprint,
					batch: request.payload,
					row_key_ids,
					deleted_row_key_ids: HashSet::new(),
					next_row_key_ordinal: 1 + rows as u64,
				});
			}
			Entry::Occupied(mut entry) => {
				let data = entry.get_mut();
				if data.table_object_id != request.table_object_id
					|| data.physical_descriptor_fingerprint
						!= request.physical_descriptor_fingerprint
				{
					return Err(StorageError::DescriptorEvolved {
						table_id: request.table_id,
					});
				}
				if data.batch.schema() != request.payload.schema() {
					return Err(StorageError::Internal {
						message: "INSERT payload schema does not match existing table schema"
							.to_string(),
					});
				}
				let appended_row_key_ids =
					in_memory_row_identities(data.table_object_id, data.next_row_key_ordinal, rows);
				data.next_row_key_ordinal += rows as u64;
				data.row_key_ids.extend(appended_row_key_ids);
				let batches = [data.batch.clone(), request.payload];
				data.batch = arrow::compute::concat_batches(&data.batch.schema(), batches.iter())?;
			}
		}
		Ok(WriteOutcome { rows })
	}
}

#[async_trait::async_trait]
impl StorageScan for InMemoryTableStorage {
	async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
		let (batch, identity_context) = {
			let tables = self
				.tables
				.lock()
				.expect("InMemoryTableStorage lock poisoned");
			let data = tables
				.get(&request.table_id)
				.ok_or(StorageError::TableNotFound {
					table: request.table_id,
				})?;
			if data.table_object_id != request.table_object_id {
				return Err(StorageError::DescriptorEvolved {
					table_id: request.table_id,
				});
			}
			if data.physical_descriptor_fingerprint != request.physical_descriptor_fingerprint {
				return Err(StorageError::DescriptorEvolved {
					table_id: request.table_id,
				});
			}
			(
				data.batch.clone(),
				Some(InMemoryIdentityContext {
					row_key_ids: data.row_key_ids.clone(),
					deleted_row_key_ids: data.deleted_row_key_ids.clone(),
				}),
			)
		};
		scan_in_memory_batch(batch, identity_context, request)
	}
}

#[async_trait::async_trait]
impl StorageDeleteRows for InMemoryTableStorage {
	async fn delete_rows(
		&self,
		request: DeleteRowsRequest,
	) -> Result<DeleteRowsOutcome, StorageError> {
		let mut tables = self
			.tables
			.lock()
			.expect("InMemoryTableStorage lock poisoned");
		let data = tables
			.get_mut(&request.table_id)
			.ok_or(StorageError::TableNotFound {
				table: request.table_id,
			})?;
		if data.table_object_id != request.table_object_id {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}
		if data.physical_descriptor_fingerprint != request.physical_descriptor_fingerprint {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}

		let live_row_key_ids = data.row_key_ids.iter().copied().collect::<HashSet<_>>();
		let mut deleted = 0;
		let mut already_deleted = 0;
		let mut not_found = 0;
		for row_key_id in &request.row_key_ids {
			if !live_row_key_ids.contains(row_key_id) {
				not_found += 1;
			} else if data.deleted_row_key_ids.contains(row_key_id) {
				already_deleted += 1;
			} else {
				data.deleted_row_key_ids.insert(*row_key_id);
				deleted += 1;
			}
		}

		Ok(DeleteRowsOutcome {
			requested: request.row_key_ids.len(),
			deleted,
			already_deleted,
			not_found,
		})
	}
}

#[async_trait::async_trait]
impl StorageAdmin for InMemoryTableStorage {
	async fn drop_table_storage(
		&self,
		request: DropTableStorageRequest,
	) -> Result<DropTableStorageOutcome, StorageError> {
		let mut tables = self
			.tables
			.lock()
			.expect("InMemoryTableStorage lock poisoned");
		let data = tables
			.get(&request.table_id)
			.ok_or(StorageError::TableNotFound {
				table: request.table_id,
			})?;
		if data.table_object_id != request.table_object_id {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}
		if data.physical_descriptor_fingerprint != request.physical_descriptor_fingerprint {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}
		tables.remove(&request.table_id);
		Ok(DropTableStorageOutcome::new(1))
	}
}

pub struct UnsupportedStorageAdmin;

#[async_trait::async_trait]
impl StorageAdmin for UnsupportedStorageAdmin {
	async fn drop_table_storage(
		&self,
		_request: DropTableStorageRequest,
	) -> Result<DropTableStorageOutcome, StorageError> {
		Err(StorageError::Internal {
			message: "DROP TABLE physical reclaim requires a configured StorageAdmin".to_string(),
		})
	}
}

struct InMemoryIdentityContext {
	row_key_ids: Vec<Identity>,
	deleted_row_key_ids: HashSet<Identity>,
}

fn scan_in_memory_batch(
	mut batch: RecordBatch,
	mut identity_context: Option<InMemoryIdentityContext>,
	request: ScanRequest,
) -> Result<ScanStream, StorageError> {
	if request.update_fence().is_some() {
		return Err(StorageError::Internal {
			message: "in-memory scans cannot serve an update fence".into(),
		});
	}
	if request.row_identity == RowIdentityProjection::Append && request.projected_columns.is_some()
	{
		return Err(StorageError::Internal {
			message: "scan with row_identity=Append cannot be combined with projected_columns"
				.to_string(),
		});
	}
	if request.row_identity == RowIdentityProjection::Append && identity_context.is_none() {
		return Err(StorageError::Internal {
			message: "row identity projection requires table storage identity context".to_string(),
		});
	}
	if let Some(context) = &mut identity_context {
		if context.row_key_ids.len() != batch.num_rows() {
			return Err(StorageError::Internal {
				message: "in-memory row identity cardinality does not match batch".to_string(),
			});
		}
		let live_rows = context
			.row_key_ids
			.iter()
			.enumerate()
			.filter_map(|(row, row_key_id)| {
				(!context.deleted_row_key_ids.contains(row_key_id)).then_some(row as u32)
			})
			.collect::<Vec<_>>();
		batch = take_record_batch_rows(&batch, &live_rows)?;
		context.row_key_ids = take_row_key_ids(&context.row_key_ids, &live_rows);
	}

	if let Some((morsel_id, total_morsels)) = request.morsel {
		let total_rows = batch.num_rows();
		let rows_per_morsel = total_rows.div_ceil(total_morsels as usize);
		let start_row = (morsel_id.0 as usize) * rows_per_morsel;
		let end_row = std::cmp::min(start_row + rows_per_morsel, total_rows);

		if start_row < total_rows {
			batch = batch.slice(start_row, end_row - start_row);
			if let Some(context) = &mut identity_context {
				context.row_key_ids = context.row_key_ids[start_row..end_row].to_vec();
			}
		} else {
			batch = batch.slice(0, 0);
			if let Some(context) = &mut identity_context {
				context.row_key_ids.clear();
			}
		}
	}

	if let Some(runtime_filter) = &request.runtime_filter
		&& validate_runtime_filter_descriptor(
			runtime_filter,
			batch.schema().as_ref(),
			request.physical_descriptor_fingerprint,
		)
		.is_ok()
		&& let Ok(mask) = build_runtime_filter_mask_for_batch(&batch, runtime_filter)
	{
		if let Some(context) = &mut identity_context {
			context.row_key_ids = filter_row_key_ids(&context.row_key_ids, &mask);
		}
		batch = arrow::compute::filter_record_batch(&batch, &mask)?;
	}

	if let Some(pbc) = request.pbc_predicate {
		if request.row_identity == RowIdentityProjection::Append {
			let program =
				nilket_primitives::schema::pbc::Program::compile(&pbc).map_err(|error| {
					StorageError::InvalidPbcProgram {
						message: format!("{error:?}"),
					}
				})?;
			let mask = nilket_primitives::schema::pbc::survival_mask(&program, &batch).map_err(
				|error| StorageError::InvalidPbcProgram {
					message: format!("{error:?}"),
				},
			)?;
			if let Some(context) = &mut identity_context {
				context.row_key_ids = filter_row_key_ids(&context.row_key_ids, &mask);
			}
			batch = nilket_primitives::schema::pbc::execute_program(&program, &batch).map_err(
				|error| StorageError::InvalidPbcProgram {
					message: format!("{error:?}"),
				},
			)?;
		} else {
			batch = nilket_primitives::schema::pbc::execute(&pbc, &batch).map_err(|error| {
				StorageError::InvalidPbcProgram {
					message: format!("{error:?}"),
				}
			})?;
		}
	}

	if let Some(cols) = request.projected_columns {
		let indices = cols
			.into_iter()
			.map(|column| column.0 as usize)
			.collect::<Vec<_>>();
		batch = project_record_batch(&batch, &indices)?;
	}

	if request.row_identity == RowIdentityProjection::Append {
		let context = identity_context.ok_or_else(|| StorageError::Internal {
			message: "row identity projection requires table storage identity context".to_string(),
		})?;
		batch = append_row_identity_column(batch, &context.row_key_ids)?;
	}

	if let Some(limit) = request.row_limit {
		batch = batch.slice(0, batch.num_rows().min(limit));
	}

	Ok(ScanStream::from_batches(
		batch.schema(),
		request.session_id,
		request.query_id,
		ScanOrigin::BaseRelation,
		vec![batch],
	))
}

fn project_record_batch(
	batch: &RecordBatch,
	indices: &[usize],
) -> Result<RecordBatch, StorageError> {
	if indices.is_empty() {
		let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
		return Ok(RecordBatch::try_new_with_options(
			Arc::new(Schema::empty()),
			Vec::new(),
			&options,
		)?);
	}
	Ok(batch.project(indices)?)
}

fn in_memory_row_identities(
	table_object_id: TableObjectId,
	start_ordinal: u64,
	rows: usize,
) -> Vec<Identity> {
	(0..rows)
		.map(|offset| in_memory_row_identity(table_object_id, start_ordinal + offset as u64))
		.collect()
}

fn in_memory_row_identity(table_object_id: TableObjectId, ordinal: u64) -> Identity {
	let mut bytes = [0; 32];
	bytes[0..16].copy_from_slice(table_object_id.as_bytes());
	bytes[24..32].copy_from_slice(&ordinal.to_be_bytes());
	Identity::new(bytes)
}

fn take_record_batch_rows(
	batch: &RecordBatch,
	row_indices: &[u32],
) -> Result<RecordBatch, StorageError> {
	let indices = UInt32Array::from(row_indices.to_vec());
	let columns = batch
		.columns()
		.iter()
		.map(|column| arrow::compute::take(column.as_ref(), &indices, None))
		.collect::<Result<Vec<_>, _>>()?;
	Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

fn take_row_key_ids(row_key_ids: &[Identity], row_indices: &[u32]) -> Vec<Identity> {
	row_indices
		.iter()
		.map(|row| row_key_ids[*row as usize])
		.collect()
}

fn filter_row_key_ids(
	row_key_ids: &[Identity],
	mask: &arrow::array::BooleanArray,
) -> Vec<Identity> {
	row_key_ids
		.iter()
		.enumerate()
		.filter_map(|(row, row_key_id)| {
			(!mask.is_null(row) && mask.value(row)).then_some(*row_key_id)
		})
		.collect()
}

fn append_row_identity_column(
	batch: RecordBatch,
	row_key_ids: &[Identity],
) -> Result<RecordBatch, StorageError> {
	if row_key_ids.len() != batch.num_rows() {
		return Err(StorageError::Internal {
			message: "row identity projection cardinality does not match batch".to_string(),
		});
	}
	let mut builder = FixedSizeBinaryBuilder::with_capacity(row_key_ids.len(), 32);
	for row_key_id in row_key_ids {
		builder
			.append_value(row_key_id.as_bytes())
			.map_err(|error| StorageError::Internal {
				message: format!("row identity append failed: {error}"),
			})?;
	}
	let mut fields = batch
		.schema()
		.fields()
		.iter()
		.map(|field| field.as_ref().clone())
		.collect::<Vec<_>>();
	fields.push(Field::new(
		STORAGE_ROW_KEY_ID_COLUMN,
		DataType::FixedSizeBinary(32),
		false,
	));
	let mut columns = batch.columns().to_vec();
	columns.push(Arc::new(builder.finish()) as ArrayRef);
	Ok(RecordBatch::try_new(
		Arc::new(Schema::new(fields)),
		columns,
	)?)
}

#[cfg(test)]
mod tests {
	use super::*;

	use crate::distributed::downstream_cancellation::{
		DownstreamAttemptRegistry, DownstreamCancellationTrigger,
	};
	use arrow::array::{ArrayRef, Int32Array};
	use arrow::datatypes::{DataType, Field, Schema};
	use nilket_primitives::schema::{
		RUNTIME_FILTER_HASH_SEED, RUNTIME_FILTER_KEY_ENCODING_VERSION, RuntimeFilterBloom,
		RuntimeFilterKeyType, RuntimeFilterKind, encode_runtime_filter_key,
		insert_runtime_filter_encoded_key,
	};

	#[tokio::test]
	async fn in_memory_runtime_filter_applies_after_morsel_and_before_projection() {
		let storage = InMemoryStorageScan {
			table_data: test_batch(),
		};
		let request = test_request(Some(runtime_filter_for_int32_values(&[4, 6])));

		let stream = storage.scan(request).await.expect("scan");
		let batches = collect_test_batches(stream).await;

		assert_eq!(projected_values(&batches), vec![40, 60]);
	}

	#[tokio::test]
	async fn in_memory_runtime_filter_mismatch_advisory_drops() {
		let storage = InMemoryStorageScan {
			table_data: test_batch(),
		};
		let mut filter = runtime_filter_for_int32_values(&[4, 6]);
		filter.probe_descriptor_fingerprint = fingerprint([8; 32]);

		let stream = storage
			.scan(test_request(Some(filter)))
			.await
			.expect("scan");
		let batches = collect_test_batches(stream).await;

		assert_eq!(projected_values(&batches), vec![40, 50, 60]);
	}

	#[tokio::test]
	async fn in_memory_storage_scan_ignores_cancellation_context() {
		let storage = InMemoryStorageScan {
			table_data: test_batch(),
		};
		let registry = DownstreamAttemptRegistry::with_default_limits(None);
		registry.cancel_registered_attempts(DownstreamCancellationTrigger::SqlCancel);
		let mut request = test_request(None);
		request.downstream_cancellation = Some(registry.context());

		let stream = storage.scan(request).await.expect("scan");
		let batches = collect_test_batches(stream).await;

		assert_eq!(projected_values(&batches), vec![40, 50, 60]);
	}

	#[tokio::test]
	async fn terminal_error_after_data_fails_toron_query() {
		// ADR 118 D8 (Toron side): once Wendelon has put a batch on the
		// wire and then reports a non-OK terminal status, Toron surfaces
		// it as a ScanStream error. The already-emitted batch is NOT a
		// successful partial result — draining the stream yields the error.
		let batch = test_batch();
		let schema = batch.schema();
		let stream = ScanStream::new(
			schema,
			SessionId(1),
			QueryId::from_u128(2),
			crate::storage::ScanOrigin::BaseRelation,
			stream::iter(vec![Ok(batch), Err(StorageError::Cancelled)]).boxed(),
		);
		let mut items = crate::scan_metering::MeteredScanStream::unmetered(stream);
		let first = items.next().await.expect("first item present");
		assert!(
			first.is_ok(),
			"the provisional batch arrives before the terminal error"
		);
		let second = items.next().await.expect("terminal item present");
		assert!(
			matches!(second, Err(StorageError::Cancelled)),
			"a non-OK terminal after data surfaces as a ScanStream error, not a successful result"
		);
	}

	#[tokio::test]
	async fn in_memory_storage_scan_appends_stable_row_identity() {
		let storage = InMemoryTableStorage::new();
		write_identity_test_batch(&storage).await;

		let first = collect_test_batches(
			storage
				.scan(table_scan_request(RowIdentityProjection::Append))
				.await
				.expect("identity scan"),
		)
		.await;
		let second = collect_test_batches(
			storage
				.scan(table_scan_request(RowIdentityProjection::Append))
				.await
				.expect("identity scan"),
		)
		.await;

		let first_ids = row_key_id_bytes(&first[0]);
		let second_ids = row_key_id_bytes(&second[0]);
		assert_eq!(first_ids, second_ids);
		assert_eq!(
			first[0]
				.schema()
				.field(first[0].num_columns() - 1)
				.name()
				.as_str(),
			STORAGE_ROW_KEY_ID_COLUMN
		);
		assert_eq!(
			first[0]
				.schema()
				.field(first[0].num_columns() - 1)
				.data_type(),
			&DataType::FixedSizeBinary(32)
		);
		assert_eq!(first_ids.len(), 4);
		for (index, row_key_id) in first_ids.iter().enumerate() {
			assert_eq!(&row_key_id[0..16], TableObjectId::new([5; 16]).as_bytes());
			assert_eq!(&row_key_id[16..24], &[0; 8]);
			assert_eq!(
				u64::from_be_bytes(row_key_id[24..32].try_into().expect("ordinal")),
				(index + 1) as u64
			);
		}
	}

	#[tokio::test]
	async fn in_memory_storage_normal_scan_hides_row_identity() {
		let storage = InMemoryTableStorage::new();
		write_identity_test_batch(&storage).await;

		let batches = collect_test_batches(
			storage
				.scan(table_scan_request(RowIdentityProjection::None))
				.await
				.expect("normal scan"),
		)
		.await;

		assert_eq!(batches[0].schema(), identity_test_batch().schema());
		assert!(
			batches[0]
				.schema()
				.column_with_name(STORAGE_ROW_KEY_ID_COLUMN)
				.is_none()
		);
	}

	#[tokio::test]
	async fn in_memory_storage_delete_rows_filters_future_scans() {
		let storage = InMemoryTableStorage::new();
		write_identity_test_batch(&storage).await;
		let identity_batches = collect_test_batches(
			storage
				.scan(table_scan_request(RowIdentityProjection::Append))
				.await
				.expect("identity scan"),
		)
		.await;
		let row_key_ids = row_key_id_values(&identity_batches[0]);
		let deleted_ids = vec![row_key_ids[0], row_key_ids[2]];

		let outcome = storage
			.delete_rows(DeleteRowsRequest {
				session_id: SessionId(1),
				query_id: QueryId::from_u128(2),
				tenant_id: TenantId(3),
				table_id: TableId(4),
				table_object_id: TableObjectId::new([5; 16]),
				physical_descriptor_fingerprint: fingerprint([7; 32]),
				row_key_ids: deleted_ids.clone(),
				profile_hint: None,
				trace_context: None,
				operation_id: nilket_primitives::schema::ClientWriteId {
					client_uuid: [0; 16],
					sequence_no: 0,
					idempotency_ttl_ms: 60_000,
					_pad: 0,
				},
				deadline: None,
			})
			.await
			.expect("delete rows");
		assert_eq!(
			outcome,
			DeleteRowsOutcome {
				requested: 2,
				deleted: 2,
				already_deleted: 0,
				not_found: 0
			}
		);

		let normal = collect_test_batches(
			storage
				.scan(table_scan_request(RowIdentityProjection::None))
				.await
				.expect("normal scan"),
		)
		.await;
		assert_eq!(id_values(&normal[0]), vec![2, 4]);

		let identity = collect_test_batches(
			storage
				.scan(table_scan_request(RowIdentityProjection::Append))
				.await
				.expect("identity scan"),
		)
		.await;
		assert_eq!(id_values(&identity[0]), vec![2, 4]);
		let remaining = row_key_id_values(&identity[0]);
		assert!(!remaining.contains(&deleted_ids[0]));
		assert!(!remaining.contains(&deleted_ids[1]));
	}

	#[tokio::test]
	async fn in_memory_storage_delete_rows_reports_already_deleted_and_not_found() {
		let storage = InMemoryTableStorage::new();
		write_identity_test_batch(&storage).await;
		let identity_batches = collect_test_batches(
			storage
				.scan(table_scan_request(RowIdentityProjection::Append))
				.await
				.expect("identity scan"),
		)
		.await;
		let row_key_id = row_key_id_values(&identity_batches[0])[0];
		let fake = Identity::new([0xFF; 32]);

		let first = delete_identity_rows(&storage, vec![row_key_id]).await;
		let second = delete_identity_rows(&storage, vec![row_key_id, fake]).await;

		assert_eq!(first.deleted, 1);
		assert_eq!(
			second,
			DeleteRowsOutcome {
				requested: 2,
				deleted: 0,
				already_deleted: 1,
				not_found: 1
			}
		);
	}

	#[tokio::test]
	async fn in_memory_storage_identity_scan_rejects_user_projection() {
		let storage = InMemoryTableStorage::new();
		write_identity_test_batch(&storage).await;
		let mut request = table_scan_request(RowIdentityProjection::Append);
		request.projected_columns = Some(vec![ColumnOrdinal(0)]);

		let err = match storage.scan(request).await {
			Ok(_) => panic!("expected projection reject"),
			Err(err) => err,
		};
		assert!(matches!(err, StorageError::Internal { .. }));
		assert_eq!(
			err.to_string(),
			"internal storage error: scan with row_identity=Append cannot be combined with projected_columns"
		);
	}

	async fn collect_test_batches(stream: ScanStream) -> Vec<RecordBatch> {
		let mut batches = Vec::new();
		let mut stream = crate::scan_metering::MeteredScanStream::unmetered(stream);
		while let Some(batch) = stream.next().await {
			batches.push(batch.expect("scan batch"));
		}
		batches
	}

	fn test_batch() -> RecordBatch {
		let schema = Arc::new(Schema::new(vec![
			Field::new("id", DataType::Int32, false),
			Field::new("value", DataType::Int32, false),
		]));
		RecordBatch::try_new(
			schema,
			vec![
				Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])) as ArrayRef,
				Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60])) as ArrayRef,
			],
		)
		.expect("batch")
	}

	fn identity_test_batch() -> RecordBatch {
		let schema = Arc::new(Schema::new(vec![
			Field::new("id", DataType::Int32, false),
			Field::new("value", DataType::Int32, false),
		]));
		RecordBatch::try_new(
			schema,
			vec![
				Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
				Arc::new(Int32Array::from(vec![10, 20, 30, 40])) as ArrayRef,
			],
		)
		.expect("identity test batch")
	}

	async fn write_identity_test_batch(storage: &InMemoryTableStorage) {
		storage
			.write(WriteRequest {
				session_id: SessionId(1),
				query_id: QueryId::from_u128(2),
				tenant_id: TenantId(3),
				table_id: TableId(4),
				table_object_id: TableObjectId::new([5; 16]),
				physical_descriptor_fingerprint: fingerprint([7; 32]),
				payload: identity_test_batch(),
				payload_origin: crate::storage::PayloadOrigin::Fixed,
				profile_hint: None,
				trace_context: None,
				operation_id: None,
				deadline: None,
			})
			.await
			.expect("write identity test batch");
	}

	fn table_scan_request(row_identity: RowIdentityProjection) -> ScanRequest {
		ScanRequest::unfenced(
			SessionId(1),
			QueryId::from_u128(2),
			TenantId(3),
			TableId(4),
			crate::storage::ScanTablePin {
				table_object_id: TableObjectId::new([5; 16]),
				physical_descriptor_fingerprint: fingerprint([7; 32]),
			},
			HlcBound(0),
			row_identity,
		)
	}

	async fn delete_identity_rows(
		storage: &InMemoryTableStorage,
		row_key_ids: Vec<Identity>,
	) -> DeleteRowsOutcome {
		storage
			.delete_rows(DeleteRowsRequest {
				session_id: SessionId(1),
				query_id: QueryId::from_u128(2),
				tenant_id: TenantId(3),
				table_id: TableId(4),
				table_object_id: TableObjectId::new([5; 16]),
				physical_descriptor_fingerprint: fingerprint([7; 32]),
				row_key_ids,
				profile_hint: None,
				trace_context: None,
				operation_id: nilket_primitives::schema::ClientWriteId {
					client_uuid: [0; 16],
					sequence_no: 0,
					idempotency_ttl_ms: 60_000,
					_pad: 0,
				},
				deadline: None,
			})
			.await
			.expect("delete identity rows")
	}

	fn test_request(runtime_filter: Option<RuntimeFilterDescriptor>) -> ScanRequest {
		{
			let mut request = ScanRequest::unfenced(
				SessionId(1),
				QueryId::from_u128(2),
				TenantId(3),
				TableId(4),
				crate::storage::ScanTablePin {
					table_object_id: TableObjectId::new([5; 16]),
					physical_descriptor_fingerprint: fingerprint([7; 32]),
				},
				HlcBound(0),
				RowIdentityProjection::None,
			);
			request.projected_columns = Some(vec![ColumnOrdinal(1)]);
			request.runtime_filter = runtime_filter;
			request.morsel = Some((MorselId(1), 2));
			request
		}
	}

	fn runtime_filter_for_int32_values(values: &[i32]) -> RuntimeFilterDescriptor {
		let bit_count = 1024;
		let hash_count = 3;
		let byte_budget = bit_count / 8;
		let mut payload = vec![0; byte_budget as usize];
		let array = Int32Array::from(values.to_vec());
		for row in 0..array.len() {
			let encoded = encode_runtime_filter_key(&array, row)
				.expect("encode")
				.expect("non-null key");
			insert_runtime_filter_encoded_key(
				&mut payload,
				bit_count,
				hash_count,
				RUNTIME_FILTER_HASH_SEED,
				&encoded,
			);
		}
		RuntimeFilterDescriptor {
			key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
			key_types: vec![RuntimeFilterKeyType::Int32],
			probe_key_columns: vec![0],
			kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
				hash_seed: RUNTIME_FILTER_HASH_SEED,
				bit_count,
				hash_count,
				byte_budget,
				target_fp_rate_bp: 100,
				payload,
			}),
			probe_descriptor_fingerprint: fingerprint([7; 32]),
		}
	}

	fn fingerprint(bytes: [u8; 32]) -> PhysicalDescriptorFingerprint {
		postcard::from_bytes(&bytes).expect("fingerprint")
	}

	fn projected_values(batches: &[RecordBatch]) -> Vec<i32> {
		assert_eq!(batches.len(), 1);
		batches[0]
			.column(0)
			.as_any()
			.downcast_ref::<Int32Array>()
			.expect("value column")
			.values()
			.to_vec()
	}

	fn id_values(batch: &RecordBatch) -> Vec<i32> {
		batch
			.column(0)
			.as_any()
			.downcast_ref::<Int32Array>()
			.expect("id int32")
			.values()
			.to_vec()
	}

	fn row_key_id_values(batch: &RecordBatch) -> Vec<Identity> {
		row_key_id_bytes(batch)
			.into_iter()
			.map(Identity::new)
			.collect()
	}

	fn row_key_id_bytes(batch: &RecordBatch) -> Vec<[u8; 32]> {
		let array = batch
			.column(batch.num_columns() - 1)
			.as_any()
			.downcast_ref::<arrow::array::FixedSizeBinaryArray>()
			.expect("fixed size binary row key id");
		(0..array.len())
			.map(|row| array.value(row).try_into().expect("32-byte row id"))
			.collect()
	}
}
