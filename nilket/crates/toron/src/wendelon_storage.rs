use crate::catalog::WendelonDescriptorRegistry;
use crate::distributed::cancellation::{
	WendelonTableQueryAttempt, WendelonTableQueryAttemptRegistration,
	WendelonTableQueryCancelSender,
};
use crate::distributed::downstream_cancellation::DownstreamCancellationContext;
use crate::error::StorageError;
use crate::ir::{ColumnOrdinal, TableId};
use crate::storage::{
	CreateLogicalTypeOutcome, CreateLogicalTypeRequest, DeleteRowsOutcome, DeleteRowsRequest,
	DropTableStorageOutcome, DropTableStorageRequest, MutationResolution, OperationTarget,
	PayloadOrigin, ResolvedMutationOutcome, RowIdentityProjection, ScanFence, ScanOrigin,
	ScanRequest, ScanStream, StorageAdmin, StorageDeleteRows, StorageScan, StorageWrite, TenantId,
	UpdateAuthority, UpdateTarget, WriteConflictCause, WriteOutcome, WriteRequest,
};
use crate::wendelon_storage_error::storage_error_from_client;
use futures::StreamExt;
use futures::stream;
use nilket_primitives::schema::pbc::OP_PROJECT;
use std::collections::HashMap;
use std::sync::Arc;

pub struct WendelonStorageAdmin {
	client: Arc<wendelon_client::Client>,
	registry: Arc<WendelonDescriptorRegistry>,
}

impl WendelonStorageAdmin {
	pub fn new(
		client: Arc<wendelon_client::Client>,
		registry: Arc<WendelonDescriptorRegistry>,
	) -> Self {
		Self { client, registry }
	}
}

#[async_trait::async_trait]
impl StorageAdmin for WendelonStorageAdmin {
	async fn drop_table_storage(
		&self,
		request: DropTableStorageRequest,
	) -> Result<DropTableStorageOutcome, StorageError> {
		let tenant_id = nilket_primitives::schema::TenantId::new(request.tenant_id.0);
		let operation_id = nilket_primitives::integration::compute::DropOperationId {
			tenant_id,
			table_object_id: request.table_object_id,
			schema_generation: nilket_primitives::integration::compute::SchemaGeneration::new(
				request.schema_generation,
			),
		};
		self.client
			.drop_table_schema(wendelon_client::TableSchemaDropRequest::current(
				wendelon_client::TableSchemaDropFields {
					tenant_id,
					table_object_id: request.table_object_id,
					expected_generation:
						nilket_primitives::integration::compute::SchemaGeneration::new(
							request.schema_generation,
						),
					operation_id,
				},
			))
			.await
			.map_err(|error| map_wendelon_admin_error_to_storage(request.table_id, error))?;
		// Wendelon ADR 0118 D6: the local binding completes by the captured identity
		// (`Catalog::complete_table_drop`), never here by the local id alone.
		Ok(DropTableStorageOutcome::new(1))
	}

	async fn create_logical_type(
		&self,
		request: CreateLogicalTypeRequest,
	) -> Result<CreateLogicalTypeOutcome, StorageError> {
		let tenant_id = nilket_primitives::schema::TenantId::new(request.tenant_id.0);
		let create_request =
			wendelon_client::LogicalTypeDefinitionCreateRequest::create_with_metadata(
				tenant_id,
				request.name.clone(),
				request.physical,
				request.refinement.clone(),
				request.unit.clone(),
				nilket_primitives::integration::compute::SchemaIntentId::new(
					*uuid::Uuid::new_v4().as_bytes(),
				),
			);
		self.client
			.submit_logical_type_definition_create(create_request)
			.await
			.map_err(storage_error_from_client)?;
		let definition = self
			.client
			.get_logical_type_definition(tenant_id, &request.name)
			.await
			.map_err(storage_error_from_client)?
			.ok_or_else(|| StorageError::Internal {
				message: format!(
					"CREATE LOGICAL TYPE succeeded but definition {:?} was not readable",
					request.name
				),
			})?;
		self.registry
			.register_logical_type_for_tenant(request.tenant_id, definition.clone())
			.map_err(|error| StorageError::Internal {
				message: error.to_string(),
			})?;
		Ok(CreateLogicalTypeOutcome { definition })
	}
}

fn map_wendelon_admin_error_to_storage(
	table_id: TableId,
	error: wendelon_client::ClientError,
) -> StorageError {
	match error {
		// Wendelon ADR 0118 (r2): no descriptor and no recorded outcome. Its own
		// result: the coordinator takes only success, or the in-memory backend's
		// TableNotFound, as a completed storage drop.
		wendelon_client::ClientError::Admin(
			wendelon_client::WendelonAdminError::TableMissing { .. },
		) => StorageError::StorageTableMissing { table: table_id },
		wendelon_client::ClientError::Admin(
			wendelon_client::WendelonAdminError::TableAlreadyDropped { .. },
		) => StorageError::TableAlreadyDropped { table: table_id },
		source @ wendelon_client::ClientError::Admin(
			wendelon_client::WendelonAdminError::UnsupportedUnderParentDecisions,
		) => StorageError::UnsupportedUnderParentDecisions {
			source: Box::new(source),
		},
		source @ wendelon_client::ClientError::Admin(
			wendelon_client::WendelonAdminError::BackupHoldActive { progress },
		) => StorageError::BackupHoldActive {
			progress,
			source: Box::new(source),
		},
		wendelon_client::ClientError::TableDescriptorEvolved { .. } => {
			StorageError::DescriptorEvolved { table_id }
		}
		other => storage_error_from_client(other),
	}
}

fn map_wendelon_client_error_to_storage(
	table_id: TableId,
	error: wendelon_client::ClientError,
) -> StorageError {
	if let wendelon_client::ClientError::MutationStopped {
		status: nilket_primitives::schema::WriteStatus::WRITE_REFUSED,
		knowledge: wendelon::schema::MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
		refusal: Some(refusal),
		..
	} = &error
	{
		if matches!(refusal, wendelon_client::WriteRefusal::ReserveTableChanged) {
			return StorageError::UpdateTableChanged;
		}
		if let Some(cause) = conflict_cause(*refusal) {
			return StorageError::WriteConflict(cause);
		}
	}
	match error {
		wendelon_client::ClientError::Io(error)
			if error.kind() == std::io::ErrorKind::Interrupted
				&& (error.to_string().contains("QUERY_CANCELLED")
					|| error.to_string().contains("TABLE_QUERY_CANCELLED")) =>
		{
			StorageError::Cancelled
		}
		wendelon_client::ClientError::TableDescriptorEvolved { .. } => {
			StorageError::DescriptorEvolved { table_id }
		}
		// Wendelon ADR 0156 D6: a fresh write or DELETE on a table whose retained schema
		// generations ParentDecisions cannot serve. Named as the read refusal of the same
		// table is (`table_schema_unservable`, in its message and its class), with no new
		// error variant; not transient, never retried. The source keeps the operation, the
		// write status and its INDETERMINATE knowledge.
		source @ wendelon_client::ClientError::MutationStopped {
			status: nilket_primitives::schema::WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE,
			..
		} => StorageError::QueryFailed {
			status: nilket_primitives::schema::ReadStatus::TABLE_SCHEMA_UNSERVABLE,
			source: Box::new(source),
		},
		other => storage_error_from_client(other),
	}
}

pub struct WendelonStorageScan {
	client: Arc<wendelon_client::Client>,
	descriptor_registry: Arc<WendelonDescriptorRegistry>,
}

impl WendelonStorageScan {
	pub fn new(
		client: Arc<wendelon_client::Client>,
		descriptors: HashMap<TableId, nilket_primitives::schema::TableSchemaDescriptor>,
	) -> Self {
		let descriptor_registry = Arc::new(
			WendelonDescriptorRegistry::from_descriptors(descriptors)
				.expect("WendelonStorageScan descriptors must be valid table schema descriptors"),
		);
		Self::with_descriptor_registry(client, descriptor_registry)
	}

	pub fn with_descriptor_registry(
		client: Arc<wendelon_client::Client>,
		descriptor_registry: Arc<WendelonDescriptorRegistry>,
	) -> Self {
		Self {
			client,
			descriptor_registry,
		}
	}
}

fn wendelon_table_query_trace_context(
	request: &ScanRequest,
) -> wendelon_client::TableQueryTraceContext {
	wendelon_table_query_trace_context_with_enabled(request, crate::telemetry::enabled())
}

fn wendelon_table_query_trace_context_with_enabled(
	request: &ScanRequest,
	telemetry_enabled: bool,
) -> wendelon_client::TableQueryTraceContext {
	if !telemetry_enabled {
		return wendelon_client::TableQueryTraceContext::Absent;
	}
	match crate::telemetry::storage_scan_trace_context(request) {
		Some(context) => wendelon_client::TableQueryTraceContext::Sampled {
			trace_id: context.trace_id,
			parent_span_id: context.span_id,
		},
		None => wendelon_client::TableQueryTraceContext::Unsampled,
	}
}

/// ADR 0632. Only the adapter knows the fence encoding. A worker derives
/// the routing object from the same token it passes to storage. There is no
/// independent object selector in the frame that could skip the target.
pub(crate) mod fence_wire {
	use crate::error::StorageError;
	use crate::storage::ScanFence;
	use serde::{Deserialize, Deserializer, Serialize, Serializer};
	use wendelon_client::UpdateFence;

	fn invalid() -> StorageError {
		StorageError::Internal {
			message: "invalid update fence".into(),
		}
	}

	pub(crate) fn pack(fence: UpdateFence) -> Result<ScanFence, StorageError> {
		let mut buf = [0_u8; 96];
		let bytes = postcard::to_slice(&fence, &mut buf).map_err(|_| invalid())?;
		ScanFence::new(fence.table_object_id(), bytes)
	}

	pub(super) fn unpack(token: &ScanFence) -> Result<UpdateFence, StorageError> {
		let (value, tail) =
			postcard::take_from_bytes::<UpdateFence>(token.bytes()).map_err(|_| invalid())?;
		if !tail.is_empty()
			|| value.table_object_id() != token.target()
			|| pack(value)?.bytes() != token.bytes()
		{
			return Err(invalid());
		}
		Ok(value)
	}

	pub(crate) fn serialize<S: Serializer>(
		value: &Option<ScanFence>,
		serializer: S,
	) -> Result<S::Ok, S::Error> {
		value
			.as_ref()
			.map(unpack)
			.transpose()
			.map_err(serde::ser::Error::custom)?
			.serialize(serializer)
	}

	pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
		deserializer: D,
	) -> Result<Option<ScanFence>, D::Error> {
		Option::<UpdateFence>::deserialize(deserializer)?
			.map(pack)
			.transpose()
			.map_err(serde::de::Error::custom)
	}
}

fn scan_fence(
	request: &ScanRequest,
	generation: u64,
	token: &crate::storage::ScanFence,
) -> Result<wendelon_client::UpdateFence, StorageError> {
	let fence = fence_wire::unpack(token)?;
	if fence.tenant_id().get() != request.tenant_id.0
		|| fence.table_object_id() != request.table_object_id
		|| fence.schema_generation() != generation
		|| request.read_bound.0 != 0
	{
		return Err(StorageError::Internal {
			message: "update fence does not match the target scan".into(),
		});
	}
	Ok(fence)
}

/// Everything the caller's `ScanRequest` decides about the Wendelon table query, in one
/// pure mapping. The caller deadline crosses here (ADR 541): dropping it silently
/// re-creates the unbounded-total defect, so the mapping is unit-tested field by field.
fn wendelon_table_query_options(
	request: &ScanRequest,
	generation: u64,
) -> Result<wendelon_client::TableQueryOptions, StorageError> {
	let mut options = wendelon_client::TableQueryOptions {
		trace_context: wendelon_table_query_trace_context(request),
		deadline: request.deadline,
		..wendelon_client::TableQueryOptions::default()
	};
	if let Some(token) = request.update_fence() {
		options.update_fence = Some(scan_fence(request, generation, token)?);
	}
	if request.read_bound.0 > 0 {
		options.as_of_hlc = Some(nilket_primitives::schema::HybridTimestamp {
			physical_ms: request.read_bound.0,
			logical: 0,
			node_id: 0,
		});
	}
	options.physical_descriptor_fingerprint = Some(request.physical_descriptor_fingerprint);
	options.row_identity = match request.row_identity {
		RowIdentityProjection::None => wendelon_client::RowIdentityProjection::None,
		RowIdentityProjection::Append => wendelon_client::RowIdentityProjection::Append,
	};
	options.row_limit = request
		.row_limit
		.and_then(|limit| std::num::NonZeroU64::new(limit as u64));
	Ok(options)
}

#[async_trait::async_trait]
impl StorageScan for WendelonStorageScan {
	async fn scan(&self, mut request: ScanRequest) -> Result<ScanStream, StorageError> {
		if request.row_identity == RowIdentityProjection::Append
			&& request.projected_columns.is_some()
		{
			return Err(StorageError::Internal {
				message: "scan with row_identity=Append cannot be combined with projected_columns"
					.to_string(),
			});
		}
		let descriptor = self
			.descriptor_registry
			.descriptor(request.tenant_id, request.table_id)?;
		if request.table_object_id != descriptor.table_object_id {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}
		if request.physical_descriptor_fingerprint != descriptor.physical_descriptor_fingerprint {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}

		let options = wendelon_table_query_options(&request, descriptor.schema_generation)?;
		let mut pbc = request.pbc_predicate.take().unwrap_or_default();
		if let Some(projected_columns) = &request.projected_columns {
			append_projection(&mut pbc, projected_columns)?;
		}

		let tenant_id = nilket_primitives::schema::TenantId::new(request.tenant_id.0);
		if request
			.downstream_cancellation
			.as_ref()
			.is_some_and(DownstreamCancellationContext::is_cancelled)
		{
			return Err(StorageError::Cancelled);
		}

		let mut query_stream = if let Some(downstream_cancellation) =
			request.downstream_cancellation.clone()
		{
			let client = Arc::clone(&self.client);
			let cancel_sender: Arc<dyn WendelonTableQueryCancelSender> = client;
			self.client
				.table_query_stream_with_runtime_filter_and_attempt_hook(
					tenant_id,
					&descriptor,
					pbc,
					request.runtime_filter.clone(),
					options,
					move |attempt| {
						let guard = downstream_cancellation
							.register_wendelon_table_query_attempt(
								Arc::clone(&cancel_sender),
								WendelonTableQueryAttempt {
									target: attempt.target,
									tenant_id: attempt.tenant_id,
									request_id: attempt.request_id,
								},
							)
							.map_err(|error| {
								std::io::Error::new(
									std::io::ErrorKind::Interrupted,
									format!("TABLE_QUERY_CANCELLED before request write: {error}"),
								)
							})?;
						Ok(Box::new(guard) as wendelon_client::TableQueryAttemptGuard)
					},
				)
				.await
		} else {
			self.client
				.table_query_stream_with_runtime_filter(
					tenant_id,
					&descriptor,
					pbc,
					request.runtime_filter.clone(),
					options,
				)
				.await
		}
		.map_err(|error| map_wendelon_client_error_to_storage(request.table_id, error))?;
		let first_batch = query_stream.next_batch().await.map_err(|error| {
			map_wendelon_client_error_to_storage(
				request.table_id,
				wendelon_client::ClientError::Io(error),
			)
		})?;
		let schema = match first_batch.as_ref() {
			Some(batch) => batch.schema(),
			None => {
				Arc::new(
					descriptor
						.arrow_schema()
						.map_err(|error| StorageError::Internal {
							message: error.to_string(),
						})?,
				)
			}
		};
		let table_id = request.table_id;
		let remainder = stream::unfold(Some(query_stream), move |state| async move {
			let Some(mut query_stream) = state else {
				return None;
			};
			match query_stream.next_batch().await {
				Ok(Some(batch)) => Some((Ok(batch), Some(query_stream))),
				Ok(None) => None,
				Err(error) => Some((
					Err(map_wendelon_client_error_to_storage(
						table_id,
						wendelon_client::ClientError::Io(error),
					)),
					None,
				)),
			}
		});
		let batches = stream::iter(first_batch.into_iter().map(Ok))
			.chain(remainder)
			.boxed();

		Ok(ScanStream::new(
			schema,
			request.session_id,
			request.query_id,
			ScanOrigin::BaseRelation,
			batches,
		))
	}
}

pub struct WendelonStorageWrite {
	client: Arc<wendelon_client::Client>,
	descriptor_registry: Arc<WendelonDescriptorRegistry>,
}

impl WendelonStorageWrite {
	pub fn new(
		client: Arc<wendelon_client::Client>,
		descriptors: HashMap<TableId, nilket_primitives::schema::TableSchemaDescriptor>,
	) -> Self {
		let descriptor_registry = Arc::new(
			WendelonDescriptorRegistry::from_descriptors(descriptors)
				.expect("WendelonStorageWrite descriptors must be valid table schema descriptors"),
		);
		Self::with_descriptor_registry(client, descriptor_registry)
	}

	pub fn with_descriptor_registry(
		client: Arc<wendelon_client::Client>,
		descriptor_registry: Arc<WendelonDescriptorRegistry>,
	) -> Self {
		Self {
			client,
			descriptor_registry,
		}
	}
}

fn conflict_cause(reason: wendelon_client::WriteRefusal) -> Option<WriteConflictCause> {
	use wendelon_client::{RefusalCause as Cause, WriteRefusal::*};
	match reason {
		Recorded(Cause::RowChanged) => Some(WriteConflictCause::RowChanged),
		Recorded(Cause::NewerVersion) => Some(WriteConflictCause::NewerVersion),
		Recorded(Cause::CutExpired) | ReserveCutExpired => Some(WriteConflictCause::CutExpired),
		Recorded(Cause::LineageClosed | Cause::GraceElapsed | Cause::Aborted) => {
			Some(WriteConflictCause::PlaceLost)
		}
		_ => None,
	}
}

/// What a look-up says when Wendelon has no record of the operation: only the table's state.
#[derive(Debug)]
enum Unrecorded {
	Today,
	Fresh(wendelon_client::UpdateFence),
	TableChanged,
	UnsupportedTable,
}

/// An operation that has a record is answered with it, whatever its table is now. This is the
/// one mapping for every look-up of an operation (Toron ADR 0634).
fn unrecorded(outcome: wendelon_client::UpdateFenceOutcome) -> Result<Unrecorded, StorageError> {
	use wendelon_client::{TableResolution as Record, UpdateFenceOutcome::*};
	match outcome {
		Today => Ok(Unrecorded::Today),
		Fresh(fence) => Ok(Unrecorded::Fresh(fence)),
		TableChanged => Ok(Unrecorded::TableChanged),
		UnsupportedTable => Ok(Unrecorded::UnsupportedTable),
		Recorded(Record::Accepted { .. } | Record::Noop { .. }) => {
			Err(StorageError::OperationRecorded("applied".into()))
		}
		Recorded(Record::Reserved { .. }) => {
			Err(StorageError::OperationRecorded("still open".into()))
		}
		Recorded(Record::Refused { cause, .. }) => Err(StorageError::OperationRecorded(format!(
			"refused ({cause:?})"
		))),
		Retired | Recorded(Record::Expired) => Err(StorageError::OperationRecorded(
			"retired, outcome no longer known".into(),
		)),
		InvalidIdentity | Recorded(Record::InvalidIdentity | Record::Unknown) => {
			Err(StorageError::MutationUnknown)
		}
	}
}

/// The operation of an UPDATE's binding, without the descriptor it bound.
fn operation_of(target: UpdateTarget) -> OperationTarget {
	OperationTarget {
		tenant_id: target.tenant_id,
		table_id: target.table_id,
		table_object_id: target.table_object_id,
		operation_id: target.operation_id,
		deadline: target.deadline,
	}
}

fn update_authority(
	outcome: wendelon_client::UpdateFenceOutcome,
	target: UpdateTarget,
	generation: u64,
) -> Result<UpdateAuthority, StorageError> {
	match unrecorded(outcome)? {
		Unrecorded::Today => Ok(UpdateAuthority::Today),
		Unrecorded::Fresh(fence) => {
			validate_update_scope(fence, target, generation)?;
			Ok(UpdateAuthority::Conditional(fence_wire::pack(fence)?))
		}
		Unrecorded::TableChanged => Err(StorageError::UpdateTableChanged),
		Unrecorded::UnsupportedTable => Err(StorageError::Internal {
			message: "table does not support conditional UPDATE".into(),
		}),
	}
}

/// Wendelon refuses a payload with this when its operation id is bound to another payload.
fn refused_for_its_operation_id(error: &StorageError) -> bool {
	matches!(
		crate::wendelon_storage_error::client_error(error),
		Some(wendelon_client::ClientError::WriteFailed {
			status: nilket_primitives::schema::WriteStatus::WRITE_KEY_CONFLICT,
		})
	)
}

// Toron ADR 0634: a later send of derived rows may carry another payload than the first, so a
// payload refused for its operation id is answered from the record. Fixed rows are refused as
// they were, and so is a write that has no operation id.
fn record_of_derived_rows(request: &WriteRequest) -> Option<OperationTarget> {
	match (request.payload_origin, request.operation_id) {
		(PayloadOrigin::Derived, Some(operation_id)) => Some(OperationTarget {
			tenant_id: request.tenant_id,
			table_id: request.table_id,
			table_object_id: request.table_object_id,
			operation_id,
			deadline: request.deadline,
		}),
		(PayloadOrigin::Derived, None) | (PayloadOrigin::Fixed, _) => None,
	}
}

// Toron ADR 0634: only a record changes the answer to a refused payload. No record, or a
// look-up that fails, leaves the refusal as it was.
fn after_refused_payload(lookup: Result<(), StorageError>, refused: StorageError) -> StorageError {
	match lookup {
		Err(recorded @ StorageError::OperationRecorded(_)) => recorded,
		_ => refused,
	}
}

// Both lookups already validated the same target and operation. An empty
// result also depends on the second barrier covering the original read.
fn covering_barrier(
	before: &crate::storage::ScanFence,
	after: &crate::storage::ScanFence,
) -> Result<(), StorageError> {
	let a = fence_wire::unpack(before)?;
	let b = fence_wire::unpack(after)?;
	if b.cluster_id() != a.cluster_id()
		|| b.applied_index() < a.applied_index()
		|| b.schema_generation() != a.schema_generation()
		|| b.table_object_id() != a.table_object_id()
		|| b.tenant_id() != a.tenant_id()
	{
		return Err(StorageError::MutationUnknown);
	}
	Ok(())
}

fn validate_update_scope(
	fence: wendelon_client::UpdateFence,
	target: UpdateTarget,
	generation: u64,
) -> Result<(), StorageError> {
	if fence.table_object_id() != target.table_object_id
		|| fence.tenant_id().get() != target.tenant_id.0
		|| fence.schema_generation() != generation
	{
		return Err(StorageError::UpdateTableChanged);
	}
	if !fence.matches_operation(target.operation_id) || fence.applied_index() == 0 {
		return Err(StorageError::MutationUnknown);
	}
	Ok(())
}

/// One read barrier at the decision leader. It answers the operation's record first, and the
/// table's state only for an operation that has none.
async fn read_barrier(
	client: &wendelon_client::Client,
	target: OperationTarget,
	generation: u64,
) -> Result<wendelon_client::UpdateFenceOutcome, StorageError> {
	let pending = client.update_fence(
		nilket_primitives::schema::TenantId::new(target.tenant_id.0),
		target.table_object_id,
		generation,
		target.operation_id,
	);
	match target.deadline {
		Some(end) => tokio::time::timeout_at(end.into(), pending)
			.await
			.map_err(|_| StorageError::MutationTimeout)?,
		None => pending.await,
	}
	.map_err(|_| StorageError::MutationUnknown)
}

impl WendelonStorageWrite {
	async fn update_fence(
		&self,
		target: OperationTarget,
		generation: u64,
	) -> Result<wendelon_client::UpdateFenceOutcome, StorageError> {
		read_barrier(&self.client, target, generation).await
	}

	async fn lookup_update(
		&self,
		target: UpdateTarget,
		generation: u64,
	) -> Result<UpdateAuthority, StorageError> {
		let outcome = self.update_fence(operation_of(target), generation).await?;
		update_authority(outcome, target, generation)
	}

	/// `Ok` when the operation has no record (Toron ADR 0634). The table is not compared with
	/// a descriptor first, and its state in the answer is not judged: a record is answered
	/// whatever has become of the table since. That is also why a `Fresh` fence is dropped
	/// here unread: it is the table's state for an operation without a record, and nothing
	/// is written under it.
	async fn lookup_record(&self, target: OperationTarget) -> Result<(), StorageError> {
		let generation = self
			.descriptor_registry
			.descriptor(target.tenant_id, target.table_id)?
			.schema_generation;
		let outcome = self.update_fence(target, generation).await?;
		unrecorded(outcome).map(drop)
	}

	/// One send of a write's payload under its operation id.
	async fn send(&self, request: WriteRequest) -> Result<WriteOutcome, StorageError> {
		let descriptor = self
			.descriptor_registry
			.descriptor(request.tenant_id, request.table_id)?;
		if request.table_object_id != descriptor.table_object_id {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}
		if request.physical_descriptor_fingerprint != descriptor.physical_descriptor_fingerprint {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}

		let descriptor_schema =
			descriptor
				.arrow_schema()
				.map_err(|error| StorageError::Internal {
					message: format!("descriptor arrow_schema: {error}"),
				})?;
		if request.payload.schema().as_ref() != &descriptor_schema {
			return Err(StorageError::Internal {
				message: "INSERT payload schema does not match descriptor".to_string(),
			});
		}

		let tenant_id = nilket_primitives::schema::TenantId::new(request.tenant_id.0);
		let receipt = self
			.client
			.table_write(
				tenant_id,
				&descriptor,
				request.payload,
				wendelon_client::WriteOptions {
					await_finalization: true,
					deadline: request.deadline,
					operation_id: request.operation_id,
					..Default::default()
				},
			)
			.await
			.map_err(|error| map_wendelon_client_error_to_storage(request.table_id, error))?;

		Ok(WriteOutcome::new(receipt.rows))
	}
}

// After a possibly delivered attempt, no unrecorded answer authorizes a new id.
// The client already retries the identical bytes within the caller deadline.
fn after_uncertain_lookup(answer: Result<UpdateAuthority, StorageError>) -> StorageError {
	match answer {
		Err(e @ (StorageError::OperationRecorded(_) | StorageError::MutationTimeout)) => e,
		_ => StorageError::MutationUnknown,
	}
}

#[async_trait::async_trait]
impl StorageWrite for WendelonStorageWrite {
	async fn begin_update(&self, target: UpdateTarget) -> Result<UpdateAuthority, StorageError> {
		let descriptor = self
			.descriptor_registry
			.descriptor(target.tenant_id, target.table_id)?;
		if descriptor.table_object_id != target.table_object_id
			|| descriptor.physical_descriptor_fingerprint != target.physical_descriptor_fingerprint
		{
			return Err(StorageError::UpdateTableChanged);
		}
		self.lookup_update(target, descriptor.schema_generation)
			.await
	}

	fn validate_empty_update(
		&self,
		before: crate::storage::ScanFence,
		after: crate::storage::ScanFence,
	) -> Result<(), StorageError> {
		covering_barrier(&before, &after)
	}

	async fn conditional_write(
		&self,
		request: WriteRequest,
		token: ScanFence,
	) -> Result<WriteOutcome, StorageError> {
		use nilket_primitives::schema::WriteStatus;
		use wendelon_client::ClientError;
		let target = UpdateTarget {
			tenant_id: request.tenant_id,
			table_id: request.table_id,
			table_object_id: request.table_object_id,
			physical_descriptor_fingerprint: request.physical_descriptor_fingerprint,
			operation_id: request.operation_id.ok_or(StorageError::MutationUnknown)?,
			deadline: request.deadline,
		};
		let descriptor = self
			.descriptor_registry
			.descriptor(target.tenant_id, target.table_id)?;
		let fence = fence_wire::unpack(&token)?;
		validate_update_scope(fence, target, descriptor.schema_generation)?;
		if descriptor.table_object_id != target.table_object_id
			|| descriptor.physical_descriptor_fingerprint != target.physical_descriptor_fingerprint
			|| request.payload.schema().as_ref()
				!= &descriptor
					.arrow_schema()
					.map_err(|_| StorageError::UpdateTableChanged)?
		{
			return Err(StorageError::UpdateTableChanged);
		}
		let options = wendelon_client::WriteOptions {
			await_finalization: true,
			deadline: target.deadline,
			operation_id: Some(target.operation_id),
			..Default::default()
		};
		let tenant = nilket_primitives::schema::TenantId::new(target.tenant_id.0);
		match self
			.client
			.conditional_table_write(tenant, &descriptor, request.payload, options, fence)
			.await
		{
			Ok(receipt) => Ok(WriteOutcome::new(receipt.rows)),
			Err(ClientError::MutationStopped {
				status: WriteStatus::WRITE_DEADLINE_EXCEEDED,
				..
			}) => Err(StorageError::MutationTimeout),
			Err(
				ClientError::WriteFailed {
					status: WriteStatus::WRITE_KEY_CONFLICT,
				}
				| ClientError::MutationStopped {
					status:
						WriteStatus::WRITE_STALLED
						| WriteStatus::WRITE_OPERATION_EXPIRED
						| WriteStatus::WRITE_ATTEMPTS_EXHAUSTED,
					..
				}
				| ClientError::Io(_)
				| ClientError::MutationAnswerInconsistent { .. },
			) => Err(after_uncertain_lookup(
				self.lookup_update(target, descriptor.schema_generation)
					.await,
			)),
			Err(error) => Err(map_wendelon_client_error_to_storage(target.table_id, error)),
		}
	}

	async fn write(&self, request: WriteRequest) -> Result<WriteOutcome, StorageError> {
		let derived = record_of_derived_rows(&request);
		match (self.send(request).await, derived) {
			(Err(refused), Some(target)) if refused_for_its_operation_id(&refused) => Err(
				after_refused_payload(self.lookup_record(target).await, refused),
			),
			(answer, _) => answer,
		}
	}

	async fn operation_unrecorded(&self, target: OperationTarget) -> Result<(), StorageError> {
		self.lookup_record(target).await
	}

	async fn resolve_mutation(
		&self,
		tenant_id: TenantId,
		operation_id: nilket_primitives::schema::ClientWriteId,
	) -> Result<ResolvedMutationOutcome, StorageError> {
		let outcome = self
			.client
			.resolve_table_mutation(
				nilket_primitives::schema::TenantId::new(tenant_id.0),
				operation_id,
			)
			.await
			.map_err(|error| StorageError::Internal {
				message: format!("resolve mutation outcome: {error}"),
			})?;
		Ok(match outcome {
			wendelon_client::ResolvedMutationOutcome::Present {
				refusal,
				status,
				reason,
				knowledge,
				delete_counts,
				..
			} => ResolvedMutationOutcome {
				// Only a recorded decision can be returned by ResolveMutation.
				refusal_cause: match refusal {
					Some(r @ wendelon_client::WriteRefusal::Recorded(_)) => conflict_cause(r),
					_ => None,
				},
				resolution: MutationResolution::Present,
				write_status: status.0,
				stop_reason: reason.0,
				commit_knowledge: knowledge.0,
				delete_counts,
			},
			wendelon_client::ResolvedMutationOutcome::Expired { .. } => ResolvedMutationOutcome {
				refusal_cause: None,
				resolution: MutationResolution::Expired,
				write_status: nilket_primitives::schema::WriteStatus::WRITE_OPERATION_EXPIRED.0,
				stop_reason: wendelon::schema::MutationStopReason::NONE.0,
				commit_knowledge: wendelon::schema::MutationCommitKnowledge::UNSPECIFIED.0,
				delete_counts: None,
			},
			wendelon_client::ResolvedMutationOutcome::Unknown { .. } => ResolvedMutationOutcome {
				refusal_cause: None,
				resolution: MutationResolution::Unknown,
				write_status: nilket_primitives::schema::WriteStatus::WRITE_OPERATION_UNKNOWN.0,
				stop_reason: wendelon::schema::MutationStopReason::NONE.0,
				commit_knowledge: wendelon::schema::MutationCommitKnowledge::UNSPECIFIED.0,
				delete_counts: None,
			},
		})
	}

	async fn pin_mutation_outcome(
		&self,
		tenant_id: TenantId,
		operation_id: nilket_primitives::schema::ClientWriteId,
	) -> Result<(), StorageError> {
		self.client
			.pin_table_mutation_outcome(
				nilket_primitives::schema::TenantId::new(tenant_id.0),
				operation_id,
			)
			.await
			.map_err(|error| StorageError::Internal {
				message: format!("pin mutation outcome: {error}"),
			})
	}

	async fn acknowledge_mutation_outcome(
		&self,
		tenant_id: TenantId,
		operation_id: nilket_primitives::schema::ClientWriteId,
	) -> Result<(), StorageError> {
		self.client
			.acknowledge_table_mutation_outcome(
				nilket_primitives::schema::TenantId::new(tenant_id.0),
				operation_id,
			)
			.await
			.map_err(|error| StorageError::Internal {
				message: format!("acknowledge mutation outcome: {error}"),
			})
	}
}

pub struct WendelonStorageDeleteRows {
	client: Arc<wendelon_client::Client>,
	descriptor_registry: Arc<WendelonDescriptorRegistry>,
}

impl WendelonStorageDeleteRows {
	pub fn new(
		client: Arc<wendelon_client::Client>,
		descriptors: HashMap<TableId, nilket_primitives::schema::TableSchemaDescriptor>,
	) -> Self {
		let descriptor_registry = Arc::new(
			WendelonDescriptorRegistry::from_descriptors(descriptors).expect(
				"WendelonStorageDeleteRows descriptors must be valid table schema descriptors",
			),
		);
		Self::with_descriptor_registry(client, descriptor_registry)
	}

	pub fn with_descriptor_registry(
		client: Arc<wendelon_client::Client>,
		descriptor_registry: Arc<WendelonDescriptorRegistry>,
	) -> Self {
		Self {
			client,
			descriptor_registry,
		}
	}

	/// `Ok` when the operation has no record, as the write's look-up answers (Toron ADR 0634):
	/// the table is not compared with a descriptor, and its state in the answer is not judged.
	async fn lookup_record(&self, target: OperationTarget) -> Result<(), StorageError> {
		let generation = self
			.descriptor_registry
			.descriptor(target.tenant_id, target.table_id)?
			.schema_generation;
		unrecorded(read_barrier(&self.client, target, generation).await?).map(drop)
	}
}

#[async_trait::async_trait]
impl StorageDeleteRows for WendelonStorageDeleteRows {
	async fn delete_rows(
		&self,
		request: DeleteRowsRequest,
	) -> Result<DeleteRowsOutcome, StorageError> {
		let descriptor = self
			.descriptor_registry
			.descriptor(request.tenant_id, request.table_id)?;
		if request.table_object_id != descriptor.table_object_id {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}
		if request.physical_descriptor_fingerprint != descriptor.physical_descriptor_fingerprint {
			return Err(StorageError::DescriptorEvolved {
				table_id: request.table_id,
			});
		}

		// Toron ADR 0637: a delete's rows are computed from a read, so a later send of its
		// operation may name other rows. Rows refused for the operation id are answered from
		// the operation's record, as a write of derived rows is.
		let operation = OperationTarget {
			tenant_id: request.tenant_id,
			table_id: request.table_id,
			table_object_id: request.table_object_id,
			operation_id: request.operation_id,
			deadline: request.deadline,
		};
		let tenant_id = nilket_primitives::schema::TenantId::new(request.tenant_id.0);
		let sent = self
			.client
			.table_delete(
				tenant_id,
				&descriptor,
				request.row_key_ids,
				wendelon_client::WriteOptions {
					await_finalization: true,
					deadline: request.deadline,
					operation_id: Some(request.operation_id),
					..Default::default()
				},
			)
			.await
			.map_err(|error| map_wendelon_client_error_to_storage(request.table_id, error));
		let receipt = match sent {
			Err(refused) if refused_for_its_operation_id(&refused) => {
				return Err(after_refused_payload(
					self.lookup_record(operation).await,
					refused,
				));
			}
			answer => answer?,
		};

		Ok(DeleteRowsOutcome::new(
			receipt.requested,
			receipt.deleted_count as usize,
			receipt.already_deleted_count as usize,
			receipt.not_found_count as usize,
		))
	}
}

fn append_projection(
	bytecode: &mut Vec<u8>,
	projected_columns: &[ColumnOrdinal],
) -> Result<(), StorageError> {
	let projection_len =
		u16::try_from(projected_columns.len()).map_err(|_| StorageError::InvalidPbcProgram {
			message: "projection column count exceeds u16::MAX".to_string(),
		})?;

	bytecode.push(OP_PROJECT);
	bytecode.extend_from_slice(&projection_len.to_le_bytes());
	for column in projected_columns {
		bytecode.extend_from_slice(&column.0.to_le_bytes());
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::ir::{MorselId, QueryId, SessionId};
	use crate::storage::{HlcBound, TraceContext};
	use nilket_primitives::schema::{
		PhysicalDescriptorFingerprint, RuntimeFilterDescriptor, TableObjectId,
	};

	/// DC-268: the typed ParentDecisions refusal maps to its own non-transient storage
	/// error; a real transport failure still maps to Unavailable (the control).
	#[test]
	fn an_unsupported_drop_is_typed_and_a_transport_failure_stays_unavailable() {
		let table = TableId(7);
		let typed = map_wendelon_admin_error_to_storage(
			table,
			wendelon_client::ClientError::Admin(
				wendelon_client::WendelonAdminError::UnsupportedUnderParentDecisions,
			),
		);
		assert!(
			matches!(typed, StorageError::UnsupportedUnderParentDecisions { .. }),
			"{typed:?}"
		);
		assert_eq!(
			typed.to_string(),
			"unsupported under the ParentDecisions decision authority"
		);
		let transport = map_wendelon_admin_error_to_storage(
			table,
			wendelon_client::ClientError::Admin(wendelon_client::WendelonAdminError::Transport {
				message: "connection reset".into(),
			}),
		);
		assert!(
			matches!(transport, StorageError::Unavailable { .. }),
			"{transport:?}"
		);
		let io = map_wendelon_admin_error_to_storage(
			table,
			wendelon_client::ClientError::Io(std::io::Error::new(
				std::io::ErrorKind::ConnectionRefused,
				"refused",
			)),
		);
		assert!(matches!(io, StorageError::Unavailable { .. }), "{io:?}");
	}

	#[test]
	fn adr069_disabled_local_telemetry_sends_absent_even_with_context() {
		let request = adr069_scan_request(Some(TraceContext {
			trace_id: [0x11; 16],
			span_id: [0; 8],
		}));

		assert_eq!(
			wendelon_table_query_trace_context_with_enabled(&request, false),
			wendelon_client::TableQueryTraceContext::Absent
		);
	}

	#[test]
	fn adr069_enabled_unsampled_sends_unsampled_carrier() {
		let request = adr069_scan_request(None);

		assert_eq!(
			wendelon_table_query_trace_context_with_enabled(&request, true),
			wendelon_client::TableQueryTraceContext::Unsampled
		);
	}

	#[test]
	fn adr069_enabled_sampled_sends_sampled_carrier() {
		let incoming = TraceContext {
			trace_id: [0x11; 16],
			span_id: [0; 8],
		};
		let request = adr069_scan_request(Some(incoming));
		let expected_parent = crate::telemetry::storage_scan_trace_context(&request)
			.expect("storage scan trace context");

		let actual = wendelon_table_query_trace_context_with_enabled(&request, true);

		assert_eq!(
			actual,
			wendelon_client::TableQueryTraceContext::Sampled {
				trace_id: incoming.trace_id,
				parent_span_id: expected_parent.span_id,
			}
		);
		if let wendelon_client::TableQueryTraceContext::Sampled { parent_span_id, .. } = actual {
			assert_ne!(parent_span_id, incoming.span_id);
		} else {
			panic!("expected sampled table query trace context");
		}
	}

	#[test]
	fn a_missing_answer_never_invites_a_fresh_id() {
		use super::{UpdateAuthority, after_uncertain_lookup};
		use crate::error::StorageError::*;
		for outcome in [
			Ok(UpdateAuthority::Today),
			Ok(UpdateAuthority::Conditional(
				crate::storage::ScanFence::new(TableObjectId::new([1; 16]), &[1]).unwrap(),
			)),
			Err(UpdateTableChanged),
			Err(WriteConflict(
				crate::storage::WriteConflictCause::CutExpired,
			)),
			Err(MutationUnknown),
		] {
			assert!(matches!(after_uncertain_lookup(outcome), MutationUnknown));
		}
		assert!(matches!(
			after_uncertain_lookup(Err(MutationTimeout)),
			MutationTimeout
		));
		assert!(matches!(
			after_uncertain_lookup(Err(OperationRecorded("applied".into()))),
			OperationRecorded(_)
		));
	}

	/// Toron ADR 0634. A record is answered with UPDATE's four texts, and the state of the
	/// table alone is never taken for a record.
	#[test]
	fn a_look_up_answers_a_record_and_takes_nothing_else_for_one() {
		use super::{Unrecorded, unrecorded};
		use wendelon_client::{
			RefusalCause, TableResolution as Record, UpdateFenceOutcome as Outcome,
		};
		let recorded = |outcome| match unrecorded(outcome) {
			Err(StorageError::OperationRecorded(answer)) => answer,
			other => panic!("not a recorded answer: {other:?}"),
		};
		let commit_hlc = nilket_primitives::schema::HybridTimestamp {
			physical_ms: 1,
			logical: 0,
			node_id: 1,
		};
		let accepted = Record::Accepted {
			dec: 1,
			commit_hlc,
			delete_counts: None,
		};
		let noop = Record::Noop {
			dec: 1,
			counts: [0; 3],
		};
		let refused = Record::Refused {
			delete: false,
			cause: RefusalCause::Aborted,
		};
		assert_eq!(recorded(Outcome::Recorded(accepted)), "applied");
		assert_eq!(recorded(Outcome::Recorded(noop)), "applied");
		assert_eq!(
			recorded(Outcome::Recorded(Record::Reserved { delete: false })),
			"still open"
		);
		assert_eq!(recorded(Outcome::Recorded(refused)), "refused (Aborted)");
		for retired in [Outcome::Retired, Outcome::Recorded(Record::Expired)] {
			assert_eq!(recorded(retired), "retired, outcome no longer known");
		}
		for unknown in [
			Outcome::InvalidIdentity,
			Outcome::Recorded(Record::InvalidIdentity),
			Outcome::Recorded(Record::Unknown),
		] {
			assert!(
				matches!(unrecorded(unknown), Err(StorageError::MutationUnknown)),
				"{unknown:?} is neither a record nor the absence of one"
			);
		}

		let table = TableObjectId::new([5; 16]);
		let scope = (
			nilket_primitives::schema::TenantId::new(3),
			table,
			4u64,
			[7u8; 16],
			0u64,
		);
		let bytes = postcard::to_stdvec(&(scope, [9u8; 16], 67u64)).unwrap();
		let fence =
			fence_wire::unpack(&crate::storage::ScanFence::new(table, &bytes).unwrap()).unwrap();
		assert!(matches!(unrecorded(Outcome::Today), Ok(Unrecorded::Today)));
		assert!(matches!(
			unrecorded(Outcome::Fresh(fence)),
			Ok(Unrecorded::Fresh(same)) if same == fence
		));
		assert!(matches!(
			unrecorded(Outcome::TableChanged),
			Ok(Unrecorded::TableChanged)
		));
		assert!(matches!(
			unrecorded(Outcome::UnsupportedTable),
			Ok(Unrecorded::UnsupportedTable)
		));
	}

	/// Toron ADR 0634. Only a write of derived rows that has an operation id looks its record
	/// up after a refusal, and it asks for its own operation at its own table.
	#[test]
	fn only_a_write_of_derived_rows_with_an_operation_id_looks_its_record_up() {
		use super::record_of_derived_rows;
		use crate::storage::{PayloadOrigin, WriteRequest};
		let operation_id = nilket_primitives::schema::ClientWriteId {
			client_uuid: [0x11; 16],
			sequence_no: 7,
			idempotency_ttl_ms: 1_000,
			_pad: 0,
		};
		let deadline = std::time::Instant::now();
		let request = |payload_origin, operation_id| WriteRequest {
			session_id: SessionId(1),
			query_id: QueryId::from_u128(2),
			tenant_id: TenantId(3),
			table_id: TableId(7),
			table_object_id: TableObjectId::new([5; 16]),
			physical_descriptor_fingerprint: fingerprint([9; 32]),
			payload: arrow::record_batch::RecordBatch::new_empty(std::sync::Arc::new(
				arrow::datatypes::Schema::empty(),
			)),
			payload_origin,
			profile_hint: None,
			trace_context: None,
			operation_id,
			deadline: Some(deadline),
		};
		for (origin, id) in [
			(PayloadOrigin::Fixed, Some(operation_id)),
			(PayloadOrigin::Fixed, None),
			(PayloadOrigin::Derived, None),
		] {
			assert!(
				record_of_derived_rows(&request(origin, id)).is_none(),
				"{origin:?} with {id:?} is refused as it was"
			);
		}
		let target = record_of_derived_rows(&request(PayloadOrigin::Derived, Some(operation_id)))
			.expect("derived rows with an operation id");
		assert_eq!(target.tenant_id, TenantId(3));
		assert_eq!(target.table_id, TableId(7));
		assert_eq!(target.table_object_id, TableObjectId::new([5; 16]));
		assert_eq!(target.operation_id, operation_id);
		assert_eq!(target.deadline, Some(deadline));
	}

	/// Toron ADR 0634, decision 3. After a refused payload only a record changes the answer:
	/// no record, or a look-up that fails, leaves the refusal.
	#[test]
	fn only_a_record_changes_the_answer_to_a_refused_payload() {
		use super::{after_refused_payload, refused_for_its_operation_id};
		use crate::error::StorageError::*;
		use nilket_primitives::schema::WriteStatus;
		let failed = |status| {
			map_wendelon_client_error_to_storage(
				TableId(7),
				wendelon_client::ClientError::WriteFailed { status },
			)
		};
		let refused = || failed(WriteStatus::WRITE_KEY_CONFLICT);
		assert!(refused_for_its_operation_id(&refused()));
		for other in [
			failed(WriteStatus::WRITE_IDENTITY_INVALID),
			MutationUnknown,
			WriteConflict(crate::storage::WriteConflictCause::RowChanged),
			OperationRecorded("applied".into()),
		] {
			assert!(!refused_for_its_operation_id(&other), "{other:?}");
		}

		for lookup in [
			Ok(()),
			Err(MutationUnknown),
			Err(MutationTimeout),
			Err(UpdateTableChanged),
		] {
			let said = format!("{lookup:?}");
			assert!(
				refused_for_its_operation_id(&after_refused_payload(lookup, refused())),
				"a look-up that said {said} keeps the refusal"
			);
		}
		for state in ["applied", "still open", "retired, outcome no longer known"] {
			assert!(matches!(
				after_refused_payload(Err(OperationRecorded(state.into())), refused()),
				OperationRecorded(answer) if answer == state
			));
		}
	}

	#[test]
	fn a_second_lookup_must_cover_the_first_cut_in_the_same_cluster() {
		let table = TableObjectId::new([5; 16]);
		let token = |cluster: u8, cut: u64, generation: u64| {
			let bytes = postcard::to_stdvec(&(
				(
					nilket_primitives::schema::TenantId::new(3),
					table,
					generation,
					[7u8; 16],
					0u64,
				),
				[cluster; 16],
				cut,
			))
			.unwrap();
			crate::storage::ScanFence::new(table, &bytes).unwrap()
		};
		let before = token(9, 67, 4);
		assert!(covering_barrier(&before, &before).is_ok());
		assert!(covering_barrier(&before, &token(9, 68, 4)).is_ok());
		for second in [token(9, 66, 4), token(8, 68, 4), token(9, 68, 5)] {
			assert!(matches!(
				covering_barrier(&before, &second),
				Err(StorageError::MutationUnknown)
			));
		}
	}

	#[test]
	fn target_fence_checks_the_entire_local_binding() {
		let mut request = table_scan_request(RowIdentityProjection::None);
		let bytes = postcard::to_stdvec(&(
			(
				nilket_primitives::schema::TenantId::new(request.tenant_id.0),
				request.table_object_id,
				4_u64,
				[7u8; 16],
				0_u64,
			),
			[9u8; 16],
			67_u64,
		))
		.unwrap();
		let token = crate::storage::ScanFence::new(request.table_object_id, &bytes).unwrap();
		let check = |request: &ScanRequest, generation| scan_fence(request, generation, &token);
		let fence = check(&request, 4).unwrap();
		assert_eq!(fence.cluster_id(), [9; 16]);
		assert_eq!(fence.applied_index(), 67);
		assert_eq!(postcard::to_stdvec(&fence).unwrap(), bytes);
		assert!(check(&request, 5).is_err());
		request.read_bound = HlcBound(1);
		assert!(check(&request, 4).is_err());
		request.read_bound = HlcBound(0);
		request.tenant_id = TenantId(4);
		assert!(check(&request, 4).is_err());
		request.tenant_id = TenantId(3);
		request.table_object_id = TableObjectId::new([8; 16]);
		assert!(check(&request, 4).is_err());
	}

	/// The executor attaches the fence to the request; only the scan options carry it on
	/// to storage. Without it the target would be read as an ordinary scan.
	#[tokio::test]
	async fn the_statement_fence_reaches_the_storage_scan_options() {
		#[derive(Default)]
		struct Capture(std::sync::Mutex<Option<ScanRequest>>);
		#[async_trait::async_trait]
		impl StorageScan for Capture {
			async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
				*self.0.lock().unwrap() = Some(request);
				Err(StorageError::Cancelled)
			}
		}

		let request = table_scan_request(RowIdentityProjection::None);
		let bytes = postcard::to_stdvec(&(
			(
				nilket_primitives::schema::TenantId::new(request.tenant_id.0),
				request.table_object_id,
				4_u64,
				[7u8; 16],
				0_u64,
			),
			[9u8; 16],
			67_u64,
		))
		.unwrap();
		let token = ScanFence::new(request.table_object_id, &bytes).unwrap();
		let mut context = crate::exec::ExecutionContext::local_test().with_update_fence(token);
		context.read_bound = HlcBound(0);
		let seen = std::sync::Arc::new(Capture::default());
		let executor = crate::exec::Executor::with_context(seen.clone(), context);
		assert!(
			crate::adapter_access::open_scan(&executor, request.clone())
				.await
				.is_err()
		);
		let fenced = seen.0.lock().unwrap().take().expect("one storage scan");

		let options = wendelon_table_query_options(&fenced, 4).unwrap();
		let fence = options
			.update_fence
			.expect("the target scan lost its fence");
		assert_eq!(postcard::to_stdvec(&fence).unwrap(), bytes);
		assert!(wendelon_table_query_options(&fenced, 5).is_err());
		assert!(
			wendelon_table_query_options(&request, 4)
				.unwrap()
				.update_fence
				.is_none()
		);
	}

	#[test]
	fn adr541_caller_deadline_crosses_to_wendelon_options() {
		let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
		let mut request = table_scan_request(RowIdentityProjection::None);
		request.deadline = Some(deadline);

		let options = wendelon_table_query_options(&request, 1).unwrap();

		assert_eq!(options.deadline, Some(deadline));
	}

	#[test]
	fn adr541_absent_caller_deadline_stays_absent() {
		let request = table_scan_request(RowIdentityProjection::None);

		let options = wendelon_table_query_options(&request, 1).unwrap();

		assert_eq!(options.deadline, None);
	}

	#[test]
	fn wendelon_query_cancelled_maps_to_toron_cancelled() {
		let error = map_wendelon_client_error_to_storage(
			TableId(4),
			wendelon_client::ClientError::Io(std::io::Error::new(
				std::io::ErrorKind::Interrupted,
				"Wendelon query failed: QUERY_CANCELLED",
			)),
		);

		assert!(matches!(error, StorageError::Cancelled));
	}

	#[test]
	fn adr0093_already_dropped_never_collapses_into_table_not_found() {
		let table_id = TableId(93);
		let object = nilket_primitives::schema::TableObjectId::new([0x93; 16]);
		let already_dropped = map_wendelon_admin_error_to_storage(
			table_id,
			wendelon_client::ClientError::Admin(
				wendelon_client::WendelonAdminError::TableAlreadyDropped {
					table_object_id: object,
				},
			),
		);
		assert!(matches!(
			already_dropped,
			StorageError::TableAlreadyDropped { table } if table == table_id
		));

		let missing = map_wendelon_admin_error_to_storage(
			table_id,
			wendelon_client::ClientError::Admin(
				wendelon_client::WendelonAdminError::TableMissing {
					table_object_id: object,
				},
			),
		);
		// Wendelon ADR 0118 (r2): Wendelon's TableMissing (no descriptor and no
		// recorded outcome) is its own result, never the in-memory backend's
		// TableNotFound, which a DROP takes as done.
		assert!(matches!(
			missing,
			StorageError::StorageTableMissing { table } if table == table_id
		));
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

	fn adr069_scan_request(trace_context: Option<TraceContext>) -> ScanRequest {
		let mut request = test_request(None);
		request.trace_context = trace_context;
		request
	}

	fn fingerprint(bytes: [u8; 32]) -> PhysicalDescriptorFingerprint {
		postcard::from_bytes(&bytes).expect("fingerprint")
	}
}

/// Pins every arm of the two table-aware mappers, `map_wendelon_admin_error_to_storage` and
/// `map_wendelon_client_error_to_storage`, in `behaviour/storage_error_table_mapping.txt`:
/// each `ClientError` shape through each mapper gives a variant, a Display and a source.
#[cfg(test)]
mod table_error_mapping_tests {
	use std::error::Error as _;
	use std::io::{Error as IoError, ErrorKind};

	use arrow::datatypes::{DataType, Field, Schema};
	use nilket_primitives::client::TableReferenceIntegrityFailure;
	use nilket_primitives::integration::compute::{
		DropOperationId, HeldDropProgress, SchemaGeneration,
	};
	use nilket_primitives::schema::{
		ClientWriteId, LocalityPolicy, PbcRejectCode, PhysicalDescriptorFingerprint,
		PrimaryKeyDescriptor, ReadStatus, RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
		TableSchemaDescriptor, TenantId, WriteStatus,
	};
	use wendelon::schema::{
		IndexObjectId, MutationCommitKnowledge, MutationStopReason,
		TableReferenceIntegrityFailureMeta,
	};
	use wendelon_client::{ClientError, WendelonAdminError};

	use crate::error::StorageError;
	use crate::fixture_file::{FixtureFile, Outcome};
	use crate::ir::TableId;

	const MAPPERS: [(&str, fn(TableId, ClientError) -> StorageError); 2] = [
		("admin", super::map_wendelon_admin_error_to_storage),
		("client", super::map_wendelon_client_error_to_storage),
	];

	fn descriptor_fingerprint() -> PhysicalDescriptorFingerprint {
		let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
		TableSchemaDescriptor::new(
			TableObjectId::new([0xee; 16]),
			1,
			"local",
			"errors",
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor")
		.physical_descriptor_fingerprint
	}

	fn io(kind: ErrorKind, message: &str) -> ClientError {
		ClientError::Io(IoError::new(kind, message))
	}

	/// Every `ClientError` shape, including each `WendelonAdminError` variant.
	fn client_error_cases() -> Vec<(&'static str, ClientError)> {
		let tenant_id = TenantId::new(7);
		let table_object_id = TableObjectId::new([0xa5; 16]);
		let operation_id = ClientWriteId {
			client_uuid: [0x11; 16],
			sequence_no: 7,
			idempotency_ttl_ms: 1_000,
			_pad: 0,
		};
		let integrity_meta = TableReferenceIntegrityFailureMeta {
			tenant_id,
			table_object_id: [0xa5; 16],
			missing_slab_id: 4,
			reference_kind: 1,
			origin: 2,
			_pad: [0; 6],
		};
		vec![
			("authorization_failed", ClientError::AuthorizationFailed),
			(
				"io_interrupted_query_cancelled",
				io(ErrorKind::Interrupted, "QUERY_CANCELLED"),
			),
			(
				"io_interrupted_table_query_cancelled",
				io(ErrorKind::Interrupted, "TABLE_QUERY_CANCELLED"),
			),
			(
				"io_interrupted_typed_cancelled_status",
				ClientError::Io(IoError::new(
					ErrorKind::Interrupted,
					wendelon::client::QueryStatusError {
						status: ReadStatus::QUERY_CANCELLED,
					},
				)),
			),
			(
				"io_other_kind_query_cancelled",
				io(ErrorKind::Other, "QUERY_CANCELLED"),
			),
			(
				"io_interrupted_without_marker",
				io(ErrorKind::Interrupted, "read interrupted"),
			),
			(
				"table_descriptor_evolved",
				ClientError::TableDescriptorEvolved {
					expected: descriptor_fingerprint(),
					observed: None,
				},
			),
			(
				"table_reference_integrity_failed",
				ClientError::TableReferenceIntegrityFailed {
					failure: TableReferenceIntegrityFailure {
						tenant_id,
						table_object_id,
						reference_kind: 1,
						missing_slab_id: 4,
						origin: 2,
					},
				},
			),
			(
				"io_table_reference_integrity",
				ClientError::Io(IoError::new(
					ErrorKind::InvalidData,
					wendelon::client::TableReferenceIntegrityQueryError {
						failure: integrity_meta,
					},
				)),
			),
			(
				"query_failed",
				ClientError::QueryFailed {
					status: ReadStatus::QUERY_BUDGET_EXCEEDED,
				},
			),
			(
				"query_failed_table_schema_unservable",
				ClientError::QueryFailed {
					status: ReadStatus::TABLE_SCHEMA_UNSERVABLE,
				},
			),
			("quota_exceeded", ClientError::QuotaExceeded { tenant_id }),
			(
				"tenant_suspended",
				ClientError::TenantSuspended { tenant_id },
			),
			(
				"tenant_unavailable",
				ClientError::TenantUnavailable { tenant_id },
			),
			(
				"io_connection_reset",
				io(ErrorKind::ConnectionReset, "fixed transport failure"),
			),
			(
				"read_failed",
				ClientError::ReadFailed {
					status: ReadStatus::RETENTION_EXPIRED,
				},
			),
			(
				"table_write_rejected",
				ClientError::TableWriteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
				},
			),
			(
				"table_delete_rejected",
				ClientError::TableDeleteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
				},
			),
			(
				"write_failed",
				ClientError::WriteFailed {
					status: WriteStatus::INTERNAL_ERROR,
				},
			),
			(
				"mutation_stopped",
				ClientError::MutationStopped {
					operation_id,
					status: WriteStatus::INTERNAL_ERROR,
					reason: MutationStopReason::DEADLINE,
					knowledge: MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
					refusal: None,
				},
			),
			(
				"mutation_stopped_table_schema_unservable",
				ClientError::MutationStopped {
					operation_id,
					status: WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE,
					reason: MutationStopReason::NONE,
					knowledge: MutationCommitKnowledge::INDETERMINATE,
					refusal: None,
				},
			),
			(
				"mutation_answer_inconsistent",
				ClientError::MutationAnswerInconsistent {
					operation_id,
					status: WriteStatus::OK,
					knowledge: MutationCommitKnowledge::UNSPECIFIED,
				},
			),
			(
				"schema_update_rejected",
				ClientError::SchemaUpdateRejected {
					reason_code: 3,
					message: "fixed schema refusal".to_string(),
				},
			),
			(
				"admin_table_missing",
				ClientError::Admin(WendelonAdminError::TableMissing { table_object_id }),
			),
			(
				"admin_generation_mismatch",
				ClientError::Admin(WendelonAdminError::GenerationMismatch {
					expected: SchemaGeneration::new(2),
					committed: SchemaGeneration::new(3),
				}),
			),
			(
				"admin_table_already_dropping",
				ClientError::Admin(WendelonAdminError::TableAlreadyDropping {
					table_object_id,
					existing_operation_id: DropOperationId {
						tenant_id,
						table_object_id,
						schema_generation: SchemaGeneration::new(2),
					},
				}),
			),
			(
				"admin_table_already_dropped",
				ClientError::Admin(WendelonAdminError::TableAlreadyDropped { table_object_id }),
			),
			(
				"admin_dependent_indexes_present",
				ClientError::Admin(WendelonAdminError::DependentIndexesPresent {
					indexes: vec![IndexObjectId::new([0x1c; 16])],
				}),
			),
			(
				"admin_transport",
				ClientError::Admin(WendelonAdminError::Transport {
					message: "fixed transport failure".to_string(),
				}),
			),
			(
				"admin_unsupported_under_parent_decisions",
				ClientError::Admin(WendelonAdminError::UnsupportedUnderParentDecisions),
			),
			(
				"admin_backup_hold_not_begun",
				ClientError::Admin(WendelonAdminError::BackupHoldActive {
					progress: HeldDropProgress::NotBegun,
				}),
			),
			(
				"admin_backup_hold_fenced",
				ClientError::Admin(WendelonAdminError::BackupHoldActive {
					progress: HeldDropProgress::Fenced,
				}),
			),
		]
	}

	/// `variant | Display | source`, the variant read from the derived Debug.
	fn describe(error: &StorageError) -> String {
		let variant = format!("{error:?}")
			.chars()
			.take_while(char::is_ascii_alphanumeric)
			.collect::<String>();
		let source = match error.source() {
			Some(source) => format!("kept: {source}"),
			None => "none".to_string(),
		};
		format!("{variant} | {error} | source {source}")
	}

	#[test]
	fn every_table_aware_mapper_arm_is_pinned() {
		let mut fixture = {
			let mut declared = Vec::new();
			for (mapper, _) in MAPPERS {
				for (case, _) in client_error_cases() {
					declared.push(format!("{mapper}.{case}"));
				}
			}
			let declared = declared
				.iter()
				.map(|case| (case.as_str(), Outcome::Ok))
				.collect::<Vec<_>>();
			FixtureFile::new(
				env!("CARGO_MANIFEST_DIR"),
				env!("CARGO_PKG_NAME"),
				"behaviour/storage_error_table_mapping.txt",
				&declared,
			)
		};
		for (mapper, map) in MAPPERS {
			for (case, client_error) in client_error_cases() {
				fixture.ok(
					&format!("{mapper}.{case}"),
					describe(&map(TableId(1), client_error)),
				);
			}
		}
		fixture.finish();
	}
	#[test]
	fn only_definite_conflicts_advise_retry_and_table_change_is_distinct() {
		use crate::{error::StorageError, storage::WriteConflictCause as Conflict};
		use wendelon_client::{RefusalCause as Cause, WriteRefusal::*};
		let map = |refusal, knowledge| {
			super::map_wendelon_client_error_to_storage(
				TableId(1),
				ClientError::MutationStopped {
					operation_id: ClientWriteId {
						client_uuid: [7; 16],
						sequence_no: 0,
						idempotency_ttl_ms: 60_000,
						_pad: 0,
					},
					status: WriteStatus::WRITE_REFUSED,
					reason: MutationStopReason::NONE,
					knowledge,
					refusal: Some(refusal),
				},
			)
		};
		for (reason, expected) in [
			(Recorded(Cause::RowChanged), Conflict::RowChanged),
			(Recorded(Cause::NewerVersion), Conflict::NewerVersion),
			(Recorded(Cause::CutExpired), Conflict::CutExpired),
			(ReserveCutExpired, Conflict::CutExpired),
		] {
			assert!(
				matches!(map(reason, MutationCommitKnowledge::KNOWN_NOT_COMMITTED), StorageError::WriteConflict(cause) if cause == expected)
			);
			assert!(!matches!(
				map(reason, MutationCommitKnowledge::INDETERMINATE),
				StorageError::WriteConflict(_)
			));
		}
		assert!(matches!(
			map(
				ReserveTableChanged,
				MutationCommitKnowledge::KNOWN_NOT_COMMITTED
			),
			StorageError::UpdateTableChanged
		));
	}

	/// ADR 0636: a write that was ended before it was decided says that nothing was written. One
	/// whose table is gone, or that belongs to a CTAS, does not ask for the statement again.
	#[test]
	fn a_write_that_lost_its_place_says_that_nothing_was_written() {
		use wendelon_client::{RefusalCause as Cause, WriteRefusal::Recorded};
		let said = |cause, knowledge| {
			let error = super::map_wendelon_client_error_to_storage(
				TableId(1),
				ClientError::MutationStopped {
					operation_id: ClientWriteId {
						client_uuid: [7; 16],
						sequence_no: 0,
						idempotency_ttl_ms: 60_000,
						_pad: 0,
					},
					status: WriteStatus::WRITE_REFUSED,
					reason: MutationStopReason::NONE,
					knowledge,
					refusal: Some(Recorded(cause)),
				},
			);
			(
				toron_core::error::storage_error_class(&error),
				error.to_string(),
			)
		};
		for cause in [Cause::LineageClosed, Cause::GraceElapsed, Cause::Aborted] {
			let (class, text) = said(cause, MutationCommitKnowledge::KNOWN_NOT_COMMITTED);
			assert_eq!(class, "write_conflict", "{cause:?}: {text}");
			assert!(
				text.contains("(place lost: ") && text.contains("Nothing was written."),
				"{cause:?}: {text}"
			);
			let (class, text) = said(cause, MutationCommitKnowledge::INDETERMINATE);
			assert_ne!(class, "write_conflict", "{cause:?}: {text}");
		}
		for cause in [Cause::TableDropped, Cause::CtasAbandoned] {
			let (class, text) = said(cause, MutationCommitKnowledge::KNOWN_NOT_COMMITTED);
			assert_ne!(class, "write_conflict", "{cause:?}: {text}");
		}
	}

	/// Wendelon ADR 0156 D6: a write or DELETE refused because its table's retained schema
	/// generations are unservable surfaces named: its message and its audit class say
	/// `table_schema_unservable`, its source keeps the operation, the write status and the
	/// INDETERMINATE knowledge, and its kind is terminal (never retried).
	#[test]
	fn an_unservable_table_write_is_named_and_terminal() {
		let operation_id = ClientWriteId {
			client_uuid: [0x56; 16],
			sequence_no: 3,
			idempotency_ttl_ms: 1_000,
			_pad: 0,
		};
		let refused = ClientError::MutationStopped {
			operation_id,
			status: WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE,
			reason: MutationStopReason::NONE,
			knowledge: MutationCommitKnowledge::INDETERMINATE,
			refusal: None,
		};
		assert_eq!(
			refused.storage_status_kind(),
			wendelon::integration::compute::StorageStatusKind::TerminalStorageError
		);
		let error = super::map_wendelon_client_error_to_storage(TableId(1), refused);
		assert_eq!(
			toron_core::error::storage_error_class(&error),
			"table_schema_unservable"
		);
		assert!(
			error.to_string().contains("table_schema_unservable"),
			"{error}"
		);
		let Some(ClientError::MutationStopped {
			operation_id: kept,
			status,
			knowledge,
			..
		}) = error
			.source()
			.and_then(|source| source.downcast_ref::<ClientError>())
		else {
			panic!("the source is not the stopped mutation: {error:?}");
		};
		assert_eq!(*kept, operation_id);
		assert_eq!(*status, WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE);
		assert_eq!(*knowledge, MutationCommitKnowledge::INDETERMINATE);
	}
}
