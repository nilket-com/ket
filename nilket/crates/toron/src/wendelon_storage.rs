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
	DropTableStorageOutcome, DropTableStorageRequest, MutationResolution, ResolvedMutationOutcome,
	RowIdentityProjection, ScanOrigin, ScanRequest, ScanStream, StorageAdmin, StorageDeleteRows,
	StorageScan, StorageWrite, TenantId, WriteOutcome, WriteRequest,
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

/// Everything the caller's `ScanRequest` decides about the Wendelon table query, in one
/// pure mapping. The caller deadline crosses here (ADR 541): dropping it silently
/// re-creates the unbounded-total defect, so the mapping is unit-tested field by field.
fn wendelon_table_query_options(request: &ScanRequest) -> wendelon_client::TableQueryOptions {
	let mut options = wendelon_client::TableQueryOptions {
		trace_context: wendelon_table_query_trace_context(request),
		deadline: request.deadline,
		..wendelon_client::TableQueryOptions::default()
	};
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
	options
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

		let options = wendelon_table_query_options(&request);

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

#[async_trait::async_trait]
impl StorageWrite for WendelonStorageWrite {
	async fn write(&self, request: WriteRequest) -> Result<WriteOutcome, StorageError> {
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
				status,
				reason,
				knowledge,
				delete_counts,
				..
			} => ResolvedMutationOutcome {
				resolution: MutationResolution::Present,
				write_status: status.0,
				stop_reason: reason.0,
				commit_knowledge: knowledge.0,
				delete_counts,
			},
			wendelon_client::ResolvedMutationOutcome::Expired { .. } => ResolvedMutationOutcome {
				resolution: MutationResolution::Expired,
				write_status: nilket_primitives::schema::WriteStatus::WRITE_OPERATION_EXPIRED.0,
				stop_reason: wendelon::schema::MutationStopReason::NONE.0,
				commit_knowledge: wendelon::schema::MutationCommitKnowledge::UNSPECIFIED.0,
				delete_counts: None,
			},
			wendelon_client::ResolvedMutationOutcome::Unknown { .. } => ResolvedMutationOutcome {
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

		let tenant_id = nilket_primitives::schema::TenantId::new(request.tenant_id.0);
		let receipt = self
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
			.map_err(|error| map_wendelon_client_error_to_storage(request.table_id, error))?;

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
	fn adr541_caller_deadline_crosses_to_wendelon_options() {
		let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
		let mut request = table_scan_request(RowIdentityProjection::None);
		request.deadline = Some(deadline);

		let options = wendelon_table_query_options(&request);

		assert_eq!(options.deadline, Some(deadline));
	}

	#[test]
	fn adr541_absent_caller_deadline_stays_absent() {
		let request = table_scan_request(RowIdentityProjection::None);

		let options = wendelon_table_query_options(&request);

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
		ScanRequest {
			session_id: SessionId(1),
			query_id: QueryId::from_u128(2),
			tenant_id: TenantId(3),
			table_id: TableId(4),
			table_object_id: TableObjectId::new([5; 16]),
			physical_descriptor_fingerprint: fingerprint([7; 32]),
			read_bound: HlcBound(0),
			projected_columns: None,
			pbc_predicate: None,
			runtime_filter: None,
			row_identity,
			profile_hint: None,
			trace_context: None,
			morsel: None,
			row_limit: None,
			downstream_cancellation: None,
			deadline: None,
		}
	}

	fn test_request(runtime_filter: Option<RuntimeFilterDescriptor>) -> ScanRequest {
		ScanRequest {
			session_id: SessionId(1),
			query_id: QueryId::from_u128(2),
			tenant_id: TenantId(3),
			table_id: TableId(4),
			table_object_id: TableObjectId::new([5; 16]),
			physical_descriptor_fingerprint: fingerprint([7; 32]),
			read_bound: HlcBound(0),
			projected_columns: Some(vec![ColumnOrdinal(1)]),
			pbc_predicate: None,
			runtime_filter,
			row_identity: RowIdentityProjection::None,
			profile_hint: None,
			trace_context: None,
			morsel: Some((MorselId(1), 2)),
			row_limit: None,
			downstream_cancellation: None,
			deadline: None,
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
