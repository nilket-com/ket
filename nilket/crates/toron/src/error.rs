pub mod distributed;

use crate::distributed::identity::StageId;
use crate::ir::{JoinKind, TableId};
use crate::rune_engine::RuneSandboxViolation;
pub use distributed::{
	EstablishmentFailure, PartitionMissingReason, RuntimeError, TaskFailureKind,
};

use nilket_primitives::schema::PbcRejectCode;
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum BudgetExhaustedDetail {
	#[default]
	None,
	Message(String),
}

impl BudgetExhaustedDetail {
	pub fn message(message: impl Into<String>) -> Self {
		Self::Message(message.into())
	}
}

impl std::fmt::Display for BudgetExhaustedDetail {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::None => Ok(()),
			Self::Message(message) => write!(f, ", detail {message}"),
		}
	}
}

/// The backend error a storage failure carries as its source (ADR 0748's error boundary):
/// the adapter boxes its client error here, and `source()` returns it for downcasting.
pub type BackendError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, Error)]
pub enum StorageError {
	#[error("table not found: {table:?}")]
	TableNotFound { table: TableId },
	#[error("table was already dropped by a different durable operation: {table:?}")]
	TableAlreadyDropped { table: TableId },
	/// Wendelon ADR 0118: storage holds neither the table nor a drop outcome for
	/// it (Wendelon's `TableMissing`). Never a DROP's success: the local binding
	/// is kept.
	#[error("storage holds no table and no drop outcome for {table:?}; the local binding is kept")]
	StorageTableMissing { table: TableId },
	#[error("descriptor evolved for {table_id:?} during query planning/execution")]
	DescriptorEvolved { table_id: TableId },
	#[error("storage operation cancelled")]
	Cancelled,
	#[error("read bound unavailable")]
	ReadBoundUnavailable {
		#[source]
		source: BackendError,
	},
	#[error(
		"table write rejected: {} (0x{:04X})",
		.reject_code.name(),
		.reject_code.0
	)]
	TableWriteRejected {
		reject_code: PbcRejectCode,
		#[source]
		source: BackendError,
	},
	/// Wendelon ADR 0112: a delete refusal is reported as a delete.
	#[error(
		"table delete rejected: {} (0x{:04X})",
		.reject_code.name(),
		.reject_code.0
	)]
	TableDeleteRejected {
		reject_code: PbcRejectCode,
		#[source]
		source: BackendError,
	},
	#[error("invalid PBC program: {message}")]
	InvalidPbcProgram { message: String },
	#[error("storage permission denied")]
	PermissionDenied {
		#[source]
		source: BackendError,
	},
	#[error("storage unavailable")]
	Unavailable {
		#[source]
		source: BackendError,
	},
	#[error("wendelon query failed: {}({})", .status.as_str(), .status.0)]
	QueryFailed {
		status: nilket_primitives::schema::ReadStatus,
		#[source]
		source: BackendError,
	},
	#[error("storage table reference integrity failure: {failure:?}")]
	TableReferenceIntegrity {
		failure: nilket_primitives::client::TableReferenceIntegrityFailure,
		#[source]
		source: BackendError,
	},
	/// DC-268: refused under the ParentDecisions decision authority. Not transient.
	#[error("unsupported under the ParentDecisions decision authority")]
	UnsupportedUnderParentDecisions {
		#[source]
		source: BackendError,
	},
	/// Wendelon ADR 0118 D5: a backup hold blocked the table drop. Transient: retry
	/// after the hold is released. Only NotBegun had no effect; once Fenced, the table
	/// stays fenced and the same DROP completes on retry.
	#[error("{}", backup_hold_message(*progress))]
	BackupHoldActive {
		progress: nilket_primitives::integration::compute::HeldDropProgress,
		#[source]
		source: BackendError,
	},
	#[error("storage client error")]
	Client {
		#[source]
		source: BackendError,
	},
	#[error("storage arrow error: {0}")]
	Arrow(#[from] arrow::error::ArrowError),
	#[error("internal storage error: {message}")]
	Internal { message: String },
}

#[derive(Debug, Error)]
pub enum BindingError {
	#[error(transparent)]
	Catalog(#[from] CatalogError),
	#[error("unknown column: {column}")]
	UnknownColumn { column: String },
	#[error("ambiguous column: {column}")]
	AmbiguousColumn { column: String },
	#[error("ambiguous column reference: {name}")]
	AmbiguousColumnRef { name: String, found_in: Vec<String> },
	#[error("unknown table reference: {qualifier}")]
	UnknownTableRef { qualifier: String },
	#[error("ambiguous table reference: {qualifier}")]
	AmbiguousTableRef {
		qualifier: String,
		found_in: Vec<String>,
	},
	#[error("unknown column {column} in table reference {qualifier}")]
	UnknownColumnInRelation {
		qualifier: String,
		column: String,
		available: Vec<String>,
	},
	#[error("join predicate is not an equality predicate")]
	JoinPredicateNotEqui,
	#[error("join key type mismatch: left {left_type}, right {right_type}")]
	JoinKeyTypeMismatch {
		left_type: String,
		right_type: String,
	},
	#[error("unsupported join key type: {type_name}")]
	JoinKeyTypeUnsupported { type_name: String },
	#[error("computed join keys are not supported")]
	JoinComputedKeyUnsupported,
	#[error("join exchange partition count mismatch: left {left}, right {right}")]
	JoinPartitionCountMismatch { left: u32, right: u32 },
	#[error("join exchange keys do not match join keys")]
	JoinKeyExchangeMismatch,
	#[error("broadcast join build side must be the left published input")]
	BroadcastBuildSidePlacement,
	#[error("broadcast cap exceeded at bind for {dimension}: estimated {estimated}, cap {cap}")]
	BroadcastCapExceededAtBind {
		dimension: String,
		estimated: u64,
		cap: u64,
	},
	#[error("type mismatch: {message}")]
	TypeMismatch { message: String },
	#[error("nominal type mismatch: {left}({physical}) vs {right}({physical})")]
	NominalTypeMismatch {
		left: String,
		right: String,
		physical: String,
	},
	#[error("experimental kernel is not enabled: {kernel}")]
	ExperimentalKernel { kernel: &'static str },
	#[error("unresolved table: {table}")]
	UnresolvedTable { table: String },
	#[error("unsupported expression: {message}")]
	UnsupportedExpression { message: String },
}

#[derive(Debug, Error)]
pub enum CatalogError {
	#[error("table not found: {table}")]
	TableNotFound { table: String },
	#[error("schema not found: {schema}")]
	SchemaNotFound { schema: String },
	#[error("table already exists: {table}")]
	TableAlreadyExists { table: String },
	#[error("logical type not found: {name}")]
	LogicalTypeNotFound { name: String },
	#[error("existing table schema does not match CREATE TABLE IF NOT EXISTS: {table}")]
	SchemaMismatch { table: String },
	#[error("catalog admin operation unavailable: {message}")]
	AdminUnavailable { message: String },
	#[error("catalog admin operation failed: {message}")]
	AdminFailed { message: String },
	#[error("catalog resource exhausted: {message}")]
	ResourceExhausted { message: String },
	#[error("fingerprint resolution failed: {message}")]
	FingerprintResolution { message: String },
	/// Wendelon ADR 0120: the storage authority runs ParentDecisions and refused
	/// the Today CTAS saga, typed and before any proposal: the statement takes the
	/// decision chain. The only answer that selects that path.
	#[error("the storage authority runs ParentDecisions; CTAS uses its decision chain")]
	CtasUnderParentDecisions,
	#[error(transparent)]
	Storage(#[from] StorageError),
}

#[derive(Debug, Error)]
pub enum FrontendError {
	#[error("SQL parse failed: {message}")]
	SqlParse { message: String },
	#[error("Rune compile failed: {message}")]
	RuneCompile {
		message: String,
		span: Option<RuneDiagnosticSpan>,
	},
	#[error("Rune runtime failed: {message}")]
	RuneRuntime {
		message: String,
		span: Option<RuneDiagnosticSpan>,
	},
	#[error("Rune sandbox violation: {message}")]
	RuneSandbox {
		kind: RuneSandboxViolation,
		message: String,
	},
	#[error("unsupported frontend construct: {message}")]
	Unsupported { message: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuneDiagnosticSpan {
	pub start: u32,
	pub end: u32,
}

#[derive(Debug, Error)]
pub enum ExecutionError {
	#[error(transparent)]
	Storage(#[from] StorageError),
	#[error("compute error: {0}")]
	Compute(#[from] arrow::error::ArrowError),
	#[error(transparent)]
	Binding(#[from] BindingError),
	#[error("not implemented: {feature}")]
	NotImplemented { feature: &'static str },
	#[error("column not found: {name}")]
	ColumnNotFound { name: String },
	#[error("invalid expression: {message}")]
	InvalidExpression { message: String },
	#[error("kernel error: {message}")]
	Kernel { message: String },
	#[error(
		"budget exhausted: {dimension:?}, producer {producer}, requested {requested:?}, available {available:?}{detail}"
	)]
	BudgetExhausted {
		dimension: crate::distributed::budget::BudgetDimension,
		producer: &'static str,
		requested: crate::distributed::budget::ByteCount,
		available: crate::distributed::budget::ByteCount,
		detail: BudgetExhaustedDetail,
	},
	#[error(
		"tenant concurrency exhausted: tenant {tenant_id:?}, requested {requested}, available {available}"
	)]
	ConcurrencyExhausted {
		tenant_id: crate::storage::TenantId,
		requested: u32,
		available: u32,
	},
}

#[derive(Debug, Error)]
pub enum WireError {
	#[error("wire decode failed: {0}")]
	Decode(#[from] postcard::Error),
	#[error("wire frame is too large to address: {payload_len} bytes")]
	FrameTooLarge { payload_len: usize },
}

#[derive(Debug, Error)]
pub enum SpillError {
	#[error("spill random generation failed during {operation}: {message}")]
	Random {
		operation: &'static str,
		message: String,
	},
	#[error("spill encryption failed during {operation}: {message}")]
	Crypto {
		operation: &'static str,
		message: String,
	},
	#[error("spill id not found: {id}")]
	MissingSpill { id: u64 },
	#[error("spill file is empty: {id}")]
	EmptySpill { id: u64 },
	#[error("spill IO error: {0}")]
	Io(#[from] std::io::Error),
	#[error("spill arrow error: {0}")]
	Arrow(#[from] arrow::error::ArrowError),
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum FragmentError {
	#[error("exchange partition count must be greater than zero")]
	ZeroPartitionCount,
	#[error("only one exchange boundary is supported in the seed fragmenter; observed {count}")]
	MultipleExchangeBoundaries { count: usize },
	#[error("exchange input has no scan metadata to anchor a shuffle-input scan")]
	MissingScanMetadata,
	#[error("join input must terminate in an explicit exchange")]
	JoinInputNotExchanged,
	#[error(
		"aggregate above a fragmented join is not partition-decomposable at the join boundary; {group_key_count} group key roots"
	)]
	JoinConsumerAggregateNotDecomposable { group_key_count: usize },
	#[error("global sort barriers inside join inputs are not supported")]
	SortBarrierInsideJoinInput,
	#[error("broadcast strategy is only supported for INNER joins; observed {kind:?}")]
	BroadcastNonInner { kind: JoinKind },
	#[error("broadcast build input must terminate in a single-partition exchange")]
	BroadcastBuildNotPublished,
	#[error("broadcast probe must be scan-linear or a left-deep broadcast star")]
	BroadcastProbeNotStarLinear,
	#[error("CREATE TABLE is a coordinator-only catalog operation")]
	CreateTableNotFragmentable,
	#[error("DROP TABLE is a coordinator-only catalog operation")]
	DropTableNotFragmentable,
	#[error("DELETE is a coordinator-only data-plane operation")]
	DeleteNotFragmentable,
	#[error("UPDATE is a coordinator-only data-plane operation")]
	UpdateNotFragmentable,
	#[error("INSERT is a coordinator-only data-plane operation")]
	InsertNotFragmentable,
	#[error("INSERT INTO ... SELECT is a coordinator-only data-plane operation")]
	InsertSelectNotFragmentable,
	#[error("CREATE TABLE AS SELECT is a coordinator-only data-plane operation")]
	CreateTableAsSelectNotFragmentable,
	#[error("fragment id namespace {namespace} exceeds the stage/exchange id range")]
	FragmentIdNamespaceOverflow { namespace: u32 },
	#[error(
		"live shuffle producer stage {producer_stage:?} cannot be drained concurrently by consumer stage {consumer_stage:?}"
	)]
	UndrainableLiveShuffle {
		producer_stage: StageId,
		consumer_stage: Option<StageId>,
	},
	#[error(
		"live shuffle producer stage {producer_stage:?} cannot be drained by consumer stage {consumer_stage:?}: the component needs {residency_requirement} concurrently resident tasks but admission allows {max_in_flight_tasks}"
	)]
	LiveComponentExceedsAdmission {
		producer_stage: StageId,
		consumer_stage: Option<StageId>,
		residency_requirement: usize,
		max_in_flight_tasks: usize,
	},
}

#[derive(Debug, Error)]
pub enum QueryError {
	#[error(transparent)]
	Fragment(#[from] FragmentError),
	#[error(transparent)]
	Execution(#[from] ExecutionError),
	#[error(transparent)]
	Storage(#[from] StorageError),
	#[error(transparent)]
	Binding(#[from] BindingError),
	#[error(transparent)]
	Catalog(#[from] CatalogError),
	#[error(transparent)]
	Frontend(#[from] FrontendError),
	#[error(transparent)]
	Wire(#[from] WireError),
	#[error(transparent)]
	Spill(#[from] SpillError),
	#[error(transparent)]
	Runtime(#[from] RuntimeError),
	#[error("query IO error: {0}")]
	Io(#[from] std::io::Error),
	#[error("query arrow error: {0}")]
	Arrow(#[from] arrow::error::ArrowError),
	#[error("remote worker error: {message}")]
	Remote { message: String },
	#[error("unexpected message: expected {expected}")]
	UnexpectedMessage { expected: &'static str },
	#[error("schema changed repeatedly during query admission/execution")]
	SchemaInstability,
	#[error("internal query error: {message}")]
	Internal { message: String },
}

pub fn worker_task_error_class(error: &QueryError) -> &'static str {
	match error {
		QueryError::Fragment(_) => "fragment",
		QueryError::Execution(error) => execution_error_class(error),
		QueryError::Storage(error) => storage_error_class(error),
		QueryError::Binding(error) => binding_error_class(error),
		QueryError::Catalog(error) => catalog_error_class(error),
		QueryError::Frontend(error) => frontend_error_class(error),
		QueryError::Wire(error) => wire_error_class(error),
		QueryError::Spill(error) => spill_error_class(error),
		QueryError::Runtime(error) => runtime_error_class(error),
		QueryError::Io(_) => "io",
		QueryError::Arrow(_) => "arrow",
		QueryError::Remote { .. } => "remote_worker",
		QueryError::UnexpectedMessage { .. } => "unexpected_message",
		QueryError::SchemaInstability => "schema_instability",
		QueryError::Internal { .. } => "internal",
	}
}

fn runtime_error_class(error: &RuntimeError) -> &'static str {
	match error {
		RuntimeError::ProtocolMismatch { .. } => "protocol_mismatch",
		RuntimeError::PartitionStoreMismatch { .. } => "partition_store_mismatch",
		RuntimeError::TaskFailure { kind } => task_failure_error_class(kind),
		RuntimeError::QueryLeaseIgnored { .. } => "query_lease_ignored",
	}
}

pub fn task_failure_error_class(kind: &TaskFailureKind) -> &'static str {
	match kind {
		TaskFailureKind::ProtocolMismatch => "protocol_mismatch",
		TaskFailureKind::DescriptorEvolved { .. } => "descriptor_evolved",
		TaskFailureKind::WorkerLost { .. } => "worker_lost",
		TaskFailureKind::TaskFailed { .. } => "task_failed",
		TaskFailureKind::BudgetExhausted { .. } => "budget_exhausted",
		TaskFailureKind::Cancelled => "cancelled",
		TaskFailureKind::QueryLeaseMissing => "query_lease_missing",
		TaskFailureKind::QueryLeaseExpired => "query_lease_expired",
		TaskFailureKind::Internal { .. } => "internal",
		TaskFailureKind::ProducerUnreachable { .. } => "producer_unreachable",
		TaskFailureKind::PeerRefused { .. } => "establishment_refused",
	}
}

fn execution_error_class(error: &ExecutionError) -> &'static str {
	match error {
		ExecutionError::Storage(error) => storage_error_class(error),
		ExecutionError::Compute(_) => "compute",
		ExecutionError::Binding(error) => binding_error_class(error),
		ExecutionError::NotImplemented { .. } => "not_implemented",
		ExecutionError::ColumnNotFound { .. } => "column_not_found",
		ExecutionError::InvalidExpression { .. } => "invalid_expression",
		ExecutionError::Kernel { .. } => "kernel",
		ExecutionError::BudgetExhausted { .. } => "budget_exhausted",
		ExecutionError::ConcurrencyExhausted { .. } => "concurrency_exhausted",
	}
}

fn storage_error_class(error: &StorageError) -> &'static str {
	match error {
		StorageError::TableNotFound { .. } => "table_not_found",
		StorageError::TableAlreadyDropped { .. } => "table_already_dropped",
		StorageError::DescriptorEvolved { .. } => "descriptor_evolved",
		StorageError::Cancelled => "cancelled",
		StorageError::ReadBoundUnavailable { .. } => "read_bound_unavailable",
		StorageError::TableWriteRejected { .. } => "table_write_rejected",
		StorageError::TableDeleteRejected { .. } => "table_delete_rejected",
		StorageError::InvalidPbcProgram { .. } => "invalid_pbc_program",
		StorageError::PermissionDenied { .. } => "permission_denied",
		StorageError::Unavailable { .. } => "storage_unavailable",
		// One rendering for audit and SQL alike: the server's own status name.
		StorageError::QueryFailed { status, .. } => status.as_str(),
		StorageError::TableReferenceIntegrity { .. } => "table_reference_integrity",
		StorageError::Client { .. } => "storage_client",
		StorageError::UnsupportedUnderParentDecisions { .. } => {
			"unsupported_under_parent_decisions"
		}
		StorageError::BackupHoldActive { .. } => "backup_hold_active",
		StorageError::StorageTableMissing { .. } => "storage_table_missing",
		StorageError::Arrow(_) => "arrow",
		StorageError::Internal { .. } => "internal",
	}
}

fn binding_error_class(error: &BindingError) -> &'static str {
	match error {
		BindingError::Catalog(error) => catalog_error_class(error),
		BindingError::UnknownColumn { .. } => "unknown_column",
		BindingError::AmbiguousColumn { .. } | BindingError::AmbiguousColumnRef { .. } => {
			"ambiguous_column"
		}
		BindingError::UnknownTableRef { .. } => "unknown_table_ref",
		BindingError::AmbiguousTableRef { .. } => "ambiguous_table_ref",
		BindingError::UnknownColumnInRelation { .. } => "unknown_column_in_relation",
		BindingError::JoinPredicateNotEqui => "join_predicate_not_equi",
		BindingError::JoinKeyTypeMismatch { .. } => "join_key_type_mismatch",
		BindingError::JoinKeyTypeUnsupported { .. } => "join_key_type_unsupported",
		BindingError::JoinComputedKeyUnsupported => "join_computed_key_unsupported",
		BindingError::JoinPartitionCountMismatch { .. } => "join_partition_count_mismatch",
		BindingError::JoinKeyExchangeMismatch => "join_key_exchange_mismatch",
		BindingError::BroadcastBuildSidePlacement => "broadcast_build_side_placement",
		BindingError::BroadcastCapExceededAtBind { .. } => "broadcast_cap_exceeded",
		BindingError::TypeMismatch { .. } => "type_mismatch",
		BindingError::NominalTypeMismatch { .. } => "nominal_type_mismatch",
		BindingError::ExperimentalKernel { .. } => "experimental_kernel",
		BindingError::UnresolvedTable { .. } => "unresolved_table",
		BindingError::UnsupportedExpression { .. } => "unsupported_expression",
	}
}

fn catalog_error_class(error: &CatalogError) -> &'static str {
	match error {
		CatalogError::TableNotFound { .. } => "table_not_found",
		CatalogError::SchemaNotFound { .. } => "schema_not_found",
		CatalogError::TableAlreadyExists { .. } => "table_already_exists",
		CatalogError::LogicalTypeNotFound { .. } => "logical_type_not_found",
		CatalogError::SchemaMismatch { .. } => "schema_mismatch",
		CatalogError::AdminUnavailable { .. } => "admin_unavailable",
		CatalogError::AdminFailed { .. } => "admin_failed",
		CatalogError::ResourceExhausted { .. } => "resource_exhausted",
		CatalogError::FingerprintResolution { .. } => "fingerprint_resolution",
		CatalogError::CtasUnderParentDecisions => "ctas_under_parent_decisions",
		CatalogError::Storage(error) => storage_error_class(error),
	}
}

fn frontend_error_class(error: &FrontendError) -> &'static str {
	match error {
		FrontendError::SqlParse { .. } => "sql_parse",
		FrontendError::RuneCompile { .. } => "rune_compile",
		FrontendError::RuneRuntime { .. } => "rune_runtime",
		FrontendError::RuneSandbox { .. } => "rune_sandbox",
		FrontendError::Unsupported { .. } => "unsupported_frontend",
	}
}

fn wire_error_class(error: &WireError) -> &'static str {
	match error {
		WireError::Decode(_) => "wire_decode",
		WireError::FrameTooLarge { .. } => "wire_frame_too_large",
	}
}

fn spill_error_class(error: &SpillError) -> &'static str {
	match error {
		SpillError::Random { .. } => "spill_random",
		SpillError::Crypto { .. } => "spill_crypto",
		SpillError::MissingSpill { .. } => "missing_spill",
		SpillError::EmptySpill { .. } => "empty_spill",
		SpillError::Io(_) => "spill_io",
		SpillError::Arrow(_) => "spill_arrow",
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::path::{Path, PathBuf};

	#[test]
	fn binding_error_experimental_kernel_is_constructible() {
		// `LinearRegress` is the gate's sole remaining member after ADR 549
		// graduated `TIME_BUCKET`; naming a graduated kernel here would document a
		// refusal that no longer happens.
		let err = BindingError::ExperimentalKernel {
			kernel: "LinearRegress",
		};

		assert!(err.to_string().contains("LinearRegress"));
	}

	#[test]
	fn architecture_guard_no_public_result_string_boundaries() {
		let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
		let mut files = Vec::new();
		collect_rs_files(&manifest_dir.join("src"), &mut files);

		let result_marker = ["Result", "<"].concat();
		let string_marker = ["String", ">"].concat();
		let mut offenders = Vec::new();

		for file in files {
			let source = std::fs::read_to_string(&file).expect("read source file");
			for (line_idx, line) in source.lines().enumerate() {
				if line.contains("pub ")
					&& line.contains(&result_marker)
					&& line.contains(&string_marker)
				{
					offenders.push(format!(
						"{}:{}: {}",
						file.strip_prefix(&manifest_dir).unwrap_or(&file).display(),
						line_idx + 1,
						line.trim()
					));
				}
			}
		}

		assert!(
			offenders.is_empty(),
			"public Result<_, String> boundaries found:\n{}",
			offenders.join("\n")
		);
	}

	#[test]
	fn architecture_guard_no_record_batch_name_lookup() {
		let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
		let mut files = Vec::new();
		collect_rs_files(&manifest_dir.join("src"), &mut files);

		let forbidden = ["column", "_by_", "name"].concat();
		let mut offenders = Vec::new();

		for file in files {
			let source = std::fs::read_to_string(&file).expect("read source file");
			for (line_idx, line) in source.lines().enumerate() {
				if line.contains(&forbidden) {
					offenders.push(format!(
						"{}:{}: {}",
						file.strip_prefix(&manifest_dir).unwrap_or(&file).display(),
						line_idx + 1,
						line.trim()
					));
				}
			}
		}

		assert!(
			offenders.is_empty(),
			"RecordBatch column-name runtime lookups found:\n{}",
			offenders.join("\n")
		);
	}

	#[test]
	fn architecture_guard_scan_request_requires_descriptor_pin() {
		let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
		let source = std::fs::read_to_string(manifest_dir.join("src/storage.rs"))
			.expect("read storage source");
		let scan_request = source
			.split_once("pub struct ScanRequest {")
			.and_then(|(_, rest)| rest.split_once("\n}"))
			.map(|(body, _)| body)
			.expect("ScanRequest source body");

		assert!(scan_request.contains("pub table_object_id: TableObjectId,"));
		assert!(
			scan_request
				.contains("pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,")
		);
		assert!(!scan_request.contains("table_object_id: Option<"));
		assert!(!scan_request.contains("physical_descriptor_fingerprint: Option<"));
	}

	#[test]
	fn architecture_guard_scan_stream_collection_localized() {
		let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
		let mut files = Vec::new();
		collect_rs_files(&manifest_dir.join("src"), &mut files);
		let mut offenders = Vec::new();
		let try_collect_marker = ["try", "_", "collect"].concat();
		let scan_stream_collect_marker = ["ScanStream", "::", "collect"].concat();
		let batches_collect_marker = [".batches", ".", "collect"].concat();

		for file in files {
			let relative = file.strip_prefix(&manifest_dir).unwrap_or(&file);
			if relative == Path::new("src/error.rs") {
				continue;
			}
			let source = std::fs::read_to_string(&file).expect("read source file");
			for (line_idx, line) in source.lines().enumerate() {
				let stream_collection = line.contains(&try_collect_marker)
					|| line.contains(&scan_stream_collect_marker)
					|| line.contains(&batches_collect_marker);
				if stream_collection && relative != Path::new("src/scan_metering.rs") {
					offenders.push(format!(
						"{}:{}: {}",
						relative.display(),
						line_idx + 1,
						line.trim()
					));
				}
			}
		}

		assert!(
			offenders.is_empty(),
			"ScanStream collection outside scan_metering:\n{}",
			offenders.join("\n")
		);
		// ADR 0758: the one collection site is scan_metering::materialize_scan_stream, which the
		// executor and the coordinator both call. It moved there from coordinator.rs.
		let metering = std::fs::read_to_string(manifest_dir.join("src/scan_metering.rs"))
			.expect("read scan_metering source");
		assert_eq!(
			metering
				.lines()
				.filter(|line| {
					line.contains(&try_collect_marker)
						|| line.contains(&scan_stream_collect_marker)
						|| line.contains(&batches_collect_marker)
				})
				.count(),
			1
		);
	}

	fn collect_rs_files(dir: &Path, files: &mut Vec<PathBuf>) {
		for entry in std::fs::read_dir(dir).expect("read source directory") {
			let entry = entry.expect("source directory entry");
			let path = entry.path();
			if path.is_dir() {
				collect_rs_files(&path, files);
			} else if path.extension().is_some_and(|ext| ext == "rs") {
				files.push(path);
			}
		}
	}
}

/// Wendelon ADR 0118 D5: a hold-blocked DROP's message, by its progress. Only a
/// drop that had not begun is described as having had no effect.
fn backup_hold_message(
	progress: nilket_primitives::integration::compute::HeldDropProgress,
) -> &'static str {
	match progress {
		nilket_primitives::integration::compute::HeldDropProgress::NotBegun => {
			"a backup hold blocks the table drop before it began; it had no effect: retry after the \
			 hold is released"
		}
		nilket_primitives::integration::compute::HeldDropProgress::Fenced => {
			"a backup hold blocks the table drop after it was prepared; the table stays fenced: retry \
			 the same DROP after the hold is released to complete it"
		}
	}
}

/// Errors that other modules' tests need but cannot spell: architecture rules keep some identifiers
/// out of those modules' source text.
#[cfg(test)]
pub(crate) mod test_errors {
	use super::StorageError;
	use wendelon_client::ClientError;

	/// The permission-denied storage error, with the one client error that maps to it.
	pub(crate) fn permission_denied() -> StorageError {
		StorageError::PermissionDenied {
			source: Box::new(ClientError::AuthorizationFailed),
		}
	}
}
