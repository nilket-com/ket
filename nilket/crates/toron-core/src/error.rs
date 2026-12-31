use crate::distributed::identity::StageId;
use crate::ir::{JoinKind, TableId};
use crate::rune_engine::RuneSandboxViolation;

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
	#[error(
		"write_conflict ({0}). Nothing was written. The statement may be sent again with a new operation id."
	)]
	WriteConflict(crate::storage::WriteConflictCause),
	#[error("operation_recorded: {0}")]
	OperationRecorded(String),
	#[error("the table changed while the statement ran")]
	UpdateTableChanged,
	#[error("statement timeout: mutation outcome unresolved. Resolve the original operation id.")]
	MutationTimeout,
	#[error("mutation outcome unknown. Resolve the original operation id.")]
	MutationUnknown,
	/// The first barrier of an UPDATE gave no usable answer. Nothing was read or sent, but the
	/// caller may have used the operation id before.
	#[error(
		"the UPDATE did not begin: storage did not confirm the state of its operation. This attempt sent no write. If this operation id was used before, resolve that operation; otherwise the statement may be sent again."
	)]
	UpdateNotBegun,
	/// The same, at the statement's deadline.
	#[error(
		"statement timeout: the UPDATE did not begin: storage did not confirm the state of its operation. This attempt sent no write. If this operation id was used before, resolve that operation; otherwise the statement may be sent again."
	)]
	UpdateNotBegunInTime,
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

pub fn execution_error_class(error: &ExecutionError) -> &'static str {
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

pub fn storage_error_class(error: &StorageError) -> &'static str {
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
		StorageError::WriteConflict(_) => "write_conflict",
		StorageError::OperationRecorded(_) => "operation_recorded",
		StorageError::UpdateTableChanged => "update_table_changed",
		StorageError::MutationTimeout => "mutation_timeout",
		StorageError::MutationUnknown => "mutation_unknown",
		StorageError::UpdateNotBegun => "update_not_begun",
		StorageError::UpdateNotBegunInTime => "update_not_begun_in_time",
		StorageError::Internal { .. } => "internal",
	}
}

pub fn binding_error_class(error: &BindingError) -> &'static str {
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

pub fn catalog_error_class(error: &CatalogError) -> &'static str {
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

pub fn frontend_error_class(error: &FrontendError) -> &'static str {
	match error {
		FrontendError::SqlParse { .. } => "sql_parse",
		FrontendError::RuneCompile { .. } => "rune_compile",
		FrontendError::RuneRuntime { .. } => "rune_runtime",
		FrontendError::RuneSandbox { .. } => "rune_sandbox",
		FrontendError::Unsupported { .. } => "unsupported_frontend",
	}
}

pub fn wire_error_class(error: &WireError) -> &'static str {
	match error {
		WireError::Decode(_) => "wire_decode",
		WireError::FrameTooLarge { .. } => "wire_frame_too_large",
	}
}

pub fn spill_error_class(error: &SpillError) -> &'static str {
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
