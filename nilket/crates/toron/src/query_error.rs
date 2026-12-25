//! ADR 0763: the distributed error module, QueryError and its worker-task classification,
//! outside toron-core. The core error module re-exports every public name here at its old path.

#[path = "error/distributed.rs"]
pub mod distributed;

use self::distributed::{RuntimeError, TaskFailureKind};
use crate::error::{
	BindingError, CatalogError, ExecutionError, FragmentError, FrontendError, SpillError,
	StorageError, WireError,
};
use thiserror::Error;
use toron_core::error::{
	binding_error_class, catalog_error_class, execution_error_class, frontend_error_class,
	spill_error_class, storage_error_class, wire_error_class,
};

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
		RuntimeError::TaskFailure { kind, .. } => task_failure_error_class(kind),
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
