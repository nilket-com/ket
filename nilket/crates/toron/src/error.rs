//! ADR 0769 (ADR 0748 S4-B): core's `error` module lives in toron-core. This module re-exports it.
//! By name: the public items it had here. It keeps the adapter re-exports the core file held before the move (ADR 0765's facade).
pub use toron_core::error::{
	BackendError, BindingError, BudgetExhaustedDetail, CatalogError, ExecutionError, FragmentError,
	FrontendError, RuneDiagnosticSpan, SpillError, StorageError, WireError,
};

// ADR 0763: the distributed error module, QueryError and its three classifiers belong to the
// adapter's query_error module. These re-exports keep every public path.
pub use crate::query_error::distributed;
pub use crate::query_error::distributed::{
	EstablishmentFailure, PartitionMissingReason, RuntimeError, TaskFailureKind,
};
pub use crate::query_error::{QueryError, task_failure_error_class, worker_task_error_class};
