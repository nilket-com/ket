//! ADR 0766: the adapter's wiring into core, not toron-core API.
//!
//! The adapter calls 13 crate-private core methods and fills MockCatalog's state through the CTAS capability.
//! Widening those methods would make them part of the public owners toron exports, so each one is reached
//! here through a free function that delegates to the unchanged method. MockCatalog's state is defined here
//! for the same reason. At S4-B toron-core declares this module `#[doc(hidden)] pub` and toron does not
//! re-export it, so no toron path reaches it. Nothing here carries a stability promise.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;

use crate::binder::{
	OptimizerDecisionKind, OptimizerEvidenceStatusSnapshot, OptimizerRuntimeEvidence,
	OptimizerRuntimeVerdictClass, OptimizerRuntimeVerdictKey, OptimizerRuntimeVerdictProvenance,
};
use crate::catalog::{MockCatalog, TableBinding, TableRef, TableRowIdentity};
use crate::error::{CatalogError, ExecutionError, StorageError};
use crate::exec::{ExecutionContext, Executor, StatementClock};
use crate::ir::{BoundExprProgram, CreateTableRowIdentity, LogicalTypeRegistry, TableId};
use crate::scan_metering::MeteredScanStream;
use crate::storage::{ScanRequest, ScanStream, StorageScan, TenantId};

/// ADR 0756: MockCatalog's state behind its one lock. The CTAS capability (ctas_catalog.rs) reaches it only
/// through `with_extension_mut` and `with_extension` below. ADR 0766 moved it here from catalog.rs.
pub struct MockCatalogInner {
	pub by_ref: HashMap<(TenantId, TableRef), TableId>,
	pub by_id: HashMap<(TenantId, TableId), TableBinding>,
	pub descriptors: HashMap<(TenantId, TableId), nilket_primitives::schema::TableSchemaDescriptor>,
	pub provisional: HashMap<
		(TenantId, TableId),
		(
			TableBinding,
			nilket_primitives::schema::TableSchemaDescriptor,
		),
	>,
	/// ADR 0756: one opaque extension value, so a closure handed the core state cannot reach it. CTAS keeps
	/// its sagas here. ADR 0766: crate-visible so catalog.rs's MockCatalog methods reach it; toron-core's
	/// `pub(crate)` hides it from the adapter at S4-B, and core_boundary.rs's extension guard does until then.
	pub(crate) extension: Option<Box<dyn Any + Send + Sync>>,
	pub materialization_certificates:
		HashMap<(TenantId, nilket_primitives::schema::TableObjectId), Vec<u8>>,
	pub logical_types: HashMap<TenantId, LogicalTypeRegistry>,
	pub next_table_id: u64,
}

/// Delegates to `Executor::filter_batches_with_bound_predicate`.
pub fn filter_batches_with_bound_predicate(
	executor: &Executor,
	predicate: &BoundExprProgram,
	batches: Vec<RecordBatch>,
	context: &'static str,
) -> Result<Vec<RecordBatch>, ExecutionError> {
	executor.filter_batches_with_bound_predicate(predicate, batches, context)
}

/// Delegates to `Executor::open_scan`.
pub async fn open_scan(
	executor: &Executor,
	req: ScanRequest,
) -> Result<MeteredScanStream, StorageError> {
	executor.open_scan(req).await
}

/// Delegates to `Executor::storage_arc`.
pub fn storage_arc(executor: &Executor) -> Arc<dyn StorageScan> {
	executor.storage_arc()
}

/// Delegates to `ExecutionContext::for_statement_with_clock`.
pub fn for_statement_with_clock(
	context: &ExecutionContext,
	clock: &dyn StatementClock,
) -> ExecutionContext {
	context.for_statement_with_clock(clock)
}

/// Delegates to `MeteredScanStream::unmetered`.
pub fn unmetered(stream: ScanStream) -> MeteredScanStream {
	MeteredScanStream::unmetered(stream)
}

/// Delegates to `OptimizerRuntimeEvidence::record_verdict`.
pub fn record_verdict(
	evidence: &OptimizerRuntimeEvidence,
	kind: OptimizerDecisionKind,
	verdict: OptimizerRuntimeVerdictClass,
	provenance: OptimizerRuntimeVerdictProvenance,
) -> Vec<OptimizerRuntimeVerdictKey> {
	evidence.record_verdict(kind, verdict, provenance)
}

/// Delegates to `OptimizerRuntimeEvidence::status_snapshot`.
pub fn status_snapshot(evidence: &OptimizerRuntimeEvidence) -> OptimizerEvidenceStatusSnapshot {
	evidence.status_snapshot()
}

/// Delegates to `OptimizerRuntimeEvidence::flush_keys`.
pub async fn flush_keys(
	evidence: &OptimizerRuntimeEvidence,
	keys: impl IntoIterator<Item = OptimizerRuntimeVerdictKey>,
) {
	evidence.flush_keys(keys).await
}

/// Delegates to `TableRowIdentity::matches_create_identity`.
pub fn matches_create_identity(
	identity: &TableRowIdentity,
	row_identity: &CreateTableRowIdentity,
) -> bool {
	identity.matches_create_identity(row_identity)
}

/// Delegates to `MockCatalog::tenant_id`.
pub fn tenant_id(catalog: &MockCatalog) -> TenantId {
	catalog.tenant_id()
}

/// Delegates to `MockCatalog::with_tenant`.
pub fn with_tenant(catalog: &MockCatalog, tenant_id: TenantId) -> MockCatalog {
	catalog.with_tenant(tenant_id)
}

/// Delegates to `MockCatalog::with_extension_mut`.
pub fn with_extension_mut<S: Any + Send + Sync + Default, R>(
	catalog: &MockCatalog,
	f: impl FnOnce(&mut MockCatalogInner, &mut S) -> R,
) -> Result<R, CatalogError> {
	catalog.with_extension_mut::<S, R>(f)
}

/// Delegates to `MockCatalog::with_extension`.
pub fn with_extension<S: Any + Send + Sync, R>(
	catalog: &MockCatalog,
	f: impl FnOnce(&MockCatalogInner, Option<&S>) -> R,
) -> Result<R, CatalogError> {
	catalog.with_extension::<S, R>(f)
}
