//! ADR 0769 (ADR 0748 S4-B): core's `binder` module lives in toron-core. This module re-exports it.
//! ADR 0631 removed the built-in Wendelon binding. Use local-only diagnostics or
//! pass an application-provided EvidenceStore to OptimizerRuntimeEvidence::with_store
//! through EvidenceStoreBinding.
pub use toron_core::binder::{
	EvidenceStore, EvidenceStoreBinding, EvidenceStoreError, JoinOrderSoftMarginApplication,
	LocalHashJoinAdmission, OptimizerDecisionLog, OptimizerRuntimeEvidence, PlannerConfig,
	SoftMarginLadderStep, TABLE_WRITE_MAX_ROWS, TargetedLocalHashJoinAdmission, bind,
	bind_with_explain_summary, bind_with_local_join_admissions,
	bind_with_targeted_local_join_admissions, join_schema,
};
