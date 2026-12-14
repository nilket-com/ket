//! ADR 0769 (ADR 0748 S4-B): core's `binder` module lives in toron-core. This module re-exports it.
//! By name: the public items it had here. It keeps the adapter re-exports the core file held before the move (ADR 0765's facade).
pub use toron_core::binder::{
	EvidenceStore, EvidenceStoreBinding, EvidenceStoreError, JoinOrderSoftMarginApplication,
	LocalHashJoinAdmission, OptimizerDecisionLog, OptimizerRuntimeEvidence, PlannerConfig,
	SoftMarginLadderStep, TABLE_WRITE_MAX_ROWS, TargetedLocalHashJoinAdmission, bind,
	bind_with_explain_summary, bind_with_local_join_admissions,
	bind_with_targeted_local_join_admissions, join_schema,
};

pub use crate::wendelon_evidence_store::DurableEvidenceBinding;
