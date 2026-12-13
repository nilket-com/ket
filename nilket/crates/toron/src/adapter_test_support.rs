//! The adapter test-support facade (ADR 0760 H1, extended by ADR 0761 and ADR 0767). Only adapter tests use it. It
//! exists for tests and under the dev-only `adapter-test-support` feature, which no normal dependency enables. It is
//! not toron or toron-core API and carries no stability promise. It re-exports an explicit list from
//! binder/test_helpers.rs; binder/tests.rs and runtime_evidence's tests stay `cfg(test)`.

pub use crate::binder::test_helpers::{
	OptimizerDecisionKind, OptimizerDecisionOutcome, OptimizerEvidenceMode, OptimizerEvidenceState,
	OptimizerProbeLinearityConsumer, OptimizerRuntimeVerdictClass, OptimizerRuntimeVerdictKey,
	OptimizerRuntimeVerdictProvenance, ProbeLinearityFence,
	assert_co_hot_parent_hashes_without_estimated_broadcast,
	assert_estimates_cover_encoded_payload,
	assert_multi_key_group_hot_cold_binds_without_estimated_broadcast,
	assert_multi_key_group_ndv_binds_without_estimated_broadcast,
	assert_multi_key_group_top_k_binds_without_estimated_broadcast,
	assert_plan_mixes_broadcast_and_hash,
	assert_range_disjoint_child_join_binds_parent_as_estimated_broadcast,
	assert_range_distribution_binds_without_estimated_broadcast,
	assert_range_skew_binds_as_estimated_broadcast,
	assert_skewed_hot_key_binds_as_estimated_broadcast,
	assert_skewed_hot_key_binds_without_estimated_broadcast,
	assert_stale_uniform_parent_binds_as_left_estimated_broadcast, auto_broadcast_config,
	decision_flush_write_key_conflict_drops_without_merging, execute_star_order_query,
	expired_flush_write_id_drops_ambiguous_and_degrades, field_names,
	invalid_flush_write_identity_drops_through_the_ambiguous_catch_all,
	multi_key_group_hot_cold_hash_config, multi_key_group_ndv_hash_config,
	multi_key_group_top_k_hash_config, non_optimal_snowflake_order_project_sql,
	non_optimal_star_order_project_sql, normalized_i64_rows, optimizer_runtime_verdict_count,
	optimizer_runtime_verdict_kind_count, optimizer_runtime_verdict_rows,
	preferred_star_order_project_sql,
	probe_linearity_flush_write_key_conflict_drops_without_merging, range_distribution_hash_config,
	record_decision, record_probe_linearity_fence, schema_signature,
	snowflake_order_execution_fixture, star_order_execution_fixture,
	verdict_flush_write_key_conflict_drops_without_merging, verdict_snapshot,
	window_flush_write_key_conflict_drops_without_merging,
};
