//! Binder tests that drive adapter components: the query coordinator and the Arrow IPC encoder
//! (ADR 0760). Their fixtures and private checks stay in the core binder's tests, which are
//! reached here through the adapter test-support facade (ADR 0767).

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;

use crate::adapter_test_support::{
	assert_estimates_cover_encoded_payload, auto_broadcast_config, execute_star_order_query,
	field_names, non_optimal_snowflake_order_project_sql, non_optimal_star_order_project_sql,
	normalized_i64_rows, optimizer_runtime_verdict_count, optimizer_runtime_verdict_kind_count,
	optimizer_runtime_verdict_rows, preferred_star_order_project_sql, schema_signature,
	snowflake_order_execution_fixture, star_order_execution_fixture,
};
use crate::binder::PlannerConfig;
use crate::catalog::MockCatalog;
use crate::coordinator::QueryCoordinator;
use crate::distributed::arrow_ipc::encode_record_batch;
use crate::exec::Executor;
use crate::sql_planner::SqlPlanner;
use crate::storage::InMemoryTableStorage;

/// ADR 138: the materialized-size estimate never under-counts the encoded IPC payload. The
/// representative batches and the private estimate stay in the core binder's tests; this adapter
/// test supplies the encoder (ADR 0760).
#[test]
fn estimated_size_over_counts_encoded_payload() {
	assert_estimates_cover_encoded_payload(|batch| {
		encode_record_batch(batch)
			.expect("representative batch encodes to IPC")
			.len()
	});
}

#[tokio::test]
async fn measured_verdicts_accrue_for_sampled_queries() {
	let (catalog, storage) = star_order_execution_fixture().await;
	let catalog = Arc::new(catalog);
	let config = PlannerConfig {
		measured_accrual_sample_rate: 1,
		..auto_broadcast_config(1)
	};

	let (_schema, rows) = execute_star_order_query_with_coordinator(
		catalog.clone(),
		storage.clone(),
		non_optimal_star_order_project_sql(),
		config.clone(),
	)
	.await;
	assert!(!rows.is_empty());
	let verdict_rows = optimizer_runtime_verdict_rows(catalog.as_ref(), &config).await;
	assert_eq!(
		optimizer_runtime_verdict_count(&verdict_rows, "flat_star", "over_eager"),
		1
	);

	let (_schema, rows) = execute_star_order_query_with_coordinator(
		catalog.clone(),
		storage,
		preferred_star_order_project_sql(),
		config.clone(),
	)
	.await;
	assert!(!rows.is_empty());
	let verdict_rows = optimizer_runtime_verdict_rows(catalog.as_ref(), &config).await;
	assert_eq!(
		optimizer_runtime_verdict_count(&verdict_rows, "flat_star", "vindicated"),
		1
	);
}

#[tokio::test]
async fn measured_accrual_off_by_default_is_zero_overhead() {
	let (catalog, storage) = star_order_execution_fixture().await;
	let catalog = Arc::new(catalog);
	let config = auto_broadcast_config(1);
	let (expected_schema, expected_rows) = execute_star_order_query(
		catalog.as_ref(),
		storage.clone(),
		non_optimal_star_order_project_sql(),
		&config,
	)
	.await;
	let (actual_schema, actual_rows) = execute_star_order_query_with_coordinator(
		catalog.clone(),
		storage,
		non_optimal_star_order_project_sql(),
		config.clone(),
	)
	.await;

	assert_eq!(
		schema_signature(&actual_schema),
		schema_signature(&expected_schema)
	);
	assert_eq!(actual_rows, expected_rows);
	assert!(
		optimizer_runtime_verdict_rows(catalog.as_ref(), &config)
			.await
			.is_empty()
	);
}

#[tokio::test]
async fn sampled_query_returns_user_data_not_analyze_table() {
	let (catalog, storage) = star_order_execution_fixture().await;
	let catalog = Arc::new(catalog);
	let expected_config = auto_broadcast_config(1);
	let sampled_config = PlannerConfig {
		measured_accrual_sample_rate: 1,
		..auto_broadcast_config(1)
	};
	let (expected_schema, expected_rows) = execute_star_order_query(
		catalog.as_ref(),
		storage.clone(),
		non_optimal_star_order_project_sql(),
		&expected_config,
	)
	.await;
	let (sampled_schema, sampled_rows) = execute_star_order_query_with_coordinator(
		catalog,
		storage,
		non_optimal_star_order_project_sql(),
		sampled_config,
	)
	.await;

	assert_eq!(
		schema_signature(&sampled_schema),
		schema_signature(&expected_schema)
	);
	assert_eq!(sampled_rows, expected_rows);
	assert_eq!(
		field_names(&sampled_schema),
		vec!["id", "id", "id", "id"],
		"sampled query must return user rows, not optimizer analyze rows"
	);
}

#[tokio::test]
async fn measured_accrual_samples_every_nth_query() {
	let (catalog, storage) = star_order_execution_fixture().await;
	let catalog = Arc::new(catalog);
	let config = PlannerConfig {
		measured_accrual_sample_rate: 3,
		..auto_broadcast_config(1)
	};

	for _ in 0..4 {
		let (_schema, rows) = execute_star_order_query_with_coordinator(
			catalog.clone(),
			storage.clone(),
			non_optimal_star_order_project_sql(),
			config.clone(),
		)
		.await;
		assert!(!rows.is_empty());
	}

	let verdict_rows = optimizer_runtime_verdict_rows(catalog.as_ref(), &config).await;
	assert_eq!(
		optimizer_runtime_verdict_count(&verdict_rows, "flat_star", "over_eager"),
		1
	);
}

#[tokio::test]
async fn sampled_runtime_verdicts_record_per_level_for_recursive_snowflake() {
	let (catalog, storage) = snowflake_order_execution_fixture().await;
	let catalog = Arc::new(catalog);
	let config = PlannerConfig {
		measured_accrual_sample_rate: 1,
		..auto_broadcast_config(1)
	};

	let (_schema, rows) = execute_star_order_query_with_coordinator(
		catalog.clone(),
		storage,
		non_optimal_snowflake_order_project_sql(),
		config.clone(),
	)
	.await;
	assert!(!rows.is_empty());
	let verdict_rows = optimizer_runtime_verdict_rows(catalog.as_ref(), &config).await;

	assert_eq!(
		optimizer_runtime_verdict_kind_count(&verdict_rows, "snowflake_root"),
		1
	);
	assert_eq!(
		optimizer_runtime_verdict_kind_count(&verdict_rows, "snowflake_branch"),
		1
	);
}

async fn execute_star_order_query_with_coordinator(
	catalog: Arc<MockCatalog>,
	storage: Arc<InMemoryTableStorage>,
	sql: &str,
	config: PlannerConfig,
) -> (SchemaRef, Vec<Vec<Option<i64>>>) {
	let logical = SqlPlanner::new().plan(sql).expect("plan star order SQL");
	let coordinator = QueryCoordinator::new(catalog, Executor::new(storage), config);
	let batches = coordinator
		.execute_query(&logical, None)
		.await
		.expect("execute star order SQL through coordinator");
	let schema = batches
		.first()
		.map(RecordBatch::schema)
		.expect("star order query returns at least one batch");
	(schema, normalized_i64_rows(&batches))
}
