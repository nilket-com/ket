//! The legacy executor's own tests (Executor::execute and evaluate_expr, both test-only), moved from lib.rs's tests:
//! they name no adapter item (ADR 0767).

use std::sync::Arc;

use arrow::array::{Array, Float64Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use crate::exec::Executor;
use crate::ir::{AggregateFunction, Expr, LogicalPlan, MorselId, ScalarValue, TableId};
use crate::storage::InMemoryStorageScan;

#[tokio::test]
async fn single_process_ir_execution_counts_filtered_rows() {
	// Build a RecordBatch fixture
	let schema = Arc::new(Schema::new(vec![
		Field::new("id", DataType::Int32, false),
		Field::new("amount", DataType::Int32, true),
		Field::new("status", DataType::Utf8, true),
	]));

	let id_array = Int32Array::from(vec![1, 2, 3, 4, 5]);
	let amount_array = Int32Array::from(vec![Some(50), Some(150), None, Some(200), Some(80)]);
	let status_array = StringArray::from(vec![
		Some("active"),
		Some("active"),
		Some("inactive"),
		Some("active"),
		Some("pending"),
	]);

	let batch = RecordBatch::try_new(
		schema,
		vec![
			Arc::new(id_array),
			Arc::new(amount_array),
			Arc::new(status_array),
		],
	)
	.unwrap();

	let storage = Arc::new(InMemoryStorageScan { table_data: batch });
	let executor = Executor::new(storage);

	// Construct IR manually: SELECT COUNT(*) WHERE amount > 100 AND status = 'active'
	// Scan -> Filter -> Aggregate

	let plan = LogicalPlan::Aggregate {
		group_expr: vec![],
		aggr_expr: vec![(AggregateFunction::CountAll, vec![Expr::column("id")])],
		input: Box::new(LogicalPlan::Filter {
			predicate: Expr::And(
				Box::new(Expr::Gt(
					Box::new(Expr::column("amount")),
					Box::new(Expr::Literal(ScalarValue::Int32(Some(100)))),
				)),
				Box::new(Expr::Eq(
					Box::new(Expr::column("status")),
					Box::new(Expr::Literal(ScalarValue::Utf8(Some("active".to_string())))),
				)),
			),
			input: Box::new(LogicalPlan::Scan {
				table: TableId(1),
				projection: None,
			}),
		}),
	};

	// Execute
	let results = executor
		.execute(&plan, None)
		.await
		.expect("Execution failed");

	// Assert output
	assert_eq!(results.len(), 1);
	let result_batch = &results[0];

	// Result should be a single row with 'count'
	assert_eq!(result_batch.num_rows(), 1);
	assert_eq!(result_batch.schema().field(0).name(), "count");

	let count_array = result_batch
		.column(0)
		.as_any()
		.downcast_ref::<arrow::array::Int64Array>()
		.unwrap();

	// amount > 100 AND status == 'active':
	// row 2: amount 150, status active -> matches
	// row 4: amount 200, status active -> matches
	// So expected count is 2.
	assert_eq!(count_array.value(0), 2);
}

#[tokio::test]
async fn filter_null_semantics_count_expected_rows() {
	// Assert that IsNull and IsNotNull work
	let schema = Arc::new(Schema::new(vec![Field::new(
		"amount",
		DataType::Int32,
		true,
	)]));

	let amount_array = Int32Array::from(vec![Some(50), None, Some(100)]);
	let batch = RecordBatch::try_new(schema, vec![Arc::new(amount_array)]).unwrap();

	let storage = Arc::new(InMemoryStorageScan { table_data: batch });
	let executor = Executor::new(storage);

	// Filter: IsNull(amount) -> should yield 1 row
	let plan_null = LogicalPlan::Aggregate {
		group_expr: vec![],
		aggr_expr: vec![(AggregateFunction::CountAll, vec![Expr::column("amount")])],
		input: Box::new(LogicalPlan::Filter {
			predicate: Expr::IsNull(Box::new(Expr::column("amount"))),
			input: Box::new(LogicalPlan::Scan {
				table: TableId(1),
				projection: None,
			}),
		}),
	};

	let results_null = executor.execute(&plan_null, None).await.unwrap();
	let count_null = results_null[0]
		.column(0)
		.as_any()
		.downcast_ref::<arrow::array::Int64Array>()
		.unwrap()
		.value(0);
	assert_eq!(count_null, 1);

	// Filter: IsNotNull(amount) -> should yield 2 rows
	let plan_not_null = LogicalPlan::Aggregate {
		group_expr: vec![],
		aggr_expr: vec![(AggregateFunction::CountAll, vec![Expr::column("amount")])],
		input: Box::new(LogicalPlan::Filter {
			predicate: Expr::IsNotNull(Box::new(Expr::column("amount"))),
			input: Box::new(LogicalPlan::Scan {
				table: TableId(1),
				projection: None,
			}),
		}),
	};

	let results_not_null = executor.execute(&plan_not_null, None).await.unwrap();
	let count_not_null = results_not_null[0]
		.column(0)
		.as_any()
		.downcast_ref::<arrow::array::Int64Array>()
		.unwrap()
		.value(0);
	assert_eq!(count_not_null, 2);
}

#[tokio::test]
async fn morsel_execution_is_deterministic() {
	let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Int32, false)]));

	// 100 rows
	let val_array = Int32Array::from((0..100).collect::<Vec<i32>>());
	let batch = RecordBatch::try_new(schema, vec![Arc::new(val_array)]).unwrap();

	let storage = Arc::new(InMemoryStorageScan { table_data: batch });
	let executor = Arc::new(Executor::new(storage));

	let plan = LogicalPlan::Aggregate {
		group_expr: vec![],
		aggr_expr: vec![(AggregateFunction::CountAll, vec![Expr::column("val")])],
		input: Box::new(LogicalPlan::Scan {
			table: TableId(1),
			projection: None,
		}),
	};

	// 1. Single execution (no morsels)
	let single_results = executor.execute(&plan, None).await.unwrap();
	let single_count = single_results[0]
		.column(0)
		.as_any()
		.downcast_ref::<arrow::array::Int64Array>()
		.unwrap()
		.value(0);
	assert_eq!(single_count, 100);

	// 2. Morsel splitting (4 morsels) - run sequentially
	let total_morsels = 4;
	let mut sequential_sum = 0;
	for i in 0..total_morsels {
		let res = executor
			.execute(&plan, Some((MorselId(i), total_morsels)))
			.await
			.unwrap();
		sequential_sum += res[0]
			.column(0)
			.as_any()
			.downcast_ref::<arrow::array::Int64Array>()
			.unwrap()
			.value(0);
	}
	assert_eq!(sequential_sum, 100);

	// 3. Concurrent morsel execution (multi-thread determinism)
	let mut tasks = Vec::new();
	for i in 0..total_morsels {
		let exec_clone = executor.clone();
		let plan_clone = plan.clone();
		tasks.push(tokio::spawn(async move {
			let res = exec_clone
				.execute(&plan_clone, Some((MorselId(i), total_morsels)))
				.await
				.unwrap();
			res[0]
				.column(0)
				.as_any()
				.downcast_ref::<arrow::array::Int64Array>()
				.unwrap()
				.value(0)
		}));
	}
	let mut concurrent_sum = 0;
	for task in tasks {
		concurrent_sum += task.await.unwrap();
	}
	assert_eq!(concurrent_sum, 100);

	// 4. Idempotent morsel retry
	let res1 = executor
		.execute(&plan, Some((MorselId(2), total_morsels)))
		.await
		.unwrap();
	let val1 = res1[0]
		.column(0)
		.as_any()
		.downcast_ref::<arrow::array::Int64Array>()
		.unwrap()
		.value(0);

	let res2 = executor
		.execute(&plan, Some((MorselId(2), total_morsels)))
		.await
		.unwrap();
	let val2 = res2[0]
		.column(0)
		.as_any()
		.downcast_ref::<arrow::array::Int64Array>()
		.unwrap()
		.value(0);

	assert_eq!(val1, val2);
	assert_eq!(val1, 25); // 100 rows / 4 morsels = 25
}

#[tokio::test]
async fn experimental_linear_regression_kernel_executes_under_legacy_path() {
	let schema = Arc::new(Schema::new(vec![
		Field::new("y", DataType::Int32, true),
		Field::new("x", DataType::Int32, true),
	]));

	// y = 2x + 10
	let y_array = Int32Array::from(vec![12, 14, 16, 18]);
	let x_array = Int32Array::from(vec![1, 2, 3, 4]);
	let batch = RecordBatch::try_new(schema, vec![Arc::new(y_array), Arc::new(x_array)]).unwrap();

	let storage = Arc::new(InMemoryStorageScan { table_data: batch });
	let executor = Executor::new(storage);

	let plan = LogicalPlan::Aggregate {
		group_expr: vec![],
		aggr_expr: vec![(
			AggregateFunction::LinearRegress,
			vec![Expr::column("y"), Expr::column("x")],
		)],
		input: Box::new(LogicalPlan::Scan {
			table: TableId(1),
			projection: None,
		}),
	};

	let results = executor.execute(&plan, None).await.unwrap();
	let result_batch = &results[0];
	let linreg_array = result_batch
		.column(0)
		.as_any()
		.downcast_ref::<Float64Array>()
		.unwrap();

	assert_eq!(linreg_array.value(0), 2.0);
	assert_eq!(linreg_array.value(1), 10.0);
}

#[tokio::test]
async fn stable_quantile_refuses_the_legacy_equal_weight_execution_path() {
	let schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Int32, true)]));

	let val_array = Int32Array::from((1..=100).collect::<Vec<i32>>());
	let batch = RecordBatch::try_new(schema, vec![Arc::new(val_array)]).unwrap();

	let storage = Arc::new(InMemoryStorageScan { table_data: batch });
	let executor = Executor::new(storage);

	let plan = LogicalPlan::Aggregate {
		group_expr: vec![],
		aggr_expr: vec![(
			AggregateFunction::ApproxQuantile(0.5),
			vec![Expr::column("val")],
		)],
		input: Box::new(LogicalPlan::Scan {
			table: TableId(1),
			projection: None,
		}),
	};

	assert!(matches!(
		executor.execute(&plan, None).await,
		Err(crate::error::ExecutionError::NotImplemented {
			feature: "APPROX_QUANTILE requires the bound aggregate executor"
		})
	));
}

#[tokio::test]
async fn experimental_time_bucket_kernel_executes_under_legacy_path() {
	let schema = Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, true)]));

	// Align base to an hour boundary (3600 * 1000 ms)
	let hour_ms = 3600 * 1000;
	let base = (1600000000000i64 / hour_ms) * hour_ms;
	let ts_array = Int64Array::from(vec![
		base + 5 * 60 * 1000,
		base + 55 * 60 * 1000,
		base + 75 * 60 * 1000,
	]);
	let batch = RecordBatch::try_new(schema, vec![Arc::new(ts_array)]).unwrap();

	let storage = Arc::new(InMemoryStorageScan {
		table_data: batch.clone(),
	});
	let executor = Executor::new(storage);

	let expr = crate::ir::time_bucket_scalar_function(
		std::time::Duration::from_secs(3600),
		Expr::column("ts"),
	);
	let result_arr = executor.evaluate_expr(&expr, &batch).unwrap();
	let bucketed = result_arr.as_any().downcast_ref::<Int64Array>().unwrap();

	assert_eq!(bucketed.value(0), bucketed.value(1));
	assert_ne!(bucketed.value(0), bucketed.value(2));
	assert_eq!(bucketed.value(2) - bucketed.value(0), 3600 * 1000);
}
