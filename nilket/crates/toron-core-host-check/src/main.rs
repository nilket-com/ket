//! toron-core-host-check (ADR 0769, ADR 0748 S4-C): a synchronous host that owns its runtime, shaped
//! like the nilket CLI. It writes t(k, v) into toron-core's in-memory storage, registers t in a
//! MockCatalog, then plans, binds and executes `SELECT k, SUM(v) FROM t GROUP BY k` with toron-core
//! alone, and checks the result. It exits non-zero on any difference.

use std::process::ExitCode;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use nilket_primitives::schema::{
	LocalityPolicy, MultiRowLayoutDescriptor, RecordLayoutPolicy, RowIdentityPolicy,
	SchemaEvolutionPolicy, TableObjectId, TableSchemaDescriptor,
};
use toron_core::binder::{PlannerConfig, bind};
use toron_core::catalog::MockCatalog;
use toron_core::exec::Executor;
use toron_core::ir::{QueryId, SessionId, TableId};
use toron_core::sql_planner::SqlPlanner;
use toron_core::storage::{InMemoryTableStorage, StorageWrite, TenantId, WriteRequest};

/// The query, and the rows it must return, by k.
const QUERY: &str = "SELECT k, SUM(v) FROM t GROUP BY k";
const EXPECTED: [(i64, i64); 3] = [(1, 11), (2, 20), (3, 3)];

/// Runs the query on a current-thread runtime this host builds, and returns its rows sorted by k.
fn run() -> Result<Vec<(i64, i64)>, String> {
	let runtime = tokio::runtime::Builder::new_current_thread()
		.build()
		.map_err(|error| format!("build the runtime: {error}"))?;
	runtime.block_on(query())
}

async fn query() -> Result<Vec<(i64, i64)>, String> {
	let schema = Arc::new(Schema::new(vec![
		Field::new("k", DataType::Int64, false),
		Field::new("v", DataType::Int64, false),
	]));
	let mut table_object = [0_u8; 16];
	table_object[15] = 7;
	let descriptor = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new(table_object),
		1,
		"default",
		"t",
		&schema,
		RowIdentityPolicy::AppendOnly,
		LocalityPolicy::default_table_spread(),
		RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.map_err(|error| format!("describe t: {error}"))?;
	let table_id = TableId(1);

	let mut catalog = MockCatalog::new();
	catalog
		.register_descriptor(table_id, descriptor.clone())
		.map_err(|error| format!("register t: {error}"))?;

	let payload = RecordBatch::try_new(
		schema,
		vec![
			Arc::new(Int64Array::from(vec![1, 2, 1, 3, 2])),
			Arc::new(Int64Array::from(vec![4, 9, 7, 3, 11])),
		],
	)
	.map_err(|error| format!("build t's rows: {error}"))?;
	let storage = InMemoryTableStorage::new();
	storage
		.write(WriteRequest {
			session_id: SessionId(1),
			query_id: QueryId::from_u128(1),
			tenant_id: TenantId(1),
			table_id,
			table_object_id: descriptor.table_object_id,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			payload,
			payload_origin: toron_core::storage::PayloadOrigin::Fixed,
			profile_hint: None,
			trace_context: None,
			operation_id: None,
			deadline: None,
		})
		.await
		.map_err(|error| format!("write t: {error}"))?;

	let logical = SqlPlanner::new()
		.plan(QUERY)
		.map_err(|error| format!("plan: {error}"))?;
	let bound = bind(&logical, &catalog, &PlannerConfig::default())
		.await
		.map_err(|error| format!("bind: {error}"))?;
	let batches = Executor::new(Arc::new(storage))
		.execute_bound(&bound, None)
		.await
		.map_err(|error| format!("execute: {error}"))?;
	let first = batches.first().ok_or("execute: no result batch")?;
	let batch = concat_batches(&first.schema(), &batches)
		.map_err(|error| format!("concatenate the result: {error}"))?;
	if batch.num_columns() != 2 {
		return Err(format!("{} result columns, not 2", batch.num_columns()));
	}
	let column = |index: usize| {
		batch
			.column(index)
			.as_any()
			.downcast_ref::<Int64Array>()
			.ok_or_else(|| {
				format!(
					"result column {index} is {}, not Int64",
					batch.column(index).data_type()
				)
			})
	};
	let (keys, sums) = (column(0)?, column(1)?);
	if keys.null_count() != 0 || sums.null_count() != 0 {
		return Err("a null in the result".to_owned());
	}
	let mut rows = keys
		.values()
		.iter()
		.copied()
		.zip(sums.values().iter().copied())
		.collect::<Vec<_>>();
	rows.sort_unstable();
	Ok(rows)
}

fn main() -> ExitCode {
	match run() {
		Ok(rows) if rows == EXPECTED => {
			println!("toron-core-host-check: {QUERY} -> {rows:?}");
			ExitCode::SUCCESS
		}
		Ok(rows) => {
			eprintln!("toron-core-host-check: {QUERY} -> {rows:?}, expected {EXPECTED:?}");
			ExitCode::FAILURE
		}
		Err(error) => {
			eprintln!("toron-core-host-check: {error}");
			ExitCode::FAILURE
		}
	}
}

#[cfg(test)]
mod tests {
	use super::{EXPECTED, run};

	/// The workspace lane runs the host's query too.
	#[test]
	fn host_runs_the_aggregate_on_toron_core_alone() {
		assert_eq!(run().expect("run the host query"), EXPECTED);
	}
}
