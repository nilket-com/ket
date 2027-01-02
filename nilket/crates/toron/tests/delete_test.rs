use std::sync::Arc;

use arrow::array::{Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use toron::binder::{PlannerConfig, bind};
use toron::catalog::{Catalog, MockCatalog, TableRef};
use toron::coordinator::{DistributedQueryCoordinator, QueryCoordinator};
use toron::distributed::budget::{QueryBudget, TaskBudget};
use toron::distributed::fragment::{FragmentError, FragmentPlanConfig, fragment_plan};
use toron::distributed::identity::QueryId;
use toron::distributed::worker_registry::StaticWorkerRegistry;
use toron::error::{QueryError, StorageError};
use toron::exec::{ExecutionContext, Executor};
use toron::ir::{
	BoundExprNode, BoundExprProgram, ColumnOrdinal, ExecutionPlan, LogicalPlan, QueryProfileHint,
};
use toron::server::memory::MemoryManager;
use toron::server::transport::{ToronStream, ToronTransport};
use toron::sql_planner::SqlPlanner;
use toron::storage::{
	DeleteRowsOutcome, DeleteRowsRequest, InMemoryStorageScan, InMemoryTableStorage,
	StorageDeleteRows,
};

#[test]
fn planner_lowers_delete_where() {
	let plan = SqlPlanner::new()
		.plan("DELETE FROM app.sales WHERE id = 7")
		.expect("plan delete");

	let LogicalPlan::Delete {
		table, predicate, ..
	} = plan
	else {
		panic!("expected delete plan");
	};
	assert_eq!(table, TableRef::with_schema("app", "sales"));
	assert!(predicate.is_some());
}

#[test]
fn planner_lowers_delete_without_where() {
	let plan = SqlPlanner::new()
		.plan("DELETE FROM sales")
		.expect("plan delete");

	let LogicalPlan::Delete {
		table, predicate, ..
	} = plan
	else {
		panic!("expected delete plan");
	};
	assert_eq!(table, TableRef::new("sales"));
	assert!(predicate.is_none());
}

#[test]
fn planner_accepts_delete_returning_columns() {
	let plan = SqlPlanner::new()
		.plan("DELETE FROM sales WHERE id = 7 RETURNING id, name")
		.expect("plan delete returning");

	let LogicalPlan::Delete { returning, .. } = plan else {
		panic!("expected delete plan");
	};
	assert!(returning.is_some());
}

#[test]
fn planner_rejects_unsupported_delete_shapes() {
	for (sql, diagnostic) in [
		("DELETE sales WHERE id = 1", "requires FROM keyword"),
		("DELETE FROM sales AS s WHERE id = 1", "table alias"),
		("DELETE FROM sales ORDER BY id", "ORDER BY"),
		("DELETE FROM sales LIMIT 1", "LIMIT"),
		("DELETE FROM app.public.sales", "one- or two-part"),
	] {
		assert_frontend_error(sql, diagnostic);
	}
}

#[tokio::test]
async fn binder_resolves_delete_shape_a_identity() {
	let catalog = people_catalog().await;
	let plan = SqlPlanner::new()
		.plan("DELETE FROM people WHERE id = 1")
		.expect("plan delete");

	let bound = bind(&plan, &catalog, &PlannerConfig::default())
		.await
		.expect("bind delete");
	let ExecutionPlan::Delete {
		local_table_id,
		table,
		fingerprint,
		schema,
		predicate,
		pbc_program,
		profile_hint,
		..
	} = bound
	else {
		panic!("expected delete execution plan");
	};
	let binding = catalog
		.resolve_table(&TableRef::new("people"))
		.await
		.expect("resolve people");
	assert_eq!(local_table_id, binding.local_table_id);
	assert_eq!(table, binding.table);
	assert_eq!(fingerprint, binding.fingerprint);
	assert_eq!(schema.field(0).name(), "id");
	assert!(predicate.is_none());
	assert!(pbc_program.is_some());
	assert_eq!(profile_hint, QueryProfileHint::Scan);
}

#[tokio::test]
async fn binder_delete_splits_pbc_conjunct_from_like_residual() {
	let catalog = people_catalog().await;
	let plan = SqlPlanner::new()
		.plan("DELETE FROM people WHERE id = 1 AND name LIKE 'a%'")
		.expect("plan delete");

	let bound = bind(&plan, &catalog, &PlannerConfig::default())
		.await
		.expect("bind delete");
	let ExecutionPlan::Delete {
		predicate,
		pbc_program,
		profile_hint,
		..
	} = bound
	else {
		panic!("expected delete execution plan");
	};
	let predicate = predicate.expect("LIKE residual predicate");
	assert!(pbc_program.is_some());
	assert_eq!(profile_hint, QueryProfileHint::Scan);
	assert!(matches!(
		predicate
			.single_root()
			.and_then(|root| predicate.node(root)),
		Some(BoundExprNode::Like { .. })
	));
}

#[tokio::test]
async fn delete_common_or_factor_uses_pushed_candidate_plus_minimal_residual() {
	let catalog = people_catalog().await;
	let plan = SqlPlanner::new()
		.plan(
			"DELETE FROM people \
			 WHERE (id = 1 AND name LIKE 'a%') OR (id = 1 AND name LIKE 'z%')",
		)
		.expect("plan delete");

	let bound = bind(&plan, &catalog, &PlannerConfig::default())
		.await
		.expect("bind delete");
	let ExecutionPlan::Delete {
		predicate,
		pbc_program,
		..
	} = bound
	else {
		panic!("expected delete execution plan");
	};
	let predicate = predicate.expect("minimal OR residual predicate");
	assert!(pbc_program.is_some());
	assert!(matches!(
		predicate
			.single_root()
			.and_then(|root| predicate.node(root)),
		Some(BoundExprNode::Binary {
			op: toron::ir::BoundBinaryOp::Or,
			..
		})
	));
	assert!(
		!program_contains_column(&predicate, ColumnOrdinal(0)),
		"minimal residual must not repeat pushed id equality: {predicate:?}"
	);
}

#[tokio::test]
async fn binder_rejects_unknown_delete_column() {
	let catalog = people_catalog().await;
	let plan = SqlPlanner::new()
		.plan("DELETE FROM people WHERE missing = 1")
		.expect("plan delete");

	let err = bind(&plan, &catalog, &PlannerConfig::default())
		.await
		.expect_err("unknown column should fail");
	assert!(
		err.to_string().contains("unknown column"),
		"unexpected error: {err}"
	);
}

#[tokio::test]
async fn binder_rejects_non_boolean_delete_predicate() {
	let catalog = people_catalog().await;
	let plan = SqlPlanner::new()
		.plan("DELETE FROM people WHERE id + 1")
		.expect("plan delete");

	let err = bind(&plan, &catalog, &PlannerConfig::default())
		.await
		.expect_err("non-boolean predicate should fail");
	assert!(
		err.to_string().contains("must return Boolean"),
		"unexpected error: {err}"
	);
}

#[tokio::test]
async fn coordinator_deletes_rows_with_pbc_predicate() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let result = execute(&coordinator, &planner, "DELETE FROM sales WHERE id = 2").await;
	assert_eq!(deleted_count(&result), 1);

	let remaining = concat_query(&coordinator, &planner, "SELECT id FROM sales ORDER BY id").await;
	assert_eq!(int32_column(&remaining, 0).values(), &[1, 3, 4, 5]);
}

#[tokio::test]
async fn delete_returning_emits_pre_delete_values_on_append_only_table() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let results = execute(
		&coordinator,
		&planner,
		"DELETE FROM sales WHERE id = 2 RETURNING id, name",
	)
	.await;
	assert_eq!(results.len(), 1);
	let batch = &results[0];
	assert_eq!(batch.schema().field(0).name(), "id");
	assert_eq!(batch.schema().field(1).name(), "name");
	assert_eq!(int32_column(batch, 0).values(), &[2]);
	assert_eq!(string_column(batch, 1).value(0), "b");

	let remaining = concat_query(&coordinator, &planner, "SELECT id FROM sales ORDER BY id").await;
	assert_eq!(int32_column(&remaining, 0).values(), &[1, 3, 4, 5]);
}

#[tokio::test]
async fn delete_returning_star_hides_appended_row_identity() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let results = execute(
		&coordinator,
		&planner,
		"DELETE FROM sales WHERE id = 1 RETURNING *",
	)
	.await;
	assert_eq!(results.len(), 1);
	let batch = &results[0];
	assert_eq!(batch.schema().fields().len(), 3);
	assert_eq!(batch.schema().field(0).name(), "id");
	assert_eq!(batch.schema().field(1).name(), "amount");
	assert_eq!(batch.schema().field(2).name(), "name");
	assert_eq!(int32_column(batch, 0).values(), &[1]);
}

#[tokio::test]
async fn coordinator_deletes_rows_with_residual_predicate() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let result = execute(
		&coordinator,
		&planner,
		"DELETE FROM sales WHERE amount + 1 > 40",
	)
	.await;
	assert_eq!(deleted_count(&result), 2);

	let remaining = concat_query(&coordinator, &planner, "SELECT id FROM sales ORDER BY id").await;
	assert_eq!(int32_column(&remaining, 0).values(), &[1, 2, 3]);
}

#[tokio::test]
async fn coordinator_deletes_all_rows_without_where() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let result = execute(&coordinator, &planner, "DELETE FROM sales").await;
	assert_eq!(deleted_count(&result), 5);

	let remaining = concat_query(&coordinator, &planner, "SELECT id FROM sales").await;
	assert_eq!(remaining.num_rows(), 0);
}

#[tokio::test]
async fn coordinator_delete_zero_matches_returns_zero_count() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let result = execute(&coordinator, &planner, "DELETE FROM sales WHERE id = 100").await;
	assert_eq!(deleted_count(&result), 0);

	let remaining = concat_query(&coordinator, &planner, "SELECT id FROM sales ORDER BY id").await;
	assert_eq!(int32_column(&remaining, 0).values(), &[1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn zero_row_delete_returning_completes_row_count_zero_without_batch() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let results = execute(
		&coordinator,
		&planner,
		"DELETE FROM sales WHERE id = 100 RETURNING *",
	)
	.await;
	assert!(results.is_empty());
}

#[tokio::test]
async fn delete_returning_fails_closed_on_partial_receipt() {
	let catalog = Arc::new(MockCatalog::new());
	let storage = Arc::new(InMemoryTableStorage::new());
	let executor = Executor::new(storage.clone());
	let deleter = Arc::new(PartialDeleteStorage);
	let coordinator = QueryCoordinator::with_writer_and_deleter(
		catalog,
		executor,
		PlannerConfig::default(),
		storage.clone(),
		deleter,
	);
	let planner = SqlPlanner::new();
	setup_sales(&coordinator, &planner).await;

	let err = coordinator
		.execute_query(
			&planner
				.plan("DELETE FROM sales WHERE id = 1 RETURNING id")
				.expect("plan delete returning"),
			None,
		)
		.await
		.expect_err("partial delete receipt must fail closed");
	assert!(
		err.to_string()
			.contains("DELETE RETURNING receipt mismatch"),
		"unexpected error: {err}"
	);
}

#[tokio::test]
async fn coordinator_repeated_delete_reports_deleted_only() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let first = execute(&coordinator, &planner, "DELETE FROM sales WHERE id = 1").await;
	let second = execute(&coordinator, &planner, "DELETE FROM sales WHERE id = 1").await;
	assert_eq!(deleted_count(&first), 1);
	assert_eq!(deleted_count(&second), 0);
}

#[tokio::test]
async fn coordinator_empty_candidate_set_short_circuits() {
	let (_catalog, _storage, coordinator, planner) = coordinator();
	setup_sales(&coordinator, &planner).await;

	let result = execute(
		&coordinator,
		&planner,
		"DELETE FROM sales WHERE amount + 1 > 1000",
	)
	.await;
	assert_eq!(deleted_count(&result), 0);

	let remaining = concat_query(&coordinator, &planner, "SELECT id FROM sales ORDER BY id").await;
	assert_eq!(int32_column(&remaining, 0).values(), &[1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn distributed_coordinator_delete_uses_distributed_candidate_path() {
	let catalog = Arc::new(people_catalog().await);
	let coordinator = DistributedQueryCoordinator::new(
		catalog,
		Arc::new(StaticWorkerRegistry::new([])),
		Arc::new(MemoryManager::new(1, 1024 * 1024)),
		Arc::new(FailingTransport),
		PlannerConfig::default(),
		QueryBudget::test_default(),
	);
	let plan = SqlPlanner::new()
		.plan("DELETE FROM people WHERE id = 1")
		.expect("plan delete");

	let err = coordinator
		.execute_query(&plan)
		.await
		.expect_err("distributed delete should request candidate workers");
	assert!(
		err.to_string().contains("no live worker available"),
		"unexpected error: {err}"
	);
	assert!(
		!err.to_string()
			.contains("distributed DELETE execution is not wired"),
		"old coordinator reject should be lifted: {err}"
	);
}

#[tokio::test]
async fn fragmenter_rejects_delete_defensively() {
	let catalog = people_catalog().await;
	let binding = catalog
		.resolve_table(&TableRef::new("people"))
		.await
		.expect("resolve people");
	let plan = ExecutionPlan::Delete {
		local_table_id: binding.local_table_id,
		table: binding.table,
		fingerprint: binding.fingerprint,
		schema: binding.schema,
		predicate: None,
		pbc_program: None,
		profile_hint: QueryProfileHint::Scan,
		returning: None,
	};

	let err = fragment_plan(
		plan,
		FragmentPlanConfig::new_for_test(
			QueryId::from_u128(1),
			TaskBudget::from_query_budget(QueryBudget::test_default()),
		),
	)
	.expect_err("fragmenter should reject delete");
	assert_eq!(err, FragmentError::DeleteNotFragmentable);
}

#[tokio::test]
async fn executor_rejects_direct_delete_execution() {
	let catalog = people_catalog().await;
	let binding = catalog
		.resolve_table(&TableRef::new("people"))
		.await
		.expect("resolve people");
	let plan = ExecutionPlan::Delete {
		local_table_id: binding.local_table_id,
		table: binding.table,
		fingerprint: binding.fingerprint,
		schema: binding.schema,
		predicate: None,
		pbc_program: None,
		profile_hint: QueryProfileHint::Scan,
		returning: None,
	};
	let executor = Executor::with_context(empty_storage(), ExecutionContext::local_test());

	let err = executor
		.execute_bound(&plan, None)
		.await
		.expect_err("direct delete should reject");
	assert!(
		err.to_string()
			.contains("DELETE execution is coordinator-only"),
		"unexpected error: {err}"
	);
}

async fn setup_sales(coordinator: &QueryCoordinator, planner: &SqlPlanner) {
	for sql in [
		"CREATE TABLE sales (id INT NOT NULL, amount INT NOT NULL, name TEXT)",
		"INSERT INTO sales VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd'), (5, 50, 'e')",
	] {
		execute(coordinator, planner, sql).await;
	}
}

async fn execute(
	coordinator: &QueryCoordinator,
	planner: &SqlPlanner,
	sql: &str,
) -> Vec<RecordBatch> {
	coordinator
		.execute_query(&planner.plan(sql).expect("plan SQL"), None)
		.await
		.expect(sql)
}

async fn concat_query(
	coordinator: &QueryCoordinator,
	planner: &SqlPlanner,
	sql: &str,
) -> RecordBatch {
	let results = execute(coordinator, planner, sql).await;
	let schema = results[0].schema();
	arrow::compute::concat_batches(&schema, results.iter()).expect("concat query results")
}

fn deleted_count(results: &[RecordBatch]) -> i64 {
	assert_eq!(results.len(), 1);
	assert_eq!(results[0].num_rows(), 1);
	assert_eq!(results[0].schema().field(0).name(), "deleted");
	assert_eq!(results[0].schema().field(0).data_type(), &DataType::Int64);
	results[0]
		.column(0)
		.as_any()
		.downcast_ref::<Int64Array>()
		.expect("deleted column")
		.value(0)
}

fn coordinator() -> (
	Arc<MockCatalog>,
	Arc<InMemoryTableStorage>,
	QueryCoordinator,
	SqlPlanner,
) {
	let catalog = Arc::new(MockCatalog::new());
	let storage = Arc::new(InMemoryTableStorage::new());
	let executor = Executor::new(storage.clone());
	let coordinator = QueryCoordinator::with_writer_and_deleter(
		catalog.clone(),
		executor,
		PlannerConfig::default(),
		storage.clone(),
		storage.clone(),
	);
	(catalog, storage, coordinator, SqlPlanner::new())
}

async fn people_catalog() -> MockCatalog {
	let catalog = MockCatalog::new();
	catalog
		.create_table(
			&TableRef::new("people"),
			schema(&[
				Field::new("id", DataType::Int32, false),
				Field::new("name", DataType::Utf8, true),
			]),
			false,
		)
		.await
		.expect("create people");
	catalog
}

fn assert_frontend_error(sql: &str, diagnostic: &str) {
	let err = SqlPlanner::new().plan(sql).expect_err("SQL should reject");
	assert!(
		err.to_string().contains(diagnostic),
		"expected diagnostic {diagnostic:?}, got {err}"
	);
}

fn schema(fields: &[Field]) -> SchemaRef {
	Arc::new(Schema::new(fields.to_vec()))
}

fn empty_storage() -> Arc<InMemoryStorageScan> {
	let schema = Arc::new(Schema::empty());
	let batch = RecordBatch::new_empty(schema);
	Arc::new(InMemoryStorageScan { table_data: batch })
}

fn int32_column(batch: &RecordBatch, index: usize) -> &Int32Array {
	batch
		.column(index)
		.as_any()
		.downcast_ref::<Int32Array>()
		.expect("Int32 column")
}

fn program_contains_column(program: &BoundExprProgram, ordinal: ColumnOrdinal) -> bool {
	program
		.nodes
		.iter()
		.any(|node| matches!(node, BoundExprNode::Column(column) if column.ordinal == ordinal))
}

#[allow(dead_code)]
fn string_column(batch: &RecordBatch, index: usize) -> &StringArray {
	batch
		.column(index)
		.as_any()
		.downcast_ref::<StringArray>()
		.expect("Utf8 column")
}

struct PartialDeleteStorage;

#[async_trait]
impl StorageDeleteRows for PartialDeleteStorage {
	async fn delete_rows(
		&self,
		request: DeleteRowsRequest,
	) -> Result<DeleteRowsOutcome, StorageError> {
		Ok(DeleteRowsOutcome::new(
			request.row_key_ids.len(),
			request.row_key_ids.len().saturating_sub(1),
			1,
			0,
		))
	}
}

struct FailingTransport;

#[async_trait]
impl ToronTransport for FailingTransport {
	async fn connect(&self, _address: &str) -> Result<Box<dyn ToronStream>, QueryError> {
		Err(QueryError::Internal {
			message: "transport should not be used for DELETE".to_string(),
		})
	}
}

/// Toron ADR 0637: a DELETE that is sent again under its operation id is answered from the
/// operation's record, and never from what the later send happens to read.
mod sent_again {
	use super::*;
	use std::sync::Mutex;
	use toron::storage::{OperationTarget, StorageWrite, WriteOutcome, WriteRequest};

	/// What the storage says about the statement's operation id.
	#[derive(Clone, Copy, Debug, PartialEq)]
	enum Record {
		None,
		/// Applied by an earlier send. As Wendelon does, the storage then answers a delete of
		/// the same rows with that send's counts and deletes nothing.
		Applied,
		Refused,
		LookupFails,
	}

	/// The in-memory storage, with the record of one operation beside it.
	struct Recorder {
		rows: Arc<InMemoryTableStorage>,
		record: Mutex<Record>,
		first: Mutex<Option<DeleteRowsOutcome>>,
		events: Mutex<Vec<&'static str>>,
	}

	impl Recorder {
		/// The record from here on; what was seen so far is forgotten.
		fn say(&self, record: Record) {
			*self.record.lock().unwrap() = record;
			self.events.lock().unwrap().clear();
		}

		fn events(&self) -> Vec<&'static str> {
			self.events.lock().unwrap().clone()
		}
	}

	#[async_trait]
	impl StorageWrite for Recorder {
		async fn write(&self, request: WriteRequest) -> Result<WriteOutcome, StorageError> {
			StorageWrite::write(self.rows.as_ref(), request).await
		}

		async fn operation_unrecorded(&self, _: OperationTarget) -> Result<(), StorageError> {
			self.events.lock().unwrap().push("look-up");
			let record = *self.record.lock().unwrap();
			match record {
				Record::None => Ok(()),
				Record::Applied => Err(StorageError::OperationRecorded("applied".into())),
				Record::Refused => Err(StorageError::OperationRecorded(
					"refused (RowChanged)".into(),
				)),
				Record::LookupFails => Err(StorageError::MutationUnknown),
			}
		}
	}

	#[async_trait]
	impl StorageDeleteRows for Recorder {
		async fn delete_rows(
			&self,
			request: DeleteRowsRequest,
		) -> Result<DeleteRowsOutcome, StorageError> {
			self.events.lock().unwrap().push("delete");
			let record = *self.record.lock().unwrap();
			if record == Record::Applied {
				let first = *self.first.lock().unwrap();
				return Ok(first.expect("an applied operation has an outcome"));
			}
			let outcome = StorageDeleteRows::delete_rows(self.rows.as_ref(), request).await?;
			*self.first.lock().unwrap() = Some(outcome);
			Ok(outcome)
		}
	}

	async fn sales() -> (Arc<Recorder>, QueryCoordinator, SqlPlanner) {
		let rows = Arc::new(InMemoryTableStorage::new());
		let recorder = Arc::new(Recorder {
			rows: rows.clone(),
			record: Mutex::new(Record::None),
			first: Mutex::default(),
			events: Mutex::default(),
		});
		let coordinator = QueryCoordinator::with_writer_and_deleter(
			Arc::new(MockCatalog::new()),
			Executor::new(rows),
			PlannerConfig::default(),
			recorder.clone(),
			recorder.clone(),
		);
		let planner = SqlPlanner::new();
		setup_sales(&coordinator, &planner).await;
		(recorder, coordinator, planner)
	}

	async fn send(
		coordinator: &QueryCoordinator,
		planner: &SqlPlanner,
		sql: &str,
		id: QueryId,
	) -> Result<Vec<RecordBatch>, Box<QueryError>> {
		coordinator
			.execute_mutation_with_query_id(&planner.plan(sql).expect("plan SQL"), id)
			.await
			.map_err(Box::new)
	}

	fn recorded(result: &Result<Vec<RecordBatch>, Box<QueryError>>, answer: &str) -> bool {
		matches!(
			result.as_ref().map_err(|error| &**error),
			Err(QueryError::Storage(StorageError::OperationRecorded(text))) if text == answer
		)
	}

	/// DC-365. The rows an applied DELETE removed are gone, so a later send finds no candidate.
	#[tokio::test]
	async fn an_applied_delete_that_finds_no_row_now_does_not_answer_zero_deleted() {
		let (recorder, coordinator, planner) = sales().await;
		let id = QueryId::new();
		let sql = "DELETE FROM sales WHERE id = 1";
		// The case, checked: the first send deletes its row, and asks nothing.
		let first = send(&coordinator, &planner, sql, id).await;
		assert_eq!(deleted_count(&first.expect("the first send")), 1);
		assert_eq!(recorder.events(), ["delete"]);

		recorder.say(Record::Applied);
		let again = send(&coordinator, &planner, sql, id).await;
		assert!(
			recorded(&again, "applied"),
			"the caller is told what is recorded, got {again:?}"
		);
		assert_eq!(recorder.events(), ["look-up"]);
	}

	/// Rows come only from this send's read, and the storage's counts cannot say whose they are.
	#[tokio::test]
	async fn a_delete_with_returning_sent_again_returns_no_row_it_did_not_delete() {
		let (recorder, coordinator, planner) = sales().await;
		let id = QueryId::new();
		let sql = "DELETE FROM sales WHERE id = 1 RETURNING name";
		let first = send(&coordinator, &planner, sql, id)
			.await
			.expect("the first send");
		assert_eq!(string_column(&first[0], 0).value(0), "a");
		// Another operation writes the same id again.
		execute(
			&coordinator,
			&planner,
			"INSERT INTO sales VALUES (1, 11, 'z')",
		)
		.await;

		recorder.say(Record::Applied);
		let again = send(&coordinator, &planner, sql, id).await;
		assert!(
			recorded(&again, "applied"),
			"a row that was not deleted is not returned as deleted, got {again:?}"
		);
		assert_eq!(
			recorder.events(),
			["look-up"],
			"the record is asked before anything is sent"
		);
		let left = concat_query(
			&coordinator,
			&planner,
			"SELECT name FROM sales WHERE id = 1",
		)
		.await;
		assert_eq!(string_column(&left, 0).value(0), "z");
	}

	#[tokio::test]
	async fn a_first_delete_that_matches_nothing_answers_zero_after_one_look_up() {
		let (recorder, coordinator, planner) = sales().await;
		let sql = "DELETE FROM sales WHERE id = 100";
		let answer = send(&coordinator, &planner, sql, QueryId::new()).await;
		assert_eq!(deleted_count(&answer.expect("no record")), 0);
		assert_eq!(recorder.events(), ["look-up"]);
	}

	#[tokio::test]
	async fn a_look_up_that_fails_is_an_error_and_never_zero_deleted() {
		let (recorder, coordinator, planner) = sales().await;
		recorder.say(Record::LookupFails);
		let sql = "DELETE FROM sales WHERE id = 100";
		let answer = send(&coordinator, &planner, sql, QueryId::new()).await;
		assert!(
			matches!(
				answer.as_ref().map_err(|error| &**error),
				Err(QueryError::Storage(StorageError::MutationUnknown))
			),
			"got {answer:?}"
		);
		assert_eq!(recorder.events(), ["look-up"]);
	}

	#[tokio::test]
	async fn a_first_delete_with_returning_asks_the_record_and_returns_what_it_deleted() {
		let (recorder, coordinator, planner) = sales().await;
		let sql = "DELETE FROM sales WHERE id = 2 RETURNING name";
		let rows = send(&coordinator, &planner, sql, QueryId::new())
			.await
			.expect("no record");
		assert_eq!(string_column(&rows[0], 0).value(0), "b");
		assert_eq!(recorder.events(), ["look-up", "delete"]);

		recorder.say(Record::None);
		let sql = "DELETE FROM sales WHERE id = 100 RETURNING name";
		let rows = send(&coordinator, &planner, sql, QueryId::new()).await;
		assert!(rows.expect("no record, no candidate").is_empty());
		assert_eq!(
			recorder.events(),
			["look-up"],
			"one look-up, before the read"
		);
	}

	/// A recorded refusal is a record too: the statement does not read and delete again.
	#[tokio::test]
	async fn a_delete_with_returning_whose_first_send_was_refused_is_told_so() {
		let (recorder, coordinator, planner) = sales().await;
		recorder.say(Record::Refused);
		let sql = "DELETE FROM sales WHERE id = 1 RETURNING name";
		let answer = send(&coordinator, &planner, sql, QueryId::new()).await;
		assert!(recorded(&answer, "refused (RowChanged)"), "got {answer:?}");
		assert_eq!(recorder.events(), ["look-up"]);
		let left = concat_query(
			&coordinator,
			&planner,
			"SELECT name FROM sales WHERE id = 1",
		)
		.await;
		assert_eq!(string_column(&left, 0).value(0), "a");
	}
}
