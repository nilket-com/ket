//! Result digests for a fixed SQL and Rune corpus over a six-table dataset, pinned in
//! `tests/fixtures/behaviour/result_digests.txt`.
//!
//! The dataset holds nulls, duplicates, Utf8, Date32, Decimal128 and Float64 columns. It is
//! seeded straight into `InMemoryTableStorage` through tables created in `MockCatalog`,
//! because CREATE TABLE has no DECIMAL column type. SQL runs through `QueryCoordinator`;
//! Rune runs `RuneEngine::execute_script`, then `bind`, then `Executor::execute_bound`.
//!
//! Every case declares its outcome before anything runs. An `ok` case records the result's
//! digest, row count and schema; a `refused` case records the error's Display. A result is
//! digested sorted (`SortPolicy::FullRowLex`) unless the statement orders by a unique key,
//! when it is digested in the order it was returned (`SortPolicy::None`).
//!
//! The SQL cases run in declared order. The data-changing statements come last and change
//! only the tables they create, so every read sees the seeded dataset.
use std::sync::Arc;

use arrow::array::{ArrayRef, Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use toron::binder::{PlannerConfig, bind};
use toron::catalog::{Catalog, MockCatalog, TableRef};
use toron::coordinator::QueryCoordinator;
use toron::distributed::determinism::{SortPolicy, canonical_arrow_ipc_digest};
use toron::distributed::identity::QueryId;
use toron::exec::Executor;
use toron::ir::SessionId;
use toron::rune_engine::{RuneEngine, RuneSandboxConfig};
use toron::sql_planner::SqlPlanner;
use toron::storage::{InMemoryTableStorage, StorageWrite, TenantId, WriteRequest};

#[path = "support/fixture_file.rs"]
mod fixture_file;

use fixture_file::{FixtureFile, Outcome, hex};

const FIXTURE: &str = "behaviour/result_digests.txt";

/// How a result is digested.
#[derive(Clone, Copy)]
enum RowOrder {
	/// Sorted first: the statement leaves its row order open.
	Sorted,
	/// As returned: the statement orders by a unique key.
	AsReturned,
}

struct Case {
	name: &'static str,
	outcome: Outcome,
	order: RowOrder,
	text: &'static str,
}

const fn ok(name: &'static str, text: &'static str) -> Case {
	Case {
		name,
		outcome: Outcome::Ok,
		order: RowOrder::Sorted,
		text,
	}
}

const fn ordered(name: &'static str, text: &'static str) -> Case {
	Case {
		name,
		outcome: Outcome::Ok,
		order: RowOrder::AsReturned,
		text,
	}
}

const fn refused(name: &'static str, text: &'static str) -> Case {
	Case {
		name,
		outcome: Outcome::Refused,
		order: RowOrder::Sorted,
		text,
	}
}

const SQL_CASES: [Case; 40] = [
	ok(
		"sql.01.filter_eq",
		"SELECT id, name, region FROM customers WHERE region = 'east'",
	),
	ok(
		"sql.02.filter_null_or",
		"SELECT id, name, region FROM customers WHERE region IS NULL OR name IS NULL",
	),
	ok(
		"sql.03.filter_date",
		"SELECT id, ordered, status FROM orders WHERE ordered >= DATE '2024-03-01'",
	),
	ok(
		"sql.04.projection_arithmetic",
		"SELECT order_id, line, quantity * 10 + line AS weighted FROM order_lines",
	),
	ok(
		"sql.05.projection_decimal_date",
		"SELECT id, credit, signup FROM customers",
	),
	ok(
		"sql.06.inner_join",
		"SELECT o.id, c.name, o.amount FROM orders o JOIN customers c ON o.customer_id = c.id",
	),
	ok(
		"sql.07.left_join",
		"SELECT customers.id, customers.name, orders.id AS order_id \
		 FROM customers LEFT JOIN orders ON orders.customer_id = customers.id",
	),
	ok(
		"sql.08.right_join",
		"SELECT customers.name, orders.id AS order_id \
		 FROM customers RIGHT JOIN orders ON orders.customer_id = customers.id",
	),
	ok(
		"sql.09.full_join",
		"SELECT customers.id AS customer_id, orders.id AS order_id \
		 FROM customers FULL JOIN orders ON orders.customer_id = customers.id",
	),
	// Refused: the binder admits a CROSS JOIN only with a broadcast-eligible build side under
	// the broadcast cap (binder/join.rs:888). These tables carry no size facts, so neither side
	// is eligible. The S0 capture at 7d1b1407 observed this refusal.
	refused(
		"sql.10.cross_join",
		"SELECT regions.region, products.id FROM regions CROSS JOIN products",
	),
	ok(
		"sql.11.semi_join",
		"SELECT * FROM customers SEMI JOIN orders ON orders.customer_id = customers.id",
	),
	ok(
		"sql.12.anti_join",
		"SELECT * FROM customers ANTI JOIN orders ON orders.customer_id = customers.id",
	),
	ok(
		"sql.13.multi_join",
		"SELECT l.order_id, l.line, c.name, p.name AS product \
		 FROM order_lines l \
		 JOIN orders o ON l.order_id = o.id \
		 JOIN customers c ON o.customer_id = c.id \
		 JOIN products p ON l.product_id = p.id",
	),
	ok(
		"sql.14.group_having",
		"SELECT customer_id, COUNT(*) AS order_count, SUM(amount) AS total \
		 FROM orders GROUP BY customer_id HAVING COUNT(*) > 1",
	),
	ok(
		"sql.15.group_float",
		"SELECT category, COUNT(*) AS n, MIN(price) AS low, MAX(price) AS high, \
		 AVG(price) AS mean FROM products GROUP BY category",
	),
	ok(
		"sql.16.count_distinct",
		"SELECT region, COUNT(DISTINCT name) AS names FROM customers GROUP BY region",
	),
	ok(
		"sql.17.window_row_number",
		"SELECT id, region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY id) AS rn \
		 FROM customers",
	),
	ok(
		"sql.18.window_rank",
		"SELECT order_id, line, \
		 RANK() OVER (PARTITION BY order_id ORDER BY quantity) AS r, \
		 DENSE_RANK() OVER (PARTITION BY order_id ORDER BY quantity) AS dr \
		 FROM order_lines",
	),
	ok(
		"sql.19.window_running_sum",
		"SELECT order_id, line, \
		 SUM(quantity) OVER (PARTITION BY order_id ORDER BY line) AS running \
		 FROM order_lines",
	),
	ordered(
		"sql.20.order_limit",
		"SELECT id, name, region FROM customers ORDER BY region, id LIMIT 5",
	),
	ordered(
		"sql.21.order_desc_offset",
		"SELECT id, amount FROM orders ORDER BY id DESC LIMIT 4 OFFSET 2",
	),
	ok(
		"sql.22.case_searched",
		"SELECT order_id, line, \
		 CASE WHEN quantity >= 5 THEN 'bulk' WHEN quantity >= 2 THEN 'multi' \
		 ELSE 'single' END AS size \
		 FROM order_lines",
	),
	ok(
		"sql.23.case_simple_coalesce",
		"SELECT id, CASE region WHEN 'east' THEN 1 WHEN 'west' THEN 2 ELSE 0 END AS code, \
		 COALESCE(name, 'unknown') AS display, NULLIF(region, 'north') AS trimmed \
		 FROM customers",
	),
	ok(
		"sql.24.exists",
		"SELECT id, name FROM customers \
		 WHERE EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)",
	),
	ok(
		"sql.25.not_exists",
		"SELECT id, name FROM products \
		 WHERE NOT EXISTS \
		 (SELECT 1 FROM order_lines WHERE order_lines.product_id = products.id)",
	),
	ok(
		"sql.26.in_subquery",
		"SELECT id, status FROM orders \
		 WHERE customer_id IN (SELECT id FROM customers WHERE region = 'east')",
	),
	ok(
		"sql.27.union_all",
		"SELECT customer_id FROM orders UNION ALL SELECT customer_id FROM events",
	),
	ok(
		"sql.28.union_distinct",
		"SELECT category FROM products UNION SELECT kind FROM events",
	),
	ok(
		"sql.29.except",
		"SELECT customer_id FROM events EXCEPT SELECT customer_id FROM orders",
	),
	ok(
		"sql.30.distinct",
		"SELECT DISTINCT region, name FROM customers",
	),
	ok(
		"sql.31.cte",
		"WITH busy AS (SELECT order_id, SUM(quantity) AS units FROM order_lines GROUP BY order_id) \
		 SELECT order_id, units FROM busy WHERE units > 3",
	),
	ok(
		"sql.32.ctas",
		"CREATE TABLE status_counts AS SELECT status, COUNT(*) AS n FROM orders GROUP BY status",
	),
	ok(
		"sql.33.ctas_readback",
		"SELECT status, n FROM status_counts",
	),
	// Refused: CREATE TABLE has no DECIMAL column type.
	refused(
		"sql.34.create_decimal_column",
		"CREATE TABLE prices (id BIGINT NOT NULL, price DECIMAL(12, 2))",
	),
	ok(
		"sql.35.create_table",
		"CREATE TABLE ledger (id BIGINT NOT NULL PRIMARY KEY, label TEXT, units BIGINT)",
	),
	ok(
		"sql.36.insert_select",
		"INSERT INTO ledger (id, label, units) SELECT id, category, id * 10 FROM products",
	),
	ok(
		"sql.37.insert_readback",
		"SELECT id, label, units FROM ledger",
	),
	ok("sql.38.delete", "DELETE FROM status_counts WHERE n < 3"),
	ok(
		"sql.39.delete_readback",
		"SELECT status, n FROM status_counts",
	),
	ok(
		"sql.40.update",
		"UPDATE ledger SET label = 'reviewed', units = units + 1 WHERE id = 2",
	),
];

const RUNE_CASES: [Case; 12] = [
	ok(
		"rune.01.filter_eq",
		r#"pub fn main(ctx) {
    ctx.table("orders").filter(col("status").eq(lit_str("open")))
}"#,
	),
	ok(
		"rune.02.filter_project",
		r#"pub fn main(ctx) {
    ctx.table("order_lines")
        .filter(col("quantity").gt(lit_i64(2)))
        .project([col("order_id"), col("line"), col("quantity")])
}"#,
	),
	ok(
		"rune.03.is_null",
		r#"pub fn main(ctx) {
    ctx.table("customers").filter(col("region").is_null())
}"#,
	),
	ok(
		"rune.04.in_list",
		r#"pub fn main(ctx) {
    ctx.table("orders").filter(col("status").in_list([lit_str("open"), lit_str("returned")]))
}"#,
	),
	ok(
		"rune.05.like",
		r#"pub fn main(ctx) {
    ctx.table("products").filter(col("name").like("w%"))
}"#,
	),
	ok(
		"rune.06.group_aggregate",
		r#"pub fn main(ctx) {
    ctx.table("products").aggregate([col("category")], [sum(col("price")), count_all()])
}"#,
	),
	ok(
		"rune.07.global_aggregate",
		r#"pub fn main(ctx) {
    ctx.table("order_lines").aggregate([], [sum(col("quantity")), count_all()])
}"#,
	),
	ordered(
		"rune.08.sort_limit",
		r#"pub fn main(ctx) {
    ctx.table("customers").sort([col("id").desc()]).limit(3)
}"#,
	),
	ok(
		"rune.09.join_project",
		r#"pub fn main(ctx) {
    ctx.table("orders").alias("o")
        .join(
            ctx.table("customers").alias("c"),
            qcol("o", "customer_id").eq(qcol("c", "id"))
        )
        .project_named([
            qcol("o", "id").named("order_id"),
            qcol("c", "name").named("customer"),
        ])
}"#,
	),
	ok(
		"rune.10.case",
		r#"pub fn main(ctx) {
    ctx.table("order_lines").project([
        col("order_id"),
        col("line"),
        case([when(col("quantity").gt(lit_i64(4)), lit_str("bulk"))], lit_str("small")),
    ])
}"#,
	),
	ok(
		"rune.11.window",
		r#"pub fn main(ctx) {
    ctx.table("customers").window([col("region")], [col("id").asc()], [row_number().named("rn")])
}"#,
	),
	ok(
		"rune.12.sql",
		r#"pub fn main(ctx) {
    ctx.sql("SELECT region, COUNT(*) AS n FROM customers GROUP BY region")
}"#,
	),
];

// ---------------------------------------------------------------------------
// The dataset
// ---------------------------------------------------------------------------

fn decimal(values: Vec<Option<i128>>) -> ArrayRef {
	let array = Decimal128Array::from(values)
		.with_precision_and_scale(12, 2)
		.expect("Decimal128(12, 2) values");
	Arc::new(array)
}

fn nullable(name: &str, data_type: DataType) -> Field {
	Field::new(name, data_type, true)
}

fn required(name: &str, data_type: DataType) -> Field {
	Field::new(name, data_type, false)
}

/// The six tables: `(name, fields, columns)`.
fn dataset() -> Vec<(&'static str, Vec<Field>, Vec<ArrayRef>)> {
	let decimal_type = DataType::Decimal128(12, 2);
	vec![
		(
			"customers",
			vec![
				required("id", DataType::Int64),
				nullable("name", DataType::Utf8),
				nullable("region", DataType::Utf8),
				nullable("signup", DataType::Date32),
				nullable("credit", decimal_type.clone()),
			],
			vec![
				Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8])),
				Arc::new(StringArray::from(vec![
					Some("Ada"),
					Some("Bo"),
					Some("Cy"),
					None,
					Some("Ada"),
					Some("Di"),
					Some("Ed"),
					Some("Bo"),
				])),
				Arc::new(StringArray::from(vec![
					Some("east"),
					Some("west"),
					Some("east"),
					Some("north"),
					None,
					Some("west"),
					Some("south"),
					Some("east"),
				])),
				Arc::new(Date32Array::from(vec![
					Some(19_723),
					Some(19_754),
					None,
					Some(19_800),
					Some(19_723),
					Some(19_900),
					Some(19_950),
					None,
				])),
				decimal(vec![
					Some(150_000),
					None,
					Some(25_050),
					Some(0),
					Some(9_999),
					None,
					Some(-1_225),
					Some(30_000),
				]),
			],
		),
		(
			"orders",
			vec![
				required("id", DataType::Int64),
				nullable("customer_id", DataType::Int64),
				nullable("amount", decimal_type),
				required("ordered", DataType::Date32),
				nullable("status", DataType::Utf8),
			],
			vec![
				Arc::new(Int64Array::from(vec![
					101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112,
				])),
				Arc::new(Int64Array::from(vec![
					Some(1),
					Some(1),
					Some(2),
					Some(3),
					None,
					Some(5),
					Some(6),
					Some(9),
					Some(1),
					None,
					Some(7),
					Some(3),
				])),
				decimal(vec![
					Some(12_000),
					Some(8_050),
					None,
					Some(4_200),
					Some(1_500),
					Some(20_000),
					Some(0),
					Some(3_333),
					Some(12_000),
					None,
					Some(7_525),
					Some(4_200),
				]),
				Arc::new(Date32Array::from(vec![
					19_730, 19_760, 19_790, 19_800, 19_805, 19_810, 19_840, 19_850, 19_860, 19_870,
					19_900, 19_910,
				])),
				Arc::new(StringArray::from(vec![
					Some("open"),
					Some("shipped"),
					Some("shipped"),
					Some("returned"),
					Some("open"),
					None,
					Some("shipped"),
					Some("open"),
					Some("shipped"),
					None,
					Some("open"),
					Some("returned"),
				])),
			],
		),
		(
			"products",
			vec![
				required("id", DataType::Int64),
				required("name", DataType::Utf8),
				nullable("category", DataType::Utf8),
				nullable("price", DataType::Float64),
			],
			vec![
				Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
				Arc::new(StringArray::from(vec![
					"widget",
					"wrench",
					"gadget",
					"doohickey",
					"whistle",
					"gizmo",
				])),
				Arc::new(StringArray::from(vec![
					Some("tools"),
					Some("tools"),
					Some("toys"),
					None,
					Some("toys"),
					Some("tools"),
				])),
				Arc::new(Float64Array::from(vec![
					Some(12.5),
					Some(30.0),
					Some(8.25),
					None,
					Some(3.0),
					Some(12.5),
				])),
			],
		),
		(
			"order_lines",
			vec![
				required("order_id", DataType::Int64),
				required("line", DataType::Int64),
				nullable("product_id", DataType::Int64),
				required("quantity", DataType::Int64),
				nullable("discount", DataType::Float64),
			],
			vec![
				Arc::new(Int64Array::from(vec![
					101, 101, 102, 103, 103, 103, 104, 105, 106, 106, 107, 108, 109, 111, 112, 112,
				])),
				Arc::new(Int64Array::from(vec![
					1, 2, 1, 1, 2, 3, 1, 1, 1, 2, 1, 1, 1, 1, 1, 2,
				])),
				Arc::new(Int64Array::from(vec![
					Some(1),
					Some(3),
					Some(2),
					Some(1),
					Some(5),
					None,
					Some(3),
					Some(6),
					Some(2),
					Some(1),
					Some(5),
					Some(3),
					Some(1),
					Some(2),
					Some(3),
					Some(7),
				])),
				Arc::new(Int64Array::from(vec![
					3, 1, 2, 5, 5, 1, 2, 4, 1, 6, 2, 3, 3, 2, 2, 1,
				])),
				Arc::new(Float64Array::from(vec![
					Some(0.0),
					None,
					Some(0.1),
					Some(0.0),
					Some(0.05),
					None,
					Some(0.0),
					Some(0.2),
					None,
					Some(0.0),
					Some(0.0),
					Some(0.15),
					Some(0.0),
					None,
					Some(0.0),
					Some(0.0),
				])),
			],
		),
		(
			"regions",
			vec![
				required("region", DataType::Utf8),
				nullable("zone", DataType::Utf8),
				nullable("quota", DataType::Int64),
			],
			vec![
				Arc::new(StringArray::from(vec!["east", "west", "north", "central"])),
				Arc::new(StringArray::from(vec![
					Some("coastal"),
					Some("coastal"),
					None,
					Some("inland"),
				])),
				Arc::new(Int64Array::from(vec![Some(100), Some(80), Some(50), None])),
			],
		),
		(
			"events",
			vec![
				required("id", DataType::Int64),
				nullable("customer_id", DataType::Int64),
				nullable("kind", DataType::Utf8),
				nullable("score", DataType::Float64),
				nullable("happened", DataType::Date32),
			],
			vec![
				Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10])),
				Arc::new(Int64Array::from(vec![
					Some(1),
					Some(1),
					Some(2),
					None,
					Some(3),
					Some(9),
					Some(5),
					Some(5),
					None,
					Some(8),
				])),
				Arc::new(StringArray::from(vec![
					Some("visit"),
					Some("visit"),
					Some("click"),
					Some("visit"),
					None,
					Some("click"),
					Some("purchase"),
					Some("purchase"),
					None,
					Some("visit"),
				])),
				Arc::new(Float64Array::from(vec![
					Some(1.5),
					Some(1.5),
					Some(2.0),
					None,
					Some(0.5),
					Some(2.0),
					Some(10.0),
					Some(10.0),
					None,
					Some(3.25),
				])),
				Arc::new(Date32Array::from(vec![
					Some(19_730),
					Some(19_730),
					Some(19_760),
					Some(19_770),
					None,
					Some(19_800),
					Some(19_810),
					Some(19_810),
					None,
					Some(19_900),
				])),
			],
		),
	]
}

/// Create each table in the catalog and write its rows straight into storage.
async fn seed(catalog: &MockCatalog, storage: &InMemoryTableStorage) {
	for (name, fields, columns) in dataset() {
		let schema = Arc::new(Schema::new(fields));
		let binding = catalog
			.create_table(&TableRef::new(name), schema, false)
			.await
			.unwrap_or_else(|error| panic!("create table {name}: {error}"));
		let payload = RecordBatch::try_new(binding.schema.clone(), columns)
			.unwrap_or_else(|error| panic!("rows of {name}: {error}"));
		let request = WriteRequest {
			session_id: SessionId(1),
			query_id: QueryId::from_u128(1),
			tenant_id: TenantId(1),
			table_id: binding.local_table_id,
			table_object_id: binding.table,
			physical_descriptor_fingerprint: binding.fingerprint,
			payload,
			payload_origin: toron::storage::PayloadOrigin::Fixed,
			profile_hint: None,
			trace_context: None,
			operation_id: None,
			deadline: None,
		};
		storage
			.write(request)
			.await
			.unwrap_or_else(|error| panic!("seed table {name}: {error}"));
	}
}

// ---------------------------------------------------------------------------
// Running and recording
// ---------------------------------------------------------------------------

/// `digest=<hex> rows=<n> schema=<name:type[?],...>`, where `?` marks a nullable field.
fn render(batches: &[RecordBatch], order: RowOrder) -> String {
	let policy = match order {
		RowOrder::Sorted => SortPolicy::FullRowLex,
		RowOrder::AsReturned => SortPolicy::None,
	};
	let digest = canonical_arrow_ipc_digest(batches, policy).expect("digest a result");
	let digest = hex(&digest.get());
	let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
	let schema = match batches.first() {
		None => "none".to_string(),
		Some(batch) => batch
			.schema()
			.fields()
			.iter()
			.map(|field| {
				let nullable = if field.is_nullable() { "?" } else { "" };
				format!("{}:{:?}{nullable}", field.name(), field.data_type())
			})
			.collect::<Vec<_>>()
			.join(","),
	};
	format!("digest={digest} rows={rows} schema={schema}")
}

async fn run_sql(coordinator: &QueryCoordinator, sql: &str) -> Result<Vec<RecordBatch>, String> {
	let plan = SqlPlanner::new()
		.plan(sql)
		.map_err(|error| error.to_string())?;
	coordinator
		.execute_query(&plan, None)
		.await
		.map_err(|error| error.to_string())
}

async fn run_rune(
	engine: &RuneEngine,
	config: &RuneSandboxConfig,
	catalog: &MockCatalog,
	executor: &Executor,
	script: &str,
) -> Result<Vec<RecordBatch>, String> {
	let plan = engine
		.execute_script(script, config)
		.await
		.map_err(|error| error.to_string())?;
	let bound = bind(&plan, catalog, &PlannerConfig::default())
		.await
		.map_err(|error| error.to_string())?;
	executor
		.execute_bound(&bound, None)
		.await
		.map_err(|error| error.to_string())
}

#[tokio::test]
async fn sql_and_rune_result_digests() {
	let declared: Vec<(&str, Outcome)> = SQL_CASES
		.iter()
		.chain(RUNE_CASES.iter())
		.map(|case| (case.name, case.outcome))
		.collect();
	let mut fixture = FixtureFile::new(
		env!("CARGO_MANIFEST_DIR"),
		env!("CARGO_PKG_NAME"),
		FIXTURE,
		&declared,
	);

	let catalog = Arc::new(MockCatalog::new());
	let storage = Arc::new(InMemoryTableStorage::new());
	seed(&catalog, &storage).await;
	let coordinator = QueryCoordinator::with_writer_deleter_and_admin(
		catalog.clone(),
		Executor::new(storage.clone()),
		PlannerConfig::default(),
		storage.clone(),
		storage.clone(),
		storage.clone(),
	);

	for case in &SQL_CASES {
		let result = run_sql(&coordinator, case.text).await;
		let order = case.order;
		fixture.result(
			case.name,
			result,
			|batches| render(&batches, order),
			|error| error,
		);
	}

	let config = RuneSandboxConfig::v1_default();
	let engine = RuneEngine::with_config(config).expect("Rune engine");
	let executor = Executor::new(storage.clone());
	for case in &RUNE_CASES {
		let result = run_rune(&engine, &config, &catalog, &executor, case.text).await;
		let order = case.order;
		fixture.result(
			case.name,
			result,
			|batches| render(&batches, order),
			|error| error,
		);
	}

	fixture.finish();
}
