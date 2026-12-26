//! The core test support that adapter tests use (ADR 0767): binder fixtures and helpers moved from binder/tests.rs,
//! the binder-trace assertions moved from lib.rs's tests (ADR 0133 D2 keeps the trace types crate-private), test
//! access to five crate-private or test-only methods, and the evidence names those tests construct. Compiled for
//! tests and under `adapter-test-support`; the crate-root facade re-exports an explicit list.

use super::*;
use crate::catalog::MockCatalog;
use crate::distributed::identity::QueryId;
use crate::ir::{QueryProfileHint, ScalarValue, SessionId, TableId};
use crate::sql_planner::SqlPlanner;
use crate::storage::{InMemoryTableStorage, StorageWrite, TenantId, WriteRequest};
use arrow::array::{
	Array, ArrayRef, BinaryArray, Int32Array, Int64Array, LargeStringArray, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use nilket_primitives::schema::{
	LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
	TableSchemaDescriptor,
};

pub use super::decision_log::{
	OptimizerDecisionKind, OptimizerDecisionOutcome, OptimizerProbeLinearityConsumer,
	OptimizerRuntimeVerdictClass, OptimizerRuntimeVerdictKey, OptimizerRuntimeVerdictProvenance,
};
use super::decision_log::{
	OptimizerProbeLinearityFenceKey, OptimizerRuntimeDecisionKey, OptimizerRuntimeVerdictRow,
};
pub use super::join::ProbeLinearityFence;
pub use super::runtime_evidence::test_checks::{
	decision_flush_write_key_conflict_drops_without_merging,
	expired_flush_write_id_drops_ambiguous_and_degrades,
	invalid_flush_write_identity_drops_through_the_ambiguous_catch_all,
	probe_linearity_flush_write_key_conflict_drops_without_merging,
	verdict_flush_write_key_conflict_drops_without_merging,
	window_flush_write_key_conflict_drops_without_merging,
};
pub use super::runtime_evidence::{OptimizerEvidenceMode, OptimizerEvidenceState};

/// ADR 138: the estimate for each representative batch covers its encoded IPC length. ADR 0760:
/// the encoder is the adapter's, so the adapter test (coordinator/binder_tests.rs) injects it and
/// the estimate stays private to the binder.
pub fn assert_estimates_cover_encoded_payload(encoded_len: impl Fn(&RecordBatch) -> usize) {
	for rows in [1_usize, 8, 1_000] {
		for batch in representative_estimate_batches(rows) {
			let estimate = estimate_materialized_byte_size(
				RowCount::new(u64::try_from(rows).expect("test rows fit u64")),
				batch.schema().as_ref(),
			)
			.expect("representative schema is estimate-supported");
			let encoded = encoded_len(&batch);
			assert!(
				estimate.get() >= u64::try_from(encoded).expect("encoded length fits u64"),
				"estimate {estimate:?} under-counted encoded IPC bytes {encoded} for schema {:?} rows {rows}",
				batch.schema()
			);
		}
	}
}

pub fn auto_broadcast_config(max_build_bytes: u64) -> PlannerConfig {
	PlannerConfig {
		auto_broadcast_max_build_bytes: Some(ByteCount::new(max_build_bytes)),
		..PlannerConfig::default()
	}
}

pub(super) fn seed_table_optimizer_facts(
	catalog: &mut MockCatalog,
	table: &str,
	byte_upper_bound: Option<u64>,
	row_upper_bound: Option<u64>,
	column_ndv: Vec<(ColumnOrdinal, DistinctCountFact)>,
) {
	catalog
		.seed_optimizer_facts(
			&TableRef::new(table),
			TableOptimizerFacts {
				byte_upper_bound: byte_upper_bound.map(ByteCount::new),
				row_upper_bound: row_upper_bound.map(RowCount::new),
				column_ndv: column_ndv.into_iter().collect(),
				column_range: Default::default(),
				column_range_distributions: Default::default(),
				column_heavy_hitters: Default::default(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			},
		)
		.expect("seed optimizer facts");
}

pub(super) fn representative_estimate_batches(rows: usize) -> Vec<RecordBatch> {
	let fixed_schema = Arc::new(Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("amount", DataType::Int32, true),
	]));
	let string_schema = Arc::new(Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("label", DataType::Utf8, true),
	]));
	let binary_schema = Arc::new(Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("payload", DataType::Binary, true),
	]));
	let large_string_schema = Arc::new(Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("description", DataType::LargeUtf8, true),
	]));

	vec![
		RecordBatch::try_new(
			fixed_schema,
			vec![
				Arc::new(Int64Array::from_iter_values(0_i64..rows as i64)) as ArrayRef,
				Arc::new(Int32Array::from_iter_values(
					(0..rows).map(|value| value as i32),
				)) as ArrayRef,
			],
		)
		.expect("fixed-width representative batch"),
		RecordBatch::try_new(
			string_schema,
			vec![
				Arc::new(Int64Array::from_iter_values(0_i64..rows as i64)) as ArrayRef,
				Arc::new(StringArray::from(vec![Some("north"); rows])) as ArrayRef,
			],
		)
		.expect("Utf8 representative batch"),
		RecordBatch::try_new(
			binary_schema,
			vec![
				Arc::new(Int64Array::from_iter_values(0_i64..rows as i64)) as ArrayRef,
				Arc::new(BinaryArray::from_iter_values(vec![b"abc".as_slice(); rows])) as ArrayRef,
			],
		)
		.expect("Binary representative batch"),
		RecordBatch::try_new(
			large_string_schema,
			vec![
				Arc::new(Int64Array::from_iter_values(0_i64..rows as i64)) as ArrayRef,
				Arc::new(LargeStringArray::from(vec![Some("north"); rows])) as ArrayRef,
			],
		)
		.expect("LargeUtf8 representative batch"),
	]
}

pub async fn optimizer_runtime_verdict_rows(
	catalog: &dyn Catalog,
	config: &PlannerConfig,
) -> Vec<Vec<ScalarValue>> {
	let logical = SqlPlanner::new()
		.plan("SELECT * FROM information_schema.optimizer_runtime_verdicts")
		.expect("plan optimizer runtime verdict report");
	let plan = bind(&logical, catalog, config)
		.await
		.expect("bind optimizer runtime verdict report");
	let ExecutionPlan::SystemTable { kind, rows, .. } = plan else {
		panic!("expected optimizer runtime verdict system table, got {plan:?}");
	};
	assert_eq!(
		kind,
		SystemTableKind::InformationSchemaOptimizerRuntimeVerdicts
	);
	rows
}

pub fn optimizer_runtime_verdict_count(
	rows: &[Vec<ScalarValue>],
	kind: &str,
	verdict: &str,
) -> i64 {
	let row = rows
		.iter()
		.find(|row| {
			row[0] == ScalarValue::Utf8(Some(kind.to_string()))
				&& row[1] == ScalarValue::Utf8(Some(verdict.to_string()))
		})
		.unwrap_or_else(|| {
			panic!("missing optimizer runtime verdict row kind={kind} verdict={verdict}: {rows:?}")
		});
	let ScalarValue::Int64(Some(count)) = row[2] else {
		panic!("expected optimizer runtime verdict count, got {:?}", row[2]);
	};
	count
}

pub fn optimizer_runtime_verdict_kind_count(rows: &[Vec<ScalarValue>], kind: &str) -> i64 {
	rows.iter()
		.filter(|row| row[0] == ScalarValue::Utf8(Some(kind.to_string())))
		.map(|row| {
			let ScalarValue::Int64(Some(count)) = row[2] else {
				panic!("expected optimizer runtime verdict count, got {:?}", row[2]);
			};
			count
		})
		.sum()
}

pub fn field_names(schema: &SchemaRef) -> Vec<&str> {
	schema
		.fields()
		.iter()
		.map(|field| field.name().as_str())
		.collect()
}

pub(super) fn star_join_order_catalog() -> MockCatalog {
	let mut catalog = MockCatalog::new();
	catalog
		.register_descriptor(
			TableId(21),
			named_descriptor(
				21,
				"orders",
				Schema::new(vec![
					Field::new("id", DataType::Int64, false),
					Field::new("customer_id", DataType::Int64, false),
					Field::new("product_id", DataType::Int64, false),
					Field::new("store_id", DataType::Int64, false),
				]),
			),
		)
		.expect("register star orders");
	catalog
		.register_descriptor(
			TableId(22),
			named_descriptor(
				22,
				"customers",
				Schema::new(vec![Field::new("id", DataType::Int64, false)]),
			),
		)
		.expect("register star customers");
	catalog
		.register_descriptor(
			TableId(23),
			named_descriptor(
				23,
				"products",
				Schema::new(vec![Field::new("id", DataType::Int64, false)]),
			),
		)
		.expect("register star products");
	catalog
		.register_descriptor(
			TableId(24),
			named_descriptor(
				24,
				"stores",
				Schema::new(vec![Field::new("id", DataType::Int64, false)]),
			),
		)
		.expect("register star stores");

	seed_table_optimizer_facts(
		&mut catalog,
		"orders",
		None,
		Some(100_000),
		vec![
			(ColumnOrdinal(1), DistinctCountFact::Exact(100)),
			(ColumnOrdinal(2), DistinctCountFact::Exact(100)),
			(ColumnOrdinal(3), DistinctCountFact::Exact(100)),
		],
	);
	seed_table_optimizer_facts(
		&mut catalog,
		"customers",
		None,
		Some(5_000),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
	seed_table_optimizer_facts(
		&mut catalog,
		"products",
		None,
		Some(1_000),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
	seed_table_optimizer_facts(
		&mut catalog,
		"stores",
		None,
		Some(100),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
	catalog
}

pub(super) fn hash_star_join_order_catalog() -> MockCatalog {
	let mut catalog = star_join_order_catalog();
	seed_star_join_order_facts_with_bytes(&mut catalog, 8_192, 8_192, 8_192);
	catalog
}

pub(super) fn snowflake_join_order_catalog() -> MockCatalog {
	let mut catalog = MockCatalog::new();
	register_snowflake_join_order_tables(&mut catalog);
	seed_snowflake_join_order_facts(&mut catalog, None, None, None, None, None);
	catalog
}

pub(super) fn register_snowflake_join_order_tables(catalog: &mut MockCatalog) {
	catalog
		.register_descriptor(
			TableId(31),
			named_descriptor(
				31,
				"orders",
				Schema::new(vec![
					Field::new("id", DataType::Int64, false),
					Field::new("customer_id", DataType::Int64, false),
					Field::new("store_id", DataType::Int64, false),
				]),
			),
		)
		.expect("register snowflake orders");
	catalog
		.register_descriptor(
			TableId(32),
			named_descriptor(
				32,
				"customers",
				Schema::new(vec![
					Field::new("id", DataType::Int64, false),
					Field::new("region_id", DataType::Int64, false),
					Field::new("segment_id", DataType::Int64, false),
				]),
			),
		)
		.expect("register snowflake customers");
	catalog
		.register_descriptor(
			TableId(33),
			named_descriptor(
				33,
				"regions",
				Schema::new(vec![Field::new("id", DataType::Int64, false)]),
			),
		)
		.expect("register snowflake regions");
	catalog
		.register_descriptor(
			TableId(34),
			named_descriptor(
				34,
				"segments",
				Schema::new(vec![Field::new("id", DataType::Int64, false)]),
			),
		)
		.expect("register snowflake segments");
	catalog
		.register_descriptor(
			TableId(35),
			named_descriptor(
				35,
				"stores",
				Schema::new(vec![Field::new("id", DataType::Int64, false)]),
			),
		)
		.expect("register snowflake stores");
}

pub(super) fn seed_snowflake_join_order_facts(
	catalog: &mut MockCatalog,
	order_bytes: Option<u64>,
	customer_bytes: Option<u64>,
	region_bytes: Option<u64>,
	segment_bytes: Option<u64>,
	store_bytes: Option<u64>,
) {
	seed_table_optimizer_facts(
		catalog,
		"orders",
		order_bytes,
		Some(100_000),
		vec![
			(ColumnOrdinal(1), DistinctCountFact::Exact(100)),
			(ColumnOrdinal(2), DistinctCountFact::Exact(100)),
		],
	);
	seed_table_optimizer_facts(
		catalog,
		"customers",
		customer_bytes,
		Some(5_000),
		vec![
			(ColumnOrdinal(0), DistinctCountFact::Exact(100)),
			(ColumnOrdinal(1), DistinctCountFact::Exact(100)),
			(ColumnOrdinal(2), DistinctCountFact::Exact(100)),
		],
	);
	seed_table_optimizer_facts(
		catalog,
		"regions",
		region_bytes,
		Some(2_000),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
	seed_table_optimizer_facts(
		catalog,
		"segments",
		segment_bytes,
		Some(100),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
	seed_table_optimizer_facts(
		catalog,
		"stores",
		store_bytes,
		Some(100),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
}

pub(super) fn seed_star_join_order_facts_with_bytes(
	catalog: &mut MockCatalog,
	customer_bytes: u64,
	product_bytes: u64,
	store_bytes: u64,
) {
	seed_table_optimizer_facts(
		catalog,
		"orders",
		Some(64 * 1024 * 1024),
		Some(100_000),
		vec![
			(ColumnOrdinal(1), DistinctCountFact::Exact(100)),
			(ColumnOrdinal(2), DistinctCountFact::Exact(100)),
			(ColumnOrdinal(3), DistinctCountFact::Exact(100)),
		],
	);
	seed_table_optimizer_facts(
		catalog,
		"customers",
		Some(customer_bytes),
		Some(5_000),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
	seed_table_optimizer_facts(
		catalog,
		"products",
		Some(product_bytes),
		Some(1_000),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
	seed_table_optimizer_facts(
		catalog,
		"stores",
		Some(store_bytes),
		Some(100),
		vec![(ColumnOrdinal(0), DistinctCountFact::Exact(100))],
	);
}

pub async fn star_order_execution_fixture() -> (MockCatalog, Arc<InMemoryTableStorage>) {
	let catalog = hash_star_join_order_catalog();
	let storage = Arc::new(InMemoryTableStorage::new());
	for (table_id, descriptor, batch) in star_order_storage_batches() {
		write_star_order_table(storage.as_ref(), table_id, &descriptor, batch).await;
	}
	(catalog, storage)
}

pub async fn snowflake_order_execution_fixture() -> (MockCatalog, Arc<InMemoryTableStorage>) {
	let mut catalog = snowflake_join_order_catalog();
	seed_snowflake_join_order_facts(
		&mut catalog,
		Some(64 * 1024 * 1024),
		Some(8_192),
		Some(8_192),
		Some(8_192),
		Some(8_192),
	);
	let storage = Arc::new(InMemoryTableStorage::new());
	for (table_id, descriptor, batch) in snowflake_order_storage_batches() {
		write_star_order_table(storage.as_ref(), table_id, &descriptor, batch).await;
	}
	(catalog, storage)
}

pub(super) fn star_order_storage_batches() -> Vec<(TableId, TableSchemaDescriptor, RecordBatch)> {
	let orders = named_descriptor(
		21,
		"orders",
		Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("customer_id", DataType::Int64, false),
			Field::new("product_id", DataType::Int64, false),
			Field::new("store_id", DataType::Int64, false),
		]),
	);
	let customers = named_descriptor(
		22,
		"customers",
		Schema::new(vec![Field::new("id", DataType::Int64, false)]),
	);
	let products = named_descriptor(
		23,
		"products",
		Schema::new(vec![Field::new("id", DataType::Int64, false)]),
	);
	let stores = named_descriptor(
		24,
		"stores",
		Schema::new(vec![Field::new("id", DataType::Int64, false)]),
	);
	vec![
		(
			TableId(21),
			orders.clone(),
			record_batch_i64(
				orders.arrow_schema().expect("orders schema").into(),
				vec![
					vec![1, 2, 3, 4],
					vec![10, 20, 10, 30],
					vec![100, 100, 200, 300],
					vec![1000, 2000, 1000, 3000],
				],
			),
		),
		(
			TableId(22),
			customers.clone(),
			record_batch_i64(
				customers.arrow_schema().expect("customers schema").into(),
				vec![vec![10, 20, 30]],
			),
		),
		(
			TableId(23),
			products.clone(),
			record_batch_i64(
				products.arrow_schema().expect("products schema").into(),
				vec![vec![100, 200, 300]],
			),
		),
		(
			TableId(24),
			stores.clone(),
			record_batch_i64(
				stores.arrow_schema().expect("stores schema").into(),
				vec![vec![1000, 2000, 3000]],
			),
		),
	]
}

pub(super) fn snowflake_order_storage_batches() -> Vec<(TableId, TableSchemaDescriptor, RecordBatch)>
{
	let orders = named_descriptor(
		31,
		"orders",
		Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("customer_id", DataType::Int64, false),
			Field::new("store_id", DataType::Int64, false),
		]),
	);
	let customers = named_descriptor(
		32,
		"customers",
		Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("region_id", DataType::Int64, false),
			Field::new("segment_id", DataType::Int64, false),
		]),
	);
	let regions = named_descriptor(
		33,
		"regions",
		Schema::new(vec![Field::new("id", DataType::Int64, false)]),
	);
	let segments = named_descriptor(
		34,
		"segments",
		Schema::new(vec![Field::new("id", DataType::Int64, false)]),
	);
	let stores = named_descriptor(
		35,
		"stores",
		Schema::new(vec![Field::new("id", DataType::Int64, false)]),
	);
	vec![
		(
			TableId(31),
			orders.clone(),
			record_batch_i64(
				orders.arrow_schema().expect("orders schema").into(),
				vec![
					vec![1, 2, 3, 4],
					vec![10, 20, 10, 30],
					vec![1000, 2000, 1000, 1000],
				],
			),
		),
		(
			TableId(32),
			customers.clone(),
			record_batch_i64(
				customers.arrow_schema().expect("customers schema").into(),
				vec![
					vec![10, 20, 30],
					vec![100, 200, 999],
					vec![10_000, 20_000, 30_000],
				],
			),
		),
		(
			TableId(33),
			regions.clone(),
			record_batch_i64(
				regions.arrow_schema().expect("regions schema").into(),
				vec![vec![100, 200]],
			),
		),
		(
			TableId(34),
			segments.clone(),
			record_batch_i64(
				segments.arrow_schema().expect("segments schema").into(),
				vec![vec![10_000, 20_000]],
			),
		),
		(
			TableId(35),
			stores.clone(),
			record_batch_i64(
				stores.arrow_schema().expect("stores schema").into(),
				vec![vec![1000, 2000]],
			),
		),
	]
}

pub(super) fn record_batch_i64(schema: SchemaRef, columns: Vec<Vec<i64>>) -> RecordBatch {
	RecordBatch::try_new(
		schema,
		columns
			.into_iter()
			.map(|values| Arc::new(Int64Array::from(values)) as ArrayRef)
			.collect(),
	)
	.expect("record batch")
}

pub(super) async fn write_star_order_table(
	storage: &InMemoryTableStorage,
	table_id: TableId,
	descriptor: &TableSchemaDescriptor,
	payload: RecordBatch,
) {
	storage
		.write(WriteRequest {
			session_id: SessionId(181),
			query_id: QueryId::from_u128(181),
			tenant_id: TenantId(1),
			table_id,
			table_object_id: descriptor.table_object_id,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			payload,
			payload_origin: crate::storage::PayloadOrigin::Fixed,
			profile_hint: Some(QueryProfileHint::Scan),
			trace_context: None,
			operation_id: None,
			deadline: None,
		})
		.await
		.expect("write star order fixture");
}

pub async fn execute_star_order_query(
	catalog: &MockCatalog,
	storage: Arc<InMemoryTableStorage>,
	sql: &str,
	config: &PlannerConfig,
) -> (SchemaRef, Vec<Vec<Option<i64>>>) {
	let logical = SqlPlanner::new().plan(sql).expect("plan star order SQL");
	let bound = Binder::new(catalog, config)
		.bind_plan(&logical)
		.await
		.expect("bind star order SQL");
	let batches = Executor::new(storage)
		.execute_bound(&bound.plan, None)
		.await
		.expect("execute star order SQL");
	let schema = batches
		.first()
		.map(RecordBatch::schema)
		.unwrap_or_else(|| bound.plan.schema());
	(schema, normalized_i64_rows(&batches))
}

pub fn normalized_i64_rows(batches: &[RecordBatch]) -> Vec<Vec<Option<i64>>> {
	let mut rows = Vec::new();
	for batch in batches {
		let columns = (0..batch.num_columns())
			.map(|idx| {
				batch
					.column(idx)
					.as_any()
					.downcast_ref::<Int64Array>()
					.unwrap_or_else(|| panic!("expected Int64 column {idx}"))
			})
			.collect::<Vec<_>>();
		for row_idx in 0..batch.num_rows() {
			rows.push(
				columns
					.iter()
					.map(|column| {
						if column.is_null(row_idx) {
							None
						} else {
							Some(column.value(row_idx))
						}
					})
					.collect::<Vec<_>>(),
			);
		}
	}
	rows.sort();
	rows
}

pub fn schema_signature(schema: &SchemaRef) -> Vec<(String, DataType)> {
	schema
		.fields()
		.iter()
		.map(|field| (field.name().clone(), field.data_type().clone()))
		.collect()
}

pub fn non_optimal_star_order_project_sql() -> &'static str {
	"SELECT o.id, c.id, p.id, s.id FROM orders o \
	 INNER JOIN customers c ON o.customer_id = c.id \
	 INNER JOIN products p ON o.product_id = p.id \
	 INNER JOIN stores s ON o.store_id = s.id"
}

pub fn non_optimal_snowflake_order_project_sql() -> &'static str {
	"SELECT o.id, c.id, r.id, g.id, s.id FROM orders o \
	 INNER JOIN customers c ON o.customer_id = c.id \
	 INNER JOIN regions r ON c.region_id = r.id \
	 INNER JOIN segments g ON c.segment_id = g.id \
	 INNER JOIN stores s ON o.store_id = s.id"
}

// ADR 193: after the mixed-strategy root actuates, a recognized snowflake reaches the
// observe-only path only when its shape is outside the root actuator's authorized domain. A
// non-scan-linear probe (the fact table arrives via a `LIMIT` subplan) is such a shape: the root
// actuator requires a scan-linear probe to guarantee a fragmentable left-deep plan, so it declines
// with `ProbeNotScanLinear`, while `analyze_snowflake` still recognizes the full
// orders -> {customers -> {regions, segments}, stores} tree. This is the post-193 evidence path the
// observation machinery is exercised against. The `LIMIT` is wider than the fixture's row count, so
// rows and order are preserved.

pub fn preferred_star_order_project_sql() -> &'static str {
	"SELECT o.id, c.id, p.id, s.id FROM orders o \
	 INNER JOIN stores s ON o.store_id = s.id \
	 INNER JOIN products p ON o.product_id = p.id \
	 INNER JOIN customers c ON o.customer_id = c.id"
}

pub(super) fn named_descriptor(id_byte: u8, table: &str, schema: Schema) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new(
		TableObjectId::new([id_byte; 16]),
		1,
		"default",
		table,
		&schema,
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::default_table_spread(),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.expect("descriptor")
}

pub fn multi_key_group_top_k_hash_config() -> PlannerConfig {
	PlannerConfig {
		auto_broadcast_max_build_bytes: Some(ByteCount::new(512 * 1024)),
		..PlannerConfig::default()
	}
}

pub fn multi_key_group_ndv_hash_config() -> PlannerConfig {
	PlannerConfig {
		auto_broadcast_max_build_bytes: Some(ByteCount::new(512 * 1024)),
		..PlannerConfig::default()
	}
}

pub fn multi_key_group_hot_cold_hash_config() -> PlannerConfig {
	PlannerConfig {
		auto_broadcast_max_build_bytes: Some(ByteCount::new(1024 * 1024)),
		..PlannerConfig::default()
	}
}

pub async fn assert_range_disjoint_child_join_binds_parent_as_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &PlannerConfig::default())
		.await
		.expect("bind range-disjoint join with trace");
	assert_eq!(trace.join_decisions.len(), 2);
	match trace.join_decisions[1].reason {
		JoinStrategyDecisionReason::BroadcastEstimated {
			build_side,
			estimated_byte_size,
			threshold,
			..
		} => {
			assert_eq!(build_side, BroadcastBuildSide::Left);
			assert!(estimated_byte_size < threshold);
		}
		other => panic!(
			"expected parent estimated broadcast for range-disjoint child join, got {other:?}"
		),
	}
}

pub async fn assert_skewed_hot_key_binds_as_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &PlannerConfig::default())
		.await
		.expect("bind skewed hot-key join with trace");
	assert_eq!(trace.join_decisions.len(), 1);
	match trace.join_decisions[0].reason {
		JoinStrategyDecisionReason::BroadcastEstimated {
			build_side,
			estimated_byte_size,
			threshold,
			..
		} => {
			assert_eq!(build_side, BroadcastBuildSide::Right);
			assert!(estimated_byte_size < threshold);
		}
		other => panic!("expected estimated broadcast for skewed hot key, got {other:?}"),
	}
}

pub async fn assert_skewed_hot_key_binds_without_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &PlannerConfig::default())
		.await
		.expect("bind heavy-hitter skewed hot-key join with trace");
	assert_eq!(trace.join_decisions.len(), 1);
	assert_eq!(
		trace.join_decisions[0].strategy,
		JoinStrategy::HashPartitioned
	);
	assert!(
		!matches!(
			trace.join_decisions[0].reason,
			JoinStrategyDecisionReason::BroadcastEstimated { .. }
		),
		"heavy-hitter hot key should not bind as BroadcastEstimated: {:?}",
		trace.join_decisions[0].reason
	);
}

pub async fn assert_range_skew_binds_as_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &PlannerConfig::default())
		.await
		.expect("bind range-skew join with trace");
	assert_eq!(trace.join_decisions.len(), 1);
	match trace.join_decisions[0].reason {
		JoinStrategyDecisionReason::BroadcastEstimated {
			build_side,
			estimated_byte_size,
			threshold,
			..
		} => {
			assert_eq!(build_side, BroadcastBuildSide::Right);
			assert!(estimated_byte_size < threshold);
		}
		other => panic!("expected estimated broadcast for range skew, got {other:?}"),
	}
}

pub async fn assert_range_distribution_binds_without_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &range_distribution_hash_config())
		.await
		.expect("bind range-distribution join with trace");
	assert_eq!(trace.join_decisions.len(), 1);
	assert_eq!(
		trace.join_decisions[0].strategy,
		JoinStrategy::HashPartitioned
	);
	assert!(
		!matches!(
			trace.join_decisions[0].reason,
			JoinStrategyDecisionReason::BroadcastEstimated { .. }
		),
		"range distribution should not bind as BroadcastEstimated: {:?}",
		trace.join_decisions[0].reason
	);
}

pub async fn assert_multi_key_group_top_k_binds_without_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &multi_key_group_top_k_hash_config())
		.await
		.expect("bind multi-key group top-k join with trace");
	assert_eq!(trace.join_decisions.len(), 2);
	assert_eq!(
		trace.join_decisions[1].strategy,
		JoinStrategy::HashPartitioned
	);
	assert!(
		!matches!(
			trace.join_decisions[1].reason,
			JoinStrategyDecisionReason::BroadcastEstimated { .. }
		),
		"group top-k child estimate should prevent parent estimated broadcast: {:?}",
		trace.join_decisions[1].reason
	);
}

pub async fn assert_multi_key_group_ndv_binds_without_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &multi_key_group_ndv_hash_config())
		.await
		.expect("bind multi-key group NDV join with trace");
	assert_eq!(trace.join_decisions.len(), 2);
	assert_eq!(
		trace.join_decisions[1].strategy,
		JoinStrategy::HashPartitioned
	);
	assert!(
		!matches!(
			trace.join_decisions[1].reason,
			JoinStrategyDecisionReason::BroadcastEstimated { .. }
		),
		"group NDV child estimate should prevent parent estimated broadcast: {:?}",
		trace.join_decisions[1].reason
	);
}

pub async fn assert_multi_key_group_hot_cold_binds_without_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, &multi_key_group_hot_cold_hash_config())
		.await
		.expect("bind multi-key group hot+cold join with trace");
	assert_eq!(trace.join_decisions.len(), 2);
	assert_eq!(
		trace.join_decisions[1].strategy,
		JoinStrategy::HashPartitioned
	);
	assert!(
		!matches!(
			trace.join_decisions[1].reason,
			JoinStrategyDecisionReason::BroadcastEstimated { .. }
		),
		"group hot+cold child estimate should prevent parent estimated broadcast: {:?}",
		trace.join_decisions[1].reason
	);
}

pub fn range_distribution_hash_config() -> PlannerConfig {
	PlannerConfig {
		auto_broadcast_max_build_bytes: Some(ByteCount::new(32 * 1024)),
		..PlannerConfig::default()
	}
}

/// ADR 193: the mixed-strategy star binds one broadcast edge and one hash edge (lib.rs's distributed test then runs it).
pub async fn assert_plan_mixes_broadcast_and_hash(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
	config: &PlannerConfig,
) {
	let (_bound, trace) = bind_with_trace(plan, catalog, config)
		.await
		.expect("bind mixed star");
	let strategies: Vec<_> = trace.join_decisions.iter().map(|d| d.strategy).collect();
	assert!(
		strategies.contains(&JoinStrategy::Broadcast)
			&& strategies.contains(&JoinStrategy::HashPartitioned),
		"expected a genuinely mixed plan, got {strategies:?}"
	);
}

/// Stale uniform facts leave the parent join an estimated broadcast that builds the left side.
pub async fn assert_stale_uniform_parent_binds_as_left_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
	config: &PlannerConfig,
) {
	let (_uniform_bound, uniform_trace) = bind_with_trace(plan, catalog, config)
		.await
		.expect("bind stale-uniform join-skew baseline");
	assert_eq!(uniform_trace.join_decisions.len(), 2);
	assert!(
		matches!(
			uniform_trace.join_decisions[1].reason,
			JoinStrategyDecisionReason::BroadcastEstimated {
				build_side: BroadcastBuildSide::Left,
				..
			}
		),
		"stale uniform facts should leave the parent join as estimated broadcast: {:?}",
		uniform_trace.join_decisions[1].reason
	);
}

/// A co-hot child estimate makes the parent join hash, never an estimated broadcast.
pub async fn assert_co_hot_parent_hashes_without_estimated_broadcast(
	plan: &LogicalPlan,
	catalog: &dyn Catalog,
	config: &PlannerConfig,
) {
	let (_skew_bound, skew_trace) = bind_with_trace(plan, catalog, config)
		.await
		.expect("bind co-hot join-skew estimate");
	assert_eq!(skew_trace.join_decisions.len(), 2);
	assert_eq!(
		skew_trace.join_decisions[1].strategy,
		JoinStrategy::HashPartitioned
	);
	assert!(
		!matches!(
			skew_trace.join_decisions[1].reason,
			JoinStrategyDecisionReason::BroadcastEstimated { .. }
		),
		"co-hot child estimate should prevent parent estimated broadcast: {:?}",
		skew_trace.join_decisions[1].reason
	);
}

/// Test access to OptimizerRuntimeEvidence::verdict_snapshot.
pub fn verdict_snapshot(evidence: &OptimizerRuntimeEvidence) -> Vec<OptimizerRuntimeVerdictRow> {
	evidence.verdict_snapshot()
}

/// Test access to OptimizerRuntimeEvidence::record_decision.
pub fn record_decision(
	evidence: &OptimizerRuntimeEvidence,
	kind: OptimizerDecisionKind,
	outcome: OptimizerDecisionOutcome,
	provenance: OptimizerRuntimeVerdictProvenance,
) -> Vec<OptimizerRuntimeDecisionKey> {
	evidence.record_decision(kind, outcome, provenance)
}

/// Test access to OptimizerRuntimeEvidence::record_probe_linearity_fence.
pub fn record_probe_linearity_fence(
	evidence: &OptimizerRuntimeEvidence,
	consumer: OptimizerProbeLinearityConsumer,
	fence: ProbeLinearityFence,
) -> OptimizerProbeLinearityFenceKey {
	evidence.record_probe_linearity_fence(consumer, fence)
}
