//! Wendelon ADR 0156 S4: what a ParentDecisions read answers over rows stored at several of
//! a table's schema generations.
//!
//! Every answer comes through the streamed table query and is compared as whole rows, each
//! column's value or NULL, at every node. A repeated row, a missing row and a column in
//! another schema are all wrong data.

use super::append_only::append_only_descriptor;
use super::delete_update_across_generations::{
	alter, as_multi_row, restart_every_member, retained_at, shut_down, spread_single_row,
};
use super::multi_row_delete::{assert_delete_committed, delete_meta_of, identity_of};
use super::offload::{until_offloaded, until_ready};
use super::query_tails::of_objects;
use super::schema_unservable::{apply_directly, with_column};
use super::*;
use crate::network::data_server::proved_rows::ProvedRowFault;
use crate::network::data_server::reader::TestQueryAnswer;
use crate::schema::pbc::{OP_EQ, OP_IS_NOT_NULL, OP_IS_NULL, OP_PROJECT, OP_PUSH_COL, OP_PUSH_STR};
use crate::schema::{
	Identity, MultiRowLayoutDescriptor, RUNTIME_FILTER_KEY_ENCODING_VERSION, ReadStatus,
	RuntimeFilterDescriptor, RuntimeFilterKeyType, RuntimeFilterKind, STORAGE_ROW_KEY_ID_COLUMN,
	TABLE_FIELD_DEFAULT_METADATA_KEY, encode_runtime_filter_key,
	runtime_filter_exact_set_from_encoded_keys,
};
use crate::storage::l2::request_log::{Request, log_requests_under};

/// One row: its columns' values as text, in order; `None` is NULL.
pub(super) type Row = Vec<Option<String>>;

pub(super) fn row<const N: usize>(values: [Option<&str>; N]) -> Row {
	values
		.into_iter()
		.map(|value| value.map(str::to_owned))
		.collect()
}

/// `rows` as a write at `descriptor`'s generation carries them.
pub(super) fn batch_of(descriptor: &TableSchemaDescriptor, rows: &[Row]) -> RecordBatch {
	let schema = Arc::new(descriptor.arrow_schema().unwrap());
	let columns = schema
		.fields()
		.iter()
		.enumerate()
		.map(|(at, field)| {
			let text: StringArray = rows.iter().map(|row| row[at].as_deref()).collect();
			arrow::compute::cast(&text, field.data_type()).unwrap()
		})
		.collect();
	RecordBatch::try_new(schema, columns).unwrap()
}

/// The rows of `batches`, sorted, each value as text.
pub(super) fn rows_of(batches: &[RecordBatch]) -> Vec<Row> {
	let mut rows = Vec::new();
	for batch in batches {
		let columns: Vec<_> = batch
			.columns()
			.iter()
			.map(|column| arrow::compute::cast(column, &DataType::Utf8).unwrap())
			.collect();
		for at in 0..batch.num_rows() {
			rows.push(
				columns
					.iter()
					.map(|column| {
						let column = column.as_any().downcast_ref::<StringArray>().unwrap();
						arrow::array::Array::is_valid(column, at)
							.then(|| column.value(at).to_owned())
					})
					.collect(),
			);
		}
	}
	rows.sort();
	rows
}

pub(super) fn sorted(rows: &[Row]) -> Vec<Row> {
	let mut rows = rows.to_vec();
	rows.sort();
	rows
}

pub(super) fn field(name: &str, data_type: DataType, nullable: bool) -> Field {
	Field::new(name, data_type, nullable)
}

pub(super) fn defaulted(name: &str, data_type: DataType, nullable: bool, default: &str) -> Field {
	Field::new(name, data_type, nullable).with_metadata(
		[(
			TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(),
			default.to_owned(),
		)]
		.into(),
	)
}

/// A table keyed by `id` and placed by identity, at generation 1: `id` and `v`.
pub(super) fn table(name: &str, tag: u8) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([tag; 16]),
		SchemaGeneration::new(1).get(),
		"analytics",
		name,
		&Schema::new(vec![
			field("id", DataType::Int64, false),
			field("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::IdentityProjection,
		RecordLayoutPolicy::SingleRow,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// `previous` at its next generation with `column` nullable.
fn relaxed(previous: &TableSchemaDescriptor, column: &str) -> TableSchemaDescriptor {
	let fields: Vec<Field> = previous
		.arrow_schema()
		.unwrap()
		.fields()
		.iter()
		.map(|field| {
			let nullable = field.is_nullable() || field.name() == column;
			field.as_ref().clone().with_nullable(nullable)
		})
		.collect();
	TableSchemaDescriptor::new_with_layout(
		previous.table_object_id,
		previous.schema_generation + 1,
		&previous.namespace,
		&previous.table_name,
		&Schema::new(fields),
		previous.row_identity_policy.clone(),
		previous.locality_policy.clone(),
		previous.record_layout_policy.clone(),
		previous.evolution_policy,
	)
	.unwrap()
}

/// Creates `descriptor`'s table, applied at every node.
pub(super) async fn create(cluster: &Cluster, descriptor: &TableSchemaDescriptor) {
	apply_directly(cluster, schema_update(descriptor), "the table").await;
	until_settled(cluster, descriptor).await;
	let by = tokio::time::Instant::now() + BOUND;
	for node in NODES {
		while retained_at(cluster, node, descriptor.table_object_id).await != [1] {
			assert!(
				tokio::time::Instant::now() < by,
				"node {node} never applied the table"
			);
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}
}

/// The greatest commit HLC recorded so far, for the next write to carry and so order after.
///
/// A write's commit HLC comes from its own coordinator's clock, the holder of its first
/// row's range, and a write does not read the version it replaces. Two batches that share a
/// key can have two coordinators, so an overwrite that carries no HLC can order below an
/// already acknowledged version. These tests are about the rows' generations, not that order.
async fn latest_commit(cluster: &Cluster) -> HybridTimestamp {
	let leader = cluster.leader().await;
	cluster
		.node(leader)
		.state_machine
		.read_state(|state| {
			state
				.decisions
				.as_ref()
				.into_iter()
				.flat_map(|decisions| decisions.bodies().values())
				.map(|body| body.claim.commit_hlc)
				.max()
		})
		.await
		.unwrap_or_else(bytemuck::Zeroable::zeroed)
}

/// A committed write of `rows` naming `descriptor`'s generation, ordered after every
/// earlier commit; its commit HLC.
pub(super) async fn write(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	rows: &[Row],
	what: &str,
) -> HybridTimestamp {
	write_as(cluster, descriptor, uuid_v7(), rows, what).await
}

/// [`write`] under the identity `client_uuid`, as one issued after a floor jump.
pub(super) async fn write_as(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	client_uuid: [u8; 16],
	rows: &[Row],
	what: &str,
) -> HybridTimestamp {
	let mut meta = write_meta(descriptor, rows.len(), client_uuid);
	meta.client_hlc = latest_commit(cluster).await;
	let response = write_through(
		cluster,
		cluster.leader().await,
		meta,
		batch_of(descriptor, rows),
	)
	.await;
	assert_committed(&response, what);
	assert!(response.write.commit_hlc > meta.client_hlc, "{what}");
	response.write.commit_hlc
}

/// A committed DELETE of the keys `ids` naming `descriptor`'s generation, each a live row.
/// `keyed` is the table's first generation, whose `id` and `v` name a row.
pub(super) async fn delete(
	cluster: &Cluster,
	keyed: &TableSchemaDescriptor,
	descriptor: &TableSchemaDescriptor,
	ids: &[i64],
	what: &str,
) {
	let leader = cluster.leader().await;
	let mut keys: Vec<Identity> = ids
		.iter()
		.map(|id| identity_of(cluster, leader, keyed, *id))
		.collect();
	keys.sort_unstable();
	let response =
		delete_through(cluster, leader, delete_meta_of(descriptor, ids.len()), keys).await;
	assert_delete_committed(&response, what);
	assert_eq!(counts(&response), [ids.len() as u32, 0, 0], "{what}");
}

/// What a query asks beyond its table: a program, a runtime filter, a row limit, and the
/// rows' identities.
#[derive(Default)]
pub(super) struct Asked {
	program: Vec<u8>,
	filter: Option<RuntimeFilterDescriptor>,
	limit: u64,
	identities: bool,
}

impl Asked {
	pub(super) fn of(program: Vec<u8>) -> Self {
		Self {
			program,
			..Self::default()
		}
	}
}

fn ordinal(descriptor: &TableSchemaDescriptor, column: &str) -> u32 {
	let at = descriptor.arrow_schema().unwrap().index_of(column).unwrap();
	u32::try_from(at).unwrap()
}

fn push_column(descriptor: &TableSchemaDescriptor, column: &str) -> Vec<u8> {
	let mut program = vec![OP_PUSH_COL];
	program.extend_from_slice(&ordinal(descriptor, column).to_le_bytes());
	program
}

/// `column = 'value'`.
fn equals(descriptor: &TableSchemaDescriptor, column: &str, value: &str) -> Vec<u8> {
	let mut program = push_column(descriptor, column);
	program.push(OP_PUSH_STR);
	program.extend_from_slice(&u16::try_from(value.len()).unwrap().to_le_bytes());
	program.extend_from_slice(value.as_bytes());
	program.push(OP_EQ);
	program
}

/// `column IS NULL`, or `IS NOT NULL`.
pub(super) fn null(descriptor: &TableSchemaDescriptor, column: &str, is_null: bool) -> Vec<u8> {
	let mut program = push_column(descriptor, column);
	program.push(if is_null { OP_IS_NULL } else { OP_IS_NOT_NULL });
	program
}

/// `program`, then a projection to `columns`.
fn selecting(
	mut program: Vec<u8>,
	descriptor: &TableSchemaDescriptor,
	columns: &[&str],
) -> Vec<u8> {
	program.push(OP_PROJECT);
	program.extend_from_slice(&u16::try_from(columns.len()).unwrap().to_le_bytes());
	for column in columns {
		program.extend_from_slice(&ordinal(descriptor, column).to_le_bytes());
	}
	program
}

/// A runtime filter that keeps a row only when its text `column` is one of `values`.
fn filter_on(
	descriptor: &TableSchemaDescriptor,
	column: &str,
	values: &[&str],
) -> RuntimeFilterDescriptor {
	let values = StringArray::from(values.to_vec());
	let keys = (0..arrow::array::Array::len(&values))
		.map(|at| encode_runtime_filter_key(&values, at).unwrap().unwrap())
		.collect();
	RuntimeFilterDescriptor {
		key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
		key_types: vec![RuntimeFilterKeyType::Utf8],
		probe_key_columns: vec![ordinal(descriptor, column)],
		kind: RuntimeFilterKind::ExactSet(
			runtime_filter_exact_set_from_encoded_keys(keys, 16 * 1024).unwrap(),
		),
		probe_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
	}
}

/// `node`'s answer, asked again only while it is refused as not yet readable there.
async fn ask(
	cluster: &Cluster,
	node: u32,
	descriptor: &TableSchemaDescriptor,
	asked: &Asked,
) -> TestQueryAnswer {
	let by = tokio::time::Instant::now() + BOUND;
	loop {
		let mut meta = query_meta(cluster, node, descriptor);
		meta.row_limit_rows = asked.limit;
		if asked.identities {
			meta.row_identity_projection = crate::client::RowIdentityProjection::APPEND;
		}
		let answer = cluster
			.node(node)
			.data_server
			.table_query_program_for_test(meta, &asked.program, asked.filter.as_ref())
			.await
			.unwrap();
		if answer.status != Some(ReadStatus::BACKPRESSURED) || tokio::time::Instant::now() >= by {
			return answer;
		}
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
	}
}

/// Every node answers OK with exactly `expected`.
pub(super) async fn expect_answer(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	asked: &Asked,
	expected: &[Row],
	what: &str,
) {
	for node in NODES {
		let answer = ask(cluster, node, descriptor, asked).await;
		assert_eq!(
			answer.status,
			Some(ReadStatus::OK),
			"{what}: at {node}: {answer:?}"
		);
		assert_eq!(
			rows_of(&answer.batches),
			sorted(expected),
			"{what}: at {node}"
		);
	}
}

/// Every node reads the whole table as exactly `expected`, each batch in exactly
/// `descriptor`'s schema.
pub(super) async fn expect_rows(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	expected: &[Row],
	what: &str,
) {
	expect_rows_at(cluster, &NODES, descriptor, expected, what).await;
}

/// [`expect_rows`] at `nodes`.
pub(super) async fn expect_rows_at(
	cluster: &Cluster,
	nodes: &[u32],
	descriptor: &TableSchemaDescriptor,
	expected: &[Row],
	what: &str,
) {
	let schema = descriptor.arrow_schema().unwrap();
	for node in nodes.iter().copied() {
		let answer = ask(cluster, node, descriptor, &Asked::default()).await;
		assert_eq!(
			answer.status,
			Some(ReadStatus::OK),
			"{what}: at {node}: {answer:?}"
		);
		for batch in &answer.batches {
			assert_eq!(batch.schema().as_ref(), &schema, "{what}: at {node}");
		}
		assert_eq!(
			rows_of(&answer.batches),
			sorted(expected),
			"{what}: at {node}"
		);
	}
}

/// A column a later ALTER adds, read in rows stored before it and in rows stored after:
/// - nullable with no default: NULL in an old row;
/// - nullable with a default: the default in an old row, while an explicit NULL written at
///   the new generation stays NULL;
/// - NOT NULL with a default, then relaxed at generation 3: the default in an old row, as
///   generation 2 introduced it, and a NULL written at generation 3 stays NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_old_row_reads_each_later_column_as_its_introducing_default_or_null() {
	let (cluster, _, _) = ready().await;

	let g1 = table("nullable", 0x61);
	create(&cluster, &g1).await;
	write(
		&cluster,
		&g1,
		&[row([Some("1"), Some("a")]), row([Some("2"), None])],
		"two rows at g1",
	)
	.await;
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	alter(&cluster, &g1, &g2).await;
	let old = [
		row([Some("1"), Some("a"), None]),
		row([Some("2"), None, None]),
	];
	expect_rows(&cluster, &g2, &old, "a nullable add, old rows only").await;
	let new = [
		row([Some("3"), Some("c"), Some("noted")]),
		row([Some("4"), None, None]),
	];
	write(&cluster, &g2, &new, "two rows at g2").await;
	expect_rows(&cluster, &g2, &[old, new].concat(), "a nullable add").await;

	let g1 = table("nullable_defaulted", 0x62);
	create(&cluster, &g1).await;
	write(&cluster, &g1, &[row([Some("1"), Some("a")])], "g1").await;
	let g2 = with_column(&g1, defaulted("country", DataType::Utf8, true, "US"));
	alter(&cluster, &g1, &g2).await;
	let new = [
		row([Some("2"), Some("b"), None]),
		row([Some("3"), Some("c"), Some("CA")]),
	];
	write(&cluster, &g2, &new, "an explicit NULL and a value at g2").await;
	let old = [row([Some("1"), Some("a"), Some("US")])];
	expect_rows(
		&cluster,
		&g2,
		&[&old[..], &new[..]].concat(),
		"a nullable add with a default",
	)
	.await;

	let g1 = table("required_defaulted", 0x63);
	create(&cluster, &g1).await;
	write(&cluster, &g1, &[row([Some("1"), Some("a")])], "g1").await;
	let g2 = with_column(&g1, defaulted("country", DataType::Utf8, false, "US"));
	alter(&cluster, &g1, &g2).await;
	let mut expected = vec![
		row([Some("1"), Some("a"), Some("US")]),
		row([Some("2"), Some("b"), Some("CA")]),
	];
	write(&cluster, &g2, &expected[1..], "a row at g2").await;
	expect_rows(&cluster, &g2, &expected, "a NOT NULL add with a default").await;
	let g3 = relaxed(&g2, "country");
	alter(&cluster, &g2, &g3).await;
	expect_rows(&cluster, &g3, &expected, "the added column relaxed").await;
	expected.push(row([Some("3"), Some("c"), None]));
	write(&cluster, &g3, &expected[2..], "a NULL at g3").await;
	expect_rows(&cluster, &g3, &expected, "a NULL after the relaxation").await;
	shut_down(cluster).await;
}

/// An ALTER that adds no column: a column relaxed to nullable, and a layout change from
/// SingleRow to MultiRow on an identity-placed table, which keeps every row's position.
/// Old rows read unchanged, in the new schema, beside rows written after.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_relaxation_and_a_position_preserving_layout_change_keep_every_old_row() {
	let (cluster, _, _) = ready().await;

	let wide = table("relaxed", 0x64);
	let g1 = TableSchemaDescriptor::new_with_layout(
		wide.table_object_id,
		1,
		&wide.namespace,
		&wide.table_name,
		&Schema::new(vec![
			field("id", DataType::Int64, false),
			field("v", DataType::Utf8, false),
		]),
		wide.row_identity_policy.clone(),
		wide.locality_policy.clone(),
		wide.record_layout_policy.clone(),
		wide.evolution_policy,
	)
	.unwrap();
	create(&cluster, &g1).await;
	let mut expected = vec![
		row([Some("1"), Some("a")]),
		row([Some("2"), Some("b")]),
		row([Some("3"), None]),
	];
	write(&cluster, &g1, &expected[..2], "rows at g1").await;
	let g2 = relaxed(&g1, "v");
	alter(&cluster, &g1, &g2).await;
	expect_rows(&cluster, &g2, &expected[..2], "relaxed, old rows only").await;
	write(&cluster, &g2, &expected[2..], "a NULL at g2").await;
	expect_rows(&cluster, &g2, &expected, "a relaxation").await;

	let g1 = table("relaid", 0x65);
	create(&cluster, &g1).await;
	expected = (1..=6)
		.map(|id| row([Some(id.to_string().as_str()), Some("single")]))
		.collect();
	write(&cluster, &g1, &expected, "rows at g1").await;
	let g2 = as_multi_row(&g1);
	alter(&cluster, &g1, &g2).await;
	expect_rows(&cluster, &g2, &expected, "relaid, old rows only").await;
	let new: Vec<Row> = (7..=12)
		.map(|id| row([Some(id.to_string().as_str()), Some("multi")]))
		.collect();
	write(&cluster, &g2, &new, "rows at g2").await;
	expected.extend(new);
	expect_rows(&cluster, &g2, &expected, "SingleRow to MultiRow").await;
	shut_down(cluster).await;
}

/// Rows of three generations, under every placement ParentDecisions writes:
/// - an old row's locality is in the latest descriptor's scan ranges, also when a
///   predicate on the locality column narrows them;
/// - an AppendOnly table, whose identities are synthesized, keeps equal old rows apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn three_generations_of_rows_read_exactly_under_every_placement() {
	let (cluster, _, _) = ready().await;
	let spread = spread_single_row();
	let spread_multi_row = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x67; 16]),
		1,
		"analytics",
		"spread_multi_row",
		&spread.arrow_schema().unwrap(),
		spread.row_identity_policy.clone(),
		spread.locality_policy.clone(),
		RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default()),
		spread.evolution_policy,
	)
	.unwrap();
	for g1 in [
		table("identity", 0x66),
		spread,
		spread_multi_row,
		column_located(),
		append_only_descriptor(),
	] {
		let what = g1.table_name.clone();
		create(&cluster, &g1).await;
		let g2 = with_column(&g1, field("note", DataType::Utf8, true));
		let g3 = with_column(&g2, defaulted("score", DataType::Int64, false, "-7"));
		let mut expected = Vec::new();
		// 24 rows at each generation, so that a placement spreads them.
		let values = |generation: i64| {
			(0..24).map(move |at| ((100 * generation + at).to_string(), format!("{at:04}")))
		};
		let rows: Vec<Row> = values(1)
			.map(|(id, v)| row([Some(&id), Some(&v)]))
			.collect();
		write(&cluster, &g1, &rows, &what).await;
		expected.extend(values(1).map(|(id, v)| row([Some(&id), Some(&v), None, Some("-7")])));
		alter(&cluster, &g1, &g2).await;
		let rows: Vec<Row> = values(2)
			.map(|(id, v)| row([Some(&id), Some(&v), Some("g2")]))
			.collect();
		write(&cluster, &g2, &rows, &what).await;
		expected
			.extend(values(2).map(|(id, v)| row([Some(&id), Some(&v), Some("g2"), Some("-7")])));
		alter(&cluster, &g2, &g3).await;
		let rows: Vec<Row> = values(3)
			.map(|(id, v)| row([Some(&id), Some(&v), None, Some("3")]))
			.collect();
		write(&cluster, &g3, &rows, &what).await;
		expected.extend(rows);
		if g1.row_identity_policy == RowIdentityPolicy::AppendOnly {
			// Equal rows, each its own, at the oldest and at the newest generation.
			let equal = row([Some("100"), Some("0000")]);
			write(&cluster, &g1, &[equal.clone(), equal], &what).await;
			let equal = row([Some("100"), Some("0000"), None, Some("-7")]);
			expected.extend([equal.clone(), equal.clone()]);
			write(&cluster, &g3, std::slice::from_ref(&equal), &what).await;
			expected.push(equal);
		}
		expect_rows(&cluster, &g3, &expected, &what).await;
		let selected: Vec<Row> = expected
			.iter()
			.filter(|row| row[1].as_deref() == Some("0007"))
			.cloned()
			.collect();
		assert_eq!(selected.len(), 3, "premise: one row of each generation");
		expect_answer(
			&cluster,
			&g3,
			&Asked::of(equals(&g3, "v", "0007")),
			&selected,
			&format!("{what}: v = '0007'"),
		)
		.await;
	}
	shut_down(cluster).await;
}

/// A write that still names generation 1 replaces the whole row: a later column the
/// overwritten version had a value in reads as a generation-1 row's does, its introducing
/// default or NULL, never the old value.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stale_overwrite_never_brings_back_a_later_columns_old_value() {
	let (cluster, _, _) = ready().await;
	let g1 = table("stale", 0x68);
	create(&cluster, &g1).await;
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	let g3 = with_column(&g2, defaulted("country", DataType::Utf8, false, "US"));
	alter(&cluster, &g1, &g2).await;
	alter(&cluster, &g2, &g3).await;
	let newer = [
		row([Some("1"), Some("new"), Some("noted"), Some("CA")]),
		row([Some("2"), Some("new"), Some("noted"), Some("CA")]),
		row([Some("3"), Some("new"), Some("noted"), Some("CA")]),
	];
	write(
		&cluster,
		&g3,
		&newer,
		"rows with values in the later columns",
	)
	.await;
	expect_rows(&cluster, &g3, &newer, "before the stale writes").await;
	write(
		&cluster,
		&g1,
		&[row([Some("1"), Some("stale")])],
		"naming g1",
	)
	.await;
	write(
		&cluster,
		&g2,
		&[row([Some("2"), Some("stale"), Some("renoted")])],
		"naming g2",
	)
	.await;
	expect_rows(
		&cluster,
		&g3,
		&[
			row([Some("1"), Some("stale"), None, Some("US")]),
			row([Some("2"), Some("stale"), Some("renoted"), Some("US")]),
			newer[2].clone(),
		],
		"after the stale writes",
	)
	.await;
	shut_down(cluster).await;
}

/// DELETEs and overwrites across three generations, then reads: exactly the surviving
/// rows with their own contents, never a deleted or an overwritten one, before and after
/// an unclean restart of every member, and after more of them that follow the restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn deletes_and_overwrites_across_generations_read_exactly_also_after_a_restart() {
	let (mut cluster, _, _) = ready().await;
	let g1 = table("survivors", 0x69);
	create(&cluster, &g1).await;
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	let g3 = with_column(&g2, defaulted("country", DataType::Utf8, false, "US"));
	let first: Vec<Row> = (1..=8)
		.map(|id| row([Some(id.to_string().as_str()), Some("g1")]))
		.collect();
	write(&cluster, &g1, &first, "eight rows at g1").await;
	alter(&cluster, &g1, &g2).await;
	// 2: overwritten at g2; 3: deleted at g2; 4: overwritten at g2.
	write(
		&cluster,
		&g2,
		&[
			row([Some("2"), Some("g2"), Some("second")]),
			row([Some("4"), Some("g2"), Some("second")]),
		],
		"two overwrites at g2",
	)
	.await;
	delete(&cluster, &g1, &g2, &[3], "a g1 row deleted at g2").await;
	alter(&cluster, &g2, &g3).await;
	// 4: overwritten again at g3; 5: deleted at g3, then written again at g3; 6: deleted
	// at g3, then written again by a request that names g1; 7: deleted by one; 8: deleted
	// at g3.
	let third = |id: &str| row([Some(id), Some("g3"), None, Some("CA")]);
	write(&cluster, &g3, &[third("4")], "an overwrite at g3").await;
	delete(
		&cluster,
		&g1,
		&g3,
		&[5, 6, 8],
		"three g1 rows deleted at g3",
	)
	.await;
	write(&cluster, &g3, &[third("5")], "a re-insert at g3").await;
	write(
		&cluster,
		&g1,
		&[row([Some("6"), Some("again")])],
		"a re-insert naming g1",
	)
	.await;
	delete(&cluster, &g1, &g1, &[7], "a g1 row deleted naming g1").await;
	let mut expected = vec![
		row([Some("1"), Some("g1"), None, Some("US")]),
		row([Some("2"), Some("g2"), Some("second"), Some("US")]),
		third("4"),
		third("5"),
		row([Some("6"), Some("again"), None, Some("US")]),
	];
	expect_rows(&cluster, &g3, &expected, "before the restart").await;
	restart_every_member(&mut cluster, &g3).await;
	expect_rows(&cluster, &g3, &expected, "after every member restarted").await;

	delete(&cluster, &g1, &g3, &[1, 4], "deletes after the restart").await;
	write(
		&cluster,
		&g3,
		&[row([Some("2"), Some("g3"), None, Some("CA")])],
		"an overwrite after the restart",
	)
	.await;
	expected = vec![
		third("2"),
		third("5"),
		row([Some("6"), Some("again"), None, Some("US")]),
	];
	expect_rows(&cluster, &g3, &expected, "after both").await;
	shut_down(cluster).await;
}

/// Everything that selects rows or columns sees the projected row: a predicate on a later
/// column (its default, another value, NULL, NOT NULL), a projection to some columns, a
/// runtime filter on a later column, a row limit, and the appended row identity.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn predicates_filters_limits_and_row_identities_see_the_projected_rows() {
	let (cluster, leader, _) = ready().await;
	let g1 = table("selected", 0x6A);
	create(&cluster, &g1).await;
	let old: Vec<Row> = (1..=4)
		.map(|id| row([Some(id.to_string().as_str()), Some("old")]))
		.collect();
	write(&cluster, &g1, &old, "four rows at g1").await;
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	alter(&cluster, &g1, &g2).await;
	let g3 = with_column(&g2, defaulted("country", DataType::Utf8, false, "US"));
	alter(&cluster, &g2, &g3).await;
	let new = [
		row([Some("5"), Some("new"), Some("noted"), Some("US")]),
		row([Some("6"), Some("new"), None, Some("CA")]),
		row([Some("7"), Some("new"), Some("noted"), Some("CA")]),
	];
	write(&cluster, &g3, &new, "three rows at g3").await;
	let all: Vec<Row> = (1..=4)
		.map(|id: i64| row([Some(id.to_string().as_str()), Some("old"), None, Some("US")]))
		.chain(new)
		.collect();
	expect_rows(&cluster, &g3, &all, "every row").await;
	let of = |keep: &dyn Fn(&Row) -> bool| -> Vec<Row> {
		all.iter().filter(|row| keep(row)).cloned().collect()
	};
	let in_us = of(&|row| row[3].as_deref() == Some("US"));
	let in_ca = of(&|row| row[3].as_deref() == Some("CA"));
	let unnoted = of(&|row| row[2].is_none());
	let noted = of(&|row| row[2].is_some());
	assert_eq!(
		[in_us.len(), in_ca.len(), unnoted.len(), noted.len()],
		[5, 2, 5, 2]
	);

	for (program, expected, what) in [
		(equals(&g3, "country", "US"), &in_us, "country = 'US'"),
		(equals(&g3, "country", "CA"), &in_ca, "country = 'CA'"),
		(null(&g3, "note", true), &unnoted, "note IS NULL"),
		(null(&g3, "note", false), &noted, "note IS NOT NULL"),
	] {
		expect_answer(&cluster, &g3, &Asked::of(program), expected, what).await;
	}
	let ids = |rows: &[Row]| -> Vec<Row> { rows.iter().map(|row| vec![row[0].clone()]).collect() };
	expect_answer(
		&cluster,
		&g3,
		&Asked::of(selecting(Vec::new(), &g3, &["id"])),
		&ids(&all),
		"SELECT id",
	)
	.await;
	expect_answer(
		&cluster,
		&g3,
		&Asked::of(selecting(
			equals(&g3, "country", "US"),
			&g3,
			&["note", "id"],
		)),
		&in_us
			.iter()
			.map(|row| vec![row[2].clone(), row[0].clone()])
			.collect::<Vec<_>>(),
		"SELECT note, id WHERE country = 'US'",
	)
	.await;

	for (value, expected) in [("US", &in_us), ("CA", &in_ca)] {
		let asked = Asked {
			filter: Some(filter_on(&g3, "country", &[value])),
			..Asked::default()
		};
		let what = format!("a runtime filter on country of {value}");
		expect_answer(&cluster, &g3, &asked, expected, &what).await;
	}

	for (program, limit, from) in [
		(Vec::new(), 3, &all),
		(Vec::new(), 100, &all),
		(equals(&g3, "country", "US"), 4, &in_us),
	] {
		let asked = Asked {
			program,
			limit,
			..Asked::default()
		};
		for node in NODES {
			let answer = ask(&cluster, node, &g3, &asked).await;
			assert_eq!(answer.status, Some(ReadStatus::OK), "LIMIT {limit}");
			let answered = rows_of(&answer.batches);
			let distinct: std::collections::BTreeSet<&Row> = answered.iter().collect();
			assert_eq!(answered.len(), from.len().min(limit as usize));
			assert_eq!(distinct.len(), answered.len(), "LIMIT {limit} at {node}");
			assert!(
				answered.iter().all(|row| from.contains(row)),
				"LIMIT {limit} at {node}: {answered:?}"
			);
		}
	}

	for (program, expected) in [(Vec::new(), &all), (equals(&g3, "country", "US"), &in_us)] {
		let asked = Asked {
			program,
			identities: true,
			..Asked::default()
		};
		for node in NODES {
			let answer = ask(&cluster, node, &g3, &asked).await;
			assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
			let mut rows = Vec::new();
			for batch in &answer.batches {
				let at = batch.schema().index_of(STORAGE_ROW_KEY_ID_COLUMN).unwrap();
				let identities = batch
					.column(at)
					.as_any()
					.downcast_ref::<arrow::array::FixedSizeBinaryArray>()
					.unwrap()
					.clone();
				let mut batch = batch.clone();
				batch.remove_column(at);
				for (position, answered) in rows_in_order(&batch).into_iter().enumerate() {
					let id: i64 = answered[0].as_deref().unwrap().parse().unwrap();
					assert_eq!(
						identities.value(position),
						identity_of(&cluster, leader, &g1, id).as_bytes(),
						"row {id}'s own identity at {node}"
					);
					rows.push(answered);
				}
			}
			assert_eq!(sorted(&rows), sorted(expected), "with identities at {node}");
		}
	}
	shut_down(cluster).await;
}

/// The rows of one batch, in its order.
fn rows_in_order(batch: &RecordBatch) -> Vec<Row> {
	(0..batch.num_rows())
		.flat_map(|at| rows_of(&[batch.slice(at, 1)]))
		.collect()
}

/// Offloaded rows, one per object, with the projected fast path on:
/// - a predicate on a later column never prunes an old row's object by statistics, whose
///   block names another generation, while it does prune one of the latest generation whose
///   value cannot match;
/// - an old row is read whole: the query asks for its object's size and tail once, as the
///   proof needs them, and nothing more, while a row of the latest generation also takes
///   the projected fast path's own requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_offloaded_old_row_is_neither_pruned_by_statistics_nor_read_by_the_fast_path() {
	let root = crate::test_support::TestDir::new("mixed-generations-l2");
	let path = root.to_path_buf();
	let log = log_requests_under(&path);
	let (cluster, leader, _) = ready_with(Cluster::start_with(move |_, cfg| {
		cfg.l2 = Some(crate::storage::ObjectStoreConfig::LocalFs { root: path.clone() });
		cfg.tiering.scan_interval = std::time::Duration::from_millis(200);
		cfg.tiering.op_driver_interval = std::time::Duration::from_millis(200);
		// A slab coming home would change the counted requests.
		cfg.rehydration.promote_after_l2_reads = 0;
		cfg.l2_column_fetch.enabled = true;
		cfg.l2_column_fetch.min_record_bytes = crate::schema::RecordBodyByteLen::new(1);
		None
	}))
	.await;
	let g1 = table("offloaded", 0x6B);
	create(&cluster, &g1).await;
	let g2 = with_column(&g1, defaulted("country", DataType::Utf8, false, "US"));
	let mut stored = Vec::new();
	let rows = [
		(&g1, row([Some("1"), Some("old")])),
		(&g2, row([Some("2"), Some("new"), Some("CA")])),
		(&g2, row([Some("3"), Some("new"), Some("US")])),
	];
	for (at, (descriptor, written)) in rows.iter().enumerate() {
		if at == 1 {
			alter(&cluster, &g1, &g2).await;
		}
		let hlc = write(
			&cluster,
			descriptor,
			std::slice::from_ref(written),
			"one row",
		)
		.await;
		let mut sealed = std::collections::BTreeMap::new();
		for node in NODES {
			sealed.insert(
				node,
				cluster.node(node).slab.force_seal_active_for_test().await,
			);
		}
		for node in NODES {
			until_offloaded(&cluster, node, sealed[&node], "one row, one object").await;
		}
		let uri = cluster
			.node(leader)
			.slab
			.tier_pointer(sealed[&leader])
			.await
			.expect("the leader's pointer")
			.l2_uri;
		let id = at as i64 + 1;
		stored.push(((identity_of(&cluster, leader, &g1, id), hlc), uri));
	}
	for node in NODES {
		until_ready(&cluster, node, "before the queries").await;
	}
	let in_us = equals(&g2, "country", "US");
	let mut kept = Vec::new();
	for (version, _) in &stored {
		kept.push(
			cluster
				.node(leader)
				.data_server
				.stats_may_match_for_test(TenantId::ZERO, &g2, &in_us, *version)
				.await
				.unwrap(),
		);
	}
	assert_eq!(
		kept,
		[true, false, true],
		"the old row's object, then generation 2's CA and US ones"
	);

	let expected = [
		row([Some("1"), Some("old"), Some("US")]),
		row([Some("3"), Some("new"), Some("US")]),
	];
	expect_answer(
		&cluster,
		&g2,
		&Asked::of(in_us.clone()),
		&expected,
		"country = 'US'",
	)
	.await;
	let uris: Vec<String> = stored.into_iter().map(|(_, uri)| uri).collect();
	log.take();
	let answer = ask(&cluster, leader, &g2, &Asked::of(in_us)).await;
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(rows_of(&answer.batches), sorted(&expected));
	let requests = of_objects(&log, &uris);
	let of = |uri: &String| -> Vec<&Request> {
		requests
			.iter()
			.filter(|request| match request {
				Request::Head(named) | Request::Range(named, _, _) | Request::Whole(named) => {
					named == uri
				}
			})
			.collect()
	};
	assert!(
		matches!(
			of(&uris[0]).as_slice(),
			[Request::Head(_), Request::Range(_, 0, _)]
		),
		"the old row's object is asked for one size and one tail: {:?}",
		of(&uris[0])
	);
	assert!(
		of(&uris[2]).len() > 2,
		"premise: the fast path reads the latest generation's row: {:?}",
		of(&uris[2])
	);
	shut_down(cluster).await;
}

/// D3: a proved row is never left out of a successful answer. A row that is not its own
/// key's after its projection, and a row handed over twice, each refuse the statement as
/// QUERY_EXECUTION_FAILED; the cause names the table, and for the first the row's
/// generation. The next statement answers every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_mismatched_or_repeated_proved_row_refuses_the_statement() {
	let (cluster, leader, _) = ready().await;
	let g1 = table("refused", 0x6C);
	create(&cluster, &g1).await;
	write(&cluster, &g1, &[row([Some("1"), Some("old")])], "g1").await;
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	alter(&cluster, &g1, &g2).await;
	write(
		&cluster,
		&g2,
		&[row([Some("2"), Some("new"), Some("noted")])],
		"g2",
	)
	.await;
	let expected = [
		row([Some("1"), Some("old"), None]),
		row([Some("2"), Some("new"), Some("noted")]),
	];
	expect_rows(&cluster, &g2, &expected, "before the faults").await;
	for (fault, cause) in [
		(
			ProvedRowFault::MisnameAnEarliestRow,
			"table analytics.refused: a proved row stored at generation 1 cannot be answered at \
			 generation 2: it does not match the read's descriptor",
		),
		(
			ProvedRowFault::RepeatARow,
			"table analytics.refused: a proved row repeats",
		),
	] {
		let server = &cluster.node(leader).data_server;
		let armed = || server.decision_peer_for_test().proved_row_fault.clone();
		*armed().lock().unwrap() = Some(fault);
		let (answer, capture) = server
			.table_query_captured_for_test(query_meta(&cluster, leader, &g2))
			.await;
		let answer = answer.unwrap();
		assert!(armed().lock().unwrap().is_none(), "{fault:?} was reached");
		assert_eq!(
			answer.status,
			Some(ReadStatus::QUERY_EXECUTION_FAILED),
			"{fault:?}: {answer:?}{}",
			capture.report()
		);
		assert!(
			capture.report().contains(cause),
			"{fault:?}: {}",
			capture.report()
		);
		expect_rows(&cluster, &g2, &expected, "after the fault").await;
	}
	shut_down(cluster).await;
}
