//! Wendelon ADR 0201: a table query whose program names its keys proves only their rows, and
//! a table of more than 65,536 versions is read at all.
//!
//! What is counted, by the asked node's store, is the frames the query's proof read. The
//! counted table stores one row in a frame, so the count is the rows proved. Counts, never
//! time.

use super::delete_update_across_generations::{alter, shut_down, spread_single_row};
use super::mixed_generation_reads::{Row, batch_of, create, field, rows_of, sorted, table};
use super::multi_row_delete::{assert_delete_committed, delete_meta_of, identity_of};
use super::schema_unservable::with_column;
use super::*;
use crate::network::data_server::reader::TestQueryAnswer;
use crate::schema::ReadStatus;
use crate::schema::pbc::{OP_EQ, OP_IN_LIST, OP_OR, OP_PUSH_COL, OP_PUSH_INT};

/// The program `id = id0` for one key, `id IN (...)` for several; `id` is column 0.
fn by_key(ids: &[i64]) -> Vec<u8> {
	let mut program = vec![OP_PUSH_COL];
	program.extend_from_slice(&0u32.to_le_bytes());
	for id in ids {
		program.push(OP_PUSH_INT);
		program.extend_from_slice(&id.to_le_bytes());
	}
	if ids.len() == 1 {
		program.push(OP_EQ);
	} else {
		program.push(OP_IN_LIST);
		program.extend_from_slice(&u16::try_from(ids.len()).unwrap().to_le_bytes());
	}
	program
}

/// One query of `ids` at `node`, and the frames its proof read.
async fn ask_by_key(
	cluster: &Cluster,
	node: u32,
	descriptor: &TableSchemaDescriptor,
	ids: &[i64],
) -> (TestQueryAnswer, u64) {
	let slab = &cluster.node(node).slab;
	let before = slab.query_frame_reads_for_test().0;
	let answer = cluster
		.node(node)
		.data_server
		.table_query_program_for_test(query_meta(cluster, node, descriptor), &by_key(ids), None)
		.await
		.unwrap();
	(answer, slab.query_frame_reads_for_test().0 - before)
}

fn value_of(id: i64) -> String {
	format!("row-{id}")
}

fn rows_named(ids: &[i64]) -> Expected {
	ids.iter().map(|id| (*id, value_of(*id))).collect()
}

/// Commits the rows `first..first + count`, `at_once` of them in each write.
async fn fill(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	count: i64,
	at_once: usize,
) {
	let ids: Vec<i64> = (0..count).collect();
	for part in ids.chunks(at_once) {
		assert_committed(
			&write_through(
				cluster,
				leader,
				write_meta(descriptor, part.len(), uuid_v7()),
				rows(descriptor, part),
			)
			.await,
			"a write of the read table",
		);
		until_copies_sent(cluster).await;
	}
}

/// `spread_single_row`, its rows stored many to a frame.
fn spread_multi_row() -> TableSchemaDescriptor {
	let single = spread_single_row();
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x57; 16]),
		SchemaGeneration::new(1).get(),
		&single.namespace,
		"events_spread_many",
		&single.arrow_schema().unwrap(),
		single.row_identity_policy.clone(),
		single.locality_policy.clone(),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		single.evolution_policy,
	)
	.unwrap()
}

async fn table_of(
	descriptor: TableSchemaDescriptor,
	count: i64,
	at_once: usize,
) -> (Cluster, u32, TableSchemaDescriptor) {
	let (cluster, leader, _) = ready().await;
	create(&cluster, &descriptor).await;
	fill(&cluster, leader, &descriptor, count, at_once).await;
	(cluster, leader, descriptor)
}

/// Validation V3. The proof of a query by key reads the named rows' copies and no other's.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_query_by_key_proves_only_the_rows_it_names() {
	let (cluster, leader, descriptor) = table_of(spread_single_row(), 512, 128).await;
	// The case, checked: a read of the whole table proves one frame a row.
	let slab = &cluster.node(leader).slab;
	let before = slab.query_frame_reads_for_test().0;
	let whole = read_at(&cluster, leader, &descriptor).await;
	assert_eq!(whole.status, Some(ReadStatus::OK), "{whole:?}");
	assert_eq!(answered(&whole).len(), 512);
	let all = slab.query_frame_reads_for_test().0 - before;
	assert_eq!(all, 512, "not the counted case: one frame holds one row");

	for (ids, present) in [
		(vec![3], vec![3]),
		(vec![3, 400, 77], vec![3, 77, 400]),
		(vec![3, 9_999], vec![3]),
		(vec![9_999], vec![]),
	] {
		let (answer, frames) = ask_by_key(&cluster, leader, &descriptor, &ids).await;
		// An answer without rows may say so; one with rows is OK.
		assert!(
			answer.status == Some(ReadStatus::OK)
				|| (present.is_empty() && answer.status == Some(ReadStatus::KEY_NOT_FOUND)),
			"{ids:?}: {answer:?}"
		);
		assert_eq!(answered(&answer), rows_named(&present), "{ids:?}");
		// Each present row's copy, once; nothing when no named row is there.
		assert_eq!(
			frames,
			present.len() as u64,
			"{ids:?}: the proof read {frames} frames for {} named rows",
			present.len()
		);
	}
	shut_down(cluster).await;
}

/// Validation V5. A row that is missing here and that no source can send refuses a read of
/// the whole table, and not a query that names another row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_query_by_key_does_not_wait_for_another_rows_repair() {
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, descriptor) = table_of(spread_single_row(), 8, 1).await;
	let lacking = *NODES.iter().find(|node| **node != leader).unwrap();
	let (lost, _) = cluster
		.node(lacking)
		.data_server
		.row_identity_and_locality_for_test(TenantId::ZERO, &descriptor, &rows(&descriptor, &[5]));
	let hlc = owned_versions(&cluster, lacking, lost).await[0];
	cluster
		.node(lacking)
		.slab
		.forget_version_for_test(TenantId::ZERO, lost, hlc);
	let sources: Vec<u32> = NODES.into_iter().filter(|node| *node != lacking).collect();
	let refuse_fetches = |refuse: bool| {
		for source in &sources {
			cluster
				.node(*source)
				.data_server
				.decision_peer_for_test()
				.refuse_fetches
				.store(refuse, Release);
		}
	};
	refuse_fetches(true);
	// The case, checked: the whole table cannot be read here, and neither can the lost row.
	let whole = read_at(&cluster, lacking, &descriptor).await;
	assert_eq!(whole.status, Some(ReadStatus::BACKPRESSURED), "{whole:?}");
	let (named, _) = ask_by_key(&cluster, lacking, &descriptor, &[5]).await;
	assert_eq!(named.status, Some(ReadStatus::BACKPRESSURED), "{named:?}");
	assert!(named.batches.is_empty(), "no partial answer");

	let (other, _) = ask_by_key(&cluster, lacking, &descriptor, &[3]).await;
	assert_eq!(
		other.status,
		Some(ReadStatus::OK),
		"row 3 is stored here; row 5 is not: {other:?}"
	);
	assert_eq!(answered(&other), rows_named(&[3]));

	// And the lost row is repaired when it is asked for and a source answers.
	refuse_fetches(false);
	let (named, _) = ask_by_key(&cluster, lacking, &descriptor, &[5]).await;
	assert_eq!(named.status, Some(ReadStatus::OK), "{named:?}");
	assert_eq!(answered(&named), rows_named(&[5]));
	shut_down(cluster).await;
}

/// Validation V1. A table of more versions than the server's default row budget is read: by
/// key, and whole. That default is no total (toron ADR 0541).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_above_the_default_row_budget_is_read() {
	const ROWS: i64 = 65_537;
	let (cluster, leader, descriptor) = table_of(spread_multi_row(), ROWS, 8_192).await;
	// The case, checked: more rows than that default.
	let default = cluster
		.node(leader)
		.data_server
		.default_row_budget_for_test();
	assert!(
		ROWS as u64 > default,
		"not the case: the default is {default}"
	);
	let (named, _) = ask_by_key(&cluster, leader, &descriptor, &[ROWS - 1]).await;
	assert_eq!(named.status, Some(ReadStatus::OK), "by key: {named:?}");
	assert_eq!(answered(&named), rows_named(&[ROWS - 1]));
	let whole = read_at(&cluster, leader, &descriptor).await;
	assert_eq!(whole.status, Some(ReadStatus::OK), "whole");
	assert_eq!(answered(&whole).len() as i64, ROWS);
	shut_down(cluster).await;
}

/// One table of the comparison: as it is now, as its rows are keyed, and what it holds.
struct Compared {
	now: TableSchemaDescriptor,
	keyed: TableSchemaDescriptor,
	held: std::collections::BTreeMap<i64, Row>,
	/// A row is placed by its key alone. Otherwise no DELETE by key is served.
	by_key: bool,
}

const COMPARED_KEYS: i64 = 16;

/// The next of a fixed series of numbers (xorshift), below `below`.
fn next(series: &mut u64, below: u64) -> u64 {
	*series ^= *series << 13;
	*series ^= *series >> 7;
	*series ^= *series << 17;
	*series % below
}

/// `steps` committed writes of one to three rows, or DELETEs of one row, over few keys, so
/// that most of them meet an older version. `issued` gives each statement its identity.
async fn grow(
	cluster: &Cluster,
	table: &mut Compared,
	series: &mut u64,
	steps: usize,
	mut issued: impl FnMut() -> [u8; 16],
) {
	for step in 0..steps {
		let leader = cluster.leader().await;
		let held: Vec<i64> = table.held.keys().copied().collect();
		if table.by_key && !held.is_empty() && next(series, 4) == 0 {
			let id = held[next(series, held.len() as u64) as usize];
			let mut meta = delete_meta_of(&table.now, 1);
			meta.parent_write_id.client_uuid = issued();
			let keys = vec![identity_of(cluster, leader, &table.keyed, id)];
			let response = delete_through(cluster, leader, meta, keys).await;
			assert_delete_committed(&response, "a DELETE of the history");
			assert_eq!(counts(&response), [1, 0, 0], "row {id} was there");
			table.held.remove(&id);
			continue;
		}
		let mut batch = std::collections::BTreeMap::new();
		for _ in 0..=next(series, 3) {
			let id = next(series, COMPARED_KEYS as u64) as i64;
			// The first letters differ: where they place the row, it moves.
			let value = format!("{}-{step}", next(series, 9_000) + 1_000);
			let mut row: Row = vec![Some(id.to_string()), Some(value)];
			if table.now.schema_generation > 1 {
				row.push((next(series, 2) == 0).then(|| format!("note {step}")));
			}
			batch.insert(id, row);
		}
		let rows: Vec<Row> = batch.values().cloned().collect();
		let meta = write_meta(&table.now, rows.len(), issued());
		let written = write_through(cluster, leader, meta, batch_of(&table.now, &rows)).await;
		assert_committed(&written, "a write of the history");
		table.held.extend(batch);
	}
	until_copies_sent(cluster).await;
}

/// Every node answers each query by key as it answers the same question put so that it names
/// no key (`P OR P`: the proof of the whole table), and both as the history says.
async fn compare(cluster: &Cluster, table: &Compared, what: &str) {
	let mut asked: Vec<Vec<i64>> = (-1..=COMPARED_KEYS).map(|id| vec![id]).collect();
	asked.push((0..COMPARED_KEYS).step_by(3).collect());
	asked.push(vec![5, 5, 99, 2, -1]);
	for node in NODES {
		for ids in &asked {
			let (named, frames) = ask_by_key(cluster, node, &table.now, ids).await;
			let mut whole = by_key(ids);
			whole.extend(by_key(ids));
			whole.push(OP_OR);
			let whole = cluster
				.node(node)
				.data_server
				.table_query_program_for_test(query_meta(cluster, node, &table.now), &whole, None)
				.await
				.unwrap();
			let what = format!("{what}: {} at {node}, {ids:?}", table.now.table_name);
			assert_eq!(named.status, whole.status, "{what}: {named:?}, {whole:?}");
			let wanted: std::collections::BTreeSet<i64> = ids.iter().copied().collect();
			let held: Vec<Row> = wanted
				.iter()
				.filter_map(|id| table.held.get(id).cloned())
				.collect();
			assert_eq!(rows_of(&whole.batches), sorted(&held), "{what}: whole");
			assert_eq!(rows_of(&named.batches), rows_of(&whole.batches), "{what}");
			for (a, b) in named.batches.iter().zip(&whole.batches) {
				assert_eq!(a.schema(), b.schema(), "{what}");
			}
			// Not vacuous: the named query did take the other way.
			assert!(
				frames <= wanted.len() as u64,
				"{what}: the proof read {frames} frames for {} keys",
				wanted.len()
			);
		}
	}
}

/// Validation V2. The proof of the named keys and the proof of the whole table give one
/// answer, over the same generated histories of three placements: by identity, by table
/// spread, and by a column that changes with the row's value. Each is compared after writes,
/// overwrites, deletes and re-inserts; after an ALTER that adds a column; from a certified
/// base; and with newer versions above that base. (A retention floor governs AppendOnly
/// tables alone, which have no key to name.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_query_by_key_answers_as_the_proof_of_the_whole_table_does() {
	let (cluster, _, _) = ready().await;
	let mut tables = Vec::new();
	for (descriptor, by_key) in [
		(table("by_identity", 0x72), true),
		(spread_single_row(), true),
		(column_located(), false),
	] {
		create(&cluster, &descriptor).await;
		tables.push(Compared {
			keyed: descriptor.clone(),
			now: descriptor,
			held: std::collections::BTreeMap::new(),
			by_key,
		});
	}
	let mut series = 0x0201_2027_0101_u64;
	for table in &mut tables {
		compare(&cluster, table, "empty").await;
		grow(&cluster, table, &mut series, 40, uuid_v7).await;
		compare(&cluster, table, "written").await;
		let next = with_column(&table.now, field("note", DataType::Utf8, true));
		alter(&cluster, &table.now, &next).await;
		table.now = next;
		for row in table.held.values_mut() {
			row.push(None);
		}
		compare(&cluster, table, "altered").await;
		grow(&cluster, table, &mut series, 20, uuid_v7).await;
		compare(&cluster, table, "written after the ALTER").await;
	}
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let floor = now + 60_000;
	jump_floor(&cluster, floor).await;
	until_active(&cluster, 1).await;
	let mut issued = 0;
	for table in &mut tables {
		compare(&cluster, table, "from the certified base").await;
		grow(&cluster, table, &mut series, 20, || {
			issued += 1;
			uuid_v7_at(floor + issued)
		})
		.await;
		compare(&cluster, table, "above the certified base").await;
	}
	shut_down(cluster).await;
}
