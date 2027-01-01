//! Wendelon ADR 0201: a table query whose program names its keys proves only their rows, and
//! a table of more than 65,536 versions is read at all.
//!
//! What is counted, by the asked node's store, is the frames the query's proof read. The
//! counted table stores one row in a frame, so the count is the rows proved. Counts, never
//! time.

use super::delete_update_across_generations::{shut_down, spread_single_row};
use super::*;
use crate::network::data_server::reader::TestQueryAnswer;
use crate::schema::ReadStatus;
use crate::schema::pbc::{OP_EQ, OP_IN_LIST, OP_PUSH_COL, OP_PUSH_INT};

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
	super::mixed_generation_reads::create(&cluster, &descriptor).await;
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
		assert!(
			matches!(
				answer.status,
				Some(ReadStatus::OK) | Some(ReadStatus::KEY_NOT_FOUND)
			),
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
	let (named, _) = ask_by_key(&cluster, leader, &descriptor, &[ROWS - 1]).await;
	assert_eq!(named.status, Some(ReadStatus::OK), "by key: {named:?}");
	assert_eq!(answered(&named), rows_named(&[ROWS - 1]));
	let whole = read_at(&cluster, leader, &descriptor).await;
	assert_eq!(whole.status, Some(ReadStatus::OK), "whole");
	assert_eq!(answered(&whole).len() as i64, ROWS);
	shut_down(cluster).await;
}
