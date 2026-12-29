//! Wendelon ADR 0158: a sealed slab that no single descriptor describes (rows of two tables, or
//! rows beside a tombstone) is offloaded without statistics, and reads exactly from its object.

use super::offload::{offload_cluster, until_offloaded, until_ready, write_rows};
use super::*;
use crate::schema::pbc::{OP_EQ, OP_PUSH_COL, OP_PUSH_INT, OP_PUSH_STR};
use crate::schema::{ReadStatus, SlabId};
use crate::storage::mixed_slab_fixture::pointer_has_statistics;

/// A second table of `first`'s shape.
fn second_table(first: &TableSchemaDescriptor) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x58; 16]),
		first.schema_generation,
		"analytics",
		"second",
		&first.arrow_schema().unwrap(),
		first.row_identity_policy.clone(),
		first.locality_policy.clone(),
		first.record_layout_policy.clone(),
		first.evolution_policy,
	)
	.unwrap()
}

/// A committed DELETE of the live rows `ids`.
async fn delete_rows(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	ids: &[i64],
	what: &str,
) {
	let server = &cluster.node(leader).data_server;
	let mut keys: Vec<_> = ids
		.iter()
		.map(|id| {
			server
				.row_identity_and_locality_for_test(
					TenantId::ZERO,
					descriptor,
					&named_rows(descriptor, &[(*id, "x")]),
				)
				.0
		})
		.collect();
	keys.sort_unstable();
	let mut meta = delete_meta(descriptor);
	meta.row_count = ids.len() as u32;
	let response = delete_through(cluster, leader, meta, keys).await;
	assert_eq!(
		response.write.status,
		WriteStatus::OK,
		"{what}: {response:?}"
	);
	assert_eq!(counts(&response), [ids.len() as u32, 0, 0], "{what}");
	until_copies_sent(cluster).await;
}

/// Seals every node's active slab and waits until each is offloaded; whether each node's
/// pointer names a statistics block.
pub(super) async fn offload_everywhere(cluster: &Cluster, what: &str) -> Vec<(u32, SlabId, bool)> {
	let mut sealed = Vec::new();
	for node in NODES {
		sealed.push((
			node,
			cluster.node(node).slab.force_seal_active_for_test().await,
		));
	}
	let mut pointers = Vec::new();
	for (node, slab) in sealed {
		until_offloaded(cluster, node, slab, what).await;
		let pointer = cluster.node(node).slab.tier_pointer(slab).await.unwrap();
		pointers.push((node, slab, pointer_has_statistics(&pointer)));
	}
	pointers
}

/// `column` equals `literal`, an encoded push.
fn equals(column: u32, literal: &[u8]) -> Vec<u8> {
	let mut program = vec![OP_PUSH_COL];
	program.extend_from_slice(&column.to_le_bytes());
	program.extend_from_slice(literal);
	program.push(OP_EQ);
	program
}

fn id_is(id: i64) -> Vec<u8> {
	equals(0, &[&[OP_PUSH_INT][..], &id.to_le_bytes()].concat())
}

fn name_is(name: &str) -> Vec<u8> {
	let len = (name.len() as u16).to_le_bytes();
	equals(1, &[&[OP_PUSH_STR][..], &len, name.as_bytes()].concat())
}

/// `node`'s answer to `program` is OK with exactly `expected`. Only a node that is `starting`
/// may answer BACKPRESSURED first, with no rows; its first other answer is the one judged.
async fn expect_rows(
	cluster: &Cluster,
	node: u32,
	descriptor: &TableSchemaDescriptor,
	program: &[u8],
	expected: &Expected,
	starting: bool,
	what: &str,
) {
	let server = &cluster.node(node).data_server;
	let by = tokio::time::Instant::now() + BOUND;
	let answer = loop {
		let reading = server.table_query_program_for_test(
			query_meta(cluster, node, descriptor),
			program,
			None,
		);
		let answer = tokio::time::timeout_at(by, reading)
			.await
			.unwrap_or_else(|_| panic!("{what}: no answer at {node}"))
			.unwrap();
		if !starting || answer.status != Some(ReadStatus::BACKPRESSURED) {
			break answer;
		}
		assert!(answer.batches.is_empty(), "{what}: at {node}: {answer:?}");
		assert!(
			tokio::time::Instant::now() < by,
			"{what}: {node} never readable"
		);
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
	};
	assert_eq!(
		answer.status,
		Some(ReadStatus::OK),
		"{what}: at {node}: {answer:?}"
	);
	assert_eq!(&answered(&answer), expected, "{what}: at {node}");
}

/// Every member answers a read of the whole table, and reads by key and by name, with exactly
/// the rows of `expected`. `starting` was just reopened.
async fn expect_exact_answers(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	expected: &Expected,
	starting: Option<u32>,
	what: &str,
) {
	let of = |keep: &dyn Fn(i64, &str) -> bool| -> Expected {
		expected
			.iter()
			.filter(|(id, name)| keep(**id, name))
			.map(|(id, name)| (*id, name.clone()))
			.collect()
	};
	let mut reads = vec![("all".to_owned(), Vec::new(), expected.clone())];
	for id in [1, 2, 5] {
		reads.push((format!("id {id}"), id_is(id), of(&|at, _| at == id)));
	}
	for name in ["a", "b", "also"] {
		reads.push((
			format!("name {name}"),
			name_is(name),
			of(&|_, at| at == name),
		));
	}
	for node in NODES {
		for (which, program, rows) in &reads {
			let what = format!("{what}, {which}");
			let starting = starting == Some(node);
			expect_rows(cluster, node, descriptor, program, rows, starting, &what).await;
		}
	}
}

/// - Rows of one table are offloaded with statistics, as before.
/// - A slab with a row beside a delete, and one with rows of two tables, are offloaded by every
///   member, without statistics.
/// - Every member then answers exactly, with and without a predicate, from the objects: the
///   tombstone in the second object hides the row in the first. So does a member that restarted.
///
/// A ParentDecisions store serves no aggregate request (`DecisionPeer::opens`); the Today
/// test covers COUNT.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn slabs_of_rows_and_a_delete_or_of_two_tables_offload_and_read_exactly() {
	let (mut cluster, leader, first, _root) = offload_cluster("mixed-slabs").await;
	let second = second_table(&first);
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&second),
		))
		.await
		.unwrap();
	until_settled(&cluster, &second).await;

	let mut expected = write_rows(&cluster, leader, &first, &[(1, "a"), (2, "b"), (3, "c")]).await;
	let mut offloaded = offload_everywhere(&cluster, "rows of one table").await;
	assert!(
		offloaded.iter().all(|(_, _, stats)| *stats),
		"{offloaded:?}"
	);

	expected.extend(write_rows(&cluster, leader, &first, &[(4, "d")]).await);
	delete_rows(&cluster, leader, &first, &[1], "the delete").await;
	expected.remove(&1);
	let mixed = offload_everywhere(&cluster, "a row beside a delete").await;
	assert!(mixed.iter().all(|(_, _, stats)| !stats), "{mixed:?}");
	offloaded.extend(mixed);
	expect_exact_answers(&cluster, &first, &expected, None, "after the delete").await;

	expected.extend(write_rows(&cluster, leader, &first, &[(5, "e")]).await);
	let others = write_rows(&cluster, leader, &second, &[(1, "other"), (5, "also")]).await;
	let mixed = offload_everywhere(&cluster, "rows of two tables").await;
	assert!(mixed.iter().all(|(_, _, stats)| !stats), "{mixed:?}");
	offloaded.extend(mixed);
	expect_exact_answers(&cluster, &first, &expected, None, "the first table").await;
	expect_exact_answers(&cluster, &second, &others, None, "the second table").await;

	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	cluster.stop(follower, true).await;
	cluster.reopen(follower).await;
	until_settled(&cluster, &second).await;
	until_ready(&cluster, follower, "after its restart").await;
	for (node, slab, stats) in offloaded {
		let store = &cluster.node(node).slab;
		let pointer = store.tier_pointer(slab).await.unwrap();
		assert_eq!(pointer_has_statistics(&pointer), stats, "{node} {slab:?}");
		// Repeated reads can put a cached copy of the object under the slab's own file name.
		assert!(
			!store.sealed_slab_ids().await.contains(&slab),
			"{node} {slab:?} is a local slab again"
		);
	}
	let starting = Some(follower);
	expect_exact_answers(&cluster, &first, &expected, starting, "the first, reopened").await;
	expect_exact_answers(&cluster, &second, &others, starting, "the second, reopened").await;
}
