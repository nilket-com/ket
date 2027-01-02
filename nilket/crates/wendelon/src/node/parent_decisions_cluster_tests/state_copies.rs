//! Wendelon ADR 0202: no recurring pass and no table query copies the whole applied state.
//!
//! What is counted is every `state_snapshot` a node's own code asked of its state machine, by
//! the place that asked. Counts, never time.

use super::schema_unservable::{apply_directly, index_create, index_on};
use super::*;
use crate::schema::ReadStatus;
use std::collections::BTreeMap;

/// Two rounds of the slowest pass, the migration sweeper's.
const AT_REST: std::time::Duration = std::time::Duration::from_secs(11);

/// The copies asked for by code that is not a test.
fn copies(cluster: &Cluster, node: u32) -> BTreeMap<String, u64> {
	let mut copies = cluster.node(node).state_machine.state_copies_for_test();
	copies.retain(|asked_at, _| !asked_at.contains("tests"));
	copies
}

/// What was asked for since `before`.
fn since(before: &BTreeMap<String, u64>, now: BTreeMap<String, u64>) -> BTreeMap<String, u64> {
	now.into_iter()
		.map(|(at, count)| {
			let earlier = before.get(&at).copied().unwrap_or(0);
			(at, count - earlier)
		})
		.filter(|(_, count)| *count > 0)
		.collect()
}

/// A formed cluster with an index and three rows, certified into generation 1; its leader, the
/// table, and the floor. An operation issued at or before the floor is refused.
async fn certified_with_an_index() -> (Cluster, u32, TableSchemaDescriptor, u64) {
	let (cluster, leader, descriptor) = ready().await;
	apply_directly(
		&cluster,
		encode_schema_update_envelope_v1(&index_create(&index_on(&descriptor))).unwrap(),
		"the index",
	)
	.await;
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	write_each(&cluster, leader, &descriptor, 1..=3, now).await;
	let floor = now + 60_000;
	jump_floor(&cluster, floor).await;
	until_active(&cluster, 1).await;
	let leader = cluster.leader().await;
	(cluster, leader, descriptor, floor)
}

/// One committed write for each id, issued that many milliseconds after `from_ms`.
async fn write_each(
	cluster: &Cluster,
	entry: u32,
	descriptor: &TableSchemaDescriptor,
	ids: std::ops::RangeInclusive<i64>,
	from_ms: u64,
) {
	for id in ids {
		let written = write_through(
			cluster,
			entry,
			write_meta(descriptor, 1, uuid_v7_at(from_ms + id as u64)),
			named_rows(descriptor, &[(id, "r")]),
		)
		.await;
		assert_committed(&written, "a row");
	}
}

/// Validation 1. Nodes at rest copy nothing, whatever pass runs, and nor do 200 writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn no_pass_and_no_write_copies_the_applied_state() {
	let (cluster, leader, descriptor, floor) = certified_with_an_index().await;
	// The counter counts, and names who asked.
	let machine = &cluster.node(leader).state_machine;
	let asked_here = |counted: BTreeMap<String, u64>| {
		counted
			.into_iter()
			.filter(|(at, _)| at.contains("state_copies.rs"))
			.map(|(_, count)| count)
			.sum::<u64>()
	};
	assert_eq!(asked_here(machine.state_copies_for_test()), 0);
	drop(machine.state_snapshot().await);
	assert_eq!(asked_here(machine.state_copies_for_test()), 1);

	let before = NODES.map(|node| copies(&cluster, node));
	tokio::time::sleep(AT_REST).await;
	let at_rest: Vec<_> = NODES
		.iter()
		.zip(&before)
		.map(|(node, before)| (*node, since(before, copies(&cluster, *node))))
		.collect();

	let before = NODES.map(|node| copies(&cluster, node));
	write_each(&cluster, leader, &descriptor, 10..=209, floor).await;
	let writing: Vec<_> = NODES
		.iter()
		.zip(&before)
		.map(|(node, before)| (*node, since(before, copies(&cluster, *node))))
		.collect();
	assert!(
		at_rest
			.iter()
			.chain(&writing)
			.all(|(_, copies)| copies.is_empty()),
		"whole-state copies; leader {leader}; in {AT_REST:?} at rest: {at_rest:#?}; in 200 writes: \
		 {writing:#?}"
	);
}

/// Validation 2. A table query asks for no copy, at the leader and at a follower, of a table
/// with a certificate.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_query_copies_no_applied_state() {
	let (cluster, leader, descriptor, _) = certified_with_an_index().await;
	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	let expected: Expected = (1..=3).map(|id| (id, "r".to_owned())).collect();
	for node in [leader, follower] {
		// The passes of this node may run meanwhile; the query's own code is in reader.rs.
		let of_queries = |mut copies: BTreeMap<String, u64>| {
			copies.retain(|at, _| at.contains("data_server/reader"));
			copies
		};
		let before = of_queries(copies(&cluster, node));
		let answer = read_at(&cluster, node, &descriptor).await;
		assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
		assert_eq!(answered(&answer), expected);
		assert_eq!(
			since(&before, of_queries(copies(&cluster, node))),
			BTreeMap::new(),
			"the whole-state copies of one query at {node}, leader {leader}"
		);
	}
}

/// Nor does a delete, which reads at its cut, or a write and a read of one key. The requests
/// share functions with Today mode that do copy, so the list of callers cannot say this.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_delete_and_a_key_s_write_and_read_copy_no_applied_state() {
	let (cluster, leader, descriptor) = ready().await;
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	write_each(&cluster, leader, &descriptor, 1..=2, now).await;
	let row = cluster
		.node(leader)
		.data_server
		.row_identity_and_locality_for_test(
			TenantId::ZERO,
			&descriptor,
			&named_rows(&descriptor, &[(1, "r")]),
		)
		.0;

	let before = NODES.map(|node| copies(&cluster, node));
	let deleted = delete_through(&cluster, leader, delete_meta(&descriptor), vec![row]).await;
	assert_eq!(deleted.write.status, WriteStatus::OK, "{deleted:?}");
	let (meta, payload) = kv_write_meta(b"alpha", b"one");
	let written = kv_write_through(&cluster, leader, meta, payload).await;
	assert_eq!(written.status, WriteStatus::OK, "{written:?}");
	kv_expect_everywhere(&cluster, b"alpha", Some(b"one"), "the key").await;
	for (node, before) in NODES.iter().zip(&before) {
		assert_eq!(
			since(before, copies(&cluster, *node)),
			BTreeMap::new(),
			"the whole-state copies at {node}, leader {leader}"
		);
	}
	let expected: Expected = [(2, "r".to_owned())].into();
	expect_everywhere(&cluster, &descriptor, &expected, "after the delete").await;
}

/// A query refuses a table with a retention floor of its own. No command sets one in this mode
/// (ADR 0699), so it is put into one store's applied state; the query reads it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_query_refuses_a_retention_floor_in_the_applied_state() {
	use crate::schema::{MIN_RETENTION_WINDOW_MS, RetentionWindowMillis, TableRetentionPolicy};
	let (cluster, leader, descriptor) = ready().await;
	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	expect_everywhere(&cluster, &descriptor, &Expected::new(), "before").await;
	let (tenant, table) = (TenantId::ZERO, descriptor.table_object_id);
	let window = RetentionWindowMillis::try_new(MIN_RETENTION_WINDOW_MS).unwrap();
	cluster
		.node(follower)
		.state_machine
		.edit_state_for_test(|state| {
			let generation = state.table_lifecycle.current_generation(tenant, table);
			state
				.table_lifecycle
				.set_next_generation(
					tenant,
					table,
					generation,
					TableRetentionPolicy::FixedWindow(window),
					bytemuck::Zeroable::zeroed(),
				)
				.unwrap();
		})
		.await;
	let refused = read_at(&cluster, follower, &descriptor).await;
	assert_ne!(refused.status, Some(ReadStatus::OK), "{refused:?}");
	assert_ne!(
		refused.status,
		Some(ReadStatus::BACKPRESSURED),
		"{refused:?}"
	);
	let other = read_at(&cluster, leader, &descriptor).await;
	assert_eq!(other.status, Some(ReadStatus::OK), "{other:?}");
}
