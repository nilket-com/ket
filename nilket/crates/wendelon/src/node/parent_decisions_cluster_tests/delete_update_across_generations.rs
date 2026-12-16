//! Wendelon ADR 0156 S3: DELETE and UPDATE across a table's additive schema
//! generations (D1 at delete evaluation).
//!
//! Under ParentDecisions an UPDATE is a same-key overwrite: a write of an
//! existing row key. Each scenario proves its survivors with the read's own proof
//! at a fresh cut on every node: each key's winner, its HLC, whether it is a
//! tombstone, and the generation its stored copies (or its tombstone digest)
//! resolved at. A key the test never wrote is wrong data, so each proof is the
//! exact surviving set. A client read then answers exactly the live rows' contents
//! at the latest generation (S4).

use super::mixed_generation_reads::{Row, expect_rows, row};
use super::multi_row_delete::{assert_delete_committed, delete_meta_of, identity_of};
use super::read_after_alter::{alter_update, with_nullable_note};
use super::schema_unservable::{
	anything_recorded, apply_directly, assert_refused_at_admission, assert_unservable_refusal,
	submit, table_update, until_every_node,
};
use super::*;
use crate::consensus::decisions::{DeleteOutcome, Operation};
use crate::network::data_server::reader::ProvedWinnerForTest;

/// Each written id's expected winner.
type Winners = std::collections::BTreeMap<i64, ProvedWinnerForTest>;

fn live(hlc: HybridTimestamp, generation: u64) -> ProvedWinnerForTest {
	ProvedWinnerForTest {
		hlc,
		tombstone: false,
		generation,
	}
}

fn tombstone(hlc: HybridTimestamp, generation: u64) -> ProvedWinnerForTest {
	ProvedWinnerForTest {
		hlc,
		tombstone: true,
		generation,
	}
}

/// The identities of the ids a scenario writes: a primary key's identity is the
/// same at every generation of the table.
struct Keys(std::collections::BTreeMap<i64, crate::schema::Identity>);

impl Keys {
	fn of(
		cluster: &Cluster,
		leader: u32,
		descriptor: &TableSchemaDescriptor,
		ids: impl IntoIterator<Item = i64>,
	) -> Self {
		Self(
			ids.into_iter()
				.map(|id| (id, identity_of(cluster, leader, descriptor, id)))
				.collect(),
		)
	}

	fn identity(&self, id: i64) -> crate::schema::Identity {
		self.0[&id]
	}

	fn id_of(&self, bytes: &[u8; 32]) -> Option<i64> {
		self.0
			.iter()
			.find(|(_, identity)| identity.as_bytes() == bytes)
			.map(|(id, _)| *id)
	}
}

/// Rows at `descriptor`'s generation: `id` and `v`, and at a generation that
/// has it, a non-null `note`.
fn rows_at(descriptor: &TableSchemaDescriptor, rows: &[(i64, &str)]) -> RecordBatch {
	let schema = Arc::new(descriptor.arrow_schema().unwrap());
	let columns = schema
		.fields()
		.iter()
		.map(|field| -> arrow::array::ArrayRef {
			match field.name().as_str() {
				"id" => Arc::new(Int64Array::from(
					rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
				)),
				"v" => Arc::new(StringArray::from(
					rows.iter().map(|(_, value)| *value).collect::<Vec<_>>(),
				)),
				"note" => Arc::new(StringArray::from(vec![Some("a note"); rows.len()])),
				other => panic!("an unexpected column {other}"),
			}
		})
		.collect();
	RecordBatch::try_new(schema, columns).unwrap()
}

/// A write of `rows` sent at `descriptor`'s generation, committed; its commit HLC.
async fn write_at(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	rows: &[(i64, &str)],
	what: &str,
) -> HybridTimestamp {
	let response = write_through(
		cluster,
		cluster.leader().await,
		write_meta(descriptor, rows.len(), uuid_v7()),
		rows_at(descriptor, rows),
	)
	.await;
	assert_committed(&response, what);
	response.write.commit_hlc
}

/// A delete's committed answer: its counts, its commit HLC (the tombstones'
/// version), the generation its recorded request names, and its frozen
/// selection by id.
struct Deleted {
	/// The request, to retry by.
	meta: crate::schema::TableDeleteRowsRequestMeta,
	counts: [u32; 3],
	commit_hlc: HybridTimestamp,
	generation: u64,
	selection: std::collections::BTreeMap<i64, DeleteOutcome>,
}

/// A delete of `ids` sent at `descriptor`'s generation, committed, with its
/// record: a matched delete's parent, or a noop.
async fn delete_at(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	keys: &Keys,
	ids: &[i64],
	what: &str,
) -> Deleted {
	let meta = delete_meta_of(descriptor, ids.len());
	let response = delete_through(
		cluster,
		cluster.leader().await,
		meta,
		ids.iter().map(|id| keys.identity(*id)).collect(),
	)
	.await;
	assert_delete_committed(&response, what);
	let key = ParentKey {
		tenant: TenantId::ZERO,
		namespace: ParentNamespace::Table(descriptor.table_object_id),
		client_uuid: meta.parent_write_id.client_uuid,
		sequence_no: meta.parent_write_id.sequence_no,
	};
	let leader = cluster.leader().await;
	let (request, selection) = cluster
		.node(leader)
		.state_machine
		.read_state(move |state| {
			let decisions = state.decisions.as_ref()?;
			let body = decisions
				.bodies()
				.values()
				.find(|body| body.claim.key == key)
				.and_then(|body| match &body.claim.operation {
					Operation::Delete { request, selection } => {
						Some((request.clone(), selection.clone()))
					}
					Operation::Write => None,
				});
			body.or_else(|| {
				decisions
					.noops()
					.values()
					.find(|noop| noop.body.key == key)
					.map(|noop| (noop.body.request.clone(), noop.body.selection.clone()))
			})
		})
		.await
		.unwrap_or_else(|| panic!("{what}: the delete is recorded"));
	Deleted {
		meta,
		counts: counts(&response),
		commit_hlc: response.write.commit_hlc,
		generation: request.schema_generation,
		selection: request
			.rows
			.iter()
			.zip(selection.outcomes)
			.map(|(row, outcome)| (keys.id_of(row.as_bytes()).expect("a requested id"), outcome))
			.collect(),
	}
}

/// The winner HLC a delete's frozen selection names for a row: `Some((true, _))`
/// for a tombstone, `Some((false, _))` for a live winner, `None` when absent.
fn selected(outcome: DeleteOutcome) -> Option<(bool, HybridTimestamp)> {
	match outcome {
		DeleteOutcome::Deleted { winner_hlc, .. } => Some((false, winner_hlc)),
		DeleteOutcome::AlreadyDeleted { winner_hlc, .. } => Some((true, winner_hlc)),
		DeleteOutcome::NotFound => None,
	}
}

/// Every node proves exactly `expected` for `table`: every key of its complete
/// inventory is one the test wrote, with the expected winner. A refused proof is
/// retried within the bound (a store may still be catching up).
async fn expect_proved_everywhere(
	cluster: &Cluster,
	table: TableObjectId,
	keys: &Keys,
	expected: &Winners,
	what: &str,
) {
	for node in NODES {
		let deadline = tokio::time::Instant::now() + BOUND;
		let proved = loop {
			match cluster
				.node(node)
				.data_server
				.proved_winners_for_test(TenantId::ZERO, table)
				.await
			{
				Ok(proved) => break proved,
				Err(refusal) => {
					assert!(
						tokio::time::Instant::now() < deadline,
						"{what}: never proved at {node}: {refusal}"
					);
					tokio::time::sleep(std::time::Duration::from_millis(100)).await;
				}
			}
		};
		let by_id: Winners = proved
			.iter()
			.map(|(bytes, winner)| {
				let id = keys
					.id_of(bytes)
					.unwrap_or_else(|| panic!("{what}: at {node}: a key never written"));
				(id, *winner)
			})
			.collect();
		assert_eq!(&by_id, expected, "{what}: at {node}");
	}
}

/// Every node's client read at `descriptor`, the latest generation, answers exactly
/// `rows`: each row's `id`, `v` and `note`.
async fn expect_contents(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	rows: &[(i64, &str, Option<&str>)],
	what: &str,
) {
	let rows: Vec<Row> = rows
		.iter()
		.map(|(id, value, note)| row([Some(id.to_string().as_str()), Some(*value), *note]))
		.collect();
	expect_rows(cluster, descriptor, &rows, what).await;
}

/// `table`'s retained generations in `node`'s own applied state, newest first.
pub(super) async fn retained_at(cluster: &Cluster, node: u32, table: TableObjectId) -> Vec<u64> {
	cluster
		.node(node)
		.state_machine
		.read_state(move |state| {
			state
				.table_schemas
				.generations_of(TenantId::ZERO, table)
				.iter()
				.map(|generation| generation.schema_generation)
				.collect::<Vec<_>>()
		})
		.await
}

/// The ALTER of `previous` to `next`, admitted at the leader's control route under
/// ParentDecisions (so D7 runs on it), then awaited at every node with every generation
/// retained: a coordinator looks a request's generation up in its own applied state.
pub(super) async fn alter(
	cluster: &Cluster,
	previous: &TableSchemaDescriptor,
	next: &TableSchemaDescriptor,
) {
	let response = submit(cluster, &table_update(previous, next)).await;
	assert!(response.accepted, "the ALTER is admitted: {response:?}");
	let table = next.table_object_id;
	let retained: Vec<u64> = (1..=next.schema_generation).rev().collect();
	let deadline = tokio::time::Instant::now() + BOUND;
	for node in NODES {
		loop {
			let applied = retained_at(cluster, node, table).await;
			if applied == retained {
				break;
			}
			assert!(
				tokio::time::Instant::now() < deadline,
				"node {node} never applied the ALTER: {applied:?}"
			);
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}
}

/// The fixture: the table created at generation 1, a committed write of each of
/// `ids` at generation 1, then the ALTER adding a nullable `note`. Returns the
/// cluster, both generations, the keys and the winners proved everywhere.
async fn written_then_altered(
	ids: std::ops::RangeInclusive<i64>,
) -> (
	Cluster,
	TableSchemaDescriptor,
	TableSchemaDescriptor,
	Keys,
	Winners,
) {
	let (cluster, leader, g1) = ready().await;
	let keys = Keys::of(&cluster, leader, &g1, ids.clone());
	let mut expected = Winners::new();
	for id in ids {
		let hlc = write_at(&cluster, &g1, &[(id, "at g1")], "a row at g1").await;
		expected.insert(id, live(hlc, 1));
	}
	let table = g1.table_object_id;
	expect_proved_everywhere(&cluster, table, &keys, &expected, "before the ALTER").await;
	let g2 = with_nullable_note(&g1);
	alter(&cluster, &g1, &g2).await;
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after the ALTER").await;
	(cluster, g1, g2, keys, expected)
}

/// An unclean stop and reopen of every member, on its own store: returns once the
/// cluster is settled over `descriptor`'s table and every member validated its base.
pub(super) async fn restart_every_member(
	cluster: &mut Cluster,
	descriptor: &TableSchemaDescriptor,
) {
	for id in NODES {
		cluster.stop(id, true).await;
	}
	for id in NODES {
		cluster.reopen(id).await;
	}
	until_settled(cluster, descriptor).await;
	let by = tokio::time::Instant::now() + BOUND;
	for id in NODES {
		assert!(
			cluster.node(id).recovered_after_unclean_shutdown(),
			"node {id} reopened uncleanly"
		);
		let validated = cluster.node(id).data_server.base_validated_for_test();
		while !validated.load(std::sync::atomic::Ordering::Acquire) {
			assert!(
				tokio::time::Instant::now() < by,
				"node {id} never validated its base"
			);
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}
}

pub(super) async fn shut_down(cluster: Cluster) {
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// A DELETE sent at generation 2 of rows written at generation 1: its evaluation
/// resolves each old winner at generation 1 and selects it; the tombstones are
/// published at generation 2; the untouched old rows survive at generation 1 with
/// their own versions. A second DELETE of a deleted row selects its tombstone.
///
/// Amendment 1, the positive case: a layout ALTER of this identity-placed table
/// (SingleRow to MultiRow at generation 3) keeps every row's position, so it is
/// admitted, and a DELETE and an overwrite at generation 3 still find the older rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_delete_at_the_new_generation_removes_old_generation_rows_and_keeps_the_rest() {
	let (cluster, _g1, g2, keys, mut expected) = written_then_altered(1..=4).await;
	let table = g2.table_object_id;

	let deleted = delete_at(&cluster, &g2, &keys, &[1, 2], "two g1 rows deleted at g2").await;
	assert_eq!(deleted.counts, [2, 0, 0]);
	assert_eq!(deleted.generation, 2);
	for id in [1, 2] {
		assert_eq!(
			selected(deleted.selection[&id]),
			Some((false, expected[&id].hlc)),
			"row {id}: its g1 version is the selected winner"
		);
		expected.insert(id, tombstone(deleted.commit_hlc, 2));
	}
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after the delete").await;

	let again = delete_at(&cluster, &g2, &keys, &[1], "a deleted row deleted again").await;
	assert_eq!(again.counts, [0, 1, 0]);
	assert_eq!(
		selected(again.selection[&1]),
		Some((true, deleted.commit_hlc)),
		"the g2 tombstone is the selected winner"
	);
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after the second delete").await;
	let untouched = [(3, "at g1", None), (4, "at g1", None)];
	expect_contents(&cluster, &g2, &untouched, "after the deletes").await;

	let g3 = as_multi_row(&g2);
	assert_eq!(
		(
			crate::schema::table::partitioned_prefix_width(&g2),
			crate::schema::table::partitioned_prefix_width(&g3)
		),
		(None, None),
		"premise: an identity-placed table has no partition in either layout"
	);
	alter(&cluster, &g2, &g3).await;
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after the layout ALTER").await;
	expect_contents(&cluster, &g3, &untouched, "after the layout ALTER").await;
	let deleted = delete_at(&cluster, &g3, &keys, &[3], "a g1 row deleted at g3").await;
	assert_eq!(deleted.counts, [1, 0, 0]);
	assert_eq!(
		selected(deleted.selection[&3]),
		Some((false, expected[&3].hlc))
	);
	expected.insert(3, tombstone(deleted.commit_hlc, 3));
	let updated = write_at(&cluster, &g3, &[(4, "updated at g3")], "an overwrite at g3").await;
	assert!(updated > expected[&4].hlc);
	expected.insert(4, live(updated, 3));
	expect_proved_everywhere(
		&cluster,
		table,
		&keys,
		&expected,
		"after g3's delete and overwrite",
	)
	.await;
	expect_contents(
		&cluster,
		&g3,
		&[(4, "updated at g3", Some("a note"))],
		"after g3's delete and overwrite",
	)
	.await;
	let deleted = delete_at(&cluster, &g3, &keys, &[4], "the g3 overwrite deleted").await;
	assert_eq!(selected(deleted.selection[&4]), Some((false, updated)));
	expected.insert(4, tombstone(deleted.commit_hlc, 3));
	expect_proved_everywhere(&cluster, table, &keys, &expected, "at the end").await;
	expect_contents(&cluster, &g3, &[], "no row is left").await;
	shut_down(cluster).await;
}

/// An UPDATE (a same-key overwrite) at generation 2 of a row written at
/// generation 1: the generation-2 version wins, and the old version is never the
/// winner again; a second overwrite at generation 2 wins over the first. The other
/// old row keeps its generation-1 version.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_at_the_new_generation_wins_over_the_old_generation_row() {
	let (cluster, _g1, g2, keys, mut expected) = written_then_altered(1..=2).await;
	let table = g2.table_object_id;

	let updated = write_at(&cluster, &g2, &[(1, "updated at g2")], "an overwrite at g2").await;
	assert!(
		updated > expected[&1].hlc,
		"the overwrite is the newer version"
	);
	expected.insert(1, live(updated, 2));
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after the overwrite").await;

	let again = write_at(&cluster, &g2, &[(1, "again at g2")], "a second overwrite").await;
	assert!(again > updated);
	expected.insert(1, live(again, 2));
	expect_proved_everywhere(
		&cluster,
		table,
		&keys,
		&expected,
		"after the second overwrite",
	)
	.await;
	expect_contents(
		&cluster,
		&g2,
		&[(1, "again at g2", Some("a note")), (2, "at g1", None)],
		"after the second overwrite",
	)
	.await;
	shut_down(cluster).await;
}

/// At generation 2: an overwrite then a DELETE (the DELETE selects the overwrite,
/// not the old row) and a DELETE then a re-insert (the re-insert is a new
/// generation-2 version above the tombstone, never the old row back). The
/// re-inserted row deletes again by its own version.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_then_a_delete_and_a_delete_then_a_reinsert_at_the_new_generation() {
	let (cluster, _g1, g2, keys, mut expected) = written_then_altered(1..=2).await;
	let table = g2.table_object_id;

	let updated = write_at(&cluster, &g2, &[(1, "updated at g2")], "an overwrite at g2").await;
	let deleted = delete_at(&cluster, &g2, &keys, &[1], "the overwritten row deleted").await;
	assert_eq!(deleted.counts, [1, 0, 0]);
	assert_eq!(selected(deleted.selection[&1]), Some((false, updated)));
	expected.insert(1, tombstone(deleted.commit_hlc, 2));

	let original = expected[&2].hlc;
	let deleted = delete_at(&cluster, &g2, &keys, &[2], "a g1 row deleted").await;
	assert_eq!(deleted.counts, [1, 0, 0]);
	assert_eq!(selected(deleted.selection[&2]), Some((false, original)));
	let reinserted = write_at(&cluster, &g2, &[(2, "re-inserted at g2")], "a re-insert").await;
	assert!(reinserted > deleted.commit_hlc, "above its tombstone");
	expected.insert(2, live(reinserted, 2));
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after both sequences").await;
	expect_contents(
		&cluster,
		&g2,
		&[(2, "re-inserted at g2", Some("a note"))],
		"after both sequences",
	)
	.await;

	let deleted = delete_at(&cluster, &g2, &keys, &[2], "the re-inserted row deleted").await;
	assert_eq!(deleted.counts, [1, 0, 0]);
	assert_eq!(
		selected(deleted.selection[&2]),
		Some((false, reinserted)),
		"the re-insert is the selected winner"
	);
	expected.insert(2, tombstone(deleted.commit_hlc, 2));
	expect_proved_everywhere(
		&cluster,
		table,
		&keys,
		&expected,
		"after the re-insert's delete",
	)
	.await;
	expect_contents(&cluster, &g2, &[], "no row is left").await;
	shut_down(cluster).await;
}

/// Requests that still name generation 1 after the table is at generation 2.
/// Neither is refused: a request is admitted at any retained generation.
/// - A stale DELETE evaluates the newest winner among every retained generation
///   (the ceiling): against a newer live generation-2 winner it selects that
///   winner and publishes a tombstone digested at generation 1, which wins;
///   against a newer generation-2 tombstone it answers already-deleted (a noop)
///   and the tombstone stays.
/// - A stale write is a new version at generation 1, above a newer live
///   generation-2 winner or a generation-2 tombstone: its own HLC wins, never the
///   original generation-1 version. A DELETE at generation 2 then selects it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stale_generation_requests_evaluate_the_newest_winner_and_never_resurrect() {
	let (cluster, g1, g2, keys, mut expected) = written_then_altered(1..=5).await;
	let table = g2.table_object_id;
	let mut newer = std::collections::BTreeMap::new();
	for id in [1, 3] {
		let hlc = write_at(&cluster, &g2, &[(id, "updated at g2")], "an overwrite").await;
		newer.insert(id, hlc);
		expected.insert(id, live(hlc, 2));
	}
	for id in [2, 4] {
		let deleted = delete_at(&cluster, &g2, &keys, &[id], "a delete at g2").await;
		assert_eq!(deleted.counts, [1, 0, 0]);
		newer.insert(id, deleted.commit_hlc);
		expected.insert(id, tombstone(deleted.commit_hlc, 2));
	}
	expect_proved_everywhere(&cluster, table, &keys, &expected, "the newer winners").await;

	// (a) A stale DELETE against a newer live g2 winner.
	let stale = delete_at(&cluster, &g1, &keys, &[1], "a stale delete of a live row").await;
	assert_eq!(stale.counts, [1, 0, 0], "it deletes the row");
	assert_eq!(stale.generation, 1, "recorded at the generation it named");
	assert_eq!(
		selected(stale.selection[&1]),
		Some((false, newer[&1])),
		"the newer g2 winner is selected, not the g1 version"
	);
	assert!(stale.commit_hlc > newer[&1]);
	expected.insert(1, tombstone(stale.commit_hlc, 1));

	// (b) A stale DELETE against a newer g2 tombstone.
	let stale = delete_at(
		&cluster,
		&g1,
		&keys,
		&[2],
		"a stale delete of a deleted row",
	)
	.await;
	assert_eq!(stale.counts, [0, 1, 0], "already deleted");
	assert_eq!(stale.generation, 1);
	assert_eq!(
		selected(stale.selection[&2]),
		Some((true, newer[&2])),
		"the g2 tombstone is selected"
	);
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after the stale deletes").await;

	// A stale write over a newer live g2 winner, and over a g2 tombstone.
	for id in [3, 4] {
		let hlc = write_at(&cluster, &g1, &[(id, "stale at g1")], "a stale write").await;
		assert!(hlc > newer[&id], "row {id}: above the newer winner");
		expected.insert(id, live(hlc, 1));
	}
	expect_proved_everywhere(&cluster, table, &keys, &expected, "after the stale writes").await;
	// The overwritten g2 version had a note; the stale g1 version that replaced it has none.
	expect_contents(
		&cluster,
		&g2,
		&[
			(3, "stale at g1", None),
			(4, "stale at g1", None),
			(5, "at g1", None),
		],
		"after the stale writes",
	)
	.await;

	// The stale writes' g1 versions delete at g2 by their own versions.
	let deleted = delete_at(&cluster, &g2, &keys, &[3, 4], "the stale writes deleted").await;
	assert_eq!(deleted.counts, [2, 0, 0]);
	for id in [3, 4] {
		assert_eq!(
			selected(deleted.selection[&id]),
			Some((false, expected[&id].hlc))
		);
		expected.insert(id, tombstone(deleted.commit_hlc, 2));
	}
	expect_proved_everywhere(&cluster, table, &keys, &expected, "at the end").await;
	expect_contents(&cluster, &g2, &[(5, "at g1", None)], "the one left").await;
	shut_down(cluster).await;
}

/// Every sequence above, then an unclean stop and reopen of every member: each
/// node proves exactly the same winners (keys, versions, kinds and generations)
/// after the restart, and DELETEs at either generation still evaluate them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_exact_survivors_across_generations_outlive_a_restart_of_every_member() {
	let (mut cluster, g1, g2, keys, mut expected) = written_then_altered(1..=7).await;
	let table = g2.table_object_id;
	// 1: overwritten at g2.
	let hlc = write_at(&cluster, &g2, &[(1, "updated at g2")], "an overwrite").await;
	expected.insert(1, live(hlc, 2));
	// 2: deleted at g2.
	let deleted = delete_at(&cluster, &g2, &keys, &[2], "a delete").await;
	expected.insert(2, tombstone(deleted.commit_hlc, 2));
	// 3: overwritten, then deleted, at g2.
	write_at(&cluster, &g2, &[(3, "updated at g2")], "an overwrite").await;
	let deleted = delete_at(&cluster, &g2, &keys, &[3], "a delete").await;
	expected.insert(3, tombstone(deleted.commit_hlc, 2));
	// 4: deleted, then re-inserted, at g2.
	delete_at(&cluster, &g2, &keys, &[4], "a delete").await;
	let hlc = write_at(&cluster, &g2, &[(4, "re-inserted at g2")], "a re-insert").await;
	expected.insert(4, live(hlc, 2));
	// 5: overwritten at g2, then a stale delete at g1.
	write_at(&cluster, &g2, &[(5, "updated at g2")], "an overwrite").await;
	let deleted = delete_at(&cluster, &g1, &keys, &[5], "a stale delete").await;
	assert_eq!(deleted.counts, [1, 0, 0]);
	expected.insert(5, tombstone(deleted.commit_hlc, 1));
	// 6: untouched since g1.
	// 7: deleted at g2, then a stale write at g1.
	delete_at(&cluster, &g2, &keys, &[7], "a delete").await;
	let hlc = write_at(&cluster, &g1, &[(7, "stale at g1")], "a stale write").await;
	expected.insert(7, live(hlc, 1));
	expect_proved_everywhere(&cluster, table, &keys, &expected, "before the restart").await;
	let contents = [
		(1, "updated at g2", Some("a note")),
		(4, "re-inserted at g2", Some("a note")),
		(6, "at g1", None),
		(7, "stale at g1", None),
	];
	expect_contents(&cluster, &g2, &contents, "before the restart").await;

	restart_every_member(&mut cluster, &g2).await;
	expect_proved_everywhere(
		&cluster,
		table,
		&keys,
		&expected,
		"after every member restarted",
	)
	.await;
	expect_contents(&cluster, &g2, &contents, "after every member restarted").await;

	// After the restart: g2 deletes the g2 overwrite and the stale g1 write, and a
	// stale delete at g1 selects the g2 re-insert. Only row 6's g1 version stays live.
	let deleted = delete_at(&cluster, &g2, &keys, &[1, 7], "a delete after the restart").await;
	assert_eq!(deleted.counts, [2, 0, 0]);
	for id in [1, 7] {
		assert_eq!(
			selected(deleted.selection[&id]),
			Some((false, expected[&id].hlc))
		);
		expected.insert(id, tombstone(deleted.commit_hlc, 2));
	}
	let stale = delete_at(
		&cluster,
		&g1,
		&keys,
		&[4],
		"a stale delete after the restart",
	)
	.await;
	assert_eq!(stale.counts, [1, 0, 0]);
	assert_eq!(
		selected(stale.selection[&4]),
		Some((false, expected[&4].hlc))
	);
	expected.insert(4, tombstone(stale.commit_hlc, 1));
	expect_proved_everywhere(
		&cluster,
		table,
		&keys,
		&expected,
		"after the deletes that followed the restart",
	)
	.await;
	assert_eq!(
		expected
			.iter()
			.filter(|(_, winner)| !winner.tombstone)
			.map(|(id, winner)| (*id, winner.generation))
			.collect::<Vec<_>>(),
		[(6, 1)],
		"the one survivor"
	);
	expect_contents(&cluster, &g2, &[(6, "at g1", None)], "the one survivor").await;
	shut_down(cluster).await;
}

/// A primary-key table placed by the default table spread, at generation 1 in the
/// SingleRow layout.
pub(super) fn spread_single_row() -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x56; 16]),
		SchemaGeneration::new(1).get(),
		"analytics",
		"events_spread",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::default_table_spread(),
		RecordLayoutPolicy::SingleRow,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// `descriptor` at its next generation in the MultiRow layout, columns unchanged.
pub(super) fn as_multi_row(descriptor: &TableSchemaDescriptor) -> TableSchemaDescriptor {
	let next = TableSchemaDescriptor::new_with_layout(
		descriptor.table_object_id,
		descriptor.schema_generation + 1,
		&descriptor.namespace,
		&descriptor.table_name,
		&descriptor.arrow_schema().unwrap(),
		descriptor.row_identity_policy.clone(),
		descriptor.locality_policy.clone(),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		descriptor.evolution_policy,
	)
	.unwrap();
	crate::schema::table::validate_table_schema_evolution(descriptor, &next)
		.expect("premise: a layout-only ALTER");
	next
}

/// What a request recorded before the table became unservable answers on retry.
struct Recorded {
	write: TableWriteRequestMeta,
	write_batch: RecordBatch,
	write_hlc: HybridTimestamp,
	delete: crate::schema::TableDeleteRowsRequestMeta,
	deleted_row: crate::schema::Identity,
	delete_hlc: HybridTimestamp,
}

/// Amendment 1, D6 (c) through S2's machinery: every node refuses reads at either
/// generation before any row (20); a fresh write and an otherwise eligible fresh DELETE,
/// at either generation, are refused (27, INDETERMINATE) with nothing recorded under their
/// identities; the requests recorded before answer their recorded outcomes; the backup
/// roster refuses the table by name. `fresh_row` is the row a fresh write carries; `hold`
/// names this pass's backup hold.
async fn fails_closed(
	cluster: &Cluster,
	generations: [&TableSchemaDescriptor; 2],
	keys: &Keys,
	recorded: &Recorded,
	fresh_row: impl Fn(&TableSchemaDescriptor) -> RecordBatch,
	hold: u128,
	what: &str,
) {
	let table = generations[0].table_object_id;
	for node in NODES {
		for at in generations {
			let answer = read_at(cluster, node, at).await;
			assert_eq!(
				answer.status,
				Some(crate::schema::ReadStatus::TABLE_SCHEMA_UNSERVABLE),
				"{what}: a read at generation {} at {node}: {answer:?}",
				at.schema_generation
			);
			assert!(answer.batches.is_empty(), "{what}: no row at {node}");
		}
	}
	for at in generations {
		let leader = cluster.leader().await;
		let fresh = write_meta(at, 1, uuid_v7());
		let refused = write_through(cluster, leader, fresh, fresh_row(at)).await;
		assert_unservable_refusal(
			&refused.write,
			&format!("{what}: a fresh write at {}", at.schema_generation),
		);
		assert!(
			!anything_recorded(cluster, key_of(at, &fresh)).await,
			"{what}: nothing recorded for the fresh write"
		);
		assert!(
			crate::consensus::decisions::delete_row_position(TenantId::ZERO, at, keys.identity(1))
				.is_some(),
			"premise: a table-spread DELETE is otherwise eligible"
		);
		let fresh = delete_meta_of(at, 1);
		let refused = delete_through(cluster, leader, fresh, vec![keys.identity(1)]).await;
		assert_unservable_refusal(
			&refused.write,
			&format!("{what}: a fresh DELETE at {}", at.schema_generation),
		);
		let key = ParentKey {
			tenant: TenantId::ZERO,
			namespace: ParentNamespace::Table(table),
			client_uuid: fresh.parent_write_id.client_uuid,
			sequence_no: fresh.parent_write_id.sequence_no,
		};
		assert!(
			!anything_recorded(cluster, key).await,
			"{what}: nothing recorded for the fresh DELETE"
		);
	}
	let leader = cluster.leader().await;
	let retried = write_through(
		cluster,
		leader,
		recorded.write,
		recorded.write_batch.clone(),
	)
	.await;
	assert_committed(&retried, &format!("{what}: a recorded write, retried"));
	assert_eq!(retried.write.commit_hlc, recorded.write_hlc, "{what}");
	let retried =
		delete_through(cluster, leader, recorded.delete, vec![recorded.deleted_row]).await;
	assert_delete_committed(&retried, &format!("{what}: a recorded DELETE, retried"));
	assert_eq!(counts(&retried), [1, 0, 0], "{what}");
	assert_eq!(retried.write.commit_hlc, recorded.delete_hlc, "{what}");

	let hold = begin_hold_through_raft(cluster, hold).await;
	let leader = cluster.leader().await;
	let roster = cluster
		.node(leader)
		.state_machine
		.read_state(move |state| crate::logical_backup::roster::roster_at(state, hold))
		.await;
	assert_eq!(
		roster,
		Err(
			crate::logical_backup::roster::RosterRefusal::SchemaGenerationsUnsafe {
				tenant_id: TenantId::ZERO,
				table_object_id: table,
			}
		),
		"{what}"
	);
	release_hold_through_raft(cluster, hold).await;
}

/// Every node's own applied state names `expected` as the table's D6 reason.
async fn reason_everywhere(
	cluster: &Cluster,
	table: TableObjectId,
	expected: &crate::schema::TableSchemaUnservable,
	what: &str,
) {
	for node in NODES {
		let reason = cluster
			.node(node)
			.state_machine
			.read_state(move |state| state.table_schema_unservable(TenantId::ZERO, table))
			.await;
		assert_eq!(reason.as_ref(), Some(expected), "{what}: at {node}");
	}
}

/// Amendment 1 (D6 (c), D7 (c)): an ALTER that moves a table-spread table from SingleRow
/// to MultiRow would place its rows at other ring positions (a DELETE at either
/// generation would then miss rows stored at the other's position).
/// - Under ParentDecisions, admission refuses it by name, and nothing is applied.
/// - Forced through Raft past admission, as racing DDL could, the table fails closed at
///   every node, named by D6 (c): reads 20; a fresh write and an otherwise eligible
///   DELETE at either generation 27, INDETERMINATE, nothing recorded; recorded requests
///   answer their recorded outcomes; the backup roster refuses. Every stored row stays as
///   it was.
/// - An unclean restart of every member replays to the same refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_width_alter_is_refused_at_admission_and_a_forced_one_fails_closed() {
	let (mut cluster, leader, _) = ready().await;
	let g1 = spread_single_row();
	let table = g1.table_object_id;
	apply_directly(&cluster, schema_update(&g1), "the table").await;
	until_settled(&cluster, &g1).await;
	let g2 = as_multi_row(&g1);
	let keys = Keys::of(&cluster, leader, &g1, 1..=3);
	for id in 1..=3 {
		let position = |descriptor: &TableSchemaDescriptor| {
			crate::consensus::decisions::delete_row_position(
				TenantId::ZERO,
				descriptor,
				keys.identity(id),
			)
		};
		assert_ne!(
			position(&g1),
			position(&g2),
			"premise: row {id}'s position differs between the layouts"
		);
	}

	// Recorded before any ALTER: a committed write of row 1, and a DELETE of row 2.
	let mut expected = Winners::new();
	let write = write_meta(&g1, 1, uuid_v7());
	let write_batch = rows_at(&g1, &[(1, "at g1")]);
	let written = write_through(&cluster, cluster.leader().await, write, write_batch.clone()).await;
	assert_committed(&written, "row 1");
	expected.insert(1, live(written.write.commit_hlc, 1));
	write_at(&cluster, &g1, &[(2, "at g1")], "row 2").await;
	let deleted = delete_at(&cluster, &g1, &keys, &[2], "row 2 deleted").await;
	assert_eq!(deleted.counts, [1, 0, 0]);
	expected.insert(2, tombstone(deleted.commit_hlc, 1));
	let recorded = Recorded {
		write,
		write_batch,
		write_hlc: written.write.commit_hlc,
		delete: deleted.meta,
		deleted_row: keys.identity(2),
		delete_hlc: deleted.commit_hlc,
	};
	expect_proved_everywhere(&cluster, table, &keys, &expected, "before the ALTER").await;

	// D7 (c): refused at ParentDecisions admission; nothing is applied.
	assert_refused_at_admission(
		&submit(&cluster, &table_update(&g1, &g2)).await,
		"a partition-width ALTER",
	);
	for node in NODES {
		assert_eq!(
			retained_at(&cluster, node, table).await,
			[1],
			"nothing applied at {node}"
		);
	}

	// Forced past admission: D6 (c) fails the table closed.
	apply_directly(&cluster, alter_update(&g1, &g2), "the forced ALTER").await;
	until_every_node(&cluster, table, true).await;
	let reason = crate::schema::TableSchemaUnservable::PartitionWidthAcrossGenerations {
		oldest: 1,
		oldest_width: None,
		generation: 2,
		width: crate::schema::table::partitioned_prefix_width(&g2),
	};
	assert!(
		reason_width_is_some(&reason),
		"premise: MultiRow partitions a spread table"
	);
	reason_everywhere(&cluster, table, &reason, "after the forced ALTER").await;
	fails_closed(
		&cluster,
		[&g1, &g2],
		&keys,
		&recorded,
		|at| rows_at(at, &[(3, "fresh")]),
		0x0156_0001,
		"after the forced ALTER",
	)
	.await;
	expect_proved_everywhere(
		&cluster,
		table,
		&keys,
		&expected,
		"every stored row as it was",
	)
	.await;

	// Replay: every member restarts uncleanly and applies its log to the same refusal.
	restart_every_member(&mut cluster, &g2).await;
	until_every_node(&cluster, table, true).await;
	reason_everywhere(&cluster, table, &reason, "after every member restarted").await;
	fails_closed(
		&cluster,
		[&g1, &g2],
		&keys,
		&recorded,
		|at| rows_at(at, &[(3, "fresh")]),
		0x0156_0002,
		"after every member restarted",
	)
	.await;
	expect_proved_everywhere(
		&cluster,
		table,
		&keys,
		&expected,
		"every stored row as it was, after the restart",
	)
	.await;
	shut_down(cluster).await;
}

/// Amendment 2 (D6 (d), D7 (d)): an ALTER that adds a second column named `v`, whose default
/// an old row would lose to the first one.
/// - Under ParentDecisions, admission refuses it by name, and nothing is applied.
/// - Forced through Raft past admission, the table fails closed at every node as Amendment
///   1's does, named by D6 (d), and so it does after an unclean restart of every member.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_repeated_column_alter_is_refused_at_admission_and_a_forced_one_fails_closed() {
	let (mut cluster, leader, _) = ready().await;
	let g1 = spread_single_row();
	let table = g1.table_object_id;
	apply_directly(&cluster, schema_update(&g1), "the table").await;
	until_settled(&cluster, &g1).await;
	let g2 = super::schema_unservable::with_column(
		&g1,
		Field::new("v", DataType::Utf8, true).with_metadata(
			[(
				crate::schema::TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(),
				"US".to_owned(),
			)]
			.into(),
		),
	);
	// The canonical encoding refuses two values under one column name before the table is
	// checked, so a fresh row that reaches the check has NULL in both.
	let row_without_values = |at: &TableSchemaDescriptor| {
		let schema = Arc::new(at.arrow_schema().unwrap());
		let columns = schema
			.fields()
			.iter()
			.map(|field| -> arrow::array::ArrayRef {
				match field.name().as_str() {
					"id" => Arc::new(Int64Array::from(vec![3])),
					_ => arrow::array::new_null_array(field.data_type(), 1),
				}
			})
			.collect();
		RecordBatch::try_new(schema, columns).unwrap()
	};
	let keys = Keys::of(&cluster, leader, &g1, 1..=3);
	let write = write_meta(&g1, 1, uuid_v7());
	let write_batch = rows_at(&g1, &[(1, "at g1")]);
	let written = write_through(&cluster, cluster.leader().await, write, write_batch.clone()).await;
	assert_committed(&written, "row 1");
	write_at(&cluster, &g1, &[(2, "at g1")], "row 2").await;
	let deleted = delete_at(&cluster, &g1, &keys, &[2], "row 2 deleted").await;
	assert_eq!(deleted.counts, [1, 0, 0]);
	let recorded = Recorded {
		write,
		write_batch,
		write_hlc: written.write.commit_hlc,
		delete: deleted.meta,
		deleted_row: keys.identity(2),
		delete_hlc: deleted.commit_hlc,
	};

	assert_refused_at_admission(
		&submit(&cluster, &table_update(&g1, &g2)).await,
		"a repeated column name",
	);
	for node in NODES {
		assert_eq!(
			retained_at(&cluster, node, table).await,
			[1],
			"nothing applied at {node}"
		);
	}

	apply_directly(&cluster, alter_update(&g1, &g2), "the forced ALTER").await;
	let reason = crate::schema::TableSchemaUnservable::RepeatedColumnName {
		column: "v".into(),
		generation: 2,
	};
	for (hold, what) in [
		(0x0156_0003, "after the forced ALTER"),
		(0x0156_0004, "after every member restarted"),
	] {
		until_every_node(&cluster, table, true).await;
		reason_everywhere(&cluster, table, &reason, what).await;
		fails_closed(
			&cluster,
			[&g1, &g2],
			&keys,
			&recorded,
			row_without_values,
			hold,
			what,
		)
		.await;
		if hold == 0x0156_0003 {
			restart_every_member(&mut cluster, &g2).await;
		}
	}
	shut_down(cluster).await;
}

fn reason_width_is_some(reason: &crate::schema::TableSchemaUnservable) -> bool {
	matches!(
		reason,
		crate::schema::TableSchemaUnservable::PartitionWidthAcrossGenerations {
			width: Some(_),
			..
		}
	)
}
