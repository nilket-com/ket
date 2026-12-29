//! Wendelon ADR 0156 S5: rows of several schema generations outlive what a cluster does to
//! them: certification, a leader's death, unclean restarts, cleanup and DROP. The recovery of
//! a lost store is in `mixed_generation_recovery`, and backup in `backup_restore`.

use super::append_only::append_only_descriptor;
use super::delete_update_across_generations::{
	alter, as_multi_row, restart_every_member, shut_down, spread_single_row,
};
use super::mixed_generation_reads::{
	Row, create, defaulted, delete, expect_rows, expect_rows_at, field, row, table, write, write_as,
};
use super::multi_row_delete::identity_of;
use super::read_after_alter::alter_update;
use super::schema_unservable::{apply_directly, until_every_node, with_column};
use super::*;
use crate::network::data_server::child_writes::SchemaGenerations;
use crate::schema::{Identity, ReadStatus};

/// One table's retained generations, oldest first, and what was written to it.
pub(super) struct Written {
	pub(super) generations: Vec<TableSchemaDescriptor>,
	/// Each live row as it was written, at its own generation.
	pub(super) stored: Vec<Row>,
	/// Each live row as the latest generation reads it.
	pub(super) read: Vec<Row>,
}

impl Written {
	pub(super) fn latest(&self) -> &TableSchemaDescriptor {
		self.generations.last().unwrap()
	}

	pub(super) fn retained(&self) -> SchemaGenerations {
		SchemaGenerations::new(self.generations.iter().rev().cloned().collect()).unwrap()
	}
}

/// 12 rows at each of three generations of `g1`'s table, enough for a placement to spread
/// them: a nullable `note` at generation 2, a `score` with a default at generation 3.
///
/// With `deletes`, one row of each of the first two generations is deleted, one at
/// generation 1 and one at generation 3, so tombstones of two generations lie among the rows.
/// With `relaid`, a fourth generation changes only the layout: its rows have the same Arrow
/// schema as the third's.
pub(super) async fn three_generations(
	cluster: &Cluster,
	g1: TableSchemaDescriptor,
	deletes: bool,
	relaid: bool,
) -> Written {
	let what = g1.table_name.clone();
	create(cluster, &g1).await;
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	let g3 = with_column(&g2, defaulted("score", DataType::Int64, false, "-7"));
	let values = |generation: i64| {
		(0..12).map(move |at| ((100 * generation + at).to_string(), format!("{at:04}")))
	};
	let mut stored = Vec::new();
	let mut read = Vec::new();

	let rows: Vec<Row> = values(1)
		.map(|(id, v)| row([Some(&id), Some(&v)]))
		.collect();
	write(cluster, &g1, &rows, &what).await;
	read.extend(values(1).map(|(id, v)| row([Some(&id), Some(&v), None, Some("-7")])));
	stored.extend(rows);
	if deletes {
		delete(cluster, &g1, &g1, &[100], &what).await;
	}
	alter(cluster, &g1, &g2).await;
	let rows: Vec<Row> = values(2)
		.map(|(id, v)| row([Some(&id), Some(&v), Some("g2")]))
		.collect();
	write(cluster, &g2, &rows, &what).await;
	read.extend(values(2).map(|(id, v)| row([Some(&id), Some(&v), Some("g2"), Some("-7")])));
	stored.extend(rows);
	alter(cluster, &g2, &g3).await;
	let rows: Vec<Row> = values(3)
		.map(|(id, v)| row([Some(&id), Some(&v), None, Some("3")]))
		.collect();
	write(cluster, &g3, &rows, &what).await;
	read.extend(rows.iter().cloned());
	stored.extend(rows);
	let mut generations = vec![g1.clone(), g2, g3.clone()];
	if relaid {
		let g4 = as_multi_row(&g3);
		assert_eq!(
			g4.arrow_schema().unwrap(),
			g3.arrow_schema().unwrap(),
			"premise: two generations of one Arrow schema"
		);
		alter(cluster, &g3, &g4).await;
		let rows: Vec<Row> = values(4)
			.map(|(id, v)| row([Some(&id), Some(&v), Some("g4"), Some("4")]))
			.collect();
		write(cluster, &g4, &rows, &what).await;
		read.extend(rows.iter().cloned());
		stored.extend(rows);
		generations.push(g4);
	}
	if deletes {
		delete(cluster, &g1, generations.last().unwrap(), &[200], &what).await;
		for id in ["100", "200"] {
			for rows in [&mut stored, &mut read] {
				rows.retain(|row| row[0].as_deref() != Some(id));
			}
		}
	}
	Written {
		generations,
		stored,
		read,
	}
}

/// Rows of three generations, or four, under every placement ParentDecisions writes.
pub(super) async fn every_placement(cluster: &Cluster) -> Vec<Written> {
	let mut written = Vec::new();
	for (g1, deletes, relaid) in [
		(table("recovered_identity", 0x71), true, true),
		(spread_single_row(), true, false),
		(column_located(), false, false),
		(append_only_descriptor(), false, false),
	] {
		written.push(three_generations(cluster, g1, deletes, relaid).await);
	}
	written
}

pub(super) fn now_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64
}

/// The certified base `slab` holds, in key order, each entry with its position.
pub(super) async fn base_of(
	slab: &SlabManager,
) -> Vec<crate::storage::index::certified_base::BaseEntry> {
	let mut entries = slab
		.persistent_index()
		.unwrap()
		.base_entries(false)
		.await
		.unwrap();
	entries.sort_by_key(|entry| entry.key());
	entries
}

/// Every row of three and four generations, under every placement, is read exactly:
/// - once one base certifies them, and beside a row written since;
/// - from the two others after the leader dies;
/// - after it reopens, and after every member restarts uncleanly;
/// - once a second base certifies the later row beside the inherited ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rows_of_every_generation_outlive_certification_a_leaders_death_and_restarts() {
	let (mut cluster, _, _) = ready().await;
	let mut written = every_placement(&cluster).await;
	let now = now_ms();
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	for table in &mut written {
		let what = format!("{} once certified", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
		// Issued after the floor the certification jumped to. It is written before anything
		// restarts: a lease taken after a jump begins ahead of the real clock.
		let added = row([Some("900"), Some("0900"), Some("late"), Some("9")]);
		let issued = uuid_v7_at(now + 120_000);
		write_as(
			&cluster,
			table.latest(),
			issued,
			std::slice::from_ref(&added),
			&what,
		)
		.await;
		table.read.push(added);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}

	let leader = cluster.leader().await;
	cluster.stop(leader, true).await;
	let survivors: Vec<u32> = NODES.into_iter().filter(|id| *id != leader).collect();
	for table in &written {
		let what = format!("{} without the leader", table.latest().table_name);
		expect_rows_at(&cluster, &survivors, table.latest(), &table.read, &what).await;
	}
	cluster.reopen(leader).await;
	until_settled(&cluster, written[0].latest()).await;
	for table in &written {
		let what = format!("{} with the leader back", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}

	restart_every_member(&mut cluster, written[0].latest()).await;
	for table in &written {
		let what = format!("{} after every restart", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}
	jump_floor(&cluster, now + 200_000).await;
	until_active(&cluster, 2).await;
	let bases = [
		base_of(&cluster.node(NODES[0]).slab).await,
		base_of(&cluster.node(NODES[1]).slab).await,
		base_of(&cluster.node(NODES[2]).slab).await,
	];
	assert_eq!(bases[0], bases[1]);
	assert_eq!(bases[0], bases[2]);
	for table in &written {
		let what = format!("{} certified again", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}
	shut_down(cluster).await;
}

/// Cleanup after a certified generation reclaims exactly the superseded versions, whatever
/// generation wrote them: a row of generation 1 overwritten at 2, one of 1 deleted at 2, and
/// one of 2 overwritten at 3. Each winner stays, also the ones of the older generations.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cleanup_reclaims_superseded_rows_of_every_generation() {
	let (cluster, leader, _) = ready().await;
	let g1 = table("cleaned", 0x75);
	create(&cluster, &g1).await;
	for id in ["1", "2", "3"] {
		write(
			&cluster,
			&g1,
			&[row([Some(id), Some("old")])],
			"at generation 1",
		)
		.await;
	}
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	alter(&cluster, &g1, &g2).await;
	for id in ["1", "4", "5"] {
		let added = row([Some(id), Some("newer"), Some("g2")]);
		write(&cluster, &g2, &[added], "at generation 2").await;
	}
	delete(&cluster, &g1, &g2, &[2], "at generation 2").await;
	let g3 = with_column(&g2, defaulted("score", DataType::Int64, false, "-7"));
	alter(&cluster, &g2, &g3).await;
	let newest = row([Some("4"), Some("newest"), None, Some("3")]);
	write(
		&cluster,
		&g3,
		std::slice::from_ref(&newest),
		"at generation 3",
	)
	.await;
	let expected = [
		row([Some("1"), Some("newer"), Some("g2"), Some("-7")]),
		row([Some("3"), Some("old"), None, Some("-7")]),
		newest,
		row([Some("5"), Some("newer"), Some("g2"), Some("-7")]),
	];
	until_copies_sent(&cluster).await;
	expect_rows(&cluster, &g3, &expected, "before cleanup").await;

	let mut obsolete = Vec::new();
	for id in [1, 2, 4] {
		let key = identity_of(&cluster, leader, &g1, id);
		let versions = owned_versions(&cluster, leader, key).await;
		assert_eq!(versions.len(), 2, "premise: row {id} was superseded once");
		obsolete.push((key, versions[0]));
	}
	for node in NODES {
		cluster.node(node).slab.force_seal_active_for_test().await;
	}
	jump_floor(&cluster, now_ms() + 60_000).await;
	until_active(&cluster, 1).await;
	let deadline = tokio::time::Instant::now() + BOUND;
	for node in NODES {
		let slab = &cluster.node(node).slab;
		let index = slab.persistent_index().unwrap();
		loop {
			let stored: usize = obsolete
				.iter()
				.map(|(key, hlc)| {
					slab.version_locations(TenantId::ZERO, *key, *hlc)
						.unwrap()
						.len()
				})
				.sum();
			let debt = index.debt_page(None, 100).await.unwrap().len();
			if stored == 0 && debt == 0 {
				break;
			}
			assert!(
				tokio::time::Instant::now() < deadline,
				"node {node}: {stored} superseded copies and {debt} debt records remain"
			);
			tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		}
		let base = base_of(slab).await;
		assert_eq!(base.len(), 5, "four rows and a tombstone at {node}");
		for entry in &base {
			let key = Identity::new(entry.key_identity);
			let stored = slab
				.version_locations(entry.tenant, key, entry.hlc)
				.unwrap();
			assert!(
				!stored.is_empty(),
				"a winner is stored at {node}: {entry:?}"
			);
		}
	}
	expect_rows(&cluster, &g3, &expected, "after cleanup").await;
	shut_down(cluster).await;
}

/// A table that racing DDL made unservable can still be dropped, for both reasons a forced
/// ALTER gives: rows at other positions (D6 (c)) and a repeated column name (D6 (d)). The DROP
/// finalizes, the certified base then excludes the table at every node, and another table
/// keeps its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_forced_unservable_can_still_be_dropped() {
	let (cluster, _, _) = ready().await;
	let kept = table("kept", 0x77);
	create(&cluster, &kept).await;
	let rows = [row([Some("1"), Some("one")]), row([Some("2"), Some("two")])];
	write(&cluster, &kept, &rows, "the kept table").await;
	let moved = spread_single_row();
	let repeated = table("repeated", 0x78);
	let mut forced = Vec::new();
	for (g1, g2) in [
		(moved.clone(), as_multi_row(&moved)),
		(
			repeated.clone(),
			with_column(&repeated, field("v", DataType::Utf8, true)),
		),
	] {
		create(&cluster, &g1).await;
		write(&cluster, &g1, &rows, &g1.table_name).await;
		forced.push((g1, g2));
	}
	let now = now_ms();
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let of = |base: &[crate::storage::index::certified_base::BaseEntry],
	          at: &TableSchemaDescriptor| {
		base.iter()
			.filter(|entry| entry.table == at.table_object_id)
			.count()
	};
	for (g1, g2) in &forced {
		apply_directly(&cluster, alter_update(g1, g2), "the forced ALTER").await;
		until_every_node(&cluster, g1.table_object_id, true).await;
		let base = base_of(&cluster.node(NODES[0]).slab).await;
		assert_eq!(of(&base, g1), 2, "premise: {} is certified", g1.table_name);
	}
	for (_, g2) in &forced {
		super::drop_exclusion::drop_logically(&cluster, g2).await;
	}
	jump_floor(&cluster, now + 200_000).await;
	let by = tokio::time::Instant::now() + BOUND;
	for node in NODES {
		// Each DROP may be excluded by a generation of its own.
		let base = loop {
			let base = base_of(&cluster.node(node).slab).await;
			if forced.iter().all(|(g1, _)| of(&base, g1) == 0) {
				break base;
			}
			assert!(
				tokio::time::Instant::now() < by,
				"node {node} never excluded both dropped tables"
			);
			tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		};
		assert_eq!(of(&base, &kept), 2, "at {node}");
		for (g1, g2) in &forced {
			for at in [g1, g2] {
				let answer = read_at(&cluster, node, at).await;
				assert_ne!(answer.status, Some(ReadStatus::OK), "{answer:?}");
				assert!(answer.batches.is_empty(), "{answer:?}");
			}
		}
	}
	expect_rows(&cluster, &kept, &rows, "the kept table").await;
	shut_down(cluster).await;
}
