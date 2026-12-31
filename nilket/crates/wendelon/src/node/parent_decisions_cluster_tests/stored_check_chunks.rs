//! DC-369: a base's entries proved a chunk at a time give each entry the answer it has alone.
//! Only "all proved" is taken from the chunk; every other answer is the one of
//! `entry_is_stored`, entry by entry in the order given.
use super::*;
use crate::network::data_server::certification::{
	NotStored, StoredCheck, entries_are_stored, entry_is_stored,
};
use crate::storage::index::certified_base::{BaseEntry, Stopped};
use crate::storage::manager::version_identity::stale_once;

/// A base of two tables at one follower: the keyed table (one row in a frame), the table
/// without a primary key (many rows in a frame), and a tombstone.
async fn a_base() -> (Cluster, u32, Vec<BaseEntry>) {
	let (cluster, leader, keyed) = ready().await;
	let appended = append_only::append_only_descriptor();
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&appended),
		))
		.await
		.unwrap();
	until_settled(&cluster, &appended).await;
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let mut first = None;
	for statement in 0..4_i64 {
		let rows: Vec<(i64, &str)> = (0..100).map(|row| (statement * 100 + row, "a")).collect();
		let meta = write_meta(&appended, rows.len(), uuid_v7_at(now));
		first.get_or_insert(meta);
		let leader = cluster.leader().await;
		assert_committed(
			&write_through(&cluster, leader, meta, named_rows(&appended, &rows)).await,
			"a statement without a key",
		);
	}
	for row in 0..24_i64 {
		let leader = cluster.leader().await;
		let meta = write_meta(&keyed, 1, uuid_v7_at(now));
		assert_committed(
			&write_through(&cluster, leader, meta, named_rows(&keyed, &[(row, "k")])).await,
			"a keyed row",
		);
	}
	let mut delete = delete_meta(&appended);
	delete.parent_write_id.client_uuid = uuid_v7_at(now + 1);
	let leader = cluster.leader().await;
	let deleted = delete_through(
		&cluster,
		leader,
		delete,
		vec![append_only::identity_of(&first.unwrap(), 0)],
	)
	.await;
	assert_eq!(deleted.write.status, WriteStatus::OK, "{deleted:?}");
	until_copies_sent(&cluster).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let leader = cluster.leader().await;
	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	let index = cluster.node(follower).slab.persistent_index().unwrap();
	let entries = index.base_entries(false).await.unwrap();
	assert_eq!(entries.len(), 424);
	assert_eq!(entries.iter().filter(|entry| entry.tombstone).count(), 1);
	(cluster, follower, entries)
}

/// What the entries get one at a time, in the order given: the first refusal.
pub(super) async fn one_by_one(
	cluster: &Cluster,
	node: u32,
	entries: &[BaseEntry],
) -> Result<(), String> {
	let node = cluster.node(node);
	for entry in entries {
		entry_is_stored(&node.slab, &node.state_machine, entry).await?;
	}
	Ok(())
}

pub(super) async fn together(
	cluster: &Cluster,
	node: u32,
	entries: &[BaseEntry],
) -> (Result<(), NotStored>, StoredCheck) {
	let node = cluster.node(node);
	let mut check = StoredCheck::default();
	let mut look = || Ok(());
	let answer = entries_are_stored(
		&node.slab,
		&node.state_machine,
		entries,
		&mut look,
		&mut check,
	)
	.await;
	(answer, check)
}

/// The frames the row entries' copies lie in.
fn frames(cluster: &Cluster, node: u32, entries: &[BaseEntry]) -> usize {
	let slab = &cluster.node(node).slab;
	let mut frames = std::collections::BTreeSet::new();
	for entry in entries.iter().filter(|entry| !entry.tombstone) {
		let key = crate::schema::Identity::new(entry.key_identity);
		for location in slab
			.version_locations(entry.tenant, key, entry.hlc)
			.unwrap()
		{
			frames.insert((location.slab_id, location.offset));
		}
	}
	frames.len()
}

/// The answer together is the answer one by one; and a refusal went through one chunk, once.
async fn same_answer(cluster: &Cluster, node: u32, entries: &[BaseEntry], refused: &str) {
	let alone = one_by_one(cluster, node, entries).await;
	assert_eq!(alone.as_ref().err().map(String::as_str), Some(refused));
	let (answer, check) = together(cluster, node, entries).await;
	assert_eq!(answer, Err(NotStored::Refused(alone.unwrap_err())));
	assert_eq!((check.chunks, check.chunks_one_by_one), (1, 1));
}

pub(super) fn key_of(entry: &BaseEntry) -> crate::schema::Identity {
	crate::schema::Identity::new(entry.key_identity)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_sound_base_is_proved_with_each_frame_read_once() {
	let (cluster, node, entries) = a_base().await;
	assert_eq!(one_by_one(&cluster, node, &entries).await, Ok(()));
	let (answer, check) = together(&cluster, node, &entries).await;
	assert_eq!(answer, Ok(()));
	assert_eq!((check.chunks, check.chunks_one_by_one), (1, 0));
	let frames = frames(&cluster, node, &entries) as u64;
	assert_eq!(check.frames_read, frames, "each frame once");
	// 423 row entries; the keyed table's 24 rows have a frame each.
	assert!((24..100).contains(&frames), "{frames} frames");
	assert_eq!(check.frames_read + check.copies_reused, 423);
	// In any order of the entries the answer is the same.
	let mut turned = entries.clone();
	turned.reverse();
	assert_eq!(together(&cluster, node, &turned).await.0, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_version_that_is_not_stored_is_refused_as_alone() {
	let (cluster, node, entries) = a_base().await;
	let slab = &cluster.node(node).slab;
	// Two of them, the later one first in location order or not: the first in the order given.
	for at in [300, 40] {
		let entry = &entries[at];
		slab.forget_version_for_test(entry.tenant, key_of(entry), entry.hlc);
	}
	same_answer(
		&cluster,
		node,
		&entries,
		"a certified entry has no stored copy",
	)
	.await;
	let mut turned = entries.clone();
	turned.reverse();
	same_answer(
		&cluster,
		node,
		&turned,
		"a certified entry has no stored copy",
	)
	.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_row_stored_where_a_tombstone_is_certified_and_the_other_way() {
	let (cluster, node, entries) = a_base().await;
	let tombstone = entries.iter().position(|entry| entry.tombstone).unwrap();
	let row = entries.iter().position(|entry| !entry.tombstone).unwrap();
	let mut swapped = entries.clone();
	swapped[tombstone].tombstone = false;
	let alone = one_by_one(&cluster, node, &swapped).await.unwrap_err();
	let (answer, check) = together(&cluster, node, &swapped).await;
	assert_eq!(answer, Err(NotStored::Refused(alone)));
	assert_eq!(check.chunks_one_by_one, 1);
	let mut swapped = entries.clone();
	swapped[row].tombstone = true;
	same_answer(
		&cluster,
		node,
		&swapped,
		"a certified tombstone is stored as a row",
	)
	.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_copy_with_other_content_is_refused_as_alone() {
	let (cluster, node, entries) = a_base().await;
	// The row entries: where the one tombstone lies among the keys is not fixed.
	let rows: Vec<usize> = (0..entries.len())
		.filter(|at| !entries[*at].tombstone)
		.collect();
	// The entry's digest is not the stored row's.
	let mut other = entries.clone();
	other[rows[200]].row_digest[0] ^= 0xFF;
	same_answer(
		&cluster,
		node,
		&other,
		"a certified entry's stored content differs",
	)
	.await;
	// A second copy listed for a version, which is another row: the first copy is right.
	let slab = &cluster.node(node).slab;
	let (version, elsewhere) = (&entries[rows[100]], &entries[rows[101]]);
	let mut wrong = slab
		.version_locations(elsewhere.tenant, key_of(elsewhere), elsewhere.hlc)
		.unwrap()[0];
	wrong.hlc = version.hlc;
	slab.list_location_for_test(version.tenant, key_of(version), wrong, false);
	same_answer(
		&cluster,
		node,
		&entries,
		"a certified entry's stored content differs",
	)
	.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_frame_that_does_not_decode_is_refused_as_alone() {
	use std::io::{Read, Seek, SeekFrom, Write};
	let (cluster, node, entries) = a_base().await;
	let slab = &cluster.node(node).slab;
	let entry = entries.iter().rev().find(|entry| !entry.tombstone).unwrap();
	let location = slab
		.version_locations(entry.tenant, key_of(entry), entry.hlc)
		.unwrap()[0];
	let path = slab
		.data_dir()
		.join(format!("slab_{:016x}.wnd", location.slab_id));
	let mut file = std::fs::OpenOptions::new()
		.read(true)
		.write(true)
		.open(&path)
		.unwrap();
	let at = location.offset + u64::from(location.length) / 2;
	let mut byte = [0_u8];
	file.seek(SeekFrom::Start(at)).unwrap();
	file.read_exact(&mut byte).unwrap();
	file.seek(SeekFrom::Start(at)).unwrap();
	file.write_all(&[byte[0] ^ 0xFF]).unwrap();
	file.sync_all().unwrap();
	let alone = one_by_one(&cluster, node, &entries).await.unwrap_err();
	let (answer, check) = together(&cluster, node, &entries).await;
	assert_eq!(answer, Err(NotStored::Refused(alone)));
	assert_eq!(check.chunks_one_by_one, 1);
}

/// A copy that is not readable once, as a location that went stale between its listing and
/// its read: the chunk is gone through one by one, and is proved.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_copy_that_is_unreadable_once_does_not_refuse_the_base() {
	let (cluster, node, entries) = a_base().await;
	let store = cluster.node(node).slab.data_dir().to_path_buf();
	stale_once::arm(&store);
	let (answer, check) = together(&cluster, node, &entries).await;
	assert!(!stale_once::waits(&store), "the reader came to it");
	assert_eq!(answer, Ok(()));
	assert_eq!((check.chunks, check.chunks_one_by_one), (1, 1));
}

/// The stop is asked before every copy and at least once for every entry, and ends the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_ends_the_proof_wherever_it_is_seen() {
	let (cluster, node, entries) = a_base().await;
	let server = cluster.node(node);
	// Without a stop: how often it is asked.
	let mut asked = 0_u64;
	let mut look = || {
		asked += 1;
		Ok(())
	};
	let mut check = StoredCheck::default();
	let proved = entries_are_stored(
		&server.slab,
		&server.state_machine,
		&entries,
		&mut look,
		&mut check,
	)
	.await;
	assert_eq!(proved, Ok(()));
	// Once for each entry at its listing, once for each copy at its read.
	assert_eq!(asked, 424 + 423);
	for stop_at in [1, 2, 424, 425, 600, asked] {
		let mut left = stop_at;
		let mut look = || {
			left -= 1;
			if left == 0 { Err(Stopped) } else { Ok(()) }
		};
		let mut check = StoredCheck::default();
		let stopped = entries_are_stored(
			&server.slab,
			&server.state_machine,
			&entries,
			&mut look,
			&mut check,
		)
		.await;
		assert_eq!(stopped, Err(NotStored::Stopped), "at look {stop_at}");
	}
	// And while a chunk is gone through one by one.
	stale_once::arm(server.slab.data_dir());
	let mut left = 424 + 1 + 100;
	let mut look = || {
		left -= 1;
		if left == 0 { Err(Stopped) } else { Ok(()) }
	};
	let mut check = StoredCheck::default();
	let stopped = entries_are_stored(
		&server.slab,
		&server.state_machine,
		&entries,
		&mut look,
		&mut check,
	)
	.await;
	assert_eq!(stopped, Err(NotStored::Stopped));
	assert_eq!(check.chunks_one_by_one, 1);
}

/// A tombstone's location listed among the copies of a row entry: refused as alone, whether
/// it is listed first or last.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tombstone_location_among_a_rows_copies_is_refused_as_alone() {
	for first in [false, true] {
		let (cluster, node, entries) = a_base().await;
		let slab = &cluster.node(node).slab;
		let tombstone = entries.iter().find(|entry| entry.tombstone).unwrap();
		let row = entries.iter().rev().find(|entry| !entry.tombstone).unwrap();
		let mut listed = slab
			.version_locations(tombstone.tenant, key_of(tombstone), tombstone.hlc)
			.unwrap()[0];
		assert!(listed.is_tombstone);
		listed.hlc = row.hlc;
		slab.list_location_for_test(row.tenant, key_of(row), listed, first);
		let alone = one_by_one(&cluster, node, &entries).await.unwrap_err();
		eprintln!("a tombstone location among a row's copies, first {first}: {alone}");
		let (answer, check) = together(&cluster, node, &entries).await;
		assert_eq!(answer, Err(NotStored::Refused(alone)));
		assert_eq!((check.chunks, check.chunks_one_by_one), (1, 1));
	}
}
