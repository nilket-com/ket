//! DC-369: what the proof that a certified base is stored reads. A table without a primary key
//! keeps a statement's rows of one range in one frame. The proof reads each of those frames once
//! for all the entries in it, and no whole frame for one row.
use super::*;
use crate::network::data_server::certification::stored_checks;
use crate::storage::manager::version_identity::{stale_once, whole_frames};

/// Statements of this many rows: frames of many rows.
const STATEMENT: i64 = 250;
const ROWS: i64 = 2_000;

/// The table without a primary key, on a cluster that is ready.
async fn append_only_ready() -> (Cluster, u32, TableSchemaDescriptor) {
	let (cluster, leader, _) = ready().await;
	let descriptor = append_only::append_only_descriptor();
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&descriptor),
		))
		.await
		.unwrap();
	until_settled(&cluster, &descriptor).await;
	(cluster, leader, descriptor)
}

/// `ROWS` rows in statements of `STATEMENT`, each identity issued at `at`.
async fn write_statements(cluster: &Cluster, descriptor: &TableSchemaDescriptor, at: u64) {
	for from in (0..ROWS).step_by(STATEMENT as usize) {
		let ids: Vec<i64> = (from..from + STATEMENT).collect();
		let values: Vec<String> = ids.iter().map(|id| format!("row-{id}")).collect();
		let batch = RecordBatch::try_new(
			Arc::new(descriptor.arrow_schema().unwrap()),
			vec![
				Arc::new(Int64Array::from(ids)),
				Arc::new(StringArray::from(values)),
			],
		)
		.unwrap();
		let leader = cluster.leader().await;
		let meta = write_meta(descriptor, STATEMENT as usize, uuid_v7_at(at));
		assert_committed(
			&write_through(cluster, leader, meta, batch).await,
			"a statement of the base",
		);
	}
	until_copies_sent(cluster).await;
}

fn now_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64
}

/// The frames that the entries of the store's active base lie in, and the entries' copies.
async fn frames_of_the_base(slab: &crate::storage::SlabManager) -> (u64, u64) {
	let index = slab.persistent_index().unwrap();
	let mut copies = 0;
	let mut frames = std::collections::BTreeSet::new();
	for entry in index.base_entries(false).await.unwrap() {
		let key = crate::schema::Identity::new(entry.key_identity);
		for location in slab
			.version_locations(entry.tenant, key, entry.hlc)
			.unwrap()
		{
			frames.insert((location.slab_id, location.offset));
			copies += 1;
		}
	}
	(frames.len() as u64, copies)
}

/// After an unclean stop the validation of the active base reads each frame of the base once,
/// and no whole frame for one entry; after a clean one it reads none.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unclean_start_reads_each_frame_of_the_base_once() {
	let (mut cluster, leader, descriptor) = append_only_ready().await;
	let now = now_ms();
	write_statements(&cluster, &descriptor, now).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	let store = cluster.configs[&follower].data_dir.clone();
	let (frames, _) = frames_of_the_base(&cluster.node(follower).slab).await;
	assert!(frames * 10 <= ROWS as u64, "frames of many rows: {frames}");
	for crashed in [false, true] {
		cluster.stop(follower, crashed).await;
		whole_frames::watch(&store);
		stored_checks::watch(&store);
		cluster.reopen(follower).await;
		let peer = cluster.node(follower).data_server.decision_peer_for_test();
		let deadline = tokio::time::Instant::now() + BOUND;
		while !peer
			.base_validated
			.load(std::sync::atomic::Ordering::Acquire)
		{
			assert!(tokio::time::Instant::now() < deadline, "never validated");
			tokio::time::sleep(std::time::Duration::from_millis(5)).await;
		}
		let whole = whole_frames::taken(&store);
		let check = stored_checks::taken(&store);
		eprintln!("stored check, unclean {crashed}: {check:?}, whole frames for a row {whole:?}");
		assert_eq!(whole, (0, 0), "no whole frame for one row");
		if crashed {
			assert_eq!((check.chunks, check.chunks_one_by_one), (1, 0));
			assert_eq!(check.frames_read, frames, "each frame of the base once");
			assert_eq!(check.frames_read + check.copies_reused, ROWS as u64);
		} else {
			assert_eq!(check.chunks, 0, "a clean start proves no entry");
		}
		until_settled(&cluster, &descriptor).await;
	}
}

/// A replacement proves the base it fetched before it records its recovery: each frame once, at
/// its own store.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replacement_reads_each_frame_of_its_base_once() {
	let (cluster, leader, descriptor) = append_only_ready().await;
	let now = now_ms();
	write_statements(&cluster, &descriptor, now).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let lost = *NODES[1..].iter().find(|id| **id != leader).unwrap();
	let store = cluster.configs[&lost].data_dir.clone();
	whole_frames::watch(&store);
	stored_checks::watch(&store);
	let (replaced, control, _) =
		replacement::replace_after_writes(cluster, leader, descriptor, now, false, false).await;
	assert_eq!(replaced.lost, lost);
	let recorded = replacement::until_recorded(&replaced.cluster, &control).await;
	assert_eq!(recorded.gid, 1);
	let whole = whole_frames::taken(&store);
	let check = stored_checks::taken(&store);
	eprintln!("a replacement's stored check: {check:?}, whole frames for a row {whole:?}");
	assert_eq!(whole, (0, 0), "no whole frame for one row");
	assert_eq!(check.chunks_one_by_one, 0);
	assert!(check.chunks >= 1);
	// Its own store's frames are the pages it was sent, not the source's statements. A page
	// that no source answered in time starts the fetch over (DC-403), and the pages before it
	// are then stored twice: the store says what there was to read.
	let (frames, copies) = frames_of_the_base(&control.recovery_storage().await.unwrap()).await;
	assert!(copies >= ROWS as u64);
	assert!(frames * 10 <= ROWS as u64, "frames of many rows: {frames}");
	assert_eq!(check.frames_read, check.chunks * frames, "each frame once");
	assert_eq!(
		check.frames_read + check.copies_reused,
		check.chunks * copies
	);
	drop(control);
}

/// A follower that started after an unclean stop and validated its base, with its own
/// maintenance ended: only the test validates from here on. Its proofs take 500 entries to a
/// chunk, so the base of 2,000 is four chunks.
async fn started_unclean() -> (
	Cluster,
	u32,
	Vec<crate::storage::index::certified_base::BaseEntry>,
) {
	let (mut cluster, leader, descriptor) = append_only_ready().await;
	let now = now_ms();
	write_statements(&cluster, &descriptor, now).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	let store = cluster.configs[&follower].data_dir.clone();
	cluster.stop(follower, true).await;
	stored_checks::chunks_of(&store, 500);
	cluster.reopen(follower).await;
	let validated = cluster.node(follower).data_server.base_validated_for_test();
	let deadline = tokio::time::Instant::now() + BOUND;
	while !validated.load(std::sync::atomic::Ordering::Acquire) {
		assert!(tokio::time::Instant::now() < deadline, "never validated");
		tokio::time::sleep(std::time::Duration::from_millis(5)).await;
	}
	let maintenance = cluster.node(follower).handles.decision_maintenance.as_ref();
	let maintenance = maintenance.expect("the node's maintenance");
	maintenance.abort();
	while !maintenance.is_finished() {
		assert!(
			tokio::time::Instant::now() < deadline,
			"maintenance goes on"
		);
		tokio::time::sleep(std::time::Duration::from_millis(5)).await;
	}
	let index = cluster.node(follower).slab.persistent_index().unwrap();
	let entries = index.base_entries(false).await.unwrap();
	assert_eq!(entries.len(), ROWS as usize);
	(cluster, follower, entries)
}

/// The validation again, as after the unclean start, and what its proofs did.
async fn validated_again(
	cluster: &Cluster,
	node: u32,
) -> (
	Result<(), String>,
	crate::network::data_server::certification::StoredCheck,
) {
	let server = &cluster.node(node).data_server;
	let store = cluster.node(node).slab.data_dir().to_path_buf();
	server
		.base_validated_for_test()
		.store(false, std::sync::atomic::Ordering::Release);
	stored_checks::watch(&store);
	let answer = server.validate_certified_base().await;
	(answer, stored_checks::taken(&store))
}

/// The validation after an unclean start refuses a base with a version that is not stored,
/// wherever it lies: in the words of the proof of one entry, having gone through the chunk it
/// lies in, and no chunk after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unclean_start_refuses_a_lost_version_wherever_it_lies() {
	let (cluster, node, entries) = started_unclean().await;
	let (sound, check) = validated_again(&cluster, node).await;
	assert_eq!(sound, Ok(()));
	assert_eq!((check.chunks, check.chunks_one_by_one), (4, 0));
	assert_eq!(check.frames_read + check.copies_reused, ROWS as u64);
	// The last entry of the base, the first of a chunk, the last of the chunk before it, and
	// the first of the base: each one more loss, so the first in order moves to the front.
	for (lost, chunks) in [(1999, 4), (1000, 3), (999, 2), (0, 1)] {
		let entry = &entries[lost];
		let key = crate::schema::Identity::new(entry.key_identity);
		cluster
			.node(node)
			.slab
			.forget_version_for_test(entry.tenant, key, entry.hlc);
		let (refused, check) = validated_again(&cluster, node).await;
		assert_eq!(
			refused.as_ref().err().map(String::as_str),
			Some("a certified entry has no stored copy"),
			"entry {lost}"
		);
		assert_eq!(
			(check.chunks, check.chunks_one_by_one),
			(chunks, 1),
			"entry {lost}"
		);
		let validated = cluster.node(node).data_server.base_validated_for_test();
		assert!(!validated.load(std::sync::atomic::Ordering::Acquire));
	}
}

/// A copy that cannot be read once, as a location that went stale between its listing and its
/// read, does not refuse the base at the validation after an unclean start.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unclean_start_is_not_refused_by_a_copy_unreadable_once() {
	let (cluster, node, _) = started_unclean().await;
	let store = cluster.node(node).slab.data_dir().to_path_buf();
	stale_once::arm(&store);
	let (answer, check) = validated_again(&cluster, node).await;
	assert!(!stale_once::waits(&store));
	assert_eq!(answer, Ok(()));
	assert_eq!((check.chunks, check.chunks_one_by_one), (4, 1));
}

/// The same at a replacement's validation of the base it fetched: the recovery is recorded.
/// Its pages of 1,024 entries are proved as they come together, each entry once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replacement_is_not_refused_by_a_copy_unreadable_once() {
	let (cluster, leader, descriptor) = append_only_ready().await;
	let now = now_ms();
	write_statements(&cluster, &descriptor, now).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let lost = *NODES[1..].iter().find(|id| **id != leader).unwrap();
	let store = cluster.configs[&lost].data_dir.clone();
	stored_checks::chunks_of(&store, 512);
	stored_checks::watch(&store);
	stale_once::arm(&store);
	let (replaced, control, _) =
		replacement::replace_after_writes(cluster, leader, descriptor, now, false, false).await;
	let recorded = replacement::until_recorded(&replaced.cluster, &control).await;
	assert_eq!(recorded.gid, 1);
	assert!(!stale_once::waits(&store));
	let check = stored_checks::taken(&store);
	eprintln!("a replacement's stored check with a stale copy: {check:?}");
	// Pages of 1,024 and 976 entries, each two chunks of at most 512.
	assert_eq!((check.chunks, check.chunks_one_by_one), (4, 1));
	drop(control);
}
