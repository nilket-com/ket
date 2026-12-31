//! DC-369: what the proof that a certified base is stored reads. A table without a primary key
//! keeps a statement's rows of one range in one frame. The proof reads no whole frame for one
//! row. (On main it does, once for each entry: both tests fail there.)
use super::*;
use crate::storage::manager::version_identity::whole_frames;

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

/// After an unclean stop the validation of the active base reads no whole frame for one entry;
/// after a clean one it reads none at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unclean_start_reads_each_frame_of_the_base_once() {
	let (mut cluster, leader, descriptor) = append_only_ready().await;
	let now = now_ms();
	write_statements(&cluster, &descriptor, now).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	let store = cluster.configs[&follower].data_dir.clone();
	let entries = cluster
		.node(follower)
		.slab
		.persistent_index()
		.unwrap()
		.base_entries(false)
		.await
		.unwrap()
		.len() as u64;
	assert_eq!(entries, ROWS as u64);
	for crashed in [false, true] {
		cluster.stop(follower, crashed).await;
		whole_frames::watch(&store);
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
		let (frames, rows) = whole_frames::taken(&store);
		eprintln!(
			"stored check, unclean {crashed}: {frames} frames of {rows} rows for {entries} entries"
		);
		assert_eq!((frames, rows), (0, 0), "no whole frame for one row");
		until_settled(&cluster, &descriptor).await;
	}
}

/// A replacement proves the base it fetched before it records its recovery: no whole frame for
/// one entry, at its own store.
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
	let (replaced, control, _) =
		replacement::replace_after_writes(cluster, leader, descriptor, now, false, false).await;
	assert_eq!(replaced.lost, lost);
	let recorded = replacement::until_recorded(&replaced.cluster, &control).await;
	assert_eq!(recorded.gid, 1);
	let (frames, rows) = whole_frames::taken(&store);
	eprintln!("a replacement's stored check: {frames} frames of {rows} rows for {ROWS} entries");
	assert_eq!((frames, rows), (0, 0), "no whole frame for one row");
	drop(control);
}
