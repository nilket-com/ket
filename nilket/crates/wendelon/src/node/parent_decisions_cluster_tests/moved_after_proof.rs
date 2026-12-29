//! Wendelon ADR 0181: a table query whose proved rows moved proves them again and answers.
//!
//! A table query proves its rows and then reads them again to execute. Between the two, or
//! in the middle of the execution, the store may move a proved row and remove the place the
//! proof read it at: the node's cleanup rewrites a sealed slab and its GC disposes of the old
//! one, or the leader's certified tier step replaces a tiered slab's object. The row is
//! stored here, proved, and nothing is wrong with it, so the statement answers it. A slab
//! whose every version a later generation reclaimed is retired; a statement that still holds
//! a row of it is older than that generation's cut and gets the retryable refusal.
//!
//! The statements here are held inside their execution, where the stall clock runs: the
//! members of these clusters are given a stall bound longer than any hold.

use super::*;
use crate::client::RowIdentityProjection;
use crate::schema::{ReadStatus, SlabId};
use crate::storage::RecordLocation;
use std::sync::atomic::Ordering::Release;

/// The rows of each of the table's writes: a frame of many rows.
const ROWS_PER_WRITE: usize = 40;
const WRITES: usize = 3;

/// A stall bound no hold of these tests reaches.
fn long_stall(cfg: &mut NodeBootstrapConfig) {
	cfg.query_stall_bound =
		crate::network::data_server::QueryStallBound::from_millis(120_000).unwrap();
}

/// A keyed table whose stored frames hold many rows, in one scan range.
fn many_row_descriptor() -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0xB3; 16]),
		SchemaGeneration::new(1).get(),
		"analytics",
		"events_moved",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::TableSpreadProjection(
			crate::schema::TableSpreadLocalityDescriptor {
				spread_factor: 1,
				prefix_bits: 16,
			},
		),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// Where `node` stores each live row of `table` now: its base entries' locations, in frame
/// order.
async fn stored_rows(cluster: &Cluster, node: u32, table: TableObjectId) -> Vec<RecordLocation> {
	let slab = &cluster.node(node).slab;
	let mut stored = Vec::new();
	for entry in slab
		.persistent_index()
		.unwrap()
		.base_entries(false)
		.await
		.unwrap()
		.iter()
		.filter(|entry| entry.table == table && !entry.tombstone)
	{
		let locations = slab
			.version_locations(
				TenantId::ZERO,
				crate::schema::Identity::new(entry.key_identity),
				entry.hlc,
			)
			.unwrap();
		assert_eq!(locations.len(), 1, "one stored copy of each row at {node}");
		stored.push(locations[0]);
	}
	stored.sort_unstable_by_key(|location| {
		(
			location.slab_id,
			location.offset,
			location.record_row_index.get(),
		)
	});
	stored
}

/// The distinct stored frames of `rows`.
fn frames_of(rows: &[RecordLocation]) -> Vec<(SlabId, u64)> {
	let mut frames: Vec<(SlabId, u64)> = rows
		.iter()
		.map(|location| (location.slab_id, location.offset))
		.collect();
	frames.dedup();
	frames
}

/// Validation 4. `WRITES` frames of `ROWS_PER_WRITE` rows each in one sealed slab, and one
/// overwritten row, so that the node's cleanup has that slab to rewrite. A query at the
/// leader answers the first rows of the first frame and is held before row `HELD_BEFORE`.
/// The cleanup then rewrites the slab, every row moves, and the GC disposes of the old slab.
/// The query goes on: it answers every row once. The rows it had not answered are proved
/// again where they are now, each new frame read once for that, and read once more to be
/// answered. The frame it held from the old slab answers none of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rows_moved_in_the_middle_of_a_frame_are_proved_again_and_each_answered_once() {
	const HELD_BEFORE: usize = 6;
	let (cluster, leader, _) = ready_with(Cluster::start_with(|_, cfg| {
		long_stall(cfg);
		None
	}))
	.await;
	let descriptor = many_row_descriptor();
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&descriptor),
		))
		.await
		.unwrap();
	until_settled(&cluster, &descriptor).await;
	let server = cluster.node(leader).data_server.clone();
	let pause_local = server.decision_peer_for_test().pause_local_cleanup.clone();
	pause_local.store(true, Release);
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let mut expected = Expected::new();
	for write in 0..WRITES {
		let values: Vec<(i64, String)> = (0..ROWS_PER_WRITE)
			.map(|row| {
				let id = (write * ROWS_PER_WRITE + row + 1) as i64;
				(id, format!("row-{id}"))
			})
			.collect();
		let rows: Vec<(i64, &str)> = values
			.iter()
			.map(|(id, value)| (*id, value.as_str()))
			.collect();
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, rows.len(), uuid_v7()),
				named_rows(&descriptor, &rows),
			)
			.await,
			"a write of many rows",
		);
		expected.extend(values);
	}
	// The slab's one obsolete version: the last row's first.
	let last = (WRITES * ROWS_PER_WRITE) as i64;
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(last, "again")]),
		)
		.await,
		"an overwrite",
	);
	expected.insert(last, "again".into());
	until_copies_sent(&cluster).await;
	for node in NODES {
		cluster.node(node).slab.force_seal_active_for_test().await;
	}
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;

	let slab = cluster.node(leader).slab.clone();
	let listed = stored_rows(&cluster, leader, descriptor.table_object_id).await;
	let listed_frames = frames_of(&listed);
	assert_eq!(listed.len(), expected.len(), "every row is stored here");
	let old = listed[0].slab_id;
	assert!(
		listed.iter().all(|location| location.slab_id == old),
		"premise: every row is in one sealed slab: {listed_frames:?}"
	);
	let first_frame = listed
		.iter()
		.filter(|location| location.offset == listed[0].offset)
		.count();
	assert!(
		first_frame > HELD_BEFORE && listed_frames.len() > WRITES - 1,
		"premise: {first_frame} rows in the first of {} frames; the query is held before row \
		 {HELD_BEFORE}",
		listed_frames.len()
	);

	let pause = slab.pause_execution_before_row_once(HELD_BEFORE);
	let meta = query_meta(&cluster, leader, &descriptor);
	let reading = tokio::spawn(async move { server.table_query_for_test(meta).await.unwrap() });
	tokio::time::timeout(BOUND, pause.reached.notified())
		.await
		.expect("the query is held in the middle of its first frame");
	let held_at = slab.query_frame_reads_for_test();
	pause_local.store(false, Release);
	let bound = tokio::time::Instant::now() + BOUND;
	let moved = loop {
		let now = stored_rows(&cluster, leader, descriptor.table_object_id).await;
		let gone = slab.disposed_for_test(old).await;
		if gone && now.iter().all(|location| location.slab_id != old) {
			break now;
		}
		assert!(
			tokio::time::Instant::now() < bound,
			"the cleanup never got there: disposed {gone}, rows now in {:?}",
			frames_of(&now)
		);
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	};
	let moved_frames = frames_of(&moved);
	pause.resume.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	let ended_at = slab.query_frame_reads_for_test();
	let (proved_again, executed) = (ended_at.0 - held_at.0, ended_at.1 - held_at.1);
	eprintln!(
		"ADR0181 many rows: {} rows in {} frames of {old:?}, held before row {HELD_BEFORE}; now \
		 in {} frames; answer {:?}, {} rows; after the hold: {proved_again} frame reads to \
		 prove, {executed} to execute",
		listed.len(),
		listed_frames.len(),
		moved_frames.len(),
		answer.status,
		answer
			.batches
			.iter()
			.map(|batch| batch.num_rows())
			.sum::<usize>(),
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	// `answered` fails on a row returned twice.
	assert_eq!(answered(&answer), expected);
	// The rows not yet answered were all in the old slab: one second proof, which reads
	// each frame they are in now once, and the execution reads each once.
	assert_eq!(
		proved_again,
		moved_frames.len() as u64,
		"the second proof reads each new frame once"
	);
	assert_eq!(
		executed,
		moved_frames.len() as u64,
		"the execution reads each new frame once, and the old slab's frame never again"
	);
}

/// A cluster whose members each tier to their own object store, with the leader's cleanup
/// paused; `long_stall` for a statement held inside its execution.
async fn tiering_cluster(tag: &'static str) -> (Cluster, u32, TableSchemaDescriptor) {
	tiering_cluster_with(tag, false).await
}

/// `tiering_cluster`; with `projected`, a tiered record of any size is read by the projected
/// read where a statement's program allows it, and a tiered slab does not come home.
async fn tiering_cluster_with(
	tag: &'static str,
	projected: bool,
) -> (Cluster, u32, TableSchemaDescriptor) {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(move |id, cfg| {
		let root = crate::test_support::TestDir::new(&format!("moved-after-proof-{tag}-{id}"));
		cfg.l2 = Some(crate::storage::ObjectStoreConfig::LocalFs {
			root: root.to_path_buf(),
		});
		cfg.tiering.scan_interval = std::time::Duration::from_millis(200);
		if projected {
			cfg.rehydration.promote_after_l2_reads = 0;
			cfg.l2_column_fetch.enabled = true;
			cfg.l2_column_fetch.min_record_bytes = crate::schema::RecordBodyByteLen::new(1);
		}
		long_stall(cfg);
		Some(root)
	}))
	.await;
	cluster
		.node(leader)
		.data_server
		.decision_peer_for_test()
		.pause_cleanup
		.store(true, Release);
	(cluster, leader, descriptor)
}

/// Writes `rows` in one write at `stamp_ms` (the wall clock when `None`).
async fn write_at(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	rows: &[(i64, &str)],
	stamp_ms: Option<u64>,
) {
	assert_committed(
		&write_through(
			cluster,
			leader,
			write_meta(
				descriptor,
				rows.len(),
				stamp_ms.map_or_else(uuid_v7, uuid_v7_at),
			),
			named_rows(descriptor, rows),
		)
		.await,
		"a write",
	);
	until_copies_sent(cluster).await;
}

/// Waits until the leader's sweeper has tiered `slabs` and their local files are gone.
async fn until_tiered(cluster: &Cluster, leader: u32, slabs: &[SlabId]) {
	let slab = &cluster.node(leader).slab;
	let deadline = tokio::time::Instant::now() + BOUND;
	for id in slabs {
		while slab.tier_pointer(*id).await.is_none() {
			assert!(
				tokio::time::Instant::now() < deadline,
				"slab {id:?} never tiered"
			);
			tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		}
		assert!(!slab.sealed_slab_ids().await.contains(id), "no local copy");
	}
}

/// One row's key and its newest owned version at the leader.
async fn newest(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	id: i64,
) -> (crate::schema::Identity, HybridTimestamp) {
	let key = cluster
		.node(leader)
		.data_server
		.row_identity_and_locality_for_test(
			TenantId::ZERO,
			descriptor,
			&named_rows(descriptor, &[(id, "x")]),
		)
		.0;
	let versions = owned_versions(cluster, leader, key).await;
	(key, *versions.last().expect("the row has a version"))
}

/// The tier's case of a row that moved, and a control: nothing is proved again. On the
/// leader a tiered slab holds an obsolete version of row 1 and row 3, and generation 1 is
/// certified. A query is held after its proof, which read row 3 in that slab. The leader's
/// certified tier step then replaces the slab's object with one that holds row 3 alone, at
/// another place in it. The query goes on and answers both rows. The place the proof listed
/// has not left: the slab's layout redirects it to where the row is in the replacement, and
/// the read there succeeds. So there is no second proof, on main and here.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tiered_row_whose_object_was_replaced_after_the_proof_is_answered() {
	use crate::network::data_server::child_writes::PauseStage;
	let (cluster, leader, descriptor) = tiering_cluster("replaced").await;
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	write_at(&cluster, leader, &descriptor, &[(1, "a")], None).await;
	// Its own write, after the obsolete one: in the replacement it is stored elsewhere.
	write_at(&cluster, leader, &descriptor, &[(3, "x")], None).await;
	let (three, three_hlc) = newest(&cluster, leader, &descriptor, 3).await;
	let source = slab.force_seal_active_for_test().await;
	write_at(&cluster, leader, &descriptor, &[(1, "b")], None).await;
	let winners = slab.force_seal_active_for_test().await;
	let expected = Expected::from([(1, "b".to_string()), (3, "x".to_string())]);
	until_tiered(&cluster, leader, &[source, winners]).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	until_base_reclaimed(&slab.persistent_index().unwrap()).await;
	let listed = slab
		.version_locations(TenantId::ZERO, three, three_hlc)
		.unwrap();
	assert_eq!(listed.len(), 1, "premise: row 3 is stored once");
	let listed = listed[0];
	assert_eq!(listed.slab_id, source, "premise: row 3 is in the source");

	let (held, release) = server.pause_coordinator_for_test(PauseStage::ReaderAfterProof);
	let meta = query_meta(&cluster, leader, &descriptor);
	let reading = {
		let server = server.clone();
		tokio::spawn(async move { server.table_query_for_test(meta).await.unwrap() })
	};
	tokio::time::timeout(BOUND, held.notified())
		.await
		.expect("the query is held after its proof");
	server
		.decision_peer_for_test()
		.pause_cleanup
		.store(false, Release);
	let bound = tokio::time::Instant::now() + BOUND;
	let moved = loop {
		let replaced = slab
			.tier_pointer(source)
			.await
			.is_some_and(|pointer| pointer.l2_uri.contains("certified/"));
		let now = slab
			.version_locations(TenantId::ZERO, three, three_hlc)
			.unwrap();
		if replaced && let [now] = now.as_slice() {
			break *now;
		}
		assert!(
			tokio::time::Instant::now() < bound,
			"the certified tier step never replaced {source:?}: replaced {replaced}, row 3 at \
			 {now:?}"
		);
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
	};
	assert_ne!(
		(moved.offset, moved.record_row_index),
		(listed.offset, listed.record_row_index),
		"premise: row 3 is at another place in the replacement"
	);
	let at_listed = slab
		.read_reusing(listed, None)
		.await
		.map(|bytes| bytes.len());
	assert!(
		at_listed.is_ok(),
		"the listed place is redirected: {at_listed:?}"
	);
	let second_proofs = slab.second_proofs_for_test();
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	eprintln!(
		"ADR0181 tier replacement: row 3 listed at {:?}@{}, now @{}; a read of the listed place \
		 now: {at_listed:?}; answer {:?}",
		listed.slab_id, listed.offset, moved.offset, answer.status
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
	assert_eq!(
		slab.second_proofs_for_test(),
		second_proofs,
		"a redirected place is read; nothing is proved again"
	);
}

/// Validation 5. A tiered slab on the leader holds row 2's only version, and generation 1 is
/// certified. A query proves row 2 there, passes its read authority check and is held before
/// its first read. Row 2 is then overwritten and generation 2 certified: every version of
/// that slab is obsolete, and the leader's certified tier step retires it. The query goes on.
/// Its cut is below generation 2's, and the row it proved is stored nowhere: it gets the
/// retryable refusal, never an execution failure, and no row. A new query answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_slab_retired_after_the_proof_refuses_as_retryable() {
	let (cluster, leader, descriptor) = tiering_cluster("retired").await;
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let floor = now + 60_000;
	write_at(&cluster, leader, &descriptor, &[(2, "a")], None).await;
	let (two, two_hlc) = newest(&cluster, leader, &descriptor, 2).await;
	let retired = slab.force_seal_active_for_test().await;
	write_at(&cluster, leader, &descriptor, &[(1, "x")], None).await;
	let other = slab.force_seal_active_for_test().await;
	until_tiered(&cluster, leader, &[retired, other]).await;
	jump_floor(&cluster, floor).await;
	until_active(&cluster, 1).await;
	until_base_reclaimed(&slab.persistent_index().unwrap()).await;
	let listed = slab
		.version_locations(TenantId::ZERO, two, two_hlc)
		.unwrap();
	assert_eq!(listed.len(), 1, "premise: row 2 is stored once");
	assert_eq!(listed[0].slab_id, retired, "premise: row 2 is in that slab");
	assert!(retired < other, "premise: row 2's frame is the first read");

	let pause = slab.pause_execution_before_row_once(1);
	let meta = query_meta(&cluster, leader, &descriptor);
	let reading = {
		let server = server.clone();
		tokio::spawn(async move { server.table_query_for_test(meta).await.unwrap() })
	};
	tokio::time::timeout(BOUND, pause.reached.notified())
		.await
		.expect("the query is held before its first read");
	write_at(&cluster, leader, &descriptor, &[(2, "b")], Some(floor + 1)).await;
	jump_floor(&cluster, floor + 120_000).await;
	until_active(&cluster, 2).await;
	server
		.decision_peer_for_test()
		.pause_cleanup
		.store(false, Release);
	let bound = tokio::time::Instant::now() + BOUND;
	loop {
		let pointer = slab.tier_pointer(retired).await;
		// The slab is fenced while the tier step works on it: not there yet.
		let left = slab.version_locations(TenantId::ZERO, two, two_hlc);
		if pointer.is_none() && left.as_ref().is_ok_and(Vec::is_empty) {
			break;
		}
		assert!(
			tokio::time::Instant::now() < bound,
			"the certified tier step never retired {retired:?}: pointer {pointer:?}, row 2's \
			 old version at {left:?}"
		);
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
	}
	let at_listed = slab
		.read_reusing(listed[0], None)
		.await
		.map(|bytes| bytes.len());
	pause.resume.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	eprintln!(
		"ADR0181 retirement: row 2 listed in {retired:?}; a read of the listed place now: \
		 {at_listed:?}; answer {:?}, {} batches",
		answer.status,
		answer.batches.len()
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::BACKPRESSURED),
		"{answer:?}"
	);
	assert!(answer.batches.is_empty(), "no row: {answer:?}");
	let expected = Expected::from([(1, "x".to_string()), (2, "b".to_string())]);
	expect_at(&cluster, leader, &descriptor, &expected, "a new query").await;
}

/// Validation 6, both sides of the limit. Two rows are stored in one slab. The execution's
/// read of the first row's place answers "left" three times: each time the rows are
/// proved again (they are where they were), and the statement answers both, each once.
/// When the place leaves a fourth time the execution lists nothing more: the statement is
/// refused as retryable, with no row, and it ends. A new statement answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_place_that_leaves_a_fourth_time_refuses_as_retryable() {
	let (cluster, leader, descriptor) = ready_with(Cluster::start()).await;
	write_at(&cluster, leader, &descriptor, &[(1, "a"), (2, "b")], None).await;
	let expected: Expected = [(1, "a".to_owned()), (2, "b".to_owned())].into();
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();
	let query = || async {
		let before = (
			slab.second_proofs_for_test(),
			slab.query_frame_reads_for_test(),
		);
		let meta = query_meta(&cluster, leader, &descriptor);
		let answer = tokio::time::timeout(BOUND, server.table_query_for_test(meta))
			.await
			.expect("the statement ends")
			.unwrap();
		let after = slab.query_frame_reads_for_test();
		(
			answer,
			slab.second_proofs_for_test() - before.0,
			after.0 - before.1.0,
		)
	};

	// A statement whose rows stay: the frames a proof of the two rows reads.
	let (answer, second_proofs, frames) = query().await;
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!((second_proofs, frames > 0), (0, true), "premise");

	slab.answer_execution_reads_as_left_for_test(0, 3);
	let (answer, second_proofs, proof_reads) = query().await;
	eprintln!(
		"ADR0181 limit, left 3 times: answer {:?}, {second_proofs} second proofs, \
		 {proof_reads} frame reads to prove",
		answer.status
	);
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	assert_eq!(
		second_proofs, 3,
		"one second proof each time the place left"
	);
	assert_eq!(
		proof_reads,
		frames + 3 * frames,
		"the proof's frame reads, and as many for each second proof"
	);

	slab.answer_execution_reads_as_left_for_test(0, 4);
	let (answer, second_proofs, proof_reads) = query().await;
	eprintln!(
		"ADR0181 limit, left 4 times: answer {:?}, {} batches, {second_proofs} second proofs, \
		 {proof_reads} frame reads to prove",
		answer.status,
		answer.batches.len()
	);
	assert_eq!(
		answer.status,
		Some(ReadStatus::BACKPRESSURED),
		"a version listed three times again is not listed a fourth: {answer:?}"
	);
	assert!(answer.batches.is_empty(), "no row: {answer:?}");
	assert_eq!(second_proofs, 3, "the fourth time nothing is listed");
	assert_eq!(proof_reads, frames + 3 * frames, "and nothing is read");

	let (answer, second_proofs, _) = query().await;
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	assert_eq!(second_proofs, 0, "a statement whose rows stay proves once");
}

/// Validation 6, the refusal after a sent batch. The table holds more rows than one
/// response batch, so the statement has sent its first batch when a later row's place
/// leaves four times. The refusal reaches the caller as the stream's end: a public client
/// gets the first batch and then the retryable status as an error, and does not ask again
/// (it could not: the rows it gave its caller cannot be taken back). No row of the partial
/// answer is given twice, and the partial answer is never a whole one. A new statement
/// answers every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refusal_after_a_sent_batch_reaches_the_caller_and_is_not_retried() {
	const ROWS_PER_WRITE: usize = 1_100;
	const WRITES: usize = 5;
	const ROWS: usize = ROWS_PER_WRITE * WRITES;
	/// The row whose place leaves: past the first response batch.
	const LEAVES_AT: usize = 4_600;
	let (cluster, leader, _) = ready_with(Cluster::start()).await;
	let descriptor = many_row_descriptor();
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&descriptor),
		))
		.await
		.unwrap();
	until_settled(&cluster, &descriptor).await;
	for write in 0..WRITES {
		let values: Vec<(i64, String)> = (0..ROWS_PER_WRITE)
			.map(|row| {
				let id = (write * ROWS_PER_WRITE + row + 1) as i64;
				(id, format!("row-{id}"))
			})
			.collect();
		let rows: Vec<(i64, &str)> = values
			.iter()
			.map(|(id, value)| (*id, value.as_str()))
			.collect();
		write_at(&cluster, leader, &descriptor, &rows, None).await;
	}
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();

	// The server's own answer: a batch, then the refusal.
	slab.answer_execution_reads_as_left_for_test(LEAVES_AT, 4);
	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = tokio::time::timeout(BOUND, server.table_query_for_test(meta))
		.await
		.expect("the statement ends")
		.unwrap();
	let sent = answered(&answer);
	eprintln!(
		"ADR0181 refusal after a batch: {ROWS} rows, the place of row {LEAVES_AT} left 4 times; \
		 answer {:?}, {} batches of {} rows",
		answer.status,
		answer.batches.len(),
		sent.len()
	);
	assert_eq!(
		answer.status,
		Some(ReadStatus::BACKPRESSURED),
		"{:?}",
		answer.status
	);
	assert!(
		!answer.batches.is_empty() && sent.len() < ROWS,
		"premise: a batch was sent before the refusal, and not every row"
	);
	assert_eq!(
		answer
			.batches
			.iter()
			.map(RecordBatch::num_rows)
			.sum::<usize>(),
		sent.len(),
		"no row of the partial answer twice"
	);

	// A public client: the same, as its caller sees it.
	let client = super::stopping_reads::client(&cluster, leader, &NODES);
	let mut meta: crate::schema::TableQueryRequestMeta = bytemuck::Zeroable::zeroed();
	meta.expected_epoch = client.epoch();
	meta.tenant_id = TenantId::ZERO;
	meta.table_object_id = descriptor.table_object_id;
	meta.schema_generation = descriptor.schema_generation;
	meta.physical_descriptor_fingerprint = *descriptor.physical_descriptor_fingerprint.as_bytes();
	meta.consistency = crate::schema::Consistency::LINEARIZABLE;
	meta.row_identity_projection = RowIdentityProjection::None.as_u8();
	let request = crate::client::TableQueryRequest {
		meta,
		descriptor: descriptor.clone(),
		pbc: Vec::new(),
		runtime_filter: None,
		row_identity: RowIdentityProjection::None,
	};
	let proofs_before = slab.query_frame_reads_for_test().0;
	slab.answer_execution_reads_as_left_for_test(LEAVES_AT, 4);
	let mut result = client
		.table_query(request.clone())
		.await
		.expect("the first batch is the statement's first answer");
	let mut rows = 0;
	let refusal = loop {
		match tokio::time::timeout(BOUND, result.next_batch())
			.await
			.expect("the stream goes on")
		{
			Ok(Some(batch)) => rows += batch.num_rows(),
			Ok(None) => panic!("a partial answer of {rows} rows ended as a whole one"),
			Err(refusal) => break refusal,
		}
	};
	let status = refusal
		.get_ref()
		.and_then(|source| source.downcast_ref::<crate::client::core::QueryStatusError>())
		.map(|error| error.status);
	eprintln!(
		"ADR0181 refusal after a batch, public client: {rows} rows, then {refusal}; terminal \
		 {:?}",
		result.terminal_status()
	);
	assert_eq!(status, Some(ReadStatus::BACKPRESSURED), "{refusal}");
	assert_eq!(result.terminal_status(), Some(ReadStatus::BACKPRESSURED));
	assert!(rows > 0 && rows < ROWS, "{rows} rows before the refusal");
	// One statement reached the server: its proof, and its three second proofs. An attempt
	// asked again would have proved again from the start.
	let one_statement = slab.query_frame_reads_for_test().0 - proofs_before;
	tokio::time::sleep(std::time::Duration::from_millis(500)).await;
	assert_eq!(
		slab.query_frame_reads_for_test().0 - proofs_before,
		one_statement,
		"nothing is asked again after the refusal"
	);
	assert_eq!(
		slab.second_proofs_for_test(),
		3 + 3,
		"three for each statement"
	);

	// A new statement, asked by the caller, answers every row.
	let mut result = client.table_query(request).await.unwrap();
	let mut rows = 0;
	while let Some(batch) = result.next_batch().await.unwrap() {
		rows += batch.num_rows();
	}
	assert_eq!(rows, ROWS);
}

/// Validation 8. The second proof reads each copy against the digest the first proof
/// checked. Here the copy it finds does not have that digest: to the second proof it has
/// other bytes than the row that was proved. The statement is refused as retryable and
/// answers no row; the row is not served from those bytes and is not dropped. A new
/// statement proves from the start and answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_copy_with_other_bytes_is_refused_by_the_second_proof() {
	let (cluster, leader, descriptor) = ready_with(Cluster::start()).await;
	write_at(&cluster, leader, &descriptor, &[(1, "a"), (2, "b")], None).await;
	let expected: Expected = [(1, "a".to_owned()), (2, "b".to_owned())].into();
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();

	slab.answer_execution_reads_as_left_for_test(0, 1);
	slab.second_proof_finds_other_bytes_once_for_test();
	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = tokio::time::timeout(BOUND, server.table_query_for_test(meta))
		.await
		.expect("the statement ends")
		.unwrap();
	eprintln!(
		"ADR0181 other bytes: answer {:?}, {} batches, {} second proofs",
		answer.status,
		answer.batches.len(),
		slab.second_proofs_for_test()
	);
	assert_eq!(answer.status, Some(ReadStatus::BACKPRESSURED), "{answer:?}");
	assert!(answer.batches.is_empty(), "no row is served: {answer:?}");
	assert_eq!(slab.second_proofs_for_test(), 1, "the second proof read it");

	// The same move with the bytes that were proved: answered.
	slab.answer_execution_reads_as_left_for_test(0, 1);
	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = server.table_query_for_test(meta).await.unwrap();
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	assert_eq!(slab.second_proofs_for_test(), 2);
}

/// Validation 7. Generation 1's base is installed and the reclaim of what it replaced is
/// held on its first page: the index holds the active base, the parked one and the reclaim's
/// debt at once. A statement proves its rows, and the place of the first leaves before the
/// execution reads it. The second proof lists the rows by their versions, as the first did,
/// and carries the digest it checks them against, so it needs nothing of the base that is
/// being replaced: the statement answers both rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_row_that_moves_while_a_new_base_is_being_installed_is_answered() {
	use crate::storage::index::certified_base::BasePagePause;
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, cfg| {
		long_stall(cfg);
		None
	}))
	.await;
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	write_at(&cluster, leader, &descriptor, &[(1, "a"), (3, "x")], None).await;
	write_at(&cluster, leader, &descriptor, &[(1, "b")], None).await;
	let expected: Expected = [(1, "b".to_owned()), (3, "x".to_owned())].into();
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();
	let index = slab.persistent_index().unwrap();

	let (reached, arrived) = std::sync::mpsc::channel();
	let (release, resume) = std::sync::mpsc::channel();
	*index.reclaim_page_hold.lock().unwrap() = Some(BasePagePause {
		reached,
		release: resume,
	});
	jump_floor(&cluster, now + 60_000).await;
	tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap()
		.expect("premise: the reclaim of the replaced base is held on a page");
	until_active(&cluster, 1).await;
	assert!(
		index.pending_base_work().await.unwrap(),
		"premise: the new base is installed and the old one is not reclaimed"
	);

	slab.answer_execution_reads_as_left_for_test(0, 1);
	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = tokio::time::timeout(BOUND, server.table_query_for_test(meta)).await;
	let still_held = index.pending_base_work().await.unwrap();
	let _ = release.send(());
	let answer = answer
		.expect("the statement ends while the base is held")
		.unwrap();
	eprintln!(
		"ADR0181 base being installed: answer {:?}, {} second proofs, base work pending at the \
		 answer {still_held}",
		answer.status,
		slab.second_proofs_for_test()
	);
	assert!(still_held, "premise: the base was still being replaced");
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	assert_eq!(slab.second_proofs_for_test(), 1);
	until_base_reclaimed(&index).await;
}

/// Validation 6, the listing the second proof makes of its own accord. Two rows are stored
/// in one slab; a proof reads the first, then the second. "Row 1" below is the first.
///
/// First: the execution's read of row 1's place answers "left" three times, and the first
/// second proof's read of row 1 does too. That proof lists row 1 once more by itself: two
/// listings. The next second proof is the third. When the place leaves the third time
/// nothing is listed: retryable, after two second proofs, not three.
///
/// Then: a second proof that is row 1's third listing may not list it again. Its read of
/// row 1 answering "left" is the refusal at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_second_proofs_own_listing_counts_toward_the_limit() {
	let (cluster, leader, descriptor) = ready_with(Cluster::start()).await;
	write_at(&cluster, leader, &descriptor, &[(1, "a"), (2, "b")], None).await;
	let expected: Expected = [(1, "a".to_owned()), (2, "b".to_owned())].into();
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();
	let query = |what: &'static str| {
		let (server, slab) = (server.clone(), slab.clone());
		let meta = query_meta(&cluster, leader, &descriptor);
		async move {
			let before = slab.second_proofs_for_test();
			let answer = tokio::time::timeout(BOUND, server.table_query_for_test(meta))
				.await
				.expect("the statement ends")
				.unwrap();
			let second_proofs = slab.second_proofs_for_test() - before;
			eprintln!(
				"ADR0181 own listing, {what}: answer {:?}, {} batches, {second_proofs} second \
				 proofs",
				answer.status,
				answer.batches.len()
			);
			(answer, second_proofs)
		}
	};

	// The proof's reads are 1 and 2; the first second proof's read of row 1 is the third.
	slab.answer_execution_reads_as_left_for_test(0, 2);
	slab.answer_proof_reads_as_left_for_test(&[3]);
	let (answer, second_proofs) = query("two moves, one inside a second proof").await;
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	assert_eq!(
		second_proofs, 2,
		"three listings of row 1 in two second proofs"
	);

	slab.answer_execution_reads_as_left_for_test(0, 3);
	slab.answer_proof_reads_as_left_for_test(&[3]);
	let (answer, second_proofs) = query("three moves, one inside a second proof").await;
	assert_eq!(
		answer.status,
		Some(ReadStatus::BACKPRESSURED),
		"row 1 was listed three times again: {answer:?}"
	);
	assert!(answer.batches.is_empty(), "{answer:?}");
	assert_eq!(second_proofs, 2, "the third time nothing is listed");

	// The first second proof reads row 1 (3, left), row 2 (4) and row 1 again (5); the
	// second one's read of row 1 is the sixth.
	slab.answer_execution_reads_as_left_for_test(0, 2);
	slab.answer_proof_reads_as_left_for_test(&[3, 6]);
	let (answer, second_proofs) = query("a move inside the third listing").await;
	assert_eq!(
		answer.status,
		Some(ReadStatus::BACKPRESSURED),
		"a fourth listing is not made: {answer:?}"
	);
	assert!(answer.batches.is_empty(), "{answer:?}");
	assert_eq!(second_proofs, 1, "the second one did not end");

	slab.answer_proof_reads_as_left_for_test(&[]);
	let (answer, second_proofs) = query("no move").await;
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	assert_eq!(second_proofs, 0);
}

/// Validation 9 through a statement. Two rows are in a tiered slab, and a query with a
/// predicate reads them by the projected read first. Each projected read answers that its
/// place has left. For a proved scan that is "not served here": the rows go to the
/// whole-frame read, which finds them, and the statement answers the row the predicate
/// keeps. The projected read proves nothing again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_projected_read_whose_place_left_goes_to_the_whole_frame() {
	use crate::schema::pbc::{OP_EQ, OP_PUSH_COL, OP_PUSH_INT};
	const ARMED: usize = 1_000;
	let (cluster, leader, descriptor) = tiering_cluster_with("projected", true).await;
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();
	write_at(&cluster, leader, &descriptor, &[(1, "a"), (2, "b")], None).await;
	let sealed = slab.force_seal_active_for_test().await;
	until_tiered(&cluster, leader, &[sealed]).await;
	// `id = 1`.
	let mut program = vec![OP_PUSH_COL];
	program.extend_from_slice(&0u32.to_le_bytes());
	program.push(OP_PUSH_INT);
	program.extend_from_slice(&1i64.to_le_bytes());
	program.push(OP_EQ);
	let expected: Expected = [(1, "a".to_owned())].into();

	// The statement as it answers when no place leaves.
	slab.answer_projected_reads_as_left_for_test(0);
	let before = slab.query_frame_reads_for_test().1;
	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = server
		.table_query_program_for_test(meta, &program, None)
		.await
		.unwrap();
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	let whole_frames = slab.query_frame_reads_for_test().1 - before;

	slab.answer_projected_reads_as_left_for_test(ARMED);
	let before = slab.query_frame_reads_for_test().1;
	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = tokio::time::timeout(
		BOUND,
		server.table_query_program_for_test(meta, &program, None),
	)
	.await
	.expect("the statement ends")
	.unwrap();
	let left = ARMED - slab.projected_reads_to_answer_as_left_for_test();
	slab.answer_projected_reads_as_left_for_test(0);
	let whole_frames_after = slab.query_frame_reads_for_test().1 - before;
	eprintln!(
		"ADR0181 projected: {left} projected reads answered that their place left; answer {:?}; \
		 whole-frame reads {whole_frames} without, {whole_frames_after} with; {} second proofs",
		answer.status,
		slab.second_proofs_for_test()
	);
	assert!(left > 0, "premise: a projected read was made");
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
	assert!(
		whole_frames_after > 0,
		"every projected read was refused: the answer is the whole-frame read's"
	);
	assert_eq!(slab.second_proofs_for_test(), 0, "their place had not left");
}

/// As built, 3. A second proof's reads run under the execution's clocks. The member's stall
/// bound is the default (250 ms). The execution's read of the first row's place answers
/// "left", and the second proof's first read then waits far longer than the bound. The
/// statement ends as stalled when the bound passes, not when the read comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_second_proofs_read_is_bounded_by_the_executions_clocks() {
	const WAIT: std::time::Duration = std::time::Duration::from_secs(8);
	let (cluster, leader, descriptor) = ready_with(Cluster::start()).await;
	write_at(&cluster, leader, &descriptor, &[(1, "a"), (2, "b")], None).await;
	let expected: Expected = [(1, "a".to_owned()), (2, "b".to_owned())].into();
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();

	// The proof's reads are 1 and 2; the second proof's first read is the third.
	slab.answer_execution_reads_as_left_for_test(0, 1);
	slab.answer_proof_reads_as_left_for_test(&[]);
	slab.delay_proof_read_for_test(3, WAIT);
	let began = std::time::Instant::now();
	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = tokio::time::timeout(BOUND, server.table_query_for_test(meta))
		.await
		.expect("the statement ends")
		.unwrap();
	let took = began.elapsed();
	eprintln!(
		"ADR0181 clocks: a second proof's read waits {WAIT:?}; answer {:?} after {took:?}",
		answer.status
	);
	assert_eq!(answer.status, Some(ReadStatus::QUERY_STALLED), "{answer:?}");
	assert!(answer.batches.is_empty(), "{answer:?}");
	assert!(took < WAIT / 2, "ended by the clock, after {took:?}");

	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = server.table_query_for_test(meta).await.unwrap();
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
}

/// As built, 3. A statement cancelled while a second proof reads ends as cancelled at that
/// read, not after the reads the proof still had to make. The execution's read of the first
/// row's place answers "left"; the second proof's first read pins its slab and is held
/// before its backing is chosen, and it is never let go. The statement is cancelled: the
/// proof's future is dropped where it waits, and the pin and the execution's frame end with
/// it. No row was answered. The node's stall bound is raised, so that it does not end the
/// held read first.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_statement_cancelled_in_a_second_proofs_read_ends_there_as_cancelled() {
	use crate::network::data_server::child_writes::PauseStage;
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, cfg| {
		cfg.query_stall_bound =
			crate::network::data_server::QueryStallBound::from_millis(60_000).unwrap();
		None
	}))
	.await;
	write_at(&cluster, leader, &descriptor, &[(1, "a"), (2, "b")], None).await;
	let expected: Expected = [(1, "a".to_owned()), (2, "b".to_owned())].into();
	let server = cluster.node(leader).data_server.clone();
	let slab = cluster.node(leader).slab.clone();
	let sealed = slab.force_seal_active_for_test().await;
	let pins = slab.slab_pin_table();
	assert_eq!(
		(pins.pin_count(sealed), slab.executions_alive_for_test()),
		(0, 0),
		"premise: nothing held before the statement"
	);

	let (held, release) = server.pause_coordinator_for_test(PauseStage::ReaderAfterProof);
	let meta = query_meta(&cluster, leader, &descriptor);
	let request = meta.request_id;
	let reading = {
		let server = server.clone();
		tokio::spawn(async move { server.table_query_for_test(meta).await.unwrap() })
	};
	tokio::time::timeout(BOUND, held.notified())
		.await
		.expect("the statement is held after its proof");
	// The execution's first read answers "left" before it reads; the store's next read is
	// then the second proof's first.
	slab.answer_execution_reads_as_left_for_test(0, 1);
	let read = slab.pause_read_before_backing_selection_once();
	release.notify_one();
	tokio::time::timeout(BOUND, read.reached.notified())
		.await
		.expect("the second proof's first read holds");
	assert_eq!(
		(pins.pin_count(sealed), slab.executions_alive_for_test()),
		(1, 1),
		"premise: the held read has its pin, and the execution its frame"
	);

	let began = std::time::Instant::now();
	server.cancel_table_query_for_test(TenantId::ZERO, request);
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the cancelled statement ends with the read still held")
		.unwrap();
	eprintln!(
		"ADR0181 cancel in a second proof: answer {:?} after {:?}, the read never let go",
		answer.status,
		began.elapsed()
	);
	assert_eq!(
		answer.status,
		Some(ReadStatus::QUERY_CANCELLED),
		"{answer:?}"
	);
	assert!(answer.batches.is_empty(), "no partial answer: {answer:?}");
	assert_eq!(
		(pins.pin_count(sealed), slab.executions_alive_for_test()),
		(0, 0),
		"the pin and the execution's frame are released with the statement"
	);

	let meta = query_meta(&cluster, leader, &descriptor);
	let answer = server.table_query_for_test(meta).await.unwrap();
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected);
}
