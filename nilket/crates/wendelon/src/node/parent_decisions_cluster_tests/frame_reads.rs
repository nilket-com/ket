//! Wendelon ADR 0174: a ParentDecisions table query's proof reads and decodes a stored frame
//! once for the rows it proves from it, not once for each of those rows.
//!
//! The controlled case: three nodes, every slab local, and the table Toron makes of a table
//! with no PRIMARY KEY (AppendOnly, the default table spread, MultiRow), so a stored frame
//! holds many rows. `WRITES` writes of `ROWS_PER_WRITE` rows each, then one query at one node,
//! which answers from its own store.
//!
//! What is counted, by that node's store, is every frame read made for the query: the proof's
//! and the execution's, apart. Each such read is of a whole frame, and its reader decodes the
//! whole frame, so the counts are decodes too. Counts, never time.
//!
//! The bound: the proof reads each frame once. Nothing in the first case calls for another
//! read: no repair, no remote object, no slab that leaves during the query.
//!
//! Wendelon ADR 0180: the execution answers each scan range's rows in frame order through one
//! held frame, so it reads each frame once for each range that has rows in it.

use super::append_only::{append_only_descriptor, multiset};
use super::*;
use crate::storage::RecordLocation;

const WRITES: usize = 12;
const ROWS_PER_WRITE: usize = 96;

/// One counted table: its writes, the rows of each, and the bytes of each row's value.
#[derive(Clone, Copy)]
struct Table {
	writes: usize,
	rows_per_write: usize,
	value_bytes: usize,
}

/// The RED's table.
const COUNTED: Table = Table {
	writes: WRITES,
	rows_per_write: ROWS_PER_WRITE,
	value_bytes: 0,
};

/// What one query at one node read.
struct Counted {
	stored: Stored,
	proof_reads: u64,
	execution_reads: u64,
	/// The state lock takings and the pins the query's read resolutions made (Wendelon ADR
	/// 0182).
	selections: u64,
	pins: u64,
	/// The rows that spent the task's budget in place of the lock.
	budget_spent: u64,
	proof: crate::network::data_server::reader::ProofObserved,
}

/// What a node stores of the table.
struct Stored {
	rows: u64,
	/// The distinct stored frames that hold the table's rows.
	frames: u64,
	/// For each scan range of the table, the distinct frames that hold its rows.
	frames_by_range: Vec<u64>,
}

impl Stored {
	/// The most frame reads the execution of one whole-table query needs: one of each frame
	/// for each scan range that has rows in it.
	fn execution_bound(&self) -> u64 {
		self.frames_by_range.iter().sum()
	}
}

/// The table's rows at `node`, by the frame `(slab, offset)` that holds each and by the scan
/// range its locality lies in.
async fn stored_at(cluster: &Cluster, node: u32, descriptor: &TableSchemaDescriptor) -> Stored {
	let crate::schema::LocalityPolicy::TableSpreadProjection(spread) = descriptor.locality_policy
	else {
		panic!("the counted table is a spread table");
	};
	let ranges = crate::schema::table::table_spread_prefix_ranges(
		TenantId::ZERO,
		descriptor.table_object_id,
		spread,
	)
	.unwrap();
	let slab = &cluster.node(node).slab;
	let index = slab.persistent_index().unwrap();
	let mut frames = Vec::new();
	let mut by_range = vec![Vec::new(); ranges.len()];
	let mut rows = 0;
	for intent in complete_intents(&index).await {
		for version in intent
			.manifest
			.iter()
			.filter(|version| version.table == descriptor.table_object_id)
		{
			let key = crate::schema::Identity::new(version.key_identity);
			let locations = slab
				.version_locations(TenantId::ZERO, key, version.hlc)
				.unwrap();
			assert_eq!(locations.len(), 1, "one stored copy of each row at {node}");
			let frame = (locations[0].slab_id, locations[0].offset);
			let locality =
				crate::consensus::decisions::delete_row_locality(TenantId::ZERO, descriptor, key)
					.expect("a row of the counted table has a locality");
			let range = ranges
				.iter()
				.position(|(start, end)| *start <= locality && locality <= *end)
				.expect("every row lies in one of the table's scan ranges");
			for held in [&mut frames, &mut by_range[range]] {
				if !held.contains(&frame) {
					held.push(frame);
				}
			}
			rows += 1;
		}
	}
	Stored {
		rows,
		frames: frames.len() as u64,
		frames_by_range: by_range.iter().map(|held| held.len() as u64).collect(),
	}
}

/// Writes the table, checks that the case is the one described, and counts one query at
/// the leader.
async fn one_counted_query(table: Table) -> Counted {
	let (cluster, leader, _) = ready_with(Cluster::start()).await;
	let descriptor = append_only_descriptor();
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&descriptor),
		))
		.await
		.unwrap();
	until_settled(&cluster, &descriptor).await;
	let mut expected = Vec::new();
	for write in 0..table.writes {
		let values: Vec<(i64, String)> = (0..table.rows_per_write)
			.map(|row| {
				let id = (write * table.rows_per_write + row) as i64;
				(id, format!("row-{id}-{}", "v".repeat(table.value_bytes)))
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
			"a write of the counted table",
		);
		until_copies_sent(&cluster).await;
		expected.extend(values);
	}
	expected.sort();

	let stored = stored_at(&cluster, leader, &descriptor).await;
	// The case, checked: every row is stored at the leader, and frames hold many rows.
	assert_eq!(
		stored.rows as usize,
		table.writes * table.rows_per_write,
		"rows at the leader"
	);
	assert!(
		stored.rows >= 4 * stored.frames,
		"not the counted case: {} rows in {} frames, too few rows in a frame to show a difference",
		stored.rows,
		stored.frames
	);

	let slab = &cluster.node(leader).slab;
	let before = slab.query_frame_reads_for_test();
	let taken_before = slab.read_selections_and_pins_for_test();
	let spent_before = slab.read_budget_spent_for_test();
	let answer = read_at(&cluster, leader, &descriptor).await;
	let after = slab.query_frame_reads_for_test();
	let taken_after = slab.read_selections_and_pins_for_test();
	let spent_after = slab.read_budget_spent_for_test();
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"the counted query: {answer:?}"
	);
	assert_eq!(multiset(&answer), expected, "the counted query's rows");
	let counted = Counted {
		stored,
		proof_reads: after.0 - before.0,
		execution_reads: after.1 - before.1,
		selections: taken_after.0 - taken_before.0,
		pins: taken_after.1 - taken_before.1,
		budget_spent: spent_after - spent_before,
		proof: slab.last_proof_for_test(),
	};
	eprintln!(
		"ADR0182 one query: {} rows in {} frames took the state lock {} times and {} pins for its reads, and {} rows spent the budget in its place",
		counted.stored.rows,
		counted.stored.frames,
		counted.selections,
		counted.pins,
		counted.budget_spent
	);
	eprintln!(
		"DC359 one query: {} rows in {} frames, {:?} by range; proof {} frame reads, execution {} frame reads; {:?}",
		counted.stored.rows,
		counted.stored.frames,
		counted.stored.frames_by_range,
		counted.proof_reads,
		counted.execution_reads,
		counted.proof
	);
	counted
}

/// Validation 1. The proof reads each frame once, however many of its rows it proves, and
/// gives the runtime its turn after each frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_proof_reads_each_frame_once() {
	let counted = one_counted_query(COUNTED).await;
	assert!(
		counted.proof_reads <= counted.stored.frames,
		"the proof made {} frame reads for {} rows in {} frames",
		counted.proof_reads,
		counted.stored.rows,
		counted.stored.frames
	);
	assert_eq!(
		counted.proof.frames, counted.proof_reads,
		"the last proof is the counted one"
	);
	assert_eq!(
		counted.proof.turns,
		counted.stored.frames - 1,
		"one turn between two frames: {:?}",
		counted.proof
	);
	assert_eq!(counted.proof.listed_again, 0, "nothing moved");
}

/// Wendelon ADR 0180, validation 1. The execution reads each frame once for each scan range
/// that has rows in it, in whatever order the rows of a range are answered. The case shows
/// the difference only if a range's rows lie in more frames than the executor's decoded set
/// held before.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_execution_reads_each_frame_once() {
	let counted = one_counted_query(COUNTED).await;
	assert!(
		counted
			.stored
			.frames_by_range
			.iter()
			.any(|frames| *frames > 8),
		"not the counted case: no range has rows in more than 8 frames ({:?})",
		counted.stored.frames_by_range
	);
	assert!(
		counted.execution_reads <= counted.stored.execution_bound(),
		"the execution made {} frame reads for {} rows; one read of each frame of each range is {} ({:?} by range)",
		counted.execution_reads,
		counted.stored.rows,
		counted.stored.execution_bound(),
		counted.stored.frames_by_range
	);
	// The count is of real reads: the execution has a frame set of its own, so it reads each
	// frame at least once.
	assert!(
		counted.execution_reads >= counted.stored.frames,
		"the execution's {} frame reads were counted for {} frames",
		counted.execution_reads,
		counted.stored.frames
	);
}

/// Wendelon ADR 0182, validation 1 and 2 at the query. The proof and the execution each read
/// the rows of a frame through one holder, and a row of a held frame takes neither the
/// manager's state lock nor a pin: the query takes each once for each frame it reads, not
/// once for each row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_query_takes_the_state_lock_and_a_pin_for_each_frame_it_reads() {
	let counted = one_counted_query(COUNTED).await;
	let frame_reads = counted.proof_reads + counted.execution_reads;
	assert!(
		2 * counted.stored.rows >= 8 * frame_reads,
		"not the counted case: {} rows, {frame_reads} frame reads",
		counted.stored.rows
	);
	assert_eq!(
		(counted.selections, counted.pins),
		(frame_reads, frame_reads),
		"the proof read {} frames and the execution {}; {} rows",
		counted.proof_reads,
		counted.execution_reads,
		counted.stored.rows
	);
	// Validation 8, through the proof's loop and the execution's: each reads every row
	// once, and a row that did not take the lock spent the task's budget in its place.
	// (The first row of a frame may do both: it spends the budget while another frame of its
	// slab is held, and is then resolved.)
	assert!(
		(2 * counted.stored.rows - counted.selections..=2 * counted.stored.rows)
			.contains(&counted.budget_spent),
		"{} lock takings and {} budget spends for {} rows, read by the proof and by the execution",
		counted.selections,
		counted.budget_spent,
		counted.stored.rows
	);
}

/// Validation 7. A table whose copies fill more than one piece of the work list: each piece
/// is freed when it has been read, so the pieces held fall by one from read to read, while
/// the proved rows grow. The bound of validation 1 holds here too.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_piece_of_the_work_list_is_freed_when_it_has_been_read() {
	let counted = one_counted_query(Table {
		writes: 50,
		rows_per_write: 192,
		value_bytes: 200,
	})
	.await;
	let pieces = counted.proof.pieces_held.len();
	assert!(
		pieces >= 2,
		"not the counted case: {} rows made {pieces} piece(s) of the work list",
		counted.stored.rows
	);
	assert_eq!(
		counted.proof.pieces_held,
		(1..=pieces).rev().collect::<Vec<_>>(),
		"every piece read before is freed"
	);
	assert!(
		counted.proof_reads <= counted.stored.frames,
		"the proof made {} frame reads for {} rows in {} frames",
		counted.proof_reads,
		counted.stored.rows,
		counted.stored.frames
	);
	// Every winner is listed twice before the first read, and a listing waits for nothing:
	// the runtime gets its turn after every `max_locations` (4,096) of them.
	assert_eq!(
		counted.proof.listing_turns,
		2 * counted.stored.rows / 4_096,
		"turns while {} winners were listed twice: {:?}",
		counted.stored.rows,
		counted.proof
	);
}

/// A remote object that is gone costs the same few requests however many of the query's rows
/// it held. The first copy read finds it gone; the slab's other copies are listed again unread.
/// The second pass asks once more and its failure is the statement's refusal, as before.
/// Before, the base asked for the object once (2 requests) and refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_missing_object_costs_the_same_few_requests_however_many_rows_it_held() {
	use crate::storage::l2::ObjectStore as _;
	use crate::storage::l2::request_log::{Request, log_requests_under};
	const WRITES: usize = 25;
	const PER_WRITE: usize = 192;
	const ROWS: usize = WRITES * PER_WRITE;
	let root = crate::test_support::TestDir::new("frame-reads-missing-object");
	let path = root.to_path_buf();
	let log = log_requests_under(&path);
	let (cluster, leader, _) = ready_with(Cluster::start_with(move |_, cfg| {
		cfg.l2 = Some(crate::storage::ObjectStoreConfig::LocalFs { root: path.clone() });
		cfg.tiering.scan_interval = std::time::Duration::from_millis(200);
		cfg.tiering.op_driver_interval = std::time::Duration::from_millis(200);
		cfg.rehydration.promote_after_l2_reads = 0;
		None
	}))
	.await;
	let descriptor = append_only_descriptor();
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
		let values: Vec<(i64, String)> = (0..PER_WRITE)
			.map(|row| ((write * PER_WRITE + row) as i64, format!("row-{row}")))
			.collect();
		let rows: Vec<(i64, &str)> = values.iter().map(|(id, v)| (*id, v.as_str())).collect();
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, rows.len(), uuid_v7()),
				named_rows(&descriptor, &rows),
			)
			.await,
			"a write of the table",
		);
		until_copies_sent(&cluster).await;
	}
	let mut sealed = std::collections::BTreeMap::new();
	for node in NODES {
		sealed.insert(
			node,
			cluster.node(node).slab.force_seal_active_for_test().await,
		);
	}
	for node in NODES {
		offload::until_offloaded(&cluster, node, sealed[&node], "the table's object").await;
	}
	let slab = cluster.node(leader).slab.clone();
	let uri = slab
		.tier_pointer(sealed[&leader])
		.await
		.expect("the leader's pointer")
		.l2_uri;
	for node in NODES {
		offload::until_ready(&cluster, node, "before the counted query").await;
	}
	let store = crate::storage::l2::LocalFsObjectStore::new(root.to_path_buf()).unwrap();
	store.delete(&uri).await.expect("the object is removed");
	log.take();
	let answer = read_at(&cluster, leader, &descriptor).await;
	let requests = log
		.take()
		.iter()
		.filter(|request| match request {
			Request::Head(named) | Request::Range(named, _, _) | Request::Whole(named) => {
				*named == uri
			}
		})
		.count();
	let proof = slab.last_proof_for_test();
	eprintln!(
		"ADR0174 missing object: {ROWS} rows, {requests} requests for it, answer {:?}; {proof:?}",
		answer.status
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::BACKPRESSURED),
		"{answer:?}"
	);
	assert_eq!(
		requests, 4,
		"one read in each of the two passes, two requests a read: {proof:?}"
	);
	assert_eq!(
		(proof.listed_again, proof.unread),
		(ROWS, ROWS as u64 - 1),
		"every row of the object is listed again, and all but the first unread: {proof:?}"
	);
	// The second pass lists its winners in a loop of its own, with its own turns: three
	// listings of every winner in all.
	assert_eq!(
		proof.listing_turns,
		3 * ROWS as u64 / 4_096,
		"turns while {ROWS} winners were listed three times: {proof:?}"
	);
}

/// A query at `node` that has listed its winners' locations and holds before it reads the
/// first of them, and the handle that lets it go on.
async fn listed_and_held(
	cluster: &Cluster,
	node: u32,
	descriptor: &TableSchemaDescriptor,
	deadline_ms: Option<u64>,
) -> (
	crate::schema::TableQueryRequestId,
	tokio::task::JoinHandle<crate::network::data_server::reader::TestQueryAnswer>,
	Arc<tokio::sync::Notify>,
) {
	use crate::network::data_server::child_writes::PauseStage;
	let server = cluster.node(node).data_server.clone();
	let (listed, release) = server.pause_coordinator_for_test(PauseStage::ReaderAfterListing);
	let mut meta = query_meta(cluster, node, descriptor);
	if let Some(deadline_ms) = deadline_ms {
		meta.deadline_remaining_millis = deadline_ms;
	}
	let request = meta.request_id;
	let reading = tokio::spawn(async move { server.table_query_for_test(meta).await.unwrap() });
	tokio::time::timeout(BOUND, listed.notified())
		.await
		.expect("the query lists its winners and holds");
	(request, reading, release)
}

/// What the leader's certified LSM step leaves of a query that listed before it.
struct Compacted {
	cluster: Cluster,
	leader: u32,
	descriptor: TableSchemaDescriptor,
	expected: Expected,
	answer: crate::network::data_server::reader::TestQueryAnswer,
	proof: crate::network::data_server::reader::ProofObserved,
}

/// ADR 0706's fixture: row 1 overwritten twice and row 2 written and deleted, each write in
/// its own sealed run on the leader, and generation 1 certified. A query at the leader lists
/// its winners (row 1's last version; row 2's tombstone) and holds. Then the leader's
/// certified LSM step compacts the runs, which moves row 1's winner to an output slab, and
/// the leader's GC collects the input slab the query listed. With `reclaimed`, the winner's
/// new location is then dropped from the index too, as if it had been reclaimed with
/// authority. Then the query goes on.
async fn compacted_after_the_listing(reclaimed: bool) -> Compacted {
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, descriptor) = ready().await;
	let (elections, _) = setup_leadership::pin(
		&cluster,
		Some(leader),
		std::time::Duration::ZERO,
		tokio::time::Instant::now() + BOUND,
	)
	.await
	.unwrap();
	let server = cluster.node(leader).data_server.clone();
	let peer = server.decision_peer_for_test();
	let (pause, pause_local) = (peer.pause_cleanup.clone(), peer.pause_local_cleanup.clone());
	pause.store(true, Release);
	pause_local.store(true, Release);
	let slab = cluster.node(leader).slab.clone();
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let mut first_run = None;
	for value in ["a", "b", "c"] {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, 1, uuid_v7()),
				named_rows(&descriptor, &[(1, value)]),
			)
			.await,
			"an overwrite",
		);
		until_copies_sent(&cluster).await;
		slab.force_seal_active_for_test().await;
		first_run.get_or_insert_with(tokio::time::Instant::now);
	}
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(2, "a")]),
		)
		.await,
		"a row to delete",
	);
	until_copies_sent(&cluster).await;
	slab.force_seal_active_for_test().await;
	let row_of = |id: i64| {
		server
			.row_identity_and_locality_for_test(
				TenantId::ZERO,
				&descriptor,
				&named_rows(&descriptor, &[(id, "x")]),
			)
			.0
	};
	let deleted = delete_through(&cluster, leader, delete_meta(&descriptor), vec![row_of(2)]).await;
	assert_eq!(counts(&deleted), [1, 0, 0], "{deleted:?}");
	until_copies_sent(&cluster).await;
	slab.force_seal_active_for_test().await;
	let expected = Expected::from([(1, "c".to_string())]);
	expect_everywhere(&cluster, &descriptor, &expected, "before any generation").await;
	let one = row_of(1);
	let ones = owned_versions(&cluster, leader, one).await;
	assert_eq!(ones.len(), 3, "every version owned");
	let winner = ones[2];
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	// The default picker also wants its oldest L0 run five seconds old.
	tokio::time::sleep_until(first_run.unwrap() + std::time::Duration::from_secs(6)).await;
	let listed = slab.version_locations(TenantId::ZERO, one, winner).unwrap();
	assert_eq!(listed.len(), 1, "premise: the winner is stored once");
	let listed = listed[0];

	let (_, reading, release) = listed_and_held(&cluster, leader, &descriptor, None).await;
	// The step runs, publishes, and the GC collects the slab the query listed.
	pause.store(false, Release);
	let bound = tokio::time::Instant::now() + BOUND;
	let moved = loop {
		let now = slab.version_locations(TenantId::ZERO, one, winner).unwrap();
		if let [now] = now.as_slice()
			&& now.slab_id != listed.slab_id
			&& !slab.slab_file_exists_for_test(listed.slab_id)
		{
			break *now;
		}
		assert!(
			tokio::time::Instant::now() < bound,
			"the winner never left its listed slab, or that slab was never collected: listed \
			 {listed:?}, now {now:?}"
		);
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	};
	let gone = slab
		.read_reusing(listed, None)
		.await
		.expect_err("premise: the listed location no longer reads");
	eprintln!(
		"ADR0174 compaction: listed {:?}@{}, now {:?}@{}; a read of the listed location: {gone}",
		listed.slab_id, listed.offset, moved.slab_id, moved.offset
	);
	if reclaimed {
		slab.forget_version_for_test(TenantId::ZERO, one, winner);
	}
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	let proof = slab.last_proof_for_test();
	eprintln!(
		"ADR0174 compaction: reclaimed={reclaimed}; answer {:?}; proof {proof:?}",
		answer.status
	);
	drop((slab, server, elections));
	Compacted {
		cluster,
		leader,
		descriptor,
		expected,
		answer,
		proof,
	}
}

/// Validation 2a. The winner's listed slab is compacted away and collected between the
/// listing and the read. The read of the listed location fails; the version is listed once
/// more and read where it is now. The query answers the same rows, the proof reads one
/// frame (the listed one gave none), and the table has no integrity failure afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_winner_compacted_and_collected_after_the_listing_is_listed_once_more() {
	let compacted = compacted_after_the_listing(false).await;
	assert_eq!(
		compacted.answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{:?}",
		compacted.answer
	);
	assert_eq!(answered(&compacted.answer), compacted.expected);
	assert_eq!(
		compacted.proof.listed_again, 1,
		"the one moved winner: {:?}",
		compacted.proof
	);
	assert_eq!(
		compacted.proof.frames, 1,
		"the winner's frame, where it is now: {:?}",
		compacted.proof
	);
	let slab = &compacted.cluster.node(compacted.leader).slab;
	assert_eq!(
		slab.table_integrity_failure(TenantId::ZERO, compacted.descriptor.table_object_id),
		None,
		"a read of a slab that no row names records nothing"
	);
	expect_everywhere(
		&compacted.cluster,
		&compacted.descriptor,
		&compacted.expected,
		"after the moved read",
	)
	.await;
}

/// Validation 2d, a certified winner. As 2a, and the second listing is empty: the version is
/// not stored here any more. The winner is a base entry of generation 1, which names no
/// child to repair from, so this is today's absent version with today's outcome: the
/// Transient refusal. Nothing is listed a third time, and nothing loops.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_winner_whose_second_listing_is_empty_gets_todays_refusal_once() {
	let compacted = compacted_after_the_listing(true).await;
	assert_eq!(
		compacted.answer.status,
		Some(crate::schema::ReadStatus::BACKPRESSURED),
		"the Transient refusal: {:?}",
		compacted.answer
	);
	assert!(compacted.answer.batches.is_empty(), "no partial answer");
	assert_eq!(
		compacted.proof.listed_again, 1,
		"listed again once, and no more: {:?}",
		compacted.proof
	);
	assert_eq!(
		compacted.proof.frames, 0,
		"nothing was there to read: {:?}",
		compacted.proof
	);
}

/// Validation 2b. The node's own cleanup rewrites the sealed slab the query listed into a
/// new slab between the listing and the read. The listed location still reads (the redirect,
/// or the old backing kept for stale readers): the same rows, and no second listing.
///
/// Wendelon ADR 0181 (decision 4): that holds while the old slab is not disposed of, so the
/// GC's disposal is held here until the query has answered. A slab disposed of first is
/// `a_winner_disposed_of_before_the_proof_reads_it_is_listed_once_more`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_winner_rewritten_by_cleanup_after_the_listing_reads_as_it_was_listed() {
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, descriptor) = ready().await;
	let pause_local = cluster
		.node(leader)
		.data_server
		.decision_peer_for_test()
		.pause_local_cleanup
		.clone();
	pause_local.store(true, Release);
	let (obsolete, expected, _) = overwritten_and_certified(&cluster, leader, &descriptor).await;
	let slab = cluster.node(leader).slab.clone();
	// Row 1's winner: the version of its key that is not obsolete. After the generation the
	// intents are retired, so it is read from the base entries.
	let one = obsolete[0].0;
	let index = slab.persistent_index().unwrap();
	let winner = index
		.base_entries(false)
		.await
		.unwrap()
		.iter()
		.find(|entry| entry.key_identity == *one.as_bytes())
		.expect("row 1's winner is a base entry")
		.hlc;
	let listed = slab.version_locations(TenantId::ZERO, one, winner).unwrap();
	assert_eq!(listed.len(), 1, "premise: the winner is stored once");
	let listed = listed[0];

	let (_, gc_release) = slab.hold_gc_disposal_entry_for_test();
	let (_, reading, release) = listed_and_held(&cluster, leader, &descriptor, None).await;
	pause_local.store(false, Release);
	let bound = tokio::time::Instant::now() + BOUND;
	let moved = loop {
		let now = slab.version_locations(TenantId::ZERO, one, winner).unwrap();
		if let [now] = now.as_slice()
			&& now.slab_id != listed.slab_id
		{
			break *now;
		}
		assert!(
			tokio::time::Instant::now() < bound,
			"the cleanup never rewrote the winner's slab: listed {listed:?}, now {now:?}"
		);
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	};
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	assert!(
		!slab.disposed_for_test(listed.slab_id).await,
		"premise: the listed slab was not disposed of while the query went on"
	);
	gc_release.add_permits(1_000);
	let proof = slab.last_proof_for_test();
	eprintln!(
		"ADR0174 rewrite: listed {:?}@{}, now {:?}@{}; answer {:?}; proof {proof:?}",
		listed.slab_id, listed.offset, moved.slab_id, moved.offset, answer.status
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
	assert_eq!(proof.listed_again, 0, "no second listing: {proof:?}");
	assert_eq!(proof.frames, 1, "the winner's frame, once: {proof:?}");
}

/// Where a query is held while the cleanup works on the slab it listed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HeldAt {
	/// Its winners are listed and none is read.
	Listing,
	/// Its proof has ended and its execution has read nothing.
	Proof,
}

/// DC-362. A query at the leader lists row 1's winner in a sealed slab and is held at `at`.
/// The node's own cleanup then rewrites the winner into a new slab, and its GC disposes of the
/// old one with its redirects; with `disposed` false the GC is held at the disposal's entry
/// instead. Then the query goes on. Returns its answer, the rows it must give and what its
/// proof did.
async fn rewritten_while_held(
	at: HeldAt,
	disposed: bool,
) -> (
	crate::network::data_server::reader::TestQueryAnswer,
	Expected,
	crate::network::data_server::reader::ProofObserved,
) {
	use crate::network::data_server::child_writes::PauseStage;
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let pause_local = server.decision_peer_for_test().pause_local_cleanup.clone();
	pause_local.store(true, Release);
	let (obsolete, expected, _) = overwritten_and_certified(&cluster, leader, &descriptor).await;
	let slab = cluster.node(leader).slab.clone();
	let one = obsolete[0].0;
	let winner = slab
		.persistent_index()
		.unwrap()
		.base_entries(false)
		.await
		.unwrap()
		.iter()
		.find(|entry| entry.key_identity == *one.as_bytes())
		.expect("row 1's winner is a base entry")
		.hlc;
	let listed = slab.version_locations(TenantId::ZERO, one, winner).unwrap();
	assert_eq!(listed.len(), 1, "premise: the winner is stored once");
	let listed = listed[0];
	assert!(
		!slab.disposed_for_test(listed.slab_id).await,
		"premise: the listed slab is here"
	);
	let gc = (!disposed).then(|| slab.hold_gc_disposal_entry_for_test());

	let (held, release) = server.pause_coordinator_for_test(match at {
		HeldAt::Listing => PauseStage::ReaderAfterListing,
		HeldAt::Proof => PauseStage::ReaderAfterProof,
	});
	let meta = query_meta(&cluster, leader, &descriptor);
	let reading = tokio::spawn(async move { server.table_query_for_test(meta).await.unwrap() });
	tokio::time::timeout(BOUND, held.notified())
		.await
		.expect("the query is held");
	pause_local.store(false, Release);
	let bound = tokio::time::Instant::now() + BOUND;
	loop {
		let now = slab.version_locations(TenantId::ZERO, one, winner).unwrap();
		let moved = matches!(now.as_slice(), [now] if now.slab_id != listed.slab_id);
		let gone = slab.disposed_for_test(listed.slab_id).await;
		if moved && gone == disposed {
			break;
		}
		assert!(
			tokio::time::Instant::now() < bound,
			"the cleanup never got there: listed {listed:?}, now {now:?}, disposed {gone}"
		);
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	assert_eq!(
		slab.disposed_for_test(listed.slab_id).await,
		disposed,
		"premise: the listed slab stayed as it was while the query went on"
	);
	if let Some((_, release)) = gc {
		release.add_permits(1_000);
	}
	let proof = slab.last_proof_for_test();
	eprintln!(
		"DC-362 {at:?}, disposed {disposed}: answer {:?}; proof {proof:?}",
		answer.status
	);
	(answer, expected, proof)
}

/// DC-362. The listed slab is disposed of after the proof read the winner and before the
/// execution reads it. The rows are stored here and proved: the query answers them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_winner_disposed_of_between_the_proof_and_the_execution_is_answered() {
	let (answer, expected, proof) = rewritten_while_held(HeldAt::Proof, true).await;
	assert_eq!(
		proof.listed_again, 0,
		"premise: the proof was done: {proof:?}"
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
}

/// DC-362's control: the same query and the same rewrite, with the old slab not yet disposed
/// of. Its redirect stands, and the execution reads through it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_winner_rewritten_between_the_proof_and_the_execution_is_answered() {
	let (answer, expected, proof) = rewritten_while_held(HeldAt::Proof, false).await;
	assert_eq!(proof.listed_again, 0, "{proof:?}");
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
}

/// The listed slab is disposed of before the proof's first read: the winner is listed once
/// more, and the query answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_winner_disposed_of_before_the_proof_reads_it_is_listed_once_more() {
	let (answer, expected, proof) = rewritten_while_held(HeldAt::Listing, true).await;
	assert_eq!(proof.listed_again, 1, "{proof:?}");
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
}

/// Validation 2c. The active slab the query listed is sealed and offloaded to the object
/// tier between the listing and the read. The listed locations read from the object: the
/// same rows, and no second listing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_slab_offloaded_after_the_listing_reads_as_it_was_listed() {
	let (cluster, leader, descriptor, _root) = offload::offload_cluster("frame-reads").await;
	let expected = offload::write_rows(
		&cluster,
		leader,
		&descriptor,
		&[(1, "a"), (2, "b"), (3, "c")],
	)
	.await;
	let slab = cluster.node(leader).slab.clone();
	let (_, reading, release) = listed_and_held(&cluster, leader, &descriptor, None).await;
	let sealed = slab.force_seal_active_for_test().await;
	offload::until_offloaded(&cluster, leader, sealed, "after the listing").await;
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	let proof = slab.last_proof_for_test();
	eprintln!(
		"ADR0174 offload: answer {:?}; proof {proof:?}",
		answer.status
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
	assert_eq!(proof.listed_again, 0, "no second listing: {proof:?}");
	assert_eq!(
		proof.frames, 3,
		"three rows, a frame each, read once from the object: {proof:?}"
	);
}

/// Validation 2e. A retirement fence is raised between the listing and the read. The read
/// refuses as a fence does; that is not a location that left, so nothing is listed again
/// and the statement gets the Transient refusal. With the fence cleared, the query answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_fence_raised_after_the_listing_refuses_without_a_second_listing() {
	let (cluster, leader, descriptor) = ready().await;
	let expected = offload::write_rows(
		&cluster,
		leader,
		&descriptor,
		&[(1, "a"), (2, "b"), (3, "c")],
	)
	.await;
	let slab = cluster.node(leader).slab.clone();
	let sealed = slab.force_seal_active_for_test().await;
	let (_, reading, release) = listed_and_held(&cluster, leader, &descriptor, None).await;
	slab.raise_retirement_fence_for_test(sealed);
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	let proof = slab.last_proof_for_test();
	slab.clear_retirement_fence_for_test(sealed);
	eprintln!("ADR0174 fence: answer {:?}; proof {proof:?}", answer.status);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::BACKPRESSURED),
		"the Transient refusal: {answer:?}"
	);
	assert!(answer.batches.is_empty(), "no partial answer");
	assert_eq!(
		proof.listed_again, 0,
		"a fence is not listed again: {proof:?}"
	);
	assert_eq!(
		proof.frames, 0,
		"nothing was read under the fence: {proof:?}"
	);
	expect_at(
		&cluster,
		leader,
		&descriptor,
		&expected,
		"the fence cleared",
	)
	.await;
}

/// Validation 3. A node has a child's complete intent, and the child's stored version is
/// gone. While no other member serves the child, the query refuses as today, after it read
/// the frames it has once. When the child can be fetched, it is repaired once, its winner
/// is listed and read after the repair, and no frame is read twice. (Nothing of the lost
/// version was listed before the repair, so nothing of it was read before.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_repaired_childs_frame_is_read_after_the_repair_and_no_frame_twice() {
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, descriptor) = ready().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
	let lacking = *NODES.iter().find(|node| **node != primary).unwrap();
	let peer = |node: u32| cluster.node(node).data_server.decision_peer_for_test();
	let mut expected = Expected::new();
	for (row, value) in [(id, "a"), (id + 1_000, "o"), (id + 1_001, "o")] {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, 1, uuid_v7()),
				named_rows(&descriptor, &[(row, value)]),
			)
			.await,
			"a row every store has",
		);
		expected.insert(row, value.into());
	}
	until_copies_sent(&cluster).await;
	expect_at(&cluster, lacking, &descriptor, &expected, "before the loss").await;
	let slab = cluster.node(lacking).slab.clone();
	let lost = cluster
		.node(lacking)
		.data_server
		.row_identity_and_locality_for_test(
			TenantId::ZERO,
			&descriptor,
			&named_rows(&descriptor, &[(id, "x")]),
		)
		.0;
	let lost_hlc = *owned_versions(&cluster, lacking, lost)
		.await
		.last()
		.expect("the row's intent is complete at the node");
	slab.forget_version_for_test(TenantId::ZERO, lost, lost_hlc);

	// No other member serves the child: the repair fails, and the statement refuses.
	let others: Vec<u32> = NODES.into_iter().filter(|node| *node != lacking).collect();
	for node in &others {
		peer(*node).refuse_fetches.store(true, Release);
	}
	let refused = read_at(&cluster, lacking, &descriptor).await;
	let proof = slab.last_proof_for_test();
	eprintln!(
		"ADR0174 repair refused: answer {:?}; proof {proof:?}",
		refused.status
	);
	assert_eq!(
		refused.status,
		Some(crate::schema::ReadStatus::BACKPRESSURED),
		"the Transient refusal: {refused:?}"
	);
	assert!(refused.batches.is_empty(), "no partial answer");
	assert_eq!(proof.frames, 2, "the two frames it has, once: {proof:?}");
	assert_eq!(proof.listed_again, 0, "{proof:?}");
	for node in &others {
		peer(*node).refuse_fetches.store(false, Release);
	}

	let answer = read_at(&cluster, lacking, &descriptor).await;
	let proof = slab.last_proof_for_test();
	eprintln!(
		"ADR0174 repaired: answer {:?}; proof {proof:?}",
		answer.status
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
	assert_eq!(
		proof.frames, 3,
		"the two frames it had and the repaired child's, each once: {proof:?}"
	);
	assert_eq!(proof.listed_again, 0, "{proof:?}");
}

/// Validation 4. A query cancelled, and one timed out, while its proof holds a read (after
/// the read pinned its slab, before its backing is chosen): the proof's future is dropped
/// where it waits, and with it the frame set and the pin. The read is never resumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_and_a_timed_out_proof_release_its_frames_and_its_pin() {
	let (cluster, leader, descriptor) = ready().await;
	let expected = offload::write_rows(
		&cluster,
		leader,
		&descriptor,
		&[(1, "a"), (2, "b"), (3, "c")],
	)
	.await;
	let slab = cluster.node(leader).slab.clone();
	let sealed = slab.force_seal_active_for_test().await;
	let pins = slab.slab_pin_table();
	for (deadline_ms, status) in [
		(None, crate::schema::ReadStatus::QUERY_CANCELLED),
		(
			Some(3_000),
			crate::schema::ReadStatus::QUERY_DEADLINE_EXCEEDED,
		),
	] {
		assert_eq!(
			(pins.pin_count(sealed), slab.proofs_alive_for_test()),
			(0, 0),
			"premise: nothing held before the query"
		);
		let (request, reading, release) =
			listed_and_held(&cluster, leader, &descriptor, deadline_ms).await;
		// The next read of this store is the proof's first.
		let read = slab.pause_read_before_backing_selection_once();
		release.notify_one();
		tokio::time::timeout(BOUND, read.reached.notified())
			.await
			.expect("the proof's first read holds");
		assert_eq!(
			(pins.pin_count(sealed), slab.proofs_alive_for_test()),
			(1, 1),
			"premise: the held read has its pin, and the proof its state"
		);
		if deadline_ms.is_none() {
			cluster
				.node(leader)
				.data_server
				.cancel_table_query_for_test(TenantId::ZERO, request);
		}
		let answer = tokio::time::timeout(BOUND, reading)
			.await
			.expect("the query ends")
			.unwrap();
		assert_eq!(answer.status, Some(status), "{answer:?}");
		assert!(answer.batches.is_empty(), "no partial answer");
		assert_eq!(
			(pins.pin_count(sealed), slab.proofs_alive_for_test()),
			(0, 0),
			"the pin and the proof's frames are released with the query ({status:?})"
		);
	}
	expect_at(&cluster, leader, &descriptor, &expected, "afterwards").await;
}

/// Wendelon ADR 0180, validation 3. A query cancelled, and one timed out, while its execution
/// holds a read: the proof has ended, the execution's first read has pinned its slab and
/// waits before its backing is chosen. The execution looks for a cancellation between rows,
/// so the cancelled query's read is let go and the cancellation is seen with the frame
/// decoded and held; the timed-out query's read is dropped where it waits, by the caller's
/// deadline. Either way the held frame set and the pin end with the query, and no row was
/// answered. The node's stall bound is raised, so that it ends neither read first.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_cancelled_and_a_timed_out_execution_release_its_frame_and_its_pin() {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, cfg| {
		cfg.query_stall_bound =
			crate::network::data_server::QueryStallBound::from_millis(60_000).unwrap();
		None
	}))
	.await;
	let expected = offload::write_rows(
		&cluster,
		leader,
		&descriptor,
		&[(1, "a"), (2, "b"), (3, "c")],
	)
	.await;
	let slab = cluster.node(leader).slab.clone();
	let sealed = slab.force_seal_active_for_test().await;
	let pins = slab.slab_pin_table();
	let held = || {
		(
			pins.pin_count(sealed),
			slab.proofs_alive_for_test(),
			slab.executions_alive_for_test(),
		)
	};
	for (deadline_ms, status) in [
		(None, crate::schema::ReadStatus::QUERY_CANCELLED),
		(
			Some(3_000),
			crate::schema::ReadStatus::QUERY_DEADLINE_EXCEEDED,
		),
	] {
		assert_eq!(held(), (0, 0, 0), "premise: nothing held before the query");
		let (request, reading, release) =
			listed_and_held(&cluster, leader, &descriptor, deadline_ms).await;
		// The store's next reads are the proof's. Each is held and let go, with the next read
		// held in its turn, until the read that holds is the execution's first.
		let mut read = slab.pause_read_before_backing_selection_once();
		release.notify_one();
		let mut proof_reads = 0;
		loop {
			tokio::time::timeout(BOUND, read.reached.notified())
				.await
				.expect("a read of the query holds");
			if slab.proofs_alive_for_test() == 0 {
				break;
			}
			assert_eq!(held(), (1, 1, 0), "premise: the proof reads first");
			proof_reads += 1;
			assert!(proof_reads <= 3, "the proof reads three rows at the most");
			let next = slab.pause_read_before_backing_selection_once();
			read.resume.notify_one();
			read = next;
		}
		assert!(
			proof_reads > 0,
			"premise: the proof read before the execution"
		);
		assert_eq!(
			held(),
			(1, 0, 1),
			"premise: the proof has ended, and the execution's read has its pin"
		);
		if deadline_ms.is_none() {
			cluster
				.node(leader)
				.data_server
				.cancel_table_query_for_test(TenantId::ZERO, request);
			read.resume.notify_one();
		}
		let answer = tokio::time::timeout(BOUND, reading)
			.await
			.expect("the query ends")
			.unwrap();
		assert_eq!(answer.status, Some(status), "{answer:?}");
		assert!(answer.batches.is_empty(), "no partial answer");
		assert_eq!(
			held(),
			(0, 0, 0),
			"the pin and the execution's frame are released with the query ({status:?})"
		);
	}
	expect_at(&cluster, leader, &descriptor, &expected, "afterwards").await;
}

/// Three rows in one sealed slab at `node`, in the order of their locations there, and each
/// row's identity, version and location.
struct Shelved {
	cluster: Cluster,
	node: u32,
	descriptor: TableSchemaDescriptor,
	expected: Expected,
	rows: Vec<(crate::schema::Identity, HybridTimestamp, RecordLocation)>,
	sealed: SlabId,
}

async fn three_rows_in_one_sealed_slab() -> Shelved {
	let (cluster, leader, descriptor) = ready().await;
	let mut expected = Expected::new();
	for (id, value) in [(1, "a"), (2, "b"), (3, "c")] {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, 1, uuid_v7()),
				named_rows(&descriptor, &[(id, value)]),
			)
			.await,
			"a row",
		);
		expected.insert(id, value.into());
	}
	until_copies_sent(&cluster).await;
	let slab = cluster.node(leader).slab.clone();
	let sealed = slab.force_seal_active_for_test().await;
	let server = cluster.node(leader).data_server.clone();
	let mut rows = Vec::new();
	for id in 1..=3 {
		let key = server
			.row_identity_and_locality_for_test(
				TenantId::ZERO,
				&descriptor,
				&named_rows(&descriptor, &[(id, "x")]),
			)
			.0;
		let hlc = *owned_versions(&cluster, leader, key)
			.await
			.last()
			.expect("the row's intent is complete at the node");
		let locations = slab.version_locations(TenantId::ZERO, key, hlc).unwrap();
		assert_eq!(locations.len(), 1, "premise: stored once");
		assert_eq!(locations[0].slab_id, sealed, "premise: in the sealed slab");
		rows.push((key, hlc, locations[0]));
	}
	rows.sort_by_key(|(_, _, location)| (location.offset, location.record_row_index.get()));
	expect_at(
		&cluster,
		leader,
		&descriptor,
		&expected,
		"before any change",
	)
	.await;
	drop((slab, server));
	Shelved {
		cluster,
		node: leader,
		descriptor,
		expected,
		rows,
		sealed,
	}
}

/// A version with two listed copies is proved at its last copy, by every copy. Two copies
/// that are the same stored row: proved, and their frame is read once. A second copy that is
/// another row's bytes, whether the proof meets it before or after the version's own copy:
/// not proved, as today, so the child is repaired once and, the copy still being listed,
/// the statement gets the Transient refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_version_of_two_copies_is_proved_by_both_at_the_last() {
	let shelved = three_rows_in_one_sealed_slab().await;
	let slab = shelved.cluster.node(shelved.node).slab.clone();
	let (middle, middle_hlc, own) = shelved.rows[1];
	let relist = |second: RecordLocation| {
		slab.forget_version_for_test(TenantId::ZERO, middle, middle_hlc);
		slab.list_location_for_test(TenantId::ZERO, middle, own, false);
		slab.list_location_for_test(TenantId::ZERO, middle, second, false);
		assert_eq!(
			slab.version_locations(TenantId::ZERO, middle, middle_hlc)
				.unwrap()
				.len(),
			2,
			"premise: two listed copies"
		);
	};

	// The same stored row, listed twice.
	relist(own);
	let answer = read_at(&shelved.cluster, shelved.node, &shelved.descriptor).await;
	let proof = slab.last_proof_for_test();
	eprintln!("ADR0174 two copies, equal: {:?}; {proof:?}", answer.status);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), shelved.expected);
	assert_eq!(proof.frames, 3, "three frames, each once: {proof:?}");

	// Another row's bytes under this version's name: before its own copy, then after it.
	for (what, other) in [("before", shelved.rows[0].2), ("after", shelved.rows[2].2)] {
		let mut second = other;
		second.hlc = middle_hlc;
		relist(second);
		let answer = read_at(&shelved.cluster, shelved.node, &shelved.descriptor).await;
		let proof = slab.last_proof_for_test();
		eprintln!(
			"ADR0174 two copies, the other {what}: {:?}; {proof:?}",
			answer.status
		);
		assert_eq!(
			answer.status,
			Some(crate::schema::ReadStatus::BACKPRESSURED),
			"a copy that is not the version's, met {what} its own: {answer:?}"
		);
		assert!(answer.batches.is_empty(), "no partial answer");
		assert_eq!(proof.listed_again, 0, "{proof:?}");
	}
}

/// A listed location that does not read, and still does not after the second listing: the
/// sealed slab's store is gone from under an unchanged index. Each version is listed again
/// once; a second read's error is the statement's Transient refusal. Nothing loops.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_location_that_still_does_not_read_after_the_second_listing_refuses() {
	let shelved = three_rows_in_one_sealed_slab().await;
	let slab = shelved.cluster.node(shelved.node).slab.clone();
	let (_, reading, release) =
		listed_and_held(&shelved.cluster, shelved.node, &shelved.descriptor, None).await;
	assert!(slab.drop_sealed_store_for_test(shelved.sealed).await);
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	let proof = slab.last_proof_for_test();
	eprintln!("ADR0174 store gone: {:?}; {proof:?}", answer.status);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::BACKPRESSURED),
		"the Transient refusal: {answer:?}"
	);
	assert!(answer.batches.is_empty(), "no partial answer");
	assert_eq!(
		proof.listed_again, 3,
		"each of the three versions is listed again once; the first second failure ends the proof: {proof:?}"
	);
	assert_eq!(proof.frames, 0, "nothing was there to read: {proof:?}");
}

/// Validation 2d, with a child to repair from. A row alone in a sealed slab; after the
/// listing, that slab's store is gone and the version is no longer indexed. The read of the
/// listed location fails, the second listing is empty, and that is today's absent version of
/// an Accepted child: the child is repaired once from the other members, the winner is
/// listed and read where the repair stored it, and the query answers. No other frame is read
/// twice, and nothing is listed a third time.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_winner_whose_second_listing_is_empty_is_repaired_once_from_its_child() {
	let (cluster, leader, descriptor) = ready().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
	let node = *NODES.iter().find(|node| **node != primary).unwrap();
	let slab = cluster.node(node).slab.clone();
	let mut expected = Expected::new();
	let mut alone = None;
	for (row, value) in [(id, "a"), (id + 1_000, "o"), (id + 1_001, "o")] {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, 1, uuid_v7()),
				named_rows(&descriptor, &[(row, value)]),
			)
			.await,
			"a row every store has",
		);
		expected.insert(row, value.into());
		// The first row gets a sealed slab of its own at the node.
		if alone.is_none() {
			expect_at(&cluster, node, &descriptor, &expected, "the first row").await;
			alone = Some(slab.force_seal_active_for_test().await);
		}
	}
	let alone = alone.unwrap();
	until_copies_sent(&cluster).await;
	expect_at(&cluster, node, &descriptor, &expected, "before the loss").await;
	let lost = cluster
		.node(node)
		.data_server
		.row_identity_and_locality_for_test(
			TenantId::ZERO,
			&descriptor,
			&named_rows(&descriptor, &[(id, "x")]),
		)
		.0;
	let lost_hlc = *owned_versions(&cluster, node, lost)
		.await
		.last()
		.expect("the row's intent is complete at the node");
	let listed = slab
		.version_locations(TenantId::ZERO, lost, lost_hlc)
		.unwrap();
	assert_eq!(listed.len(), 1, "premise: stored once");
	assert_eq!(
		listed[0].slab_id, alone,
		"premise: alone in its sealed slab"
	);

	let (_, reading, release) = listed_and_held(&cluster, node, &descriptor, None).await;
	slab.forget_version_for_test(TenantId::ZERO, lost, lost_hlc);
	assert!(slab.drop_sealed_store_for_test(alone).await);
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, reading)
		.await
		.expect("the released query ends")
		.unwrap();
	let proof = slab.last_proof_for_test();
	eprintln!(
		"ADR0174 empty second listing, repaired: {:?}; {proof:?}",
		answer.status
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"{answer:?}"
	);
	assert_eq!(answered(&answer), expected);
	assert_eq!(proof.listed_again, 1, "the lost version, once: {proof:?}");
	assert_eq!(
		proof.frames, 3,
		"the two other frames once, and the repaired row's once: {proof:?}"
	);
	let now = slab
		.version_locations(TenantId::ZERO, lost, lost_hlc)
		.unwrap();
	assert_eq!(now.len(), 1, "the repair stored the version once");
	assert_ne!(now[0].slab_id, alone, "and not in the slab that is gone");
}
