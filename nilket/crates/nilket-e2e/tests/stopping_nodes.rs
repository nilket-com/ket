//! Wendelon ADR 0160: how real storage nodes stop, over three `nilket wendelon` daemons and a
//! `nilket toron`, all on mTLS: beside a leader that was killed, after heavy reads whose client
//! went away in the middle of them, and one after the other while rows are written. Every node
//! has to exit 0, and the cluster that is started again on the same directories has every
//! acknowledged row.
//!
//! The live tests are `#[ignore]`d. They need `NILKET_E2E_BIN=/path/to/nilket`, and fail without
//! it. Use a release build of that daemon and of this test: a debug one finishes none of the heavy
//! reads in their time. Run them alone, one at a time, under an owner that bounds them.

#[allow(dead_code, reason = "other acceptance tests use the rest")]
mod parent_decisions_e2e {
	pub mod cluster;
	pub mod config;
	pub mod digest;
	pub mod pki;
	pub mod process;
}

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};

use arrow::array::{Array, Int64Array};
use parent_decisions_e2e::cluster::LiveCluster;
use parent_decisions_e2e::digest::decode_query_result;
use parent_decisions_e2e::pki::NODES;
use uuid::Uuid;
use wendelon::schema::TenantId;
use wendelon_client::TableQueryOptions;

const SCENARIO_BOUND: Duration = Duration::from_secs(600);
/// Longer than the watchdog of these nodes (35 s), so that its exit is seen.
const STOP_BOUND: Duration = Duration::from_secs(60);
const READERS: usize = 96;
const READING: Duration = Duration::from_secs(30);
const BATCHES: usize = 50;
const ROWS_PER_BATCH: usize = 1_000;
/// Each writes through a Toron of its own: one here runs one statement at a time.
const WRITERS: usize = 4;

/// One INSERT of one row.
struct Attempt {
	id: i64,
	from: Instant,
	to: Instant,
	failure: Option<String>,
}

/// Stops one storage node; whether it exited 0 within [`STOP_BOUND`].
async fn stops_clean(cluster: &mut LiveCluster, id: u32) -> bool {
	let node = cluster.wendelon_procs.remove(&id).unwrap();
	let asked = Instant::now();
	let clean = tokio::task::spawn_blocking(move || {
		node.stop_graceful_with(libc::SIGTERM, STOP_BOUND);
	})
	.await
	.is_ok();
	println!("STOP node {id} in {:?}, clean {clean}", asked.elapsed());
	clean
}

/// Stops the Torons and then the storage nodes, one after the other. Every node is stopped, also
/// after one that did not stop cleanly.
async fn stop_all(cluster: &mut LiveCluster) {
	let torons: Vec<String> = cluster.toron_procs.keys().cloned().collect();
	for label in torons {
		cluster.stop_toron(&label);
	}
	let mut unclean = Vec::new();
	for id in NODES {
		if cluster.wendelon_procs.contains_key(&id) && !stops_clean(cluster, id).await {
			unclean.push(id);
		}
	}
	assert!(unclean.is_empty(), "these did not exit 0: {unclean:?}");
}

/// Starts the cluster again on its directories. The ids in `table`, in order.
async fn ids_after_a_restart(
	cluster: &mut LiveCluster,
	worker: Uuid,
	table: &str,
	deadline: Instant,
) -> Vec<i64> {
	for id in NODES {
		cluster.start_wendelon_node(id);
	}
	for id in NODES {
		cluster.wait_wendelon_ready(id, deadline, "opened again");
	}
	cluster.wait_agreed_leader(&NODES, None, &[], deadline, "a leader after the restart");
	cluster.start_toron("again", worker, 1, deadline);
	let sql = cluster.toron_client("again", 1);
	let result = sql
		.execute(&format!("SELECT id FROM {table} ORDER BY id"))
		.await
		.expect("the rows after the restart");
	let (_, batches) = decode_query_result(&result);
	let mut ids = Vec::new();
	for batch in batches {
		let column: &Int64Array = batch.column(0).as_any().downcast_ref().unwrap();
		ids.extend((0..column.len()).map(|at| column.value(at)));
	}
	stop_all(cluster).await;
	ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "spawns four daemons; run with NILKET_E2E_BIN under an external owner"]
async fn the_survivors_of_a_killed_leader_stop_clean() {
	let deadline = Instant::now() + SCENARIO_BOUND;
	let worker = Uuid::new_v4();
	let mut cluster = LiveCluster::form_wendelon("stop-leader", &[1], &[worker], deadline);
	cluster.create_tenant(1);
	cluster.start_toron("writer", worker, 1, deadline);
	let sql = cluster.toron_client("writer", 1);
	for statement in [
		"CREATE TABLE seen (id BIGINT NOT NULL, label TEXT)",
		"INSERT INTO seen (id, label) VALUES (1, 'a'), (2, 'b')",
	] {
		sql.execute(statement).await.unwrap();
	}
	drop(sql);
	let victim = cluster.wait_agreed_leader(&NODES, None, &[], deadline, "the leader to kill");
	cluster.sigkill_wendelon_node(victim);
	let survivors: Vec<u32> = NODES.iter().copied().filter(|id| *id != victim).collect();
	cluster.wait_agreed_leader(
		&survivors,
		Some(victim),
		&[victim],
		deadline,
		"the survivors' leader",
	);
	stop_all(&mut cluster).await;
	let ids = ids_after_a_restart(&mut cluster, worker, "seen", deadline).await;
	assert_eq!(ids, [1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "spawns four daemons; run with NILKET_E2E_BIN under an external owner"]
async fn a_node_stops_clean_after_reads_whose_client_has_gone() {
	let deadline = Instant::now() + SCENARIO_BOUND;
	let worker = Uuid::new_v4();
	let mut cluster = LiveCluster::form_wendelon("stop-reads", &[1], &[worker], deadline);
	cluster.create_tenant(1);
	cluster.start_toron("writer", worker, 1, deadline);
	let sql = cluster.toron_client("writer", 1);
	sql.execute("CREATE TABLE wide (id BIGINT NOT NULL, label TEXT)")
		.await
		.unwrap();
	for batch in 0..BATCHES {
		let values: Vec<String> = (0..ROWS_PER_BATCH)
			.map(|row| {
				format!(
					"({}, 'label-{row}-{}')",
					batch * ROWS_PER_BATCH + row,
					"x".repeat(120)
				)
			})
			.collect();
		sql.execute(&format!(
			"INSERT INTO wide (id, label) VALUES {}",
			values.join(",")
		))
		.await
		.unwrap_or_else(|error| panic!("batch {batch}: {error}"));
	}
	let leader = cluster.wait_agreed_leader(&NODES, None, &[], deadline, "the leader");
	let client = Arc::new(cluster.wendelon_client_storage(leader, 1).await);
	client.refresh_topology().await.unwrap();
	let tenant = TenantId::new(1);
	let descriptor = client
		.list_table_schema_descriptors(tenant)
		.await
		.unwrap()
		.into_iter()
		.find(|descriptor| descriptor.table_name == "wide")
		.expect("the table's descriptor");
	let complete = Arc::new(AtomicUsize::new(0));
	let mut reads = tokio::task::JoinSet::new();
	for _ in 0..READERS {
		let (client, descriptor, complete) = (client.clone(), descriptor.clone(), complete.clone());
		reads.spawn(async move {
			loop {
				let answer = client
					.table_query_stream_with_runtime_filter_and_attempt_hook(
						tenant,
						&descriptor,
						Vec::new(),
						None,
						TableQueryOptions::default(),
						|_| Ok(Box::new(()) as _),
					)
					.await;
				if let Ok(mut stream) = answer
					&& stream.drain_all().await.is_ok()
				{
					complete.fetch_add(1, SeqCst);
				}
			}
		});
	}
	tokio::time::sleep(READING).await;
	reads.abort_all();
	while reads.join_next().await.is_some() {}
	println!("STOP after {} complete reads", complete.load(SeqCst));
	assert!(
		complete.load(SeqCst) > 0,
		"the nodes were reading; is this a release build?"
	);
	drop((sql, client));
	stop_all(&mut cluster).await;
	let ids = ids_after_a_restart(&mut cluster, worker, "wide", deadline).await;
	let complete = (0..(BATCHES * ROWS_PER_BATCH) as i64).eq(ids.iter().copied());
	assert!(complete, "{} ids of {BATCHES} batches", ids.len());
}

/// A rolling restart beside writers. An INSERT may fail while a node is away; one that was
/// acknowledged is there at the end, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "spawns four daemons; run with NILKET_E2E_BIN under an external owner"]
async fn each_node_stops_clean_while_rows_are_written() {
	let deadline = Instant::now() + SCENARIO_BOUND;
	let workers: Vec<_> = (0..WRITERS).map(|_| Uuid::new_v4()).collect();
	let mut cluster = LiveCluster::form_wendelon("stop-writes", &[1], &workers, deadline);
	cluster.create_tenant(1);
	for (writer, worker) in workers.iter().enumerate() {
		cluster.start_toron(&format!("writer-{writer}"), *worker, 1, deadline);
	}
	let sql = cluster.toron_client("writer-0", 1);
	sql.execute("CREATE TABLE written (id BIGINT NOT NULL, label TEXT)")
		.await
		.unwrap();
	let ending = Arc::new(std::sync::atomic::AtomicBool::new(false));
	let mut writers = tokio::task::JoinSet::new();
	for writer in 0..WRITERS {
		let sql = cluster.toron_client(&format!("writer-{writer}"), 1);
		let ending = ending.clone();
		writers.spawn(async move {
			let mut attempts = Vec::new();
			for id in (writer as i64..).step_by(WRITERS) {
				if ending.load(SeqCst) {
					break;
				}
				let insert = format!("INSERT INTO written (id, label) VALUES ({id}, 'w')");
				let from = Instant::now();
				let failure = sql
					.execute(&insert)
					.await
					.err()
					.map(|error| error.to_string());
				let failed = failure.is_some();
				attempts.push(Attempt {
					id,
					from,
					to: Instant::now(),
					failure,
				});
				if failed {
					tokio::time::sleep(Duration::from_millis(50)).await;
				}
			}
			attempts
		});
	}
	let (mut unclean, mut stops) = (Vec::new(), Vec::new());
	for id in NODES {
		tokio::time::sleep(Duration::from_secs(5)).await;
		stops.push((id, Instant::now()));
		if !stops_clean(&mut cluster, id).await {
			unclean.push(id);
		}
		cluster.start_wendelon_node(id);
		cluster.wait_wendelon_ready(id, deadline, "back beside the writers");
	}
	ending.store(true, SeqCst);
	let attempts: Vec<Attempt> = writers.join_all().await.into_iter().flatten().collect();
	let mut acknowledged = Vec::new();
	let mut failures = BTreeMap::<&str, usize>::new();
	for attempt in &attempts {
		match &attempt.failure {
			None => acknowledged.push(attempt.id),
			Some(reason) => *failures.entry(reason).or_default() += 1,
		}
	}
	acknowledged.sort_unstable();
	println!(
		"STOP beside {} acknowledged INSERTs; failed: {failures:?}",
		acknowledged.len(),
	);
	for (id, asked) in stops {
		let under_way: Vec<_> = attempts
			.iter()
			.filter(|attempt| attempt.from < asked && asked < attempt.to)
			.collect();
		let failed = under_way.iter().filter(|at| at.failure.is_some()).count();
		println!(
			"STOP node {id} was asked beside {} INSERTs under way, {failed} of them failed",
			under_way.len()
		);
		assert!(
			!under_way.is_empty(),
			"nothing was written at node {id}'s stop"
		);
	}
	assert!(unclean.is_empty(), "these did not exit 0: {unclean:?}");
	assert!(!acknowledged.is_empty(), "rows were written");
	drop(sql);
	stop_all(&mut cluster).await;
	let ids = ids_after_a_restart(&mut cluster, workers[0], "written", deadline).await;
	let twice = ids.windows(2).filter(|pair| pair[0] == pair[1]).count();
	assert_eq!(twice, 0, "rows that are there twice");
	let lost: Vec<_> = acknowledged
		.iter()
		.filter(|id| ids.binary_search(id).is_err())
		.collect();
	assert!(
		lost.is_empty(),
		"{} acknowledged rows are lost: {lost:?}",
		lost.len()
	);
}
