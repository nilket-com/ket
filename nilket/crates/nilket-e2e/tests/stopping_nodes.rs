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

use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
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

/// DC-335: distinct errors kept per reader, and in the census of all readers.
const READER_ERROR_KEYS: usize = 8;
const CENSUS_ERROR_KEYS: usize = 16;
/// Where a reader of the stop-reads test is: the phase it is in when it is stopped.
const BETWEEN: u8 = 0;
const QUERYING: u8 = 1;
const DRAINING: u8 = 2;

/// DC-335: errors by their first 80 characters, digits masked; past `limit` keys only counted.
#[derive(Default)]
struct ErrorKeys {
	counts: BTreeMap<String, u64>,
	overflow: u64,
}

impl ErrorKeys {
	fn add(&mut self, key: String, count: u64, limit: usize) {
		if let Some(seen) = self.counts.get_mut(&key) {
			*seen += count;
		} else if self.counts.len() < limit {
			self.counts.insert(key, count);
		} else {
			self.overflow += count;
		}
	}
}

fn error_key(stage: &str, error: &dyn Display) -> String {
	let text: String = error
		.to_string()
		.chars()
		.take(80)
		.map(|c| match c {
			'0'..='9' => '#',
			c if c.is_control() => ' ',
			c => c,
		})
		.collect();
	format!("{stage}: {text}")
}

fn ms_since(start: Instant) -> u64 {
	u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// DC-335: what one reader of the stop-reads test did. Only that reader writes it, and it is read
/// once every reader has been stopped, so the totals of all of them reconcile.
struct ReaderTally {
	started: AtomicBool,
	phase: AtomicU8,
	attempts: AtomicU64,
	query_errors: AtomicU64,
	drain_errors: AtomicU64,
	completions: AtomicU64,
	/// Completions that did not hold every row of the table.
	short_completions: AtomicU64,
	first_completion_ms: AtomicU64,
	last_completion_ms: AtomicU64,
	errors: Mutex<ErrorKeys>,
}

impl ReaderTally {
	fn new() -> Self {
		Self {
			started: AtomicBool::new(false),
			phase: AtomicU8::new(BETWEEN),
			attempts: AtomicU64::new(0),
			query_errors: AtomicU64::new(0),
			drain_errors: AtomicU64::new(0),
			completions: AtomicU64::new(0),
			short_completions: AtomicU64::new(0),
			first_completion_ms: AtomicU64::new(u64::MAX),
			last_completion_ms: AtomicU64::new(0),
			errors: Mutex::new(ErrorKeys::default()),
		}
	}

	fn attempt(&self) {
		self.attempts.fetch_add(1, SeqCst);
		self.phase.store(QUERYING, SeqCst);
	}

	fn failed(&self, counter: &AtomicU64, key: String) {
		self.phase.store(BETWEEN, SeqCst);
		counter.fetch_add(1, SeqCst);
		self.errors.lock().unwrap().add(key, 1, READER_ERROR_KEYS);
	}

	fn completed(&self, window: Instant, rows: usize) {
		self.phase.store(BETWEEN, SeqCst);
		self.completions.fetch_add(1, SeqCst);
		if rows != BATCHES * ROWS_PER_BATCH {
			self.short_completions.fetch_add(1, SeqCst);
		}
		let at = ms_since(window);
		self.first_completion_ms.fetch_min(at, SeqCst);
		self.last_completion_ms.fetch_max(at, SeqCst);
	}
}

/// DC-335: one line for the readers of the stop-reads test, after every one of them was stopped.
/// `panicked` are the readers whose task panicked; `returned` counts tasks that ended on their own.
fn reader_census(
	tallies: &[Arc<ReaderTally>],
	panicked: &[usize],
	returned: usize,
	complete: usize,
	host_before: serde_json::Value,
	host_after: serde_json::Value,
) -> serde_json::Value {
	let total = |field: fn(&ReaderTally) -> &AtomicU64| -> u64 {
		tallies.iter().map(|tally| field(tally).load(SeqCst)).sum()
	};
	let attempts = total(|tally| &tally.attempts);
	let completions = total(|tally| &tally.completions);
	let query_errors = total(|tally| &tally.query_errors);
	let drain_errors = total(|tally| &tally.drain_errors);
	let (mut in_query, mut in_drain) = (0u64, 0u64);
	let mut errors = ErrorKeys::default();
	for (reader, tally) in tallies.iter().enumerate() {
		if !panicked.contains(&reader) {
			match tally.phase.load(SeqCst) {
				QUERYING => in_query += 1,
				DRAINING => in_drain += 1,
				_ => {}
			}
		}
		let kept = tally.errors.lock().unwrap();
		for (key, count) in &kept.counts {
			errors.add(key.clone(), *count, CENSUS_ERROR_KEYS);
		}
		errors.overflow += kept.overflow;
	}
	let panicked_attempts = panicked.len() as u64;
	let first = tallies
		.iter()
		.map(|tally| tally.first_completion_ms.load(SeqCst))
		.min()
		.filter(|first| *first != u64::MAX);
	let last = tallies
		.iter()
		.map(|tally| tally.last_completion_ms.load(SeqCst))
		.max()
		.filter(|_| first.is_some());
	serde_json::json!({
		"readers": tallies.len(),
		"never_started": tallies.iter().filter(|tally| !tally.started.load(SeqCst)).count(),
		"panicked": panicked.len(),
		"returned": returned,
		"attempts": attempts,
		"completions": completions,
		"short_completions": total(|tally| &tally.short_completions),
		"query_errors": query_errors,
		"drain_errors": drain_errors,
		"in_query_at_stop": in_query,
		"in_drain_at_stop": in_drain,
		"reconciles": attempts
			== completions + query_errors + drain_errors + in_query + in_drain + panicked_attempts
			&& completions == complete as u64,
		"first_completion_ms": first,
		"last_completion_ms": last,
		"errors": errors.counts,
		"errors_overflow": errors.overflow,
		"host_before": host_before,
		"host_after": host_after,
	})
}

/// One `read` of a small /proc file, so that a line cannot be torn between two reads.
fn proc_text(path: &str) -> Option<String> {
	let mut buffer = [0u8; 8192];
	let read = std::fs::File::open(path).ok()?.read(&mut buffer).ok()?;
	Some(
		String::from_utf8_lossy(&buffer[..read])
			.trim_end()
			.replace('\n', " | "),
	)
}

fn tmp_available_bytes() -> Option<u64> {
	let path = std::ffi::CString::new("/tmp").ok()?;
	let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
	// SAFETY: `path` is a valid C string, and statvfs fills `stats` before it is read.
	if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
		return None;
	}
	// SAFETY: statvfs returned 0, so it wrote `stats`.
	let stats = unsafe { stats.assume_init() };
	Some(stats.f_bavail.saturating_mul(stats.f_frsize))
}

/// DC-335: the host just outside the read window of the stop-reads test.
fn host_snapshot() -> serde_json::Value {
	let mem_available_kb = proc_text("/proc/meminfo").and_then(|text| {
		text.split(" | ")
			.find_map(|line| line.strip_prefix("MemAvailable:"))
			.and_then(|rest| {
				rest.trim()
					.trim_end_matches("kB")
					.trim()
					.parse::<u64>()
					.ok()
			})
	});
	serde_json::json!({
		"loadavg": proc_text("/proc/loadavg"),
		"psi_cpu": proc_text("/proc/pressure/cpu"),
		"psi_io": proc_text("/proc/pressure/io"),
		"psi_memory": proc_text("/proc/pressure/memory"),
		"mem_available_kb": mem_available_kb,
		"tmp_available_bytes": tmp_available_bytes(),
	})
}

/// DC-335: the census of the readers reconciles every attempt, keeps no more error keys than
/// its bounds, and masks the digits of an error.
#[test]
fn the_reader_census_reconciles_and_bounds_its_error_keys() {
	let tallies: Vec<Arc<ReaderTally>> = (0..3).map(|_| Arc::new(ReaderTally::new())).collect();
	let window = Instant::now();
	let (whole, part, erring) = (&tallies[0], &tallies[1], &tallies[2]);
	for (tally, rows) in [(whole, BATCHES * ROWS_PER_BATCH), (part, 1)] {
		tally.started.store(true, SeqCst);
		tally.attempt();
		tally.phase.store(DRAINING, SeqCst);
		tally.completed(window, rows);
		tally.attempt();
	}
	part.phase.store(DRAINING, SeqCst);
	erring.started.store(true, SeqCst);
	for key in 0..20u8 {
		erring.attempt();
		let key = format!("query: kind {}", char::from(b'a' + key));
		erring.failed(&erring.query_errors, key);
	}
	erring.attempt();
	erring.phase.store(DRAINING, SeqCst);
	erring.failed(
		&erring.drain_errors,
		error_key("drain", &"lost 12 of 345\n"),
	);
	erring.attempt();
	let census = reader_census(
		&tallies,
		&[],
		0,
		2,
		serde_json::Value::Null,
		serde_json::Value::Null,
	);
	assert_eq!(census["attempts"], 26);
	assert_eq!(census["completions"], 2);
	assert_eq!(census["short_completions"], 1);
	assert_eq!(census["query_errors"], 20);
	assert_eq!(census["drain_errors"], 1);
	assert_eq!(census["in_query_at_stop"], 2);
	assert_eq!(census["in_drain_at_stop"], 1);
	assert_eq!(census["never_started"], 0);
	assert_eq!(census["reconciles"], true);
	assert_eq!(
		census["errors"].as_object().unwrap().len(),
		READER_ERROR_KEYS
	);
	assert_eq!(census["errors_overflow"], 13);
	assert_eq!(
		error_key("drain", &"lost 12 of 345\n"),
		"drain: lost ## of ### "
	);
	let panicked = reader_census(
		&tallies,
		&[1],
		0,
		2,
		serde_json::Value::Null,
		serde_json::Value::Null,
	);
	assert_eq!(panicked["in_drain_at_stop"], 0);
	assert_eq!(panicked["reconciles"], true);
	let unstarted = [Arc::new(ReaderTally::new())];
	let none = reader_census(
		&unstarted,
		&[],
		0,
		0,
		serde_json::Value::Null,
		serde_json::Value::Null,
	);
	assert_eq!(none["never_started"], 1);
	assert_eq!(none["first_completion_ms"], serde_json::Value::Null);
	assert_eq!(none["reconciles"], true);
	let miscounted = reader_census(
		&tallies,
		&[],
		0,
		3,
		serde_json::Value::Null,
		serde_json::Value::Null,
	);
	assert_eq!(miscounted["reconciles"], false);
}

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
	let tallies: Vec<Arc<ReaderTally>> =
		(0..READERS).map(|_| Arc::new(ReaderTally::new())).collect();
	let host_before = host_snapshot();
	let window = Instant::now();
	let mut reads = tokio::task::JoinSet::new();
	let mut reader_of = HashMap::new();
	for (reader, tally) in tallies.iter().enumerate() {
		let (client, descriptor, complete) = (client.clone(), descriptor.clone(), complete.clone());
		let tally = tally.clone();
		let task = reads.spawn(async move {
			tally.started.store(true, SeqCst);
			loop {
				tally.attempt();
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
				let mut stream = match answer {
					Ok(stream) => stream,
					Err(error) => {
						tally.failed(&tally.query_errors, error_key("query", &error));
						continue;
					}
				};
				tally.phase.store(DRAINING, SeqCst);
				match stream.drain_all().await {
					Ok(batches) => {
						complete.fetch_add(1, SeqCst);
						tally.completed(window, batches.iter().map(|batch| batch.num_rows()).sum());
					}
					Err(error) => tally.failed(&tally.drain_errors, error_key("drain", &error)),
				}
			}
		});
		reader_of.insert(task.id(), reader);
	}
	tokio::time::sleep(READING).await;
	reads.abort_all();
	let (mut panicked, mut returned) = (Vec::new(), 0);
	while let Some(joined) = reads.join_next().await {
		match joined.err() {
			Some(error) if error.is_panic() => panicked.push(reader_of[&error.id()]),
			Some(_) => {}
			None => returned += 1,
		}
	}
	let host_after = host_snapshot();
	println!("STOP after {} complete reads", complete.load(SeqCst));
	println!(
		"STOP_READS {}",
		reader_census(
			&tallies,
			&panicked,
			returned,
			complete.load(SeqCst),
			host_before,
			host_after
		)
	);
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
	// Toron ADR 0636: and one whose INSERT was told so was not written.
	let told = |attempt: &&Attempt| {
		let failure = attempt.failure.as_deref();
		failure.is_some_and(|why| why.contains("Nothing was written"))
	};
	let refused: Vec<_> = attempts.iter().filter(told).map(|at| at.id).collect();
	let there: Vec<_> = refused
		.iter()
		.filter(|id| ids.binary_search(id).is_ok())
		.collect();
	println!(
		"REFUSED {} INSERTs that said so wrote nothing",
		refused.len()
	);
	assert!(
		there.is_empty(),
		"written after \"Nothing was written\": {there:?}"
	);
}
