//! Wendelon ADR 0159: reads and stops of Torons that know only a leader that has died, over
//! three real `nilket wendelon` daemons and several `nilket toron`s, all on mTLS.
//!
//! The live tests are `#[ignore]`d. They need `NILKET_E2E_BIN=/path/to/nilket`, and fail without
//! it. Run them alone, one at a time, under an owner that bounds them.

#[allow(dead_code, reason = "other acceptance tests use the rest")]
mod parent_decisions_e2e {
	pub mod cluster;
	pub mod config;
	pub mod digest;
	pub mod pki;
	pub mod process;
}

use std::time::{Duration, Instant};

use arrow::array::{Array, Int64Array, StringArray};
use parent_decisions_e2e::cluster::LiveCluster;
use parent_decisions_e2e::digest::decode_query_result;
use parent_decisions_e2e::pki::NODES;
use toron_client::ToronClient;
use uuid::Uuid;

const SCENARIO_BOUND: Duration = Duration::from_secs(300);
/// Longer than this cluster's statement bound (60 s), so that Toron's own answer is seen.
const CALL_BOUND: Duration = Duration::from_secs(65);
/// The first read after the leader's death asks one silent node per request that it needs, 2 s
/// each, and a SELECT of an unknown table needs at most four (types, descriptor, facts, rows).
const READ_BOUND: Duration = Duration::from_secs(20);
/// This cluster's Torons drain for 15 s.
const DRAIN_BOUND: Duration = Duration::from_secs(15);

type Rows = Vec<(i64, String)>;

async fn run(client: &ToronClient, statement: &str) {
	tokio::time::timeout(CALL_BOUND, client.execute(statement))
		.await
		.unwrap_or_else(|_| panic!("{statement}: no answer within its bound"))
		.unwrap_or_else(|error| panic!("{statement}: {error}"));
}

/// The rows of `table`, and how long the SELECT took.
async fn read(client: &ToronClient, table: &str) -> (Result<Rows, String>, Duration) {
	let asked = Instant::now();
	let statement = format!("SELECT id, label FROM {table} ORDER BY id");
	let answer = match tokio::time::timeout(CALL_BOUND, client.execute(&statement)).await {
		Err(_) => Err("no answer".to_owned()),
		Ok(Err(error)) => Err(error.to_string()),
		Ok(Ok(result)) => {
			let (_, batches) = decode_query_result(&result);
			let mut rows = Rows::new();
			for batch in batches {
				let ids: &Int64Array = batch.column(0).as_any().downcast_ref().unwrap();
				let labels: &StringArray = batch.column(1).as_any().downcast_ref().unwrap();
				assert_eq!(ids.null_count() + labels.null_count(), 0);
				rows.extend(
					(0..batch.num_rows()).map(|at| (ids.value(at), labels.value(at).to_owned())),
				);
			}
			Ok(rows)
		}
	};
	(answer, asked.elapsed())
}

/// Kills the leader that all three nodes agree on, and waits until the other two agree on
/// another one. It stays down.
fn kill_the_leader(cluster: &mut LiveCluster, deadline: Instant) -> u32 {
	let victim = cluster.wait_agreed_leader(&NODES, None, &[], deadline, "the leader to kill");
	let killed = cluster.sigkill_wendelon_node(victim);
	cluster.log_phase(&format!("leader-{victim}-killed-pid-{killed}"));
	let survivors: Vec<u32> = NODES.iter().copied().filter(|id| *id != victim).collect();
	let successor = cluster.wait_agreed_leader(
		&survivors,
		Some(victim),
		&[victim],
		deadline,
		"the survivors' leader",
	);
	cluster.log_phase(&format!("survivors-agree-on-{successor}"));
	victim
}

fn assert_still_down(cluster: &mut LiveCluster, victim: u32, when: &str) {
	assert!(
		!cluster.wendelon_procs.contains_key(&victim),
		"{when}: the killed leader is down"
	);
	assert_eq!(cluster.check_unexpected_exit(&[victim]), None, "{when}");
}

/// The Torons stop cleanly. The storage nodes are killed with the cluster's handle: how they stop
/// beside a dead member is not what these tests show.
fn end(mut cluster: LiveCluster) {
	let torons: Vec<String> = cluster.toron_procs.keys().cloned().collect();
	for label in torons {
		cluster.stop_toron(&label);
	}
	cluster.log_phase("stopped");
}

/// Two Torons read one table while the old leader lives. It dies, and the first thing that each
/// does after the survivors agree is a SELECT: one of the table that it knows, and one of a
/// table that it has never read. Both answer with the exact rows while the old leader is down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "spawns six daemons; run with NILKET_E2E_BIN under an external owner"]
async fn the_first_select_after_the_leaders_death_answers_while_it_is_down() {
	let deadline = Instant::now() + SCENARIO_BOUND;
	let workers = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
	let mut cluster = LiveCluster::form_wendelon("silent-leader", &[1], &workers, deadline);
	cluster.create_tenant(1);
	for (label, worker) in ["writer", "knows", "knows-not"].into_iter().zip(workers) {
		cluster.start_toron(label, worker, 1, deadline);
	}
	let writer = cluster.toron_client("writer", 1);
	for table in ["seen", "unseen"] {
		run(
			&writer,
			&format!("CREATE TABLE {table} (id BIGINT NOT NULL, label TEXT)"),
		)
		.await;
		run(
			&writer,
			&format!("INSERT INTO {table} (id, label) VALUES (1, '{table}-a'), (2, '{table}-b')"),
		)
		.await;
	}
	let rows_of = |table: &str| vec![(1, format!("{table}-a")), (2, format!("{table}-b"))];
	let cases = [("knows", "seen"), ("knows-not", "unseen")];
	let mut readers = Vec::new();
	for (label, _) in cases {
		let reader = cluster.toron_client(label, 1);
		assert_eq!(
			read(&reader, "seen").await.0,
			Ok(rows_of("seen")),
			"{label}"
		);
		readers.push(reader);
	}
	cluster.log_phase("warm");

	let victim = kill_the_leader(&mut cluster, deadline);
	let mut failed = Vec::new();
	for ((label, table), reader) in cases.into_iter().zip(&readers) {
		let (answer, took) = read(reader, table).await;
		assert_still_down(&mut cluster, victim, label);
		cluster.log_phase(&format!(
			"{label}-read-{table}-in-{}-ms: {answer:?}",
			took.as_millis()
		));
		if answer != Ok(rows_of(table)) || took > READ_BOUND {
			failed.push((label, table, answer, took));
		}
	}
	assert!(failed.is_empty(), "victim {victim}: {failed:?}");

	drop((writer, readers));
	end(cluster);
}

/// A Toron that has run no statement stops within its drain timeout: with a healthy cluster, and
/// with a dead leader before and after its evidence refresh (60 s after its start) has begun.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "spawns six daemons; run with NILKET_E2E_BIN under an external owner"]
async fn a_toron_that_knows_a_dead_leader_stops_within_its_drain_timeout() {
	let deadline = Instant::now() + SCENARIO_BOUND;
	let workers = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
	let mut cluster = LiveCluster::form_wendelon("silent-stop", &[1], &workers, deadline);
	cluster.create_tenant(1);
	let mut failed = Vec::new();
	let mut stop_at = async |cluster: &mut LiveCluster, label: &str, started: Instant, age: u64| {
		tokio::time::sleep_until((started + Duration::from_secs(age)).into()).await;
		let proc = cluster.toron_procs.remove(label).expect("a running Toron");
		let asked = Instant::now();
		// It is killed after twice its bound, and the panic is kept for the end.
		let stopped = tokio::task::spawn_blocking(move || {
			proc.stop_graceful_with(libc::SIGINT, 2 * DRAIN_BOUND);
		})
		.await;
		let took = asked.elapsed();
		cluster.log_phase(&format!(
			"{label}-stopped-at-age-{age}-s-after-{}-ms: clean={}",
			took.as_millis(),
			stopped.is_ok()
		));
		if stopped.is_err() || took > DRAIN_BOUND {
			failed.push((label.to_owned(), took));
		}
	};

	let started = Instant::now();
	cluster.start_toron("healthy", workers[0], 1, deadline);
	stop_at(&mut cluster, "healthy", started, 64).await;

	let started = Instant::now();
	cluster.start_toron("before", workers[1], 1, deadline);
	cluster.start_toron("after", workers[2], 1, deadline);
	let victim = kill_the_leader(&mut cluster, deadline);
	assert!(
		started.elapsed() < Duration::from_secs(20),
		"premise: the leader died before either Toron's stop"
	);
	stop_at(&mut cluster, "before", started, 20).await;
	stop_at(&mut cluster, "after", started, 69).await;
	assert_still_down(&mut cluster, victim, "after the stops");
	assert!(failed.is_empty(), "victim {victim}: {failed:?}");

	end(cluster);
}
