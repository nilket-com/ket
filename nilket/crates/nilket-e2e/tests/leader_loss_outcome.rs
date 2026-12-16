//! Wendelon ADR 0155: an operation's outcome after its leader died, over three real
//! `nilket wendelon` daemons and two `nilket toron`s, all on mTLS.
//!
//! The live test is `#[ignore]`d. It needs `NILKET_E2E_BIN=/path/to/nilket`, and fails without
//! it. Run it alone, under an owner that bounds it.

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
use toron_client::{
	ClientError, MutationCommitKnowledge, MutationOutcomeResponse, MutationResolution, QueryId,
	ResolvedOperationOutcome, SqlErrorCode, ToronClient,
};
use uuid::Uuid;

const SCENARIO_BOUND: Duration = Duration::from_secs(300);
/// Longer than this cluster's statement bound (60 s), so that Toron's own answer is seen.
const CALL_BOUND: Duration = Duration::from_secs(65);
/// Toron's default statement bound. A lookup must end inside it, whatever this cluster's is.
const LOOKUP_BOUND: Duration = Duration::from_secs(30);
const TIMEZONE: &str = "UTC";
/// `payments` has no key, so a second commit of the INSERT would be a second row.
const CREATE: &str = "CREATE TABLE payments (id BIGINT NOT NULL, label TEXT)";
const INSERT: &str = "INSERT INTO payments (id, label) VALUES (1, 'once')";

async fn payments(client: &ToronClient) -> Vec<(i64, String)> {
	let statement = "SELECT id, label FROM payments ORDER BY id, label";
	let result = tokio::time::timeout(CALL_BOUND, client.execute(statement))
		.await
		.expect("the SELECT ends within its bound")
		.expect("the SELECT is answered");
	let (_, batches) = decode_query_result(&result);
	let mut rows = Vec::new();
	for batch in batches {
		let ids: &Int64Array = batch.column(0).as_any().downcast_ref().unwrap();
		let labels: &StringArray = batch.column(1).as_any().downcast_ref().unwrap();
		assert_eq!(ids.null_count() + labels.null_count(), 0);
		rows.extend((0..batch.num_rows()).map(|at| (ids.value(at), labels.value(at).to_owned())));
	}
	rows
}

/// The operation's outcome, which must be one of a mutation, and how long the call took.
async fn outcome_of(
	client: &ToronClient,
	operation: QueryId,
) -> (MutationOutcomeResponse, Duration) {
	let asked = Instant::now();
	let resolved = tokio::time::timeout(CALL_BOUND, client.resolve_mutation(operation)).await;
	let took = asked.elapsed();
	match resolved {
		Ok(Ok(ResolvedOperationOutcome::Mutation(outcome))) => {
			assert!(took < LOOKUP_BOUND, "{outcome:?} took {took:?}");
			(outcome, took)
		}
		other => panic!("no outcome for the operation after {took:?}: {other:?}"),
	}
}

fn assert_committed(outcome: &MutationOutcomeResponse, operation: QueryId, when: &str) {
	assert_eq!(outcome.operation_query_id, operation, "{when}");
	assert_eq!(
		(outcome.resolution, outcome.commit_knowledge),
		(
			MutationResolution::Present,
			MutationCommitKnowledge::Committed
		),
		"{when}: {outcome:?}"
	);
}

/// A caller sends an INSERT and never sees its answer. The row is witnessed, and then the
/// leader is killed and stays down. The operation's original ID must still resolve as
/// committed, before anything is replayed. A retry of the same ID then adds no row, and an
/// operation that never existed is not reported as known to be absent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "spawns five daemons; run with NILKET_E2E_BIN under an external owner"]
async fn a_committed_insert_with_a_lost_answer_resolves_while_its_leader_is_down() {
	let deadline = Instant::now() + SCENARIO_BOUND;
	// These Torons run one statement at a time and refuse a second one, so the row is
	// witnessed through another Toron than the one that runs the INSERT.
	let workers = [Uuid::new_v4(), Uuid::new_v4()];
	let mut cluster = LiveCluster::form_wendelon("leader-loss", &[1], &workers, deadline);
	cluster.create_tenant(1);
	cluster.start_toron("main", workers[0], 1, deadline);
	cluster.start_toron("witness", workers[1], 1, deadline);
	let caller = cluster.toron_client("main", 1);
	let writer = cluster.toron_client("main", 1);
	let reader = cluster.toron_client("witness", 1);
	tokio::time::timeout(CALL_BOUND, writer.execute(CREATE))
		.await
		.expect("the CREATE TABLE ends within its bound")
		.expect("the CREATE TABLE succeeds");
	assert_eq!(payments(&reader).await, []);
	cluster.log_phase("table-created");

	// The answer is lost: nothing below depends on it, and it is only read to say why a run
	// is incomplete.
	let operation = QueryId::new();
	let unread = tokio::spawn(async move {
		writer
			.execute_with_query_id(operation, INSERT, TIMEZONE)
			.await
	});
	let committed = [(1, "once".to_owned())];
	let by = Instant::now() + CALL_BOUND;
	loop {
		let rows = payments(&reader).await;
		let late = Instant::now() >= by;
		if rows == committed && !late {
			break;
		}
		assert!(
			rows.is_empty() || rows == committed,
			"no other row: {rows:?}"
		);
		// Without the witness in time the operation's outcome is uncertain, and nothing below
		// would mean anything.
		if late {
			let answer = match unread.is_finished() {
				true => format!("{:?}", unread.await),
				false => "none yet".to_owned(),
			};
			panic!("INCOMPLETE: the row was not witnessed in time; the INSERT's answer: {answer}");
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	unread.abort();
	cluster.log_phase("row-witnessed");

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

	let still_down = |cluster: &mut LiveCluster, when: &str| {
		assert!(
			!cluster.wendelon_procs.contains_key(&victim),
			"{when}: the killed leader is down"
		);
		assert_eq!(cluster.check_unexpected_exit(&[victim]), None, "{when}");
	};
	let (outcome, took) = outcome_of(&caller, operation).await;
	still_down(&mut cluster, "when the outcome was resolved");
	assert_committed(&outcome, operation, "before any replay");
	cluster.log_phase(&format!("resolved-in-{}-ms", took.as_millis()));
	// The caller's Toron may have been told of another node by the INSERT's answer. The
	// witness has only read, so the leader it knows is the one it found when it connected.
	let (outcome, took) = outcome_of(&reader, operation).await;
	still_down(&mut cluster, "when the witness resolved the outcome");
	assert_committed(
		&outcome,
		operation,
		"through the witness, before any replay",
	);
	cluster.log_phase(&format!("witness-resolved-in-{}-ms", took.as_millis()));
	// Read after each Toron resolved the outcome, and so learned the new leader. One that
	// has not may wait for the dead one, which wendelon ADR 0155 does not cover.
	assert_eq!(payments(&caller).await, committed);
	assert_eq!(payments(&reader).await, committed);

	// The one supported retry: the same ID and the same statement.
	tokio::time::timeout(
		CALL_BOUND,
		caller.execute_with_query_id(operation, INSERT, TIMEZONE),
	)
	.await
	.expect("the retry ends within its bound")
	.expect("the retry is answered");
	assert_eq!(payments(&caller).await, committed, "the retry added no row");
	assert_eq!(payments(&reader).await, committed, "the retry added no row");
	let (outcome, took) = outcome_of(&caller, operation).await;
	assert_committed(&outcome, operation, "after the retry");
	still_down(&mut cluster, "after the retry");
	cluster.log_phase(&format!("retried-and-resolved-in-{}-ms", took.as_millis()));

	// The dead member may hold the outcome of any operation, so nobody can say that this one
	// never happened. The lookup must fail for that reason, and name that member: a Toron that
	// cannot be reached, or another lookup that fails, would be an error too.
	let asked = Instant::now();
	let absent = tokio::time::timeout(CALL_BOUND, caller.resolve_mutation(QueryId::new()))
		.await
		.expect("the lookup ends within its bound");
	let silent = format!("mutation outcome resolve exceeded its budget at node {victim}");
	match &absent {
		Err(ClientError::Remote {
			code: SqlErrorCode::StorageError,
			message,
		}) if message.contains("resolve mutation outcome:") && message.contains(&silent) => {
			cluster.log_phase(&format!("absent-refused-because: {message}"));
		}
		other => panic!("not refused for the silent node {victim}: {other:?}"),
	}
	assert!(asked.elapsed() < LOOKUP_BOUND, "{:?}", asked.elapsed());
	still_down(&mut cluster, "after the absent operation");
	cluster.log_phase(&format!(
		"absent-refused-in-{}-ms",
		asked.elapsed().as_millis()
	));

	drop((caller, reader));
	cluster.stop_all_gracefully();
	cluster.log_phase("stopped");
}
