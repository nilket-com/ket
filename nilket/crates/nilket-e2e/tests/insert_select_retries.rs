//! Toron ADR 0634: an INSERT ... SELECT sent again under its operation id, over three real
//! `nilket wendelon` daemons under ParentDecisions and three `nilket toron`s.
//!
//! The live test is `#[ignore]`d. It needs `NILKET_E2E_BIN=/path/to/nilket`. Run it alone.

#[allow(dead_code, reason = "other acceptance tests use the rest")]
mod parent_decisions_e2e {
	pub mod cluster;
	pub mod config;
	pub mod digest;
	pub mod pki;
	pub mod process;
}

use std::time::{Duration, Instant};

use arrow::array::{Array, Int64Array};
use parent_decisions_e2e::{cluster::LiveCluster, digest::decode_query_result};
use toron_client::{
	ClientError, MutationCommitKnowledge, MutationResolution, QueryId, QueryResult,
	ResolvedOperationOutcome, SqlErrorCode, ToronClient,
};
use uuid::Uuid;

/// `archive` has no key, so a second commit of the statement would be a second set of rows.
const ARCHIVE: &str = "INSERT INTO archive SELECT id, n FROM queue";
/// `ledger` has a key, so the order of the rows read does not reach the write's digest.
const LEDGER: &str = "INSERT INTO ledger SELECT id, n FROM queue";

fn start(label: &'static str) -> (LiveCluster, [ToronClient; 3]) {
	let deadline = Instant::now() + Duration::from_secs(300);
	let workers = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
	let mut cluster = LiveCluster::form_with_size(label, &[1], &workers, deadline, true, 3);
	cluster.create_tenant(1);
	let names = ["a", "b", "witness"];
	for (name, id) in names.into_iter().zip(workers) {
		cluster.start_toron(name, id, 1, deadline);
	}
	let clients = names.map(|name| cluster.toron_client(name, 1));
	(cluster, clients)
}

async fn send(client: &ToronClient, id: QueryId, sql: &str) -> Result<QueryResult, ClientError> {
	let result = client.execute_with_query_id(id, sql, "UTC").await;
	eprintln!(
		"ADR0634 {id:?} {sql}: {:?}",
		result.as_ref().map(|answer| answer.row_count)
	);
	result
}

async fn commit(client: &ToronClient, sql: &str) -> u64 {
	send(client, QueryId::new(), sql)
		.await
		.expect("an uncontested statement")
		.row_count
}

/// The first column of every row of the answer.
async fn read(client: &ToronClient, sql: &str) -> Vec<i64> {
	let result = client.execute(sql).await.expect("a verification read");
	let (_, batches) = decode_query_result(&result);
	let mut out = Vec::new();
	for batch in batches {
		let column = batch
			.column(0)
			.as_any()
			.downcast_ref::<Int64Array>()
			.unwrap();
		assert_eq!(column.null_count(), 0);
		out.extend_from_slice(column.values());
	}
	out.sort_unstable();
	out
}

/// What is wrong with the answer to a statement that was applied and is sent again after its
/// source changed, or `None` when it says that the operation is recorded as applied.
fn not_told_applied(answer: &Result<QueryResult, ClientError>) -> Option<String> {
	match answer {
		Err(ClientError::Remote {
			code: SqlErrorCode::OperationRecorded,
			message,
		}) if message.contains("applied") => None,
		Ok(answer) => Some(format!("answered OK with {} rows", answer.row_count)),
		Err(error) => Some(format!("answered {error:?}")),
	}
}

async fn committed(client: &ToronClient, id: QueryId, when: &str) {
	let ResolvedOperationOutcome::Mutation(record) = client.resolve_mutation(id).await.unwrap()
	else {
		panic!("{when}: not a mutation's outcome")
	};
	assert_eq!(
		(record.resolution, record.commit_knowledge),
		(
			MutationResolution::Present,
			MutationCommitKnowledge::Committed
		),
		"{when}: {record:?}"
	);
}

/// A statement is applied. Its source then changes, and the caller sends the same id again, as
/// one does who never saw the first answer. The second send must not say that nothing was
/// written, and must say what is recorded. Every case runs, and the test fails at its end with
/// all that was wrong, so that one run shows each of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "three real Wendelons and three Torons"]
async fn an_applied_insert_select_sent_again_is_answered_from_its_record() {
	let (mut cluster, [a, b, witness]) = start("insert-select-retries");
	for create in [
		"CREATE TABLE queue (id BIGINT NOT NULL PRIMARY KEY, n BIGINT NOT NULL)",
		"CREATE TABLE archive (id BIGINT NOT NULL, n BIGINT NOT NULL)",
		"CREATE TABLE ledger (id BIGINT NOT NULL PRIMARY KEY, n BIGINT NOT NULL)",
	] {
		a.execute(create).await.unwrap();
	}
	assert_eq!(
		commit(&a, "INSERT INTO queue (id,n) VALUES (1,10),(2,20),(3,30)").await,
		3
	);
	let mut wrong = Vec::new();

	// The same rows read again: a duplicate, answered OK with its count. Today and after.
	let keyed = QueryId::new();
	assert_eq!(send(&a, keyed, LEDGER).await.unwrap().row_count, 3);
	match send(&b, keyed, LEDGER).await {
		Ok(answer) if answer.row_count == 3 => {}
		other => wrong.push(format!(
			"unchanged source: {:?}",
			other.map(|answer| answer.row_count)
		)),
	}
	assert_eq!(read(&witness, "SELECT id FROM ledger").await, [1, 2, 3]);

	let archived = QueryId::new();
	assert_eq!(send(&a, archived, ARCHIVE).await.unwrap().row_count, 3);
	committed(&witness, archived, "after the first send").await;

	// One more row in the source: the second send reads another payload.
	assert_eq!(
		commit(&b, "INSERT INTO queue (id,n) VALUES (4,40)").await,
		1
	);
	if let Some(answer) = not_told_applied(&send(&b, archived, ARCHIVE).await) {
		wrong.push(format!("a row added to the source: {answer}"));
	}
	assert_eq!(
		read(&witness, "SELECT id FROM archive").await,
		[1, 2, 3],
		"the first send's rows, once"
	);

	// The source emptied: the second send reads nothing.
	assert_eq!(commit(&b, "DELETE FROM queue WHERE id > 0").await, 4);
	assert!(read(&witness, "SELECT id FROM queue").await.is_empty());
	if let Some(answer) = not_told_applied(&send(&a, archived, ARCHIVE).await) {
		wrong.push(format!("the source emptied: {answer}"));
	}
	assert_eq!(
		read(&witness, "SELECT id FROM archive").await,
		[1, 2, 3],
		"the first send's rows, once"
	);
	committed(&witness, archived, "after both retries").await;

	// A statement that was never sent before, over the empty source: 0 rows, and true.
	match send(&a, QueryId::new(), ARCHIVE).await {
		Ok(answer) if answer.row_count == 0 => {}
		other => wrong.push(format!(
			"a first send over an empty source: {:?}",
			other.map(|answer| answer.row_count)
		)),
	}

	assert_eq!(cluster.check_unexpected_exit(&[]), None);
	cluster.assert_all_pd_markers("after the retries");
	cluster.stop_all_gracefully();
	assert!(wrong.is_empty(), "{wrong:#?}");
}
