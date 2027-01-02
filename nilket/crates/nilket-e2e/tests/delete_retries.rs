//! Toron ADR 0637: a DELETE sent again under its operation id, over three real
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

const LOW: &str = "DELETE FROM queue WHERE id <= 2";
const THIRD: &str = "DELETE FROM queue WHERE id = 3 RETURNING n";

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
		"ADR0637 {id:?} {sql}: {:?}",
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

/// The first column of every row of an answer.
fn first_column(result: &QueryResult) -> Vec<i64> {
	let (_, batches) = decode_query_result(result);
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

async fn read(client: &ToronClient, sql: &str) -> Vec<i64> {
	first_column(&client.execute(sql).await.expect("a verification read"))
}

/// What is wrong with the answer to a DELETE that was applied and is sent again, or `None`
/// when it says that the operation is recorded as applied.
fn not_told_applied(answer: &Result<QueryResult, ClientError>) -> Option<String> {
	match answer {
		Err(ClientError::Remote {
			code: SqlErrorCode::OperationRecorded,
			message,
		}) if message.contains("applied") => None,
		Ok(answer) => Some(format!(
			"answered OK with {} rows: {:?}",
			answer.row_count,
			first_column(answer)
		)),
		Err(error) => Some(format!("answered {error:?}")),
	}
}

/// The three counts of the recorded delete: deleted, already deleted, not found.
async fn committed(client: &ToronClient, id: QueryId, when: &str) -> Option<[u32; 3]> {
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
	record.delete_counts
}

/// A DELETE is applied. The caller sends the same id again, as one does who never saw the first
/// answer. The rows it deleted are gone, so the later send reads none, or others, or rows that
/// were written again. It must not say that nothing was deleted, and must not return a row
/// that it did not delete. Every case runs, and the test fails at its end with all that was
/// wrong, so that one run shows each of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "three real Wendelons and three Torons"]
async fn an_applied_delete_sent_again_is_answered_from_its_record() {
	let (mut cluster, [a, b, witness]) = start("delete-retries");
	a.execute("CREATE TABLE queue (id BIGINT NOT NULL PRIMARY KEY, n BIGINT NOT NULL)")
		.await
		.unwrap();
	assert_eq!(
		commit(
			&a,
			"INSERT INTO queue (id,n) VALUES (1,10),(2,20),(3,30),(4,40)"
		)
		.await,
		4
	);
	let mut wrong = Vec::new();

	let low = QueryId::new();
	assert_eq!(send(&a, low, LOW).await.unwrap().row_count, 2);
	assert_eq!(read(&witness, "SELECT id FROM queue").await, [3, 4]);
	let counts = committed(&witness, low, "after the first send").await;
	assert_eq!(counts, Some([2, 0, 0]), "the first send's counts");

	// DC-365: the rows are gone, the later send finds no candidate.
	if let Some(answer) = not_told_applied(&send(&b, low, LOW).await) {
		wrong.push(format!("no candidate: {answer}"));
	}

	// One of the ids is written again: the later send names other rows than the first.
	assert_eq!(
		commit(&b, "INSERT INTO queue (id,n) VALUES (1,11)").await,
		1
	);
	if let Some(answer) = not_told_applied(&send(&a, low, LOW).await) {
		wrong.push(format!("other rows: {answer}"));
	}
	assert_eq!(
		read(&witness, "SELECT n FROM queue WHERE id = 1").await,
		[11],
		"the row written after the delete is not deleted by its later send"
	);

	// Both ids are there again: the same rows, so the record's counts are answered. Today
	// and after; and nothing is deleted a second time.
	assert_eq!(
		commit(&b, "INSERT INTO queue (id,n) VALUES (2,21)").await,
		1
	);
	match send(&a, low, LOW).await {
		Ok(answer) if answer.row_count == 2 => {}
		other => wrong.push(format!(
			"the same rows: {:?}",
			other.map(|answer| answer.row_count)
		)),
	}
	assert_eq!(read(&witness, "SELECT id FROM queue").await, [1, 2, 3, 4]);
	assert_eq!(
		committed(&witness, low, "after the retries").await,
		counts,
		"the record is the first send's"
	);

	// With RETURNING: the row is written again with another value, and the later send must
	// not return that value as deleted.
	let third = QueryId::new();
	let deleted = send(&a, third, THIRD).await.unwrap();
	assert_eq!(first_column(&deleted), [30]);
	assert_eq!(
		commit(&b, "INSERT INTO queue (id,n) VALUES (3,31)").await,
		1
	);
	if let Some(answer) = not_told_applied(&send(&b, third, THIRD).await) {
		wrong.push(format!("RETURNING, the same id written again: {answer}"));
	}
	assert_eq!(
		read(&witness, "SELECT n FROM queue WHERE id = 3").await,
		[31],
		"the row that was not deleted is still there"
	);

	// A statement that was never sent before and matches nothing: 0 deleted, and true.
	match send(&a, QueryId::new(), "DELETE FROM queue WHERE id > 100").await {
		Ok(answer) if answer.row_count == 0 => {}
		other => wrong.push(format!(
			"a first send that matches nothing: {:?}",
			other.map(|answer| answer.row_count)
		)),
	}

	assert_eq!(cluster.check_unexpected_exit(&[]), None);
	cluster.assert_all_pd_markers("after the retries");
	cluster.stop_all_gracefully();
	assert!(wrong.is_empty(), "{wrong:#?}");
}
