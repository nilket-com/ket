//! Toron ADR 0632. Run each ignored test alone with NILKET_E2E_BIN pointing to
//! the matching daemon. No statement is repeated after an ambiguous answer.
#[allow(dead_code, reason = "other acceptance tests use the rest")]
mod parent_decisions_e2e {
	pub mod cluster;
	pub mod config;
	pub mod digest;
	pub mod pki;
	pub mod process;
}
use arrow::array::{Array, Int64Array};
use parent_decisions_e2e::{cluster::LiveCluster, digest::decode_query_result};
use std::{
	collections::HashSet,
	time::{Duration, Instant},
};
use toron_client::{
	ClientError, MutationCommitKnowledge as Knowledge, MutationRefusalCause as Cause,
	MutationResolution, QueryId, QueryResult, ResolvedOperationOutcome, SqlErrorCode, ToronClient,
};
use uuid::Uuid;

#[derive(Clone)]
struct Session {
	client: ToronClient,
	case: &'static str,
	name: &'static str,
	sequence: std::sync::Arc<std::sync::atomic::AtomicU64>,
}
impl std::ops::Deref for Session {
	type Target = ToronClient;
	fn deref(&self) -> &ToronClient {
		&self.client
	}
}

fn start(label: &'static str, pd: bool) -> (LiveCluster, [Session; 3]) {
	start_sized(label, pd, 3)
}
fn start_sized(label: &'static str, pd: bool, count: usize) -> (LiveCluster, [Session; 3]) {
	let deadline = Instant::now() + Duration::from_secs(300);
	let workers = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
	let mut cluster = LiveCluster::form_with_size(label, &[1], &workers, deadline, pd, count);
	cluster.create_tenant(1);
	let names = ["a", "b", "witness"];
	for (name, id) in names.into_iter().zip(workers) {
		cluster.start_toron(name, id, 1, deadline);
	}
	let clients = names.map(|name| Session {
		client: cluster.toron_client(name, 1),
		case: label,
		name,
		sequence: Default::default(),
	});
	(cluster, clients)
}

fn finish(mut cluster: LiveCluster, pd: bool) {
	assert_eq!(cluster.check_unexpected_exit(&[]), None);
	if pd {
		cluster.assert_all_pd_markers("after updates");
	} else {
		cluster.assert_today();
	}
	cluster.stop_all_gracefully();
}

fn values(result: &QueryResult) -> Vec<i64> {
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
	assert_eq!(out.len() as u64, result.row_count);
	out
}

async fn read(client: &Session, sql: &str) -> Vec<i64> {
	let result = client.execute(sql).await.expect("verification read");
	values(&result)
}

async fn value(client: &Session, id: i64) -> i64 {
	let result = read(client, &format!("SELECT n FROM tally WHERE id = {id}")).await;
	assert_eq!(result.len(), 1);
	result[0]
}

async fn setup(a: &Session) {
	a.execute("CREATE TABLE tally (id BIGINT NOT NULL PRIMARY KEY, n BIGINT NOT NULL)")
		.await
		.unwrap();
	commit(
		a,
		"INSERT INTO tally (id,n) VALUES (1,0),(2,0),(3,0),(4,0),(5,1)",
	)
	.await;
}

async fn dispatch(c: &Session, q: QueryId, sql: &str) -> Result<QueryResult, ClientError> {
	let seq = c
		.sequence
		.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	let tag = format!("case={} session={} seq={seq} id={q:?}", c.case, c.name);
	let start = Instant::now();
	eprintln!(
		"SUBMIT {tag} {start:?} {}",
		sql.chars().take(128).collect::<String>()
	);
	let result = c.execute_with_query_id(q, sql, "UTC").await;
	let end = Instant::now();
	let outcome = result
		.as_ref()
		.map(|r| (r.row_count, sql.contains("RETURNING n").then(|| values(r))));
	eprintln!("RESULT {tag} {end:?} {outcome:?}");
	result
}

async fn commit(c: &Session, sql: &str) -> QueryResult {
	dispatch(c, QueryId::new(), sql)
		.await
		.expect("uncontested mutation")
}

fn conflict(error: &ClientError) -> Option<Cause> {
	let ClientError::Remote {
		code: SqlErrorCode::WriteConflict,
		message,
	} = error
	else {
		return None;
	};
	assert!(message.contains("new operation id"));
	if message.contains("P1:") {
		Some(Cause::NewerVersion)
	} else if message.contains("P2:") {
		Some(Cause::RowChanged)
	} else if message.contains("expired cut:") {
		Some(Cause::CutExpired)
	} else if message.contains("place lost:") {
		Some(Cause::PlaceLost)
	} else {
		panic!("missing cause {message}")
	}
}

async fn verify_conflict(w: &Session, q: QueryId, cause: Cause) {
	let ResolvedOperationOutcome::Mutation(record) = w.resolve_mutation(q).await.unwrap() else {
		panic!("wrong operation")
	};
	assert_eq!(record.operation_query_id, q);
	assert_eq!(record.resolution, MutationResolution::Present);
	assert_eq!(record.commit_knowledge, Knowledge::KnownNotCommitted);
	assert_eq!(record.refusal_cause, Some(cause));
	assert_eq!(record.delete_counts, None);
}

async fn recorded(c: &Session, q: QueryId, sql: &str, state: &str) {
	let error = dispatch(c, q, sql).await.unwrap_err();
	assert!(
		matches!(&error,ClientError::Remote{code:SqlErrorCode::OperationRecorded,message}
        if message.contains(state) && !message.contains("new operation id")),
		"{error:?}"
	);
}

#[derive(Debug)]
struct Attempt {
	id: QueryId,
	start: Instant,
	end: Instant,
	result: Result<i64, Cause>,
}

/// Refusals in this steady-state race need a concurrent successful write.
/// The failover ledger has separate rules and never calls this check.
fn check_steady_state_refusals(left: &[Attempt], right: &[Attempt]) -> Result<(), &'static str> {
	for (own, other) in [(left, right), (right, left)] {
		if own.iter().any(|a| a.end < a.start) {
			return Err("invalid attempt interval");
		}
		let last_other_result = other.iter().map(|a| a.end).max();
		for refused in own.iter().filter(|a| a.result.is_err()) {
			if last_other_result.is_some_and(|last| refused.start > last) {
				return Err("refusal after the other session's last result");
			}
			if !other
				.iter()
				.any(|a| a.result.is_ok() && a.start < refused.end && refused.start < a.end)
			{
				return Err("refusal without an overlapping successful attempt");
			}
		}
	}
	Ok(())
}

#[test]
fn steady_state_refusals_need_a_successful_overlap_and_cannot_start_after_the_peer_finishes() {
	let origin = Instant::now();
	let attempt = |start, end, result| Attempt {
		id: QueryId::new(),
		start: origin + Duration::from_millis(start),
		end: origin + Duration::from_millis(end),
		result,
	};
	let valid_left = [attempt(1, 3, Err(Cause::RowChanged)), attempt(5, 7, Ok(2))];
	let valid_right = [
		attempt(2, 4, Ok(1)),
		attempt(5, 6, Err(Cause::NewerVersion)),
		attempt(8, 9, Ok(3)),
	];
	assert_eq!(
		check_steady_state_refusals(&valid_left, &valid_right),
		Ok(())
	);
	let unexplained = [attempt(4, 5, Err(Cause::RowChanged))];
	let separated_successes = [attempt(1, 3, Ok(1)), attempt(7, 9, Ok(2))];
	assert_eq!(
		check_steady_state_refusals(&unexplained, &separated_successes),
		Err("refusal without an overlapping successful attempt")
	);
	let late = [attempt(10, 11, Err(Cause::RowChanged))];
	assert_eq!(
		check_steady_state_refusals(&late, &separated_successes),
		Err("refusal after the other session's last result")
	);
	let adjacent = [attempt(3, 4, Err(Cause::RowChanged))];
	assert_eq!(
		check_steady_state_refusals(&adjacent, &separated_successes),
		Err("refusal without an overlapping successful attempt")
	);
}

async fn increments(c: &Session, key: i64, session: u32, pd: bool) -> Vec<Attempt> {
	let sql = format!("UPDATE tally SET n = n + 1 WHERE id = {key} RETURNING n");
	let mut attempts = Vec::new();
	let mut longest_losing_run = 0;
	for turn in 0..100 {
		if key == 3 && session == 1 {
			tokio::time::sleep(Duration::from_millis(turn * 37 % 101)).await;
		}
		for retry in 0..300 {
			if retry > 0 {
				let entropy = Uuid::new_v4().as_u128() as u64;
				tokio::time::sleep(Duration::from_millis(20 + entropy % (200 + 40 * retry))).await;
			}
			let id = QueryId::new();
			eprintln!("INCREMENT {id:?} session={session} key={key} turn={turn} retry={retry}");
			let start = Instant::now();
			let answer = dispatch(c, id, &sql).await;
			let end = Instant::now();
			let result = match answer {
				Ok(done) => {
					assert_eq!(done.row_count, 1);
					Ok(values(&done)[0])
				}
				Err(e) => match conflict(&e) {
					Some(cause @ (Cause::NewerVersion | Cause::RowChanged)) if pd => Err(cause),
					_ => panic!("no retry for {id:?}: {e:?}"),
				},
			};
			attempts.push(Attempt {
				id,
				start,
				end,
				result,
			});
			if result.is_ok() {
				break;
			}
			longest_losing_run = longest_losing_run.max(retry + 1);
			eprintln!(
				"LOSING_RUN session={session} turn={turn} current={} longest={longest_losing_run}",
				retry + 1
			);
			assert!(retry < 299, "endless retry loop {session} {turn}");
		}
	}
	eprintln!("LONGEST_LOSING_RUN session={session} key={key} longest={longest_losing_run}");
	assert_eq!(attempts.iter().filter(|r| r.result.is_ok()).count(), 100);
	attempts
}

async fn race([a, b, w]: &[Session; 3], key: i64, pd: bool) {
	let (left, right) = tokio::join!(increments(a, key, 0, pd), increments(b, key, 1, pd));
	check_steady_state_refusals(&left, &right)
		.expect("steady-state refusals need a concurrent success");
	eprintln!(
		"REFUSAL_OVERLAP_PASS pd={pd} key={key} left={} right={}",
		left.len(),
		right.len()
	);
	let all: Vec<_> = left.iter().chain(&right).collect();
	assert_eq!(
		all.iter().map(|x| x.id).collect::<HashSet<_>>().len(),
		all.len()
	);
	let mut returned: Vec<_> = all.iter().filter_map(|x| x.result.ok()).collect();
	returned.sort_unstable();
	let stored = value(w, key).await;
	assert_eq!(returned.len(), 200);
	let conflicts = all.iter().filter(|x| x.result.is_err()).count();
	assert_eq!(all.len(), 200 + conflicts);
	eprintln!("TALLY pd={pd} key={key} commits=200 conflicts={conflicts} stored={stored}");
	if !pd {
		assert_eq!(conflicts, 0);
		assert!(
			stored < 200,
			"Today control did not demonstrate a lost update"
		);
		return;
	}
	if key == 2 {
		assert!(conflicts > 0, "the fast race must observe contention");
	}
	assert_eq!(stored, 200);
	assert_eq!(returned, (1..=200).collect::<Vec<_>>());
	for e in &all {
		for l in &all {
			if let (Ok(x), Ok(y)) = (e.result, l.result) {
				assert!(e.end >= l.start || x < y, "{e:?} before {l:?}");
			}
		}
	}
	for session in [&left, &right] {
		for (qid, cause) in session
			.iter()
			.filter_map(|x| x.result.err().map(|cause| (x.id, cause)))
			.take(5)
		{
			verify_conflict(w, qid, cause).await;
		}
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "three real Wendelons and three Torons"]
async fn two_sessions_store_all_two_hundred_acknowledged_increments() {
	let (cluster, clients) = start("update-conflicts", true);
	let [a, b, w] = &clients;
	setup(a).await;
	for n in 1..=40 {
		let out = commit(
			if n % 2 == 1 { a } else { b },
			"UPDATE tally SET n = n + 1 WHERE id = 1 RETURNING n",
		)
		.await;
		assert_eq!(values(&out), [n]);
	}
	assert_eq!(value(w, 1).await, 40);
	race(&clients, 2, true).await;
	race(&clients, 3, true).await;
	finish(cluster, true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "negative control under Today"]
async fn today_can_still_acknowledge_two_increments_over_one_value() {
	// RF3 Today formation migrations cannot finish on followers. Compare both
	// authorities at RF1 and retain the independent RF3 ParentDecisions cases.
	for (pd, label) in [(false, "update-today-rf1"), (true, "update-pd-rf1")] {
		let (cluster, clients) = start_sized(label, pd, 1);
		setup(&clients[0]).await;
		race(&clients, 2, pd).await;
		finish(cluster, pd);
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "real pre-scan and post-scan operation barriers"]
async fn repeated_operation_is_recorded_but_a_true_zero_row_execution_leaves_no_record() {
	let (cluster, [a, b, w]) = start("update-replay", true);
	setup(&a).await;
	let q = QueryId::new();
	let first = "UPDATE tally SET n = 1 WHERE id = 4 AND n = 0";
	assert_eq!(dispatch(&a, q, first).await.unwrap().row_count, 1);
	recorded(&b, q, first, "applied").await;
	assert_eq!(value(&w, 4).await, 1);
	let q = QueryId::new();
	let second = "UPDATE tally SET n = 2 WHERE id = 5 AND n = 0";
	assert_eq!(dispatch(&a, q, second).await.unwrap().row_count, 0);
	assert_eq!(
		commit(&b, "UPDATE tally SET n = 0 WHERE id = 5")
			.await
			.row_count,
		1
	);
	assert_eq!(dispatch(&a, q, second).await.unwrap().row_count, 1);
	assert_eq!(value(&w, 5).await, 2);
	finish(cluster, true);
}

fn insert_range(start: i64, count: i64, n: i64) -> String {
	let rows = (start..start + count)
		.map(|key| format!("({key},{n})"))
		.collect::<Vec<_>>();
	format!("INSERT INTO tally (id,n) VALUES {}", rows.join(","))
}

async fn compete(c: &Session, w: &Session, sql: &str, delay: u64) -> Result<QueryResult, Cause> {
	tokio::time::sleep(Duration::from_millis(delay)).await;
	let q = QueryId::new();
	match dispatch(c, q, sql).await {
		Ok(answer) => Ok(answer),
		Err(error) => {
			let cause = conflict(&error).unwrap_or_else(|| panic!("unexpected {error}"));
			assert_ne!(cause, Cause::CutExpired);
			verify_conflict(w, q, cause).await;
			Err(cause)
		}
	}
}

async fn read_key(w: &Session, id: i64) -> Option<i64> {
	let v = read(w, &format!("SELECT n FROM tally WHERE id = {id}")).await;
	assert!(v.len() <= 1);
	v.first().copied()
}
fn increment(id: i64) -> String {
	format!("UPDATE tally SET n = n + 1 WHERE id = {id} RETURNING n")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "real overlapping deletes and replacements"]
async fn updates_cannot_resurrect_deleted_rows_or_overwrite_a_replacement() {
	let (cluster, [a, b, w]) = start("update-delete", true);
	setup(&a).await;
	commit(&a, &insert_range(10, 80, 0)).await;
	let mut refused = 0;
	for id in 10..90 {
		let update = increment(id);
		let delete = format!("DELETE FROM tally WHERE id = {id}");
		let (u, d) = tokio::join!(
			compete(
				&a,
				&w,
				&update,
				if id % 2 == 0 {
					(id as u64 % 10) * 30
				} else {
					0
				}
			),
			compete(
				&b,
				&w,
				&delete,
				if id % 2 == 0 {
					0
				} else {
					(id as u64 % 10) * 30
				}
			)
		);
		let state = read_key(&w, id).await;
		match (u, d) {
			(Ok(r), Ok(d)) => {
				assert_eq!(d.row_count, 1);
				assert!(matches!(values(&r).as_slice(), [] | [1]));
				assert_eq!(state, None);
			}
			(Ok(r), Err(Cause::NewerVersion)) => {
				assert_eq!(values(&r), [1]);
				assert_eq!(state, Some(1));
			}
			(Err(_), Ok(d)) => {
				assert_eq!(d.row_count, 1);
				assert_eq!(state, None);
				refused += 1;
			}
			other => panic!("illegal delete race {other:?}"),
		}
		if id == 49 && refused > 0 {
			break;
		}
	}
	assert!(refused > 0);
	commit(&a, &insert_range(100, 30, 10)).await;
	for id in 100..130 {
		let replacement = if id < 120 { 1000 } else { 10 };
		let update = increment(id);
		let replace = async {
			let removed = commit(&b, &format!("DELETE FROM tally WHERE id = {id}")).await;
			assert_eq!(removed.row_count, 1);
			assert_eq!(
				commit(&b, &insert_range(id, 1, replacement))
					.await
					.row_count,
				1
			);
		};
		let (u, ()) = tokio::join!(compete(&a, &w, &update, 0), replace);
		let stored = value(&w, id).await;
		match u.map(|r| values(&r)) {
			Err(_) => assert_eq!(stored, replacement),
			Ok(rows) => match rows.as_slice() {
				[] => assert_eq!(stored, replacement),
				[11] if replacement == 10 => assert!(matches!(stored, 10 | 11)),
				[11] => assert_eq!(stored, 1000),
				[1001] if replacement == 1000 => assert_eq!(stored, 1001),
				_ => panic!("illegal replacement race {id} {rows:?} {stored}"),
			},
		}
	}
	finish(cluster, true);
}

async fn insert_race([a, b, w]: &[Session; 3], id: i64, insert: &str, count: u64) -> (bool, bool) {
	let update = increment(id);
	let (u, i) = tokio::join!(compete(a, w, &update, 0), compete(b, w, insert, 0));
	let stored = value(w, id).await;
	if let Ok(r) = &i {
		assert_eq!(r.row_count, count);
	}
	let status = (u.is_err() || i.is_err(), i.is_ok());
	match (u.map(|r| values(&r)), i) {
		(Ok(rows), Ok(_)) if rows == [11] => assert_eq!(stored, 500),
		(Ok(rows), Ok(_)) if rows == [501] => assert_eq!(stored, 501),
		(Err(_), Ok(_)) => assert_eq!(stored, 500),
		(Ok(rows), Err(Cause::NewerVersion)) if rows == [11] => assert_eq!(stored, 11),
		other => panic!("illegal insert race {other:?} stored {stored}"),
	}
	status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "real same-key and wide insert controls"]
async fn overlapping_insert_is_atomic_and_disjoint_writes_do_not_conflict() {
	let (cluster, clients) = start("update-insert", true);
	let [a, b, w] = &clients;
	setup(a).await;
	commit(a, &insert_range(200, 40, 10)).await;
	let mut conflicts = 0;
	for id in 200..240 {
		conflicts += usize::from(
			insert_race(&clients, id, &insert_range(id, 1, 500), 1)
				.await
				.0,
		);
	}
	assert!(conflicts > 0);
	commit(a, &insert_range(5000, 20, 0)).await;
	let updates = async {
		for key in 5000..5020 {
			assert_eq!(values(&commit(a, &increment(key)).await), [1]);
		}
	};
	let sql = insert_range(10000, 1024, 700);
	let ((), insert) = tokio::join!(updates, commit(b, &sql));
	assert_eq!(insert.row_count, 1024);
	assert_eq!(
		read(w, "SELECT n FROM tally WHERE id >= 5000 AND id < 5020").await,
		vec![1; 20]
	);
	assert_eq!(
		read(w, "SELECT n FROM tally WHERE id >= 10000 AND id < 11024").await,
		vec![700; 1024]
	);
	commit(a, &insert_range(9999, 1, 10)).await;
	let wide = insert_range(20000, 500, 777) + ",(9999,500)";
	let (_, applied) = insert_race(&clients, 9999, &wide, 501).await;
	assert_eq!(
		read(w, "SELECT n FROM tally WHERE id >= 20000 AND id < 20500").await,
		vec![777; if applied { 500 } else { 0 }]
	);
	finish(cluster, true);
}

#[path = "update_conflicts_support/leadership.rs"]
mod leadership;

/// SQL has no ALTER. Use the same tenant's storage connection to put a real
/// schema change strictly between the fence and the conditional write.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live descriptor change between the fence and Reserve"]
async fn changed_descriptor_refuses_stale_write_and_leaves_the_sql_id_free() {
	use arrow::{
		datatypes::{DataType, Field, Schema},
		record_batch::RecordBatch,
	};
	use std::sync::Arc;
	use wendelon::schema::{ClientWriteId, MutationCommitKnowledge, TenantId, WriteStatus};
	use wendelon_client::{
		SchemaGeneration, SchemaIntentId, TableSchemaDescriptor, TableSchemaUpdateRequest,
		UpdateFenceOutcome::Fresh, WriteOptions, WriteRefusal,
	};
	let (mut cluster, [a, b, w]) = start("update-descriptor", true);
	setup(&a).await;
	let leader = cluster.wait_agreed_leader(
		&parent_decisions_e2e::pki::NODES,
		None,
		&[],
		Instant::now() + Duration::from_secs(90),
		"descriptor leader",
	);
	let storage = cluster.wendelon_client_storage(leader, 1).await;
	storage.refresh_topology().await.unwrap();
	let tenant = TenantId::new(1);
	let old = storage
		.list_table_schema_descriptors(tenant)
		.await
		.unwrap()
		.into_iter()
		.find(|d| d.table_name == "tally")
		.unwrap();
	let schema = old.arrow_schema().unwrap();
	let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
	fields.push(Field::new("note", DataType::Utf8, true));
	let new = TableSchemaDescriptor::new_with_layout(
		old.table_object_id,
		old.schema_generation + 1,
		&old.namespace,
		&old.table_name,
		&Schema::new(fields),
		old.row_identity_policy.clone(),
		old.locality_policy.clone(),
		old.record_layout_policy.clone(),
		old.evolution_policy,
	)
	.unwrap();
	commit(&a, &insert_range(10, 96, 0)).await;
	let mut attempts = Vec::new();
	for key in 10..106 {
		let q = QueryId::new();
		let id = ClientWriteId {
			client_uuid: *q.get().as_bytes(),
			sequence_no: 0,
			idempotency_ttl_ms: 300_000,
			_pad: 0,
		};
		let Fresh(fence) = storage
			.update_fence(tenant, old.table_object_id, old.schema_generation, id)
			.await
			.unwrap()
		else {
			panic!("expected fresh descriptor operation")
		};
		let payload = RecordBatch::try_new(
			Arc::new(schema.clone()),
			vec![
				Arc::new(Int64Array::from(vec![key])),
				Arc::new(Int64Array::from(vec![99])),
			],
		)
		.unwrap();
		attempts.push((key, q, id, fence, payload));
	}
	storage
		.submit_table_schema_update(TableSchemaUpdateRequest::alter(
			tenant,
			new.clone(),
			SchemaGeneration::new(old.schema_generation),
			SchemaIntentId::new(*Uuid::now_v7().as_bytes()),
		))
		.await
		.unwrap();
	let current = storage
		.get_table_schema_descriptor(tenant, &old.namespace, &old.table_name)
		.await
		.unwrap()
		.unwrap();
	assert_eq!(current, new);
	let mut typed = 0;
	let mut unknown = 0;
	for (key, q, id, fence, payload) in attempts {
		let stale = storage
			.conditional_table_write(
				tenant,
				&old,
				payload,
				WriteOptions {
					operation_id: Some(id),
					await_finalization: true,
					deadline: Some(Instant::now() + Duration::from_secs(60)),
					..Default::default()
				},
				fence,
			)
			.await;
		eprintln!("DESCRIPTOR key={key} leader={leader} id={q:?} outcome={stale:?}");
		match &stale {
			Err(wendelon_client::ClientError::MutationStopped {
				operation_id,
				status: WriteStatus::WRITE_REFUSED,
				knowledge: MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
				refusal: Some(WriteRefusal::ReserveTableChanged),
				..
			}) if *operation_id == id => typed += 1,
			Err(wendelon_client::ClientError::MutationStopped {
				operation_id,
				status: WriteStatus::WRITE_STALLED,
				knowledge: MutationCommitKnowledge::INDETERMINATE,
				refusal: None,
				..
			}) if *operation_id == id => unknown += 1,
			_ => panic!("unexpected descriptor outcome {stale:?}"),
		}
		assert_eq!(value(&w, key).await, 0);
		// Resolution through the current generation proves no reserve record.
		assert!(matches!(
			storage
				.update_fence(tenant, new.table_object_id, new.schema_generation, id)
				.await
				.unwrap(),
			Fresh(_)
		));
		assert_eq!(
			dispatch(
				&b,
				q,
				&format!("UPDATE tally SET n = n + 1 WHERE id = {key}")
			)
			.await
			.unwrap()
			.row_count,
			1
		);
		assert_eq!(value(&w, key).await, 1);
		if typed > 0 && unknown > 0 {
			break;
		}
	}
	eprintln!("DESCRIPTOR_ROUTES typed={typed} unknown={unknown}");
	assert!(
		typed > 0 && unknown > 0,
		"both direct-holder and redirected outcomes required"
	);
	finish(cluster, true);
}

/// DC-358: no port the kernel could give to another socket, none twice, and none in use.
#[test]
fn reserved_ports_lie_below_the_automatic_range_and_are_free() {
	use parent_decisions_e2e::config::{
		automatic_ports_start, claim_port, pick_port, reserve_shared_port, reserve_tcp_port,
		reserve_udp_port,
	};
	let automatic = automatic_ports_start();
	let mut seen = std::collections::BTreeSet::new();
	for reserve in [reserve_shared_port, reserve_tcp_port, reserve_udp_port] {
		for _ in 0..50 {
			let port = reserve();
			assert!(
				port < automatic,
				"port {port} is in the automatic range from {automatic}"
			);
			assert!(seen.insert(port), "port {port} was handed out twice");
		}
	}
	// A port that is in use, over either protocol, or claimed by another process is passed over.
	let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
	let udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
	for held in [
		tcp.local_addr().unwrap().port(),
		udp.local_addr().unwrap().port(),
	] {
		let asked = std::cell::Cell::new(0u32);
		let port = pick_port(|port| {
			asked.set(asked.get() + 1);
			let port = if asked.get() == 1 { held } else { port };
			let _udp = std::net::UdpSocket::bind(("127.0.0.1", port))?;
			std::net::TcpListener::bind(("127.0.0.1", port)).map(drop)
		});
		assert!(
			asked.get() > 1 && port != held,
			"a port in use was handed out"
		);
	}
	for port in seen {
		let error = claim_port(port).expect_err("a port handed out is claimed");
		assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse, "port {port}");
	}
}
