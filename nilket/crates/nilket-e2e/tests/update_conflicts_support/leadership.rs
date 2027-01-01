use super::*;
use parent_decisions_e2e::pki::NODES;

fn agreed(cluster: &mut LiveCluster) -> u32 {
	cluster.wait_agreed_leader(
		&NODES,
		None,
		&[],
		Instant::now() + Duration::from_secs(90),
		"current leader",
	)
}

fn failover(cluster: &mut LiveCluster, victim: u32) {
	cluster.sigkill_wendelon_node(victim);
	let others: Vec<_> = NODES.into_iter().filter(|n| *n != victim).collect();
	let next = cluster.wait_agreed_leader(
		&others,
		Some(victim),
		&[victim],
		Instant::now() + Duration::from_secs(90),
		"successor",
	);
	assert_ne!(next, victim);
}

fn rejoin(cluster: &mut LiveCluster, victim: u32) {
	assert_eq!(cluster.check_unexpected_exit(&[victim]), None);
	cluster.start_wendelon_node(victim);
	cluster.wait_wendelon_ready(victim, Instant::now() + Duration::from_secs(90), "rejoin");
	agreed(cluster);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "recorded P2 over real leader loss"]
async fn refused_id_survives_leader_loss_and_is_never_a_new_conflict() {
	let (mut cluster, [a, b, w]) = start("update-refusal", true);
	setup(&a).await;
	let sql = increment(1);
	let mut found = None;
	let mut commits = 0;
	for _ in 0..50 {
		let x = QueryId::new();
		let y = QueryId::new();
		let (left, right) = tokio::join!(dispatch(&a, x, &sql), dispatch(&b, y, &sql));
		let before = commits;
		for (id, answer) in [(x, left), (y, right)] {
			match answer {
				Ok(r) => {
					assert_eq!(r.row_count, 1);
					commits += 1;
				}
				Err(e) => match conflict(&e) {
					Some(Cause::RowChanged) => found = Some(id),
					Some(Cause::NewerVersion) => verify_conflict(&w, id, Cause::NewerVersion).await,
					_ => panic!("unexpected answer {e}"),
				},
			}
		}
		assert!(commits > before);
		if found.is_some() {
			break;
		}
	}
	let q = found.expect("the pair must exercise P2");
	assert_eq!(value(&w, 1).await, commits);
	let victim = agreed(&mut cluster);
	failover(&mut cluster, victim);
	verify_conflict(&w, q, Cause::RowChanged).await;
	recorded(&a, q, &sql, "RowChanged").await;
	assert_eq!(value(&w, 1).await, commits);
	assert_eq!(values(&commit(&b, &sql).await), [commits + 1]);
	assert_eq!(value(&w, 1).await, commits + 1);
	rejoin(&mut cluster, victim);
	finish(cluster, true);
}

#[derive(Default)]
struct Ledger {
	direct: HashSet<i64>,
	uncertain: Vec<(QueryId, bool)>,
	refused: Vec<(QueryId, Cause)>,
}

impl Ledger {
	fn record(&mut self, q: QueryId, update: bool, answer: Result<QueryResult, ClientError>) {
		match answer {
			Ok(done) if update => {
				assert_eq!(done.row_count, 1);
				assert!(
					self.direct.insert(values(&done)[0]),
					"duplicate RETURNING n"
				);
			}
			Ok(done) => assert_eq!(done.row_count, 1024),
			Err(e) => match conflict(&e) {
				Some(c @ (Cause::RowChanged | Cause::NewerVersion | Cause::PlaceLost)) => {
					self.refused.push((q, c));
				}
				Some(Cause::CutExpired) => panic!("unexpected cut expiry"),
				None => {
					assert!(!matches!(
						e,
						ClientError::Remote {
							code: SqlErrorCode::OperationRecorded,
							..
						}
					));
					self.uncertain.push((q, update));
				}
			},
		}
	}
}

// None is reserved for the documented silent-member response. Only those ids
// may wait for the stopped member to return.
async fn resolve(w: &Session, q: QueryId, down: Option<u32>) -> Option<bool> {
	let end = Instant::now() + Duration::from_secs(180);
	loop {
		let answer = w.resolve_mutation(q).await;
		eprintln!("RESOLVE {q:?} {answer:?}");
		match answer {
			Ok(ResolvedOperationOutcome::Mutation(row)) => {
				assert_eq!(row.operation_query_id, q);
				if row.resolution == MutationResolution::Unknown && down.is_none() {
					return Some(false);
				}
				assert_eq!(row.resolution, MutationResolution::Present);
				match row.commit_knowledge {
					Knowledge::Committed => return Some(true),
					Knowledge::KnownNotCommitted => {
						assert!(row.refusal_cause.is_some());
						return Some(false);
					}
					Knowledge::Indeterminate => {}
					other => panic!("unresolved knowledge {other:?}"),
				}
			}
			Err(ClientError::Remote {
				code: SqlErrorCode::StorageError,
				message,
			}) if down.is_some_and(|id| {
				message.contains(&format!(
					"mutation outcome resolve exceeded its budget at node {id}"
				))
			}) =>
			{
				return None;
			}
			other => panic!("unexpected lookup {other:?}"),
		}
		assert!(Instant::now() < end, "unresolved {q:?}");
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live proof traffic across a leader change"]
async fn all_increments_are_conserved_during_failover() {
	let (mut cluster, [a, b, w]) = start("update-failover", true);
	setup(&a).await;
	let mut ledger = Ledger::default();
	let sql = increment(2);
	let mut wide = 0;
	let mut stopped = None;
	let mut goal = None;
	for turn in 0..100 {
		let kill = stopped.is_none() && ledger.direct.len() >= 10 && wide >= 3;
		let victim = kill.then(|| agreed(&mut cluster));
		let write_wide = turn % 2 == 0;
		let other = if write_wide {
			insert_range(10000 + turn * 1024, 1024, 777)
		} else {
			sql.clone()
		};
		let x = QueryId::new();
		let y = QueryId::new();
		let (l, r) = if let Some(id) = victim {
			// Independently scheduled clients keep making progress while the
			// synchronous cluster harness waits for a new leader. Prove overlap
			// at the caller boundary only, without assuming a particular Raft phase.
			let ready = std::sync::Arc::new(tokio::sync::Barrier::new(3));
			let spawn = |c: Session, q, statement: String| {
				let ready = ready.clone();
				tokio::spawn(async move {
					let mut call = std::pin::pin!(dispatch(&c, q, &statement));
					tokio::select! {
						biased;
						r=&mut call=>panic!("returned before overlap: {r:?}"),
						_=ready.wait()=>{}
					}
					call.await
				})
			};
			let left = spawn(a.clone(), x, sql.clone());
			let right = spawn(b.clone(), y, other);
			tokio::time::timeout(Duration::from_secs(5), ready.wait())
				.await
				.expect("both calls outstanding");
			assert!(!left.is_finished() && !right.is_finished());
			failover(&mut cluster, id);
			stopped = Some(id);
			(left.await.unwrap(), right.await.unwrap())
		} else {
			tokio::join!(dispatch(&a, x, &sql), dispatch(&b, y, &other))
		};
		if write_wide && r.is_ok() {
			wide += 1;
		}
		ledger.record(x, true, l);
		ledger.record(y, !write_wide, r);
		if kill {
			goal = Some(ledger.direct.len() + 20);
		}
		if goal.is_some_and(|n| ledger.direct.len() >= n) {
			break;
		}
	}
	let victim = stopped.expect("no leader change");
	assert!(ledger.direct.len() >= goal.unwrap());
	let mut count = ledger.direct.len() as i64;
	let mut deferred = Vec::new();
	for (q, cause) in ledger.refused {
		verify_conflict(&w, q, cause).await;
	}
	for (q, update) in ledger.uncertain {
		match resolve(&w, q, Some(victim)).await {
			Some(committed) => count += i64::from(committed && update),
			None => deferred.push((q, update)),
		}
	}
	rejoin(&mut cluster, victim);
	for (q, update) in deferred {
		count += i64::from(resolve(&w, q, None).await.unwrap() && update);
	}
	assert!(ledger.direct.iter().all(|n| (1..=count).contains(n)));
	for client in [&a, &b, &w] {
		client.health().await.expect("Toron healthy after rejoin");
		assert_eq!(value(client, 2).await, count);
	}
	finish(cluster, true);
}

/// Wide INSERTs of six writers, two at each Toron, until `over`. Each has keys of its own.
async fn wide_writes(
	sessions: &[Session; 3],
	table: &str,
	over: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Vec<(QueryId, i64, Result<QueryResult, ClientError>)> {
	use std::sync::atomic::{AtomicI64, Ordering::SeqCst};
	let next = std::sync::Arc::new(AtomicI64::new(0));
	let mut writers = tokio::task::JoinSet::new();
	for client in sessions.iter().chain(sessions) {
		let (client, next, over) = (client.clone(), next.clone(), over.clone());
		let table = table.to_owned();
		writers.spawn(async move {
			let mut answers = Vec::new();
			while !over.load(SeqCst) {
				let (q, from) = (QueryId::new(), next.fetch_add(WIDE, SeqCst));
				match dispatch(&client, q, &insert_wide(&table, from)).await {
					// Not begun: the tenant has as many statements there as it may.
					Err(ClientError::Remote {
						code: SqlErrorCode::ResourceExhausted,
						..
					}) => tokio::time::sleep(Duration::from_millis(20)).await,
					answer => answers.push((q, from, answer)),
				}
			}
			answers
		});
	}
	writers.join_all().await.into_iter().flatten().collect()
}

const WIDE: i64 = 64;

fn insert_wide(table: &str, from: i64) -> String {
	insert_range(from, WIDE, 1).replace("INTO tally ", &format!("INTO {table} "))
}

/// Toron ADR 0636: writes of rows in every range are under way when a node that holds some of
/// them dies. One that was reserved is ended by the takeover. Its caller is told that nothing
/// was written, that is true, and the statement can be sent again. A kill can find no write in
/// that state, so there are up to eight, each with a table of its own: a table of more than
/// 65,536 rows cannot be read (DC-389).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "kills a holder beside wide writes"]
async fn a_write_whose_range_is_taken_over_says_that_nothing_was_written() {
	use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
	let (mut cluster, sessions) = start("lost-place", true);
	let [a, b, w] = &sessions;
	let mut refused = 0;
	for kill in 1..=8 {
		let table = format!("wide{kill}");
		let columns = "(id BIGINT NOT NULL PRIMARY KEY, n BIGINT NOT NULL)";
		a.execute(&format!("CREATE TABLE {table} {columns}"))
			.await
			.unwrap();
		let leader = agreed(&mut cluster);
		// By turns, for one of them may hold no range that is written.
		let others: Vec<_> = NODES.into_iter().filter(|id| *id != leader).collect();
		let victim = others[kill % others.len()];
		let over = std::sync::Arc::new(AtomicBool::new(false));
		let (answers, ()) = tokio::join!(wide_writes(&sessions, &table, &over), async {
			tokio::time::sleep(Duration::from_secs(2)).await;
			cluster.sigkill_wendelon_node(victim);
			// A lease lasts 6 s at the most.
			tokio::time::sleep(Duration::from_secs(8)).await;
			over.store(true, SeqCst);
		});
		// What became of a write is only answered when every member can be asked.
		rejoin(&mut cluster, victim);
		for (q, from, answer) in &answers {
			let error = match answer {
				Ok(done) => {
					assert_eq!(done.row_count, WIDE as u64);
					continue;
				}
				Err(error) => error.to_string(),
			};
			let ResolvedOperationOutcome::Mutation(record) = w.resolve_mutation(*q).await.unwrap()
			else {
				panic!("wrong operation")
			};
			eprintln!("ENDED {error} {record:?}");
			if record.write_status != 26 {
				continue;
			}
			refused += 1;
			assert_eq!(record.commit_knowledge, Knowledge::KnownNotCommitted);
			assert!(
				error.contains("(place lost: ") && error.contains("Nothing was written."),
				"{error}"
			);
			assert_eq!(record.refusal_cause, Some(Cause::PlaceLost));
			let to = from + WIDE;
			let rows = format!("SELECT n FROM {table} WHERE id >= {from} AND id < {to}");
			assert_eq!(read(w, &rows).await.len(), 0);
			let again = commit(b, &insert_wide(&table, *from)).await;
			assert_eq!(again.row_count, WIDE as u64);
			assert_eq!(read(w, &rows).await.len(), WIDE as usize);
		}
		eprintln!("KILL {kill}: {} writes, refused {refused}", answers.len());
		if refused > 0 {
			break;
		}
	}
	assert!(refused > 0, "premise: a reserved write met a takeover");
	finish(cluster, true);
}
