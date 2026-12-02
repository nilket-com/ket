//! Wendelon ADR 0114 stage (a), the replicated control: the real
//! `TableDropPrepare`, proposed on the leader of an in-process three-voter
//! ParentDecisions cluster (wendelon ADR 0118 D1: one replicated rule, no
//! admission input), fences the table and concludes a Reserved parent
//! `Refused { TableDropped }` at the Prepare's own committed index, identically
//! on a follower.

use super::*;
use crate::network::data_server::child_writes::PauseStage;
use crate::schema::TableWriteResponseMeta;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// A parent kept Reserved: its coordinator is paused before Finalize, its write task is
/// still running, and `attempts` holds every status that task's same-identity attempts
/// were answered with before the one now paused.
struct Held {
	rsv: u64,
	release: Arc<Notify>,
	writing: JoinHandle<Result<TableWriteResponseMeta, String>>,
	attempts: Arc<Mutex<Vec<WriteStatus>>>,
}

/// The set-up, bounded by one `deadline` from its first attempt through its record (Codex
/// 01a2389d, 01a238bc): arms one coordinator pause before Finalize, then writes `meta` under
/// its one identity, again after each `WRITE_STALLED` answer, starting no attempt (first or
/// retry) once the deadline has passed. It watches both the pause and the write task. Held
/// only when, by the deadline, the pause was reached AND `record` (the matching parent, read
/// under the same deadline) is Reserved. Every other end fails the set-up with what was
/// observed, after retiring its own pause (removed if no write took it, else released) and
/// settling its write task (aborted, and joined once).
async fn reserved_before_finalize<R, F>(
	cluster: &Cluster,
	coordinator: u32,
	meta: TableWriteRequestMeta,
	batch: RecordBatch,
	deadline: tokio::time::Instant,
	attempts: Arc<Mutex<Vec<WriteStatus>>>,
	record: R,
) -> Result<Held, String>
where
	R: FnOnce() -> F,
	F: std::future::Future<Output = Option<crate::consensus::decisions::ParentRecord>>,
{
	use crate::consensus::decisions::ParentStatus;
	// Time already spent: no pause is armed and no attempt is started.
	if tokio::time::Instant::now() >= deadline {
		return Err(format!(
			"no attempt started: the set-up deadline had passed before its first attempt; \
			 attempts {:?}; no pause armed",
			attempts.lock().unwrap()
		));
	}
	let server = cluster.node(coordinator).data_server.clone();
	let (reached, release) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let writer = server.clone();
	let log = attempts.clone();
	let mut writing = tokio::spawn(async move {
		loop {
			// A retry after the back-off: none once time is spent.
			if tokio::time::Instant::now() >= deadline {
				return Err("no retry started: the set-up deadline had passed".to_owned());
			}
			let (response, _) = writer
				.table_write_for_test(meta, batch.clone())
				.await
				.map_err(|error| format!("a write attempt failed: {error}"))?;
			log.lock().unwrap().push(response.write.status);
			if response.write.status != WriteStatus::WRITE_STALLED {
				return Ok(response);
			}
			tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		}
	});
	let seen = |attempts: &Arc<Mutex<Vec<WriteStatus>>>| attempts.lock().unwrap().clone();
	let after = |at: tokio::time::Instant| at.saturating_duration_since(deadline);
	enum Seen {
		Reached,
		Expired,
		Ended(String),
	}
	let outcome = tokio::select! {
		biased;
		_ = reached.notified() => Seen::Reached,
		_ = tokio::time::sleep_until(deadline) => Seen::Expired,
		ended = &mut writing => Seen::Ended(format!(
			"{:?}",
			ended.map(|answer| answer.map(|response| response.write.status))
		)),
	};
	let observed_at = tokio::time::Instant::now();
	// The task's own end, once observed; it is never awaited again.
	let mut task_ended: Option<String> = None;
	let failure = match outcome {
		Seen::Reached if observed_at <= deadline => {
			let read = tokio::time::timeout_at(deadline, record()).await;
			let read_at = tokio::time::Instant::now();
			match read {
				Ok(Some(parent))
					if read_at <= deadline && parent.status == ParentStatus::Reserved =>
				{
					return Ok(Held {
						rsv: parent.rsv,
						release,
						writing,
						attempts,
					});
				}
				Ok(Some(_)) if read_at > deadline => format!(
					"its parent record was observed {:?} after the set-up deadline",
					after(read_at)
				),
				Ok(Some(parent)) => format!(
					"its parent record is {:?} at {}, not Reserved",
					parent.status, parent.rsv
				),
				Ok(None) => "the coordinator reached Finalize with no recorded parent".to_owned(),
				Err(_) => "its parent record was not read by the set-up deadline".to_owned(),
			}
		}
		Seen::Ended(answer) if observed_at <= deadline => {
			let failure =
				format!("the write ended before its coordinator reached Finalize: {answer}");
			task_ended = Some(answer);
			failure
		}
		Seen::Ended(answer) => {
			let failure = format!(
				"no parent held before Finalize by the set-up deadline (observed {:?} after it)",
				after(observed_at)
			);
			task_ended = Some(answer);
			failure
		}
		Seen::Reached | Seen::Expired => format!(
			"no parent held before Finalize by the set-up deadline (observed {:?} after it)",
			after(observed_at)
		),
	};
	// Retire this set-up's own pause, then settle its write task.
	let retired = server.retire_coordinator_pause_for_test(&reached);
	if !retired {
		release.notify_one();
	}
	let task = match task_ended {
		Some(answer) => format!("had ended: {answer}"),
		None => {
			writing.abort();
			format!(
				"was aborted and joined: {:?}",
				writing
					.await
					.map(|answer| answer.map(|response| response.write.status))
			)
		}
	};
	Err(format!(
		"{failure}; attempts {:?}; its pause {}; the write task {task}",
		seen(&attempts),
		if retired {
			"was retired, untaken"
		} else {
			"had been taken and was released"
		}
	))
}

/// [`reserved_before_finalize`], reading the parent record of `meta`'s key.
async fn reserved_record_before_finalize(
	cluster: &Cluster,
	coordinator: u32,
	descriptor: &TableSchemaDescriptor,
	meta: TableWriteRequestMeta,
	batch: RecordBatch,
	deadline: tokio::time::Instant,
	attempts: Arc<Mutex<Vec<WriteStatus>>>,
) -> Result<Held, String> {
	let key = key_of(descriptor, &meta);
	reserved_before_finalize(
		cluster,
		coordinator,
		meta,
		batch,
		deadline,
		attempts,
		|| record_of(cluster, key),
	)
	.await
}

/// The proof: the real Prepare, proposed on the leader, fences the table and concludes the
/// held parent `Refused { TableDropped }` at its own index, on the leader and a follower.
async fn prepare_concludes_the_held_parent(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	held: Held,
) {
	use crate::consensus::decisions::{ParentStatus, RefusalCause};
	let rsv = held.rsv;
	let drop_id = crate::integration::compute::DropOperationId {
		tenant_id: TenantId::ZERO,
		table_object_id: descriptor.table_object_id,
		schema_generation: crate::integration::compute::SchemaGeneration::new(
			descriptor.schema_generation,
		),
	};
	let written = cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::TableDropPrepare(
			crate::consensus::TableDropPrepareRequest::current(drop_id, drop_id.schema_generation),
		))
		.await
		.unwrap();
	assert!(
		matches!(written.data, crate::consensus::WendelonResponse::Success),
		"{:?}",
		written.data
	);
	let at = written.log_id.index;
	assert!(at > rsv, "premise: the Prepare follows the reservation");

	// On a follower: applied through the Prepare's index, the same fence and the
	// same terminal decision at that index.
	let follower = *NODES.iter().find(|id| **id != leader).unwrap();
	let deadline = tokio::time::Instant::now() + BOUND;
	loop {
		let applied = cluster
			.node(follower)
			.state_machine
			.read_state(|state| state.last_applied_log_id.map(|id| id.index))
			.await;
		if applied.is_some_and(|index| index >= at) {
			break;
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"the follower never applied the Prepare"
		);
		tokio::time::sleep(std::time::Duration::from_millis(50)).await;
	}
	let expected = Some(ParentStatus::Refused {
		cause: RefusalCause::TableDropped,
		dec: at,
	});
	for node in [leader, follower] {
		let (status, fenced) = cluster
			.node(node)
			.state_machine
			.read_state(move |state| {
				(
					state
						.decisions
						.as_ref()
						.and_then(|decisions| decisions.body(rsv))
						.map(|body| body.status),
					state.table_drop_blocks_admission(TenantId::ZERO, drop_id.table_object_id),
				)
			})
			.await;
		assert!(fenced, "node {node}: the table is fenced");
		assert_eq!(
			status, expected,
			"node {node}: the same terminal decision at {at}"
		);
	}
	eprintln!(
		"ADR 0114 replicated: Prepare committed at {at}; leader {leader} and follower {follower} hold the fence and {expected:?} for rsv {rsv}"
	);
	held.release.notify_one();
	let finished = tokio::time::timeout(BOUND, held.writing)
		.await
		.expect("the write ends")
		.unwrap();
	eprintln!(
		"ADR 0114 replicated: the paused write ends {:?}; its attempts' answers, the paused one last: {:?}",
		finished.as_ref().map(|response| response.write.status),
		held.attempts.lock().unwrap()
	);
}

/// The coordinator of a one-row write in the table.
async fn coordinator_of(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	batch: &RecordBatch,
) -> u32 {
	cluster
		.node(leader)
		.data_server
		.primary_for_test(TenantId::ZERO, descriptor, batch)
		.await
		.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replicated_drop_prepare_concludes_a_reserved_parent_on_every_replica() {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, _| None)).await;
	let batch = named_rows(&descriptor, &[(72, "pending")]);
	let coordinator = coordinator_of(&cluster, leader, &descriptor, &batch).await;
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let held = reserved_record_before_finalize(
		&cluster,
		coordinator,
		&descriptor,
		meta,
		batch,
		tokio::time::Instant::now() + BOUND,
		Default::default(),
	)
	.await
	.unwrap_or_else(|why| panic!("{why}"));
	prepare_concludes_the_held_parent(&cluster, leader, &descriptor, held).await;
}

/// Codex 01a2389d, 01a238f8: the leader's routes to both followers are cut until the set-up's
/// first `forced` attempts are answered, so each misses its lookup (the leader cannot confirm a
/// quorum), and the routes are healed. The same identity then reserves the parent under the one
/// deadline, and the original proof holds. Every answer before the reserving attempt is
/// `WRITE_STALLED`, and there is at least `forced` of them: the heal may land before or after
/// the next attempt's lookup, so a further miss is admitted, a terminal answer is not.
async fn forced_misses_then_the_drop_prepare_proof(forced: usize) {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, _| None)).await;
	let batch = named_rows(&descriptor, &[(72, "pending")]);
	let coordinator = coordinator_of(&cluster, leader, &descriptor, &batch).await;
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let followers: Vec<u32> = NODES.into_iter().filter(|id| *id != leader).collect();
	for follower in &followers {
		cluster
			.network
			.block_route(node_id(leader), node_id(*follower));
	}
	let attempts: Arc<Mutex<Vec<WriteStatus>>> = Default::default();
	let heal = async {
		let bound = tokio::time::Instant::now() + BOUND;
		while attempts.lock().unwrap().len() < forced {
			assert!(
				tokio::time::Instant::now() < bound,
				"the forced attempts were never answered: {:?}",
				attempts.lock().unwrap()
			);
			tokio::time::sleep(std::time::Duration::from_millis(2)).await;
		}
		for follower in &followers {
			cluster
				.network
				.heal_route(node_id(leader), node_id(*follower));
		}
	};
	let (held, ()) = tokio::join!(
		reserved_record_before_finalize(
			&cluster,
			coordinator,
			&descriptor,
			meta,
			batch,
			tokio::time::Instant::now() + BOUND,
			attempts.clone(),
		),
		heal
	);
	let held = held.unwrap_or_else(|why| panic!("{why}"));
	let before = held.attempts.lock().unwrap().clone();
	assert!(
		before.len() >= forced
			&& before
				.iter()
				.all(|status| *status == WriteStatus::WRITE_STALLED),
		"premise: at least {forced} stalled answers, and only stalls, before the reserving \
		 attempt: {before:?}"
	);
	eprintln!("answers before the reserving attempt ({forced} forced): {before:?}");
	prepare_concludes_the_held_parent(&cluster, leader, &descriptor, held).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_transient_first_lookup_miss_under_the_same_identity_reaches_the_drop_prepare_proof() {
	forced_misses_then_the_drop_prepare_proof(1).await;
}

/// Codex 01a238f8: the gate's observed sequence, two misses before the reservation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_forced_lookup_misses_under_the_same_identity_reach_the_drop_prepare_proof() {
	forced_misses_then_the_drop_prepare_proof(2).await;
}

/// Codex 01a2389d, 01a238bc: a set-up whose write ends before Finalize (its identity already
/// committed, so the record answers at once) fails promptly with that answer and retires its
/// own pause: none is left queued, and an ordinary fresh write on the same coordinator then
/// runs through BeforeFinalize to its commit. A set-up entered after its deadline starts no
/// attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_set_up_that_ends_early_or_runs_out_fails_promptly_and_leaves_no_pause() {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, _| None)).await;
	let batch = named_rows(&descriptor, &[(72, "pending")]);
	let coordinator = coordinator_of(&cluster, leader, &descriptor, &batch).await;
	let server = cluster.node(coordinator).data_server.clone();
	let meta = write_meta(&descriptor, 1, uuid_v7());
	assert_committed(
		&write_through(&cluster, coordinator, meta, batch.clone()).await,
		"the identity, committed first",
	);
	let began = tokio::time::Instant::now();
	let early = reserved_record_before_finalize(
		&cluster,
		coordinator,
		&descriptor,
		meta,
		batch.clone(),
		began + BOUND,
		Default::default(),
	)
	.await
	.err()
	.expect("an early terminal answer fails the set-up");
	assert!(
		began.elapsed() < std::time::Duration::from_secs(10),
		"promptly: {:?}",
		began.elapsed()
	);
	// The identity's record answers without a stall: one attempt, then the task ends.
	assert!(
		early.starts_with(
			"the write ended before its coordinator reached Finalize: Ok(Ok(WriteStatus("
		) && early.contains("; attempts [WriteStatus(")
			&& !early.contains("WriteStatus(20)")
			&& !early.contains("), WriteStatus(")
			&& early.contains("; its pause was retired, untaken; the write task had ended: "),
		"{early}"
	);
	assert_eq!(
		server.queued_coordinator_pauses_for_test(),
		0,
		"no pause left"
	);
	// An ordinary fresh write on the same coordinator passes BeforeFinalize to its commit.
	let fresh = tokio::time::timeout(
		std::time::Duration::from_secs(20),
		write_through(
			&cluster,
			coordinator,
			write_meta(&descriptor, 3, uuid_v7()),
			named_rows(&descriptor, &[(72, "fresh")]),
		),
	)
	.await
	.expect("a fresh write is held by no old pause");
	assert_committed(&fresh, "a fresh write after the early failure");

	let began = tokio::time::Instant::now();
	let expired = reserved_record_before_finalize(
		&cluster,
		coordinator,
		&descriptor,
		write_meta(&descriptor, 2, uuid_v7()),
		named_rows(&descriptor, &[(73, "late")]),
		began,
		Default::default(),
	)
	.await
	.err()
	.expect("a passed deadline fails the set-up");
	assert!(
		began.elapsed() < std::time::Duration::from_secs(10),
		"promptly: {:?}",
		began.elapsed()
	);
	assert_eq!(
		expired,
		"no attempt started: the set-up deadline had passed before its first attempt; \
		 attempts []; no pause armed"
	);
	assert_eq!(
		server.queued_coordinator_pauses_for_test(),
		0,
		"no pause left"
	);
	eprintln!("set-up failures: {early}; {expired}");
}

/// Codex 01a238bc: the set-up holds a parent only when its matching record, read under the
/// same deadline, is Reserved. A record read that outlasts the deadline, and a record that is
/// not Reserved, each fail it, with its pause released and its write task settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_set_up_whose_record_is_late_or_not_reserved_is_not_held() {
	use crate::consensus::decisions::ParentStatus;
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, _| None)).await;

	// A record read past the deadline: the pause is reached in time, the read is not.
	let batch = named_rows(&descriptor, &[(72, "pending")]);
	let coordinator = coordinator_of(&cluster, leader, &descriptor, &batch).await;
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let key = key_of(&descriptor, &meta);
	let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
	let late = reserved_before_finalize(
		&cluster,
		coordinator,
		meta,
		batch,
		deadline,
		Default::default(),
		|| async {
			tokio::time::sleep_until(deadline + std::time::Duration::from_millis(100)).await;
			record_of(&cluster, key).await
		},
	)
	.await
	.err()
	.expect("a record read past the deadline holds nothing");
	assert!(
		late.starts_with("its parent record was not read by the set-up deadline; attempts [")
			&& late.contains(
				"its pause had been taken and was released; the write task was \
			                  aborted and joined: "
			),
		"{late}"
	);

	// A record that is not Reserved.
	let batch = named_rows(&descriptor, &[(74, "pending")]);
	let coordinator = coordinator_of(&cluster, leader, &descriptor, &batch).await;
	let meta = write_meta(&descriptor, 2, uuid_v7());
	let key = key_of(&descriptor, &meta);
	let settled = reserved_before_finalize(
		&cluster,
		coordinator,
		meta,
		batch,
		tokio::time::Instant::now() + BOUND,
		Default::default(),
		|| async {
			record_of(&cluster, key).await.map(|mut parent| {
				parent.status = ParentStatus::Accepted { dec: parent.rsv };
				parent
			})
		},
	)
	.await
	.err()
	.expect("a record that is not Reserved holds nothing");
	assert!(
		settled.starts_with("its parent record is Accepted {")
			&& settled.contains(", not Reserved; attempts [")
			&& settled.contains("its pause had been taken and was released"),
		"{settled}"
	);
	eprintln!("record failures: {late}; {settled}");
}
