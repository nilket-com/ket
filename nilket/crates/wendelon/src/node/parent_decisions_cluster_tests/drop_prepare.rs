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

/// The set-up, bounded by one `deadline` (Codex 01a2389d): arms the coordinator's pause
/// before Finalize, then writes `meta` under its one identity, again after each
/// `WRITE_STALLED` answer, as `write_retrying` does. It watches both the pause and the write
/// task, and checks the deadline where either is observed: the pause reached in time holds
/// the parent; the task ending first in time (a terminal answer, a stall past the deadline,
/// or a task error) fails the set-up with its answer; anything observed after the deadline
/// fails it as run out, the task aborted unless it had ended. Each failure names what was
/// observed.
async fn reserved_before_finalize(
	cluster: &Cluster,
	coordinator: u32,
	descriptor: &TableSchemaDescriptor,
	meta: TableWriteRequestMeta,
	batch: RecordBatch,
	deadline: tokio::time::Instant,
	attempts: Arc<Mutex<Vec<WriteStatus>>>,
) -> Result<Held, String> {
	let (reached, release) = cluster
		.node(coordinator)
		.data_server
		.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let server = cluster.node(coordinator).data_server.clone();
	let log = attempts.clone();
	let mut writing = tokio::spawn(async move {
		loop {
			let (response, _) = server
				.table_write_for_test(meta, batch.clone())
				.await
				.map_err(|error| format!("a write attempt failed: {error}"))?;
			log.lock().unwrap().push(response.write.status);
			if response.write.status != WriteStatus::WRITE_STALLED
				|| tokio::time::Instant::now() >= deadline
			{
				return Ok(response);
			}
			tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		}
	});
	let seen = |attempts: &Arc<Mutex<Vec<WriteStatus>>>| attempts.lock().unwrap().clone();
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
	// The deadline holds where the outcome is observed: anything seen after it is a set-up
	// that ran out, whichever branch was ready.
	let observed_at = tokio::time::Instant::now();
	match outcome {
		Seen::Reached if observed_at <= deadline => {
			match record_of(cluster, key_of(descriptor, &meta)).await {
				Some(record) => Ok(Held {
					rsv: record.rsv,
					release,
					writing,
					attempts,
				}),
				None => {
					release.notify_one();
					writing.abort();
					Err(format!(
						"the coordinator reached Finalize with no recorded parent; attempts {:?}",
						seen(&attempts)
					))
				}
			}
		}
		Seen::Ended(answer) if observed_at <= deadline => Err(format!(
			"the write ended before its coordinator reached Finalize: {answer}; attempts {:?}",
			seen(&attempts)
		)),
		outcome => {
			let task = match outcome {
				Seen::Ended(answer) => format!("had ended: {answer}"),
				Seen::Reached | Seen::Expired => {
					release.notify_one();
					writing.abort();
					format!(
						"was aborted ({:?})",
						(&mut writing)
							.await
							.map(|answer| answer.map(|response| response.write.status))
					)
				}
			};
			Err(format!(
				"no parent held before Finalize by the set-up deadline (observed {:?} after it); \
				 attempts {:?}; the write task {task}",
				observed_at.saturating_duration_since(deadline),
				seen(&attempts)
			))
		}
	}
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
	let held = reserved_before_finalize(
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

/// Codex 01a2389d: the set-up's first attempt misses its lookup (the leader cannot confirm a
/// quorum: its routes to both followers are cut until that attempt is answered), and the
/// same identity's next attempt reserves the parent and the original proof holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_transient_first_lookup_miss_under_the_same_identity_reaches_the_drop_prepare_proof() {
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
		while attempts.lock().unwrap().is_empty() {
			assert!(
				tokio::time::Instant::now() < bound,
				"the first attempt was never answered"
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
		reserved_before_finalize(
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
	let first = held.attempts.lock().unwrap().clone();
	assert_eq!(
		first,
		[WriteStatus::WRITE_STALLED],
		"premise: one stalled attempt before the reserving one"
	);
	prepare_concludes_the_held_parent(&cluster, leader, &descriptor, held).await;
}

/// Codex 01a2389d: a set-up whose write ends before Finalize (its identity already
/// committed, so the record answers at once) fails promptly with that answer, and one
/// whose deadline has passed fails promptly with its task aborted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_set_up_that_ends_early_or_runs_out_fails_promptly_with_its_evidence() {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, _| None)).await;
	let batch = named_rows(&descriptor, &[(72, "pending")]);
	let coordinator = coordinator_of(&cluster, leader, &descriptor, &batch).await;
	let meta = write_meta(&descriptor, 1, uuid_v7());
	assert_committed(
		&write_through(&cluster, coordinator, meta, batch.clone()).await,
		"the identity, committed first",
	);
	let began = tokio::time::Instant::now();
	let early = reserved_before_finalize(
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
			&& !early.contains(", WriteStatus("),
		"{early}"
	);

	let began = tokio::time::Instant::now();
	let other = write_meta(&descriptor, 2, uuid_v7());
	let expired = reserved_before_finalize(
		&cluster,
		coordinator,
		&descriptor,
		other,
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
	assert!(
		expired.starts_with("no parent held before Finalize by the set-up deadline (observed "),
		"{expired}"
	);
	assert!(
		expired.contains("; attempts [")
			&& (expired.contains("the write task was aborted")
				|| expired.contains("the write task had ended")),
		"{expired}"
	);
	eprintln!("set-up failures: {early}; {expired}");
}
