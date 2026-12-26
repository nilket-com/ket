use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::time::Instant;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use tracing::Instrument;

use crate::distributed::budget::DurationMillis;
use crate::distributed::identity::{AttemptId, QueryId, StageId, TaskIdentity, WorkerId};
use crate::distributed::recovery::{REPLACEMENT_LIMIT, RecoveryExperiment};
use crate::distributed::task::{
	LiveProducerPartitionRef, PartitionAddress, PartitionManifest, ProducerPartitionRef,
	RetryPolicy, ShufflePartitionRef, ShufflePublishMode, TaskCompletionOutput, TaskInputBinding,
	TaskOutputBinding, TaskSpec, TaskTelemetry, exchange_producer_plan_supports_live,
	is_streamable_exchange_producer, is_streamable_shuffle_consumer,
};
use crate::distributed::task_state::{
	AcceptanceState, AttemptState, CancelledTaskCount, InvalidatedTask, OutcomeDisposition,
	TaskKey, TaskStateStore,
};
use crate::distributed::worker_registry::{
	PlacementHints, UnixMillis, WorkerEntry, WorkerRegistry, WorkerReservation,
};
use crate::error::TaskFailureKind;
use crate::error::distributed::RowsPassedOn;
#[cfg(test)]
use crate::ir::{BroadcastReplayEligibility, JoinReplayId};
use crate::ir::{ExecutionPlan, JoinStrategy};
use toron_core::exec::runtime_filter::{
	build_runtime_filter_fragment, descriptor_from_fragment, merge_fragments,
};

#[derive(Debug, Clone)]
pub struct StagePlan {
	pub stage_id: StageId,
	pub upstream_stages: Vec<StageId>,
	pub tasks: Vec<TaskPlan>,
}

#[derive(Debug, Clone)]
pub struct TaskPlan {
	pub spec: TaskSpec,
	pub retry_policy: RetryPolicy,
}

impl TaskPlan {
	pub fn new(spec: TaskSpec) -> Self {
		Self {
			spec,
			retry_policy: RetryPolicy::default(),
		}
	}
}

#[async_trait]
pub trait TaskDispatcher {
	async fn dispatch(&self, worker: &WorkerEntry, spec: &TaskSpec) -> DispatchOutcome;

	/// ADR 0633: whether this dispatcher passes a final task's batches on to the caller as they
	/// arrive, before the task has completed. There is no default: a scheduler with the recovery
	/// experiment refuses such a dispatcher, so each one has to say, and one that wraps another
	/// has to ask it.
	fn passes_on_final_batches(&self) -> bool;

	/// ADR 626: the coordinator's own confirmation of a suspected worker, bounded by one outer
	/// `deadline`. A dispatcher that cannot confirm says so; the scheduler then treats a report as
	/// unconfirmable (terminal), never as a liveness failure.
	async fn confirm_worker(
		&self,
		_worker: &WorkerEntry,
		_deadline: std::time::Duration,
	) -> ConfirmationOutcome {
		ConfirmationOutcome::Unsupported
	}
}

/// ADR 626: the three-way outcome of a confirmation (plus a dispatcher that cannot confirm).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfirmationOutcome {
	/// The worker answered the impossible-partition pull with an accepted `PartitionMissing`.
	Acknowledged { elapsed_micros: u64 },
	/// The worker did not answer within the deadline, or failed establishment with a liveness
	/// error. The only outcome that permits exclusion and replay.
	Liveness {
		failure: crate::error::EstablishmentFailure,
		elapsed_micros: u64,
	},
	/// A refusal or protocol error: a TLS, certificate or version refusal, a wrong response, or a
	/// malformed or mismatched acknowledgement. Terminal.
	Refused { reason: String },
	/// This dispatcher has no confirmation path.
	Unsupported,
}

#[derive(Debug, Clone)]
pub enum DispatchOutcome {
	Completed(TaskCompletionOutput),
	CompletedWithBatches {
		output: TaskCompletionOutput,
		batches: Vec<RecordBatch>,
	},
	CompletedWithTelemetry {
		output: TaskCompletionOutput,
		batches: Vec<RecordBatch>,
		telemetry: TaskTelemetry,
	},
	Failed(TaskFailureKind),
	FailedWithTelemetry {
		kind: TaskFailureKind,
		telemetry: TaskTelemetry,
	},
	/// ADR 0633: this attempt of a final task failed after it had passed rows on to the caller.
	/// Its own outcome, so that the scheduler cannot take it for a failure it may run again. The
	/// kind is what it would have been in `Failed`.
	FailedAfterRows {
		kind: TaskFailureKind,
	},
	/// ADR 626: the coordinator's own bounded dial of the target worker failed establishment with a
	/// liveness failure. Produced only by the local dispatcher, never decoded from a worker, so its
	/// provenance is this coordinator's dial.
	WorkerUnreachable {
		failure: crate::error::EstablishmentFailure,
		elapsed_micros: u64,
	},
}

#[derive(Debug)]
pub struct SchedulerRun {
	pub dispatched: Vec<TaskIdentity>,
	pub accepted_manifests: HashMap<TaskKey, PartitionManifest>,
	pub final_results: Vec<RecordBatch>,
	pub telemetry: SchedulerTelemetry,
}

/// One completed attempt's telemetry, keyed by the task that produced it. The identity is
/// recorded by the scheduler at completion — the worker's payload already names it — so a
/// per-task figure can never be attributed to a task other than the one that ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskTelemetryRecord {
	pub identity: TaskIdentity,
	/// The worker this attempt actually ran on.
	///
	/// The scheduler has always known this at completion; it was simply not
	/// retained, so no artifact could say which worker ran which task. Carried
	/// through for ADR 554 Branch B, where the residual is consistent with
	/// off-path sibling execution under a limited worker pool — a claim that
	/// cannot be tested without task-to-worker identity.
	pub worker_id: WorkerId,
	pub telemetry: TaskTelemetry,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulerTelemetry {
	pub task_telemetry: Vec<TaskTelemetryRecord>,
	pub retry_count: u64,
	pub stale_rejection_count: u64,
	pub cancellation_cleanup_count: u64,
	/// ADR 626: every recovery step, in order, on the scheduler's own clock.
	pub recovery_events: Vec<RecoveryEvent>,
}

/// ADR 626: one recovery step, at `at_micros` since the scheduler was created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryEvent {
	pub at_micros: u64,
	pub kind: RecoveryEventKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryEventKind {
	/// The coordinator's own dispatch dial failed establishment with a liveness failure.
	EstablishmentTimedOut {
		worker: WorkerId,
		task: TaskIdentity,
		failure: crate::error::EstablishmentFailure,
	},
	/// A consumer's `ProducerUnreachable` report was bound to the accepted producer it names.
	ReportAccepted {
		consumer: TaskIdentity,
		producer: TaskIdentity,
		worker: WorkerId,
	},
	ConfirmationStarted {
		query: QueryId,
		worker: WorkerId,
	},
	ConfirmationEnded {
		query: QueryId,
		worker: WorkerId,
		outcome: ConfirmationOutcome,
	},
	/// A liveness confirmation arrived after another path had already resolved the suspicion.
	ConfirmationDiscarded {
		query: QueryId,
		worker: WorkerId,
	},
	Excluded {
		query: QueryId,
		worker: WorkerId,
	},
	/// A consumer's failure was link-specific; its one retry avoids this worker.
	LinkRetry {
		consumer: TaskIdentity,
		avoided: WorkerId,
	},
	/// A running attempt whose inputs were invalidated was superseded.
	Superseded {
		task: TaskIdentity,
	},
	/// A task attempt after the first was dispatched.
	ReplayDispatched {
		task: TaskIdentity,
		worker: WorkerId,
	},
	/// A stale outcome (invalidated, superseded, duplicate or closed) was ignored.
	StaleOutcome {
		task: TaskIdentity,
	},
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLossInvalidation {
	pub producers: Vec<InvalidatedTask>,
	pub consumers: Vec<InvalidatedTask>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerError {
	NoLiveWorker,
	TaskFailed {
		key: TaskKey,
		kind: TaskFailureKind,
		/// ADR 0633: whether the task's last attempt had passed rows on to the caller.
		passed_on: RowsPassedOn,
	},
	/// ADR 0633: the recovery experiment runs an accepted or an aborted attempt again without its
	/// outcome, so it cannot be used with a dispatcher that passes final batches on to the caller.
	/// Raised before anything is dispatched.
	RecoveryWithRowsPassedOn,
	NoProgress {
		blocked_stages: Vec<StageId>,
	},
	PartitionManifestMismatch {
		message: String,
	},
	Acceptance(String),
	/// ADR 626: an outcome or report that cannot belong to this query's state (never dispatched,
	/// from the wrong worker, or naming a producer that was not accepted). Raised before any state
	/// changes.
	ProtocolViolation {
		key: TaskKey,
		reason: String,
	},
	/// ADR 626: every live worker is excluded for this query.
	NoEligibleWorker {
		query_id: QueryId,
		excluded: Vec<WorkerId>,
	},
	/// ADR 626: a task exhausted its replacement attempts (all causes).
	ReplacementLimit {
		key: TaskKey,
	},
	/// ADR 626: excluding another worker would leave this query none.
	ExclusionLimit {
		query_id: QueryId,
		worker: WorkerId,
	},
	/// ADR 626: a confirmation was refused (or could not be made): terminal, never replay.
	ConfirmationRefused {
		worker: WorkerId,
		reason: String,
	},
}

struct TaskAttemptCompletion {
	key: TaskKey,
	identity: TaskIdentity,
	worker_id: WorkerId,
	/// Released on drop, so completion, failure, and cancellation are all covered
	/// without four manually synchronised decrements (ADR 555 §3, §4).
	#[allow(dead_code)]
	reservation: WorkerReservation,
	spec: TaskSpec,
	dispatch_wait_micros: u64,
	outcome: DispatchOutcome,
}

/// `None` when the attempt was retired (superseded) before it returned: its future was aborted,
/// which dropped its reservation and its local stream. Work already running on the peer is not
/// cancelled by this; its outcome, had it arrived, would have been fenced as stale.
type TaskAttemptFuture<'a> =
	Pin<Box<dyn Future<Output = Option<TaskAttemptCompletion>> + Send + 'a>>;
/// What the dispatch loop woke for.
enum LoopEvent {
	Completion(Option<TaskAttemptCompletion>),
	Confirmation((QueryId, WorkerId, ConfirmationOutcome)),
}

type ConfirmationFuture<'a> =
	Pin<Box<dyn Future<Output = (QueryId, WorkerId, ConfirmationOutcome)> + Send + 'a>>;

/// ADR 626: one query's recovery state. Query-local: it never touches another query or the
/// registry's membership, and it ends with the query.
#[derive(Debug, Default)]
struct QueryRecovery {
	excluded: BTreeSet<WorkerId>,
	/// Attempts dispatched per task, across every `dispatch_loop` call and every cause.
	attempts: HashMap<TaskKey, u32>,
	/// A consumer's one link-specific retry, and the worker that retry avoids.
	link_retried: HashMap<TaskKey, WorkerId>,
	/// Coalesced suspicions, one per suspected worker, held until their decision is applied.
	suspicions: HashMap<WorkerId, Suspicion>,
	/// Consumers whose report awaits a confirmation: not dispatched again until it is decided.
	parked: HashSet<TaskKey>,
}

#[derive(Debug, Default)]
struct Suspicion {
	started: bool,
	/// Every waiter, with the exact report association that justified it.
	consumers: Vec<ParkedConsumer>,
}

/// One consumer waiting on a confirmation, and the association its report was bound to.
#[derive(Debug)]
struct ParkedConsumer {
	identity: TaskIdentity,
	worker: WorkerId,
	kind: TaskFailureKind,
	producer: TaskKey,
	producer_attempt: AttemptId,
	producer_worker: WorkerId,
	producer_endpoint: String,
}

pub struct DistributedScheduler<Registry> {
	registry: Registry,
	state: TaskStateStore,
	accepted_manifests: HashMap<TaskKey, PartitionManifest>,
	task_dependencies: HashMap<TaskKey, Vec<PartitionAddress>>,
	runtime_filter_merges: HashMap<(QueryId, StageId), RuntimeFilterMerge>,
	telemetry: SchedulerTelemetry,
	max_in_flight_tasks: Option<usize>,
	/// ADR 626: the inputs of each running attempt, so an invalidation can supersede dependents.
	running_dependencies: HashMap<TaskIdentity, Vec<PartitionAddress>>,
	/// ADR 626: the recovery experiment; `None` keeps every recovery path off.
	recovery: Option<RecoveryExperiment>,
	query_recovery: HashMap<QueryId, QueryRecovery>,
	clock: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RuntimeFilterMerge {
	Active(crate::distributed::task::RuntimeFilterFragment),
	Dropped,
}

impl<Registry> DistributedScheduler<Registry>
where
	Registry: WorkerRegistry,
{
	pub fn new(registry: Registry) -> Self {
		Self {
			registry,
			state: TaskStateStore::new(),
			accepted_manifests: HashMap::new(),
			task_dependencies: HashMap::new(),
			runtime_filter_merges: HashMap::new(),
			telemetry: SchedulerTelemetry::default(),
			max_in_flight_tasks: None,
			running_dependencies: HashMap::new(),
			recovery: None,
			query_recovery: HashMap::new(),
			clock: Instant::now(),
		}
	}

	/// ADR 626: enable bounded recovery from unannounced worker loss for this scheduler's queries.
	pub fn with_recovery_experiment(mut self, experiment: RecoveryExperiment) -> Self {
		self.recovery = Some(experiment);
		self
	}

	/// ADR 626: the scheduler clock that `RecoveryEvent::at_micros` is measured on, read now. A
	/// caller records it at an instant of its own (a confirmed kill) so recovery events can be
	/// stated relative to that instant on one clock.
	pub fn recovery_clock_micros(&self) -> u64 {
		u64::try_from(self.clock.elapsed().as_micros()).unwrap_or(u64::MAX)
	}

	/// ADR 626: the recovery events so far, available whatever `dispatch_loop` returned.
	pub fn recovery_events(&self) -> &[RecoveryEvent] {
		&self.telemetry.recovery_events
	}

	/// ADR 626: drop a finished query's recovery state.
	pub fn finish_query(&mut self, query_id: QueryId) {
		self.query_recovery.remove(&query_id);
	}

	pub fn with_max_in_flight_tasks(mut self, max_in_flight_tasks: Option<usize>) -> Self {
		self.max_in_flight_tasks = max_in_flight_tasks.map(|limit| limit.max(1));
		self
	}

	pub fn state(&self) -> &TaskStateStore {
		&self.state
	}

	pub fn accepted_manifest(&self, key: TaskKey) -> Option<&PartitionManifest> {
		self.accepted_manifests.get(&key)
	}

	pub fn mark_worker_lost(&mut self, worker_id: WorkerId) -> WorkerLossInvalidation {
		self.registry.mark_lost(worker_id);
		self.invalidate_lost_worker(worker_id)
	}

	pub fn expire_worker_heartbeats(
		&mut self,
		now: UnixMillis,
		suspect_after: DurationMillis,
		lost_after: DurationMillis,
	) -> Vec<WorkerLossInvalidation> {
		self.registry
			.expire_heartbeats(now, suspect_after, lost_after)
			.into_iter()
			.map(|worker_id| self.invalidate_lost_worker(worker_id))
			.collect()
	}

	fn invalidate_lost_worker(&mut self, worker_id: WorkerId) -> WorkerLossInvalidation {
		let producers = self.state.invalidate_worker(worker_id);
		for task in &producers {
			self.accepted_manifests.remove(&task.key);
		}
		let consumers = self.invalidate_consumers_for_producers(&producers);
		WorkerLossInvalidation {
			producers,
			consumers,
		}
	}

	pub fn cancel_query(&mut self, query_id: QueryId) -> CancelledTaskCount {
		self.query_recovery.remove(&query_id);
		self.running_dependencies
			.retain(|identity, _| identity.query_id != query_id);
		self.accepted_manifests
			.retain(|key, _| key.query_id != query_id);
		self.task_dependencies
			.retain(|key, _| key.query_id != query_id);
		self.runtime_filter_merges
			.retain(|(merge_query_id, _), _| *merge_query_id != query_id);
		let cancelled = self.state.cancel_query(query_id);
		self.telemetry.cancellation_cleanup_count = self
			.telemetry
			.cancellation_cleanup_count
			.saturating_add(u64::try_from(cancelled.get()).unwrap_or(u64::MAX));
		cancelled
	}

	pub async fn dispatch_loop<D>(
		&mut self,
		stages: &[StagePlan],
		dispatcher: &D,
	) -> Result<SchedulerRun, SchedulerError>
	where
		D: TaskDispatcher + Send + Sync,
	{
		// ADR 0633: with the recovery experiment an accepted attempt is run again and a running one
		// is aborted, neither with an outcome that could say rows were passed on. Refused before
		// anything is dispatched.
		if self.recovery.is_some() && dispatcher.passes_on_final_batches() {
			return Err(SchedulerError::RecoveryWithRowsPassedOn);
		}
		let mut dispatched = Vec::new();
		// ADR 626: final batches are owned by the task that produced them, in acceptance order;
		// an invalidated final task's batches are dropped before the run is returned.
		let mut final_results: Vec<(TaskKey, Vec<RecordBatch>)> = Vec::new();
		let mut completed_tasks = BTreeSet::new();
		// The current in-flight attempt of each task. A superseded attempt's future may still be
		// running; its outcome is fenced when it returns.
		let mut in_flight_keys: HashMap<TaskKey, TaskIdentity> = HashMap::new();
		let mut in_flight: FuturesUnordered<TaskAttemptFuture<'_>> = FuturesUnordered::new();
		// ADR 626: confirmations owned by this loop; dropped with it, nothing detached.
		let mut confirming: FuturesUnordered<ConfirmationFuture<'_>> = FuturesUnordered::new();
		// ADR 626: one abort handle per in-flight attempt, so a superseded attempt is retired:
		// its slot and reservation are released instead of occupying the frontier indefinitely.
		let mut retirements: HashMap<TaskIdentity, futures::future::AbortHandle> = HashMap::new();
		let mut attempts_spawned = HashMap::<TaskKey, u32>::new();
		let retry_limits = stages
			.iter()
			.flat_map(|stage| {
				stage.tasks.iter().map(|task| {
					(
						TaskKey::from_identity(task.spec.identity),
						task.retry_policy.max_attempts.get(),
					)
				})
			})
			.collect::<HashMap<_, _>>();
		let expected_task_count = stages.iter().map(|stage| stage.tasks.len()).sum::<usize>();

		while completed_tasks.len() < expected_task_count {
			let mut admitted = false;
			let mut blocked_stages = BTreeSet::new();

			'stage_scan: for stage in stages {
				if !self.in_flight_capacity_available(in_flight.len()) {
					break;
				}
				if self.stage_requires_stage_barrier(stage, stages)
					&& !self.stage_barrier_open(&stage.upstream_stages, stages)
				{
					blocked_stages.insert(stage.stage_id);
					continue;
				}

				for task in &stage.tasks {
					if !self.in_flight_capacity_available(in_flight.len()) {
						break 'stage_scan;
					}
					let key = TaskKey::from_identity(task.spec.identity);
					if completed_tasks.contains(&key)
						|| in_flight_keys.contains_key(&key)
						|| self.is_parked(key)
					{
						continue;
					}
					match self.state.acceptance_state(key) {
						AcceptanceState::Open => {}
						AcceptanceState::Invalidated { .. } => {
							self.state
								.reopen_invalidated(key)
								.map_err(|err| SchedulerError::Acceptance(format!("{err:?}")))?
						}
						AcceptanceState::LiveAccepted { .. }
							if matches!(
								task.spec.output,
								TaskOutputBinding::ShuffleProducer { .. }
							) =>
						{
							completed_tasks.insert(key);
							continue;
						}
						AcceptanceState::LiveAccepted { .. }
						| AcceptanceState::Failed { .. }
						| AcceptanceState::Cancelled => continue,
					}

					if !self.task_ready_for_dispatch(stage, task, stages) {
						blocked_stages.insert(stage.stage_id);
						continue;
					}

					// ADR 555 §3: acquisition yields an owned reservation, and the
					// increment happens under the registry's write lock so the next
					// selector sees it. Affinity still wins when its worker is live
					// (§5); only the fallback consults load. ADR 626: both honour the
					// query's exclusions.
					let reservation = self.place(stage, task, stages, key)?;
					let worker_id = reservation.worker_id();
					let worker = self
						.registry
						.resolve(worker_id)
						.ok_or(SchedulerError::NoLiveWorker)?;
					let attempt_id = self
						.state
						.pending_attempt(key)
						.map(|identity| identity.attempt_id)
						.unwrap_or_else(AttemptId::first);
					self.count_recovery_attempt(key.attempt(attempt_id), worker_id)?;
					let mut spec = self.materialize_task_spec(task.spec.clone(), stages)?;
					spec.identity = TaskIdentity::new(
						spec.identity.query_id,
						spec.identity.stage_id,
						spec.identity.task_id,
						attempt_id,
					);
					self.state.spawn_attempt(spec.identity);
					self.state
						.set_attempt_state(spec.identity, AttemptState::Dispatched { worker_id });
					self.state
						.set_attempt_state(spec.identity, AttemptState::Running { worker_id });
					self.running_dependencies
						.insert(spec.identity, task_dependencies(&spec));
					dispatched.push(spec.identity);
					in_flight_keys.insert(key, spec.identity);
					*attempts_spawned.entry(key).or_default() += 1;
					admitted = true;

					let dispatch_span = crate::telemetry::dispatch_span(&spec);
					if let Some(trace_context) = crate::telemetry::dispatch_trace_context(&spec) {
						spec.context.trace_context = Some(trace_context);
					}
					let (retire, registration) = futures::future::AbortHandle::new_pair();
					retirements.insert(spec.identity, retire);
					let attempt = async move {
						// The future is the reservation's single owner. An early `?`
						// from this loop drops `in_flight`, dropping pending futures
						// and releasing their reservations — no manual path needed.
						let reservation = reservation;
						let dispatch_started = Instant::now();
						let outcome = dispatcher
							.dispatch(&worker, &spec)
							.instrument(dispatch_span)
							.await;
						TaskAttemptCompletion {
							key,
							identity: spec.identity,
							worker_id,
							// Carried out so the reservation is released when the
							// completion is handled or dropped, whichever happens —
							// covering every terminal outcome by ownership.
							reservation,
							spec,
							dispatch_wait_micros: duration_micros(dispatch_started),
							outcome,
						}
					};
					in_flight.push(Box::pin(
						futures::future::Abortable::new(attempt, registration).map(Result::ok),
					));
				}
			}

			if completed_tasks.len() >= expected_task_count {
				break;
			}
			if in_flight.is_empty() && confirming.is_empty() {
				if admitted {
					continue;
				}
				return Err(SchedulerError::NoProgress {
					blocked_stages: blocked_stages.into_iter().collect(),
				});
			}

			// With no confirmation pending this is the plain in-flight frontier. While one is
			// pending, `biased` applies ready task outcomes before confirmation results, so every
			// report that is already in has joined its suspicion before that suspicion is decided.
			let next = if confirming.is_empty() {
				match in_flight.next().await {
					Some(completion) => LoopEvent::Completion(completion),
					None => continue,
				}
			} else {
				tokio::select! {
					biased;
					Some(completion) = in_flight.next(), if !in_flight.is_empty() => {
						LoopEvent::Completion(completion)
					}
					Some(decided) = confirming.next() => LoopEvent::Confirmation(decided),
				}
			};
			match next {
				// A retired attempt: nothing to apply; its slot is already free.
				LoopEvent::Completion(None) => {}
				LoopEvent::Completion(Some(completion)) => {
					retirements.remove(&completion.identity);
					if in_flight_keys.get(&completion.key) == Some(&completion.identity) {
						in_flight_keys.remove(&completion.key);
					}
					let suspected = self.accept_dispatch_outcome(
						completion,
						stages,
						&mut completed_tasks,
						&attempts_spawned,
						&retry_limits,
						&mut final_results,
					)?;
					for (query_id, worker_id) in suspected {
						confirming.push(self.start_confirmation(dispatcher, query_id, worker_id));
					}
				}
				LoopEvent::Confirmation((query_id, worker_id, outcome)) => {
					let superseded = self.apply_confirmation(
						query_id,
						worker_id,
						outcome,
						&mut completed_tasks,
						&mut final_results,
						&mut in_flight_keys,
					)?;
					for identity in superseded {
						if let Some(retire) = retirements.remove(&identity) {
							retire.abort();
						}
					}
				}
			}
		}

		Ok(SchedulerRun {
			dispatched,
			accepted_manifests: self.accepted_manifests.clone(),
			final_results: final_results
				.into_iter()
				.flat_map(|(_, batches)| batches)
				.collect(),
			telemetry: self.telemetry.clone(),
		})
	}

	fn in_flight_capacity_available(&self, in_flight_count: usize) -> bool {
		match self.max_in_flight_tasks {
			Some(limit) => in_flight_count < limit,
			None => true,
		}
	}

	fn preferred_live_consumer_worker(
		&self,
		stage: &StagePlan,
		task: &TaskPlan,
		stages: &[StagePlan],
	) -> Option<WorkerId> {
		if let Some(worker_id) = self.live_input_worker_for_all_shuffle_inputs(&task.spec, stages) {
			return Some(worker_id);
		}
		if stage.upstream_stages.len() != 1 || !is_streamable_shuffle_consumer(&task.spec) {
			return None;
		}
		let mut shuffle_inputs = task.spec.inputs.iter().filter_map(|input| {
			let TaskInputBinding::ShuffleConsumer {
				producer_stage_id, ..
			} = input
			else {
				return None;
			};
			Some(*producer_stage_id)
		});
		let producer_stage_id = shuffle_inputs.next()?;
		if shuffle_inputs.next().is_some() {
			return None;
		}
		let producers = expected_producer_tasks(stages, producer_stage_id)?;
		if producers.len() != 1 {
			return None;
		}
		let producer = producers.first()?;
		if !is_streamable_exchange_producer(&producer.spec) {
			return None;
		}
		self.state
			.running_attempt(TaskKey::from_identity(producer.spec.identity))
			.map(|(_, worker_id)| worker_id)
	}

	fn accept_dispatch_outcome(
		&mut self,
		completion: TaskAttemptCompletion,
		stages: &[StagePlan],
		completed_tasks: &mut BTreeSet<TaskKey>,
		attempts_spawned: &HashMap<TaskKey, u32>,
		retry_limits: &HashMap<TaskKey, u32>,
		final_results: &mut Vec<(TaskKey, Vec<RecordBatch>)>,
	) -> Result<Vec<(QueryId, WorkerId)>, SchedulerError> {
		let key = completion.key;
		let identity = completion.identity;
		self.running_dependencies.remove(&identity);
		// ADR 626: one validated transition. The outcome is classified before anything changes:
		// a stale outcome is ignored, a violation is raised, only the current attempt applies.
		match self
			.state
			.outcome_disposition(identity, completion.worker_id)
		{
			OutcomeDisposition::Current => {}
			OutcomeDisposition::Stale => {
				self.telemetry.stale_rejection_count =
					self.telemetry.stale_rejection_count.saturating_add(1);
				self.record_event(RecoveryEventKind::StaleOutcome { task: identity });
				return Ok(Vec::new());
			}
			OutcomeDisposition::Unknown => {
				return Err(SchedulerError::ProtocolViolation {
					key,
					reason: format!(
						"an outcome for attempt {} that was never dispatched",
						identity.attempt_id.get()
					),
				});
			}
			OutcomeDisposition::WrongWorker => {
				return Err(SchedulerError::ProtocolViolation {
					key,
					reason: format!(
						"an outcome for attempt {} from a worker it was not dispatched to",
						identity.attempt_id.get()
					),
				});
			}
		}
		let spec = completion.spec;
		let dispatch_span = crate::telemetry::dispatch_span(&spec);
		match completion.outcome {
			DispatchOutcome::Completed(output) => {
				self.accept_dispatch_completion(
					&spec,
					stages,
					completion.worker_id,
					key,
					output,
					Vec::new(),
					final_results,
				)?;
				self.refresh_drained_producers(stages);
				completed_tasks.insert(key);
				Ok(Vec::new())
			}
			DispatchOutcome::CompletedWithBatches { output, batches } => {
				self.accept_dispatch_completion(
					&spec,
					stages,
					completion.worker_id,
					key,
					output,
					batches,
					final_results,
				)?;
				self.refresh_drained_producers(stages);
				completed_tasks.insert(key);
				Ok(Vec::new())
			}
			DispatchOutcome::CompletedWithTelemetry {
				output,
				batches,
				mut telemetry,
			} => {
				telemetry.phases.dispatch_wait_micros = telemetry
					.phases
					.dispatch_wait_micros
					.saturating_add(completion.dispatch_wait_micros);
				self.telemetry.task_telemetry.push(TaskTelemetryRecord {
					identity: completion.identity,
					worker_id: completion.worker_id,
					telemetry,
				});
				self.accept_dispatch_completion(
					&spec,
					stages,
					completion.worker_id,
					key,
					output,
					batches,
					final_results,
				)?;
				self.refresh_drained_producers(stages);
				completed_tasks.insert(key);
				Ok(Vec::new())
			}
			DispatchOutcome::Failed(kind) => self.accept_failure(
				key,
				identity,
				completion.worker_id,
				&spec,
				attempts_spawned,
				retry_limits,
				&dispatch_span,
				kind,
			),
			DispatchOutcome::FailedWithTelemetry {
				kind,
				mut telemetry,
			} => {
				telemetry.phases.dispatch_wait_micros = telemetry
					.phases
					.dispatch_wait_micros
					.saturating_add(completion.dispatch_wait_micros);
				self.telemetry.task_telemetry.push(TaskTelemetryRecord {
					identity: completion.identity,
					worker_id: completion.worker_id,
					telemetry,
				});
				self.accept_failure(
					key,
					identity,
					completion.worker_id,
					&spec,
					attempts_spawned,
					retry_limits,
					&dispatch_span,
					kind,
				)
			}
			DispatchOutcome::FailedAfterRows { kind } => {
				// ADR 0633: terminal whatever the kind and however many attempts are left. A
				// second attempt would send the rows again.
				crate::telemetry::record_task_failure(&dispatch_span, &kind);
				self.record_dispatch_failure(&kind);
				Err(self.fail_task_terminally(key, identity, kind, RowsPassedOn::Yes))
			}
			DispatchOutcome::WorkerUnreachable { failure, .. } => {
				self.handle_worker_unreachable(
					key,
					identity,
					completion.worker_id,
					failure,
					attempts_spawned,
					retry_limits,
					&dispatch_span,
				)?;
				Ok(Vec::new())
			}
		}
	}

	#[allow(clippy::too_many_arguments)]
	fn accept_failure(
		&mut self,
		key: TaskKey,
		identity: TaskIdentity,
		worker_id: WorkerId,
		spec: &TaskSpec,
		attempts_spawned: &HashMap<TaskKey, u32>,
		retry_limits: &HashMap<TaskKey, u32>,
		dispatch_span: &tracing::Span,
		kind: TaskFailureKind,
	) -> Result<Vec<(QueryId, WorkerId)>, SchedulerError> {
		if self.recovery.is_some() && matches!(kind, TaskFailureKind::ProducerUnreachable { .. }) {
			crate::telemetry::record_task_failure(dispatch_span, &kind);
			return self.handle_producer_unreachable(key, identity, worker_id, spec, kind);
		}
		self.accept_dispatch_failure(
			key,
			identity,
			attempts_spawned,
			retry_limits,
			dispatch_span,
			kind,
		)?;
		Ok(Vec::new())
	}

	fn is_parked(&self, key: TaskKey) -> bool {
		self.query_recovery
			.get(&key.query_id)
			.is_some_and(|recovery| recovery.parked.contains(&key))
	}

	fn record_event(&mut self, kind: RecoveryEventKind) {
		let at_micros = u64::try_from(self.clock.elapsed().as_micros()).unwrap_or(u64::MAX);
		self.telemetry
			.recovery_events
			.push(RecoveryEvent { at_micros, kind });
	}

	/// ADR 626: the workers a task must not be placed on: the query's exclusions, plus the worker
	/// a link-specific retry avoids.
	fn excluded_for(&self, key: TaskKey) -> BTreeSet<WorkerId> {
		let Some(recovery) = self.query_recovery.get(&key.query_id) else {
			return BTreeSet::new();
		};
		let mut excluded = recovery.excluded.clone();
		if let Some(worker) = recovery.link_retried.get(&key) {
			excluded.insert(*worker);
		}
		excluded
	}

	/// Placement for one task: affinity first, then the registry's fallback, both outside the
	/// task's exclusions. An excluded worker is never used, whatever a registry returns.
	fn place(
		&self,
		stage: &StagePlan,
		task: &TaskPlan,
		stages: &[StagePlan],
		key: TaskKey,
	) -> Result<WorkerReservation, SchedulerError> {
		let excluded = self.excluded_for(key);
		if let Some(reservation) = self
			.preferred_live_consumer_worker(stage, task, stages)
			.filter(|worker_id| !excluded.contains(worker_id))
			.and_then(|worker_id| self.registry.reserve(worker_id))
		{
			return Ok(reservation);
		}
		if let Some(reservation) = self
			.registry
			.select_and_reserve_excluding(&PlacementHints, &excluded)
			.filter(|reservation| !excluded.contains(&reservation.worker_id()))
		{
			return Ok(reservation);
		}
		if excluded.is_empty() {
			Err(SchedulerError::NoLiveWorker)
		} else {
			Err(SchedulerError::NoEligibleWorker {
				query_id: key.query_id,
				excluded: excluded.into_iter().collect(),
			})
		}
	}

	/// ADR 626: counts a dispatch against the task's replacement limit (all causes) and records a
	/// replay. Off without the recovery experiment.
	fn count_recovery_attempt(
		&mut self,
		identity: TaskIdentity,
		worker_id: WorkerId,
	) -> Result<(), SchedulerError> {
		if self.recovery.is_none() {
			return Ok(());
		}
		let key = TaskKey::from_identity(identity);
		let attempts = self
			.query_recovery
			.entry(key.query_id)
			.or_default()
			.attempts
			.entry(key)
			.or_insert(0);
		if *attempts > REPLACEMENT_LIMIT {
			return Err(SchedulerError::ReplacementLimit { key });
		}
		*attempts += 1;
		if *attempts > 1 {
			self.record_event(RecoveryEventKind::ReplayDispatched {
				task: identity,
				worker: worker_id,
			});
		}
		Ok(())
	}

	fn start_confirmation<'a, D>(
		&mut self,
		dispatcher: &'a D,
		query_id: QueryId,
		worker_id: WorkerId,
	) -> ConfirmationFuture<'a>
	where
		D: TaskDispatcher + Send + Sync,
	{
		self.record_event(RecoveryEventKind::ConfirmationStarted {
			query: query_id,
			worker: worker_id,
		});
		let deadline = self
			.recovery
			.map(|experiment| experiment.confirmation_deadline())
			.expect("a confirmation starts only under the recovery experiment");
		let entry = self.registry.resolve(worker_id);
		Box::pin(async move {
			let outcome = match entry {
				Some(entry) => dispatcher.confirm_worker(&entry, deadline).await,
				None => ConfirmationOutcome::Refused {
					reason: "the suspected worker is not in the registry".to_string(),
				},
			};
			(query_id, worker_id, outcome)
		})
	}

	/// ADR 626: excludes a worker from one query's placement (never from the registry).
	fn exclude_worker(
		&mut self,
		query_id: QueryId,
		worker_id: WorkerId,
	) -> Result<(), SchedulerError> {
		let workers = self.registry.list().len();
		let recovery = self.query_recovery.entry(query_id).or_default();
		if recovery.excluded.contains(&worker_id) {
			return Ok(());
		}
		if recovery.excluded.len() + 1 > workers.saturating_sub(1) {
			return Err(SchedulerError::ExclusionLimit {
				query_id,
				worker: worker_id,
			});
		}
		recovery.excluded.insert(worker_id);
		self.record_event(RecoveryEventKind::Excluded {
			query: query_id,
			worker: worker_id,
		});
		Ok(())
	}

	/// Marks a failed attempt retryable and opens the task's next attempt (counted at dispatch).
	fn respawn_failed(&mut self, identity: TaskIdentity, kind: TaskFailureKind) {
		self.telemetry.retry_count = self.telemetry.retry_count.saturating_add(1);
		self.state
			.set_attempt_state(identity, AttemptState::FailedRetryable { kind });
		let key = TaskKey::from_identity(identity);
		if self.state.pending_attempt(key).is_none() {
			self.state
				.spawn_attempt(key.attempt(identity.attempt_id.next()));
		}
	}

	/// ADR 626, the dispatch-target path: the coordinator's own dial timed out. The worker is
	/// excluded from this query's placement only; its accepted manifests are not touched.
	#[allow(clippy::too_many_arguments)]
	fn handle_worker_unreachable(
		&mut self,
		key: TaskKey,
		identity: TaskIdentity,
		worker_id: WorkerId,
		failure: crate::error::EstablishmentFailure,
		attempts_spawned: &HashMap<TaskKey, u32>,
		retry_limits: &HashMap<TaskKey, u32>,
		dispatch_span: &tracing::Span,
	) -> Result<(), SchedulerError> {
		let kind = TaskFailureKind::TaskFailed {
			reason: format!("worker unreachable: {failure}"),
			retryable: true,
		};
		if self.recovery.is_none() {
			return self.accept_dispatch_failure(
				key,
				identity,
				attempts_spawned,
				retry_limits,
				dispatch_span,
				kind,
			);
		}
		crate::telemetry::record_task_failure(dispatch_span, &kind);
		self.record_event(RecoveryEventKind::EstablishmentTimedOut {
			worker: worker_id,
			task: identity,
			failure,
		});
		self.exclude_worker(key.query_id, worker_id)?;
		self.respawn_failed(identity, kind);
		Ok(())
	}

	/// ADR 626, the consumer-report path: bind the report to the accepted producer it names, park
	/// the consumer, and coalesce one confirmation per suspected worker.
	fn handle_producer_unreachable(
		&mut self,
		key: TaskKey,
		identity: TaskIdentity,
		worker_id: WorkerId,
		spec: &TaskSpec,
		kind: TaskFailureKind,
	) -> Result<Vec<(QueryId, WorkerId)>, SchedulerError> {
		let TaskFailureKind::ProducerUnreachable {
			producer_worker,
			producer_endpoint,
			address,
			failure,
			..
		} = &kind
		else {
			unreachable!("called only for ProducerUnreachable");
		};
		let violation = |reason: &str| {
			Err(SchedulerError::ProtocolViolation {
				key,
				reason: reason.to_string(),
			})
		};
		if !failure.is_liveness() {
			return violation("a ProducerUnreachable report must carry a liveness failure");
		}
		if address.query_id != key.query_id {
			return violation("the report names another query's partition");
		}
		if !task_dependencies(spec).contains(address) {
			return violation("the report names a partition its consumer attempt was not given");
		}
		let producer_key = TaskKey::new(
			address.query_id,
			address.producer_stage_id,
			address.producer_task_id,
		);
		let waiter = ParkedConsumer {
			identity,
			worker: worker_id,
			kind: kind.clone(),
			producer: producer_key,
			producer_attempt: address.attempt_id,
			producer_worker: *producer_worker,
			producer_endpoint: producer_endpoint.clone(),
		};
		if !self.association_current(&waiter) {
			return violation("the report does not name the currently accepted producer");
		}
		let producer_worker = *producer_worker;
		self.record_event(RecoveryEventKind::ReportAccepted {
			consumer: identity,
			producer: producer_key.attempt(address.attempt_id),
			worker: producer_worker,
		});
		// Parked: failed, but not reopened until the confirmation decides.
		self.state
			.set_attempt_state(identity, AttemptState::FailedRetryable { kind });
		let recovery = self.query_recovery.entry(key.query_id).or_default();
		recovery.parked.insert(key);
		let suspicion = recovery.suspicions.entry(producer_worker).or_default();
		suspicion.consumers.push(waiter);
		if suspicion.started {
			return Ok(Vec::new());
		}
		suspicion.started = true;
		Ok(vec![(key.query_id, producer_worker)])
	}

	/// The producer a waiter's report named is still the accepted one, on the same worker and
	/// endpoint.
	fn association_current(&self, waiter: &ParkedConsumer) -> bool {
		let manifest_bound =
			self.accepted_manifests
				.get(&waiter.producer)
				.is_some_and(|manifest| {
					manifest.attempt_id == waiter.producer_attempt
						&& manifest.producer_worker_id == waiter.producer_worker
						&& manifest.producer_endpoint.as_str() == waiter.producer_endpoint
				});
		manifest_bound
			&& matches!(
				self.state.acceptance_state(waiter.producer),
				AcceptanceState::LiveAccepted { attempt_id, worker_id: accepted_on, .. }
					if attempt_id == waiter.producer_attempt && accepted_on == waiter.producer_worker
			)
	}

	/// A parked consumer is still current: its failed attempt is the task's newest and the task
	/// is still open.
	fn parked_still_current(&self, identity: TaskIdentity) -> bool {
		let key = TaskKey::from_identity(identity);
		matches!(
			self.state.attempt_state(identity),
			Some(AttemptState::FailedRetryable { .. })
		) && self.state.pending_attempt(key).is_none()
			&& self.state.running_attempt(key).is_none()
			&& matches!(self.state.acceptance_state(key), AcceptanceState::Open)
	}

	/// ADR 626: apply a confirmation, fenced. Every waiter's consumer and report association is
	/// checked again against the current state before ANY outcome acts; only current waiters
	/// count. A confirmation with none left is discarded: no exclusion, retry or refusal.
	/// Returns the running attempts it superseded, for the loop to retire.
	#[allow(clippy::too_many_arguments)]
	fn apply_confirmation(
		&mut self,
		query_id: QueryId,
		worker_id: WorkerId,
		outcome: ConfirmationOutcome,
		completed_tasks: &mut BTreeSet<TaskKey>,
		final_results: &mut Vec<(TaskKey, Vec<RecordBatch>)>,
		in_flight_keys: &mut HashMap<TaskKey, TaskIdentity>,
	) -> Result<Vec<TaskIdentity>, SchedulerError> {
		self.record_event(RecoveryEventKind::ConfirmationEnded {
			query: query_id,
			worker: worker_id,
			outcome: outcome.clone(),
		});
		let Some(suspicion) = self
			.query_recovery
			.get_mut(&query_id)
			.and_then(|recovery| recovery.suspicions.remove(&worker_id))
		else {
			return Ok(Vec::new());
		};
		// The decision releases every consumer it held, whatever it is.
		if let Some(recovery) = self.query_recovery.get_mut(&query_id) {
			for consumer in &suspicion.consumers {
				recovery
					.parked
					.remove(&TaskKey::from_identity(consumer.identity));
			}
		}
		let mut current = Vec::new();
		for waiter in suspicion.consumers {
			let consumer_current = self.parked_still_current(waiter.identity);
			if consumer_current && self.association_current(&waiter) {
				current.push(waiter);
			} else if consumer_current {
				// Its producer was replaced by another path: the replacement owns its progress.
				self.respawn_failed(waiter.identity, waiter.kind);
			}
		}
		if current.is_empty() {
			self.record_event(RecoveryEventKind::ConfirmationDiscarded {
				query: query_id,
				worker: worker_id,
			});
			return Ok(Vec::new());
		}
		match outcome {
			ConfirmationOutcome::Refused { reason } => Err(SchedulerError::ConfirmationRefused {
				worker: worker_id,
				reason,
			}),
			ConfirmationOutcome::Unsupported => Err(SchedulerError::ConfirmationRefused {
				worker: worker_id,
				reason: "this dispatcher cannot confirm".to_string(),
			}),
			ConfirmationOutcome::Acknowledged { .. } => {
				// Link-specific: each consumer gets one retry on another worker, then terminal.
				for waiter in current {
					let key = TaskKey::from_identity(waiter.identity);
					let recovery = self.query_recovery.entry(query_id).or_default();
					if recovery.link_retried.contains_key(&key) {
						self.state.set_attempt_state(
							waiter.identity,
							AttemptState::FailedTerminal {
								kind: waiter.kind.clone(),
							},
						);
						self.state.fail_task(key, waiter.kind.clone());
						return Err(SchedulerError::TaskFailed {
							key,
							kind: waiter.kind,
							passed_on: RowsPassedOn::No,
						});
					}
					recovery.link_retried.insert(key, waiter.worker);
					self.record_event(RecoveryEventKind::LinkRetry {
						consumer: waiter.identity,
						avoided: waiter.worker,
					});
					self.respawn_failed(waiter.identity, waiter.kind);
				}
				Ok(Vec::new())
			}
			ConfirmationOutcome::Liveness { .. } => {
				self.exclude_worker(query_id, worker_id)?;
				let superseded = self.invalidate_query_worker(
					query_id,
					worker_id,
					completed_tasks,
					final_results,
					in_flight_keys,
				);
				for waiter in current {
					self.respawn_failed(waiter.identity, waiter.kind);
				}
				Ok(superseded)
			}
		}
	}

	/// ADR 626: invalidate everything this query has accepted on `worker_id` (query-scoped, never
	/// `mark_worker_lost`), then its whole dependency closure with ONE worklist: every newly
	/// invalidated accepted attempt and every newly superseded running attempt is fed back into
	/// both accepted-dependent discovery (`task_dependencies`) and running-dependent discovery
	/// (`running_dependencies`, which covers live inputs) until nothing grows. Every invalidated
	/// task's manifest, recorded inputs, completion and final batches are retired. Returns every
	/// superseded running attempt, for the loop to retire. Unrelated tasks are untouched.
	fn invalidate_query_worker(
		&mut self,
		query_id: QueryId,
		worker_id: WorkerId,
		completed_tasks: &mut BTreeSet<TaskKey>,
		final_results: &mut Vec<(TaskKey, Vec<RecordBatch>)>,
		in_flight_keys: &mut HashMap<TaskKey, TaskIdentity>,
	) -> Vec<TaskIdentity> {
		let mut invalidated = self.state.invalidate_worker_in_query(query_id, worker_id);
		let mut frontier = invalidated
			.iter()
			.map(|task| (task.key, task.invalidated_attempt))
			.collect::<HashSet<_>>();
		let mut superseded = Vec::new();
		while !frontier.is_empty() {
			let mut next = HashSet::new();
			// Accepted tasks that read the frontier.
			for task in self.invalidate_accepted_dependents(&frontier) {
				next.insert((task.key, task.invalidated_attempt));
				invalidated.push(task);
			}
			// Running attempts that read the frontier.
			let running = self
				.running_dependencies
				.iter()
				.filter(|(identity, dependencies)| {
					identity.query_id == query_id
						&& dependencies.iter().any(|dependency| {
							frontier.contains(&(
								TaskKey::new(
									dependency.query_id,
									dependency.producer_stage_id,
									dependency.producer_task_id,
								),
								dependency.attempt_id,
							))
						})
				})
				.map(|(identity, _)| *identity)
				.collect::<Vec<_>>();
			for identity in running {
				self.running_dependencies.remove(&identity);
				if self.state.supersede_attempt(identity).is_some() {
					let key = TaskKey::from_identity(identity);
					if in_flight_keys.get(&key) == Some(&identity) {
						in_flight_keys.remove(&key);
					}
					next.insert((key, identity.attempt_id));
					superseded.push(identity);
					self.record_event(RecoveryEventKind::Superseded { task: identity });
				}
			}
			frontier = next;
		}
		for task in &invalidated {
			self.accepted_manifests.remove(&task.key);
			self.task_dependencies.remove(&task.key);
			completed_tasks.remove(&task.key);
			final_results.retain(|(key, _)| *key != task.key);
		}
		superseded
	}

	fn accept_dispatch_failure(
		&mut self,
		key: TaskKey,
		identity: TaskIdentity,
		attempts_spawned: &HashMap<TaskKey, u32>,
		retry_limits: &HashMap<TaskKey, u32>,
		dispatch_span: &tracing::Span,
		kind: TaskFailureKind,
	) -> Result<(), SchedulerError> {
		crate::telemetry::record_task_failure(dispatch_span, &kind);
		self.record_dispatch_failure(&kind);
		let retryable = failure_retryable(&kind);
		if retryable
			&& attempts_spawned.get(&key).copied().unwrap_or_default()
				< retry_limits.get(&key).copied().unwrap_or(1)
		{
			self.telemetry.retry_count = self.telemetry.retry_count.saturating_add(1);
			self.state
				.set_attempt_state(identity, AttemptState::FailedRetryable { kind });
			self.state
				.spawn_attempt(key.attempt(identity.attempt_id.next()));
			return Ok(());
		}

		Err(self.fail_task_terminally(key, identity, kind, RowsPassedOn::No))
	}

	fn fail_task_terminally(
		&mut self,
		key: TaskKey,
		identity: TaskIdentity,
		kind: TaskFailureKind,
		passed_on: RowsPassedOn,
	) -> SchedulerError {
		self.state.set_attempt_state(
			identity,
			AttemptState::FailedTerminal { kind: kind.clone() },
		);
		self.state.fail_task(key, kind.clone());
		SchedulerError::TaskFailed {
			key,
			kind,
			passed_on,
		}
	}

	fn record_dispatch_failure(&mut self, kind: &TaskFailureKind) {
		if task_failure_is_stale_rejection(kind) {
			self.telemetry.stale_rejection_count =
				self.telemetry.stale_rejection_count.saturating_add(1);
		}
	}

	#[allow(clippy::too_many_arguments)]
	fn accept_dispatch_completion(
		&mut self,
		spec: &TaskSpec,
		stages: &[StagePlan],
		worker_id: crate::distributed::identity::WorkerId,
		key: TaskKey,
		output: TaskCompletionOutput,
		result_batches: Vec<RecordBatch>,
		final_results: &mut Vec<(TaskKey, Vec<RecordBatch>)>,
	) -> Result<(), SchedulerError> {
		let identity = spec.identity;
		self.state
			.set_attempt_state(identity, AttemptState::Completed { worker_id });
		self.state
			.accept_completed(identity, worker_id)
			.map_err(|err| SchedulerError::Acceptance(format!("{err:?}")))?;
		match output {
			TaskCompletionOutput::FinalResult { .. } => {
				final_results.push((key, result_batches));
			}
			TaskCompletionOutput::ShuffleProducer { mut manifest } => {
				self.maybe_attach_runtime_filter_fragment(
					spec,
					stages,
					&result_batches,
					&mut manifest,
				)?;
				self.accepted_manifests.insert(key, manifest);
			}
		}
		let dependencies = task_dependencies(spec);
		if dependencies.is_empty() {
			self.task_dependencies.remove(&key);
		} else {
			self.task_dependencies.insert(key, dependencies);
		}
		Ok(())
	}

	fn invalidate_consumers_for_producers(
		&mut self,
		producers: &[InvalidatedTask],
	) -> Vec<InvalidatedTask> {
		let invalidated_producers = producers
			.iter()
			.map(|producer| (producer.key, producer.invalidated_attempt))
			.collect::<HashSet<_>>();
		self.invalidate_accepted_dependents(&invalidated_producers)
	}

	/// Invalidates every accepted task whose recorded inputs read one of these attempts.
	fn invalidate_accepted_dependents(
		&mut self,
		invalidated_producers: &HashSet<(TaskKey, AttemptId)>,
	) -> Vec<InvalidatedTask> {
		if invalidated_producers.is_empty() {
			return Vec::new();
		}

		let consumer_keys = self
			.task_dependencies
			.iter()
			.filter(|(_, dependencies)| {
				dependencies.iter().any(|dependency| {
					invalidated_producers.contains(&(
						TaskKey::new(
							dependency.query_id,
							dependency.producer_stage_id,
							dependency.producer_task_id,
						),
						dependency.attempt_id,
					))
				})
			})
			.map(|(key, _)| *key)
			.collect::<Vec<_>>();

		let mut consumers = Vec::new();
		for key in consumer_keys {
			self.task_dependencies.remove(&key);
			if let Some(invalidated_task) = self.state.invalidate_task(key) {
				consumers.push(invalidated_task);
			}
		}
		consumers
	}

	fn stage_requires_stage_barrier(&self, stage: &StagePlan, stages: &[StagePlan]) -> bool {
		let upstreams_all_streamable_producers = stage
			.upstream_stages
			.iter()
			.all(|upstream| is_live_publishing_producer_stage(*upstream, stages));
		let streamable_both = stage.upstream_stages.len() > 1 && upstreams_all_streamable_producers;
		(stage.upstream_stages.len() != 1 && !streamable_both)
			|| stage.tasks.iter().any(|task| {
				!task
					.spec
					.inputs
					.iter()
					.any(|input| matches!(input, TaskInputBinding::ShuffleConsumer { .. }))
			})
	}

	fn task_ready_for_dispatch(
		&self,
		stage: &StagePlan,
		task: &TaskPlan,
		stages: &[StagePlan],
	) -> bool {
		if stage.upstream_stages.is_empty() {
			return true;
		}
		let upstreams_all_streamable_producers = stage
			.upstream_stages
			.iter()
			.all(|upstream| is_live_publishing_producer_stage(*upstream, stages));
		let streamable_both = stage.upstream_stages.len() > 1 && upstreams_all_streamable_producers;
		let live_eligible = !contains_broadcast_join(&task.spec.plan)
			&& ((stage.upstream_stages.len() == 1 && is_streamable_shuffle_consumer(&task.spec))
				|| streamable_both);
		if !live_eligible {
			return self.shuffle_inputs_fully_sealed(&task.spec, stages);
		}
		if streamable_both {
			return self
				.live_input_worker_for_all_shuffle_inputs(&task.spec, stages)
				.is_some()
				|| self.shuffle_inputs_fully_sealed(&task.spec, stages);
		}

		task.spec.inputs.iter().all(|input| {
			let TaskInputBinding::ShuffleConsumer {
				exchange_id,
				producer_stage_id,
				partition_id,
				..
			} = input
			else {
				return true;
			};
			let Some(producers) = expected_producer_tasks(stages, *producer_stage_id) else {
				return false;
			};
			if producers.len() != 1 {
				return producers.iter().all(|producer| {
					self.sealed_ref_for_producer(&producer.spec, *exchange_id, *partition_id)
						.is_some()
						|| self
							.accepted_manifests
							.contains_key(&TaskKey::from_identity(producer.spec.identity))
				});
			}
			producers.iter().all(|producer| {
				self.sealed_ref_for_producer(&producer.spec, *exchange_id, *partition_id)
					.is_some()
					|| self
						.accepted_manifests
						.contains_key(&TaskKey::from_identity(producer.spec.identity))
					|| self
						.live_ref_for_producer(&producer.spec, *exchange_id, *partition_id)
						.is_some()
			})
		})
	}

	fn shuffle_inputs_fully_sealed(&self, spec: &TaskSpec, stages: &[StagePlan]) -> bool {
		spec.inputs.iter().all(|input| {
			let TaskInputBinding::ShuffleConsumer {
				exchange_id,
				producer_stage_id,
				partition_id,
				..
			} = input
			else {
				return true;
			};
			expected_producer_tasks(stages, *producer_stage_id).is_some_and(|producers| {
				producers.iter().all(|producer| {
					self.sealed_ref_for_producer(&producer.spec, *exchange_id, *partition_id)
						.is_some()
						|| self
							.accepted_manifests
							.contains_key(&TaskKey::from_identity(producer.spec.identity))
				})
			})
		})
	}

	fn live_input_worker_for_all_shuffle_inputs(
		&self,
		spec: &TaskSpec,
		stages: &[StagePlan],
	) -> Option<WorkerId> {
		let mut common_worker_id = None;
		let mut saw_shuffle_input = false;
		for input in &spec.inputs {
			let TaskInputBinding::ShuffleConsumer {
				exchange_id,
				producer_stage_id,
				partition_id,
				..
			} = input
			else {
				continue;
			};
			saw_shuffle_input = true;
			let producers = expected_producer_tasks(stages, *producer_stage_id)?;
			if producers.len() != 1 {
				return None;
			}
			let live =
				self.live_ref_for_producer(&producers[0].spec, *exchange_id, *partition_id)?;
			match common_worker_id {
				Some(worker_id) if worker_id != live.worker_id => return None,
				Some(_) => {}
				None => common_worker_id = Some(live.worker_id),
			}
		}
		if saw_shuffle_input {
			common_worker_id
		} else {
			None
		}
	}

	fn stage_barrier_open(&self, upstream_stages: &[StageId], stages: &[StagePlan]) -> bool {
		if upstream_stages.is_empty() {
			return true;
		}

		upstream_stages.iter().all(|upstream_stage| {
			stages
				.iter()
				.find(|stage| stage.stage_id == *upstream_stage)
				.map(|stage| {
					stage.tasks.iter().all(|task| {
						matches!(
							self.state
								.acceptance_state(TaskKey::from_identity(task.spec.identity)),
							AcceptanceState::LiveAccepted { .. }
						)
					})
				})
				.unwrap_or(false)
		})
	}

	fn materialize_task_spec(
		&self,
		mut spec: TaskSpec,
		stages: &[StagePlan],
	) -> Result<TaskSpec, SchedulerError> {
		let runtime_filter = self.runtime_filter_descriptor_for_probe(&spec, stages);
		let consumer_streamable = is_streamable_shuffle_consumer(&spec);
		let consumer_streamable_both = !contains_broadcast_join(&spec.plan)
			&& spec_all_shuffle_inputs_from_streamable_producer_stages(&spec, stages);
		for input in &mut spec.inputs {
			if let TaskInputBinding::Scan {
				runtime_filter: input_runtime_filter,
				..
			} = input
			{
				if input_runtime_filter.is_none() {
					*input_runtime_filter = runtime_filter.clone();
				}
				continue;
			}

			let TaskInputBinding::ShuffleConsumer {
				exchange_id,
				producer_stage_id,
				partition_id,
				producer_partitions,
			} = input
			else {
				continue;
			};

			if !producer_partitions.is_empty() {
				continue;
			}

			let producers =
				expected_producer_tasks(stages, *producer_stage_id).ok_or_else(|| {
					SchedulerError::PartitionManifestMismatch {
						message: format!("missing producer stage {:?}", producer_stage_id),
					}
				})?;
			let mut refs = Vec::with_capacity(producers.len());
			for producer in producers {
				if let Some(sealed) =
					self.sealed_ref_for_producer(&producer.spec, *exchange_id, *partition_id)
				{
					refs.push(ShufflePartitionRef::Sealed(sealed));
					continue;
				}
				if producers.len() == 1
					&& (consumer_streamable || consumer_streamable_both)
					&& let Some(live) =
						self.live_ref_for_producer(&producer.spec, *exchange_id, *partition_id)
				{
					refs.push(ShufflePartitionRef::Live(live));
					continue;
				}
				return Err(SchedulerError::PartitionManifestMismatch {
					message: format!(
						"shuffle dependency for ExchangeId {:?} stage {:?} partition {:?} is not ready",
						exchange_id, producer_stage_id, partition_id
					),
				});
			}

			*producer_partitions = refs;
		}

		Ok(spec)
	}

	fn sealed_ref_for_producer(
		&self,
		producer: &TaskSpec,
		exchange_id: crate::distributed::identity::ExchangeId,
		partition_id: crate::distributed::identity::PartitionId,
	) -> Option<ProducerPartitionRef> {
		let key = TaskKey::from_identity(producer.identity);
		let manifest = self.accepted_manifests.get(&key)?;
		if manifest.exchange_id != exchange_id {
			return None;
		}
		manifest
			.partitions
			.iter()
			.find(|entry| entry.partition_id == partition_id)
			.map(|entry| ProducerPartitionRef {
				address: PartitionAddress {
					query_id: manifest.query_id,
					exchange_id: manifest.exchange_id,
					producer_stage_id: manifest.stage_id,
					producer_task_id: manifest.task_id,
					attempt_id: manifest.attempt_id,
					partition_id: entry.partition_id,
				},
				worker_id: manifest.producer_worker_id,
				endpoint: manifest.producer_endpoint.clone(),
				size_bytes: entry.size_bytes,
				digest: entry.digest,
			})
	}

	fn live_ref_for_producer(
		&self,
		producer: &TaskSpec,
		exchange_id: crate::distributed::identity::ExchangeId,
		partition_id: crate::distributed::identity::PartitionId,
	) -> Option<LiveProducerPartitionRef> {
		if !is_streamable_exchange_producer(producer) {
			return None;
		}
		let key = TaskKey::from_identity(producer.identity);
		let (identity, worker_id) = self.state.running_attempt(key)?;
		let worker = self.registry.resolve(worker_id)?;
		Some(LiveProducerPartitionRef {
			address: PartitionAddress {
				query_id: identity.query_id,
				exchange_id,
				producer_stage_id: identity.stage_id,
				producer_task_id: identity.task_id,
				attempt_id: identity.attempt_id,
				partition_id,
			},
			worker_id,
			endpoint: worker.endpoint.clone(),
		})
	}

	fn maybe_attach_runtime_filter_fragment(
		&mut self,
		spec: &TaskSpec,
		stages: &[StagePlan],
		result_batches: &[RecordBatch],
		manifest: &mut PartitionManifest,
	) -> Result<(), SchedulerError> {
		if !runtime_filter_build_stage(spec, stages) {
			return Ok(());
		}
		if let Some(fragment) = manifest.runtime_filter_fragment.clone() {
			self.record_runtime_filter_fragment(
				spec.identity.query_id,
				spec.identity.stage_id,
				fragment,
			);
			return Ok(());
		}
		if result_batches.is_empty() {
			return Ok(());
		}
		let TaskOutputBinding::ShuffleProducer { partition_key, .. } = &spec.output else {
			return Ok(());
		};
		let Some(fragment) =
			build_runtime_filter_fragment(result_batches, partition_key).map_err(|err| {
				SchedulerError::Acceptance(format!("runtime filter generation failed: {err:?}"))
			})?
		else {
			return Ok(());
		};
		manifest.runtime_filter_fragment = Some(fragment.clone());
		self.record_runtime_filter_fragment(
			spec.identity.query_id,
			spec.identity.stage_id,
			fragment,
		);
		Ok(())
	}

	fn record_runtime_filter_fragment(
		&mut self,
		query_id: QueryId,
		stage_id: StageId,
		fragment: crate::distributed::task::RuntimeFilterFragment,
	) {
		match self.runtime_filter_merges.entry((query_id, stage_id)) {
			std::collections::hash_map::Entry::Vacant(entry) => {
				entry.insert(RuntimeFilterMerge::Active(fragment));
			}
			std::collections::hash_map::Entry::Occupied(mut entry) => {
				if let RuntimeFilterMerge::Active(active) = entry.get_mut()
					&& !merge_fragments(active, &fragment)
				{
					entry.insert(RuntimeFilterMerge::Dropped);
				}
			}
		}
	}

	fn runtime_filter_descriptor_for_probe(
		&self,
		spec: &TaskSpec,
		stages: &[StagePlan],
	) -> Option<wendelon::schema::RuntimeFilterDescriptor> {
		let stage = stages
			.iter()
			.find(|stage| stage.stage_id == spec.identity.stage_id)?;
		if !matches!(spec.output, TaskOutputBinding::ShuffleProducer { .. })
			|| stage.upstream_stages.len() != 1
		{
			return None;
		}
		let build_stage_id = stage.upstream_stages[0];
		let RuntimeFilterMerge::Active(fragment) = self
			.runtime_filter_merges
			.get(&(spec.identity.query_id, build_stage_id))?
		else {
			return None;
		};
		// The target was proven at fragmentation and travels with the task. It is never
		// rebuilt here: pairing a scan fingerprint with a post-projection ordinal draws two
		// facts from different schemas, which is what made an unrelated filter look valid.
		let TaskOutputBinding::ShuffleProducer {
			runtime_filter_probe_target: Some(target),
			..
		} = &spec.output
		else {
			return None;
		};
		Some(descriptor_from_fragment(
			fragment,
			vec![target.physical_column_ordinal],
			target.probe_descriptor_fingerprint,
		))
	}

	fn refresh_drained_producers(&mut self, stages: &[StagePlan]) {
		let drained_keys = self
			.accepted_manifests
			.keys()
			.copied()
			.filter(|key| self.producer_consumers_transitively_accepted(*key, stages))
			.collect::<Vec<_>>();

		for key in drained_keys {
			let _ = self.state.mark_drained(key);
		}
	}

	fn producer_consumers_transitively_accepted(&self, key: TaskKey, stages: &[StagePlan]) -> bool {
		let downstream_stages = stages
			.iter()
			.filter(|stage| stage.upstream_stages.contains(&key.stage_id))
			.collect::<Vec<_>>();
		if downstream_stages.is_empty() {
			return false;
		}

		downstream_stages
			.iter()
			.all(|stage| self.stage_transitively_accepted(stage.stage_id, stages))
	}

	fn stage_transitively_accepted(&self, stage_id: StageId, stages: &[StagePlan]) -> bool {
		let Some(stage) = stages.iter().find(|stage| stage.stage_id == stage_id) else {
			return false;
		};
		let stage_accepted = stage.tasks.iter().all(|task| {
			matches!(
				self.state
					.acceptance_state(TaskKey::from_identity(task.spec.identity)),
				AcceptanceState::LiveAccepted { .. }
			)
		});
		if !stage_accepted {
			return false;
		}

		stages
			.iter()
			.filter(|child| child.upstream_stages.contains(&stage_id))
			.all(|child| self.stage_transitively_accepted(child.stage_id, stages))
	}
}

fn task_dependencies(spec: &TaskSpec) -> Vec<PartitionAddress> {
	spec.inputs
		.iter()
		.flat_map(|input| match input {
			TaskInputBinding::Scan { .. } => Vec::new(),
			TaskInputBinding::ShuffleConsumer {
				producer_partitions,
				..
			} => producer_partitions
				.iter()
				.map(ShufflePartitionRef::address)
				.collect(),
		})
		.collect()
}

fn expected_producer_tasks(
	stages: &[StagePlan],
	producer_stage_id: StageId,
) -> Option<&[TaskPlan]> {
	stages
		.iter()
		.find(|stage| stage.stage_id == producer_stage_id)
		.map(|stage| stage.tasks.as_slice())
}

pub(crate) fn producer_stage_supports_live(stage_id: StageId, stages: &[StagePlan]) -> bool {
	stages
		.iter()
		.find(|stage| stage.stage_id == stage_id)
		.is_some_and(|stage| {
			stage.tasks.len() == 1 && exchange_producer_plan_supports_live(&stage.tasks[0].spec)
		})
}

fn is_live_publishing_producer_stage(stage_id: StageId, stages: &[StagePlan]) -> bool {
	stages
		.iter()
		.find(|stage| stage.stage_id == stage_id)
		.is_some_and(|stage| {
			stage.tasks.len() == 1 && is_streamable_exchange_producer(&stage.tasks[0].spec)
		})
}

pub(crate) fn consumer_supports_live_inputs(
	stage: &StagePlan,
	task: &TaskPlan,
	stages: &[StagePlan],
) -> bool {
	consumer_supports_live_inputs_when(stage, task, |stage_id| {
		is_live_publishing_producer_stage(stage_id, stages)
	})
}

pub(crate) fn consumer_supports_live_candidate_inputs(
	stage: &StagePlan,
	task: &TaskPlan,
	live_stage_ids: &BTreeSet<StageId>,
) -> bool {
	consumer_supports_live_inputs_when(stage, task, |stage_id| live_stage_ids.contains(&stage_id))
}

/// ADR 536 Phase 0 observation: what a resolved stage graph's live publication would ask
/// of admission. Observe-only — it reads the graph and changes nothing.
///
/// `live_eligible_consumer_tasks` is the authoritative count: it consumes the same
/// predicate the scheduler dispatches on, so an ADR 123 multi-upstream join consumer is
/// counted as live-eligible rather than overlooked by the narrower unary shape test.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LivePublicationReport {
	pub stage_upstreams: Vec<(StageId, Vec<StageId>)>,
	pub live_producer_stages: Vec<StageId>,
	pub live_eligible_consumer_tasks: usize,
	pub multi_upstream_live_eligible_consumer_tasks: usize,
	/// Largest number of tasks that must be resident together for some live component to
	/// drain. A live producer holds its slot until it seals, so every task of every stage
	/// reachable across live edges has to fit under the cap at once.
	pub live_residency_requirement: usize,
	pub max_in_flight_tasks: Option<usize>,
	pub residency_exceeds_admission: bool,
}

/// Describe the live publication structure of an already-resolved stage graph against an
/// admission cap. Phase 0 records this; it does not act on it.
pub fn live_publication_report(
	stages: &[StagePlan],
	max_in_flight_tasks: Option<usize>,
) -> LivePublicationReport {
	let stage_upstreams = stages
		.iter()
		.map(|stage| (stage.stage_id, stage.upstream_stages.clone()))
		.collect::<Vec<_>>();

	let live_producer_stages = stages
		.iter()
		.filter(|stage| stage_publishes_live(stage))
		.map(|stage| stage.stage_id)
		.collect::<Vec<_>>();

	let mut live_eligible_consumer_tasks = 0;
	let mut multi_upstream_live_eligible_consumer_tasks = 0;
	for stage in stages {
		for task in &stage.tasks {
			let consumes_shuffle = task
				.spec
				.inputs
				.iter()
				.any(|input| matches!(input, TaskInputBinding::ShuffleConsumer { .. }));
			// Eligibility means consuming a producer that is actually publishing live, not
			// merely having a shape that could support one. A unary consumer reading a
			// sealed producer drains nothing concurrently and must not arm the stall
			// premise. The multi-upstream arm already requires this of every upstream; the
			// unary arm tests only the consumer's own shape, so it is checked here.
			if !consumes_shuffle
				|| !consumer_supports_live_inputs(stage, task, stages)
				|| !task_consumes_only_live_publishing_producers(task, stages)
			{
				continue;
			}
			live_eligible_consumer_tasks += 1;
			if stage.upstream_stages.len() > 1 {
				multi_upstream_live_eligible_consumer_tasks += 1;
			}
		}
	}

	let live_residency_requirement = live_components(stages)
		.into_iter()
		.map(|component| {
			component
				.iter()
				.filter_map(|stage_id| stages.iter().find(|stage| stage.stage_id == *stage_id))
				.map(|stage| stage.tasks.len())
				.sum::<usize>()
		})
		.max()
		.unwrap_or(0);

	let residency_exceeds_admission =
		max_in_flight_tasks.is_some_and(|limit| live_residency_requirement > limit);

	LivePublicationReport {
		stage_upstreams,
		live_producer_stages,
		live_eligible_consumer_tasks,
		multi_upstream_live_eligible_consumer_tasks,
		live_residency_requirement,
		max_in_flight_tasks,
		residency_exceeds_admission,
	}
}

/// Every shuffle input of this task is served by a stage that is actually publishing live.
fn task_consumes_only_live_publishing_producers(task: &TaskPlan, stages: &[StagePlan]) -> bool {
	task.spec.inputs.iter().all(|input| match input {
		TaskInputBinding::ShuffleConsumer {
			producer_stage_id, ..
		} => stages
			.iter()
			.find(|stage| stage.stage_id == *producer_stage_id)
			.is_some_and(stage_publishes_live),
		TaskInputBinding::Scan { .. } => true,
	})
}

fn stage_publishes_live(stage: &StagePlan) -> bool {
	stage.tasks.iter().any(|task| {
		matches!(
			task.spec.output,
			TaskOutputBinding::ShuffleProducer {
				publish_mode: ShufflePublishMode::Live,
				..
			}
		)
	})
}

/// Stage sets connected by live shuffle edges. A live producer and every stage that would
/// drain it concurrently must be resident together, so they share one residency budget.
fn live_components(stages: &[StagePlan]) -> Vec<BTreeSet<StageId>> {
	let mut components: Vec<BTreeSet<StageId>> = Vec::new();

	for producer in stages.iter().filter(|stage| stage_publishes_live(stage)) {
		let mut component = BTreeSet::from([producer.stage_id]);
		let mut frontier = vec![producer.stage_id];
		while let Some(stage_id) = frontier.pop() {
			for consumer in stages
				.iter()
				.filter(|stage| stage.upstream_stages.contains(&stage_id))
			{
				if component.contains(&consumer.stage_id) {
					continue;
				}
				component.insert(consumer.stage_id);
				// A live consumer that is itself a live producer extends the same
				// component: its own consumers must also be resident.
				if stage_publishes_live(consumer) {
					frontier.push(consumer.stage_id);
				}
			}
		}
		components.push(component);
	}

	// Components sharing a stage are one residency budget, not two.
	let mut merged: Vec<BTreeSet<StageId>> = Vec::new();
	for component in components {
		match merged
			.iter_mut()
			.find(|existing| !existing.is_disjoint(&component))
		{
			Some(existing) => existing.extend(component),
			None => merged.push(component),
		}
	}
	merged
}

fn consumer_supports_live_inputs_when(
	stage: &StagePlan,
	task: &TaskPlan,
	producer_is_live: impl Fn(StageId) -> bool,
) -> bool {
	if contains_broadcast_join(&task.spec.plan) {
		return false;
	}
	match stage.upstream_stages.len() {
		1 => is_streamable_shuffle_consumer(&task.spec),
		0 => false,
		_ => stage
			.upstream_stages
			.iter()
			.all(|stage_id| producer_is_live(*stage_id)),
	}
}

fn spec_all_shuffle_inputs_from_streamable_producer_stages(
	spec: &TaskSpec,
	stages: &[StagePlan],
) -> bool {
	let producer_stage_ids = spec
		.inputs
		.iter()
		.filter_map(|input| match input {
			TaskInputBinding::ShuffleConsumer {
				producer_stage_id, ..
			} => Some(*producer_stage_id),
			TaskInputBinding::Scan { .. } => None,
		})
		.collect::<BTreeSet<_>>();
	producer_stage_ids.len() > 1
		&& producer_stage_ids
			.iter()
			.all(|stage_id| is_live_publishing_producer_stage(*stage_id, stages))
}

fn contains_broadcast_join(plan: &ExecutionPlan) -> bool {
	match plan {
		ExecutionPlan::Join {
			left,
			right,
			strategy,
			..
		} => {
			*strategy == JoinStrategy::Broadcast
				|| contains_broadcast_join(left)
				|| contains_broadcast_join(right)
		}
		ExecutionPlan::Exchange { input, .. }
		| ExecutionPlan::Filter { input, .. }
		| ExecutionPlan::Project { input, .. }
		| ExecutionPlan::Aggregate { input, .. }
		| ExecutionPlan::KernelDensity { input, .. }
		| ExecutionPlan::Repeat { input, .. }
		| ExecutionPlan::Sort { input, .. }
		| ExecutionPlan::Window { input, .. }
		| ExecutionPlan::Take { input, .. } => contains_broadcast_join(input),
		ExecutionPlan::Union { left, right, .. } => {
			contains_broadcast_join(left) || contains_broadcast_join(right)
		}
		ExecutionPlan::EmptyRelation { .. }
		| ExecutionPlan::SystemTable { .. }
		| ExecutionPlan::Scan { .. }
		| ExecutionPlan::CreateTable { .. }
		| ExecutionPlan::CreateLogicalType { .. }
		| ExecutionPlan::CreateTableAsSelect { .. }
		| ExecutionPlan::DropTable { .. }
		| ExecutionPlan::Delete { .. }
		| ExecutionPlan::Update { .. }
		| ExecutionPlan::Insert { .. }
		| ExecutionPlan::InsertSelect { .. }
		// ADR 255: a recursive CTE is one self-contained local task — opaque to scheduler walkers.
		| ExecutionPlan::RecursiveCte { .. }
		| ExecutionPlan::RecursiveRef { .. }
		| ExecutionPlan::Range { .. } => false,
	}
}

fn runtime_filter_build_stage(spec: &TaskSpec, stages: &[StagePlan]) -> bool {
	matches!(spec.output, TaskOutputBinding::ShuffleProducer { .. })
		&& stages.iter().any(|stage| {
			stage.upstream_stages.as_slice() == [spec.identity.stage_id]
				&& stage.tasks.iter().any(|task| {
					matches!(task.spec.output, TaskOutputBinding::ShuffleProducer { .. })
				})
		})
}

fn failure_retryable(kind: &TaskFailureKind) -> bool {
	match kind {
		TaskFailureKind::TaskFailed { retryable, .. } => *retryable,
		TaskFailureKind::BudgetExhausted { dimension, .. } => dimension.retryable(),
		_ => false,
	}
}

pub(crate) fn duration_micros(started: Instant) -> u64 {
	u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn task_failure_is_stale_rejection(kind: &TaskFailureKind) -> bool {
	match kind {
		TaskFailureKind::Internal { reason } | TaskFailureKind::TaskFailed { reason, .. } => {
			reason.contains("AttemptStale")
		}
		_ => false,
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::distributed::budget::{ByteCount, QueryBudget, TaskBudget};
	use crate::distributed::identity::{ExchangeId, PartitionId, QueryId, TaskId, WorkerId};
	use crate::distributed::task::{
		ArrowIpcDigest, PartitionBackend, PartitionEntry, RowCount, RuntimeFilterFragment,
		TaskInputBinding, TaskOutputBinding,
	};
	use crate::distributed::worker_registry::{
		ActiveTaskCount, SimdLaneCount, StaticWorkerRegistry, UnixMillis, WorkerCapabilities,
		WorkerEndpoint, WorkerLease, WorkerResourceState, WorkerStatus,
	};
	use crate::ir::{
		BoundExprProgram, BoundExprProgramBuilder, ColumnName, ColumnOrdinal, ExecutionPlan,
		JoinKind, JoinStrategy, ResolvedColumn,
	};
	use arrow::array::{ArrayRef, Int64Array};
	use arrow::datatypes::{DataType, Field, Schema};
	use std::collections::{HashSet, VecDeque};
	use std::sync::Arc;
	use std::sync::Mutex;
	use std::sync::atomic::{AtomicBool, Ordering};
	use tokio::sync::Notify;
	use wendelon::schema::{
		LocalityPolicy, PhysicalDescriptorFingerprint, PrimaryKeyDescriptor, RowIdentityPolicy,
		SchemaEvolutionPolicy, TableObjectId, TableSchemaDescriptor,
	};

	fn worker_entry(worker_id: WorkerId, active_tasks: ActiveTaskCount) -> WorkerEntry {
		WorkerEntry {
			worker_id,
			endpoint: WorkerEndpoint::new("127.0.0.1:0"),
			lease: WorkerLease {
				last_heartbeat: UnixMillis::new(1),
				epoch: crate::distributed::identity::LeaseEpoch::new(1),
			},
			capabilities: WorkerCapabilities {
				advertised_memory: ByteCount::new(1024),
				simd_width: SimdLaneCount::new(8),
				spill_capacity_reserved: ByteCount::new(1024),
			},
			resources: WorkerResourceState {
				in_flight: ByteCount::ZERO,
				active_tasks,
			},
			status: WorkerStatus::Live,
		}
	}

	fn registry() -> StaticWorkerRegistry {
		StaticWorkerRegistry::new([worker_entry(
			WorkerId::from_u128(1),
			ActiveTaskCount::default(),
		)])
	}

	fn failover_registry() -> StaticWorkerRegistry {
		StaticWorkerRegistry::new([
			worker_entry(WorkerId::from_u128(1), ActiveTaskCount::default()),
			worker_entry(WorkerId::from_u128(2), ActiveTaskCount::new(1)),
		])
	}

	fn task(stage_id: StageId, task_id: TaskId) -> TaskPlan {
		TaskPlan::new(TaskSpec {
			identity: TaskIdentity::new(
				QueryId::from_u128(10),
				stage_id,
				task_id,
				AttemptId::first(),
			),
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode:
				crate::distributed::task::JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Scan {
				local_table_id: crate::ir::TableId(1),
				table: TableObjectId::new([1; 16]),
				fingerprint: physical_fingerprint(),
				schema: Arc::new(Schema::empty()),
				projection: None,
				pbc_program: None,
				row_identity: crate::storage::RowIdentityProjection::None,
				row_limit: None,
				profile_hint: crate::ir::QueryProfileHint::Scan,
				estimated_byte_size: None,
				primary_key_columns: Vec::new(),
				column_ndv: Vec::new(),
				column_range: Vec::new(),
				column_range_distributions: Vec::new(),
				column_heavy_hitters: Vec::new(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			},
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		})
	}

	fn physical_fingerprint() -> PhysicalDescriptorFingerprint {
		let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
		TableSchemaDescriptor::new(
			TableObjectId::new([3; 16]),
			1,
			"default",
			"scheduler_test",
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor")
		.physical_descriptor_fingerprint
	}

	struct ScriptedDispatcher {
		outcomes: Mutex<VecDeque<DispatchOutcome>>,
		seen: Mutex<Vec<TaskSpec>>,
	}

	impl ScriptedDispatcher {
		fn new(outcomes: impl IntoIterator<Item = DispatchOutcome>) -> Self {
			Self {
				outcomes: Mutex::new(outcomes.into_iter().collect()),
				seen: Mutex::new(Vec::new()),
			}
		}

		fn seen(&self) -> Vec<TaskSpec> {
			self.seen.lock().expect("seen lock").clone()
		}
	}

	#[async_trait]
	impl TaskDispatcher for ScriptedDispatcher {
		fn passes_on_final_batches(&self) -> bool {
			false
		}

		async fn dispatch(&self, _worker: &WorkerEntry, spec: &TaskSpec) -> DispatchOutcome {
			self.seen.lock().expect("seen lock").push(spec.clone());
			self.outcomes
				.lock()
				.expect("outcomes lock")
				.pop_front()
				.expect("scripted outcome")
		}
	}

	fn completed() -> DispatchOutcome {
		DispatchOutcome::Completed(TaskCompletionOutput::FinalResult {
			output_digest: None,
		})
	}

	struct BlockingFirstDispatcher {
		seen: Mutex<Vec<TaskIdentity>>,
		seen_notify: Notify,
		release_first: Notify,
		first_released: AtomicBool,
	}

	impl BlockingFirstDispatcher {
		fn new() -> Self {
			Self {
				seen: Mutex::new(Vec::new()),
				seen_notify: Notify::new(),
				release_first: Notify::new(),
				first_released: AtomicBool::new(false),
			}
		}

		async fn wait_for_seen(&self, count: usize) {
			loop {
				if self.seen.lock().expect("seen lock").len() >= count {
					return;
				}
				self.seen_notify.notified().await;
			}
		}

		fn release_first(&self) {
			self.first_released.store(true, Ordering::SeqCst);
			self.release_first.notify_waiters();
		}

		fn seen(&self) -> Vec<TaskIdentity> {
			self.seen.lock().expect("seen lock").clone()
		}
	}

	#[async_trait]
	impl TaskDispatcher for BlockingFirstDispatcher {
		fn passes_on_final_batches(&self) -> bool {
			false
		}

		async fn dispatch(&self, _worker: &WorkerEntry, spec: &TaskSpec) -> DispatchOutcome {
			self.seen.lock().expect("seen lock").push(spec.identity);
			self.seen_notify.notify_waiters();
			if spec.identity.task_id == TaskId::new(0) {
				loop {
					let notified = self.release_first.notified();
					tokio::pin!(notified);
					notified.as_mut().enable();
					if self.first_released.load(Ordering::SeqCst) {
						break;
					}
					notified.await;
				}
			}
			completed()
		}
	}

	struct BlockingProducerDispatcher {
		seen: Mutex<Vec<TaskSpec>>,
		seen_notify: Notify,
		release: Notify,
		blocked_task: TaskKey,
		exchange_id: ExchangeId,
	}

	struct BlockingTaskSetDispatcher {
		seen: Mutex<Vec<TaskSpec>>,
		seen_notify: Notify,
		release: Notify,
		blocked_tasks: HashSet<TaskKey>,
		released: AtomicBool,
	}

	impl BlockingTaskSetDispatcher {
		fn new(blocked_tasks: impl IntoIterator<Item = TaskKey>) -> Self {
			Self {
				seen: Mutex::new(Vec::new()),
				seen_notify: Notify::new(),
				release: Notify::new(),
				blocked_tasks: blocked_tasks.into_iter().collect(),
				released: AtomicBool::new(false),
			}
		}

		async fn wait_for_seen(&self, count: usize) {
			loop {
				if self.seen.lock().expect("seen lock").len() >= count {
					return;
				}
				self.seen_notify.notified().await;
			}
		}

		fn release(&self) {
			self.released.store(true, Ordering::SeqCst);
			self.release.notify_waiters();
		}

		fn seen(&self) -> Vec<TaskSpec> {
			self.seen.lock().expect("seen lock").clone()
		}
	}

	#[async_trait]
	impl TaskDispatcher for BlockingTaskSetDispatcher {
		fn passes_on_final_batches(&self) -> bool {
			false
		}

		async fn dispatch(&self, _worker: &WorkerEntry, spec: &TaskSpec) -> DispatchOutcome {
			self.seen.lock().expect("seen lock").push(spec.clone());
			self.seen_notify.notify_waiters();
			if self
				.blocked_tasks
				.contains(&TaskKey::from_identity(spec.identity))
			{
				loop {
					let notified = self.release.notified();
					tokio::pin!(notified);
					notified.as_mut().enable();
					if self.released.load(Ordering::SeqCst) {
						break;
					}
					notified.await;
				}
			}
			match spec.output {
				TaskOutputBinding::ShuffleProducer { exchange_id, .. } => {
					DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer {
						manifest: manifest_for_spec(spec, exchange_id),
					})
				}
				TaskOutputBinding::FinalResult => completed(),
			}
		}
	}

	impl BlockingProducerDispatcher {
		fn new(blocked_task: TaskKey, exchange_id: ExchangeId) -> Self {
			Self {
				seen: Mutex::new(Vec::new()),
				seen_notify: Notify::new(),
				release: Notify::new(),
				blocked_task,
				exchange_id,
			}
		}

		async fn wait_for_seen(&self, count: usize) {
			loop {
				if self.seen.lock().expect("seen lock").len() >= count {
					return;
				}
				self.seen_notify.notified().await;
			}
		}

		fn release(&self) {
			self.release.notify_waiters();
		}

		fn seen(&self) -> Vec<TaskSpec> {
			self.seen.lock().expect("seen lock").clone()
		}
	}

	#[async_trait]
	impl TaskDispatcher for BlockingProducerDispatcher {
		fn passes_on_final_batches(&self) -> bool {
			false
		}

		async fn dispatch(&self, _worker: &WorkerEntry, spec: &TaskSpec) -> DispatchOutcome {
			self.seen.lock().expect("seen lock").push(spec.clone());
			self.seen_notify.notify_waiters();
			if TaskKey::from_identity(spec.identity) == self.blocked_task {
				self.release.notified().await;
			}
			match spec.output {
				TaskOutputBinding::ShuffleProducer { .. } => {
					DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer {
						manifest: manifest_for_spec(spec, self.exchange_id),
					})
				}
				TaskOutputBinding::FinalResult => completed(),
			}
		}
	}

	/// A proven probe target for tests that exercise filter injection. Under ADR 537 a
	/// filter is built only when fragmentation proved the probe key reaches a physical
	/// scan column, so a test that wants a filter must supply that proof.
	fn proven_probe_target() -> crate::distributed::task::RuntimeFilterProbeTarget {
		crate::distributed::task::RuntimeFilterProbeTarget {
			probe_descriptor_fingerprint: physical_fingerprint(),
			// Deliberately NOT the partition key's ordinal: the removed reconstruction
			// would have produced 0 here, so this value discriminates a carried target
			// from a rebuilt one.
			physical_column_ordinal: 3,
			key_type: wendelon::schema::RuntimeFilterKeyType::Int64,
		}
	}

	fn int64_partition_key() -> BoundExprProgram {
		let mut builder = BoundExprProgramBuilder::new();
		let id = builder.append_column(ResolvedColumn {
			name: ColumnName("id".to_string()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int64,
			nullable: false,
			pbc_eligible: true,
		});
		builder.push_root(id);
		builder.build()
	}

	fn runtime_filter_fragment(payload: Vec<u8>, hash_count: u8) -> RuntimeFilterFragment {
		RuntimeFilterFragment {
			key_encoding_version: 1,
			key_types: vec![wendelon::schema::RuntimeFilterKeyType::Int64],
			kind: wendelon::schema::RuntimeFilterKind::Bloom(
				wendelon::schema::RuntimeFilterBloom {
					hash_seed: 7,
					bit_count: 16,
					hash_count,
					byte_budget: u32::try_from(payload.len()).expect("payload len fits u32"),
					target_fp_rate_bp: 100,
					payload,
				},
			),
		}
	}

	fn manifest_for_spec(spec: &TaskSpec, exchange_id: ExchangeId) -> PartitionManifest {
		PartitionManifest {
			query_id: spec.identity.query_id,
			stage_id: spec.identity.stage_id,
			task_id: spec.identity.task_id,
			attempt_id: spec.identity.attempt_id,
			exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([4; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		}
	}

	fn streamable_shuffle_producer(
		stage_id: StageId,
		task_id: TaskId,
		exchange_id: ExchangeId,
	) -> TaskPlan {
		let mut producer = task(stage_id, task_id);
		producer.spec.plan = ExecutionPlan::Exchange {
			input: Box::new(producer.spec.plan.clone()),
			partition_count: 1,
			key: BoundExprProgram::empty(),
		};
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		producer
	}

	fn non_streamable_shuffle_producer(
		stage_id: StageId,
		task_id: TaskId,
		exchange_id: ExchangeId,
	) -> TaskPlan {
		let mut producer = streamable_shuffle_producer(stage_id, task_id, exchange_id);
		let schema = producer.spec.plan.schema();
		producer.spec.plan = ExecutionPlan::Exchange {
			input: Box::new(ExecutionPlan::Aggregate {
				input: Box::new(task(stage_id, task_id).spec.plan),
				group_expr: BoundExprProgram::empty(),
				aggr_expr: Vec::new(),
				output_schema: schema,
			}),
			partition_count: 1,
			key: BoundExprProgram::empty(),
		};
		producer
	}

	fn shuffle_consumer(
		stage_id: StageId,
		exchange_id: ExchangeId,
		producer_stage_id: StageId,
	) -> TaskPlan {
		let mut consumer = task(stage_id, TaskId::new(0));
		consumer.spec.plan = ExecutionPlan::Scan {
			local_table_id: crate::distributed::task::shuffle_input_table_id(exchange_id),
			table: TableObjectId::new([9; 16]),
			fingerprint: physical_fingerprint(),
			schema: Arc::new(Schema::empty()),
			projection: None,
			pbc_program: None,
			row_identity: crate::storage::RowIdentityProjection::None,
			row_limit: None,
			profile_hint: crate::ir::QueryProfileHint::Scan,
			estimated_byte_size: None,
			primary_key_columns: Vec::new(),
			column_ndv: Vec::new(),
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		};
		consumer.spec.inputs = vec![TaskInputBinding::ShuffleConsumer {
			exchange_id,
			producer_stage_id,
			partition_id: PartitionId::new(0),
			producer_partitions: Vec::new(),
		}];
		consumer
	}

	fn shuffle_input_scan(exchange_id: ExchangeId, object_byte: u8) -> ExecutionPlan {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		ExecutionPlan::Scan {
			local_table_id: crate::distributed::task::shuffle_input_table_id(exchange_id),
			table: TableObjectId::new([object_byte; 16]),
			fingerprint: physical_fingerprint(),
			schema,
			projection: None,
			pbc_program: None,
			row_identity: crate::storage::RowIdentityProjection::None,
			row_limit: None,
			profile_hint: crate::ir::QueryProfileHint::Scan,
			estimated_byte_size: None,
			primary_key_columns: vec![ColumnOrdinal(0)],
			column_ndv: Vec::new(),
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		}
	}

	fn hash_join_consumer(
		stage_id: StageId,
		left_exchange_id: ExchangeId,
		left_producer_stage_id: StageId,
		right_exchange_id: ExchangeId,
		right_producer_stage_id: StageId,
		kind: JoinKind,
	) -> TaskPlan {
		let mut consumer = task(stage_id, TaskId::new(0));
		let left = shuffle_input_scan(left_exchange_id, 7);
		let right = shuffle_input_scan(right_exchange_id, 8);
		let left_schema = left.schema();
		let right_schema = right.schema();
		consumer.spec.plan = ExecutionPlan::Join {
			replay_id: JoinReplayId::SYNTHETIC,
			replay_eligibility: BroadcastReplayEligibility::Terminal,
			left: Box::new(left),
			right: Box::new(right),
			kind,
			left_keys: vec![ColumnOrdinal(0)],
			right_keys: vec![ColumnOrdinal(0)],
			match_filter: None,
			null_safe_keys: false,
			strategy: JoinStrategy::HashPartitioned,
			output_schema: crate::binder::join_schema(kind, &left_schema, &right_schema),
		};
		consumer.spec.inputs = vec![
			TaskInputBinding::ShuffleConsumer {
				exchange_id: left_exchange_id,
				producer_stage_id: left_producer_stage_id,
				partition_id: PartitionId::new(0),
				producer_partitions: Vec::new(),
			},
			TaskInputBinding::ShuffleConsumer {
				exchange_id: right_exchange_id,
				producer_stage_id: right_producer_stage_id,
				partition_id: PartitionId::new(0),
				producer_partitions: Vec::new(),
			},
		];
		consumer
	}

	async fn assert_multi_upstream_streamable_join_dispatches_before_acceptance(
		assert_manifest_absent: bool,
	) {
		let left_exchange_id = ExchangeId::new(1231);
		let right_exchange_id = ExchangeId::new(1232);
		let left = streamable_shuffle_producer(StageId::new(0), TaskId::new(0), left_exchange_id);
		let right = streamable_shuffle_producer(StageId::new(1), TaskId::new(0), right_exchange_id);
		let left_key = TaskKey::from_identity(left.spec.identity);
		let right_key = TaskKey::from_identity(right.spec.identity);
		let consumer = hash_join_consumer(
			StageId::new(2),
			left_exchange_id,
			StageId::new(0),
			right_exchange_id,
			StageId::new(1),
			JoinKind::Inner,
		);
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![left],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![],
				tasks: vec![right],
			},
			StagePlan {
				stage_id: StageId::new(2),
				upstream_stages: vec![StageId::new(0), StageId::new(1)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingTaskSetDispatcher::new([left_key, right_key]);
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(3),
			) => {
				seen.expect("consumer should dispatch while both upstreams are still running");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before live multi-upstream consumer was observed: {result:?}");
			}
		}
		if assert_manifest_absent {
			assert!(
				!dispatcher.released.load(Ordering::SeqCst),
				"blocked producers cannot have returned manifests before release"
			);
		}
		let seen = dispatcher.seen();
		assert_eq!(seen[0].identity.stage_id, StageId::new(0));
		assert_eq!(seen[1].identity.stage_id, StageId::new(1));
		assert_eq!(seen[2].identity.stage_id, StageId::new(2));
		for input in &seen[2].inputs {
			let TaskInputBinding::ShuffleConsumer {
				producer_partitions,
				..
			} = input
			else {
				panic!("consumer shuffle input");
			};
			assert!(matches!(
				producer_partitions.as_slice(),
				[ShufflePartitionRef::Live(_)]
			));
		}

		dispatcher.release();
		dispatch.await.expect("dispatch");
	}

	async fn assert_multi_upstream_join_keeps_barrier(
		left_tasks: Vec<TaskPlan>,
		right_tasks: Vec<TaskPlan>,
		left_exchange_id: ExchangeId,
		right_exchange_id: ExchangeId,
		message: &str,
	) {
		let blocked_tasks = left_tasks
			.iter()
			.chain(right_tasks.iter())
			.map(|task| TaskKey::from_identity(task.spec.identity))
			.collect::<Vec<_>>();
		let consumer = hash_join_consumer(
			StageId::new(2),
			left_exchange_id,
			StageId::new(0),
			right_exchange_id,
			StageId::new(1),
			JoinKind::Inner,
		);
		let expected_producer_count = left_tasks.len() + right_tasks.len();
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: left_tasks,
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![],
				tasks: right_tasks,
			},
			StagePlan {
				stage_id: StageId::new(2),
				upstream_stages: vec![StageId::new(0), StageId::new(1)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingTaskSetDispatcher::new(blocked_tasks);
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(expected_producer_count),
			) => {
				seen.expect("all producers should dispatch");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before blocked producers were observed: {result:?}");
			}
		}
		tokio::select! {
			no_consumer = tokio::time::timeout(
				std::time::Duration::from_millis(50),
				dispatcher.wait_for_seen(expected_producer_count + 1),
			) => {
				no_consumer.expect_err(message);
			}
			result = &mut dispatch => {
				panic!("multi-upstream consumer dispatched before barrier opened: {result:?}");
			}
		}

		dispatcher.release();
		dispatch.await.expect("dispatch");
	}

	#[tokio::test]
	async fn single_stage_query_dispatches_and_accepts() {
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![task(StageId::new(0), TaskId::new(0))],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([completed()]);

		let run = scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect("dispatch");

		assert_eq!(run.dispatched.len(), 1);
		assert!(matches!(
			scheduler
				.state()
				.acceptance_state(TaskKey::from_identity(run.dispatched[0])),
			AcceptanceState::LiveAccepted { .. }
		));
	}

	#[tokio::test]
	async fn dispatch_loop_has_in_flight_frontier() {
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![
				task(StageId::new(0), TaskId::new(0)),
				task(StageId::new(0), TaskId::new(1)),
			],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingFirstDispatcher::new();
		let stages = [stage];
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(2),
			) => {
				seen.expect("second task should dispatch while first is still running");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before two tasks were in flight: {result:?}");
			}
		}
		assert_eq!(dispatcher.seen().len(), 2);
		dispatcher.release_first();

		let run = dispatch.await.expect("dispatch");
		assert_eq!(run.dispatched.len(), 2);
	}

	#[tokio::test]
	async fn max_in_flight_task_cap_limits_frontier() {
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![
				task(StageId::new(0), TaskId::new(0)),
				task(StageId::new(0), TaskId::new(1)),
				task(StageId::new(0), TaskId::new(2)),
			],
		};
		let mut scheduler = DistributedScheduler::new(registry()).with_max_in_flight_tasks(Some(1));
		let dispatcher = BlockingFirstDispatcher::new();
		let stages = [stage];
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(1),
			) => {
				seen.expect("first task should dispatch");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before the capped first task was released: {result:?}");
			}
		}
		tokio::select! {
			no_second = tokio::time::timeout(
				std::time::Duration::from_millis(50),
				dispatcher.wait_for_seen(2),
			) => {
				no_second.expect_err("second task must wait for in-flight capacity");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before the capped first task was released: {result:?}");
			}
		}
		assert_eq!(dispatcher.seen().len(), 1);
		dispatcher.release_first();

		let run = dispatch.await.expect("dispatch");
		assert_eq!(run.dispatched.len(), 3);
	}

	async fn assert_single_exchange_consumer_pipelines_before_producer_completion() {
		let exchange_id = ExchangeId::new(119);
		let producer = streamable_shuffle_producer(StageId::new(0), TaskId::new(0), exchange_id);
		let producer_key = TaskKey::from_identity(producer.spec.identity);
		let consumer = shuffle_consumer(StageId::new(1), exchange_id, StageId::new(0));
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingProducerDispatcher::new(producer_key, exchange_id);
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(2),
			) => {
				seen.expect("consumer should dispatch while producer is still running");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before live consumer was observed: {result:?}");
			}
		}
		let seen = dispatcher.seen();
		assert_eq!(seen[0].identity.stage_id, StageId::new(0));
		assert_eq!(seen[1].identity.stage_id, StageId::new(1));
		let TaskInputBinding::ShuffleConsumer {
			producer_partitions,
			..
		} = &seen[1].inputs[0]
		else {
			panic!("consumer shuffle input");
		};
		assert!(matches!(
			producer_partitions.as_slice(),
			[ShufflePartitionRef::Live(_)]
		));

		dispatcher.release();
		dispatch.await.expect("dispatch");
	}

	#[tokio::test]
	async fn single_exchange_consumer_starts_before_producer_task_complete() {
		assert_single_exchange_consumer_pipelines_before_producer_completion().await;
	}

	#[tokio::test]
	async fn barrier_only_revert_would_break_the_pipelining_gate() {
		assert_single_exchange_consumer_pipelines_before_producer_completion().await;
	}

	#[tokio::test]
	async fn multi_upstream_streamable_both_consumer_dispatches_before_either_upstream_accepts() {
		assert_multi_upstream_streamable_join_dispatches_before_acceptance(false).await;
	}

	#[tokio::test]
	async fn multi_upstream_streamable_both_consumer_starts_before_sealed_manifests() {
		assert_multi_upstream_streamable_join_dispatches_before_acceptance(true).await;
	}

	#[tokio::test]
	async fn multi_upstream_non_streamable_one_side_keeps_barrier() {
		let left_exchange_id = ExchangeId::new(1233);
		let right_exchange_id = ExchangeId::new(1234);
		assert_multi_upstream_join_keeps_barrier(
			vec![streamable_shuffle_producer(
				StageId::new(0),
				TaskId::new(0),
				left_exchange_id,
			)],
			vec![non_streamable_shuffle_producer(
				StageId::new(1),
				TaskId::new(0),
				right_exchange_id,
			)],
			left_exchange_id,
			right_exchange_id,
			"one non-streamable upstream must keep the multi-upstream barrier",
		)
		.await;
	}

	#[tokio::test]
	async fn multi_upstream_non_streamable_both_sides_keeps_barrier() {
		let left_exchange_id = ExchangeId::new(1235);
		let right_exchange_id = ExchangeId::new(1236);
		assert_multi_upstream_join_keeps_barrier(
			vec![non_streamable_shuffle_producer(
				StageId::new(0),
				TaskId::new(0),
				left_exchange_id,
			)],
			vec![non_streamable_shuffle_producer(
				StageId::new(1),
				TaskId::new(0),
				right_exchange_id,
			)],
			left_exchange_id,
			right_exchange_id,
			"two non-streamable upstreams must keep the multi-upstream barrier",
		)
		.await;
	}

	#[tokio::test]
	async fn multi_upstream_multi_producer_fan_in_keeps_barrier() {
		let left_exchange_id = ExchangeId::new(1237);
		let right_exchange_id = ExchangeId::new(1238);
		assert_multi_upstream_join_keeps_barrier(
			vec![
				streamable_shuffle_producer(StageId::new(0), TaskId::new(0), left_exchange_id),
				streamable_shuffle_producer(StageId::new(0), TaskId::new(1), left_exchange_id),
			],
			vec![streamable_shuffle_producer(
				StageId::new(1),
				TaskId::new(0),
				right_exchange_id,
			)],
			left_exchange_id,
			right_exchange_id,
			"multi-producer fan-in must keep the multi-upstream barrier",
		)
		.await;
	}

	#[tokio::test]
	async fn multi_upstream_streamable_both_mixed_live_and_sealed_keeps_barrier() {
		let left_exchange_id = ExchangeId::new(1239);
		let right_exchange_id = ExchangeId::new(1240);
		let left = streamable_shuffle_producer(StageId::new(0), TaskId::new(0), left_exchange_id);
		let right = streamable_shuffle_producer(StageId::new(1), TaskId::new(0), right_exchange_id);
		let right_key = TaskKey::from_identity(right.spec.identity);
		let consumer = hash_join_consumer(
			StageId::new(2),
			left_exchange_id,
			StageId::new(0),
			right_exchange_id,
			StageId::new(1),
			JoinKind::Inner,
		);
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![left],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![right],
			},
			StagePlan {
				stage_id: StageId::new(2),
				upstream_stages: vec![StageId::new(0), StageId::new(1)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingTaskSetDispatcher::new([right_key]);
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(2),
			) => {
				seen.expect("left should seal before right producer starts");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before blocked right producer was observed: {result:?}");
			}
		}
		tokio::select! {
			no_consumer = tokio::time::timeout(
				std::time::Duration::from_millis(50),
				dispatcher.wait_for_seen(3),
			) => {
				no_consumer.expect_err("mixed sealed/live multi-upstream input is deferred");
			}
			result = &mut dispatch => {
				panic!("mixed sealed/live consumer dispatched before all inputs sealed: {result:?}");
			}
		}

		dispatcher.release();
		dispatch.await.expect("dispatch");
		let seen = dispatcher.seen();
		for input in &seen[2].inputs {
			let TaskInputBinding::ShuffleConsumer {
				producer_partitions,
				..
			} = input
			else {
				panic!("consumer shuffle input");
			};
			assert!(
				producer_partitions
					.iter()
					.all(|partition| matches!(partition, ShufflePartitionRef::Sealed(_)))
			);
		}
	}

	#[tokio::test]
	async fn single_upstream_streamable_path_unchanged() {
		assert_single_exchange_consumer_pipelines_before_producer_completion().await;
	}

	#[tokio::test]
	async fn non_streamable_exchange_falls_back_to_sealed_manifest() {
		let exchange_id = ExchangeId::new(120);
		let producer =
			non_streamable_shuffle_producer(StageId::new(0), TaskId::new(0), exchange_id);
		let producer_key = TaskKey::from_identity(producer.spec.identity);
		let consumer = shuffle_consumer(StageId::new(1), exchange_id, StageId::new(0));
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingProducerDispatcher::new(producer_key, exchange_id);
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(1),
			) => {
				seen.expect("producer should dispatch");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before blocked producer was released: {result:?}");
			}
		}
		tokio::select! {
			no_consumer = tokio::time::timeout(
				std::time::Duration::from_millis(50),
				dispatcher.wait_for_seen(2),
			) => {
				no_consumer.expect_err("non-streamable producer must not expose a live consumer path");
			}
			result = &mut dispatch => {
				panic!("non-streamable producer exposed a live consumer path: {result:?}");
			}
		}
		assert_eq!(dispatcher.seen().len(), 1);

		dispatcher.release();
		dispatch.await.expect("dispatch");
		let seen = dispatcher.seen();
		let TaskInputBinding::ShuffleConsumer {
			producer_partitions,
			..
		} = &seen[1].inputs[0]
		else {
			panic!("consumer shuffle input");
		};
		assert!(matches!(
			producer_partitions.as_slice(),
			[ShufflePartitionRef::Sealed(_)]
		));
	}

	#[tokio::test]
	async fn hash_shuffle_full_fan_in_still_waits_for_all_producers() {
		let exchange_id = ExchangeId::new(121);
		let producer_a = streamable_shuffle_producer(StageId::new(0), TaskId::new(0), exchange_id);
		let producer_b = streamable_shuffle_producer(StageId::new(0), TaskId::new(1), exchange_id);
		let producer_b_key = TaskKey::from_identity(producer_b.spec.identity);
		let consumer = shuffle_consumer(StageId::new(1), exchange_id, StageId::new(0));
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer_a, producer_b],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingProducerDispatcher::new(producer_b_key, exchange_id);
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
		seen = tokio::time::timeout(
			std::time::Duration::from_secs(1),
			dispatcher.wait_for_seen(2),
		) => {
			seen.expect("both producers should dispatch");
		}
		result = &mut dispatch => {
			panic!("dispatch completed before blocked producer was released: {result:?}");
		}
		}
		tokio::select! {
			no_consumer = tokio::time::timeout(
				std::time::Duration::from_millis(50),
				dispatcher.wait_for_seen(3),
			) => {
				no_consumer.expect_err("full-fan-in consumer must wait for every producer to seal");
			}
			result = &mut dispatch => {
				panic!("full-fan-in consumer dispatched before every producer sealed: {result:?}");
			}
		}

		dispatcher.release();
		dispatch.await.expect("dispatch");
		let seen = dispatcher.seen();
		let TaskInputBinding::ShuffleConsumer {
			producer_partitions,
			..
		} = &seen[2].inputs[0]
		else {
			panic!("consumer shuffle input");
		};
		assert_eq!(producer_partitions.len(), 2);
		assert!(
			producer_partitions
				.iter()
				.all(|partition| matches!(partition, ShufflePartitionRef::Sealed(_)))
		);
	}

	#[tokio::test]
	async fn consumer_live_refs_cover_all_expected_producers() {
		let exchange_id = ExchangeId::new(122);
		let producer_a = streamable_shuffle_producer(StageId::new(0), TaskId::new(0), exchange_id);
		let producer_b = streamable_shuffle_producer(StageId::new(0), TaskId::new(1), exchange_id);
		let consumer = shuffle_consumer(StageId::new(1), exchange_id, StageId::new(0));
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer_a, producer_b],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let never_blocked_key =
			TaskKey::from_identity(task(StageId::new(99), TaskId::new(99)).spec.identity);
		let dispatcher = BlockingProducerDispatcher::new(never_blocked_key, exchange_id);

		scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect("dispatch");

		let seen = dispatcher.seen();
		let TaskInputBinding::ShuffleConsumer {
			producer_partitions,
			..
		} = &seen[2].inputs[0]
		else {
			panic!("consumer shuffle input");
		};
		assert_eq!(producer_partitions.len(), 2);
		assert_eq!(
			producer_partitions
				.iter()
				.filter_map(|partition| match partition {
					ShufflePartitionRef::Sealed(sealed) => Some(sealed.address.producer_task_id),
					ShufflePartitionRef::Live(_) => None,
				})
				.collect::<Vec<_>>(),
			vec![TaskId::new(0), TaskId::new(1)]
		);
	}

	#[tokio::test]
	async fn stage_barrier_dispatches_consumer_after_upstream_acceptance() {
		let producer = task(StageId::new(0), TaskId::new(0));
		let consumer = task(StageId::new(1), TaskId::new(0));
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([completed(), completed()]);

		let run = scheduler
			.dispatch_loop(&stages, &mut dispatcher)
			.await
			.expect("dispatch");

		assert_eq!(run.dispatched[0].stage_id, StageId::new(0));
		assert_eq!(run.dispatched[1].stage_id, StageId::new(1));
	}

	#[tokio::test]
	async fn stage_barrier_waits_for_both_upstreams() {
		let left = task(StageId::new(0), TaskId::new(0));
		let right = task(StageId::new(1), TaskId::new(0));
		let consumer = task(StageId::new(2), TaskId::new(0));
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![left],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![],
				tasks: vec![right],
			},
			StagePlan {
				stage_id: StageId::new(2),
				upstream_stages: vec![StageId::new(0), StageId::new(1)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([completed(), completed(), completed()]);

		let run = scheduler
			.dispatch_loop(&stages, &mut dispatcher)
			.await
			.expect("dispatch");

		assert_eq!(run.dispatched[0].stage_id, StageId::new(0));
		assert_eq!(run.dispatched[1].stage_id, StageId::new(1));
		assert_eq!(run.dispatched[2].stage_id, StageId::new(2));
	}

	#[tokio::test]
	async fn multi_upstream_stage_keeps_stage_barrier() {
		let left = task(StageId::new(0), TaskId::new(0));
		let right = task(StageId::new(1), TaskId::new(0));
		let consumer = task(StageId::new(2), TaskId::new(0));
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![left],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![],
				tasks: vec![right],
			},
			StagePlan {
				stage_id: StageId::new(2),
				upstream_stages: vec![StageId::new(0), StageId::new(1)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let dispatcher = BlockingFirstDispatcher::new();
		let dispatch = scheduler.dispatch_loop(&stages, &dispatcher);
		tokio::pin!(dispatch);

		tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(2),
			) => {
				seen.expect("both upstream tasks should dispatch");
			}
			result = &mut dispatch => {
				panic!("dispatch completed before blocked upstreams were released: {result:?}");
			}
		}
		tokio::select! {
			no_consumer = tokio::time::timeout(
				std::time::Duration::from_millis(50),
				dispatcher.wait_for_seen(3),
			) => {
				no_consumer.expect_err("multi-upstream stage must keep the stage barrier");
			}
			result = &mut dispatch => {
				panic!("multi-upstream consumer dispatched before both upstreams completed: {result:?}");
			}
		}

		tokio::task::yield_now().await;
		dispatcher.release_first();
		let completed_run = tokio::select! {
			seen = tokio::time::timeout(
				std::time::Duration::from_secs(1),
				dispatcher.wait_for_seen(3),
			) => {
				seen.expect("consumer should dispatch after both upstreams complete");
				None
			}
			result = &mut dispatch => {
				let run = result.expect("dispatch");
				assert_eq!(dispatcher.seen().len(), 3);
				Some(run)
			}
		};
		let run = match completed_run {
			Some(run) => run,
			None => dispatch.await.expect("dispatch"),
		};
		assert_eq!(run.dispatched.len(), 3);
		assert_eq!(run.dispatched[2].stage_id, StageId::new(2));
	}

	#[tokio::test]
	async fn retryable_failure_retries_once_then_accepts() {
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![task(StageId::new(0), TaskId::new(0))],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::Failed(TaskFailureKind::TaskFailed {
				reason: "transient".to_string(),
				retryable: true,
			}),
			completed(),
		]);

		let run = scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect("dispatch");

		assert_eq!(run.dispatched.len(), 2);
		assert_eq!(run.dispatched[0].attempt_id, AttemptId::first());
		assert_eq!(run.dispatched[1].attempt_id, AttemptId::new(1));
		assert_eq!(run.telemetry.retry_count, 1);
	}

	#[tokio::test]
	async fn completed_task_telemetry_is_collected() {
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![task(StageId::new(0), TaskId::new(0))],
		};
		let mut telemetry = TaskTelemetry::default();
		telemetry.labels.operator_kind = "join".to_string();
		telemetry.counters.pulled_shuffle_bytes = 128;
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([DispatchOutcome::CompletedWithTelemetry {
			output: TaskCompletionOutput::FinalResult {
				output_digest: None,
			},
			batches: Vec::new(),
			telemetry: telemetry.clone(),
		}]);

		let run = scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect("dispatch");

		assert_eq!(run.telemetry.task_telemetry.len(), 1);
		let collected = &run.telemetry.task_telemetry[0];
		assert_eq!(collected.identity.stage_id, StageId::new(0));
		assert_eq!(collected.identity.task_id, TaskId::new(0));
		assert_eq!(collected.telemetry.labels.operator_kind, "join");
		assert_eq!(collected.telemetry.counters.pulled_shuffle_bytes, 128);
		assert!(collected.telemetry.phases.dispatch_wait_micros > 0);
	}

	#[tokio::test]
	async fn max_attempts_failure_marks_acceptance_failed() {
		let task = task(StageId::new(0), TaskId::new(0));
		let key = TaskKey::from_identity(task.spec.identity);
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![task],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let kind = TaskFailureKind::TaskFailed {
			reason: "still failing".to_string(),
			retryable: true,
		};
		let mut dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::Failed(kind.clone()),
			DispatchOutcome::Failed(kind.clone()),
		]);

		let err = scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect_err("max attempts fail");

		assert_eq!(
			err,
			SchedulerError::TaskFailed {
				key,
				kind: kind.clone(),
				passed_on: RowsPassedOn::No,
			}
		);
		assert_eq!(
			scheduler.state().acceptance_state(key),
			AcceptanceState::Failed { kind }
		);
	}

	#[tokio::test]
	async fn completed_shuffle_manifest_is_recorded() {
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: ExchangeId::new(9),
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let key = TaskKey::from_identity(producer.spec.identity);
		let manifest = PartitionManifest {
			query_id: producer.spec.identity.query_id,
			stage_id: producer.spec.identity.stage_id,
			task_id: producer.spec.identity.task_id,
			attempt_id: producer.spec.identity.attempt_id,
			exchange_id: ExchangeId::new(9),
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:0"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(1),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([3; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![producer],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([DispatchOutcome::Completed(
			TaskCompletionOutput::ShuffleProducer {
				manifest: manifest.clone(),
			},
		)]);

		let run = scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect("dispatch");

		assert_eq!(run.accepted_manifests.get(&key), Some(&manifest));
		assert_eq!(scheduler.accepted_manifest(key), Some(&manifest));
	}

	#[tokio::test]
	async fn coordinator_injects_merged_filter_into_probe_task_binding() {
		let build_exchange_id = ExchangeId::new(9);
		let probe_exchange_id = ExchangeId::new(10);
		let mut build = task(StageId::new(0), TaskId::new(0));
		build.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: build_exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: int64_partition_key(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let build_key = TaskKey::from_identity(build.spec.identity);
		let mut probe = task(StageId::new(1), TaskId::new(0));
		probe.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: probe_exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: int64_partition_key(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: Some(proven_probe_target()),
		};
		let build_manifest = PartitionManifest {
			query_id: build.spec.identity.query_id,
			stage_id: build.spec.identity.stage_id,
			task_id: build.spec.identity.task_id,
			attempt_id: build.spec.identity.attempt_id,
			exchange_id: build_exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(2),
				digest: ArrowIpcDigest::new([4; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let probe_manifest = PartitionManifest {
			query_id: probe.spec.identity.query_id,
			stage_id: probe.spec.identity.stage_id,
			task_id: probe.spec.identity.task_id,
			attempt_id: probe.spec.identity.attempt_id,
			exchange_id: probe_exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(2),
				digest: ArrowIpcDigest::new([5; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let build_batch = RecordBatch::try_new(
			Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
			vec![Arc::new(Int64Array::from(vec![10_i64, 20])) as ArrayRef],
		)
		.expect("build batch");
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: Vec::new(),
				tasks: vec![build],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![probe],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::CompletedWithBatches {
				output: TaskCompletionOutput::ShuffleProducer {
					manifest: build_manifest,
				},
				batches: vec![build_batch],
			},
			DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer {
				manifest: probe_manifest,
			}),
		]);

		let run = scheduler
			.dispatch_loop(&stages, &mut dispatcher)
			.await
			.expect("dispatch");

		let seen = dispatcher.seen();
		let TaskInputBinding::Scan {
			runtime_filter: Some(runtime_filter),
			..
		} = &seen[1].inputs[0]
		else {
			panic!("probe scan binding should carry runtime filter");
		};
		let accepted_build = run
			.accepted_manifests
			.get(&build_key)
			.expect("accepted build manifest");
		let fragment = accepted_build
			.runtime_filter_fragment
			.as_ref()
			.expect("build fragment");
		// ADR 537: the descriptor reproduces the carried proof exactly. The ordinal is the
		// proven physical one, not the producer's partition-key ordinal.
		assert_eq!(runtime_filter.probe_key_columns, vec![3]);
		assert_eq!(
			runtime_filter.probe_descriptor_fingerprint,
			proven_probe_target().probe_descriptor_fingerprint
		);
		assert_eq!(&runtime_filter.kind, &fragment.kind);
	}

	#[tokio::test]
	async fn coordinator_merge_excludes_retryable_failed_attempt() {
		let build_exchange_id = ExchangeId::new(19);
		let probe_exchange_id = ExchangeId::new(20);
		let mut build = task(StageId::new(0), TaskId::new(0));
		build.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: build_exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: int64_partition_key(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let mut probe = task(StageId::new(1), TaskId::new(0));
		probe.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: probe_exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: int64_partition_key(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: Some(proven_probe_target()),
		};
		let build_manifest = PartitionManifest {
			query_id: build.spec.identity.query_id,
			stage_id: build.spec.identity.stage_id,
			task_id: build.spec.identity.task_id,
			attempt_id: AttemptId::new(1),
			exchange_id: build_exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([6; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let probe_manifest = PartitionManifest {
			query_id: probe.spec.identity.query_id,
			stage_id: probe.spec.identity.stage_id,
			task_id: probe.spec.identity.task_id,
			attempt_id: probe.spec.identity.attempt_id,
			exchange_id: probe_exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([7; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let accepted_batch = RecordBatch::try_new(
			Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
			vec![Arc::new(Int64Array::from(vec![111_i64])) as ArrayRef],
		)
		.expect("accepted batch");
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: Vec::new(),
				tasks: vec![build],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![probe],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::Failed(TaskFailureKind::TaskFailed {
				reason: "transient".to_string(),
				retryable: true,
			}),
			DispatchOutcome::CompletedWithBatches {
				output: TaskCompletionOutput::ShuffleProducer {
					manifest: build_manifest,
				},
				batches: vec![accepted_batch],
			},
			DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer {
				manifest: probe_manifest,
			}),
		]);

		scheduler
			.dispatch_loop(&stages, &mut dispatcher)
			.await
			.expect("dispatch");

		let seen = dispatcher.seen();
		assert_eq!(seen[0].identity.attempt_id, AttemptId::first());
		assert_eq!(seen[1].identity.attempt_id, AttemptId::new(1));
		let TaskInputBinding::Scan {
			runtime_filter: Some(runtime_filter),
			..
		} = &seen[2].inputs[0]
		else {
			panic!("probe scan binding should carry retry fragment");
		};
		let accepted_fragment = build_runtime_filter_fragment(
			&[RecordBatch::try_new(
				Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
				vec![Arc::new(Int64Array::from(vec![111_i64])) as ArrayRef],
			)
			.expect("expected fragment batch")],
			&int64_partition_key(),
		)
		.expect("fragment result")
		.expect("fragment");
		assert_eq!(&runtime_filter.kind, &accepted_fragment.kind);
	}

	#[test]
	fn coordinator_merge_order_invariant() {
		let query_id = QueryId::from_u128(99);
		let stage_id = StageId::new(3);
		let fragment_a = runtime_filter_fragment(vec![0b0000_1111, 0], 2);
		let fragment_b = runtime_filter_fragment(vec![0, 0b1111_0000], 2);
		let mut left = DistributedScheduler::new(registry());
		left.record_runtime_filter_fragment(query_id, stage_id, fragment_a.clone());
		left.record_runtime_filter_fragment(query_id, stage_id, fragment_b.clone());
		let mut right = DistributedScheduler::new(registry());
		right.record_runtime_filter_fragment(query_id, stage_id, fragment_b);
		right.record_runtime_filter_fragment(query_id, stage_id, fragment_a);

		assert_eq!(
			left.runtime_filter_merges.get(&(query_id, stage_id)),
			right.runtime_filter_merges.get(&(query_id, stage_id))
		);
		assert_eq!(
			left.runtime_filter_merges.get(&(query_id, stage_id)),
			Some(&RuntimeFilterMerge::Active(runtime_filter_fragment(
				vec![0b0000_1111, 0b1111_0000],
				2
			)))
		);
	}

	#[test]
	fn coordinator_merge_drops_incompatible_fragments() {
		let query_id = QueryId::from_u128(100);
		let stage_id = StageId::new(4);
		let mut scheduler = DistributedScheduler::new(registry());

		scheduler.record_runtime_filter_fragment(
			query_id,
			stage_id,
			runtime_filter_fragment(vec![0b0000_1111, 0], 2),
		);
		scheduler.record_runtime_filter_fragment(
			query_id,
			stage_id,
			runtime_filter_fragment(vec![0, 0b1111_0000], 3),
		);

		assert_eq!(
			scheduler.runtime_filter_merges.get(&(query_id, stage_id)),
			Some(&RuntimeFilterMerge::Dropped)
		);
	}

	#[tokio::test]
	async fn cancel_query_removes_manifests_and_closes_tasks() {
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: ExchangeId::new(9),
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let query_id = producer.spec.identity.query_id;
		let key = TaskKey::from_identity(producer.spec.identity);
		let manifest = PartitionManifest {
			query_id,
			stage_id: producer.spec.identity.stage_id,
			task_id: producer.spec.identity.task_id,
			attempt_id: producer.spec.identity.attempt_id,
			exchange_id: ExchangeId::new(9),
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:0"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(1),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([3; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![producer],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([DispatchOutcome::Completed(
			TaskCompletionOutput::ShuffleProducer { manifest },
		)]);
		scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect("dispatch");

		let cancelled = scheduler.cancel_query(query_id);

		assert_eq!(cancelled, CancelledTaskCount::new(1));
		assert_eq!(scheduler.telemetry.cancellation_cleanup_count, 1);
		assert_eq!(scheduler.accepted_manifest(key), None);
		assert_eq!(
			scheduler.state().acceptance_state(key),
			AcceptanceState::Cancelled
		);
	}

	#[tokio::test]
	async fn worker_loss_removes_accepted_manifest_and_records_replacement_attempt() {
		let worker_id = WorkerId::from_u128(1);
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: ExchangeId::new(9),
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let key = TaskKey::from_identity(producer.spec.identity);
		let manifest = PartitionManifest {
			query_id: producer.spec.identity.query_id,
			stage_id: producer.spec.identity.stage_id,
			task_id: producer.spec.identity.task_id,
			attempt_id: producer.spec.identity.attempt_id,
			exchange_id: ExchangeId::new(9),
			producer_worker_id: worker_id,
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:0"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(1),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([3; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![producer],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([DispatchOutcome::Completed(
			TaskCompletionOutput::ShuffleProducer { manifest },
		)]);
		scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect("dispatch");

		let invalidated = scheduler.mark_worker_lost(worker_id);

		assert_eq!(invalidated.producers.len(), 1);
		assert!(invalidated.consumers.is_empty());
		assert_eq!(invalidated.producers[0].key, key);
		assert_eq!(
			invalidated.producers[0].invalidated_attempt,
			AttemptId::first()
		);
		assert_eq!(
			invalidated.producers[0].replacement_attempt,
			AttemptId::new(1)
		);
		assert_eq!(scheduler.accepted_manifest(key), None);
		assert_eq!(
			scheduler.state().acceptance_state(key),
			AcceptanceState::Invalidated {
				attempt_id: AttemptId::first(),
				worker_id,
			}
		);
		assert_eq!(
			scheduler.state().pending_attempt(key),
			Some(key.attempt(AttemptId::new(1)))
		);
	}

	#[tokio::test]
	async fn heartbeat_expiry_invalidates_accepted_manifest() {
		let worker_id = WorkerId::from_u128(1);
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: ExchangeId::new(9),
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let key = TaskKey::from_identity(producer.spec.identity);
		let manifest = PartitionManifest {
			query_id: producer.spec.identity.query_id,
			stage_id: producer.spec.identity.stage_id,
			task_id: producer.spec.identity.task_id,
			attempt_id: producer.spec.identity.attempt_id,
			exchange_id: ExchangeId::new(9),
			producer_worker_id: worker_id,
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:0"),
			partitions: vec![PartitionEntry {
				partition_id: PartitionId::new(0),
				size_bytes: ByteCount::new(1),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([3; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![producer],
		};
		let registry = Arc::new(StaticWorkerRegistry::new([worker_entry(
			worker_id,
			ActiveTaskCount::default(),
		)]));
		let mut scheduler = DistributedScheduler::new(registry.clone());
		let mut dispatcher = ScriptedDispatcher::new([DispatchOutcome::Completed(
			TaskCompletionOutput::ShuffleProducer { manifest },
		)]);
		scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect("dispatch");

		let invalidations = scheduler.expire_worker_heartbeats(
			UnixMillis::new(600),
			crate::distributed::budget::DurationMillis::new(100),
			crate::distributed::budget::DurationMillis::new(500),
		);

		assert_eq!(invalidations.len(), 1);
		assert_eq!(invalidations[0].producers.len(), 1);
		assert_eq!(scheduler.accepted_manifest(key), None);
		assert_eq!(
			scheduler.state().pending_attempt(key),
			Some(key.attempt(AttemptId::new(1)))
		);
		assert_eq!(
			registry.resolve(worker_id).expect("worker").lease.epoch,
			crate::distributed::identity::LeaseEpoch::new(2)
		);
	}

	#[test]
	fn worker_loss_cascades_to_consumers_referencing_invalidated_manifest() {
		let producer_worker_id = WorkerId::from_u128(1);
		let consumer_worker_id = WorkerId::from_u128(2);
		let exchange_id = ExchangeId::new(9);
		let partition_id = PartitionId::new(0);
		let producer_identity = TaskIdentity::new(
			QueryId::from_u128(10),
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let consumer_identity = TaskIdentity::new(
			QueryId::from_u128(10),
			StageId::new(1),
			TaskId::new(0),
			AttemptId::first(),
		);
		let producer_key = TaskKey::from_identity(producer_identity);
		let consumer_key = TaskKey::from_identity(consumer_identity);
		let address = PartitionAddress {
			query_id: producer_identity.query_id,
			exchange_id,
			producer_stage_id: producer_identity.stage_id,
			producer_task_id: producer_identity.task_id,
			attempt_id: producer_identity.attempt_id,
			partition_id,
		};
		let manifest = PartitionManifest {
			query_id: producer_identity.query_id,
			stage_id: producer_identity.stage_id,
			task_id: producer_identity.task_id,
			attempt_id: producer_identity.attempt_id,
			exchange_id,
			producer_worker_id,
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:0"),
			partitions: vec![PartitionEntry {
				partition_id,
				size_bytes: ByteCount::new(1),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([3; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let mut scheduler = DistributedScheduler::new(registry());
		scheduler.state.spawn_attempt(producer_identity);
		scheduler.state.set_attempt_state(
			producer_identity,
			AttemptState::Completed {
				worker_id: producer_worker_id,
			},
		);
		scheduler
			.state
			.accept_completed(producer_identity, producer_worker_id)
			.expect("accept producer");
		scheduler.state.spawn_attempt(consumer_identity);
		scheduler.state.set_attempt_state(
			consumer_identity,
			AttemptState::Completed {
				worker_id: consumer_worker_id,
			},
		);
		scheduler
			.state
			.accept_completed(consumer_identity, consumer_worker_id)
			.expect("accept consumer");
		scheduler.accepted_manifests.insert(producer_key, manifest);
		scheduler
			.task_dependencies
			.insert(consumer_key, vec![address]);

		let invalidated = scheduler.mark_worker_lost(producer_worker_id);

		assert_eq!(invalidated.producers.len(), 1);
		assert_eq!(invalidated.consumers.len(), 1);
		assert_eq!(invalidated.producers[0].key, producer_key);
		assert_eq!(invalidated.consumers[0].key, consumer_key);
		assert_eq!(scheduler.accepted_manifest(producer_key), None);
		assert_eq!(
			scheduler.state().pending_attempt(producer_key),
			Some(producer_key.attempt(AttemptId::new(1)))
		);
		assert_eq!(
			scheduler.state().pending_attempt(consumer_key),
			Some(consumer_key.attempt(AttemptId::new(1)))
		);
		assert!(!scheduler.task_dependencies.contains_key(&consumer_key));
	}

	#[tokio::test]
	async fn redispatch_after_worker_loss_uses_replacement_attempt_id() {
		let lost_worker_id = WorkerId::from_u128(1);
		let replacement_worker_id = WorkerId::from_u128(2);
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: vec![task(StageId::new(0), TaskId::new(0))],
		};
		let key = TaskKey::from_identity(stage.tasks[0].spec.identity);
		let mut scheduler = DistributedScheduler::new(failover_registry());
		let mut first_dispatch = ScriptedDispatcher::new([completed()]);
		scheduler
			.dispatch_loop(std::slice::from_ref(&stage), &mut first_dispatch)
			.await
			.expect("first dispatch");
		scheduler.mark_worker_lost(lost_worker_id);
		let mut second_dispatch = ScriptedDispatcher::new([completed()]);

		let run = scheduler
			.dispatch_loop(&[stage], &mut second_dispatch)
			.await
			.expect("redispatch");

		assert_eq!(run.dispatched, vec![key.attempt(AttemptId::new(1))]);
		assert_eq!(
			scheduler.state().acceptance_state(key),
			AcceptanceState::LiveAccepted {
				attempt_id: AttemptId::new(1),
				worker_id: replacement_worker_id,
				drained: false,
			}
		);
	}

	#[tokio::test]
	async fn consumer_specs_materialize_partition_refs_from_accepted_manifests() {
		let exchange_id = ExchangeId::new(9);
		let partition_id = PartitionId::new(0);
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let mut consumer = task(StageId::new(1), TaskId::new(0));
		consumer.spec.inputs = vec![TaskInputBinding::ShuffleConsumer {
			exchange_id,
			producer_stage_id: StageId::new(0),
			partition_id,
			producer_partitions: Vec::new(),
		}];
		let endpoint = WorkerEndpoint::new("127.0.0.1:9191");
		let manifest = PartitionManifest {
			query_id: producer.spec.identity.query_id,
			stage_id: producer.spec.identity.stage_id,
			task_id: producer.spec.identity.task_id,
			attempt_id: producer.spec.identity.attempt_id,
			exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: endpoint.clone(),
			partitions: vec![PartitionEntry {
				partition_id,
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([4; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer {
				manifest: manifest.clone(),
			}),
			completed(),
		]);

		scheduler
			.dispatch_loop(&stages, &mut dispatcher)
			.await
			.expect("dispatch");

		let seen = dispatcher.seen();
		let TaskInputBinding::ShuffleConsumer {
			producer_partitions,
			..
		} = &seen[1].inputs[0]
		else {
			panic!("consumer input should remain a shuffle consumer");
		};
		assert_eq!(producer_partitions.len(), 1);
		assert_eq!(producer_partitions[0].endpoint(), &endpoint);
		assert_eq!(producer_partitions[0].address().partition_id, partition_id);
	}

	#[tokio::test]
	async fn producer_is_marked_drained_after_downstream_acceptance() {
		let exchange_id = ExchangeId::new(9);
		let partition_id = PartitionId::new(0);
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let producer_key = TaskKey::from_identity(producer.spec.identity);
		let mut consumer = task(StageId::new(1), TaskId::new(0));
		consumer.spec.inputs = vec![TaskInputBinding::ShuffleConsumer {
			exchange_id,
			producer_stage_id: StageId::new(0),
			partition_id,
			producer_partitions: Vec::new(),
		}];
		let manifest = PartitionManifest {
			query_id: producer.spec.identity.query_id,
			stage_id: producer.spec.identity.stage_id,
			task_id: producer.spec.identity.task_id,
			attempt_id: producer.spec.identity.attempt_id,
			exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
			partitions: vec![PartitionEntry {
				partition_id,
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([4; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer { manifest }),
			completed(),
		]);

		scheduler
			.dispatch_loop(&stages, &mut dispatcher)
			.await
			.expect("dispatch");

		assert_eq!(
			scheduler.state().acceptance_state(producer_key),
			AcceptanceState::LiveAccepted {
				attempt_id: AttemptId::first(),
				worker_id: WorkerId::from_u128(1),
				drained: true,
			}
		);
	}

	#[tokio::test]
	async fn consumer_exchange_id_mismatch_is_rejected_before_dispatch() {
		let manifest_exchange_id = ExchangeId::new(9);
		let consumer_exchange_id = ExchangeId::new(10);
		let partition_id = PartitionId::new(0);
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id: manifest_exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Live,
			runtime_filter_probe_target: None,
		};
		let mut consumer = task(StageId::new(1), TaskId::new(0));
		consumer.spec.inputs = vec![TaskInputBinding::ShuffleConsumer {
			exchange_id: consumer_exchange_id,
			producer_stage_id: StageId::new(0),
			partition_id,
			producer_partitions: Vec::new(),
		}];
		let manifest = PartitionManifest {
			query_id: producer.spec.identity.query_id,
			stage_id: producer.spec.identity.stage_id,
			task_id: producer.spec.identity.task_id,
			attempt_id: producer.spec.identity.attempt_id,
			exchange_id: manifest_exchange_id,
			producer_worker_id: WorkerId::from_u128(1),
			producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
			partitions: vec![PartitionEntry {
				partition_id,
				size_bytes: ByteCount::new(8),
				row_count: RowCount::new(1),
				digest: ArrowIpcDigest::new([4; 32]),
			}],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let stages = [
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: vec![consumer],
			},
		];
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer { manifest }),
			completed(),
		]);

		let error = scheduler
			.dispatch_loop(&stages, &mut dispatcher)
			.await
			.expect_err("exchange id mismatch");

		assert!(matches!(
			error,
			SchedulerError::PartitionManifestMismatch { ref message }
				if message.contains("ExchangeId")
		));
		assert_eq!(dispatcher.seen().len(), 1);
	}

	#[tokio::test]
	async fn consumer_stage_reports_no_progress_until_barrier_opens() {
		let stage = StagePlan {
			stage_id: StageId::new(1),
			upstream_stages: vec![StageId::new(0)],
			tasks: vec![task(StageId::new(1), TaskId::new(0))],
		};
		let mut scheduler = DistributedScheduler::new(registry());
		let mut dispatcher = ScriptedDispatcher::new([completed()]);

		let err = scheduler
			.dispatch_loop(&[stage], &mut dispatcher)
			.await
			.expect_err("barrier remains closed");

		assert_eq!(
			err,
			SchedulerError::NoProgress {
				blocked_stages: vec![StageId::new(1)],
			}
		);
		assert!(dispatcher.seen().is_empty());
	}
	// ---- ADR 626 Stage B: query-local recovery from unannounced loss ----

	const DEAD_DEADLINE: crate::error::EstablishmentFailure =
		crate::error::EstablishmentFailure::DeadlineExpired {
			deadline_millis: 5_000,
		};

	fn recovery_registry(count: u128) -> StaticWorkerRegistry {
		StaticWorkerRegistry::new((1..=count).map(|id| {
			let mut entry = worker_entry(WorkerId::from_u128(id), ActiveTaskCount::default());
			entry.endpoint = WorkerEndpoint::new(format!("127.0.0.1:{}", 9100 + id));
			entry
		}))
	}

	fn experiment() -> RecoveryExperiment {
		RecoveryExperiment::from_millis(5_000, 12_000).expect("experiment")
	}

	/// One sealed producer (stage 0) and `consumers` final-stage consumers (stage 1) of it.
	fn sealed_shuffle(query: u128, consumers: u32) -> Vec<StagePlan> {
		let exchange_id = ExchangeId::new(7);
		let mut producer = task(StageId::new(0), TaskId::new(0));
		producer.spec.identity.query_id = QueryId::from_u128(query);
		producer.spec.output = TaskOutputBinding::ShuffleProducer {
			exchange_id,
			partition_count: crate::distributed::task::PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: crate::distributed::task::ShufflePublishMode::Sealed,
			runtime_filter_probe_target: None,
		};
		let consumer_tasks = (0..consumers)
			.map(|index| {
				let mut consumer = task(StageId::new(1), TaskId::new(index));
				consumer.spec.identity.query_id = QueryId::from_u128(query);
				consumer.spec.inputs = vec![TaskInputBinding::ShuffleConsumer {
					exchange_id,
					producer_stage_id: StageId::new(0),
					partition_id: PartitionId::new(0),
					producer_partitions: Vec::new(),
				}];
				consumer
			})
			.collect();
		vec![
			StagePlan {
				stage_id: StageId::new(0),
				upstream_stages: vec![],
				tasks: vec![producer],
			},
			StagePlan {
				stage_id: StageId::new(1),
				upstream_stages: vec![StageId::new(0)],
				tasks: consumer_tasks,
			},
		]
	}

	/// Workers in `dead_dispatch` time out the coordinator's dial (optionally only for stage 1);
	/// a consumer whose sealed input lives on a worker in `unreachable_producers` reports
	/// `ProducerUnreachable`; confirmations follow the script.
	#[derive(Default)]
	struct RecoveryDispatcher {
		dead_dispatch: HashSet<WorkerId>,
		dead_only_for_consumers: bool,
		unreachable_producers: HashSet<WorkerId>,
		/// Overrides the reported attempt (to make an unbound report).
		reported_attempt: Option<AttemptId>,
		/// Overrides the reported failure (to make a non-liveness report).
		reported_failure: Option<crate::error::EstablishmentFailure>,
		/// When set, only these consumer tasks report an unreachable producer.
		reporting_tasks: Option<HashSet<TaskId>>,
		/// Consumer tasks that hang forever while reading from an unreachable producer.
		hanging_tasks: HashSet<TaskId>,
		/// Completed consumers return one row each, so duplicated results are countable.
		rows: bool,
		confirmations: Mutex<VecDeque<ConfirmationOutcome>>,
		confirmed: Mutex<Vec<WorkerId>>,
		seen: Mutex<Vec<(WorkerId, TaskIdentity)>>,
	}

	impl RecoveryDispatcher {
		fn confirming(mut self, outcomes: impl IntoIterator<Item = ConfirmationOutcome>) -> Self {
			self.confirmations = Mutex::new(outcomes.into_iter().collect());
			self
		}
		fn seen(&self) -> Vec<(WorkerId, TaskIdentity)> {
			self.seen.lock().expect("seen").clone()
		}
		fn confirmed(&self) -> Vec<WorkerId> {
			self.confirmed.lock().expect("confirmed").clone()
		}
	}

	#[async_trait]
	impl TaskDispatcher for RecoveryDispatcher {
		fn passes_on_final_batches(&self) -> bool {
			false
		}

		async fn dispatch(&self, worker: &WorkerEntry, spec: &TaskSpec) -> DispatchOutcome {
			self.seen
				.lock()
				.expect("seen")
				.push((worker.worker_id, spec.identity));
			let consumer = spec.identity.stage_id == StageId::new(1);
			if self.dead_dispatch.contains(&worker.worker_id)
				&& (consumer || !self.dead_only_for_consumers)
			{
				return DispatchOutcome::WorkerUnreachable {
					failure: DEAD_DEADLINE,
					elapsed_micros: 5_000_000,
				};
			}
			if let TaskOutputBinding::ShuffleProducer { exchange_id, .. } = spec.output {
				let mut manifest = manifest_for_spec(spec, exchange_id);
				manifest.producer_worker_id = worker.worker_id;
				manifest.producer_endpoint = worker.endpoint.clone();
				return DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer {
					manifest,
				});
			}
			for input in &spec.inputs {
				if let TaskInputBinding::ShuffleConsumer {
					producer_partitions,
					..
				} = input
				{
					for partition in producer_partitions
						.iter()
						.filter_map(ShufflePartitionRef::as_sealed)
					{
						if self.unreachable_producers.contains(&partition.worker_id) {
							let task_id = spec.identity.task_id;
							if self.hanging_tasks.contains(&task_id) {
								std::future::pending::<()>().await;
							}
							if self
								.reporting_tasks
								.as_ref()
								.is_some_and(|reporting| !reporting.contains(&task_id))
							{
								continue;
							}
							let mut address = partition.address;
							if let Some(attempt) = self.reported_attempt {
								address.attempt_id = attempt;
							}
							return DispatchOutcome::Failed(TaskFailureKind::ProducerUnreachable {
								producer_worker: partition.worker_id,
								producer_endpoint: partition.endpoint.as_str().to_string(),
								address,
								failure: self.reported_failure.clone().unwrap_or(DEAD_DEADLINE),
								elapsed_micros: 5_000_000,
							});
						}
					}
				}
			}
			if self.rows {
				let schema = Arc::new(Schema::new(vec![Field::new(
					"task",
					DataType::Int64,
					false,
				)]));
				let batch = RecordBatch::try_new(
					schema,
					vec![Arc::new(Int64Array::from(vec![i64::from(
						spec.identity.task_id.get(),
					)])) as ArrayRef],
				)
				.expect("batch");
				return DispatchOutcome::CompletedWithBatches {
					output: TaskCompletionOutput::FinalResult {
						output_digest: None,
					},
					batches: vec![batch],
				};
			}
			completed()
		}

		async fn confirm_worker(
			&self,
			worker: &WorkerEntry,
			_deadline: std::time::Duration,
		) -> ConfirmationOutcome {
			self.confirmed
				.lock()
				.expect("confirmed")
				.push(worker.worker_id);
			self.confirmations
				.lock()
				.expect("confirmations")
				.pop_front()
				.expect("scripted confirmation")
		}
	}

	fn liveness() -> ConfirmationOutcome {
		ConfirmationOutcome::Liveness {
			failure: crate::error::EstablishmentFailure::DeadlineExpired {
				deadline_millis: 12_000,
			},
			elapsed_micros: 12_000_000,
		}
	}

	fn event_names(scheduler: &DistributedScheduler<StaticWorkerRegistry>) -> Vec<&'static str> {
		scheduler
			.telemetry
			.recovery_events
			.iter()
			.map(|event| match event.kind {
				RecoveryEventKind::EstablishmentTimedOut { .. } => "establishment_timed_out",
				RecoveryEventKind::ReportAccepted { .. } => "report_accepted",
				RecoveryEventKind::ConfirmationStarted { .. } => "confirmation_started",
				RecoveryEventKind::ConfirmationEnded { .. } => "confirmation_ended",
				RecoveryEventKind::ConfirmationDiscarded { .. } => "confirmation_discarded",
				RecoveryEventKind::Excluded { .. } => "excluded",
				RecoveryEventKind::LinkRetry { .. } => "link_retry",
				RecoveryEventKind::Superseded { .. } => "superseded",
				RecoveryEventKind::ReplayDispatched { .. } => "replay_dispatched",
				RecoveryEventKind::StaleOutcome { .. } => "stale_outcome",
			})
			.collect()
	}

	#[tokio::test]
	async fn a_confirmed_liveness_failure_replays_the_lost_producer_query_locally() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			..Default::default()
		}
		.confirming([liveness()]);
		let run = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect("recovers");
		assert_eq!(dispatcher.confirmed(), vec![WorkerId::from_u128(1)]);
		let seen = dispatcher.seen();
		let producer_key = TaskKey::from_identity(stages[0].tasks[0].spec.identity);
		// The replacement producer and consumer ran, never on the excluded worker.
		assert!(seen.contains(&(
			WorkerId::from_u128(2),
			producer_key.attempt(AttemptId::new(1))
		)));
		assert!(
			seen.iter()
				.filter(|(_, identity)| identity.attempt_id.get() > 0)
				.all(|(worker, _)| *worker != WorkerId::from_u128(1)),
			"{seen:?}"
		);
		assert_eq!(
			run.accepted_manifests[&producer_key].producer_worker_id,
			WorkerId::from_u128(2)
		);
		let events = event_names(&scheduler);
		for expected in [
			"report_accepted",
			"confirmation_started",
			"confirmation_ended",
			"excluded",
			"replay_dispatched",
		] {
			assert!(
				events.contains(&expected),
				"{expected} missing from {events:?}"
			);
		}
		// Query-local: the registry still lists the worker as live.
		assert_eq!(
			scheduler
				.registry
				.resolve(WorkerId::from_u128(1))
				.expect("worker")
				.status,
			WorkerStatus::Live
		);
		// Scheduler-scope reservations were released exactly once, through every failure,
		// park and replay (remote work on a peer is a separate property, fenced on return).
		for id in 1..=3 {
			assert_eq!(
				scheduler
					.registry
					.resolve(WorkerId::from_u128(id))
					.expect("worker")
					.resources
					.active_tasks,
				ActiveTaskCount::default(),
				"worker {id} still holds a reservation"
			);
		}
	}

	#[tokio::test]
	async fn a_dispatch_timeout_excludes_the_target_without_invalidating_its_manifests() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			dead_dispatch: HashSet::from([WorkerId::from_u128(1)]),
			dead_only_for_consumers: true,
			..Default::default()
		};
		let run = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect("completes elsewhere");
		let producer_key = TaskKey::from_identity(stages[0].tasks[0].spec.identity);
		// The producer accepted on worker 1 stays accepted: the dispatch path invalidates nothing.
		assert_eq!(
			run.accepted_manifests[&producer_key].producer_worker_id,
			WorkerId::from_u128(1)
		);
		assert_eq!(
			run.accepted_manifests[&producer_key].attempt_id,
			AttemptId::first()
		);
		assert!(dispatcher.confirmed().is_empty());
		let events = event_names(&scheduler);
		assert!(events.contains(&"establishment_timed_out") && events.contains(&"excluded"));
		assert!(!events.contains(&"confirmation_started") && !events.contains(&"superseded"));
		let consumer_key = TaskKey::from_identity(stages[1].tasks[0].spec.identity);
		assert!(dispatcher.seen().contains(&(
			WorkerId::from_u128(2),
			consumer_key.attempt(AttemptId::new(1))
		)));
	}

	#[tokio::test]
	async fn a_link_specific_failure_retries_once_on_another_worker_then_fails() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			..Default::default()
		}
		.confirming([
			ConfirmationOutcome::Acknowledged {
				elapsed_micros: 900,
			},
			ConfirmationOutcome::Acknowledged {
				elapsed_micros: 900,
			},
		]);
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("a second link-specific failure is terminal");
		assert!(
			matches!(
				error,
				SchedulerError::TaskFailed {
					kind: TaskFailureKind::ProducerUnreachable { .. },
					..
				}
			),
			"{error:?}"
		);
		let events = event_names(&scheduler);
		assert_eq!(
			events
				.iter()
				.filter(|event| **event == "link_retry")
				.count(),
			1
		);
		assert!(!events.contains(&"excluded"), "{events:?}");
		let consumer_key = TaskKey::from_identity(stages[1].tasks[0].spec.identity);
		let consumer_workers = dispatcher
			.seen()
			.into_iter()
			.filter(|(_, identity)| TaskKey::from_identity(*identity) == consumer_key)
			.map(|(worker, _)| worker)
			.collect::<Vec<_>>();
		assert_eq!(consumer_workers.len(), 2);
		assert_ne!(
			consumer_workers[0], consumer_workers[1],
			"the retry avoids the failed worker"
		);
	}

	#[tokio::test]
	async fn a_refused_confirmation_is_terminal_and_replays_nothing() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			..Default::default()
		}
		.confirming([ConfirmationOutcome::Refused {
			reason: "TLS alert 42".to_string(),
		}]);
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("refusal is terminal");
		assert!(
			matches!(error, SchedulerError::ConfirmationRefused { .. }),
			"{error:?}"
		);
		let events = event_names(&scheduler);
		assert!(
			!events.contains(&"excluded") && !events.contains(&"replay_dispatched"),
			"{events:?}"
		);
	}

	#[tokio::test]
	async fn a_dispatcher_that_cannot_confirm_never_turns_a_report_into_replay() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		// ScriptedDispatcher keeps the default `confirm_worker` (Unsupported).
		let producer_spec = stages[0].tasks[0].spec.clone();
		let mut manifest = manifest_for_spec(&producer_spec, ExchangeId::new(7));
		manifest.producer_endpoint = WorkerEndpoint::new("127.0.0.1:9101");
		let address = PartitionAddress {
			query_id: producer_spec.identity.query_id,
			exchange_id: ExchangeId::new(7),
			producer_stage_id: StageId::new(0),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::first(),
			partition_id: PartitionId::new(0),
		};
		let dispatcher = ScriptedDispatcher::new([
			DispatchOutcome::Completed(TaskCompletionOutput::ShuffleProducer { manifest }),
			DispatchOutcome::Failed(TaskFailureKind::ProducerUnreachable {
				producer_worker: WorkerId::from_u128(1),
				producer_endpoint: "127.0.0.1:9101".to_string(),
				address,
				failure: DEAD_DEADLINE,
				elapsed_micros: 1,
			}),
		]);
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("unconfirmable");
		assert!(
			matches!(error, SchedulerError::ConfirmationRefused { .. }),
			"{error:?}"
		);
	}

	#[tokio::test]
	async fn an_unbound_report_is_a_protocol_violation_before_any_change() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			reported_attempt: Some(AttemptId::new(7)),
			..Default::default()
		};
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("an unbound report");
		assert!(
			matches!(error, SchedulerError::ProtocolViolation { .. }),
			"{error:?}"
		);
		assert!(dispatcher.confirmed().is_empty());
		assert!(scheduler.telemetry.recovery_events.is_empty());
	}

	#[tokio::test]
	async fn simultaneous_reports_of_one_worker_share_one_confirmation() {
		let stages = sealed_shuffle(10, 2);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			..Default::default()
		}
		.confirming([liveness()]);
		scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect("recovers");
		assert_eq!(
			dispatcher.confirmed(),
			vec![WorkerId::from_u128(1)],
			"coalesced"
		);
		let events = event_names(&scheduler);
		assert_eq!(
			events
				.iter()
				.filter(|event| **event == "report_accepted")
				.count(),
			2
		);
		assert_eq!(
			events.iter().filter(|event| **event == "excluded").count(),
			1
		);
	}

	#[tokio::test]
	async fn a_late_liveness_confirmation_is_discarded_without_a_second_replay() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let producer = stages[0].tasks[0].spec.identity;
		let key = TaskKey::from_identity(producer);
		// The producer was accepted on worker 1, suspected, then replaced and re-accepted on
		// worker 2 by another path before the confirmation came back.
		scheduler.state.spawn_attempt(producer);
		scheduler.state.set_attempt_state(
			producer,
			AttemptState::Completed {
				worker_id: WorkerId::from_u128(1),
			},
		);
		scheduler
			.state
			.accept_completed(producer, WorkerId::from_u128(1))
			.expect("accept");
		let suspicion = scheduler
			.query_recovery
			.entry(key.query_id)
			.or_default()
			.suspicions
			.entry(WorkerId::from_u128(1))
			.or_default();
		suspicion.started = true;
		suspicion.consumers.push(ParkedConsumer {
			identity: TaskKey::from_identity(stages[1].tasks[0].spec.identity)
				.attempt(AttemptId::first()),
			worker: WorkerId::from_u128(3),
			kind: TaskFailureKind::Cancelled,
			producer: key,
			producer_attempt: AttemptId::first(),
			producer_worker: WorkerId::from_u128(1),
			producer_endpoint: "127.0.0.1:9101".to_string(),
		});
		scheduler.state.invalidate_task(key).expect("invalidate");
		scheduler.state.reopen_invalidated(key).expect("reopen");
		let replacement = key.attempt(AttemptId::new(1));
		scheduler.state.set_attempt_state(
			replacement,
			AttemptState::Completed {
				worker_id: WorkerId::from_u128(2),
			},
		);
		scheduler
			.state
			.accept_completed(replacement, WorkerId::from_u128(2))
			.expect("accept replacement");
		let (mut completed, mut finals, mut in_flight) =
			(BTreeSet::new(), Vec::new(), HashMap::new());
		scheduler
			.apply_confirmation(
				key.query_id,
				WorkerId::from_u128(1),
				liveness(),
				&mut completed,
				&mut finals,
				&mut in_flight,
			)
			.expect("applied");
		assert_eq!(
			event_names(&scheduler),
			vec!["confirmation_ended", "confirmation_discarded"]
		);
		assert_eq!(
			scheduler.state.acceptance_state(key),
			AcceptanceState::LiveAccepted {
				attempt_id: AttemptId::new(1),
				worker_id: WorkerId::from_u128(2),
				drained: false
			}
		);
	}

	#[tokio::test]
	async fn stale_and_unknown_outcomes_are_fenced_before_any_change() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let consumer = stages[1].tasks[0].spec.clone();
		let worker = WorkerId::from_u128(2);
		scheduler.state.spawn_attempt(consumer.identity);
		scheduler.state.set_attempt_state(
			consumer.identity,
			AttemptState::Running { worker_id: worker },
		);
		scheduler
			.state
			.supersede_attempt(consumer.identity)
			.expect("superseded");
		let completion = |identity: TaskIdentity, worker_id: WorkerId| TaskAttemptCompletion {
			key: TaskKey::from_identity(identity),
			identity,
			worker_id,
			reservation: WorkerReservation::unreserved(worker_id),
			spec: TaskSpec {
				identity,
				..consumer.clone()
			},
			dispatch_wait_micros: 0,
			outcome: DispatchOutcome::CompletedWithBatches {
				output: TaskCompletionOutput::FinalResult {
					output_digest: None,
				},
				batches: vec![RecordBatch::new_empty(Arc::new(Schema::empty()))],
			},
		};
		let (mut completed, mut finals) = (BTreeSet::new(), Vec::new());
		let suspected = scheduler
			.accept_dispatch_outcome(
				completion(consumer.identity, worker),
				&stages,
				&mut completed,
				&HashMap::new(),
				&HashMap::new(),
				&mut finals,
			)
			.expect("a stale outcome is ignored");
		assert!(suspected.is_empty() && completed.is_empty() && finals.is_empty());
		assert_eq!(scheduler.telemetry.stale_rejection_count, 1);
		assert_eq!(
			scheduler
				.state
				.acceptance_state(TaskKey::from_identity(consumer.identity)),
			AcceptanceState::Open
		);
		let never = TaskKey::from_identity(consumer.identity).attempt(AttemptId::new(5));
		let error = scheduler
			.accept_dispatch_outcome(
				completion(never, worker),
				&stages,
				&mut completed,
				&HashMap::new(),
				&HashMap::new(),
				&mut finals,
			)
			.expect_err("never dispatched");
		assert!(matches!(error, SchedulerError::ProtocolViolation { .. }));
		let replacement = TaskKey::from_identity(consumer.identity).attempt(AttemptId::new(1));
		scheduler
			.state
			.set_attempt_state(replacement, AttemptState::Running { worker_id: worker });
		let error = scheduler
			.accept_dispatch_outcome(
				completion(replacement, WorkerId::from_u128(3)),
				&stages,
				&mut completed,
				&HashMap::new(),
				&HashMap::new(),
				&mut finals,
			)
			.expect_err("wrong worker");
		assert!(matches!(error, SchedulerError::ProtocolViolation { .. }));
		assert!(finals.is_empty());
	}

	/// Stage C coverage: a superseded attempt's sealed manifest, failure, liveness report and task
	/// telemetry are each fenced by the disposition alone. Unit-only: in `dispatch_loop` a superseded
	/// attempt is retired before it can return.
	#[tokio::test]
	async fn stale_manifests_failures_reports_and_telemetry_change_nothing() {
		let stages = sealed_shuffle(10, 1);
		let producer = stages[0].tasks[0].spec.clone();
		let consumer = stages[1].tasks[0].spec.clone();
		let mut telemetry = TaskTelemetry::default();
		telemetry.counters.pulled_shuffle_bytes = 128;
		let superseded = |scheduler: &mut DistributedScheduler<StaticWorkerRegistry>,
		                  identity: TaskIdentity,
		                  worker: u128| {
			scheduler.state.spawn_attempt(identity);
			scheduler.state.set_attempt_state(
				identity,
				AttemptState::Running {
					worker_id: WorkerId::from_u128(worker),
				},
			);
			scheduler
				.state
				.supersede_attempt(identity)
				.expect("superseded");
		};
		let completion =
			|spec: &TaskSpec, worker: u128, outcome: DispatchOutcome| TaskAttemptCompletion {
				key: TaskKey::from_identity(spec.identity),
				identity: spec.identity,
				worker_id: WorkerId::from_u128(worker),
				reservation: WorkerReservation::unreserved(WorkerId::from_u128(worker)),
				spec: spec.clone(),
				dispatch_wait_micros: 0,
				outcome,
			};

		// A superseded producer's sealed manifest, with telemetry.
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		superseded(&mut scheduler, producer.identity, 1);
		// A superseded consumer's failure and its liveness report against an accepted producer.
		let mut reporting =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		accept_directly(&mut reporting, producer.identity, 1, true);
		superseded(&mut reporting, consumer.identity, 2);
		let outcomes = [
			(
				&mut scheduler,
				completion(
					&producer,
					1,
					DispatchOutcome::CompletedWithTelemetry {
						output: TaskCompletionOutput::ShuffleProducer {
							manifest: manifest_for_spec(&producer, ExchangeId::new(7)),
						},
						batches: Vec::new(),
						telemetry: telemetry.clone(),
					},
				),
			),
			(
				&mut reporting,
				completion(
					&consumer,
					2,
					DispatchOutcome::FailedWithTelemetry {
						kind: TaskFailureKind::TaskFailed {
							reason: "late".to_string(),
							retryable: true,
						},
						telemetry: telemetry.clone(),
					},
				),
			),
		];
		for (scheduler, completion) in outcomes {
			let (mut completed, mut finals) = (BTreeSet::new(), Vec::new());
			let suspected = scheduler
				.accept_dispatch_outcome(
					completion,
					&stages,
					&mut completed,
					&HashMap::new(),
					&HashMap::new(),
					&mut finals,
				)
				.expect("a stale outcome is ignored");
			assert!(suspected.is_empty() && completed.is_empty() && finals.is_empty());
		}
		let manifests_before = reporting.accepted_manifests.clone();
		let address = address_of(producer.identity);
		let report = completion(
			&consumer,
			2,
			DispatchOutcome::Failed(TaskFailureKind::ProducerUnreachable {
				producer_worker: WorkerId::from_u128(1),
				producer_endpoint: "127.0.0.1:9101".to_string(),
				address,
				failure: DEAD_DEADLINE,
				elapsed_micros: 5_000_000,
			}),
		);
		let (mut completed, mut finals) = (BTreeSet::new(), Vec::new());
		let suspected = reporting
			.accept_dispatch_outcome(
				report,
				&stages,
				&mut completed,
				&HashMap::new(),
				&HashMap::new(),
				&mut finals,
			)
			.expect("a stale report is ignored");
		assert!(suspected.is_empty(), "a stale report raises no suspicion");

		assert!(
			scheduler.accepted_manifests.is_empty(),
			"no stale manifest is accepted"
		);
		assert_eq!(
			scheduler
				.state
				.acceptance_state(TaskKey::from_identity(producer.identity)),
			AcceptanceState::Open
		);
		assert_eq!(reporting.accepted_manifests, manifests_before);
		assert_eq!(
			reporting
				.state
				.acceptance_state(TaskKey::from_identity(consumer.identity)),
			AcceptanceState::Open
		);
		for (scheduler, stale) in [(&scheduler, 1), (&reporting, 2)] {
			assert!(
				scheduler.telemetry.task_telemetry.is_empty(),
				"no stale telemetry is recorded"
			);
			assert_eq!(scheduler.telemetry.retry_count, 0);
			assert_eq!(scheduler.telemetry.stale_rejection_count, stale);
			assert_eq!(
				event_names(scheduler),
				vec!["stale_outcome"; stale as usize]
			);
		}
	}

	#[tokio::test]
	async fn the_replacement_limit_and_the_exclusion_limit_end_in_typed_errors() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(5)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			dead_dispatch: (1..=4).map(WorkerId::from_u128).collect(),
			..Default::default()
		};
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("limit");
		assert!(
			matches!(error, SchedulerError::ReplacementLimit { .. }),
			"{error:?}"
		);

		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			dead_dispatch: (1..=3).map(WorkerId::from_u128).collect(),
			..Default::default()
		};
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("limit");
		assert!(
			matches!(error, SchedulerError::ExclusionLimit { .. }),
			"{error:?}"
		);
	}

	#[tokio::test]
	async fn exclusions_survive_dispatch_loop_calls_and_stay_with_their_query() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			dead_dispatch: HashSet::from([WorkerId::from_u128(1)]),
			..Default::default()
		};
		scheduler
			.dispatch_loop(&stages[..1], &dispatcher)
			.await
			.expect("producer stage");
		let healthy = RecoveryDispatcher::default();
		scheduler
			.dispatch_loop(&stages, &healthy)
			.await
			.expect("consumer stage");
		assert!(
			healthy
				.seen()
				.iter()
				.all(|(worker, _)| *worker != WorkerId::from_u128(1)),
			"{:?}",
			healthy.seen()
		);
		// Another query on the same scheduler may use worker 1.
		let other = sealed_shuffle(11, 1);
		let fresh = RecoveryDispatcher::default();
		scheduler
			.dispatch_loop(&other, &fresh)
			.await
			.expect("other query");
		assert!(
			fresh
				.seen()
				.iter()
				.any(|(worker, _)| *worker == WorkerId::from_u128(1)),
			"{:?}",
			fresh.seen()
		);
		scheduler.finish_query(QueryId::from_u128(10));
		assert!(
			!scheduler
				.query_recovery
				.contains_key(&QueryId::from_u128(10))
		);
	}

	#[tokio::test]
	async fn without_the_experiment_nothing_recovers_or_excludes() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler = DistributedScheduler::new(recovery_registry(3));
		let dispatcher = RecoveryDispatcher {
			dead_dispatch: HashSet::from([WorkerId::from_u128(1)]),
			..Default::default()
		};
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("the default retry policy gives up");
		assert!(
			matches!(error, SchedulerError::TaskFailed { .. }),
			"{error:?}"
		);
		assert!(scheduler.telemetry.recovery_events.is_empty());
		assert!(scheduler.query_recovery.is_empty());
	}
	// ---- ADR 626 Stage B review fixes: closure, retirement, fenced confirmation ----

	/// Put an accepted task with its manifest (if a producer) straight into scheduler state.
	fn accept_directly(
		scheduler: &mut DistributedScheduler<StaticWorkerRegistry>,
		identity: TaskIdentity,
		worker: u128,
		producer: bool,
	) {
		let worker_id = WorkerId::from_u128(worker);
		scheduler.state.spawn_attempt(identity);
		scheduler
			.state
			.set_attempt_state(identity, AttemptState::Completed { worker_id });
		scheduler
			.state
			.accept_completed(identity, worker_id)
			.expect("accept");
		if producer {
			let key = TaskKey::from_identity(identity);
			scheduler.accepted_manifests.insert(
				key,
				PartitionManifest {
					query_id: key.query_id,
					stage_id: key.stage_id,
					task_id: key.task_id,
					attempt_id: identity.attempt_id,
					exchange_id: ExchangeId::new(7),
					producer_worker_id: worker_id,
					producer_endpoint: WorkerEndpoint::new(format!("127.0.0.1:{}", 9100 + worker)),
					partitions: Vec::new(),
					runtime_filter_fragment: None,
					backend: PartitionBackend::InMemory,
				},
			);
		}
	}

	fn address_of(identity: TaskIdentity) -> PartitionAddress {
		PartitionAddress {
			query_id: identity.query_id,
			exchange_id: ExchangeId::new(7),
			producer_stage_id: identity.stage_id,
			producer_task_id: identity.task_id,
			attempt_id: identity.attempt_id,
			partition_id: PartitionId::new(0),
		}
	}

	fn tid(stage: u32, task: u32) -> TaskIdentity {
		TaskIdentity::new(
			QueryId::from_u128(10),
			StageId::new(stage),
			TaskId::new(task),
			AttemptId::first(),
		)
	}

	#[tokio::test]
	async fn invalidation_retires_the_whole_dependency_closure_and_nothing_else() {
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let (p, i, f, u) = (tid(0, 0), tid(1, 0), tid(2, 0), tid(1, 1));
		let (g, h) = (tid(2, 1), tid(1, 2));
		accept_directly(&mut scheduler, p, 1, true); // the lost worker's producer
		accept_directly(&mut scheduler, i, 2, true); // reads P, publishes for F and G
		scheduler
			.task_dependencies
			.insert(TaskKey::from_identity(i), vec![address_of(p)]);
		accept_directly(&mut scheduler, f, 3, false); // a final task reading I (two hops)
		scheduler
			.task_dependencies
			.insert(TaskKey::from_identity(f), vec![address_of(i)]);
		accept_directly(&mut scheduler, u, 2, true); // unrelated
		for (running, input, worker) in [(g, i, 3), (h, p, 2)] {
			scheduler.state.spawn_attempt(running);
			scheduler.state.set_attempt_state(
				running,
				AttemptState::Running {
					worker_id: WorkerId::from_u128(worker),
				},
			);
			scheduler
				.running_dependencies
				.insert(running, vec![address_of(input)]);
		}
		let mut finals = vec![(
			TaskKey::from_identity(f),
			vec![RecordBatch::new_empty(Arc::new(Schema::empty()))],
		)];
		let mut completed = [p, i, f, u]
			.iter()
			.map(|t| TaskKey::from_identity(*t))
			.collect::<BTreeSet<_>>();
		let mut in_flight = HashMap::from([
			(TaskKey::from_identity(g), g),
			(TaskKey::from_identity(h), h),
		]);
		let superseded = scheduler.invalidate_query_worker(
			QueryId::from_u128(10),
			WorkerId::from_u128(1),
			&mut completed,
			&mut finals,
			&mut in_flight,
		);
		for invalidated in [p, i, f] {
			assert!(
				matches!(
					scheduler
						.state
						.acceptance_state(TaskKey::from_identity(invalidated)),
					AcceptanceState::Invalidated { .. }
				),
				"{invalidated:?}"
			);
			assert!(!completed.contains(&TaskKey::from_identity(invalidated)));
		}
		assert!(
			!scheduler
				.accepted_manifests
				.contains_key(&TaskKey::from_identity(p))
		);
		assert!(
			!scheduler
				.accepted_manifests
				.contains_key(&TaskKey::from_identity(i))
		);
		assert!(finals.is_empty(), "the final task's batches are retired");
		let order = |identity: &TaskIdentity| (identity.stage_id.get(), identity.task_id.get());
		let mut superseded = superseded;
		superseded.sort_by_key(order);
		let mut expected = vec![g, h];
		expected.sort_by_key(order);
		assert_eq!(superseded, expected);
		assert!(in_flight.is_empty());
		for running in [g, h] {
			assert_eq!(
				scheduler
					.state
					.running_attempt(TaskKey::from_identity(running)),
				None
			);
		}
		// Unrelated: still accepted, manifest kept.
		assert!(matches!(
			scheduler.state.acceptance_state(TaskKey::from_identity(u)),
			AcceptanceState::LiveAccepted { .. }
		));
		assert!(
			scheduler
				.accepted_manifests
				.contains_key(&TaskKey::from_identity(u))
		);
		assert!(completed.contains(&TaskKey::from_identity(u)));
	}

	#[tokio::test]
	async fn an_accepted_final_task_on_the_lost_worker_replays_without_duplicate_rows() {
		let stages = sealed_shuffle(10, 2);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			reporting_tasks: Some(HashSet::from([TaskId::new(1)])),
			rows: true,
			..Default::default()
		}
		.confirming([liveness()]);
		let run = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect("recovers");
		let rows = run
			.final_results
			.iter()
			.map(RecordBatch::num_rows)
			.sum::<usize>();
		assert_eq!(rows, 2, "exactly one result row per final task");
		let consumer0 = TaskKey::from_identity(stages[1].tasks[0].spec.identity);
		let seen = dispatcher.seen();
		// The case under test: final task 0 was accepted on the lost worker...
		assert!(
			seen.contains(&(
				WorkerId::from_u128(1),
				consumer0.attempt(AttemptId::first())
			)),
			"final task 0 must first run on worker 1: {seen:?}"
		);
		// ...and is replayed elsewhere, once.
		let replays = seen
			.iter()
			.filter(|(_, identity)| *identity == consumer0.attempt(AttemptId::new(1)))
			.collect::<Vec<_>>();
		assert_eq!(replays.len(), 1, "{seen:?}");
		assert_ne!(replays[0].0, WorkerId::from_u128(1));
	}

	#[tokio::test]
	async fn superseded_attempts_that_never_return_cannot_fill_a_bounded_frontier() {
		let stages = sealed_shuffle(10, 4);
		let registry = recovery_registry(3);
		let mut scheduler = DistributedScheduler::new(registry)
			.with_recovery_experiment(experiment())
			.with_max_in_flight_tasks(Some(2));
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			reporting_tasks: Some(HashSet::from([TaskId::new(0)])),
			hanging_tasks: HashSet::from([TaskId::new(1), TaskId::new(2), TaskId::new(3)]),
			..Default::default()
		}
		.confirming([liveness()]);
		// The hanging old attempts are never released; only retirement can free their slots.
		let run = tokio::time::timeout(
			std::time::Duration::from_secs(5),
			scheduler.dispatch_loop(&stages, &dispatcher),
		)
		.await
		.expect("the replacements complete without the old attempts returning")
		.expect("recovers");
		assert!(run.dispatched.len() > 5);
		let events = event_names(&scheduler);
		assert!(events.contains(&"superseded"), "{events:?}");
		for id in 1..=3 {
			assert_eq!(
				scheduler
					.registry
					.resolve(WorkerId::from_u128(id))
					.expect("worker")
					.resources
					.active_tasks,
				ActiveTaskCount::default(),
				"worker {id} still holds a reservation"
			);
		}
		for task in &stages[1].tasks {
			let key = TaskKey::from_identity(task.spec.identity);
			assert!(scheduler.state.running_attempt(key).is_none());
		}
	}

	/// A parked consumer whose report named producer attempt 0 on worker 1, while the producer is
	/// now accepted at attempt 1 on worker 2 (another path resolved it).
	fn obsolete_waiter(
		scheduler: &mut DistributedScheduler<StaticWorkerRegistry>,
		consumer: TaskIdentity,
	) {
		let producer = tid(0, 0);
		let key = TaskKey::from_identity(producer);
		accept_directly(scheduler, producer, 1, true);
		scheduler.state.invalidate_task(key).expect("invalidate");
		scheduler.state.reopen_invalidated(key).expect("reopen");
		accept_directly(scheduler, key.attempt(AttemptId::new(1)), 2, true);
		park(scheduler, consumer, key, AttemptId::first(), 1);
	}

	fn park(
		scheduler: &mut DistributedScheduler<StaticWorkerRegistry>,
		consumer: TaskIdentity,
		producer: TaskKey,
		producer_attempt: AttemptId,
		producer_worker: u128,
	) {
		scheduler.state.spawn_attempt(consumer);
		scheduler.state.set_attempt_state(
			consumer,
			AttemptState::FailedRetryable {
				kind: TaskFailureKind::Cancelled,
			},
		);
		let recovery = scheduler
			.query_recovery
			.entry(consumer.query_id)
			.or_default();
		recovery.parked.insert(TaskKey::from_identity(consumer));
		let suspicion = recovery
			.suspicions
			.entry(WorkerId::from_u128(1))
			.or_default();
		suspicion.started = true;
		suspicion.consumers.push(ParkedConsumer {
			identity: consumer,
			worker: WorkerId::from_u128(3),
			kind: TaskFailureKind::Cancelled,
			producer,
			producer_attempt,
			producer_worker: WorkerId::from_u128(producer_worker),
			producer_endpoint: format!("127.0.0.1:{}", 9100 + producer_worker),
		});
	}

	#[tokio::test]
	async fn late_refused_and_acknowledged_confirmations_with_only_obsolete_waiters_are_discarded()
	{
		for outcome in [
			ConfirmationOutcome::Refused {
				reason: "TLS alert 42".to_string(),
			},
			ConfirmationOutcome::Acknowledged {
				elapsed_micros: 900,
			},
			liveness(),
		] {
			let mut scheduler = DistributedScheduler::new(recovery_registry(3))
				.with_recovery_experiment(experiment());
			let consumer = tid(1, 0);
			obsolete_waiter(&mut scheduler, consumer);
			let (mut completed, mut finals, mut in_flight) =
				(BTreeSet::new(), Vec::new(), HashMap::new());
			scheduler
				.apply_confirmation(
					QueryId::from_u128(10),
					WorkerId::from_u128(1),
					outcome.clone(),
					&mut completed,
					&mut finals,
					&mut in_flight,
				)
				.unwrap_or_else(|error| {
					panic!("{outcome:?} with only obsolete waiters must be discarded: {error:?}")
				});
			let events = event_names(&scheduler);
			assert!(events.contains(&"confirmation_discarded"), "{events:?}");
			assert!(
				!events.contains(&"excluded") && !events.contains(&"link_retry"),
				"{events:?}"
			);
			// The consumer is not stranded: its replacement attempt is open.
			assert!(
				scheduler
					.state
					.pending_attempt(TaskKey::from_identity(consumer))
					.is_some()
			);
			assert!(!scheduler.is_parked(TaskKey::from_identity(consumer)));
		}
	}

	#[tokio::test]
	async fn a_coalesced_confirmation_acts_only_for_its_current_waiters() {
		// One obsolete waiter (its producer was replaced) and one current waiter (bound to the
		// producer still accepted on worker 1).
		let build = || {
			let mut scheduler = DistributedScheduler::new(recovery_registry(3))
				.with_recovery_experiment(experiment());
			obsolete_waiter(&mut scheduler, tid(1, 0));
			let current_producer = tid(0, 1);
			accept_directly(&mut scheduler, current_producer, 1, true);
			park(
				&mut scheduler,
				tid(1, 1),
				TaskKey::from_identity(current_producer),
				AttemptId::first(),
				1,
			);
			scheduler
		};
		let (mut completed, mut finals, mut in_flight) =
			(BTreeSet::new(), Vec::new(), HashMap::new());
		let mut refused = build();
		let error = refused
			.apply_confirmation(
				QueryId::from_u128(10),
				WorkerId::from_u128(1),
				ConfirmationOutcome::Refused {
					reason: "TLS".into(),
				},
				&mut completed,
				&mut finals,
				&mut in_flight,
			)
			.expect_err("a refusal for a current association stays terminal");
		assert!(matches!(error, SchedulerError::ConfirmationRefused { .. }));
		let mut acknowledged = build();
		acknowledged
			.apply_confirmation(
				QueryId::from_u128(10),
				WorkerId::from_u128(1),
				ConfirmationOutcome::Acknowledged { elapsed_micros: 1 },
				&mut completed,
				&mut finals,
				&mut in_flight,
			)
			.expect("applied");
		let link_retries = acknowledged
			.telemetry
			.recovery_events
			.iter()
			.filter_map(|event| match event.kind {
				RecoveryEventKind::LinkRetry { consumer, .. } => Some(consumer),
				_ => None,
			})
			.collect::<Vec<_>>();
		assert_eq!(
			link_retries,
			vec![tid(1, 1)],
			"only the current waiter is link-retried"
		);
		assert!(
			acknowledged
				.state
				.pending_attempt(TaskKey::from_identity(tid(1, 0)))
				.is_some(),
			"the obsolete one is not stranded"
		);
	}

	#[tokio::test]
	async fn a_report_with_a_refusal_cause_never_enters_liveness_recovery() {
		let stages = sealed_shuffle(10, 1);
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let dispatcher = RecoveryDispatcher {
			unreachable_producers: HashSet::from([WorkerId::from_u128(1)]),
			reported_failure: Some(crate::error::EstablishmentFailure::Tls {
				alert: 42,
				reason: "bad certificate".into(),
			}),
			..Default::default()
		};
		let error = scheduler
			.dispatch_loop(&stages, &dispatcher)
			.await
			.expect_err("violation");
		assert!(
			matches!(error, SchedulerError::ProtocolViolation { .. }),
			"{error:?}"
		);
		assert!(dispatcher.confirmed().is_empty());
	}
	#[tokio::test]
	async fn a_running_live_intermediate_carries_invalidation_to_its_accepted_reader() {
		// Accepted P on the lost worker -> RUNNING intermediate I (it already streamed live input) ->
		// ACCEPTED final F, which recorded I's attempt. The two dependency maps must be crossed.
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let (p, i, f, u) = (tid(0, 0), tid(1, 0), tid(2, 0), tid(1, 1));
		accept_directly(&mut scheduler, p, 1, true);
		scheduler.state.spawn_attempt(i);
		scheduler.state.set_attempt_state(
			i,
			AttemptState::Running {
				worker_id: WorkerId::from_u128(2),
			},
		);
		scheduler
			.running_dependencies
			.insert(i, vec![address_of(p)]);
		accept_directly(&mut scheduler, f, 3, false);
		scheduler
			.task_dependencies
			.insert(TaskKey::from_identity(f), vec![address_of(i)]);
		accept_directly(&mut scheduler, u, 2, true);
		let mut finals = vec![
			(
				TaskKey::from_identity(f),
				vec![RecordBatch::new_empty(Arc::new(Schema::empty()))],
			),
			(
				TaskKey::from_identity(u),
				vec![RecordBatch::new_empty(Arc::new(Schema::empty()))],
			),
		];
		let mut completed = [p, f, u]
			.iter()
			.map(|t| TaskKey::from_identity(*t))
			.collect::<BTreeSet<_>>();
		let mut in_flight = HashMap::from([(TaskKey::from_identity(i), i)]);
		let superseded = scheduler.invalidate_query_worker(
			QueryId::from_u128(10),
			WorkerId::from_u128(1),
			&mut completed,
			&mut finals,
			&mut in_flight,
		);
		assert_eq!(superseded, vec![i]);
		assert!(
			matches!(
				scheduler.state.acceptance_state(TaskKey::from_identity(f)),
				AcceptanceState::Invalidated { .. }
			),
			"the accepted reader of a superseded running attempt is invalidated"
		);
		assert_eq!(finals.len(), 1, "only the unrelated task's batches remain");
		assert_eq!(finals[0].0, TaskKey::from_identity(u));
		assert!(
			!completed.contains(&TaskKey::from_identity(f))
				&& completed.contains(&TaskKey::from_identity(u))
		);
		assert!(
			scheduler
				.accepted_manifests
				.contains_key(&TaskKey::from_identity(u))
		);
	}

	#[tokio::test]
	async fn the_closure_alternates_running_accepted_running() {
		// Accepted P on the lost worker -> RUNNING R -> ACCEPTED intermediate shuffle S (read R's live
		// output) -> RUNNING descendant T; unrelated V preserved.
		let mut scheduler =
			DistributedScheduler::new(recovery_registry(3)).with_recovery_experiment(experiment());
		let (p, r, s_, t, v) = (tid(0, 0), tid(1, 0), tid(2, 0), tid(3, 0), tid(1, 1));
		accept_directly(&mut scheduler, p, 1, true);
		scheduler.state.spawn_attempt(r);
		scheduler.state.set_attempt_state(
			r,
			AttemptState::Running {
				worker_id: WorkerId::from_u128(2),
			},
		);
		scheduler
			.running_dependencies
			.insert(r, vec![address_of(p)]);
		accept_directly(&mut scheduler, s_, 3, true);
		scheduler
			.task_dependencies
			.insert(TaskKey::from_identity(s_), vec![address_of(r)]);
		scheduler.state.spawn_attempt(t);
		scheduler.state.set_attempt_state(
			t,
			AttemptState::Running {
				worker_id: WorkerId::from_u128(2),
			},
		);
		scheduler
			.running_dependencies
			.insert(t, vec![address_of(s_)]);
		accept_directly(&mut scheduler, v, 3, true);
		let (mut completed, mut finals) = (
			[p, s_, v]
				.iter()
				.map(|x| TaskKey::from_identity(*x))
				.collect::<BTreeSet<_>>(),
			Vec::new(),
		);
		let mut in_flight = HashMap::from([
			(TaskKey::from_identity(r), r),
			(TaskKey::from_identity(t), t),
		]);
		let superseded = scheduler.invalidate_query_worker(
			QueryId::from_u128(10),
			WorkerId::from_u128(1),
			&mut completed,
			&mut finals,
			&mut in_flight,
		);
		let order = |identity: &TaskIdentity| (identity.stage_id.get(), identity.task_id.get());
		let mut superseded = superseded;
		superseded.sort_by_key(order);
		assert_eq!(superseded, vec![r, t]);
		assert!(matches!(
			scheduler.state.acceptance_state(TaskKey::from_identity(s_)),
			AcceptanceState::Invalidated { .. }
		));
		assert!(
			!scheduler
				.accepted_manifests
				.contains_key(&TaskKey::from_identity(s_))
		);
		assert!(in_flight.is_empty());
		assert!(matches!(
			scheduler.state.acceptance_state(TaskKey::from_identity(v)),
			AcceptanceState::LiveAccepted { .. }
		));
		assert!(
			scheduler
				.accepted_manifests
				.contains_key(&TaskKey::from_identity(v))
				&& completed.contains(&TaskKey::from_identity(v))
		);
	}
}

/// Pins `failure_retryable` for every `TaskFailureKind` (dispatch passes a reported kind
/// through, so it can produce each) and for `BudgetExhausted` in every `BudgetDimension`,
/// in `behaviour/task_failure_retryable.txt`.
#[cfg(test)]
mod failure_retryable_tests {
	use crate::distributed::budget::{BudgetDimension, ByteCount};
	use crate::distributed::identity::{
		AttemptId, ExchangeId, PartitionId, QueryId, StageId, TaskId, WorkerId,
	};
	use crate::distributed::task::PartitionAddress;
	use crate::error::{EstablishmentFailure, TaskFailureKind};
	use crate::fixture_file::{FixtureFile, Outcome};
	use crate::ir::TableId;

	const BUDGET_DIMENSIONS: [BudgetDimension; 7] = [
		BudgetDimension::Memory,
		BudgetDimension::ShuffleBytes,
		BudgetDimension::SpillBytes,
		BudgetDimension::BroadcastReplication,
		BudgetDimension::BytesInFlightPerQuery,
		BudgetDimension::BytesInFlightPerWorkerStream,
		BudgetDimension::FrameSize,
	];

	fn task_failure_kinds() -> Vec<(String, TaskFailureKind)> {
		let worker = WorkerId::from_u128(1);
		let failure = EstablishmentFailure::DeadlineExpired {
			deadline_millis: 250,
		};
		let mut kinds = vec![
			(
				"kind.ProtocolMismatch".to_string(),
				TaskFailureKind::ProtocolMismatch,
			),
			(
				"kind.DescriptorEvolved".to_string(),
				TaskFailureKind::DescriptorEvolved {
					table_id: TableId(1),
					expected: None,
					current: None,
				},
			),
			(
				"kind.WorkerLost".to_string(),
				TaskFailureKind::WorkerLost { worker_id: worker },
			),
			(
				"kind.TaskFailed.retryable".to_string(),
				TaskFailureKind::TaskFailed {
					reason: "fixed task failure".to_string(),
					retryable: true,
				},
			),
			(
				"kind.TaskFailed.terminal".to_string(),
				TaskFailureKind::TaskFailed {
					reason: "fixed task failure".to_string(),
					retryable: false,
				},
			),
			("kind.Cancelled".to_string(), TaskFailureKind::Cancelled),
			(
				"kind.QueryLeaseMissing".to_string(),
				TaskFailureKind::QueryLeaseMissing,
			),
			(
				"kind.QueryLeaseExpired".to_string(),
				TaskFailureKind::QueryLeaseExpired,
			),
			(
				"kind.Internal".to_string(),
				TaskFailureKind::Internal {
					reason: "fixed internal failure".to_string(),
				},
			),
			(
				"kind.ProducerUnreachable".to_string(),
				TaskFailureKind::ProducerUnreachable {
					producer_worker: worker,
					producer_endpoint: "127.0.0.1:7000".to_string(),
					address: PartitionAddress {
						query_id: QueryId::from_u128(10),
						exchange_id: ExchangeId::new(7),
						producer_stage_id: StageId::new(1),
						producer_task_id: TaskId::new(0),
						attempt_id: AttemptId::first(),
						partition_id: PartitionId::new(0),
					},
					failure: failure.clone(),
					elapsed_micros: 5_000,
				},
			),
			(
				"kind.PeerRefused".to_string(),
				TaskFailureKind::PeerRefused {
					peer_worker: worker,
					peer_endpoint: "127.0.0.1:7001".to_string(),
					failure,
				},
			),
		];
		for dimension in BUDGET_DIMENSIONS {
			kinds.push((
				format!("budget.{dimension:?}"),
				TaskFailureKind::BudgetExhausted {
					dimension,
					requested: ByteCount::new(2_048),
					available: ByteCount::new(1_024),
				},
			));
		}
		kinds
	}

	#[test]
	fn failure_retryable_is_pinned_for_every_kind() {
		let kinds = task_failure_kinds();
		let mut fixture = {
			let declared = kinds
				.iter()
				.map(|(case, _)| (case.as_str(), Outcome::Ok))
				.collect::<Vec<_>>();
			FixtureFile::new(
				env!("CARGO_MANIFEST_DIR"),
				env!("CARGO_PKG_NAME"),
				"behaviour/task_failure_retryable.txt",
				&declared,
			)
		};
		for (case, kind) in &kinds {
			fixture.ok(case, super::failure_retryable(kind).to_string());
		}
		fixture.finish();
	}
}
