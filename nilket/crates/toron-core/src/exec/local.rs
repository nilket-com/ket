//! Single-use execution of a bound plan on the caller's runtime.
pub(super) mod memory;
use super::*;
use crate::error::StorageError;
use futures::FutureExt;
use std::sync::atomic::AtomicBool;
use tokio::sync::Notify;

impl fmt::Debug for ExecutionContext {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("ExecutionContext")
			.field("session_id", &self.session_id)
			.field("query_id", &self.query_id)
			.field("tenant_id", &self.tenant_id)
			.field("read_bound", &self.read_bound)
			.field("statement_timestamp_nanos", &self.statement_timestamp_nanos)
			.field("profile_hint", &self.profile_hint)
			.field("trace_context", &self.trace_context)
			.field("legacy_table_pins", &self.legacy_table_pins)
			.field("task_budget", &self.task_budget)
			.field("quantile_state_allowance", &self.quantile_state_allowance)
			.field(
				"join_runtime_observation_mode",
				&self.join_runtime_observation_mode,
			)
			.field("runtime_filter", &self.runtime_filter)
			.field(
				"downstream_cancellation",
				&self.downstream_cancellation.is_some(),
			)
			.field("partition_parallelism", &self.partition_parallelism)
			.field("join_spill_dir", &self.join_spill_dir)
			.finish_non_exhaustive()
	}
}

impl ExecutionContext {
	#[allow(clippy::too_many_arguments)]
	pub(super) fn configured(
		session_id: SessionId,
		query_id: QueryId,
		tenant_id: TenantId,
		read_bound: HlcBound,
		statement_timestamp_nanos: i64,
		task_budget: TaskBudget,
		partition_parallelism: usize,
		join_spill_dir: PathBuf,
		join_runtime_observation_mode: JoinRuntimeObservationMode,
	) -> Self {
		let mut quantile_execution_seed = [0_u8; 32];
		aws_lc_rs::rand::fill(&mut quantile_execution_seed)
			.expect("system CSPRNG must be available for query execution");
		Self {
			local: None,
			session_id,
			query_id,
			tenant_id,
			read_bound,
			update_fence: None,
			statement_timestamp_nanos,
			profile_hint: None,
			trace_context: None,
			legacy_table_pins: HashMap::new(),
			task_budget,
			task_telemetry: None,
			scan_meter: crate::scan_metering::ScanMeter::disabled(),
			quantile_execution_seed,
			quantile_state_allowance: aggregate::MAX_QUANTILE_STATES_PER_EXECUTION,
			quantile_states_admitted: Arc::new(AtomicUsize::new(0)),
			join_runtime_observation_mode,
			runtime_filter: None,
			downstream_cancellation: None,
			deadline: None,
			partition_parallelism,
			join_spill_file_ops: Arc::new(StdSpillFileOps),
			join_spill_dir,
		}
	}
}

/// Explicit limits for one execution. A zero spill allowance forbids spill.
#[derive(Clone, Debug)]
pub struct LocalLimits {
	pub memory: ByteCount,
	pub spill_bytes: ByteCount,
	pub spill_root: PathBuf,
	pub partition_parallelism: usize,
}

#[derive(Default, Debug)]
struct Stop {
	flag: AtomicBool,
	wake: Notify,
}

/// Clones share a sticky stop signal. Use a fresh handle for each collect.
///
/// A failing worker also cancels the caller's handle to stop the other workers.
/// After an error, a `true` result from [`Self::is_cancelled`] does not tell
/// you whether the user stopped the query.
#[derive(Clone, Default, Debug)]
// Only the execution-local clone carries this non-owning link. The caller's
// stop signal can be shared by independent collects without sharing a budget.
pub struct LocalCancel(Arc<Stop>, std::sync::Weak<memory::QueryMemory>);

pub(in crate::exec) fn ledger(cancel: Option<&LocalCancel>) -> Option<Arc<memory::QueryMemory>> {
	cancel.and_then(|token| token.1.upgrade())
}

impl LocalCancel {
	#[cfg(test)]
	pub(in crate::exec) fn with_memory(owner: &Arc<memory::QueryMemory>) -> Self {
		Self(Arc::default(), Arc::downgrade(owner))
	}
	pub fn new() -> Self {
		Self::default()
	}

	pub fn cancel(&self) {
		if !self.0.flag.swap(true, Ordering::AcqRel) {
			self.0.wake.notify_waiters();
		}
	}

	pub fn is_cancelled(&self) -> bool {
		self.0.flag.load(Ordering::Acquire)
	}

	pub async fn cancelled(&self) {
		// notify_waiters reaches Notified futures created before the flag check,
		// including a future which has not yet been polled.
		let wake = self.0.wake.notified();
		if !self.is_cancelled() {
			wake.await;
		}
	}
}

#[inline]
pub(super) fn check(cancel: Option<&LocalCancel>) -> Result<(), StorageError> {
	if cancel.is_some_and(LocalCancel::is_cancelled) {
		Err(StorageError::Cancelled)
	} else {
		Ok(())
	}
}

pub(super) const CHECK_INTERVAL: usize = 1024;

#[inline]
pub(super) fn check_row(cancel: Option<&LocalCancel>, row: usize) -> Result<(), StorageError> {
	if row.is_multiple_of(CHECK_INTERVAL) {
		check(cancel)?;
	}
	Ok(())
}

impl ExecutionContext {
	#[inline]
	pub(super) fn cancel(&self) -> Option<&LocalCancel> {
		self.local.as_ref().map(|state| &state.cancel)
	}

	#[inline]
	pub(super) fn check(&self) -> Result<(), ExecutionError> {
		Ok(check(self.cancel())?)
	}
}

pub(super) struct LocalState {
	memory: Arc<memory::QueryMemory>,
	pub(super) cancel: LocalCancel,
	#[cfg(test)]
	pub(super) test_host: Option<usize>,
	#[cfg(test)]
	pub(super) io_hook: Option<Arc<dyn Fn() + Send + Sync>>,
	#[cfg(test)]
	pub(super) worker_hook: Option<Arc<dyn Fn() -> Result<(), ExecutionError> + Send + Sync>>,
	pub(super) directory: Mutex<Option<PathBuf>>,
	pub(super) unlink_error: Mutex<Option<String>>,
	jobs: AtomicUsize,
	drained: Notify,
}

pub(super) struct Registration(Arc<LocalState>);
impl Drop for Registration {
	fn drop(&mut self) {
		if std::thread::panicking() {
			self.0.cancel.cancel();
		}
		if self.0.jobs.fetch_sub(1, Ordering::AcqRel) == 1 {
			self.0.drained.notify_waiters();
		}
	}
}

impl LocalState {
	#[cfg(test)]
	pub(super) fn outstanding(&self) -> usize {
		self.jobs.load(Ordering::Acquire)
	}

	pub(super) fn register(self: &Arc<Self>) -> Registration {
		self.jobs.fetch_add(1, Ordering::AcqRel);
		Registration(self.clone())
	}

	pub(super) async fn drain(&self) {
		loop {
			let wake = self.drained.notified();
			if self.jobs.load(Ordering::Acquire) == 0 {
				return;
			}
			wake.await;
		}
	}
}

/// The binding clock and execution context belong to the same collect.
pub struct LocalExecution {
	context: ExecutionContext,
}

impl LocalExecution {
	pub fn new(
		session_id: SessionId,
		query_id: QueryId,
		tenant_id: TenantId,
		read_bound: HlcBound,
		limits: LocalLimits,
		cancel: LocalCancel,
	) -> Result<Self, ExecutionError> {
		let LocalLimits {
			memory,
			spill_bytes,
			spill_root,
			partition_parallelism,
		} = limits;
		if memory.get() == 0
			|| partition_parallelism == 0
			|| partition_parallelism > tokio::sync::Semaphore::MAX_PERMITS
			|| !spill_root.is_absolute()
			|| isize::try_from(memory.get()).is_err()
			|| i64::try_from(spill_bytes.get()).is_err()
		{
			return Err(ExecutionError::InvalidExpression {
				message: "local execution needs positive addressable memory and parallelism, \
				          representable spill offsets and an absolute spill root"
					.into(),
			});
		}
		check(Some(&cancel))?;
		let budget = TaskBudget {
			memory,
			spill_bytes,
			shuffle_bytes: ByteCount(0),
			broadcast_build_bytes: ByteCount(0),
			broadcast_replicated_bytes: ByteCount(0),
			max_arrow_ipc_frame: crate::distributed::identity::FrameByteLen::from_u32(0),
		};
		let mut context = ExecutionContext::configured(
			session_id,
			query_id,
			tenant_id,
			read_bound,
			StatementContext::capture_system().timestamp_nanos,
			budget,
			partition_parallelism,
			spill_root,
			JoinRuntimeObservationMode::Disabled,
		);
		let memory = memory::QueryMemory::new(memory.get());
		context.local = Some(Arc::new(LocalState {
			cancel: LocalCancel(cancel.0, Arc::downgrade(&memory)),
			memory,
			#[cfg(test)]
			test_host: None,
			#[cfg(test)]
			io_hook: None,
			#[cfg(test)]
			worker_hook: None,
			directory: Mutex::new(None),
			unlink_error: Mutex::new(None),
			jobs: AtomicUsize::new(0),
			drained: Notify::new(),
		}));
		Ok(Self { context })
	}

	/// Exempt the backing buffers of the scanned subset of the session snapshot.
	/// The declaration is optional and may be supplied only once.
	pub fn with_registered_batches<'a>(
		self,
		batches: impl IntoIterator<Item = &'a RecordBatch>,
	) -> Result<Self, ExecutionError> {
		let state = self.context.local.as_ref().expect("local owner");
		state.memory.register(batches, &state.cancel)?;
		Ok(self)
	}

	/// Pass this instant to the binder for the whole statement.
	pub fn statement_timestamp_nanos(&self) -> i64 {
		self.context.statement_timestamp_nanos
	}

	/// Override the random execution seed for reproducible parity tests.
	pub fn with_quantile_seed(mut self, seed: [u8; 32]) -> Self {
		self.context.quantile_execution_seed = seed;
		self
	}

	/// Signal cancellation and continue awaiting this future to guarantee cleanup.
	pub async fn execute_bound(
		self,
		storage: Arc<dyn StorageScan>,
		plan: &ExecutionPlan,
	) -> Result<Vec<RecordBatch>, ExecutionError> {
		let state = self.context.local.clone().expect("local owner");
		self.context.check()?;
		let run = async move {
			let mut context = self.context;
			spill_io::prepare(&mut context).await?;
			Executor::with_context(storage, context)
				.execute_bound_retained(plan, None)
				.await
		};
		let outcome = std::panic::AssertUnwindSafe(run).catch_unwind().await;
		if outcome.is_err() {
			state.cancel.cancel();
			tracing::error!(
				outstanding_jobs = state.jobs.load(Ordering::Acquire),
				"local execution panicked, draining blocking work before cleanup"
			);
		}
		state.drain().await;
		let cleanup = spill_io::finish(&state).await;
		let result = match outcome {
			Ok(result) => result,
			Err(panic) => {
				if let Err(error) = cleanup {
					tracing::error!(%error, "local cleanup failed during unwind");
				}
				std::panic::resume_unwind(panic)
			}
		};
		if let Err(cleanup) = cleanup {
			if let Err(original) = &result {
				tracing::error!(%original, %cleanup, "local execution and cleanup failed");
			} else {
				return Err(cleanup);
			}
		}
		let batches = result?;
		check(Some(&state.cancel))?;
		Ok(batches.handoff())
	}
}

impl ExecutionContext {
	pub fn with_statement_timestamp_nanos(mut self, timestamp_nanos: i64) -> Self {
		self.statement_timestamp_nanos = timestamp_nanos;
		self
	}

	pub fn with_quantile_execution(mut self, seed: [u8; 32], state_allowance: usize) -> Self {
		self.quantile_execution_seed = seed;
		self.quantile_state_allowance =
			state_allowance.min(self::aggregate::MAX_QUANTILE_STATES_PER_EXECUTION);
		self.quantile_states_admitted = Arc::new(AtomicUsize::new(0));
		self
	}

	pub fn with_task_budget(mut self, task_budget: TaskBudget) -> Self {
		self.task_budget = task_budget;
		self
	}

	/// Override the scan meter, so a control can inject a clock schedule.
	pub fn with_scan_meter(mut self, meter: crate::scan_metering::ScanMeter) -> Self {
		self.scan_meter = meter;
		self
	}

	/// Collect a task receipt — and, with it, meter scan acquisition. ADR 551 ties
	/// the two together here so there is no way to collect a receipt whose scan
	/// attribution was never measured.
	pub fn with_task_telemetry(mut self, telemetry: Arc<Mutex<TaskTelemetry>>) -> Self {
		self.task_telemetry = Some(telemetry);
		self.scan_meter = crate::scan_metering::ScanMeter::system();
		self
	}

	pub fn with_join_runtime_observation_mode(mut self, mode: JoinRuntimeObservationMode) -> Self {
		self.join_runtime_observation_mode = mode;
		self
	}

	pub fn with_downstream_cancellation(
		mut self,
		downstream_cancellation: Option<DownstreamCancellationContext>,
	) -> Self {
		self.downstream_cancellation = downstream_cancellation;
		self
	}

	pub fn with_partition_parallelism(mut self, partition_parallelism: usize) -> Self {
		self.partition_parallelism = partition_parallelism.max(1);
		self
	}

	pub fn with_join_spill_store(
		mut self,
		file_ops: Arc<dyn SpillFileOps>,
		spill_dir: PathBuf,
	) -> Self {
		self.join_spill_file_ops = file_ops;
		self.join_spill_dir = spill_dir;
		self
	}
}

#[cfg(test)]
impl Registration {
	pub(super) fn worker_started(&self) -> Result<(), ExecutionError> {
		if let Some(hook) = &self.0.worker_hook {
			hook()?;
		}
		Ok(())
	}
}

pub(super) async fn partition_permit(
	semaphore: Arc<tokio::sync::Semaphore>,
	cancel: Option<&LocalCancel>,
) -> Result<tokio::sync::OwnedSemaphorePermit, ExecutionError> {
	let acquire = semaphore.acquire_owned();
	let permit = match cancel {
		Some(token) => tokio::select! {
			_ = token.cancelled() => return Err(StorageError::Cancelled.into()),
			result = acquire => result,
		},
		None => acquire.await,
	}
	.map_err(|err| ExecutionError::Kernel {
		message: format!("parallel streamed inner join semaphore closed: {err}"),
	})?;
	check(cancel)?;
	Ok(permit)
}

#[cfg(test)]
impl LocalExecution {
	pub(in crate::exec) fn test_limit(limit: u64) -> Self {
		Self::new(
			SessionId(1),
			QueryId::from_u128(1),
			TenantId(1),
			HlcBound(1),
			LocalLimits {
				memory: ByteCount(limit),
				spill_bytes: ByteCount(0),
				spill_root: std::env::temp_dir(),
				partition_parallelism: 2,
			},
			LocalCancel::new(),
		)
		.unwrap()
	}
	pub(super) fn fixture(root: PathBuf, spill: u64, cancel: LocalCancel) -> Self {
		Self::fixture_limits(root, 128 << 20, spill, cancel)
	}
	pub(super) fn fixture_limits(
		root: PathBuf,
		memory: u64,
		spill: u64,
		cancel: LocalCancel,
	) -> Self {
		Self::new(
			SessionId(1),
			QueryId::from_u128(1),
			TenantId(1),
			HlcBound(1),
			LocalLimits {
				memory: ByteCount(memory),
				spill_bytes: ByteCount(spill),
				spill_root: root,
				partition_parallelism: 2,
			},
			cancel,
		)
		.unwrap()
	}

	pub(super) fn test_context(&mut self) -> &mut ExecutionContext {
		&mut self.context
	}
}

#[cfg(test)]
mod adr0773 {
	use super::*;
	#[test]
	fn invalid_limits_and_an_already_stopped_collect() {
		let good = LocalLimits {
			memory: ByteCount(1),
			spill_bytes: ByteCount(0),
			spill_root: std::env::temp_dir(),
			partition_parallelism: 1,
		};
		let make = |limits, cancel| {
			LocalExecution::new(
				SessionId(1),
				QueryId::from_u128(1),
				TenantId(1),
				HlcBound(1),
				limits,
				cancel,
			)
		};
		for limits in [
			LocalLimits {
				memory: ByteCount(0),
				..good.clone()
			},
			LocalLimits {
				partition_parallelism: 0,
				..good.clone()
			},
			LocalLimits {
				spill_root: PathBuf::new(),
				..good.clone()
			},
			LocalLimits {
				spill_root: "relative".into(),
				..good.clone()
			},
			LocalLimits {
				memory: ByteCount(u64::MAX),
				..good.clone()
			},
			LocalLimits {
				spill_bytes: ByteCount(u64::MAX),
				..good.clone()
			},
		] {
			assert!(matches!(
				make(limits, LocalCancel::new()),
				Err(ExecutionError::InvalidExpression { .. })
			));
		}
		let token = LocalCancel::new();
		token.cancel();
		assert!(matches!(
			make(good, token),
			Err(ExecutionError::Storage(StorageError::Cancelled))
		));
	}

	#[tokio::test]
	async fn parked_permit_wakes_and_a_ready_permit_is_released() {
		let stop = LocalCancel::new();
		let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
		let held = semaphore.clone().acquire_owned().await.unwrap();
		let mut waiting = Box::pin(partition_permit(semaphore.clone(), Some(&stop)));
		assert!(futures::poll!(&mut waiting).is_pending());
		stop.clone().cancel();
		stop.cancel();
		assert!(matches!(
			waiting.await,
			Err(ExecutionError::Storage(StorageError::Cancelled))
		));
		drop(held);
		assert!(
			partition_permit(semaphore.clone(), Some(&stop))
				.await
				.is_err()
		);
		assert_eq!(semaphore.available_permits(), 1);
		stop.cancelled().await;
	}
}
