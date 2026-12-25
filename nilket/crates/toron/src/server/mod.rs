pub mod memory;
pub mod spill;
pub mod transport;

use self::memory::MemoryManager;
use self::transport::{ToronStream, ToronTransport};
use crate::adapter_access;
use crate::audit::{
	ToronAuditEmitter, ToronAuditEvent, WorkerTaskAuditFields, worker_task_error_class,
};
use crate::binder::PlannerConfig;
use crate::catalog::Catalog;
use crate::distributed::arrow_ipc::{decode_record_batches, encode_record_batch};
use crate::distributed::budget::{BudgetDimension, ByteCount};
use crate::distributed::cancellation::{
	ActiveQueryHandle, ActiveTaskRegistry, DownstreamCancellationContext,
	DownstreamCancellationMetrics, TaskCancellationSignal,
};
use crate::distributed::identity::{FrameByteLen, PartitionId, StreamSeq, TaskIdentity, WorkerId};
use crate::distributed::namespace_lifecycle::{LeaseIgnored, LeaseRenewal};
use crate::distributed::partition_store::{
	DEFAULT_WORKER_LOST_AFTER, InMemoryPartitionStore, PartitionPayload, PartitionStore,
	PartitionStoreError,
};
use crate::distributed::scheduler::{ConfirmationOutcome, DispatchOutcome, TaskDispatcher};
use crate::distributed::task::{
	ArrowIpcDigest, LiveProducerPartitionRef, PartitionAddress, PartitionBackend, PartitionCount,
	PartitionEntry, PartitionManifest, RowCount, ShufflePartitionRef, ShuffleRoutingObservation,
	ShuffleRoutingRole, TaskCompletionOutput, TaskInputBinding, TaskOutputBinding, TaskSpec,
	TaskTelemetry, TaskTelemetryLabels, is_streamable_exchange_producer,
	is_streamable_final_result, is_streamable_shuffle_consumer, record_bounded_route,
	shuffle_input_table_id,
};
use crate::distributed::worker_registry::WorkerEndpoint;
use crate::error::distributed::RowsPassedOn;
use crate::error::{
	ExecutionError, PartitionMissingReason, QueryError, RuntimeError, StorageError,
	TaskFailureKind, WireError,
};
use crate::exec::{ExecutionContext, Executor};
use crate::ir::{
	BoundExprProgram, ExecutionPlan, FilterDisposition, JoinStrategy, MorselId, TableId,
};
use crate::storage::{ScanRequest, ScanStream, StorageScan};
use crate::wire::{
	ArrowIpcBytes, CancelTaskPayload, EnvelopeIdentity, MessageKind, PartitionDataPayload,
	PartitionMissingPayload, ProtocolVersion, PullPartitionPayload, QueryLeaseAcceptedPayload,
	QueryLeaseOutcome, QueryLeasePayload, QueryRetiredPayload, RetireQueryPayload,
	StartTaskPayload, TaskBatchPayload, TaskCancelledPayload, TaskCompletePayload,
	TaskFailedPayload, TaskStartedPayload, WireEnvelope, decode_payload, encode_payload,
};
use arrow::array::ArrayRef;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use futures::StreamExt;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use toron_core::exec::runtime_filter::RuntimeFilterFragmentBuilder;
use tracing::Instrument;
use wendelon::schema::RuntimeFilterDescriptor;

#[cfg(test)]
use crate::distributed::task::JoinRuntimeObservationMode;

pub struct ToronWorker {
	storage: Arc<dyn StorageScan>,
	memory: Arc<MemoryManager>,
	partition_store: Arc<dyn PartitionStore>,
	active_tasks: ActiveTaskRegistry,
	worker_id: WorkerId,
	endpoint: WorkerEndpoint,
	audit: ToronAuditEmitter,
	/// Observe-only shuffle routing receipts. Off by default: the receipts hash every
	/// key value that crosses a shuffle edge, which a production query must not pay for.
	shuffle_routing_observations: bool,
	shuffle_routing_log: Arc<std::sync::Mutex<Vec<ShuffleRoutingObservation>>>,
	/// Dials producer workers for sealed shuffle pulls, by the producer's identity and endpoint.
	/// TCP unless the owner injects its own transport (a daemon shares its QUIC transport).
	peer_transport: Arc<dyn ToronTransport>,
	/// ADR 626: the recovery experiment's establishment deadline for sealed pulls. `None` (the
	/// default) leaves the pull path exactly as before.
	recovery: Option<crate::distributed::recovery::RecoveryExperiment>,
}

/// Order-independent digest of the evaluated join-key values in a batch, defined only for
/// key programs that are plain column references — the shape a shuffle partition key takes.
/// `None` means the key was computed rather than referenced, and the endpoint records no
/// key identity rather than a misleading one.
fn shuffle_key_fingerprint(batch: &RecordBatch, key: &crate::ir::BoundExprProgram) -> Option<u64> {
	if key.roots.is_empty() {
		return None;
	}
	let mut ordinals = Vec::with_capacity(key.roots.len());
	for root in &key.roots {
		match key.nodes.get(root.0 as usize)? {
			crate::ir::BoundExprNode::Column(column) => ordinals.push(column.ordinal.0 as usize),
			_ => return None,
		}
	}
	let mut accumulated: u64 = 0;
	for row in 0..batch.num_rows() {
		let mut row_hash: u64 = 0xcbf2_9ce4_8422_2325;
		for ordinal in &ordinals {
			let array = batch.columns().get(*ordinal)?;
			let rendered = arrow::util::display::array_value_to_string(array.as_ref(), row).ok()?;
			for byte in rendered.as_bytes() {
				row_hash ^= u64::from(*byte);
				row_hash = row_hash.wrapping_mul(0x0000_0100_0000_01b3);
			}
		}
		// Sum, so the digest does not depend on row order or batching.
		accumulated = accumulated.wrapping_add(row_hash);
	}
	Some(accumulated)
}

fn shuffle_schema_fingerprint(batch: &RecordBatch) -> u64 {
	let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
	for field in batch.schema().fields() {
		for byte in field.name().as_bytes() {
			hash ^= u64::from(*byte);
			hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
		}
		for byte in format!("{:?}", field.data_type()).as_bytes() {
			hash ^= u64::from(*byte);
			hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
		}
	}
	hash
}

struct TaskExecutionReport {
	results: Vec<RecordBatch>,
	output: Option<TaskCompletionOutput>,
	telemetry: TaskTelemetry,
}

struct WorkerTaskAuditRecorder<'a> {
	audit: &'a ToronAuditEmitter,
	fields: WorkerTaskAuditFields,
	task_started: Instant,
	terminal_recorded: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkerConnectionPhase {
	AwaitingFirstEnvelope,
	ActiveExchange,
	BetweenCompletedExchanges,
}

#[derive(Default)]
struct ShuffleInputTelemetry {
	pulled_shuffle_bytes: u64,
	left_shuffle_bytes: u64,
	right_shuffle_bytes: u64,
	/// Worker-side decode of pulled shuffle payloads, timed apart from the pull so
	/// `transport` receives a genuine wall slice rather than a share of `shuffle`'s.
	decode_micros: u64,
}

impl ToronWorker {
	pub fn new(
		storage: Arc<dyn StorageScan>,
		memory: Arc<MemoryManager>,
		catalog: Arc<dyn Catalog>,
	) -> Self {
		Self::with_planner_config(storage, memory, catalog, PlannerConfig::default())
	}

	pub fn with_planner_config(
		storage: Arc<dyn StorageScan>,
		memory: Arc<MemoryManager>,
		_catalog: Arc<dyn Catalog>,
		_planner_config: PlannerConfig,
	) -> Self {
		Self::with_partition_store(
			storage,
			memory,
			Arc::new(
				InMemoryPartitionStore::managed(
					crate::distributed::budget::QueryBudget::test_default(),
					DEFAULT_WORKER_LOST_AFTER,
				)
				.expect("default managed shuffle store"),
			),
		)
	}

	pub fn with_partition_store(
		storage: Arc<dyn StorageScan>,
		memory: Arc<MemoryManager>,
		partition_store: Arc<dyn PartitionStore>,
	) -> Self {
		Self::with_partition_store_and_endpoint(
			storage,
			memory,
			partition_store,
			WorkerId::new(),
			WorkerEndpoint::new("local"),
		)
	}

	pub fn with_partition_store_and_endpoint(
		storage: Arc<dyn StorageScan>,
		memory: Arc<MemoryManager>,
		partition_store: Arc<dyn PartitionStore>,
		worker_id: WorkerId,
		endpoint: WorkerEndpoint,
	) -> Self {
		Self {
			storage,
			memory,
			partition_store,
			active_tasks: ActiveTaskRegistry::new(),
			worker_id,
			endpoint,
			audit: ToronAuditEmitter::disabled(),
			shuffle_routing_observations: false,
			shuffle_routing_log: Arc::new(std::sync::Mutex::new(Vec::new())),
			peer_transport: Arc::new(self::transport::TcpTransport::new()),
			recovery: None,
		}
	}

	/// Pull sealed shuffle partitions through `transport` instead of plain TCP.
	pub fn with_peer_transport(mut self, transport: Arc<dyn ToronTransport>) -> Self {
		self.peer_transport = transport;
		self
	}

	/// ADR 626: enable the unannounced-loss recovery experiment. A sealed pull's establishment is
	/// then bounded by `H`; a liveness failure is reported as `ProducerUnreachable` for the
	/// scheduler to bind and confirm, and a refusal as `PeerRefused`.
	pub fn with_recovery_experiment(
		mut self,
		experiment: crate::distributed::recovery::RecoveryExperiment,
	) -> Self {
		self.recovery = Some(experiment);
		self
	}

	/// Dials a sealed partition's producer. With the recovery experiment, establishment is bounded
	/// by `H` and its failure is typed; without it, the dial is exactly as before.
	async fn dial_sealed_producer(
		&self,
		partition: &crate::distributed::task::ProducerPartitionRef,
	) -> Result<Box<dyn ToronStream>, QueryError> {
		let Some(experiment) = self.recovery else {
			return self
				.peer_transport
				.connect_peer(&partition.worker_id, &partition.endpoint)
				.await;
		};
		let started = Instant::now();
		let failure = match tokio::time::timeout(
			experiment.establishment_deadline(),
			self.peer_transport
				.connect_peer(&partition.worker_id, &partition.endpoint),
		)
		.await
		{
			Ok(Ok(stream)) => return Ok(stream),
			Ok(Err(error)) => match crate::quic::establishment_failure(&error) {
				Some(failure) => failure.clone(),
				// Not an establishment failure (for example a TCP or loopback error): unchanged.
				None => return Err(error),
			},
			Err(_) => crate::error::EstablishmentFailure::DeadlineExpired {
				deadline_millis: experiment.establishment_deadline_millis(),
			},
		};
		let kind = if failure.is_liveness() {
			TaskFailureKind::ProducerUnreachable {
				producer_worker: partition.worker_id,
				producer_endpoint: partition.endpoint.as_str().to_string(),
				address: partition.address,
				failure,
				elapsed_micros: duration_micros(started),
			}
		} else {
			TaskFailureKind::PeerRefused {
				peer_worker: partition.worker_id,
				peer_endpoint: partition.endpoint.as_str().to_string(),
				failure,
			}
		};
		Err(QueryError::Runtime(RuntimeError::TaskFailure {
			kind,
			passed_on: RowsPassedOn::No,
		}))
	}

	/// Enable observe-only shuffle routing receipts. Diagnostic only: it changes no
	/// routing, publication or execution behavior, and costs a hash of every key value
	/// crossing a shuffle edge, so it stays off unless a harness asks for it.
	pub fn with_shuffle_routing_observations(mut self) -> Self {
		self.shuffle_routing_observations = true;
		self
	}

	fn record_shuffle_routing(
		&self,
		_identity: TaskIdentity,
		receipts: Vec<ShuffleRoutingObservation>,
	) {
		if let Ok(mut log) = self.shuffle_routing_log.lock() {
			log.extend(receipts);
		}
	}

	/// Take everything observed so far. Diagnostic surface for a harness; empty unless
	/// [`Self::with_shuffle_routing_observations`] was set.
	pub fn drain_shuffle_routing_observations(&self) -> Vec<ShuffleRoutingObservation> {
		self.shuffle_routing_log
			.lock()
			.map(|mut log| std::mem::take(&mut *log))
			.unwrap_or_default()
	}

	pub fn with_downstream_cancellation_metrics(
		mut self,
		metrics: Arc<DownstreamCancellationMetrics>,
	) -> Self {
		self.active_tasks = ActiveTaskRegistry::with_downstream_cancellation_metrics(Some(metrics));
		self
	}

	pub fn with_audit_emitter(mut self, audit: ToronAuditEmitter) -> Self {
		self.audit = audit;
		self
	}

	pub fn reap_expired_shuffle_namespaces(&self) {
		self.partition_store.reap_expired_queries();
	}

	pub async fn execute_task_local(
		&self,
		spec: &TaskSpec,
	) -> Result<Vec<RecordBatch>, QueryError> {
		self.execute_task_local_with_telemetry(spec, None)
			.await
			.map(|report| report.results)
	}

	async fn execute_task_local_with_telemetry(
		&self,
		spec: &TaskSpec,
		downstream_cancellation: Option<DownstreamCancellationContext>,
	) -> Result<TaskExecutionReport, QueryError> {
		self.execute_task_local_with_telemetry_and_stream_sink(spec, downstream_cancellation, None)
			.await
	}

	async fn execute_task_local_with_telemetry_and_stream_sink(
		&self,
		spec: &TaskSpec,
		downstream_cancellation: Option<DownstreamCancellationContext>,
		mut final_result_sink: Option<&mut dyn StreamableBatchSink>,
	) -> Result<TaskExecutionReport, QueryError> {
		let task_span = crate::telemetry::task_span(spec);
		let report = async {
			let task_started = Instant::now();
			let telemetry = Arc::new(Mutex::new(task_telemetry_for_spec(spec)));
			validate_broadcast_caps(spec)?;
			let morsel = scan_share_morsel(spec);
			let shuffle_started = Instant::now();
			let (overrides, shuffle_telemetry) = self.shuffle_input_overrides(spec).await?;
			record_worker_telemetry(&telemetry, |task| {
				// One wall interval, two disjoint slices: the pull keeps its bracket minus
				// the decode inside it, and the decode is transport's worker-side share.
				task.phases.shuffle_pull_decode_micros = duration_micros(shuffle_started)
					.saturating_sub(shuffle_telemetry.decode_micros);
				task.phases.batch_decode_micros = task
					.phases
					.batch_decode_micros
					.saturating_add(shuffle_telemetry.decode_micros);
				task.counters.pulled_shuffle_bytes = shuffle_telemetry.pulled_shuffle_bytes;
				task.counters.left_shuffle_bytes = shuffle_telemetry.left_shuffle_bytes;
				task.counters.right_shuffle_bytes = shuffle_telemetry.right_shuffle_bytes;
			});
			let mut task_context = ExecutionContext::new(
				spec.context.session_id,
				spec.identity.query_id,
				spec.context.tenant_id,
				spec.context.read_bound,
			)
			.with_statement_timestamp_nanos(spec.context.statement_timestamp_nanos)
			.with_task_budget(spec.budget)
			.with_task_telemetry(telemetry.clone())
			.with_join_runtime_observation_mode(spec.join_runtime_observation_mode.clone())
			.with_runtime_filter(scan_runtime_filter(spec))
			.with_downstream_cancellation(downstream_cancellation)
			.with_quantile_execution(
				spec.context.quantile_execution_seed,
				spec.context.quantile_state_allowance,
			);
			if let Some(fence) = spec.context.update_fence {
				task_context = task_context.with_update_fence(fence);
			}
			task_context.trace_context = if crate::telemetry::enabled() {
				crate::telemetry::task_trace_context(spec)
			} else {
				spec.context.trace_context
			};
			let mut streamed_rows = 0u64;
			let mut streamed_batches = 0u64;
			let mut streamed_batch_encode_micros = 0u64;
			let mut streamed_batch_send_micros = 0u64;
			let (results, output) =
				if is_streamable_final_result(spec) && final_result_sink.is_some() {
					let sink = final_result_sink
						.as_deref_mut()
						.expect("checked streamable final-result sink");
					if self.has_live_shuffle_input(spec) && is_streamable_shuffle_consumer(spec) {
						let base: Arc<dyn StorageScan> = if overrides.is_empty() {
							self.storage.clone()
						} else {
							Arc::new(TaskInputStorageScan {
								base: self.storage.clone(),
								legacy_single_override: legacy_single_shuffle_override(
									&spec.plan, &overrides,
								),
								overrides,
							})
						};
						let storage = Arc::new(LiveInputStorageScan {
							base,
							partition_store: self.partition_store.clone(),
							live_overrides: live_scan_overrides(spec),
							scan_meter: task_context.scan_meter.clone(),
						});
						let executor = Executor::with_context(storage, task_context);
						record_executor_entry_point(&telemetry, "streamable_final:live_input");
						drive_streamable_plan(&spec.plan, &executor, morsel, sink).await?;
					} else if overrides.is_empty() {
						let executor = Executor::with_context(self.storage.clone(), task_context);
						record_executor_entry_point(&telemetry, "streamable_final:plain");
						drive_streamable_plan(&spec.plan, &executor, morsel, sink).await?;
					} else {
						let executor = Executor::with_context(
							Arc::new(TaskInputStorageScan {
								base: self.storage.clone(),
								legacy_single_override: legacy_single_shuffle_override(
									&spec.plan, &overrides,
								),
								overrides,
							}),
							task_context,
						);
						record_executor_entry_point(&telemetry, "streamable_final:task_input");
						drive_streamable_plan(&spec.plan, &executor, morsel, sink).await?;
					}
					streamed_rows = sink.emitted_rows();
					streamed_batches = sink.emitted_batches();
					streamed_batch_encode_micros = sink.batch_encode_micros();
					streamed_batch_send_micros = sink.batch_send_micros();
					(
						Vec::new(),
						Some(TaskCompletionOutput::FinalResult {
							output_digest: None,
						}),
					)
				} else if is_streamable_exchange_producer(spec) {
					record_executor_entry_point(&telemetry, "live_shuffle_producer");
					self.execute_live_shuffle_producer(spec, task_context, morsel)
						.await?
				} else if self.has_live_shuffle_input(spec) {
					if is_streamable_shuffle_consumer(spec) {
						record_executor_entry_point(&telemetry, "live_shuffle_consumer");
						self.execute_live_shuffle_consumer(spec, task_context, morsel)
							.await?
					} else {
						let base: Arc<dyn StorageScan> = if overrides.is_empty() {
							self.storage.clone()
						} else {
							Arc::new(TaskInputStorageScan {
								base: self.storage.clone(),
								legacy_single_override: legacy_single_shuffle_override(
									&spec.plan, &overrides,
								),
								overrides,
							})
						};
						let storage = Arc::new(LiveInputStorageScan {
							base,
							partition_store: self.partition_store.clone(),
							live_overrides: live_scan_overrides(spec),
							scan_meter: task_context.scan_meter.clone(),
						});
						let executor = Executor::with_context(storage, task_context);
						record_executor_entry_point(&telemetry, "execute_bound:live_input");
						(executor.execute_bound(&spec.plan, morsel).await?, None)
					}
				} else if overrides.is_empty() {
					let executor = Executor::with_context(self.storage.clone(), task_context);
					record_executor_entry_point(&telemetry, "execute_bound:plain");
					(executor.execute_bound(&spec.plan, morsel).await?, None)
				} else {
					let executor = Executor::with_context(
						Arc::new(TaskInputStorageScan {
							base: self.storage.clone(),
							legacy_single_override: legacy_single_shuffle_override(
								&spec.plan, &overrides,
							),
							overrides,
						}),
						task_context,
					);
					record_executor_entry_point(&telemetry, "execute_bound:task_input");
					(executor.execute_bound(&spec.plan, morsel).await?, None)
				};
			record_worker_telemetry(&telemetry, |task| {
				let (result_rows, result_batches) = match &output {
					Some(TaskCompletionOutput::ShuffleProducer { manifest })
						if is_streamable_exchange_producer(spec) && results.is_empty() =>
					{
						(
							manifest
								.partitions
								.iter()
								.map(|partition| partition.row_count.get())
								.sum::<u64>(),
							u64::try_from(manifest.partitions.len())
								.expect("manifest partition count fits u64"),
						)
					}
					_ => (
						results.iter().map(RecordBatch::num_rows).sum::<usize>() as u64,
						results.len() as u64,
					),
				};
				task.counters.emitted_rows = result_rows.saturating_add(streamed_rows);
				task.counters.emitted_batches = result_batches.saturating_add(streamed_batches);
				task.phases.batch_encode_micros = task
					.phases
					.batch_encode_micros
					.saturating_add(streamed_batch_encode_micros);
				task.phases.batch_send_micros = task
					.phases
					.batch_send_micros
					.saturating_add(streamed_batch_send_micros);
				task.phases.task_wall_micros = duration_micros(task_started);
				recompute_framework_overhead(task);
			});
			Ok(TaskExecutionReport {
				results,
				output,
				telemetry: snapshot_worker_telemetry(&telemetry),
			})
		}
		.instrument(task_span.clone())
		.await;
		match &report {
			Ok(report) => crate::telemetry::record_task_telemetry(&task_span, &report.telemetry),
			Err(error) => crate::telemetry::record_query_error(&task_span, error),
		}
		report
	}

	async fn pull_shuffle_inputs(
		&self,
		partitions: &[ShufflePartitionRef],
	) -> Result<(Vec<RecordBatch>, u64, u64), QueryError> {
		let coordinator = ToronCoordinator::new(self.memory.clone());
		let mut batches = Vec::new();
		let mut pulled_bytes = 0u64;
		let mut decode_micros = 0u64;

		for partition in partitions {
			let Some(partition) = partition.as_sealed() else {
				return Err(QueryError::Internal {
					message: "internal: live shuffle partition reached sealed pull path"
						.to_string(),
				});
			};
			let stream = self.dial_sealed_producer(partition).await?;
			let payload = coordinator
				.pull_partition_from_worker(stream, partition.address, partition.address.attempt_id)
				.await?;
			pulled_bytes = pulled_bytes.saturating_add(payload.payload.as_slice().len() as u64);
			let decode_started = Instant::now();
			batches.extend(decode_record_batches(payload.payload.as_slice())?);
			decode_micros = decode_micros.saturating_add(duration_micros(decode_started));
		}

		Ok((batches, pulled_bytes, decode_micros))
	}

	async fn shuffle_input_overrides(
		&self,
		spec: &TaskSpec,
	) -> Result<(HashMap<TableId, ScanOverride>, ShuffleInputTelemetry), QueryError> {
		let mut overrides: HashMap<TableId, ScanOverride> = HashMap::new();
		let mut telemetry = ShuffleInputTelemetry::default();

		for (input_index, input) in spec.inputs.iter().enumerate() {
			let TaskInputBinding::ShuffleConsumer {
				exchange_id,
				producer_partitions,
				..
			} = input
			else {
				continue;
			};
			if producer_partitions
				.iter()
				.any(|partition| matches!(partition, ShufflePartitionRef::Live(_)))
			{
				continue;
			}
			let table_id = shuffle_input_table_id(*exchange_id);
			let (batches, pulled_bytes, decode_micros) =
				self.pull_shuffle_inputs(producer_partitions).await?;
			telemetry.pulled_shuffle_bytes =
				telemetry.pulled_shuffle_bytes.saturating_add(pulled_bytes);
			telemetry.decode_micros = telemetry.decode_micros.saturating_add(decode_micros);
			match shuffle_input_side_for_telemetry(spec, input_index) {
				ShuffleInputSide::Left => {
					telemetry.left_shuffle_bytes =
						telemetry.left_shuffle_bytes.saturating_add(pulled_bytes);
				}
				ShuffleInputSide::Right => {
					telemetry.right_shuffle_bytes =
						telemetry.right_shuffle_bytes.saturating_add(pulled_bytes);
				}
				ShuffleInputSide::Unknown => {}
			}
			if self.shuffle_routing_observations {
				let row_count = batches
					.iter()
					.map(|batch| u64::try_from(batch.num_rows()).unwrap_or(0))
					.sum::<u64>();
				// The consumer holds no partition-key program — the join key lives in its
				// plan — so key identity is recorded producer-side and this endpoint
				// reports what actually arrived.
				let receipt = ShuffleRoutingObservation {
					role: ShuffleRoutingRole::Consumer,
					exchange_id: *exchange_id,
					stage_id: spec.identity.stage_id,
					partition_id: spec.partition.map(|partition| partition.get()).unwrap_or(0),
					row_count,
					schema_fingerprint: batches
						.first()
						.map(shuffle_schema_fingerprint)
						.unwrap_or(0),
					key_fingerprint: None,
				};
				self.record_shuffle_routing(spec.identity, vec![receipt]);
			}
			let schema = batches
				.first()
				.map(RecordBatch::schema)
				.or_else(|| scan_schema_for_table_id(&spec.plan, table_id))
				.unwrap_or_else(|| spec.plan.schema());
			if let Some(override_entry) = overrides.get_mut(&table_id) {
				override_entry.batches.extend(batches);
			} else {
				overrides.insert(table_id, ScanOverride { schema, batches });
			}
		}

		Ok((overrides, telemetry))
	}

	fn has_live_shuffle_input(&self, spec: &TaskSpec) -> bool {
		spec.inputs.iter().any(|input| {
			matches!(
				input,
				TaskInputBinding::ShuffleConsumer {
					producer_partitions,
					..
				} if producer_partitions
					.iter()
					.any(|partition| matches!(partition, ShufflePartitionRef::Live(_)))
			)
		})
	}

	async fn execute_live_shuffle_producer(
		&self,
		spec: &TaskSpec,
		task_context: ExecutionContext,
		morsel: Option<(MorselId, u32)>,
	) -> Result<(Vec<RecordBatch>, Option<TaskCompletionOutput>), QueryError> {
		let TaskOutputBinding::ShuffleProducer {
			exchange_id,
			partition_count,
			partition_key,
			..
		} = &spec.output
		else {
			return Err(QueryError::Internal {
				message: "internal: live producer without shuffle output".to_string(),
			});
		};
		let ExecutionPlan::Exchange { input, .. } = &spec.plan else {
			return Err(QueryError::Internal {
				message: "internal: live producer without terminal exchange".to_string(),
			});
		};
		let partition_count_usize =
			usize::try_from(partition_count.get()).expect("partition count fits usize");
		let schema = input.schema();
		let addresses = (0..partition_count.get())
			.map(|partition| PartitionAddress {
				query_id: spec.identity.query_id,
				exchange_id: *exchange_id,
				producer_stage_id: spec.identity.stage_id,
				producer_task_id: spec.identity.task_id,
				attempt_id: spec.identity.attempt_id,
				partition_id: PartitionId::new(partition),
			})
			.collect::<Vec<_>>();
		for address in &addresses {
			self.partition_store
				.open_live_with_downstream_cancellation(
					*address,
					schema.clone(),
					task_context.downstream_cancellation.clone(),
				)
				.map_err(partition_store_publish_error)?;
		}

		let executor = Executor::with_context(self.storage.clone(), task_context);
		let partition_store = self.partition_store.clone();
		let mut append_sink = LiveAppendStreamableBatchSink {
			executor: &executor,
			partition_store,
			addresses: &addresses,
			partition_count: *partition_count,
			partition_key,
			runtime_filter_builder: RuntimeFilterFragmentBuilder::new(partition_key),
			partition_row_counts: vec![0; partition_count_usize],
			partition_chunk_counts: vec![0; partition_count_usize],
			emitted_rows: 0,
			emitted_batches: 0,
		};
		drive_streamable_plan(input, &executor, morsel, &mut append_sink).await?;
		let runtime_filter_fragment = append_sink
			.runtime_filter_builder
			.take()
			.map(RuntimeFilterFragmentBuilder::finish)
			.transpose()?
			.flatten();

		let manifest = PartitionManifest {
			query_id: spec.identity.query_id,
			stage_id: spec.identity.stage_id,
			task_id: spec.identity.task_id,
			attempt_id: spec.identity.attempt_id,
			exchange_id: *exchange_id,
			producer_worker_id: self.worker_id,
			producer_endpoint: self.endpoint.clone(),
			partitions: (0..partition_count.get())
				.map(|partition| PartitionEntry {
					partition_id: PartitionId::new(partition),
					size_bytes: ByteCount::ZERO,
					row_count: RowCount::new(0),
					digest: ArrowIpcDigest::new([0; 32]),
				})
				.collect(),
			runtime_filter_fragment,
			backend: PartitionBackend::InMemory,
		};
		let manifest = self
			.partition_store
			.seal_live(manifest)
			.map_err(partition_store_publish_error)?;
		Ok((
			Vec::new(),
			Some(TaskCompletionOutput::ShuffleProducer { manifest }),
		))
	}

	async fn execute_live_shuffle_consumer(
		&self,
		spec: &TaskSpec,
		task_context: ExecutionContext,
		morsel: Option<(MorselId, u32)>,
	) -> Result<(Vec<RecordBatch>, Option<TaskCompletionOutput>), QueryError> {
		let storage = Arc::new(LiveInputStorageScan {
			base: self.storage.clone(),
			partition_store: self.partition_store.clone(),
			live_overrides: live_scan_overrides(spec),
			scan_meter: task_context.scan_meter.clone(),
		});
		let executor = Executor::with_context(storage, task_context);
		let mut results = Vec::new();
		let mut collect = |batch: RecordBatch| -> Result<bool, QueryError> {
			results.push(batch);
			Ok(true)
		};
		let mut collect_sink = SyncStreamableBatchSink::new(&mut collect);
		drive_streamable_plan(&spec.plan, &executor, morsel, &mut collect_sink).await?;
		Ok((results, None))
	}

	fn publish_task_output(
		&self,
		identity: TaskIdentity,
		spec: &TaskSpec,
		results: &[RecordBatch],
	) -> Result<TaskCompletionOutput, QueryError> {
		let TaskOutputBinding::ShuffleProducer {
			exchange_id,
			partition_count,
			partition_key,
			..
		} = &spec.output
		else {
			return Ok(TaskCompletionOutput::FinalResult {
				output_digest: None,
			});
		};
		if self.shuffle_routing_observations {
			let receipts = results
				.iter()
				.enumerate()
				.map(|(idx, batch)| ShuffleRoutingObservation {
					role: ShuffleRoutingRole::Producer,
					exchange_id: *exchange_id,
					stage_id: identity.stage_id,
					partition_id: u32::try_from(idx).expect("partition index fits u32"),
					row_count: u64::try_from(batch.num_rows()).expect("row count fits u64"),
					schema_fingerprint: shuffle_schema_fingerprint(batch),
					key_fingerprint: shuffle_key_fingerprint(batch, partition_key),
				})
				.collect::<Vec<_>>();
			self.record_shuffle_routing(identity, receipts);
		}

		let partition_count_usize =
			usize::try_from(partition_count.get()).expect("partition count fits usize");
		if results.len() > partition_count_usize {
			return Err(QueryError::Internal {
				message: format!(
					"shuffle task produced {} partitions for declared count {}",
					results.len(),
					partition_count.get()
				),
			});
		}

		let mut payloads = Vec::with_capacity(results.len());
		for (idx, batch) in results.iter().enumerate() {
			let partition_id =
				PartitionId::new(u32::try_from(idx).expect("partition index fits partition id"));
			let address = PartitionAddress {
				query_id: identity.query_id,
				exchange_id: *exchange_id,
				producer_stage_id: identity.stage_id,
				producer_task_id: identity.task_id,
				attempt_id: identity.attempt_id,
				partition_id,
			};
			let bytes = encode_record_batch(batch)?;
			let digest = ArrowIpcDigest::new(wendelon::hash::blake3::digest(&bytes));
			payloads.push(PartitionPayload::new(
				address,
				bytes,
				crate::distributed::task::RowCount::new(
					u64::try_from(batch.num_rows()).expect("row count fits u64"),
				),
				digest,
			));
		}

		let manifest = PartitionManifest {
			query_id: identity.query_id,
			stage_id: identity.stage_id,
			task_id: identity.task_id,
			attempt_id: identity.attempt_id,
			exchange_id: *exchange_id,
			producer_worker_id: self.worker_id,
			producer_endpoint: self.endpoint.clone(),
			partitions: payloads.iter().map(PartitionPayload::entry).collect(),
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		let manifest = self
			.partition_store
			.publish(manifest, payloads)
			.map_err(partition_store_publish_error)?;
		Ok(TaskCompletionOutput::ShuffleProducer { manifest })
	}

	pub async fn handle_connection<S>(&self, mut stream: S) -> Result<(), QueryError>
	where
		S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
	{
		let mut phase = WorkerConnectionPhase::AwaitingFirstEnvelope;
		'connection: loop {
			let envelope =
				match read_worker_envelope(&mut stream, self.memory.as_ref(), phase).await? {
					Some(envelope) => envelope,
					None => break,
				};
			phase = WorkerConnectionPhase::ActiveExchange;
			envelope
				.validate_runtime(ProtocolVersion::CURRENT, FrameByteLen::from_u32(u32::MAX))?;

			match envelope.kind {
				MessageKind::QueryLease => {
					let query_id = query_envelope_identity(envelope.identity)?;
					let payload: QueryLeasePayload = decode_payload(&envelope.payload)?;
					if payload.query_id != query_id
						|| payload.lease_term_millis
							!= self.partition_store.query_lease_term_millis()
					{
						return Err(QueryError::UnexpectedMessage {
							expected: "QueryLease with the worker lifecycle term",
						});
					}
					// ADR 628 B0: the reply says what the lifecycle did at its lock.
					let outcome = match self.partition_store.issue_or_renew_query_lease(query_id) {
						LeaseRenewal::Applied => QueryLeaseOutcome::Applied {
							term_ms: self.partition_store.query_lease_term_millis(),
						},
						LeaseRenewal::Ignored(reason) => QueryLeaseOutcome::Ignored { reason },
					};
					send_terminal_payload(
						&mut stream,
						&mut phase,
						MessageKind::QueryLeaseAccepted,
						EnvelopeIdentity::query(query_id),
						None,
						&QueryLeaseAcceptedPayload { query_id, outcome },
					)
					.await?;
				}
				MessageKind::RetireQuery => {
					let query_id = query_envelope_identity(envelope.identity)?;
					let payload: RetireQueryPayload = decode_payload(&envelope.payload)?;
					if payload.query_id != query_id {
						return Err(QueryError::UnexpectedMessage {
							expected: "RetireQuery for requested query",
						});
					}
					self.partition_store.retire_query(query_id, payload.cause);
					send_terminal_payload(
						&mut stream,
						&mut phase,
						MessageKind::QueryRetired,
						EnvelopeIdentity::query(query_id),
						None,
						&QueryRetiredPayload { query_id },
					)
					.await?;
				}
				MessageKind::StartTask => {
					let payload: StartTaskPayload = decode_payload(&envelope.payload)?;
					let identity = payload.spec.identity;
					let task_started = Instant::now();
					if envelope.identity != EnvelopeIdentity::task(identity) {
						return Err(QueryError::UnexpectedMessage {
							expected: "StartTask route matching TaskSpec identity",
						});
					}
					let active_task = self.active_tasks.register(identity);
					let audit_fields = self.worker_task_audit_fields(&payload.spec);
					let mut audit_recorder =
						WorkerTaskAuditRecorder::new(&self.audit, audit_fields, task_started);
					if active_task.cancelled_before_start {
						self.partition_store.cancel_query(identity.query_id);
						let error = match audit_recorder.record_cancelled().await {
							Ok(()) => cancelled_task_error(),
							Err(error) => {
								tracing::warn!(error = %error, "required worker cancellation audit unavailable");
								audit_unavailable_task_error()
							}
						};
						send_task_failed(&mut stream, &mut phase, identity, error).await?;
						continue 'connection;
					}

					if let Err(error) = audit_recorder.record_started().await {
						tracing::warn!(error = %error, "required worker start audit unavailable");
						send_task_failed(
							&mut stream,
							&mut phase,
							identity,
							audit_unavailable_task_error(),
						)
						.await?;
						continue 'connection;
					}
					if let Err(error) = send_payload(
						&mut stream,
						MessageKind::TaskStarted,
						EnvelopeIdentity::task(identity),
						None,
						&TaskStartedPayload { identity },
					)
					.await
					{
						let _ = audit_recorder.record_failed(&error).await;
						return Err(error);
					}
					let task_setup_micros = duration_micros(task_started);

					let execution_result = if is_streamable_final_result(&payload.spec) {
						let mut streaming_sink = WorkerTaskBatchSink::new(
							&mut stream,
							identity,
							active_task.signal.clone(),
						);
						let execution = self.execute_task_local_with_telemetry_and_stream_sink(
							&payload.spec,
							Some(active_task.downstream.context()),
							Some(&mut streaming_sink),
						);
						tokio::pin!(execution);
						tokio::select! {
							result = &mut execution => result,
							_ = active_task.signal.cancelled() => Err(cancelled_task_error()),
						}
					} else {
						let execution = self.execute_task_local_with_telemetry(
							&payload.spec,
							Some(active_task.downstream.context()),
						);
						tokio::pin!(execution);
						tokio::select! {
							result = &mut execution => result,
							_ = active_task.signal.cancelled() => Err(cancelled_task_error()),
						}
					};

					match execution_result {
						Ok(mut report) => {
							for (idx, batch) in report.results.iter().enumerate() {
								if active_task.signal.is_cancelled() {
									self.partition_store.cancel_query(identity.query_id);
									let error = match audit_recorder.record_cancelled().await {
										Ok(()) => cancelled_task_error(),
										Err(error) => {
											tracing::warn!(error = %error, "required worker cancellation audit unavailable");
											audit_unavailable_task_error()
										}
									};
									send_task_failed(&mut stream, &mut phase, identity, error)
										.await?;
									continue 'connection;
								}
								let stream_seq = StreamSeq::new(
									u64::try_from(idx).expect("record batch index fits u64"),
								);
								let batch_encode_started = Instant::now();
								let encoded_batch = match encode_record_batch(batch) {
									Ok(encoded_batch) => encoded_batch,
									Err(error) => {
										let query_error: QueryError = error.into();
										let error = match audit_recorder
											.record_failed(&query_error)
											.await
										{
											Ok(()) => query_error,
											Err(audit_error) => {
												tracing::warn!(error = %audit_error, "required worker failure audit unavailable");
												audit_unavailable_task_error()
											}
										};
										send_task_failed(&mut stream, &mut phase, identity, error)
											.await?;
										continue 'connection;
									}
								};
								report.telemetry.phases.batch_encode_micros = report
									.telemetry
									.phases
									.batch_encode_micros
									.saturating_add(duration_micros(batch_encode_started));
								let batch_send_started = Instant::now();
								if let Err(error) = send_payload(
									&mut stream,
									MessageKind::TaskBatch,
									EnvelopeIdentity::task(identity),
									Some(stream_seq),
									&TaskBatchPayload {
										identity,
										stream_seq,
										payload: ArrowIpcBytes::new(encoded_batch),
									},
								)
								.await
								{
									let _ = audit_recorder.record_failed(&error).await;
									return Err(error);
								}
								report.telemetry.phases.batch_send_micros = report
									.telemetry
									.phases
									.batch_send_micros
									.saturating_add(duration_micros(batch_send_started));
							}
							let publish_started = Instant::now();
							if active_task.signal.is_cancelled() {
								self.partition_store.cancel_query(identity.query_id);
								let error = match audit_recorder.record_cancelled().await {
									Ok(()) => cancelled_task_error(),
									Err(error) => {
										tracing::warn!(error = %error, "required worker cancellation audit unavailable");
										audit_unavailable_task_error()
									}
								};
								send_task_failed(&mut stream, &mut phase, identity, error).await?;
								continue 'connection;
							}
							let published_output = if let Some(output) = report.output.take() {
								Ok(output)
							} else {
								self.publish_task_output(identity, &payload.spec, &report.results)
							};
							match published_output {
								Ok(output) => {
									if active_task.signal.is_cancelled() {
										self.partition_store.cancel_query(identity.query_id);
										let error = match audit_recorder.record_cancelled().await {
											Ok(()) => cancelled_task_error(),
											Err(error) => {
												tracing::warn!(error = %error, "required worker cancellation audit unavailable");
												audit_unavailable_task_error()
											}
										};
										send_task_failed(&mut stream, &mut phase, identity, error)
											.await?;
										continue 'connection;
									}
									report.telemetry.phases.output_publish_micros =
										duration_micros(publish_started);
									report.telemetry.counters.published_shuffle_bytes =
										published_shuffle_bytes(&output);
									report.telemetry.phases.task_setup_micros = task_setup_micros;
									report.telemetry.phases.task_wall_micros =
										duration_micros(task_started);
									recompute_framework_overhead(&mut report.telemetry);
									let emitted_rows = report.telemetry.counters.emitted_rows;
									if let Err(error) =
										audit_recorder.record_completed(emitted_rows).await
									{
										tracing::warn!(error = %error, "required worker completion audit unavailable");
										send_task_failed(
											&mut stream,
											&mut phase,
											identity,
											audit_unavailable_task_error(),
										)
										.await?;
										continue 'connection;
									}
									if let Err(error) = send_terminal_payload(
										&mut stream,
										&mut phase,
										MessageKind::TaskComplete,
										EnvelopeIdentity::task(identity),
										None,
										&TaskCompletePayload {
											identity,
											output,
											telemetry: Some(report.telemetry),
										},
									)
									.await
									{
										let _ = audit_recorder.record_failed(&error).await;
										return Err(error);
									}
								}
								Err(error) => {
									let error = match audit_recorder.record_failed(&error).await {
										Ok(()) => error,
										Err(audit_error) => {
											tracing::warn!(error = %audit_error, "required worker failure audit unavailable");
											audit_unavailable_task_error()
										}
									};
									send_task_failed(&mut stream, &mut phase, identity, error)
										.await?;
								}
							}
							if phase != WorkerConnectionPhase::BetweenCompletedExchanges {
								return Err(QueryError::Internal {
									message: "worker request ended without a terminal response"
										.to_string(),
								});
							}
						}
						Err(error) => {
							if matches!(
								error,
								QueryError::Runtime(RuntimeError::TaskFailure {
									kind: TaskFailureKind::Cancelled,
									..
								})
							) {
								self.partition_store.cancel_query(identity.query_id);
							}
							if matches!(
								error,
								QueryError::Runtime(RuntimeError::TaskFailure {
									kind: TaskFailureKind::Cancelled,
									..
								})
							) {
								let error = match audit_recorder.record_cancelled().await {
									Ok(()) => error,
									Err(audit_error) => {
										tracing::warn!(error = %audit_error, "required worker cancellation audit unavailable");
										audit_unavailable_task_error()
									}
								};
								send_task_failed(&mut stream, &mut phase, identity, error).await?;
								continue 'connection;
							} else {
								let error = match audit_recorder.record_failed(&error).await {
									Ok(()) => error,
									Err(audit_error) => {
										tracing::warn!(error = %audit_error, "required worker failure audit unavailable");
										audit_unavailable_task_error()
									}
								};
								send_task_failed(&mut stream, &mut phase, identity, error).await?;
								continue 'connection;
							}
						}
					}
					drop(active_task.guard);
				}
				MessageKind::CancelTask => {
					let identity = task_envelope_identity(envelope.identity)?;
					let payload: CancelTaskPayload = decode_payload(&envelope.payload)?;
					if payload.identity != identity {
						return Err(QueryError::UnexpectedMessage {
							expected: "CancelTask for requested task",
						});
					}
					self.active_tasks.cancel(identity);
					self.partition_store.cancel_query(identity.query_id);
					send_terminal_payload(
						&mut stream,
						&mut phase,
						MessageKind::TaskCancelled,
						EnvelopeIdentity::task(identity),
						None,
						&TaskCancelledPayload { identity },
					)
					.await?;
				}
				MessageKind::PullPartition => {
					let payload: PullPartitionPayload = decode_payload(&envelope.payload)?;
					if envelope.identity != EnvelopeIdentity::partition(payload.address) {
						return Err(QueryError::UnexpectedMessage {
							expected: "PullPartition envelope identity matching address",
						});
					}

					match self
						.partition_store
						.pull(payload.address, payload.expected_attempt)
					{
						Ok(partition) => {
							send_terminal_payload(
								&mut stream,
								&mut phase,
								MessageKind::PartitionData,
								EnvelopeIdentity::partition(partition.address),
								Some(StreamSeq::new(0)),
								&PartitionDataPayload {
									address: partition.address,
									stream_seq: StreamSeq::new(0),
									payload: ArrowIpcBytes::new(partition.bytes),
								},
							)
							.await?;
						}
						Err(reason) => {
							send_terminal_payload(
								&mut stream,
								&mut phase,
								MessageKind::PartitionMissing,
								EnvelopeIdentity::partition(payload.address),
								None,
								&PartitionMissingPayload {
									address: payload.address,
									reason,
								},
							)
							.await?;
						}
					}
				}
				_ => {
					return Err(QueryError::UnexpectedMessage {
						expected: "QueryLease, RetireQuery, StartTask, CancelTask, or PullPartition",
					});
				}
			}
		}

		Ok(())
	}

	fn worker_task_audit_fields(&self, spec: &TaskSpec) -> WorkerTaskAuditFields {
		WorkerTaskAuditFields {
			tenant_id: spec.context.tenant_id,
			query_id: spec.identity.query_id,
			stage_id: spec.identity.stage_id,
			task_id: spec.identity.task_id,
			attempt_id: spec.identity.attempt_id,
			worker_id: self.worker_id,
			stage_role: stage_role_label(spec),
			operator_kind: operator_kind_label(&spec.plan),
		}
	}
}

impl<'a> WorkerTaskAuditRecorder<'a> {
	fn new(
		audit: &'a ToronAuditEmitter,
		fields: WorkerTaskAuditFields,
		task_started: Instant,
	) -> Self {
		Self {
			audit,
			fields,
			task_started,
			terminal_recorded: false,
		}
	}

	async fn record_started(&self) -> Result<(), crate::audit::AuditUnavailable> {
		self.audit
			.record_required(ToronAuditEvent::worker_task_started(self.fields.clone()))
			.await
	}

	async fn record_completed(
		&mut self,
		row_count: u64,
	) -> Result<(), crate::audit::AuditUnavailable> {
		if self.terminal_recorded {
			return Ok(());
		}
		self.terminal_recorded = true;
		self.audit
			.record_required(
				ToronAuditEvent::worker_task_completed(self.fields.clone())
					.with_duration(self.task_started.elapsed())
					.with_row_count(row_count),
			)
			.await
	}

	async fn record_failed(
		&mut self,
		error: &QueryError,
	) -> Result<(), crate::audit::AuditUnavailable> {
		if self.terminal_recorded {
			return Ok(());
		}
		self.terminal_recorded = true;
		self.audit
			.record_required(
				ToronAuditEvent::worker_task_failed(
					self.fields.clone(),
					worker_task_error_class(error),
				)
				.with_duration(self.task_started.elapsed()),
			)
			.await
	}

	async fn record_cancelled(&mut self) -> Result<(), crate::audit::AuditUnavailable> {
		if self.terminal_recorded {
			return Ok(());
		}
		self.terminal_recorded = true;
		self.audit
			.record_required(
				ToronAuditEvent::worker_task_cancelled(self.fields.clone())
					.with_duration(self.task_started.elapsed()),
			)
			.await
	}
}

fn scan_share_morsel(spec: &TaskSpec) -> Option<(MorselId, u32)> {
	spec.inputs.iter().find_map(|input| match input {
		TaskInputBinding::Scan {
			share: Some(share), ..
		} => Some((MorselId(share.worker_index), share.worker_count)),
		TaskInputBinding::Scan { share: None, .. } | TaskInputBinding::ShuffleConsumer { .. } => {
			None
		}
	})
}

fn scan_runtime_filter(spec: &TaskSpec) -> Option<RuntimeFilterDescriptor> {
	spec.inputs.iter().find_map(|input| match input {
		TaskInputBinding::Scan {
			runtime_filter: Some(runtime_filter),
			..
		} => Some(runtime_filter.clone()),
		TaskInputBinding::Scan {
			runtime_filter: None,
			..
		}
		| TaskInputBinding::ShuffleConsumer { .. } => None,
	})
}

fn duration_micros(started: Instant) -> u64 {
	u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn record_worker_telemetry(
	telemetry: &Arc<Mutex<TaskTelemetry>>,
	update: impl FnOnce(&mut TaskTelemetry),
) {
	let lock_started = Instant::now();
	if let Ok(mut telemetry) = telemetry.lock() {
		telemetry.phases.telemetry_lock_micros = telemetry
			.phases
			.telemetry_lock_micros
			.saturating_add(duration_micros(lock_started));
		update(&mut telemetry);
	}
}

/// Record which task-level dispatch arm took this task.
///
/// One call immediately before each arm's driver, so the label and the call it
/// describes cannot drift apart. The chain is single-shot, so a task records
/// exactly one arm; the set is bounded anyway because a label receipt must never
/// be the thing that grows a completion message without limit.
///
/// Deliberately unconditional. Every other route diagnostic in this engine is
/// gated on an opt-in env var, and the distributed arm is exercised only by an
/// ordinary atlas run — which is exactly where a gated receipt is invisible.
fn record_executor_entry_point(telemetry: &Arc<Mutex<TaskTelemetry>>, arm: &'static str) {
	record_worker_telemetry(telemetry, |task| {
		record_bounded_route(
			&mut task.labels.executor_entry_points,
			&mut task.labels.entry_point_overflow,
			arm,
		);
	});
}

fn snapshot_worker_telemetry(telemetry: &Arc<Mutex<TaskTelemetry>>) -> TaskTelemetry {
	telemetry
		.lock()
		.map(|telemetry| telemetry.clone())
		.unwrap_or_default()
}

fn recompute_framework_overhead(telemetry: &mut TaskTelemetry) {
	let accounted = telemetry
		.phases
		.shuffle_pull_decode_micros
		.saturating_add(telemetry.phases.build_micros)
		.saturating_add(telemetry.phases.probe_micros)
		.saturating_add(telemetry.phases.spill_micros)
		.saturating_add(telemetry.phases.output_publish_micros)
		.saturating_add(telemetry.phases.task_setup_micros)
		.saturating_add(telemetry.phases.batch_encode_micros)
		.saturating_add(telemetry.phases.batch_send_micros)
		.saturating_add(telemetry.phases.telemetry_lock_micros)
		.saturating_add(telemetry.phases.exchange_repartition_micros)
		.saturating_add(telemetry.phases.scan_micros)
		.saturating_add(telemetry.phases.batch_decode_micros)
		// ADR 554 Branch A: naming accumulation must shrink the residual by the
		// same amount, or the counter double-counts against a bucket that never
		// moves.
		// ADR 554 Branch A follow-on: same discipline as accumulation — a named
		// subterm must leave the residual, or it double-counts against a bucket
		// that never moves.
		.saturating_add(telemetry.phases.input_processing_micros)
		// ADR 554 follow-on: the two join materialization subterms. Same discipline
		// again — a bracket that does not subtract here would name time without
		// moving it, leaving the residual it was built to explain untouched.
		.saturating_add(telemetry.phases.join_input_materialization_micros)
		.saturating_add(telemetry.phases.join_output_materialization_micros)
		.saturating_add(telemetry.phases.aggregate_accumulation_micros);
	telemetry.phases.framework_overhead_micros =
		telemetry.phases.task_wall_micros.saturating_sub(accounted);
}

fn published_shuffle_bytes(output: &TaskCompletionOutput) -> u64 {
	match output {
		TaskCompletionOutput::FinalResult { .. } => 0,
		TaskCompletionOutput::ShuffleProducer { manifest } => manifest
			.partitions
			.iter()
			.map(|entry| entry.size_bytes.get())
			.sum(),
	}
}

fn task_telemetry_for_spec(spec: &TaskSpec) -> TaskTelemetry {
	TaskTelemetry {
		labels: TaskTelemetryLabels {
			strategy: join_strategy_label(&spec.plan).map(str::to_string),
			stage_role: stage_role_label(spec).to_string(),
			operator_kind: operator_kind_label(&spec.plan).to_string(),
			worker_count: worker_count_label(spec),
			// Filled by `commit_stage_vocabulary` as routes commit during execution;
			// empty at spec time is the correct starting state, not a missing value.
			committed_vocabularies: Vec::new(),
			vocabulary_overflow: 0,
			// Filled by `record_executor_entry_point` when the dispatch chain picks an
			// arm, and by the executor as it walks the fragment. Empty at spec time is
			// the correct starting state, not a missing value.
			executor_entry_points: Vec::new(),
			entry_point_overflow: 0,
			executed_node_kinds: Vec::new(),
			node_kind_overflow: 0,
		},
		..TaskTelemetry::default()
	}
}

fn join_strategy_label(plan: &ExecutionPlan) -> Option<&'static str> {
	match plan {
		ExecutionPlan::Join { strategy, .. } => Some(match strategy {
			JoinStrategy::HashPartitioned => "hash_partitioned",
			JoinStrategy::Broadcast => "broadcast",
		}),
		ExecutionPlan::Filter { input, .. }
		| ExecutionPlan::Project { input, .. }
		| ExecutionPlan::Aggregate { input, .. }
		| ExecutionPlan::KernelDensity { input, .. }
		| ExecutionPlan::Exchange { input, .. }
		| ExecutionPlan::Repeat { input, .. }
		| ExecutionPlan::Sort { input, .. }
		| ExecutionPlan::Window { input, .. }
		| ExecutionPlan::Take { input, .. } => join_strategy_label(input),
		ExecutionPlan::Union { left, right, .. } => {
			join_strategy_label(left).or_else(|| join_strategy_label(right))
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
		// ADR 255: a recursive CTE is one self-contained local node — opaque to these plan walkers.
		| ExecutionPlan::RecursiveCte { .. }
		| ExecutionPlan::RecursiveRef { .. }
		| ExecutionPlan::Range { .. } => None,
	}
}

fn contains_join(plan: &ExecutionPlan) -> bool {
	match plan {
		ExecutionPlan::Join { .. } => true,
		ExecutionPlan::Filter { input, .. }
		| ExecutionPlan::Project { input, .. }
		| ExecutionPlan::Aggregate { input, .. }
		| ExecutionPlan::KernelDensity { input, .. }
		| ExecutionPlan::Exchange { input, .. }
		| ExecutionPlan::Repeat { input, .. }
		| ExecutionPlan::Sort { input, .. }
		| ExecutionPlan::Window { input, .. }
		| ExecutionPlan::Take { input, .. } => contains_join(input),
		ExecutionPlan::Union { left, right, .. } => contains_join(left) || contains_join(right),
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
		// ADR 255: a recursive CTE is one self-contained local node — opaque to these plan walkers.
		| ExecutionPlan::RecursiveCte { .. }
		| ExecutionPlan::RecursiveRef { .. }
		| ExecutionPlan::Range { .. } => false,
	}
}

/// The fragment's operator kind: a join anywhere in the tree dominates, otherwise
/// the root node names it. Whole-tree by design — this is a *fragment shape*
/// label, computed before execution and never updated by it. The per-node route
/// receipt is `TaskTelemetryLabels::executed_node_kinds`, which is the opposite:
/// recorded during execution and non-dominating.
///
/// The arm list below is deliberately spelled out rather than delegated to
/// `ExecutionPlan::node_label`, which produces the same names. Several ADR
/// guards (033, 034, 036, 062, 063, 064, 070, 095, 099) assert that a specific
/// variant is labelled *here*, in the worker layer, and delegating would move
/// the text out from under all of them at once. `adr554_operator_kind_label_and_
/// node_label_agree` pins the two lists together instead, so the duplication
/// cannot drift.
fn operator_kind_label(plan: &ExecutionPlan) -> &'static str {
	if contains_join(plan) {
		"join"
	} else {
		match plan {
			ExecutionPlan::Exchange { .. } => "exchange",
			ExecutionPlan::Filter { .. } => "filter",
			ExecutionPlan::Project { .. } => "project",
			ExecutionPlan::Union { .. } => "union",
			ExecutionPlan::Repeat { .. } => "repeat",
			ExecutionPlan::Aggregate { .. } => "aggregate",
			ExecutionPlan::KernelDensity { .. } => "kernel_density",
			ExecutionPlan::Sort { .. } => "sort",
			ExecutionPlan::Window { .. } => "window",
			ExecutionPlan::Take { .. } => "take",
			ExecutionPlan::EmptyRelation { .. } => "empty_relation",
			ExecutionPlan::SystemTable { .. } => "system_table",
			ExecutionPlan::Scan { .. } => "scan",
			ExecutionPlan::Join { .. } => "join",
			ExecutionPlan::CreateTable { .. } => "catalog",
			ExecutionPlan::CreateLogicalType { .. } => "catalog",
			ExecutionPlan::CreateTableAsSelect { .. } => "create_table_as_select",
			ExecutionPlan::DropTable { .. } => "drop_table",
			ExecutionPlan::Delete { .. } => "delete",
			ExecutionPlan::Update { .. } => "update",
			ExecutionPlan::Insert { .. } => "insert",
			ExecutionPlan::InsertSelect { .. } => "insert_select",
			// ADR 255: a recursive CTE's body is opaque; it is labelled as one node.
			ExecutionPlan::RecursiveCte { .. } => "recursive_cte",
			ExecutionPlan::RecursiveRef { .. } => "recursive_ref",
			ExecutionPlan::Range { .. } => "range",
		}
	}
}

fn stage_role_label(spec: &TaskSpec) -> &'static str {
	if contains_join(&spec.plan) {
		return match &spec.output {
			TaskOutputBinding::FinalResult => "join_final",
			TaskOutputBinding::ShuffleProducer { .. } => "join_publish",
		};
	}
	if matches!(spec.output, TaskOutputBinding::ShuffleProducer { .. }) {
		"source_publish"
	} else if spec
		.inputs
		.iter()
		.any(|input| matches!(input, TaskInputBinding::ShuffleConsumer { .. }))
	{
		"shuffle_consumer"
	} else {
		"scan"
	}
}

fn worker_count_label(spec: &TaskSpec) -> Option<u32> {
	spec.inputs
		.iter()
		.find_map(|input| match input {
			TaskInputBinding::Scan {
				share: Some(share), ..
			} => Some(share.worker_count),
			TaskInputBinding::Scan { share: None, .. }
			| TaskInputBinding::ShuffleConsumer { .. } => None,
		})
		.or_else(|| match &spec.output {
			TaskOutputBinding::ShuffleProducer {
				partition_count, ..
			} => Some(partition_count.get()),
			TaskOutputBinding::FinalResult => None,
		})
		.or_else(|| {
			spec.inputs.iter().find_map(|input| match input {
				TaskInputBinding::ShuffleConsumer {
					producer_partitions,
					..
				} => u32::try_from(producer_partitions.len()).ok(),
				TaskInputBinding::Scan { .. } => None,
			})
		})
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShuffleInputSide {
	Left,
	Right,
	Unknown,
}

fn shuffle_input_side_for_telemetry(spec: &TaskSpec, input_index: usize) -> ShuffleInputSide {
	if matches!(join_strategy_label(&spec.plan), Some("broadcast")) {
		return ShuffleInputSide::Left;
	}
	let shuffle_index = spec
		.inputs
		.iter()
		.take(input_index + 1)
		.filter(|input| matches!(input, TaskInputBinding::ShuffleConsumer { .. }))
		.count();
	match shuffle_index {
		1 => ShuffleInputSide::Left,
		2 => ShuffleInputSide::Right,
		_ => ShuffleInputSide::Unknown,
	}
}

fn validate_broadcast_caps(spec: &TaskSpec) -> Result<(), QueryError> {
	if !contains_broadcast_join(&spec.plan) {
		return Ok(());
	}

	let build_bytes = spec
		.inputs
		.iter()
		.filter_map(|input| match input {
			TaskInputBinding::ShuffleConsumer {
				producer_partitions,
				..
			} => Some(producer_partitions),
			TaskInputBinding::Scan { .. } => None,
		})
		.flatten()
		.try_fold(0u64, |total, partition| {
			let Some(partition) = partition.as_sealed() else {
				return Err(QueryError::Internal {
					message: "internal: live shuffle partition reached broadcast cap validator"
						.to_string(),
				});
			};
			Ok(total.saturating_add(partition.size_bytes.get()))
		})?;
	let worker_count = spec
		.inputs
		.iter()
		.find_map(|input| match input {
			TaskInputBinding::Scan {
				share: Some(share), ..
			} => Some(share.worker_count),
			TaskInputBinding::Scan { share: None, .. }
			| TaskInputBinding::ShuffleConsumer { .. } => None,
		})
		.unwrap_or(1);

	if build_bytes > spec.budget.broadcast_build_bytes.get() {
		return Err(broadcast_cap_exhausted(
			build_bytes,
			spec.budget.broadcast_build_bytes.get(),
		));
	}

	let replicated = build_bytes.saturating_mul(u64::from(worker_count));
	if replicated > spec.budget.broadcast_replicated_bytes.get() {
		return Err(broadcast_cap_exhausted(
			replicated,
			spec.budget.broadcast_replicated_bytes.get(),
		));
	}

	Ok(())
}

fn broadcast_cap_exhausted(requested: u64, available: u64) -> QueryError {
	QueryError::Runtime(RuntimeError::TaskFailure {
		kind: TaskFailureKind::BudgetExhausted {
			dimension: BudgetDimension::BroadcastReplication,
			requested: ByteCount::new(requested),
			available: ByteCount::new(available),
		},
		passed_on: RowsPassedOn::No,
	})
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
		ExecutionPlan::Filter { input, .. }
		| ExecutionPlan::Project { input, .. }
		| ExecutionPlan::Aggregate { input, .. }
		| ExecutionPlan::KernelDensity { input, .. }
		| ExecutionPlan::Exchange { input, .. }
		| ExecutionPlan::Sort { input, .. }
		| ExecutionPlan::Window { input, .. }
		| ExecutionPlan::Take { input, .. }
		| ExecutionPlan::Repeat { input, .. } => contains_broadcast_join(input),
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
		// ADR 255: a recursive CTE is one self-contained local node — opaque to these plan walkers.
		| ExecutionPlan::RecursiveCte { .. }
		| ExecutionPlan::RecursiveRef { .. }
		| ExecutionPlan::Range { .. } => false,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// Records every peer dial and refuses it; an identity-free `connect` is a test failure.
	struct RecordingPeerTransport {
		dials: std::sync::Mutex<Vec<(WorkerId, WorkerEndpoint)>>,
	}

	#[async_trait::async_trait]
	impl ToronTransport for RecordingPeerTransport {
		async fn connect(
			&self,
			address: &str,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			panic!("sealed pull dialed {address} without the producer's identity");
		}

		async fn connect_peer(
			&self,
			worker_id: &WorkerId,
			endpoint: &WorkerEndpoint,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			self.dials
				.lock()
				.expect("dials")
				.push((*worker_id, endpoint.clone()));
			Err(QueryError::Internal {
				message: "injected peer dial failure".to_string(),
			})
		}
	}

	#[tokio::test]
	async fn sealed_pull_dials_the_producer_identity_through_the_peer_transport() {
		let transport = Arc::new(RecordingPeerTransport {
			dials: std::sync::Mutex::new(Vec::new()),
		});
		let worker = ToronWorker::with_partition_store_and_endpoint(
			Arc::new(crate::storage::InMemoryStorageScan {
				table_data: RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())),
			}),
			Arc::new(MemoryManager::new(2, 1024 * 1024)),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(7),
			WorkerEndpoint::new("127.0.0.1:1"),
		)
		.with_peer_transport(transport.clone());
		let producer = ProducerPartitionRef {
			address: PartitionAddress {
				query_id: QueryId::from_u128(1),
				exchange_id: ExchangeId::new(0),
				producer_stage_id: StageId::new(0),
				producer_task_id: TaskId::new(0),
				attempt_id: AttemptId::first(),
				partition_id: PartitionId::new(0),
			},
			worker_id: WorkerId::from_u128(42),
			endpoint: WorkerEndpoint::new("192.0.2.42:7000"),
			size_bytes: ByteCount::new(8),
			digest: ArrowIpcDigest::new([0; 32]),
		};

		let error = worker
			.pull_shuffle_inputs(&[ShufflePartitionRef::Sealed(producer)])
			.await
			.expect_err("the injected dial failure must propagate");

		assert!(
			error.to_string().contains("injected peer dial failure"),
			"the transport's error is returned, not replaced: {error}"
		);
		assert_eq!(
			*transport.dials.lock().expect("dials"),
			vec![(
				WorkerId::from_u128(42),
				WorkerEndpoint::new("192.0.2.42:7000")
			)],
			"one dial, to the producer's worker id and endpoint, and no retry"
		);
	}

	// ---- ADR 626 Stage B: the bounded, typed sealed pull and the confirmation exchange ----

	/// A peer transport whose dial is scripted: never resolves, or fails with a given error.
	struct ScriptedPeerTransport {
		failure: Option<fn() -> QueryError>,
	}

	#[async_trait::async_trait]
	impl ToronTransport for ScriptedPeerTransport {
		async fn connect(
			&self,
			address: &str,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			panic!("sealed pull dialed {address} without the producer's identity");
		}

		async fn connect_peer(
			&self,
			_worker_id: &WorkerId,
			_endpoint: &WorkerEndpoint,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			match self.failure {
				Some(failure) => Err(failure()),
				None => std::future::pending().await,
			}
		}
	}

	fn adr626_producer() -> ProducerPartitionRef {
		ProducerPartitionRef {
			address: PartitionAddress {
				query_id: QueryId::from_u128(1),
				exchange_id: ExchangeId::new(0),
				producer_stage_id: StageId::new(0),
				producer_task_id: TaskId::new(3),
				attempt_id: AttemptId::new(1),
				partition_id: PartitionId::new(2),
			},
			worker_id: WorkerId::from_u128(42),
			endpoint: WorkerEndpoint::new("192.0.2.42:7000"),
			size_bytes: ByteCount::new(8),
			digest: ArrowIpcDigest::new([0; 32]),
		}
	}

	fn adr626_worker(
		failure: Option<fn() -> QueryError>,
		experiment: Option<crate::distributed::recovery::RecoveryExperiment>,
	) -> ToronWorker {
		let worker = ToronWorker::with_partition_store_and_endpoint(
			Arc::new(crate::storage::InMemoryStorageScan {
				table_data: RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())),
			}),
			Arc::new(MemoryManager::new(2, 1024 * 1024)),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(7),
			WorkerEndpoint::new("127.0.0.1:1"),
		)
		.with_peer_transport(Arc::new(ScriptedPeerTransport { failure }));
		match experiment {
			Some(experiment) => worker.with_recovery_experiment(experiment),
			None => worker,
		}
	}

	fn adr626_experiment() -> crate::distributed::recovery::RecoveryExperiment {
		crate::distributed::recovery::RecoveryExperiment::from_millis(50, 100).expect("experiment")
	}

	#[tokio::test]
	async fn adr626_a_sealed_pull_past_h_reports_its_exact_producer_and_address() {
		let worker = adr626_worker(None, Some(adr626_experiment()));
		let error = worker
			.pull_shuffle_inputs(&[ShufflePartitionRef::Sealed(adr626_producer())])
			.await
			.expect_err("a dial that never resolves");
		let QueryError::Runtime(RuntimeError::TaskFailure {
			kind:
				TaskFailureKind::ProducerUnreachable {
					producer_worker,
					producer_endpoint,
					address,
					failure,
					..
				},
			..
		}) = error
		else {
			panic!("expected ProducerUnreachable, got {error:?}");
		};
		assert_eq!(producer_worker, WorkerId::from_u128(42));
		assert_eq!(producer_endpoint, "192.0.2.42:7000");
		assert_eq!(address, adr626_producer().address);
		assert_eq!(
			failure,
			crate::error::EstablishmentFailure::DeadlineExpired {
				deadline_millis: 50
			}
		);
	}

	#[tokio::test]
	async fn adr626_typed_liveness_and_refusal_causes_stay_distinct() {
		let liveness = adr626_worker(
			Some(|| {
				QueryError::Io(crate::quic::establishment_error(
					std::io::ErrorKind::ConnectionRefused,
					crate::error::EstablishmentFailure::IdleTimedOut,
				))
			}),
			Some(adr626_experiment()),
		);
		let error = liveness
			.pull_shuffle_inputs(&[ShufflePartitionRef::Sealed(adr626_producer())])
			.await
			.expect_err("idle timeout");
		assert!(
			matches!(
				error,
				QueryError::Runtime(RuntimeError::TaskFailure {
					kind: TaskFailureKind::ProducerUnreachable {
						failure: crate::error::EstablishmentFailure::IdleTimedOut,
						..
					},
					..
				})
			),
			"{error:?}"
		);
		let refusal = adr626_worker(
			Some(|| {
				QueryError::Io(crate::quic::establishment_error(
					std::io::ErrorKind::ConnectionRefused,
					crate::error::EstablishmentFailure::Tls {
						alert: 42,
						reason: "bad certificate".to_string(),
					},
				))
			}),
			Some(adr626_experiment()),
		);
		let error = refusal
			.pull_shuffle_inputs(&[ShufflePartitionRef::Sealed(adr626_producer())])
			.await
			.expect_err("a TLS refusal");
		assert!(
			matches!(
				error,
				QueryError::Runtime(RuntimeError::TaskFailure {
					kind: TaskFailureKind::PeerRefused {
						failure: crate::error::EstablishmentFailure::Tls { alert: 42, .. },
						..
					},
					..
				})
			),
			"{error:?}"
		);
		// An error with no typed establishment cause passes through unchanged.
		let untyped = adr626_worker(
			Some(|| QueryError::Internal {
				message: "injected peer dial failure".to_string(),
			}),
			Some(adr626_experiment()),
		);
		let error = untyped
			.pull_shuffle_inputs(&[ShufflePartitionRef::Sealed(adr626_producer())])
			.await
			.expect_err("untyped");
		assert!(
			error.to_string().contains("injected peer dial failure"),
			"{error}"
		);
	}

	#[tokio::test]
	async fn adr626_without_the_experiment_the_sealed_pull_is_unchanged() {
		let worker = adr626_worker(
			Some(|| {
				QueryError::Io(crate::quic::establishment_error(
					std::io::ErrorKind::ConnectionRefused,
					crate::error::EstablishmentFailure::IdleTimedOut,
				))
			}),
			None,
		);
		let error = worker
			.pull_shuffle_inputs(&[ShufflePartitionRef::Sealed(adr626_producer())])
			.await
			.expect_err("idle timeout");
		assert!(
			matches!(error, QueryError::Io(_)),
			"unchanged without the experiment: {error:?}"
		);
	}

	#[tokio::test]
	async fn adr626_a_live_worker_acknowledges_a_fresh_confirmation_address() {
		let worker = adr626_worker(None, None);
		let memory = Arc::new(MemoryManager::new(2, 1024 * 1024));
		let (client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });
		let address = PartitionAddress {
			query_id: QueryId::new(),
			exchange_id: ExchangeId::new(0),
			producer_stage_id: StageId::new(0),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::first(),
			partition_id: PartitionId::new(0),
		};
		let reason = ToronCoordinator::new(memory)
			.confirm_partition_missing(client, address)
			.await
			.expect("a live worker answers");
		assert!(
			CONFIRMATION_ACCEPTED_REASONS.contains(&reason),
			"{reason:?}"
		);
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn adr626_a_confirmation_answer_for_another_address_is_refused() {
		let memory = Arc::new(MemoryManager::new(2, 1024 * 1024));
		let (client, mut server) = test_duplex(1024 * 1024);
		let address = PartitionAddress {
			query_id: QueryId::from_u128(5),
			exchange_id: ExchangeId::new(0),
			producer_stage_id: StageId::new(0),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::first(),
			partition_id: PartitionId::new(0),
		};
		let fake_memory = memory.clone();
		let fake = tokio::spawn(async move {
			let _request = read_envelope(&mut server, fake_memory.as_ref())
				.await
				.expect("request");
			let mut other = address;
			other.partition_id = PartitionId::new(9);
			send_payload(
				&mut server,
				MessageKind::PartitionMissing,
				EnvelopeIdentity::partition(other),
				None,
				&PartitionMissingPayload {
					address: other,
					reason: PartitionMissingReason::StoreEvicted,
				},
			)
			.await
			.expect("answer");
		});
		let error = ToronCoordinator::new(memory)
			.confirm_partition_missing(client, address)
			.await
			.expect_err("a mismatched acknowledgement");
		assert!(
			matches!(error, QueryError::UnexpectedMessage { .. }),
			"{error:?}"
		);
		fake.await.expect("fake");
	}

	#[tokio::test]
	async fn adr626_a_confirmation_answer_under_another_envelope_identity_is_refused() {
		let memory = Arc::new(MemoryManager::new(2, 1024 * 1024));
		let (client, mut server) = test_duplex(1024 * 1024);
		let address = PartitionAddress {
			query_id: QueryId::from_u128(6),
			exchange_id: ExchangeId::new(0),
			producer_stage_id: StageId::new(0),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::first(),
			partition_id: PartitionId::new(0),
		};
		let fake_memory = memory.clone();
		let fake = tokio::spawn(async move {
			let _request = read_envelope(&mut server, fake_memory.as_ref())
				.await
				.expect("request");
			let mut other = address;
			other.producer_task_id = TaskId::new(4);
			// The payload names the right address; the envelope names another partition.
			send_payload(
				&mut server,
				MessageKind::PartitionMissing,
				EnvelopeIdentity::partition(other),
				None,
				&PartitionMissingPayload {
					address,
					reason: PartitionMissingReason::StoreEvicted,
				},
			)
			.await
			.expect("answer");
		});
		let error = ToronCoordinator::new(memory)
			.confirm_partition_missing(client, address)
			.await
			.expect_err("a mismatched envelope identity");
		assert!(
			matches!(error, QueryError::UnexpectedMessage { .. }),
			"{error:?}"
		);
		fake.await.expect("fake");
	}

	#[tokio::test]
	async fn adr626_a_worker_cannot_send_a_coordinator_verdict_or_another_task_failure() {
		for (kind, other_task) in [
			(
				TaskFailureKind::WorkerLost {
					worker_id: WorkerId::from_u128(3),
				},
				false,
			),
			(TaskFailureKind::Cancelled, true),
		] {
			let memory = Arc::new(MemoryManager::new(4, 1024 * 1024));
			let (client, mut server) = test_duplex(1024 * 1024);
			let identity = TaskIdentity::new(
				QueryId::from_u128(80),
				StageId::new(1),
				TaskId::new(2),
				AttemptId::first(),
			);
			let spec = TaskSpec {
				identity,
				partition: None,
				context: crate::distributed::context::TaskExecutionContext::local_test(),
				join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
				plan: scan(TableId(1), 1),
				inputs: vec![TaskInputBinding::Scan {
					share: None,
					runtime_filter: None,
				}],
				output: TaskOutputBinding::FinalResult,
				budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
				trace: None,
			};
			let fake_memory = memory.clone();
			let fake = tokio::spawn(async move {
				let lease = read_envelope(&mut server, fake_memory.as_ref())
					.await
					.expect("lease");
				assert_eq!(lease.kind, MessageKind::QueryLease);
				let requested: QueryLeasePayload =
					decode_payload(&lease.payload).expect("lease payload");
				send_payload(
					&mut server,
					MessageKind::QueryLeaseAccepted,
					EnvelopeIdentity::query(identity.query_id),
					None,
					&crate::wire::QueryLeaseAcceptedPayload {
						query_id: identity.query_id,
						outcome: QueryLeaseOutcome::Applied {
							term_ms: requested.lease_term_millis,
						},
					},
				)
				.await
				.expect("lease accepted");
				let _start = read_envelope(&mut server, fake_memory.as_ref())
					.await
					.expect("start");
				let reported = if other_task {
					TaskIdentity::new(
						identity.query_id,
						identity.stage_id,
						TaskId::new(9),
						identity.attempt_id,
					)
				} else {
					identity
				};
				// Written directly, bypassing the worker-side emittable check.
				send_payload(
					&mut server,
					MessageKind::TaskFailed,
					EnvelopeIdentity::task(reported),
					None,
					&TaskFailedPayload {
						identity: reported,
						kind,
					},
				)
				.await
				.expect("failed");
			});
			let error = ToronCoordinator::new(memory)
				.execute_task_on_worker_with_completion(client, spec)
				.await
				.expect_err("refused");
			assert!(
				matches!(error, QueryError::UnexpectedMessage { .. }),
				"{error:?}"
			);
			fake.await.expect("fake");
		}
	}

	/// ADR 554 Branch A: naming accumulation must shrink the in-task residual by
	/// exactly the same amount.
	///
	/// `framework_overhead` is `task_wall - accounted`. If the new counter were
	/// reported without joining `accounted`, it would double-count against a
	/// residual that never moved — the counter would look like an explanation
	/// while explaining nothing.
	#[test]
	fn adr554_aggregate_accumulation_shrinks_the_in_task_residual() {
		let mut without = TaskTelemetry::default();
		without.phases.task_wall_micros = 10_000;
		without.phases.scan_micros = 1_000;
		recompute_framework_overhead(&mut without);
		assert_eq!(without.phases.framework_overhead_micros, 9_000);

		let mut with = TaskTelemetry::default();
		with.phases.task_wall_micros = 10_000;
		with.phases.scan_micros = 1_000;
		with.phases.aggregate_accumulation_micros = 4_000;
		recompute_framework_overhead(&mut with);

		assert_eq!(
			with.phases.framework_overhead_micros, 5_000,
			"the residual falls by exactly the accumulation named"
		);
		assert_eq!(
			without.phases.framework_overhead_micros - with.phases.framework_overhead_micros,
			with.phases.aggregate_accumulation_micros,
			"a counter that does not join `accounted` would leave this difference at zero"
		);
	}

	/// ADR 554 follow-on: the ablation, stated as an equality.
	///
	/// Each join materialization subterm must shrink `framework_overhead` by
	/// exactly its own value, and removing it must return exactly that value. This
	/// is the property the atlas run tests empirically; asserting it here means a
	/// null reading on the board can only mean "the work was cheap", never "the
	/// bracket never joined the accounting".
	///
	/// Both subterms are exercised together AND separately: a single accounting
	/// line that added one counter twice, or added one and dropped the other,
	/// passes a combined check and fails these.
	#[test]
	fn adr554_join_materialization_subterms_each_shrink_the_residual() {
		let baseline = {
			let mut telemetry = TaskTelemetry::default();
			telemetry.phases.task_wall_micros = 10_000;
			telemetry.phases.scan_micros = 1_000;
			recompute_framework_overhead(&mut telemetry);
			telemetry.phases.framework_overhead_micros
		};
		assert_eq!(baseline, 9_000);

		for (name, apply) in [
			(
				"input",
				(|phases: &mut crate::distributed::task::TaskTelemetryPhases| {
					phases.join_input_materialization_micros = 2_500;
				}) as fn(&mut crate::distributed::task::TaskTelemetryPhases),
			),
			("output", |phases| {
				phases.join_output_materialization_micros = 1_500;
			}),
		] {
			let mut telemetry = TaskTelemetry::default();
			telemetry.phases.task_wall_micros = 10_000;
			telemetry.phases.scan_micros = 1_000;
			apply(&mut telemetry.phases);
			let named = telemetry.phases.join_input_materialization_micros
				+ telemetry.phases.join_output_materialization_micros;
			recompute_framework_overhead(&mut telemetry);
			assert_eq!(
				baseline - telemetry.phases.framework_overhead_micros,
				named,
				"naming {name} materialization must move exactly that much out of \
				 the residual; a bracket that does not join `accounted` leaves this \
				 difference at zero"
			);
		}

		// Together, and disjointly: the two must not share a term.
		let mut both = TaskTelemetry::default();
		both.phases.task_wall_micros = 10_000;
		both.phases.scan_micros = 1_000;
		both.phases.join_input_materialization_micros = 2_500;
		both.phases.join_output_materialization_micros = 1_500;
		recompute_framework_overhead(&mut both);
		assert_eq!(
			both.phases.framework_overhead_micros,
			baseline - 4_000,
			"the two subterms subtract independently, so one counted twice or one \
			 dropped both fail here"
		);
	}

	/// ADR 554 follow-on: the nested children must NOT be subtracted again.
	///
	/// `join_output_materialization_micros` already left the residual. Its two
	/// children measure parts of that same span, so joining `accounted` a second
	/// time would remove the same microseconds twice and drive
	/// `framework_overhead` below the time actually unaccounted — a residual that
	/// under-reports is worse than one that is merely large, because it looks
	/// solved.
	#[test]
	fn adr554_join_output_side_children_are_not_subtracted_again() {
		let mut parent_only = TaskTelemetry::default();
		parent_only.phases.task_wall_micros = 10_000;
		parent_only.phases.join_output_materialization_micros = 4_000;
		recompute_framework_overhead(&mut parent_only);
		assert_eq!(parent_only.phases.framework_overhead_micros, 6_000);

		let mut with_children = TaskTelemetry::default();
		with_children.phases.task_wall_micros = 10_000;
		with_children.phases.join_input_materialization_micros = 1_000;
		with_children.phases.join_input_left_multi_batch_micros = 700;
		with_children.phases.join_input_left_single_batch_micros = 100;
		with_children.phases.join_input_right_multi_batch_micros = 150;
		with_children.phases.join_input_right_single_batch_micros = 50;
		with_children.phases.join_output_materialization_micros = 4_000;
		// A realistic split: most of the parent is the two take loops, with the
		// index build accounting for part of what is left over.
		with_children.phases.join_output_left_take_micros = 3_000;
		with_children.phases.join_output_right_take_micros = 700;
		with_children.phases.join_output_nonnull_index_build_micros = 200;
		with_children.phases.join_output_nullable_index_build_micros = 50;
		recompute_framework_overhead(&mut with_children);

		assert_eq!(
			with_children.phases.framework_overhead_micros, 5_000,
			"only the two PARENTS subtract (10_000 - 4_000 - 1_000); every child \
			 must leave the residual untouched. A child that joined `accounted` \
			 would report less — 1_050 for the output children, 4_000 for the \
			 input pair"
		);
	}

	/// The acceptance identity: children sum to at most their parent.
	///
	/// Stated as an inequality, not an equality, on purpose — the difference is
	/// the `UInt32Array` allocation and batch-assembly cost the four children do
	/// not cover. An equality would assert that leftover is zero, which is
	/// exactly the thing not yet known.
	///
	/// The index children join the sum rather than getting an identity of their
	/// own: all four bracket disjoint spans inside the same parent, and a guard
	/// that checked them separately would pass while their total overran it.
	/// ADR 580: matched rows are partitioned by route, never merely totalled.
	///
	/// A node runs both routes, so `matched_rows` alone cannot denominate either.
	/// `add_matched_rows` is the only writer and attributes every row, so the two
	/// route counters must sum to the total — and an architecture guard forbids
	/// assigning `matched_rows` directly, which is what stops a new call site from
	/// adding rows to the total without saying where they came from.
	#[test]
	fn adr580_matched_rows_partition_by_route() {
		let mut counters = crate::distributed::task::TaskTelemetryCounters::default();
		counters.add_matched_rows(1_000, true);
		counters.add_matched_rows(250, false);
		counters.add_matched_rows(7, true);

		assert_eq!(counters.join_batch_local_matched_rows, 1_007);
		assert_eq!(counters.join_concatenated_matched_rows, 250);
		assert_eq!(
			counters.join_batch_local_matched_rows + counters.join_concatenated_matched_rows,
			counters.matched_rows,
			"every matched row belongs to exactly one route; a total that outruns \
			 its parts would denominate a projection with rows no route claimed"
		);
	}

	/// ADR 580: the four input children partition their parent exactly.
	///
	/// Equality, not `<=`, and deliberately different from the output identity
	/// above: every charged concat adds to the parent and to exactly one of the
	/// four from ONE clock read. A shortfall means a site charged the parent and
	/// skipped its child, which is the only way this split can silently lose a
	/// side or a shape — and losing the single-batch shape is the failure that
	/// would let arrow's zero-copy wrapper argue for a rewrite.
	#[test]
	fn adr580_join_input_children_partition_their_parent() {
		let mut telemetry = TaskTelemetry::default();
		telemetry.phases.join_input_materialization_micros = 1_000;
		telemetry.phases.join_input_left_multi_batch_micros = 700;
		telemetry.phases.join_input_left_single_batch_micros = 100;
		telemetry.phases.join_input_right_multi_batch_micros = 150;
		telemetry.phases.join_input_right_single_batch_micros = 50;
		assert_eq!(
			telemetry.phases.join_input_left_multi_batch_micros
				+ telemetry.phases.join_input_left_single_batch_micros
				+ telemetry.phases.join_input_right_multi_batch_micros
				+ telemetry.phases.join_input_right_single_batch_micros,
			telemetry.phases.join_input_materialization_micros,
			"a charged concat adds to both levels from one measurement, so the four \
			 children must account for the whole parent"
		);
	}

	#[test]
	fn adr554_join_output_children_never_exceed_their_parent() {
		for (left, right, nonnull, nullable, parent) in [
			(0u64, 0u64, 0u64, 0u64, 0u64),
			(3_000, 700, 200, 50, 4_000),
			(1, 1, 1, 1, 4),
			// One arm builds one kind of index vector, never both, so a task whose
			// joins are all eligible leaves the control child at zero. The identity
			// must hold there too — that is the shape the measurement expects.
			(3_000, 700, 250, 0, 4_000),
		] {
			let mut telemetry = TaskTelemetry::default();
			telemetry.phases.join_output_left_take_micros = left;
			telemetry.phases.join_output_right_take_micros = right;
			telemetry.phases.join_output_nonnull_index_build_micros = nonnull;
			telemetry.phases.join_output_nullable_index_build_micros = nullable;
			telemetry.phases.join_output_materialization_micros = parent;
			let children = telemetry.phases.join_output_left_take_micros
				+ telemetry.phases.join_output_right_take_micros
				+ telemetry.phases.join_output_nonnull_index_build_micros
				+ telemetry.phases.join_output_nullable_index_build_micros;
			assert!(
				children <= telemetry.phases.join_output_materialization_micros,
				"children {children} exceed parent {parent}: the side loops and the \
				 index build are nested inside the parent bracket, so a sum above it \
				 means one of them is timing work outside it"
			);
		}
	}
	use crate::audit::{
		ToronAuditDropReason, ToronAuditEventClass, ToronAuditMetrics, ToronAuditOperation,
	};
	use crate::distributed::budget::{QueryBudget, TaskBudget};
	use crate::distributed::cancellation::DownstreamAttemptRegistry;
	use crate::distributed::identity::{AttemptId, ExchangeId, QueryId, StageId, TaskId};
	use crate::distributed::task::{
		ArrowIpcDigest, PartitionAddress, PartitionCount, ProducerPartitionRef,
	};
	use crate::ir::{
		BoundExprProgram, BroadcastReplayEligibility, ColumnOrdinal, JoinKind, JoinReplayId,
		QueryProfileHint,
	};
	use crate::quic::QuicEndpoint;
	use crate::server::transport::QuicTransport;
	use crate::storage::InMemoryStorageScan;
	use arrow::array::Int64Array;
	use arrow::datatypes::{DataType, Field, Schema};
	use std::sync::Arc;
	use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
	use std::task::{Context, Poll};
	use std::time::Duration;
	use tokio::io::duplex as test_duplex;
	use tokio::io::{AsyncRead, ReadBuf};
	use tokio::sync::{Notify, mpsc};
	use wendelon::schema::{
		LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, RuntimeFilterBloom,
		RuntimeFilterDescriptor, RuntimeFilterKeyType, RuntimeFilterKind, SchemaEvolutionPolicy,
		TableObjectId, TableSchemaDescriptor,
	};

	#[test]
	fn scan_runtime_filter_reads_scan_binding_descriptor() {
		let plan = scan(TableId(1), 1);
		let ExecutionPlan::Scan { fingerprint, .. } = &plan else {
			panic!("scan plan");
		};
		let runtime_filter = RuntimeFilterDescriptor {
			key_encoding_version: 1,
			key_types: vec![RuntimeFilterKeyType::Int64],
			probe_key_columns: vec![0],
			kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
				hash_seed: 7,
				bit_count: 8,
				hash_count: 1,
				byte_budget: 1,
				target_fp_rate_bp: 100,
				payload: vec![0b0101_0101],
			}),
			probe_descriptor_fingerprint: *fingerprint,
		};
		let spec = TaskSpec {
			identity: TaskIdentity::new(
				QueryId::from_u128(1),
				StageId::new(1),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan,
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: Some(runtime_filter.clone()),
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};

		assert_eq!(scan_runtime_filter(&spec), Some(runtime_filter));
	}

	#[test]
	fn rune_sandbox_dispatch_failure_is_non_retryable_task_failed() {
		let error = QueryError::Frontend(crate::error::FrontendError::RuneSandbox {
			kind: crate::rune_engine::RuneSandboxViolation::FuelExhausted {
				fuel_consumed: 10,
				fuel_budget: 10,
			},
			message: "fuel exhausted".to_string(),
		});

		let kind = dispatch_failure_kind(error);

		assert!(matches!(
			kind,
			TaskFailureKind::TaskFailed { retryable: false, ref reason }
				if reason == "RuneSandbox::FuelExhausted"
		));
	}

	#[test]
	fn descriptor_evolved_dispatch_failure_carries_stale_table_id() {
		let kind = dispatch_failure_kind(QueryError::Execution(ExecutionError::Storage(
			StorageError::DescriptorEvolved {
				table_id: TableId(42),
			},
		)));

		assert!(matches!(
			kind,
			TaskFailureKind::DescriptorEvolved {
				table_id: TableId(42),
				expected: None,
				current: None
			}
		));
	}

	#[test]
	fn broadcast_cap_validation_charges_replicated_build_bytes() {
		let mut query_budget = QueryBudget::test_default();
		query_budget.broadcast_build_bytes_per_task = ByteCount::new(64);
		query_budget.broadcast_replicated_bytes_per_query = ByteCount::new(10);
		let spec = TaskSpec {
			identity: TaskIdentity::new(
				QueryId::from_u128(1),
				StageId::new(1),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Join {
				replay_id: JoinReplayId::SYNTHETIC,
				replay_eligibility: BroadcastReplayEligibility::Terminal,
				left: Box::new(scan(TableId(1), 1)),
				right: Box::new(scan(TableId(2), 2)),
				kind: JoinKind::Inner,
				left_keys: vec![ColumnOrdinal(0)],
				right_keys: vec![ColumnOrdinal(0)],
				match_filter: None,
				null_safe_keys: false,
				strategy: JoinStrategy::Broadcast,
				output_schema: Arc::new(Schema::new(vec![
					Field::new("id", DataType::Int64, false),
					Field::new("id", DataType::Int64, false),
				])),
			},
			inputs: vec![
				TaskInputBinding::Scan {
					share: Some(crate::distributed::task::ScanShare {
						worker_index: 0,
						worker_count: 2,
					}),
					runtime_filter: None,
				},
				TaskInputBinding::ShuffleConsumer {
					exchange_id: ExchangeId::new(0),
					producer_stage_id: StageId::new(0),
					partition_id: PartitionId::new(0),
					producer_partitions: vec![ShufflePartitionRef::Sealed(ProducerPartitionRef {
						address: PartitionAddress {
							query_id: QueryId::from_u128(1),
							exchange_id: ExchangeId::new(0),
							producer_stage_id: StageId::new(0),
							producer_task_id: TaskId::new(0),
							attempt_id: AttemptId::first(),
							partition_id: PartitionId::new(0),
						},
						worker_id: WorkerId::from_u128(1),
						endpoint: WorkerEndpoint::new("127.0.0.1:0"),
						size_bytes: ByteCount::new(8),
						digest: ArrowIpcDigest::new([0; 32]),
					})],
				},
			],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(query_budget),
			trace: None,
		};

		let err = validate_broadcast_caps(&spec).expect_err("replicated cap must fail");

		assert!(matches!(
			err,
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::BudgetExhausted {
					dimension: BudgetDimension::BroadcastReplication,
					requested,
					available,
				},
				..
			}) if requested == ByteCount::new(16) && available == ByteCount::new(10)
		));
	}

	#[tokio::test]
	async fn worker_sends_task_failed_when_shuffle_publish_budget_exhausted() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4]))],
		)
		.expect("batch");
		let mut budget = QueryBudget::test_default();
		budget.shuffle_bytes_published_per_task = ByteCount::new(1);
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let bind_listener = tokio::net::TcpListener::bind;
		let listener = bind_listener("127.0.0.1:0").await.expect("bind listener");
		let endpoint =
			WorkerEndpoint::new(listener.local_addr().expect("listener addr").to_string());
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan { table_data: batch }),
			memory.clone(),
			Arc::new(InMemoryPartitionStore::with_budget(budget)),
			WorkerId::from_u128(7),
			endpoint.clone(),
		));
		let spec = TaskSpec {
			identity: TaskIdentity::new(
				QueryId::from_u128(7),
				StageId::new(0),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::ShuffleProducer {
				exchange_id: ExchangeId::new(1),
				partition_count: PartitionCount::new(1),
				partition_key: BoundExprProgram::empty(),
				publish_mode: crate::distributed::task::ShufflePublishMode::Live,
				runtime_filter_probe_target: None,
			},
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let worker_handle = tokio::spawn(async move {
			let (server_stream, _) = listener.accept().await.expect("accept worker connection");
			worker.handle_connection(server_stream).await
		});
		let client = tokio::net::TcpStream::connect(endpoint.as_str())
			.await
			.expect("connect worker");

		let err = ToronCoordinator::new(memory)
			.execute_task_on_worker_with_completion(client, spec)
			.await
			.expect_err("publish budget exhaustion must surface as TaskFailed");

		assert!(matches!(
			err,
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::BudgetExhausted {
					dimension: BudgetDimension::ShuffleBytes,
					..
				},
				..
			})
		));
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn worker_task_success_emits_started_and_completed_audit() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch =
			RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))])
				.expect("batch");
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let (tx, mut rx) = mpsc::channel(8);
		let metrics = Arc::new(ToronAuditMetrics::default());
		let worker = Arc::new(
			ToronWorker::with_partition_store_and_endpoint(
				Arc::new(InMemoryStorageScan { table_data: batch }),
				memory.clone(),
				Arc::new(InMemoryPartitionStore::new()),
				WorkerId::from_u128(7),
				WorkerEndpoint::new("127.0.0.1:0"),
			)
			.with_audit_emitter(ToronAuditEmitter::Enabled {
				tx,
				metrics,
				fail_closed: false,
				ack_timeout: Duration::from_millis(500),
			}),
		);
		let identity = TaskIdentity::new(
			QueryId::from_u128(78),
			StageId::new(1),
			TaskId::new(2),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		let (rows, output) = ToronCoordinator::new(memory)
			.execute_task_on_worker_with_completion(client, spec)
			.await
			.expect("task succeeds");

		assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
		assert!(matches!(output, TaskCompletionOutput::FinalResult { .. }));
		let started = tokio::time::timeout(Duration::from_secs(1), rx.recv())
			.await
			.expect("started audit timeout")
			.expect("started audit");
		let completed = tokio::time::timeout(Duration::from_secs(1), rx.recv())
			.await
			.expect("completed audit timeout")
			.expect("completed audit");
		assert_eq!(started.operation(), ToronAuditOperation::WorkerTaskStarted);
		assert_eq!(started.event_class(), ToronAuditEventClass::TaskLifecycle);
		assert_eq!(
			completed.operation(),
			ToronAuditOperation::WorkerTaskCompleted
		);
		assert_eq!(completed.event_class(), ToronAuditEventClass::TaskLifecycle);

		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn worker_task_failure_emits_failed_with_bounded_error_class() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4]))],
		)
		.expect("batch");
		let mut budget = QueryBudget::test_default();
		budget.shuffle_bytes_published_per_task = ByteCount::new(1);
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let (tx, mut rx) = mpsc::channel(8);
		let metrics = Arc::new(ToronAuditMetrics::default());
		let worker = Arc::new(
			ToronWorker::with_partition_store_and_endpoint(
				Arc::new(InMemoryStorageScan { table_data: batch }),
				memory.clone(),
				Arc::new(InMemoryPartitionStore::with_budget(budget)),
				WorkerId::from_u128(7),
				WorkerEndpoint::new("127.0.0.1:0"),
			)
			.with_audit_emitter(ToronAuditEmitter::Enabled {
				tx,
				metrics,
				fail_closed: false,
				ack_timeout: Duration::from_millis(500),
			}),
		);
		let identity = TaskIdentity::new(
			QueryId::from_u128(80),
			StageId::new(1),
			TaskId::new(2),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::ShuffleProducer {
				exchange_id: ExchangeId::new(1),
				partition_count: PartitionCount::new(1),
				partition_key: BoundExprProgram::empty(),
				publish_mode: crate::distributed::task::ShufflePublishMode::Live,
				runtime_filter_probe_target: None,
			},
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		let err = ToronCoordinator::new(memory)
			.execute_task_on_worker_with_completion(client, spec)
			.await
			.expect_err("publish budget exhaustion must fail task");

		assert!(matches!(
			err,
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::BudgetExhausted {
					dimension: BudgetDimension::ShuffleBytes,
					..
				},
				..
			})
		));
		let started = tokio::time::timeout(Duration::from_secs(1), rx.recv())
			.await
			.expect("started audit timeout")
			.expect("started audit");
		let failed = tokio::time::timeout(Duration::from_secs(1), rx.recv())
			.await
			.expect("failed audit timeout")
			.expect("failed audit");
		assert_eq!(started.operation(), ToronAuditOperation::WorkerTaskStarted);
		assert_eq!(failed.operation(), ToronAuditOperation::WorkerTaskFailed);
		assert_eq!(failed.error_class_for_test(), Some("budget_exhausted"));
		assert!(rx.try_recv().is_err());

		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn worker_audit_queue_full_records_drop_without_failing_task() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
			.expect("batch");
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let (tx, _rx) = mpsc::channel(1);
		tx.try_send(crate::audit::ToronAuditCommand::fire_and_forget(
			ToronAuditEvent::lifecycle_startup(),
		))
		.expect("fill audit queue");
		let metrics = Arc::new(ToronAuditMetrics::default());
		let worker = Arc::new(
			ToronWorker::with_partition_store_and_endpoint(
				Arc::new(InMemoryStorageScan { table_data: batch }),
				memory.clone(),
				Arc::new(InMemoryPartitionStore::new()),
				WorkerId::from_u128(7),
				WorkerEndpoint::new("127.0.0.1:0"),
			)
			.with_audit_emitter(ToronAuditEmitter::Enabled {
				tx,
				metrics: Arc::clone(&metrics),
				fail_closed: false,
				ack_timeout: Duration::from_millis(500),
			}),
		);
		let identity = TaskIdentity::new(
			QueryId::from_u128(79),
			StageId::new(1),
			TaskId::new(2),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		let (rows, _output) = ToronCoordinator::new(memory)
			.execute_task_on_worker_with_completion(client, spec)
			.await
			.expect("audit queue full must not fail task");

		assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
		assert!(
			metrics.dropped_count(
				ToronAuditEventClass::TaskLifecycle,
				ToronAuditDropReason::QueueFull
			) >= 1
		);
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn worker_started_audit_failure_prevents_task_execution() {
		let scan_started = Arc::new(AtomicBool::new(false));
		let scan_notify = Arc::new(Notify::new());
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let (tx, _rx) = mpsc::channel(1);
		tx.try_send(crate::audit::ToronAuditCommand::fire_and_forget(
			ToronAuditEvent::lifecycle_startup(),
		))
		.expect("fill audit queue");
		let metrics = Arc::new(ToronAuditMetrics::default());
		let worker = Arc::new(
			ToronWorker::with_partition_store_and_endpoint(
				Arc::new(BlockingStorageScan {
					started: Arc::clone(&scan_started),
					notify: Arc::clone(&scan_notify),
				}),
				memory.clone(),
				Arc::new(InMemoryPartitionStore::new()),
				WorkerId::from_u128(7),
				WorkerEndpoint::new("127.0.0.1:0"),
			)
			.with_audit_emitter(ToronAuditEmitter::Enabled {
				tx,
				metrics,
				fail_closed: true,
				ack_timeout: Duration::from_millis(50),
			}),
		);
		let identity = TaskIdentity::new(
			QueryId::from_u128(83),
			StageId::new(1),
			TaskId::new(2),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (mut client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		send_payload(
			&mut client,
			MessageKind::StartTask,
			EnvelopeIdentity::task(identity),
			None,
			&StartTaskPayload { spec },
		)
		.await
		.expect("send start task");
		let failed = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read audit unavailable failure");
		assert_eq!(failed.kind, MessageKind::TaskFailed);
		let payload: TaskFailedPayload =
			decode_payload(&failed.payload).expect("decode task failed");
		assert!(matches!(
			payload.kind,
			TaskFailureKind::TaskFailed { ref reason, retryable }
				if reason == "audit_unavailable" && retryable
		));
		assert!(
			!scan_started.load(Ordering::SeqCst),
			"task executed despite missing required started audit"
		);

		drop(client);
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn worker_audit_disabled_is_noop() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64]))])
			.expect("batch");
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan { table_data: batch }),
			memory.clone(),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(7),
			WorkerEndpoint::new("127.0.0.1:0"),
		));
		assert!(matches!(&worker.audit, ToronAuditEmitter::Disabled));
		let identity = TaskIdentity::new(
			QueryId::from_u128(81),
			StageId::new(1),
			TaskId::new(2),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		let (rows, _output) = ToronCoordinator::new(memory)
			.execute_task_on_worker_with_completion(client, spec)
			.await
			.expect("disabled audit is a no-op");

		assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn cancel_task_before_registration_tombstones_and_prevents_execution() {
		assert_cancel_before_start_emits_cancelled_without_started().await;
	}

	#[tokio::test]
	async fn worker_task_cancelled_before_start_emits_cancelled_without_started() {
		assert_cancel_before_start_emits_cancelled_without_started().await;
	}

	async fn assert_cancel_before_start_emits_cancelled_without_started() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch =
			RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))])
				.expect("batch");
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let (tx, mut rx) = mpsc::channel(8);
		let metrics = Arc::new(ToronAuditMetrics::default());
		let worker = Arc::new(
			ToronWorker::with_partition_store_and_endpoint(
				Arc::new(InMemoryStorageScan { table_data: batch }),
				memory.clone(),
				Arc::new(InMemoryPartitionStore::new()),
				WorkerId::from_u128(7),
				WorkerEndpoint::new("127.0.0.1:0"),
			)
			.with_audit_emitter(ToronAuditEmitter::Enabled {
				tx,
				metrics,
				fail_closed: false,
				ack_timeout: Duration::from_millis(500),
			}),
		);
		let identity = TaskIdentity::new(
			QueryId::from_u128(77),
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (mut client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		send_payload(
			&mut client,
			MessageKind::CancelTask,
			EnvelopeIdentity::task(identity),
			None,
			&CancelTaskPayload { identity },
		)
		.await
		.expect("send cancel task");
		let cancelled = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read cancellation ack");
		assert_eq!(cancelled.kind, MessageKind::TaskCancelled);

		send_payload(
			&mut client,
			MessageKind::StartTask,
			EnvelopeIdentity::task(identity),
			None,
			&StartTaskPayload { spec },
		)
		.await
		.expect("send start task");
		let failed = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read pre-cancel failure");
		assert_eq!(failed.kind, MessageKind::TaskFailed);
		let payload: TaskFailedPayload =
			decode_payload(&failed.payload).expect("decode task failed");
		assert!(matches!(payload.kind, TaskFailureKind::Cancelled));
		let cancelled_audit = tokio::time::timeout(Duration::from_secs(1), rx.recv())
			.await
			.expect("cancelled audit timeout")
			.expect("cancelled audit");
		assert_eq!(
			cancelled_audit.operation(),
			ToronAuditOperation::WorkerTaskCancelled
		);
		assert!(rx.try_recv().is_err());

		drop(client);
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn worker_task_cancelled_during_execution_emits_single_cancelled_terminal_event() {
		let scan_started = Arc::new(AtomicBool::new(false));
		let scan_notify = Arc::new(Notify::new());
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let (tx, mut rx) = mpsc::channel(8);
		let metrics = Arc::new(ToronAuditMetrics::default());
		let worker = Arc::new(
			ToronWorker::with_partition_store_and_endpoint(
				Arc::new(BlockingStorageScan {
					started: Arc::clone(&scan_started),
					notify: Arc::clone(&scan_notify),
				}),
				memory.clone(),
				Arc::new(InMemoryPartitionStore::new()),
				WorkerId::from_u128(7),
				WorkerEndpoint::new("127.0.0.1:0"),
			)
			.with_audit_emitter(ToronAuditEmitter::Enabled {
				tx,
				metrics,
				fail_closed: false,
				ack_timeout: Duration::from_millis(500),
			}),
		);
		let identity = TaskIdentity::new(
			QueryId::from_u128(82),
			StageId::new(1),
			TaskId::new(2),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (mut task_client, task_server) = test_duplex(1024 * 1024);
		let (cancel_client, cancel_server) = test_duplex(1024 * 1024);
		let task_worker = Arc::clone(&worker);
		let task_handle =
			tokio::spawn(async move { task_worker.handle_connection(task_server).await });
		let cancel_worker = Arc::clone(&worker);
		let cancel_handle =
			tokio::spawn(async move { cancel_worker.handle_connection(cancel_server).await });

		send_payload(
			&mut task_client,
			MessageKind::StartTask,
			EnvelopeIdentity::task(identity),
			None,
			&StartTaskPayload { spec },
		)
		.await
		.expect("send start task");
		let started = read_envelope(&mut task_client, memory.as_ref())
			.await
			.expect("read task started");
		assert_eq!(started.kind, MessageKind::TaskStarted);
		tokio::time::timeout(Duration::from_secs(1), async {
			loop {
				if scan_started.load(Ordering::SeqCst) {
					break;
				}
				scan_notify.notified().await;
			}
		})
		.await
		.expect("storage scan started");

		ToronCoordinator::new(memory.clone())
			.cancel_task_on_worker(cancel_client, identity)
			.await
			.expect("cancel task");
		let failed = read_envelope(&mut task_client, memory.as_ref())
			.await
			.expect("read cancelled task failure");
		assert_eq!(failed.kind, MessageKind::TaskFailed);
		let payload: TaskFailedPayload =
			decode_payload(&failed.payload).expect("decode task failed");
		assert!(matches!(payload.kind, TaskFailureKind::Cancelled));

		let started_audit = tokio::time::timeout(Duration::from_secs(1), rx.recv())
			.await
			.expect("started audit timeout")
			.expect("started audit");
		let cancelled_audit = tokio::time::timeout(Duration::from_secs(1), rx.recv())
			.await
			.expect("cancelled audit timeout")
			.expect("cancelled audit");
		assert_eq!(
			started_audit.operation(),
			ToronAuditOperation::WorkerTaskStarted
		);
		assert_eq!(
			cancelled_audit.operation(),
			ToronAuditOperation::WorkerTaskCancelled
		);
		assert!(rx.try_recv().is_err());

		drop(task_client);
		task_handle
			.await
			.expect("task worker")
			.expect("task worker ok");
		cancel_handle
			.await
			.expect("cancel worker")
			.expect("cancel worker ok");
	}

	struct BlockingStorageScan {
		started: Arc<AtomicBool>,
		notify: Arc<Notify>,
	}

	struct CancelledStorageScan;

	#[async_trait::async_trait]
	impl StorageScan for CancelledStorageScan {
		async fn scan(&self, _request: ScanRequest) -> Result<ScanStream, StorageError> {
			Err(StorageError::Cancelled)
		}
	}

	/// ADR 628 B0: a managed store holding `query_id`'s published partition, then retired with a
	/// receipt (Success), behind a worker; and a writer for later attempts.
	fn retired_store_worker(
		query_id: QueryId,
	) -> (
		Arc<InMemoryPartitionStore>,
		Arc<ToronWorker>,
		Arc<MemoryManager>,
	) {
		use crate::distributed::namespace_lifecycle::QueryTerminalCause;
		let store = Arc::new(
			InMemoryPartitionStore::managed(QueryBudget::test_default(), DEFAULT_WORKER_LOST_AFTER)
				.expect("managed store"),
		);
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(CancelledStorageScan),
			Arc::clone(&memory),
			store.clone(),
			WorkerId::from_u128(628),
			WorkerEndpoint::new("local"),
		));
		assert_eq!(
			store.issue_or_renew_query_lease(query_id),
			LeaseRenewal::Applied
		);
		lease_test_write(&store, query_id, 0).expect("publish under a live lease");
		store.retire_query(query_id, QueryTerminalCause::Success);
		(store, worker, memory)
	}

	fn lease_test_write(
		store: &InMemoryPartitionStore,
		query_id: QueryId,
		attempt: u32,
	) -> Result<
		crate::distributed::task::PartitionManifest,
		crate::distributed::partition_store::PartitionStoreError,
	> {
		use crate::distributed::partition_store::PartitionPayload;
		use crate::distributed::task::{
			ArrowIpcDigest, PartitionAddress, PartitionBackend, PartitionManifest, RowCount,
		};
		let address = PartitionAddress {
			query_id,
			exchange_id: crate::distributed::identity::ExchangeId::new(0),
			producer_stage_id: StageId::new(0),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::new(attempt),
			partition_id: crate::distributed::identity::PartitionId::new(0),
		};
		let bytes = vec![1, 2, 3];
		let digest = ArrowIpcDigest::new(wendelon::hash::blake3::digest(&bytes));
		let payload = PartitionPayload::new(address, bytes, RowCount::new(1), digest);
		let manifest = PartitionManifest {
			query_id,
			stage_id: address.producer_stage_id,
			task_id: address.producer_task_id,
			attempt_id: address.attempt_id,
			exchange_id: address.exchange_id,
			producer_worker_id: WorkerId::from_u128(628),
			producer_endpoint: WorkerEndpoint::new("local"),
			partitions: vec![payload.entry()],
			runtime_filter_fragment: None,
			backend: PartitionBackend::InMemory,
		};
		store.publish(manifest, vec![payload])
	}

	fn ignored(result: Result<(), QueryError>) -> Option<LeaseIgnored> {
		match result {
			Err(QueryError::Runtime(RuntimeError::QueryLeaseIgnored { reason, .. })) => {
				Some(reason)
			}
			_ => None,
		}
	}

	/// ADR 628 B0 (replaces the Stage A pin
	/// `adr628_a_renewal_after_retirement_is_acked_without_being_applied`): a renewal for a retired,
	/// receipt-held query is answered `Ignored { ReceiptHeld }` and surfaces as `QueryLeaseIgnored`;
	/// the store is unchanged and a later write is still `QueryLeaseMissing`.
	#[tokio::test]
	async fn a_renewal_after_retirement_is_ignored_over_the_wire() {
		use crate::distributed::namespace_lifecycle::QueryTerminalCause;
		use crate::distributed::partition_store::PartitionStoreError;
		let query_id = QueryId::from_u128(628);
		let (store, worker, memory) = retired_store_worker(query_id);
		let (client, server) = test_duplex(1024 * 1024);
		let served = tokio::spawn(async move { worker.handle_connection(server).await });
		let result = ToronCoordinator::new(memory)
			.issue_or_renew_query_lease_on_worker(client, query_id)
			.await;
		assert_eq!(
			ignored(result),
			Some(LeaseIgnored::ReceiptHeld {
				cause: QueryTerminalCause::Success
			})
		);
		served.await.expect("worker task").expect("worker ok");
		let after = store.lifecycle_snapshot();
		assert_eq!((after.active_leases, after.receipts), (0, 1));
		assert!(matches!(
			lease_test_write(&store, query_id, 1),
			Err(PartitionStoreError::QueryLeaseMissing { query_id: id }) if id == query_id
		));
	}

	/// ADR 628 B0: the lease outcome crosses the real transports: `Applied` and `Ignored` over QUIC
	/// and over TCP.
	#[tokio::test]
	async fn lease_outcomes_cross_quic_and_tcp() {
		use crate::distributed::namespace_lifecycle::QueryTerminalCause;
		use crate::server::transport::{QuicTransport, TcpTransport};
		let retired = QueryId::from_u128(631);
		let fresh = QueryId::from_u128(632);
		for transport_name in ["quic", "tcp"] {
			for query_id in [retired, fresh] {
				let (store, worker, memory) = retired_store_worker(retired);
				let result = if transport_name == "quic" {
					let endpoint = QuicEndpoint::bind_loopback("127.0.0.1:0".parse().unwrap())
						.expect("bind QUIC worker");
					let address = endpoint.local_addr().expect("worker address");
					let served = tokio::spawn(spawn_one_quic_worker(endpoint.clone(), worker));
					let stream = QuicTransport::new()
						.expect("QUIC transport")
						.connect(address.to_string().as_str())
						.await
						.expect("connect worker");
					let result = ToronCoordinator::new(memory)
						.issue_or_renew_query_lease_on_worker(stream, query_id)
						.await;
					served.await.expect("worker task").expect("worker ok");
					endpoint.close();
					result
				} else {
					let bind_listener = tokio::net::TcpListener::bind;
					let listener = bind_listener("127.0.0.1:0").await.expect("bind listener");
					let address = listener.local_addr().expect("listener addr");
					let served = tokio::spawn(async move {
						let (stream, _) = listener.accept().await.expect("accept");
						worker.handle_connection(stream).await
					});
					let stream = TcpTransport::new()
						.connect(address.to_string().as_str())
						.await
						.expect("connect worker");
					let result = ToronCoordinator::new(memory)
						.issue_or_renew_query_lease_on_worker(stream, query_id)
						.await;
					served.await.expect("worker task").expect("worker ok");
					result
				};
				if query_id == retired {
					assert_eq!(
						ignored(result),
						Some(LeaseIgnored::ReceiptHeld {
							cause: QueryTerminalCause::Success
						}),
						"{transport_name}"
					);
				} else {
					assert!(result.is_ok(), "{transport_name}: {result:?}");
					assert_eq!(
						store.lifecycle_snapshot().active_leases,
						1,
						"{transport_name}"
					);
				}
			}
		}
	}

	/// ADR 628 B0: a client stream whose shutdown stalls forever or fails.
	struct ShutdownMisbehaves<S> {
		inner: S,
		fail: bool,
	}

	impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for ShutdownMisbehaves<S> {
		fn poll_read(
			mut self: std::pin::Pin<&mut Self>,
			cx: &mut std::task::Context<'_>,
			buf: &mut tokio::io::ReadBuf<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
		}
	}

	impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for ShutdownMisbehaves<S> {
		fn poll_write(
			mut self: std::pin::Pin<&mut Self>,
			cx: &mut std::task::Context<'_>,
			buf: &[u8],
		) -> std::task::Poll<std::io::Result<usize>> {
			std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
		}

		fn poll_flush(
			mut self: std::pin::Pin<&mut Self>,
			cx: &mut std::task::Context<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			std::pin::Pin::new(&mut self.inner).poll_flush(cx)
		}

		fn poll_shutdown(
			self: std::pin::Pin<&mut Self>,
			_cx: &mut std::task::Context<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			if self.fail {
				std::task::Poll::Ready(Err(std::io::Error::new(
					std::io::ErrorKind::BrokenPipe,
					"injected shutdown failure",
				)))
			} else {
				std::task::Poll::Pending
			}
		}
	}

	/// ADR 628 B0: a valid `Ignored` is returned at the reply, typed, whether the close would stall
	/// or fail; `Applied` still requires the whole exchange (a stalled close holds it, a failing
	/// close fails it).
	#[tokio::test]
	async fn an_ignored_renewal_returns_at_the_reply_despite_a_misbehaving_close() {
		use crate::distributed::namespace_lifecycle::QueryTerminalCause;
		let retired = QueryId::from_u128(650);
		let fresh = QueryId::from_u128(651);
		for fail in [false, true] {
			let (_store, worker, memory) = retired_store_worker(retired);
			let (client, server) = test_duplex(1024 * 1024);
			tokio::spawn(async move { worker.handle_connection(server).await });
			let result = tokio::time::timeout(
				Duration::from_secs(2),
				ToronCoordinator::new(memory).issue_or_renew_query_lease_on_worker(
					ShutdownMisbehaves {
						inner: client,
						fail,
					},
					retired,
				),
			)
			.await
			.expect("Ignored must not wait for the close");
			assert_eq!(
				ignored(result),
				Some(LeaseIgnored::ReceiptHeld {
					cause: QueryTerminalCause::Success
				}),
				"fail={fail}"
			);

			let (_store, worker, memory) = retired_store_worker(retired);
			let (client, server) = test_duplex(1024 * 1024);
			tokio::spawn(async move { worker.handle_connection(server).await });
			let applied = tokio::time::timeout(
				Duration::from_millis(300),
				ToronCoordinator::new(memory).issue_or_renew_query_lease_on_worker(
					ShutdownMisbehaves {
						inner: client,
						fail,
					},
					fresh,
				),
			)
			.await;
			if fail {
				assert!(
					matches!(applied, Ok(Err(QueryError::Io(_)))),
					"a failing close fails an Applied exchange: {applied:?}"
				);
			} else {
				assert!(
					applied.is_err(),
					"a stalled close holds an Applied exchange"
				);
			}
		}
	}

	/// ADR 628 B0: a version-2 `QueryLease` is rejected at the envelope, before the lifecycle is
	/// touched.
	#[tokio::test]
	async fn a_version_two_lease_is_rejected_before_any_mutation() {
		let query_id = QueryId::from_u128(633);
		let (store, worker, _memory) = retired_store_worker(QueryId::from_u128(634));
		let (mut client, server) = test_duplex(1024 * 1024);
		let served = tokio::spawn(async move { worker.handle_connection(server).await });
		let mut envelope = WireEnvelope::try_new(
			MessageKind::QueryLease,
			EnvelopeIdentity::query(query_id),
			None,
			None,
			encode_payload(&QueryLeasePayload {
				query_id,
				lease_term_millis: store.query_lease_term_millis(),
			}),
		)
		.expect("envelope");
		envelope.protocol_version = ProtocolVersion::new(2);
		send_envelope(&mut client, &envelope)
			.await
			.expect("send v2 lease");
		let outcome = served.await.expect("worker task");
		assert!(
			matches!(
				outcome,
				Err(QueryError::Runtime(RuntimeError::ProtocolMismatch { .. }))
			),
			"{outcome:?}"
		);
		assert_eq!(store.lifecycle_snapshot().active_leases, 0);
	}

	/// ADR 628 B0: a scripted worker answering one renewal with an arbitrary reply envelope.
	async fn renewal_against_reply(
		reply: impl FnOnce(QueryLeasePayload) -> WireEnvelope + Send + 'static,
	) -> Result<(), QueryError> {
		let (client, mut server) = test_duplex(1024 * 1024);
		let memory = Arc::new(MemoryManager::new(1, 1024 * 1024));
		tokio::spawn(async move {
			let memory = MemoryManager::new(1, 1024 * 1024);
			let lease = read_envelope(&mut server, &memory).await.expect("lease");
			let payload: QueryLeasePayload = decode_payload(&lease.payload).expect("lease payload");
			send_envelope(&mut server, &reply(payload))
				.await
				.expect("reply");
			let _ = read_envelope(&mut server, &memory).await;
		});
		ToronCoordinator::new(memory)
			.issue_or_renew_query_lease_on_worker(client, QueryId::from_u128(640))
			.await
	}

	fn lease_reply(identity: EnvelopeIdentity, payload: Vec<u8>) -> WireEnvelope {
		WireEnvelope::try_new(
			MessageKind::QueryLeaseAccepted,
			identity,
			None,
			None,
			payload,
		)
		.expect("reply envelope")
	}

	/// ADR 628 B0: a reply for another envelope identity or query, an `Applied` with another term,
	/// or an unknown outcome is a protocol error, never a renewal.
	#[tokio::test]
	async fn malformed_lease_replies_are_rejected() {
		let applied = |payload: QueryLeasePayload| QueryLeaseAcceptedPayload {
			query_id: payload.query_id,
			outcome: QueryLeaseOutcome::Applied {
				term_ms: payload.lease_term_millis,
			},
		};
		assert!(
			renewal_against_reply(move |p| lease_reply(
				EnvelopeIdentity::query(p.query_id),
				encode_payload(&applied(p))
			))
			.await
			.is_ok(),
			"the well-formed reply is a renewal"
		);
		let wrong_identity = renewal_against_reply(move |p| {
			lease_reply(
				EnvelopeIdentity::query(QueryId::from_u128(9)),
				encode_payload(&applied(p)),
			)
		})
		.await;
		assert!(
			matches!(wrong_identity, Err(QueryError::UnexpectedMessage { .. })),
			"{wrong_identity:?}"
		);
		let wrong_query = renewal_against_reply(move |p| {
			let mut reply = applied(p);
			reply.query_id = QueryId::from_u128(9);
			lease_reply(EnvelopeIdentity::query(p.query_id), encode_payload(&reply))
		})
		.await;
		assert!(
			matches!(wrong_query, Err(QueryError::UnexpectedMessage { .. })),
			"{wrong_query:?}"
		);
		let wrong_term = renewal_against_reply(move |p| {
			let reply = QueryLeaseAcceptedPayload {
				query_id: p.query_id,
				outcome: QueryLeaseOutcome::Applied {
					term_ms: p.lease_term_millis + 1,
				},
			};
			lease_reply(EnvelopeIdentity::query(p.query_id), encode_payload(&reply))
		})
		.await;
		assert!(
			matches!(wrong_term, Err(QueryError::UnexpectedMessage { .. })),
			"{wrong_term:?}"
		);
		let unknown_outcome = renewal_against_reply(move |p| {
			let reply = QueryLeaseAcceptedPayload {
				query_id: p.query_id,
				outcome: QueryLeaseOutcome::Applied { term_ms: 0 },
			};
			let mut bytes = encode_payload(&reply);
			// postcard: the outcome discriminant precedes the one-byte varint term 0.
			let discriminant = bytes.len() - 2;
			bytes[discriminant] = 7;
			lease_reply(EnvelopeIdentity::query(p.query_id), bytes)
		})
		.await;
		assert!(
			matches!(unknown_outcome, Err(QueryError::Wire(_))),
			"{unknown_outcome:?}"
		);
	}

	/// ADR 628 B0: a worker that answers the dispatch's issuance with `Ignored { reason }` and then
	/// records whether a `StartTask` ever arrives.
	struct IgnoringWorkerTransport {
		reason: LeaseIgnored,
		saw_start: Arc<std::sync::atomic::AtomicBool>,
		dials: Arc<std::sync::atomic::AtomicUsize>,
		served: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
	}

	#[async_trait::async_trait]
	impl ToronTransport for IgnoringWorkerTransport {
		async fn connect(
			&self,
			_address: &str,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			self.dials.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			let (client, mut server) = test_duplex(1024 * 1024);
			let (reason, saw_start) = (self.reason, self.saw_start.clone());
			let handle = tokio::spawn(async move {
				let memory = MemoryManager::new(1, 1024 * 1024);
				let lease = read_envelope(&mut server, &memory).await.expect("lease");
				let payload: QueryLeasePayload =
					decode_payload(&lease.payload).expect("lease payload");
				send_payload(
					&mut server,
					MessageKind::QueryLeaseAccepted,
					EnvelopeIdentity::query(payload.query_id),
					None,
					&QueryLeaseAcceptedPayload {
						query_id: payload.query_id,
						outcome: QueryLeaseOutcome::Ignored { reason },
					},
				)
				.await
				.expect("ignored reply");
				if let Ok(next) = read_envelope(&mut server, &memory).await {
					if next.kind == MessageKind::StartTask {
						saw_start.store(true, std::sync::atomic::Ordering::SeqCst);
					}
				}
			});
			self.served.lock().expect("served").push(handle);
			Ok(Box::new(client))
		}
	}

	/// ADR 628 B0: an ignored issuance sends NO `StartTask` and is not retried as a fresh issuance.
	/// Scheduler-only callers (no `ActiveQueryHandle`) get the non-retryable kind alone
	/// (`QueryLeaseExpired` for `Expired`, `QueryLeaseMissing` otherwise); on the coordinator path
	/// the handle's lease is also failed, naming the worker.
	#[tokio::test]
	async fn an_ignored_issuance_sends_no_start_task_and_fails_the_dispatch() {
		use crate::distributed::namespace_lifecycle::QueryTerminalCause;
		let cases = [
			(LeaseIgnored::Expired, TaskFailureKind::QueryLeaseExpired),
			(
				LeaseIgnored::Retiring {
					cause: QueryTerminalCause::Abandoned,
				},
				TaskFailureKind::QueryLeaseMissing,
			),
			(
				LeaseIgnored::ReceiptHeld {
					cause: QueryTerminalCause::Success,
				},
				TaskFailureKind::QueryLeaseMissing,
			),
		];
		for with_handle in [false, true] {
			for (reason, expected) in cases.clone() {
				let transport = Arc::new(IgnoringWorkerTransport {
					reason,
					saw_start: Arc::default(),
					dials: Arc::default(),
					served: Arc::default(),
				});
				let registry = crate::distributed::cancellation::ActiveQueryRegistry::new();
				let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
				let handle = guard.handle();
				let mut dispatcher = NetworkTaskDispatcher::new(
					Arc::new(MemoryManager::new(4, 1024 * 1024)),
					transport.clone(),
				);
				if with_handle {
					dispatcher = dispatcher.with_active_query(Some(handle.clone()));
				}
				let worker = adr628_worker();
				let outcome = dispatcher
					.dispatch(&worker, &final_result_task_spec(41))
					.await;
				assert!(
					matches!(&outcome, DispatchOutcome::Failed(kind) if *kind == expected),
					"{reason:?}: {outcome:?}"
				);
				for served in transport.served.lock().expect("served").drain(..) {
					served.await.expect("scripted worker");
				}
				assert!(
					!transport
						.saw_start
						.load(std::sync::atomic::Ordering::SeqCst),
					"{reason:?}"
				);
				assert_eq!(
					transport.dials.load(std::sync::atomic::Ordering::SeqCst),
					1,
					"{reason:?}"
				);
				let failed = handle.lease_failure_worker();
				if with_handle {
					assert_eq!(failed, Some(worker.worker_id), "{reason:?}");
				} else {
					assert_eq!(failed, None, "{reason:?}");
				}
				handle.mark_terminal();
			}
		}
	}

	/// ADR 628 Stage A: a worker that grants the dispatch's query lease and accepts `StartTask`,
	/// then holds the stream open and never answers, so the dispatch stays in flight. `started` is
	/// notified once `StartTask` has been read.
	struct HoldingWorkerTransport {
		started: Arc<Notify>,
	}

	#[async_trait::async_trait]
	impl ToronTransport for HoldingWorkerTransport {
		async fn connect(
			&self,
			_address: &str,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			let (client, mut server) = test_duplex(1024 * 1024);
			let started = Arc::clone(&self.started);
			tokio::spawn(async move {
				let memory = MemoryManager::new(1, 1024 * 1024);
				let lease = read_envelope(&mut server, &memory).await.expect("lease");
				assert_eq!(lease.kind, MessageKind::QueryLease);
				let payload: QueryLeasePayload =
					decode_payload(&lease.payload).expect("lease payload");
				send_payload(
					&mut server,
					MessageKind::QueryLeaseAccepted,
					EnvelopeIdentity::query(payload.query_id),
					None,
					&QueryLeaseAcceptedPayload {
						query_id: payload.query_id,
						outcome: QueryLeaseOutcome::Applied {
							term_ms: payload.lease_term_millis,
						},
					},
				)
				.await
				.expect("lease accepted");
				let start = read_envelope(&mut server, &memory).await.expect("start");
				assert_eq!(start.kind, MessageKind::StartTask);
				started.notify_one();
				std::future::pending::<()>().await;
				drop(server);
			});
			Ok(Box::new(client))
		}
	}

	fn adr628_worker() -> crate::distributed::worker_registry::WorkerEntry {
		use crate::distributed::identity::LeaseEpoch;
		use crate::distributed::worker_registry::{
			ActiveTaskCount, SimdLaneCount, UnixMillis, WorkerCapabilities, WorkerEntry,
			WorkerLease, WorkerResourceState, WorkerStatus,
		};
		WorkerEntry {
			worker_id: WorkerId::from_u128(17),
			endpoint: WorkerEndpoint::new("scripted://holding-worker"),
			lease: WorkerLease {
				last_heartbeat: UnixMillis::new(0),
				epoch: LeaseEpoch::new(1),
			},
			capabilities: WorkerCapabilities {
				advertised_memory: ByteCount::new(1024 * 1024),
				simd_width: SimdLaneCount::new(1),
				spill_capacity_reserved: ByteCount::ZERO,
			},
			resources: WorkerResourceState {
				in_flight: ByteCount::ZERO,
				active_tasks: ActiveTaskCount::new(0),
			},
			status: WorkerStatus::Live,
		}
	}

	/// ADR 628 Stage A (current-behaviour pin): after a query-lease failure, a dispatch already
	/// executing (it observes the stop) surfaces `WorkerLost` naming the failed worker, even though
	/// its own worker is healthy; a dispatch issued afterwards is caught by the early check and
	/// returns `Cancelled`.
	#[tokio::test]
	async fn adr628_a_lease_failure_ends_an_inflight_dispatch_as_worker_lost_and_a_later_one_as_cancelled()
	 {
		let registry = crate::distributed::cancellation::ActiveQueryRegistry::new();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let started = Arc::new(Notify::new());
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			Arc::new(HoldingWorkerTransport {
				started: Arc::clone(&started),
			}),
		)
		.with_active_query(Some(handle.clone()));
		let worker = adr628_worker();
		let failed_worker = WorkerId::from_u128(99);
		let spec = final_result_task_spec(41);
		let inflight = {
			let dispatcher = &dispatcher;
			let worker = &worker;
			let spec = &spec;
			async move { dispatcher.dispatch(worker, spec).await }
		};
		// The lease fails only once the worker has read `StartTask`: the dispatch is in flight.
		let failure = async {
			started.notified().await;
			assert!(handle.fail_query_lease(failed_worker));
		};
		let (outcome, ()) = tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(inflight, failure)
		})
		.await
		.expect("the in-flight dispatch returns once the lease fails");
		assert!(
			matches!(&outcome, DispatchOutcome::Failed(TaskFailureKind::WorkerLost { worker_id }) if *worker_id == failed_worker),
			"{outcome:?}"
		);
		let later = dispatcher
			.dispatch(&worker, &final_result_task_spec(42))
			.await;
		assert!(
			matches!(later, DispatchOutcome::Failed(TaskFailureKind::Cancelled)),
			"{later:?}"
		);
	}

	/// ADR 628 B1.C: a scripted worker for the dispatch gates. `fail_connect` fails the dial;
	/// `silent` reads the lease request and never replies; otherwise it grants the lease, reads
	/// `StartTask`, signals `started`, waits for `go`, then sends one final batch and completes.
	/// Hooks run on the coordinator's side: in `connect` (after the dial, before the lease write),
	/// on its first read (the lease reply), and in its close. They model a cancellation, a suspend or
	/// a starved runtime landing at that point.
	struct GatedWorkerTransport {
		fail_connect: bool,
		silent: bool,
		started: Arc<Notify>,
		go: Arc<Notify>,
		dials: Arc<std::sync::atomic::AtomicUsize>,
		leases_read: Arc<std::sync::atomic::AtomicUsize>,
		connect_error: Option<Arc<dyn Fn() -> QueryError + Send + Sync>>,
		on_connect: Option<Arc<dyn Fn() + Send + Sync>>,
		on_first_read: Option<Arc<dyn Fn() + Send + Sync>>,
		on_close: Option<Arc<dyn Fn() + Send + Sync>>,
	}

	impl GatedWorkerTransport {
		fn new(fail_connect: bool, silent: bool) -> Self {
			Self {
				fail_connect,
				silent,
				started: Arc::new(Notify::new()),
				go: Arc::new(Notify::new()),
				dials: Arc::default(),
				leases_read: Arc::default(),
				connect_error: None,
				on_connect: None,
				on_first_read: None,
				on_close: None,
			}
		}
	}

	/// The coordinator's end of a scripted stream, with the transport's read and close hooks.
	struct HookedStream {
		inner: tokio::io::DuplexStream,
		on_first_read: Option<Arc<dyn Fn() + Send + Sync>>,
		on_close: Option<Arc<dyn Fn() + Send + Sync>>,
	}

	impl tokio::io::AsyncRead for HookedStream {
		fn poll_read(
			mut self: std::pin::Pin<&mut Self>,
			cx: &mut std::task::Context<'_>,
			buf: &mut tokio::io::ReadBuf<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			if let Some(hook) = self.on_first_read.take() {
				hook();
			}
			std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
		}
	}

	impl tokio::io::AsyncWrite for HookedStream {
		fn poll_write(
			mut self: std::pin::Pin<&mut Self>,
			cx: &mut std::task::Context<'_>,
			buf: &[u8],
		) -> std::task::Poll<std::io::Result<usize>> {
			std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
		}

		fn poll_flush(
			mut self: std::pin::Pin<&mut Self>,
			cx: &mut std::task::Context<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			std::pin::Pin::new(&mut self.inner).poll_flush(cx)
		}

		fn poll_shutdown(
			mut self: std::pin::Pin<&mut Self>,
			cx: &mut std::task::Context<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			if let Some(hook) = self.on_close.take() {
				hook();
			}
			std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
		}
	}

	#[async_trait::async_trait]
	impl ToronTransport for GatedWorkerTransport {
		async fn connect(
			&self,
			_address: &str,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			self.dials.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			if self.fail_connect {
				return Err(QueryError::Io(std::io::Error::new(
					std::io::ErrorKind::ConnectionRefused,
					"injected dial failure",
				)));
			}
			if let Some(error) = &self.connect_error {
				return Err(error());
			}
			let (client, mut server) = test_duplex(1024 * 1024);
			let (started, go, silent) =
				(Arc::clone(&self.started), Arc::clone(&self.go), self.silent);
			let leases_read = Arc::clone(&self.leases_read);
			tokio::spawn(async move {
				let memory = MemoryManager::new(1, 1024 * 1024);
				let Ok(lease) = read_envelope(&mut server, &memory).await else {
					return;
				};
				leases_read.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				let payload: QueryLeasePayload =
					decode_payload(&lease.payload).expect("lease payload");
				if silent {
					std::future::pending::<()>().await;
				}
				send_payload(
					&mut server,
					MessageKind::QueryLeaseAccepted,
					EnvelopeIdentity::query(payload.query_id),
					None,
					&QueryLeaseAcceptedPayload {
						query_id: payload.query_id,
						outcome: QueryLeaseOutcome::Applied {
							term_ms: payload.lease_term_millis,
						},
					},
				)
				.await
				.expect("lease accepted");
				let Ok(start) = read_envelope(&mut server, &memory).await else {
					return;
				};
				let spec: StartTaskPayload = decode_payload(&start.payload).expect("start");
				let identity = spec.spec.identity;
				started.notify_one();
				go.notified().await;
				let _ = send_payload(
					&mut server,
					MessageKind::TaskStarted,
					EnvelopeIdentity::task(identity),
					None,
					&TaskStartedPayload { identity },
				)
				.await;
				use arrow::array::Int64Array;
				use arrow::datatypes::{DataType, Field, Schema};
				let batch = RecordBatch::try_new(
					Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
					vec![Arc::new(Int64Array::from(vec![1_i64]))],
				)
				.expect("batch");
				let seq = StreamSeq::new(0);
				let _ = send_payload(
					&mut server,
					MessageKind::TaskBatch,
					EnvelopeIdentity::task(identity),
					Some(seq),
					&TaskBatchPayload {
						identity,
						stream_seq: seq,
						payload: ArrowIpcBytes::new(encode_record_batch(&batch).expect("encode")),
					},
				)
				.await;
				let _ = send_payload(
					&mut server,
					MessageKind::TaskComplete,
					EnvelopeIdentity::task(identity),
					None,
					&TaskCompletePayload {
						identity,
						output: crate::distributed::task::TaskCompletionOutput::FinalResult {
							output_digest: None,
						},
						telemetry: None,
					},
				)
				.await;
				std::future::pending::<()>().await;
			});
			if let Some(hook) = &self.on_connect {
				hook();
			}
			Ok(Box::new(HookedStream {
				inner: client,
				on_first_read: self.on_first_read.clone(),
				on_close: self.on_close.clone(),
			}))
		}
	}

	fn settable_registry() -> (
		crate::distributed::cancellation::ActiveQueryRegistry,
		Arc<crate::distributed::query_reliance::SettableClock>,
	) {
		let clock = Arc::new(crate::distributed::query_reliance::SettableClock::at(
			1_000_000_000,
		));
		let registry = crate::distributed::cancellation::ActiveQueryRegistry::new().with_reliance(
			crate::distributed::query_reliance::RelianceParams::production(Duration::from_millis(
				35_001,
			)),
			clock.clone(),
		);
		(registry, clock)
	}

	/// How a scripted worker's first attempt at a task ends early.
	#[derive(Clone)]
	enum Ending {
		/// The connection ends without a terminal message.
		Cut,
		/// The worker reports this failure.
		Reported(TaskFailureKind),
		/// The worker sends nothing more and keeps the connection.
		Holds,
	}

	/// DC-363: a scripted worker that sends task `t`'s rows `10t + 1` and `10t + 2` in two final
	/// batches and completes. The first attempt at `failing.0` ends early, after `failing.1` batches.
	struct CutWorkerTransport {
		failing: Option<(TaskId, usize, Ending)>,
		dials: Arc<std::sync::atomic::AtomicUsize>,
		/// The failing attempt starts only when this is set: the statement-wide flag, so that
		/// another task's rows are with the caller before it fails.
		others_first: Option<Arc<AtomicBool>>,
	}

	#[async_trait::async_trait]
	impl ToronTransport for CutWorkerTransport {
		async fn connect(
			&self,
			_address: &str,
		) -> Result<Box<dyn self::transport::ToronStream>, QueryError> {
			self.dials.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			let failing = self.failing.clone();
			let others_first = self.others_first.clone();
			let (client, mut server) = test_duplex(1024 * 1024);
			tokio::spawn(async move {
				let memory = MemoryManager::new(1, 1024 * 1024);
				let lease = read_envelope(&mut server, &memory).await.expect("lease");
				let payload: QueryLeasePayload =
					decode_payload(&lease.payload).expect("lease payload");
				send_payload(
					&mut server,
					MessageKind::QueryLeaseAccepted,
					EnvelopeIdentity::query(payload.query_id),
					None,
					&QueryLeaseAcceptedPayload {
						query_id: payload.query_id,
						outcome: QueryLeaseOutcome::Applied {
							term_ms: payload.lease_term_millis,
						},
					},
				)
				.await
				.expect("lease accepted");
				let start = read_envelope(&mut server, &memory).await.expect("start");
				let spec: StartTaskPayload = decode_payload(&start.payload).expect("start payload");
				let identity = spec.spec.identity;
				let failing = failing.filter(|(task, ..)| {
					*task == identity.task_id && identity.attempt_id == AttemptId::first()
				});
				if let (Some(_), Some(sent)) = (&failing, &others_first) {
					while !sent.load(Ordering::SeqCst) {
						tokio::task::yield_now().await;
					}
				}
				let base = i64::from(identity.task_id.get()) * 10;
				send_payload(
					&mut server,
					MessageKind::TaskStarted,
					EnvelopeIdentity::task(identity),
					None,
					&TaskStartedPayload { identity },
				)
				.await
				.expect("started");
				use arrow::array::Int64Array;
				use arrow::datatypes::{DataType, Field, Schema};
				for (sent, value) in [base + 1, base + 2].into_iter().enumerate() {
					if let Some((_, after, ending)) = &failing
						&& *after == sent
					{
						match ending {
							Ending::Cut => return,
							Ending::Reported(kind) => {
								send_payload(
									&mut server,
									MessageKind::TaskFailed,
									EnvelopeIdentity::task(identity),
									None,
									&TaskFailedPayload::new_worker_emitted(identity, kind.clone())
										.expect("a kind a worker reports"),
								)
								.await
								.expect("failure sent");
							}
							Ending::Holds => {}
						}
						std::future::pending::<()>().await;
					}
					let batch = RecordBatch::try_new(
						Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
						vec![Arc::new(Int64Array::from(vec![value]))],
					)
					.expect("batch");
					let seq = StreamSeq::new(sent as u64);
					send_payload(
						&mut server,
						MessageKind::TaskBatch,
						EnvelopeIdentity::task(identity),
						Some(seq),
						&TaskBatchPayload {
							identity,
							stream_seq: seq,
							payload: ArrowIpcBytes::new(
								encode_record_batch(&batch).expect("encode"),
							),
						},
					)
					.await
					.expect("batch sent");
				}
				let _ = send_payload(
					&mut server,
					MessageKind::TaskComplete,
					EnvelopeIdentity::task(identity),
					None,
					&TaskCompletePayload {
						identity,
						output: crate::distributed::task::TaskCompletionOutput::FinalResult {
							output_digest: None,
						},
						telemetry: None,
					},
				)
				.await;
				std::future::pending::<()>().await;
			});
			Ok(Box::new(client))
		}
	}

	type TwoWorkers = crate::distributed::worker_registry::StaticWorkerRegistry;

	fn two_workers() -> TwoWorkers {
		let mut other = adr628_worker();
		other.worker_id = WorkerId::from_u128(18);
		TwoWorkers::new([adr628_worker(), other])
	}

	/// What a run of final tasks gave: how it ended, the rows the caller was sent in value order,
	/// the number of dials, and the statement-wide flag.
	type FinalRun = (
		Result<(), crate::distributed::scheduler::SchedulerError>,
		Vec<i64>,
		usize,
		bool,
	);

	/// `tasks` final tasks through the real scheduler and the real dispatcher, as the streaming read
	/// driver wires them.
	async fn run_final_tasks(tasks: u32, failing: Option<(TaskId, usize, Ending)>) -> FinalRun {
		let scheduler = crate::distributed::scheduler::DistributedScheduler::new(two_workers());
		run_final_tasks_on(scheduler, tasks, failing).await
	}

	async fn run_final_tasks_on(
		mut scheduler: crate::distributed::scheduler::DistributedScheduler<TwoWorkers>,
		tasks: u32,
		failing: Option<(TaskId, usize, Ending)>,
	) -> FinalRun {
		use crate::distributed::scheduler::{StagePlan, TaskPlan};
		let queries = crate::distributed::cancellation::ActiveQueryRegistry::new();
		let guard = queries.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let dials = Arc::<std::sync::atomic::AtomicUsize>::default();
		let (sender, mut receiver) = mpsc::channel(8);
		let batch_sent = Arc::new(AtomicBool::new(false));
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			Arc::new(CutWorkerTransport {
				failing,
				dials: dials.clone(),
				others_first: (tasks > 1).then(|| batch_sent.clone()),
			}),
		)
		.with_active_query(Some(guard.handle()))
		.with_final_result_sender(Some(sender), Some(batch_sent.clone()));
		let stage = StagePlan {
			stage_id: StageId::new(0),
			upstream_stages: vec![],
			tasks: (0..tasks)
				.map(|task| {
					let mut spec = final_result_task_spec(41);
					spec.identity.task_id = TaskId::new(task);
					TaskPlan::new(spec)
				})
				.collect(),
		};
		let run = tokio::time::timeout(
			Duration::from_secs(10),
			scheduler.dispatch_loop(&[stage], &dispatcher),
		)
		.await
		.expect("the run ends")
		.map(|_| ());
		drop(dispatcher);
		let mut rows = Vec::new();
		while let Ok(batch) = receiver.try_recv() {
			let batch = batch.expect("a forwarded batch");
			let values = batch
				.column(0)
				.as_any()
				.downcast_ref::<arrow::array::Int64Array>()
				.expect("int64");
			rows.extend(values.values().iter().copied());
		}
		rows.sort_unstable();
		(
			run,
			rows,
			dials.load(std::sync::atomic::Ordering::SeqCst),
			batch_sent.load(Ordering::SeqCst),
		)
	}

	/// After a batch reached the caller, a run may end in an error. It must not send a row twice, and
	/// it must not succeed without every row.
	async fn assert_no_row_is_repeated(ending: Ending) {
		let (run, rows, dials, _) = run_final_tasks(1, Some((TaskId::new(0), 1, ending))).await;
		let mut distinct = rows.clone();
		distinct.dedup();
		assert_eq!(
			rows, distinct,
			"a row was sent twice: run {run:?}, dials {dials}"
		);
		assert!(
			run.is_err() || rows == vec![1, 2],
			"a run without every row succeeded: {rows:?}"
		);
	}

	/// The statement-wide flag is set by a task that completed too: a later failure of another task
	/// must not start the whole statement again.
	#[tokio::test]
	async fn an_unbroken_final_task_sends_its_rows_once() {
		let run = run_final_tasks(1, None).await;
		assert_eq!(run, (Ok(()), vec![1, 2], 1, true));
	}

	#[tokio::test]
	async fn a_final_task_cut_before_its_first_batch_is_retried_and_sends_its_rows_once() {
		let run = run_final_tasks(1, Some((TaskId::new(0), 0, Ending::Cut))).await;
		assert_eq!(run, (Ok(()), vec![1, 2], 2, true));
	}

	/// A task that sent nothing may still be retried when another task of the statement has sent
	/// rows. The scripted worker cuts task 1 only after the statement-wide flag is set, so task 0's
	/// rows are with the caller first in every start.
	#[tokio::test]
	async fn a_final_task_that_sent_nothing_is_retried_beside_one_that_sent_its_rows() {
		let run = run_final_tasks(2, Some((TaskId::new(1), 0, Ending::Cut))).await;
		assert_eq!(run, (Ok(()), vec![1, 2, 11, 12], 3, true));
	}

	/// ADR 0633 decisions 1, 2 and 5: the task is not run again, the failure keeps its own kind, and
	/// the error says that rows had been passed on.
	#[tokio::test]
	async fn a_final_task_that_failed_after_a_batch_ends_the_run_with_its_own_failure_and_the_fact()
	{
		use crate::distributed::scheduler::SchedulerError;
		let out_of_memory = TaskFailureKind::BudgetExhausted {
			dimension: BudgetDimension::Memory,
			requested: ByteCount::new(2),
			available: ByteCount::new(1),
		};
		let failing = (TaskId::new(0), 1, Ending::Reported(out_of_memory.clone()));
		let (run, rows, dials, sent) = run_final_tasks(1, Some(failing)).await;
		let Err(SchedulerError::TaskFailed {
			kind, passed_on, ..
		}) = run
		else {
			panic!("the run did not end with the task's failure: {run:?}");
		};
		assert_eq!(
			(kind, passed_on, rows, dials, sent),
			(out_of_memory, RowsPassedOn::Yes, vec![1], 1, true)
		);

		// The connection's own failure may be retried by its kind. It is terminal all the same.
		let (run, rows, dials, _) =
			run_final_tasks(1, Some((TaskId::new(0), 1, Ending::Cut))).await;
		assert!(
			matches!(
				&run,
				Err(SchedulerError::TaskFailed {
					kind: TaskFailureKind::TaskFailed {
						retryable: true,
						..
					},
					passed_on: RowsPassedOn::Yes,
					..
				})
			),
			"{run:?}"
		);
		assert_eq!((rows, dials), (vec![1], 1));
	}

	/// The control for the fact: a task that failed for good before its first batch does not say
	/// that rows had been passed on.
	#[tokio::test]
	async fn a_final_task_that_failed_before_its_first_batch_does_not_say_rows_were_passed_on() {
		use crate::distributed::scheduler::SchedulerError;
		let refused = TaskFailureKind::TaskFailed {
			reason: "refused".to_string(),
			retryable: false,
		};
		let failing = (TaskId::new(0), 0, Ending::Reported(refused.clone()));
		let (run, rows, dials, sent) = run_final_tasks(1, Some(failing)).await;
		let Err(SchedulerError::TaskFailed {
			kind, passed_on, ..
		}) = run
		else {
			panic!("the run did not end with the task's failure: {run:?}");
		};
		assert_eq!(
			(kind, passed_on, rows, dials, sent),
			(refused, RowsPassedOn::No, vec![], 1, false)
		);
	}

	/// ADR 0633 decision 4: the recovery experiment runs attempts again without their outcome, so a
	/// scheduler that has it refuses a dispatcher that passes final batches on, before any dial.
	#[tokio::test]
	async fn a_scheduler_with_the_recovery_experiment_refuses_a_dispatcher_that_passes_rows_on() {
		use crate::distributed::scheduler::{DistributedScheduler, SchedulerError, TaskDispatcher};
		let experiment =
			crate::distributed::recovery::RecoveryExperiment::from_millis(5_000, 12_000)
				.expect("experiment");
		let scheduler =
			DistributedScheduler::new(two_workers()).with_recovery_experiment(experiment);
		let run = run_final_tasks_on(scheduler, 1, None).await;
		assert_eq!(
			run,
			(
				Err(SchedulerError::RecoveryWithRowsPassedOn),
				vec![],
				0,
				false
			)
		);

		// What the scheduler asked: only a dispatcher that was given the caller's channel says yes.
		let dispatcher = |sender| {
			NetworkTaskDispatcher::new(
				Arc::new(MemoryManager::new(4, 1024 * 1024)),
				Arc::new(CutWorkerTransport {
					failing: None,
					dials: Arc::default(),
					others_first: None,
				}),
			)
			.with_final_result_sender(sender, None)
		};
		let (sender, _receiver) = mpsc::channel(1);
		assert!(dispatcher(Some(sender)).passes_on_final_batches());
		assert!(!dispatcher(None).passes_on_final_batches());
	}

	/// A stopped query drops the attempt's future. What the attempt had passed on is still known,
	/// because the dispatcher keeps the record.
	#[tokio::test]
	async fn an_attempt_stopped_after_a_batch_still_says_that_it_passed_rows_on() {
		let registry = crate::distributed::cancellation::ActiveQueryRegistry::new();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let (sender, mut receiver) = mpsc::channel(8);
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			Arc::new(CutWorkerTransport {
				failing: Some((TaskId::new(0), 1, Ending::Holds)),
				dials: Arc::default(),
				others_first: None,
			}),
		)
		.with_active_query(Some(handle.clone()))
		.with_final_result_sender(Some(sender), None);
		let worker = adr628_worker();
		let spec = final_result_task_spec(41);
		let failed_worker = WorkerId::from_u128(99);
		let stop = async {
			receiver
				.recv()
				.await
				.expect("the first batch")
				.expect("a batch");
			assert!(handle.fail_query_lease(failed_worker));
		};
		let (outcome, ()) = tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(dispatcher.dispatch(&worker, &spec), stop)
		})
		.await
		.expect("the dispatch returns once the query is stopped");
		assert!(
			matches!(
				&outcome,
				DispatchOutcome::FailedAfterRows {
					kind: TaskFailureKind::WorkerLost { worker_id }
				} if *worker_id == failed_worker
			),
			"{outcome:?}"
		);
	}

	#[tokio::test]
	async fn a_final_task_cut_after_a_forwarded_batch_never_repeats_a_row() {
		assert_no_row_is_repeated(Ending::Cut).await;
	}

	#[tokio::test]
	async fn a_final_task_that_reports_a_transient_failure_after_a_batch_never_repeats_a_row() {
		assert_no_row_is_repeated(Ending::Reported(TaskFailureKind::TaskFailed {
			reason: "audit_unavailable".to_string(),
			retryable: true,
		}))
		.await;
	}

	#[tokio::test]
	async fn a_final_task_that_runs_out_of_memory_after_a_batch_never_repeats_a_row() {
		assert_no_row_is_repeated(Ending::Reported(TaskFailureKind::BudgetExhausted {
			dimension: BudgetDimension::Memory,
			requested: ByteCount::new(2),
			available: ByteCount::new(1),
		}))
		.await;
	}

	/// ADR 628 B1.C: with reliance intact, the dispatch forwards its final batch and completes.
	/// This is the control for the gate tests below.
	#[tokio::test]
	async fn a_relied_on_dispatch_forwards_its_batch_and_completes() {
		let (registry, _clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let transport = Arc::new(GatedWorkerTransport::new(false, false));
		let (sender, mut receiver) = mpsc::channel(8);
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			transport.clone(),
		)
		.with_active_query(Some(handle.clone()))
		.with_final_result_sender(Some(sender), None);
		transport.go.notify_one();
		let outcome = tokio::time::timeout(
			Duration::from_secs(5),
			dispatcher.dispatch(&adr628_worker(), &final_result_task_spec(41)),
		)
		.await
		.expect("dispatch");
		assert!(
			matches!(outcome, DispatchOutcome::CompletedWithTelemetry { .. }),
			"{outcome:?}"
		);
		assert!(receiver.try_recv().expect("forwarded batch").is_ok());
		assert!(matches!(
			handle.reliance().state(adr628_worker().worker_id),
			Some(crate::distributed::query_reliance::WorkerReliance::Reliable { .. })
		));
	}

	/// ADR 628 B1.C: after the worker's bound passes mid-task, its final batch is NOT forwarded and
	/// its completion is not accepted. The dispatch fails as `WorkerLost`, naming the worker.
	#[tokio::test]
	async fn no_batch_is_forwarded_after_the_workers_reliance_lapses() {
		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let transport = Arc::new(GatedWorkerTransport::new(false, false));
		let (sender, mut receiver) = mpsc::channel(8);
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			transport.clone(),
		)
		.with_active_query(Some(handle.clone()))
		.with_final_result_sender(Some(sender), None);
		let lapse = async {
			transport.started.notified().await;
			clock.advance(Duration::from_secs(60)); // past the ~34 s bound
			transport.go.notify_one();
		};
		let spec = final_result_task_spec(41);
		let (outcome, ()) = tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(dispatcher.dispatch(&worker, &spec), lapse)
		})
		.await
		.expect("dispatch");
		assert!(
			matches!(&outcome, DispatchOutcome::Failed(TaskFailureKind::WorkerLost { worker_id }) if *worker_id == worker.worker_id),
			"{outcome:?}"
		);
		assert!(
			receiver.try_recv().is_err(),
			"no batch forwarded after the lapse"
		);
		assert_eq!(handle.lease_failure_worker(), Some(worker.worker_id));
		assert!(matches!(
			handle.reliance().state(worker.worker_id),
			Some(crate::distributed::query_reliance::WorkerReliance::Lapsed { .. })
		));
	}

	/// ADR 628 B1.C: a failed first issuance (here the dial) makes the worker Terminal and fails the
	/// query. The scheduler's retry cannot become a fresh issuance: it is refused without dialling.
	#[tokio::test]
	async fn a_failed_first_issuance_fails_the_query_and_is_never_reissued() {
		let (registry, _clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let transport = Arc::new(GatedWorkerTransport::new(true, false));
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			transport.clone(),
		)
		.with_active_query(Some(handle.clone()));
		let outcome = dispatcher
			.dispatch(&worker, &final_result_task_spec(41))
			.await;
		assert!(
			matches!(&outcome, DispatchOutcome::Failed(TaskFailureKind::WorkerLost { worker_id }) if *worker_id == worker.worker_id),
			"{outcome:?}"
		);
		assert!(matches!(
			handle.reliance().state(worker.worker_id),
			Some(
				crate::distributed::query_reliance::WorkerReliance::Terminal(
					crate::distributed::query_reliance::RelianceCause::IssuanceFailed(_)
				)
			)
		));
		assert!(handle.is_cancelled());
		let retry = dispatcher
			.dispatch(&worker, &final_result_task_spec(41))
			.await;
		assert!(matches!(retry, DispatchOutcome::Failed(_)), "{retry:?}");
		assert_eq!(
			transport.dials.load(std::sync::atomic::Ordering::SeqCst),
			1,
			"no second dial"
		);
	}

	/// ADR 628 B1.C: the inline lease handshake is bounded by the ACK budget (2 s), not task
	/// execution. A worker that never replies fails the first issuance at the budget.
	#[tokio::test(start_paused = true)]
	async fn a_silent_lease_reply_fails_the_dispatch_at_the_ack_budget() {
		let registry = crate::distributed::cancellation::ActiveQueryRegistry::new().with_reliance(
			crate::distributed::query_reliance::RelianceParams::production(Duration::from_millis(
				35_001,
			)),
			Arc::new(crate::distributed::query_reliance::TokioRelianceClock::new()),
		);
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			Arc::new(GatedWorkerTransport::new(false, true)),
		)
		.with_active_query(Some(handle.clone()));
		let started = tokio::time::Instant::now();
		let outcome = dispatcher
			.dispatch(&worker, &final_result_task_spec(41))
			.await;
		assert_eq!(started.elapsed(), Duration::from_secs(2));
		assert!(
			matches!(&outcome, DispatchOutcome::Failed(TaskFailureKind::WorkerLost { worker_id }) if *worker_id == worker.worker_id),
			"{outcome:?}"
		);
	}

	/// ADR 628 B1.C: every dispatch's inline lease shares the per-(query, worker) ledger. A later
	/// dispatch's Applied refreshes the same worker's bound (max rule).
	#[tokio::test]
	async fn each_dispatch_lease_refreshes_the_shared_ledger() {
		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let bound_of = || match handle.reliance().state(worker.worker_id) {
			Some(crate::distributed::query_reliance::WorkerReliance::Reliable {
				bound, ..
			}) => bound,
			other => panic!("{other:?}"),
		};
		for (step, seed) in [(0u64, 41u128), (10, 42)] {
			clock.advance(Duration::from_secs(step));
			let transport = Arc::new(GatedWorkerTransport::new(false, false));
			let dispatcher = NetworkTaskDispatcher::new(
				Arc::new(MemoryManager::new(4, 1024 * 1024)),
				transport.clone(),
			)
			.with_active_query(Some(handle.clone()));
			transport.go.notify_one();
			let outcome = tokio::time::timeout(
				Duration::from_secs(5),
				dispatcher.dispatch(&worker, &final_result_task_spec(seed)),
			)
			.await
			.expect("dispatch");
			assert!(
				matches!(outcome, DispatchOutcome::CompletedWithTelemetry { .. }),
				"{outcome:?}"
			);
			if step == 0 {
				assert_eq!(bound_of().as_nanos(), 1_000_000_000 + 33_966_016_491);
			} else {
				assert_eq!(bound_of().as_nanos(), 11_000_000_000 + 33_966_016_491);
			}
		}
	}

	/// Runs one dispatch to `worker` through `transport` with the worker released at once, and
	/// returns its outcome.
	async fn adr628_dispatch(
		handle: &ActiveQueryHandle,
		transport: Arc<GatedWorkerTransport>,
		worker: &crate::distributed::worker_registry::WorkerEntry,
		seed: u128,
	) -> DispatchOutcome {
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			transport.clone(),
		)
		.with_active_query(Some(handle.clone()));
		transport.go.notify_one();
		tokio::time::timeout(
			Duration::from_secs(5),
			dispatcher.dispatch(worker, &final_result_task_spec(seed)),
		)
		.await
		.expect("dispatch")
	}

	fn reliable_bound(
		handle: &ActiveQueryHandle,
		worker: WorkerId,
	) -> crate::distributed::query_reliance::BootInstant {
		match handle.reliance().state(worker) {
			Some(crate::distributed::query_reliance::WorkerReliance::Reliable {
				bound, ..
			}) => bound,
			other => panic!("not relied on: {other:?}"),
		}
	}

	fn is_worker_lost(outcome: &DispatchOutcome, worker: WorkerId) -> bool {
		matches!(outcome, DispatchOutcome::Failed(TaskFailureKind::WorkerLost { worker_id }) if *worker_id == worker)
	}

	/// ADR 628 B1.C: a close held across the bound cannot return an accepted completion (or a
	/// manifest the scheduler would route to): the acceptance gate runs after the close.
	#[tokio::test]
	async fn a_close_held_across_the_bound_returns_no_completion() {
		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let mut transport = GatedWorkerTransport::new(false, false);
		let held = Arc::clone(&clock);
		transport.on_close = Some(Arc::new(move || held.advance(Duration::from_secs(60))));
		let outcome = adr628_dispatch(&handle, Arc::new(transport), &worker, 41).await;
		assert!(is_worker_lost(&outcome, worker.worker_id), "{outcome:?}");
		assert!(matches!(
			handle.reliance().state(worker.worker_id),
			Some(crate::distributed::query_reliance::WorkerReliance::Lapsed { .. })
		));
	}

	/// ADR 628 B1.C: a batch whose channel capacity is held (backpressure) across the bound is not
	/// published: capacity is reserved first and the publication gate runs after that wait.
	#[tokio::test]
	async fn backpressure_held_across_the_bound_publishes_nothing() {
		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let transport = Arc::new(GatedWorkerTransport::new(false, false));
		let (sender, mut receiver) = mpsc::channel(1);
		sender
			.send(Err(QueryError::Internal {
				message: "occupies the only slot".to_string(),
			}))
			.await
			.expect("fill");
		let dispatcher = NetworkTaskDispatcher::new(
			Arc::new(MemoryManager::new(4, 1024 * 1024)),
			transport.clone(),
		)
		.with_active_query(Some(handle.clone()))
		.with_final_result_sender(Some(sender), None);
		let consumer = async {
			transport.started.notified().await;
			transport.go.notify_one();
			// Let the worker write and the dispatcher read the batch and block on the full
			// channel (bounded yields on this runtime; no timer).
			for _ in 0..100 {
				tokio::task::yield_now().await;
			}
			clock.advance(Duration::from_secs(60));
			assert!(receiver.recv().await.expect("the filler").is_err());
		};
		let spec = final_result_task_spec(41);
		let (outcome, ()) = tokio::time::timeout(Duration::from_secs(5), async {
			tokio::join!(dispatcher.dispatch(&worker, &spec), consumer)
		})
		.await
		.expect("dispatch");
		assert!(is_worker_lost(&outcome, worker.worker_id), "{outcome:?}");
		assert!(
			receiver.try_recv().is_err(),
			"nothing published after the lapse"
		);
	}

	/// ADR 628 B1.C: the dial gate lapses an expired bound: a worker whose bound has passed is never
	/// dialed again, even though nothing else observed the lapse.
	#[tokio::test]
	async fn an_expired_worker_is_never_dialed() {
		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let first = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			41,
		)
		.await;
		assert!(matches!(
			first,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		clock.advance(Duration::from_secs(60));
		let transport = Arc::new(GatedWorkerTransport::new(false, false));
		let second = adr628_dispatch(&handle, transport.clone(), &worker, 42).await;
		assert!(is_worker_lost(&second, worker.worker_id), "{second:?}");
		assert_eq!(
			transport.dials.load(std::sync::atomic::Ordering::SeqCst),
			0,
			"no dial"
		);
	}

	/// ADR 628 B1.C: the lease-write gate. A suspend (the clock passes the bound) or a cancellation
	/// landing between the dial's completion and the lease write: no lease is written.
	#[tokio::test]
	async fn a_suspend_or_cancel_between_dial_and_lease_write_writes_no_lease() {
		// The lease-write gate in isolation: a connect budget (120 s) longer than the suspend, so the
		// connect check passes and the suspend is seen first at the lease write.
		let clock = Arc::new(crate::distributed::query_reliance::SettableClock::at(
			1_000_000_000,
		));
		let mut params = crate::distributed::query_reliance::RelianceParams::production(
			Duration::from_millis(35_001),
		);
		params.connect_budget = Duration::from_secs(120);
		params.whole_budget = Duration::from_secs(120);
		let registry = crate::distributed::cancellation::ActiveQueryRegistry::new()
			.with_reliance(params, clock.clone());
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let suspend_in_connect =
			|clock: &Arc<crate::distributed::query_reliance::SettableClock>| {
				let mut transport = GatedWorkerTransport::new(false, false);
				let suspended = Arc::clone(clock);
				transport.on_connect =
					Some(Arc::new(move || suspended.advance(Duration::from_secs(60))));
				Arc::new(transport)
			};
		let first = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			41,
		)
		.await;
		assert!(matches!(
			first,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		let transport = suspend_in_connect(&clock);
		let second = adr628_dispatch(&handle, transport.clone(), &worker, 42).await;
		assert!(is_worker_lost(&second, worker.worker_id), "{second:?}");
		tokio::task::yield_now().await;
		assert_eq!(
			transport
				.leases_read
				.load(std::sync::atomic::Ordering::SeqCst),
			0,
			"no lease written after the suspend"
		);

		// With the production connect budget the same suspend is caught earlier, by the connect
		// check: no lease is written either.
		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(42));
		let handle = guard.handle();
		let first = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			41,
		)
		.await;
		assert!(matches!(
			first,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		let transport = suspend_in_connect(&clock);
		let second = adr628_dispatch(&handle, transport.clone(), &worker, 42).await;
		assert!(matches!(second, DispatchOutcome::Failed(_)), "{second:?}");
		tokio::task::yield_now().await;
		assert_eq!(
			transport
				.leases_read
				.load(std::sync::atomic::Ordering::SeqCst),
			0,
			"no lease written after a suspend inside the connect"
		);

		let (registry, _clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(43));
		let handle = guard.handle();
		let mut transport = GatedWorkerTransport::new(false, false);
		let cancelling = handle.clone();
		transport.on_connect = Some(Arc::new(move || {
			cancelling.cancel(crate::distributed::cancellation::CancellationTrigger::SqlCancel);
		}));
		let transport = Arc::new(transport);
		let outcome = adr628_dispatch(&handle, transport.clone(), &worker, 43).await;
		assert!(
			matches!(outcome, DispatchOutcome::Failed(TaskFailureKind::Cancelled)),
			"{outcome:?}"
		);
		tokio::task::yield_now().await;
		assert_eq!(
			transport
				.leases_read
				.load(std::sync::atomic::Ordering::SeqCst),
			0,
			"no lease written after the cancellation"
		);
		assert!(matches!(
			handle.reliance().outcome(),
			crate::distributed::query_reliance::QueryOutcome::Failed {
				cause: crate::distributed::query_reliance::RelianceCause::QueryEnded(
					crate::distributed::query_reliance::QueryEnd::Cancelled
				),
				..
			}
		));
	}

	fn refused_dial(
		failure: crate::error::EstablishmentFailure,
	) -> Arc<dyn Fn() -> QueryError + Send + Sync> {
		Arc::new(move || {
			QueryError::Io(crate::quic::establishment_error(
				std::io::ErrorKind::ConnectionRefused,
				failure.clone(),
			))
		})
	}

	/// ADR 628 B1.C: with the recovery experiment OFF (the production path), a TLS or certificate
	/// refusal on the dispatch dial to an already relied-on worker is fatal `Auth`: reliance ends at
	/// once and the query fails naming the worker.
	#[tokio::test]
	async fn an_auth_refusal_to_a_relied_on_worker_is_fatal_without_the_recovery_experiment() {
		let (registry, _clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let first = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			41,
		)
		.await;
		assert!(matches!(
			first,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		let mut transport = GatedWorkerTransport::new(false, false);
		transport.connect_error = Some(refused_dial(crate::error::EstablishmentFailure::Tls {
			alert: 42,
			reason: "bad certificate".to_string(),
		}));
		let outcome = adr628_dispatch(&handle, Arc::new(transport), &worker, 42).await;
		assert!(is_worker_lost(&outcome, worker.worker_id), "{outcome:?}");
		assert!(matches!(
			handle.reliance().state(worker.worker_id),
			Some(
				crate::distributed::query_reliance::WorkerReliance::Terminal(
					crate::distributed::query_reliance::RelianceCause::Auth(_)
				)
			)
		));
		assert_eq!(handle.lease_failure_worker(), Some(worker.worker_id));
	}

	/// ADR 628 B1.C (control): a liveness dial failure to a relied-on worker stays transient. The
	/// bound is kept and the query stays open.
	#[tokio::test]
	async fn a_liveness_dial_failure_to_a_relied_on_worker_keeps_its_bound() {
		let (registry, _clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let first = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			41,
		)
		.await;
		assert!(matches!(
			first,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		let bound = reliable_bound(&handle, worker.worker_id);
		let mut transport = GatedWorkerTransport::new(false, false);
		transport.connect_error = Some(refused_dial(
			crate::error::EstablishmentFailure::IdleTimedOut,
		));
		let outcome = adr628_dispatch(&handle, Arc::new(transport), &worker, 42).await;
		assert!(
			matches!(
				outcome,
				DispatchOutcome::Failed(TaskFailureKind::TaskFailed {
					retryable: true,
					..
				})
			),
			"{outcome:?}"
		);
		assert_eq!(reliable_bound(&handle, worker.worker_id), bound);
		assert_eq!(
			handle.reliance().outcome(),
			crate::distributed::query_reliance::QueryOutcome::Open
		);
	}

	/// ADR 628 B1.C: a lease reply that is ready but observed after its budget (a delayed poll: the
	/// boot clock moves 3 s while tokio's timer does not fire) refreshes nothing. For a relied-on
	/// worker the bound is kept and the dispatch is a retryable failure; for a first issuance it is a
	/// failed issuance.
	#[tokio::test]
	async fn a_lease_reply_observed_after_its_budget_refreshes_nothing() {
		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let worker = adr628_worker();
		let first = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			41,
		)
		.await;
		assert!(matches!(
			first,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		let bound = reliable_bound(&handle, worker.worker_id);
		let mut transport = GatedWorkerTransport::new(false, false);
		let starved = Arc::clone(&clock);
		transport.on_first_read = Some(Arc::new(move || starved.advance(Duration::from_secs(3))));
		let outcome = adr628_dispatch(&handle, Arc::new(transport), &worker, 42).await;
		assert!(
			matches!(
				outcome,
				DispatchOutcome::Failed(TaskFailureKind::TaskFailed {
					retryable: true,
					..
				})
			),
			"{outcome:?}"
		);
		assert_eq!(
			reliable_bound(&handle, worker.worker_id),
			bound,
			"no refresh"
		);
		assert!(handle.reliance().budget_overruns() >= 1);
		assert_eq!(
			handle.reliance().outcome(),
			crate::distributed::query_reliance::QueryOutcome::Open
		);

		let (registry, clock) = settable_registry();
		let guard = registry.register(crate::storage::TenantId(7), QueryId::from_u128(42));
		let handle = guard.handle();
		let mut transport = GatedWorkerTransport::new(false, false);
		let starved = Arc::clone(&clock);
		transport.on_first_read = Some(Arc::new(move || starved.advance(Duration::from_secs(3))));
		let outcome = adr628_dispatch(&handle, Arc::new(transport), &worker, 42).await;
		assert!(is_worker_lost(&outcome, worker.worker_id), "{outcome:?}");
		assert!(matches!(
			handle.reliance().state(worker.worker_id),
			Some(
				crate::distributed::query_reliance::WorkerReliance::Terminal(
					crate::distributed::query_reliance::RelianceCause::IssuanceFailed(_)
				)
			)
		));
	}

	/// ADR 628 B1.C: a connect the REAL runtime observes after its budget (the runtime thread is
	/// blocked 150 ms inside the dial against a 100 ms connect budget, with the 1000 ms whole budget
	/// still left) writes no lease and refreshes nothing. While Reliable the bound is kept and the
	/// dispatch is retryable; while Issuing it is a failed first issuance. The on-time twin refreshes.
	#[tokio::test]
	async fn a_late_connect_within_the_whole_budget_writes_no_lease() {
		let mut params = crate::distributed::query_reliance::RelianceParams::production(
			Duration::from_millis(35_001),
		);
		params.connect_budget = Duration::from_millis(100);
		params.ack_budget = Duration::from_millis(100);
		params.whole_budget = Duration::from_millis(1000);
		let registry = || {
			crate::distributed::cancellation::ActiveQueryRegistry::new().with_reliance(
				params,
				Arc::new(crate::distributed::query_reliance::BootClock),
			)
		};
		let blocked = || {
			let mut transport = GatedWorkerTransport::new(false, false);
			transport.on_connect = Some(Arc::new(|| {
				std::thread::sleep(Duration::from_millis(150));
			}));
			Arc::new(transport)
		};
		let worker = adr628_worker();

		let registry_a = registry();
		let guard = registry_a.register(crate::storage::TenantId(7), QueryId::from_u128(41));
		let handle = guard.handle();
		let first = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			41,
		)
		.await;
		assert!(matches!(
			first,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		let bound = reliable_bound(&handle, worker.worker_id);
		let overruns = handle.reliance().budget_overruns();
		let transport = blocked();
		let late = adr628_dispatch(&handle, transport.clone(), &worker, 42).await;
		assert!(
			matches!(
				&late,
				DispatchOutcome::Failed(TaskFailureKind::TaskFailed { reason, retryable: true })
					if reason == "connect completed after its budget"
			),
			"{late:?}"
		);
		tokio::task::yield_now().await;
		assert_eq!(
			transport
				.leases_read
				.load(std::sync::atomic::Ordering::SeqCst),
			0,
			"no lease written"
		);
		assert_eq!(
			reliable_bound(&handle, worker.worker_id),
			bound,
			"no refresh"
		);
		assert!(
			handle.reliance().budget_overruns() > overruns,
			"overrun recorded"
		);
		assert_eq!(
			handle.reliance().outcome(),
			crate::distributed::query_reliance::QueryOutcome::Open
		);
		// The on-time twin refreshes.
		let on_time = adr628_dispatch(
			&handle,
			Arc::new(GatedWorkerTransport::new(false, false)),
			&worker,
			43,
		)
		.await;
		assert!(matches!(
			on_time,
			DispatchOutcome::CompletedWithTelemetry { .. }
		));
		assert!(reliable_bound(&handle, worker.worker_id) > bound);

		let registry_b = registry();
		let guard = registry_b.register(crate::storage::TenantId(7), QueryId::from_u128(42));
		let handle = guard.handle();
		let transport = blocked();
		let first = adr628_dispatch(&handle, transport.clone(), &worker, 42).await;
		assert!(is_worker_lost(&first, worker.worker_id), "{first:?}");
		assert!(matches!(
			handle.reliance().state(worker.worker_id),
			Some(
				crate::distributed::query_reliance::WorkerReliance::Terminal(
					crate::distributed::query_reliance::RelianceCause::IssuanceFailed(_)
				)
			)
		));
		tokio::task::yield_now().await;
		assert_eq!(
			transport
				.leases_read
				.load(std::sync::atomic::Ordering::SeqCst),
			0,
			"no lease written"
		);
	}

	fn final_result_task_spec(seed: u128) -> TaskSpec {
		TaskSpec {
			identity: TaskIdentity::new(
				QueryId::from_u128(seed),
				StageId::new(0),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		}
	}

	async fn spawn_one_quic_worker(
		endpoint: QuicEndpoint,
		worker: Arc<ToronWorker>,
	) -> Result<(), QueryError> {
		let connection = endpoint.accept_connection().await?;
		let stream = QuicEndpoint::accept_stream_on(&connection).await?;
		worker.handle_connection(stream).await
	}

	struct ShutdownFails;

	impl tokio::io::AsyncWrite for ShutdownFails {
		fn poll_write(
			self: std::pin::Pin<&mut Self>,
			_cx: &mut std::task::Context<'_>,
			buf: &[u8],
		) -> std::task::Poll<std::io::Result<usize>> {
			std::task::Poll::Ready(Ok(buf.len()))
		}

		fn poll_flush(
			self: std::pin::Pin<&mut Self>,
			_cx: &mut std::task::Context<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			std::task::Poll::Ready(Ok(()))
		}

		fn poll_shutdown(
			self: std::pin::Pin<&mut Self>,
			_cx: &mut std::task::Context<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			std::task::Poll::Ready(Err(std::io::Error::new(
				std::io::ErrorKind::BrokenPipe,
				"injected shutdown failure",
			)))
		}
	}

	#[tokio::test]
	async fn terminal_application_error_outranks_shutdown_failure() {
		let application_error = QueryError::Runtime(RuntimeError::TaskFailure {
			kind: TaskFailureKind::Cancelled,
			passed_on: RowsPassedOn::No,
		});
		let observed =
			finish_terminal_exchange::<_, ()>(&mut ShutdownFails, Err(application_error))
				.await
				.expect_err("application failure remains primary");
		assert!(matches!(
			observed,
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::Cancelled,
				..
			})
		));

		let close_error = finish_terminal_exchange(&mut ShutdownFails, Ok(()))
			.await
			.expect_err("successful exchange reports close failure");
		assert!(matches!(
			close_error,
			QueryError::Io(ref error) if error.kind() == std::io::ErrorKind::BrokenPipe
		));
	}

	#[tokio::test]
	async fn quic_worker_task_completion_closes_cleanly() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch =
			RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))])
				.expect("batch");
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan { table_data: batch }),
			Arc::clone(&memory),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(533),
			WorkerEndpoint::new("127.0.0.1:0"),
		));
		let endpoint =
			QuicEndpoint::bind_loopback("127.0.0.1:0".parse().unwrap()).expect("bind QUIC worker");
		let address = endpoint.local_addr().expect("worker address");
		let server_endpoint = endpoint.clone();
		let worker_handle =
			tokio::spawn(spawn_one_quic_worker(server_endpoint, Arc::clone(&worker)));

		let transport = QuicTransport::new().expect("QUIC transport");
		let stream = transport
			.connect(address.to_string().as_str())
			.await
			.expect("connect worker");
		let completion = ToronCoordinator::new(memory)
			.execute_task_on_worker_with_completion(stream, final_result_task_spec(533))
			.await
			.expect("task completion");
		assert_eq!(
			completion
				.0
				.iter()
				.map(RecordBatch::num_rows)
				.sum::<usize>(),
			3
		);
		tokio::time::timeout(Duration::from_secs(2), worker_handle)
			.await
			.expect("worker teardown timeout")
			.expect("worker join")
			.expect("worker clean teardown");
		endpoint.close();
	}

	#[tokio::test]
	async fn quic_worker_task_failure_closes_cleanly() {
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(CancelledStorageScan),
			Arc::clone(&memory),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(538),
			WorkerEndpoint::new("127.0.0.1:0"),
		));
		let endpoint =
			QuicEndpoint::bind_loopback("127.0.0.1:0".parse().unwrap()).expect("bind QUIC worker");
		let address = endpoint.local_addr().expect("worker address");
		let server_endpoint = endpoint.clone();
		let worker_handle =
			tokio::spawn(spawn_one_quic_worker(server_endpoint, Arc::clone(&worker)));
		let transport = QuicTransport::new().expect("QUIC transport");
		let stream = transport
			.connect(address.to_string().as_str())
			.await
			.expect("connect worker");
		let error = ToronCoordinator::new(memory)
			.execute_task_on_worker_with_completion(stream, final_result_task_spec(538))
			.await
			.expect_err("cancelled storage produces TaskFailed");
		assert!(matches!(
			error,
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::Cancelled,
				..
			})
		));
		tokio::time::timeout(Duration::from_secs(2), worker_handle)
			.await
			.expect("worker teardown timeout")
			.expect("worker join")
			.expect("worker clean teardown");
		endpoint.close();
	}

	#[tokio::test]
	async fn quic_worker_only_accepts_connection_loss_between_completed_exchanges() {
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let empty_batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan {
				table_data: empty_batch,
			}),
			Arc::clone(&memory),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(534),
			WorkerEndpoint::new("127.0.0.1:0"),
		));
		let endpoint = QuicEndpoint::bind_loopback("127.0.0.1:0".parse().unwrap())
			.expect("bind completed-exchange worker");
		let address = endpoint.local_addr().expect("worker address");
		let server_endpoint = endpoint.clone();
		let worker_handle =
			tokio::spawn(spawn_one_quic_worker(server_endpoint, Arc::clone(&worker)));
		let client_endpoint = QuicEndpoint::client_loopback().expect("QUIC client");
		let mut stream = client_endpoint
			.connect_stream(address)
			.await
			.expect("connect worker");
		let identity = final_result_task_spec(534).identity;
		send_payload(
			&mut stream,
			MessageKind::CancelTask,
			EnvelopeIdentity::task(identity),
			None,
			&CancelTaskPayload { identity },
		)
		.await
		.expect("send cancellation");
		let response = read_envelope(&mut stream, memory.as_ref())
			.await
			.expect("read terminal cancellation");
		assert_eq!(response.kind, MessageKind::TaskCancelled);
		client_endpoint.close();
		drop(stream);
		tokio::time::timeout(Duration::from_secs(2), worker_handle)
			.await
			.expect("completed-exchange teardown timeout")
			.expect("completed-exchange worker join")
			.expect("completed exchange closes cleanly");
		endpoint.close();

		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let empty_batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan {
				table_data: empty_batch,
			}),
			Arc::clone(&memory),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(535),
			WorkerEndpoint::new("127.0.0.1:0"),
		));
		let endpoint = QuicEndpoint::bind_loopback("127.0.0.1:0".parse().unwrap())
			.expect("bind active-exchange worker");
		let address = endpoint.local_addr().expect("worker address");
		let server_endpoint = endpoint.clone();
		let worker_handle = tokio::spawn(spawn_one_quic_worker(server_endpoint, worker));
		let client_endpoint = QuicEndpoint::client_loopback().expect("QUIC client");
		let mut stream = client_endpoint
			.connect_stream(address)
			.await
			.expect("connect active worker");
		let spec = final_result_task_spec(535);
		let identity = spec.identity;
		let envelope = WireEnvelope::try_new(
			MessageKind::StartTask,
			EnvelopeIdentity::task(identity),
			None,
			None,
			encode_payload(&StartTaskPayload { spec }),
		)
		.expect("encode active task");
		let encoded = envelope.encode();
		let frame_len = u32::try_from(encoded.len())
			.expect("frame length")
			.to_le_bytes();
		stream
			.write_all(&frame_len)
			.await
			.expect("write active frame length");
		stream
			.write_all(&encoded[..encoded.len() - 1])
			.await
			.expect("write partial active frame");
		client_endpoint.close();
		drop(stream);
		let error = tokio::time::timeout(Duration::from_secs(2), worker_handle)
			.await
			.expect("active-exchange teardown timeout")
			.expect("active-exchange worker join")
			.expect_err("active exchange loss remains an error");
		assert!(matches!(error, QueryError::Io(_)));
		endpoint.close();
	}

	struct ConnectionResetReader;

	impl AsyncRead for ConnectionResetReader {
		fn poll_read(
			self: std::pin::Pin<&mut Self>,
			_context: &mut Context<'_>,
			_buffer: &mut ReadBuf<'_>,
		) -> Poll<std::io::Result<()>> {
			Poll::Ready(Err(std::io::Error::from(
				std::io::ErrorKind::ConnectionReset,
			)))
		}
	}

	#[tokio::test]
	async fn tcp_reset_is_clean_only_after_a_completed_terminal_exchange() {
		let memory = MemoryManager::new(1, 1024);
		let completed = read_worker_envelope(
			&mut ConnectionResetReader,
			&memory,
			WorkerConnectionPhase::BetweenCompletedExchanges,
		)
		.await;
		assert!(
			matches!(completed, Ok(None)),
			"a reset after a complete terminal response is clean: {completed:?}"
		);

		let active = read_worker_envelope(
			&mut ConnectionResetReader,
			&memory,
			WorkerConnectionPhase::ActiveExchange,
		)
		.await;
		assert!(
			matches!(
				active,
				Err(QueryError::Io(ref error))
					if error.kind() == std::io::ErrorKind::ConnectionReset
			),
			"the same reset before a terminal response must remain fatal: {active:?}"
		);
	}

	#[tokio::test]
	async fn worker_keeps_multi_envelope_stream_open_until_client_shutdown() {
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let empty_batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan {
				table_data: empty_batch,
			}),
			Arc::clone(&memory),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(536),
			WorkerEndpoint::new("local"),
		));
		let (mut client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		for seed in [536_u128, 537] {
			let identity = final_result_task_spec(seed).identity;
			send_payload(
				&mut client,
				MessageKind::CancelTask,
				EnvelopeIdentity::task(identity),
				None,
				&CancelTaskPayload { identity },
			)
			.await
			.expect("send cancellation");
			let response = read_envelope(&mut client, memory.as_ref())
				.await
				.expect("read cancellation response");
			assert_eq!(response.kind, MessageKind::TaskCancelled);
		}
		client.shutdown().await.expect("close reusable stream");
		worker_handle
			.await
			.expect("worker join")
			.expect("worker clean teardown");
	}

	#[async_trait::async_trait]
	impl StorageScan for BlockingStorageScan {
		async fn scan(&self, _request: ScanRequest) -> Result<ScanStream, StorageError> {
			self.started.store(true, Ordering::SeqCst);
			self.notify.notify_waiters();
			std::future::pending::<Result<ScanStream, StorageError>>().await
		}
	}

	struct TwoBatchBlockingStorageScan {
		schema: SchemaRef,
		first: RecordBatch,
		second: RecordBatch,
		release_tail: Arc<Notify>,
	}

	#[async_trait::async_trait]
	impl StorageScan for TwoBatchBlockingStorageScan {
		async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
			let first = self.first.clone();
			let second = self.second.clone();
			let release_tail = self.release_tail.clone();
			let stream = futures::stream::unfold(0_u8, move |state| {
				let first = first.clone();
				let second = second.clone();
				let release_tail = release_tail.clone();
				async move {
					match state {
						0 => Some((Ok(first), 1)),
						1 => {
							release_tail.notified().await;
							Some((Ok(second), 2))
						}
						_ => None,
					}
				}
			})
			.boxed();
			Ok(ScanStream::new(
				self.schema.clone(),
				request.session_id,
				request.query_id,
				crate::storage::ScanOrigin::BaseRelation,
				stream,
			))
		}
	}

	struct CountingBatchStorageScan {
		schema: SchemaRef,
		batches: Vec<RecordBatch>,
		yielded_batches: Arc<AtomicUsize>,
	}

	#[async_trait::async_trait]
	impl StorageScan for CountingBatchStorageScan {
		async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
			let batches = self.batches.clone();
			let yielded_batches = self.yielded_batches.clone();
			let stream = futures::stream::unfold(0_usize, move |index| {
				let batches = batches.clone();
				let yielded_batches = yielded_batches.clone();
				async move {
					let batch = batches.get(index)?.clone();
					yielded_batches.fetch_add(1, Ordering::SeqCst);
					Some((Ok(batch), index + 1))
				}
			})
			.boxed();
			Ok(ScanStream::new(
				self.schema.clone(),
				request.session_id,
				request.query_id,
				crate::storage::ScanOrigin::BaseRelation,
				stream,
			))
		}
	}

	#[tokio::test]
	async fn worker_streamable_final_result_sends_taskbatch_before_taskcomplete() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let first = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1_i64]))],
		)
		.expect("first batch");
		let second = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![2_i64]))],
		)
		.expect("second batch");
		let release_tail = Arc::new(Notify::new());
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(TwoBatchBlockingStorageScan {
				schema,
				first,
				second,
				release_tail: release_tail.clone(),
			}),
			memory.clone(),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(120),
			WorkerEndpoint::new("local"),
		));
		let identity = TaskIdentity::new(
			QueryId::from_u128(120),
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (mut client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		send_payload(
			&mut client,
			MessageKind::StartTask,
			EnvelopeIdentity::task(identity),
			None,
			&StartTaskPayload { spec },
		)
		.await
		.expect("send start task");
		let started = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read task started");
		assert_eq!(started.kind, MessageKind::TaskStarted);
		let first_batch = tokio::time::timeout(
			Duration::from_millis(250),
			read_envelope(&mut client, memory.as_ref()),
		)
		.await
		.expect("streamable final result must emit first TaskBatch before tail release")
		.expect("read first task batch");
		assert_eq!(first_batch.kind, MessageKind::TaskBatch);
		let no_complete = tokio::time::timeout(
			Duration::from_millis(50),
			read_envelope(&mut client, memory.as_ref()),
		)
		.await;
		assert!(
			no_complete.is_err(),
			"TaskComplete must not arrive while the scan tail is still blocked"
		);

		release_tail.notify_waiters();
		let second_batch = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read second task batch");
		assert_eq!(second_batch.kind, MessageKind::TaskBatch);
		let complete = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read task complete");
		assert_eq!(complete.kind, MessageKind::TaskComplete);

		drop(client);
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn network_dispatcher_forwards_final_taskbatch_to_cursor_without_buffering() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let first = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1_i64]))],
		)
		.expect("first batch");
		let second = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![2_i64]))],
		)
		.expect("second batch");
		let release_tail = Arc::new(Notify::new());
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(TwoBatchBlockingStorageScan {
				schema,
				first,
				second,
				release_tail: release_tail.clone(),
			}),
			memory.clone(),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(121),
			WorkerEndpoint::new("local"),
		));
		let identity = TaskIdentity::new(
			QueryId::from_u128(121),
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: scan(TableId(1), 1),
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });
		let (tx, mut rx) = mpsc::channel(16);
		let completion = {
			let memory = memory.clone();
			tokio::spawn(async move {
				ToronCoordinator::new(memory)
					.execute_task_on_worker_with_telemetry_and_batch_sender(
						client,
						spec,
						Some(tx),
						None,
					)
					.await
			})
		};

		let first_forwarded = tokio::time::timeout(Duration::from_millis(250), rx.recv())
			.await
			.expect("first final-result batch must reach cursor before task completion")
			.expect("cursor batch")
			.expect("cursor batch ok");
		assert_eq!(first_forwarded.num_rows(), 1);
		assert!(
			tokio::time::timeout(Duration::from_millis(50), rx.recv())
				.await
				.is_err(),
			"second batch must wait behind the blocked scan tail"
		);

		release_tail.notify_waiters();
		let second_forwarded = rx
			.recv()
			.await
			.expect("second cursor batch")
			.expect("second cursor batch ok");
		assert_eq!(second_forwarded.num_rows(), 1);
		let completion = completion
			.await
			.expect("client task")
			.expect("task completion");
		assert!(
			completion.batches.is_empty(),
			"forwarded final-result batches must not also be buffered locally"
		);

		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	struct CancellationAwareTwoBatchStorageScan {
		schema: SchemaRef,
		first: RecordBatch,
		second: RecordBatch,
		second_emitted: Arc<AtomicBool>,
	}

	#[async_trait::async_trait]
	impl StorageScan for CancellationAwareTwoBatchStorageScan {
		async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
			let first = self.first.clone();
			let second = self.second.clone();
			let second_emitted = self.second_emitted.clone();
			let downstream_cancellation = request
				.downstream_cancellation
				.clone()
				.expect("live producer scan should carry downstream cancellation");
			let stream = futures::stream::unfold(0_u8, move |state| {
				let first = first.clone();
				let second = second.clone();
				let second_emitted = second_emitted.clone();
				let downstream_cancellation = downstream_cancellation.clone();
				async move {
					match state {
						0 => Some((Ok(first), 1)),
						1 => {
							downstream_cancellation.cancelled().await;
							Some((Err(StorageError::Cancelled), 2))
						}
						_ => {
							second_emitted.store(true, Ordering::SeqCst);
							Some((Ok(second), 3))
						}
					}
				}
			})
			.boxed();
			Ok(ScanStream::new(
				self.schema.clone(),
				request.session_id,
				request.query_id,
				crate::storage::ScanOrigin::BaseRelation,
				stream,
			))
		}
	}

	#[tokio::test]
	async fn streaming_exchange_producer_appends_before_execute_bound_would_return() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let first = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
		)
		.expect("first batch");
		let second = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![3_i64, 4]))],
		)
		.expect("second batch");
		let release_tail = Arc::new(Notify::new());
		let store = Arc::new(InMemoryPartitionStore::new());
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(TwoBatchBlockingStorageScan {
				schema,
				first,
				second,
				release_tail: release_tail.clone(),
			}),
			Arc::new(MemoryManager::new(8, 1024 * 1024)),
			store.clone(),
			WorkerId::from_u128(17),
			WorkerEndpoint::new("local"),
		));
		let exchange_id = ExchangeId::new(119);
		let identity = TaskIdentity::new(
			QueryId::from_u128(119),
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Exchange {
				input: Box::new(scan(TableId(1), 1)),
				partition_count: 1,
				key: BoundExprProgram::empty(),
			},
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::ShuffleProducer {
				exchange_id,
				partition_count: PartitionCount::new(1),
				partition_key: BoundExprProgram::empty(),
				publish_mode: crate::distributed::task::ShufflePublishMode::Live,
				runtime_filter_probe_target: None,
			},
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let address = PartitionAddress {
			query_id: identity.query_id,
			exchange_id,
			producer_stage_id: identity.stage_id,
			producer_task_id: identity.task_id,
			attempt_id: identity.attempt_id,
			partition_id: PartitionId::new(0),
		};
		let mut live = store
			.pull_live(address, AttemptId::first())
			.expect("live pull");
		let task = tokio::spawn(async move {
			worker
				.execute_task_local_with_telemetry(&spec, None)
				.await
				.expect("live producer")
		});

		let payload = tokio::time::timeout(Duration::from_secs(1), live.next())
			.await
			.expect("first live payload before scan tail release")
			.expect("payload")
			.expect("payload ok");
		assert_eq!(
			decode_record_batches(&payload.bytes).unwrap()[0].num_rows(),
			2
		);
		release_tail.notify_waiters();
		let report = task.await.expect("producer task");
		let manifest = match report.output {
			Some(TaskCompletionOutput::ShuffleProducer { manifest }) => manifest,
			other => panic!("expected shuffle output, got {other:?}"),
		};
		assert!(report.results.is_empty());
		assert_eq!(
			manifest
				.partitions
				.iter()
				.map(|partition| partition.row_count.get())
				.sum::<u64>(),
			4
		);
		assert_eq!(report.telemetry.counters.emitted_rows, 4);
		assert_eq!(report.telemetry.counters.emitted_batches, 1);
	}

	async fn run_single_partition_live_shuffle_producer(rows: Vec<i64>) -> TaskExecutionReport {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(rows))])
			.expect("live producer batch");
		let worker = ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan { table_data: batch }),
			Arc::new(MemoryManager::new(8, 1024 * 1024)),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(1260),
			WorkerEndpoint::new("local"),
		);
		let spec = TaskSpec {
			identity: TaskIdentity::new(
				QueryId::from_u128(1260),
				StageId::new(0),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Exchange {
				input: Box::new(scan(TableId(1), 1)),
				partition_count: 1,
				key: BoundExprProgram::empty(),
			},
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::ShuffleProducer {
				exchange_id: ExchangeId::new(1260),
				partition_count: PartitionCount::new(1),
				partition_key: BoundExprProgram::empty(),
				publish_mode: crate::distributed::task::ShufflePublishMode::Live,
				runtime_filter_probe_target: None,
			},
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};

		worker
			.execute_task_local_with_telemetry(&spec, None)
			.await
			.expect("live shuffle producer")
	}

	#[tokio::test]
	async fn live_shuffle_producer_returns_no_result_batches() {
		let report = run_single_partition_live_shuffle_producer(vec![1, 2, 3]).await;
		assert!(report.results.is_empty());
		assert!(matches!(
			report.output,
			Some(TaskCompletionOutput::ShuffleProducer { .. })
		));
	}

	#[tokio::test]
	async fn live_shuffle_producer_telemetry_uses_manifest_rows() {
		let report = run_single_partition_live_shuffle_producer(vec![1, 2, 3, 4]).await;
		assert!(report.results.is_empty());
		assert_eq!(report.telemetry.counters.emitted_rows, 4);
		assert_eq!(report.telemetry.counters.emitted_batches, 1);
	}

	#[tokio::test]
	async fn live_shuffle_worker_sends_no_task_batch_for_shuffle_producer() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
		)
		.expect("batch");
		let memory = Arc::new(MemoryManager::new(8, 1024 * 1024));
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan { table_data: batch }),
			memory.clone(),
			Arc::new(InMemoryPartitionStore::new()),
			WorkerId::from_u128(126),
			WorkerEndpoint::new("local"),
		));
		let identity = TaskIdentity::new(
			QueryId::from_u128(126),
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let exchange_id = ExchangeId::new(126);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Exchange {
				input: Box::new(scan(TableId(1), 1)),
				partition_count: 1,
				key: BoundExprProgram::empty(),
			},
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::ShuffleProducer {
				exchange_id,
				partition_count: PartitionCount::new(1),
				partition_key: BoundExprProgram::empty(),
				publish_mode: crate::distributed::task::ShufflePublishMode::Live,
				runtime_filter_probe_target: None,
			},
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let (mut client, server) = test_duplex(1024 * 1024);
		let worker_handle = tokio::spawn(async move { worker.handle_connection(server).await });

		send_payload(
			&mut client,
			MessageKind::StartTask,
			EnvelopeIdentity::task(identity),
			None,
			&StartTaskPayload { spec },
		)
		.await
		.expect("send start task");
		let started = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read task started");
		assert_eq!(started.kind, MessageKind::TaskStarted);
		let complete = read_envelope(&mut client, memory.as_ref())
			.await
			.expect("read task complete");
		assert_eq!(complete.kind, MessageKind::TaskComplete);
		let payload: TaskCompletePayload = decode_payload(&complete.payload).expect("complete");
		let TaskCompletionOutput::ShuffleProducer { manifest } = payload.output else {
			panic!("expected shuffle output");
		};
		assert_eq!(manifest.partitions.len(), 1);
		assert_eq!(manifest.partitions[0].row_count, RowCount::new(3));
		assert_eq!(
			payload.telemetry.expect("telemetry").counters.emitted_rows,
			3
		);

		drop(client);
		worker_handle
			.await
			.expect("worker task")
			.expect("worker ok");
	}

	#[tokio::test]
	async fn scan_pull_pauses_when_live_append_awaits() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let backlog_depth = crate::distributed::partition_store::LIVE_BACKLOG_DEPTH;
		let batches = (0..(backlog_depth + 2))
			.map(|value| {
				RecordBatch::try_new(
					schema.clone(),
					vec![Arc::new(Int64Array::from(vec![value as i64]))],
				)
				.expect("scan batch")
			})
			.collect::<Vec<_>>();
		let yielded_batches = Arc::new(AtomicUsize::new(0));
		let store = Arc::new(InMemoryPartitionStore::new());
		let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(CountingBatchStorageScan {
				schema: schema.clone(),
				batches,
				yielded_batches: yielded_batches.clone(),
			}),
			Arc::new(MemoryManager::new(8, 1024 * 1024)),
			store.clone(),
			WorkerId::from_u128(124),
			WorkerEndpoint::new("local"),
		));
		let exchange_id = ExchangeId::new(124);
		let identity = TaskIdentity::new(
			QueryId::from_u128(124),
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let spec = TaskSpec {
			identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Exchange {
				input: Box::new(scan(TableId(1), 1)),
				partition_count: 1,
				key: BoundExprProgram::empty(),
			},
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::ShuffleProducer {
				exchange_id,
				partition_count: PartitionCount::new(1),
				partition_key: BoundExprProgram::empty(),
				publish_mode: crate::distributed::task::ShufflePublishMode::Live,
				runtime_filter_probe_target: None,
			},
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let address = PartitionAddress {
			query_id: identity.query_id,
			exchange_id,
			producer_stage_id: identity.stage_id,
			producer_task_id: identity.task_id,
			attempt_id: identity.attempt_id,
			partition_id: PartitionId::new(0),
		};
		let mut live = store
			.pull_live(address, AttemptId::first())
			.expect("live pull");
		let producer =
			tokio::spawn(
				async move { worker.execute_task_local_with_telemetry(&spec, None).await },
			);

		let blocked_at = backlog_depth + 1;
		tokio::time::timeout(Duration::from_secs(1), async {
			while yielded_batches.load(Ordering::SeqCst) < blocked_at {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("producer should pull until the first over-depth append blocks");
		assert_eq!(yielded_batches.load(Ordering::SeqCst), blocked_at);
		assert!(
			tokio::time::timeout(Duration::from_millis(50), async {
				while yielded_batches.load(Ordering::SeqCst) == blocked_at {
					tokio::task::yield_now().await;
				}
			})
			.await
			.is_err(),
			"upstream scan must stop pulling while append_live awaits capacity"
		);

		let first = live
			.next()
			.await
			.expect("first live chunk")
			.expect("first live chunk ok");
		assert_eq!(
			decode_record_batches(&first.bytes).unwrap()[0].num_rows(),
			1
		);
		tokio::time::timeout(Duration::from_secs(1), async {
			while yielded_batches.load(Ordering::SeqCst) <= blocked_at {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("producer should resume scanning after the consumer drains one chunk");

		store.cancel_live(address, PartitionMissingReason::WorkerLost);
		let _ = tokio::time::timeout(Duration::from_secs(1), producer)
			.await
			.expect("producer should wake after live cancellation")
			.expect("producer task join");
	}

	#[tokio::test]
	async fn live_consumer_does_not_materialize_all_shuffle_input_before_execution() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64, 2]))])
			.expect("batch");
		let store = Arc::new(InMemoryPartitionStore::new());
		let exchange_id = ExchangeId::new(120);
		let address = PartitionAddress {
			query_id: QueryId::from_u128(120),
			exchange_id,
			producer_stage_id: StageId::new(0),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::first(),
			partition_id: PartitionId::new(0),
		};
		store.open_live(address, batch.schema()).expect("open live");
		let bytes = encode_record_batch(&batch).expect("encode");
		store
			.append_live(PartitionPayload::new(
				address,
				bytes.clone(),
				RowCount::new(2),
				ArrowIpcDigest::new(wendelon::hash::blake3::digest(&bytes)),
			))
			.await
			.expect("append live");
		let worker = ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan {
				table_data: RecordBatch::new_empty(batch.schema()),
			}),
			Arc::new(MemoryManager::new(8, 1024 * 1024)),
			store,
			WorkerId::from_u128(18),
			WorkerEndpoint::new("local"),
		);
		let scan = scan(
			crate::distributed::task::shuffle_input_table_id(exchange_id),
			2,
		);
		let spec = TaskSpec {
			identity: TaskIdentity::new(
				QueryId::from_u128(120),
				StageId::new(1),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: Some(PartitionId::new(0)),
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Take {
				input: Box::new(scan),
				limit: 1,
				output_schema: batch.schema(),
			},
			inputs: vec![TaskInputBinding::ShuffleConsumer {
				exchange_id,
				producer_stage_id: StageId::new(0),
				partition_id: PartitionId::new(0),
				producer_partitions: vec![ShufflePartitionRef::Live(LiveProducerPartitionRef {
					address,
					worker_id: WorkerId::from_u128(17),
					endpoint: WorkerEndpoint::new("local"),
				})],
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};

		let report = tokio::time::timeout(
			Duration::from_secs(1),
			worker.execute_task_local_with_telemetry(&spec, None),
		)
		.await
		.expect("consumer should not wait for live seal")
		.expect("live consumer");

		assert_eq!(report.results.len(), 1);
		assert_eq!(report.results[0].num_rows(), 1);
	}

	#[tokio::test]
	async fn multi_upstream_streamable_both_worker_uses_live_input_storage_scan() {
		let rows = execute_live_hash_join_kind(JoinKind::Inner).await;

		assert_eq!(rows, 1);
	}

	#[tokio::test]
	async fn multi_upstream_streamable_both_all_hashpartitioned_kinds_execute_correctly() {
		for kind in [
			JoinKind::Inner,
			JoinKind::LeftOuter,
			JoinKind::RightOuter,
			JoinKind::FullOuter,
			JoinKind::LeftSemi,
			JoinKind::RightSemi,
			JoinKind::LeftAnti,
			JoinKind::RightAnti,
		] {
			let rows = execute_live_hash_join_kind(kind).await;

			assert_eq!(rows, expected_live_hash_join_rows(kind), "{kind:?}");
		}
	}

	#[tokio::test]
	async fn execution_plan_join_still_rejected_by_drive_streamable_plan() {
		let left = scan(TableId(1), 41);
		let right = scan(TableId(2), 42);
		let plan = ExecutionPlan::Join {
			replay_id: JoinReplayId::SYNTHETIC,
			replay_eligibility: BroadcastReplayEligibility::Terminal,
			left: Box::new(left.clone()),
			right: Box::new(right.clone()),
			kind: JoinKind::Inner,
			left_keys: vec![ColumnOrdinal(0)],
			right_keys: vec![ColumnOrdinal(0)],
			match_filter: None,
			null_safe_keys: false,
			strategy: JoinStrategy::HashPartitioned,
			output_schema: crate::binder::join_schema(
				JoinKind::Inner,
				&left.schema(),
				&right.schema(),
			),
		};
		let storage = Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(left.schema()),
		});
		let executor = Executor::with_context(storage, ExecutionContext::local_test());
		let mut collect = |_batch: RecordBatch| -> Result<bool, QueryError> { Ok(true) };
		let mut sink = SyncStreamableBatchSink::new(&mut collect);

		let err = drive_streamable_plan(&plan, &executor, None, &mut sink)
			.await
			.expect_err("join must stay rejected by streamable output path");

		assert!(matches!(
			err,
			QueryError::Internal { message } if message == "internal: non-streamable plan reached live stream path"
		));
	}

	async fn execute_live_hash_join_kind(kind: JoinKind) -> usize {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let left_batch = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
		)
		.expect("left batch");
		let right_batch = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![2_i64, 3]))],
		)
		.expect("right batch");
		let store = Arc::new(InMemoryPartitionStore::new());
		let query_id = QueryId::from_u128(123_000 + kind as u128);
		let left_exchange_id = ExchangeId::new(1239);
		let right_exchange_id = ExchangeId::new(1240);
		let left_address = PartitionAddress {
			query_id,
			exchange_id: left_exchange_id,
			producer_stage_id: StageId::new(0),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::first(),
			partition_id: PartitionId::new(0),
		};
		let right_address = PartitionAddress {
			query_id,
			exchange_id: right_exchange_id,
			producer_stage_id: StageId::new(1),
			producer_task_id: TaskId::new(0),
			attempt_id: AttemptId::first(),
			partition_id: PartitionId::new(0),
		};
		let endpoint = WorkerEndpoint::new("local");
		let worker_id = WorkerId::from_u128(23);
		seed_live_partition(
			store.as_ref(),
			left_address,
			&left_batch,
			worker_id,
			endpoint.clone(),
		)
		.await;
		seed_live_partition(
			store.as_ref(),
			right_address,
			&right_batch,
			worker_id,
			endpoint.clone(),
		)
		.await;
		let worker = ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan {
				table_data: RecordBatch::new_empty(schema.clone()),
			}),
			Arc::new(MemoryManager::new(8, 1024 * 1024)),
			store,
			worker_id,
			endpoint.clone(),
		);
		let left = scan(shuffle_input_table_id(left_exchange_id), 43);
		let right = scan(shuffle_input_table_id(right_exchange_id), 44);
		let spec = TaskSpec {
			identity: TaskIdentity::new(
				query_id,
				StageId::new(2),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: Some(PartitionId::new(0)),
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Join {
				replay_id: JoinReplayId::SYNTHETIC,
				replay_eligibility: BroadcastReplayEligibility::Terminal,
				left: Box::new(left.clone()),
				right: Box::new(right.clone()),
				kind,
				left_keys: vec![ColumnOrdinal(0)],
				right_keys: vec![ColumnOrdinal(0)],
				match_filter: None,
				null_safe_keys: false,
				strategy: JoinStrategy::HashPartitioned,
				output_schema: crate::binder::join_schema(kind, &left.schema(), &right.schema()),
			},
			inputs: vec![
				TaskInputBinding::ShuffleConsumer {
					exchange_id: left_exchange_id,
					producer_stage_id: StageId::new(0),
					partition_id: PartitionId::new(0),
					producer_partitions: vec![ShufflePartitionRef::Live(
						LiveProducerPartitionRef {
							address: left_address,
							worker_id,
							endpoint: endpoint.clone(),
						},
					)],
				},
				TaskInputBinding::ShuffleConsumer {
					exchange_id: right_exchange_id,
					producer_stage_id: StageId::new(1),
					partition_id: PartitionId::new(0),
					producer_partitions: vec![ShufflePartitionRef::Live(
						LiveProducerPartitionRef {
							address: right_address,
							worker_id,
							endpoint,
						},
					)],
				},
			],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};

		let report = tokio::time::timeout(
			Duration::from_secs(1),
			worker.execute_task_local_with_telemetry(&spec, None),
		)
		.await
		.expect("live hash join should finish from sealed live chunks")
		.expect("live hash join");

		report.results.iter().map(RecordBatch::num_rows).sum()
	}

	async fn seed_live_partition(
		store: &InMemoryPartitionStore,
		address: PartitionAddress,
		batch: &RecordBatch,
		worker_id: WorkerId,
		endpoint: WorkerEndpoint,
	) {
		store.open_live(address, batch.schema()).expect("open live");
		let bytes = encode_record_batch(batch).expect("encode live batch");
		let payload = PartitionPayload::new(
			address,
			bytes.clone(),
			RowCount::new(u64::try_from(batch.num_rows()).expect("row count fits u64")),
			ArrowIpcDigest::new(wendelon::hash::blake3::digest(&bytes)),
		);
		store
			.append_live(payload.clone())
			.await
			.expect("append live");
		store
			.seal_live(PartitionManifest {
				query_id: address.query_id,
				stage_id: address.producer_stage_id,
				task_id: address.producer_task_id,
				attempt_id: address.attempt_id,
				exchange_id: address.exchange_id,
				producer_worker_id: worker_id,
				producer_endpoint: endpoint,
				partitions: vec![payload.entry()],
				runtime_filter_fragment: None,
				backend: PartitionBackend::InMemory,
			})
			.expect("seal live");
	}

	fn expected_live_hash_join_rows(kind: JoinKind) -> usize {
		match kind {
			JoinKind::Inner => 1,
			JoinKind::LeftOuter => 2,
			JoinKind::RightOuter => 2,
			JoinKind::FullOuter => 3,
			JoinKind::LeftSemi => 1,
			JoinKind::RightSemi => 1,
			JoinKind::LeftAnti => 1,
			JoinKind::RightAnti => 1,
			JoinKind::Cross => {
				unreachable!(
					"CROSS is broadcast-only; not exercised by the live hash-join-kinds test"
				)
			}
		}
	}

	#[tokio::test]
	async fn downstream_take_cancels_live_shuffle_and_stops_upstream_scan() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let first = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1_i64, 2]))],
		)
		.expect("first batch");
		let second = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![3_i64, 4]))],
		)
		.expect("second batch");
		let second_emitted = Arc::new(AtomicBool::new(false));
		let store = Arc::new(InMemoryPartitionStore::new());
		let producer_worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
			Arc::new(CancellationAwareTwoBatchStorageScan {
				schema: schema.clone(),
				first,
				second,
				second_emitted: second_emitted.clone(),
			}),
			Arc::new(MemoryManager::new(8, 1024 * 1024)),
			store.clone(),
			WorkerId::from_u128(19),
			WorkerEndpoint::new("local"),
		));
		let consumer_worker = ToronWorker::with_partition_store_and_endpoint(
			Arc::new(InMemoryStorageScan {
				table_data: RecordBatch::new_empty(schema.clone()),
			}),
			Arc::new(MemoryManager::new(8, 1024 * 1024)),
			store,
			WorkerId::from_u128(20),
			WorkerEndpoint::new("local"),
		);
		let query_id = QueryId::from_u128(119_001);
		let exchange_id = ExchangeId::new(121);
		let producer_identity = TaskIdentity::new(
			query_id,
			StageId::new(0),
			TaskId::new(0),
			AttemptId::first(),
		);
		let producer_spec = TaskSpec {
			identity: producer_identity,
			partition: None,
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Exchange {
				input: Box::new(scan(TableId(1), 3)),
				partition_count: 1,
				key: BoundExprProgram::empty(),
			},
			inputs: vec![TaskInputBinding::Scan {
				share: None,
				runtime_filter: None,
			}],
			output: TaskOutputBinding::ShuffleProducer {
				exchange_id,
				partition_count: PartitionCount::new(1),
				partition_key: BoundExprProgram::empty(),
				publish_mode: crate::distributed::task::ShufflePublishMode::Live,
				runtime_filter_probe_target: None,
			},
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};
		let address = PartitionAddress {
			query_id,
			exchange_id,
			producer_stage_id: producer_identity.stage_id,
			producer_task_id: producer_identity.task_id,
			attempt_id: producer_identity.attempt_id,
			partition_id: PartitionId::new(0),
		};
		let downstream = DownstreamAttemptRegistry::with_default_limits(None);
		let producer = {
			let producer_worker = producer_worker.clone();
			let producer_spec = producer_spec.clone();
			let downstream_cancellation = downstream.context();
			tokio::spawn(async move {
				producer_worker
					.execute_task_local_with_telemetry(
						&producer_spec,
						Some(downstream_cancellation),
					)
					.await
			})
		};
		let scan = scan(shuffle_input_table_id(exchange_id), 4);
		let consumer_spec = TaskSpec {
			identity: TaskIdentity::new(
				query_id,
				StageId::new(1),
				TaskId::new(0),
				AttemptId::first(),
			),
			partition: Some(PartitionId::new(0)),
			context: crate::distributed::context::TaskExecutionContext::local_test(),
			join_runtime_observation_mode: JoinRuntimeObservationMode::Disabled,
			plan: ExecutionPlan::Take {
				input: Box::new(scan),
				limit: 1,
				output_schema: schema,
			},
			inputs: vec![TaskInputBinding::ShuffleConsumer {
				exchange_id,
				producer_stage_id: StageId::new(0),
				partition_id: PartitionId::new(0),
				producer_partitions: vec![ShufflePartitionRef::Live(LiveProducerPartitionRef {
					address,
					worker_id: WorkerId::from_u128(19),
					endpoint: WorkerEndpoint::new("local"),
				})],
			}],
			output: TaskOutputBinding::FinalResult,
			budget: TaskBudget::from_query_budget(QueryBudget::test_default()),
			trace: None,
		};

		let consumer_report = tokio::time::timeout(
			Duration::from_secs(1),
			consumer_worker.execute_task_local_with_telemetry(&consumer_spec, None),
		)
		.await
		.expect("consumer should finish from the first live chunk")
		.expect("consumer report");
		assert_eq!(consumer_report.results.len(), 1);
		assert_eq!(consumer_report.results[0].num_rows(), 1);

		let producer_error = tokio::time::timeout(Duration::from_secs(1), producer)
			.await
			.expect("producer should observe downstream cancellation")
			.expect("producer task join")
			.err()
			.expect("producer scan should be cancelled");
		match producer_error {
			QueryError::Storage(StorageError::Cancelled)
			| QueryError::Execution(ExecutionError::Storage(StorageError::Cancelled)) => {}
			other => panic!("unexpected producer error: {other:?}"),
		}
		assert!(
			!second_emitted.load(Ordering::SeqCst),
			"producer must not emit the second scan batch after downstream take finishes"
		);
	}

	fn scan(table_id: TableId, object_byte: u8) -> ExecutionPlan {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let descriptor = TableSchemaDescriptor::new(
			TableObjectId::new([object_byte; 16]),
			1,
			"default",
			"broadcast_cap_test",
			schema.as_ref(),
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor");
		ExecutionPlan::Scan {
			local_table_id: table_id,
			table: descriptor.table_object_id,
			fingerprint: descriptor.physical_descriptor_fingerprint,
			schema,
			projection: None,
			pbc_program: None,
			row_identity: crate::storage::RowIdentityProjection::None,
			row_limit: None,
			profile_hint: QueryProfileHint::Scan,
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
}

type StreamableBatchFuture<'a> =
	std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, QueryError>> + Send + 'a>>;

trait StreamableBatchSink: Send {
	fn emit<'a>(&'a mut self, batch: RecordBatch) -> StreamableBatchFuture<'a>;

	fn emitted_rows(&self) -> u64 {
		0
	}

	fn emitted_batches(&self) -> u64 {
		0
	}

	fn batch_encode_micros(&self) -> u64 {
		0
	}

	fn batch_send_micros(&self) -> u64 {
		0
	}
}

struct LiveAppendStreamableBatchSink<'a> {
	executor: &'a Executor,
	partition_store: Arc<dyn PartitionStore>,
	addresses: &'a [PartitionAddress],
	partition_count: PartitionCount,
	partition_key: &'a BoundExprProgram,
	runtime_filter_builder: Option<RuntimeFilterFragmentBuilder>,
	partition_row_counts: Vec<u64>,
	partition_chunk_counts: Vec<u64>,
	emitted_rows: u64,
	emitted_batches: u64,
}

impl StreamableBatchSink for LiveAppendStreamableBatchSink<'_> {
	fn emit<'a>(&'a mut self, batch: RecordBatch) -> StreamableBatchFuture<'a> {
		Box::pin(async move {
			let partitioned_batches = partition_record_batch(
				self.executor,
				&batch,
				self.partition_count.get(),
				self.partition_key,
			)?;
			if let Some(builder) = &mut self.runtime_filter_builder {
				builder.push_batch(&batch)?;
			}
			for (partition, partition_batch) in partitioned_batches.into_iter().enumerate() {
				let Some(partition_batch) = partition_batch else {
					continue;
				};
				let row_count =
					u64::try_from(partition_batch.num_rows()).expect("row count fits u64");
				let bytes = encode_record_batch(&partition_batch)?;
				let digest = ArrowIpcDigest::new(wendelon::hash::blake3::digest(&bytes));
				let payload = PartitionPayload::new(
					self.addresses[partition],
					bytes,
					RowCount::new(row_count),
					digest,
				);
				self.partition_store
					.append_live(payload)
					.await
					.map_err(partition_store_publish_error)?;
				self.partition_row_counts[partition] =
					self.partition_row_counts[partition].saturating_add(row_count);
				self.partition_chunk_counts[partition] =
					self.partition_chunk_counts[partition].saturating_add(1);
				self.emitted_rows = self.emitted_rows.saturating_add(row_count);
				self.emitted_batches = self.emitted_batches.saturating_add(1);
			}
			Ok(true)
		})
	}
}

struct SyncStreamableBatchSink<F> {
	on_batch: F,
}

impl<F> SyncStreamableBatchSink<F> {
	fn new(on_batch: F) -> Self {
		Self { on_batch }
	}
}

impl<F> StreamableBatchSink for SyncStreamableBatchSink<F>
where
	F: FnMut(RecordBatch) -> Result<bool, QueryError> + Send,
{
	fn emit<'a>(&'a mut self, batch: RecordBatch) -> StreamableBatchFuture<'a> {
		let result = (self.on_batch)(batch);
		Box::pin(async move { result })
	}
}

struct FilterStreamableBatchSink<'a, 'b> {
	executor: &'a Executor,
	predicate: &'a BoundExprProgram,
	disposition: &'a FilterDisposition,
	downstream: &'b mut dyn StreamableBatchSink,
}

impl StreamableBatchSink for FilterStreamableBatchSink<'_, '_> {
	fn emit<'a>(&'a mut self, batch: RecordBatch) -> StreamableBatchFuture<'a> {
		Box::pin(async move {
			if *self.disposition == FilterDisposition::FullyPushed {
				return self.downstream.emit(batch).await;
			}
			for filtered in adapter_access::filter_batches_with_bound_predicate(
				self.executor,
				self.predicate,
				vec![batch],
				"filter predicate",
			)? {
				if filtered.num_rows() > 0 && !self.downstream.emit(filtered).await? {
					return Ok(false);
				}
			}
			Ok(true)
		})
	}
}

struct ProjectStreamableBatchSink<'a, 'b> {
	executor: &'a Executor,
	exprs: &'a BoundExprProgram,
	output_schema: &'a SchemaRef,
	downstream: &'b mut dyn StreamableBatchSink,
}

impl StreamableBatchSink for ProjectStreamableBatchSink<'_, '_> {
	fn emit<'a>(&'a mut self, batch: RecordBatch) -> StreamableBatchFuture<'a> {
		Box::pin(async move {
			let cols = self.executor.evaluate_bound_program(self.exprs, &batch)?;
			self.downstream
				.emit(RecordBatch::try_new(self.output_schema.clone(), cols)?)
				.await
		})
	}
}

struct TakeStreamableBatchSink<'a> {
	remaining: usize,
	downstream: &'a mut dyn StreamableBatchSink,
}

impl StreamableBatchSink for TakeStreamableBatchSink<'_> {
	fn emit<'a>(&'a mut self, batch: RecordBatch) -> StreamableBatchFuture<'a> {
		Box::pin(async move {
			if self.remaining == 0 {
				return Ok(false);
			}
			let batch = if batch.num_rows() > self.remaining {
				batch.slice(0, self.remaining)
			} else {
				batch
			};
			self.remaining = self.remaining.saturating_sub(batch.num_rows());
			if batch.num_rows() > 0 && !self.downstream.emit(batch).await? {
				return Ok(false);
			}
			Ok(self.remaining > 0)
		})
	}
}

struct WorkerTaskBatchSink<'a, S> {
	stream: &'a mut S,
	identity: TaskIdentity,
	signal: TaskCancellationSignal,
	next_seq: u64,
	emitted_rows: u64,
	emitted_batches: u64,
	batch_encode_micros: u64,
	batch_send_micros: u64,
}

impl<'a, S> WorkerTaskBatchSink<'a, S> {
	fn new(stream: &'a mut S, identity: TaskIdentity, signal: TaskCancellationSignal) -> Self {
		Self {
			stream,
			identity,
			signal,
			next_seq: 0,
			emitted_rows: 0,
			emitted_batches: 0,
			batch_encode_micros: 0,
			batch_send_micros: 0,
		}
	}
}

impl<S> StreamableBatchSink for WorkerTaskBatchSink<'_, S>
where
	S: tokio::io::AsyncWrite + Unpin + Send,
{
	fn emit<'a>(&'a mut self, batch: RecordBatch) -> StreamableBatchFuture<'a> {
		Box::pin(async move {
			if self.signal.is_cancelled() {
				return Err(cancelled_task_error());
			}
			let stream_seq = StreamSeq::new(self.next_seq);
			self.next_seq = self.next_seq.saturating_add(1);
			let batch_encode_started = Instant::now();
			let encoded_batch = encode_record_batch(&batch)?;
			self.batch_encode_micros = self
				.batch_encode_micros
				.saturating_add(duration_micros(batch_encode_started));
			let batch_send_started = Instant::now();
			send_payload(
				self.stream,
				MessageKind::TaskBatch,
				EnvelopeIdentity::task(self.identity),
				Some(stream_seq),
				&TaskBatchPayload {
					identity: self.identity,
					stream_seq,
					payload: ArrowIpcBytes::new(encoded_batch),
				},
			)
			.await?;
			self.batch_send_micros = self
				.batch_send_micros
				.saturating_add(duration_micros(batch_send_started));
			self.emitted_rows = self.emitted_rows.saturating_add(
				u64::try_from(batch.num_rows()).expect("record batch row count fits u64"),
			);
			self.emitted_batches = self.emitted_batches.saturating_add(1);
			Ok(true)
		})
	}

	fn emitted_rows(&self) -> u64 {
		self.emitted_rows
	}

	fn emitted_batches(&self) -> u64 {
		self.emitted_batches
	}

	fn batch_encode_micros(&self) -> u64 {
		self.batch_encode_micros
	}

	fn batch_send_micros(&self) -> u64 {
		self.batch_send_micros
	}
}

fn drive_streamable_plan<'a>(
	plan: &'a ExecutionPlan,
	executor: &'a Executor,
	morsel: Option<(MorselId, u32)>,
	on_batch: &'a mut dyn StreamableBatchSink,
) -> StreamableBatchFuture<'a> {
	Box::pin(async move {
		match plan {
			ExecutionPlan::Scan {
				local_table_id,
				table,
				fingerprint,
				projection,
				pbc_program,
				row_limit,
				row_identity,
				profile_hint,
				..
			} => {
				if *row_limit == Some(0) {
					return Ok(true);
				}
				let context = executor.context();
				let mut req = ScanRequest::unfenced(
					context.session_id,
					context.query_id,
					context.tenant_id,
					*local_table_id,
					crate::storage::ScanTablePin {
						table_object_id: *table,
						physical_descriptor_fingerprint: *fingerprint,
					},
					context.read_bound,
					*row_identity,
				);
				req.projected_columns = projection.clone();
				req.pbc_predicate = pbc_program.as_ref().map(|program| program.0.clone());
				req.runtime_filter = context.runtime_filter.clone();
				req.profile_hint = Some(*profile_hint);
				req.trace_context = context.trace_context;
				req.morsel = morsel;
				req.row_limit = *row_limit;
				req.downstream_cancellation = context.downstream_cancellation.clone();
				req.deadline = context.deadline;
				let stream = adapter_access::open_scan(executor, req).await?;
				let mut stream = stream;
				let mut rows = 0usize;
				while let Some(batch) = stream.next().await {
					let mut batch = batch?;
					if let Some(limit) = row_limit {
						if rows >= *limit {
							break;
						}
						if batch.num_rows() > limit.saturating_sub(rows) {
							batch = batch.slice(0, limit.saturating_sub(rows));
						}
						rows = rows.saturating_add(batch.num_rows());
					}
					if batch.num_rows() == 0 {
						continue;
					}
					if !on_batch.emit(batch).await? {
						return Ok(false);
					}
				}
				Ok(true)
			}
			ExecutionPlan::Filter {
				input,
				predicate,
				disposition,
			} => {
				let mut filter_batch = FilterStreamableBatchSink {
					executor,
					predicate,
					disposition,
					downstream: on_batch,
				};
				drive_streamable_plan(input, executor, morsel, &mut filter_batch).await
			}
			ExecutionPlan::Project {
				input,
				exprs,
				output_schema,
			} => {
				let mut project_batch = ProjectStreamableBatchSink {
					executor,
					exprs,
					output_schema,
					downstream: on_batch,
				};
				drive_streamable_plan(input, executor, morsel, &mut project_batch).await
			}
			ExecutionPlan::Take {
				input,
				limit,
				output_schema,
			} => {
				if *limit == 0 {
					let empty = RecordBatch::new_empty(output_schema.clone());
					let _ = on_batch.emit(empty).await?;
					return Ok(false);
				}
				let mut take_batch = TakeStreamableBatchSink {
					remaining: *limit,
					downstream: on_batch,
				};
				drive_streamable_plan(input, executor, morsel, &mut take_batch).await
			}
			ExecutionPlan::Exchange { .. }
			| ExecutionPlan::Union { .. }
			| ExecutionPlan::Sort { .. }
		| ExecutionPlan::Window { .. }
		| ExecutionPlan::Aggregate { .. }
		| ExecutionPlan::KernelDensity { .. }
		| ExecutionPlan::Join { .. }
			| ExecutionPlan::Repeat { .. }
			| ExecutionPlan::EmptyRelation { .. }
			| ExecutionPlan::SystemTable { .. }
			| ExecutionPlan::CreateTable { .. }
			| ExecutionPlan::CreateLogicalType { .. }
			| ExecutionPlan::CreateTableAsSelect { .. }
			| ExecutionPlan::DropTable { .. }
			| ExecutionPlan::Delete { .. }
			| ExecutionPlan::Update { .. }
			| ExecutionPlan::Insert { .. }
			| ExecutionPlan::InsertSelect { .. }
			// ADR 255: a recursive CTE is a materializing fixpoint, not streamable — it runs through
			// the buffered executor path (`execute_recursive_cte`), never this live-stream driver.
			| ExecutionPlan::RecursiveCte { .. }
			| ExecutionPlan::RecursiveRef { .. }
			| ExecutionPlan::Range { .. } => Err(QueryError::Internal {
				message: "internal: non-streamable plan reached live stream path".to_string(),
			}),
		}
	})
}

fn partition_record_batch(
	executor: &Executor,
	batch: &RecordBatch,
	partition_count: u32,
	key: &BoundExprProgram,
) -> Result<Vec<Option<RecordBatch>>, QueryError> {
	let key_arrays = executor.evaluate_bound_program(key, batch)?;
	let mut builders: Vec<Vec<u32>> = (0..partition_count).map(|_| Vec::new()).collect();
	for row in 0..batch.num_rows() {
		let bucket = toron_core::exec::partition_bucket(&key_arrays, row, partition_count)?;
		builders[bucket].push(row as u32);
	}
	builders
		.into_iter()
		.map(|indices| {
			if indices.is_empty() {
				return Ok(None);
			}
			let indices_arr = arrow::array::UInt32Array::from(indices);
			let cols = batch
				.columns()
				.iter()
				.map(|col| arrow::compute::take(col, &indices_arr, None))
				.collect::<Result<Vec<ArrayRef>, _>>()?;
			Ok(Some(RecordBatch::try_new(batch.schema(), cols)?))
		})
		.collect()
}

#[derive(Clone)]
struct ScanOverride {
	schema: SchemaRef,
	batches: Vec<RecordBatch>,
}

#[derive(Clone)]
struct LiveScanOverride {
	schema: SchemaRef,
	partitions: Vec<LiveProducerPartitionRef>,
}

struct TaskInputStorageScan {
	base: Arc<dyn StorageScan>,
	overrides: HashMap<TableId, ScanOverride>,
	legacy_single_override: Option<ScanOverride>,
}

struct LiveInputStorageScan {
	/// ADR 551: splits a live poll into pull/wait (`shuffle`) and decode
	/// (`transport`). Once the poll returns, the two are one interval that
	/// belongs to neither component.
	scan_meter: crate::scan_metering::ScanMeter,
	base: Arc<dyn StorageScan>,
	partition_store: Arc<dyn PartitionStore>,
	live_overrides: HashMap<TableId, LiveScanOverride>,
}

#[async_trait::async_trait]
impl StorageScan for TaskInputStorageScan {
	async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
		if let Some(override_entry) = self.overrides.get(&request.table_id) {
			return Ok(ScanStream::from_batches(
				override_entry.schema.clone(),
				request.session_id,
				request.query_id,
				crate::storage::ScanOrigin::MaterializedExchangeInput,
				override_entry.batches.clone(),
			));
		}
		if let Some(override_entry) = &self.legacy_single_override {
			return Ok(ScanStream::from_batches(
				override_entry.schema.clone(),
				request.session_id,
				request.query_id,
				crate::storage::ScanOrigin::MaterializedExchangeInput,
				override_entry.batches.clone(),
			));
		}

		self.base.scan(request).await
	}
}

#[async_trait::async_trait]
impl StorageScan for LiveInputStorageScan {
	async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
		if let Some(override_entry) = self.live_overrides.get(&request.table_id) {
			let schema = override_entry.schema.clone();
			let session_id = request.session_id;
			let query_id = request.query_id;
			let partitions = override_entry.partitions.clone();
			let partition_store = self.partition_store.clone();
			let stream = futures::stream::unfold(
				LiveScanState {
					partition_store,
					partitions,
					next_partition: 0,
					current: None,
					pending: VecDeque::new(),
					meter: self.scan_meter.clone(),
				},
				|mut state| async move {
					loop {
						if let Some(batch) = state.pending.pop_front() {
							return Some((Ok(batch), state));
						}
						if state.current.is_none() {
							let partition = state.partitions.get(state.next_partition)?.clone();
							state.next_partition += 1;
							// Acquiring the producer stream is waiting on the exchange.
							let opened = state.meter.interval_opened();
							let pulled = state
								.partition_store
								.pull_live(partition.address, partition.address.attempt_id);
							state.meter.close_live_pull_wait(opened);
							match pulled {
								Ok(stream) => state.current = Some(stream),
								Err(reason) => {
									return Some((
										Err(storage_error_from_partition_missing(reason)),
										state,
									));
								}
							}
						}
						let current = state.current.as_mut().expect("current live stream");
						// Waiting for the next payload is `shuffle`; turning its bytes
						// into batches is `transport`. Timed separately here because
						// this is the last point at which they are separable.
						let wait_opened = state.meter.interval_opened();
						let delivered = current.next().await;
						state.meter.close_live_pull_wait(wait_opened);
						match delivered {
							Some(Ok(payload)) => {
								let decode_opened = state.meter.interval_opened();
								let decoded = decode_record_batches(&payload.bytes);
								state.meter.close_live_decode(decode_opened);
								match decoded {
									Ok(batches) => state.pending.extend(batches),
									Err(error) => {
										return Some((
											Err(storage_error_from_query_error(error.into())),
											state,
										));
									}
								}
							}
							Some(Err(reason)) => {
								return Some((
									Err(storage_error_from_partition_missing(reason)),
									state,
								));
							}
							None => state.current = None,
						}
					}
				},
			)
			.boxed();
			return Ok(ScanStream::new(
				schema,
				session_id,
				query_id,
				crate::storage::ScanOrigin::LiveExchangeInput,
				stream,
			));
		}
		self.base.scan(request).await
	}
}

struct LiveScanState {
	partition_store: Arc<dyn PartitionStore>,
	partitions: Vec<LiveProducerPartitionRef>,
	next_partition: usize,
	current: Option<crate::distributed::partition_store::LivePartitionStream>,
	pending: VecDeque<RecordBatch>,
	meter: crate::scan_metering::ScanMeter,
}

fn live_scan_overrides(spec: &TaskSpec) -> HashMap<TableId, LiveScanOverride> {
	let mut overrides = HashMap::new();
	for input in &spec.inputs {
		let TaskInputBinding::ShuffleConsumer {
			exchange_id,
			producer_partitions,
			..
		} = input
		else {
			continue;
		};
		let partitions = producer_partitions
			.iter()
			.filter_map(|partition| match partition {
				ShufflePartitionRef::Live(live) => Some(live.clone()),
				ShufflePartitionRef::Sealed(_) => None,
			})
			.collect::<Vec<_>>();
		if partitions.is_empty() {
			continue;
		}
		let table_id = shuffle_input_table_id(*exchange_id);
		let schema =
			scan_schema_for_table_id(&spec.plan, table_id).unwrap_or_else(|| spec.plan.schema());
		overrides.insert(table_id, LiveScanOverride { schema, partitions });
	}
	overrides
}

fn legacy_single_shuffle_override(
	plan: &ExecutionPlan,
	overrides: &HashMap<TableId, ScanOverride>,
) -> Option<ScanOverride> {
	if overrides.len() != 1 {
		return None;
	}
	if overrides
		.keys()
		.any(|table_id| scan_schema_for_table_id(plan, *table_id).is_some())
	{
		return None;
	}
	overrides.values().next().cloned()
}

fn scan_schema_for_table_id(plan: &ExecutionPlan, table_id: TableId) -> Option<SchemaRef> {
	match plan {
		ExecutionPlan::Scan {
			local_table_id,
			schema,
			..
		} if *local_table_id == table_id => Some(schema.clone()),
		ExecutionPlan::Filter { input, .. }
		| ExecutionPlan::Project { input, .. }
		| ExecutionPlan::Aggregate { input, .. }
		| ExecutionPlan::KernelDensity { input, .. }
		| ExecutionPlan::Exchange { input, .. }
		| ExecutionPlan::Sort { input, .. }
		| ExecutionPlan::Window { input, .. }
		| ExecutionPlan::Take { input, .. }
		| ExecutionPlan::Repeat { input, .. } => scan_schema_for_table_id(input, table_id),
		ExecutionPlan::Join { left, right, .. } => scan_schema_for_table_id(left, table_id)
			.or_else(|| scan_schema_for_table_id(right, table_id)),
		ExecutionPlan::Union { left, right, .. } => scan_schema_for_table_id(left, table_id)
			.or_else(|| scan_schema_for_table_id(right, table_id)),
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
		// ADR 255: a recursive CTE is one self-contained local node — opaque to these plan walkers.
		| ExecutionPlan::RecursiveCte { .. }
		| ExecutionPlan::RecursiveRef { .. }
		| ExecutionPlan::Range { .. } => None,
	}
}

pub struct ToronCoordinator {
	memory: Arc<MemoryManager>,
	query_lease_term_millis: u64,
}

#[derive(Debug)]
pub struct RemoteTaskCompletion {
	pub batches: Vec<RecordBatch>,
	pub output: TaskCompletionOutput,
	pub telemetry: TaskTelemetry,
}

/// ADR 0633: one attempt's own record that it passed a final batch on to the caller. The
/// dispatcher owns it and not the attempt's future, because a stopped query drops that future
/// with whatever it knew.
#[derive(Debug, Default)]
pub struct AttemptRows {
	passed_on: AtomicBool,
}

impl AttemptRows {
	fn note_passed_on(&self) {
		self.passed_on.store(true, Ordering::SeqCst);
	}

	pub fn passed_on(&self) -> RowsPassedOn {
		if self.passed_on.load(Ordering::SeqCst) {
			RowsPassedOn::Yes
		} else {
			RowsPassedOn::No
		}
	}
}

pub struct NetworkTaskDispatcher<Transport> {
	coordinator: ToronCoordinator,
	transport: Transport,
	active_query: Option<ActiveQueryHandle>,
	final_result_sender: Option<mpsc::Sender<Result<RecordBatch, QueryError>>>,
	final_result_batch_sent: Option<Arc<AtomicBool>>,
	/// ADR 626: the recovery experiment. `None` (the default) leaves dispatch dials unbounded.
	recovery: Option<crate::distributed::recovery::RecoveryExperiment>,
}

impl<Transport> NetworkTaskDispatcher<Transport> {
	pub fn new(memory: Arc<MemoryManager>, transport: Transport) -> Self {
		Self {
			coordinator: ToronCoordinator::new(memory),
			transport,
			active_query: None,
			final_result_sender: None,
			final_result_batch_sent: None,
			recovery: None,
		}
	}

	/// ADR 626: bound the coordinator's dispatch dial by `H` and make liveness failures a typed,
	/// coordinator-local `WorkerUnreachable`.
	pub fn with_recovery_experiment(
		mut self,
		experiment: crate::distributed::recovery::RecoveryExperiment,
	) -> Self {
		self.recovery = Some(experiment);
		self
	}

	pub fn with_active_query(mut self, active_query: Option<ActiveQueryHandle>) -> Self {
		self.active_query = active_query;
		self
	}

	pub fn with_final_result_sender(
		mut self,
		sender: Option<mpsc::Sender<Result<RecordBatch, QueryError>>>,
		batch_sent: Option<Arc<AtomicBool>>,
	) -> Self {
		self.final_result_sender = sender;
		self.final_result_batch_sent = batch_sent;
		self
	}
}

/// ADR 628 B1.C: one dispatch's view of the query's reliance on its worker. It holds the dispatch's
/// issuance ticket (released when the dispatch ends, including on cancellation) and the dispatch's
/// whole-handshake deadline (connect plus lease handshake; never task execution).
pub struct DispatchLease {
	pub reliance: Arc<crate::distributed::query_reliance::QueryReliance>,
	pub worker: crate::distributed::identity::WorkerId,
	/// The whole-handshake budget as a tokio deadline (bounds the waiting only).
	pub whole_deadline: tokio::time::Instant,
	/// The same budget on the boot clock, from the dial gate's sample. Completions are checked
	/// against it under the ledger lock.
	pub whole_by: crate::distributed::query_reliance::BootInstant,
	/// The dispatched task, as `query/stage/task/attempt` (for recorded authorizations).
	pub task: String,
	ticket: crate::distributed::query_reliance::DispatchTicket,
}

impl DispatchLease {
	/// This dispatch's inline lease exchange.
	fn exchange(&self) -> crate::distributed::query_reliance::ExchangeId {
		self.ticket.exchange()
	}

	/// The worker's use gate at `site`: `Reliable` and `now < bound`, sampled under the ledger lock.
	fn gate(&self, site: &'static str, batch: Option<u64>) -> Result<(), QueryError> {
		let mut use_site = crate::distributed::query_reliance::UseSite::new(site);
		use_site.ticket = Some(self.ticket.ticket());
		use_site.task = Some(self.task.clone());
		use_site.batch = batch;
		self.reliance
			.gate(self.worker, use_site)
			.map_err(|refusal| refusal.query_error())
	}

	/// Records an exit after the whole budget as an overrun (admission is not a guarantee). A clock
	/// fault here fails the query; the next gate reports it.
	fn note_exit(&self) {
		let _ = self.reliance.within(
			self.worker,
			self.exchange(),
			crate::distributed::query_reliance::Phase::Whole,
			self.whole_by,
		);
	}

	/// A transport or budget failure before a validated reply. A first issuance that fails this
	/// way fails the query (no prior reliance to keep). With an existing bound, the dispatch fails
	/// as before and the bound is kept.
	fn transient_failure(&self, error: QueryError) -> QueryError {
		match self
			.reliance
			.on_handshake_failed(self.worker, self.exchange(), &error.to_string())
		{
			Some(refusal) => refusal.query_error(),
			None => error,
		}
	}

	/// The failure table for a handshake error: `Io` is transient; a validated `Ignored` is
	/// terminal at the reply (B0's dispatch mapping is kept); any other error is a protocol
	/// violation and terminal.
	fn handshake_error(&self, error: QueryError) -> QueryError {
		match &error {
			QueryError::Io(_) => self.transient_failure(error),
			QueryError::Runtime(RuntimeError::QueryLeaseIgnored { reason, .. }) => {
				self.reliance.on_fatal(
					self.worker,
					crate::distributed::query_reliance::RelianceCause::Ignored(reason.clone()),
				);
				error
			}
			_ => {
				self.reliance.on_fatal(
					self.worker,
					crate::distributed::query_reliance::RelianceCause::Protocol(error.to_string()),
				);
				error
			}
		}
	}
}

#[async_trait::async_trait]
impl<Transport> TaskDispatcher for NetworkTaskDispatcher<Transport>
where
	Transport: ToronTransport + Send + Sync,
{
	async fn dispatch(
		&self,
		worker: &crate::distributed::worker_registry::WorkerEntry,
		spec: &TaskSpec,
	) -> DispatchOutcome {
		if self
			.active_query
			.as_ref()
			.is_some_and(ActiveQueryHandle::is_cancelled)
		{
			return DispatchOutcome::Failed(TaskFailureKind::Cancelled);
		}
		// ADR 628 B1.C: the dial gate. It enrolls this worker in the query's ledger after lapsing
		// every expired bound, so an expired worker is never dialed. A worker that is already Lapsed
		// or Terminal refuses here, so a scheduler retry can never become a fresh issuance.
		let lease = match &self.active_query {
			Some(active_query) => {
				let reliance = Arc::clone(active_query.reliance());
				let ticket = match reliance.begin_dispatch(worker) {
					Ok(ticket) => ticket,
					Err(refusal) => return DispatchOutcome::Failed(refusal.task_failure_kind()),
				};
				let whole_budget = reliance.params().whole_budget;
				let Some(whole_by) = ticket.started().checked_add(whole_budget) else {
					let refusal = reliance.on_fatal(
						worker.worker_id,
						crate::distributed::query_reliance::RelianceCause::Arithmetic,
					);
					return DispatchOutcome::Failed(refusal.task_failure_kind());
				};
				Some(DispatchLease {
					whole_deadline: tokio::time::Instant::now() + whole_budget,
					whole_by,
					worker: worker.worker_id,
					reliance,
					task: task_text(&spec.identity),
					ticket,
				})
			}
			None => None,
		};
		let stream = match &lease {
			None => match self.dial_worker(worker, None).await {
				Ok(stream) => stream,
				Err(outcome) => return outcome,
			},
			Some(lease) => {
				// The connect budget from the exact connect start on the boot clock, capped by the
				// whole budget. Tokio's timer only bounds the waiting.
				let connect_by = match lease.reliance.begin_connect(
					lease.worker,
					lease.exchange(),
					lease.whole_by,
				) {
					Ok(connect_by) => connect_by,
					Err(refusal) => return DispatchOutcome::Failed(refusal.task_failure_kind()),
				};
				let connect_deadline = (tokio::time::Instant::now()
					+ lease.reliance.params().connect_budget)
					.min(lease.whole_deadline);
				let tag = lease.reliance.tag(lease.worker, lease.exchange());
				let dialed =
					tokio::time::timeout_at(connect_deadline, self.dial_for_lease(worker, &tag))
						.await;
				if !matches!(dialed, Ok(LeaseDial::Connected(_))) {
					lease.note_exit();
				}
				match dialed {
					Ok(LeaseDial::Connected(stream)) => {
						// A connect the runtime observed after its budget is late even if tokio
						// returned it: no lease is written and nothing is refreshed. The overrun is
						// recorded even with the whole budget left. While Issuing this is a failed
						// first issuance; while Reliable the bound is kept and the dispatch retries.
						match lease.reliance.within(
							lease.worker,
							lease.exchange(),
							crate::distributed::query_reliance::Phase::Connect,
							connect_by,
						) {
							Ok(true) => stream,
							Ok(false) => {
								if let Some(refusal) = lease.reliance.on_handshake_failed(
									lease.worker,
									lease.exchange(),
									"connect completed after its budget",
								) {
									return DispatchOutcome::Failed(refusal.task_failure_kind());
								}
								return DispatchOutcome::Failed(TaskFailureKind::TaskFailed {
									reason: "connect completed after its budget".to_string(),
									retryable: true,
								});
							}
							Err(refusal) => {
								return DispatchOutcome::Failed(refusal.task_failure_kind());
							}
						}
					}
					Ok(LeaseDial::Refused(reason)) => {
						// An authentication, certificate, version or protocol refusal is fatal,
						// whether or not the worker is already relied on.
						let refusal = lease.reliance.on_fatal(
							lease.worker,
							crate::distributed::query_reliance::RelianceCause::Auth(reason),
						);
						return DispatchOutcome::Failed(refusal.task_failure_kind());
					}
					Ok(LeaseDial::Failed(outcome)) => {
						if let Some(refusal) = lease.reliance.on_handshake_failed(
							lease.worker,
							lease.exchange(),
							"dial failed",
						) {
							return DispatchOutcome::Failed(refusal.task_failure_kind());
						}
						return outcome;
					}
					Err(_) => {
						if let Some(refusal) = lease.reliance.on_handshake_failed(
							lease.worker,
							lease.exchange(),
							"connect budget expired",
						) {
							return DispatchOutcome::Failed(refusal.task_failure_kind());
						}
						return DispatchOutcome::Failed(TaskFailureKind::TaskFailed {
							reason: "connect budget expired".to_string(),
							retryable: true,
						});
					}
				}
			}
		};
		if let Some(active_query) = &self.active_query {
			active_query.record_remote_task(worker.clone(), spec.identity);
			if active_query.is_cancelled() {
				return DispatchOutcome::Failed(TaskFailureKind::Cancelled);
			}
		}

		// ADR 0633: this attempt's own record. The statement-wide flag beside it is set by any
		// attempt of any task and cannot say whether this one may be run again.
		let rows = AttemptRows::default();
		let execution = self.coordinator.execute_task_on_worker_with_lease(
			stream,
			spec.clone(),
			self.final_result_sender.clone(),
			self.final_result_batch_sent.clone(),
			&rows,
			lease.as_ref(),
		);
		tokio::pin!(execution);
		let result = if let Some(active_query) = &self.active_query {
			tokio::select! {
				result = &mut execution => result,
				_ = active_query.stopped() => {
					let kind = active_query.lease_failure_worker().map_or(
						TaskFailureKind::Cancelled,
						|worker_id| TaskFailureKind::WorkerLost { worker_id },
					);
					Err(QueryError::Runtime(RuntimeError::TaskFailure { kind, passed_on: RowsPassedOn::No }))
				}
			}
		} else {
			execution.await
		};

		if let (
			Err(QueryError::Runtime(RuntimeError::QueryLeaseIgnored { .. })),
			Some(active_query),
		) = (&result, &self.active_query)
		{
			// ADR 628 B0: an ignored issuance ends the query's reliance on this worker, as an
			// ignored renewal does. Scheduler-only callers (no handle) get the dispatch outcome only.
			active_query.fail_query_lease(worker.worker_id);
		}
		match result {
			Ok(completion) => DispatchOutcome::CompletedWithTelemetry {
				output: completion.output,
				batches: completion.batches,
				telemetry: completion.telemetry,
			},
			Err(error) => {
				let kind = dispatch_failure_kind(error);
				match rows.passed_on() {
					RowsPassedOn::Yes => DispatchOutcome::FailedAfterRows { kind },
					RowsPassedOn::No => DispatchOutcome::Failed(kind),
				}
			}
		}
	}

	fn passes_on_final_batches(&self) -> bool {
		self.final_result_sender.is_some()
	}

	async fn confirm_worker(
		&self,
		worker: &crate::distributed::worker_registry::WorkerEntry,
		deadline: std::time::Duration,
	) -> ConfirmationOutcome {
		let started = Instant::now();
		let deadline_millis = u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX);
		// A fresh query: this address cannot name a live partition on any worker.
		let address = crate::distributed::task::PartitionAddress {
			query_id: crate::distributed::identity::QueryId::new(),
			exchange_id: crate::distributed::identity::ExchangeId::new(0),
			producer_stage_id: crate::distributed::identity::StageId::new(0),
			producer_task_id: crate::distributed::identity::TaskId::new(0),
			attempt_id: crate::distributed::identity::AttemptId::first(),
			partition_id: crate::distributed::identity::PartitionId::new(0),
		};
		let exchange = async {
			let stream = self.transport.connect_worker(worker).await?;
			self.coordinator
				.confirm_partition_missing(stream, address)
				.await
		};
		match tokio::time::timeout(deadline, exchange).await {
			Err(_) => ConfirmationOutcome::Liveness {
				failure: crate::error::EstablishmentFailure::DeadlineExpired { deadline_millis },
				elapsed_micros: duration_micros(started),
			},
			Ok(Ok(reason)) if CONFIRMATION_ACCEPTED_REASONS.contains(&reason) => {
				ConfirmationOutcome::Acknowledged {
					elapsed_micros: duration_micros(started),
				}
			}
			Ok(Ok(reason)) => ConfirmationOutcome::Refused {
				reason: format!("unexpected PartitionMissing reason {reason:?}"),
			},
			Ok(Err(error)) => match crate::quic::establishment_failure(&error) {
				Some(failure) if failure.is_liveness() => ConfirmationOutcome::Liveness {
					failure: failure.clone(),
					elapsed_micros: duration_micros(started),
				},
				// A typed refusal, or any error without a typed establishment cause, is never
				// read as liveness.
				_ => ConfirmationOutcome::Refused {
					reason: error.to_string(),
				},
			},
		}
	}
}

/// ADR 628 B1.C: a task identity as `query/stage/task/attempt`, for recorded authorizations.
fn task_text(identity: &TaskIdentity) -> String {
	format!(
		"{}/{}/{}/{}",
		identity.query_id.get(),
		identity.stage_id.get(),
		identity.task_id.get(),
		identity.attempt_id.get()
	)
}

/// ADR 628 B1.C: a lease-carrying dispatch's dial, classified.
enum LeaseDial {
	Connected(Box<dyn ToronStream>),
	/// A typed non-liveness establishment refusal.
	Refused(String),
	/// Any other failure, with the dispatch outcome it had before.
	Failed(DispatchOutcome),
}

/// ADR 626: the reasons a live worker gives for an address of a query it has never seen.
const CONFIRMATION_ACCEPTED_REASONS: [PartitionMissingReason; 2] = [
	PartitionMissingReason::StoreEvicted,
	PartitionMissingReason::NamespaceUnknown,
];

impl<Transport> NetworkTaskDispatcher<Transport>
where
	Transport: ToronTransport + Send + Sync,
{
	/// ADR 628 B1.C: dials for a lease-carrying dispatch and classifies the ORIGINAL typed
	/// establishment error, with or without the ADR 626 recovery experiment: a non-liveness
	/// establishment failure (TLS, certificate, version or protocol refusal) is a refusal; anything
	/// else keeps the dispatch outcome it had before.
	async fn dial_for_lease(
		&self,
		worker: &crate::distributed::worker_registry::WorkerEntry,
		tag: &crate::distributed::query_reliance::ExchangeTag,
	) -> LeaseDial {
		if self.recovery.is_some() {
			return match self.dial_worker(worker, Some(tag)).await {
				Ok(stream) => LeaseDial::Connected(stream),
				Err(DispatchOutcome::Failed(TaskFailureKind::PeerRefused { failure, .. })) => {
					LeaseDial::Refused(failure.to_string())
				}
				Err(outcome) => LeaseDial::Failed(outcome),
			};
		}
		match self.transport.connect_worker_tagged(worker, tag).await {
			Ok(stream) => LeaseDial::Connected(stream),
			Err(error) => match crate::quic::establishment_failure(&error) {
				Some(failure) if !failure.is_liveness() => LeaseDial::Refused(failure.to_string()),
				_ => LeaseDial::Failed(DispatchOutcome::Failed(dispatch_failure_kind(error))),
			},
		}
	}

	/// Dials the dispatch target. With the recovery experiment, establishment is bounded by `H`: a
	/// liveness failure is the coordinator-local `WorkerUnreachable`, a typed refusal is
	/// `PeerRefused`. Without it, the dial is exactly as before.
	async fn dial_worker(
		&self,
		worker: &crate::distributed::worker_registry::WorkerEntry,
		tag: Option<&crate::distributed::query_reliance::ExchangeTag>,
	) -> Result<Box<dyn ToronStream>, DispatchOutcome> {
		let dial = async {
			match tag {
				Some(tag) => self.transport.connect_worker_tagged(worker, tag).await,
				None => self.transport.connect_worker(worker).await,
			}
		};
		let Some(experiment) = self.recovery else {
			return dial
				.await
				.map_err(|error| DispatchOutcome::Failed(dispatch_failure_kind(error)));
		};
		let started = Instant::now();
		let failure = match tokio::time::timeout(experiment.establishment_deadline(), dial).await {
			Ok(Ok(stream)) => return Ok(stream),
			Ok(Err(error)) => match crate::quic::establishment_failure(&error) {
				Some(failure) => failure.clone(),
				None => return Err(DispatchOutcome::Failed(dispatch_failure_kind(error))),
			},
			Err(_) => crate::error::EstablishmentFailure::DeadlineExpired {
				deadline_millis: experiment.establishment_deadline_millis(),
			},
		};
		if failure.is_liveness() {
			Err(DispatchOutcome::WorkerUnreachable {
				failure,
				elapsed_micros: duration_micros(started),
			})
		} else {
			Err(DispatchOutcome::Failed(TaskFailureKind::PeerRefused {
				peer_worker: worker.worker_id,
				peer_endpoint: worker.endpoint.as_str().to_string(),
				failure,
			}))
		}
	}
}

impl ToronCoordinator {
	/// ADR 626: one confirmation exchange. Sends `PullPartition` for `address` (which no live
	/// partition can match) and returns the `PartitionMissing` reason, after checking the response
	/// names exactly that address. Any other answer is a protocol error.
	pub async fn confirm_partition_missing<Stream>(
		&self,
		mut stream: Stream,
		address: crate::distributed::task::PartitionAddress,
	) -> Result<PartitionMissingReason, QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		send_payload(
			&mut stream,
			MessageKind::PullPartition,
			EnvelopeIdentity::partition(address),
			None,
			&PullPartitionPayload {
				address,
				expected_attempt: address.attempt_id,
			},
		)
		.await?;
		let response = read_envelope(&mut stream, self.memory.as_ref()).await?;
		response.validate_runtime(ProtocolVersion::CURRENT, FrameByteLen::from_u32(u32::MAX))?;
		if response.kind != MessageKind::PartitionMissing
			|| response.identity != EnvelopeIdentity::partition(address)
		{
			return Err(QueryError::UnexpectedMessage {
				expected: "PartitionMissing for the confirmation address",
			});
		}
		let payload: PartitionMissingPayload = decode_payload(&response.payload)?;
		if payload.address != address {
			return Err(QueryError::UnexpectedMessage {
				expected: "PartitionMissing naming the confirmation address",
			});
		}
		Ok(payload.reason)
	}
}

impl ToronCoordinator {
	pub fn new(memory: Arc<MemoryManager>) -> Self {
		let config = crate::distributed::namespace_lifecycle::ShuffleLifecycleConfig::from_worker_loss_window(
			DEFAULT_WORKER_LOST_AFTER,
		)
		.expect("default shuffle lifecycle config");
		Self {
			memory,
			query_lease_term_millis: u64::try_from(config.lease_term().as_millis())
				.expect("query lease term fits wire milliseconds"),
		}
	}

	pub async fn issue_or_renew_query_lease_on_worker<Stream>(
		&self,
		mut stream: Stream,
		query_id: crate::distributed::identity::QueryId,
	) -> Result<(), QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		// ADR 628 B0: a valid `Ignored` ends reliance at the reply. The typed refusal is returned
		// at once; the stream is dropped without awaiting a close, so a stalled or failing shutdown
		// can neither delay `fail_query_lease` nor replace the reason. Only `Applied` requires the
		// whole exchange to complete.
		self.query_lease_handshake(&mut stream, query_id).await?;
		Self::finish_lease_exchange(&mut stream).await
	}

	/// ADR 628 B1.C: the lease request and its validated reply only (send, read, validate). `Ok` is
	/// a validated `Applied` with the requested term. `Err(QueryLeaseIgnored)` is a validated
	/// refusal. Any other error is transport (`Io`) or a protocol violation.
	pub async fn query_lease_handshake<Stream>(
		&self,
		stream: &mut Stream,
		query_id: crate::distributed::identity::QueryId,
	) -> Result<(), QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		send_payload(
			stream,
			MessageKind::QueryLease,
			EnvelopeIdentity::query(query_id),
			None,
			&QueryLeasePayload {
				query_id,
				lease_term_millis: self.query_lease_term_millis,
			},
		)
		.await?;
		let response = read_envelope(stream, self.memory.as_ref()).await?;
		response.validate_runtime(ProtocolVersion::CURRENT, FrameByteLen::from_u32(u32::MAX))?;
		if response.kind != MessageKind::QueryLeaseAccepted {
			return Err(QueryError::UnexpectedMessage {
				expected: "QueryLeaseAccepted",
			});
		}
		let payload: QueryLeaseAcceptedPayload = decode_payload(&response.payload)?;
		self.lease_outcome(&response, &payload, query_id)?
	}

	/// ADR 628 B0/B1.C: a renewal's `Applied` counts only once its stream has also closed.
	pub async fn finish_lease_exchange<Stream>(stream: &mut Stream) -> Result<(), QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		finish_terminal_exchange(stream, Ok(())).await
	}

	/// ADR 628 B0: validates a lease reply after its version and kind: the envelope's query
	/// identity, the payload's query, and the outcome. `Applied` must carry exactly the requested
	/// term; `Ignored` becomes `QueryLeaseIgnored` with its typed reason. Anything else is a protocol
	/// error, never treated as applied.
	fn lease_outcome(
		&self,
		response: &crate::wire::WireEnvelope,
		payload: &QueryLeaseAcceptedPayload,
		query_id: crate::distributed::identity::QueryId,
	) -> Result<Result<(), QueryError>, QueryError> {
		if response.identity != EnvelopeIdentity::query(query_id) || payload.query_id != query_id {
			return Err(QueryError::UnexpectedMessage {
				expected: "QueryLeaseAccepted for requested query",
			});
		}
		match payload.outcome {
			QueryLeaseOutcome::Applied { term_ms } if term_ms == self.query_lease_term_millis => {
				Ok(Ok(()))
			}
			QueryLeaseOutcome::Applied { .. } => Err(QueryError::UnexpectedMessage {
				expected: "QueryLeaseAccepted applied with the requested term",
			}),
			QueryLeaseOutcome::Ignored { reason } => {
				Ok(Err(QueryError::Runtime(RuntimeError::QueryLeaseIgnored {
					query_id,
					reason,
				})))
			}
		}
	}

	pub async fn retire_query_on_worker<Stream>(
		&self,
		mut stream: Stream,
		query_id: crate::distributed::identity::QueryId,
		cause: crate::distributed::namespace_lifecycle::QueryTerminalCause,
	) -> Result<(), QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		send_payload(
			&mut stream,
			MessageKind::RetireQuery,
			EnvelopeIdentity::query(query_id),
			None,
			&RetireQueryPayload { query_id, cause },
		)
		.await?;
		let response = read_envelope(&mut stream, self.memory.as_ref()).await?;
		response.validate_runtime(ProtocolVersion::CURRENT, FrameByteLen::from_u32(u32::MAX))?;
		if response.kind != MessageKind::QueryRetired {
			return Err(QueryError::UnexpectedMessage {
				expected: "QueryRetired",
			});
		}
		let payload: QueryRetiredPayload = decode_payload(&response.payload)?;
		if payload.query_id != query_id || response.identity != EnvelopeIdentity::query(query_id) {
			return Err(QueryError::UnexpectedMessage {
				expected: "QueryRetired for requested query",
			});
		}
		finish_terminal_exchange(&mut stream, Ok(())).await
	}

	pub async fn execute_task_on_worker<Stream>(
		&self,
		stream: Stream,
		spec: TaskSpec,
	) -> Result<Vec<RecordBatch>, QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		self.execute_task_on_worker_with_completion(stream, spec)
			.await
			.map(|(results, _)| results)
	}

	pub async fn execute_task_on_worker_with_telemetry<Stream>(
		&self,
		stream: Stream,
		spec: TaskSpec,
	) -> Result<RemoteTaskCompletion, QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		self.execute_task_on_worker_with_telemetry_and_batch_sender(stream, spec, None, None)
			.await
	}

	pub async fn execute_task_on_worker_with_telemetry_and_batch_sender<Stream>(
		&self,
		stream: Stream,
		spec: TaskSpec,
		final_result_sender: Option<mpsc::Sender<Result<RecordBatch, QueryError>>>,
		final_result_batch_sent: Option<Arc<AtomicBool>>,
	) -> Result<RemoteTaskCompletion, QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		self.execute_task_on_worker_with_lease(
			stream,
			spec,
			final_result_sender,
			final_result_batch_sent,
			&AttemptRows::default(),
			None,
		)
		.await
	}

	/// ADR 628 B1.C: as above, with the query's reliance ledger for this worker. The inline lease
	/// handshake (bounded by the ACK budget and the dispatch's whole deadline; never task
	/// execution) is a refresh candidate for the shared ledger. `StartTask`, every forwarded
	/// final batch, and acceptance of the completion each pass the worker's gate first.
	pub async fn execute_task_on_worker_with_lease<Stream>(
		&self,
		mut stream: Stream,
		spec: TaskSpec,
		final_result_sender: Option<mpsc::Sender<Result<RecordBatch, QueryError>>>,
		final_result_batch_sent: Option<Arc<AtomicBool>>,
		rows: &AttemptRows,
		lease: Option<&DispatchLease>,
	) -> Result<RemoteTaskCompletion, QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		let identity = spec.identity;
		let forward_final_batches =
			matches!(spec.output, TaskOutputBinding::FinalResult) && final_result_sender.is_some();
		match lease {
			None => {
				// ADR 628 B0: an ignored issuance sends NO StartTask; the dispatch fails with the typed
				// refusal and is never retried as a fresh issuance.
				self.query_lease_handshake(&mut stream, identity.query_id)
					.await?;
			}
			Some(lease) => {
				// The lease-write gate: after a seal or lapse (including one that happened between
				// the dial and here, such as a cancellation or a suspend), nothing is written.
				let marker = lease
					.reliance
					.send_marker(lease.worker, lease.exchange())
					.map_err(|refusal| refusal.query_error())?;
				let ack_by = marker
					.checked_add(lease.reliance.params().ack_budget)
					.map_or(lease.whole_by, |ack_by| ack_by.min(lease.whole_by));
				let ack_deadline = (tokio::time::Instant::now()
					+ lease.reliance.params().ack_budget)
					.min(lease.whole_deadline);
				let handshake = tokio::time::timeout_at(
					ack_deadline,
					self.query_lease_handshake(&mut stream, identity.query_id),
				)
				.await;
				lease.note_exit();
				match handshake {
					Ok(Ok(())) => {
						// A reply the runtime observed after its budget refreshes nothing.
						let on_time = lease
							.reliance
							.within(
								lease.worker,
								lease.exchange(),
								crate::distributed::query_reliance::Phase::Ack,
								ack_by,
							)
							.map_err(|refusal| refusal.query_error())?;
						if !on_time {
							return Err(lease.transient_failure(QueryError::Io(
								std::io::Error::new(
									std::io::ErrorKind::TimedOut,
									"lease reply completed past its budget",
								),
							)));
						}
						match lease
							.reliance
							.on_applied(lease.worker, marker, lease.exchange(), ack_by)
							.map_err(|refusal| refusal.query_error())?
						{
							crate::distributed::query_reliance::Applied::Bound(_) => {}
							crate::distributed::query_reliance::Applied::Late => {
								return Err(lease.transient_failure(QueryError::Io(
									std::io::Error::new(
										std::io::ErrorKind::TimedOut,
										"lease reply completed past its budget",
									),
								)));
							}
						}
					}
					Ok(Err(error)) => return Err(lease.handshake_error(error)),
					Err(_) => {
						return Err(lease.transient_failure(QueryError::Io(std::io::Error::new(
							std::io::ErrorKind::TimedOut,
							"lease handshake budget expired",
						))));
					}
				}
				lease.gate("start_task", None)?;
			}
		}
		send_payload(
			&mut stream,
			MessageKind::StartTask,
			EnvelopeIdentity::task(identity),
			None,
			&StartTaskPayload { spec },
		)
		.await?;

		let mut results = Vec::new();
		let mut batch_decode_micros = 0u64;
		// ADR 628 B1.C: the per-task ordinal of each final batch offered for publication.
		let mut published = 0u64;
		let terminal_result = loop {
			let response = read_envelope(&mut stream, self.memory.as_ref()).await?;
			response
				.validate_runtime(ProtocolVersion::CURRENT, FrameByteLen::from_u32(u32::MAX))?;
			match response.kind {
				MessageKind::TaskStarted => {
					let payload: TaskStartedPayload = decode_payload(&response.payload)?;
					if payload.identity != identity {
						return Err(QueryError::UnexpectedMessage {
							expected: "TaskStarted for requested task",
						});
					}
				}
				MessageKind::TaskBatch => {
					let payload: TaskBatchPayload = decode_payload(&response.payload)?;
					if payload.identity != identity {
						return Err(QueryError::UnexpectedMessage {
							expected: "TaskBatch for requested task",
						});
					}
					let batch_decode_started = Instant::now();
					for batch in decode_record_batches(payload.payload.as_slice())? {
						if forward_final_batches {
							let sender = final_result_sender
								.as_ref()
								.expect("checked final result sender");
							// ADR 628 B1.C: capacity is reserved first (backpressure may hold it
							// across a lapse); the publication gate runs after that wait, and the
							// batch is published synchronously with the permit.
							let Ok(permit) = sender.reserve().await else {
								return Err(cancelled_task_error());
							};
							published += 1;
							if let Some(lease) = lease {
								lease.gate("publish", Some(published))?;
							}
							// ADR 0633: both records are set before the batch is handed over, and
							// nothing between here and the send can fail or wait. An attempt the
							// gate refused above has passed on nothing and does not say it has.
							rows.note_passed_on();
							if let Some(batch_sent) = &final_result_batch_sent {
								batch_sent.store(true, Ordering::SeqCst);
							}
							permit.send(Ok(batch));
						} else {
							results.push(batch);
						}
					}
					batch_decode_micros =
						batch_decode_micros.saturating_add(duration_micros(batch_decode_started));
				}
				MessageKind::TaskComplete => {
					let payload: TaskCompletePayload = decode_payload(&response.payload)?;
					if payload.identity != identity {
						return Err(QueryError::UnexpectedMessage {
							expected: "TaskComplete for requested task",
						});
					}
					let mut telemetry = payload.telemetry.unwrap_or_default();
					// Measured on this dispatcher while the worker's wall was still
					// running: another timeline, so it is evidence, never a phase — a
					// phase counter may only hold intervals from the task's own thread.
					telemetry.dispatcher_batch_decode_micros = telemetry
						.dispatcher_batch_decode_micros
						.saturating_add(batch_decode_micros);
					// ADR 628 B1.C: a completion whose output lives on this worker is accepted only
					// while it is relied on.
					if let Some(lease) = lease {
						lease.gate("accept_before_close", None)?;
					}
					break Ok((payload.output, telemetry));
				}
				MessageKind::TaskFailed => {
					let payload: TaskFailedPayload = decode_payload(&response.payload)?;
					// ADR 626: a worker may only report its own task, and only kinds a worker may
					// emit; anything else (for example a coordinator-side verdict) is a protocol
					// violation, never a failure the scheduler acts on.
					if payload.identity != identity {
						return Err(QueryError::UnexpectedMessage {
							expected: "TaskFailed for requested task",
						});
					}
					if !payload.kind.worker_emittable() {
						return Err(QueryError::UnexpectedMessage {
							expected: "TaskFailed with a worker-emittable kind",
						});
					}
					break Err(QueryError::Runtime(RuntimeError::TaskFailure {
						kind: payload.kind,
						passed_on: RowsPassedOn::No,
					}));
				}
				_ => {
					return Err(QueryError::UnexpectedMessage {
						expected: "TaskStarted, TaskBatch, TaskComplete, or TaskFailed",
					});
				}
			}
		};
		let (output, telemetry) = finish_terminal_exchange(&mut stream, terminal_result).await?;
		// ADR 628 B1.C: the acceptance gate, after the close. A close held across the bound cannot
		// return a completion (or a manifest the scheduler would route to).
		if let Some(lease) = lease {
			lease.gate("accept_after_close", None)?;
		}

		Ok(RemoteTaskCompletion {
			batches: results,
			output,
			telemetry,
		})
	}

	pub async fn execute_task_on_worker_with_completion<Stream>(
		&self,
		stream: Stream,
		spec: TaskSpec,
	) -> Result<(Vec<RecordBatch>, TaskCompletionOutput), QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		let completion = self
			.execute_task_on_worker_with_telemetry(stream, spec)
			.await?;
		Ok((completion.batches, completion.output))
	}

	pub async fn pull_partition_from_worker<Stream>(
		&self,
		mut stream: Stream,
		address: crate::distributed::task::PartitionAddress,
		expected_attempt: crate::distributed::identity::AttemptId,
	) -> Result<PartitionDataPayload, QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		send_payload(
			&mut stream,
			MessageKind::PullPartition,
			EnvelopeIdentity::partition(address),
			None,
			&PullPartitionPayload {
				address,
				expected_attempt,
			},
		)
		.await?;

		let response = read_envelope(&mut stream, self.memory.as_ref()).await?;
		response.validate_runtime(ProtocolVersion::CURRENT, FrameByteLen::from_u32(u32::MAX))?;
		let terminal_result = match response.kind {
			MessageKind::PartitionData => {
				let payload: PartitionDataPayload = decode_payload(&response.payload)?;
				if payload.address != address {
					return Err(QueryError::UnexpectedMessage {
						expected: "PartitionData for requested address",
					});
				}
				Ok(payload)
			}
			MessageKind::PartitionMissing => {
				let payload: PartitionMissingPayload = decode_payload(&response.payload)?;
				Err(partition_missing_error(payload.reason))
			}
			_ => {
				return Err(QueryError::UnexpectedMessage {
					expected: "PartitionData or PartitionMissing",
				});
			}
		};
		finish_terminal_exchange(&mut stream, terminal_result).await
	}

	pub async fn cancel_task_on_worker<Stream>(
		&self,
		mut stream: Stream,
		identity: TaskIdentity,
	) -> Result<(), QueryError>
	where
		Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
	{
		send_payload(
			&mut stream,
			MessageKind::CancelTask,
			EnvelopeIdentity::task(identity),
			None,
			&CancelTaskPayload { identity },
		)
		.await?;

		let response = read_envelope(&mut stream, self.memory.as_ref()).await?;
		response.validate_runtime(ProtocolVersion::CURRENT, FrameByteLen::from_u32(u32::MAX))?;
		if response.kind != MessageKind::TaskCancelled {
			return Err(QueryError::UnexpectedMessage {
				expected: "TaskCancelled",
			});
		}

		let payload: TaskCancelledPayload = decode_payload(&response.payload)?;
		if payload.identity != identity {
			return Err(QueryError::UnexpectedMessage {
				expected: "TaskCancelled for requested task",
			});
		}

		finish_terminal_exchange(&mut stream, Ok(())).await
	}
}

async fn finish_terminal_exchange<Stream, Output>(
	stream: &mut Stream,
	terminal_result: Result<Output, QueryError>,
) -> Result<Output, QueryError>
where
	Stream: tokio::io::AsyncWrite + Unpin,
{
	match terminal_result {
		Ok(output) => {
			stream.shutdown().await?;
			Ok(output)
		}
		Err(error) => {
			// The peer's terminal application error is the request result. A
			// secondary close failure cannot replace it with transport noise.
			let _ = stream.shutdown().await;
			Err(error)
		}
	}
}

async fn read_envelope<Stream>(
	stream: &mut Stream,
	memory: &MemoryManager,
) -> Result<WireEnvelope, QueryError>
where
	Stream: tokio::io::AsyncRead + Unpin,
{
	let mut len_buf = [0u8; 4];
	stream.read_exact(&mut len_buf).await?;
	let len = usize::try_from(u32::from_le_bytes(len_buf)).expect("u32 frame length fits usize");

	let mut msg_buf = memory.acquire_at_least(len);
	msg_buf.as_mut_vec().resize(len, 0);
	stream.read_exact(msg_buf.as_mut_vec()).await?;

	Ok(WireEnvelope::decode(&msg_buf)?)
}

async fn read_worker_envelope<Stream>(
	stream: &mut Stream,
	memory: &MemoryManager,
	phase: WorkerConnectionPhase,
) -> Result<Option<WireEnvelope>, QueryError>
where
	Stream: tokio::io::AsyncRead + Unpin,
{
	let mut len_buf = [0u8; 4];
	match stream.read(&mut len_buf[..1]).await {
		Ok(0) => return Ok(None),
		Ok(_) => {}
		Err(error)
			if phase == WorkerConnectionPhase::BetweenCompletedExchanges
				&& matches!(
					error.kind(),
					std::io::ErrorKind::NotConnected | std::io::ErrorKind::ConnectionReset
				) =>
		{
			// Quinn maps a connection disappearing after its final response to
			// NotConnected; TCP can report ConnectionReset when a short-lived
			// acknowledgement connection closes. At this exact protocol boundary no
			// work is active; either error before a terminal response remains a failure.
			return Ok(None);
		}
		Err(error) => return Err(error.into()),
	}
	stream.read_exact(&mut len_buf[1..]).await?;
	let len = usize::try_from(u32::from_le_bytes(len_buf)).expect("u32 frame length fits usize");

	let mut msg_buf = memory.acquire_at_least(len);
	msg_buf.as_mut_vec().resize(len, 0);
	stream.read_exact(msg_buf.as_mut_vec()).await?;

	Ok(Some(WireEnvelope::decode(&msg_buf)?))
}

async fn send_payload<Stream, Payload>(
	stream: &mut Stream,
	kind: MessageKind,
	identity: EnvelopeIdentity,
	stream_seq: Option<StreamSeq>,
	payload: &Payload,
) -> Result<(), QueryError>
where
	Stream: tokio::io::AsyncWrite + Unpin,
	Payload: serde::Serialize,
{
	let envelope =
		WireEnvelope::try_new(kind, identity, stream_seq, None, encode_payload(payload))?;
	send_envelope(stream, &envelope).await
}

async fn send_envelope<Stream>(
	stream: &mut Stream,
	envelope: &WireEnvelope,
) -> Result<(), QueryError>
where
	Stream: tokio::io::AsyncWrite + Unpin,
{
	let payload = envelope.encode();
	let len = u32::try_from(payload.len())
		.map_err(|_| WireError::FrameTooLarge {
			payload_len: payload.len(),
		})?
		.to_le_bytes();
	stream.write_all(&len).await?;
	stream.write_all(&payload).await?;
	Ok(())
}

async fn send_task_failed<Stream>(
	stream: &mut Stream,
	phase: &mut WorkerConnectionPhase,
	identity: TaskIdentity,
	error: QueryError,
) -> Result<(), QueryError>
where
	Stream: tokio::io::AsyncWrite + Unpin,
{
	let kind = match &error {
		QueryError::Runtime(RuntimeError::TaskFailure { kind, .. }) if kind.worker_emittable() => {
			kind.clone()
		}
		QueryError::Frontend(crate::error::FrontendError::RuneSandbox { kind, .. }) => {
			rune_sandbox_task_failure_kind(kind)
		}
		QueryError::Execution(crate::error::ExecutionError::BudgetExhausted {
			dimension,
			producer: _,
			requested,
			available,
			..
		}) => TaskFailureKind::BudgetExhausted {
			dimension: *dimension,
			requested: *requested,
			available: *available,
		},
		QueryError::Execution(ExecutionError::Storage(StorageError::DescriptorEvolved {
			table_id,
		}))
		| QueryError::Storage(StorageError::DescriptorEvolved { table_id }) => {
			TaskFailureKind::DescriptorEvolved {
				table_id: *table_id,
				expected: None,
				current: None,
			}
		}
		QueryError::Execution(ExecutionError::Storage(StorageError::Cancelled))
		| QueryError::Storage(StorageError::Cancelled) => TaskFailureKind::Cancelled,
		_ => TaskFailureKind::Internal {
			reason: error.to_string(),
		},
	};
	send_terminal_payload(
		stream,
		phase,
		MessageKind::TaskFailed,
		EnvelopeIdentity::task(identity),
		None,
		&TaskFailedPayload::new_worker_emitted(identity, kind).expect("kind is worker-emittable"),
	)
	.await
}

async fn send_terminal_payload<Stream, Payload>(
	stream: &mut Stream,
	phase: &mut WorkerConnectionPhase,
	kind: MessageKind,
	identity: EnvelopeIdentity,
	stream_seq: Option<StreamSeq>,
	payload: &Payload,
) -> Result<(), QueryError>
where
	Stream: tokio::io::AsyncWrite + Unpin,
	Payload: serde::Serialize,
{
	send_payload(stream, kind, identity, stream_seq, payload).await?;
	*phase = WorkerConnectionPhase::BetweenCompletedExchanges;
	Ok(())
}

fn cancelled_task_error() -> QueryError {
	QueryError::Runtime(RuntimeError::TaskFailure {
		kind: TaskFailureKind::Cancelled,
		passed_on: RowsPassedOn::No,
	})
}

fn audit_unavailable_task_error() -> QueryError {
	QueryError::Runtime(RuntimeError::TaskFailure {
		kind: TaskFailureKind::TaskFailed {
			reason: "audit_unavailable".to_string(),
			retryable: true,
		},
		passed_on: RowsPassedOn::No,
	})
}

fn task_envelope_identity(identity: EnvelopeIdentity) -> Result<TaskIdentity, QueryError> {
	match identity {
		EnvelopeIdentity::Task(identity) => Ok(identity),
		_ => Err(QueryError::UnexpectedMessage {
			expected: "task envelope identity",
		}),
	}
}

fn query_envelope_identity(
	identity: EnvelopeIdentity,
) -> Result<crate::distributed::identity::QueryId, QueryError> {
	match identity {
		EnvelopeIdentity::Query(query_id) => Ok(query_id),
		_ => Err(QueryError::UnexpectedMessage {
			expected: "query envelope identity",
		}),
	}
}

fn partition_missing_error(reason: PartitionMissingReason) -> QueryError {
	QueryError::Runtime(RuntimeError::PartitionStoreMismatch {
		message: format!("{reason:?}"),
	})
}

fn storage_error_from_partition_missing(reason: PartitionMissingReason) -> StorageError {
	match reason {
		PartitionMissingReason::CancelledTaskCleanup => StorageError::Cancelled,
		other => StorageError::Internal {
			message: format!("live partition unavailable: {other:?}"),
		},
	}
}

fn storage_error_from_query_error(error: QueryError) -> StorageError {
	StorageError::Internal {
		message: error.to_string(),
	}
}

fn dispatch_failure_kind(error: QueryError) -> TaskFailureKind {
	let reason = error.to_string();
	match error {
		QueryError::Runtime(RuntimeError::TaskFailure { kind, .. }) => kind,
		QueryError::Execution(crate::error::ExecutionError::BudgetExhausted {
			dimension,
			producer: _,
			requested,
			available,
			..
		}) => TaskFailureKind::BudgetExhausted {
			dimension,
			requested,
			available,
		},
		QueryError::Execution(ExecutionError::Storage(StorageError::DescriptorEvolved {
			table_id,
		}))
		| QueryError::Storage(StorageError::DescriptorEvolved { table_id }) => {
			TaskFailureKind::DescriptorEvolved {
				table_id,
				expected: None,
				current: None,
			}
		}
		QueryError::Execution(ExecutionError::Storage(StorageError::Cancelled))
		| QueryError::Storage(StorageError::Cancelled) => TaskFailureKind::Cancelled,
		QueryError::Runtime(RuntimeError::ProtocolMismatch { .. }) => {
			TaskFailureKind::ProtocolMismatch
		}
		// ADR 628 B0: an ignored issuance is a non-retryable lease refusal (`failure_retryable`
		// is false for both kinds); the taxonomy is unchanged.
		QueryError::Runtime(RuntimeError::QueryLeaseIgnored {
			reason: LeaseIgnored::Expired,
			..
		}) => TaskFailureKind::QueryLeaseExpired,
		QueryError::Runtime(RuntimeError::QueryLeaseIgnored { .. }) => {
			TaskFailureKind::QueryLeaseMissing
		}
		QueryError::Frontend(crate::error::FrontendError::RuneSandbox { kind, .. }) => {
			rune_sandbox_task_failure_kind(&kind)
		}
		QueryError::Wire(WireError::FrameTooLarge { payload_len }) => {
			TaskFailureKind::BudgetExhausted {
				dimension: BudgetDimension::FrameSize,
				requested: ByteCount::new(u64::try_from(payload_len).unwrap_or(u64::MAX)),
				available: ByteCount::ZERO,
			}
		}
		QueryError::Io(_) => TaskFailureKind::TaskFailed {
			reason,
			retryable: true,
		},
		_ => TaskFailureKind::Internal { reason },
	}
}

fn rune_sandbox_task_failure_kind(
	kind: &crate::rune_engine::RuneSandboxViolation,
) -> TaskFailureKind {
	TaskFailureKind::TaskFailed {
		reason: format!("RuneSandbox::{}", kind.stable_label()),
		retryable: false,
	}
}

fn partition_store_publish_error(error: PartitionStoreError) -> QueryError {
	match error {
		PartitionStoreError::BudgetExhausted {
			dimension,
			requested,
			available,
		} => QueryError::Runtime(RuntimeError::TaskFailure {
			kind: TaskFailureKind::BudgetExhausted {
				dimension,
				requested,
				available,
			},
			passed_on: RowsPassedOn::No,
		}),
		PartitionStoreError::CancelledQuery { .. } => {
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::Cancelled,
				passed_on: RowsPassedOn::No,
			})
		}
		PartitionStoreError::QueryLeaseMissing { .. } => {
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::QueryLeaseMissing,
				passed_on: RowsPassedOn::No,
			})
		}
		PartitionStoreError::QueryLeaseExpired { .. } => {
			QueryError::Runtime(RuntimeError::TaskFailure {
				kind: TaskFailureKind::QueryLeaseExpired,
				passed_on: RowsPassedOn::No,
			})
		}
		other => QueryError::Internal {
			message: other.to_string(),
		},
	}
}

/// Pins `dispatch_failure_kind` for every `StorageError` variant under the three wrappings
/// that carry one, in `behaviour/storage_error_dispatch_failure.txt`: the task failure kind.
#[cfg(test)]
mod storage_error_dispatch_tests {
	use arrow::error::ArrowError;
	use wendelon::schema::{PbcRejectCode, ReadStatus, TableObjectId, TenantId, WriteStatus};
	use wendelon_client::{
		ClientError, HeldDropProgress, TableReferenceIntegrityFailure, WendelonAdminError,
	};

	use crate::error::{CatalogError, ExecutionError, QueryError, StorageError};
	use crate::fixture_file::{FixtureFile, Outcome};
	use crate::ir::TableId;

	const WRAPPINGS: [(&str, fn(StorageError) -> QueryError); 3] = [
		("query", QueryError::Storage),
		("execution", execution_storage),
		("catalog", catalog_storage),
	];

	fn execution_storage(error: StorageError) -> QueryError {
		QueryError::Execution(ExecutionError::Storage(error))
	}

	fn catalog_storage(error: StorageError) -> QueryError {
		QueryError::Catalog(CatalogError::Storage(error))
	}

	/// One representative of each `StorageError` variant, with fixed ids, strings and codes.
	fn representative_storage_errors() -> Vec<(&'static str, StorageError)> {
		let table = TableId(1);
		let integrity = TableReferenceIntegrityFailure {
			tenant_id: TenantId::new(7),
			table_object_id: TableObjectId::new([0xa5; 16]),
			reference_kind: 1,
			missing_slab_id: 4,
			origin: 2,
		};
		let errors = vec![
			("TableNotFound", StorageError::TableNotFound { table }),
			(
				"TableAlreadyDropped",
				StorageError::TableAlreadyDropped { table },
			),
			(
				"StorageTableMissing",
				StorageError::StorageTableMissing { table },
			),
			(
				"DescriptorEvolved",
				StorageError::DescriptorEvolved { table_id: table },
			),
			("Cancelled", StorageError::Cancelled),
			(
				"ReadBoundUnavailable",
				StorageError::ReadBoundUnavailable {
					source: Box::new(ClientError::ReadFailed {
						status: ReadStatus::RETENTION_EXPIRED,
					}),
				},
			),
			(
				"TableWriteRejected",
				StorageError::TableWriteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
					source: Box::new(ClientError::TableWriteRejected {
						reject_code: PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
					}),
				},
			),
			(
				"TableDeleteRejected",
				StorageError::TableDeleteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
					source: Box::new(ClientError::TableDeleteRejected {
						reject_code: PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
					}),
				},
			),
			(
				"InvalidPbcProgram",
				StorageError::InvalidPbcProgram {
					message: "fixed invalid program".to_string(),
				},
			),
			(
				"PermissionDenied",
				StorageError::PermissionDenied {
					source: Box::new(ClientError::AuthorizationFailed),
				},
			),
			(
				"Unavailable",
				StorageError::Unavailable {
					source: Box::new(ClientError::Io(std::io::Error::new(
						std::io::ErrorKind::ConnectionReset,
						"fixed transport failure",
					))),
				},
			),
			(
				"QueryFailed",
				StorageError::QueryFailed {
					status: ReadStatus::QUERY_BUDGET_EXCEEDED,
					source: Box::new(ClientError::QueryFailed {
						status: ReadStatus::QUERY_BUDGET_EXCEEDED,
					}),
				},
			),
			(
				"TableReferenceIntegrity",
				StorageError::TableReferenceIntegrity {
					failure: integrity.clone(),
					source: Box::new(ClientError::TableReferenceIntegrityFailed {
						failure: integrity,
					}),
				},
			),
			(
				"UnsupportedUnderParentDecisions",
				StorageError::UnsupportedUnderParentDecisions {
					source: Box::new(ClientError::Admin(
						WendelonAdminError::UnsupportedUnderParentDecisions,
					)),
				},
			),
			(
				"BackupHoldActive",
				StorageError::BackupHoldActive {
					progress: HeldDropProgress::Fenced,
					source: Box::new(ClientError::Admin(WendelonAdminError::BackupHoldActive {
						progress: HeldDropProgress::Fenced,
					})),
				},
			),
			(
				"Client",
				StorageError::Client {
					source: Box::new(ClientError::WriteFailed {
						status: WriteStatus::INTERNAL_ERROR,
					}),
				},
			),
			(
				"Arrow",
				StorageError::Arrow(ArrowError::ComputeError("fixed arrow failure".to_string())),
			),
			(
				"Internal",
				StorageError::Internal {
					message: "fixed internal failure".to_string(),
				},
			),
		];
		for (name, error) in &errors {
			let variant = format!("{error:?}")
				.chars()
				.take_while(char::is_ascii_alphanumeric)
				.collect::<String>();
			assert_eq!(variant, *name, "representative names its own variant");
		}
		errors
	}

	#[test]
	fn storage_errors_map_to_task_failure_kinds() {
		let mut cases = Vec::new();
		for (wrapping, wrap) in WRAPPINGS {
			for (variant, error) in representative_storage_errors() {
				cases.push((format!("{wrapping}.{variant}"), wrap(error)));
			}
		}
		let mut fixture = {
			let declared = cases
				.iter()
				.map(|(case, _)| (case.as_str(), Outcome::Ok))
				.collect::<Vec<_>>();
			FixtureFile::new(
				env!("CARGO_MANIFEST_DIR"),
				env!("CARGO_PKG_NAME"),
				"behaviour/storage_error_dispatch_failure.txt",
				&declared,
			)
		};
		for (case, error) in cases {
			let kind = super::dispatch_failure_kind(error);
			fixture.ok(&case, format!("{kind:?}"));
		}
		fixture.finish();
	}
}
