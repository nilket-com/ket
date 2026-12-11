use serde::{Deserialize, Serialize};

use crate::distributed::budget::{ByteCount, TaskBudget};
use crate::distributed::context::TaskExecutionContext;
use crate::distributed::identity::{
	AttemptId, ExchangeId, PartitionId, QueryId, StageId, TaskId, TaskIdentity, WorkerId,
};
use crate::distributed::worker_registry::WorkerEndpoint;
use crate::ir::{BoundExprProgram, ExecutionPlan, TableId};
use crate::server::spill::SpillId;
use wendelon::schema::{RuntimeFilterDescriptor, RuntimeFilterKeyType, RuntimeFilterKind};

pub use super::task_telemetry::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanShare {
	pub worker_index: u32,
	pub worker_count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskSpec {
	pub identity: TaskIdentity,
	pub partition: Option<PartitionId>,
	pub context: TaskExecutionContext,
	pub join_runtime_observation_mode: JoinRuntimeObservationMode,
	pub plan: ExecutionPlan,
	pub inputs: Vec<TaskInputBinding>,
	pub output: TaskOutputBinding,
	pub budget: TaskBudget,
	pub trace: Option<TraceContext>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskInputBinding {
	Scan {
		share: Option<ScanShare>,
		#[serde(default)]
		runtime_filter: Option<RuntimeFilterDescriptor>,
	},
	ShuffleConsumer {
		exchange_id: ExchangeId,
		producer_stage_id: StageId,
		partition_id: PartitionId,
		producer_partitions: Vec<ShufflePartitionRef>,
	},
}

pub fn shuffle_input_table_id(exchange_id: ExchangeId) -> TableId {
	TableId(u64::MAX - u64::from(exchange_id.get()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerPartitionRef {
	pub address: PartitionAddress,
	pub worker_id: WorkerId,
	pub endpoint: WorkerEndpoint,
	pub size_bytes: ByteCount,
	pub digest: ArrowIpcDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShufflePartitionRef {
	Sealed(ProducerPartitionRef),
	Live(LiveProducerPartitionRef),
}

impl ShufflePartitionRef {
	pub const fn address(&self) -> PartitionAddress {
		match self {
			Self::Sealed(partition) => partition.address,
			Self::Live(partition) => partition.address,
		}
	}

	pub fn endpoint(&self) -> &WorkerEndpoint {
		match self {
			Self::Sealed(partition) => &partition.endpoint,
			Self::Live(partition) => &partition.endpoint,
		}
	}

	pub const fn as_sealed(&self) -> Option<&ProducerPartitionRef> {
		match self {
			Self::Sealed(partition) => Some(partition),
			Self::Live(_) => None,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveProducerPartitionRef {
	pub address: PartitionAddress,
	pub worker_id: WorkerId,
	pub endpoint: WorkerEndpoint,
}

pub fn is_streamable_exchange_producer(spec: &TaskSpec) -> bool {
	matches!(
		spec.output,
		TaskOutputBinding::ShuffleProducer {
			publish_mode: ShufflePublishMode::Live,
			..
		}
	) && exchange_producer_plan_supports_live(spec)
}

pub fn exchange_producer_plan_supports_live(spec: &TaskSpec) -> bool {
	matches!(spec.output, TaskOutputBinding::ShuffleProducer { .. })
		&& matches!(
			&spec.plan,
			ExecutionPlan::Exchange { input, .. } if streamable_unary_plan(input)
		)
}

pub fn is_streamable_shuffle_consumer(spec: &TaskSpec) -> bool {
	spec.inputs
		.iter()
		.any(|input| matches!(input, TaskInputBinding::ShuffleConsumer { .. }))
		&& streamable_unary_plan(&spec.plan)
}

pub fn is_streamable_final_result(spec: &TaskSpec) -> bool {
	matches!(spec.output, TaskOutputBinding::FinalResult) && streamable_unary_plan(&spec.plan)
}

fn streamable_unary_plan(plan: &ExecutionPlan) -> bool {
	match plan {
		ExecutionPlan::Scan { .. } => true,
		ExecutionPlan::Filter { input, .. }
		| ExecutionPlan::Project { input, .. }
		| ExecutionPlan::Take { input, .. } => streamable_unary_plan(input),
		ExecutionPlan::Exchange { .. }
		| ExecutionPlan::Union { .. }
		| ExecutionPlan::Repeat { .. }
		| ExecutionPlan::Sort { .. }
		| ExecutionPlan::Window { .. }
		| ExecutionPlan::Aggregate { .. }
		| ExecutionPlan::KernelDensity { .. }
		| ExecutionPlan::Join { .. }
		// ADR 255: opaque-local — a recursive CTE is a self-contained local fixpoint, not a
		// streamable unary scan chain, and its self-reference leaf is not a streamable source.
		| ExecutionPlan::RecursiveCte { .. }
		| ExecutionPlan::RecursiveRef { .. }
		| ExecutionPlan::Range { .. }
		| ExecutionPlan::EmptyRelation { .. }
		| ExecutionPlan::SystemTable { .. }
		| ExecutionPlan::CreateTable { .. }
		| ExecutionPlan::CreateLogicalType { .. }
		| ExecutionPlan::CreateTableAsSelect { .. }
		| ExecutionPlan::DropTable { .. }
		| ExecutionPlan::Delete { .. }
		| ExecutionPlan::Update { .. }
		| ExecutionPlan::Insert { .. }
		| ExecutionPlan::InsertSelect { .. } => false,
	}
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShufflePublishMode {
	Live,
	#[default]
	Sealed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TaskOutputBinding {
	FinalResult,
	ShuffleProducer {
		exchange_id: ExchangeId,
		partition_count: PartitionCount,
		partition_key: BoundExprProgram,
		#[serde(default)]
		publish_mode: ShufflePublishMode,
		/// Proven physical target for a runtime filter probing this producer, established
		/// at fragmentation by tracing the probe join key through projections to a base
		/// scan column. `None` means no such proof exists — a synthetic or computed key —
		/// and no runtime filter may be built. The target travels with the plan precisely
		/// so scheduling never has to rebuild it from a scan fingerprint and a
		/// post-projection ordinal, which are facts about different schemas.
		#[serde(default)]
		runtime_filter_probe_target: Option<RuntimeFilterProbeTarget>,
	},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PartitionAddress {
	pub query_id: QueryId,
	pub exchange_id: ExchangeId,
	pub producer_stage_id: StageId,
	pub producer_task_id: TaskId,
	pub attempt_id: AttemptId,
	pub partition_id: PartitionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionManifest {
	pub query_id: QueryId,
	pub stage_id: StageId,
	pub task_id: TaskId,
	pub attempt_id: AttemptId,
	pub exchange_id: ExchangeId,
	pub producer_worker_id: WorkerId,
	pub producer_endpoint: WorkerEndpoint,
	pub partitions: Vec<PartitionEntry>,
	#[serde(default)]
	pub runtime_filter_fragment: Option<RuntimeFilterFragment>,
	pub backend: PartitionBackend,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionEntry {
	pub partition_id: PartitionId,
	pub size_bytes: ByteCount,
	pub row_count: RowCount,
	pub digest: ArrowIpcDigest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionBackend {
	InMemory,
	EncryptedSpill { spill_id: SpillId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskCompletionOutput {
	FinalResult {
		output_digest: Option<ArrowIpcDigest>,
	},
	ShuffleProducer {
		manifest: PartitionManifest,
	},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryPolicy {
	pub max_attempts: AttemptLimit,
}

impl RetryPolicy {
	pub const fn one_retry() -> Self {
		Self {
			max_attempts: AttemptLimit::new(2),
		}
	}
}

impl Default for RetryPolicy {
	fn default() -> Self {
		Self::one_retry()
	}
}

#[cfg(test)]
mod shuffle_publish_mode_tests {
	use super::*;

	fn output(mode: ShufflePublishMode) -> TaskOutputBinding {
		TaskOutputBinding::ShuffleProducer {
			exchange_id: ExchangeId::new(7),
			partition_count: PartitionCount::new(1),
			partition_key: BoundExprProgram::empty(),
			publish_mode: mode,
			runtime_filter_probe_target: None,
		}
	}

	fn mode(output: &TaskOutputBinding) -> ShufflePublishMode {
		match output {
			TaskOutputBinding::ShuffleProducer { publish_mode, .. } => *publish_mode,
			TaskOutputBinding::FinalResult => panic!("expected shuffle producer"),
		}
	}

	#[test]
	fn legacy_shuffle_output_without_publish_mode_fails_safe_to_sealed() {
		let mut value = serde_json::to_value(output(ShufflePublishMode::Live)).expect("serialize");
		value
			.get_mut("ShuffleProducer")
			.and_then(serde_json::Value::as_object_mut)
			.expect("shuffle object")
			.remove("publish_mode");

		let decoded: TaskOutputBinding = serde_json::from_value(value).expect("decode legacy");
		assert_eq!(mode(&decoded), ShufflePublishMode::Sealed);
	}

	#[test]
	fn explicit_shuffle_publish_modes_round_trip() {
		for expected in [ShufflePublishMode::Live, ShufflePublishMode::Sealed] {
			let encoded = serde_json::to_vec(&output(expected)).expect("serialize");
			let decoded: TaskOutputBinding = serde_json::from_slice(&encoded).expect("deserialize");
			assert_eq!(mode(&decoded), expected);
		}
	}
}

#[cfg(test)]
mod tests {
	/// ADR 537 control: a task encoded before the proof existed decodes as `None`, so an
	/// older peer can never cause a filter to be built without proof. A new round trip
	/// preserves the target exactly.
	#[test]
	fn adr537_probe_target_legacy_decode_is_none_and_round_trip_preserves_some() {
		let legacy = serde_json::json!({
			"ShuffleProducer": {
				"exchange_id": 3,
				"partition_count": 4,
				"partition_key": BoundExprProgram::empty(),
			}
		});
		let decoded: TaskOutputBinding =
			serde_json::from_value(legacy).expect("legacy producer decodes");
		let TaskOutputBinding::ShuffleProducer {
			runtime_filter_probe_target,
			publish_mode,
			..
		} = &decoded
		else {
			panic!("producer");
		};
		assert!(
			runtime_filter_probe_target.is_none(),
			"a task without the field must carry no proof"
		);
		assert_eq!(
			*publish_mode,
			ShufflePublishMode::Sealed,
			"and must still default to sealed publication"
		);

		let target = RuntimeFilterProbeTarget {
			probe_descriptor_fingerprint: serde_json::from_value(
				serde_json::to_value([9u8; 32]).expect("fingerprint bytes"),
			)
			.expect("fingerprint from bytes"),
			physical_column_ordinal: 2,
			key_type: RuntimeFilterKeyType::Int64,
		};
		let binding = TaskOutputBinding::ShuffleProducer {
			exchange_id: ExchangeId::new(3),
			partition_count: PartitionCount::new(4),
			partition_key: BoundExprProgram::empty(),
			publish_mode: ShufflePublishMode::Live,
			runtime_filter_probe_target: Some(target.clone()),
		};
		let round_tripped: TaskOutputBinding =
			serde_json::from_str(&serde_json::to_string(&binding).expect("encode"))
				.expect("decode");
		let TaskOutputBinding::ShuffleProducer {
			runtime_filter_probe_target: Some(decoded_target),
			..
		} = &round_tripped
		else {
			panic!("producer with target");
		};
		assert_eq!(*decoded_target, target);
	}

	use super::*;
	use arrow::datatypes::{DataType, Field, Schema};
	use wendelon::schema::{
		LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, RuntimeFilterBloom,
		SchemaEvolutionPolicy, TableObjectId, TableSchemaDescriptor,
	};

	#[test]
	fn retry_policy_defaults_to_one_retry() {
		let policy = RetryPolicy::default();

		assert_eq!(policy.max_attempts, AttemptLimit::new(2));
	}

	#[test]
	fn partition_address_includes_attempt_identity() {
		let address = PartitionAddress {
			query_id: QueryId::from_u128(1),
			exchange_id: ExchangeId::new(2),
			producer_stage_id: StageId::new(3),
			producer_task_id: TaskId::new(4),
			attempt_id: AttemptId::new(5),
			partition_id: PartitionId::new(6),
		};

		assert_eq!(address.attempt_id.get(), 5);
		assert_eq!(address.partition_id.get(), 6);
	}

	#[test]
	fn scan_binding_round_trips_with_and_without_runtime_filter() {
		for runtime_filter in [None, Some(runtime_filter_descriptor())] {
			let input = TaskInputBinding::Scan {
				share: Some(ScanShare {
					worker_index: 2,
					worker_count: 4,
				}),
				runtime_filter,
			};

			let encoded = postcard::to_allocvec(&input).expect("encode scan binding");
			let decoded: TaskInputBinding =
				postcard::from_bytes(&encoded).expect("decode scan binding");

			assert_eq!(decoded, input);
		}
	}

	#[test]
	fn partition_manifest_round_trips_with_and_without_fragment() {
		for runtime_filter_fragment in [None, Some(runtime_filter_fragment())] {
			let manifest = PartitionManifest {
				query_id: QueryId::from_u128(1),
				stage_id: StageId::new(2),
				task_id: TaskId::new(3),
				attempt_id: AttemptId::new(4),
				exchange_id: ExchangeId::new(5),
				producer_worker_id: WorkerId::from_u128(6),
				producer_endpoint: WorkerEndpoint::new("127.0.0.1:9191"),
				partitions: vec![PartitionEntry {
					partition_id: PartitionId::new(7),
					size_bytes: ByteCount::new(8),
					row_count: RowCount::new(9),
					digest: ArrowIpcDigest::new([10; 32]),
				}],
				runtime_filter_fragment,
				backend: PartitionBackend::InMemory,
			};

			let encoded = postcard::to_allocvec(&manifest).expect("encode manifest");
			let decoded: PartitionManifest =
				postcard::from_bytes(&encoded).expect("decode manifest");

			assert_eq!(decoded, manifest);
		}
	}

	fn runtime_filter_descriptor() -> RuntimeFilterDescriptor {
		let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
		let descriptor = TableSchemaDescriptor::new(
			TableObjectId::new([6; 16]),
			1,
			"default",
			"runtime_filter_test",
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor");
		RuntimeFilterDescriptor {
			key_encoding_version: 1,
			key_types: vec![RuntimeFilterKeyType::Int64],
			probe_key_columns: vec![0],
			kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
				hash_seed: 7,
				bit_count: 8,
				hash_count: 1,
				byte_budget: 1,
				target_fp_rate_bp: 100,
				payload: vec![0xFF],
			}),
			probe_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
		}
	}

	fn runtime_filter_fragment() -> RuntimeFilterFragment {
		RuntimeFilterFragment {
			key_encoding_version: 1,
			key_types: vec![RuntimeFilterKeyType::Int64],
			kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
				hash_seed: 7,
				bit_count: 16,
				hash_count: 2,
				byte_budget: 2,
				target_fp_rate_bp: 100,
				payload: vec![0b1010_0101, 0b0101_1010],
			}),
		}
	}
}
