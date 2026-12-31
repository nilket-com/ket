use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use tokio::task::JoinHandle;

use toron::binder::PlannerConfig;
use toron::catalog::{Catalog, MockCatalog, TableRef};
use toron::coordinator::{DistributedQueryCoordinator, QueryCoordinator};
use toron::distributed::budget::{ByteCount, QueryBudget};
use toron::distributed::identity::{LeaseEpoch, QueryId, WorkerId};
use toron::distributed::partition_store::InMemoryPartitionStore;
use toron::distributed::worker_registry::{
	ActiveTaskCount, SimdLaneCount, StaticWorkerRegistry, UnixMillis, WorkerCapabilities,
	WorkerEndpoint, WorkerEntry, WorkerLease, WorkerResourceState, WorkerStatus,
};
use toron::exec::{ExecutionContext, Executor};
use toron::ir::{SessionId, TableId};
use toron::server::ToronWorker;
use toron::server::memory::MemoryManager;
use toron::server::transport::{ToronStream, ToronTransport};
use toron::sql_planner::SqlPlanner;
use toron::storage::{
	HlcBound, InMemoryTableStorage, MutationResolution, ResolvedMutationOutcome, StorageWrite,
	TenantId, WriteRequest,
};
use wendelon::schema::{
	LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
	TableSchemaDescriptor,
};

#[tokio::test]
async fn distributed_insert_values_writes_without_dispatch() {
	let catalog = Arc::new(catalog_with_tables([table_descriptor(
		1,
		"people",
		people_schema(),
	)]));
	let storage = Arc::new(InMemoryTableStorage::new());
	let coordinator = DistributedQueryCoordinator::with_writer(
		catalog.clone(),
		Arc::new(StaticWorkerRegistry::new([])),
		Arc::new(MemoryManager::new(1, 1024 * 1024)),
		Arc::new(FailingTransport),
		PlannerConfig::default(),
		QueryBudget::test_default(),
		storage.clone(),
	);
	let plan = SqlPlanner::new()
		.plan("INSERT INTO people (id, name) VALUES (1, 'Ada'), (2, 'Grace')")
		.expect("plan insert");

	coordinator
		.execute_query(&plan)
		.await
		.expect("distributed insert values");

	let rows =
		people_rows(query(catalog, storage, "SELECT id, name FROM people ORDER BY id").await);
	assert_eq!(rows, vec![(1, "Ada".to_string()), (2, "Grace".to_string())]);
}

#[tokio::test]
async fn mutation_resolution_uses_authenticated_tenant_and_original_query_identity() {
	let operation_query_id = QueryId::new();
	let coordinator = DistributedQueryCoordinator::with_writer(
		Arc::new(catalog_with_tables([])),
		Arc::new(StaticWorkerRegistry::new([])),
		Arc::new(MemoryManager::new(1, 1024)),
		Arc::new(FailingTransport),
		PlannerConfig::default(),
		QueryBudget::test_default(),
		Arc::new(ResolvingWrite {
			expected_tenant: TenantId(41),
			expected_uuid: *operation_query_id.get().as_bytes(),
		}),
	);

	let outcome = coordinator
		.resolve_mutation_outcome(TenantId(41), operation_query_id)
		.await
		.expect("resolve mutation without replay");
	assert_eq!(outcome.resolution, MutationResolution::Present);
	assert_eq!(outcome.stop_reason, 1);
	assert_eq!(outcome.commit_knowledge, 3);
}

struct ResolvingWrite {
	expected_tenant: TenantId,
	expected_uuid: [u8; 16],
}

#[async_trait::async_trait]
impl StorageWrite for ResolvingWrite {
	async fn write(
		&self,
		_request: WriteRequest,
	) -> Result<toron::storage::WriteOutcome, toron::error::StorageError> {
		panic!("resolution must not resubmit the mutation")
	}

	async fn resolve_mutation(
		&self,
		tenant_id: TenantId,
		operation_id: wendelon::schema::ClientWriteId,
	) -> Result<ResolvedMutationOutcome, toron::error::StorageError> {
		assert_eq!(tenant_id, self.expected_tenant);
		assert_eq!(operation_id.client_uuid, self.expected_uuid);
		assert_eq!(operation_id.sequence_no, 0);
		Ok(ResolvedMutationOutcome {
			refusal_cause: None,
			resolution: MutationResolution::Present,
			write_status: 19,
			stop_reason: 1,
			commit_knowledge: 3,
			delete_counts: None,
		})
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distributed_insert_select_fragments_source_and_writes_once() {
	let catalog = Arc::new(catalog_with_tables([
		table_descriptor(1, "src", people_schema()),
		table_descriptor(2, "dst", people_schema()),
	]));
	let storage = Arc::new(InMemoryTableStorage::new());
	seed_people(catalog.as_ref(), storage.as_ref(), "src").await;
	let worker = spawn_worker(storage.clone(), WorkerId::from_u128(10)).await;
	let coordinator = DistributedQueryCoordinator::with_writer(
		catalog.clone(),
		Arc::new(StaticWorkerRegistry::new([worker.entry.clone()])),
		Arc::new(MemoryManager::new(16, 1024 * 1024)),
		Arc::new(toron::server::transport::TcpTransport::new()),
		PlannerConfig::default(),
		QueryBudget::test_default(),
		storage.clone(),
	);
	let plan = SqlPlanner::new()
		.plan("INSERT INTO dst (id, name) SELECT id, name FROM src WHERE id > 1")
		.expect("plan insert select");

	coordinator
		.execute_query(&plan)
		.await
		.expect("distributed insert select");

	let rows = people_rows(query(catalog, storage, "SELECT id, name FROM dst ORDER BY id").await);
	assert_eq!(rows, vec![(2, "Grace".to_string()), (3, "Lin".to_string())]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distributed_ctas_fragments_source_then_creates_and_writes() {
	let catalog = Arc::new(catalog_with_tables([table_descriptor(
		1,
		"src",
		people_schema(),
	)]));
	let storage = Arc::new(InMemoryTableStorage::new());
	seed_people(catalog.as_ref(), storage.as_ref(), "src").await;
	let worker = spawn_worker(storage.clone(), WorkerId::from_u128(20)).await;
	let coordinator = DistributedQueryCoordinator::with_writer(
		catalog.clone(),
		Arc::new(StaticWorkerRegistry::new([worker.entry.clone()])),
		Arc::new(MemoryManager::new(16, 1024 * 1024)),
		Arc::new(toron::server::transport::TcpTransport::new()),
		PlannerConfig::default(),
		QueryBudget::test_default(),
		storage.clone(),
	);
	let plan = SqlPlanner::new()
		.plan("CREATE TABLE copied AS SELECT id, name FROM src WHERE id <> 2")
		.expect("plan ctas");

	coordinator
		.execute_query(&plan)
		.await
		.expect("distributed ctas");

	let rows =
		people_rows(query(catalog, storage, "SELECT id, name FROM copied ORDER BY id").await);
	assert_eq!(rows, vec![(1, "Ada".to_string()), (3, "Lin".to_string())]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distributed_delete_fragments_candidate_read_and_deletes_once() {
	let catalog = Arc::new(catalog_with_tables([table_descriptor(
		1,
		"people",
		people_schema(),
	)]));
	let storage = Arc::new(InMemoryTableStorage::new());
	seed_people(catalog.as_ref(), storage.as_ref(), "people").await;
	let worker = spawn_worker(storage.clone(), WorkerId::from_u128(30)).await;
	let coordinator = DistributedQueryCoordinator::with_writer_and_deleter(
		catalog.clone(),
		Arc::new(StaticWorkerRegistry::new([worker.entry.clone()])),
		Arc::new(MemoryManager::new(16, 1024 * 1024)),
		Arc::new(toron::server::transport::TcpTransport::new()),
		PlannerConfig::default(),
		QueryBudget::test_default(),
		storage.clone(),
		storage.clone(),
	);
	let plan = SqlPlanner::new()
		.plan("DELETE FROM people WHERE id >= 2")
		.expect("plan delete");

	let result = coordinator
		.execute_query(&plan)
		.await
		.expect("distributed delete");

	assert_eq!(deleted_count(&result), 2);
	let rows =
		people_rows(query(catalog, storage, "SELECT id, name FROM people ORDER BY id").await);
	assert_eq!(rows, vec![(1, "Ada".to_string())]);
}

struct FailingTransport;

#[async_trait::async_trait]
impl ToronTransport for FailingTransport {
	async fn connect(
		&self,
		_address: &str,
	) -> Result<Box<dyn ToronStream>, toron::error::QueryError> {
		Err(toron::error::QueryError::Internal {
			message: "transport should not be used for INSERT VALUES".to_string(),
		})
	}
}

struct WorkerHarness {
	entry: WorkerEntry,
	handle: JoinHandle<()>,
}

impl Drop for WorkerHarness {
	fn drop(&mut self) {
		self.handle.abort();
	}
}

async fn spawn_worker(
	storage: Arc<dyn toron::storage::StorageScan>,
	worker_id: WorkerId,
) -> WorkerHarness {
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("bind worker");
	let endpoint = WorkerEndpoint::new(listener.local_addr().expect("worker addr").to_string());
	let worker = Arc::new(ToronWorker::with_partition_store_and_endpoint(
		storage,
		Arc::new(MemoryManager::new(32, 1024 * 1024)),
		Arc::new(InMemoryPartitionStore::new()),
		worker_id,
		endpoint.clone(),
	));
	let handle = tokio::spawn(async move {
		loop {
			let Ok((stream, _)) = listener.accept().await else {
				break;
			};
			let worker = worker.clone();
			tokio::spawn(async move {
				let _ = worker.handle_connection(stream).await;
			});
		}
	});

	WorkerHarness {
		entry: worker_entry(worker_id, endpoint),
		handle,
	}
}

async fn query(
	catalog: Arc<MockCatalog>,
	storage: Arc<InMemoryTableStorage>,
	sql: &str,
) -> Vec<RecordBatch> {
	let coordinator = QueryCoordinator::new(
		catalog,
		Executor::with_context(
			storage,
			ExecutionContext::new(
				SessionId(1),
				QueryId::from_u128(1),
				TenantId(1),
				HlcBound(1),
			),
		),
		PlannerConfig::default(),
	);
	let plan = SqlPlanner::new().plan(sql).expect("plan query");
	coordinator
		.execute_query(&plan, None)
		.await
		.expect("query target")
}

async fn seed_people(catalog: &MockCatalog, storage: &InMemoryTableStorage, table: &str) {
	let binding = catalog
		.resolve_table(&TableRef::new(table))
		.await
		.expect("resolve seed table");
	storage
		.write(WriteRequest {
			session_id: SessionId(1),
			query_id: QueryId::from_u128(1),
			tenant_id: TenantId(1),
			table_id: binding.local_table_id,
			table_object_id: binding.table,
			physical_descriptor_fingerprint: binding.fingerprint,
			payload: people_batch(),
			payload_origin: toron::storage::PayloadOrigin::Fixed,
			profile_hint: None,
			trace_context: None,
			operation_id: None,
			deadline: None,
		})
		.await
		.expect("seed people");
}

fn people_rows(results: Vec<RecordBatch>) -> Vec<(i32, String)> {
	let batch = concat(results);
	let ids = batch
		.column(0)
		.as_any()
		.downcast_ref::<Int32Array>()
		.expect("id column");
	let names = batch
		.column(1)
		.as_any()
		.downcast_ref::<StringArray>()
		.expect("name column");
	(0..batch.num_rows())
		.map(|row| (ids.value(row), names.value(row).to_string()))
		.collect()
}

fn deleted_count(results: &[RecordBatch]) -> i64 {
	let batch = concat(results.to_vec());
	batch
		.column(0)
		.as_any()
		.downcast_ref::<Int64Array>()
		.expect("deleted column")
		.value(0)
}

fn concat(results: Vec<RecordBatch>) -> RecordBatch {
	let schema = results.first().expect("at least one batch").schema();
	arrow::compute::concat_batches(&schema, results.iter()).expect("concat batches")
}

fn catalog_with_tables(
	descriptors: impl IntoIterator<Item = (TableId, TableSchemaDescriptor)>,
) -> MockCatalog {
	let mut catalog = MockCatalog::new();
	for (table_id, descriptor) in descriptors {
		catalog
			.register_descriptor(table_id, descriptor)
			.expect("register descriptor");
	}
	catalog
}

fn table_descriptor(id: u64, table: &str, schema: Schema) -> (TableId, TableSchemaDescriptor) {
	let table_id = TableId(id);
	let descriptor = TableSchemaDescriptor::new(
		TableObjectId::new([id as u8; 16]),
		1,
		"default",
		table,
		&schema,
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::default_table_spread(),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.expect("descriptor");
	(table_id, descriptor)
}

fn people_schema() -> Schema {
	Schema::new(vec![
		Field::new("id", DataType::Int32, false),
		Field::new("name", DataType::Utf8, false),
	])
}

fn people_batch() -> RecordBatch {
	RecordBatch::try_new(
		Arc::new(people_schema()),
		vec![
			Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef,
			Arc::new(StringArray::from(vec!["Ada", "Grace", "Lin"])) as ArrayRef,
		],
	)
	.expect("people batch")
}

fn worker_entry(worker_id: WorkerId, endpoint: WorkerEndpoint) -> WorkerEntry {
	WorkerEntry {
		worker_id,
		endpoint,
		lease: WorkerLease {
			last_heartbeat: UnixMillis::new(1),
			epoch: LeaseEpoch::new(1),
		},
		capabilities: WorkerCapabilities {
			advertised_memory: ByteCount::new(1024 * 1024),
			simd_width: SimdLaneCount::new(8),
			spill_capacity_reserved: ByteCount::new(1024 * 1024),
		},
		resources: WorkerResourceState {
			in_flight: ByteCount::ZERO,
			active_tasks: ActiveTaskCount::default(),
		},
		status: WorkerStatus::Live,
	}
}

mod fenced_updates {
	use super::*;
	use std::sync::Mutex;
	use toron::error::{QueryError, StorageError};
	use toron::storage::{
		ScanFence, ScanOrigin, ScanRequest, ScanStream, StorageScan, UpdateAuthority, UpdateTarget,
		WriteOutcome,
	};

	#[derive(Clone, Copy)]
	enum Case {
		Write,
		KnownBefore,
		KnownAfter,
		LookupFailed,
		Empty,
		/// The first lookup ends so, before anything was read or sent.
		Refused(fn() -> StorageError),
	}

	struct Probe {
		case: Case,
		id: QueryId,
		events: Mutex<Vec<&'static str>>,
		fence: Mutex<Option<ScanFence>>,
	}

	#[async_trait::async_trait]
	impl StorageScan for Probe {
		async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
			self.events.lock().unwrap().push("scan");
			let expected = self.fence.lock().unwrap().expect("no pre-scan lookup");
			assert_eq!(request.update_fence(), Some(&expected));
			assert_eq!(request.table_object_id, expected.target());
			assert_eq!(request.read_bound, HlcBound(0));
			let batches = if matches!(self.case, Case::Write) {
				vec![people_batch()]
			} else {
				vec![]
			};
			Ok(ScanStream::from_batches(
				Arc::new(people_schema()),
				request.session_id,
				request.query_id,
				ScanOrigin::BaseRelation,
				batches,
			))
		}
	}

	#[async_trait::async_trait]
	impl StorageWrite for Probe {
		async fn begin_update(&self, t: UpdateTarget) -> Result<UpdateAuthority, StorageError> {
			assert_eq!(t.operation_id.client_uuid, *self.id.get().as_bytes());
			let mut events = self.events.lock().unwrap();
			let first = events.is_empty();
			events.push("lookup");
			if let Case::Refused(why) = self.case {
				return Err(why());
			}
			if matches!(self.case, Case::KnownBefore)
				|| (!first && matches!(self.case, Case::KnownAfter))
			{
				return Err(StorageError::OperationRecorded("applied".into()));
			}
			if !first && matches!(self.case, Case::LookupFailed) {
				return Err(StorageError::MutationUnknown);
			}
			// The worker has to decode a complete Wendelon fence, including the identity.
			let scope = (
				nilket_primitives::schema::TenantId::new(t.tenant_id.0),
				t.table_object_id,
				1u64,
				t.operation_id.client_uuid,
				t.operation_id.sequence_no,
			);
			let bytes = postcard::to_stdvec(&(scope, [9u8; 16], 67u64)).unwrap();
			let token = ScanFence::new(t.table_object_id, &bytes)?;
			*self.fence.lock().unwrap() = Some(token);
			Ok(UpdateAuthority::Conditional(token))
		}
		async fn write(&self, _: WriteRequest) -> Result<WriteOutcome, StorageError> {
			panic!("PD UPDATE took the unconditional path")
		}
		async fn conditional_write(
			&self,
			r: WriteRequest,
			token: ScanFence,
		) -> Result<WriteOutcome, StorageError> {
			self.events.lock().unwrap().push("write");
			assert_eq!(Some(token), *self.fence.lock().unwrap());
			assert_eq!(
				r.operation_id.unwrap().client_uuid,
				*self.id.get().as_bytes()
			);
			assert_eq!(r.payload.num_rows(), 3);
			Ok(WriteOutcome::new(3))
		}
	}

	async fn exercise(distributed: bool, case: Case) {
		let (result, events) = run(distributed, case).await;
		judge(case, result, &events);
	}

	async fn run(
		distributed: bool,
		case: Case,
	) -> (Result<Vec<RecordBatch>, QueryError>, Vec<&'static str>) {
		let catalog = Arc::new(catalog_with_tables([table_descriptor(
			1,
			"people",
			people_schema(),
		)]));
		let id = QueryId::new();
		let ctx = ExecutionContext::new(SessionId(1), id, TenantId(1), HlcBound(0));
		let probe = Arc::new(Probe {
			case,
			id,
			events: Mutex::default(),
			fence: Mutex::default(),
		});
		let plan = SqlPlanner::new()
			.plan("UPDATE people SET name = 'Updated'")
			.unwrap();
		let result = if distributed {
			let worker = spawn_worker(probe.clone(), WorkerId::from_u128(42)).await;
			DistributedQueryCoordinator::with_writer(
				catalog,
				Arc::new(StaticWorkerRegistry::new([worker.entry.clone()])),
				Arc::new(MemoryManager::new(16, 1024 * 1024)),
				Arc::new(toron::server::transport::TcpTransport::new()),
				PlannerConfig::default(),
				QueryBudget::test_default(),
				probe.clone(),
			)
			.execute_query_with_context(&plan, ctx)
			.await
		} else {
			QueryCoordinator::with_writer(
				catalog,
				Executor::with_context(probe.clone(), ctx),
				PlannerConfig::default(),
				probe.clone(),
			)
			.execute_mutation_with_query_id(&plan, id)
			.await
		};
		let events = probe.events.lock().unwrap().clone();
		(result, events)
	}

	fn judge(case: Case, result: Result<Vec<RecordBatch>, QueryError>, events: &[&str]) {
		match case {
			Case::Refused(_) => unreachable!("has its own tests"),
			Case::Write => {
				result.unwrap();
				assert_eq!(events, ["lookup", "scan", "write"]);
			}
			Case::KnownBefore | Case::KnownAfter => {
				assert!(matches!(
					result,
					Err(QueryError::Storage(StorageError::OperationRecorded(_)))
				));
				if matches!(case, Case::KnownBefore) {
					assert_eq!(events, ["lookup"]);
				} else {
					assert_eq!(events, ["lookup", "scan", "lookup"]);
				}
			}
			Case::Empty | Case::LookupFailed => {
				assert_eq!(events, ["lookup", "scan", "lookup"]);
				if matches!(case, Case::Empty) {
					assert_eq!(deleted_count(&result.unwrap()), 0);
				} else {
					assert!(matches!(
						result,
						Err(QueryError::Storage(StorageError::MutationUnknown))
					));
				}
			}
		}
	}

	const NOT_BEGUN: &str = "the UPDATE did not begin: storage did not confirm the state of its \
		operation. This attempt sent no write. If this operation id was used before, resolve that \
		operation; otherwise the statement may be sent again.";

	/// DC-395: the first lookup comes before the scan and the write. A caller that is told
	/// "mutation outcome unknown" there looks for a write that this attempt never sent.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn an_update_whose_first_lookup_fails_says_that_it_sent_no_write() {
		type Failure = fn() -> StorageError;
		let in_time = format!("statement timeout: {NOT_BEGUN}");
		let cases: [(Failure, &str); 2] = [
			(|| StorageError::MutationUnknown, NOT_BEGUN),
			(|| StorageError::MutationTimeout, &in_time),
		];
		for distributed in [false, true] {
			for (why, says) in cases {
				let (result, events) = run(distributed, Case::Refused(why)).await;
				assert_eq!(events, ["lookup"], "distributed {distributed}");
				let error = result.expect_err("the lookup failed");
				assert!(
					matches!(error, QueryError::Storage(_)),
					"distributed {distributed}: {error:?}"
				);
				assert_eq!(error.to_string(), says, "distributed {distributed}");
			}
		}
	}

	/// What storage does say at the first lookup reaches the caller as it is.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn an_answer_at_the_first_lookup_is_not_reworded() {
		let answers: [fn() -> StorageError; 4] = [
			|| StorageError::OperationRecorded("applied".into()),
			|| StorageError::UpdateTableChanged,
			|| StorageError::Cancelled,
			|| StorageError::PermissionDenied {
				source: "fixed refusal".into(),
			},
		];
		for distributed in [false, true] {
			for why in answers {
				let (result, events) = run(distributed, Case::Refused(why)).await;
				assert_eq!(events, ["lookup"], "distributed {distributed}");
				let error = result.expect_err("the lookup was refused");
				assert!(matches!(error, QueryError::Storage(_)), "{error:?}");
				assert_eq!(error.to_string(), why().to_string());
			}
		}
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn both_executors_fence_before_read_and_send_one_conditional_write() {
		for distributed in [false, true] {
			exercise(distributed, Case::Write).await;
		}
	}
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn recorded_ids_skip_the_scan_and_zero_requires_a_second_lookup() {
		for distributed in [false, true] {
			for case in [
				Case::KnownBefore,
				Case::KnownAfter,
				Case::LookupFailed,
				Case::Empty,
			] {
				exercise(distributed, case).await;
			}
		}
	}
}

/// Toron ADR 0634: an INSERT ... SELECT that is sent again is answered from its record when it
/// cannot repeat its payload, and before it says that it wrote nothing.
mod insert_select_retries {
	use super::*;
	use std::sync::Mutex;
	use toron::error::{QueryError, StorageError};
	use toron::storage::{
		OperationTarget, PayloadOrigin, ScanOrigin, ScanRequest, ScanStream, StorageScan,
		WriteOutcome,
	};

	#[derive(Clone, Copy, Debug, PartialEq)]
	enum Source {
		Rows,
		Empty,
	}

	/// What the storage says about the statement's operation id.
	#[derive(Clone, Copy, Debug, PartialEq)]
	enum Record {
		None,
		Applied,
		LookupFails,
	}

	struct Probe {
		source: Source,
		record: Record,
		id: QueryId,
		events: Mutex<Vec<&'static str>>,
	}

	#[async_trait::async_trait]
	impl StorageScan for Probe {
		async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
			self.events.lock().unwrap().push("scan");
			let batches = match self.source {
				Source::Rows => vec![people_batch()],
				Source::Empty => vec![],
			};
			Ok(ScanStream::from_batches(
				Arc::new(people_schema()),
				request.session_id,
				request.query_id,
				ScanOrigin::BaseRelation,
				batches,
			))
		}
	}

	#[async_trait::async_trait]
	impl StorageWrite for Probe {
		async fn write(&self, r: WriteRequest) -> Result<WriteOutcome, StorageError> {
			self.events.lock().unwrap().push(match r.payload_origin {
				PayloadOrigin::Fixed => "write of fixed rows",
				PayloadOrigin::Derived => "write of derived rows",
			});
			assert_eq!(
				r.operation_id.unwrap().client_uuid,
				*self.id.get().as_bytes()
			);
			assert_eq!(r.payload.num_rows(), 3);
			match self.record {
				Record::None => Ok(WriteOutcome::new(3)),
				// As the adapter answers a payload that was refused for a recorded id.
				Record::Applied => Err(StorageError::OperationRecorded("applied".into())),
				Record::LookupFails => panic!("no case writes with a look-up that fails"),
			}
		}
		async fn operation_unrecorded(&self, t: OperationTarget) -> Result<(), StorageError> {
			self.events.lock().unwrap().push("lookup");
			assert_eq!(t.operation_id.client_uuid, *self.id.get().as_bytes());
			assert_eq!(t.operation_id.sequence_no, 0);
			assert_eq!(t.tenant_id, TenantId(1));
			match self.record {
				Record::None => Ok(()),
				Record::Applied => Err(StorageError::OperationRecorded("applied".into())),
				Record::LookupFails => Err(StorageError::MutationUnknown),
			}
		}
	}

	/// The statement's answer and what the storage saw, in order.
	async fn send(
		distributed: bool,
		source: Source,
		record: Record,
	) -> (Result<Vec<RecordBatch>, QueryError>, Vec<&'static str>) {
		let catalog = Arc::new(catalog_with_tables([
			table_descriptor(1, "people", people_schema()),
			table_descriptor(2, "archive", people_schema()),
		]));
		let id = QueryId::new();
		let ctx = ExecutionContext::new(SessionId(1), id, TenantId(1), HlcBound(0));
		let probe = Arc::new(Probe {
			source,
			record,
			id,
			events: Mutex::default(),
		});
		let plan = SqlPlanner::new()
			.plan("INSERT INTO archive SELECT id, name FROM people")
			.unwrap();
		let result = if distributed {
			let worker = spawn_worker(probe.clone(), WorkerId::from_u128(43)).await;
			DistributedQueryCoordinator::with_writer(
				catalog,
				Arc::new(StaticWorkerRegistry::new([worker.entry.clone()])),
				Arc::new(MemoryManager::new(16, 1024 * 1024)),
				Arc::new(toron::server::transport::TcpTransport::new()),
				PlannerConfig::default(),
				QueryBudget::test_default(),
				probe.clone(),
			)
			.execute_query_with_context(&plan, ctx)
			.await
		} else {
			QueryCoordinator::with_writer(
				catalog,
				Executor::with_context(probe.clone(), ctx),
				PlannerConfig::default(),
				probe.clone(),
			)
			.execute_mutation_with_query_id(&plan, id)
			.await
		};
		let events = probe.events.lock().unwrap().clone();
		(result, events)
	}

	/// A storage that was written before the look-up existed: it has the write only.
	struct NoLookUp;

	#[async_trait::async_trait]
	impl StorageScan for NoLookUp {
		async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
			Ok(ScanStream::from_batches(
				Arc::new(people_schema()),
				request.session_id,
				request.query_id,
				ScanOrigin::BaseRelation,
				vec![],
			))
		}
	}

	#[async_trait::async_trait]
	impl StorageWrite for NoLookUp {
		async fn write(&self, _: WriteRequest) -> Result<WriteOutcome, StorageError> {
			panic!("an empty source writes nothing")
		}
	}

	/// The look-up's default is an error, so a storage that forgets it cannot answer "0 rows"
	/// for an operation that may have a record.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_storage_without_the_look_up_fails_an_empty_source_and_does_not_answer_zero_rows() {
		let catalog = Arc::new(catalog_with_tables([
			table_descriptor(1, "people", people_schema()),
			table_descriptor(2, "archive", people_schema()),
		]));
		let id = QueryId::new();
		let ctx = ExecutionContext::new(SessionId(1), id, TenantId(1), HlcBound(0));
		let storage = Arc::new(NoLookUp);
		let plan = SqlPlanner::new()
			.plan("INSERT INTO archive SELECT id, name FROM people")
			.unwrap();
		let result = QueryCoordinator::with_writer(
			catalog,
			Executor::with_context(storage.clone(), ctx),
			PlannerConfig::default(),
			storage,
		)
		.execute_mutation_with_query_id(&plan, id)
		.await;
		assert!(
			matches!(
				&result,
				Err(QueryError::Storage(StorageError::Internal { message }))
					if message.contains("look-up unavailable")
			),
			"got {result:?}"
		);
	}

	fn recorded(result: &Result<Vec<RecordBatch>, QueryError>) -> bool {
		matches!(
			result,
			Err(QueryError::Storage(StorageError::OperationRecorded(answer))) if answer == "applied"
		)
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn an_applied_statement_whose_source_is_now_empty_does_not_answer_zero_rows() {
		for distributed in [false, true] {
			let (result, events) = send(distributed, Source::Empty, Record::Applied).await;
			assert!(
				recorded(&result),
				"distributed {distributed}: the caller is told what is recorded, got {result:?}"
			);
			assert_eq!(events, ["scan", "lookup"], "distributed {distributed}");
		}
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_look_up_that_fails_before_zero_rows_is_an_error_and_never_zero_rows() {
		for distributed in [false, true] {
			let (result, events) = send(distributed, Source::Empty, Record::LookupFails).await;
			assert!(
				matches!(
					result,
					Err(QueryError::Storage(StorageError::MutationUnknown))
				),
				"distributed {distributed}: got {result:?}"
			);
			assert_eq!(events, ["scan", "lookup"], "distributed {distributed}");
		}
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn an_empty_source_with_no_record_answers_zero_rows_after_one_look_up() {
		for distributed in [false, true] {
			let (result, events) = send(distributed, Source::Empty, Record::None).await;
			assert_eq!(
				deleted_count(&result.unwrap()),
				0,
				"distributed {distributed}: the affected count"
			);
			assert_eq!(events, ["scan", "lookup"], "distributed {distributed}");
		}
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn the_payload_goes_once_as_derived_rows() {
		for distributed in [false, true] {
			let (result, events) = send(distributed, Source::Rows, Record::None).await;
			assert_eq!(
				deleted_count(&result.unwrap()),
				3,
				"distributed {distributed}: the affected count"
			);
			assert_eq!(
				events,
				["scan", "write of derived rows"],
				"distributed {distributed}"
			);

			let (result, events) = send(distributed, Source::Rows, Record::Applied).await;
			assert!(
				recorded(&result),
				"distributed {distributed}: a recorded answer reaches the caller, got {result:?}"
			);
			assert_eq!(
				events,
				["scan", "write of derived rows"],
				"distributed {distributed}"
			);
		}
	}
}
