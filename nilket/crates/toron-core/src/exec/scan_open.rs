//! Base-relation acquisition for the executor (ADR 551).
//!
//! Carved out of the exec root: acquisition is one concern with one door, and
//! ADR 354 bounds the root's size. `open_scan` is the only place an execution
//! path calls `StorageScan::scan`, so the span and the origin-classified
//! interval live here rather than at each of the routes that acquire rows.

use crate::exec::local;
use futures::StreamExt;
#[allow(unused_imports)]
use futures::stream::StreamExt as _;
use tracing::Instrument;

use super::runtime_filter::WithFilterCharge;
use super::{Batches, Executor, Memory, join};
use crate::distributed::budget::BudgetDimension;
use crate::error::ExecutionError;
use crate::storage::ScanRequest;
use arrow::record_batch::RecordBatch;

impl super::ExecutionContext {
	pub fn with_update_fence(mut self, fence: crate::storage::ScanFence) -> Self {
		self.update_fence = Some(fence);
		self
	}

	pub fn update_fence(&self) -> Option<crate::storage::ScanFence> {
		self.update_fence
	}

	pub fn with_runtime_filter(
		mut self,
		runtime_filter: Option<super::RuntimeFilterDescriptor>,
	) -> Self {
		self.runtime_filter = runtime_filter;
		self
	}
}

impl Executor {
	/// Keep the descriptor's reservation across open and until the metered reader drops.
	pub(super) async fn open_filtered_scan(
		&self,
		mut req: ScanRequest,
		filter: Option<WithFilterCharge<super::RuntimeFilterDescriptor>>,
	) -> Result<WithFilterCharge<crate::scan_metering::MeteredScanStream>, crate::error::StorageError>
	{
		let charge = if let Some(filter) = filter {
			req.runtime_filter = Some(filter.value);
			filter.charge
		} else {
			local::memory::Charge::default()
		};
		let value = self.open_scan(req).await?;
		Ok(WithFilterCharge { value, charge })
	}

	/// ADR 551: the one way an execution path acquires rows — bare node, fused
	/// aggregate and fused join alike — so `scan` means base-relation acquisition
	/// rather than acquisition that happened not to be fused.
	pub(crate) async fn open_scan(
		&self,
		req: ScanRequest,
	) -> Result<crate::scan_metering::MeteredScanStream, crate::error::StorageError> {
		let mut req = req;
		let cancel = req.local_cancel.clone();
		local::check(cancel.as_ref())?;
		if let Some(fence) = self
			.context
			.update_fence()
			.filter(|f| f.target() == req.table_object_id)
		{
			if req.read_bound.0 != 0 || self.context.read_bound.0 != 0 {
				return Err(crate::error::StorageError::Internal {
					message: "an update target cannot use a historical read bound".into(),
				});
			}
			req.update_fence = Some(fence);
		}
		let span = crate::scan_trace::storage_scan_span(&req);
		let stream = self
			.context
			.scan_meter
			.open(self.storage.scan(req).instrument(span))
			.await?;
		local::check(cancel.as_ref())?;
		Ok(stream.with_local_cancel(cancel))
	}

	pub(in crate::exec) async fn materialize_scan_stream_with_budget(
		&self,
		stream: crate::scan_metering::MeteredScanStream,
		row_limit: Option<usize>,
	) -> Result<Batches, ExecutionError> {
		let task_memory_cap = self.context.task_budget.memory.get();
		let memory = self.context.memory();
		let memory_cap = (memory.0.is_none() && task_memory_cap >= 64 * 1024 * 1024)
			.then(|| join::join_output_materialization_memory_cap(task_memory_cap));
		let schema = stream.schema().clone();
		let mut stream = stream;
		let mut rows = 0usize;
		let mut output_bytes = 0u64;
		let mut batches = Batches::default();
		while row_limit.map(|limit| rows < limit).unwrap_or(true) {
			self.context.check()?;

			let Some(batch) = stream.next().await else {
				break;
			};
			let batch = batch?;
			let batch = if let Some(limit) = row_limit {
				let remaining = limit - rows;
				if batch.num_rows() > remaining {
					batch.slice(0, remaining)
				} else {
					batch
				}
			} else {
				batch
			};
			rows = rows.saturating_add(batch.num_rows());
			output_bytes = output_bytes.saturating_add(batch.get_array_memory_size() as u64);
			if let Some(memory_cap) = memory_cap
				&& output_bytes > memory_cap
			{
				return Err(join::budget_exhausted(
					BudgetDimension::Memory,
					"scan output accumulator",
					output_bytes,
					memory_cap,
				));
			}
			batches.push(batch, memory, "scan output accumulator")?;
		}
		if batches.is_empty() {
			batches.push(
				RecordBatch::new_empty(schema),
				memory,
				"scan output accumulator",
			)?;
		}
		Ok(batches)
	}
}

#[cfg(test)]
mod tests {
	use crate::error::StorageError;
	use crate::exec::local::{LocalCancel, LocalExecution};

	use std::sync::{Arc, Mutex};

	use arrow::array::Int64Array;
	use arrow::datatypes::{DataType, Field, Schema, SchemaRef};

	use super::*;
	use crate::distributed::task_telemetry::{TaskPhaseReceipt, TaskTelemetry};
	use crate::exec::ExecutionContext;
	use crate::ir::ExecutionPlan;
	use crate::ir::{ColumnOrdinal, TableId};
	use crate::scan_metering::{Clock, ManualClock, ScanAcquisitionLedger, ScanMeter};
	use crate::storage::{ScanOrigin, ScanStream, StorageScan};
	use nilket_primitives::schema::TableObjectId;

	/// Micros the scripted storage charges for the whole read.
	const READ_COST: u64 = 40;

	fn schema() -> SchemaRef {
		Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]))
	}

	fn row_batch() -> RecordBatch {
		RecordBatch::try_new(
			schema(),
			vec![Arc::new(Int64Array::from(vec![1_i64, 2, 3]))],
		)
		.expect("batch builds")
	}

	#[derive(Debug)]
	struct Fixed(Vec<RecordBatch>);

	#[async_trait::async_trait]
	impl StorageScan for Fixed {
		async fn scan(&self, req: ScanRequest) -> Result<ScanStream, StorageError> {
			Ok(ScanStream::from_batches(
				schema(),
				req.session_id,
				req.query_id,
				ScanOrigin::BaseRelation,
				self.0.clone(),
			))
		}
	}

	fn collect(limit: u64) -> LocalExecution {
		use crate::exec::*;
		LocalExecution::new(
			SessionId(1),
			QueryId::from_u128(1),
			TenantId(1),
			HlcBound(1),
			local::LocalLimits {
				memory: ByteCount(limit),
				spill_bytes: ByteCount(0),
				spill_root: std::env::temp_dir(),
				partition_parallelism: 2,
			},
			LocalCancel::new(),
		)
		.unwrap()
	}

	fn project(input: ExecutionPlan, cast: bool) -> ExecutionPlan {
		use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
		let mut builder = BoundExprProgramBuilder::new();
		let column = builder.append_column(ResolvedColumn {
			name: ColumnName("k".into()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int64,
			nullable: false,
			pbc_eligible: false,
		});
		let ty = if cast {
			DataType::Float64
		} else {
			DataType::Int64
		};
		let root = if cast {
			builder.append_cast(column, ty.clone(), ty.clone())
		} else {
			column
		};
		builder.push_root(root);
		ExecutionPlan::Project {
			input: Box::new(input),
			exprs: builder.build(),
			output_schema: Arc::new(Schema::new(vec![Field::new("k", ty, false)])),
		}
	}

	fn refusal(err: ExecutionError, site: &str, requested_bytes: u64, limit: u64) {
		assert!(
			matches!(err,ExecutionError::BudgetExhausted{dimension:BudgetDimension::Memory,producer,requested,available,..} if producer==site && requested.get()==requested_bytes && available.get()==limit),
			"{err:?}"
		);
	}

	#[tokio::test]
	async fn adr0774_scan_union_isolation_and_partial_limit() {
		let fixed = Arc::new(Fixed(vec![row_batch(), row_batch()]));
		let plan = scan_plan();
		let (ok, err) = tokio::join!(
			collect(48).execute_bound(fixed.clone(), &plan),
			collect(47).execute_bound(fixed.clone(), &plan)
		);
		assert_eq!(ok.unwrap(), fixed.0);
		refusal(err.unwrap_err(), "scan output accumulator", 48, 47);
		let a = row_batch();
		let shared = Arc::new(Fixed(vec![a.slice(0, 1), a.slice(2, 1)]));
		assert_eq!(
			collect(24)
				.execute_bound(shared.clone(), &plan)
				.await
				.unwrap(),
			shared.0
		);
		let take = ExecutionPlan::Take {
			input: Box::new(project(scan_plan(), false)),
			limit: 1,
			output_schema: schema(),
		};
		let registered = collect(1).with_registered_batches([&a]).unwrap();
		assert!(
			collect(1)
				.with_registered_batches([])
				.unwrap()
				.with_registered_batches([&a])
				.is_err()
		);
		drop(a);
		assert_eq!(
			registered
				.execute_bound(shared.clone(), &take)
				.await
				.unwrap(),
			vec![shared.0[0].clone()]
		);
		refusal(
			collect(23)
				.execute_bound(shared.clone(), &take)
				.await
				.unwrap_err(),
			"scan output accumulator",
			24,
			23,
		);
		let independent = Arc::new(ScriptedStorage {
			clock: Arc::new(ManualClock::new()),
		});
		let union = ExecutionPlan::Union {
			left: Box::new(scan_plan()),
			right: Box::new(scan_plan()),
			output_schema: schema(),
		};
		refusal(
			collect(47)
				.execute_bound(independent.clone(), &union)
				.await
				.unwrap_err(),
			"scan output accumulator",
			48,
			47,
		);
		assert_eq!(
			collect(48)
				.execute_bound(independent.clone(), &union)
				.await
				.unwrap()
				.len(),
			2
		);
		refusal(
			collect(1)
				.with_registered_batches(&shared.0)
				.unwrap()
				.execute_bound(independent, &take)
				.await
				.unwrap_err(),
			"scan output accumulator",
			24,
			1,
		);
	}

	#[tokio::test]
	async fn adr0774_join_holds_both_children_and_selection_growth_is_atomic() {
		use crate::exec::join::JoinOutputRow;
		use crate::ir::{BroadcastReplayEligibility, JoinKind, JoinReplayId, JoinStrategy};
		let plan = ExecutionPlan::Join {
			replay_id: JoinReplayId::SYNTHETIC,
			replay_eligibility: BroadcastReplayEligibility::Terminal,
			left: Box::new(scan_plan()),
			right: Box::new(scan_plan()),
			kind: JoinKind::Inner,
			left_keys: vec![ColumnOrdinal(0)],
			right_keys: vec![ColumnOrdinal(0)],
			match_filter: None,
			null_safe_keys: false,
			strategy: JoinStrategy::HashPartitioned,
			output_schema: Arc::new(Schema::new(vec![
				Field::new("l", DataType::Int64, false),
				Field::new("r", DataType::Int64, false),
			])),
		};
		let independent = Arc::new(ScriptedStorage {
			clock: Arc::new(ManualClock::new()),
		});
		refusal(
			collect(47)
				.execute_bound(independent.clone(), &plan)
				.await
				.unwrap_err(),
			"scan output accumulator",
			48,
			47,
		);
		let result = collect(1 << 20)
			.execute_bound(independent, &plan)
			.await
			.unwrap();
		assert_eq!(result[0].num_rows(), 3);
		assert_eq!(result[0].column(0), result[0].column(1));
		let width = size_of::<JoinOutputRow>() as u64;
		for limit in [12 * width - 1, 12 * width] {
			let mut execution = collect(limit);
			let ctx = execution.test_context();
			let owner = ctx.memory().0.unwrap();
			let mut selection =
				crate::exec::local::memory::RetainedVec::new(ctx.cancel(), "join selection");
			for left in 0..4 {
				selection
					.push(JoinOutputRow::LeftFillNull { left })
					.unwrap();
			}
			let next = selection.push(JoinOutputRow::Paired { left: 3, right: 9 });
			if limit < 12 * width {
				refusal(next.unwrap_err(), "join selection", 12 * width, limit);
				assert_eq!(selection.len(), 4);
				assert_eq!(owner.snapshot(), (4 * width, 4 * width, 0));
			} else {
				next.unwrap();
				assert_eq!(owner.snapshot(), (8 * width, 12 * width, 0));
			}
			drop(selection);
			assert_eq!(owner.snapshot().0, 0);
		}
	}

	#[tokio::test]
	async fn adr0774_registered_copies_and_sort() {
		let fixed = Arc::new(Fixed(vec![row_batch(), row_batch()]));
		let cast = project(scan_plan(), true);
		let registered = |limit| collect(limit).with_registered_batches(&fixed.0).unwrap();
		let err = registered(1)
			.execute_bound(fixed.clone(), &cast)
			.await
			.unwrap_err();
		assert!(matches!(
			err,
			ExecutionError::BudgetExhausted {
				producer: "expression column",
				..
			}
		));
		let sort = ExecutionPlan::Sort {
			input: Box::new(scan_plan()),
			order_by: vec![crate::ir::ExecutionSortKey {
				ordinal: ColumnOrdinal(0),
				descending: false,
				nulls_first: true,
			}],
			limit: Some(1),
			offset: 0,
			output_schema: schema(),
		};
		let concat = arrow::compute::concat_batches(&schema(), &fixed.0).unwrap();
		let capacity = concat.column(0).to_data().buffers()[0].capacity() as u64;
		refusal(
			registered(capacity - 1)
				.execute_bound(fixed.clone(), &sort)
				.await
				.unwrap_err(),
			"sort concat",
			capacity,
			capacity - 1,
		);
		assert_eq!(
			registered(4096)
				.execute_bound(fixed.clone(), &sort)
				.await
				.unwrap()[0]
				.num_rows(),
			1
		);
	}

	#[tokio::test]
	async fn adr0774_zero_width_and_recursion() {
		let storage = Arc::new(Fixed(vec![row_batch()]));
		let empty = ExecutionPlan::Project {
			input: Box::new(scan_plan()),
			exprs: crate::ir::BoundExprProgramBuilder::new().build(),
			output_schema: Arc::new(Schema::empty()),
		};
		let out = collect(24)
			.execute_bound(storage.clone(), &empty)
			.await
			.unwrap();
		assert_eq!((out[0].num_rows(), out[0].num_columns()), (3, 0));
		let recursive = ExecutionPlan::RecursiveCte {
			seed: Box::new(scan_plan()),
			recursive: Box::new(ExecutionPlan::EmptyRelation { schema: schema() }),
			output_schema: schema(),
		};
		let total = 24 + 3 * size_of::<Vec<crate::ir::ScalarValue>>() as u64;
		refusal(
			collect(total - 1)
				.execute_bound(storage.clone(), &recursive)
				.await
				.unwrap_err(),
			"recursive rows",
			total,
			total - 1,
		);
		assert_eq!(
			collect(4096)
				.execute_bound(storage.clone(), &recursive)
				.await
				.unwrap(),
			storage.0
		);
	}

	#[tokio::test]
	async fn adr0774_predicate_intermediates_and_release() {
		use crate::ir::{
			BoundBinaryOp, BoundExprProgramBuilder, ColumnName, FilterDisposition, ResolvedColumn,
		};
		let mut b = BoundExprProgramBuilder::new();
		let k = b.append_column(ResolvedColumn {
			name: ColumnName("k".into()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int64,
			nullable: false,
			pbc_eligible: false,
		});
		let cast = b.append_cast(k, DataType::Float64, DataType::Float64);
		let predicate = b.append_binary(BoundBinaryOp::Gt, cast, cast, DataType::Boolean);
		b.push_root(predicate);
		let plan = ExecutionPlan::Filter {
			input: Box::new(scan_plan()),
			predicate: b.build(),
			disposition: FilterDisposition::EvaluateInToron,
		};
		let values = Arc::new(Int64Array::from(vec![5i64; 512])) as arrow::array::ArrayRef;
		let storage = Arc::new(Fixed(vec![
			RecordBatch::try_new(schema(), vec![values.clone()]).unwrap(),
		]));
		let capacity = arrow::compute::cast(&values, &DataType::Float64)
			.unwrap()
			.to_data()
			.buffers()[0]
			.capacity() as u64;
		for (limit, stop) in [
			(capacity - 1, false),
			(capacity * 4, false),
			(capacity * 4, true),
		] {
			let mut execution = collect(limit).with_registered_batches(&storage.0).unwrap();
			let context = execution.test_context();
			let owner = context.memory().0.unwrap().clone();
			if stop {
				context.cancel().unwrap().cancel();
			}
			let result = execution.execute_bound(storage.clone(), &plan).await;
			if stop {
				assert!(matches!(
					result,
					Err(ExecutionError::Storage(StorageError::Cancelled))
				));
			} else if limit < capacity {
				refusal(result.unwrap_err(), "expression column", capacity, limit);
			} else {
				assert_eq!(result.unwrap()[0].num_rows(), 0);
			}
			let (used, peak, refs) = owner.snapshot();
			assert_eq!((used, refs), (0, 0));
			assert!(peak <= limit);
		}
	}

	#[tokio::test]
	async fn adr0774_window_exchange_repeat_and_filter() {
		use crate::ir::{
			BoundBinaryOp, BoundExprProgramBuilder, BoundWindowCall, ColumnName, FilterDisposition,
			ResolvedColumn, ScalarValue, WindowFunction,
		};
		let source = Arc::new(Fixed(vec![row_batch()]));
		let run = |limit| collect(limit).with_registered_batches(&source.0).unwrap();
		let mut key = BoundExprProgramBuilder::new();
		let k = key.append_column(ResolvedColumn {
			name: ColumnName("k".into()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int64,
			nullable: false,
			pbc_eligible: false,
		});
		let one = key.append_literal(ScalarValue::Int64(Some(1)));
		let predicate = key.append_binary(BoundBinaryOp::Gt, k, one, DataType::Boolean);
		key.push_root(predicate);
		let filter = ExecutionPlan::Filter {
			input: Box::new(scan_plan()),
			predicate: key.build(),
			disposition: FilterDisposition::EvaluateInToron,
		};
		let ExecutionPlan::Project { exprs, .. } = project(scan_plan(), false) else {
			unreachable!()
		};
		let exchange = ExecutionPlan::Exchange {
			input: Box::new(scan_plan()),
			partition_count: 2,
			key: exprs,
		};
		let window = ExecutionPlan::Window {
			input: Box::new(scan_plan()),
			partition_by: BoundExprProgramBuilder::new().build(),
			order_by: vec![],
			functions: vec![BoundWindowCall {
				function: WindowFunction::RowNumber,
				arg: None,
				frame: None,
				ignore_nulls: false,
			}],
			output_schema: Arc::new(Schema::new(vec![
				Field::new("k", DataType::Int64, false),
				Field::new("rn", DataType::Int64, false),
			])),
		};
		let repeat = ExecutionPlan::Repeat {
			input: Box::new(scan_plan()),
			count_column: ColumnOrdinal(0),
			output_schema: Arc::new(Schema::empty()),
		};
		refusal(
			run(23)
				.execute_bound(source.clone(), &repeat)
				.await
				.unwrap_err(),
			"repeat indices",
			24,
			23,
		);
		assert_eq!(
			run(24)
				.execute_bound(source.clone(), &repeat)
				.await
				.unwrap()[0]
				.num_rows(),
			6
		);
		for plan in [filter, exchange, window] {
			let expected = Executor::with_context(source.clone(), ExecutionContext::local_test())
				.execute_bound(&plan, None)
				.await
				.unwrap();
			let mut high = 8192;
			let mut low = 1;
			while low < high {
				let limit = (high + low) / 2;
				match run(limit).execute_bound(source.clone(), &plan).await {
					Ok(actual) => {
						assert_eq!(actual, expected);
						high = limit;
					}
					Err(ExecutionError::BudgetExhausted {
						dimension: BudgetDimension::Memory,
						requested,
						available,
						..
					}) => {
						assert!(requested.get() > limit);
						assert_eq!(available.get(), limit);
						low = limit + 1;
					}
					Err(err) => panic!("{err:?}"),
				}
			}
			assert!(high > 1);
			assert_eq!(
				run(high)
					.execute_bound(source.clone(), &plan)
					.await
					.unwrap(),
				expected
			);
			let err = run(high - 1)
				.execute_bound(source.clone(), &plan)
				.await
				.unwrap_err();
			assert!(
				matches!(err,ExecutionError::BudgetExhausted{dimension:BudgetDimension::Memory,requested,available,..} if requested.get()==high && available.get()==high-1)
			);
		}
	}

	/// Storage whose read consumes a fixed, injected amount of time.
	///
	/// The cost is charged on the shared clock rather than by sleeping, so the
	/// measured interval is exact and a fast in-memory read cannot measure zero —
	/// which is what would let the old authority pass this control by accident.
	#[derive(Debug)]
	struct ScriptedStorage {
		clock: Arc<ManualClock>,
	}

	#[async_trait::async_trait]
	impl StorageScan for ScriptedStorage {
		async fn scan(
			&self,
			request: crate::storage::ScanRequest,
		) -> Result<ScanStream, crate::error::StorageError> {
			self.clock.advance(READ_COST);
			Ok(ScanStream::from_batches(
				schema(),
				request.session_id,
				request.query_id,
				ScanOrigin::BaseRelation,
				vec![row_batch()],
			))
		}
	}

	fn scan_plan() -> ExecutionPlan {
		use nilket_primitives::schema::{
			LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy,
			TableSchemaDescriptor,
		};
		let descriptor = TableSchemaDescriptor::new(
			TableObjectId::new([7; 16]),
			1,
			"default",
			"scan_route",
			schema().as_ref(),
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("k".to_string())),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor");
		ExecutionPlan::Scan {
			local_table_id: TableId(1),
			table: TableObjectId::new([7; 16]),
			fingerprint: descriptor.physical_descriptor_fingerprint,
			schema: schema(),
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

	/// A global aggregate directly over the scan: the fused route.
	fn fused_plan() -> ExecutionPlan {
		use crate::ir::{AggregateFunction, BoundAggregateCall, BoundExprProgramBuilder};
		ExecutionPlan::Aggregate {
			input: Box::new(scan_plan()),
			group_expr: BoundExprProgramBuilder::new().build(),
			aggr_expr: vec![BoundAggregateCall {
				function: AggregateFunction::CountAll,
				args: BoundExprProgramBuilder::new().build(),
			}],
			output_schema: Arc::new(Schema::new(vec![Field::new(
				"count",
				DataType::Int64,
				false,
			)])),
		}
	}

	/// Execute a plan through the real executor and task-telemetry path, and
	/// return what the receipt publishes as base-relation scan time.
	async fn published_scan_micros(plan: &ExecutionPlan) -> u64 {
		let clock = Arc::new(ManualClock::new());
		let storage = Arc::new(ScriptedStorage {
			clock: clock.clone(),
		});
		let telemetry = Arc::new(Mutex::new(TaskTelemetry::default()));
		let meter = ScanMeter::new(
			clock.clone() as Arc<dyn Clock>,
			Arc::new(ScanAcquisitionLedger::new()),
			Arc::new(crate::phase_ledger::TaskPhaseLedger::new(
				clock as Arc<dyn Clock>,
			)),
		);
		// `with_task_telemetry` installs a system meter, so the injected one has
		// to come after it.
		let context = ExecutionContext::local_test()
			.with_task_telemetry(telemetry.clone())
			.with_scan_meter(meter);
		let executor = Executor::with_context(storage, context);

		executor
			.execute_bound(plan, None)
			.await
			.expect("plan executes");

		let telemetry = telemetry.lock().expect("telemetry");
		assert_eq!(telemetry.phase_receipt, TaskPhaseReceipt::Sealed);
		telemetry.phases.scan_micros
	}

	/// The engine-facing control ADR 550 lacked.
	///
	/// The same base-relation read, executed once at a bare `Scan` node and once
	/// fused into a global aggregate, must attribute the **same** base-scan time.
	/// Both arms use identical scripted storage and one injected clock schedule,
	/// so any difference is the route and nothing else.
	///
	/// Red under the bare-node authority: the bare arm reports the read and the
	/// fused arm reports zero, because `scan_micros` is written only where a bare
	/// `Scan` node executes. It passes once publication moves to the metered
	/// ledger, which measures the read on both routes.
	#[tokio::test]
	async fn bare_and_fused_routes_publish_equal_base_scan_time() {
		let bare = scan_plan();
		let fused = fused_plan();

		// The route difference is asserted directly, not inferred from the plan's
		// SQL or its output shape.
		assert!(
			!crate::exec::aggregate::fuses_scan_into_global_aggregate(&bare),
			"the bare arm reads at an ExecutionPlan::Scan node"
		);
		assert!(
			crate::exec::aggregate::fuses_scan_into_global_aggregate(&fused),
			"the fused arm reads inside a streaming global aggregate"
		);

		let bare_micros = published_scan_micros(&bare).await;
		let fused_micros = published_scan_micros(&fused).await;

		assert_eq!(
			bare_micros, READ_COST,
			"the bare route measures the scripted read exactly"
		);
		assert_eq!(
			bare_micros, fused_micros,
			"the same read must attribute the same base-scan time on both routes"
		);
	}

	/// A broken ledger does not turn into a successful zero-valued receipt at the
	/// executor boundary. The query still succeeds; only its attribution is
	/// withheld, with the exact veto carried on the telemetry record.
	#[tokio::test]
	async fn a_ledger_fault_withholds_the_published_phase_receipt() {
		let clock = Arc::new(ManualClock::new());
		let phases = Arc::new(crate::phase_ledger::TaskPhaseLedger::new(
			clock.clone() as Arc<dyn Clock>
		));
		phases.record_clock_regression();
		let meter = ScanMeter::new(
			clock as Arc<dyn Clock>,
			Arc::new(ScanAcquisitionLedger::new()),
			phases,
		);
		let telemetry = Arc::new(Mutex::new(TaskTelemetry::default()));
		let context = ExecutionContext::local_test()
			.with_task_telemetry(telemetry.clone())
			.with_scan_meter(meter);
		let executor = Executor::with_context(
			Arc::new(ScriptedStorage {
				clock: Arc::new(ManualClock::new()),
			}),
			context,
		);

		executor
			.execute_bound(&ExecutionPlan::EmptyRelation { schema: schema() }, None)
			.await
			.expect("instrumentation veto does not fail the query");

		assert!(matches!(
			telemetry.lock().expect("telemetry").phase_receipt,
			TaskPhaseReceipt::Withheld(faults) if faults.clock_regressions == 1
		));
	}

	#[tokio::test(flavor = "current_thread")]
	async fn adr0773_idle_cancellation_never_polls_the_reader() {
		for metered in [false, true] {
			let meter = if metered {
				ScanMeter::system()
			} else {
				ScanMeter::disabled()
			};
			let token = LocalCancel::new();
			let inner = futures::stream::once(async { Ok(row_batch()) })
				.chain(futures::stream::poll_fn(|_| panic!("polled after stop")));
			let stream = ScanStream::new(
				schema(),
				crate::ir::SessionId(1),
				crate::ir::QueryId::from_u128(1),
				ScanOrigin::BaseRelation,
				inner.boxed(),
			);
			let mut stream = crate::scan_metering::MeteredScanStream::new(stream, &meter)
				.with_local_cancel(Some(token.clone()));
			assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 3);
			token.cancel();
			assert!(matches!(
				stream.next().await,
				Some(Err(StorageError::Cancelled))
			));
			assert!(stream.next().await.is_none());
		}
	}

	#[tokio::test(flavor = "current_thread")]
	async fn adr0773_parked_read_reaps_before_stop() {
		for metered in [false, true] {
			for completion in 0..3 {
				let clock = Arc::new(ManualClock::new());
				let ledger = Arc::new(ScanAcquisitionLedger::new());
				let meter = if metered {
					ScanMeter::new(
						clock.clone(),
						ledger.clone(),
						Arc::new(crate::phase_ledger::TaskPhaseLedger::new(clock.clone())),
					)
				} else {
					ScanMeter::disabled()
				};
				let token = LocalCancel::new();
				let reader = token.clone();
				let (release, gate) = tokio::sync::oneshot::channel::<()>();
				let (finished, reaped) = tokio::sync::oneshot::channel();
				let work = tokio::task::spawn_blocking(move || gate.blocking_recv().unwrap());
				let pending = async move {
					reader.cancelled().await;
					work.await.unwrap();
					finished.send(()).unwrap();
					match completion {
						0 => Some(Ok(row_batch())),
						1 => None,
						_ => Some(Err(StorageError::Internal {
							message: "read failure".into(),
						})),
					}
				};
				let inner = futures::stream::once(pending)
					.filter_map(futures::future::ready)
					.boxed();
				let stream = ScanStream::new(
					schema(),
					crate::ir::SessionId(1),
					crate::ir::QueryId::from_u128(1),
					ScanOrigin::BaseRelation,
					inner,
				);
				let mut stream = crate::scan_metering::MeteredScanStream::new(stream, &meter)
					.with_local_cancel(Some(token.clone()));
				assert!(futures::poll!(stream.next()).is_pending());
				token.cancel();
				assert!(futures::poll!(stream.next()).is_pending());
				clock.advance(7);
				release.send(()).unwrap();
				let error = stream.next().await.unwrap().unwrap_err();
				reaped.await.unwrap();
				if completion == 2 {
					assert!(matches!(error, StorageError::Internal { .. }));
				} else {
					assert!(matches!(error, StorageError::Cancelled));
				}
				assert!(stream.next().await.is_none());
				assert_eq!(ledger.base_relation_micros(), if metered { 7 } else { 0 });
			}
		}
	}

	#[cfg(panic = "unwind")]
	struct PanicScan {
		state: Arc<local::LocalState>,
		release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
	}

	#[cfg(panic = "unwind")]
	#[async_trait::async_trait]
	impl StorageScan for PanicScan {
		async fn scan(&self, _: ScanRequest) -> Result<ScanStream, StorageError> {
			let registration = self.state.register();
			let pending = self.release.lock().unwrap().take().unwrap();
			tokio::task::spawn_blocking(move || {
				let _job = registration;
				pending.blocking_recv().unwrap();
			});
			panic!("parent scan panic")
		}
	}

	#[cfg(panic = "unwind")]
	#[tokio::test(flavor = "current_thread")]
	async fn adr0773_parent_unwind_drains_before_cleanup_and_isolates_other_collect() {
		use futures::FutureExt;
		let token = LocalCancel::new();
		let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
		let mut owner = LocalExecution::fixture(root.clone(), 8, token.clone());
		let state = owner.test_context().local.clone().unwrap();
		let (release, pending) = tokio::sync::oneshot::channel();
		let scan = Arc::new(PanicScan {
			state: state.clone(),
			release: Mutex::new(Some(pending)),
		});
		let plan = scan_plan();
		let mut run =
			Box::pin(std::panic::AssertUnwindSafe(owner.execute_bound(scan, &plan)).catch_unwind());
		tokio::select! {
			_ = token.cancelled() => {},
			_ = &mut run => panic!("returned before reaping worker"),
			_ = tokio::time::sleep(std::time::Duration::from_secs(10)) => panic!("unwind watchdog"),
		}
		assert_eq!(state.outstanding(), 1);
		let dir = state.directory.lock().unwrap().clone().unwrap();
		let sibling = LocalExecution::fixture(root.clone(), 8, LocalCancel::new());
		let result = sibling
			.execute_bound(
				Arc::new(ScriptedStorage {
					clock: Arc::new(ManualClock::new()),
				}),
				&plan,
			)
			.await
			.unwrap();
		assert_eq!(result[0].num_rows(), 3);
		assert!(dir.exists());
		release.send(()).unwrap();
		let panic = run.await.unwrap_err();
		assert_eq!(panic.downcast_ref::<&str>(), Some(&"parent scan panic"));
		assert_eq!(state.outstanding(), 0);
		std::fs::remove_dir(root).unwrap();
	}

	#[derive(Debug)]
	struct StopScan {
		after: usize,
		opens: std::sync::atomic::AtomicUsize,
	}

	#[async_trait::async_trait]
	impl StorageScan for StopScan {
		async fn scan(&self, req: ScanRequest) -> Result<ScanStream, StorageError> {
			self.opens
				.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
			let token = req.local_cancel.expect("bound local request");
			let after = self.after;
			if after == 0 {
				token.cancel();
			}
			let mut step = 0;
			let batches = futures::stream::poll_fn(move |_| {
				step += 1;
				if step == after {
					token.cancel();
				}
				std::task::Poll::Ready((step <= 2).then(|| Ok(row_batch())))
			});
			Ok(ScanStream::new(
				schema(),
				req.session_id,
				req.query_id,
				ScanOrigin::BaseRelation,
				batches.boxed(),
			))
		}
	}

	#[tokio::test(flavor = "current_thread")]
	async fn adr0773_local_stops_at_scan_boundaries() {
		let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
		for plan in [scan_plan(), fused_plan()] {
			for after in [0, 1, 2, 3, 4] {
				let token = LocalCancel::new();
				let collect = LocalExecution::fixture(root.clone(), 0, token.clone());
				let storage = Arc::new(StopScan {
					after,
					opens: Default::default(),
				});
				if after == 4 {
					token.cancel();
				}
				let result = collect.execute_bound(storage.clone(), &plan).await;
				assert!(matches!(
					result,
					Err(ExecutionError::Storage(StorageError::Cancelled))
				));
				assert_eq!(
					storage.opens.load(std::sync::atomic::Ordering::Relaxed),
					usize::from(after != 4)
				);
				let next = LocalExecution::fixture(root.clone(), 0, LocalCancel::new());
				assert!(
					!next
						.execute_bound(
							Arc::new(ScriptedStorage {
								clock: Arc::new(ManualClock::new())
							}),
							&plan
						)
						.await
						.unwrap()
						.is_empty()
				);
			}
		}
		assert!(!root.exists());
	}

	#[tokio::test(flavor = "current_thread")]
	async fn adr0773_explicit_context_and_grouped_answers() {
		if std::env::var_os("ADR0773_CHILD").is_none() {
			for disable in [false, true] {
				let mut child = std::process::Command::new(std::env::current_exe().unwrap());
				child
					.arg("adr0773_explicit_context_and_grouped_answers")
					.env("ADR0773_CHILD", "1")
					.env("TORON_PARTITION_PARALLELISM", "19")
					.env("TORON_JOIN_SPILL_DIR", "conflicting");
				for name in [
					"TORON_LOCAL_GROUPED_EXCHANGE_BYPASS",
					"TORON_TPCH_BORROW_SINGLE_UTF8_GROUP_KEY",
					"TORON_EXEC_PRIMITIVE_INT64_COUNT",
				] {
					if disable {
						child.env(name, "0");
					} else {
						child.env_remove(name);
					}
				}
				assert!(child.status().unwrap().success());
			}
			return;
		}
		let legacy = ExecutionContext::local_test();
		assert_eq!(legacy.partition_parallelism, 19);
		assert_eq!(legacy.join_spill_dir, std::path::Path::new("conflicting"));
		assert!(legacy.cancel().is_none());
		let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
		let mut execution = LocalExecution::fixture(root.clone(), 12345, LocalCancel::new())
			.with_quantile_seed([7; 32]);
		let clock = execution.statement_timestamp_nanos();
		let ctx = execution.test_context();
		assert_eq!(clock, ctx.statement_timestamp_nanos);
		assert_eq!(ctx.partition_parallelism, 2);
		assert_eq!(ctx.join_spill_dir, root);
		assert_eq!(ctx.task_budget.memory.get(), 128 * 1024 * 1024);
		assert_eq!(ctx.task_budget.spill_bytes.get(), 12345);
		assert_eq!(ctx.task_budget.shuffle_bytes.get(), 0);
		assert_eq!(ctx.quantile_execution_seed, [7; 32]);
		assert!(!root.exists());
		let mut plan = fused_plan();
		let ExecutionPlan::Aggregate {
			group_expr,
			output_schema,
			..
		} = &mut plan
		else {
			unreachable!()
		};
		let mut expr = crate::ir::BoundExprProgramBuilder::new();
		let key = expr.append_column(crate::ir::ResolvedColumn {
			name: crate::ir::ColumnName("k".into()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int64,
			nullable: false,
			pbc_eligible: false,
		});
		expr.push_root(key);
		*group_expr = expr.build();
		*output_schema = Arc::new(Schema::new(vec![
			Field::new("k", DataType::Int64, false),
			Field::new("count", DataType::Int64, false),
		]));
		let batches = execution
			.execute_bound(
				Arc::new(ScriptedStorage {
					clock: Arc::new(ManualClock::new()),
				}),
				&plan,
			)
			.await
			.unwrap();
		let mut rows = Vec::new();
		for batch in batches {
			let col = |index| {
				batch
					.column(index)
					.as_any()
					.downcast_ref::<Int64Array>()
					.unwrap()
			};
			for row in 0..batch.num_rows() {
				rows.push((col(0).value(row), col(1).value(row)));
			}
		}
		rows.sort();
		assert_eq!(rows, [(1, 1), (2, 1), (3, 1)]);
		std::fs::remove_dir(root).unwrap();
	}
}

#[cfg(test)]
mod range_shape_tests {
	use super::*;
	use arrow::datatypes::{DataType, Field, Schema};

	fn canonical() -> arrow::datatypes::SchemaRef {
		crate::ir::range_relation_schema()
	}

	fn pruned() -> arrow::datatypes::SchemaRef {
		std::sync::Arc::new(Schema::empty())
	}

	#[test]
	fn adr0578_pruned_batches_carry_their_rows_across_the_batch_boundary() {
		// 8,192 is the batch width, so 20,000 rows is three batches with a
		// short tail — the case where a row count inferred from arrays (there
		// are none) would silently read as zero.
		let batches = synthesize_range_batches(20_000, &pruned(), None).expect("pruned range");
		assert_eq!(batches.len(), 3, "20,000 rows split at 8,192");
		assert_eq!(
			batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
			20_000,
			"the rows survive having no columns"
		);
		for batch in &batches {
			assert_eq!(batch.num_columns(), 0, "a pruned range carries no values");
		}
	}

	#[test]
	fn adr0578_the_canonical_shape_still_emits_ordinals() {
		let batches = synthesize_range_batches(3, &canonical(), None).expect("canonical range");
		let ordinals = batches[0]
			.column(0)
			.as_any()
			.downcast_ref::<arrow::array::Int64Array>()
			.expect("ordinal column");
		assert_eq!(ordinals.values(), &[0, 1, 2]);
	}

	#[test]
	fn adr0578_an_unbound_malformed_schema_is_refused_by_name() {
		// A plan can arrive over the wire without binding, so execution
		// validates. Before this cut the mismatch reached an `expect` and
		// panicked the worker; it must be a typed error naming both shapes.
		let malformed: arrow::datatypes::SchemaRef =
			std::sync::Arc::new(Schema::new(vec![Field::new(
				"not_ordinal",
				DataType::Utf8,
				true,
			)]));
		let error = synthesize_range_batches(4, &malformed, None)
			.expect_err("a non-canonical, non-empty range schema must refuse");
		let ExecutionError::InvalidExpression { message } = error else {
			panic!("the refusal must be typed, not a generic failure");
		};
		assert!(
			message.contains("canonical") && message.contains("no columns"),
			"the refusal names both admitted shapes: {message}"
		);

		// A wrongly-typed or nullable ordinal is equally unadmitted — the
		// column name alone must not be enough to pass.
		for field in [
			Field::new("ordinal", DataType::Int32, false),
			Field::new("ordinal", DataType::Int64, true),
		] {
			let near_miss: arrow::datatypes::SchemaRef =
				std::sync::Arc::new(Schema::new(vec![field]));
			assert!(
				matches!(
					synthesize_range_batches(4, &near_miss, None),
					Err(ExecutionError::InvalidExpression { .. })
				),
				"a near-miss ordinal must refuse rather than be treated as canonical"
			);
		}
	}
}

/// ADR 578: the two schemas a physical range may carry. A consumer that reads
/// the ordinal gets the canonical column; a consumer that reads only
/// cardinality — a keyless `COUNT(*)`, whose required-column pruning removes
/// every value — gets no columns and keeps its rows.
enum RangeShape {
	/// The canonical non-null `Int64` `ordinal` column.
	Ordinals,
	/// Pruned to zero value columns; the rows still exist.
	CardinalityOnly,
}

fn range_shape(schema: &arrow::datatypes::SchemaRef) -> Result<RangeShape, ExecutionError> {
	if schema.fields().is_empty() {
		return Ok(RangeShape::CardinalityOnly);
	}
	if schema.fields() == crate::ir::range_relation_schema().fields() {
		return Ok(RangeShape::Ordinals);
	}
	// A bound plan only ever carries the two shapes above. One that does not
	// arrived without binding, so it is refused by name rather than being
	// forced into an ordinal column it never described.
	Err(ExecutionError::InvalidExpression {
		message: format!(
			"range source requires either the canonical non-null Int64 `ordinal` column or no \
			 columns after pruning; got {:?}",
			schema.fields()
		),
	})
}

/// Synthesizes the range relation's batches: `count` rows in `[0, count)`,
/// split at the standard batch width. Rows carry the ordinal when a consumer
/// needs the value, and carry only their count when pruning proved none does
/// (ADR 578). The cardinality cap is re-enforced here — a plan can arrive over
/// the wire without ever passing the binder, and this source materializes, so
/// an unbounded count is an unbounded memory commitment.
#[cfg(test)]
pub(super) fn synthesize_range_batches(
	count: i64,
	schema: &arrow::datatypes::SchemaRef,
	cancel: Option<&local::LocalCancel>,
) -> Result<Vec<RecordBatch>, ExecutionError> {
	Ok(retained_range(count, schema, cancel, Memory::default())?.handoff())
}
pub(super) fn retained_range(
	count: i64,
	schema: &arrow::datatypes::SchemaRef,
	cancel: Option<&local::LocalCancel>,
	memory: Memory<'_>,
) -> Result<Batches, ExecutionError> {
	local::check(cancel)?;
	const RANGE_BATCH_ROWS: i64 = 8_192;
	if count > crate::ir::RANGE_MAX_CARDINALITY {
		return Err(ExecutionError::InvalidExpression {
			message: format!(
				"range cardinality {count} exceeds the materializing source's cap of {}",
				crate::ir::RANGE_MAX_CARDINALITY
			),
		});
	}
	let shape = range_shape(schema)?;
	if count <= 0 {
		return memory.single(RecordBatch::new_empty(schema.clone()), "range");
	}
	let mut batches = Batches::default();
	let mut start = 0_i64;
	while start < count {
		local::check(cancel)?;

		let end = (start + RANGE_BATCH_ROWS).min(count);
		let batch = match shape {
			RangeShape::Ordinals => {
				let ordinals = arrow::array::Int64Array::from_iter_values(start..end);
				RecordBatch::try_new(schema.clone(), vec![std::sync::Arc::new(ordinals)]).map_err(
					|error| ExecutionError::InvalidExpression {
						message: format!("range batch does not match its schema: {error}"),
					},
				)?
			}
			// A zero-field batch needs its row count stated: with no array to
			// infer it from, Arrow would otherwise call this batch empty.
			RangeShape::CardinalityOnly => RecordBatch::try_new_with_options(
				schema.clone(),
				Vec::new(),
				&arrow::record_batch::RecordBatchOptions::new()
					.with_row_count(Some((end - start) as usize)),
			)
			.map_err(|error| ExecutionError::InvalidExpression {
				message: format!("range cardinality batch is malformed: {error}"),
			})?,
		};
		batches.push(batch, memory, "range")?;
		start = end;
	}
	Ok(batches)
}

#[cfg(test)]
mod update_fence_tests {
	use crate::error::StorageError;
	use crate::exec::{ExecutionContext, Executor};
	use crate::ir::TableId;
	use crate::storage::{
		HlcBound, RowIdentityProjection, ScanFence, ScanRequest, ScanStream, ScanTablePin,
		StorageScan,
	};
	use nilket_primitives::schema::TableObjectId;
	use std::sync::{Arc, Mutex};

	#[derive(Default)]
	struct Observer(Mutex<Vec<Option<ScanFence>>>);
	#[async_trait::async_trait]
	impl StorageScan for Observer {
		async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
			self.0.lock().unwrap().push(request.update_fence().copied());
			Err(StorageError::Cancelled)
		}
	}

	#[tokio::test]
	async fn every_target_alias_gets_the_fence_and_a_historical_target_never_opens() {
		let target = TableObjectId::new([7; 16]);
		let other = TableObjectId::new([9; 16]);
		let fence = ScanFence::new(target, &[3, 4, 5]).unwrap();
		let mut ctx = ExecutionContext::local_test().with_update_fence(fence);
		ctx.read_bound = HlcBound(0);
		let seen = Arc::new(Observer::default());
		let executor = Executor::with_context(seen.clone(), ctx);
		let request = |table, object, bound| {
			let ctx = executor.context();
			ScanRequest::unfenced(
				ctx.session_id,
				ctx.query_id,
				ctx.tenant_id,
				TableId(table),
				ScanTablePin {
					table_object_id: object,
					physical_descriptor_fingerprint: postcard::from_bytes(&[8; 32]).unwrap(),
				},
				HlcBound(bound),
				RowIdentityProjection::None,
			)
		};
		for req in [
			request(1, target, 0),
			request(2, target, 0),
			request(1, other, 42),
		] {
			assert!(matches!(
				executor.open_scan(req).await,
				Err(StorageError::Cancelled)
			));
		}
		assert!(matches!(
			executor.open_scan(request(3, target, 42)).await,
			Err(StorageError::Internal { .. })
		));
		assert_eq!(
			*seen.0.lock().unwrap(),
			vec![Some(fence), Some(fence), None]
		);
	}
}

#[cfg(test)]
thread_local! {
	pub(in crate::exec) static SCALAR_COPIES:std::cell::Cell<usize>=const{std::cell::Cell::new(0)};
}

pub(super) fn scalar_text_charge(
	array: &arrow::array::ArrayRef,
	row: usize,
	memory: Memory<'_>,
	site: &'static str,
) -> Result<local::memory::Charge, crate::error::ExecutionError> {
	if memory.0.is_some()
		&& !array.is_null(row)
		&& let Some(a) = array.as_any().downcast_ref::<arrow::array::StringArray>()
	{
		return memory.reserve::<u8>(a.value(row).len(), site);
	}
	Ok(Default::default())
}

mod recursive {
	use crate::exec::*;
	/// ADR 255: convert a working table's batches to scalar rows that round-trip through
	/// `materialize_scalar_rows` (the `SystemTable` execution path). Inverts `system_table_array` exactly so
	/// the supported type set matches; an unsupported column type is an error rather than a silent drop.
	pub(in crate::exec) fn batches_to_scalar_rows(
		batches: &[RecordBatch],
		schema: &SchemaRef,
		cancel: Option<&local::LocalCancel>,
		memory: Memory<'_>,
	) -> Result<
		(
			Vec<Vec<ScalarValue>>,
			local::memory::Charge,
			local::memory::Charge,
			local::memory::Charge,
		),
		ExecutionError,
	> {
		local::check(cancel)?;
		let total = batches_total_rows(batches);
		let headers = memory.reserve::<Vec<ScalarValue>>(total, "recursive rows")?;
		let cells = memory.reserve::<ScalarValue>(
			total.saturating_mul(schema.fields().len()),
			"recursive cells",
		)?;
		let mut strings = memory.reserve::<u8>(0, "recursive strings")?;

		let mut rows: Vec<Vec<ScalarValue>> = (0..total)
			.map(|_| Vec::with_capacity(schema.fields().len()))
			.collect();
		let mut row_base = 0;
		for batch in batches {
			local::check(cancel)?;

			for (col_index, field) in schema.fields().iter().enumerate() {
				let array = batch.column(col_index);
				for row in 0..batch.num_rows() {
					local::check_row(cancel, row)?;

					let mut held =
						super::scalar_text_charge(array, row, memory, "recursive strings")?;
					let value =
						scalar_value_from_array(array, row, field.data_type(), field.name())?;
					if let ScalarValue::Utf8(Some(s)) = &value {
						held.resize(s.capacity(), "recursive strings")?;
						strings.merge(held);
					}
					rows[row_base + row].push(value);
				}
			}
			row_base += batch.num_rows();
		}
		Ok((rows, headers, cells, strings))
	}

	/// ADR 255: read one cell of an arrow array as a `ScalarValue`, covering exactly the type set that
	/// `system_table_array` builds (so the SystemTable round-trip is lossless).
	pub(in crate::exec) fn scalar_value_from_array(
		array: &ArrayRef,
		row: usize,
		data_type: &DataType,
		field_name: &str,
	) -> Result<ScalarValue, ExecutionError> {
		macro_rules! downcast {
			($ty:ty) => {
				array.as_any().downcast_ref::<$ty>().ok_or_else(|| {
					ExecutionError::InvalidExpression {
						message: format!(
							"recursive working table column `{field_name}` is not the expected {} array",
							stringify!($ty)
						),
					}
				})?
			};
		}
		let is_null = array.is_null(row);
		let value = match data_type {
			DataType::Boolean => {
				let arr = downcast!(BooleanArray);
				ScalarValue::Boolean(if is_null { None } else { Some(arr.value(row)) })
			}
			DataType::Int32 => {
				let arr = downcast!(Int32Array);
				ScalarValue::Int32(if is_null { None } else { Some(arr.value(row)) })
			}
			DataType::Int64 => {
				let arr = downcast!(Int64Array);
				ScalarValue::Int64(if is_null { None } else { Some(arr.value(row)) })
			}
			DataType::Date32 => {
				let arr = downcast!(Date32Array);
				ScalarValue::Date32(if is_null { None } else { Some(arr.value(row)) })
			}
			DataType::Timestamp(unit, Some(timezone)) if timezone.as_ref() == "UTC" => {
				let value = if is_null {
					None
				} else {
					Some(match unit {
						TimeUnit::Millisecond => downcast!(TimestampMillisecondArray).value(row),
						TimeUnit::Microsecond => downcast!(TimestampMicrosecondArray).value(row),
						TimeUnit::Nanosecond => downcast!(TimestampNanosecondArray).value(row),
						TimeUnit::Second => {
							return Err(ExecutionError::InvalidExpression {
								message: format!(
									"recursive working table column `{field_name}` has unsupported \
								 Timestamp(Second) type"
								),
							});
						}
					})
				};
				ScalarValue::Timestamp { value, unit: *unit }
			}
			DataType::Duration(TimeUnit::Nanosecond) => {
				let arr = downcast!(DurationNanosecondArray);
				ScalarValue::Interval(if is_null { None } else { Some(arr.value(row)) })
			}
			DataType::Interval(IntervalUnit::YearMonth) => {
				let arr = downcast!(IntervalYearMonthArray);
				ScalarValue::CalendarMonthInterval(if is_null {
					None
				} else {
					Some(arr.value(row))
				})
			}
			DataType::Float32 => {
				let arr = downcast!(Float32Array);
				ScalarValue::Float32(if is_null { None } else { Some(arr.value(row)) })
			}
			DataType::Float64 => {
				let arr = downcast!(Float64Array);
				ScalarValue::Float64(if is_null { None } else { Some(arr.value(row)) })
			}
			DataType::Utf8 => {
				let arr = downcast!(StringArray);
				ScalarValue::Utf8(if is_null {
					None
				} else {
					#[cfg(test)]
					super::SCALAR_COPIES.set(super::SCALAR_COPIES.get() + 1);
					Some(arr.value(row).to_string())
				})
			}
			other => {
				return Err(ExecutionError::InvalidExpression {
					message: format!(
						"recursive working table column `{field_name}` has unsupported type {other:?}"
					),
				});
			}
		};
		Ok(value)
	}
}
pub(super) use recursive::{batches_to_scalar_rows, scalar_value_from_array};
