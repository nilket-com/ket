use super::*;
use crate::exec::expr::FilteredBatch;
use ahash::RandomState;

mod fold_kernel;
mod group_table;

use self::fold_kernel::{
	EligibilityReason, GROUPED_FOLD_SHAPE, GroupedFoldShape, TWO_PHASE_ELIGIBILITY,
	TwoPhaseEligibility,
};
use self::group_table::BoundGroupedAggregateEntry;
pub(in crate::exec) use self::group_table::BoundGroupedAggregateGroups;
use self::group_table::{GROUP_KEY_LOOKUP, GroupKeyLookupPath, GroupKeyRef};

const EMPTY_PRIMITIVE_INT64_BUCKET: u32 = u32::MAX;
const PRIMITIVE_INT64_INITIAL_CAPACITY: usize = 1024;
const PRIMITIVE_INT64_PRODUCER: &str = "primitive Int64 grouped aggregate resident state";
const BORROW_SINGLE_UTF8_GROUP_KEY_ENV: &str = "TORON_TPCH_BORROW_SINGLE_UTF8_GROUP_KEY";
const PRIMITIVE_INT64_COUNT_ENV: &str = "TORON_EXEC_PRIMITIVE_INT64_COUNT";
const GROUPED_FOLD_RECEIPT_PATH_ENV: &str = "TORON_GROUPED_FOLD_RECEIPT_PATH";
pub(in crate::exec) const MAX_QUANTILE_STATES_PER_EXECUTION: usize = 1_024;
pub(in crate::exec) const QUANTILE_K: nilket_primitives::schema::KllK =
	nilket_primitives::schema::KllK::new(800);

#[derive(Default)]
struct GroupedFoldReceipt {
	source_batches: u64,
	fold_batches: u64,
	fold_rows: u64,
	fold_micros: u64,
	// ADR 500 residual decomposition (all batch-level, gated on the receipt being Some):
	// the per-batch scan-stream pull (decode + async framework — subtract the parquet decode
	// receipt to isolate framework), the per-batch projection, and the one-time finalize. These
	// bracket exactly the loop body OUTSIDE fold_micros, so they reconcile the residual.
	stream_pull_micros: u64,
	projection_micros: u64,
	finalize_micros: u64,
}

const LOCAL_GROUPED_EXCHANGE_RECEIPT_PATH_ENV: &str = "TORON_LOCAL_GROUPED_EXCHANGE_RECEIPT_PATH";
const LOCAL_GROUPED_EXCHANGE_BYPASS_ENV: &str = "TORON_LOCAL_GROUPED_EXCHANGE_BYPASS";

const FOLD_GROWTH_CENSUS_ENV: &str = "TORON_FOLD_GROWTH_CENSUS";

/// Opt-in, and taken with the heavier counter profiler off: the census times every growth event
/// inside the hottest loop in the engine, so a run that is not asking for it should not pay for it.
fn fold_growth_census_enabled() -> bool {
	matches!(
		std::env::var(FOLD_GROWTH_CENSUS_ENV).ok().as_deref(),
		Some("1")
	)
}

fn local_grouped_exchange_bypass_enabled_from_env(value: Option<&str>) -> bool {
	!matches!(value, Some("0"))
}

fn local_grouped_exchange_bypass_enabled() -> bool {
	local_grouped_exchange_bypass_enabled_from_env(
		std::env::var(LOCAL_GROUPED_EXCHANGE_BYPASS_ENV)
			.ok()
			.as_deref(),
	)
}

fn persist_local_grouped_exchange_receipt(
	path: std::path::PathBuf,
	receipt: serde_json::Value,
) -> Result<(), ExecutionError> {
	std::fs::write(
		path,
		serde_json::to_vec(&receipt).map_err(|error| ExecutionError::Kernel {
			message: error.to_string(),
		})?,
	)
	.map_err(|error| ExecutionError::Kernel {
		message: format!("local grouped exchange receipt write failed: {error}"),
	})
}

#[derive(Default)]
pub(in crate::exec) struct LocalGroupedExchangeReceipt {
	pub source_batches: u64,
	pub source_rows: u64,
	pub partition_batches: u64,
	pub partition_rows: u64,
	pub key_eval_micros: u64,
	pub routing_index_micros: u64,
	pub take_micros: u64,
	pub index_bytes: u64,
	pub take_columns: u64,
	pub take_bytes: u64,
}

impl Executor {
	pub(in crate::exec) fn repartition_exchange_batch_profiled(
		&self,
		batch: &RecordBatch,
		partition_count: u32,
		key: &BoundExprProgram,
		mut receipt: Option<&mut LocalGroupedExchangeReceipt>,
	) -> Result<super::exchange::Partitions, ExecutionError> {
		let rows = batch.num_rows();
		if rows == 0 {
			return Ok(Default::default());
		}
		if let Some(r) = receipt.as_deref_mut() {
			r.source_batches = r.source_batches.saturating_add(1);
			r.source_rows = r
				.source_rows
				.saturating_add(u64::try_from(rows).unwrap_or(u64::MAX));
		}
		let started = receipt.as_ref().map(|_| Instant::now());
		let memory = self.context.memory();
		let _headers =
			memory.reserve::<Vec<u32>>(partition_count as usize, "exchange selections")?;
		let mut charges = if memory.0.is_some() {
			(0..partition_count)
				.map(|_| local::memory::Charge::default())
				.collect::<Vec<_>>()
		} else {
			Vec::new()
		};
		let mut leases = Vec::new();
		let keys =
			Self::evaluate_program(key, batch, (self.context.cancel(), memory, &mut leases))?;
		if let (Some(r), Some(t)) = (receipt.as_deref_mut(), started) {
			r.key_eval_micros = r
				.key_eval_micros
				.saturating_add(u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX));
		}
		let started = receipt.as_ref().map(|_| Instant::now());
		let mut builders: Vec<Vec<u32>> = (0..partition_count).map(|_| Vec::new()).collect();
		let mut scratch = join::PartitionScratch::default();
		for row in 0..rows {
			local::check_row(self.context.cancel(), row)?;

			let bucket = scratch
				.bucket(&keys, row, partition_count, false, memory)?
				.expect("exchange routes nulls");
			if memory.0.is_some() {
				memory.grow(
					&mut builders[bucket],
					&mut charges[bucket],
					1,
					"exchange selection",
				)?;
			}
			builders[bucket].push(row as u32);
		}
		if let (Some(r), Some(t)) = (receipt.as_deref_mut(), started) {
			r.routing_index_micros = r
				.routing_index_micros
				.saturating_add(u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX));
			r.index_bytes = r
				.index_bytes
				.saturating_add(builders.iter().fold(0u64, |n, v| {
					n.saturating_add(
						u64::try_from(v.capacity().saturating_mul(std::mem::size_of::<u32>()))
							.unwrap_or(u64::MAX),
					)
				}));
		}
		drop(scratch);
		let mut output = super::exchange::Partitions::new(&builders, memory)?;
		for (partition, indices) in builders.into_iter().enumerate() {
			self.context.check()?;

			if indices.is_empty() {
				continue;
			}
			let _selection = charges.get_mut(partition).map(std::mem::take);
			let mut columns_held = Vec::new();
			let routed_rows = indices.len();
			let indices = arrow::array::UInt32Array::from(indices);
			let mut columns = Vec::new();
			for column in batch.columns() {
				self.context.check()?;

				let started = receipt.as_ref().map(|_| Instant::now());
				let taken = arrow::compute::take(column, &indices, None)?;
				if let (Some(r), Some(t)) = (receipt.as_deref_mut(), started) {
					r.take_micros = r
						.take_micros
						.saturating_add(u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX));
					r.take_columns = r.take_columns.saturating_add(1);
					r.take_bytes = r.take_bytes.saturating_add(
						u64::try_from(taken.get_buffer_memory_size()).unwrap_or(u64::MAX),
					);
				}
				memory.keep(&mut columns_held, &taken, "exchange column")?;
				columns.push(taken);
			}
			// A count-only input (all columns pruned) still carries rows; arrow requires an
			// explicit row count to build the column-less routed batch.
			let options =
				arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(routed_rows));
			let partitioned = RecordBatch::try_new_with_options(batch.schema(), columns, &options)?;
			if let Some(r) = receipt.as_deref_mut() {
				r.partition_batches = r.partition_batches.saturating_add(1);
				r.partition_rows = r
					.partition_rows
					.saturating_add(u64::try_from(partitioned.num_rows()).unwrap_or(u64::MAX));
			}
			let lease = memory.batch(&partitioned, "exchange partition")?;
			output.push((partition, partitioned, lease));
		}
		Ok(output)
	}
}

impl GroupedFoldReceipt {
	fn record_source_batch(&mut self) {
		self.source_batches = self.source_batches.saturating_add(1);
	}

	fn record_fold_batch(&mut self, rows: usize, elapsed: std::time::Duration) {
		self.fold_batches = self.fold_batches.saturating_add(1);
		self.fold_rows = self
			.fold_rows
			.saturating_add(u64::try_from(rows).unwrap_or(u64::MAX));
		self.fold_micros = self
			.fold_micros
			.saturating_add(u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));
	}

	fn record_stream_pull(&mut self, elapsed: std::time::Duration) {
		self.stream_pull_micros = self
			.stream_pull_micros
			.saturating_add(u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));
	}

	fn record_projection(&mut self, elapsed: std::time::Duration) {
		self.projection_micros = self
			.projection_micros
			.saturating_add(u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));
	}

	fn record_finalize(&mut self, elapsed: std::time::Duration) {
		self.finalize_micros = self
			.finalize_micros
			.saturating_add(u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));
	}
}

fn borrow_single_utf8_group_key_enabled_from_env(value: Option<&str>) -> bool {
	!matches!(value, Some("0"))
}

fn borrow_single_utf8_group_key_enabled() -> bool {
	static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
	*ENABLED.get_or_init(|| {
		borrow_single_utf8_group_key_enabled_from_env(
			std::env::var(BORROW_SINGLE_UTF8_GROUP_KEY_ENV)
				.ok()
				.as_deref(),
		)
	})
}

fn primitive_int64_count_enabled_from_env(value: Option<&str>) -> bool {
	!matches!(value, Some("0"))
}

fn primitive_int64_count_enabled() -> bool {
	static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
	*ENABLED.get_or_init(|| {
		primitive_int64_count_enabled_from_env(
			std::env::var(PRIMITIVE_INT64_COUNT_ENV).ok().as_deref(),
		)
	})
}

#[derive(Clone, Copy)]
struct StreamingScanGlobalInput<'a> {
	scan: &'a ExecutionPlan,
	scan_filter_predicate: Option<&'a BoundExprProgram>,
	project: Option<(&'a BoundExprProgram, &'a SchemaRef)>,
	project_filter_predicate: Option<&'a BoundExprProgram>,
}

impl StreamingScanGlobalInput<'_> {
	/// Whether `apply_streaming_scan_input_ops` has anything to do. ADR 508: a shape with no ops
	/// performs no projection, so the projection phase does not exist for it and must not be listed
	/// as a required stage — absence is not coverage.
	fn has_ops(&self) -> bool {
		self.scan_filter_predicate.is_some()
			|| self.project.is_some()
			|| self.project_filter_predicate.is_some()
	}

	fn output_schema(&self) -> SchemaRef {
		self.project
			.map(|(_, schema)| schema.clone())
			.unwrap_or_else(|| self.scan.schema())
	}
}

#[derive(Clone, Copy)]
struct StreamingScanGroupedInput<'a> {
	scan_input: StreamingScanGlobalInput<'a>,
	exchange: Option<(u32, &'a BoundExprProgram)>,
}

#[derive(Debug, Clone, Copy)]
enum PrimitiveInt64SumInput {
	Int64,
	Decimal128,
}

#[derive(Debug, Clone, Copy)]
struct PrimitiveInt64SumSpec {
	group_column: ColumnOrdinal,
	value_column: ColumnOrdinal,
	input: PrimitiveInt64SumInput,
}

#[derive(Debug, Clone, Copy)]
struct PrimitiveInt64CountSpec {
	group_column: ColumnOrdinal,
}

struct PrimitiveInt64Groups {
	charge: local::memory::Charge,
	buckets: Vec<u32>,
	keys: Vec<i64>,
	totals: Vec<i128>,
	entry_limit: usize,
	hasher: RandomState,
	input_rows: u64,
	peak_bytes: u64,
	#[cfg(test)]
	growth_count: u64,
}

impl PrimitiveInt64Groups {
	fn new() -> Self {
		Self {
			charge: local::memory::Charge::default(),
			buckets: Vec::new(),
			keys: Vec::new(),
			totals: Vec::new(),
			entry_limit: 0,
			hasher: RandomState::new(),
			input_rows: 0,
			peak_bytes: 0,
			#[cfg(test)]
			growth_count: 0,
		}
	}

	fn insert(&mut self, key: i64, value: i128, cap: u64) -> Result<(), ExecutionError> {
		self.input_rows = self.input_rows.saturating_add(1);
		if let Some(entry) = self.lookup_entry(key)? {
			self.totals[entry] =
				self.totals[entry]
					.checked_add(value)
					.ok_or_else(|| ExecutionError::Kernel {
						message: "primitive Int64 grouped accumulator overflow".to_string(),
					})?;
			return Ok(());
		}
		if self.keys.len() == self.entry_limit {
			self.grow(cap)?;
		}
		let entry = u32::try_from(self.keys.len()).map_err(|_| ExecutionError::Kernel {
			message: "primitive Int64 grouped aggregate exceeds u32 entry range".to_string(),
		})?;
		if entry == EMPTY_PRIMITIVE_INT64_BUCKET {
			return Err(ExecutionError::Kernel {
				message: "primitive Int64 grouped aggregate exhausted the u32 entry domain"
					.to_string(),
			});
		}
		let bucket = Self::find_bucket_in(&self.hasher, &self.buckets, &self.keys, key)?;
		let key_capacity = self.keys.capacity();
		let total_capacity = self.totals.capacity();
		self.keys.push(key);
		self.totals.push(value);
		debug_assert_eq!(self.keys.capacity(), key_capacity);
		debug_assert_eq!(self.totals.capacity(), total_capacity);
		self.buckets[bucket] = entry;
		Ok(())
	}

	fn grow(&mut self, cap: u64) -> Result<(), ExecutionError> {
		let target = if self.entry_limit == 0 {
			PRIMITIVE_INT64_INITIAL_CAPACITY
		} else {
			self.entry_limit
				.checked_mul(2)
				.ok_or_else(|| ExecutionError::Kernel {
					message: "primitive Int64 grouped aggregate capacity overflow".to_string(),
				})?
		};
		if target >= EMPTY_PRIMITIVE_INT64_BUCKET as usize {
			return Err(ExecutionError::Kernel {
				message: "primitive Int64 grouped aggregate exceeds u32 entry range".to_string(),
			});
		}
		let bucket_count = target
			.checked_mul(2)
			.ok_or_else(|| ExecutionError::Kernel {
				message: "primitive Int64 grouped aggregate bucket capacity overflow".to_string(),
			})?;

		let old_bytes = self.accounted_bytes();
		let mut next = self.charge.memory().reserve::<u8>(
			target.saturating_mul(size_of::<i64>() + size_of::<i128>() + 2 * size_of::<u32>()),
			PRIMITIVE_INT64_PRODUCER,
		)?;
		let requested_key_bytes = primitive_capacity_bytes::<i64>(target);
		self.guard_peak(old_bytes.saturating_add(requested_key_bytes), cap)?;
		let mut keys = Vec::new();
		keys.try_reserve_exact(target)
			.map_err(|error| ExecutionError::Kernel {
				message: format!("primitive Int64 grouped key allocation failed: {error}"),
			})?;
		let key_bytes = primitive_capacity_bytes::<i64>(keys.capacity());
		self.guard_peak(old_bytes.saturating_add(key_bytes), cap)?;
		keys.extend_from_slice(&self.keys);

		let requested_total_bytes = primitive_capacity_bytes::<i128>(target);
		self.guard_peak(
			old_bytes
				.saturating_add(key_bytes)
				.saturating_add(requested_total_bytes),
			cap,
		)?;
		let mut totals = Vec::new();
		totals
			.try_reserve_exact(target)
			.map_err(|error| ExecutionError::Kernel {
				message: format!("primitive Int64 grouped state allocation failed: {error}"),
			})?;
		let total_bytes = primitive_capacity_bytes::<i128>(totals.capacity());
		self.guard_peak(
			old_bytes
				.saturating_add(key_bytes)
				.saturating_add(total_bytes),
			cap,
		)?;
		totals.extend_from_slice(&self.totals);

		let requested_bucket_bytes = primitive_capacity_bytes::<u32>(bucket_count);
		self.guard_peak(
			old_bytes
				.saturating_add(key_bytes)
				.saturating_add(total_bytes)
				.saturating_add(requested_bucket_bytes),
			cap,
		)?;
		let mut buckets = Vec::new();
		buckets
			.try_reserve_exact(bucket_count)
			.map_err(|error| ExecutionError::Kernel {
				message: format!("primitive Int64 grouped bucket allocation failed: {error}"),
			})?;
		let bucket_bytes = primitive_capacity_bytes::<u32>(buckets.capacity());
		let peak = old_bytes
			.saturating_add(key_bytes)
			.saturating_add(total_bytes)
			.saturating_add(bucket_bytes);
		self.guard_peak(peak, cap)?;
		next.set(peak - old_bytes, PRIMITIVE_INT64_PRODUCER)?;
		buckets.resize(bucket_count, EMPTY_PRIMITIVE_INT64_BUCKET);
		for (entry, key) in keys.iter().copied().enumerate() {
			let bucket = Self::find_bucket_in(&self.hasher, &buckets, &keys, key)?;
			buckets[bucket] = u32::try_from(entry).map_err(|_| ExecutionError::Kernel {
				message: "primitive Int64 grouped aggregate exceeds u32 entry range".to_string(),
			})?;
		}

		self.peak_bytes = self.peak_bytes.max(peak);
		self.keys = keys;
		self.totals = totals;
		self.buckets = buckets;
		self.entry_limit = target;
		self.charge = next;
		#[cfg(test)]
		{
			self.growth_count = self.growth_count.saturating_add(1);
		}
		Ok(())
	}

	fn lookup_entry(&self, key: i64) -> Result<Option<usize>, ExecutionError> {
		if self.buckets.is_empty() {
			return Ok(None);
		}
		let bucket = Self::find_bucket_in(&self.hasher, &self.buckets, &self.keys, key)?;
		let entry = self.buckets[bucket];
		Ok((entry != EMPTY_PRIMITIVE_INT64_BUCKET).then_some(entry as usize))
	}

	fn find_bucket_in(
		hasher: &RandomState,
		buckets: &[u32],
		keys: &[i64],
		key: i64,
	) -> Result<usize, ExecutionError> {
		if buckets.is_empty() || !buckets.len().is_power_of_two() {
			return Err(ExecutionError::Kernel {
				message: "primitive Int64 grouped aggregate has invalid bucket capacity"
					.to_string(),
			});
		}
		let mut bucket = (hasher.hash_one(key) as usize) & (buckets.len() - 1);
		for _ in 0..buckets.len() {
			let entry = buckets[bucket];
			if entry == EMPTY_PRIMITIVE_INT64_BUCKET
				|| keys
					.get(entry as usize)
					.is_some_and(|candidate| *candidate == key)
			{
				return Ok(bucket);
			}
			bucket = (bucket + 1) & (buckets.len() - 1);
		}
		Err(ExecutionError::Kernel {
			message: "primitive Int64 grouped aggregate has no free bucket".to_string(),
		})
	}

	fn guard_peak(&self, requested: u64, cap: u64) -> Result<(), ExecutionError> {
		if self.charge.active() {
			return Ok(());
		}
		if requested > cap {
			return Err(super::join::budget_exhausted(
				BudgetDimension::Memory,
				PRIMITIVE_INT64_PRODUCER,
				requested,
				cap,
			));
		}
		Ok(())
	}

	fn accounted_bytes(&self) -> u64 {
		primitive_capacity_bytes::<u32>(self.buckets.capacity())
			.saturating_add(primitive_capacity_bytes::<i64>(self.keys.capacity()))
			.saturating_add(primitive_capacity_bytes::<i128>(self.totals.capacity()))
	}

	fn finish(self, output_schema: &SchemaRef, memory_cap: u64) -> Result<Batches, ExecutionError> {
		let retained_cap = super::join::join_spill_retained_footprint_memory_cap(memory_cap);
		self.finish_with_retained_cap(output_schema, memory_cap, retained_cap)
	}

	fn finish_with_retained_cap(
		self,
		output_schema: &SchemaRef,
		memory_cap: u64,
		retained_cap: u64,
	) -> Result<Batches, ExecutionError> {
		let output_cap = super::join::join_output_materialization_memory_cap(memory_cap);
		let output_bytes = primitive_capacity_bytes::<i64>(self.keys.len()).saturating_add(
			match output_schema.field(1).data_type() {
				DataType::Int64 => primitive_capacity_bytes::<i64>(self.totals.len()),
				DataType::Decimal128(_, _) => primitive_capacity_bytes::<i128>(self.totals.len()),
				_ => u64::MAX,
			},
		);
		if !self.charge.active() && output_bytes > output_cap {
			return Err(super::join::budget_exhausted(
				BudgetDimension::Memory,
				"primitive Int64 grouped aggregate output",
				output_bytes,
				output_cap,
			));
		}
		if matches!(output_schema.field(1).data_type(), DataType::Int64) {
			let conversion_peak = self
				.accounted_bytes()
				.saturating_add(primitive_capacity_bytes::<i64>(self.totals.len()));
			self.guard_peak(conversion_peak, retained_cap)?;
		}
		let PrimitiveInt64Groups {
			mut charge,
			buckets,
			keys,
			totals,
			..
		} = self;
		let released = buckets.capacity() * size_of::<u32>();
		drop(buckets);
		charge.release(released);
		let group_column = Arc::new(Int64Array::from(keys)) as ArrayRef;
		let sum_column = match output_schema.field(1).data_type() {
			DataType::Int64 => {
				let old = totals.capacity() * size_of::<i128>();
				let convert = |value| {
					i64::try_from(value).map_err(|_| ExecutionError::Kernel {
						message: "integer SUM result does not fit Int64".to_string(),
					})
				};
				let (values, conversion) = if charge.active() {
					let (mut values, held) = window_buffer::<i64>(
						charge.memory(),
						totals.len(),
						"primitive sum conversion",
					)?;
					for total in totals {
						values.push(convert(total)?);
					}
					(values, held)
				} else {
					(
						totals
							.into_iter()
							.map(convert)
							.collect::<Result<Vec<_>, _>>()?,
						Default::default(),
					)
				};
				charge.release(old);
				charge.merge(conversion);
				Arc::new(Int64Array::from(values)) as ArrayRef
			}
			DataType::Decimal128(precision, scale) => Arc::new(
				Decimal128Array::from(totals)
					.with_precision_and_scale(*precision, *scale)
					.map_err(|error| ExecutionError::Kernel {
						message: error.to_string(),
					})?,
			) as ArrayRef,
			data_type => {
				return Err(ExecutionError::InvalidExpression {
					message: format!(
						"primitive Int64 grouped aggregate cannot produce {data_type:?}"
					),
				});
			}
		};
		charge.into_batch(
			RecordBatch::try_new(output_schema.clone(), vec![group_column, sum_column])?,
			"primitive grouped output",
		)
	}
}

fn primitive_capacity_bytes<T>(capacity: usize) -> u64 {
	u64::try_from(capacity.saturating_mul(std::mem::size_of::<T>())).unwrap_or(u64::MAX)
}

impl Executor {
	/// Time one batch's aggregate accumulation and add it to the task phase
	/// counter (ADR 554 Branch A).
	///
	/// One helper for all four fused sites so the boundary cannot drift between
	/// them. The contract is semantic: callers open it at the **first
	/// aggregate-accumulation instruction after input processing** — which is not
	/// always the line following `apply_streaming_scan_input_ops` — and close it
	/// at the end of the loop body. Scan acquisition is already metered, input
	/// processing is not accumulation, and post-loop finalization is excluded by
	/// decision.
	fn accumulate_aggregate_batch<T>(
		&self,
		body: impl FnOnce() -> Result<T, ExecutionError>,
	) -> Result<T, ExecutionError> {
		let started = Instant::now();
		let outcome = body();
		let elapsed = super::join::duration_micros(started);
		// Charged even when the body failed: the time was spent inside the task
		// wall either way, and dropping it on the error path would silently move
		// it back into the residual this counter exists to reduce.
		super::join::record_task_telemetry(&self.context.task_telemetry, |task| {
			task.phases.aggregate_accumulation_micros = task
				.phases
				.aggregate_accumulation_micros
				.saturating_add(elapsed);
		});
		outcome
	}

	pub(in crate::exec) async fn try_streaming_grouped_aggregate(
		&self,
		input: &ExecutionPlan,
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
		morsel: Option<(MorselId, u32)>,
	) -> Result<Option<Batches>, ExecutionError> {
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = self
			.try_streaming_scan_grouped_aggregate(
				input,
				group_expr,
				aggr_expr,
				output_schema,
				morsel,
			)
			.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("scan_grouped");
			return Ok(Some(output));
		}
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = self
			.try_streaming_left_outer_grouped_aggregate(
				input,
				group_expr,
				aggr_expr,
				output_schema,
				morsel,
			)
			.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("left_outer_grouped");
			return Ok(Some(output));
		}
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = self
			.try_streaming_projected_left_semi_grouped_aggregate(
				input,
				group_expr,
				aggr_expr,
				output_schema,
				morsel,
			)
			.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("projected_left_semi_grouped");
			return Ok(Some(output));
		}
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = Box::pin(self.try_streaming_inner_prefix_semi_anti_grouped_aggregate(
			input,
			group_expr,
			aggr_expr,
			output_schema,
			morsel,
		))
		.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("inner_prefix_semi_anti_grouped");
			return Ok(Some(output));
		}
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = self
			.try_streaming_reoriented_inner_chain_grouped_aggregate(
				input,
				group_expr,
				aggr_expr,
				output_schema,
				morsel,
			)
			.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("reoriented_inner_chain_grouped");
			return Ok(Some(output));
		}
		Ok(None)
	}

	pub(in crate::exec) async fn try_streaming_global_aggregate(
		&self,
		input: &ExecutionPlan,
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
		morsel: Option<(MorselId, u32)>,
	) -> Result<Option<Batches>, ExecutionError> {
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = self
			.try_streaming_scan_global_aggregate(input, aggr_expr, output_schema, morsel)
			.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("scan_global");
			return Ok(Some(output));
		}
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = self
			.try_streaming_correlated_scalar_left_outer_global_aggregate(
				input,
				aggr_expr,
				output_schema,
				morsel,
			)
			.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("correlated_scalar_left_outer_global");
			return Ok(Some(output));
		}
		let handler_span =
			crate::exec::node_attribution::open_handler_span(&self.context.task_telemetry);
		if let Some(output) = self
			.try_streaming_collapsing_global_aggregate(input, aggr_expr, output_schema, morsel)
			.await?
		{
			if let Some(handler_span) = handler_span {
				crate::exec::node_attribution::close_handler_span(
					handler_span,
					&self.context.task_telemetry,
				);
			}
			crate::exec::node_attribution::record_route("collapsing_global");
			return Ok(Some(output));
		}
		Ok(None)
	}

	pub(in crate::exec) async fn try_streaming_scan_global_aggregate(
		&self,
		input: &ExecutionPlan,
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
		morsel: Option<(MorselId, u32)>,
	) -> Result<Option<Batches>, ExecutionError> {
		let Some(streaming_input) = decompose_scan_global_aggregate_input(input) else {
			return Ok(None);
		};
		let req = self
			.bound_scan_request(streaming_input.scan, morsel)
			.expect("streaming scan global aggregate input should build a ScanRequest");
		let row_limit = req.row_limit;
		let mut stream = self.open_scan(req).await?;
		let mut rows = 0usize;
		let mut state = init_global_aggregate_state_for_executor(&self.context, aggr_expr)?;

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

			let batch = self.apply_streaming_scan_input_ops(&streaming_input, batch)?;

			self.accumulate_aggregate_batch(|| {
				self.fold_global_aggregate_state(&mut state, aggr_expr, &batch)
			})?;
		}

		finalize_global_aggregate_state(&state, aggr_expr, output_schema).map(Some)
	}

	pub(in crate::exec) async fn try_streaming_scan_grouped_aggregate(
		&self,
		input: &ExecutionPlan,
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
		morsel: Option<(MorselId, u32)>,
	) -> Result<Option<Batches>, ExecutionError> {
		let Some(streaming_input) =
			decompose_scan_grouped_aggregate_input(input, group_expr, aggr_expr)?
		else {
			return Ok(None);
		};
		if let Some(spec) =
			primitive_int64_sum_spec(&streaming_input, group_expr, aggr_expr, output_schema)
		{
			return self
				.execute_primitive_int64_sum_grouped_scan(
					&streaming_input,
					spec,
					output_schema,
					morsel,
				)
				.await
				.map(Some);
		}
		if let Some(spec) =
			primitive_int64_count_spec(&streaming_input, group_expr, aggr_expr, output_schema)
		{
			let output = self
				.execute_primitive_int64_count_grouped_scan(
					&streaming_input,
					spec,
					output_schema,
					morsel,
				)
				.await?;
			if let Some(path) = std::env::var_os(LOCAL_GROUPED_EXCHANGE_RECEIPT_PATH_ENV) {
				persist_local_grouped_exchange_receipt(
					std::path::PathBuf::from(path),
					serde_json::json!({
						"route": "primitive_int64_count",
						"admission": "primitive_int64_count_admitted",
						"exchange_bypassed": true,
						"exchange_micros": 0,
					}),
				)?;
			}
			return Ok(Some(output));
		}
		// ADR 508 step 2: the generic-loop lifecycle. Declared only here — *after* both primitive
		// admissions declined — because the primitive paths above have their own lifecycles, each with
		// its own vocabulary (`scan_grouped_primitive_sum` / `_count`) rather than a borrowed one; the
		// generic loop's stages would not describe them.
		//
		// The required set is applicability-driven, not a fixed list: a shape with no scan-input ops
		// never performs projection, and letting a phase that does not exist satisfy a required name
		// would turn absence into false coverage. The exchange variant is likewise distinct — with the
		// ADR 499 bypass off, repartition is real work that must be a named stage rather than residual.
		let projection_applies = streaming_input.scan_input.has_ops();
		let exchange_active =
			streaming_input.exchange.is_some() && !local_grouped_exchange_bypass_enabled();
		let (vocabulary_name, required_stages): (&'static str, &'static [&'static str]) =
			match (projection_applies, exchange_active) {
				(true, false) => (
					"scan_grouped_generic",
					&["stream_pull", "projection", "fold", "finalize"],
				),
				(false, false) => (
					"scan_grouped_generic_no_projection",
					&["stream_pull", "fold", "finalize"],
				),
				(true, true) => (
					"scan_grouped_generic_exchange",
					&[
						"stream_pull",
						"projection",
						"repartition",
						"fold",
						"finalize",
					],
				),
				(false, true) => (
					"scan_grouped_generic_exchange_no_projection",
					&["stream_pull", "repartition", "fold", "finalize"],
				),
			};
		// Predeclared from ADR 508 step-1 grounding with the pre-existing fold receipt: the largest
		// unexplained remainder observed was 202 ms (per-batch loop overhead, scan setup, receipt
		// write), so ~2.5x that. It is deliberately NOT derived from this instrument's own output.
		const SCAN_GROUPED_RESIDUAL_BOUNDARY_MICROS: u64 = 500_000;
		let vocabulary = node_attribution::declare_stage_vocabulary(
			vocabulary_name,
			node_attribution::SpillCounterKind::Flow,
			required_stages,
			SCAN_GROUPED_RESIDUAL_BOUNDARY_MICROS,
		);
		let telemetry = self.context.task_telemetry.clone();
		let req = self
			.bound_scan_request(streaming_input.scan_input.scan, morsel)
			.expect("streaming scan grouped aggregate input should build a ScanRequest");
		let row_limit = req.row_limit;
		let mut stream = self.open_scan(req).await?;
		let mut rows = 0usize;
		let mut groups = BoundGroupedAggregateGroups::new();
		// ADR 508 step 2: the sampled component estimator that splits the exact `row_lookup_update`
		// stage into key preparation, lookup/insertion and state update. Off unless asked for, and
		// keyed to this invocation so the sample set is reproducible for this plan.
		if fold_growth_census_enabled() && vocabulary.is_some() {
			groups.arm_growth_census();
		}
		let mut group_types = Vec::new();
		let mut folded_input = false;
		let receipt_path =
			std::env::var_os(GROUPED_FOLD_RECEIPT_PATH_ENV).map(std::path::PathBuf::from);
		let mut fold_receipt = receipt_path.as_ref().map(|_| GroupedFoldReceipt::default());
		let exchange_receipt_path =
			std::env::var_os(LOCAL_GROUPED_EXCHANGE_RECEIPT_PATH_ENV).map(std::path::PathBuf::from);
		// ADR 499: this executor owns one shared group table and serially folds every
		// input batch. The SQL planner's exchange therefore supplies no local parallelism;
		// retain it only for the explicit control arm or for distributed execution outside
		// this local streaming route.
		let bypass_exchange =
			streaming_input.exchange.is_some() && local_grouped_exchange_bypass_enabled();
		let fold_streaming_input = StreamingScanGroupedInput {
			scan_input: streaming_input.scan_input,
			exchange: if bypass_exchange {
				None
			} else {
				streaming_input.exchange
			},
		};
		let mut exchange_receipt = exchange_receipt_path
			.as_ref()
			.map(|_| LocalGroupedExchangeReceipt::default());

		while row_limit.map(|limit| rows < limit).unwrap_or(true) {
			self.context.check()?;

			// stream_pull brackets the awaited scan pull: it includes the parquet decode measured
			// separately by the scan ledger, so async framework = stream_pull − decode.
			let pull_started = fold_receipt.as_ref().map(|_| Instant::now());
			let pull_stage = vocabulary
				.as_ref()
				.and_then(|v| node_attribution::open_stage(v, "stream_pull", &telemetry));
			let next = stream.next().await;
			if let Some(stage) = pull_stage {
				node_attribution::close_stage(stage, &telemetry);
			}
			let Some(batch) = next else {
				break;
			};
			let batch = batch?;
			if let (Some(receipt), Some(started)) = (fold_receipt.as_mut(), pull_started) {
				receipt.record_stream_pull(started.elapsed());
			}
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

			let projection_started = fold_receipt.as_ref().map(|_| Instant::now());
			let projection_stage = (projection_applies)
				.then(|| {
					vocabulary
						.as_ref()
						.and_then(|v| node_attribution::open_stage(v, "projection", &telemetry))
				})
				.flatten();
			let batch = self.apply_streaming_scan_input_ops(&streaming_input.scan_input, batch)?;
			if let Some(stage) = projection_stage {
				node_attribution::close_stage(stage, &telemetry);
			}
			if let Some(receipt) = fold_receipt.as_mut() {
				if let Some(started) = projection_started {
					receipt.record_projection(started.elapsed());
				}
				receipt.record_source_batch();
			}
			// Scope opens at the fold, not at the input-ops return: the two statements
			// above close the projection span and its receipt, which belong to input
			// ops. The nested `fold` stage span inside is a batch-local diagnostic and
			// deliberately overlaps this counter; only this counter feeds `accounted`.
			self.accumulate_aggregate_batch(|| {
				let fold_stage = vocabulary
					.as_ref()
					.and_then(|v| node_attribution::open_stage(v, "fold", &telemetry));
				let fold_result = self.fold_streaming_grouped_scan_batch(
					&fold_streaming_input,
					batch,
					group_expr,
					aggr_expr,
					&mut groups,
					&mut group_types,
					&mut folded_input,
					fold_receipt.as_mut(),
					exchange_receipt.as_mut(),
				);
				if let Some(stage) = fold_stage {
					node_attribution::close_stage(stage, &telemetry);
				}
				fold_result?;
				Ok(())
			})?;
		}

		if !folded_input {
			let batch = RecordBatch::new_empty(streaming_input.scan_input.output_schema());
			self.fold_bound_grouped_aggregate_batch(
				&mut groups,
				&mut group_types,
				group_expr,
				aggr_expr,
				&batch,
			)?;
		}

		let finalize_started = fold_receipt.as_ref().map(|_| Instant::now());
		let finalize_stage = vocabulary
			.as_ref()
			.and_then(|v| node_attribution::open_stage(v, "finalize", &telemetry));
		let output = self.finalize_bound_grouped_aggregate(
			&mut groups,
			&group_types,
			aggr_expr,
			output_schema,
		);
		if let Some(stage) = finalize_stage {
			node_attribution::close_stage(stage, &telemetry);
		}
		if let Some(handle) = vocabulary.as_ref()
			&& let Some(parent_micros) = node_attribution::accumulated_stage_micros(
				handle,
				"row_lookup_update",
				Some("fold"),
			)
			&& let Some(census) = groups.growth_census_json(parent_micros)
		{
			node_attribution::record_growth_census(handle, census);
		}
		let output = output?;
		if let (Some(receipt), Some(started)) = (fold_receipt.as_mut(), finalize_started) {
			receipt.record_finalize(started.elapsed());
		}
		if let (Some(path), Some(receipt)) = (receipt_path, fold_receipt) {
			let receipt = serde_json::json!({
				"source_batches": receipt.source_batches,
				"fold_batches": receipt.fold_batches,
				"fold_rows": receipt.fold_rows,
				"fold_micros": receipt.fold_micros,
				"stream_pull_micros": receipt.stream_pull_micros,
				"projection_micros": receipt.projection_micros,
				"finalize_micros": receipt.finalize_micros,
			});
			std::fs::write(
				path,
				serde_json::to_vec(&receipt).map_err(|error| ExecutionError::Kernel {
					message: error.to_string(),
				})?,
			)
			.map_err(|error| ExecutionError::Kernel {
				message: format!("grouped fold receipt write failed: {error}"),
			})?;
		}
		if let (Some(path), Some(receipt)) = (exchange_receipt_path, exchange_receipt) {
			persist_local_grouped_exchange_receipt(
				path,
				serde_json::json!({
					"route": "generic_local_serial_shared_table",
				"admission": if bypass_exchange { "generic_local_serial_shared_table_bypassed" } else { "generic_local_exchange_bypass_disabled" },
				"exchange_bypassed": bypass_exchange,
					"source_batches": receipt.source_batches,
					"source_rows": receipt.source_rows,
					"partition_batches": receipt.partition_batches,
					"partition_rows": receipt.partition_rows,
					"key_eval_micros": receipt.key_eval_micros,
					"routing_index_micros": receipt.routing_index_micros,
					"take_micros": receipt.take_micros,
					"index_bytes": receipt.index_bytes,
					"take_columns": receipt.take_columns,
					"take_bytes": receipt.take_bytes,
				}),
			)?;
		}
		Ok(Some(output))
	}

	async fn execute_primitive_int64_sum_grouped_scan(
		&self,
		streaming_input: &StreamingScanGroupedInput<'_>,
		spec: PrimitiveInt64SumSpec,
		output_schema: &SchemaRef,
		morsel: Option<(MorselId, u32)>,
	) -> Result<Batches, ExecutionError> {
		let telemetry = &self.context.task_telemetry;
		let vocabulary = declare_primitive_scan_grouped_vocabulary("scan_grouped_primitive_sum");
		let scan_open_stage = open_primitive_stage(vocabulary.as_ref(), "scan_open", telemetry);
		let req = self
			.bound_scan_request(streaming_input.scan_input.scan, morsel)
			.ok_or_else(|| ExecutionError::InvalidExpression {
				message: "primitive Int64 grouped SUM lost its scan request".to_string(),
			});
		let opened = match req {
			Ok(req) => {
				let row_limit = req.row_limit;
				self.open_scan(req)
					.await
					.map(|stream| (row_limit, stream))
					.map_err(ExecutionError::from)
			}
			Err(error) => Err(error),
		};
		close_primitive_stage(scan_open_stage, telemetry);
		let (row_limit, mut stream) = opened?;
		let cap = super::join::join_spill_retained_footprint_memory_cap(
			self.context.task_budget.memory.get(),
		);
		let started = Instant::now();
		let mut rows = 0usize;
		let mut groups = PrimitiveInt64Groups::new();
		groups.charge = self
			.context
			.memory()
			.reserve::<u8>(0, PRIMITIVE_INT64_PRODUCER)?;
		while row_limit.map(|limit| rows < limit).unwrap_or(true) {
			self.context.check()?;

			let pull_stage = open_primitive_stage(vocabulary.as_ref(), "stream_pull", telemetry);
			let next = stream.next().await;
			close_primitive_stage(pull_stage, telemetry);
			let Some(batch) = next else {
				break;
			};
			let batch = batch?;
			let input_ops_stage = open_primitive_stage(vocabulary.as_ref(), "input_ops", telemetry);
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
			let batch = self.apply_streaming_scan_input_ops(&streaming_input.scan_input, batch);
			close_primitive_stage(input_ops_stage, telemetry);
			let batch = batch?;
			self.accumulate_aggregate_batch(|| {
				let fold_stage = open_primitive_stage(vocabulary.as_ref(), "fold", telemetry);
				let folded = (|| {
					let keys = batch
						.column(spec.group_column.0 as usize)
						.as_any()
						.downcast_ref::<Int64Array>()
						.ok_or_else(|| ExecutionError::InvalidExpression {
							message: "primitive grouped SUM key must be Int64".to_string(),
						})?;
					if keys.null_count() != 0 {
						return Err(ExecutionError::InvalidExpression {
							message: "primitive grouped SUM received a null key".to_string(),
						});
					}
					match spec.input {
						PrimitiveInt64SumInput::Int64 => {
							let values = batch
								.column(spec.value_column.0 as usize)
								.as_any()
								.downcast_ref::<Int64Array>()
								.ok_or_else(|| ExecutionError::InvalidExpression {
									message: "primitive grouped SUM input must be Int64"
										.to_string(),
								})?;
							if values.null_count() != 0 {
								return Err(ExecutionError::InvalidExpression {
									message: "primitive grouped SUM received a null input"
										.to_string(),
								});
							}
							for row in 0..batch.num_rows() {
								local::check_row(self.context.cancel(), row)?;

								groups.insert(
									keys.value(row),
									i128::from(values.value(row)),
									cap,
								)?;
							}
						}
						PrimitiveInt64SumInput::Decimal128 => {
							let values = batch
								.column(spec.value_column.0 as usize)
								.as_any()
								.downcast_ref::<Decimal128Array>()
								.ok_or_else(|| ExecutionError::InvalidExpression {
									message: "primitive grouped SUM input must be Decimal128"
										.to_string(),
								})?;
							if values.null_count() != 0 {
								return Err(ExecutionError::InvalidExpression {
									message: "primitive grouped SUM received a null input"
										.to_string(),
								});
							}
							for row in 0..batch.num_rows() {
								local::check_row(self.context.cancel(), row)?;

								groups.insert(keys.value(row), values.value(row), cap)?;
							}
						}
					}
					Ok(())
				})();
				close_primitive_stage(fold_stage, telemetry);
				folded
			})?;
		}
		let finalize_stage = open_primitive_stage(vocabulary.as_ref(), "finalize", telemetry);
		record_primitive_int64_sum_profile(&groups, cap, started.elapsed());
		let output = groups.finish(output_schema, self.context.task_budget.memory.get());
		close_primitive_stage(finalize_stage, telemetry);
		output
	}

	async fn execute_primitive_int64_count_grouped_scan(
		&self,
		streaming_input: &StreamingScanGroupedInput<'_>,
		spec: PrimitiveInt64CountSpec,
		output_schema: &SchemaRef,
		morsel: Option<(MorselId, u32)>,
	) -> Result<Batches, ExecutionError> {
		let telemetry = &self.context.task_telemetry;
		let vocabulary = declare_primitive_scan_grouped_vocabulary("scan_grouped_primitive_count");
		let scan_open_stage = open_primitive_stage(vocabulary.as_ref(), "scan_open", telemetry);
		let req = self
			.bound_scan_request(streaming_input.scan_input.scan, morsel)
			.ok_or_else(|| ExecutionError::InvalidExpression {
				message: "primitive Int64 grouped COUNT lost its scan request".to_string(),
			});
		let opened = match req {
			Ok(req) => {
				let row_limit = req.row_limit;
				self.open_scan(req)
					.await
					.map(|stream| (row_limit, stream))
					.map_err(ExecutionError::from)
			}
			Err(error) => Err(error),
		};
		close_primitive_stage(scan_open_stage, telemetry);
		let (row_limit, mut stream) = opened?;
		let cap = self.context.task_budget.memory.get();
		let started = Instant::now();
		let mut rows = 0usize;
		let mut groups = PrimitiveInt64Groups::new();
		groups.charge = self
			.context
			.memory()
			.reserve::<u8>(0, PRIMITIVE_INT64_PRODUCER)?;
		while row_limit.map(|limit| rows < limit).unwrap_or(true) {
			self.context.check()?;

			let pull_stage = open_primitive_stage(vocabulary.as_ref(), "stream_pull", telemetry);
			let next = stream.next().await;
			close_primitive_stage(pull_stage, telemetry);
			let Some(batch) = next else {
				break;
			};
			let batch = batch?;
			let input_ops_stage = open_primitive_stage(vocabulary.as_ref(), "input_ops", telemetry);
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
			let batch = self.apply_streaming_scan_input_ops(&streaming_input.scan_input, batch);
			close_primitive_stage(input_ops_stage, telemetry);
			let batch = batch?;
			self.accumulate_aggregate_batch(|| {
				let fold_stage = open_primitive_stage(vocabulary.as_ref(), "fold", telemetry);
				let folded = (|| {
					let keys = batch
						.column(spec.group_column.0 as usize)
						.as_any()
						.downcast_ref::<Int64Array>()
						.ok_or_else(|| ExecutionError::InvalidExpression {
							message: "primitive grouped COUNT key must be Int64".to_string(),
						})?;
					if keys.null_count() != 0 {
						return Err(ExecutionError::InvalidExpression {
							message: "primitive grouped COUNT received a null key".to_string(),
						});
					}
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						groups.insert(keys.value(row), 1, cap)?;
					}
					Ok(())
				})();
				close_primitive_stage(fold_stage, telemetry);
				folded
			})?;
		}
		let finalize_stage = open_primitive_stage(vocabulary.as_ref(), "finalize", telemetry);
		record_primitive_int64_sum_profile(&groups, cap, started.elapsed());
		let output = groups.finish_with_retained_cap(
			output_schema,
			self.context.task_budget.memory.get(),
			cap,
		);
		close_primitive_stage(finalize_stage, telemetry);
		output
	}

	fn apply_streaming_scan_input_ops(
		&self,
		streaming_input: &StreamingScanGlobalInput<'_>,
		batch: RecordBatch,
	) -> Result<FilteredBatch, ExecutionError> {
		let mut batch = FilteredBatch::from(batch);
		if let Some(predicate) = streaming_input.scan_filter_predicate {
			batch = self.filter_bound_batch(predicate, batch, "filter predicate")?;
		}
		if let Some((exprs, schema)) = streaming_input.project {
			batch = self.project_filter_input(batch, exprs, schema)?;
		}
		if let Some(predicate) = streaming_input.project_filter_predicate {
			batch = self.filter_bound_batch(predicate, batch, "filter predicate")?;
		}
		Ok(batch)
	}

	#[allow(clippy::too_many_arguments)]
	fn fold_streaming_grouped_scan_batch(
		&self,
		streaming_input: &StreamingScanGroupedInput<'_>,
		batch: FilteredBatch,
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		groups: &mut BoundGroupedAggregateGroups,
		group_types: &mut Vec<DataType>,
		folded_input: &mut bool,
		mut receipt: Option<&mut GroupedFoldReceipt>,
		mut exchange_receipt: Option<&mut LocalGroupedExchangeReceipt>,
	) -> Result<(), ExecutionError> {
		let mut fold_batch = |batch: &RecordBatch| {
			let rows = batch.num_rows();
			let started = receipt.as_ref().map(|_| Instant::now());
			self.fold_bound_grouped_aggregate_batch(
				groups,
				group_types,
				group_expr,
				aggr_expr,
				batch,
			)?;
			if let (Some(receipt), Some(started)) = (receipt.as_deref_mut(), started) {
				receipt.record_fold_batch(rows, started.elapsed());
			}
			Ok::<(), ExecutionError>(())
		};
		if batch.num_rows() == 0 {
			if !*folded_input {
				fold_batch(&batch)?;
				*folded_input = true;
			}
			return Ok(());
		}
		if let Some((partition_count, exchange_key)) = streaming_input.exchange {
			let partitions = self.repartition_exchange_batch_profiled(
				&batch,
				partition_count,
				exchange_key,
				exchange_receipt.as_deref_mut(),
			)?;
			drop(batch);
			for (_partition, partitioned, _partition_lease) in partitions {
				self.context.check()?;

				fold_batch(&partitioned)?;
				*folded_input = true;
			}
		} else {
			fold_batch(&batch)?;
			*folded_input = true;
		}
		Ok(())
	}

	pub(in crate::exec) fn bound_global_aggregate(
		&self,
		input_batches: &[RecordBatch],
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
	) -> Result<Batches, ExecutionError> {
		let mut state = init_global_aggregate_state_for_executor(&self.context, aggr_expr)?;
		for batch in input_batches {
			self.context.check()?;

			self.fold_global_aggregate_state(&mut state, aggr_expr, batch)?;
		}
		finalize_global_aggregate_state(&state, aggr_expr, output_schema)
	}

	pub(in crate::exec) fn fold_global_aggregate_state(
		&self,
		state: &mut [AggState],
		aggr_expr: &[BoundAggregateCall],
		batch: &RecordBatch,
	) -> Result<(), ExecutionError> {
		for (state, call) in state.iter_mut().zip(aggr_expr.iter()) {
			let mut retained = Vec::new();
			self.context.check()?;

			match call.function {
				AggregateFunction::CountAll => {
					let AggState::Count(total) = state else {
						return Err(ExecutionError::InvalidExpression {
							message: "COUNT ALL reached non-COUNT accumulator".to_string(),
						});
					};
					*total = total
						.checked_add(i64::try_from(batch.num_rows()).map_err(|_| {
							ExecutionError::Kernel {
								message: "COUNT ALL row count exceeds Int64".to_string(),
							}
						})?)
						.ok_or_else(|| ExecutionError::Kernel {
							message: "COUNT ALL overflow".to_string(),
						})?;
				}
				AggregateFunction::Count => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"COUNT arg",
						&mut retained,
					)?;
					let AggState::Count(total) = state else {
						return Err(ExecutionError::InvalidExpression {
							message: "COUNT reached non-COUNT accumulator".to_string(),
						});
					};
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						if !arr.is_null(row) {
							*total =
								total.checked_add(1).ok_or_else(|| ExecutionError::Kernel {
									message: "COUNT overflow".to_string(),
								})?;
						}
					}
				}
				AggregateFunction::ScalarSubqueryValue => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"scalar subquery",
						&mut retained,
					)?;
					let AggState::ScalarSubqueryValue {
						rows,
						value,
						payload,
					} = state
					else {
						return Err(ExecutionError::InvalidExpression {
							message: "scalar subquery reached the wrong accumulator".to_string(),
						});
					};
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						*rows += 1;
						if *rows > 1 {
							return Err(ExecutionError::Kernel {
								message: "scalar subquery produced more than one row".to_string(),
							});
						}
						let (scalar, held) = subquery_cell(&arr, row, self.context.memory())?;
						*payload = held;
						*value = Some(scalar);
					}
				}
				AggregateFunction::Sum => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"SUM arg",
						&mut retained,
					)?;
					// ADR 475: resolve the array type once, not once per row.
					let reader = numeric_array_reader(&arr)?;
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						if let Some(value) = reader.value(row) {
							add_sum_value(state, value)?;
						}
					}
				}
				AggregateFunction::Avg => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"AVG arg",
						&mut retained,
					)?;
					let reader = numeric_array_reader(&arr)?;
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						if let Some(value) = reader.value(row) {
							add_avg_value(state, value)?;
						}
					}
				}
				AggregateFunction::VarPop
				| AggregateFunction::VarSamp
				| AggregateFunction::StddevPop
				| AggregateFunction::StddevSamp => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"spread aggregate arg",
						&mut retained,
					)?;
					let reader = numeric_array_reader(&arr)?;
					let AggState::Spread { count, mean, m2 } = state else {
						return Err(ExecutionError::InvalidExpression {
							message: "spread aggregate reached non-spread accumulator".to_string(),
						});
					};
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						if let Some(value) = reader.value(row) {
							spread_accumulate(
								count,
								mean,
								m2,
								spread_input_value(value, arr.data_type()),
							);
						}
					}
				}
				AggregateFunction::Min => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"MIN arg",
						&mut retained,
					)?;
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						update_min_state(state, &arr, row)?;
					}
				}
				AggregateFunction::Max => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"MAX arg",
						&mut retained,
					)?;
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						update_max_state(state, &arr, row)?;
					}
				}
				AggregateFunction::ApproxQuantile(_) => {
					let arr = self.evaluate_bound_single_root(
						&call.args,
						batch,
						"APPROX_QUANTILE arg",
						&mut retained,
					)?;
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						update_quantile_state(state, &arr, row)?;
					}
				}
				AggregateFunction::StringAgg(_) => {
					// The program's roots are [value, key…]; one evaluation
					// feeds both channels.
					let roots = Self::evaluate_program(
						&call.args,
						batch,
						(self.context.cancel(), self.context.memory(), &mut retained),
					)?;
					let AggState::StringAgg(state) = state else {
						return Err(ExecutionError::InvalidExpression {
							message: "STRING_AGG reached a non-string-agg accumulator".to_string(),
						});
					};
					let (value_array, key_arrays) =
						roots
							.split_first()
							.ok_or_else(|| ExecutionError::InvalidExpression {
								message: "STRING_AGG requires a value argument".to_string(),
							})?;
					for row in 0..batch.num_rows() {
						local::check_row(self.context.cancel(), row)?;

						string_agg_accumulate_row(
							state,
							value_array,
							key_arrays,
							row,
							self.context.memory(),
						)?;
					}
				}
				AggregateFunction::LinearRegress => {
					return Err(ExecutionError::NotImplemented {
						feature: "bound experimental aggregate execution",
					});
				}
			}
		}
		Ok(())
	}

	pub(in crate::exec) fn fold_global_decimal_sum_state_profiled(
		&self,
		state: &mut [AggState],
		aggr_expr: &[BoundAggregateCall],
		batch: &RecordBatch,
		profile: &super::join::GlobalFoldJoinFilterProfile,
	) -> Result<(), ExecutionError> {
		let [state] = state else {
			return Err(ExecutionError::InvalidExpression {
				message: "profiled global Decimal SUM expected one accumulator".to_string(),
			});
		};
		let [call] = aggr_expr else {
			return Err(ExecutionError::InvalidExpression {
				message: "profiled global Decimal SUM expected one aggregate call".to_string(),
			});
		};
		if call.function != AggregateFunction::Sum {
			return Err(ExecutionError::InvalidExpression {
				message: "profiled global Decimal SUM reached a non-SUM call".to_string(),
			});
		}

		let expression_timer =
			profile.begin_leaf(super::join::GlobalFoldProfileLeaf::DecimalExpr)?;
		let mut retained = Vec::new();
		let evaluated =
			self.evaluate_bound_single_root(&call.args, batch, "SUM arg", &mut retained);
		expression_timer.finish()?;
		let arr = evaluated?;
		profile.record_sum_argument_rows(batch.num_rows())?;

		let fold_timer = profile.begin_leaf(super::join::GlobalFoldProfileLeaf::NumericFold)?;
		let folded = (|| {
			let reader = numeric_array_reader(&arr)?;
			for row in 0..batch.num_rows() {
				local::check_row(self.context.cancel(), row)?;

				if let Some(value) = reader.value(row) {
					add_sum_value(state, value)?;
				}
			}
			Ok::<(), ExecutionError>(())
		})();
		fold_timer.finish()?;
		folded?;
		profile.record_numeric_fold_rows(batch.num_rows())
	}
}

pub(in crate::exec) fn global_fold_join_filter_profile_eligible(
	join_filter_predicate: Option<&BoundExprProgram>,
	project: Option<(&BoundExprProgram, &SchemaRef)>,
	project_filter_predicate: Option<&BoundExprProgram>,
	aggr_expr: &[BoundAggregateCall],
) -> bool {
	let Some(_) = join_filter_predicate else {
		return false;
	};
	if project.is_some() || project_filter_predicate.is_some() {
		return false;
	}
	let [call] = aggr_expr else {
		return false;
	};
	call.function == AggregateFunction::Sum
		&& matches!(call.args.root_type(0), Some(DataType::Decimal128(_, _)))
}

fn primitive_int64_sum_spec(
	input: &StreamingScanGroupedInput<'_>,
	group_expr: &BoundExprProgram,
	aggr_expr: &[BoundAggregateCall],
	output_schema: &SchemaRef,
) -> Option<PrimitiveInt64SumSpec> {
	if input.scan_input.scan_filter_predicate.is_some()
		|| input.scan_input.project_filter_predicate.is_some()
	{
		return None;
	}
	let (_, exchange_key) = input.exchange?;
	if exchange_key != group_expr || aggr_expr.len() != 1 {
		return None;
	}
	let call = &aggr_expr[0];
	if call.function != AggregateFunction::Sum {
		return None;
	}
	let group = group_expr.single_column_root()?;
	let value = call.args.single_column_root()?;
	let input_schema = input.scan_input.output_schema();
	let group_field = input_schema.fields().get(group.ordinal.0 as usize)?;
	let value_field = input_schema.fields().get(value.ordinal.0 as usize)?;
	if group.data_type != DataType::Int64
		|| group.nullable
		|| group_field.data_type() != &DataType::Int64
		|| group_field.is_nullable()
		|| group.data_type != *group_field.data_type()
		|| value.nullable
		|| value.data_type != *value_field.data_type()
		|| value.nullable != value_field.is_nullable()
		|| output_schema.fields().len() != 2
		|| output_schema.field(0).data_type() != &DataType::Int64
		|| output_schema.field(0).is_nullable()
	{
		return None;
	}
	let input = match (&value.data_type, output_schema.field(1).data_type()) {
		(DataType::Int64, DataType::Int64) => PrimitiveInt64SumInput::Int64,
		(DataType::Decimal128(_, input_scale), DataType::Decimal128(_, output_scale))
			if input_scale == output_scale =>
		{
			PrimitiveInt64SumInput::Decimal128
		}
		_ => return None,
	};
	Some(PrimitiveInt64SumSpec {
		group_column: group.ordinal,
		value_column: value.ordinal,
		input,
	})
}

fn primitive_int64_count_spec(
	input: &StreamingScanGroupedInput<'_>,
	group_expr: &BoundExprProgram,
	aggr_expr: &[BoundAggregateCall],
	output_schema: &SchemaRef,
) -> Option<PrimitiveInt64CountSpec> {
	if !primitive_int64_count_enabled()
		|| input.scan_input.scan_filter_predicate.is_some()
		|| input.scan_input.project.is_some()
		|| input.scan_input.project_filter_predicate.is_some()
	{
		return None;
	}
	let (_, exchange_key) = input.exchange?;
	if exchange_key != group_expr {
		return None;
	}
	let group = group_expr.single_column_root()?;
	let input_schema = input.scan_input.output_schema();
	let group_field = input_schema.fields().get(group.ordinal.0 as usize)?;
	let [call] = aggr_expr else {
		return None;
	};
	let count_rows = matches!(call.function, AggregateFunction::CountAll)
		|| (matches!(call.function, AggregateFunction::Count)
			&& matches!(
				call.args
					.single_root()
					.and_then(|root| call.args.node(root)),
				Some(BoundExprNode::Literal(_))
			)
			&& call.args.root_nullable(0) == Some(false));
	if !count_rows
		|| group.data_type != DataType::Int64
		|| group.nullable
		|| group_field.data_type() != &DataType::Int64
		|| group_field.is_nullable()
		|| output_schema.fields().len() != 2
		|| output_schema.field(0).data_type() != &DataType::Int64
		|| output_schema.field(0).is_nullable()
		|| output_schema.field(1).data_type() != &DataType::Int64
		|| output_schema.field(1).is_nullable()
	{
		return None;
	}
	Some(PrimitiveInt64CountSpec {
		group_column: group.ordinal,
	})
}

/// The primitive Int64 scan-grouped lifecycles' stage contract (ADR 508's vocabulary model): the scan
/// open, each batch's pull (including its decode), each batch's row-limit slice and scan-input ops,
/// each batch's fold, and the finish. All batch-level; no per-row timer.
pub(in crate::exec) const PRIMITIVE_SCAN_GROUPED_STAGES: &[&str] =
	&["scan_open", "stream_pull", "input_ops", "fold", "finalize"];
/// The generic scan-grouped loop's boundary, reused rather than derived from this instrument's output.
pub(in crate::exec) const PRIMITIVE_SCAN_GROUPED_RESIDUAL_BOUNDARY_MICROS: u64 = 500_000;
/// The executor fallback fold's boundary: the same predeclared value, not derived from its output.
pub(in crate::exec) const BOUND_GROUPED_FOLD_RESIDUAL_BOUNDARY_MICROS: u64 = 500_000;

fn declare_primitive_scan_grouped_vocabulary(
	name: &'static str,
) -> Option<node_attribution::VocabularyHandle> {
	node_attribution::declare_stage_vocabulary(
		name,
		node_attribution::SpillCounterKind::Flow,
		PRIMITIVE_SCAN_GROUPED_STAGES,
		PRIMITIVE_SCAN_GROUPED_RESIDUAL_BOUNDARY_MICROS,
	)
}

fn open_primitive_stage(
	vocabulary: Option<&node_attribution::VocabularyHandle>,
	name: &'static str,
	telemetry: &Option<
		std::sync::Arc<std::sync::Mutex<crate::distributed::task_telemetry::TaskTelemetry>>,
	>,
) -> Option<node_attribution::StageToken> {
	vocabulary.and_then(|vocabulary| node_attribution::open_stage(vocabulary, name, telemetry))
}

fn close_primitive_stage(
	stage: Option<node_attribution::StageToken>,
	telemetry: &Option<
		std::sync::Arc<std::sync::Mutex<crate::distributed::task_telemetry::TaskTelemetry>>,
	>,
) {
	if let Some(stage) = stage {
		node_attribution::close_stage(stage, telemetry);
	}
}

fn record_primitive_int64_sum_profile(
	groups: &PrimitiveInt64Groups,
	cap: u64,
	elapsed: std::time::Duration,
) {
	let Some(path) = std::env::var_os("TORON_PRIMITIVE_GROUPED_SUM_PROFILE_PATH") else {
		return;
	};
	let path = std::path::PathBuf::from(path);
	let temporary = path.with_extension("tmp");
	let elapsed_micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
	let contents = format!(
		"input_rows={}\ngroups={}\nentry_capacity={}\nbucket_capacity={}\naccounted_bytes={}\npeak_bytes={}\ncap={}\nelapsed_micros={}\n",
		groups.input_rows,
		groups.keys.len(),
		groups.keys.capacity(),
		groups.buckets.capacity(),
		groups.accounted_bytes(),
		groups.peak_bytes,
		cap,
		elapsed_micros,
	);
	if std::fs::write(&temporary, contents).is_ok() {
		let _ = std::fs::rename(temporary, path);
	}
}

/// Whether this plan fuses its base-relation read into a global aggregate.
///
/// ADR 551: the route a control asserts on directly, rather than inferring it
/// from SQL text or output shape.
#[cfg(test)]
pub(in crate::exec) fn fuses_scan_into_global_aggregate(plan: &ExecutionPlan) -> bool {
	// The decomposer answers a question about an aggregate's *input* — a bare
	// `Scan` is a fusable input, not a fused plan — so the aggregate itself has to
	// be matched first.
	let ExecutionPlan::Aggregate {
		input, group_expr, ..
	} = plan
	else {
		return false;
	};
	group_expr.root_count() == 0 && decompose_scan_global_aggregate_input(input.as_ref()).is_some()
}

fn decompose_scan_global_aggregate_input(
	input: &ExecutionPlan,
) -> Option<StreamingScanGlobalInput<'_>> {
	match input {
		ExecutionPlan::Scan { .. } => Some(StreamingScanGlobalInput {
			scan: input,
			scan_filter_predicate: None,
			project: None,
			project_filter_predicate: None,
		}),
		ExecutionPlan::Filter {
			input,
			predicate,
			disposition,
		} => match input.as_ref() {
			ExecutionPlan::Scan { .. } => Some(StreamingScanGlobalInput {
				scan: input.as_ref(),
				scan_filter_predicate: streaming_filter_predicate(predicate, *disposition),
				project: None,
				project_filter_predicate: None,
			}),
			ExecutionPlan::Project {
				input,
				exprs,
				output_schema,
			} => {
				let (scan, scan_filter_predicate) =
					decompose_scan_or_filtered_scan(input.as_ref())?;
				Some(StreamingScanGlobalInput {
					scan,
					scan_filter_predicate,
					project: Some((exprs, output_schema)),
					project_filter_predicate: streaming_filter_predicate(predicate, *disposition),
				})
			}
			_ => None,
		},
		ExecutionPlan::Project {
			input,
			exprs,
			output_schema,
		} => {
			let (scan, scan_filter_predicate) = decompose_scan_or_filtered_scan(input.as_ref())?;
			Some(StreamingScanGlobalInput {
				scan,
				scan_filter_predicate,
				project: Some((exprs, output_schema)),
				project_filter_predicate: None,
			})
		}
		_ => None,
	}
}

fn decompose_scan_grouped_aggregate_input<'a>(
	input: &'a ExecutionPlan,
	group_expr: &BoundExprProgram,
	aggr_expr: &[BoundAggregateCall],
) -> Result<Option<StreamingScanGroupedInput<'a>>, ExecutionError> {
	match input {
		ExecutionPlan::Exchange {
			input,
			partition_count,
			key,
		} => {
			if *partition_count == 0 {
				return Err(ExecutionError::InvalidExpression {
					message: "exchange partition_count must be greater than zero".to_string(),
				});
			}
			if key != group_expr && !super::join::grouped_aggregate_is_order_insensitive(aggr_expr)
			{
				return Ok(None);
			}
			let Some(scan_input) = decompose_scan_global_aggregate_input(input.as_ref()) else {
				return Ok(None);
			};
			Ok(Some(StreamingScanGroupedInput {
				scan_input,
				exchange: Some((*partition_count, key)),
			}))
		}
		_ => Ok(
			decompose_scan_global_aggregate_input(input).map(|scan_input| {
				StreamingScanGroupedInput {
					scan_input,
					exchange: None,
				}
			}),
		),
	}
}

fn decompose_scan_or_filtered_scan(
	input: &ExecutionPlan,
) -> Option<(&ExecutionPlan, Option<&BoundExprProgram>)> {
	match input {
		ExecutionPlan::Scan { .. } => Some((input, None)),
		ExecutionPlan::Filter {
			input,
			predicate,
			disposition,
		} => match input.as_ref() {
			ExecutionPlan::Scan { .. } => Some((
				input.as_ref(),
				streaming_filter_predicate(predicate, *disposition),
			)),
			_ => None,
		},
		_ => None,
	}
}

fn streaming_filter_predicate(
	predicate: &BoundExprProgram,
	disposition: FilterDisposition,
) -> Option<&BoundExprProgram> {
	match disposition {
		FilterDisposition::FullyPushed => None,
		FilterDisposition::EvaluateInToron => Some(predicate),
	}
}

pub(in crate::exec) struct GlobalStates {
	values: Vec<AggState>,
	charge: local::memory::Charge,
	_quantiles: local::memory::Charge,
}
impl std::ops::Deref for GlobalStates {
	type Target = [AggState];
	fn deref(&self) -> &Self::Target {
		&self.values
	}
}
impl std::ops::DerefMut for GlobalStates {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.values
	}
}
pub(in crate::exec) fn init_global_aggregate_state(
	context: &ExecutionContext,
	aggr_expr: &[BoundAggregateCall],
) -> Result<GlobalStates, ExecutionError> {
	init_global_aggregate_state_for_executor(context, aggr_expr)
}

fn init_global_aggregate_state_for_executor(
	context: &ExecutionContext,
	aggr_expr: &[BoundAggregateCall],
) -> Result<GlobalStates, ExecutionError> {
	let (populations, declared_bytes) = quantile_populations_and_declared_bytes(aggr_expr)?;
	if populations > context.quantile_state_allowance {
		return Err(quantile_state_cap_error(populations));
	}
	if context.local.is_none() && declared_bytes > context.task_budget.memory.get() {
		return Err(ExecutionError::BudgetExhausted {
			dimension: BudgetDimension::Memory,
			producer: "APPROX_QUANTILE declared accumulator footprint",
			requested: crate::distributed::budget::ByteCount::new(declared_bytes),
			available: context.task_budget.memory,
			detail: crate::error::BudgetExhaustedDetail::None,
		});
	}
	let boxed = if context.local.is_some() {
		boxed_state_bytes(aggr_expr, false)
	} else {
		0
	};
	let mut charge = context.memory().reserve::<u8>(
		aggr_expr
			.len()
			.saturating_mul(size_of::<AggState>())
			.saturating_add(boxed),
		"global states",
	)?;
	let quantiles = context.memory().reserve::<u8>(
		declared_bytes as usize,
		"APPROX_QUANTILE declared accumulator footprint",
	)?;
	let reservation = reserve_quantile_states(
		context.quantile_states_admitted.clone(),
		context.quantile_state_allowance,
		populations,
	)?;
	let states = init_bound_states_with_seed(aggr_expr, context.quantile_execution_seed, &[])?;
	charge.resize(
		states
			.capacity()
			.saturating_mul(size_of::<AggState>())
			.saturating_add(boxed),
		"global states",
	)?;
	reservation.commit();
	Ok(GlobalStates {
		values: states,
		charge,
		_quantiles: quantiles,
	})
}

pub(in crate::exec) fn finalize_global_aggregate_state(
	state: &GlobalStates,
	aggr_expr: &[BoundAggregateCall],
	output_schema: &arrow::datatypes::SchemaRef,
) -> Result<Batches, ExecutionError> {
	let mut leases = Vec::new();
	let memory = state.charge.memory();
	let mut results_cols = Vec::new();
	for (state, call) in state.iter().zip(aggr_expr.iter()) {
		match call.function {
			AggregateFunction::CountAll => {
				let AggState::Count(total) = state else {
					return Err(ExecutionError::InvalidExpression {
						message: "COUNT ALL reached non-COUNT accumulator".to_string(),
					});
				};
				results_cols.push(Arc::new(Int64Array::from(vec![*total])) as ArrayRef);
			}
			AggregateFunction::Count => {
				let AggState::Count(total) = state else {
					return Err(ExecutionError::InvalidExpression {
						message: "COUNT reached non-COUNT accumulator".to_string(),
					});
				};
				results_cols.push(Arc::new(Int64Array::from(vec![*total])) as ArrayRef);
			}
			AggregateFunction::Sum => {
				let output_type = output_schema.field(results_cols.len()).data_type().clone();
				results_cols.push(sum_state_array(&state, &output_type)?);
			}
			AggregateFunction::Avg => {
				results_cols.push(avg_state_array(
					&state,
					output_schema.field(results_cols.len()).data_type(),
				)?);
			}
			AggregateFunction::ScalarSubqueryValue => {
				let AggState::ScalarSubqueryValue { rows, value, .. } = state else {
					return Err(ExecutionError::InvalidExpression {
						message: "scalar subquery reached the wrong accumulator".to_string(),
					});
				};
				let output_type = output_schema.field(results_cols.len()).data_type().clone();
				results_cols.push(match value {
					Some(value) if *rows == 1 => super::expr::literal_array(value, 1)?,
					_ => arrow::array::new_null_array(&output_type, 1),
				});
			}
			AggregateFunction::VarPop
			| AggregateFunction::VarSamp
			| AggregateFunction::StddevPop
			| AggregateFunction::StddevSamp => {
				let AggState::Spread { count, m2, .. } = state else {
					return Err(ExecutionError::InvalidExpression {
						message: "spread aggregate reached non-spread accumulator".to_string(),
					});
				};
				results_cols.push(Arc::new(Float64Array::from(vec![spread_finalize(
					&call.function,
					*count,
					*m2,
				)])) as ArrayRef);
			}
			AggregateFunction::Min => {
				results_cols.push(min_max_state_array(
					&state,
					output_schema.field(results_cols.len()).data_type(),
				)?);
			}
			AggregateFunction::Max => {
				results_cols.push(min_max_state_array(
					&state,
					output_schema.field(results_cols.len()).data_type(),
				)?);
			}
			AggregateFunction::ApproxQuantile(_) => {
				results_cols.push(Arc::new(Float64Array::from(vec![finalize_quantile_state(
					state,
				)?])) as ArrayRef);
			}
			AggregateFunction::StringAgg(ref call_payload) => {
				let AggState::StringAgg(state) = state else {
					return Err(ExecutionError::InvalidExpression {
						message: "STRING_AGG reached a non-string-agg accumulator".to_string(),
					});
				};
				let output_type = output_schema.field(results_cols.len()).data_type().clone();
				if memory.0.is_some() {
					results_cols.push(local_string_column(
						memory,
						None,
						&mut leases,
						1,
						|_| Ok(state),
						call_payload,
						&output_type,
					)?);
					continue;
				}
				results_cols.push(string_agg_column(
					vec![string_agg_finalize(state, call_payload.as_ref())],
					&output_type,
				)?);
			}
			AggregateFunction::LinearRegress => {
				return Err(ExecutionError::NotImplemented {
					feature: "bound experimental aggregate execution",
				});
			}
		}
		memory.keep(
			&mut leases,
			results_cols.last().expect("global column"),
			"global output",
		)?;
	}

	memory.single(
		RecordBatch::try_new(output_schema.clone(), results_cols)?,
		"global output",
	)
}

impl Executor {
	#[cfg(test)]
	pub(in crate::exec) fn cast_to_f64(
		&self,
		arr: &ArrayRef,
	) -> Result<Float64Array, ExecutionError> {
		if let Some(f64_arr) = arr.as_any().downcast_ref::<Float64Array>() {
			return Ok(f64_arr.clone());
		}
		if let Some(int_arr) = arr.as_any().downcast_ref::<Int32Array>() {
			let values: Vec<Option<f64>> = int_arr.iter().map(|v| v.map(|v| v as f64)).collect();
			return Ok(Float64Array::from(values));
		}
		Err(ExecutionError::InvalidExpression {
			message: format!("cannot cast to f64: {:?}", arr.data_type()),
		})
	}

	#[cfg(test)]
	pub(in crate::exec) fn grouped_aggregate(
		&self,
		input_batches: &[RecordBatch],
		group_expr: &[Expr],
		aggr_expr: &[(AggregateFunction, Vec<Expr>)],
	) -> Result<Vec<RecordBatch>, ExecutionError> {
		let mut groups = BoundGroupedAggregateGroups::new();
		let mut group_types = Vec::new();
		let mut aggregate_output_types = vec![None; aggr_expr.len()];

		for batch in input_batches {
			self.context.check()?;

			let group_arrays = group_expr
				.iter()
				.map(|expr| self.evaluate_expr(expr, batch))
				.collect::<Result<Vec<_>, _>>()?;
			if group_types.is_empty() {
				group_types = group_arrays
					.iter()
					.map(|array| array.data_type().clone())
					.collect();
				groups.configure_key_storage(&group_types);
			}

			let aggr_arrays = aggr_expr
				.iter()
				.map(|(function, args)| match function {
					AggregateFunction::CountAll => Ok(None),
					AggregateFunction::Count
					| AggregateFunction::Sum
					| AggregateFunction::Min
					| AggregateFunction::Max
					| AggregateFunction::Avg => Ok(Some(self.evaluate_expr(&args[0], batch)?)),
					// ADR 560: the spread family binds through the bound path only.
					AggregateFunction::VarPop
					| AggregateFunction::VarSamp
					| AggregateFunction::StddevPop
					| AggregateFunction::StddevSamp
					| AggregateFunction::LinearRegress
					| AggregateFunction::StringAgg(_)
					| AggregateFunction::ScalarSubqueryValue
					| AggregateFunction::ApproxQuantile(_) => Err(ExecutionError::NotImplemented {
						feature: "grouped experimental aggregate",
					}),
				})
				.collect::<Result<Vec<_>, _>>()?;
			for (agg_idx, ((function, _), input)) in
				aggr_expr.iter().zip(aggr_arrays.iter()).enumerate()
			{
				self.context.check()?;

				if aggregate_output_types[agg_idx].is_none()
					&& let Some(array) = input
				{
					aggregate_output_types[agg_idx] =
						Some(legacy_aggregate_output_type(function, array.data_type()));
				}
			}

			// ADR 475: resolve each numeric input's concrete type once per batch.
			// Non-numeric inputs (Count/Min/Max over other types) stay `None` and
			// keep the original per-row path, error text included.
			let readers = aggr_arrays
				.iter()
				.map(|input| {
					input
						.as_ref()
						.and_then(|array| numeric_array_reader(array).ok())
				})
				.collect::<Vec<_>>();
			// ADR 476: one reusable key buffer for the whole batch — a probe that
			// hits an existing group now allocates nothing.
			// ADR 477: one reader per group column per batch.
			let group_readers = group_arrays
				.iter()
				.map(group_array_reader)
				.collect::<Result<Vec<_>, _>>()?;
			let borrow_single_utf8_group_key = borrow_single_utf8_group_key_enabled();
			// ADR 609: the batch's lookup path, and the diagnostic counters when armed.
			// This unbound fold refuses STRING_AGG above, so none reaches its lookup.
			let lookup_path = GroupKeyLookupPath::classify(
				&group_types,
				borrow_single_utf8_group_key,
				GROUP_KEY_LOOKUP,
				false,
			);
			let count_lookup_keys = groups.group_key_lookup_receipt_armed();
			groups.note_group_key_lookup_batch(
				"grouped_aggregate",
				lookup_path,
				&group_types,
				GROUP_KEY_LOOKUP,
				batch.num_rows(),
			);
			let mut key = Vec::with_capacity(group_arrays.len());
			let mut key_refs = Vec::with_capacity(group_arrays.len());
			for row in 0..batch.num_rows() {
				local::check_row(self.context.cancel(), row)?;

				let states = if borrow_single_utf8_group_key
					&& let [GroupArrayReader::Utf8(array)] = group_readers.as_slice()
				{
					groups.entry_or_init_single_utf8(
						(!array.is_null(row)).then(|| array.value(row)),
						aggr_expr.len(),
						|_| init_states(aggr_expr, &aggr_arrays),
					)?
				} else if lookup_path == GroupKeyLookupPath::BorrowedMulti {
					key_refs.clear();
					for reader in group_readers.iter() {
						key_refs.push(reader.value_ref(row));
					}
					groups.entry_or_init_borrowed(&key_refs, aggr_expr.len(), |_| {
						init_states(aggr_expr, &aggr_arrays)
					})?
				} else {
					key.clear();
					for reader in group_readers.iter() {
						key.push(reader.value(row));
					}
					if count_lookup_keys {
						groups.count_owned_lookup_key(&key);
					}
					groups.entry_or_init(&key, aggr_expr.len(), || {
						init_states(aggr_expr, &aggr_arrays)
					})?
				};
				for ((state, input), reader) in states
					.iter_mut()
					.zip(aggr_arrays.iter())
					.zip(readers.iter())
				{
					match input {
						None => {
							if let AggState::Count(total) = state {
								*total += 1;
							}
						}
						Some(array) => match state {
							AggState::Count(total) => {
								if !array.is_null(row) {
									*total += 1;
								}
							}
							AggState::ScalarSubqueryValue { .. } => {
								return Err(ExecutionError::NotImplemented {
									feature: "unbound scalar-subquery aggregate",
								});
							}
							AggState::SumInt { .. } | AggState::SumFloat { .. } => {
								let value = match reader {
									Some(reader) => reader.value(row),
									None => numeric_value(array, row)?,
								};
								if let Some(value) = value {
									add_sum_value(state, value)?;
								}
							}
							AggState::AvgInt { .. }
							| AggState::AvgFloat { .. }
							| AggState::AvgDecimal { .. } => {
								let value = match reader {
									Some(reader) => reader.value(row),
									None => numeric_value(array, row)?,
								};
								if let Some(value) = value {
									add_avg_value(state, value)?;
								}
							}
							AggState::MinInt32 { .. }
							| AggState::MinInt64 { .. }
							| AggState::MinFloat32 { .. }
							| AggState::MinFloat64 { .. }
							| AggState::MinDecimal128 { .. } => {
								update_min_state(state, array, row)?;
							}
							AggState::MaxInt32 { .. }
							| AggState::MaxInt64 { .. }
							| AggState::MaxFloat32 { .. }
							| AggState::MaxFloat64 { .. }
							| AggState::MaxDecimal128 { .. } => {
								update_max_state(state, array, row)?;
							}
							AggState::Quantile(_) => {
								update_quantile_state(state, array, row)?;
							}
							AggState::Spread { .. } => {
								return Err(ExecutionError::NotImplemented {
									feature: "unbound grouped spread aggregate",
								});
							}
							AggState::StringAgg(_) => {
								return Err(ExecutionError::NotImplemented {
									feature: "unbound grouped string aggregate",
								});
							}
						},
					}
				}
			}
		}

		let entries = groups.finalize_sorted()?;
		let keys = entries
			.iter()
			.map(|entry| entry.key.to_vec())
			.collect::<Vec<_>>();
		let mut columns = Vec::new();
		let mut fields = Vec::new();

		for (idx, data_type) in group_types.iter().enumerate() {
			self.context.check()?;

			columns.push(group_column(
				&keys,
				idx,
				data_type,
				&mut Default::default(),
			)?);
			fields.push(arrow::datatypes::Field::new(
				format!("group_{idx}"),
				data_type.clone(),
				true,
			));
		}

		for (agg_idx, (function, _)) in aggr_expr.iter().enumerate() {
			self.context.check()?;

			match function {
				AggregateFunction::ScalarSubqueryValue => {
					return Err(ExecutionError::NotImplemented {
						feature: "unbound scalar-subquery aggregate",
					});
				}
				AggregateFunction::CountAll | AggregateFunction::Count => {
					let values = entries
						.iter()
						.map(|entry| match entry.states[agg_idx] {
							AggState::Count(value) => value,
							AggState::SumInt { .. }
							| AggState::SumFloat { .. }
							| AggState::MinInt32 { .. }
							| AggState::MinInt64 { .. }
							| AggState::MinFloat32 { .. }
							| AggState::MinFloat64 { .. }
							| AggState::MinDecimal128 { .. }
							| AggState::MaxInt32 { .. }
							| AggState::MaxInt64 { .. }
							| AggState::MaxFloat32 { .. }
							| AggState::MaxFloat64 { .. }
							| AggState::MaxDecimal128 { .. }
							| AggState::AvgInt { .. }
							| AggState::AvgFloat { .. }
							| AggState::AvgDecimal { .. }
							| AggState::Quantile(_)
							| AggState::Spread { .. }
							| AggState::StringAgg(_)
							| AggState::ScalarSubqueryValue { .. } => 0,
						})
						.collect::<Vec<_>>();
					columns.push(Arc::new(Int64Array::from(values)) as ArrayRef);
				}
				AggregateFunction::Sum => {
					let output_type = aggregate_output_types[agg_idx]
						.clone()
						.unwrap_or(DataType::Int64);
					columns.push(sum_column_from_groups(
						&entries,
						agg_idx,
						&output_type,
						&mut Default::default(),
					)?);
				}
				AggregateFunction::Min | AggregateFunction::Max => {
					let output_type = aggregate_output_types[agg_idx]
						.clone()
						.unwrap_or(DataType::Int64);
					columns.push(min_max_column_from_groups(
						&entries,
						agg_idx,
						&output_type,
						&mut Default::default(),
					)?);
				}
				AggregateFunction::Avg => {
					let output_type = aggregate_output_types[agg_idx]
						.clone()
						.unwrap_or(DataType::Float64);
					columns.push(avg_column_from_groups(
						&entries,
						agg_idx,
						&output_type,
						&mut Default::default(),
					)?);
				}
				AggregateFunction::VarPop
				| AggregateFunction::VarSamp
				| AggregateFunction::StddevPop
				| AggregateFunction::StddevSamp
				| AggregateFunction::LinearRegress
				| AggregateFunction::StringAgg(_)
				| AggregateFunction::ApproxQuantile(_) => {
					return Err(ExecutionError::NotImplemented {
						feature: "grouped experimental aggregate",
					});
				}
			}
			let field_name = aggregate_state_output_name(function);
			let field_type = aggregate_output_types[agg_idx]
				.clone()
				.unwrap_or(match function {
					AggregateFunction::Avg => arrow::datatypes::DataType::Float64,
					_ => arrow::datatypes::DataType::Int64,
				});
			fields.push(arrow::datatypes::Field::new(
				field_name,
				field_type,
				!matches!(
					function,
					AggregateFunction::CountAll | AggregateFunction::Count
				),
			));
		}

		let schema = Arc::new(arrow::datatypes::Schema::new(fields));
		Ok(vec![RecordBatch::try_new(schema, columns)?])
	}

	/// The executor's fallback grouped fold, attributed. It runs after the input node has executed, so
	/// the child's time stays the child's: the handler span, the route and the `fold`/`finalize`
	/// stages cover only this node's own work, and the existing fold refinements publish under `fold`.
	/// Unarmed, every attribution call is inert and this is `bound_grouped_aggregate`.
	pub(in crate::exec) fn attributed_bound_grouped_aggregate(
		&self,
		input_batches: &[RecordBatch],
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
	) -> Result<Batches, ExecutionError> {
		let telemetry = &self.context.task_telemetry;
		let handler_span = node_attribution::open_handler_span(telemetry);
		let vocabulary = node_attribution::declare_stage_vocabulary(
			"bound_grouped_fold",
			node_attribution::SpillCounterKind::Flow,
			&["fold", "finalize"],
			BOUND_GROUPED_FOLD_RESIDUAL_BOUNDARY_MICROS,
		);
		let output = self.staged_bound_grouped_aggregate(
			input_batches,
			group_expr,
			aggr_expr,
			output_schema,
			vocabulary.as_ref(),
		)?;
		if let Some(handler_span) = handler_span {
			node_attribution::close_handler_span(handler_span, telemetry);
		}
		node_attribution::record_route("bound_grouped_fold");
		Ok(output)
	}

	#[cfg(test)]
	pub(in crate::exec) fn bound_grouped_aggregate(
		&self,
		input_batches: &[RecordBatch],
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
	) -> Result<Batches, ExecutionError> {
		self.staged_bound_grouped_aggregate(
			input_batches,
			group_expr,
			aggr_expr,
			output_schema,
			None,
		)
	}

	/// The fold loop and finalize, with `fold` and `finalize` stages opened only under a vocabulary.
	fn staged_bound_grouped_aggregate(
		&self,
		input_batches: &[RecordBatch],
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
		vocabulary: Option<&node_attribution::VocabularyHandle>,
	) -> Result<Batches, ExecutionError> {
		let telemetry = &self.context.task_telemetry;
		let mut groups = BoundGroupedAggregateGroups::new();
		let mut group_types = Vec::new();

		let fold_stage = open_primitive_stage(vocabulary, "fold", telemetry);
		let folded = (|| {
			for batch in input_batches {
				self.context.check()?;

				self.fold_bound_grouped_aggregate_batch(
					&mut groups,
					&mut group_types,
					group_expr,
					aggr_expr,
					batch,
				)?;
			}
			Ok::<(), ExecutionError>(())
		})();
		close_primitive_stage(fold_stage, telemetry);
		folded?;

		let finalize_stage = open_primitive_stage(vocabulary, "finalize", telemetry);
		let output = self.finalize_bound_grouped_aggregate(
			&mut groups,
			&group_types,
			aggr_expr,
			output_schema,
		);
		close_primitive_stage(finalize_stage, telemetry);
		output
	}

	pub(in crate::exec) fn fold_bound_grouped_aggregate_batch(
		&self,
		groups: &mut BoundGroupedAggregateGroups,
		group_types: &mut Vec<DataType>,
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		batch: &RecordBatch,
	) -> Result<(), ExecutionError> {
		self.fold_bound_grouped_aggregate_batch_shaped(
			groups,
			group_types,
			group_expr,
			aggr_expr,
			batch,
			GROUPED_FOLD_SHAPE,
		)
	}

	/// ADR 610: the fold under an explicit shape; production passes the `GROUPED_FOLD_SHAPE` token.
	pub(in crate::exec) fn fold_bound_grouped_aggregate_batch_shaped(
		&self,
		groups: &mut BoundGroupedAggregateGroups,
		group_types: &mut Vec<DataType>,
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		batch: &RecordBatch,
		shape: GroupedFoldShape,
	) -> Result<(), ExecutionError> {
		self.fold_bound_grouped_aggregate_batch_configured(
			groups,
			group_types,
			group_expr,
			aggr_expr,
			batch,
			shape,
			TWO_PHASE_ELIGIBILITY,
		)
	}

	/// ADR 611: the fold under an explicit shape and eligibility rule.
	#[allow(clippy::too_many_arguments)]
	pub(in crate::exec) fn fold_bound_grouped_aggregate_batch_configured(
		&self,
		groups: &mut BoundGroupedAggregateGroups,
		group_types: &mut Vec<DataType>,
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		batch: &RecordBatch,
		shape: GroupedFoldShape,
		eligibility: TwoPhaseEligibility,
	) -> Result<(), ExecutionError> {
		groups.attach(self.context.memory())?;
		let (quantile_populations, quantile_bytes) =
			quantile_populations_and_declared_bytes(aggr_expr)?;
		let extra = if self.context.local.is_some() {
			boxed_state_bytes(aggr_expr, true) as u64
		} else {
			0
		};
		groups.configure_quantile_admission(
			quantile_populations,
			quantile_bytes.saturating_add(extra),
			self.context.quantile_state_allowance,
			self.context.quantile_states_admitted.clone(),
		);
		if quantile_populations != 0 {
			// ADR 0546 adds a byte refusal for quantile populations without silently
			// changing the long-standing generic grouped-fold budget contract for
			// every non-quantile aggregate.
			groups.set_growth_budget_bytes(Some(self.context.task_budget.memory.get()));
		}
		let fold_started = groups.profile_enabled().then(Instant::now);
		// ADR 508 step 2 fold refinement: three batch-level sub-stages inside the `fold` phase, each
		// reconciling to `fold` rather than to the handler. No per-row locks — probe and growth
		// evidence comes from the existing grouped-table profile, which already counts them.
		let refine = node_attribution::current_handle_requiring("fold");
		let telemetry = self.context.task_telemetry.clone();
		let group_expr_stage = refine.as_ref().and_then(|h| {
			node_attribution::open_substage(h, "fold", "group_expr_eval", &telemetry)
		});
		let group_expression_started = groups.profile_enabled().then(Instant::now);
		let mut retained = Vec::new();
		let group_arrays = Self::evaluate_program(
			group_expr,
			batch,
			(self.context.cancel(), self.context.memory(), &mut retained),
		)?;
		if let Some(stage) = group_expr_stage {
			node_attribution::close_stage(stage, &telemetry);
		}
		if let Some(started) = group_expression_started {
			groups.record_group_expression_evaluation(
				batch.num_rows(),
				batch.num_rows().saturating_mul(group_arrays.len()),
				started.elapsed(),
			);
		}
		if group_types.is_empty() {
			*group_types = group_arrays
				.iter()
				.map(|array| array.data_type().clone())
				.collect();
			groups.configure_key_storage(group_types);
		}

		let arg_stage = refine.as_ref().and_then(|h| {
			node_attribution::open_substage(h, "fold", "arg_eval_and_readers", &telemetry)
		});
		// ADR 562: STRING_AGG's ordering-key arrays ride a per-call side channel
		// so the single-array fast path the other kernels share stays untouched.
		let mut string_agg_keys: Vec<Option<Vec<ArrayRef>>> = vec![None; aggr_expr.len()];
		let aggr_arrays = aggr_expr
			.iter()
			.enumerate()
			.map(|(agg_idx, call)| match call.function {
				AggregateFunction::CountAll => Ok(None),
				AggregateFunction::Count
				| AggregateFunction::Sum
				| AggregateFunction::Min
				| AggregateFunction::Max
				| AggregateFunction::Avg
				| AggregateFunction::ScalarSubqueryValue
				| AggregateFunction::VarPop
				| AggregateFunction::VarSamp
				| AggregateFunction::StddevPop
				| AggregateFunction::StddevSamp
				| AggregateFunction::ApproxQuantile(_) => Ok(Some(self.evaluate_bound_single_root(
					&call.args,
					batch,
					"aggregate arg",
					&mut retained,
				)?)),
				AggregateFunction::StringAgg(_) => {
					let mut roots = Self::evaluate_program(
						&call.args,
						batch,
						(self.context.cancel(), self.context.memory(), &mut retained),
					)?;
					if roots.is_empty() {
						return Err(ExecutionError::InvalidExpression {
							message: "STRING_AGG requires a value argument".to_string(),
						});
					}
					let value = roots.remove(0);
					string_agg_keys[agg_idx] = Some(roots);
					Ok(Some(value))
				}
				AggregateFunction::LinearRegress => Err(ExecutionError::NotImplemented {
					feature: "bound grouped experimental aggregate",
				}),
			})
			.collect::<Result<Vec<_>, _>>()?;

		// ADR 475: one type resolution per input array, not per row.
		let readers = aggr_arrays
			.iter()
			.map(|input| {
				input
					.as_ref()
					.and_then(|array| numeric_array_reader(array).ok())
			})
			.collect::<Vec<_>>();
		let group_readers = group_arrays
			.iter()
			.map(group_array_reader)
			.collect::<Result<Vec<_>, _>>()?;
		let memory = self.context.memory();
		let borrow_single_utf8_group_key =
			memory.0.is_some() || borrow_single_utf8_group_key_enabled();
		let quantile_seed = self.context.quantile_execution_seed;
		if let Some(stage) = arg_stage {
			node_attribution::close_stage(stage, &telemetry);
		}
		// One bracket around the whole row loop: per-row stage tokens would cost a lock per row and
		// swamp the very arithmetic they measure.
		let row_stage = refine.as_ref().and_then(|h| {
			node_attribution::open_substage(h, "fold", "row_lookup_update", &telemetry)
		});
		// ADR 609: the batch's lookup path, and the diagnostic counters when armed.
		// Local ordered aggregates also probe multi-column UTF-8 keys by
		// reference. The server keeps ADR 609's owned lookup for STRING_AGG.
		let lookup_path = GroupKeyLookupPath::classify(
			group_types,
			borrow_single_utf8_group_key,
			GROUP_KEY_LOOKUP,
			memory.0.is_none()
				&& aggr_expr
					.iter()
					.any(|call| matches!(call.function, AggregateFunction::StringAgg(_))),
		);
		// Only fixed-width values may remain in the owned scratch across
		// rows or into phase two. Local UTF-8 lookups always borrow.
		debug_assert!(
			memory.0.is_none()
				|| !group_readers
					.iter()
					.any(|r| matches!(r, GroupArrayReader::Utf8(_)))
				|| matches!(
					lookup_path,
					GroupKeyLookupPath::SingleUtf8 | GroupKeyLookupPath::BorrowedMulti
				)
		);
		let count_lookup_keys = groups.group_key_lookup_receipt_armed();
		groups.note_group_key_lookup_batch(
			"fold_bound_grouped_aggregate_batch",
			lookup_path,
			group_types,
			GROUP_KEY_LOOKUP,
			batch.num_rows(),
		);
		let (_lookup, mut key, mut key_refs) = if memory.0.is_none() {
			(
				Default::default(),
				Vec::with_capacity(group_arrays.len()),
				Vec::with_capacity(group_arrays.len()),
			)
		} else if lookup_path == GroupKeyLookupPath::SingleUtf8 {
			(Default::default(), Vec::new(), Vec::new())
		} else if lookup_path == GroupKeyLookupPath::BorrowedMulti {
			let (refs, charge) =
				window_buffer::<GroupKeyRef>(memory, group_arrays.len(), "group lookup scratch")?;
			(charge, Vec::new(), refs)
		} else {
			let (values, charge) =
				window_buffer::<GroupValue>(memory, group_arrays.len(), "group lookup scratch")?;
			(charge, values, Vec::new())
		};
		let initialize = |key: &[GroupValue]| {
			if quantile_populations == 0 {
				return init_bound_states_with_seed(aggr_expr, quantile_seed, &[]);
			}
			let (identity, _identity) = group_identity_bytes(key, memory)?;
			seeded_states(aggr_expr, quantile_seed, &identity, memory)
		};
		// ADR 610: typed kernels for every aggregate, or none; a state template names the
		// variants, since initialization depends on the calls alone.
		let receipt_armed = groups.fold_kernel_receipt_mut().is_some();
		// Only a call list whose every function a kernel can hold gets a template; any other list
		// (quantile, STRING_AGG, MIN, ...) never builds one, receipt or not, so its execution is
		// today's.
		let typeable = fold_kernel::functions_may_be_typed(aggr_expr);
		let template = if typeable && (receipt_armed || shape == GroupedFoldShape::TwoPhase) {
			Some(init_bound_states_with_seed(aggr_expr, quantile_seed, &[])?)
		} else {
			None
		};
		let kernels = template.as_deref().and_then(|template| {
			fold_kernel::select_typed_kernels(aggr_expr, &aggr_arrays, &readers, template)
		});
		// ADR 611: the rule in force decides which typed call lists fold two-phase.
		let reason = EligibilityReason::of(eligibility, kernels.is_some(), aggr_expr.len());
		let two_phase =
			shape == GroupedFoldShape::TwoPhase && reason == EligibilityReason::Eligible;
		if receipt_armed {
			let noted = aggr_expr
				.iter()
				.enumerate()
				.map(|(index, call)| {
					(
						format!("{:?}", call.function),
						template
							.as_deref()
							.and_then(|template| template.get(index))
							.map_or("not_selected", fold_kernel::agg_state_kind)
							.to_string(),
						aggr_arrays[index].as_ref().map_or_else(
							|| "none".to_string(),
							|array| format!("{:?}", array.data_type()),
						),
						match (&kernels, two_phase) {
							(Some(kernels), true) => kernels[index].name(),
							_ => "per_row".to_string(),
						},
					)
				})
				.collect::<Vec<_>>();
			if let Some(receipt) = groups.fold_kernel_receipt_mut() {
				receipt.note_batch(
					if two_phase {
						GroupedFoldShape::TwoPhase
					} else {
						GroupedFoldShape::RowAtATime
					},
					eligibility,
					reason,
					batch.num_rows(),
					&noted,
				);
			}
		}
		if let (true, Some(kernels)) = (two_phase, kernels.as_ref()) {
			// Phase one: every row's group id, through the unchanged lookup paths.
			groups.prepare_group_ids(batch.num_rows())?;
			for row in 0..batch.num_rows() {
				local::check_row(self.context.cancel(), row)?;

				let entry = if borrow_single_utf8_group_key
					&& let [GroupArrayReader::Utf8(array)] = group_readers.as_slice()
				{
					groups.entry_index_or_init_single_utf8(
						(!array.is_null(row)).then(|| array.value(row)),
						aggr_expr.len(),
						initialize,
					)?
				} else if lookup_path == GroupKeyLookupPath::BorrowedMulti {
					key_refs.clear();
					for reader in group_readers.iter() {
						key_refs.push(reader.value_ref(row));
					}
					groups.entry_index_or_init_borrowed(&key_refs, aggr_expr.len(), initialize)?
				} else {
					key.clear();
					for reader in group_readers.iter() {
						key.push(reader.value(row));
					}
					if count_lookup_keys {
						groups.count_owned_lookup_key(&key);
					}
					groups.entry_index_or_init(&key, aggr_expr.len(), || initialize(&key))?
				};
				groups.push_group_id(entry)?;
			}
			// Phase two: each aggregate's typed kernel over the whole batch, in row order.
			groups.with_group_ids_and_states(|ids, states| {
				for (index, kernel) in kernels.iter().enumerate() {
					self.context.check()?;

					fold_kernel::apply_typed_kernel(kernel, index, ids, states)?;
				}
				Ok(())
			})?;
		} else {
			for row in 0..batch.num_rows() {
				local::check_row(self.context.cancel(), row)?;

				let states = if borrow_single_utf8_group_key
					&& let [GroupArrayReader::Utf8(array)] = group_readers.as_slice()
				{
					groups.entry_or_init_single_utf8(
						(!array.is_null(row)).then(|| array.value(row)),
						aggr_expr.len(),
						initialize,
					)?
				} else if lookup_path == GroupKeyLookupPath::BorrowedMulti {
					key_refs.clear();
					for reader in group_readers.iter() {
						key_refs.push(reader.value_ref(row));
					}
					groups.entry_or_init_borrowed(&key_refs, aggr_expr.len(), initialize)?
				} else {
					key.clear();
					for reader in group_readers.iter() {
						key.push(reader.value(row));
					}
					if count_lookup_keys {
						groups.count_owned_lookup_key(&key);
					}
					groups.entry_or_init(&key, aggr_expr.len(), || initialize(&key))?
				};
				for (agg_idx, ((state, input), reader)) in states
					.iter_mut()
					.zip(aggr_arrays.iter())
					.zip(readers.iter())
					.enumerate()
				{
					match input {
						None => {
							if let AggState::Count(total) = state {
								*total += 1;
							}
						}
						Some(array) => match state {
							AggState::StringAgg(string_state) => {
								let keys = string_agg_keys[agg_idx].as_deref().unwrap_or(&[]);
								string_agg_accumulate_row(
									string_state,
									array,
									keys,
									row,
									self.context.memory(),
								)?;
							}
							AggState::ScalarSubqueryValue {
								rows,
								value,
								payload,
							} => {
								*rows += 1;
								if *rows > 1 {
									return Err(ExecutionError::Kernel {
										message: "scalar subquery produced more than one row"
											.to_string(),
									});
								}
								let (scalar, held) =
									subquery_cell(&array, row, self.context.memory())?;
								*payload = held;
								*value = Some(scalar);
							}
							AggState::Count(total) => {
								if !array.is_null(row) {
									*total += 1;
								}
							}
							AggState::SumInt { .. } | AggState::SumFloat { .. } => {
								let value = match reader {
									Some(reader) => reader.value(row),
									None => numeric_value(array, row)?,
								};
								if let Some(value) = value {
									add_sum_value(state, value)?;
								}
							}
							AggState::Spread { count, mean, m2 } => {
								let value = match reader {
									Some(reader) => reader.value(row),
									None => numeric_value(array, row)?,
								};
								if let Some(value) = value {
									spread_accumulate(
										count,
										mean,
										m2,
										spread_input_value(value, array.data_type()),
									);
								}
							}
							AggState::AvgInt { .. }
							| AggState::AvgFloat { .. }
							| AggState::AvgDecimal { .. } => {
								let value = match reader {
									Some(reader) => reader.value(row),
									None => numeric_value(array, row)?,
								};
								if let Some(value) = value {
									add_avg_value(state, value)?;
								}
							}
							AggState::MinInt32 { .. }
							| AggState::MinInt64 { .. }
							| AggState::MinFloat32 { .. }
							| AggState::MinFloat64 { .. }
							| AggState::MinDecimal128 { .. } => {
								update_min_state(state, array, row)?;
							}
							AggState::MaxInt32 { .. }
							| AggState::MaxInt64 { .. }
							| AggState::MaxFloat32 { .. }
							| AggState::MaxFloat64 { .. }
							| AggState::MaxDecimal128 { .. } => {
								update_max_state(state, array, row)?;
							}
							AggState::Quantile(_) => {
								update_quantile_state(state, array, row)?;
							}
						},
					}
				}
			}
		}
		if let Some(stage) = row_stage {
			node_attribution::close_stage(stage, &telemetry);
		}
		if let Some(started) = fold_started {
			groups.record_fold_batch(batch.num_rows(), aggr_arrays.len(), started.elapsed());
		}

		Ok(())
	}

	pub(in crate::exec) fn finalize_bound_grouped_aggregate(
		&self,
		groups: &mut BoundGroupedAggregateGroups,
		group_types: &[DataType],
		aggr_expr: &[BoundAggregateCall],
		output_schema: &arrow::datatypes::SchemaRef,
	) -> Result<Batches, ExecutionError> {
		let memory = self.context.memory();
		groups.attach(memory)?;
		let mut leases = Vec::new();
		let finalize_started = groups.profile_enabled().then(Instant::now);
		let output = {
			let mut sorted =
				memory.reserve::<BoundGroupedAggregateEntry<'_>>(groups.len(), "group sort")?;
			let entries = groups.finalize_sorted()?;
			sorted.resize(
				entries
					.capacity()
					.saturating_mul(size_of::<BoundGroupedAggregateEntry<'_>>()),
				"group sort",
			)?;
			let mut key_refs = memory.reserve::<u8>(0, "sorted keys")?;
			let keys = entries.iter().map(|entry| entry.key).stage(&mut key_refs)?;
			let mut columns = Vec::new();
			for (idx, data_type) in group_types.iter().enumerate() {
				self.context.check()?;

				let mut staging = memory.reserve::<u8>(0, "group key staging")?;
				let col = group_column(&keys, idx, data_type, &mut staging)?;
				memory.keep(&mut leases, &col, "group column")?;
				columns.push(col);
			}

			for (agg_idx, call) in aggr_expr.iter().enumerate() {
				self.context.check()?;

				let mut staging = memory.reserve::<u8>(0, "aggregate staging")?;
				match call.function {
					AggregateFunction::CountAll | AggregateFunction::Count => {
						let values = entries
							.iter()
							.map(|entry| match entry.states[agg_idx] {
								AggState::Count(value) => value,
								AggState::SumInt { .. }
								| AggState::SumFloat { .. }
								| AggState::MinInt32 { .. }
								| AggState::MinInt64 { .. }
								| AggState::MinFloat32 { .. }
								| AggState::MinFloat64 { .. }
								| AggState::MinDecimal128 { .. }
								| AggState::MaxInt32 { .. }
								| AggState::MaxInt64 { .. }
								| AggState::MaxFloat32 { .. }
								| AggState::MaxFloat64 { .. }
								| AggState::MaxDecimal128 { .. }
								| AggState::AvgInt { .. }
								| AggState::AvgFloat { .. }
								| AggState::AvgDecimal { .. }
								| AggState::Quantile(_)
								| AggState::Spread { .. }
								| AggState::StringAgg(_)
								| AggState::ScalarSubqueryValue { .. } => 0,
							})
							.stage(&mut staging)?;
						let counts = Int64Array::from(values);
						if staging.active() {
							leases.push(staging.into_array(&counts, "aggregate output")?);
						}
						columns.push(Arc::new(counts) as ArrayRef);
						continue;
					}
					AggregateFunction::Sum => {
						let output_type = output_schema.field(columns.len()).data_type().clone();
						columns.push(sum_column_from_groups(
							&entries,
							agg_idx,
							&output_type,
							&mut staging,
						)?);
					}
					AggregateFunction::Min | AggregateFunction::Max => {
						let output_type = output_schema.field(columns.len()).data_type().clone();
						columns.push(min_max_column_from_groups(
							&entries,
							agg_idx,
							&output_type,
							&mut staging,
						)?);
					}
					AggregateFunction::Avg => {
						let output_type = output_schema.field(columns.len()).data_type().clone();
						columns.push(avg_column_from_groups(
							&entries,
							agg_idx,
							&output_type,
							&mut staging,
						)?);
					}
					AggregateFunction::ApproxQuantile(_) => {
						let values = entries
							.iter()
							.map(|entry| finalize_quantile_state(&entry.states[agg_idx]))
							.try_stage(&mut staging)?;
						columns.push(Arc::new(Float64Array::from(values)) as ArrayRef);
					}
					AggregateFunction::VarPop
					| AggregateFunction::VarSamp
					| AggregateFunction::StddevPop
					| AggregateFunction::StddevSamp => {
						let values = entries
							.iter()
							.map(|entry| match entry.states[agg_idx] {
								AggState::Spread { count, m2, .. } => {
									Ok(spread_finalize(&call.function, count, m2))
								}
								_ => Err(ExecutionError::InvalidExpression {
									message: "spread aggregate reached non-spread accumulator"
										.to_string(),
								}),
							})
							.try_stage(&mut staging)?;
						columns.push(Arc::new(Float64Array::from(values)) as ArrayRef);
					}
					AggregateFunction::StringAgg(ref payload) => {
						let output_type = output_schema.field(columns.len()).data_type().clone();
						if memory.0.is_some() {
							columns.push(local_string_column(
								memory,
								self.context.cancel(),
								&mut leases,
								entries.len(),
								|i| match &entries[i].states[agg_idx] {
									AggState::StringAgg(state) => Ok(state),
									_ => Err(ExecutionError::InvalidExpression {
										message: "STRING_AGG reached a non-string-agg accumulator"
											.into(),
									}),
								},
								payload,
								&output_type,
							)?);
							continue;
						}
						let values = entries
							.iter()
							.map(|entry| match &entry.states[agg_idx] {
								AggState::StringAgg(state) => {
									Ok(string_agg_finalize(state, payload.as_ref()))
								}
								_ => Err(ExecutionError::InvalidExpression {
									message: "STRING_AGG reached a non-string-agg accumulator"
										.to_string(),
								}),
							})
							.try_stage(&mut staging)?;
						columns.push(string_agg_column(values, &output_type)?);
					}
					AggregateFunction::ScalarSubqueryValue => {
						let output_type = output_schema.field(columns.len()).data_type().clone();
						let mut held = Vec::new();
						let arrays = entries
							.iter()
							.map(|entry| {
								let column = match &entry.states[agg_idx] {
									AggState::ScalarSubqueryValue {
										rows,
										value: Some(value),
										..
									} if *rows == 1 => super::expr::literal_array(value, 1),
									AggState::ScalarSubqueryValue { .. } => {
										Ok(arrow::array::new_null_array(&output_type, 1))
									}
									_ => Err(ExecutionError::InvalidExpression {
										message: "scalar subquery reached the wrong accumulator"
											.to_string(),
									}),
								}?;
								memory.keep(&mut held, &column, "scalar group column")?;
								Ok(column)
							})
							.try_stage(&mut staging)?;
						if arrays.is_empty() {
							columns.push(arrow::array::new_empty_array(&output_type));
						} else {
							let refs = arrays
								.iter()
								.map(|array| array.as_ref())
								.stage(&mut staging)?;
							columns.push(arrow::compute::concat(&refs)?);
							memory.keep(
								&mut leases,
								columns.last().unwrap(),
								"aggregate output",
							)?;
							continue;
						}
					}
					AggregateFunction::LinearRegress => {
						return Err(ExecutionError::NotImplemented {
							feature: "bound grouped experimental aggregate",
						});
					}
				}
				memory.keep(
					&mut leases,
					columns.last().expect("aggregate column"),
					"aggregate output",
				)?;
			}

			RecordBatch::try_new(output_schema.clone(), columns)?
		};
		if let Some(started) = finalize_started {
			groups.record_finalize_and_persist(started.elapsed())?;
		}
		memory.single(output, "grouped output")
	}
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(in crate::exec) enum GroupValue {
	Null,
	Boolean(bool),
	Int32(i32),
	Int64(i64),
	Float32(u32),
	Float64(u64),
	Date32(i32),
	Timestamp(TimeUnit, i64),
	Utf8(String),
	// ADR 275: a Decimal128 group key. The raw i128 is exact (no float-bit canonicalization), so equal Decimal
	// values group together and reconstruct losslessly.
	Decimal128(i128),
}

#[derive(Debug, Clone, Copy)]
pub(in crate::exec) enum QuantileInputType {
	Int32,
	Int64,
	Float32,
	Float64,
}

impl QuantileInputType {
	fn from_data_type(data_type: &DataType) -> Result<Self, ExecutionError> {
		match data_type {
			DataType::Int32 => Ok(Self::Int32),
			DataType::Int64 => Ok(Self::Int64),
			DataType::Float32 => Ok(Self::Float32),
			DataType::Float64 => Ok(Self::Float64),
			other => Err(ExecutionError::InvalidExpression {
				message: format!("APPROX_QUANTILE does not support input type {other:?}"),
			}),
		}
	}

	fn type_tag(self) -> u8 {
		use nilket_primitives::schema::optimizer_facts::{
			ARROW_STATS_TAG_FLOAT32, ARROW_STATS_TAG_FLOAT64, ARROW_STATS_TAG_INT32,
			ARROW_STATS_TAG_INT64,
		};
		match self {
			Self::Int32 => ARROW_STATS_TAG_INT32,
			Self::Int64 => ARROW_STATS_TAG_INT64,
			Self::Float32 => ARROW_STATS_TAG_FLOAT32,
			Self::Float64 => ARROW_STATS_TAG_FLOAT64,
		}
	}
}

#[derive(Debug, Clone)]
pub(in crate::exec) struct QuantileState {
	sketch: Arc<Mutex<KllSketch>>,
	q: f64,
	input_type: QuantileInputType,
	owner: bool,
}

/// ADR 561: the window reject arms read the same registry property the planner
/// gates on, rather than keeping their own list. Reaching this with a
/// window-eligible function means the registry was flipped without executor
/// support — a defect this assert names instead of silently miscomputing.
pub(in crate::exec) fn non_window_aggregate_error(function: &AggregateFunction) -> ExecutionError {
	debug_assert!(
		!crate::aggregate_kernel::stable_spec_for_function(function).window_eligible,
		"window-eligible aggregate reached the executor without window support"
	);
	ExecutionError::NotImplemented {
		feature: "window experimental aggregate execution",
	}
}

/// ADR 560: one Welford step, used by every path that accumulates a spread.
///
/// The naive `sum(x²) − n·mean²` form is accurate on small synthetic data and
/// catastrophically wrong on large-magnitude, low-variance columns, which is
/// what this engine actually serves. Keeping the update in one function means
/// the global and grouped paths cannot diverge into different algorithms.
pub(in crate::exec) fn spread_accumulate(
	count: &mut u64,
	mean: &mut f64,
	m2: &mut f64,
	value: f64,
) {
	*count += 1;
	let delta = value - *mean;
	*mean += delta / (*count as f64);
	*m2 += delta * (value - *mean);
}

/// Reads the accumulator for one spelling. `None` is the NULL answer: the
/// sample forms have no meaning below two observations, and neither form has
/// one below one.
pub(in crate::exec) fn spread_finalize(
	function: &AggregateFunction,
	count: u64,
	m2: f64,
) -> Option<f64> {
	match function {
		AggregateFunction::VarPop => (count >= 1).then(|| m2 / count as f64),
		AggregateFunction::StddevPop => (count >= 1).then(|| (m2 / count as f64).sqrt()),
		AggregateFunction::VarSamp => (count >= 2).then(|| m2 / (count - 1) as f64),
		AggregateFunction::StddevSamp => (count >= 2).then(|| (m2 / (count - 1) as f64).sqrt()),
		_ => None,
	}
}

// This allowance covers one fresh temporary only. Retention always pays
// for the whole allocation, even below the threshold.
pub(super) const TEMPORARY_COPY_LIMIT: usize = 65536;

pub(super) fn temporary_copy(
	memory: Memory<'_>,
	bytes: usize,
	site: &'static str,
) -> Result<local::memory::Charge, ExecutionError> {
	if bytes > TEMPORARY_COPY_LIMIT {
		memory.reserve::<u8>(bytes, site)
	} else {
		Ok(Default::default())
	}
}

fn boxed_state_bytes(calls: &[BoundAggregateCall], grouped: bool) -> usize {
	calls
		.iter()
		.map(|c| match c.function {
			AggregateFunction::StringAgg(_) => size_of::<Vec<(Vec<SortKeyValue>, String)>>(),
			AggregateFunction::ApproxQuantile(_) if grouped => size_of::<QuantileState>(),
			_ => 0,
		})
		.sum()
}

fn subquery_cell(
	array: &ArrayRef,
	row: usize,
	memory: Memory<'_>,
) -> Result<(ScalarValue, Option<Arc<local::memory::Charge>>), ExecutionError> {
	let mut held =
		super::scan_open::scalar_text_charge(array, row, memory, "scalar subquery text")?;
	let value =
		super::scalar_value_from_array(array, row, array.data_type(), "scalar subquery value")?;
	let payload = if let ScalarValue::Utf8(Some(text)) = &value
		&& memory.0.is_some()
	{
		held.resize(text.capacity(), "scalar subquery text")?;
		Some(Arc::new(held))
	} else {
		None
	};
	Ok((value, payload))
}

#[derive(Debug)]
#[cfg_attr(test, derive(Clone))]
pub(in crate::exec) enum AggState {
	Count(i64),
	/// ADR 560: Welford's running moments, shared by all four spread spellings.
	/// They differ only in how the finalizer reads `count` and `m2`, so one
	/// accumulator serves them and cannot drift between them.
	Spread {
		count: u64,
		mean: f64,
		m2: f64,
	},
	/// ADR 562: buffered ordered concatenation; boxed so the common numeric
	/// states stay small.
	StringAgg(Box<StringAggState>),
	/// ADR 571: the at-most-one accumulator. `rows` distinguishes an empty
	/// group from one row whose value is NULL; a second row raises.
	ScalarSubqueryValue {
		rows: u64,
		value: Option<ScalarValue>,
		payload: Option<Arc<local::memory::Charge>>,
	},
	SumInt {
		total: i128,
		seen: bool,
	},
	SumFloat {
		total: f64,
		seen: bool,
	},
	MinInt32 {
		value: Option<i32>,
	},
	MinInt64 {
		value: Option<i64>,
	},
	MinFloat32 {
		value: Option<f32>,
	},
	MinFloat64 {
		value: Option<f64>,
	},
	MinDecimal128 {
		value: Option<i128>,
	},
	MaxInt32 {
		value: Option<i32>,
	},
	MaxInt64 {
		value: Option<i64>,
	},
	MaxFloat32 {
		value: Option<f32>,
	},
	MaxFloat64 {
		value: Option<f64>,
	},
	MaxDecimal128 {
		value: Option<i128>,
	},
	AvgInt {
		total: i128,
		count: u64,
	},
	AvgFloat {
		total: f64,
		count: u64,
	},
	// ADR 268: AVG(Decimal) accumulates the raw unscaled i128 (like SumInt) and carries the input scale so
	// the finalize can rescale to the widened output scale before dividing.
	AvgDecimal {
		total: i128,
		count: u64,
		input_scale: i8,
	},
	Quantile(Box<QuantileState>),
}

#[derive(Debug, Clone, Copy)]
pub(in crate::exec) enum NumericValue {
	Int(i128),
	Float(f64),
}

/// ADR 560: narrows an aggregate input to the `Float64` the spread accumulator
/// works in.
///
/// A `Decimal128` reader yields its **unscaled** integer, so the scale has to be
/// applied here or a variance comes out wrong by `10^(2·scale)`. This is the only
/// conversion the spread family uses, so the global and grouped paths cannot
/// disagree about it.
pub(in crate::exec) fn spread_input_value(value: NumericValue, input_type: &DataType) -> f64 {
	let raw = match value {
		NumericValue::Int(value) => value as f64,
		NumericValue::Float(value) => value,
	};
	match input_type {
		DataType::Decimal128(_, scale) => raw / 10f64.powi(i32::from(*scale)),
		_ => raw,
	}
}

#[cfg(test)]
fn init_states(
	aggr_expr: &[(AggregateFunction, Vec<Expr>)],
	aggr_arrays: &[Option<ArrayRef>],
) -> Result<Vec<AggState>, ExecutionError> {
	aggr_expr
		.iter()
		.zip(aggr_arrays.iter())
		.map(|((function, _), array)| match function {
			AggregateFunction::ScalarSubqueryValue => Err(ExecutionError::NotImplemented {
				feature: "unbound scalar-subquery aggregate",
			}),
			AggregateFunction::CountAll | AggregateFunction::Count => Ok(AggState::Count(0)),
			AggregateFunction::Sum => Ok(array
				.as_ref()
				.map(|array| sum_state_for_data_type(array.data_type()))
				.unwrap_or(AggState::SumInt {
					total: 0,
					seen: false,
				})),
			AggregateFunction::Min => array
				.as_ref()
				.map(|array| min_state_for_data_type(array.data_type()))
				.transpose()
				.map(|state| state.unwrap_or(AggState::MinInt64 { value: None })),
			AggregateFunction::Max => array
				.as_ref()
				.map(|array| max_state_for_data_type(array.data_type()))
				.transpose()
				.map(|state| state.unwrap_or(AggState::MaxInt64 { value: None })),
			AggregateFunction::Avg => array
				.as_ref()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "AVG requires one argument".to_string(),
				})
				.and_then(|array| avg_state_for_data_type(array.data_type())),
			AggregateFunction::VarPop
			| AggregateFunction::VarSamp
			| AggregateFunction::StddevPop
			| AggregateFunction::StddevSamp
			| AggregateFunction::LinearRegress
			| AggregateFunction::StringAgg(_)
			| AggregateFunction::ApproxQuantile(_) => Ok(AggState::SumInt {
				total: 0,
				seen: false,
			}),
		})
		.collect()
}

#[cfg(test)]
fn legacy_aggregate_output_type(function: &AggregateFunction, input_type: &DataType) -> DataType {
	match function {
		AggregateFunction::CountAll | AggregateFunction::Count => DataType::Int64,
		AggregateFunction::Sum => match input_type {
			DataType::Float32 | DataType::Float64 => DataType::Float64,
			_ => DataType::Int64,
		},
		AggregateFunction::Min
		| AggregateFunction::Max
		| AggregateFunction::ScalarSubqueryValue => input_type.clone(),
		// ADR 268: delegate to the kernel so AVG(Decimal) yields the widened Decimal type, not Float64.
		AggregateFunction::Avg => {
			aggregate_kernel::stable_output_data_type(function, Some(input_type))
				.unwrap_or(DataType::Float64)
		}
		AggregateFunction::VarPop
		| AggregateFunction::VarSamp
		| AggregateFunction::StddevPop
		| AggregateFunction::StddevSamp
		| AggregateFunction::LinearRegress
		| AggregateFunction::ApproxQuantile(_) => DataType::Float64,
		// Unreachable here: the unbound path rejects STRING_AGG at evaluation.
		AggregateFunction::StringAgg(_) => input_type.clone(),
	}
}

fn init_bound_states_with_seed(
	aggr_expr: &[BoundAggregateCall],
	seed: [u8; 32],
	group_identity: &[u8],
) -> Result<Vec<AggState>, ExecutionError> {
	seeded_states(aggr_expr, seed, group_identity, Memory::default())
}

fn seeded_states(
	aggr_expr: &[BoundAggregateCall],
	seed: [u8; 32],
	group_identity: &[u8],
	memory: Memory<'_>,
) -> Result<Vec<AggState>, ExecutionError> {
	let mut shared = HashMap::<Vec<u8>, Arc<Mutex<KllSketch>>>::new();
	let mut states = Vec::with_capacity(aggr_expr.len());
	for call in aggr_expr {
		if let AggregateFunction::ApproxQuantile(q) = call.function {
			let input_type = QuantileInputType::from_data_type(first_arg_type(call)?)?;
			let expression =
				postcard::to_stdvec(&call.args).map_err(|error| ExecutionError::Kernel {
					message: format!("APPROX_QUANTILE expression identity failed: {error}"),
				})?;
			// All calls here share one group. Store the expression once and
			// append the group only while hashing a new population.
			let existing = shared.get(&expression).cloned();
			let owner = existing.is_none();
			let sketch = match existing {
				Some(sketch) => sketch,
				None => {
					if shared.len() == MAX_QUANTILE_STATES_PER_EXECUTION {
						return Err(quantile_state_cap_error(shared.len() + 1));
					}
					let identity = {
						let len = expression
							.len()
							.saturating_add(8)
							.saturating_add(group_identity.len());
						let (mut population_key, _held) =
							temporary_bytes(memory, len, "quantile population")?;
						population_key.extend_from_slice(&(expression.len() as u64).to_be_bytes());
						population_key.extend_from_slice(&expression);
						population_key.extend_from_slice(group_identity);
						*blake3::keyed_hash(&seed, &population_key).as_bytes()
					};
					let sketch = Arc::new(Mutex::new(
						KllSketch::new_with_randomness(
							input_type.type_tag(),
							QUANTILE_K,
							seed,
							identity,
						)
						.map_err(|error| ExecutionError::Kernel {
							message: error.to_string(),
						})?,
					));
					shared.insert(expression, sketch.clone());
					sketch
				}
			};
			states.push(AggState::Quantile(Box::new(QuantileState {
				sketch,
				q,
				input_type,
				owner,
			})));
		} else {
			states.push(init_bound_state_for_call(call)?);
		}
	}
	Ok(states)
}

pub(super) fn temporary_bytes(
	memory: Memory<'_>,
	len: usize,
	site: &'static str,
) -> Result<(Vec<u8>, local::memory::Charge), ExecutionError> {
	let mut charge = temporary_copy(memory, len, site)?;
	let mut data = Vec::new();
	data.try_reserve_exact(len)
		.map_err(|error| ExecutionError::Kernel {
			message: error.to_string(),
		})?;
	if data.capacity() != len && data.capacity() > TEMPORARY_COPY_LIMIT {
		if charge.active() {
			charge.resize(data.capacity(), site)?;
		} else {
			charge = memory.reserve::<u8>(data.capacity(), site)?;
		}
	}
	Ok((data, charge))
}
fn group_identity_bytes(
	key: &[GroupValue],
	memory: Memory<'_>,
) -> Result<(Vec<u8>, local::memory::Charge), ExecutionError> {
	let (mut bytes, held) = if memory.0.is_some() {
		let len = key.iter().fold(0usize, |n, k| {
			n.saturating_add(match k {
				GroupValue::Null => 1,
				GroupValue::Boolean(_) => 2,
				GroupValue::Int32(_) | GroupValue::Float32(_) | GroupValue::Date32(_) => 5,
				GroupValue::Int64(_) | GroupValue::Float64(_) | GroupValue::Timestamp(..) => 9,
				GroupValue::Utf8(text) => 9 + text.len(),
				GroupValue::Decimal128(..) => 17,
			})
		});
		temporary_bytes(memory, len, "quantile group identity")?
	} else {
		(Vec::new(), Default::default())
	};
	for value in key {
		match value {
			GroupValue::Null => bytes.push(0),
			GroupValue::Boolean(value) => bytes.extend_from_slice(&[1, u8::from(*value)]),
			GroupValue::Int32(value) => {
				bytes.push(2);
				bytes.extend_from_slice(&value.to_be_bytes());
			}
			GroupValue::Int64(value) => {
				bytes.push(3);
				bytes.extend_from_slice(&value.to_be_bytes());
			}
			GroupValue::Float32(value) => {
				bytes.push(4);
				bytes.extend_from_slice(&value.to_be_bytes());
			}
			GroupValue::Float64(value) => {
				bytes.push(5);
				bytes.extend_from_slice(&value.to_be_bytes());
			}
			GroupValue::Date32(value) => {
				bytes.push(6);
				bytes.extend_from_slice(&value.to_be_bytes());
			}
			GroupValue::Timestamp(unit, value) => {
				bytes.push(match unit {
					TimeUnit::Second => 7,
					TimeUnit::Millisecond => 8,
					TimeUnit::Microsecond => 9,
					TimeUnit::Nanosecond => 10,
				});
				bytes.extend_from_slice(&value.to_be_bytes());
			}
			GroupValue::Utf8(value) => {
				bytes.push(11);
				bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
				bytes.extend_from_slice(value.as_bytes());
			}
			GroupValue::Decimal128(value) => {
				bytes.push(12);
				bytes.extend_from_slice(&value.to_be_bytes());
			}
		}
	}
	Ok((bytes, held))
}

fn init_bound_state_for_call(call: &BoundAggregateCall) -> Result<AggState, ExecutionError> {
	// ADR 561: the accumulator family is registry metadata; the per-type
	// constructor each family applies stays the executor's own.
	match aggregate_kernel::stable_spec_for_function(&call.function).state_family {
		aggregate_kernel::AggregateStateFamily::Count => Ok(AggState::Count(0)),
		aggregate_kernel::AggregateStateFamily::Spread => Ok(AggState::Spread {
			count: 0,
			mean: 0.0,
			m2: 0.0,
		}),
		aggregate_kernel::AggregateStateFamily::StringAgg => {
			Ok(AggState::StringAgg(Box::default()))
		}
		aggregate_kernel::AggregateStateFamily::ScalarSubqueryValue => {
			Ok(AggState::ScalarSubqueryValue {
				rows: 0,
				value: None,
				payload: None,
			})
		}
		aggregate_kernel::AggregateStateFamily::Sum => Ok(call
			.args
			.root_type(0)
			.map(sum_state_for_data_type)
			.unwrap_or(AggState::SumInt {
				total: 0,
				seen: false,
			})),
		aggregate_kernel::AggregateStateFamily::Min => call
			.args
			.root_type(0)
			.map(min_state_for_data_type)
			.transpose()
			.map(|state| state.unwrap_or(AggState::MinInt64 { value: None })),
		aggregate_kernel::AggregateStateFamily::Max => call
			.args
			.root_type(0)
			.map(max_state_for_data_type)
			.transpose()
			.map(|state| state.unwrap_or(AggState::MaxInt64 { value: None })),
		aggregate_kernel::AggregateStateFamily::Avg => {
			avg_state_for_data_type(first_arg_type(call)?)
		}
		// The experimental path owns its execution; this placeholder is never
		// accumulated into because the grouped path rejects downstream.
		aggregate_kernel::AggregateStateFamily::Experimental => Ok(AggState::SumInt {
			total: 0,
			seen: false,
		}),
		aggregate_kernel::AggregateStateFamily::Quantile => {
			unreachable!("quantile state is shared by program")
		}
	}
}

pub(in crate::exec) fn quantile_state_cap_error(requested: usize) -> ExecutionError {
	ExecutionError::BudgetExhausted {
		dimension: BudgetDimension::Memory,
		producer: "MAX_QUANTILE_STATES_PER_EXECUTION=1024",
		requested: crate::distributed::budget::ByteCount::new(requested as u64),
		available: crate::distributed::budget::ByteCount::new(
			MAX_QUANTILE_STATES_PER_EXECUTION as u64,
		),
		detail: crate::error::BudgetExhaustedDetail::None,
	}
}

pub(in crate::exec) struct QuantileStateReservation {
	admitted: Arc<std::sync::atomic::AtomicUsize>,
	count: usize,
	committed: bool,
}

impl QuantileStateReservation {
	pub(in crate::exec) fn commit(mut self) {
		self.committed = true;
	}
}

impl Drop for QuantileStateReservation {
	fn drop(&mut self) {
		if !self.committed {
			self.admitted
				.fetch_sub(self.count, std::sync::atomic::Ordering::AcqRel);
		}
	}
}

pub(in crate::exec) fn reserve_quantile_states(
	admitted: Arc<std::sync::atomic::AtomicUsize>,
	limit: usize,
	count: usize,
) -> Result<QuantileStateReservation, ExecutionError> {
	loop {
		let current = admitted.load(std::sync::atomic::Ordering::Acquire);
		let requested = current.saturating_add(count);
		if requested > limit {
			return Err(quantile_state_cap_error(requested));
		}
		if admitted
			.compare_exchange_weak(
				current,
				requested,
				std::sync::atomic::Ordering::AcqRel,
				std::sync::atomic::Ordering::Acquire,
			)
			.is_ok()
		{
			return Ok(QuantileStateReservation {
				admitted,
				count,
				committed: false,
			});
		}
	}
}

pub(in crate::exec) fn quantile_populations_and_declared_bytes(
	aggr_expr: &[BoundAggregateCall],
) -> Result<(usize, u64), ExecutionError> {
	let mut programs = Vec::<Vec<u8>>::new();
	let mut bytes = 0_u64;
	for call in aggr_expr {
		if !matches!(call.function, AggregateFunction::ApproxQuantile(_)) {
			continue;
		}
		let program =
			postcard::to_allocvec(&call.args).map_err(|error| ExecutionError::Kernel {
				message: format!("APPROX_QUANTILE expression identity failed: {error}"),
			})?;
		if programs.iter().any(|existing| existing == &program) {
			continue;
		}
		let width = match first_arg_type(call)? {
			DataType::Int32 | DataType::Float32 => 4_u64,
			DataType::Int64 | DataType::Float64 => 8_u64,
			other => {
				return Err(ExecutionError::InvalidExpression {
					message: format!("APPROX_QUANTILE does not support input type {other:?}"),
				});
			}
		};
		// ADR 0083: 5,601 retained slots at epsilon=1%, plus a conservative fixed
		// allowance for level vectors, randomness, counters, and sampler metadata.
		bytes = bytes.saturating_add(5_601_u64.saturating_mul(width).saturating_add(512));
		programs.push(program);
	}
	Ok((programs.len(), bytes))
}

fn update_quantile_state(
	state: &mut AggState,
	array: &ArrayRef,
	row: usize,
) -> Result<(), ExecutionError> {
	let AggState::Quantile(quantile) = state else {
		return Err(ExecutionError::InvalidExpression {
			message: "APPROX_QUANTILE value reached non-quantile accumulator".to_string(),
		});
	};
	if !quantile.owner || array.is_null(row) {
		return Ok(());
	}
	use nilket_primitives::schema::optimizer_facts::{
		encode_float32_optimizer_fact_scalar, encode_float64_optimizer_fact_scalar,
		encode_signed_optimizer_fact_scalar,
	};
	let encoded = match quantile.input_type {
		QuantileInputType::Int32 => encode_signed_optimizer_fact_scalar(
			i64::from(
				array
					.as_any()
					.downcast_ref::<Int32Array>()
					.ok_or_else(|| ExecutionError::InvalidExpression {
						message: "APPROX_QUANTILE Int32 array type mismatch".to_string(),
					})?
					.value(row),
			),
			4,
		),
		QuantileInputType::Int64 => encode_signed_optimizer_fact_scalar(
			array
				.as_any()
				.downcast_ref::<Int64Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "APPROX_QUANTILE Int64 array type mismatch".to_string(),
				})?
				.value(row),
			8,
		),
		QuantileInputType::Float32 => encode_float32_optimizer_fact_scalar(
			array
				.as_any()
				.downcast_ref::<Float32Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "APPROX_QUANTILE Float32 array type mismatch".to_string(),
				})?
				.value(row),
		),
		QuantileInputType::Float64 => encode_float64_optimizer_fact_scalar(
			array
				.as_any()
				.downcast_ref::<Float64Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "APPROX_QUANTILE Float64 array type mismatch".to_string(),
				})?
				.value(row),
		),
	}
	.map_err(|error| ExecutionError::Kernel {
		message: format!("APPROX_QUANTILE observation refused: {error}"),
	})?;
	quantile
		.sketch
		.lock()
		.map_err(|_| ExecutionError::Kernel {
			message: "APPROX_QUANTILE state lock poisoned".to_string(),
		})?
		.insert(encoded);
	Ok(())
}

fn finalize_quantile_state(state: &AggState) -> Result<Option<f64>, ExecutionError> {
	let AggState::Quantile(quantile) = state else {
		return Err(ExecutionError::InvalidExpression {
			message: "APPROX_QUANTILE finalize over non-quantile state".to_string(),
		});
	};
	let encoded = quantile
		.sketch
		.lock()
		.map_err(|_| ExecutionError::Kernel {
			message: "APPROX_QUANTILE state lock poisoned".to_string(),
		})?
		.query_quantile(quantile.q)
		.map_err(|error| ExecutionError::Kernel {
			message: error.to_string(),
		})?;
	let Some(encoded) = encoded else {
		return Ok(None);
	};
	use nilket_primitives::schema::optimizer_facts::{
		decode_float32_optimizer_fact_scalar, decode_float64_optimizer_fact_scalar,
		decode_signed_optimizer_fact_scalar,
	};
	let value = match quantile.input_type {
		QuantileInputType::Int32 | QuantileInputType::Int64 => {
			decode_signed_optimizer_fact_scalar(&encoded).map(|value| value as f64)
		}
		QuantileInputType::Float32 => decode_float32_optimizer_fact_scalar(&encoded).map(f64::from),
		QuantileInputType::Float64 => decode_float64_optimizer_fact_scalar(&encoded),
	};
	value.map(Some).ok_or_else(|| ExecutionError::Kernel {
		message: "APPROX_QUANTILE result decode failed".to_string(),
	})
}

fn first_arg_type(call: &BoundAggregateCall) -> Result<&DataType, ExecutionError> {
	call.args
		.root_type(0)
		.ok_or_else(|| ExecutionError::InvalidExpression {
			message: format!("{:?} requires one argument", call.function),
		})
}

/// ADR 477: a group column's concrete type resolved **once per batch**, so key
/// extraction stops paying a twelve-branch `as_any().downcast_ref()` chain per row
/// (ADR 476 isolated that chain as grouping's remaining per-row cost). This is the
/// **single canonical** row → `GroupValue` conversion — the variant set, canonicalisation,
/// null contract, and error text all live here, and the test-only [`group_value`]
/// delegates to it so the two cannot drift. `GroupValue` ownership is deliberately
/// unchanged: a Utf8 key still owns its `String` (ADR 477 scope note).
pub(in crate::exec) enum GroupArrayReader<'a> {
	Boolean(&'a BooleanArray),
	Int32(&'a Int32Array),
	Int64(&'a Int64Array),
	Float32(&'a Float32Array),
	Float64(&'a Float64Array),
	Date32(&'a Date32Array),
	TimestampMillisecond(&'a TimestampMillisecondArray),
	TimestampMicrosecond(&'a TimestampMicrosecondArray),
	TimestampNanosecond(&'a TimestampNanosecondArray),
	Utf8(&'a StringArray),
	Decimal128(&'a Decimal128Array),
}

impl<'a> GroupArrayReader<'a> {
	pub(in crate::exec) fn value(&self, row: usize) -> GroupValue {
		let null = match self {
			Self::Boolean(array) => array.is_null(row),
			Self::Int32(array) => array.is_null(row),
			Self::Int64(array) => array.is_null(row),
			Self::Float32(array) => array.is_null(row),
			Self::Float64(array) => array.is_null(row),
			Self::Date32(array) => array.is_null(row),
			Self::TimestampMillisecond(array) => array.is_null(row),
			Self::TimestampMicrosecond(array) => array.is_null(row),
			Self::TimestampNanosecond(array) => array.is_null(row),
			Self::Utf8(array) => array.is_null(row),
			Self::Decimal128(array) => array.is_null(row),
		};
		if null {
			return GroupValue::Null;
		}
		match self {
			Self::Boolean(array) => GroupValue::Boolean(array.value(row)),
			Self::Int32(array) => GroupValue::Int32(array.value(row)),
			Self::Int64(array) => GroupValue::Int64(array.value(row)),
			Self::Float32(array) => GroupValue::Float32(canonical_group_f32_bits(array.value(row))),
			Self::Float64(array) => GroupValue::Float64(canonical_group_f64_bits(array.value(row))),
			Self::Date32(array) => GroupValue::Date32(array.value(row)),
			Self::TimestampMillisecond(array) => {
				GroupValue::Timestamp(TimeUnit::Millisecond, array.value(row))
			}
			Self::TimestampMicrosecond(array) => {
				GroupValue::Timestamp(TimeUnit::Microsecond, array.value(row))
			}
			Self::TimestampNanosecond(array) => {
				GroupValue::Timestamp(TimeUnit::Nanosecond, array.value(row))
			}
			Self::Utf8(array) => GroupValue::Utf8(array.value(row).to_string()),
			Self::Decimal128(array) => GroupValue::Decimal128(array.value(row)),
		}
	}

	/// ADR 609: `value` read in place, with the same null test and float canonicalization.
	pub(in crate::exec) fn value_ref(&self, row: usize) -> GroupKeyRef<'a> {
		let null = match self {
			Self::Boolean(array) => array.is_null(row),
			Self::Int32(array) => array.is_null(row),
			Self::Int64(array) => array.is_null(row),
			Self::Float32(array) => array.is_null(row),
			Self::Float64(array) => array.is_null(row),
			Self::Date32(array) => array.is_null(row),
			Self::TimestampMillisecond(array) => array.is_null(row),
			Self::TimestampMicrosecond(array) => array.is_null(row),
			Self::TimestampNanosecond(array) => array.is_null(row),
			Self::Utf8(array) => array.is_null(row),
			Self::Decimal128(array) => array.is_null(row),
		};
		if null {
			return GroupKeyRef::Null;
		}
		match self {
			Self::Boolean(array) => GroupKeyRef::Boolean(array.value(row)),
			Self::Int32(array) => GroupKeyRef::Int32(array.value(row)),
			Self::Int64(array) => GroupKeyRef::Int64(array.value(row)),
			Self::Float32(array) => {
				GroupKeyRef::Float32(canonical_group_f32_bits(array.value(row)))
			}
			Self::Float64(array) => {
				GroupKeyRef::Float64(canonical_group_f64_bits(array.value(row)))
			}
			Self::Date32(array) => GroupKeyRef::Date32(array.value(row)),
			Self::TimestampMillisecond(array) => {
				GroupKeyRef::Timestamp(TimeUnit::Millisecond, array.value(row))
			}
			Self::TimestampMicrosecond(array) => {
				GroupKeyRef::Timestamp(TimeUnit::Microsecond, array.value(row))
			}
			Self::TimestampNanosecond(array) => {
				GroupKeyRef::Timestamp(TimeUnit::Nanosecond, array.value(row))
			}
			Self::Utf8(array) => {
				let array: &'a StringArray = array;
				GroupKeyRef::Utf8(array.value(row))
			}
			Self::Decimal128(array) => GroupKeyRef::Decimal128(array.value(row)),
		}
	}
}

pub(in crate::exec) fn group_array_reader(
	array: &ArrayRef,
) -> Result<GroupArrayReader<'_>, ExecutionError> {
	let any = array.as_any();
	if let Some(array) = any.downcast_ref::<BooleanArray>() {
		return Ok(GroupArrayReader::Boolean(array));
	}
	if let Some(array) = any.downcast_ref::<Int32Array>() {
		return Ok(GroupArrayReader::Int32(array));
	}
	if let Some(array) = any.downcast_ref::<Int64Array>() {
		return Ok(GroupArrayReader::Int64(array));
	}
	if let Some(array) = any.downcast_ref::<Float32Array>() {
		return Ok(GroupArrayReader::Float32(array));
	}
	if let Some(array) = any.downcast_ref::<Float64Array>() {
		return Ok(GroupArrayReader::Float64(array));
	}
	if let Some(array) = any.downcast_ref::<Date32Array>() {
		return Ok(GroupArrayReader::Date32(array));
	}
	if let Some(array) = any.downcast_ref::<TimestampMillisecondArray>() {
		return Ok(GroupArrayReader::TimestampMillisecond(array));
	}
	if let Some(array) = any.downcast_ref::<TimestampMicrosecondArray>() {
		return Ok(GroupArrayReader::TimestampMicrosecond(array));
	}
	if let Some(array) = any.downcast_ref::<TimestampNanosecondArray>() {
		return Ok(GroupArrayReader::TimestampNanosecond(array));
	}
	if let Some(array) = any.downcast_ref::<StringArray>() {
		return Ok(GroupArrayReader::Utf8(array));
	}
	if let Some(array) = any.downcast_ref::<Decimal128Array>() {
		return Ok(GroupArrayReader::Decimal128(array));
	}
	Err(ExecutionError::InvalidExpression {
		message: format!("unsupported GROUP BY type: {:?}", array.data_type()),
	})
}

/// Test-only reference extractor. Production key extraction resolves the column type
/// once per batch through [`GroupArrayReader`] (ADR 477); this delegates to that same
/// canonical conversion so the two paths cannot drift, and it is gated to test builds
/// because no production caller remains after ADR 499's exchange bypass.
#[cfg(test)]
pub(in crate::exec) fn group_value(
	array: &ArrayRef,
	row: usize,
) -> Result<GroupValue, ExecutionError> {
	Ok(group_array_reader(array)?.value(row))
}

fn canonical_group_f32_bits(value: f32) -> u32 {
	if value == 0.0 {
		0.0f32.to_bits()
	} else if value.is_nan() {
		f32::NAN.to_bits()
	} else {
		value.to_bits()
	}
}

fn canonical_group_f64_bits(value: f64) -> u64 {
	if value == 0.0 {
		0.0f64.to_bits()
	} else if value.is_nan() {
		f64::NAN.to_bits()
	} else {
		value.to_bits()
	}
}

pub(in crate::exec) fn sum_state_for_data_type(data_type: &DataType) -> AggState {
	match data_type {
		DataType::Float32 | DataType::Float64 => AggState::SumFloat {
			total: 0.0,
			seen: false,
		},
		_ => AggState::SumInt {
			total: 0,
			seen: false,
		},
	}
}

pub(in crate::exec) fn min_state_for_data_type(
	data_type: &DataType,
) -> Result<AggState, ExecutionError> {
	match data_type {
		DataType::Int32 => Ok(AggState::MinInt32 { value: None }),
		DataType::Int64 => Ok(AggState::MinInt64 { value: None }),
		DataType::Float32 => Ok(AggState::MinFloat32 { value: None }),
		DataType::Float64 => Ok(AggState::MinFloat64 { value: None }),
		DataType::Decimal128(_, _) => Ok(AggState::MinDecimal128 { value: None }),
		_ => Err(ExecutionError::InvalidExpression {
			message: format!("MIN does not support input type {:?}", data_type),
		}),
	}
}

pub(in crate::exec) fn max_state_for_data_type(
	data_type: &DataType,
) -> Result<AggState, ExecutionError> {
	match data_type {
		DataType::Int32 => Ok(AggState::MaxInt32 { value: None }),
		DataType::Int64 => Ok(AggState::MaxInt64 { value: None }),
		DataType::Float32 => Ok(AggState::MaxFloat32 { value: None }),
		DataType::Float64 => Ok(AggState::MaxFloat64 { value: None }),
		DataType::Decimal128(_, _) => Ok(AggState::MaxDecimal128 { value: None }),
		_ => Err(ExecutionError::InvalidExpression {
			message: format!("MAX does not support input type {:?}", data_type),
		}),
	}
}

pub(in crate::exec) fn avg_state_for_data_type(
	data_type: &DataType,
) -> Result<AggState, ExecutionError> {
	match data_type {
		DataType::Float32 | DataType::Float64 => Ok(AggState::AvgFloat {
			total: 0.0,
			count: 0,
		}),
		DataType::Int8
		| DataType::Int16
		| DataType::Int32
		| DataType::Int64
		| DataType::UInt8
		| DataType::UInt16
		| DataType::UInt32
		| DataType::UInt64 => Ok(AggState::AvgInt { total: 0, count: 0 }),
		// ADR 268: AVG(Decimal) — raw i128 accumulator carrying the input scale for the rescale-and-divide
		// finalize. Validate through the same kernel rule used by bind/type derivation so an invalid
		// high-scale Decimal cannot form a Decimal state and later fall back to Float64 materialization.
		DataType::Decimal128(_, scale)
			if aggregate_kernel::stable_output_data_type(
				&AggregateFunction::Avg,
				Some(data_type),
			)
			.is_some() =>
		{
			Ok(AggState::AvgDecimal {
				total: 0,
				count: 0,
				input_scale: *scale,
			})
		}
		_ => Err(ExecutionError::InvalidExpression {
			message: format!("AVG does not support input type {:?}", data_type),
		}),
	}
}

pub(in crate::exec) fn add_sum_value(
	state: &mut AggState,
	value: NumericValue,
) -> Result<(), ExecutionError> {
	match (state, value) {
		(AggState::SumInt { total, seen }, NumericValue::Int(value)) => {
			*total = total
				.checked_add(value)
				.ok_or_else(|| ExecutionError::Kernel {
					message: "integer SUM overflow".to_string(),
				})?;
			*seen = true;
			Ok(())
		}
		(AggState::SumFloat { total, seen }, NumericValue::Float(value)) => {
			*total += value;
			*seen = true;
			Ok(())
		}
		(AggState::SumFloat { total, seen }, NumericValue::Int(value)) => {
			*total += value as f64;
			*seen = true;
			Ok(())
		}
		(AggState::SumInt { .. }, NumericValue::Float(_)) => {
			Err(ExecutionError::InvalidExpression {
				message: "floating SUM value reached integer accumulator".to_string(),
			})
		}
		(AggState::Count(_), _)
		| (AggState::MinInt32 { .. }, _)
		| (AggState::MinInt64 { .. }, _)
		| (AggState::MinFloat32 { .. }, _)
		| (AggState::MinFloat64 { .. }, _)
		| (AggState::MinDecimal128 { .. }, _)
		| (AggState::MaxInt32 { .. }, _)
		| (AggState::MaxInt64 { .. }, _)
		| (AggState::MaxFloat32 { .. }, _)
		| (AggState::MaxFloat64 { .. }, _)
		| (AggState::MaxDecimal128 { .. }, _)
		| (AggState::AvgInt { .. }, _)
		| (AggState::AvgFloat { .. }, _)
		| (AggState::AvgDecimal { .. }, _)
		| (AggState::Spread { .. }, _)
		| (AggState::StringAgg(_), _)
		| (AggState::ScalarSubqueryValue { .. }, _)
		| (AggState::Quantile(_), _) => Err(ExecutionError::InvalidExpression {
			message: "SUM value reached non-SUM accumulator".to_string(),
		}),
	}
}

pub(in crate::exec) fn add_avg_value(
	state: &mut AggState,
	value: NumericValue,
) -> Result<(), ExecutionError> {
	match (state, value) {
		(AggState::AvgInt { total, count }, NumericValue::Int(value)) => {
			*total = total
				.checked_add(value)
				.ok_or_else(|| ExecutionError::Kernel {
					message: "integer AVG overflow".to_string(),
				})?;
			*count = count.checked_add(1).ok_or_else(|| ExecutionError::Kernel {
				message: "AVG count overflow".to_string(),
			})?;
			Ok(())
		}
		(AggState::AvgFloat { total, count }, NumericValue::Float(value)) => {
			*total += value;
			*count = count.checked_add(1).ok_or_else(|| ExecutionError::Kernel {
				message: "AVG count overflow".to_string(),
			})?;
			Ok(())
		}
		(AggState::AvgFloat { total, count }, NumericValue::Int(value)) => {
			*total += value as f64;
			*count = count.checked_add(1).ok_or_else(|| ExecutionError::Kernel {
				message: "AVG count overflow".to_string(),
			})?;
			Ok(())
		}
		(AggState::AvgInt { .. }, NumericValue::Float(_)) => {
			Err(ExecutionError::InvalidExpression {
				message: "floating AVG value reached integer accumulator".to_string(),
			})
		}
		// ADR 268: a Decimal value enters the i128 accumulator as its raw unscaled integer.
		(AggState::AvgDecimal { total, count, .. }, NumericValue::Int(value)) => {
			*total = total
				.checked_add(value)
				.ok_or_else(|| ExecutionError::Kernel {
					message: "decimal AVG overflow".to_string(),
				})?;
			*count = count.checked_add(1).ok_or_else(|| ExecutionError::Kernel {
				message: "AVG count overflow".to_string(),
			})?;
			Ok(())
		}
		(AggState::AvgDecimal { .. }, NumericValue::Float(_)) => {
			Err(ExecutionError::InvalidExpression {
				message: "floating AVG value reached decimal accumulator".to_string(),
			})
		}
		(AggState::Count(_), _)
		| (AggState::SumInt { .. }, _)
		| (AggState::SumFloat { .. }, _)
		| (AggState::MinInt32 { .. }, _)
		| (AggState::MinInt64 { .. }, _)
		| (AggState::MinFloat32 { .. }, _)
		| (AggState::MinFloat64 { .. }, _)
		| (AggState::MinDecimal128 { .. }, _)
		| (AggState::MaxInt32 { .. }, _)
		| (AggState::MaxInt64 { .. }, _)
		| (AggState::MaxFloat32 { .. }, _)
		| (AggState::MaxFloat64 { .. }, _)
		| (AggState::MaxDecimal128 { .. }, _)
		| (AggState::Spread { .. }, _)
		| (AggState::StringAgg(_), _)
		| (AggState::ScalarSubqueryValue { .. }, _)
		| (AggState::Quantile(_), _) => Err(ExecutionError::InvalidExpression {
			message: "AVG value reached non-AVG accumulator".to_string(),
		}),
	}
}

// ADR 022 pins sticky-NaN and IEEE totalOrder signed-zero semantics
// for Float MIN/MAX instead of Rust's one-sided f32/f64 min/max helpers.
#[inline]
fn f32_min_sticky_total(current: f32, candidate: f32) -> f32 {
	if current.is_nan() || candidate.is_nan() {
		return f32::NAN;
	}
	match current.total_cmp(&candidate) {
		std::cmp::Ordering::Greater => candidate,
		_ => current,
	}
}

#[inline]
fn f32_max_sticky_total(current: f32, candidate: f32) -> f32 {
	if current.is_nan() || candidate.is_nan() {
		return f32::NAN;
	}
	match current.total_cmp(&candidate) {
		std::cmp::Ordering::Less => candidate,
		_ => current,
	}
}

#[inline]
fn f64_min_sticky_total(current: f64, candidate: f64) -> f64 {
	if current.is_nan() || candidate.is_nan() {
		return f64::NAN;
	}
	match current.total_cmp(&candidate) {
		std::cmp::Ordering::Greater => candidate,
		_ => current,
	}
}

#[inline]
fn f64_max_sticky_total(current: f64, candidate: f64) -> f64 {
	if current.is_nan() || candidate.is_nan() {
		return f64::NAN;
	}
	match current.total_cmp(&candidate) {
		std::cmp::Ordering::Less => candidate,
		_ => current,
	}
}

pub(in crate::exec) fn update_min_state(
	state: &mut AggState,
	array: &ArrayRef,
	row: usize,
) -> Result<(), ExecutionError> {
	if array.is_null(row) {
		return Ok(());
	}
	match state {
		AggState::MinInt32 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Int32Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MIN(Int32) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| current.min(candidate)));
			Ok(())
		}
		AggState::MinInt64 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Int64Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MIN(Int64) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| current.min(candidate)));
			Ok(())
		}
		AggState::MinFloat32 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Float32Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MIN(Float32) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| {
				f32_min_sticky_total(current, candidate)
			}));
			Ok(())
		}
		AggState::MinFloat64 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Float64Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MIN(Float64) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| {
				f64_min_sticky_total(current, candidate)
			}));
			Ok(())
		}
		AggState::MinDecimal128 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Decimal128Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MIN(Decimal128) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| current.min(candidate)));
			Ok(())
		}
		_ => Err(ExecutionError::InvalidExpression {
			message: "MIN value reached non-MIN accumulator".to_string(),
		}),
	}
}

pub(in crate::exec) fn update_max_state(
	state: &mut AggState,
	array: &ArrayRef,
	row: usize,
) -> Result<(), ExecutionError> {
	if array.is_null(row) {
		return Ok(());
	}
	match state {
		AggState::MaxInt32 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Int32Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MAX(Int32) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| current.max(candidate)));
			Ok(())
		}
		AggState::MaxInt64 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Int64Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MAX(Int64) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| current.max(candidate)));
			Ok(())
		}
		AggState::MaxFloat32 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Float32Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MAX(Float32) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| {
				f32_max_sticky_total(current, candidate)
			}));
			Ok(())
		}
		AggState::MaxFloat64 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Float64Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MAX(Float64) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| {
				f64_max_sticky_total(current, candidate)
			}));
			Ok(())
		}
		AggState::MaxDecimal128 { value } => {
			let candidate = array
				.as_any()
				.downcast_ref::<Decimal128Array>()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "MAX(Decimal128) array type mismatch".to_string(),
				})?
				.value(row);
			*value = Some(value.map_or(candidate, |current| current.max(candidate)));
			Ok(())
		}
		_ => Err(ExecutionError::InvalidExpression {
			message: "MAX value reached non-MAX accumulator".to_string(),
		}),
	}
}

/// One fixed-width allocation moves into Arrow. The first NULL adds one
/// one-bit-per-row bitmap. Neither buffer is copied or resized during publication.
enum WindowValues {
	Int32(Vec<i32>),
	Int64(Vec<i64>),
	Float32(Vec<f32>),
	Float64(Vec<f64>),
	Decimal128(Vec<i128>),
}

pub(super) struct WindowBuilder<'a> {
	values: WindowValues,
	validity: Option<Vec<u8>>,
	charge: local::memory::Charge,
	rows: usize,
	output_type: &'a DataType,
	cancel: Option<&'a local::LocalCancel>,
}

pub(super) fn window_buffer<T>(
	memory: Memory<'_>,
	count: usize,
	site: &'static str,
) -> Result<(Vec<T>, local::memory::Charge), ExecutionError> {
	let mut charge = memory.reserve::<T>(count, site)?;
	let mut data = Vec::<T>::new();
	data.try_reserve_exact(count)
		.map_err(|error| ExecutionError::Kernel {
			message: error.to_string(),
		})?;
	if data.capacity() != count {
		// A Vec's actual allocation fits in isize::MAX bytes.
		charge.resize(data.capacity() * std::mem::size_of::<T>(), site)?;
	}
	Ok((data, charge))
}

/// Start all rows valid. IPC includes the final byte, so clear unused bits.
pub(super) fn window_validity(
	memory: Memory<'_>,
	rows: usize,
	charge: &mut local::memory::Charge,
	site: &'static str,
) -> Result<Vec<u8>, ExecutionError> {
	let (mut bits, held) = window_buffer(memory, rows.div_ceil(8), site)?;
	bits.resize(rows.div_ceil(8), u8::MAX);
	let tail = rows % 8;
	if tail != 0 {
		bits[rows / 8] = (1u8 << tail) - 1;
	}
	charge.merge(held);
	Ok(bits)
}

impl<'a> WindowBuilder<'a> {
	pub(super) fn new(
		rows: usize,
		output_type: &'a DataType,
		cancel: Option<&'a local::LocalCancel>,
	) -> Result<Self, ExecutionError> {
		let owner = local::ledger(cancel);
		let memory = Memory(owner.as_ref());
		fn allocate<T>(
			memory: Memory<'_>,
			rows: usize,
			wrap: fn(Vec<T>) -> WindowValues,
		) -> Result<(WindowValues, local::memory::Charge), ExecutionError> {
			let (v, charge) = window_buffer(memory, rows, "window values")?;
			Ok((wrap(v), charge))
		}
		let (values, charge) = match output_type {
			DataType::Int32 => allocate(memory, rows, WindowValues::Int32)?,
			DataType::Int64 => allocate(memory, rows, WindowValues::Int64)?,
			DataType::Float32 => allocate(memory, rows, WindowValues::Float32)?,
			DataType::Float64 => allocate(memory, rows, WindowValues::Float64)?,
			DataType::Decimal128(..) => allocate(memory, rows, WindowValues::Decimal128)?,
			other => {
				return Err(ExecutionError::InvalidExpression {
					message: format!("unsupported window aggregate output {other:?}"),
				});
			}
		};
		Ok(Self {
			values,
			validity: None,
			charge,
			rows,
			output_type,
			cancel,
		})
	}

	pub(super) fn append(
		&mut self,
		function: &AggregateFunction,
		state: Option<&AggState>,
		count: i64,
		mut repeat: usize,
	) -> Result<(), ExecutionError> {
		let value = match function {
			AggregateFunction::CountAll | AggregateFunction::Count => {
				ScalarValue::Int64(Some(count))
			}
			AggregateFunction::Sum => {
				sum_state_scalar(state.expect("sum window state"), self.output_type)?
			}
			AggregateFunction::Avg => {
				avg_state_scalar(state.expect("avg window state"), self.output_type)?
			}
			AggregateFunction::Min | AggregateFunction::Max => {
				min_max_state_scalar(state.expect("min/max window state"), self.output_type)?
			}
			AggregateFunction::LinearRegress
			| AggregateFunction::ApproxQuantile(_)
			| AggregateFunction::VarPop
			| AggregateFunction::VarSamp
			| AggregateFunction::StddevPop
			| AggregateFunction::StddevSamp
			| AggregateFunction::StringAgg(_)
			| AggregateFunction::ScalarSubqueryValue => return Err(non_window_aggregate_error(function)),
		};
		while repeat != 0 {
			let n = repeat.min(local::CHECK_INTERVAL);
			let (end, is_null) = match (&mut self.values, &value) {
				(WindowValues::Int32(v), ScalarValue::Int32(x)) => repeat_value(v, *x, n),
				(WindowValues::Int64(v), ScalarValue::Int64(x)) => repeat_value(v, *x, n),
				(WindowValues::Float32(v), ScalarValue::Float32(x)) => repeat_value(v, *x, n),
				(WindowValues::Float64(v), ScalarValue::Float64(x)) => repeat_value(v, *x, n),
				(WindowValues::Decimal128(v), ScalarValue::Decimal128 { value, .. }) => {
					repeat_value(v, *value, n)
				}
				_ => {
					return Err(ExecutionError::InvalidExpression {
						message: format!(
							"unexpected window result {value:?} for {:?}",
							self.output_type
						),
					});
				}
			};
			if is_null {
				if self.validity.is_none() {
					let owner = local::ledger(self.cancel);
					self.validity = Some(window_validity(
						Memory(owner.as_ref()),
						self.rows,
						&mut self.charge,
						"window validity",
					)?);
				}
				let bits = self.validity.as_mut().expect("nullable window");
				for row in end - n..end {
					bits[row / 8] &= !(1 << (row % 8));
				}
			}
			#[cfg(test)]
			adr0779::after_append(n);
			repeat -= n;
			if repeat != 0 {
				local::check(self.cancel)?;
			}
		}
		Ok(())
	}

	pub(super) fn finish(self) -> Result<WindowAggregate, ExecutionError> {
		use arrow::buffer::{BooleanBuffer, NullBuffer};
		let nulls = self
			.validity
			.map(|bits| NullBuffer::new(BooleanBuffer::new(bits.into(), 0, self.rows)));
		let array: ArrayRef = match self.values {
			WindowValues::Int32(v) => Arc::new(Int32Array::new(v.into(), nulls)),
			WindowValues::Int64(v) => Arc::new(Int64Array::new(v.into(), nulls)),
			WindowValues::Float32(v) => Arc::new(Float32Array::new(v.into(), nulls)),
			WindowValues::Float64(v) => Arc::new(Float64Array::new(v.into(), nulls)),
			WindowValues::Decimal128(v) => {
				let DataType::Decimal128(p, s) = self.output_type else {
					unreachable!()
				};
				Arc::new(
					Decimal128Array::new(v.into(), nulls)
						.with_precision_and_scale(*p, *s)
						.map_err(|error| ExecutionError::Kernel {
							message: error.to_string(),
						})?,
				)
			}
		};
		Ok(WindowColumn {
			array,
			held: self.charge,
		})
	}
}

fn repeat_value<T: Copy + Default>(
	values: &mut Vec<T>,
	value: Option<T>,
	n: usize,
) -> (usize, bool) {
	let end = values.len() + n;
	debug_assert!(end <= values.capacity());
	values.resize(end, value.unwrap_or_default());
	(end, value.is_none())
}

pub(in crate::exec) fn min_max_state_array(
	state: &AggState,
	output_type: &DataType,
) -> Result<ArrayRef, ExecutionError> {
	expr::literal_array(&min_max_state_scalar(state, output_type)?, 1)
}

fn min_max_state_scalar(
	state: &AggState,
	output_type: &DataType,
) -> Result<ScalarValue, ExecutionError> {
	match (state, output_type) {
		(AggState::MinInt32 { value }, DataType::Int32)
		| (AggState::MaxInt32 { value }, DataType::Int32) => Ok(ScalarValue::Int32(*value)),
		(AggState::MinInt64 { value }, DataType::Int64)
		| (AggState::MaxInt64 { value }, DataType::Int64) => Ok(ScalarValue::Int64(*value)),
		(AggState::MinFloat32 { value }, DataType::Float32)
		| (AggState::MaxFloat32 { value }, DataType::Float32) => Ok(ScalarValue::Float32(*value)),
		(AggState::MinFloat64 { value }, DataType::Float64)
		| (AggState::MaxFloat64 { value }, DataType::Float64) => Ok(ScalarValue::Float64(*value)),
		(
			AggState::MinDecimal128 { value } | AggState::MaxDecimal128 { value },
			DataType::Decimal128(precision, scale),
		) => Ok(ScalarValue::Decimal128 {
			value: *value,
			precision: *precision,
			scale: *scale,
		}),
		(other, data_type) => Err(ExecutionError::InvalidExpression {
			message: format!("cannot materialize {other:?} as MIN/MAX output {data_type:?}"),
		}),
	}
}

pub(in crate::exec) fn sum_state_array(
	state: &AggState,
	data_type: &DataType,
) -> Result<ArrayRef, ExecutionError> {
	expr::literal_array(&sum_state_scalar(state, data_type)?, 1)
}

fn sum_state_scalar(state: &AggState, data_type: &DataType) -> Result<ScalarValue, ExecutionError> {
	match (state, data_type) {
		(AggState::SumInt { total, seen }, DataType::Int64) => {
			let value = if *seen {
				Some(i64::try_from(*total).map_err(|_| ExecutionError::Kernel {
					message: "integer SUM result does not fit Int64".to_string(),
				})?)
			} else {
				None
			};
			Ok(ScalarValue::Int64(value))
		}
		(AggState::SumFloat { total, seen }, DataType::Float64) => {
			Ok(ScalarValue::Float64(seen.then_some(*total)))
		}
		(AggState::SumInt { total, seen }, DataType::Float64) => {
			Ok(ScalarValue::Float64(seen.then_some(*total as f64)))
		}
		// ADR 263: SUM(Decimal128) finalizes the i128 accumulator back to the column's (precision,
		// scale) (scalar global aggregate, no GROUP BY).
		(AggState::SumInt { total, seen }, DataType::Decimal128(precision, scale)) => {
			Ok(ScalarValue::Decimal128 {
				value: seen.then_some(*total),
				precision: *precision,
				scale: *scale,
			})
		}
		(other, data_type) => Err(ExecutionError::InvalidExpression {
			message: format!("cannot materialize {other:?} as SUM output {data_type:?}"),
		}),
	}
}

// The caller keeps the reservation until the completed Arrow array is
// admitted. A moved buffer instead transfers its reservation to the array.
trait StageColumn: ExactSizeIterator + Sized {
	fn stage(self, held: &mut local::memory::Charge) -> Result<Vec<Self::Item>, ExecutionError> {
		if !held.active() {
			return Ok(self.collect());
		}
		self.map(Ok).try_stage(held)
	}
	fn try_stage<T>(self, held: &mut local::memory::Charge) -> Result<Vec<T>, ExecutionError>
	where
		Self: Iterator<Item = Result<T, ExecutionError>>,
	{
		if !held.active() {
			return self.collect();
		}
		let (mut data, next) = window_buffer::<T>(held.memory(), self.len(), "aggregate staging")?;
		for v in self {
			data.push(v?);
		}
		held.merge(next);
		Ok(data)
	}
}
impl<I: ExactSizeIterator> StageColumn for I {}

fn sum_column_from_groups(
	groups: &[BoundGroupedAggregateEntry<'_>],
	agg_idx: usize,
	data_type: &DataType,
	staging: &mut local::memory::Charge,
) -> Result<ArrayRef, ExecutionError> {
	match data_type {
		DataType::Int64 => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::SumInt { total, seen } => {
						if seen {
							Ok::<Option<i64>, ExecutionError>(Some(i64::try_from(total).map_err(
								|_| ExecutionError::Kernel {
									message: "integer SUM result does not fit Int64".to_string(),
								},
							)?))
						} else {
							Ok(None)
						}
					}
					AggState::SumFloat { .. }
					| AggState::Count(_)
					| AggState::MinInt32 { .. }
					| AggState::MinInt64 { .. }
					| AggState::MinFloat32 { .. }
					| AggState::MinFloat64 { .. }
					| AggState::MinDecimal128 { .. }
					| AggState::MaxInt32 { .. }
					| AggState::MaxInt64 { .. }
					| AggState::MaxFloat32 { .. }
					| AggState::MaxFloat64 { .. }
					| AggState::MaxDecimal128 { .. }
					| AggState::AvgInt { .. }
					| AggState::AvgFloat { .. }
					| AggState::AvgDecimal { .. }
					| AggState::Quantile(_)
					| AggState::Spread { .. }
					| AggState::StringAgg(_)
					| AggState::ScalarSubqueryValue { .. } => Ok(None),
				})
				.try_stage(staging)?;
			Ok(Arc::new(Int64Array::from(values)) as ArrayRef)
		}
		DataType::Float64 => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::SumFloat { total, seen } => seen.then_some(total),
					AggState::SumInt { total, seen } => seen.then_some(total as f64),
					AggState::Count(_)
					| AggState::MinInt32 { .. }
					| AggState::MinInt64 { .. }
					| AggState::MinFloat32 { .. }
					| AggState::MinFloat64 { .. }
					| AggState::MinDecimal128 { .. }
					| AggState::MaxInt32 { .. }
					| AggState::MaxInt64 { .. }
					| AggState::MaxFloat32 { .. }
					| AggState::MaxFloat64 { .. }
					| AggState::MaxDecimal128 { .. }
					| AggState::AvgInt { .. }
					| AggState::AvgFloat { .. }
					| AggState::AvgDecimal { .. }
					| AggState::Quantile(_)
					| AggState::Spread { .. }
					| AggState::StringAgg(_)
					| AggState::ScalarSubqueryValue { .. } => None,
				})
				.stage(staging)?;
			Ok(Arc::new(Float64Array::from(values)) as ArrayRef)
		}
		// ADR 263: grouped SUM(Decimal128) mirrors the global finalize — the per-group i128 `SumInt`
		// accumulator carries the raw running sum at the column's shared scale. Keeps bind and execute
		// in lockstep (the SUM-Decimal domain accepts Decimal128 at bind, so execute must too).
		DataType::Decimal128(precision, scale) => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::SumInt { total, seen } => seen.then_some(total),
					AggState::SumFloat { .. }
					| AggState::Count(_)
					| AggState::MinInt32 { .. }
					| AggState::MinInt64 { .. }
					| AggState::MinFloat32 { .. }
					| AggState::MinFloat64 { .. }
					| AggState::MinDecimal128 { .. }
					| AggState::MaxInt32 { .. }
					| AggState::MaxInt64 { .. }
					| AggState::MaxFloat32 { .. }
					| AggState::MaxFloat64 { .. }
					| AggState::MaxDecimal128 { .. }
					| AggState::AvgInt { .. }
					| AggState::AvgFloat { .. }
					| AggState::AvgDecimal { .. }
					| AggState::Quantile(_)
					| AggState::Spread { .. }
					| AggState::StringAgg(_)
					| AggState::ScalarSubqueryValue { .. } => None,
				})
				.stage(staging)?;
			Ok(Arc::new(
				Decimal128Array::from(values)
					.with_precision_and_scale(*precision, *scale)
					.map_err(|error| ExecutionError::Kernel {
						message: error.to_string(),
					})?,
			) as ArrayRef)
		}
		_ => Err(ExecutionError::InvalidExpression {
			message: format!("unsupported SUM output type: {data_type:?}"),
		}),
	}
}

fn min_max_column_from_groups(
	groups: &[BoundGroupedAggregateEntry<'_>],
	agg_idx: usize,
	output_type: &DataType,
	staging: &mut local::memory::Charge,
) -> Result<ArrayRef, ExecutionError> {
	match output_type {
		DataType::Int32 => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::MinInt32 { value } | AggState::MaxInt32 { value } => value,
					_ => None,
				})
				.stage(staging)?;
			Ok(Arc::new(Int32Array::from(values)) as ArrayRef)
		}
		DataType::Int64 => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::MinInt64 { value } | AggState::MaxInt64 { value } => value,
					_ => None,
				})
				.stage(staging)?;
			Ok(Arc::new(Int64Array::from(values)) as ArrayRef)
		}
		DataType::Float32 => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::MinFloat32 { value } | AggState::MaxFloat32 { value } => value,
					_ => None,
				})
				.stage(staging)?;
			Ok(Arc::new(Float32Array::from(values)) as ArrayRef)
		}
		DataType::Float64 => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::MinFloat64 { value } | AggState::MaxFloat64 { value } => value,
					_ => None,
				})
				.stage(staging)?;
			Ok(Arc::new(Float64Array::from(values)) as ArrayRef)
		}
		DataType::Decimal128(precision, scale) => {
			let values = groups
				.iter()
				.map(|entry| match entry.states[agg_idx] {
					AggState::MinDecimal128 { value } | AggState::MaxDecimal128 { value } => value,
					_ => None,
				})
				.stage(staging)?;
			Ok(Arc::new(
				Decimal128Array::from(values)
					.with_precision_and_scale(*precision, *scale)
					.map_err(|error| ExecutionError::Kernel {
						message: error.to_string(),
					})?,
			) as ArrayRef)
		}
		_ => Err(ExecutionError::InvalidExpression {
			message: format!("unsupported MIN/MAX output type: {output_type:?}"),
		}),
	}
}

fn avg_finalize(state: &AggState) -> Result<Option<f64>, ExecutionError> {
	match state {
		AggState::AvgInt { total, count } => {
			Ok((*count != 0).then_some(*total as f64 / *count as f64))
		}
		AggState::AvgFloat { total, count } => Ok((*count != 0).then_some(*total / *count as f64)),
		_ => Err(ExecutionError::InvalidExpression {
			message: "AVG finalize over non-AVG state".to_string(),
		}),
	}
}

// ADR 268: finalize AVG(Decimal). Rescale the i128 sum from the input scale to the widened output scale,
// then divide by the count rounding **half away from zero**, all in checked integer arithmetic. Returns the
// raw unscaled i128 (the caller stamps `(out_precision, out_scale)` onto the Decimal128 array).
pub(in crate::exec) fn avg_decimal_finalize(
	state: &AggState,
	out_precision: u8,
	out_scale: i8,
) -> Result<Option<i128>, ExecutionError> {
	let AggState::AvgDecimal {
		total,
		count,
		input_scale,
	} = state
	else {
		return Err(ExecutionError::InvalidExpression {
			message: "decimal AVG finalize over non-decimal-AVG state".to_string(),
		});
	};
	if *count == 0 {
		return Ok(None);
	}
	let scale_delta = i32::from(out_scale) - i32::from(*input_scale);
	if scale_delta < 0 {
		return Err(ExecutionError::Kernel {
			message: "AVG decimal output scale is below input scale".to_string(),
		});
	}
	let scale_overflow = || ExecutionError::Kernel {
		message: "AVG decimal scale overflow".to_string(),
	};
	let multiplier = 10_i128
		.checked_pow(scale_delta as u32)
		.ok_or_else(scale_overflow)?;
	let scaled = total.checked_mul(multiplier).ok_or_else(scale_overflow)?;
	let count = i128::from(*count);
	let mut quotient = scaled / count;
	let remainder = scaled % count;
	// Half away from zero: round up when twice the magnitude of the remainder reaches the divisor.
	if remainder.unsigned_abs() * 2 >= count.unsigned_abs() {
		quotient = quotient
			.checked_add(scaled.signum())
			.ok_or_else(|| ExecutionError::Kernel {
				message: "AVG decimal rounding overflow".to_string(),
			})?;
	}
	if !decimal_fits_precision(quotient, out_precision) {
		return Err(ExecutionError::Kernel {
			message: "AVG decimal result does not fit output precision".to_string(),
		});
	}
	Ok(Some(quotient))
}

pub(in crate::exec) fn avg_state_array(
	state: &AggState,
	output_type: &DataType,
) -> Result<ArrayRef, ExecutionError> {
	expr::literal_array(&avg_state_scalar(state, output_type)?, 1)
}

fn avg_state_scalar(
	state: &AggState,
	output_type: &DataType,
) -> Result<ScalarValue, ExecutionError> {
	match output_type {
		DataType::Decimal128(precision, scale) => {
			let value = avg_decimal_finalize(state, *precision, *scale)?;
			Ok(ScalarValue::Decimal128 {
				value,
				precision: *precision,
				scale: *scale,
			})
		}
		_ => Ok(ScalarValue::Float64(avg_finalize(state)?)),
	}
}

fn avg_column_from_groups(
	groups: &[BoundGroupedAggregateEntry<'_>],
	agg_idx: usize,
	output_type: &DataType,
	staging: &mut local::memory::Charge,
) -> Result<ArrayRef, ExecutionError> {
	match output_type {
		DataType::Decimal128(precision, scale) => {
			let values = groups
				.iter()
				.map(|entry| avg_decimal_finalize(&entry.states[agg_idx], *precision, *scale))
				.try_stage(staging)?;
			Ok(Arc::new(
				Decimal128Array::from(values)
					.with_precision_and_scale(*precision, *scale)
					.map_err(|error| ExecutionError::Kernel {
						message: error.to_string(),
					})?,
			) as ArrayRef)
		}
		_ => {
			let values = groups
				.iter()
				.map(|entry| avg_finalize(&entry.states[agg_idx]))
				.try_stage(staging)?;
			Ok(Arc::new(Float64Array::from(values)) as ArrayRef)
		}
	}
}

#[cfg(test)]
pub(in crate::exec) fn aggregate_state_keyword(function: &AggregateFunction) -> &'static str {
	aggregate_kernel::stable_spec_for_function(function).sql_name
}

#[cfg(test)]
pub(in crate::exec) fn aggregate_state_output_name(function: &AggregateFunction) -> &'static str {
	aggregate_kernel::stable_spec_for_function(function).output_name
}

/// ADR 475: the array's concrete type resolved **once**, so accumulation loops stop
/// paying an eleven-branch `as_any().downcast_ref()` chain per row (ADR 474 named
/// that chain as the owner of the m02 gap). The type set, conversions, and error
/// text mirror [`numeric_value`] exactly — the two resolve through this one place
/// so they cannot drift.
pub(in crate::exec) enum NumericArrayReader<'a> {
	Int8(&'a Int8Array),
	Int16(&'a Int16Array),
	Int32(&'a Int32Array),
	Int64(&'a Int64Array),
	UInt8(&'a UInt8Array),
	UInt16(&'a UInt16Array),
	UInt32(&'a UInt32Array),
	UInt64(&'a UInt64Array),
	Float32(&'a Float32Array),
	Float64(&'a Float64Array),
	/// ADR 263: raw (unscaled) integer into the accumulator; SUM finalize
	/// re-applies the column's (precision, scale).
	Decimal128(&'a Decimal128Array),
}

impl NumericArrayReader<'_> {
	/// The value at `row`, or `None` when the slot is null — the same
	/// null contract [`numeric_value`] has always had.
	pub(in crate::exec) fn value(&self, row: usize) -> Option<NumericValue> {
		let null = match self {
			Self::Int8(array) => array.is_null(row),
			Self::Int16(array) => array.is_null(row),
			Self::Int32(array) => array.is_null(row),
			Self::Int64(array) => array.is_null(row),
			Self::UInt8(array) => array.is_null(row),
			Self::UInt16(array) => array.is_null(row),
			Self::UInt32(array) => array.is_null(row),
			Self::UInt64(array) => array.is_null(row),
			Self::Float32(array) => array.is_null(row),
			Self::Float64(array) => array.is_null(row),
			Self::Decimal128(array) => array.is_null(row),
		};
		if null {
			return None;
		}
		Some(match self {
			Self::Int8(array) => NumericValue::Int(array.value(row) as i128),
			Self::Int16(array) => NumericValue::Int(array.value(row) as i128),
			Self::Int32(array) => NumericValue::Int(array.value(row) as i128),
			Self::Int64(array) => NumericValue::Int(array.value(row) as i128),
			Self::UInt8(array) => NumericValue::Int(array.value(row) as i128),
			Self::UInt16(array) => NumericValue::Int(array.value(row) as i128),
			Self::UInt32(array) => NumericValue::Int(array.value(row) as i128),
			Self::UInt64(array) => NumericValue::Int(array.value(row) as i128),
			Self::Float32(array) => NumericValue::Float(array.value(row) as f64),
			Self::Float64(array) => NumericValue::Float(array.value(row)),
			Self::Decimal128(array) => NumericValue::Int(array.value(row)),
		})
	}
}

pub(in crate::exec) fn numeric_array_reader(
	array: &ArrayRef,
) -> Result<NumericArrayReader<'_>, ExecutionError> {
	let any = array.as_any();
	if let Some(array) = any.downcast_ref::<Int8Array>() {
		return Ok(NumericArrayReader::Int8(array));
	}
	if let Some(array) = any.downcast_ref::<Int16Array>() {
		return Ok(NumericArrayReader::Int16(array));
	}
	if let Some(array) = any.downcast_ref::<Int32Array>() {
		return Ok(NumericArrayReader::Int32(array));
	}
	if let Some(array) = any.downcast_ref::<Int64Array>() {
		return Ok(NumericArrayReader::Int64(array));
	}
	if let Some(array) = any.downcast_ref::<UInt8Array>() {
		return Ok(NumericArrayReader::UInt8(array));
	}
	if let Some(array) = any.downcast_ref::<UInt16Array>() {
		return Ok(NumericArrayReader::UInt16(array));
	}
	if let Some(array) = any.downcast_ref::<UInt32Array>() {
		return Ok(NumericArrayReader::UInt32(array));
	}
	if let Some(array) = any.downcast_ref::<UInt64Array>() {
		return Ok(NumericArrayReader::UInt64(array));
	}
	if let Some(array) = any.downcast_ref::<Float32Array>() {
		return Ok(NumericArrayReader::Float32(array));
	}
	if let Some(array) = any.downcast_ref::<Float64Array>() {
		return Ok(NumericArrayReader::Float64(array));
	}
	if let Some(array) = any.downcast_ref::<Decimal128Array>() {
		return Ok(NumericArrayReader::Decimal128(array));
	}
	Err(ExecutionError::InvalidExpression {
		message: format!(
			"aggregate expects numeric input, got {:?}",
			array.data_type()
		),
	})
}

pub(in crate::exec) fn numeric_value(
	array: &ArrayRef,
	row: usize,
) -> Result<Option<NumericValue>, ExecutionError> {
	if array.is_null(row) {
		return Ok(None);
	}
	if let Some(array) = array.as_any().downcast_ref::<Int8Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<Int16Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<Int32Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<Int64Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<UInt8Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<UInt16Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<UInt32Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<UInt64Array>() {
		return Ok(Some(NumericValue::Int(array.value(row) as i128)));
	}
	if let Some(array) = array.as_any().downcast_ref::<Float32Array>() {
		return Ok(Some(NumericValue::Float(array.value(row) as f64)));
	}
	if let Some(array) = array.as_any().downcast_ref::<Float64Array>() {
		return Ok(Some(NumericValue::Float(array.value(row))));
	}
	// ADR 263: a Decimal128 value enters the i128 accumulator as its raw (unscaled) integer; the
	// SUM finalize re-applies the column's (precision, scale). (SUM over Decimal.)
	if let Some(array) = array.as_any().downcast_ref::<Decimal128Array>() {
		return Ok(Some(NumericValue::Int(array.value(row))));
	}
	Err(ExecutionError::InvalidExpression {
		message: format!(
			"aggregate expects numeric input, got {:?}",
			array.data_type()
		),
	})
}

pub(in crate::exec) fn group_column(
	keys: &[impl AsRef<[GroupValue]>],
	idx: usize,
	data_type: &arrow::datatypes::DataType,
	staging: &mut local::memory::Charge,
) -> Result<ArrayRef, ExecutionError> {
	match data_type {
		arrow::datatypes::DataType::Boolean => Ok(Arc::new(BooleanArray::from(
			keys.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Boolean(value) => Ok(Some(*value)),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?,
		))),
		arrow::datatypes::DataType::Int32 => Ok(Arc::new(Int32Array::from(
			keys.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Int32(value) => Ok(Some(*value)),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?,
		))),
		arrow::datatypes::DataType::Int64 => Ok(Arc::new(Int64Array::from(
			keys.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Int64(value) => Ok(Some(*value)),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?,
		))),
		arrow::datatypes::DataType::Float32 => Ok(Arc::new(Float32Array::from(
			keys.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Float32(value) => Ok(Some(f32::from_bits(*value))),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?,
		))),
		arrow::datatypes::DataType::Float64 => Ok(Arc::new(Float64Array::from(
			keys.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Float64(value) => Ok(Some(f64::from_bits(*value))),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?,
		))),
		arrow::datatypes::DataType::Date32 => Ok(Arc::new(Date32Array::from(
			keys.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Date32(value) => Ok(Some(*value)),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?,
		))),
		arrow::datatypes::DataType::Timestamp(TimeUnit::Millisecond, Some(timezone))
			if timezone.as_ref() == "UTC" =>
		{
			Ok(Arc::new(
				TimestampMillisecondArray::from(
					keys.iter()
						.map(|key| match &key.as_ref()[idx] {
							GroupValue::Null => Ok(None),
							GroupValue::Timestamp(TimeUnit::Millisecond, value) => Ok(Some(*value)),
							other => Err(group_type_error(data_type, other)),
						})
						.try_stage(staging)?,
				)
				.with_timezone("UTC"),
			))
		}
		arrow::datatypes::DataType::Timestamp(TimeUnit::Microsecond, Some(timezone))
			if timezone.as_ref() == "UTC" =>
		{
			Ok(Arc::new(
				TimestampMicrosecondArray::from(
					keys.iter()
						.map(|key| match &key.as_ref()[idx] {
							GroupValue::Null => Ok(None),
							GroupValue::Timestamp(TimeUnit::Microsecond, value) => Ok(Some(*value)),
							other => Err(group_type_error(data_type, other)),
						})
						.try_stage(staging)?,
				)
				.with_timezone("UTC"),
			))
		}
		arrow::datatypes::DataType::Timestamp(TimeUnit::Nanosecond, Some(timezone))
			if timezone.as_ref() == "UTC" =>
		{
			Ok(Arc::new(
				TimestampNanosecondArray::from(
					keys.iter()
						.map(|key| match &key.as_ref()[idx] {
							GroupValue::Null => Ok(None),
							GroupValue::Timestamp(TimeUnit::Nanosecond, value) => Ok(Some(*value)),
							other => Err(group_type_error(data_type, other)),
						})
						.try_stage(staging)?,
				)
				.with_timezone("UTC"),
			))
		}
		arrow::datatypes::DataType::Utf8 => Ok(Arc::new(StringArray::from(
			keys.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Utf8(value) => Ok(Some(value.as_str())),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?,
		))),
		// ADR 275: rebuild the Decimal128 group key, carrying the exact (precision, scale) from the column type.
		arrow::datatypes::DataType::Decimal128(precision, scale) => {
			let values = keys
				.iter()
				.map(|key| match &key.as_ref()[idx] {
					GroupValue::Null => Ok(None),
					GroupValue::Decimal128(value) => Ok(Some(*value)),
					other => Err(group_type_error(data_type, other)),
				})
				.try_stage(staging)?;
			Ok(Arc::new(
				Decimal128Array::from(values)
					.with_precision_and_scale(*precision, *scale)
					.map_err(|error| ExecutionError::InvalidExpression {
						message: format!("decimal128 group column: {error}"),
					})?,
			))
		}
		_ => Err(ExecutionError::InvalidExpression {
			message: format!("unsupported GROUP BY type: {data_type:?}"),
		}),
	}
}

fn group_type_error(data_type: &arrow::datatypes::DataType, value: &GroupValue) -> ExecutionError {
	ExecutionError::InvalidExpression {
		message: format!("group key value {value:?} does not match type {data_type:?}"),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::distributed::determinism::{SortPolicy, canonical_arrow_ipc_digest};
	use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
	use crate::storage::InMemoryStorageScan;
	use arrow::datatypes::Field;

	#[tokio::test]
	async fn adr0778_chained_scan_filters_keep_both_copies_until_transfer() {
		use crate::exec::expr::adr0778::*;
		let source = input();
		let scan = ExecutionPlan::EmptyRelation {
			schema: source.schema(),
		};
		let first = predicate(1);
		let second = predicate(2);
		let pipeline = StreamingScanGlobalInput {
			scan: &scan,
			scan_filter_predicate: Some(&first),
			project: None,
			project_filter_predicate: Some(&second),
		};
		let (intermediate, _) = reference(&source, &first);
		let (expected, mask) = reference(&intermediate, &second);
		assert_eq!((intermediate.num_rows(), expected.num_rows()), (32, 16));
		assert!(expected.column(3).null_count() > 0);
		let peak = bytes(&[&intermediate, &expected]) + mask;
		for limit in [peak - 1, peak] {
			let mut execution = local::LocalExecution::test_limit(limit)
				.with_registered_batches([&source])
				.unwrap();
			let ctx = execution.test_context();
			let executor = Executor::with_context(
				Arc::new(InMemoryStorageScan {
					table_data: source.clone(),
				}),
				ctx.clone(),
			);
			let memory = ctx.memory();
			let ledger = memory.0.unwrap();
			let result = executor.apply_streaming_scan_input_ops(&pipeline, source.clone());
			match result {
				Ok(batch) => {
					assert_eq!(limit, peak, "second copy escaped admission");
					assert_eq!(batch.columns(), expected.columns());
					tokio::task::yield_now().await;
					let live = bytes(&[&expected]);
					assert_eq!(ledger.snapshot().0, live);
					let fold = memory
						.reserve::<u8>((limit - live) as usize, "fold")
						.unwrap();
					refusal(memory.reserve::<u8>(1, "fold").unwrap_err(), "fold", limit);
					ctx.cancel().unwrap().cancel();
					assert!(matches!(
						ctx.check(),
						Err(ExecutionError::Storage(
							crate::error::StorageError::Cancelled
						))
					));
					drop((fold, batch));
				}
				Err(error) => {
					assert_eq!(limit, peak - 1);
					refusal(error, "filter", limit);
				}
			}
			assert_eq!(ledger.snapshot().0, 0);
			assert!(ledger.snapshot().1 <= limit);
		}
	}

	#[test]
	fn adr0778_projection_only_carries_computed_column_into_fold() {
		use crate::exec::expr::adr0778::*;
		let source = input();
		let scan = ExecutionPlan::EmptyRelation {
			schema: source.schema(),
		};
		let expr = predicate(1);
		let schema = Arc::new(Schema::new(vec![Field::new(
			"keep",
			DataType::Boolean,
			false,
		)]));
		let pipeline = StreamingScanGlobalInput {
			scan: &scan,
			scan_filter_predicate: None,
			project: Some((&expr, &schema)),
			project_filter_predicate: None,
		};
		let (_, mask) = reference(&source, &expr);
		for limit in [mask, mask + 1] {
			let mut execution = local::LocalExecution::test_limit(limit)
				.with_registered_batches([&source])
				.unwrap();
			let ctx = execution.test_context();
			let executor = Executor::with_context(
				Arc::new(InMemoryStorageScan {
					table_data: source.clone(),
				}),
				ctx.clone(),
			);
			let memory = ctx.memory();
			let batch = executor
				.apply_streaming_scan_input_ops(&pipeline, source.clone())
				.unwrap();
			assert_eq!(batch.num_rows(), 64);
			let fold = memory.reserve::<u8>(1, "fold");
			if limit == mask {
				let Err(error) = fold else {
					panic!("projection storage released before fold")
				};
				refusal(error, "fold", limit);
			} else {
				drop(fold.unwrap())
			}
			drop(batch);
			assert_eq!(memory.0.unwrap().snapshot().0, 0);
		}
	}

	#[test]
	fn adr0778_registered_all_rows_alias_through_both_folds() {
		all_rows_alias_through_both_folds(true);
	}

	#[test]
	fn adr0778_paid_all_rows_alias_through_both_folds() {
		all_rows_alias_through_both_folds(false);
	}

	fn all_rows_alias_through_both_folds(registered: bool) {
		use crate::exec::expr::adr0778::*;
		let source = input();
		let source = RecordBatch::try_from_iter([
			("k", source.column(0).clone()),
			("wide", source.column(3).clone()),
			(
				"amount",
				Arc::new(
					Decimal128Array::from(vec![125i128; 64])
						.with_precision_and_scale(15, 2)
						.unwrap(),
				) as ArrayRef,
			),
		])
		.unwrap();
		let scan = ExecutionPlan::EmptyRelation {
			schema: source.schema(),
		};
		let pred = predicate(0);
		let (expected, mask) = reference(&source, &pred);
		let storage = bytes(&[&source]);
		assert_eq!(bytes(&[&source, &expected]), storage);
		let pipeline = StreamingScanGlobalInput {
			scan: &scan,
			scan_filter_predicate: Some(&pred),
			project: None,
			project_filter_predicate: None,
		};
		let calls = [BoundAggregateCall {
			function: AggregateFunction::Sum,
			args: column_program(
				"amount",
				ColumnOrdinal(2),
				DataType::Decimal128(15, 2),
				false,
			),
		}];
		let output = Arc::new(Schema::new(vec![Field::new(
			"sum",
			DataType::Decimal128(25, 2),
			true,
		)]));
		let states = size_of::<AggState>() as u64;

		let paid = if registered { 0 } else { storage };
		let limit = states + paid + mask + 4096;
		let mut execution = local::LocalExecution::test_limit(limit);
		if registered {
			execution = execution.with_registered_batches([&source]).unwrap();
		}
		let ctx = execution.test_context();
		let memory = ctx.memory();
		let ledger = memory.0.unwrap();
		let executor = Executor::with_context(
			Arc::new(InMemoryStorageScan {
				table_data: source.clone(),
			}),
			ctx.clone(),
		);
		for profiled in [false, true] {
			let mut state = init_global_aggregate_state(ctx, &calls).unwrap();
			let input = memory.batch(&source, "paid input").unwrap();
			let batch = executor
				.apply_streaming_scan_input_ops(&pipeline, source.clone())
				.unwrap();
			drop(input);
			assert_eq!(batch.columns(), source.columns());
			assert_eq!(ledger.snapshot().0, states + paid);
			let other = memory
				.reserve::<u8>(mask as usize + 4096, "other input")
				.unwrap();
			let Err(error) = memory.reserve::<u8>(1, "other input") else {
				panic!("all-true alias lost its input charge")
			};
			refusal(error, "other input", limit);
			if profiled {
				let profile = super::join::GlobalFoldJoinFilterProfile::at_test_directory(
					std::env::temp_dir().join(format!("adr0778_fold_{}", std::process::id())),
					&pred,
				)
				.unwrap();
				let root = profile.begin_root().unwrap();
				executor
					.fold_global_decimal_sum_state_profiled(&mut state, &calls, &batch, &profile)
					.unwrap();
				profile.finish_root(root).unwrap();
			} else {
				executor
					.fold_global_aggregate_state(&mut state, &calls, &batch)
					.unwrap();
			}
			drop((batch, other));
			assert_eq!(ledger.snapshot().0, states);
			let result = finalize_global_aggregate_state(&state, &calls, &output).unwrap();
			assert_eq!(
				result[0]
					.column(0)
					.as_any()
					.downcast_ref::<Decimal128Array>()
					.unwrap()
					.value(0),
				8000
			);
			drop((state, result));
			assert_eq!(ledger.snapshot(), (0, limit, 0));
		}
	}

	#[test]
	fn adr0778_empty_filter_and_unfiltered_reader_do_not_retain_input() {
		use crate::exec::expr::adr0778::*;
		let source = input();
		let scan = ExecutionPlan::EmptyRelation {
			schema: source.schema(),
		};
		let mut b = BoundExprProgramBuilder::new();
		let never = b.append_literal(ScalarValue::Boolean(Some(false)));
		b.push_root(never);
		let never = b.build();
		let mut execution = local::LocalExecution::test_limit(1024);
		let ctx = execution.test_context();
		let executor = Executor::with_context(
			Arc::new(InMemoryStorageScan {
				table_data: source.clone(),
			}),
			ctx.clone(),
		);
		for filter in [None, Some(&never)] {
			let pipeline = StreamingScanGlobalInput {
				scan: &scan,
				scan_filter_predicate: filter,
				project: None,
				project_filter_predicate: None,
			};
			let batch = executor
				.apply_streaming_scan_input_ops(&pipeline, source.clone())
				.unwrap();
			assert_eq!(batch.num_rows(), if filter.is_some() { 0 } else { 64 });
			if filter.is_none() {
				assert_eq!(ctx.memory().0.unwrap().snapshot().0, 0);
			}
			drop(batch);
			assert_eq!(ctx.memory().0.unwrap().snapshot().0, 0);
		}
	}

	fn column_program(
		name: &str,
		ordinal: ColumnOrdinal,
		data_type: DataType,
		nullable: bool,
	) -> BoundExprProgram {
		let mut builder = BoundExprProgramBuilder::new();
		let column = builder.append_column(ResolvedColumn {
			name: ColumnName(name.to_string()),
			ordinal,
			data_type,
			nullable,
			pbc_eligible: false,
		});
		builder.push_root(column);
		builder.build()
	}

	#[test]
	fn profiled_decimal_sum_preserves_unprofiled_output() {
		let input_schema = Arc::new(Schema::new(vec![Field::new(
			"amount",
			DataType::Decimal128(15, 2),
			false,
		)]));
		let amounts = Decimal128Array::from(vec![Some(125i128), Some(250), Some(-25)])
			.with_precision_and_scale(15, 2)
			.expect("decimal input");
		let batch = RecordBatch::try_new(input_schema, vec![Arc::new(amounts)])
			.expect("profile parity input");
		let calls = vec![BoundAggregateCall {
			function: AggregateFunction::Sum,
			args: column_program(
				"amount",
				ColumnOrdinal(0),
				DataType::Decimal128(15, 2),
				false,
			),
		}];
		let output_schema = Arc::new(Schema::new(vec![Field::new(
			"sum_amount",
			DataType::Decimal128(25, 2),
			true,
		)]));
		let executor = Executor::new(Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(Arc::new(Schema::empty())),
		}));
		let context = ExecutionContext::local_test();
		let mut unprofiled =
			init_global_aggregate_state(&context, &calls).expect("unprofiled state");
		executor
			.fold_global_aggregate_state(&mut unprofiled, &calls, &batch)
			.expect("unprofiled fold");

		let predicate = column_program("flag", ColumnOrdinal(0), DataType::Boolean, false);
		let profile = super::join::GlobalFoldJoinFilterProfile::at_test_directory(
			std::env::temp_dir().join(format!("toron_global_fold_parity_{}", std::process::id())),
			&predicate,
		)
		.expect("test profile");
		let root = profile.begin_root().expect("begin profile root");
		let mut profiled = init_global_aggregate_state(&context, &calls).expect("profiled state");
		executor
			.fold_global_decimal_sum_state_profiled(&mut profiled, &calls, &batch, &profile)
			.expect("profiled fold");
		profile.finish_root(root).expect("finish profile root");

		assert_eq!(
			finalize_global_aggregate_state(&unprofiled, &calls, &output_schema)
				.expect("unprofiled output"),
			finalize_global_aggregate_state(&profiled, &calls, &output_schema)
				.expect("profiled output")
		);
	}

	#[test]
	fn generic_grouped_hash_finalize_is_order_sensitive_and_keeps_mixed_states_paired() {
		let input_schema = Arc::new(Schema::new(vec![
			Field::new("group_int", DataType::Int64, true),
			Field::new("group_text", DataType::Utf8, false),
			Field::new("value", DataType::Int64, true),
		]));
		let input = RecordBatch::try_new(
			input_schema,
			vec![
				Arc::new(Int64Array::from(vec![
					Some(2),
					Some(1),
					Some(2),
					None,
					Some(1),
					None,
				])),
				Arc::new(StringArray::from(vec!["b", "a", "b", "z", "a", "z"])),
				Arc::new(Int64Array::from(vec![
					Some(10),
					Some(20),
					None,
					Some(5),
					Some(30),
					Some(7),
				])),
			],
		)
		.expect("mixed grouped input");
		let mut group_builder = BoundExprProgramBuilder::new();
		let group_int = group_builder.append_column(ResolvedColumn {
			name: ColumnName("group_int".to_string()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int64,
			nullable: true,
			pbc_eligible: false,
		});
		let group_text = group_builder.append_column(ResolvedColumn {
			name: ColumnName("group_text".to_string()),
			ordinal: ColumnOrdinal(1),
			data_type: DataType::Utf8,
			nullable: false,
			pbc_eligible: false,
		});
		group_builder.push_root(group_int);
		group_builder.push_root(group_text);
		let group_expr = group_builder.build();
		let value = || column_program("value", ColumnOrdinal(2), DataType::Int64, true);
		let aggr_expr = vec![
			BoundAggregateCall {
				function: AggregateFunction::CountAll,
				args: BoundExprProgramBuilder::new().build(),
			},
			BoundAggregateCall {
				function: AggregateFunction::Count,
				args: value(),
			},
			BoundAggregateCall {
				function: AggregateFunction::Sum,
				args: value(),
			},
			BoundAggregateCall {
				function: AggregateFunction::Min,
				args: value(),
			},
			BoundAggregateCall {
				function: AggregateFunction::Max,
				args: value(),
			},
			BoundAggregateCall {
				function: AggregateFunction::Avg,
				args: value(),
			},
		];
		let output_schema = Arc::new(Schema::new(vec![
			Field::new("group_int", DataType::Int64, true),
			Field::new("group_text", DataType::Utf8, false),
			Field::new("count_all", DataType::Int64, false),
			Field::new("count_value", DataType::Int64, false),
			Field::new("sum_value", DataType::Int64, true),
			Field::new("min_value", DataType::Int64, true),
			Field::new("max_value", DataType::Int64, true),
			Field::new("avg_value", DataType::Float64, true),
		]));
		let executor = Executor::new(Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(Arc::new(Schema::empty())),
		}));
		// The executor's attributed fallback folds exactly as the unattributed fold (unarmed here): the
		// same output on this batch, and the same error on no batches at all (the fold infers its group
		// types from the first batch it sees).
		let attributed = executor
			.attributed_bound_grouped_aggregate(
				&[input.clone()],
				&group_expr,
				&aggr_expr,
				&output_schema,
			)
			.expect("attributed grouped output");
		assert_eq!(
			format!(
				"{:?}",
				executor.attributed_bound_grouped_aggregate(
					&[],
					&group_expr,
					&aggr_expr,
					&output_schema
				)
			),
			format!(
				"{:?}",
				executor.bound_grouped_aggregate(&[], &group_expr, &aggr_expr, &output_schema)
			),
		);
		let output = executor
			.bound_grouped_aggregate(&[input], &group_expr, &aggr_expr, &output_schema)
			.expect("generic grouped output");
		assert_eq!(attributed, output);
		let expected = RecordBatch::try_new(
			output_schema,
			vec![
				Arc::new(Int64Array::from(vec![None, Some(1), Some(2)])),
				Arc::new(StringArray::from(vec!["z", "a", "b"])),
				Arc::new(Int64Array::from(vec![2, 2, 2])),
				Arc::new(Int64Array::from(vec![2, 2, 1])),
				Arc::new(Int64Array::from(vec![12, 50, 10])),
				Arc::new(Int64Array::from(vec![5, 20, 10])),
				Arc::new(Int64Array::from(vec![7, 30, 10])),
				Arc::new(Float64Array::from(vec![6.0, 25.0, 10.0])),
			],
		)
		.expect("expected grouped output");
		assert_eq!(&*output, &[expected]);
	}

	#[test]
	fn adr546_one_grouped_sketch_serves_distinct_quartile_parameters() {
		let schema = Arc::new(Schema::new(vec![
			Field::new("group", DataType::Utf8, false),
			Field::new("value", DataType::Int64, false),
		]));
		let input = RecordBatch::try_new(
			schema,
			vec![
				Arc::new(StringArray::from(vec!["g"; 9])),
				Arc::new(Int64Array::from((-4_i64..=4).collect::<Vec<_>>())),
			],
		)
		.expect("quantile input");
		let group_expr = column_program("group", ColumnOrdinal(0), DataType::Utf8, false);
		let value = || column_program("value", ColumnOrdinal(1), DataType::Int64, false);
		let calls = [0.25, 0.5, 0.75]
			.into_iter()
			.map(|q| BoundAggregateCall {
				function: AggregateFunction::ApproxQuantile(q),
				args: value(),
			})
			.collect::<Vec<_>>();

		let mut states = init_bound_states_with_seed(&calls, [7; 32], b"group-g")
			.expect("shared quantile states");
		let sketches = states
			.iter()
			.map(|state| match state {
				AggState::Quantile(quantile) => quantile.sketch.clone(),
				other => panic!("unexpected state {other:?}"),
			})
			.collect::<Vec<_>>();
		assert!(Arc::ptr_eq(&sketches[0], &sketches[1]));
		assert!(Arc::ptr_eq(&sketches[1], &sketches[2]));
		let skewed = Arc::new(Int64Array::from(
			std::iter::repeat_n(0_i64, 1_600)
				.chain(std::iter::repeat_n(1_i64, 800))
				.chain(2_i64..402)
				.collect::<Vec<_>>(),
		)) as ArrayRef;
		for row in 0..skewed.len() {
			for state in &mut states {
				update_quantile_state(state, &skewed, row).expect("fold skewed quantile");
			}
		}
		let quartiles = states
			.iter()
			.map(finalize_quantile_state)
			.collect::<Result<Vec<_>, _>>()
			.expect("finalize shared skewed sketch")
			.into_iter()
			.map(|value| value.expect("nonempty skewed quantile"))
			.collect::<Vec<_>>();
		assert!(quartiles.windows(2).all(|pair| pair[0] <= pair[1]));
		assert!(
			sketches[0]
				.lock()
				.expect("shared quantile lock")
				.retained_item_count()
				< skewed.len(),
			"the shared-state ordering control must force compaction"
		);

		let output_schema = Arc::new(Schema::new(vec![
			Field::new("group", DataType::Utf8, false),
			Field::new("lower_quartile", DataType::Float64, true),
			Field::new("median", DataType::Float64, true),
			Field::new("upper_quartile", DataType::Float64, true),
		]));
		let executor = Executor::new(Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(Arc::new(Schema::empty())),
		}));
		let output = executor
			.bound_grouped_aggregate(&[input], &group_expr, &calls, &output_schema)
			.expect("grouped quantiles");
		let batch = &output[0];
		let observed = (1..=3)
			.map(|column| {
				batch
					.column(column)
					.as_any()
					.downcast_ref::<Float64Array>()
					.expect("quantile column")
					.value(0)
			})
			.collect::<Vec<_>>();
		assert_eq!(observed, vec![-2.0, 0.0, 2.0]);
	}

	#[test]
	fn adr546_global_initialization_consumes_the_execution_seed_and_admission() {
		let call = BoundAggregateCall {
			function: AggregateFunction::ApproxQuantile(0.5),
			args: column_program("value", ColumnOrdinal(0), DataType::Int64, false),
		};
		let seed = [0x54; 32];
		let context = ExecutionContext::local_test().with_quantile_execution(seed, 1);
		let states = init_global_aggregate_state(&context, &[call]).expect("global quantile state");
		let AggState::Quantile(quantile) = &states[0] else {
			panic!("global quantile must use the canonical sketch state");
		};
		let nilket_primitives::schema::aggregate::AggregateState::Kll {
			seed: state_seed, ..
		} = quantile
			.sketch
			.lock()
			.expect("quantile state lock")
			.clone()
			.into_state()
		else {
			panic!("quantile sketch must serialize as KLL state");
		};
		assert_eq!(state_seed, seed);
		assert_eq!(
			context
				.quantile_states_admitted
				.load(std::sync::atomic::Ordering::Acquire),
			1,
			"global initialization must consume this terminal task's allowance"
		);
	}

	#[test]
	fn adr546_state_count_cap_refuses_independently_of_the_byte_budget() {
		let admitted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		reserve_quantile_states(
			admitted.clone(),
			MAX_QUANTILE_STATES_PER_EXECUTION,
			MAX_QUANTILE_STATES_PER_EXECUTION,
		)
		.expect("the declared confidence population fits exactly")
		.commit();

		let error =
			match reserve_quantile_states(admitted.clone(), MAX_QUANTILE_STATES_PER_EXECUTION, 1) {
				Ok(_) => panic!("state 1025 must refuse even if bytes remain"),
				Err(error) => error,
			};
		assert!(matches!(
			error,
			ExecutionError::BudgetExhausted {
				dimension: BudgetDimension::Memory,
				producer: "MAX_QUANTILE_STATES_PER_EXECUTION=1024",
				requested,
				available,
				..
			} if requested.get() == 1_025 && available.get() == 1_024
		));
		assert_eq!(
			admitted.load(std::sync::atomic::Ordering::Acquire),
			1_024,
			"a refused reservation must not mutate admission state"
		);
	}

	#[test]
	fn adr546_grouped_memory_guard_charges_the_declared_sketch_before_construction() {
		const DECLARED_INT64_SKETCH_BYTES: u64 = 5_601 * 8 + 512;
		let admission = Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let mut groups = BoundGroupedAggregateGroups::with_test_profile_lookup(4, |_| None);
		groups.configure_quantile_admission(
			1,
			DECLARED_INT64_SKETCH_BYTES,
			MAX_QUANTILE_STATES_PER_EXECUTION,
			admission.clone(),
		);
		groups.set_growth_budget_bytes(Some(u64::MAX));
		groups
			.entry_or_init(&[GroupValue::Int64(1)], 1, || Ok(vec![AggState::Count(0)]))
			.expect("first group");

		let before = groups.current_resident_bytes();
		groups
			.set_growth_budget_bytes(Some(before.saturating_add(DECLARED_INT64_SKETCH_BYTES - 1)));
		let constructor_called = std::cell::Cell::new(false);
		let error = groups
			.entry_or_init(&[GroupValue::Int64(2)], 1, || {
				constructor_called.set(true);
				Ok(vec![AggState::Count(0)])
			})
			.expect_err("the second declared sketch must exceed the small task budget");
		assert!(matches!(
			error,
			ExecutionError::BudgetExhausted {
				dimension: BudgetDimension::Memory,
				producer: "generic bound grouped-fold hash table",
				..
			}
		));
		assert!(
			!constructor_called.get(),
			"refusal must precede state construction"
		);
		assert_eq!(admission.load(std::sync::atomic::Ordering::Acquire), 1);
	}

	#[test]
	fn adr0774_shared_quantile_declared_once() {
		let calls = [0.25, 0.75].map(|q| BoundAggregateCall {
			function: AggregateFunction::ApproxQuantile(q),
			args: column_program("v", ColumnOrdinal(0), DataType::Int64, false),
		});
		let bytes = (2 * size_of::<AggState>() + 5601 * 8 + 512) as u64;
		for limit in [bytes - 1, bytes] {
			let mut execution = local::LocalExecution::test_limit(limit);
			let ctx = execution.test_context();
			let owner = ctx.memory().0.unwrap();
			match init_global_aggregate_state(ctx, &calls) {
				Ok(states) => {
					assert_eq!(limit, bytes);
					assert_eq!(owner.snapshot(), (bytes, bytes, 0));
					assert_eq!(
						ctx.quantile_states_admitted
							.load(std::sync::atomic::Ordering::SeqCst),
						1
					);
					drop(states);
				}
				Err(ExecutionError::BudgetExhausted {
					dimension: BudgetDimension::Memory,
					producer: "APPROX_QUANTILE declared accumulator footprint",
					requested,
					available,
					..
				}) => {
					assert_eq!((requested.get(), available.get()), (bytes, bytes - 1));
					assert_eq!(
						ctx.quantile_states_admitted
							.load(std::sync::atomic::Ordering::SeqCst),
						0
					);
				}
				Err(e) => panic!("{e}"),
			}
			assert_eq!(owner.snapshot().0, 0);
		}
	}

	#[test]
	fn adr0774_ordered_strings_keep_payload_in_spare_slots() {
		let array = Arc::new(StringArray::from(vec!["cat", "dog"])) as ArrayRef;
		// The caller owns the box. This test uses a stack accumulator.
		let fixed = 4 * size_of::<(Vec<SortKeyValue>, String)>();
		let row = size_of::<SortKeyValue>() + 6;
		let bytes = (fixed + 2 * row) as u64;
		for limit in [bytes - 1, bytes] {
			let owner = local::memory::QueryMemory::new(limit);
			let memory = Memory(Some(&owner));
			let mut state = StringAggState::default();
			let mut insert = |i| {
				string_agg_accumulate_row(
					&mut state,
					&array,
					std::slice::from_ref(&array),
					i,
					memory,
				)
			};
			insert(0).unwrap();
			assert_eq!(owner.snapshot().0, (fixed + row) as u64);
			let result = insert(1);
			if limit == bytes {
				result.unwrap();
				assert_eq!(owner.snapshot().0, bytes);
			} else {
				assert!(
					matches!(result,Err(ExecutionError::BudgetExhausted{producer:"string aggregate payload",dimension:BudgetDimension::Memory,requested,available,..}) if requested.get()==bytes&&available.get()==limit)
				);
			}
			drop(state);
			assert_eq!(owner.snapshot().0, 0);
		}
	}

	#[test]
	fn adr0774_primitive_groups_growth_and_output_transfer() {
		let initial = 1024 * (size_of::<i64>() + size_of::<i128>() + 2 * size_of::<u32>()) as u64;
		let peak = initial * 3;
		for limit in [peak - 1, peak] {
			let owner = local::memory::QueryMemory::new(limit);
			let memory = local::memory::Memory(Some(&owner));
			let mut groups = PrimitiveInt64Groups::new();
			groups.charge = memory.reserve::<u8>(0, "primitive").unwrap();
			for k in 0..1024 {
				groups.insert(k, 1, limit).unwrap();
			}
			assert_eq!(owner.snapshot().0, initial);
			let result = groups.insert(1024, 1, limit);
			if limit == peak {
				result.unwrap();
				assert_eq!(owner.snapshot(), (initial * 2, peak, 0));
				let schema = Arc::new(Schema::new(vec![
					Field::new("k", DataType::Int64, false),
					Field::new("sum", DataType::Int64, false),
				]));
				let out = groups.finish(&schema, limit).unwrap();
				assert_eq!(out[0].num_rows(), 1025);
				let bytes = out[0]
					.columns()
					.iter()
					.map(|a| a.to_data().buffers()[0].capacity() as u64)
					.sum::<u64>();
				assert_eq!(owner.snapshot(), (bytes, peak, 2));
			} else {
				assert!(
					matches!(result,Err(ExecutionError::BudgetExhausted{producer:PRIMITIVE_INT64_PRODUCER,requested,available,dimension:BudgetDimension::Memory,..}) if requested.get()==peak&&available.get()==limit)
				);
				assert_eq!(groups.keys.len(), 1024);
				drop(groups);
			}
			let (used, high, refs) = owner.snapshot();
			assert_eq!((used, refs), (0, 0));
			assert!(high <= limit);
		}
	}

	#[test]
	fn primitive_int64_sum_groups_are_compact_guarded_and_exact() {
		let mut groups = PrimitiveInt64Groups::new();
		let cap = 1024 * 1024;
		for key in 0..1_025i64 {
			groups.insert(key, i128::from(key), cap).expect("insert");
		}
		groups.insert(10, 5, cap).expect("duplicate sum");
		groups.insert(i64::MIN, 7, cap).expect("full-domain key");
		assert_eq!(groups.entry_limit, 2_048);
		assert_eq!(groups.keys.len(), 1_026);
		assert_eq!(groups.buckets.len(), 4_096);
		assert_eq!(groups.accounted_bytes(), 65_536);
		assert_eq!(groups.peak_bytes, 98_304);
		assert_eq!(groups.growth_count, 2);
		let ten = groups.lookup_entry(10).expect("lookup").expect("key 10");
		assert_eq!(groups.totals[ten], 15);
		assert!(
			groups
				.lookup_entry(99_999)
				.expect("missing lookup")
				.is_none()
		);
	}

	#[test]
	fn primitive_int64_sum_growth_guard_is_preallocation() {
		let mut groups = PrimitiveInt64Groups::new();
		let initial_bytes = primitive_capacity_bytes::<i64>(1024)
			.saturating_add(primitive_capacity_bytes::<i128>(1024))
			.saturating_add(primitive_capacity_bytes::<u32>(2048));
		let error = groups
			.insert(1, 2, initial_bytes - 1)
			.expect_err("guard must reject the complete allocation");
		assert!(matches!(
			error,
			ExecutionError::BudgetExhausted {
				dimension: BudgetDimension::Memory,
				producer: PRIMITIVE_INT64_PRODUCER,
				..
			}
		));
		assert!(groups.keys.is_empty());
		assert!(groups.totals.is_empty());
		assert!(groups.buckets.is_empty());
	}

	#[test]
	fn primitive_int64_decimal_sum_matches_generic_grouped_fold() {
		let schema = Arc::new(Schema::new(vec![
			Field::new("order_key", DataType::Int64, false),
			Field::new("quantity", DataType::Decimal128(15, 2), false),
		]));
		let quantities = Decimal128Array::from(vec![100_i128, 200, 350, -50])
			.with_precision_and_scale(15, 2)
			.expect("decimal quantities");
		let batch = RecordBatch::try_new(
			schema.clone(),
			vec![
				Arc::new(Int64Array::from(vec![2, 1, 2, i64::MIN])),
				Arc::new(quantities),
			],
		)
		.expect("input batch");
		let group_expr = column_program("order_key", ColumnOrdinal(0), DataType::Int64, false);
		let aggr_expr = vec![BoundAggregateCall {
			function: AggregateFunction::Sum,
			args: column_program(
				"quantity",
				ColumnOrdinal(1),
				DataType::Decimal128(15, 2),
				false,
			),
		}];
		let output_schema = Arc::new(Schema::new(vec![
			Field::new("order_key", DataType::Int64, false),
			Field::new("sum_quantity", DataType::Decimal128(25, 2), true),
		]));
		let executor = Executor::new(Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(Arc::new(Schema::empty())),
		}));
		let generic = executor
			.bound_grouped_aggregate(&[batch.clone()], &group_expr, &aggr_expr, &output_schema)
			.expect("generic grouped fold");
		assert_eq!(
			executor
				.attributed_bound_grouped_aggregate(
					&[batch.clone()],
					&group_expr,
					&aggr_expr,
					&output_schema,
				)
				.expect("attributed grouped fold"),
			generic,
		);
		let mut primitive = PrimitiveInt64Groups::new();
		let keys = batch
			.column(0)
			.as_any()
			.downcast_ref::<Int64Array>()
			.unwrap();
		let values = batch
			.column(1)
			.as_any()
			.downcast_ref::<Decimal128Array>()
			.unwrap();
		for row in 0..batch.num_rows() {
			primitive
				.insert(keys.value(row), values.value(row), 1024 * 1024)
				.expect("primitive insert");
		}
		let primitive = primitive
			.finish(&output_schema, 64 * 1024 * 1024)
			.expect("primitive finish");
		assert_eq!(
			canonical_arrow_ipc_digest(&primitive, SortPolicy::FullRowLex)
				.expect("primitive digest"),
			canonical_arrow_ipc_digest(&generic, SortPolicy::FullRowLex).expect("generic digest")
		);
	}

	#[test]
	fn adr495_primitive_int64_count_matches_generic_grouped_fold() {
		let schema = Arc::new(Schema::new(vec![Field::new(
			"order_key",
			DataType::Int64,
			false,
		)]));
		let batch = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from(vec![2, 1, 2, i64::MIN]))],
		)
		.expect("input batch");
		let group_expr = column_program("order_key", ColumnOrdinal(0), DataType::Int64, false);
		let aggr_expr = vec![BoundAggregateCall {
			function: AggregateFunction::CountAll,
			args: BoundExprProgram::empty(),
		}];
		let output_schema = Arc::new(Schema::new(vec![
			Field::new("order_key", DataType::Int64, false),
			Field::new("row_count", DataType::Int64, false),
		]));
		let executor = Executor::new(Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(Arc::new(Schema::empty())),
		}));
		let generic = executor
			.bound_grouped_aggregate(&[batch.clone()], &group_expr, &aggr_expr, &output_schema)
			.expect("generic grouped count");
		let keys = batch
			.column(0)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("Int64 keys");
		let mut primitive = PrimitiveInt64Groups::new();
		for key in keys.values() {
			primitive
				.insert(*key, 1, 1024 * 1024)
				.expect("primitive count insert");
		}
		let primitive = primitive
			.finish(&output_schema, 64 * 1024 * 1024)
			.expect("primitive count finish");
		assert_eq!(
			canonical_arrow_ipc_digest(&primitive, SortPolicy::FullRowLex)
				.expect("primitive digest"),
			canonical_arrow_ipc_digest(&generic, SortPolicy::FullRowLex).expect("generic digest")
		);
	}

	#[test]
	fn primitive_int64_sum_int64_finalize_checks_output_range() {
		let output_schema = Arc::new(Schema::new(vec![
			Field::new("key", DataType::Int64, false),
			Field::new("sum", DataType::Int64, true),
		]));
		let mut valid = PrimitiveInt64Groups::new();
		valid.insert(1, 10, 1024 * 1024).expect("first value");
		valid.insert(1, -3, 1024 * 1024).expect("second value");
		let output = valid
			.finish(&output_schema, 64 * 1024 * 1024)
			.expect("valid Int64 output");
		let sums = output[0]
			.column(1)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("Int64 sum");
		assert_eq!(sums.value(0), 7);

		let mut overflow = PrimitiveInt64Groups::new();
		overflow
			.insert(1, i128::from(i64::MAX) + 1, 1024 * 1024)
			.expect("i128 accumulator accepts value");
		assert!(overflow.finish(&output_schema, 64 * 1024 * 1024).is_err());
	}

	#[test]
	fn primitive_int64_sum_selection_is_structural() {
		let schema = Arc::new(Schema::new(vec![
			Field::new("order_key", DataType::Int64, false),
			Field::new("quantity", DataType::Decimal128(15, 2), false),
		]));
		let scan = ExecutionPlan::EmptyRelation {
			schema: schema.clone(),
		};
		let group_expr = column_program("order_key", ColumnOrdinal(0), DataType::Int64, false);
		let args = column_program(
			"quantity",
			ColumnOrdinal(1),
			DataType::Decimal128(15, 2),
			false,
		);
		let aggr_expr = vec![BoundAggregateCall {
			function: AggregateFunction::Sum,
			args,
		}];
		let output_schema = Arc::new(Schema::new(vec![
			Field::new("order_key", DataType::Int64, false),
			Field::new("sum_quantity", DataType::Decimal128(25, 2), true),
		]));
		let input = StreamingScanGroupedInput {
			scan_input: StreamingScanGlobalInput {
				scan: &scan,
				scan_filter_predicate: None,
				project: None,
				project_filter_predicate: None,
			},
			exchange: Some((4, &group_expr)),
		};
		assert!(
			primitive_int64_sum_spec(&input, &group_expr, &aggr_expr, &output_schema).is_some()
		);
		let nullable_group = column_program("order_key", ColumnOrdinal(0), DataType::Int64, true);
		let nullable_input = StreamingScanGroupedInput {
			scan_input: input.scan_input,
			exchange: Some((4, &nullable_group)),
		};
		assert!(
			primitive_int64_sum_spec(&nullable_input, &nullable_group, &aggr_expr, &output_schema)
				.is_none()
		);
		let mut count = aggr_expr.clone();
		count[0].function = AggregateFunction::Count;
		assert!(primitive_int64_sum_spec(&input, &group_expr, &count, &output_schema).is_none());
		let nullable_args = vec![BoundAggregateCall {
			function: AggregateFunction::Sum,
			args: column_program(
				"quantity",
				ColumnOrdinal(1),
				DataType::Decimal128(15, 2),
				true,
			),
		}];
		assert!(
			primitive_int64_sum_spec(&input, &group_expr, &nullable_args, &output_schema).is_none()
		);
		let filtered_input = StreamingScanGroupedInput {
			scan_input: StreamingScanGlobalInput {
				scan_filter_predicate: Some(&group_expr),
				..input.scan_input
			},
			exchange: input.exchange,
		};
		assert!(
			primitive_int64_sum_spec(&filtered_input, &group_expr, &aggr_expr, &output_schema)
				.is_none()
		);
		let no_exchange = StreamingScanGroupedInput {
			scan_input: input.scan_input,
			exchange: None,
		};
		assert!(
			primitive_int64_sum_spec(&no_exchange, &group_expr, &aggr_expr, &output_schema)
				.is_none()
		);
	}

	#[test]
	fn adr495_primitive_int64_count_selection_is_structural_and_budgeted_by_default() {
		assert!(primitive_int64_count_enabled_from_env(None));
		assert!(primitive_int64_count_enabled_from_env(Some("1")));
		assert!(!primitive_int64_count_enabled_from_env(Some("0")));

		let schema = Arc::new(Schema::new(vec![Field::new(
			"order_key",
			DataType::Int64,
			false,
		)]));
		let scan = ExecutionPlan::EmptyRelation {
			schema: schema.clone(),
		};
		let group_expr = column_program("order_key", ColumnOrdinal(0), DataType::Int64, false);
		let mut literal = BoundExprProgramBuilder::new();
		let one = literal.append_literal(ScalarValue::Int64(Some(1)));
		literal.push_root(one);
		let count = vec![BoundAggregateCall {
			function: AggregateFunction::Count,
			args: literal.build(),
		}];
		let output_schema = Arc::new(Schema::new(vec![
			Field::new("order_key", DataType::Int64, false),
			Field::new("row_count", DataType::Int64, false),
		]));
		let input = StreamingScanGroupedInput {
			scan_input: StreamingScanGlobalInput {
				scan: &scan,
				scan_filter_predicate: None,
				project: None,
				project_filter_predicate: None,
			},
			exchange: Some((4, &group_expr)),
		};
		assert!(primitive_int64_count_spec(&input, &group_expr, &count, &output_schema).is_some());

		let count_all = vec![BoundAggregateCall {
			function: AggregateFunction::CountAll,
			args: BoundExprProgram::empty(),
		}];
		assert!(
			primitive_int64_count_spec(&input, &group_expr, &count_all, &output_schema).is_some()
		);

		let column_count = vec![BoundAggregateCall {
			function: AggregateFunction::Count,
			args: group_expr.clone(),
		}];
		assert!(
			primitive_int64_count_spec(&input, &group_expr, &column_count, &output_schema)
				.is_none()
		);

		// The compact fold assumes the exchange co-locates every group's rows on one node. An
		// exchange that repartitions on a different key would split a group across partitions and
		// undercount; reject it exactly as the SUM path does.
		let other_key = column_program("other_key", ColumnOrdinal(1), DataType::Int64, false);
		let mismatched_exchange = StreamingScanGroupedInput {
			scan_input: input.scan_input,
			exchange: Some((4, &other_key)),
		};
		assert!(
			primitive_int64_count_spec(&mismatched_exchange, &group_expr, &count, &output_schema)
				.is_none()
		);

		let no_exchange = StreamingScanGroupedInput {
			scan_input: input.scan_input,
			exchange: None,
		};
		assert!(
			primitive_int64_count_spec(&no_exchange, &group_expr, &count, &output_schema).is_none()
		);
	}

	// ADR 268: the decimal AVG finalize rescales to the widened output scale and divides half away from
	// zero, in pure integer arithmetic. Pins the rounding sign (positive AND negative ties) and the
	// non-divisible case the discriminating execute test can't reach from a 2-row fixture.
	#[test]
	fn avg_decimal_finalize_rounds_half_away_from_zero() {
		let avg = |total: i128, count: u64, input_scale: i8, p: u8, s: i8| {
			avg_decimal_finalize(
				&AggState::AvgDecimal {
					total,
					count,
					input_scale,
				},
				p,
				s,
			)
			.expect("finalize ok")
		};
		// Non-divisible: AVG(0.01, 0.02, 0.02) at scale 2 -> sum raw 5, count 3, widen to scale 6:
		// 5*10^4/3 = 50000/3 = 16666.67 -> 16667 (0.016667).
		assert_eq!(avg(5, 3, 2, 19, 6), Some(16667));
		// Exact: AVG(0.06, 0.05) -> sum 11, count 2 -> 110000/2 = 55000 (0.055000), no rounding.
		assert_eq!(avg(11, 2, 2, 19, 6), Some(55000));
		// Positive tie: 5/2 = 2.5 -> 3 (away from zero).
		assert_eq!(avg(5, 2, 0, 19, 0), Some(3));
		// Negative tie: -5/2 = -2.5 -> -3 (away from zero, not -2).
		assert_eq!(avg(-5, 2, 0, 19, 0), Some(-3));
		// Empty group -> NULL.
		assert_eq!(avg(0, 0, 2, 19, 6), None);
	}

	#[test]
	fn avg_decimal_state_rejects_unrepresentable_widening() {
		assert!(
			matches!(
				avg_state_for_data_type(&DataType::Decimal128(15, 2)),
				Ok(AggState::AvgDecimal { .. })
			),
			"ordinary Decimal128 AVG state is allowed"
		);
		assert!(
			avg_state_for_data_type(&DataType::Decimal128(38, 35)).is_err(),
			"scale 35 would widen to scale 39, which cannot fit Decimal128"
		);
	}
	// ADR 275: group_value reads a Decimal128 key as the raw i128 (NULL handled by the leading null-check).
	#[test]
	fn adr477_reader_matches_group_value_for_every_supported_type() {
		use arrow::array::{
			BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, StringArray,
			TimestampMillisecondArray,
		};
		// Parity across the whole variant set, nulls included: the reader and the
		// per-row path must resolve identically or grouping silently diverges.
		let arrays: Vec<ArrayRef> = vec![
			Arc::new(BooleanArray::from(vec![Some(true), None])),
			Arc::new(Int64Array::from(vec![Some(7), None])),
			Arc::new(Float64Array::from(vec![Some(-0.0), None])),
			Arc::new(Date32Array::from(vec![Some(19_000), None])),
			Arc::new(TimestampMillisecondArray::from(vec![Some(1_700_000), None])),
			Arc::new(StringArray::from(vec![Some("R"), None])),
			Arc::new(
				Decimal128Array::from(vec![Some(12_345i128), None])
					.with_precision_and_scale(15, 2)
					.expect("decimal array"),
			),
		];
		for array in arrays {
			let reader = group_array_reader(&array).expect("reader");
			for row in 0..array.len() {
				assert_eq!(
					reader.value(row),
					group_value(&array, row).expect("group value"),
					"reader/group_value parity at row {row}"
				);
			}
		}
		// Unsupported types keep the identical error text.
		let unsupported: ArrayRef = Arc::new(arrow::array::UInt8Array::from(vec![1u8]));
		let reader_err = match group_array_reader(&unsupported) {
			Err(error) => error.to_string(),
			Ok(_) => panic!("unsupported GROUP BY type must not resolve"),
		};
		let value_err = group_value(&unsupported, 0).unwrap_err().to_string();
		assert_eq!(reader_err, value_err);
	}

	#[test]
	fn group_value_reads_decimal128_raw_i128() {
		let array: ArrayRef = Arc::new(
			Decimal128Array::from(vec![Some(12_345_i128), None, Some(-67_800_i128)])
				.with_precision_and_scale(15, 2)
				.expect("decimal column"),
		);
		assert_eq!(
			group_value(&array, 0).expect("group value"),
			GroupValue::Decimal128(12_345)
		);
		assert_eq!(
			group_value(&array, 1).expect("group value"),
			GroupValue::Null
		);
		assert_eq!(
			group_value(&array, 2).expect("group value"),
			GroupValue::Decimal128(-67_800)
		);
	}

	// ADR 275: group_column rebuilds the Decimal128 group key with the EXACT (precision, scale) from the column
	// type and the exact raw i128 values (incl. NULL). A digest-only integration check can't pin the core
	// (p,s) round-trip.
	#[test]
	fn group_column_rebuilds_decimal128_with_exact_precision_scale_and_values() {
		let keys = vec![
			vec![GroupValue::Decimal128(12_345)],
			vec![GroupValue::Decimal128(-67_800)],
			vec![GroupValue::Null],
		];
		let column = group_column(
			&keys,
			0,
			&arrow::datatypes::DataType::Decimal128(15, 2),
			&mut Default::default(),
		)
		.expect("group column");
		assert_eq!(
			column.data_type(),
			&arrow::datatypes::DataType::Decimal128(15, 2)
		);
		let decimals = column
			.as_any()
			.downcast_ref::<Decimal128Array>()
			.expect("decimal128 column");
		assert_eq!(decimals.value(0), 12_345);
		assert_eq!(decimals.value(1), -67_800);
		assert!(decimals.is_null(2));
	}
}
#[test]
fn adr494_borrow_single_utf8_group_key_ablation_defaults_on() {
	assert!(borrow_single_utf8_group_key_enabled_from_env(None));
	assert!(borrow_single_utf8_group_key_enabled_from_env(Some("1")));
	assert!(!borrow_single_utf8_group_key_enabled_from_env(Some("0")));
}

#[test]
fn adr499_local_grouped_exchange_bypass_defaults_on_with_faithful_control() {
	assert!(local_grouped_exchange_bypass_enabled_from_env(None));
	assert!(local_grouped_exchange_bypass_enabled_from_env(Some("1")));
	assert!(!local_grouped_exchange_bypass_enabled_from_env(Some("0")));
}

#[cfg(test)]
mod adr560_spread_tests {
	use super::*;

	fn accumulate(values: &[f64]) -> (u64, f64) {
		let (mut count, mut mean, mut m2) = (0u64, 0.0f64, 0.0f64);
		for value in values {
			spread_accumulate(&mut count, &mut mean, &mut m2, *value);
		}
		(count, m2)
	}

	/// The naive form is what this decision exists to avoid, so the control
	/// computes it too and asserts it visibly fails on the same data. A test
	/// that only checked Welford would pass under either algorithm.
	#[test]
	fn welford_is_exact_where_the_naive_sum_of_squares_collapses() {
		let base = 1.0e9_f64;
		let values = [base + 4.0, base + 7.0, base + 13.0, base + 16.0];
		let (count, m2) = accumulate(&values);
		let welford = spread_finalize(&AggregateFunction::VarPop, count, m2).expect("var_pop");
		assert!(
			(welford - 22.5).abs() < 1e-9,
			"Welford must be exact, got {welford}"
		);

		let n = values.len() as f64;
		let sum: f64 = values.iter().sum();
		let sum_squares: f64 = values.iter().map(|value| value * value).sum();
		let naive = sum_squares / n - (sum / n) * (sum / n);
		assert!(
			(naive - 22.5).abs() > 1.0,
			"the naive form must visibly fail here, or this control proves nothing; got {naive}"
		);
	}

	#[test]
	fn sample_forms_are_null_below_two_observations_and_population_is_zero_at_one() {
		let (count, m2) = accumulate(&[5.0]);
		assert_eq!(
			spread_finalize(&AggregateFunction::VarSamp, count, m2),
			None,
			"one observation carries no sample spread"
		);
		assert_eq!(
			spread_finalize(&AggregateFunction::StddevSamp, count, m2),
			None
		);
		assert_eq!(
			spread_finalize(&AggregateFunction::VarPop, count, m2),
			Some(0.0),
			"a single observation is a population with no spread"
		);
		assert_eq!(
			spread_finalize(&AggregateFunction::StddevPop, count, m2),
			Some(0.0)
		);

		let (empty_count, empty_m2) = accumulate(&[]);
		for function in [
			AggregateFunction::VarPop,
			AggregateFunction::VarSamp,
			AggregateFunction::StddevPop,
			AggregateFunction::StddevSamp,
		] {
			assert_eq!(
				spread_finalize(&function, empty_count, empty_m2),
				None,
				"an empty group has no spread of any kind"
			);
		}
	}

	#[test]
	fn standard_deviation_is_the_square_root_of_its_variance() {
		let (count, m2) = accumulate(&[2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]);
		let var_pop = spread_finalize(&AggregateFunction::VarPop, count, m2).expect("var_pop");
		let stddev_pop =
			spread_finalize(&AggregateFunction::StddevPop, count, m2).expect("stddev_pop");
		assert!((stddev_pop - var_pop.sqrt()).abs() < 1e-12);
		assert!((var_pop - 4.0).abs() < 1e-12, "got {var_pop}");

		let var_samp = spread_finalize(&AggregateFunction::VarSamp, count, m2).expect("var_samp");
		let stddev_samp =
			spread_finalize(&AggregateFunction::StddevSamp, count, m2).expect("stddev_samp");
		assert!((stddev_samp - var_samp.sqrt()).abs() < 1e-12);
		assert!(
			var_samp > var_pop,
			"the sample form divides by a smaller denominator"
		);
	}

	#[test]
	fn a_non_finite_input_propagates_rather_than_erroring_or_being_skipped() {
		let (count, m2) = accumulate(&[1.0, f64::NAN, 3.0]);
		assert_eq!(count, 3, "a NaN is an observation, unlike a NULL");
		let value = spread_finalize(&AggregateFunction::VarPop, count, m2).expect("var_pop");
		assert!(value.is_nan(), "a non-finite input propagates, got {value}");
	}
}

/// ADR 561: the accumulator family is registry metadata; this init applies the
/// per-type constructor the executor owns for each family. Lives beside those
/// constructors rather than in the exec root.
pub(in crate::exec) fn fresh_window_agg_state(
	function: &AggregateFunction,
	arg_type: Option<&DataType>,
) -> Result<Option<AggState>, ExecutionError> {
	let require_arg = || ExecutionError::InvalidExpression {
		message: "window aggregate requires an argument type".to_string(),
	};
	Ok(
		match aggregate_kernel::stable_spec_for_function(function).state_family {
			aggregate_kernel::AggregateStateFamily::Count => None,
			aggregate_kernel::AggregateStateFamily::Sum => {
				Some(sum_state_for_data_type(arg_type.ok_or_else(require_arg)?))
			}
			aggregate_kernel::AggregateStateFamily::Avg => {
				Some(avg_state_for_data_type(arg_type.ok_or_else(require_arg)?)?)
			}
			aggregate_kernel::AggregateStateFamily::Min => {
				Some(min_state_for_data_type(arg_type.ok_or_else(require_arg)?)?)
			}
			aggregate_kernel::AggregateStateFamily::Max => {
				Some(max_state_for_data_type(arg_type.ok_or_else(require_arg)?)?)
			}
			// Non-window families carry no window accumulator; the planner never
			// admits them and the reject arms assert that agreement.
			aggregate_kernel::AggregateStateFamily::Quantile
			| aggregate_kernel::AggregateStateFamily::Spread
			| aggregate_kernel::AggregateStateFamily::StringAgg
			| aggregate_kernel::AggregateStateFamily::ScalarSubqueryValue
			| aggregate_kernel::AggregateStateFamily::Experimental => None,
		},
	)
}

/// ADR 562: one ordering key value, captured per row for the string-agg buffer.
///
/// This exists because `GroupValue` orders floats by canonical bits — right for
/// grouping equality, wrong for sorting. `Null` is greatest so an ascending
/// sort places it last; a descending key reverses the comparison and places it
/// first, which is the Postgres default placement this cut adopts.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::exec) enum SortKeyValue {
	Int(i128),
	Float(f64),
	Text(String),
	Null,
}

impl SortKeyValue {
	fn rank(&self) -> u8 {
		match self {
			Self::Int(_) => 0,
			Self::Float(_) => 1,
			Self::Text(_) => 2,
			Self::Null => 3,
		}
	}

	fn compare(&self, other: &Self) -> std::cmp::Ordering {
		match (self, other) {
			(Self::Int(left), Self::Int(right)) => left.cmp(right),
			(Self::Float(left), Self::Float(right)) => left.total_cmp(right),
			(Self::Text(left), Self::Text(right)) => left.cmp(right),
			// A key position is one bound expression, so cross-variant
			// comparison only happens against Null; rank order keeps it total.
			_ => self.rank().cmp(&other.rank()),
		}
	}
}

/// ADR 562: the buffered accumulator behind `AggregateStateFamily::StringAgg`.
/// Every (keys, value) pair is held until finalization — the unbounded buffer
/// the ADR names, gated on state accounting before adversarial use.
#[derive(Debug, Default)]
pub(in crate::exec) struct StringAggState {
	outer: local::memory::Charge,
	payload: local::memory::Charge,
	rows: Vec<(Vec<SortKeyValue>, String)>,
}

#[cfg(test)]
impl Clone for StringAggState {
	fn clone(&self) -> Self {
		assert!(!self.outer.active() && !self.payload.active());
		Self {
			rows: self.rows.clone(),
			..Default::default()
		}
	}
}
fn string_agg_key_value(array: &ArrayRef, row: usize) -> Result<SortKeyValue, ExecutionError> {
	if array.is_null(row) {
		return Ok(SortKeyValue::Null);
	}
	let any = array.as_any();
	if let Some(array) = any.downcast_ref::<Int32Array>() {
		return Ok(SortKeyValue::Int(i128::from(array.value(row))));
	}
	if let Some(array) = any.downcast_ref::<Int64Array>() {
		return Ok(SortKeyValue::Int(i128::from(array.value(row))));
	}
	if let Some(array) = any.downcast_ref::<Date32Array>() {
		return Ok(SortKeyValue::Int(i128::from(array.value(row))));
	}
	if let Some(array) = any.downcast_ref::<TimestampMillisecondArray>() {
		return Ok(SortKeyValue::Int(i128::from(array.value(row))));
	}
	if let Some(array) = any.downcast_ref::<TimestampMicrosecondArray>() {
		return Ok(SortKeyValue::Int(i128::from(array.value(row))));
	}
	if let Some(array) = any.downcast_ref::<TimestampNanosecondArray>() {
		return Ok(SortKeyValue::Int(i128::from(array.value(row))));
	}
	if let Some(array) = any.downcast_ref::<Float32Array>() {
		return Ok(SortKeyValue::Float(f64::from(array.value(row))));
	}
	if let Some(array) = any.downcast_ref::<Float64Array>() {
		return Ok(SortKeyValue::Float(array.value(row)));
	}
	if let Some(array) = any.downcast_ref::<StringArray>() {
		return Ok(SortKeyValue::Text(array.value(row).to_owned()));
	}
	if let Some(array) = any.downcast_ref::<LargeStringArray>() {
		return Ok(SortKeyValue::Text(array.value(row).to_owned()));
	}
	Err(ExecutionError::InvalidExpression {
		message: format!(
			"STRING_AGG ordering key type {:?} is not orderable here",
			array.data_type()
		),
	})
}

fn string_cell_len(array: &ArrayRef, row: usize) -> usize {
	if array.is_null(row) {
		return 0;
	}
	if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
		a.value(row).len()
	} else if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
		a.value(row).len()
	} else {
		0
	}
}

fn string_agg_value(array: &ArrayRef, row: usize) -> Result<Option<String>, ExecutionError> {
	if array.is_null(row) {
		return Ok(None);
	}
	let any = array.as_any();
	if let Some(array) = any.downcast_ref::<StringArray>() {
		return Ok(Some(array.value(row).to_owned()));
	}
	if let Some(array) = any.downcast_ref::<LargeStringArray>() {
		return Ok(Some(array.value(row).to_owned()));
	}
	Err(ExecutionError::InvalidExpression {
		message: format!(
			"STRING_AGG expects a string value, got {:?}",
			array.data_type()
		),
	})
}

/// Accumulates one row: a NULL value contributes neither element nor
/// separator; NULL keys are captured and placed by the sort.
pub(in crate::exec) fn string_agg_accumulate_row(
	state: &mut StringAggState,
	value_array: &ArrayRef,
	key_arrays: &[ArrayRef],
	row: usize,
	memory: Memory<'_>,
) -> Result<(), ExecutionError> {
	let local = memory.0.is_some();
	let mut held = if local {
		temporary_copy(
			memory,
			string_cell_len(value_array, row),
			"string aggregate value",
		)?
	} else {
		Default::default()
	};
	let Some(value) = string_agg_value(value_array, row)? else {
		return Ok(());
	};
	let mut ordered = if local {
		let key_bytes = key_arrays.iter().fold(
			key_arrays.len().saturating_mul(size_of::<SortKeyValue>()),
			|n, a| n.saturating_add(string_cell_len(a, row)),
		);
		temporary_copy(memory, key_bytes, "string aggregate keys")?
	} else {
		Default::default()
	};
	let mut keys = Vec::with_capacity(key_arrays.len());
	for a in key_arrays {
		keys.push(string_agg_key_value(a, row)?);
	}
	if local {
		let key_bytes = keys.iter().fold(
			keys.capacity() * size_of::<SortKeyValue>(),
			|n, k| match k {
				SortKeyValue::Text(t) => n.saturating_add(t.capacity()),
				_ => n,
			},
		);
		if held.active() {
			held.resize(value.capacity(), "string aggregate value")?;
		}
		if ordered.active() {
			ordered.resize(key_bytes, "string aggregate keys")?;
		}
		memory.grow(
			&mut state.rows,
			&mut state.outer,
			1,
			"string aggregate rows",
		)?;
		let remaining = if held.active() { 0 } else { value.capacity() };
		let bytes = if ordered.active() {
			remaining
		} else {
			remaining.saturating_add(key_bytes)
		};
		if !state.payload.active() {
			state.payload = memory.reserve::<u8>(0, "string aggregate payload")?;
		}
		state.payload.add(bytes, "string aggregate payload")?;
		state.payload.merge(held);
		state.payload.merge(ordered);
	}
	state.rows.push((keys, value));
	Ok(())
}

// Price the complete local output before joining any pieces. The server
// continues to use string_agg_finalize and its established Arrow conversion.
fn local_string_column<'a>(
	memory: Memory<'_>,
	cancel: Option<&local::LocalCancel>,
	leases: &mut Vec<Option<Arc<local::memory::Lease>>>,
	count: usize,
	get: impl Fn(usize) -> Result<&'a StringAggState, ExecutionError>,
	call: &crate::ir::StringAggCall,
	output: &DataType,
) -> Result<ArrayRef, ExecutionError> {
	fn build<'a, O: arrow::array::OffsetSizeTrait>(
		memory: Memory<'_>,
		cancel: Option<&local::LocalCancel>,
		leases: &mut Vec<Option<Arc<local::memory::Lease>>>,
		count: usize,
		get: impl Fn(usize) -> Result<&'a StringAggState, ExecutionError>,
		call: &crate::ir::StringAggCall,
	) -> Result<ArrayRef, ExecutionError> {
		use arrow::buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
		let overflow = || ExecutionError::Kernel {
			message: "STRING_AGG result exceeds offset width".into(),
		};
		let (mut offsets, mut held) = window_buffer::<O>(
			memory,
			count.checked_add(1).ok_or_else(overflow)?,
			"string aggregate offsets",
		)?;
		offsets.push(O::default());
		let mut length = 0usize;
		let mut validity = None;
		for i in 0..count {
			local::check(cancel)?;
			let state = get(i)?;
			if state.rows.is_empty() {
				if validity.is_none() {
					validity = Some(window_validity(
						memory,
						count,
						&mut held,
						"string aggregate validity",
					)?);
				}
				if let Some(bits) = &mut validity {
					bits[i / 8] &= !(1 << (i % 8));
				}
			} else {
				let separators = call
					.separator
					.len()
					.checked_mul(state.rows.len() - 1)
					.ok_or_else(overflow)?;
				length = length.checked_add(separators).ok_or_else(overflow)?;
				for (_, v) in &state.rows {
					length = length.checked_add(v.len()).ok_or_else(overflow)?;
				}
			}
			offsets.push(O::from_usize(length).ok_or_else(overflow)?);
		}
		let (mut data, payload) = window_buffer::<u8>(memory, length, "string aggregate bytes")?;
		held.merge(payload);
		for i in 0..count {
			local::check(cancel)?;
			let rows = &get(i)?.rows;
			if rows.is_empty() {
				continue;
			}
			let (mut order, _charge) =
				window_buffer::<usize>(memory, rows.len(), "string aggregate order")?;
			order.extend(0..rows.len());
			// Original positions break ties, so no unpriced stable-sort scratch.
			order.sort_unstable_by(|&a, &b| {
				string_order(&rows[a].0, &rows[b].0, call).then(a.cmp(&b))
			});
			for (j, index) in order.into_iter().enumerate() {
				if j != 0 {
					data.extend_from_slice(call.separator.as_bytes());
				}
				data.extend_from_slice(rows[index].1.as_bytes());
			}
		}
		let nulls = validity.map(|bits| NullBuffer::new(BooleanBuffer::new(bits.into(), 0, count)));
		let array = arrow::array::GenericStringArray::<O>::try_new(
			OffsetBuffer::new(offsets.into()),
			data.into(),
			nulls,
		)?;
		leases.push(held.into_array(&array, "string aggregate output")?);
		Ok(Arc::new(array))
	}
	match output {
		DataType::Utf8 => build::<i32>(memory, cancel, leases, count, get, call),
		DataType::LargeUtf8 => build::<i64>(memory, cancel, leases, count, get, call),
		other => Err(ExecutionError::InvalidExpression {
			message: format!("STRING_AGG output must be a string type, got {other:?}"),
		}),
	}
}

fn string_order(
	left: &[SortKeyValue],
	right: &[SortKeyValue],
	call: &crate::ir::StringAggCall,
) -> std::cmp::Ordering {
	for (i, (a, b)) in left.iter().zip(right).enumerate() {
		let order = a.compare(b);
		if order != std::cmp::Ordering::Equal {
			return if call.descending.get(i).copied().unwrap_or(false) {
				order.reverse()
			} else {
				order
			};
		}
	}
	std::cmp::Ordering::Equal
}

/// Sorts by the keys with per-key directions and joins. `None` is the NULL
/// answer for an empty or all-NULL group. The sort is stable, so tied keys
/// keep arrival order — arrival is what the `Sensitive` classification admits.
fn string_agg_finalize(state: &StringAggState, call: &crate::ir::StringAggCall) -> Option<String> {
	if state.rows.is_empty() {
		return None;
	}
	let mut ordered = state.rows.iter().collect::<Vec<_>>();
	ordered.sort_by(|left, right| string_order(&left.0, &right.0, call));
	Some(
		ordered
			.iter()
			.map(|(_, value)| value.as_str())
			.collect::<Vec<_>>()
			.join(&call.separator),
	)
}

/// Builds the output column at the schema's width, so a `LargeUtf8` value does
/// not silently narrow.
pub(in crate::exec) fn string_agg_column(
	values: Vec<Option<String>>,
	output_type: &DataType,
) -> Result<ArrayRef, ExecutionError> {
	match output_type {
		DataType::Utf8 => Ok(Arc::new(values.into_iter().collect::<StringArray>()) as ArrayRef),
		DataType::LargeUtf8 => {
			Ok(Arc::new(values.into_iter().collect::<LargeStringArray>()) as ArrayRef)
		}
		other => Err(ExecutionError::InvalidExpression {
			message: format!("STRING_AGG output must be a string type, got {other:?}"),
		}),
	}
}

#[cfg(test)]
mod adr562_string_agg_tests {
	use super::*;

	/// A negative float must order numerically. `GroupValue` orders floats by
	/// canonical bits — where every negative's bits exceed every positive's —
	/// so this control fails if the key representation ever routes through it.
	#[test]
	fn float_keys_order_numerically_not_by_bits() {
		assert_eq!(
			SortKeyValue::Float(-2.0).compare(&SortKeyValue::Float(1.0)),
			std::cmp::Ordering::Less
		);
		assert_eq!(
			SortKeyValue::Float(-30.5).compare(&SortKeyValue::Float(-10.5)),
			std::cmp::Ordering::Less
		);
		assert_eq!(
			SortKeyValue::Float(f64::NEG_INFINITY).compare(&SortKeyValue::Float(0.0)),
			std::cmp::Ordering::Less
		);
		// NULL is greatest, so ascending places it last; a descending key
		// reverses and places it first.
		assert_eq!(
			SortKeyValue::Float(f64::INFINITY).compare(&SortKeyValue::Null),
			std::cmp::Ordering::Less
		);
	}

	#[test]
	fn large_utf8_values_keep_their_width_and_accumulate() {
		let values = Arc::new(LargeStringArray::from(vec![
			Some("beta"),
			Some("alpha"),
			None,
		])) as ArrayRef;
		let keys = Arc::new(Int64Array::from(vec![Some(2_i64), Some(1), Some(0)])) as ArrayRef;
		let mut state = StringAggState::default();
		for row in 0..3 {
			string_agg_accumulate_row(
				&mut state,
				&values,
				std::slice::from_ref(&keys),
				row,
				Memory::default(),
			)
			.expect("accumulate LargeUtf8 row");
		}
		let call = crate::ir::StringAggCall {
			separator: "-".into(),
			descending: vec![false],
		};
		assert_eq!(
			string_agg_finalize(&state, &call).as_deref(),
			Some("alpha-beta"),
			"the NULL value row contributes neither element nor separator"
		);
		let column = string_agg_column(
			vec![string_agg_finalize(&state, &call)],
			&DataType::LargeUtf8,
		)
		.expect("LargeUtf8 output column");
		assert_eq!(
			column.data_type(),
			&DataType::LargeUtf8,
			"a LargeUtf8 value must not narrow to Utf8"
		);
	}
}

#[cfg(test)]
mod adr610_fold_shape_tests {
	use super::*;
	use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
	use crate::storage::InMemoryStorageScan;
	use arrow::datatypes::Field;

	pub(super) fn program(columns: &[(&str, usize, DataType, bool)]) -> BoundExprProgram {
		let mut builder = BoundExprProgramBuilder::new();
		for (name, ordinal, data_type, nullable) in columns {
			let column = builder.append_column(ResolvedColumn {
				name: ColumnName(name.to_string()),
				ordinal: ColumnOrdinal(u32::try_from(*ordinal).expect("ordinal")),
				data_type: data_type.clone(),
				nullable: *nullable,
				pbc_eligible: false,
			});
			builder.push_root(column);
		}
		builder.build()
	}

	pub(super) fn call(
		function: AggregateFunction,
		column: Option<(&str, usize, DataType)>,
	) -> BoundAggregateCall {
		BoundAggregateCall {
			function,
			args: match column {
				Some((name, ordinal, data_type)) => program(&[(name, ordinal, data_type, true)]),
				None => BoundExprProgram::empty(),
			},
		}
	}

	#[test]
	fn adr0774_text_aggregate_state_and_finalization_boundaries() {
		let text = "t".repeat(8192);
		let schema = Arc::new(Schema::new(vec![
			Field::new("key", DataType::Int64, false),
			Field::new("value", DataType::Utf8, true),
		]));
		let input = RecordBatch::try_new(
			schema.clone(),
			vec![
				Arc::new(Int64Array::from(vec![1, 2])),
				Arc::new(StringArray::from(vec![text.as_str(); 2])),
			],
		)
		.unwrap();
		let group = program(&[("key", 0, DataType::Int64, false)]);
		for (global, func) in [
			(true, AggregateFunction::ScalarSubqueryValue),
			(false, AggregateFunction::ScalarSubqueryValue),
			(
				false,
				AggregateFunction::StringAgg(Box::new(crate::ir::StringAggCall {
					separator: ",".into(),
					descending: vec![],
				})),
			),
		] {
			let calls = [call(func, Some(("value", 1, DataType::Utf8)))];
			let run = |limit| {
				let mut execution = local::LocalExecution::fixture_limits(
					std::env::temp_dir(),
					limit,
					0,
					local::LocalCancel::new(),
				);
				let mut e = executor();
				e.context = execution.test_context().clone();
				let owner = e.context.memory().0.unwrap();
				let result = (|| {
					if global {
						let mut states = init_global_aggregate_state(&e.context, &calls)?;
						let fixed = owner.snapshot().0;
						e.fold_global_aggregate_state(&mut states, &calls, &input.slice(0, 1))?;
						assert_eq!(owner.snapshot().0, fixed + text.len() as u64);
						finalize_global_aggregate_state(
							&states,
							&calls,
							&Arc::new(schema.project(&[1]).unwrap()),
						)
					} else {
						e.bound_grouped_aggregate(
							std::slice::from_ref(&input),
							&group,
							&calls,
							&schema,
						)
					}
				})();
				let result = result.map(|batches| {
					let array = batches[0]
						.column(usize::from(!global))
						.as_any()
						.downcast_ref::<StringArray>()
						.unwrap();
					assert_eq!(array.len(), if global { 1 } else { 2 });
					for v in array.iter() {
						assert_eq!(v, Some(text.as_str()));
					}
				});
				let (used, peak, _) = owner.snapshot();
				assert_eq!(used, 0);
				(result, peak)
			};
			let (ok, peak) = run(1 << 20);
			ok.unwrap();
			assert!(peak >= if global { 2 } else { 4 } * text.len() as u64);
			run(peak).0.unwrap();
			let failure = run(peak - 1).0.unwrap_err();
			assert!(
				matches!(&failure,ExecutionError::BudgetExhausted{dimension:BudgetDimension::Memory,requested,available,..} if requested.get()==peak && available.get()==peak-1),
				"{failure:?}"
			);
		}
	}

	pub(super) fn executor() -> Executor {
		Executor::new(Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(Arc::new(Schema::empty())),
		}))
	}

	#[test]
	fn adr0780_exchange_prices_scratch_before_routing() {
		let batch = RecordBatch::try_from_iter([(
			"a",
			Arc::new(StringArray::from(vec!["w".repeat(65532)])) as ArrayRef,
		)])
		.unwrap();
		let key = program(&[("a", 0, DataType::Utf8, false)]);
		let limit = (3 * size_of::<Vec<u32>>() + 65537 - 1) as u64;
		let mut ex = local::LocalExecution::test_limit(limit)
			.with_registered_batches([&batch])
			.unwrap();
		let mut e = executor();
		e.context = ex.test_context().clone();
		let result = e.repartition_exchange_batch(&batch, 3, &key);
		crate::exec::expr::adr0778::refusal(
			result.err().expect("unpaid exchange key"),
			"partition key scratch",
			limit,
		);
		assert_eq!(e.context.memory().0.unwrap().snapshot().0, 0);
	}
	#[test]
	fn adr0780_exchange_partition_numbers_survive_return_and_partial_use() {
		let batch = RecordBatch::try_from_iter([(
			"a",
			Arc::new(Int64Array::from_iter_values(0..65)) as ArrayRef,
		)])
		.unwrap();
		let key = program(&[("a", 0, DataType::Int64, false)]);
		let mut ex = local::LocalExecution::test_limit(1 << 20)
			.with_registered_batches([&batch])
			.unwrap();
		let mut e = executor();
		e.context = ex.test_context().clone();
		let owner = e.context.memory().0.unwrap();
		let parts = e.repartition_exchange_batch(&batch, 3, &key).unwrap();
		let expected = executor()
			.repartition_exchange_batch(&batch, 3, &key)
			.unwrap();
		assert_eq!(expected.len(), 3);
		let bytes = |i| {
			crate::exec::expr::adr0778::bytes(
				&expected[i..].iter().map(|(_, b, _)| b).collect::<Vec<_>>(),
			)
		};
		let slots = 3 * size_of::<usize>() as u64;
		assert_eq!(owner.snapshot().0, bytes(0) + slots);
		let mut iter = parts.into_iter();
		for (i, (partition, reference, _)) in expected.iter().enumerate() {
			let (index, batch, lease) = iter.next().unwrap();
			assert_eq!((index, &batch), (*partition, reference));
			drop(batch);
			drop(lease);
			if i == 0 {
				assert_eq!(owner.snapshot().0, bytes(1) + slots);
			}
		}
		drop(iter);
		assert_eq!(owner.snapshot().0, 0);
	}
	#[test]
	fn adr0780_group_lookup_vectors_on_repeated_hits_in_both_loops() {
		use crate::exec::expr::adr0778::refusal;
		for text in [true, false] {
			let nums = Arc::new(Int64Array::from(vec![2; 9])) as ArrayRef;
			let first = if text {
				Arc::new(StringArray::from(vec!["hello"; 9])) as ArrayRef
			} else {
				nums.clone()
			};
			let key = program(&[
				("x", 0, first.data_type().clone(), false),
				("y", 1, DataType::Int64, false),
			]);
			let input = RecordBatch::try_from_iter([("x", first), ("y", nums)]).unwrap();
			let bytes = 2 * if text {
				size_of::<GroupKeyRef>()
			} else {
				size_of::<GroupValue>()
			};
			let calls = [call(AggregateFunction::CountAll, None)];
			for shape in [GroupedFoldShape::RowAtATime, GroupedFoldShape::TwoPhase] {
				let cap = 1 << 22;
				let mut ex = local::LocalExecution::test_limit(cap)
					.with_registered_batches([&input])
					.unwrap();
				let mut e = executor();
				e.context = ex.test_context().clone();
				let mut groups = BoundGroupedAggregateGroups::new();
				let mut types = vec![];
				let memory = e.context.memory();
				let owner = memory.0.unwrap();
				let mut fold = |g: &mut BoundGroupedAggregateGroups| {
					e.fold_bound_grouped_aggregate_batch_configured(
						g,
						&mut types,
						&key,
						&calls,
						&input,
						shape,
						TwoPhaseEligibility::AllTyped,
					)
				};
				fold(&mut groups).unwrap();
				let baseline = owner.snapshot().0;
				for free in [bytes, bytes - 1] {
					let pressure = memory
						.reserve::<u8>((cap - baseline) as usize - free, "other worker")
						.unwrap();
					let result = fold(&mut groups);
					if free == bytes {
						result.unwrap();
						assert_eq!(owner.snapshot().1, cap)
					} else {
						refusal(result.unwrap_err(), "group lookup scratch", cap)
					}
					assert_eq!(owner.snapshot().0, cap - free as u64);
					drop(pressure);
				}
				assert_eq!(groups.len(), 1);
				drop(groups);
				assert_eq!(owner.snapshot().0, 0);
			}
		}
	}

	/// Folds `batches` under `shape` and returns each group's key and its states' `Debug` form, in
	/// sorted key order, plus the table (for its receipt and accounting).
	fn fold(
		shape: GroupedFoldShape,
		batches: &[RecordBatch],
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		configure: impl FnOnce(&mut BoundGroupedAggregateGroups),
	) -> Result<Vec<(Vec<GroupValue>, String)>, ExecutionError> {
		fold_with(
			&executor(),
			shape,
			batches,
			group_expr,
			aggr_expr,
			configure,
		)
	}

	/// `fold` on a given executor: quantile states are seeded per executor, so a comparison of
	/// quantile states shares one.
	fn fold_with(
		executor: &Executor,
		shape: GroupedFoldShape,
		batches: &[RecordBatch],
		group_expr: &BoundExprProgram,
		aggr_expr: &[BoundAggregateCall],
		configure: impl FnOnce(&mut BoundGroupedAggregateGroups),
	) -> Result<Vec<(Vec<GroupValue>, String)>, ExecutionError> {
		let mut groups = BoundGroupedAggregateGroups::new();
		configure(&mut groups);
		let mut group_types = Vec::new();
		for batch in batches {
			executor.fold_bound_grouped_aggregate_batch_configured(
				&mut groups,
				&mut group_types,
				group_expr,
				aggr_expr,
				batch,
				shape,
				// ADR 610's fixtures test the two-phase mechanics under ADR 610's rule.
				TwoPhaseEligibility::AllTyped,
			)?;
		}
		Ok(groups
			.finalize_sorted()?
			.iter()
			.map(|entry| (entry.key.to_vec(), format!("{:?}", entry.states)))
			.collect())
	}

	fn decimal(values: Vec<Option<i128>>) -> ArrayRef {
		Arc::new(
			Decimal128Array::from(values)
				.with_precision_and_scale(38, 2)
				.expect("decimal type"),
		)
	}

	fn kernel_schema() -> SchemaRef {
		Arc::new(Schema::new(vec![
			Field::new("flag", DataType::Utf8, true),
			Field::new("status", DataType::Utf8, true),
			Field::new("dec", DataType::Decimal128(38, 2), true),
			Field::new("int", DataType::Int64, true),
			Field::new("small", DataType::Int32, true),
			Field::new("float", DataType::Float64, true),
		]))
	}

	fn kernel_calls() -> Vec<BoundAggregateCall> {
		vec![
			call(
				AggregateFunction::Sum,
				Some(("dec", 2, DataType::Decimal128(38, 2))),
			),
			call(AggregateFunction::Sum, Some(("int", 3, DataType::Int64))),
			call(
				AggregateFunction::Sum,
				Some(("float", 5, DataType::Float64)),
			),
			call(
				AggregateFunction::Avg,
				Some(("dec", 2, DataType::Decimal128(38, 2))),
			),
			call(AggregateFunction::Avg, Some(("small", 4, DataType::Int32))),
			call(
				AggregateFunction::Avg,
				Some(("float", 5, DataType::Float64)),
			),
			call(AggregateFunction::CountAll, None),
			call(AggregateFunction::Count, Some(("int", 3, DataType::Int64))),
		]
	}

	fn kernel_batch(
		flags: &[&str],
		statuses: &[Option<&str>],
		dec: Vec<Option<i128>>,
		int: Vec<Option<i64>>,
		small: Vec<Option<i32>>,
		float: Vec<Option<f64>>,
	) -> RecordBatch {
		RecordBatch::try_new(
			kernel_schema(),
			vec![
				Arc::new(StringArray::from(flags.to_vec())),
				Arc::new(StringArray::from(statuses.to_vec())),
				decimal(dec),
				Arc::new(Int64Array::from(int)),
				Arc::new(Int32Array::from(small)),
				Arc::new(Float64Array::from(float)),
			],
		)
		.expect("kernel batch")
	}

	fn two_key_program() -> BoundExprProgram {
		program(&[
			("flag", 0, DataType::Utf8, true),
			("status", 1, DataType::Utf8, true),
		])
	}

	#[test]
	fn adr610_two_phase_matches_row_at_a_time_across_kernels_nulls_and_batches() {
		// Order-sensitive floats: 1e16 + 1 - 1e16 differs from 1e16 - 1e16 + 1, so a changed
		// per-group summation order would change the Debug form of the float totals.
		let batches = vec![
			kernel_batch(
				&["A", "N", "A", "R"],
				&[Some("F"), Some("O"), Some("F"), None],
				vec![Some(125), Some(-7), Some(990), Some(1)],
				vec![Some(1), Some(2), Some(3), Some(4)],
				vec![Some(10), Some(20), Some(30), Some(40)],
				vec![Some(1e16), Some(0.1), Some(1.0), Some(-0.0)],
			),
			// Nulls in every input column.
			kernel_batch(
				&["A", "N", "R", "A"],
				&[Some("F"), Some("O"), None, Some("F")],
				vec![None, Some(5), Some(6), Some(i64::MAX as i128)],
				vec![None, Some(-2), None, Some(9)],
				vec![Some(1), None, Some(3), None],
				vec![Some(-1e16), None, Some(f64::NAN), Some(0.2)],
			),
			kernel_batch(
				&["A", "Z"],
				&[Some("F"), Some("Z")],
				vec![Some(3), Some(4)],
				vec![Some(5), Some(6)],
				vec![Some(7), Some(8)],
				vec![Some(3.5), Some(1e-300)],
			),
		];
		let group_expr = two_key_program();
		let calls = kernel_calls();
		let row = fold(
			GroupedFoldShape::RowAtATime,
			&batches,
			&group_expr,
			&calls,
			|_| {},
		)
		.expect("row-at-a-time fold");
		let two = fold(
			GroupedFoldShape::TwoPhase,
			&batches,
			&group_expr,
			&calls,
			|_| {},
		)
		.expect("two-phase fold");
		assert_eq!(row, two);
		assert_eq!(row.len(), 4);
	}

	#[test]
	fn adr610_two_phase_ids_survive_growth_with_mid_batch_inserts_on_every_lookup_path() {
		let many = 3_000usize;
		let calls = vec![
			call(AggregateFunction::Sum, Some(("value", 1, DataType::Int64))),
			call(AggregateFunction::CountAll, None),
		];
		for (key_type, key_array) in [
			(
				DataType::Utf8,
				Arc::new(StringArray::from(
					(0..many)
						.map(|i| format!("k{}", i % 2_500))
						.collect::<Vec<_>>(),
				)) as ArrayRef,
			),
			(
				DataType::Int64,
				Arc::new(Int64Array::from(
					(0..many).map(|i| (i % 2_500) as i64).collect::<Vec<_>>(),
				)) as ArrayRef,
			),
		] {
			let schema = Arc::new(Schema::new(vec![
				Field::new("key", key_type.clone(), false),
				Field::new("value", DataType::Int64, false),
			]));
			let values: ArrayRef = Arc::new(Int64Array::from(
				(0..many).map(|i| i as i64).collect::<Vec<_>>(),
			));
			let batch = RecordBatch::try_new(schema, vec![key_array, values]).expect("batch");
			let group_expr = program(&[("key", 0, key_type.clone(), false)]);
			let batches = [batch.clone(), batch];
			let row = fold(
				GroupedFoldShape::RowAtATime,
				&batches,
				&group_expr,
				&calls,
				|_| {},
			)
			.expect("row-at-a-time fold");
			let two = fold(
				GroupedFoldShape::TwoPhase,
				&batches,
				&group_expr,
				&calls,
				|_| {},
			)
			.expect("two-phase fold");
			assert_eq!(row.len(), 2_500, "{key_type:?}");
			assert_eq!(row, two, "{key_type:?}");
		}
		// A two-UTF-8-key set, through whichever multi-key lookup this build's ADR 609 token names.
		{
			let flags = (0..many)
				.map(|i| format!("f{}", i % 50))
				.collect::<Vec<_>>();
			let statuses = (0..many)
				.map(|i| Some(format!("s{}", i % 60)))
				.collect::<Vec<_>>();
			let batch = RecordBatch::try_new(
				kernel_schema(),
				vec![
					Arc::new(StringArray::from(flags)),
					Arc::new(StringArray::from(statuses)),
					decimal((0..many).map(|i| Some(i as i128)).collect()),
					Arc::new(Int64Array::from(
						(0..many).map(|i| Some(i as i64)).collect::<Vec<_>>(),
					)),
					Arc::new(Int32Array::from(
						(0..many).map(|i| Some(i as i32)).collect::<Vec<_>>(),
					)),
					Arc::new(Float64Array::from(
						(0..many).map(|i| Some(i as f64)).collect::<Vec<_>>(),
					)),
				],
			)
			.expect("multi-key batch");
			let batches = [batch];
			let row = fold(
				GroupedFoldShape::RowAtATime,
				&batches,
				&two_key_program(),
				&kernel_calls(),
				|_| {},
			)
			.expect("row-at-a-time fold");
			let two = fold(
				GroupedFoldShape::TwoPhase,
				&batches,
				&two_key_program(),
				&kernel_calls(),
				|_| {},
			)
			.expect("two-phase fold");
			assert_eq!(row.len(), 300);
			assert_eq!(row, two);
		}
	}

	#[test]
	fn adr610_a_batch_with_any_per_row_aggregate_runs_row_at_a_time_whole() {
		let directory = std::env::temp_dir().join(format!(
			"adr610_eligibility_{}_{}.jsonl",
			std::process::id(),
			line!()
		));
		let _ = std::fs::remove_file(&directory);
		let batch = kernel_batch(
			&["A", "N"],
			&[Some("F"), Some("O")],
			vec![Some(1), Some(2)],
			vec![Some(1), Some(2)],
			vec![Some(1), Some(2)],
			vec![Some(1.0), Some(2.0)],
		);
		let calls = vec![
			call(AggregateFunction::Sum, Some(("int", 3, DataType::Int64))),
			call(AggregateFunction::Min, Some(("int", 3, DataType::Int64))),
		];
		let path = directory.clone();
		let row = fold(
			GroupedFoldShape::RowAtATime,
			&[batch.clone()],
			&two_key_program(),
			&calls,
			|_| {},
		)
		.expect("row-at-a-time");
		let two = fold(
			GroupedFoldShape::TwoPhase,
			&[batch],
			&two_key_program(),
			&calls,
			|groups| groups.arm_fold_kernel_receipt(path),
		)
		.expect("two-phase requested");
		assert_eq!(row, two);
		let receipt: serde_json::Value =
			serde_json::from_str(std::fs::read_to_string(&directory).expect("receipt").trim())
				.expect("json");
		let _ = std::fs::remove_file(&directory);
		assert_eq!(receipt["batches_two_phase"], 0);
		assert_eq!(receipt["batches_row_at_a_time"], 1);
		assert_eq!(receipt["aggregates"][0]["updates"]["per_row"], 2);
		assert_eq!(receipt["aggregates"][1]["updates"]["per_row"], 2);
		assert!(!fold_kernel::functions_may_be_typed(&[call(
			AggregateFunction::Min,
			Some(("int", 3, DataType::Int64))
		)]));
	}

	#[test]
	fn adr610_min_max_and_string_agg_each_run_the_batch_row_at_a_time() {
		let batch = kernel_batch(
			&["A", "N", "A"],
			&[Some("F"), Some("O"), Some("F")],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(5), None, Some(-4)],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(1.0), Some(2.0), Some(3.0)],
		);
		let sum = call(AggregateFunction::Sum, Some(("int", 3, DataType::Int64)));
		let string_agg = BoundAggregateCall {
			function: AggregateFunction::StringAgg(Box::new(crate::ir::StringAggCall {
				separator: ",".into(),
				descending: vec![],
			})),
			args: program(&[("status", 1, DataType::Utf8, true)]),
		};
		for (label, other) in [
			(
				"MIN",
				call(AggregateFunction::Min, Some(("int", 3, DataType::Int64))),
			),
			(
				"MAX",
				call(AggregateFunction::Max, Some(("int", 3, DataType::Int64))),
			),
			("STRING_AGG", string_agg),
		] {
			let calls = vec![sum.clone(), other];
			assert!(!fold_kernel::functions_may_be_typed(&calls), "{label}");
			let path = std::env::temp_dir().join(format!(
				"adr610_exclusion_{label}_{}.jsonl",
				std::process::id()
			));
			let _ = std::fs::remove_file(&path);
			let executor = executor();
			let row = fold_with(
				&executor,
				GroupedFoldShape::RowAtATime,
				&[batch.clone()],
				&two_key_program(),
				&calls,
				|_| {},
			)
			.expect("row-at-a-time");
			let receipt_path = path.clone();
			let two = fold_with(
				&executor,
				GroupedFoldShape::TwoPhase,
				&[batch.clone()],
				&two_key_program(),
				&calls,
				|groups| groups.arm_fold_kernel_receipt(receipt_path),
			)
			.expect("two-phase requested");
			assert_eq!(row, two, "{label}");
			let receipt: serde_json::Value =
				serde_json::from_str(std::fs::read_to_string(&path).expect("receipt").trim())
					.expect("json");
			let _ = std::fs::remove_file(&path);
			assert_eq!(receipt["batches_two_phase"], 0, "{label}");
			assert_eq!(receipt["batches_row_at_a_time"], 1, "{label}");
			for aggregate in receipt["aggregates"].as_array().expect("aggregates") {
				assert_eq!(aggregate["state_kind"], "not_selected", "{label}");
				assert_eq!(aggregate["updates"]["per_row"], 3, "{label}");
			}
		}
	}

	#[test]
	fn adr610_an_untypeable_call_list_builds_no_template_even_with_a_receipt() {
		let path = std::env::temp_dir().join(format!(
			"adr610_quantile_{}_{}.jsonl",
			std::process::id(),
			line!()
		));
		let _ = std::fs::remove_file(&path);
		let batch = kernel_batch(
			&["A", "N", "A"],
			&[Some("F"), Some("O"), Some("F")],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(1.0), Some(2.0), Some(3.0)],
		);
		let calls = vec![
			call(AggregateFunction::Sum, Some(("int", 3, DataType::Int64))),
			call(
				AggregateFunction::ApproxQuantile(0.5),
				Some(("float", 5, DataType::Float64)),
			),
		];
		let executor = executor();
		let plain = fold_with(
			&executor,
			GroupedFoldShape::RowAtATime,
			&[batch.clone()],
			&two_key_program(),
			&calls,
			|_| {},
		)
		.expect("row-at-a-time, no receipt");
		let receipt_path = path.clone();
		let armed = fold_with(
			&executor,
			GroupedFoldShape::TwoPhase,
			&[batch],
			&two_key_program(),
			&calls,
			|groups| groups.arm_fold_kernel_receipt(receipt_path),
		)
		.expect("two-phase requested, receipt armed");
		assert_eq!(plain, armed, "a quantile call list folds as today");
		let receipt: serde_json::Value =
			serde_json::from_str(std::fs::read_to_string(&path).expect("receipt").trim())
				.expect("json");
		let _ = std::fs::remove_file(&path);
		assert_eq!(receipt["batches_two_phase"], 0);
		assert_eq!(receipt["batches_row_at_a_time"], 1);
		for aggregate in receipt["aggregates"].as_array().expect("aggregates") {
			// No template was built: the state kind is not selected, not read from a state.
			assert_eq!(aggregate["state_kind"], "not_selected");
			assert_eq!(aggregate["updates"]["per_row"], 3);
		}
	}

	#[test]
	fn adr610_receipt_names_q01_shaped_kernels_and_counts_every_row() {
		let path = std::env::temp_dir().join(format!(
			"adr610_receipt_{}_{}.jsonl",
			std::process::id(),
			line!()
		));
		let _ = std::fs::remove_file(&path);
		let batch = kernel_batch(
			&["A", "N", "A"],
			&[Some("F"), Some("O"), Some("F")],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(1), Some(2), Some(3)],
			vec![Some(1.0), Some(2.0), Some(3.0)],
		);
		let calls = vec![
			call(
				AggregateFunction::Sum,
				Some(("dec", 2, DataType::Decimal128(38, 2))),
			),
			call(
				AggregateFunction::Avg,
				Some(("dec", 2, DataType::Decimal128(38, 2))),
			),
			call(AggregateFunction::CountAll, None),
		];
		let receipt_path = path.clone();
		fold(
			GroupedFoldShape::TwoPhase,
			&[batch.clone(), batch],
			&two_key_program(),
			&calls,
			|groups| groups.arm_fold_kernel_receipt(receipt_path),
		)
		.expect("two-phase fold");
		let receipt: serde_json::Value =
			serde_json::from_str(std::fs::read_to_string(&path).expect("receipt").trim())
				.expect("json");
		let _ = std::fs::remove_file(&path);
		assert_eq!(receipt["kind"], "grouped_fold_kernel_instance");
		assert_eq!(receipt["rows_folded"], 6);
		assert_eq!(receipt["batches_two_phase"], 2);
		assert_eq!(receipt["batches_row_at_a_time"], 0);
		assert_eq!(receipt["aggregates"][0]["state_kind"], "SumInt");
		assert_eq!(
			receipt["aggregates"][0]["updates"]["typed:sum_int_decimal128"],
			6
		);
		assert_eq!(receipt["aggregates"][1]["state_kind"], "AvgDecimal");
		assert_eq!(
			receipt["aggregates"][1]["updates"]["typed:avg_decimal_decimal128"],
			6
		);
		assert_eq!(receipt["aggregates"][2]["updates"]["typed:count_star"], 6);
		assert!(receipt["aggregates"][0]["updates"].get("per_row").is_none());
		assert_eq!(receipt["group_ids_peak_capacity_bytes"], 12);

		// An unwritable receipt path is a finalize error.
		let missing = std::env::temp_dir()
			.join("adr610_no_such_directory")
			.join("r.jsonl");
		let batch = kernel_batch(
			&["A"],
			&[Some("F")],
			vec![Some(1)],
			vec![Some(1)],
			vec![Some(1)],
			vec![Some(1.0)],
		);
		assert!(
			fold(
				GroupedFoldShape::TwoPhase,
				&[batch],
				&two_key_program(),
				&calls,
				|groups| { groups.arm_fold_kernel_receipt(missing) }
			)
			.is_err()
		);
	}

	#[test]
	fn adr610_two_overflowing_aggregates_are_named_by_each_order() {
		let huge = 9 * 10i128.pow(37);
		// SUM(a) overflows at row 3, AVG(b) at row 1: row-major meets AVG's overflow first,
		// aggregate-major meets SUM's.
		let schema = Arc::new(Schema::new(vec![
			Field::new("flag", DataType::Utf8, true),
			Field::new("status", DataType::Utf8, true),
			Field::new("a", DataType::Decimal128(38, 0), true),
			Field::new("b", DataType::Decimal128(38, 0), true),
		]));
		let column = |values: Vec<i128>| -> ArrayRef {
			Arc::new(
				Decimal128Array::from(values)
					.with_precision_and_scale(38, 0)
					.expect("decimal"),
			)
		};
		let batch = RecordBatch::try_new(
			schema,
			vec![
				Arc::new(StringArray::from(vec!["A"; 4])),
				Arc::new(StringArray::from(vec!["F"; 4])),
				column(vec![1, 1, huge, huge]),
				column(vec![huge, huge, 1, 1]),
			],
		)
		.expect("batch");
		let calls = vec![
			call(
				AggregateFunction::Sum,
				Some(("a", 2, DataType::Decimal128(38, 0))),
			),
			call(
				AggregateFunction::Avg,
				Some(("b", 3, DataType::Decimal128(38, 0))),
			),
		];
		let message =
			|shape| match fold(shape, &[batch.clone()], &two_key_program(), &calls, |_| {}) {
				Err(ExecutionError::Kernel { message }) => message,
				other => panic!("expected an overflow, got {other:?}"),
			};
		assert_eq!(
			message(GroupedFoldShape::RowAtATime),
			"decimal AVG overflow"
		);
		assert_eq!(message(GroupedFoldShape::TwoPhase), "integer SUM overflow");
	}

	/// The table's resident bytes after folding `batches` under `shape` with no budget.
	fn resident_after(
		shape: GroupedFoldShape,
		batches: &[RecordBatch],
		calls: &[BoundAggregateCall],
	) -> u64 {
		let executor = executor();
		let mut groups = BoundGroupedAggregateGroups::new();
		let mut group_types = Vec::new();
		for batch in batches {
			executor
				.fold_bound_grouped_aggregate_batch_configured(
					&mut groups,
					&mut group_types,
					&two_key_program(),
					calls,
					batch,
					shape,
					TwoPhaseEligibility::AllTyped,
				)
				.expect("unbudgeted fold");
		}
		groups.peak_resident_bytes()
	}

	#[test]
	fn adr610_a_later_insert_failure_precedes_an_earlier_overflow_only_two_phase() {
		let huge = 9 * 10i128.pow(37);
		let calls = vec![call(
			AggregateFunction::Sum,
			Some(("dec", 2, DataType::Decimal128(38, 2))),
		)];
		// Row 1 overflows group A's SUM; row 2 inserts group B.
		let failing = kernel_batch(
			&["A", "A", "B"],
			&[Some("F"), Some("F"), Some("F")],
			vec![Some(huge), Some(huge), Some(1)],
			vec![Some(1); 3],
			vec![Some(1); 3],
			vec![Some(1.0); 3],
		);
		// The same shape without overflow and without group B: the budget admits exactly this.
		let admitted = kernel_batch(
			&["A", "A", "A"],
			&[Some("F"), Some("F"), Some("F")],
			vec![Some(1), Some(1), Some(1)],
			vec![Some(1); 3],
			vec![Some(1); 3],
			vec![Some(1.0); 3],
		);
		let budget = resident_after(GroupedFoldShape::TwoPhase, &[admitted], &calls);
		let error = |shape| {
			fold(
				shape,
				&[failing.clone()],
				&two_key_program(),
				&calls,
				|groups| groups.set_growth_budget_bytes(Some(budget)),
			)
			.expect_err("fails under both shapes")
		};
		assert!(
			matches!(error(GroupedFoldShape::RowAtATime), ExecutionError::Kernel { ref message } if message == "integer SUM overflow"),
		);
		assert!(
			matches!(
				error(GroupedFoldShape::TwoPhase),
				ExecutionError::BudgetExhausted { .. }
			),
			"two-phase inserts group B before any update"
		);
	}

	#[test]
	fn adr610_the_group_id_buffer_can_be_refused_where_row_at_a_time_fits() {
		let calls = vec![call(AggregateFunction::CountAll, None)];
		let one = kernel_batch(
			&["A"],
			&[Some("F")],
			vec![Some(1)],
			vec![Some(1)],
			vec![Some(1)],
			vec![Some(1.0)],
		);
		let wide = kernel_batch(
			&["A"; 512],
			&[Some("F"); 512],
			vec![Some(1); 512],
			vec![Some(1); 512],
			vec![Some(1); 512],
			vec![Some(1.0); 512],
		);
		let batches = [one, wide];
		let with_budget = |shape, budget: u64| {
			fold(shape, &batches, &two_key_program(), &calls, |groups| {
				groups.set_growth_budget_bytes(Some(budget))
			})
		};
		// The smallest budget row-at-a-time folds and finalizes under (its guards include projected
		// requests above the resident peak), found by bisection.
		let (mut refused, mut admitted) = (0u64, 1u64 << 24);
		assert!(with_budget(GroupedFoldShape::RowAtATime, admitted).is_ok());
		while admitted - refused > 1 {
			let middle = refused + (admitted - refused) / 2;
			match with_budget(GroupedFoldShape::RowAtATime, middle) {
				Ok(_) => admitted = middle,
				Err(_) => refused = middle,
			}
		}
		// Plus the first batch's one-id buffer: two-phase fits its first batch and is refused only
		// when the 512-row batch grows the buffer.
		let budget = admitted + std::mem::size_of::<u32>() as u64;
		with_budget(GroupedFoldShape::RowAtATime, budget).expect("row-at-a-time fits");
		match with_budget(GroupedFoldShape::TwoPhase, budget) {
			Err(ExecutionError::BudgetExhausted {
				producer,
				requested,
				available,
				..
			}) => {
				assert_eq!(producer, "generic bound grouped-fold hash table");
				assert!(
					requested.get() >= available.get() + 2_000,
					"the 512-row buffer is refused"
				);
			}
			other => panic!("expected the group-id buffer's budget refusal, got {other:?}"),
		}
	}
}

#[cfg(test)]
mod adr611_eligibility_tests {
	use super::*;
	use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
	use crate::storage::InMemoryStorageScan;
	use arrow::datatypes::Field;

	fn column(name: &str, ordinal: u32, data_type: DataType) -> BoundExprProgram {
		let mut builder = BoundExprProgramBuilder::new();
		let column = builder.append_column(ResolvedColumn {
			name: ColumnName(name.to_string()),
			ordinal: ColumnOrdinal(ordinal),
			data_type,
			nullable: true,
			pbc_eligible: false,
		});
		builder.push_root(column);
		builder.build()
	}

	fn call(function: AggregateFunction) -> BoundAggregateCall {
		BoundAggregateCall {
			function,
			args: column("value", 1, DataType::Int64),
		}
	}

	fn batch() -> RecordBatch {
		RecordBatch::try_new(
			Arc::new(Schema::new(vec![
				Field::new("key", DataType::Utf8, true),
				Field::new("value", DataType::Int64, true),
			])),
			vec![
				Arc::new(StringArray::from(vec!["a", "b", "a", "c"])),
				Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])),
			],
		)
		.expect("batch")
	}

	/// Folds one batch under `shape` and `rule` with the receipt armed; returns the sorted groups'
	/// states and the receipt line.
	fn fold(
		executor: &Executor,
		shape: GroupedFoldShape,
		rule: TwoPhaseEligibility,
		calls: &[BoundAggregateCall],
	) -> (Vec<(Vec<GroupValue>, String)>, serde_json::Value) {
		let path = std::env::temp_dir().join(format!(
			"adr611_{}_{:?}_{:?}_{}.jsonl",
			std::process::id(),
			rule,
			shape,
			calls.len()
		));
		let _ = std::fs::remove_file(&path);
		let mut groups = BoundGroupedAggregateGroups::new();
		groups.arm_fold_kernel_receipt(path.clone());
		let mut group_types = Vec::new();
		executor
			.fold_bound_grouped_aggregate_batch_configured(
				&mut groups,
				&mut group_types,
				&column("key", 0, DataType::Utf8),
				calls,
				&batch(),
				shape,
				rule,
			)
			.expect("fold");
		let entries = groups
			.finalize_sorted()
			.expect("finalize")
			.iter()
			.map(|entry| (entry.key.to_vec(), format!("{:?}", entry.states)))
			.collect();
		let receipt = serde_json::from_str(std::fs::read_to_string(&path).expect("receipt").trim())
			.expect("json");
		let _ = std::fs::remove_file(&path);
		(entries, receipt)
	}

	#[test]
	fn adr611_eligibility_reason_per_rule_and_call_count() {
		use EligibilityReason::{BelowAggregateMinimum, Eligible, UntypedCallList};
		use TwoPhaseEligibility::{AllTyped, AtLeastTwoTyped};
		for calls in [0, 1, 2, 8] {
			assert_eq!(
				EligibilityReason::of(AllTyped, true, calls),
				Eligible,
				"{calls}"
			);
			assert_eq!(
				EligibilityReason::of(AllTyped, false, calls),
				UntypedCallList,
				"{calls}"
			);
			assert_eq!(
				EligibilityReason::of(AtLeastTwoTyped, false, calls),
				UntypedCallList,
				"{calls}"
			);
			let expected = if calls >= 2 {
				Eligible
			} else {
				BelowAggregateMinimum
			};
			assert_eq!(
				EligibilityReason::of(AtLeastTwoTyped, true, calls),
				expected,
				"{calls}"
			);
		}
	}

	#[test]
	fn adr611_each_reason_is_receipted_and_both_rules_fold_identically() {
		use TwoPhaseEligibility::{AllTyped, AtLeastTwoTyped};
		let executor = executor();
		let one = vec![call(AggregateFunction::Sum)];
		let two = vec![call(AggregateFunction::Sum), call(AggregateFunction::Count)];
		let untyped = vec![call(AggregateFunction::Sum), call(AggregateFunction::Min)];
		let row_at_a_time = |calls: &[BoundAggregateCall]| {
			fold(&executor, GroupedFoldShape::RowAtATime, AllTyped, calls).0
		};
		for (label, calls, rule, reason, two_phase) in [
			// A typed one-aggregate list is eligible under ADR 610's rule...
			("one, all_typed", &one, AllTyped, "eligible", true),
			// ...and below the minimum under ADR 611's.
			(
				"one, at_least_two",
				&one,
				AtLeastTwoTyped,
				"below_aggregate_minimum",
				false,
			),
			("two, all_typed", &two, AllTyped, "eligible", true),
			("two, at_least_two", &two, AtLeastTwoTyped, "eligible", true),
			// A fallback for an untypeable call (MIN beside SUM) is untyped under either rule,
			// never the minimum.
			(
				"untyped, all_typed",
				&untyped,
				AllTyped,
				"untyped_call_list",
				false,
			),
			(
				"untyped, at_least_two",
				&untyped,
				AtLeastTwoTyped,
				"untyped_call_list",
				false,
			),
		] {
			let (entries, receipt) = fold(&executor, GroupedFoldShape::TwoPhase, rule, calls);
			assert_eq!(
				entries,
				row_at_a_time(calls),
				"{label}: identical groups and states"
			);
			let rule_name = match rule {
				AllTyped => "all_typed",
				AtLeastTwoTyped => "at_least_two_typed",
			};
			assert_eq!(receipt["eligibility_rule"], rule_name, "{label}");
			assert_eq!(receipt["eligibility_reasons"][reason], 1, "{label}");
			assert_eq!(
				receipt["eligibility_reasons"]
					.as_object()
					.expect("reasons")
					.len(),
				1,
				"{label}: one reason for the one batch"
			);
			assert_eq!(
				receipt["batches_two_phase"],
				u64::from(two_phase),
				"{label}"
			);
			assert_eq!(
				receipt["batches_row_at_a_time"],
				u64::from(!two_phase),
				"{label}"
			);
		}
	}

	fn executor() -> Executor {
		Executor::new(Arc::new(InMemoryStorageScan {
			table_data: RecordBatch::new_empty(Arc::new(Schema::empty())),
		}))
	}
}

#[cfg(test)]
pub(super) mod adr0779 {
	use super::*;
	use crate::exec::local::{LocalCancel, memory::QueryMemory};
	use WindowFrameBound::{CurrentRow, Following, Preceding};
	use WindowFrameUnit::{Groups, Range, Rows};
	use std::mem::size_of;

	type Step = (usize, &'static str);
	type Slice = Option<(usize, usize)>;
	// Unrelated live state forces the refusal to name the combined request.
	const OTHER: usize = 73;

	fn refusal(err: ExecutionError, step: Step, limit: usize) {
		match err {
			ExecutionError::BudgetExhausted {
				dimension: BudgetDimension::Memory,
				producer,
				requested,
				available,
				..
			} => {
				assert_eq!(producer, step.1);
				assert_eq!(
					(requested.get(), available.get()),
					((OTHER + step.0) as u64, limit as u64)
				);
			}
			err => panic!("expected memory refusal at {step:?}, got {err:?}"),
		}
	}

	// Each entry describes a simultaneous set of allocations, independently
	// of the production ledger. A limit can observe each new high-water mark.
	// At exact fit for an intermediate step, execution must reach the next one.
	fn check<T>(
		steps: &[Step],
		live: usize,
		run: impl Fn(&LocalCancel) -> Result<T, ExecutionError>,
		inspect: impl Fn(&T),
	) {
		let mut records = Vec::new();
		for &step in steps {
			if records.last().is_none_or(|prior: &Step| prior.0 < step.0) {
				records.push(step);
			}
		}
		assert!(!records.is_empty());
		for (i, &step) in records.iter().enumerate().rev() {
			for short in [1, 0] {
				let limit = OTHER + step.0 - short;
				let owner = QueryMemory::new(limit as u64);
				let cancel = LocalCancel::with_memory(&owner);
				let other = Memory(Some(&owner)).reserve::<u8>(OTHER, "other").unwrap();
				let expected = records.get(i + 1 - short);
				let result = run(&cancel);
				match (result, expected) {
					(Ok(_), Some(next)) => {
						panic!("missing refusal for {next:?}, combined limit {limit}")
					}
					(Err(error), Some(&next)) => refusal(error, next, limit),
					(Err(error), None) => panic!("exact fit refused at {step:?}: {error:?}"),
					(Ok(output), None) => {
						inspect(&output);
						assert_eq!(
							owner.snapshot().0,
							(OTHER + live) as u64,
							"wrong surviving owner"
						);
						drop(output);
					}
				}
				let (used, peak, leases) = owner.snapshot();
				assert_eq!((used, leases), (OTHER as u64, 0));
				assert!(peak <= limit as u64);
				if short == 0 {
					assert_eq!(peak, limit as u64, "never held {step:?}");
				}
				drop(other);
				assert_eq!(owner.snapshot().0, 0);
			}
		}
	}

	fn bytes(arrays: &[&dyn Array]) -> usize {
		let mut seen = std::collections::HashSet::new();
		for a in arrays {
			let data = a.to_data();
			for b in data.buffers().iter().chain(a.nulls().map(|n| n.buffer())) {
				seen.insert((b.data_ptr(), b.capacity()));
			}
		}
		seen.into_iter().map(|(_, n)| n).sum()
	}

	struct Partition {
		n: usize,
		first: Vec<bool>,
		edges: Vec<bool>,
		start: Vec<usize>,
		end: Vec<usize>,
		lo: Vec<usize>,
		hi: Vec<usize>,
	}
	impl Partition {
		fn new(n: usize, peers: usize) -> Self {
			Self {
				n,
				first: (0..n).map(|i| i == 0).collect(),
				edges: (0..n).map(|i| i + 1 == n || (i + 1) % peers == 0).collect(),
				start: vec![0; n],
				end: vec![n - 1; n],
				lo: (0..n).map(|i| i / peers * peers).collect(),
				hi: (0..n)
					.map(|i| ((i / peers + 1) * peers).min(n) - 1)
					.collect(),
			}
		}
		fn range<'a>(&'a self, key: Option<&'a ArrayRef>) -> RangeWindowInputs<'a> {
			RangeWindowInputs {
				sorted_key: key,
				descending: false,
				nulls_first: false,
				peer_start: &self.lo,
				peer_end: &self.hi,
			}
		}
	}
	fn frame(unit: WindowFrameUnit) -> WindowFrame {
		WindowFrame {
			unit,
			start: CurrentRow,
			end: CurrentRow,
		}
	}

	fn aggregate(
		p: &Partition,
		fun: AggregateFunction,
		input: Option<ArrayRef>,
		frame: Option<WindowFrame>,
		expected: ArrayRef,
		mut steps: Vec<Step>,
		retained: usize,
	) {
		// The fixed-width output moves a Vec<T>. Validity uses a compact
		// byte vector allocated on the first NULL, with no all-valid slack.
		let n = p.n;
		let width = expected.data_type().primitive_width().unwrap();
		let valid = if expected.null_count() > 0 {
			n.div_ceil(8)
		} else {
			0
		};
		steps.push((retained + n * width, "window values"));
		if valid != 0 {
			steps.push((retained + n * width + valid, "window validity"));
		}
		let execute = |token: Option<&LocalCancel>| {
			execute_window_aggregate(
				&fun,
				input.as_ref(),
				frame.as_ref(),
				Some(&p.range(None)),
				&p.first,
				&p.edges,
				&p.start,
				&p.end,
				n,
				expected.data_type(),
				token,
			)
		};
		let server = execute(None).unwrap();
		assert_eq!(server.to_data(), expected.to_data());
		check(
			&steps,
			n * width + valid,
			|c| execute(Some(c)),
			|column| {
				assert_eq!(column.to_data(), expected.to_data());
				assert_eq!(bytes(&[column.as_ref()]), n * width + valid);
			},
		);
	}

	#[test]
	fn one_large_peer_run() {
		let n = 65537;
		aggregate(
			&Partition::new(n, n),
			AggregateFunction::CountAll,
			None,
			None,
			Arc::new(Int64Array::from(vec![n as i64; n])),
			vec![],
			0,
		);
	}
	#[test]
	fn singleton_peers() {
		let n = 4097;
		aggregate(
			&Partition::new(n, 1),
			AggregateFunction::CountAll,
			None,
			None,
			Arc::new(Int64Array::from_iter_values(1..=n as i64)),
			vec![],
			0,
		);
	}
	#[test]
	fn ties_share_nullable_running_max() {
		let a = vec![None, None, Some(3.0f32), None, Some(2.0)];
		aggregate(
			&Partition::new(5, 2),
			AggregateFunction::Max,
			Some(Arc::new(Float32Array::from(a))),
			None,
			Arc::new(Float32Array::from(vec![
				None,
				None,
				Some(3.0),
				Some(3.0),
				Some(3.0),
			])),
			vec![],
			0,
		);
	}
	#[test]
	fn rows_first_null_in_second_bitmap_byte() {
		let n = 17;
		let values = Int32Array::from_iter((0..n).map(|i| (i != 9).then_some(i as i32)));
		aggregate(
			&Partition::new(n, 1),
			AggregateFunction::Min,
			Some(Arc::new(values.clone())),
			Some(frame(Rows)),
			Arc::new(values),
			vec![],
			0,
		);
	}
	#[test]
	fn empty_rows_sum_is_null() {
		let n = 13;
		let f = WindowFrame {
			unit: Rows,
			start: Following(WindowFrameDelta::Rows(1)),
			end: Following(WindowFrameDelta::Rows(1)),
		};
		let expected = Int64Array::from_iter((0..n).map(|i| (i + 1 < n).then_some((i + 1) as i64)));
		aggregate(
			&Partition::new(n, 1),
			AggregateFunction::Sum,
			Some(Arc::new(Int64Array::from_iter_values(0..n as i64))),
			Some(f),
			Arc::new(expected),
			vec![],
			0,
		);
	}
	#[test]
	fn empty_rows_count_is_zero() {
		let n = 13;
		let f = WindowFrame {
			unit: Rows,
			start: Preceding(WindowFrameDelta::Rows(1)),
			end: Preceding(WindowFrameDelta::Rows(1)),
		};
		aggregate(
			&Partition::new(n, 1),
			AggregateFunction::CountAll,
			None,
			Some(f),
			Arc::new(Int64Array::from_iter_values(
				(0..n).map(|i| i64::from(i > 0)),
			)),
			vec![],
			0,
		);
	}
	#[test]
	fn decimal_peer_average_rounds_away_from_zero() {
		let decimal = |v: Vec<i128>| {
			Arc::new(
				Decimal128Array::from(v)
					.with_precision_and_scale(15, 2)
					.unwrap(),
			) as ArrayRef
		};
		let n = 4;
		aggregate(
			&Partition::new(n, 2),
			AggregateFunction::Avg,
			Some(decimal(vec![1, 2, -1, -2])),
			Some(frame(Range)),
			decimal(vec![2, 2, -2, -2]),
			vec![(n * size_of::<Slice>(), "window slices")],
			n * size_of::<Slice>(),
		);
	}
	#[test]
	fn integer_sum_overflow_releases_unfinished_column() {
		let p = Partition::new(2, 1);
		let input = Arc::new(Int64Array::from(vec![i64::MAX, 1])) as ArrayRef;
		let owner = QueryMemory::new(16);
		let c = LocalCancel::with_memory(&owner);
		let result = execute_window_aggregate(
			&AggregateFunction::Sum,
			Some(&input),
			None,
			None,
			&p.first,
			&p.edges,
			&p.start,
			&p.end,
			2,
			&DataType::Int64,
			Some(&c),
		);
		assert!(
			matches!(result,Err(ExecutionError::Kernel{ref message}) if message=="integer SUM result does not fit Int64")
		);
		assert_eq!(owner.snapshot(), (0, 16, 0));
	}

	// The repeat loop calls after_append once per block under cfg(test).
	// Count rows even after cancellation to catch a check only after the run.
	#[derive(Default)]
	struct Repeat {
		token: Option<LocalCancel>,
		appended: usize,
		fired_at: Option<usize>,
	}
	thread_local! {static REPEAT:std::cell::RefCell<Repeat>=Default::default();}
	struct Armed;
	impl Armed {
		fn new(token: &LocalCancel) -> Self {
			REPEAT.with_borrow_mut(|r| {
				assert!(r.token.is_none());
				r.token = Some(token.clone());
			});
			Self
		}
	}
	impl Drop for Armed {
		fn drop(&mut self) {
			REPEAT.with_borrow_mut(|r| *r = Repeat::default());
		}
	}
	pub(in crate::exec) fn after_append(n: usize) {
		REPEAT.with_borrow_mut(|r| {
			let Some(token) = &r.token else { return };
			r.appended += n;
			if r.fired_at.is_none() && r.appended > local::CHECK_INTERVAL {
				r.fired_at = Some(r.appended);
				token.cancel();
			}
		});
	}

	#[test]
	fn cancel_inside_one_repeat() {
		let n = local::CHECK_INTERVAL * 8;
		let p = Partition::new(n, n);
		let owner = QueryMemory::new((OTHER + 8 * n) as u64);
		let other = Memory(Some(&owner)).reserve::<u8>(OTHER, "other").unwrap();
		let token = LocalCancel::with_memory(&owner);
		let guard = Armed::new(&token);
		let result = execute_window_aggregate(
			&AggregateFunction::CountAll,
			None,
			None,
			None,
			&p.first,
			&p.edges,
			&p.start,
			&p.end,
			n,
			&DataType::Int64,
			Some(&token),
		);
		let (fired, appended) = REPEAT.with_borrow(|r| (r.fired_at, r.appended));
		drop(guard);
		assert_eq!(owner.snapshot().0, OTHER as u64);
		let at = fired.expect("repeat trigger never fired");
		assert!(at > local::CHECK_INTERVAL && at <= 2 * local::CHECK_INTERVAL);
		assert!(
			appended - at <= local::CHECK_INTERVAL,
			"too many rows appended after cancellation"
		);
		assert!(matches!(
			result,
			Err(ExecutionError::Storage(
				crate::error::StorageError::Cancelled
			))
		));
		drop(other);
		assert_eq!(owner.snapshot().0, 0);
	}

	#[test]
	fn trigger_is_disarmed_on_unwind() {
		let c = LocalCancel::new();
		// Drop the probe after Armed on the same unwinding thread.
		struct Probe<'a>(&'a mut bool);
		impl Drop for Probe<'_> {
			fn drop(&mut self) {
				after_append(local::CHECK_INTERVAL + 1);
				*self.0 = REPEAT.with_borrow(|r| r.token.is_none() && r.appended == 0);
			}
		}
		let mut reset = false;
		std::thread::scope(|scope| {
			let worker = scope.spawn(|| {
				let _probe = Probe(&mut reset);
				let _guard = Armed::new(&c);
				panic!("guard test")
			});
			assert!(worker.join().is_err());
		});
		assert!(reset && !c.is_cancelled());
	}

	// Both edge vectors start at four slots and double. During growth
	// the old vector stays live beside the full replacement.
	fn groups(p: &Partition) -> Vec<Step> {
		let word = size_of::<usize>();
		let ids = p.n * word;
		let mut steps = vec![(ids, "window group ids")];
		let mut capacity = 0;
		for group in 0..p.edges.iter().filter(|&&x| x).count() {
			if group == capacity {
				let next = (capacity * 2).max(4);
				steps.push((ids + (capacity * 2 + next) * word, "window group starts"));
				steps.push((ids + (capacity + 2 * next) * word, "window group ends"));
				capacity = next;
			}
		}
		steps.push((
			ids + 2 * capacity * word + p.n * size_of::<Slice>(),
			"window slices",
		));
		steps
	}
	#[test]
	fn groups_edge_growth_and_returned_slices() {
		let p = Partition::new(35, 2);
		let f = WindowFrame {
			unit: Groups,
			start: Preceding(WindowFrameDelta::Groups(1)),
			end: CurrentRow,
		};
		check(
			&groups(&p),
			p.n * size_of::<Slice>(),
			|c| groups_frame_slices(&f, &p.edges, &p.start, &p.end, p.n, Some(c)),
			|slices| {
				for i in 0..p.n {
					assert_eq!(slices[i], Some((p.lo[i].saturating_sub(2), p.hi[i])));
				}
			},
		);
	}
	#[test]
	fn groups_singletons_and_float_min() {
		let p = Partition::new(33, 1);
		let a: ArrayRef = Arc::new(Float64Array::from_iter_values(
			(0..p.n).map(|i| i as f64 - 5.5),
		));
		aggregate(
			&p,
			AggregateFunction::Min,
			Some(a.clone()),
			Some(frame(Groups)),
			a,
			groups(&p),
			p.n * size_of::<Slice>(),
		);
	}

	fn encoding(a: &ArrayRef) -> usize {
		let converter =
			arrow::row::RowConverter::new(vec![arrow::row::SortField::new(a.data_type().clone())])
				.unwrap();
		converter
			.convert_columns(std::slice::from_ref(a))
			.unwrap()
			.size()
	}
	fn offsets(v: ScalarValue) -> WindowFrame {
		WindowFrame {
			unit: Range,
			start: Preceding(WindowFrameDelta::Range(v.clone())),
			end: Following(WindowFrameDelta::Range(v)),
		}
	}

	fn range_offsets(temporal: bool, nulls: Option<bool>) {
		let n = 257;
		let mut p = Partition::new(n, 1);
		let start = if nulls == Some(true) { 2 } else { 0 };
		let end = if nulls == Some(false) { n - 2 } else { n };
		if let Some(first) = nulls {
			let i = if first { 0 } else { n - 2 };
			p.lo[i + 1] = i;
			p.hi[i] = i + 1;
		}
		let (key, delta): (ArrayRef, ScalarValue) = if temporal {
			(
				Arc::new(Date32Array::from_iter_values(1..=n as i32)),
				ScalarValue::Interval(Some(86_400_000_000_000)),
			)
		} else {
			(
				Arc::new(Int64Array::from_iter(
					(0..n).map(|i| (start..end).contains(&i).then_some(i as i64)),
				)),
				ScalarValue::Int32(Some(1)),
			)
		};
		let literal = expr::literal_array(&delta, n).unwrap();
		let encoded = encoding(&key);
		let mut steps = vec![(encoded, "window range key")];
		for (i, (op, site)) in [
			(expr::ArithmeticOp::Sub, "window range lower"),
			(expr::ArithmeticOp::Add, "window range upper"),
		]
		.into_iter()
		.enumerate()
		{
			let prior = (i + 1) * encoded;
			let base = prior + bytes(&[literal.as_ref()]);
			steps.push((base, "window range offset"));
			let cast_bytes = if temporal {
				0
			} else {
				let cast = evaluate_cast(&literal, &DataType::Int64).unwrap();
				let cost = bytes(&[cast.as_ref()]);
				steps.push((base + cost, "window range right cast"));
				cost
			};
			let value =
				expr::evaluate_unbound_arithmetic(op, key.clone(), literal.clone()).unwrap();
			assert_eq!(encoding(&value), encoded);
			assert_eq!(value.null_count(), key.null_count());
			let values = bytes(&[value.as_ref()]);
			steps.push((base + cast_bytes + values, "window range arithmetic"));
			// Casts are dead after arithmetic. The offset and bound die after encoding.
			steps.push((base + values + encoded, site));
		}
		let slices = n * size_of::<Slice>();
		steps.push((3 * encoded + slices, "window slices"));
		let f = offsets(delta);
		let mut range = p.range(Some(&key));
		range.nulls_first = nulls.unwrap_or(false);
		let execute = |token: Option<&LocalCancel>| {
			range_frame_slices(&f, &range, &p.start, &p.end, n, token)
		};
		let inspect = |s: &[Slice]| {
			for i in 0..n {
				let expected = if key.is_null(i) {
					(p.lo[i], p.hi[i])
				} else {
					(i.saturating_sub(1).max(start), (i + 1).min(end - 1))
				};
				assert_eq!(s[i], Some(expected));
			}
		};
		inspect(&execute(None).unwrap());
		check(&steps, slices, |c| execute(Some(c)), |s| inspect(s));
	}

	#[test]
	fn range_both_bounds_and_mixed_integer_offset() {
		range_offsets(false, None);
	}
	#[test]
	fn range_date_plus_and_minus_one_day() {
		range_offsets(true, None);
	}
	#[test]
	fn range_nulls_first_peers() {
		range_offsets(false, Some(true));
	}
	#[test]
	fn range_nulls_last_peers() {
		range_offsets(false, Some(false));
	}

	#[test]
	fn two_range_casts_overlap_arithmetic_before_encoding_error() {
		let n = 129;
		let p = Partition::new(n, 1);
		let key = Arc::new(Int32Array::from_iter_values(0..n as i32)) as ArrayRef;
		let delta = ScalarValue::Float32(Some(1.0));
		let literal = expr::literal_array(&delta, n).unwrap();
		let left = evaluate_cast(&key, &DataType::Float64).unwrap();
		let right = evaluate_cast(&literal, &DataType::Float64).unwrap();
		let value = expr::evaluate_unbound_arithmetic(
			expr::ArithmeticOp::Sub,
			key.clone(),
			literal.clone(),
		)
		.unwrap();
		let base = encoding(&key) + bytes(&[literal.as_ref()]);
		let a = base + bytes(&[left.as_ref()]);
		let b = a + bytes(&[right.as_ref()]);
		let peak = b + bytes(&[value.as_ref()]);
		let f = offsets(delta);
		// The converter still expects the Int32 key type. Only the exact
		// arithmetic budget reaches that error. No slices can escape.
		check(
			&[
				(a, "window range left cast"),
				(b, "window range right cast"),
				(peak, "window range arithmetic"),
			],
			0,
			|c| match range_frame_slices(&f, &p.range(Some(&key)), &p.start, &p.end, n, Some(c)) {
				Err(ExecutionError::Compute(err))
					if err.to_string().contains("column schema mismatch") =>
				{
					Ok(())
				}
				Err(e) => Err(e),
				Ok(_) => panic!("wrong bound type accepted"),
			},
			|_| {},
		);
	}

	#[test]
	fn range_overflow_releases_key_offset_and_cast() {
		let n = 9;
		let p = Partition::new(n, 1);
		let key = Arc::new(Int64Array::from(vec![i64::MIN; n])) as ArrayRef;
		let delta = ScalarValue::Int32(Some(1));
		let lit = expr::literal_array(&delta, n).unwrap();
		let cast = evaluate_cast(&lit, &DataType::Int64).unwrap();
		let peak = encoding(&key) + bytes(&[lit.as_ref(), cast.as_ref()]);
		let f = offsets(delta);
		check(
			&[(peak, "window range right cast")],
			0,
			|c| match range_frame_slices(&f, &p.range(Some(&key)), &p.start, &p.end, n, Some(c)) {
				Err(ExecutionError::Kernel { message }) if message.contains("overflow") => Ok(()),
				Err(e) => Err(e),
				Ok(_) => panic!("overflow accepted"),
			},
			|_| {},
		);
	}

	#[test]
	fn default_value_positions_survive_peer_resolution() {
		let p = Partition::new(35, 3);
		let values = Arc::new(Int64Array::from_iter_values(0..35)) as ArrayRef;
		let end = (0..35)
			.map(|i| Some((i / 3 * 3 + 2).min(34)))
			.collect::<Vec<_>>();
		value_in(
			&p,
			ValueFunction::FirstValue,
			values.clone(),
			None,
			false,
			&[Some(0); 35],
		);
		value_in(&p, ValueFunction::LastValue, values, None, false, &end);
	}

	#[test]
	fn rows_value_positions_preserve_empty_edges() {
		let p = Partition::new(17, 1);
		let f = WindowFrame {
			unit: Rows,
			start: Following(WindowFrameDelta::Rows(1)),
			end: Following(WindowFrameDelta::Rows(2)),
		};
		let values = Arc::new(Int64Array::from_iter_values(0..17)) as ArrayRef;
		let first = (0..17)
			.map(|i| (i < 16).then_some(i + 1))
			.collect::<Vec<_>>();
		let last = (0..17)
			.map(|i| (i < 16).then_some((i + 2).min(16)))
			.collect::<Vec<_>>();
		value_in(
			&p,
			ValueFunction::FirstValue,
			values.clone(),
			Some(f.clone()),
			false,
			&first,
		);
		value_in(&p, ValueFunction::LastValue, values, Some(f), false, &last);
	}

	#[test]
	fn range_value_positions_hold_slices_with_index() {
		value(
			ValueFunction::FirstValue,
			nullable(),
			Some(frame(Range)),
			false,
			&[Some(0), Some(0), Some(2), Some(2), Some(4), Some(4)],
		);
	}

	#[test]
	fn lag_zero_offset_has_no_edge_bits() {
		value(
			ValueFunction::Lag {
				offset: 0,
				default: Some(ScalarValue::Int64(Some(37))),
			},
			nullable(),
			None,
			false,
			&[Some(0), Some(1), Some(2), Some(3), Some(4), Some(5)],
		);
	}
	#[test]
	fn lag_take_shares_prepaid_validity_after_index_drop() {
		let n = 65;
		let input = Arc::new(Int64Array::from_iter_values(1..=n as i64)) as ArrayRef;
		let fun = ValueFunction::Lag {
			offset: 1,
			default: None,
		};
		let targets = (0..n)
			.map(|row: usize| row.checked_sub(1))
			.collect::<Vec<_>>();
		value(fun, input, None, false, &targets);
	}

	#[test]
	fn unzipped_value_bytes_match_source3() {
		use arrow::buffer::NullBuffer;
		let p = Partition::new(11, 2);
		let plain = Arc::new(Int64Array::from_iter_values(1..=11)) as ArrayRef;
		let nullable = Arc::new(Int64Array::new(
			(1..=11).collect::<Vec<_>>().into(),
			Some(NullBuffer::from(
				(0..11).map(|i| i % 4 != 1).collect::<Vec<_>>(),
			)),
		)) as ArrayRef;
		let lag = ValueFunction::Lag {
			offset: 1,
			default: None,
		};
		let rows = WindowFrame {
			unit: Rows,
			start: Following(WindowFrameDelta::Rows(1)),
			end: Following(WindowFrameDelta::Rows(2)),
		};
		// A missing position stores index zero. Even though the result is
		// NULL, take copies the first value into the physical slot.
		let shifted = [1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
		let following = [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 1];
		let owner = QueryMemory::new(1 << 20);
		let cancel = LocalCancel::with_memory(&owner);
		for (fun, a, frame, bits, values) in [
			(&lag, &plain, None, [0xfe, 0x07], shifted),
			(&lag, &nullable, None, [0xba, 0x03], shifted),
			(
				&ValueFunction::FirstValue,
				&plain,
				Some(&rows),
				[0xff, 0x03],
				following,
			),
		] {
			for token in [None, Some(&cancel)] {
				let out = execute_window_value(
					fun,
					a,
					frame,
					&p.range(None),
					&p.edges,
					&p.start,
					&p.end,
					p.n,
					a.data_type(),
					false,
					token,
				)
				.unwrap();
				assert_eq!(out.nulls().unwrap().inner().values(), &bits);
				let data = out.as_any().downcast_ref::<Int64Array>().unwrap();
				assert_eq!(data.values().as_ref(), &values);
				drop(out);
				let (used, _, leases) = owner.snapshot();
				assert_eq!((used, leases), (0, 0));
			}
		}
	}

	#[test]
	fn lag_value_bytes_match_source3() {
		use arrow::buffer::NullBuffer;
		let p = Partition::new(11, 2);
		let run = |input: ArrayRef, default| {
			execute_window_value(
				&ValueFunction::Lag {
					offset: 1,
					default: Some(default),
				},
				&input,
				None,
				&p.range(None),
				&p.edges,
				&p.start,
				&p.end,
				p.n,
				input.data_type(),
				false,
				None,
			)
			.unwrap()
			.array
		};
		// The slots behind NULLs deliberately hold nonzero values. Arrow take
		// copies those slots, and ordered IPC includes them and the validity tail.
		let valid = || {
			Some(NullBuffer::from(
				(0..11).map(|i| i % 4 != 1).collect::<Vec<_>>(),
			))
		};
		let ints = || {
			Arc::new(Int64Array::new(
				(1..=11).collect::<Vec<_>>().into(),
				valid(),
			)) as ArrayRef
		};
		let scalar = run(ints(), ScalarValue::Int32(Some(-7)));
		assert_eq!(scalar.nulls().unwrap().inner().values(), &[0xbb, 0x03]);
		assert_eq!(
			scalar
				.as_any()
				.downcast_ref::<Int64Array>()
				.unwrap()
				.values()
				.as_ref(),
			&[-7, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
		);
		let null = run(ints(), ScalarValue::Int64(None));
		assert_eq!(null.nulls().unwrap().inner().values(), &[0xba, 0x03]);
		assert_eq!(
			null.as_any()
				.downcast_ref::<Int64Array>()
				.unwrap()
				.values()
				.as_ref(),
			&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
		);
		let decimal = run(
			Arc::new(
				Decimal128Array::new((1..=11).collect::<Vec<_>>().into(), valid())
					.with_precision_and_scale(15, 2)
					.unwrap(),
			),
			ScalarValue::Decimal128 {
				value: Some(-139),
				precision: 15,
				scale: 2,
			},
		);
		assert_eq!(decimal.nulls().unwrap().inner().values(), &[0xbb, 0x03]);
		assert_eq!(
			decimal
				.as_any()
				.downcast_ref::<Decimal128Array>()
				.unwrap()
				.values()
				.as_ref(),
			&[-139, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
		);
		let text = run(
			Arc::new(StringArray::from(vec![
				Some("a"),
				None,
				Some("β"),
				Some(""),
				Some("a"),
				None,
				Some("β"),
				Some(""),
				Some("a"),
				None,
				Some("β"),
			])),
			ScalarValue::Utf8(Some("z".into())),
		);
		let text = text.as_any().downcast_ref::<StringArray>().unwrap();
		assert_eq!(text.nulls().unwrap().inner().values(), &[0xbb, 0x03]);
		assert_eq!(text.value_offsets(), &[0, 1, 2, 2, 4, 4, 5, 5, 7, 7, 8, 8]);
		assert_eq!(text.value_data(), "zaβaβa".as_bytes());
	}

	#[test]
	fn invalid_default_cast_even_with_zero_offset() {
		let input = nullable();
		let p = Partition::new(input.len(), 2);
		for offset in [0, 1] {
			let fun = ValueFunction::Lag {
				offset,
				default: Some(ScalarValue::Utf8(Some("not an integer".to_owned()))),
			};
			let owner = QueryMemory::new(1 << 20);
			let cancel = LocalCancel::with_memory(&owner);
			for token in [None, Some(&cancel)] {
				let err = execute_window_value(
					&fun,
					&input,
					None,
					&p.range(None),
					&p.edges,
					&p.start,
					&p.end,
					p.n,
					input.data_type(),
					false,
					token,
				)
				.err()
				.expect("a supplied default must be cast even if every target is in range");
				let ExecutionError::InvalidExpression { message } = err else {
					panic!("wrong cast error {err:?}")
				};
				assert_eq!(
					message,
					r#"CAST to Int64: "not an integer" is not a valid Int64"#
				);
				let (used, _, leases) = owner.snapshot();
				assert_eq!((used, leases), (0, 0));
			}
		}
	}
	#[test]
	fn null_default_keeps_null_targets() {
		value(
			ValueFunction::Lag {
				offset: 1,
				default: Some(ScalarValue::Int32(None)),
			},
			nullable(),
			None,
			false,
			&[None, Some(0), Some(1), Some(2), Some(3), Some(4)],
		);
	}

	fn value(
		fun: ValueFunction,
		source: ArrayRef,
		f: Option<WindowFrame>,
		ignore: bool,
		expected_targets: &[Option<usize>],
	) {
		let p = Partition::new(source.len(), 2);
		value_in(&p, fun, source, f, ignore, expected_targets);
	}
	fn value_in(
		p: &Partition,
		fun: ValueFunction,
		source: ArrayRef,
		f: Option<WindowFrame>,
		ignore: bool,
		expected_targets: &[Option<usize>],
	) {
		let n = source.len();
		let data = n * size_of::<u32>();
		let mut steps = vec![(data, "window index")];
		let default = match &fun {
			ValueFunction::Lag { default, .. } | ValueFunction::Lead { default, .. } => {
				default.as_ref()
			}
			_ => {
				match f.as_ref().map(|frame| &frame.unit) {
					Some(Groups) => steps.extend(
						groups(p)
							.into_iter()
							.map(|(size, site)| (data + size, site)),
					),
					Some(Range) => steps.push((data + n * size_of::<Slice>(), "window slices")),
					Some(Rows) | None => {}
				}
				None
			}
		};
		let index_bytes = if expected_targets.contains(&None) {
			let bytes = data + n.div_ceil(8);
			let slices = if matches!(f.as_ref().map(|frame| &frame.unit), Some(Groups | Range)) {
				n * size_of::<Slice>()
			} else {
				0
			};
			steps.push((bytes + slices, "window index validity"));
			bytes
		} else {
			data
		};
		assert_eq!(expected_targets.len(), n);
		// Build independent reference arrays from hand-enumerated targets.
		// Count physical capacity including validity, shared buffers only once.
		// Unlike Arrow's iterator collect, the direct builder owns exact-size
		// values and validity bits. A non-null primitive take may share these bits.
		let indices = expected_targets
			.iter()
			.map(|v| v.unwrap_or(0) as u32)
			.collect::<Vec<_>>();
		let nulls = (data != index_bytes).then(|| {
			let mut bits = vec![0u8; n.div_ceil(8)];
			for (row, target) in expected_targets.iter().enumerate() {
				if target.is_some() {
					bits[row / 8] |= 1 << (row % 8);
				}
			}
			arrow::buffer::NullBuffer::new(arrow::buffer::BooleanBuffer::new(bits.into(), 0, n))
		});
		let idx = UInt32Array::new(indices.into(), nulls);
		assert_eq!(bytes(&[&idx]), index_bytes);
		let taken = take(&source, &idx, None).unwrap();
		if source.data_type() == &DataType::Int64
			&& source.null_count() == 0
			&& idx.null_count() > 0
		{
			assert_eq!(
				idx.nulls().unwrap().buffer().data_ptr(),
				taken.nulls().unwrap().buffer().data_ptr()
			);
		}
		steps.push((bytes(&[&idx, taken.as_ref()]), "window take"));
		let expected = if let Some(v) = default {
			let literal = expr::literal_array(v, n).unwrap();
			steps.push((
				bytes(&[&idx, taken.as_ref(), literal.as_ref()]),
				"window default",
			));
			let fill = if literal.data_type() != source.data_type() {
				let cast = evaluate_cast(&literal, source.data_type()).unwrap();
				steps.push((
					bytes(&[&idx, taken.as_ref(), literal.as_ref(), cast.as_ref()]),
					"window default cast",
				));
				cast
			} else {
				literal
			};
			// Arrow inverts validity in whole u64 words. Without nulls the
			// all-false mask uses Arrow's zeroed allocation instead.
			let mask_bytes = if data == index_bytes {
				arrow::buffer::BooleanBuffer::new_unset(n)
					.inner()
					.capacity()
			} else {
				n.div_ceil(64) * size_of::<u64>()
			};
			let mask: BooleanArray = expected_targets.iter().map(|i| Some(i.is_none())).collect();
			steps.push((
				bytes(&[&idx, taken.as_ref(), fill.as_ref()]) + mask_bytes,
				"window edge mask",
			));
			let zipped =
				arrow::compute::kernels::zip::zip(&mask, &fill.as_ref(), &taken.as_ref()).unwrap();
			steps.push((
				bytes(&[taken.as_ref(), fill.as_ref(), zipped.as_ref()]) + mask_bytes,
				"window zip",
			));
			zipped
		} else {
			taken
		};
		let execute = |token: Option<&LocalCancel>| {
			execute_window_value(
				&fun,
				&source,
				f.as_ref(),
				&p.range(None),
				&p.edges,
				&p.start,
				&p.end,
				n,
				source.data_type(),
				ignore,
				token,
			)
		};
		assert_eq!(execute(None).unwrap().to_data(), expected.to_data());
		check(
			&steps,
			bytes(&[expected.as_ref()]),
			|c| execute(Some(c)),
			|result| {
				assert_eq!(result.to_data(), expected.to_data());
			},
		);
	}
	fn nullable() -> ArrayRef {
		Arc::new(Int64Array::from(vec![
			None,
			Some(10),
			Some(20),
			None,
			Some(40),
			Some(50),
		]))
	}

	#[test]
	fn first_default_frame_skips_initial_null() {
		value(
			ValueFunction::FirstValue,
			nullable(),
			None,
			true,
			&[Some(1); 6],
		);
	}
	#[test]
	fn last_groups_ties_ignore_nulls() {
		value(
			ValueFunction::LastValue,
			nullable(),
			Some(frame(Groups)),
			true,
			&[Some(1), Some(1), Some(2), Some(2), Some(5), Some(5)],
		);
	}
	#[test]
	fn nth_rows_empty_and_short_frames() {
		let f = WindowFrame {
			unit: Rows,
			start: Following(WindowFrameDelta::Rows(1)),
			end: Following(WindowFrameDelta::Rows(3)),
		};
		value(
			ValueFunction::NthValue { n: 2 },
			nullable(),
			Some(f),
			true,
			&[Some(2), Some(4), Some(5), Some(5), None, None],
		);
	}
	#[test]
	fn lead_cast_default_only_fills_edges() {
		value(
			ValueFunction::Lead {
				offset: 2,
				default: Some(ScalarValue::Int32(Some(-1))),
			},
			nullable(),
			None,
			false,
			&[Some(2), Some(3), Some(4), Some(5), None, None],
		);
	}
	#[test]
	fn lag_nullable_index_no_default() {
		value(
			ValueFunction::Lag {
				offset: 2,
				default: None,
			},
			nullable(),
			None,
			true,
			&[None, None, None, Some(1), Some(1), Some(2)],
		);
	}
	fn strings() -> ArrayRef {
		let s = "a".repeat(1024);
		Arc::new(StringArray::from(vec![
			Some(s.as_str()),
			None,
			Some("b"),
			Some("c"),
			Some("d"),
			None,
		]))
	}
	#[test]
	fn lead_wide_take_holds_nullable_index() {
		let s = "d".repeat(1024);
		value(
			ValueFunction::Lead {
				offset: 1,
				default: None,
			},
			Arc::new(StringArray::from(vec![
				None,
				Some(s.as_str()),
				Some("e"),
				None,
			])),
			None,
			false,
			&[Some(1), Some(2), Some(3), None],
		);
	}
	#[test]
	fn lag_literal_mask_zip_and_copied_validity() {
		value(
			ValueFunction::Lag {
				offset: 1,
				default: Some(ScalarValue::Utf8(Some("z".repeat(80)))),
			},
			strings(),
			None,
			false,
			&[None, Some(0), Some(1), Some(2), Some(3), Some(4)],
		);
	}
	#[test]
	fn default_literal_and_cast_live_together() {
		// The cast must be large enough to set its own peak even with
		// a nullable index and the later mask.
		let n = 257usize;
		let expected = (0..n).map(|i| i.checked_sub(2)).collect::<Vec<_>>();
		value(
			ValueFunction::Lag {
				offset: 2,
				default: Some(ScalarValue::Int32(Some(-7))),
			},
			Arc::new(Int64Array::from_iter_values(0..n as i64)),
			None,
			false,
			&expected,
		);
	}

	#[test]
	fn multiple_columns_transfer_once_and_early_drop() {
		use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
		use arrow::datatypes::Field;
		let n = 65usize;
		let source = Arc::new(Int64Array::from_iter_values((0..n as i64).rev())) as ArrayRef;
		let input = RecordBatch::try_from_iter([("v", source.clone())]).unwrap();
		let alias = input.slice(0, n);
		let mut b = BoundExprProgramBuilder::new();
		let root = b.append_column(ResolvedColumn {
			name: ColumnName("v".into()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int64,
			nullable: false,
			pbc_eligible: false,
		});
		b.push_root(root);
		let prior = Preceding(WindowFrameDelta::Rows(1));
		let calls = [
			BoundWindowCall {
				function: WindowFunction::Rank,
				arg: None,
				frame: None,
				ignore_nulls: false,
			},
			BoundWindowCall {
				function: WindowFunction::Aggregate(AggregateFunction::CountAll),
				arg: None,
				frame: None,
				ignore_nulls: false,
			},
			BoundWindowCall {
				function: WindowFunction::Aggregate(AggregateFunction::Sum),
				arg: Some(b.build()),
				frame: Some(WindowFrame {
					unit: Rows,
					start: prior.clone(),
					end: prior,
				}),
				ignore_nulls: false,
			},
		];
		let schema = Arc::new(Schema::new(
			["v", "rank", "count", "prior"]
				.map(|name| Field::new(name, DataType::Int64, name == "prior"))
				.to_vec(),
		));
		let index = lexsort_to_indices(
			&[SortColumn {
				values: source,
				options: Some(SortOptions {
					descending: false,
					nulls_first: false,
				}),
			}],
			None,
		)
		.unwrap();
		let sorted = take(input.column(0), &index, None).unwrap();
		let arg = take(input.column(0), &index, None).unwrap();
		let fixed = n * (3 * size_of::<bool>() + 4 * size_of::<usize>() + 3 * size_of::<i64>());
		let live = bytes(&[sorted.as_ref()]) + 3 * n * 8 + n.div_ceil(8);
		let peak = OTHER
			+ bytes(&[&index, sorted.as_ref(), arg.as_ref()])
			+ fixed
			+ 3 * n * 8
			+ n.div_ceil(8);
		for limit in [peak, peak - 1] {
			let mut execution = local::LocalExecution::test_limit(limit as u64)
				.with_registered_batches([&input])
				.unwrap();
			let ctx = execution.test_context();
			let memory = ctx.memory();
			let owner = memory.0.unwrap();
			let other = memory.reserve::<u8>(OTHER, "other").unwrap();
			let result = execute_window(
				input.schema(),
				std::slice::from_ref(&alias),
				&BoundExprProgram::empty(),
				&[],
				&calls,
				&schema,
				ctx.task_budget,
				ctx.cancel(),
				memory,
			);
			if limit == peak {
				let result = result.expect("exact output capacity must admit all columns");
				assert_eq!(result.len(), 1);
				assert_eq!(result[0].column(0), &sorted);
				for (ordinal, value) in [(1, 1), (2, n as i64)] {
					let a = result[0]
						.column(ordinal)
						.as_any()
						.downcast_ref::<Int64Array>()
						.unwrap();
					assert!(a.iter().all(|v| v == Some(value)));
				}
				let sums = result[0]
					.column(3)
					.as_any()
					.downcast_ref::<Int64Array>()
					.unwrap();
				assert_eq!(sums.null_count(), 1);
				assert!(
					sums.iter()
						.eq((0..n).map(|i| i.checked_sub(1).map(|j| j as i64)))
				);
				assert_eq!(owner.snapshot().0, (OTHER + live) as u64);
				assert_eq!(owner.snapshot().1, peak as u64);
				let mut cursor = result.consume();
				let (batch, held) = cursor.next().unwrap();
				drop(cursor);
				assert_eq!(owner.snapshot().0, (OTHER + live) as u64);
				let extra = memory.batch(&batch, "downstream").unwrap();
				drop(held);
				assert_eq!(owner.snapshot().0, (OTHER + live) as u64);
				drop((batch, extra));
			} else {
				let Err(err) = result else {
					panic!("published partial window")
				};
				refusal(err, (peak - OTHER, "window validity"), limit);
				assert!(owner.snapshot().1 <= limit as u64);
			}
			assert_eq!(owner.snapshot().0, OTHER as u64);
			drop(other);
			assert_eq!(owner.snapshot().0, 0);
		}
	}

	#[test]
	fn failed_second_edge_growth_keeps_old_capacity_in_request() {
		// Group five expands starts and then ends, both from four to eight.
		// Stop on the latter while starts has eight, ends still has four,
		// and the replacement asks for eight more. Earlier IDs remain live.
		let p = Partition::new(5, 1);
		let amount = (5 + 8 + 4 + 8) * size_of::<usize>();
		let f = frame(Groups);
		for short in [1, 0] {
			let limit = OTHER + amount - short;
			let owner = QueryMemory::new(limit as u64);
			let cancel = LocalCancel::with_memory(&owner);
			let other = Memory(Some(&owner)).reserve::<u8>(OTHER, "other").unwrap();
			let Err(err) = groups_frame_slices(&f, &p.edges, &p.start, &p.end, p.n, Some(&cancel))
			else {
				panic!("GROUPS grew both edge vectors without paying for the replacement")
			};
			if short == 1 {
				refusal(err, (amount, "window group ends"), limit);
			} else {
				let next = (5 + 8 + 8) * size_of::<usize>() + 5 * size_of::<Slice>();
				refusal(err, (next, "window slices"), limit);
				assert_eq!(owner.snapshot().1, limit as u64);
			}
			assert_eq!(owner.snapshot().0, OTHER as u64);
			drop(other);
			assert_eq!(owner.snapshot().0, 0);
		}
	}
	fn column_program(a: &ArrayRef) -> BoundExprProgram {
		use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
		let mut b = BoundExprProgramBuilder::new();
		let root = b.append_column(ResolvedColumn {
			name: ColumnName("v".into()),
			ordinal: ColumnOrdinal(0),
			data_type: a.data_type().clone(),
			nullable: true,
			pbc_eligible: false,
		});
		b.push_root(root);
		b.build()
	}

	fn compare_peer(a: &ArrayRef, fun: AggregateFunction, out: DataType, error: Option<&str>) {
		let batch = RecordBatch::try_from_iter([("v", a.clone())]).unwrap();
		let executor = Executor::new(Arc::new(crate::storage::InMemoryStorageScan {
			table_data: batch.clone(),
		}));
		let args = if matches!(fun, AggregateFunction::CountAll) {
			BoundExprProgram::empty()
		} else {
			column_program(a)
		};
		let call = BoundAggregateCall {
			function: fun.clone(),
			args,
		};
		let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
			"out",
			out.clone(),
			true,
		)]));
		let one = executor.bound_global_aggregate(&[batch], &[call], &schema);
		let p = Partition::new(a.len(), a.len());
		let peer = execute_window_aggregate(
			&fun,
			Some(a),
			None,
			None,
			&p.first,
			&p.edges,
			&p.start,
			&p.end,
			p.n,
			&out,
			None,
		);
		if let Some(expected) = error {
			for e in [one.err().unwrap(), peer.err().unwrap()] {
				match e {
					ExecutionError::Kernel { message }
					| ExecutionError::InvalidExpression { message } => assert_eq!(message, expected),
					other => panic!("unexpected error {other:?}"),
				}
			}
			return;
		}
		let one = one.unwrap();
		let expected = take(one[0].column(0), &UInt32Array::from(vec![0u32; p.n]), None).unwrap();
		let peer = peer.unwrap();
		assert_eq!(
			peer.to_data(),
			expected.to_data(),
			"{fun:?} {:?}",
			a.data_type()
		);
		if a.len() == 2 && matches!(fun, AggregateFunction::Min | AggregateFunction::Max) {
			// The sole non-null input must survive, including NaN payload and -0.0.
			let width = out.primitive_width().unwrap();
			assert_eq!(
				&peer.to_data().buffers()[0].as_slice()[..width],
				&a.to_data().buffers()[0].as_slice()[width..]
			);
		}
		if matches!(a.data_type(), DataType::Decimal128(..)) && a.null_count() != a.len() {
			let values = peer.as_any().downcast_ref::<Decimal128Array>();
			match fun {
				AggregateFunction::Sum => {
					assert_eq!(peer.data_type(), &DataType::Decimal128(2, 1));
					assert_eq!(values.unwrap().value(0), -197);
				}
				AggregateFunction::Avg => {
					assert_eq!(peer.data_type(), &DataType::Decimal128(6, 5));
					assert_eq!(values.unwrap().value(0), -985000);
				}
				_ => {}
			}
		}
		// Check the bit pattern even for NaN payloads and signed zeros.
		if matches!(out, DataType::Float32 | DataType::Float64) && expected.null_count() == 0 {
			assert_eq!(
				peer.to_data().buffers()[0].as_slice(),
				expected.to_data().buffers()[0].as_slice()
			);
		}
	}

	#[test]
	fn explicit_frame_rejects_unsupported_input_before_output() {
		let p = Partition::new(2, 1);
		let a = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
		for (fun, expected) in [
			(
				AggregateFunction::Min,
				"MIN does not support input type Utf8",
			),
			(
				AggregateFunction::Avg,
				"AVG does not support input type Utf8",
			),
		] {
			for unit in [Rows, Range, Groups] {
				let result = execute_window_aggregate(
					&fun,
					Some(&a),
					Some(&frame(unit)),
					Some(&p.range(None)),
					&p.first,
					&p.edges,
					&p.start,
					&p.end,
					p.n,
					&DataType::Utf8,
					None,
				);
				let Err(ExecutionError::InvalidExpression { message }) = result else {
					panic!("expected invalid input")
				};
				assert_eq!(message, expected);
			}
		}
	}
	#[test]
	fn peer_conversions_match_global_aggregate() {
		use AggregateFunction::{Avg, Count, CountAll, Max, Min, Sum};
		let decimal = Arc::new(
			Decimal128Array::from(vec![Some(-99), None, Some(-98)])
				.with_precision_and_scale(2, 1)
				.unwrap(),
		) as ArrayRef;
		let inputs: [ArrayRef; 5] = [
			Arc::new(Int32Array::from(vec![None, Some(7), Some(-4)])),
			Arc::new(Int64Array::from(vec![None, Some(7), Some(-4)])),
			Arc::new(Float32Array::from(vec![None, Some(7.25), Some(-4.5)])),
			Arc::new(Float64Array::from(vec![None, Some(7.25), Some(-4.5)])),
			decimal.clone(),
		];
		for a in &inputs {
			let nulls = arrow::array::new_null_array(a.data_type(), 3);
			for fun in [CountAll, Count, Sum, Avg, Min, Max] {
				let out =
					aggregate_kernel::stable_output_data_type(&fun, Some(a.data_type())).unwrap();
				for input in [a, &nulls] {
					compare_peer(input, fun.clone(), out.clone(), None);
				}
			}
		}
		for v in [f64::from_bits(0x7ff8000000000007), -0.0] {
			for a in [
				Arc::new(Float32Array::from(vec![None, Some(v as f32)])) as ArrayRef,
				Arc::new(Float64Array::from(vec![None, Some(v)])),
			] {
				for fun in [Min, Max] {
					compare_peer(&a, fun, a.data_type().clone(), None);
				}
			}
		}
		// SUM above keeps -197 in Decimal128(2,1), while AVG checks precision.
		compare_peer(
			&decimal,
			Avg,
			DataType::Decimal128(1, 1),
			Some("AVG decimal result does not fit output precision"),
		);
		compare_peer(&inputs[0], Sum, DataType::Float64, None);
		compare_peer(
			&inputs[0],
			Sum,
			DataType::Int32,
			Some("cannot materialize SumInt { total: 3, seen: true } as SUM output Int32"),
		);
	}

	fn two_partitions() -> Partition {
		let mut p = Partition::new(10, 2);
		p.first[4] = true;
		p.start[4..].fill(4);
		p.end[..4].fill(3);
		p
	}
	#[test]
	fn peer_reset_across_partitions() {
		let p = two_partitions();
		let a = Arc::new(Int32Array::from(vec![1; 10])) as ArrayRef;
		aggregate(
			&p,
			AggregateFunction::Sum,
			Some(a),
			None,
			Arc::new(Int64Array::from(vec![2, 2, 4, 4, 2, 2, 4, 4, 6, 6])),
			vec![],
			0,
		);
	}
	#[test]
	fn group_ids_across_partitions() {
		let p = two_partitions();
		let f = WindowFrame {
			unit: Groups,
			start: Preceding(WindowFrameDelta::Groups(1)),
			end: CurrentRow,
		};
		check(
			&groups(&p),
			p.n * size_of::<Slice>(),
			|c| groups_frame_slices(&f, &p.edges, &p.start, &p.end, p.n, Some(c)),
			|s| {
				for i in 0..p.n {
					assert_eq!(
						s[i],
						Some((p.lo[i].saturating_sub(2).max(p.start[i]), p.hi[i]))
					);
				}
			},
		);
	}

	#[test]
	fn aggregate_then_lag_and_first_transfer_value_columns() {
		transfer_value_columns(WindowFunction::Aggregate(AggregateFunction::CountAll));
	}

	#[test]
	fn rank_and_values_without_aggregate_keep_batch_lease() {
		transfer_value_columns(WindowFunction::Rank);
	}

	fn transfer_value_columns(first_call: WindowFunction) {
		use arrow::datatypes::Field;
		let n = 257usize;
		let source = Arc::new(Int64Array::from_iter_values((0..n as i64).rev())) as ArrayRef;
		let input = RecordBatch::try_from_iter([("v", source.clone())]).unwrap();
		let calls = [
			BoundWindowCall {
				function: first_call,
				arg: None,
				frame: None,
				ignore_nulls: false,
			},
			BoundWindowCall {
				function: WindowFunction::Value(ValueFunction::Lag {
					offset: 1,
					default: None,
				}),
				arg: Some(column_program(&source)),
				frame: None,
				ignore_nulls: false,
			},
			BoundWindowCall {
				function: WindowFunction::Value(ValueFunction::FirstValue),
				arg: Some(column_program(&source)),
				frame: None,
				ignore_nulls: false,
			},
		];
		let schema = Arc::new(Schema::new(
			["v", "prior", "lag", "first"]
				.map(|name| Field::new(name, DataType::Int64, true))
				.to_vec(),
		));
		let index = lexsort_to_indices(
			&[SortColumn {
				values: source,
				options: Some(SortOptions {
					descending: false,
					nulls_first: false,
				}),
			}],
			None,
		)
		.unwrap();
		let sorted = take(input.column(0), &index, None).unwrap();
		let arg = take(input.column(0), &index, None).unwrap();
		let mut valid = vec![0xffu8; n.div_ceil(8)];
		valid[0] = 0xfe;
		valid[n / 8] = 1;
		let lag_index = UInt32Array::new(
			(0..n as u32)
				.map(|i| i.saturating_sub(1))
				.collect::<Vec<_>>()
				.into(),
			Some(arrow::buffer::NullBuffer::new(
				arrow::buffer::BooleanBuffer::new(valid.into(), 0, n),
			)),
		);
		let lag = take(&arg, &lag_index, None).unwrap();
		let first = take(&arg, &UInt32Array::from(vec![0u32; n]), None).unwrap();
		let fixed = n * (3 * size_of::<bool>() + 4 * size_of::<usize>() + 3 * size_of::<i64>());
		let live = bytes(&[sorted.as_ref(), lag.as_ref(), first.as_ref()]) + n * 8;
		let peak = OTHER
			+ bytes(&[
				&index,
				sorted.as_ref(),
				arg.as_ref(),
				lag.as_ref(),
				first.as_ref(),
			])
			+ fixed
			+ n * (8 + size_of::<u32>());
		for limit in [peak, peak - 1] {
			let mut execution = local::LocalExecution::test_limit(limit as u64)
				.with_registered_batches([&input])
				.unwrap();
			let ctx = execution.test_context();
			let memory = ctx.memory();
			let owner = memory.0.unwrap();
			let other = memory.reserve::<u8>(OTHER, "other").unwrap();
			let result = execute_window(
				input.schema(),
				std::slice::from_ref(&input),
				&BoundExprProgram::empty(),
				&[],
				&calls,
				&schema,
				ctx.task_budget,
				ctx.cancel(),
				memory,
			);
			if limit == peak {
				let result = result.unwrap();
				assert_eq!(result[0].column(2), &lag);
				assert_eq!(result[0].column(3), &first);
				assert_eq!(owner.snapshot().0, (OTHER + live) as u64);
				assert_eq!(owner.snapshot().1, peak as u64);
			} else {
				let Err(err) = result else {
					panic!("published partial value columns")
				};
				refusal(err, (peak - OTHER, "window take"), limit);
			}
			assert_eq!(owner.snapshot().0, OTHER as u64);
			drop(other);
			assert_eq!(owner.snapshot().0, 0);
		}
	}
	#[test]
	fn nullable_decimal_preserves_ordered_ipc_and_padding() {
		use crate::distributed::determinism::{SortPolicy, canonical_arrow_ipc_digest};
		let p = Partition::new(11, 1);
		let a = Arc::new(
			Decimal128Array::from_iter(
				(0..p.n).map(|i| (i != 3 && i != 9).then_some(i as i128 - 5)),
			)
			.with_precision_and_scale(15, 2)
			.unwrap(),
		) as ArrayRef;
		let result = execute_window_aggregate(
			&AggregateFunction::Sum,
			Some(&a),
			Some(&frame(Rows)),
			None,
			&p.first,
			&p.edges,
			&p.start,
			&p.end,
			p.n,
			a.data_type(),
			None,
		)
		.unwrap();
		assert_eq!(result.to_data(), a.to_data());
		let batch = RecordBatch::try_from_iter([("s", ArrayRef::clone(&result))]).unwrap();
		let digest = canonical_arrow_ipc_digest(&[batch], SortPolicy::None).unwrap();
		let bits = result.nulls().unwrap().validity();
		// Server ROWS output on the 0778 base, before replacing concat.
		assert_eq!(
			(bits, digest.0),
			(
				&[0xf7, 0x05][..],
				[
					129, 149, 106, 25, 251, 214, 182, 205, 67, 193, 99, 7, 166, 101, 119, 91, 235,
					29, 127, 178, 62, 136, 37, 251, 56, 247, 28, 204, 152, 157, 89, 46
				]
			)
		);
	}
}
