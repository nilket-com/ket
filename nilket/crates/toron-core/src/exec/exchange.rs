//! ADR 606: the exchange's repartition and finalize over an already materialized input, shared
//! by `bound_exchange` and the reoriented chain's reuse of a cap check's batches.

use std::sync::Arc;
use std::time::Instant;

use arrow::record_batch::RecordBatch;

use super::{Batches, ExecutionPlan, Executor, MorselId, join, local::memory::Lease};
use crate::error::ExecutionError;
use crate::ir::BoundExprProgram;

impl Executor {
	/// `bound_exchange`'s repartition and finalize over an already materialized input: every
	/// batch repartitioned by the key into `partition_count` partitions, each partition's batches
	/// concatenated, an empty partition as one empty batch, one output batch per partition in
	/// partition order; the repartition time recorded. ADR 606 builds from a cap check's batches
	/// through this same function, so its exchange is `bound_exchange`'s, not a copy of it.
	pub(in crate::exec) fn exchange_input_batches(
		&self,
		input_batches: Batches,
		schema: arrow::datatypes::SchemaRef,
		partition_count: u32,
		key: &BoundExprProgram,
	) -> Result<Batches, ExecutionError> {
		if partition_count == 0 {
			return Err(ExecutionError::InvalidExpression {
				message: "exchange partition_count must be greater than zero".to_string(),
			});
		}
		let partition_count_usize =
			usize::try_from(partition_count).expect("partition count fits usize");
		let memory = self.context.memory();
		let _headers = memory.reserve::<Batches>(partition_count_usize, "exchange partitions")?;
		let mut partition_batches = vec![Batches::default(); partition_count_usize];

		// Accumulated in a local, then recorded once: no per-batch locking or allocation
		// inside the timed path.
		let repartition_started = Instant::now();
		for (batch, _input) in input_batches.consume() {
			self.context.check()?;

			for (partition, partitioned, _partition_lease) in
				self.repartition_exchange_batch(&batch, partition_count, key)?
			{
				self.context.check()?;

				partition_batches[partition].push(partitioned, memory, "exchange partition")?;
			}
		}
		let finalized = self.finalize_retained_partitions(schema, partition_batches);
		join::record_task_telemetry(&self.context.task_telemetry, |task| {
			task.phases.exchange_repartition_micros = task
				.phases
				.exchange_repartition_micros
				.saturating_add(join::duration_micros(repartition_started));
		});
		finalized
	}
}

impl Executor {
	pub(super) async fn bound_exchange(
		&self,
		input: &ExecutionPlan,
		partition_count: u32,
		key: &BoundExprProgram,
		morsel: Option<(MorselId, u32)>,
	) -> Result<Batches, ExecutionError> {
		if partition_count == 0 {
			return Err(ExecutionError::InvalidExpression {
				message: "exchange partition_count must be greater than zero".to_string(),
			});
		}

		let input_batches = self.execute_bound_node(input, morsel).await?;
		self.exchange_input_batches(input_batches, input.schema(), partition_count, key)
	}

	pub(super) fn finalize_retained_partitions(
		&self,
		schema: arrow::datatypes::SchemaRef,
		partitions: Vec<Batches>,
	) -> Result<Batches, ExecutionError> {
		let mut out = Batches::default();
		for batches in partitions {
			self.context.check()?;
			let batch = if batches.is_empty() {
				RecordBatch::new_empty(schema.clone())
			} else {
				arrow::compute::concat_batches(&schema, batches.iter())?
			};
			out.push(batch, self.context.memory(), "exchange output")?;
		}
		Ok(out)
	}
	pub(super) fn repartition_exchange_batch(
		&self,
		batch: &RecordBatch,
		partition_count: u32,
		key: &BoundExprProgram,
	) -> Result<Vec<(usize, RecordBatch, Option<Arc<Lease>>)>, ExecutionError> {
		self.repartition_exchange_batch_profiled(batch, partition_count, key, None)
	}
}

#[cfg(test)]
pub(super) fn finalize_exchange_partitions(
	schema: arrow::datatypes::SchemaRef,
	partition_batches: Vec<Vec<RecordBatch>>,
	cancel: Option<&super::local::LocalCancel>,
) -> Result<Vec<RecordBatch>, ExecutionError> {
	partition_batches
		.into_iter()
		.map(|batches| {
			super::local::check(cancel)?;
			if batches.is_empty() {
				Ok(RecordBatch::new_empty(schema.clone()))
			} else {
				Ok(arrow::compute::concat_batches(&schema, &batches)?)
			}
		})
		.collect()
}
