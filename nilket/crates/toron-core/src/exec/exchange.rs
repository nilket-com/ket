//! ADR 606: the exchange's repartition and finalize over an already materialized input, shared
//! by `bound_exchange` and the reoriented chain's reuse of a cap check's batches.

use std::sync::Arc;
use std::time::Instant;

use arrow::record_batch::RecordBatch;

use super::{Batches, ExecutionPlan, Executor, MorselId, join, local::memory::Lease};
pub(super) type Partition = (usize, RecordBatch, Option<Arc<Lease>>);

/// The batch and lease handles are metadata. The partition numbers are data.
/// Keep their capacity charged until the iterator's backing allocation drops.
#[derive(Debug, Default)]
pub(super) struct Partitions {
	rows: Vec<Partition>,
	numbers: super::local::memory::Charge,
}
impl Partitions {
	pub(super) fn new(
		builders: &[Vec<u32>],
		memory: super::Memory<'_>,
	) -> Result<Self, ExecutionError> {
		if memory.0.is_none() {
			return Ok(Self::default());
		}
		let count = builders.iter().filter(|v| !v.is_empty()).count();
		let site = "exchange partition numbers";
		let mut numbers = memory.reserve::<usize>(count, site)?;
		let mut rows = Vec::<Partition>::new();
		rows.try_reserve_exact(count)
			.map_err(|e| ExecutionError::Kernel {
				message: e.to_string(),
			})?;
		numbers.resize(rows.capacity() * size_of::<usize>(), site)?;
		Ok(Self { rows, numbers })
	}
	pub(super) fn push(&mut self, item: Partition) {
		debug_assert!(!self.numbers.active() || self.rows.len() < self.rows.capacity());
		self.rows.push(item);
	}
}
impl std::ops::Deref for Partitions {
	type Target = [Partition];
	fn deref(&self) -> &Self::Target {
		&self.rows
	}
}
pub(super) struct PartitionIter {
	rows: std::vec::IntoIter<Partition>,
	_numbers: super::local::memory::Charge,
}
impl IntoIterator for Partitions {
	type Item = Partition;
	type IntoIter = PartitionIter;
	fn into_iter(self) -> PartitionIter {
		PartitionIter {
			rows: self.rows.into_iter(),
			_numbers: self.numbers,
		}
	}
}
impl Iterator for PartitionIter {
	type Item = Partition;
	fn next(&mut self) -> Option<Partition> {
		self.rows.next()
	}
}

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
	) -> Result<Partitions, ExecutionError> {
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
