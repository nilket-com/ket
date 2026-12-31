use super::*;
use crate::exec::expr::FilteredBatch;

// A one-batch input aliases its backing. A local multi-batch build
// retains the original inputs through a second copy of the payload.
fn local_concat_bytes(batches: &[RecordBatch], cancel: Option<&local::LocalCancel>) -> u64 {
	if batches.len() < 2 || local::ledger(cancel).is_none() {
		return 0;
	}
	batches
		.iter()
		.flat_map(RecordBatch::columns)
		.map(|column| {
			// Estimate only the slice copied by concat. Registered scan
			// morsels can all share one much larger allocation.
			column
				.to_data()
				.get_slice_memory_size()
				.map(|n| n as u64)
				.unwrap_or(0)
		})
		.fold(0u64, u64::saturating_add)
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn try_execute_streamed_spilled_left_semi_join(
	left_schema: arrow::datatypes::SchemaRef,

	right_schema: arrow::datatypes::SchemaRef,

	left_batches: &[RecordBatch],

	right_batches: &[RecordBatch],

	kind: JoinKind,

	left_keys: &[crate::ir::ColumnOrdinal],

	right_keys: &[crate::ir::ColumnOrdinal],

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	replay_id: JoinReplayId,

	strategy: JoinStrategy,

	output_schema: &arrow::datatypes::SchemaRef,

	task_budget: TaskBudget,

	telemetry: JoinTiming,

	join_runtime_observation_mode: JoinRuntimeObservationMode,

	spill_file_ops: Arc<dyn SpillFileOps>,

	spill_dir: PathBuf,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<crate::exec::Batches>, ExecutionError> {
	local::check(cancel)?;
	if kind != JoinKind::LeftSemi || match_filter.is_some() {
		return Ok(None);
	}

	let estimated_build_bytes =
		estimated_build_hash_bytes_for_batches(left_batches, left_keys, cancel)?
			.saturating_add(local_concat_bytes(left_batches, cancel));

	if estimated_build_bytes
		<= local::memory::Memory(local::ledger(cancel).as_ref()).remaining(task_budget.memory.get())
	{
		return Ok(None);
	}

	let key_plan = JoinKeyPlan::from_build_schema_and_probe_schema(
		&left_schema,
		left_keys,
		&right_schema,
		right_keys,
		null_safe_keys,
	)?;

	let mut spilled = SpilledInnerJoinBuild::create(task_budget, spill_file_ops, spill_dir).await?;

	spilled.use_compact_resident_index();

	// ADR0551-SITE: join/try_execute_streamed_spilled_left_semi_join/Build/1

	let mut build_scope = telemetry.open_operator_transition(PhaseOperatorKind::Build);

	let build_result = async {
		for batch in left_batches {
			local::check(cancel)?;

			spilled
				.write_batch_chunks(batch, key_plan, left_keys, null_safe_keys, task_budget)
				.await?;
		}

		spilled.finish(task_budget).await
	}
	.await;

	if let Err(error) = build_result {
		build_scope.discard_before_measurement();

		return Err(error);
	}

	record_task_telemetry(&telemetry, |task| {
		build_scope.finish_at_measurement();

		task.counters.build_rows = task
			.counters
			.build_rows
			.saturating_add(spilled.input_row_count());

		task.counters.spill_bytes = task
			.counters
			.spill_bytes
			.saturating_add(spilled.spill_bytes());
	});

	build_scope.commit_after_write();

	// ADR0551-SITE: join/try_execute_streamed_spilled_left_semi_join/Probe/1

	let mut probe_scope = telemetry.open_operator_transition(PhaseOperatorKind::Probe);

	let result = probe_streamed_spilled_left_semi_join(
		&mut spilled,
		right_batches,
		right_keys,
		key_plan,
		null_safe_keys,
		output_schema,
		task_budget.memory.get(),
		cancel,
	)
	.await;

	let build_rows = spilled.input_row_count();

	record_task_telemetry(&telemetry, |task| {
		probe_scope.finish_at_measurement();

		if let Ok((_, probe_rows, output_rows)) = &result {
			task.counters.probe_rows = task.counters.probe_rows.saturating_add(*probe_rows);

			task.counters.add_matched_rows(*output_rows, false);
		}
	});

	probe_scope.commit_after_write();

	let result = result.map(|(batches, probe_rows, output_rows)| {
		record_join_runtime_observation(
			&telemetry,
			&join_runtime_observation_mode,
			JoinRuntimeObservation {
				replay_id,

				strategy,

				build_rows: RowCount::new(build_rows),

				probe_rows: RowCount::new(probe_rows),

				output_rows: RowCount::new(output_rows),
			},
		);

		batches
	});

	spilled.cleanup().await;

	result.map(Some)
}

pub(in crate::exec) async fn probe_streamed_spilled_left_semi_join(
	spilled: &mut SpilledInnerJoinBuild,

	right_batches: &[RecordBatch],

	right_keys: &[crate::ir::ColumnOrdinal],

	key_plan: JoinKeyPlan,

	null_safe_keys: bool,

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
) -> Result<(crate::exec::Batches, u64, u64), ExecutionError> {
	local::check(cancel)?;
	let tree_owner = local::ledger(cancel);
	let mut tree = local::memory::Memory(tree_owner.as_ref()).reserve::<u8>(0, "semi matches")?;
	let mut matched: BTreeMap<usize, BTreeSet<u32>> = BTreeMap::new();

	let mut probe_rows = 0u64;

	for batch in right_batches {
		local::check(cancel)?;

		for offset in (0..batch.num_rows()).step_by(CROSS_JOIN_OUTPUT_CHUNK_ROWS) {
			local::check(cancel)?;

			let len = CROSS_JOIN_OUTPUT_CHUNK_ROWS.min(batch.num_rows() - offset);

			let probe_chunk = batch.slice(offset, len);

			probe_rows = probe_rows.saturating_add(probe_chunk.num_rows() as u64);

			let right_key_arrays = key_arrays(&probe_chunk, right_keys)?;
			local::check(cancel)?;
			let keys = streaming::SpillProbeKeys::new(key_plan, &right_key_arrays, null_safe_keys)?;

			for row in 0..probe_chunk.num_rows() {
				local::check_row(cancel, row)?;

				let Some(key) = keys.key_at(row, cancel)? else {
					continue;
				};

				let hits = key.lookup(|k| spilled.lookup(k))?;
				for (checked_rows, build) in hits.into_iter().enumerate() {
					local::check_row(cancel, checked_rows)?;

					let rows = tree.tree_value(
						&mut matched,
						build.page_index,
						BTreeSet::new,
						"semi page",
					)?;
					if !tree.active() || !rows.contains(&build.row) {
						tree.add(size_of::<u32>(), "semi matches")?;
						rows.insert(build.row);
					}
				}
			}
		}
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut output = crate::exec::Batches::default();

	let mut refs = local::memory::RetainedVec::new(cancel, "semi output references");

	let mut output_rows = 0u64;

	for (page_index, rows) in matched {
		tree.release(size_of::<(usize, BTreeSet<u32>)>());
		local::check(cancel)?;

		for (checked_rows, row) in rows.into_iter().enumerate() {
			local::check_row(cancel, checked_rows)?;

			tree.release(size_of::<u32>());
			refs.push(SpilledBatchRowRef { page_index, row })?;

			if refs.len() == CROSS_JOIN_OUTPUT_CHUNK_ROWS {
				let mut gathered = Vec::new();
				let batch = materialize_streamed_spilled_build_rows(
					spilled,
					&refs,
					output_schema,
					memory_cap,
					cancel,
					&mut gathered,
				)
				.await?;

				output_rows = output_rows.saturating_add(batch.num_rows() as u64);

				if batch.num_rows() > 0 {
					output.push(batch, memory, "join output")?;
				}

				refs.clear();
			}
		}
	}

	if !refs.is_empty() {
		let mut gathered = Vec::new();
		let batch = materialize_streamed_spilled_build_rows(
			spilled,
			&refs,
			output_schema,
			memory_cap,
			cancel,
			&mut gathered,
		)
		.await?;

		output_rows = output_rows.saturating_add(batch.num_rows() as u64);

		if batch.num_rows() > 0 {
			output.push(batch, memory, "join output")?;
		}
	}

	if output.is_empty() {
		output.push(
			RecordBatch::new_empty(output_schema.clone()),
			memory,
			"join output",
		)?;
	}

	Ok((output, probe_rows, output_rows))
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn try_execute_partitioned_spilled_left_outer_join(
	left_schema: arrow::datatypes::SchemaRef,

	right_schema: arrow::datatypes::SchemaRef,

	left_batches: &[RecordBatch],

	right_batches: &[RecordBatch],

	kind: JoinKind,

	left_keys: &[crate::ir::ColumnOrdinal],

	right_keys: &[crate::ir::ColumnOrdinal],

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	replay_id: JoinReplayId,

	strategy: JoinStrategy,

	output_schema: &arrow::datatypes::SchemaRef,

	task_budget: TaskBudget,

	telemetry: JoinTiming,

	join_runtime_observation_mode: JoinRuntimeObservationMode,

	spill_file_ops: Arc<dyn SpillFileOps>,

	spill_dir: PathBuf,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<crate::exec::Batches>, ExecutionError> {
	local::check(cancel)?;
	if kind != JoinKind::LeftOuter || match_filter.is_some() {
		return Ok(None);
	}

	let estimated_build_bytes =
		estimated_build_hash_bytes_for_batches(left_batches, left_keys, cancel)?
			.saturating_add(local_concat_bytes(left_batches, cancel));

	if estimated_build_bytes
		<= local::memory::Memory(local::ledger(cancel).as_ref()).remaining(task_budget.memory.get())
	{
		return Ok(None);
	}

	let partition_count =
		streamed_spill_partition_count(estimated_build_bytes, task_budget.memory.get())?;

	let key_plan = JoinKeyPlan::from_build_schema_and_probe_schema(
		&left_schema,
		left_keys,
		&right_schema,
		right_keys,
		null_safe_keys,
	)?;

	let left_partition_buckets = left_batches
		.iter()
		.map(|batch| {
			precompute_join_partition_buckets(
				batch,
				left_keys,
				partition_count,
				null_safe_keys,
				true,
				cancel,
			)
		})
		.collect::<Result<Vec<_>, _>>()?;

	let right_partition_buckets = right_batches
		.iter()
		.map(|batch| {
			precompute_join_partition_buckets(
				batch,
				right_keys,
				partition_count,
				null_safe_keys,
				false,
				cancel,
			)
		})
		.collect::<Result<Vec<_>, _>>()?;

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut output = crate::exec::Batches::default();

	let output_cap = join_output_materialization_memory_cap(task_budget.memory.get());

	let mut output_bytes = 0u64;

	let mut total_build_rows = 0u64;

	let mut total_probe_rows = 0u64;

	let mut total_output_rows = 0u64;

	for partition in 0..partition_count {
		local::check(cancel)?;

		let mut spilled =
			SpilledInnerJoinBuild::create(task_budget, spill_file_ops.clone(), spill_dir.clone())
				.await?;

		// ADR0551-SITE: join/try_execute_partitioned_spilled_left_outer_join/Build/1

		let mut build_scope = telemetry.open_operator_transition(PhaseOperatorKind::Build);

		let build_result = async {
			for (batch, buckets) in left_batches.iter().zip(&left_partition_buckets) {
				local::check(cancel)?;

				let partitioned =
					select_join_partition_batch_with_buckets(batch, buckets, partition, cancel)?;

				spilled
					.write_preserved_batch_chunks(
						&partitioned,
						key_plan,
						left_keys,
						null_safe_keys,
						task_budget,
					)
					.await?;
			}

			spilled.finish(task_budget).await
		}
		.await;

		if let Err(error) = build_result {
			build_scope.discard_before_measurement();

			return Err(error);
		}

		let build_rows = spilled.input_row_count();

		total_build_rows = total_build_rows.saturating_add(build_rows);

		record_task_telemetry(&telemetry, |task| {
			build_scope.finish_at_measurement();

			task.counters.build_rows = task.counters.build_rows.saturating_add(build_rows);

			task.counters.spill_bytes = task
				.counters
				.spill_bytes
				.saturating_add(spilled.spill_bytes());
		});

		build_scope.commit_after_write();

		// ADR0551-SITE: join/try_execute_partitioned_spilled_left_outer_join/Probe/1

		let mut probe_scope = telemetry.open_operator_transition(PhaseOperatorKind::Probe);

		let mut visit = |batch: RecordBatch| -> Result<(), ExecutionError> {
			if batch.num_rows() == 0 {
				return Ok(());
			}

			output_bytes = output_bytes.saturating_add(record_batch_memory_bytes(&batch));

			if cancel.is_none() && output_bytes > output_cap {
				return Err(budget_exhausted(
					BudgetDimension::Memory,
					"partitioned left outer output accumulator",
					output_bytes,
					output_cap,
				));
			}

			total_output_rows = total_output_rows.saturating_add(batch.num_rows() as u64);

			output.push(batch, memory, "join output")?;

			Ok(())
		};

		let (probe_rows, output_rows) = match visit_partitioned_spilled_left_outer_join_chunks(
			&mut spilled,
			right_batches,
			&right_partition_buckets,
			right_keys,
			partition,
			key_plan,
			null_safe_keys,
			&right_schema,
			output_schema,
			task_budget.memory.get(),
			&mut visit,
			cancel,
		)
		.await
		{
			Ok(outcome) => outcome,

			Err(error) => {
				probe_scope.discard_before_measurement();

				return Err(error);
			}
		};

		total_probe_rows = total_probe_rows.saturating_add(probe_rows);

		record_task_telemetry(&telemetry, |task| {
			probe_scope.finish_at_measurement();

			task.counters.probe_rows = task.counters.probe_rows.saturating_add(probe_rows);

			task.counters.add_matched_rows(output_rows, false);
		});

		probe_scope.commit_after_write();

		spilled.cleanup().await;
	}

	if output.is_empty() {
		output.push(
			RecordBatch::new_empty(output_schema.clone()),
			memory,
			"join output",
		)?;
	}

	if output.len() > 1 {
		output = memory.single(concat_batches(output_schema, &output)?, "outer join concat")?;
	}

	record_join_runtime_observation(
		&telemetry,
		&join_runtime_observation_mode,
		JoinRuntimeObservation {
			replay_id,

			strategy,

			build_rows: RowCount::new(total_build_rows),

			probe_rows: RowCount::new(total_probe_rows),

			output_rows: RowCount::new(total_output_rows),
		},
	);

	Ok(Some(output))
}

pub(in crate::exec) fn streamed_spill_partition_count(
	estimated_build_bytes: u64,

	memory_cap: u64,
) -> Result<u32, ExecutionError> {
	let target = (memory_cap / 2).max(1);

	let needed = estimated_build_bytes.saturating_add(target.saturating_sub(1)) / target;

	let needed = needed.max(1);

	let partitions = needed.next_power_of_two().min(1024);

	u32::try_from(partitions).map_err(|_| ExecutionError::Kernel {
		message: "streamed spill partition count exceeds u32".to_string(),
	})
}

// A pending default may outlive several gathers before transfer.
pub(super) struct LeasedSpillColumn {
	array: ArrayRef,
	lease: Option<Arc<local::memory::Lease>>,
}

impl LeasedSpillColumn {
	pub(super) fn bytes(&self) -> u64 {
		u64::try_from(self.array.get_array_memory_size()).unwrap_or(u64::MAX)
	}

	pub(super) fn transfer(self, held: &mut local::memory::ColumnLeases) -> ArrayRef {
		if self.lease.is_some() {
			held.push(self.lease);
		}
		self.array
	}
}

pub(super) fn leased_spill_default(
	data_type: &DataType,
	rows: usize,
	memory: local::memory::Memory<'_>,
) -> Result<LeasedSpillColumn, ExecutionError> {
	let array = default_array_for_unused_column(data_type, rows)?;
	let lease = memory.array(array.as_ref(), "spill default column")?;
	Ok(LeasedSpillColumn { array, lease })
}

pub(super) fn leased_spill_null(
	data_type: &DataType,
	rows: usize,
	memory: local::memory::Memory<'_>,
) -> Result<LeasedSpillColumn, ExecutionError> {
	let array = arrow::array::new_null_array(data_type, rows);
	let lease = memory.array(array.as_ref(), "spill null column")?;
	Ok(LeasedSpillColumn { array, lease })
}

pub(in crate::exec) struct SelectedPartition {
	batch: RecordBatch,
	_columns: local::memory::ColumnLeases,
}

impl std::ops::Deref for SelectedPartition {
	type Target = RecordBatch;

	fn deref(&self) -> &Self::Target {
		&self.batch
	}
}

pub(in crate::exec) fn select_join_partition_batch(
	batch: &RecordBatch,

	keys: &[crate::ir::ColumnOrdinal],

	partition_count: u32,

	partition: u32,

	null_safe_keys: bool,

	retain_unkeyed_rows: bool,
	cancel: Option<&local::LocalCancel>,
) -> Result<SelectedPartition, ExecutionError> {
	local::check(cancel)?;
	let key_arrays = key_arrays(batch, keys)?;

	let mut scratch = PartitionScratch::default();

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut charge = Default::default();
	let mut indices = Vec::new();

	for row in 0..batch.num_rows() {
		local::check_row(cancel, row)?;

		let row_partition = if let Some(bucket) =
			scratch.bucket(&key_arrays, row, partition_count, !null_safe_keys, memory)?
		{
			Some(u32::try_from(bucket).expect("partition bucket fits u32"))
		} else if retain_unkeyed_rows {
			Some(0)
		} else {
			None
		};

		if row_partition == Some(partition) {
			memory.grow(&mut indices, &mut charge, 1, "partition indices")?;
			indices.push(Some(join_probe_row_index(row)?));
		}
	}

	drop(scratch);
	finish_partition(batch, indices, charge, memory, cancel)
}

pub(in crate::exec) fn precompute_join_partition_buckets(
	batch: &RecordBatch,

	keys: &[crate::ir::ColumnOrdinal],

	partition_count: u32,

	null_safe_keys: bool,

	retain_unkeyed_rows: bool,
	cancel: Option<&local::LocalCancel>,
) -> Result<local::memory::RetainedVec<Option<u32>>, ExecutionError> {
	local::check(cancel)?;
	let key_arrays = key_arrays(batch, keys)?;

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut scratch = PartitionScratch::default();

	let mut buckets = local::memory::RetainedVec::with_capacity(
		batch.num_rows(),
		cancel,
		"join partition buckets",
	)?;

	for row in 0..batch.num_rows() {
		local::check_row(cancel, row)?;

		let bucket = if let Some(bucket) =
			scratch.bucket(&key_arrays, row, partition_count, !null_safe_keys, memory)?
		{
			Some(u32::try_from(bucket).expect("partition bucket fits u32"))
		} else if retain_unkeyed_rows {
			Some(0)
		} else {
			None
		};

		buckets.push(bucket)?;
	}

	Ok(buckets)
}

pub(in crate::exec) fn select_join_partition_batch_with_buckets(
	batch: &RecordBatch,

	buckets: &[Option<u32>],

	partition: u32,
	cancel: Option<&local::LocalCancel>,
) -> Result<SelectedPartition, ExecutionError> {
	local::check(cancel)?;
	if buckets.len() != batch.num_rows() {
		return Err(ExecutionError::InvalidExpression {
			message: format!(
				"partition bucket count {} did not match batch rows {}",
				buckets.len(),
				batch.num_rows()
			),
		});
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut charge = Default::default();
	let mut indices = Vec::new();

	for (row, row_partition) in buckets.iter().enumerate() {
		local::check_row(cancel, row)?;

		if *row_partition == Some(partition) {
			memory.grow(&mut indices, &mut charge, 1, "partition indices")?;
			indices.push(Some(join_probe_row_index(row)?));
		}
	}

	finish_partition(batch, indices, charge, memory, cancel)
}

fn finish_partition(
	batch: &RecordBatch,
	indices: Vec<Option<u32>>,
	charge: local::memory::Charge,
	memory: local::memory::Memory<'_>,
	cancel: Option<&local::LocalCancel>,
) -> Result<SelectedPartition, ExecutionError> {
	let mut leases = Vec::new();
	if indices.is_empty() {
		// try_new cannot infer the row count for a zero-column schema.
		let batch = RecordBatch::new_empty(batch.schema());
		if let Some(lease) = memory.batch(&batch, "partition output")? {
			leases.push(Some(lease));
		}
		return Ok(SelectedPartition {
			batch,
			_columns: leases,
		});
	}
	let mut columns = Vec::with_capacity(batch.num_columns());
	let indices = UInt32Array::from(indices);
	let _indices = memory.array(&indices, "partition take")?;
	drop(charge);
	for (index, source) in batch.columns().iter().enumerate() {
		local::check_row(cancel, index)?;
		let col = take(source, &indices, None)?;
		memory.keep(&mut leases, &col, "partition output")?;
		columns.push(col);
	}
	Ok(SelectedPartition {
		batch: RecordBatch::try_new(batch.schema(), columns)?,
		_columns: leases,
	})
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn visit_partitioned_spilled_left_outer_join_chunks<F>(
	spilled: &mut SpilledInnerJoinBuild,

	right_batches: &[RecordBatch],

	right_partition_buckets: &[local::memory::RetainedVec<Option<u32>>],

	right_keys: &[crate::ir::ColumnOrdinal],

	partition: u32,

	key_plan: JoinKeyPlan,

	null_safe_keys: bool,

	right_schema: &SchemaRef,

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,

	visit_batch: &mut F,
	cancel: Option<&local::LocalCancel>,
) -> Result<(u64, u64), ExecutionError>
where
	F: FnMut(RecordBatch) -> Result<(), ExecutionError>,
{
	local::check(cancel)?;
	let _bitmap = spilled.bitmap_reservation()?;
	let mut matched = spilled.empty_page_match_bitmap();

	let mut probe_rows = 0u64;

	let mut output_rows = 0u64;

	if right_partition_buckets.len() != right_batches.len() {
		return Err(ExecutionError::InvalidExpression {
			message: format!(
				"right partition bucket batch count {} did not match right batch count {}",
				right_partition_buckets.len(),
				right_batches.len()
			),
		});
	}

	for (batch, buckets) in right_batches.iter().zip(right_partition_buckets) {
		local::check(cancel)?;

		let partitioned =
			select_join_partition_batch_with_buckets(batch, buckets, partition, cancel)?;

		if partitioned.num_rows() == 0 {
			continue;
		}

		probe_rows = probe_rows.saturating_add(partitioned.num_rows() as u64);

		for offset in (0..partitioned.num_rows()).step_by(CROSS_JOIN_OUTPUT_CHUNK_ROWS) {
			local::check(cancel)?;

			let len = CROSS_JOIN_OUTPUT_CHUNK_ROWS.min(partitioned.num_rows() - offset);

			let probe_chunk = partitioned.slice(offset, len);

			let right_key_arrays = key_arrays(&probe_chunk, right_keys)?;
			local::check(cancel)?;
			let keys = streaming::SpillProbeKeys::new(key_plan, &right_key_arrays, null_safe_keys)?;

			let mut matches =
				crate::exec::local::memory::RetainedVec::new(cancel, "spilled join matches");

			for row in 0..probe_chunk.num_rows() {
				local::check_row(cancel, row)?;

				let Some(key) = keys.key_at(row, cancel)? else {
					continue;
				};

				let hits = key.lookup(|k| spilled.lookup(k))?;
				for (checked_rows, build) in hits.into_iter().enumerate() {
					local::check_row(cancel, checked_rows)?;

					spilled.mark_page_row_matched(&mut matched, build);

					matches.push(SpilledInnerJoinMatch {
						build,

						probe: join_probe_row_index(row)?,
					})?;
				}
			}

			for chunk in matches.chunks(CROSS_JOIN_OUTPUT_CHUNK_ROWS) {
				local::check(cancel)?;

				let mut gathered = Vec::new();
				let batch = materialize_streamed_spilled_left_outer_matches(
					spilled,
					&probe_chunk,
					chunk,
					output_schema,
					memory_cap,
					cancel,
					&mut gathered,
				)
				.await?;

				output_rows = output_rows.saturating_add(batch.num_rows() as u64);

				visit_batch(batch)?;
			}
		}
	}

	let mut unmatched = local::memory::RetainedVec::new(cancel, "spill unmatched");

	for page_index in 0..spilled.page_count() {
		local::check(cancel)?;

		let rows = spilled.page_row_count(page_index)?;

		for row in 0..rows {
			local::check_row(cancel, row)?;

			if spilled.page_row_matched(&matched, page_index, row as usize) {
				continue;
			}

			unmatched.push(SpilledBatchRowRef {
				page_index,

				row: join_build_row_index(row as usize)?,
			})?;

			if unmatched.len() == CROSS_JOIN_OUTPUT_CHUNK_ROWS {
				let mut gathered = Vec::new();
				let batch = materialize_streamed_spilled_left_outer_unmatched(
					spilled,
					&unmatched,
					right_schema,
					output_schema,
					memory_cap,
					cancel,
					&mut gathered,
				)
				.await?;

				output_rows = output_rows.saturating_add(batch.num_rows() as u64);

				visit_batch(batch)?;

				unmatched.clear();
			}
		}
	}

	if !unmatched.is_empty() {
		let mut gathered = Vec::new();
		let batch = materialize_streamed_spilled_left_outer_unmatched(
			spilled,
			&unmatched,
			right_schema,
			output_schema,
			memory_cap,
			cancel,
			&mut gathered,
		)
		.await?;

		output_rows = output_rows.saturating_add(batch.num_rows() as u64);

		visit_batch(batch)?;
	}

	Ok((probe_rows, output_rows))
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn try_execute_streamed_spilled_inner_join(
	left_schema: arrow::datatypes::SchemaRef,

	right_schema: arrow::datatypes::SchemaRef,

	left_batches: &[RecordBatch],

	right_batches: &[RecordBatch],

	kind: JoinKind,

	left_keys: &[crate::ir::ColumnOrdinal],

	right_keys: &[crate::ir::ColumnOrdinal],

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	replay_id: JoinReplayId,

	strategy: JoinStrategy,

	output_schema: &arrow::datatypes::SchemaRef,

	task_budget: TaskBudget,

	telemetry: JoinTiming,

	join_runtime_observation_mode: JoinRuntimeObservationMode,

	spill_file_ops: Arc<dyn SpillFileOps>,

	spill_dir: PathBuf,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<crate::exec::Batches>, ExecutionError> {
	local::check(cancel)?;
	// ADR0551-SITE: join/try_execute_streamed_spilled_inner_join/Build/1

	let mut build_scope = telemetry.open_operator_transition(PhaseOperatorKind::Build);

	let (mut spilled, key_plan) = match try_create_streamed_spilled_inner_build(
		left_schema,
		right_schema,
		left_batches,
		kind,
		left_keys,
		right_keys,
		match_filter,
		null_safe_keys,
		task_budget,
		spill_file_ops,
		spill_dir,
		cancel,
	)
	.await
	{
		Ok(Some(build)) => build,

		Ok(None) => {
			build_scope.discard_before_measurement();

			return Ok(None);
		}

		Err(error) => {
			build_scope.discard_before_measurement();

			return Err(error);
		}
	};

	record_task_telemetry(&telemetry, |task| {
		build_scope.finish_at_measurement();

		task.counters.build_rows = task
			.counters
			.build_rows
			.saturating_add(spilled.input_row_count());

		task.counters.spill_bytes = task
			.counters
			.spill_bytes
			.saturating_add(spilled.spill_bytes());
	});

	build_scope.commit_after_write();

	// ADR0551-SITE: join/try_execute_streamed_spilled_inner_join/Probe/1

	let mut probe_scope = telemetry.open_operator_transition(PhaseOperatorKind::Probe);

	let result = probe_streamed_spilled_inner_join(
		&mut spilled,
		right_batches,
		right_keys,
		key_plan,
		null_safe_keys,
		output_schema,
		task_budget.memory.get(),
		cancel,
	);

	let result = result.await;

	let build_rows = spilled.input_row_count();

	record_task_telemetry(&telemetry, |task| {
		probe_scope.finish_at_measurement();

		if let Ok((_, probe_rows, output_rows)) = &result {
			task.counters.probe_rows = task.counters.probe_rows.saturating_add(*probe_rows);

			task.counters.add_matched_rows(*output_rows, false);
		}
	});

	probe_scope.commit_after_write();

	let result = result.map(|(batches, probe_rows, output_rows)| {
		record_join_runtime_observation(
			&telemetry,
			&join_runtime_observation_mode,
			JoinRuntimeObservation {
				replay_id,

				strategy,

				build_rows: RowCount::new(build_rows),

				probe_rows: RowCount::new(probe_rows),

				output_rows: RowCount::new(output_rows),
			},
		);

		batches
	});

	spilled.cleanup().await;

	result.map(Some)
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn try_create_streamed_spilled_inner_build(
	left_schema: arrow::datatypes::SchemaRef,

	right_schema: arrow::datatypes::SchemaRef,

	left_batches: &[RecordBatch],

	kind: JoinKind,

	left_keys: &[crate::ir::ColumnOrdinal],

	right_keys: &[crate::ir::ColumnOrdinal],

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	task_budget: TaskBudget,

	spill_file_ops: Arc<dyn SpillFileOps>,

	spill_dir: PathBuf,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<(SpilledInnerJoinBuild, JoinKeyPlan)>, ExecutionError> {
	local::check(cancel)?;
	if kind != JoinKind::Inner || match_filter.is_some() {
		return Ok(None);
	}

	let estimated_build_bytes =
		estimated_build_hash_bytes_for_batches(left_batches, left_keys, cancel)?
			.saturating_add(local_concat_bytes(left_batches, cancel));

	if estimated_build_bytes
		<= local::memory::Memory(local::ledger(cancel).as_ref()).remaining(task_budget.memory.get())
	{
		return Ok(None);
	}

	let key_plan = JoinKeyPlan::from_build_schema_and_probe_schema(
		&left_schema,
		left_keys,
		&right_schema,
		right_keys,
		null_safe_keys,
	)?;

	let mut spilled = SpilledInnerJoinBuild::create(task_budget, spill_file_ops, spill_dir).await?;

	spilled.use_compact_resident_index();

	for batch in left_batches {
		local::check(cancel)?;

		spilled
			.write_batch_chunks(batch, key_plan, left_keys, null_safe_keys, task_budget)
			.await?;
	}

	spilled.finish(task_budget).await?;

	Ok(Some((spilled, key_plan)))
}

pub(in crate::exec) async fn probe_streamed_spilled_inner_join(
	spilled: &mut SpilledInnerJoinBuild,

	right_batches: &[RecordBatch],

	right_keys: &[crate::ir::ColumnOrdinal],

	key_plan: JoinKeyPlan,

	null_safe_keys: bool,

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
) -> Result<(crate::exec::Batches, u64, u64), ExecutionError> {
	local::check(cancel)?;
	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut output = crate::exec::Batches::default();

	let (probe_rows, output_rows) = streaming::visit_streamed_spilled_inner_join_chunks(
		spilled,
		right_batches,
		right_keys,
		key_plan,
		null_safe_keys,
		output_schema,
		memory_cap,
		|batch, _| {
			if batch.num_rows() > 0 {
				output.push(batch, memory, "join output")?;
			}

			Ok(())
		},
		cancel,
	)
	.await?;

	if output.is_empty() {
		output.push(
			RecordBatch::new_empty(output_schema.clone()),
			memory,
			"join output",
		)?;
	}

	Ok((output, probe_rows, output_rows))
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn visit_streamed_spilled_inner_join_filtered_chunks<F>(
	executor: &Executor,

	spilled: &mut SpilledInnerJoinBuild,

	right_batches: &[RecordBatch],

	right_keys: &[crate::ir::ColumnOrdinal],

	key_plan: JoinKeyPlan,

	null_safe_keys: bool,

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: &BoundExprProgram,

	memory_cap: u64,

	mut visit_filtered_batch: F,
	cancel: Option<&local::LocalCancel>,
) -> Result<(u64, u64), ExecutionError>
where
	F: FnMut(RecordBatch) -> Result<(), ExecutionError>,
{
	local::check(cancel)?;
	streaming::visit_streamed_spilled_inner_join_chunks(
		spilled,
		right_batches,
		right_keys,
		key_plan,
		null_safe_keys,
		join_output_schema,
		memory_cap,
		|batch, gathered| {
			let batch = executor.filter_bound_batch(filter_predicate, batch, "filter predicate")?;
			gathered.clear();

			if batch.num_rows() > 0 {
				let (batch, _filtered) = batch.into_filter_parts();
				visit_filtered_batch(batch)?;
			}

			Ok(())
		},
		cancel,
	)
	.await
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn fold_streamed_spilled_inner_join_into_global_aggregate(
	executor: &Executor,

	spilled: &mut SpilledInnerJoinBuild,

	right_batches: &[RecordBatch],

	right_keys: &[crate::ir::ColumnOrdinal],

	key_plan: JoinKeyPlan,

	null_safe_keys: bool,

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: Option<&BoundExprProgram>,

	aggr_expr: &[BoundAggregateCall],

	aggregate_state: &mut [AggState],

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
) -> Result<(u64, u64), ExecutionError> {
	local::check(cancel)?;
	streaming::visit_streamed_spilled_inner_join_chunks(
		spilled,
		right_batches,
		right_keys,
		key_plan,
		null_safe_keys,
		join_output_schema,
		memory_cap,
		|batch, gathered| {
			let batch = if let Some(predicate) = filter_predicate {
				let filtered = executor.filter_bound_batch(predicate, batch, "filter predicate")?;
				gathered.clear();
				filtered
			} else {
				FilteredBatch::from(batch)
			};

			executor.fold_global_aggregate_state(aggregate_state, aggr_expr, &batch)?;

			Ok(())
		},
		cancel,
	)
	.await
}

pub(in crate::exec) async fn materialize_streamed_spilled_build_rows(
	spilled: &mut SpilledInnerJoinBuild,

	refs: &[SpilledBatchRowRef],

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
	held: &mut crate::exec::local::memory::ColumnLeases,
) -> Result<RecordBatch, ExecutionError> {
	local::check(cancel)?;
	if refs.is_empty() {
		return Ok(RecordBatch::new_empty(output_schema.clone()));
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());

	let materialization_cap = join_output_materialization_memory_cap(memory_cap);

	let mut source_bytes = memory.reserve::<u8>(0, "spill page sources")?;
	let mut page_sources = BTreeMap::new();

	for (checked_rows, row) in refs.into_iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		source_bytes.tree_value(
			&mut page_sources,
			row.page_index,
			|| usize::MAX,
			"spill page sources",
		)?;
	}

	let _indices = memory.reserve::<usize>(page_sources.len(), "spill page keys")?;
	let page_indices = page_sources.keys().copied().collect::<Vec<_>>();

	for (source_index, page_index) in page_indices.iter().copied().enumerate() {
		local::check(cancel)?;

		page_sources.insert(page_index, source_index);
	}

	let mut build_pages = crate::exec::Batches::default();

	for page_index in page_indices {
		local::check(cancel)?;

		build_pages.push(
			spilled.read_batch_page(page_index).await?,
			memory,
			"spill gather pages",
		)?;
	}

	let estimated_output_bytes = join_interleave_index_bytes(refs.len()).saturating_add(
		estimate_spilled_inner_build_selection_bytes(&build_pages, refs.len()),
	);

	if cancel.is_none() && estimated_output_bytes > materialization_cap {
		return Err(budget_exhausted(
			BudgetDimension::Memory,
			"streamed preserved join output materialization",
			estimated_output_bytes,
			materialization_cap,
		));
	}

	let _build_indices = memory.reserve::<(usize, usize)>(refs.len(), "spill gather indices")?;
	let mut build_indices = Vec::with_capacity(refs.len());

	for (checked_rows, row) in refs.into_iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		let source_index =
			*page_sources
				.get(&row.page_index)
				.ok_or_else(|| ExecutionError::Kernel {
					message: format!(
						"streamed preserved join missing spilled page source {}",
						row.page_index
					),
				})?;

		build_indices.push((source_index, row.row as usize));
	}

	let mut columns = Vec::with_capacity(
		build_pages
			.first()
			.map(RecordBatch::num_columns)
			.unwrap_or(0),
	);

	for column_index in 0..build_pages
		.first()
		.map(RecordBatch::num_columns)
		.unwrap_or(0)
	{
		local::check(cancel)?;

		let source_columns = build_pages
			.iter()
			.map(|batch| batch.column(column_index).as_ref())
			.collect::<Vec<_>>();

		let column = interleave(&source_columns, &build_indices)?;
		memory.keep(held, &column, "spill gather column")?;
		columns.push(column);
	}

	Ok(RecordBatch::try_new(output_schema.clone(), columns)?)
}

pub(in crate::exec) async fn materialize_projected_streamed_spilled_build_rows(
	spilled: &mut SpilledInnerJoinBuild,

	refs: &[SpilledBatchRowRef],

	output_schema: &arrow::datatypes::SchemaRef,

	retained_columns: &[ColumnOrdinal],

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
	held: &mut crate::exec::local::memory::ColumnLeases,
) -> Result<RecordBatch, ExecutionError> {
	local::check(cancel)?;
	if refs.is_empty() {
		return Ok(RecordBatch::new_empty(output_schema.clone()));
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());

	let materialization_cap = join_output_materialization_memory_cap(memory_cap);

	let mut source_bytes = memory.reserve::<u8>(0, "spill page sources")?;
	let mut page_sources = BTreeMap::new();

	for (checked_rows, row) in refs.into_iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		source_bytes.tree_value(
			&mut page_sources,
			row.page_index,
			|| usize::MAX,
			"spill page sources",
		)?;
	}

	let _indices = memory.reserve::<usize>(page_sources.len(), "spill page keys")?;
	let page_indices = page_sources.keys().copied().collect::<Vec<_>>();

	for (source_index, page_index) in page_indices.iter().copied().enumerate() {
		local::check(cancel)?;

		page_sources.insert(page_index, source_index);
	}

	let mut build_pages = crate::exec::Batches::default();

	for page_index in page_indices {
		local::check(cancel)?;

		build_pages.push(
			spilled.read_batch_page(page_index).await?,
			memory,
			"spill gather pages",
		)?;
	}

	let estimated_output_bytes = join_interleave_index_bytes(refs.len()).saturating_add(
		estimate_spilled_inner_build_selection_bytes(&build_pages, refs.len()),
	);

	if cancel.is_none() && estimated_output_bytes > materialization_cap {
		return Err(budget_exhausted(
			BudgetDimension::Memory,
			"projected streamed preserved join output materialization",
			estimated_output_bytes,
			materialization_cap,
		));
	}

	let _build_indices = memory.reserve::<(usize, usize)>(refs.len(), "spill gather indices")?;
	let mut build_indices = Vec::with_capacity(refs.len());

	for (checked_rows, row) in refs.into_iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		let source_index =
			*page_sources
				.get(&row.page_index)
				.ok_or_else(|| ExecutionError::Kernel {
					message: format!(
						"projected streamed preserved join missing spilled page source {}",
						row.page_index
					),
				})?;

		build_indices.push((source_index, row.row as usize));
	}

	let retained_positions = retained_columns
		.iter()
		.enumerate()
		.map(|(position, ordinal)| (ordinal.0 as usize, position))
		.collect::<BTreeMap<_, _>>();

	let mut columns = Vec::with_capacity(output_schema.fields().len());

	for (column_index, field) in output_schema.fields().iter().enumerate() {
		local::check(cancel)?;

		if let Some(retained_position) = retained_positions.get(&column_index).copied() {
			let source_columns = build_pages
				.iter()
				.map(|batch| batch.column(retained_position).as_ref())
				.collect::<Vec<_>>();

			let column = interleave(&source_columns, &build_indices)?;
			memory.keep(held, &column, "spill gather column")?;
			columns.push(column);
		} else {
			columns
				.push(leased_spill_default(field.data_type(), refs.len(), memory)?.transfer(held));
		}
	}

	Ok(RecordBatch::try_new(output_schema.clone(), columns)?)
}

pub(in crate::exec) async fn materialize_streamed_spilled_left_outer_matches(
	spilled: &mut SpilledInnerJoinBuild,

	probe_batch: &RecordBatch,

	matches: &[SpilledInnerJoinMatch],

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
	held: &mut crate::exec::local::memory::ColumnLeases,
) -> Result<RecordBatch, ExecutionError> {
	local::check(cancel)?;
	if matches.is_empty() {
		return Ok(RecordBatch::new_empty(output_schema.clone()));
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());

	let materialization_cap = join_output_materialization_memory_cap(memory_cap);

	let mut source_bytes = memory.reserve::<u8>(0, "spill page sources")?;
	let mut page_sources = BTreeMap::new();

	for (checked_rows, row) in matches.iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		source_bytes.tree_value(
			&mut page_sources,
			row.build.page_index,
			|| usize::MAX,
			"spill page sources",
		)?;
	}

	let _indices = memory.reserve::<usize>(page_sources.len(), "spill page keys")?;
	let page_indices = page_sources.keys().copied().collect::<Vec<_>>();

	for (source_index, page_index) in page_indices.iter().copied().enumerate() {
		local::check(cancel)?;

		page_sources.insert(page_index, source_index);
	}

	let mut build_pages = crate::exec::Batches::default();

	for page_index in page_indices {
		local::check(cancel)?;

		build_pages.push(
			spilled.read_batch_page(page_index).await?,
			memory,
			"spill gather pages",
		)?;
	}

	let estimated_output_bytes = join_take_index_bytes(matches.len())
		.saturating_add(join_interleave_index_bytes(matches.len()))
		.saturating_add(estimate_spilled_inner_build_selection_bytes(
			&build_pages,
			matches.len(),
		))
		.saturating_add(estimate_selected_batch_bytes(probe_batch, matches.len()));

	if cancel.is_none() && estimated_output_bytes > materialization_cap {
		return Err(budget_exhausted(
			BudgetDimension::Memory,
			"partitioned left outer output materialization",
			estimated_output_bytes,
			materialization_cap,
		));
	}

	let _build_indices = memory.reserve::<(usize, usize)>(matches.len(), "spill gather indices")?;
	let mut build_indices = Vec::with_capacity(matches.len());

	let _probe_indices = memory.reserve::<Option<u32>>(matches.len(), "spill gather indices")?;
	let mut probe_indices = Vec::with_capacity(matches.len());

	for (checked_rows, row) in matches.iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		let source_index =
			*page_sources
				.get(&row.build.page_index)
				.ok_or_else(|| ExecutionError::Kernel {
					message: format!(
						"partitioned left outer missing spilled page source {}",
						row.build.page_index
					),
				})?;

		build_indices.push((source_index, row.build.row as usize));

		probe_indices.push(Some(row.probe));
	}

	let mut columns = Vec::with_capacity(
		build_pages
			.first()
			.map(RecordBatch::num_columns)
			.unwrap_or(0)
			.saturating_add(probe_batch.num_columns()),
	);

	for column_index in 0..build_pages
		.first()
		.map(RecordBatch::num_columns)
		.unwrap_or(0)
	{
		local::check(cancel)?;

		let source_columns = build_pages
			.iter()
			.map(|batch| batch.column(column_index).as_ref())
			.collect::<Vec<_>>();

		let column = interleave(&source_columns, &build_indices)?;
		memory.keep(held, &column, "spill gather column")?;
		columns.push(column);
	}

	let probe_indices = UInt32Array::from(probe_indices);

	for column in probe_batch.columns() {
		local::check(cancel)?;

		let column = take(column, &probe_indices, None)?;
		memory.keep(held, &column, "spill gather column")?;
		columns.push(column);
	}

	Ok(RecordBatch::try_new(output_schema.clone(), columns)?)
}

pub(in crate::exec) async fn materialize_streamed_spilled_left_outer_unmatched(
	spilled: &mut SpilledInnerJoinBuild,

	refs: &[SpilledBatchRowRef],

	right_schema: &SchemaRef,

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
	held: &mut crate::exec::local::memory::ColumnLeases,
) -> Result<RecordBatch, ExecutionError> {
	local::check(cancel)?;
	if refs.is_empty() {
		return Ok(RecordBatch::new_empty(output_schema.clone()));
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());

	let materialization_cap = join_output_materialization_memory_cap(memory_cap);

	let mut source_bytes = memory.reserve::<u8>(0, "spill page sources")?;
	let mut page_sources = BTreeMap::new();

	for (checked_rows, row) in refs.into_iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		source_bytes.tree_value(
			&mut page_sources,
			row.page_index,
			|| usize::MAX,
			"spill page sources",
		)?;
	}

	let _indices = memory.reserve::<usize>(page_sources.len(), "spill page keys")?;
	let page_indices = page_sources.keys().copied().collect::<Vec<_>>();

	for (source_index, page_index) in page_indices.iter().copied().enumerate() {
		local::check(cancel)?;

		page_sources.insert(page_index, source_index);
	}

	let mut build_pages = crate::exec::Batches::default();

	for page_index in page_indices {
		local::check(cancel)?;

		build_pages.push(
			spilled.read_batch_page(page_index).await?,
			memory,
			"spill gather pages",
		)?;
	}

	let estimated_output_bytes = join_interleave_index_bytes(refs.len()).saturating_add(
		estimate_spilled_inner_build_selection_bytes(&build_pages, refs.len()),
	);

	if cancel.is_none() && estimated_output_bytes > materialization_cap {
		return Err(budget_exhausted(
			BudgetDimension::Memory,
			"partitioned left outer unmatched materialization",
			estimated_output_bytes,
			materialization_cap,
		));
	}

	let _build_indices = memory.reserve::<(usize, usize)>(refs.len(), "spill gather indices")?;
	let mut build_indices = Vec::with_capacity(refs.len());

	for (checked_rows, row) in refs.into_iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		let source_index =
			*page_sources
				.get(&row.page_index)
				.ok_or_else(|| ExecutionError::Kernel {
					message: format!(
						"partitioned left outer missing unmatched page source {}",
						row.page_index
					),
				})?;

		build_indices.push((source_index, row.row as usize));
	}

	let mut columns = Vec::with_capacity(output_schema.fields().len());

	for column_index in 0..build_pages
		.first()
		.map(RecordBatch::num_columns)
		.unwrap_or(0)
	{
		local::check(cancel)?;

		let source_columns = build_pages
			.iter()
			.map(|batch| batch.column(column_index).as_ref())
			.collect::<Vec<_>>();

		let column = interleave(&source_columns, &build_indices)?;
		memory.keep(held, &column, "spill gather column")?;
		columns.push(column);
	}

	for field in right_schema.fields() {
		local::check(cancel)?;

		columns.push(leased_spill_null(field.data_type(), refs.len(), memory)?.transfer(held));
	}

	Ok(RecordBatch::try_new(output_schema.clone(), columns)?)
}

pub(in crate::exec) fn materialize_streamed_spilled_inner_matches(
	page_map: &BTreeMap<usize, RecordBatch>,

	probe_batch: &RecordBatch,

	matches: &[SpilledInnerJoinMatch],

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
	held: &mut crate::exec::local::memory::ColumnLeases,
) -> Result<RecordBatch, ExecutionError> {
	local::check(cancel)?;
	if matches.is_empty() {
		return Ok(RecordBatch::new_empty(output_schema.clone()));
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());

	let materialization_cap = join_output_materialization_memory_cap(memory_cap);

	let mut source_bytes = memory.reserve::<u8>(0, "spill page sources")?;
	let mut page_sources = BTreeMap::new();

	for (checked_rows, row) in matches.iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		source_bytes.tree_value(
			&mut page_sources,
			row.build.page_index,
			|| usize::MAX,
			"spill page sources",
		)?;
	}

	let _indices = memory.reserve::<usize>(page_sources.len(), "spill page keys")?;
	let page_indices = page_sources.keys().copied().collect::<Vec<_>>();

	for (source_index, page_index) in page_indices.iter().copied().enumerate() {
		local::check(cancel)?;

		page_sources.insert(page_index, source_index);
	}

	let mut build_pages = crate::exec::Batches::default();

	for page_index in page_indices {
		local::check(cancel)?;

		build_pages.push(
			page_map
				.get(&page_index)
				.cloned()
				.ok_or_else(|| ExecutionError::Kernel {
					message: format!(
						"streamed inner join missing preloaded spilled page {page_index}"
					),
				})?,
			memory,
			"preloaded pages",
		)?;
	}

	let estimated_output_bytes = join_take_index_bytes(matches.len())
		.saturating_add(join_interleave_index_bytes(matches.len()))
		.saturating_add(estimate_spilled_inner_build_selection_bytes(
			&build_pages,
			matches.len(),
		))
		.saturating_add(estimate_selected_batch_bytes(probe_batch, matches.len()));

	if cancel.is_none() && estimated_output_bytes > materialization_cap {
		return Err(budget_exhausted(
			BudgetDimension::Memory,
			"streamed inner join output materialization",
			estimated_output_bytes,
			materialization_cap,
		));
	}

	let _build_indices = memory.reserve::<(usize, usize)>(matches.len(), "spill gather indices")?;
	let mut build_indices = Vec::with_capacity(matches.len());

	let _probe_indices = memory.reserve::<Option<u32>>(matches.len(), "spill gather indices")?;
	let mut probe_indices = Vec::with_capacity(matches.len());

	for (checked_rows, row) in matches.iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		let source_index =
			*page_sources
				.get(&row.build.page_index)
				.ok_or_else(|| ExecutionError::Kernel {
					message: format!(
						"streamed inner join missing spilled page source {}",
						row.build.page_index
					),
				})?;

		build_indices.push((source_index, row.build.row as usize));

		probe_indices.push(Some(row.probe));
	}

	let mut columns = Vec::with_capacity(
		build_pages
			.first()
			.map(RecordBatch::num_columns)
			.unwrap_or(0)
			.saturating_add(probe_batch.num_columns()),
	);

	for column_index in 0..build_pages
		.first()
		.map(RecordBatch::num_columns)
		.unwrap_or(0)
	{
		local::check(cancel)?;

		let source_columns = build_pages
			.iter()
			.map(|batch| batch.column(column_index).as_ref())
			.collect::<Vec<_>>();

		let column = interleave(&source_columns, &build_indices)?;
		memory.keep(held, &column, "spill gather column")?;
		columns.push(column);
	}

	let probe_indices = UInt32Array::from(probe_indices);

	for column in probe_batch.columns() {
		local::check(cancel)?;

		let column = take(column, &probe_indices, None)?;
		memory.keep(held, &column, "spill gather column")?;
		columns.push(column);
	}

	Ok(RecordBatch::try_new(output_schema.clone(), columns)?)
}

#[cfg(test)]
mod adr0777_tests {
	use super::*;

	#[test]
	fn adr0777_empty_selection_preserves_a_zero_column_schema() {
		let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
		let selected = select_join_partition_batch_with_buckets(&batch, &[], 0, None).unwrap();
		assert_eq!(selected.schema(), batch.schema());
		assert_eq!(selected.num_rows(), 0);
	}

	#[tokio::test]
	async fn adr0777_partition_holds_taken_columns_across_consumer_await() {
		let source = RecordBatch::try_from_iter([
			("k", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
			("v", Arc::new(StringArray::from(vec!["a"; 2])) as ArrayRef),
		])
		.unwrap();
		let indices = UInt32Array::from(vec![0, 1]);
		let bytes: usize = source
			.columns()
			.iter()
			.map(|col| {
				take(col, &indices, None)
					.unwrap()
					.to_data()
					.buffers()
					.iter()
					.map(|b| b.capacity())
					.sum::<usize>()
			})
			.sum();
		for precomputed in [true, false] {
			for short in [0, 1] {
				let limit = (bytes + 4096 - short) as u64;
				let mut local = local::LocalExecution::test_limit(limit);
				let ctx = local.test_context();
				let memory = ctx.memory();
				let owner = memory.0.unwrap();
				let selected = if precomputed {
					select_join_partition_batch_with_buckets(
						&source,
						&[Some(0); 2],
						0,
						ctx.cancel(),
					)
				} else {
					select_join_partition_batch(
						&source,
						&[ColumnOrdinal(0)],
						1,
						0,
						false,
						false,
						ctx.cancel(),
					)
				}
				.unwrap();
				tokio::task::yield_now().await;
				let consumer = memory.reserve::<u8>(4096, "partition consumer");
				if short == 1 {
					assert!(matches!(consumer, Err(ExecutionError::BudgetExhausted {
						dimension: BudgetDimension::Memory, producer: "partition consumer",
						requested, available, ..
					}) if requested.get() == limit + 1 && available.get() == limit));
				} else {
					let live = consumer.unwrap();
					assert_eq!(owner.snapshot().0, limit);
					drop(live);
				}
				assert_eq!(selected.columns(), source.columns());
				assert_eq!(owner.snapshot().0, bytes as u64);
				drop(selected);
				assert_eq!(owner.snapshot().0, 0);
			}
		}
	}

	#[test]
	fn adr0777_default_and_null_kernels_are_private_to_the_leased_constructors() {
		let own = include_str!("streamed_spill.rs")
			.split("#[cfg(test)]")
			.next()
			.unwrap();
		for (name, needle) in [
			("leased_spill_default", "default_array_for_unused_column("),
			("leased_spill_null", "new_null_array("),
		] {
			let sites = own.match_indices(needle).collect::<Vec<_>>();
			assert_eq!(sites.len(), 1, "{needle}");
			assert!(
				own[..sites[0].0]
					.rsplit_once("fn ")
					.unwrap()
					.1
					.starts_with(name)
			);
			for file in [include_str!("streaming.rs"), include_str!("spill.rs")] {
				assert!(!file.contains(needle), "{needle}");
			}
		}
	}
}

#[cfg(test)]
mod adr0780_scratch {
	use super::*;
	use crate::exec::expr::adr0778::refusal;
	use crate::ir::ColumnOrdinal;
	use arrow::array::{Int64Array, StringArray};
	fn input(widths: &[Option<usize>]) -> RecordBatch {
		let values = StringArray::from_iter(widths.iter().map(|v| v.map(|n| "v".repeat(n - 10))));
		RecordBatch::try_from_iter([
			("a", Arc::new(values) as ArrayRef),
			(
				"b",
				Arc::new(StringArray::from(vec![""; widths.len()])) as ArrayRef,
			),
		])
		.unwrap()
	}
	#[test]
	fn partition_growth_frees_old_scratch_first() {
		let batch = input(&[Some(1024), Some(65537), Some(65537), Some(65535), None]);
		let keys = [ColumnOrdinal(0), ColumnOrdinal(1)];
		let buckets = (batch.num_rows() * size_of::<Option<u32>>()) as u64;
		let peak = buckets + 65537;
		for (safe, retain) in [(false, false), (false, true), (true, false)] {
			let expected =
				precompute_join_partition_buckets(&batch, &keys, 7, safe, retain, None).unwrap();
			assert_eq!(expected[4].is_some(), safe || retain);
			for limit in [peak - 1, peak] {
				let owner = local::memory::QueryMemory::new(limit);
				let token = local::LocalCancel::with_memory(&owner);
				match precompute_join_partition_buckets(
					&batch,
					&keys,
					7,
					safe,
					retain,
					Some(&token),
				) {
					Ok(actual) => {
						assert_eq!(limit, peak);
						assert_eq!(&*actual, &*expected);
						assert_eq!(owner.snapshot(), (buckets, peak, 0));
						drop(actual);
					}
					Err(err) => {
						assert_eq!(limit, peak - 1);
						refusal(err, "partition key scratch", limit)
					}
				}
				assert_eq!(owner.snapshot().0, 0);
			}
		}
	}
	#[test]
	fn direct_selector_prices_even_short_reusable_keys() {
		for width in [21, 65535, 65536, 65537] {
			let batch = input(&[Some(width), Some(width)]);
			let keys = [ColumnOrdinal(0), ColumnOrdinal(1)];
			for safe in [true, false] {
				let routed =
					precompute_join_partition_buckets(&batch, &keys, 7, safe, false, None).unwrap();
				let other = (routed[0].unwrap() + 1) % 7;
				for limit in [width as u64 - 1, width as u64] {
					let owner = local::memory::QueryMemory::new(limit);
					let token = local::LocalCancel::with_memory(&owner);
					match select_join_partition_batch(
						&batch,
						&keys,
						7,
						other,
						safe,
						false,
						Some(&token),
					) {
						Ok(part) => {
							assert_eq!(limit, width as u64);
							drop(part);
							assert_eq!(owner.snapshot().1, limit);
						}
						Err(err) => {
							assert_eq!(limit + 1, width as u64);
							refusal(err, "partition key scratch", limit);
						}
					}
					assert_eq!(owner.snapshot().0, 0);
				}
			}
		}
	}
	#[test]
	fn fixed_width_buckets_skip_scratch() {
		let batch = RecordBatch::try_from_iter([(
			"v",
			Arc::new(Int64Array::from(vec![2, 1, 2])) as ArrayRef,
		)])
		.unwrap();
		let bytes = 3 * size_of::<Option<u32>>() as u64;
		let owner = local::memory::QueryMemory::new(bytes);
		let token = local::LocalCancel::with_memory(&owner);
		for safe in [false, true] {
			let build = |cancel: Option<&local::LocalCancel>| {
				precompute_join_partition_buckets(
					&batch,
					&[ColumnOrdinal(0)],
					3,
					safe,
					false,
					cancel,
				)
				.unwrap()
			};
			assert_eq!(&*build(Some(&token)), &*build(None));
			assert_eq!(owner.snapshot(), (0, bytes, 0));
		}
	}
}
