use super::*;
use crate::exec::expr::FilteredBatch;

fn build_spill_rows(
	rows: usize,
	left_key_arrays: &[ArrayRef],
	null_safe_keys: bool,
	cancel: Option<&local::LocalCancel>,
	build_rows: &mut HashMap<Vec<u8>, Vec<u32>>,
	slots: &mut local::memory::Charge,
	payload: &mut local::memory::Charge,
) -> Result<(), ExecutionError> {
	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	for row in 0..rows {
		local::check_row(cancel, row)?;

		let Some(mut key) = temporary_key(
			JoinKeyPlan::Generic,
			left_key_arrays,
			row,
			null_safe_keys,
			cancel,
		)?
		else {
			continue;
		};
		if memory.0.is_some() && !build_rows.contains_key(key.encoded()) {
			memory.hash_capacity(build_rows, slots, "spill slots")?;
			key.retain(payload, "spill key")?;
		}
		let JoinKey::Generic(encoded) = key.key else {
			unreachable!()
		};
		let rows = build_rows.entry(encoded).or_default();
		drop(key.charge);
		memory.grow_shared(rows, payload, "spill rows")?;
		rows.push(u32::try_from(row).map_err(|_| ExecutionError::Kernel {
			message: "join build row index exceeds UInt32 take index".to_string(),
		})?);
	}

	Ok(())
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn execute_spilled_hash_join(
	kind: JoinKind,

	left_batch: &RecordBatch,

	right_batch: &RecordBatch,

	left_key_arrays: &[ArrayRef],

	right_key_arrays: &[ArrayRef],

	output_schema: &arrow::datatypes::SchemaRef,

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	task_budget: TaskBudget,

	telemetry: JoinTiming,

	spill_file_ops: Arc<dyn SpillFileOps>,

	spill_dir: PathBuf,
	cancel: Option<&local::LocalCancel>,
) -> Result<crate::exec::Batches, ExecutionError> {
	local::check(cancel)?;
	let key_plan = JoinKeyPlan::from_key_arrays(left_key_arrays, right_key_arrays, null_safe_keys);

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut slots = memory.reserve::<u8>(0, "spill slots")?;
	let mut payload = memory.reserve::<u8>(0, "spill payload")?;
	let mut build_rows: HashMap<Vec<u8>, Vec<u32>> = HashMap::new();

	// ADR0551-SITE: join/execute_spilled_hash_join/Build/1

	let mut build_scope = telemetry.open_operator_transition(PhaseOperatorKind::Build);

	let build_result = build_spill_rows(
		left_batch.num_rows(),
		left_key_arrays,
		null_safe_keys,
		cancel,
		&mut build_rows,
		&mut slots,
		&mut payload,
	);

	if let Err(error) = build_result {
		build_scope.discard_before_measurement();

		return Err(error);
	}

	record_task_telemetry(&telemetry, |_task| {
		build_scope.finish_at_measurement();
	});

	build_scope.commit_after_write();

	if build_rows.is_empty() {
		let _bitmap = super::bitmap_charge(kind, left_batch.num_rows(), cancel)?;
		let mut selection = crate::exec::join::Selection::new(cancel, "join selection");

		for row in 0..right_batch.num_rows() {
			local::check_row(cancel, row)?;

			append_unmatched_probe_row(kind, row, &mut selection)?;
		}

		append_build_side_after_probe_rows(
			kind,
			left_batch.num_rows(),
			build_match_bitmap(kind, left_batch.num_rows()).as_deref(),
			&mut selection,
			cancel,
		)?;

		let mut gathered = Vec::new();
		return local::memory::Memory(local::ledger(cancel).as_ref()).single(
			materialize_join_selection_with_cancel(
				kind,
				left_batch,
				right_batch,
				&selection,
				output_schema,
				task_budget.memory.get(),
				crate::exec::join::SideTakeTiming::AccountedElsewhere,
				cancel,
				&mut gathered,
			)?,
			"join output",
		);
	}

	if owner.is_none() {
		guard_spill_retained_entry_memory(
			left_batch,
			right_batch,
			&build_rows,
			task_budget.memory.get(),
		)?;
	}

	// ADR0551-SITE: join/execute_spilled_hash_join/Spill/1

	let mut spill_scope = telemetry.open_operator_transition(PhaseOperatorKind::Spill);

	let mut spilled =
		match SpilledJoinBuild::write(build_rows, key_plan, task_budget, spill_file_ops, spill_dir)
			.await
		{
			Ok(spilled) => spilled,

			Err(error) => {
				spill_scope.discard_before_measurement();

				return Err(error);
			}
		};
	drop((slots, payload));

	record_task_telemetry(&telemetry, |task| {
		spill_scope.finish_at_measurement();

		task.counters.spill_bytes = task
			.counters
			.spill_bytes
			.saturating_add(spilled.spill_bytes());
	});

	spill_scope.commit_after_write();

	// ADR0551-SITE: join/execute_spilled_hash_join/Probe/1

	let mut probe_scope = telemetry.open_operator_transition(PhaseOperatorKind::Probe);

	let result = probe_spilled_hash_join(
		kind,
		&mut spilled,
		right_batch,
		right_key_arrays,
		left_batch,
		output_schema,
		match_filter,
		null_safe_keys,
		task_budget.memory.get(),
		cancel,
	)
	.await;

	record_task_telemetry(&telemetry, |task| {
		probe_scope.finish_at_measurement();

		if let Ok(batches) = &result {
			let matched_rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();

			task.counters.add_matched_rows(matched_rows as u64, false);
		}
	});

	probe_scope.commit_after_write();

	spilled.cleanup().await;

	result
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn execute_spilled_hash_join_into_global_aggregate(
	executor: &Executor,

	kind: JoinKind,

	left_batch: &RecordBatch,

	right_batch: &RecordBatch,

	left_key_arrays: &[ArrayRef],

	right_key_arrays: &[ArrayRef],

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: Option<&BoundExprProgram>,

	aggr_expr: &[BoundAggregateCall],

	aggregate_state: &mut [AggState],

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	task_budget: TaskBudget,

	telemetry: JoinTiming,

	spill_file_ops: Arc<dyn SpillFileOps>,

	spill_dir: PathBuf,
	cancel: Option<&local::LocalCancel>,
) -> Result<u64, ExecutionError> {
	local::check(cancel)?;
	let key_plan = JoinKeyPlan::from_key_arrays(left_key_arrays, right_key_arrays, null_safe_keys);

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut slots = memory.reserve::<u8>(0, "spill slots")?;
	let mut payload = memory.reserve::<u8>(0, "spill payload")?;
	let mut build_rows: HashMap<Vec<u8>, Vec<u32>> = HashMap::new();

	// ADR0551-SITE: join/execute_spilled_hash_join_into_global_aggregate/Build/1

	let mut build_scope = telemetry.open_operator_transition(PhaseOperatorKind::Build);

	let build_result = build_spill_rows(
		left_batch.num_rows(),
		left_key_arrays,
		null_safe_keys,
		cancel,
		&mut build_rows,
		&mut slots,
		&mut payload,
	);

	if let Err(error) = build_result {
		build_scope.discard_before_measurement();

		return Err(error);
	}

	record_task_telemetry(&telemetry, |_task| {
		build_scope.finish_at_measurement();
	});

	build_scope.commit_after_write();

	if build_rows.is_empty() {
		let _bitmap = super::bitmap_charge(kind, left_batch.num_rows(), cancel)?;
		let mut selection = crate::exec::join::Selection::new(cancel, "join selection");

		for row in 0..right_batch.num_rows() {
			local::check_row(cancel, row)?;

			append_unmatched_probe_row(kind, row, &mut selection)?;
		}

		append_build_side_after_probe_rows(
			kind,
			left_batch.num_rows(),
			build_match_bitmap(kind, left_batch.num_rows()).as_deref(),
			&mut selection,
			cancel,
		)?;

		let output_rows = selection.len() as u64;

		fold_join_selection_chunks_into_global_aggregate(
			executor,
			kind,
			left_batch,
			right_batch,
			&selection,
			join_output_schema,
			filter_predicate,
			aggr_expr,
			aggregate_state,
			task_budget.memory.get(),
			cancel,
		)?;

		return Ok(output_rows);
	}

	if owner.is_none() {
		guard_spill_retained_entry_memory(
			left_batch,
			right_batch,
			&build_rows,
			task_budget.memory.get(),
		)?;
	}

	// ADR0551-SITE: join/execute_spilled_hash_join_into_global_aggregate/Spill/1

	let mut spill_scope = telemetry.open_operator_transition(PhaseOperatorKind::Spill);

	let mut spilled =
		match SpilledJoinBuild::write(build_rows, key_plan, task_budget, spill_file_ops, spill_dir)
			.await
		{
			Ok(spilled) => spilled,

			Err(error) => {
				spill_scope.discard_before_measurement();

				return Err(error);
			}
		};
	drop((slots, payload));

	record_task_telemetry(&telemetry, |task| {
		spill_scope.finish_at_measurement();

		task.counters.spill_bytes = task
			.counters
			.spill_bytes
			.saturating_add(spilled.spill_bytes());
	});

	spill_scope.commit_after_write();

	// ADR0551-SITE: join/execute_spilled_hash_join_into_global_aggregate/Probe/1

	let mut probe_scope = telemetry.open_operator_transition(PhaseOperatorKind::Probe);

	let result = probe_spilled_hash_join_into_global_aggregate(
		executor,
		kind,
		&mut spilled,
		right_batch,
		right_key_arrays,
		left_batch,
		join_output_schema,
		filter_predicate,
		aggr_expr,
		aggregate_state,
		match_filter,
		null_safe_keys,
		task_budget.memory.get(),
		cancel,
	)
	.await;

	record_task_telemetry(&telemetry, |task| {
		probe_scope.finish_at_measurement();

		if let Ok(output_rows) = &result {
			task.counters.add_matched_rows(*output_rows, false);
		}
	});

	probe_scope.commit_after_write();

	spilled.cleanup().await;

	result
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn visit_spilled_hash_join_filtered_chunks<F>(
	executor: &Executor,

	kind: JoinKind,

	left_batch: &RecordBatch,

	right_batch: &RecordBatch,

	left_key_arrays: &[ArrayRef],

	right_key_arrays: &[ArrayRef],

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: Option<&BoundExprProgram>,

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	task_budget: TaskBudget,

	telemetry: JoinTiming,

	spill_file_ops: Arc<dyn SpillFileOps>,

	spill_dir: PathBuf,

	visit_filtered_batch: &mut F,
	cancel: Option<&local::LocalCancel>,
) -> Result<u64, ExecutionError>
where
	F: FnMut(RecordBatch) -> Result<(), ExecutionError>,
{
	local::check(cancel)?;
	let key_plan = JoinKeyPlan::from_key_arrays(left_key_arrays, right_key_arrays, null_safe_keys);

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut slots = memory.reserve::<u8>(0, "spill slots")?;
	let mut payload = memory.reserve::<u8>(0, "spill payload")?;
	let mut build_rows: HashMap<Vec<u8>, Vec<u32>> = HashMap::new();

	// ADR0551-SITE: join/visit_spilled_hash_join_filtered_chunks/Build/1

	let mut build_scope = telemetry.open_operator_transition(PhaseOperatorKind::Build);

	let build_result = build_spill_rows(
		left_batch.num_rows(),
		left_key_arrays,
		null_safe_keys,
		cancel,
		&mut build_rows,
		&mut slots,
		&mut payload,
	);

	if let Err(error) = build_result {
		build_scope.discard_before_measurement();

		return Err(error);
	}

	record_task_telemetry(&telemetry, |_task| {
		build_scope.finish_at_measurement();
	});

	build_scope.commit_after_write();

	if build_rows.is_empty() {
		let _bitmap = super::bitmap_charge(kind, left_batch.num_rows(), cancel)?;
		let mut selection = crate::exec::join::Selection::new(cancel, "join selection");

		for row in 0..right_batch.num_rows() {
			local::check_row(cancel, row)?;

			append_unmatched_probe_row(kind, row, &mut selection)?;
		}

		append_build_side_after_probe_rows(
			kind,
			left_batch.num_rows(),
			build_match_bitmap(kind, left_batch.num_rows()).as_deref(),
			&mut selection,
			cancel,
		)?;

		let output_rows = selection.len() as u64;

		visit_join_selection_filtered_chunks(
			executor,
			kind,
			left_batch,
			right_batch,
			&selection,
			join_output_schema,
			filter_predicate,
			task_budget.memory.get(),
			visit_filtered_batch,
			cancel,
		)?;

		return Ok(output_rows);
	}

	if owner.is_none() {
		guard_spill_retained_entry_memory(
			left_batch,
			right_batch,
			&build_rows,
			task_budget.memory.get(),
		)?;
	}

	// ADR0551-SITE: join/visit_spilled_hash_join_filtered_chunks/Spill/1

	let mut spill_scope = telemetry.open_operator_transition(PhaseOperatorKind::Spill);

	let mut spilled =
		match SpilledJoinBuild::write(build_rows, key_plan, task_budget, spill_file_ops, spill_dir)
			.await
		{
			Ok(spilled) => spilled,

			Err(error) => {
				spill_scope.discard_before_measurement();

				return Err(error);
			}
		};
	drop((slots, payload));

	record_task_telemetry(&telemetry, |task| {
		spill_scope.finish_at_measurement();

		task.counters.spill_bytes = task
			.counters
			.spill_bytes
			.saturating_add(spilled.spill_bytes());
	});

	spill_scope.commit_after_write();

	// ADR0551-SITE: join/visit_spilled_hash_join_filtered_chunks/Probe/1

	let mut probe_scope = telemetry.open_operator_transition(PhaseOperatorKind::Probe);

	let result = probe_spilled_hash_join_filtered_chunks(
		executor,
		kind,
		&mut spilled,
		right_batch,
		right_key_arrays,
		left_batch,
		join_output_schema,
		filter_predicate,
		match_filter,
		null_safe_keys,
		task_budget.memory.get(),
		visit_filtered_batch,
		cancel,
	)
	.await;

	record_task_telemetry(&telemetry, |task| {
		probe_scope.finish_at_measurement();

		if let Ok(output_rows) = &result {
			task.counters.add_matched_rows(*output_rows, false);
		}
	});

	probe_scope.commit_after_write();

	spilled.cleanup().await;

	result
}

pub(in crate::exec) async fn probe_spilled_hash_join(
	kind: JoinKind,

	spilled: &mut SpilledJoinBuild,

	right_batch: &RecordBatch,

	right_key_arrays: &[ArrayRef],

	left_batch: &RecordBatch,

	output_schema: &arrow::datatypes::SchemaRef,

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
) -> Result<crate::exec::Batches, ExecutionError> {
	local::check(cancel)?;
	let _bitmap = super::bitmap_charge(kind, left_batch.num_rows(), cancel)?;
	let mut selection = crate::exec::join::Selection::new(cancel, "join selection");

	let mut matched_build_rows = build_match_bitmap(kind, left_batch.num_rows());

	let mut residual = JoinMatchResidual::new(match_filter, left_batch, right_batch);

	for row in 0..right_batch.num_rows() {
		local::check_row(cancel, row)?;

		let Some(key) = temporary_key(
			JoinKeyPlan::Generic,
			right_key_arrays,
			row,
			null_safe_keys,
			cancel,
		)?
		else {
			append_unmatched_probe_row(kind, row, &mut selection)?;
			continue;
		};
		let matches = spilled.lookup(key.encoded()).await?;
		drop(key);

		let matched = append_join_matches_for_kind(
			kind,
			row,
			matches.into_iter(),
			matched_build_rows.as_deref_mut(),
			&mut selection,
			&mut residual,
			cancel,
		)?;

		if !matched {
			append_unmatched_probe_row(kind, row, &mut selection)?;
		}
	}

	append_build_side_after_probe_rows(
		kind,
		left_batch.num_rows(),
		matched_build_rows.as_deref(),
		&mut selection,
		cancel,
	)?;

	let mut gathered = Vec::new();
	local::memory::Memory(local::ledger(cancel).as_ref()).single(
		materialize_join_selection_with_cancel(
			kind,
			left_batch,
			right_batch,
			&selection,
			output_schema,
			memory_cap,
			crate::exec::join::SideTakeTiming::AccountedElsewhere,
			cancel,
			&mut gathered,
		)?,
		"join output",
	)
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn probe_spilled_hash_join_into_global_aggregate(
	executor: &Executor,

	kind: JoinKind,

	spilled: &mut SpilledJoinBuild,

	right_batch: &RecordBatch,

	right_key_arrays: &[ArrayRef],

	left_batch: &RecordBatch,

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: Option<&BoundExprProgram>,

	aggr_expr: &[BoundAggregateCall],

	aggregate_state: &mut [AggState],

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
) -> Result<u64, ExecutionError> {
	local::check(cancel)?;
	let _bitmap = super::bitmap_charge(kind, left_batch.num_rows(), cancel)?;
	let mut selection = crate::exec::join::Selection::new(cancel, "join selection");

	let mut matched_build_rows = build_match_bitmap(kind, left_batch.num_rows());

	let mut residual = JoinMatchResidual::new(match_filter, left_batch, right_batch);

	for row in 0..right_batch.num_rows() {
		local::check_row(cancel, row)?;

		let Some(key) = temporary_key(
			JoinKeyPlan::Generic,
			right_key_arrays,
			row,
			null_safe_keys,
			cancel,
		)?
		else {
			append_unmatched_probe_row(kind, row, &mut selection)?;
			continue;
		};
		let matches = spilled.lookup(key.encoded()).await?;
		drop(key);

		let matched = append_join_matches_for_kind(
			kind,
			row,
			matches.into_iter(),
			matched_build_rows.as_deref_mut(),
			&mut selection,
			&mut residual,
			cancel,
		)?;

		if !matched {
			append_unmatched_probe_row(kind, row, &mut selection)?;
		}
	}

	append_build_side_after_probe_rows(
		kind,
		left_batch.num_rows(),
		matched_build_rows.as_deref(),
		&mut selection,
		cancel,
	)?;

	let output_rows = selection.len() as u64;

	fold_join_selection_chunks_into_global_aggregate(
		executor,
		kind,
		left_batch,
		right_batch,
		&selection,
		join_output_schema,
		filter_predicate,
		aggr_expr,
		aggregate_state,
		memory_cap,
		cancel,
	)?;

	Ok(output_rows)
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) async fn probe_spilled_hash_join_filtered_chunks<F>(
	executor: &Executor,

	kind: JoinKind,

	spilled: &mut SpilledJoinBuild,

	right_batch: &RecordBatch,

	right_key_arrays: &[ArrayRef],

	left_batch: &RecordBatch,

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: Option<&BoundExprProgram>,

	match_filter: Option<&BoundExprProgram>,

	null_safe_keys: bool,

	memory_cap: u64,

	visit_filtered_batch: &mut F,
	cancel: Option<&local::LocalCancel>,
) -> Result<u64, ExecutionError>
where
	F: FnMut(RecordBatch) -> Result<(), ExecutionError>,
{
	local::check(cancel)?;
	let _bitmap = super::bitmap_charge(kind, left_batch.num_rows(), cancel)?;
	let mut selection = crate::exec::join::Selection::new(cancel, "join selection");

	let mut matched_build_rows = build_match_bitmap(kind, left_batch.num_rows());

	let mut residual = JoinMatchResidual::new(match_filter, left_batch, right_batch);

	for row in 0..right_batch.num_rows() {
		local::check_row(cancel, row)?;

		let Some(key) = temporary_key(
			JoinKeyPlan::Generic,
			right_key_arrays,
			row,
			null_safe_keys,
			cancel,
		)?
		else {
			append_unmatched_probe_row(kind, row, &mut selection)?;
			continue;
		};
		let matches = spilled.lookup(key.encoded()).await?;
		drop(key);

		let matched = append_join_matches_for_kind(
			kind,
			row,
			matches.into_iter(),
			matched_build_rows.as_deref_mut(),
			&mut selection,
			&mut residual,
			cancel,
		)?;

		if !matched {
			append_unmatched_probe_row(kind, row, &mut selection)?;
		}
	}

	append_build_side_after_probe_rows(
		kind,
		left_batch.num_rows(),
		matched_build_rows.as_deref(),
		&mut selection,
		cancel,
	)?;

	let output_rows = selection.len() as u64;

	visit_join_selection_filtered_chunks(
		executor,
		kind,
		left_batch,
		right_batch,
		&selection,
		join_output_schema,
		filter_predicate,
		memory_cap,
		visit_filtered_batch,
		cancel,
	)?;

	Ok(output_rows)
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) fn fold_join_selection_chunks_into_global_aggregate(
	executor: &Executor,

	kind: JoinKind,

	left_batch: &RecordBatch,

	right_batch: &RecordBatch,

	selection: &[JoinOutputRow],

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: Option<&BoundExprProgram>,

	aggr_expr: &[BoundAggregateCall],

	aggregate_state: &mut [AggState],

	memory_cap: u64,
	cancel: Option<&local::LocalCancel>,
) -> Result<(), ExecutionError> {
	local::check(cancel)?;
	for chunk in selection.chunks(CROSS_JOIN_OUTPUT_CHUNK_ROWS) {
		local::check(cancel)?;

		let mut gathered = Vec::new();
		let batch = materialize_join_selection_with_cancel(
			kind,
			left_batch,
			right_batch,
			chunk,
			join_output_schema,
			memory_cap,
			crate::exec::join::SideTakeTiming::AccountedElsewhere,
			cancel,
			&mut gathered,
		)?;

		let batch = if let Some(predicate) = filter_predicate {
			let filtered = executor.filter_bound_batch(predicate, batch, "filter predicate")?;
			gathered.clear();
			filtered
		} else {
			FilteredBatch::from(batch)
		};

		executor.fold_global_aggregate_state(aggregate_state, aggr_expr, &batch)?;
	}

	Ok(())
}

#[allow(clippy::too_many_arguments)]

pub(in crate::exec) fn visit_join_selection_filtered_chunks<F>(
	executor: &Executor,

	kind: JoinKind,

	left_batch: &RecordBatch,

	right_batch: &RecordBatch,

	selection: &[JoinOutputRow],

	join_output_schema: &arrow::datatypes::SchemaRef,

	filter_predicate: Option<&BoundExprProgram>,

	memory_cap: u64,

	visit_filtered_batch: &mut F,
	cancel: Option<&local::LocalCancel>,
) -> Result<(), ExecutionError>
where
	F: FnMut(RecordBatch) -> Result<(), ExecutionError>,
{
	local::check(cancel)?;
	for chunk in selection.chunks(CROSS_JOIN_OUTPUT_CHUNK_ROWS) {
		local::check(cancel)?;

		let mut gathered = Vec::new();
		let batch = materialize_join_selection_with_cancel(
			kind,
			left_batch,
			right_batch,
			chunk,
			join_output_schema,
			memory_cap,
			crate::exec::join::SideTakeTiming::AccountedElsewhere,
			cancel,
			&mut gathered,
		)?;

		let batch = if let Some(predicate) = filter_predicate {
			let filtered = executor.filter_bound_batch(predicate, batch, "filter predicate")?;
			gathered.clear();
			filtered
		} else {
			FilteredBatch::from(batch)
		};

		if batch.num_rows() > 0 {
			let (batch, _filtered) = batch.into_filter_parts();
			visit_filtered_batch(batch)?;
		}
	}

	Ok(())
}

pub(in crate::exec) fn key_arrays(
	batch: &RecordBatch,

	keys: &[crate::ir::ColumnOrdinal],
) -> Result<Vec<ArrayRef>, ExecutionError> {
	keys.iter()
		.map(|key| {
			let ordinal = usize::try_from(key.0).expect("column ordinal fits usize");

			batch
				.columns()
				.get(ordinal)
				.cloned()
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: format!("join key column ordinal {ordinal} out of bounds"),
				})
		})
		.collect()
}

pub(in crate::exec) fn join_key_bytes(
	key_arrays: &[ArrayRef],

	row: usize,
) -> Result<Option<Vec<u8>>, ExecutionError> {
	let mut encoded = Vec::new();

	for array in key_arrays {
		if array.is_null(row) {
			return Ok(None);
		}

		encode_partition_key_value(array.as_ref(), row, &mut encoded)?;
	}

	Ok(Some(encoded))
}

pub(in crate::exec) fn join_key_bytes_null_safe(
	key_arrays: &[ArrayRef],

	row: usize,
) -> Result<Vec<u8>, ExecutionError> {
	let mut encoded = Vec::new();

	for array in key_arrays {
		encode_partition_key_value(array.as_ref(), row, &mut encoded)?;
	}

	Ok(encoded)
}

pub(in crate::exec) fn estimated_build_hash_bytes(key_arrays: &[ArrayRef], rows: usize) -> u64 {
	let key_width = key_arrays
		.iter()
		.map(|array| crate::ir::hash_join_build_key_width(array.data_type()))
		.sum::<usize>();

	crate::ir::estimated_hash_join_build_bytes(rows, key_width)
}

pub(in crate::exec) fn estimate_spill_retained_entry_bytes(
	left_batch: &RecordBatch,

	right_batch: &RecordBatch,

	build_rows: &HashMap<Vec<u8>, Vec<u32>>,
) -> u64 {
	record_batch_memory_bytes(left_batch)
		.saturating_add(record_batch_memory_bytes(right_batch))
		.saturating_add(estimate_spill_build_map_bytes(build_rows))
}

pub(in crate::exec) fn guard_spill_retained_entry_memory(
	left_batch: &RecordBatch,

	right_batch: &RecordBatch,

	build_rows: &HashMap<Vec<u8>, Vec<u32>>,

	memory_cap: u64,
) -> Result<(), ExecutionError> {
	let retained_bytes = estimate_spill_retained_entry_bytes(left_batch, right_batch, build_rows);

	let retained_cap = join_spill_retained_footprint_memory_cap(memory_cap);

	if retained_bytes > retained_cap {
		return Err(budget_exhausted(
			BudgetDimension::Memory,
			"join spill retained entry",
			retained_bytes,
			retained_cap,
		));
	}

	Ok(())
}

pub(in crate::exec) fn join_spill_retained_footprint_memory_cap(memory_cap: u64) -> u64 {
	memory_cap.saturating_mul(JOIN_SPILL_RETAINED_FOOTPRINT_MEMORY_CAP_MULTIPLIER)
}

pub(in crate::exec) fn record_batch_memory_bytes(batch: &RecordBatch) -> u64 {
	u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX)
}

pub(in crate::exec) fn estimate_spill_build_map_bytes(
	build_rows: &HashMap<Vec<u8>, Vec<u32>>,
) -> u64 {
	let bucket_bytes = build_rows
		.capacity()
		.saturating_mul(std::mem::size_of::<(Vec<u8>, Vec<u32>)>().saturating_add(16));

	build_rows
		.iter()
		.map(|(key, rows)| {
			key.capacity()
				.saturating_add(rows.capacity().saturating_mul(std::mem::size_of::<u32>()))
		})
		.fold(
			u64::try_from(bucket_bytes).unwrap_or(u64::MAX),
			|total, bytes| total.saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX)),
		)
}

pub(in crate::exec) fn budget_exhausted(
	dimension: BudgetDimension,

	source: &'static str,

	requested: u64,

	available: u64,
) -> ExecutionError {
	ExecutionError::BudgetExhausted {
		dimension,

		producer: source,

		requested: ByteCount::new(requested),

		available: ByteCount::new(available),

		detail: Default::default(),
	}
}

pub(in crate::exec) fn budget_exhausted_with_detail(
	dimension: BudgetDimension,

	source: &'static str,

	requested: u64,

	available: u64,

	detail: crate::error::BudgetExhaustedDetail,
) -> ExecutionError {
	ExecutionError::BudgetExhausted {
		dimension,

		producer: source,

		requested: ByteCount::new(requested),

		available: ByteCount::new(available),

		detail,
	}
}

// Five identical rows fill the first four row slots, then grow.
// The peak is the fifth key beside the retained key and the old
// vector. The new vector must never overlap the duplicate key.
#[cfg(test)]
pub(super) fn duplicate_fixture<K, R>() -> (RecordBatch, u64) {
	let width = 65537;
	let text = "k".repeat(width - 5);
	let batch = RecordBatch::try_from_iter([(
		"k",
		Arc::new(arrow::array::StringArray::from(vec![text.as_str(); 5])) as ArrayRef,
	)])
	.unwrap();
	let slots = HashMap::<K, Vec<R>>::with_capacity(1).capacity() * (size_of::<(K, Vec<R>)>() + 16);
	(batch, (slots + 2 * width + 4 * size_of::<R>()) as u64)
}

#[cfg(test)]
mod adr0780_spill_keys {
	use super::*;
	use crate::exec::spill_io;
	use arrow::array::StringArray;
	use std::sync::{
		Mutex,
		atomic::{AtomicBool, Ordering},
	};
	use std::time::Duration;

	#[test]
	fn duplicate_spill_key_drops_before_rows_grow() {
		let (batch, peak) = super::duplicate_fixture::<Vec<u8>, u32>();
		for limit in [peak, peak - 1] {
			let owner = local::memory::QueryMemory::new(limit);
			let cancel = local::LocalCancel::with_memory(&owner);
			{
				let memory = local::memory::Memory(Some(&owner));
				let mut slots = memory.reserve::<u8>(0, "spill slots").unwrap();
				let mut payload = memory.reserve::<u8>(0, "spill payload").unwrap();
				let mut rows = HashMap::new();
				let result = build_spill_rows(
					batch.num_rows(),
					batch.columns(),
					false,
					Some(&cancel),
					&mut rows,
					&mut slots,
					&mut payload,
				);
				if limit == peak {
					result.unwrap();
					assert_eq!(rows.values().next().unwrap(), &[0, 1, 2, 3, 4]);
					assert_eq!(owner.snapshot().1, peak);
				} else {
					crate::exec::expr::adr0778::refusal(
						result.unwrap_err(),
						"temporary join key",
						limit,
					);
				}
			}
			assert_eq!(owner.snapshot().0, 0);
		}
	}

	async fn parked(stop: bool) {
		let root = std::env::temp_dir().join(format!("toron-keys-{}", uuid::Uuid::new_v4()));
		let mut execution =
			local::LocalExecution::fixture(root.clone(), 32 << 20, local::LocalCancel::new());
		let ctx = execution.test_context();
		let (tx, rx) = std::sync::mpsc::channel();
		let release = Mutex::new(rx);
		let armed = Arc::new(AtomicBool::new(false));
		let gate = armed.clone();
		let entered = Arc::new(tokio::sync::Notify::new());
		let signal = entered.clone();
		Arc::get_mut(ctx.local.as_mut().unwrap()).unwrap().io_hook = Some(Arc::new(move || {
			if gate.swap(false, Ordering::AcqRel) {
				signal.notify_one();
				release
					.lock()
					.unwrap()
					.recv_timeout(Duration::from_secs(10))
					.unwrap();
			}
		}));
		spill_io::prepare(ctx).await.unwrap();
		let owner = ctx.memory().0.unwrap();
		let text = "k".repeat(65532);
		let batch = RecordBatch::try_from_iter([(
			"k",
			Arc::new(StringArray::from(vec![text.as_str()])) as ArrayRef,
		)])
		.unwrap();
		let encoded = join_key_bytes(batch.columns(), 0).unwrap().unwrap();
		let mut build = SpilledJoinBuild::write(
			HashMap::from([(encoded.clone(), vec![0, 0])]),
			JoinKeyPlan::Generic,
			ctx.task_budget,
			ctx.join_spill_file_ops.clone(),
			ctx.join_spill_dir.clone(),
		)
		.await
		.unwrap();
		let baseline = owner.snapshot().0;
		let cap = ctx.task_budget.memory.get();
		armed.store(true, Ordering::Release);
		let schema = batch.schema();
		let probe = probe_spilled_hash_join(
			JoinKind::Inner,
			&mut build,
			&batch,
			batch.columns(),
			&batch,
			&schema,
			None,
			false,
			cap,
			ctx.cancel(),
		);
		let observe = async {
			entered.notified().await;
			let used = owner.snapshot().0;
			if stop {
				ctx.cancel().unwrap().cancel();
			} else {
				// Truncate only this fixture's private spill while the read is parked.
				let file = std::fs::read_dir(&ctx.join_spill_dir)
					.unwrap()
					.next()
					.unwrap()
					.unwrap()
					.path();
				std::fs::OpenOptions::new()
					.write(true)
					.open(file)
					.unwrap()
					.set_len(0)
					.unwrap();
			}
			tx.send(()).unwrap();
			used
		};
		let (result, used) = tokio::time::timeout(Duration::from_secs(15), async {
			tokio::join!(probe, observe)
		})
		.await
		.unwrap();
		let after = owner.snapshot().0;
		build.cleanup().await;
		let state = ctx.local.as_ref().unwrap();
		state.drain().await;
		spill_io::finish(state).await.unwrap();
		assert_eq!(state.outstanding(), 0);
		assert!(!ctx.join_spill_dir.exists());
		std::fs::remove_dir(root).unwrap();
		assert_eq!(owner.snapshot().0, 0);
		if stop {
			assert!(matches!(
				result,
				Err(ExecutionError::Storage(
					crate::error::StorageError::Cancelled
				))
			));
		} else {
			assert!(
				matches!(result,Err(ExecutionError::Kernel{message}) if message.contains("join spill read failed"))
			);
		}
		assert_eq!(after, baseline);
		assert_eq!(used, baseline + 65537);
	}

	#[tokio::test]
	async fn key_refusal_precedes_read_and_partial_matches_remain_paid() {
		let root = std::env::temp_dir().join(format!("toron-keys-{}", uuid::Uuid::new_v4()));
		let mut execution =
			local::LocalExecution::fixture(root.clone(), 32 << 20, local::LocalCancel::new());
		let ctx = execution.test_context();
		spill_io::prepare(ctx).await.unwrap();
		let memory = ctx.memory();
		let owner = memory.0.unwrap();
		let text = "k".repeat(65532);
		let batch = RecordBatch::try_from_iter([(
			"k",
			Arc::new(StringArray::from(vec![text.as_str()])) as ArrayRef,
		)])
		.unwrap();
		let key = join_key_bytes(batch.columns(), 0).unwrap().unwrap();
		let mut build = SpilledJoinBuild::write(
			HashMap::from([(key.clone(), vec![0, 0])]),
			JoinKeyPlan::Generic,
			ctx.task_budget,
			ctx.join_spill_file_ops.clone(),
			ctx.join_spill_dir.clone(),
		)
		.await
		.unwrap();
		let cap = ctx.task_budget.memory.get();
		let pressure = memory
			.reserve::<u8>(memory.remaining(0) as usize - 65536, "other worker")
			.unwrap();
		let refused = probe_spilled_hash_join(
			JoinKind::Inner,
			&mut build,
			&batch,
			batch.columns(),
			&batch,
			&batch.schema(),
			None,
			false,
			cap,
			ctx.cancel(),
		)
		.await;
		let remaining = memory.remaining(0);
		drop(pressure);
		// Prime the page cache separately so only the returned row buffer is new.
		drop(build.lookup(&key).await.unwrap());
		let cached = owner.snapshot().0;
		let mut iter = build.lookup(&key).await.unwrap().into_iter();
		assert_eq!(iter.next(), Some(0));
		assert_eq!(iter.len(), 1);
		let partial = owner.snapshot().0;
		drop(iter);
		let released = owner.snapshot().0;
		// The cached lookup needs the wide key and four decoded slots.
		// It must release the key before reserving the selection. Use
		// narrow payloads to isolate lookup from output materialization.
		let free = 65537 + 4 * size_of::<u32>();
		let pressure = memory
			.reserve::<u8>(memory.remaining(0) as usize - free, "other worker")
			.unwrap();
		let narrow = RecordBatch::try_from_iter([(
			"id",
			Arc::new(arrow::array::Int64Array::from(vec![1])) as ArrayRef,
		)])
		.unwrap();
		let schema = Arc::new(arrow::datatypes::Schema::new(vec![
			arrow::datatypes::Field::new("a", DataType::Int64, true),
			arrow::datatypes::Field::new("b", DataType::Int64, true),
		]));
		let hit = probe_spilled_hash_join(
			JoinKind::Inner,
			&mut build,
			&narrow,
			batch.columns(),
			&narrow,
			&schema,
			None,
			false,
			cap,
			ctx.cancel(),
		)
		.await;
		drop(pressure);
		let count = hit.map(|b| b.iter().map(RecordBatch::num_rows).sum::<usize>());
		build.cleanup().await;
		spill_io::finish(ctx.local.as_ref().unwrap()).await.unwrap();
		std::fs::remove_dir(root).unwrap();
		assert_eq!(owner.snapshot().0, 0);
		assert_eq!(count.unwrap(), 2);
		assert_eq!(partial, cached + 4 * size_of::<u32>() as u64);
		assert_eq!(released, cached);
		assert_eq!(remaining, 65536);
		crate::exec::expr::adr0778::refusal(refused.err().unwrap(), "temporary join key", cap);
	}

	#[tokio::test]
	async fn probe_cancelled_during_read() {
		parked(true).await
	}
	#[tokio::test]
	async fn probe_io_error_during_read() {
		parked(false).await
	}
}
