//! Gathering a join's selected rows into the output batch.
//!
//! Carved out of the join root by ADR 554's output-materialization line: run
//! tracking, the lazy index build, the zero-copy slice fast path and the
//! equivalence check that proves it are one body of work with one set of tests,
//! and they had grown to a third of the file that hosts them.
//!
//! Nothing here changed in the move. The carve exists so the next change to this
//! machinery is reviewed against its own module rather than against a join root
//! whose size bound had been raised twice to hold it.

use super::*;
pub(in crate::exec) fn materialize_reoriented_inner_selection(
	probe_batch: &RecordBatch,

	build_batch: &RecordBatch,

	selection: &[JoinOutputRow],

	output_schema: &arrow::datatypes::SchemaRef,

	memory_cap: u64,

	probe_columns_first: bool,
	cancel: Option<&local::LocalCancel>,
	held: &mut crate::exec::local::memory::ColumnLeases,
) -> Result<RecordBatch, ExecutionError> {
	local::check(cancel)?;
	if selection.is_empty() {
		return Ok(RecordBatch::new_empty(output_schema.clone()));
	}

	let estimated_output_bytes = estimate_join_materialization_bytes(
		JoinKind::Inner,
		probe_batch,
		build_batch,
		selection.len(),
	);

	let materialization_cap = join_output_materialization_memory_cap(memory_cap);

	if cancel.is_none() && estimated_output_bytes > materialization_cap {
		return Err(budget_exhausted(
			BudgetDimension::Memory,
			"reoriented join output materialization",
			estimated_output_bytes,
			materialization_cap,
		));
	}

	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());

	let _indices =
		memory.reserve::<(Option<u32>, Option<u32>)>(selection.len(), "join gather indices")?;
	let mut probe_indices = Vec::with_capacity(selection.len());

	let mut build_indices = Vec::with_capacity(selection.len());

	for (checked_rows, row) in selection.iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		match *row {
			JoinOutputRow::Paired { left, right } => {
				build_indices.push(Some(left));

				probe_indices.push(Some(right));
			}

			_ => return Err(invalid_join_selection(JoinKind::Inner, row)),
		}
	}

	let probe_indices = UInt32Array::from(probe_indices);

	let build_indices = UInt32Array::from(build_indices);

	let mut columns = Vec::with_capacity(probe_batch.num_columns() + build_batch.num_columns());

	if probe_columns_first {
		for column in probe_batch.columns() {
			local::check(cancel)?;

			let column = arrow::compute::take(column, &probe_indices, None)?;
			memory.keep(held, &column, "join gather")?;
			columns.push(column);
		}

		for column in build_batch.columns() {
			local::check(cancel)?;

			let column = arrow::compute::take(column, &build_indices, None)?;
			memory.keep(held, &column, "join gather")?;
			columns.push(column);
		}
	} else {
		for column in build_batch.columns() {
			local::check(cancel)?;

			let column = arrow::compute::take(column, &build_indices, None)?;
			memory.keep(held, &column, "join gather")?;
			columns.push(column);
		}

		for column in probe_batch.columns() {
			local::check(cancel)?;

			let column = arrow::compute::take(column, &probe_indices, None)?;
			memory.keep(held, &column, "join gather")?;
			columns.push(column);
		}
	}

	Ok(RecordBatch::try_new(output_schema.clone(), columns)?)
}

/// Tracks whether one side's indices form an EXACT contiguous ascending run over
/// the whole selection — the only shape a zero-copy slice can serve in place of
/// `take` while still returning a single `RecordBatch`.
///
/// A long run is not the same thing. A selection can carry a multi-million-row
/// prefix run followed by a scatter tail; exploiting that prefix would need
/// multiple output batches, and concatenating them back restores the copy the
/// slice avoided. Only a selection contiguous end to end is a drop-in
/// substitution — an upper bound of roughly a fifth of right-side gather time
/// on the measured board, which the whole-source restriction below narrows
/// further by an amount only a run can report.
///
/// Contiguity is necessary but not sufficient: [`Self::slice_offset`] also
/// requires the run to cover the whole source batch, because a slice retains
/// the source's whole buffers. See its comment for why.
#[derive(Clone, Copy)]
pub(super) struct ContiguousRun {
	start: Option<u32>,
	next: u32,
	intact: bool,
}

impl ContiguousRun {
	fn new() -> Self {
		Self {
			start: None,
			next: 0,
			intact: true,
		}
	}

	fn observe(&mut self, index: Option<u32>) {
		if !self.intact {
			return;
		}
		// A null cannot be sliced: the output row needs a null, and a slice of the
		// source produces a value.
		let Some(index) = index else {
			self.intact = false;
			return;
		};
		match self.start {
			None => {
				self.start = Some(index);
				self.next = index.wrapping_add(1);
			}
			Some(_) if index == self.next => {
				// `checked_add` for the same reason the locality probe uses it: at
				// `u32::MAX` a saturating successor would let a repeat look contiguous.
				match self.next.checked_add(1) {
					Some(next) => self.next = next,
					None => self.intact = false,
				}
			}
			Some(_) => self.intact = false,
		}
	}

	/// The slice offset, when this side is contiguous over exactly `rows` rows and
	/// stays inside `source_rows`. `None` means `take` must run.
	fn resolve(self, rows: usize, source_rows: usize) -> Option<usize> {
		if !self.intact {
			return None;
		}
		let start = self.start?;
		// The run must span exactly the rows being gathered. Callers happen to
		// observe once per selection row, but this function slices on the answer
		// and a shorter or longer run would slice the wrong span with the right
		// row count — a silent wrong answer, so it is checked here rather than
		// assumed of the caller.
		let observed = usize::try_from(self.next.checked_sub(start)?).ok()?;
		if observed != rows {
			return None;
		}
		let start = usize::try_from(start).ok()?;
		// Bounds are checked, never assumed: a slice past the source panics, and
		// these indices arrive from a probe loop this function does not own.
		(start.checked_add(rows)? <= source_rows).then_some(start)
	}

	/// The offset this side may be sliced at, or `None` when `take` must run.
	///
	/// Narrower than [`Self::resolve`] on purpose: the run must also cover the
	/// WHOLE source batch. `Array::slice` retains the source's entire backing
	/// buffers, so a four-row slice of a million-row batch keeps the million
	/// rows alive while the materialization budget charges it four. Whole-source
	/// coverage makes the retention non-amplifying — the output holds exactly
	/// what the input already held — which is what lets this cut land without
	/// touching the budget.
	///
	/// A mid-batch contiguous run is therefore still gathered by `take`. Serving
	/// it is a later cut, and it needs retained-memory accounting first, not
	/// just this arithmetic.
	fn slice_offset(self, rows: usize, source_rows: usize) -> Option<usize> {
		let offset = self.resolve(rows, source_rows)?;
		(offset == 0 && rows == source_rows).then_some(offset)
	}
}

/// What a side's gather consumes.
///
/// `slice_offset` carries the fast path's decision, made once by
/// [`ContiguousRun`] rather than re-derived by the gather. `array` is absent
/// exactly when the deferral held to the end — the indices would have been
/// `0..rows` and nothing needed them.
pub(super) struct SideIndices {
	_lease: Option<Arc<local::memory::Lease>>,
	array: Option<UInt32Array>,
	slice_offset: Option<usize>,
}

/// Builds a side's index vector, deferring the allocation while the selection is
/// still walking the whole source in order.
///
/// The slice fast path reads a side's rows straight out of the source when its
/// selection is an exact whole-source run. Until now the index vector was built
/// anyway and then dropped unread. This builder defers that allocation: it holds
/// nothing while the run could still turn out whole-source, and materializes —
/// backfilling the rows it has already accepted — the moment that becomes
/// impossible.
///
/// **One pass, never two.** The fallback backfills from the run it has already
/// observed rather than rescanning the selection: a second pass would trade an
/// allocation for a re-walk and could cost more than it saves on exactly the
/// scattered selections that are already the expensive case.
///
/// The deferral is only available when the selection could cover the source
/// exactly — `rows == source_rows` — because that is what
/// [`ContiguousRun::slice_offset`] requires. Any other shape builds eagerly, so
/// the lazy path adds no branch to selections it can never serve.
pub(super) struct LazyIndexBuilder {
	charge: local::memory::Charge,
	run: ContiguousRun,
	/// `None` while the allocation is still deferred.
	indices: Option<Vec<Option<u32>>>,
	/// Rows accepted so far. While deferred these are exactly `0..accepted`.
	accepted: usize,
	rows: usize,
	source_rows: usize,
}

impl LazyIndexBuilder {
	pub(super) fn fill_pair(
		kind: JoinKind,
		selection: &[JoinOutputRow],
		cancel: Option<&local::LocalCancel>,
		left: &mut Self,
		right: &mut Self,
	) -> Result<(), ExecutionError> {
		// A whole-source slice is impossible on either side. Both vectors
		// already have room for the entire selection, including nulls.
		if left.rows != left.source_rows && right.rows != right.source_rows {
			let li = left.indices.as_mut().expect("eager left indices");
			let ri = right.indices.as_mut().expect("eager right indices");
			assert!(
				li.is_empty()
					&& ri.is_empty()
					&& selection.len() == left.rows
					&& selection.len() == right.rows
			);
			Self::visit_pairs(kind, selection, cancel, |l, r| {
				li.push(l);
				ri.push(r);
				Ok(())
			})?;
			left.accepted = selection.len();
			right.accepted = selection.len();
			return Ok(());
		}
		Self::visit_pairs(kind, selection, cancel, |l, r| {
			left.try_push(l)?;
			right.try_push(r)
		})
	}

	fn visit_pairs(
		kind: JoinKind,
		selection: &[JoinOutputRow],
		cancel: Option<&local::LocalCancel>,
		mut push: impl FnMut(Option<u32>, Option<u32>) -> Result<(), ExecutionError>,
	) -> Result<(), ExecutionError> {
		for (i, row) in selection.iter().enumerate() {
			local::check_row(cancel, i)?;
			match *row {
				JoinOutputRow::Paired { left, right } => push(Some(left), Some(right))?,
				JoinOutputRow::LeftFillNull { left } => push(Some(left), None)?,
				JoinOutputRow::RightFillNull { right } => push(None, Some(right))?,
				JoinOutputRow::LeftPreserved { .. } | JoinOutputRow::RightPreserved { .. } => {
					return Err(invalid_join_selection(kind, row));
				}
			}
		}
		Ok(())
	}

	#[cfg(test)]
	pub(super) fn new(rows: usize, source_rows: usize, deferrable: bool) -> Self {
		Self::retained(
			rows,
			source_rows,
			deferrable,
			local::memory::Memory::default(),
		)
		.unwrap()
	}
	pub(super) fn retained(
		rows: usize,
		source_rows: usize,
		deferrable: bool,
		memory: local::memory::Memory<'_>,
	) -> Result<Self, ExecutionError> {
		let deferred = deferrable && rows == source_rows && rows > 0;
		let mut builder = Self {
			charge: memory.reserve::<u8>(0, "join indices")?,
			run: ContiguousRun::new(),
			indices: None,
			accepted: 0,
			rows,
			source_rows,
		};
		if !deferred {
			builder.materialize()?;
		}
		Ok(builder)
	}
	#[cfg(test)]
	pub(super) fn push(&mut self, index: Option<u32>) {
		self.try_push(index).unwrap();
	}
	pub(super) fn try_push(&mut self, index: Option<u32>) -> Result<(), ExecutionError> {
		self.run.observe(index);
		if let Some(indices) = self.indices.as_mut() {
			indices.push(index);
			self.accepted += 1;
			return Ok(());
		}
		// Still deferred only while a whole-source run remains reachable: the run
		// has to be intact AND anchored at zero, since `slice_offset` accepts no
		// other offset. The check is on the run's own state rather than on this
		// row, so a null — which breaks the run without being a wrong index —
		// materializes here too.
		if self.run.intact && self.run.start == Some(0) {
			self.accepted += 1;
			return Ok(());
		}
		self.materialize()?;
		let indices = self.indices.as_mut().expect("materialized above");
		indices.push(index);
		self.accepted += 1;
		Ok(())
	}

	/// Allocate and backfill the rows accepted while deferred.
	///
	/// Those rows were accepted only while the run was intact from zero, so their
	/// indices were exactly `0..accepted` — the backfill reconstructs them
	/// without consulting the selection again. A wrong bound here would gather
	/// the wrong rows with the right count, which is why
	/// `a_broken_run_backfills_exactly_what_the_eager_builder_would` compares the
	/// result against eager construction rather than against a row count.
	fn materialize(&mut self) -> Result<(), ExecutionError> {
		self.charge.resize(
			self.rows.saturating_mul(size_of::<Option<u32>>()),
			"join indices",
		)?;
		let mut indices = Vec::new();
		indices
			.try_reserve_exact(self.rows)
			.map_err(|e| ExecutionError::Kernel {
				message: e.to_string(),
			})?;
		self.charge.resize(
			indices.capacity().saturating_mul(size_of::<Option<u32>>()),
			"join indices",
		)?;
		indices.extend((0..self.accepted).map(|row| Some(row as u32)));
		self.indices = Some(indices);
		Ok(())
	}

	/// Finish the side, reporting the indices, the rows the deferral avoided
	/// materializing, and the rows it did materialize.
	///
	/// The two counts are the positive control: they are recorded per gather, so
	/// an index-build time that falls with nothing avoided means something else
	/// moved. Exactly one of them is non-zero — a side is deferred or it is not,
	/// and this cut never materializes part of one.
	#[cfg(test)]
	pub(super) fn finish(self) -> (SideIndices, u64, u64) {
		self.try_finish().unwrap()
	}
	pub(super) fn try_finish(mut self) -> Result<(SideIndices, u64, u64), ExecutionError> {
		// One decision, made by the run's own arithmetic. The loop's bookkeeping
		// says only whether an allocation is still avoidable; whether a slice is
		// legal stays with `slice_offset`, including the whole-source restriction
		// that keeps the retention non-amplifying.
		let slice_offset = self.run.slice_offset(self.rows, self.source_rows);
		if self.indices.is_none() {
			if slice_offset.is_some() {
				return Ok((
					SideIndices {
						_lease: None,
						array: None,
						slice_offset,
					},
					self.rows as u64,
					0,
				));
			}
			self.materialize()?;
		}
		let indices = self.indices.expect("materialized above");
		let array = UInt32Array::from(indices);
		let lease = self.charge.memory().array(&array, "join index array")?;
		Ok((
			SideIndices {
				_lease: lease,
				array: Some(array),
				slice_offset,
			},
			0,
			self.rows as u64,
		))
	}
}

/// Gather one side's columns, preferring a zero-copy slice over `take`.
///
/// Returns the rows the fast path served, so a caller can record whether it
/// actually fired rather than inferring it from a timing that moved.
///
/// When [`join_slice_equivalence_enabled`] is set, every column the fast path
/// serves is also gathered by `take` and the two are compared. That check is
/// opt-in for the same reason the locality probe is: it does the very work the
/// slice exists to avoid, so leaving it on would erase the effect being
/// measured. It is a correctness rail for a diagnostic run, not a guard.
pub(super) fn gather_side(
	batch: &RecordBatch,
	indices: &SideIndices,
	rows: usize,
	columns: &mut Vec<arrow::array::ArrayRef>,
	memory: local::memory::Memory<'_>,
	leases: &mut Vec<Option<Arc<local::memory::Lease>>>,
) -> Result<u64, ExecutionError> {
	if let Some(offset) = indices.slice_offset {
		// The equivalence check needs the array the slice replaced, so enabling it
		// also disables the deferral (see `LazyIndexBuilder::new`'s caller). Both
		// halves of that arrangement are the same doctrine: a diagnostic that
		// performs the work it measures cannot also time the board, and it
		// withholds timing authority for exactly that reason.
		let verify = join_slice_equivalence_enabled();
		for (position, column) in batch.columns().iter().enumerate() {
			let sliced = column.slice(offset, rows);
			if verify && let Some(array) = indices.array.as_ref() {
				verify_slice_matches_take(position, &sliced, column, array)?;
			}
			columns.push(sliced);
		}
		return Ok(rows as u64);
	}
	let array = indices
		.array
		.as_ref()
		.expect("a side that cannot slice always materializes its indices");
	for column in batch.columns() {
		let taken = arrow::compute::take(column, array, None)?;
		memory.keep(leases, &taken, "join gather")?;
		columns.push(taken);
	}
	Ok(0)
}

/// Whether a gather may defer its index-vector allocation.
///
/// False under the equivalence diagnostic, which compares each sliced column
/// against the `take` it replaced and therefore needs the very array the
/// deferral declines to build. That run measures correctness, not cost, and
/// already withholds timing authority — so paying for the array there costs
/// nothing this arc reads.
pub(super) fn index_deferral_available() -> bool {
	!join_slice_equivalence_enabled()
}

/// Environment variable enabling the slice/`take` equivalence check.
///
/// Opt-in, like the locality probe and for the same reason: the check gathers
/// every sliced column a second time with the `take` the slice replaced, so a
/// run with it on measures nothing about the optimization. Enable it to prove
/// the fast path is correct on real data; disable it to time the board.
pub const JOIN_SLICE_EQUIVALENCE_ENV: &str = "TORON_JOIN_SLICE_EQUIVALENCE";

/// Whether the slice/`take` equivalence check is enabled for this process.
pub fn join_slice_equivalence_enabled() -> bool {
	static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
	*ENABLED.get_or_init(|| std::env::var(JOIN_SLICE_EQUIVALENCE_ENV).is_ok())
}

/// Columns the equivalence check has compared and found equal in this process.
static SLICE_EQUIVALENCE_COLUMNS: std::sync::atomic::AtomicU64 =
	std::sync::atomic::AtomicU64::new(0);

/// How many columns the equivalence check has verified.
///
/// The positive control for the check itself. Without it a run that reported no
/// mismatch could not be told from a run where the fast path never fired, and
/// those two carry opposite conclusions.
pub fn join_slice_equivalence_columns_verified() -> u64 {
	SLICE_EQUIVALENCE_COLUMNS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Compare one sliced column against the `take` it replaced.
///
/// Fails the query rather than logging: this runs only under an explicit
/// diagnostic opt-in, where a mismatch means the fast path is producing wrong
/// rows and every later number in the run is worthless.
fn verify_slice_matches_take(
	position: usize,
	sliced: &arrow::array::ArrayRef,
	source: &arrow::array::ArrayRef,
	indices: &UInt32Array,
) -> Result<(), ExecutionError> {
	let taken = arrow::compute::take(source, indices, None)?;
	// `ArrayData`'s `PartialEq` is LOGICAL: it walks each array through its own
	// offset, so a slice starting mid-buffer and a freshly built `take` result
	// starting at zero compare equal when they carry the same rows. That is what
	// makes this check possible at all — a buffer-identity comparison would
	// reject every correct slice. It covers the data type, the length and the
	// null bitmap as well as the values, which is the part a value-only check
	// would miss.
	if sliced.to_data() != taken.to_data() {
		return Err(ExecutionError::Kernel {
			message: format!(
				"join output slice does not match take at column {position}: \
				 sliced {sliced_rows} rows of {sliced_type:?} with {sliced_nulls} nulls, \
				 take produced {taken_rows} rows of {taken_type:?} with {taken_nulls} nulls",
				sliced_rows = sliced.len(),
				sliced_type = sliced.data_type(),
				sliced_nulls = sliced.null_count(),
				taken_rows = taken.len(),
				taken_type = taken.data_type(),
				taken_nulls = taken.null_count(),
			),
		});
	}
	SLICE_EQUIVALENCE_COLUMNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	Ok(())
}

#[cfg(test)]
mod slice_fast_path_tests {
	use super::*;
	use arrow::array::{Int64Array, StringArray};
	use arrow::datatypes::{DataType, Field, Schema};
	use std::sync::Arc as StdArc;

	fn batch(prefix: &str, rows: i64) -> RecordBatch {
		let schema = StdArc::new(Schema::new(vec![
			Field::new(format!("{prefix}_id"), DataType::Int64, false),
			Field::new(format!("{prefix}_name"), DataType::Utf8, false),
		]));
		RecordBatch::try_new(
			schema,
			vec![
				StdArc::new(Int64Array::from_iter_values(0..rows)),
				StdArc::new(StringArray::from_iter_values(
					(0..rows).map(|row| format!("{prefix}-{row}")),
				)),
			],
		)
		.expect("fixture batch")
	}

	fn output_schema(left: &RecordBatch, right: &RecordBatch) -> arrow::datatypes::SchemaRef {
		let mut fields = left.schema().fields().to_vec();
		fields.extend(right.schema().fields().iter().cloned());
		StdArc::new(Schema::new(fields))
	}

	fn materialize(selection: &[JoinOutputRow]) -> RecordBatch {
		let left = batch("l", 8);
		let right = batch("r", 8);
		let schema = output_schema(&left, &right);
		materialize_join_selection(
			JoinKind::Inner,
			&left,
			&right,
			selection,
			&schema,
			u64::MAX,
			SideTakeTiming::AccountedElsewhere,
		)
		.expect("materialize")
	}

	/// Run one side through `gather_side`, reporting the rows the fast path served.
	///
	/// Built eagerly on purpose: this helper answers what the GATHER does with a
	/// given shape, so it hands over a materialized array in every case. Whether
	/// the array should have existed at all is the deferral's question, and
	/// `index_deferral_tests` asks it separately.
	fn gather(source: &RecordBatch, indices: &[u32]) -> u64 {
		let mut builder = LazyIndexBuilder::new(indices.len(), source.num_rows(), false);
		for index in indices {
			builder.push(Some(*index));
		}
		let (side, avoided, materialized) = builder.finish();
		assert_eq!(
			(avoided, materialized),
			(0, indices.len() as u64),
			"an eager builder materializes every row"
		);
		let mut columns = Vec::new();
		gather_side(
			source,
			&side,
			indices.len(),
			&mut columns,
			local::memory::Memory::default(),
			&mut Vec::new(),
		)
		.expect("gather")
	}

	/// The fast path must produce the SAME batch `take` would.
	///
	/// This is the test that matters: a slice with a wrong offset returns the
	/// wrong rows silently, with the right row count and the right types. No
	/// downstream check would catch it, and a query would simply return wrong
	/// answers.
	#[test]
	fn a_sliced_side_matches_what_take_would_have_produced() {
		// Right side ascends 0..8 over the whole eight-row source, so it slices.
		// Left side is scattered, so it takes. One batch, mixed strategies.
		let selection: Vec<JoinOutputRow> = [7u32, 1, 4, 0, 6, 2, 5, 3]
			.iter()
			.enumerate()
			.map(|(right, left)| JoinOutputRow::Paired {
				left: *left,
				right: right as u32,
			})
			.collect();
		let produced = materialize(&selection);

		let left_ids = produced
			.column(0)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("left id column");
		let right_ids = produced
			.column(2)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("right id column");
		let right_names = produced
			.column(3)
			.as_any()
			.downcast_ref::<StringArray>()
			.expect("right name column");

		assert_eq!(
			left_ids.values(),
			&[7, 1, 4, 0, 6, 2, 5, 3],
			"the taken side is unchanged"
		);
		assert_eq!(
			right_ids.values(),
			&[0, 1, 2, 3, 4, 5, 6, 7],
			"the sliced side must carry the source's own values"
		);
		assert_eq!(right_names.value(0), "r-0");
		assert_eq!(right_names.value(7), "r-7");
		assert_eq!(produced.num_rows(), 8);
	}

	/// The positive control for the whole cut: whole-source coverage slices, and
	/// nothing else does. Without this a passing value assertion cannot say
	/// whether the fast path ran at all.
	#[test]
	fn only_whole_source_coverage_takes_the_fast_path() {
		let source = batch("r", 8);
		assert_eq!(
			gather(&source, &[0, 1, 2, 3, 4, 5, 6, 7]),
			8,
			"an ascending run over the whole source slices"
		);
		assert_eq!(
			gather(&source, &[2, 3, 4, 5]),
			0,
			"a contiguous run inside the source must not slice: the slice would \
			 retain all eight rows while the budget charges four"
		);
		assert_eq!(
			gather(&source, &[0, 1, 2, 3]),
			0,
			"a prefix run is a sub-slice too, however tidy its offset"
		);
		assert_eq!(gather(&source, &[7, 1, 4, 0]), 0, "a scatter takes");
	}

	/// A mid-batch run still has to produce the right rows — it just gets them
	/// from `take`.
	#[test]
	fn a_mid_batch_run_falls_back_to_take_with_the_same_values() {
		let selection: Vec<JoinOutputRow> = [(7u32, 2u32), (1, 3), (4, 4), (0, 5)]
			.iter()
			.map(|(left, right)| JoinOutputRow::Paired {
				left: *left,
				right: *right,
			})
			.collect();
		let produced = materialize(&selection);

		let right_ids = produced
			.column(2)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("right id column");
		assert_eq!(right_ids.values(), &[2, 3, 4, 5]);
		assert_eq!(produced.num_rows(), 4);
	}

	/// A run that does not cover the whole selection must NOT slice.
	///
	/// This is the distinction the measurement turned on: a selection can carry a
	/// multi-million-row prefix run plus a scatter tail, and slicing that prefix
	/// would need multiple output batches. Only an end-to-end contiguous
	/// selection is a drop-in substitution.
	#[test]
	fn a_prefix_run_with_a_tail_does_not_slice() {
		let mut run = ContiguousRun::new();
		for index in 0..6u32 {
			run.observe(Some(index));
		}
		run.observe(Some(99));
		assert_eq!(
			run.resolve(7, 128),
			None,
			"a 6-row prefix inside a 7-row selection is not a whole-selection run"
		);
	}

	/// A null cannot be sliced: the output needs a null and a slice yields a value.
	#[test]
	fn a_null_breaks_the_fast_path() {
		let mut run = ContiguousRun::new();
		run.observe(Some(0));
		run.observe(None);
		run.observe(Some(1));
		assert_eq!(run.resolve(3, 128), None);
	}

	/// The slice must stay inside the source. Indices arrive from a probe loop
	/// this function does not own, and `Array::slice` panics out of bounds.
	#[test]
	fn a_run_past_the_source_end_does_not_slice() {
		let mut run = ContiguousRun::new();
		for index in 126..130u32 {
			run.observe(Some(index));
		}
		assert_eq!(
			run.resolve(4, 128),
			None,
			"126..130 does not fit in a 128-row source"
		);
		assert_eq!(
			run.resolve(2, 128),
			None,
			"the run length must match the rows"
		);
	}

	/// A whole-selection ascending run resolves to its start offset — and is
	/// still refused by `slice_offset` unless it covers the whole source.
	#[test]
	fn a_whole_selection_run_resolves_to_its_offset() {
		let mut run = ContiguousRun::new();
		for index in 5..9u32 {
			run.observe(Some(index));
		}
		assert_eq!(run.resolve(4, 128), Some(5));
		assert_eq!(
			run.slice_offset(4, 128),
			None,
			"the run arithmetic is sound but the retention restriction bites"
		);
		assert_eq!(run.slice_offset(4, 9), None, "offset 5 is not offset 0");

		let mut whole = ContiguousRun::new();
		for index in 0..4u32 {
			whole.observe(Some(index));
		}
		assert_eq!(whole.slice_offset(4, 4), Some(0));
	}

	/// Repeated `u32::MAX` must not look contiguous, for the same reason the
	/// locality probe uses `checked_add`.
	#[test]
	fn a_repeated_maximum_index_does_not_slice() {
		let mut run = ContiguousRun::new();
		run.observe(Some(u32::MAX));
		run.observe(Some(u32::MAX));
		assert_eq!(run.resolve(2, usize::MAX), None);
	}

	/// The assumption the whole equivalence check rests on: `ArrayData` equality
	/// is LOGICAL, so a mid-source slice equals a `take` result built from zero
	/// when the two carry the same rows.
	///
	/// If arrow ever compared buffer identity instead, the check would reject
	/// every correct slice and a diagnostic run would fail with a false alarm.
	/// This pins that, so the failure would land here and not in an atlas.
	#[test]
	fn equivalence_is_logical_not_buffer_identity() {
		let source = batch("r", 8);
		let indices = UInt32Array::from(vec![2u32, 3, 4, 5]);
		for position in 0..source.num_columns() {
			let column = source.column(position);
			verify_slice_matches_take(position, &column.slice(2, 4), column, &indices)
				.expect("a mid-source slice carrying the same rows must verify");
		}
	}

	/// Why the fast path is restricted to whole-source coverage: a slice keeps the
	/// source's ALLOCATION alive, while `take` allocates for the rows it produced.
	///
	/// This is the fact no value-equality check can see. A four-row slice of a
	/// large batch would be charged four rows by the materialization estimate and
	/// retain the whole thing, so `slice_offset` refuses it. If arrow ever made
	/// `slice` copy, this test would fail and the restriction could be revisited.
	#[test]
	fn a_slice_retains_the_whole_source_allocation() {
		let source = batch("r", 1_024);
		let column = source.column(0);
		let indices = UInt32Array::from(vec![2u32, 3, 4, 5]);

		let sliced = column.slice(2, 4);
		let taken = arrow::compute::take(column, &indices, None).expect("take");

		let source_capacity = column.to_data().buffers()[0].capacity();
		let sliced_capacity = sliced.to_data().buffers()[0].capacity();
		let taken_capacity = taken.to_data().buffers()[0].capacity();

		assert_eq!(
			sliced_capacity, source_capacity,
			"a slice retains the source's whole allocation"
		);
		assert!(
			taken_capacity < sliced_capacity,
			"take allocates for the rows it produced ({taken_capacity} bytes), \
			 the slice retains {sliced_capacity}"
		);
	}

	/// The discriminating half: the check must REJECT a wrong slice. Without
	/// this, a clean diagnostic run would only prove the check never fires.
	#[test]
	fn a_slice_at_the_wrong_offset_is_rejected() {
		let source = batch("r", 8);
		let indices = UInt32Array::from(vec![2u32, 3, 4, 5]);
		let column = source.column(1);
		// Off by one: the right row count, the right type, the wrong rows —
		// exactly the failure no downstream check would catch.
		let wrong = column.slice(1, 4);
		let error = verify_slice_matches_take(1, &wrong, column, &indices)
			.expect_err("a slice one row off must not verify");
		assert!(
			format!("{error:?}").contains("does not match take"),
			"the error must name what failed: {error:?}"
		);
	}

	/// Nulls are part of the comparison, not just values.
	#[test]
	fn a_null_bitmap_difference_is_rejected() {
		let schema = StdArc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
		let column: arrow::array::ArrayRef =
			StdArc::new(Int64Array::from(vec![Some(0), None, Some(2), Some(3)]));
		let source = RecordBatch::try_new(schema, vec![StdArc::clone(&column)]).expect("fixture");
		let column = source.column(0);

		let indices = UInt32Array::from(vec![0u32, 1, 2, 3]);
		verify_slice_matches_take(0, &column.slice(0, 4), column, &indices)
			.expect("a whole-source slice keeps the null in place");

		// Same values in the overlapping rows, different null placement.
		let shifted = UInt32Array::from(vec![2u32, 3, 0, 1]);
		verify_slice_matches_take(0, &column.slice(0, 4), column, &shifted)
			.expect_err("a moved null must not verify");
	}

	/// The tally is the positive control, so it has to count.
	#[test]
	fn verified_columns_are_counted() {
		let source = batch("r", 4);
		let indices = UInt32Array::from(vec![0u32, 1, 2, 3]);
		let before = join_slice_equivalence_columns_verified();
		verify_slice_matches_take(0, &source.column(0).slice(0, 4), source.column(0), &indices)
			.expect("verify");
		assert!(
			join_slice_equivalence_columns_verified() > before,
			"a verified column must advance the tally"
		);
	}
}

#[cfg(test)]
mod index_deferral_tests {
	use super::*;
	use crate::distributed::task_telemetry::TaskTelemetry;
	use arrow::array::Int64Array;
	use arrow::datatypes::{DataType, Field, Schema};
	use std::sync::Arc as StdArc;

	fn source(prefix: &str, rows: i64) -> RecordBatch {
		let schema = StdArc::new(Schema::new(vec![Field::new(
			format!("{prefix}_id"),
			DataType::Int64,
			true,
		)]));
		RecordBatch::try_new(
			schema,
			vec![StdArc::new(Int64Array::from_iter_values(0..rows))],
		)
		.expect("fixture batch")
	}

	/// Build one side both ways and return `(lazy, eager)` index arrays, with the
	/// lazy build's avoided and materialized row counts.
	fn both_ways(
		indices: &[Option<u32>],
		source_rows: usize,
	) -> (SideIndices, SideIndices, u64, u64) {
		let mut lazy = LazyIndexBuilder::new(indices.len(), source_rows, true);
		let mut eager = LazyIndexBuilder::new(indices.len(), source_rows, false);
		for index in indices {
			lazy.push(*index);
			eager.push(*index);
		}
		let (lazy, avoided, materialized) = lazy.finish();
		let (eager, eager_avoided, _) = eager.finish();
		assert_eq!(eager_avoided, 0, "the eager builder never avoids a row");
		(lazy, eager, avoided, materialized)
	}

	fn ascending(rows: usize) -> Vec<Option<u32>> {
		(0..rows).map(|row| Some(row as u32)).collect()
	}

	/// A whole-source run allocates nothing: the gather reads the source directly,
	/// and its indices would have been `0..rows`.
	#[test]
	fn a_whole_source_run_materializes_no_indices() {
		let (lazy, _, avoided, materialized) = both_ways(&ascending(64), 64);

		assert!(
			lazy.array.is_none(),
			"a deferred whole-source run must reach the gather with no index array"
		);
		assert_eq!(lazy.slice_offset, Some(0));
		assert_eq!(
			(avoided, materialized),
			(64, 0),
			"every row avoided, none materialized"
		);
	}

	/// The correctness rail: a broken run must backfill EXACTLY what the eager
	/// builder would have produced.
	///
	/// The backfill reconstructs the deferred prefix from the run rather than from
	/// the selection, so an off-by-one would gather the wrong rows with the right
	/// count and the right types — silently wrong answers, invisible downstream.
	/// Compared as `ArrayData`, which covers the null bitmap as well as values.
	#[test]
	fn a_broken_run_backfills_exactly_what_the_eager_builder_would() {
		let shapes: Vec<(&str, Vec<Option<u32>>)> = vec![
			(
				"break at the second row",
				vec![Some(0), Some(7), Some(2), Some(3)],
			),
			(
				"break at the last row",
				vec![Some(0), Some(1), Some(2), Some(0)],
			),
			(
				"never anchored at zero",
				vec![Some(1), Some(2), Some(3), Some(4)],
			),
			("a null mid-run", vec![Some(0), Some(1), None, Some(3)]),
			("a null at the head", vec![None, Some(1), Some(2), Some(3)]),
			("a repeat", vec![Some(0), Some(1), Some(1), Some(2)]),
			("descending tail", vec![Some(0), Some(1), Some(2), Some(1)]),
		];

		for (label, indices) in shapes {
			let (lazy, eager, avoided, materialized) = both_ways(&indices, 4);
			let lazy_array = lazy
				.array
				.as_ref()
				.unwrap_or_else(|| panic!("{label}: a broken run must materialize"));
			let eager_array = eager.array.as_ref().expect("eager always materializes");

			assert_eq!(
				lazy_array.to_data(),
				eager_array.to_data(),
				"{label}: the backfilled vector must equal eager construction"
			);
			assert_eq!(
				(avoided, materialized),
				(0, indices.len() as u64),
				"{label}: a materialized side avoids nothing"
			);
			assert_eq!(
				lazy.slice_offset, None,
				"{label}: a broken run is not sliceable"
			);
		}
	}

	/// A selection that cannot cover the source never enters the lazy path.
	///
	/// `slice_offset` requires whole-source coverage, so a contiguous prefix of a
	/// larger batch is ineligible however tidy it looks — and deferring for it
	/// would buy a backfill and no slice.
	#[test]
	fn a_selection_shorter_than_its_source_never_defers() {
		let (lazy, eager, avoided, materialized) = both_ways(&ascending(4), 64);

		assert_eq!(
			lazy.array.as_ref().expect("materialized").to_data(),
			eager.array.as_ref().expect("materialized").to_data()
		);
		assert_eq!((avoided, materialized), (0, 4));
		assert_eq!(lazy.slice_offset, None);
	}

	/// The equivalence diagnostic and the deferral are mutually exclusive by
	/// construction: the check compares against the array the deferral declines
	/// to build.
	#[test]
	fn the_equivalence_check_and_the_deferral_are_exclusive() {
		assert_eq!(
			index_deferral_available(),
			!join_slice_equivalence_enabled(),
			"a diagnostic run must keep its index arrays; a measuring run must not \
			 be forced to build them"
		);
	}

	/// End to end through the gather: the deferral fires, the slice still serves
	/// the side, and the rows are the ones `take` would have produced.
	#[test]
	fn a_deferred_side_still_gathers_the_same_rows() {
		let left = source("l", 8);
		let right = source("r", 8);
		let mut fields = left.schema().fields().to_vec();
		fields.extend(right.schema().fields().iter().cloned());
		let schema = StdArc::new(Schema::new(fields));
		let selection: Vec<JoinOutputRow> = (0..8)
			.map(|row| JoinOutputRow::Paired {
				left: 7 - row,
				right: row,
			})
			.collect();
		let slot: Option<Arc<Mutex<TaskTelemetry>>> =
			Some(Arc::new(Mutex::new(TaskTelemetry::default())));

		let batch = materialize_join_selection(
			JoinKind::Inner,
			&left,
			&right,
			&selection,
			&schema,
			u64::MAX,
			SideTakeTiming::Charged(&slot),
		)
		.expect("materialize");

		let right_values = batch
			.column(1)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("right column");
		assert_eq!(
			right_values.values(),
			&[0, 1, 2, 3, 4, 5, 6, 7],
			"the deferred side must still deliver its rows in selection order"
		);
		let left_values = batch
			.column(0)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("left column");
		assert_eq!(
			left_values.values(),
			&[7, 6, 5, 4, 3, 2, 1, 0],
			"the scattered side is unaffected by the other side's deferral"
		);

		let guard = slot.as_ref().unwrap().lock().unwrap();
		assert_eq!(
			(
				guard.counters.join_output_index_rows_avoided,
				guard.counters.join_output_index_rows_materialized
			),
			(8, 8),
			"one side deferred and one side materialized, both counted"
		);
		assert_eq!(
			(
				guard.counters.join_output_left_slice_rows,
				guard.counters.join_output_right_slice_rows
			),
			(0, 8),
			"slice coverage is unchanged by the deferral: the same side slices, \
			 the same rows"
		);
	}
}

#[test]
fn adr0774_deferred_indices_charge_before_backfill() {
	let bytes = (4 * size_of::<Option<u32>>()) as u64;
	for limit in [bytes - 1, bytes] {
		let owner = local::memory::QueryMemory::new(limit);
		let memory = local::memory::Memory(Some(&owner));
		let mut builder = LazyIndexBuilder::retained(4, 4, true, memory).unwrap();
		for i in 0..3 {
			builder.try_push(Some(i)).unwrap();
		}
		assert_eq!(owner.snapshot(), (0, 0, 0));
		let result = builder.try_push(None);
		if limit == bytes {
			result.unwrap();
			assert_eq!(
				builder.indices.as_deref(),
				Some(&[Some(0), Some(1), Some(2), None][..])
			);
			assert_eq!(owner.snapshot(), (bytes, bytes, 0));
		} else {
			assert!(
				matches!(result,Err(ExecutionError::BudgetExhausted{producer:"join indices",dimension:crate::distributed::budget::BudgetDimension::Memory,requested,available,..}) if requested.get()==bytes&&available.get()==limit)
			);
			assert!(builder.indices.is_none());
		}
		drop(builder);
		assert_eq!(owner.snapshot().0, 0);
	}
}

#[test]
fn adr0774_eager_pair_charges_both_sides_before_filling() {
	let pairs = [
		JoinOutputRow::Paired { left: 0, right: 1 },
		JoinOutputRow::LeftFillNull { left: 0 },
		JoinOutputRow::RightFillNull { right: 0 },
	];
	let bytes = size_of::<Option<u32>>() as u64 * pairs.len() as u64;
	for limit in [2 * bytes - 1, 2 * bytes] {
		let owner = local::memory::QueryMemory::new(limit);
		let memory = local::memory::Memory(Some(&owner));
		let mut left = LazyIndexBuilder::retained(pairs.len(), 1, true, memory).unwrap();
		let right = LazyIndexBuilder::retained(pairs.len(), 2, true, memory);
		if limit < 2 * bytes {
			assert!(
				matches!(right, Err(ExecutionError::BudgetExhausted {producer: "join indices", requested, available, ..}) if requested.get()==2*bytes && available.get()==limit)
			);
			assert!(left.indices.as_ref().unwrap().is_empty());
		} else {
			let mut right = right.unwrap();
			LazyIndexBuilder::fill_pair(JoinKind::FullOuter, &pairs, None, &mut left, &mut right)
				.unwrap();
			assert_eq!(owner.snapshot(), (limit, limit, 0));
			assert_eq!(left.indices.unwrap(), [Some(0), Some(0), None]);
			assert_eq!(right.indices.unwrap(), [Some(1), None, Some(0)]);
		}
	}
}
