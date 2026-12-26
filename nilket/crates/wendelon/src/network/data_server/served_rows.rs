//! Wendelon ADR 0177: the rows a source serves for a child, taken from its verification.
//!
//! A source serves a repair fetch only from rows it has just verified against its own
//! complete intent. The verification reads each stored frame of the child once and hands
//! over every row it verified ([`VerifiedRows`]). [`ServedRows`] takes them:
//!
//! - Each row is projected to the generation it resolved at and copied out of its frame in
//!   the call that hands it over. Nothing kept here shares a buffer with a stored frame, so
//!   what is held for the answer is the child's own rows and never a frame for each of them.
//! - A dictionary column's values are kept once each, however many rows name one, and a row
//!   keeps its value's number. The answer gets one dictionary, of the values its rows name,
//!   so it is refused for a dictionary only when its rows name more different values than
//!   the column's key type can.
//! - Rows arrive in the order the frames were read. The answer is in the manifest's order,
//!   and every refusal of the answer is decided in that order, after the verification.
//! - A row's own copy costs a few hundred bytes for each column beside its values, so the
//!   copies are joined [`CHUNK_ROWS`] at a time.
//!
//! Nothing here reads the store. Its tests are with the verification's, in
//! `child_writes/serving/tests.rs`.

use super::child_writes::{ChildRefusal, ResolvedGeneration, SchemaGenerations, VerifiedRows};
use super::*;
use arrow::array::{Array, ArrayRef, AsArray, UInt32Array, make_array};
use arrow::compute::CastOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use arrow::error::ArrowError;
use arrow::row::{OwnedRow, RowConverter, SortField};

/// The copied rows joined into one batch at a time.
const CHUNK_ROWS: usize = 1024;

/// The rows of one child, as its verification hands them over.
pub(super) struct ServedRows<'g> {
	/// By manifest position: the row the verification handed over for it. A position the
	/// verification handed no row for is a typed tombstone's.
	kept: Vec<Option<Kept<'g>>>,
	/// The copied rows of each generation met, in the order met. A child's rows are written
	/// at one generation, so a child that is served has one.
	groups: Vec<Group>,
	/// The rows joined into one chunk: [`CHUNK_ROWS`].
	chunk_rows: usize,
}

struct Kept<'g> {
	resolved: ResolvedGeneration<'g>,
	/// Its group and its number among that group's rows, or why it has no copy.
	row: Result<(usize, usize), ChildRefusal>,
}

/// The copied rows of one generation, in the order they were handed over.
struct Group {
	generation: u64,
	/// By column: a dictionary column's different values, and `None` for any other column.
	values: Vec<Option<Values>>,
	/// The schema of the copies: the rows' own, with a value's number for a dictionary column.
	copies: SchemaRef,
	/// Joined rows, the chunk's row count in each.
	chunks: Vec<RecordBatch>,
	/// The rows not yet joined, fewer than a chunk.
	open: Vec<RecordBatch>,
	/// Why a chunk could not be joined; the answer is then refused with it.
	failed: Option<String>,
}

impl Group {
	/// For rows of `schema` at `generation`.
	fn of(generation: u64, schema: &Schema) -> Result<Self, ArrowError> {
		let values = schema
			.fields()
			.iter()
			.map(|field| Values::of(field.data_type()))
			.collect::<Result<Vec<_>, _>>()?;
		let copies = schema.fields().iter().zip(&values).map(|(field, values)| {
			let number = || Field::new(field.name(), DataType::UInt32, true);
			values
				.as_ref()
				.map_or_else(|| field.as_ref().clone(), |_| number())
		});
		Ok(Self {
			generation,
			copies: Arc::new(Schema::new(copies.collect::<Vec<_>>())),
			values,
			chunks: Vec::new(),
			open: Vec::new(),
			failed: None,
		})
	}

	/// Keeps a copy of `row`, a one-row slice of a stored frame, and answers its number among
	/// this group's rows. No buffer of the copy is one of the frame's.
	fn keep(&mut self, row: &RecordBatch, chunk_rows: usize) -> Result<usize, ArrowError> {
		let first = UInt32Array::from(vec![0_u32]);
		let columns = row
			.columns()
			.iter()
			.zip(&mut self.values)
			.map(|(column, values)| match values {
				Some(values) => {
					let number = values.number(column)?;
					Ok(Arc::new(UInt32Array::from(vec![number])) as ArrayRef)
				}
				None => arrow::compute::take(column, &first, None),
			})
			.collect::<Result<Vec<_>, ArrowError>>()?;
		let copy = RecordBatch::try_new(self.copies.clone(), columns)?;
		let number = self.chunks.len() * chunk_rows + self.open.len();
		self.open.push(copy);
		if self.open.len() == chunk_rows {
			self.join();
		}
		Ok(number)
	}

	/// Joins the open rows into one chunk.
	fn join(&mut self) {
		if self.open.is_empty() {
			return;
		}
		match arrow::compute::concat_batches(&self.copies, &self.open) {
			Ok(chunk) => self.chunks.push(chunk),
			Err(error) => {
				self.failed.get_or_insert(error.to_string());
			}
		}
		self.open.clear();
	}
}

/// The different values of one dictionary column among a group's rows, each kept once, in
/// Arrow's row format. A frame's dictionary is never kept: `take` on a dictionary column
/// copies its keys and shares its values, and joining such columns with Arrow may repeat a
/// value, which then uses up a key the column's key type does not have.
struct Values {
	/// Of the column's values. A table's descriptor has no dictionary whose values are a
	/// dictionary, and a projected row has its descriptor's types.
	format: RowConverter,
	/// Each different value and its number, in the order first met.
	known: HashMap<OwnedRow, u32>,
}

impl Values {
	/// For a column of type `column`; `None` for a column that is no dictionary.
	fn of(column: &DataType) -> Result<Option<Self>, ArrowError> {
		let DataType::Dictionary(_, values) = column else {
			return Ok(None);
		};
		Ok(Some(Self {
			format: RowConverter::new(vec![SortField::new(values.as_ref().clone())])?,
			known: HashMap::new(),
		}))
	}

	/// The number of the value that the one row of `column` names, and `None` for a row
	/// that names none: its key is NULL, or the value it names is.
	fn number(&mut self, column: &ArrayRef) -> Result<Option<u32>, ArrowError> {
		let dictionary = column.as_any_dictionary_opt().ok_or_else(|| {
			ArrowError::SchemaError(format!("{} is no dictionary", column.data_type()))
		})?;
		let named = arrow::compute::take(dictionary.values(), dictionary.keys(), None)?;
		if named.len() != 1 {
			return Err(ArrowError::ComputeError(format!(
				"a handed-over row has {} values in a column",
				named.len()
			)));
		}
		if named.is_null(0) {
			return Ok(None);
		}
		let value = self.format.convert_columns(&[named])?.row(0).owned();
		let next =
			u32::try_from(self.known.len()).map_err(|_| ArrowError::DictionaryKeyOverflowError)?;
		Ok(Some(*self.known.entry(value).or_insert(next)))
	}

	/// The column of type `wanted` whose rows name the values numbered `numbers`. Its
	/// dictionary holds each value those rows name once, in the order they first name it.
	fn column(&self, numbers: &UInt32Array, wanted: &DataType) -> Result<ArrayRef, ArrowError> {
		let unknown = || ArrowError::ComputeError("a row names a value that was not kept".into());
		let mut by_number = vec![None; self.known.len()];
		for (value, number) in &self.known {
			*by_number.get_mut(*number as usize).ok_or_else(unknown)? = Some(value);
		}
		let mut keys = vec![None; self.known.len()];
		let mut named = Vec::new();
		let mut renumbered = Vec::with_capacity(numbers.len());
		for number in numbers {
			let Some(number) = number else {
				renumbered.push(None);
				continue;
			};
			let key = keys.get_mut(number as usize).ok_or_else(unknown)?;
			if key.is_none() {
				*key = Some(named.len() as u32);
				named.push(by_number[number as usize].ok_or_else(unknown)?.row());
			}
			renumbered.push(*key);
		}
		let values = self.format.convert_rows(named)?.pop().ok_or_else(unknown)?;
		dictionary(&UInt32Array::from(renumbered), values, wanted)
	}

	/// Test only: the bytes the kept values hold.
	#[cfg(test)]
	fn kept_bytes(&self) -> usize {
		let entry = std::mem::size_of::<(OwnedRow, u32)>();
		self.known.capacity() * entry
			+ self
				.known
				.keys()
				.map(|value| value.as_ref().len())
				.sum::<usize>()
	}
}

/// `values`, each of them different, as a column of the dictionary type `wanted` under
/// `keys`. A key that `wanted`'s key type cannot name refuses the column.
fn dictionary(
	keys: &UInt32Array,
	values: ArrayRef,
	wanted: &DataType,
) -> Result<ArrayRef, ArrowError> {
	let DataType::Dictionary(key, _) = wanted else {
		return Err(ArrowError::SchemaError(format!(
			"{wanted} is no dictionary"
		)));
	};
	let exact = CastOptions {
		safe: false,
		..Default::default()
	};
	let keys = arrow::compute::cast_with_options(keys, key, &exact)?;
	let column = keys
		.to_data()
		.into_builder()
		.data_type(wanted.clone())
		.add_child_data(values.to_data())
		.build()?;
	Ok(make_array(column))
}

impl<'g> ServedRows<'g> {
	/// For a child whose manifest has `rows` versions.
	pub(super) fn new(rows: usize) -> Self {
		Self {
			kept: std::iter::repeat_with(|| None).take(rows).collect(),
			groups: Vec::new(),
			chunk_rows: CHUNK_ROWS,
		}
	}

	/// Test only: [`Self::new`] with chunks of `chunk_rows` rows, so a small child has several.
	#[cfg(test)]
	pub(super) fn with_chunks_of(rows: usize, chunk_rows: usize) -> Self {
		Self {
			chunk_rows,
			..Self::new(rows)
		}
	}

	/// The answer's rows in the manifest's order, and the descriptor they are served at.
	/// Only for a child whose verification passed.
	///
	/// Wendelon ADR 0156 D1: each row is served projected to the generation its manifest
	/// digest resolves at; a child's rows are written at one generation, and a child whose
	/// rows resolve at two is not served.
	pub(super) fn into_answer(
		mut self,
		generations: &'g SchemaGenerations,
	) -> Result<(RecordBatch, &'g TableSchemaDescriptor), ChildRefusal> {
		let mut served: Option<(ResolvedGeneration<'g>, usize)> = None;
		let mut places = Vec::with_capacity(self.kept.len());
		for kept in std::mem::take(&mut self.kept) {
			// No writer makes a child of rows and tombstones; one that is stored is not served.
			let kept = kept.ok_or_else(|| {
				ChildRefusal::Unverified("a child holds rows and typed tombstones".into())
			})?;
			if served.is_some_and(|(served, _)| served.generation() != kept.resolved.generation()) {
				return Err(ChildRefusal::Unverified(
					"a child's rows resolve at two generations".into(),
				));
			}
			let (group, number) = kept.row?;
			served = Some((kept.resolved, group));
			places.push((number / self.chunk_rows, number % self.chunk_rows));
		}
		let storage = |error: arrow::error::ArrowError| ChildRefusal::Storage(error.to_string());
		let descriptor =
			served.map_or_else(|| generations.latest(), |(served, _)| served.descriptor());
		let schema = Arc::new(
			descriptor
				.arrow_schema()
				.map_err(|error| ChildRefusal::Storage(error.to_string()))?,
		);
		let Some((_, group)) = served else {
			return Ok((RecordBatch::new_empty(schema), descriptor));
		};
		let mut group = self.groups.swap_remove(group);
		group.join();
		if let Some(error) = group.failed {
			return Err(ChildRefusal::Storage(error));
		}
		let chunks: Vec<&RecordBatch> = group.chunks.iter().collect();
		let rows = arrow::compute::interleave_record_batch(&chunks, &places).map_err(storage)?;
		let columns = rows
			.columns()
			.iter()
			.zip(&group.values)
			.zip(schema.fields())
			.map(|((column, values), field)| match values {
				Some(values) => {
					let numbers = column.as_primitive_opt::<UInt32Type>().ok_or_else(|| {
						ArrowError::SchemaError(format!("{} holds no numbers", field.name()))
					})?;
					values.column(numbers, field.data_type())
				}
				None => Ok(column.clone()),
			})
			.collect::<Result<Vec<_>, _>>()
			.map_err(storage)?;
		let batch = RecordBatch::try_new(schema, columns).map_err(storage)?;
		Ok((batch, descriptor))
	}

	/// Test only: what is held for the answer keeps alive: the rows by the capacity of the
	/// buffers they hold, and the values of the dictionary columns. A row that were a slice
	/// of its frame would count the frame.
	#[cfg(test)]
	pub(super) fn kept_bytes(&self) -> usize {
		let rows = self
			.groups
			.iter()
			.flat_map(|group| group.chunks.iter().chain(&group.open))
			.map(RecordBatch::get_array_memory_size);
		let values = self
			.groups
			.iter()
			.flat_map(|group| group.values.iter().flatten())
			.map(Values::kept_bytes);
		rows.chain(values).sum()
	}
}

impl<'g> VerifiedRows<'g> for ServedRows<'g> {
	fn verified(&mut self, position: usize, resolved: ResolvedGeneration<'g>, first: &RecordBatch) {
		let row = resolved
			.project(first)
			.map_err(ChildRefusal::Unverified)
			.and_then(|row| {
				let storage = |error: ArrowError| ChildRefusal::Storage(error.to_string());
				let generation = resolved.generation();
				let met = self
					.groups
					.iter()
					.position(|group| group.generation == generation);
				let group = match met {
					Some(group) => group,
					None => {
						let group = Group::of(generation, &row.schema()).map_err(storage)?;
						self.groups.push(group);
						self.groups.len() - 1
					}
				};
				let number = self.groups[group]
					.keep(&row, self.chunk_rows)
					.map_err(storage)?;
				Ok((group, number))
			});
		self.kept[position] = Some(Kept { resolved, row });
	}
}
