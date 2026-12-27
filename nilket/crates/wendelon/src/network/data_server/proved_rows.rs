//! Wendelon ADR 0156 D2 and D3: the proved rows a ParentDecisions read hands its executor,
//! and how a row stored at an earlier schema generation reaches the read's schema.
//!
//! - A row carries only where its generation is in the table's retained list. The list is
//!   turned into one plan per generation, once per query: which columns a row of that
//!   generation stores, and one shared one-row array for each column appended later.
//! - A column appended later takes the default of the descriptor that introduced it (the
//!   lowest retained generation that has it), or NULL when that descriptor has none. Only
//!   the generation's own columns are taken from the stored row, so a stored field outside
//!   them is never visible.
//! - Anything that cannot be planned, projected or matched refuses the statement. A proved
//!   row is never skipped.

use super::child_writes::SchemaGenerations;
use super::reader::ReadRefusal;
use super::*;
use crate::schema::table::{
	FieldDefault, TABLE_FIELD_DEFAULT_METADATA_KEY, parse_field_default, repeated_column_refusal,
};
use crate::schema::{RecordRowIndex, SlabId};
use arrow::array::{
	BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
	LargeStringArray, StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
	new_null_array,
};
use arrow::datatypes::SchemaRef;

/// One proved live row: its key, its locality, its stored location, where the generation it
/// was stored at is among the table's retained ones (newest first), and its committed digest.
///
/// The location is kept field by field, so that the index and the count take padding.
/// Wendelon ADR 0181: the digest is the one the proof checked the row's copies against. It is
/// carried, 32 bytes a row, so that a row whose place left can be proved again from what the
/// statement already holds.
#[derive(Clone, Copy, Debug)]
pub(super) struct ProvedRow {
	key: Identity,
	locality: Locality,
	slab_id: SlabId,
	offset: u64,
	length: u32,
	hlc: HybridTimestamp,
	record_row_index: RecordRowIndex,
	is_tombstone: bool,
	placement: PlacementSemantics,
	partition: Option<PartitionId>,
	resolved_at: u32,
	/// The times the execution listed this version again (Wendelon ADR 0181).
	listed: u8,
	row_digest: [u8; 32],
}

/// Wendelon ADR 0181: the most times the execution lists one version again. One more refuses
/// the statement. After its first batch a refusal is the statement's visible failure, so the
/// number is not one; it is small because each listing reads the version's frames again.
pub(super) const LISTINGS_AGAIN: u8 = 3;

/// Wendelon ADR 0181: the most rows one second proof takes.
pub(super) const ROWS_PROVED_AGAIN: usize = 8_192;

impl ProvedRow {
	pub(super) fn new(
		key: Identity,
		locality: Locality,
		location: RecordLocation,
		resolved_at: usize,
		row_digest: [u8; 32],
	) -> Self {
		let RecordLocation {
			slab_id,
			offset,
			length,
			hlc,
			record_row_index,
			is_tombstone,
			placement,
			partition,
		} = location;
		Self {
			key,
			locality,
			slab_id,
			offset,
			length,
			hlc,
			record_row_index,
			is_tombstone,
			placement,
			partition,
			// An index past u32 is past every list: `ProvedRows::new` refuses it.
			resolved_at: u32::try_from(resolved_at).unwrap_or(u32::MAX),
			listed: 0,
			row_digest,
		}
	}

	/// The row's key, its version's HLC and its committed digest: what a listing of the
	/// version and a check of its copies need.
	pub(super) fn version(&self) -> (Identity, HybridTimestamp, [u8; 32]) {
		(self.key, self.hlc, self.row_digest)
	}

	/// How many more times the execution may list this version.
	pub(super) fn listings_left(&self) -> u8 {
		LISTINGS_AGAIN.saturating_sub(self.listed)
	}

	/// Wendelon ADR 0181: this row as a second proof found it, after `listings` more
	/// listings. The second proof must find what the first found: a live row, at the same
	/// generation and the same locality. Anything else refuses the statement: a row that was
	/// proved is never dropped and never answered as another.
	pub(super) fn proved_again(
		&self,
		locality: Locality,
		location: RecordLocation,
		resolved_at: Option<usize>,
		listings: u8,
	) -> Result<Self, ReadRefusal> {
		let refuse = |why: &str| {
			Err(ReadRefusal::Transient(format!(
				"a proved row was not proved again where it is now: {why}"
			)))
		};
		let Some(resolved_at) = resolved_at else {
			return refuse("its version is a tombstone");
		};
		if location.is_tombstone {
			return refuse("its copy is a tombstone");
		}
		if u32::try_from(resolved_at) != Ok(self.resolved_at) {
			return refuse("it resolves at another generation");
		}
		if locality != self.locality {
			return refuse("it has another locality");
		}
		let mut again = Self::new(self.key, locality, location, resolved_at, self.row_digest);
		again.listed = self.listed.saturating_add(listings);
		Ok(again)
	}

	/// Where the row is stored, as an order and never as an identity: the rows of one frame
	/// are neighbours in it.
	fn frame_order(&self) -> (SlabId, u64, RecordRowIndex, Locality, Identity) {
		(
			self.slab_id,
			self.offset,
			self.record_row_index,
			self.locality,
			self.key,
		)
	}

	fn location(&self) -> RecordLocation {
		RecordLocation {
			slab_id: self.slab_id,
			offset: self.offset,
			length: self.length,
			hlc: self.hlc,
			record_row_index: self.record_row_index,
			is_tombstone: self.is_tombstone,
			placement: self.placement,
			partition: self.partition,
		}
	}
}

/// A statement's proved rows, one list per scan range in frame order (Wendelon ADR 0180), with
/// the plans that bring each row to the read's schema, and what proving a moved row again
/// needs (Wendelon ADR 0181): the tenant and the generations the proof resolved its rows
/// among, kept until the execution ends.
pub(super) struct ProvedRows {
	buckets: Vec<Vec<ProvedRow>>,
	projections: GenerationProjections,
	tenant: TenantId,
	generations: SchemaGenerations,
}

impl ProvedRows {
	/// Checks each range's rows and orders them, once, where the proof becomes executor
	/// input:
	/// - a row repeated in a range at one locality refuses (D3). An identity repeated at
	///   two localities, or in two ranges, is not seen here: the proof keeps one winner
	///   per identity and gives each to one range.
	/// - a row above the read's generation refuses as evolved. It cannot be reached: the
	///   read's generation was the latest at or after the cut, and a write at a later one
	///   follows the ALTER in the log.
	///
	/// Wendelon ADR 0180: the checks run in `(locality, key)` order, where a repeated row's
	/// two entries are neighbours. Only then is the range put in frame order, `(slab, offset,
	/// row index)`, so that the executor meets the rows of one stored frame together and
	/// reads that frame once. That order is storage's: it differs between two holders and
	/// before and after a compaction, and it is not part of the answer. Locality and key
	/// only settle two entries at one place, which a checked range does not have.
	pub(super) fn new(
		mut buckets: Vec<Vec<ProvedRow>>,
		projections: GenerationProjections,
		tenant: TenantId,
		generations: SchemaGenerations,
	) -> Result<Self, ReadRefusal> {
		for bucket in &mut buckets {
			bucket.sort_unstable_by_key(|row| (row.locality, row.key));
			if bucket
				.windows(2)
				.any(|pair| (pair[0].locality, pair[0].key) == (pair[1].locality, pair[1].key))
			{
				return Err(ReadRefusal::Final(format!(
					"table {}: a proved row repeats",
					projections.table
				)));
			}
			for row in bucket.iter() {
				match projections.plans.get(row.resolved_at as usize) {
					Some(plan) if matches!(plan.columns, PlanColumns::Newer) => {
						return Err(ReadRefusal::Status(ReadStatus::TABLE_DESCRIPTOR_EVOLVED));
					}
					Some(_) => {}
					None => {
						return Err(ReadRefusal::Final(format!(
							"table {}: a proved row's generation is not retained",
							projections.table
						)));
					}
				}
			}
			bucket.sort_unstable_by_key(ProvedRow::frame_order);
		}
		Ok(Self {
			buckets,
			projections,
			tenant,
			generations,
		})
	}

	/// Each scan range's rows, in range order.
	pub(super) fn ranges(&self) -> impl Iterator<Item = RangeRows<'_>> {
		self.buckets.iter().map(|rows| RangeRows::Proved {
			rows: rows.iter(),
			proved: self,
			again: std::collections::VecDeque::new(),
			at_hand: None,
		})
	}

	/// The tenant and the generations a second proof lists and resolves among.
	pub(super) fn proof_context(&self) -> (TenantId, &SchemaGenerations) {
		(self.tenant, &self.generations)
	}
}

/// One scan range's rows as the executor takes them: a base scan's own, or a proof's,
/// borrowed.
pub(super) enum RangeRows<'a> {
	Base(std::vec::IntoIter<(Identity, Locality, RecordLocation)>),
	Proved {
		rows: std::slice::Iter<'a, ProvedRow>,
		proved: &'a ProvedRows,
		/// Wendelon ADR 0181: rows proved again, in the order they are answered, which is
		/// before the rest of the range. Never more than [`ROWS_PROVED_AGAIN`].
		again: std::collections::VecDeque<ProvedRow>,
		/// The row given last, and whether it was one proved again.
		at_hand: Option<(ProvedRow, bool)>,
	},
}

impl<'a> RangeRows<'a> {
	/// The rows of `range`: the proof's next list, or a base scan of it. A range the proof
	/// has no list for refuses.
	pub(super) fn next_range(
		proved: Option<&mut impl Iterator<Item = Self>>,
		slab: &SlabManager,
		meta: &QueryRequestMeta,
		range: &QueryScanRange,
	) -> std::io::Result<Self> {
		match proved {
			None => Ok(Self::Base(
				slab.scan_as_of_with_identity_and_locality(
					meta.tenant_id,
					range.start,
					range.end,
					meta.as_of_hlc,
				)?
				.into_iter(),
			)),
			Some(proved) => proved.next().ok_or_else(|| {
				Error::new(
					ErrorKind::InvalidData,
					"a scan range has no proved rows of its own",
				)
			}),
		}
	}
}

impl<'a> Iterator for RangeRows<'a> {
	type Item = (Identity, Locality, RecordLocation, StoredAt<'a>);

	fn next(&mut self) -> Option<Self::Item> {
		match self {
			Self::Base(rows) => rows
				.next()
				.map(|(key, locality, location)| (key, locality, location, StoredAt::Unresolved)),
			Self::Proved {
				rows,
				proved,
				again,
				at_hand,
			} => {
				// The row given last is the row at hand; at the range's end there is none.
				*at_hand = match again.pop_front() {
					Some(row) => Some((row, true)),
					None => rows.next().map(|row| (*row, false)),
				};
				let (row, _) = (*at_hand)?;
				let projections = &proved.projections;
				let stored_at = StoredAt::Generation {
					// In bounds: `ProvedRows::new` checked every row, and a row proved again
					// keeps its generation.
					plan: &projections.plans[row.resolved_at as usize],
					projections,
				};
				Some((row.key, row.locality, row.location(), stored_at))
			}
		}
	}
}

/// Wendelon ADR 0181: the rows a second proof takes, and what it needs to prove them.
pub(super) struct MovedRows<'a> {
	/// The row whose place left, first, then the unanswered rows of its slab.
	pub(super) rows: Vec<ProvedRow>,
	pub(super) proved: &'a ProvedRows,
}

impl<'a> RangeRows<'a> {
	/// Wendelon ADR 0181: takes the row given last and the rows of this range that are not
	/// answered yet and lie in its slab, at most [`ROWS_PROVED_AGAIN`] in all. `None` for a
	/// base scan, which has no proof to repeat.
	///
	/// The rows of a range come in frame order, so the rows of one slab that are not answered
	/// yet follow the row given last. A row proved again is taken with the rows put back
	/// that lie in its slab, wherever they stand among them, and with none of the rest of
	/// the range, so the rows held here never grow past one second proof's.
	pub(super) fn take_moved(&mut self) -> Option<MovedRows<'a>> {
		let Self::Proved {
			rows,
			proved,
			again,
			at_hand,
		} = self
		else {
			return None;
		};
		let (first, proved_again) = at_hand.take()?;
		let mut moved = vec![first];
		if proved_again {
			// Rows put back are not one run by slab: the frames before the first row's come
			// last, behind other slabs' (`put_back`). So all of them are looked at, and a
			// slab that leaves again costs one proof, not one for each run. They are the
			// rows of second proofs that took this row, fewer than `ROWS_PROVED_AGAIN`.
			let (same, rest): (Vec<ProvedRow>, Vec<ProvedRow>) = std::mem::take(again)
				.into_iter()
				.partition(|row| row.slab_id == first.slab_id);
			moved.extend(same);
			*again = rest.into();
		} else {
			let same = rows
				.as_slice()
				.iter()
				.take(ROWS_PROVED_AGAIN - 1)
				.take_while(|row| row.slab_id == first.slab_id)
				.count();
			moved.extend(rows.by_ref().take(same).copied());
		}
		Some(MovedRows {
			rows: moved,
			proved,
		})
	}

	/// Wendelon ADR 0181: puts back the rows a second proof found, `first` being the row
	/// whose place left, and gives where that row is now. The caller reads it there; the
	/// others are answered next, before the rest of the range.
	///
	/// Their order: the other rows of `first`'s frame, then the later frames in frame order,
	/// then the earlier ones. So the execution, which holds one frame, reads each of these
	/// frames once: `first`'s is held when its other rows come.
	pub(super) fn put_back(
		&mut self,
		first: ProvedRow,
		mut others: Vec<ProvedRow>,
	) -> RecordLocation {
		if let Self::Proved { again, at_hand, .. } = self {
			let frame = |row: &ProvedRow| (row.slab_id, row.offset);
			others.sort_unstable_by_key(ProvedRow::frame_order);
			let later = others.partition_point(|row| frame(row) < frame(&first));
			// What was proved again before and is not answered yet stays behind these.
			for row in others[..later].iter().rev() {
				again.push_front(*row);
			}
			for row in others[later..].iter().rev() {
				again.push_front(*row);
			}
			*at_hand = Some((first, true));
		}
		first.location()
	}
}

/// How rows of each retained generation reach the read's schema, newest generation first.
#[derive(Debug)]
pub(super) struct GenerationProjections {
	/// The table, as a refusal names it.
	table: String,
	/// The read's generation and its exact Arrow schema.
	read: u64,
	schema: SchemaRef,
	plans: Vec<GenerationPlan>,
}

#[derive(Debug)]
pub(super) struct GenerationPlan {
	generation: u64,
	columns: PlanColumns,
}

#[derive(Debug)]
enum PlanColumns {
	/// Above the read's generation: never projected.
	Newer,
	/// The read's generation: the stored row as it is.
	Read,
	/// An earlier generation: each of the read's columns, in order.
	Older(Vec<ColumnSource>),
}

#[derive(Clone, Debug)]
enum ColumnSource {
	/// The row's own value, an explicit NULL included.
	Stored,
	/// The column was appended after the row's generation: this one-row value.
	Appended(ArrayRef),
}

impl GenerationProjections {
	/// The plans of `generations`, the ones read with the proof's inventory, for a read at
	/// `read`. Every schema is decoded and every default parsed here, once.
	pub(super) fn new(
		generations: &SchemaGenerations,
		read: &TableSchemaDescriptor,
	) -> Result<Self, String> {
		let table = format!("{}.{}", read.namespace, read.table_name);
		let refuse = |why: String| format!("table {table}: {why}");
		let newest_first = generations.newest_first();
		let read_at = generations
			.position(read.schema_generation)
			.filter(|at| newest_first[*at] == *read)
			.ok_or_else(|| {
				refuse(format!(
					"generation {} is not the one the read was planned at",
					read.schema_generation
				))
			})?;
		// The read's generation, then every earlier one.
		let schemas = newest_first[read_at..]
			.iter()
			.map(TableSchemaDescriptor::arrow_schema)
			.collect::<Result<Vec<_>, _>>()
			.map_err(|error| refuse(error.to_string()))?;
		let schema = &schemas[0];
		// An earlier generation's row is projected column by column, each found by its
		// name. Wendelon ADR 0156 D6 (d) already refuses such a table at the read's cut.
		if schemas.len() > 1
			&& let Some(refusal) = repeated_column_refusal(read)
		{
			return Err(refuse(refusal.to_string()));
		}
		let stored_by_all = schemas.last().map_or(0, |earliest| earliest.fields().len());
		let appended = schema
			.fields()
			.iter()
			.enumerate()
			.map(|(at, field)| {
				// Every retained generation stores it; its default is never read.
				if at < stored_by_all {
					return Ok(None);
				}
				let value = appended_value(&schemas, field)?;
				if value.is_null(0) && !field.is_nullable() {
					return Err(format!(
						"NOT NULL column {} was introduced without a default",
						field.name()
					));
				}
				Ok(Some(value))
			})
			.collect::<Result<Vec<_>, String>>()
			.map_err(&refuse)?;
		let plans = newest_first
			.iter()
			.enumerate()
			.map(|(at, descriptor)| {
				let generation = descriptor.schema_generation;
				let columns = match at.cmp(&read_at) {
					std::cmp::Ordering::Less => PlanColumns::Newer,
					std::cmp::Ordering::Equal => PlanColumns::Read,
					std::cmp::Ordering::Greater => PlanColumns::Older(
						column_sources(&schemas[at - read_at], schema, &appended)
							.map_err(|why| refuse(format!("generation {generation}: {why}")))?,
					),
				};
				Ok(GenerationPlan {
					generation,
					columns,
				})
			})
			.collect::<Result<Vec<_>, String>>()?;
		Ok(Self {
			read: read.schema_generation,
			schema: Arc::new(schemas.into_iter().next().ok_or("no generation")?),
			table,
			plans,
		})
	}

	/// A row's refusal of its statement, naming the table and the row's generation. The
	/// stream answers it as QUERY_EXECUTION_FAILED.
	fn refusal(&self, stored_at: &GenerationPlan, why: &str) -> Error {
		Error::new(
			ErrorKind::InvalidData,
			format!(
				"table {}: a proved row stored at generation {} cannot be answered at generation {}: {why}",
				self.table, stored_at.generation, self.read
			),
		)
	}
}

/// The value `field` has in a row stored before it was appended: the default of the
/// earliest of `newest_first` that has it, or NULL. A later generation may relax the
/// column's nullability, which never changes the value.
fn appended_value(newest_first: &[Schema], field: &Field) -> Result<ArrayRef, String> {
	let introducing = newest_first
		.iter()
		.rev()
		.find_map(|schema| schema.field_with_name(field.name()).ok())
		.unwrap_or(field);
	let Some(text) = introducing.metadata().get(TABLE_FIELD_DEFAULT_METADATA_KEY) else {
		return Ok(new_null_array(field.data_type(), 1));
	};
	parse_field_default(field.data_type(), text)
		.map(one_row)
		.map_err(|error| format!("column {}: {error}", field.name()))
}

fn one_row(default: FieldDefault) -> ArrayRef {
	match default {
		FieldDefault::Int8(value) => Arc::new(Int8Array::from(vec![value])),
		FieldDefault::Int16(value) => Arc::new(Int16Array::from(vec![value])),
		FieldDefault::Int32(value) => Arc::new(Int32Array::from(vec![value])),
		FieldDefault::Int64(value) => Arc::new(Int64Array::from(vec![value])),
		FieldDefault::UInt8(value) => Arc::new(UInt8Array::from(vec![value])),
		FieldDefault::UInt16(value) => Arc::new(UInt16Array::from(vec![value])),
		FieldDefault::UInt32(value) => Arc::new(UInt32Array::from(vec![value])),
		FieldDefault::UInt64(value) => Arc::new(UInt64Array::from(vec![value])),
		FieldDefault::Boolean(value) => Arc::new(BooleanArray::from(vec![value])),
		FieldDefault::Utf8(value) => Arc::new(StringArray::from(vec![value])),
		FieldDefault::LargeUtf8(value) => Arc::new(LargeStringArray::from(vec![value])),
		FieldDefault::Float32(value) => Arc::new(Float32Array::from(vec![value])),
		FieldDefault::Float64(value) => Arc::new(Float64Array::from(vec![value])),
	}
}

/// Where each of the read's columns comes from for a row stored at `stored`, whose columns
/// must be the read's first ones, in order and of the same types.
fn column_sources(
	stored: &Schema,
	read: &Schema,
	appended: &[Option<ArrayRef>],
) -> Result<Vec<ColumnSource>, String> {
	let stored = stored.fields();
	let continued = stored.len() <= read.fields().len()
		&& stored.iter().zip(read.fields()).all(|(stored, read)| {
			stored.name() == read.name() && stored.data_type() == read.data_type()
		});
	if !continued {
		return Err("its columns are not the read's first ones".into());
	}
	appended
		.iter()
		.enumerate()
		.map(|(at, value)| match value {
			_ if at < stored.len() => Ok(ColumnSource::Stored),
			Some(value) => Ok(ColumnSource::Appended(Arc::clone(value))),
			None => Err(format!("column {} has no value", read.field(at).name())),
		})
		.collect()
}

/// The generation an executor row was stored at, and what the executor does by it.
#[derive(Clone, Copy)]
pub(super) enum StoredAt<'a> {
	/// A base scan's row: no proof resolved it, and it may be another table's or another
	/// generation's.
	Unresolved,
	/// A proved row's generation.
	Generation {
		plan: &'a GenerationPlan,
		projections: &'a GenerationProjections,
	},
}

impl<'a> StoredAt<'a> {
	/// The projected execution the row takes: none when it was stored before the read's
	/// generation. Such a row is read whole and projected forward; the projected fast path
	/// would read it as a row of the read's schema.
	pub(super) fn fast_path(
		self,
		planned: &'a QueryProjectedExecution,
	) -> &'a QueryProjectedExecution {
		match self {
			Self::Generation { plan, .. } if matches!(plan.columns, PlanColumns::Older(_)) => {
				&QueryProjectedExecution::Disabled
			}
			_ => planned,
		}
	}

	/// The stored one-row batch in exactly the read's schema: an earlier generation's row
	/// projected forward, any other as it is stored.
	pub(super) fn at_read_schema(self, stored: RecordBatch) -> std::io::Result<RecordBatch> {
		let Self::Generation { plan, projections } = self else {
			return Ok(stored);
		};
		let PlanColumns::Older(columns) = &plan.columns else {
			return Ok(stored);
		};
		let refuse = |why: &str| projections.refusal(plan, why);
		if stored.num_rows() != 1 {
			return Err(refuse(&format!(
				"{} stored rows, not one",
				stored.num_rows()
			)));
		}
		let schema = &projections.schema;
		let columns = schema
			.fields()
			.iter()
			.zip(columns)
			.map(|(field, source)| match source {
				ColumnSource::Stored => stored
					.column_by_name(field.name())
					.cloned()
					.ok_or_else(|| refuse(&format!("no stored column {}", field.name()))),
				ColumnSource::Appended(value) => Ok(Arc::clone(value)),
			})
			.collect::<std::io::Result<Vec<_>>>()?;
		RecordBatch::try_new(Arc::clone(schema), columns)
			.map_err(|error| refuse(&error.to_string()))
	}

	/// D3: whether a row that does not match the read's descriptor may be skipped. Only a
	/// base scan's may; a proved row belongs to the answer, so its statement refuses.
	pub(super) fn skip_mismatch(self) -> std::io::Result<()> {
		match self {
			Self::Unresolved => Ok(()),
			Self::Generation { plan, projections } => {
				Err(projections.refusal(plan, "it does not match the read's descriptor"))
			}
		}
	}
}

/// Test-only: how a statement's proved rows are altered before the executor takes them.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProvedRowFault {
	/// The first range with a row gives it twice.
	RepeatARow,
	/// The first row stored at the table's earliest generation is named by another
	/// identity, so after its projection it is not the row its key names.
	MisnameAnEarliestRow,
}

#[cfg(test)]
impl ProvedRowFault {
	pub(super) fn apply(self, buckets: &mut [Vec<ProvedRow>]) {
		match self {
			Self::RepeatARow => {
				if let Some(bucket) = buckets.iter_mut().find(|bucket| !bucket.is_empty()) {
					bucket.push(bucket[0]);
				}
			}
			Self::MisnameAnEarliestRow => {
				if let Some(row) = buckets
					.iter_mut()
					.flatten()
					.max_by_key(|row| row.resolved_at)
				{
					let mut key = *row.key.as_bytes();
					key[31] ^= 0xFF;
					row.key = Identity::new(key);
				}
			}
		}
	}
}

#[cfg(test)]
mod tests;
