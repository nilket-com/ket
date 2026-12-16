//! Wendelon ADR 0156 D5 and D6: the grammar of a field default, and when a ParentDecisions
//! table's retained schema generations cannot be served.
//!
//! Only a default on a column an ALTER introduced is ever projected (onto rows stored at an
//! earlier generation), so only those defaults are checked. A CREATE-time default is never
//! read and never refused, so CREATE and restore cannot produce a table that refuses all
//! traffic.

use super::{TABLE_FIELD_DEFAULT_METADATA_KEY, TableSchemaCatalog, TableSchemaCatalogKey};
use crate::schema::{TableObjectId, TableSchemaDescriptor, TenantId};
use arrow::datatypes::DataType;
use std::collections::BTreeSet;
use std::fmt;

/// A field default parsed under the D5 grammar, typed as its column.
#[derive(Clone, Debug, PartialEq)]
pub enum FieldDefault {
	Int8(i8),
	Int16(i16),
	Int32(i32),
	Int64(i64),
	UInt8(u8),
	UInt16(u16),
	UInt32(u32),
	UInt64(u64),
	Boolean(bool),
	Utf8(String),
	LargeUtf8(String),
	Float32(f32),
	Float64(f64),
}

/// Why a field default is outside the D5 grammar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldDefaultError {
	/// Leading or trailing whitespace, refused on every type.
	SurroundingWhitespace,
	/// A signed integer default not of the form `-?[0-9]+`, or an unsigned one not of the
	/// form `[0-9]+`.
	NotAnInteger,
	/// An integer of the grammar outside its column type's range.
	OutOfRange,
	/// A boolean default other than `true` or `false`.
	NotABoolean,
	/// A float default that is not a Rust decimal parse with a finite value.
	NotAFiniteFloat,
	/// A column type with no supported default.
	UnsupportedType { data_type: String },
}

impl fmt::Display for FieldDefaultError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::SurroundingWhitespace => f.write_str("the default has surrounding whitespace"),
			Self::NotAnInteger => f.write_str("the default is not an integer of its grammar"),
			Self::OutOfRange => f.write_str("the default is out of its column type's range"),
			Self::NotABoolean => f.write_str("the default is not `true` or `false`"),
			Self::NotAFiniteFloat => f.write_str("the default is not a finite decimal"),
			Self::UnsupportedType { data_type } => {
				write!(f, "a {data_type} column has no supported default")
			}
		}
	}
}

impl std::error::Error for FieldDefaultError {}

/// Wendelon ADR 0156 D5: `text`, a column's `wendelon.default.v1`, as a value of `data_type`.
///
/// - Int8 to Int64: `-?[0-9]+`, in range; UInt8 to UInt64: `[0-9]+`, in range.
/// - Boolean: `true` or `false`.
/// - Utf8 and LargeUtf8: the exact string.
/// - Float32 and Float64: a Rust decimal parse whose value is finite.
/// - No leading or trailing whitespace on any type; any other type has no supported default.
pub fn parse_field_default(
	data_type: &DataType,
	text: &str,
) -> Result<FieldDefault, FieldDefaultError> {
	if text.starts_with(char::is_whitespace) || text.ends_with(char::is_whitespace) {
		return Err(FieldDefaultError::SurroundingWhitespace);
	}
	let range = |_| FieldDefaultError::OutOfRange;
	match data_type {
		DataType::Int8 => Ok(FieldDefault::Int8(
			i8::try_from(signed_integer(text)?).map_err(range)?,
		)),
		DataType::Int16 => Ok(FieldDefault::Int16(
			i16::try_from(signed_integer(text)?).map_err(range)?,
		)),
		DataType::Int32 => Ok(FieldDefault::Int32(
			i32::try_from(signed_integer(text)?).map_err(range)?,
		)),
		DataType::Int64 => Ok(FieldDefault::Int64(signed_integer(text)?)),
		DataType::UInt8 => Ok(FieldDefault::UInt8(
			u8::try_from(unsigned_integer(text)?).map_err(range)?,
		)),
		DataType::UInt16 => Ok(FieldDefault::UInt16(
			u16::try_from(unsigned_integer(text)?).map_err(range)?,
		)),
		DataType::UInt32 => Ok(FieldDefault::UInt32(
			u32::try_from(unsigned_integer(text)?).map_err(range)?,
		)),
		DataType::UInt64 => Ok(FieldDefault::UInt64(unsigned_integer(text)?)),
		DataType::Boolean => match text {
			"true" => Ok(FieldDefault::Boolean(true)),
			"false" => Ok(FieldDefault::Boolean(false)),
			_ => Err(FieldDefaultError::NotABoolean),
		},
		DataType::Utf8 => Ok(FieldDefault::Utf8(text.to_owned())),
		DataType::LargeUtf8 => Ok(FieldDefault::LargeUtf8(text.to_owned())),
		DataType::Float32 => text
			.parse::<f32>()
			.ok()
			.filter(|value| value.is_finite())
			.map(FieldDefault::Float32)
			.ok_or(FieldDefaultError::NotAFiniteFloat),
		DataType::Float64 => text
			.parse::<f64>()
			.ok()
			.filter(|value| value.is_finite())
			.map(FieldDefault::Float64)
			.ok_or(FieldDefaultError::NotAFiniteFloat),
		other => Err(FieldDefaultError::UnsupportedType {
			data_type: other.to_string(),
		}),
	}
}

/// `-?[0-9]+` as an i64; a longer value of the grammar is out of range.
fn signed_integer(text: &str) -> Result<i64, FieldDefaultError> {
	let digits = text.strip_prefix('-').unwrap_or(text);
	if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
		return Err(FieldDefaultError::NotAnInteger);
	}
	text.parse::<i64>()
		.map_err(|_| FieldDefaultError::OutOfRange)
}

/// `[0-9]+` as a u64; a longer value of the grammar is out of range.
fn unsigned_integer(text: &str) -> Result<u64, FieldDefaultError> {
	if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
		return Err(FieldDefaultError::NotAnInteger);
	}
	text.parse::<u64>()
		.map_err(|_| FieldDefaultError::OutOfRange)
}

/// Wendelon ADR 0156 D6: why a ParentDecisions table's retained generations cannot be
/// served now. Reads, fresh writes and fresh DELETEs, and logical backup refuse it; index
/// drop and table drop do not, and once the index rows are gone case (a) clears.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableSchemaUnservable {
	/// (a) Secondary-index rows (Building, Ready, or Dropping until removed) on a table
	/// with more than one retained generation: an index is maintained only for writes at
	/// its own generation.
	IndexedAcrossGenerations {
		index_rows: usize,
		generations: usize,
	},
	/// (b) A column an ALTER introduced (absent from the lowest retained generation) whose
	/// default at its introducing generation is outside the D5 grammar.
	IntroducedDefaultUnsupported {
		column: String,
		introduced_at: u64,
		error: FieldDefaultError,
	},
	/// (c) Wendelon ADR 0156 Amendment 1: retained generations that place a row at different
	/// ring positions. A row's position is its partition under a partitioned MultiRow
	/// layout and its locality otherwise ([`super::partitioned_prefix_width`]), and a
	/// DELETE's point inventory finds a stored row only at the position the DELETE's own
	/// generation computes. `generation` is the first retained generation whose width
	/// differs from the oldest's.
	PartitionWidthAcrossGenerations {
		oldest: u64,
		oldest_width: Option<u8>,
		generation: u64,
		width: Option<u8>,
	},
	/// (d) Wendelon ADR 0156 Amendment 2: a generation that names two columns alike. A
	/// stored row's columns, and the default a later column was introduced with, are found
	/// by name, so over several generations a column could take its namesake's value or
	/// default. `generation` is the latest retained one, which has every earlier one's
	/// columns.
	RepeatedColumnName { column: String, generation: u64 },
	/// A retained generation whose schema does not decode: nothing can be checked.
	SchemaUndecodable { generation: u64 },
}

impl fmt::Display for TableSchemaUnservable {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::IndexedAcrossGenerations {
				index_rows,
				generations,
			} => write!(
				f,
				"{index_rows} secondary index row(s) on a table with {generations} retained \
				 schema generations"
			),
			Self::IntroducedDefaultUnsupported {
				column,
				introduced_at,
				error,
			} => write!(
				f,
				"column {column:?} introduced at generation {introduced_at}: {error}"
			),
			Self::PartitionWidthAcrossGenerations {
				oldest,
				oldest_width,
				generation,
				width,
			} => write!(
				f,
				"retained generation {generation} places rows by partition prefix width \
				 {width:?} and generation {oldest} by {oldest_width:?}: a row's ring position \
				 differs across the table's retained schema generations"
			),
			Self::RepeatedColumnName { column, generation } => write!(
				f,
				"generation {generation} has more than one column named {column:?}"
			),
			Self::SchemaUndecodable { generation } => {
				write!(f, "retained generation {generation} does not decode")
			}
		}
	}
}

/// D6 (c), Wendelon ADR 0156 Amendment 1, over `oldest_first`, a table's retained generations
/// in ascending order (or an ALTER's previous and next descriptors): the first generation
/// whose [`super::partitioned_prefix_width`] differs from the oldest's. Comparing every
/// generation with the oldest also catches a width that changes and changes back. Nothing
/// is decoded.
pub fn partition_width_refusal(
	oldest_first: &[&TableSchemaDescriptor],
) -> Option<TableSchemaUnservable> {
	let (oldest, rest) = oldest_first.split_first()?;
	let oldest_width = super::partitioned_prefix_width(oldest);
	rest.iter()
		.map(|descriptor| (descriptor, super::partitioned_prefix_width(descriptor)))
		.find(|(_, width)| *width != oldest_width)
		.map(
			|(descriptor, width)| TableSchemaUnservable::PartitionWidthAcrossGenerations {
				oldest: oldest.schema_generation,
				oldest_width,
				generation: descriptor.schema_generation,
				width,
			},
		)
}

/// D6 (d), Wendelon ADR 0156 Amendment 2, over `latest`, a table's latest retained
/// generation (or an ALTER's next descriptor): the first column whose name an earlier one
/// has. An ALTER only appends, so the latest generation shows every repeat of the history.
pub fn repeated_column_refusal(latest: &TableSchemaDescriptor) -> Option<TableSchemaUnservable> {
	let generation = latest.schema_generation;
	let Ok(schema) = latest.arrow_schema() else {
		return Some(TableSchemaUnservable::SchemaUndecodable { generation });
	};
	let mut names = BTreeSet::new();
	schema
		.fields()
		.iter()
		.find(|field| !names.insert(field.name().as_str()))
		.map(|field| TableSchemaUnservable::RepeatedColumnName {
			column: field.name().clone(),
			generation,
		})
}

/// D6 (b) over `oldest_first`, a table's retained generations in ascending order: the first
/// column absent from the first (lowest) generation whose default, at the generation that
/// introduced it, is outside D5. Columns of the lowest generation are never checked. A
/// column is known by its name, which [`repeated_column_refusal`] makes its own.
pub fn alter_introduced_default_refusal(
	oldest_first: &[&TableSchemaDescriptor],
) -> Option<TableSchemaUnservable> {
	let mut seen = BTreeSet::new();
	for (at, descriptor) in oldest_first.iter().enumerate() {
		let Ok(schema) = descriptor.arrow_schema() else {
			return Some(TableSchemaUnservable::SchemaUndecodable {
				generation: descriptor.schema_generation,
			});
		};
		for field in schema.fields() {
			if !seen.insert(field.name().clone()) || at == 0 {
				continue;
			}
			let Some(text) = field.metadata().get(TABLE_FIELD_DEFAULT_METADATA_KEY) else {
				continue;
			};
			if let Err(error) = parse_field_default(field.data_type(), text) {
				return Some(TableSchemaUnservable::IntroducedDefaultUnsupported {
					column: field.name().clone(),
					introduced_at: descriptor.schema_generation,
					error,
				});
			}
		}
	}
	None
}

impl TableSchemaCatalog {
	/// Wendelon ADR 0156 D6 over this catalog, given how many secondary-index rows the table
	/// has: `None` when its retained generations can be served. A single retained generation
	/// is always servable, so the common case decodes nothing.
	pub fn unservable_under_parent_decisions(
		&self,
		tenant_id: TenantId,
		table_object_id: TableObjectId,
		index_rows: usize,
	) -> Option<TableSchemaUnservable> {
		let start = TableSchemaCatalogKey {
			tenant_id,
			table_object_id,
			schema_generation: 0,
		};
		let end = TableSchemaCatalogKey {
			tenant_id,
			table_object_id,
			schema_generation: u64::MAX,
		};
		let oldest_first: Vec<&TableSchemaDescriptor> = self
			.by_id
			.range(start..=end)
			.map(|(_, descriptor)| descriptor)
			.collect();
		if oldest_first.len() <= 1 {
			return None;
		}
		if index_rows > 0 {
			return Some(TableSchemaUnservable::IndexedAcrossGenerations {
				index_rows,
				generations: oldest_first.len(),
			});
		}
		if let Some(refusal) = partition_width_refusal(&oldest_first) {
			return Some(refusal);
		}
		if let Some(refusal) = oldest_first
			.last()
			.and_then(|latest| repeated_column_refusal(latest))
		{
			return Some(refusal);
		}
		alter_introduced_default_refusal(&oldest_first)
	}
}

#[cfg(test)]
mod tests;
