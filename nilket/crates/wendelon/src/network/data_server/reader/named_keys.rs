//! Wendelon ADR 0201: the keys a table query's program names.
//!
//! If the program is true only for rows whose primary key is one of a few literals, the
//! newest versions of those keys are the whole answer, and the proof needs no other row. The
//! filter still runs over the proved rows: a key too many costs time and nothing else. So
//! every doubt is answered with `None`, the proof of the whole table.

use super::*;
use crate::consensus::decisions::delete_row_position;
use crate::schema::pbc::{ColumnPredicateComparison, ColumnPredicateLiteral};
use crate::schema::table::table_row_identities;
use arrow::array::{ArrayRef, Int32Array, Int64Array, LargeStringArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use std::collections::BTreeSet;

/// The only keys a program can be true for. They are few: a program's literals stand on its
/// stack at once, and that holds `pbc::STACK_DEPTH_LIMIT`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct NamedKeys {
	keys: Vec<Identity>,
	/// Where the keys' versions are placed; `None` when a row's place follows more than its
	/// key, and then the table's inventory is listed whole.
	positions: Option<Vec<u64>>,
}

impl NamedKeys {
	pub(super) fn keys(&self) -> &[Identity] {
		&self.keys
	}

	pub(super) fn positions(&self) -> Option<&[u64]> {
		self.positions.as_deref()
	}

	pub(super) fn contains(&self, key: &Identity) -> bool {
		self.keys.contains(key)
	}
}

/// A literal that the filter's "=" finds equal to one value of the key column and to no
/// other.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum KeyValue {
	Int(i64),
	Text(String),
}

fn key_value(column: &DataType, literal: &ColumnPredicateLiteral) -> Option<KeyValue> {
	match (column, literal) {
		(DataType::Int32, ColumnPredicateLiteral::Int(value)) => {
			i32::try_from(*value).ok().map(|_| KeyValue::Int(*value))
		}
		(DataType::Int64, ColumnPredicateLiteral::Int(value)) => Some(KeyValue::Int(*value)),
		(DataType::Utf8 | DataType::LargeUtf8, ColumnPredicateLiteral::Str(bytes)) => {
			String::from_utf8(bytes.clone()).ok().map(KeyValue::Text)
		}
		_ => None,
	}
}

/// `values` as an array of the key column's own type, as a write carries them.
fn key_array(column: &DataType, values: &BTreeSet<KeyValue>) -> Option<ArrayRef> {
	let ints = || {
		values.iter().map(|value| match value {
			KeyValue::Int(value) => Some(*value),
			KeyValue::Text(_) => None,
		})
	};
	let texts = || {
		values.iter().map(|value| match value {
			KeyValue::Text(value) => Some(value.as_str()),
			KeyValue::Int(_) => None,
		})
	};
	Some(match column {
		DataType::Int32 => Arc::new(
			ints()
				.map(|value| value.and_then(|value| i32::try_from(value).ok()))
				.collect::<Int32Array>(),
		),
		DataType::Int64 => Arc::new(ints().collect::<Int64Array>()),
		DataType::Utf8 => Arc::new(texts().collect::<StringArray>()),
		DataType::LargeUtf8 => Arc::new(texts().collect::<LargeStringArray>()),
		_ => return None,
	})
}

/// The keys `program` names, or `None` when the whole table has to be proved. The program's
/// columns are `descriptor`'s.
pub(super) fn named_keys(
	tenant: TenantId,
	descriptor: &TableSchemaDescriptor,
	program: &pbc::Program,
) -> Option<NamedKeys> {
	let [key] = descriptor.primary_key_descriptor()?.columns.as_slice() else {
		return None;
	};
	let schema = descriptor.arrow_schema().ok()?;
	let key_index = schema.index_of(key).ok()?;
	let key_type = schema.field(key_index).data_type();
	let mut named: Option<BTreeSet<KeyValue>> = None;
	for predicate in program.conjunctive_column_predicates()? {
		if predicate.column_index != key_index {
			continue;
		}
		let literals = match (&predicate.comparison, &predicate.literal) {
			(ColumnPredicateComparison::InList, ColumnPredicateLiteral::List(literals)) => {
				literals.as_slice()
			}
			(ColumnPredicateComparison::Eq, literal) => std::slice::from_ref(literal),
			// A bound on the key only narrows what another term names.
			_ => continue,
		};
		let values = literals
			.iter()
			.map(|literal| key_value(key_type, literal))
			.collect::<Option<BTreeSet<_>>>()?;
		named = Some(match named {
			Some(named) => named.intersection(&values).cloned().collect(),
			None => values,
		});
	}
	let values = named?;
	if values.is_empty() {
		return Some(NamedKeys {
			keys: Vec::new(),
			positions: Some(Vec::new()),
		});
	}
	// The identities as admission derives them, from a batch of the key column.
	let batch = RecordBatch::try_new(
		Arc::new(Schema::new(vec![Field::new(key, key_type.clone(), false)])),
		vec![key_array(key_type, &values)?],
	)
	.ok()?;
	let keys = table_row_identities(tenant, descriptor, &batch).ok()?;
	let positions = keys
		.iter()
		.map(|key| delete_row_position(tenant, descriptor, *key))
		.collect();
	Some(NamedKeys { keys, positions })
}

#[cfg(test)]
#[path = "named_keys/tests.rs"]
mod tests;
