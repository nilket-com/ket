//! Wendelon ADR 0156 D7: the early, best-effort refusal of a schema update that would make a
//! ParentDecisions table unservable (D6), at admission on the leader and only in that mode.
//!
//! Two DDL requests can still race past it, so D6 is the guarantee. No apply rule changes:
//! a schema update that reaches the log is applied exactly as before, and requests stay at
//! envelope version 1. Today's admission is unchanged.

use crate::consensus::raft_storage::SmState;
use crate::integration::compute::{SchemaMutationKind, SchemaObjectKind, SchemaUpdateEnvelope};
use crate::schema::{
	alter_introduced_default_refusal, decode_secondary_index_descriptor,
	decode_table_schema_descriptor_v1, partition_width_refusal, repeated_column_refusal,
};

/// The named prefix of every D7 refusal message.
pub(crate) const SCHEMA_UPDATE_REJECT_UNSERVABLE_UNDER_PARENT_DECISIONS: &str =
	"SCHEMA_UPDATE_REJECT_UNSERVABLE_UNDER_PARENT_DECISIONS";

/// Why `envelope` is refused at ParentDecisions admission over `state`, or `None`:
/// - an ALTER of a table with any secondary-index row (any state, until removed);
/// - an index Create on a table with more than one retained generation;
/// - an ALTER whose new column has a default outside the D5 grammar;
/// - (Amendment 1) an ALTER whose new descriptor's partition prefix width differs from the
///   table's latest retained generation's, which would place its rows at other ring
///   positions (D6 (c));
/// - (Amendment 2) an ALTER whose new descriptor names two columns alike (D6 (d)).
///
/// An envelope this cannot read is left to apply, which refuses it as before.
pub(crate) fn parent_decisions_schema_refusal(
	state: &SmState,
	envelope: &SchemaUpdateEnvelope,
) -> Option<String> {
	let tenant = envelope.tenant_id;
	let refused = |why: String| {
		Some(format!(
			"{SCHEMA_UPDATE_REJECT_UNSERVABLE_UNDER_PARENT_DECISIONS}: {why}"
		))
	};
	if envelope.object.kind == SchemaObjectKind::Table
		&& envelope.mutation == SchemaMutationKind::Alter
	{
		let next = decode_table_schema_descriptor_v1(&envelope.payload).ok()?;
		let table = next.table_object_id;
		let index_rows = state.secondary_indexes.for_table(tenant, table).len();
		if index_rows > 0 {
			return refused(format!(
				"an ALTER of a table with {index_rows} secondary index row(s) is refused under \
				 ParentDecisions; drop the index and let its collection finish first"
			));
		}
		let previous = state.table_schemas.latest_by_id(tenant, table)?;
		if let Some(refusal) = partition_width_refusal(&[previous, &next]) {
			return refused(format!(
				"an ALTER that changes where the table's rows are placed is refused under \
				 ParentDecisions: {refusal}"
			));
		}
		if let Some(refusal) = repeated_column_refusal(&next) {
			return refused(format!(
				"an ALTER that leaves two columns with one name is refused under \
				 ParentDecisions: {refusal}"
			));
		}
		return alter_introduced_default_refusal(&[previous, &next]).and_then(|refusal| {
			refused(format!(
				"an ALTER whose new column default is unsupported under ParentDecisions: {refusal}"
			))
		});
	}
	if envelope.object.kind == SchemaObjectKind::Index
		&& envelope.mutation == SchemaMutationKind::Create
	{
		let index = decode_secondary_index_descriptor(&envelope.payload).ok()?;
		let generations = state
			.table_schemas
			.generations_of(tenant, index.table_object_id)
			.len();
		if generations > 1 {
			return refused(format!(
				"an index on a table with {generations} retained schema generations is refused \
				 under ParentDecisions; export and restore the table to one generation first"
			));
		}
	}
	None
}

#[cfg(test)]
#[path = "schema_admission/tests.rs"]
mod tests;
