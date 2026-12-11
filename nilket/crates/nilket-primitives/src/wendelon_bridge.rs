//! Wendelon's narrow access to constructors that stay crate-private here.
//!
//! The inherent constructors keep their restricted visibility, so a type
//! Wendelon re-exports publicly has exactly its old public API. Wendelon's own
//! code calls these functions instead, and never re-exports this module.

use crate::hash::descriptor_fingerprint::{
	LogicalSchemaFingerprint, PhysicalDescriptorFingerprint,
};
use crate::schema::KllK;
use crate::schema::table::{
	ColumnLocalityDescriptor, TABLE_DESCRIPTOR_NAME_BYTES, TableSpreadLocalityDescriptor,
};
use crate::storage::sketch::KllSketch;
use arrow::datatypes::Schema;

/// A logical schema fingerprint from its digest bytes.
pub const fn logical_schema_fingerprint_from_bytes(bytes: [u8; 32]) -> LogicalSchemaFingerprint {
	LogicalSchemaFingerprint::from_bytes(bytes)
}

/// A physical descriptor fingerprint from its digest bytes.
pub const fn physical_descriptor_fingerprint_from_bytes(
	bytes: [u8; 32],
) -> PhysicalDescriptorFingerprint {
	PhysicalDescriptorFingerprint::from_bytes(bytes)
}

/// A descriptor name in its fixed-width wire form.
pub fn encode_descriptor_wire_name(
	label: &str,
	value: &str,
) -> std::io::Result<[u8; TABLE_DESCRIPTOR_NAME_BYTES]> {
	crate::schema::table::encode_descriptor_wire_name(label, value)
}

/// A descriptor name from its fixed-width wire form.
pub fn decode_descriptor_wire_name(
	label: &str,
	raw: &[u8; TABLE_DESCRIPTOR_NAME_BYTES],
) -> std::io::Result<String> {
	crate::schema::table::decode_descriptor_wire_name(label, raw)
}

/// The table-spread locality check the descriptor's validation applies.
pub fn validate_table_spread(spread: TableSpreadLocalityDescriptor) -> std::io::Result<()> {
	crate::schema::table::validate_table_spread(spread)
}

/// The column-projection locality check the descriptor's validation applies.
pub fn validate_column_projection(
	schema: &Schema,
	projection: &ColumnLocalityDescriptor,
) -> std::io::Result<()> {
	crate::schema::table::validate_column_projection(schema, projection)
}

/// A KLL sketch from the levels of its legacy encoding.
pub fn kll_sketch_from_legacy_levels(
	arrow_type_tag: u8,
	k: KllK,
	total_item_count: u64,
	levels: Vec<Vec<Vec<u8>>>,
	compaction_seed: u32,
) -> std::io::Result<KllSketch> {
	KllSketch::from_legacy_levels(arrow_type_tag, k, total_item_count, levels, compaction_seed)
}

/// A KLL sketch's compaction seed.
pub fn kll_sketch_compaction_seed(sketch: &KllSketch) -> u32 {
	sketch.compaction_seed()
}

/// The Arrow IPC stream envelope check.
pub fn validate_ipc_stream_envelope(bytes: &[u8]) -> std::io::Result<()> {
	crate::storage::ipc::validate_ipc_stream_envelope(bytes)
}

/// The next Arrow IPC message prefix at `offset`.
pub fn read_message_prefix(
	bytes: &[u8],
	offset: &mut usize,
) -> std::io::Result<Option<(usize, usize)>> {
	crate::storage::ipc::read_message_prefix(bytes, offset)
}

/// `len` rounded up to `alignment`, a power of two.
pub fn pad_to_alignment(alignment: usize, len: usize) -> usize {
	crate::storage::ipc::pad_to_alignment(alignment, len)
}

/// The HLL register count for `precision`.
pub fn hll_register_count(precision: u8) -> std::io::Result<usize> {
	crate::storage::stats::hll_register_count(precision)
}

/// The contract-name check SchemaUpdateEnvelope's validation applies.
pub fn validate_contract_name(label: &str, value: &str) -> std::io::Result<()> {
	crate::integration::compute::validate_contract_name(label, value)
}
