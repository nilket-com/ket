use crate::schema::{
	ColumnStatsPolicy, LocalityPolicy, RecordBodyCompressionPolicy, RecordLayoutPolicy,
	RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
};
use serde::Serialize;
use std::io::{Error, ErrorKind};

pub use nilket_primitives::hash::descriptor_fingerprint::{
	LOGICAL_SCHEMA_DOMAIN, LogicalSchemaFingerprint, PHYSICAL_DESCRIPTOR_DOMAIN,
	PhysicalDescriptorFingerprint,
};
pub(crate) use nilket_primitives::wendelon_bridge::{
	logical_schema_fingerprint_from_bytes, physical_descriptor_fingerprint_from_bytes,
};

pub(crate) fn compute_logical_schema_fingerprint(
	table_object_id: &TableObjectId,
	namespace: &str,
	table_name: &str,
	arrow_schema_ipc: &[u8],
	row_identity_policy: &RowIdentityPolicy,
	evolution_policy: &SchemaEvolutionPolicy,
) -> std::io::Result<LogicalSchemaFingerprint> {
	let mut hasher = blake3::Hasher::new();
	hasher.update(LOGICAL_SCHEMA_DOMAIN);
	hasher.update(table_object_id.as_bytes());
	update_length_prefixed(&mut hasher, namespace.as_bytes())?;
	update_length_prefixed(&mut hasher, table_name.as_bytes())?;
	update_length_prefixed(&mut hasher, arrow_schema_ipc)?;
	update_length_prefixed_postcard(&mut hasher, row_identity_policy)?;
	update_length_prefixed_postcard(&mut hasher, evolution_policy)?;
	Ok(logical_schema_fingerprint_from_bytes(
		*hasher.finalize().as_bytes(),
	))
}

pub(crate) fn compute_physical_descriptor_fingerprint(
	logical: LogicalSchemaFingerprint,
	locality_policy: &LocalityPolicy,
	record_layout_policy: &RecordLayoutPolicy,
	record_body_compression_policy: &RecordBodyCompressionPolicy,
	stats_policy: &ColumnStatsPolicy,
) -> std::io::Result<PhysicalDescriptorFingerprint> {
	let mut hasher = blake3::Hasher::new();
	hasher.update(PHYSICAL_DESCRIPTOR_DOMAIN);
	hasher.update(logical.as_bytes());
	update_length_prefixed_postcard(&mut hasher, locality_policy)?;
	update_length_prefixed_postcard(&mut hasher, record_layout_policy)?;
	update_length_prefixed_postcard(&mut hasher, record_body_compression_policy)?;
	update_length_prefixed_postcard(&mut hasher, stats_policy)?;
	Ok(physical_descriptor_fingerprint_from_bytes(
		*hasher.finalize().as_bytes(),
	))
}

fn update_length_prefixed(hasher: &mut blake3::Hasher, bytes: &[u8]) -> std::io::Result<()> {
	// ADR 051 fixes the component length prefix at u64 LE so Arrow IPC
	// and postcard payload sizes remain unconstrained by the fingerprint format.
	let len = u64::try_from(bytes.len()).map_err(|_| {
		Error::new(
			ErrorKind::InvalidInput,
			"descriptor fingerprint component length exceeds u64::MAX",
		)
	})?;
	hasher.update(&len.to_le_bytes());
	hasher.update(bytes);
	Ok(())
}

fn update_length_prefixed_postcard<T: Serialize>(
	hasher: &mut blake3::Hasher,
	value: &T,
) -> std::io::Result<()> {
	let bytes = postcard::to_allocvec(value).map_err(|err| {
		Error::new(
			ErrorKind::InvalidData,
			format!("failed to encode descriptor fingerprint component: {err}"),
		)
	})?;
	update_length_prefixed(hasher, &bytes)
}
