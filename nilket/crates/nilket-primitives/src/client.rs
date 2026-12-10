use crate::schema::{TableObjectId, TenantId};

/// The typed counterpart of a terminal
/// `TABLE_REFERENCE_INTEGRITY_FAILED` query response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableReferenceIntegrityFailure {
	pub tenant_id: TenantId,
	pub table_object_id: TableObjectId,
	pub reference_kind: u8,
	pub missing_slab_id: u64,
	pub origin: u8,
}
