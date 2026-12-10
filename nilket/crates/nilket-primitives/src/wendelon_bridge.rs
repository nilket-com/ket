//! Wendelon's narrow access to constructors that stay crate-private here.
//!
//! The inherent constructors keep their restricted visibility, so a type
//! Wendelon re-exports publicly has exactly its old public API. Wendelon's own
//! code calls these functions instead, and never re-exports this module.

use crate::hash::descriptor_fingerprint::{
	LogicalSchemaFingerprint, PhysicalDescriptorFingerprint,
};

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
