use serde::{Deserialize, Serialize};
use std::fmt;

pub const LOGICAL_SCHEMA_DOMAIN: &[u8] = b"digest.table.schema.logical.v1";
pub const PHYSICAL_DESCRIPTOR_DOMAIN: &[u8] = b"digest.table.descriptor.physical.v1";

#[repr(transparent)]
#[derive(Copy, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LogicalSchemaFingerprint([u8; 32]);

impl LogicalSchemaFingerprint {
	pub(crate) const fn from_bytes(bytes: [u8; 32]) -> Self {
		Self(bytes)
	}

	pub const fn as_bytes(&self) -> &[u8; 32] {
		&self.0
	}
}

impl fmt::Debug for LogicalSchemaFingerprint {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "LogicalSchemaFingerprint(0x")?;
		for byte in self.as_bytes() {
			write!(f, "{byte:02x}")?;
		}
		write!(f, ")")
	}
}

#[repr(transparent)]
#[derive(Copy, Clone, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PhysicalDescriptorFingerprint([u8; 32]);

impl PhysicalDescriptorFingerprint {
	pub(crate) const fn from_bytes(bytes: [u8; 32]) -> Self {
		Self(bytes)
	}

	pub const fn as_bytes(&self) -> &[u8; 32] {
		&self.0
	}
}

impl fmt::Debug for PhysicalDescriptorFingerprint {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "PhysicalDescriptorFingerprint(0x")?;
		for byte in self.as_bytes() {
			write!(f, "{byte:02x}")?;
		}
		write!(f, ")")
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn domain_tags_are_pinned() {
		assert_eq!(LOGICAL_SCHEMA_DOMAIN, b"digest.table.schema.logical.v1");
		assert_eq!(
			PHYSICAL_DESCRIPTOR_DOMAIN,
			b"digest.table.descriptor.physical.v1"
		);
	}

	#[test]
	fn debug_formats_hex_bytes() {
		let logical = LogicalSchemaFingerprint::from_bytes([0xAB; 32]);
		let physical = PhysicalDescriptorFingerprint::from_bytes([0xCD; 32]);
		assert!(format!("{logical:?}").contains("abababab"));
		assert!(format!("{physical:?}").contains("cdcdcdcd"));
	}
}
