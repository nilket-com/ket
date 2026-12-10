use bytemuck::{Pod, Zeroable};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const STORAGE_ROW_HLC_COLUMN: &str = "__row_hlc__";
pub const STORAGE_ROW_KEY_ID_COLUMN: &str = "__row_key_id__";
pub const STORAGE_ROW_ROUTING_LOCALITY_COLUMN: &str = "__row_routing_locality__";
/// ADR 045 Phase 8 — durable per-row binding back to the
/// originating descriptor's `table_object_id`. Stamped on
/// AppendOnly rows only (PK-keyed identity is already
/// `(tenant_id, table_object_id)`-bound through the canonical
/// PK preimage; PK rows do not carry this column). The matchers
/// (`table_record_matches_descriptor`,
/// `descriptor_matches_tiered_row`) verify this column equals
/// the candidate descriptor's `table_object_id`, isolating
/// AppendOnly rows from cross-table prefix collisions in the
/// table-spread address space.
pub const STORAGE_ROW_TABLE_OBJECT_ID_COLUMN: &str = "__row_table_object_id__";
/// ADR 047 — storage-only marker for append-only row tombstone
/// facts. Data rows store `false`; tombstone rows share the
/// target row's `__row_key_id__` and store `true`.
pub const STORAGE_ROW_TOMBSTONE_COLUMN: &str = "__row_tombstone__";

/// ADR 0090: the record's durable partition, present iff the record was written
/// under partitioned placement. Arrow IPC is self-describing, so presence is the
/// stamp: an older frame simply lacks the column. This is the independent
/// evidence the persistent index placement is cross-checked against, which is
/// what makes a V5 index value truncated back to a V4 length detectable rather
/// than silently legacy.
pub const STORAGE_ROW_PARTITION_COLUMN: &str = "__row_partition__";

#[derive(
	Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Pod, Zeroable, Serialize, Deserialize,
)]
#[repr(transparent)]
#[serde(transparent)]
pub struct TableObjectId([u8; 16]);

impl TableObjectId {
	pub const DEFAULT_KV: Self = Self([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

	pub const fn new(bytes: [u8; 16]) -> Self {
		Self(bytes)
	}

	pub const fn as_bytes(&self) -> &[u8; 16] {
		&self.0
	}

	pub const fn into_bytes(self) -> [u8; 16] {
		self.0
	}
}

impl From<[u8; 16]> for TableObjectId {
	fn from(value: [u8; 16]) -> Self {
		Self::new(value)
	}
}

impl From<TableObjectId> for [u8; 16] {
	fn from(value: TableObjectId) -> Self {
		value.0
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable, Serialize, Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct PbcRejectCode(pub u16);

impl PbcRejectCode {
	pub const NONE: Self = Self(0);
	pub const PBC_REJECT_SCHEMA_STALE: Self = Self(0x3701);
	pub const PBC_REJECT_SCHEMA_UNKNOWN: Self = Self(0x3702);
	pub const PBC_REJECT_COLUMN_TYPE_MISMATCH: Self = Self(0x3703);
	pub const PBC_REJECT_PK_MISSING: Self = Self(0x3704);
	pub const PBC_REJECT_PK_NULL: Self = Self(0x3705);
	pub const PBC_REJECT_PK_TYPE_UNSUPPORTED: Self = Self(0x3706);
	pub const PBC_REJECT_DUPLICATE_PK_IN_BATCH: Self = Self(0x3707);
	pub const PBC_REJECT_LOCALITY_UNSUPPORTED: Self = Self(0x3708);
	pub const PBC_REJECT_BATCH_TOO_LARGE: Self = Self(0x3709);
	pub const PBC_REJECT_ROW_COUNT_MISMATCH: Self = Self(0x370A);
	pub const PBC_REJECT_TOMBSTONE_PACKING_FAILED: Self = Self(0x370B);
	pub const PBC_REJECT_CLUSTERING_TOO_WIDE: Self = Self(0x3801);
	pub const PBC_REJECT_CLUSTERING_EMPTY: Self = Self(0x3802);
	pub const PBC_REJECT_CLUSTERING_COLUMN_UNKNOWN: Self = Self(0x3803);
	pub const PBC_REJECT_CLUSTERING_TYPE_UNSUPPORTED: Self = Self(0x3804);
	pub const PBC_REJECT_CLUSTERING_NULLABLE: Self = Self(0x3805);
	pub const PBC_REJECT_CLUSTERING_WIDTH_OVERFLOW: Self = Self(0x3806);
	pub const PBC_REJECT_CLUSTERING_WIDTH_INVALID: Self = Self(0x3807);
	pub const PBC_REJECT_PROJECTION_NOT_YET_SUPPORTED: Self = Self(0x3808);
	pub const PBC_REJECT_RANGE_DECOMPOSITION_OVERFLOW: Self = Self(0x3809);
	pub const PBC_REJECT_CLUSTERING_DUPLICATE_COLUMN: Self = Self(0x380A);
	pub const PBC_REJECT_CLUSTERING_VALUE_NULL: Self = Self(0x380B);
	pub const PBC_REJECT_STATS_UNSUPPORTED_TYPE: Self = Self(0x3901);
	pub const PBC_REJECT_STATS_DUPLICATE_COLUMN: Self = Self(0x3902);
	pub const PBC_REJECT_STATS_COLUMN_UNKNOWN: Self = Self(0x3903);
	pub const PBC_REJECT_STATS_BUDGET_EXCEEDED: Self = Self(0x3904);
	pub const PBC_REJECT_STATS_PRECISION_INVALID: Self = Self(0x3905);
	pub const PBC_REJECT_STATS_BITS_INVALID: Self = Self(0x3906);
	pub const PBC_REJECT_STATS_SMALLSET_INVALID: Self = Self(0x3907);
	pub const PBC_REJECT_STATS_FORMAT_VERSION: Self = Self(0x3908);
	pub const PBC_REJECT_STATS_LOGICAL_FINGERPRINT_MISMATCH: Self = Self(0x3909);
	pub const PBC_REJECT_STATS_DECRYPT_FAILED: Self = Self(0x390A);
	pub const PBC_REJECT_STATS_HEAVY_HITTER_INVALID: Self = Self(0x390B);
	pub const PBC_REJECT_STATS_KLL_K_INVALID: Self = Self(0x390C);
	// ADR 045 reject codes for append-only table operations.
	pub const PBC_REJECT_APPEND_ONLY_UPDATE: Self = Self(0x3A01);
	pub const PBC_REJECT_APPEND_ONLY_DELETE_BY_KEY: Self = Self(0x3A02);
	pub const PBC_REJECT_APPEND_ONLY_REQUIRES_MULTIROW: Self = Self(0x3A03);
	pub const PBC_REJECT_INTRA_BATCH_INDEX_EXHAUSTED: Self = Self(0x3A04);
	pub const CONTENT_HASH_REJECTED_NON_NULL_DEFAULT: Self = Self(0x3C01);
	pub const CONTENT_HASH_REJECTED_DECIMAL_EVOLUTION: Self = Self(0x3C02);
	pub const CONTENT_HASH_REJECTED_INVALID_UTF8: Self = Self(0x3C03);

	pub const fn name(self) -> &'static str {
		match self.0 {
			0 => "NONE",
			0x3701 => "PBC_REJECT_SCHEMA_STALE",
			0x3702 => "PBC_REJECT_SCHEMA_UNKNOWN",
			0x3703 => "PBC_REJECT_COLUMN_TYPE_MISMATCH",
			0x3704 => "PBC_REJECT_PK_MISSING",
			0x3705 => "PBC_REJECT_PK_NULL",
			0x3706 => "PBC_REJECT_PK_TYPE_UNSUPPORTED",
			0x3707 => "PBC_REJECT_DUPLICATE_PK_IN_BATCH",
			0x3708 => "PBC_REJECT_LOCALITY_UNSUPPORTED",
			0x3709 => "PBC_REJECT_BATCH_TOO_LARGE",
			0x370A => "PBC_REJECT_ROW_COUNT_MISMATCH",
			0x370B => "PBC_REJECT_TOMBSTONE_PACKING_FAILED",
			0x3801 => "PBC_REJECT_CLUSTERING_TOO_WIDE",
			0x3802 => "PBC_REJECT_CLUSTERING_EMPTY",
			0x3803 => "PBC_REJECT_CLUSTERING_COLUMN_UNKNOWN",
			0x3804 => "PBC_REJECT_CLUSTERING_TYPE_UNSUPPORTED",
			0x3805 => "PBC_REJECT_CLUSTERING_NULLABLE",
			0x3806 => "PBC_REJECT_CLUSTERING_WIDTH_OVERFLOW",
			0x3807 => "PBC_REJECT_CLUSTERING_WIDTH_INVALID",
			0x3808 => "PBC_REJECT_PROJECTION_NOT_YET_SUPPORTED",
			0x3809 => "PBC_REJECT_RANGE_DECOMPOSITION_OVERFLOW",
			0x380A => "PBC_REJECT_CLUSTERING_DUPLICATE_COLUMN",
			0x380B => "PBC_REJECT_CLUSTERING_VALUE_NULL",
			0x3901 => "PBC_REJECT_STATS_UNSUPPORTED_TYPE",
			0x3902 => "PBC_REJECT_STATS_DUPLICATE_COLUMN",
			0x3903 => "PBC_REJECT_STATS_COLUMN_UNKNOWN",
			0x3904 => "PBC_REJECT_STATS_BUDGET_EXCEEDED",
			0x3905 => "PBC_REJECT_STATS_PRECISION_INVALID",
			0x3906 => "PBC_REJECT_STATS_BITS_INVALID",
			0x3907 => "PBC_REJECT_STATS_SMALLSET_INVALID",
			0x3908 => "PBC_REJECT_STATS_FORMAT_VERSION",
			0x3909 => "PBC_REJECT_STATS_LOGICAL_FINGERPRINT_MISMATCH",
			0x390A => "PBC_REJECT_STATS_DECRYPT_FAILED",
			0x390B => "PBC_REJECT_STATS_HEAVY_HITTER_INVALID",
			0x390C => "PBC_REJECT_STATS_KLL_K_INVALID",
			0x3A01 => "PBC_REJECT_APPEND_ONLY_UPDATE",
			0x3A02 => "PBC_REJECT_APPEND_ONLY_DELETE_BY_KEY",
			0x3A03 => "PBC_REJECT_APPEND_ONLY_REQUIRES_MULTIROW",
			0x3A04 => "PBC_REJECT_INTRA_BATCH_INDEX_EXHAUSTED",
			0x3C01 => "CONTENT_HASH_REJECTED_NON_NULL_DEFAULT",
			0x3C02 => "CONTENT_HASH_REJECTED_DECIMAL_EVOLUTION",
			0x3C03 => "CONTENT_HASH_REJECTED_INVALID_UTF8",
			_ => "PBC_REJECT_UNKNOWN",
		}
	}
}

impl fmt::Display for PbcRejectCode {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(self.name())
	}
}
