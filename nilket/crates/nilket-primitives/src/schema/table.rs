use crate::hash::descriptor_fingerprint::{
	self, LogicalSchemaFingerprint, PhysicalDescriptorFingerprint,
};
use crate::schema::aggregate::{AGG_KLL_DEFAULT_K, AGG_KLL_MAX_K, AGG_KLL_MIN_K, validate_kll_k};
use crate::schema::{ByteCount, KllK, MaxRowCount, TargetRowCount};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use bytemuck::{Pod, Zeroable};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;
use std::io::{Cursor, Error, ErrorKind};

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

pub const TABLE_SCHEMA_DESCRIPTOR_VERSION: u16 = 1;

pub const TABLE_SPREAD_DEFAULT_FACTOR: u16 = 4;

pub const TABLE_SPREAD_MAX_FACTOR: u16 = 256;

pub const TABLE_SPREAD_DEFAULT_PREFIX_BITS: u8 = 16;

pub const TABLE_WRITE_MAX_ROWS: usize = 65_536;

pub const MULTI_ROW_DEFAULT_TARGET_ROWS: u32 = 4096;

pub const MULTI_ROW_DEFAULT_MAX_ROWS: u32 = 65_536;

pub const MULTI_ROW_DEFAULT_MAX_RECORD_BYTES: u64 = 1024 * 1024;

pub const MULTI_ROW_MAX_RECORD_BYTES: u64 = 8 * 1024 * 1024;

pub const TABLE_CLUSTERING_MAX_COLUMNS: usize = 6;

pub const COLUMN_STATS_BLOOM_DEFAULT_BITS_PER_ROW: u8 = 10;

pub const COLUMN_STATS_BLOOM_MIN_BITS_PER_ROW: u8 = 1;

pub const COLUMN_STATS_BLOOM_MAX_BITS_PER_ROW: u8 = 32;

pub const COLUMN_STATS_HLL_DEFAULT_PRECISION: u8 = 12;

pub const COLUMN_STATS_HLL_MIN_PRECISION: u8 = 10;

pub const COLUMN_STATS_HLL_MAX_PRECISION: u8 = 14;

pub const COLUMN_STATS_SMALL_SET_DEFAULT_MAX_DISTINCT_VALUES: u32 = 4096;

pub const COLUMN_STATS_SMALL_SET_MAX_DISTINCT_VALUES: u32 = 4096;

pub const COLUMN_STATS_SMALL_SET_DEFAULT_MAX_BYTES: u32 = 32 * 1024;

pub const COLUMN_STATS_SMALL_SET_MAX_BYTES: u32 = 32 * 1024;

pub const COLUMN_STATS_HEAVY_HITTER_DEFAULT_MAX_ENTRIES: u16 = 4096;

pub const COLUMN_STATS_HEAVY_HITTER_MAX_ENTRIES: u16 = 4096;

pub const COLUMN_STATS_HEAVY_HITTER_DEFAULT_MAX_BYTES: u32 = 32 * 1024;

pub const COLUMN_STATS_HEAVY_HITTER_MAX_BYTES: u32 = 32 * 1024;

pub const COLUMN_STATS_CIPHERTEXT_BUDGET_DIVISOR: u64 = 256;

pub const COLUMN_STATS_DESCRIPTOR_SLAB_PAYLOAD_BYTES: u64 = 64 * 1024 * 1024;

pub const COLUMN_STATS_CSB_AEAD_TAG_BYTES: u64 = 16;

pub const COLUMN_STATS_CSB_HEADER_BYTES: u64 = 84;

pub const COLUMN_STATS_CSB_COLUMN_HEADER_BYTES: u64 = 9;

pub const COLUMN_STATS_DEFAULT_STRING_PREFIX_BYTES: u64 = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordLayoutPolicy {
	SingleRow,
	MultiRow(MultiRowLayoutDescriptor),
}

impl Default for RecordLayoutPolicy {
	fn default() -> Self {
		Self::SingleRow
	}
}

impl RecordLayoutPolicy {
	pub fn validate(&self) -> std::io::Result<()> {
		match self {
			Self::SingleRow => Ok(()),
			Self::MultiRow(descriptor) => descriptor.validate(),
		}
	}

	pub const fn is_multi_row(&self) -> bool {
		matches!(self, Self::MultiRow(_))
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordBodyCompressionPolicy {
	#[default]
	Uncompressed,
	Lz4Frame,
}

impl RecordBodyCompressionPolicy {
	pub const fn default_for_layout(layout: &RecordLayoutPolicy) -> Self {
		match layout {
			RecordLayoutPolicy::SingleRow => Self::Uncompressed,
			RecordLayoutPolicy::MultiRow(_) => Self::Lz4Frame,
		}
	}

	pub const fn codec_label(self) -> &'static str {
		match self {
			Self::Uncompressed => "uncompressed",
			Self::Lz4Frame => "lz4_frame",
		}
	}

	pub fn validate(self) -> std::io::Result<()> {
		Ok(())
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiRowLayoutDescriptor {
	pub target_rows: TargetRowCount,
	pub max_rows: MaxRowCount,
	pub max_record_bytes: ByteCount,
}

impl Default for MultiRowLayoutDescriptor {
	fn default() -> Self {
		Self {
			target_rows: TargetRowCount::new(MULTI_ROW_DEFAULT_TARGET_ROWS),
			max_rows: MaxRowCount::new(MULTI_ROW_DEFAULT_MAX_ROWS),
			max_record_bytes: ByteCount::new(MULTI_ROW_DEFAULT_MAX_RECORD_BYTES),
		}
	}
}

impl MultiRowLayoutDescriptor {
	pub fn new(target_rows: u32, max_rows: u32, max_record_bytes: u64) -> std::io::Result<Self> {
		let descriptor = Self {
			target_rows: TargetRowCount::new(target_rows),
			max_rows: MaxRowCount::new(max_rows),
			max_record_bytes: ByteCount::new(max_record_bytes),
		};
		descriptor.validate()?;
		Ok(descriptor)
	}

	pub fn validate(&self) -> std::io::Result<()> {
		let target_rows = self.target_rows.get();
		let max_rows = self.max_rows.get();
		let max_record_bytes = self.max_record_bytes.get();
		if target_rows == 0 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"multi-row target_rows must be greater than zero",
			));
		}
		if max_rows == 0 || max_rows as usize > TABLE_WRITE_MAX_ROWS {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!("multi-row max_rows must be in 1..={TABLE_WRITE_MAX_ROWS}"),
			));
		}
		if target_rows > max_rows {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"multi-row target_rows must not exceed max_rows",
			));
		}
		if max_record_bytes == 0 || max_record_bytes > MULTI_ROW_MAX_RECORD_BYTES {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!("multi-row max_record_bytes must be in 1..={MULTI_ROW_MAX_RECORD_BYTES}"),
			));
		}
		Ok(())
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchemaDescriptor {
	pub contract_version: u16,
	pub table_object_id: TableObjectId,
	pub schema_generation: u64,
	pub namespace: String,
	pub table_name: String,
	#[serde(with = "serde_bytes")]
	pub arrow_schema_ipc: Vec<u8>,
	pub row_identity_policy: RowIdentityPolicy,
	pub locality_policy: LocalityPolicy,
	pub stats_policy: ColumnStatsPolicy,
	pub record_layout_policy: RecordLayoutPolicy,
	pub record_body_compression_policy: RecordBodyCompressionPolicy,
	pub logical_schema_fingerprint: LogicalSchemaFingerprint,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	pub evolution_policy: SchemaEvolutionPolicy,
}

impl TableSchemaDescriptor {
	pub fn new(
		table_object_id: TableObjectId,
		schema_generation: u64,
		namespace: impl Into<String>,
		table_name: impl Into<String>,
		arrow_schema: &Schema,
		row_identity_policy: RowIdentityPolicy,
		locality_policy: LocalityPolicy,
		evolution_policy: SchemaEvolutionPolicy,
	) -> std::io::Result<Self> {
		Self::new_with_layout(
			table_object_id,
			schema_generation,
			namespace,
			table_name,
			arrow_schema,
			row_identity_policy,
			locality_policy,
			RecordLayoutPolicy::SingleRow,
			evolution_policy,
		)
	}

	pub fn new_with_layout(
		table_object_id: TableObjectId,
		schema_generation: u64,
		namespace: impl Into<String>,
		table_name: impl Into<String>,
		arrow_schema: &Schema,
		row_identity_policy: RowIdentityPolicy,
		locality_policy: LocalityPolicy,
		record_layout_policy: RecordLayoutPolicy,
		evolution_policy: SchemaEvolutionPolicy,
	) -> std::io::Result<Self> {
		let record_body_compression_policy =
			RecordBodyCompressionPolicy::default_for_layout(&record_layout_policy);
		let mut descriptor = Self {
			contract_version: TABLE_SCHEMA_DESCRIPTOR_VERSION,
			table_object_id,
			schema_generation,
			namespace: namespace.into(),
			table_name: table_name.into(),
			arrow_schema_ipc: encode_arrow_schema_ipc(arrow_schema)?,
			row_identity_policy,
			locality_policy,
			stats_policy: ColumnStatsPolicy::default(),
			record_layout_policy,
			record_body_compression_policy,
			logical_schema_fingerprint: LogicalSchemaFingerprint::from_bytes([0; 32]),
			physical_descriptor_fingerprint: PhysicalDescriptorFingerprint::from_bytes([0; 32]),
			evolution_policy,
		};
		descriptor.refresh_descriptor_fingerprints()?;
		descriptor.validate()?;
		Ok(descriptor)
	}

	pub fn arrow_schema(&self) -> std::io::Result<Schema> {
		decode_arrow_schema_ipc(&self.arrow_schema_ipc)
	}

	/// Read-only access to the embedded `PrimaryKeyDescriptor`
	/// when the policy is PK-keyed; returns `None` for
	/// append-only tables.
	pub fn primary_key_descriptor(&self) -> Option<&PrimaryKeyDescriptor> {
		self.row_identity_policy.primary_key()
	}

	/// Whether this descriptor declares an append-only table
	/// (ADR 045). Append-only tables hard-require `MultiRow`
	/// layout and synthesize identity from the write context.
	pub fn is_append_only(&self) -> bool {
		self.row_identity_policy.is_append_only()
	}

	pub fn supports_row_tombstones(&self) -> bool {
		self.row_identity_policy.supports_row_tombstones()
	}

	pub fn compute_logical_schema_fingerprint(&self) -> std::io::Result<LogicalSchemaFingerprint> {
		descriptor_fingerprint::compute_logical_schema_fingerprint(
			&self.table_object_id,
			&self.namespace,
			&self.table_name,
			&self.arrow_schema_ipc,
			&self.row_identity_policy,
			&self.evolution_policy,
		)
	}

	pub fn compute_physical_descriptor_fingerprint(
		&self,
		logical: LogicalSchemaFingerprint,
	) -> std::io::Result<PhysicalDescriptorFingerprint> {
		descriptor_fingerprint::compute_physical_descriptor_fingerprint(
			logical,
			&self.locality_policy,
			&self.record_layout_policy,
			&self.record_body_compression_policy,
			&self.stats_policy,
		)
	}

	pub fn refresh_descriptor_fingerprints(&mut self) -> std::io::Result<()> {
		let logical = self.compute_logical_schema_fingerprint()?;
		let physical = self.compute_physical_descriptor_fingerprint(logical)?;
		self.logical_schema_fingerprint = logical;
		self.physical_descriptor_fingerprint = physical;
		Ok(())
	}

	pub fn validate(&self) -> std::io::Result<()> {
		if self.contract_version != TABLE_SCHEMA_DESCRIPTOR_VERSION {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"unsupported table schema descriptor version",
			));
		}
		validate_descriptor_name("namespace", self.namespace.as_str())?;
		validate_descriptor_name("table name", self.table_name.as_str())?;
		let expected_logical = self.compute_logical_schema_fingerprint()?;
		if self.logical_schema_fingerprint != expected_logical {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"table schema descriptor logical fingerprint mismatch",
			));
		}
		let expected_physical = self.compute_physical_descriptor_fingerprint(expected_logical)?;
		if self.physical_descriptor_fingerprint != expected_physical {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"table schema descriptor physical fingerprint mismatch",
			));
		}
		let schema = self.arrow_schema()?;
		validate_row_identity_policy(
			&schema,
			&self.row_identity_policy,
			&self.record_layout_policy,
		)?;
		validate_locality_policy(&schema, &self.locality_policy)?;
		validate_append_only_locality_compatibility(
			&self.row_identity_policy,
			&self.locality_policy,
		)?;
		validate_stats_policy(&schema, &self.stats_policy)?;
		self.record_layout_policy.validate()?;
		self.record_body_compression_policy.validate()?;
		Ok(())
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrimaryKeyDescriptor {
	pub columns: Vec<String>,
	pub canonical_encoding: PrimaryKeyEncoding,
}

impl PrimaryKeyDescriptor {
	pub fn single(column: impl Into<String>) -> Self {
		Self {
			columns: vec![column.into()],
			canonical_encoding: PrimaryKeyEncoding::Arrow,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrimaryKeyEncoding {
	Arrow,
}

/// ADR 045 row identity policy.
///
/// `PrimaryKey(...)` preserves ADR 037 semantics: identity is
/// derived from a user PK column under canonical encoding.
/// `AppendOnly` rows are insert-only and receive
/// engine-synthesized identity per ADR 045 §3 / §4 (BLAKE3
/// over `(tenant_id, table_object_id, writer_node_id, commit_hlc,
/// intra_batch_index_be)`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowIdentityPolicy {
	PrimaryKey(PrimaryKeyDescriptor),
	AppendOnly,
	AppendOnlyContentHash,
}

impl RowIdentityPolicy {
	pub const fn is_append_only(&self) -> bool {
		matches!(self, Self::AppendOnly)
	}

	pub const fn is_content_hash(&self) -> bool {
		matches!(self, Self::AppendOnlyContentHash)
	}

	pub const fn supports_row_tombstones(&self) -> bool {
		matches!(
			self,
			Self::PrimaryKey(_) | Self::AppendOnly | Self::AppendOnlyContentHash
		)
	}

	pub const fn primary_key(&self) -> Option<&PrimaryKeyDescriptor> {
		match self {
			Self::PrimaryKey(descriptor) => Some(descriptor),
			Self::AppendOnly | Self::AppendOnlyContentHash => None,
		}
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalityPolicy {
	TableSpreadProjection(TableSpreadLocalityDescriptor),
	IdentityProjection,
	ColumnProjection(ColumnLocalityDescriptor),
}

impl LocalityPolicy {
	pub const fn default_table_spread() -> Self {
		Self::TableSpreadProjection(TableSpreadLocalityDescriptor {
			spread_factor: TABLE_SPREAD_DEFAULT_FACTOR,
			prefix_bits: TABLE_SPREAD_DEFAULT_PREFIX_BITS,
		})
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSpreadLocalityDescriptor {
	pub spread_factor: u16,
	pub prefix_bits: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnLocalityDescriptor {
	pub columns: Vec<ClusteringColumnSpec>,
	pub projection: ProjectionFunction,
	pub spread_factor: u16,
	pub prefix_bits: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusteringColumnSpec {
	pub name: String,
	pub width_bits: u8,
	pub string_prefix_bytes: Option<u8>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnStatsPolicy {
	pub bloom_filters: Vec<ColumnBloomSpec>,
	pub hll_distincts: Vec<ColumnHllSpec>,
	pub small_sets: Vec<ColumnSmallSetSpec>,
	#[serde(default)]
	pub heavy_hitters: Vec<ColumnHeavyHitterSpec>,
	#[serde(default)]
	pub range_distributions: Vec<ColumnRangeDistributionSpec>,
	#[serde(default)]
	pub column_group_top_k: Vec<ColumnGroupTopKSpec>,
	#[serde(default)]
	pub column_group_ndv: Vec<ColumnGroupNdvSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnBloomSpec {
	pub column_name: String,
	pub bits_per_row: BloomBitsPerRow,
}

impl ColumnBloomSpec {
	pub fn new(column_name: impl Into<String>) -> Self {
		Self {
			column_name: column_name.into(),
			bits_per_row: BloomBitsPerRow::DEFAULT,
		}
	}

	pub fn with_bits_per_row(
		column_name: impl Into<String>,
		bits_per_row: u8,
	) -> std::io::Result<Self> {
		Ok(Self {
			column_name: column_name.into(),
			bits_per_row: BloomBitsPerRow::new(bits_per_row)?,
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnHllSpec {
	pub column_name: String,
	pub precision: HllPrecision,
}

impl ColumnHllSpec {
	pub fn new(column_name: impl Into<String>) -> Self {
		Self {
			column_name: column_name.into(),
			precision: HllPrecision::DEFAULT,
		}
	}

	pub fn with_precision(column_name: impl Into<String>, precision: u8) -> std::io::Result<Self> {
		Ok(Self {
			column_name: column_name.into(),
			precision: HllPrecision::new(precision)?,
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSmallSetSpec {
	pub column_name: String,
	pub max_distinct_values: SmallSetValueCap,
	pub max_bytes: SmallSetByteCap,
}

impl ColumnSmallSetSpec {
	pub fn new(column_name: impl Into<String>) -> Self {
		Self {
			column_name: column_name.into(),
			max_distinct_values: SmallSetValueCap::DEFAULT,
			max_bytes: SmallSetByteCap::DEFAULT,
		}
	}

	pub fn with_caps(
		column_name: impl Into<String>,
		max_distinct_values: u32,
		max_bytes: u32,
	) -> std::io::Result<Self> {
		Ok(Self {
			column_name: column_name.into(),
			max_distinct_values: SmallSetValueCap::new(max_distinct_values)?,
			max_bytes: SmallSetByteCap::new(max_bytes)?,
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnRangeDistributionSpec {
	pub column_name: String,
	pub k: KllK,
}

impl ColumnRangeDistributionSpec {
	pub fn new(column_name: impl Into<String>) -> Self {
		Self {
			column_name: column_name.into(),
			k: KllK::new(AGG_KLL_DEFAULT_K),
		}
	}

	pub fn with_k(column_name: impl Into<String>, k: u32) -> std::io::Result<Self> {
		validate_kll_k(k).map_err(|_| {
			Error::new(
				ErrorKind::InvalidInput,
				format!("KLL k must be in {AGG_KLL_MIN_K}..={AGG_KLL_MAX_K}"),
			)
		})?;
		Ok(Self {
			column_name: column_name.into(),
			k: KllK::new(k),
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnHeavyHitterSpec {
	pub column_name: String,
	pub max_entries: u16,
	pub max_bytes: u32,
}

impl ColumnHeavyHitterSpec {
	pub fn new(column_name: impl Into<String>) -> Self {
		Self {
			column_name: column_name.into(),
			max_entries: COLUMN_STATS_HEAVY_HITTER_DEFAULT_MAX_ENTRIES,
			max_bytes: COLUMN_STATS_HEAVY_HITTER_DEFAULT_MAX_BYTES,
		}
	}

	pub fn with_caps(
		column_name: impl Into<String>,
		max_entries: u16,
		max_bytes: u32,
	) -> std::io::Result<Self> {
		validate_heavy_hitter_caps(max_entries, max_bytes)?;
		Ok(Self {
			column_name: column_name.into(),
			max_entries,
			max_bytes,
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnGroupTopKSpec {
	pub column_names: Vec<String>,
	pub max_entries: u16,
	pub max_bytes: u32,
}

impl ColumnGroupTopKSpec {
	pub fn new(column_names: impl Into<Vec<String>>) -> Self {
		Self {
			column_names: column_names.into(),
			max_entries: COLUMN_STATS_HEAVY_HITTER_DEFAULT_MAX_ENTRIES,
			max_bytes: COLUMN_STATS_HEAVY_HITTER_DEFAULT_MAX_BYTES,
		}
	}

	pub fn with_caps(
		column_names: impl Into<Vec<String>>,
		max_entries: u16,
		max_bytes: u32,
	) -> std::io::Result<Self> {
		validate_heavy_hitter_caps(max_entries, max_bytes)?;
		Ok(Self {
			column_names: column_names.into(),
			max_entries,
			max_bytes,
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnGroupNdvSpec {
	pub column_names: Vec<String>,
	pub precision: HllPrecision,
	pub exact_max_distinct_values: SmallSetValueCap,
	pub exact_max_bytes: SmallSetByteCap,
}

impl ColumnGroupNdvSpec {
	pub fn new(column_names: impl Into<Vec<String>>) -> Self {
		Self {
			column_names: column_names.into(),
			precision: HllPrecision::DEFAULT,
			exact_max_distinct_values: SmallSetValueCap::DEFAULT,
			exact_max_bytes: SmallSetByteCap::DEFAULT,
		}
	}

	pub fn with_caps(
		column_names: impl Into<Vec<String>>,
		precision: u8,
		exact_max_distinct_values: u32,
		exact_max_bytes: u32,
	) -> std::io::Result<Self> {
		Ok(Self {
			column_names: column_names.into(),
			precision: HllPrecision::new(precision)?,
			exact_max_distinct_values: SmallSetValueCap::new(exact_max_distinct_values)?,
			exact_max_bytes: SmallSetByteCap::new(exact_max_bytes)?,
		})
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct BloomBitsPerRow(u8);

impl BloomBitsPerRow {
	pub const DEFAULT: Self = Self(COLUMN_STATS_BLOOM_DEFAULT_BITS_PER_ROW);

	pub fn new(bits_per_row: u8) -> std::io::Result<Self> {
		let value = Self(bits_per_row);
		value.validate()?;
		Ok(value)
	}

	pub const fn get(self) -> u8 {
		self.0
	}

	fn validate(self) -> std::io::Result<()> {
		if !(COLUMN_STATS_BLOOM_MIN_BITS_PER_ROW..=COLUMN_STATS_BLOOM_MAX_BITS_PER_ROW)
			.contains(&self.0)
		{
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"bloom bits_per_row must be in {}..={}",
					COLUMN_STATS_BLOOM_MIN_BITS_PER_ROW, COLUMN_STATS_BLOOM_MAX_BITS_PER_ROW
				),
			));
		}
		Ok(())
	}
}

impl Default for BloomBitsPerRow {
	fn default() -> Self {
		Self::DEFAULT
	}
}

impl From<BloomBitsPerRow> for u8 {
	fn from(value: BloomBitsPerRow) -> Self {
		value.get()
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct HllPrecision(u8);

impl HllPrecision {
	pub const DEFAULT: Self = Self(COLUMN_STATS_HLL_DEFAULT_PRECISION);

	pub fn new(precision: u8) -> std::io::Result<Self> {
		let value = Self(precision);
		value.validate()?;
		Ok(value)
	}

	pub const fn get(self) -> u8 {
		self.0
	}

	fn validate(self) -> std::io::Result<()> {
		if !(COLUMN_STATS_HLL_MIN_PRECISION..=COLUMN_STATS_HLL_MAX_PRECISION).contains(&self.0) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"HLL precision must be in {}..={}",
					COLUMN_STATS_HLL_MIN_PRECISION, COLUMN_STATS_HLL_MAX_PRECISION
				),
			));
		}
		Ok(())
	}
}

impl Default for HllPrecision {
	fn default() -> Self {
		Self::DEFAULT
	}
}

impl From<HllPrecision> for u8 {
	fn from(value: HllPrecision) -> Self {
		value.get()
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct SmallSetValueCap(u32);

impl SmallSetValueCap {
	pub const DEFAULT: Self = Self(COLUMN_STATS_SMALL_SET_DEFAULT_MAX_DISTINCT_VALUES);

	pub fn new(max_distinct_values: u32) -> std::io::Result<Self> {
		let value = Self(max_distinct_values);
		value.validate()?;
		Ok(value)
	}

	pub const fn get(self) -> u32 {
		self.0
	}

	fn validate(self) -> std::io::Result<()> {
		if self.0 == 0 || self.0 > COLUMN_STATS_SMALL_SET_MAX_DISTINCT_VALUES {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"small-set max_distinct_values must be in 1..={}",
					COLUMN_STATS_SMALL_SET_MAX_DISTINCT_VALUES
				),
			));
		}
		Ok(())
	}
}

impl Default for SmallSetValueCap {
	fn default() -> Self {
		Self::DEFAULT
	}
}

impl From<SmallSetValueCap> for u32 {
	fn from(value: SmallSetValueCap) -> Self {
		value.get()
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct SmallSetByteCap(u32);

impl SmallSetByteCap {
	pub const DEFAULT: Self = Self(COLUMN_STATS_SMALL_SET_DEFAULT_MAX_BYTES);

	pub fn new(max_bytes: u32) -> std::io::Result<Self> {
		let value = Self(max_bytes);
		value.validate()?;
		Ok(value)
	}

	pub const fn get(self) -> u32 {
		self.0
	}

	fn validate(self) -> std::io::Result<()> {
		if self.0 == 0 || self.0 > COLUMN_STATS_SMALL_SET_MAX_BYTES {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"small-set max_bytes must be in 1..={}",
					COLUMN_STATS_SMALL_SET_MAX_BYTES
				),
			));
		}
		Ok(())
	}
}

impl Default for SmallSetByteCap {
	fn default() -> Self {
		Self::DEFAULT
	}
}

impl From<SmallSetByteCap> for u32 {
	fn from(value: SmallSetByteCap) -> Self {
		value.get()
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionFunction {
	RandomHash,
	ZOrder,
	Hilbert,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaEvolutionPolicy {
	AdditiveOnly,
}

pub fn encode_arrow_schema_ipc(schema: &Schema) -> std::io::Result<Vec<u8>> {
	let mut bytes = Vec::new();
	{
		let mut writer = StreamWriter::try_new(&mut bytes, schema).map_err(|err| {
			Error::new(
				ErrorKind::InvalidData,
				format!("arrow schema stream init: {err}"),
			)
		})?;
		writer.finish().map_err(|err| {
			Error::new(
				ErrorKind::InvalidData,
				format!("arrow schema stream finish: {err}"),
			)
		})?;
	}
	Ok(bytes)
}

pub fn decode_arrow_schema_ipc(bytes: &[u8]) -> std::io::Result<Schema> {
	crate::storage::ipc::validate_ipc_stream_envelope(bytes)?;
	let reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(|err| {
		Error::new(
			ErrorKind::InvalidData,
			format!("arrow schema stream open: {err}"),
		)
	})?;
	Ok(reader.schema().as_ref().clone())
}

pub(crate) const TABLE_DESCRIPTOR_NAME_BYTES: usize = 128;

pub(crate) fn validate_descriptor_name(label: &str, value: &str) -> std::io::Result<()> {
	if value.is_empty() || value.len() > 128 {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!("{label} length is out of bounds"),
		));
	}
	if !value
		.bytes()
		.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
	{
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!("{label} contains unsupported characters"),
		));
	}
	Ok(())
}

pub(crate) fn encode_descriptor_wire_name(
	label: &str,
	value: &str,
) -> std::io::Result<[u8; TABLE_DESCRIPTOR_NAME_BYTES]> {
	validate_descriptor_name(label, value)?;
	let mut raw = [0u8; TABLE_DESCRIPTOR_NAME_BYTES];
	raw[..value.len()].copy_from_slice(value.as_bytes());
	Ok(raw)
}

pub(crate) fn decode_descriptor_wire_name(
	label: &str,
	raw: &[u8; TABLE_DESCRIPTOR_NAME_BYTES],
) -> std::io::Result<String> {
	let end = raw
		.iter()
		.rposition(|byte| *byte != 0)
		.map_or(0, |idx| idx + 1);
	let value = std::str::from_utf8(&raw[..end]).map_err(|err| {
		Error::new(
			ErrorKind::InvalidData,
			format!("{label} is not valid UTF-8: {err}"),
		)
	})?;
	validate_descriptor_name(label, value)?;
	Ok(value.to_string())
}

fn validate_row_identity_policy(
	schema: &Schema,
	policy: &RowIdentityPolicy,
	record_layout_policy: &RecordLayoutPolicy,
) -> std::io::Result<()> {
	validate_no_storage_synthetic_user_columns(schema)?;
	match policy {
		RowIdentityPolicy::PrimaryKey(descriptor) => validate_primary_key(schema, descriptor),
		RowIdentityPolicy::AppendOnly => validate_append_only(schema, record_layout_policy),
		RowIdentityPolicy::AppendOnlyContentHash => {
			validate_content_hash(schema, record_layout_policy)
		}
	}
}

/// ADR 045 §5 — every multi-row table (PK + AppendOnly) stamps the
/// storage-only synthetic columns; the user must not declare a
/// column with one of these reserved names regardless of identity
/// policy.
fn validate_no_storage_synthetic_user_columns(schema: &Schema) -> std::io::Result<()> {
	for field in schema.fields() {
		match field.name().as_str() {
			STORAGE_ROW_HLC_COLUMN
			| STORAGE_ROW_KEY_ID_COLUMN
			| STORAGE_ROW_ROUTING_LOCALITY_COLUMN
			| STORAGE_ROW_TABLE_OBJECT_ID_COLUMN
			| STORAGE_ROW_TOMBSTONE_COLUMN
			| STORAGE_ROW_PARTITION_COLUMN => {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"table user schema must not declare storage-only synthetic column {:?}",
						field.name()
					),
				));
			}
			_ => {}
		}
	}
	Ok(())
}

/// ADR 045 §4a — AppendOnly locality compatibility.
///
/// V1 supports `LocalityPolicy::TableSpreadProjection` only for
/// AppendOnly tables. `IdentityProjection` cannot be made
/// retry-stable while identity is `commit_hlc`-derived, and
/// `ColumnProjection`'s retry-stable routing semantics under
/// HLC-derived identity are out of scope for V1.
fn validate_append_only_locality_compatibility(
	row_identity_policy: &RowIdentityPolicy,
	locality_policy: &LocalityPolicy,
) -> std::io::Result<()> {
	match row_identity_policy {
		RowIdentityPolicy::AppendOnly => match locality_policy {
			LocalityPolicy::TableSpreadProjection(_) => Ok(()),
			LocalityPolicy::IdentityProjection => Err(Error::new(
				ErrorKind::InvalidData,
				"append-only tables require LocalityPolicy::TableSpreadProjection: \
				 IdentityProjection cannot produce retry-stable routing under \
				 HLC-derived append-only identity (ADR 045 §4a)",
			)),
			LocalityPolicy::ColumnProjection(_) => Err(Error::new(
				ErrorKind::InvalidData,
				"append-only tables require LocalityPolicy::TableSpreadProjection: \
				 ColumnProjection retry-stable semantics under HLC-derived identity \
				 are deferred to a future ADR (ADR 045 §4a)",
			)),
		},
		RowIdentityPolicy::AppendOnlyContentHash => match locality_policy {
			LocalityPolicy::TableSpreadProjection(_) | LocalityPolicy::IdentityProjection => Ok(()),
			LocalityPolicy::ColumnProjection(_) => Err(Error::new(
				ErrorKind::InvalidData,
				"AppendOnlyContentHash rejects LocalityPolicy::ColumnProjection",
			)),
		},
		RowIdentityPolicy::PrimaryKey(_) => Ok(()),
	}
}

/// ADR 045 Phase 1 validator for `RowIdentityPolicy::AppendOnly`.
///
/// Hard-requires `RecordLayoutPolicy::MultiRow` (ADR 045 §2).
/// Synthetic-column rejection is shared with PK via
/// `validate_no_storage_synthetic_user_columns`.
fn validate_append_only(
	_schema: &Schema,
	record_layout_policy: &RecordLayoutPolicy,
) -> std::io::Result<()> {
	if !record_layout_policy.is_multi_row() {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"append-only tables require RecordLayoutPolicy::MultiRow",
		));
	}
	Ok(())
}

fn validate_content_hash(
	_schema: &Schema,
	record_layout_policy: &RecordLayoutPolicy,
) -> std::io::Result<()> {
	if !record_layout_policy.is_multi_row() {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"AppendOnlyContentHash tables require RecordLayoutPolicy::MultiRow",
		));
	}
	Ok(())
}

fn validate_primary_key(
	schema: &Schema,
	primary_key: &PrimaryKeyDescriptor,
) -> std::io::Result<()> {
	if primary_key.columns.len() != 1 {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"table schema V1 requires exactly one primary key column",
		));
	}
	let column = primary_key.columns[0].as_str();
	validate_descriptor_name("primary key column", column)?;
	let field = schema.field_with_name(column).map_err(|_| {
		Error::new(
			ErrorKind::InvalidData,
			format!("primary key column {column:?} is not present in Arrow schema"),
		)
	})?;
	if field.is_nullable() {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!("primary key column {column:?} must be non-nullable"),
		));
	}
	if !is_supported_primary_key_type(field.data_type()) {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"primary key column {column:?} uses unsupported V1 type {:?}",
				field.data_type()
			),
		));
	}
	Ok(())
}

fn validate_locality_policy(schema: &Schema, policy: &LocalityPolicy) -> std::io::Result<()> {
	match policy {
		LocalityPolicy::TableSpreadProjection(spread) => validate_table_spread(*spread),
		LocalityPolicy::IdentityProjection => Ok(()),
		LocalityPolicy::ColumnProjection(projection) => {
			validate_table_spread(TableSpreadLocalityDescriptor {
				spread_factor: projection.spread_factor,
				prefix_bits: projection.prefix_bits,
			})?;
			validate_column_projection(schema, projection)
		}
	}
}

pub(crate) fn validate_column_projection(
	schema: &Schema,
	projection: &ColumnLocalityDescriptor,
) -> std::io::Result<()> {
	match projection.projection {
		ProjectionFunction::RandomHash | ProjectionFunction::ZOrder => {}
		ProjectionFunction::Hilbert => {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: Hilbert column locality is reserved for a future ADR",
					PbcRejectCode::PBC_REJECT_PROJECTION_NOT_YET_SUPPORTED
				),
			));
		}
	}
	if projection.columns.is_empty() {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"{}: column locality projection requires at least one column",
				PbcRejectCode::PBC_REJECT_CLUSTERING_EMPTY
			),
		));
	}
	if projection.columns.len() > TABLE_CLUSTERING_MAX_COLUMNS {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"{}: column locality projection supports at most {TABLE_CLUSTERING_MAX_COLUMNS} columns",
				PbcRejectCode::PBC_REJECT_CLUSTERING_TOO_WIDE
			),
		));
	}

	let mut seen = BTreeSet::new();
	let mut width_sum = u16::from(projection.prefix_bits);
	for column in &projection.columns {
		validate_descriptor_name("locality column", &column.name)?;
		if !seen.insert(column.name.clone()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate locality column {:?}",
					PbcRejectCode::PBC_REJECT_CLUSTERING_DUPLICATE_COLUMN,
					column.name
				),
			));
		}
		if column.width_bits == 0 || column.width_bits > 64 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: locality column {:?} width_bits must be in 1..=64",
					PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_INVALID,
					column.name
				),
			));
		}
		width_sum = width_sum.saturating_add(u16::from(column.width_bits));
		if width_sum > 64 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: sum(width_bits) + prefix_bits exceeds 64",
					PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_OVERFLOW
				),
			));
		}
		let field = schema.field_with_name(&column.name).map_err(|_| {
			Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: locality column {:?} is not present in Arrow schema",
					PbcRejectCode::PBC_REJECT_CLUSTERING_COLUMN_UNKNOWN,
					column.name
				),
			)
		})?;
		if field.is_nullable() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: locality column {:?} must be non-nullable",
					PbcRejectCode::PBC_REJECT_CLUSTERING_NULLABLE,
					column.name
				),
			));
		}
		validate_clustering_type_and_width(field.data_type(), column)?;
	}
	Ok(())
}

fn validate_stats_policy(schema: &Schema, policy: &ColumnStatsPolicy) -> std::io::Result<()> {
	validate_bloom_stats_policy(schema, &policy.bloom_filters)?;
	validate_hll_stats_policy(schema, &policy.hll_distincts)?;
	validate_small_set_stats_policy(schema, &policy.small_sets)?;
	validate_heavy_hitter_stats_policy(schema, &policy.heavy_hitters)?;
	validate_range_distribution_stats_policy(schema, &policy.range_distributions)?;
	validate_column_group_top_k_stats_policy(schema, &policy.column_group_top_k)?;
	validate_column_group_ndv_stats_policy(schema, &policy.column_group_ndv)?;
	validate_stats_policy_budget(schema, policy)?;
	Ok(())
}

pub const fn max_column_stats_block_ciphertext_bytes_for_slab_payload(
	slab_payload_bytes: u64,
) -> u64 {
	slab_payload_bytes / COLUMN_STATS_CIPHERTEXT_BUDGET_DIVISOR
}

fn validate_stats_policy_budget(
	schema: &Schema,
	policy: &ColumnStatsPolicy,
) -> std::io::Result<()> {
	let budget = max_column_stats_block_ciphertext_bytes_for_slab_payload(
		COLUMN_STATS_DESCRIPTOR_SLAB_PAYLOAD_BYTES,
	);
	let estimated =
		estimate_stats_policy_csb_ciphertext_bytes(schema, policy, TABLE_WRITE_MAX_ROWS as u64)?;
	if estimated > budget {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"{}: estimated CSB ciphertext size {estimated} exceeds descriptor budget {budget}",
				PbcRejectCode::PBC_REJECT_STATS_BUDGET_EXCEEDED
			),
		));
	}
	Ok(())
}

fn estimate_stats_policy_csb_ciphertext_bytes(
	schema: &Schema,
	policy: &ColumnStatsPolicy,
	row_capacity: u64,
) -> std::io::Result<u64> {
	let column_count = u64::try_from(schema.fields().len()).map_err(|_| {
		Error::new(
			ErrorKind::InvalidData,
			"stats schema field count exceeds u64::MAX",
		)
	})?;
	let mut bytes = COLUMN_STATS_CSB_AEAD_TAG_BYTES
		.checked_add(COLUMN_STATS_CSB_HEADER_BYTES)
		.and_then(|bytes| {
			bytes.checked_add(column_count.checked_mul(COLUMN_STATS_CSB_COLUMN_HEADER_BYTES)?)
		})
		.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;

	for field in schema.fields() {
		bytes = bytes
			.checked_add(estimated_always_on_column_stats_payload_bytes(
				field.data_type(),
			))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	for spec in &policy.bloom_filters {
		let bit_count = row_capacity
			.checked_mul(u64::from(spec.bits_per_row.get()))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats bloom estimate overflow"))?;
		let bloom_bytes = 4_u64
			.checked_add(bit_count.div_ceil(8))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats bloom estimate overflow"))?;
		bytes = bytes
			.checked_add(bloom_bytes)
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	for spec in &policy.hll_distincts {
		let registers = 1_u64
			.checked_shl(u32::from(spec.precision.get()))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats HLL estimate overflow"))?;
		bytes = bytes
			.checked_add(1_u64 + registers)
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	for spec in &policy.small_sets {
		bytes = bytes
			.checked_add(u64::from(spec.max_bytes.get()))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	for spec in &policy.heavy_hitters {
		bytes = bytes
			.checked_add(u64::from(spec.max_bytes))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	for spec in &policy.column_group_top_k {
		bytes = bytes
			.checked_add(u64::from(spec.max_bytes))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	for spec in &policy.column_group_ndv {
		let registers = 1_u64
			.checked_shl(u32::from(spec.precision.get()))
			.ok_or_else(|| {
				Error::new(ErrorKind::InvalidData, "stats group NDV estimate overflow")
			})?;
		let hll_bytes = 1_u64.checked_add(registers).ok_or_else(|| {
			Error::new(ErrorKind::InvalidData, "stats group NDV estimate overflow")
		})?;
		bytes = bytes
			.checked_add(u64::from(spec.exact_max_bytes.get()))
			.and_then(|bytes| bytes.checked_add(hll_bytes))
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	for spec in &policy.range_distributions {
		let field = schema.field_with_name(&spec.column_name).map_err(|_| {
			Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: range-distribution stats column {:?} is not present in Arrow schema",
					PbcRejectCode::PBC_REJECT_STATS_COLUMN_UNKNOWN,
					spec.column_name
				),
			)
		})?;
		let value_bytes = estimated_range_distribution_value_bytes(field.data_type())
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
		let retained = u64::from(spec.k.get());
		let per_value_bytes = 4_u64
			.checked_add(value_bytes)
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
		let retained_bytes = retained
			.checked_mul(per_value_bytes)
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
		let sketch_bytes = 20_u64
			.checked_add(retained_bytes)
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
		bytes = bytes
			.checked_add(sketch_bytes)
			.ok_or_else(|| Error::new(ErrorKind::InvalidData, "stats budget estimate overflow"))?;
	}
	Ok(bytes)
}

fn estimated_always_on_column_stats_payload_bytes(data_type: &DataType) -> u64 {
	let Some(value_bytes) = estimated_canonical_stats_value_bytes(data_type) else {
		return 16;
	};
	2 * (4 + value_bytes) + 16
}

fn estimated_canonical_stats_value_bytes(data_type: &DataType) -> Option<u64> {
	match data_type {
		DataType::Int8 | DataType::UInt8 | DataType::Boolean => Some(1),
		DataType::Int16 | DataType::UInt16 => Some(2),
		DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => Some(4),
		DataType::Int64 | DataType::UInt64 | DataType::Timestamp(_, _) | DataType::Date64 => {
			Some(8)
		}
		DataType::Float64 => Some(8),
		DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
			Some(COLUMN_STATS_DEFAULT_STRING_PREFIX_BYTES)
		}
		_ => None,
	}
}

fn validate_bloom_stats_policy(schema: &Schema, specs: &[ColumnBloomSpec]) -> std::io::Result<()> {
	let mut seen = BTreeSet::new();
	for spec in specs {
		validate_descriptor_name("stats bloom column", &spec.column_name)?;
		if !seen.insert(spec.column_name.clone()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate bloom-filter stats column {:?}",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
					spec.column_name
				),
			));
		}
		if let Err(err) = spec.bits_per_row.validate() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: bloom bits_per_row for {:?} is invalid: {}",
					PbcRejectCode::PBC_REJECT_STATS_BITS_INVALID,
					spec.column_name,
					err
				),
			));
		}
		validate_stats_policy_column_type(schema, &spec.column_name, "bloom-filter")?;
	}
	Ok(())
}

fn validate_hll_stats_policy(schema: &Schema, specs: &[ColumnHllSpec]) -> std::io::Result<()> {
	let mut seen = BTreeSet::new();
	for spec in specs {
		validate_descriptor_name("stats HLL column", &spec.column_name)?;
		if !seen.insert(spec.column_name.clone()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate HLL stats column {:?}",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
					spec.column_name
				),
			));
		}
		if let Err(err) = spec.precision.validate() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: HLL precision for {:?} is invalid: {}",
					PbcRejectCode::PBC_REJECT_STATS_PRECISION_INVALID,
					spec.column_name,
					err
				),
			));
		}
		validate_stats_policy_column_type(schema, &spec.column_name, "HLL")?;
	}
	Ok(())
}

fn validate_small_set_stats_policy(
	schema: &Schema,
	specs: &[ColumnSmallSetSpec],
) -> std::io::Result<()> {
	let mut seen = BTreeSet::new();
	for spec in specs {
		validate_descriptor_name("stats small-set column", &spec.column_name)?;
		if !seen.insert(spec.column_name.clone()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate small-set stats column {:?}",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
					spec.column_name
				),
			));
		}
		if let Err(err) = spec
			.max_distinct_values
			.validate()
			.and_then(|()| spec.max_bytes.validate())
		{
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: small-set stats limits for {:?} are invalid: {}",
					PbcRejectCode::PBC_REJECT_STATS_SMALLSET_INVALID,
					spec.column_name,
					err
				),
			));
		}
		validate_stats_policy_column_type(schema, &spec.column_name, "small-set")?;
	}
	Ok(())
}

fn validate_heavy_hitter_stats_policy(
	schema: &Schema,
	specs: &[ColumnHeavyHitterSpec],
) -> std::io::Result<()> {
	let mut seen = BTreeSet::new();
	for spec in specs {
		validate_descriptor_name("stats heavy-hitter column", &spec.column_name)?;
		if !seen.insert(spec.column_name.clone()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate heavy-hitter stats column {:?}",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
					spec.column_name
				),
			));
		}
		if let Err(err) = validate_heavy_hitter_caps(spec.max_entries, spec.max_bytes) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: heavy-hitter stats limits for {:?} are invalid: {}",
					PbcRejectCode::PBC_REJECT_STATS_HEAVY_HITTER_INVALID,
					spec.column_name,
					err
				),
			));
		}
		let field = validate_stats_policy_column_type(schema, &spec.column_name, "heavy-hitter")?;
		if !is_supported_heavy_hitter_stats_type(field.data_type()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: heavy-hitter stats column {:?} uses unsupported V1 type {:?}",
					PbcRejectCode::PBC_REJECT_STATS_UNSUPPORTED_TYPE,
					spec.column_name,
					field.data_type()
				),
			));
		}
	}
	Ok(())
}

fn validate_column_group_top_k_stats_policy(
	schema: &Schema,
	specs: &[ColumnGroupTopKSpec],
) -> std::io::Result<()> {
	let mut seen_groups = BTreeSet::new();
	let mut seen_anchors = BTreeSet::new();
	for spec in specs {
		if spec.column_names.len() < 2 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: column-group top-k stats must name at least two columns",
					PbcRejectCode::PBC_REJECT_STATS_HEAVY_HITTER_INVALID
				),
			));
		}
		if let Err(err) = validate_heavy_hitter_caps(spec.max_entries, spec.max_bytes) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: column-group top-k stats limits for {:?} are invalid: {}",
					PbcRejectCode::PBC_REJECT_STATS_HEAVY_HITTER_INVALID,
					spec.column_names,
					err
				),
			));
		}

		let mut group_names = BTreeSet::new();
		let mut group_key = Vec::with_capacity(spec.column_names.len());
		let mut anchor = usize::MAX;
		for column_name in &spec.column_names {
			validate_descriptor_name("stats column-group top-k column", column_name)?;
			if !group_names.insert(column_name.clone()) {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: duplicate column-group top-k stats column {:?}",
						PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
						column_name
					),
				));
			}
			let (ordinal, field) = schema
				.fields()
				.iter()
				.enumerate()
				.find(|(_, field)| field.name() == column_name)
				.ok_or_else(|| {
					Error::new(
						ErrorKind::InvalidData,
						format!(
							"{}: column-group top-k stats column {:?} is not present in Arrow schema",
							PbcRejectCode::PBC_REJECT_STATS_COLUMN_UNKNOWN,
							column_name
						),
					)
				})?;
			if !is_supported_heavy_hitter_stats_type(field.data_type()) {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: column-group top-k stats column {:?} uses unsupported V1 type {:?}",
						PbcRejectCode::PBC_REJECT_STATS_UNSUPPORTED_TYPE,
						column_name,
						field.data_type()
					),
				));
			}
			anchor = anchor.min(ordinal);
			group_key.push(ordinal);
		}
		group_key.sort_unstable();
		if !seen_groups.insert(group_key) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate column-group top-k stats group {:?}",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
					spec.column_names
				),
			));
		}
		if !seen_anchors.insert(anchor) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: column-group top-k stats groups must not share CSB anchor column",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN
				),
			));
		}
	}
	Ok(())
}

fn validate_column_group_ndv_stats_policy(
	schema: &Schema,
	specs: &[ColumnGroupNdvSpec],
) -> std::io::Result<()> {
	let mut seen_groups = BTreeSet::new();
	let mut seen_anchors = BTreeSet::new();
	for spec in specs {
		if spec.column_names.len() < 2 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: column-group NDV stats must name at least two columns",
					PbcRejectCode::PBC_REJECT_STATS_SMALLSET_INVALID
				),
			));
		}
		if let Err(err) = spec.precision.validate() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: column-group NDV precision for {:?} is invalid: {}",
					PbcRejectCode::PBC_REJECT_STATS_PRECISION_INVALID,
					spec.column_names,
					err
				),
			));
		}
		if let Err(err) = spec
			.exact_max_distinct_values
			.validate()
			.and_then(|()| spec.exact_max_bytes.validate())
		{
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: column-group NDV exact-set limits for {:?} are invalid: {}",
					PbcRejectCode::PBC_REJECT_STATS_SMALLSET_INVALID,
					spec.column_names,
					err
				),
			));
		}

		let mut group_names = BTreeSet::new();
		let mut group_key = Vec::with_capacity(spec.column_names.len());
		let mut anchor = usize::MAX;
		for column_name in &spec.column_names {
			validate_descriptor_name("stats column-group NDV column", column_name)?;
			if !group_names.insert(column_name.clone()) {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: duplicate column-group NDV stats column {:?}",
						PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
						column_name
					),
				));
			}
			let (ordinal, field) = schema
				.fields()
				.iter()
				.enumerate()
				.find(|(_, field)| field.name() == column_name)
				.ok_or_else(|| {
					Error::new(
						ErrorKind::InvalidData,
						format!(
							"{}: column-group NDV stats column {:?} is not present in Arrow schema",
							PbcRejectCode::PBC_REJECT_STATS_COLUMN_UNKNOWN,
							column_name
						),
					)
				})?;
			if !is_supported_heavy_hitter_stats_type(field.data_type()) {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: column-group NDV stats column {:?} uses unsupported V1 type {:?}",
						PbcRejectCode::PBC_REJECT_STATS_UNSUPPORTED_TYPE,
						column_name,
						field.data_type()
					),
				));
			}
			anchor = anchor.min(ordinal);
			group_key.push(ordinal);
		}
		group_key.sort_unstable();
		if !seen_groups.insert(group_key) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate column-group NDV stats group {:?}",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
					spec.column_names
				),
			));
		}
		if !seen_anchors.insert(anchor) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: column-group NDV stats groups must not share CSB anchor column",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN
				),
			));
		}
	}
	Ok(())
}

fn validate_range_distribution_stats_policy(
	schema: &Schema,
	specs: &[ColumnRangeDistributionSpec],
) -> std::io::Result<()> {
	let mut seen = BTreeSet::new();
	for spec in specs {
		validate_descriptor_name("stats range-distribution column", &spec.column_name)?;
		if !seen.insert(spec.column_name.clone()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: duplicate range-distribution stats column {:?}",
					PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
					spec.column_name
				),
			));
		}
		if let Err(err) = validate_kll_k(spec.k.get()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: range-distribution KLL k for {:?} is invalid: {:?}",
					PbcRejectCode::PBC_REJECT_STATS_KLL_K_INVALID,
					spec.column_name,
					err
				),
			));
		}
		let field = schema.field_with_name(&spec.column_name).map_err(|_| {
			Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: range-distribution stats column {:?} is not present in Arrow schema",
					PbcRejectCode::PBC_REJECT_STATS_COLUMN_UNKNOWN,
					spec.column_name
				),
			)
		})?;
		if !is_supported_range_distribution_stats_type(field.data_type()) {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"{}: range-distribution stats column {:?} uses unsupported V1 type {:?}",
					PbcRejectCode::PBC_REJECT_STATS_UNSUPPORTED_TYPE,
					spec.column_name,
					field.data_type()
				),
			));
		}
	}
	Ok(())
}

fn validate_heavy_hitter_caps(max_entries: u16, max_bytes: u32) -> std::io::Result<()> {
	if max_entries == 0 || max_entries > COLUMN_STATS_HEAVY_HITTER_MAX_ENTRIES {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"heavy-hitter max_entries must be in 1..={}",
				COLUMN_STATS_HEAVY_HITTER_MAX_ENTRIES
			),
		));
	}
	if max_bytes < 5 || max_bytes > COLUMN_STATS_HEAVY_HITTER_MAX_BYTES {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"heavy-hitter max_bytes must be in 5..={}",
				COLUMN_STATS_HEAVY_HITTER_MAX_BYTES
			),
		));
	}
	Ok(())
}

fn validate_stats_policy_column_type<'a>(
	schema: &'a Schema,
	column_name: &str,
	stat_kind: &str,
) -> std::io::Result<&'a Field> {
	let field = schema.field_with_name(column_name).map_err(|_| {
		Error::new(
			ErrorKind::InvalidData,
			format!(
				"{}: {stat_kind} stats column {column_name:?} is not present in Arrow schema",
				PbcRejectCode::PBC_REJECT_STATS_COLUMN_UNKNOWN
			),
		)
	})?;
	if !is_supported_column_stats_type(field.data_type()) {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"{}: {stat_kind} stats column {column_name:?} uses unsupported V1 type {:?}",
				PbcRejectCode::PBC_REJECT_STATS_UNSUPPORTED_TYPE,
				field.data_type()
			),
		));
	}
	Ok(field)
}

pub fn is_supported_column_stats_type(data_type: &DataType) -> bool {
	matches!(
		data_type,
		DataType::Int8
			| DataType::Int16
			| DataType::Int32
			| DataType::Int64
			| DataType::UInt8
			| DataType::UInt16
			| DataType::UInt32
			| DataType::UInt64
			| DataType::Boolean
			| DataType::Timestamp(_, _)
			| DataType::Date32
			| DataType::Date64
			| DataType::Utf8
			| DataType::LargeUtf8
			| DataType::Binary
			| DataType::LargeBinary
	)
}

pub fn is_supported_heavy_hitter_stats_type(data_type: &DataType) -> bool {
	matches!(
		data_type,
		DataType::Boolean
			| DataType::Int32
			| DataType::Int64
			| DataType::Date32
			| DataType::Timestamp(TimeUnit::Millisecond, _)
			| DataType::Timestamp(TimeUnit::Microsecond, _)
			| DataType::Timestamp(TimeUnit::Nanosecond, _)
			| DataType::Float32
			| DataType::Float64
			| DataType::Utf8
	)
}

pub fn is_supported_range_distribution_stats_type(data_type: &DataType) -> bool {
	matches!(
		data_type,
		DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64
	)
}

fn estimated_range_distribution_value_bytes(data_type: &DataType) -> Option<u64> {
	match data_type {
		DataType::Int32 | DataType::Float32 => Some(4),
		DataType::Int64 | DataType::Float64 => Some(8),
		_ => None,
	}
}

fn validate_clustering_type_and_width(
	data_type: &DataType,
	column: &ClusteringColumnSpec,
) -> std::io::Result<()> {
	match data_type {
		DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => {
			let Some(prefix_bytes) = column.string_prefix_bytes else {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: locality column {:?} requires string_prefix_bytes",
						PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_INVALID,
						column.name
					),
				));
			};
			if prefix_bytes == 0
				|| prefix_bytes > 8
				|| prefix_bytes.saturating_mul(8) != column.width_bits
			{
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: locality column {:?} string_prefix_bytes must match width_bits",
						PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_INVALID,
						column.name
					),
				));
			}
			Ok(())
		}
		DataType::Int8
		| DataType::Int16
		| DataType::Int32
		| DataType::Int64
		| DataType::UInt8
		| DataType::UInt16
		| DataType::UInt32
		| DataType::UInt64
		| DataType::Timestamp(TimeUnit::Millisecond, _) => {
			let natural_bits = match data_type {
				DataType::Int8 | DataType::UInt8 => 8,
				DataType::Int16 | DataType::UInt16 => 16,
				DataType::Int32 | DataType::UInt32 => 32,
				DataType::Int64
				| DataType::UInt64
				| DataType::Timestamp(TimeUnit::Millisecond, _) => 64,
				_ => unreachable!("numeric locality type match drifted"),
			};
			if column.width_bits > natural_bits {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: locality column {:?} width_bits exceeds natural type width",
						PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_INVALID,
						column.name
					),
				));
			}
			if column.string_prefix_bytes.is_some() {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!(
						"{}: numeric locality column {:?} cannot declare string_prefix_bytes",
						PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_INVALID,
						column.name
					),
				));
			}
			Ok(())
		}
		other => Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"{}: locality column {:?} uses unsupported V1 type {other:?}",
				PbcRejectCode::PBC_REJECT_CLUSTERING_TYPE_UNSUPPORTED,
				column.name
			),
		)),
	}
}

pub(crate) fn validate_table_spread(spread: TableSpreadLocalityDescriptor) -> std::io::Result<()> {
	if spread.spread_factor == 0 || spread.spread_factor > TABLE_SPREAD_MAX_FACTOR {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"table spread_factor must be in 1..={TABLE_SPREAD_MAX_FACTOR}, got {}",
				spread.spread_factor
			),
		));
	}
	if spread.prefix_bits == 0 || spread.prefix_bits >= 64 {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"table spread prefix_bits must be in 1..=63, got {}",
				spread.prefix_bits
			),
		));
	}
	Ok(())
}

fn is_supported_primary_key_type(data_type: &DataType) -> bool {
	matches!(
		data_type,
		DataType::Int8
			| DataType::Int16
			| DataType::Int32
			| DataType::Int64
			| DataType::UInt8
			| DataType::UInt16
			| DataType::UInt32
			| DataType::UInt64
			| DataType::Utf8
			| DataType::LargeUtf8
			| DataType::Binary
			| DataType::LargeBinary
			| DataType::Timestamp(TimeUnit::Millisecond, _)
	)
}

#[cfg(test)]
mod tests {
	use super::*;

	fn descriptor_for_generation(schema: &Schema, schema_generation: u64) -> TableSchemaDescriptor {
		TableSchemaDescriptor::new(
			TableObjectId::new([7; 16]),
			schema_generation,
			"analytics",
			"events",
			schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.unwrap()
	}

	fn descriptor_for(schema: &Schema) -> TableSchemaDescriptor {
		descriptor_for_generation(schema, 1)
	}

	fn descriptor_with_stats(
		schema: &Schema,
		stats_policy: ColumnStatsPolicy,
	) -> std::io::Result<TableSchemaDescriptor> {
		let mut descriptor = descriptor_for(schema);
		descriptor.stats_policy = stats_policy;
		descriptor.refresh_descriptor_fingerprints()?;
		descriptor.validate()?;
		Ok(descriptor)
	}

	#[test]
	fn stats_policy_validation_uses_stable_reject_codes() {
		let schema = Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("score", DataType::Float64, true),
		]);

		let duplicate = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				bloom_filters: vec![ColumnBloomSpec::new("id"), ColumnBloomSpec::new("id")],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			duplicate
				.to_string()
				.contains("PBC_REJECT_STATS_DUPLICATE_COLUMN")
		);

		let unknown = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				hll_distincts: vec![ColumnHllSpec::new("missing")],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			unknown
				.to_string()
				.contains("PBC_REJECT_STATS_COLUMN_UNKNOWN")
		);

		let unsupported = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				small_sets: vec![ColumnSmallSetSpec::new("score")],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			unsupported
				.to_string()
				.contains("PBC_REJECT_STATS_UNSUPPORTED_TYPE")
		);

		let invalid_bits = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				bloom_filters: vec![ColumnBloomSpec {
					column_name: "id".into(),
					bits_per_row: BloomBitsPerRow(0),
				}],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			invalid_bits
				.to_string()
				.contains("PBC_REJECT_STATS_BITS_INVALID")
		);

		let invalid_precision = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				hll_distincts: vec![ColumnHllSpec {
					column_name: "id".into(),
					precision: HllPrecision(COLUMN_STATS_HLL_MIN_PRECISION - 1),
				}],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			invalid_precision
				.to_string()
				.contains("PBC_REJECT_STATS_PRECISION_INVALID")
		);

		let invalid_small_set = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				small_sets: vec![ColumnSmallSetSpec {
					column_name: "id".into(),
					max_distinct_values: SmallSetValueCap(0),
					max_bytes: SmallSetByteCap::DEFAULT,
				}],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			invalid_small_set
				.to_string()
				.contains("PBC_REJECT_STATS_SMALLSET_INVALID")
		);

		let invalid_heavy_hitter = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				heavy_hitters: vec![ColumnHeavyHitterSpec {
					column_name: "id".into(),
					max_entries: 0,
					max_bytes: COLUMN_STATS_HEAVY_HITTER_DEFAULT_MAX_BYTES,
				}],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			invalid_heavy_hitter
				.to_string()
				.contains("PBC_REJECT_STATS_HEAVY_HITTER_INVALID")
		);

		let invalid_group_top_k = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				column_group_top_k: vec![ColumnGroupTopKSpec::new(vec!["id".to_string()])],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			invalid_group_top_k
				.to_string()
				.contains("PBC_REJECT_STATS_HEAVY_HITTER_INVALID")
		);

		let duplicate_group_top_k_column = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				column_group_top_k: vec![ColumnGroupTopKSpec::new(vec![
					"id".to_string(),
					"id".to_string(),
				])],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			duplicate_group_top_k_column
				.to_string()
				.contains("PBC_REJECT_STATS_DUPLICATE_COLUMN")
		);

		let budget = descriptor_with_stats(
			&schema,
			ColumnStatsPolicy {
				bloom_filters: vec![ColumnBloomSpec {
					column_name: "id".into(),
					bits_per_row: BloomBitsPerRow::new(COLUMN_STATS_BLOOM_MAX_BITS_PER_ROW)
						.unwrap(),
				}],
				..ColumnStatsPolicy::default()
			},
		)
		.unwrap_err();
		assert!(
			budget
				.to_string()
				.contains("PBC_REJECT_STATS_BUDGET_EXCEEDED")
		);
	}
}
