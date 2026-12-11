use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::distributed::budget::ByteCount;
use crate::distributed::task_telemetry::RowCount;
use crate::error::CatalogError;
use crate::ir::{
	ColumnOrdinal, CreateTableRowIdentity, LogicalTypeRegistry, LogicalTypeResolver,
	LogicalTypeSpec, ScalarLiteralKey, TableId, decode_column_logical_type_with_resolver,
};
use crate::storage::TenantId;
use nilket_primitives::schema::{
	LocalityPolicy, MultiRowLayoutDescriptor, NdvFact as StorageNdvFact,
	PhysicalDescriptorFingerprint, PrimaryKeyDescriptor, RecordLayoutPolicy, RowIdentityPolicy,
	SchemaEvolutionPolicy, TableObjectId, TableOptimizerFacts as StorageTableOptimizerFacts,
	TableSchemaDescriptor, TenantId as WendelonTenantId,
};
use wendelon_client::{
	CtasExpectedBinding, CtasIntentFingerprint, CtasOperationId, CtasSagaEntry, CtasSagaMutation,
	CtasSagaPhase, CtasTerminalCause,
};

pub use crate::wendelon_catalog::{
	DescriptorSyncMetricSnapshot, DescriptorSyncMetrics, FinalizedDropCompletion,
	PD_CTAS_RENEW_EVERY, WendelonCatalog, WendelonDescriptorRegistry,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TableRef {
	pub schema: Option<String>,
	pub table: String,
}

impl TableRef {
	pub fn new(table: impl Into<String>) -> Self {
		Self {
			schema: None,
			table: table.into(),
		}
	}

	pub fn with_schema(schema: impl Into<String>, table: impl Into<String>) -> Self {
		Self {
			schema: Some(schema.into()),
			table: table.into(),
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableRowIdentity {
	AppendOnly,
	PrimaryKey {
		column: String,
		ordinal: ColumnOrdinal,
	},
	Unsupported,
}

impl TableRowIdentity {
	pub(crate) fn matches_create_identity(&self, row_identity: &CreateTableRowIdentity) -> bool {
		match (self, row_identity) {
			(Self::AppendOnly, CreateTableRowIdentity::AppendOnly) => true,
			(
				Self::PrimaryKey { column, .. },
				CreateTableRowIdentity::PrimaryKey {
					column: requested_column,
				},
			) => column == requested_column,
			_ => false,
		}
	}
}

/// Provenance strong enough to justify a semantic uniqueness rewrite.
///
/// Estimated cardinality remains in [`TableOptimizerFacts`] and cannot inhabit this type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UniqueKeyProofProvenance {
	EnforcedConstraint,
	VerifiedSnapshot,
}

/// An ordered, complete, non-null logical key with proof-grade provenance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UniqueKeyProof {
	columns: Vec<ColumnOrdinal>,
	provenance: UniqueKeyProofProvenance,
}

impl UniqueKeyProof {
	pub fn enforced_constraint(columns: Vec<ColumnOrdinal>) -> Option<Self> {
		Self::new(columns, UniqueKeyProofProvenance::EnforcedConstraint)
	}

	pub fn verified_snapshot(columns: Vec<ColumnOrdinal>) -> Option<Self> {
		Self::new(columns, UniqueKeyProofProvenance::VerifiedSnapshot)
	}

	fn new(columns: Vec<ColumnOrdinal>, provenance: UniqueKeyProofProvenance) -> Option<Self> {
		let mut seen = HashSet::new();
		if columns.is_empty() || columns.iter().any(|column| !seen.insert(*column)) {
			return None;
		}
		Some(Self {
			columns,
			provenance,
		})
	}

	pub fn columns(&self) -> &[ColumnOrdinal] {
		&self.columns
	}

	pub const fn provenance(&self) -> UniqueKeyProofProvenance {
		self.provenance
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DistinctCountFact {
	Exact(u64),
	Approx { estimate: u64, rel_err_ppm: u32 },
}

impl DistinctCountFact {
	pub const fn point_estimate(self) -> u64 {
		match self {
			Self::Exact(value) => value,
			Self::Approx { estimate, .. } => estimate,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DescriptorColumnNdvFact {
	pub column_ordinal: ColumnOrdinal,
	pub distinct_count: DistinctCountFact,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RangeFact {
	pub arrow_type_tag: u8,
	pub null_count: u64,
	pub non_null_count: u64,
	pub min: Option<Vec<u8>>,
	pub max: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DescriptorColumnRangeFact {
	pub column_ordinal: ColumnOrdinal,
	pub range: RangeFact,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RangeDistributionBucket {
	pub lower: Vec<u8>,
	pub upper: Vec<u8>,
	pub count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnRangeDistributionFact {
	pub arrow_type_tag: u8,
	pub non_null_count: u64,
	pub rank_error_ppm: u32,
	pub buckets: Vec<RangeDistributionBucket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DescriptorColumnRangeDistributionFact {
	pub column_ordinal: ColumnOrdinal,
	pub fact: ColumnRangeDistributionFact,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnHeavyHitterFact {
	pub entries: BTreeMap<ScalarLiteralKey, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnGroupTopKFact {
	pub arrow_type_tags: Vec<u8>,
	pub entries: BTreeMap<Vec<ScalarLiteralKey>, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DescriptorColumnHeavyHitterFact {
	pub column_ordinal: ColumnOrdinal,
	pub fact: ColumnHeavyHitterFact,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DescriptorColumnGroupTopKFact {
	pub column_ordinals: Vec<ColumnOrdinal>,
	pub fact: ColumnGroupTopKFact,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DescriptorColumnGroupNdvFact {
	pub column_ordinals: Vec<ColumnOrdinal>,
	pub distinct_count: DistinctCountFact,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableOptimizerFacts {
	pub byte_upper_bound: Option<ByteCount>,
	pub row_upper_bound: Option<RowCount>,
	pub column_ndv: BTreeMap<ColumnOrdinal, DistinctCountFact>,
	pub column_range: BTreeMap<ColumnOrdinal, RangeFact>,
	pub column_range_distributions: BTreeMap<ColumnOrdinal, ColumnRangeDistributionFact>,
	pub column_heavy_hitters: BTreeMap<ColumnOrdinal, ColumnHeavyHitterFact>,
	pub column_group_top_k: BTreeMap<Vec<ColumnOrdinal>, ColumnGroupTopKFact>,
	pub column_group_ndv: BTreeMap<Vec<ColumnOrdinal>, DistinctCountFact>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescriptorOptimizerFacts {
	pub schema_generation: u64,
	pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,
	pub manifest_epoch: u64,
	pub materialized_byte_upper_bound: Option<ByteCount>,
	pub row_upper_bound: Option<RowCount>,
	#[serde(default)]
	pub column_ndv: Vec<DescriptorColumnNdvFact>,
	#[serde(default)]
	pub column_range: Vec<DescriptorColumnRangeFact>,
	#[serde(default)]
	pub column_range_distributions: Vec<DescriptorColumnRangeDistributionFact>,
	#[serde(default)]
	pub column_heavy_hitters: Vec<DescriptorColumnHeavyHitterFact>,
	#[serde(default)]
	pub column_group_top_k: Vec<DescriptorColumnGroupTopKFact>,
	#[serde(default)]
	pub column_group_ndv: Vec<DescriptorColumnGroupNdvFact>,
}

impl DescriptorOptimizerFacts {
	pub fn for_descriptor(
		self,
		descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
	) -> TableOptimizerFacts {
		if self.schema_generation != descriptor.schema_generation
			|| self.physical_descriptor_fingerprint != descriptor.physical_descriptor_fingerprint
		{
			return TableOptimizerFacts::default();
		}

		let byte_upper_bound = match (
			self.materialized_byte_upper_bound,
			self.row_upper_bound.map(RowCount::get),
		) {
			(None, Some(0)) => Some(ByteCount::ZERO),
			(byte_upper_bound, _) => byte_upper_bound,
		};
		TableOptimizerFacts {
			byte_upper_bound,
			row_upper_bound: self.row_upper_bound,
			column_ndv: descriptor_column_ndv(self.column_ndv, descriptor),
			column_range: descriptor_column_range(self.column_range, descriptor),
			column_range_distributions: descriptor_column_range_distributions(
				self.column_range_distributions,
				descriptor,
			),
			column_heavy_hitters: descriptor_column_heavy_hitters(
				self.column_heavy_hitters,
				descriptor,
			),
			column_group_top_k: descriptor_column_group_top_k(self.column_group_top_k, descriptor),
			column_group_ndv: descriptor_column_group_ndv(self.column_group_ndv, descriptor),
		}
	}
}

pub(crate) fn descriptor_optimizer_facts_from_storage(
	facts: StorageTableOptimizerFacts,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> Option<DescriptorOptimizerFacts> {
	if facts.table_object_id != descriptor.table_object_id {
		return None;
	}
	if facts.schema_generation != descriptor.schema_generation
		|| facts.physical_descriptor_fingerprint != descriptor.physical_descriptor_fingerprint
	{
		return None;
	}
	let column_ndv = facts
		.column_ndv
		.into_iter()
		.map(|fact| DescriptorColumnNdvFact {
			column_ordinal: ColumnOrdinal(u32::from(fact.column_ordinal)),
			distinct_count: distinct_count_from_storage(fact.distinct),
		})
		.collect();
	let column_range = facts
		.column_range
		.into_iter()
		.map(|fact| DescriptorColumnRangeFact {
			column_ordinal: ColumnOrdinal(u32::from(fact.column_ordinal)),
			range: RangeFact {
				arrow_type_tag: fact.arrow_type_tag,
				null_count: fact.null_count,
				non_null_count: fact.non_null_count,
				min: fact.min,
				max: fact.max,
			},
		})
		.collect();
	let column_range_distributions = descriptor_column_range_distributions_from_storage(
		facts.column_range_distributions,
		descriptor,
	);
	let column_heavy_hitters = descriptor_column_heavy_hitters_from_storage(
		facts.column_heavy_hitters,
		facts.row_upper_bound,
		descriptor,
	);
	let column_group_top_k = descriptor_column_group_top_k_from_storage(
		facts.column_group_top_k,
		facts.row_upper_bound,
		descriptor,
	);
	let column_group_ndv =
		descriptor_column_group_ndv_from_storage(facts.column_group_ndv, descriptor);
	Some(DescriptorOptimizerFacts {
		schema_generation: facts.schema_generation,
		physical_descriptor_fingerprint: facts.physical_descriptor_fingerprint,
		manifest_epoch: facts.producer_epoch,
		materialized_byte_upper_bound: None,
		row_upper_bound: facts.row_upper_bound.map(RowCount::new),
		column_ndv,
		column_range,
		column_range_distributions,
		column_heavy_hitters,
		column_group_top_k,
		column_group_ndv,
	})
}

fn distinct_count_from_storage(distinct: StorageNdvFact) -> DistinctCountFact {
	match distinct {
		StorageNdvFact::Exact { count } => DistinctCountFact::Exact(count),
		StorageNdvFact::Approx {
			estimate,
			rel_err_ppm,
		} => DistinctCountFact::Approx {
			estimate,
			rel_err_ppm,
		},
	}
}

fn descriptor_column_range_distributions_from_storage(
	column_range_distributions: Vec<nilket_primitives::schema::ColumnRangeDistributionFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> Vec<DescriptorColumnRangeDistributionFact> {
	let Ok(schema) = descriptor.arrow_schema() else {
		return Vec::new();
	};
	column_range_distributions
		.into_iter()
		.filter_map(|fact| {
			let column_ordinal = ColumnOrdinal(u32::from(fact.column_ordinal));
			let field = schema.fields().get(column_ordinal.0 as usize)?;
			let fact = ColumnRangeDistributionFact {
				arrow_type_tag: fact.arrow_type_tag,
				non_null_count: fact.non_null_count,
				rank_error_ppm: fact.rank_error_ppm,
				buckets: fact
					.buckets
					.into_iter()
					.map(|bucket| RangeDistributionBucket {
						lower: bucket.lower,
						upper: bucket.upper,
						count: bucket.count,
					})
					.collect(),
			};
			if !range_distribution_tag_matches_data_type(fact.arrow_type_tag, field.data_type())
				|| !valid_range_distribution_fact(&fact)
			{
				return None;
			}
			Some(DescriptorColumnRangeDistributionFact {
				column_ordinal,
				fact,
			})
		})
		.collect()
}

fn descriptor_column_heavy_hitters_from_storage(
	column_heavy_hitters: Vec<nilket_primitives::schema::ColumnHeavyHitterFact>,
	row_upper_bound: Option<u64>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> Vec<DescriptorColumnHeavyHitterFact> {
	let column_count = descriptor
		.arrow_schema()
		.map(|schema| schema.fields().len())
		.unwrap_or(0);
	column_heavy_hitters
		.into_iter()
		.filter_map(|fact| {
			let column_ordinal = ColumnOrdinal(u32::from(fact.column_ordinal));
			if (column_ordinal.0 as usize) >= column_count {
				return None;
			}
			let mut entries = BTreeMap::new();
			let mut frequency_sum = 0_u64;
			for entry in fact.entries {
				if entry.frequency == 0 {
					return None;
				}
				let key =
					scalar_literal_key_from_storage_fact(fact.arrow_type_tag, &entry.value_key)?;
				if entries.insert(key, entry.frequency).is_some() {
					return None;
				}
				frequency_sum = frequency_sum.checked_add(entry.frequency)?;
			}
			if entries.is_empty() {
				return None;
			}
			if let Some(row_upper_bound) = row_upper_bound
				&& frequency_sum > row_upper_bound
			{
				return None;
			}
			Some(DescriptorColumnHeavyHitterFact {
				column_ordinal,
				fact: ColumnHeavyHitterFact { entries },
			})
		})
		.collect()
}

fn descriptor_column_group_top_k_from_storage(
	column_group_top_k: Vec<nilket_primitives::schema::ColumnGroupTopKFact>,
	row_upper_bound: Option<u64>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> Vec<DescriptorColumnGroupTopKFact> {
	let Ok(schema) = descriptor.arrow_schema() else {
		return Vec::new();
	};
	column_group_top_k
		.into_iter()
		.filter_map(|fact| {
			if fact.column_ordinals.len() < 2
				|| fact.column_ordinals.len() != fact.arrow_type_tags.len()
			{
				return None;
			}
			let mut seen_ordinals = HashSet::new();
			let mut column_ordinals = Vec::with_capacity(fact.column_ordinals.len());
			let mut field_types = Vec::with_capacity(fact.column_ordinals.len());
			for (ordinal, tag) in fact.column_ordinals.iter().zip(&fact.arrow_type_tags) {
				let column_ordinal = ColumnOrdinal(u32::from(*ordinal));
				if !seen_ordinals.insert(column_ordinal) {
					return None;
				}
				let field = schema.fields().get(column_ordinal.0 as usize)?;
				if !storage_fact_tag_matches_data_type(*tag, field.data_type()) {
					return None;
				}
				column_ordinals.push(column_ordinal);
				field_types.push(field.data_type().clone());
			}

			let mut entries = BTreeMap::new();
			let mut frequency_sum = 0_u64;
			for entry in fact.entries {
				if entry.frequency == 0 || entry.value_keys.len() != fact.arrow_type_tags.len() {
					return None;
				}
				let mut tuple_key = Vec::with_capacity(entry.value_keys.len());
				for (tag, value_key) in fact.arrow_type_tags.iter().zip(&entry.value_keys) {
					tuple_key.push(scalar_literal_key_from_storage_fact(*tag, value_key)?);
				}
				if tuple_key
					.iter()
					.zip(&field_types)
					.any(|(key, data_type)| !scalar_literal_key_matches_data_type(key, data_type))
				{
					return None;
				}
				if entries.insert(tuple_key, entry.frequency).is_some() {
					return None;
				}
				frequency_sum = frequency_sum.checked_add(entry.frequency)?;
			}
			if entries.is_empty() {
				return None;
			}
			if let Some(row_upper_bound) = row_upper_bound
				&& frequency_sum > row_upper_bound
			{
				return None;
			}
			Some(DescriptorColumnGroupTopKFact {
				column_ordinals,
				fact: ColumnGroupTopKFact {
					arrow_type_tags: fact.arrow_type_tags,
					entries,
				},
			})
		})
		.collect()
}

fn descriptor_column_group_ndv_from_storage(
	column_group_ndv: Vec<nilket_primitives::schema::ColumnGroupNdvFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> Vec<DescriptorColumnGroupNdvFact> {
	let Ok(schema) = descriptor.arrow_schema() else {
		return Vec::new();
	};
	column_group_ndv
		.into_iter()
		.filter_map(|fact| {
			if fact.column_ordinals.len() < 2 {
				return None;
			}
			let distinct_count = distinct_count_from_storage(fact.distinct);
			if distinct_count.point_estimate() == 0 {
				return None;
			}
			let mut seen_ordinals = HashSet::new();
			let mut column_ordinals = Vec::with_capacity(fact.column_ordinals.len());
			for ordinal in fact.column_ordinals {
				let column_ordinal = ColumnOrdinal(u32::from(ordinal));
				if !seen_ordinals.insert(column_ordinal) {
					return None;
				}
				schema.fields().get(column_ordinal.0 as usize)?;
				column_ordinals.push(column_ordinal);
			}
			Some(DescriptorColumnGroupNdvFact {
				column_ordinals,
				distinct_count,
			})
		})
		.collect()
}

fn scalar_literal_key_from_storage_fact(tag: u8, bytes: &[u8]) -> Option<ScalarLiteralKey> {
	match tag {
		nilket_primitives::schema::ARROW_STATS_TAG_BOOLEAN => match bytes {
			[0] => Some(ScalarLiteralKey::Boolean(false)),
			[1] => Some(ScalarLiteralKey::Boolean(true)),
			_ => None,
		},
		nilket_primitives::schema::ARROW_STATS_TAG_INT32 => {
			let value = nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)?;
			Some(ScalarLiteralKey::Int32(i32::try_from(value).ok()?))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_INT64 => Some(ScalarLiteralKey::Int64(
			nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)?,
		)),
		nilket_primitives::schema::ARROW_STATS_TAG_DATE32 => {
			let value = nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)?;
			Some(ScalarLiteralKey::Date32(i32::try_from(value).ok()?))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MILLISECOND => {
			Some(ScalarLiteralKey::Timestamp(
				TimeUnit::Millisecond,
				nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)?,
			))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MICROSECOND => {
			Some(ScalarLiteralKey::Timestamp(
				TimeUnit::Microsecond,
				nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)?,
			))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_NANOSECOND => {
			Some(ScalarLiteralKey::Timestamp(
				TimeUnit::Nanosecond,
				nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)?,
			))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_FLOAT32 => {
			let value = nilket_primitives::schema::decode_float32_optimizer_fact_scalar(bytes)?;
			if !value.is_finite() {
				return None;
			}
			let value = if value == 0.0 { 0.0 } else { value };
			Some(ScalarLiteralKey::Float32(value.to_bits()))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_FLOAT64 => {
			let value = nilket_primitives::schema::decode_float64_optimizer_fact_scalar(bytes)?;
			if !value.is_finite() {
				return None;
			}
			let value = if value == 0.0 { 0.0 } else { value };
			Some(ScalarLiteralKey::Float64(value.to_bits()))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_UTF8 => Some(ScalarLiteralKey::Utf8(
			String::from_utf8(bytes.to_vec()).ok()?,
		)),
		_ => None,
	}
}

fn storage_fact_tag_matches_data_type(tag: u8, data_type: &DataType) -> bool {
	match (tag, data_type) {
		(nilket_primitives::schema::ARROW_STATS_TAG_BOOLEAN, DataType::Boolean)
		| (nilket_primitives::schema::ARROW_STATS_TAG_INT32, DataType::Int32)
		| (nilket_primitives::schema::ARROW_STATS_TAG_INT64, DataType::Int64)
		| (nilket_primitives::schema::ARROW_STATS_TAG_DATE32, DataType::Date32)
		| (nilket_primitives::schema::ARROW_STATS_TAG_FLOAT32, DataType::Float32)
		| (nilket_primitives::schema::ARROW_STATS_TAG_FLOAT64, DataType::Float64)
		| (nilket_primitives::schema::ARROW_STATS_TAG_UTF8, DataType::Utf8) => true,
		(
			nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MILLISECOND,
			DataType::Timestamp(TimeUnit::Millisecond, Some(timezone)),
		)
		| (
			nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MICROSECOND,
			DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
		)
		| (
			nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_NANOSECOND,
			DataType::Timestamp(TimeUnit::Nanosecond, Some(timezone)),
		) => timezone.as_ref() == "UTC",
		_ => false,
	}
}

fn scalar_literal_key_matches_data_type(key: &ScalarLiteralKey, data_type: &DataType) -> bool {
	match (key, data_type) {
		(ScalarLiteralKey::Boolean(_), DataType::Boolean)
		| (ScalarLiteralKey::Int32(_), DataType::Int32)
		| (ScalarLiteralKey::Int64(_), DataType::Int64)
		| (ScalarLiteralKey::Date32(_), DataType::Date32)
		| (ScalarLiteralKey::Float32(_), DataType::Float32)
		| (ScalarLiteralKey::Float64(_), DataType::Float64)
		| (ScalarLiteralKey::Utf8(_), DataType::Utf8) => true,
		(ScalarLiteralKey::Timestamp(unit, _), DataType::Timestamp(key_unit, Some(timezone))) => {
			timezone.as_ref() == "UTC" && unit == key_unit
		}
		_ => false,
	}
}

fn descriptor_column_ndv(
	column_ndv: Vec<DescriptorColumnNdvFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> BTreeMap<ColumnOrdinal, DistinctCountFact> {
	let column_count = descriptor
		.arrow_schema()
		.map(|schema| schema.fields().len())
		.unwrap_or(0);
	// Wendelon emits at most one fact per ordinal; BTreeMap keeps duplicate input deterministic.
	column_ndv
		.into_iter()
		.filter(|fact| (fact.column_ordinal.0 as usize) < column_count)
		.map(|fact| (fact.column_ordinal, fact.distinct_count))
		.collect()
}

fn descriptor_column_range(
	column_range: Vec<DescriptorColumnRangeFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> BTreeMap<ColumnOrdinal, RangeFact> {
	let column_count = descriptor
		.arrow_schema()
		.map(|schema| schema.fields().len())
		.unwrap_or(0);
	column_range
		.into_iter()
		.filter(|fact| (fact.column_ordinal.0 as usize) < column_count)
		.map(|fact| (fact.column_ordinal, fact.range))
		.collect()
}

fn descriptor_column_range_distributions(
	column_range_distributions: Vec<DescriptorColumnRangeDistributionFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> BTreeMap<ColumnOrdinal, ColumnRangeDistributionFact> {
	let Ok(schema) = descriptor.arrow_schema() else {
		return BTreeMap::new();
	};
	column_range_distributions
		.into_iter()
		.filter_map(|fact| {
			let field = schema.fields().get(fact.column_ordinal.0 as usize)?;
			if !range_distribution_tag_matches_data_type(
				fact.fact.arrow_type_tag,
				field.data_type(),
			) {
				return None;
			}
			valid_range_distribution_fact(&fact.fact).then_some((fact.column_ordinal, fact.fact))
		})
		.collect()
}

fn range_distribution_tag_matches_data_type(tag: u8, data_type: &DataType) -> bool {
	match (tag, data_type) {
		(nilket_primitives::schema::ARROW_STATS_TAG_INT32, DataType::Int32)
		| (nilket_primitives::schema::ARROW_STATS_TAG_INT64, DataType::Int64)
		| (nilket_primitives::schema::ARROW_STATS_TAG_DATE32, DataType::Date32)
		| (nilket_primitives::schema::ARROW_STATS_TAG_FLOAT32, DataType::Float32)
		| (nilket_primitives::schema::ARROW_STATS_TAG_FLOAT64, DataType::Float64) => true,
		(
			nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MILLISECOND,
			DataType::Timestamp(TimeUnit::Millisecond, Some(timezone)),
		)
		| (
			nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MICROSECOND,
			DataType::Timestamp(TimeUnit::Microsecond, Some(timezone)),
		)
		| (
			nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_NANOSECOND,
			DataType::Timestamp(TimeUnit::Nanosecond, Some(timezone)),
		) => timezone.as_ref() == "UTC",
		_ => false,
	}
}

fn valid_range_distribution_fact(fact: &ColumnRangeDistributionFact) -> bool {
	if fact.non_null_count == 0 || fact.buckets.is_empty() {
		return false;
	}
	let mut total = 0_u64;
	let mut previous_upper: Option<RangeDistributionScalar> = None;
	for bucket in &fact.buckets {
		if bucket.count == 0 {
			return false;
		}
		let Some(lower) = decode_range_distribution_scalar(fact.arrow_type_tag, &bucket.lower)
		else {
			return false;
		};
		let Some(upper) = decode_range_distribution_scalar(fact.arrow_type_tag, &bucket.upper)
		else {
			return false;
		};
		if lower > upper {
			return false;
		}
		if previous_upper.is_some_and(|previous| previous >= lower) {
			return false;
		}
		total = match total.checked_add(bucket.count) {
			Some(total) if total <= fact.non_null_count => total,
			_ => return false,
		};
		previous_upper = Some(upper);
	}
	true
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
enum RangeDistributionScalar {
	Integral(i128),
	Real(f64),
}

fn decode_range_distribution_scalar(tag: u8, bytes: &[u8]) -> Option<RangeDistributionScalar> {
	match tag {
		nilket_primitives::schema::ARROW_STATS_TAG_INT32 if bytes.len() == 4 => {
			nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)
				.map(i128::from)
				.map(RangeDistributionScalar::Integral)
		}
		nilket_primitives::schema::ARROW_STATS_TAG_INT64 if bytes.len() == 8 => {
			nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)
				.map(i128::from)
				.map(RangeDistributionScalar::Integral)
		}
		nilket_primitives::schema::ARROW_STATS_TAG_DATE32 if bytes.len() == 4 => {
			nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)
				.map(i128::from)
				.map(RangeDistributionScalar::Integral)
		}
		nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MILLISECOND
		| nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_MICROSECOND
		| nilket_primitives::schema::ARROW_STATS_TAG_TIMESTAMP_NANOSECOND
			if bytes.len() == 8 =>
		{
			nilket_primitives::schema::decode_signed_optimizer_fact_scalar(bytes)
				.map(i128::from)
				.map(RangeDistributionScalar::Integral)
		}
		nilket_primitives::schema::ARROW_STATS_TAG_FLOAT32 if bytes.len() == 4 => {
			let value = nilket_primitives::schema::decode_float32_optimizer_fact_scalar(bytes)?;
			value
				.is_finite()
				.then_some(RangeDistributionScalar::Real(f64::from(value)))
		}
		nilket_primitives::schema::ARROW_STATS_TAG_FLOAT64 if bytes.len() == 8 => {
			let value = nilket_primitives::schema::decode_float64_optimizer_fact_scalar(bytes)?;
			value
				.is_finite()
				.then_some(RangeDistributionScalar::Real(value))
		}
		_ => None,
	}
}

fn descriptor_column_heavy_hitters(
	column_heavy_hitters: Vec<DescriptorColumnHeavyHitterFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> BTreeMap<ColumnOrdinal, ColumnHeavyHitterFact> {
	let column_count = descriptor
		.arrow_schema()
		.map(|schema| schema.fields().len())
		.unwrap_or(0);
	column_heavy_hitters
		.into_iter()
		.filter(|fact| (fact.column_ordinal.0 as usize) < column_count)
		.map(|fact| (fact.column_ordinal, fact.fact))
		.collect()
}

fn descriptor_column_group_top_k(
	column_group_top_k: Vec<DescriptorColumnGroupTopKFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> BTreeMap<Vec<ColumnOrdinal>, ColumnGroupTopKFact> {
	let Ok(schema) = descriptor.arrow_schema() else {
		return BTreeMap::new();
	};
	column_group_top_k
		.into_iter()
		.filter_map(|fact| {
			if fact.column_ordinals.len() < 2
				|| fact.column_ordinals.len() != fact.fact.arrow_type_tags.len()
			{
				return None;
			}
			let mut seen_ordinals = HashSet::new();
			let mut field_types = Vec::with_capacity(fact.column_ordinals.len());
			for (column_ordinal, tag) in fact.column_ordinals.iter().zip(&fact.fact.arrow_type_tags)
			{
				if !seen_ordinals.insert(*column_ordinal) {
					return None;
				}
				let field = schema.fields().get(column_ordinal.0 as usize)?;
				if !storage_fact_tag_matches_data_type(*tag, field.data_type()) {
					return None;
				}
				field_types.push(field.data_type().clone());
			}
			for (tuple_key, frequency) in &fact.fact.entries {
				if *frequency == 0 || tuple_key.len() != fact.column_ordinals.len() {
					return None;
				}
				if tuple_key
					.iter()
					.zip(&field_types)
					.any(|(key, data_type)| !scalar_literal_key_matches_data_type(key, data_type))
				{
					return None;
				}
			}
			Some((fact.column_ordinals, fact.fact))
		})
		.collect()
}

fn descriptor_column_group_ndv(
	column_group_ndv: Vec<DescriptorColumnGroupNdvFact>,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> BTreeMap<Vec<ColumnOrdinal>, DistinctCountFact> {
	let column_count = descriptor
		.arrow_schema()
		.map(|schema| schema.fields().len())
		.unwrap_or(0);
	let mut seen_groups = HashSet::new();
	column_group_ndv
		.into_iter()
		.filter_map(|fact| {
			if fact.column_ordinals.len() < 2 || fact.distinct_count.point_estimate() == 0 {
				return None;
			}
			let mut seen_ordinals = HashSet::new();
			for column_ordinal in &fact.column_ordinals {
				if !seen_ordinals.insert(*column_ordinal)
					|| (column_ordinal.0 as usize) >= column_count
				{
					return None;
				}
			}
			let mut group_key = fact.column_ordinals.clone();
			group_key.sort();
			if !seen_groups.insert(group_key) {
				return None;
			}
			Some((fact.column_ordinals, fact.distinct_count))
		})
		.collect()
}

#[derive(Clone)]
pub struct TableBinding {
	pub local_table_id: TableId,
	pub table: TableObjectId,
	pub schema_generation: u64,
	pub fingerprint: PhysicalDescriptorFingerprint,
	pub schema: SchemaRef,
	pub row_identity: TableRowIdentity,
	pub pbc_eligible_columns: HashSet<ColumnOrdinal>,
	pub primary_key_columns: HashSet<ColumnOrdinal>,
	pub optimizer_facts: TableOptimizerFacts,
	unique_key_evidence: Vec<UniqueKeyProof>,
}

impl TableBinding {
	pub fn from_descriptor(
		local_table_id: TableId,
		descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<Self, CatalogError> {
		Self::from_descriptor_with_optimizer_facts(local_table_id, descriptor, None)
	}

	pub fn from_descriptor_with_optimizer_facts(
		local_table_id: TableId,
		descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
		optimizer_facts: Option<DescriptorOptimizerFacts>,
	) -> Result<Self, CatalogError> {
		Self::from_descriptor_with_logical_types_and_optimizer_facts(
			local_table_id,
			descriptor,
			LogicalTypeResolver::seed_only(),
			optimizer_facts,
		)
	}

	pub fn from_descriptor_with_logical_types(
		local_table_id: TableId,
		descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
		logical_types: LogicalTypeResolver<'_>,
	) -> Result<Self, CatalogError> {
		Self::from_descriptor_with_logical_types_and_optimizer_facts(
			local_table_id,
			descriptor,
			logical_types,
			None,
		)
	}

	pub fn from_descriptor_with_logical_types_and_optimizer_facts(
		local_table_id: TableId,
		descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
		logical_types: LogicalTypeResolver<'_>,
		optimizer_facts: Option<DescriptorOptimizerFacts>,
	) -> Result<Self, CatalogError> {
		let schema = Arc::new(descriptor.arrow_schema().map_err(|error| {
			CatalogError::FingerprintResolution {
				message: error.to_string(),
			}
		})?);
		validate_logical_column_metadata(schema.as_ref(), logical_types)?;

		let row_identity = table_row_identity(&schema, descriptor)?;
		let primary_key_columns = primary_key_columns(&schema, descriptor)?;

		let mut binding = Self::new_with_row_identity(
			local_table_id,
			descriptor.table_object_id,
			descriptor.schema_generation,
			descriptor.physical_descriptor_fingerprint,
			schema,
			row_identity,
			primary_key_columns,
		);
		binding.optimizer_facts = optimizer_facts
			.map(|facts| facts.for_descriptor(descriptor))
			.unwrap_or_default();
		Ok(binding)
	}

	pub fn new(
		local_table_id: TableId,
		table: TableObjectId,
		fingerprint: PhysicalDescriptorFingerprint,
		schema: SchemaRef,
	) -> Self {
		Self::new_with_schema_generation(local_table_id, table, 0, fingerprint, schema)
	}

	pub fn new_with_schema_generation(
		local_table_id: TableId,
		table: TableObjectId,
		schema_generation: u64,
		fingerprint: PhysicalDescriptorFingerprint,
		schema: SchemaRef,
	) -> Self {
		Self::new_with_primary_key_columns(
			local_table_id,
			table,
			schema_generation,
			fingerprint,
			schema,
			HashSet::new(),
		)
	}

	pub fn new_with_primary_key_columns(
		local_table_id: TableId,
		table: TableObjectId,
		schema_generation: u64,
		fingerprint: PhysicalDescriptorFingerprint,
		schema: SchemaRef,
		primary_key_columns: HashSet<ColumnOrdinal>,
	) -> Self {
		let row_identity = if primary_key_columns.is_empty() {
			TableRowIdentity::AppendOnly
		} else {
			TableRowIdentity::Unsupported
		};
		Self::new_with_row_identity(
			local_table_id,
			table,
			schema_generation,
			fingerprint,
			schema,
			row_identity,
			primary_key_columns,
		)
	}

	pub fn new_with_row_identity(
		local_table_id: TableId,
		table: TableObjectId,
		schema_generation: u64,
		fingerprint: PhysicalDescriptorFingerprint,
		schema: SchemaRef,
		row_identity: TableRowIdentity,
		primary_key_columns: HashSet<ColumnOrdinal>,
	) -> Self {
		let pbc_eligible_columns = pbc_eligible_columns(&schema);
		Self {
			local_table_id,
			table,
			schema_generation,
			fingerprint,
			schema,
			row_identity,
			pbc_eligible_columns,
			primary_key_columns,
			optimizer_facts: TableOptimizerFacts::default(),
			unique_key_evidence: Vec::new(),
		}
	}

	pub fn column_is_pbc_eligible(&self, ordinal: ColumnOrdinal) -> bool {
		self.pbc_eligible_columns.contains(&ordinal)
	}

	pub fn unique_key_proofs(&self) -> &[UniqueKeyProof] {
		&self.unique_key_evidence
	}

	pub fn unique_key_proof(&self, columns: &[ColumnOrdinal]) -> Option<&UniqueKeyProof> {
		self.unique_key_evidence
			.iter()
			.find(|proof| proof.columns() == columns)
	}

	pub fn replace_unique_key_evidence(
		&mut self,
		proofs: Vec<UniqueKeyProof>,
	) -> Result<(), CatalogError> {
		let mut seen = HashSet::new();
		for proof in &proofs {
			if !seen.insert(proof.columns().to_vec()) {
				return Err(CatalogError::AdminFailed {
					message: format!(
						"duplicate unique-key proof for columns {:?}",
						proof.columns()
					),
				});
			}
			for column in proof.columns() {
				let Some(field) = self.schema.fields().get(column.0 as usize) else {
					return Err(CatalogError::AdminFailed {
						message: format!(
							"unique-key proof column {} is outside schema width {}",
							column.0,
							self.schema.fields().len()
						),
					});
				};
				if field.is_nullable() {
					return Err(CatalogError::AdminFailed {
						message: format!(
							"unique-key proof column {} ({}) is nullable",
							column.0,
							field.name()
						),
					});
				}
			}
		}
		self.unique_key_evidence = proofs;
		Ok(())
	}
}

#[derive(Debug, Clone)]
pub struct InvalidatedDescriptor {
	pub table_id: TableId,
	pub table_object_id: TableObjectId,
	pub fingerprint: PhysicalDescriptorFingerprint,
	pub refs: Vec<TableRef>,
}

#[derive(Clone)]
pub struct CreateTableOutcome {
	pub binding: TableBinding,
	pub created: bool,
}

#[derive(Clone)]
/// Wendelon ADR 0120: a ParentDecisions CTAS over its materialized, non-empty
/// chunks (an empty result has none).
pub struct PdCtasRequest {
	pub op: [u8; 16],
	pub fingerprint: [u8; 32],
	pub name: TableRef,
	pub schema: SchemaRef,
	pub chunks: Vec<arrow::record_batch::RecordBatch>,
	/// The originating caller's absolute deadline: every fresh effect is checked
	/// against it, and chunk writes carry it.
	pub deadline: Option<std::time::Instant>,
	/// How often the owner renews its lease while it dispatches.
	pub renew_every: std::time::Duration,
}

/// Wendelon ADR 0120: how a ParentDecisions CTAS ended without an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PdCtasOutcome {
	/// This statement published its rows.
	Published,
	/// Another client holding this operation won its Begin; its publication is
	/// adopted, and this statement dispatched nothing.
	AdoptedPublished,
	/// The target name was bound first (at Begin, or at Publish as a conflict).
	NameBound,
}

pub struct CtasProvisionRequest {
	pub operation_id: CtasOperationId,
	pub intent_fingerprint: CtasIntentFingerprint,
	pub name: TableRef,
	pub schema: SchemaRef,
	pub row_identity: CreateTableRowIdentity,
	pub expected_binding: CtasExpectedBinding,
	pub prior_descriptor: Option<nilket_primitives::schema::TableSchemaDescriptor>,
	pub row_write_id: nilket_primitives::schema::ClientWriteId,
	pub owner_epoch: u64,
	pub observed_now_ms: u64,
	pub owner_lease_expires_at_ms: u64,
	/// ADR 572: the materialization certificate, set only by the materialize
	/// verb; plain CTAS provisions None.
	pub certificate: Option<Vec<u8>>,
}

#[derive(Clone)]
pub struct CtasProvisionOutcome {
	pub entry: CtasSagaEntry,
	pub binding: TableBinding,
}

#[async_trait::async_trait]
pub trait Catalog: Send + Sync {
	fn scoped(self: Arc<Self>, tenant_id: TenantId) -> Arc<dyn Catalog>;

	fn descriptor_refresh_metrics(&self) -> Arc<DescriptorRefreshMetrics>;

	async fn resolve_table(&self, table: &TableRef) -> Result<TableBinding, CatalogError>;

	async fn resolve_table_local(&self, table: &TableRef) -> Result<TableBinding, CatalogError> {
		self.resolve_table(table).await
	}

	async fn resolve_table_id(&self, table: TableId) -> Result<TableBinding, CatalogError>;

	async fn resolve_durable_logical_type_by_name(
		&self,
		name: &str,
	) -> Result<LogicalTypeSpec, CatalogError>;

	fn logical_type_registry(&self) -> LogicalTypeRegistry {
		LogicalTypeRegistry::default()
	}

	async fn refreshed_logical_type_registry(&self) -> Result<LogicalTypeRegistry, CatalogError> {
		Ok(self.logical_type_registry())
	}

	async fn refreshed_table_schema_descriptors(
		&self,
	) -> Result<Vec<nilket_primitives::schema::TableSchemaDescriptor>, CatalogError> {
		Ok(Vec::new())
	}

	async fn invalidate_table_descriptor(
		&self,
		table: TableId,
	) -> Result<Option<InvalidatedDescriptor>, CatalogError>;

	async fn provision_ctas(
		&self,
		_request: CtasProvisionRequest,
	) -> Result<CtasProvisionOutcome, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS staged publication requires a saga-capable catalog".to_string(),
		})
	}

	async fn mutate_ctas_saga(
		&self,
		_mutation: CtasSagaMutation,
	) -> Result<CtasSagaEntry, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS staged publication requires a saga-capable catalog".to_string(),
		})
	}

	async fn resolve_ctas_saga(
		&self,
		_operation_id: CtasOperationId,
	) -> Result<Option<CtasSagaEntry>, CatalogError> {
		Ok(None)
	}

	/// Wendelon ADR 0120: the ParentDecisions chain of CTAS operation `op` in this
	/// catalog's tenant, read at the leader after a linearizable barrier.
	async fn resolve_pd_ctas(
		&self,
		_op: [u8; 16],
	) -> Result<Option<wendelon_client::CtasChain>, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "a ParentDecisions CTAS requires a Wendelon catalog".to_string(),
		})
	}

	/// Wendelon ADR 0120: runs a ParentDecisions CTAS over its materialized
	/// chunks: Begin, the owner's chunk writes, then Publish (or Abandon).
	async fn run_pd_ctas(&self, _request: PdCtasRequest) -> Result<PdCtasOutcome, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "a ParentDecisions CTAS requires a Wendelon catalog".to_string(),
		})
	}

	/// Resolve a saga-owned object by durable identity, including provisional or
	/// retired objects that are deliberately not name-resolvable.
	async fn resolve_ctas_object(
		&self,
		_table_object_id: TableObjectId,
	) -> Result<TableBinding, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS object resolution requires a saga-capable catalog".to_string(),
		})
	}

	fn descriptor_for_ctas_binding(
		&self,
		_binding: &TableBinding,
	) -> Result<nilket_primitives::schema::TableSchemaDescriptor, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS descriptor capture requires a saga-capable catalog".to_string(),
		})
	}

	async fn create_table_with_outcome(
		&self,
		name: &TableRef,
		schema: SchemaRef,
		row_identity: CreateTableRowIdentity,
		if_not_exists: bool,
	) -> Result<CreateTableOutcome, CatalogError>;

	async fn create_table(
		&self,
		name: &TableRef,
		schema: SchemaRef,
		if_not_exists: bool,
	) -> Result<TableBinding, CatalogError> {
		self.create_table_with_outcome(
			name,
			schema,
			CreateTableRowIdentity::AppendOnly,
			if_not_exists,
		)
		.await
		.map(|outcome| outcome.binding)
	}

	async fn drop_table(
		&self,
		name: &TableRef,
		if_exists: bool,
	) -> Result<Option<TableBinding>, CatalogError>;

	/// Wendelon ADR 0118 D6: completes a DROP whose storage drop is authoritative, by
	/// the binding the statement captured. Never resolves a name: a missing local
	/// entry, or one that names another object (a fresh binding), is left as it is
	/// and the statement finishes.
	async fn complete_table_drop(&self, binding: &TableBinding) -> Result<(), CatalogError>;
}

#[derive(Default)]
pub struct DescriptorRefreshMetrics {
	invalidated: AtomicU64,
	missing: AtomicU64,
	replacement: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DescriptorRefreshMetricSnapshot {
	pub invalidated: u64,
	pub missing: u64,
	pub replacement: u64,
}

impl DescriptorRefreshMetrics {
	pub fn snapshot(&self) -> DescriptorRefreshMetricSnapshot {
		DescriptorRefreshMetricSnapshot {
			invalidated: self.invalidated.load(Ordering::Relaxed),
			missing: self.missing.load(Ordering::Relaxed),
			replacement: self.replacement.load(Ordering::Relaxed),
		}
	}

	pub fn record_invalidated(&self) {
		self.invalidated.fetch_add(1, Ordering::Relaxed);
	}

	pub fn record_missing(&self) {
		self.missing.fetch_add(1, Ordering::Relaxed);
	}

	pub fn record_replacement(&self) {
		self.replacement.fetch_add(1, Ordering::Relaxed);
	}
}

pub struct MockCatalog {
	tenant_id: TenantId,
	inner: Arc<RwLock<MockCatalogInner>>,
	descriptor_refresh_metrics: Arc<DescriptorRefreshMetrics>,
}

struct MockCatalogInner {
	by_ref: HashMap<(TenantId, TableRef), TableId>,
	by_id: HashMap<(TenantId, TableId), TableBinding>,
	descriptors: HashMap<(TenantId, TableId), nilket_primitives::schema::TableSchemaDescriptor>,
	provisional: HashMap<
		(TenantId, TableId),
		(
			TableBinding,
			nilket_primitives::schema::TableSchemaDescriptor,
		),
	>,
	ctas_sagas: HashMap<(TenantId, CtasOperationId), CtasSagaEntry>,
	materialization_certificates:
		HashMap<(TenantId, nilket_primitives::schema::TableObjectId), Vec<u8>>,
	logical_types: HashMap<TenantId, LogicalTypeRegistry>,
	next_table_id: u64,
}

impl Default for MockCatalog {
	fn default() -> Self {
		Self {
			tenant_id: TenantId(1),
			inner: Arc::new(RwLock::new(MockCatalogInner::default())),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
		}
	}
}

impl Default for MockCatalogInner {
	fn default() -> Self {
		Self {
			by_ref: HashMap::new(),
			by_id: HashMap::new(),
			descriptors: HashMap::new(),
			provisional: HashMap::new(),
			ctas_sagas: HashMap::new(),
			materialization_certificates: HashMap::new(),
			logical_types: HashMap::new(),
			next_table_id: 1,
		}
	}
}

impl MockCatalog {
	pub fn new() -> Self {
		Self::default()
	}

	/// The published attachment for `name`, if any (ADR 572 test observability).
	pub fn materialization_certificate(&self, name: &TableRef) -> Option<Vec<u8>> {
		let inner = self.inner.read().expect("MockCatalog lock poisoned");
		let table_id = inner.by_ref.get(&(self.tenant_id, name.clone()))?;
		let binding = inner.by_id.get(&(self.tenant_id, *table_id))?;
		inner
			.materialization_certificates
			.get(&(self.tenant_id, binding.table))
			.cloned()
	}

	pub fn register_descriptor(
		&mut self,
		local_table_id: TableId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<(), CatalogError> {
		self.register_descriptor_for_tenant(self.tenant_id, local_table_id, descriptor)
	}

	pub fn register_descriptor_for_tenant(
		&mut self,
		tenant_id: TenantId,
		local_table_id: TableId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<(), CatalogError> {
		let table_ref = TableRef::with_schema(&descriptor.namespace, &descriptor.table_name);
		let unqualified_ref = TableRef::new(&descriptor.table_name);
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		let resolver = inner
			.logical_types
			.get(&tenant_id)
			.map(LogicalTypeResolver::with_registry)
			.unwrap_or_else(LogicalTypeResolver::seed_only);
		let binding = TableBinding::from_descriptor_with_logical_types(
			local_table_id,
			&descriptor,
			resolver,
		)?;

		inner.by_ref.insert((tenant_id, table_ref), local_table_id);
		inner
			.by_ref
			.insert((tenant_id, unqualified_ref), local_table_id);
		inner.by_id.insert((tenant_id, local_table_id), binding);
		inner
			.descriptors
			.insert((tenant_id, local_table_id), descriptor);
		bump_next_table_id(&mut inner, local_table_id);
		Ok(())
	}

	pub fn register_table(
		&mut self,
		table_ref: TableRef,
		binding: TableBinding,
	) -> Result<(), CatalogError> {
		self.register_table_for_tenant(self.tenant_id, table_ref, binding)
	}

	pub fn register_table_for_tenant(
		&mut self,
		tenant_id: TenantId,
		table_ref: TableRef,
		binding: TableBinding,
	) -> Result<(), CatalogError> {
		let local_table_id = binding.local_table_id;
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");

		inner.by_ref.insert((tenant_id, table_ref), local_table_id);
		inner.by_id.insert((tenant_id, local_table_id), binding);
		bump_next_table_id(&mut inner, local_table_id);
		Ok(())
	}

	pub fn seed_optimizer_facts(
		&mut self,
		table_ref: &TableRef,
		facts: TableOptimizerFacts,
	) -> Result<(), CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		let table_id = inner
			.by_ref
			.get(&(self.tenant_id, table_ref.clone()))
			.copied()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table_ref),
			})?;
		let binding = inner
			.by_id
			.get_mut(&(self.tenant_id, table_id))
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table_ref),
			})?;
		binding.optimizer_facts = facts;
		Ok(())
	}

	pub fn seed_optimizer_facts_for_table_id(
		&mut self,
		table_id: TableId,
		facts: TableOptimizerFacts,
	) -> Result<(), CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		let binding = inner
			.by_id
			.get_mut(&(self.tenant_id, table_id))
			.ok_or_else(|| CatalogError::TableNotFound {
				table: format!("{table_id:?}"),
			})?;
		binding.optimizer_facts = facts;
		Ok(())
	}

	pub fn seed_unique_key_evidence(
		&mut self,
		table_ref: &TableRef,
		proofs: Vec<UniqueKeyProof>,
	) -> Result<(), CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		let table_id = inner
			.by_ref
			.get(&(self.tenant_id, table_ref.clone()))
			.copied()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table_ref),
			})?;
		let binding = inner
			.by_id
			.get_mut(&(self.tenant_id, table_id))
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table_ref),
			})?;
		binding.replace_unique_key_evidence(proofs)
	}

	pub fn register_logical_type_for_tenant(
		&self,
		tenant_id: TenantId,
		definition: nilket_primitives::integration::compute::LogicalTypeDefinition,
	) -> Result<(), CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		inner
			.logical_types
			.entry(tenant_id)
			.or_default()
			.register_definition(definition)
			.map_err(|error| CatalogError::AdminFailed {
				message: error.to_string(),
			})?;
		Ok(())
	}
}

#[async_trait::async_trait]
impl Catalog for MockCatalog {
	fn scoped(self: Arc<Self>, tenant_id: TenantId) -> Arc<dyn Catalog> {
		Arc::new(Self {
			tenant_id,
			inner: Arc::clone(&self.inner),
			descriptor_refresh_metrics: Arc::clone(&self.descriptor_refresh_metrics),
		})
	}

	fn descriptor_refresh_metrics(&self) -> Arc<DescriptorRefreshMetrics> {
		Arc::clone(&self.descriptor_refresh_metrics)
	}

	async fn resolve_table(&self, table: &TableRef) -> Result<TableBinding, CatalogError> {
		let inner = self.inner.read().expect("MockCatalog lock poisoned");
		let table_id = inner
			.by_ref
			.get(&(self.tenant_id, table.clone()))
			.copied()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table),
			})?;
		inner
			.by_id
			.get(&(self.tenant_id, table_id))
			.cloned()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table),
			})
	}

	async fn resolve_table_id(&self, table: TableId) -> Result<TableBinding, CatalogError> {
		let inner = self.inner.read().expect("MockCatalog lock poisoned");
		inner
			.by_id
			.get(&(self.tenant_id, table))
			.cloned()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: format!("{table:?}"),
			})
	}

	async fn resolve_durable_logical_type_by_name(
		&self,
		name: &str,
	) -> Result<LogicalTypeSpec, CatalogError> {
		let inner = self.inner.read().expect("MockCatalog lock poisoned");
		let Some(registry) = inner.logical_types.get(&self.tenant_id) else {
			return Err(CatalogError::LogicalTypeNotFound {
				name: name.to_string(),
			});
		};
		LogicalTypeResolver::durable_only(registry)
			.spec_by_name(name)
			.ok_or_else(|| CatalogError::LogicalTypeNotFound {
				name: name.to_string(),
			})
	}

	fn logical_type_registry(&self) -> LogicalTypeRegistry {
		let inner = self.inner.read().expect("MockCatalog lock poisoned");
		inner
			.logical_types
			.get(&self.tenant_id)
			.cloned()
			.unwrap_or_default()
	}

	async fn refreshed_table_schema_descriptors(
		&self,
	) -> Result<Vec<nilket_primitives::schema::TableSchemaDescriptor>, CatalogError> {
		let inner = self.inner.read().expect("MockCatalog lock poisoned");
		Ok(sorted_descriptors_for_tenant(
			inner
				.descriptors
				.iter()
				.filter_map(|((tenant_id, _), descriptor)| {
					(*tenant_id == self.tenant_id).then(|| descriptor.clone())
				}),
		))
	}

	async fn invalidate_table_descriptor(
		&self,
		table: TableId,
	) -> Result<Option<InvalidatedDescriptor>, CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		let Some(binding) = inner.by_id.remove(&(self.tenant_id, table)) else {
			self.descriptor_refresh_metrics.record_missing();
			return Ok(None);
		};
		inner.descriptors.remove(&(self.tenant_id, table));
		let mut refs = Vec::new();
		inner.by_ref.retain(|(tenant_id, table_ref), table_id| {
			let remove = *tenant_id == self.tenant_id && *table_id == table;
			if remove {
				refs.push(table_ref.clone());
			}
			!remove
		});
		self.descriptor_refresh_metrics.record_invalidated();
		Ok(Some(InvalidatedDescriptor {
			table_id: table,
			table_object_id: binding.table,
			fingerprint: binding.fingerprint,
			refs,
		}))
	}

	async fn provision_ctas(
		&self,
		request: CtasProvisionRequest,
	) -> Result<CtasProvisionOutcome, CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		if request.certificate.as_ref().is_some_and(|bytes| {
			bytes.len() > wendelon_client::MATERIALIZATION_CERTIFICATE_MAX_BYTES
		}) {
			return Err(CatalogError::AdminFailed {
				message: "CTAS provision rejected: certificate_too_large".to_string(),
			});
		}
		if let Some(entry) = inner
			.ctas_sagas
			.get(&(self.tenant_id, request.operation_id))
			.cloned()
		{
			if entry.intent_fingerprint != request.intent_fingerprint {
				return Err(CatalogError::AdminFailed {
					message: "CTAS provision rejected: intent_mismatch".to_string(),
				});
			}
			let binding = inner
				.provisional
				.values()
				.find_map(|(binding, _)| {
					(binding.table == entry.descriptor.table_object_id).then(|| binding.clone())
				})
				.ok_or_else(|| CatalogError::AdminFailed {
					message: "CTAS replay lost its provisional binding".to_string(),
				})?;
			return Ok(CtasProvisionOutcome { entry, binding });
		}
		let observed = inner
			.by_ref
			.get(&(self.tenant_id, request.name.clone()))
			.and_then(|id| inner.by_id.get(&(self.tenant_id, *id)));
		let matches_expected = match (request.expected_binding, observed) {
			(CtasExpectedBinding::Absent, None) => true,
			(
				CtasExpectedBinding::Bound {
					table_object_id,
					schema_generation,
				},
				Some(binding),
			) => {
				binding.table == table_object_id
					&& binding.schema_generation == schema_generation.get()
			}
			_ => false,
		};
		if !matches_expected {
			return Err(CatalogError::AdminFailed {
				message: "CTAS provision rejected: binding_changed".to_string(),
			});
		}
		let local_table_id = TableId(inner.next_table_id);
		inner.next_table_id = inner.next_table_id.saturating_add(1);
		let table_object_id = TableObjectId::new(*Uuid::new_v4().as_bytes());
		let descriptor = create_table_descriptor(
			&request.name,
			request.schema.as_ref(),
			&request.row_identity,
			table_object_id,
		)?;
		let logical_types = inner
			.logical_types
			.get(&self.tenant_id)
			.cloned()
			.unwrap_or_default();
		let binding = TableBinding::from_descriptor_with_logical_types(
			local_table_id,
			&descriptor,
			LogicalTypeResolver::with_registry(&logical_types),
		)?;
		let entry = CtasSagaEntry {
			tenant_id: wendelon_tenant_id(self.tenant_id),
			operation_id: request.operation_id,
			intent_fingerprint: request.intent_fingerprint,
			descriptor: descriptor.clone(),
			expected_binding: request.expected_binding,
			row_write_id: request.row_write_id,
			prior_descriptor: request.prior_descriptor,
			row_count: None,
			chunk_count: None,
			chain_pins_released: true,
			phase: CtasSagaPhase::Provisioned,
			terminal_cause: None,
			owner_epoch: request.owner_epoch,
			owner_lease_expires_at_ms: request.owner_lease_expires_at_ms,
			retry_debt: 0,
			terminal_at_ms: None,
			certificate: request.certificate,
		};
		inner.provisional.insert(
			(self.tenant_id, local_table_id),
			(binding.clone(), descriptor),
		);
		inner
			.ctas_sagas
			.insert((self.tenant_id, request.operation_id), entry.clone());
		Ok(CtasProvisionOutcome { entry, binding })
	}

	async fn mutate_ctas_saga(
		&self,
		mutation: CtasSagaMutation,
	) -> Result<CtasSagaEntry, CatalogError> {
		let operation_id = mutation.operation_id();
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		let mut entry = inner
			.ctas_sagas
			.get(&(self.tenant_id, operation_id))
			.cloned()
			.ok_or_else(|| CatalogError::AdminFailed {
				message: "CTAS saga transition rejected: not_found".to_string(),
			})?;
		match mutation {
			CtasSagaMutation::DeclareChain {
				owner_epoch,
				row_count,
				chunk_count,
				..
			} if owner_epoch == entry.owner_epoch
				&& matches!(entry.phase, CtasSagaPhase::Provisioned)
				&& entry.row_count.is_none() =>
			{
				entry.row_count = Some(row_count);
				entry.chunk_count = Some(chunk_count);
				entry.chain_pins_released = false;
			}
			CtasSagaMutation::MarkRowDispatched {
				owner_epoch,
				row_count,
				..
			} if owner_epoch == entry.owner_epoch
				&& matches!(entry.phase, CtasSagaPhase::Provisioned) =>
			{
				if entry.row_count != Some(row_count) || entry.chunk_count.is_none() {
					return Err(CatalogError::AdminFailed {
						message: "CTAS saga transition rejected: invalid_transition".to_string(),
					});
				}
				entry.phase = CtasSagaPhase::RowDispatched;
			}
			CtasSagaMutation::MarkChainPinsReleased { owner_epoch, .. }
				if owner_epoch == entry.owner_epoch =>
			{
				entry.chain_pins_released = true;
			}
			CtasSagaMutation::AttestRowsCommitted {
				owner_epoch,
				row_count,
				..
			} if owner_epoch == entry.owner_epoch
				&& matches!(entry.phase, CtasSagaPhase::RowDispatched)
				&& entry.row_count == Some(row_count) =>
			{
				entry.phase = CtasSagaPhase::RowsCommitted { row_count };
			}
			CtasSagaMutation::Publish { owner_epoch, .. }
				if owner_epoch == entry.owner_epoch
					&& matches!(entry.phase, CtasSagaPhase::RowsCommitted { .. })
					&& entry.chain_pins_released =>
			{
				let name = TableRef::with_schema(
					&entry.descriptor.namespace,
					&entry.descriptor.table_name,
				);
				let observed = inner
					.by_ref
					.get(&(self.tenant_id, name.clone()))
					.or_else(|| {
						inner
							.by_ref
							.get(&(self.tenant_id, TableRef::new(name.table.clone())))
					})
					.and_then(|id| inner.by_id.get(&(self.tenant_id, *id)));
				let matches_expected = match (entry.expected_binding, observed) {
					(CtasExpectedBinding::Absent, None) => true,
					(
						CtasExpectedBinding::Bound {
							table_object_id,
							schema_generation,
						},
						Some(binding),
					) => {
						binding.table == table_object_id
							&& binding.schema_generation == schema_generation.get()
					}
					_ => false,
				};
				if !matches_expected {
					return Err(CatalogError::AdminFailed {
						message: format!(
							"CTAS saga transition rejected: binding_changed expected={:?} observed={:?}",
							entry.expected_binding,
							observed.map(|binding| (binding.table, binding.schema_generation))
						),
					});
				}
				let certificate_key = (self.tenant_id, entry.descriptor.table_object_id);
				if entry.certificate.is_some()
					&& inner
						.materialization_certificates
						.contains_key(&certificate_key)
				{
					return Err(CatalogError::AdminFailed {
						message: "CTAS saga transition rejected: foreign_provisional_object"
							.to_string(),
					});
				}
				let key = inner
					.provisional
					.iter()
					.find_map(|(key, (binding, _))| {
						(binding.table == entry.descriptor.table_object_id).then_some(*key)
					})
					.expect("mock CTAS provisional exists");
				let (binding, descriptor) = inner.provisional.remove(&key).unwrap();
				inner.by_id.insert(key, binding);
				inner.descriptors.insert(key, descriptor);
				inner.by_ref.insert((self.tenant_id, name.clone()), key.1);
				if name.schema.is_some() {
					inner
						.by_ref
						.insert((self.tenant_id, TableRef::new(name.table)), key.1);
				}
				if let Some(certificate) = entry.certificate.clone() {
					inner
						.materialization_certificates
						.insert(certificate_key, certificate);
				}
				entry.phase = CtasSagaPhase::Published;
			}
			CtasSagaMutation::MarkRetiringOld { owner_epoch, .. }
				if owner_epoch == entry.owner_epoch =>
			{
				entry.phase = CtasSagaPhase::RetiringOld;
			}
			CtasSagaMutation::Complete {
				owner_epoch,
				completed_at_ms,
				..
			} if owner_epoch == entry.owner_epoch => {
				if let CtasExpectedBinding::Bound {
					table_object_id, ..
				} = entry.expected_binding
					&& let Some(old_key) = inner.by_id.iter().find_map(|(key, binding)| {
						(key.0 == self.tenant_id && binding.table == table_object_id)
							.then_some(*key)
					}) {
					inner.by_id.remove(&old_key);
					inner.descriptors.remove(&old_key);
					inner.by_ref.retain(|_, table_id| *table_id != old_key.1);
				}
				entry.phase = CtasSagaPhase::Complete;
				entry.terminal_at_ms = Some(completed_at_ms);
			}
			CtasSagaMutation::Reclaim {
				owner_epoch,
				cause,
				completed_at_ms,
				..
			} if owner_epoch == entry.owner_epoch => {
				entry.phase = CtasSagaPhase::Reclaimed;
				entry.terminal_cause = Some(cause);
				entry.terminal_at_ms = Some(completed_at_ms);
				inner
					.provisional
					.retain(|_, (binding, _)| binding.table != entry.descriptor.table_object_id);
			}
			CtasSagaMutation::RecordPublicationConflict {
				owner_epoch,
				completed_at_ms,
				..
			} if owner_epoch == entry.owner_epoch => {
				entry.phase = CtasSagaPhase::Conflict;
				entry.terminal_cause = Some(CtasTerminalCause::PublicationConflict);
				entry.terminal_at_ms = Some(completed_at_ms);
				inner
					.provisional
					.retain(|_, (binding, _)| binding.table != entry.descriptor.table_object_id);
			}
			CtasSagaMutation::RecordRetryDebt { owner_epoch, .. }
				if owner_epoch == entry.owner_epoch =>
			{
				entry.retry_debt = entry.retry_debt.saturating_add(1);
				entry.owner_lease_expires_at_ms = 0;
			}
			CtasSagaMutation::Claim {
				expected_owner_epoch,
				new_owner_epoch,
				lease_expires_at_ms,
				..
			} if expected_owner_epoch == entry.owner_epoch => {
				entry.owner_epoch = new_owner_epoch;
				entry.owner_lease_expires_at_ms = lease_expires_at_ms;
			}
			_ => {
				return Err(CatalogError::AdminFailed {
					message: "CTAS saga transition rejected: invalid_transition".to_string(),
				});
			}
		}
		inner
			.ctas_sagas
			.insert((self.tenant_id, operation_id), entry.clone());
		Ok(entry)
	}

	async fn resolve_ctas_saga(
		&self,
		operation_id: CtasOperationId,
	) -> Result<Option<CtasSagaEntry>, CatalogError> {
		Ok(self
			.inner
			.read()
			.expect("MockCatalog lock poisoned")
			.ctas_sagas
			.get(&(self.tenant_id, operation_id))
			.cloned())
	}

	async fn resolve_ctas_object(
		&self,
		table_object_id: TableObjectId,
	) -> Result<TableBinding, CatalogError> {
		let inner = self.inner.read().expect("MockCatalog lock poisoned");
		inner
			.by_id
			.iter()
			.find_map(|((tenant_id, _), binding)| {
				(*tenant_id == self.tenant_id && binding.table == table_object_id)
					.then(|| binding.clone())
			})
			.or_else(|| {
				inner
					.provisional
					.iter()
					.find_map(|((tenant_id, _), (binding, _))| {
						(*tenant_id == self.tenant_id && binding.table == table_object_id)
							.then(|| binding.clone())
					})
			})
			.ok_or_else(|| CatalogError::TableNotFound {
				table: format!("{table_object_id:?}"),
			})
	}

	fn descriptor_for_ctas_binding(
		&self,
		binding: &TableBinding,
	) -> Result<nilket_primitives::schema::TableSchemaDescriptor, CatalogError> {
		self.inner
			.read()
			.expect("MockCatalog lock poisoned")
			.descriptors
			.get(&(self.tenant_id, binding.local_table_id))
			.cloned()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: format!("{:?}", binding.local_table_id),
			})
	}

	async fn create_table_with_outcome(
		&self,
		name: &TableRef,
		schema: SchemaRef,
		row_identity: CreateTableRowIdentity,
		if_not_exists: bool,
	) -> Result<CreateTableOutcome, CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");

		if let Some(existing_id) = inner.by_ref.get(&(self.tenant_id, name.clone())).copied() {
			let existing = inner
				.by_id
				.get(&(self.tenant_id, existing_id))
				.expect("MockCatalog by_ref/by_id consistency invariant")
				.clone();
			if if_not_exists {
				if existing.schema.as_ref() == schema.as_ref()
					&& existing.row_identity.matches_create_identity(&row_identity)
				{
					return Ok(CreateTableOutcome {
						binding: existing,
						created: false,
					});
				}
				return Err(CatalogError::SchemaMismatch {
					table: table_name(name),
				});
			}
			return Err(CatalogError::TableAlreadyExists {
				table: table_name(name),
			});
		}

		while inner
			.by_id
			.keys()
			.any(|(_, table_id)| *table_id == TableId(inner.next_table_id))
		{
			inner.next_table_id = inner
				.next_table_id
				.checked_add(1)
				.expect("TableId overflow");
		}
		let local_table_id = TableId(inner.next_table_id);
		inner.next_table_id = inner
			.next_table_id
			.checked_add(1)
			.expect("TableId overflow");

		let (table_object_id, fingerprint) =
			mock_table_identity(name, schema.as_ref(), &row_identity, local_table_id)?;
		let descriptor =
			create_table_descriptor(name, schema.as_ref(), &row_identity, table_object_id)?;
		let logical_types = inner
			.logical_types
			.get(&self.tenant_id)
			.cloned()
			.unwrap_or_default();
		let mut binding = TableBinding::from_descriptor_with_logical_types(
			local_table_id,
			&descriptor,
			LogicalTypeResolver::with_registry(&logical_types),
		)?;
		binding.fingerprint = fingerprint;

		inner
			.by_ref
			.insert((self.tenant_id, name.clone()), local_table_id);
		if name.schema.is_some() {
			inner
				.by_ref
				.entry((self.tenant_id, TableRef::new(name.table.clone())))
				.or_insert(local_table_id);
		}
		inner
			.by_id
			.insert((self.tenant_id, local_table_id), binding.clone());
		inner
			.descriptors
			.insert((self.tenant_id, local_table_id), descriptor);

		Ok(CreateTableOutcome {
			binding,
			created: true,
		})
	}

	async fn drop_table(
		&self,
		name: &TableRef,
		if_exists: bool,
	) -> Result<Option<TableBinding>, CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");

		let Some(table_id) = inner.by_ref.get(&(self.tenant_id, name.clone())).copied() else {
			if if_exists {
				return Ok(None);
			}
			return Err(CatalogError::TableNotFound {
				table: table_name(name),
			});
		};

		let binding = inner
			.by_id
			.remove(&(self.tenant_id, table_id))
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(name),
			})?;
		inner
			.by_ref
			.retain(|(tenant_id, _), id| *tenant_id != self.tenant_id || *id != table_id);
		inner.descriptors.remove(&(self.tenant_id, table_id));
		inner
			.materialization_certificates
			.remove(&(self.tenant_id, binding.table));
		Ok(Some(binding))
	}

	async fn complete_table_drop(&self, binding: &TableBinding) -> Result<(), CatalogError> {
		let mut inner = self.inner.write().expect("MockCatalog lock poisoned");
		let key = (self.tenant_id, binding.local_table_id);
		let captured = inner.by_id.get(&key).is_some_and(|current| {
			current.table == binding.table && current.schema_generation == binding.schema_generation
		});
		if captured {
			inner.by_id.remove(&key);
			inner
				.by_ref
				.retain(|(tenant_id, _), id| *tenant_id != self.tenant_id || *id != key.1);
			inner.descriptors.remove(&key);
			inner
				.materialization_certificates
				.remove(&(self.tenant_id, binding.table));
		}
		Ok(())
	}
}

impl From<WendelonTenantId> for TenantId {
	fn from(value: WendelonTenantId) -> Self {
		Self(value.get())
	}
}

pub(crate) fn wendelon_tenant_id(tenant_id: TenantId) -> WendelonTenantId {
	WendelonTenantId::new(tenant_id.0)
}

pub(crate) fn sorted_descriptors_for_tenant(
	descriptors: impl IntoIterator<Item = nilket_primitives::schema::TableSchemaDescriptor>,
) -> Vec<nilket_primitives::schema::TableSchemaDescriptor> {
	let mut descriptors = descriptors.into_iter().collect::<Vec<_>>();
	descriptors.sort_by(|left, right| {
		left.namespace
			.cmp(&right.namespace)
			.then_with(|| left.table_name.cmp(&right.table_name))
			.then_with(|| left.schema_generation.cmp(&right.schema_generation))
			.then_with(|| left.table_object_id.cmp(&right.table_object_id))
	});
	descriptors
}

pub(crate) fn table_name(table: &TableRef) -> String {
	match &table.schema {
		Some(schema) => format!("{schema}.{}", table.table),
		None => table.table.clone(),
	}
}

fn bump_next_table_id(inner: &mut MockCatalogInner, table_id: TableId) {
	inner.next_table_id = inner
		.next_table_id
		.max(table_id.0.checked_add(1).expect("TableId overflow"));
}

fn mock_table_identity(
	name: &TableRef,
	schema: &Schema,
	row_identity: &CreateTableRowIdentity,
	local_table_id: TableId,
) -> Result<(TableObjectId, PhysicalDescriptorFingerprint), CatalogError> {
	let mut object_id = [0_u8; 16];
	object_id[8..].copy_from_slice(&local_table_id.0.to_be_bytes());
	let table_object_id = TableObjectId::new(object_id);

	let descriptor = create_table_descriptor(name, schema, row_identity, table_object_id)?;

	Ok((table_object_id, descriptor.physical_descriptor_fingerprint))
}

fn create_table_descriptor(
	name: &TableRef,
	schema: &Schema,
	row_identity: &CreateTableRowIdentity,
	table_object_id: TableObjectId,
) -> Result<TableSchemaDescriptor, CatalogError> {
	let row_identity_policy = create_table_row_identity_policy(name, schema, row_identity)?;
	TableSchemaDescriptor::new_with_layout(
		table_object_id,
		1,
		name.schema.as_deref().unwrap_or("default"),
		&name.table,
		schema,
		row_identity_policy,
		LocalityPolicy::default_table_spread(),
		RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.map_err(|error| CatalogError::FingerprintResolution {
		message: error.to_string(),
	})
}

pub(crate) fn create_table_row_identity_policy(
	table: &TableRef,
	schema: &Schema,
	row_identity: &CreateTableRowIdentity,
) -> Result<RowIdentityPolicy, CatalogError> {
	match row_identity {
		CreateTableRowIdentity::AppendOnly => Ok(RowIdentityPolicy::AppendOnly),
		CreateTableRowIdentity::PrimaryKey { column } => {
			schema
				.index_of(column)
				.map_err(|_| CatalogError::SchemaMismatch {
					table: table_name(table),
				})?;
			Ok(RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single(
				column.as_str(),
			)))
		}
	}
}

fn table_row_identity(
	schema: &Schema,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> Result<TableRowIdentity, CatalogError> {
	match &descriptor.row_identity_policy {
		RowIdentityPolicy::AppendOnly => Ok(TableRowIdentity::AppendOnly),
		RowIdentityPolicy::PrimaryKey(primary_key) => {
			let [column] = primary_key.columns.as_slice() else {
				return Ok(TableRowIdentity::Unsupported);
			};
			let ordinal =
				schema
					.index_of(column)
					.map_err(|_| CatalogError::FingerprintResolution {
						message: format!(
							"primary key column {column:?} missing from descriptor schema"
						),
					})?;
			Ok(TableRowIdentity::PrimaryKey {
				column: column.clone(),
				ordinal: ColumnOrdinal(u32::try_from(ordinal).expect("column ordinal overflow")),
			})
		}
		RowIdentityPolicy::AppendOnlyContentHash => Ok(TableRowIdentity::Unsupported),
	}
}

fn pbc_eligible_columns(schema: &Schema) -> HashSet<ColumnOrdinal> {
	schema
		.fields()
		.iter()
		.enumerate()
		.filter_map(|(ordinal, field)| {
			is_pbc_eligible_type(field.data_type()).then_some(ColumnOrdinal(
				u32::try_from(ordinal).expect("column ordinal overflow"),
			))
		})
		.collect()
}

fn validate_logical_column_metadata(
	schema: &Schema,
	logical_types: LogicalTypeResolver<'_>,
) -> Result<(), CatalogError> {
	for field in schema.fields() {
		decode_column_logical_type_with_resolver(field, logical_types).map_err(|error| {
			CatalogError::FingerprintResolution {
				message: error.to_string(),
			}
		})?;
	}
	Ok(())
}

fn primary_key_columns(
	schema: &Schema,
	descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
) -> Result<HashSet<ColumnOrdinal>, CatalogError> {
	descriptor
		.primary_key_descriptor()
		.map(|primary_key| {
			primary_key
				.columns
				.iter()
				.map(|column| {
					let ordinal = schema.index_of(column).map_err(|_| {
						CatalogError::FingerprintResolution {
							message: format!(
								"primary key column {column:?} missing from descriptor schema"
							),
						}
					})?;
					Ok(ColumnOrdinal(
						u32::try_from(ordinal).expect("column ordinal overflow"),
					))
				})
				.collect()
		})
		.unwrap_or_else(|| Ok(HashSet::new()))
}

fn is_pbc_eligible_type(data_type: &DataType) -> bool {
	matches!(
		data_type,
		DataType::Boolean
			| DataType::Int32
			| DataType::Int64
			| DataType::Float32
			| DataType::Float64
			| DataType::Utf8
			| DataType::LargeUtf8
	)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::distributed::budget::ByteCount;
	use arrow::datatypes::{DataType, Field, Schema};
	use nilket_primitives::schema::{
		LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy,
		TableObjectId, TableSchemaDescriptor,
	};

	#[tokio::test]
	async fn mock_catalog_resolves_descriptor_identity_by_name_and_id() {
		let descriptor = descriptor();
		let mut catalog = MockCatalog::new();
		catalog
			.register_descriptor(TableId(7), descriptor.clone())
			.expect("register descriptor");

		let by_id = catalog
			.resolve_table_id(TableId(7))
			.await
			.expect("resolve id");
		let by_unqualified = catalog
			.resolve_table(&TableRef::new("orders"))
			.await
			.expect("resolve unqualified");
		let by_qualified = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve qualified");

		assert_eq!(by_id.table, descriptor.table_object_id);
		assert_eq!(
			by_unqualified.fingerprint,
			descriptor.physical_descriptor_fingerprint
		);
		assert_eq!(
			by_qualified.fingerprint,
			descriptor.physical_descriptor_fingerprint
		);
		assert!(by_id.primary_key_columns.contains(&ColumnOrdinal(0)));
	}

	#[tokio::test]
	async fn descriptor_sidecar_facts_populate_table_optimizer_facts() {
		let descriptor = descriptor();
		let binding = TableBinding::from_descriptor_with_optimizer_facts(
			TableId(9),
			&descriptor,
			Some(descriptor_optimizer_facts(
				&descriptor,
				Some(4_096),
				Some(1_000),
			)),
		)
		.expect("binding with optimizer facts");

		assert_eq!(
			binding.optimizer_facts,
			TableOptimizerFacts {
				byte_upper_bound: Some(ByteCount::new(4_096)),
				row_upper_bound: Some(RowCount::new(1_000)),
				column_ndv: Default::default(),
				column_range: Default::default(),
				column_range_distributions: Default::default(),
				column_heavy_hitters: Default::default(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			}
		);
	}

	#[test]
	fn unique_key_proofs_are_ordered_non_null_and_separate_from_estimates() {
		let descriptor = descriptor();
		let schema = Arc::new(Schema::new(vec![
			Field::new("left", DataType::Int64, false),
			Field::new("estimate_only", DataType::Int64, false),
			Field::new("right", DataType::Int32, false),
		]));
		let mut binding = TableBinding::new(
			TableId(9),
			descriptor.table_object_id,
			descriptor.physical_descriptor_fingerprint,
			schema,
		);
		let composite = UniqueKeyProof::verified_snapshot(vec![ColumnOrdinal(2), ColumnOrdinal(0)])
			.expect("ordered proof");

		binding
			.replace_unique_key_evidence(vec![composite.clone()])
			.expect("attach proof");
		binding.optimizer_facts.column_ndv.insert(
			ColumnOrdinal(1),
			DistinctCountFact::Approx {
				estimate: 1_000,
				rel_err_ppm: 10_000,
			},
		);

		assert_eq!(
			binding
				.unique_key_proof(&[ColumnOrdinal(2), ColumnOrdinal(0)])
				.expect("verified proof"),
			&composite
		);
		assert!(
			binding.unique_key_proof(&[ColumnOrdinal(1)]).is_none(),
			"estimated NDV is optimizer evidence, never a semantic proof"
		);
		assert!(
			UniqueKeyProof::verified_snapshot(vec![ColumnOrdinal(0), ColumnOrdinal(0)]).is_none()
		);

		let nullable_schema = Arc::new(Schema::new(vec![Field::new(
			"nullable",
			DataType::Int64,
			true,
		)]));
		let mut nullable_binding = TableBinding::new(
			TableId(10),
			descriptor.table_object_id,
			descriptor.physical_descriptor_fingerprint,
			nullable_schema,
		);
		nullable_binding
			.replace_unique_key_evidence(vec![
				UniqueKeyProof::verified_snapshot(vec![ColumnOrdinal(0)]).expect("proof shape"),
			])
			.expect_err("nullable proof component must fail closed");
	}

	#[tokio::test]
	async fn mismatched_facts_default_to_unknown() {
		let descriptor = descriptor();
		let stale_descriptor = descriptor_with_identity(0xCB, descriptor.schema_generation);
		for stale_facts in [
			DescriptorOptimizerFacts {
				physical_descriptor_fingerprint: stale_descriptor.physical_descriptor_fingerprint,
				..descriptor_optimizer_facts(&descriptor, Some(1_024), Some(10))
			},
			DescriptorOptimizerFacts {
				schema_generation: descriptor.schema_generation + 1,
				..descriptor_optimizer_facts(&descriptor, Some(1_024), Some(10))
			},
		] {
			let binding = TableBinding::from_descriptor_with_optimizer_facts(
				TableId(9),
				&descriptor,
				Some(stale_facts),
			)
			.expect("binding with stale facts");

			assert_eq!(binding.optimizer_facts, TableOptimizerFacts::default());
		}
	}

	#[tokio::test]
	async fn known_empty_sidecar_normalizes_to_zero_bytes() {
		let descriptor = descriptor();
		let binding = TableBinding::from_descriptor_with_optimizer_facts(
			TableId(9),
			&descriptor,
			Some(descriptor_optimizer_facts(&descriptor, None, Some(0))),
		)
		.expect("binding with empty facts");

		assert_eq!(
			binding.optimizer_facts,
			TableOptimizerFacts {
				byte_upper_bound: Some(ByteCount::ZERO),
				row_upper_bound: Some(RowCount::new(0)),
				column_ndv: Default::default(),
				column_range: Default::default(),
				column_range_distributions: Default::default(),
				column_heavy_hitters: Default::default(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			}
		);
	}

	#[test]
	fn descriptor_sync_drops_invalid_range_distribution_storage_facts() {
		let descriptor = descriptor();
		let lower = nilket_primitives::schema::encode_signed_optimizer_fact_scalar(0, 4).unwrap();
		let upper = nilket_primitives::schema::encode_signed_optimizer_fact_scalar(100, 4).unwrap();
		let invalid_facts = vec![
			nilket_primitives::schema::ColumnRangeDistributionFact {
				column_ordinal: 99,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				non_null_count: 10,
				rank_error_ppm: 10_000,
				buckets: vec![nilket_primitives::schema::RangeDistributionBucket {
					lower: lower.clone(),
					upper: upper.clone(),
					count: 10,
				}],
			},
			nilket_primitives::schema::ColumnRangeDistributionFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT64,
				non_null_count: 10,
				rank_error_ppm: 10_000,
				buckets: vec![nilket_primitives::schema::RangeDistributionBucket {
					lower: vec![0; 8],
					upper: vec![1; 8],
					count: 10,
				}],
			},
			nilket_primitives::schema::ColumnRangeDistributionFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				non_null_count: 10,
				rank_error_ppm: 10_000,
				buckets: vec![nilket_primitives::schema::RangeDistributionBucket {
					lower: upper.clone(),
					upper: lower.clone(),
					count: 10,
				}],
			},
			nilket_primitives::schema::ColumnRangeDistributionFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				non_null_count: 10,
				rank_error_ppm: 10_000,
				buckets: vec![nilket_primitives::schema::RangeDistributionBucket {
					lower: lower.clone(),
					upper: upper.clone(),
					count: 11,
				}],
			},
		];
		let facts = descriptor_optimizer_facts_from_storage(
			StorageTableOptimizerFacts {
				table_object_id: descriptor.table_object_id,
				schema_generation: descriptor.schema_generation,
				physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
				producer_epoch: 17,
				row_upper_bound: Some(12),
				column_ndv: Vec::new(),
				column_range: Vec::new(),
				column_range_distributions: invalid_facts,
				column_heavy_hitters: Vec::new(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			},
			&descriptor,
		)
		.expect("storage facts map");

		assert!(facts.column_range_distributions.is_empty());
		assert!(
			facts
				.for_descriptor(&descriptor)
				.column_range_distributions
				.is_empty()
		);
	}

	#[test]
	fn descriptor_sync_drops_invalid_zero_duplicate_or_over_base_heavy_hitter_fact() {
		let descriptor = descriptor();
		let valid_key =
			nilket_primitives::schema::encode_signed_optimizer_fact_scalar(42, 4).unwrap();
		let invalid_facts = vec![
			nilket_primitives::schema::ColumnHeavyHitterFact {
				column_ordinal: 99,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				entries: vec![nilket_primitives::schema::ColumnHeavyHitterEntry {
					value_key: valid_key.clone(),
					frequency: 1,
				}],
			},
			nilket_primitives::schema::ColumnHeavyHitterFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_UINT32,
				entries: vec![nilket_primitives::schema::ColumnHeavyHitterEntry {
					value_key: vec![0, 0, 0, 1],
					frequency: 1,
				}],
			},
			nilket_primitives::schema::ColumnHeavyHitterFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				entries: vec![nilket_primitives::schema::ColumnHeavyHitterEntry {
					value_key: valid_key.clone(),
					frequency: 0,
				}],
			},
			nilket_primitives::schema::ColumnHeavyHitterFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				entries: vec![
					nilket_primitives::schema::ColumnHeavyHitterEntry {
						value_key: valid_key.clone(),
						frequency: 1,
					},
					nilket_primitives::schema::ColumnHeavyHitterEntry {
						value_key: valid_key.clone(),
						frequency: 1,
					},
				],
			},
			nilket_primitives::schema::ColumnHeavyHitterFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				entries: vec![nilket_primitives::schema::ColumnHeavyHitterEntry {
					value_key: valid_key,
					frequency: 13,
				}],
			},
		];
		let facts = descriptor_optimizer_facts_from_storage(
			StorageTableOptimizerFacts {
				table_object_id: descriptor.table_object_id,
				schema_generation: descriptor.schema_generation,
				physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
				producer_epoch: 17,
				row_upper_bound: Some(12),
				column_ndv: Vec::new(),
				column_range: Vec::new(),
				column_range_distributions: Vec::new(),
				column_heavy_hitters: invalid_facts,
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			},
			&descriptor,
		)
		.expect("storage facts map");

		assert!(facts.column_heavy_hitters.is_empty());
		assert!(
			facts
				.for_descriptor(&descriptor)
				.column_heavy_hitters
				.is_empty()
		);
	}

	#[test]
	fn descriptor_sync_drops_invalid_column_group_ndv_storage_facts() {
		let descriptor = descriptor();
		let invalid_facts = vec![
			nilket_primitives::schema::ColumnGroupNdvFact {
				column_ordinals: vec![1],
				distinct: StorageNdvFact::Exact { count: 1 },
			},
			nilket_primitives::schema::ColumnGroupNdvFact {
				column_ordinals: vec![1, 99],
				distinct: StorageNdvFact::Exact { count: 1 },
			},
			nilket_primitives::schema::ColumnGroupNdvFact {
				column_ordinals: vec![1, 1],
				distinct: StorageNdvFact::Exact { count: 1 },
			},
			nilket_primitives::schema::ColumnGroupNdvFact {
				column_ordinals: vec![1, 2],
				distinct: StorageNdvFact::Exact { count: 0 },
			},
		];
		let facts = descriptor_optimizer_facts_from_storage(
			StorageTableOptimizerFacts {
				table_object_id: descriptor.table_object_id,
				schema_generation: descriptor.schema_generation,
				physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
				producer_epoch: 17,
				row_upper_bound: Some(12),
				column_ndv: Vec::new(),
				column_range: Vec::new(),
				column_range_distributions: Vec::new(),
				column_heavy_hitters: Vec::new(),
				column_group_top_k: Default::default(),
				column_group_ndv: invalid_facts,
			},
			&descriptor,
		)
		.expect("storage facts map");

		assert!(facts.column_group_ndv.is_empty());
		assert!(
			facts
				.for_descriptor(&descriptor)
				.column_group_ndv
				.is_empty()
		);
	}

	#[test]
	fn produced_ndv_never_writes_hard_bound() {
		let descriptor = descriptor();
		let facts = descriptor_optimizer_facts_from_storage(
			StorageTableOptimizerFacts {
				table_object_id: descriptor.table_object_id,
				schema_generation: descriptor.schema_generation,
				physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
				producer_epoch: 17,
				row_upper_bound: None,
				column_ndv: vec![nilket_primitives::schema::ColumnNdvFact {
					column_ordinal: 1,
					distinct: StorageNdvFact::Exact { count: 4 },
				}],
				column_range: Vec::new(),
				column_range_distributions: Vec::new(),
				column_heavy_hitters: Vec::new(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			},
			&descriptor,
		)
		.expect("storage facts map");

		assert_eq!(facts.materialized_byte_upper_bound, None);
		assert_eq!(facts.row_upper_bound, None);
		let table_facts = facts.for_descriptor(&descriptor);
		assert_eq!(table_facts.byte_upper_bound, None);
		assert_eq!(table_facts.row_upper_bound, None);
		assert_eq!(
			table_facts.column_ndv.get(&ColumnOrdinal(1)),
			Some(&DistinctCountFact::Exact(4))
		);
	}

	#[test]
	fn storage_optimizer_facts_map_hard_row_bound() {
		let descriptor = descriptor();
		let facts = descriptor_optimizer_facts_from_storage(
			StorageTableOptimizerFacts {
				table_object_id: descriptor.table_object_id,
				schema_generation: descriptor.schema_generation,
				physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
				producer_epoch: 17,
				row_upper_bound: Some(12),
				column_ndv: Vec::new(),
				column_range: Vec::new(),
				column_range_distributions: Vec::new(),
				column_heavy_hitters: Vec::new(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			},
			&descriptor,
		)
		.expect("storage facts map");

		assert_eq!(facts.materialized_byte_upper_bound, None);
		assert_eq!(facts.row_upper_bound, Some(RowCount::new(12)));
		let table_facts = facts.for_descriptor(&descriptor);
		assert_eq!(table_facts.byte_upper_bound, None);
		assert_eq!(table_facts.row_upper_bound, Some(RowCount::new(12)));
	}

	#[test]
	fn storage_optimizer_facts_known_empty_normalizes_to_zero_bytes() {
		let descriptor = descriptor();
		let facts = descriptor_optimizer_facts_from_storage(
			StorageTableOptimizerFacts {
				table_object_id: descriptor.table_object_id,
				schema_generation: descriptor.schema_generation,
				physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
				producer_epoch: 17,
				row_upper_bound: Some(0),
				column_ndv: Vec::new(),
				column_range: Vec::new(),
				column_range_distributions: Vec::new(),
				column_heavy_hitters: Vec::new(),
				column_group_top_k: Default::default(),
				column_group_ndv: Default::default(),
			},
			&descriptor,
		)
		.expect("storage facts map");

		assert_eq!(facts.materialized_byte_upper_bound, None);
		assert_eq!(facts.row_upper_bound, Some(RowCount::new(0)));
		let table_facts = facts.for_descriptor(&descriptor);
		assert_eq!(table_facts.byte_upper_bound, Some(ByteCount::ZERO));
		assert_eq!(table_facts.row_upper_bound, Some(RowCount::new(0)));
	}

	#[test]
	fn descriptor_identity_mismatch_drops_fact() {
		let descriptor = descriptor();
		let stale_descriptor = descriptor_with_identity(0xCB, descriptor.schema_generation);
		let facts = StorageTableOptimizerFacts {
			table_object_id: descriptor.table_object_id,
			schema_generation: descriptor.schema_generation + 1,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			producer_epoch: 17,
			row_upper_bound: Some(12),
			column_ndv: vec![nilket_primitives::schema::ColumnNdvFact {
				column_ordinal: 1,
				distinct: StorageNdvFact::Exact { count: 4 },
			}],
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		};
		assert_eq!(
			descriptor_optimizer_facts_from_storage(facts, &descriptor),
			None
		);

		let facts = StorageTableOptimizerFacts {
			table_object_id: descriptor.table_object_id,
			schema_generation: descriptor.schema_generation,
			physical_descriptor_fingerprint: stale_descriptor.physical_descriptor_fingerprint,
			producer_epoch: 17,
			row_upper_bound: Some(12),
			column_ndv: vec![nilket_primitives::schema::ColumnNdvFact {
				column_ordinal: 1,
				distinct: StorageNdvFact::Exact { count: 4 },
			}],
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		};
		assert_eq!(
			descriptor_optimizer_facts_from_storage(facts, &descriptor),
			None
		);
	}

	fn descriptor() -> TableSchemaDescriptor {
		descriptor_with_identity(0xCA, 3)
	}

	fn descriptor_with_identity(id_byte: u8, generation: u64) -> TableSchemaDescriptor {
		named_descriptor_with_identity(id_byte, generation, "bench", "orders")
	}

	fn descriptor_optimizer_facts(
		descriptor: &TableSchemaDescriptor,
		materialized_bytes: Option<u64>,
		rows: Option<u64>,
	) -> DescriptorOptimizerFacts {
		DescriptorOptimizerFacts {
			schema_generation: descriptor.schema_generation,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			manifest_epoch: 11,
			materialized_byte_upper_bound: materialized_bytes.map(ByteCount::new),
			row_upper_bound: rows.map(RowCount::new),
			column_ndv: Vec::new(),
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		}
	}

	fn named_descriptor_with_identity(
		id_byte: u8,
		generation: u64,
		namespace: &str,
		table_name: &str,
	) -> TableSchemaDescriptor {
		let schema = Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("amount", DataType::Int32, true),
			Field::new("region", DataType::Utf8, true),
		]);

		TableSchemaDescriptor::new(
			TableObjectId::new([id_byte; 16]),
			generation,
			namespace,
			table_name,
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor")
	}
}
