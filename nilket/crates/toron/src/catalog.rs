use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::distributed::budget::{
	ByteCount, QueryBudget, TenantBudgetPolicy, TenantDescriptorSyncAccountant,
};
use crate::distributed::task_telemetry::RowCount;
use crate::error::{CatalogError, StorageError};
use crate::ir::{
	ColumnOrdinal, CreateTableRowIdentity, LogicalTypeRegistry, LogicalTypeResolver,
	LogicalTypeSpec, ScalarLiteralKey, TableId, decode_column_logical_type_with_resolver,
};
use crate::storage::TenantId;
use nilket_primitives::integration::compute::{
	DropOperationId, LogicalTypeDefinition, SchemaGeneration, SchemaIntentId,
};
use nilket_primitives::schema::{
	LocalityPolicy, MultiRowLayoutDescriptor, NdvFact as StorageNdvFact,
	PhysicalDescriptorFingerprint, PrimaryKeyDescriptor, RecordLayoutPolicy, RowIdentityPolicy,
	SchemaEvolutionPolicy, TableObjectId, TableOptimizerFacts as StorageTableOptimizerFacts,
	TableSchemaDescriptor, TenantId as WendelonTenantId,
};
use wendelon_client::{
	Client, ClientError, CtasExpectedBinding, CtasIntentFingerprint, CtasOperationId,
	CtasSagaEntry, CtasSagaMutation, CtasSagaPhase, CtasSagaResponse, CtasTerminalCause,
	SchemaUpdateReceipt, TableSchemaUpdateRequest,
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
	fn matches_create_identity(&self, row_identity: &CreateTableRowIdentity) -> bool {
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

#[async_trait::async_trait]
trait SchemaUpdateClient: Send + Sync {
	async fn submit_table_schema_update(
		&self,
		request: TableSchemaUpdateRequest,
	) -> Result<SchemaUpdateReceipt, ClientError>;

	async fn mutate_ctas_saga(
		&self,
		mutation: CtasSagaMutation,
	) -> Result<CtasSagaResponse, ClientError> {
		let _ = mutation;
		Err(ClientError::Io(std::io::Error::new(
			std::io::ErrorKind::Unsupported,
			"schema client does not implement CTAS sagas",
		)))
	}

	async fn resolve_ctas_saga(
		&self,
		tenant_id: WendelonTenantId,
		operation_id: CtasOperationId,
	) -> Result<CtasSagaResponse, ClientError> {
		let _ = (tenant_id, operation_id);
		Err(ClientError::Io(std::io::Error::new(
			std::io::ErrorKind::Unsupported,
			"schema client does not implement CTAS saga resolution",
		)))
	}

	async fn ctas_decision(
		&self,
		proposal: &wendelon_client::CtasProposal,
	) -> Result<wendelon_client::ProposalResponse, ClientError> {
		let _ = proposal;
		Err(ClientError::Io(std::io::Error::new(
			std::io::ErrorKind::Unsupported,
			"schema client does not implement ParentDecisions CTAS",
		)))
	}

	async fn ctas_chunk_write(
		&self,
		tenant_id: WendelonTenantId,
		descriptor: &TableSchemaDescriptor,
		payload: arrow::record_batch::RecordBatch,
		options: wendelon_client::WriteOptions,
		credential: wendelon_client::CtasChunkCredential,
	) -> Result<wendelon_client::TableWriteReceipt, ClientError> {
		let _ = (tenant_id, descriptor, payload, options, credential);
		Err(ClientError::Io(std::io::Error::new(
			std::io::ErrorKind::Unsupported,
			"schema client does not implement ParentDecisions CTAS chunks",
		)))
	}
}

#[async_trait::async_trait]
impl SchemaUpdateClient for Client {
	async fn submit_table_schema_update(
		&self,
		request: TableSchemaUpdateRequest,
	) -> Result<SchemaUpdateReceipt, ClientError> {
		Client::submit_table_schema_update(self, request).await
	}

	async fn mutate_ctas_saga(
		&self,
		mutation: CtasSagaMutation,
	) -> Result<CtasSagaResponse, ClientError> {
		Client::mutate_ctas_saga(self, mutation).await
	}

	async fn resolve_ctas_saga(
		&self,
		tenant_id: WendelonTenantId,
		operation_id: CtasOperationId,
	) -> Result<CtasSagaResponse, ClientError> {
		Client::resolve_ctas_saga(self, tenant_id, operation_id).await
	}

	async fn ctas_decision(
		&self,
		proposal: &wendelon_client::CtasProposal,
	) -> Result<wendelon_client::ProposalResponse, ClientError> {
		Client::ctas_decision(self, proposal).await
	}

	async fn ctas_chunk_write(
		&self,
		tenant_id: WendelonTenantId,
		descriptor: &TableSchemaDescriptor,
		payload: arrow::record_batch::RecordBatch,
		options: wendelon_client::WriteOptions,
		credential: wendelon_client::CtasChunkCredential,
	) -> Result<wendelon_client::TableWriteReceipt, ClientError> {
		Client::ctas_chunk_write(self, tenant_id, descriptor, payload, options, credential).await
	}
}

#[async_trait::async_trait]
trait DescriptorSyncClient: Send + Sync {
	async fn list_logical_type_definitions(
		&self,
		tenant_id: WendelonTenantId,
	) -> Result<Vec<LogicalTypeDefinition>, ClientError>;

	async fn get_table_schema_descriptor(
		&self,
		tenant_id: WendelonTenantId,
		namespace: &str,
		table_name: &str,
	) -> Result<Option<nilket_primitives::schema::TableSchemaDescriptor>, ClientError>;

	async fn get_table_optimizer_facts(
		&self,
		tenant_id: WendelonTenantId,
		namespace: &str,
		table_name: &str,
		descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<Option<nilket_primitives::schema::TableOptimizerFacts>, ClientError>;

	async fn list_table_schema_descriptors(
		&self,
		tenant_id: WendelonTenantId,
	) -> Result<Vec<nilket_primitives::schema::TableSchemaDescriptor>, ClientError>;
}

#[async_trait::async_trait]
impl DescriptorSyncClient for Client {
	async fn list_logical_type_definitions(
		&self,
		tenant_id: WendelonTenantId,
	) -> Result<Vec<LogicalTypeDefinition>, ClientError> {
		Client::list_logical_type_definitions(self, tenant_id).await
	}

	async fn get_table_schema_descriptor(
		&self,
		tenant_id: WendelonTenantId,
		namespace: &str,
		table_name: &str,
	) -> Result<Option<nilket_primitives::schema::TableSchemaDescriptor>, ClientError> {
		Client::get_table_schema_descriptor(self, tenant_id, namespace, table_name).await
	}

	async fn get_table_optimizer_facts(
		&self,
		tenant_id: WendelonTenantId,
		namespace: &str,
		table_name: &str,
		descriptor: &nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<Option<nilket_primitives::schema::TableOptimizerFacts>, ClientError> {
		Client::get_table_optimizer_facts(self, tenant_id, namespace, table_name, descriptor).await
	}

	async fn list_table_schema_descriptors(
		&self,
		tenant_id: WendelonTenantId,
	) -> Result<Vec<nilket_primitives::schema::TableSchemaDescriptor>, ClientError> {
		self.inner()
			.list_table_schema_descriptors(tenant_id)
			.await
			.map_err(ClientError::from)
	}
}

#[derive(Default)]
pub struct DescriptorSyncMetrics {
	success: AtomicU64,
	not_found: AtomicU64,
	throttled: AtomicU64,
	error: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DescriptorSyncMetricSnapshot {
	pub success: u64,
	pub not_found: u64,
	pub throttled: u64,
	pub error: u64,
}

impl DescriptorSyncMetrics {
	pub fn snapshot(&self) -> DescriptorSyncMetricSnapshot {
		DescriptorSyncMetricSnapshot {
			success: self.success.load(Ordering::Relaxed),
			not_found: self.not_found.load(Ordering::Relaxed),
			throttled: self.throttled.load(Ordering::Relaxed),
			error: self.error.load(Ordering::Relaxed),
		}
	}

	fn record_success(&self) {
		self.success.fetch_add(1, Ordering::Relaxed);
	}

	fn record_not_found(&self) {
		self.not_found.fetch_add(1, Ordering::Relaxed);
	}

	fn record_throttled(&self) {
		self.throttled.fetch_add(1, Ordering::Relaxed);
	}

	fn record_error(&self) {
		self.error.fetch_add(1, Ordering::Relaxed);
	}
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DescriptorSyncKey {
	tenant_id: TenantId,
	namespace: String,
	table_name: String,
}

impl DescriptorSyncKey {
	fn from_table(tenant_id: TenantId, table: &TableRef) -> Self {
		Self {
			tenant_id,
			namespace: table
				.schema
				.clone()
				.unwrap_or_else(|| "default".to_string()),
			table_name: table.table.clone(),
		}
	}

	fn table_ref(&self) -> TableRef {
		TableRef::with_schema(self.namespace.clone(), self.table_name.clone())
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DescriptorSyncOutcome {
	Synced,
	NotFound,
	Throttled,
	Failed(String),
}

struct DescriptorSyncFlight {
	outcome: Mutex<Option<DescriptorSyncOutcome>>,
	notify: Notify,
}

impl DescriptorSyncFlight {
	fn new() -> Self {
		Self {
			outcome: Mutex::new(None),
			notify: Notify::new(),
		}
	}

	async fn wait(&self) -> DescriptorSyncOutcome {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			if let Some(outcome) = self
				.outcome
				.lock()
				.expect("descriptor sync flight poisoned")
				.clone()
			{
				return outcome;
			}
			notified.as_mut().await;
		}
	}
}

struct DescriptorSyncFlights {
	accountant: TenantDescriptorSyncAccountant,
	inflight: Mutex<HashMap<DescriptorSyncKey, Arc<DescriptorSyncFlight>>>,
}

impl DescriptorSyncFlights {
	fn new(accountant: TenantDescriptorSyncAccountant) -> Self {
		Self {
			accountant,
			inflight: Mutex::new(HashMap::new()),
		}
	}

	fn join_or_own(self: &Arc<Self>, key: DescriptorSyncKey) -> DescriptorSyncParticipant {
		let mut inflight = self
			.inflight
			.lock()
			.expect("descriptor sync flights poisoned");
		if let Some(flight) = inflight.get(&key) {
			return DescriptorSyncParticipant::Waiter(Arc::clone(flight));
		}

		let flight = Arc::new(DescriptorSyncFlight::new());
		inflight.insert(key.clone(), Arc::clone(&flight));
		DescriptorSyncParticipant::Owner(DescriptorSyncOwner {
			flights: Arc::clone(self),
			key,
			flight,
			completed: false,
		})
	}

	fn finish(
		&self,
		key: &DescriptorSyncKey,
		flight: &Arc<DescriptorSyncFlight>,
		outcome: DescriptorSyncOutcome,
	) {
		*flight
			.outcome
			.lock()
			.expect("descriptor sync flight poisoned") = Some(outcome);
		let mut inflight = self
			.inflight
			.lock()
			.expect("descriptor sync flights poisoned");
		if inflight
			.get(key)
			.is_some_and(|current| Arc::ptr_eq(current, flight))
		{
			inflight.remove(key);
		}
		flight.notify.notify_waiters();
	}
}

enum DescriptorSyncParticipant {
	Owner(DescriptorSyncOwner),
	Waiter(Arc<DescriptorSyncFlight>),
}

struct DescriptorSyncOwner {
	flights: Arc<DescriptorSyncFlights>,
	key: DescriptorSyncKey,
	flight: Arc<DescriptorSyncFlight>,
	completed: bool,
}

impl DescriptorSyncOwner {
	fn finish(mut self, outcome: DescriptorSyncOutcome) {
		self.flights.finish(&self.key, &self.flight, outcome);
		self.completed = true;
	}
}

impl Drop for DescriptorSyncOwner {
	fn drop(&mut self) {
		if !self.completed {
			self.flights.finish(
				&self.key,
				&self.flight,
				DescriptorSyncOutcome::Failed(
					"descriptor sync failed: owner cancelled".to_string(),
				),
			);
		}
	}
}

pub struct WendelonCatalog {
	client: Option<Arc<dyn SchemaUpdateClient>>,
	descriptor_sync_client: Option<Arc<dyn DescriptorSyncClient>>,
	descriptor_sync_flights: Option<Arc<DescriptorSyncFlights>>,
	descriptor_sync_metrics: Arc<DescriptorSyncMetrics>,
	descriptor_refresh_metrics: Arc<DescriptorRefreshMetrics>,
	tenant_id: TenantId,
	registry: Arc<WendelonDescriptorRegistry>,
}

impl Default for WendelonCatalog {
	fn default() -> Self {
		Self {
			client: None,
			descriptor_sync_client: None,
			descriptor_sync_flights: None,
			descriptor_sync_metrics: Arc::new(DescriptorSyncMetrics::default()),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
			tenant_id: TenantId(1),
			registry: Arc::new(WendelonDescriptorRegistry::default()),
		}
	}
}

#[derive(Default)]
pub struct WendelonDescriptorRegistry {
	inner: RwLock<WendelonDescriptorState>,
}

/// Wendelon ADR 0118 D6: what completing a finalized DROP by identity did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinalizedDropCompletion {
	/// The captured entry named the dropped object and is removed.
	Removed,
	/// No local entry remains under the captured id: nothing to remove.
	AlreadyAbsent,
	/// The captured id names another object now: left intact.
	Rebound,
}

struct WendelonDescriptorState {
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
	logical_types: HashMap<TenantId, LogicalTypeRegistry>,
	next_table_id: u64,
}

impl Default for WendelonDescriptorState {
	fn default() -> Self {
		Self {
			by_ref: HashMap::new(),
			by_id: HashMap::new(),
			descriptors: HashMap::new(),
			provisional: HashMap::new(),
			logical_types: HashMap::new(),
			next_table_id: 1,
		}
	}
}

impl WendelonDescriptorRegistry {
	pub fn from_descriptors(
		descriptors: impl IntoIterator<
			Item = (TableId, nilket_primitives::schema::TableSchemaDescriptor),
		>,
	) -> Result<Self, CatalogError> {
		Self::from_descriptors_for_tenant(TenantId(1), descriptors)
	}

	pub fn from_descriptors_for_tenant(
		tenant_id: TenantId,
		descriptors: impl IntoIterator<
			Item = (TableId, nilket_primitives::schema::TableSchemaDescriptor),
		>,
	) -> Result<Self, CatalogError> {
		Self::from_descriptors_for_tenant_with_facts(
			tenant_id,
			descriptors
				.into_iter()
				.map(|(table_id, descriptor)| (table_id, descriptor, None)),
		)
	}

	pub fn from_descriptors_for_tenant_with_facts(
		tenant_id: TenantId,
		descriptors: impl IntoIterator<
			Item = (
				TableId,
				nilket_primitives::schema::TableSchemaDescriptor,
				Option<DescriptorOptimizerFacts>,
			),
		>,
	) -> Result<Self, CatalogError> {
		let registry = Self::default();
		for (table_id, descriptor, optimizer_facts) in descriptors {
			registry.register_descriptor_for_tenant_with_facts(
				tenant_id,
				table_id,
				descriptor,
				optimizer_facts,
			)?;
		}
		Ok(registry)
	}

	pub fn from_tenant_descriptors(
		descriptors: impl IntoIterator<
			Item = (
				TenantId,
				TableId,
				nilket_primitives::schema::TableSchemaDescriptor,
			),
		>,
	) -> Result<Self, CatalogError> {
		Self::from_tenant_descriptors_with_facts(
			descriptors
				.into_iter()
				.map(|(tenant_id, table_id, descriptor)| (tenant_id, table_id, descriptor, None)),
		)
	}

	pub fn from_tenant_descriptors_with_facts(
		descriptors: impl IntoIterator<
			Item = (
				TenantId,
				TableId,
				nilket_primitives::schema::TableSchemaDescriptor,
				Option<DescriptorOptimizerFacts>,
			),
		>,
	) -> Result<Self, CatalogError> {
		let registry = Self::default();
		for (tenant_id, table_id, descriptor, optimizer_facts) in descriptors {
			if tenant_id.0 == 0 {
				return Err(CatalogError::AdminFailed {
					message: "descriptor bootstrap tenant_id 0 is reserved".to_string(),
				});
			}
			if table_id.0 == 0 {
				return Err(CatalogError::AdminFailed {
					message: "descriptor bootstrap table_id 0 is reserved".to_string(),
				});
			}
			let table_ref = TableRef::with_schema(&descriptor.namespace, &descriptor.table_name);
			let unqualified_ref = TableRef::new(&descriptor.table_name);
			let mut state = registry
				.inner
				.write()
				.expect("WendelonDescriptorRegistry lock poisoned");
			if state.by_id.contains_key(&(tenant_id, table_id)) {
				return Err(CatalogError::AdminFailed {
					message: format!(
						"duplicate descriptor bootstrap table_id {} for tenant {}",
						table_id.0, tenant_id.0
					),
				});
			}
			if state.by_ref.contains_key(&(tenant_id, table_ref.clone())) {
				return Err(CatalogError::AdminFailed {
					message: format!(
						"duplicate descriptor bootstrap table {} for tenant {}",
						table_name(&table_ref),
						tenant_id.0
					),
				});
			}
			let resolver = state
				.logical_types
				.get(&tenant_id)
				.map(LogicalTypeResolver::with_registry)
				.unwrap_or_else(LogicalTypeResolver::seed_only);
			let binding = TableBinding::from_descriptor_with_logical_types_and_optimizer_facts(
				table_id,
				&descriptor,
				resolver,
				optimizer_facts,
			)?;
			insert_wendelon_descriptor_locked(
				&mut state,
				tenant_id,
				table_ref,
				Some(unqualified_ref),
				table_id,
				binding,
				descriptor,
			)?;
		}
		Ok(registry)
	}

	pub fn register_descriptor_for_tenant(
		&self,
		tenant_id: TenantId,
		table_id: TableId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<(), CatalogError> {
		self.register_descriptor_for_tenant_with_facts(tenant_id, table_id, descriptor, None)
	}

	pub fn register_descriptor_for_tenant_with_facts(
		&self,
		tenant_id: TenantId,
		table_id: TableId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
		optimizer_facts: Option<DescriptorOptimizerFacts>,
	) -> Result<(), CatalogError> {
		let table_ref = TableRef::with_schema(&descriptor.namespace, &descriptor.table_name);
		let unqualified_ref = TableRef::new(&descriptor.table_name);
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let resolver = state
			.logical_types
			.get(&tenant_id)
			.map(LogicalTypeResolver::with_registry)
			.unwrap_or_else(LogicalTypeResolver::seed_only);
		let binding = TableBinding::from_descriptor_with_logical_types_and_optimizer_facts(
			table_id,
			&descriptor,
			resolver,
			optimizer_facts,
		)?;
		insert_wendelon_descriptor_locked(
			&mut state,
			tenant_id,
			table_ref,
			Some(unqualified_ref),
			table_id,
			binding,
			descriptor,
		)
	}

	pub fn sync_descriptor_for_tenant(
		&self,
		tenant_id: TenantId,
		requested: &TableRef,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<TableBinding, CatalogError> {
		self.sync_descriptor_for_tenant_with_facts(tenant_id, requested, descriptor, None)
	}

	pub fn sync_descriptor_for_tenant_with_facts(
		&self,
		tenant_id: TenantId,
		requested: &TableRef,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
		optimizer_facts: Option<DescriptorOptimizerFacts>,
	) -> Result<TableBinding, CatalogError> {
		let table_ref = canonical_table_ref(requested);
		let namespace = table_ref
			.schema
			.as_deref()
			.expect("canonical table ref has schema");
		if descriptor.namespace != namespace || descriptor.table_name != table_ref.table {
			return Err(CatalogError::AdminFailed {
				message: format!(
					"descriptor sync failed: requested {}, got {}.{}",
					table_name(&table_ref),
					descriptor.namespace,
					descriptor.table_name
				),
			});
		}

		let unqualified_ref = TableRef::new(&descriptor.table_name);
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let logical_types = state
			.logical_types
			.get(&tenant_id)
			.cloned()
			.unwrap_or_default();
		let resolver = LogicalTypeResolver::with_registry(&logical_types);

		if let Some(existing_table_id) = state.by_ref.get(&(tenant_id, table_ref.clone())).copied()
		{
			let existing = state
				.by_id
				.get(&(tenant_id, existing_table_id))
				.cloned()
				.ok_or_else(|| CatalogError::TableNotFound {
					table: table_name(&table_ref),
				})?;
			let candidate = TableBinding::from_descriptor_with_logical_types_and_optimizer_facts(
				existing_table_id,
				&descriptor,
				resolver,
				optimizer_facts,
			)?;
			if same_descriptor_identity(&existing, &candidate) {
				if existing.optimizer_facts != candidate.optimizer_facts {
					state
						.by_id
						.insert((tenant_id, existing_table_id), candidate.clone());
					state
						.descriptors
						.insert((tenant_id, existing_table_id), descriptor);
					state
						.by_ref
						.entry((tenant_id, unqualified_ref))
						.or_insert(existing_table_id);
					return Ok(candidate);
				}
				return Ok(existing);
			}
			return Err(CatalogError::AdminFailed {
				message: format!(
					"descriptor sync failed: table {} already exists with a different descriptor identity",
					table_name(&table_ref)
				),
			});
		}

		let table_id = allocate_wendelon_table_id_locked(&mut state);
		let binding = TableBinding::from_descriptor_with_logical_types_and_optimizer_facts(
			table_id,
			&descriptor,
			resolver,
			optimizer_facts,
		)?;
		insert_wendelon_descriptor_locked(
			&mut state,
			tenant_id,
			table_ref,
			Some(unqualified_ref),
			table_id,
			binding.clone(),
			descriptor,
		)?;
		Ok(binding)
	}

	pub fn sync_latest_descriptor_for_tenant(
		&self,
		tenant_id: TenantId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<TableBinding, CatalogError> {
		self.sync_latest_descriptor_for_tenant_with_facts(tenant_id, descriptor, None)
	}

	pub fn sync_latest_descriptor_for_tenant_with_facts(
		&self,
		tenant_id: TenantId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
		optimizer_facts: Option<DescriptorOptimizerFacts>,
	) -> Result<TableBinding, CatalogError> {
		let table_ref = TableRef::with_schema(&descriptor.namespace, &descriptor.table_name);
		let unqualified_ref = TableRef::new(&descriptor.table_name);
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let logical_types = state
			.logical_types
			.get(&tenant_id)
			.cloned()
			.unwrap_or_default();
		let resolver = LogicalTypeResolver::with_registry(&logical_types);

		if let Some(existing_table_id) = state.by_ref.get(&(tenant_id, table_ref.clone())).copied()
		{
			let existing = state
				.by_id
				.get(&(tenant_id, existing_table_id))
				.cloned()
				.ok_or_else(|| CatalogError::TableNotFound {
					table: table_name(&table_ref),
				})?;
			let binding = TableBinding::from_descriptor_with_logical_types_and_optimizer_facts(
				existing_table_id,
				&descriptor,
				resolver,
				optimizer_facts,
			)?;
			if existing.table != binding.table {
				return Err(CatalogError::AdminFailed {
					message: format!(
						"descriptor list sync failed: table {} already exists with a different table_object_id",
						table_name(&table_ref)
					),
				});
			}
			state
				.by_id
				.insert((tenant_id, existing_table_id), binding.clone());
			state
				.descriptors
				.insert((tenant_id, existing_table_id), descriptor);
			state
				.by_ref
				.entry((tenant_id, unqualified_ref))
				.or_insert(existing_table_id);
			return Ok(binding);
		}

		let table_id = allocate_wendelon_table_id_locked(&mut state);
		let binding = TableBinding::from_descriptor_with_logical_types_and_optimizer_facts(
			table_id,
			&descriptor,
			resolver,
			optimizer_facts,
		)?;
		insert_wendelon_descriptor_locked(
			&mut state,
			tenant_id,
			table_ref,
			Some(unqualified_ref),
			table_id,
			binding.clone(),
			descriptor,
		)?;
		Ok(binding)
	}

	pub fn register_logical_type_for_tenant(
		&self,
		tenant_id: TenantId,
		definition: LogicalTypeDefinition,
	) -> Result<(), CatalogError> {
		self.register_logical_types_for_tenant(tenant_id, [definition])
	}

	pub fn register_logical_types_for_tenant(
		&self,
		tenant_id: TenantId,
		definitions: impl IntoIterator<Item = LogicalTypeDefinition>,
	) -> Result<(), CatalogError> {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let mut registry = state
			.logical_types
			.get(&tenant_id)
			.cloned()
			.unwrap_or_default();
		for definition in definitions {
			registry.register_definition(definition).map_err(|error| {
				CatalogError::AdminFailed {
					message: error.to_string(),
				}
			})?;
		}
		state.logical_types.insert(tenant_id, registry);
		Ok(())
	}

	pub fn logical_type_registry(&self, tenant_id: TenantId) -> LogicalTypeRegistry {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		state
			.logical_types
			.get(&tenant_id)
			.cloned()
			.unwrap_or_default()
	}

	pub fn resolve_logical_type_by_name(
		&self,
		tenant_id: TenantId,
		name: &str,
	) -> Option<crate::ir::LogicalTypeSpec> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let registry = state.logical_types.get(&tenant_id)?;
		LogicalTypeResolver::with_registry(registry).spec_by_name(name)
	}

	pub fn resolve_durable_logical_type_by_name(
		&self,
		tenant_id: TenantId,
		name: &str,
	) -> Option<LogicalTypeSpec> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let registry = state.logical_types.get(&tenant_id)?;
		LogicalTypeResolver::durable_only(registry).spec_by_name(name)
	}

	pub fn resolve_table(
		&self,
		tenant_id: TenantId,
		table: &TableRef,
	) -> Result<TableBinding, CatalogError> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let table_id = state
			.by_ref
			.get(&(tenant_id, table.clone()))
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table),
			})?;
		state
			.by_id
			.get(&(tenant_id, *table_id))
			.cloned()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: table_name(table),
			})
	}

	pub fn resolve_table_id(
		&self,
		tenant_id: TenantId,
		table: TableId,
	) -> Result<TableBinding, CatalogError> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		state
			.by_id
			.get(&(tenant_id, table))
			.cloned()
			.ok_or_else(|| CatalogError::TableNotFound {
				table: format!("{table:?}"),
			})
	}

	fn resolve_ctas_object(
		&self,
		tenant_id: TenantId,
		table_object_id: TableObjectId,
	) -> Result<TableBinding, CatalogError> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		state
			.by_id
			.iter()
			.find_map(|((entry_tenant, _), binding)| {
				(*entry_tenant == tenant_id && binding.table == table_object_id)
					.then(|| binding.clone())
			})
			.or_else(|| {
				state
					.provisional
					.iter()
					.find_map(|((entry_tenant, _), (binding, _))| {
						(*entry_tenant == tenant_id && binding.table == table_object_id)
							.then(|| binding.clone())
					})
			})
			.ok_or_else(|| CatalogError::TableNotFound {
				table: format!("{table_object_id:?}"),
			})
	}

	pub fn descriptor(
		&self,
		tenant_id: TenantId,
		table: TableId,
	) -> Result<nilket_primitives::schema::TableSchemaDescriptor, StorageError> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		state
			.descriptors
			.get(&(tenant_id, table))
			.cloned()
			.or_else(|| {
				state
					.provisional
					.get(&(tenant_id, table))
					.map(|(_, descriptor)| descriptor.clone())
			})
			.ok_or(StorageError::TableNotFound { table })
	}

	pub fn descriptor_snapshot_for_tenant(
		&self,
		tenant_id: TenantId,
	) -> Vec<nilket_primitives::schema::TableSchemaDescriptor> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		sorted_descriptors_for_tenant(state.descriptors.iter().filter_map(
			|((entry_tenant, _), descriptor)| {
				(*entry_tenant == tenant_id).then(|| descriptor.clone())
			},
		))
	}

	fn try_resolve_table(&self, tenant_id: TenantId, table: &TableRef) -> Option<TableBinding> {
		let state = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let table_id = state.by_ref.get(&(tenant_id, table.clone()))?;
		state.by_id.get(&(tenant_id, *table_id)).cloned()
	}

	fn allocate_table_id(&self) -> TableId {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		while state
			.by_id
			.keys()
			.chain(state.provisional.keys())
			.any(|(_, table_id)| *table_id == TableId(state.next_table_id))
		{
			state.next_table_id = state
				.next_table_id
				.checked_add(1)
				.expect("TableId overflow");
		}
		let table_id = TableId(state.next_table_id);
		state.next_table_id = state
			.next_table_id
			.checked_add(1)
			.expect("TableId overflow");
		table_id
	}

	fn install_ctas_provisional(
		&self,
		tenant_id: TenantId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<TableBinding, CatalogError> {
		if let Ok(binding) = self.resolve_ctas_object(tenant_id, descriptor.table_object_id) {
			return Ok(binding);
		}
		if let Some(binding) = self
			.inner
			.read()
			.expect("WendelonDescriptorRegistry lock poisoned")
			.provisional
			.values()
			.find_map(|(binding, _)| {
				(binding.table == descriptor.table_object_id).then(|| binding.clone())
			}) {
			return Ok(binding);
		}
		let table_id = self.allocate_table_id();
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let logical_types = state
			.logical_types
			.get(&tenant_id)
			.cloned()
			.unwrap_or_default();
		let binding = TableBinding::from_descriptor_with_logical_types(
			table_id,
			&descriptor,
			LogicalTypeResolver::with_registry(&logical_types),
		)?;
		state
			.provisional
			.insert((tenant_id, table_id), (binding.clone(), descriptor));
		Ok(binding)
	}

	fn publish_ctas_provisional(
		&self,
		tenant_id: TenantId,
		name: &TableRef,
		table_object_id: TableObjectId,
	) -> Result<(TableBinding, Option<TableBinding>), CatalogError> {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let key = state
			.provisional
			.iter()
			.find_map(|(key, (binding, _))| {
				(key.0 == tenant_id && binding.table == table_object_id).then_some(*key)
			})
			.ok_or_else(|| CatalogError::AdminFailed {
				message: "published CTAS provisional descriptor is absent locally".to_string(),
			})?;
		let (binding, descriptor) = state
			.provisional
			.remove(&key)
			.expect("provisional key selected above");
		let prior = state
			.by_ref
			.get(&(tenant_id, name.clone()))
			.and_then(|table_id| state.by_id.get(&(tenant_id, *table_id)))
			.cloned();
		state.by_id.insert(key, binding.clone());
		state.descriptors.insert(key, descriptor);
		state.by_ref.insert((tenant_id, name.clone()), key.1);
		if name.schema.is_some() {
			state
				.by_ref
				.insert((tenant_id, TableRef::new(name.table.clone())), key.1);
		}
		Ok((binding, prior))
	}

	fn install_ctas_retired(
		&self,
		tenant_id: TenantId,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<TableBinding, CatalogError> {
		if let Ok(binding) = self.resolve_ctas_object(tenant_id, descriptor.table_object_id) {
			return Ok(binding);
		}
		let table_id = self.allocate_table_id();
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let logical_types = state
			.logical_types
			.get(&tenant_id)
			.cloned()
			.unwrap_or_default();
		let binding = TableBinding::from_descriptor_with_logical_types(
			table_id,
			&descriptor,
			LogicalTypeResolver::with_registry(&logical_types),
		)?;
		state.by_id.insert((tenant_id, table_id), binding.clone());
		state.descriptors.insert((tenant_id, table_id), descriptor);
		Ok(binding)
	}

	fn discard_ctas_provisional(&self, tenant_id: TenantId, table_object_id: TableObjectId) {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		state.provisional.retain(|(entry_tenant, _), (binding, _)| {
			*entry_tenant != tenant_id || binding.table != table_object_id
		});
	}

	fn retire_ctas_object(&self, tenant_id: TenantId, table_object_id: TableObjectId) {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let retired_ids = state
			.by_id
			.iter()
			.filter_map(|((entry_tenant, table_id), binding)| {
				(*entry_tenant == tenant_id && binding.table == table_object_id)
					.then_some(*table_id)
			})
			.collect::<Vec<_>>();
		for table_id in &retired_ids {
			state.by_id.remove(&(tenant_id, *table_id));
			state.descriptors.remove(&(tenant_id, *table_id));
			state.provisional.remove(&(tenant_id, *table_id));
		}
		state.by_ref.retain(|(entry_tenant, _), table_id| {
			*entry_tenant != tenant_id || !retired_ids.contains(table_id)
		});
	}

	fn insert_descriptor(
		&self,
		tenant_id: TenantId,
		name: TableRef,
		binding: TableBinding,
		descriptor: nilket_primitives::schema::TableSchemaDescriptor,
	) -> Result<(), CatalogError> {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		if state.by_ref.contains_key(&(tenant_id, name.clone())) {
			return Err(CatalogError::TableAlreadyExists {
				table: table_name(&name),
			});
		}
		let unqualified_ref = name
			.schema
			.is_some()
			.then(|| TableRef::new(name.table.clone()));
		insert_wendelon_descriptor_locked(
			&mut state,
			tenant_id,
			name,
			unqualified_ref,
			binding.local_table_id,
			binding,
			descriptor,
		)
	}

	/// Wendelon ADR 0118 D6: completes a DROP whose storage drop is authoritative,
	/// by its captured identity, under one write lock: the local entry `table` is
	/// removed only if it still names the dropped object at its generation. It never
	/// resolves a name. After the authoritative success a missing entry, or one
	/// that names another object, is left as it is (any fresh binding stays intact)
	/// and the original DROP finishes. A missing entry is never read as evidence of
	/// a durable drop: this is called only after the storage drop answered.
	pub fn complete_finalized_drop(
		&self,
		tenant_id: TenantId,
		table: TableId,
		operation_id: DropOperationId,
	) -> FinalizedDropCompletion {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		match state.by_id.get(&(tenant_id, table)) {
			None => FinalizedDropCompletion::AlreadyAbsent,
			Some(binding)
				if binding.table != operation_id.table_object_id
					|| binding.schema_generation != operation_id.schema_generation.get() =>
			{
				FinalizedDropCompletion::Rebound
			}
			Some(_) => {
				state.by_id.remove(&(tenant_id, table));
				state.by_ref.retain(|(entry_tenant, _), table_id| {
					*entry_tenant != tenant_id || *table_id != table
				});
				state.descriptors.remove(&(tenant_id, table));
				FinalizedDropCompletion::Removed
			}
		}
	}

	pub fn remove_table(&self, table: TableId) -> Result<TableBinding, CatalogError> {
		self.remove_table_for_tenant(TenantId(1), table)
	}

	pub fn remove_table_for_tenant(
		&self,
		tenant_id: TenantId,
		table: TableId,
	) -> Result<TableBinding, CatalogError> {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let binding =
			state
				.by_id
				.remove(&(tenant_id, table))
				.ok_or_else(|| CatalogError::TableNotFound {
					table: format!("{table:?}"),
				})?;
		state
			.by_ref
			.retain(|(entry_tenant, _), table_id| *entry_tenant != tenant_id || *table_id != table);
		state.descriptors.remove(&(tenant_id, table));
		Ok(binding)
	}

	pub fn invalidate_descriptor_for_tenant(
		&self,
		tenant_id: TenantId,
		table: TableId,
	) -> Option<InvalidatedDescriptor> {
		let mut state = self
			.inner
			.write()
			.expect("WendelonDescriptorRegistry lock poisoned");
		let binding = state.by_id.remove(&(tenant_id, table))?;
		state.descriptors.remove(&(tenant_id, table));
		let mut refs = Vec::new();
		state.by_ref.retain(|(entry_tenant, table_ref), table_id| {
			let remove = *entry_tenant == tenant_id && *table_id == table;
			if remove {
				refs.push(table_ref.clone());
			}
			!remove
		});
		Some(InvalidatedDescriptor {
			table_id: table,
			table_object_id: binding.table,
			fingerprint: binding.fingerprint,
			refs,
		})
	}
}

fn insert_wendelon_descriptor_locked(
	state: &mut WendelonDescriptorState,
	tenant_id: TenantId,
	table_ref: TableRef,
	unqualified_ref: Option<TableRef>,
	table_id: TableId,
	binding: TableBinding,
	descriptor: nilket_primitives::schema::TableSchemaDescriptor,
) -> Result<(), CatalogError> {
	if state.by_ref.contains_key(&(tenant_id, table_ref.clone()))
		|| state.by_id.contains_key(&(tenant_id, table_id))
	{
		return Err(CatalogError::TableAlreadyExists {
			table: table_name(&table_ref),
		});
	}

	state.by_ref.insert((tenant_id, table_ref), table_id);
	if let Some(unqualified_ref) = unqualified_ref {
		state
			.by_ref
			.entry((tenant_id, unqualified_ref))
			.or_insert(table_id);
	}
	state.by_id.insert((tenant_id, table_id), binding);
	state.descriptors.insert((tenant_id, table_id), descriptor);
	bump_next_wendelon_table_id(state, table_id);
	Ok(())
}

fn allocate_wendelon_table_id_locked(state: &mut WendelonDescriptorState) -> TableId {
	while state
		.by_id
		.keys()
		.any(|(_, table_id)| *table_id == TableId(state.next_table_id))
	{
		state.next_table_id = state
			.next_table_id
			.checked_add(1)
			.expect("TableId overflow");
	}
	let table_id = TableId(state.next_table_id);
	state.next_table_id = state
		.next_table_id
		.checked_add(1)
		.expect("TableId overflow");
	table_id
}

fn same_descriptor_identity(existing: &TableBinding, candidate: &TableBinding) -> bool {
	existing.table == candidate.table
		&& existing.schema_generation == candidate.schema_generation
		&& existing.fingerprint == candidate.fingerprint
		&& existing.schema.as_ref() == candidate.schema.as_ref()
}

fn default_descriptor_sync_flights() -> Arc<DescriptorSyncFlights> {
	Arc::new(DescriptorSyncFlights::new(
		TenantDescriptorSyncAccountant::new(TenantBudgetPolicy::from_query_budget(
			// Explicit test constant (ADR 462); config-derived budgets are the
			// named follow-on.
			QueryBudget::test_default(),
		)),
	))
}

impl WendelonCatalog {
	pub fn from_descriptors(
		descriptors: impl IntoIterator<
			Item = (TableId, nilket_primitives::schema::TableSchemaDescriptor),
		>,
	) -> Result<Self, CatalogError> {
		Ok(Self {
			registry: Arc::new(WendelonDescriptorRegistry::from_descriptors(descriptors)?),
			..Self::default()
		})
	}

	pub fn from_descriptors_with_optimizer_facts(
		descriptors: impl IntoIterator<
			Item = (
				TableId,
				nilket_primitives::schema::TableSchemaDescriptor,
				Option<DescriptorOptimizerFacts>,
			),
		>,
	) -> Result<Self, CatalogError> {
		Ok(Self {
			registry: Arc::new(
				WendelonDescriptorRegistry::from_descriptors_for_tenant_with_facts(
					TenantId(1),
					descriptors,
				)?,
			),
			..Self::default()
		})
	}

	pub fn with_client(
		client: Arc<Client>,
		tenant_id: impl Into<TenantId>,
		descriptors: impl IntoIterator<
			Item = (TableId, nilket_primitives::schema::TableSchemaDescriptor),
		>,
	) -> Result<Self, CatalogError> {
		let tenant_id = tenant_id.into();
		let schema_update_client: Arc<dyn SchemaUpdateClient> = client.clone();
		let descriptor_sync_client: Arc<dyn DescriptorSyncClient> = client.clone();
		Ok(Self {
			client: Some(schema_update_client),
			descriptor_sync_client: Some(descriptor_sync_client),
			descriptor_sync_flights: Some(default_descriptor_sync_flights()),
			descriptor_sync_metrics: Arc::new(DescriptorSyncMetrics::default()),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
			tenant_id,
			registry: Arc::new(WendelonDescriptorRegistry::from_descriptors_for_tenant(
				tenant_id,
				descriptors,
			)?),
		})
	}

	pub fn with_client_and_registry(
		client: Arc<Client>,
		tenant_id: TenantId,
		registry: Arc<WendelonDescriptorRegistry>,
	) -> Self {
		Self::with_client_and_registry_and_descriptor_sync_accountant(
			client,
			tenant_id,
			registry,
			TenantDescriptorSyncAccountant::new(TenantBudgetPolicy::from_query_budget(
				QueryBudget::test_default(),
			)),
		)
	}

	pub fn with_client_and_registry_and_descriptor_sync_accountant(
		client: Arc<Client>,
		tenant_id: TenantId,
		registry: Arc<WendelonDescriptorRegistry>,
		descriptor_sync_accountant: TenantDescriptorSyncAccountant,
	) -> Self {
		let descriptor_sync_client: Arc<dyn DescriptorSyncClient> = client.clone();
		let schema_update_client: Arc<dyn SchemaUpdateClient> = client;
		Self {
			client: Some(schema_update_client),
			descriptor_sync_client: Some(descriptor_sync_client),
			descriptor_sync_flights: Some(Arc::new(DescriptorSyncFlights::new(
				descriptor_sync_accountant,
			))),
			descriptor_sync_metrics: Arc::new(DescriptorSyncMetrics::default()),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
			tenant_id,
			registry,
		}
	}

	pub fn descriptor_registry(&self) -> Arc<WendelonDescriptorRegistry> {
		self.registry.clone()
	}

	pub fn descriptor_sync_metrics(&self) -> Arc<DescriptorSyncMetrics> {
		Arc::clone(&self.descriptor_sync_metrics)
	}

	pub fn descriptor_refresh_metrics(&self) -> Arc<DescriptorRefreshMetrics> {
		Arc::clone(&self.descriptor_refresh_metrics)
	}

	async fn resolve_table_after_local_miss(
		&self,
		table: &TableRef,
	) -> Result<TableBinding, CatalogError> {
		let Some(client) = self.descriptor_sync_client.as_ref() else {
			return Err(CatalogError::TableNotFound {
				table: table_name(table),
			});
		};
		let Some(flights) = self.descriptor_sync_flights.as_ref() else {
			return Err(CatalogError::TableNotFound {
				table: table_name(table),
			});
		};

		let key = DescriptorSyncKey::from_table(self.tenant_id, table);
		let table_ref = key.table_ref();
		match Arc::clone(flights).join_or_own(key.clone()) {
			DescriptorSyncParticipant::Owner(owner) => {
				self.resolve_table_sync_owner(client, owner, key).await
			}
			DescriptorSyncParticipant::Waiter(flight) => match flight.wait().await {
				DescriptorSyncOutcome::Synced => {
					self.registry.resolve_table(self.tenant_id, &table_ref)
				}
				DescriptorSyncOutcome::NotFound => Err(CatalogError::TableNotFound {
					table: table_name(&table_ref),
				}),
				DescriptorSyncOutcome::Throttled => Err(descriptor_sync_resource_exhausted()),
				DescriptorSyncOutcome::Failed(message) => {
					Err(CatalogError::AdminFailed { message })
				}
			},
		}
	}

	async fn resolve_table_sync_owner(
		&self,
		client: &Arc<dyn DescriptorSyncClient>,
		owner: DescriptorSyncOwner,
		key: DescriptorSyncKey,
	) -> Result<TableBinding, CatalogError> {
		let table_ref = key.table_ref();
		let reservation = match owner.flights.accountant.try_reserve(self.tenant_id) {
			Ok(reservation) => reservation,
			Err(_) => {
				self.descriptor_sync_metrics.record_throttled();
				owner.finish(DescriptorSyncOutcome::Throttled);
				return Err(descriptor_sync_resource_exhausted());
			}
		};

		let wendelon_tenant = wendelon_tenant_id(self.tenant_id);
		let logical_types_result = client.list_logical_type_definitions(wendelon_tenant).await;
		let descriptor_result = match logical_types_result {
			Ok(definitions) => match self
				.registry
				.register_logical_types_for_tenant(self.tenant_id, definitions)
			{
				Ok(()) => client
					.get_table_schema_descriptor(wendelon_tenant, &key.namespace, &key.table_name)
					.await
					.map_err(|error| error.to_string()),
				Err(error) => Err(error.to_string()),
			},
			Err(error) => Err(error.to_string()),
		};

		let result = match descriptor_result {
			Ok(Some(descriptor)) => {
				let optimizer_facts = client
					.get_table_optimizer_facts(
						wendelon_tenant,
						&key.namespace,
						&key.table_name,
						&descriptor,
					)
					.await
					.ok()
					.flatten()
					.and_then(|facts| descriptor_optimizer_facts_from_storage(facts, &descriptor));
				self.registry
					.sync_descriptor_for_tenant_with_facts(
						self.tenant_id,
						&table_ref,
						descriptor,
						optimizer_facts,
					)
					.map_err(|error| descriptor_sync_admin_failed(&table_ref, error))
			}
			Ok(None) => Err(CatalogError::TableNotFound {
				table: table_name(&table_ref),
			}),
			Err(error) => Err(descriptor_sync_admin_failed(&table_ref, error)),
		};
		drop(reservation);

		match result {
			Ok(binding) => {
				self.descriptor_sync_metrics.record_success();
				owner.finish(DescriptorSyncOutcome::Synced);
				Ok(binding)
			}
			Err(CatalogError::TableNotFound { table }) => {
				self.descriptor_sync_metrics.record_not_found();
				owner.finish(DescriptorSyncOutcome::NotFound);
				Err(CatalogError::TableNotFound { table })
			}
			Err(error) => {
				self.descriptor_sync_metrics.record_error();
				let message = match &error {
					CatalogError::AdminFailed { message } => message.clone(),
					other => {
						format!(
							"descriptor sync failed for {}: {other}",
							table_name(&table_ref)
						)
					}
				};
				owner.finish(DescriptorSyncOutcome::Failed(message));
				Err(error)
			}
		}
	}
}

#[async_trait::async_trait]
impl Catalog for WendelonCatalog {
	fn scoped(self: Arc<Self>, tenant_id: TenantId) -> Arc<dyn Catalog> {
		Arc::new(Self {
			client: self.client.clone(),
			descriptor_sync_client: self.descriptor_sync_client.clone(),
			descriptor_sync_flights: self.descriptor_sync_flights.clone(),
			descriptor_sync_metrics: Arc::clone(&self.descriptor_sync_metrics),
			descriptor_refresh_metrics: Arc::clone(&self.descriptor_refresh_metrics),
			tenant_id,
			registry: Arc::clone(&self.registry),
		})
	}

	fn descriptor_refresh_metrics(&self) -> Arc<DescriptorRefreshMetrics> {
		Arc::clone(&self.descriptor_refresh_metrics)
	}

	async fn resolve_table(&self, table: &TableRef) -> Result<TableBinding, CatalogError> {
		match self.registry.resolve_table(self.tenant_id, table) {
			Ok(binding) => Ok(binding),
			Err(CatalogError::TableNotFound { .. }) => {
				self.resolve_table_after_local_miss(table).await
			}
			Err(error) => Err(error),
		}
	}

	async fn resolve_table_local(&self, table: &TableRef) -> Result<TableBinding, CatalogError> {
		self.registry.resolve_table(self.tenant_id, table)
	}

	async fn resolve_table_id(&self, table: TableId) -> Result<TableBinding, CatalogError> {
		self.registry.resolve_table_id(self.tenant_id, table)
	}

	async fn resolve_durable_logical_type_by_name(
		&self,
		name: &str,
	) -> Result<LogicalTypeSpec, CatalogError> {
		if let Some(spec) = self
			.registry
			.resolve_durable_logical_type_by_name(self.tenant_id, name)
		{
			return Ok(spec);
		}

		let Some(client) = self.descriptor_sync_client.as_ref() else {
			return Err(CatalogError::LogicalTypeNotFound {
				name: name.to_string(),
			});
		};
		let definitions = client
			.list_logical_type_definitions(wendelon_tenant_id(self.tenant_id))
			.await
			.map_err(|error| CatalogError::AdminFailed {
				message: error.to_string(),
			})?;
		self.registry
			.register_logical_types_for_tenant(self.tenant_id, definitions)?;
		self.registry
			.resolve_durable_logical_type_by_name(self.tenant_id, name)
			.ok_or_else(|| CatalogError::LogicalTypeNotFound {
				name: name.to_string(),
			})
	}

	fn logical_type_registry(&self) -> LogicalTypeRegistry {
		self.registry.logical_type_registry(self.tenant_id)
	}

	async fn refreshed_logical_type_registry(&self) -> Result<LogicalTypeRegistry, CatalogError> {
		let Some(client) = self.descriptor_sync_client.as_ref() else {
			return Ok(self.registry.logical_type_registry(self.tenant_id));
		};
		let definitions = client
			.list_logical_type_definitions(wendelon_tenant_id(self.tenant_id))
			.await
			.map_err(|error| CatalogError::AdminFailed {
				message: error.to_string(),
			})?;
		self.registry
			.register_logical_types_for_tenant(self.tenant_id, definitions)?;
		Ok(self.registry.logical_type_registry(self.tenant_id))
	}

	async fn refreshed_table_schema_descriptors(
		&self,
	) -> Result<Vec<nilket_primitives::schema::TableSchemaDescriptor>, CatalogError> {
		let Some(client) = self.descriptor_sync_client.as_ref() else {
			return Ok(self.registry.descriptor_snapshot_for_tenant(self.tenant_id));
		};
		self.refreshed_logical_type_registry().await?;
		let mut descriptors = client
			.list_table_schema_descriptors(wendelon_tenant_id(self.tenant_id))
			.await
			.map_err(|error| CatalogError::AdminFailed {
				message: error.to_string(),
			})?;
		descriptors = sorted_descriptors_for_tenant(descriptors);
		for descriptor in descriptors.iter().cloned() {
			self.registry
				.sync_latest_descriptor_for_tenant(self.tenant_id, descriptor)?;
		}
		Ok(descriptors)
	}

	async fn invalidate_table_descriptor(
		&self,
		table: TableId,
	) -> Result<Option<InvalidatedDescriptor>, CatalogError> {
		let invalidated = self
			.registry
			.invalidate_descriptor_for_tenant(self.tenant_id, table);
		if invalidated.is_some() {
			self.descriptor_refresh_metrics.record_invalidated();
		} else {
			self.descriptor_refresh_metrics.record_missing();
		}
		Ok(invalidated)
	}

	async fn resolve_pd_ctas(
		&self,
		op: [u8; 16],
	) -> Result<Option<wendelon_client::CtasChain>, CatalogError> {
		let client = self.pd_ctas_client()?;
		pd_resolve(client.as_ref(), wendelon_tenant_id(self.tenant_id), op).await
	}

	async fn run_pd_ctas(&self, request: PdCtasRequest) -> Result<PdCtasOutcome, CatalogError> {
		let client = self.pd_ctas_client()?;
		let client = client.as_ref();
		let tenant = wendelon_tenant_id(self.tenant_id);
		let (op, deadline) = (request.op, request.deadline);
		let row_identity_policy = create_table_row_identity_policy(
			&request.name,
			request.schema.as_ref(),
			&CreateTableRowIdentity::AppendOnly,
		)?;
		let descriptor = TableSchemaDescriptor::new_with_layout(
			TableObjectId::new(*Uuid::new_v4().as_bytes()),
			1,
			request.name.schema.as_deref().unwrap_or("default"),
			&request.name.table,
			request.schema.as_ref(),
			row_identity_policy,
			LocalityPolicy::default_table_spread(),
			RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default()),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.map_err(|error| CatalogError::FingerprintResolution {
			message: error.to_string(),
		})?;
		// The declaration commits to every chunk's canonical rows before Begin.
		let mut declared = Vec::with_capacity(request.chunks.len());
		for (at, chunk) in request.chunks.iter().enumerate() {
			let sequence_no = PD_CTAS_SEQUENCE_BASE + at as u64;
			declared.push(wendelon_client::ChunkDecl {
				sequence_no,
				rows: u32::try_from(chunk.num_rows()).map_err(|_| {
					CatalogError::ResourceExhausted {
						message: "a CTAS chunk exceeds u32 rows".to_string(),
					}
				})?,
				request_digest: wendelon_client::ctas_chunk_request_digest(
					tenant,
					&descriptor,
					op,
					sequence_no,
					chunk,
				)
				.map_err(|error| CatalogError::AdminFailed {
					message: format!("a CTAS chunk's digest: {error}"),
				})?,
			});
		}
		let declaration = wendelon_client::encode_declaration(&declared).map_err(|error| {
			CatalogError::ResourceExhausted {
				message: format!(
					"a ParentDecisions CTAS declares at most {} chunks: {error:?}",
					wendelon::consensus::decisions::ctas::CTAS_MAX_CHUNKS
				),
			}
		})?;
		tracing::info!(
			chunks = declared.len(),
			rows = declared
				.iter()
				.map(|chunk| u64::from(chunk.rows))
				.sum::<u64>(),
			"ParentDecisions CTAS declared"
		);
		// The owner's secret: drawn here, never logged, never in a command.
		let mut secret = [0u8; 32];
		aws_lc_rs::rand::fill(&mut secret).map_err(|_| CatalogError::AdminFailed {
			message: "no randomness for a CTAS owner secret".to_string(),
		})?;
		let commitment = wendelon_client::ctas_owner_commitment(&secret);
		// Every fresh effect is checked against the caller's deadline first;
		// an effect already sent when the deadline passes stays for recovery.
		let begun = pd_bounded(
			deadline,
			"Begin",
			pd_decide(
				client,
				wendelon_client::CtasProposal::Begin(wendelon_client::CtasBeginRequest {
					tenant,
					op,
					fingerprint: request.fingerprint,
					descriptor: descriptor.clone(),
					declaration,
					dispatch_hash: commitment,
				}),
			),
		)
		.await?;
		match begun {
			wendelon_client::DecisionResult::CtasBegun {
				replayed: false, ..
			} => {}
			// A replay: ours (a lost acknowledgement) or another client's winning
			// Begin under the same operation, whose status this one adopts.
			wendelon_client::DecisionResult::CtasBegun { replayed: true, .. } => {
				match pd_adopt(client, tenant, op, commitment, deadline).await? {
					PdAdopted::Own => {}
					PdAdopted::Outcome(outcome) => return Ok(outcome),
				}
			}
			wendelon_client::DecisionResult::Refused(wendelon_client::DecisionRefusal::Ctas(
				wendelon_client::CtasRefusal::NameBound,
			)) => return Ok(PdCtasOutcome::NameBound),
			other => {
				return Err(CatalogError::AdminFailed {
					message: format!("ParentDecisions CTAS Begin: {other:?}"),
				});
			}
		}
		let credential = wendelon_client::CtasChunkCredential { op, secret };
		let renew = || async {
			let renewal = pd_bounded(
				deadline,
				"renewal",
				pd_decide(
					client,
					wendelon_client::CtasProposal::Renew {
						tenant,
						op,
						epoch: 1,
						secret,
					},
				),
			)
			.await?;
			match renewal {
				wendelon_client::DecisionResult::CtasRenewed { .. } => Ok(()),
				other => Err(CatalogError::AdminFailed {
					message: format!(
						"ParentDecisions CTAS ownership lost ({other:?}); the operation stays for \
						 recovery"
					),
				}),
			}
		};
		// The owner renews on a fixed period for as long as it dispatches, also
		// while one chunk is in flight.
		let mut next_renewal = tokio::time::Instant::now() + request.renew_every;
		for (chunk, decl) in request.chunks.into_iter().zip(&declared) {
			pd_before_effect(deadline, "chunk dispatch")?;
			let options = wendelon_client::WriteOptions {
				await_finalization: true,
				deadline,
				operation_id: Some(nilket_primitives::schema::ClientWriteId {
					client_uuid: op,
					sequence_no: decl.sequence_no,
					idempotency_ttl_ms: 300_000,
					_pad: 0,
				}),
				..wendelon_client::WriteOptions::default()
			};
			let write = client.ctas_chunk_write(tenant, &descriptor, chunk, options, credential);
			tokio::pin!(write);
			let written = loop {
				tokio::select! {
					written = &mut write => break written,
					_ = tokio::time::sleep_until(next_renewal) => {
						renew().await?;
						next_renewal = tokio::time::Instant::now() + request.renew_every;
					}
				}
			};
			match written {
				Ok(_) => {}
				Err(error) if pd_chunk_refused(&error) => {
					// Abandonment is claimed only on its authoritative decision: a
					// takeover may already have made the chain terminal.
					let abandoned = pd_bounded(
						deadline,
						"Abandon",
						pd_decide(
							client,
							wendelon_client::CtasProposal::Abandon {
								tenant,
								op,
								epoch: 1,
								secret,
								cause: wendelon_client::CtasAbandonCause::ChunkInadmissible,
							},
						),
					)
					.await;
					return Err(CatalogError::AdminFailed {
						message: match abandoned {
							Err(abandon) => format!(
								"a CTAS chunk was refused ({error}); no abandonment is claimed: {abandon}"
							),
							Ok(wendelon_client::DecisionResult::CtasAbandoned { .. }) => format!(
								"a CTAS chunk was refused ({error}); the statement was abandoned \
								 unpublished"
							),
							Ok(other) => format!(
								"a CTAS chunk was refused ({error}); its Abandon was not applied \
								 ({other:?}): the operation's outcome is its recorded chain's"
							),
						},
					});
				}
				Err(error) => {
					return Err(CatalogError::AdminFailed {
						message: format!(
							"a CTAS chunk's outcome is unknown ({error}); the operation stays for \
							 recovery"
						),
					});
				}
			}
		}
		match pd_bounded(
			deadline,
			"Publish",
			pd_decide(
				client,
				wendelon_client::CtasProposal::Publish {
					tenant,
					op,
					epoch: 1,
					secret,
				},
			),
		)
		.await?
		{
			wendelon_client::DecisionResult::CtasPublished { .. } => Ok(PdCtasOutcome::Published),
			wendelon_client::DecisionResult::CtasConflict { .. } => Ok(PdCtasOutcome::NameBound),
			other => Err(CatalogError::AdminFailed {
				message: format!("ParentDecisions CTAS Publish: {other:?}"),
			}),
		}
	}

	async fn provision_ctas(
		&self,
		request: CtasProvisionRequest,
	) -> Result<CtasProvisionOutcome, CatalogError> {
		let client = self
			.client
			.as_ref()
			.ok_or_else(|| CatalogError::AdminFailed {
				message:
					"CTAS staged publication requires a configured Wendelon catalog admin client"
						.to_string(),
			})?;
		let table_object_id = TableObjectId::new(*Uuid::new_v4().as_bytes());
		let row_identity_policy = create_table_row_identity_policy(
			&request.name,
			request.schema.as_ref(),
			&request.row_identity,
		)?;
		let descriptor = TableSchemaDescriptor::new_with_layout(
			table_object_id,
			1,
			request.name.schema.as_deref().unwrap_or("default"),
			&request.name.table,
			request.schema.as_ref(),
			row_identity_policy,
			LocalityPolicy::default_table_spread(),
			RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default()),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.map_err(|error| CatalogError::FingerprintResolution {
			message: error.to_string(),
		})?;
		let response = client
			.mutate_ctas_saga(CtasSagaMutation::Provision {
				tenant_id: wendelon_tenant_id(self.tenant_id),
				operation_id: request.operation_id,
				intent_fingerprint: request.intent_fingerprint,
				descriptor,
				expected_binding: request.expected_binding,
				prior_descriptor: request.prior_descriptor,
				row_write_id: request.row_write_id,
				owner_epoch: request.owner_epoch,
				observed_now_ms: request.observed_now_ms,
				owner_lease_expires_at_ms: request.owner_lease_expires_at_ms,
				certificate: request.certificate,
			})
			.await
			.map_err(|error| CatalogError::AdminFailed {
				message: format!("provision CTAS saga: {error}"),
			})?;
		let entry = match response {
			CtasSagaResponse::Applied(entry) => entry,
			CtasSagaResponse::Rejected(reject) => {
				return Err(map_ctas_saga_reject("CTAS provision", reject));
			}
		};
		let binding = self
			.registry
			.install_ctas_provisional(self.tenant_id, entry.descriptor.clone())?;
		Ok(CtasProvisionOutcome { entry, binding })
	}

	async fn mutate_ctas_saga(
		&self,
		mutation: CtasSagaMutation,
	) -> Result<CtasSagaEntry, CatalogError> {
		let client = self
			.client
			.as_ref()
			.ok_or_else(|| CatalogError::AdminFailed {
				message:
					"CTAS staged publication requires a configured Wendelon catalog admin client"
						.to_string(),
			})?;
		let publishing = matches!(mutation, CtasSagaMutation::Publish { .. });
		let completing = matches!(mutation, CtasSagaMutation::Complete { .. });
		let discarding = matches!(
			mutation,
			CtasSagaMutation::Reclaim { .. } | CtasSagaMutation::RecordPublicationConflict { .. }
		);
		let response =
			client
				.mutate_ctas_saga(mutation)
				.await
				.map_err(|error| CatalogError::AdminFailed {
					message: format!("mutate CTAS saga: {error}"),
				})?;
		let entry = match response {
			CtasSagaResponse::Applied(entry) => entry,
			CtasSagaResponse::Rejected(reject) => {
				return Err(map_ctas_saga_reject("CTAS saga transition", reject));
			}
		};
		if publishing {
			let name =
				TableRef::with_schema(&entry.descriptor.namespace, &entry.descriptor.table_name);
			let _ = self.registry.publish_ctas_provisional(
				self.tenant_id,
				&name,
				entry.descriptor.table_object_id,
			)?;
		} else if discarding {
			self.registry
				.discard_ctas_provisional(self.tenant_id, entry.descriptor.table_object_id);
		}
		if completing
			&& let CtasExpectedBinding::Bound {
				table_object_id, ..
			} = entry.expected_binding
		{
			self.registry
				.retire_ctas_object(self.tenant_id, table_object_id);
		}
		Ok(entry)
	}

	async fn resolve_ctas_saga(
		&self,
		operation_id: CtasOperationId,
	) -> Result<Option<CtasSagaEntry>, CatalogError> {
		let client = self
			.client
			.as_ref()
			.ok_or_else(|| CatalogError::AdminFailed {
				message: "CTAS saga resolution requires a configured Wendelon catalog admin client"
					.to_string(),
			})?;
		let entry = match client
			.resolve_ctas_saga(wendelon_tenant_id(self.tenant_id), operation_id)
			.await
			.map_err(|error| CatalogError::AdminFailed {
				message: format!("resolve CTAS saga: {error}"),
			})? {
			CtasSagaResponse::Applied(entry) => entry,
			CtasSagaResponse::Rejected(wendelon_client::CtasSagaReject::NotFound) => {
				return Ok(None);
			}
			// Wendelon ADR 0120: definitive and before any proposal; the only
			// answer that sends the statement to the decision chain.
			CtasSagaResponse::Rejected(wendelon_client::CtasSagaReject::WrongDecisionMode) => {
				return Err(CatalogError::CtasUnderParentDecisions);
			}
			CtasSagaResponse::Rejected(reject) => {
				return Err(CatalogError::AdminFailed {
					message: format!("resolve CTAS saga rejected: {}", reject.code()),
				});
			}
		};
		match entry.phase {
			CtasSagaPhase::Provisioned
			| CtasSagaPhase::RowDispatched
			| CtasSagaPhase::RowsCommitted { .. } => {
				let _ = self
					.registry
					.install_ctas_provisional(self.tenant_id, entry.descriptor.clone())?;
			}
			CtasSagaPhase::Published | CtasSagaPhase::RetiringOld | CtasSagaPhase::Complete => {
				let binding = self
					.registry
					.install_ctas_provisional(self.tenant_id, entry.descriptor.clone())?;
				let name = TableRef::with_schema(
					&entry.descriptor.namespace,
					&entry.descriptor.table_name,
				);
				if self
					.registry
					.try_resolve_table(self.tenant_id, &name)
					.is_none_or(|current| current.table != binding.table)
				{
					let _ = self.registry.publish_ctas_provisional(
						self.tenant_id,
						&name,
						entry.descriptor.table_object_id,
					)?;
				}
			}
			CtasSagaPhase::Conflict | CtasSagaPhase::Reclaimed => {
				self.registry
					.discard_ctas_provisional(self.tenant_id, entry.descriptor.table_object_id);
			}
		}
		if matches!(
			entry.phase,
			CtasSagaPhase::Published | CtasSagaPhase::RetiringOld
		) && let Some(prior) = entry.prior_descriptor.clone()
		{
			let _ = self.registry.install_ctas_retired(self.tenant_id, prior)?;
		}
		Ok(Some(entry))
	}

	async fn resolve_ctas_object(
		&self,
		table_object_id: TableObjectId,
	) -> Result<TableBinding, CatalogError> {
		self.registry
			.resolve_ctas_object(self.tenant_id, table_object_id)
	}

	fn descriptor_for_ctas_binding(
		&self,
		binding: &TableBinding,
	) -> Result<nilket_primitives::schema::TableSchemaDescriptor, CatalogError> {
		self.registry
			.descriptor(self.tenant_id, binding.local_table_id)
			.map_err(CatalogError::Storage)
	}

	async fn create_table_with_outcome(
		&self,
		name: &TableRef,
		schema: SchemaRef,
		row_identity: CreateTableRowIdentity,
		if_not_exists: bool,
	) -> Result<CreateTableOutcome, CatalogError> {
		if let Some(existing) = self.registry.try_resolve_table(self.tenant_id, name) {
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

		let client = self
			.client
			.as_ref()
			.ok_or_else(|| CatalogError::AdminFailed {
				message: "CREATE TABLE requires a configured Wendelon catalog admin client"
					.to_string(),
			})?;
		let local_table_id = self.registry.allocate_table_id();
		let table_object_id = TableObjectId::new(*Uuid::new_v4().as_bytes());
		let row_identity_policy =
			create_table_row_identity_policy(name, schema.as_ref(), &row_identity)?;
		let descriptor = TableSchemaDescriptor::new_with_layout(
			table_object_id,
			1,
			name.schema.as_deref().unwrap_or("default"),
			&name.table,
			schema.as_ref(),
			row_identity_policy,
			LocalityPolicy::default_table_spread(),
			RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default()),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.map_err(|error| CatalogError::FingerprintResolution {
			message: error.to_string(),
		})?;
		let intent_id = SchemaIntentId::new(*Uuid::new_v4().as_bytes());
		let request = TableSchemaUpdateRequest::create(
			wendelon_tenant_id(self.tenant_id),
			descriptor.clone(),
			intent_id,
		);

		if let Err(error) = client.submit_table_schema_update(request).await {
			let schema_update_rejected = matches!(error, ClientError::SchemaUpdateRejected { .. });
			let original_error = map_wendelon_admin_error(name, error);
			if if_not_exists
				&& schema_update_rejected
				&& let Ok(existing) = self.resolve_table_after_local_miss(name).await
			{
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
			return Err(original_error);
		}

		let logical_types = self.registry.logical_type_registry(self.tenant_id);
		let binding = TableBinding::from_descriptor_with_logical_types(
			local_table_id,
			&descriptor,
			LogicalTypeResolver::with_registry(&logical_types),
		)?;
		self.registry.insert_descriptor(
			self.tenant_id,
			name.clone(),
			binding.clone(),
			descriptor,
		)?;
		Ok(CreateTableOutcome {
			binding,
			created: true,
		})
	}

	/// Wendelon ADR 0118 D6: a Wendelon table's local binding is removed only by
	/// [`Catalog::complete_table_drop`], after its storage DROP and by the captured
	/// identity. A removal by name is refused: it could name a fresh binding.
	async fn drop_table(
		&self,
		name: &TableRef,
		if_exists: bool,
	) -> Result<Option<TableBinding>, CatalogError> {
		if self
			.registry
			.try_resolve_table(self.tenant_id, name)
			.is_none()
		{
			return if if_exists {
				Ok(None)
			} else {
				Err(CatalogError::TableNotFound {
					table: table_name(name),
				})
			};
		}
		Err(CatalogError::AdminFailed {
			message: format!(
				"a Wendelon table's local binding is removed only after its storage DROP, by the \
				 captured identity; {} is not removed by name",
				table_name(name)
			),
		})
	}

	async fn complete_table_drop(&self, binding: &TableBinding) -> Result<(), CatalogError> {
		let operation_id = DropOperationId {
			tenant_id: wendelon_tenant_id(self.tenant_id),
			table_object_id: binding.table,
			schema_generation: SchemaGeneration::new(binding.schema_generation),
		};
		self.registry
			.complete_finalized_drop(self.tenant_id, binding.local_table_id, operation_id);
		Ok(())
	}
}

impl From<WendelonTenantId> for TenantId {
	fn from(value: WendelonTenantId) -> Self {
		Self(value.get())
	}
}

fn wendelon_tenant_id(tenant_id: TenantId) -> WendelonTenantId {
	WendelonTenantId::new(tenant_id.0)
}

fn sorted_descriptors_for_tenant(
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

fn table_name(table: &TableRef) -> String {
	match &table.schema {
		Some(schema) => format!("{schema}.{}", table.table),
		None => table.table.clone(),
	}
}

fn canonical_table_ref(table: &TableRef) -> TableRef {
	TableRef::with_schema(
		table.schema.as_deref().unwrap_or("default"),
		table.table.clone(),
	)
}

fn descriptor_sync_resource_exhausted() -> CatalogError {
	CatalogError::ResourceExhausted {
		message: "tenant descriptor sync limit exhausted".to_string(),
	}
}

/// Wendelon ADR 0120: the first of a ParentDecisions CTAS's consecutive chunk
/// sequences (the Today chain's base, so ids stay recognizable).
const PD_CTAS_SEQUENCE_BASE: u64 = 0x4354_4153_0000_0001;
/// How often the owner renews its 60 s lease while it dispatches.
pub const PD_CTAS_RENEW_EVERY: std::time::Duration = std::time::Duration::from_secs(20);
/// How long a client that lost Begin waits for the winner's terminal status,
/// at most (the caller's deadline may bound it further).
const PD_CTAS_ADOPT_BOUND: std::time::Duration = std::time::Duration::from_secs(150);

impl WendelonCatalog {
	fn pd_ctas_client(&self) -> Result<&Arc<dyn SchemaUpdateClient>, CatalogError> {
		self.client
			.as_ref()
			.ok_or_else(|| CatalogError::AdminFailed {
				message:
					"a ParentDecisions CTAS requires a configured Wendelon catalog admin client"
						.to_string(),
			})
	}
}

fn pd_deadline_error(what: &str) -> CatalogError {
	CatalogError::AdminFailed {
		message: format!("CTAS deadline elapsed before {what}"),
	}
}

/// Refuses a fresh effect once the caller's deadline has passed.
fn pd_before_effect(deadline: Option<std::time::Instant>, what: &str) -> Result<(), CatalogError> {
	if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
		return Err(pd_deadline_error(what));
	}
	Ok(())
}

/// A command under the caller's deadline: never sent once it has passed (the
/// operation stays for recovery), and its wait bounded by it (one cut off after
/// it was sent has an unknown outcome). `work` is lazy: unpolled, it sends nothing.
async fn pd_bounded<T>(
	deadline: Option<std::time::Instant>,
	what: &str,
	work: impl std::future::Future<Output = Result<T, CatalogError>>,
) -> Result<T, CatalogError> {
	pd_before_effect(deadline, what)?;
	let Some(deadline) = deadline else {
		return work.await;
	};
	tokio::time::timeout_at(deadline.into(), work)
		.await
		.unwrap_or_else(|_| {
			Err(CatalogError::AdminFailed {
				message: format!(
					"CTAS deadline elapsed during {what}; its outcome is unknown and the operation \
					 stays for recovery"
				),
			})
		})
}

/// One CTAS command at the leader; its decision, or a typed failure.
async fn pd_decide(
	client: &dyn SchemaUpdateClient,
	proposal: wendelon_client::CtasProposal,
) -> Result<wendelon_client::DecisionResult, CatalogError> {
	match client
		.ctas_decision(&proposal)
		.await
		.map_err(|error| CatalogError::AdminFailed {
			message: format!("ParentDecisions CTAS command: {error}"),
		})? {
		wendelon_client::ProposalResponse::Applied {
			outcome: wendelon_client::ProposalOutcome::Decision(result),
			..
		} => Ok(result),
		other => Err(CatalogError::AdminFailed {
			message: format!("ParentDecisions CTAS command answered {other:?}"),
		}),
	}
}

/// The operation's chain at the leader, or none.
async fn pd_resolve(
	client: &dyn SchemaUpdateClient,
	tenant: WendelonTenantId,
	op: [u8; 16],
) -> Result<Option<wendelon_client::CtasChain>, CatalogError> {
	match client
		.ctas_decision(&wendelon_client::CtasProposal::Resolve { tenant, op })
		.await
		.map_err(|error| CatalogError::AdminFailed {
			message: format!("resolve ParentDecisions CTAS: {error}"),
		})? {
		wendelon_client::ProposalResponse::CtasResolved { chain, .. } => {
			Ok(chain.map(|chain| *chain))
		}
		other => Err(CatalogError::AdminFailed {
			message: format!("resolve ParentDecisions CTAS answered {other:?}"),
		}),
	}
}

/// What a replayed Begin turned out to be.
enum PdAdopted {
	/// This client's own chain (its Begin's acknowledgement was lost).
	Own,
	/// Another client won Begin: its terminal status, adopted.
	Outcome(PdCtasOutcome),
}

/// After a replayed Begin: this client's own chain, or another client's, whose
/// terminal status this one adopts without dispatching anything. The whole
/// wait, every pending read included, is bounded by the adoption bound and the
/// caller's deadline.
async fn pd_adopt(
	client: &dyn SchemaUpdateClient,
	tenant: WendelonTenantId,
	op: [u8; 16],
	commitment: [u8; 32],
	deadline: Option<std::time::Instant>,
) -> Result<PdAdopted, CatalogError> {
	let bound = std::time::Instant::now() + PD_CTAS_ADOPT_BOUND;
	let until = deadline.map_or(bound, |deadline| deadline.min(bound));
	let waiting = async {
		loop {
			let chain = pd_resolve(client, tenant, op).await?;
			if chain.as_ref().map(|chain| chain.dispatch_hash) == Some(commitment) {
				return Ok(PdAdopted::Own);
			}
			match chain.map(|chain| chain.phase) {
				Some(wendelon_client::CtasPhase::Published { .. }) => {
					return Ok(PdAdopted::Outcome(PdCtasOutcome::AdoptedPublished));
				}
				Some(wendelon_client::CtasPhase::Conflict { .. }) => {
					return Ok(PdAdopted::Outcome(PdCtasOutcome::NameBound));
				}
				Some(wendelon_client::CtasPhase::Abandoned { .. }) => {
					return Err(CatalogError::AdminFailed {
						message: "the winning attempt of this CTAS was abandoned unpublished"
							.to_string(),
					});
				}
				_ => tokio::time::sleep(std::time::Duration::from_millis(250)).await,
			}
		}
	};
	tokio::time::timeout_at(until.into(), waiting)
		.await
		.unwrap_or_else(|_| {
			Err(CatalogError::AdminFailed {
				message: "the winning attempt of this CTAS did not finish within the caller's \
				          bound"
					.to_string(),
			})
		})
}

/// A chunk refused for good: inadmissible, the statement is abandoned.
fn pd_chunk_refused(error: &ClientError) -> bool {
	match error {
		ClientError::MutationStopped { knowledge, .. } => {
			*knowledge == wendelon::schema::MutationCommitKnowledge::KNOWN_NOT_COMMITTED
		}
		ClientError::WriteFailed { status } => {
			*status == nilket_primitives::schema::WriteStatus::WRITE_KEY_CONFLICT
		}
		_ => false,
	}
}

fn map_ctas_saga_reject(context: &str, reject: wendelon_client::CtasSagaReject) -> CatalogError {
	let message = format!("{context} rejected: {}", reject.code());
	if reject == wendelon_client::CtasSagaReject::CapacityExhausted {
		CatalogError::ResourceExhausted { message }
	} else {
		CatalogError::AdminFailed { message }
	}
}

fn descriptor_sync_admin_failed(table: &TableRef, error: impl std::fmt::Display) -> CatalogError {
	CatalogError::AdminFailed {
		message: format!("descriptor sync failed for {}: {error}", table_name(table)),
	}
}

fn bump_next_table_id(inner: &mut MockCatalogInner, table_id: TableId) {
	inner.next_table_id = inner
		.next_table_id
		.max(table_id.0.checked_add(1).expect("TableId overflow"));
}

fn bump_next_wendelon_table_id(state: &mut WendelonDescriptorState, table_id: TableId) {
	state.next_table_id = state
		.next_table_id
		.max(table_id.0.checked_add(1).expect("TableId overflow"));
}

fn map_wendelon_admin_error(table: &TableRef, error: ClientError) -> CatalogError {
	match error {
		ClientError::Admin(
			wendelon_client::WendelonAdminError::TableMissing { .. }
			| wendelon_client::WendelonAdminError::TableAlreadyDropped { .. },
		) => CatalogError::TableNotFound {
			table: table_name(table),
		},
		ClientError::Admin(wendelon_client::WendelonAdminError::GenerationMismatch { .. }) => {
			CatalogError::AdminFailed {
				message: format!(
					"table {} schema generation changed during admin operation",
					table_name(table)
				),
			}
		}
		ClientError::Admin(wendelon_client::WendelonAdminError::TableAlreadyDropping {
			existing_operation_id,
			..
		}) => CatalogError::AdminFailed {
			message: format!(
				"table {} drop already in progress under operation {existing_operation_id:?}",
				table_name(table),
			),
		},
		ClientError::Admin(wendelon_client::WendelonAdminError::DependentIndexesPresent {
			indexes,
		}) => CatalogError::AdminFailed {
			message: format!(
				"table {} has {} active dependent indexes; drop them first",
				table_name(table),
				indexes.len(),
			),
		},
		ClientError::Admin(wendelon_client::WendelonAdminError::Transport { message }) => {
			CatalogError::AdminFailed { message }
		}
		other => CatalogError::AdminFailed {
			message: other.to_string(),
		},
	}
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

fn create_table_row_identity_policy(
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
	use crate::binder::{PlannerConfig, bind};
	use crate::distributed::budget::{ByteCount, TenantBudget};
	use crate::ir::{
		DURABLE_LOGICAL_TYPE_MIN_ID, LOGICAL_TYPE_ID_METADATA_KEY, field_with_logical_type_metadata,
	};
	use crate::sql_planner::SqlPlanner;
	use arrow::datatypes::{DataType, Field, Schema};
	use nilket_primitives::integration::compute::LogicalTypePhysical;
	use nilket_primitives::schema::{
		LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy,
		TableObjectId, TableSchemaDescriptor,
	};
	use std::collections::VecDeque;
	use std::num::NonZeroU32;
	use std::sync::atomic::Ordering;
	use std::time::Duration;
	use tokio::time::{sleep, timeout};

	#[test]
	fn adr548_saga_capacity_rejection_reaches_the_typed_resource_exhausted_surface() {
		let error = map_ctas_saga_reject(
			"CTAS provision",
			wendelon_client::CtasSagaReject::CapacityExhausted,
		);
		assert!(matches!(error, CatalogError::ResourceExhausted { .. }));
		let error = map_ctas_saga_reject(
			"CTAS provision",
			wendelon_client::CtasSagaReject::BindingChanged,
		);
		assert!(matches!(error, CatalogError::AdminFailed { .. }));
	}

	struct FakeDescriptorSyncClient {
		responses: tokio::sync::Mutex<VecDeque<Result<Option<TableSchemaDescriptor>, ClientError>>>,
		list_responses: Mutex<VecDeque<Result<Vec<TableSchemaDescriptor>, ClientError>>>,
		facts_responses: Mutex<VecDeque<Result<Option<StorageTableOptimizerFacts>, ClientError>>>,
		requests: tokio::sync::Mutex<Vec<(WendelonTenantId, String, String)>>,
		logical_type_definitions: Vec<LogicalTypeDefinition>,
		calls: AtomicU64,
		active: AtomicU64,
		max_active: AtomicU64,
		started: Notify,
		release: Notify,
		hold_until_released: bool,
	}

	impl FakeDescriptorSyncClient {
		fn new(
			responses: impl IntoIterator<Item = Result<Option<TableSchemaDescriptor>, ClientError>>,
		) -> Self {
			Self {
				responses: tokio::sync::Mutex::new(responses.into_iter().collect()),
				list_responses: Mutex::new(VecDeque::new()),
				facts_responses: Mutex::new(VecDeque::new()),
				requests: tokio::sync::Mutex::new(Vec::new()),
				logical_type_definitions: Vec::new(),
				calls: AtomicU64::new(0),
				active: AtomicU64::new(0),
				max_active: AtomicU64::new(0),
				started: Notify::new(),
				release: Notify::new(),
				hold_until_released: false,
			}
		}

		fn with_logical_types(
			mut self,
			definitions: impl IntoIterator<Item = LogicalTypeDefinition>,
		) -> Self {
			self.logical_type_definitions = definitions.into_iter().collect();
			self
		}

		fn with_optimizer_facts(
			self,
			responses: impl IntoIterator<Item = Result<Option<StorageTableOptimizerFacts>, ClientError>>,
		) -> Self {
			*self
				.facts_responses
				.lock()
				.expect("fake facts response lock poisoned") = responses.into_iter().collect();
			self
		}

		fn held(
			responses: impl IntoIterator<Item = Result<Option<TableSchemaDescriptor>, ClientError>>,
		) -> Self {
			Self {
				hold_until_released: true,
				..Self::new(responses)
			}
		}

		fn call_count(&self) -> u64 {
			self.calls.load(Ordering::SeqCst)
		}

		fn max_active(&self) -> u64 {
			self.max_active.load(Ordering::SeqCst)
		}

		async fn requests(&self) -> Vec<(WendelonTenantId, String, String)> {
			self.requests.lock().await.clone()
		}

		async fn wait_until_started(&self) {
			self.wait_until_calls(1).await;
		}

		async fn wait_until_calls(&self, expected: u64) {
			while self.call_count() < expected {
				self.started.notified().await;
			}
		}

		fn release(&self) {
			self.release.notify_waiters();
		}
	}

	#[async_trait::async_trait]
	impl DescriptorSyncClient for FakeDescriptorSyncClient {
		async fn list_logical_type_definitions(
			&self,
			_tenant_id: WendelonTenantId,
		) -> Result<Vec<LogicalTypeDefinition>, ClientError> {
			Ok(self.logical_type_definitions.clone())
		}

		async fn get_table_schema_descriptor(
			&self,
			tenant_id: WendelonTenantId,
			namespace: &str,
			table_name: &str,
		) -> Result<Option<TableSchemaDescriptor>, ClientError> {
			self.calls.fetch_add(1, Ordering::SeqCst);
			let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
			let mut max_active = self.max_active.load(Ordering::SeqCst);
			while active > max_active
				&& self
					.max_active
					.compare_exchange(max_active, active, Ordering::SeqCst, Ordering::SeqCst)
					.is_err()
			{
				max_active = self.max_active.load(Ordering::SeqCst);
			}
			self.requests.lock().await.push((
				tenant_id,
				namespace.to_string(),
				table_name.to_string(),
			));
			self.started.notify_waiters();
			if self.hold_until_released {
				self.release.notified().await;
			}
			self.active.fetch_sub(1, Ordering::SeqCst);
			self.responses
				.lock()
				.await
				.pop_front()
				.expect("fake descriptor response")
		}

		async fn get_table_optimizer_facts(
			&self,
			_tenant_id: WendelonTenantId,
			_namespace: &str,
			_table_name: &str,
			_descriptor: &TableSchemaDescriptor,
		) -> Result<Option<StorageTableOptimizerFacts>, ClientError> {
			self.facts_responses
				.lock()
				.expect("fake facts response lock poisoned")
				.pop_front()
				.unwrap_or(Ok(None))
		}

		async fn list_table_schema_descriptors(
			&self,
			_tenant_id: WendelonTenantId,
		) -> Result<Vec<TableSchemaDescriptor>, ClientError> {
			self.list_responses
				.lock()
				.expect("fake descriptor list response lock poisoned")
				.pop_front()
				.expect("fake descriptor list response")
		}
	}

	struct FakeSchemaUpdateClient {
		responses: tokio::sync::Mutex<VecDeque<Result<SchemaUpdateReceipt, ClientError>>>,
		calls: AtomicU64,
	}

	impl FakeSchemaUpdateClient {
		fn new(
			responses: impl IntoIterator<Item = Result<SchemaUpdateReceipt, ClientError>>,
		) -> Self {
			Self {
				responses: tokio::sync::Mutex::new(responses.into_iter().collect()),
				calls: AtomicU64::new(0),
			}
		}

		fn call_count(&self) -> u64 {
			self.calls.load(Ordering::SeqCst)
		}
	}

	#[async_trait::async_trait]
	impl SchemaUpdateClient for FakeSchemaUpdateClient {
		async fn submit_table_schema_update(
			&self,
			_request: TableSchemaUpdateRequest,
		) -> Result<SchemaUpdateReceipt, ClientError> {
			self.calls.fetch_add(1, Ordering::SeqCst);
			self.responses
				.lock()
				.await
				.pop_front()
				.expect("fake schema update response")
		}
	}

	/// Wendelon ADR 0120: a scripted ParentDecisions authority for the CTAS
	/// driver. Every command and chunk write is counted.
	struct ScriptedPdClient {
		/// `Some(winner)`: Begin replays another client's chain with the owner
		/// commitment `winner`; `None`: Begin is fresh.
		winner: Option<[u8; 32]>,
		/// The phases successive resolves answer (the last repeats).
		phases: std::sync::Mutex<VecDeque<wendelon_client::CtasPhase>>,
		/// How long each resolve takes.
		resolve_delay: Duration,
		/// How long each chunk write takes, and whether it is refused for good.
		chunk_delay: Duration,
		chunk_refused: bool,
		/// The answer to Abandon.
		abandon: wendelon_client::DecisionResult,
		/// How long Abandon's reply is held.
		abandon_delay: Duration,
		begins: AtomicU64,
		renewals: AtomicU64,
		abandons: AtomicU64,
		chunk_writes: AtomicU64,
		/// The deadline the last chunk write carried.
		chunk_deadline: std::sync::Mutex<Option<std::time::Instant>>,
	}

	impl ScriptedPdClient {
		fn new() -> Self {
			Self {
				winner: None,
				phases: std::sync::Mutex::new(VecDeque::from([
					wendelon_client::CtasPhase::Dispatching,
				])),
				resolve_delay: Duration::ZERO,
				chunk_delay: Duration::ZERO,
				chunk_refused: false,
				abandon: wendelon_client::DecisionResult::CtasAbandoned {
					cause: wendelon_client::CtasAbandonCause::ChunkInadmissible,
					at: 10,
					replayed: false,
				},
				abandon_delay: Duration::ZERO,
				begins: AtomicU64::new(0),
				renewals: AtomicU64::new(0),
				abandons: AtomicU64::new(0),
				chunk_writes: AtomicU64::new(0),
				chunk_deadline: std::sync::Mutex::new(None),
			}
		}
	}

	fn decided(result: wendelon_client::DecisionResult) -> wendelon_client::ProposalResponse {
		wendelon_client::ProposalResponse::Applied {
			outcome: wendelon_client::ProposalOutcome::Decision(result),
			log_index: 9,
		}
	}

	#[async_trait::async_trait]
	impl SchemaUpdateClient for ScriptedPdClient {
		async fn submit_table_schema_update(
			&self,
			_request: TableSchemaUpdateRequest,
		) -> Result<SchemaUpdateReceipt, ClientError> {
			unreachable!("no schema update")
		}

		async fn ctas_decision(
			&self,
			proposal: &wendelon_client::CtasProposal,
		) -> Result<wendelon_client::ProposalResponse, ClientError> {
			let tenant = proposal.tenant();
			Ok(match proposal {
				wendelon_client::CtasProposal::Begin(begin) => {
					self.begins.fetch_add(1, Ordering::SeqCst);
					if let Some(winner) = self.winner {
						assert_ne!(begin.dispatch_hash, winner, "a fresh secret");
					}
					decided(wendelon_client::DecisionResult::CtasBegun {
						tenant,
						object: nilket_primitives::schema::TableObjectId::new([3; 16]),
						replayed: self.winner.is_some(),
					})
				}
				wendelon_client::CtasProposal::Resolve { .. } => {
					sleep(self.resolve_delay).await;
					let phase = {
						let mut phases = self.phases.lock().unwrap();
						if phases.len() > 1 {
							phases.pop_front().unwrap()
						} else {
							phases.front().cloned().unwrap()
						}
					};
					wendelon_client::ProposalResponse::CtasResolved {
						chain: Some(Box::new(wendelon_client::CtasChain {
							object: nilket_primitives::schema::TableObjectId::new([3; 16]),
							fingerprint: [1; 32],
							chunks: Vec::new(),
							row_count: 0,
							dispatch_hash: self.winner.unwrap_or([0; 32]),
							epoch: 1,
							lease_until_ms: 0,
							terminal_at_ms: 0,
							phase,
							accepted: 0,
							refused: 0,
							retained_bytes: 0,
						})),
						visible_from: None,
						log_index: 9,
					}
				}
				wendelon_client::CtasProposal::Renew { .. } => {
					self.renewals.fetch_add(1, Ordering::SeqCst);
					decided(wendelon_client::DecisionResult::CtasRenewed {
						lease_until_ms: 60_000,
					})
				}
				wendelon_client::CtasProposal::Abandon { .. } => {
					self.abandons.fetch_add(1, Ordering::SeqCst);
					sleep(self.abandon_delay).await;
					decided(self.abandon.clone())
				}
				wendelon_client::CtasProposal::Publish { .. } => {
					decided(wendelon_client::DecisionResult::CtasPublished {
						tenant,
						object: nilket_primitives::schema::TableObjectId::new([3; 16]),
						visible_from: 11,
						replayed: false,
					})
				}
				other => panic!("unexpected {other:?}"),
			})
		}

		async fn ctas_chunk_write(
			&self,
			_tenant_id: WendelonTenantId,
			_descriptor: &TableSchemaDescriptor,
			payload: arrow::record_batch::RecordBatch,
			options: wendelon_client::WriteOptions,
			_credential: wendelon_client::CtasChunkCredential,
		) -> Result<wendelon_client::TableWriteReceipt, ClientError> {
			self.chunk_writes.fetch_add(1, Ordering::SeqCst);
			*self.chunk_deadline.lock().unwrap() = options.deadline;
			sleep(self.chunk_delay).await;
			let operation_id = options.operation_id.expect("a chunk names its key");
			if self.chunk_refused {
				return Err(ClientError::MutationStopped {
					operation_id,
					status: nilket_primitives::schema::WriteStatus::WRITE_REFUSED,
					reason: wendelon::schema::MutationStopReason::NONE,
					knowledge: wendelon::schema::MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
				});
			}
			Ok(wendelon_client::TableWriteReceipt {
				table_object_id: nilket_primitives::schema::TableObjectId::new([3; 16]),
				schema_generation: 1,
				rows: payload.num_rows(),
				duplicate: false,
				requested_durability: options.durability,
				log_index: 10,
				term: 1,
				epoch: 1,
				commit_hlc: nilket_primitives::schema::HybridTimestamp {
					physical_ms: 1,
					logical: 0,
					node_id: 1,
				},
				finalization: None,
			})
		}
	}

	fn scripted_catalog(client: Arc<ScriptedPdClient>) -> WendelonCatalog {
		WendelonCatalog {
			client: Some(client),
			descriptor_sync_client: None,
			descriptor_sync_flights: None,
			descriptor_sync_metrics: Arc::new(DescriptorSyncMetrics::default()),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
			tenant_id: TenantId(7),
			registry: Arc::new(WendelonDescriptorRegistry::default()),
		}
	}

	fn pd_request(
		chunks: usize,
		deadline: Option<std::time::Instant>,
		renew_every: Duration,
	) -> PdCtasRequest {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let chunk = arrow::record_batch::RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(arrow::array::Int64Array::from(vec![1, 1, 2]))],
		)
		.unwrap();
		PdCtasRequest {
			op: *uuid::Uuid::now_v7().as_bytes(),
			fingerprint: [1; 32],
			name: TableRef::new("copy"),
			schema,
			chunks: vec![chunk; chunks],
			deadline,
			renew_every,
		}
	}

	/// Wendelon ADR 0120 (Codex 01a1fb24): a client that lost Begin (its Begin
	/// replays a chain whose owner commitment is not its own) dispatches nothing
	/// (neither its declaration nor its secret) and adopts the winner's status:
	/// it waits through `Dispatching` and answers the winner's publication.
	#[tokio::test]
	async fn a_client_that_lost_begin_adopts_the_winner_and_dispatches_nothing() {
		let client = Arc::new(ScriptedPdClient {
			winner: Some([0xEE; 32]),
			phases: std::sync::Mutex::new(VecDeque::from([
				wendelon_client::CtasPhase::Dispatching,
				wendelon_client::CtasPhase::Dispatching,
				wendelon_client::CtasPhase::Published { at: 12 },
			])),
			..ScriptedPdClient::new()
		});
		let outcome = scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(1, None, PD_CTAS_RENEW_EVERY))
			.await
			.expect("the loser adopts");
		assert_eq!(outcome, PdCtasOutcome::AdoptedPublished);
		assert_eq!(client.begins.load(Ordering::SeqCst), 1);
		assert_eq!(
			client.chunk_writes.load(Ordering::SeqCst),
			0,
			"nothing dispatched"
		);
	}

	/// Codex 01a1fb6a §2: the loser's whole wait is bounded by the caller's
	/// deadline, a pending (stalled) resolve included: it returns on time with
	/// nothing dispatched.
	#[tokio::test]
	async fn a_stalled_adoption_read_returns_by_the_callers_deadline() {
		let client = Arc::new(ScriptedPdClient {
			winner: Some([0xEE; 32]),
			resolve_delay: Duration::from_secs(600),
			..ScriptedPdClient::new()
		});
		let started = std::time::Instant::now();
		let deadline = started + Duration::from_millis(300);
		let error = scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(1, Some(deadline), PD_CTAS_RENEW_EVERY))
			.await
			.expect_err("the stalled read is cut off");
		let elapsed = started.elapsed();
		assert!(
			elapsed < Duration::from_secs(5),
			"returned after {elapsed:?}: {error}"
		);
		assert!(
			error.to_string().contains("within the caller's bound"),
			"{error}"
		);
		assert_eq!(client.chunk_writes.load(Ordering::SeqCst), 0);
	}

	/// Codex 01a1fb6a §2: a deadline already passed begins nothing; a live one
	/// reaches every chunk write.
	#[tokio::test]
	async fn the_callers_deadline_bounds_begin_and_reaches_each_chunk() {
		let client = Arc::new(ScriptedPdClient::new());
		let error = scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(
				1,
				Some(std::time::Instant::now()),
				PD_CTAS_RENEW_EVERY,
			))
			.await
			.expect_err("a passed deadline");
		assert!(error.to_string().contains("before Begin"), "{error}");
		assert_eq!(client.begins.load(Ordering::SeqCst), 0, "no Begin");

		let client = Arc::new(ScriptedPdClient::new());
		let deadline = std::time::Instant::now() + Duration::from_secs(60);
		let outcome = scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(2, Some(deadline), PD_CTAS_RENEW_EVERY))
			.await
			.expect("published");
		assert_eq!(outcome, PdCtasOutcome::Published);
		assert_eq!(client.chunk_writes.load(Ordering::SeqCst), 2);
		assert_eq!(*client.chunk_deadline.lock().unwrap(), Some(deadline));
	}

	/// Codex 01a1fb90: every owner command passes one pre-send expiry check and a
	/// bounded wait. A chunk refused for good after the caller's deadline sends no
	/// Abandon (the operation stays for recovery), with no terminal claim.
	#[tokio::test]
	async fn a_chunk_refused_after_the_deadline_sends_no_abandon() {
		let client = Arc::new(ScriptedPdClient {
			chunk_delay: Duration::from_millis(400),
			chunk_refused: true,
			..ScriptedPdClient::new()
		});
		let deadline = std::time::Instant::now() + Duration::from_millis(200);
		let error = scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(1, Some(deadline), PD_CTAS_RENEW_EVERY))
			.await
			.expect_err("a refused chunk after the deadline");
		assert_eq!(client.abandons.load(Ordering::SeqCst), 0, "no Abandon sent");
		assert!(error.to_string().contains("before Abandon"), "{error}");
		assert!(
			!error.to_string().contains("was abandoned unpublished"),
			"{error}"
		);
	}

	/// Codex 01a1fb90: an Abandon sent within the deadline whose reply is held
	/// returns at the caller's bound, with one Abandon and no terminal claim.
	#[tokio::test]
	async fn an_abandon_whose_reply_is_held_returns_at_the_callers_bound() {
		let client = Arc::new(ScriptedPdClient {
			chunk_refused: true,
			abandon_delay: Duration::from_secs(600),
			..ScriptedPdClient::new()
		});
		let started = std::time::Instant::now();
		let deadline = started + Duration::from_millis(300);
		let error = scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(1, Some(deadline), PD_CTAS_RENEW_EVERY))
			.await
			.expect_err("a held Abandon");
		let elapsed = started.elapsed();
		assert!(
			elapsed < Duration::from_secs(5),
			"returned after {elapsed:?}: {error}"
		);
		assert_eq!(
			client.abandons.load(Ordering::SeqCst),
			1,
			"one Abandon sent"
		);
		assert!(error.to_string().contains("outcome is unknown"), "{error}");
		assert!(
			!error.to_string().contains("was abandoned unpublished"),
			"{error}"
		);
	}

	/// Codex 01a1fb90: a renewal due after the caller's deadline is not sent; the
	/// in-flight chunk is left and the operation stays for recovery.
	#[tokio::test]
	async fn a_renewal_due_after_the_deadline_is_not_sent() {
		let client = Arc::new(ScriptedPdClient {
			chunk_delay: Duration::from_millis(800),
			..ScriptedPdClient::new()
		});
		let deadline = std::time::Instant::now() + Duration::from_millis(200);
		let error = scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(1, Some(deadline), Duration::from_millis(400)))
			.await
			.expect_err("a renewal after the deadline");
		assert_eq!(client.renewals.load(Ordering::SeqCst), 0, "no renewal sent");
		assert!(error.to_string().contains("before renewal"), "{error}");
	}

	/// Codex 01a1fb6a §3: the owner renews on its period while one chunk is in
	/// flight, not only between chunks.
	#[tokio::test]
	async fn the_owner_renews_while_one_chunk_is_in_flight() {
		let client = Arc::new(ScriptedPdClient {
			chunk_delay: Duration::from_millis(500),
			..ScriptedPdClient::new()
		});
		scripted_catalog(client.clone())
			.run_pd_ctas(pd_request(1, None, Duration::from_millis(100)))
			.await
			.expect("published");
		assert!(
			client.renewals.load(Ordering::SeqCst) >= 3,
			"renewals during one 500 ms chunk: {}",
			client.renewals.load(Ordering::SeqCst)
		);
	}

	/// Codex 01a1fb6a §3: after an inadmissible chunk, abandonment is claimed only
	/// on its applied decision. A takeover made the chain terminal first, so the
	/// Abandon is refused (`WrongPhase`): the statement fails without claiming
	/// it abandoned anything.
	#[tokio::test]
	async fn abandonment_is_claimed_only_on_its_applied_decision() {
		for (abandon, claims) in [
			(
				wendelon_client::DecisionResult::CtasAbandoned {
					cause: wendelon_client::CtasAbandonCause::ChunkInadmissible,
					at: 10,
					replayed: false,
				},
				true,
			),
			(
				wendelon_client::DecisionResult::Refused(wendelon_client::DecisionRefusal::Ctas(
					wendelon_client::CtasRefusal::WrongPhase,
				)),
				false,
			),
		] {
			let client = Arc::new(ScriptedPdClient {
				chunk_refused: true,
				abandon,
				..ScriptedPdClient::new()
			});
			let error = scripted_catalog(client.clone())
				.run_pd_ctas(pd_request(1, None, PD_CTAS_RENEW_EVERY))
				.await
				.expect_err("an inadmissible chunk");
			assert_eq!(client.abandons.load(Ordering::SeqCst), 1);
			assert_eq!(
				error.to_string().contains("was abandoned unpublished"),
				claims,
				"{error}"
			);
		}
	}

	fn catalog_with_fake_client(
		tenant_id: TenantId,
		registry: Arc<WendelonDescriptorRegistry>,
		client: Arc<FakeDescriptorSyncClient>,
		accountant: TenantDescriptorSyncAccountant,
	) -> WendelonCatalog {
		WendelonCatalog {
			client: None,
			descriptor_sync_client: Some(client),
			descriptor_sync_flights: Some(Arc::new(DescriptorSyncFlights::new(accountant))),
			descriptor_sync_metrics: Arc::new(DescriptorSyncMetrics::default()),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
			tenant_id,
			registry,
		}
	}

	fn descriptor_sync_accountant(limit: u32) -> TenantDescriptorSyncAccountant {
		TenantDescriptorSyncAccountant::new(TenantBudgetPolicy::new(
			TenantBudget::with_query_and_descriptor_sync_limits(
				ByteCount::new(8),
				ByteCount::new(16),
				NonZeroU32::new(2).expect("nonzero"),
				NonZeroU32::new(limit).expect("nonzero"),
			),
			HashMap::new(),
		))
	}

	fn expect_catalog_error(
		result: Result<TableBinding, CatalogError>,
		message: &str,
	) -> CatalogError {
		match result {
			Ok(_) => panic!("{message}"),
			Err(error) => error,
		}
	}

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
	async fn wendelon_catalog_from_descriptors_preserves_physical_fingerprint() {
		let descriptor = descriptor();
		let catalog =
			WendelonCatalog::from_descriptors([(TableId(9), descriptor.clone())]).expect("catalog");

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve table");

		assert_eq!(resolved.local_table_id, TableId(9));
		assert_eq!(resolved.table, descriptor.table_object_id);
		assert_eq!(
			resolved.fingerprint,
			descriptor.physical_descriptor_fingerprint
		);
		assert!(resolved.column_is_pbc_eligible(ColumnOrdinal(1)));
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
	async fn legacy_descriptor_paths_still_default_unknown() {
		let descriptor = descriptor();
		let binding =
			TableBinding::from_descriptor(TableId(9), &descriptor).expect("legacy binding");
		let registry = WendelonDescriptorRegistry::from_descriptors_for_tenant(
			TenantId(7),
			[(TableId(9), descriptor.clone())],
		)
		.expect("legacy registry");

		assert_eq!(binding.optimizer_facts, TableOptimizerFacts::default());
		assert_eq!(
			registry
				.resolve_table(TenantId(7), &TableRef::with_schema("bench", "orders"))
				.expect("resolve legacy registry")
				.optimizer_facts,
			TableOptimizerFacts::default()
		);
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

	#[tokio::test]
	async fn resolve_table_bind_miss_fetches_descriptor_and_returns_binding() {
		let descriptor = descriptor();
		let client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(
			descriptor.clone(),
		))]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		assert_eq!(client.call_count(), 1);
		assert_eq!(resolved.table, descriptor.table_object_id);
		assert_eq!(
			resolved.fingerprint,
			descriptor.physical_descriptor_fingerprint
		);
		assert_eq!(catalog.descriptor_sync_metrics().snapshot().success, 1);
	}

	#[tokio::test]
	async fn resolve_table_bind_miss_maps_storage_optimizer_facts() {
		let descriptor = descriptor();
		let facts = StorageTableOptimizerFacts {
			table_object_id: descriptor.table_object_id,
			schema_generation: descriptor.schema_generation,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			producer_epoch: 17,
			row_upper_bound: None,
			column_ndv: vec![nilket_primitives::schema::ColumnNdvFact {
				column_ordinal: 1,
				distinct: StorageNdvFact::Approx {
					estimate: 100,
					rel_err_ppm: 26_000,
				},
			}],
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		};
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))])
				.with_optimizer_facts([Ok(Some(facts))]),
		);
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		assert_eq!(
			resolved.optimizer_facts.column_ndv.get(&ColumnOrdinal(1)),
			Some(&DistinctCountFact::Approx {
				estimate: 100,
				rel_err_ppm: 26_000,
			})
		);
		assert_eq!(resolved.optimizer_facts.row_upper_bound, None);
		assert_eq!(resolved.optimizer_facts.byte_upper_bound, None);
	}

	#[tokio::test]
	async fn resolve_table_bind_miss_maps_storage_range_optimizer_facts() {
		let descriptor = descriptor();
		let facts = StorageTableOptimizerFacts {
			table_object_id: descriptor.table_object_id,
			schema_generation: descriptor.schema_generation,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			producer_epoch: 17,
			row_upper_bound: None,
			column_ndv: Vec::new(),
			column_range: vec![nilket_primitives::schema::ColumnRangeFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				null_count: 2,
				non_null_count: 10,
				min: Some(
					nilket_primitives::schema::encode_signed_optimizer_fact_scalar(0, 4).unwrap(),
				),
				max: Some(
					nilket_primitives::schema::encode_signed_optimizer_fact_scalar(99, 4).unwrap(),
				),
			}],
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		};
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))])
				.with_optimizer_facts([Ok(Some(facts))]),
		);
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		let range = resolved
			.optimizer_facts
			.column_range
			.get(&ColumnOrdinal(1))
			.expect("amount range fact");
		assert_eq!(
			range.arrow_type_tag,
			nilket_primitives::schema::ARROW_STATS_TAG_INT32
		);
		assert_eq!(range.null_count, 2);
		assert_eq!(range.non_null_count, 10);
		assert_eq!(resolved.optimizer_facts.row_upper_bound, None);
		assert_eq!(resolved.optimizer_facts.byte_upper_bound, None);
	}

	#[tokio::test]
	async fn descriptor_sync_maps_supported_heavy_hitter_storage_facts() {
		let descriptor = descriptor();
		let facts = StorageTableOptimizerFacts {
			table_object_id: descriptor.table_object_id,
			schema_generation: descriptor.schema_generation,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			producer_epoch: 17,
			row_upper_bound: Some(12),
			column_ndv: Vec::new(),
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: vec![nilket_primitives::schema::ColumnHeavyHitterFact {
				column_ordinal: 1,
				arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
				entries: vec![nilket_primitives::schema::ColumnHeavyHitterEntry {
					value_key: nilket_primitives::schema::encode_signed_optimizer_fact_scalar(
						42, 4,
					)
					.unwrap(),
					frequency: 5,
				}],
			}],
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		};
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))])
				.with_optimizer_facts([Ok(Some(facts))]),
		);
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		let fact = resolved
			.optimizer_facts
			.column_heavy_hitters
			.get(&ColumnOrdinal(1))
			.expect("amount heavy-hitter fact");
		assert_eq!(fact.entries.get(&ScalarLiteralKey::Int32(42)), Some(&5));
	}

	#[tokio::test]
	async fn descriptor_sync_maps_supported_column_group_top_k_storage_facts() {
		let descriptor = descriptor();
		let tuple = vec![
			nilket_primitives::schema::encode_signed_optimizer_fact_scalar(42, 4).unwrap(),
			"north".as_bytes().to_vec(),
		];
		let facts = StorageTableOptimizerFacts {
			table_object_id: descriptor.table_object_id,
			schema_generation: descriptor.schema_generation,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			producer_epoch: 17,
			row_upper_bound: Some(12),
			column_ndv: Vec::new(),
			column_range: Vec::new(),
			column_range_distributions: Vec::new(),
			column_heavy_hitters: Vec::new(),
			column_group_top_k: vec![nilket_primitives::schema::ColumnGroupTopKFact {
				column_ordinals: vec![1, 2],
				arrow_type_tags: vec![
					nilket_primitives::schema::ARROW_STATS_TAG_INT32,
					nilket_primitives::schema::ARROW_STATS_TAG_UTF8,
				],
				entries: vec![nilket_primitives::schema::ColumnGroupTopKEntry {
					value_keys: tuple,
					frequency: 5,
				}],
			}],
			column_group_ndv: Default::default(),
		};
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))])
				.with_optimizer_facts([Ok(Some(facts))]),
		);
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		let fact = resolved
			.optimizer_facts
			.column_group_top_k
			.get(&vec![ColumnOrdinal(1), ColumnOrdinal(2)])
			.expect("column-group top-k fact");
		assert_eq!(
			fact.entries.get(&vec![
				ScalarLiteralKey::Int32(42),
				ScalarLiteralKey::Utf8("north".to_string())
			]),
			Some(&5)
		);
	}

	#[tokio::test]
	async fn descriptor_sync_maps_supported_column_group_ndv_storage_facts() {
		let descriptor = descriptor();
		let facts = StorageTableOptimizerFacts {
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
			column_group_ndv: vec![nilket_primitives::schema::ColumnGroupNdvFact {
				column_ordinals: vec![1, 2],
				distinct: StorageNdvFact::Exact { count: 7 },
			}],
		};
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))])
				.with_optimizer_facts([Ok(Some(facts))]),
		);
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		assert_eq!(
			resolved
				.optimizer_facts
				.column_group_ndv
				.get(&vec![ColumnOrdinal(1), ColumnOrdinal(2)]),
			Some(&DistinctCountFact::Exact(7))
		);
	}

	#[tokio::test]
	async fn descriptor_sync_maps_supported_range_distribution_storage_facts() {
		let descriptor = descriptor();
		let lower = nilket_primitives::schema::encode_signed_optimizer_fact_scalar(0, 4).unwrap();
		let upper = nilket_primitives::schema::encode_signed_optimizer_fact_scalar(100, 4).unwrap();
		let facts = StorageTableOptimizerFacts {
			table_object_id: descriptor.table_object_id,
			schema_generation: descriptor.schema_generation,
			physical_descriptor_fingerprint: descriptor.physical_descriptor_fingerprint,
			producer_epoch: 17,
			row_upper_bound: Some(12),
			column_ndv: Vec::new(),
			column_range: Vec::new(),
			column_range_distributions: vec![
				nilket_primitives::schema::ColumnRangeDistributionFact {
					column_ordinal: 1,
					arrow_type_tag: nilket_primitives::schema::ARROW_STATS_TAG_INT32,
					non_null_count: 10,
					rank_error_ppm: 10_000,
					buckets: vec![nilket_primitives::schema::RangeDistributionBucket {
						lower: lower.clone(),
						upper: upper.clone(),
						count: 10,
					}],
				},
			],
			column_heavy_hitters: Vec::new(),
			column_group_top_k: Default::default(),
			column_group_ndv: Default::default(),
		};
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))])
				.with_optimizer_facts([Ok(Some(facts))]),
		);
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		let fact = resolved
			.optimizer_facts
			.column_range_distributions
			.get(&ColumnOrdinal(1))
			.expect("amount range-distribution fact");
		assert_eq!(
			fact.arrow_type_tag,
			nilket_primitives::schema::ARROW_STATS_TAG_INT32
		);
		assert_eq!(fact.non_null_count, 10);
		assert_eq!(fact.rank_error_ppm, 10_000);
		assert_eq!(
			fact.buckets,
			vec![RangeDistributionBucket {
				lower,
				upper,
				count: 10,
			}]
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

	#[tokio::test]
	async fn facts_fetch_failure_syncs_descriptor_without_facts() {
		let descriptor = descriptor();
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))]).with_optimizer_facts([
				Err(ClientError::Io(std::io::Error::new(
					std::io::ErrorKind::ConnectionReset,
					"facts unavailable",
				))),
			]),
		);
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor");

		assert_eq!(resolved.table, descriptor.table_object_id);
		assert!(resolved.optimizer_facts.column_ndv.is_empty());
	}

	#[tokio::test]
	async fn resolve_table_bind_miss_syncs_logical_types_before_descriptor_decode() {
		let definition = LogicalTypeDefinition {
			logical_type_id: DURABLE_LOGICAL_TYPE_MIN_ID,
			name: "PersonId".to_string(),
			physical: LogicalTypePhysical::Int64,
			refinement: None,
			unit: None,
		};
		let descriptor = logical_descriptor(definition.logical_type_id);
		let client = Arc::new(
			FakeDescriptorSyncClient::new([Ok(Some(descriptor.clone()))])
				.with_logical_types([definition.clone()]),
		);
		let registry = Arc::new(WendelonDescriptorRegistry::default());
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::clone(&registry),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve synced descriptor with dynamic logical id");

		assert_eq!(client.call_count(), 1);
		assert_eq!(
			resolved.schema.field(0).metadata()[LOGICAL_TYPE_ID_METADATA_KEY],
			DURABLE_LOGICAL_TYPE_MIN_ID.to_string()
		);
		assert_eq!(
			registry
				.logical_type_registry(TenantId(7))
				.spec_by_name("PersonId")
				.expect("synced logical type")
				.id
				.0,
			definition.logical_type_id
		);
	}

	#[tokio::test]
	async fn durable_logical_type_name_lookup_refreshes_list_before_not_found() {
		let definition = LogicalTypeDefinition {
			logical_type_id: DURABLE_LOGICAL_TYPE_MIN_ID,
			name: "PersonId".to_string(),
			physical: LogicalTypePhysical::Int64,
			refinement: None,
			unit: None,
		};
		let client =
			Arc::new(FakeDescriptorSyncClient::new([]).with_logical_types([definition.clone()]));
		let registry = Arc::new(WendelonDescriptorRegistry::default());
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::clone(&registry),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let spec = catalog
			.resolve_durable_logical_type_by_name("PersonId")
			.await
			.expect("refresh logical type list before unknown");

		assert_eq!(spec.id.0, definition.logical_type_id);
		assert_eq!(spec.name, "PersonId");
		assert_eq!(spec.physical, DataType::Int64);
		assert!(
			registry
				.logical_type_registry(TenantId(7))
				.spec_by_name("PersonId")
				.is_some()
		);
	}

	#[tokio::test]
	async fn resolve_table_local_hit_does_not_call_wendelon() {
		let descriptor = descriptor();
		let registry = Arc::new(
			WendelonDescriptorRegistry::from_descriptors_for_tenant(
				TenantId(7),
				[(TableId(9), descriptor.clone())],
			)
			.expect("registry"),
		);
		let client = Arc::new(FakeDescriptorSyncClient::new([]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			registry,
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let resolved = catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("local hit");

		assert_eq!(client.call_count(), 0);
		assert_eq!(resolved.table, descriptor.table_object_id);
		assert_eq!(catalog.descriptor_sync_metrics().snapshot().success, 0);
	}

	#[tokio::test]
	async fn resolve_table_unqualified_miss_fetches_default_namespace() {
		let descriptor = default_descriptor_with_identity(0xD0, 1);
		let client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(descriptor))]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		catalog
			.resolve_table(&TableRef::new("orders"))
			.await
			.expect("resolve default");

		assert_eq!(
			client.requests().await,
			vec![(
				WendelonTenantId::new(7),
				"default".to_string(),
				"orders".to_string()
			)]
		);
	}

	#[tokio::test]
	async fn resolve_table_qualified_miss_fetches_exact_namespace() {
		let descriptor = descriptor();
		let client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(descriptor))]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		catalog
			.resolve_table(&TableRef::with_schema("bench", "orders"))
			.await
			.expect("resolve exact");

		assert_eq!(
			client.requests().await,
			vec![(
				WendelonTenantId::new(7),
				"bench".to_string(),
				"orders".to_string()
			)]
		);
	}

	#[tokio::test]
	async fn resolve_table_not_found_remains_table_not_found() {
		let client = Arc::new(FakeDescriptorSyncClient::new([Ok(None)]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let error = expect_catalog_error(
			catalog
				.resolve_table(&TableRef::with_schema("bench", "missing"))
				.await,
			"missing",
		);

		assert!(matches!(error, CatalogError::TableNotFound { .. }));
		assert_eq!(catalog.descriptor_sync_metrics().snapshot().not_found, 1);
	}

	#[tokio::test]
	async fn resolve_table_fetch_error_is_admin_failed() {
		let client = Arc::new(FakeDescriptorSyncClient::new([Err(ClientError::Io(
			std::io::Error::new(std::io::ErrorKind::BrokenPipe, "offline"),
		))]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let error = expect_catalog_error(
			catalog
				.resolve_table(&TableRef::with_schema("bench", "orders"))
				.await,
			"transport error",
		);

		assert!(matches!(error, CatalogError::AdminFailed { .. }));
		assert_eq!(catalog.descriptor_sync_metrics().snapshot().error, 1);
	}

	#[tokio::test]
	async fn resolve_table_auth_error_is_not_table_not_found() {
		let client = Arc::new(FakeDescriptorSyncClient::new([Err(
			ClientError::AuthorizationFailed,
		)]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let error = expect_catalog_error(
			catalog
				.resolve_table(&TableRef::with_schema("bench", "orders"))
				.await,
			"auth error",
		);

		assert!(matches!(error, CatalogError::AdminFailed { .. }));
	}

	#[tokio::test]
	async fn resolve_table_throttled_is_resource_exhausted() {
		let accountant = descriptor_sync_accountant(1);
		let _held = accountant.try_reserve(TenantId(7)).expect("hold slot");
		let client = Arc::new(FakeDescriptorSyncClient::new([]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			accountant,
		);

		let error = expect_catalog_error(
			catalog
				.resolve_table(&TableRef::with_schema("bench", "orders"))
				.await,
			"throttled",
		);

		assert!(matches!(error, CatalogError::ResourceExhausted { .. }));
		assert_eq!(client.call_count(), 0);
		assert_eq!(catalog.descriptor_sync_metrics().snapshot().throttled, 1);
	}

	#[tokio::test]
	async fn concurrent_same_table_bind_misses_issue_one_descriptor_get() {
		let descriptor = default_descriptor_with_identity(0xD1, 1);
		let client = Arc::new(FakeDescriptorSyncClient::held([Ok(Some(descriptor))]));
		let catalog = Arc::new(catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		));

		let owner_catalog = Arc::clone(&catalog);
		let owner =
			tokio::spawn(
				async move { owner_catalog.resolve_table(&TableRef::new("orders")).await },
			);
		client.wait_until_started().await;

		let waiter_catalog = Arc::clone(&catalog);
		let waiter = tokio::spawn(async move {
			waiter_catalog
				.resolve_table(&TableRef::with_schema("default", "orders"))
				.await
		});
		sleep(Duration::from_millis(10)).await;
		client.release();

		let owner = owner.await.expect("owner task").expect("owner result");
		let waiter = waiter.await.expect("waiter task").expect("waiter result");

		assert_eq!(client.call_count(), 1);
		assert_eq!(client.max_active(), 1);
		assert_eq!(owner.local_table_id, waiter.local_table_id);
		assert_eq!(catalog.descriptor_sync_metrics().snapshot().success, 1);
	}

	#[tokio::test]
	async fn concurrent_same_table_bind_misses_share_one_sync_reservation() {
		let descriptor = default_descriptor_with_identity(0xD2, 1);
		let client = Arc::new(FakeDescriptorSyncClient::held([Ok(Some(descriptor))]));
		let accountant = descriptor_sync_accountant(1);
		let catalog = Arc::new(catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			accountant.clone(),
		));

		let owner_catalog = Arc::clone(&catalog);
		let owner =
			tokio::spawn(
				async move { owner_catalog.resolve_table(&TableRef::new("orders")).await },
			);
		client.wait_until_started().await;

		let waiter_catalog = Arc::clone(&catalog);
		let waiter = tokio::spawn(async move {
			waiter_catalog
				.resolve_table(&TableRef::with_schema("default", "orders"))
				.await
		});
		sleep(Duration::from_millis(10)).await;

		assert_eq!(accountant.active(TenantId(7)), 1);
		client.release();
		owner.await.expect("owner task").expect("owner result");
		waiter.await.expect("waiter task").expect("waiter result");
		assert_eq!(accountant.active(TenantId(7)), 0);
	}

	#[tokio::test]
	async fn concurrent_same_table_bind_misses_converge_to_one_local_table_id() {
		let descriptor = default_descriptor_with_identity(0xD3, 1);
		let client = Arc::new(FakeDescriptorSyncClient::held([Ok(Some(descriptor))]));
		let catalog = Arc::new(catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		));

		let owner_catalog = Arc::clone(&catalog);
		let owner =
			tokio::spawn(
				async move { owner_catalog.resolve_table(&TableRef::new("orders")).await },
			);
		client.wait_until_started().await;
		let waiter_catalog = Arc::clone(&catalog);
		let waiter = tokio::spawn(async move {
			waiter_catalog
				.resolve_table(&TableRef::with_schema("default", "orders"))
				.await
		});
		sleep(Duration::from_millis(10)).await;
		client.release();

		let owner = owner.await.expect("owner task").expect("owner result");
		let waiter = waiter.await.expect("waiter task").expect("waiter result");

		assert_eq!(owner.local_table_id, waiter.local_table_id);
		assert_eq!(owner.local_table_id, TableId(1));
	}

	#[tokio::test]
	async fn qualified_default_and_unqualified_bind_misses_share_singleflight() {
		let descriptor = default_descriptor_with_identity(0xD4, 1);
		let client = Arc::new(FakeDescriptorSyncClient::held([Ok(Some(descriptor))]));
		let catalog = Arc::new(catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		));

		let unqualified = Arc::clone(&catalog);
		let unqualified =
			tokio::spawn(async move { unqualified.resolve_table(&TableRef::new("orders")).await });
		client.wait_until_started().await;
		let qualified = Arc::clone(&catalog);
		let qualified = tokio::spawn(async move {
			qualified
				.resolve_table(&TableRef::with_schema("default", "orders"))
				.await
		});
		sleep(Duration::from_millis(10)).await;
		client.release();

		unqualified
			.await
			.expect("unqualified task")
			.expect("unqualified");
		qualified.await.expect("qualified task").expect("qualified");
		assert_eq!(client.call_count(), 1);
	}

	#[tokio::test]
	async fn tenant_descriptor_sync_accountant_releases_on_cancelled_flight() {
		let descriptor = default_descriptor_with_identity(0xD5, 1);
		let client = Arc::new(FakeDescriptorSyncClient::held([Ok(Some(descriptor))]));
		let accountant = descriptor_sync_accountant(1);
		let catalog = Arc::new(catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			accountant.clone(),
		));

		let first_catalog = Arc::clone(&catalog);
		let first =
			tokio::spawn(
				async move { first_catalog.resolve_table(&TableRef::new("orders")).await },
			);
		client.wait_until_started().await;
		assert_eq!(accountant.active(TenantId(7)), 1);
		first.abort();
		let _ = first.await;
		assert_eq!(accountant.active(TenantId(7)), 0);

		let second_catalog = Arc::clone(&catalog);
		let second =
			tokio::spawn(
				async move { second_catalog.resolve_table(&TableRef::new("orders")).await },
			);
		client.wait_until_calls(2).await;
		client.release();
		second.await.expect("second task").expect("second resolve");
	}

	#[tokio::test]
	async fn descriptor_sync_waiter_observes_cancelled_owner() {
		let descriptor = default_descriptor_with_identity(0xD6, 1);
		let client = Arc::new(FakeDescriptorSyncClient::held([Ok(Some(descriptor))]));
		let catalog = Arc::new(catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		));

		let owner_catalog = Arc::clone(&catalog);
		let owner =
			tokio::spawn(
				async move { owner_catalog.resolve_table(&TableRef::new("orders")).await },
			);
		client.wait_until_started().await;

		let waiter_catalog = Arc::clone(&catalog);
		let waiter = tokio::spawn(async move {
			waiter_catalog
				.resolve_table(&TableRef::with_schema("default", "orders"))
				.await
		});
		sleep(Duration::from_millis(10)).await;
		owner.abort();
		let _ = owner.await;

		let result = timeout(Duration::from_secs(1), waiter)
			.await
			.expect("waiter completed")
			.expect("waiter task");
		let Err(error) = result else {
			panic!("waiter should observe cancelled owner");
		};
		match error {
			CatalogError::AdminFailed { message } => {
				assert!(message.contains("owner cancelled"));
			}
			other => panic!("unexpected waiter error: {other}"),
		}
	}

	#[tokio::test]
	async fn storage_scan_uses_synced_descriptor_after_bind_miss() {
		let descriptor = default_descriptor_with_identity(0xD7, 1);
		let registry = Arc::new(WendelonDescriptorRegistry::default());
		let client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(
			descriptor.clone(),
		))]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::clone(&registry),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let binding = catalog
			.resolve_table(&TableRef::new("orders"))
			.await
			.expect("resolve synced");
		let stored = registry
			.descriptor(TenantId(7), binding.local_table_id)
			.expect("storage-visible descriptor");

		assert_eq!(stored.table_object_id, descriptor.table_object_id);
		assert_eq!(
			stored.physical_descriptor_fingerprint,
			descriptor.physical_descriptor_fingerprint
		);
	}

	#[tokio::test]
	async fn sql_select_binds_wendelon_table_missing_from_startup_bootstrap() {
		let descriptor = default_descriptor_with_identity(0xD8, 1);
		let client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(
			descriptor.clone(),
		))]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);
		let plan = SqlPlanner::new()
			.plan("SELECT id, amount FROM orders")
			.expect("plan select");

		bind(&plan, &catalog, &PlannerConfig::default())
			.await
			.expect("bind select");

		assert_eq!(client.call_count(), 1);
	}

	#[tokio::test]
	async fn sql_insert_binds_wendelon_table_missing_from_startup_bootstrap() {
		let descriptor = default_descriptor_with_identity(0xD9, 1);
		let client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(descriptor))]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);
		let plan = SqlPlanner::new()
			.plan("INSERT INTO orders (id, amount, region) VALUES (1, 20, 'west')")
			.expect("plan insert");

		bind(&plan, &catalog, &PlannerConfig::default())
			.await
			.expect("bind insert");

		assert_eq!(client.call_count(), 1);
	}

	#[tokio::test]
	async fn create_if_not_exists_local_miss_does_not_descriptor_get() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let client = Arc::new(FakeDescriptorSyncClient::new([]));
		let catalog = catalog_with_fake_client(
			TenantId(7),
			Arc::new(WendelonDescriptorRegistry::default()),
			Arc::clone(&client),
			descriptor_sync_accountant(1),
		);

		let error = expect_catalog_error(
			catalog
				.create_table(&TableRef::new("orders"), schema, true)
				.await,
			"admin client missing",
		);

		assert!(matches!(error, CatalogError::AdminFailed { .. }));
		assert_eq!(client.call_count(), 0);
	}

	#[tokio::test]
	async fn wendelon_catalog_if_not_exists_recovers_compatible_remote_create_race() {
		let descriptor = default_descriptor_with_identity(0xDA, 1);
		let schema = Arc::new(descriptor.arrow_schema().expect("descriptor schema"));
		let admin = Arc::new(FakeSchemaUpdateClient::new([Err(
			ClientError::SchemaUpdateRejected {
				reason_code: 3,
				message: "table schema create cannot replace an existing table".to_string(),
			},
		)]));
		let descriptor_sync = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(
			descriptor.clone(),
		))]));
		let catalog = WendelonCatalog {
			client: Some(admin.clone()),
			descriptor_sync_client: Some(descriptor_sync.clone()),
			descriptor_sync_flights: Some(Arc::new(DescriptorSyncFlights::new(
				descriptor_sync_accountant(1),
			))),
			descriptor_sync_metrics: Arc::new(DescriptorSyncMetrics::default()),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
			tenant_id: TenantId(7),
			registry: Arc::new(WendelonDescriptorRegistry::default()),
		};

		let outcome = catalog
			.create_table_with_outcome(
				&TableRef::new("orders"),
				schema.clone(),
				CreateTableRowIdentity::PrimaryKey {
					column: "id".to_string(),
				},
				true,
			)
			.await
			.expect("compatible remote create race should resolve existing descriptor");

		assert!(!outcome.created);
		assert_eq!(outcome.binding.schema.as_ref(), schema.as_ref());
		assert_eq!(outcome.binding.table, descriptor.table_object_id);
		assert_eq!(admin.call_count(), 1);
		assert_eq!(descriptor_sync.call_count(), 1);
	}

	#[tokio::test]
	async fn registry_sync_descriptor_for_tenant_rejects_name_mismatch() {
		let registry = WendelonDescriptorRegistry::default();

		let error = expect_catalog_error(
			registry.sync_descriptor_for_tenant(
				TenantId(7),
				&TableRef::with_schema("bench", "invoices"),
				descriptor(),
			),
			"name mismatch",
		);

		assert!(matches!(error, CatalogError::AdminFailed { .. }));
	}

	#[tokio::test]
	async fn registry_sync_descriptor_for_tenant_allocates_fresh_local_table_id() {
		let descriptor = descriptor();
		let registry = WendelonDescriptorRegistry::from_descriptors_for_tenant(
			TenantId(7),
			[(
				TableId(7),
				named_descriptor_with_identity(0xA1, 1, "bench", "customers"),
			)],
		)
		.expect("registry");

		let resolved = registry
			.sync_descriptor_for_tenant(
				TenantId(7),
				&TableRef::with_schema("bench", "orders"),
				descriptor.clone(),
			)
			.expect("sync descriptor");

		assert_ne!(resolved.local_table_id, TableId(7));
		assert_eq!(resolved.local_table_id, TableId(8));
		assert_eq!(resolved.table, descriptor.table_object_id);
	}

	#[tokio::test]
	async fn registry_sync_descriptor_for_tenant_preserves_physical_fingerprint() {
		let descriptor = descriptor();
		let registry = WendelonDescriptorRegistry::default();

		let resolved = registry
			.sync_descriptor_for_tenant(
				TenantId(7),
				&TableRef::with_schema("bench", "orders"),
				descriptor.clone(),
			)
			.expect("sync descriptor");

		assert_eq!(resolved.table, descriptor.table_object_id);
		assert_eq!(
			resolved.fingerprint,
			descriptor.physical_descriptor_fingerprint
		);
	}

	#[tokio::test]
	async fn registry_sync_descriptor_for_tenant_returns_existing_same_identity() {
		let descriptor = descriptor();
		let registry = WendelonDescriptorRegistry::from_descriptors_for_tenant(
			TenantId(7),
			[(TableId(9), descriptor.clone())],
		)
		.expect("registry");

		let resolved = registry
			.sync_descriptor_for_tenant(
				TenantId(7),
				&TableRef::with_schema("bench", "orders"),
				descriptor,
			)
			.expect("same identity");

		assert_eq!(resolved.local_table_id, TableId(9));
	}

	#[tokio::test]
	async fn facts_refresh_updates_binding_without_descriptor_identity_change() {
		let descriptor = descriptor();
		let registry = WendelonDescriptorRegistry::from_descriptors_for_tenant_with_facts(
			TenantId(7),
			[(
				TableId(9),
				descriptor.clone(),
				Some(descriptor_optimizer_facts(
					&descriptor,
					Some(8_192),
					Some(1_000),
				)),
			)],
		)
		.expect("registry");

		let refreshed = registry
			.sync_descriptor_for_tenant_with_facts(
				TenantId(7),
				&TableRef::with_schema("bench", "orders"),
				descriptor.clone(),
				Some(descriptor_optimizer_facts(
					&descriptor,
					Some(1_024),
					Some(1_000),
				)),
			)
			.expect("refresh facts");

		assert_eq!(refreshed.local_table_id, TableId(9));
		assert_eq!(
			refreshed.optimizer_facts.byte_upper_bound,
			Some(ByteCount::new(1_024))
		);
		assert_eq!(
			registry
				.resolve_table(TenantId(7), &TableRef::with_schema("bench", "orders"))
				.expect("resolve refreshed facts")
				.optimizer_facts
				.byte_upper_bound,
			Some(ByteCount::new(1_024))
		);
	}

	#[tokio::test]
	async fn registry_sync_descriptor_for_tenant_rejects_existing_conflict() {
		let registry = WendelonDescriptorRegistry::from_descriptors_for_tenant(
			TenantId(7),
			[(TableId(9), descriptor_with_identity(0xCA, 3))],
		)
		.expect("registry");

		let error = expect_catalog_error(
			registry.sync_descriptor_for_tenant(
				TenantId(7),
				&TableRef::with_schema("bench", "orders"),
				descriptor_with_identity(0xCB, 3),
			),
			"conflict",
		);

		assert!(matches!(error, CatalogError::AdminFailed { .. }));
	}

	#[tokio::test]
	async fn registry_invalidate_descriptor_for_tenant_removes_all_aliases_and_payload() {
		let descriptor = descriptor();
		let registry = WendelonDescriptorRegistry::from_descriptors_for_tenant(
			TenantId(7),
			[(TableId(9), descriptor.clone())],
		)
		.expect("registry");

		let invalidated = registry
			.invalidate_descriptor_for_tenant(TenantId(7), TableId(9))
			.expect("invalidated descriptor");

		assert_eq!(invalidated.table_id, TableId(9));
		assert_eq!(invalidated.table_object_id, descriptor.table_object_id);
		assert_eq!(
			invalidated.fingerprint,
			descriptor.physical_descriptor_fingerprint
		);
		assert!(invalidated.refs.contains(&TableRef::new("orders")));
		assert!(
			invalidated
				.refs
				.contains(&TableRef::with_schema("bench", "orders"))
		);
		assert!(
			registry
				.resolve_table(TenantId(7), &TableRef::new("orders"))
				.is_err()
		);
		assert!(registry.resolve_table_id(TenantId(7), TableId(9)).is_err());
		assert!(registry.descriptor(TenantId(7), TableId(9)).is_err());
		assert!(
			registry
				.invalidate_descriptor_for_tenant(TenantId(7), TableId(9))
				.is_none()
		);
	}

	#[tokio::test]
	async fn registry_invalidate_descriptor_for_tenant_is_tenant_scoped() {
		let tenant_7_descriptor = descriptor_with_identity(0xA7, 7);
		let tenant_8_descriptor = descriptor_with_identity(0xA8, 8);
		let registry = WendelonDescriptorRegistry::default();
		registry
			.register_descriptor_for_tenant(TenantId(7), TableId(1), tenant_7_descriptor)
			.expect("tenant 7 descriptor");
		registry
			.register_descriptor_for_tenant(TenantId(8), TableId(1), tenant_8_descriptor.clone())
			.expect("tenant 8 descriptor");

		let invalidated = registry.invalidate_descriptor_for_tenant(TenantId(7), TableId(1));

		assert!(invalidated.is_some());
		assert!(
			registry
				.resolve_table(TenantId(7), &TableRef::new("orders"))
				.is_err()
		);
		assert_eq!(
			registry
				.resolve_table(TenantId(8), &TableRef::new("orders"))
				.expect("tenant 8 still present")
				.table,
			tenant_8_descriptor.table_object_id
		);
	}

	#[tokio::test]
	async fn descriptor_sync_is_tenant_scoped_across_same_table_name() {
		let tenant_7_descriptor = default_descriptor_with_identity(0xE7, 1);
		let tenant_8_descriptor = default_descriptor_with_identity(0xE8, 1);
		let registry = Arc::new(WendelonDescriptorRegistry::default());
		let tenant_7_client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(
			tenant_7_descriptor.clone(),
		))]));
		let tenant_8_client = Arc::new(FakeDescriptorSyncClient::new([Ok(Some(
			tenant_8_descriptor.clone(),
		))]));
		let tenant_7 = catalog_with_fake_client(
			TenantId(7),
			Arc::clone(&registry),
			Arc::clone(&tenant_7_client),
			descriptor_sync_accountant(1),
		);
		let tenant_8 = catalog_with_fake_client(
			TenantId(8),
			registry,
			Arc::clone(&tenant_8_client),
			descriptor_sync_accountant(1),
		);

		let resolved_7 = tenant_7
			.resolve_table(&TableRef::new("orders"))
			.await
			.expect("tenant 7");
		let resolved_8 = tenant_8
			.resolve_table(&TableRef::new("orders"))
			.await
			.expect("tenant 8");

		assert_eq!(resolved_7.table, tenant_7_descriptor.table_object_id);
		assert_eq!(resolved_8.table, tenant_8_descriptor.table_object_id);
		assert_ne!(resolved_7.table, resolved_8.table);
	}

	#[tokio::test]
	async fn wendelon_catalog_scoped_views_resolve_same_table_name_per_tenant() {
		let tenant_7_descriptor = descriptor_with_identity(0xA7, 7);
		let tenant_8_descriptor = descriptor_with_identity(0xA8, 8);
		let registry = Arc::new(WendelonDescriptorRegistry::default());
		registry
			.register_descriptor_for_tenant(TenantId(7), TableId(1), tenant_7_descriptor.clone())
			.expect("tenant 7 descriptor");
		registry
			.register_descriptor_for_tenant(TenantId(8), TableId(1), tenant_8_descriptor.clone())
			.expect("tenant 8 descriptor");
		let catalog = Arc::new(WendelonCatalog {
			client: None,
			descriptor_sync_client: None,
			descriptor_sync_flights: None,
			descriptor_sync_metrics: Arc::new(DescriptorSyncMetrics::default()),
			descriptor_refresh_metrics: Arc::new(DescriptorRefreshMetrics::default()),
			tenant_id: TenantId(1),
			registry,
		});

		let tenant_7 = Arc::clone(&catalog).scoped(TenantId(7));
		let tenant_8 = Arc::clone(&catalog).scoped(TenantId(8));
		let table = TableRef::with_schema("bench", "orders");
		let resolved_7 = tenant_7.resolve_table(&table).await.expect("tenant 7");
		let resolved_8 = tenant_8.resolve_table(&table).await.expect("tenant 8");

		assert_eq!(resolved_7.table, tenant_7_descriptor.table_object_id);
		assert_eq!(resolved_8.table, tenant_8_descriptor.table_object_id);
		assert_ne!(resolved_7.table, resolved_8.table);
	}

	#[tokio::test]
	async fn wendelon_registry_descriptor_lookup_uses_request_tenant() {
		let tenant_7_descriptor = descriptor_with_identity(0xB7, 7);
		let tenant_8_descriptor = descriptor_with_identity(0xB8, 8);
		let registry = WendelonDescriptorRegistry::default();
		registry
			.register_descriptor_for_tenant(TenantId(7), TableId(1), tenant_7_descriptor.clone())
			.expect("tenant 7 descriptor");
		registry
			.register_descriptor_for_tenant(TenantId(8), TableId(1), tenant_8_descriptor.clone())
			.expect("tenant 8 descriptor");

		assert_eq!(
			registry
				.descriptor(TenantId(7), TableId(1))
				.expect("tenant 7 descriptor")
				.table_object_id,
			tenant_7_descriptor.table_object_id
		);
		assert_eq!(
			registry
				.descriptor(TenantId(8), TableId(1))
				.expect("tenant 8 descriptor")
				.table_object_id,
			tenant_8_descriptor.table_object_id
		);
		assert!(registry.descriptor(TenantId(9), TableId(1)).is_err());
	}

	fn descriptor() -> TableSchemaDescriptor {
		descriptor_with_identity(0xCA, 3)
	}

	fn logical_descriptor(logical_type_id: u32) -> TableSchemaDescriptor {
		let schema = Schema::new(vec![
			field_with_logical_type_metadata(
				"id",
				DataType::Int64,
				false,
				crate::ir::LogicalTypeId(logical_type_id),
			),
			Field::new("amount", DataType::Int32, true),
		]);

		TableSchemaDescriptor::new(
			TableObjectId::new([0xCC; 16]),
			3,
			"bench",
			"orders",
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor")
	}

	fn default_descriptor_with_identity(id_byte: u8, generation: u64) -> TableSchemaDescriptor {
		named_descriptor_with_identity(id_byte, generation, "default", "orders")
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
