//! ADR 0158 test fixture: slabs whose records are of several tables or generations.

use std::sync::Arc;

use arrow::array::{Array, Int64Array, LargeStringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use super::TieredSlabPointer;
use super::core::{RecordLocation, StorageEngine};
use super::manager::SlabManager;
use super::multirow::{
	MultiRowSourceRow, encode_batch, pack_tombstone_multirow_source_rows_with_policy,
};
use crate::crypto::{
	SLAB_ENVELOPE_FORMAT_VERSION, SLAB_ENVELOPE_FORMAT_VERSION_WITH_STATS, TieredStatsBlockLocator,
};
use crate::schema::table::encode_table_write_row_count;
use crate::schema::{
	HybridTimestamp, Identity, Locality, LocalityPolicy, MultiRowLayoutDescriptor,
	PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
	TableSchemaDescriptor, TableWriteRequestMeta, TenantId, WriterNodeId,
	validate_table_write_request_batch,
};

/// One record of a slab.
#[derive(Clone, Copy)]
pub(crate) enum SlabRecord {
	/// A live row of the descriptor at this place in the test's list, with this key.
	Row(usize, i64),
	/// A tombstone whose stored table id is this table's.
	Tombstone(TableObjectId),
	/// A record that is no Arrow batch.
	Undecodable,
}

pub(crate) const MIXED_A: TableObjectId = TableObjectId::new([0x43; 16]);
pub(crate) const MIXED_B: TableObjectId = TableObjectId::new([0x44; 16]);

/// Whether an object's footer names a statistics block; its envelope version must agree.
pub(crate) fn object_has_statistics(
	version: u32,
	locator: Option<TieredStatsBlockLocator>,
) -> bool {
	let expected = if locator.is_some() {
		SLAB_ENVELOPE_FORMAT_VERSION_WITH_STATS
	} else {
		SLAB_ENVELOPE_FORMAT_VERSION
	};
	assert_eq!(version, expected, "{locator:?}");
	locator.is_some()
}

/// Whether a pointer names a statistics block; its three fields must agree.
pub(crate) fn pointer_has_statistics(pointer: &TieredSlabPointer) -> bool {
	let fields = [
		pointer.stats_format_version.is_some(),
		pointer.stats_block_len.is_some(),
		pointer.stats_block_hash128.is_some(),
	];
	assert_eq!(fields, [fields[0]; 3], "{pointer:?}");
	fields[0]
}

/// `table` at `generation`: an `id` key, and a nullable `note` from a schema-changing ADD.
pub(crate) fn mixed_table(
	table: TableObjectId,
	generation: u64,
	noted: bool,
) -> TableSchemaDescriptor {
	let mut fields = vec![Field::new("id", DataType::Int64, false)];
	if noted {
		fields.push(Field::new("note", DataType::LargeUtf8, true));
	}
	TableSchemaDescriptor::new(
		table,
		generation,
		"analytics",
		if table == MIXED_A {
			"mixed_a"
		} else {
			"mixed_b"
		},
		&Schema::new(fields),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::default_table_spread(),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// Appends `records` to `manager`'s active slab, in order; where each one is.
pub(crate) async fn append_records(
	manager: &Arc<SlabManager>,
	tenant: TenantId,
	descriptors: &[TableSchemaDescriptor],
	records: &[SlabRecord],
) -> Vec<RecordLocation> {
	let mut locations = Vec::new();
	for (at, record) in records.iter().enumerate() {
		let hlc = HybridTimestamp {
			physical_ms: 100 + at as u64,
			logical: 0,
			node_id: 1,
		};
		let location = match *record {
			SlabRecord::Undecodable => {
				manager
					.append(tenant, Identity::new([0x44; 32]), hlc, b"legacy-row")
					.await
			}
			SlabRecord::Tombstone(table) => {
				let packed = pack_tombstone_multirow_source_rows_with_policy(
					MultiRowLayoutDescriptor::default(),
					&[MultiRowSourceRow {
						source_row_index: 0,
						key_identity: Identity::new([0x45; 32]),
						routing_locality: Locality::new(0x45),
						row_hlc: hlc,
						is_tombstone: true,
						partition: None,
						table_object_id: Some(table),
					}],
					Default::default(),
				)
				.unwrap()
				.remove(0);
				let entries: Vec<_> = packed
					.encoded
					.rows
					.iter()
					.copied()
					.map(Into::into)
					.collect();
				manager
					.append_durable_multirow_with_locality(tenant, &packed.encoded.frame, &entries)
					.await
			}
			SlabRecord::Row(descriptor, key) => {
				let descriptor = &descriptors[descriptor];
				let schema = descriptor.arrow_schema().unwrap();
				let mut columns: Vec<Arc<dyn Array>> = vec![Arc::new(Int64Array::from(vec![key]))];
				if schema.fields().len() == 2 {
					columns.push(Arc::new(LargeStringArray::from(vec![Some("n")])));
				}
				let batch = RecordBatch::try_new(Arc::new(schema), columns).unwrap();
				let mut meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
				meta.tenant_id = tenant;
				meta.table_object_id = descriptor.table_object_id;
				meta.schema_generation = descriptor.schema_generation;
				meta.row_count = encode_table_write_row_count(1).unwrap();
				let admission = validate_table_write_request_batch(
					&meta,
					&batch,
					descriptor,
					WriterNodeId::ZERO,
					meta.client_hlc,
				)
				.unwrap();
				manager
					.append_durable_with_locality(
						tenant,
						admission.key_identities[0],
						admission.localities[0],
						hlc,
						&encode_batch(&batch).unwrap(),
					)
					.await
			}
		};
		locations.push(location.unwrap());
	}
	locations
}
