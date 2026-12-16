//! Byte and behaviour goldens for the Wendelon primitives that ADR 0748 moves to a
//! new crate: optimizer facts, runtime filters, PBC, aggregate states, hashes, the
//! table descriptor, the schema IPC codec, error field types and status codes.
//!
//! Each test owns one fixture file under `tests/fixtures/primitive_encodings/`. Before
//! it observes anything, a test declares its complete case list, each case with its
//! expected outcome, from static inputs only: straight-line cases by name, and
//! loop-generated cases from the same input arrays the loops iterate. The fixture
//! helper fails when an observation is missing, undeclared or has another outcome, so a
//! skipped call or a renamed case fails. The properties the plan requires (a decode
//! equals its input, a null key gives none, an unnamed status is "unknown") are
//! asserted, not recorded. The recorded values pin what the code does today; a
//! difference is a behaviour change.

#[path = "support/fixture_file.rs"]
mod fixture_file;

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
	Array, ArrayRef, BooleanArray, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
	StringArray, TimestampMillisecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use arrow::ipc::{Message, MessageArgs, MessageHeader, MetadataVersion};
use arrow::record_batch::RecordBatch;
use fixture_file::{FixtureFile, Outcome, hex};
use wendelon::hash;
use wendelon::integration::compute::HeldDropProgress;
use wendelon::schema::aggregate::{
	AGG_FORMAT_VERSION, AggRejectCode, AggregateBudgets, AggregateExpression, AggregateFunctionTag,
	AggregatePartial, AggregateRequest, AggregateResponse, AggregateState, AggregateStatus,
	encode_aggregate_state,
};
use wendelon::schema::core::{Consistency, HybridTimestamp, ReadStatus, WriteStatus};
use wendelon::schema::ctas::CtasIntentFingerprint;
use wendelon::schema::optimizer_facts::{
	ARROW_STATS_TAG_BINARY, ARROW_STATS_TAG_BOOLEAN, ARROW_STATS_TAG_DATE32,
	ARROW_STATS_TAG_DATE64, ARROW_STATS_TAG_FLOAT32, ARROW_STATS_TAG_FLOAT64, ARROW_STATS_TAG_INT8,
	ARROW_STATS_TAG_INT16, ARROW_STATS_TAG_INT32, ARROW_STATS_TAG_INT64,
	ARROW_STATS_TAG_LARGE_BINARY, ARROW_STATS_TAG_LARGE_UTF8, ARROW_STATS_TAG_OPAQUE_UNSUPPORTED,
	ARROW_STATS_TAG_TIMESTAMP_MICROSECOND, ARROW_STATS_TAG_TIMESTAMP_MILLISECOND,
	ARROW_STATS_TAG_TIMESTAMP_NANOSECOND, ARROW_STATS_TAG_UINT8, ARROW_STATS_TAG_UINT16,
	ARROW_STATS_TAG_UINT32, ARROW_STATS_TAG_UINT64, ARROW_STATS_TAG_UTF8, ColumnGroupNdvFact,
	ColumnGroupTopKEntry, ColumnGroupTopKFact, ColumnHeavyHitterEntry, ColumnHeavyHitterFact,
	ColumnNdvFact, ColumnRangeDistributionFact, ColumnRangeFact, NdvFact, RangeDistributionBucket,
	TableOptimizerFacts, decode_float32_optimizer_fact_scalar,
	decode_float64_optimizer_fact_scalar, decode_signed_optimizer_fact_scalar,
	decode_table_optimizer_facts, encode_float32_optimizer_fact_scalar,
	encode_float64_optimizer_fact_scalar, encode_signed_optimizer_fact_scalar,
	encode_table_optimizer_facts, encode_unsigned_optimizer_fact_scalar, range_fact_tag_supported,
};
use wendelon::schema::pbc::{
	MAX_BYTECODE_BYTES, OP_AND, OP_EQ, OP_GT, OP_GTE, OP_IN_LIST, OP_IS_NOT_NULL, OP_IS_NULL,
	OP_LT, OP_LTE, OP_NEQ, OP_NOT, OP_OR, OP_PROJECT, OP_PUSH_BOOL, OP_PUSH_COL, OP_PUSH_FLOAT,
	OP_PUSH_INT, OP_PUSH_STR, OP_PUSH_TS, Program, STACK_DEPTH_LIMIT, survival_mask,
};
use wendelon::schema::runtime_filter::{
	RUNTIME_FILTER_HASH_SEED, RUNTIME_FILTER_KEY_ENCODING_VERSION, RuntimeFilterBloom,
	RuntimeFilterDescriptor, RuntimeFilterDropReason, RuntimeFilterKeyType, RuntimeFilterKind,
	encode_runtime_filter_key, encode_runtime_filter_row, insert_runtime_filter_encoded_key,
	runtime_filter_exact_set_from_encoded_keys, runtime_filter_exact_set_keys,
	runtime_filter_might_contain,
};
use wendelon::schema::table::{
	ClusteringColumnSpec, ColumnBloomSpec, ColumnHllSpec, ColumnLocalityDescriptor,
	ColumnRangeDistributionSpec, ColumnStatsPolicy, HllPrecision, LocalityPolicy,
	MultiRowLayoutDescriptor, PbcRejectCode, PrimaryKeyDescriptor, ProjectionFunction,
	RecordBodyCompressionPolicy, RecordLayoutPolicy, RowIdentityPolicy, STORAGE_ROW_HLC_COLUMN,
	STORAGE_ROW_KEY_ID_COLUMN, STORAGE_ROW_PARTITION_COLUMN, STORAGE_ROW_ROUTING_LOCALITY_COLUMN,
	STORAGE_ROW_TABLE_OBJECT_ID_COLUMN, STORAGE_ROW_TOMBSTONE_COLUMN, SchemaEvolutionPolicy,
	TABLE_SPREAD_DEFAULT_FACTOR, TABLE_SPREAD_DEFAULT_PREFIX_BITS, TableObjectId,
	TableSchemaDescriptor, decode_arrow_schema_ipc, decode_table_schema_descriptors,
	encode_arrow_schema_ipc, encode_table_schema_descriptor_v1, encode_table_schema_descriptors,
};
use wendelon::schema::units::{AggregateExpressionIndex, AggregateRequestId, KllK, TenantId};
use wendelon::storage::aggregate::merge_aggregate_responses;
use wendelon::storage::sketch::{HllRegisters, KllSketch};
use wendelon_client::TableReferenceIntegrityFailure;

// ============================================================
//  Shared helpers
// ============================================================

/// A declared case that must be observed as a value.
fn declare_ok(case: impl Into<String>) -> (String, Outcome) {
	(case.into(), Outcome::Ok)
}

/// A declared case that must be observed as an error.
fn declare_refused(case: impl Into<String>) -> (String, Outcome) {
	(case.into(), Outcome::Refused)
}

/// The observations of one fixture file, against a declaration made before any of
/// them. `finish` hands the declaration to the fixture helper and records every
/// observation (`Ok` as `ok`, `Err` as `refused`); the helper then fails on a declared
/// case never observed, an observed case never declared, or an outcome that differs
/// from its declaration.
struct Cases {
	relative: &'static str,
	declared: Vec<(String, Outcome)>,
	observed: Vec<(String, Result<String, String>)>,
}

impl Cases {
	fn new(relative: &'static str, declared: Vec<(String, Outcome)>) -> Self {
		Self {
			relative,
			declared,
			observed: Vec::new(),
		}
	}

	/// Record an observation: the value, or the error's rendering.
	fn record(&mut self, case: impl Into<String>, observed: Result<String, String>) {
		self.observed.push((case.into(), observed));
	}

	/// Record an observation that cannot fail.
	fn value(&mut self, case: impl Into<String>, value: impl Into<String>) {
		self.record(case, Ok(value.into()));
	}

	fn finish(self) {
		let declared: Vec<(&str, Outcome)> = self
			.declared
			.iter()
			.map(|(case, outcome)| (case.as_str(), *outcome))
			.collect();
		let mut file = FixtureFile::new(
			env!("CARGO_MANIFEST_DIR"),
			env!("CARGO_PKG_NAME"),
			self.relative,
			&declared,
		);
		for (case, observed) in &self.observed {
			match observed {
				Ok(value) => file.ok(case, value),
				Err(error) => file.refused(case, error),
			}
		}
		file.finish();
	}
}

fn io_error(error: &std::io::Error) -> String {
	format!("{:?}: {}", error.kind(), error)
}

/// The error, then the kind of the `io::Error` it wraps, if it wraps one.
fn io_error_with_inner(error: &std::io::Error) -> String {
	let inner = error
		.get_ref()
		.and_then(|inner| inner.downcast_ref::<std::io::Error>())
		.map(std::io::Error::kind);
	format!("{:?}: {}; inner {:?}", error.kind(), error, inner)
}

fn io_result<T>(
	result: std::io::Result<T>,
	render: impl FnOnce(T) -> String,
) -> Result<String, String> {
	result.map(render).map_err(|error| io_error(&error))
}

fn display_or_none<T: std::fmt::Display>(value: Option<T>) -> String {
	value.map_or_else(|| "none".to_string(), |value| value.to_string())
}

fn int64_scalar(value: i64) -> Vec<u8> {
	encode_signed_optimizer_fact_scalar(value, 8).expect("an i64 fits eight bytes")
}

const TABLE_ID: [u8; 16] = [0x6d; 16];

fn descriptor_schema() -> Schema {
	Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("region", DataType::LargeUtf8, true),
	])
}

fn descriptor(
	identity: RowIdentityPolicy,
	locality: LocalityPolicy,
	layout: RecordLayoutPolicy,
) -> std::io::Result<TableSchemaDescriptor> {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new(TABLE_ID),
		1,
		"goldens",
		"primitive_encodings",
		&descriptor_schema(),
		identity,
		locality,
		layout,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
}

fn primary_key() -> RowIdentityPolicy {
	RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id"))
}

fn multi_row() -> RecordLayoutPolicy {
	RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default())
}

fn column_projection() -> LocalityPolicy {
	LocalityPolicy::ColumnProjection(ColumnLocalityDescriptor {
		columns: vec![ClusteringColumnSpec {
			name: "id".to_string(),
			width_bits: 16,
			string_prefix_bytes: None,
		}],
		projection: ProjectionFunction::ZOrder,
		spread_factor: TABLE_SPREAD_DEFAULT_FACTOR,
		prefix_bits: TABLE_SPREAD_DEFAULT_PREFIX_BITS,
	})
}

/// A descriptor with one change applied after construction, its fingerprints
/// refreshed and the result validated.
fn with_change(
	base: std::io::Result<TableSchemaDescriptor>,
	change: impl FnOnce(&mut TableSchemaDescriptor),
) -> std::io::Result<TableSchemaDescriptor> {
	let mut descriptor = base?;
	change(&mut descriptor);
	descriptor.refresh_descriptor_fingerprints()?;
	descriptor.validate()?;
	Ok(descriptor)
}

/// The primary-key, table-spread, single-row descriptor the other groups borrow their
/// fingerprints from.
fn fixed_descriptor() -> TableSchemaDescriptor {
	descriptor(
		primary_key(),
		LocalityPolicy::default_table_spread(),
		RecordLayoutPolicy::SingleRow,
	)
	.expect("the fixed descriptor is valid")
}

// ============================================================
//  Group 1: optimizer facts
// ============================================================

const STATS_TAGS: [(&str, u8); 21] = [
	("int8", ARROW_STATS_TAG_INT8),
	("int16", ARROW_STATS_TAG_INT16),
	("int32", ARROW_STATS_TAG_INT32),
	("int64", ARROW_STATS_TAG_INT64),
	("uint8", ARROW_STATS_TAG_UINT8),
	("uint16", ARROW_STATS_TAG_UINT16),
	("uint32", ARROW_STATS_TAG_UINT32),
	("uint64", ARROW_STATS_TAG_UINT64),
	("float32", ARROW_STATS_TAG_FLOAT32),
	("float64", ARROW_STATS_TAG_FLOAT64),
	("opaque_unsupported", ARROW_STATS_TAG_OPAQUE_UNSUPPORTED),
	("utf8", ARROW_STATS_TAG_UTF8),
	("large_utf8", ARROW_STATS_TAG_LARGE_UTF8),
	("binary", ARROW_STATS_TAG_BINARY),
	("large_binary", ARROW_STATS_TAG_LARGE_BINARY),
	(
		"timestamp_millisecond",
		ARROW_STATS_TAG_TIMESTAMP_MILLISECOND,
	),
	(
		"timestamp_microsecond",
		ARROW_STATS_TAG_TIMESTAMP_MICROSECOND,
	),
	("timestamp_nanosecond", ARROW_STATS_TAG_TIMESTAMP_NANOSECOND),
	("date32", ARROW_STATS_TAG_DATE32),
	("date64", ARROW_STATS_TAG_DATE64),
	("boolean", ARROW_STATS_TAG_BOOLEAN),
];

fn table_optimizer_facts() -> TableOptimizerFacts {
	TableOptimizerFacts {
		table_object_id: TableObjectId::new(TABLE_ID),
		schema_generation: 3,
		physical_descriptor_fingerprint: fixed_descriptor().physical_descriptor_fingerprint,
		producer_epoch: 9,
		row_upper_bound: Some(1_000),
		column_ndv: vec![
			ColumnNdvFact {
				column_ordinal: 0,
				distinct: NdvFact::Exact { count: 999 },
			},
			ColumnNdvFact {
				column_ordinal: 1,
				distinct: NdvFact::Approx {
					estimate: 12,
					rel_err_ppm: 20_000,
				},
			},
		],
		column_range: vec![ColumnRangeFact {
			column_ordinal: 0,
			arrow_type_tag: ARROW_STATS_TAG_INT64,
			null_count: 1,
			non_null_count: 999,
			min: Some(int64_scalar(-5)),
			max: Some(int64_scalar(77)),
		}],
		column_range_distributions: vec![ColumnRangeDistributionFact {
			column_ordinal: 0,
			arrow_type_tag: ARROW_STATS_TAG_INT64,
			non_null_count: 999,
			rank_error_ppm: 10_000,
			buckets: vec![
				RangeDistributionBucket {
					lower: int64_scalar(-5),
					upper: int64_scalar(30),
					count: 500,
				},
				RangeDistributionBucket {
					lower: int64_scalar(31),
					upper: int64_scalar(77),
					count: 499,
				},
			],
		}],
		column_heavy_hitters: vec![ColumnHeavyHitterFact {
			column_ordinal: 1,
			arrow_type_tag: ARROW_STATS_TAG_LARGE_UTF8,
			entries: vec![ColumnHeavyHitterEntry {
				value_key: b"north".to_vec(),
				frequency: 300,
			}],
		}],
		column_group_top_k: vec![ColumnGroupTopKFact {
			column_ordinals: vec![0, 1],
			arrow_type_tags: vec![ARROW_STATS_TAG_INT64, ARROW_STATS_TAG_LARGE_UTF8],
			entries: vec![ColumnGroupTopKEntry {
				value_keys: vec![int64_scalar(1), b"north".to_vec()],
				frequency: 7,
			}],
		}],
		column_group_ndv: vec![ColumnGroupNdvFact {
			column_ordinals: vec![0, 1],
			distinct: NdvFact::Exact { count: 998 },
		}],
	}
}

/// The signed scalar inputs of one width, by case label.
fn signed_values(min: i64, max: i64) -> [(&'static str, i64); 5] {
	[
		("min", min),
		("minus_one", -1),
		("zero", 0),
		("one", 1),
		("max", max),
	]
}

/// The unsigned scalar inputs of one width, by case label.
fn unsigned_values(max: u64) -> [(&'static str, u64); 3] {
	[("zero", 0), ("one", 1), ("max", max)]
}

#[test]
fn optimizer_fact_scalars_keep_their_bytes() {
	let signed_widths = [
		(1_usize, i64::from(i8::MIN), i64::from(i8::MAX)),
		(2, i64::from(i16::MIN), i64::from(i16::MAX)),
		(4, i64::from(i32::MIN), i64::from(i32::MAX)),
		(8, i64::MIN, i64::MAX),
	];
	let unsigned_widths = [
		(1_usize, u64::from(u8::MAX)),
		(2, u64::from(u16::MAX)),
		(4, u64::from(u32::MAX)),
		(8, u64::MAX),
	];
	let float32_values = [
		("minus_max", -f32::MAX),
		("minus_one_and_a_half", -1.5),
		("minus_zero", -0.0),
		("zero", 0.0),
		("smallest_subnormal", f32::from_bits(1)),
		("one_and_a_half", 1.5),
		("max", f32::MAX),
	];
	let float64_values = [
		("minus_max", -f64::MAX),
		("minus_one_and_a_half", -1.5),
		("minus_zero", -0.0),
		("zero", 0.0),
		("smallest_subnormal", f64::from_bits(1)),
		("one_and_a_half", 1.5),
		("max", f64::MAX),
	];

	let mut declared = Vec::new();
	for (width, min, max) in signed_widths {
		for (label, _) in signed_values(min, max) {
			declared.push(declare_ok(format!("signed.width_{width}.{label}.decode")));
			declared.push(declare_ok(format!("signed.width_{width}.{label}.encode")));
		}
	}
	declared.push(declare_refused("signed.error.bad_width"));
	declared.push(declare_refused("signed.error.exceeds_width"));
	for (width, max) in unsigned_widths {
		for (label, _) in unsigned_values(max) {
			declared.push(declare_ok(format!("unsigned.width_{width}.{label}.encode")));
		}
	}
	declared.push(declare_refused("unsigned.error.bad_width"));
	declared.push(declare_refused("unsigned.error.exceeds_width"));
	for (label, _) in float32_values {
		declared.push(declare_ok(format!("float32.{label}.decode")));
		declared.push(declare_ok(format!("float32.{label}.encode")));
	}
	declared.push(declare_refused("float32.error.non_finite"));
	for (label, _) in float64_values {
		declared.push(declare_ok(format!("float64.{label}.decode")));
		declared.push(declare_ok(format!("float64.{label}.encode")));
	}
	declared.push(declare_refused("float64.error.non_finite"));
	declared.push(declare_ok("facts.encode"));
	for (label, _) in STATS_TAGS {
		declared.push(declare_ok(format!("tag.{label}")));
	}
	let mut cases = Cases::new("primitive_encodings/optimizer_facts.txt", declared);

	for (width, min, max) in signed_widths {
		for (label, value) in signed_values(min, max) {
			let case = format!("signed.width_{width}.{label}");
			let encoded = encode_signed_optimizer_fact_scalar(value, width);
			let decoded = encoded
				.as_ref()
				.map(|bytes| display_or_none(decode_signed_optimizer_fact_scalar(bytes)))
				.map_err(io_error);
			cases.record(format!("{case}.decode"), decoded);
			cases.record(
				format!("{case}.encode"),
				io_result(encoded, |bytes| hex(&bytes)),
			);
		}
	}
	cases.record(
		"signed.error.bad_width",
		io_result(encode_signed_optimizer_fact_scalar(1, 3), |bytes| {
			hex(&bytes)
		}),
	);
	cases.record(
		"signed.error.exceeds_width",
		io_result(encode_signed_optimizer_fact_scalar(128, 1), |bytes| {
			hex(&bytes)
		}),
	);

	// There is no unsigned decoder, so the unsigned scalars pin only their encoding.
	for (width, max) in unsigned_widths {
		for (label, value) in unsigned_values(max) {
			cases.record(
				format!("unsigned.width_{width}.{label}.encode"),
				io_result(
					encode_unsigned_optimizer_fact_scalar(value, width),
					|bytes| hex(&bytes),
				),
			);
		}
	}
	cases.record(
		"unsigned.error.bad_width",
		io_result(encode_unsigned_optimizer_fact_scalar(1, 3), |bytes| {
			hex(&bytes)
		}),
	);
	cases.record(
		"unsigned.error.exceeds_width",
		io_result(encode_unsigned_optimizer_fact_scalar(256, 1), |bytes| {
			hex(&bytes)
		}),
	);

	for (label, value) in float32_values {
		let encoded = encode_float32_optimizer_fact_scalar(value);
		let decoded = encoded
			.as_ref()
			.map(|bytes| {
				display_or_none(
					decode_float32_optimizer_fact_scalar(bytes)
						.map(|value| format!("{:08x}", value.to_bits())),
				)
			})
			.map_err(io_error);
		cases.record(format!("float32.{label}.decode"), decoded);
		cases.record(
			format!("float32.{label}.encode"),
			io_result(encoded, |bytes| hex(&bytes)),
		);
	}
	cases.record(
		"float32.error.non_finite",
		io_result(encode_float32_optimizer_fact_scalar(f32::NAN), |bytes| {
			hex(&bytes)
		}),
	);

	for (label, value) in float64_values {
		let encoded = encode_float64_optimizer_fact_scalar(value);
		let decoded = encoded
			.as_ref()
			.map(|bytes| {
				display_or_none(
					decode_float64_optimizer_fact_scalar(bytes)
						.map(|value| format!("{:016x}", value.to_bits())),
				)
			})
			.map_err(io_error);
		cases.record(format!("float64.{label}.decode"), decoded);
		cases.record(
			format!("float64.{label}.encode"),
			io_result(encoded, |bytes| hex(&bytes)),
		);
	}
	cases.record(
		"float64.error.non_finite",
		io_result(encode_float64_optimizer_fact_scalar(f64::NAN), |bytes| {
			hex(&bytes)
		}),
	);

	// The plan requires the facts to decode to the value encoded.
	let facts = table_optimizer_facts();
	let encoded = encode_table_optimizer_facts(&facts);
	if let Ok(bytes) = &encoded {
		let decoded = decode_table_optimizer_facts(bytes)
			.unwrap_or_else(|error| panic!("encoded table optimizer facts must decode: {error}"));
		assert_eq!(
			decoded, facts,
			"table optimizer facts filling every field must decode to the value encoded"
		);
	}
	cases.record("facts.encode", io_result(encoded, |bytes| hex(&bytes)));

	for (label, tag) in STATS_TAGS {
		cases.value(
			format!("tag.{label}"),
			format!("{tag:02x} supported={}", range_fact_tag_supported(tag)),
		);
	}

	cases.finish();
}

// ============================================================
//  Group 2: runtime filters
// ============================================================

const PROBES: [Option<i64>; 7] = [
	Some(3),
	Some(42),
	Some(-8),
	Some(4),
	Some(1_000),
	Some(-9),
	None,
];

fn drop_reason(reason: RuntimeFilterDropReason) -> String {
	reason.as_str().to_string()
}

fn render_key(key: Result<Option<Vec<u8>>, RuntimeFilterDropReason>) -> Result<String, String> {
	key.map(|key| display_or_none(key.map(|bytes| hex(&bytes))))
		.map_err(drop_reason)
}

fn int64_key(value: i64) -> Vec<u8> {
	encode_runtime_filter_key(&Int64Array::from(vec![value]), 0)
		.expect("an Int64 key encodes")
		.expect("a non-null key is present")
}

#[test]
fn runtime_filter_encodings_keep_their_bytes() {
	let keys: [(&str, ArrayRef); 10] = [
		(
			"key.int8",
			Arc::new(Int8Array::from(vec![-2_i8])) as ArrayRef,
		),
		(
			"key.int16",
			Arc::new(Int16Array::from(vec![-300_i16])) as ArrayRef,
		),
		(
			"key.int32",
			Arc::new(Int32Array::from(vec![-70_000_i32])) as ArrayRef,
		),
		(
			"key.int64",
			Arc::new(Int64Array::from(vec![-5_000_000_000_i64])) as ArrayRef,
		),
		(
			"key.uint8",
			Arc::new(UInt8Array::from(vec![200_u8])) as ArrayRef,
		),
		(
			"key.uint16",
			Arc::new(UInt16Array::from(vec![60_000_u16])) as ArrayRef,
		),
		(
			"key.uint32",
			Arc::new(UInt32Array::from(vec![4_000_000_000_u32])) as ArrayRef,
		),
		(
			"key.uint64",
			Arc::new(UInt64Array::from(vec![u64::MAX])) as ArrayRef,
		),
		(
			"key.utf8",
			Arc::new(StringArray::from(vec!["nilket"])) as ArrayRef,
		),
		(
			"key.null",
			Arc::new(Int64Array::from(vec![None::<i64>])) as ArrayRef,
		),
	];
	let drop_reasons = [
		(
			"drop_reason.decode_failed",
			RuntimeFilterDropReason::DecodeFailed,
		),
		(
			"drop_reason.fingerprint_mismatch",
			RuntimeFilterDropReason::FingerprintMismatch,
		),
		(
			"drop_reason.unsupported_shape",
			RuntimeFilterDropReason::UnsupportedShape,
		),
		(
			"drop_reason.materialization_incompatible",
			RuntimeFilterDropReason::MaterializationIncompatible,
		),
	];

	let mut declared = vec![declare_ok("key_encoding_version"), declare_ok("hash_seed")];
	for (case, _) in &keys {
		declared.push(declare_ok(*case));
	}
	declared.extend([
		declare_ok("row.int64_utf8"),
		declare_ok("bloom.payload"),
		declare_ok("exact_set.encoded"),
		declare_ok("exact_set.keys"),
		declare_ok("might_contain.bloom"),
		declare_ok("might_contain.exact_set"),
	]);
	for (case, _) in drop_reasons {
		declared.push(declare_ok(case));
	}
	declared.extend([
		declare_ok("descriptor.bloom.postcard"),
		declare_ok("descriptor.exact_set.postcard"),
	]);
	let mut cases = Cases::new("primitive_encodings/runtime_filter.txt", declared);

	cases.value(
		"key_encoding_version",
		RUNTIME_FILTER_KEY_ENCODING_VERSION.to_string(),
	);
	cases.value("hash_seed", format!("{RUNTIME_FILTER_HASH_SEED:016x}"));

	for (case, array) in &keys {
		cases.record(
			*case,
			render_key(encode_runtime_filter_key(array.as_ref(), 0)),
		);
	}
	// The plan requires a null key to give none.
	let null_key = Int64Array::from(vec![None::<i64>]);
	assert!(
		matches!(encode_runtime_filter_key(&null_key, 0), Ok(None)),
		"a null runtime filter key must encode to none"
	);

	let left = Int64Array::from(vec![42_i64]);
	let right = StringArray::from(vec!["k"]);
	let row: [&dyn Array; 2] = [&left, &right];
	cases.record(
		"row.int64_utf8",
		render_key(encode_runtime_filter_row(&row, 0)),
	);

	let mut payload = vec![0_u8; 128];
	for value in [3_i64, 17, 42, 1_001, -8] {
		insert_runtime_filter_encoded_key(
			&mut payload,
			1_024,
			3,
			RUNTIME_FILTER_HASH_SEED,
			&int64_key(value),
		);
	}
	cases.value("bloom.payload", hex(&payload));

	// Unsorted, with a duplicate: the builder sorts and deduplicates.
	let unsorted = [42_i64, 3, 42, -8, 17].map(int64_key).to_vec();
	let exact_set = runtime_filter_exact_set_from_encoded_keys(unsorted, 1_024);
	cases.record(
		"exact_set.encoded",
		exact_set
			.as_ref()
			.map(|set| {
				format!(
					"count={} bytes={}",
					set.encoded_key_count,
					hex(&set.encoded_keys)
				)
			})
			.map_err(|reason| drop_reason(*reason)),
	);
	let exact_set = exact_set.expect("the exact set builds");
	cases.record(
		"exact_set.keys",
		runtime_filter_exact_set_keys(&exact_set)
			.map(|keys| {
				keys.iter()
					.map(|key| hex(key))
					.collect::<Vec<_>>()
					.join(",")
			})
			.map_err(drop_reason),
	);

	let fingerprint = fixed_descriptor().physical_descriptor_fingerprint;
	let bloom = RuntimeFilterDescriptor {
		key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
		key_types: vec![RuntimeFilterKeyType::Int64],
		probe_key_columns: vec![0],
		kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
			hash_seed: RUNTIME_FILTER_HASH_SEED,
			bit_count: 1_024,
			hash_count: 3,
			byte_budget: 128,
			target_fp_rate_bp: 100,
			payload,
		}),
		probe_descriptor_fingerprint: fingerprint,
	};
	let exact = RuntimeFilterDescriptor {
		key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
		key_types: vec![RuntimeFilterKeyType::Int64],
		probe_key_columns: vec![0],
		kind: RuntimeFilterKind::ExactSet(exact_set),
		probe_descriptor_fingerprint: fingerprint,
	};

	let probes = Int64Array::from(PROBES.to_vec());
	for (case, filter) in [
		("might_contain.bloom", &bloom),
		("might_contain.exact_set", &exact),
	] {
		let answers = PROBES
			.iter()
			.enumerate()
			.map(|(row, probe)| {
				runtime_filter_might_contain(filter, &probes, row)
					.map(|hit| format!("{}={hit}", display_or_none(*probe)))
			})
			.collect::<Result<Vec<_>, _>>();
		cases.record(
			case,
			answers
				.map(|answers| answers.join(" "))
				.map_err(drop_reason),
		);
	}

	for (case, reason) in drop_reasons {
		cases.value(case, reason.as_str());
	}

	for (case, filter) in [
		("descriptor.bloom.postcard", &bloom),
		("descriptor.exact_set.postcard", &exact),
	] {
		cases.record(
			case,
			postcard::to_allocvec(filter)
				.map(|bytes| hex(&bytes))
				.map_err(|error| error.to_string()),
		);
	}

	cases.finish();
}

// ============================================================
//  Group 3: PBC
// ============================================================

const REJECT_CODES: [PbcRejectCode; 42] = [
	PbcRejectCode::NONE,
	PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
	PbcRejectCode::PBC_REJECT_SCHEMA_UNKNOWN,
	PbcRejectCode::PBC_REJECT_COLUMN_TYPE_MISMATCH,
	PbcRejectCode::PBC_REJECT_PK_MISSING,
	PbcRejectCode::PBC_REJECT_PK_NULL,
	PbcRejectCode::PBC_REJECT_PK_TYPE_UNSUPPORTED,
	PbcRejectCode::PBC_REJECT_DUPLICATE_PK_IN_BATCH,
	PbcRejectCode::PBC_REJECT_LOCALITY_UNSUPPORTED,
	PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
	PbcRejectCode::PBC_REJECT_ROW_COUNT_MISMATCH,
	PbcRejectCode::PBC_REJECT_TOMBSTONE_PACKING_FAILED,
	PbcRejectCode::PBC_REJECT_CLUSTERING_TOO_WIDE,
	PbcRejectCode::PBC_REJECT_CLUSTERING_EMPTY,
	PbcRejectCode::PBC_REJECT_CLUSTERING_COLUMN_UNKNOWN,
	PbcRejectCode::PBC_REJECT_CLUSTERING_TYPE_UNSUPPORTED,
	PbcRejectCode::PBC_REJECT_CLUSTERING_NULLABLE,
	PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_OVERFLOW,
	PbcRejectCode::PBC_REJECT_CLUSTERING_WIDTH_INVALID,
	PbcRejectCode::PBC_REJECT_PROJECTION_NOT_YET_SUPPORTED,
	PbcRejectCode::PBC_REJECT_RANGE_DECOMPOSITION_OVERFLOW,
	PbcRejectCode::PBC_REJECT_CLUSTERING_DUPLICATE_COLUMN,
	PbcRejectCode::PBC_REJECT_CLUSTERING_VALUE_NULL,
	PbcRejectCode::PBC_REJECT_STATS_UNSUPPORTED_TYPE,
	PbcRejectCode::PBC_REJECT_STATS_DUPLICATE_COLUMN,
	PbcRejectCode::PBC_REJECT_STATS_COLUMN_UNKNOWN,
	PbcRejectCode::PBC_REJECT_STATS_BUDGET_EXCEEDED,
	PbcRejectCode::PBC_REJECT_STATS_PRECISION_INVALID,
	PbcRejectCode::PBC_REJECT_STATS_BITS_INVALID,
	PbcRejectCode::PBC_REJECT_STATS_SMALLSET_INVALID,
	PbcRejectCode::PBC_REJECT_STATS_FORMAT_VERSION,
	PbcRejectCode::PBC_REJECT_STATS_LOGICAL_FINGERPRINT_MISMATCH,
	PbcRejectCode::PBC_REJECT_STATS_DECRYPT_FAILED,
	PbcRejectCode::PBC_REJECT_STATS_HEAVY_HITTER_INVALID,
	PbcRejectCode::PBC_REJECT_STATS_KLL_K_INVALID,
	PbcRejectCode::PBC_REJECT_APPEND_ONLY_UPDATE,
	PbcRejectCode::PBC_REJECT_APPEND_ONLY_DELETE_BY_KEY,
	PbcRejectCode::PBC_REJECT_APPEND_ONLY_REQUIRES_MULTIROW,
	PbcRejectCode::PBC_REJECT_INTRA_BATCH_INDEX_EXHAUSTED,
	PbcRejectCode::CONTENT_HASH_REJECTED_NON_NULL_DEFAULT,
	PbcRejectCode::CONTENT_HASH_REJECTED_DECIMAL_EVOLUTION,
	PbcRejectCode::CONTENT_HASH_REJECTED_INVALID_UTF8,
];

/// Hand-written PBC bytecode, in the operand formats `schema/pbc.rs` decodes: column
/// and project indices are u32 LE, counts and string lengths u16 LE, integers and
/// timestamps i64 LE, floats f64 LE and booleans one byte.
struct Bytecode(Vec<u8>);

impl Bytecode {
	fn new() -> Self {
		Self(Vec::new())
	}

	fn column(mut self, index: u32) -> Self {
		self.0.push(OP_PUSH_COL);
		self.0.extend_from_slice(&index.to_le_bytes());
		self
	}

	fn int(mut self, value: i64) -> Self {
		self.0.push(OP_PUSH_INT);
		self.0.extend_from_slice(&value.to_le_bytes());
		self
	}

	fn string(mut self, value: &str) -> Self {
		let len = u16::try_from(value.len()).expect("a short string literal");
		self.0.push(OP_PUSH_STR);
		self.0.extend_from_slice(&len.to_le_bytes());
		self.0.extend_from_slice(value.as_bytes());
		self
	}

	fn boolean(mut self, value: bool) -> Self {
		self.0.push(OP_PUSH_BOOL);
		self.0.push(u8::from(value));
		self
	}

	fn float(mut self, value: f64) -> Self {
		self.0.push(OP_PUSH_FLOAT);
		self.0.extend_from_slice(&value.to_le_bytes());
		self
	}

	fn timestamp(mut self, value: i64) -> Self {
		self.0.push(OP_PUSH_TS);
		self.0.extend_from_slice(&value.to_le_bytes());
		self
	}

	fn op(mut self, opcode: u8) -> Self {
		self.0.push(opcode);
		self
	}

	fn in_list(mut self, count: u16) -> Self {
		self.0.push(OP_IN_LIST);
		self.0.extend_from_slice(&count.to_le_bytes());
		self
	}

	fn project(mut self, columns: &[u32]) -> Self {
		let count = u16::try_from(columns.len()).expect("a short projection");
		self.0.push(OP_PROJECT);
		self.0.extend_from_slice(&count.to_le_bytes());
		for column in columns {
			self.0.extend_from_slice(&column.to_le_bytes());
		}
		self
	}

	fn into_bytes(self) -> Vec<u8> {
		self.0
	}
}

/// Five rows: `i` Int64 (row 2 null), `f` Float64, `s` Utf8 (row 3 null), `t`
/// Timestamp(ms) and `b` Boolean (row 2 null).
fn pbc_batch() -> RecordBatch {
	let schema = Schema::new(vec![
		Field::new("i", DataType::Int64, true),
		Field::new("f", DataType::Float64, false),
		Field::new("s", DataType::Utf8, true),
		Field::new("t", DataType::Timestamp(TimeUnit::Millisecond, None), false),
		Field::new("b", DataType::Boolean, true),
	]);
	let columns: Vec<ArrayRef> = vec![
		Arc::new(Int64Array::from(vec![
			Some(1),
			Some(2),
			None,
			Some(4),
			Some(5),
		])),
		Arc::new(Float64Array::from(vec![0.5, 1.5, 2.5, 3.5, -1.0])),
		Arc::new(StringArray::from(vec![
			Some("a"),
			Some("b"),
			Some("c"),
			None,
			Some("b"),
		])),
		Arc::new(TimestampMillisecondArray::from(vec![
			1_000, 2_000, 3_000, 4_000, 5_000,
		])),
		Arc::new(BooleanArray::from(vec![
			Some(true),
			Some(false),
			None,
			Some(true),
			Some(false),
		])),
	];
	RecordBatch::try_new(Arc::new(schema), columns).expect("the PBC batch is valid")
}

/// One character per row: `1` survives, `0` does not, `n` is null.
fn render_mask(mask: &BooleanArray) -> String {
	(0..mask.len())
		.map(|row| {
			if mask.is_null(row) {
				'n'
			} else if mask.value(row) {
				'1'
			} else {
				'0'
			}
		})
		.collect()
}

fn compile_outcome(bytecode: &[u8]) -> Result<String, String> {
	io_result(Program::compile(bytecode), |_| "compiled".to_string())
}

#[test]
fn pbc_codes_and_programs_keep_their_behaviour() {
	// One program per opcode, named by the opcode it exercises.
	let programs = [
		("push_col", Bytecode::new().column(4)),
		("push_int", Bytecode::new().column(0).int(2).op(OP_EQ)),
		("push_str", Bytecode::new().column(2).string("b").op(OP_EQ)),
		("push_bool", Bytecode::new().boolean(true)),
		("push_float", Bytecode::new().column(1).float(1.5).op(OP_GT)),
		(
			"push_ts",
			Bytecode::new().column(3).timestamp(3_000).op(OP_GTE),
		),
		("eq", Bytecode::new().int(2).column(0).op(OP_EQ)),
		("neq", Bytecode::new().column(0).int(2).op(OP_NEQ)),
		("gt", Bytecode::new().int(3).column(0).op(OP_GT)),
		("lt", Bytecode::new().column(0).int(4).op(OP_LT)),
		("gte", Bytecode::new().column(0).int(4).op(OP_GTE)),
		("lte", Bytecode::new().column(1).float(2.5).op(OP_LTE)),
		(
			"and",
			Bytecode::new()
				.column(0)
				.int(1)
				.op(OP_GT)
				.column(0)
				.int(5)
				.op(OP_LT)
				.op(OP_AND),
		),
		(
			"or",
			Bytecode::new()
				.column(0)
				.int(1)
				.op(OP_EQ)
				.column(2)
				.string("c")
				.op(OP_EQ)
				.op(OP_OR),
		),
		("not", Bytecode::new().column(0).int(2).op(OP_EQ).op(OP_NOT)),
		(
			"in_list",
			Bytecode::new().column(0).int(1).int(4).int(9).in_list(3),
		),
		("is_null", Bytecode::new().column(0).op(OP_IS_NULL)),
		("is_not_null", Bytecode::new().column(2).op(OP_IS_NOT_NULL)),
		(
			"project",
			Bytecode::new().column(0).int(1).op(OP_GT).project(&[2, 0]),
		),
	];

	let mut declared = Vec::new();
	for code in REJECT_CODES {
		declared.push(declare_ok(format!("reject_code.{:04x}", code.0)));
	}
	declared.push(declare_ok("reject_code.unknown_3fff"));
	for (name, _) in &programs {
		declared.push(declare_ok(format!("program.{name}")));
	}
	declared.extend([
		declare_refused("compile.oversized"),
		declare_refused("compile.unknown_opcode"),
		declare_refused("compile.stack_depth"),
	]);
	let mut cases = Cases::new("primitive_encodings/pbc.txt", declared);

	for code in REJECT_CODES {
		cases.value(
			format!("reject_code.{:04x}", code.0),
			format!("{} display={code}", code.name()),
		);
	}
	let unknown = PbcRejectCode(0x3fff);
	cases.value(
		"reject_code.unknown_3fff",
		format!("{} display={unknown}", unknown.name()),
	);

	let batch = pbc_batch();
	for (name, bytecode) in programs {
		let bytes = bytecode.into_bytes();
		let observed = Program::compile(&bytes).and_then(|program| {
			let mask = survival_mask(&program, &batch)?;
			Ok(format!(
				"bytecode={} mask={} conjunctive={:?} project={:?}",
				hex(&bytes),
				render_mask(&mask),
				program.conjunctive_column_predicates(),
				program.project_columns()
			))
		});
		cases.record(
			format!("program.{name}"),
			observed.map_err(|error| io_error(&error)),
		);
	}

	let oversized = vec![OP_PUSH_BOOL; MAX_BYTECODE_BYTES + 1];
	cases.record("compile.oversized", compile_outcome(&oversized));
	cases.record("compile.unknown_opcode", compile_outcome(&[0x07]));
	let too_deep = [OP_PUSH_BOOL, 1].repeat(STACK_DEPTH_LIMIT + 1);
	cases.record("compile.stack_depth", compile_outcome(&too_deep));

	cases.finish();
}

// ============================================================
//  Group 4: aggregate state
// ============================================================

const KLL_SEED: [u8; 32] = [0x5e; 32];
const KLL_IDENTITY: [u8; 32] = [0x1d; 32];

fn hlc(physical_ms: u64) -> HybridTimestamp {
	HybridTimestamp {
		physical_ms,
		logical: 0,
		node_id: 1,
	}
}

fn aggregate_request(aggregates: Vec<AggregateExpression>) -> AggregateRequest {
	AggregateRequest {
		format_version: AGG_FORMAT_VERSION,
		request_id: AggregateRequestId::new(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10),
		tenant_id: TenantId::new(7),
		table_object_id: TableObjectId::new(TABLE_ID),
		schema_generation: 1,
		logical_schema_fingerprint: fixed_descriptor().logical_schema_fingerprint,
		consistency: Consistency::LINEARIZABLE,
		min_hlc: hlc(0),
		as_of_hlc: hlc(1_000),
		locality_ranges: Vec::new(),
		predicate_program: None,
		aggregates,
		budgets: AggregateBudgets::default(),
	}
}

/// Merge one cross-bound partial carrying a QUANTILE_KLL state through the public
/// merge, which decodes the state with `storage/aggregate.rs`'s decoder. Renders the
/// merged status.
fn merge_kll_partial(state: &[u8]) -> Result<String, String> {
	let request = aggregate_request(vec![AggregateExpression::quantile_kll(
		0,
		KllK::new(64),
		KLL_SEED,
	)]);
	let mut response = AggregateResponse::rejected(&request, AggRejectCode::PartialCrossbindFailed);
	response.status = AggregateStatus::Success;
	response.reject_code = None;
	response.partials = vec![
		AggregatePartial::new(
			AggregateExpressionIndex::new(0),
			AggregateFunctionTag::QUANTILE_KLL,
			state.to_vec(),
		)
		.expect("the partial state fits u32"),
	];
	merge_aggregate_responses(&request, &[response])
		.map(|merged| format!("status={}", merged.status.as_str()))
		.map_err(|code| code.as_str().to_string())
}

#[test]
fn aggregate_states_keep_their_bytes() {
	let states = [
		(
			"count_star",
			AggregateFunctionTag::COUNT_STAR,
			AggregateState::Count { value: 42 },
		),
		(
			"count_non_null",
			AggregateFunctionTag::COUNT_NON_NULL,
			AggregateState::Count { value: 41 },
		),
		(
			"signed_sum.no_overflow",
			AggregateFunctionTag::SIGNED_SUM,
			AggregateState::SignedSum {
				sum: -5,
				non_null_count: 3,
				overflow: false,
			},
		),
		(
			"signed_sum.overflow",
			AggregateFunctionTag::SIGNED_SUM,
			AggregateState::SignedSum {
				sum: i128::MAX,
				non_null_count: 2,
				overflow: true,
			},
		),
		(
			"unsigned_sum.no_overflow",
			AggregateFunctionTag::UNSIGNED_SUM,
			AggregateState::UnsignedSum {
				sum: 5,
				non_null_count: 3,
				overflow: false,
			},
		),
		(
			"unsigned_sum.overflow",
			AggregateFunctionTag::UNSIGNED_SUM,
			AggregateState::UnsignedSum {
				sum: u128::MAX,
				non_null_count: 2,
				overflow: true,
			},
		),
		(
			"min.none",
			AggregateFunctionTag::MIN,
			AggregateState::MinMax {
				value: None,
				arrow_type_tag: ARROW_STATS_TAG_INT64,
				truncated: false,
			},
		),
		(
			"min.value",
			AggregateFunctionTag::MIN,
			AggregateState::MinMax {
				value: Some(int64_scalar(-5)),
				arrow_type_tag: ARROW_STATS_TAG_INT64,
				truncated: false,
			},
		),
		(
			"min.truncated",
			AggregateFunctionTag::MIN,
			AggregateState::MinMax {
				value: Some(b"prefix".to_vec()),
				arrow_type_tag: ARROW_STATS_TAG_UTF8,
				truncated: true,
			},
		),
		(
			"max.none",
			AggregateFunctionTag::MAX,
			AggregateState::MinMax {
				value: None,
				arrow_type_tag: ARROW_STATS_TAG_INT64,
				truncated: false,
			},
		),
		(
			"max.value",
			AggregateFunctionTag::MAX,
			AggregateState::MinMax {
				value: Some(int64_scalar(77)),
				arrow_type_tag: ARROW_STATS_TAG_INT64,
				truncated: false,
			},
		),
		(
			"max.truncated",
			AggregateFunctionTag::MAX,
			AggregateState::MinMax {
				value: Some(b"suffix".to_vec()),
				arrow_type_tag: ARROW_STATS_TAG_UTF8,
				truncated: true,
			},
		),
		(
			"signed_avg",
			AggregateFunctionTag::SIGNED_AVG,
			AggregateState::SignedAverageParts {
				sum: -5,
				count: 3,
				overflow: false,
			},
		),
		(
			"unsigned_avg",
			AggregateFunctionTag::UNSIGNED_AVG,
			AggregateState::UnsignedAverageParts {
				sum: 5,
				count: 3,
				overflow: false,
			},
		),
	];

	let mut declared = Vec::new();
	for (case, _, _) in &states {
		declared.push(declare_ok(format!("state.{case}")));
	}
	declared.extend([
		declare_ok("state.hll_precision_10"),
		declare_ok("state.kll_int64_k64"),
		declare_ok("merge.kll_int64_k64"),
		declare_ok("expression_digest"),
		declare_ok("quirk.signed_sum_minus_one_is_sortable"),
		declare_ok("quirk.signed_avg_minus_one_is_raw_twos_complement"),
		declare_ok("quirk.float64_kll_state_encodes"),
		declare_refused("quirk.float64_kll_state_merge_is_refused"),
	]);
	let mut cases = Cases::new("primitive_encodings/aggregate_state.txt", declared);

	for (case, tag, state) in &states {
		cases.record(
			format!("state.{case}"),
			io_result(encode_aggregate_state(*tag, state), |bytes| hex(&bytes)),
		);
	}

	let mut hll = HllRegisters::new(HllPrecision::new(10).expect("precision 10 is valid"));
	for value in ["alpha", "beta", "gamma"] {
		hll.insert(value.as_bytes());
	}
	cases.record(
		"state.hll_precision_10",
		io_result(
			encode_aggregate_state(AggregateFunctionTag::APPROX_DISTINCT, &hll.into_state()),
			|bytes| hex(&bytes),
		),
	);

	let mut sketch = KllSketch::new_with_randomness(
		ARROW_STATS_TAG_INT64,
		KllK::new(64),
		KLL_SEED,
		KLL_IDENTITY,
	)
	.expect("an Int64 KLL sketch is valid");
	for index in 0..10_000_i64 {
		sketch.insert(int64_scalar((index * 7_919) % 10_007 - 5_000));
	}
	let kll_bytes =
		encode_aggregate_state(AggregateFunctionTag::QUANTILE_KLL, &sketch.into_state())
			.expect("the Int64 KLL state encodes");
	cases.value("state.kll_int64_k64", hex(&kll_bytes));
	cases.record("merge.kll_int64_k64", merge_kll_partial(&kll_bytes));

	let request = aggregate_request(vec![
		AggregateExpression::count_star(),
		AggregateExpression {
			tag: AggregateFunctionTag::SIGNED_SUM,
			column_ordinal: 0,
			parameter_block: Vec::new(),
		},
		AggregateExpression {
			tag: AggregateFunctionTag::MIN,
			column_ordinal: 1,
			parameter_block: Vec::new(),
		},
		AggregateExpression {
			tag: AggregateFunctionTag::APPROX_DISTINCT,
			column_ordinal: 1,
			parameter_block: vec![12],
		},
		AggregateExpression::quantile_kll(0, KllK::new(64), KLL_SEED),
	]);
	cases.value("expression_digest", hex(&request.expression_digest()));

	// Quirk: SIGNED_AVG encodes its sum as raw two's complement, while SIGNED_SUM
	// encodes the sortable (sign-flipped) form. Pinned as it is, not fixed; changing it
	// needs its own ADR.
	cases.record(
		"quirk.signed_sum_minus_one_is_sortable",
		io_result(
			encode_aggregate_state(
				AggregateFunctionTag::SIGNED_SUM,
				&AggregateState::SignedSum {
					sum: -1,
					non_null_count: 1,
					overflow: false,
				},
			),
			|bytes| hex(&bytes),
		),
	);
	cases.record(
		"quirk.signed_avg_minus_one_is_raw_twos_complement",
		io_result(
			encode_aggregate_state(
				AggregateFunctionTag::SIGNED_AVG,
				&AggregateState::SignedAverageParts {
					sum: -1,
					count: 1,
					overflow: false,
				},
			),
			|bytes| hex(&bytes),
		),
	);

	// Quirk: a FLOAT64 (tag 0x0a) KLL state encodes, because `storage/sketch.rs` gives
	// the tag an eight-byte width, but `storage/aggregate.rs` `kll_value_width` has no
	// width for it, so the merge decoder refuses the state. Both halves are reached
	// through the public API (`encode_aggregate_state`, `merge_aggregate_responses`).
	// Pinned as it is, not fixed; changing it needs its own ADR.
	let mut float_sketch = KllSketch::new_with_randomness(
		ARROW_STATS_TAG_FLOAT64,
		KllK::new(64),
		KLL_SEED,
		KLL_IDENTITY,
	)
	.expect("the sketch accepts a FLOAT64 tag");
	for value in [-2.5_f64, 0.0, 1.5, 3.25] {
		float_sketch.insert(encode_float64_optimizer_fact_scalar(value).expect("a finite float"));
	}
	let float_bytes = encode_aggregate_state(
		AggregateFunctionTag::QUANTILE_KLL,
		&float_sketch.into_state(),
	)
	.expect("the FLOAT64 KLL state encodes");
	cases.value("quirk.float64_kll_state_encodes", hex(&float_bytes));
	cases.record(
		"quirk.float64_kll_state_merge_is_refused",
		merge_kll_partial(&float_bytes),
	);

	cases.finish();
}

// ============================================================
//  Group 5: hashes
// ============================================================

/// The hash cases run on each input, as case-name prefixes.
const HASH_CASES: [&str; 12] = [
	"blake3.digest",
	"blake3.prefix_u32",
	"blake3.context",
	"content.digest",
	"content.prefix_u32",
	"identity.digest",
	"identity.tenant_scoped_7",
	"identity.keyed",
	"sha256.digest",
	"sha256.digest_many",
	"sha256.prefix_u32",
	"sha256.prefix_u64",
];

#[test]
fn hash_primitives_keep_their_digests() {
	let pattern: Vec<u8> = (0..1_000_u32).map(|index| (index % 251) as u8).collect();
	let inputs = [
		("empty", b"".as_slice()),
		("a", b"a".as_slice()),
		("pattern_1000", pattern.as_slice()),
	];

	let mut declared = Vec::new();
	for (label, _) in inputs {
		for case in HASH_CASES {
			declared.push(declare_ok(format!("{case}.{label}")));
		}
	}
	let mut cases = Cases::new("primitive_encodings/hashes.txt", declared);

	let key = [0x4b_u8; 32];
	for (label, input) in inputs {
		let (front, back) = input.split_at(input.len() / 2);

		cases.value(
			format!("blake3.digest.{label}"),
			hex(&hash::blake3::digest(input)),
		);
		cases.value(
			format!("blake3.prefix_u32.{label}"),
			format!("{:08x}", hash::blake3::prefix_u32(input)),
		);
		let mut context = hash::blake3::Context::new();
		context.update(front);
		context.update(back);
		cases.value(format!("blake3.context.{label}"), hex(&context.finish()));

		cases.value(
			format!("content.digest.{label}"),
			hex(&hash::content::digest(input)),
		);
		cases.value(
			format!("content.prefix_u32.{label}"),
			format!("{:08x}", hash::content::prefix_u32(input)),
		);

		cases.value(
			format!("identity.digest.{label}"),
			hex(&hash::identity::digest(input)),
		);
		cases.value(
			format!("identity.tenant_scoped_7.{label}"),
			hex(&hash::identity::tenant_scoped(7, input)),
		);
		cases.value(
			format!("identity.keyed.{label}"),
			hex(&hash::identity::keyed(&key, input)),
		);

		cases.value(
			format!("sha256.digest.{label}"),
			hex(&hash::sha256::digest(input)),
		);
		cases.value(
			format!("sha256.digest_many.{label}"),
			hex(&hash::sha256::digest_many(&[front, back])),
		);
		cases.value(
			format!("sha256.prefix_u32.{label}"),
			format!("{:08x}", hash::sha256::prefix_u32(input)),
		);
		cases.value(
			format!("sha256.prefix_u64.{label}"),
			format!("{:016x}", hash::sha256::prefix_u64(input)),
		);
	}

	cases.finish();
}

// ============================================================
//  Group 6: table descriptor
// ============================================================

fn render_descriptor(descriptor: &TableSchemaDescriptor) -> Result<String, String> {
	let bytes = encode_table_schema_descriptor_v1(descriptor).map_err(|error| io_error(&error))?;
	Ok(format!(
		"bytes={} logical={} physical={}",
		hex(&bytes),
		hex(descriptor.logical_schema_fingerprint.as_bytes()),
		hex(descriptor.physical_descriptor_fingerprint.as_bytes())
	))
}

#[test]
fn table_descriptors_keep_their_bytes() {
	let declared = vec![
		declare_ok("primary_key.table_spread.single_row"),
		declare_ok("primary_key.identity_projection.single_row"),
		declare_ok("primary_key.column_projection.single_row"),
		declare_ok("append_only.table_spread.multi_row"),
		declare_ok("append_only_content_hash.table_spread.multi_row"),
		declare_ok("append_only_content_hash.identity_projection.multi_row"),
		declare_ok("primary_key.table_spread.multi_row.lz4_frame"),
		declare_ok("primary_key.table_spread.single_row.stats_policy"),
		declare_ok("primary_key.table_spread.single_row.kll_stats_column"),
		declare_refused("append_only.identity_projection.multi_row"),
		declare_refused("append_only.column_projection.multi_row"),
		declare_refused("append_only_content_hash.column_projection.multi_row"),
		declare_ok("list.three_descriptors"),
		declare_refused("list.trailing_byte"),
	];
	let mut cases = Cases::new("primitive_encodings/descriptor.txt", declared);
	let spread = LocalityPolicy::default_table_spread;

	// The six identity and locality pairs `validate_append_only_locality_compatibility`
	// admits (append-only identities with the MultiRow layout they require), then three
	// primary-key variants.
	let admitted = [
		(
			"primary_key.table_spread.single_row",
			descriptor(primary_key(), spread(), RecordLayoutPolicy::SingleRow),
		),
		(
			"primary_key.identity_projection.single_row",
			descriptor(
				primary_key(),
				LocalityPolicy::IdentityProjection,
				RecordLayoutPolicy::SingleRow,
			),
		),
		(
			"primary_key.column_projection.single_row",
			descriptor(
				primary_key(),
				column_projection(),
				RecordLayoutPolicy::SingleRow,
			),
		),
		(
			"append_only.table_spread.multi_row",
			descriptor(RowIdentityPolicy::AppendOnly, spread(), multi_row()),
		),
		(
			"append_only_content_hash.table_spread.multi_row",
			descriptor(
				RowIdentityPolicy::AppendOnlyContentHash,
				spread(),
				multi_row(),
			),
		),
		(
			"append_only_content_hash.identity_projection.multi_row",
			descriptor(
				RowIdentityPolicy::AppendOnlyContentHash,
				LocalityPolicy::IdentityProjection,
				multi_row(),
			),
		),
		(
			"primary_key.table_spread.multi_row.lz4_frame",
			with_change(
				descriptor(primary_key(), spread(), multi_row()),
				|descriptor| {
					descriptor.record_body_compression_policy =
						RecordBodyCompressionPolicy::Lz4Frame;
				},
			),
		),
		(
			"primary_key.table_spread.single_row.stats_policy",
			with_change(
				descriptor(primary_key(), spread(), RecordLayoutPolicy::SingleRow),
				|descriptor| {
					descriptor.stats_policy = ColumnStatsPolicy {
						bloom_filters: vec![ColumnBloomSpec::new("id")],
						hll_distincts: vec![ColumnHllSpec::new("region")],
						..ColumnStatsPolicy::default()
					};
				},
			),
		),
		(
			"primary_key.table_spread.single_row.kll_stats_column",
			with_change(
				descriptor(primary_key(), spread(), RecordLayoutPolicy::SingleRow),
				|descriptor| {
					descriptor.stats_policy = ColumnStatsPolicy {
						range_distributions: vec![ColumnRangeDistributionSpec::new("id")],
						..ColumnStatsPolicy::default()
					};
				},
			),
		),
	];
	for (case, built) in &admitted {
		cases.record(
			*case,
			built.as_ref().map_err(io_error).and_then(render_descriptor),
		);
	}

	// Each with a correctly formed MultiRow layout, so the refusal is the locality
	// compatibility check.
	let rejected = [
		(
			"append_only.identity_projection.multi_row",
			descriptor(
				RowIdentityPolicy::AppendOnly,
				LocalityPolicy::IdentityProjection,
				multi_row(),
			),
		),
		(
			"append_only.column_projection.multi_row",
			descriptor(
				RowIdentityPolicy::AppendOnly,
				column_projection(),
				multi_row(),
			),
		),
		(
			"append_only_content_hash.column_projection.multi_row",
			descriptor(
				RowIdentityPolicy::AppendOnlyContentHash,
				column_projection(),
				multi_row(),
			),
		),
	];
	for (case, built) in &rejected {
		cases.record(
			*case,
			built.as_ref().map_err(io_error).and_then(render_descriptor),
		);
	}

	let listed = vec![
		fixed_descriptor(),
		descriptor(RowIdentityPolicy::AppendOnly, spread(), multi_row())
			.expect("the append-only descriptor is valid"),
		descriptor(
			RowIdentityPolicy::AppendOnlyContentHash,
			LocalityPolicy::IdentityProjection,
			multi_row(),
		)
		.expect("the content-hash descriptor is valid"),
	];
	let list = encode_table_schema_descriptors(&listed);
	if let Ok(bytes) = &list {
		let decoded = decode_table_schema_descriptors(bytes)
			.unwrap_or_else(|error| panic!("the encoded descriptor list must decode: {error}"));
		assert_eq!(
			decoded, listed,
			"the descriptor list must decode to the three descriptors encoded"
		);
	}
	cases.record(
		"list.three_descriptors",
		list.as_ref()
			.map(|bytes| hex(bytes.as_slice()))
			.map_err(io_error),
	);
	let mut trailing = list.expect("the descriptor list encodes");
	trailing.push(0);
	cases.record(
		"list.trailing_byte",
		io_result(decode_table_schema_descriptors(&trailing), |decoded| {
			format!("decoded {} descriptors", decoded.len())
		}),
	);

	cases.finish();
}

// ============================================================
//  Group 6: schema IPC
// ============================================================

fn nested_schema_with_metadata() -> Schema {
	let point = Field::new(
		"point",
		DataType::Struct(Fields::from(vec![
			Field::new("x", DataType::Float64, false),
			Field::new("y", DataType::Float64, false),
		])),
		true,
	)
	.with_metadata(HashMap::from([("unit".to_string(), "metre".to_string())]));
	let values = Field::new(
		"values",
		DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
		false,
	);
	// One metadata entry per map: Arrow writes a map in its iteration order.
	Schema::new_with_metadata(
		vec![point, values],
		HashMap::from([("origin".to_string(), "goldens".to_string())]),
	)
}

/// One field for each type an ARROW_STATS_TAG names.
fn every_stats_type_schema() -> Schema {
	Schema::new(vec![
		Field::new("int8", DataType::Int8, true),
		Field::new("int16", DataType::Int16, true),
		Field::new("int32", DataType::Int32, true),
		Field::new("int64", DataType::Int64, true),
		Field::new("uint8", DataType::UInt8, true),
		Field::new("uint16", DataType::UInt16, true),
		Field::new("uint32", DataType::UInt32, true),
		Field::new("uint64", DataType::UInt64, true),
		Field::new("float32", DataType::Float32, true),
		Field::new("float64", DataType::Float64, true),
		Field::new("utf8", DataType::Utf8, true),
		Field::new("large_utf8", DataType::LargeUtf8, true),
		Field::new("binary", DataType::Binary, true),
		Field::new("large_binary", DataType::LargeBinary, true),
		Field::new(
			"timestamp_millisecond",
			DataType::Timestamp(TimeUnit::Millisecond, None),
			true,
		),
		Field::new(
			"timestamp_microsecond",
			DataType::Timestamp(TimeUnit::Microsecond, None),
			true,
		),
		Field::new(
			"timestamp_nanosecond",
			DataType::Timestamp(TimeUnit::Nanosecond, None),
			true,
		),
		Field::new("date32", DataType::Date32, true),
		Field::new("date64", DataType::Date64, true),
		Field::new("boolean", DataType::Boolean, true),
	])
}

fn one_column_schema() -> Schema {
	Schema::new(vec![Field::new("id", DataType::Int64, false)])
}

/// A continuation-framed IPC message with no header and the given body length.
fn framed_message(body_length: i64) -> Vec<u8> {
	let mut builder = flatbuffers::FlatBufferBuilder::new();
	let message = Message::create(
		&mut builder,
		&MessageArgs {
			version: MetadataVersion::V5,
			header_type: MessageHeader::NONE,
			header: None,
			bodyLength: body_length,
			custom_metadata: None,
		},
	);
	builder.finish(message, None);
	let metadata = builder.finished_data();
	let mut framed = vec![0xff; 4];
	framed.extend_from_slice(
		&u32::try_from(metadata.len())
			.expect("the message metadata fits u32")
			.to_le_bytes(),
	);
	framed.extend_from_slice(metadata);
	framed
}

#[test]
fn schema_ipc_keeps_its_bytes_and_rejections() {
	let schemas = [
		("empty", Schema::empty()),
		("one_column", one_column_schema()),
		("nested_with_metadata", nested_schema_with_metadata()),
		("every_stats_type", every_stats_type_schema()),
		(
			"nullable_dictionary",
			Schema::new(vec![Field::new(
				"label",
				DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
				true,
			)]),
		),
	];

	let mut declared = Vec::new();
	for (name, _) in &schemas {
		declared.push(declare_ok(format!("{name}.encode")));
	}
	declared.extend([
		declare_refused("zero_bytes"),
		declare_refused("rejected.prefix_truncated_1_byte"),
		declare_refused("rejected.prefix_truncated_2_bytes"),
		declare_refused("rejected.prefix_truncated_3_bytes"),
		declare_refused("rejected.continuation_length_truncated"),
		declare_refused("rejected.metadata_past_end"),
		declare_refused("rejected.flatbuffer_unparseable"),
		declare_refused("rejected.negative_body_length"),
		declare_refused("rejected.body_past_end"),
	]);
	let mut cases = Cases::new("primitive_encodings/schema_ipc.txt", declared);

	// The plan requires each schema to decode to itself.
	for (name, schema) in &schemas {
		let encoded = encode_arrow_schema_ipc(schema);
		if let Ok(bytes) = &encoded {
			let decoded = decode_arrow_schema_ipc(bytes)
				.unwrap_or_else(|error| panic!("schema {name} must decode: {error}"));
			assert_eq!(
				&decoded, schema,
				"schema {name} must decode to the schema encoded"
			);
		}
		cases.record(
			format!("{name}.encode"),
			io_result(encoded, |bytes| hex(&bytes)),
		);
	}

	// Bytes after the end marker are not read (storage/ipc.rs documents this). The
	// plan requires the same schema back.
	let one_column = one_column_schema();
	let mut trailing = encode_arrow_schema_ipc(&one_column).expect("the schema encodes");
	trailing.extend_from_slice(&[0xa5; 16]);
	let decoded = decode_arrow_schema_ipc(&trailing).unwrap_or_else(|error| {
		panic!("a valid encoding followed by 16 trailing bytes must decode: {error}")
	});
	assert_eq!(
		decoded, one_column,
		"16 bytes after the end marker must not change the decoded schema"
	);

	// The envelope accepts empty input; Arrow's stream reader then finds no schema
	// message.
	cases.record(
		"zero_bytes",
		io_result(decode_arrow_schema_ipc(&[]), |decoded| {
			format!("decoded {} fields", decoded.fields().len())
		}),
	);

	// A truncated prefix is InvalidData wrapping an UnexpectedEof io::Error.
	let truncated: [(&str, &[u8]); 4] = [
		("rejected.prefix_truncated_1_byte", &[0xff]),
		("rejected.prefix_truncated_2_bytes", &[0xff, 0xff]),
		("rejected.prefix_truncated_3_bytes", &[0xff, 0xff, 0xff]),
		(
			"rejected.continuation_length_truncated",
			&[0xff, 0xff, 0xff, 0xff, 0x08],
		),
	];
	for (case, bytes) in truncated {
		cases.record(
			case,
			decode_arrow_schema_ipc(bytes)
				.map(|decoded| format!("decoded {} fields", decoded.fields().len()))
				.map_err(|error| io_error_with_inner(&error)),
		);
	}

	let malformed: [(&str, Vec<u8>); 4] = [
		(
			"rejected.metadata_past_end",
			vec![0xff, 0xff, 0xff, 0xff, 0x10, 0, 0, 0, 0, 0, 0, 0],
		),
		(
			"rejected.flatbuffer_unparseable",
			vec![
				0xff, 0xff, 0xff, 0xff, 0x08, 0, 0, 0, 0xff, 0xff, 0xff, 0x7f, 0, 0, 0, 0,
			],
		),
		("rejected.negative_body_length", framed_message(-8)),
		("rejected.body_past_end", framed_message(1_024)),
	];
	for (case, bytes) in &malformed {
		cases.record(
			*case,
			io_result(decode_arrow_schema_ipc(bytes), |decoded| {
				format!("decoded {} fields", decoded.fields().len())
			}),
		);
	}

	cases.finish();
}

// ============================================================
//  Group 6: error field types
// ============================================================

#[test]
fn error_field_types_keep_their_forms() {
	let progresses = [
		("not_begun", HeldDropProgress::NotBegun),
		("fenced", HeldDropProgress::Fenced),
	];

	let mut declared = Vec::new();
	for (label, _) in &progresses {
		declared.push(declare_ok(format!("held_drop_progress.{label}.postcard")));
		declared.push(declare_ok(format!("held_drop_progress.{label}.debug")));
	}
	declared.extend([
		declare_ok("table_reference_integrity_failure.debug"),
		declare_ok("ctas_intent_fingerprint.postcard"),
	]);
	let mut cases = Cases::new("primitive_encodings/error_field_types.txt", declared);

	for (label, progress) in progresses {
		cases.record(
			format!("held_drop_progress.{label}.postcard"),
			postcard::to_allocvec(&progress)
				.map(|bytes| hex(&bytes))
				.map_err(|error| error.to_string()),
		);
		cases.value(
			format!("held_drop_progress.{label}.debug"),
			format!("{progress:?}"),
		);
	}

	let failure = TableReferenceIntegrityFailure {
		tenant_id: TenantId::new(7),
		table_object_id: TableObjectId::new(TABLE_ID),
		reference_kind: 2,
		missing_slab_id: 0x0102_0304,
		origin: 1,
	};
	cases.value(
		"table_reference_integrity_failure.debug",
		format!("{failure:?}"),
	);

	let fingerprint = CtasIntentFingerprint::new(std::array::from_fn(|index| index as u8));
	cases.record(
		"ctas_intent_fingerprint.postcard",
		postcard::to_allocvec(&fingerprint)
			.map(|bytes| hex(&bytes))
			.map_err(|error| error.to_string()),
	);

	cases.finish();
}

// ============================================================
//  Group 6: status codes and storage column names
// ============================================================

const WRITE_STATUSES: [WriteStatus; 28] = [
	WriteStatus::OK,
	WriteStatus::EPOCH_STALE,
	WriteStatus::NOT_LEADER,
	WriteStatus::DUPLICATE,
	WriteStatus::PROXY_LIMIT,
	WriteStatus::PAYLOAD_TOO_LARGE,
	WriteStatus::LEASE_EXPIRED,
	WriteStatus::INVALID_LEASE_SIGNATURE,
	WriteStatus::INTERNAL_ERROR,
	WriteStatus::QUOTA_EXCEEDED,
	WriteStatus::TENANT_SUSPENDED,
	WriteStatus::TENANT_UNAVAILABLE,
	WriteStatus::AUTHORIZATION_FAILED,
	WriteStatus::FINALIZATION_PENDING,
	WriteStatus::BACKPRESSURED,
	WriteStatus::COUNTER_ZERO_DELTA,
	WriteStatus::COUNTER_OVERFLOW,
	WriteStatus::COUNTER_REPLICATION_UNSUPPORTED,
	WriteStatus::TABLE_REFERENCE_INTEGRITY_FAILED,
	WriteStatus::WRITE_DEADLINE_EXCEEDED,
	WriteStatus::WRITE_STALLED,
	WriteStatus::WRITE_ATTEMPTS_EXHAUSTED,
	WriteStatus::WRITE_OPERATION_EXPIRED,
	WriteStatus::WRITE_OPERATION_UNKNOWN,
	WriteStatus::WRITE_KEY_CONFLICT,
	WriteStatus::WRITE_IDENTITY_INVALID,
	WriteStatus::WRITE_REFUSED,
	WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE,
];

const STORAGE_ROW_COLUMNS: [(&str, &str); 6] = [
	("hlc", STORAGE_ROW_HLC_COLUMN),
	("key_id", STORAGE_ROW_KEY_ID_COLUMN),
	("routing_locality", STORAGE_ROW_ROUTING_LOCALITY_COLUMN),
	("table_object_id", STORAGE_ROW_TABLE_OBJECT_ID_COLUMN),
	("tombstone", STORAGE_ROW_TOMBSTONE_COLUMN),
	("partition", STORAGE_ROW_PARTITION_COLUMN),
];

#[test]
fn status_codes_and_storage_columns_keep_their_names() {
	let mut declared = Vec::new();
	for status in ReadStatus::ALL_NAMED {
		declared.push(declare_ok(format!("read_status.{:03}", status.0)));
	}
	declared.push(declare_ok("read_status.unnamed_200"));
	for status in WRITE_STATUSES {
		declared.push(declare_ok(format!("write_status.{:03}", status.0)));
	}
	for (label, _) in STORAGE_ROW_COLUMNS {
		declared.push(declare_ok(format!("storage_row.{label}")));
	}
	let mut cases = Cases::new("primitive_encodings/status_codes.txt", declared);

	// ReadStatus has no Display; `ALL_NAMED` is its guarded list of named constants.
	for status in ReadStatus::ALL_NAMED {
		cases.value(
			format!("read_status.{:03}", status.0),
			format!(
				"raw={} as_str={} debug={status:?}",
				status.0,
				status.as_str()
			),
		);
	}
	// The plan requires an unnamed value to be named "unknown".
	let unnamed = ReadStatus(200);
	assert_eq!(
		unnamed.as_str(),
		"unknown",
		"an unnamed ReadStatus must be named \"unknown\""
	);
	cases.value(
		"read_status.unnamed_200",
		format!(
			"raw={} as_str={} debug={unnamed:?}",
			unnamed.0,
			unnamed.as_str()
		),
	);

	// WriteStatus has no Display and no list of its constants.
	for status in WRITE_STATUSES {
		cases.value(
			format!("write_status.{:03}", status.0),
			format!(
				"raw={} as_str={} debug={status:?}",
				status.0,
				status.as_str()
			),
		);
	}

	for (label, name) in STORAGE_ROW_COLUMNS {
		cases.value(format!("storage_row.{label}"), name);
	}

	cases.finish();
}
