//! Wendelon ADR 0156 D5 (the default grammar) and D6 (the unservable-table predicate).

use super::*;
use crate::schema::{
	IndexObjectId, LocalityPolicy, NodeId, PrimaryKeyDescriptor, RecordLayoutPolicy,
	RowIdentityPolicy, SchemaEvolutionPolicy, SecondaryIndexCatalog, SecondaryIndexDescriptor,
};
use arrow::datatypes::{Field, Schema};
use std::collections::BTreeSet;

fn accepts(data_type: DataType, text: &str, expected: FieldDefault) {
	assert_eq!(
		parse_field_default(&data_type, text),
		Ok(expected),
		"{data_type} {text:?}"
	);
}

fn refuses(data_type: DataType, text: &str, expected: FieldDefaultError) {
	assert_eq!(
		parse_field_default(&data_type, text),
		Err(expected),
		"{data_type} {text:?}"
	);
}

#[test]
fn signed_integer_defaults_take_an_optional_minus_and_digits_in_range() {
	use FieldDefaultError::{NotAnInteger, OutOfRange};
	accepts(DataType::Int8, "-128", FieldDefault::Int8(-128));
	accepts(DataType::Int8, "127", FieldDefault::Int8(127));
	accepts(DataType::Int8, "-0", FieldDefault::Int8(0));
	accepts(DataType::Int8, "007", FieldDefault::Int8(7));
	refuses(DataType::Int8, "-129", OutOfRange);
	refuses(DataType::Int8, "128", OutOfRange);
	accepts(DataType::Int16, "-32768", FieldDefault::Int16(i16::MIN));
	refuses(DataType::Int16, "32768", OutOfRange);
	accepts(DataType::Int32, "2147483647", FieldDefault::Int32(i32::MAX));
	refuses(DataType::Int32, "-2147483649", OutOfRange);
	accepts(
		DataType::Int64,
		"-9223372036854775808",
		FieldDefault::Int64(i64::MIN),
	);
	accepts(
		DataType::Int64,
		"9223372036854775807",
		FieldDefault::Int64(i64::MAX),
	);
	refuses(DataType::Int64, "9223372036854775808", OutOfRange);
	refuses(DataType::Int64, "-99999999999999999999999", OutOfRange);
	// Only `-?[0-9]+`: no plus sign, no second sign, no bare sign, no other characters.
	for text in ["+1", "--1", "-", "", "1.0", "1e3", "0x10", "1_000", "１"] {
		refuses(DataType::Int32, text, NotAnInteger);
	}
}

#[test]
fn unsigned_integer_defaults_take_digits_only_in_range() {
	use FieldDefaultError::{NotAnInteger, OutOfRange};
	accepts(DataType::UInt8, "0", FieldDefault::UInt8(0));
	accepts(DataType::UInt8, "255", FieldDefault::UInt8(255));
	refuses(DataType::UInt8, "256", OutOfRange);
	accepts(DataType::UInt16, "65535", FieldDefault::UInt16(u16::MAX));
	refuses(DataType::UInt16, "65536", OutOfRange);
	accepts(
		DataType::UInt32,
		"4294967295",
		FieldDefault::UInt32(u32::MAX),
	);
	refuses(DataType::UInt32, "4294967296", OutOfRange);
	accepts(
		DataType::UInt64,
		"18446744073709551615",
		FieldDefault::UInt64(u64::MAX),
	);
	refuses(DataType::UInt64, "18446744073709551616", OutOfRange);
	for text in ["-1", "-0", "+1", "", "1.5"] {
		refuses(DataType::UInt64, text, NotAnInteger);
	}
}

#[test]
fn boolean_defaults_are_exactly_true_or_false() {
	accepts(DataType::Boolean, "true", FieldDefault::Boolean(true));
	accepts(DataType::Boolean, "false", FieldDefault::Boolean(false));
	for text in ["True", "FALSE", "1", "0", "yes", ""] {
		refuses(DataType::Boolean, text, FieldDefaultError::NotABoolean);
	}
}

#[test]
fn string_defaults_are_the_exact_string() {
	accepts(DataType::Utf8, "US", FieldDefault::Utf8("US".into()));
	accepts(
		DataType::Utf8,
		"two words",
		FieldDefault::Utf8("two words".into()),
	);
	accepts(
		DataType::LargeUtf8,
		"\"quoted\"",
		FieldDefault::LargeUtf8("\"quoted\"".into()),
	);
}

#[test]
fn float_defaults_are_finite_decimals() {
	accepts(DataType::Float64, "1.5", FieldDefault::Float64(1.5));
	accepts(DataType::Float64, "-0.25", FieldDefault::Float64(-0.25));
	accepts(DataType::Float64, "1e3", FieldDefault::Float64(1000.0));
	accepts(DataType::Float32, "2", FieldDefault::Float32(2.0));
	for text in [
		"NaN", "nan", "inf", "-inf", "infinity", "1e400", "", "1.5f", "0x1p3",
	] {
		refuses(DataType::Float64, text, FieldDefaultError::NotAFiniteFloat);
	}
	// Finite as an f64 but not as an f32.
	refuses(
		DataType::Float32,
		"1e39",
		FieldDefaultError::NotAFiniteFloat,
	);
}

#[test]
fn surrounding_whitespace_is_refused_on_every_type() {
	for (data_type, core) in [
		(DataType::Int64, "1"),
		(DataType::UInt8, "1"),
		(DataType::Boolean, "true"),
		(DataType::Utf8, "US"),
		(DataType::LargeUtf8, "US"),
		(DataType::Float64, "1.5"),
	] {
		for text in [
			format!(" {core}"),
			format!("{core} "),
			format!("\t{core}"),
			format!("{core}\n"),
			format!("\u{a0}{core}"),
		] {
			refuses(
				data_type.clone(),
				&text,
				FieldDefaultError::SurroundingWhitespace,
			);
		}
	}
	// Inner whitespace is part of a string default.
	accepts(DataType::Utf8, "a b", FieldDefault::Utf8("a b".into()));
}

#[test]
fn other_types_have_no_supported_default() {
	for data_type in [
		DataType::Date32,
		DataType::Binary,
		DataType::Decimal128(10, 2),
		DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
		DataType::Float16,
	] {
		assert!(
			matches!(
				parse_field_default(&data_type, "1"),
				Err(FieldDefaultError::UnsupportedType { .. })
			),
			"{data_type}"
		);
	}
}

const TENANT: TenantId = TenantId::ZERO;
const TABLE: TableObjectId = TableObjectId::new([0x56; 16]);

fn with_default(field: Field, default: &str) -> Field {
	field.with_metadata(
		[(
			TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(),
			default.to_owned(),
		)]
		.into(),
	)
}

/// The fixture table at `generation`: `id`, `v`, then `added`.
fn generation(generation: u64, added: &[Field]) -> TableSchemaDescriptor {
	let mut fields = vec![
		Field::new("id", DataType::Int64, false),
		Field::new("v", DataType::Utf8, true),
	];
	fields.extend(added.iter().cloned());
	TableSchemaDescriptor::new_with_layout(
		TABLE,
		generation,
		"analytics",
		"events",
		&Schema::new(fields),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::IdentityProjection,
		RecordLayoutPolicy::SingleRow,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn catalog_of(generations: &[&TableSchemaDescriptor]) -> TableSchemaCatalog {
	let mut catalog = TableSchemaCatalog::default();
	for descriptor in generations {
		catalog.upsert(TENANT, (*descriptor).clone()).unwrap();
	}
	catalog
}

fn verdict(
	tables: &TableSchemaCatalog,
	indexes: &SecondaryIndexCatalog,
) -> Option<TableSchemaUnservable> {
	tables.unservable_under_parent_decisions(TENANT, TABLE, indexes.for_table(TENANT, TABLE).len())
}

fn node(id: u32) -> NodeId {
	NodeId { id, _reserved: 0 }
}

/// An index on `v`, created against the catalog's latest generation.
fn index_on(tables: &TableSchemaCatalog) -> (SecondaryIndexCatalog, IndexObjectId) {
	let latest = tables.latest_by_id(TENANT, TABLE).unwrap();
	let descriptor = SecondaryIndexDescriptor::for_table_column(
		IndexObjectId::new([0x57; 16]),
		"by_v",
		latest,
		"v",
	)
	.unwrap();
	let id = descriptor.index_object_id;
	let mut indexes = SecondaryIndexCatalog::default();
	indexes.create(TENANT, descriptor, tables).unwrap();
	(indexes, id)
}

#[derive(Clone, Copy, Debug)]
enum IndexState {
	Building,
	Ready,
	Dropping,
}

const VOTERS: [u32; 3] = [1, 2, 3];

fn advance(indexes: &mut SecondaryIndexCatalog, id: IndexObjectId, to: IndexState) {
	let voters: BTreeSet<u32> = VOTERS.into();
	if matches!(to, IndexState::Ready | IndexState::Dropping) {
		for voter in VOTERS {
			indexes
				.mark_backfill_complete(TENANT, id, node(voter), &voters)
				.unwrap();
		}
	}
	if matches!(to, IndexState::Dropping) {
		indexes.mark_dropping(TENANT, id).unwrap();
	}
}

/// Removes a Dropping index once every voter collected it.
fn collect(indexes: &mut SecondaryIndexCatalog, id: IndexObjectId) {
	let voters: BTreeSet<u32> = VOTERS.into();
	for voter in VOTERS {
		indexes
			.mark_drop_gc_complete(TENANT, id, node(voter), &voters)
			.unwrap();
	}
	assert!(indexes.get(TENANT, id).is_none(), "premise: removed");
}

fn indexed_across_generations(rows: usize, generations: usize) -> Option<TableSchemaUnservable> {
	Some(TableSchemaUnservable::IndexedAcrossGenerations {
		index_rows: rows,
		generations,
	})
}

/// D6 (a), an index made before the ALTER: unsafe in every index state while its row
/// exists, and servable again once the drop's collection removes it.
#[test]
fn an_index_then_an_alter_is_unservable_in_every_index_state_until_removed() {
	let first = generation(1, &[]);
	let second = generation(2, &[Field::new("note", DataType::Utf8, true)]);
	for state in [
		IndexState::Building,
		IndexState::Ready,
		IndexState::Dropping,
	] {
		let mut tables = catalog_of(&[&first]);
		let (mut indexes, id) = index_on(&tables);
		advance(&mut indexes, id, state);
		assert_eq!(
			verdict(&tables, &indexes),
			None,
			"{state:?}: one generation"
		);
		tables.upsert(TENANT, second.clone()).unwrap();
		assert_eq!(
			verdict(&tables, &indexes),
			indexed_across_generations(1, 2),
			"{state:?}"
		);
		if matches!(state, IndexState::Dropping) {
			collect(&mut indexes, id);
			assert_eq!(verdict(&tables, &indexes), None, "removed");
		}
	}
}

/// D6 (a), an index made after the ALTER (against the latest generation): the same.
#[test]
fn an_alter_then_an_index_is_unservable_in_every_index_state_until_removed() {
	let first = generation(1, &[]);
	let second = generation(2, &[Field::new("note", DataType::Utf8, true)]);
	for state in [
		IndexState::Building,
		IndexState::Ready,
		IndexState::Dropping,
	] {
		let tables = catalog_of(&[&first, &second]);
		assert_eq!(
			verdict(&tables, &SecondaryIndexCatalog::default()),
			None,
			"no index"
		);
		let (mut indexes, id) = index_on(&tables);
		advance(&mut indexes, id, state);
		assert_eq!(
			verdict(&tables, &indexes),
			indexed_across_generations(1, 2),
			"{state:?}"
		);
		if matches!(state, IndexState::Dropping) {
			collect(&mut indexes, id);
			assert_eq!(verdict(&tables, &indexes), None, "removed");
		}
	}
}

/// A single generation with an index, and another table's index, are servable.
#[test]
fn one_generation_with_an_index_and_another_tables_index_are_servable() {
	let first = generation(1, &[]);
	let tables = catalog_of(&[&first]);
	let (indexes, _) = index_on(&tables);
	assert_eq!(verdict(&tables, &indexes), None);
	// An index row counted for another table does not make this one unsafe.
	let second = generation(2, &[Field::new("note", DataType::Utf8, true)]);
	let altered = catalog_of(&[&first, &second]);
	assert_eq!(
		altered.unservable_under_parent_decisions(TENANT, TableObjectId::new([0x58; 16]), 1),
		None,
		"a table with no retained generation here"
	);
	assert_eq!(
		altered.unservable_under_parent_decisions(TENANT, TABLE, 0),
		None
	);
}

/// D6 (b): only a column an ALTER introduced is checked, at the generation that
/// introduced it. A CREATE-time default outside the grammar never makes a table unsafe.
#[test]
fn only_an_alter_introduced_default_outside_the_grammar_is_unservable() {
	let bad_at_create = TableSchemaDescriptor::new_with_layout(
		TABLE,
		1,
		"analytics",
		"events",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
			with_default(Field::new("n", DataType::Int64, false), " 1"),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::IdentityProjection,
		RecordLayoutPolicy::SingleRow,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap();
	let none = SecondaryIndexCatalog::default();
	assert_eq!(verdict(&catalog_of(&[&bad_at_create]), &none), None);
	// Still servable after an ALTER that adds a good column: `n` was there at CREATE.
	let mut fields: Vec<Field> = bad_at_create
		.arrow_schema()
		.unwrap()
		.fields()
		.iter()
		.map(|field| field.as_ref().clone())
		.collect();
	fields.push(with_default(
		Field::new("country", DataType::Utf8, false),
		"US",
	));
	let good_alter = TableSchemaDescriptor::new_with_layout(
		TABLE,
		2,
		"analytics",
		"events",
		&Schema::new(fields),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::IdentityProjection,
		RecordLayoutPolicy::SingleRow,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap();
	super::super::validate_table_schema_evolution(&bad_at_create, &good_alter)
		.expect("premise: an additive column with a default");
	assert_eq!(
		verdict(&catalog_of(&[&bad_at_create, &good_alter]), &none),
		None
	);

	// An ALTER-introduced default outside the grammar is unsafe, named at its generation.
	let first = generation(1, &[]);
	let bad_alter = generation(
		2,
		&[with_default(
			Field::new("count", DataType::Int32, false),
			"1.0",
		)],
	);
	super::super::validate_table_schema_evolution(&first, &bad_alter)
		.expect("premise: evolution itself never parses a default");
	let refused = Some(TableSchemaUnservable::IntroducedDefaultUnsupported {
		column: "count".into(),
		introduced_at: 2,
		error: FieldDefaultError::NotAnInteger,
	});
	assert_eq!(verdict(&catalog_of(&[&first, &bad_alter]), &none), refused);
	// A later generation keeps the column (and its metadata): still named at generation 2.
	let third = generation(
		3,
		&[
			with_default(Field::new("count", DataType::Int32, false), "1.0"),
			Field::new("note", DataType::Utf8, true),
		],
	);
	assert_eq!(
		verdict(&catalog_of(&[&first, &bad_alter, &third]), &none),
		refused
	);
	// Restore makes one generation: the same column, now CREATE-time, is never checked.
	let restored = generation(
		1,
		&[with_default(
			Field::new("count", DataType::Int32, false),
			"1.0",
		)],
	);
	assert_eq!(verdict(&catalog_of(&[&restored]), &none), None);
	// A nullable ALTER-introduced column with no default needs nothing.
	let nullable = generation(2, &[Field::new("note", DataType::Utf8, true)]);
	assert_eq!(verdict(&catalog_of(&[&first, &nullable]), &none), None);
	// The direct form over an ALTER's two descriptors (admission's check).
	assert_eq!(
		alter_introduced_default_refusal(&[&first, &bad_alter]),
		refused
	);
	assert_eq!(alter_introduced_default_refusal(&[&first, &nullable]), None);
}

/// D6 (d), Amendment 2: several generations are unsafe once the latest names two columns
/// alike, whichever generation the repeat came from and whatever its type or default;
/// evolution itself allows it. One generation is servable: nothing is projected.
#[test]
fn a_repeated_column_name_is_unservable_once_a_second_generation_is_retained() {
	let none = SecondaryIndexCatalog::default();
	let repeated = |column: &str, generation: u64| {
		Some(TableSchemaUnservable::RepeatedColumnName {
			column: column.into(),
			generation,
		})
	};
	let first = generation(1, &[]);
	for added in [
		with_default(Field::new("v", DataType::Utf8, true), "US"),
		Field::new("v", DataType::Utf8, true),
		// An unsupported default (D5) under an earlier column's name is named as a repeat.
		with_default(Field::new("v", DataType::Int32, false), "1.0"),
	] {
		let second = generation(2, std::slice::from_ref(&added));
		super::super::validate_table_schema_evolution(&first, &second)
			.expect("premise: evolution never compares an added name");
		assert_eq!(
			verdict(&catalog_of(&[&first, &second]), &none),
			repeated("v", 2),
			"{added:?}"
		);
		assert_eq!(repeated_column_refusal(&second), repeated("v", 2));
		// A later generation keeps both columns.
		let third = generation(3, &[added, Field::new("note", DataType::Utf8, true)]);
		assert_eq!(
			verdict(&catalog_of(&[&first, &second, &third]), &none),
			repeated("v", 3)
		);
	}
	// Two added at once under one name.
	let note = || Field::new("note", DataType::Utf8, true);
	let twice = generation(2, &[note(), note()]);
	assert_eq!(
		verdict(&catalog_of(&[&first, &twice]), &none),
		repeated("note", 2)
	);
	// Repeated at CREATE: servable alone, unsafe after any ALTER.
	let created = generation(1, &[note(), note()]);
	assert_eq!(verdict(&catalog_of(&[&created]), &none), None);
	let altered = generation(2, &[note(), note(), Field::new("w", DataType::Int64, true)]);
	assert_eq!(
		verdict(&catalog_of(&[&created, &altered]), &none),
		repeated("note", 2)
	);
	// Names that differ only in case are two names, as everywhere a column is looked up.
	let cased = generation(2, &[Field::new("V", DataType::Utf8, true)]);
	assert_eq!(verdict(&catalog_of(&[&first, &cased]), &none), None);
}

/// The fixture table's columns at `generation`, placed by `locality` in `layout`.
fn placed(
	generation: u64,
	locality: LocalityPolicy,
	layout: RecordLayoutPolicy,
	added: &[Field],
) -> TableSchemaDescriptor {
	let mut fields = vec![
		Field::new("id", DataType::Int64, false),
		Field::new("v", DataType::Utf8, true),
	];
	fields.extend(added.iter().cloned());
	TableSchemaDescriptor::new_with_layout(
		TABLE,
		generation,
		"analytics",
		"events",
		&Schema::new(fields),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		locality,
		layout,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn multi_row() -> RecordLayoutPolicy {
	RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default())
}

fn width(descriptor: &TableSchemaDescriptor) -> Option<u8> {
	super::super::partitioned_prefix_width(descriptor)
}

/// Amendment 1, D6 (c): a table-spread table altered from SingleRow to MultiRow places a row
/// at its locality at generation 1 and at its partition at generation 2, so it is
/// unservable, named at the generation whose width differs.
#[test]
fn a_single_row_to_multi_row_alter_of_a_table_spread_table_is_unservable() {
	let spread = LocalityPolicy::default_table_spread();
	let first = placed(1, spread.clone(), RecordLayoutPolicy::SingleRow, &[]);
	let second = placed(2, spread, multi_row(), &[]);
	super::super::validate_table_schema_evolution(&first, &second)
		.expect("premise: a layout-only ALTER is a valid evolution");
	assert_eq!(width(&first), None, "premise");
	assert!(width(&second).is_some(), "premise");
	let none = SecondaryIndexCatalog::default();
	let refusal = TableSchemaUnservable::PartitionWidthAcrossGenerations {
		oldest: 1,
		oldest_width: None,
		generation: 2,
		width: width(&second),
	};
	assert!(refusal.to_string().contains("ring position differs"));
	let refused = Some(refusal);
	assert_eq!(verdict(&catalog_of(&[&first, &second]), &none), refused);
	// The direct form over an ALTER's two descriptors (admission's check).
	assert_eq!(partition_width_refusal(&[&first, &second]), refused);
}

/// D6 (c) compares every retained generation with the oldest: a width that changes and
/// changes back (None, Some, None) is unservable, although the oldest and the latest agree.
#[test]
fn a_partition_width_that_changes_and_changes_back_is_unservable() {
	let spread = LocalityPolicy::default_table_spread();
	let first = placed(1, spread.clone(), RecordLayoutPolicy::SingleRow, &[]);
	let second = placed(2, spread.clone(), multi_row(), &[]);
	let third = placed(3, spread, RecordLayoutPolicy::SingleRow, &[]);
	super::super::validate_table_schema_evolution(&second, &third)
		.expect("premise: the layout may change back");
	assert_eq!((width(&first), width(&third)), (None, None), "premise");
	assert_eq!(
		partition_width_refusal(&[&first, &third]),
		None,
		"premise: the endpoints alone agree"
	);
	assert_eq!(
		verdict(
			&catalog_of(&[&first, &second, &third]),
			&SecondaryIndexCatalog::default()
		),
		Some(TableSchemaUnservable::PartitionWidthAcrossGenerations {
			oldest: 1,
			oldest_width: None,
			generation: 2,
			width: width(&second),
		})
	);
}

/// D6 (c) refuses only a change of width: a layout change of an identity-placed table
/// (no partition at either layout), and an additive ALTER of a MultiRow table-spread table
/// (one width), stay servable.
#[test]
fn a_layout_change_that_keeps_the_partition_width_stays_servable() {
	let none = SecondaryIndexCatalog::default();
	let first = placed(
		1,
		LocalityPolicy::IdentityProjection,
		RecordLayoutPolicy::SingleRow,
		&[],
	);
	let second = placed(2, LocalityPolicy::IdentityProjection, multi_row(), &[]);
	super::super::validate_table_schema_evolution(&first, &second)
		.expect("premise: a layout-only ALTER");
	assert_eq!((width(&first), width(&second)), (None, None), "premise");
	assert_eq!(verdict(&catalog_of(&[&first, &second]), &none), None);
	assert_eq!(partition_width_refusal(&[&first, &second]), None);

	let spread = LocalityPolicy::default_table_spread();
	let first = placed(1, spread.clone(), multi_row(), &[]);
	let second = placed(
		2,
		spread,
		multi_row(),
		&[Field::new("note", DataType::Utf8, true)],
	);
	super::super::validate_table_schema_evolution(&first, &second)
		.expect("premise: an additive ALTER");
	assert_eq!(verdict(&catalog_of(&[&first, &second]), &none), None);
}

/// One retained generation is servable whatever its layout.
#[test]
fn one_generation_is_servable_whatever_its_partition_width() {
	let none = SecondaryIndexCatalog::default();
	for layout in [RecordLayoutPolicy::SingleRow, multi_row()] {
		let only = placed(1, LocalityPolicy::default_table_spread(), layout, &[]);
		assert_eq!(verdict(&catalog_of(&[&only]), &none), None);
		assert_eq!(partition_width_refusal(&[&only]), None);
	}
}
