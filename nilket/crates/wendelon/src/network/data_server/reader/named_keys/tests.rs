//! Wendelon ADR 0201, decisions 1 to 3: which programs name keys, and which do not.

use super::*;
use crate::schema::{
	LocalityPolicy, PrimaryKeyDescriptor, RecordLayoutPolicy, RowIdentityPolicy,
	SchemaEvolutionPolicy, TableObjectId,
};
use pbc::{
	OP_AND, OP_EQ, OP_GT, OP_IN_LIST, OP_IS_NOT_NULL, OP_NEQ, OP_NOT, OP_OR, OP_PROJECT,
	OP_PUSH_BOOL, OP_PUSH_COL, OP_PUSH_FLOAT, OP_PUSH_INT, OP_PUSH_STR, OP_PUSH_TS,
};

const TENANT: TenantId = TenantId::ZERO;

/// A table with a column before its key, so that the key is not column 0.
fn table(
	key: DataType,
	locality: LocalityPolicy,
	identity: RowIdentityPolicy,
) -> TableSchemaDescriptor {
	let layout = match identity {
		RowIdentityPolicy::AppendOnly => RecordLayoutPolicy::MultiRow(Default::default()),
		_ => RecordLayoutPolicy::SingleRow,
	};
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x31; 16]),
		1,
		"analytics",
		"named",
		&Schema::new(vec![
			Field::new("n", DataType::Int64, true),
			Field::new("id", key, false),
		]),
		identity,
		locality,
		layout,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn keyed(key: DataType) -> TableSchemaDescriptor {
	table(
		key,
		LocalityPolicy::default_table_spread(),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
	)
}

const N: u32 = 0;
const ID: u32 = 1;

fn col(column: u32) -> Vec<u8> {
	[&[OP_PUSH_COL][..], &column.to_le_bytes()].concat()
}
fn int(value: i64) -> Vec<u8> {
	[&[OP_PUSH_INT][..], &value.to_le_bytes()].concat()
}
fn text(value: &[u8]) -> Vec<u8> {
	let len = u16::try_from(value.len()).unwrap().to_le_bytes();
	[&[OP_PUSH_STR][..], &len, value].concat()
}
fn of(parts: &[&[u8]]) -> Vec<u8> {
	parts.concat()
}
fn eq(column: u32, literal: &[u8]) -> Vec<u8> {
	of(&[&col(column), literal, &[OP_EQ]])
}
fn in_list(column: u32, literals: &[Vec<u8>]) -> Vec<u8> {
	let count = u16::try_from(literals.len()).unwrap().to_le_bytes();
	of(&[&col(column), &literals.concat(), &[OP_IN_LIST], &count])
}

fn named(descriptor: &TableSchemaDescriptor, program: &[u8]) -> Option<NamedKeys> {
	named_keys(TENANT, descriptor, &pbc::Program::compile(program).unwrap())
}

/// The identities admission gives rows with these keys: the whole row's batch, as written.
fn admitted(descriptor: &TableSchemaDescriptor, ids: ArrayRef) -> Vec<Identity> {
	let numbers: Int64Array = (0..ids.len()).map(|_| None::<i64>).collect();
	let batch = RecordBatch::try_new(
		Arc::new(descriptor.arrow_schema().unwrap()),
		vec![Arc::new(numbers), ids],
	)
	.unwrap();
	let mut keys = table_row_identities(TENANT, descriptor, &batch).unwrap();
	keys.sort_unstable();
	keys
}

fn assert_names(descriptor: &TableSchemaDescriptor, program: &[u8], ids: ArrayRef, what: &str) {
	let found = named(descriptor, program).unwrap_or_else(|| panic!("{what}: no keys named"));
	let mut keys = found.keys().to_vec();
	keys.sort_unstable();
	assert_eq!(keys, admitted(descriptor, ids), "{what}");
	let positions: Option<Vec<u64>> = found
		.keys()
		.iter()
		.map(|key| delete_row_position(TENANT, descriptor, *key))
		.collect();
	assert_eq!(found.positions().map(<[u64]>::to_vec), positions, "{what}");
	assert!(
		found.positions().is_some(),
		"{what}: the place follows the key"
	);
}

#[test]
fn a_term_on_the_key_names_it_as_admission_writes_it() {
	let big = keyed(DataType::Int64);
	let ints = |ids: &[i64]| Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef;
	for id in [0, 3, -7, i64::MIN, i64::MAX] {
		assert_names(&big, &eq(ID, &int(id)), ints(&[id]), "=");
	}
	let reversed = of(&[&int(3), &col(ID), &[OP_EQ]]);
	assert_names(&big, &reversed, ints(&[3]), "the literal first");
	let listed = in_list(ID, &[int(3), int(9), int(3)]);
	assert_names(&big, &listed, ints(&[3, 9]), "IN, one key twice");
	let and = of(&[&eq(ID, &int(3)), &eq(N, &int(5)), &[OP_AND]]);
	assert_names(&big, &and, ints(&[3]), "AND a term on another column");
	let bound = of(&[&listed, &col(ID), &int(4), &[OP_GT, OP_AND]]);
	assert_names(&big, &bound, ints(&[3, 9]), "AND a bound on the key");
	let both = of(&[&listed, &eq(ID, &int(9)), &[OP_AND]]);
	assert_names(&big, &both, ints(&[9]), "two terms on the key");
	let projected = of(&[
		&eq(ID, &int(3)),
		&[OP_PROJECT],
		&1u16.to_le_bytes(),
		&N.to_le_bytes(),
	]);
	assert_names(&big, &projected, ints(&[3]), "a projection without the key");

	let small = keyed(DataType::Int32);
	for id in [-7, i32::MIN, i32::MAX] {
		let ids = Arc::new(Int32Array::from(vec![id]));
		assert_names(&small, &eq(ID, &int(i64::from(id))), ids, "a narrower key");
	}
	for value in ["", "a", "A", "a ", "é"] {
		let program = eq(ID, &text(value.as_bytes()));
		let ids = Arc::new(StringArray::from(vec![value]));
		assert_names(&keyed(DataType::Utf8), &program, ids, "text");
		let ids = Arc::new(LargeStringArray::from(vec![value]));
		assert_names(&keyed(DataType::LargeUtf8), &program, ids, "large text");
	}
}

/// Terms that no key meets: nothing has to be proved, and nothing is listed.
#[test]
fn terms_that_exclude_each_other_name_no_key() {
	let nothing = Some(NamedKeys {
		keys: Vec::new(),
		positions: Some(Vec::new()),
	});
	let table = keyed(DataType::Int64);
	let program = of(&[&eq(ID, &int(1)), &eq(ID, &int(2)), &[OP_AND]]);
	assert_eq!(named(&table, &program), nothing);
	assert_eq!(named(&table, &in_list(ID, &[])), nothing, "IN ()");
}

#[test]
fn what_may_be_true_for_another_row_names_no_keys() {
	let table = keyed(DataType::Int64);
	let three = eq(ID, &int(3));
	let float = of(&[&[OP_PUSH_FLOAT], &3f64.to_le_bytes()]);
	let time = of(&[&[OP_PUSH_TS], &3i64.to_le_bytes()]);
	for (program, what) in [
		(Vec::new(), "no filter"),
		(of(&[&[OP_PUSH_BOOL, 1]]), "TRUE"),
		(eq(N, &int(3)), "another column"),
		(of(&[&three, &eq(N, &int(5)), &[OP_OR]]), "OR"),
		(of(&[&three, &three, &[OP_OR]]), "OR of one key with itself"),
		(of(&[&three, &[OP_NOT]]), "NOT"),
		(of(&[&col(ID), &int(3), &[OP_NEQ]]), "<>"),
		(of(&[&col(ID), &int(3), &[OP_GT]]), "a bound alone"),
		(of(&[&col(ID), &[OP_IS_NOT_NULL]]), "IS NOT NULL"),
		(of(&[&col(ID), &col(N), &[OP_EQ]]), "a column"),
		(eq(ID, &float), "a float"),
		(eq(ID, &time), "a time"),
		(eq(ID, &text(b"3")), "text"),
		(in_list(ID, &[int(3), float.clone()]), "IN with a float"),
	] {
		assert_eq!(named(&table, &program), None, "{what}");
	}
	let small = keyed(DataType::Int32);
	assert_eq!(
		named(&small, &eq(ID, &int(1 << 40))),
		None,
		"out of the key's range"
	);
	let bytes = eq(ID, &text(&[0xff]));
	assert_eq!(named(&keyed(DataType::Utf8), &bytes), None, "no UTF-8");
}

/// A key type whose "=" the filter does not evaluate exactly keeps the whole table's proof.
#[test]
fn a_key_of_another_type_is_not_named() {
	use arrow::datatypes::TimeUnit;
	for key in [
		DataType::Int8,
		DataType::Int16,
		DataType::UInt32,
		DataType::UInt64,
		DataType::Binary,
		DataType::Timestamp(TimeUnit::Millisecond, None),
	] {
		for literal in [
			int(3),
			text(b"3"),
			of(&[&[OP_PUSH_TS], &3i64.to_le_bytes()]),
		] {
			assert_eq!(
				named(&keyed(key.clone()), &eq(ID, &literal)),
				None,
				"{key:?}"
			);
		}
	}
}

#[test]
fn a_table_without_a_primary_key_names_none() {
	let table = table(
		DataType::Int64,
		LocalityPolicy::default_table_spread(),
		RowIdentityPolicy::AppendOnly,
	);
	assert_eq!(named(&table, &eq(ID, &int(3))), None);
}

/// The longest list a program can hold is named whole. One longer does not load.
#[test]
fn the_longest_list_is_named() {
	let table = keyed(DataType::Int64);
	let listed = |count: usize| in_list(ID, &(0..count as i64).map(int).collect::<Vec<_>>());
	let most = pbc::STACK_DEPTH_LIMIT - 1;
	assert_eq!(named(&table, &listed(most)).unwrap().keys().len(), most);
	assert!(pbc::Program::compile(&listed(most + 1)).is_err());
}

/// Where a row's place follows other columns, the keys are named and the places are not.
#[test]
fn a_row_placed_by_its_columns_has_no_place_by_its_key() {
	use crate::schema::{ClusteringColumnSpec, ColumnLocalityDescriptor, ProjectionFunction};
	let table = table(
		DataType::Int64,
		LocalityPolicy::ColumnProjection(ColumnLocalityDescriptor {
			columns: vec![ClusteringColumnSpec {
				name: "id".to_owned(),
				width_bits: 32,
				string_prefix_bytes: None,
			}],
			projection: ProjectionFunction::ZOrder,
			spread_factor: 1,
			prefix_bits: 16,
		}),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
	);
	let found = named(&table, &eq(ID, &int(3))).unwrap();
	assert_eq!(found.keys().len(), 1);
	assert_eq!(found.positions(), None);
}
