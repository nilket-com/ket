//! ADR 0749 S1-B: Wendelon's PBC entry points record each execution in the
//! metrics registry as they did before the interpreter moved to
//! nilket-primitives. The binary holds one test, so no other PBC caller shares
//! the registry while it reads the PBC series before and after each call. It
//! uses Wendelon's old public paths only and passes on the commit before the
//! move as well as after it.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use wendelon::metrics::global as metrics;
use wendelon::schema::pbc::{
	OP_AND, OP_GTE, OP_PROJECT, OP_PUSH_BOOL, OP_PUSH_COL, OP_PUSH_INT, Program, execute,
	execute_program, survival_mask,
};

/// The PBC execution series, each for both runtimes.
const SERIES: [&str; 5] = [
	"wendelon_pbc_exec_micros_count",
	"wendelon_pbc_rows_scanned_total",
	"wendelon_pbc_rows_returned_total",
	"wendelon_pbc_kernel_error_total",
	"wendelon_pbc_intermediate_arrays_total",
];
const RUNTIMES: [&str; 2] = ["vectorized", "scalar_reference"];

fn pbc_series() -> BTreeMap<String, u64> {
	let rendered = metrics().render_prometheus();
	let mut values = BTreeMap::new();
	for name in SERIES {
		for runtime in RUNTIMES {
			let key = format!("{name}{{runtime=\"{runtime}\"}}");
			let mut found = rendered
				.lines()
				.filter_map(|line| line.strip_prefix(&key)?.strip_prefix(' '));
			let value = found
				.next()
				.unwrap_or_else(|| panic!("{key}: not rendered"));
			assert!(found.next().is_none(), "{key}: rendered twice");
			let value = value
				.parse()
				.unwrap_or_else(|err| panic!("{key}: {value:?}: {err}"));
			values.insert(key, value);
		}
	}
	values
}

/// The change in each series across `call`; series that did not change are left out.
fn delta(call: impl FnOnce()) -> BTreeMap<String, u64> {
	let before = pbc_series();
	call();
	let after = pbc_series();
	after
		.into_iter()
		.filter_map(|(key, value)| {
			let change = value
				.checked_sub(before[&key])
				.unwrap_or_else(|| panic!("{key}: went down"));
			(change != 0).then_some((key, change))
		})
		.collect()
}

/// The vectorized runtime's changes, in the order of `SERIES`; zeros are left out.
fn vectorized(changes: [u64; 5]) -> BTreeMap<String, u64> {
	SERIES
		.iter()
		.zip(changes)
		.filter(|(_, change)| *change != 0)
		.map(|(name, change)| (format!("{name}{{runtime=\"vectorized\"}}"), change))
		.collect()
}

/// The users batch of the moved module's tests: five rows of `name` Utf8,
/// `age` Int64 (row 3 null) and `status` Utf8.
fn users_batch() -> RecordBatch {
	let schema = Arc::new(Schema::new(vec![
		Field::new("name", DataType::Utf8, false),
		Field::new("age", DataType::Int64, true),
		Field::new("status", DataType::Utf8, true),
	]));
	let names = StringArray::from(vec!["alice", "bob", "carol", "dave", "eve"]);
	let ages = Int64Array::from(vec![Some(30), Some(17), Some(22), None, Some(18)]);
	let statuses = StringArray::from(vec![
		Some("active"),
		Some("active"),
		Some("pending"),
		Some("active"),
		Some("inactive"),
	]);
	RecordBatch::try_new(
		schema,
		vec![Arc::new(names), Arc::new(ages), Arc::new(statuses)],
	)
	.unwrap()
}

fn push_col(bytecode: &mut Vec<u8>, index: u32) {
	bytecode.push(OP_PUSH_COL);
	bytecode.extend_from_slice(&index.to_le_bytes());
}

fn project(bytecode: &mut Vec<u8>, columns: &[u32]) {
	bytecode.push(OP_PROJECT);
	bytecode.extend_from_slice(&u16::try_from(columns.len()).unwrap().to_le_bytes());
	for column in columns {
		bytecode.extend_from_slice(&column.to_le_bytes());
	}
}

/// `age >= 18`, projected to `name`: three of the five rows.
fn adults_bytecode() -> Vec<u8> {
	let mut bytecode = Vec::new();
	push_col(&mut bytecode, 1);
	bytecode.push(OP_PUSH_INT);
	bytecode.extend_from_slice(&18i64.to_le_bytes());
	bytecode.push(OP_GTE);
	project(&mut bytecode, &[0]);
	bytecode
}

/// The runtime trap of the moved module's
/// `runtime_trap_returns_empty_projected_batch`: AND over the Int64 `age`
/// column, which the vector runtime normalises to an empty projected batch.
fn trap_bytecode() -> Vec<u8> {
	let mut bytecode = Vec::new();
	push_col(&mut bytecode, 1);
	bytecode.push(OP_PUSH_BOOL);
	bytecode.push(1);
	bytecode.push(OP_AND);
	project(&mut bytecode, &[0]);
	bytecode
}

/// `col7 >= 1`: it compiles, and validation refuses it on the three-column batch.
fn out_of_bounds_bytecode() -> Vec<u8> {
	let mut bytecode = Vec::new();
	push_col(&mut bytecode, 7);
	bytecode.push(OP_PUSH_INT);
	bytecode.extend_from_slice(&1i64.to_le_bytes());
	bytecode.push(OP_GTE);
	bytecode
}

#[test]
fn adr0749_pbc_entry_points_record_each_execution_as_before() {
	let batch = users_batch();
	let none = BTreeMap::new();

	// A successful execution: one sample, five rows scanned, three returned,
	// one comparison mask and no kernel error.
	let success = vectorized([1, 5, 3, 0, 1]);
	assert_eq!(
		delta(|| {
			let out = execute(&adults_bytecode(), &batch).unwrap();
			assert_eq!(out.num_rows(), 3);
			assert_eq!(out.schema().field(0).name(), "name");
		}),
		success,
		"execute"
	);
	let adults = Program::compile(&adults_bytecode()).unwrap();
	assert_eq!(
		delta(|| assert_eq!(execute_program(&adults, &batch).unwrap().num_rows(), 3)),
		success,
		"execute_program"
	);

	// A compile error and a validation error return before the measured interval.
	assert_eq!(
		delta(|| assert!(execute(&[0xEE], &batch).is_err())),
		none,
		"compile error"
	);
	assert_eq!(
		delta(|| assert!(execute(&out_of_bounds_bytecode(), &batch).is_err())),
		none,
		"validation error through execute"
	);
	let out_of_bounds = Program::compile(&out_of_bounds_bytecode()).unwrap();
	assert_eq!(
		delta(|| assert!(execute_program(&out_of_bounds, &batch).is_err())),
		none,
		"validation error through execute_program"
	);

	// A runtime trap is normalised to an empty projected batch and recorded
	// with its kernel error.
	assert_eq!(
		delta(|| {
			let out = execute(&trap_bytecode(), &batch).unwrap();
			assert_eq!(out.num_rows(), 0);
			assert_eq!(out.num_columns(), 1);
			assert_eq!(out.schema().field(0).name(), "name");
		}),
		vectorized([1, 5, 0, 1, 0]),
		"runtime trap"
	);

	// survival_mask records nothing.
	assert_eq!(
		delta(|| {
			let mask = survival_mask(&adults, &batch).unwrap();
			assert_eq!(mask.true_count(), 3);
		}),
		none,
		"survival_mask"
	);
}
