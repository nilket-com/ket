//! Pushdown Bytecode (PBC). The interpreter lives in
//! `nilket_primitives::schema::pbc`; this module keeps each of its public
//! paths and records every execution in Wendelon's metrics registry.

use crate::metrics::{PbcRuntime, global as metrics};
use arrow::record_batch::RecordBatch;
pub use nilket_primitives::schema::pbc::{
	ColumnPredicate, ColumnPredicateComparison, ColumnPredicateLiteral, MAX_BYTECODE_BYTES, OP_AND,
	OP_EQ, OP_GT, OP_GTE, OP_IN_LIST, OP_IS_NOT_NULL, OP_IS_NULL, OP_LT, OP_LTE, OP_NEQ, OP_NOT,
	OP_OR, OP_PROJECT, OP_PUSH_BOOL, OP_PUSH_COL, OP_PUSH_FLOAT, OP_PUSH_INT, OP_PUSH_STR,
	OP_PUSH_TS, PredicateTree, Program, STACK_DEPTH_LIMIT, survival_mask,
};
use nilket_primitives::schema::pbc::{PbcExecutionSample, execute_program_observed};

/// Execute `bytecode` against `batch`, returning a new batch that
/// contains only the rows whose program top-of-stack was a concrete
/// `true`, projected to the columns named by the program's final
/// PROJECT instruction (or all columns if PROJECT was omitted).
///
/// Empty bytecode is treated as "no filter, no projection" — the
/// input batch is returned untouched.
pub fn execute(bytecode: &[u8], batch: &RecordBatch) -> std::io::Result<RecordBatch> {
	let program = Program::compile(bytecode)?;
	execute_program(&program, batch)
}

pub fn execute_program(program: &Program, batch: &RecordBatch) -> std::io::Result<RecordBatch> {
	execute_program_observed(program, batch, observe_pbc_execution)
}

fn observe_pbc_execution(sample: PbcExecutionSample) {
	metrics().observe_pbc_execution(
		PbcRuntime::Vectorized,
		sample.rows_scanned,
		sample.rows_returned,
		sample.duration,
		sample.kernel_errors,
		sample.intermediate_arrays,
	);
}
