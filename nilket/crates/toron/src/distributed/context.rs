use serde::{Deserialize, Serialize};

use crate::exec::ExecutionContext;
use crate::ir::SessionId;
use crate::storage::{HlcBound, TenantId, TraceContext};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskExecutionContext {
	pub session_id: SessionId,
	pub tenant_id: TenantId,
	pub read_bound: HlcBound,
	/// ADR 556: the coordinator's statement timestamp; workers must not mint
	/// their own clock value for current-timestamp expressions.
	pub statement_timestamp_nanos: i64,
	pub trace_context: Option<TraceContext>,
	pub quantile_execution_seed: [u8; 32],
	pub quantile_state_allowance: usize,
	#[serde(with = "crate::wendelon_storage::fence_wire")]
	pub(crate) update_fence: Option<crate::storage::ScanFence>,
}

const fn default_quantile_state_allowance() -> usize {
	1_024
}

/// The seed [`TaskExecutionContext::local_test`] supplies. Named and confined to
/// the test constructor on purpose: Wendelon ADR 83 requires compaction
/// randomness drawn independently of the data, which a constant cannot satisfy.
/// `new` takes the seed as a parameter so no production caller can inherit this
/// value by omission.
pub const LOCAL_TEST_QUANTILE_SEED: [u8; 32] = [0xA5; 32];

impl TaskExecutionContext {
	pub const fn new(
		session_id: SessionId,
		tenant_id: TenantId,
		read_bound: HlcBound,
		statement_timestamp_nanos: i64,
		trace_context: Option<TraceContext>,
		quantile_execution_seed: [u8; 32],
		quantile_state_allowance: usize,
	) -> Self {
		Self {
			session_id,
			tenant_id,
			read_bound,
			statement_timestamp_nanos,
			trace_context,
			quantile_execution_seed,
			quantile_state_allowance,
			update_fence: None,
		}
	}

	pub const fn local_test() -> Self {
		Self::new(
			SessionId(1),
			TenantId(1),
			HlcBound(1),
			0,
			None,
			LOCAL_TEST_QUANTILE_SEED,
			default_quantile_state_allowance(),
		)
	}

	pub fn from_execution_context(context: &ExecutionContext) -> Self {
		let mut task = Self::new(
			context.session_id,
			context.tenant_id,
			context.read_bound,
			context.statement_timestamp_nanos,
			context.trace_context,
			context.quantile_execution_seed,
			context.quantile_state_allowance,
		);
		task.update_fence = context.update_fence();
		task
	}

	pub const fn with_quantile_execution(mut self, seed: [u8; 32], state_allowance: usize) -> Self {
		self.quantile_execution_seed = seed;
		self.quantile_state_allowance = state_allowance;
		self
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn statement_timestamp_survives_the_coordinator_worker_context_boundary() {
		let context = ExecutionContext::local_test().with_statement_timestamp_nanos(42);
		let task = TaskExecutionContext::from_execution_context(&context);
		assert_eq!(task.statement_timestamp_nanos, 42);
	}
}

#[cfg(test)]
mod update_fence_tests {
	use super::*;
	use crate::storage::ScanFence;
	use crate::wendelon_storage::fence_wire;
	use nilket_primitives::schema::TableObjectId;

	fn token() -> ScanFence {
		// The scope, cluster and applied cut of the storage protocol. Maximal
		// varints exercise the fixed carrier at its largest encoding.
		let target = TableObjectId::new([7; 16]);
		let bytes = postcard::to_stdvec(&(
			(
				nilket_primitives::schema::TenantId::new(u64::MAX),
				target,
				u64::MAX,
				[1u8; 16],
				u64::MAX,
			),
			[2u8; 16],
			u64::MAX,
		))
		.unwrap();
		ScanFence::new(target, &bytes).unwrap()
	}

	#[test]
	fn a_worker_retry_keeps_the_original_cut_and_the_whole_identity() {
		let fence = token();
		let mut context = ExecutionContext::local_test().with_update_fence(fence);
		context.tenant_id = TenantId(u64::MAX);
		context.read_bound = HlcBound(0);
		let mut task = TaskExecutionContext::from_execution_context(&context);
		for _ in 0..2 {
			let encoded = postcard::to_stdvec(&task).unwrap();
			let (decoded, tail) =
				postcard::take_from_bytes::<TaskExecutionContext>(&encoded).unwrap();
			assert!(tail.is_empty());
			assert_eq!(decoded.update_fence, Some(fence));
			assert_eq!(decoded, task);
			assert!(
				postcard::from_bytes::<TaskExecutionContext>(&encoded[..encoded.len() - 1])
					.is_err()
			);
			task = decoded;
		}
	}

	#[test]
	fn a_malformed_fence_cannot_be_sent_as_an_ordinary_scan() {
		let fence = token();
		assert!(ScanFence::new(fence.target(), &[]).is_err());
		assert!(ScanFence::new(fence.target(), &[1; 97]).is_err());
		let mut extra = fence.bytes().to_vec();
		extra.push(0);
		for broken in [
			ScanFence::new(fence.target(), &extra).unwrap(),
			ScanFence::new(fence.target(), &fence.bytes()[..8]).unwrap(),
			ScanFence::new(TableObjectId::new([5; 16]), fence.bytes()).unwrap(),
		] {
			let mut task = TaskExecutionContext::local_test();
			task.update_fence = Some(broken);
			assert!(postcard::to_stdvec(&task).is_err());
		}
		assert_eq!(
			fence_wire::pack(postcard::from_bytes(fence.bytes()).unwrap()).unwrap(),
			fence
		);
	}
}
