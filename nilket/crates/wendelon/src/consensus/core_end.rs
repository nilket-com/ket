//! DC-402: whether this node's Raft core has ended on a fault. openraft ends its core on a
//! storage error and publishes that in its metrics; nothing else tells the process, which would
//! go on without a vote and without a log.
use crate::consensus::WendelonRaft;
use openraft::error::Fatal;
use openraft::{BasicNode, RaftMetrics};
use tokio::sync::watch;

type Metrics = watch::Receiver<RaftMetrics<u32, BasicNode>>;

/// `None` while the core runs, and after an orderly end: this node's own stop, or a start behind
/// a persisted distrust fence, which stops Raft on purpose and stays up.
pub(crate) fn fault(raft: &WendelonRaft) -> Option<Fatal<u32>> {
	fault_in(&raft.metrics())
}

fn fault_in(metrics: &Metrics) -> Option<Fatal<u32>> {
	// Before the state is read: a core publishes how it ended and then drops its sender.
	let gone = metrics.has_changed().is_err();
	match &metrics.borrow().running_state {
		Err(fault @ (Fatal::StorageError(_) | Fatal::Panicked)) => Some(fault.clone()),
		Err(Fatal::Stopped) => None,
		// It went without a word: its task panicked.
		Ok(()) => gone.then_some(Fatal::Panicked),
	}
}

/// Whether the core has ended, on a fault or by this node's own stop.
pub(crate) fn has_ended(raft: &WendelonRaft) -> bool {
	let metrics = raft.metrics();
	metrics.has_changed().is_err() || metrics.borrow().running_state.is_err()
}

/// Returns the fault when the core ends on one, and never otherwise.
pub(crate) async fn ended_on_a_fault(raft: &WendelonRaft) -> Fatal<u32> {
	watch_for_a_fault(raft.metrics()).await
}

async fn watch_for_a_fault(mut metrics: Metrics) -> Fatal<u32> {
	loop {
		if let Some(fault) = fault_in(&metrics) {
			return fault;
		}
		if metrics.changed().await.is_err() {
			match fault_in(&metrics) {
				Some(fault) => return fault,
				None => std::future::pending::<()>().await,
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use openraft::{AnyError, StorageIOError};
	use std::time::Duration;

	fn storage_error() -> Fatal<u32> {
		Fatal::StorageError(StorageIOError::write_logs(AnyError::error("a failed write")).into())
	}

	async fn told(metrics: Metrics) -> Option<Fatal<u32>> {
		tokio::time::timeout(Duration::from_millis(200), watch_for_a_fault(metrics))
			.await
			.ok()
	}

	#[tokio::test]
	async fn a_storage_error_and_a_panic_are_faults_and_an_orderly_end_is_none() {
		for (state, expected) in [
			(Ok(()), None),
			(Err(Fatal::Stopped), None),
			(Err(Fatal::Panicked), Some(Fatal::Panicked)),
			(Err(storage_error()), Some(storage_error())),
		] {
			let (sender, metrics) = watch::channel(RaftMetrics::new_initial(1));
			assert_eq!(fault_in(&metrics), None);
			sender.send_modify(|m| m.running_state = state);
			assert_eq!(
				fault_in(&metrics),
				expected,
				"while the core still holds it"
			);
			assert_eq!(told(metrics.clone()).await, expected);
		}
	}

	#[tokio::test]
	async fn the_end_is_told_after_the_core_has_dropped_its_metrics() {
		for (state, expected) in [
			// Dropped without a word, as by a panic.
			(Ok(()), Some(Fatal::Panicked)),
			(Err(Fatal::Stopped), None),
			(Err(storage_error()), Some(storage_error())),
		] {
			let (sender, metrics) = watch::channel(RaftMetrics::new_initial(1));
			let waiting = tokio::spawn(told(metrics.clone()));
			tokio::task::yield_now().await;
			sender.send_modify(|m| m.running_state = state);
			drop(sender);
			assert_eq!(waiting.await.unwrap(), expected);
			assert_eq!(fault_in(&metrics), expected);
			assert_eq!(told(metrics).await, expected, "asked afterwards");
		}
	}
}
