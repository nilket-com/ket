//! Establish the source-side preconditions for a stopped voter's snapshot-only catch-up.

use super::{BOUND, Cluster};
use crate::consensus::core::WendelonRaft;
use std::cell::Cell;
use tokio::sync::Notify;

use tokio::time::{Instant, timeout_at};

pub(super) async fn prepare(cluster: &Cluster, at: u64) {
	let deadline = Instant::now() + BOUND;
	for node in &cluster.nodes {
		let id = node.local_node.id;
		let mut metrics = node.raft.metrics();
		timeout_at(
			deadline,
			metrics.wait_for(|m| m.last_applied.is_some_and(|log| log.index >= at)),
		)
		.await
		.unwrap_or_else(|_| panic!("voter {id} never applied through {at}"))
		.unwrap();
		timeout_at(deadline, async {
			node.raft.trigger().snapshot().await.unwrap();
			metrics
				.wait_for(|m| m.snapshot.is_some_and(|log| log.index >= at))
				.await
				.unwrap();
		})
		.await
		.unwrap_or_else(|_| panic!("voter {id} never snapshotted through {at}"));
		timeout_at(deadline, async {
			request_purge(&node.raft, at).await;
			metrics
				.wait_for(|m| m.purged.is_some_and(|log| log.index >= at))
				.await
				.unwrap();
		})
		.await
		.unwrap_or_else(|_| panic!("voter {id} never purged through {at}"));
	}
}

/// Elect the surviving follower and verify both live voters see it as leader.
pub(super) async fn elect_source(cluster: &Cluster, slot: u32) {
	let raft = &cluster.node(slot).raft;
	let elected = raft.metrics().borrow().id;
	tokio::time::timeout(BOUND, async {
		loop {
			if cluster
				.nodes
				.iter()
				.all(|node| node.raft.metrics().borrow().current_leader == Some(elected))
			{
				break;
			}
			if raft.metrics().borrow().current_leader != Some(elected) {
				raft.trigger().elect().await.unwrap();
			}
			tokio::time::sleep(std::time::Duration::from_millis(250)).await;
		}
	})
	.await
	.expect("surviving voters did not agree on the requested leader");
}

// Delay delivery of one asynchronous purge request while leaving the Raft core free
// to serve log entries. A hold inside its storage purge would block the core itself.
struct HeldPurge {
	leader: u32,
	request: Cell<Option<(WendelonRaft, u64)>>,
	queued: std::sync::Arc<Notify>,
}

tokio::task_local! {
	static HOLD: HeldPurge;
}

pub(super) async fn request_purge(raft: &WendelonRaft, at: u64) {
	let deferred = HOLD
		.try_with(|hold| {
			if raft.metrics().borrow().id != hold.leader {
				return false;
			}
			assert!(hold.request.replace(Some((raft.clone(), at))).is_none());
			hold.queued.notify_one();
			true
		})
		.unwrap_or(false);
	if !deferred {
		raft.trigger().purge_log(at).await.unwrap();
	}
}

/// If preparation returns under the hold, keep the request pending through reopen.
/// Otherwise release it only after observing preparation pending with the request queued.
pub(super) async fn hold_purge(
	leader: u32,
	prepare: impl std::future::Future<Output = ()>,
) -> Option<(WendelonRaft, u64)> {
	let hold = HeldPurge {
		leader,
		request: Cell::new(None),
		queued: std::sync::Arc::new(Notify::new()),
	};
	HOLD.scope(hold, async {
		tokio::pin!(prepare);
		let queued = HOLD.with(|hold| hold.queued.clone());
		tokio::select! {
			biased;
			() = &mut prepare => return Some(HOLD.with(|h| h.request.take().expect("prepare returned without purge"))),
			() = queued.notified() => {}
		}
		let (raft, at) = HOLD.with(|h| h.request.take().unwrap());
		assert!(raft.metrics().borrow().purged.is_none_or(|log| log.index < at));
		raft.trigger().purge_log(at).await.unwrap();
		prepare.await;
		None
	}).await
}

#[path = "snapshot_catch_up/tests.rs"]
mod tests;
