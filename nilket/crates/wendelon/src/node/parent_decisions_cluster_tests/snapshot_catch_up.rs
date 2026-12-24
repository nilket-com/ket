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

/// A candidate already has an election in flight. Raft's own election timer
/// handles a lost round; fixture polling should never reset its term.
async fn poll_source(raft: &WendelonRaft, last_nudge: &mut Option<openraft::Vote<u32>>) {
	let (role, vote) = raft
		.with_raft_state(|st| (st.server_state, *st.vote_ref()))
		.await
		.unwrap();
	if role == openraft::ServerState::Follower && *last_nudge != Some(vote) {
		*last_nudge = Some(vote);
		raft.trigger().elect().await.unwrap();
	}
}

/// Elect the surviving follower and verify both live voters see it as leader.
pub(super) async fn elect_source(cluster: &Cluster, slot: u32) {
	elect_source_with(cluster, slot, || std::future::ready(())).await;
}

// A point observation before fencing peers. Equality includes the full applied
// LogId, and both logs must end there. A later append can still race this check;
// a failed bounded round releases the peers so they can lead and replicate it.
fn source_caught_up(cluster: &Cluster, slot: u32) -> bool {
	let views: Vec<_> = cluster
		.nodes
		.iter()
		.map(|n| n.raft.metrics().borrow().clone())
		.collect();
	let Some(leader) = views
		.iter()
		.find(|m| m.state == openraft::ServerState::Leader)
	else {
		return false;
	};
	let source = cluster.node(slot).raft.metrics().borrow().clone();
	let Some(at) = leader.last_applied else {
		return false;
	};
	views
		.iter()
		.all(|m| m.current_leader == Some(leader.id) && m.vote == leader.vote)
		&& source.last_applied == Some(at)
		&& source.last_log_index == Some(at.index)
		&& leader.last_log_index == Some(at.index)
}

// The callback is a fixture-only control seam after catch-up and peer fencing,
// immediately before ordering an election. Normal selection supplies ready(()).
async fn elect_source_with<F, Fut>(cluster: &Cluster, slot: u32, mut before_order: F)
where
	F: FnMut() -> Fut,
	Fut: std::future::Future<Output = ()>,
{
	let raft = &cluster.node(slot).raft;
	let elected = raft.metrics().borrow().id;
	let agreed = || {
		cluster
			.nodes
			.iter()
			.all(|n| n.raft.metrics().borrow().current_leader == Some(elected))
	};
	let deadline = Instant::now() + BOUND;
	timeout_at(deadline, async {
		loop {
			if agreed() {
				return;
			}
			while !agreed() && !source_caught_up(cluster, slot) {
				tokio::time::sleep(std::time::Duration::from_millis(20)).await;
			}
			let elections = super::setup_leadership::guard_members(cluster, Some(slot))
				.await
				.unwrap();
			if agreed() {
				return;
			}
			before_order().await;
			// Order once. Leave the source's own election timer enabled to retry
			// after the greater-log penalty; polling must not keep resetting it.
			poll_source(raft, &mut None).await;
			let round_end = deadline.min(Instant::now() + std::time::Duration::from_secs(2));
			let won = timeout_at(round_end, async {
				while !agreed() {
					tokio::time::sleep(std::time::Duration::from_millis(20)).await;
				}
			})
			.await
			.is_ok();
			drop(elections);
			if won {
				return;
			}
			// Restore ordinary campaigns between rounds. An old leader may have
			// appended after the catch-up observation and must be able to lead
			// again before this source has enough log to win.
		}
	})
	.await
	.unwrap_or_else(|_| {
		panic!(
			"surviving voters did not agree on source {elected}: {:?}",
			super::setup_leadership::views(cluster)
		)
	});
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
