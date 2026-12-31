//! The calls of a client that wait for a slot at a node which refused them at its door.
//!
//! A node admits so many requests of one client at a time. When another call of the client gets
//! its answer there, a slot is free, and the call that has waited longest asks at once. Without
//! that, whoever begins last would take it, and a call would wait the longer the longer it had
//! waited. A slot that somebody else frees is found by the call's own pause.

use crate::schema::NodeId;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct FullNodes {
	/// By node and turn.
	waiting: Mutex<BTreeMap<(u32, u64), Arc<Notify>>>,
	turns: AtomicU64,
}

/// A call's place. It leaves with the call.
struct Place<'a> {
	of: &'a FullNodes,
	at: (u32, u64),
}

impl Drop for Place<'_> {
	fn drop(&mut self) {
		self.of.waiting.lock().unwrap().remove(&self.at);
	}
}

impl FullNodes {
	/// The turn of a call that is refused for the first time. It keeps it to its end.
	pub(super) fn turn(&self) -> u64 {
		self.turns.fetch_add(1, Ordering::Relaxed)
	}

	/// `node` has answered a call of this client: the one that waits longest there goes on.
	pub(super) fn answered(&self, node: NodeId) {
		let mut waiting = self.waiting.lock().unwrap();
		let first = waiting.range((node.id, 0)..=(node.id, u64::MAX)).next();
		if let Some(at) = first.map(|(at, _)| *at) {
			waiting.remove(&at).expect("just found").notify_one();
		}
	}

	/// Until a slot is free at the full node where this call has its turn; for ever without one.
	pub(super) async fn slot(&self, waits: Option<(NodeId, u64)>) {
		let Some((node, turn)) = waits else {
			return std::future::pending().await;
		};
		let at = (node.id, turn);
		let free = Arc::new(Notify::new());
		self.waiting.lock().unwrap().insert(at, free.clone());
		let _place = Place { of: self, at };
		free.notified().await;
	}
}
