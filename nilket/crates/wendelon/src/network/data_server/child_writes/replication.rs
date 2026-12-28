//! A holder may return evidence before all the peer sends finish. The node owns
//! the remaining attempts until they finish, time out or are stopped at drain.
use super::{
	ChildRpc, ChildWriteMeta, ChildWriteResponse, WendelonDataServer,
	send_child_frame_with_trailing,
};
use crate::consensus::decisions::{ChildAckBody, ReplicationPlan, Signed, Signer};
use crate::schema::NodeId;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use tokio::task::{Id, JoinError, JoinSet};

type Ack = Signed<ChildAckBody>;
const PER_DESTINATION: usize = 128;
const TOTAL: usize = 256;
const REQUEST_BYTES: usize = 64 * 1024 * 1024;

struct Attempt {
	id: Id,
	destination: Signer,
	meta_bytes: usize,
}

#[derive(Default)]
struct Sends {
	tasks: JoinSet<Vec<Ack>>,
	peers: Vec<Attempt>,
	payload: usize,
}

impl Sends {
	fn collect(&mut self, reply: Result<(Id, Vec<Ack>), JoinError>, acks: &mut Vec<Ack>) -> bool {
		let (id, received) = match reply {
			Ok(answer) => answer,
			Err(error) => {
				tracing::warn!(%error, "replicate task failed");
				(error.id(), Vec::new())
			}
		};
		let index = self
			.peers
			.iter()
			.position(|p| p.id == id)
			.expect("owned replicate");
		let peer = self.peers.swap_remove(index);
		let valid = match received.as_slice() {
			[] => true,
			[ack] => ack.signer == peer.destination,
			_ => false,
		};
		// Finalize sees even suspect evidence. Only its early delivery is disallowed.
		acks.extend(received);
		valid
	}

	fn charge(&self) -> Option<usize> {
		self.peers.iter().try_fold(self.payload, |bytes, peer| {
			bytes.checked_add(peer.meta_bytes)
		})
	}

	async fn finish(mut self, owner: &Outstanding, plan: &ReplicationPlan, own: Ack) -> Vec<Ack> {
		let mut acks = vec![own];
		let mut eligible = true;
		while let Some(reply) = self.tasks.join_next_with_id().await {
			eligible &= self.collect(reply, &mut acks);
			if !eligible || acks.len() <= plan.members().len() / 2 {
				continue;
			}
			while let Some(reply) = self.tasks.try_join_next_with_id() {
				eligible &= self.collect(reply, &mut acks);
			}
			if !self.tasks.is_empty() && eligible && plan.sufficient(&acks) {
				owner.take_or_cancel(self).await;
				break;
			}
			eligible = false;
		}
		acks
	}
}

impl WendelonDataServer {
	#[cfg(test)]
	pub(crate) fn sending_to_for_test(&self, node: u32) -> bool {
		self.decisions
			.outstanding
			.registry
			.lock()
			.unwrap()
			.sets
			.iter()
			.any(|set| set.peers.iter().any(|peer| peer.destination.node == node))
	}

	pub(super) async fn fan_out_child(
		&self,
		meta: &ChildWriteMeta,
		rows: Arc<Vec<u8>>,
		trailing: Arc<Vec<u8>>,
		own: Ack,
	) -> Vec<Ack> {
		let plan = self
			.state_machine
			.read_state(|state| ReplicationPlan::capture(state, meta.rsv, meta.ordinal))
			.await;
		let (Some(plan), Ok(encoded)) = (plan, postcard::to_stdvec(meta)) else {
			return vec![own];
		};
		let mut sends = Sends {
			payload: rows.capacity().saturating_add(trailing.capacity()),
			..Default::default()
		};
		for &destination in plan.members() {
			if destination.node == self.local_node.id {
				continue;
			}
			let meta = encoded.clone();
			let meta_bytes = meta.capacity();
			let send = send_child_frame_with_trailing(
				self.factory.clone(),
				self.pool.clone(),
				NodeId {
					id: destination.node,
					_reserved: 0,
				},
				ChildRpc::Replicate,
				meta,
				rows.clone(),
				trailing.clone(),
			);
			let id = sends
				.tasks
				.spawn(async move {
					match send.await {
						Ok(ChildWriteResponse::Acked(acks)) => acks,
						_ => Vec::new(),
					}
				})
				.id();
			sends.peers.push(Attempt {
				id,
				destination,
				meta_bytes,
			});
		}
		sends.finish(&self.decisions.outstanding, &plan, own).await
	}
}

/// The live sets are the accounting ledger. No stale counters across restarts,
/// replacements, cancelled waiters, or a task panic. Keep charges to the last join.
#[derive(Default)]
struct Registry {
	sealed: bool,
	sets: Vec<Sends>,
}

impl Registry {
	fn fits(&self, sends: &Sends) -> bool {
		if self.sealed || sends.peers.is_empty() {
			return false;
		}
		let mut room = REQUEST_BYTES;
		let mut slots = TOTAL;
		for set in self.sets.iter().chain(std::iter::once(sends)) {
			let Some(bytes) = set.charge().and_then(|cost| room.checked_sub(cost)) else {
				return false;
			};
			let Some(count) = slots.checked_sub(set.peers.len()) else {
				return false;
			};
			room = bytes;
			slots = count;
		}
		// One task per destination in a valid plan. A replaced slot still pays
		// for attempts launched against the previous incarnation.
		sends.peers.iter().all(|p| {
			self.sets
				.iter()
				.flat_map(|s| &s.peers)
				.filter(|q| q.destination.node == p.destination.node)
				.count()
				< PER_DESTINATION
		})
	}

	fn reap(&mut self) {
		self.sets.retain_mut(|set| {
			while let Some(result) = set.tasks.try_join_next() {
				observe(result);
			}
			!set.tasks.is_empty()
		});
	}
}

fn observe(result: Result<Vec<Ack>, JoinError>) {
	if let Err(error) = result
		&& !error.is_cancelled()
	{
		tracing::warn!(%error, "surplus replicate task failed");
	}
}

#[derive(Default)]
pub(in crate::network::data_server) struct Outstanding {
	registry: Mutex<Registry>,
	// Only one waiter polls the JoinSets at once. A cancelled waiter leaves them in place.
	joiner: tokio::sync::Mutex<()>,
}

impl Outstanding {
	async fn take_or_cancel(&self, mut sends: Sends) {
		{
			let mut registry = self.registry.lock().unwrap();
			if !registry.sealed {
				registry.reap();
			}
			if registry.fits(&sends) {
				registry.sets.push(sends);
				return;
			}
		}
		sends.tasks.abort_all();
		while let Some(result) = sends.tasks.join_next().await {
			observe(result);
		}
	}

	pub(in crate::network::data_server) fn seal(&self) {
		let mut registry = self.registry.lock().unwrap();
		registry.sealed = true;
		for set in &mut registry.sets {
			set.tasks.abort_all();
		}
	}

	pub(in crate::network::data_server) async fn drain(&self) {
		let _waiter = self.joiner.lock().await;
		std::future::poll_fn(|cx| {
			let mut registry = self.registry.lock().unwrap();
			while let Some(set) = registry.sets.last_mut() {
				match set.tasks.poll_join_next(cx) {
					Poll::Pending => return Poll::Pending,
					Poll::Ready(Some(result)) => observe(result),
					Poll::Ready(None) => {
						registry.sets.pop();
					}
				}
			}
			Poll::Ready(())
		})
		.await
	}
}

#[cfg(test)]
mod tests;
