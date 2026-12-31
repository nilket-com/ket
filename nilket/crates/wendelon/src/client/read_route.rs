//! ADR 0159: where one read asks, when the node it asked is silent.
//!
//! A read keeps its attempt while the client looks elsewhere. A node that has not given a
//! first answer for [`FIRST_ANSWER_QUIET`] is sent STATUS; a node that does not answer that
//! either is silent for the call, and the call moves to another node once one is chosen.
//! Everything here runs inside the caller's own future: no task is started, so nothing is
//! left running when the caller gives up.

use super::core::{
	RetryDirective, WendelonClient, bounded, deadline_passed, is_node_draining, query_failure_error,
};
use super::topology::{ClusterStatusWire, request_status, request_status_over};
use crate::network::factory::TransportProviderFactory;
use crate::network::pool::BufPool;
use crate::network::quic_transport::stream_refused_by_peer;
use crate::network::transport::{NodeRole, TransportConnection, TransportProvider};
use crate::schema::{Locality, NodeId, ReadStatus};
use std::collections::HashMap;
use std::io::{Error, ErrorKind};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::OnceCell;

/// How long an attempt may be without a first answer before its node has to show that it is
/// alive.
pub(crate) const FIRST_ANSWER_QUIET: Duration = Duration::from_secs(1);
/// How long that node has to answer the STATUS.
pub(crate) const STATUS_WAIT: Duration = Duration::from_secs(1);
/// How long after an answered STATUS, or a search that found no other node, the attempt's node
/// is asked again.
pub(crate) const STATUS_AGAIN: Duration = Duration::from_secs(5);
/// How long each peer has to answer a topology refresh of a read.
pub(crate) const REFRESH_PEER_WAIT: Duration = Duration::from_secs(1);
/// How long the cancel of an abandoned table query may take.
pub(crate) const ABANDON_CANCEL_WAIT: Duration = Duration::from_secs(1);

/// Why one attempt of a read gave no result.
#[derive(Debug)]
pub(super) enum AttemptError {
	/// The exchange failed before a first answer. Another node may be asked.
	Transport(Error),
	/// An answer (a refusal, a malformed frame) or a permission error. It ends the call.
	Final(Error),
}

impl AttemptError {
	/// The error of one step of the exchange itself: connect, open, send or receive.
	pub(super) fn of_exchange(error: Error) -> Self {
		match error.kind() {
			ErrorKind::InvalidData | ErrorKind::InvalidInput | ErrorKind::PermissionDenied => {
				Self::Final(error)
			}
			_ => Self::Transport(error),
		}
	}
}

impl From<Error> for AttemptError {
	fn from(error: Error) -> Self {
		Self::Final(error)
	}
}

impl From<AttemptError> for Error {
	fn from(error: AttemptError) -> Self {
		match error {
			AttemptError::Transport(error) | AttemptError::Final(error) => error,
		}
	}
}

/// What a read's nodes are chosen from.
#[derive(Clone, Copy, Debug)]
pub(super) enum ReadRange {
	/// The Data replicas of this locality.
	Data(Locality),
	/// The Control Ring leader, for the named request.
	Control(&'static str),
}

/// What one read call has learned about where to ask.
pub(super) struct ReadCall {
	range: ReadRange,
	deadline: Option<Instant>,
	/// Nodes that gave this call no first answer and no STATUS, or whose exchange failed.
	silent: Vec<NodeId>,
	/// Nodes that did not answer a refresh of this call. They count as silent too, until a
	/// search has found no other node: the next one asks them again.
	refresh_silent: Vec<NodeId>,
	/// Nodes an attempt of this call was sent to.
	asked: Vec<NodeId>,
	/// Where the next attempt goes, when an answer or a search said so.
	next: Option<NodeId>,
	/// ADR 0160: a node of this call ended its attempt because it is stopping.
	stopping: bool,
}

fn holds(nodes: &[NodeId], node: NodeId) -> bool {
	nodes.iter().any(|known| known.id == node.id)
}

fn add(nodes: &mut Vec<NodeId>, node: NodeId) {
	if node.id != 0 && !holds(nodes, node) {
		nodes.push(node);
	}
}

impl ReadCall {
	pub(super) fn new(range: ReadRange, deadline: Option<Instant>) -> Self {
		Self {
			range,
			deadline,
			silent: Vec::new(),
			refresh_silent: Vec::new(),
			asked: Vec::new(),
			next: None,
			stopping: false,
		}
	}

	/// What the call answers when a failed exchange is its end. If a node has said before that
	/// it is stopping, that is the reason, and not the node that could not be reached instead.
	fn failure(&self, error: Error) -> Error {
		if !self.stopping || is_node_draining(&error) {
			return error;
		}
		tracing::info!(%error, range = ?self.range, "no replacement for a node that is stopping");
		query_failure_error(ReadStatus::NODE_DRAINING)
	}

	/// Wendelon ADR 0197: `node` takes itself for the leader and no majority confirmed it. This
	/// call asks it no more, neither for the read nor for the topology, for it would name itself.
	pub(super) fn set_aside(&mut self, node: NodeId) {
		add(&mut self.silent, node);
	}

	pub(super) fn is_silent(&self, node: NodeId) -> bool {
		holds(&self.silent, node) || holds(&self.refresh_silent, node)
	}

	fn any_silent(&self) -> bool {
		!self.silent.is_empty() || !self.refresh_silent.is_empty()
	}

	/// Past the caller's deadline nothing further is started: the call's own bound ends it.
	async fn until_deadline(&self) {
		if deadline_passed(self.deadline) {
			std::future::pending::<()>().await;
		}
	}
}

/// How one attempt ended.
pub(super) enum Asked<T> {
	Answered(std::io::Result<T>),
	/// The call goes on at another node. `abandoned`: the attempt was still unanswered.
	Moved {
		abandoned: bool,
	},
}

/// The STATUS requests that run now, by node: calls that ask the same node share one.
#[derive(Default)]
pub(super) struct StatusProbes(Mutex<HashMap<u32, Weak<OnceCell<bool>>>>);

impl StatusProbes {
	/// The probe of `node` that has no result yet, or a new one.
	fn running(&self, node: NodeId) -> Arc<OnceCell<bool>> {
		let mut probes = self.0.lock().unwrap();
		if let Some(running) = probes
			.get(&node.id)
			.and_then(Weak::upgrade)
			.filter(|probe| !probe.initialized())
		{
			return running;
		}
		let probe = Arc::new(OnceCell::new());
		probes.insert(node.id, Arc::downgrade(&probe));
		probe
	}

	/// Whether `node` answers a STATUS in time, or refuses it itself.
	pub(super) async fn answers(
		&self,
		factory: &TransportProviderFactory,
		pool: &Arc<BufPool>,
		node: NodeId,
	) -> bool {
		let probe = self.running(node);
		*probe
			.get_or_init(|| in_time(request_status(factory, pool, node)))
			.await
	}

	/// [`Self::answers`] for a node that was silent: a connection that gives no answer leaves
	/// the cache, so that the next request dials the node anew.
	pub(super) async fn answers_anew(
		&self,
		factory: &TransportProviderFactory,
		pool: &Arc<BufPool>,
		node: NodeId,
	) -> bool {
		let dial = tokio::time::timeout(STATUS_WAIT, factory.get_connection(node));
		let Ok(Ok(over)) = dial.await else {
			return false;
		};
		let answered = self.answers(factory, pool, node).await;
		if !answered {
			factory.discard(node, &over);
		}
		answered
	}
}

/// Whether `status` is an answer within [`STATUS_WAIT`].
async fn in_time(status: impl Future<Output = std::io::Result<ClusterStatusWire>>) -> bool {
	match tokio::time::timeout(STATUS_WAIT, status).await {
		Ok(Ok(_)) => true,
		// A node whose streams are all taken, by these very calls perhaps, refuses one more.
		// That is a sign of life too.
		Ok(Err(error)) => stream_refused_by_peer(&error),
		Err(_) => false,
	}
}

/// Whether the node at the other end of `over` answers a STATUS there in time.
pub(super) async fn answers_over(over: &Arc<dyn TransportConnection>, pool: &Arc<BufPool>) -> bool {
	in_time(request_status_over(over, pool)).await
}

impl WendelonClient {
	/// One attempt of `call` at `target`. Unless it is the `last`, the client looks elsewhere
	/// beside it, and leaves it only for a node it has chosen. An answer that is ready wins.
	pub(super) async fn ask<T>(
		&self,
		call: &mut ReadCall,
		target: NodeId,
		last: bool,
		attempt: impl Future<Output = Result<T, AttemptError>>,
	) -> Asked<T> {
		add(&mut call.asked, target);
		tokio::pin!(attempt);
		let ended = if last {
			attempt.await
		} else {
			tokio::select! {
				biased;
				ended = &mut attempt => ended,
				next = self.look_elsewhere(call, target) => {
					tracing::info!(
						silent = target.id,
						next = next.id,
						range = ?call.range,
						"a read left a node that gave neither an answer nor a status"
					);
					call.next = Some(next);
					return Asked::Moved { abandoned: true };
				}
			}
		};
		match ended {
			Ok(answer) => {
				self.silent_nodes.heard(target);
				Asked::Answered(Ok(answer))
			}
			Err(AttemptError::Final(error)) => Asked::Answered(Err(error)),
			Err(AttemptError::Transport(error)) => {
				add(&mut call.silent, target);
				call.stopping |= is_node_draining(&error);
				if last {
					return Asked::Answered(Err(call.failure(error)));
				}
				call.until_deadline().await;
				call.next = self.replacement(call).await;
				match call.next {
					Some(next) => {
						tracing::info!(
							failed = target.id,
							next = next.id,
							range = ?call.range,
							%error,
							"a read goes on at another node after a failed exchange"
						);
						Asked::Moved { abandoned: false }
					}
					None => Asked::Answered(Err(call.failure(error))),
				}
			}
		}
	}

	/// Waits until `target` is silent and another node is chosen.
	async fn look_elsewhere(&self, call: &mut ReadCall, target: NodeId) -> NodeId {
		let mut quiet = FIRST_ANSWER_QUIET;
		loop {
			tokio::time::sleep(quiet).await;
			quiet = STATUS_AGAIN;
			call.until_deadline().await;
			if self.answers_status(call, target).await {
				call.silent.retain(|node| node.id != target.id);
				continue;
			}
			add(&mut call.silent, target);
			call.until_deadline().await;
			if let Some(next) = self.replacement(call).await {
				return next;
			}
			call.refresh_silent.clear();
		}
	}

	/// Whether `target` answers a STATUS in time, or refuses it itself. Calls that ask at once
	/// share the answer; when the one that sent it gives up, another sends its own.
	async fn answers_status(&self, call: &ReadCall, target: NodeId) -> bool {
		let probe = self.status_probes.running(target);
		let answered = *probe
			.get_or_init(|| async {
				call.until_deadline().await;
				in_time(request_status(self.factory(), self.pool(), target)).await
			})
			.await;
		if answered {
			self.silent_nodes.heard(target);
		}
		answered
	}

	/// Another node for `call` after a refresh, or `None` when every eligible one is silent.
	async fn replacement(&self, call: &mut ReadCall) -> Option<NodeId> {
		let refreshed = self.refresh_for_read(call, None).await.is_ok();
		match call.range {
			ReadRange::Data(locality) => self.data_replica(call, locality),
			ReadRange::Control(_) => self
				.leader()
				.filter(|leader| refreshed && self.may_ask(call, *leader))
				.or_else(|| self.unasked_control_peer(call)),
		}
	}

	/// Whether `call` may ask `node`: it was not silent, and it has what the call reads. Every
	/// node that a hint or a snapshot names has to pass. For a catalog read the known leader
	/// does, whatever its roles: an epoch advance can take the Control role from a node that
	/// goes on leading the Control Ring.
	fn may_ask(&self, call: &ReadCall, node: NodeId) -> bool {
		!call.is_silent(node)
			&& match call.range {
				ReadRange::Data(locality) => holds(&self.replicas_for_locality(locality), node),
				ReadRange::Control(_) => {
					self.leader().is_some_and(|leader| leader.id == node.id)
						|| self.members().iter().any(|(member, roles)| {
							member.id == node.id && roles.contains(NodeRole::Control)
						})
				}
			}
	}

	/// The leader when it is a replica of `locality`, else the first replica, without the
	/// silent nodes.
	fn data_replica(&self, call: &ReadCall, locality: Locality) -> Option<NodeId> {
		self.leader()
			.filter(|leader| self.may_ask(call, *leader))
			.or_else(|| {
				let replicas = self.replicas_for_locality(locality);
				replicas.into_iter().find(|node| !call.is_silent(*node))
			})
	}

	fn unasked_control_peer(&self, call: &ReadCall) -> Option<NodeId> {
		self.members()
			.into_iter()
			.filter(|(_, roles)| roles.contains(NodeRole::Control))
			.map(|(node, _)| node)
			.find(|node| !call.is_silent(*node) && !holds(&call.asked, *node))
	}

	/// Where the next attempt of `call` goes.
	pub(super) async fn read_target(&self, call: &mut ReadCall) -> std::io::Result<NodeId> {
		let next = call.next.take().filter(|node| self.may_ask(call, *node));
		let request = match call.range {
			ReadRange::Data(locality) => {
				let first = self.target_for_locality(locality)?;
				if !call.any_silent() {
					return Ok(next.unwrap_or(first));
				}
				return next
					.or_else(|| self.data_replica(call, locality))
					.ok_or_else(|| {
						Error::new(
							ErrorKind::NotConnected,
							"no replica of the requested key range answered in this call",
						)
					});
			}
			ReadRange::Control(request) => request,
		};
		let known = |call: &ReadCall| {
			self.leader()
				.filter(|leader| self.may_ask(call, *leader))
				.or_else(|| {
					call.any_silent()
						.then(|| self.unasked_control_peer(call))
						.flatten()
				})
		};
		if let Some(node) = next.or_else(|| known(call)) {
			return Ok(node);
		}
		self.refresh_for_read(call, None).await?;
		known(call).ok_or_else(|| {
			Error::new(
				ErrorKind::NotConnected,
				format!("{request} requires a known Control Ring leader"),
			)
		})
	}

	/// `prepare_retry` for a read of `call`: the refresh is bounded, and neither it nor the hint
	/// leads to a node that the call may not ask.
	pub(super) async fn prepare_read_retry(
		&self,
		call: &mut ReadCall,
		retry: RetryDirective,
	) -> std::io::Result<()> {
		call.until_deadline().await;
		if retry.refresh_topology {
			if let Err(error) = self.refresh_for_read(call, retry.preferred_target).await {
				if retry.preferred_target.is_none() {
					return Err(error);
				}
			}
		}
		if let Some(backoff) = retry.backoff {
			tokio::time::sleep(backoff).await;
		}
		call.next = retry.preferred_target;
		Ok(())
	}

	/// A leader that an answer named, kept for later reads if `call` may ask it.
	pub(super) fn observe_read_leader(&self, call: &ReadCall, leader: NodeId) {
		if self.may_ask(call, leader) {
			self.remember_leader(leader);
		}
	}

	/// A refresh from the known members and the source's own peers, without the silent nodes:
	/// [`REFRESH_PEER_WAIT`] for each, and all of it bounded here too, because a source may
	/// ignore both the exclusions and the limit.
	async fn refresh_for_read(
		&self,
		call: &mut ReadCall,
		preferred: Option<NodeId>,
	) -> std::io::Result<()> {
		let locality = match call.range {
			ReadRange::Data(locality) => Some(locality),
			ReadRange::Control(_) => None,
		};
		let mut candidates = self.retry_candidates(locality, preferred);
		for (member, _) in self.members() {
			add(&mut candidates, member);
		}
		candidates.retain(|node| !call.is_silent(*node));
		let mut excluded = call.silent.clone();
		for node in &call.refresh_silent {
			add(&mut excluded, *node);
		}
		let source = self.topology_source();
		let peers = candidates.len() + source.own_peers() + 1;
		let whole = REFRESH_PEER_WAIT * u32::try_from(peers).unwrap_or(u32::MAX);
		let fetch = source.fetch_from_candidates_within(
			&candidates,
			&excluded,
			REFRESH_PEER_WAIT,
			call.deadline,
		);
		let mut failed = match bounded(call.deadline, Some(whole), fetch).await {
			Ok((snapshot, unanswered)) => {
				for node in unanswered {
					add(&mut call.refresh_silent, node);
				}
				match snapshot {
					Ok(snapshot) => {
						self.apply_snapshot(&snapshot);
						return Ok(());
					}
					Err(error) => error,
				}
			}
			Err(_) => Error::new(
				ErrorKind::TimedOut,
				"no peer answered a topology refresh in time",
			),
		};
		// The source may know fewer addresses than this client, or know none of its members.
		for peer in candidates {
			if call.is_silent(peer) {
				continue;
			}
			call.until_deadline().await;
			let status = request_status(self.factory(), self.pool(), peer);
			match bounded(call.deadline, Some(REFRESH_PEER_WAIT), status).await {
				Ok(Ok(snapshot)) => {
					self.apply_snapshot(&snapshot);
					return Ok(());
				}
				Ok(Err(error)) => failed = error,
				Err(_) => {}
			}
			add(&mut call.refresh_silent, peer);
		}
		Err(failed)
	}
}

#[cfg(test)]
mod tests;
