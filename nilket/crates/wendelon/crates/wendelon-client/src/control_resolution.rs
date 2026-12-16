//! ADR 0155. Only CTAS reads can change targets after an ambiguous send.
use super::{
	Client, ClientError, CtasSagaReject, CtasSagaResponse, CtasSagaResponseWire, DATA_RETRY_BUDGET,
	NodeId, NodeRole, ProposalResponse,
};
use std::io::{Error, ErrorKind};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

const LOOKUP: Duration = Duration::from_secs(9);
const DISCOVERY: Duration = Duration::from_secs(1);
const CACHED: Duration = Duration::from_secs(2);
const REDIRECT: Duration = Duration::from_secs(1);

pub(super) enum Routing {
	Answer,
	Redirect(Option<u32>),
}

pub(super) trait ControlReply {
	fn routing(&self) -> Routing;
}

impl ControlReply for ProposalResponse {
	fn routing(&self) -> Routing {
		match self {
			Self::NotLeader { leader_hint } => Routing::Redirect(*leader_hint),
			_ => Routing::Answer,
		}
	}
}

impl ControlReply for CtasSagaResponseWire {
	fn routing(&self) -> Routing {
		// Only on Resolve, StaleOwner is the follower's not-leader reply.
		match self.response {
			CtasSagaResponse::Rejected(CtasSagaReject::StaleOwner) => {
				Routing::Redirect(self.leader_hint)
			}
			_ => Routing::Answer,
		}
	}
}

fn disconnected(error: &Error) -> bool {
	matches!(
		error.kind(),
		ErrorKind::TimedOut
			| ErrorKind::UnexpectedEof
			| ErrorKind::BrokenPipe
			| ErrorKind::NotConnected
			| ErrorKind::ConnectionAborted
			| ErrorKind::ConnectionRefused
			| ErrorKind::ConnectionReset
			| ErrorKind::NetworkUnreachable
			| ErrorKind::HostUnreachable
	)
}

struct Route {
	tried: Vec<NodeId>,
	unanswered: Vec<NodeId>,
	discovery_left: Duration,
	deadline: Instant,
}

impl Route {
	fn candidates(&self, client: &Client) -> Vec<NodeId> {
		let membership = client.inner.factory().membership_snapshot();
		let mut peers: Vec<_> = membership
			.peers
			.iter()
			.filter(|(node, peer)| {
				node.id != 0 && peer.roles.contains(NodeRole::Control) && !self.tried.contains(node)
			})
			.map(|(node, _)| *node)
			.collect();
		// Failure to answer STATUS does not rule out an operation RPC.
		peers.sort_unstable_by_key(|node| (self.unanswered.contains(node), node.id));
		peers
	}

	async fn discover(&mut self, client: &Client, peers: &[NodeId]) -> Option<NodeId> {
		let start = Instant::now();
		let until = self.deadline.min(start + self.discovery_left);
		if until <= start {
			return None;
		}
		let mut excluded = self.tried.clone();
		excluded.extend_from_slice(&self.unanswered);
		let candidates: Vec<_> = peers
			.iter()
			.copied()
			.filter(|node| !self.unanswered.contains(node))
			.collect();
		let fetch = client
			.inner
			.fetch_control_snapshot(&candidates, &excluded, until - start);
		let result = timeout_at(until, fetch).await;
		self.discovery_left = self.discovery_left.saturating_sub(start.elapsed());
		let (snapshot, failed) = result.ok()?;
		self.unanswered.extend(failed);
		let snapshot = snapshot.ok()?;
		client.inner.apply_snapshot(&snapshot);
		self.candidates(client)
			.into_iter()
			.find(|peer| Some(peer.id) == snapshot.leader)
	}
}

impl Client {
	pub(super) async fn resolve_control<
		T: ControlReply,
		F: Future<Output = Result<T, ClientError>>,
	>(
		&self,
		send: impl Fn(NodeId) -> F,
	) -> Result<T, ClientError> {
		let mut route = Route {
			tried: Vec::new(),
			unanswered: Vec::new(),
			discovery_left: DISCOVERY,
			deadline: Instant::now() + LOOKUP,
		};
		let mut hint = self.inner.leader().map(|node| node.id);
		let mut failure = Error::new(ErrorKind::NotConnected, "no authoritative CTAS answer");
		for attempt in 0..DATA_RETRY_BUDGET {
			let peers = route.candidates(self);
			let preferred = peers.iter().copied().find(|node| Some(node.id) == hint);
			let (target, limit) = if let Some(peer) = preferred {
				(peer, if attempt == 0 { CACHED } else { LOOKUP })
			} else if let Some(leader) = route.discover(self, &peers).await {
				(leader, LOOKUP)
			} else {
				let remaining = route.candidates(self);
				let Some(&peer) = remaining.first() else {
					break;
				};
				// Leave room for a redirected leader's five-second apply barrier.
				let can_redirect = remaining.len() > 1 && attempt + 1 < DATA_RETRY_BUDGET;
				(peer, if can_redirect { REDIRECT } else { LOOKUP })
			};
			let now = Instant::now();
			if now >= route.deadline {
				return Err(Error::from(ErrorKind::TimedOut).into());
			}
			let until = route.deadline.min(now + limit);
			route.tried.push(target);
			let result = timeout_at(until, send(target)).await;
			hint = match result {
				Ok(Err(ClientError::Io(error))) => {
					// The senders wrap finish errors in BrokenPipe. Preserve the
					// actual cause for a read, including permission and codec errors.
					let error = if error.kind() == ErrorKind::BrokenPipe {
						error
							.downcast::<Error>()
							.unwrap_or_else(|original| original)
					} else {
						error
					};
					if !disconnected(&error) {
						return Err(error.into());
					}
					failure = error;
					None
				}
				Ok(Err(error)) => return Err(error),
				Ok(Ok(reply)) => match reply.routing() {
					Routing::Answer => return Ok(reply),
					Routing::Redirect(next) => next,
				},
				Err(_) => {
					failure = Error::new(ErrorKind::TimedOut, "CTAS resolution timed out");
					None
				}
			};
		}
		Err(failure.into())
	}
}
