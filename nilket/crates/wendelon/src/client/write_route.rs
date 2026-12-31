//! Where a mutation asks when the node that has it is silent, and what the client keeps of it.
//!
//! A node that has a mutation and says nothing for [`FIRST_ANSWER_QUIET`] is sent STATUS, as
//! for a read. If it does not answer that either, the same request goes to another node under
//! the same identity, and the first exchange is still listened to. The client passes over a
//! silent node until it answers something.

use super::core::{
	MUTATION_CANDIDATE_BUDGET, MutationRoute, WendelonClient, attempt_unresolved, bounded,
	deadline_passed, exhausted_knowledge, local_mutation_stop, retry_write_response,
};
use super::read_route::{
	FIRST_ANSWER_QUIET, STATUS_AGAIN, STATUS_WAIT, StatusProbes, answers_over,
};
use super::rounds::{Next, Rounds, is_stall, says_enough};
use crate::network::factory::TransportProviderFactory;
use crate::network::pool::BufPool;
use crate::network::quic_transport::stream_refused_by_peer;
use crate::network::transport::{TransportConnection, TransportProvider, TransportStream};
use crate::network::update_fence::WriteRefusal;
use crate::schema::{
	ClientWriteId, Locality, MutationStopReason, NodeId, WriteResponseMeta, WriteStatus,
};
use std::future::Future;
use std::io::{Error, ErrorKind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The shortest and the longest pause before a node on the silent list is asked for STATUS. In
/// between it is a quarter of the time that the node has been there: one that was only restarted
/// is soon back, and the rows it holds can be written nowhere else.
pub(crate) const SOONEST_ASK: Duration = Duration::from_millis(100);
pub(crate) const LATEST_ASK: Duration = Duration::from_secs(1);

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The first of `running` to end, taken out of it. Pending for ever when there is none.
async fn first_of<T>(running: &mut Vec<Boxed<'_, T>>) -> T {
	std::future::poll_fn(|cx| {
		for at in 0..running.len() {
			if let Poll::Ready(ended) = running[at].as_mut().poll(cx) {
				drop(running.swap_remove(at));
				return Poll::Ready(ended);
			}
		}
		Poll::Pending
	})
	.await
}

// ============================================================
//  THE SILENT NODES OF A CLIENT
// ============================================================

/// The nodes that gave this client no answer. The list changes who is asked, never what is decided.
/// But a range that a node here holds can be written nowhere else, so one that is back leaves soon.
#[derive(Default)]
pub(super) struct SilentNodes(Arc<SilentList>);

#[derive(Default)]
pub(super) struct SilentList {
	known: Mutex<Silent>,
	/// Whether there are any, so that a call with no silent node takes no lock.
	any: AtomicBool,
}

#[derive(Default)]
struct Silent {
	/// Each with the task that asks it for STATUS, which runs exactly while the node is here.
	nodes: Vec<(NodeId, tokio::task::AbortHandle)>,
}

impl Drop for SilentNodes {
	fn drop(&mut self) {
		self.0.keep(|_| false);
	}
}

impl std::ops::Deref for SilentNodes {
	type Target = Arc<SilentList>;

	fn deref(&self) -> &Arc<SilentList> {
		&self.0
	}
}

impl SilentList {
	pub(super) fn holds(&self, node: NodeId) -> bool {
		self.any.load(Ordering::Acquire)
			&& self
				.known
				.lock()
				.unwrap()
				.nodes
				.iter()
				.any(|(known, _)| known.id == node.id)
	}

	/// `node` answered something.
	pub(super) fn heard(&self, node: NodeId) {
		self.keep(|known| known.id != node.id);
	}

	/// Keeps the nodes that `keep` names. The others are not asked any longer.
	pub(super) fn keep(&self, keep: impl Fn(&NodeId) -> bool) {
		if !self.any.load(Ordering::Acquire) {
			return;
		}
		let mut silent = self.known.lock().unwrap();
		silent.nodes.retain(|(node, asking)| {
			let kept = keep(node);
			if !kept {
				asking.abort();
			}
			kept
		});
		if silent.nodes.is_empty() {
			self.any.store(false, Ordering::Release);
		}
	}

	fn add(
		self: &Arc<Self>,
		node: NodeId,
		probes: &Arc<StatusProbes>,
		factory: &Arc<TransportProviderFactory>,
		pool: &Arc<BufPool>,
	) {
		let mut silent = self.known.lock().unwrap();
		let asked = |(known, asking): &(NodeId, tokio::task::AbortHandle)| {
			known.id == node.id && !asking.is_finished()
		};
		if silent.nodes.iter().any(asked) {
			return;
		}
		silent.nodes.retain(|(known, _)| known.id != node.id);
		let ask = ask_the_silent(
			self.clone(),
			node,
			probes.clone(),
			factory.clone(),
			pool.clone(),
		);
		silent.nodes.push((node, tokio::spawn(ask).abort_handle()));
		self.any.store(true, Ordering::Release);
	}
}

/// Asks a silent node for STATUS until it answers.
async fn ask_the_silent(
	silent: Arc<SilentList>,
	node: NodeId,
	probes: Arc<StatusProbes>,
	factory: Arc<TransportProviderFactory>,
	pool: Arc<BufPool>,
) {
	let since = tokio::time::Instant::now();
	loop {
		let pause = since.elapsed() / 4;
		tokio::time::sleep(pause.clamp(SOONEST_ASK, LATEST_ASK)).await;
		if probes.answers_anew(&factory, &pool, node).await {
			silent.heard(node);
			return;
		}
	}
}

// ============================================================
//  ONE EXCHANGE
// ============================================================

/// What one exchange has shown: the connection it runs on, and when it last moved.
#[derive(Default)]
struct Motion(Mutex<Moved>);

#[derive(Default)]
struct Moved {
	/// `None` until the stream is open.
	at: Option<tokio::time::Instant>,
	over: Option<Arc<dyn TransportConnection>>,
}

impl Motion {
	fn connected(&self, over: Arc<dyn TransportConnection>) {
		self.0.lock().unwrap().over = Some(over);
	}

	fn moved(&self) {
		self.0.lock().unwrap().at = Some(tokio::time::Instant::now());
	}

	fn at(&self) -> Option<tokio::time::Instant> {
		self.0.lock().unwrap().at
	}

	fn over(&self) -> Option<Arc<dyn TransportConnection>> {
		self.0.lock().unwrap().over.clone()
	}
}

/// A stream whose every step is noted, so that a long upload that goes on is not quiet.
struct NotedStream {
	inner: Box<dyn TransportStream>,
	motion: Arc<Motion>,
}

impl AsyncRead for NotedStream {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		let step = Pin::new(&mut *self.inner).poll_read(cx, buf);
		if step.is_ready() {
			self.motion.moved();
		}
		step
	}
}

impl AsyncWrite for NotedStream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		let step = Pin::new(&mut *self.inner).poll_write(cx, buf);
		if step.is_ready() {
			self.motion.moved();
		}
		step
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut *self.inner).poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut *self.inner).poll_shutdown(cx)
	}
}

#[async_trait::async_trait]
impl TransportStream for NotedStream {
	fn stream_id(&self) -> u64 {
		self.inner.stream_id()
	}

	async fn finish(&mut self) -> std::io::Result<()> {
		let finished = self.inner.finish().await;
		self.motion.moved();
		finished
	}

	async fn reject(&mut self) -> std::io::Result<()> {
		self.inner.reject().await
	}
}

/// How one exchange ended.
enum Ended<R> {
	/// The node gave no stream in its budget, or refused, with why. Nothing was sent to it.
	NoStream(Error),
	Answered(R),
	/// It broke after it may have been submitted.
	Broken(Error),
}

/// An exchange that was left at a silent node, with what shows whether that node is alive.
struct Left<'a, R> {
	node: NodeId,
	motion: Arc<Motion>,
	exchange: Boxed<'a, Ended<R>>,
	/// Whether the node, which answers again, answers on the connection of the exchange too.
	heard: Option<Boxed<'a, bool>>,
	/// When it did last.
	heard_at: Option<tokio::time::Instant>,
	/// The node answers, but not on the connection of the exchange: it was started again, or the
	/// connection is dead, or only late. The node can be asked again, and an answer that still
	/// comes here counts.
	unheard: bool,
}

/// The nodes that cannot be asked, for their exchanges can still be heard.
fn open_at<R>(left: &[Left<'_, R>]) -> Vec<NodeId> {
	let open = left.iter().filter(|left| !left.unheard);
	open.map(|left| left.node).collect()
}

/// Notes that the exchange `at` is not heard. A node keeps one such exchange, the last.
fn not_heard<R>(left: &mut Vec<Left<'_, R>>, at: usize) -> NodeId {
	let node = left[at].node;
	left[at].heard = None;
	left[at].unheard = true;
	let mut place = 0;
	left.retain(|left| {
		let former = place != at && left.unheard && left.node.id == node.id;
		place += 1;
		!former
	});
	node
}

/// Why an exchange does not keep its node from being asked any longer.
enum Over<R> {
	/// It is taken out.
	Ended(Ended<R>),
	/// It stays, `unheard`.
	Unheard,
}

/// The first of `left` that is over, with its node. Pending for ever when there is none.
async fn first_left<R>(left: &mut Vec<Left<'_, R>>) -> (NodeId, Over<R>) {
	std::future::poll_fn(|cx| {
		for at in 0..left.len() {
			if let Poll::Ready(ended) = left[at].exchange.as_mut().poll(cx) {
				return Poll::Ready((left.swap_remove(at).node, Over::Ended(ended)));
			}
			let heard = left[at].heard.as_mut().map(|heard| heard.as_mut().poll(cx));
			match heard {
				Some(Poll::Ready(false)) => {
					return Poll::Ready((not_heard(left, at), Over::Unheard));
				}
				Some(Poll::Ready(true)) => {
					left[at].heard = None;
					left[at].heard_at = Some(tokio::time::Instant::now());
				}
				Some(Poll::Pending) | None => {}
			}
		}
		Poll::Pending
	})
	.await
}

// ============================================================
//  ONE MUTATION
// ============================================================

/// The result of one table mutation, as its loop reads it.
pub(super) trait MutationResult: Sized + Send {
	/// A stop that this client decides itself.
	fn stopped(write: WriteResponseMeta) -> Self;
	fn write(&self) -> &WriteResponseMeta;
	fn write_mut(&mut self) -> &mut WriteResponseMeta;
	/// The request was refused for its schema or its admission.
	fn rejected(&self) -> bool;
}

/// What every attempt of one mutation has in common.
#[derive(Clone, Copy)]
pub(super) struct Mutation {
	pub(super) locality: Locality,
	pub(super) write_id: ClientWriteId,
	pub(super) deadline: Option<Instant>,
}

/// Whether `result` is the operation's own end: committed, or refused out of its record.
fn settles<R: MutationResult>(result: &R) -> bool {
	let write = result.write();
	!result.rejected()
		&& (write.status == WriteStatus::OK
			|| write.status == WriteStatus::DUPLICATE
			|| matches!(write.write_refusal(), Ok(Some(WriteRefusal::Recorded(_)))))
}

/// Pending until the caller's deadline; for ever without one.
async fn until(deadline: Option<Instant>) {
	match deadline {
		Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
		None => std::future::pending().await,
	}
}

impl WendelonClient {
	/// ADR 0729: one caller deadline over the whole call, a finite budget for each node's
	/// connect, and a per-call list of nodes that gave no stream (see `MutationRoute`).
	///
	/// `send` runs one attempt on its stream, with the attempts that are left including it.
	/// Every attempt carries the same request under the same identity.
	pub(super) async fn mutate<'a, R, S>(
		&'a self,
		mutation: Mutation,
		send: impl Fn(Box<dyn TransportStream>, u8) -> S + Send + Sync + 'a,
	) -> std::io::Result<R>
	where
		R: MutationResult + 'a,
		S: Future<Output = std::io::Result<R>> + Send + 'a,
	{
		let Mutation {
			locality,
			write_id,
			deadline,
		} = mutation;
		let send = &send;
		let mut route = MutationRoute::default();
		let mut rounds = Rounds::default();
		// The exchanges left at a silent node. They are listened to and hold nothing up.
		let mut left: Vec<Left<'_, R>> = Vec::new();
		while rounds.attempts_left() > 0 {
			if deadline_passed(deadline) {
				let stop = route.deadline_stop(write_id, false);
				return Ok(R::stopped(route.between_asks(stop)));
			}
			// Elsewhere a second send could be decided a second time.
			let asks_on = self.decides_an_identity_once();
			let open = open_at(&left);
			let next = if asks_on {
				if deadline.is_none() && rounds.limit_reached() {
					break;
				}
				self.next_in_round(locality, &mut route, &rounds, &open)
			} else {
				open.iter().for_each(|node| route.avoid(*node));
				self.mutation_target(locality, &mut route).map(Next::Ask)
			};
			let target = match next {
				Ok(Next::Ask(target)) => target,
				Ok(Next::Pause) => {
					self.ask_those_that_are_back(&mut left);
					let waits = rounds.waits_at();
					let pause = rounds.end();
					tokio::select! {
						biased;
						result = self.settled_beside(&mut left) => return Ok(result),
						() = until(deadline) => {
							let stop = route.deadline_stop(write_id, false);
							return Ok(R::stopped(route.between_asks(stop)));
						}
						() = self.full_nodes.slot(waits) => {}
						() = tokio::time::sleep(pause) => {}
					}
					continue;
				}
				Ok(Next::Listen) => {
					if let Some(result) = self.listen(&mut left, deadline, true).await {
						return Ok(result);
					}
					// One that is over leaves a node that can be asked.
					if open_at(&left).len() < open.len() {
						continue;
					}
					// Nobody is alive, or the time is over: they have been listened to.
					left.clear();
					break;
				}
				Err(_) if route.unanswered => break,
				Err(error) => return Err(error),
			};
			let remaining = u8::try_from(rounds.attempts_left()).expect("the retry budget fits u8");
			let motion = Arc::new(Motion::default());
			let noted = motion.clone();
			let mut exchange: Boxed<'_, Ended<R>> = Box::pin(async move {
				let stream = match self.open_mutation_stream(target, &noted).await {
					Ok(stream) => stream,
					Err(error) => return Ended::NoStream(error),
				};
				match send(stream, remaining).await {
					Ok(result) => Ended::Answered(result),
					Err(error) => Ended::Broken(error),
				}
			});
			let ended = {
				let silence = self.silence(target, &motion);
				tokio::pin!(silence);
				let mut watched = true;
				loop {
					tokio::select! {
						biased;
						ended = &mut exchange => break Some(ended),
						result = self.settled_beside(&mut left) => return Ok(result),
						() = until(deadline) => {
							return Ok(R::stopped(route.deadline_stop(write_id, true)));
						}
						() = &mut silence, if watched => {
							watched = false;
							self.found_silent(target, motion.over());
							if asks_on {
								break None;
							}
						}
					}
				}
			};
			rounds.asked(target, matches!(ended, Some(Ended::Answered(_))));
			let mut result = match ended {
				None => {
					tracing::info!(
						silent = target.id,
						"a mutation goes on beside a node that gave neither an answer nor a status"
					);
					route.skip_in_refresh(target);
					route.unresolved = true;
					route.unanswered = true;
					rounds.may_be_recorded = true;
					rounds.again();
					left.push(Left {
						node: target,
						motion,
						exchange,
						heard: None,
						heard_at: None,
						unheard: false,
					});
					continue;
				}
				// Nothing of this attempt was sent. The next asks where the call would go
				// without this node.
				Some(Ended::NoStream(error)) => {
					if !stream_refused_by_peer(&error) {
						self.found_silent(target, motion.over());
					}
					route.avoid(target);
					route.unreachable = Some(error);
					if asks_on {
						rounds.again();
					} else {
						rounds.spend(false);
					}
					continue;
				}
				Some(Ended::Broken(error)) => {
					if !route.unanswered {
						return Err(error);
					}
					route.avoid(target);
					rounds.spend(false);
					continue;
				}
				Some(Ended::Answered(result)) => result,
			};
			self.silent_nodes.heard(target);
			route.answered(target);
			route.refused_at_the_door =
				!result.rejected() && result.write().status == WriteStatus::BACKPRESSURED;
			if asks_on && route.refused_at_the_door {
				// Nothing of the request began. It is asked again there, later.
				rounds.is_full(target, || self.full_nodes.turn());
				route.hint = Some(target);
				continue;
			}
			self.full_nodes.answered(target);
			if asks_on && !result.rejected() && is_stall(result.write()) {
				// Its hint is the node itself, which does not know better a moment later.
				if !rounds.is_named(target) {
					self.forget_leader(target);
				}
				route.unresolved = true;
				rounds.stalled(target);
				continue;
			}
			self.observe_write_response(result.write());
			if settles(&result) {
				return Ok(result);
			}
			let retry = retry_write_response(result.write()).filter(|_| !result.rejected());
			if route.unanswered {
				// Only the record says what became of a write that a silent node has.
				if retry.is_none() {
					break;
				}
			} else {
				// A refusal before Reserve only rules out this attempt. If a previous one may
				// have reached storage, resolve the id first.
				let unrecorded = route.unresolved
					&& result
						.write()
						.write_refusal()?
						.is_some_and(WriteRefusal::unrecorded);
				let says_too_little = asks_on
					&& rounds.may_be_recorded
					&& retry.is_none()
					&& (result.rejected() || !says_enough(result.write()));
				if unrecorded || says_too_little {
					tracing::info!(
						node = target.id,
						status = ?result.write().status,
						"a mutation was refused after an attempt that may be on record"
					);
					return Ok(R::stopped(local_mutation_stop(
						write_id,
						WriteStatus::WRITE_STALLED,
						MutationStopReason::NONE,
					)));
				}
				if retry.is_none() {
					return Ok(result);
				}
			}
			let mut retry = retry.expect("checked above");
			route.unresolved |= attempt_unresolved(result.write());
			// A redirect to a node that cannot be asked now, or that has just stalled, says no more
			// than "try again".
			let nowhere = asks_on
				&& result.write().status == WriteStatus::NOT_LEADER
				&& retry.preferred_target.is_some_and(|node| {
					rounds.has_stalled(node) || !self.can_be_asked(node, &route, &open)
				});
			let named = retry.preferred_target.filter(|node| {
				asks_on && node.id != target.id && self.can_be_asked(*node, &route, &open)
			});
			if let Some(named) = named {
				rounds.named(named);
			}
			if nowhere {
				retry.preferred_target = None;
				rounds.again();
			} else {
				rounds.spend(asks_on && retry.preferred_target.is_some());
			}
			if rounds.attempts_left() == 0 {
				if route.unanswered {
					break;
				}
				let knowledge = exhausted_knowledge(route.unresolved);
				let write = result.write_mut();
				write.status = WriteStatus::WRITE_ATTEMPTS_EXHAUSTED;
				*write =
					write.with_mutation_outcome(knowledge, MutationStopReason::ATTEMPT_EXHAUSTION);
				return Ok(result);
			}
			let unanswered = route.unanswered;
			let prepared = {
				let prepare =
					self.prepare_mutation_retry(Some(locality), retry, deadline, &mut route);
				tokio::select! {
					biased;
					result = self.settled_beside(&mut left) => return Ok(result),
					prepared = prepare => prepared,
				}
			};
			// The refresh names the leader of the control ring, which need not have the range.
			if let Some(named) = named {
				self.remember_leader(named);
			}
			match prepared {
				Ok(true) => {}
				Ok(false) => return Ok(R::stopped(route.deadline_stop(write_id, false))),
				// The call asks on with what it knows.
				Err(_) if nowhere => {}
				Err(_) if unanswered => break,
				Err(error) => return Err(error),
			}
		}
		// Nothing more to try: only a silent node may still know.
		if let Some(result) = self.listen(&mut left, deadline, false).await {
			return Ok(result);
		}
		Ok(R::stopped(if deadline_passed(deadline) {
			route.deadline_stop(write_id, true)
		} else {
			route.between_asks(route.exhausted_stop(write_id))
		}))
	}

	/// Waits for an exchange in `left` that settles the operation, and drops those that are over
	/// without that. Pending for ever when none is left.
	async fn settled_beside<R: MutationResult>(&self, left: &mut Vec<Left<'_, R>>) -> R {
		loop {
			let (node, over) = first_left(left).await;
			if let Some(result) = self.settled_by(node, over) {
				return result;
			}
		}
	}

	/// Asks the nodes of `left` that answer again whether they still have their exchange: each at
	/// once when it is back, and then every [`STATUS_AGAIN`].
	fn ask_those_that_are_back<'a, R>(&'a self, left: &mut [Left<'a, R>]) {
		for left in left {
			let lately = left.heard_at.is_some_and(|at| at.elapsed() < STATUS_AGAIN);
			let asked = left.heard.is_some() || left.unheard;
			if asked || lately || self.silent_nodes.holds(left.node) {
				continue;
			}
			let (node, motion) = (left.node, left.motion.clone());
			left.heard = Some(Box::pin(
				async move { self.answers_beside(node, &motion).await },
			));
		}
	}

	/// Listens to the exchanges left at silent nodes for [`STATUS_AGAIN`], and on for as long as
	/// the node of one that has not ended answers a STATUS before it is over. A call that is
	/// still `asking` listens only until a node can be asked again.
	async fn listen<R: MutationResult>(
		&self,
		left: &mut Vec<Left<'_, R>>,
		deadline: Option<Instant>,
		asking: bool,
	) -> Option<R> {
		// The nodes are asked here.
		left.iter_mut().for_each(|left| left.heard = None);
		let open = open_at(left).len();
		while !left.is_empty() {
			let nodes = left
				.iter()
				.filter(|left| !(asking && left.unheard))
				.map(|left| (left.node, left.motion.clone()))
				.collect();
			let alive = {
				let ask = self.still_alive(nodes);
				tokio::pin!(ask);
				loop {
					tokio::select! {
						biased;
						(node, over) = first_left(left) => {
							if let Some(result) = self.settled_by(node, over) {
								return Some(result);
							}
							let free = asking && open_at(left).len() < open;
							if free || left.is_empty() {
								return None;
							}
						}
						() = until(deadline) => return None,
						alive = &mut ask => break alive,
					}
				}
			};
			if asking {
				while let Some(at) = left.iter().position(|left| {
					let heard = alive.contains(&left.node.id);
					!left.unheard && !heard && !self.silent_nodes.holds(left.node)
				}) {
					not_heard(left, at);
				}
				if open_at(left).len() < open {
					return None;
				}
			}
			if !left.iter().any(|left| alive.contains(&left.node.id)) {
				return None;
			}
		}
		None
	}

	/// The ids of those `nodes` that answer a STATUS at the end of [`STATUS_AGAIN`].
	async fn still_alive(&self, nodes: Vec<(NodeId, Arc<Motion>)>) -> Vec<u32> {
		tokio::time::sleep(STATUS_AGAIN - STATUS_WAIT).await;
		let mut asked: Vec<Boxed<'_, (NodeId, bool)>> = Vec::with_capacity(nodes.len());
		for (node, motion) in nodes {
			asked.push(Box::pin(async move {
				(node, self.answers_beside(node, &motion).await)
			}));
		}
		let mut alive = Vec::new();
		while !asked.is_empty() {
			if let (node, true) = first_of(&mut asked).await {
				alive.push(node.id);
			}
		}
		alive
	}

	/// The result of an exchange that was left at `node`, if it settles the operation.
	fn settled_by<R: MutationResult>(&self, node: NodeId, over: Over<R>) -> Option<R> {
		let result = match over {
			Over::Ended(Ended::Answered(result)) => result,
			Over::Ended(Ended::NoStream(_) | Ended::Broken(_)) => return None,
			Over::Unheard => {
				tracing::info!(
					node = node.id,
					"a node answers again, but not on the connection of a mutation left there"
				);
				return None;
			}
		};
		self.silent_nodes.heard(node);
		settles(&result).then(|| {
			self.observe_write_response(result.write());
			result
		})
	}

	/// Whether `target` answers a STATUS now, on the connection of the exchange itself: a node
	/// that was started again answers on a new one, and knows nothing of this exchange.
	async fn answers_beside(&self, target: NodeId, motion: &Motion) -> bool {
		let alive = match motion.over() {
			Some(over) if !self.factory().is_cached(target, &over) => {
				answers_over(&over, self.pool()).await
			}
			_ => {
				self.status_probes
					.answers(self.factory(), self.pool(), target)
					.await
			}
		};
		if alive {
			self.silent_nodes.heard(target);
		}
		alive
	}

	/// Waits until the exchange with `target` has not moved for [`FIRST_ANSWER_QUIET`] and the
	/// node does not answer a STATUS. One that does is asked again after [`STATUS_AGAIN`].
	/// Until its stream is open the exchange has a budget of its own.
	async fn silence(&self, target: NodeId, motion: &Motion) {
		let mut wait = FIRST_ANSWER_QUIET;
		let mut answered = None;
		loop {
			let now = tokio::time::Instant::now();
			let quiet_since = motion
				.at()
				.map_or(now, |moved| answered.unwrap_or(moved).max(moved));
			if now < quiet_since + wait {
				tokio::time::sleep_until(quiet_since + wait).await;
				continue;
			}
			if self.answers_beside(target, motion).await {
				answered = Some(tokio::time::Instant::now());
				wait = STATUS_AGAIN;
			} else if motion.at().is_some_and(|moved| moved > now) {
				// The exchange itself went on meanwhile.
				wait = FIRST_ANSWER_QUIET;
			} else {
				return;
			}
		}
	}

	/// Notes that `node` gave no answer `over` this connection, which leaves the cache and is
	/// not closed: what runs on it goes on, and the next request dials the node anew.
	pub(super) fn found_silent(&self, node: NodeId, over: Option<Arc<dyn TransportConnection>>) {
		if let Some(over) = over {
			self.factory().discard(node, &over);
		}
		self.silent_nodes
			.add(node, &self.status_probes, self.factory(), self.pool());
	}

	/// ADR 0729: a mutation attempt's stream to `target`, before anything is sent. Every target
	/// gets the same finite budget, however it was chosen, and its failure or silence is not the
	/// call's: the call asks elsewhere.
	async fn open_mutation_stream(
		&self,
		target: NodeId,
		motion: &Arc<Motion>,
	) -> std::io::Result<Box<dyn TransportStream>> {
		let open = async {
			let over = self.factory().get_connection(target).await?;
			motion.connected(over.clone());
			let inner = over.open_bi().await?;
			motion.moved();
			let motion = motion.clone();
			Ok(Box::new(NotedStream { inner, motion }) as Box<dyn TransportStream>)
		};
		match bounded(None, Some(MUTATION_CANDIDATE_BUDGET), open).await {
			Ok(opened) => opened,
			Err(_) => Err(Error::new(
				ErrorKind::TimedOut,
				format!(
					"node {} gave no stream for a mutation within its budget",
					target.id
				),
			)),
		}
	}

	/// ADR 0729: where a mutation's next attempt goes: the hinted node, else the remembered
	/// leader when it is one of the row's replicas, else the first replica, skipping every node
	/// that this call avoids and, while another replica is left, every silent one. With none
	/// left, the call's error is why the last one gave no stream.
	fn mutation_target(
		&self,
		locality: Locality,
		route: &mut MutationRoute,
	) -> std::io::Result<NodeId> {
		let replicas = self.replicas_for_locality(locality);
		if replicas.is_empty() && route.hint.is_none() {
			return Err(Error::new(
				ErrorKind::NotFound,
				"no replica available for the requested key range",
			));
		}
		let hint = route.hint;
		let leader = self
			.leader()
			.filter(|leader| replicas.iter().any(|node| node.id == leader.id));
		let preferred = || {
			hint.into_iter()
				.chain(leader)
				.chain(replicas.iter().copied())
		};
		if let Some(node) = preferred()
			.find(|node| !route.avoids(*node) && !self.silent_nodes.holds(*node))
			.or_else(|| preferred().find(|node| !route.avoids(*node)))
		{
			return Ok(node);
		}
		Err(route.unreachable.take().unwrap_or_else(|| {
			Error::new(
				ErrorKind::NotConnected,
				"no replica of the requested key range answered in this call",
			)
		}))
	}
}
