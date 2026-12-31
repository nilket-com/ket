//! How a mutation asks on while nothing says what became of it, or that it cannot.
//!
//! "Try again" does not end a call whose caller has time. The call asks one replica after the
//! other under the same identity; when it has asked every one that can be asked, the round is
//! over, and it pauses before the next. Only where one identity is decided once.

use super::core::{DATA_RETRY_BUDGET, MutationRoute, WendelonClient};
use crate::schema::{Locality, MutationCommitKnowledge, NodeId, WriteResponseMeta, WriteStatus};
use std::io::{Error, ErrorKind};
use std::time::Duration;
use tokio::time::Instant;

/// How long a call without a deadline begins new asks, from its first "try again".
pub(crate) const NO_DEADLINE_LIMIT: Duration = Duration::from_secs(10);
/// The pause after the first round. It doubles with each round, up to [`LONGEST_PAUSE`].
pub(crate) const FIRST_PAUSE: Duration = Duration::from_millis(50);
pub(crate) const LONGEST_PAUSE: Duration = Duration::from_millis(500);

/// The rounds of one call.
#[derive(Default)]
pub(super) struct Rounds {
	/// The nodes asked in this round.
	asked: Vec<NodeId>,
	/// Those of them that stalled.
	stalled: Vec<NodeId>,
	/// The nodes that others named as the place for the write, in this round and the one before.
	named: [Vec<NodeId>; 2],
	/// Whether one of them answered.
	answered: bool,
	/// The last one was full: the call waits before it asks anyone.
	full: Option<NodeId>,
	/// Its turn among the calls that wait at full nodes, once it has met one.
	turn: Option<u64>,
	/// The rounds that are over.
	over: u32,
	/// When the call was first told to try again.
	since: Option<Instant>,
	/// The attempts that are spent.
	spent: usize,
	/// Those of them that redirects spent since the call was last told to try again.
	redirects: usize,
	/// A node stalled with the write, or was left with it: an attempt of this call may be on
	/// record, whatever a later node refuses.
	pub(super) may_be_recorded: bool,
}

/// What a call does next.
pub(super) enum Next {
	Ask(NodeId),
	/// The round is over.
	Pause,
	/// Every replica still has an open exchange of this call.
	Listen,
}

impl Rounds {
	pub(super) fn asked(&mut self, node: NodeId, answered: bool) {
		self.asked.push(node);
		self.answered |= answered;
	}

	/// The call was told to try again. The redirects that led there are part of that answer, and
	/// their attempts are given back. Nodes that only name each other never come here.
	pub(super) fn again(&mut self) {
		self.since.get_or_insert_with(Instant::now);
		self.spent -= std::mem::take(&mut self.redirects);
	}

	/// An attempt is spent, by a redirect or by another answer.
	pub(super) fn spend(&mut self, redirect: bool) {
		self.spent += 1;
		self.redirects += usize::from(redirect);
	}

	pub(super) fn attempts_left(&self) -> usize {
		DATA_RETRY_BUDGET - self.spent
	}

	/// `node` stalled with the write.
	pub(super) fn stalled(&mut self, node: NodeId) {
		self.stalled.push(node);
		self.may_be_recorded = true;
		self.again();
	}

	/// Whether `node` has stalled in this round: a redirect to it says nothing new.
	pub(super) fn has_stalled(&self, node: NodeId) -> bool {
		self.stalled.iter().any(|stalled| stalled.id == node.id)
	}

	/// A redirect named `node`.
	pub(super) fn named(&mut self, node: NodeId) {
		self.named[0].push(node);
	}

	/// Whether another node has just named `node`: then the write belongs there, though it
	/// stalls. A node that was taken out is named by nobody.
	pub(super) fn is_named(&self, node: NodeId) -> bool {
		self.named.iter().flatten().any(|named| named.id == node.id)
	}

	/// `node`, asked last, refused the request at its door, for now.
	pub(super) fn is_full(&mut self, node: NodeId, turn: impl FnOnce() -> u64) {
		self.full = Some(node);
		self.turn.get_or_insert_with(turn);
		self.again();
	}

	/// The full node that the call waits for, and its turn there.
	pub(super) fn waits_at(&self) -> Option<(NodeId, u64)> {
		self.full.zip(self.turn)
	}

	/// Whether a call without a deadline has asked on for long enough.
	pub(super) fn limit_reached(&self) -> bool {
		self.since
			.is_some_and(|since| since.elapsed() >= NO_DEADLINE_LIMIT)
	}

	/// Ends the round, and says how long to wait before the next.
	pub(super) fn end(&mut self) -> Duration {
		let pause = FIRST_PAUSE
			.saturating_mul(1 << self.over.min(8))
			.min(LONGEST_PAUSE);
		self.over += 1;
		self.asked.clear();
		self.stalled.clear();
		self.named = [Vec::new(), std::mem::take(&mut self.named[0])];
		self.answered = false;
		self.full = None;
		pause
	}

	fn has(&self, node: NodeId) -> bool {
		self.asked.iter().any(|asked| asked.id == node.id)
	}
}

/// Whether `write` says that nothing is decided and the same identity may be sent again.
pub(super) fn is_stall(write: &WriteResponseMeta) -> bool {
	write.status == WriteStatus::WRITE_STALLED
		&& write.mutation_commit_knowledge() == MutationCommitKnowledge::INDETERMINATE
}

/// Whether the refusal `write` keeps its own status in a call of which an attempt may be on
/// record: a conflict is out of the record, and the others name the operation and say that its
/// outcome is unknown. A caller reads every other status as "not written".
pub(super) fn says_enough(write: &WriteResponseMeta) -> bool {
	write.status == WriteStatus::WRITE_KEY_CONFLICT
		|| (matches!(
			write.status,
			WriteStatus::WRITE_DEADLINE_EXCEEDED
				| WriteStatus::WRITE_OPERATION_EXPIRED
				| WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE
		) && write.mutation_commit_knowledge() == MutationCommitKnowledge::INDETERMINATE)
}

impl WendelonClient {
	/// Whether a call may follow a redirect to `node` now. It may not when the node gave this
	/// call no stream and has not answered it since, when it is on the client's silent list, or
	/// while the call has an exchange `open` there.
	pub(super) fn can_be_asked(
		&self,
		node: NodeId,
		route: &MutationRoute,
		open: &[NodeId],
	) -> bool {
		!route.avoids(node)
			&& !self.silent_nodes.holds(node)
			&& !open.iter().any(|open| open.id == node.id)
	}

	/// The next step of a call that has an exchange open at the nodes `open`: the node that was
	/// full or a redirect that can be followed, else the remembered leader and then the other
	/// replicas, each once in a round. A silent node's turn comes only in a round in which no
	/// other node answered.
	pub(super) fn next_in_round(
		&self,
		locality: Locality,
		route: &mut MutationRoute,
		rounds: &Rounds,
		open: &[NodeId],
	) -> std::io::Result<Next> {
		if rounds.full.is_some() {
			return Ok(Next::Pause);
		}
		let hint = route.hint.take();
		if let Some(node) = hint.filter(|node| self.can_be_asked(*node, route, open)) {
			return Ok(Next::Ask(node));
		}
		let replicas = self.replicas_for_locality(locality);
		if replicas.is_empty() {
			return Err(Error::new(
				ErrorKind::NotFound,
				"no replica available for the requested key range",
			));
		}
		let leader = self
			.leader()
			.filter(|leader| replicas.iter().any(|node| node.id == leader.id));
		let free = || {
			leader
				.into_iter()
				.chain(replicas.iter().copied())
				.filter(|node| !open.iter().any(|open| open.id == node.id))
		};
		if free().next().is_none() {
			return Ok(Next::Listen);
		}
		let next = free()
			.find(|node| !rounds.has(*node) && !self.silent_nodes.holds(*node))
			.or_else(|| free().find(|node| !rounds.has(*node) && !rounds.answered));
		Ok(next.map_or(Next::Pause, Next::Ask))
	}
}
