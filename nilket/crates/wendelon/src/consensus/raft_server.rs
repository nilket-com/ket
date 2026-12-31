//! Server-side decode table for internal Raft RPCs (ADR 003).
//!
//! The mirror image of [`crate::consensus::raft_network`]: where the
//! client side serialises a `*_REQ` into an HRFT frame and awaits a
//! `*_RESP`, this file decodes that request on the accepting node,
//! drives the local [`openraft::Raft`] handle, and encodes the reply.
//!
//! Plugged into [`crate::network::router::MsgRouter`] via
//! `MsgRouterBuilder::with_raft_internal`. The router already scopes
//! `msg_type` to `0x20..=0x2F` before dispatching here, so we only
//! handle the three request variants plus a catch-all.
//!
//! ## Response envelope
//!
//! The wire body is `Result<Resp, RaftError<NodeId, …>>`. Logical
//! peer errors (e.g., term mismatches, snapshot progress faults)
//! round-trip faithfully to the client as `RPCError::RemoteError`
//! rather than being flattened into a transport-level
//! `Unreachable`. Only serialisation / framing failures close the
//! stream; everything else is a successful response carrying an
//! `Err` inside.

use crate::consensus::monitor::NodeTracker;
use crate::consensus::retention::{RetentionGuard, RetentionViolation};
use crate::consensus::{WendelonRaft, WendelonTypeConfig};
use crate::network::core::{HRFT_MAGIC, HrftFrame};
use crate::network::pool::BufPool;
use crate::network::router::RaftInternalServer;
use crate::network::server::RequestContext;
use crate::network::tls::ActorRole;
use crate::network::wire;
#[cfg(test)]
use crate::schema::NodeId;
use crate::schema::{FrameHeader, MsgType};
use async_trait::async_trait;

use openraft::error::{InstallSnapshotError, RaftError};
use openraft::raft::{
	AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
	VoteRequest, VoteResponse,
};
use std::io::{Error, ErrorKind};
use std::sync::Arc;

/// Server-side adapter that turns Raft internal HRFT frames into
/// calls on a local [`WendelonRaft`] handle.
///
/// The `pool` is shared with the rest of the HRFT endpoint: every
/// response body is postcard-encoded into a `PooledBuf` drawn from
/// it and returned once the outer `handle_stream` finishes writing
/// the frame.
pub struct WendelonRaftInternalServer {
	raft: WendelonRaft,
	pool: Arc<BufPool>,
	/// Local liveness receipts for admitted senders and the wall clock sampled
	/// by the independent clock observation RPC.
	tracker: Option<Arc<NodeTracker>>,
	replacement_replay: Option<(
		Arc<crate::storage::manager::SlabManager>,
		crate::consensus::raft_storage::WendelonStateMachine,
		crate::consensus::raft_storage::WendelonLogStore,
	)>,
	/// The node's Control retention guard. Under full retention an inbound
	/// snapshot is refused here, before decode and before openraft sees it.
	retention: Arc<RetentionGuard>,
	/// A frame from a peer on another decision authority is refused before decode.
	decision_mode: crate::consensus::decision_mode::DecisionMode,
	/// ADR 0104 (wendelon): this process's durable Raft instance, the only
	/// target a `ParentDecisions` request is applied to.
	local_instance: u32,
}

impl WendelonRaftInternalServer {
	pub fn new(raft: WendelonRaft, pool: Arc<BufPool>, retention: Arc<RetentionGuard>) -> Self {
		let local_instance = raft.metrics().borrow().id;
		Self {
			local_instance,
			raft,
			pool,
			tracker: None,
			replacement_replay: None,
			retention,
			decision_mode: Default::default(),
		}
	}

	pub(crate) fn with_decision_mode(
		mut self,
		decision_mode: crate::consensus::decision_mode::DecisionMode,
	) -> Self {
		self.decision_mode = decision_mode;
		self
	}

	/// Builder-style tracker attachment. See [`Self::tracker`] on
	/// the equivalent method in `WendelonDataServer` — same story:
	/// production bootstrap wires it, tests skip it.
	pub(crate) fn with_replacement_replay(
		mut self,
		slab: Arc<crate::storage::manager::SlabManager>,
		state: crate::consensus::raft_storage::WendelonStateMachine,
		log: crate::consensus::raft_storage::WendelonLogStore,
	) -> Self {
		self.replacement_replay = Some((slab, state, log));
		self
	}

	async fn confirm_replacement_replay(&self, confirmed: Option<u64>, leader: u32) {
		let Some((slab, state, log)) = &self.replacement_replay else {
			return;
		};
		let Some(confirmed) = confirmed else {
			return;
		};
		#[cfg(test)]
		let Some(_confirmation) = slab.replay_control_for_test().enter() else {
			return;
		};
		if !slab.is_awaiting_cluster() || self.raft.current_leader().await != Some(leader) {
			return;
		}
		if !log.replacement_replay_base_verified().await {
			return;
		}
		let state = state.state_snapshot().await;
		let local = self.raft.metrics().borrow().id;
		// This accepted leader confirmation must follow the replacement's join.
		if !state.last_membership.nodes().any(|(id, _)| *id == local) {
			return;
		}
		let Some(applied) = state.last_applied_log_id.map(|id| id.index) else {
			return;
		};
		if applied < confirmed {
			return;
		}
		if state
			.last_membership
			.log_id()
			.as_ref()
			.is_none_or(|joined| confirmed < joined.index)
		{
			return;
		}
		// ADR 0697: compare only this store's own committed pointers. A view
		// that is not authoritative for this store leaves replay fenced.
		let Some(pointers) = slab.own_tier_view(state.tiered_slabs.values(), &state.incarnations)
		else {
			tracing::warn!(
				applied,
				confirmed,
				"replacement replay comparison remains fenced: control view is not authoritative for this store"
			);
			return;
		};
		if let Err(error) = slab
			.finish_replacement_log_replay(pointers, applied, confirmed)
			.await
		{
			tracing::warn!(%error, applied, confirmed, "replacement replay comparison remains fenced");
		}
	}

	pub fn with_tracker(mut self, tracker: Arc<NodeTracker>) -> Self {
		self.tracker = Some(tracker);
		self
	}
}

/// ADR 0103 (wendelon): a Raft request is admitted only from an unscoped cluster node, and
/// only when the request names that node as its candidate or leader (`claimed`). Called
/// after decoding and before any effect of the request.
fn admit_raft_sender(
	context: &RequestContext,
	kind: &'static str,
	claimed: u32,
) -> std::io::Result<()> {
	let actor = &context.actor;
	let authenticated = match (actor.role, &actor.tenant_id, actor.node_id, context.remote) {
		(ActorRole::DataNode, None, Some(node), Some(remote)) if node == remote => node.id,
		_ => {
			tracing::warn!(
				kind,
				claimed,
				role = %actor.role,
				tenant_scoped = actor.tenant_id.is_some(),
				"Raft request refused: the caller is not an unscoped cluster node"
			);
			return Err(Error::new(
				ErrorKind::PermissionDenied,
				format!("{kind} refused: the caller is not an unscoped cluster node"),
			));
		}
	};
	if claimed != authenticated {
		tracing::warn!(
			kind,
			claimed,
			authenticated,
			"Raft request refused: it names another node as its sender"
		);
		return Err(Error::new(
			ErrorKind::PermissionDenied,
			format!("{kind} from node {authenticated} names node {claimed} as its sender"),
		));
	}
	Ok(())
}

/// DC-401 (ADR 0190, amendment): a leader sends, under its vote, entries of its own leadership
/// and of earlier ones, and names such an entry as the one before them. A frame whose previous
/// id or whose entry is of a later leader than its own vote is sent by no correct leader: it is
/// what a replication task left over from an earlier leadership reads from a log that a later
/// leader has filled. OpenRaft would take it, since it compares the vote and the one id before.
/// Refused as the stream's error, like any other frame this server does not accept: the sender
/// is told nothing about a vote, which this receiver may not have heard.
fn no_later_leadership(req: &AppendEntriesRequest<WendelonTypeConfig>) -> std::io::Result<()> {
	let sender = req.vote.leader_id;
	let later = req
		.prev_log_id
		.iter()
		.chain(req.entries.iter().map(|entry| &entry.log_id))
		.find(|id| id.leader_id > sender);
	let Some(later) = later else {
		return Ok(());
	};
	tracing::warn!(
		vote = %req.vote,
		log_id = %later,
		entries = req.entries.len(),
		"AppendEntries refused: it holds a log id of a later leader than its own vote"
	);
	Err(Error::new(
		ErrorKind::InvalidData,
		format!(
			"AppendEntries under {} holds {later}, a log id of a later leader",
			req.vote
		),
	))
}

/// ADR 0104 (wendelon): a `ParentDecisions` request is admitted from the
/// unscoped node of the slot it names (ADR 0103's rule, by slot), only when its
/// route names the request's own candidate or leader instance, and is applied
/// only by the instance it targets. Membership is not consulted, so a lagging
/// receiver still admits the replication that repairs its view.
fn admit_routed(
	context: &RequestContext,
	kind: &'static str,
	route: &crate::consensus::raft_network::RaftRoute,
	claimed_instance: u32,
	local_instance: u32,
) -> std::io::Result<()> {
	admit_raft_sender(context, kind, route.sender_slot)?;
	if route.sender_instance != claimed_instance {
		tracing::warn!(
			kind,
			sender_instance = route.sender_instance,
			claimed_instance,
			"Raft request refused: its route names another instance than its vote"
		);
		return Err(Error::new(
			ErrorKind::PermissionDenied,
			format!(
				"{kind} routed from instance {} names instance {claimed_instance} as its sender",
				route.sender_instance
			),
		));
	}
	if route.target_instance != local_instance {
		tracing::warn!(
			kind,
			target_instance = route.target_instance,
			local_instance,
			"Raft request refused: it is addressed to another instance of this slot"
		);
		return Err(Error::new(
			ErrorKind::NotFound,
			format!(
				"{kind} addressed to instance {} reached instance {local_instance}",
				route.target_instance
			),
		));
	}
	Ok(())
}

impl WendelonRaftInternalServer {
	/// Decodes a request and admits it before any effect: Today by ADR 0103,
	/// `ParentDecisions` by its route.
	fn admitted<Req: serde::de::DeserializeOwned>(
		&self,
		context: &RequestContext,
		kind: &'static str,
		meta: &[u8],
		claimed: impl FnOnce(&Req) -> u32,
	) -> std::io::Result<Req> {
		match self.decision_mode {
			crate::consensus::decision_mode::DecisionMode::Today => {
				let req: Req = wire::decode(meta)?;
				admit_raft_sender(context, kind, claimed(&req))?;
				Ok(req)
			}
			_ => {
				let (route, req): (crate::consensus::raft_network::RaftRoute, Req) =
					wire::decode(meta)?;
				admit_routed(context, kind, &route, claimed(&req), self.local_instance)?;
				Ok(req)
			}
		}
	}
}

#[async_trait]
impl RaftInternalServer for WendelonRaftInternalServer {
	async fn handle_raft_frame(
		&self,
		context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		self.decision_mode.check_raft_frame(frame.header.version)?;
		let msg_type = MsgType(frame.header.msg_type);
		if msg_type == MsgType::INSTALL_SNAPSHOT_REQ
			&& self.retention.refuses(RetentionViolation::SnapshotRequest)
		{
			return Err(Error::new(
				ErrorKind::InvalidData,
				RetentionViolation::SnapshotRequest,
			));
		}
		let (resp_type, body) = match msg_type {
			MsgType::APPEND_ENTRIES_REQ => {
				let req: AppendEntriesRequest<WendelonTypeConfig> = self.admitted(
					&context,
					"AppendEntries",
					&frame.meta,
					|req: &AppendEntriesRequest<WendelonTypeConfig>| req.vote.leader_id.node_id,
				)?;
				// Before the leader's contact is counted and before OpenRaft sees the frame.
				no_later_leadership(&req)?;
				// Admission checked the transport slot, route and claimed sender.
				if let (Some(tracker), Some(sender)) = (&self.tracker, context.remote) {
					tracker.record_receipt(sender);
				}
				let confirmed = req.leader_commit.map(|id| id.index);
				let leader = req.vote.leader_id.node_id;
				let envelope: Result<AppendEntriesResponse<u32>, RaftError<u32>> =
					self.raft.append_entries(req).await;
				if matches!(&envelope, Ok(AppendEntriesResponse::Success)) {
					self.confirm_replacement_replay(confirmed, leader).await;
				}
				(
					MsgType::APPEND_ENTRIES_RESP,
					wire::encode_into(&self.pool, &envelope)?,
				)
			}
			MsgType::CLOCK_OBSERVE_REQ => {
				let (sender, target): (u32, u32) = self.admitted(
					&context,
					"clock observation",
					&frame.meta,
					|p: &(u32, u32)| p.0,
				)?;
				if target != self.local_instance {
					return Err(Error::new(
						ErrorKind::InvalidData,
						"clock probe addressed to another instance",
					));
				}
				let tracker = self
					.tracker
					.as_ref()
					.ok_or_else(|| Error::new(ErrorKind::Unsupported, "clock unavailable"))?;
				(
					MsgType::CLOCK_OBSERVE_RESP,
					wire::encode_into(&self.pool, &(sender, target, tracker.physical_ms()))?,
				)
			}
			MsgType::VOTE_REQ => {
				let req: VoteRequest<u32> =
					self.admitted(&context, "Vote", &frame.meta, |req: &VoteRequest<u32>| {
						req.vote.leader_id.node_id
					})?;
				let envelope: Result<VoteResponse<u32>, RaftError<u32>> = self.raft.vote(req).await;
				(
					MsgType::VOTE_RESP,
					wire::encode_into(&self.pool, &envelope)?,
				)
			}
			MsgType::INSTALL_SNAPSHOT_REQ => {
				let req: InstallSnapshotRequest<WendelonTypeConfig> = self.admitted(
					&context,
					"InstallSnapshot",
					&frame.meta,
					|req: &InstallSnapshotRequest<WendelonTypeConfig>| req.vote.leader_id.node_id,
				)?;
				let envelope: Result<
					InstallSnapshotResponse<u32>,
					RaftError<u32, InstallSnapshotError>,
				> = self.raft.install_snapshot(req).await;
				(
					MsgType::INSTALL_SNAPSHOT_RESP,
					wire::encode_into(&self.pool, &envelope)?,
				)
			}
			_ => {
				return Err(Error::new(
					ErrorKind::InvalidData,
					format!("unexpected Raft internal msg_type=0x{:02x}", msg_type.0),
				));
			}
		};

		let header = FrameHeader {
			magic: HRFT_MAGIC,
			version: self.decision_mode.raft_frame_version(),
			msg_type: resp_type.0,
			flags: 0,
			stream_id: frame.header.stream_id,
			meta_len: body.len() as u32,
			arrow_len: 0,
			trailing_len: 0,
		};

		Ok(Some(HrftFrame {
			header,
			meta: body,
			arrow_payload: None,
			trailing: None,
		}))
	}
}

#[cfg(test)]
mod later_leadership_tests {
	use super::*;
	use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, Vote};

	fn id(term: u64, node: u32, index: u64) -> LogId<u32> {
		LogId::new(CommittedLeaderId::new(term, node), index)
	}

	fn frame(
		vote: Vote<u32>,
		prev: Option<LogId<u32>>,
		entries: &[LogId<u32>],
	) -> AppendEntriesRequest<WendelonTypeConfig> {
		AppendEntriesRequest {
			vote,
			prev_log_id: prev,
			leader_commit: None,
			entries: entries
				.iter()
				.map(|&log_id| Entry {
					log_id,
					payload: EntryPayload::Blank,
				})
				.collect(),
		}
	}

	#[test]
	fn a_leaders_own_and_earlier_entries_pass() {
		let vote = Vote::new_committed(4, 2);
		for request in [
			frame(vote, None, &[]),
			frame(vote, Some(id(2, 2, 127)), &[]),
			frame(vote, Some(id(2, 2, 127)), &[id(2, 2, 128), id(4, 2, 129)]),
			frame(vote, Some(id(4, 2, 129)), &[id(4, 2, 130)]),
			// The same term, a lower node: earlier as the pair orders them.
			frame(vote, Some(id(4, 1, 7)), &[id(4, 2, 8)]),
		] {
			assert!(no_later_leadership(&request).is_ok(), "{request:?}");
		}
	}

	#[test]
	fn an_entry_or_a_previous_id_of_a_later_leader_is_refused() {
		let vote = Vote::new_committed(4, 2);
		for request in [
			// DC-401's frame: the old tail before, the new leader's entry after.
			frame(vote, Some(id(2, 2, 127)), &[id(5, 1, 128)]),
			frame(vote, Some(id(2, 2, 127)), &[id(2, 2, 128), id(5, 1, 129)]),
			frame(vote, Some(id(5, 1, 127)), &[]),
			frame(vote, Some(id(5, 1, 127)), &[id(5, 1, 128)]),
			// The same term, a higher node.
			frame(vote, Some(id(2, 2, 127)), &[id(4, 3, 128)]),
		] {
			let refused = no_later_leadership(&request).unwrap_err();
			assert_eq!(refused.kind(), ErrorKind::InvalidData, "{request:?}");
		}
	}
}

#[cfg(test)]
mod admission_tests {
	use super::*;
	use crate::network::tls::ActorIdentity;

	fn node(id: u32) -> NodeId {
		NodeId { id, _reserved: 0 }
	}

	/// The handler's own check, without the router: the context's remote, the actor's
	/// node, its tenant scope and the claimed sender must all agree.
	#[test]
	fn the_handler_admits_only_an_unscoped_node_naming_itself() {
		let context = |remote: Option<u32>, actor: ActorIdentity| RequestContext {
			remote: remote.map(node),
			actor,
		};
		assert!(
			admit_raft_sender(
				&context(Some(2), ActorIdentity::data_node(node(2))),
				"Vote",
				2
			)
			.is_ok()
		);
		// The claimed sender is another node.
		assert!(
			admit_raft_sender(
				&context(Some(2), ActorIdentity::data_node(node(2))),
				"Vote",
				3
			)
			.is_err()
		);
		// The actor and the remote disagree (the router normally refuses this first).
		assert!(
			admit_raft_sender(
				&context(Some(2), ActorIdentity::data_node(node(3))),
				"Vote",
				3
			)
			.is_err()
		);
		assert!(
			admit_raft_sender(&context(None, ActorIdentity::data_node(node(2))), "Vote", 2)
				.is_err()
		);
		// A tenant-scoped data node naming itself.
		let scoped = ActorIdentity::new(
			ActorRole::DataNode,
			Some(node(2)),
			Some("1".to_owned()),
			vec!["cluster".to_owned()],
			b"scoped".to_vec(),
		)
		.unwrap();
		assert!(admit_raft_sender(&context(Some(2), scoped), "AppendEntries", 2).is_err());
		// Not a data node at all.
		let operator = ActorIdentity::new(
			ActorRole::Operator,
			None,
			None,
			Vec::new(),
			b"operator".to_vec(),
		)
		.unwrap();
		assert!(admit_raft_sender(&context(Some(2), operator), "InstallSnapshot", 2).is_err());
	}
}
