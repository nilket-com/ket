//! Observe the range before the real network sends it and the error at
//! the real receiving router. A timeout alone is not the size witness.
use super::*;
use crate::consensus::WendelonRaftNetwork;
use crate::network::core::HrftFrame;
use crate::network::router::MsgRouter;
use crate::network::server::{HrftService, RequestContext};
use crate::network::transport::TransportStream;
use async_trait::async_trait;
use openraft::BasicNode;
use openraft::error::{InstallSnapshotError, RPCError, RaftError};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
	AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse, VoteRequest,
	VoteResponse,
};
use std::io;
use std::sync::Mutex;

#[derive(Default, Debug)]
pub(super) struct Trace {
	pub(super) ranges: Vec<(u64, Option<u64>, u64, usize)>,
	pub(super) refused: Vec<String>,
	pub(super) release: Option<tokio::sync::watch::Sender<bool>>,
	pub(super) held_bytes: Vec<usize>,
	pub(super) cancelled: usize,
	pub(super) higher: Vec<(Vote<u32>, Vote<u32>)>,
	/// Appends with entries that the real network was given and has answered.
	pub(super) answered: usize,
	/// Vote requests that were answered: the vote asked for, and whether it was granted.
	pub(super) votes: Vec<(Vote<u32>, bool)>,
	/// While set, a vote request to this node is lost on its way.
	pub(super) deaf_to_votes: bool,
}

pub(super) type Peers = Arc<[Mutex<Trace>; 4]>;
/// While set, the node that owns the factory does not reach node 4.
pub(super) type Cut = Arc<std::sync::atomic::AtomicBool>;
pub(super) struct Factory(
	pub(super) WendelonRaftNetworkFactory,
	pub(super) Peers,
	pub(super) Cut,
);
pub(super) struct Peer(WendelonRaftNetwork, Peers, usize, Option<Cut>);
impl RaftNetworkFactory<Config> for Factory {
	type Network = Peer;
	async fn new_client(&mut self, target: u32, node: &BasicNode) -> Peer {
		Peer(
			self.0.new_client(target, node).await,
			self.1.clone(),
			target as usize - 1,
			(target == 4).then(|| self.2.clone()),
		)
	}
}

impl RaftNetwork<Config> for Peer {
	async fn append_entries(
		&mut self,
		rpc: AppendEntriesRequest<Config>,
		option: RPCOption,
	) -> Result<AppendEntriesResponse<u32>, RPCError<u32, BasicNode, RaftError<u32>>> {
		if self
			.3
			.as_ref()
			.is_some_and(|cut| cut.load(std::sync::atomic::Ordering::Acquire))
		{
			return Err(RPCError::Network(openraft::error::NetworkError::new(
				&io::Error::other("cut off from node 4"),
			)));
		}
		let with_entries = !rpc.entries.is_empty();
		if let Some(last) = rpc.entries.last() {
			self.1[self.2].lock().unwrap().ranges.push((
				rpc.vote.leader_id.term,
				rpc.prev_log_id.map(|id| id.index),
				last.log_id.index,
				rpc.entries.len(),
			));
		}
		let mut guard = Cancelled((rpc.entries.len() >= 128).then_some(&self.1[self.2]));
		let sent = rpc.vote;
		let answer = self.0.append_entries(rpc, option).await;
		guard.0 = None;
		if with_entries {
			self.1[self.2].lock().unwrap().answered += 1;
		}
		if let Ok(AppendEntriesResponse::HigherVote(observed)) = &answer {
			self.1[self.2]
				.lock()
				.unwrap()
				.higher
				.push((sent, *observed));
		}
		answer
	}
	async fn vote(
		&mut self,
		rpc: VoteRequest<u32>,
		option: RPCOption,
	) -> Result<VoteResponse<u32>, RPCError<u32, BasicNode, RaftError<u32>>> {
		if self.1[self.2].lock().unwrap().deaf_to_votes {
			return Err(RPCError::Network(openraft::error::NetworkError::new(
				&io::Error::other("the vote request is lost"),
			)));
		}
		let asked = rpc.vote;
		let answer = self.0.vote(rpc, option).await;
		if let Ok(answer) = &answer {
			self.1[self.2]
				.lock()
				.unwrap()
				.votes
				.push((asked, answer.vote_granted));
		}
		answer
	}
	async fn install_snapshot(
		&mut self,
		rpc: InstallSnapshotRequest<Config>,
		option: RPCOption,
	) -> Result<
		InstallSnapshotResponse<u32>,
		RPCError<u32, BasicNode, RaftError<u32, InstallSnapshotError>>,
	> {
		self.0.install_snapshot(rpc, option).await
	}
}

pub(super) struct Receiver(pub(super) MsgRouter, pub(super) Peers, pub(super) usize);
#[async_trait]
impl HrftService for Receiver {
	async fn handle_frame(
		&self,
		context: RequestContext,
		frame: HrftFrame,
	) -> io::Result<Option<HrftFrame>> {
		self.0.handle_frame(context, frame).await
	}
	async fn handle_stream(
		&self,
		stream: Box<dyn TransportStream>,
		pool: Arc<BufPool>,
		context: RequestContext,
	) -> io::Result<()> {
		let result = self.0.handle_stream(stream, pool, context).await;
		if let Err(e) = &result
			&& e.kind() == io::ErrorKind::InvalidData
		{
			self.1[self.2].lock().unwrap().refused.push(e.to_string());
		}
		result
	}
}

// Only the enclosing OpenRaft timeout can abandon a call while this
// fixed-term test keeps the replication stream alive.
struct Cancelled<'a>(Option<&'a Mutex<Trace>>);
impl Drop for Cancelled<'_> {
	fn drop(&mut self) {
		if let Some(trace) = self.0 {
			trace.lock().unwrap().cancelled += 1;
		}
	}
}
