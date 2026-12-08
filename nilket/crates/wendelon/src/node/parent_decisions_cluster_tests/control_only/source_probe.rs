use super::*;
use crate::consensus::WendelonTypeConfig;
use crate::consensus::raft_network::RaftRoute;
use crate::network::{core::HrftFrame, router::RaftInternalServer, server::RequestContext, wire};
use crate::schema::MsgType;
use openraft::LogId;
use openraft::error::{InstallSnapshotError, RaftError};
use openraft::raft::{
	AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
};
use openraft::storage::{RaftLogReader, RaftLogStorage, RaftStateMachine};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

pub(super) struct Probe {
	pub source: u32,
	pub term: u64,
	pub marker: LogId<u32>,
	active: AtomicBool,
	successes: Mutex<(bool, bool)>,
}

impl Probe {
	pub fn new(source: u32, term: u64, marker: LogId<u32>) -> Self {
		Self {
			source,
			term,
			marker,
			active: AtomicBool::new(true),
			successes: Mutex::default(),
		}
	}

	pub fn disarm(&self) {
		self.active.store(false, Ordering::Release);
	}

	pub async fn check_floor(
		&self,
		store: &mut WendelonLogStore,
		sm: &mut WendelonStateMachine,
		cluster: &Cluster,
		slot: u32,
		replay: bool,
	) {
		let last = store.get_log_state().await.unwrap().last_log_id.unwrap();
		let snapshot = sm
			.get_current_snapshot()
			.await
			.unwrap()
			.and_then(|s| s.meta.last_log_id);
		eprintln!(
			"source control floor: last={last:?} snapshot={snapshot:?} marker={:?}",
			self.marker
		);
		assert!(
			last.index < self.marker.index && snapshot.is_none_or(|s| s.index < self.marker.index),
			"control setup: receiver already covers marker"
		);
		if replay {
			let mut source = cluster.node(slot).log_store.clone();
			let entries = source
				.try_get_log_entries(last.index..=self.marker.index)
				.await
				.unwrap();
			assert_eq!(
				entries.first().map(|e| e.log_id),
				Some(last),
				"control setup: source lacks matching boundary"
			);
			assert_eq!(
				entries.last().map(|e| e.log_id),
				Some(self.marker),
				"control setup: source lacks marker"
			);
			assert!(
				entries
					.windows(2)
					.all(|p| p[0].log_id.index + 1 == p[1].log_id.index),
				"control setup: gap in source suffix"
			);
		}
	}

	pub async fn judge(&self, cluster: &Cluster, member: &ControlOnly, at: u64) {
		tokio::time::timeout(BOUND, async {
			loop {
				for node in &cluster.nodes {
					let metrics = node.raft.metrics().borrow().clone();
					assert_eq!(
						(metrics.current_leader, metrics.current_term),
						(Some(self.source), self.term),
						"control setup: leadership changed"
					);
				}
				let (append, install) = *self.successes.lock().unwrap();
				let snapshot = member.raft.metrics().borrow().snapshot;
				if install && snapshot.is_some_and(|s| s.index >= at) {
					eprintln!(
						"source control: installed through {at} from {} term {}",
						self.source, self.term
					);
					return;
				}
				if append && snapshot.is_none_or(|s| s.index < at) {
					panic!(
						"source control: chosen source replayed the marker without a covering snapshot"
					);
				}
				tokio::time::sleep(TICK).await;
			}
		})
		.await
		.expect("control setup: no attributed catch-up through marker");
	}
}

pub(super) struct ObservedServer {
	pub inner: Arc<WendelonRaftInternalServer>,
	pub probe: Arc<Probe>,
}

#[async_trait::async_trait]
impl RaftInternalServer for ObservedServer {
	async fn handle_raft_frame(
		&self,
		context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		if !self.probe.active.load(Ordering::Acquire) {
			return self.inner.handle_raft_frame(context, frame).await;
		}
		let kind = MsgType(frame.header.msg_type);
		let (vote, marker) = if kind == MsgType::APPEND_ENTRIES_REQ {
			let (_, req): (RaftRoute, AppendEntriesRequest<WendelonTypeConfig>) =
				wire::decode(&frame.meta)?;
			(
				req.vote,
				req.entries.iter().any(|e| e.log_id == self.probe.marker),
			)
		} else if kind == MsgType::INSTALL_SNAPSHOT_REQ {
			let (_, req): (RaftRoute, InstallSnapshotRequest<WendelonTypeConfig>) =
				wire::decode(&frame.meta)?;
			(
				req.vote,
				req.done
					&& req
						.meta
						.last_log_id
						.is_some_and(|s| s.index >= self.probe.marker.index),
			)
		} else {
			return self.inner.handle_raft_frame(context, frame).await;
		};
		if (vote.leader_id.node_id, vote.leader_id.term) != (self.probe.source, self.probe.term) {
			return Err(std::io::Error::other(
				"source control: replication outside pinned leader/term",
			));
		}
		let reply = self.inner.handle_raft_frame(context, frame).await?;
		if marker && let Some(response) = &reply {
			if kind == MsgType::APPEND_ENTRIES_REQ {
				let result: Result<AppendEntriesResponse<u32>, RaftError<u32>> =
					wire::decode(&response.meta)?;
				if matches!(result, Ok(AppendEntriesResponse::Success)) {
					self.probe.successes.lock().unwrap().0 = true;
					eprintln!("source control: accepted marker AppendEntries {vote:?}");
				}
			} else {
				let result: Result<
					InstallSnapshotResponse<u32>,
					RaftError<u32, InstallSnapshotError>,
				> = wire::decode(&response.meta)?;
				if result.is_ok_and(|r| r.vote == vote) {
					self.probe.successes.lock().unwrap().1 = true;
					eprintln!("source control: accepted final InstallSnapshot {vote:?}");
				}
			}
		}
		Ok(reply)
	}
}
