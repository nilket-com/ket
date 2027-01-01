//! DC-399. A new leader must get past a range that all three voters already have.
use super::{SmState, WendelonLogStore};
use crate::consensus::decision_mode::DecisionMode;
use crate::consensus::decisions::{DecisionResult, ParentStatus, tests as fixture};
use crate::consensus::raft_network::{InstanceRouting, RaftRoute, WendelonRaftNetworkFactory};
use crate::consensus::{
	ConsensusTiming, ControlRetention, RetentionGuard, WendelonRaft, WendelonRaftInternalServer,
	WendelonRequest, WendelonResponse, WendelonTypeConfig as Config,
};
use crate::network::core::MAX_SECTION_BYTES;
use crate::network::pool::BufPool;
use crate::network::router::MsgRouterBuilder;
use crate::network::transport::TransportTier;
use crate::simulator::network::{SimulatedTransportNetwork, SimulatedTransportProvider};
use crate::test_support::TestDir;
use openraft::raft::AppendEntriesRequest;
use openraft::storage::{RaftLogReader, RaftLogStorage, RaftLogStorageExt};
use openraft::{Entry, EntryPayload, Vote};
use std::sync::Arc;
use std::time::Duration;

mod candidacy;
#[path = "append_limits/history_tests.rs"]
mod history;
mod late;
mod one_guard;
mod read_bounds;
mod stale;
mod wire;

const MODE: DecisionMode = DecisionMode::ParentDecisions;
const WATCHDOG: Duration = Duration::from_secs(60);
const FOLLOWERS: [usize; 2] = [0, 2];

fn terminal(index: u64) -> WendelonResponse {
	WendelonResponse::Decision(DecisionResult::Terminal {
		reservation: index,
		status: ParentStatus::Noop { dec: index },
	})
}

struct Voter {
	raft: WendelonRaft,
	log: WendelonLogStore,
	_dir: TestDir,
}

struct Ring {
	voters: Vec<Voter>,
	network: Arc<SimulatedTransportNetwork>,
	peers: wire::Peers,
	/// By node, in the order of `voters`: whether it is cut off from node 4.
	cut: Vec<wire::Cut>,
	last: u64,
	next: WendelonRequest,
}

impl Ring {
	async fn start(history: history::History, timing: ConsensusTiming, delay: bool) -> Self {
		Self::start_with(history, timing, delay, None).await
	}

	async fn start_with(
		history: history::History,
		timing: ConsensusTiming,
		delay: bool,
		pause: Option<Arc<stale::Pause>>,
	) -> Self {
		Self::start_as(history, timing, delay, pause, false).await
	}

	/// With `learner`, node 4 runs too: a learner of the membership, with the old leader's
	/// tail up to 127. It is the last of `voters` and has no vote.
	async fn start_as(
		history: history::History,
		timing: ConsensusTiming,
		delay: bool,
		pause: Option<Arc<stale::Pause>>,
		learner: bool,
	) -> Self {
		let network = Arc::new(SimulatedTransportNetwork::default());
		let peers: wire::Peers = Default::default();
		let mut voters = Vec::new();
		let mut cut = Vec::new();
		let tail = history.entries.last().unwrap().log_id;
		let mut config = ControlRetention::Compacting.openraft_config("dc399", timing);
		config.enable_elect = false;
		let (split_term, blank) = if pause.is_some() {
			config.enable_heartbeat = false;
			(3, 257)
		} else {
			(2, tail.index + 1)
		};
		let config = Arc::new(config.validate().unwrap());
		for id in 1..=3 + u32::from(learner) {
			let dir = TestDir::new("dc399");
			let mut log = WendelonLogStore::open_in_mode_for_test(&dir, 128 * 1024 * 1024, MODE)
				.await
				.unwrap();
			let sm = log.recovered_state_machine().await.unwrap();
			// All have the same applied term-1 log from node 1. The prior vote split
			// three ways. No outstanding leader lease or spontaneous election.
			log.blocking_append(history.entries.clone()).await.unwrap();
			log.save_committed(Some(tail)).await.unwrap();
			let paused = pause.as_ref().filter(|_| id == 2);
			if paused.is_some() {
				stale::seed_tail(&mut log, &history, 256).await;
			} else if id == 4 {
				stale::seed_tail(&mut log, &history, 127).await;
			}
			log.save_vote(&Vote::new(split_term, id)).await.unwrap();
			sm.seed_complete_snapshot_state_for_test(history.state.clone())
				.await;
			log.record_appends_for_test();
			let pool = BufPool::new(8, 1 << 20);
			let provider = Arc::new(SimulatedTransportProvider::new(
				fixture::node(id),
				network.clone(),
				pool.clone(),
				TransportTier::QuicIoUring,
			));
			let factory = WendelonRaftNetworkFactory::new(provider, pool.clone())
				.with_decision_mode(MODE)
				.with_instance_routing(InstanceRouting {
					local_instance: id,
					local_slot: id,
					state: sm.clone(),
				});
			cut.push(wire::Cut::default());
			let factory = wire::Factory(factory, peers.clone(), cut[id as usize - 1].clone());
			let raft = if let Some(gate) = paused {
				WendelonRaft::new(
					id,
					config.clone(),
					factory,
					stale::Store(log.clone(), gate.clone()),
					sm,
				)
				.await
			} else {
				WendelonRaft::new(id, config.clone(), factory, log.clone(), sm).await
			}
			.unwrap();
			let server = WendelonRaftInternalServer::new(
				raft.clone(),
				pool,
				RetentionGuard::new(ControlRetention::Compacting),
			)
			.with_decision_mode(MODE);
			let server: Arc<dyn crate::network::router::RaftInternalServer> = if delay {
				let (release, held) = tokio::sync::watch::channel(false);
				let index = id as usize - 1;
				peers[index].lock().unwrap().release = Some(release);
				Arc::new(late::Delay {
					server,
					peers: peers.clone(),
					index,
					held,
				})
			} else {
				Arc::new(server)
			};
			let router = MsgRouterBuilder::default()
				.with_raft_internal(server)
				.build();
			let address = format!("127.0.0.1:{}", 7000 + id);
			network.publish(
				fixture::node(id),
				&address,
				Arc::new(wire::Receiver(router, peers.clone(), id as usize - 1)),
			);
			voters.push(Voter {
				raft,
				log,
				_dir: dir,
			});
		}
		let ring = Self {
			voters,
			network,
			peers,
			cut,
			last: tail.index,
			next: history.next,
		};
		ring.wait(|| {
			ring.voters
				.iter()
				.all(|v| v.raft.metrics().borrow().last_applied == Some(tail))
		})
		.await;
		ring.leader().trigger().elect().await.unwrap();
		ring.wait(|| {
			let metrics = ring.leader().metrics();
			let m = metrics.borrow();
			m.vote == Vote::new_committed(split_term + 1, 2) && m.last_log_index == Some(blank)
		})
		.await;
		ring
	}

	fn leader(&self) -> &WendelonRaft {
		&self.voters[1].raft
	}

	async fn wait(&self, ready: impl Fn() -> bool) {
		let result = tokio::time::timeout(WATCHDOG, async {
			while !ready() {
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		})
		.await;
		assert!(
			result.is_ok(),
			"watchdog, no conclusive result. peers {:?}, leader {:?}",
			self.peers,
			self.leader().metrics().borrow().clone()
		);
	}

	fn committed_blank(&self) -> bool {
		self.leader()
			.metrics()
			.borrow()
			.last_applied
			.is_some_and(|id| id.index > self.last)
	}

	async fn write_and_check(&self) {
		let index = self.last + 2;
		let reply = tokio::time::timeout(WATCHDOG, self.leader().client_write(self.next.clone()))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(reply.log_id.index, index);
		assert_eq!(reply.data, terminal(index));
		self.wait(|| {
			self.voters
				.iter()
				.all(|v| v.raft.metrics().borrow().last_applied == Some(reply.log_id))
		})
		.await;
		for voter in &self.voters {
			let mut log = voter.log.clone();
			let tail = log.try_get_log_entries(index - 1..=index).await.unwrap();
			assert_eq!(tail.len(), 2);
			assert_eq!(tail[0].log_id.index, index - 1);
			assert!(matches!(tail[0].payload, EntryPayload::Blank));
			assert_eq!(tail[1].log_id, reply.log_id);
			assert!(matches!(&tail[1].payload,EntryPayload::Normal(req) if req==&self.next));
		}
	}

	async fn close(self) {
		for id in 1..=self.voters.len() as u32 {
			self.network.unpublish(fixture::node(id));
		}
		for voter in self.voters {
			voter.raft.shutdown().await.unwrap();
		}
	}
}

async fn election_over_300_entries(large: bool) {
	let history = history::build(1023, large);
	let request = AppendEntriesRequest::<Config> {
		vote: Vote::new_committed(3, 2),
		prev_log_id: Some(history.entries[511].log_id),
		entries: history.entries[512..812].to_vec(),
		leader_commit: history.state.last_applied_log_id,
	};
	let route = RaftRoute {
		sender_instance: 2,
		sender_slot: 2,
		target_instance: 1,
	};
	let bytes = postcard::to_stdvec(&(route, request)).unwrap().len();
	assert_eq!(bytes > MAX_SECTION_BYTES as usize, large);
	// Give even a debug encoder room. No delay injection or elapsed-time verdict.
	let ring = Ring::start(
		history,
		ConsensusTiming::from_base_millis(1000).unwrap(),
		false,
	)
	.await;
	ring.wait(|| {
		ring.committed_blank()
			|| FOLLOWERS
				.iter()
				.all(|&i| ring.peers[i].lock().unwrap().refused.len() >= 2)
	})
	.await;
	let committed = ring.committed_blank();
	if committed {
		ring.write_and_check().await;
	}
	for i in FOLLOWERS {
		let peer = ring.peers[i].lock().unwrap();
		let first = peer.ranges.first().unwrap();
		assert_eq!((first.0, first.1), (3, Some(511)));
		if committed {
			assert!(peer.refused.is_empty(), "{peer:?}");
		} else {
			assert!(large);
			assert!(peer.ranges.len() >= 2);
			assert!(peer.ranges.iter().all(|r| *r == (3, Some(511), 811, 300)));
			let expected = format!(
				"HRFT meta section exceeds {MAX_SECTION_BYTES}-byte safety cap (got {bytes})"
			);
			assert!(peer.refused.iter().all(|e| e == &expected), "{peer:?}");
			eprintln!("DC399 node {} {peer:?}", i + 1);
		}
	}
	ring.close().await;
	assert!(
		committed,
		"DC399 both receivers repeatedly rejected 512..=811 ({bytes} bytes), leader 2 could not commit 1024"
	);
}

#[tokio::test]
async fn a_new_leader_commits_over_a_range_larger_than_one_frame() {
	election_over_300_entries(true).await;
}

#[tokio::test]
async fn the_same_election_commits_over_small_records() {
	election_over_300_entries(false).await;
}
