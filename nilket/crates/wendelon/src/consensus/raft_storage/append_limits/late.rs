//! Let each big data RPC reach the real follower before holding its answer.
//! No sleeps to guess when a timeout or a durable append should have happened.
use super::*;
use crate::network::core::HrftFrame;
use crate::network::router::RaftInternalServer;
use crate::network::server::RequestContext;
use crate::schema::MsgType;
use openraft::raft::AppendEntriesResponse;

pub(super) struct Delay {
	pub(super) server: WendelonRaftInternalServer,
	pub(super) peers: wire::Peers,
	pub(super) index: usize,
	pub(super) held: tokio::sync::watch::Receiver<bool>,
}

#[async_trait::async_trait]
impl RaftInternalServer for Delay {
	async fn handle_raft_frame(
		&self,
		context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		let bytes = frame.meta.len();
		let hold = if MsgType(frame.header.msg_type) == MsgType::APPEND_ENTRIES_REQ
			&& !*self.held.borrow()
		{
			let (_, rpc): (RaftRoute, AppendEntriesRequest<Config>) =
				crate::network::wire::decode(&frame.meta)?;
			rpc.entries.len() >= 128
		} else {
			false
		};
		let response = self.server.handle_raft_frame(context, frame).await?;
		if hold {
			let answer: Result<AppendEntriesResponse<u32>, openraft::error::RaftError<u32>> =
				crate::network::wire::decode(&response.as_ref().unwrap().meta)?;
			assert_eq!(answer.unwrap(), AppendEntriesResponse::Success);
			self.peers[self.index]
				.lock()
				.unwrap()
				.held_bytes
				.push(bytes);
			let mut held = self.held.clone();
			let _ = held.wait_for(|open| *open).await;
		}
		Ok(response)
	}
}

fn release(ring: &Ring, i: usize) {
	ring.peers[i]
		.lock()
		.unwrap()
		.release
		.as_ref()
		.unwrap()
		.send_replace(true);
}

async fn exercise(control: bool) {
	let ring = Ring::start(history::build(256, false), ConsensusTiming::default(), true).await;
	ring.wait(|| {
		ring.committed_blank()
			|| FOLLOWERS.iter().all(|&i| {
				let peer = ring.peers[i].lock().unwrap();
				peer.cancelled >= 2 && peer.held_bytes.len() >= 2
			})
	})
	.await;
	let committed = ring.committed_blank();
	if !committed {
		for i in FOLLOWERS {
			let peer = ring.peers[i].lock().unwrap();
			assert!(
				peer.ranges.len() >= 2
					&& peer.ranges.iter().all(|r| *r == (3, Some(127), 257, 130)),
				"{peer:?}"
			);
			eprintln!("DC399 node {} {peer:?}", i + 1);
		}
	}
	// On the baseline only one leg may answer until the leader commits.
	release(&ring, 0);
	ring.wait(|| ring.committed_blank()).await;
	release(&ring, 2);
	ring.wait(|| {
		FOLLOWERS.iter().all(|&i| {
			ring.voters[i]
				.raft
				.metrics()
				.borrow()
				.last_applied
				.is_some_and(|id| id.index == 257)
		})
	})
	.await;
	for i in FOLLOWERS {
		let records = ring.voters[i].log.append_records_for_test();
		let spans: Vec<_> = records
			.iter()
			.map(|r| (r.first_index, r.last_index, r.entries))
			.collect();
		assert_eq!(spans, vec![(257, 257, 1)], "only the new blank is written");
		let peer = ring.peers[i].lock().unwrap();
		if committed {
			assert!(peer.held_bytes.is_empty());
			assert!(peer.ranges.iter().all(|r| r.3 < 128));
			assert_eq!(peer.ranges.first().unwrap().1, Some(127));
			assert_eq!(peer.ranges.last().unwrap().2, 257);
		}
	}
	ring.write_and_check().await;
	ring.close().await;
	assert!(
		control || committed,
		"DC399 repeated late answers prevented commit while both followers had 257"
	);
}

#[tokio::test]
async fn a_new_leader_commits_without_waiting_for_a_large_replay() {
	exercise(false).await;
}

#[tokio::test]
async fn one_answering_leg_is_enough_for_the_blank() {
	exercise(true).await;
}
