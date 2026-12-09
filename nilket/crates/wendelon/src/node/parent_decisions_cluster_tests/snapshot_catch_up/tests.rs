#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn snapshot_catch_up_survives_a_change_of_source() {
	super::super::control_only::control_only_catch_up(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn snapshot_catch_up_waits_for_the_purge_before_reopen() {
	super::super::retention_window::installed_with_another_window(true).await;
}

/// Keep a real candidate in a known term without holding a live vote RPC.
/// The only surviving peer is isolated and automatic elections are disabled.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_source_poll_preserves_the_candidate_then_raft_recovers_after_heal() {
	use super::super::{BOUND, NODES, node_id, ready, setup_leadership};
	let (mut cluster, old, _) = ready().await;
	cluster.stop(old, false).await;
	tokio::time::timeout(BOUND, async {
		let _restore = setup_leadership::guard_members(&cluster, None)
			.await
			.unwrap();
		let mut survivors: Vec<_> = NODES.into_iter().filter(|slot| *slot != old).collect();
		survivors.sort_by_key(|slot| cluster.node(*slot).raft.metrics().borrow().last_log_index);
		let (peer, source) = (survivors[0], survivors[1]);
		let candidate = cluster.node(source);
		let peer_id = cluster.node(peer).raft.metrics().borrow().id;
		let recording = candidate.vote_observer.arm();
		cluster
			.network
			.block_bidirectional(node_id(source), node_id(peer));
		let state = || {
			candidate
				.raft
				.with_raft_state(|st| (st.server_state, *st.vote_ref()))
		};
		let (_, prior) = state().await.unwrap();
		candidate.raft.trigger().elect().await.unwrap();
		let (role, campaign) = state().await.unwrap();
		assert_eq!(role, openraft::ServerState::Candidate);
		assert_eq!(
			campaign.leader_id.node_id,
			candidate.raft.metrics().borrow().id
		);
		assert!(campaign.leader_id.term > prior.leader_id.term);
		loop {
			if recording.lock().unwrap().attempts.iter().any(|call| {
				call.target == peer_id
					&& call.request.vote == campaign
					&& matches!(&call.returned, Some((_, Err(_))))
			}) {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
		assert_eq!(state().await.unwrap(), (role, campaign));
		let mut last_nudge = None;
		super::poll_source(&candidate.raft, &mut last_nudge).await;
		let (after, polled) = state().await.unwrap();
		assert_eq!(after, role);
		assert_eq!(polled.leader_id.node_id, campaign.leader_id.node_id);
		if polled.leader_id.term > campaign.leader_id.term {
			panic!(
				"fixture poll superseded the isolated campaign: before {}, after {}",
				campaign.leader_id.term, polled.leader_id.term
			);
		}
		assert_eq!(polled, campaign);

		cluster
			.network
			.heal_bidirectional(node_id(source), node_id(peer));
		candidate.raft.runtime_config().elect(true);
		// No further fixture poll or trigger. Only the source can campaign.
		let mut local = candidate.raft.metrics();
		let won = local
			.wait_for(|m| {
				m.state == openraft::ServerState::Leader
					&& m.vote.committed
					&& m.vote.leader_id.node_id == campaign.leader_id.node_id
					&& m.current_term > campaign.leader_id.term
			})
			.await
			.unwrap()
			.vote;
		cluster
			.node(peer)
			.raft
			.metrics()
			.wait_for(|m| m.current_leader == Some(campaign.leader_id.node_id) && m.vote == won)
			.await
			.unwrap();
		eprintln!(
			"source poll preserved term {}; source recovered in term {}",
			campaign.leader_id.term, won.leader_id.term
		);
	})
	.await
	.expect("isolated campaign or source recovery did not complete");
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}
