#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn snapshot_catch_up_survives_a_change_of_source() {
	super::super::control_only::control_only_catch_up(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn snapshot_catch_up_waits_for_the_purge_before_reopen() {
	super::super::retention_window::installed_with_another_window(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn source_selection_guards_peers_before_order_and_restores_on_cancel() {
	use super::super::{BOUND, NODES, ready, setup_leadership};
	use std::sync::{Arc, Mutex};
	let (cluster, old, _) = ready().await;
	let source = NODES.into_iter().find(|slot| *slot != old).unwrap();
	let peers: Vec<_> = cluster
		.nodes
		.iter()
		.filter(|n| n.local_node.id != source)
		.map(|n| n.local_node.id)
		.collect();
	let changes = Arc::new(Mutex::new(Vec::new()));
	setup_leadership::ELECTION_CHANGES
		.scope(changes.clone(), async {
			let ordered = tokio::sync::Notify::new();
			let mut selecting = Box::pin(super::elect_source_with(&cluster, source, || async {
				let disabled: Vec<_> = peers.iter().map(|id| (*id, false)).collect();
				assert_eq!(
					*changes.lock().unwrap(),
					disabled,
					"DC357_PEER_GUARD: peers must be disabled before the source order"
				);
				ordered.notify_one();
				std::future::pending::<()>().await;
			}));
			tokio::time::timeout(BOUND, async {
				tokio::select! {
					() = &mut selecting => panic!("DC357_ORDER_NOT_REACHED"),
					() = ordered.notified() => {},
				}
			})
			.await
			.unwrap();
			drop(selecting);
			let restored: Vec<_> = peers
				.iter()
				.map(|id| (*id, false))
				.chain(peers.iter().map(|id| (*id, true)))
				.collect();
			assert_eq!(
				*changes.lock().unwrap(),
				restored,
				"DC357_PEER_RESTORE: cancellation must restore every peer"
			);
		})
		.await;
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}

/// Force an append after the catch-up observation, so the first source order
/// encounters a peer with a strictly longer log. Recovery needs a released round.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_source_round_releases_a_peer_with_a_longer_log() {
	use super::super::{BOUND, NODES, node_id, ready, schema_update};
	use crate::consensus::WendelonRequest;
	use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
	let (cluster, old, descriptor) = ready().await;
	let source = NODES.into_iter().find(|slot| *slot != old).unwrap();
	let recording = cluster.node(source).vote_observer.arm();
	let inject = AtomicBool::new(true);
	let rounds = AtomicUsize::new(0);
	let rejected = AtomicBool::new(false);
	let order = super::elect_source_with(&cluster, source, || async {
		rounds.fetch_add(1, Ordering::SeqCst);
		if !inject.swap(false, Ordering::SeqCst) {
			return;
		}
		// A timer election during construction of the premise would invalidate
		// the old leader's write. Restore the source before the actual order.
		struct Restore(crate::consensus::core::WendelonRaft);
		impl Drop for Restore {
			fn drop(&mut self) {
				self.0.runtime_config().elect(true);
			}
		}
		let restore = Restore(cluster.node(source).raft.clone());
		restore.0.runtime_config().elect(false);
		cluster.network.block_route(node_id(old), node_id(source));
		let entry = cluster
			.node(old)
			.raft
			.client_write(WendelonRequest::SchemaUpdate(schema_update(&descriptor)))
			.await
			.unwrap();
		assert!(
			cluster
				.node(source)
				.raft
				.metrics()
				.borrow()
				.last_log_index
				.is_some_and(|last| last < entry.log_id().index),
			"DC357_LONG_LOG_PREMISE"
		);
		drop(restore);
	});
	let heal = async {
		loop {
			let refused = recording.lock().unwrap().attempts.iter().any(|call| {
				call.target == cluster.node(old).raft.metrics().borrow().id
					&& matches!(&call.returned, Some((_, Ok(response))) if !response.vote_granted && response.last_log_id > call.request.last_log_id)
			});
			if refused {
				rejected.store(true, Ordering::SeqCst);
				cluster.network.heal_route(node_id(old), node_id(source));
				return;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	};
	tokio::time::timeout(BOUND, async {
		tokio::join!(order, heal);
	})
	.await
	.expect("DC357_BOUNDED_RECOVERY");
	assert!(rejected.load(Ordering::SeqCst), "DC357_LONG_LOG_REJECTION");
	let rounds = rounds.load(Ordering::SeqCst);
	eprintln!("DC357_LONG_LOG rounds={rounds}");
	assert!(
		rounds >= 2,
		"DC357_ROUND_RELEASE_PREMISE: only {rounds} rounds"
	);
	let elected = cluster.node(source).raft.metrics().borrow().id;
	assert!(
		cluster
			.nodes
			.iter()
			.all(|n| n.raft.metrics().borrow().current_leader == Some(elected)),
		"DC357_SOURCE_AGREEMENT"
	);
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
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
