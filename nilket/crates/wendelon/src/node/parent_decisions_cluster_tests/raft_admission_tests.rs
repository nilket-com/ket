//! ADR 0103 (wendelon), DC-243 step 1: who may offer a Raft request to a node.
//!
//! Each request goes through the node's real published service (router ingress, then the Raft
//! handler) over the in-process simulated transport. The caller identity is the RequestContext
//! the simulated transport hands the service (`SimulatedTransportProvider::with_caller`), NOT a
//! TLS exchange: this tests the admission logic after transport verification, not the TLS
//! layer. Every request carries term 0, which the receiver refuses on the term alone, so no
//! admitted request changes Raft state. The oracle is only whether the request reached the
//! Raft handler (a Raft response frame came back) or was refused before dispatch (the stream
//! ends with no response). The pre-fix RED of the first two cases is recorded in
//! reviews/member-replacement-20261115/DC243-RED-AND-FIX-DESIGN-12.md.

use super::*;
use crate::consensus::raft_network::RaftRoute;
use crate::network::core::{HRFT_MAGIC, read_frame, write_frame};
use crate::network::tls::{ActorIdentity, ActorRole};
use crate::network::transport::TransportProvider;
use crate::schema::{FrameHeader, MsgType};
use openraft::raft::{AppendEntriesRequest, InstallSnapshotRequest, VoteRequest};

const TIER: TransportTier = TransportTier::QuicIoUring;

/// ADR 0104 (wendelon): a ParentDecisions request's body is its route, then the request.
fn routed<T: serde::Serialize>(route: RaftRoute, request: &T) -> Vec<u8> {
	crate::network::wire::encode(&(route, request)).unwrap()
}

/// A route from `slot`'s instance of the same id to `target`'s.
fn route(slot: u32, target: u32) -> RaftRoute {
	RaftRoute {
		sender_instance: slot,
		sender_slot: slot,
		target_instance: target,
	}
}

/// The three Raft request kinds under `route`, each naming `sender` as its candidate or
/// leader, at term 0.
fn requests(route: RaftRoute, sender: u32) -> Vec<(MsgType, Vec<u8>)> {
	let vote = openraft::Vote::new(0, sender);
	let append: AppendEntriesRequest<crate::consensus::WendelonTypeConfig> = AppendEntriesRequest {
		vote,
		prev_log_id: None,
		entries: Vec::new(),
		leader_commit: None,
	};
	let snapshot: InstallSnapshotRequest<crate::consensus::WendelonTypeConfig> =
		InstallSnapshotRequest {
			vote,
			meta: openraft::SnapshotMeta {
				last_log_id: None,
				last_membership: openraft::StoredMembership::default(),
				snapshot_id: "dc243".to_owned(),
			},
			offset: 0,
			data: Vec::new(),
			done: false,
		};
	vec![
		(
			MsgType::CLOCK_OBSERVE_REQ,
			routed(route, &(sender, route.target_instance)),
		),
		(
			MsgType::VOTE_REQ,
			routed(route, &VoteRequest::<u32>::new(vote, None)),
		),
		(MsgType::APPEND_ENTRIES_REQ, routed(route, &append)),
		(MsgType::INSTALL_SNAPSHOT_REQ, routed(route, &snapshot)),
	]
}

/// One Raft request from `local` presenting `caller`, to `target`: the response's msg_type,
/// or None when the stream ended without one (refused before dispatch).
async fn offer(
	cluster: &Cluster,
	local: u32,
	caller: Option<ActorIdentity>,
	target: u32,
	msg_type: MsgType,
	meta: &[u8],
) -> Option<u8> {
	let mut provider = SimulatedTransportProvider::new(
		crate::schema::NodeId {
			id: local,
			_reserved: 0,
		},
		cluster.network.clone(),
		crate::network::pool::BufPool::new(64, 1024 * 1024),
		TIER,
	);
	if let Some(caller) = caller {
		provider = provider.with_caller(caller);
	}
	let pool = crate::network::pool::BufPool::new(64, 1024 * 1024);
	let connection = provider
		.connect(
			crate::schema::NodeId {
				id: target,
				_reserved: 0,
			},
			&address(target),
		)
		.await
		.unwrap();
	let mut stream = connection.open_bi().await.unwrap();
	let header = FrameHeader {
		magic: HRFT_MAGIC,
		version: crate::consensus::decision_mode::DecisionMode::ParentDecisions
			.raft_frame_version(),
		msg_type: msg_type.0,
		flags: 0,
		stream_id: 1,
		meta_len: meta.len() as u32,
		arrow_len: 0,
		trailing_len: 0,
	};
	write_frame(&mut *stream, &header, meta, None, None)
		.await
		.unwrap();
	stream.finish().await.unwrap();
	match tokio::time::timeout(
		std::time::Duration::from_secs(10),
		read_frame(&mut *stream, &pool),
	)
	.await
	{
		Ok(Ok(frame)) => Some(frame.header.msg_type),
		Ok(Err(_)) => None,
		Err(_) => panic!("no answer and no close within 10 s"),
	}
}

fn storage_actor(node: u32) -> ActorIdentity {
	ActorIdentity::new(
		ActorRole::DataNode,
		Some(crate::schema::NodeId {
			id: node,
			_reserved: 0,
		}),
		Some("1".to_owned()),
		vec!["cluster".to_owned()],
		b"dc243-storage".to_vec(),
	)
	.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn only_a_cluster_node_naming_itself_reaches_the_raft_handler() {
	let (cluster, leader, _descriptor) = ready().await;
	let target = *NODES.iter().find(|id| **id != leader).unwrap();
	let other = *NODES.iter().find(|id| **id != target).unwrap();
	let liar = *NODES
		.iter()
		.find(|id| **id != target && **id != other)
		.unwrap();
	let mut admitted = Vec::new();
	for (msg_type, meta) in requests(route(other, target), other) {
		// A tenant-scoped storage identity naming a member as the sender.
		let answer = offer(
			&cluster,
			99,
			Some(storage_actor(99)),
			target,
			msg_type,
			&meta,
		)
		.await;
		eprintln!("DC243 storage-99-as-{other} {msg_type:?} -> {answer:?}");
		if answer.is_some() {
			admitted.push(format!("tenant storage 99 naming {other}: {msg_type:?}"));
		}
		// A tenant-scoped identity whose authenticated id IS the claimed sender: only the
		// tenant rule refuses it.
		let answer = offer(
			&cluster,
			other,
			Some(storage_actor(other)),
			target,
			msg_type,
			&meta,
		)
		.await;
		eprintln!("DC243 storage-{other}-as-itself {msg_type:?} -> {answer:?}");
		if answer.is_some() {
			admitted.push(format!("tenant-scoped {other} naming itself: {msg_type:?}"));
		}
		// A genuine cluster node naming ANOTHER node as the sender.
		let answer = offer(&cluster, liar, None, target, msg_type, &meta).await;
		eprintln!("DC243 node-{liar}-as-{other} {msg_type:?} -> {answer:?}");
		if answer.is_some() {
			admitted.push(format!("node {liar} naming node {other}: {msg_type:?}"));
		}
	}
	// Control: a cluster node naming itself reaches the handler (a protocol refusal of
	// term 0 is an answer, not an authorization failure).
	for (msg_type, meta) in requests(route(other, target), other) {
		let answer = offer(&cluster, other, None, target, msg_type, &meta).await;
		eprintln!("DC243 node-{other}-as-itself {msg_type:?} -> {answer:?}");
		assert!(
			answer.is_some(),
			"control: node {other} naming itself got no Raft answer for {msg_type:?}"
		);
	}
	assert!(
		admitted.is_empty(),
		"admitted before dispatch: {admitted:#?}"
	);
}

/// Only an admitted AppendEntries refreshes its authenticated sender. Its marker's
/// originator is never evidence that the originator is alive.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refused_append_entries_leaves_no_hlc_trace() {
	let (cluster, leader, _descriptor) = ready().await;
	let target = *NODES.iter().find(|id| **id != leader).unwrap();
	// A distinct authenticated sender isolates the receipt from periodic heartbeats.
	let other = 76;
	let liar = *NODES
		.iter()
		.find(|id| **id != target && **id != other)
		.unwrap();
	// A peer id no node uses, so only this entry could record it.
	const MARKED: u32 = 77;
	let mut marker: crate::schema::FinalizationMarker = bytemuck::Zeroable::zeroed();
	marker.commit_hlc = HybridTimestamp {
		physical_ms: 4242,
		logical: 0,
		node_id: MARKED,
	};
	let entry = openraft::Entry::<crate::consensus::WendelonTypeConfig> {
		log_id: openraft::LogId::new(openraft::CommittedLeaderId::new(0, other), 1),
		payload: openraft::EntryPayload::Normal(crate::consensus::WendelonRequest::Finalize(
			crate::consensus::TenantFinalization {
				marker,
				tenant_id: TenantId::ZERO,
				key_identity: bytemuck::Zeroable::zeroed(),
				charged_bytes: 0,
				record_count: 1,
			},
		)),
	};
	let append: AppendEntriesRequest<crate::consensus::WendelonTypeConfig> = AppendEntriesRequest {
		vote: openraft::Vote::new(0, other),
		prev_log_id: None,
		entries: vec![entry],
		leader_commit: None,
	};
	let meta = routed(route(other, target), &append);
	let marked = crate::schema::NodeId {
		id: MARKED,
		_reserved: 0,
	};
	let tracker = cluster.node(target).tracker.clone();
	let sender = crate::schema::NodeId {
		id: other,
		_reserved: 0,
	};
	assert!(tracker.last_seen(sender).is_none());
	assert!(tracker.last_seen(marked).is_none());
	let refused = offer(
		&cluster,
		liar,
		None,
		target,
		MsgType::APPEND_ENTRIES_REQ,
		&meta,
	)
	.await;
	assert_eq!(refused, None, "node {liar} naming {other} is refused");
	assert!(
		tracker.last_seen(marked).is_none(),
		"the refused request was harvested"
	);
	assert!(tracker.last_seen(sender).is_none());
	let admitted = offer(
		&cluster,
		other,
		None,
		target,
		MsgType::APPEND_ENTRIES_REQ,
		&meta,
	)
	.await;
	assert!(admitted.is_some(), "node {other} naming itself is answered");
	assert!(tracker.last_seen(marked).is_none());
	assert!(tracker.last_seen(sender).is_some());
}

/// ADR 0104 (wendelon): a request is applied only by the instance it is addressed to, from
/// the authenticated slot whose instance its vote names; membership is not consulted, so a
/// sender this receiver has never heard of is still answered. A refusal ends the stream
/// promptly, with no response frame.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_request_reaches_only_its_target_instance_from_the_instance_its_vote_names() {
	use crate::consensus::decisions::instances::ALLOCATED_BASE;
	let (cluster, leader, _descriptor) = ready().await;
	let target = *NODES.iter().find(|id| **id != leader).unwrap();
	let other = *NODES.iter().find(|id| **id != target).unwrap();
	let cases: [(&str, RaftRoute, u32, bool); 4] = [
		(
			"addressed to another instance of the target's slot",
			RaftRoute {
				target_instance: ALLOCATED_BASE,
				..route(other, target)
			},
			other,
			false,
		),
		(
			"its route names another instance than its vote",
			RaftRoute {
				sender_instance: ALLOCATED_BASE,
				..route(other, target)
			},
			other,
			false,
		),
		(
			"an instance this receiver never heard of, from its authenticated slot",
			RaftRoute {
				sender_instance: ALLOCATED_BASE,
				..route(other, target)
			},
			ALLOCATED_BASE,
			true,
		),
		("the control: as itself", route(other, target), other, true),
	];
	for (what, route, vote, answered) in cases {
		for (msg_type, meta) in requests(route, vote) {
			let started = std::time::Instant::now();
			let answer = offer(&cluster, other, None, target, msg_type, &meta).await;
			assert_eq!(
				answer.is_some(),
				answered,
				"{what}: {msg_type:?} -> {answer:?}"
			);
			assert!(
				started.elapsed() < std::time::Duration::from_secs(1),
				"{what}: {msg_type:?} took {:?}",
				started.elapsed()
			);
		}
	}
}

/// An admitted replacement leader replays the former leader's event and its own.
/// Use a tracker isolated from background heartbeats, and the production handler and judge.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replayed_finalize_cannot_supply_two_clock_peers() {
	use crate::consensus::monitor::{FakeClock, NodeTracker, RecordingAbort, check_drift_once};
	use crate::consensus::raft_server::WendelonRaftInternalServer;
	use crate::consensus::retention::{ControlRetention, RetentionGuard};
	use crate::network::router::RaftInternalServer;
	use crate::network::server::RequestContext;

	let (cluster, _, _) = ready().await;
	let node = cluster.node(NODES[2]);
	let id = |id| crate::schema::NodeId { id, _reserved: 0 };
	let sender = id(NODES[1]);
	let former = id(NODES[0]);
	let clock = Arc::new(FakeClock::new(1_000));
	let tracker = Arc::new(NodeTracker::new(node.local_node, clock.clone()));
	tracker.record(former, 1_000);
	clock.set(10_000);
	let server = WendelonRaftInternalServer::new(
		node.raft.clone(),
		node.pool.clone(),
		RetentionGuard::new(ControlRetention::Compacting),
	)
	.with_tracker(tracker.clone());

	for (peer, stamp, index) in [(former, 8462, 32), (sender, 9834, 182)] {
		let mut marker: crate::schema::FinalizationMarker = bytemuck::Zeroable::zeroed();
		marker.commit_hlc = HybridTimestamp {
			physical_ms: stamp,
			logical: 0,
			node_id: peer.id,
		};
		let entry = openraft::Entry::<crate::consensus::WendelonTypeConfig> {
			log_id: openraft::LogId::new(openraft::CommittedLeaderId::new(0, peer.id), index),
			payload: openraft::EntryPayload::Normal(crate::consensus::WendelonRequest::Finalize(
				crate::consensus::TenantFinalization {
					marker,
					tenant_id: TenantId::ZERO,
					key_identity: bytemuck::Zeroable::zeroed(),
					charged_bytes: 0,
					record_count: 0,
				},
			)),
		};
		let req: AppendEntriesRequest<crate::consensus::WendelonTypeConfig> =
			AppendEntriesRequest {
				vote: openraft::Vote::new(0, sender.id),
				prev_log_id: None,
				entries: vec![entry],
				leader_commit: None,
			};
		let body = crate::network::wire::encode_into(&node.pool, &req).unwrap();
		let frame = crate::network::core::HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: crate::consensus::decision_mode::DecisionMode::Today.raft_frame_version(),
				msg_type: MsgType::APPEND_ENTRIES_REQ.0,
				flags: 0,
				stream_id: 1,
				meta_len: body.len() as u32,
				arrow_len: 0,
				trailing_len: 0,
			},
			meta: body,
			arrow_payload: None,
			trailing: None,
		};
		let context = RequestContext {
			remote: Some(sender),
			actor: ActorIdentity::data_node(sender),
		};
		assert!(
			server
				.handle_raft_frame(context, frame)
				.await
				.unwrap()
				.is_some()
		);
	}
	let abort = RecordingAbort::new();
	let outcome = check_drift_once(&tracker, &*clock, &abort, 500);
	assert_eq!(
		outcome,
		crate::consensus::monitor::DriftCheck::InsufficientSamples
	);
	assert_eq!(tracker.last_seen(former).unwrap().local_receipt_ms, 1_000);
	assert!(
		tracker
			.stale_peers(Duration::from_secs(5), 10_000)
			.contains(&former)
	);
	assert_eq!(tracker.last_seen(sender).unwrap().local_receipt_ms, 10_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_leader_and_followers_observe_clock_bounds_and_real_skew() {
	use crate::consensus::monitor::{RecordingAbort, check_drift_once};
	use crate::node::test_time::TestTime;
	let times: std::collections::BTreeMap<_, _> =
		NODES.into_iter().map(|id| (id, TestTime::new())).collect();
	let (cluster, leader, _) = ready_with(Cluster::start_with(|id, cfg| {
		cfg.test_time = Some(times[&id].clone());
		// Observe the live sampler and exercise its abort with a recording handle below.
		cfg.drift_max_offset_ms = u64::MAX;
		None
	}))
	.await;
	let follower = *NODES.iter().find(|id| **id != leader).unwrap();
	for id in NODES {
		let node = cluster.node(id);
		tokio::time::timeout(BOUND, async {
			while node
				.tracker
				.median_cluster_ms(node.clock.now_ms())
				.is_none()
			{
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("two distinct bounded peer observations in every role");
	}
	// Phase one: the leader is fast. Phase two: the leader and the third
	// voter agree, leaving the follower slow. Each phase has one outlier.
	let third = *NODES
		.iter()
		.find(|id| **id != leader && **id != follower)
		.unwrap();
	for (advance, outlier, local_ahead) in [(leader, leader, true), (third, follower, false)] {
		times[&advance].clock.advance(4_000);
		let after = std::time::Instant::now();
		for id in NODES {
			let node = cluster.node(id);
			let abort = RecordingAbort::new();
			tokio::time::timeout(BOUND, async {
				loop {
					let fresh = {
						let observations = node.tracker.observations.lock().unwrap();
						observations.len() == 2 && observations.values().all(|s| s.started >= after)
					};
					if fresh {
						let now = node.clock.now_ms();
						if let Some(median) = node.tracker.median_cluster_ms(now) {
							if id == outlier {
								assert_eq!(median < now, local_ahead);
								let result =
									std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
										check_drift_once(&node.tracker, &*node.clock, &abort, 500)
									}));
								if result.is_err() {
									break;
								}
							} else {
								assert!(median.abs_diff(now) <= 500);
								if let crate::consensus::monitor::DriftCheck::Within { .. } =
									check_drift_once(&node.tracker, &*node.clock, &abort, 500)
								{
									break;
								}
							}
						}
					}
					tokio::time::sleep(Duration::from_millis(10)).await;
				}
			})
			.await
			.expect("fresh post-step round on every voter");
			let reasons = abort.reasons();
			if id == outlier {
				assert_eq!(reasons.len(), 1);
				assert!(reasons[0].starts_with("clock drift "));
			} else {
				assert!(reasons.is_empty());
			}
		}
	}
}
