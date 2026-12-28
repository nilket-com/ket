//! D6's typed late deliveries: inspect the original copy before any repairing read.
use super::*;
use crate::network::data_server::child_writes::{ChildRole, ChildWriteResponse};

fn fence_client(
	cluster: &Cluster,
	leader: u32,
	data_nodes: &[u32],
) -> Arc<crate::client::WendelonClient> {
	use crate::client::{
		ClusterPeerWire, ClusterStatusWire, StaticTopologySource, WendelonClient,
		WendelonClientConfig,
	};
	use crate::network::transport::{
		NodeRole, NodeRoleSet, TransportProvider, TransportTier, TransportTierSet,
	};
	let tier = TransportTier::QuicIoUring;
	let status = ClusterStatusWire {
		epoch: cluster.node(leader).ring.current_epoch(),
		leader: Some(leader),
		replication_factor: NODES.len() as u32,
		peers: NODES
			.into_iter()
			.map(|node_id| {
				let mut roles = NodeRoleSet::empty().with(NodeRole::Control);
				if data_nodes.contains(&node_id) {
					roles = roles.with(NodeRole::Data);
				}
				ClusterPeerWire {
					node_id,
					address: address(node_id),
					tier_bits: TransportTierSet::empty().with(tier).as_u8(),
					role_bits: roles.as_u8(),
					capability_bits: 0,
				}
			})
			.collect(),
	};
	let caller = crate::schema::NodeId {
		id: 99,
		_reserved: 0,
	};
	let provider: Arc<dyn TransportProvider> = Arc::new(
		SimulatedTransportProvider::new(
			caller,
			cluster.network.clone(),
			crate::network::pool::BufPool::new(64, 1024 * 1024),
			tier,
		)
		.with_caller(crate::network::tls::ActorIdentity::data_node(caller)),
	);
	WendelonClient::new(WendelonClientConfig {
		local_tiers: TransportTierSet::empty().with(tier),
		providers: [(tier, provider)].into(),
		bootstrap: status.clone(),
		topology: Arc::new(StaticTopologySource::new(status)),
		pool_max_retained: 64,
		pool_max_cap_bytes: 1024 * 1024,
	})
}

fn fence_streams(cluster: &Cluster, after: usize) -> Vec<u32> {
	cluster
		.network
		.events()
		.into_iter()
		.skip(after)
		.filter_map(|event| {
			(event.source.is_some_and(|node| node.id == 99)
				&& event.kind == crate::simulator::network::SimulatedTransportEventKind::OpenBi)
				.then(|| event.target.unwrap().id)
		})
		.collect()
}

pub(super) fn holds(cluster: &Cluster, holder: u32) -> (u32, HeldChild, HeldChild) {
	let mut peers = NODES.into_iter().filter(|node| *node != holder);
	let peer = peers.next().unwrap();
	(
		peer,
		hold_child(cluster, peer, holder, ChildRole::Replica),
		hold_child(cluster, peers.next().unwrap(), holder, ChildRole::Replica),
	)
}

pub(super) async fn arrived(hold: &HeldChild) {
	tokio::time::timeout(BOUND, hold.reached.notified())
		.await
		.unwrap();
}

pub(super) async fn finish_late(
	cluster: &Cluster,
	holder: u32,
	peer: u32,
	hold: &mut HeldChild,
	tombstone: bool,
) {
	let child = hold.meta().unwrap();
	assert!(cluster.node(holder).data_server.sending_to_for_test(peer));
	until_replica_accepted(cluster, peer, child.rsv).await;
	let store = cluster.node(peer);
	let index = store.slab.persistent_index().unwrap();
	assert!(
		index
			.parent_intent(child.rsv, child.ordinal)
			.await
			.unwrap()
			.is_none()
	);
	crate::network::data_server::repair::arm_served_fetch(child.claim_digest, child.ordinal);
	hold.release.notify_one();
	let reply = tokio::time::timeout(BOUND, &mut hold.reply)
		.await
		.unwrap()
		.unwrap();
	assert_eq!(reply, ChildWriteResponse::Acked(Vec::new()));
	let intent = index
		.parent_intent(child.rsv, child.ordinal)
		.await
		.unwrap()
		.unwrap();
	assert_eq!(
		intent.state,
		crate::storage::index::parent_intents::ParentIntentState::Complete
	);
	assert_eq!(
		index
			.owned_version_copies(TenantId::ZERO, intent.manifest.clone())
			.await
			.unwrap(),
		vec![1; intent.manifest.len()]
	);
	for version in intent.manifest {
		let copies = store
			.slab
			.version_locations(
				TenantId::ZERO,
				crate::schema::Identity::new(version.key_identity),
				version.hlc,
			)
			.unwrap();
		assert_eq!(
			copies.len(),
			1,
			"one original physical version before any read"
		);
		assert_eq!(copies[0].is_tombstone, tombstone);
	}
	assert!(
		crate::network::data_server::repair::take_served_fetch(child.claim_digest, child.ordinal)
			.is_empty()
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dc380_late_kv_replica_uses_the_original_payload_after_acceptance() {
	let (cluster, leader, _) = ready().await;
	let (meta, payload) = kv_write_meta(b"dc380-late-kv", b"original");
	let (_, holder) = cluster
		.node(leader)
		.data_server
		.kv_primary_for_test(TenantId::ZERO, b"dc380-late-kv")
		.await;
	let (peer, mut slow, fast) = holds(&cluster, holder);
	let server = cluster.node(holder).data_server.clone();
	let writing = tokio::spawn(async move { server.kv_write_for_test(meta, payload).await });
	arrived(&slow).await;
	drop(fast);
	let answer = tokio::time::timeout(std::time::Duration::from_secs(4), writing)
		.await
		.unwrap()
		.unwrap();
	assert_eq!(answer.status, WriteStatus::OK);
	assert_eq!(
		answer.mutation_commit_knowledge(),
		MutationCommitKnowledge::COMMITTED
	);
	finish_late(&cluster, holder, peer, &mut slow, false).await;
	drop(slow);
	kv_expect_everywhere(
		&cluster,
		b"dc380-late-kv",
		Some(b"original"),
		"late original KV copy",
	)
	.await;
	for node in cluster.nodes {
		node.shutdown().await.unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dc380_late_delete_replica_persists_one_typed_tombstone() {
	let (cluster, leader, descriptor) = ready().await;
	let id = 380;
	let batch = named_rows(&descriptor, &[(id, "before delete")]);
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			batch,
		)
		.await,
		"delete premise",
	);
	for node in &cluster.nodes {
		tokio::time::timeout(BOUND, node.data_server.finish_surplus_for_test())
			.await
			.unwrap();
	}
	let row = multi_row_delete::identity_of(&cluster, leader, &descriptor, id);
	let position =
		crate::consensus::decisions::delete_row_position(TenantId::ZERO, &descriptor, row).unwrap();
	let holder = cluster
		.node(leader)
		.state_machine
		.read_state(|state| {
			state
				.decisions
				.as_ref()
				.unwrap()
				.lineages()
				.range(..=position)
				.next_back()
				.unwrap()
				.1
				.holder
				.id
		})
		.await;
	let (peer, mut slow, fast) = holds(&cluster, holder);
	let server = cluster.node(holder).data_server.clone();
	let meta = delete_meta(&descriptor);
	let writing = tokio::spawn(async move { server.table_delete_for_test(meta, vec![row]).await });
	arrived(&slow).await;
	drop(fast);
	let answer = tokio::time::timeout(std::time::Duration::from_secs(4), writing)
		.await
		.unwrap()
		.unwrap();
	multi_row_delete::assert_delete_committed(&answer, "first DELETE while one replica held");
	assert_eq!(counts(&answer), [1, 0, 0]);
	finish_late(&cluster, holder, peer, &mut slow, true).await;
	drop(slow);
	assert_reads(
		"after the original late tombstone",
		reads_everywhere(&cluster, &descriptor).await,
		&Expected::new(),
	);
	for node in cluster.nodes {
		node.shutdown().await.unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dc380_missing_proof_after_a_majority_return_keeps_the_original_identity() {
	use crate::consensus::decisions::{RefusalCause, conflicts::ReadCut};
	use crate::network::data_server::{
		child_writes::PauseStage,
		proof::{proof_fault, proof_round_counts},
	};
	let (cluster, leader, descriptor) = ready().await;
	let (id, holder) = row_off_the_leader(&cluster, leader, &descriptor, 3800).await;
	let server = cluster.node(holder).data_server.clone();
	let cut = ReadCut {
		cluster: bound_cluster(&cluster, leader).await,
		k: server.fence_for_test().await.unwrap(),
		schema_generation: descriptor.schema_generation,
	};
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let key = key_of(&descriptor, &meta);
	let (reached, release) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let (peer, slow, fast) = holds(&cluster, holder);
	let writer = server.clone();
	let batch = named_rows(&descriptor, &[(id, "first")]);
	let writing = tokio::spawn(async move {
		writer
			.conditional_until_for_test(meta, batch, std::time::Instant::now() + BOUND, cut)
			.await
	});
	arrived(&slow).await;
	drop(fast);
	tokio::time::timeout(std::time::Duration::from_secs(4), reached.notified())
		.await
		.unwrap();
	assert!(server.sending_to_for_test(peer));
	let before = record_of(&cluster, key).await.unwrap();
	assert_eq!(before.status, ParentStatus::Reserved);
	let rival_meta = write_meta(&descriptor, 1, uuid_v7());
	assert_committed(
		&write_through(
			&cluster,
			holder,
			rival_meta,
			named_rows(&descriptor, &[(id, "winner")]),
		)
		.await,
		"new version after the first holder return",
	);
	proof_fault(key.client_uuid, 0);
	release.notify_one();
	let answer = tokio::time::timeout(BOUND, writing).await.unwrap().unwrap();
	let (missing, requests) = proof_round_counts(key.client_uuid);
	assert!(
		missing > 0 && requests > 0,
		"the reducer requested a real proof continuation"
	);
	assert_eq!(answer.write.status, WriteStatus::WRITE_REFUSED);
	let after = record_of(&cluster, key).await.unwrap();
	assert_eq!(after.rsv, before.rsv);
	assert!(matches!(
		after.status,
		ParentStatus::Refused {
			cause: RefusalCause::RowChanged,
			..
		}
	));
	drop(slow);
	assert_reads(
		"only the rival is visible",
		reads_everywhere(&cluster, &descriptor).await,
		&[(id, "winner".to_string())].into(),
	);
	for node in cluster.nodes {
		node.shutdown().await.unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dc380_direct_shutdown_joins_the_still_held_surplus_before_clean_close() {
	let (mut cluster, leader, descriptor) = ready().await;
	let (id, holder) = row_off_the_leader(&cluster, leader, &descriptor, 38_100).await;
	let (peer, slow, fast) = holds(&cluster, holder);
	let clone = cluster.node(holder).data_server.clone();
	let sent = tokio::time::Instant::now();
	let writing = spawn_attempt(
		&cluster,
		holder,
		write_meta(&descriptor, 1, uuid_v7()),
		named_rows(&descriptor, &[(id, "held through shutdown")]),
	);
	arrived(&slow).await;
	drop(fast);
	let (reply, _) = tokio::time::timeout_at(sent + std::time::Duration::from_secs(2), writing)
		.await
		.expect("DC380_SHUTDOWN_PREMISE: majority leaves time before the five-second peer deadline")
		.unwrap()
		.unwrap();
	assert_committed(
		&reply,
		"the holder answered while its original surplus is held",
	);
	assert!(clone.sending_to_for_test(peer));
	assert_eq!(clone.surplus_state_for_test(), (false, 1, 1));
	let at = cluster
		.nodes
		.iter()
		.position(|node| node.local_node.id == holder)
		.unwrap();
	let node = cluster.nodes.remove(at);
	cluster.network.unpublish(crate::schema::NodeId {
		id: holder,
		_reserved: 0,
	});
	assert!(
		sent.elapsed() < std::time::Duration::from_secs(2),
		"DC380_SHUTDOWN_PREMISE: at least three seconds of the original peer budget remain"
	);
	// No begin_drain call and no release of slow: shutdown itself must seal and join.
	let closing_at = tokio::time::Instant::now();
	let closed = tokio::time::timeout(std::time::Duration::from_secs(2), node.shutdown()).await;
	eprintln!(
		"DC380_DIRECT_SHUTDOWN elapsed_ns={} returned={} registry={:?} peer_release=false",
		closing_at.elapsed().as_nanos(),
		closed.is_ok(),
		clone.surplus_state_for_test()
	);
	assert!(
		closed.is_ok(),
		"DC380_DIRECT_SHUTDOWN_BOUND: shutdown waited for the held peer deadline"
	);
	closed
		.unwrap()
		.expect("DC380_DIRECT_SHUTDOWN_OK: direct shutdown is clean");
	assert_eq!(
		clone.surplus_state_for_test(),
		(true, 0, 0),
		"DC380_DIRECT_SHUTDOWN_EMPTY: clean close left a surplus set or task"
	);
	assert!(
		cluster.configs[&holder]
			.data_dir
			.join("CLEAN_SHUTDOWN")
			.is_file()
	);
	drop(slow);
	drop(clone);
	for node in cluster.nodes {
		node.shutdown().await.unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dc380_hedged_fence_resolves_the_recorded_identity_across_apply_lag_and_leader_change() {
	use crate::client::UpdateFenceOutcome::Recorded;
	use crate::consensus::decisions::TableResolution;
	let (mut cluster, leader, descriptor) = ready().await;
	let followers: Vec<_> = NODES.into_iter().filter(|node| *node != leader).collect();
	let lagged = followers[0];
	let other = followers[1];
	// Advertise the two real followers as the Data targets, so the held one is
	// deterministically first even when the election chose a different leader.
	// Both retain the real cluster's Control role and use the real fence service.
	let client = fence_client(&cluster, leader, &followers);
	let mut chosen = None;
	for id in 38_000..38_100 {
		let batch = named_rows(&descriptor, &[(id, "recorded")]);
		let holder = cluster
			.node(leader)
			.data_server
			.primary_for_test(TenantId::ZERO, &descriptor, &batch)
			.await
			.unwrap();
		if holder != lagged {
			chosen = Some((batch, holder));
			break;
		}
	}
	let (batch, holder) = chosen.expect("a child not held at the lagged follower");
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let guard = cluster
		.node(lagged)
		.state_machine
		.hold_state_for_test()
		.await;
	let written = tokio::time::timeout(BOUND, write_through(&cluster, holder, meta, batch))
		.await
		.unwrap();
	assert_committed(&written, "the other two apply the recorded identity");
	let before = cluster.network.events().len();
	let answer = tokio::time::timeout(
		std::time::Duration::from_secs(3),
		client.update_fence(
			TenantId::ZERO,
			descriptor.table_object_id,
			descriptor.schema_generation,
			meta.parent_write_id,
		),
	)
	.await;
	assert!(
		matches!(&answer, Ok(Ok(Recorded(TableResolution::Accepted { dec, .. }))) if *dec == written.write.log_index),
		"DC380_FENCE_LAGGED_RECORDED: the hedge must preserve the recorded identity before the first share expires: {answer:?}"
	);
	assert_eq!(fence_streams(&cluster, before), [lagged, other]);
	drop(guard);
	until_applied(&cluster, lagged, written.write.log_index).await;
	for node in &cluster.nodes {
		tokio::time::timeout(BOUND, node.data_server.finish_surplus_for_test())
			.await
			.unwrap();
	}
	cluster.stop(leader, false).await;
	let next = tokio::time::timeout(BOUND, async {
		loop {
			let candidate = cluster.leader().await;
			if candidate != leader {
				break candidate;
			}
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	})
	.await
	.expect("a surviving node wins a new election");
	let barrier = tokio::time::timeout(BOUND, async {
		loop {
			if let Some(k) = cluster.node(next).data_server.fence_for_test().await {
				break k;
			}
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	})
	.await
	.expect("the new leader supplies a real quorum cut");
	for node in &cluster.nodes {
		until_applied(&cluster, node.local_node.id, barrier).await;
	}
	let guard = cluster
		.node(lagged)
		.state_machine
		.hold_state_for_test()
		.await;
	let before = cluster.network.events().len();
	// The same client retains the old leader hint and the same operation id.
	let answer = tokio::time::timeout(
		std::time::Duration::from_secs(3),
		client.update_fence(
			TenantId::ZERO,
			TableObjectId::new([0xEE; 16]),
			descriptor.schema_generation + 1,
			meta.parent_write_id,
		),
	)
	.await;
	assert!(
		matches!(&answer, Ok(Ok(Recorded(TableResolution::Accepted { dec, .. }))) if *dec == written.write.log_index),
		"DC380_FENCE_CHANGED_LEADER_RECORDED: the same identity must survive the real election: {answer:?}"
	);
	assert_eq!(fence_streams(&cluster, before), [lagged, other]);
	drop(guard);
	for node in cluster.nodes {
		node.shutdown().await.unwrap();
	}
}
