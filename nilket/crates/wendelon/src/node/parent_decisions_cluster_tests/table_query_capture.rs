//! Codex 01a239fe / 01a23a20: a table query's recorder belongs to the invocation that armed
//! it, and attributes a refusal only consistently with what its client received. A refused
//! Reserve is bound to its command and its claim's floor.

use super::*;
use crate::network::data_server::table_query_capture::{
	Attribution, Observation, ResponsePath, armed,
};
use crate::schema::ReadStatus;
use std::sync::atomic::Ordering::{Acquire, Release};

fn refusals(observations: &[Observation]) -> usize {
	observations
		.iter()
		.filter(|observation| matches!(observation, Observation::Refusal { .. }))
		.count()
}

/// A refused request held in its authority check at one node is attributed to its refusal
/// branch while a different request is answered at another node. Then the same request id is
/// reused at the same node: once unarmed and refused, once armed and answered. Each armed
/// recorder holds only its own invocation; the unarmed one is recorded nowhere. Then the
/// fixture's unchanged immediate read answers OK with the exact rows at that node.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_query_capture_holds_only_its_own_invocation() {
	let (cluster, leader, descriptor) = ready().await;
	let (id, _) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
	let written = write_through(
		&cluster,
		leader,
		write_meta(&descriptor, 1, uuid_v7()),
		named_rows(&descriptor, &[(id, "a")]),
	)
	.await;
	assert_committed(&written, "the control row");
	let expected: Expected = [(id, "a".to_string())].into_iter().collect();
	let target = *NODES.iter().find(|node| **node != leader).unwrap();
	let server = cluster.node(target).data_server.clone();
	let peer = server.decision_peer_for_test();
	assert!(!armed(), "nothing is armed outside an invocation");

	// The target request, armed and held in its first authority check.
	let reached_before = peer.held_read_checks_reached.load(Acquire);
	peer.hold_read_checks.store(true, Release);
	let target_meta = query_meta(&cluster, target, &descriptor);
	let reading = tokio::spawn({
		let server = server.clone();
		async move { server.table_query_captured_for_test(target_meta).await }
	});
	let by = tokio::time::Instant::now() + BOUND;
	while peer.held_read_checks_reached.load(Acquire) == reached_before {
		assert!(
			tokio::time::Instant::now() < by,
			"the target's check was never held"
		);
		tokio::time::sleep(std::time::Duration::from_millis(5)).await;
	}

	// A different request, armed, answered at another node meanwhile.
	let (answer, neighbor) = cluster
		.node(leader)
		.data_server
		.table_query_captured_for_test(query_meta(&cluster, leader, &descriptor))
		.await;
	let answer = answer.unwrap();
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected, "the neighbor");
	assert_eq!(
		neighbor.attribution(),
		Attribution::Answered(ReadStatus::OK),
		"{}",
		neighbor.report()
	);
	assert_eq!(
		refusals(&neighbor.observations()),
		0,
		"{}",
		neighbor.report()
	);

	// The held check is then refused.
	peer.read_checks_left.store(0, Release);
	peer.hold_read_checks.store(false, Release);
	let (refused, captured) = reading.await.unwrap();
	let refused = refused.unwrap();
	assert_eq!(
		refused.status,
		Some(ReadStatus::BACKPRESSURED),
		"{refused:?}"
	);
	assert!(refused.batches.is_empty(), "{refused:?}");
	let report = captured.report();
	eprintln!("{report}");
	match captured.attribution() {
		Attribution::Cause {
			path: ResponsePath::Planned,
			by,
		} if by.starts_with("reader.rs:") && by.contains("test: read authority withdrawn") => {}
		other => panic!("the target's cause: {other:?}{report}"),
	}
	let target_count = captured.observations().len();

	// The same id at the same node: unarmed and refused, then armed and answered.
	let unarmed = server.table_query_for_test(target_meta).await.unwrap();
	assert_eq!(
		unarmed.status,
		Some(ReadStatus::BACKPRESSURED),
		"{unarmed:?}"
	);
	peer.read_checks_left.store(usize::MAX, Release);
	let (again, reused) = server.table_query_captured_for_test(target_meta).await;
	let again = again.unwrap();
	assert_eq!(again.status, Some(ReadStatus::OK), "{again:?}");
	assert_eq!(answered(&again), expected, "the reused id");
	assert_eq!(
		reused.attribution(),
		Attribution::Answered(ReadStatus::OK),
		"{}",
		reused.report()
	);
	assert_eq!(
		refusals(&reused.observations()),
		0,
		"neither the earlier nor the unarmed refusal: {}",
		reused.report()
	);
	assert_eq!(
		captured.observations().len(),
		target_count,
		"the target's record is its own: {}",
		captured.report()
	);

	// The fixture's immediate read, unchanged, at the node that refused.
	expect_at(&cluster, target, &descriptor, &expected, "authority back").await;
}

/// A coordinated write whose claim leads the leader's stamp is refused at Reserve; its first
/// refusal is bound to the applied command (stamp, claim HLC, log index, appending leader) and
/// to the floor its coordinator built the same claim above. A write never refused has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refused_reserve_is_bound_to_its_command_and_its_claims_floor() {
	use crate::consensus::decisions::reserve_witness::{refusals_of, report};
	let (cluster, leader, descriptor) = ready().await;
	let batch = || named_rows(&descriptor, &[(7, "f")]);
	let primary = cluster
		.node(leader)
		.data_server
		.primary_for_test(TenantId::ZERO, &descriptor, &batch())
		.await
		.unwrap();
	let server = &cluster.node(primary).data_server;
	let mut ahead = write_meta(&descriptor, 1, uuid_v7());
	ahead.client_hlc = crate::schema::HybridTimestamp {
		physical_ms: std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap()
			.as_millis() as u64
			+ 600_000,
		logical: 0,
		node_id: 0,
	};
	let (refused, _) = server.table_write_for_test(ahead, batch()).await.unwrap();
	assert_eq!(
		refused.write.status,
		WriteStatus::WRITE_STALLED,
		"{refused:?}"
	);
	let id = refused.write.echoed_write_id;
	let found = refusals_of(id.client_uuid, id.sequence_no);
	let text = report(id.client_uuid, id.sequence_no);
	eprintln!("{text}");
	let [(key, refusals, floor)] = found.as_slice() else {
		panic!("one refused key: {text}");
	};
	assert_eq!(*key, key_of(&descriptor, &ahead), "{text}");
	let first = &refusals.first;
	assert_eq!(
		first.refusal,
		crate::consensus::decisions::DecisionRefusal::CommitFromFuture,
		"{text}"
	);
	assert!(first.log_index > 0, "{text}");
	assert!(NODES.contains(&first.leader_node), "{text}");
	assert!(
		first.commit_hlc.physical_ms
			> first.stamp_ms + crate::consensus::decisions::DECISION_COMMIT_HLC_LEAD_MS,
		"the claim leads the stamp past the bound: {text}"
	);
	assert!(
		first.commit_hlc > ahead.client_hlc,
		"the claim's HLC is merged after the client's: {text}"
	);
	let floor = floor
		.as_ref()
		.unwrap_or_else(|| panic!("the claim's floor: {text}"));
	assert_eq!(floor.coordinator, primary, "{text}");
	assert_eq!(floor.client_hlc, ahead.client_hlc, "{text}");
	assert!(!text.contains("UNAVAILABLE"), "{text}");

	// Fixture cleanup only, then a write never refused.
	server.rewind_hlc_for_test();
	let ordinary = write_meta(&descriptor, 1, uuid_v7());
	let written = write_through(&cluster, leader, ordinary, batch()).await;
	assert_committed(&written, "after the fixture's rewind");
	let id = written.write.echoed_write_id;
	assert!(refusals_of(id.client_uuid, id.sequence_no).is_empty());
	assert!(report(id.client_uuid, id.sequence_no).contains("no applied Reserve refusal recorded"));
}
