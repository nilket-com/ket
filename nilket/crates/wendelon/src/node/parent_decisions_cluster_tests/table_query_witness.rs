//! Codex 01a239fe / 01a23a06: the request-bound table-query witness names the request it
//! records, at the node that answered it, beside a different request in flight.

use super::*;
use crate::network::data_server::reader::table_query_witness;
use crate::schema::ReadStatus;
use std::sync::atomic::Ordering::{Acquire, Release};

/// A refused request held in its authority check at one node is identified by its own id and
/// node while a different request is answered at another node; neither request's events are
/// recorded under the other, and an unknown request is reported unwitnessed. Then the same
/// immediate read the fixture asserts answers OK with the exact rows at the refusing node.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_table_query_witness_names_the_refused_request_beside_another() {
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
	let other = leader;

	// The target request, held in its first authority check at `target`.
	let peer = cluster.node(target).data_server.decision_peer_for_test();
	let reached_before = peer.held_read_checks_reached.load(Acquire);
	peer.hold_read_checks.store(true, Release);
	let target_meta = query_meta(&cluster, target, &descriptor);
	let target_id = target_meta.request_id;
	let reading = tokio::spawn({
		let server = cluster.node(target).data_server.clone();
		async move { server.table_query_for_test(target_meta).await }
	});
	let by = tokio::time::Instant::now() + BOUND;
	while peer.held_read_checks_reached.load(Acquire) == reached_before {
		assert!(
			tokio::time::Instant::now() < by,
			"the target's check was never held"
		);
		tokio::time::sleep(std::time::Duration::from_millis(5)).await;
	}

	// A different request, answered at another node while the target is in flight.
	let other_meta = query_meta(&cluster, other, &descriptor);
	let other_id = other_meta.request_id;
	let answer = cluster
		.node(other)
		.data_server
		.table_query_for_test(other_meta)
		.await
		.unwrap();
	assert_eq!(answer.status, Some(ReadStatus::OK), "{answer:?}");
	assert_eq!(answered(&answer), expected, "the other request");

	// The held check is then refused.
	peer.read_checks_left.store(0, Release);
	peer.hold_read_checks.store(false, Release);
	let refused = reading.await.unwrap().unwrap();
	peer.read_checks_left.store(usize::MAX, Release);
	assert_eq!(
		refused.status,
		Some(ReadStatus::BACKPRESSURED),
		"{refused:?}"
	);
	assert!(refused.batches.is_empty(), "{refused:?}");

	let report = table_query_witness_report(target, target_id);
	eprintln!("{report}");
	assert!(
		report.contains("source: reader.rs:") && report.contains("test: read authority withdrawn"),
		"the refusal and its branch: {report}"
	);
	assert!(
		!report.contains("UNWITNESSED"),
		"the target is witnessed: {report}"
	);
	let target_events = table_query_witness(target, target_id);
	assert!(
		target_events.iter().any(|event| event.site == "terminal"
			&& event
				.detail
				.starts_with(&format!("{:?},", ReadStatus::BACKPRESSURED))),
		"{target_events:?}"
	);
	let other_events = table_query_witness(other, other_id);
	assert!(
		other_events.iter().any(|event| event.site == "terminal"
			&& event.detail.starts_with(&format!("{:?},", ReadStatus::OK))),
		"{other_events:?}"
	);
	assert!(
		other_events
			.iter()
			.all(|event| !event.site.ends_with(" refusal") && event.site != "plan error"),
		"the other request met no refusal: {other_events:?}"
	);
	assert!(table_query_witness(target, other_id).is_empty());
	assert!(table_query_witness(other, target_id).is_empty());
	let unknown = crate::schema::TableQueryRequestId::from_u128(u128::MAX);
	assert!(
		table_query_witness_report(target, unknown).contains("UNWITNESSED"),
		"an unrecorded request is labelled unwitnessed"
	);

	// The fixture's immediate read, unchanged, at the node that refused.
	expect_at(&cluster, target, &descriptor, &expected, "authority back").await;
}
