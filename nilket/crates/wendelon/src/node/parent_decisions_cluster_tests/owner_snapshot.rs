//! ADR 0164. Hold a real DELETE and a table read in their respective child proofs.
//! The proofs can succeed across activation. Neither statement can serve the old cut.
use super::*;
use crate::network::data_server::reader::table_query_capture::Observation;
use crate::schema::ReadStatus;
use std::sync::atomic::Ordering;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn owner_snapshot_equal_hlc_refuses_before_the_final_authority() {
	straddle(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn owner_snapshot_newer_base_cannot_serve_an_expired_cut() {
	straddle(true).await;
}

async fn straddle(overwrite: bool) {
	let (mut cluster, leader, descriptor) = ready().await;
	let server = &cluster.node(leader).data_server;
	let rows = named_rows(&descriptor, &[(7, "before")]);
	let row = server
		.row_identity_and_locality_for_test(TenantId::ZERO, &descriptor, &rows)
		.0;
	let primary = server
		.primary_for_test(TenantId::ZERO, &descriptor, &rows)
		.await
		.unwrap();
	let other = NODES.into_iter().find(|&n| n != primary).unwrap();
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			rows,
		)
		.await,
		"initial row",
	);
	expect_everywhere(
		&cluster,
		&descriptor,
		&Expected::from([(7, "before".into())]),
		"before activation",
	)
	.await;

	let deleting = &cluster.node(primary).data_server;
	let reading = &cluster.node(other).data_server;
	let pause = |id| {
		cluster
			.node(id)
			.slab
			.persistent_index()
			.unwrap()
			.pause_intent_read()
	};
	let (at_delete, resume_delete) = pause(primary);
	let (at_read, resume_read) = pause(other);
	let peer = deleting.decision_peer_for_test();
	let activate = async {
		tokio::try_join!(at_delete, at_read).unwrap();
		// With an overwrite the newer base wins the merge. Otherwise the
		// base carries the same HLC as the just-retired child.
		if overwrite {
			assert_committed(
				&write_through(
					&cluster,
					leader,
					write_meta(&descriptor, 1, uuid_v7()),
					named_rows(&descriptor, &[(7, "after")]),
				)
				.await,
				"newer winner",
			);
		}
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap()
			.as_millis() as u64;
		jump_floor(&cluster, now + 60_000).await;
		until_active(&cluster, 1).await;
		for node in [primary, other] {
			let index = cluster.node(node).slab.persistent_index().unwrap();
			assert!(
				index
					.parent_intents_in(&[
						crate::storage::index::parent_intents::ParentIntentState::Complete
					])
					.await
					.unwrap()
					.is_empty()
			);
			assert_eq!(index.base_entries(false).await.unwrap().len(), 1);
		}
		// Count only checks after the paused proof. Leave plenty of budget.
		peer.read_checks_left.store(10, Ordering::Release);
		resume_delete.send(()).unwrap();
		resume_read.send(()).unwrap();
	};
	let (delete, (read, capture), ()) =
		tokio::time::timeout(std::time::Duration::from_secs(12), async {
			tokio::join!(
				deleting.table_delete_for_test(delete_meta(&descriptor), vec![row]),
				reading.table_query_captured_for_test(query_meta(&cluster, other, &descriptor)),
				activate
			)
		})
		.await
		.expect("both proofs held until their child's retirement");
	let left = peer.read_checks_left.swap(usize::MAX, Ordering::AcqRel);
	assert_eq!(
		delete.write.status,
		WriteStatus::WRITE_STALLED,
		"{delete:?}"
	);
	assert_eq!(counts(&delete), [0, 0, 0]);
	assert_eq!(
		left,
		if overwrite { 9 } else { 10 },
		"DELETE final authority"
	);
	let answer = read.unwrap();
	assert!(answer.batches.is_empty());
	let (status, why) = if overwrite {
		(
			ReadStatus::BACKPRESSURED,
			r#"Transient("cut expired: below K_min")"#,
		)
	} else {
		(
			ReadStatus::QUERY_EXECUTION_FAILED,
			r#"Final("two parents hold one key at an equal full HLC: no winner")"#,
		)
	};
	assert_eq!(answer.status, Some(status), "{}", capture.report());
	assert!(
		capture
			.observations()
			.iter()
			.any(|event| matches!(event, Observation::Refusal { refusal, .. } if refusal == why)),
		"{}",
		capture.report()
	);
	let expected = Expected::from([(7, if overwrite { "after" } else { "before" }.to_owned())]);
	expect_everywhere(&cluster, &descriptor, &expected, "fresh cut after refusal").await;
	for id in NODES {
		cluster.stop(id, false).await;
	}
}
