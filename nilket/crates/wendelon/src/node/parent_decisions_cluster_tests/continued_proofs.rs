//! Stop a real holder between its full pass and the next cut. Inspect the
//! signed result directly, so a retry by the coordinator cannot mask a gap.
use super::multi_row_delete::{assert_delete_committed, identity_of};
use super::*;
use crate::consensus::decisions::{RefusalCause, conflicts::ReadCut};
use crate::network::data_server::child_writes::PauseStage;
use std::time::Instant;

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn continued_proof_checks_a_late_decision_and_a_new_tombstone() {
	let (cluster, leader, d) = ready().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &d, 80).await;
	let server = &cluster.node(primary).data_server;
	for delete in [false, true] {
		// On the first lap the competing parent is already reserved at A1.
		// On the second lap that accepted value is the DELETE's target.
		let early = if delete {
			None
		} else {
			let (ready, release) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
			let meta = write_meta(&d, 1, uuid_v7());
			let handle = spawn_write(&cluster, primary, meta, rows(&d, &[id]));
			tokio::time::timeout(BOUND, ready.notified()).await.unwrap();
			Some((meta, release, handle))
		};
		let cut = ReadCut {
			cluster: bound_cluster(&cluster, leader).await,
			k: server.fence_for_test().await.unwrap(),
			schema_generation: d.schema_generation,
		};
		let meta = write_meta(&d, 1, uuid_v7());
		let (ready, finish) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
		let s = server.clone();
		let batch = named_rows(&d, &[(id, "conditional")]);
		let pending = tokio::spawn(async move {
			s.conditional_until_for_test(meta, batch, Instant::now() + BOUND, cut)
				.await
		});
		tokio::time::timeout(BOUND, ready.notified()).await.unwrap();
		let parent = record_of(&cluster, key_of(&d, &meta)).await.unwrap();
		until_applied(&cluster, primary, parent.rsv).await;
		let (read, advance) = server.pause_coordinator_for_test(PauseStage::AfterProofPass);
		let compete = async {
			read.notified().await;
			let before = log_and_applied(&cluster, primary).1;
			let key = if let Some((m, release, handle)) = early {
				release.notify_one();
				assert_committed(&handle.await.unwrap(), "late decision");
				key_of(&d, &m)
			} else {
				let m = delete_meta(&d);
				let reply = delete_through(
					&cluster,
					leader,
					m,
					vec![identity_of(&cluster, leader, &d, id)],
				)
				.await;
				assert_delete_committed(&reply, "new tombstone");
				ParentKey {
					client_uuid: m.parent_write_id.client_uuid,
					sequence_no: m.parent_write_id.sequence_no,
					..parent.claim.key
				}
			};
			let old = record_of(&cluster, key).await.unwrap();
			if !delete {
				assert!(old.rsv < parent.rsv);
			}
			let ParentStatus::Accepted { dec } = old.status else {
				panic!("missing acceptance")
			};
			assert!(dec > before);
			until_applied(&cluster, primary, dec).await;
			advance.notify_one();
			dec
		};
		let (proof, dec) = tokio::time::timeout(BOUND, async {
			tokio::join!(server.prove_for_test(&parent), compete)
		})
		.await
		.unwrap();
		let verdict = proof.expect("continued in a single call").body;
		assert!(verdict.applied >= dec);
		assert_eq!(verdict.read_clear, Some(false));
		assert_eq!(verdict.clock_clear, !delete);
		finish.notify_one();
		let reply = tokio::time::timeout(BOUND, pending).await.unwrap().unwrap();
		assert_eq!(reply.write.status, WriteStatus::WRITE_REFUSED);
		let refused = record_of(&cluster, parent.claim.key).await.unwrap();
		assert!(matches!(
			refused.status,
			ParentStatus::Refused {
				cause: RefusalCause::RowChanged,
				..
			}
		));
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn continued_proof_stops_after_three_rounds_even_with_new_decisions() {
	let (cluster, leader, d) = ready().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &d, 100).await;
	let server = &cluster.node(primary).data_server;
	let meta = write_meta(&d, 1, uuid_v7());
	let (ready, finish) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let pending = spawn_write(&cluster, primary, meta, rows(&d, &[id]));
	tokio::time::timeout(BOUND, ready.notified()).await.unwrap();
	let parent = record_of(&cluster, key_of(&d, &meta)).await.unwrap();
	until_applied(&cluster, primary, parent.rsv).await;
	let mut pauses = (0..4)
		.map(|_| server.pause_coordinator_for_test(PauseStage::AfterProofPass))
		.collect::<Vec<_>>();
	let fourth = pauses.pop().unwrap();
	let pressure = async {
		let mut last = 0;
		for (i, (read, advance)) in pauses.into_iter().enumerate() {
			read.notified().await;
			let m = write_meta(&d, 1, uuid_v7());
			let answer = write_through(&cluster, leader, m, rows(&d, &[-1 - i as i64])).await;
			assert_committed(&answer, "new unrelated decision");
			last = record_of(&cluster, key_of(&d, &m))
				.await
				.unwrap()
				.status
				.dec()
				.unwrap();
			until_applied(&cluster, primary, last).await;
			advance.notify_one();
		}
		last
	};
	let (proof, last) = tokio::time::timeout(BOUND, async {
		tokio::select! {
			_=fourth.0.notified()=>panic!("fourth catch-up requested"),
			pair=async {tokio::join!(server.prove_for_test(&parent),pressure)}=>pair,
		}
	})
	.await
	.unwrap();
	let verdict = proof.unwrap().body;
	assert!(verdict.applied >= last && verdict.clock_clear);
	fourth.1.notify_one();
	finish.notify_one();
	assert_committed(
		&tokio::time::timeout(BOUND, pending).await.unwrap().unwrap(),
		"bounded pass",
	);
}
