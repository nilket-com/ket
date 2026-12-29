use super::*;
use crate::consensus::decisions::tests::signer;
use std::time::Duration;
use tokio::time::{advance, timeout};

// Frozen ADR0183 contract inputs, independent of the implementation limits.
const PAYLOAD_LIMIT: usize = 64 * 1024 * 1024;

impl WendelonDataServer {
	pub(crate) fn surplus_state_for_test(&self) -> (bool, usize, usize) {
		let registry = self.decisions.outstanding.registry.lock().unwrap();
		(
			registry.sealed,
			registry.sets.len(),
			registry.sets.iter().map(|set| set.tasks.len()).sum(),
		)
	}

	/// Whether a send that outlived its write is still running here.
	pub(crate) fn sends_surplus_for_test(&self) -> bool {
		let mut registry = self.decisions.outstanding.registry.lock().unwrap();
		registry.reap();
		!registry.sets.is_empty()
	}

	pub(crate) async fn finish_surplus_for_test(&self) {
		self.decisions.outstanding.drain().await;
	}

	pub(crate) async fn assert_surplus_sealed_for_test(&self) {
		let token = Arc::new(());
		let owner = &self.decisions.outstanding;
		owner.take_or_cancel(stalled(1, 1, &token)).await;
		assert_eq!(
			Arc::strong_count(&token),
			1,
			"draining clone accepted a surplus send"
		);
		assert!(owner.registry.lock().unwrap().sealed);
	}
}

#[tokio::test(start_paused = true)]
async fn dc380_observe_ready_third_or_abort_new_surplus_without_waiting_at_capacity() {
	use crate::consensus::decisions::tests as fixture;
	let (state, claim, rsv) = fixture::reserved_parent(1);
	let plan = ReplicationPlan::capture(&state, rsv, 0).unwrap();
	let acks = fixture::quorum_acks(&claim, rsv);
	let other = *plan
		.members()
		.iter()
		.find(|m| **m != acks[0].signer && **m != acks[1].signer)
		.unwrap();
	let owner = Outstanding::default();
	let held = Arc::new(());
	owner
		.take_or_cancel(stalled(99, PAYLOAD_LIMIT, &held))
		.await;
	for ready in [true, false] {
		let newest = Arc::new(());
		let mut sends = if ready {
			Sends::default()
		} else {
			stalled(other.node, 1, &newest)
		};
		for peer in [acks[1].signer, other] {
			if !ready && peer == other {
				continue;
			}
			let reply = fixture::ack(&claim, rsv, 0, peer.node);
			let id = sends.tasks.spawn(async move { vec![reply] }).id();
			sends.peers.push(Attempt {
				id,
				destination: peer,
				meta_bytes: 1,
			});
		}
		tokio::task::yield_now().await;
		let result = timeout(
			Duration::from_millis(1),
			sends.finish(&owner, &plan, acks[0].clone()),
		)
		.await
		.unwrap();
		assert!(plan.sufficient(&result));
		assert_eq!(result.len(), if ready { 3 } else { 2 });
		assert_eq!(Arc::strong_count(&newest), 1);
		assert_eq!(Arc::strong_count(&held), 2);
	}
	owner.seal();
	owner.drain().await;
	assert_eq!(Arc::strong_count(&held), 1);
}

fn stalled(node: u32, bytes: usize, token: &Arc<()>) -> Sends {
	let mut sends = Sends {
		payload: bytes,
		..Default::default()
	};
	let held = token.clone();
	let id = sends
		.tasks
		.spawn(async move {
			let _held = held;
			std::future::pending().await
		})
		.id();
	sends.peers.push(Attempt {
		id,
		destination: signer(node),
		meta_bytes: 0,
	});
	sends
}

#[tokio::test(start_paused = true)]
async fn dc380_peer_and_total_caps_shed_only_new_work_and_close_joins_every_task() {
	let owner = Arc::new(Outstanding::default());
	let held = Arc::new(());
	let rejected = Arc::new(());
	for node in [1, 2] {
		for _ in 0..128 {
			owner.take_or_cancel(stalled(node, 1, &held)).await;
		}
		let mut next = stalled(node, 1, &rejected);
		next.peers[0].destination.incarnation = signer(3).incarnation;
		owner.take_or_cancel(next).await;
		assert_eq!(Arc::strong_count(&rejected), 1);
	}
	assert_eq!(Arc::strong_count(&held), 257);
	owner.take_or_cancel(stalled(3, 1, &rejected)).await;
	assert_eq!(Arc::strong_count(&rejected), 1);
	let other = owner.clone();
	assert!(
		timeout(Duration::from_millis(1), other.drain())
			.await
			.is_err()
	);
	owner.seal();
	other.seal();
	other.take_or_cancel(stalled(3, 1, &rejected)).await;
	tokio::join!(owner.drain(), other.drain());
	assert_eq!(Arc::strong_count(&held), 1);
	assert_eq!(Arc::strong_count(&rejected), 1);
	assert!(owner.registry.lock().unwrap().sets.is_empty());
}

#[tokio::test(start_paused = true)]
async fn dc380_charge_metadata_and_never_wrap_or_release_a_partial_set() {
	let owner = Outstanding::default();
	let held = Arc::new(());
	let rejected = Arc::new(());
	for bytes in [usize::MAX, PAYLOAD_LIMIT] {
		let mut sends = stalled(1, bytes, &rejected);
		sends.peers[0].meta_bytes = 1;
		owner.take_or_cancel(sends).await;
		assert_eq!(Arc::strong_count(&rejected), 1);
	}
	let mut sends = stalled(1, PAYLOAD_LIMIT - 1, &held);
	let id = sends.tasks.spawn(async { Vec::new() }).id();
	sends.peers.push(Attempt {
		id,
		destination: signer(2),
		meta_bytes: 1,
	});
	owner.take_or_cancel(sends).await;
	tokio::task::yield_now().await;
	owner.take_or_cancel(stalled(3, 1, &rejected)).await;
	assert_eq!(Arc::strong_count(&rejected), 1);
	assert_eq!(Arc::strong_count(&held), 2);
	owner.seal();
	owner.drain().await;
	assert_eq!(Arc::strong_count(&held), 1);
}

#[tokio::test(start_paused = true)]
async fn dc380_two_hours_of_timed_out_cohorts_do_not_accumulate() {
	let owner = Outstanding::default();
	let held = Arc::new(());
	let fast = Arc::new(());
	let duration = Duration::from_secs(5);
	for _ in 0..(7200 / duration.as_secs()) {
		let until = tokio::time::Instant::now() + duration;
		let mut sends = Sends {
			payload: PAYLOAD_LIMIT,
			..Default::default()
		};
		let token = held.clone();
		let id = sends
			.tasks
			.spawn(async move {
				let _held = token;
				tokio::time::sleep_until(until).await;
				Vec::new()
			})
			.id();
		sends.peers.push(Attempt {
			id,
			destination: signer(1),
			meta_bytes: 0,
		});
		let token = fast.clone();
		let id = sends
			.tasks
			.spawn(async move {
				let _held = token;
				Vec::new()
			})
			.id();
		sends.peers.push(Attempt {
			id,
			destination: signer(2),
			meta_bytes: 0,
		});
		owner.take_or_cancel(sends).await;
		assert_eq!(owner.registry.lock().unwrap().sets.len(), 1);
		assert_eq!(Arc::strong_count(&held), 2);
		tokio::task::yield_now().await;
		assert_eq!(
			Arc::strong_count(&fast),
			1,
			"the second destination finishes promptly"
		);
		{
			let mut registry = owner.registry.lock().unwrap();
			registry.reap();
			assert_eq!(registry.sets.len(), 1);
			assert_eq!(
				registry.sets[0].peers.len(),
				2,
				"the full set stays charged"
			);
			assert_eq!(registry.sets[0].charge(), Some(PAYLOAD_LIMIT));
			assert_eq!(registry.sets[0].tasks.len(), 1);
		}
		advance(duration + Duration::from_millis(1)).await;
		tokio::task::yield_now().await;
		assert_eq!(Arc::strong_count(&held), 1);
	}
	owner.seal();
	owner.drain().await;
	assert!(owner.registry.lock().unwrap().sets.is_empty());
}

#[tokio::test(start_paused = true)]
async fn dc380_no_cut_on_wrong_destination_and_no_filtering_of_bad_evidence() {
	use crate::consensus::decisions::tests as fixture;
	let (state, claim, rsv) = fixture::reserved_parent(1);
	let plan = ReplicationPlan::capture(&state, rsv, 0).unwrap();
	let acks = fixture::quorum_acks(&claim, rsv);
	let other = *plan
		.members()
		.iter()
		.find(|m| **m != acks[0].signer && **m != acks[1].signer)
		.unwrap();
	for bad_dest in [true, false] {
		let owner = Outstanding::default();
		let mut sends = Sends::default();
		let mut ack = acks[1].clone();
		let destination = if bad_dest {
			other
		} else {
			ack.signature[0] ^= 1;
			ack.signer
		};
		let copy = ack.clone();
		let id = sends.tasks.spawn(async move { vec![copy] }).id();
		sends.peers.push(Attempt {
			id,
			destination,
			meta_bytes: 0,
		});
		let last = fixture::ack(&claim, rsv, 0, other.node);
		let copy = last.clone();
		let id = sends
			.tasks
			.spawn(async move {
				tokio::time::sleep(Duration::from_secs(1)).await;
				vec![copy]
			})
			.id();
		sends.peers.push(Attempt {
			id,
			destination: if bad_dest { ack.signer } else { other },
			meta_bytes: 0,
		});
		let result = sends.finish(&owner, &plan, acks[0].clone()).await;
		assert_eq!(result, vec![acks[0].clone(), ack, last]);
		assert!(owner.registry.lock().unwrap().sets.is_empty());
	}
}

#[tokio::test(start_paused = true)]
async fn dc380_panic_and_cancelled_foreground_release_buffers() {
	let owner = Outstanding::default();
	let held = Arc::new(());
	drop(stalled(1, 1, &held));
	tokio::task::yield_now().await;
	assert_eq!(Arc::strong_count(&held), 1);
	let mut sends = Sends::default();
	let token = held.clone();
	let id = sends
		.tasks
		.spawn(async move {
			let _token = token;
			panic!("replicate failed")
		})
		.id();
	sends.peers.push(Attempt {
		id,
		destination: signer(1),
		meta_bytes: 1,
	});
	owner.take_or_cancel(sends).await;
	tokio::task::yield_now().await;
	owner.drain().await;
	assert_eq!(Arc::strong_count(&held), 1);
	assert!(owner.registry.lock().unwrap().sets.is_empty());
}
