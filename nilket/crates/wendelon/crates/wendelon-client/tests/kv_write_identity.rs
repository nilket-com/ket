//! Wendelon ADR 0739 control 6, the client side: the public KV `Client::write` sends the
//! client's incarnation UUID with a fresh sequence, so a write sent ten minutes after the
//! incarnation was minted carries an identity issued ten minutes earlier. This is why the
//! settlement grace is anchored at the reservation's admission clock, not at the identity's
//! issuance. The transport is scripted (no server runs) and captures the real `WRITE_REQ`
//! frame each call writes; the server half is the in-process cluster control
//! `an_old_identity_is_given_its_whole_grace_from_its_reservation`.

mod mutation_transport;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mutation_transport::{MutationWire, inner_client};
use wendelon::schema::{
	ClientWriteId, MsgType, MutationCommitKnowledge, MutationStopReason, TenantId,
	WriteRequestMeta, WriteResponseMeta, WriteStatus, uuid_v7_unix_millis,
};
use wendelon_client::{Client, ClientClock, INCARNATION_LIFETIME, WriteOptions};

const UNIX_BASE: u64 = 1_900_000_000_000;
const TEN_MINUTES_MS: u64 = 600_000;

/// A monotonic and wall clock the test steps together.
struct SteppedClock {
	base: Instant,
	offset_ms: AtomicU64,
}

impl ClientClock for SteppedClock {
	fn now(&self) -> Instant {
		self.base + Duration::from_millis(self.offset_ms.load(Ordering::SeqCst))
	}

	fn unix_millis(&self) -> u64 {
		UNIX_BASE + self.offset_ms.load(Ordering::SeqCst)
	}
}

/// Every KV write answered OK + COMMITTED, echoing its identity.
fn committed_wire() -> MutationWire {
	MutationWire::answering(Arc::new(|msg_type, meta| {
		assert_eq!(msg_type, MsgType::WRITE_REQ.0, "a KV write request");
		let request = bytemuck::from_bytes::<WriteRequestMeta>(
			&meta[..std::mem::size_of::<WriteRequestMeta>()],
		);
		let mut write: WriteResponseMeta = bytemuck::Zeroable::zeroed();
		write.status = WriteStatus::OK;
		write.echoed_write_id = request.write_id;
		let write = write
			.with_mutation_outcome(MutationCommitKnowledge::COMMITTED, MutationStopReason::NONE);
		Some((MsgType::WRITE_RESP.0, bytemuck::bytes_of(&write).to_vec()))
	}))
}

fn sent_write_ids(wire: &MutationWire) -> Vec<ClientWriteId> {
	wire.requests()
		.iter()
		.map(|(msg_type, meta)| {
			assert_eq!(*msg_type, MsgType::WRITE_REQ.0);
			bytemuck::from_bytes::<WriteRequestMeta>(
				&meta[..std::mem::size_of::<WriteRequestMeta>()],
			)
			.write_id
		})
		.collect()
}

#[tokio::test]
async fn a_kv_write_ten_minutes_after_the_incarnation_carries_an_identity_issued_ten_minutes_earlier()
 {
	assert!(
		TEN_MINUTES_MS < INCARNATION_LIFETIME,
		"premise: no rotation"
	);
	let clock = Arc::new(SteppedClock {
		base: Instant::now(),
		offset_ms: AtomicU64::new(0),
	});
	let wire = committed_wire();
	let client = Client::from_inner_with_clock(inner_client(&wire), clock.clone());
	let tenant = TenantId::new(7);
	client
		.write(tenant, b"key-a", b"v", WriteOptions::default())
		.await
		.unwrap();
	clock.offset_ms.fetch_add(TEN_MINUTES_MS, Ordering::SeqCst);
	client
		.write(tenant, b"key-b", b"v", WriteOptions::default())
		.await
		.unwrap();
	let ids = sent_write_ids(&wire);
	assert_eq!(ids.len(), 2, "one request per write, no retry");
	assert_eq!(
		ids[0].client_uuid, ids[1].client_uuid,
		"the incarnation UUID is reused"
	);
	assert_eq!(
		(ids[0].sequence_no, ids[1].sequence_no),
		(1, 2),
		"a fresh sequence"
	);
	let issued = uuid_v7_unix_millis(ids[1].client_uuid).expect("a UUIDv7 write id");
	assert_eq!(issued, UNIX_BASE, "issued when the incarnation was minted");
	assert_eq!(
		clock.unix_millis() - issued,
		TEN_MINUTES_MS,
		"the second write's identity was issued ten minutes before it was sent"
	);
}
