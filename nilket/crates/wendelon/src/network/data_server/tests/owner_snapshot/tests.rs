//! ADR 0164. Exercise the shared proof against a real index, including retirement.
use crate::network::data_server::{
	child_writes::{ProducerFence, manifest_content},
	reader::{AcceptedChild, LocalChild, ReadRefusal, local_child_in},
};
use crate::schema::{HybridTimestamp, TableObjectId, TenantId};
use crate::storage::index::{
	PersistentLocalIndex,
	certified_base::{Activation, BaseEntry, StagedCandidate, chunk_sums},
	parent_intents::{OwnedVersion, ParentIntent, ParentIntentState},
};
use crate::test_support::TestDir;
use std::time::Duration;

const TENANT: TenantId = TenantId(7);

fn fixture(n: u8) -> (ParentIntent, AcceptedChild) {
	let commit_hlc = HybridTimestamp {
		physical_ms: 11,
		logical: 2,
		node_id: 1,
	};
	let manifest: Vec<_> = (1..=n)
		.map(|key| OwnedVersion {
			table: TableObjectId::new([3; 16]),
			key_identity: [key; 32],
			hlc: commit_hlc,
			row_digest: [key ^ 0x5a; 32],
		})
		.collect();
	let child = AcceptedChild {
		rsv: 5,
		ordinal: 2,
		claim_digest: [7; 32],
		rows: u32::from(n),
		content: manifest_content(&manifest),
		commit_hlc,
	};
	let intent = ParentIntent {
		tenant: TENANT,
		rsv: child.rsv,
		ordinal: child.ordinal,
		claim_digest: child.claim_digest,
		range_start: 0,
		range_end: u64::MAX,
		content: child.content,
		manifest,
		state: ParentIntentState::Intent,
	};
	(intent, child)
}

async fn open() -> (TestDir, PersistentLocalIndex) {
	let dir = TestDir::new("wendelon-owner-snapshot");
	let index = PersistentLocalIndex::initialize_new(dir.join("index.redb"), None)
		.await
		.unwrap();
	(dir, index)
}

async fn complete(index: &PersistentLocalIndex, intent: &ParentIntent) {
	assert_eq!(
		index.begin_parent_intent(intent.clone()).await.unwrap(),
		Ok(ParentIntentState::Intent)
	);
	index
		.set_parent_intent_state(
			intent.rsv,
			intent.ordinal,
			&[ParentIntentState::Intent],
			ParentIntentState::Complete,
		)
		.await
		.unwrap()
		.unwrap();
}

async fn prove(
	index: &PersistentLocalIndex,
	child: &AcceptedChild,
) -> Result<LocalChild, ReadRefusal> {
	local_child_in(index, TableObjectId::new([3; 16]), TENANT, child).await
}

fn assert_ready(result: Result<LocalChild, ReadRefusal>, intent: &ParentIntent) {
	match result {
		Ok(LocalChild::Ready(m)) => assert_eq!(m, intent.manifest),
		Ok(LocalChild::Missing) => panic!("expected original manifest, got Missing"),
		Err(error) => panic!("expected original manifest, got {error:?}"),
	}
}

#[tokio::test]
async fn one_dispatch_and_snapshot_regardless_of_row_count() {
	let mut seen = Vec::new();
	for n in [8, 16] {
		let (_dir, index) = open().await;
		let (intent, child) = fixture(n);
		complete(&index, &intent).await;
		let before = index.proof_counts();
		let result = prove(&index, &child).await;
		let after = index.proof_counts();
		assert_ready(result, &intent);
		seen.push((n, after.0 - before.0, after.1 - before.1));
	}
	assert_eq!(seen, [(8, 1, 1), (16, 1, 1)], "rows, dispatches, snapshots");
}

async fn stage(index: &PersistentLocalIndex, intent: &ParentIntent) -> Activation {
	let entries: Vec<_> = intent
		.manifest
		.iter()
		.map(|v| BaseEntry {
			tenant: intent.tenant,
			table: v.table,
			key_identity: v.key_identity,
			hlc: v.hlc,
			row_digest: v.row_digest,
			tombstone: false,
			position: 0,
		})
		.collect();
	let staged = StagedCandidate {
		gid: 1,
		target_digest: [1; 32],
		predecessor_gid: 0,
		chunks: chunk_sums(&entries),
		oldest_visible: None,
		aged: None,
	};
	let activate = Activation {
		gid: staged.gid,
		target_digest: staged.target_digest,
		predecessor_gid: 0,
		chunks: staged.chunks.clone(),
		t: 8,
	};
	index
		.stage_base(staged, entries, Vec::new())
		.await
		.unwrap()
		.unwrap();
	activate
}

#[tokio::test]
async fn activation_during_proof_preserves_the_original_manifest() {
	let (_dir, index) = open().await;
	let (intent, child) = fixture(8);
	complete(&index, &intent).await;
	let activation = stage(&index, &intent).await;
	let (reached, release) = index.pause_intent_read();
	let retire = async {
		reached.await.unwrap();
		index
			.activate_base(activation, ProducerFence::uncontended_for_test().await)
			.await
			.unwrap()
			.unwrap();
		release.send(()).unwrap();
	};
	let (paused, ()) = tokio::time::timeout(Duration::from_secs(10), async {
		tokio::join!(prove(&index, &child), retire)
	})
	.await
	.expect("retirement must commit while the proof is paused");
	assert!(matches!(
		prove(&index, &child).await,
		Ok(LocalChild::Missing)
	));
	assert_ready(paused, &intent);
}

fn assert_final(result: Result<LocalChild, ReadRefusal>, expected: &str) {
	match result {
		Err(ReadRefusal::Final(message)) => assert_eq!(message, expected),
		Err(other) => panic!("expected {expected}, got {other:?}"),
		Ok(_) => panic!("expected {expected}, got a successful lookup"),
	}
}

const DISAGREES: &str = "the complete intent of (5, 2) disagrees with its recorded child";
const NOT_OWNED: &str = "a version of (5, 2) is not owned by it";

#[tokio::test]
async fn parity_missing_incomplete_and_disagreement_before_ownership() {
	let (_dir, index) = open().await;
	let (mut intent, child) = fixture(5);
	assert!(matches!(
		prove(&index, &child).await,
		Ok(LocalChild::Missing)
	));
	for state in [ParentIntentState::Intent, ParentIntentState::Refused] {
		intent.state = state;
		index.replace_intent_for_test(&intent);
		assert!(matches!(
			prove(&index, &child).await,
			Ok(LocalChild::Missing)
		));
	}
	// No owners table. A single disagreement must win over that refusal.
	intent.state = ParentIntentState::Complete;
	index.replace_intent_for_test(&intent);
	for wrong in [
		AcceptedChild {
			claim_digest: [0; 32],
			..child.clone()
		},
		AcceptedChild {
			content: [0; 32],
			..child.clone()
		},
		AcceptedChild {
			rows: 4,
			..child.clone()
		},
		AcceptedChild {
			commit_hlc: HybridTimestamp {
				logical: 0,
				..child.commit_hlc
			},
			..child.clone()
		},
	] {
		assert_final(prove(&index, &wrong).await, DISAGREES);
	}
	assert_final(
		local_child_in(&index, intent.manifest[0].table, TenantId(9), &child).await,
		DISAGREES,
	);
	assert_final(
		local_child_in(&index, TableObjectId::new([0; 16]), TENANT, &child).await,
		DISAGREES,
	);
	intent.manifest[4].row_digest[0] ^= 1;
	index.replace_intent_for_test(&intent);
	assert_final(prove(&index, &child).await, DISAGREES);
	// Both digests now agree with the out-of-order manifest.
	intent.manifest.swap(3, 4);
	intent.content = manifest_content(&intent.manifest);
	index.replace_intent_for_test(&intent);
	assert_final(
		prove(
			&index,
			&AcceptedChild {
				content: intent.content,
				..child
			},
		)
		.await,
		DISAGREES,
	);
}

#[tokio::test]
async fn parity_each_owner_required_and_a_missing_table_refuses() {
	for n in [1, 3, 8, 17] {
		let (_dir, index) = open().await;
		let (intent, child) = fixture(n);
		complete(&index, &intent).await;
		for v in &intent.manifest {
			index.raw_owner_for_test(TENANT, v, None);
			assert_final(prove(&index, &child).await, NOT_OWNED);
			for other in [
				(child.rsv + 1, child.ordinal),
				(child.rsv, child.ordinal + 1),
			] {
				index
					.set_version_owner_for_test(TENANT, *v, other)
					.await
					.unwrap();
				assert_final(prove(&index, &child).await, NOT_OWNED);
			}
			index
				.set_version_owner_for_test(TENANT, *v, (child.rsv, child.ordinal))
				.await
				.unwrap();
			assert_ready(prove(&index, &child).await, &intent);
		}
		index.remove_owners_table_for_test();
		assert_final(prove(&index, &child).await, NOT_OWNED);
	}
}

#[tokio::test]
async fn parity_a_denied_index_read_is_transient() {
	let dir = TestDir::new("wendelon-proof-closed");
	let owner = crate::storage::ownership::DataDirectoryOwner::acquire_or_create(&dir).unwrap();
	let index = PersistentLocalIndex::initialize_new(dir.join("index.redb"), Some(owner))
		.await
		.unwrap();
	let (intent, child) = fixture(3);
	complete(&index, &intent).await;
	assert_ready(prove(&index, &child).await, &intent);
	index.close().await.unwrap();
	assert!(matches!(
		prove(&index, &child).await,
		Err(ReadRefusal::Transient(_))
	));
}

#[tokio::test]
async fn a_short_owner_or_a_valid_prefix_with_trailing_bytes_refuses() {
	let (_dir, index) = open().await;
	let (intent, child) = fixture(5);
	complete(&index, &intent).await;
	let mut owner = child.rsv.to_be_bytes().to_vec();
	owner.extend_from_slice(&child.ordinal.to_be_bytes());
	owner.push(0);
	for len in [0, 7, 9, 11] {
		index.raw_owner_for_test(TENANT, &intent.manifest[4], Some(&owner[..len]));
		assert_final(prove(&index, &child).await, NOT_OWNED);
	}
}
