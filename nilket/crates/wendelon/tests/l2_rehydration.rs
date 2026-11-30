#[path = "../src/test_support/test_dir.rs"]
mod test_dir;
use async_trait::async_trait;

async fn initialize_test_manager(
	config: SlabManagerConfig,
) -> std::io::Result<std::sync::Arc<SlabManager>> {
	let owner = wendelon::storage::ownership::DataDirectoryOwner::acquire_existing(&config.dir)?;
	let manager = SlabManager::initialize_new_store_with_owner(config, owner).await?;
	// ADR 0697: this store names its slabs on the ring as node 0, the leader
	// recorded on this harness's hand-built entries.
	manager.bind_control_node(0)?;
	Ok(manager)
}
use openraft::storage::RaftStateMachine;
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use wendelon::consensus::{
	TierObserver, WendelonRequest, WendelonStateMachine, WendelonTypeConfig,
};
use wendelon::crypto::{CryptoManager, test_support};
use wendelon::schema::{HybridTimestamp, Identity, TenantId};
use wendelon::storage::{
	LocalFsObjectStore, ManagerTierObserver, ObjectStore, RehydrationPolicy, SlabManager,
	SlabManagerConfig, SlabSweeper, StorageEngine, SweeperConfig, TierCommitter, spawn_io_thread,
};

fn fresh_dir(tag: &str) -> test_dir::TestDir {
	test_dir::TestDir::new(&format!("wendelon-l2-rehydration-{tag}"))
}

fn hlc() -> HybridTimestamp {
	HybridTimestamp {
		physical_ms: 1,
		logical: 0,
		node_id: 1,
	}
}

fn id(locality: u64) -> Identity {
	let mut bytes = [0u8; 32];
	bytes[..8].copy_from_slice(&locality.to_le_bytes());
	Identity::new(bytes)
}

fn tenant() -> TenantId {
	TenantId::ZERO
}

/// The store's crypto manager and the candidate root check of its root.
struct FixtureKeys {
	crypto: Arc<CryptoManager>,
	root_check: wendelon::crypto::RootCheck,
}

fn fixture_keys() -> FixtureKeys {
	let (crypto, root_check) =
		test_support::seeded_dev_crypto_manager_with_root_check(tenant()).unwrap();
	FixtureKeys {
		crypto: Arc::new(crypto),
		root_check,
	}
}

/// The ring holds what a formed cluster's log holds before any tier pointer:
/// the root check, then the tenant with the store's own keyset. Committed with
/// the product requests at log indices 1 and 2, each answered `Success`. An
/// encrypted tier pointer is accepted only for a key version present in the
/// deciding state (ADR 0728).
async fn commit_fixture_keys(sm: &mut WendelonStateMachine, keys: &FixtureKeys) {
	let keyset = keys
		.crypto
		.tenant_keysets_snapshot()
		.unwrap()
		.remove(&tenant())
		.expect("the fixture's tenant has a keyset");
	let requests = [
		WendelonRequest::EstablishRootCheck(keys.root_check.clone()),
		WendelonRequest::CreateTenant(wendelon::consensus::CreateTenant {
			tenant_id: tenant(),
			quota_bytes: u64::MAX,
			replication_factor: 1,
			tenant_keyset: keyset,
			under_root: keys.root_check.id(),
		}),
	];
	for (index, request) in (1_u64..).zip(requests) {
		let responses = <WendelonStateMachine as RaftStateMachine<WendelonTypeConfig>>::apply(
			sm,
			vec![Entry::<WendelonTypeConfig> {
				log_id: LogId::new(CommittedLeaderId::new(1, 0), index),
				payload: EntryPayload::Normal(request),
			}],
		)
		.await
		.unwrap();
		assert_eq!(
			responses,
			vec![wendelon::consensus::WendelonResponse::Success],
			"fixture key setup at index {index}"
		);
	}
}

/// The first log index after `commit_fixture_keys`.
const FIRST_OP_INDEX: u64 = 3;

/// What the ring decided for `ticket`, read from the operation's own receipt:
/// its key, its digest and its recorded outcome. Anything else is an error,
/// never an invented success.
fn decided(
	ticket: &wendelon::storage::OpTicket,
	response: Option<wendelon::consensus::WendelonResponse>,
) -> std::io::Result<wendelon::storage::VerifiedReceipt> {
	use wendelon::consensus::slab_ops::{OpOutcome, OpResponse, RecordedOutcome};
	match response {
		Some(wendelon::consensus::WendelonResponse::Op(OpResponse::Receipt(receipt)))
			if receipt.key == ticket.key() && receipt.digest == ticket.digest() =>
		{
			match receipt.outcome {
				OpOutcome::Recorded(RecordedOutcome::Applied { index }) => {
					Ok(wendelon::storage::VerifiedReceipt::Applied { index })
				}
				OpOutcome::Recorded(RecordedOutcome::Rejected { reason, index }) => {
					Ok(wendelon::storage::VerifiedReceipt::Rejected { reason, index })
				}
				other => Err(std::io::Error::other(format!(
					"test op {:?} has no recorded outcome: {other:?}",
					ticket.key()
				))),
			}
		}
		other => Err(std::io::Error::other(format!(
			"unexpected response to test op {:?}: {other:?}",
			ticket.key()
		))),
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ObjectStoreCallCounts {
	head: usize,
	get_range: usize,
	get_bytes: usize,
}

struct CountingObjectStore {
	inner: Arc<dyn ObjectStore>,
	head_calls: AtomicUsize,
	get_range_calls: AtomicUsize,
	get_bytes_calls: AtomicUsize,
}

impl CountingObjectStore {
	fn new(inner: Arc<dyn ObjectStore>) -> Self {
		Self {
			inner,
			head_calls: AtomicUsize::new(0),
			get_range_calls: AtomicUsize::new(0),
			get_bytes_calls: AtomicUsize::new(0),
		}
	}

	fn snapshot(&self) -> ObjectStoreCallCounts {
		ObjectStoreCallCounts {
			head: self.head_calls.load(Ordering::Relaxed),
			get_range: self.get_range_calls.load(Ordering::Relaxed),
			get_bytes: self.get_bytes_calls.load(Ordering::Relaxed),
		}
	}
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
	fn planned_upload_uri(&self, key: &str) -> std::io::Result<String> {
		self.inner.planned_upload_uri(key)
	}

	async fn put(&self, key: &str, bytes: &[u8]) -> std::io::Result<String> {
		self.inner.put(key, bytes).await
	}

	async fn head(&self, uri: &str) -> std::io::Result<wendelon::storage::ObjectMetadata> {
		self.head_calls.fetch_add(1, Ordering::Relaxed);
		self.inner.head(uri).await
	}

	async fn get_range(
		&self,
		uri: &str,
		range: std::ops::Range<u64>,
	) -> std::io::Result<bytes::Bytes> {
		self.get_range_calls.fetch_add(1, Ordering::Relaxed);
		self.inner.get_range(uri, range).await
	}

	async fn get_bytes(&self, uri: &str) -> std::io::Result<bytes::Bytes> {
		self.get_bytes_calls.fetch_add(1, Ordering::Relaxed);
		self.inner.get_bytes(uri).await
	}

	async fn list(&self, prefix: &str) -> std::io::Result<Vec<wendelon::storage::ObjectMetadata>> {
		self.inner.list(prefix).await
	}

	async fn delete(&self, uri: &str) -> std::io::Result<()> {
		self.inner.delete(uri).await
	}
}

struct DirectApplyCommitter {
	observer: Arc<dyn TierObserver>,
	sm: Arc<AsyncMutex<WendelonStateMachine>>,
	next_index: AtomicU64,
}

/// ADR 0697: the ring admits a slab command only for its owner node's
/// registered current incarnation, appended by that node as leader.
fn registration(owner: wendelon::consensus::OwnerRef, index: u64) -> Entry<WendelonTypeConfig> {
	Entry::<WendelonTypeConfig> {
		log_id: LogId::new(CommittedLeaderId::new(1, owner.node()), index),
		payload: EntryPayload::Normal(WendelonRequest::RegisterIncarnation(
			wendelon::consensus::RegisterIncarnation {
				node: owner.node(),
				incarnation: owner.incarnation(),
				supersedes: None,
			},
		)),
	}
}

fn current_registry(
	owner: wendelon::consensus::OwnerRef,
) -> wendelon::consensus::IncarnationRegistry {
	wendelon::consensus::IncarnationRegistry {
		current: Some(owner.incarnation()),
		..Default::default()
	}
}

impl DirectApplyCommitter {
	fn new(observer: Arc<dyn TierObserver>, state_machine: WendelonStateMachine) -> Self {
		Self {
			observer,
			sm: Arc::new(AsyncMutex::new(state_machine)),
			next_index: AtomicU64::new(FIRST_OP_INDEX),
		}
	}
}

#[async_trait]
impl TierCommitter for DirectApplyCommitter {
	async fn submit_op(
		&self,
		ticket: &wendelon::storage::OpTicket,
	) -> std::io::Result<wendelon::storage::VerifiedReceipt> {
		let owner = ticket.key().owner;
		let index = self.next_index.fetch_add(2, Ordering::Relaxed);
		let entry = Entry::<WendelonTypeConfig> {
			log_id: LogId::new(CommittedLeaderId::new(1, owner.node()), index + 1),
			payload: EntryPayload::Normal(WendelonRequest::SlabOp(wendelon::consensus::SlabOp {
				op_seq: ticket.key().op_seq,
				command: ticket.command().clone(),
			})),
		};
		let mut sm = self.sm.lock().await;
		let mut responses = <WendelonStateMachine as RaftStateMachine<WendelonTypeConfig>>::apply(
			&mut *sm,
			vec![registration(owner, index), entry],
		)
		.await
		.map_err(|err| std::io::Error::other(format!("test op commit failed: {err}")))?;
		// The observer hears only what the ring applied.
		let receipt = decided(ticket, responses.pop())?;
		if !matches!(receipt, wendelon::storage::VerifiedReceipt::Applied { .. }) {
			return Ok(receipt);
		}
		match ticket.command() {
			wendelon::consensus::SlabCommand::Tier(op) => {
				self.observer
					.on_slab_tiered(
						&op.tier,
						&current_registry(owner),
						0,
						wendelon::consensus::TierEventWitness::unbound(),
					)
					.await?
			}
			wendelon::consensus::SlabCommand::Retire(op) => {
				self.observer
					.on_slab_retired(op.slab, &current_registry(owner), 0)
					.await?
			}
			_ => {}
		}
		Ok(receipt)
	}
}

async fn build_tiered_manager(
	rehydration: RehydrationPolicy,
) -> (
	test_dir::TestDir,
	test_dir::TestDir,
	Arc<SlabManager>,
	Arc<CountingObjectStore>,
	SlabSweeper,
	wendelon::storage::RecordLocation,
	Vec<u8>,
) {
	let l1_dir = fresh_dir("l1");
	let l2_dir = fresh_dir("l2");
	let keys = fixture_keys();
	let io = spawn_io_thread(64).unwrap();
	let l2_inner: Arc<dyn ObjectStore> =
		Arc::new(LocalFsObjectStore::new(l2_dir.to_path_buf()).unwrap());
	let l2 = Arc::new(CountingObjectStore::new(l2_inner));
	let l2_store: Arc<dyn ObjectStore> = l2.clone();
	let manager = initialize_test_manager(SlabManagerConfig {
		tier_history_budget_bytes: wendelon::storage::DEFAULT_TIER_HISTORY_BUDGET_BYTES,
		dir: l1_dir.to_path_buf(),
		max_slab_bytes: 1,
		io,
		l2: Some(l2_store.clone()),
		rehydration,
		l2_column_fetch: Default::default(),
		row_group_writer: Default::default(),
		l2_row_group_fetch: Default::default(),
		encoding_writer: Default::default(),
		l2_chunk_layout: Default::default(),
		l2_encoding_fetch: Default::default(),
		encoding_compute: Default::default(),
		group_commit: wendelon::storage::GroupCommitConfig::default(),
		crypto: keys.crypto.clone(),
	})
	.await
	.unwrap();

	manager
		.append(tenant(), id(1), hlc(), b"hello-1")
		.await
		.unwrap();
	manager
		.append(tenant(), id(2), hlc(), b"hello-2")
		.await
		.unwrap();
	manager
		.append(tenant(), id(3), hlc(), b"hello-3")
		.await
		.unwrap();

	let location = manager
		.lookup(tenant(), id(1))
		.unwrap()
		.expect("key present");
	let original = manager.read(location).await.expect("pre-tier read ok");

	let observer: Arc<dyn TierObserver> = Arc::new(ManagerTierObserver::new(manager.clone()));
	let mut state_machine = WendelonStateMachine::new();
	commit_fixture_keys(&mut state_machine, &keys).await;
	let committer: Arc<dyn TierCommitter> =
		Arc::new(DirectApplyCommitter::new(observer, state_machine.clone()));
	let sweeper = SlabSweeper::new(
		manager.clone(),
		l2_store.clone(),
		committer,
		state_machine,
		SweeperConfig {
			scan_interval: Duration::from_millis(10),
			op_driver_interval: Duration::from_millis(500),
			min_slab_bytes: 0,
			max_upload_bytes_per_sec: None,
			key_prefix: String::new(),
			max_plaintext_rewrites_per_pass: 1,
			max_dek_rewraps_per_pass: 1,
		},
	);
	let report = sweeper.sweep_once().await.unwrap();
	assert!(
		report.tiered > 0,
		"precondition: expected at least one tiered slab"
	);
	assert!(manager.is_tiered(location.slab_id).await);

	(l2_dir, l1_dir, manager, l2, sweeper, location, original)
}

#[tokio::test]
async fn cold_l2_read_uses_head_and_range_fetches_before_rehydration() {
	let policy = RehydrationPolicy {
		promote_after_l2_reads: 2,
		min_local_residency: Duration::from_secs(60),
		tail_read_window_bytes: 280,
	};
	let (_l2_dir, _l1_dir, manager, l2, _sweeper, location, original) =
		build_tiered_manager(policy).await;

	let before = l2.snapshot();
	let first = manager.read(location).await.unwrap();
	let after = l2.snapshot();

	assert_eq!(first, original);
	assert_eq!(after.head - before.head, 1);
	assert_eq!(after.get_range - before.get_range, 3);
	assert_eq!(after.get_bytes - before.get_bytes, 0);
	assert!(!manager.is_rehydrated(location.slab_id).await);
}

#[tokio::test]
async fn multiple_l2_reads_trigger_promotion_to_l1() {
	let policy = RehydrationPolicy {
		promote_after_l2_reads: 2,
		min_local_residency: Duration::from_secs(60),
		tail_read_window_bytes: RehydrationPolicy::default().tail_read_window_bytes,
	};
	let (_l2_dir, l1_dir, manager, _l2, _sweeper, location, original) =
		build_tiered_manager(policy).await;

	assert!(!manager.is_rehydrated(location.slab_id).await);

	let first = manager.read(location).await.unwrap();
	assert_eq!(first, original);
	assert!(!manager.is_rehydrated(location.slab_id).await);

	let second = manager.read(location).await.unwrap();
	assert_eq!(second, original);
	assert!(manager.is_rehydrated(location.slab_id).await);
	assert_eq!(manager.rehydrated_count().await, 1);

	let local_path = l1_dir.join(format!("slab_{:016x}.wnd", location.slab_id));
	assert!(local_path.exists(), "rehydrated slab file missing");
}

#[tokio::test]
async fn promoted_slab_is_served_from_local_and_metadata_stays_tiered() {
	let policy = RehydrationPolicy {
		promote_after_l2_reads: 2,
		min_local_residency: Duration::from_secs(60),
		tail_read_window_bytes: RehydrationPolicy::default().tail_read_window_bytes,
	};
	let (_l2_dir, _l1_dir, manager, l2, _sweeper, location, original) =
		build_tiered_manager(policy).await;

	manager.read(location).await.unwrap();
	manager.read(location).await.unwrap();

	assert!(manager.is_rehydrated(location.slab_id).await);
	assert!(manager.is_tiered(location.slab_id).await);

	let pointer = manager
		.tier_pointer(location.slab_id)
		.await
		.expect("tier pointer retained");
	l2.delete(&pointer.l2_uri).await.unwrap();

	let local = manager.read(location).await.unwrap();
	assert_eq!(local, original);
}

#[tokio::test]
async fn thrash_guard_blocks_immediate_re_demote() {
	let policy = RehydrationPolicy {
		promote_after_l2_reads: 2,
		min_local_residency: Duration::from_millis(50),
		tail_read_window_bytes: RehydrationPolicy::default().tail_read_window_bytes,
	};
	let (_l2_dir, l1_dir, manager, _l2, sweeper, location, original) =
		build_tiered_manager(policy).await;

	manager.read(location).await.unwrap();
	manager.read(location).await.unwrap();
	assert!(manager.is_rehydrated(location.slab_id).await);

	let guarded = sweeper.sweep_once().await.unwrap();
	assert_eq!(guarded.rehydrated_reclaimed, 0);
	assert_eq!(guarded.skipped_rehydration_guard, 1);
	assert!(manager.is_rehydrated(location.slab_id).await);

	tokio::time::sleep(Duration::from_millis(60)).await;

	let reclaimed = sweeper.sweep_once().await.unwrap();
	assert_eq!(reclaimed.rehydrated_reclaimed, 1);
	assert!(!manager.is_rehydrated(location.slab_id).await);

	let local_path = l1_dir.join(format!("slab_{:016x}.wnd", location.slab_id));
	assert!(
		!local_path.exists(),
		"cooled rehydrated slab should be reclaimed"
	);
	assert_eq!(manager.read(location).await.unwrap(), original);
}
