//! Test-only pause points that let controls observe the index between
//! the steps of a relocation, a removal, a publication or a read.
use super::*;
#[path = "pause_hooks/tests.rs"]
pub(crate) mod fence_tests;

/// Every armed pause slot of one manager.
#[derive(Default)]
pub(crate) struct TestPauses {
	pub(super) replay: ReplayControl,
	pub(super) candidate_after_clear_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) candidate_reconcile_before_rewrite_pause:
		std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) index_relocation_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) empty_key_removal_pause: std::sync::Mutex<Option<EmptyKeyRemovalPause>>,
	pub(super) empty_key_locality_removal_pause: std::sync::Mutex<Option<EmptyKeyRemovalPause>>,
	pub(super) tier_publication_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) append_metadata_observed_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) metadata_token_batch_pause: std::sync::Mutex<Option<MetadataTokenBatchPause>>,
	pub(super) metadata_token_before_allocation_pause:
		std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) metadata_token_committed_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) metadata_pointer_committed_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) table_drop_after_upload_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	/// Wendelon ADR 0118: the pause of a schema DROP right after its state snapshot, shared by
	/// the nodes of one cluster: the first DROP at any of them takes it.
	pub(super) drop_after_snapshot_pause: std::sync::Mutex<Option<SharedPause>>,
	pub(super) cleanup_reconcile_claim_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) tier_observer_before_gate_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) snapshot_before_marker_clear_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) snapshot_after_retirement_mark_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	/// A pointer transition recorded in the cleanup records, its pointer not yet moved.
	pub(super) pointer_transition_recorded_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) snapshot_before_retirement_apply_pause:
		std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) read_backing_selection_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) read_relocated_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) rehydrated_copy_eviction_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	pub(super) empty_reference_slab_removal_pause: std::sync::Mutex<Option<EmptyKeyRemovalPause>>,
	pub(super) reference_reassignment_pause: std::sync::Mutex<Option<EmptyKeyRemovalPause>>,
	pub(super) append_reference_publication_pause: std::sync::Mutex<Option<EmptyKeyRemovalPause>>,
	pub(super) empty_secondary_reference_slab_removal_pause:
		std::sync::Mutex<Option<EmptyKeyRemovalPause>>,
	pub(super) migration_after_same_hlc_check_pause: std::sync::Mutex<Option<IndexRelocationPause>>,
	/// Wendelon ADR 0181: the rows left before a proved scan's execution pauses, and the pause.
	pub(super) execution_row_pause: std::sync::Mutex<Option<(usize, IndexRelocationPause)>>,
	/// Wendelon ADR 0181: the frame reads of a proved scan's execution to let by, then the
	/// number of them to answer as a place that has left.
	pub(super) execution_reads_left: std::sync::Mutex<(usize, usize)>,
	/// Wendelon ADR 0181: the next second proof expects a digest its rows' copies do not have.
	pub(super) second_proof_other_bytes: AtomicBool,
	/// Wendelon ADR 0181: the row reads of proofs counted since the arming, and the ones of
	/// them (counted from 1) that answer as a place that has left.
	pub(super) proof_reads_left: std::sync::Mutex<(u64, Vec<u64>)>,
	/// Wendelon ADR 0181: the one of those reads that waits first, and for how long.
	pub(super) proof_read_waits: std::sync::Mutex<Option<(u64, std::time::Duration)>>,
	/// Wendelon ADR 0181: the projected reads of a tiered record still to answer as a place
	/// that has left.
	pub(super) projected_reads_left: std::sync::atomic::AtomicUsize,
}

type ReplayStop = (
	tokio::sync::oneshot::Sender<u64>,
	tokio::sync::oneshot::Receiver<()>,
);

#[derive(Default)]
pub(crate) struct ReplayControl {
	suppressed: AtomicBool,
	entered: std::sync::atomic::AtomicUsize,
	suppressed_hits: std::sync::atomic::AtomicUsize,
	stop: std::sync::Mutex<Option<ReplayStop>>,
}

impl SlabManager {
	pub(crate) fn replay_control_for_test(&self) -> &ReplayControl {
		&self.test_pauses.replay
	}
}

impl ReplayControl {
	// Enter before sampling the switch. After suppression and a zero count, no
	// confirmation that saw the old switch can still inspect the fixture flag.
	pub(crate) fn enter(&self) -> Option<impl Drop + '_> {
		struct Confirmation<'a>(&'a std::sync::atomic::AtomicUsize);
		impl Drop for Confirmation<'_> {
			fn drop(&mut self) {
				self.0.fetch_sub(1, Ordering::SeqCst);
			}
		}
		self.entered.fetch_add(1, Ordering::SeqCst);
		let guard = Confirmation(&self.entered);
		if self.suppressed.load(Ordering::SeqCst) {
			self.suppressed_hits.fetch_add(1, Ordering::SeqCst);
			return None;
		}
		Some(guard)
	}

	pub(crate) fn suppress(&self, value: bool) {
		self.suppressed.store(value, Ordering::SeqCst);
	}
	pub(crate) fn entered(&self) -> usize {
		self.entered.load(Ordering::SeqCst)
	}
	pub(crate) fn hits(&self) -> usize {
		self.suppressed_hits.load(Ordering::SeqCst)
	}

	pub(crate) fn pause_after_fence(
		&self,
	) -> (
		tokio::sync::oneshot::Receiver<u64>,
		tokio::sync::oneshot::Sender<()>,
	) {
		let (reached, epoch) = tokio::sync::oneshot::channel();
		let (resume, release) = tokio::sync::oneshot::channel();
		assert!(
			self.stop
				.lock()
				.unwrap()
				.replace((reached, release))
				.is_none()
		);
		(epoch, resume)
	}

	pub(super) async fn fence_raised(&self, epoch: u64) {
		let stop = self.stop.lock().unwrap().take();
		if let Some((reached, release)) = stop {
			let _ = reached.send(epoch);
			let _ = release.await;
		}
	}
}

/// One one-shot pause that several managers hold.
pub(crate) type SharedPause = Arc<std::sync::Mutex<Option<IndexRelocationPause>>>;

/// Handles for a one-shot pause inside an install's in-memory index
/// relocation. The install notifies `reached` and waits for `resume`.
#[derive(Clone)]
pub(crate) struct IndexRelocationPause {
	pub(crate) reached: Arc<tokio::sync::Notify>,
	pub(crate) resume: Arc<tokio::sync::Notify>,
}

#[derive(Clone)]
pub(crate) struct MetadataTokenBatchPause {
	pub(crate) reached: Arc<tokio::sync::Barrier>,
	pub(crate) resume: Arc<tokio::sync::Barrier>,
}

/// Handles for a one-shot synchronous pause after the last version of a key
/// was removed and before the key itself is removed. The paused thread waits
/// on `reached` and then on `resume`.
#[derive(Clone)]
pub(crate) struct EmptyKeyRemovalPause {
	pub(crate) reached: Arc<std::sync::Barrier>,
	pub(crate) resume: Arc<std::sync::Barrier>,
}

impl SlabManager {
	/// Test-only: hold this store's next GC removal at its disposal entry; the first permit of
	/// `entered` says it arrived, `release` lets it go on.
	pub(crate) fn hold_gc_disposal_entry_for_test(
		&self,
	) -> (Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>) {
		let entered = Arc::new(tokio::sync::Semaphore::new(0));
		let release = Arc::new(tokio::sync::Semaphore::new(0));
		*self
			.continuity_test_holds
			.gc_disposal_entry_hold
			.lock()
			.unwrap() = Some((entered.clone(), release.clone()));
		(entered, release)
	}

	/// Holds the next LSM installation after its outputs are renamed and before it is submitted:
	/// (reached, release). It holds one installation; [`Self::hold_no_lsm_install_for_test`]
	/// lets later ones pass.
	pub(crate) fn hold_lsm_install_before_submit_for_test(
		&self,
	) -> (Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>) {
		let reached = Arc::new(tokio::sync::Semaphore::new(0));
		let release = Arc::new(tokio::sync::Semaphore::new(0));
		*self.lsm_control_install_hold.lock().unwrap() = Some((
			lsm_driver::ControlLsmInstallCut::AfterRename,
			reached.clone(),
			release.clone(),
		));
		(reached, release)
	}

	pub(crate) fn hold_no_lsm_install_for_test(&self) {
		*self.lsm_control_install_hold.lock().unwrap() = None;
	}

	/// Refuse every append from the `(skip+1)`th on at its head, as readiness would, until cleared.
	pub(crate) fn refuse_append_after_for_test(&self, skip: u64) {
		self.continuity_test_holds
			.append_refusal_after
			.store(skip + 1, Ordering::Release);
	}

	pub(super) fn note_append_refusal_for_test(&self) {
		let holds = &self.continuity_test_holds;
		holds.append_refusals_seen.fetch_add(1, Ordering::AcqRel);
		holds.append_refusal_seen.notify_waiters();
	}

	/// Until an append has actually returned the proof-carrying refusal.
	pub(crate) async fn append_refusal_for_test(&self) {
		let holds = &self.continuity_test_holds;
		loop {
			let seen = holds.append_refusal_seen.notified();
			tokio::pin!(seen);
			seen.as_mut().enable();
			if holds.append_refusals_seen.load(Ordering::Acquire) > 0 {
				return;
			}
			seen.await;
		}
	}

	pub(crate) fn clear_append_refusal_for_test(&self) {
		self.continuity_test_holds
			.append_refusal_after
			.store(0, Ordering::Release);
	}

	/// Record one published control install. Its durable result, a whole-index read made while
	/// its slab locks and the maintenance gate still hold, only for a test that asked: no later
	/// compaction or GC of these slabs can be in it.
	pub(super) async fn note_lsm_publication_for_test(&self, commit: &CompactionCommit) {
		let wanted = self
			.continuity_test_holds
			.lsm_publication_evidence
			.load(Ordering::Acquire);
		let durable = match self.persistent_index.as_ref() {
			Some(index) if wanted => index.load_snapshot().await.ok(),
			_ => None,
		};
		let durable = durable.map(|durable| {
			let touched = commit
				.slabs_to_retire
				.iter()
				.copied()
				.chain(commit.slabs_to_add.iter().map(|run| run.slab_id))
				.collect::<Vec<_>>();
			LsmPublicationEvidenceForTest {
				runs: durable
					.lsm_runs
					.iter()
					.filter(|run| touched.contains(&run.slab_id))
					.cloned()
					.collect(),
				intent_outstanding: durable
					.lsm_install_intents
					.iter()
					.any(|intent| intent.commit.job_id == commit.job_id),
				rows_per_slab: touched
					.iter()
					.map(|slab_id| {
						let rows = durable
							.record_rows
							.iter()
							.filter(|row| row.location.slab_id == *slab_id)
							.count();
						(*slab_id, rows)
					})
					.collect(),
			}
		});
		self.continuity_test_holds
			.lsm_publications
			.lock()
			.unwrap()
			.push(LsmPublicationForTest {
				commit: commit.clone(),
				durable,
			});
	}

	/// From now on, each published control install also records its durable result.
	pub(crate) fn record_lsm_publication_evidence_for_test(&self) {
		self.continuity_test_holds
			.lsm_publication_evidence
			.store(true, Ordering::Release);
	}

	/// Every control install this manager published, in order.
	pub(crate) fn lsm_publications_for_test(&self) -> Vec<LsmPublicationForTest> {
		self.continuity_test_holds
			.lsm_publications
			.lock()
			.unwrap()
			.clone()
	}

	pub(crate) async fn durable_index_snapshot_for_test(
		&self,
	) -> crate::storage::index::PersistentIndexSnapshot {
		self.persistent_index
			.as_ref()
			.unwrap()
			.load_snapshot()
			.await
			.unwrap()
	}

	pub(crate) fn slab_file_exists_for_test(&self, slab_id: SlabId) -> bool {
		slab_path(&self.config.dir, slab_id).exists()
	}

	/// The next version check raises this fence, once: after its append's head admitted it.
	pub(crate) fn fence_at_next_version_check_for_test(&self, slab_id: SlabId) {
		*self
			.continuity_test_holds
			.fence_at_version_check
			.lock()
			.unwrap() = Some(slab_id);
	}

	pub(super) fn raise_fence_at_version_check_for_test(&self) {
		let slab = self
			.continuity_test_holds
			.fence_at_version_check
			.lock()
			.unwrap()
			.take();
		if let Some(slab) = slab {
			self.raise_retirement_fence_for_test(slab);
		}
	}

	/// Raise and clear the real store-wide fence a tier retirement holds.
	pub(crate) fn raise_retirement_fence_for_test(&self, slab_id: SlabId) {
		self.tier_authority.mark_retirement(slab_id, Some(1));
	}

	pub(crate) fn clear_retirement_fence_for_test(&self, slab_id: SlabId) {
		self.tier_authority.clear_retirement(slab_id, Some(1));
	}

	/// DC-287: whether the store-wide retirement fence stands now (a witness, not a decision).
	pub(crate) fn retirement_fence_stands_for_test(&self) -> bool {
		self.tier_authority.retirement_fence_stands()
	}

	/// A refusal that does not clear by itself, as an unresolved operation's fence is.
	pub(crate) fn fence_unresolved_op_for_test(&self) {
		self.tier_authority
			.unresolved_op_fence
			.store(true, Ordering::Release);
	}

	/// ADR 0126: the retirement class, one load (`RETIRING_*` bits; 0 is no fence).
	pub(crate) fn retirement_class_for_test(&self) -> u8 {
		self.tier_authority
			.readiness_blocks()
			.retirement_class_for_test()
	}

	/// ADR 0126: the real retirement mark and clear, with any index (`None` is unindexed).
	pub(crate) fn mark_retirement_for_test(&self, slab_id: SlabId, index: Option<u64>) {
		self.tier_authority.mark_retirement(slab_id, index);
	}

	pub(crate) fn clear_retirement_for_test(&self, slab_id: SlabId, index: Option<u64>) {
		self.tier_authority.clear_retirement(slab_id, index);
	}

	pub(crate) fn mark_snapshot_retirement_for_test(&self, slab_id: SlabId, epoch: u64) {
		self.tier_authority
			.mark_snapshot_retirement(slab_id, epoch, None);
	}

	pub(crate) fn clear_snapshot_retirement_for_test(&self, slab_id: SlabId, epoch: u64) {
		self.tier_authority
			.clear_snapshot_retirement(slab_id, epoch);
	}

	/// ADR 0126: how many holder reads began an eligible retirement wait on this store.
	pub(crate) fn holder_retirement_waits_for_test(&self) -> usize {
		self.tier_authority
			.holder_retirement_waits_for_test
			.load(Ordering::Acquire)
	}

	/// ADR 0126: until at least `n` holder reads have begun an eligible retirement wait.
	pub(crate) async fn holder_retirement_wait_began_for_test(&self, n: usize) {
		loop {
			let began = self
				.tier_authority
				.holder_retirement_wait_began_for_test
				.notified();
			tokio::pin!(began);
			began.as_mut().enable();
			if self.holder_retirement_waits_for_test() >= n {
				return;
			}
			began.await;
		}
	}

	/// ADR 0126 R1: how many wake registrations holder reads made on this store.
	pub(crate) fn holder_retirement_registrations_for_test(&self) -> usize {
		self.tier_authority
			.holder_retirement_registrations_for_test
			.load(Ordering::Acquire)
	}

	/// ADR 0126 R2: the end the last eligible holder wait on this store was forwarded.
	pub(crate) fn holder_retirement_wait_end_for_test(&self) -> Option<tokio::time::Instant> {
		*self
			.tier_authority
			.holder_retirement_wait_end_for_test
			.lock()
			.unwrap()
	}

	/// ADR 0126 R1: holds the next holder read between its first eligible refusal and its first
	/// arm; returns (reached, release).
	pub(crate) fn hold_holder_first_refusal_for_test(
		&self,
	) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
		let pair = (
			Arc::new(tokio::sync::Notify::new()),
			Arc::new(tokio::sync::Notify::new()),
		);
		*self
			.tier_authority
			.holder_first_refusal_hold_for_test
			.lock()
			.unwrap() = Some(pair.clone());
		pair
	}

	/// ADR 0126: close the tier authority, as a stopping store does.
	pub(crate) fn stop_tier_authority_for_test(&self) {
		self.tier_authority.stop();
	}

	pub(super) fn take_append_refusal_for_test(&self) -> bool {
		self.continuity_test_holds
			.append_refusal_after
			.try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
				(left > 1).then(|| left - 1)
			})
			.is_err_and(|left| left == 1)
	}

	/// Shared acceptance assertions for a fully applied retirement. Pending
	/// retirement controls keep their separate fence/drain assertions.
	pub(crate) async fn assert_retirement_completed_for_test(
		&self,
		tenant: TenantId,
		key: Identity,
		old_location: RecordLocation,
		uri: &str,
	) {
		use crate::storage::core::StorageEngine;
		use crate::storage::index::RetainedObjectIntentState;
		tokio::time::timeout(Duration::from_secs(60), self.wait_tier_authority_ready())
			.await
			.unwrap()
			.unwrap();
		assert!(
			self.lookup(tenant, key).unwrap().is_none(),
			"retired row must be absent"
		);
		assert!(
			self.read(old_location).await.is_err(),
			"an old location must not serve retired data"
		);
		assert!(
			self.scan(tenant, Locality::new(0), Locality::new(u64::MAX))
				.unwrap()
				.iter()
				.all(|(_, location)| location.slab_id != old_location.slab_id),
			"scan must not serve any row from the retired slab"
		);
		let records = self
			.persistent_index
			.as_ref()
			.unwrap()
			.load_snapshot_cleanup_intents()
			.await
			.unwrap();
		let record = records
			.iter()
			.find(|(slab, retained_uri, _)| *slab == old_location.slab_id && retained_uri == uri)
			.expect("durable retirement evidence");
		assert_eq!(
			record.2.state,
			RetainedObjectIntentState::RetirementPublished
		);
		assert!(record.2.retirement_source.is_some());
		assert!(
			self.config.l2.as_ref().unwrap().get(uri).await.is_ok(),
			"old object retained"
		);
		assert!(
			self.tier_authority_readiness_reason().is_none(),
			"completed retirement reaches Ready"
		);
	}

	pub(crate) async fn hold_index_write_gate_for_test(
		&self,
	) -> tokio::sync::OwnedRwLockWriteGuard<()> {
		self.persistent_index_gate.clone().write_owned().await
	}

	/// Arm a one-shot pause inside the next install's index relocation.
	pub(crate) fn pause_index_relocation_once(&self) -> IndexRelocationPause {
		let pause = IndexRelocationPause {
			reached: Arc::new(tokio::sync::Notify::new()),
			resume: Arc::new(tokio::sync::Notify::new()),
		};
		*self.test_pauses.index_relocation_pause.lock().unwrap() = Some(pause.clone());
		pause
	}

	pub(super) async fn index_relocation_pause_point(&self) {
		let pause = self
			.test_pauses
			.index_relocation_pause
			.lock()
			.unwrap()
			.take();
		if let Some(pause) = pause {
			pause.reached.notify_one();
			pause.resume.notified().await;
		}
	}

	/// Arm a one-shot pause before the next empty key is removed.
	pub(crate) fn pause_before_empty_key_removal_once(&self) -> EmptyKeyRemovalPause {
		let pause = EmptyKeyRemovalPause {
			reached: Arc::new(std::sync::Barrier::new(2)),
			resume: Arc::new(std::sync::Barrier::new(2)),
		};
		*self.test_pauses.empty_key_removal_pause.lock().unwrap() = Some(pause.clone());
		pause
	}

	pub(super) fn empty_key_removal_pause_point(&self) {
		let pause = self
			.test_pauses
			.empty_key_removal_pause
			.lock()
			.unwrap()
			.take();
		if let Some(pause) = pause {
			pause.reached.wait();
			pause.resume.wait();
		}
	}

	/// Arm a one-shot pause after the next empty key is removed and before its
	/// locality membership is removed.
	pub(crate) fn pause_after_empty_key_removal_once(&self) -> EmptyKeyRemovalPause {
		let pause = EmptyKeyRemovalPause {
			reached: Arc::new(std::sync::Barrier::new(2)),
			resume: Arc::new(std::sync::Barrier::new(2)),
		};
		*self
			.test_pauses
			.empty_key_locality_removal_pause
			.lock()
			.unwrap() = Some(pause.clone());
		pause
	}

	pub(super) fn arm_async_pause(
		slot: &std::sync::Mutex<Option<IndexRelocationPause>>,
	) -> IndexRelocationPause {
		let pause = IndexRelocationPause {
			reached: Arc::new(tokio::sync::Notify::new()),
			resume: Arc::new(tokio::sync::Notify::new()),
		};
		*slot.lock().unwrap() = Some(pause.clone());
		pause
	}

	pub(super) async fn fire_async_pause(slot: &std::sync::Mutex<Option<IndexRelocationPause>>) {
		let pause = slot.lock().unwrap().take();
		if let Some(pause) = pause {
			pause.reached.notify_one();
			pause.resume.notified().await;
		}
	}

	/// Wendelon ADR 0118: arm a one-shot pause of the next schema DROP at any of `managers`,
	/// right after its state snapshot, so that a test interleaves another attempt at the same
	/// operation. The managers are one cluster's: a DROP in another cluster of the process
	/// does not take it, whatever its table's id (DC-384).
	pub(crate) fn pause_next_drop_after_snapshot<'a>(
		managers: impl IntoIterator<Item = &'a SlabManager>,
	) -> IndexRelocationPause {
		let shared = SharedPause::default();
		let pause = Self::arm_async_pause(&shared);
		for manager in managers {
			*manager
				.test_pauses
				.drop_after_snapshot_pause
				.lock()
				.unwrap() = Some(shared.clone());
		}
		pause
	}

	pub(crate) async fn drop_after_snapshot_pause_point(&self) {
		let shared = self
			.test_pauses
			.drop_after_snapshot_pause
			.lock()
			.unwrap()
			.clone();
		if let Some(shared) = shared {
			Self::fire_async_pause(&shared).await;
		}
	}

	pub(crate) fn pause_snapshot_before_retirement_apply_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.snapshot_before_retirement_apply_pause)
	}

	pub(super) async fn snapshot_before_retirement_apply_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.snapshot_before_retirement_apply_pause).await;
	}

	pub(crate) fn pause_after_pointer_transition_recorded_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.pointer_transition_recorded_pause)
	}

	pub(super) async fn pointer_transition_recorded_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.pointer_transition_recorded_pause).await;
	}

	pub(crate) fn pause_snapshot_after_retirement_mark_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.snapshot_after_retirement_mark_pause)
	}

	pub(super) async fn snapshot_after_retirement_mark_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.snapshot_after_retirement_mark_pause).await;
	}

	pub(crate) fn pause_snapshot_before_marker_clear_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.snapshot_before_marker_clear_pause)
	}

	#[allow(dead_code)] // Used by the snapshot-comparison fix in the following commit.
	pub(super) async fn snapshot_before_marker_clear_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.snapshot_before_marker_clear_pause).await;
	}

	pub(crate) fn pause_candidate_after_clear_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.candidate_after_clear_pause)
	}
	pub(super) async fn candidate_after_clear_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.candidate_after_clear_pause).await;
	}

	pub(crate) fn pause_candidate_reconcile_before_rewrite_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.candidate_reconcile_before_rewrite_pause)
	}
	pub(super) async fn candidate_reconcile_before_rewrite_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.candidate_reconcile_before_rewrite_pause).await;
	}

	pub(crate) fn pause_cleanup_reconcile_claim_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.cleanup_reconcile_claim_pause)
	}
	pub(super) async fn cleanup_reconcile_claim_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.cleanup_reconcile_claim_pause).await;
	}

	pub(crate) fn pause_table_drop_after_upload_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.table_drop_after_upload_pause)
	}

	pub(super) async fn table_drop_after_upload_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.table_drop_after_upload_pause).await;
	}

	pub(crate) fn pause_metadata_token_before_allocation_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.metadata_token_before_allocation_pause)
	}
	pub(super) async fn metadata_token_before_allocation_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.metadata_token_before_allocation_pause).await;
	}

	pub(crate) fn pause_metadata_token_committed_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.metadata_token_committed_pause)
	}
	pub(super) async fn metadata_token_committed_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.metadata_token_committed_pause).await;
	}
	pub(crate) fn pause_metadata_pointer_committed_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.metadata_pointer_committed_pause)
	}
	pub(super) async fn metadata_pointer_committed_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.metadata_pointer_committed_pause).await;
	}

	pub(crate) fn pause_metadata_tokens(&self, writers: usize) -> MetadataTokenBatchPause {
		let pause = MetadataTokenBatchPause {
			reached: Arc::new(tokio::sync::Barrier::new(writers + 1)),
			resume: Arc::new(tokio::sync::Barrier::new(writers + 1)),
		};
		*self.test_pauses.metadata_token_batch_pause.lock().unwrap() = Some(pause.clone());
		pause
	}
	pub(super) async fn metadata_token_batch_pause_point(&self) {
		let pause = self
			.test_pauses
			.metadata_token_batch_pause
			.lock()
			.unwrap()
			.clone();
		if let Some(pause) = pause {
			pause.reached.wait().await;
			pause.resume.wait().await;
		}
	}

	pub(crate) fn pause_append_metadata_observed_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.append_metadata_observed_pause)
	}

	pub(super) async fn append_metadata_observed_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.append_metadata_observed_pause).await;
	}

	pub(crate) fn pause_tier_observer_before_gate_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.tier_observer_before_gate_pause)
	}

	pub(super) async fn tier_observer_before_gate_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.tier_observer_before_gate_pause).await;
	}

	/// Arm a one-shot pause in the next migration ingest, after it found no
	/// same-HLC copy and before it appends.
	pub(crate) fn pause_migration_after_same_hlc_check_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.migration_after_same_hlc_check_pause)
	}

	pub(super) async fn migration_after_same_hlc_check_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.migration_after_same_hlc_check_pause).await;
	}

	/// Arm a one-shot pause in the next tier publication, after its redirects
	/// and before its pointer is installed.
	pub(crate) fn pause_tier_publication_before_pointer_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.tier_publication_pause)
	}

	pub(super) async fn tier_publication_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.tier_publication_pause).await;
	}

	/// Arm a one-shot pause in the next read, after its location is resolved
	/// and before its backing is selected.
	pub(crate) fn pause_read_before_backing_selection_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.read_backing_selection_pause)
	}

	pub(super) async fn read_backing_selection_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.read_backing_selection_pause).await;
	}

	/// Wendelon ADR 0181: arm a one-shot pause in a proved scan's execution, before the
	/// `row`-th row it asks its held frame for (the first is 1). At 1 the proof has ended and
	/// the statement's read authority was checked; later, earlier rows are already answered.
	pub(crate) fn pause_execution_before_row_once(&self, row: usize) -> IndexRelocationPause {
		let pause = IndexRelocationPause {
			reached: Arc::new(tokio::sync::Notify::new()),
			resume: Arc::new(tokio::sync::Notify::new()),
		};
		*self.test_pauses.execution_row_pause.lock().unwrap() = Some((row, pause.clone()));
		pause
	}

	pub(crate) async fn execution_row_pause_point(&self) {
		let pause = {
			let mut slot = self.test_pauses.execution_row_pause.lock().unwrap();
			match slot.as_mut() {
				Some((left, _)) if *left > 1 => {
					*left -= 1;
					None
				}
				_ => slot.take().map(|(_, pause)| pause),
			}
		};
		if let Some(pause) = pause {
			pause.reached.notify_one();
			pause.resume.notified().await;
		}
	}

	/// After `let_by` more frame reads of a proved scan's execution, the next `times` of them
	/// answer that their place has left, as a slab collected under them would.
	pub(crate) fn answer_execution_reads_as_left_for_test(&self, let_by: usize, times: usize) {
		*self.test_pauses.execution_reads_left.lock().unwrap() = (let_by, times);
	}

	pub(super) fn execution_read_left_for_test(&self) -> bool {
		let mut fault = self.test_pauses.execution_reads_left.lock().unwrap();
		match &mut *fault {
			(0, 0) => false,
			(0, times) => {
				*times -= 1;
				true
			}
			(let_by, _) => {
				*let_by -= 1;
				false
			}
		}
	}

	/// The next second proof of an execution expects, for each of its rows, a digest the
	/// stored copy does not have: to that proof the copy has other bytes than those proved.
	pub(crate) fn second_proof_finds_other_bytes_once_for_test(&self) {
		self.test_pauses
			.second_proof_other_bytes
			.store(true, Ordering::Release);
	}

	pub(crate) fn second_proof_digest_for_test(&self, mut digest: [u8; 32]) -> [u8; 32] {
		if self
			.test_pauses
			.second_proof_other_bytes
			.load(Ordering::Acquire)
		{
			digest[0] ^= 1;
		}
		digest
	}

	pub(crate) fn second_proof_digests_taken_for_test(&self) {
		self.test_pauses
			.second_proof_other_bytes
			.store(false, Ordering::Release);
	}

	/// The next `times` projected reads of a tiered record answer that their place has left.
	pub(crate) fn answer_projected_reads_as_left_for_test(&self, times: usize) {
		self.test_pauses
			.projected_reads_left
			.store(times, Ordering::Release);
	}

	/// The projected reads still to answer so.
	pub(crate) fn projected_reads_to_answer_as_left_for_test(&self) -> usize {
		self.test_pauses
			.projected_reads_left
			.load(Ordering::Acquire)
	}

	pub(super) fn projected_read_left_for_test(&self) -> bool {
		self.test_pauses
			.projected_reads_left
			.try_update(Ordering::AcqRel, Ordering::Acquire, |left| {
				left.checked_sub(1)
			})
			.is_ok()
	}

	/// Of the row reads that proofs make from now on, counted from 1, those in `reads` answer
	/// that their place has left.
	pub(crate) fn answer_proof_reads_as_left_for_test(&self, reads: &[u64]) {
		*self.test_pauses.proof_reads_left.lock().unwrap() = (0, reads.to_vec());
	}

	/// Of those reads, the one counted `read` waits `wait` before it reads.
	pub(crate) fn delay_proof_read_for_test(&self, read: u64, wait: std::time::Duration) {
		*self.test_pauses.proof_read_waits.lock().unwrap() = Some((read, wait));
	}

	/// Whether this row read of a proof answers that its place left, and its wait before.
	pub(super) fn proof_read_fault_for_test(&self) -> (bool, Option<std::time::Duration>) {
		let mut fault = self.test_pauses.proof_reads_left.lock().unwrap();
		fault.0 += 1;
		let read = fault.0;
		let mut waits = self.test_pauses.proof_read_waits.lock().unwrap();
		let wait = waits.take_if(|(at, _)| *at == read).map(|(_, wait)| wait);
		(fault.1.contains(&read), wait)
	}

	/// Arm a one-shot pause in the next frame read that resolves for itself, after the
	/// redirects answered for its location and before anything else.
	pub(crate) fn pause_read_after_relocation_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.read_relocated_pause)
	}

	pub(super) async fn read_relocated_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.read_relocated_pause).await;
	}

	/// Arm a one-shot pause in the next rehydrated-copy eviction, after the
	/// copy left `state` and before its file is unlinked.
	pub(crate) fn pause_rehydrated_copy_eviction_before_unlink_once(&self) -> IndexRelocationPause {
		Self::arm_async_pause(&self.test_pauses.rehydrated_copy_eviction_pause)
	}

	pub(super) async fn rehydrated_copy_eviction_pause_point(&self) {
		Self::fire_async_pause(&self.test_pauses.rehydrated_copy_eviction_pause).await;
	}

	/// Arm a one-shot pause before the next empty reference slab entry is removed.
	pub(crate) fn pause_before_empty_reference_slab_removal_once(&self) -> EmptyKeyRemovalPause {
		let pause = EmptyKeyRemovalPause {
			reached: Arc::new(std::sync::Barrier::new(2)),
			resume: Arc::new(std::sync::Barrier::new(2)),
		};
		*self
			.test_pauses
			.empty_reference_slab_removal_pause
			.lock()
			.unwrap() = Some(pause.clone());
		pause
	}

	pub(super) fn empty_reference_slab_removal_pause_point(&self) {
		let pause = self
			.test_pauses
			.empty_reference_slab_removal_pause
			.lock()
			.unwrap()
			.take();
		if let Some(pause) = pause {
			pause.reached.wait();
			pause.resume.wait();
		}
	}

	pub(super) fn arm_sync_pause(
		slot: &std::sync::Mutex<Option<EmptyKeyRemovalPause>>,
	) -> EmptyKeyRemovalPause {
		let pause = EmptyKeyRemovalPause {
			reached: Arc::new(std::sync::Barrier::new(2)),
			resume: Arc::new(std::sync::Barrier::new(2)),
		};
		*slot.lock().unwrap() = Some(pause.clone());
		pause
	}

	pub(super) fn fire_sync_pause(slot: &std::sync::Mutex<Option<EmptyKeyRemovalPause>>) {
		let pause = slot.lock().unwrap().take();
		if let Some(pause) = pause {
			pause.reached.wait();
			pause.resume.wait();
		}
	}

	pub(crate) fn pause_inside_reference_reassignment_once(&self) -> EmptyKeyRemovalPause {
		Self::arm_sync_pause(&self.test_pauses.reference_reassignment_pause)
	}

	pub(super) fn reference_reassignment_pause_point(&self) {
		Self::fire_sync_pause(&self.test_pauses.reference_reassignment_pause);
	}

	pub(crate) fn pause_before_append_reference_publication_once(&self) -> EmptyKeyRemovalPause {
		Self::arm_sync_pause(&self.test_pauses.append_reference_publication_pause)
	}

	pub(super) fn append_reference_publication_pause_point(&self) {
		Self::fire_sync_pause(&self.test_pauses.append_reference_publication_pause);
	}

	pub(crate) fn pause_before_empty_secondary_reference_slab_removal_once(
		&self,
	) -> EmptyKeyRemovalPause {
		Self::arm_sync_pause(
			&self
				.test_pauses
				.empty_secondary_reference_slab_removal_pause,
		)
	}

	pub(super) fn empty_secondary_reference_slab_removal_pause_point(&self) {
		Self::fire_sync_pause(
			&self
				.test_pauses
				.empty_secondary_reference_slab_removal_pause,
		);
	}

	pub(super) fn empty_key_locality_removal_pause_point(&self) {
		let pause = self
			.test_pauses
			.empty_key_locality_removal_pause
			.lock()
			.unwrap()
			.take();
		if let Some(pause) = pause {
			pause.reached.wait();
			pause.resume.wait();
		}
	}
}

/// One published control install.
#[derive(Clone, Debug)]
pub(crate) struct LsmPublicationForTest {
	pub(crate) commit: CompactionCommit,
	pub(crate) durable: Option<LsmPublicationEvidenceForTest>,
}

/// What one control install left durable, for the slabs it touched.
#[derive(Clone, Debug)]
pub(crate) struct LsmPublicationEvidenceForTest {
	pub(crate) runs: Vec<LsmRunSummary>,
	pub(crate) intent_outstanding: bool,
	pub(crate) rows_per_slab: Vec<(SlabId, usize)>,
}

/// DC-259 (opt-in, test-only): where one GC sweep holds, once, in the sweep's own future, so
/// a node's task abort drops the hold with the sweep and its intent owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GcSweepCut {
	/// M0: the mark and its reserved removal are durably allocated (the intent stored with
	/// both ops), before the mark is submitted to the ring.
	MarkAllocated,
	/// M1: the ring applied the mark, before the spawned completion that hands the intent off.
	MarkApplied,
	/// R0: the removal's intent is durably stored, before its file identity is read and its
	/// detached disposal starts.
	RemovalIntentStored,
	/// DC-283 R3: the removal's run is durably dropped (progress `RunDropped`, linked intent
	/// completed), before the manifest is told; the existing run-drop pause, not a sweep cut.
	AfterRunDropped,
}

/// DC-259 (test-only): one LSM intent exactly as open seeded it, recorded at open and never
/// changed, so a test can judge the recovered seed even if the resolver ran first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StartupLsmSeed {
	pub(crate) job: crate::schema::CompactionJobId,
	pub(crate) kind: crate::storage::index::LsmInstallKind,
	pub(crate) phase: crate::storage::index::LsmInstallPhase,
	pub(crate) ops: Vec<crate::consensus::slab_ops::OpKey>,
	pub(crate) in_flight: bool,
	pub(crate) keys_unknown: bool,
	pub(crate) gc_lifecycle: bool,
	/// The commit's shape: how many slabs it marks delete-pending, and how many it removes.
	pub(crate) mark_delete_pending: usize,
	pub(crate) remove: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RemovalReceiptStep {
	RunDropped,
	PurgeAuthorized,
	Purged,
}

/// DC-283 (test-only): one loaded operation, as open's unresolved-op fence read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StartupOpState {
	pub(crate) key: crate::consensus::slab_ops::OpKey,
	/// Slab owner and durable step of a submittable GcRemove awaiting its receipt.
	pub(crate) gc_remove_receipt_pending: Option<(crate::consensus::OwnerRef, RemovalReceiptStep)>,
	/// Slab owner of a Reserved GcRemove whose run is dropped with its file recorded: the
	/// one Reserved stage the reopen fixture may wait on (ADR 0152).
	pub(crate) reserved_run_drop: Option<crate::consensus::OwnerRef>,
	/// The command's variant, with its job and slab where it has them.
	pub(crate) command: String,
	/// `Reserved` or `Submittable`.
	pub(crate) state: &'static str,
	/// Its durable progress, as `{:?}`.
	pub(crate) progress: String,
}

impl StartupOpState {
	fn receipt_pending_removal(
		submittable: bool,
		command: &crate::consensus::slab_ops::SlabCommand,
		progress: Option<&crate::storage::index::OpProgress>,
	) -> Option<(crate::consensus::OwnerRef, RemovalReceiptStep)> {
		use crate::consensus::slab_ops::SlabCommand;
		use crate::storage::index::OpProgress;
		let (true, SlabCommand::GcRemove(remove)) = (submittable, command) else {
			return None;
		};
		let step = match progress? {
			OpProgress::RunDropped(Some(_)) => RemovalReceiptStep::RunDropped,
			OpProgress::PurgeAuthorized(_) => RemovalReceiptStep::PurgeAuthorized,
			OpProgress::Purged(_) => RemovalReceiptStep::Purged,
			_ => return None,
		};
		Some((remove.slab.owner(), step))
	}

	fn reserved_run_drop_removal(
		submittable: bool,
		command: &crate::consensus::slab_ops::SlabCommand,
		progress: Option<&crate::storage::index::OpProgress>,
	) -> Option<crate::consensus::OwnerRef> {
		use crate::consensus::slab_ops::SlabCommand;
		use crate::storage::index::OpProgress;
		let (false, SlabCommand::GcRemove(remove), Some(OpProgress::RunDropped(Some(_)))) =
			(submittable, command, progress)
		else {
			return None;
		};
		Some(remove.slab.owner())
	}

	pub(super) fn of(op: &crate::storage::index::LoadedOp) -> Self {
		use crate::consensus::slab_ops::SlabCommand;
		use crate::storage::index::LoadedOp;
		let command = match op.command() {
			SlabCommand::Tier(tier) => format!("Tier slab {:?}", tier.tier.slab),
			SlabCommand::Retire(retire) => format!("Retire slab {:?}", retire.slab),
			SlabCommand::Compaction(commit) => format!("Compaction job {:?}", commit.job_id),
			SlabCommand::GcRemove(remove) => format!(
				"GcRemove job {:?} slab {:?} expected_run {:?}",
				remove.job_id, remove.slab, remove.expected_run
			),
			SlabCommand::Claim(claim) => {
				format!("Claim job {:?} slab {:?}", claim.job_id, claim.slab)
			}
			SlabCommand::Complete(complete) => {
				format!(
					"Complete job {:?} slab {:?}",
					complete.job_id, complete.slab
				)
			}
			SlabCommand::BurnReserved(burn) => format!("BurnReserved slab {:?}", burn.slab),
		};
		let state = match op {
			LoadedOp::Submittable(_) => "Submittable",
			LoadedOp::Reserved(_) => "Reserved",
		};
		Self {
			key: op.key(),
			gc_remove_receipt_pending: Self::receipt_pending_removal(
				matches!(op, LoadedOp::Submittable(_)),
				op.command(),
				op.progress(),
			),
			reserved_run_drop: Self::reserved_run_drop_removal(
				matches!(op, LoadedOp::Submittable(_)),
				op.command(),
				op.progress(),
			),
			command,
			state,
			progress: format!("{:?}", op.progress()),
		}
	}
}

/// DC-283 (test-only): one linked op of an LSM intent open seeded, as open loaded it
/// (`None`: no op row was loaded for it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StartupSeedLinkedOp {
	pub(crate) job: crate::schema::CompactionJobId,
	pub(crate) op: crate::consensus::slab_ops::OpKey,
	pub(crate) loaded: Option<StartupOpState>,
}

/// DC-283 (test-only): what open's unresolved-op fence decided from, from the same loaded
/// intents, recorded once at open and never changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StartupOpFenceWitness {
	pub(crate) next: Option<u64>,
	pub(crate) at_open: Vec<crate::storage::index::LoadedOp>,
	/// Whether open set the fence.
	pub(crate) fenced: bool,
	/// Every loaded op that needed a receipt: the fence's contributors.
	pub(crate) contributors: Vec<StartupOpState>,
	/// Every linked op of every LSM intent open seeded.
	pub(crate) seed_linked_ops: Vec<StartupSeedLinkedOp>,
}

#[derive(Default)]
pub(super) struct TestHolds {
	pub(super) op_fence_trace: std::sync::Mutex<fence_tests::Trace>,
	/// DC-259: every LSM intent open seeded, as it seeded it.
	pub(super) startup_lsm_seed: std::sync::Mutex<Vec<StartupLsmSeed>>,
	/// DC-283: what open's unresolved-op fence decided from, set once.
	pub(super) startup_op_fence: std::sync::OnceLock<StartupOpFenceWitness>,
	/// DC-259: one armed GC sweep cut, and the job the sweep held there.
	pub(super) gc_sweep_cut_hold: std::sync::Mutex<
		Option<(
			GcSweepCut,
			Arc<tokio::sync::Semaphore>,
			Arc<tokio::sync::Semaphore>,
		)>,
	>,
	pub(super) gc_sweep_cut_job: std::sync::Mutex<Option<crate::schema::CompactionJobId>>,
	pub(super) retirement_snapshot_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) rebuild_snapshot_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// At a GC removal's disposal entry: the intent and the file identity are
	/// captured, and no exclusion, authority check or local effect has happened.
	/// After a recorded file's content was validated and before the lease: a reservation
	/// cleanup's disposal (stage 1) and purge (stage 2), and a GC removal's resumed disposal
	/// (stage 3) and purge (stage 4). Stage 5 is Complete's submission on every route, before
	/// the entry's name is bound to the held file.
	pub(super) cleanup_validated_hold:
		std::sync::Mutex<Option<(u8, Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// Holds a deferred open before it starts, and fails one attempt of it.
	pub(super) deferred_open_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) deferred_open_fail_once: std::sync::atomic::AtomicBool,
	/// Parks a rename in its own task, as a late worker would be.
	pub(super) lsm_rename_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// Parks a tier delivery after its evidence is prepared, before its authority.
	pub(super) tier_delivery_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// ADR 0704: parks the next on-demand preparation of a committed publication, with its
	/// lease and slab lock released, then fails it as an unavailable object store would.
	pub(super) tier_prepare_fail_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// Fails the next read of what a recovered publication left.
	pub(super) fail_publication_readback: std::sync::atomic::AtomicBool,
	/// ADR 0704: ends the next certified tier step at this cut, as a crash would.
	pub(super) certified_tier_cut:
		std::sync::Mutex<Option<super::certified_tier::CertifiedTierCut>>,
	/// Wendelon ADR 0122 (Codex 01a20151 R1): parks the next certified tier step at this cut
	/// (signalling `reached`) until `release`, then lets it go on, as a slow worker would.
	pub(super) certified_tier_hold: std::sync::Mutex<
		Option<(
			super::certified_tier::CertifiedTierCut,
			Arc<tokio::sync::Semaphore>,
			Arc<tokio::sync::Semaphore>,
		)>,
	>,
	/// Wendelon ADR 0122 (Codex 01a20151 R3): the aged rows this store recorded, by level.
	pub(super) aged_pruned: std::sync::Mutex<[super::certified_tier::AgedRows; 2]>,
	/// Wendelon ADR 0124 controls: while set, the op driver acknowledges nothing.
	pub(super) acks_held: std::sync::atomic::AtomicBool,
	/// How many times reconciliation looked a rejected rewrite pair up in the index.
	pub(super) rejected_pair_lookups: std::sync::atomic::AtomicUsize,
	/// ADR 0704 §5: the source objects (URI, bytes) the certified path retained.
	pub(super) certified_retained: std::sync::Mutex<Vec<(String, u64)>>,
	pub(super) append_refusal_after: std::sync::atomic::AtomicU64,
	/// Every control install's durable result, as it was published: later work may retire or
	/// collect its runs, so a poll of the index cannot be relied on to see it.
	pub(super) lsm_publications: std::sync::Mutex<Vec<LsmPublicationForTest>>,
	/// Whether a publication also reads the index: most tests have no use for that cost.
	pub(super) lsm_publication_evidence: std::sync::atomic::AtomicBool,
	pub(super) fence_at_version_check: std::sync::Mutex<Option<SlabId>>,
	/// Appends that returned the proof-carrying refusal, and a wake-up for whoever awaits one.
	pub(super) append_refusals_seen: std::sync::atomic::AtomicU64,
	pub(super) append_refusal_seen: tokio::sync::Notify,
	/// Parks a deferred open at one named stage, for a process death there.
	pub(super) deferred_open_stage_hold:
		std::sync::Mutex<Option<(u8, Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) gc_disposal_entry_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) gc_before_unlink_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) gc_after_unlink_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) gc_after_fsync_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// Pauses an operation's handoff inside its canonical lease.
	pub(super) op_handoff_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// Reaches the allocation's own window check, as a lost race with another
	/// producer would.
	pub(super) skip_op_room_precheck: std::sync::atomic::AtomicBool,
	/// Keeps the GC sweep from reaching a removal, as a blocker would.
	pub(super) gc_remove_held: std::sync::atomic::AtomicBool,
	/// A commit the ring has applied, and whose observer has not yet told the manifest.
	pub(super) lsm_observer_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// Maintenance past its registry check, before its first publication effect.
	pub(super) maintenance_in_intent_scope_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	/// A GC with its run durably dropped and the manifest not yet told.
	pub(super) gc_after_run_dropped_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) gc_before_clear_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
	pub(super) gc_after_clear_hold:
		std::sync::Mutex<Option<(Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>)>>,
}

impl SlabManager {
	pub(super) async fn pause_gc_after_clear_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.gc_after_clear_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_op_handoff_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.op_handoff_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_cleanup_validated_for_test(&self, stage: u8) {
		let hold = self
			.continuity_test_holds
			.cleanup_validated_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((wanted, entered, release)) = hold
			&& wanted == stage
		{
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_deferred_open_stage_for_test(&self, stage: u8) {
		let hold = self
			.continuity_test_holds
			.deferred_open_stage_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((at, entered, release)) = hold
			&& at == stage
		{
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_deferred_open_for_test(&self) -> std::io::Result<()> {
		let hold = self
			.continuity_test_holds
			.deferred_open_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
		if self
			.continuity_test_holds
			.deferred_open_fail_once
			.swap(false, std::sync::atomic::Ordering::AcqRel)
		{
			return Err(std::io::Error::other("injected: a deferred open failed"));
		}
		Ok(())
	}

	/// DC-259: arms ONE hold at `cut`. `entered` gets a permit when a sweep is held there;
	/// it continues only when `release` gets one (a node's task abort drops it instead).
	/// DC-283: `AfterRunDropped` arms the existing `pause_gc_after_run_dropped_for_test`
	/// instead, unchanged: it holds every run drop of this manager while armed, in the
	/// detached disposal task, which a node's task abort does not drop.
	pub(crate) fn hold_gc_sweep_at_for_test(
		&self,
		cut: GcSweepCut,
	) -> (Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>) {
		let entered = Arc::new(tokio::sync::Semaphore::new(0));
		let release = Arc::new(tokio::sync::Semaphore::new(0));
		if cut == GcSweepCut::AfterRunDropped {
			*self
				.continuity_test_holds
				.gc_after_run_dropped_hold
				.lock()
				.unwrap() = Some((entered.clone(), release.clone()));
		} else {
			*self.continuity_test_holds.gc_sweep_cut_hold.lock().unwrap() =
				Some((cut, entered.clone(), release.clone()));
		}
		(entered, release)
	}

	/// DC-259: every LSM intent this manager's open seeded, as it seeded it.
	pub(crate) fn startup_lsm_seed_for_test(&self) -> Vec<StartupLsmSeed> {
		self.continuity_test_holds
			.startup_lsm_seed
			.lock()
			.unwrap()
			.clone()
	}

	/// DC-283: records, once, what open's unresolved-op fence decided from: its decision,
	/// its contributors, and each open-seeded LSM intent's linked ops as `loaded` has them.
	/// Passive: a later call changes nothing.
	pub(super) fn record_startup_op_fence_for_test(
		&self,
		next: Option<u64>,
		fenced: bool,
		contributors: Vec<StartupOpState>,
		loaded: &[crate::storage::index::LoadedOp],
	) {
		let seed_linked_ops = self
			.continuity_test_holds
			.startup_lsm_seed
			.lock()
			.unwrap()
			.iter()
			.flat_map(|seed| seed.ops.iter().map(move |op| (seed.job, *op)))
			.map(|(job, op)| StartupSeedLinkedOp {
				job,
				op,
				loaded: loaded
					.iter()
					.find(|candidate| candidate.key() == op)
					.map(StartupOpState::of),
			})
			.collect();
		let _ = self
			.continuity_test_holds
			.startup_op_fence
			.set(StartupOpFenceWitness {
				next,
				at_open: loaded.to_vec(),
				fenced,
				contributors,
				seed_linked_ops,
			});
	}

	/// DC-283: what this manager's open fenced its unresolved ops on, as recorded then
	/// (`None`: open had no durable index, so it decided nothing).
	pub(crate) fn startup_op_fence_witness_for_test(&self) -> Option<StartupOpFenceWitness> {
		self.continuity_test_holds.startup_op_fence.get().cloned()
	}

	/// DC-259: the job a sweep was held with, once one was.
	pub(crate) fn gc_sweep_held_job_for_test(&self) -> Option<crate::schema::CompactionJobId> {
		*self.continuity_test_holds.gc_sweep_cut_job.lock().unwrap()
	}

	/// DC-259: holds here once if `cut` is armed; any other cut passes untouched.
	pub(super) async fn gc_sweep_cut_for_test(
		&self,
		cut: GcSweepCut,
		job: crate::schema::CompactionJobId,
	) {
		let hold = {
			let mut slot = self.continuity_test_holds.gc_sweep_cut_hold.lock().unwrap();
			match slot.as_ref() {
				Some((armed, ..)) if *armed == cut => slot.take(),
				_ => None,
			}
		};
		if let Some((_, entered, release)) = hold {
			*self.continuity_test_holds.gc_sweep_cut_job.lock().unwrap() = Some(job);
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_gc_disposal_entry_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.gc_disposal_entry_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_lsm_observer_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.lsm_observer_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_maintenance_in_intent_scope_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.maintenance_in_intent_scope_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_gc_after_run_dropped_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.gc_after_run_dropped_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_gc_before_clear_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.gc_before_clear_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_rebuild_snapshot_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.rebuild_snapshot_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}

	pub(super) async fn pause_retirement_snapshot_for_test(&self) {
		let hold = self
			.continuity_test_holds
			.retirement_snapshot_hold
			.lock()
			.unwrap()
			.clone();
		if let Some((entered, release)) = hold {
			entered.add_permits(1);
			let _ = release.acquire().await;
		}
	}
}

/// ADR 0090 route-gate hook: install an arbitrary version so route tests can
/// construct placement states the write path cannot produce yet. The location
/// may point at nothing — route selection must decide before any slab byte is
/// touched, which is exactly what the tests prove.
#[cfg(test)]
impl SlabManager {
	pub(crate) fn install_version_for_route_test(
		&self,
		tenant_id: TenantId,
		key_identity: Identity,
		location: RecordLocation,
	) {
		self.key_index
			.entry((tenant_id, key_identity))
			.or_default()
			.push(location);
	}
}

#[cfg(test)]
impl SlabManager {
	/// Wendelon ADR 0124 controls: hold (or release) every acknowledgement the op driver
	/// would send for this store, so a control decides when an outcome leaves the ring.
	pub(crate) fn hold_acks_for_test(&self, held: bool) {
		self.continuity_test_holds
			.acks_held
			.store(held, std::sync::atomic::Ordering::SeqCst);
	}

	/// Wendelon ADR 0124 controls: whether acknowledgements are held.
	pub(crate) fn acks_held_for_test(&self) -> bool {
		self.continuity_test_holds
			.acks_held
			.load(std::sync::atomic::Ordering::SeqCst)
	}

	/// ADR 0704: the next on-demand preparation's parking and injected failure, if armed.
	pub(super) async fn tier_prepare_fail_hold_for_test(&self) -> Option<Error> {
		let hold = self
			.continuity_test_holds
			.tier_prepare_fail_hold
			.lock()
			.unwrap()
			.take();
		let (entered, release) = hold?;
		entered.add_permits(1);
		if let Ok(permit) = release.acquire().await {
			permit.forget();
		}
		Some(super::tier_deferral::l2_unavailable(Error::other(
			"injected object store failure",
		)))
	}
}
