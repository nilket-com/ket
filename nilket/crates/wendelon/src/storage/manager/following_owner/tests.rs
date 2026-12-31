//! A store whose node follows, with an operation its own workflow left behind while it led. The
//! ring is real: three voters, real elections. What the store signs reaches the leader the way
//! the product's channel does it, and the leader appends it.

use super::*;
use crate::consensus::owner_ops::{OwnerOpAnswer, OwnerOpChannel, OwnerOpOutcome, SignedOwnerOp};
use crate::consensus::slab_ops::{OpResponse, SlabCommand};
use crate::consensus::{IncarnationRegistry, SlabRef, TierObserver, TieredSlab};
use crate::consensus::{WendelonRequest, WendelonResponse};
use crate::storage::index::{LoadedOp, OpProgress};
use lsm_driver::ControlLsmInstallCut;
use std::sync::atomic::{AtomicBool, AtomicU64};
use tokio::sync::Semaphore;

/// Driver passes a following store gets before it must serve.
const PASSES: u64 = 16;

/// Node 1's way to the log: through whichever node leads.
struct ThroughLeader {
	nodes: Vec<crate::consensus::WendelonRaft>,
	leader_known: AtomicBool,
	submitted: std::sync::Mutex<Vec<SlabCommand>>,
	cancels: AtomicU64,
	/// Holds the next Cancel after it applied and before its answer returns: (reached, release).
	hold_cancel: std::sync::Mutex<Option<(Arc<Semaphore>, Arc<Semaphore>)>>,
}

impl ThroughLeader {
	fn leader(&self) -> Option<&crate::consensus::WendelonRaft> {
		let leader = self.nodes[0].metrics().borrow().current_leader?;
		self.nodes.get(leader as usize - 1)
	}

	fn completes_sent(&self) -> usize {
		let submitted = self.submitted.lock().unwrap();
		submitted
			.iter()
			.filter(|command| {
				matches!(command, SlabCommand::GcRemove(_) | SlabCommand::Complete(_))
			})
			.count()
	}
}

#[async_trait]
impl OwnerOpChannel for ThroughLeader {
	async fn propose_owner_op(&self, op: SignedOwnerOp) -> OwnerOpOutcome {
		let command = op.claimed_command().cloned();
		let Some(leader) = self.leader().filter(|_| self.leader_known()) else {
			return OwnerOpOutcome::NotSubmitted("test: no leader is known".into());
		};
		if let Some(command) = &command {
			self.submitted.lock().unwrap().push(command.clone());
		}
		let response = match leader.client_write(WendelonRequest::OwnerOp(op)).await {
			Ok(response) => response,
			Err(error) => return OwnerOpOutcome::Unknown(error.to_string()),
		};
		let log_index = response.log_id.index;
		let answer = match response.data {
			WendelonResponse::Op(OpResponse::Receipt(receipt)) => OwnerOpAnswer::Receipt(receipt),
			WendelonResponse::Op(OpResponse::Ack(receipt)) => OwnerOpAnswer::Ack(receipt),
			WendelonResponse::Refused(refusal) => OwnerOpAnswer::Refused(refusal),
			other => panic!("unexpected response to an owner operation: {other:?}"),
		};
		if command.is_none() && matches!(answer, OwnerOpAnswer::Receipt(_)) {
			self.cancels.fetch_add(1, Ordering::AcqRel);
			let hold = self.hold_cancel.lock().unwrap().take();
			if let Some((reached, release)) = hold {
				reached.add_permits(1);
				release.acquire().await.unwrap().forget();
			}
		}
		OwnerOpOutcome::Applied { answer, log_index }
	}

	async fn read_cut(&self) -> std::io::Result<u64> {
		let leader = self
			.leader()
			.filter(|_| self.leader_known())
			.ok_or_else(|| Error::new(ErrorKind::WouldBlock, "test: no leader is known"))?;
		let read = leader.ensure_linearizable().await.map_err(Error::other)?;
		Ok(read.map_or(0, |at| at.index))
	}

	async fn wait_applied(&self, index: u64, bound: Duration) -> std::io::Result<()> {
		self.nodes[0]
			.wait(Some(bound))
			.applied_index_at_least(Some(index), "the owner applied it")
			.await
			.map(drop)
			.map_err(Error::other)
	}

	fn leader_known(&self) -> bool {
		self.leader_known.load(Ordering::Acquire) && self.leader().is_some()
	}
}

/// Node 1's observer: the store that is open now. A member that restarts hears its ring again; the
/// fixtures reopen a store and leave the ring with the one they closed.
#[derive(Default)]
pub(super) struct ObserverRelay(std::sync::RwLock<Option<Arc<dyn TierObserver>>>);

impl ObserverRelay {
	pub(super) fn follow(&self, observer: Arc<dyn TierObserver>) {
		*self.0.write().unwrap() = Some(observer);
	}

	fn now(&self) -> Arc<dyn TierObserver> {
		self.0.read().unwrap().clone().expect("a store is observed")
	}
}

#[async_trait]
impl TierObserver for ObserverRelay {
	fn bind_tier_snapshot_source(&self, source: crate::consensus::TierSnapshotSource) {
		self.now().bind_tier_snapshot_source(source);
	}

	fn before_slab_retired(&self, slab: SlabRef, registry: &IncarnationRegistry, index: u64) {
		self.now().before_slab_retired(slab, registry, index);
	}

	fn before_tier_snapshot_install(
		&self,
		_index: Option<u64>,
		_registries: &BTreeMap<u32, IncarnationRegistry>,
	) -> std::io::Result<u64> {
		panic!("these rings install no snapshot")
	}

	async fn on_slab_tiered(
		&self,
		tier: &TieredSlab,
		registry: &IncarnationRegistry,
		index: u64,
		witness: crate::consensus::TierEventWitness,
	) -> std::io::Result<()> {
		let store = self.now();
		store.on_slab_tiered(tier, registry, index, witness).await
	}

	async fn on_slab_retired(
		&self,
		slab: SlabRef,
		registry: &IncarnationRegistry,
		index: u64,
	) -> std::io::Result<()> {
		self.now().on_slab_retired(slab, registry, index).await
	}

	async fn on_gc_removed(
		&self,
		remove: &crate::consensus::slab_ops::GcRemove,
		op_seq: u64,
		registry: &IncarnationRegistry,
		index: u64,
	) -> std::io::Result<()> {
		let store = self.now();
		store.on_gc_removed(remove, op_seq, registry, index).await
	}

	async fn on_incarnation_registry(
		&self,
		node: u32,
		registry: &IncarnationRegistry,
		index: u64,
	) -> std::io::Result<()> {
		let store = self.now();
		store.on_incarnation_registry(node, registry, index).await
	}

	async fn on_migrated_range_tombstone(
		&self,
		tombstone: &crate::consensus::MigratedRangeTombstone,
		index: u64,
	) -> std::io::Result<()> {
		let store = self.now();
		store.on_migrated_range_tombstone(tombstone, index).await
	}

	async fn on_lsm_compaction_committed(
		&self,
		commit: &CompactionCommit,
		registry: &IncarnationRegistry,
		index: u64,
	) -> std::io::Result<()> {
		let store = self.now();
		store
			.on_lsm_compaction_committed(commit, registry, index)
			.await
	}
}

/// A fixture whose ring can carry what ParentDecisions appends.
async fn in_new_logs<T>(fixture: impl Future<Output = T>) -> T {
	NEW_LOGS.scope(Default::default(), fixture).await
}

/// Turns the ring to ParentDecisions with node 1's signer bound, and makes node 2 lead.
async fn follow(
	cluster: &ControlCluster,
	mgr: &Arc<SlabManager>,
) -> (Arc<crate::storage::RaftCommitter>, Arc<ThroughLeader>) {
	let observer = crate::storage::ManagerTierObserver::new(mgr.clone());
	observer.bind_tier_snapshot_source(cluster.state_machines[0].tier_snapshot_source_for_test());
	cluster.relay.as_ref().unwrap().follow(Arc::new(observer));
	cluster.elect(2).await;
	let leader = &cluster.nodes[1];
	let read = leader.ensure_linearizable().await.unwrap();
	for (node, sm) in cluster.nodes.iter().zip(&cluster.state_machines) {
		node.wait(Some(Duration::from_secs(60)))
			.applied_index_at_least(read.map(|at| at.index), "every voter applied")
			.await
			.unwrap();
		let mut state = sm.state_snapshot().await;
		state.decisions = Some(Default::default());
		sm.seed_complete_snapshot_state_for_test(state).await;
	}
	// A reopened fixture store has a new key; the ring must know it to admit an encrypted pointer.
	seed_ring_keysets(&cluster.state_machines, &[mgr.as_ref()]).await;
	let owner = mgr.owner_ref().unwrap();
	let key = ed25519_dalek::SigningKey::from_bytes(&[0x39; 32]);
	let signer = crate::consensus::decisions::Signer {
		node: owner.node(),
		incarnation: owner.incarnation(),
	};
	let bound = leader
		.client_write(WendelonRequest::Decision(
			crate::consensus::decisions::DecisionCommand::BindSigner {
				signer,
				key: key.verifying_key().to_bytes(),
			},
		))
		.await
		.unwrap();
	cluster.nodes[0]
		.wait(Some(Duration::from_secs(60)))
		.applied_index_at_least(Some(bound.log_id.index), "the signer is bound here")
		.await
		.unwrap();
	assert!(
		cluster.state_machines[0]
			.read_state(move |state| state.decisions.as_ref().unwrap().signer_key(signer))
			.await
			.is_some(),
		"premise: the owner's signer is bound"
	);
	let ring = Arc::new(ThroughLeader {
		nodes: cluster.nodes.clone(),
		leader_known: AtomicBool::new(true),
		submitted: std::sync::Mutex::new(Vec::new()),
		cancels: AtomicU64::new(0),
		hold_cancel: std::sync::Mutex::new(None),
	});
	let committer = Arc::new(op_committer(cluster, 1).with_owner_authority(Some(
		crate::storage::sweeper::OwnerAuthority::new(key, ring.clone()),
	)));
	assert!(!committer.should_propose(), "premise: the owner follows");
	assert!(committer.may_offload(), "premise: it may offload");
	(committer, ring)
}

/// What keeps the store from serving: a reason against readiness (the ParentDecisions read
/// authority asks for the same), a refused append, a refused read.
async fn stops(mgr: &Arc<SlabManager>, attempt: u64) -> Vec<String> {
	let mut stops = Vec::new();
	if let Some(reason) = mgr.tier_authority_readiness_reason() {
		stops.push(format!("readiness: {reason}"));
	}
	let key = id(0x396);
	if let Err(error) = mgr
		.append_durable(tenant(), key, hlc(10_000 + attempt), b"after")
		.await
	{
		stops.push(format!("append: {error}"));
	}
	match mgr.lookup(tenant(), key) {
		Err(error) => stops.push(format!("lookup: {error}")),
		Ok(None) => stops.push("lookup: no row".into()),
		Ok(Some(location)) => match mgr.read(location).await {
			Ok(bytes) if bytes == b"after" => {}
			Ok(bytes) => stops.push(format!("read: other bytes {bytes:?}")),
			Err(error) => stops.push(format!("read: {error}")),
		},
	}
	stops
}

/// The store serves within [`PASSES`] of its own driver's passes, and `leader` leads throughout.
async fn assert_serves_under(
	leader: u32,
	cluster: &ControlCluster,
	mgr: &Arc<SlabManager>,
	driver: &crate::storage::op_driver::OpDriver,
	label: &str,
) {
	let mut seen = Vec::new();
	for attempt in 0..PASSES {
		mgr.tier_authority.notify_publication_change();
		let pass = driver.drive_once().await.map_err(|error| error.to_string());
		let stops = stops(mgr, attempt).await;
		assert_eq!(
			cluster.nodes[0].metrics().borrow().current_leader,
			Some(leader),
			"{label}: premise: the leader stays"
		);
		if stops.is_empty() {
			assert!(
				mgr.lsm_install_unresolved_for_test().is_empty(),
				"{label}: a job is still registered"
			);
			assert!(
				!mgr.tier_authority.deferred_open.load(Ordering::Acquire),
				"{label}: the open is still incomplete"
			);
			return;
		}
		seen.push((pass, stops));
		tokio::time::sleep(Duration::from_millis(25)).await;
	}
	panic!(
		"{label}: under node {leader}, the store does not serve after {PASSES} passes; the last: {:?}",
		seen.last().unwrap()
	);
}

struct Following {
	gc: ReopenedGc,
	ring: Arc<ThroughLeader>,
	driver: crate::storage::op_driver::OpDriver,
}

impl Following {
	async fn new(mut gc: ReopenedGc) -> Self {
		let (committer, ring) = follow(&gc.cluster, &gc.mgr).await;
		gc.plain = committer.clone();
		let driver = gc.driver(committer);
		Self { gc, ring, driver }
	}

	async fn serves(&self, label: &str) {
		assert_serves_under(2, &self.gc.cluster, &self.gc.mgr, &self.driver, label).await;
	}

	/// The slab with the row that [`stops`] wrote is published to an object store and handed off.
	async fn offloads_one_more_slab(&self, label: &str) {
		let mgr = &self.gc.mgr;
		let slab = mgr
			.lookup(tenant(), id(0x396))
			.unwrap()
			.expect("premise: the row is written")
			.slab_id;
		mgr.force_seal_active_for_test().await;
		let objects = fresh_dir("dc396-objects");
		let sm = &self.gc.cluster.state_machines[0];
		let sweeper = crate::storage::sweeper::SlabSweeper::new(
			mgr.clone(),
			Arc::new(LocalFsObjectStore::new(&*objects).unwrap()),
			self.gc.plain.clone(),
			sm.clone(),
			crate::storage::sweeper::SweeperConfig {
				max_plaintext_rewrites_per_pass: 0,
				max_dek_rewraps_per_pass: 0,
				..Default::default()
			},
		);
		let report = sweeper.sweep_once().await.unwrap();
		assert_eq!(report.failed, 0, "{label}: {report:?}");
		let slab = mgr.owner_ref().unwrap().slab(slab);
		assert!(
			sm.read_state(move |state| state.tiered_slabs.contains_key(&slab))
				.await,
			"{label}: slab {slab:?} is not offloaded: {report:?}"
		);
		self.driver.drive_once().await.unwrap();
	}

	async fn intents(&self) -> Vec<crate::storage::index::LsmInstallIntent> {
		let index = self.gc.mgr.require_op_index().unwrap();
		index.load_snapshot().await.unwrap().lsm_install_intents
	}
}

/// A store with one retired run, its ring, and node 1 leading.
async fn store_with_retired_run(tag: &str) -> ReopenedGc {
	let dir = fresh_dir(tag);
	let owner = DataDirectoryOwner::acquire_existing(&dir).unwrap();
	let mgr =
		SlabManager::initialize_new_store_with_owner(gc_owned_test_config(&dir), owner.clone())
			.await
			.unwrap();
	mgr.bind_control_node(FIXTURE_NODE).unwrap();
	let (slab_id, _key) = seed_small_retired_gc_slab(&mgr).await;
	let cluster = in_new_logs(control_cluster_observing(&[(1, &mgr)])).await;
	register_owner(&cluster.nodes[0], &mgr).await;
	seed_ring_keysets(&cluster.state_machines, &[&mgr]).await;
	let plain = Arc::new(op_committer(&cluster, 1));
	let faults = Arc::new(FaultyFileOps::new(dir.to_path_buf()).unwrap());
	ReopenedGc {
		dir,
		mgr,
		owner,
		cluster,
		slab_id,
		plain,
		faults,
	}
}

/// The owner loses the lead between its mark's preflight and the submission: the mark is durable
/// and no ring entry exists for it.
async fn mark_never_sent(tag: &str) -> ReopenedGc {
	let gc = store_with_retired_run(tag).await;
	gc.cluster.elect(2).await;
	let deposed = crate::storage::RaftCommitter::new(gc.cluster.nodes[0].clone())
		.with_state_machine(gc.cluster.state_machines[0].clone())
		.with_role_lost_after_preflight();
	gc.mgr
		.sweep_lsm_delete_pending_once_via_control_ring(&new_gc(&gc.mgr), &deposed)
		.await
		.expect_err("premise: a follower's mark is not appended");
	let rows = gc.rows().await;
	assert_eq!(
		rows.len(),
		2,
		"premise: the mark and its removal stand: {rows:?}"
	);
	gc
}

async fn assert_a_mark_never_sent_is_cancelled(reopen: bool) {
	let mut gc = mark_never_sent("dc396-mark").await;
	if reopen {
		gc = gc.reopen().await;
	}
	let node = Following::new(gc).await;
	node.serves("a mark never sent").await;
	assert!(node.intents().await.is_empty(), "its intent is closed");
	assert!(node.ring.cancels.load(Ordering::Acquire) >= 1);
	assert_eq!(node.ring.completes_sent(), 0, "nothing new was submitted");
	assert!(
		node.gc.original().exists(),
		"a cancelled mark removes nothing"
	);
	assert!(
		matches!(
			node.gc
				.mgr
				.compaction_manifest_snapshot()
				.run(node.gc.slab_id)
				.map(|run| run.state.clone()),
			Some(crate::storage::lsm::SlabState::Retired { .. })
		),
		"the run is retired again, as before the mark"
	);
	node.gc.close().await;
}

/// T2: a GC mark the deposed leader never sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_cancels_a_mark_it_never_sent() {
	assert_a_mark_never_sent_is_cancelled(false).await;
}

/// T4 of T2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_cancels_a_mark_it_never_sent_after_a_reopen() {
	assert_a_mark_never_sent_is_cancelled(true).await;
}

/// T2, decided: the mark applied and its answer was lost. The follower finishes it, and the
/// removal it reserved waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_finishes_a_mark_that_was_applied() {
	let gc = store_with_retired_run("dc396-mark-applied").await;
	let losing = LosesMarkResponse(gc.plain.clone());
	gc.mgr
		.sweep_lsm_delete_pending_once_via_control_ring(&new_gc(&gc.mgr), &losing)
		.await
		.expect_err("premise: the mark's answer is lost");
	let node = Following::new(gc).await;
	node.serves("a mark that was applied").await;
	assert!(node.intents().await.is_empty(), "its intent is closed");
	assert_eq!(node.ring.completes_sent(), 0, "nothing new was submitted");
	assert!(node.gc.original().exists(), "its removal has not begun");
	node.gc.finish("leading again").await;
	assert_eq!(node.ring.completes_sent(), 1, "the removal completes once");
	node.gc.close().await;
}

/// T3 and its reopened form: an undecided removal is taken to its run drop and no further, and
/// the lead completes it once. `sent` is whether its row already said it may have been submitted.
async fn assert_an_undecided_removal_waits_for_the_lead(gc: ReopenedGc, sent: bool, label: &str) {
	let node = Following::new(gc).await;
	node.serves(label).await;
	let rows = node.gc.rows().await;
	let [row] = rows.as_slice() else {
		panic!("{label}: exactly the removal waits: {rows:?}");
	};
	assert!(
		matches!(row.command(), SlabCommand::GcRemove(_))
			&& matches!(row.progress(), Some(OpProgress::RunDropped(Some(_)))),
		"{label}: the removal waits at its run drop: {row:?}"
	);
	assert_eq!(
		matches!(row, LoadedOp::Submittable(_)),
		sent,
		"{label}: a row that was not sent does not say it may have been: {row:?}"
	);
	assert!(node.intents().await.is_empty(), "{label}: its intent went");
	assert!(!node.gc.original().exists(), "{label}: the original");
	assert!(node.gc.entry().exists(), "{label}: the quarantined file");
	assert_eq!(node.ring.completes_sent(), 0, "{label}: no Complete");
	node.offloads_one_more_slab(label).await;
	assert_eq!(
		node.gc.rows().await,
		rows,
		"{label}: the removal waits as before"
	);
	node.gc.finish(label).await;
	assert_eq!(
		node.ring.completes_sent(),
		1,
		"{label}: the Complete went once"
	);
	node.gc.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_a_removal_that_recorded_nothing() {
	let gc = in_new_logs(gc_cut_before_it_recorded()).await;
	assert_an_undecided_removal_waits_for_the_lead(gc, false, "nothing recorded").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_a_removal_that_recorded_nothing_after_a_reopen() {
	let gc = in_new_logs(gc_cut_before_it_recorded())
		.await
		.reopen()
		.await;
	assert_an_undecided_removal_waits_for_the_lead(gc, false, "nothing recorded, reopened").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_a_removal_reopened_before_its_unlink() {
	let gc = in_new_logs(reopen_gc_at(GcStop::BeforeUnlink)).await;
	assert_an_undecided_removal_waits_for_the_lead(gc, false, "before its unlink").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_a_removal_reopened_after_its_unlink() {
	let gc = in_new_logs(reopen_gc_at(GcStop::AfterUnlink)).await;
	assert_an_undecided_removal_waits_for_the_lead(gc, false, "after its unlink").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_a_removal_reopened_at_its_run_drop() {
	let gc = in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await;
	assert_an_undecided_removal_waits_for_the_lead(gc, false, "at its run drop").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_a_removal_reopened_before_its_complete_was_sent() {
	let gc = in_new_logs(reopen_gc_at(GcStop::CompleteUnsent)).await;
	assert_an_undecided_removal_waits_for_the_lead(gc, true, "its Complete unsent").await;
}

/// A removal the ring has completed needs nothing from the lead: the follower ends it.
async fn assert_a_completed_removal_is_finished(stop: GcStop) {
	let node = Following::new(in_new_logs(reopen_gc_at(stop)).await).await;
	node.serves(&format!("{stop:?}")).await;
	node.gc.assert_finished(stop).await;
	assert_eq!(node.ring.completes_sent(), 0, "{stop:?}: nothing submitted");
	node.gc.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_finishes_a_completed_removal_whose_answer_was_lost() {
	assert_a_completed_removal_is_finished(GcStop::CompleteAppliedAnswerLost).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_finishes_a_completed_removal_before_its_purge() {
	assert_a_completed_removal_is_finished(GcStop::PurgeAuthorizedEntryPresent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_finishes_a_completed_removal_after_its_purge() {
	assert_a_completed_removal_is_finished(GcStop::PurgeAuthorizedEntryGone).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_finishes_a_completed_removal_that_recorded_its_purge() {
	assert_a_completed_removal_is_finished(GcStop::Purged).await;
}

/// T8: a removal that is only reserved, its mark handed off. It holds nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_a_removal_only_reserved() {
	let node = Following::new(in_new_logs(reopen_gc_at(GcStop::MarkHandedOff)).await).await;
	let before = node.gc.rows().await;
	node.serves("a removal only reserved").await;
	assert_eq!(node.gc.rows().await, before, "the removal is not begun");
	assert!(node.gc.original().exists(), "nor its file touched");
	node.gc.close().await;
}

/// On every voter, the slab's claim is another job's: a Complete of its own job is refused.
async fn claimed_by_another_job(node: &Following, slab: SlabId) {
	let slab = node.gc.mgr.owner_ref().unwrap().slab(slab);
	for sm in &node.gc.cluster.state_machines {
		let mut state = sm.state_snapshot().await;
		let claimed = &mut state.slab_terminal.get_mut(&slab.owner()).unwrap().claimed;
		let held = claimed.insert(slab.local_id(), CompactionJobId::new(0x398));
		assert!(held.is_some(), "premise: the slab is claimed");
		sm.seed_complete_snapshot_state_for_test(state).await;
	}
}

/// The removal's Complete as its row holds it, sent while node 1 leads and its store does not run.
async fn complete_decided_elsewhere(node: &Following) -> crate::storage::sweeper::VerifiedReceipt {
	use crate::storage::TierCommitter;
	let rows = node.gc.rows().await;
	let [LoadedOp::Submittable(ticket)] = rows.as_slice() else {
		panic!("premise: one removal, marked for its submission: {rows:?}");
	};
	node.gc.cluster.elect(1).await;
	let receipt = node.gc.plain.submit_op(ticket).await.unwrap();
	node.gc.cluster.elect(2).await;
	receipt
}

/// DC-398: a dropped run that this open confirmed stopped holding the reopen fence while its
/// Complete was undecided. Refused after that, it holds the fence again, as it does on a store
/// that never followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmed_removal_whose_complete_is_refused_holds_the_reopen_fence_again() {
	use crate::storage::sweeper::VerifiedReceipt;
	let node = Following::new(in_new_logs(reopen_gc_at(GcStop::CompleteUnsent)).await).await;
	node.serves("the removal undecided").await;
	assert!(!node.gc.mgr.raw_op_fence(), "premise: the fence was lifted");
	claimed_by_another_job(&node, node.gc.slab_id).await;
	let receipt = complete_decided_elsewhere(&node).await;
	assert!(
		matches!(receipt, VerifiedReceipt::Rejected { .. }),
		"premise: the Complete is refused: {receipt:?}"
	);
	let sent = node.ring.completes_sent();
	for attempt in 0..3 {
		let pass = node.driver.drive_once().await;
		assert!(pass.is_err(), "pass {attempt}: the refusal is reported");
		assert!(
			node.gc.mgr.raw_op_fence(),
			"pass {attempt}: the reopen fence stands again: {pass:?}"
		);
	}
	let stops = stops(&node.gc.mgr, 1_000).await;
	assert!(
		stops.iter().any(|stop| stop.starts_with("readiness: ")),
		"the store is not ready: {stops:?}"
	);
	assert_eq!(node.gc.rows().await.len(), 1, "the row stays");
	assert!(node.gc.entry().exists(), "and the quarantined file");
	assert_eq!(
		node.ring.completes_sent(),
		sent,
		"the follower sent nothing"
	);
	node.gc.close().await;
}

/// DC-398, the other order: the refusal is read before the fence was lifted past the removal, and
/// it is not lifted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmed_removal_refused_before_the_fence_is_lifted_keeps_it() {
	let node = Following::new(in_new_logs(reopen_gc_at(GcStop::CompleteUnsent)).await).await;
	let mgr = &node.gc.mgr;
	mgr.recover_abandoned_removals(node.gc.plain.as_ref())
		.await
		.unwrap();
	let seq = node.gc.rows().await[0].key().op_seq;
	assert!(
		mgr.tier_authority.dropped_run_is_confirmed(seq) && mgr.raw_op_fence(),
		"premise: confirmed, and the fence not lifted yet"
	);
	claimed_by_another_job(&node, node.gc.slab_id).await;
	complete_decided_elsewhere(&node).await;
	for attempt in 0..3 {
		let pass = node.driver.drive_once().await;
		assert!(pass.is_err(), "pass {attempt}: the refusal is reported");
		assert!(mgr.raw_op_fence(), "pass {attempt}: {pass:?}");
	}
	node.gc.close().await;
}

/// DC-398: the node leads again and its own send of the Complete is refused, of an output cleanup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmed_cleanup_refused_when_the_lead_returns_holds_the_reopen_fence_again() {
	let (node, slab) = cleanup_at_its_run_drop().await;
	node.serves("the cleanup undecided").await;
	assert!(!node.gc.mgr.raw_op_fence(), "premise: the fence was lifted");
	claimed_by_another_job(&node, slab).await;
	node.gc.cluster.elect(1).await;
	for attempt in 0..3 {
		let pass = node.driver.drive_once().await;
		assert!(pass.is_err(), "pass {attempt}: the refusal is reported");
		assert!(node.gc.mgr.raw_op_fence(), "pass {attempt}: {pass:?}");
	}
	assert_eq!(node.ring.completes_sent(), 1, "it was sent once");
	assert!(!no_cleanup_entries(&node.gc.dir), "its file is kept");
	node.gc.close().await;
}

/// DC-398: a removal that was never sent. While the node follows, its confirmed row is not read
/// again. Leading again it finds the claim gone, and the fence stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmed_removal_never_sent_whose_claim_is_gone_holds_the_reopen_fence_again() {
	let node = Following::new(in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await).await;
	node.serves("the removal undecided").await;
	assert!(!node.gc.mgr.raw_op_fence(), "premise: the fence was lifted");
	claimed_by_another_job(&node, node.gc.slab_id).await;
	let rows = node.gc.rows().await;
	assert!(
		matches!(rows.as_slice(), [LoadedOp::Reserved(_)]),
		"premise: never sent: {rows:?}"
	);
	node.gc.cluster.elect(1).await;
	for attempt in 0..3 {
		let pass = node.driver.drive_once().await;
		assert!(pass.is_err(), "pass {attempt}: the lost claim is reported");
		assert!(node.gc.mgr.raw_op_fence(), "pass {attempt}: {pass:?}");
	}
	assert_eq!(node.ring.completes_sent(), 0, "nothing was sent");
	assert!(node.gc.entry().exists(), "the quarantined file is kept");
	node.gc.close().await;
}

/// What happens to a quarantined file after a follower confirmed its row.
#[derive(Clone, Copy, Debug)]
enum FileLoss {
	Gone,
	/// The same length, other bytes.
	Altered,
}

fn lose(entry: &Path, loss: FileLoss) {
	match loss {
		FileLoss::Gone => std::fs::remove_file(entry).unwrap(),
		FileLoss::Altered => {
			let mut bytes = std::fs::read(entry).unwrap();
			bytes[0] ^= 0xff;
			std::fs::write(entry, &bytes).unwrap();
		}
	}
}

/// DC-398: a confirmation speaks for its moment. The node leads again, and the file it was made
/// for is lost: nothing is sent, and the fence stands as on a store that led all along.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmed_row_whose_file_is_lost_when_the_lead_returns_holds_the_reopen_fence_again() {
	for loss in [FileLoss::Gone, FileLoss::Altered] {
		let gc = in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await;
		let entry = gc.entry();
		let removal = (Following::new(gc).await, entry, "a removal");
		let (node, _) = cleanup_at_its_run_drop().await;
		let entry = std::fs::read_dir(&*node.gc.dir)
			.unwrap()
			.map(|entry| entry.unwrap().path())
			.find(|path| {
				let name = path.file_name().unwrap().to_string_lossy();
				name.starts_with("gc-quarantine-")
			})
			.expect("premise: its entry");
		for (node, entry, label) in [removal, (node, entry, "an output cleanup")] {
			let label = format!("{label}, {loss:?}");
			node.serves(&label).await;
			assert!(
				!node.gc.mgr.raw_op_fence(),
				"{label}: premise: the fence was lifted"
			);
			lose(&entry, loss);
			node.gc.cluster.elect(1).await;
			for attempt in 0..3 {
				let pass = node.driver.drive_once().await;
				assert!(pass.is_err(), "{label}, pass {attempt}: it is reported");
				assert!(
					node.gc.mgr.raw_op_fence(),
					"{label}, pass {attempt}: {pass:?}"
				);
			}
			assert_eq!(node.ring.completes_sent(), 0, "{label}: nothing was sent");
			node.gc.close().await;
		}
	}
}

/// DC-398: the file cannot be found for a while. The fence stands meanwhile, and falls again once
/// the file is back, whether the node still leads or follows again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_that_is_back_lifts_the_reopen_fence_again() {
	for leads_on in [true, false] {
		let label = format!("leads on: {leads_on}");
		let stop = GcStop::RunDroppedReserved;
		let node = Following::new(in_new_logs(reopen_gc_at(stop)).await).await;
		node.serves(&label).await;
		assert!(
			!node.gc.mgr.raw_op_fence(),
			"{label}: premise: the fence was lifted"
		);
		let (entry, aside) = (node.gc.entry(), node.gc.dir.join("aside"));
		std::fs::rename(&entry, &aside).unwrap();
		node.gc.cluster.elect(1).await;
		let pass = node.driver.drive_once().await;
		assert!(pass.is_err(), "{label}: it is reported");
		assert!(node.gc.mgr.raw_op_fence(), "{label}: {pass:?}");
		std::fs::rename(&aside, &entry).unwrap();
		if leads_on {
			for _ in 0..PASSES {
				if node.driver.drive_once().await.is_ok() && node.gc.rows().await.is_empty() {
					break;
				}
			}
			node.gc.assert_finished(stop).await;
			assert_eq!(node.ring.completes_sent(), 1, "{label}: sent once");
		} else {
			node.gc.cluster.elect(2).await;
			node.serves(&label).await;
			assert_eq!(node.ring.completes_sent(), 0, "{label}: nothing was sent");
			assert!(entry.exists(), "{label}: the file is kept");
		}
		assert!(!node.gc.mgr.raw_op_fence(), "{label}: the fence fell again");
		node.gc.close().await;
	}
}

/// DC-398: the file is read whole and is gone when its name is compared, just before the send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_lost_just_before_the_send_holds_the_reopen_fence_again() {
	let stop = GcStop::RunDroppedReserved;
	let node = Following::new(in_new_logs(reopen_gc_at(stop)).await).await;
	node.serves("the removal undecided").await;
	assert!(!node.gc.mgr.raw_op_fence(), "premise: the fence was lifted");
	node.gc.cluster.elect(1).await;
	let (entered, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
	*node
		.gc
		.mgr
		.continuity_test_holds
		.cleanup_validated_hold
		.lock()
		.unwrap() = Some((5, entered.clone(), release.clone()));
	let lost = async {
		let permit = tokio::time::timeout(Duration::from_secs(60), entered.acquire()).await;
		permit
			.expect("premise: it reached the send")
			.unwrap()
			.forget();
		std::fs::remove_file(node.gc.entry()).unwrap();
		release.close();
	};
	let (pass, ()) = tokio::join!(node.driver.drive_once(), lost);
	assert!(pass.is_err(), "it is reported");
	assert!(node.gc.mgr.raw_op_fence(), "{pass:?}");
	assert_eq!(node.ring.completes_sent(), 0, "nothing was sent");
	node.gc.close().await;
}

/// DC-398: from the send on, the removal is no longer one that nothing can have decided.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_sent_by_the_returned_lead_is_no_longer_confirmed() {
	let node = Following::new(in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await).await;
	node.serves("the removal undecided").await;
	let mgr = &node.gc.mgr;
	let seq = node.gc.rows().await[0].key().op_seq;
	assert!(
		mgr.tier_authority.dropped_run_is_confirmed(seq),
		"premise: the follower confirmed it"
	);
	node.gc.cluster.elect(1).await;
	let deposed = crate::storage::RaftCommitter::new(node.gc.cluster.nodes[0].clone())
		.with_state_machine(node.gc.cluster.state_machines[0].clone())
		.with_role_lost_after_preflight();
	mgr.recover_abandoned_removals(&deposed)
		.await
		.expect_err("premise: its answer is not known");
	let rows = node.gc.rows().await;
	assert!(
		matches!(rows.as_slice(), [LoadedOp::Submittable(_)]),
		"premise: marked for its submission: {rows:?}"
	);
	assert!(!mgr.tier_authority.dropped_run_is_confirmed(seq));
	node.gc.close().await;
}

/// A store that was not reopened holds no reopen fence for a contradicted removal, whether it
/// followed or not. A control: it holds without the change too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_contradicted_removal_of_a_store_that_was_not_reopened_raises_no_reopen_fence() {
	let node = Following::new(in_new_logs(gc_cut_before_it_recorded()).await).await;
	node.serves("the removal undecided").await;
	assert!(!node.gc.mgr.raw_op_fence(), "premise: no open raised it");
	claimed_by_another_job(&node, node.gc.slab_id).await;
	node.gc.cluster.elect(1).await;
	let pass = node.driver.drive_once().await;
	assert!(pass.is_err(), "the contradiction is reported");
	assert!(!node.gc.mgr.raw_op_fence(), "{pass:?}");
	node.gc.close().await;
}

/// The other answer, as late: the Complete is applied after the follower confirmed the removal,
/// and the follower ends it. A control: it holds without the change too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmed_removal_whose_complete_is_applied_late_is_finished_by_the_follower() {
	use crate::storage::sweeper::VerifiedReceipt;
	let node = Following::new(in_new_logs(reopen_gc_at(GcStop::CompleteUnsent)).await).await;
	node.serves("the removal undecided").await;
	let receipt = complete_decided_elsewhere(&node).await;
	assert!(
		matches!(receipt, VerifiedReceipt::Applied { .. }),
		"premise: the Complete is applied: {receipt:?}"
	);
	let sent = node.ring.completes_sent();
	node.serves("the removal applied late").await;
	node.gc
		.assert_finished(GcStop::CompleteAppliedAnswerLost)
		.await;
	assert_eq!(
		node.ring.completes_sent(),
		sent,
		"the follower sent nothing"
	);
	assert!(!node.gc.mgr.raw_op_fence());
	node.gc.close().await;
}

/// T11: at the run drop, a quarantined file that is not the recorded one, or is gone, keeps the
/// reopen fence. A control: it holds without the change too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_stays_fenced_when_the_quarantined_file_is_not_the_recorded_one() {
	for gone in [false, true] {
		let gc = in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await;
		if gone {
			std::fs::remove_file(gc.entry()).unwrap();
		} else {
			let mut bytes = std::fs::read(gc.entry()).unwrap();
			bytes[0] ^= 0xff;
			std::fs::write(gc.entry(), &bytes).unwrap();
		}
		let node = Following::new(gc).await;
		let before = node.gc.rows().await;
		for attempt in 0..3 {
			let _ = node.driver.drive_once().await;
			let stops = stops(&node.gc.mgr, attempt).await;
			assert!(
				node.gc.mgr.raw_op_fence(),
				"gone {gone}: the reopen fence stands: {stops:?}"
			);
			assert!(
				stops.iter().any(|stop| stop.starts_with("readiness: ")),
				"gone {gone}: the store is not ready, nor a read authority: {stops:?}"
			);
		}
		assert_eq!(node.gc.rows().await, before, "gone {gone}: the row moved");
		assert_eq!(node.ring.completes_sent(), 0);
		node.gc.close().await;
	}
}

async fn assert_the_fence_stands(node: &Following, label: &str) {
	let before = node.gc.rows().await;
	for attempt in 0..3 {
		let _ = node.driver.drive_once().await;
		let stops = stops(&node.gc.mgr, attempt).await;
		assert!(node.gc.mgr.raw_op_fence(), "{label}: {stops:?}");
		assert!(
			stops.iter().any(|stop| stop.starts_with("readiness: ")),
			"{label}: the store is not ready: {stops:?}"
		);
	}
	assert_eq!(node.gc.rows().await, before, "{label}: the row moved");
	assert_eq!(node.ring.completes_sent(), 0, "{label}");
}

/// T11: so does a claim that another job holds, of a removal and of an output cleanup. A control.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_stays_fenced_when_the_claim_is_another_jobs() {
	let gc = in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await;
	let slab = gc.slab_id;
	let removal = (Following::new(gc).await, slab, "a removal");
	let (node, slab) = cleanup_at_its_run_drop().await;
	for (node, slab, label) in [removal, (node, slab, "an output cleanup")] {
		let sm = &node.gc.cluster.state_machines[0];
		let slab = node.gc.mgr.owner_ref().unwrap().slab(slab);
		let mut state = sm.state_snapshot().await;
		let claimed = &mut state.slab_terminal.get_mut(&slab.owner()).unwrap().claimed;
		let held = claimed.insert(slab.local_id(), CompactionJobId::new(0x396));
		assert!(held.is_some(), "{label}: premise: the slab is claimed");
		sm.seed_complete_snapshot_state_for_test(state).await;
		assert_the_fence_stands(&node, label).await;
		node.gc.close().await;
	}
}

/// T11: so does an original that is still there, though its run is dropped. A control.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_stays_fenced_when_the_original_is_still_there() {
	let gc = in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await;
	std::fs::hard_link(gc.entry(), gc.original()).unwrap();
	let node = Following::new(gc).await;
	assert_the_fence_stands(&node, "the original is there").await;
	node.gc.close().await;
}

/// So does a completed removal whose quarantined file is not the recorded one: it is not purged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_stays_fenced_when_the_file_to_purge_is_not_the_recorded_one() {
	let gc = in_new_logs(reopen_gc_at(GcStop::PurgeAuthorizedEntryPresent)).await;
	let mut bytes = std::fs::read(gc.entry()).unwrap();
	bytes[0] ^= 0xff;
	std::fs::write(gc.entry(), &bytes).unwrap();
	let node = Following::new(gc).await;
	assert_the_fence_stands(&node, "another file to purge").await;
	assert_eq!(std::fs::read(node.gc.entry()).unwrap(), bytes, "it is kept");
	node.gc.close().await;
}

/// A claim the deposed leader lost to a tier, its Complete's Cancel sent and the answer lost: the
/// follower asks again, ends both operations, and acknowledges them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_ends_a_claim_it_lost_to_a_tier() {
	let (_dirs, mgr, cluster, _watching) = in_new_logs(rejected_claim_fixture("dc396-claim")).await;
	let index = mgr.require_op_index().unwrap();
	let before = index
		.load_rejected_claims()
		.await
		.unwrap()
		.remove(0)
		.pre_run;
	let (committer, ring) = follow(&cluster, &mgr).await;
	let driver = op_driver(&cluster, &mgr, committer);
	driver.drive_once().await.unwrap();
	// The tier that won waited for the claim to end: the store's own retry applies it, on its
	// backoff, as on a leader.
	tokio::time::timeout(Duration::from_secs(30), async {
		while !mgr.unapplied_tier_pointers.is_empty() {
			tokio::time::sleep(Duration::from_millis(25)).await;
		}
	})
	.await
	.expect("the tier that won is applied");
	assert_serves_under(2, &cluster, &mgr, &driver, "a lost claim").await;
	assert!(
		index.load_rejected_claims().await.unwrap().is_empty(),
		"the claim is ended"
	);
	assert_eq!(
		ring.cancels.load(Ordering::Acquire),
		1,
		"its Complete's Cancel is asked again"
	);
	assert_eq!(ring.completes_sent(), 0, "and the Complete never sent");
	assert_eq!(
		mgr.compaction_manifest_snapshot().run(before.slab_id),
		Some(&before),
		"the run is as before the mark"
	);
	driver.drive_once().await.unwrap();
	assert!(
		index.load_ack_pending().await.unwrap().is_empty(),
		"what ended is acknowledged"
	);
}

/// A retirement held for an install that has ended since. With `own_row` its operation's row still
/// stands beside it; without, only what the store owes brings it back.
async fn assert_a_held_retirement_is_applied(own_row: bool) {
	let fix = in_new_logs(install_over_tiered_input(
		ControlLsmInstallCut::AfterAcceptance,
	))
	.await;
	let (mgr, pointer) = (&fix.mgr, &fix.pointer);
	let index = mgr.require_op_index().unwrap();
	let retire = propose_held_retirement(mgr, &fix.plain, pointer).await;
	assert_retirement_held(mgr, pointer, fix.key, retire).await;
	if !own_row {
		let rows = index.load_op_intents().await.unwrap();
		let row = rows.iter().find(|op| op.key() == retire).unwrap();
		index.hand_off_op(retire, row.digest(), None).await.unwrap();
	}
	fix.release.add_permits(8);
	fix.task.await.unwrap().unwrap();
	assert_eq!(
		mgr.tier_pointer(pointer.slab_id).await.as_ref(),
		Some(pointer),
		"premise: it is still held"
	);
	let (committer, ring) = follow(&fix.cluster, mgr).await;
	let driver = op_driver(&fix.cluster, mgr, committer);
	assert_serves_under(2, &fix.cluster, mgr, &driver, "a held retirement").await;
	assert!(
		mgr.tier_pointer(pointer.slab_id).await.is_none(),
		"it applied"
	);
	assert!(index.load_deferred_retirements().await.unwrap().is_empty());
	let rows = index.load_op_intents().await.unwrap();
	assert!(
		rows.iter().all(|op| op.key() != retire),
		"and is handed off"
	);
	assert!(
		ring.submitted.lock().unwrap().is_empty(),
		"nothing new was submitted"
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_applies_a_retirement_held_for_an_install() {
	assert_a_held_retirement_is_applied(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_applies_a_held_retirement_that_has_no_operation_row() {
	assert_a_held_retirement_is_applied(false).await;
}

/// So does a store that another has replaced, of a removal and of an output cleanup: what the ring
/// still holds under its name grants it nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_stays_fenced_when_another_store_has_replaced_it() {
	let gc = in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await;
	let removal = (Following::new(gc).await, "a removal");
	let cleanup = (cleanup_at_its_run_drop().await.0, "an output cleanup");
	for (node, label) in [removal, cleanup] {
		let sm = &node.gc.cluster.state_machines[0];
		let owner = node.gc.mgr.owner_ref().unwrap();
		let mut state = sm.state_snapshot().await;
		let registry = state.incarnations.get_mut(&owner.node()).unwrap();
		assert_eq!(
			registry.current,
			Some(owner.incarnation()),
			"{label}: premise"
		);
		registry.current = Some(crate::consensus::StoreIncarnation::from_raw(0x396));
		registry.retired.insert(owner.incarnation());
		sm.seed_complete_snapshot_state_for_test(state).await;
		assert_the_fence_stands(&node, label).await;
		node.gc.close().await;
	}
}

/// So does a run that is still in the manifest, though its drop is recorded. A control.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_stays_fenced_when_the_run_is_still_there() {
	let gc = in_new_logs(reopen_gc_at(GcStop::RunDroppedReserved)).await;
	let node = Following::new(gc).await;
	let slab_id = node.gc.slab_id;
	let manifest = node.gc.mgr.compaction_manifest_snapshot();
	assert!(
		manifest.run(slab_id).is_none(),
		"premise: its run is dropped"
	);
	recover_rwlock_write(&node.gc.mgr.compaction_manifest, "compaction_manifest").insert_live_run(
		LsmRunSummary::new(
			slab_id,
			CompactionLevelIndex::L0,
			hlc(1),
			hlc(1),
			ByteCount::new(1),
			RowCount::new(1),
			manifest.manifest_epoch,
		),
	);
	assert_the_fence_stands(&node, "the run is there").await;
	node.gc.close().await;
}

/// T9: with no leader known nothing is cancelled and nothing moves; once one is, the store serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_waits_until_a_leader_is_known() {
	let node = Following::new(mark_never_sent("dc396-no-leader").await).await;
	node.ring.leader_known.store(false, Ordering::Release);
	let before = node.gc.rows().await;
	for _ in 0..3 {
		let pass = node.driver.drive_once().await;
		pass.expect("the pass ends before it asks the ring anything");
	}
	assert_eq!(node.gc.rows().await, before, "no row moved");
	assert_eq!(node.ring.cancels.load(Ordering::Acquire), 0);
	node.ring.leader_known.store(true, Ordering::Release);
	node.serves("a leader is known again").await;
	node.gc.close().await;
}

/// T10: the lead comes back while the follower's Cancel is on its way back. The job is resolved
/// once, and a later sweep removes the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lead_that_returns_during_the_followers_pass_resolves_the_mark_once() {
	assert_a_returning_lead_resolves_the_mark_once(false).await;
}

/// The same, and the leader's own pass runs while the follower's still holds the operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaders_pass_that_meets_the_followers_pass_leaves_the_mark_to_it() {
	assert_a_returning_lead_resolves_the_mark_once(true).await;
}

async fn assert_a_returning_lead_resolves_the_mark_once(passes_meet: bool) {
	let node = Following::new(mark_never_sent("dc396-lead-returns").await).await;
	let (reached, release) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
	*node.ring.hold_cancel.lock().unwrap() = Some((reached.clone(), release.clone()));
	let Following { gc, ring, driver } = node;
	let driver = Arc::new(driver);
	let pass = {
		let driver = driver.clone();
		tokio::spawn(async move { driver.drive_once().await })
	};
	tokio::time::timeout(Duration::from_secs(20), reached.acquire())
		.await
		.expect("the follower's pass sends a Cancel")
		.unwrap()
		.forget();
	gc.cluster.elect(1).await;
	if passes_meet {
		let before = gc.rows().await;
		let _ = tokio::time::timeout(Duration::from_secs(20), driver.drive_once())
			.await
			.expect("the leader's pass does not wait for the follower's");
		assert_eq!(gc.rows().await, before, "the held rows stay");
		assert_eq!(ring.cancels.load(Ordering::Acquire), 1, "one Cancel");
	}
	release.add_permits(1);
	let _ = tokio::time::timeout(Duration::from_secs(60), pass)
		.await
		.expect("the pass ends")
		.unwrap();
	gc.finish("the lead returned").await;
	assert_eq!(ring.completes_sent(), 1, "one removal, completed once");
	gc.close().await;
}

/// A retirement that was never sent, on a reopened store.
async fn retirement_never_sent() -> Following {
	let gc = store_with_retired_run("dc396-retire").await;
	let retire = SlabCommand::Retire(crate::consensus::slab_ops::RetireOp {
		slab: gc.mgr.owner_ref().unwrap().slab(gc.slab_id),
		expected: crate::consensus::slab_ops::TierGeneration {
			l2_uri: "never-published".into(),
			payload_hash: [0; 32],
			is_encrypted: false,
			tenant_id: None,
			tenant_kek_id: None,
			stats_format_version: None,
			stats_block_len: None,
			stats_block_hash128: None,
		},
		certified: None,
	});
	let index = gc.mgr.require_op_index().unwrap();
	index.allocate_ops(vec![retire], None).await.unwrap();
	let gc = gc.reopen().await;
	let open = gc.mgr.startup_op_fence_witness_for_test().unwrap();
	assert!(open.fenced, "premise: the open fenced on it: {open:?}");
	Following::new(gc).await
}

/// T6: a retirement the deposed leader never sent raises the reopen fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_cancels_a_retirement_it_never_sent_after_a_reopen() {
	let node = retirement_never_sent().await;
	node.serves("a retirement never sent").await;
	assert!(node.ring.cancels.load(Ordering::Acquire) >= 1);
	assert!(
		node.ring.submitted.lock().unwrap().is_empty(),
		"nothing new was submitted"
	);
	node.gc.close().await;
}

/// The cleanup of an abandoned output, stopped at its run drop, on a reopened store.
async fn cleanup_at_its_run_drop() -> (Following, SlabId) {
	use crate::storage::index::OpTxnCut;
	let gc = store_with_retired_run("dc396-cleanup").await;
	let driver = gc.driver(gc.plain.clone());
	let slab = abandoned_output_for_cleanup(&gc.dir, &gc.mgr, &driver, true).await;
	// Past the claim's handoff, before the transition to submission.
	gc.mgr
		.require_op_index()
		.unwrap()
		.cut_nth_op_txn(4, OpTxnCut::BeforeCommit);
	let _ = driver.drive_once().await;
	drop(driver);
	let gc = gc.reopen().await;
	let open = gc.mgr.startup_op_fence_witness_for_test().unwrap();
	assert!(open.fenced, "premise: the open fenced on it: {open:?}");
	(Following::new(gc).await, slab)
}

/// DC-398: a cleanup's Complete that the ring holds as Cancelled, while its row says that the
/// disposal began. No workflow leaves that, so the row and its Cancel are made by hand here. A
/// follower reports it, as the lead does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_reports_a_begun_cleanup_whose_complete_is_cancelled() {
	use crate::consensus::slab_ops::SlabRejection;
	use crate::storage::TierCommitter;
	use crate::storage::index::{OpPhase, OpTxnCut};
	use crate::storage::sweeper::VerifiedReceipt;
	let gc = in_new_logs(store_with_retired_run("dc398-cancelled")).await;
	let driver = gc.driver(gc.plain.clone());
	abandoned_output_for_cleanup(&gc.dir, &gc.mgr, &driver, true).await;
	let index = gc.mgr.require_op_index().unwrap();
	// Past `QuarantineRecorded`, the run drop's own commit lost.
	index.cut_nth_op_txn(2, OpTxnCut::BeforeCommit);
	let _ = driver.drive_once().await;
	drop(driver);
	let begun = |row: &&LoadedOp| {
		matches!(row.command(), SlabCommand::Complete(_))
			&& matches!(row.progress(), Some(OpProgress::QuarantineRecorded(_)))
	};
	let rows = gc.rows().await;
	let seq = rows.iter().find(begun).expect("premise: it began").key();
	index
		.force_op_row_for_test(seq.op_seq, |row| row.phase = OpPhase::MayBeSubmitted)
		.await
		.unwrap();
	let rows = gc.rows().await;
	let Some(LoadedOp::Submittable(complete)) = rows.iter().find(begun) else {
		panic!("premise: marked for its submission: {rows:?}");
	};
	let receipt = gc.plain.cancel_op(complete).await.unwrap();
	assert!(
		matches!(
			receipt,
			VerifiedReceipt::Rejected {
				reason: SlabRejection::Cancelled,
				..
			}
		),
		"premise: {receipt:?}"
	);
	let node = Following::new(gc).await;
	for attempt in 0..3 {
		let pass = format!("{:?}", node.driver.drive_once().await);
		assert!(
			pass.contains("Complete was rejected Cancelled"),
			"pass {attempt}: {pass}"
		);
		assert!(!node.gc.mgr.raw_op_fence(), "pass {attempt}: {pass}");
	}
	assert_eq!(node.ring.completes_sent(), 0);
	node.gc.close().await;
}

/// T7: the cleanup of an abandoned output, stopped at its run drop, raises the reopen fence too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_serves_with_an_output_cleanup_reopened_at_its_run_drop() {
	let (node, slab) = cleanup_at_its_run_drop().await;
	node.serves("an output cleanup at its run drop").await;
	let rows = node.gc.rows().await;
	assert!(
		matches!(
			rows.as_slice(),
			[row @ LoadedOp::Reserved(_)]
				if matches!(row.command(), SlabCommand::Complete(_))
					&& matches!(row.progress(), Some(OpProgress::RunDropped(Some(_))))
		),
		"the cleanup waits, unsent, at its run drop: {rows:?}"
	);
	assert!(!no_cleanup_entries(&node.gc.dir), "its file is kept");
	assert_eq!(node.ring.completes_sent(), 0);
	node.gc.cluster.elect(1).await;
	drive_until_id_ends(&node.gc.mgr, &node.driver, slab).await;
	assert_eq!(node.ring.completes_sent(), 1, "completed once");
	node.gc.close().await;
}

/// T1 and T5 on a reopened store: an install stopped at `cut`. Its keys read once either way, and
/// `published` says whether from the outputs.
async fn assert_an_install_is_resolved(cut: ControlLsmInstallCut, published: bool, leader: u32) {
	let mut install = in_new_logs(reopen_install_at(cut)).await;
	let (committer, ring) = follow(&install.cluster, &install.mgr).await;
	install.plain = committer.clone();
	if leader != 2 {
		install.cluster.elect(leader).await;
	}
	let driver = op_driver(&install.cluster, &install.mgr, committer);
	let label = format!("{cut:?}");
	assert_serves_under(leader, &install.cluster, &install.mgr, &driver, &label).await;
	let index = install.mgr.require_op_index().unwrap();
	let durable = index.load_snapshot().await.unwrap();
	assert!(
		durable.lsm_install_intents.is_empty(),
		"{label}: its intent"
	);
	assert_eq!(
		durable
			.lsm_runs
			.iter()
			.any(|run| run.slab_id == install.output()),
		published,
		"{label}: its output's run"
	);
	{
		// A follower sends nothing new. A leader may already clean up what an undone install left.
		let submitted = ring.submitted.lock().unwrap();
		let cleanups = submitted.iter().all(|command| match command {
			SlabCommand::Claim(claim) => claim.slab.local_id() == install.output(),
			SlabCommand::Complete(complete) => complete.slab.local_id() == install.output(),
			_ => false,
		});
		assert!(
			submitted.is_empty() || leader == 1 && !published && cleanups,
			"{label}: submitted under node {leader}: {submitted:?}"
		);
	}
	for (key, value) in install
		.keys
		.into_iter()
		.zip([b"b11b-first".as_slice(), b"b11b-second"])
	{
		let location = install.mgr.lookup(tenant(), key).unwrap().unwrap();
		assert_eq!(
			!install.inputs.contains(&location.slab_id),
			published,
			"{label}: where the row is"
		);
		assert_eq!(install.mgr.read(location).await.unwrap(), value, "{label}");
		let rows = durable
			.record_rows
			.iter()
			.filter(|row| row.key_identity == key)
			.count();
		assert_eq!(rows, 1, "{label}: the row is stored once");
	}
	let _ = install.owner.close(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_undoes_an_install_reopened_before_its_rename() {
	assert_an_install_is_resolved(ControlLsmInstallCut::BeforeRename, false, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_undoes_an_install_reopened_after_its_rename() {
	assert_an_install_is_resolved(ControlLsmInstallCut::AfterRename, false, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_finishes_an_install_that_was_applied() {
	assert_an_install_is_resolved(ControlLsmInstallCut::AfterAcceptance, true, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_following_owner_finishes_an_install_that_was_published() {
	assert_an_install_is_resolved(ControlLsmInstallCut::AfterPublication, true, 2).await;
}

/// Controls: the lead comes back before the follower did anything. Whatever was left is then
/// resolved with the same channel, once, and the store serves. They hold without the change.
async fn assert_the_lead_ends_it(gc: ReopenedGc, removals_sent: usize, label: &str) {
	let node = Following::new(gc).await;
	node.gc.cluster.elect(1).await;
	node.gc.finish(label).await;
	assert_eq!(
		node.ring.completes_sent(),
		removals_sent,
		"{label}: removals submitted"
	);
	assert_serves_under(1, &node.gc.cluster, &node.gc.mgr, &node.driver, label).await;
	node.offloads_one_more_slab(label).await;
	node.gc.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lead_that_returned_ends_a_mark() {
	let label = "a mark never sent";
	assert_the_lead_ends_it(mark_never_sent("dc396-lead-mark").await, 1, label).await;
	let gc = mark_never_sent("dc396-lead-mark-reopened")
		.await
		.reopen()
		.await;
	assert_the_lead_ends_it(gc, 1, "a mark never sent, reopened").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lead_that_returned_ends_an_undecided_removal() {
	let gc = in_new_logs(gc_cut_before_it_recorded()).await;
	assert_the_lead_ends_it(gc, 1, "nothing recorded").await;
	for stop in [
		GcStop::MarkHandedOff,
		GcStop::BeforeUnlink,
		GcStop::AfterUnlink,
		GcStop::RunDroppedReserved,
		GcStop::CompleteUnsent,
	] {
		let gc = in_new_logs(reopen_gc_at(stop)).await;
		assert_the_lead_ends_it(gc, 1, &format!("{stop:?}")).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lead_that_returned_ends_a_completed_removal() {
	for stop in [
		GcStop::CompleteAppliedAnswerLost,
		GcStop::PurgeAuthorizedEntryPresent,
		GcStop::PurgeAuthorizedEntryGone,
		GcStop::Purged,
	] {
		let gc = in_new_logs(reopen_gc_at(stop)).await;
		assert_the_lead_ends_it(gc, 0, &format!("{stop:?}")).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lead_that_returned_ends_an_install() {
	assert_an_install_is_resolved(ControlLsmInstallCut::BeforeRename, false, 1).await;
	assert_an_install_is_resolved(ControlLsmInstallCut::AfterRename, false, 1).await;
	assert_an_install_is_resolved(ControlLsmInstallCut::AfterAcceptance, true, 1).await;
	assert_an_install_is_resolved(ControlLsmInstallCut::AfterPublication, true, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lead_that_returned_ends_a_retirement_and_an_output_cleanup() {
	let node = retirement_never_sent().await;
	node.gc.cluster.elect(1).await;
	let label = "a retirement never sent";
	assert_serves_under(1, &node.gc.cluster, &node.gc.mgr, &node.driver, label).await;
	assert!(node.gc.rows().await.is_empty());
	node.gc.close().await;

	let (node, slab) = cleanup_at_its_run_drop().await;
	node.gc.cluster.elect(1).await;
	drive_until_id_ends(&node.gc.mgr, &node.driver, slab).await;
	assert_eq!(node.ring.completes_sent(), 1, "completed once");
	let label = "an output cleanup";
	assert_serves_under(1, &node.gc.cluster, &node.gc.mgr, &node.driver, label).await;
	node.gc.close().await;
}
