use super::*;
use crate::storage::manager::fence_tests::{Outcome, observe};
use tokio::time::Instant;

use crate::consensus::{OwnerRef, slab_ops::OpKey};
use crate::schema::CompactionJobId;

pub(super) fn admitted_removal(
	own: OwnerRef,
	key: OpKey,
	removal_owner: Option<OwnerRef>,
	linked: bool,
) -> bool {
	key.owner == own && removal_owner == Some(own) && !linked
}

/// One open-time fence contributor, as the reopen fixture's admission reads it.
pub(super) struct OpenContributor {
	pub(super) key: OpKey,
	/// Slab owner of a submittable removal awaiting its receipt (ADR 0139 D2).
	pub(super) receipt_pending: Option<OwnerRef>,
	/// Slab owner of a Reserved removal at `RunDropped(Some)` (ADR 0152 D1).
	pub(super) reserved_run_drop: Option<OwnerRef>,
	pub(super) linked: bool,
}

/// The open-time contributors the fixture waits on, and the first it does not support.
/// A Reserved removal at its run drop is admitted only as the witness's sole contributor;
/// several receipt-pending removals stay admissible together.
pub(super) fn admitted_contributors(
	own: OwnerRef,
	fenced: bool,
	contributors: &[OpenContributor],
) -> (Vec<OpKey>, Option<OpKey>) {
	let sole = contributors.len() == 1;
	let mut admitted = Vec::new();
	let mut unsupported = None;
	for row in contributors {
		let receipt = admitted_removal(own, row.key, row.receipt_pending, row.linked);
		let reserved = sole && admitted_removal(own, row.key, row.reserved_run_drop, row.linked);
		if fenced && (receipt || reserved) {
			admitted.push(row.key);
		} else {
			unsupported.get_or_insert(row.key);
		}
	}
	(admitted, unsupported)
}

pub(super) fn removal_step(
	admitted: &[OpKey],
	rows: &Result<Vec<(OpKey, bool)>, String>,
	bit: bool,
	named: &[CompactionJobId],
	scopes: &[(CompactionJobId, bool, bool, bool)],
	durable: &[CompactionJobId],
	readiness: Option<&str>,
) -> StartupObligation {
	use StartupObligation::*;
	let rows = match rows {
		Ok(rows) => rows,
		Err(why) => return Fail(why.clone()),
	};
	if let Fail(why) = startup_gc_obligation_step(named, scopes, durable, None) {
		return Fail(why);
	}
	if let Some((stranger, _)) = rows
		.iter()
		.find(|(key, needed)| *needed && !admitted.contains(key))
	{
		return Fail(format!("new receipt obligation {stranger:?}"));
	}
	// A stale UnresolvedOpIntent is permitted only for the admitted removal.
	// Every other seed/readiness failure wins, even when its row remains.
	let seed = startup_gc_obligation_step(named, scopes, durable, readiness);
	if readiness != Some("UnresolvedOpIntent") && matches!(seed, Fail(_)) {
		return seed;
	}
	if bit
		|| rows.iter().any(|(key, _)| admitted.contains(key))
		|| readiness == Some("UnresolvedOpIntent")
	{
		Wait
	} else {
		seed
	}
}

pub(super) async fn fail_with_observation<F: Future<Output = String> + Send + 'static>(
	message: String,
	started: Instant,
	deadline: Instant,
	observer: impl FnOnce(tokio::sync::watch::Sender<String>) -> F + Send + 'static,
) -> ! {
	let end = deadline.min(started + Duration::from_secs(30));
	let mut tasks = tokio::task::JoinSet::new();
	let (checkpoint, latest) = tokio::sync::watch::channel(String::new());
	let result = if end.saturating_duration_since(Instant::now()) < Duration::from_millis(1) {
		Err("no time left".to_owned())
	} else {
		tasks.spawn(async move { observer(checkpoint).await });
		match tokio::time::timeout_at(end, tasks.join_next()).await {
			Ok(Some(Ok(report))) if Instant::now() < end => Ok(report),
			Ok(Some(Ok(_))) => Err("observer completed after the deadline".into()),
			Ok(Some(Err(error))) if error.is_panic() => Err(format!("observer panicked: {error}")),
			Ok(other) => Err(format!("observer did not finish: {other:?}")),
			Err(_) => Err("observer timed out".into()),
		}
	};
	let report = result.unwrap_or_else(|why| {
		format!(
			"incomplete: {why}; remaining at Fail {:?}, observed for {:?}\n{}",
			deadline.saturating_duration_since(started),
			started.elapsed(),
			latest.borrow().as_str()
		)
	});
	panic!("{message}\n{report}")
}

#[tokio::test(start_paused = true)]
async fn dc283_the_original_failure_survives_an_incomplete_observation() {
	const ORIGINAL: &str = "the startup GC obligations []: an obstruction outside the restart's GC obligations: readiness \"UnresolvedOpIntent\", pending false";
	for mode in ["observer panicked", "observer timed out", "no time left"] {
		let now = Instant::now();
		let end = if mode == "no time left" {
			now
		} else {
			now + Duration::from_millis(50)
		};
		let err = tokio::spawn(fail_with_observation(
			ORIGINAL.into(),
			now,
			end,
			move |checkpoint| async move {
				checkpoint.send_replace("prior observation".into());
				if mode == "observer timed out" {
					std::future::pending::<()>().await;
				}
				panic!("secondary fault")
			},
		))
		.await
		.unwrap_err()
		.into_panic();
		let message = err.downcast_ref::<String>().expect("formatted panic");
		eprintln!("DC283 C4 {message}");
		let (original, appended) = message.split_once('\n').unwrap();
		assert_eq!(original, ORIGINAL);
		assert!(
			appended.starts_with(&format!("incomplete: {mode}")),
			"{message}"
		);
		assert_eq!(
			appended.contains("prior observation"),
			mode != "no time left"
		);
	}
}

/// DC-283 targeted real-reopen control (test-only; one run; a witness, not a fix). The node's
/// own GC sweep runs as in DC-259 until a removal's run is durably dropped (progress
/// `RunDropped`, its linked LSM intent completed) and held there, before the manifest is told,
/// by the existing run-drop pause. The node's tasks are aborted, the hold is released (it
/// lives in the detached disposal, which the abort does not drop, and holds the canonical
/// lease), the node shuts down the harness's way, and a fresh node reopens on the same store.
/// The same-store release check must record the actual clearance. All confirmed rows
/// must still be readable after the ordinary driver resolves the fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dc283_a_gc_removal_held_after_its_run_drop_reopens_and_its_fence_resolves_or_stays() {
	// DC-259's declared bound (`a_gc_step_cut_at_restart_is_resolved_after_reopen`).
	const BOUND: Duration = Duration::from_secs(240);
	let deadline = tokio::time::Instant::now() + BOUND;
	let mut slot = None;
	let mut held_release = None;
	let outcome = dc283_case(deadline, &mut slot, &mut held_release).await;
	if let Err(why) = outcome {
		// The original outcome first; cleanup is bounded on its own.
		eprintln!("DC283-W {why}");
		if let Some(node) = slot.as_ref() {
			node.handles.abort();
		}
		if let Some(release) = held_release.take() {
			// A still-held run drop keeps the canonical lease; after the abort, let it go
			// before the shutdown.
			release.close();
		}
		if let Some(node) = slot.take() {
			let cleanup =
				tokio::time::timeout(Duration::from_secs(30), shutdown_lease_node(node)).await;
			eprintln!("DC283-W cleanup after the failure: {cleanup:?}");
		}
		panic!("DC283-W {why}");
	}
}

async fn dc283_case(
	deadline: tokio::time::Instant,
	slot: &mut Option<WendelonNode>,
	held_release: &mut Option<std::sync::Arc<tokio::sync::Semaphore>>,
) -> Result<(), String> {
	use crate::consensus::slab_ops::SlabCommand;
	use crate::storage::index::{LoadedOp, OpProgress};
	use crate::storage::manager::GcSweepCut;
	let setup = |why: String| format!("SETUP: {why}");
	// One loaded op's local state, for printing and comparison.
	let state_of = |op: &LoadedOp| {
		let state = match op {
			LoadedOp::Submittable(_) => "Submittable",
			LoadedOp::Reserved(_) => "Reserved",
		};
		format!("{state} progress {:?}", op.progress())
	};
	let dir = bootstrap_tempdir("dc283-gc-run-dropped");
	let mut cfg = NodeBootstrapConfig::dev(38, dir.to_path_buf(), "127.0.0.1:0".into());
	cfg.slab_max_bytes = 8 * 1024;
	let node = dc259_within(
		deadline,
		"bootstrap",
		WendelonNode::bootstrap_single_node(cfg.clone()),
	)
	.await?
	.map_err(|error| format!("FAILED: bootstrap: {error}"))?;
	let node = slot.insert(node);
	while dc259_within(deadline, "leadership", node.raft.current_leader()).await?
		!= Some(node.local_node.id)
	{
		dc259_within(
			deadline,
			"leadership",
			tokio::time::sleep(Duration::from_millis(20)),
		)
		.await?;
	}
	dc259_within(
		deadline,
		"lease refresh",
		node.data_server
			.refresh_leases_once(&node.ring, &*node.clock, 600_000),
	)
	.await?;
	let descriptor = typed_table_descriptor();
	dc259_within(
		deadline,
		"schema",
		node.raft
			.client_write(WendelonRequest::SchemaUpdate(typed_table_schema_update(
				&descriptor,
			))),
	)
	.await?
	.map_err(|error| format!("FAILED: schema: {error}"))?;
	node.slab.record_lsm_publication_evidence_for_test();
	let (entered, release) = node
		.slab
		.hold_gc_sweep_at_for_test(GcSweepCut::AfterRunDropped);
	*held_release = Some(release.clone());

	// The node's own compaction and GC run until a removal's run drop is held. The held
	// disposal keeps the canonical lease, so a write in flight when it is reached may not
	// finish: it is abandoned, and its row is neither expected nor excluded.
	let mut expected = std::collections::BTreeMap::new();
	let mut uncertain = None;
	let mut as_of = hlc(1, 0, 1);
	let mut id = 0_i64;
	while entered.try_acquire().is_err() {
		id += 1;
		let name = format!("value-{id}-{}", "x".repeat(256));
		let batch = typed_table_batch_with_names(vec![(id, name.as_str())]);
		let mut meta = typed_table_meta(&descriptor, batch.num_rows());
		meta.parent_write_id.sequence_no = 10_000 + id as u64;
		let what = format!("write {id} (the sweep has not reached AfterRunDropped)");
		let written = tokio::select! {
			biased;
			_ = entered.acquire() => None,
			written = dc259_within(deadline, &what, node.data_server.table_write(meta, batch)) => {
				Some(written?)
			}
		};
		let Some(written) = written else {
			uncertain = Some((id, name));
			break;
		};
		let (written, _) = written.map_err(|error| format!("FAILED: write {id}: {error}"))?;
		if written.write.status != WriteStatus::OK {
			return Err(format!("FAILED: write {id}: {written:?}"));
		}
		as_of = written.write.commit_hlc;
		expected.insert(id, name);
		dc259_within(
			deadline,
			"write pacing",
			tokio::time::sleep(Duration::from_millis(5)),
		)
		.await?;
	}
	eprintln!(
		"DC283-W held after {} confirmed writes; abandoned in flight: {:?}",
		expected.len(),
		uncertain.as_ref().map(|(id, _)| *id)
	);

	// Setup, from the durable index only (the held disposal keeps the canonical lease, so no
	// ring read is made while held): exactly one GC removal is at `RunDropped`, its own
	// progress row says so, and no durable LSM intent is linked to its job or op.
	let index = node
		.slab
		.persistent_index()
		.ok_or_else(|| setup("no index".into()))?;
	let loaded = dc259_within(deadline, "the loaded ops", index.load_op_intents())
		.await?
		.map_err(|error| format!("FAILED: the loaded ops: {error}"))?;
	let dropped: Vec<LoadedOp> = loaded
		.iter()
		.filter(|op| {
			matches!(op.command(), SlabCommand::GcRemove(_))
				&& matches!(op.progress(), Some(OpProgress::RunDropped(_)))
		})
		.cloned()
		.collect();
	let [held] = dropped.as_slice() else {
		return Err(setup(format!(
			"not exactly one GC removal at RunDropped while held: {:?}",
			loaded
				.iter()
				.map(|op| (op.key(), state_of(op)))
				.collect::<Vec<_>>()
		)));
	};
	let held = held.clone();
	let SlabCommand::GcRemove(remove) = held.command().clone() else {
		return Err(setup("the held op is not a GC removal".into()));
	};
	let key = held.key();
	let job = remove.job_id;
	let slab_id = remove.slab.local_id();
	let progress = dc259_within(
		deadline,
		"the removal's progress",
		index.op_progress(key.op_seq),
	)
	.await?
	.map_err(|error| format!("FAILED: the removal's progress: {error}"))?;
	if !matches!(progress, Some(OpProgress::RunDropped(_))) {
		return Err(setup(format!(
			"op {key:?} (job {job:?}): durable progress {progress:?}, not RunDropped"
		)));
	}
	let linked: Vec<_> = dc259_within(
		deadline,
		"the durable snapshot",
		node.slab.durable_index_snapshot_for_test(),
	)
	.await?
	.lsm_install_intents
	.into_iter()
	.filter(|intent| intent.commit.job_id == job || intent.ops.contains(&key))
	.map(|intent| (intent.commit.job_id, intent.kind, intent.phase, intent.ops))
	.collect();
	if !linked.is_empty() {
		return Err(setup(format!(
			"op {key:?} (job {job:?}) still has durable linked LSM intents: {linked:?}"
		)));
	}
	eprintln!(
		"DC283-W held: job {job:?} slab {:?} op {key:?} loaded {}; durable progress \
		 {progress:?}; durable linked LSM intents {linked:?}; manifest still names the run {}; \
		 live readiness {:?}",
		remove.slab,
		state_of(&held),
		node.slab
			.compaction_manifest_snapshot()
			.run(slab_id)
			.is_some(),
		node.slab.tier_authority_readiness_reason(),
	);
	drop(index);
	drop(loaded);
	drop(dropped);

	// The restart: the node's tasks aborted first (the sweep goes, and with it any Complete),
	// then the held disposal released so it gives the canonical lease back (its remaining
	// steps are in memory), then the harness's shutdown, then a fresh node on the same store.
	let node = slot.take().expect("the live node");
	let old_manager = std::sync::Arc::downgrade(&node.slab);
	node.handles.abort();
	release.close();
	*held_release = None;
	let told_by = std::cmp::min(
		deadline,
		tokio::time::Instant::now() + Duration::from_secs(30),
	);
	let told = loop {
		if node
			.slab
			.compaction_manifest_snapshot()
			.run(slab_id)
			.is_none()
		{
			break true;
		}
		if tokio::time::Instant::now() >= told_by {
			break false;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	};
	eprintln!("DC283-W released after the abort; the old manifest dropped the run: {told}");
	dc259_within(deadline, "the shutdown", shutdown_lease_node(node)).await?;
	let gone_by = std::cmp::min(
		deadline,
		tokio::time::Instant::now() + Duration::from_secs(30),
	);
	let gone = loop {
		if old_manager.strong_count() == 0 {
			break true;
		}
		if tokio::time::Instant::now() >= gone_by {
			break false;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	};
	eprintln!(
		"DC283-W shut down; the old manager is dropped: {gone} ({} strong references left)",
		old_manager.strong_count()
	);
	let reopened = dc259_within(
		deadline,
		"the reopen",
		WendelonNode::bootstrap_single_node(cfg),
	)
	.await?
	.map_err(|error| format!("FAILED: the reopen: {error}"))?;
	let reopened = slot.insert(reopened);

	let open = reopened
		.slab
		.startup_op_fence_witness_for_test()
		.ok_or("missing open witness")?;
	if !open.fenced
		|| !open.contributors.iter().any(|row| {
			row.key == key
				&& row.command.starts_with("GcRemove ")
				&& row.progress == format!("{:?}", held.progress())
		}) {
		return Err(format!(
			"open did not record the held RunDropped removal {key:?}: {open:?}"
		));
	}
	let started = tokio::time::Instant::now();
	let report = observe(&reopened.slab, started, deadline, None).await;
	eprintln!("DC283 C1 {report}");
	if report.outcome != Outcome::Cleared || report.clearing_site().is_none() {
		return Err(format!(
			"missing observed clearance or its release check: {report}"
		));
	}
	while dc259_within(
		deadline,
		"leadership after the reopen",
		reopened.raft.current_leader(),
	)
	.await?
		!= Some(reopened.local_node.id)
	{
		dc259_within(
			deadline,
			"leadership wait",
			tokio::time::sleep(Duration::from_millis(20)),
		)
		.await?;
	}
	dc259_within(
		deadline,
		"lease refresh after the reopen",
		reopened
			.data_server
			.refresh_leases_once(&reopened.ring, &*reopened.clock, 600_000),
	)
	.await?;
	let rows = dc259_within(
		deadline,
		"the read after resolution",
		all_rows_through_the_query_path(reopened, &descriptor, as_of),
	)
	.await?;
	let mut with_abandoned = expected.clone();
	if let Some((id, name)) = &uncertain {
		with_abandoned.insert(*id, name.clone());
	}
	if rows != expected && rows != with_abandoned {
		return Err(format!(
			"FAILED: the read after resolution: {} rows, {} expected (abandoned in flight {:?})",
			rows.len(),
			expected.len(),
			uncertain.as_ref().map(|(id, _)| *id)
		));
	}
	eprintln!(
		"DC283-W read back {} rows exactly as written before the cut",
		rows.len()
	);
	let reopened = slot.take().expect("the reopened node");
	dc259_within(
		deadline,
		"the final shutdown",
		shutdown_lease_node(reopened),
	)
	.await?;
	Ok(())
}

#[test]
fn dc283_only_the_open_removals_own_store_and_incarnation_are_admitted() {
	let own = OwnerRef::for_test(38, 1);
	let key = OpKey {
		owner: own,
		op_seq: 37,
	};
	for other in [OwnerRef::for_test(39, 1), OwnerRef::for_test(38, 2)] {
		assert!(!admitted_removal(
			own,
			OpKey {
				owner: other,
				..key
			},
			Some(own),
			false
		));
		assert!(!admitted_removal(own, key, Some(other), false));
	}
	assert!(!admitted_removal(own, key, Some(own), true));
	assert!(!admitted_removal(own, key, None, false));
	assert!(admitted_removal(own, key, Some(own), false));
}

#[test]
fn dc283_an_admitted_removal_cannot_mask_a_different_obstruction() {
	use StartupObligation::*;
	let key = OpKey {
		owner: OwnerRef::for_test(38, 1),
		op_seq: 37,
	};
	let other = OpKey { op_seq: 38, ..key };
	let job = CompactionJobId::new(7);
	let step = |rows: &Result<Vec<(OpKey, bool)>, String>, bit, r| {
		removal_step(&[key], rows, bit, &[], &[], &[], r)
	};
	let present = Ok(vec![(key, true)]);
	let absent = Ok(Vec::new());
	let unresolved = Some("UnresolvedOpIntent");
	assert!(matches!(
		step(&Err("unread".into()), true, unresolved),
		Fail(_)
	));
	assert!(matches!(
		removal_step(
			&[key],
			&present,
			true,
			&[],
			&[(job, false, false, true)],
			&[],
			unresolved
		),
		Fail(_)
	));
	assert!(matches!(
		step(&Ok(vec![(key, true), (other, true)]), true, unresolved),
		Fail(_)
	));
	assert!(matches!(
		step(&present, false, Some("TierAuthorityFenced")),
		Fail(_)
	));
	for r in ["TierAuthorityLsmUnresolved", "DeferredOpenIncomplete"] {
		assert!(matches!(step(&present, true, Some(r)), Fail(_)));
	}
	assert_eq!(step(&present, true, unresolved), Wait);
	assert_eq!(step(&absent, true, unresolved), Wait);
	assert_eq!(step(&Ok(vec![(key, false)]), false, None), Wait);
	assert_eq!(step(&absent, false, unresolved), Wait);
	assert_eq!(step(&absent, false, None), Done);
	assert_eq!(
		removal_step(&[key], &absent, false, &[job], &[], &[job], None),
		Wait
	);
}

/// ADR 0152 D1: the classifier over an actual witness set. A Reserved removal at its run
/// drop is admitted only alone; beside an admissible receipt-pending removal it is refused,
/// so the mixed rule fails before any Wait.
#[test]
fn the_reopen_fixture_admits_a_reserved_run_drop_only_as_the_sole_contributor() {
	let own = OwnerRef::for_test(38, 1);
	let foreign_node = OwnerRef::for_test(39, 1);
	let foreign_incarnation = OwnerRef::for_test(38, 2);
	let key = |owner, op_seq| OpKey { owner, op_seq };
	let reserved = |owner, slab_owner, linked| OpenContributor {
		key: key(owner, 372),
		receipt_pending: None,
		reserved_run_drop: Some(slab_owner),
		linked,
	};
	let pending = |op_seq| OpenContributor {
		key: key(own, op_seq),
		receipt_pending: Some(own),
		reserved_run_drop: None,
		linked: false,
	};
	let unsupported = |op_seq| OpenContributor {
		key: key(own, op_seq),
		receipt_pending: None,
		reserved_run_drop: None,
		linked: false,
	};

	let sole = [reserved(own, own, false)];
	assert_eq!(
		admitted_contributors(own, true, &sole),
		(vec![key(own, 372)], None)
	);
	assert_eq!(
		admitted_contributors(own, false, &sole),
		(vec![], Some(key(own, 372)))
	);

	// The sole-contributor rule on its own: both keys are own-store and unlinked.
	let beside_pending = [reserved(own, own, false), pending(392)];
	assert_eq!(
		admitted_contributors(own, true, &beside_pending),
		(vec![key(own, 392)], Some(key(own, 372)))
	);
	// Several receipt-pending removals stay admissible together (ADR 0139).
	assert_eq!(
		admitted_contributors(own, true, &[pending(391), pending(392)]),
		(vec![key(own, 391), key(own, 392)], None)
	);
	// Beside an unsupported contributor, such as a tier.
	assert_eq!(
		admitted_contributors(own, true, &[reserved(own, own, false), unsupported(796)]),
		(vec![], Some(key(own, 372)))
	);

	for (label, row) in [
		("foreign key node", reserved(foreign_node, own, false)),
		(
			"foreign key incarnation",
			reserved(foreign_incarnation, own, false),
		),
		("foreign slab node", reserved(own, foreign_node, false)),
		(
			"foreign slab incarnation",
			reserved(own, foreign_incarnation, false),
		),
		("seed-linked", reserved(own, own, true)),
	] {
		let rows = [row];
		assert_eq!(
			admitted_contributors(own, true, &rows),
			(vec![], Some(rows[0].key)),
			"{label}"
		);
	}
	// A contributor with neither typed field: `RunDropped(None)`, earlier Reserved stages, a tier.
	assert_eq!(
		admitted_contributors(own, true, &[unsupported(372)]),
		(vec![], Some(key(own, 372)))
	);
}

// ADR 0167. Keep the immutable admission separate from successors. A store may
// finish the original operation before we see the first sample of its fence.
use crate::consensus::slab_ops::SlabCommand;
use crate::storage::index::{GcFileIdentity, LoadedOp, OpProgress};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone)]
struct Evidence {
	key: OpKey,
	command: SlabCommand,
	digest: [u8; 32],
	reserved: bool,
	progress: Option<OpProgress>,
}

impl Evidence {
	fn of(op: &LoadedOp) -> Self {
		Self {
			key: op.key(),
			command: op.command().clone(),
			digest: op.digest(),
			reserved: matches!(op, LoadedOp::Reserved(_)),
			progress: op.progress().cloned(),
		}
	}

	fn same_command(&self, old: &Self) -> bool {
		self.key == old.key && self.command == old.command && self.digest == old.digest
	}

	fn stage(&self) -> Option<(Stage, &GcFileIdentity)> {
		use OpProgress::*;
		match (self.reserved, self.progress.as_ref()?) {
			(true, RunDropped(Some(f))) => Some((Stage::ReservedDrop, f)),
			(false, RunDropped(Some(f))) => Some((Stage::Dropped, f)),
			(false, PurgeAuthorized(f)) => Some((Stage::Authorized, f)),
			(false, Purged(f)) => Some((Stage::Purged, f)),
			_ => None,
		}
	}
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
	ReservedDrop,
	Dropped,
	Authorized,
	Purged,
}

pub(super) struct RemovalTracker {
	own: OwnerRef,
	next: Option<u64>,
	open: BTreeMap<OpKey, Evidence>,
	links: BTreeSet<OpKey>,
	seen: BTreeMap<OpKey, Evidence>,
}

impl RemovalTracker {
	pub(super) fn new(
		own: OwnerRef,
		next: Option<u64>,
		rows: &[LoadedOp],
		links: impl Iterator<Item = OpKey>,
	) -> Self {
		let next = next.filter(|n| *n > 0 && rows.iter().all(|op| op.key().op_seq < *n));
		Self {
			own,
			next,
			open: rows.iter().map(|op| (op.key(), Evidence::of(op))).collect(),
			links: links.collect(),
			seen: BTreeMap::new(),
		}
	}

	pub(super) fn keys(&self, admitted: &[OpKey]) -> Vec<OpKey> {
		admitted
			.iter()
			.copied()
			.chain(self.seen.keys().copied())
			.collect()
	}

	fn eligible(&self, row: &Evidence) -> bool {
		let Some(next) = self.next else { return false };
		let SlabCommand::GcRemove(remove) = &row.command else {
			return false;
		};
		let key = row.key;
		if key.op_seq == 0
			|| key.owner != self.own
			|| remove.slab.owner() != self.own
			|| self.links.contains(&key)
		{
			return false;
		}
		let Some((stage, file)) = row.stage() else {
			return false;
		};
		if let Some(old) = self.seen.get(&key) {
			return row.same_command(old)
				&& old
					.stage()
					.is_some_and(|(prior, f)| stage >= prior && file == f);
		}
		if key.op_seq >= next {
			return !self.open.contains_key(&key);
		}
		self.open.get(&key).is_some_and(|old| {
			old.reserved
				&& row.same_command(old)
				&& match &old.progress {
					None => true,
					Some(OpProgress::QuarantineRecorded(f)) => file == f,
					_ => false,
				}
		})
	}

	fn check(&mut self, row: Evidence) -> Result<(), String> {
		if !self.eligible(&row) {
			return Err(format!("new receipt obligation {:?}", row.key));
		}
		self.seen.insert(row.key, row);
		Ok(())
	}

	pub(super) fn observe(
		&mut self,
		admitted: &[OpKey],
		rows: &[(LoadedOp, bool)],
	) -> Result<(), String> {
		self.scan(
			admitted,
			rows.iter().map(|(op, needed)| (Evidence::of(op), *needed)),
		)
	}

	fn scan(
		&mut self,
		admitted: &[OpKey],
		rows: impl Iterator<Item = (Evidence, bool)>,
	) -> Result<(), String> {
		for (row, needed) in rows {
			if !admitted.contains(&row.key) && (needed || self.seen.contains_key(&row.key)) {
				self.check(row)?;
			}
		}
		Ok(())
	}
}

fn replacement_evidence(seq: u64) -> Evidence {
	use crate::consensus::slab_ops::{GcRemove, RunIdentity};
	use crate::schema::{ByteCount, CompactionLevelIndex, HybridTimestamp, RowCount, SlabId};
	let owner = OwnerRef::for_test(38, 1);
	let time = HybridTimestamp {
		physical_ms: 1,
		logical: 0,
		node_id: 38,
	};
	Evidence {
		key: OpKey { owner, op_seq: seq },
		command: SlabCommand::GcRemove(GcRemove {
			job_id: CompactionJobId::new(seq),
			slab: owner.slab(SlabId::new(seq)),
			expected_run: RunIdentity {
				compaction_level: CompactionLevelIndex::L0,
				size_bytes: ByteCount::new(1),
				row_count: RowCount::new(1),
				min_row_hlc: time,
				max_row_hlc: time,
			},
		}),
		reserved: false,
		digest: [1; 32],
		progress: Some(OpProgress::RunDropped(Some(GcFileIdentity {
			length: 1,
			digest: [2; 32],
			revision: 1,
			dev: 1,
			ino: 1,
		}))),
	}
}

#[test]
fn dc283_earlier_reservation_requires_continuity_and_monotone_progress() {
	use OpProgress::*;
	let row = replacement_evidence(37);
	let file = row.stage().unwrap().1.clone();
	let mut other = file.clone();
	other.ino += 1;
	let initial = Evidence {
		reserved: true,
		progress: Some(QuarantineRecorded(file.clone())),
		..row.clone()
	};
	let mut tracker = RemovalTracker::new(row.key.owner, Some(38), &[], std::iter::empty());
	assert!(!tracker.eligible(&row));
	tracker.open.insert(row.key, initial.clone());
	assert!(tracker.eligible(&row));
	let changed_file = Evidence {
		progress: Some(RunDropped(Some(other))),
		..row.clone()
	};
	let changed_digest = Evidence {
		digest: [3; 32],
		..row.clone()
	};
	let changed_command = Evidence {
		command: replacement_evidence(40).command,
		..row.clone()
	};
	let mutations = [changed_file, changed_digest, changed_command];
	for bad in &mutations {
		assert!(!tracker.eligible(bad));
	}
	tracker.links.insert(row.key);
	assert!(!tracker.eligible(&row));
	tracker.links.clear();
	tracker.next = Some(37);
	assert!(!tracker.eligible(&row));
	tracker.next = Some(38);
	for invalid in [
		row.clone(),
		Evidence {
			reserved: true,
			..row.clone()
		},
		Evidence {
			reserved: false,
			..initial.clone()
		},
	] {
		tracker.open.insert(row.key, invalid);
		assert!(!tracker.eligible(&row));
	}
	tracker.open.insert(row.key, initial);
	let reserved = Evidence {
		reserved: true,
		..row.clone()
	};
	tracker.check(reserved.clone()).unwrap();
	tracker.check(row.clone()).unwrap();
	assert!(!tracker.eligible(&reserved));
	for bad in &mutations {
		assert!(!tracker.eligible(bad));
	}
	for progress in [PurgeAuthorized(file.clone()), Purged(file)] {
		let later = Evidence {
			progress: Some(progress),
			..row.clone()
		};
		assert!(!tracker.eligible(&Evidence {
			reserved: true,
			..later.clone()
		}));
		tracker.check(later).unwrap();
		assert!(!tracker.eligible(&row));
	}
	assert!(
		tracker
			.scan(&[], std::iter::once((row.clone(), false)))
			.is_err()
	);
}

#[test]
fn dc283_check_every_stranger_even_beside_an_eligible_removal() {
	use crate::consensus::slab_ops::{RetireOp, TierGeneration, TierOp};
	use crate::schema::{SlabId, SupersessionMetadata, TombstoneMetadata};
	let ok = replacement_evidence(38);
	let own = ok.key.owner;
	let original = replacement_evidence(36).key;
	let fresh = |next| RemovalTracker::new(own, next, &[], std::iter::empty());
	assert!(!fresh(None).eligible(&ok));
	let mut t = fresh(Some(38));
	t.links.insert(ok.key);
	assert!(!t.eligible(&ok));
	let row = replacement_evidence(39);
	let mut bad = vec![
		replacement_evidence(37),
		Evidence {
			progress: Some(OpProgress::RunDropped(None)),
			..row.clone()
		},
	];
	for other in [OwnerRef::for_test(39, 1), OwnerRef::for_test(38, 2)] {
		bad.push(Evidence {
			key: OpKey {
				owner: other,
				..row.key
			},
			..row.clone()
		});
		let mut changed = row.clone();
		let SlabCommand::GcRemove(remove) = &mut changed.command else {
			unreachable!()
		};
		remove.slab = other.slab(SlabId::new(39));
		bad.push(changed);
	}
	let tier = crate::consensus::TieredSlab {
		slab: own.slab(SlabId::new(39)),
		l2_uri: "memory://tier/test".into(),
		payload_hash: [0; 32],
		is_encrypted: false,
		tenant_id: None,
		tenant_kek_id: None,
		stats_format_version: None,
		stats_block_len: None,
		stats_block_hash128: None,
		tombstone_metadata: TombstoneMetadata::None,
		supersession_metadata: SupersessionMetadata::None,
		certified: None,
	};
	for command in [
		SlabCommand::Retire(RetireOp {
			slab: tier.slab,
			expected: TierGeneration::from(&tier),
			certified: None,
		}),
		SlabCommand::Tier(TierOp {
			tier,
			replaces: None,
		}),
	] {
		bad.push(Evidence {
			command,
			progress: None,
			..row.clone()
		});
	}
	for stranger in bad {
		let mut tracker = fresh(Some(38));
		let expected = format!("new receipt obligation {:?}", stranger.key);
		assert_eq!(
			tracker.scan(
				&[original],
				[(ok.clone(), true), (stranger, true)].into_iter()
			),
			Err(expected)
		);
		assert!(tracker.seen.contains_key(&ok.key));
	}
	let mut tracker = fresh(Some(38));
	tracker
		.scan(
			&[original],
			[(ok.clone(), true), (row.clone(), true)].into_iter(),
		)
		.unwrap();
	tracker
		.scan(&[original], std::iter::once((row.clone(), false)))
		.unwrap();
	let keys = tracker.keys(&[original]);
	assert_eq!(keys, [original, ok.key, row.key]);
	assert_eq!(
		removal_step(
			&keys,
			&Ok(vec![(row.key, false)]),
			false,
			&[],
			&[],
			&[],
			None
		),
		StartupObligation::Wait
	);
	assert_eq!(
		removal_step(&keys, &Ok(vec![]), false, &[], &[], &[], None),
		StartupObligation::Done
	);
}
