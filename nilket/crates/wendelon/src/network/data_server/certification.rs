//! ADR 0699 S5a: a store's part in certified generations.
//!
//! For the pending target, a member builds its candidate base from its active
//! base and the winning versions of the closed set's Accepted parents (from
//! complete local intents, repaired if missing), stages it durably, and only
//! then reports it, from the staged metadata. After a generation commits, the
//! member activates the matching staged candidate in one transaction. A store
//! whose candidate is missing for a committed generation is behind the
//! boundary: it refuses to serve, with no reset or copy.

use super::*;
use crate::consensus::decisions::ParentStatus;
use crate::consensus::decisions::generations::{Pending, ReportBody};
use crate::consensus::raft_storage::retention_governs;
use crate::network::decision_proposals::MaintenanceProposals;
use crate::storage::index::certified_base::{
	ActivateRefusal, Activation, AgedEvidence, BaseEntry, Pass, PassStop, StageRefusal,
	StagedCandidate, Stopped, aged_evidence_until, chunk_sums_until,
};
use crate::storage::sweeper::cpu_bound_off_the_runtime_worker;
use std::collections::{BTreeMap, BTreeSet};

// DC-347: one named overlap pause, shared by the real maintenance test and apply trace.
#[cfg(test)]
pub(crate) mod dc347_probe {
	use std::{
		future::Future,
		sync::{Arc, Condvar, Mutex, OnceLock},
		time::Instant,
	};
	tokio::task_local! { static OVERLAP: (u32, u64); }
	static START: OnceLock<Instant> = OnceLock::new();
	pub(crate) fn at_us() -> u128 {
		START.get_or_init(Instant::now).elapsed().as_micros()
	}
	#[derive(Default)]
	struct State {
		entered: bool,
		released: bool,
		machine: usize,
		rt: String,
		queued: Option<(u64, usize, u128, String)>,
		attempt: Option<(u64, usize, u128, String)>,
		acquired: Option<(u64, usize, u128, String)>,
		hash_begin: Option<u128>,
		hash_end: Option<u128>,
		read_released: bool,
		read_release_at: Option<u128>,
		zero_site: u8,
	}
	struct Pause {
		node: u32,
		gid: u64,
		setup_only: bool,
		state: Mutex<State>,
		changed: Condvar,
	}
	static ARMED: Mutex<Option<Arc<Pause>>> = Mutex::new(None);
	pub(crate) struct PauseHandle(Arc<Pause>);
	pub(crate) fn arm(node: u32, gid: u64, setup_only: bool) -> PauseHandle {
		let pause = Arc::new(Pause {
			node,
			gid,
			setup_only,
			state: Mutex::default(),
			changed: Condvar::new(),
		});
		let mut armed = ARMED.lock().unwrap();
		assert!(armed.is_none(), "DC347 one pause at a time");
		*armed = Some(pause.clone());
		PauseHandle(pause)
	}
	pub(crate) fn arm_zero(node: u32, gid: u64, serial: bool) -> PauseHandle {
		let handle = arm(node, gid, false);
		// Set the mode before the fixture submits its successor.
		handle.0.state.lock().unwrap().zero_site = if serial { 2 } else { 1 };
		handle
	}
	pub(crate) fn zero_site(kind: u8) -> bool {
		OVERLAP
			.try_with(|key| {
				ARMED.lock().unwrap().as_ref().is_some_and(|p| {
					(p.node, p.gid) == *key && p.state.lock().unwrap().zero_site == kind
				})
			})
			.unwrap_or(false)
	}

	impl PauseHandle {
		pub(crate) fn entered(&self) -> bool {
			self.0.state.lock().unwrap().entered
		}
		pub(crate) fn identity(&self) -> Option<(usize, String)> {
			let state = self.0.state.lock().unwrap();
			state.entered.then(|| (state.machine, state.rt.clone()))
		}
		pub(crate) fn queued(&self) -> Option<(u64, usize, u128, String)> {
			self.0.state.lock().unwrap().queued.clone()
		}
		pub(crate) fn read_released(&self) -> bool {
			self.0.state.lock().unwrap().read_released
		}
		pub(crate) fn read_release_at(&self) -> Option<u128> {
			self.0.state.lock().unwrap().read_release_at
		}
		pub(crate) fn times(&self) -> (Option<u128>, Option<u128>, Option<u128>, Option<u128>) {
			let s = self.0.state.lock().unwrap();
			(
				s.attempt.as_ref().map(|r| r.2),
				s.acquired.as_ref().map(|r| r.2),
				s.hash_begin,
				s.hash_end,
			)
		}
		pub(crate) fn release(&self) {
			let mut state = self.0.state.lock().unwrap();
			state.released = true;
			self.0.changed.notify_all();
		}
	}
	impl Drop for PauseHandle {
		fn drop(&mut self) {
			self.release();
			let mut armed = ARMED.lock().unwrap();
			if armed.as_ref().is_some_and(|p| Arc::ptr_eq(p, &self.0)) {
				*armed = None;
			}
		}
	}
	pub(crate) async fn scope<F: Future>(node: u32, gid: u64, future: F) -> F::Output {
		OVERLAP.scope((node, gid), future).await
	}
	pub(crate) fn reached(machine: usize) {
		let pause = OVERLAP
			.try_with(|key| {
				ARMED
					.lock()
					.unwrap()
					.as_ref()
					.filter(|p| (p.node, p.gid) == *key)
					.cloned()
			})
			.ok()
			.flatten();
		let Some(pause) = pause else { return };
		let mut state = pause.state.lock().unwrap();
		if state.released || state.entered {
			return;
		}
		state.entered = true;
		state.machine = machine;
		state.rt = format!("{:?}", tokio::runtime::Handle::current().id());
		eprintln!(
			"DC347_TRACE phase=read_held at_us={} machine={machine:x} rt={}",
			at_us(),
			state.rt
		);
		pause.changed.notify_all();
		while !state.released {
			state = pause.changed.wait(state).unwrap();
		}
		eprintln!(
			"DC347_TRACE phase=read_unblocked at_us={} machine={machine:x} rt={}",
			at_us(),
			state.rt
		);
	}
	pub(crate) fn queued(machine: usize, index: u64, entries: usize) {
		let pause = ARMED.lock().unwrap().clone();
		let Some(pause) = pause else { return };
		let mut state = pause.state.lock().unwrap();
		if !state.entered
			|| state.released
			|| state.machine != machine
			|| state.queued.is_some()
			|| !state
				.attempt
				.as_ref()
				.is_some_and(|r| r.0 == index && r.1 == entries)
		{
			return;
		}
		let rt = format!("{:?}", tokio::runtime::Handle::current().id());
		let at = at_us();
		state.queued = Some((index, entries, at, rt.clone()));
		eprintln!(
			"DC347_QUEUE queued=true at_us={at} machine={machine:x} rt={rt} index={index} entries={entries}"
		);
		pause.changed.notify_all();
	}
	pub(crate) fn trace(phase: &'static str, rows: usize, machine: usize) {
		let pause = ARMED.lock().unwrap().clone();
		let Some(pause) = pause else { return };
		if pause.setup_only {
			return;
		}
		if phase == "read_release"
			&& !OVERLAP
				.try_with(|key| (pause.node, pause.gid) == *key)
				.unwrap_or(false)
		{
			return;
		}
		let mut state = pause.state.lock().unwrap();
		if state.machine != machine || !state.entered {
			return;
		}
		let at = at_us();
		match phase {
			"hash_begin" => state.hash_begin = Some(at),
			"hash_end" => state.hash_end = Some(at),
			"read_release" => {
				state.read_released = true;
				state.read_release_at = Some(at);
			}
			_ => {}
		}
		eprintln!(
			"DC347_TRACE phase={phase} at_us={at} rows={rows} machine={machine:x} rt={:?}",
			tokio::runtime::Handle::current().id()
		);
	}
	pub(crate) fn apply(phase: &'static str, machine: usize, index: u64, entries: usize) {
		let pause = ARMED.lock().unwrap().clone();
		let Some(pause) = pause else { return };
		let mut state = pause.state.lock().unwrap();
		if state.machine != machine || !state.entered {
			return;
		}
		let at = at_us();
		let rt = format!("{:?}", tokio::runtime::Handle::current().id());
		match phase {
			"attempt" if !state.released && state.attempt.is_none() => {
				state.attempt = Some((index, entries, at, rt.clone()))
			}
			"acquired"
				if state
					.attempt
					.as_ref()
					.is_some_and(|r| r.0 == index && r.1 == entries)
					&& state
						.queued
						.as_ref()
						.is_some_and(|r| r.0 == index && r.1 == entries) =>
			{
				state.acquired = Some((index, entries, at, rt.clone()))
			}
			_ => return,
		}
		eprintln!(
			"DC347_APPLY phase={phase} at_us={at} machine={machine:x} rt={rt} index={index} entries={entries}"
		);
	}
}

#[cfg(test)]
fn overlap_phase(tuple: &OverlapTuple, phase: &'static str) {
	static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
	if !*ENABLED.get_or_init(|| std::env::var("DC340_TRACE").as_deref() == Ok("1")) {
		return;
	}
	let digest = u64::from_le_bytes(tuple.digest[..8].try_into().unwrap());
	eprintln!(
		"DC341_PHASE node={} worker={:016x}-{:016x} gid={} at_us=- phase={phase}",
		tuple.signer.node, tuple.open_nonce, digest, tuple.target.gid
	);
}

#[cfg(not(test))]
fn overlap_phase(_: &OverlapTuple, _: &'static str) {}

/// Wendelon ADR 0130: the build's early survivor proofs.
pub(crate) mod survivor_proofs;

#[cfg(test)]
#[path = "certification/reference_progress/tests.rs"]
pub(crate) mod reference_progress;

async fn report_still_due(
	machine: &crate::consensus::raft_storage::WendelonStateMachine,
	gid: u64,
	digest: [u8; 32],
	reporter: u32,
) -> bool {
	machine
		.read_state(move |state| {
			state
				.decisions
				.as_ref()
				.and_then(|d| d.generations().pending.as_ref())
				.is_some_and(|p| {
					p.target.gid == gid && p.digest == digest && !p.reports.contains_key(&reporter)
				})
		})
		.await
}

/// The pending target and the closed set's Accepted children, as recorded.
struct Work {
	pending: Pending,
	children: Vec<ClosedChild>,
}

/// A recorded child of an Accepted parent in the pending target's closed set.
struct ClosedChild {
	tenant: TenantId,
	table: TableObjectId,
	/// The table's latest generation when the closed set was read: the one a
	/// repair of this child names. Its stored rows resolve among every retained
	/// generation (wendelon ADR 0156 D1).
	generation: u64,
	recorded: super::reader::AcceptedChild,
}

fn accepted_reservations_above_cut(mut reservations: impl Iterator<Item = u64>, cut: u64) -> bool {
	reservations.all(|rsv| rsv > cut)
}

/// The intent/owner proof lease is consumed only after every accepted child
/// has been folded into these owned maps. Survivor slab proofs may then run
/// while intent and owner retirement advances from its durable cursor.
struct CapturedChildProofs {
	winners: survivor_proofs::Winners,
	descriptors: BTreeMap<(TenantId, TableObjectId), super::child_writes::SchemaGenerations>,
}

/// Why this store has no report for the pending target.
#[derive(Debug)]
pub(crate) enum BuildRefusal {
	/// D9: a read-only worker found evidence that only the serial owner may repair.
	NeedsRepair(String),
	/// A survivor's copy is missing and could not be repaired.
	Incomplete(String),
	/// Two versions of one key at an equal full HLC with other content.
	Conflict,
	/// The store does not hold a child of the closed set.
	NotInPlan,
	/// A covered table has a retention floor: the frozen policy is violated.
	Policy,
	Storage(String),
	/// DC-296: the maintenance stop was observed between two proofs: nothing was staged.
	Stopped,
}

impl BuildRefusal {
	fn describe(&self) -> String {
		match self {
			BuildRefusal::NeedsRepair(why) => format!("needs repair: {why}"),
			BuildRefusal::Incomplete(why) => format!("incomplete: {why}"),
			BuildRefusal::Conflict => "an equal-HLC conflict".into(),
			BuildRefusal::NotInPlan => "a closed child outside this store's plan".into(),
			BuildRefusal::Policy => "a covered table has a retention floor".into(),
			BuildRefusal::Storage(why) => format!("storage: {why}"),
			BuildRefusal::Stopped => "the maintenance stop was observed".into(),
		}
	}
}

impl WendelonDataServer {
	/// Start at most one read-only build for the currently owned successor.
	/// The result guard starts before any proof read; the intent lease remains
	/// held only until accepted manifests and owners are folded into winners.
	async fn start_overlap(
		self: &Arc<Self>,
		stop: tokio::sync::watch::Receiver<bool>,
	) -> std::io::Result<Option<OverlapWorker>> {
		use crate::storage::index::certified_base::CutState;
		use std::sync::atomic::Ordering;
		if !self.decisions.base_validated.load(Ordering::Acquire)
			|| self.decisions.behind_boundary.load(Ordering::Acquire)
			|| *stop.borrow()
		{
			return Ok(None);
		}
		let Some(index) = self.slab.persistent_index() else {
			return Ok(None);
		};
		let Some(signer) = self.decisions.signer.clone() else {
			return Ok(None);
		};
		let result_guard = index.hold_result_proofs().await;
		let manifest_lease = index.hold_intent_proofs().await;
		let progress = self.certification_progress();
		let certification = StoreCertification {
			slab: &self.slab,
			state_machine: &self.state_machine,
			progress: &progress,
			build: None,
			locks: &self.decisions.locks,
			#[cfg(test)]
			hold_activation: false,
		};
		let Some(Work { pending, children }) = certification
			.closed_work(signer.signer, self.decisions.retention_window_ms)
			.await
		else {
			return Ok(None);
		};
		let base = index.base_meta().await?;
		let CutState::Current(cut) = index.installed_cut().await? else {
			return Ok(None);
		};
		if base.active_gid == 0
			|| base.active_gid != cut.gid
			|| base.active_gid != pending.target.predecessor_gid
			|| base.staged.is_some()
			|| pending.reports.contains_key(&signer.signer.node)
		{
			return Ok(None);
		}
		let tuple = OverlapTuple {
			open_nonce: index.open_nonce(),
			signer: signer.signer,
			base,
			cut,
			target: pending.target.clone(),
			digest: pending.digest,
		};
		let exclusion = crate::consensus::decisions::generations::policy_excludes_drops(
			pending.target.survivor_policy,
		)
		.then_some(pending.target.t);
		let aged_floor = crate::consensus::decisions::generations::policy_omits_aged(
			pending.target.survivor_policy,
		)
		.then(|| pending.target.retention.floor_hlc())
		.flatten();
		let (cancel, cancel_rx) = tokio::sync::watch::channel(false);
		let wake = std::sync::Arc::new(tokio::sync::Notify::new());
		let server = self.clone();
		let owned_tuple = tuple.clone();
		let worker_wake = wake.clone();
		let join = tokio::spawn(async move {
			let _wake_on_exit = WakeOnExit(worker_wake.clone());
			under_permit(&server.slab, async {
				overlap_phase(&owned_tuple, "worker_start");
				// This check precedes the first accepted-child manifest read.
				if !accepted_reservations_above_cut(
					children.iter().map(|child| child.recorded.rsv),
					owned_tuple.cut.t,
				) {
					return Ok(OverlapOutcome::Refused(BuildRefusal::NeedsRepair(
						"accepted child reservation is at or below the installed cut".into(),
					)));
				}
				let progress = server.certification_progress();
				let certification = StoreCertification {
					slab: &server.slab,
					state_machine: &server.state_machine,
					progress: &progress,
					build: None,
					locks: &server.decisions.locks,
					#[cfg(test)]
					hold_activation: false,
				};
				let mode = ReadOnlyCandidateBuild {
					retention: server.mvcc_retention_policy,
					now_ms: server.clock.now_ms(),
					stop: server.decisions.worker_pass_stop(&cancel_rx),
					trace_tuple: &owned_tuple,
					wake: &worker_wake,
					#[cfg(test)]
					peer: Some(&server.decisions),
				};
				match certification
					.build_candidate(
						&mode,
						&index,
						&children,
						exclusion,
						aged_floor,
						Some(manifest_lease),
						#[cfg(test)]
						None,
					)
					.await
				{
					Ok((entries, aged)) => {
						overlap_phase(&owned_tuple, "survivor_end");
						Ok(OverlapOutcome::Ready(OverlapReady {
							tuple: owned_tuple,
							entries,
							aged,
							_result_guard: result_guard,
						}))
					}
					Err(refusal) => {
						#[cfg(test)]
						if matches!(refusal, BuildRefusal::NeedsRepair(_)) {
							server
								.decisions
								.certification_work
								.overlap_needs_repair
								.fetch_add(1, Ordering::Relaxed);
						}
						Ok(OverlapOutcome::Refused(refusal))
					}
				}
			})
			.await
		});
		Ok(Some(OverlapWorker {
			tuple,
			cancel,
			join,
			wake,
			#[cfg(test)]
			join_witness: self.decisions.certification_work.clone(),
		}))
	}

	/// A worker result is only a proof for this exact open, active root and
	/// applied target. Validation loss or target supersession discards it.
	async fn overlap_tuple_current(&self, tuple: &OverlapTuple) -> std::io::Result<bool> {
		use crate::storage::index::certified_base::CutState;
		use std::sync::atomic::Ordering;
		#[cfg(test)]
		if self
			.decisions
			.dc341_fail_tuple_read_once
			.swap(false, Ordering::AcqRel)
		{
			return Err(std::io::Error::other("injected overlap tuple read error"));
		}
		if !self.decisions.base_validated.load(Ordering::Acquire)
			|| self.decisions.behind_boundary.load(Ordering::Acquire)
			|| self.decisions.signer.as_ref().map(|signer| signer.signer) != Some(tuple.signer)
		{
			return Ok(false);
		}
		let Some(index) = self.slab.persistent_index() else {
			return Ok(false);
		};
		if index.open_nonce() != tuple.open_nonce
			|| index.base_meta().await? != tuple.base
			|| index.installed_cut().await? != CutState::Current(tuple.cut)
		{
			return Ok(false);
		}
		let node = tuple.signer.node;
		let target = tuple.target.clone();
		let digest = tuple.digest;
		let configured_window = self.decisions.retention_window_ms;
		#[cfg(test)]
		let dc347_machine = self.state_machine.dc347_lock_id();
		let current = self
			.state_machine
			.read_state(move |state| {
				#[cfg(test)]
				if dc347_probe::zero_site(1) {
					dc347_probe::reached(dc347_machine);
				}
				let Some(decisions) = state.decisions.as_ref() else {
					return false;
				};
				let Some(pending) = decisions.generations().pending.as_ref() else {
					return false;
				};
				pending.target == target
					&& pending.digest == digest
					&& !pending.reports.contains_key(&node)
					&& crate::consensus::decisions::retention_gate(state, configured_window).is_ok()
					&& pending.target.retention.window_ms == configured_window
					&& pending.target.survivor_policy
						== crate::consensus::decisions::generations::compose_survivor_policy(
							state.pd_survivor_policy_at(pending.target.t),
							pending.target.retention.floor_ms,
						)
			})
			.await;
		#[cfg(test)]
		if dc347_probe::zero_site(1) {
			dc347_probe::trace(
				"read_release",
				tuple
					.base
					.active_chunks
					.iter()
					.map(|c| c.count as usize)
					.sum(),
				dc347_machine,
			);
		}
		Ok(current)
	}

	/// Only the serial data owner may stage and sign a read-only result. The
	/// stage guard itself also refuses if a pending reclaim reappears.
	async fn publish_overlap(
		&self,
		ready: OverlapReady,
		maintenance: &MaintenanceProposals<'_>,
	) -> std::io::Result<Option<crate::consensus::decisions::Signed<ReportBody>>> {
		if *maintenance.stop_signal().borrow()
			|| self.base_reclaim_pending().await?
			|| !{
				#[cfg(test)]
				{
					dc347_probe::scope(
						ready.tuple.signer.node,
						ready.tuple.target.gid,
						self.overlap_tuple_current(&ready.tuple),
					)
					.await?
				}
				#[cfg(not(test))]
				{
					self.overlap_tuple_current(&ready.tuple).await?
				}
			} {
			return Ok(None);
		}
		let Some(index) = self.slab.persistent_index() else {
			return Ok(None);
		};
		let Some(signer) = self.decisions.signer.as_ref() else {
			return Ok(None);
		};
		let tuple = &ready.tuple;
		// A stop seen inside a pass over the candidate leaves nothing to report, as a stop seen
		// between two of them does.
		let stop = self.decisions.pass_stop();
		#[cfg(test)]
		let oldest_visible = {
			let progress = self.certification_progress();
			let certification = StoreCertification {
				slab: &self.slab,
				state_machine: &self.state_machine,
				progress: &progress,
				build: None,
				locks: &self.decisions.locks,
				hold_activation: false,
			};
			let future =
				certification.oldest_visible(&tuple.target.retention, &ready.entries, &stop);
			dc347_probe::scope(tuple.signer.node, tuple.target.gid, future).await
		};
		#[cfg(not(test))]
		let oldest_visible = StoreCertification {
			slab: &self.slab,
			state_machine: &self.state_machine,
			progress: &self.certification_progress(),
			build: None,
			locks: &self.decisions.locks,
		}
		.oldest_visible(&tuple.target.retention, &ready.entries, &stop)
		.await;
		let Ok(oldest_visible) = oldest_visible else {
			return Ok(None);
		};
		#[cfg(test)]
		dc347_probe::trace(
			"hash_begin",
			ready.entries.len(),
			self.state_machine.dc347_lock_id(),
		);
		// ADR 0170: overlap_hash
		#[cfg(test)]
		let hash_watch = self.decisions.overlap_hash_watch.clone();
		let chunks = /* ADR0170:helper-01 */ cpu_bound_off_the_runtime_worker(|| {
			#[cfg(test)]
			hash_watch.begin(ready.entries.len());
			#[cfg(test)]
			let rows = ready.entries.iter().inspect(|_| hash_watch.visit());
			#[cfg(not(test))]
			let rows = ready.entries.iter();
			chunk_sums_until(stop.computed(Pass::OverlapHash, rows))
		});
		#[cfg(test)]
		dc347_probe::trace(
			"hash_end",
			ready.entries.len(),
			self.state_machine.dc347_lock_id(),
		);
		let aged = crate::consensus::decisions::generations::policy_omits_aged(
			tuple.target.survivor_policy,
		)
		.then(|| {
			/* ADR0170:helper-02 */
			cpu_bound_off_the_runtime_worker(|| {
				aged_evidence_until(&stop, Pass::OverlapHash, &ready.aged)
			})
		})
		.transpose();
		// "Stopped" is never `None`: `None` is a legal aged evidence.
		let (Ok(chunks), Ok(aged)) = (chunks, aged) else {
			return Ok(None);
		};
		let candidate = StagedCandidate {
			gid: tuple.target.gid,
			target_digest: tuple.digest,
			predecessor_gid: tuple.base.active_gid,
			chunks: chunks.clone(),
			oldest_visible,
			aged,
		};
		let staged_rows = ready.entries.len() as u64;
		// The policy/target read for oldest_visible can yield. Do not publish a
		// result made stale while that read was in flight.
		if *maintenance.stop_signal().borrow()
			|| self.base_reclaim_pending().await?
			|| !self.overlap_tuple_current(tuple).await?
		{
			return Ok(None);
		}
		maintenance.select(crate::network::decision_proposals::MaintenanceStep::CertifyStage);
		if let Err(refusal) = index
			.stage_base_with_stop(
				candidate,
				ready.entries,
				ready.aged,
				Some(tuple.target.t),
				&stop,
			)
			.await?
		{
			tracing::debug!(?refusal, "read-only successor proof could not stage");
			return Ok(None);
		}
		let meta = index.base_meta().await?;
		let Some(staged) = meta.staged.filter(|staged| {
			staged.gid == tuple.target.gid && staged.target_digest == tuple.digest
		}) else {
			return Ok(None);
		};
		CertificationWork::add(&self.decisions.certification_work.staged_rows, staged_rows);
		self.decisions
			.built_gid
			.store(tuple.target.gid, std::sync::atomic::Ordering::Release);
		Ok(Some(crate::consensus::decisions::evidence::sign(
			&signer.key,
			ReportBody {
				gid: staged.gid,
				target_digest: staged.target_digest,
				reporter: tuple.signer,
				chunks: staged.chunks,
				oldest_visible: staged.oldest_visible,
			},
			tuple.signer,
		)))
	}

	/// One maintenance step under a lifecycle permit: activate a committed
	/// generation, then, only once this start has validated its certified
	/// base, build, stage and report the pending one. A step that is
	/// interrupted (cancelled at close) leaves the permit incomplete, which
	/// revokes this run's clean-shutdown record for good; none starts after
	/// close began. ADR 0707: the report goes through `maintenance`, whose wait
	/// is the step's one cut point; a stopped wait returns normally, so the
	/// permit completes through this ordinary path.
	pub(crate) async fn certification_step(
		self: &Arc<Self>,
		maintenance: &MaintenanceProposals<'_>,
		overlap: &mut Option<OverlapWorker>,
	) -> std::io::Result<()> {
		self.under_permit(async {
			#[cfg(test)]
			self.decisions
				.pause_at(super::child_writes::PauseStage::CertificationStep)
				.await;
			self.activate_committed().await?;
			// Test-only (wendelon ADR 0118): a held store activates, but does not
			// certify.
			#[cfg(test)]
			let held = self
				.decisions
				.hold_certification
				.load(std::sync::atomic::Ordering::Acquire);
			#[cfg(not(test))]
			let held = false;
			let validated = self
				.decisions
				.base_validated
				.load(std::sync::atomic::Ordering::Acquire);
			if held || !validated {
				if let Some(worker) = overlap.take() {
					worker.stop_and_join().await;
				}
				return Ok(());
			}
			self.certify_pending(maintenance, overlap).await?;
			Ok(())
		})
		.await
	}

	/// DC-269 (test only): this start's base-validated flag.
	#[cfg(test)]
	pub(crate) fn base_validated_for_test(&self) -> Arc<std::sync::atomic::AtomicBool> {
		self.decisions.base_validated.clone()
	}

	pub(super) async fn under_permit<T>(
		&self,
		work: impl std::future::Future<Output = std::io::Result<T>>,
	) -> std::io::Result<T> {
		under_permit(&self.slab, work).await
	}

	/// This server's certification progress: the same flags its reads and
	/// cleanup gate on.
	fn certification_progress(&self) -> CertificationProgress {
		CertificationProgress {
			built_gid: self.decisions.built_gid.clone(),
			validated: self.decisions.base_validated.clone(),
			behind: self.decisions.behind_boundary.clone(),
			work: self.decisions.certification_work.clone(),
		}
	}

	/// ADR 0699 S5a: validates the certified base before this start serves
	/// reads or builds and reports a successor.
	/// - The leader's cut is applied first, so the committed generation is
	///   the cluster's, not a stale local view.
	/// - A committed generation still staged here is activated (the crash
	///   between Commit and activation).
	/// - The active base must hash to its recorded chunks and those must be
	///   the committed certificate's.
	/// - After an unclean start every entry must have a stored copy with its
	///   content, or typed tombstone locations; only that discharges the
	///   owner's base-recovery obligation, which gates a clean close.
	pub(crate) async fn validate_certified_base(&self) -> Result<(), String> {
		use std::sync::atomic::Ordering;
		#[cfg(test)]
		self.decisions.pass_watches.adopt(self.slab.data_dir());
		if self.decisions.base_validated.load(Ordering::Acquire) {
			return Ok(());
		}
		let Some(index) = self.slab.persistent_index() else {
			return Ok(());
		};
		if self.decisions.signer.is_none() {
			return Ok(());
		}
		#[cfg(test)]
		if self.decisions.fail_base_validation.load(Ordering::Acquire) {
			return Err("test: base validation fails".into());
		}
		let proposals = self
			.decisions
			.proposals
			.clone()
			.ok_or("no decision proposals")?;
		let k = match proposals.cut().await {
			crate::network::decision_proposals::CutResponse::Cut(k) => k,
			_ => return Err("no leader cut yet".into()),
		};
		proposals
			.wait_applied(k, std::time::Duration::from_secs(5))
			.await
			.map_err(|error| error.to_string())?;
		self.under_permit(self.activate_committed())
			.await
			.map_err(|error| error.to_string())?;
		if self.decisions.behind_boundary.load(Ordering::Acquire) {
			return Err("behind the certified boundary".into());
		}
		// A stopped validation proves nothing: the base is not validated, and after an unclean
		// start its recovery stays owed, so that close is not recorded clean. The look before
		// the base is read is also the look after a stopped activation.
		let stop = self.decisions.pass_stop();
		let stopped = |Stopped| String::from("the base validation was stopped with maintenance");
		stop.check().map_err(stopped)?;
		let meta = index.base_meta().await.map_err(|error| error.to_string())?;
		let entries = index
			.base_entries_until(false, stop.clone())
			.await
			.map_err(|error| error.to_string())?
			.map_err(stopped)?;
		if
		/* ADR0170:helper-03 */
		cpu_bound_off_the_runtime_worker(|| {
			chunk_sums_until(stop.computed(Pass::ValidateHash, &entries))
		})
		.map_err(stopped)?
			!= meta.active_chunks
		{
			return Err("the active base does not hash to its recorded chunks".into());
		}
		let current = self
			.state_machine
			.read_state(|state| {
				state
					.decisions
					.as_ref()
					.and_then(|decisions| decisions.generations().current.clone())
			})
			.await;
		match &current {
			Some(cert) if cert.gid == meta.active_gid && cert.chunks != meta.active_chunks => {
				return Err("the active base is not the committed certificate".into());
			}
			Some(cert) if cert.gid != meta.active_gid => {
				return Err("the committed generation is not active yet".into());
			}
			None if meta.active_gid != 0 => {
				return Err("an active base without a committed generation".into());
			}
			_ => {}
		}
		let owner = self.slab.directory_owner();
		let unclean = owner
			.as_ref()
			.is_some_and(|owner| !owner.previous_shutdown_clean());
		if unclean {
			// Each copy awaits a read, of a length nobody bounds: the stop is looked at
			// before every copy, and so at least once for every row.
			let began = std::time::Instant::now();
			let mut looks = stop.awaited(Pass::ValidateStored, std::iter::repeat(()));
			let mut look = || looks.next().expect("the looks do not end");
			let mut check = StoredCheck::default();
			entries_are_stored(
				&self.slab,
				&self.state_machine,
				&entries,
				&mut look,
				&mut check,
			)
			.await
			.map_err(|not| match not {
				NotStored::Stopped => stopped(Stopped),
				NotStored::Refused(why) => why,
			})?;
			tracing::info!(
				entries = entries.len(),
				took_ms = began.elapsed().as_millis() as u64,
				frames_read = check.frames_read,
				copies_from_a_held_frame = check.copies_reused,
				rows_decoded = check.rows_decoded,
				chunks = check.chunks,
				chunks_one_by_one = check.chunks_one_by_one,
				listing_ms = check.listing.as_millis() as u64,
				reading_ms = check.reading.as_millis() as u64,
				digests_ms = check.digests.as_millis() as u64,
				"the active base's stored copies are proved after an unclean stop"
			);
			if let Some(owner) = &owner {
				owner.complete_base_recovery();
			}
		}
		self.decisions.base_validated.store(true, Ordering::Release);
		Ok(())
	}

	/// Activates the committed generation's staged candidate, if it is not
	/// active yet. A missing or mismatched candidate is behind the boundary.
	async fn activate_committed(&self) -> std::io::Result<()> {
		let progress = self.certification_progress();
		let activated = StoreCertification {
			slab: &self.slab,
			state_machine: &self.state_machine,
			progress: &progress,
			build: None,
			locks: &self.decisions.locks,
			#[cfg(test)]
			hold_activation: self
				.decisions
				.hold_activation
				.load(std::sync::atomic::Ordering::Acquire),
		}
		.activate_committed(&self.decisions.pass_stop())
		.await;
		// DC-281: whatever it did, a read waiting on this store's activation rechecks.
		self.decisions
			.activations
			.send_modify(|attempts| *attempts = attempts.wrapping_add(1));
		activated
	}

	/// Builds, stages and reports the pending target's candidate. Only a
	/// candidate whose every survivor is proved stored here is staged, and a
	/// report is signed only from the durable staged metadata.
	async fn certify_pending(
		self: &Arc<Self>,
		maintenance: &MaintenanceProposals<'_>,
		overlap: &mut Option<OverlapWorker>,
	) -> std::io::Result<()> {
		// DC-341: a flipped root can still own bounded reclaim work. Wait for
		// its requeued bursts before scanning or building the next target.
		if *maintenance.stop_signal().borrow() {
			return Ok(());
		}
		#[cfg(test)]
		if self
			.decisions
			.dc341_fail_pending_read_once
			.swap(false, Ordering::AcqRel)
		{
			return Err(std::io::Error::other("injected pending-marker read error"));
		}
		if self.base_reclaim_pending().await? {
			let current = if let Some(worker) = overlap.as_ref() {
				match self.overlap_tuple_current(&worker.tuple).await {
					Ok(current) => current,
					Err(error) => {
						if let Some(worker) = overlap.take() {
							worker.stop_and_join().await;
						}
						return Err(error);
					}
				}
			} else {
				true
			};
			if !current {
				if let Some(worker) = overlap.as_ref() {
					worker.cancel();
				}
				if overlap
					.as_ref()
					.is_some_and(|worker| worker.join.is_finished())
				{
					if let Some(worker) = overlap.take() {
						let _ = worker.join().await;
					}
				}
			}
			if overlap.is_none() {
				*overlap = self
					.start_overlap(maintenance.stop_signal().clone())
					.await?;
			}
			return Ok(());
		}
		let mut overlap_report = None;
		let current = if let Some(worker) = overlap.as_ref() {
			match self.overlap_tuple_current(&worker.tuple).await {
				Ok(current) => current,
				Err(error) => {
					if let Some(worker) = overlap.take() {
						worker.stop_and_join().await;
					}
					return Err(error);
				}
			}
		} else {
			true
		};
		if let Some(mut worker) = overlap.take() {
			if !current {
				worker.cancel();
			}
			let mut stop = maintenance.stop_signal().clone();
			let result = tokio::select! {
				biased;
				_ = async { stop.wait_for(|stopping| *stopping).await.map(|_| ()) } => {
					worker.cancel();
					let _ = (&mut worker.join).await;
					return Ok(());
				},
				result = &mut worker.join => result,
			};
			match result.map_err(|error| {
				std::io::Error::other(format!("successor proof task: {error}"))
			})?? {
				OverlapOutcome::Ready(ready) => {
					overlap_report = self.publish_overlap(ready, maintenance).await?;
				}
				OverlapOutcome::Refused(refusal) => {
					tracing::debug!(reason = %refusal.describe(), "read-only successor proof refused; serial path may repair after drain");
				}
			}
		}
		if !self
			.decisions
			.base_validated
			.load(std::sync::atomic::Ordering::Acquire)
			|| self
				.decisions
				.behind_boundary
				.load(std::sync::atomic::Ordering::Acquire)
		{
			return Ok(());
		}
		let report = if let Some(report) = overlap_report {
			Some(report)
		} else {
			let Some(repair) = self.repair_context() else {
				return Ok(());
			};
			let progress = self.certification_progress();
			StoreCertification {
				slab: &self.slab,
				state_machine: &self.state_machine,
				progress: &progress,
				locks: &self.decisions.locks,
				build: Some(CandidateBuild {
					repair: &repair,
					retention: self.mvcc_retention_policy,
					now_ms: self.clock.now_ms(),
					configured_window_ms: self.decisions.retention_window_ms,
					// The data server relies on this start's base validation for
					// the winners it inherits (ADR 0107 C5 keeps that unchanged).
					reprove_inherited: false,
					step: Some(maintenance.step()),
					stop: self.decisions.pass_stop(),
					early_proof_reads: true,
					#[cfg(test)]
					peer: Some(&self.decisions),
				}),
				#[cfg(test)]
				hold_activation: false,
			}
			.prepare_report()
			.await?
		};
		let Some(report) = report else {
			return Ok(());
		};
		#[cfg(test)]
		if self
			.decisions
			.skip_next_report
			.swap(false, std::sync::atomic::Ordering::AcqRel)
		{
			return Ok(());
		}
		maintenance.select(crate::network::decision_proposals::MaintenanceStep::CertifyReport);
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::CertificationBeforeReport)
			.await;
		// Publication released the slot. A report wait (or its cancellation)
		// must never keep the slot pinned. Recheck after the last possible pause.
		if *maintenance.stop_signal().borrow()
			|| !report_still_due(
				&self.state_machine,
				report.body.gid,
				report.body.target_digest,
				report.body.reporter.node,
			)
			.await
			|| *maintenance.stop_signal().borrow()
		{
			return Ok(());
		}
		// Replay basis: skipped above while applied state holds this node's
		// report, and signed from the durable staged metadata. An identical copy
		// returns ReportRecorded and inserts nothing; one after the target was
		// replaced or committed is refused StaleGeneration, and a different body
		// from the same reporter ReportMismatch
		// (`consensus/decisions/generations.rs:201-216`). A stopped wait does not
		// certify that the report failed: at reopen only the exact stored
		// candidate is restaged (`storage/index/certified_base.rs:464-466`) and a
		// different one for the same gid is refused (`certified_base.rs:410-415`),
		// so a report proposed again equals the committed one.
		#[cfg(test)]
		self.decisions
			.dc341_reports
			.lock()
			.unwrap()
			.push(report.clone());
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::CertificationAfterReportCheck)
			.await;
		let _ = maintenance.report(report).await;
		Ok(())
	}
}

/// Runs `work` under the store owner's lifecycle permit, completing it only
/// when `work` returns (an interrupted step leaves it incomplete).
pub(crate) async fn under_permit<T>(
	slab: &SlabManager,
	work: impl std::future::Future<Output = std::io::Result<T>>,
) -> std::io::Result<T> {
	let permit = match slab.directory_owner() {
		Some(owner) => Some(owner.lifecycle_permit()?),
		None => None,
	};
	let result = work.await;
	if let Some(permit) = permit {
		permit.complete();
	}
	result
}

/// ADR 0107 (wendelon): one store's certification progress in this process.
/// Created once per store and process (the data server's own flags, or a
/// recovering replacement's task), never per step.
#[derive(Clone, Default)]
pub(crate) struct CertificationProgress {
	/// The generation whose staged candidate this run built, or rebuilt and
	/// matched, with its proofs (0: none). Activating any other candidate does
	/// not inherit this run's validation.
	pub(crate) built_gid: Arc<std::sync::atomic::AtomicU64>,
	/// The store's data validated at its active generation in this run.
	pub(crate) validated: Arc<std::sync::atomic::AtomicBool>,
	/// A committed generation has no matching staged candidate here.
	pub(crate) behind: Arc<std::sync::atomic::AtomicBool>,
	/// Wendelon ADR 0123 (L2/L3): the certification work this store did.
	pub(crate) work: Arc<CertificationWork>,
}

/// Wendelon ADR 0123 (L2/L3): one store's certification work in this process,
/// for the per-member accounting: candidate builds attempted (a rebuild after a
/// restart counts again), base entries loaded by them, rows staged, activations,
/// and the rows of the bases they installed.
#[derive(Debug, Default)]
pub(crate) struct CertificationWork {
	pub(crate) builds: std::sync::atomic::AtomicU64,
	#[cfg(test)]
	pub(crate) overlap_needs_repair: std::sync::atomic::AtomicU64,
	#[cfg(test)]
	pub(crate) overlap_stop_joins: std::sync::atomic::AtomicU64,
	#[cfg(test)]
	build_started: std::sync::OnceLock<tokio::sync::watch::Sender<u64>>,
	pub(crate) base_entries_loaded: std::sync::atomic::AtomicU64,
	pub(crate) staged_rows: std::sync::atomic::AtomicU64,
	pub(crate) activations: std::sync::atomic::AtomicU64,
	pub(crate) activation_rows: std::sync::atomic::AtomicU64,
}

impl CertificationWork {
	#[cfg(test)]
	pub(crate) fn build_started(&self) -> tokio::sync::watch::Receiver<u64> {
		self.build_started
			.get_or_init(|| tokio::sync::watch::channel(0).0)
			.subscribe()
	}

	#[cfg(test)]
	fn note_build_started(&self) {
		let count = self.builds.load(std::sync::atomic::Ordering::Relaxed);
		self.build_started
			.get_or_init(|| tokio::sync::watch::channel(0).0)
			.send_replace(count);
	}
	fn add(counter: &std::sync::atomic::AtomicU64, by: u64) {
		counter.fetch_add(by, std::sync::atomic::Ordering::Relaxed);
	}

	/// (builds, base entries loaded, staged rows, activations, activation rows).
	/// Read only by tests (DC-286).
	#[cfg(test)]
	pub(crate) fn snapshot(&self) -> [u64; 5] {
		use std::sync::atomic::Ordering::Relaxed;
		[
			self.builds.load(Relaxed),
			self.base_entries_loaded.load(Relaxed),
			self.staged_rows.load(Relaxed),
			self.activations.load(Relaxed),
			self.activation_rows.load(Relaxed),
		]
	}
}

/// ADR 0107 (wendelon): what building a candidate needs beyond the store.
pub(crate) struct CandidateBuild<'a> {
	/// The store's signer, its repairs' sources and its locks.
	pub(crate) repair: &'a super::repair::RepairContext,
	pub(crate) retention: crate::storage::retention::MvccRetentionPolicy,
	pub(crate) now_ms: u64,
	/// Wendelon ADR 0121 D1: the store's configured ParentDecisions window. A
	/// store signs a report only under the bound window it is configured with,
	/// for a target carrying that window.
	pub(crate) configured_window_ms: u64,
	/// Prove the winners inherited from the active base too, once per new
	/// candidate (a recovered replacement, ADR 0107 C5).
	pub(crate) reprove_inherited: bool,
	/// DC-296 (Codex 01a20716): the decision maintenance pass's step word, selected through each
	/// phase of this build; `None` for any other caller (a recovering replacement), which
	/// never writes it.
	pub(crate) step: Option<&'a crate::network::decision_proposals::MaintenanceStepCell>,
	/// DC-296: the decision maintenance stop, observed before the build begins, between its
	/// proofs, before it stages, and inside every pass over the whole base; `PassStop::never`
	/// for any other caller (a recovering replacement), whose build nothing stops.
	pub(crate) stop: PassStop,
	/// Wendelon ADR 0130: the survivors' proof reads are made early, a window at a time, in an
	/// order that meets each frame once. The decision maintenance pass asks for it; any other
	/// caller (a recovering replacement) proves each survivor at its turn, as before.
	pub(crate) early_proof_reads: bool,
	/// Test-only: the data server's pause seams.
	#[cfg(test)]
	pub(crate) peer: Option<&'a super::child_writes::DecisionPeer>,
}

impl CandidateBuild<'_> {
	/// DC-296: selects `step` on the decision maintenance pass's word, if this build is its.
	fn select(&self, step: crate::network::decision_proposals::MaintenanceStep) {
		if let Some(word) = self.step {
			word.select(step);
		}
	}

	/// DC-296: whether the maintenance stop is set. A build that sees it returns nothing to
	/// report, through its step's ordinary path, so its lifecycle permit completes.
	pub(super) fn stopping(&self) -> bool {
		self.stop.seen()
	}
}

/// The overlapping worker has no repair context, staged-slot guard, writer,
/// fence or report path. Its only capabilities are proof reads and a stop
/// signal. The serial builder implements the same proof interface with its
/// existing repair capability.
pub(crate) struct ReadOnlyCandidateBuild<'a> {
	retention: crate::storage::retention::MvccRetentionPolicy,
	now_ms: u64,
	/// The maintenance stop or this worker's cancel, whichever is seen first.
	stop: PassStop,
	trace_tuple: &'a OverlapTuple,
	wake: &'a std::sync::Arc<tokio::sync::Notify>,
	#[cfg(test)]
	peer: Option<&'a super::child_writes::DecisionPeer>,
}

pub(super) trait CandidateProofMode {
	fn phase(&self, _phase: &'static str) {}
	fn manifest_released(&self) {}
	fn unproved(&self, refusal: super::reader::ReadRefusal) -> BuildRefusal {
		BuildRefusal::Incomplete(format!("{refusal:?}"))
	}
	#[cfg(test)]
	fn pause_before_first_manifest(&self) -> bool {
		false
	}
	fn retention(&self) -> &crate::storage::retention::MvccRetentionPolicy;
	fn now_ms(&self) -> u64;
	fn reprove_inherited(&self) -> bool;
	fn early_proof_reads(&self) -> bool;
	/// The stop of this build's passes over the whole base.
	fn pass_stop(&self) -> &PassStop;
	fn stopping(&self) -> bool {
		self.pass_stop().seen()
	}
	#[cfg(test)]
	fn peer(&self) -> Option<&super::child_writes::DecisionPeer>;
	async fn repair_child(
		&self,
		rsv: u64,
		ordinal: u16,
		generation: u64,
	) -> Result<(), BuildRefusal>;
}

impl CandidateProofMode for CandidateBuild<'_> {
	fn retention(&self) -> &crate::storage::retention::MvccRetentionPolicy {
		&self.retention
	}
	fn now_ms(&self) -> u64 {
		self.now_ms
	}
	fn reprove_inherited(&self) -> bool {
		self.reprove_inherited
	}
	fn early_proof_reads(&self) -> bool {
		self.early_proof_reads
	}
	fn pass_stop(&self) -> &PassStop {
		&self.stop
	}
	#[cfg(test)]
	fn peer(&self) -> Option<&super::child_writes::DecisionPeer> {
		self.peer
	}
	async fn repair_child(
		&self,
		rsv: u64,
		ordinal: u16,
		generation: u64,
	) -> Result<(), BuildRefusal> {
		super::repair::repair_child_in(self.repair, rsv, ordinal, generation)
			.await
			.map_err(|refusal| BuildRefusal::Incomplete(format!("{refusal:?}")))
	}
}

impl CandidateProofMode for ReadOnlyCandidateBuild<'_> {
	fn manifest_released(&self) {
		self.wake.notify_one();
	}
	fn unproved(&self, refusal: super::reader::ReadRefusal) -> BuildRefusal {
		BuildRefusal::NeedsRepair(format!("{refusal:?}"))
	}
	#[cfg(test)]
	fn pause_before_first_manifest(&self) -> bool {
		true
	}
	fn phase(&self, phase: &'static str) {
		overlap_phase(self.trace_tuple, phase);
	}
	fn retention(&self) -> &crate::storage::retention::MvccRetentionPolicy {
		&self.retention
	}
	fn now_ms(&self) -> u64 {
		self.now_ms
	}
	fn reprove_inherited(&self) -> bool {
		false
	}
	fn early_proof_reads(&self) -> bool {
		true
	}
	fn pass_stop(&self) -> &PassStop {
		&self.stop
	}
	#[cfg(test)]
	fn peer(&self) -> Option<&super::child_writes::DecisionPeer> {
		self.peer
	}
	async fn repair_child(
		&self,
		rsv: u64,
		ordinal: u16,
		_generation: u64,
	) -> Result<(), BuildRefusal> {
		Err(BuildRefusal::NeedsRepair(format!(
			"child ({rsv}, {ordinal})"
		)))
	}
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct OverlapTuple {
	open_nonce: u64,
	signer: crate::consensus::decisions::Signer,
	base: crate::storage::index::certified_base::BaseMeta,
	cut: crate::storage::index::certified_base::InstalledCut,
	target: crate::consensus::decisions::generations::Target,
	digest: [u8; 32],
}

/// A successful read-only proof, including the process-local token that
/// prevents proof-retiring cleanup until the serial owner consumes it.
struct OverlapReady {
	tuple: OverlapTuple,
	entries: Vec<BaseEntry>,
	aged: Vec<BaseEntry>,
	_result_guard: tokio::sync::OwnedRwLockReadGuard<()>,
}

enum OverlapOutcome {
	Ready(OverlapReady),
	Refused(BuildRefusal),
}

/// A cancelled worker also releases its leases. Wake reclaim even when it
/// exits before the manifest-to-survivor transition.
struct WakeOnExit(std::sync::Arc<tokio::sync::Notify>);

impl Drop for WakeOnExit {
	fn drop(&mut self) {
		self.0.notify_one();
	}
}

/// Owned by run_data, so forced cancellation aborts the proof task instead of
/// detaching a worker that can outlive the node. Normal stop cancels and joins.
pub(crate) struct OverlapWorker {
	tuple: OverlapTuple,
	cancel: tokio::sync::watch::Sender<bool>,
	join: tokio::task::JoinHandle<std::io::Result<OverlapOutcome>>,
	pub(crate) wake: std::sync::Arc<tokio::sync::Notify>,
	#[cfg(test)]
	join_witness: std::sync::Arc<CertificationWork>,
}

impl Drop for OverlapWorker {
	fn drop(&mut self) {
		self.join.abort();
	}
}

impl OverlapWorker {
	fn cancel(&self) {
		self.cancel.send_replace(true);
	}

	async fn join(mut self) -> std::io::Result<OverlapOutcome> {
		(&mut self.join)
			.await
			.map_err(|error| std::io::Error::other(format!("successor proof task: {error}")))?
	}

	pub(crate) async fn stop_and_join(self) {
		#[cfg(test)]
		let join_witness = self.join_witness.clone();
		self.cancel();
		if let Err(error) = self.join().await {
			tracing::warn!(%error, "read-only successor proof could not join cleanly");
		}
		#[cfg(test)]
		join_witness
			.overlap_stop_joins
			.fetch_add(1, Ordering::Release);
	}
}

/// ADR 0699 S5a, ADR 0107 (wendelon): a store's part in certified generations,
/// shared by the data server and a recovering replacement: activate the
/// committed candidate; build, stage and sign the report of the pending one.
pub(crate) struct StoreCertification<'a> {
	pub(crate) slab: &'a Arc<SlabManager>,
	pub(crate) state_machine: &'a crate::consensus::raft_storage::WendelonStateMachine,
	pub(crate) progress: &'a CertificationProgress,
	/// `None`: activation only.
	pub(crate) build: Option<CandidateBuild<'a>>,
	/// DC-272: the producer registry of this store's child persists (the data
	/// server's, or the recovery driver's on recovery storage); activation fences
	/// the producers of the intents it retires through it.
	pub(crate) locks: &'a super::child_writes::ParentLocks,
	/// Test-only: leave a committed generation staged, the crash row between
	/// Commit applied and local activation.
	#[cfg(test)]
	pub(crate) hold_activation: bool,
}

impl StoreCertification<'_> {
	/// Activates the committed generation's staged candidate, if it is not
	/// active yet. A missing or mismatched candidate is behind the boundary.
	pub(crate) async fn activate_committed(&self, stop: &PassStop) -> std::io::Result<()> {
		use std::sync::atomic::Ordering;
		let Some(index) = self.slab.persistent_index() else {
			return Ok(());
		};
		let current = self
			.state_machine
			.read_state(|state| {
				state
					.decisions
					.as_ref()
					.and_then(|decisions| decisions.generations().current.clone())
			})
			.await;
		let Some(cert) = current else {
			return Ok(());
		};
		#[cfg(test)]
		if self.hold_activation {
			return Ok(());
		}
		// DC-269: an installed generation's cut is checked against (or, when an
		// earlier build left it unconfirmed, written from) this trusted
		// certificate; another cut fails closed.
		use crate::storage::index::certified_base::CutConfirmation;
		match index
			.confirm_installed_cut(cert.gid, cert.chunks.clone(), cert.t)
			.await?
		{
			CutConfirmation::NotInstalled => {}
			CutConfirmation::Upgraded => {
				tracing::info!(
					gid = cert.gid,
					t = cert.t,
					"the installed base's cut was written from its committed certificate"
				);
				return Ok(());
			}
			CutConfirmation::Confirmed => return Ok(()),
			// The committed generation is installed here with other chunks: it is
			// not this certificate's base, and nothing is confirmed or written.
			CutConfirmation::OtherBase => {
				return Err(std::io::Error::new(
					std::io::ErrorKind::InvalidData,
					format!(
						"generation {} is installed with chunks other than its committed certificate's",
						cert.gid
					),
				));
			}
		}
		// A candidate this run did not build and prove (one recovered from
		// before this start) inherits no validation: reads and readiness close
		// before it is installed, and after an unclean start its proof is owed
		// again before any close may record the directory clean.
		if self.progress.built_gid.load(Ordering::Acquire) != cert.gid {
			self.progress.validated.store(false, Ordering::Release);
			if let Some(owner) = self.slab.directory_owner()
				&& !owner.previous_shutdown_clean()
			{
				owner.require_base_recovery();
			}
		}
		// DC-345: verify the published binding or read back the inventory before taking any
		// producer stripe. The staged-slot guard from this read remains held
		// through the root flip. A cut barrier closes intent admission before
		// the stripe snapshot; only stripes with existing intents are fenced.
		#[cfg(test)]
		super::child_writes::registry_probe::note(
			self.slab.data_dir(),
			super::child_writes::registry_probe::Role::ActivationFence,
			self.locks,
		);
		let activation = Activation {
			gid: cert.gid,
			target_digest: cert.target_digest,
			predecessor_gid: cert.predecessor_gid,
			chunks: cert.chunks.clone(),
			t: cert.t,
		};
		let validated = self.progress.validated.load(Ordering::Acquire)
			&& self.progress.built_gid.load(Ordering::Acquire) == cert.gid;
		let result = match index
			.preverify_committed_until(&activation, cert.oldest_visible, validated, stop)
			.await?
		{
			Ok(verified) => {
				let barrier = index.raise_cut_barrier(&verified, &activation).await?;
				let closed = index
					.closed_intent_stripes(&barrier, self.locks.stripe_count())
					.await?;
				let fence = self.locks.fence_closed(closed).await;
				index
					.activate_verified(activation, barrier, fence, verified)
					.await?
			}
			Err(refusal) => Err(refusal),
		};
		match result {
			Ok(()) => {
				CertificationWork::add(&self.progress.work.activations, 1);
				CertificationWork::add(
					&self.progress.work.activation_rows,
					cert.chunks.iter().map(|chunk| chunk.count).sum(),
				);
				Ok(())
			}
			// Wendelon ADR 0122 D3: inconsistent aged evidence is damaged staging
			// too: nothing was installed, labelled or cleared.
			Err(
				ActivateRefusal::NoMatchingCandidate
				| ActivateRefusal::StagedRowsMismatch
				| ActivateRefusal::AgedEvidenceMismatch,
			) => {
				self.progress.behind.store(true, Ordering::Release);
				Ok(())
			}
			// The maintenance owner stopped while the staged rows were verified. That says
			// nothing about them: nothing is marked, the committed generation stays staged,
			// and the next start activates it. Nothing may follow this but a look at the
			// stop, and both callers in the service take one next.
			Err(ActivateRefusal::Stopped) => Ok(()),
		}
	}

	/// Builds and durably stages the pending target's candidate, then signs
	/// its report from the staged metadata. `None` when there is nothing to
	/// report: no pending target, a base not at its predecessor, a candidate
	/// not proved, or this store's report already applied. Only a candidate
	/// whose every survivor is proved stored here is staged.
	/// The one closed-set and policy snapshot shared by serial and read-only builds.
	async fn closed_work(
		&self,
		local: crate::consensus::decisions::Signer,
		configured_window: u64,
	) -> Option<Work> {
		self.state_machine
			.read_state(move |state| {
				let decisions = state.decisions.as_ref()?;
				let pending = decisions.generations().pending.clone()?;
				// Wendelon ADR 0121 D1: a store whose configured window is not the
				// bound one signs for no generation, and no target of another window.
				if crate::consensus::decisions::retention_gate(state, configured_window).is_err()
					|| pending.target.retention.window_ms != configured_window
				{
					return None;
				}
				// Wendelon ADR 0115: a target is reported only with the policy the
				// outcomes at its cut require; unadmitted, an excluding target never is.
				// Wendelon ADR 0122 D2: and with exactly the aged component its cut implies;
				// a policy this build does not know is never reported.
				if pending.target.survivor_policy
					!= crate::consensus::decisions::generations::compose_survivor_policy(
						state.pd_survivor_policy_at(pending.target.t),
						pending.target.retention.floor_ms,
					) {
					return None;
				}
				let excluding = crate::consensus::decisions::generations::policy_excludes_drops(
					pending.target.survivor_policy,
				);
				let mut excluded: BTreeMap<(TenantId, TableObjectId), bool> = BTreeMap::new();
				let mut children = Vec::new();
				for body in decisions
					.bodies()
					.range(..=pending.target.t)
					.map(|(_, body)| body)
				{
					if !matches!(body.status, ParentStatus::Accepted { .. }) {
						continue;
					}
					let tenant = body.claim.key.tenant;
					let table = super::child_writes::parent_table(body.claim.key.namespace);
					// ADR 0115: an excluded table's children are skipped before any
					// generation, descriptor or plan lookup (memoized per table).
					if excluding
						&& *excluded.entry((tenant, table)).or_insert_with(|| {
							state.pd_excluded_at(tenant, table, pending.target.t)
						}) {
						continue;
					}
					let generation = if table == TableObjectId::DEFAULT_KV {
						0
					} else {
						super::child_writes::recorded_latest_table_descriptor(state, tenant, table)
							.map_or(u64::MAX, |descriptor| descriptor.schema_generation)
					};
					for (ordinal, child) in body.claim.children.iter().enumerate() {
						// ADR 0107 C2: a plan member counts for this store iff it
						// names this slot at an incarnation in this store's
						// recorded ancestry (only itself, for a store never
						// replaced). Copy eligibility only: the store still holds,
						// proves and signs for its own copy.
						let names_this_store =
							crate::consensus::decisions::holds(state, child, local)
								== crate::consensus::decisions::Holding::NamedInPlan;
						if !names_this_store {
							// This store holds no copy of the closed set.
							return None;
						}
						children.push(ClosedChild {
							tenant,
							table,
							generation,
							recorded: super::reader::AcceptedChild {
								rsv: body.rsv,
								ordinal: ordinal as u16,
								claim_digest: body.claim_digest,
								rows: child.rows,
								content: child.content,
								commit_hlc: body.claim.commit_hlc,
							},
						});
					}
				}
				Some(Work { pending, children })
			})
			.await
	}

	pub(crate) async fn prepare_report(
		&self,
	) -> std::io::Result<Option<crate::consensus::decisions::Signed<ReportBody>>> {
		let Some(build) = self.build.as_ref() else {
			return Ok(None);
		};
		let Some(index) = self.slab.persistent_index() else {
			return Ok(None);
		};
		// DC-296: a step that reaches its build after the stop builds nothing.
		if build.stopping() {
			return Ok(None);
		}
		let signer = build.repair.signer.clone();
		let local = signer.signer;
		let configured_window = build.configured_window_ms;
		build.select(crate::network::decision_proposals::MaintenanceStep::CertifyClosedSet);
		let work = self.closed_work(local, configured_window).await;
		let Some(Work { pending, children }) = work else {
			return Ok(None);
		};
		let exclusion = crate::consensus::decisions::generations::policy_excludes_drops(
			pending.target.survivor_policy,
		)
		.then_some(pending.target.t);
		// Wendelon ADR 0122 D1: the signed floor the build omits aged governed winners below.
		let aged_floor = crate::consensus::decisions::generations::policy_omits_aged(
			pending.target.survivor_policy,
		)
		.then(|| pending.target.retention.floor_hlc())
		.flatten();
		build.select(crate::network::decision_proposals::MaintenanceStep::CertifyBuild);
		let meta = index.base_meta().await?;
		if meta.active_gid != pending.target.predecessor_gid {
			return Ok(None);
		}
		let gid = pending.target.gid;
		let built = &self.progress.built_gid;
		// DC-296: whether this call reuses a candidate this process built (no build, no stage).
		let mut reused = true;
		match meta.staged.as_ref() {
			Some(staged) if staged.gid == gid => {
				// A candidate recovered from before this start: rebuilt with this
				// start's proofs, it must reproduce the staged evidence, and then
				// its staged rows are restored to exactly that inventory. A
				// mismatch fails closed: nothing is overwritten and nothing is
				// reported. This holds whether or not its report is recorded.
				if staged.target_digest != pending.digest
					|| staged.predecessor_gid != pending.target.predecessor_gid
				{
					return Ok(None);
				}
				if built.load(std::sync::atomic::Ordering::Acquire) != gid {
					reused = false;
					let (entries, aged) = match self
						.build_candidate(
							build,
							&index,
							&children,
							exclusion,
							aged_floor,
							None,
							#[cfg(test)]
							None,
						)
						.await
					{
						Ok(built) => built,
						Err(refusal) => {
							tracing::debug!(reason = %refusal.describe(), "a recovered candidate base is not proved");
							return Ok(None);
						}
					};
					// Wendelon ADR 0122 D3: the omission is signed evidence too; rebuilt,
					// it must reproduce the staged aged evidence exactly.
					let Ok(rebuilt_aged) =
						rebuilt_aged_evidence(&build.stop, aged_floor.is_some(), &aged)
					else {
						return Ok(None);
					};
					if rebuilt_aged != staged.aged {
						tracing::warn!(
							gid,
							staged = ?staged.aged,
							rebuilt = ?rebuilt_aged,
							"a recovered candidate's aged evidence does not match its staged evidence"
						);
						return Ok(None);
					}
					// Wendelon ADR 0121 R2: the staged least visible row is signed
					// evidence too; rebuilt under the frozen target, it must reproduce
					// it, or nothing is restaged, reported or overwritten.
					let Ok(oldest_visible) = self
						.oldest_visible(&pending.target.retention, &entries, &build.stop)
						.await
					else {
						return Ok(None);
					};
					if oldest_visible != staged.oldest_visible {
						tracing::warn!(
							gid,
							staged = ?staged.oldest_visible,
							rebuilt = ?oldest_visible,
							"a recovered candidate's least visible row does not match its staged evidence"
						);
						return Ok(None);
					}
					// DC-296: the last observation; a stop after it lets the submitted
					// stage finish under its owner.
					if build.stopping() {
						return Ok(None);
					}
					build.select(crate::network::decision_proposals::MaintenanceStep::CertifyStage);
					if let Err(refusal) = index
						.restage_base_with_stop(
							staged.clone(),
							entries,
							aged,
							Some(pending.target.t),
							&build.stop,
						)
						.await?
					{
						if refusal == StageRefusal::Stopped {
							tracing::debug!(
								gid,
								"recovered candidate staging stopped with maintenance"
							);
						} else {
							tracing::warn!(
								?refusal,
								gid,
								"a recovered candidate base does not match its staged evidence"
							);
						}
						return Ok(None);
					}
					built.store(gid, std::sync::atomic::Ordering::Release);
				}
			}
			_ => {
				reused = false;
				#[cfg(test)]
				let twin = build.peer.and_then(|peer| {
					let twin = peer.reference_progress.claim_twin()?;
					assert!(
						peer.ungrouped_proofs
							.load(std::sync::atomic::Ordering::Acquire)
					);
					assert_eq!(
						peer.compare_ungrouped
							.load(std::sync::atomic::Ordering::Acquire),
						0
					);
					Some(twin)
				});
				let (entries, aged) = match self
					.build_candidate(
						build,
						&index,
						&children,
						exclusion,
						aged_floor,
						None,
						#[cfg(test)]
						twin.as_ref(),
					)
					.await
				{
					Ok(built) => built,
					Err(refusal) => {
						#[cfg(test)]
						if let Some(twin) = &twin {
							twin.refused(refusal.describe());
						}
						#[cfg(test)]
						if let Some(peer) = build.peer {
							peer.build_refusals.lock().unwrap().push(refusal.describe());
						}
						tracing::debug!(reason = %refusal.describe(), "no candidate base for the pending generation");
						return Ok(None);
					}
				};
				// Test-only (Wendelon ADR 0130): the same candidate from the same inputs with
				// every survivor proved on the ordinary path, compared whole.
				#[cfg(test)]
				if let Some(peer) = build.peer
					&& let invocation = peer
						.compare_ungrouped
						.swap(0, std::sync::atomic::Ordering::AcqRel)
					&& invocation != 0
				{
					use std::sync::atomic::Ordering::Release;
					peer.reference_progress.begin(invocation);
					peer.ungrouped_proofs.store(true, Release);
					peer.reference_progress.before_first().await;
					let ungrouped = self
						.build_candidate(
							build,
							&index,
							&children,
							exclusion,
							aged_floor,
							None,
							#[cfg(test)]
							None,
						)
						.await;
					peer.ungrouped_proofs.store(false, Release);
					peer.reference_progress.publish(
						matches!(&ungrouped, Ok((other, other_aged)) if *other == entries && *other_aged == aged),
					);
				}
				#[cfg(test)]
				let oldest_visible = dc347_probe::scope(
					local.node,
					gid,
					self.oldest_visible(&pending.target.retention, &entries, &build.stop),
				)
				.await;
				#[cfg(not(test))]
				let oldest_visible = self
					.oldest_visible(&pending.target.retention, &entries, &build.stop)
					.await;
				let Ok(oldest_visible) = oldest_visible else {
					return Ok(None);
				};
				#[cfg(test)]
				dc347_probe::trace(
					"hash_begin",
					entries.len(),
					self.state_machine.dc347_lock_id(),
				);
				let candidate = /* ADR0170:helper-05 */ cpu_bound_off_the_runtime_worker(|| {
					Ok::<_, Stopped>(StagedCandidate {
						gid,
						target_digest: pending.digest,
						predecessor_gid: meta.active_gid,
						chunks: chunk_sums_until(build.stop.computed(Pass::ReportHash, &entries))?,
						oldest_visible,
						aged: aged_floor
							.map(|_| aged_evidence_until(&build.stop, Pass::ReportHash, &aged))
							.transpose()?,
					})
				});
				let Ok(candidate) = candidate else {
					return Ok(None);
				};
				#[cfg(test)]
				dc347_probe::trace(
					"hash_end",
					entries.len(),
					self.state_machine.dc347_lock_id(),
				);
				#[cfg(test)]
				if let Some(twin) = &twin {
					twin.proved();
				}
				let staged = entries.len() as u64;
				// DC-296: the last observation; a stop after it lets the submitted stage
				// finish under its owner.
				if build.stopping() {
					return Ok(None);
				}
				build.select(crate::network::decision_proposals::MaintenanceStep::CertifyStage);
				#[cfg(test)]
				let ack = twin.as_ref().map(|_| reference_progress::twin::StageAck {
					gid,
					target_digest: candidate.target_digest,
					chunks: candidate.chunks.clone(),
				});
				if index
					.stage_base_with_stop(
						candidate,
						entries,
						aged,
						Some(pending.target.t),
						&build.stop,
					)
					.await?
					.is_err()
				{
					return Ok(None);
				}
				#[cfg(test)]
				if let (Some(twin), Some(ack)) = (&twin, ack) {
					twin.staged(ack);
				}
				CertificationWork::add(&self.progress.work.staged_rows, staged);
				built.store(gid, std::sync::atomic::Ordering::Release);
			}
		}
		// Report only what is durably staged.
		if pending.reports.contains_key(&local.node) {
			return Ok(None);
		}
		// DC-296: the staged readback and signature are `CertifyStage` on every path. A reused
		// candidate selects it here; a path that staged or restaged keeps its selection, and its
		// time.
		if reused {
			build.select(crate::network::decision_proposals::MaintenanceStep::CertifyStage);
			#[cfg(test)]
			if let Some(peer) = build.peer {
				peer.pause_at(super::child_writes::PauseStage::CertificationReusedReadback)
					.await;
			}
		}
		let meta = index.base_meta().await?;
		let Some(staged) = meta.staged.filter(|staged| {
			staged.gid == pending.target.gid && staged.target_digest == pending.digest
		}) else {
			return Ok(None);
		};
		if build.stopping()
			|| !report_still_due(self.state_machine, gid, pending.digest, local.node).await
			|| build.stopping()
		{
			return Ok(None);
		}
		Ok(Some(crate::consensus::decisions::evidence::sign(
			&signer.key,
			ReportBody {
				gid: staged.gid,
				target_digest: staged.target_digest,
				reporter: local,
				chunks: staged.chunks,
				oldest_visible: staged.oldest_visible,
			},
			local,
		)))
	}

	/// The child's manifest, repairing the child once if the local copy is
	/// missing or incomplete.
	async fn proved_manifest<M: CandidateProofMode>(
		&self,
		build: &M,
		index: &crate::storage::index::PersistentLocalIndex,
		table: TableObjectId,
		tenant: TenantId,
		generation: u64,
		child: &super::reader::AcceptedChild,
	) -> Result<Vec<crate::storage::index::parent_intents::OwnedVersion>, BuildRefusal> {
		use super::reader::{LocalChild, ReadRefusal, local_child_in};
		let unproved = |refusal: ReadRefusal| build.unproved(refusal);
		if let LocalChild::Ready(manifest) = local_child_in(index, table, tenant, child)
			.await
			.map_err(unproved)?
		{
			return Ok(manifest);
		}
		#[cfg(test)]
		if let Some(peer) = build.peer() {
			peer.pause_at(super::child_writes::PauseStage::ReaderBeforeRepair)
				.await;
		}
		build
			.repair_child(child.rsv, child.ordinal, generation)
			.await?;
		match local_child_in(index, table, tenant, child)
			.await
			.map_err(unproved)?
		{
			LocalChild::Ready(manifest) => Ok(manifest),
			LocalChild::Missing => Err(BuildRefusal::Incomplete(format!(
				"({}, {}) is still incomplete after repair",
				child.rsv, child.ordinal
			))),
		}
	}

	/// Wendelon ADR 0121 D3: the least HLC of `entries`' governed, live
	/// versions at or above `cut`'s floor; PK tables and tombstones never count.
	/// Membership is unchanged by age (D4): this only summarizes it.
	async fn oldest_visible(
		&self,
		cut: &crate::consensus::decisions::generations::RetentionCut,
		entries: &[BaseEntry],
		stop: &PassStop,
	) -> Result<Option<crate::schema::HybridTimestamp>, Stopped> {
		if cut.window_ms == 0 {
			// The zero-window serial control isolates this hash from earlier
			// candidate-build handoffs. This read barrier exists only while
			// that specific test pause is armed; ordinary zero-window reads stay absent.
			#[cfg(test)]
			if dc347_probe::zero_site(2) {
				tokio::task::yield_now().await;
				let machine = self.state_machine.dc347_lock_id();
				self.state_machine
					.read_state(move |_| dc347_probe::reached(machine))
					.await;
				dc347_probe::trace("read_release", entries.len(), machine);
			}

			return Ok(None);
		}
		let floor = cut.floor_hlc();
		let tables = /* ADR0170:helper-06 */
			cpu_bound_off_the_runtime_worker(|| tables_of(stop, Pass::OldestVisible, entries))?;
		#[cfg(test)]
		let dc347_machine = self.state_machine.dc347_lock_id();
		let governed: BTreeSet<(TenantId, TableObjectId)> = self
			.state_machine
			.read_state(move |state| {
				#[cfg(test)]
				dc347_probe::reached(dc347_machine);
				tables
					.into_iter()
					.filter(|(tenant, table)| state.retention_governed(*tenant, *table))
					.collect()
			})
			.await;
		#[cfg(test)]
		dc347_probe::trace("read_release", entries.len(), dc347_machine);
		/* ADR0170:helper-07 */
		cpu_bound_off_the_runtime_worker(|| {
			let mut least: Option<crate::schema::HybridTimestamp> = None;
			for entry in stop.computed(Pass::OldestVisible, entries) {
				let entry = entry?;
				if !entry.tombstone
					&& governed.contains(&(entry.tenant, entry.table))
					&& floor.is_none_or(|floor| entry.hlc >= floor)
					&& least.is_none_or(|least| entry.hlc < least)
				{
					least = Some(entry.hlc);
				}
			}
			Ok(least)
		})
	}

	/// The candidate base: the active base, superseded per key by the newest
	/// winning version of the closed set's Accepted children.
	/// - Each child's complete local intent must match its recorded child, with
	///   a canonical manifest and every version owned by it (the S4 proof),
	///   repaired once if missing.
	/// - Each winning version from a child must be stored here with its
	///   content, or as typed tombstone locations, repaired once and proved
	///   again.
	/// - With `reprove_inherited`, each winner inherited from the active base
	///   is proved stored here with its content too (ADR 0107 C5).
	/// - Every table in the candidate, inherited ones included, must keep the
	///   frozen policy.
	async fn build_candidate<M: CandidateProofMode>(
		&self,
		build: &M,
		index: &crate::storage::index::PersistentLocalIndex,
		children: &[ClosedChild],
		exclusion: Option<u64>,
		aged_floor: Option<crate::schema::HybridTimestamp>,
		manifest_lease: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
		#[cfg(test)] twin: Option<&reference_progress::twin::TwinRun<'_>>,
	) -> Result<(Vec<BaseEntry>, Vec<BaseEntry>), BuildRefusal> {
		use survivor_proofs::{ProofWindow, Slot};
		let storage = |error: std::io::Error| BuildRefusal::Storage(error.to_string());
		let unproved = |refusal: super::reader::ReadRefusal| build.unproved(refusal);
		let stop = build.pass_stop();
		let stopped = |Stopped| BuildRefusal::Stopped;
		let mut inherited = index
			.base_entries_until(false, stop.clone())
			.await
			.map_err(storage)?
			.map_err(stopped)?;
		CertificationWork::add(&self.progress.work.builds, 1);
		#[cfg(test)]
		self.progress.work.note_build_started();
		CertificationWork::add(
			&self.progress.work.base_entries_loaded,
			inherited.len() as u64,
		);
		// Wendelon ADR 0115: an excluding target drops every inherited entry of a
		// (tenant, table) whose drop was finalized at or before its cut: one keyed
		// outcome lookup per distinct table in the base, never an enumeration.
		if let Some(t) = exclusion {
			let tables = /* ADR0170:helper-08 */
				cpu_bound_off_the_runtime_worker(|| {
					tables_of(stop, Pass::BuildCandidate, &inherited)
				})
				.map_err(stopped)?;
			let excluded: BTreeSet<(TenantId, TableObjectId)> = self
				.state_machine
				.read_state(move |state| {
					tables
						.into_iter()
						.filter(|(tenant, table)| state.pd_excluded_at(*tenant, *table, t))
						.collect()
				})
				.await;
			/* ADR0170:helper-09 */
			inherited = cpu_bound_off_the_runtime_worker(|| {
				let mut kept = Vec::with_capacity(inherited.len());
				for entry in stop.computed(Pass::BuildCandidate, inherited) {
					let entry = entry?;
					if !excluded.contains(&(entry.tenant, entry.table)) {
						kept.push(entry);
					}
				}
				Ok(kept)
			})
			.map_err(stopped)?;
		}
		// Per key: the entry, and the child it comes from (None: the base).
		let mut winners: BTreeMap<Slot, (BaseEntry, Option<usize>)> =
			/* ADR0170:helper-10 */ cpu_bound_off_the_runtime_worker(|| {
				let mut winners = BTreeMap::new();
				for entry in stop.computed(Pass::BuildCandidate, inherited) {
					let entry = entry?;
					winners.insert(
						(entry.tenant, entry.table, entry.key_identity),
						(entry, None),
					);
				}
				Ok(winners)
			})
			.map_err(stopped)?;
		let mut descriptors = BTreeMap::new();
		for (at, child) in children.iter().enumerate() {
			// Test-only: a pause at the boundary between two children's proofs.
			#[cfg(test)]
			if (at > 0 || build.pause_before_first_manifest())
				&& let Some(peer) = build.peer()
			{
				peer.pause_at(super::child_writes::PauseStage::CertificationBetweenProofs)
					.await;
			}
			// DC-296: the stop is observed between proofs; nothing is staged yet.
			if build.stopping() {
				return Err(BuildRefusal::Stopped);
			}
			let (tenant, table, generation) = (child.tenant, child.table, child.generation);
			// Wendelon ADR 0156 D1: the table's retained generations, its recorded
			// one among them; every survivor of the table resolves among them.
			let generations = self
				.state_machine
				.read_state(move |state| {
					super::child_writes::recorded_table_generations(state, tenant, table)
						.filter(|generations| generations.at(generation).is_some())
				})
				.await
				.ok_or(BuildRefusal::NotInPlan)?;
			let manifest = self
				.proved_manifest(build, index, table, tenant, generation, &child.recorded)
				.await?;
			/* ADR0170:helper-11 */
			cpu_bound_off_the_runtime_worker(|| -> Result<(), BuildRefusal> {
				for version in &manifest {
					let tombstone = generations.is_tombstone(version);
					let candidate = BaseEntry {
						tenant,
						table,
						key_identity: version.key_identity,
						hlc: version.hlc,
						row_digest: version.row_digest,
						tombstone,
						// Set once the survivor is proved below.
						position: 0,
					};
					let slot = (tenant, table, version.key_identity);
					match winners.get(&slot) {
						Some((current, _)) if current.hlc > candidate.hlc => {}
						Some((current, _)) if current.hlc == candidate.hlc => {
							if current.row_digest != candidate.row_digest
								|| current.tombstone != candidate.tombstone
							{
								return Err(BuildRefusal::Conflict);
							}
						}
						_ => {
							winners.insert(slot, (candidate, Some(at)));
						}
					}
				}
				Ok(())
			})?;
			descriptors.insert((tenant, table), generations);
		}
		let captured = CapturedChildProofs {
			winners,
			descriptors,
		};
		drop(manifest_lease);
		build.manifest_released();
		build.phase("manifest_end");
		let CapturedChildProofs {
			mut winners,
			descriptors,
		} = captured;
		// The frozen policy holds for every table in the candidate.
		let (retention_window_ms, table_schemas, table_lifecycle) = self
			.state_machine
			.read_state(|state| {
				(
					state.retention_window_ms(),
					state.table_schemas.clone(),
					state.table_lifecycle.clone(),
				)
			})
			.await;
		let aged = /* ADR0170:helper-12 */ cpu_bound_off_the_runtime_worker(|| -> Result<Vec<BaseEntry>, BuildRefusal> {
			let mut tables = BTreeSet::new();
			for key in stop.computed(Pass::BuildCandidate, winners.keys()) {
				let (tenant, table, _) = key.map_err(stopped)?;
				tables.insert((*tenant, *table));
			}
			for &(tenant, table) in &tables {
				if crate::storage::retention::effective_table_retention(
					build.retention(),
					table_lifecycle.retention_policy(tenant, table),
					build.now_ms(),
				)
				.floor
				.is_some()
				{
					return Err(BuildRefusal::Policy);
				}
			}
			// Wendelon ADR 0122 D1: only now, after every ordinary rule (exclusions, newest
			// per key, the equal-HLC refusal), every governed winner strictly below the
			// signed floor leaves the candidate, inherited or from a child, data or
			// tombstone. Those omitted are the staged aged evidence (D3).
			let mut aged = Vec::new();
			if let Some(floor) = aged_floor {
				// One entry for each table of the candidate, not for each row.
				let governed: BTreeSet<(TenantId, TableObjectId)> = tables
					.into_iter()
					.filter(|(tenant, table)| {
						retention_governs(
							retention_window_ms,
							&table_schemas,
							&table_lifecycle,
							*tenant,
							*table,
						)
					})
					.collect();
				aged = omit_aged(stop, &mut winners, &governed, floor).map_err(stopped)?;
			}
			Ok(aged)
		})?;
		// Prove every survivor that comes from a child; repair a child once.
		//
		// Wendelon ADR 0130: with early proof reads the candidate is taken a window of its
		// logical order at a time. A window's reads are made first, in an order that meets each
		// frame once, and their proofs saved; then this loop visits the window in logical order,
		// as it always has. Without them there is one window, the whole candidate, and no early
		// proof.
		#[cfg(test)]
		let early_proof_reads = build.early_proof_reads()
			&& !build.peer().is_some_and(|peer| {
				peer.ungrouped_proofs
					.load(std::sync::atomic::Ordering::Acquire)
			});
		#[cfg(not(test))]
		let early_proof_reads = build.early_proof_reads();
		#[cfg(test)]
		if let Some(twin) = twin {
			twin.begin().await;
		}
		let mut early = early_proof_reads
			.then(|| /* ADR0170:helper-13 */ cpu_bound_off_the_runtime_worker(|| ProofWindow::reserved(winners.len())));
		#[cfg(test)]
		if let (Some(window), Some(peer)) = (early.as_mut(), build.peer()) {
			window.report_to(peer.proof_reads.clone());
		}
		let window_rows = early.as_ref().map_or(usize::MAX, ProofWindow::rows);
		// ADR 0107 C5: a recovered replacement proves what it inherits from its own stored
		// data before it signs for it: all of it here, a chunk at a time, before any child.
		if build.reprove_inherited() {
			let inherited =
				cpu_bound_off_the_runtime_worker(|| -> Result<Vec<BaseEntry>, Stopped> {
					let mut inherited = Vec::new();
					for winner in stop.computed(Pass::BuildCandidate, winners.values()) {
						let (entry, source) = winner?;
						if source.is_none() {
							inherited.push(*entry);
						}
					}
					Ok(inherited)
				})
				.map_err(stopped)?;
			let mut look = || stop.check();
			let mut check = StoredCheck::default();
			entries_are_stored(
				self.slab,
				self.state_machine,
				&inherited,
				&mut look,
				&mut check,
			)
			.await
			.map_err(|not| match not {
				NotStored::Stopped => BuildRefusal::Stopped,
				NotStored::Refused(why) => BuildRefusal::Incomplete(why),
			})?;
		}
		let mut repaired = std::collections::BTreeSet::new();
		let mut after: Option<Slot> = None;
		loop {
			let from = match after {
				Some(slot) => std::ops::Bound::Excluded(slot),
				None => std::ops::Bound::Unbounded,
			};
			if let Some(window) = early.as_mut() {
				window
					.prove_early(self.slab, &winners, from, &descriptors, build)
					.await?;
				// Test-only: a pause with the window's early proofs made and none used.
				#[cfg(test)]
				if let Some(peer) = build.peer() {
					peer.pause_at(super::child_writes::PauseStage::CertificationEarlyProofsMade)
						.await;
				}
			}
			let mut visited = 0usize;
			let mut remaining = winners
				.range_mut::<Slot, _>((from, std::ops::Bound::Unbounded))
				.take(window_rows)
				.peekable();
			loop {
				// Borrow and visit a contiguous inherited run synchronously. Async
				// reproof and child-proof actions remain in the original loop below.
				if !build.reprove_inherited()
					&& remaining
						.peek()
						.is_some_and(|(_, (_, source))| source.is_none())
				{
					/* ADR0170:helper-14 */
					cpu_bound_off_the_runtime_worker(|| -> Result<(), BuildRefusal> {
						while remaining
							.peek()
							.is_some_and(|(_, (_, source))| source.is_none())
						{
							let (slot, _) = remaining.next().unwrap();
							let _saved = early.as_mut().and_then(|window| window.take(visited));
							visited += 1;
							after = Some(*slot);
							if build.stopping() {
								return Err(BuildRefusal::Stopped);
							}
						}
						Ok(())
					})?;
				}
				let Some((slot, (entry, source))) = remaining.next() else {
					break;
				};
				let saved = early.as_mut().and_then(|window| window.take(visited));
				visited += 1;
				after = Some(*slot);
				if build.stopping() {
					return Err(BuildRefusal::Stopped);
				}
				let Some(at) = *source else {
					// Inherited: proved before this loop where it has to be.
					continue;
				};
				let child = &children[at];
				let generations = &descriptors[&(entry.tenant, entry.table)];
				// A survivor's position is derived at the child's recorded generation,
				// as before; its stored copies resolve among every retained one.
				let descriptor = generations
					.at(child.generation)
					.unwrap_or_else(|| generations.latest());
				let key = Identity::new(entry.key_identity);
				let prove = || {
					super::reader::proved_location_in(
						self.slab,
						entry.tenant,
						generations,
						key,
						entry.hlc,
						entry.row_digest,
						None,
					)
				};
				// Wendelon ADR 0130: an early proof stands only if the ordinary proof, made
				// now, would read exactly what it read. A refusal of that check's listings or
				// resolutions is the ordinary proof's refusal here; a difference leaves the
				// survivor to the ordinary proof.
				let mut proved = None;
				if let (Some(window), Some(saved)) = (early.as_ref(), saved.as_ref()) {
					proved = window
						.confirm(self.slab, entry, saved)
						.await
						.map_err(unproved)?;
					#[cfg(test)]
					window.note(|stats| match proved {
						Some(_) => stats.used += 1,
						None => stats.fallbacks += 1,
					});
				}
				if proved.is_none() {
					#[cfg(test)]
					if let Some(window) = early.as_ref() {
						window.note(|stats| stats.ordinary += 1);
					}
					proved = prove().await.map_err(unproved)?;
				}
				if proved.is_none() && repaired.insert(at) {
					build
						.repair_child(child.recorded.rsv, child.recorded.ordinal, child.generation)
						.await?;
					// The repair may have changed what is stored: no early proof made
					// before it is used after it.
					if let Some(window) = early.as_mut() {
						window.discard();
					}
					#[cfg(test)]
					if let Some(window) = early.as_ref() {
						window.note(|stats| stats.ordinary += 1);
					}
					proved = prove().await.map_err(unproved)?;
				}
				let Some((locality, location)) = proved else {
					return Err(BuildRefusal::Incomplete(
						"a survivor is not stored here with its content".into(),
					));
				};
				if location.is_tombstone != entry.tombstone {
					return Err(BuildRefusal::Incomplete(
						"a survivor is stored as the other kind".into(),
					));
				}
				entry.position = if entry.tombstone {
					crate::consensus::decisions::delete_row_position(entry.tenant, descriptor, key)
						.ok_or(BuildRefusal::Conflict)?
				} else {
					super::coordinator::row_position(descriptor, locality).map_err(storage)?
				};
				#[cfg(test)]
				if let Some(peer) = build.peer()
					&& peer
						.ungrouped_proofs
						.load(std::sync::atomic::Ordering::Acquire)
				{
					if let Some(twin) = twin {
						twin.after_proof().await;
					} else {
						peer.reference_progress.after_proof().await;
					}
				}
			}
			if visited < window_rows {
				break;
			}
		}
		let entries = /* ADR0170:helper-15 */
			cpu_bound_off_the_runtime_worker(|| {
				let mut entries = Vec::with_capacity(winners.len());
				for winner in stop.computed(Pass::BuildCandidate, winners.into_values()) {
					entries.push(winner?.0);
				}
				Ok(entries)
			})
			.map_err(stopped)?;
		Ok((entries, aged))
	}
}

/// How many entries [`entries_are_stored`] lists, reads and judges together. Its entries lie in
/// every frame of a large base, so each chunk reads each frame once.
pub(crate) const STORED_CHECK_CHUNK: usize = 65_536;

/// The entries of a chunk at this store: [`STORED_CHECK_CHUNK`].
pub(crate) fn stored_check_chunk(slab: &SlabManager) -> usize {
	#[cfg(test)]
	if let Some(entries) = stored_checks::chunk(slab.data_dir()) {
		return entries;
	}
	let _ = slab;
	STORED_CHECK_CHUNK
}

/// Why [`entries_are_stored`] did not prove its entries.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NotStored {
	/// The pass was stopped.
	Stopped,
	/// The first entry, in the order given, that [`entry_is_stored`] refuses, in its words.
	Refused(String),
}

/// What [`entries_are_stored`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StoredCheck {
	pub(crate) chunks: u64,
	/// Chunks that were not proved together and were gone through one entry at a time.
	pub(crate) chunks_one_by_one: u64,
	pub(crate) frames_read: u64,
	pub(crate) copies_reused: u64,
	pub(crate) rows_decoded: u64,
	pub(crate) listing: std::time::Duration,
	/// Reading and decoding the frames, the digests of their rows not counted.
	pub(crate) reading: std::time::Duration,
	pub(crate) digests: std::time::Duration,
}

/// Tests: what the proofs at a store did, added up since a test began to watch it.
#[cfg(test)]
pub(crate) mod stored_checks {
	use super::StoredCheck;
	use std::path::{Path, PathBuf};
	use std::sync::Mutex;

	static WATCHED: Mutex<Vec<(PathBuf, StoredCheck)>> = Mutex::new(Vec::new());
	static CHUNKS: Mutex<Vec<(PathBuf, usize)>> = Mutex::new(Vec::new());

	/// From now on the proofs at `store` take `entries` to a chunk.
	pub(crate) fn chunks_of(store: &Path, entries: usize) {
		CHUNKS.lock().unwrap().push((store.to_path_buf(), entries));
	}

	pub(super) fn chunk(store: &Path) -> Option<usize> {
		let chunks = CHUNKS.lock().unwrap();
		chunks
			.iter()
			.rev()
			.find(|(of, _)| of == store)
			.map(|(_, entries)| *entries)
	}

	pub(crate) fn watch(store: &Path) {
		WATCHED
			.lock()
			.unwrap()
			.push((store.to_path_buf(), StoredCheck::default()));
	}

	/// What was added up at `store`, which is watched no longer.
	pub(crate) fn taken(store: &Path) -> StoredCheck {
		let mut watched = WATCHED.lock().unwrap();
		let at = watched
			.iter()
			.position(|(watched, _)| watched == store)
			.expect("the store is watched");
		watched.remove(at).1
	}

	pub(super) fn add(store: &Path, check: &StoredCheck) {
		let mut watched = WATCHED.lock().unwrap();
		if let Some((_, sum)) = watched.iter_mut().find(|(watched, _)| watched == store) {
			sum.chunks += check.chunks;
			sum.chunks_one_by_one += check.chunks_one_by_one;
			sum.frames_read += check.frames_read;
			sum.copies_reused += check.copies_reused;
			sum.rows_decoded += check.rows_decoded;
		}
	}
}

/// Every one of `entries` is stored with its certified content: [`entry_is_stored`] for many.
///
/// A chunk's copies are read in location order, each frame once for all its rows. Only "all
/// proved" is taken from that order. Whatever else a chunk gives (a copy that could not be read, a
/// copy with other content, a listing that failed) is not an answer: the reader names no entry and
/// keeps no error, and the store is not still while a chunk is read. Such a chunk is gone through
/// with [`entry_is_stored`], one entry at a time in the order given, each listed anew, and that
/// answer counts.
///
/// `look` is asked before every copy that is read and at least once for every entry.
pub(crate) async fn entries_are_stored(
	slab: &SlabManager,
	state_machine: &crate::consensus::raft_storage::WendelonStateMachine,
	entries: &[BaseEntry],
	look: &mut impl FnMut() -> Result<(), Stopped>,
	check: &mut StoredCheck,
) -> Result<(), NotStored> {
	#[cfg(test)]
	let before = *check;
	let mut proved = Ok(());
	for chunk in entries.chunks(stored_check_chunk(slab)) {
		proved = chunk_or_each_is_stored(slab, state_machine, chunk, look, check).await;
		if proved.is_err() {
			break;
		}
	}
	#[cfg(test)]
	stored_checks::add(
		slab.data_dir(),
		&StoredCheck {
			chunks: check.chunks - before.chunks,
			chunks_one_by_one: check.chunks_one_by_one - before.chunks_one_by_one,
			frames_read: check.frames_read - before.frames_read,
			copies_reused: check.copies_reused - before.copies_reused,
			rows_decoded: check.rows_decoded - before.rows_decoded,
			..StoredCheck::default()
		},
	);
	proved
}

/// One chunk: proved together, or else gone through one entry at a time.
async fn chunk_or_each_is_stored(
	slab: &SlabManager,
	state_machine: &crate::consensus::raft_storage::WendelonStateMachine,
	chunk: &[BaseEntry],
	look: &mut impl FnMut() -> Result<(), Stopped>,
	check: &mut StoredCheck,
) -> Result<(), NotStored> {
	check.chunks += 1;
	if chunk_is_stored(slab, state_machine, chunk, look, check)
		.await
		.map_err(|Stopped| NotStored::Stopped)?
	{
		return Ok(());
	}
	check.chunks_one_by_one += 1;
	for entry in chunk {
		look().map_err(|Stopped| NotStored::Stopped)?;
		entry_is_stored(slab, state_machine, entry)
			.await
			.map_err(NotStored::Refused)?;
	}
	Ok(())
}

/// Whether every entry of `chunk` is proved, its copies read in location order. `false` says
/// only that this way did not prove them.
async fn chunk_is_stored(
	slab: &SlabManager,
	state_machine: &crate::consensus::raft_storage::WendelonStateMachine,
	chunk: &[BaseEntry],
	look: &mut impl FnMut() -> Result<(), Stopped>,
	check: &mut StoredCheck,
) -> Result<bool, Stopped> {
	let began = std::time::Instant::now();
	// The row entries, and the copies of each as `entry_is_stored` lists them.
	let mut rows: Vec<&BaseEntry> = Vec::new();
	let mut copies: Vec<Vec<crate::storage::RecordLocation>> = Vec::new();
	let mut tables = BTreeMap::new();
	for entry in chunk {
		look()?;
		// The listing awaits nothing of its own: it takes its turn among the tasks as the
		// reads do, entry by entry.
		tokio::task::consume_budget().await;
		let Ok(locations) =
			slab.version_locations(entry.tenant, Identity::new(entry.key_identity), entry.hlc)
		else {
			return Ok(false);
		};
		if locations.is_empty() {
			return Ok(false);
		}
		if entry.tombstone {
			if !locations.iter().all(|location| location.is_tombstone) {
				return Ok(false);
			}
			continue;
		}
		tables.insert((entry.tenant, entry.table), None);
		rows.push(entry);
		copies.push(locations);
	}
	// A table's recorded generations, read once for the chunk.
	for ((tenant, table), generations) in &mut tables {
		let (tenant, table) = (*tenant, *table);
		let read = state_machine
			.read_state(move |state| {
				super::child_writes::recorded_table_generations(state, tenant, table)
			})
			.await;
		let Some(read) = read else {
			return Ok(false);
		};
		*generations = Some(read);
	}
	check.listing += began.elapsed();
	let began = std::time::Instant::now();
	let mut digests = std::time::Duration::ZERO;
	let (marks, reader) = slab
		.stored_copies_reusing_frames_until(&copies, &mut *look, |version, copy, _, stored| {
			let began = std::time::Instant::now();
			let entry = rows[version];
			let generations = tables[&(entry.tenant, entry.table)]
				.as_ref()
				.expect("every table of the chunk was read");
			let mark = generations.copy_mark(copy == 0, stored, entry.row_digest);
			digests += began.elapsed();
			mark
		})
		.await;
	check.frames_read += reader.reads;
	check.copies_reused += reader.reused;
	check.rows_decoded += reader.rows_decoded;
	check.reading += began.elapsed().saturating_sub(digests);
	check.digests += digests;
	let marks = match marks {
		Ok(marks) => marks,
		Err(crate::storage::manager::version_identity::CopiesNotRead::Stopped) => {
			return Err(Stopped);
		}
		Err(crate::storage::manager::version_identity::CopiesNotRead::Unreadable) => {
			return Ok(false);
		}
	};
	Ok(rows.iter().zip(&marks).all(|(entry, marks)| {
		tables[&(entry.tenant, entry.table)]
			.as_ref()
			.expect("every table of the chunk was read")
			.marks_resolve(marks)
	}))
}

/// A certified entry's stored copy, with its content, or typed tombstone
/// locations. Shared with a replacement's recovery (ADR 0106, wendelon).
pub(crate) async fn entry_is_stored(
	slab: &SlabManager,
	state_machine: &crate::consensus::raft_storage::WendelonStateMachine,
	entry: &BaseEntry,
) -> Result<(), String> {
	let key = Identity::new(entry.key_identity);
	let locations = slab
		.version_locations(entry.tenant, key, entry.hlc)
		.map_err(|error| error.to_string())?;
	if locations.is_empty() {
		return Err("a certified entry has no stored copy".into());
	}
	if entry.tombstone {
		if !locations.iter().all(|location| location.is_tombstone) {
			return Err("a certified tombstone is stored as a row".into());
		}
		return Ok(());
	}
	let (tenant, table) = (entry.tenant, entry.table);
	let generations = state_machine
		.read_state(move |state| {
			super::child_writes::recorded_table_generations(state, tenant, table)
		})
		.await
		.ok_or("a certified entry's table is unknown")?;
	let stored = slab
		.stored_rows_at_version(entry.tenant, key, entry.hlc, None)
		.await
		.map_err(|error| error.to_string())?;
	if stored.is_empty() {
		return Err("a certified entry has no stored row".into());
	}
	// Wendelon ADR 0156 D1: every copy at the one generation the entry's digest resolves at.
	if generations
		.resolve_copies(&stored, entry.row_digest)
		.is_none()
	{
		return Err("a certified entry's stored content differs".into());
	}
	Ok(())
}

/// Wendelon ADR 0122 D1: removes from the build's winners every one of a governed table strictly
/// below `floor` (by full HLC: a winner at `floor` stays), inherited or from a child, data or
/// tombstone, and returns them in key order: the staged aged evidence.
fn omit_aged<K: Ord, S>(
	stop: &PassStop,
	winners: &mut BTreeMap<K, (BaseEntry, S)>,
	governed: &BTreeSet<(TenantId, TableObjectId)>,
	floor: crate::schema::HybridTimestamp,
) -> Result<Vec<BaseEntry>, Stopped> {
	stop.check()?;
	// The map takes its own rows out in place and in key order, and the winners that stay are
	// not moved. It asks the closure at every row, and the closure asks the pass stop at every
	// row, as a pass's loop does. The map hands control back only with a row it takes out, so
	// at a stop the row at hand is taken out to end the call: a stopped split leaves `winners`
	// partly split, and its caller has no candidate either way.
	let mut looks = stop.computed(Pass::BuildCandidate, std::iter::repeat(()));
	let stopped = std::cell::Cell::new(false);
	let omitted = winners.extract_if(.., |_, (entry, _)| {
		let stop_seen = !matches!(looks.next(), Some(Ok(())));
		stopped.set(stop_seen);
		stop_seen || (governed.contains(&(entry.tenant, entry.table)) && entry.hlc < floor)
	});
	let mut aged = Vec::new();
	for (_, (entry, _)) in omitted {
		if stopped.get() {
			return Err(Stopped);
		}
		aged.push(entry);
	}
	Ok(aged)
}

/// The distinct tables of `entries`: one pass over them.
fn tables_of(
	stop: &PassStop,
	pass: Pass,
	entries: &[BaseEntry],
) -> Result<BTreeSet<(TenantId, TableObjectId)>, Stopped> {
	let mut tables = BTreeSet::new();
	for entry in stop.computed(pass, entries) {
		let entry = entry?;
		tables.insert((entry.tenant, entry.table));
	}
	Ok(tables)
}

#[cfg(test)]
mod overlap_guard_tests {
	use super::accepted_reservations_above_cut;

	#[test]
	fn accepted_child_at_or_below_installed_cut_refuses_before_manifest() {
		assert!(accepted_reservations_above_cut([101, 102].into_iter(), 100));
		assert!(!accepted_reservations_above_cut(
			[100, 101].into_iter(),
			100
		));
		assert!(!accepted_reservations_above_cut([99, 101].into_iter(), 100));
	}
}

/// The aged evidence a recovered candidate is rebuilt with: `None` where its policy omits
/// nothing by age, and `Err` once the stop is seen. "Stopped" is never `None`: `None` is a
/// legal aged evidence, and the caller compares it with the staged one.
fn rebuilt_aged_evidence(
	stop: &PassStop,
	omits_by_age: bool,
	aged: &[BaseEntry],
) -> Result<Option<AgedEvidence>, Stopped> {
	if !omits_by_age {
		return Ok(None);
	}
	/* ADR0170:helper-04 */
	cpu_bound_off_the_runtime_worker(|| aged_evidence_until(stop, Pass::RecoveredReport, aged))
		.map(Some)
}

#[cfg(test)]
mod aged_omission_tests {
	use super::*;
	use crate::schema::HybridTimestamp;

	fn winner(table: u8, key: u8, hlc: HybridTimestamp, tombstone: bool) -> BaseEntry {
		BaseEntry {
			tenant: TenantId::ZERO,
			table: TableObjectId::new([table; 16]),
			key_identity: [key; 32],
			hlc,
			row_digest: [key; 32],
			tombstone,
			position: 0,
		}
	}

	/// A stopped rebuild of a recovered candidate's aged evidence is `Stopped`, and never the
	/// `None` of a policy that omits nothing by age; with no stop it is the evidence of the rows.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_stopped_rebuild_of_the_aged_evidence_is_never_none() {
		use crate::storage::index::certified_base::aged_evidence;
		let hlc = HybridTimestamp {
			physical_ms: 9,
			logical: 0,
			node_id: 1,
		};
		let aged = [winner(1, 1, hlc, false), winner(1, 2, hlc, true)];
		let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
		let stop = PassStop::of(&stop_rx);
		assert_eq!(rebuilt_aged_evidence(&stop, false, &aged), Ok(None));
		assert_eq!(
			rebuilt_aged_evidence(&stop, true, &aged),
			Ok(Some(aged_evidence(&aged)))
		);
		assert_eq!(
			rebuilt_aged_evidence(&stop, true, &[]),
			Ok(Some(aged_evidence(&[])))
		);
		stop_tx.send(true).unwrap();
		assert_eq!(rebuilt_aged_evidence(&stop, true, &aged), Err(Stopped));
		assert_eq!(rebuilt_aged_evidence(&stop, true, &[]), Err(Stopped));
		assert_eq!(rebuilt_aged_evidence(&stop, false, &aged), Ok(None));
	}

	/// The split as it was before it looked at the stop: the map's `retain`.
	fn omit_aged_by_retain<K: Ord, S>(
		winners: &mut BTreeMap<K, (BaseEntry, S)>,
		governed: &BTreeSet<(TenantId, TableObjectId)>,
		floor: HybridTimestamp,
	) -> Vec<BaseEntry> {
		let mut aged = Vec::new();
		winners.retain(|_, (entry, _)| {
			let omit = governed.contains(&(entry.tenant, entry.table)) && entry.hlc < floor;
			if omit {
				aged.push(*entry);
			}
			!omit
		});
		aged
	}

	const SPLIT_FLOOR: HybridTimestamp = HybridTimestamp {
		physical_ms: 1_000,
		logical: 0,
		node_id: 0,
	};

	/// `rows` winners of one governed table in key order; one of every `aged_every` is below
	/// the floor (`0`: none).
	fn split_rows(
		rows: usize,
		aged_every: usize,
	) -> (
		BTreeMap<super::survivor_proofs::Slot, (BaseEntry, Option<usize>)>,
		BTreeSet<(TenantId, TableObjectId)>,
	) {
		let table = TableObjectId::new([7; 16]);
		let winners = (0..rows)
			.map(|i| {
				let mut key_identity = [0; 32];
				key_identity[..8].copy_from_slice(&(i as u64).to_be_bytes());
				let aged = aged_every != 0 && i % aged_every == 0;
				let entry = BaseEntry {
					tenant: TenantId::ZERO,
					table,
					key_identity,
					hlc: HybridTimestamp {
						physical_ms: if aged { 999 } else { 1_000 },
						logical: 0,
						node_id: 0,
					},
					row_digest: key_identity,
					tombstone: i % 3 == 0,
					position: 0,
				};
				((TenantId::ZERO, table, key_identity), (entry, None))
			})
			.collect();
		(winners, [(TenantId::ZERO, table)].into_iter().collect())
	}

	/// The split under the stop gives what the map's `retain` gave: the same aged rows in the
	/// same order and the same winners left, for no aged row, some, and all; and it asks the
	/// stop at every row.
	#[test]
	fn the_aged_split_under_the_stop_equals_the_retain_it_replaces() {
		use crate::storage::index::certified_base::pass_stop::PassWatches;
		let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
		for rows in [0, 1, 1_023, 1_024, 1_025, 5_000] {
			for aged_every in [0, 1, 2, 10] {
				let (mut by_retain, governed) = split_rows(rows, aged_every);
				let expected = omit_aged_by_retain(&mut by_retain, &governed, SPLIT_FLOOR);
				for stop in [PassStop::never(), PassStop::of(&stop_rx)] {
					let watches = std::sync::Arc::new(PassWatches::default());
					let stop = stop.watched(&watches);
					let (mut winners, _) = split_rows(rows, aged_every);
					let aged = omit_aged(&stop, &mut winners, &governed, SPLIT_FLOOR).unwrap();
					assert_eq!(aged, expected, "rows={rows} aged_every={aged_every}");
					assert_eq!(winners, by_retain, "rows={rows} aged_every={aged_every}");
					assert_eq!(watches.of(Pass::BuildCandidate).visits(), rows);
				}
			}
		}
	}

	/// A stop seen during the split ends it within the row limit, as `Stopped`, whether the
	/// rows at hand are aged or not.
	#[test]
	fn a_stop_during_the_aged_split_ends_it_within_the_row_limit() {
		use crate::storage::index::certified_base::pass_stop::PassWatches;
		// The declared limit of rows after a stop, as a number: not the product's constant.
		const LIMIT: usize = 1_024;
		const ROWS: usize = 8 * LIMIT;
		for aged_every in [0, 1, 10] {
			let (mut winners, governed) = split_rows(ROWS, aged_every);
			let watches = std::sync::Arc::new(PassWatches::default());
			let (arrived, release) = watches.of(Pass::BuildCandidate).arm();
			let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
			let stop = PassStop::of(&stop_rx).watched(&watches);
			let outcome = std::thread::scope(|scope| {
				// Dropped with this closure, so a failed assertion releases the held split.
				let release = release;
				let split = scope.spawn(|| omit_aged(&stop, &mut winners, &governed, SPLIT_FLOOR));
				arrived.recv().expect("the split reaches its first row");
				assert_eq!(watches.of(Pass::BuildCandidate).visits(), 1);
				stop_tx.send(true).unwrap();
				release.send(()).unwrap();
				split.join().unwrap()
			});
			let visited = watches.of(Pass::BuildCandidate).visits() - 1;
			eprintln!(
				"DC339_AGED_SPLIT_STOP aged_every={aged_every} visited_after_stop={visited} stopped={}",
				outcome.is_err()
			);
			// First, so that a split that runs on fails here, whatever it then returned.
			assert!(
				visited <= LIMIT,
				"DC339_PASS_RAN_ON: the aged split visited {visited} more rows after the stop"
			);
			assert_eq!(outcome.err(), Some(Stopped), "aged_every={aged_every}");
		}
		// A stop seen before the split begins ends it at once, also for no winner at all.
		let (stop_tx, stop_rx) = tokio::sync::watch::channel(true);
		let stop = PassStop::of(&stop_rx);
		for rows in [0, 3] {
			let (mut winners, governed) = split_rows(rows, 1);
			assert_eq!(
				omit_aged(&stop, &mut winners, &governed, SPLIT_FLOOR),
				Err(Stopped)
			);
		}
		drop(stop_tx);
	}

	/// DC-339 measurement, not a control: the aged split as it was (the map's `retain`) and as
	/// it is (under the stop), at `DC339_ROWS` winners (1,000,000 if unset), for no aged row,
	/// one in ten, and all. It asserts nothing about time. Run it by name, alone, from an
	/// optimized build.
	#[test]
	#[ignore = "DC-339 measurement of the aged split; run by name"]
	fn dc339_aged_split_times() {
		use std::time::Instant;
		let rows: usize = std::env::var("DC339_ROWS")
			.ok()
			.and_then(|value| value.parse().ok())
			.unwrap_or(1_000_000);
		let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
		let stop = PassStop::of(&stop_rx);
		let ms = |since: Instant| since.elapsed().as_secs_f64() * 1_000.0;
		for (label, aged_every) in [("none", 0), ("tenth", 10), ("all", 1)] {
			let (mut by_retain, governed) = split_rows(rows, aged_every);
			let (mut winners, _) = split_rows(rows, aged_every);
			let began = Instant::now();
			let expected = omit_aged_by_retain(&mut by_retain, &governed, SPLIT_FLOOR);
			let retain_ms = ms(began);
			let began = Instant::now();
			let aged = omit_aged(&stop, &mut winners, &governed, SPLIT_FLOOR).unwrap();
			let under_stop_ms = ms(began);
			assert_eq!(aged.len(), expected.len());
			assert_eq!(winners.len(), by_retain.len());
			eprintln!(
				"DC339_AGED_SPLIT_TIMES rows={rows} aged={label} aged_rows={} retain_ms={retain_ms:.1} under_stop_ms={under_stop_ms:.1}",
				aged.len()
			);
		}
	}

	/// Wendelon ADR 0122 D1 (Codex 01a20151): F's exact boundary. A governed winner at F is kept;
	/// one a logical tick or a node below F, or a millisecond below, is omitted, data or
	/// tombstone, whether inherited or from a child; an ungoverned winner below F is kept.
	#[test]
	fn a_winner_at_the_floor_stays_and_every_governed_one_below_it_is_aged() {
		let floor = HybridTimestamp {
			physical_ms: 1_000,
			logical: 5,
			node_id: 7,
		};
		let at = |physical_ms, logical, node_id| HybridTimestamp {
			physical_ms,
			logical,
			node_id,
		};
		let rows = [
			(winner(1, 1, floor, false), None),              // at F: kept
			(winner(1, 2, at(1_000, 5, 6), false), Some(0)), // a node below: aged
			(winner(1, 3, at(1_000, 4, 9), true), None),     // a tick below, tombstone: aged
			(winner(1, 4, at(999, 9, 9), false), Some(1)),   // a millisecond below: aged
			(winner(1, 5, at(1_000, 5, 8), false), Some(0)), // above F: kept
			(winner(2, 6, at(1, 0, 0), false), None),        // ungoverned below F: kept
		];
		let mut winners: BTreeMap<(TableObjectId, [u8; 32]), (BaseEntry, Option<usize>)> = rows
			.iter()
			.map(|(entry, source)| ((entry.table, entry.key_identity), (*entry, *source)))
			.collect();
		let governed = BTreeSet::from([(TenantId::ZERO, TableObjectId::new([1; 16]))]);
		let aged = omit_aged(&PassStop::never(), &mut winners, &governed, floor).unwrap();
		let keys = |entries: Vec<BaseEntry>| -> Vec<u8> {
			entries.iter().map(|entry| entry.key_identity[0]).collect()
		};
		assert_eq!(keys(aged), vec![2, 3, 4], "strictly below F, governed only");
		assert_eq!(
			keys(winners.values().map(|(entry, _)| *entry).collect()),
			vec![1, 5, 6],
			"F itself, above F, and the ungoverned row stay"
		);
	}
}
