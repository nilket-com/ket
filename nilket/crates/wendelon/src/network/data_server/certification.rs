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
use crate::network::decision_proposals::MaintenanceProposals;
use crate::storage::index::certified_base::{
	ActivateRefusal, Activation, BaseEntry, StagedCandidate, chunk_sums,
};
use std::collections::{BTreeMap, BTreeSet};

/// Wendelon ADR 0130: the build's early survivor proofs.
pub(crate) mod survivor_proofs;

#[cfg(test)]
#[path = "certification/reference_progress/tests.rs"]
pub(crate) mod reference_progress;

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

/// Why this store has no report for the pending target.
#[derive(Debug)]
pub(crate) enum BuildRefusal {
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
	/// One maintenance step under a lifecycle permit: activate a committed
	/// generation, then, only once this start has validated its certified
	/// base, build, stage and report the pending one. A step that is
	/// interrupted (cancelled at close) leaves the permit incomplete, which
	/// revokes this run's clean-shutdown record for good; none starts after
	/// close began. ADR 0707: the report goes through `maintenance`, whose wait
	/// is the step's one cut point; a stopped wait returns normally, so the
	/// permit completes through this ordinary path.
	pub(crate) async fn certification_step(
		&self,
		maintenance: &MaintenanceProposals<'_>,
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
			if self
				.decisions
				.hold_certification
				.load(std::sync::atomic::Ordering::Acquire)
			{
				return Ok(());
			}
			if self
				.decisions
				.base_validated
				.load(std::sync::atomic::Ordering::Acquire)
			{
				self.certify_pending(maintenance).await?;
			}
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
		let meta = index.base_meta().await.map_err(|error| error.to_string())?;
		let entries = index
			.base_entries(false)
			.await
			.map_err(|error| error.to_string())?;
		if chunk_sums(&entries) != meta.active_chunks {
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
			for entry in &entries {
				self.entry_is_stored(entry).await?;
			}
			if let Some(owner) = &owner {
				owner.complete_base_recovery();
			}
		}
		self.decisions.base_validated.store(true, Ordering::Release);
		Ok(())
	}

	/// A certified entry's stored copy, with its content, or typed tombstone
	/// locations.
	async fn entry_is_stored(&self, entry: &BaseEntry) -> Result<(), String> {
		entry_is_stored(&self.slab, &self.state_machine, entry).await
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
		.activate_committed()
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
	async fn certify_pending(&self, maintenance: &MaintenanceProposals<'_>) -> std::io::Result<()> {
		let Some(repair) = self.repair_context() else {
			return Ok(());
		};
		let progress = self.certification_progress();
		let report = StoreCertification {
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
				stop: Some(maintenance.stop_signal()),
				early_proof_reads: true,
				#[cfg(test)]
				peer: Some(&self.decisions),
			}),
			#[cfg(test)]
			hold_activation: false,
		}
		.prepare_report()
		.await?;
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
	pub(crate) base_entries_loaded: std::sync::atomic::AtomicU64,
	pub(crate) staged_rows: std::sync::atomic::AtomicU64,
	pub(crate) activations: std::sync::atomic::AtomicU64,
	pub(crate) activation_rows: std::sync::atomic::AtomicU64,
}

impl CertificationWork {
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
	/// proofs and before it stages; `None` for any other caller (a recovering replacement),
	/// whose build nothing stops.
	pub(crate) stop: Option<&'a tokio::sync::watch::Receiver<bool>>,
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
		self.stop.is_some_and(|stop| *stop.borrow())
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

/// DC-272: activations refused for an intent begun after their fence's read,
/// retried within one step before the step ends with nothing installed.
const ACTIVATION_FENCE_ATTEMPTS: usize = 3;

impl StoreCertification<'_> {
	/// Activates the committed generation's staged candidate, if it is not
	/// active yet. A missing or mismatched candidate is behind the boundary.
	pub(crate) async fn activate_committed(&self) -> std::io::Result<()> {
		use std::sync::atomic::Ordering;
		let Some(index) = self.slab.persistent_index() else {
			return Ok(());
		};
		// DC-272: an activation refused because an intent was begun after its
		// fence's read is retried with a fresh certificate and fence; past the
		// bound, this step ends with nothing installed and the next one retries.
		let mut unfenced = 0;
		loop {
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
			// DC-272: the producers of every intent this activation retires are
			// fenced: their stripes, read from the recorded intents through t and
			// taken in ascending order before the index write lock, move into the
			// activation's own transaction.
			#[cfg(test)]
			super::child_writes::registry_probe::note(
				self.slab.data_dir(),
				super::child_writes::registry_probe::Role::ActivationFence,
				self.locks,
			);
			let wanted = index
				.intent_stripes_through(cert.t, self.locks.stripe_count())
				.await?;
			let fence = self.locks.fence(&wanted).await;
			match index
				.activate_base(
					Activation {
						gid: cert.gid,
						target_digest: cert.target_digest,
						predecessor_gid: cert.predecessor_gid,
						chunks: cert.chunks.clone(),
						t: cert.t,
					},
					fence,
				)
				.await?
			{
				Ok(()) => {
					CertificationWork::add(&self.progress.work.activations, 1);
					CertificationWork::add(
						&self.progress.work.activation_rows,
						cert.chunks.iter().map(|chunk| chunk.count).sum(),
					);
					return Ok(());
				}
				// Wendelon ADR 0122 D3: inconsistent aged evidence is damaged staging
				// too: nothing was installed, labelled or cleared.
				Err(
					ActivateRefusal::NoMatchingCandidate
					| ActivateRefusal::StagedRowsMismatch
					| ActivateRefusal::AgedEvidenceMismatch,
				) => {
					self.progress.behind.store(true, Ordering::Release);
					return Ok(());
				}
				Err(ActivateRefusal::ProducerUnfenced) => {
					unfenced += 1;
					if unfenced >= ACTIVATION_FENCE_ATTEMPTS {
						return Ok(());
					}
				}
			}
		}
	}

	/// Builds and durably stages the pending target's candidate, then signs
	/// its report from the staged metadata. `None` when there is nothing to
	/// report: no pending target, a base not at its predecessor, a candidate
	/// not proved, or this store's report already applied. Only a candidate
	/// whose every survivor is proved stored here is staged.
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
		let work = self
			.state_machine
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
						let names_this_store = child.plan.iter().any(|member| {
							member.node == local.node
								&& crate::consensus::decisions::in_recorded_ancestry(
									state,
									local.node,
									local.incarnation,
									member.incarnation,
								)
						});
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
			.await;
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
				if built.load(std::sync::atomic::Ordering::Acquire) != gid {
					reused = false;
					let (entries, aged) = match self
						.build_candidate(
							build,
							&index,
							&children,
							exclusion,
							aged_floor,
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
					let rebuilt_aged = aged_floor
						.map(|_| crate::storage::index::certified_base::aged_evidence(&aged));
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
					let oldest_visible = self
						.oldest_visible(&pending.target.retention, &entries)
						.await;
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
					if let Err(refusal) = index.restage_base(staged.clone(), entries, aged).await? {
						tracing::warn!(
							?refusal,
							gid,
							"a recovered candidate base does not match its staged evidence"
						);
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
							#[cfg(test)]
							None,
						)
						.await;
					peer.ungrouped_proofs.store(false, Release);
					peer.reference_progress.publish(
						matches!(&ungrouped, Ok((other, other_aged)) if *other == entries && *other_aged == aged),
					);
				}
				let oldest_visible = self
					.oldest_visible(&pending.target.retention, &entries)
					.await;
				let candidate = StagedCandidate {
					gid,
					target_digest: pending.digest,
					predecessor_gid: meta.active_gid,
					chunks: chunk_sums(&entries),
					oldest_visible,
					aged: aged_floor
						.map(|_| crate::storage::index::certified_base::aged_evidence(&aged)),
				};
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
				if index.stage_base(candidate, entries, aged).await?.is_err() {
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
	async fn proved_manifest(
		&self,
		build: &CandidateBuild<'_>,
		index: &crate::storage::index::PersistentLocalIndex,
		table: TableObjectId,
		tenant: TenantId,
		generation: u64,
		child: &super::reader::AcceptedChild,
	) -> Result<Vec<crate::storage::index::parent_intents::OwnedVersion>, super::reader::ReadRefusal>
	{
		use super::reader::{LocalChild, ReadRefusal, local_child_in};
		if let LocalChild::Ready(manifest) = local_child_in(index, table, tenant, child).await? {
			return Ok(manifest);
		}
		#[cfg(test)]
		if let Some(peer) = build.peer {
			peer.pause_at(super::child_writes::PauseStage::ReaderBeforeRepair)
				.await;
		}
		super::repair::repair_child_in(build.repair, child.rsv, child.ordinal, generation)
			.await
			.map_err(|refusal| {
				ReadRefusal::Transient(format!(
					"({}, {}) could not be repaired: {refusal:?}",
					child.rsv, child.ordinal
				))
			})?;
		match local_child_in(index, table, tenant, child).await? {
			LocalChild::Ready(manifest) => Ok(manifest),
			LocalChild::Missing => Err(ReadRefusal::Transient(format!(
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
	) -> Option<crate::schema::HybridTimestamp> {
		if cut.window_ms == 0 {
			return None;
		}
		let floor = cut.floor_hlc();
		let tables: BTreeSet<(TenantId, TableObjectId)> = entries
			.iter()
			.map(|entry| (entry.tenant, entry.table))
			.collect();
		let governed: BTreeSet<(TenantId, TableObjectId)> = self
			.state_machine
			.read_state(move |state| {
				tables
					.into_iter()
					.filter(|(tenant, table)| state.retention_governed(*tenant, *table))
					.collect()
			})
			.await;
		entries
			.iter()
			.filter(|entry| {
				!entry.tombstone
					&& governed.contains(&(entry.tenant, entry.table))
					&& floor.is_none_or(|floor| entry.hlc >= floor)
			})
			.map(|entry| entry.hlc)
			.min()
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
	async fn build_candidate(
		&self,
		build: &CandidateBuild<'_>,
		index: &crate::storage::index::PersistentLocalIndex,
		children: &[ClosedChild],
		exclusion: Option<u64>,
		aged_floor: Option<crate::schema::HybridTimestamp>,
		#[cfg(test)] twin: Option<&reference_progress::twin::TwinRun<'_>>,
	) -> Result<(Vec<BaseEntry>, Vec<BaseEntry>), BuildRefusal> {
		use survivor_proofs::{ProofWindow, Slot};
		let storage = |error: std::io::Error| BuildRefusal::Storage(error.to_string());
		let unproved =
			|refusal: super::reader::ReadRefusal| BuildRefusal::Incomplete(format!("{refusal:?}"));
		let mut inherited = index.base_entries(false).await.map_err(storage)?;
		CertificationWork::add(&self.progress.work.builds, 1);
		CertificationWork::add(
			&self.progress.work.base_entries_loaded,
			inherited.len() as u64,
		);
		// Wendelon ADR 0115: an excluding target drops every inherited entry of a
		// (tenant, table) whose drop was finalized at or before its cut: one keyed
		// outcome lookup per distinct table in the base, never an enumeration.
		if let Some(t) = exclusion {
			let tables: BTreeSet<(TenantId, TableObjectId)> = inherited
				.iter()
				.map(|entry| (entry.tenant, entry.table))
				.collect();
			let excluded: BTreeSet<(TenantId, TableObjectId)> = self
				.state_machine
				.read_state(move |state| {
					tables
						.into_iter()
						.filter(|(tenant, table)| state.pd_excluded_at(*tenant, *table, t))
						.collect()
				})
				.await;
			inherited.retain(|entry| !excluded.contains(&(entry.tenant, entry.table)));
		}
		// Per key: the entry, and the child it comes from (None: the base).
		let mut winners: BTreeMap<Slot, (BaseEntry, Option<usize>)> = inherited
			.into_iter()
			.map(|entry| {
				(
					(entry.tenant, entry.table, entry.key_identity),
					(entry, None),
				)
			})
			.collect();
		let mut descriptors = BTreeMap::new();
		for (at, child) in children.iter().enumerate() {
			// Test-only: a pause at the boundary between two children's proofs.
			#[cfg(test)]
			if at > 0
				&& let Some(peer) = build.peer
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
				.await
				.map_err(unproved)?;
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
			descriptors.insert((tenant, table), generations);
		}
		// The frozen policy holds for every table in the candidate.
		let state = self.state_machine.state_snapshot().await;
		let tables: std::collections::BTreeSet<(TenantId, TableObjectId)> = winners
			.keys()
			.map(|(tenant, table, _)| (*tenant, *table))
			.collect();
		for (tenant, table) in tables {
			if crate::storage::retention::effective_table_retention(
				&build.retention,
				state.table_lifecycle.retention_policy(tenant, table),
				build.now_ms,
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
			let governed: BTreeSet<(TenantId, TableObjectId)> = winners
				.keys()
				.map(|(tenant, table, _)| (*tenant, *table))
				.filter(|(tenant, table)| state.retention_governed(*tenant, *table))
				.collect();
			aged = omit_aged(&mut winners, &governed, floor);
		}
		// Prove every survivor that comes from a child; repair a child once.
		//
		// Wendelon ADR 0130: with early proof reads the candidate is taken a window of its
		// logical order at a time. A window's reads are made first, in an order that meets each
		// frame once, and their proofs saved; then this loop visits the window in logical order,
		// as it always has. Without them there is one window, the whole candidate, and no early
		// proof.
		#[cfg(test)]
		let early_proof_reads = build.early_proof_reads
			&& !build.peer.is_some_and(|peer| {
				peer.ungrouped_proofs
					.load(std::sync::atomic::Ordering::Acquire)
			});
		#[cfg(not(test))]
		let early_proof_reads = build.early_proof_reads;
		#[cfg(test)]
		if let Some(twin) = twin {
			twin.begin().await;
		}
		let mut early = early_proof_reads.then(|| ProofWindow::reserved(winners.len()));
		#[cfg(test)]
		if let (Some(window), Some(peer)) = (early.as_mut(), build.peer) {
			window.report_to(peer.proof_reads.clone());
		}
		let window_rows = early.as_ref().map_or(usize::MAX, ProofWindow::rows);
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
				if let Some(peer) = build.peer {
					peer.pause_at(super::child_writes::PauseStage::CertificationEarlyProofsMade)
						.await;
				}
			}
			let mut visited = 0usize;
			for (slot, (entry, source)) in winners
				.range_mut::<Slot, _>((from, std::ops::Bound::Unbounded))
				.take(window_rows)
			{
				let saved = early.as_mut().and_then(|window| window.take(visited));
				visited += 1;
				after = Some(*slot);
				if build.stopping() {
					return Err(BuildRefusal::Stopped);
				}
				let Some(at) = *source else {
					// ADR 0107 C5: a recovered replacement proves what it inherits
					// from its own stored data before it signs for it.
					if build.reprove_inherited {
						entry_is_stored(self.slab, self.state_machine, entry)
							.await
							.map_err(BuildRefusal::Incomplete)?;
					}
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
					super::repair::repair_child_in(
						build.repair,
						child.recorded.rsv,
						child.recorded.ordinal,
						child.generation,
					)
					.await
					.map_err(|refusal| BuildRefusal::Incomplete(format!("{refusal:?}")))?;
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
				if let Some(peer) = build.peer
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
		Ok((
			winners.into_values().map(|(entry, _)| entry).collect(),
			aged,
		))
	}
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
	winners: &mut BTreeMap<K, (BaseEntry, S)>,
	governed: &BTreeSet<(TenantId, TableObjectId)>,
	floor: crate::schema::HybridTimestamp,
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
		let aged = omit_aged(&mut winners, &governed, floor);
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
