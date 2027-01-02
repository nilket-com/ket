//! ADR 0699 S4: the ParentDecisions reader.
//!
//! A table query in this mode answers, for each key, the newest version whose
//! parent is recorded Accepted at the statement's cut K, and nothing else. The
//! answer is built from a positive inventory, never from whatever rows happen
//! to be indexed:
//! - K is the leader's read index after a linearizable barrier, and this node
//!   has applied at least K. Statuses are read at K, so a later decision never
//!   enlarges the statement's view.
//! - The inventory is every child of every parent Accepted at K for the table.
//!   Each child's complete local intent is checked against the recorded child
//!   (content, count, canonical order, owner of every version).
//! - The winners are chosen from the inventory before any predicate runs.
//!   Every winner must be stored here with the manifest's content, or the
//!   child is repaired from its plan, or the statement refuses. A partial
//!   answer is never given.
//! - The statement's read authority is checked before the scan, after each
//!   batch and before the success terminal. S5 attaches its certified
//!   generation and K_min checks to [`ReadAuthority::check`].

use super::child_writes::{
	ResolvedGeneration, SchemaGenerations, child_request_meta, recorded_table_generations,
	writer_of,
};
use super::proved_rows::{GenerationProjections, ProvedRow, ProvedRows};
use super::*;
use crate::consensus::decision_mode::DecisionMode;
use crate::consensus::decisions::{ParentNamespace, ParentStatus, Signer};
use crate::network::decision_proposals::CutResponse;
use crate::storage::index::parent_intents::{ManifestProof, OwnedVersion};
use crate::storage::manager::QueryTails;

/// Wendelon ADR 0201: the keys a query names.
mod named_keys;
/// Wendelon ADR 0174: the proof's reads, each stored frame once.
mod proof_reads;
/// Wendelon ADR 0181: the execution proves rows that moved again.
mod proved_again;
use named_keys::{NamedKeys, named_keys};
#[cfg(test)]
pub(crate) use proof_reads::ProofObserved;
pub(super) use proved_again::{listed_location_left, projected_or_unserved, prove_again};
// Codex 01a23abe: the TABLE_QUERY capture lives in test source; this is its crate path.
#[cfg(test)]
pub(crate) use super::tests::table_query_capture;

/// Where the executor's per-range rows come from: today's base scan, or rows
/// this reader selected and proved.
#[derive(Clone, Copy)]
pub(super) enum ScanSource<'a> {
	Base,
	/// The proved rows, each with the generation it was stored at, and the tails the
	/// query's proof already fetched.
	Proved(&'a ProvedRows, &'a QueryTails),
}

/// How long a reader waits for its cut to be applied here.
const CUT_BOUND: Duration = Duration::from_secs(5);
/// The most versions a statement lists, where no budget of its caller's says less.
const CHECKPOINT_MAX_VERSIONS: u64 = 1 << 20;

/// Why a statement is not answered.
#[derive(Debug)]
pub(super) enum ReadRefusal {
	/// Retry: the cut, a child's copy or the read authority is not there yet.
	Transient(String),
	/// The inventory exceeds the statement's budget.
	Budget,
	/// Not served in this mode, or the record and the store disagree.
	Final(String),
	/// The statement's own end: cancelled, or past the caller's deadline.
	Status(ReadStatus),
}

impl ReadRefusal {
	#[cfg_attr(test, track_caller)]
	fn plan(self, meta: &QueryRequestMeta, local: NodeId) -> std::io::Result<QueryExecutionPlan> {
		// Test-only (Codex 01a23a20): the refusal and the line that answered with it.
		#[cfg(test)]
		{
			let line = std::panic::Location::caller().line();
			super::tests::table_query_capture::observe(|| {
				super::tests::table_query_capture::Observation::Refusal {
					line,
					refusal: format!("{self:?}"),
				}
			});
		}
		match self {
			ReadRefusal::Transient(why) => {
				tracing::debug!(reason = %why, "ParentDecisions read refused, retryable");
				Ok(query_plan_error(meta, ReadStatus::BACKPRESSURED, local))
			}
			ReadRefusal::Budget => Ok(query_plan_error(
				meta,
				ReadStatus::QUERY_BUDGET_EXCEEDED,
				local,
			)),
			ReadRefusal::Status(status) => Ok(query_plan_error(meta, status, local)),
			ReadRefusal::Final(why) => Err(Error::new(
				ErrorKind::Unsupported,
				format!("ParentDecisions read: {why}"),
			)),
		}
	}
}

/// The statement's own bounds: the caller's deadline, derived once at entry,
/// and its cancellation.
struct StatementBound<'a> {
	deadline: Option<Instant>,
	cancellation: &'a CancellationToken,
}

impl StatementBound<'_> {
	fn check(&self) -> Result<(), ReadRefusal> {
		if self.cancellation.is_cancelled() {
			return Err(ReadRefusal::Status(ReadStatus::QUERY_CANCELLED));
		}
		if self
			.deadline
			.is_some_and(|deadline| Instant::now() >= deadline)
		{
			return Err(ReadRefusal::Status(ReadStatus::QUERY_DEADLINE_EXCEEDED));
		}
		Ok(())
	}

	/// `work`, unless the statement ends first. Dropping `work` abandons no owned
	/// mutation: a repair's persistence runs in its own task under the parent's
	/// lock and finishes.
	async fn run<T>(&self, work: impl std::future::Future<Output = T>) -> Result<T, ReadRefusal> {
		self.check()?;
		let deadline = async {
			match self.deadline {
				Some(deadline) => {
					tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await
				}
				None => std::future::pending().await,
			}
		};
		tokio::select! {
			biased;
			_ = self.cancellation.cancelled() => Err(ReadRefusal::Status(ReadStatus::QUERY_CANCELLED)),
			_ = deadline => Err(ReadRefusal::Status(ReadStatus::QUERY_DEADLINE_EXCEEDED)),
			done = work => Ok(done),
		}
	}
}

/// The S4 portion of a statement's read authority: no local distrust, tier
/// authority ready, this store admitted at its signer's incarnation and
/// serving in the last configuration, and K applied.
#[derive(Clone)]
pub(super) struct ReadAuthority {
	slab: Arc<SlabManager>,
	state_machine: WendelonStateMachine,
	distrust: Arc<RwLock<Option<String>>>,
	signer: Signer,
	k: u64,
	/// ADR 0699 S5a: the local base and the behind-boundary refusal.
	index: Option<Arc<crate::storage::index::PersistentLocalIndex>>,
	behind: Arc<std::sync::atomic::AtomicBool>,
	validated: Arc<std::sync::atomic::AtomicBool>,
	/// Wendelon ADR 0121 D1: this store's configured retention window.
	retention_window_ms: u64,
	#[cfg(test)]
	checks_left: Arc<std::sync::atomic::AtomicUsize>,
	#[cfg(test)]
	hold_checks: Arc<std::sync::atomic::AtomicBool>,
	#[cfg(test)]
	hold_reached: Arc<std::sync::atomic::AtomicUsize>,
}

/// DC-281: why a statement's read authority does not hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AuthorityRefusal {
	/// This store's own base has not yet activated the committed generation: the
	/// committed generation was read first, the locally active one after, and the
	/// active one is behind it. Generations only advance, so the store lagged when
	/// the second value was read. The one refusal a statement may wait out.
	ActivationLag { committed: u64, active: u64 },
	/// Anything else, including an active generation past the committed one read
	/// before it (a stale observation) and a storage error. Never waited out.
	Refused(String),
}

impl std::fmt::Display for AuthorityRefusal {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::ActivationLag { committed, active } => write!(
				f,
				"the committed generation {committed} is not active here (active {active})"
			),
			Self::Refused(reason) => f.write_str(reason),
		}
	}
}

/// DC-281: the generation half of a read authority, from the committed generation
/// read first and the locally active one read after it.
/// Test-only (wendelon ADR 0123 M1): every read-authority refusal's (node, read cut,
/// reason), in order.
#[cfg(test)]
pub(crate) static READ_REFUSALS: std::sync::Mutex<Vec<(u32, u64, String)>> =
	std::sync::Mutex::new(Vec::new());

pub(crate) fn generation_authority(committed: u64, active: u64) -> Result<(), AuthorityRefusal> {
	match active.cmp(&committed) {
		std::cmp::Ordering::Equal => Ok(()),
		std::cmp::Ordering::Less => Err(AuthorityRefusal::ActivationLag { committed, active }),
		std::cmp::Ordering::Greater => Err(AuthorityRefusal::Refused(format!(
			"a stale observation: generation {active} active here, past the committed \
			 {committed} read before it"
		))),
	}
}

/// Test-only (DC-281): what a table-query admission observed while waiting for
/// this store's activation, by request (attempt) id and cut.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ActivationWaitEvent {
	LocalExpiry {
		request_id: crate::schema::TableQueryRequestId,
		k: u64,
	},
	Lag {
		request_id: crate::schema::TableQueryRequestId,
		k: u64,
		committed: u64,
		active: u64,
	},
	Admitted {
		request_id: crate::schema::TableQueryRequestId,
		k: u64,
	},
}

/// DC-281: how long a statement's first authority check waits out this store's own
/// activation lag, within the statement's deadline and cancellation.
const ACTIVATION_WAIT_BOUND: Duration = CUT_BOUND;
/// DC-281: the waiting check also rechecks this often, should an activation path
/// not signal.
const ACTIVATION_RECHECK: Duration = Duration::from_millis(100);

impl ReadAuthority {
	pub(super) async fn check(&self) -> Result<(), String> {
		self.check_typed()
			.await
			.map_err(|refusal| refusal.to_string())
	}

	/// DC-281: a streamed table query's admission check. Only this store's own lag
	/// in activating the committed generation is waited out; every wake rechecks
	/// the whole authority (incarnation, membership, applied cut, K_min, boundary,
	/// validation and generation). The whole admission, each check included, runs
	/// inside the statement's cancellation and deadline and one local absolute
	/// limit, [`ACTIVATION_WAIT_BOUND`], in that precedence: an answer that arrives
	/// with any of them is never taken. The caller holds nothing activation takes.
	async fn check_awaiting_activation(
		&self,
		bound: &StatementBound<'_>,
		peer: &super::child_writes::DecisionPeer,
		request_id: crate::schema::TableQueryRequestId,
	) -> Result<(), ReadRefusal> {
		#[cfg(not(test))]
		let _ = request_id;
		let until = tokio::time::Instant::now() + ACTIVATION_WAIT_BOUND;
		let mut signal = peer.activations.subscribe();
		let mut last_lag = None;
		let admission = async {
			loop {
				// Seen before the check: an activation after it wakes the wait below.
				signal.borrow_and_update();
				match self.check_typed().await {
					Ok(()) => {
						// Test-only: every admission, a first check's included.
						#[cfg(test)]
						{
							super::tests::table_query_capture::observe(|| {
								super::tests::table_query_capture::Observation::ActivationAdmitted {
									k: self.k,
								}
							});
							peer.record_activation_wait(ActivationWaitEvent::Admitted {
								request_id,
								k: self.k,
							});
						}
						return Ok(());
					}
					Err(AuthorityRefusal::Refused(reason)) => {
						return Err(ReadRefusal::Transient(reason));
					}
					Err(lag @ AuthorityRefusal::ActivationLag { committed, active }) => {
						#[cfg(test)]
						{
							super::tests::table_query_capture::observe(|| {
								super::tests::table_query_capture::Observation::ActivationLag {
									k: self.k,
									committed,
									active,
								}
							});
							peer.record_activation_wait(ActivationWaitEvent::Lag {
								request_id,
								k: self.k,
								committed,
								active,
							});
						}
						#[cfg(not(test))]
						let _ = (committed, active);
						last_lag = Some(lag);
						let _ = tokio::time::timeout(ACTIVATION_RECHECK, async {
							if signal.changed().await.is_err() {
								std::future::pending::<()>().await;
							}
						})
						.await;
					}
				}
			}
		};
		let limited = async {
			tokio::select! {
				biased;
				_ = tokio::time::sleep_until(until) => None,
				admitted = admission => Some(admitted),
			}
		};
		// Cancellation, then the deadline, then the local limit, then the answer.
		let outcome = bound.run(limited).await;
		#[cfg(test)]
		if matches!(&outcome, Ok(None)) && last_lag.is_some() {
			peer.record_activation_wait(ActivationWaitEvent::LocalExpiry {
				request_id,
				k: self.k,
			});
		}
		match outcome? {
			Some(admitted) => admitted,
			None => Err(ReadRefusal::Transient(match last_lag {
				Some(lag) => format!("{lag} within {ACTIVATION_WAIT_BOUND:?}"),
				None => {
					format!("the read authority did not answer within {ACTIVATION_WAIT_BOUND:?}")
				}
			})),
		}
	}

	/// The whole read authority, as sequential checks: local distrust, tier
	/// readiness, admitted incarnation, serving membership, the applied cut, K_min,
	/// the certified boundary, validation, then the generation (committed read in
	/// the state above, the locally active one after it).
	pub(super) async fn check_typed(&self) -> Result<(), AuthorityRefusal> {
		let result = self.check_typed_inner().await;
		// Test-only (wendelon ADR 0123 M1): each refusal's reason, by node and read cut,
		// which the public answer (`BACKPRESSURED`) does not carry.
		#[cfg(test)]
		if let Err(AuthorityRefusal::Refused(reason)) = &result {
			READ_REFUSALS
				.lock()
				.unwrap()
				.push((self.signer.node, self.k, reason.clone()));
		}
		result
	}

	async fn check_typed_inner(&self) -> Result<(), AuthorityRefusal> {
		use std::sync::atomic::Ordering::Acquire;
		// Test-only (DC-281): a held check stalls here, as a slow state or base read.
		#[cfg(test)]
		if self.hold_checks.load(Acquire) {
			self.hold_reached
				.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
			while self.hold_checks.load(Acquire) {
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		}
		#[cfg(test)]
		if self
			.checks_left
			.try_update(std::sync::atomic::Ordering::AcqRel, Acquire, |left| {
				left.checked_sub(1)
			})
			.is_err()
		{
			return Err(AuthorityRefusal::Refused(
				"test: read authority withdrawn".into(),
			));
		}
		let refused = AuthorityRefusal::Refused;
		if let Some(reason) =
			recover_rwlock_read(&self.distrust, "local_persistence_distrust_reason").clone()
		{
			return Err(refused(reason));
		}
		if let Some(reason) = self.slab.tier_authority_readiness_reason() {
			return Err(refused(reason));
		}
		let (signer, k, configured_window) = (self.signer, self.k, self.retention_window_ms);
		let committed = self
			.state_machine
			.read_state(move |state| {
				// Wendelon ADR 0121 D1: serve only under the bound window this store
				// is configured with.
				if let Err(reason) =
					crate::consensus::decisions::retention_gate(state, configured_window)
				{
					return Err(format!("retention: {reason}"));
				}
				let current = state
					.incarnations
					.get(&signer.node)
					.and_then(|registry| registry.current);
				if current != Some(signer.incarnation) {
					return Err("this store is not the admitted incarnation".to_string());
				}
				let serving = state
					.epoch_history
					.last_key_value()
					.is_some_and(|(_, config)| {
						config
							.peers
							.values()
							.any(|peer| peer.node_id.id == signer.node)
					});
				if !serving {
					return Err("this node is not in the serving configuration".into());
				}
				if state.last_applied_log_id.map_or(0, |id| id.index) < k {
					return Err("the cut is not applied".into());
				}
				let generations = state
					.decisions
					.as_ref()
					.map(|decisions| decisions.generations().clone())
					.unwrap_or_default();
				if k < generations.k_min() {
					return Err("cut expired: below K_min".into());
				}
				Ok(generations.current_gid())
			})
			.await
			.map_err(refused)?;
		if self.behind.load(Acquire) {
			return Err(refused(
				"this store is behind the certified boundary".into(),
			));
		}
		if !self.validated.load(Acquire) {
			return Err(refused(
				"the certified base is not validated since this start".into(),
			));
		}
		// The local base must be the committed generation's.
		let Some(index) = self.index.as_ref() else {
			return Ok(());
		};
		let active = index
			.base_meta()
			.await
			.map_err(|error| refused(error.to_string()))?
			.active_gid;
		generation_authority(committed, active)
	}

	/// The writer's per-batch hook for this authority.
	fn read_check(&self) -> super::table_query::ReadCheck {
		let authority = self.clone();
		Box::new(move || {
			let authority = authority.clone();
			Box::pin(async move {
				authority.check().await.map_err(|reason| {
					Error::new(
						ErrorKind::Interrupted,
						format!("ParentDecisions read authority lost: {reason}"),
					)
				})
			})
		})
	}
}

/// ADR 0736: this store's half of the backup's KV check, built once and used
/// by the leader's roster answer.
#[derive(Clone)]
pub(crate) struct KvPresence {
	/// The read authority with its cut left to each check.
	template: ReadAuthority,
	proposals: Arc<crate::network::decision_proposals::DecisionProposals>,
}

impl KvPresence {
	/// Whether any KV version is retained or certified, read as the reader
	/// pairs its two sources: retained bodies in namespace Kv (any status) and
	/// certified-base entries of the KV table (tombstones included), between
	/// two checks of one read authority at one cut. `Err` is "did not
	/// conclude", never "no KV": a generation that moved bodies into a newer
	/// base between the two reads fails the second check.
	pub(crate) async fn kv_present(&self) -> Result<bool, String> {
		let k = match self.proposals.cut().await {
			CutResponse::Cut(k) => k,
			other => return Err(format!("no cut: {other:?}")),
		};
		self.proposals
			.wait_applied(k, CUT_BOUND)
			.await
			.map_err(|error| error.to_string())?;
		let authority = ReadAuthority {
			k,
			..self.template.clone()
		};
		authority.check().await?;
		let in_bodies = authority
			.state_machine
			.read_state(|state| {
				state.decisions.as_ref().map(|decisions| {
					decisions
						.bodies()
						.values()
						.any(|body| body.claim.key.namespace == ParentNamespace::Kv)
				})
			})
			.await
			.ok_or("no decision state")?;
		let index = authority
			.index
			.clone()
			.ok_or("this store has no certified base")?;
		let in_base = index
			.base_entries(false)
			.await
			.map_err(|error| error.to_string())?
			.iter()
			.any(|entry| entry.table == crate::schema::TableObjectId::DEFAULT_KV);
		authority.check().await?;
		Ok(in_bodies || in_base)
	}
}

impl WendelonDataServer {
	/// ADR 0736: this store's KV check, in ParentDecisions with a signer.
	pub(crate) fn kv_presence(&self) -> Option<KvPresence> {
		let (Some(proposals), Some(signer)) = (
			self.decisions.proposals.clone(),
			self.decisions.signer.clone(),
		) else {
			return None;
		};
		Some(KvPresence {
			template: ReadAuthority {
				slab: self.slab.clone(),
				state_machine: self.state_machine.clone(),
				distrust: self.local_persistence_distrust_reason.clone(),
				signer: signer.signer,
				k: 0,
				index: self.slab.persistent_index(),
				behind: self.decisions.behind_boundary.clone(),
				validated: self.decisions.base_validated.clone(),
				retention_window_ms: self.decisions.retention_window_ms,
				#[cfg(test)]
				checks_left: self.decisions.read_checks_left.clone(),
				#[cfg(test)]
				hold_checks: self.decisions.hold_read_checks.clone(),
				#[cfg(test)]
				hold_reached: self.decisions.held_read_checks_reached.clone(),
			},
			proposals,
		})
	}
}

/// One child of a parent Accepted at K.
#[derive(Clone, Debug)]
pub(super) struct AcceptedChild {
	pub(super) rsv: u64,
	pub(super) ordinal: u16,
	pub(super) claim_digest: [u8; 32],
	pub(super) rows: u32,
	pub(super) content: [u8; 32],
	pub(super) commit_hlc: HybridTimestamp,
}

/// Every child of every parent Accepted at `k` for the table, checked to name
/// this store in its plan and bounded by `max_versions`. With `positions`, only the children
/// whose range covers one of them.
fn accepted_children(
	state: &SmState,
	tenant: TenantId,
	table: TableObjectId,
	positions: Option<&[u64]>,
	k: u64,
	local: Signer,
	max_versions: u64,
) -> Result<Vec<AcceptedChild>, ReadRefusal> {
	accepted_children_in(
		state,
		tenant,
		ParentNamespace::Table(table),
		positions,
		k,
		local,
		max_versions,
	)
}

/// The inventory of a namespace at `k`, optionally only the children whose
/// range covers one of `positions` (a point read, a query that names its keys).
fn accepted_children_in(
	state: &SmState,
	tenant: TenantId,
	namespace: ParentNamespace,
	positions: Option<&[u64]>,
	k: u64,
	local: Signer,
	max_versions: u64,
) -> Result<Vec<AcceptedChild>, ReadRefusal> {
	let decisions = state
		.decisions
		.as_ref()
		.ok_or_else(|| ReadRefusal::Final("no decision state".into()))?;
	let mut children = Vec::new();
	let mut versions = 0u64;
	for body in decisions.bodies().range(..=k).map(|(_, body)| body) {
		if body.claim.key.tenant != tenant
			|| body.claim.key.namespace != namespace
			|| !matches!(body.status_at(k), Some(ParentStatus::Accepted { .. }))
		{
			continue;
		}
		for (ordinal, child) in body.claim.children.iter().enumerate() {
			if positions.is_some_and(|positions| {
				!positions
					.iter()
					.any(|position| child.range_start <= *position && *position <= child.range_end)
			}) {
				continue;
			}
			// Wendelon ADR 0108: a child counts for this store when its plan names
			// the slot at an incarnation in the store's recorded ancestry (ADR
			// 0107 C2): an activated replacement reads the children it recovered
			// for its predecessors. For a never-replaced store this is `contains`.
			let named = crate::consensus::decisions::holds(state, child, local)
				== crate::consensus::decisions::Holding::NamedInPlan;
			if !named {
				return Err(ReadRefusal::Final(
					"a child's plan excludes this store; this checkpoint reads only complete local copies"
						.into(),
				));
			}
			versions = versions
				.checked_add(u64::from(child.rows))
				.filter(|versions| *versions <= max_versions)
				.ok_or(ReadRefusal::Budget)?;
			children.push(AcceptedChild {
				rsv: body.rsv,
				ordinal: ordinal as u16,
				claim_digest: body.claim_digest,
				rows: child.rows,
				content: child.content,
				commit_hlc: body.claim.commit_hlc,
			});
		}
	}
	Ok(children)
}

/// Wendelon ADR 0130: [`proved_location_in`] for a certification build's early proof, its reads
/// made through `frames` with one witness per copy left in `witnesses`. The same listing, the
/// same digest check of every stored copy, the same locality and selected location. `None`,
/// with `witnesses` empty, when there is nothing to save: the version is not stored, is the
/// typed tombstone case (which reads nothing), has a copy that is not a local store's or more
/// copies than `witnesses` holds, or a stored copy differs. Every copy is verified at the
/// generation the first resolves at among `generations` (wendelon ADR 0156 D1).
pub(super) async fn proved_location_witnessed(
	slab: &SlabManager,
	tenant: TenantId,
	generations: &SchemaGenerations,
	key: Identity,
	hlc: HybridTimestamp,
	row_digest: [u8; 32],
	frames: &mut crate::storage::manager::FrameReuse,
	witnesses: &mut Vec<crate::storage::manager::CopyWitness>,
) -> Result<Option<(Locality, RecordLocation)>, ReadRefusal> {
	let transient = |error: std::io::Error| ReadRefusal::Transient(error.to_string());
	witnesses.clear();
	let locations = slab
		.version_locations(tenant, key, hlc)
		.map_err(transient)?;
	let Some(first) = locations.first().copied() else {
		return Ok(None);
	};
	// The typed tombstone case reads nothing; a version with both kinds of
	// location is no proof (wendelon ADR 0156 D1). Either way, nothing to save.
	if locations.iter().any(|location| location.is_tombstone) {
		return Ok(None);
	}
	let Some(stored) = slab
		.stored_rows_witnessed(tenant, key, hlc, frames, witnesses)
		.await
		.map_err(transient)?
	else {
		return Ok(None);
	};
	let proved = (|| {
		let Some(resolved) = generations.resolve_copies(&stored, row_digest) else {
			return Ok(None);
		};
		Ok(Some((
			version_locality(tenant, resolved, key, hlc, &stored[0])?,
			first,
		)))
	})();
	if !matches!(proved, Ok(Some(_))) {
		witnesses.clear();
	}
	proved
}

/// Wendelon ADR 0130: whether [`proved_location_in`], run now, would read exactly what an early
/// proof's `witnesses` record, without reading it. A refusal of a listing or of a resolution is
/// mapped as that proof maps its own.
pub(super) async fn still_proved(
	slab: &SlabManager,
	tenant: TenantId,
	key: Identity,
	hlc: HybridTimestamp,
	first: RecordLocation,
	witnesses: &[crate::storage::manager::CopyWitness],
) -> Result<bool, ReadRefusal> {
	slab.version_resolves_as_witnessed(tenant, key, hlc, first, witnesses)
		.await
		.map_err(|error| ReadRefusal::Transient(error.to_string()))
}

/// The routing locality of a selected version, derived from its own verified
/// bytes by the admission the writer ran, never from the key's current
/// locality, which a later version may have moved. Run at the generation the
/// version's stored bytes resolved at (wendelon ADR 0156 D1).
pub(super) fn version_locality(
	tenant: TenantId,
	resolved: ResolvedGeneration<'_>,
	key: Identity,
	hlc: HybridTimestamp,
	stored: &RecordBatch,
) -> Result<Locality, ReadRefusal> {
	let descriptor = resolved.descriptor();
	let fail = |why: String| ReadRefusal::Final(format!("a selected version's locality: {why}"));
	// Wendelon ADR 0119 D2: an AppendOnly row's identity is stored, never derived
	// again from its values. The stored key must be the selected key; its
	// locality is that identity's table spread.
	if matches!(
		descriptor.row_identity_policy,
		crate::schema::RowIdentityPolicy::AppendOnly
	) {
		if stored_key_identity(stored) != Some(key) {
			return Err(fail("the stored row is another key".into()));
		}
		return crate::consensus::decisions::delete_row_locality(tenant, descriptor, key)
			.ok_or_else(|| fail("no locality".into()));
	}
	let row = resolved.project(stored).map_err(fail)?;
	let probe = crate::consensus::decisions::ParentKey {
		tenant,
		namespace: ParentNamespace::Table(descriptor.table_object_id),
		client_uuid: [0; 16],
		sequence_no: 1,
	};
	let meta = child_request_meta(
		&probe,
		descriptor.table_object_id,
		descriptor.schema_generation,
		1,
		hlc,
	)
	.map_err(|error| fail(error.to_string()))?;
	let admission =
		validate_table_write_request_batch(&meta, &row, descriptor, writer_of(hlc), hlc)
			.map_err(|error| fail(error.to_string()))?;
	if admission.key_identities.first() != Some(&key) {
		return Err(fail("the stored row is another key".into()));
	}
	admission
		.localities
		.first()
		.copied()
		.ok_or_else(|| fail("no locality".into()))
}

/// The identity a stored row carries in its synthetic key-id column.
fn stored_key_identity(stored: &RecordBatch) -> Option<Identity> {
	let ids = stored
		.column_by_name(crate::schema::table::STORAGE_ROW_KEY_ID_COLUMN)?
		.as_any()
		.downcast_ref::<arrow::array::FixedSizeBinaryArray>()?;
	// Codex 01a1f9ca: a null has no identity, whatever its value buffer holds.
	if ids.is_empty() || ids.is_null(0) {
		return None;
	}
	let bytes: [u8; 32] = ids.value(0).try_into().ok()?;
	Some(Identity::new(bytes))
}

/// A KV key's table identity and ring position, by the admission the KV write
/// ran over the default KV table.
fn kv_identity_and_position(
	tenant: TenantId,
	descriptor: &TableSchemaDescriptor,
	key: &[u8],
) -> Result<(Identity, u64), String> {
	let batch = RecordBatch::try_new(
		Arc::new(
			descriptor
				.arrow_schema()
				.map_err(|error| error.to_string())?,
		),
		vec![
			Arc::new(arrow::array::LargeBinaryArray::from(vec![key])),
			Arc::new(arrow::array::LargeBinaryArray::from(vec![&b""[..]])),
		],
	)
	.map_err(|error| error.to_string())?;
	let probe = crate::consensus::decisions::ParentKey {
		tenant,
		namespace: ParentNamespace::Kv,
		client_uuid: [0; 16],
		sequence_no: 1,
	};
	let hlc = HybridTimestamp {
		physical_ms: 1,
		logical: 0,
		node_id: 0,
	};
	let meta = child_request_meta(&probe, TableObjectId::DEFAULT_KV, 0, 1, hlc)
		.map_err(|error| error.to_string())?;
	let admission =
		validate_table_write_request_batch(&meta, &batch, descriptor, writer_of(hlc), hlc)
			.map_err(|error| error.to_string())?;
	let identity = *admission.key_identities.first().ok_or("no identity")?;
	let locality = *admission.localities.first().ok_or("no locality")?;
	let position = super::coordinator::row_position(descriptor, locality)
		.map_err(|error| error.to_string())?;
	Ok((identity, position))
}

/// Whether a child's local copy is usable, needs repair, or contradicts the record.
pub(super) enum LocalChild {
	Ready(Vec<OwnedVersion>),
	Missing,
}

/// A selected version and the child it comes from.
#[derive(Clone, Copy)]
struct Winner {
	hlc: HybridTimestamp,
	row_digest: [u8; 32],
	/// The retained child it comes from; `None` for a certified base entry.
	child: Option<usize>,
	/// Another parent's version at the same full HLC.
	conflict: bool,
}

fn merge_winner(winner: Option<Winner>, candidate: Winner) -> Winner {
	match winner {
		Some(current) if current.hlc > candidate.hlc => current,
		Some(current) if current.hlc == candidate.hlc => Winner {
			conflict: true,
			..current
		},
		_ => candidate,
	}
}

/// A certified base entry as a winner candidate: no retained parent.
fn base_winner(entry: &crate::storage::index::certified_base::BaseEntry) -> Winner {
	Winner {
		hlc: entry.hlc,
		row_digest: entry.row_digest,
		child: None,
		conflict: false,
	}
}

/// One version's stored location in `slab`, every copy checked against
/// `row_digest` (a tombstone by its typed locations). `None` when it is absent
/// or differs. Shared with the store-level certification core (ADR 0107,
/// wendelon).
pub(super) async fn proved_location_in(
	slab: &SlabManager,
	tenant: TenantId,
	generations: &SchemaGenerations,
	key: Identity,
	hlc: HybridTimestamp,
	row_digest: [u8; 32],
	tails: Option<&QueryTails>,
) -> Result<Option<(Locality, RecordLocation)>, ReadRefusal> {
	Ok(
		proved_version_in(slab, tenant, generations, key, hlc, row_digest, tails)
			.await?
			.map(|(locality, location, _)| (locality, location)),
	)
}

/// [`proved_location_in`], with the generation the version's stored copies
/// resolved at among `generations` (wendelon ADR 0156 D1): every copy is
/// verified at that one generation and the locality is derived at it. `None`
/// for a typed tombstone, which is proved by its locations and reads nothing.
pub(super) async fn proved_version_in(
	slab: &SlabManager,
	tenant: TenantId,
	generations: &SchemaGenerations,
	key: Identity,
	hlc: HybridTimestamp,
	row_digest: [u8; 32],
	tails: Option<&QueryTails>,
) -> Result<Option<(Locality, RecordLocation, Option<u64>)>, ReadRefusal> {
	let transient = |error: std::io::Error| ReadRefusal::Transient(error.to_string());
	let locations = slab
		.version_locations(tenant, key, hlc)
		.map_err(transient)?;
	let Some(first) = locations.first().copied() else {
		return Ok(None);
	};
	match version_kind(
		generations,
		key,
		hlc,
		row_digest,
		locations.iter().map(|location| location.is_tombstone),
	) {
		// Suppressed: never placed in a range.
		VersionKind::Tombstone => return Ok(Some((Locality::from(key), first, None))),
		VersionKind::Unproved => return Ok(None),
		VersionKind::Row => {}
	}
	let stored = slab
		.stored_rows_at_version(tenant, key, hlc, tails)
		.await
		.map_err(transient)?;
	let Some(resolved) = generations.resolve_copies(&stored, row_digest) else {
		return Ok(None);
	};
	Ok(Some((
		version_locality(tenant, resolved, key, hlc, &stored[0])?,
		first,
		Some(resolved.generation()),
	)))
}

/// What one version's stored locations make of it (wendelon ADR 0156 D1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum VersionKind {
	/// Every location is a typed tombstone, and the committed digest is this key's
	/// tombstone digest at a retained generation: proved, and reads nothing.
	Tombstone,
	/// Every location is a row: proved only by its stored copies' digests.
	Row,
	/// Tombstone locations under a digest that is not this key's tombstone at any
	/// retained generation, or both kinds of location: no proof.
	Unproved,
}

/// The kind of the version `(key, hlc)` committed as `row_digest`, from whether
/// each of its (at least one) stored locations is a typed tombstone.
pub(super) fn version_kind(
	generations: &SchemaGenerations,
	key: Identity,
	hlc: HybridTimestamp,
	row_digest: [u8; 32],
	tombstone_flags: impl Iterator<Item = bool>,
) -> VersionKind {
	let (mut tombstones, mut rows) = (0usize, 0usize);
	for tombstone in tombstone_flags {
		if tombstone {
			tombstones += 1;
		} else {
			rows += 1;
		}
	}
	match (tombstones, rows) {
		(0, _) => VersionKind::Row,
		(_, 0) => {
			let version = crate::storage::index::parent_intents::OwnedVersion {
				table: generations.latest().table_object_id,
				key_identity: *key.as_bytes(),
				hlc,
				row_digest,
			};
			if generations.resolve_tombstone(&version).is_some() {
				VersionKind::Tombstone
			} else {
				VersionKind::Unproved
			}
		}
		_ => VersionKind::Unproved,
	}
}

/// The child's complete local intent in `index`, checked against the recorded
/// child. Shared with the store-level certification core (ADR 0107,
/// wendelon).
pub(super) async fn local_child_in(
	index: &crate::storage::index::PersistentLocalIndex,
	table: TableObjectId,
	tenant: TenantId,
	child: &AcceptedChild,
) -> Result<LocalChild, ReadRefusal> {
	let recorded = child.clone();
	let proof = index
		.prove_parent_manifest(child.rsv, child.ordinal, move |intent| {
			let manifest = &intent.manifest;
			intent.tenant == tenant
				&& intent.claim_digest == recorded.claim_digest
				&& intent.content == recorded.content
				&& manifest.len() == recorded.rows as usize
				&& manifest.windows(2).all(|pair| pair[0] < pair[1])
				&& super::child_writes::manifest_content(manifest) == recorded.content
				&& manifest
					.iter()
					.all(|version| version.table == table && version.hlc == recorded.commit_hlc)
		})
		.await
		.map_err(|error| ReadRefusal::Transient(error.to_string()))?;
	match proof {
		ManifestProof::Missing => Ok(LocalChild::Missing),
		ManifestProof::Disagrees => Err(ReadRefusal::Final(format!(
			"the complete intent of ({}, {}) disagrees with its recorded child",
			child.rsv, child.ordinal
		))),
		ManifestProof::NotOwned => Err(ReadRefusal::Final(format!(
			"a version of ({}, {}) is not owned by it",
			child.rsv, child.ordinal
		))),
		ManifestProof::Ready(manifest) => Ok(LocalChild::Ready(manifest)),
	}
}

impl WendelonDataServer {
	/// The child's complete local intent, checked against the recorded child.
	async fn local_child(
		&self,
		index: &crate::storage::index::PersistentLocalIndex,
		table: TableObjectId,
		tenant: TenantId,
		child: &AcceptedChild,
	) -> Result<LocalChild, ReadRefusal> {
		local_child_in(index, table, tenant, child).await
	}

	/// The child's manifest, repairing the child once if the local copy is
	/// missing or incomplete.
	pub(super) async fn proved_manifest(
		&self,
		index: &crate::storage::index::PersistentLocalIndex,
		table: TableObjectId,
		tenant: TenantId,
		generation: u64,
		child: &AcceptedChild,
	) -> Result<Vec<OwnedVersion>, ReadRefusal> {
		if let LocalChild::Ready(manifest) = self.local_child(index, table, tenant, child).await? {
			return Ok(manifest);
		}
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::ReaderBeforeRepair)
			.await;
		self.repair_child(child.rsv, child.ordinal, generation)
			.await
			.map_err(|refusal| {
				ReadRefusal::Transient(format!(
					"({}, {}) could not be repaired: {refusal:?}",
					child.rsv, child.ordinal
				))
			})?;
		match self.local_child(index, table, tenant, child).await? {
			LocalChild::Ready(manifest) => Ok(manifest),
			LocalChild::Missing => Err(ReadRefusal::Transient(format!(
				"({}, {}) is still incomplete after repair",
				child.rsv, child.ordinal
			))),
		}
	}

	/// The winner's stored location here, every copy checked against the
	/// manifest's content at the generation it resolves at among `generations`,
	/// with that generation (`None` for a typed tombstone). `None` when it is
	/// absent or differs.
	async fn proved_location(
		&self,
		tenant: TenantId,
		generations: &SchemaGenerations,
		key: Identity,
		winner: &Winner,
		tails: Option<&QueryTails>,
	) -> Result<Option<(Locality, RecordLocation, Option<u64>)>, ReadRefusal> {
		proved_version_in(
			&self.slab,
			tenant,
			generations,
			key,
			winner.hlc,
			winner.row_digest,
			tails,
		)
		.await
	}

	/// Each key's newest Accepted version at K over the table's complete
	/// inventory, proved stored here (its child repaired once if not), tombstones
	/// included. `each` takes one winner as soon as it is proved: the key, its
	/// winner, its locality and location, and where the generation a live row's stored
	/// copies resolved at is among the returned generations (`None` for a typed
	/// tombstone; wendelon ADR 0156 D1). The generations returned are the ones read at
	/// K with the inventory. No second table-sized collection is built here. After an
	/// error, the winners already given to `each` are not an answer: the caller
	/// discards them.
	///
	/// With `named` (wendelon ADR 0201), the same of those keys alone: every version of a key
	/// lies in a child that covers the key's position, so the children listed for the named
	/// positions are a complete inventory of them.
	#[allow(clippy::too_many_arguments)]
	async fn proved_winners(
		&self,
		tenant: TenantId,
		descriptor: &TableSchemaDescriptor,
		named: Option<&NamedKeys>,
		k: u64,
		local: Signer,
		max_versions: u64,
		tails: &QueryTails,
		yield_every: usize,
		each: impl FnMut(Identity, &Winner, Locality, RecordLocation, Option<usize>) + Send,
	) -> Result<SchemaGenerations, ReadRefusal> {
		let table = descriptor.table_object_id;
		// Wendelon ADR 0156 D1: the table's retained generations, cloned with the
		// inventory in one state read; each winner resolves among them.
		let positions = named.and_then(NamedKeys::positions).map(<[u64]>::to_vec);
		let (children, generations) = self
			.state_machine
			.read_state(move |state| {
				let positions = positions.as_deref();
				let children =
					accepted_children(state, tenant, table, positions, k, local, max_versions)?;
				let generations =
					recorded_table_generations(state, tenant, table).ok_or_else(|| {
						ReadRefusal::Transient("the table's generations are unknown".into())
					})?;
				Ok::<_, ReadRefusal>((children, generations))
			})
			.await?;
		let index = self
			.slab
			.persistent_index()
			.ok_or_else(|| ReadRefusal::Final("no persistent index".into()))?;
		let mut winners: HashMap<Identity, Winner> = HashMap::new();
		for (position, child) in children.iter().enumerate() {
			let manifest = self
				.proved_manifest(&index, table, tenant, descriptor.schema_generation, child)
				.await?;
			for version in manifest {
				let key = Identity::new(version.key_identity);
				if named.is_some_and(|named| !named.contains(&key)) {
					continue;
				}
				let candidate = Winner {
					hlc: version.hlc,
					row_digest: version.row_digest,
					child: Some(position),
					conflict: false,
				};
				winners
					.entry(key)
					.and_modify(|current| {
						if candidate.hlc > current.hlc {
							*current = candidate;
						} else if candidate.hlc == current.hlc {
							current.conflict = true;
						}
					})
					.or_insert(candidate);
			}
		}
		// The certified base: one entry per key, below every retained parent.
		let base = match named {
			Some(named) => {
				let mut base = Vec::new();
				for key in named.keys() {
					base.extend(
						index
							.base_entry(tenant, table, *key.as_bytes())
							.await
							.map_err(|error| ReadRefusal::Transient(error.to_string()))?,
					);
				}
				base
			}
			None => index
				.base_entries(false)
				.await
				.map_err(|error| ReadRefusal::Transient(error.to_string()))?,
		};
		for entry in base
			.into_iter()
			.filter(|entry| entry.tenant == tenant && entry.table == table)
		{
			let key = Identity::new(entry.key_identity);
			let merged = merge_winner(winners.get(&key).copied(), base_winner(&entry));
			winners.insert(key, merged);
		}
		if winners.values().any(|winner| winner.conflict) {
			return Err(ReadRefusal::Final(
				"two parents hold one key at an equal full HLC: no winner".into(),
			));
		}
		// Wendelon ADR 0174: the winners' positions are fixed from here on, and their
		// stored copies are read in frame order, each frame once.
		let winners: Vec<(Identity, Winner)> = winners.into_iter().collect();
		let transient_absence = || {
			ReadRefusal::Transient("an Accepted version is not stored here with its content".into())
		};
		let mut proof = proof_reads::ProofReads::new(
			&self.slab,
			tenant,
			&generations,
			&winners,
			tails,
			yield_every,
			each,
		);
		let pieces = proof.list_into_pieces().await?;
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::ReaderAfterListing)
			.await;
		let read = async {
			for piece in pieces.into_pieces() {
				proof.read_piece(piece).await?;
			}
			// A copy whose listed location no longer read: its version is listed and read
			// once more. A second such answer is the read's error.
			while !proof.left.is_empty() {
				let again = std::mem::take(&mut proof.left);
				proof.list_and_read(&again).await?;
			}
			if proof.unproved.is_empty() {
				return Ok(());
			}
			// Not stored here with its content: each such winner's child is repaired
			// once, and those winners are proved again.
			let unproved = std::mem::take(&mut proof.unproved);
			let mut repaired = std::collections::BTreeSet::new();
			for position in &unproved {
				let Some(at) = winners[*position as usize].1.child else {
					return Err(transient_absence());
				};
				repaired.insert(at);
			}
			for at in repaired {
				let child = &children[at];
				self.repair_child(child.rsv, child.ordinal, descriptor.schema_generation)
					.await
					.map_err(|refusal| {
						ReadRefusal::Transient(format!(
							"({}, {}) lacks a verified stored row and could not be repaired: {refusal:?}",
							child.rsv, child.ordinal
						))
					})?;
			}
			proof.list_and_read(&unproved).await?;
			while !proof.left.is_empty() {
				let again = std::mem::take(&mut proof.left);
				proof.list_and_read(&again).await?;
			}
			if proof.unproved.is_empty() {
				Ok(())
			} else {
				Err(transient_absence())
			}
		}
		.await;
		#[cfg(test)]
		self.slab.note_proof_for_test(proof.observed());
		drop(proof);
		read?;
		Ok(generations)
	}

	/// The statement's answer set: each key's newest Accepted version at K,
	/// proved stored here ([`Self::proved_winners`]), bucketed into the
	/// request's ranges, each row with the generation it was stored at (wendelon
	/// ADR 0156 D2).
	#[allow(clippy::too_many_arguments)]
	async fn prove_rows(
		&self,
		tenant: TenantId,
		descriptor: &TableSchemaDescriptor,
		named: Option<&NamedKeys>,
		ranges: &[QueryScanRange],
		k: u64,
		local: Signer,
		max_versions: u64,
		tails: &QueryTails,
		yield_every: usize,
	) -> Result<ProvedRows, ReadRefusal> {
		let mut buckets: Vec<Vec<ProvedRow>> = ranges.iter().map(|_| Vec::new()).collect();
		let generations = self
			.proved_winners(
				tenant,
				descriptor,
				named,
				k,
				local,
				max_versions,
				tails,
				yield_every,
				|key, winner, locality, location, resolved_at| {
					// A tombstone wins its key and suppresses it.
					let Some(resolved_at) = resolved_at else {
						return;
					};
					if let Some(bucket) = ranges
						.iter()
						.position(|range| range.start <= locality && locality <= range.end)
					{
						// Wendelon ADR 0181: with the digest its copies were checked against.
						buckets[bucket].push(ProvedRow::new(
							key,
							locality,
							location,
							resolved_at,
							winner.row_digest,
						));
					}
				},
			)
			.await?;
		#[cfg(test)]
		if let Some(fault) = self.decisions.proved_row_fault.lock().unwrap().take() {
			fault.apply(&mut buckets);
		}
		let projections =
			GenerationProjections::new(&generations, descriptor).map_err(ReadRefusal::Final)?;
		ProvedRows::new(buckets, projections, tenant, generations)
	}

	/// A table query under ParentDecisions. Only a streamed LINEARIZABLE read
	/// of the latest state is served, by complete inventory, with no migration
	/// pull and no index plan.
	pub(super) async fn parent_decisions_table_query(
		&self,
		meta: &TableQueryRequestMeta,
		bytecode: &[u8],
		runtime_filter: DecodedRuntimeFilter,
		cancellation_token: &CancellationToken,
		stream_writer: Option<&mut TableQueryResponseStreamWriter<'_>>,
		fence: Option<crate::network::update_fence::UpdateFence>,
	) -> std::io::Result<QueryExecutionPlan> {
		let range_meta = table_query_as_range_query(meta);
		let local = self.local_node;
		let refuse = |why: &str| ReadRefusal::Final(why.into()).plan(&range_meta, local);
		// The caller's deadline, derived once: the cut, the proof, any repair and
		// the execution all spend the same one.
		let budget = table_query_execution_budget(meta, self.query_stall_bound);
		let bound = StatementBound {
			deadline: budget.caller_deadline,
			cancellation: cancellation_token,
		};
		let Some(writer) = stream_writer else {
			return refuse("only a streamed table query is served");
		};
		if meta.consistency != Consistency::LINEARIZABLE {
			return refuse("only LINEARIZABLE reads are served");
		}
		if meta.as_of_hlc
			!= (HybridTimestamp {
				physical_ms: 0,
				logical: 0,
				node_id: 0,
			}) {
			return refuse("historical reads are not served");
		}
		let (Some(proposals), Some(signer)) = (
			self.decisions.proposals.clone(),
			self.decisions.signer.clone(),
		) else {
			return refuse("no decision authority");
		};
		let row_limit = match table_query_row_limit(meta) {
			Ok(row_limit) => row_limit,
			Err(status) => return Ok(query_plan_error(&range_meta, status, local)),
		};
		let Some(row_identity_projection) =
			RowIdentityProjection::from_u8(meta.row_identity_projection)
		else {
			return Ok(query_plan_error(
				&range_meta,
				ReadStatus::QUERY_INVALID_PROGRAM,
				local,
			));
		};
		if meta.expected_epoch < self.admission_snapshot().current_epoch {
			return Ok(query_plan_error(
				&range_meta,
				ReadStatus::EPOCH_STALE,
				local,
			));
		}
		if let Err(status) = self.enforce_read_policy(meta.tenant_id).await {
			return Ok(query_plan_error(&range_meta, status, local));
		}

		// K: the leader's read index, applied here.
		let cut = match bound.run(proposals.cut()).await {
			Ok(cut) => cut,
			Err(refusal) => return refusal.plan(&range_meta, local),
		};
		#[cfg(test)]
		let cut =
			super::tests::table_query_capture::apply_cut_override(local.id, meta.request_id, cut);
		// Test-only (Wendelon ADR 0148): the member-wide form of the same substitution, which
		// reaches a query no capture watches.
		#[cfg(test)]
		let cut = match cut {
			CutResponse::Cut(_)
				if self
					.decisions
					.leaderless_table_cuts_left
					.try_update(
						std::sync::atomic::Ordering::Relaxed,
						std::sync::atomic::Ordering::Relaxed,
						|left| match left {
							0 => None,
							usize::MAX => Some(usize::MAX),
							left => Some(left - 1),
						},
					)
					.is_ok() =>
			{
				let made = self
					.decisions
					.leaderless_table_cuts_made
					.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
					+ 1;
				eprintln!("ADR 0148 seam: a leaderless cut at {} ({made})", local.id);
				super::tests::table_query_capture::observe(|| {
					super::tests::table_query_capture::Observation::CutOverridden
				});
				CutResponse::Indeterminate("has to forward request to: None, None".into())
			}
			cut => cut,
		};
		#[cfg(test)]
		super::tests::table_query_capture::observe(|| {
			super::tests::table_query_capture::Observation::Cut(format!("{cut:?}"))
		});
		let k = match cut {
			CutResponse::Cut(k) => k,
			CutResponse::NotLeader { .. } | CutResponse::Indeterminate(_) => {
				return ReadRefusal::Transient("no cut".into()).plan(&range_meta, local);
			}
			CutResponse::Refused(refusal) => {
				return refuse(&format!("the cut was refused: {refusal:?}"));
			}
		};
		match bound.run(proposals.wait_applied(k, CUT_BOUND)).await {
			Ok(Ok(())) => {}
			Ok(Err(error)) => {
				return ReadRefusal::Transient(error.to_string()).plan(&range_meta, local);
			}
			Err(refusal) => return refusal.plan(&range_meta, local),
		}
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::ReaderAfterCut)
			.await;
		#[cfg(test)]
		super::tests::table_query_capture::pause_at(super::QueryPoint::AfterCut).await;
		let authority = ReadAuthority {
			slab: self.slab.clone(),
			state_machine: self.state_machine.clone(),
			distrust: self.local_persistence_distrust_reason.clone(),
			signer: signer.signer,
			k,
			index: self.slab.persistent_index(),
			behind: self.decisions.behind_boundary.clone(),
			validated: self.decisions.base_validated.clone(),
			retention_window_ms: self.decisions.retention_window_ms,
			#[cfg(test)]
			checks_left: self.decisions.read_checks_left.clone(),
			#[cfg(test)]
			hold_checks: self.decisions.hold_read_checks.clone(),
			#[cfg(test)]
			hold_reached: self.decisions.held_read_checks_reached.clone(),
		};
		if let Err(refusal) = bound.check() {
			return refusal.plan(&range_meta, local);
		}
		// DC-281: this store's own lag in activating the committed generation is
		// waited out here, before the statement holds anything activation takes.
		if let Err(refusal) = authority
			.check_awaiting_activation(&bound, &self.decisions, meta.request_id)
			.await
		{
			return refusal.plan(&range_meta, local);
		}

		// The request against the state at K.
		let (tenant, table, generation) =
			(meta.tenant_id, meta.table_object_id, meta.schema_generation);
		let checked = self
			.state_machine
			.read_state(move |state| {
				// ADR 0171: compare the actual proof cut, not the (possibly later)
				// applied index. A different cluster cannot cover the bound at any cut.
				if let Some(fence) = fence {
					let cluster = state
						.decisions
						.as_ref()
						.and_then(|d| d.retention())
						.map(|r| r.cluster);
					if k < fence.applied_index() || cluster != Some(fence.cluster_id()) {
						return Err(ReadStatus::QUERY_INVALID_PROGRAM);
					}
				}
				if state.table_drop_blocks_admission(tenant, table) {
					return Err(ReadStatus::QUERY_INVALID_PROGRAM);
				}
				// Wendelon ADR 0120 D8: a CTAS-published table exists only from its
				// Publish's log index. Every chunk's Finalize precedes it, so a cut at or
				// after it proves every row, and an earlier cut sees no table (as for a
				// provisional id), never a prefix.
				if state
					.decisions
					.as_ref()
					.and_then(|decisions| decisions.ctas().visible_from(tenant, table))
					.is_some_and(|from| from > k)
				{
					return Err(ReadStatus::QUERY_INVALID_PROGRAM);
				}
				let latest = state
					.table_schemas
					.latest_by_id(tenant, table)
					.ok_or(ReadStatus::QUERY_INVALID_PROGRAM)?;
				// Wendelon ADR 0156 D6: an unsafe table fails closed, before any row; a
				// refresh does not help, so this precedes the evolved answer below.
				if state.table_schema_unservable(tenant, table).is_some() {
					return Err(ReadStatus::TABLE_SCHEMA_UNSERVABLE);
				}
				// Wendelon ADR 0156 D4: only the latest generation is served; rows stored
				// at an earlier one are projected forward to it (D2).
				if latest.schema_generation != generation {
					return Err(ReadStatus::TABLE_DESCRIPTOR_EVOLVED);
				}
				let migrating = state
					.migrations
					.values()
					.any(|entry| entry.state != MigrationState::Completed);
				Ok((latest.clone(), migrating))
			})
			.await;
		let (descriptor, migrating) = match checked {
			Ok(checked) => checked,
			Err(status) => return Ok(query_plan_error(&range_meta, status, local)),
		};
		if migrating {
			return refuse("a migration is in flight");
		}
		if meta.physical_descriptor_fingerprint
			!= *descriptor.physical_descriptor_fingerprint.as_bytes()
		{
			return Ok(query_plan_error(
				&range_meta,
				ReadStatus::TABLE_DESCRIPTOR_EVOLVED,
				local,
			));
		}
		let (effective_retention, certified_floor) = self
			.state_machine
			.read_state(|state| {
				(
					self.table_effective_retention_from_state(state, tenant, table),
					state.retention_floor_for(tenant, table),
				)
			})
			.await;
		// ADR 0699 S5a: no node or table window is served in this mode (both are
		// fenced). Wendelon ADR 0121 D4: the only floor is the certified one, for a
		// governed table: the current certificate's, which is the one at this
		// statement's cut while K >= K_min holds (every later authority check
		// refuses a statement a newer certificate passed).
		if effective_retention.floor.is_some() {
			return refuse("a retention floor is not served under ParentDecisions");
		}
		let Ok(program) = pbc::Program::compile(bytecode) else {
			return Ok(query_plan_error(
				&range_meta,
				ReadStatus::QUERY_INVALID_PROGRAM,
				local,
			));
		};
		let ranges = match table_query_scan_ranges(tenant, &descriptor, Some(&program)) {
			Ok(ranges) => ranges,
			Err(status) => return Ok(query_plan_error(&range_meta, status, local)),
		};
		let Ok(schema) = descriptor.arrow_schema() else {
			return Ok(query_plan_error(
				&range_meta,
				ReadStatus::QUERY_INVALID_PROGRAM,
				local,
			));
		};
		let user_column_count = schema.fields().len();
		let Ok(mut requirement) = analyze_pbc_column_requirement(&program, user_column_count)
		else {
			return Ok(query_plan_error(
				&range_meta,
				ReadStatus::QUERY_INVALID_PROGRAM,
				local,
			));
		};
		let runtime_filter = prepare_runtime_filter_application(
			&runtime_filter,
			&descriptor,
			&schema,
			&mut requirement,
			user_column_count,
		);
		let projected_execution = match row_identity_projection {
			RowIdentityProjection::None => QueryProjectedExecution::Pbc {
				requirement,
				user_column_count,
				runtime_filter,
			},
			RowIdentityProjection::Append => QueryProjectedExecution::Disabled,
		};

		// The answer set, proved, then executed under the same authority and the
		// same deadline.
		// Only a caller's own budget caps a total (toron ADR 0541): the server's default
		// does not say how large a table may be read.
		let max_versions = if budget.caller_totals {
			budget.max_rows.min(CHECKPOINT_MAX_VERSIONS)
		} else {
			CHECKPOINT_MAX_VERSIONS
		};
		// Wendelon ADR 0201: a program that names its keys is answered from their versions.
		let named = named_keys(tenant, &descriptor, &program);
		// One holder for this statement, in this frame: the proof and the
		// execution below borrow it, nothing else receives it, and it is
		// dropped when this function returns or its future is dropped.
		let tails = self.slab.query_tails();
		let proved = bound
			.run(self.prove_rows(
				tenant,
				&descriptor,
				named.as_ref(),
				&ranges,
				k,
				signer.signer,
				max_versions,
				&tails,
				budget.max_locations,
			))
			.await;
		let rows = match proved.and_then(|proved| proved) {
			Ok(rows) => rows,
			Err(refusal) => return refusal.plan(&range_meta, local),
		};
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::ReaderAfterProof)
			.await;
		if let Err(refusal) = bound.check() {
			return refusal.plan(&range_meta, local);
		}
		if let Err(reason) = authority.check().await {
			return ReadRefusal::Transient(reason).plan(&range_meta, local);
		}
		if !writer.set_read_check(authority.read_check()) {
			return refuse("the stream carries no read check");
		}
		let plan = plan_query_execution_for_ranges_with_program_maybe_cancelled(
			&self.slab,
			local,
			&range_meta,
			&program,
			&ranges,
			budget,
			row_limit,
			Some(&descriptor),
			projected_execution,
			row_identity_projection,
			certified_floor,
			Some(cancellation_token),
			Some(writer),
			ScanSource::Proved(&rows, &tails),
		)
		.await?;
		// No success after the statement ended, an empty answer included.
		if plan.response.status == ReadStatus::OK
			|| plan.response.status == ReadStatus::KEY_NOT_FOUND
		{
			if let Err(refusal) = bound.check() {
				return refusal.plan(&range_meta, local);
			}
		}
		Ok(plan)
	}

	/// Test-only: cancel a registered table query, as its cancel frame would.
	#[cfg(test)]
	pub(crate) fn cancel_table_query_for_test(
		&self,
		tenant: TenantId,
		request_id: crate::schema::TableQueryRequestId,
	) {
		let _ = self.table_query_cancellation.cancel(tenant, request_id);
	}

	/// A row's winner proved stored here: a tombstone by its typed locations, a
	/// live row by its bytes.
	async fn winner_proved(
		&self,
		tenant: TenantId,
		generations: &SchemaGenerations,
		row: Identity,
		winner: &Winner,
		typed_tombstone: bool,
	) -> Result<bool, ReadRefusal> {
		if typed_tombstone {
			let locations = self
				.slab
				.version_locations(tenant, row, winner.hlc)
				.map_err(|error| ReadRefusal::Transient(error.to_string()))?;
			return Ok(
				!locations.is_empty() && locations.iter().all(|location| location.is_tombstone)
			);
		}
		Ok(self
			.proved_location(tenant, generations, row, winner, None)
			.await?
			.is_some_and(|(_, location, _)| !location.is_tombstone))
	}

	/// ADR 0699 S4b: one row's proved state at `k`, for a delete's evaluation:
	/// the newest Accepted version of exactly `row` over the complete point
	/// inventory of its table, proved stored here (repaired once if not). A
	/// live winner is `Deleted`, a tombstone `AlreadyDeleted`, none `NotFound`.
	/// Anything unproved is an error, never `NotFound`.
	pub(super) async fn proved_point(
		&self,
		tenant: TenantId,
		descriptor: &TableSchemaDescriptor,
		row: Identity,
		position: u64,
		k: u64,
	) -> Result<crate::consensus::decisions::DeleteOutcome, ReadRefusal> {
		use crate::consensus::decisions::DeleteOutcome;
		let signer = self
			.decisions
			.signer
			.clone()
			.ok_or_else(|| ReadRefusal::Final("no decision authority".into()))?;
		let authority = ReadAuthority {
			slab: self.slab.clone(),
			state_machine: self.state_machine.clone(),
			distrust: self.local_persistence_distrust_reason.clone(),
			signer: signer.signer,
			k,
			index: self.slab.persistent_index(),
			behind: self.decisions.behind_boundary.clone(),
			validated: self.decisions.base_validated.clone(),
			retention_window_ms: self.decisions.retention_window_ms,
			#[cfg(test)]
			checks_left: self.decisions.read_checks_left.clone(),
			#[cfg(test)]
			hold_checks: self.decisions.hold_read_checks.clone(),
			#[cfg(test)]
			hold_reached: self.decisions.held_read_checks_reached.clone(),
		};
		authority.check().await.map_err(ReadRefusal::Transient)?;
		let (table, local) = (descriptor.table_object_id, signer.signer);
		// Wendelon ADR 0156 D1: the winner resolves among the table's retained
		// generations at K, up to the newest (the ceiling), not at the request's
		// generation: a stale-generation delete evaluates a newer winner or
		// tombstone instead of stranding on it.
		let (children, generations) = self
			.state_machine
			.read_state(move |state| {
				let children = accepted_children_in(
					state,
					tenant,
					ParentNamespace::Table(table),
					Some(&[position]),
					k,
					local,
					CHECKPOINT_MAX_VERSIONS,
				)?;
				let generations =
					recorded_table_generations(state, tenant, table).ok_or_else(|| {
						ReadRefusal::Transient("the table's generations are unknown".into())
					})?;
				Ok::<_, ReadRefusal>((children, generations))
			})
			.await?;
		let index = self
			.slab
			.persistent_index()
			.ok_or_else(|| ReadRefusal::Final("no persistent index".into()))?;
		let mut winner: Option<Winner> = None;
		for (at, child) in children.iter().enumerate() {
			let manifest = self
				.proved_manifest(&index, table, tenant, descriptor.schema_generation, child)
				.await?;
			for version in manifest
				.iter()
				.filter(|version| version.key_identity == *row.as_bytes())
			{
				let candidate = Winner {
					hlc: version.hlc,
					row_digest: version.row_digest,
					child: Some(at),
					conflict: false,
				};
				winner = Some(match winner {
					Some(current) if current.hlc > candidate.hlc => current,
					Some(current) if current.hlc == candidate.hlc => Winner {
						conflict: true,
						..current
					},
					_ => candidate,
				});
			}
		}
		if let Some(entry) = index
			.base_entry(tenant, table, *row.as_bytes())
			.await
			.map_err(|error| ReadRefusal::Transient(error.to_string()))?
		{
			winner = Some(merge_winner(winner, base_winner(&entry)));
		}
		let Some(winner) = winner else {
			// Absence is an evaluated answer: the same final authority applies.
			authority.check().await.map_err(ReadRefusal::Transient)?;
			return Ok(DeleteOutcome::NotFound);
		};
		if winner.conflict {
			return Err(ReadRefusal::Final(
				"two parents hold the row at an equal full HLC".into(),
			));
		}
		// Wendelon ADR 0121 D4: a governed winner strictly below the certified
		// floor is not served, so a delete evaluates it as the read does.
		let floor = self
			.state_machine
			.read_state(move |state| state.retention_floor_for(tenant, table))
			.await;
		if floor.is_some_and(|floor| winner.hlc < floor) {
			authority.check().await.map_err(ReadRefusal::Transient)?;
			return Ok(DeleteOutcome::NotFound);
		}
		let child = winner.child.map(|at| &children[at]);
		let typed_tombstone =
			generations.is_tombstone(&crate::storage::index::parent_intents::OwnedVersion {
				table,
				key_identity: *row.as_bytes(),
				hlc: winner.hlc,
				row_digest: winner.row_digest,
			});
		if !self
			.winner_proved(tenant, &generations, row, &winner, typed_tombstone)
			.await?
		{
			// A certified base winner has no retained parent to repair from.
			let Some(child) = child else {
				return Err(ReadRefusal::Transient(
					"a certified base version is not stored here".into(),
				));
			};
			self.repair_child(child.rsv, child.ordinal, descriptor.schema_generation)
				.await
				.map_err(|refusal| ReadRefusal::Transient(format!("{refusal:?}")))?;
			if !self
				.winner_proved(tenant, &generations, row, &winner, typed_tombstone)
				.await?
			{
				return Err(ReadRefusal::Transient(
					"the row's winner is not proved stored here".into(),
				));
			}
		}
		authority.check().await.map_err(ReadRefusal::Transient)?;
		// A certified base winner's parent was erased: rsv 0 names the base.
		let winner_rsv = child.map_or(0, |child| child.rsv);
		Ok(if typed_tombstone {
			DeleteOutcome::AlreadyDeleted {
				winner_rsv,
				winner_hlc: winner.hlc,
			}
		} else {
			DeleteOutcome::Deleted {
				winner_rsv,
				winner_hlc: winner.hlc,
			}
		})
	}

	/// ADR 0699 S4b: a single-key KV read under ParentDecisions. Only a
	/// LINEARIZABLE read of the latest state, at a cut from the leader. The
	/// winner is the newest Accepted version of exactly this key, proved stored
	/// here or repaired; no Accepted version answers KEY_NOT_FOUND.
	pub(crate) async fn parent_decisions_kv_read(
		&self,
		meta: ReadRequestMeta,
		key: RecordBatch,
	) -> std::io::Result<(ReadResponseMeta, Option<RecordBatch>)> {
		let local = self.local_node;
		let respond = |status| Ok((error_read_response(&meta, status, local), None));
		let unsupported = |why: &str| {
			Err(Error::new(
				ErrorKind::Unsupported,
				format!("ParentDecisions KV read: {why}"),
			))
		};
		let zero = HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		};
		if meta.consistency != Consistency::LINEARIZABLE || meta.as_of_hlc != zero {
			return unsupported("only a LINEARIZABLE read of the latest state is served");
		}
		// A causal lower bound is not proved by a log cut: not served here.
		if meta.min_hlc != zero {
			return unsupported("a nonzero min_hlc is not served in this checkpoint");
		}
		if meta.expected_epoch < self.admission_snapshot().current_epoch {
			return respond(ReadStatus::EPOCH_STALE);
		}
		if let Err(status) = self.enforce_read_policy(meta.tenant_id).await {
			return respond(status);
		}
		let (Some(proposals), Some(signer)) = (
			self.decisions.proposals.clone(),
			self.decisions.signer.clone(),
		) else {
			return unsupported("no decision authority");
		};
		let tenant = meta.tenant_id;
		let Some(key_bytes) = key
			.column_by_name("key")
			.and_then(|column| {
				column
					.as_any()
					.downcast_ref::<arrow::array::LargeBinaryArray>()
			})
			.filter(|column| key.num_rows() == 1 && column.is_valid(0))
			.map(|column| column.value(0).to_vec())
		else {
			return unsupported("one key");
		};
		if Identity::blake3_tenant(tenant, &key_bytes) != meta.key_identity {
			return Err(Error::new(ErrorKind::InvalidData, "READ_REQ key identity"));
		}
		// The key's table identity and position, as the KV write derived them.
		let Ok(descriptor) = crate::schema::table::default_kv_table_descriptor_v1() else {
			return unsupported("the KV descriptor");
		};
		let (identity, position) = match kv_identity_and_position(tenant, &descriptor, &key_bytes) {
			Ok(found) => found,
			Err(why) => return unsupported(&why),
		};
		#[cfg(test)]
		let position = match self.decisions.kv_position_override.lock().unwrap().as_ref() {
			Some((overridden, at)) if *overridden == key_bytes => *at,
			_ => position,
		};
		let k = match proposals.cut().await {
			CutResponse::Cut(k) => k,
			CutResponse::Refused(refusal) => return unsupported(&format!("{refusal:?}")),
			_ => return respond(ReadStatus::BACKPRESSURED),
		};
		if proposals.wait_applied(k, CUT_BOUND).await.is_err() {
			return respond(ReadStatus::BACKPRESSURED);
		}
		let authority = ReadAuthority {
			slab: self.slab.clone(),
			state_machine: self.state_machine.clone(),
			distrust: self.local_persistence_distrust_reason.clone(),
			signer: signer.signer,
			k,
			index: self.slab.persistent_index(),
			behind: self.decisions.behind_boundary.clone(),
			validated: self.decisions.base_validated.clone(),
			retention_window_ms: self.decisions.retention_window_ms,
			#[cfg(test)]
			checks_left: self.decisions.read_checks_left.clone(),
			#[cfg(test)]
			hold_checks: self.decisions.hold_read_checks.clone(),
			#[cfg(test)]
			hold_reached: self.decisions.held_read_checks_reached.clone(),
		};
		if authority.check().await.is_err() {
			return respond(ReadStatus::BACKPRESSURED);
		}
		let local_signer = signer.signer;
		let children = match self
			.state_machine
			.read_state(move |state| {
				accepted_children_in(
					state,
					tenant,
					ParentNamespace::Kv,
					Some(&[position]),
					k,
					local_signer,
					CHECKPOINT_MAX_VERSIONS,
				)
			})
			.await
		{
			Ok(children) => children,
			Err(ReadRefusal::Budget) => return respond(ReadStatus::QUERY_BUDGET_EXCEEDED),
			Err(ReadRefusal::Final(why)) => return unsupported(&why),
			Err(_) => return respond(ReadStatus::BACKPRESSURED),
		};
		let Some(index) = self.slab.persistent_index() else {
			return unsupported("no persistent index");
		};
		// Exactly this key: a different key at the same position never answers.
		let mut winner: Option<Winner> = None;
		for (position_in, child) in children.iter().enumerate() {
			let manifest = match self
				.proved_manifest(&index, TableObjectId::DEFAULT_KV, tenant, 0, child)
				.await
			{
				Ok(manifest) => manifest,
				Err(ReadRefusal::Final(why)) => return unsupported(&why),
				Err(_) => return respond(ReadStatus::BACKPRESSURED),
			};
			for version in manifest
				.iter()
				.filter(|version| version.key_identity == *identity.as_bytes())
			{
				let candidate = Winner {
					hlc: version.hlc,
					row_digest: version.row_digest,
					child: Some(position_in),
					conflict: false,
				};
				winner = Some(match winner {
					Some(current) if current.hlc > candidate.hlc => current,
					Some(current) if current.hlc == candidate.hlc => Winner {
						conflict: true,
						..current
					},
					_ => candidate,
				});
			}
		}
		match index
			.base_entry(tenant, TableObjectId::DEFAULT_KV, *identity.as_bytes())
			.await
		{
			Ok(Some(entry)) => winner = Some(merge_winner(winner, base_winner(&entry))),
			Ok(None) => {}
			Err(_) => return respond(ReadStatus::BACKPRESSURED),
		}
		let Some(winner) = winner else {
			// Absence is an answer: it needs the same final authority.
			if authority.check().await.is_err() {
				return respond(ReadStatus::BACKPRESSURED);
			}
			return respond(ReadStatus::KEY_NOT_FOUND);
		};
		if winner.conflict {
			return unsupported("two parents hold the key at an equal full HLC");
		}
		// The default KV table has one implicit generation.
		let kv_generations = SchemaGenerations::single(descriptor);
		let mut proved = match self
			.proved_location(tenant, &kv_generations, identity, &winner, None)
			.await
		{
			Ok(proved) => proved,
			Err(ReadRefusal::Final(why)) => return unsupported(&why),
			Err(_) => return respond(ReadStatus::BACKPRESSURED),
		};
		if proved.is_none() {
			let Some(at) = winner.child else {
				return respond(ReadStatus::BACKPRESSURED);
			};
			let child = &children[at];
			if self
				.repair_child(child.rsv, child.ordinal, 0)
				.await
				.is_err()
			{
				return respond(ReadStatus::BACKPRESSURED);
			}
			proved = match self
				.proved_location(tenant, &kv_generations, identity, &winner, None)
				.await
			{
				Ok(proved) => proved,
				Err(_) => return respond(ReadStatus::BACKPRESSURED),
			};
		}
		let Some((_, location, _)) = proved else {
			return respond(ReadStatus::BACKPRESSURED);
		};
		if location.is_tombstone {
			if authority.check().await.is_err() {
				return respond(ReadStatus::BACKPRESSURED);
			}
			return respond(ReadStatus::KEY_NOT_FOUND);
		}
		let stored = match self
			.slab
			.stored_rows_at_version(tenant, identity, winner.hlc, None)
			.await
		{
			Ok(stored) if !stored.is_empty() => stored,
			_ => return respond(ReadStatus::BACKPRESSURED),
		};
		let value_bytes = extract_first_binary(&stored[0], "value")?;
		let value_batch = build_value_batch(value_bytes)?;
		if authority.check().await.is_err() {
			return respond(ReadStatus::BACKPRESSURED);
		}
		Ok((
			ReadResponseMeta {
				status: ReadStatus::OK,
				_pad1: [0; 7],
				value_hlc: winner.hlc,
				read_at_index: k,
				epoch: meta.expected_epoch,
				leader_hint: local,
				value_len: value_bytes.len() as u32,
				_pad2: [0; 4],
			},
			Some(value_batch),
		))
	}

	pub(super) fn parent_decisions(&self) -> bool {
		self.decision_mode == DecisionMode::ParentDecisions
	}
}

/// Test-only: whether the table's inventory at the applied state fits within
/// `max_versions`.
#[cfg(test)]
pub(crate) fn inventory_within_for_test(
	state: &SmState,
	tenant: TenantId,
	table: TableObjectId,
	local: Signer,
	max_versions: u64,
) -> bool {
	let k = state.last_applied_log_id.map_or(0, |id| id.index);
	!matches!(
		accepted_children(state, tenant, table, None, k, local, max_versions),
		Err(ReadRefusal::Budget)
	)
}

/// Test-only: an in-memory stream for the data server's real stream dispatch.
#[cfg(test)]
struct DuplexTransport(tokio::io::DuplexStream);

#[cfg(test)]
impl tokio::io::AsyncRead for DuplexTransport {
	fn poll_read(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
		buf: &mut tokio::io::ReadBuf<'_>,
	) -> std::task::Poll<std::io::Result<()>> {
		std::pin::Pin::new(&mut self.0).poll_read(cx, buf)
	}
}

#[cfg(test)]
impl tokio::io::AsyncWrite for DuplexTransport {
	fn poll_write(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
		buf: &[u8],
	) -> std::task::Poll<std::io::Result<usize>> {
		std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
	}
	fn poll_flush(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
	) -> std::task::Poll<std::io::Result<()>> {
		std::pin::Pin::new(&mut self.0).poll_flush(cx)
	}
	fn poll_shutdown(
		mut self: std::pin::Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
	) -> std::task::Poll<std::io::Result<()>> {
		std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
	}
}

#[cfg(test)]
#[async_trait]
impl TransportStream for DuplexTransport {
	fn stream_id(&self) -> u64 {
		1
	}
	async fn finish(&mut self) -> std::io::Result<()> {
		use tokio::io::AsyncWriteExt;
		self.0.shutdown().await
	}
}

/// Test-only: what a streamed table query answered.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct TestQueryAnswer {
	/// The terminal frame's status, or `None` when no terminal arrived.
	pub(crate) status: Option<ReadStatus>,
	pub(crate) batches: Vec<RecordBatch>,
}

/// Test-only (wendelon ADR 0156 S3): one key's proved winner, as a read proves it.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProvedWinnerForTest {
	pub(crate) hlc: HybridTimestamp,
	pub(crate) tombstone: bool,
	/// The generation the live row's stored copies, or the tombstone's digest,
	/// resolved at.
	pub(crate) generation: u64,
}

#[cfg(test)]
impl WendelonDataServer {
	/// Test-only (wendelon ADR 0201): the rows of the budget a query has that sent none.
	pub(crate) fn default_row_budget_for_test(&self) -> u64 {
		QueryExecutionBudget::server_default(self.query_stall_bound).max_rows
	}

	/// Test-only (wendelon ADR 0156 S3): every key's winner over `table`'s complete
	/// inventory at a fresh cut applied here, proved stored here by the read's own
	/// proof ([`Self::proved_winners`]). It bypasses both of the read's schema
	/// refusals: TABLE_DESCRIPTOR_EVOLVED, and D6's TABLE_SCHEMA_UNSERVABLE, so a
	/// forced unservable table can be inspected. Keyed by the identity's bytes. A
	/// refused proof is the `Err`.
	pub(crate) async fn proved_winners_for_test(
		&self,
		tenant: TenantId,
		table: TableObjectId,
	) -> Result<std::collections::BTreeMap<[u8; 32], ProvedWinnerForTest>, String> {
		let (Some(proposals), Some(signer)) = (
			self.decisions.proposals.clone(),
			self.decisions.signer.clone(),
		) else {
			return Err("no decision authority".into());
		};
		let CutResponse::Cut(k) = proposals.cut().await else {
			return Err("no cut".into());
		};
		proposals
			.wait_applied(k, CUT_BOUND)
			.await
			.map_err(|error| format!("the cut is not applied here: {error}"))?;
		// The same read authority a read and a delete's evaluation check, before and
		// after the proof.
		let authority = ReadAuthority {
			slab: self.slab.clone(),
			state_machine: self.state_machine.clone(),
			distrust: self.local_persistence_distrust_reason.clone(),
			signer: signer.signer,
			k,
			index: self.slab.persistent_index(),
			behind: self.decisions.behind_boundary.clone(),
			validated: self.decisions.base_validated.clone(),
			retention_window_ms: self.decisions.retention_window_ms,
			checks_left: self.decisions.read_checks_left.clone(),
			hold_checks: self.decisions.hold_read_checks.clone(),
			hold_reached: self.decisions.held_read_checks_reached.clone(),
		};
		authority.check().await?;
		let generations = self
			.state_machine
			.read_state(move |state| recorded_table_generations(state, tenant, table))
			.await
			.ok_or("the table's generations are unknown")?;
		let tails = self.slab.query_tails();
		let mut proved = Vec::new();
		let generations = self
			.proved_winners(
				tenant,
				generations.latest(),
				None,
				k,
				signer.signer,
				CHECKPOINT_MAX_VERSIONS,
				&tails,
				QueryExecutionBudget::server_default(self.query_stall_bound).max_locations,
				|key, winner, _locality, location, resolved_at| {
					proved.push((key, *winner, location.is_tombstone, resolved_at));
				},
			)
			.await
			.map_err(|refusal| format!("{refusal:?}"))?;
		let mut winners = std::collections::BTreeMap::new();
		for (key, winner, tombstone, resolved_at) in proved {
			let generation = match resolved_at {
				Some(at) => generations.newest_first()[at].schema_generation,
				None => generations
					.resolve_tombstone(&OwnedVersion {
						table,
						key_identity: *key.as_bytes(),
						hlc: winner.hlc,
						row_digest: winner.row_digest,
					})
					.ok_or("a proved tombstone resolves at no generation")?
					.generation(),
			};
			winners.insert(
				*key.as_bytes(),
				ProvedWinnerForTest {
					hlc: winner.hlc,
					tombstone,
					generation,
				},
			);
		}
		authority.check().await?;
		Ok(winners)
	}

	/// A streamed table query through this server's real stream dispatch, as a
	/// node actor. A dispatch refusal is the `Err`.
	pub(crate) async fn table_query_for_test(
		&self,
		meta: TableQueryRequestMeta,
	) -> std::io::Result<TestQueryAnswer> {
		self.table_query_as_for_test(meta, ActorIdentity::data_node(self.local_node))
			.await
	}

	/// Test-only (Codex 01a23a20): `table_query_for_test` with a recorder armed for this
	/// invocation alone, returned with its result.
	pub(crate) async fn table_query_captured_for_test(
		&self,
		meta: TableQueryRequestMeta,
	) -> (
		std::io::Result<TestQueryAnswer>,
		std::sync::Arc<super::tests::table_query_capture::TableQueryCapture>,
	) {
		super::tests::table_query_capture::capture(
			self,
			meta.request_id,
			self.table_query_for_test(meta),
			|answer| (answer.status, answer.batches.len()),
		)
		.await
	}

	/// `table_query_for_test`, as the caller `actor`.
	pub(crate) async fn table_query_as_for_test(
		&self,
		meta: TableQueryRequestMeta,
		actor: ActorIdentity,
	) -> std::io::Result<TestQueryAnswer> {
		self.table_query_frame_for_test(meta, actor, Vec::new())
			.await
	}

	/// Test-only (wendelon ADR 0156): `table_query_for_test` carrying `bytecode` and an
	/// optional runtime filter, as a client's frame trails them.
	pub(crate) async fn table_query_program_for_test(
		&self,
		mut meta: TableQueryRequestMeta,
		bytecode: &[u8],
		runtime_filter: Option<&RuntimeFilterDescriptor>,
	) -> std::io::Result<TestQueryAnswer> {
		let filter = runtime_filter
			.map(postcard::to_allocvec)
			.transpose()
			.map_err(Error::other)?
			.unwrap_or_default();
		meta.bytecode_len = u32::try_from(bytecode.len()).map_err(Error::other)?;
		meta.runtime_filter_len = u32::try_from(filter.len()).map_err(Error::other)?;
		self.table_query_frame_for_test(
			meta,
			ActorIdentity::data_node(self.local_node),
			[bytecode, filter.as_slice()].concat(),
		)
		.await
	}

	/// Test-only (wendelon ADR 0156 D2): whether the executor's statistics pruning keeps the
	/// stored version `(key, hlc)` for `bytecode` at `descriptor`.
	pub(crate) async fn stats_may_match_for_test(
		&self,
		tenant: TenantId,
		descriptor: &TableSchemaDescriptor,
		bytecode: &[u8],
		(key, hlc): (Identity, HybridTimestamp),
	) -> std::io::Result<bool> {
		let location = *self
			.slab
			.version_locations(tenant, key, hlc)?
			.first()
			.ok_or_else(|| Error::new(ErrorKind::NotFound, "no stored location"))?;
		let program = pbc::Program::compile(bytecode)?;
		let mut cache = QueryStatsPruneCache::default();
		table_stats_may_match_location(
			&self.slab,
			Some(descriptor),
			&program,
			&mut cache,
			location,
			None,
		)
		.await
	}

	async fn table_query_frame_for_test(
		&self,
		meta: TableQueryRequestMeta,
		actor: ActorIdentity,
		trailing: Vec<u8>,
	) -> std::io::Result<TestQueryAnswer> {
		use tokio::io::AsyncWriteExt;
		let (mut client, server) = tokio::io::duplex(64 << 20);
		let header = FrameHeader {
			magic: HRFT_MAGIC,
			version: 1,
			msg_type: MsgType::TABLE_QUERY_REQ.0,
			flags: 0,
			stream_id: 1,
			meta_len: std::mem::size_of::<TableQueryRequestMeta>() as u32,
			arrow_len: 0,
			trailing_len: u32::try_from(trailing.len()).map_err(Error::other)?,
		};
		client.write_all(bytemuck::bytes_of(&meta)).await?;
		client.write_all(&trailing).await?;
		let context = RequestContext {
			remote: Some(self.local_node),
			actor,
		};
		let serving = self.handle_data_stream(
			context,
			header,
			Box::new(DuplexTransport(server)),
			self.pool.clone(),
		);
		let pool = self.pool.clone();
		let reading = async move {
			let mut answer = TestQueryAnswer {
				status: None,
				batches: Vec::new(),
			};
			while let Ok(frame) = read_frame(&mut client, &pool).await {
				if frame.header.flags & FRAME_FLAG_STREAM_END != 0 {
					let size = std::mem::size_of::<QueryResponseMeta>();
					if frame.meta.len() >= size {
						let response: QueryResponseMeta =
							*bytemuck::from_bytes(&frame.meta[..size]);
						answer.status = Some(response.status);
					}
					break;
				}
				if let Some(arrow) = frame.arrow_payload.as_ref() {
					answer
						.batches
						.push(crate::network::ipc::wire_decode_batch(&arrow[..])?);
				}
			}
			Ok::<_, std::io::Error>(answer)
		};
		let (served, answer) = tokio::join!(serving, reading);
		served?;
		answer
	}
}

#[cfg(test)]
impl WendelonDataServer {
	/// Test-only: a KV write through this node's write path.
	pub(crate) async fn kv_write_for_test(
		&self,
		meta: WriteRequestMeta,
		payload: RecordBatch,
	) -> WriteResponseMeta {
		self.write(meta, payload).await.unwrap().0
	}

	/// Test-only: a KV read through this node's read path.
	pub(crate) async fn kv_read_for_test(
		&self,
		meta: ReadRequestMeta,
		key: RecordBatch,
	) -> std::io::Result<(ReadResponseMeta, Option<RecordBatch>)> {
		self.read(meta, key).await
	}

	/// Test-only: a KV key's ring position and the holder of its lineage.
	pub(crate) async fn kv_primary_for_test(&self, tenant: TenantId, key: &[u8]) -> (u64, u32) {
		let descriptor = crate::schema::table::default_kv_table_descriptor_v1().unwrap();
		let (_, position) = kv_identity_and_position(tenant, &descriptor, key).unwrap();
		let holder = self
			.state_machine
			.read_state(move |state| {
				state
					.decisions
					.as_ref()?
					.lineages()
					.range(..=position)
					.next_back()
					.map(|(_, lineage)| lineage.holder.id)
			})
			.await
			.unwrap();
		(position, holder)
	}
}

impl WendelonDataServer {
	pub(super) fn proof_authority(&self, k: u64, holder: Signer) -> ReadAuthority {
		ReadAuthority {
			slab: self.slab.clone(),
			state_machine: self.state_machine.clone(),
			distrust: self.local_persistence_distrust_reason.clone(),
			signer: holder,
			k,
			index: self.slab.persistent_index(),
			behind: self.decisions.behind_boundary.clone(),
			validated: self.decisions.base_validated.clone(),
			retention_window_ms: self.decisions.retention_window_ms,
			#[cfg(test)]
			checks_left: self.decisions.read_checks_left.clone(),
			#[cfg(test)]
			hold_checks: self.decisions.hold_read_checks.clone(),
			#[cfg(test)]
			hold_reached: self.decisions.held_read_checks_reached.clone(),
		}
	}
}

#[cfg(test)]
mod append_only_locality_tests {
	use super::*;

	fn append_only() -> TableSchemaDescriptor {
		TableSchemaDescriptor::new_with_layout(
			crate::schema::TableObjectId::new([0xA0; 16]),
			1,
			"analytics",
			"events_append",
			&arrow::datatypes::Schema::new(vec![
				arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
				arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Utf8, true),
			]),
			crate::schema::RowIdentityPolicy::AppendOnly,
			crate::schema::LocalityPolicy::default_table_spread(),
			crate::schema::RecordLayoutPolicy::MultiRow(
				crate::schema::MultiRowLayoutDescriptor::default(),
			),
			crate::schema::SchemaEvolutionPolicy::AdditiveOnly,
		)
		.unwrap()
	}

	/// A stored row whose `__row_key_id__` column is `key` (`None`: no such column).
	fn stored(key: Option<[u8; 32]>) -> RecordBatch {
		let mut fields = vec![
			arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
			arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Utf8, true),
		];
		let mut columns: Vec<arrow::array::ArrayRef> = vec![
			Arc::new(arrow::array::Int64Array::from(vec![1])),
			Arc::new(arrow::array::StringArray::from(vec!["same"])),
		];
		if let Some(key) = key {
			fields.push(arrow::datatypes::Field::new(
				crate::schema::table::STORAGE_ROW_KEY_ID_COLUMN,
				arrow::datatypes::DataType::FixedSizeBinary(32),
				false,
			));
			columns.push(Arc::new(
				arrow::array::FixedSizeBinaryArray::try_from_iter(std::iter::once(key)).unwrap(),
			));
		}
		RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns).unwrap()
	}

	/// Wendelon ADR 0119 D2 (acceptance 8): an AppendOnly version is placed by its
	/// stored identity only when that identity is the selected key; another key's
	/// row, or a row without its stored key, is refused, whatever its values.
	#[test]
	fn an_append_only_version_is_placed_only_by_its_own_stored_key() {
		let descriptor = append_only();
		let tenant = TenantId::ZERO;
		let hlc = HybridTimestamp {
			physical_ms: 1,
			logical: 0,
			node_id: 1,
		};
		let key = Identity::new([7; 32]);
		let placed = version_locality(
			tenant,
			ResolvedGeneration::assumed_for_test(&descriptor),
			key,
			hlc,
			&stored(Some([7; 32])),
		)
		.expect("its own stored key");
		assert_eq!(
			Some(placed),
			crate::consensus::decisions::delete_row_locality(tenant, &descriptor, key)
		);
		assert!(matches!(
			version_locality(
				tenant,
				ResolvedGeneration::assumed_for_test(&descriptor),
				key,
				hlc,
				&stored(Some([8; 32]))
			),
			Err(ReadRefusal::Final(_))
		));
		assert!(matches!(
			version_locality(
				tenant,
				ResolvedGeneration::assumed_for_test(&descriptor),
				key,
				hlc,
				&stored(None)
			),
			Err(ReadRefusal::Final(_))
		));
		// A null stored key whose value buffer holds exactly the selected key's
		// bytes has no identity (Codex 01a1f9ca).
		let null_key = {
			let ids = arrow::array::FixedSizeBinaryArray::new(
				32,
				arrow::buffer::Buffer::from(vec![7u8; 32]),
				Some(arrow::buffer::NullBuffer::from(vec![false])),
			);
			assert!(ids.is_null(0));
			assert_eq!(ids.value(0), &[7u8; 32]);
			let stored = stored(Some([7; 32]));
			let mut columns = stored.columns().to_vec();
			*columns.last_mut().unwrap() = Arc::new(ids);
			let schema = arrow::datatypes::Schema::new(
				stored
					.schema()
					.fields()
					.iter()
					.map(|field| field.as_ref().clone().with_nullable(true))
					.collect::<Vec<_>>(),
			);
			RecordBatch::try_new(Arc::new(schema), columns).unwrap()
		};
		assert!(matches!(
			version_locality(
				tenant,
				ResolvedGeneration::assumed_for_test(&descriptor),
				key,
				hlc,
				&null_key
			),
			Err(ReadRefusal::Final(_))
		));
	}
}
