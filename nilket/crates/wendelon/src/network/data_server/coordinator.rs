//! ADR 0699 S3c: the coordinator of a table write under ParentDecisions.
//!
//! The node that receives a table write coordinates it only if it holds the
//! lineage of the first input row's ring position; otherwise it redirects the
//! caller there. It looks the parent up first: a recorded parent is resumed
//! from its original claim or answered from its recorded status, and only an
//! absent, eligible key gets a new claim. A new claim is stamped, signed and
//! reserved through the leader; each child's holder then writes and
//! acknowledges it; and Finalize decides. Only a recorded Accepted answers OK and
//! COMMITTED, and only a recorded Refused answers WRITE_REFUSED and
//! KNOWN_NOT_COMMITTED (ADR 0732): a refusal is never labelled success.

use super::child_writes::{ChildWriteMeta, child_request_meta};
use super::write_deadline::{
	AttemptGate, EarlyAnswer, EarlyTableWriteAnswer, OwnedAttempt, answer_by_deadline,
};
use super::write_stall_trace::{AttemptTrace, HolderSeen, StallAnswer, StallSite as Site};
use super::*;
use crate::consensus::decisions::{
	ChildAckBody, ChildClaim, Claim, DecisionResult, LineageRef, Lookup, ParentKey,
	ParentNamespace, ParentStatus, Signed, Signer,
};
use crate::network::decision_proposals::{
	CutResponse, ForwardedDecision, LookupRequest, LookupResponse, ProposalOutcome,
	ProposalResponse,
};
use crate::storage::manager::tier_authority::RetirementWait;
use std::collections::BTreeMap;

/// Test-only trace of why a coordinated write stopped.
macro_rules! diag {
	($($arg:tt)*) => {{
		#[cfg(test)]
		{
			eprintln!("COORD {}", format!($($arg)*));
		}
		#[cfg(not(test))]
		{
			let _ = format_args!($($arg)*);
		}
	}};
}

/// Whether a child write ended because its holder said nothing: our own deadline, or the
/// kernel's, which a TCP transport passes through. An ended or refused stream is neither.
pub(crate) fn let_its_deadline_pass(error: &std::io::Error) -> bool {
	error.kind() == std::io::ErrorKind::TimedOut
}

/// A row's ring position: its partition for a partitioned table, its locality
/// otherwise (ADR 0090), as a stored record of it is placed.
pub(super) fn row_position(
	descriptor: &TableSchemaDescriptor,
	locality: Locality,
) -> std::io::Result<u64> {
	match crate::schema::table::partitioned_prefix_width(descriptor) {
		Some(bits) => Ok(crate::schema::table::partition_for_locality(locality, bits)?.get()),
		None => Ok(locality.get()),
	}
}

/// The request digest a key is bound to: the table, the schema generation and
/// each row's identity and content, independent of order and of the HLC.
pub(super) fn request_digest(
	tenant: TenantId,
	descriptor: &TableSchemaDescriptor,
	manifest: &[crate::storage::index::parent_intents::OwnedVersion],
) -> [u8; 32] {
	let mut hasher = blake3::Hasher::new_derive_key("wendelon parent table request v1");
	hasher.update(&tenant.get().to_le_bytes());
	hasher.update(descriptor.table_object_id.as_bytes());
	hasher.update(&descriptor.schema_generation.to_le_bytes());
	for version in manifest {
		hasher.update(&version.key_identity);
		hasher.update(&version.row_digest);
	}
	*hasher.finalize().as_bytes()
}

/// How a coordinated write ends, before it becomes a wire response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Settled {
	Committed {
		dec: u64,
		commit_hlc: HybridTimestamp,
	},
	KnownNotCommitted(Option<crate::network::update_fence::WriteRefusal>),
	Redirect(NodeId),
	/// Not decided here; the same identity may be retried.
	Indeterminate(WriteStatus),
	/// Refused for this identity; retrying it as-is cannot help.
	Refused(WriteStatus),
	/// The caller's deadline is the answer. Never known-not-committed: this
	/// attempt or an earlier one of the same identity may have reserved.
	Deadline,
}

/// ADR 0729: whether the lineage at `range_start` has an applied lease of its
/// own: exactly its range, its holder, the current epoch, and not past its
/// expiry by the takeover grace at `now_ms`. A lease of the same holder over
/// another range says nothing about this one.
fn lineage_leased(
	state: &SmState,
	range_start: u64,
	lineage: &crate::consensus::decisions::Lineage,
	now_ms: u64,
) -> bool {
	let epoch = state
		.epoch_history
		.last_key_value()
		.map(|(epoch, _)| *epoch);
	state.leases.get(&range_start).is_some_and(|lease| {
		lease.range_end == lineage.range_end
			&& lease.holder == lineage.holder
			&& Some(lease.epoch) == epoch
			&& Some(lineage.epoch) == epoch
			&& lease
				.lease_expiry
				.physical_ms
				.saturating_add(crate::consensus::decisions::TAKEOVER_GRACE_MS)
				>= now_ms
	})
}

/// ADR 0729: the node a request for `position` may be redirected to: the
/// holder of the lineage covering it, while that lineage is leased. A routing
/// judgement from applied state and the caller's clock; it decides nothing.
pub(super) fn route_to_range_holder(state: &SmState, position: u64, now_ms: u64) -> Option<NodeId> {
	let (start, lineage) = state
		.decisions
		.as_ref()?
		.lineages()
		.range(..=position)
		.next_back()
		.filter(|(_, lineage)| position <= lineage.range_end)?;
	lineage_leased(state, *start, lineage, now_ms).then_some(lineage.holder)
}

/// ADR 0729: the recorded coordinator of a Reserved parent, while its recorded
/// lineage is still open for it and leased. Once that lineage has closed the
/// parent can only be refused, by the node that now holds the range; until
/// that is recorded the answer is a stall, never a hint to the old coordinator.
pub(super) fn route_to_recorded_coordinator(
	state: &SmState,
	lineage: LineageRef,
	coordinator: Signer,
	now_ms: u64,
) -> Option<NodeId> {
	if !crate::consensus::decisions::lineage_is_open(state, lineage, coordinator) {
		return None;
	}
	let current = state
		.decisions
		.as_ref()?
		.lineages()
		.get(&lineage.range_start)?;
	lineage_leased(state, lineage.range_start, current, now_ms).then_some(current.holder)
}

/// ADR 0729: the greatest floor among the lineages covering `positions`.
pub(super) fn tenure_floor(state: &SmState, positions: &[u64]) -> u64 {
	let Some(decisions) = state.decisions.as_ref() else {
		return 0;
	};
	positions
		.iter()
		.filter_map(|position| {
			decisions
				.lineages()
				.range(..=*position)
				.next_back()
				.filter(|(_, lineage)| *position <= lineage.range_end)
				.map(|(_, lineage)| lineage.floor_ms)
		})
		.max()
		.unwrap_or(0)
}

/// ADR 0729: the later of the caller's HLC and the first instant above
/// `floor_ms`, for merging into the coordinator's clock.
pub(super) fn above_floor(client_hlc: HybridTimestamp, floor_ms: u64) -> HybridTimestamp {
	client_hlc.max(HybridTimestamp {
		physical_ms: floor_ms.saturating_add(1),
		logical: 0,
		node_id: 0,
	})
}

/// Why `build_claim` built no claim: a stall at one named check, or another answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClaimStop {
	Stalled(super::write_stall_trace::ClaimCheck),
	Settled(Settled),
}

impl From<Settled> for ClaimStop {
	fn from(settled: Settled) -> Self {
		Self::Settled(settled)
	}
}

/// Builds a claim for a fresh parent, or says why this node cannot. Rows are
/// grouped by the replica segment holding their position, each group a child
/// of its lineage. Which rows each child carries is `rows_of_claim`'s to say.
/// In one call, for tests; the coordinator reads [`claim_facts`] under the state
/// guard and runs [`build_claim_rows`] after it (Wendelon ADR 0149).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn build_claim(
	state: &SmState,
	local: Signer,
	key: ParentKey,
	request_digest: [u8; 32],
	descriptor: &TableSchemaDescriptor,
	batch: &RecordBatch,
	positions: &[u64],
	commit_hlc: HybridTimestamp,
) -> Result<Claim, ClaimStop> {
	let facts = claim_facts(state, local, key, positions)?;
	build_claim_rows(facts, key, request_digest, descriptor, batch, commit_hlc)
}

/// Wendelon ADR 0149: one child group's applied-state facts, owned.
#[derive(Clone, Debug)]
struct GroupFacts {
	rows: Vec<u32>,
	low: u64,
	high: u64,
	lineage: LineageRef,
	holder: Signer,
	plan: Vec<Signer>,
}

/// Wendelon ADR 0149: what `build_claim` reads from applied state, owned, so its rows are
/// hashed after the state guard is released. The groups whose facts passed, in segment
/// order, then the first group's facts failure, if any; no group after it is read.
#[derive(Clone, Debug)]
pub(super) struct ClaimFacts {
	first: u64,
	groups: Vec<GroupFacts>,
	stop: Option<ClaimStop>,
	/// The store that read them, for the row-work pause.
	#[cfg(test)]
	node: u32,
	/// The applied leases and index the verifier fixture's witness compares, from this read.
	#[cfg(test)]
	seen: crate::consensus::decisions::verifier_reserve_witness::Seen,
}

/// The applied-state half of `build_claim`, under the state guard: the first lineage, the
/// epoch, the tenant, the ring's segments, then per group in segment order its lineage and
/// its replica plan, stopping at the first group that fails.
pub(super) fn claim_facts(
	state: &SmState,
	local: Signer,
	key: ParentKey,
	positions: &[u64],
) -> Result<ClaimFacts, ClaimStop> {
	use super::write_stall_trace::ClaimCheck as Check;
	let stalled = ClaimStop::Stalled;
	let refused = || ClaimStop::Settled(Settled::Refused(WriteStatus::INTERNAL_ERROR));
	let decisions = state
		.decisions
		.as_ref()
		.ok_or(stalled(Check::NoDecisions))?;
	let lineage_at = |position: u64| {
		decisions
			.lineages()
			.range(..=position)
			.next_back()
			.filter(|(_, lineage)| position <= lineage.range_end)
			.map(|(start, lineage)| (*start, *lineage))
	};
	let first = *positions.first().ok_or_else(refused)?;
	let (_, first_lineage) = lineage_at(first).ok_or(stalled(Check::FirstLineage))?;
	if first_lineage.holder.id != local.node || first_lineage.incarnation != local.incarnation {
		return Err(ClaimStop::Settled(Settled::Redirect(first_lineage.holder)));
	}
	state
		.epoch_history
		.last_key_value()
		.ok_or(stalled(Check::Epoch))?;
	state
		.tenants
		.get(&key.tenant)
		.ok_or(stalled(Check::Tenant))?;
	let ring = crate::consensus::decisions::write_replicas(state, decisions).map_err(|why| {
		match crate::network::update_fence::WriteRefusal::placement(why) {
			Some(cause) => ClaimStop::Settled(Settled::KnownNotCommitted(Some(cause))),
			None => stalled(Check::Plan),
		}
	})?;
	let segments = ring.replica_segments();
	let mut groups: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
	for (row, position) in positions.iter().enumerate() {
		let segment = segments
			.iter()
			.find(|segment| segment.start <= *position && *position <= segment.end)
			.ok_or(stalled(Check::Segment))?;
		groups.entry(segment.start).or_default().push(row as u32);
	}
	// Each group is a child. No later attempt has fewer while the ring stands.
	if groups.len() > crate::consensus::decisions::MAX_CHILDREN {
		return Err(ClaimStop::Settled(Settled::Refused(
			WriteStatus::PAYLOAD_TOO_LARGE,
		)));
	}
	let mut passed = Vec::with_capacity(groups.len());
	let mut stop = None;
	for (segment_start, rows) in groups {
		let segment = segments
			.iter()
			.find(|segment| segment.start == segment_start)
			.expect("grouped by an existing segment");
		let low = rows
			.iter()
			.map(|row| positions[*row as usize])
			.min()
			.expect("a non-empty group");
		let high = rows
			.iter()
			.map(|row| positions[*row as usize])
			.max()
			.expect("a non-empty group");
		let Some((lineage_start, lineage)) = lineage_at(low) else {
			stop = Some(stalled(Check::ChildLineage));
			break;
		};
		let current = |node: u32| {
			state
				.incarnations
				.get(&node)
				.and_then(|registry| registry.current)
				.map(|incarnation| Signer { node, incarnation })
		};
		let Some(plan) = segment
			.replicas
			.iter()
			.map(|node| current(node.id))
			.collect::<Option<Vec<_>>>()
		else {
			stop = Some(stalled(Check::Plan));
			break;
		};
		passed.push(GroupFacts {
			rows,
			low,
			high,
			lineage: LineageRef {
				range_start: lineage_start,
				generation: lineage.generation,
			},
			holder: Signer {
				node: lineage.holder.id,
				incarnation: lineage.incarnation,
			},
			plan,
		});
	}
	// Test only (Wendelon ADR 0178): row work follows this read when a group passed.
	#[cfg(test)]
	if !passed.is_empty() {
		super::row_work_pause::facts_read(
			super::row_work_pause::Site::ClaimConstruction,
			local.node,
			key,
		);
	}
	Ok(ClaimFacts {
		first,
		#[cfg(test)]
		node: local.node,
		#[cfg(test)]
		seen: crate::consensus::decisions::verifier_reserve_witness::seen(
			state,
			passed.iter().map(|group| group.lineage.range_start),
		),
		groups: passed,
		stop,
	})
}

/// The row half of `build_claim`, on owned facts and after the state guard: each passed
/// group's rows are selected and hashed in segment order. A hashing error in an earlier group
/// is returned before a later group's facts failure, as when both were read in one pass; the
/// coordinator check runs last.
pub(super) fn build_claim_rows(
	facts: ClaimFacts,
	key: ParentKey,
	request_digest: [u8; 32],
	descriptor: &TableSchemaDescriptor,
	batch: &RecordBatch,
	commit_hlc: HybridTimestamp,
) -> Result<Claim, ClaimStop> {
	use super::write_stall_trace::ClaimCheck as Check;
	let stalled = ClaimStop::Stalled;
	let mut children = Vec::with_capacity(facts.groups.len());
	let mut coordinator = None;
	for group in facts.groups {
		// Wendelon ADR 0149: this child's row work begins here.
		#[cfg(test)]
		super::row_work_pause::reached(
			super::row_work_pause::Site::ClaimConstruction,
			facts.node,
			key,
		);
		let sub = arrow::compute::take_record_batch(
			batch,
			&arrow::array::UInt32Array::from(group.rows.clone()),
		)
		.map_err(|_| Settled::Refused(WriteStatus::INTERNAL_ERROR))?;
		let request = child_request_meta(
			&key,
			descriptor.table_object_id,
			descriptor.schema_generation,
			sub.num_rows(),
			commit_hlc,
		)
		.map_err(|_| Settled::Refused(WriteStatus::INTERNAL_ERROR))?;
		let (_, manifest) = super::child_writes::child_versions_keyed(
			&request,
			&sub,
			descriptor,
			commit_hlc,
			super::child_writes::RowKeys::of_request(descriptor, &group.rows),
		)
		.map_err(|_| Settled::Refused(WriteStatus::INTERNAL_ERROR))?;
		if group.rows.contains(&0) {
			coordinator = Some(children.len() as u16);
		}
		children.push(ChildClaim {
			buckets: crate::consensus::decisions::conflicts::Buckets::for_manifest(
				descriptor, &manifest,
			),
			range_start: group.low,
			range_end: group.high,
			lineage: group.lineage,
			holder: group.holder,
			plan: group.plan,
			rows: manifest.len() as u32,
			content: super::child_writes::manifest_content(&manifest),
		});
	}
	if let Some(stop) = facts.stop {
		return Err(stop);
	}
	Ok(Claim {
		read_cut: None,
		key,
		request_digest,
		commit_hlc,
		coordinator: coordinator.ok_or(stalled(Check::Coordinator))?,
		first_row_position: facts.first,
		children,
		operation: crate::consensus::decisions::Operation::Write,
	})
}

/// A write attempt's proposal of a Reserve or a Finalize, which only an attempt
/// that claimed its gate may make.
async fn propose_owned(
	proposals: &crate::network::decision_proposals::DecisionProposals,
	_owned: &OwnedAttempt,
	decision: ForwardedDecision,
) -> ProposalResponse {
	proposals.propose(decision).await
}

/// The rows of each child of a retained claim, by the child ranges.
pub(super) fn rows_of_claim(claim: &Claim, positions: &[u64]) -> Option<Vec<Vec<u32>>> {
	let mut rows = vec![Vec::new(); claim.children.len()];
	for (row, position) in positions.iter().enumerate() {
		let child = claim
			.children
			.iter()
			.position(|child| child.range_start <= *position && *position <= child.range_end)?;
		rows[child].push(row as u32);
	}
	let complete = claim
		.children
		.iter()
		.zip(&rows)
		.all(|(child, rows)| child.rows as usize == rows.len());
	complete.then_some(rows)
}

impl WendelonDataServer {
	/// ADR 0729: where a fresh request whose first row is at `position` may be
	/// sent now, from this node's applied state and clock; `None` answers a
	/// retryable stall that names no node.
	pub(super) async fn route_for_position(&self, position: u64) -> Option<NodeId> {
		let now_ms = self.clock.now_ms();
		self.state_machine
			.read_state(move |state| route_to_range_holder(state, position, now_ms))
			.await
	}

	/// ADR 0729: where a Reserved parent's request may be sent now: its
	/// recorded coordinator, only while that coordinator's recorded lineage is
	/// open and leased. `None` answers a retryable stall: the parent is not
	/// reported refused before its recorded refusal, and nothing is rewritten.
	pub(super) async fn route_for_recorded_coordinator(
		&self,
		lineage: LineageRef,
		coordinator: Signer,
	) -> Option<NodeId> {
		let now_ms = self.clock.now_ms();
		self.state_machine
			.read_state(move |state| {
				route_to_recorded_coordinator(state, lineage, coordinator, now_ms)
			})
			.await
	}

	pub(super) fn merge_commit_hlc(&self, client_hlc: HybridTimestamp) -> HybridTimestamp {
		self.hlc.merge(client_hlc)
	}

	/// DC-404: whether this node has applied all that was committed before this call: a
	/// linearizable cut, and its application here within [`CTAS_CATCH_UP`]. Only a coordinator
	/// that does not know what its write names asks this. Nothing is staged or proposed.
	pub(super) async fn caught_up(
		&self,
		proposals: &crate::network::decision_proposals::DecisionProposals,
	) -> bool {
		#[cfg(test)]
		self.decisions
			.catch_ups
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
		let cut = proposals.cut().await;
		#[cfg(test)]
		let (cut, fault) =
			super::child_writes::faulted_cut(&self.decisions.mutation_cut_fault, cut);
		let CutResponse::Cut(k) = cut else {
			return false;
		};
		#[cfg(test)]
		if let Some(super::child_writes::MutationCutFault::WaitApplied) = fault {
			return false;
		}
		proposals.wait_applied(k, CTAS_CATCH_UP).await.is_ok()
	}

	/// Wendelon ADR 0156 D6: why `table` is unservable at a fresh linearizable cut applied
	/// here, or `None`; `Err` when the cut, or waiting (bounded) for its application here,
	/// fails. Nothing is staged or proposed either way.
	pub(super) async fn table_schema_unservable_at_cut(
		&self,
		proposals: &crate::network::decision_proposals::DecisionProposals,
		tenant: TenantId,
		table: crate::schema::TableObjectId,
	) -> Result<Option<crate::schema::TableSchemaUnservable>, ()> {
		let cut = proposals.cut().await;
		#[cfg(test)]
		let (cut, fault) =
			super::child_writes::faulted_cut(&self.decisions.mutation_cut_fault, cut);
		let CutResponse::Cut(k) = cut else {
			return Err(());
		};
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::AfterSchemaCut)
			.await;
		let applied = proposals.wait_applied(k, SCHEMA_CHECK_CATCH_UP).await;
		#[cfg(test)]
		let applied = match fault {
			Some(super::child_writes::MutationCutFault::WaitApplied) => Err(std::io::Error::new(
				std::io::ErrorKind::TimedOut,
				"ADR 0156 seam: a failed wait",
			)),
			_ => applied,
		};
		applied.map_err(|_| ())?;
		Ok(self
			.state_machine
			.read_state(move |state| state.table_schema_unservable(tenant, table))
			.await)
	}

	fn settled_response(
		&self,
		meta: &TableWriteRequestMeta,
		settled: Settled,
	) -> TableWriteResponseMeta {
		let stop = if settled == Settled::Deadline {
			MutationStopReason::DEADLINE
		} else {
			MutationStopReason::NONE
		};
		let (status, knowledge, log_index, commit_hlc, hint) = match settled {
			Settled::Committed { dec, commit_hlc } => (
				WriteStatus::OK,
				MutationCommitKnowledge::COMMITTED,
				dec,
				commit_hlc,
				self.local_node,
			),
			Settled::KnownNotCommitted(_) => (
				WriteStatus::WRITE_REFUSED,
				MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
				0,
				meta.client_hlc,
				self.local_node,
			),
			Settled::Redirect(holder) => (
				WriteStatus::NOT_LEADER,
				MutationCommitKnowledge::INDETERMINATE,
				0,
				meta.client_hlc,
				holder,
			),
			Settled::Indeterminate(status) | Settled::Refused(status) => (
				status,
				MutationCommitKnowledge::INDETERMINATE,
				0,
				meta.client_hlc,
				self.local_node,
			),
			Settled::Deadline => (
				WriteStatus::WRITE_DEADLINE_EXCEEDED,
				MutationCommitKnowledge::INDETERMINATE,
				0,
				meta.client_hlc,
				self.local_node,
			),
		};
		let mut response = table_write_response(
			self.counted_write_response(
				WriteResponseMeta {
					status,
					_pad1: [0; 7],
					log_index,
					term: 0,
					epoch: meta.expected_epoch,
					commit_hlc,
					leader_hint: hint,
					echoed_write_id: meta.parent_write_id,
					has_finalization: 0,
					_pad2: [0; 7],
				}
				.with_mutation_outcome(knowledge, stop),
			),
			PbcRejectCode::NONE,
		);
		if let Settled::KnownNotCommitted(Some(why)) = settled {
			response.write = response.write.with_write_refusal(why);
		}
		response
	}

	/// The table write of a ParentDecisions node.
	///
	/// A caller's deadline is one absolute budget, fixed here once and never
	/// renewed, with every lookup inside it. By it the coordinator has its
	/// answer: its own result, or WRITE_DEADLINE_EXCEEDED, INDETERMINATE, stop
	/// reason DEADLINE. That answer is never recorded and is no abort. An
	/// attempt that had not yet claimed its gate is dropped, having submitted
	/// nothing. One that had is given to `early` and still polled here to its
	/// end, so this call returns only when the coordination has ended; with no
	/// `early` its deadline answer is returned then. A cooperative bound on
	/// the coordinator's answer, plus scheduling slack: not a real-time
	/// guarantee, and not a bound on what the handler does with an ordinary
	/// result afterwards (the last-attempt rule, which in this mode passes the
	/// result on unchanged and records nothing, is outside it).
	pub(super) async fn coordinate_table_write(
		&self,
		meta: TableWriteRequestMeta,
		batch: RecordBatch,
		early: Option<EarlyAnswer>,
		dispatch: Option<&CtasDispatch>,
		cut: Option<crate::consensus::decisions::conflicts::ReadCut>,
	) -> std::io::Result<(TableWriteResponseMeta, Option<FinalizationMarker>)> {
		let namespace = ParentNamespace::Table(meta.table_object_id);
		if meta.table_object_id == crate::schema::TableObjectId::DEFAULT_KV {
			let settled = Settled::Refused(WriteStatus::INTERNAL_ERROR);
			return Ok((self.settled_response(&meta, settled), None));
		}
		let gate = AttemptGate::until(caller_deadline_from_remaining_millis(
			meta.deadline_remaining_millis,
		));
		// DC-287 (observation only): an ordinary table write is traced when this node traces; a
		// CTAS chunk is not. A node without a trace takes no reading here.
		let traced = self.decisions.write_stall_trace.as_deref();
		let attempt =
			AttemptTrace::enter(traced.filter(|_| dispatch.is_none()), &meta).with_frame_reading();
		let mut given = None;
		#[cfg(test)]
		let mut continuing = None;
		let settled = answer_by_deadline(
			&gate,
			// ADR 0727: on the heap; the deadline wrapper polls the same future.
			Box::pin(async {
				// A fence issued on another member may outrun this member's catalog.
				// Check the cluster here and again at Reserve in the reducer.
				if let Some(bound) = cut {
					let Some(proposals) = self.decisions.proposals.as_ref() else {
						return Settled::Indeterminate(WriteStatus::WRITE_STALLED);
					};
					// A joining member may not have applied the binding yet.
					// Reject a known foreign cluster without waiting on its K.
					let binding = || {
						self.state_machine.read_state(|state| {
							state
								.decisions
								.as_ref()
								.and_then(|d| d.retention())
								.map(|r| r.cluster)
						})
					};
					if dispatch.is_some() || binding().await.is_some_and(|id| id != bound.cluster) {
						return Settled::Refused(WriteStatus::INTERNAL_ERROR);
					}
					if proposals
						.wait_applied(bound.k, CTAS_CATCH_UP)
						.await
						.is_err()
					{
						return Settled::Indeterminate(WriteStatus::WRITE_STALLED);
					}
					if binding().await != Some(bound.cluster) {
						return Settled::Refused(WriteStatus::INTERNAL_ERROR);
					}
				}
				self.coordinate(namespace, &meta, &batch, &gate, dispatch, &attempt, cut)
					.await
			}),
			|| {
				let response = self.settled_response(&meta, Settled::Deadline);
				if let Some(early) = early {
					early.give(EarlyTableWriteAnswer {
						request: meta,
						response,
					});
				}
				given = Some(response);
			},
			#[cfg(test)]
			|claimed| {
				let record = attempt.observe_deadline(claimed);
				if claimed {
					continuing = record;
				}
			},
		)
		.await;
		#[cfg(test)]
		{
			if let Some(seq) = continuing {
				attempt.finish_after_deadline(seq);
			} else if settled == Some(Settled::Deadline) {
				// A claim can see expiry itself before the timer gets polled.
				let _ = attempt.observe_deadline(gate.was_claimed());
			}
		}
		// Only a stall that is this attempt's own answer is published; after a deadline answer the
		// attempt's result is discarded, and so is its held stall.
		attempt.publish_if_answered(settled);
		let response = match (settled, given) {
			(Some(settled), _) => self.settled_response(&meta, settled),
			// Already answered, and counted once: the coordination's own result
			// is not a second answer.
			(None, Some(given)) => given,
			(None, None) => self.settled_response(&meta, Settled::Deadline),
		};
		Ok((response, None))
	}

	/// ADR 0699 S4b: a single-key KV write of a ParentDecisions node, as a
	/// one-row parent of the default KV table under the `Kv` namespace. The
	/// wire identity must be the key's.
	pub(crate) async fn coordinate_kv_write(
		&self,
		meta: WriteRequestMeta,
		payload: RecordBatch,
	) -> WriteResponseMeta {
		let mut table_meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
		table_meta.parent_write_id = meta.write_id;
		table_meta.tenant_id = meta.tenant_id;
		table_meta.table_object_id = crate::schema::TableObjectId::DEFAULT_KV;
		table_meta.schema_generation = 0;
		table_meta.expected_epoch = meta.expected_epoch;
		table_meta.client_hlc = meta.client_hlc;
		let refused = |status| {
			self.settled_response(&table_meta, Settled::Refused(status))
				.write
		};
		let key = payload.column_by_name("key").and_then(|column| {
			column
				.as_any()
				.downcast_ref::<arrow::array::LargeBinaryArray>()
		});
		let Some(key) = key.filter(|key| payload.num_rows() == 1 && key.is_valid(0)) else {
			return refused(WriteStatus::INTERNAL_ERROR);
		};
		if Identity::blake3_tenant(meta.tenant_id, key.value(0)) != meta.key_identity {
			return refused(WriteStatus::WRITE_IDENTITY_INVALID);
		}
		let Ok(row_count) = crate::schema::encode_table_write_row_count(1) else {
			return refused(WriteStatus::INTERNAL_ERROR);
		};
		table_meta.row_count = row_count;
		// A KV write carries no deadline on the wire.
		let settled = self
			.coordinate(
				ParentNamespace::Kv,
				&table_meta,
				&payload,
				&AttemptGate::unbounded(),
				None,
				// A KV write's table metadata is synthesized here, not a wire attempt: untraced.
				&AttemptTrace::untraced(&table_meta),
				None,
			)
			.await;
		self.settled_response(&table_meta, settled).write
	}

	/// One attempt. `gate` is claimed at the attempt's two boundary points and
	/// nowhere else: immediately before the Reserve proposal is first polled,
	/// and immediately before a recorded Reserved parent is resumed. Nothing
	/// before a claim submits a Reserve, a child or a Finalize (it reads, and
	/// merges the commit clock); a refused claim ends the attempt with the
	/// deadline's answer, having proposed and resumed nothing.
	async fn coordinate(
		&self,
		namespace: ParentNamespace,
		meta: &TableWriteRequestMeta,
		batch: &RecordBatch,
		gate: &AttemptGate,
		dispatch: Option<&CtasDispatch>,
		attempt: &AttemptTrace<'_>,
		cut: Option<crate::consensus::decisions::conflicts::ReadCut>,
	) -> Settled {
		use crate::consensus::decisions::DecisionRefusal;
		use crate::network::update_fence::WriteRefusal;
		let stalled = Settled::Indeterminate(WriteStatus::WRITE_STALLED);
		let (Some(proposals), Some(signer)) = (
			self.decisions.proposals.clone(),
			self.decisions.signer.clone(),
		) else {
			return Settled::Refused(WriteStatus::INTERNAL_ERROR);
		};
		let (tenant, table, generation) =
			(meta.tenant_id, meta.table_object_id, meta.schema_generation);
		// Wendelon ADR 0120 D6: an authenticated CTAS chunk dispatch may use its
		// chain's private descriptor, and only after the applied chain proves the
		// credential; every other write sees the public lookup, which hides
		// provisional ids.
		let credential =
			dispatch.map(|dispatch| (dispatch.op, *blake3::hash(&dispatch.secret).as_bytes()));
		let key_uuid = meta.parent_write_id.client_uuid;
		let lookup = || {
			self.state_machine
				.read_state(move |state| match credential {
					None => super::child_writes::table_descriptor(state, tenant, table, generation)
						.map(|descriptor| (descriptor, None)),
					Some((op, owner)) => super::child_writes::ctas_dispatch_descriptor(
						state, tenant, table, generation, op, key_uuid, owner,
					)
					.map(|(descriptor, declared)| (descriptor, Some(declared))),
				})
		};
		let mut found = lookup().await;
		if found.is_none() {
			// This coordinator may not yet have applied the CREATE, the ALTER or
			// the Begin the leader answered (DC-404): a second look once it has
			// caught up. Absent after that is absent; a cut that fails is no answer.
			if !self.caught_up(&proposals).await {
				return stalled;
			}
			found = lookup().await;
		}
		let Some((descriptor, declared)) = found else {
			// A chunk whose credential does not prove the owner of a chain over
			// this table and key, at a cut after its caller's Begin, is not the
			// owner's; nothing is reserved.
			return Settled::Refused(if credential.is_some() {
				WriteStatus::AUTHORIZATION_FAILED
			} else {
				WriteStatus::INTERNAL_ERROR
			});
		};
		if cut.is_some() && !crate::consensus::decisions::conflicts::eligible(&descriptor) {
			return Settled::Refused(WriteStatus::INTERNAL_ERROR);
		}
		let key = ParentKey {
			tenant,
			namespace,
			client_uuid: meta.parent_write_id.client_uuid,
			sequence_no: meta.parent_write_id.sequence_no,
		};
		// The request's identity, rows and positions: none depends on the HLC.
		let Ok(probe) =
			child_request_meta(&key, table, generation, batch.num_rows(), meta.client_hlc)
		else {
			return Settled::Refused(WriteStatus::INTERNAL_ERROR);
		};
		// Wendelon ADR 0119: an append-only table's rows are keyed by their
		// ordinals in this request.
		let ordinals: Vec<u32> = (0..batch.num_rows()).map(|row| row as u32).collect();
		let keys = super::child_writes::RowKeys::of_request(&descriptor, &ordinals);
		let Ok((_, manifest)) = super::child_writes::child_versions_keyed(
			&probe,
			batch,
			&descriptor,
			meta.client_hlc,
			keys,
		) else {
			return Settled::Refused(WriteStatus::INTERNAL_ERROR);
		};
		let digest = crate::consensus::decisions::conflicts::request_digest(
			request_digest(tenant, &descriptor, &manifest),
			cut,
		);
		// Wendelon ADR 0120 D4: a chunk is bound to its immutable declaration
		// before any Reserve. An undeclared sequence can never be admitted; a
		// declared one with other rows conflicts with the key's declared content.
		if let Some(declared) = &declared {
			match declared
				.iter()
				.find(|chunk| chunk.sequence_no == key.sequence_no)
			{
				None => return Settled::KnownNotCommitted(None),
				Some(chunk)
					if chunk.request_digest != digest
						|| chunk.rows as usize != batch.num_rows() =>
				{
					return Settled::Refused(WriteStatus::WRITE_KEY_CONFLICT);
				}
				Some(_) => {}
			}
		}
		let Ok(admission) =
			super::child_writes::keyed_admission(&probe, batch, &descriptor, meta.client_hlc, keys)
		else {
			return Settled::Refused(WriteStatus::INTERNAL_ERROR);
		};
		let Ok(positions) = admission
			.localities
			.iter()
			.map(|locality| row_position(&descriptor, *locality))
			.collect::<std::io::Result<Vec<_>>>()
		else {
			return Settled::Refused(WriteStatus::INTERNAL_ERROR);
		};
		// The record decides. Lookup first, with no clock and no current
		// authority before it; after any Reserve answer, look up again and act
		// only on the recorded claim, never on a locally built one.
		let mut reserved_once = false;
		// Wendelon ADR 0120: a CTAS chunk saw its chain leave Dispatching after an
		// absent lookup; its key is then looked up once more (below).
		let mut phase_closed = false;
		// This attempt's claim of its gate, once it has one.
		let mut owned: Option<OwnedAttempt> = None;
		// Wendelon ADR 0156 D6: a fresh table write's unservable-schema check, at most once
		// safe; once unsafe, one ordered relookup, and a second eligible absence refuses.
		let mut schema_safe = !matches!(namespace, ParentNamespace::Table(_));
		let mut schema_unservable = false;
		let positions = &positions;
		let (claim, rsv, child_rows, owned) = loop {
			let lookup = proposals
				.lookup(LookupRequest {
					key,
					request_digest: digest,
					sent_ms: proposals.now_ms(),
				})
				.await;
			attempt.looked_up();
			match lookup {
				LookupResponse::Found(Lookup::Recorded { record }) => match record.status {
					ParentStatus::Accepted { dec } => {
						return Settled::Committed {
							dec,
							commit_hlc: record.claim.commit_hlc,
						};
					}
					ParentStatus::Refused { cause, .. } => {
						return Settled::KnownNotCommitted(Some(WriteRefusal::Recorded(cause)));
					}
					// A body never carries a noop status.
					ParentStatus::Noop { .. } => {
						return attempt.stall(Site::ResumeNoop, || StallAnswer::RECORDED);
					}
					ParentStatus::Reserved => {
						// Only the recorded coordinator drives a Reserved parent.
						let Some((coordinator, lineage)) = record
							.claim
							.children
							.get(usize::from(record.claim.coordinator))
							.map(|child| (child.holder, child.lineage))
						else {
							return attempt
								.stall(Site::ResumeNoCoordinatorChild, || StallAnswer::RECORDED);
						};
						if coordinator.node != signer.signer.node {
							// ADR 0729: only while its recorded lineage is open and
							// leased; otherwise a stall until the refusal is recorded.
							return match self
								.route_for_recorded_coordinator(lineage, coordinator)
								.await
							{
								Some(route) => {
									diag!("resume: redirect to recorded coordinator {}", route.id);
									Settled::Redirect(route)
								}
								None => {
									attempt.stall(Site::ResumeUnroutable, || StallAnswer::RECORDED)
								}
							};
						}
						let open = self
							.state_machine
							.read_state(move |state| {
								crate::consensus::decisions::lineage_is_open(
									state,
									lineage,
									coordinator,
								)
							})
							.await;
						if coordinator != signer.signer || !open {
							// The reserving coordinator's authority has ended; recorded
							// closure and Resolve settle it.
							return attempt
								.stall(Site::ResumeAuthorityEnded, || StallAnswer::RECORDED);
						}
						let Some(rows) = rows_of_claim(&record.claim, positions) else {
							return Settled::Refused(WriteStatus::WRITE_KEY_CONFLICT);
						};
						// The resume boundary: the last reads are done and nothing is
						// awaited between this claim and the resumed work. An attempt
						// that reserved above already owns its gate.
						let Some(owned) = owned.take().or_else(|| gate.claim()) else {
							return Settled::Deadline;
						};
						break (record.claim, record.rsv, rows, owned);
					}
				},
				LookupResponse::Found(Lookup::Absent {
					eligible: true,
					commit_high,
				}) if !reserved_once => {
					#[cfg(test)]
					self.decisions
						.pause_at(super::child_writes::PauseStage::AfterAbsent)
						.await;
					// Wendelon ADR 0156 D6: before the CTAS phase read, the claim and any
					// Reserve. The absent lookup and the check are two observations: a copy
					// of this request may have reserved or committed between them, so an
					// unsafe table is looked up once more, ordered after the check, and its
					// record answered by the arms above. Absent again, this attempt is
					// refused, having staged and proposed nothing.
					if schema_unservable {
						diag!("schema: still absent after the relookup; refused");
						return Settled::Refused(WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE);
					}
					if !schema_safe {
						match self
							.table_schema_unservable_at_cut(&proposals, tenant, table)
							.await
						{
							Err(()) => return stalled,
							Ok(None) => schema_safe = true,
							Ok(Some(reason)) => {
								diag!("schema: unservable at the cut: {reason}");
								#[cfg(test)]
								self.decisions
									.pause_at(
										super::child_writes::PauseStage::AfterSchemaUnservable,
									)
									.await;
								schema_unservable = true;
								continue;
							}
						}
					}
					// Wendelon ADR 0120 D7: a chain that left Dispatching admits no new
					// chunk (the reducer refuses it too); recorded chunks replay above.
					if let Some((op, _)) = credential {
						let dispatching = self
							.state_machine
							.read_state(move |state| {
								state
									.decisions
									.as_ref()
									.and_then(|decisions| decisions.ctas().chain(tenant, op))
									.is_some_and(|chain| {
										chain.phase
											== crate::consensus::decisions::ctas::CtasPhase::Dispatching
									})
							})
							.await;
						if !dispatching {
							// The absent lookup and this phase read are two
							// observations: the key may have been decided between
							// them (another dispatch of it, then Publish). One
							// leader lookup ordered after this read resolves it
							// through the arms above. Absent again, after the one-way
							// fence, is a definitive refusal: nothing is proposed.
							if phase_closed {
								return Settled::KnownNotCommitted(None);
							}
							phase_closed = true;
							continue;
						}
					}
					// ADR 0729: above the floor of every lineage the claim binds, so
					// its versions order after everything reserved before those
					// generations began. Read from applied state before stamping.
					let floor_positions = positions.to_vec();
					let floor_ms = self
						.state_machine
						.read_state(move |state| tenure_floor(state, &floor_positions))
						.await;
					// Wendelon ADR 0157 D3: and strictly above every commit reserved before the
					// absent answer this claim acts on, whichever node stamped it. A clock that
					// cannot say so proposes nothing.
					let Some(commit_hlc) = self
						.hlc
						.merge_above(above_floor(meta.client_hlc, floor_ms), commit_high)
					else {
						diag!("claim: no commit HLC above {commit_high:?}");
						return attempt.stall(Site::ClaimStamp, || StallAnswer::STATE);
					};
					let local = signer.signer;
					let claim_descriptor = descriptor.clone();
					// Wendelon ADR 0149: the facts under the state guard, the rows after it.
					let facts = self
						.state_machine
						.read_state(move |state| claim_facts(state, local, key, positions))
						.await;
					let built = facts.and_then(|facts| {
						#[cfg(test)]
						let seen = facts.seen.clone();
						let built = build_claim_rows(
							facts,
							key,
							digest,
							&claim_descriptor,
							batch,
							commit_hlc,
						)
						.map(|mut c| {
							c.read_cut = cut;
							c
						});
						#[cfg(test)]
						crate::consensus::decisions::verifier_reserve_witness::selected(
							&seen,
							built.as_ref().ok(),
						);
						built
					});
					let built = match built {
						Ok(built) => built,
						// ADR 0729: no hint to a holder whose applied lease has
						// lapsed; the range's authority is unavailable until it
						// renews or a replica takes over. Retryable, names no node.
						Err(ClaimStop::Settled(Settled::Redirect(holder))) => {
							// Re-read for this request's own range: the lineage may
							// have moved since `claim_facts` read it.
							let Some(first) = positions.first().copied() else {
								return attempt.stall(Site::ClaimNoPosition, || StallAnswer::STATE);
							};
							return match self.route_for_position(first).await {
								Some(route) => {
									diag!(
										"build_claim: redirect to {} (was {})",
										route.id,
										holder.id
									);
									Settled::Redirect(route)
								}
								None => {
									diag!(
										"build_claim: range authority at {} unavailable",
										holder.id
									);
									attempt
										.stall(Site::ClaimRangeUnavailable, || StallAnswer::STATE)
								}
							};
						}
						Err(ClaimStop::Stalled(check)) => {
							diag!("build_claim: stalled at {check:?}");
							return attempt.stall(Site::of_claim(check), || StallAnswer::STATE);
						}
						Err(ClaimStop::Settled(settled)) => {
							diag!("build_claim: {settled:?}");
							return settled;
						}
					};
					// Wendelon ADR 0119 D5: before any reservation, every child's
					// sections fit their frame bound; an oversize write is refused
					// whole, with nothing reserved.
					// Test-only: a CTAS chunk held after its phase check and its built
					// claim, before its Reserve (nothing remains but the proposal).
					#[cfg(test)]
					if credential.is_some() {
						self.decisions
							.pause_at(super::child_writes::PauseStage::AfterCtasPhase)
							.await;
					}
					if !child_sections_fit(&built, &descriptor, batch, positions) {
						return Settled::Refused(WriteStatus::PAYLOAD_TOO_LARGE);
					}
					if !claim_fits(&built) {
						return Settled::Refused(WriteStatus::PAYLOAD_TOO_LARGE);
					}
					let claim = crate::consensus::decisions::evidence::sign(
						&signer.key,
						built,
						signer.signer,
					);
					#[cfg(test)]
					if crate::consensus::decisions::verifier_reserve_witness::watching_attempt() {
						self.decisions
							.pause_at(super::child_writes::PauseStage::VerifierBeforeReserve)
							.await;
					}
					#[cfg(test)]
					self.decisions
						.pause_at(super::child_writes::PauseStage::StampedBeforeReserve)
						.await;
					// The Reserve boundary: nothing is awaited between this claim
					// and the proposal's first poll.
					let Some(claimed) = gate.claim() else {
						return Settled::Deadline;
					};
					// Capture the signed claim only after the attempt owns the proposal.
					#[cfg(test)]
					crate::consensus::decisions::reserve_witness::record_claim_floor(
						claim.body.key,
						crate::consensus::decisions::reserve_witness::ClaimFloor {
							coordinator: self.local_node.id,
							commit_hlc: claim.body.commit_hlc,
							client_hlc: meta.client_hlc,
							floor_ms,
						},
					);
					#[cfg(test)]
					crate::consensus::decisions::verifier_reserve_witness::submitted(&claim);
					let reserve = ForwardedDecision::Reserve { claim };
					let reserved = propose_owned(&proposals, &claimed, reserve).await;
					#[cfg(test)]
					crate::consensus::decisions::verifier_reserve_witness::answered(&reserved);
					owned = Some(claimed);
					match reserved {
						ProposalResponse::Applied {
							outcome:
								ProposalOutcome::Decision(DecisionResult::Refused(
									why @ (DecisionRefusal::BelowRequestedReplication { .. }
									| DecisionRefusal::PlacementBound { .. }),
								)),
							..
						} => return Settled::KnownNotCommitted(WriteRefusal::placement(why)),
						// Final: a drop's fence goes only with the table. A write that was
						// decided before the drop is answered from its record, not here.
						ProposalResponse::Applied {
							outcome:
								ProposalOutcome::Decision(DecisionResult::Refused(
									DecisionRefusal::TableUnavailable,
								)),
							..
						} => return Settled::Refused(WriteStatus::INTERNAL_ERROR),
						ProposalResponse::Applied {
							outcome: ProposalOutcome::Decision(DecisionResult::Refused(why)),
							..
						} if cut.is_some()
							&& matches!(
								why,
								DecisionRefusal::CutExpired
									| DecisionRefusal::StaleSchemaCut
									| DecisionRefusal::Conflict
							) =>
						{
							return match why {
								DecisionRefusal::CutExpired => Settled::KnownNotCommitted(Some(
									WriteRefusal::ReserveCutExpired,
								)),
								DecisionRefusal::StaleSchemaCut => Settled::KnownNotCommitted(
									Some(WriteRefusal::ReserveTableChanged),
								),
								_ => Settled::Refused(WriteStatus::WRITE_KEY_CONFLICT),
							};
						}
						// A fresh reservation, a duplicate of a racing one, or one already
						// terminal: in every case the record, read again, decides.
						ProposalResponse::Applied {
							outcome:
								ProposalOutcome::Decision(
									DecisionResult::Reserved { .. }
									| DecisionResult::Terminal { .. },
								),
							..
						} => {
							#[cfg(test)]
							self.decisions
								.pause_at(super::child_writes::PauseStage::AfterReserve)
								.await;
							reserved_once = true;
						}
						// Wendelon ADR 0120 D4: a CTAS chunk outside its chain's
						// declaration or phase is refused for good (the declaration
						// never changes, and a chain leaves Dispatching once); nothing
						// was reserved.
						ProposalResponse::Applied {
							outcome:
								ProposalOutcome::Decision(DecisionResult::Refused(
									crate::consensus::decisions::DecisionRefusal::Ctas(refusal),
								)),
							..
						} => {
							diag!("reserve: CTAS refusal {refusal:?}");
							return Settled::KnownNotCommitted(None);
						}
						other => {
							diag!("reserve: {other:?}");
							self.decisions.malformed.note(key, &other);
							return attempt
								.stall(Site::Reserve, || StallAnswer::of_proposal(&other));
						}
					}
				}
				LookupResponse::Found(Lookup::Absent {
					eligible: false, ..
				}) => {
					return Settled::Indeterminate(WriteStatus::WRITE_OPERATION_EXPIRED);
				}
				// Wendelon ADR 0123 D3: an erased record's live key answers its actual
				// terminal outcome, as its retained body did; never a fresh admission.
				LookupResponse::Found(Lookup::Settled { settlement, .. }) => {
					use crate::consensus::decisions::Settlement as Receipt;
					return match settlement {
						Receipt::Accepted {
							dec, commit_hlc, ..
						} => Settled::Committed { dec, commit_hlc },
						Receipt::Refused { cause, .. } => {
							Settled::KnownNotCommitted(Some(WriteRefusal::Recorded(cause)))
						}
						// A write's digest never matches a delete's: a settled noop
						// under this key is another request.
						Receipt::Noop { .. } => Settled::Refused(WriteStatus::WRITE_KEY_CONFLICT),
					};
				}
				// A write's digest never matches a delete's: a recorded noop under
				// this key is another request.
				LookupResponse::Found(Lookup::Noop { .. } | Lookup::Conflict) => {
					return Settled::Refused(WriteStatus::WRITE_KEY_CONFLICT);
				}
				LookupResponse::Found(Lookup::InvalidIdentity) => {
					return Settled::Refused(WriteStatus::WRITE_IDENTITY_INVALID);
				}
				// Absent after this attempt reserved, or the lookup failed: unknown.
				other => {
					diag!("lookup: {other:?}");
					return attempt.stall(Site::Lookup, || StallAnswer::of_lookup(&other));
				}
			}
		};
		// Wendelon ADR 0126 D3: one absolute end for this attempt's discretionary waiting at its
		// local holders' own reads, shared by every child: an ordinary table write only (not KV, not
		// a CTAS chunk), and never past the caller's deadline.
		let retirement_wait =
			if matches!(namespace, ParentNamespace::Table(_)) && dispatch.is_none() {
				let cap = tokio::time::Instant::now()
					+ crate::storage::manager::tier_authority::HOLDER_RETIREMENT_WAIT;
				let end = gate.deadline().map_or(cap, |deadline| {
					cap.min(tokio::time::Instant::from_std(deadline))
				});
				RetirementWait::until(end)
			} else {
				RetirementWait::NONE
			};
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::BeforeChildren)
			.await;
		attempt.children_start(claim.children.len());
		let (acks, holder, lease) = self
			.write_children(
				&claim,
				rsv,
				&descriptor,
				batch,
				&child_rows,
				retirement_wait,
			)
			.await;
		attempt.children_end();
		let carried = acks.len();
		#[cfg(test)]
		self.decisions
			.pause_at(super::child_writes::PauseStage::BeforeFinalize)
			.await;
		// The gate already belongs to this attempt. Even if the caller has
		// received its deadline answer, send the first Finalize as before.
		let end = super::proof::proof_end(gate.deadline());
		let first = propose_owned(
			&proposals,
			&owned,
			ForwardedDecision::Finalize {
				key: claim.key,
				request_digest: claim.request_digest,
				acks: acks.clone(),
				verdicts: Vec::new(),
			},
		)
		.await;
		let Some(finalized) = self
			.continue_finalize(&proposals, &claim, rsv, acks, end, first)
			.await
		else {
			return Settled::Deadline;
		};
		match finalized {
			ProposalResponse::Applied {
				outcome:
					ProposalOutcome::Decision(DecisionResult::Terminal {
						status: ParentStatus::Accepted { dec },
						..
					}),
				..
			} => Settled::Committed {
				dec,
				commit_hlc: claim.commit_hlc,
			},
			ProposalResponse::Applied {
				outcome:
					ProposalOutcome::Decision(DecisionResult::Terminal {
						status: ParentStatus::Refused { cause, .. },
						..
					}),
				..
			} => Settled::KnownNotCommitted(Some(WriteRefusal::Recorded(cause))),
			other => {
				diag!("finalize: {other:?} with {} acks", claim.children.len());
				attempt.stall_finalize(|| StallAnswer::of_proposal(&other), holder, carried, lease)
			}
		}
	}

	/// Each child written at its holder, which writes its own copy and gathers
	/// its plan's acknowledgements. Failures leave acknowledgements out; quorum
	/// is the reducer's to judge. A holder that let one child's deadline pass is
	/// sent no further child by this call: it costs one deadline, not one for
	/// each of its children.
	pub(super) async fn write_children(
		&self,
		claim: &Claim,
		rsv: u64,
		descriptor: &TableSchemaDescriptor,
		batch: &RecordBatch,
		child_rows: &[Vec<u32>],
		retirement_wait: RetirementWait,
	) -> (
		Vec<Signed<ChildAckBody>>,
		HolderSeen,
		Option<Box<super::lease_evidence::LeaseEvidence>>,
	) {
		let digest = crate::consensus::decisions::claim_digest(claim);
		let mut acks = Vec::new();
		let mut holder = HolderSeen::default();
		// Wendelon ADR 0127 D4: the lease evidence of the first recorded local refusal, if any.
		let mut lease = None;
		let mut silent = std::collections::HashSet::new();
		for (ordinal, (child, rows)) in claim.children.iter().zip(child_rows).enumerate() {
			if silent.contains(&child.holder.node) {
				tracing::debug!(
					rsv,
					ordinal,
					holder = child.holder.node,
					"child write not sent: its holder let an earlier child's deadline pass"
				);
				continue;
			}
			let Ok(sub) = arrow::compute::take_record_batch(
				batch,
				&arrow::array::UInt32Array::from(rows.clone()),
			) else {
				continue;
			};
			let Ok(rows_bytes) = crate::storage::multirow::encode_batch(&sub) else {
				continue;
			};
			let meta = ChildWriteMeta {
				rsv,
				ordinal: ordinal as u16,
				claim_digest: digest,
				schema_generation: descriptor.schema_generation,
			};
			// Wendelon ADR 0119 D5: an append-only write's child carries its rows'
			// original ordinals, in the frame's trailing section; a delete child
			// names its rows by identity and carries none.
			let trailing = Arc::new(
				if claim.operation == crate::consensus::decisions::Operation::Write
					&& matches!(
						descriptor.row_identity_policy,
						crate::schema::RowIdentityPolicy::AppendOnly
					) {
					super::child_writes::encode_ordinals(rows)
				} else {
					Vec::new()
				},
			);
			if child.holder.node == self.local_node.id {
				#[cfg(test)]
				self.decisions
					.pause_at(super::child_writes::PauseStage::BeforeHolderWrite)
					.await;
				let sink = self.lease_evidence_sink((child.range_start, child.range_end));
				match self
					.holder_write(
						self.local_node.id,
						meta,
						sub,
						Arc::new(rows_bytes),
						trailing,
						retirement_wait,
						sink.clone(),
					)
					.await
				{
					Ok(own) => {
						holder.acked = true;
						acks.extend(own);
					}
					Err(refusal) => {
						if holder.refused(&refusal) {
							lease = sink.and_then(|sink| sink.take());
						}
					}
				}
			} else if let Ok(meta_bytes) = postcard::to_stdvec(&meta) {
				let response = super::child_writes::send_child_frame_with_trailing(
					self.factory.clone(),
					self.pool.clone(),
					NodeId {
						id: child.holder.node,
						_reserved: 0,
					},
					super::child_writes::ChildRpc::Write,
					meta_bytes,
					Arc::new(rows_bytes),
					trailing,
				)
				.await;
				match response {
					Ok(super::child_writes::ChildWriteResponse::Acked(child_acks)) => {
						acks.extend(child_acks)
					}
					Err(error) if let_its_deadline_pass(&error) => {
						diag!("child {ordinal} at {}: {error}", child.holder.node);
						silent.insert(child.holder.node);
					}
					other => diag!("child {ordinal} at {}: {other:?}", child.holder.node),
				}
			}
		}
		(acks, holder, lease)
	}

	/// Wendelon ADR 0120 D6: an authenticated CTAS chunk write. The credential is
	/// checked against the applied chain before any digest work; the claim's
	/// digest is then checked against the declaration at Reserve.
	pub(super) async fn ctas_chunk_write(
		&self,
		meta: TableWriteRequestMeta,
		batch: RecordBatch,
		dispatch: &CtasDispatch,
		early: Option<EarlyAnswer>,
	) -> std::io::Result<TableWriteResponseMeta> {
		if self.decision_mode != crate::consensus::decision_mode::DecisionMode::ParentDecisions {
			return Err(std::io::Error::new(
				std::io::ErrorKind::Unsupported,
				"a CTAS chunk write needs the ParentDecisions authority",
			));
		}
		self.coordinate_table_write(meta, batch, early, Some(dispatch), None)
			.await
			.map(|(response, _)| response)
	}
}

#[cfg(test)]
impl WendelonDataServer {
	/// The holder of the lineage at a batch's first row's position, from this
	/// node's applied state, with no write: how a control picks a row whose
	/// primary is or is not a given node.
	pub(crate) async fn primary_for_test(
		&self,
		tenant: TenantId,
		descriptor: &TableSchemaDescriptor,
		batch: &RecordBatch,
	) -> Option<u32> {
		self.lineage_for_test(tenant, descriptor, batch)
			.await
			.map(|(_, lineage)| lineage.holder.id)
	}

	/// The lineage at a batch's first row's position and its range start, from
	/// this node's applied state, with no write.
	pub(crate) async fn lineage_for_test(
		&self,
		tenant: TenantId,
		descriptor: &TableSchemaDescriptor,
		batch: &RecordBatch,
	) -> Option<(u64, crate::consensus::decisions::Lineage)> {
		let hlc = self.merge_commit_hlc(HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		});
		let key = ParentKey {
			tenant,
			namespace: ParentNamespace::Table(descriptor.table_object_id),
			client_uuid: [0; 16],
			sequence_no: 1,
		};
		let meta = child_request_meta(
			&key,
			descriptor.table_object_id,
			descriptor.schema_generation,
			batch.num_rows(),
			hlc,
		)
		.ok()?;
		let admission = validate_table_write_request_batch(
			&meta,
			batch,
			descriptor,
			super::child_writes::writer_of(hlc),
			hlc,
		)
		.ok()?;
		let position = row_position(descriptor, *admission.localities.first()?).ok()?;
		self.state_machine
			.read_state(move |state| {
				state
					.decisions
					.as_ref()?
					.lineages()
					.range(..=position)
					.next_back()
					.filter(|(_, lineage)| position <= lineage.range_end)
					.map(|(start, lineage)| (*start, *lineage))
			})
			.await
	}

	/// A one-row batch's key identity and routing locality, as admission
	/// derives them.
	pub(crate) fn row_identity_and_locality_for_test(
		&self,
		tenant: TenantId,
		descriptor: &TableSchemaDescriptor,
		batch: &RecordBatch,
	) -> (Identity, Locality) {
		let hlc = self.merge_commit_hlc(HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		});
		let key = ParentKey {
			tenant,
			namespace: ParentNamespace::Table(descriptor.table_object_id),
			client_uuid: [0; 16],
			sequence_no: 1,
		};
		let meta = child_request_meta(
			&key,
			descriptor.table_object_id,
			descriptor.schema_generation,
			1,
			hlc,
		)
		.unwrap();
		let admission = validate_table_write_request_batch(
			&meta,
			batch,
			descriptor,
			super::child_writes::writer_of(hlc),
			hlc,
		)
		.unwrap();
		(admission.key_identities[0], admission.localities[0])
	}

	/// One table write attempt under a caller's deadline with nothing racing
	/// it: what the attempt's own claim points decide when the clock is past
	/// the deadline and no timer has run.
	pub(crate) async fn coordinate_until_for_test(
		&self,
		meta: TableWriteRequestMeta,
		batch: RecordBatch,
		deadline: std::time::Instant,
	) -> TableWriteResponseMeta {
		let settled = self
			.coordinate(
				ParentNamespace::Table(meta.table_object_id),
				&meta,
				&batch,
				&AttemptGate::until(Some(deadline)),
				None,
				&AttemptTrace::untraced(&meta),
				None,
			)
			.await;
		self.settled_response(&meta, settled)
	}

	pub(crate) async fn conditional_until_for_test(
		&self,
		meta: TableWriteRequestMeta,
		batch: RecordBatch,
		deadline: std::time::Instant,
		cut: crate::consensus::decisions::conflicts::ReadCut,
	) -> TableWriteResponseMeta {
		let settled = self
			.coordinate(
				ParentNamespace::Table(meta.table_object_id),
				&meta,
				&batch,
				&AttemptGate::until(Some(deadline)),
				None,
				&AttemptTrace::untraced(&meta),
				Some(cut),
			)
			.await;
		self.settled_response(&meta, settled)
	}

	pub(crate) async fn fence_for_test(&self) -> Option<u64> {
		let CutResponse::Cut(k) = self.decisions.proposals.as_ref()?.cut().await else {
			return None;
		};
		Some(k)
	}
	/// The node's table write, for in-crate cluster controls.
	pub(crate) async fn table_write_for_test(
		&self,
		meta: TableWriteRequestMeta,
		batch: RecordBatch,
	) -> std::io::Result<(TableWriteResponseMeta, Option<FinalizationMarker>)> {
		self.table_write(meta, batch).await
	}
}

#[cfg(test)]
#[path = "coordinator/tests.rs"]
mod tests;

/// Whether the encoded `claim` is within the bound at which Reserve refuses it as malformed.
fn claim_fits(claim: &Claim) -> bool {
	postcard::to_stdvec(claim)
		.is_ok_and(|bytes| bytes.len() as u64 <= crate::consensus::decisions::MAX_CLAIM_BYTES)
}

/// Wendelon ADR 0119 D5: whether every child of an append-only write fits the
/// frame's per-section bound ([`crate::network::core::MAX_SECTION_BYTES`]), on
/// the write and on a repair answer, before the claim is reserved. The write
/// frame carries the child's rows (encoded once here, as they will be sent) and
/// its ordinals (4 bytes each). A repair answer carries the same rows, as the
/// server concatenates them from storage, and their identities (32 bytes each);
/// its rows are bounded by [`super::child_writes::repair_rows_bound`] (flat
/// columns only, which `keyed_admission` requires). Any other table: `true`, its
/// contract unchanged.
pub(super) fn child_sections_fit(
	claim: &Claim,
	descriptor: &TableSchemaDescriptor,
	batch: &RecordBatch,
	positions: &[u64],
) -> bool {
	if !matches!(
		descriptor.row_identity_policy,
		crate::schema::RowIdentityPolicy::AppendOnly
	) {
		return true;
	}
	let bound = crate::network::core::MAX_SECTION_BYTES as usize;
	let Some(child_rows) = rows_of_claim(claim, positions) else {
		return false;
	};
	child_rows.iter().all(|rows| {
		let Ok(sub) = arrow::compute::take_record_batch(
			batch,
			&arrow::array::UInt32Array::from(rows.clone()),
		) else {
			return false;
		};
		let Ok(encoded) = crate::storage::multirow::encode_batch(&sub) else {
			return false;
		};
		let count = sub.num_rows();
		// Wendelon ADR 0119 D5: the repair answer, bounded by the write's own
		// encoding (flat columns only; `keyed_admission` refuses the rest).
		let repair_rows =
			super::child_writes::repair_rows_bound(encoded.len(), sub.num_columns(), count);
		let ordinals = count.checked_mul(4);
		let identities = count.checked_mul(32);
		encoded.len() <= bound
			&& ordinals.is_some_and(|bytes| bytes <= bound)
			&& repair_rows.is_some_and(|bytes| bytes <= bound)
			&& identities.is_some_and(|bytes| bytes <= bound)
	})
}

/// Wendelon ADR 0120 D6, DC-404: how long a coordinator waits to apply a cut before it judges
/// a table, a generation or a chain that it has not seen.
const CTAS_CATCH_UP: std::time::Duration = std::time::Duration::from_secs(5);

/// Wendelon ADR 0156 D6: how long a fresh table write waits for its unservable-schema cut
/// to be applied here before it answers stalled.
const SCHEMA_CHECK_CATCH_UP: std::time::Duration = std::time::Duration::from_secs(5);

/// Wendelon ADR 0120 D6: a CTAS chunk dispatch's credential: the operation and
/// the owner's secret. Its `Debug` never prints the secret.
#[derive(Clone)]
pub(crate) struct CtasDispatch {
	pub op: [u8; 16],
	pub secret: [u8; 32],
}

impl std::fmt::Debug for CtasDispatch {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("CtasDispatch")
			.field("op", &self.op)
			.field("secret", &"<redacted>")
			.finish()
	}
}

/// Wendelon ADR 0120 D2: the request digest a CTAS chunk's declaration names for
/// the chunk at `sequence_no` of operation `op` with rows `batch`: the digest the
/// coordinator computes for the same write (ADR 0119's canonical identities
/// and content, independent of the HLC and of row order within a stable batch).
pub fn ctas_chunk_request_digest(
	tenant: TenantId,
	descriptor: &TableSchemaDescriptor,
	op: [u8; 16],
	sequence_no: u64,
	batch: &RecordBatch,
) -> std::io::Result<[u8; 32]> {
	let key = ParentKey {
		tenant,
		namespace: ParentNamespace::Table(descriptor.table_object_id),
		client_uuid: op,
		sequence_no,
	};
	let hlc: crate::schema::HybridTimestamp = bytemuck::Zeroable::zeroed();
	let probe = child_request_meta(
		&key,
		descriptor.table_object_id,
		descriptor.schema_generation,
		batch.num_rows(),
		hlc,
	)?;
	let ordinals: Vec<u32> = (0..batch.num_rows() as u32).collect();
	let keys = super::child_writes::RowKeys::of_request(descriptor, &ordinals);
	let (_, manifest) = super::child_writes::child_versions_keyed(
		&probe, batch, descriptor, hlc, keys,
	)
	.map_err(|refusal| {
		std::io::Error::new(
			std::io::ErrorKind::InvalidInput,
			format!("a CTAS chunk's rows are not admissible: {refusal:?}"),
		)
	})?;
	Ok(request_digest(tenant, descriptor, &manifest))
}

/// [`ctas_chunk_request_digest`] for a key, in controls.
#[cfg(test)]
pub(crate) fn chunk_request_digest(
	tenant: TenantId,
	descriptor: &TableSchemaDescriptor,
	key: &ParentKey,
	batch: &RecordBatch,
) -> [u8; 32] {
	ctas_chunk_request_digest(tenant, descriptor, key.client_uuid, key.sequence_no, batch).unwrap()
}
