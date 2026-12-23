//! ADR 542 durable mutation replay, resolution, and response framing.

use super::*;

#[derive(Debug)]
pub(super) enum TableAdmissionError {
	Validation(TableWriteValidationError),
	Authority(std::io::Error),
}
impl From<TableWriteValidationError> for TableAdmissionError {
	fn from(error: TableWriteValidationError) -> Self {
		Self::Validation(error)
	}
}
impl From<std::io::Error> for TableAdmissionError {
	fn from(error: std::io::Error) -> Self {
		Self::Authority(error)
	}
}

/// Wendelon ADR 0113: how long a ParentDecisions resolve may spend reading the
/// leader's cut and applying through it before it answers UNAVAILABLE. Below
/// the client's whole-resolve budget, so a node's honest UNAVAILABLE arrives in
/// time to be counted.
pub(crate) const PD_RESOLVE_READ_BUDGET: std::time::Duration = std::time::Duration::from_secs(3);

impl WendelonDataServer {
	pub(super) async fn handle_outcome_request(
		&self,
		actor: &ActorIdentity,
		frame: &HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		if frame.meta.len() != std::mem::size_of::<MutationOutcomeRequestMeta>() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"MUTATION_OUTCOME_REQ meta width mismatch",
			));
		}
		let meta: MutationOutcomeRequestMeta = *bytemuck::from_bytes(&frame.meta);
		self.authorize_actor_for_data(actor, Some(meta.tenant_id), DataOperation::Read)?;
		let _admission = self
			.try_admit_data_request(actor, Some(meta.tenant_id), DataOperation::Read)?
			.map_err(|_| Error::new(ErrorKind::WouldBlock, "mutation resolution backpressured"))?;
		let response = self.resolve_mutation_outcome(meta).await?;
		Ok(Some(self.build_mutation_outcome_response_frame(
			frame.header.stream_id,
			response,
		)))
	}
	pub(super) async fn handle_mutation_outcome_pin_request(
		&self,
		actor: &ActorIdentity,
		frame: &HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		if frame.meta.len() != std::mem::size_of::<MutationOutcomePinRequestMeta>() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"MUTATION_OUTCOME_PIN_REQ meta width mismatch",
			));
		}
		let meta: MutationOutcomePinRequestMeta = *bytemuck::from_bytes(&frame.meta);
		self.authorize_actor_for_data(actor, Some(meta.tenant_id), DataOperation::Write)?;
		// Wendelon ADR 0113: ParentDecisions retains outcomes in its replicated
		// decisions, not by pin; a pin or acknowledge is unsupported, typed. An
		// unknown action is still invalid.
		let status = if self.parent_decisions()
			&& (meta.action == MutationOutcomePinAction::PIN
				|| meta.action == MutationOutcomePinAction::ACKNOWLEDGE)
		{
			MutationOutcomePinStatus::UNSUPPORTED
		} else if meta.action == MutationOutcomePinAction::PIN {
			match self
				.mutation_outcomes
				.pin(meta.operation_id, meta.tenant_id)
				.await
			{
				Ok(()) => MutationOutcomePinStatus::APPLIED,
				Err(error) if error.kind() == ErrorKind::WouldBlock => {
					MutationOutcomePinStatus::CAPACITY_EXHAUSTED
				}
				Err(error) => return Err(error),
			}
		} else if meta.action == MutationOutcomePinAction::ACKNOWLEDGE {
			self.mutation_outcomes
				.acknowledge_pin(meta.operation_id, meta.tenant_id)
				.await?;
			MutationOutcomePinStatus::APPLIED
		} else {
			MutationOutcomePinStatus::INVALID_ACTION
		};
		Ok(Some(self.build_mutation_outcome_pin_response_frame(
			frame.header.stream_id,
			MutationOutcomePinResponseMeta {
				status,
				_pad: [0; 7],
			},
		)))
	}

	/// Acquire the node-wide mutation slot before table admission or batch construction.
	/// A queue expiry precedes every durability action, so its commit knowledge is exact.
	pub(super) async fn acquire_table_mutation_permit(
		&self,
		meta: &TableWriteRequestMeta,
		clocks: WriteClocks,
	) -> std::io::Result<
		Result<OwnedSemaphorePermit, (TableWriteResponseMeta, Option<FinalizationMarker>)>,
	> {
		match acquire_mutation_work_permit(self.mutation_work_slots.clone(), clocks).await? {
			Ok(permit) => Ok(Ok(permit)),
			Err(expiry) => {
				let synthetic = table_write_synthetic_meta(meta, Identity::ZERO, 0);
				let write = mutation_expiry_response(
					&synthetic,
					expiry,
					MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
				);
				if let Some(kept) = self
					.record_mutation_outcome(
						meta.parent_write_id,
						meta.tenant_id,
						write,
						None,
						None,
						None,
					)
					.await?
				{
					let (write, trailing) = self.prior_write_answer(meta, kept)?;
					return Ok(Err((
						table_write_response(write, PbcRejectCode::NONE),
						trailing,
					)));
				}
				Ok(Err((
					table_write_response(write, PbcRejectCode::NONE),
					None,
				)))
			}
		}
	}

	pub(super) async fn acquire_delete_mutation_permit(
		&self,
		meta: &TableDeleteRowsRequestMeta,
		clocks: WriteClocks,
	) -> std::io::Result<
		Result<OwnedSemaphorePermit, (TableDeleteRowsResponseMeta, Option<FinalizationMarker>)>,
	> {
		match acquire_mutation_work_permit(self.mutation_work_slots.clone(), clocks).await? {
			Ok(permit) => Ok(Ok(permit)),
			Err(expiry) => {
				let synthetic = table_delete_synthetic_write_meta(meta, Identity::ZERO, 0);
				let write = mutation_expiry_response(
					&synthetic,
					expiry,
					MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
				);
				if let Some(kept) = self
					.record_mutation_outcome(
						meta.parent_write_id,
						meta.tenant_id,
						write,
						None,
						Some([0; 3]),
						None,
					)
					.await?
				{
					return Ok(Err(self.prior_delete_answer(meta, kept)?));
				}
				Ok(Err((
					table_delete_rows_response(write, 0, 0, 0, PbcRejectCode::NONE),
					None,
				)))
			}
		}
	}

	/// The last-attempt rule of a table write. Every answer of a table write
	/// that may be retryable passes through here, whichever entry produced it
	/// (the admission refusal, a coordinated write's early answer, the write's
	/// own result), so the mode distinction is made here and nowhere else.
	///
	/// Today: a retryable answer to a last attempt (`attempts_remaining == 1`)
	/// is rewritten to WRITE_ATTEMPTS_EXHAUSTED and recorded as the operation's
	/// durable outcome.
	///
	/// ParentDecisions: the answer goes out as it is, on the last attempt as on
	/// any other, and nothing is recorded. The parent record is the only
	/// durable outcome of a table write there, and a lookup is its replay; this
	/// node cannot tell from a redirect or an admission refusal whether the
	/// identity is reserved elsewhere. Exhaustion is the caller's summary of
	/// the answers it received, never a fact this node stores.
	pub(super) async fn finalize_table_write_attempt(
		&self,
		meta: TableWriteRequestMeta,
		mut response: TableWriteResponseMeta,
	) -> std::io::Result<TableWriteResponseMeta> {
		if self.decision_mode != crate::consensus::decision_mode::DecisionMode::Today {
			return Ok(response);
		}
		if meta.attempts_remaining() != 1 || !retryable_mutation_status(response.write.status) {
			return Ok(response);
		}
		let knowledge = if response.write.status == WriteStatus::FINALIZATION_PENDING {
			MutationCommitKnowledge::INDETERMINATE
		} else {
			MutationCommitKnowledge::KNOWN_NOT_COMMITTED
		};
		response.write.status = WriteStatus::WRITE_ATTEMPTS_EXHAUSTED;
		response.write = response
			.write
			.with_mutation_outcome(knowledge, MutationStopReason::ATTEMPT_EXHAUSTION);
		if let Some(kept) = self
			.record_mutation_outcome(
				meta.parent_write_id,
				meta.tenant_id,
				response.write,
				None,
				None,
				None,
			)
			.await?
		{
			return Ok(table_write_response(
				self.prior_write_answer(&meta, kept)?.0,
				PbcRejectCode::NONE,
			));
		}
		Ok(response)
	}

	/// The last-attempt rule of a table delete: the write's rule, mode distinction
	/// included (ADR 0732). A ParentDecisions node cannot tell from a retryable answer
	/// whether the identity is reserved elsewhere, so the answer goes out as it is and
	/// nothing is recorded; it never turns "unknown" into "known not committed".
	pub(super) async fn finalize_table_delete_attempt(
		&self,
		meta: TableDeleteRowsRequestMeta,
		mut response: TableDeleteRowsResponseMeta,
	) -> std::io::Result<TableDeleteRowsResponseMeta> {
		if self.decision_mode != crate::consensus::decision_mode::DecisionMode::Today {
			return Ok(response);
		}
		if meta.attempts_remaining() != 1 || !retryable_mutation_status(response.write.status) {
			return Ok(response);
		}
		let knowledge = if response.write.status == WriteStatus::FINALIZATION_PENDING {
			MutationCommitKnowledge::INDETERMINATE
		} else {
			MutationCommitKnowledge::KNOWN_NOT_COMMITTED
		};
		response.write.status = WriteStatus::WRITE_ATTEMPTS_EXHAUSTED;
		response.write = response
			.write
			.with_mutation_outcome(knowledge, MutationStopReason::ATTEMPT_EXHAUSTION);
		if let Some(kept) = self
			.record_mutation_outcome(
				meta.parent_write_id,
				meta.tenant_id,
				response.write,
				None,
				Some([
					response.deleted_count,
					response.already_deleted_count,
					response.not_found_count,
				]),
				None,
			)
			.await?
		{
			return Ok(self.prior_delete_answer(&meta, kept)?.0);
		}
		Ok(response)
	}

	pub(super) async fn complete_pending_finalization(
		&self,
		record: &PendingFinalizationRecord,
		resolution: PendingFinalizationResolution,
		delete_counts_hint: Option<[u32; 3]>,
	) -> std::io::Result<(WriteResponseMeta, Option<FinalizationMarker>)> {
		let marker = match resolution {
			PendingFinalizationResolution::CommittedNow(marker) => {
				self.note_committed_write(
					record.finalization.tenant_id,
					record.finalization.charged_bytes,
				);
				marker
			}
			PendingFinalizationResolution::ObservedApplied(marker) => marker,
		};
		let (response, trailing) = self.committed_response_for(record, marker);
		let delete_counts = match delete_counts_hint {
			Some(counts) => Some(counts),
			None => self.pending_finalizations.delete_counts(record.id).await?,
		};
		// Persist the terminal outcome before deleting the pending witness. A crash
		// can therefore leave both records, never a window containing neither.
		self.record_completed_outcome(
			record.write_id,
			record.finalization.tenant_id,
			response,
			trailing,
			delete_counts,
			FinalizationIdentity::of(&record.finalization),
		)
		.await?;
		let outcome = WriteOutcome::FinalizationCommitted { response, trailing };
		self.idempotency.insert(
			Self::idempotency_key_for(record.finalization.tenant_id, record.write_id),
			CachedWriteOutcome::new(outcome),
		);
		self.retire_pending_witness(record).await;
		Ok((response, trailing))
	}

	/// Remove a pending witness whose terminal outcome is durable: the cleanup that
	/// ends a completion, and that a consumer applies to a witness it proves final.
	pub(super) async fn retire_pending_witness(&self, record: &PendingFinalizationRecord) {
		self.cdc_release_pending_finalization(record.id).await;
		if let Err(err) = self.pending_finalizations.remove(record.id).await {
			tracing::warn!(
				pending_id = %format_bytes_hex(record.id.as_bytes()),
				error = %err,
				"failed to remove reconciled pending finalization"
			);
		} else {
			self.refresh_pending_finalization_backlog_metric();
		}
	}

	/// Record the operation's terminal outcome. `identity` is the finalization this
	/// outcome completed (ADR 0153): every writer states it. A completion, or a writer
	/// that records again what a completion in the same attempt recorded, passes it;
	/// a writer with no finalization behind its outcome passes `None`, which also
	/// clears any identity a replaced outcome carried.
	/// Record an attempt's own outcome of the operation (ADR 0153 D8), only where the
	/// operation is still open: the key is classified as `resolve` classifies it, in the
	/// same transaction. A committed outcome another attempt (or this attempt's own
	/// completion) recorded first is kept, with its counts and identity; an expired
	/// operation stays expired. Either is returned for the caller to answer with, through
	/// `prior_write_answer` or `prior_delete_answer`. `identity` is `Some` only where the
	/// attempt's own completion recorded it; a writer with no finalization behind its
	/// outcome passes `None`.
	pub(super) async fn record_mutation_outcome(
		&self,
		write_id: crate::schema::ClientWriteId,
		tenant_id: TenantId,
		response: WriteResponseMeta,
		finalization: Option<FinalizationMarker>,
		delete_counts: Option<[u32; 3]>,
		identity: Option<FinalizationIdentity>,
	) -> std::io::Result<Option<PriorOutcome>> {
		self.mutation_outcomes
			.upsert_attempt_outcome(
				DurableMutationOutcome::new(
					write_id,
					tenant_id,
					response,
					finalization,
					delete_counts,
				),
				identity,
			)
			.await
	}

	/// Record a completion: the outcome of the finalization `identity` names. It replaces
	/// whatever the key holds. D2 and D3a keep a stale completion from reaching here.
	pub(super) async fn record_completed_outcome(
		&self,
		write_id: crate::schema::ClientWriteId,
		tenant_id: TenantId,
		response: WriteResponseMeta,
		finalization: Option<FinalizationMarker>,
		delete_counts: Option<[u32; 3]>,
		identity: FinalizationIdentity,
	) -> std::io::Result<()> {
		self.mutation_outcomes
			.upsert(
				DurableMutationOutcome::new(
					write_id,
					tenant_id,
					response,
					finalization,
					delete_counts,
				),
				Some(identity),
			)
			.await
	}

	/// A write's answer when its own outcome yielded to `prior` (D8): what the durable
	/// replay answers for it now.
	pub(super) fn prior_write_answer(
		&self,
		meta: &TableWriteRequestMeta,
		prior: PriorOutcome,
	) -> std::io::Result<(WriteResponseMeta, Option<FinalizationMarker>)> {
		match prior {
			PriorOutcome::Committed(outcome) => stored_write_replay(&outcome),
			PriorOutcome::Expired => Ok((self.expired_write_response(meta), None)),
		}
	}

	/// A delete's answer when its own outcome yielded to `prior` (D8): what the durable
	/// replay answers for it now.
	pub(super) fn prior_delete_answer(
		&self,
		meta: &TableDeleteRowsRequestMeta,
		prior: PriorOutcome,
	) -> std::io::Result<(TableDeleteRowsResponseMeta, Option<FinalizationMarker>)> {
		match prior {
			PriorOutcome::Committed(outcome) => stored_delete_replay(&outcome),
			PriorOutcome::Expired => Ok((self.expired_delete_response(meta), None)),
		}
	}

	/// The answer for an operation whose outcome has expired.
	fn expired_write_response(&self, meta: &TableWriteRequestMeta) -> WriteResponseMeta {
		let synthetic = table_write_synthetic_meta(meta, Identity::ZERO, 0);
		error_response(
			&synthetic,
			WriteStatus::WRITE_OPERATION_EXPIRED,
			self.local_node,
		)
		.with_mutation_outcome(
			MutationCommitKnowledge::INDETERMINATE,
			MutationStopReason::NONE,
		)
	}

	/// The answer for a delete whose outcome has expired.
	fn expired_delete_response(
		&self,
		meta: &TableDeleteRowsRequestMeta,
	) -> TableDeleteRowsResponseMeta {
		let synthetic = table_delete_synthetic_write_meta(meta, Identity::ZERO, 0);
		let write = error_response(
			&synthetic,
			WriteStatus::WRITE_OPERATION_EXPIRED,
			self.local_node,
		)
		.with_mutation_outcome(
			MutationCommitKnowledge::INDETERMINATE,
			MutationStopReason::NONE,
		);
		table_delete_rows_response(write, 0, 0, 0, PbcRejectCode::NONE)
	}

	pub(super) async fn durable_mutation_replay(
		&self,
		meta: &TableWriteRequestMeta,
	) -> std::io::Result<Option<(WriteResponseMeta, Option<FinalizationMarker>)>> {
		match self
			.mutation_outcomes
			.resolve(meta.parent_write_id, meta.tenant_id)
			.await?
		{
			MutationResolution::Present(outcome, _) => Ok(Some(stored_write_replay(&outcome)?)),
			MutationResolution::Expired => Ok(Some((self.expired_write_response(meta), None))),
			MutationResolution::Unknown => Ok(None),
		}
	}

	pub(super) async fn durable_delete_replay(
		&self,
		meta: &TableDeleteRowsRequestMeta,
	) -> std::io::Result<Option<(TableDeleteRowsResponseMeta, Option<FinalizationMarker>)>> {
		match self
			.mutation_outcomes
			.resolve(meta.parent_write_id, meta.tenant_id)
			.await?
		{
			MutationResolution::Present(outcome, _) => Ok(Some(stored_delete_replay(&outcome)?)),
			MutationResolution::Expired => Ok(Some((self.expired_delete_response(meta), None))),
			MutationResolution::Unknown => Ok(None),
		}
	}

	pub(super) async fn resolve_mutation_outcome(
		&self,
		meta: MutationOutcomeRequestMeta,
	) -> std::io::Result<MutationOutcomeResponseMeta> {
		if self.parent_decisions() {
			return Ok(self.resolve_parent_decisions_outcome(meta).await);
		}
		match self
			.mutation_outcomes
			.resolve(meta.operation_id, meta.tenant_id)
			.await?
		{
			MutationResolution::Present(outcome, _) => {
				let counts = outcome.delete_counts.unwrap_or([0; 3]);
				Ok(MutationOutcomeResponseMeta {
					write: outcome.response()?,
					deleted_count: counts[0],
					already_deleted_count: counts[1],
					not_found_count: counts[2],
					resolution: MutationResolutionStatus::PRESENT,
					operation_kind: if outcome.delete_counts.is_some() {
						MutationOperationKind::DELETE
					} else {
						MutationOperationKind::WRITE
					},
					_pad: [0; 2],
				})
			}
			MutationResolution::Expired => Ok(MutationOutcomeResponseMeta {
				write: self.mutation_resolution_response(
					meta.operation_id,
					WriteStatus::WRITE_OPERATION_EXPIRED,
				),
				deleted_count: 0,
				already_deleted_count: 0,
				not_found_count: 0,
				resolution: MutationResolutionStatus::EXPIRED,
				operation_kind: MutationOperationKind::WRITE,
				_pad: [0; 2],
			}),
			MutationResolution::Unknown => {
				if let Some(record) = self
					.pending_finalizations
					.find_by_write_id(meta.tenant_id, meta.operation_id)
					.await?
					.filter(|record| record.finalization.tenant_id == meta.tenant_id)
				{
					let delete_counts = self.pending_finalizations.delete_counts(record.id).await?;
					let counts = delete_counts.unwrap_or([0; 3]);
					return Ok(MutationOutcomeResponseMeta {
						write: self
							.recoverable_pending_response(
								record.write_id,
								record.finalization.marker.epoch,
								record.finalization.marker.commit_hlc,
							)
							.with_mutation_outcome(
								MutationCommitKnowledge::INDETERMINATE,
								MutationStopReason::NONE,
							),
						deleted_count: counts[0],
						already_deleted_count: counts[1],
						not_found_count: counts[2],
						resolution: MutationResolutionStatus::PRESENT,
						operation_kind: if delete_counts.is_some() {
							MutationOperationKind::DELETE
						} else {
							MutationOperationKind::WRITE
						},
						_pad: [0; 2],
					});
				}
				Ok(MutationOutcomeResponseMeta {
					write: self.mutation_resolution_response(
						meta.operation_id,
						WriteStatus::WRITE_OPERATION_UNKNOWN,
					),
					deleted_count: 0,
					already_deleted_count: 0,
					not_found_count: 0,
					resolution: MutationResolutionStatus::UNKNOWN,
					operation_kind: MutationOperationKind::WRITE,
					_pad: [0; 2],
				})
			}
		}
	}

	/// Wendelon ADR 0113: a table operation's outcome under ParentDecisions, read
	/// linearizably at THIS node: the leader's committed cut (a compact index, the
	/// existing DECISION_CUT exchange), this node's state applied through it, then the
	/// applied decisions by the identity alone. Every node so answers the same. A cut
	/// or apply that does not complete answers UNAVAILABLE: never UNKNOWN, EXPIRED or
	/// not-committed.
	async fn resolve_parent_decisions_outcome(
		&self,
		meta: MutationOutcomeRequestMeta,
	) -> MutationOutcomeResponseMeta {
		use crate::consensus::decisions::TableResolution;
		let id = meta.operation_id;
		let answer = |write: WriteResponseMeta,
		              resolution: MutationResolutionStatus,
		              delete: bool,
		              counts: [u32; 3]| MutationOutcomeResponseMeta {
			write,
			deleted_count: counts[0],
			already_deleted_count: counts[1],
			not_found_count: counts[2],
			resolution,
			operation_kind: if delete {
				MutationOperationKind::DELETE
			} else {
				MutationOperationKind::WRITE
			},
			_pad: [0; 2],
		};
		// A pending or refused delete's selection had no effect (yet, or ever):
		// its kind says so, and it carries no counts.
		let uncounted = |mut answer: MutationOutcomeResponseMeta| {
			if answer.operation_kind == MutationOperationKind::DELETE {
				answer.operation_kind = MutationOperationKind::DELETE_UNCOUNTED;
			}
			answer
		};
		let unavailable = || {
			answer(
				self.mutation_resolution_response(id, WriteStatus::WRITE_STALLED)
					.with_mutation_outcome(
						MutationCommitKnowledge::INDETERMINATE,
						MutationStopReason::NONE,
					),
				MutationResolutionStatus::UNAVAILABLE,
				false,
				[0; 3],
			)
		};
		let Some(proposals) = self.decisions.proposals.clone() else {
			return unavailable();
		};
		// ONE budget for the whole read: the cut, the apply through it, and the read
		// of the applied state under its lock. At the leader its own barrier is
		// dropped where it stands; at a follower only its wait for the leader's reply
		// is dropped (the leader's cut runs on to its own end). Two reads at
		// different instants may answer differently: each is linearizable at its cut.
		let (tenant, uuid, seq) = (meta.tenant_id, id.client_uuid, id.sequence_no);
		let read = async {
			let crate::network::decision_proposals::CutResponse::Cut(k) = proposals.cut().await
			else {
				return None;
			};
			proposals
				.wait_applied(k, PD_RESOLVE_READ_BUDGET)
				.await
				.ok()?;
			self.state_machine
				.read_state(move |state| {
					state.decisions.as_ref().map(|decisions| {
						crate::consensus::decisions::resolve_table_operation(
							decisions, tenant, uuid, seq,
						)
					})
				})
				.await
		};
		let Some(resolution) = tokio::time::timeout(PD_RESOLVE_READ_BUDGET, read)
			.await
			.ok()
			.flatten()
		else {
			return unavailable();
		};
		let committed = |dec: u64, commit_hlc: HybridTimestamp| {
			let mut write = self.mutation_resolution_response(id, WriteStatus::OK);
			write.log_index = dec;
			write.commit_hlc = commit_hlc;
			write
				.with_mutation_outcome(MutationCommitKnowledge::COMMITTED, MutationStopReason::NONE)
		};
		let no_hlc = HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		};
		match resolution {
			TableResolution::Accepted {
				dec,
				commit_hlc,
				delete_counts,
			} => answer(
				committed(dec, commit_hlc),
				MutationResolutionStatus::PRESENT,
				delete_counts.is_some(),
				delete_counts.unwrap_or([0; 3]),
			),
			// A noop carries no commit HLC: none is invented.
			TableResolution::Noop { dec, counts } => answer(
				committed(dec, no_hlc),
				MutationResolutionStatus::PRESENT,
				true,
				counts,
			),
			// A refused or pending selection had no effect: no counts.
			TableResolution::Refused { delete, cause } => uncounted(answer(
				self.mutation_resolution_response(id, WriteStatus::WRITE_REFUSED)
					.with_write_refusal(crate::network::update_fence::WriteRefusal::Recorded(cause))
					.with_mutation_outcome(
						MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
						MutationStopReason::NONE,
					),
				MutationResolutionStatus::PRESENT,
				delete,
				[0; 3],
			)),
			TableResolution::Reserved { delete } => uncounted(answer(
				self.mutation_resolution_response(id, WriteStatus::FINALIZATION_PENDING)
					.with_mutation_outcome(
						MutationCommitKnowledge::INDETERMINATE,
						MutationStopReason::NONE,
					),
				MutationResolutionStatus::PRESENT,
				delete,
				[0; 3],
			)),
			TableResolution::Unknown => answer(
				self.mutation_resolution_response(id, WriteStatus::WRITE_OPERATION_UNKNOWN),
				MutationResolutionStatus::UNKNOWN,
				false,
				[0; 3],
			),
			TableResolution::Expired => answer(
				self.mutation_resolution_response(id, WriteStatus::WRITE_OPERATION_EXPIRED),
				MutationResolutionStatus::EXPIRED,
				false,
				[0; 3],
			),
			TableResolution::InvalidIdentity => answer(
				self.mutation_resolution_response(id, WriteStatus::WRITE_IDENTITY_INVALID),
				MutationResolutionStatus::INVALID_REQUEST,
				false,
				[0; 3],
			),
		}
	}

	fn mutation_resolution_response(
		&self,
		operation_id: crate::schema::ClientWriteId,
		status: WriteStatus,
	) -> WriteResponseMeta {
		WriteResponseMeta {
			status,
			_pad1: [0; 7],
			log_index: 0,
			term: 0,
			epoch: self.admission_snapshot().current_epoch,
			commit_hlc: HybridTimestamp {
				physical_ms: 0,
				logical: 0,
				node_id: 0,
			},
			leader_hint: self.local_node,
			echoed_write_id: operation_id,
			has_finalization: 0,
			_pad2: [0; 7],
		}
		.with_mutation_outcome(
			MutationCommitKnowledge::INDETERMINATE,
			MutationStopReason::NONE,
		)
	}

	/// A TABLE_DELETE request's meta alone: nothing of its Arrow payload is read.
	pub(super) fn decode_table_delete_meta(
		&self,
		frame: &HrftFrame,
	) -> std::io::Result<TableDeleteRowsRequestMeta> {
		if frame.meta.len() < std::mem::size_of::<TableDeleteRowsRequestMeta>() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"TABLE_DELETE_REQ meta too small",
			));
		}
		let meta: TableDeleteRowsRequestMeta =
			*bytemuck::from_bytes(&frame.meta[..std::mem::size_of::<TableDeleteRowsRequestMeta>()]);
		Ok(meta)
	}

	/// A TABLE_DELETE request's row ids, after its meta was admitted: the Arrow
	/// schema and the count are checked against `meta` before any id is collected.
	pub(super) fn decode_table_delete_rows(
		&self,
		meta: &TableDeleteRowsRequestMeta,
		frame: &HrftFrame,
	) -> std::io::Result<Vec<Identity>> {
		let payload_bytes = frame.arrow_payload.as_ref().ok_or_else(|| {
			Error::new(
				ErrorKind::InvalidData,
				"TABLE_DELETE_REQ missing Arrow payload",
			)
		})?;
		let payload = crate::network::ipc::wire_decode_batch(payload_bytes)?;
		decode_table_delete_rows_batch(meta, &payload)
	}

	/// The write answer as it may go on the wire (ADR 0732): see
	/// [`crate::schema::wire_mutation_pair`]. Every public mutation answer's frame
	/// builder passes its answer through here.
	pub(super) fn wire_write_answer(resp: WriteResponseMeta) -> WriteResponseMeta {
		let (status, knowledge, replaced) =
			crate::schema::wire_mutation_pair(resp.status, resp.mutation_commit_knowledge());
		if !replaced {
			return resp;
		}
		tracing::error!(
			status = resp.status.as_str(),
			knowledge = resp.mutation_commit_knowledge().0,
			"a mutation answer claimed success without a commit; answering internal error"
		);
		let mut resp = resp;
		resp.status = status;
		resp.with_mutation_outcome(knowledge, resp.mutation_stop_reason())
	}

	pub(super) fn build_write_response_frame(
		&self,
		msg_type: MsgType,
		stream_id: u32,
		resp: WriteResponseMeta,
		trailing: Option<FinalizationMarker>,
	) -> HrftFrame {
		let resp = if msg_type == MsgType::WRITE_RESP {
			Self::wire_write_answer(resp)
		} else {
			resp
		};
		let mut meta_buf = self.pool.acquire();
		meta_buf
			.as_mut_vec()
			.extend_from_slice(bytemuck::bytes_of(&resp));
		let trailing = trailing.map(|marker| {
			let mut buf = self.pool.acquire();
			buf.as_mut_vec()
				.extend_from_slice(bytemuck::bytes_of(&marker));
			buf
		});
		let trailing_len = trailing.as_ref().map(|buf| buf.len() as u32).unwrap_or(0);
		HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: msg_type.0,
				flags: 0,
				stream_id,
				meta_len: meta_buf.len() as u32,
				arrow_len: 0,
				trailing_len,
			},
			meta: meta_buf,
			arrow_payload: None,
			trailing,
		}
	}

	pub(super) fn build_table_write_response_frame(
		&self,
		stream_id: u32,
		mut resp: TableWriteResponseMeta,
		trailing: Option<FinalizationMarker>,
	) -> HrftFrame {
		resp.write = Self::wire_write_answer(resp.write);
		let mut meta_buf = self.pool.acquire();
		meta_buf
			.as_mut_vec()
			.extend_from_slice(bytemuck::bytes_of(&resp));
		let trailing = trailing.map(|marker| {
			let mut buf = self.pool.acquire();
			buf.as_mut_vec()
				.extend_from_slice(bytemuck::bytes_of(&marker));
			buf
		});
		let trailing_len = trailing.as_ref().map(|buf| buf.len() as u32).unwrap_or(0);
		HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: MsgType::TABLE_WRITE_RESP.0,
				flags: 0,
				stream_id,
				meta_len: meta_buf.len() as u32,
				arrow_len: 0,
				trailing_len,
			},
			meta: meta_buf,
			arrow_payload: None,
			trailing,
		}
	}

	pub(super) fn build_table_delete_response_frame(
		&self,
		stream_id: u32,
		mut resp: TableDeleteRowsResponseMeta,
		trailing: Option<FinalizationMarker>,
	) -> HrftFrame {
		resp.write = Self::wire_write_answer(resp.write);
		let mut meta_buf = self.pool.acquire();
		meta_buf
			.as_mut_vec()
			.extend_from_slice(bytemuck::bytes_of(&resp));
		let trailing = trailing.map(|marker| {
			let mut buf = self.pool.acquire();
			buf.as_mut_vec()
				.extend_from_slice(bytemuck::bytes_of(&marker));
			buf
		});
		let trailing_len = trailing.as_ref().map(|buf| buf.len() as u32).unwrap_or(0);
		HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: MsgType::TABLE_DELETE_RESP.0,
				flags: 0,
				stream_id,
				meta_len: meta_buf.len() as u32,
				arrow_len: 0,
				trailing_len,
			},
			meta: meta_buf,
			arrow_payload: None,
			trailing,
		}
	}

	pub(super) fn build_mutation_outcome_response_frame(
		&self,
		stream_id: u32,
		response: MutationOutcomeResponseMeta,
	) -> HrftFrame {
		let mut meta = self.pool.acquire();
		meta.as_mut_vec()
			.extend_from_slice(bytemuck::bytes_of(&response));
		HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: MsgType::MUTATION_OUTCOME_RESP.0,
				flags: 0,
				stream_id,
				meta_len: meta.len() as u32,
				arrow_len: 0,
				trailing_len: 0,
			},
			meta,
			arrow_payload: None,
			trailing: None,
		}
	}

	pub(super) fn build_mutation_outcome_pin_response_frame(
		&self,
		stream_id: u32,
		response: MutationOutcomePinResponseMeta,
	) -> HrftFrame {
		let mut meta = self.pool.acquire();
		meta.as_mut_vec()
			.extend_from_slice(bytemuck::bytes_of(&response));
		HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: MsgType::MUTATION_OUTCOME_PIN_RESP.0,
				flags: 0,
				stream_id,
				meta_len: meta.len() as u32,
				arrow_len: 0,
				trailing_len: 0,
			},
			meta,
			arrow_payload: None,
			trailing: None,
		}
	}
}

fn retryable_mutation_status(status: WriteStatus) -> bool {
	status == WriteStatus::NOT_LEADER
		|| status == WriteStatus::EPOCH_STALE
		|| status == WriteStatus::LEASE_EXPIRED
		|| status == WriteStatus::INVALID_LEASE_SIGNATURE
		|| status == WriteStatus::FINALIZATION_PENDING
		|| status == WriteStatus::BACKPRESSURED
}

pub(super) fn mutation_expiry_response(
	meta: &WriteRequestMeta,
	expiry: super::write_clocks::WriteExpiry,
	knowledge: MutationCommitKnowledge,
) -> WriteResponseMeta {
	error_response(
		meta,
		expiry.status,
		NodeId {
			id: 0,
			_reserved: 0,
		},
	)
	.with_mutation_outcome(knowledge, expiry.reason)
}

impl WendelonDataServer {
	pub(super) fn drop_reclaim_slice_response_frame(
		&self,
		stream_id: u32,
		result: std::io::Result<DropReclaimSliceResponse>,
	) -> HrftFrame {
		let (meta, trailing_bytes) = match result {
			Ok(response) => (
				DropReclaimSliceResponseMeta {
					examined: u32::try_from(response.examined).unwrap_or(u32::MAX),
					status: match response.status {
						crate::storage::manager::TableDropReclaimStatus::Progress => {
							DropReclaimSliceResponseMeta::OK
						}
						crate::storage::manager::TableDropReclaimStatus::DeferredNotLeader => {
							DropReclaimSliceResponseMeta::DEFERRED_NOT_LEADER
						}
					},
					done: u8::from(response.done),
					corruption_reset: u8::from(response.corruption_reset),
					_pad: 0,
				},
				None,
			),
			Err(error) => (
				DropReclaimSliceResponseMeta {
					examined: 0,
					status: DropReclaimSliceResponseMeta::REJECTED,
					done: 0,
					corruption_reset: 0,
					_pad: 0,
				},
				Some(error.to_string().into_bytes()),
			),
		};
		let mut body = self.pool.acquire();
		body.as_mut_vec()
			.extend_from_slice(bytemuck::bytes_of(&meta));
		let trailing = trailing_bytes.map(|bytes| {
			let mut pooled = self.pool.acquire();
			pooled.as_mut_vec().extend_from_slice(&bytes);
			pooled
		});
		HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: MsgType::DROP_RECLAIM_SLICE_RESP.0,
				flags: 0,
				stream_id,
				meta_len: body.len() as u32,
				arrow_len: 0,
				trailing_len: trailing.as_ref().map_or(0, |bytes| bytes.len() as u32),
			},
			meta: body,
			arrow_payload: None,
			trailing,
		}
	}
}

#[cfg(test)]
impl WendelonDataServer {
	/// Test-only: the outcome this node has durably stored for a mutation,
	/// read as it stands (no resolution, no expiry bookkeeping).
	pub(crate) fn stored_mutation_outcome_for_test(
		&self,
		write_id: crate::schema::ClientWriteId,
		tenant_id: TenantId,
	) -> Option<WriteResponseMeta> {
		self.mutation_outcomes
			.stored_outcome_for_test(write_id, tenant_id)
			.map(|outcome| outcome.response().unwrap())
	}

	/// Test-only: the answer this server's in-memory table-delete cache holds for a mutation,
	/// read as it stands.
	pub(crate) fn cached_table_delete_outcome_for_test(
		&self,
		write_id: crate::schema::ClientWriteId,
		tenant_id: TenantId,
	) -> Option<TableDeleteRowsResponseMeta> {
		self.table_delete_idempotency
			.get(&Self::idempotency_key_for(tenant_id, write_id))
			.map(|cached| cached.response)
	}
}

/// A stored outcome as a write's replay answers it: `DUPLICATE` once committed.
fn stored_write_replay(
	outcome: &DurableMutationOutcome,
) -> std::io::Result<(WriteResponseMeta, Option<FinalizationMarker>)> {
	let mut response = outcome.response()?;
	if response.mutation_commit_knowledge() == MutationCommitKnowledge::COMMITTED {
		response.status = WriteStatus::DUPLICATE;
	}
	Ok((response, outcome.finalization()?))
}

/// A stored outcome as a delete's replay answers it, with the counts it recorded.
fn stored_delete_replay(
	outcome: &DurableMutationOutcome,
) -> std::io::Result<(TableDeleteRowsResponseMeta, Option<FinalizationMarker>)> {
	let (write, trailing) = stored_write_replay(outcome)?;
	let [deleted, already_deleted, not_found] = outcome.delete_counts.unwrap_or([0; 3]);
	Ok((
		table_delete_rows_response(
			write,
			deleted,
			already_deleted,
			not_found,
			PbcRejectCode::NONE,
		),
		trailing,
	))
}

impl WendelonDataServer {
	pub(super) async fn handle_update_fence(
		&self,
		actor: &ActorIdentity,
		frame: &HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		use crate::consensus::decision_mode::DecisionMode;
		use crate::network::update_fence as fence;
		let request: fence::Request = fence::decode(frame, MsgType::UPDATE_FENCE_REQ)?;
		self.authorize_actor_for_data(actor, Some(request.tenant()), DataOperation::Write)?;
		let _permit = self
			.try_admit_table_write_request(actor, Some(request.tenant()))?
			.map_err(|_| Error::new(ErrorKind::WouldBlock, "UPDATE fence backpressured"))?;
		let answer = match self.decision_mode {
			DecisionMode::Today => Some(fence::UpdateFenceOutcome::Today),
			DecisionMode::ParentDecisions => {
				let read = async {
					let proposals = self.decisions.proposals.clone()?;
					let crate::network::decision_proposals::CutResponse::Cut(k) =
						proposals.cut().await
					else {
						return None;
					};
					proposals
						.wait_applied(k, PD_RESOLVE_READ_BUDGET)
						.await
						.ok()?;
					self.state_machine
						.read_state(move |state| request.at(state, k))
						.await
				};
				tokio::time::timeout(PD_RESOLVE_READ_BUDGET, read)
					.await
					.ok()
					.flatten()
			}
		};
		let mut meta = self.pool.acquire();
		meta.as_mut_vec()
			.extend_from_slice(&fence::encode((request, answer))?);
		Ok(Some(HrftFrame {
			header: fence::header(
				MsgType::UPDATE_FENCE_RESP,
				frame.header.stream_id,
				meta.len(),
			),
			meta,
			arrow_payload: None,
			trailing: None,
		}))
	}
}
