// ADR 077: the consumers of pending-finalization witnesses, carved from the root: the
// resolution of a witness, the reconciler's sweep, the duplicate replay and the late import
// that finalize one, and the checks they share (ADR 0153).
use super::*;

/// What a consumer of an observed pending witness did with it (ADR 0153).
pub(super) enum PendingConsumerOutcome {
	/// This consumer resolved and completed the witness.
	Completed(WriteResponseMeta, Option<FinalizationMarker>),
	/// The stored outcome was proved to have completed this finalization already:
	/// nothing was written, and the witness was retired.
	AlreadyFinal(WriteResponseMeta, Option<FinalizationMarker>),
	/// The witness was no longer pending once this consumer held its claim.
	Gone,
	/// Its claim was held elsewhere, or its finalization could not be resolved yet.
	NotReady,
}

/// ADR 0153 D3a: what the stored outcome says about a pending witness.
enum StoredFinalization {
	/// The stored outcome completed this witness's finalization.
	Proved {
		response: WriteResponseMeta,
		trailing: Option<FinalizationMarker>,
	},
	/// No stored outcome, or one of another commit, or of no commit: finalize as before.
	NotFinal,
	/// Identity cannot be established; nothing may be written.
	Unproved(&'static str),
}

#[cfg(test)]
const PENDING_CONSUMER_GATE_BOUND: Duration = Duration::from_secs(60);

#[cfg(test)]
pub(super) struct PendingConsumerGate {
	pending_id: PendingFinalizationId,
	path: PendingFinalizationReplayPath,
	reached: Arc<Notify>,
	release: Arc<Notify>,
}

/// Where a table delete's attempt may be held by a test (ADR 0153).
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeleteAttemptPoint {
	/// After the durable replay check found no outcome, before the attempt runs.
	AfterReplayCheck,
	/// After the attempt answered, before the delete records its outcome again.
	BeforeOutcomeRecord,
}

#[cfg(test)]
pub(super) struct DeleteAttemptGate {
	operation: [u8; 24],
	point: DeleteAttemptPoint,
	reached: Arc<Notify>,
	release: Arc<Notify>,
}

impl WendelonDataServer {
	async fn find_applied_pending_finalization(
		&self,
		record: &PendingFinalizationRecord,
	) -> std::io::Result<Option<FinalizationMarker>> {
		let Some(applied_upto) = self.state_machine.last_applied_log_index().await else {
			return Ok(None);
		};
		self.log_store
			.find_applied_finalization(&record.finalization, applied_upto)
			.await
	}

	pub(super) async fn resolve_pending_finalization(
		&self,
		record: &PendingFinalizationRecord,
	) -> std::io::Result<PendingFinalizationResolution> {
		if let Some(marker) = self.find_applied_pending_finalization(record).await? {
			return Ok(PendingFinalizationResolution::ObservedApplied(marker));
		}

		// ADR 0700: ParentDecisions refuses today's writes, so a legacy pending
		// finalization here is unexpected; it is never executed as a mode write.
		if self.parent_decisions() {
			return Err(Error::other(
				"a legacy pending finalization is not executed under ParentDecisions",
			));
		}
		if self.leader_slot().await != Some(self.local_node.id) {
			return Err(Error::new(
				ErrorKind::WouldBlock,
				"pending finalization is waiting for local leadership",
			));
		}

		match self
			.raft
			.client_write(WendelonRequest::Finalize(record.finalization.clone()))
			.await
		{
			Ok(resp) => {
				let mut marker = record.finalization.marker;
				marker.log_index = resp.log_id.index;
				marker.term = resp.log_id.leader_id.term;
				marker.e_safe_index = resp.log_id.index;
				Ok(PendingFinalizationResolution::CommittedNow(marker))
			}
			Err(err) => {
				if let Some(marker) = self.find_applied_pending_finalization(record).await? {
					return Ok(PendingFinalizationResolution::ObservedApplied(marker));
				}
				Err(Error::other(format!("finalize commit failed: {err}")))
			}
		}
	}

	pub(super) fn recoverable_pending_outcome_for_record(
		&self,
		record: &PendingFinalizationRecord,
	) -> WriteOutcome {
		WriteOutcome::FinalizationRecoverablePending {
			response: self.recoverable_pending_response(
				record.write_id,
				record.finalization.marker.epoch,
				record.finalization.marker.commit_hlc,
			),
			pending_finalization_id: record.id,
		}
	}

	fn duplicate_response_for_outcome(
		&self,
		outcome: WriteOutcome,
	) -> (WriteResponseMeta, Option<FinalizationMarker>) {
		match outcome {
			WriteOutcome::FinalizationCommitted {
				mut response,
				trailing,
			} => {
				response.status = WriteStatus::DUPLICATE;
				(response, trailing)
			}
			WriteOutcome::FinalizationTerminalFailure { mut response } => {
				response.status = WriteStatus::DUPLICATE;
				(response, None)
			}
			WriteOutcome::NoopCommitted { mut response } => {
				response.status = WriteStatus::DUPLICATE;
				(response, None)
			}
			WriteOutcome::FinalizationRecoverablePending { response, .. } => (response, None),
			WriteOutcome::DataBranchPending | WriteOutcome::DurableQuorumReached => {
				debug_assert!(
					false,
					"non-terminal write outcome must not be replayed to duplicate callers"
				);
				(
					WriteResponseMeta {
						status: WriteStatus::INTERNAL_ERROR,
						_pad1: [0; 7],
						log_index: 0,
						term: 0,
						epoch: 0,
						commit_hlc: bytemuck::Zeroable::zeroed(),
						leader_hint: self.local_node,
						echoed_write_id: bytemuck::Zeroable::zeroed(),
						has_finalization: 0,
						_pad2: [0; 7],
					},
					None,
				)
			}
		}
	}

	fn redirected_pending_response(
		&self,
		mut response: WriteResponseMeta,
		leader_hint: NodeId,
	) -> (WriteResponseMeta, Option<FinalizationMarker>) {
		response.status = WriteStatus::NOT_LEADER;
		response.leader_hint = leader_hint;
		(response, None)
	}

	/// Finalize a witness this consumer observed earlier (ADR 0153). The claim is taken
	/// first; the witness is then re-read under it, so a stale observation never
	/// finalizes what another finalizer already completed and removed.
	pub(super) async fn try_reconcile_pending_record_once(
		&self,
		record: &PendingFinalizationRecord,
		path: PendingFinalizationReplayPath,
	) -> std::io::Result<PendingConsumerOutcome> {
		#[cfg(test)]
		self.pass_pending_consumer_gate(record.id, path).await;
		let Some(_claim) = self.try_claim_pending_finalization(record.id) else {
			return Ok(PendingConsumerOutcome::NotReady);
		};
		let started = Instant::now();
		let span = tracing::info_span!(
			"data_ring.pending_finalization.reconcile",
			node_id = self.local_node.id,
			tenant_id = record.finalization.tenant_id.get(),
			epoch = record.finalization.marker.epoch,
			path = match path {
				PendingFinalizationReplayPath::DuplicateReplay => "duplicate_replay",
				PendingFinalizationReplayPath::Reconciler => "reconciler",
				PendingFinalizationReplayPath::OrphanWitnessImport => "orphan_witness_import",
			},
			pending_id = %format_bytes_hex(record.id.as_bytes()),
		);
		let result = async {
			let Some(current) = self.pending_finalizations.get(record.id).await? else {
				return Ok(PendingConsumerOutcome::Gone);
			};
			match self.stored_finalization(&current).await? {
				StoredFinalization::Proved { response, trailing } => {
					self.retire_pending_witness(&current).await;
					Ok(PendingConsumerOutcome::AlreadyFinal(response, trailing))
				}
				StoredFinalization::Unproved(reason) => Err(Error::other(format!(
					"pending finalization identity unproved ({reason}); keeping the witness and the stored outcome"
				))),
				StoredFinalization::NotFinal => {
					match self.resolve_pending_finalization(&current).await {
						Ok(resolution) => {
							let delete_counts =
								self.pending_finalizations.delete_counts(current.id).await?;
							self.complete_pending_finalization(&current, resolution, delete_counts)
								.await
								.map(|(response, trailing)| {
									PendingConsumerOutcome::Completed(response, trailing)
								})
						}
						Err(err) if err.kind() == ErrorKind::WouldBlock => {
							Ok(PendingConsumerOutcome::NotReady)
						}
						Err(err) => Err(err),
					}
				}
			}
		}
		.instrument(span)
		.await;
		metrics().observe_pending_finalization_replay(path, started.elapsed());
		result
	}

	/// ADR 0153 D3a: whether the stored outcome of `record`'s operation already
	/// completed `record`'s finalization. The checks run in order and the first that
	/// applies decides; only the two durable records are read, never the log.
	async fn stored_finalization(
		&self,
		record: &PendingFinalizationRecord,
	) -> std::io::Result<StoredFinalization> {
		let resolution = match self
			.mutation_outcomes
			.resolve(record.write_id, record.finalization.tenant_id)
			.await
		{
			Ok(resolution) => resolution,
			Err(err) if err.kind() == ErrorKind::InvalidData => {
				return Ok(StoredFinalization::Unproved(
					"the stored outcome does not decode",
				));
			}
			Err(err) => return Err(err),
		};
		let (outcome, identity) = match resolution {
			MutationResolution::Present(outcome, identity) => (outcome, identity),
			MutationResolution::Expired | MutationResolution::Unknown => {
				return Ok(StoredFinalization::NotFinal);
			}
		};
		let (Ok(response), Ok(trailing)) = (outcome.response(), outcome.finalization()) else {
			return Ok(StoredFinalization::Unproved(
				"the stored outcome does not decode",
			));
		};
		let operation = record.write_id.canonical_idempotency_bytes();
		if outcome.tenant_id != record.finalization.tenant_id
			|| outcome.write_id.canonical_idempotency_bytes() != operation
			|| response.echoed_write_id.canonical_idempotency_bytes() != operation
		{
			return Ok(StoredFinalization::Unproved(
				"the stored outcome names another tenant or write",
			));
		}
		if response.status != WriteStatus::OK
			|| response.mutation_commit_knowledge() != MutationCommitKnowledge::COMMITTED
		{
			return Ok(StoredFinalization::NotFinal);
		}
		match identity {
			None => Ok(StoredFinalization::Unproved(
				"the stored outcome recorded no finalization identity",
			)),
			Some(identity) if identity != FinalizationIdentity::of(&record.finalization) => {
				Ok(StoredFinalization::NotFinal)
			}
			Some(_) => Ok(StoredFinalization::Proved { response, trailing }),
		}
	}

	#[cfg(test)]
	async fn pass_pending_consumer_gate(
		&self,
		id: PendingFinalizationId,
		path: PendingFinalizationReplayPath,
	) {
		let gate = {
			let mut slot = self
				.pending_consumer_gate
				.lock()
				.expect("pending consumer gate poisoned");
			match slot.as_ref() {
				Some(gate) if gate.pending_id == id && gate.path == path => slot.take(),
				_ => None,
			}
		};
		if let Some(gate) = gate {
			gate.reached.notify_one();
			tokio::time::timeout(PENDING_CONSUMER_GATE_BOUND, gate.release.notified())
				.await
				.expect("a test armed the pending consumer gate and never released it");
		}
	}

	#[cfg(test)]
	pub(super) async fn pass_delete_attempt_gate(
		&self,
		operation: crate::schema::ClientWriteId,
		point: DeleteAttemptPoint,
	) {
		let gate = {
			let mut slot = self
				.delete_attempt_gate
				.lock()
				.expect("delete attempt gate poisoned");
			match slot.as_ref() {
				Some(gate)
					if gate.operation == operation.canonical_idempotency_bytes()
						&& gate.point == point =>
				{
					slot.take()
				}
				_ => None,
			}
		};
		if let Some(gate) = gate {
			gate.reached.notify_one();
			tokio::time::timeout(PENDING_CONSUMER_GATE_BOUND, gate.release.notified())
				.await
				.expect("a test armed the delete attempt gate and never released it");
		}
	}

	/// Hold the next table delete of `operation` at `point`. Returns `(reached, release)`.
	#[cfg(test)]
	pub(super) fn arm_delete_attempt_gate(
		&self,
		operation: crate::schema::ClientWriteId,
		point: DeleteAttemptPoint,
	) -> (Arc<Notify>, Arc<Notify>) {
		let reached = Arc::new(Notify::new());
		let release = Arc::new(Notify::new());
		*self
			.delete_attempt_gate
			.lock()
			.expect("delete attempt gate poisoned") = Some(DeleteAttemptGate {
			operation: operation.canonical_idempotency_bytes(),
			point,
			reached: reached.clone(),
			release: release.clone(),
		});
		(reached, release)
	}

	/// Hold the next consumer of `id` on `path` after it has its observation of the
	/// witness and before it takes the claim. Returns `(reached, release)`.
	#[cfg(test)]
	pub(super) fn arm_pending_consumer_gate(
		&self,
		id: PendingFinalizationId,
		path: PendingFinalizationReplayPath,
	) -> (Arc<Notify>, Arc<Notify>) {
		let reached = Arc::new(Notify::new());
		let release = Arc::new(Notify::new());
		*self
			.pending_consumer_gate
			.lock()
			.expect("pending consumer gate poisoned") = Some(PendingConsumerGate {
			pending_id: id,
			path,
			reached: reached.clone(),
			release: release.clone(),
		});
		(reached, release)
	}

	pub(super) async fn replay_write_outcome(
		&self,
		tenant_id: TenantId,
		outcome: WriteOutcome,
	) -> std::io::Result<(WriteResponseMeta, Option<FinalizationMarker>)> {
		if let WriteOutcome::FinalizationRecoverablePending {
			response,
			pending_finalization_id,
		} = outcome
		{
			if let Some(record) = self
				.pending_finalizations
				.get(pending_finalization_id)
				.await?
			{
				if record.finalization.tenant_id != tenant_id {
					return Err(Error::other("pending replay tenant invariant violated"));
				}
				if let Some(leader_hint) = self
					.leader_slot()
					.await
					.map(|id| NodeId { id, _reserved: 0 })
				{
					if leader_hint.id != self.local_node.id {
						return Ok(self.redirected_pending_response(response, leader_hint));
					}
				}
				match self
					.try_reconcile_pending_record_once(
						&record,
						PendingFinalizationReplayPath::DuplicateReplay,
					)
					.await
				{
					Ok(
						PendingConsumerOutcome::Completed(mut committed_response, trailing)
						| PendingConsumerOutcome::AlreadyFinal(mut committed_response, trailing),
					) => {
						committed_response.status = WriteStatus::DUPLICATE;
						return Ok(self.counted_write_result(committed_response, trailing));
					}
					// The witness this replay read was finalized and removed before the replay
					// held its claim. Only a stored outcome proved to be that finalization's
					// answers DUPLICATE; anything else keeps the retryable pending answer.
					Ok(PendingConsumerOutcome::Gone) => {
						match self.stored_finalization(&record).await {
							Ok(StoredFinalization::Proved {
								mut response,
								trailing,
							}) => {
								response.status = WriteStatus::DUPLICATE;
								return Ok(self.counted_write_result(response, trailing));
							}
							Ok(StoredFinalization::NotFinal) => {}
							Ok(StoredFinalization::Unproved(reason)) => {
								tracing::error!(
									pending_id = %format_bytes_hex(record.id.as_bytes()),
									reason,
									"duplicate replay found a removed witness whose stored outcome is unproved; returning retryable pending status"
								);
							}
							Err(err) => {
								tracing::warn!(
									pending_id = %format_bytes_hex(record.id.as_bytes()),
									error = %err,
									"duplicate replay could not read the stored outcome of a removed witness; returning retryable pending status"
								);
							}
						}
					}
					Ok(PendingConsumerOutcome::NotReady) => {}
					Err(err) => {
						tracing::warn!(
							pending_id = %format_bytes_hex(record.id.as_bytes()),
							error = %err,
							"duplicate replay failed to reconcile pending finalization; returning retryable pending status"
						);
						if let Some(leader_hint) = self
							.leader_slot()
							.await
							.map(|id| NodeId { id, _reserved: 0 })
						{
							if leader_hint.id != self.local_node.id {
								let (redirected, trailing) =
									self.redirected_pending_response(response, leader_hint);
								return Ok(self.counted_write_result(redirected, trailing));
							}
						}
					}
				}
			} else if let Some(cached) = self
				.idempotency
				.get(&Self::idempotency_key_for(
					tenant_id,
					response.echoed_write_id,
				))
				.map(|entry| *entry.value())
			{
				match cached.outcome() {
					WriteOutcome::FinalizationRecoverablePending {
						pending_finalization_id: cached_id,
						..
					} if cached_id == pending_finalization_id => {}
					newer_outcome => {
						let (response, trailing) =
							self.duplicate_response_for_outcome(newer_outcome);
						return Ok(self.counted_write_result(response, trailing));
					}
				}
			}
		}
		let (response, trailing) = self.duplicate_response_for_outcome(outcome);
		Ok(self.counted_write_result(response, trailing))
	}

	pub(super) fn try_claim_pending_finalization(
		&self,
		id: PendingFinalizationId,
	) -> Option<PendingFinalizationClaim> {
		self.pending_finalization_claims.try_claim(id)
	}

	pub(super) async fn reconcile_pending_finalizations_once(&self) -> std::io::Result<usize> {
		match self
			.ensure_orphan_witnesses_recovered_for_leadership()
			.await
		{
			Ok(true) => {}
			// Leadership is unavailable, so reconciliation is deferred; zero here
			// does not mean that the pending-finalization backlog was drained.
			Ok(false) => return Ok(0),
			Err(err) => {
				tracing::warn!(
					node_id = self.local_node.id,
					error = %err,
					"orphan-witness recovery sweep failed before pending-finalization reconciliation"
				);
			}
		}
		let mut records = self.pending_finalizations.load_all().await?;
		records.sort_by_key(|record| {
			(
				record.finalization.marker.epoch,
				record.finalization.marker.commit_hlc.physical_ms,
				record.finalization.marker.commit_hlc.logical,
				record.finalization.marker.commit_hlc.node_id,
			)
		});

		let mut reconciled = 0usize;
		for record in records {
			match self
				.try_reconcile_pending_record_once(
					&record,
					PendingFinalizationReplayPath::Reconciler,
				)
				.await
			{
				// Only a completion this sweep made is a new reconciliation.
				Ok(PendingConsumerOutcome::Completed(..)) => {
					reconciled += 1;
				}
				Ok(
					PendingConsumerOutcome::AlreadyFinal(..)
					| PendingConsumerOutcome::Gone
					| PendingConsumerOutcome::NotReady,
				) => continue,
				Err(err) => {
					tracing::warn!(
						pending_id = %format_bytes_hex(record.id.as_bytes()),
						error = %err,
						"pending finalization replay failed; will retry"
					);
				}
			}
		}
		Ok(reconciled)
	}

	pub fn spawn_pending_finalization_reconciler(
		self: Arc<Self>,
		tick: Duration,
	) -> JoinHandle<()> {
		tokio::spawn(async move {
			let mut ticker = tokio::time::interval(tick);
			ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
			loop {
				let _ = self.reconcile_pending_finalizations_once().await;
				tokio::select! {
					_ = ticker.tick() => {}
					_ = self.pending_finalization_wakeup.notified() => {}
				}
			}
		})
	}
}
