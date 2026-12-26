use super::*;
use crate::consensus::decisions::{ParentRecord, RefusalCause};
use crate::network::data_server::child_writes::ChildRefusal;
use crate::network::data_server::lease_evidence::{RowClass, descriptor_digest};
use crate::network::data_server::write_stall_trace::{HolderSeen, StallAnswer};
use crate::network::decision_proposals::{ForwardedDecision, ProposalOutcome, ProposalResponse};

async fn parent(node: &WendelonNode, key: ParentKey) -> ParentRecord {
	node.state_machine
		.read_state(move |state| {
			state
				.decisions
				.as_ref()
				.unwrap()
				.bodies()
				.values()
				.find(|record| record.claim.key == key)
				.cloned()
		})
		.await
		.expect("the original reservation is recorded")
}

async fn require_no_verifier_copy(node: &WendelonNode, reservation: u64) {
	assert!(
		node.slab
			.persistent_index()
			.unwrap()
			.parent_intent(reservation, 0)
			.await
			.unwrap()
			.is_none()
	);
	assert!(calls(node).is_empty());
	assert_eq!(node.slab.verifier_frame_allowance().used(), 0);
}

async fn classify_dense_lease_lapse(renew_same_generation: bool, expire_before_fresh: bool) {
	let time = crate::node::test_time::TestTime::new();
	let mut configured_ttl = Duration::ZERO;
	let (_dir, mut node, descriptor) = store_with(|cfg| {
		configured_ttl = cfg.data_ring_lease_ttl;
		cfg.test_time = Some(time.clone());
	})
	.await;
	stop_test_task(&node.handles.lease_manager).await;
	stop_test_task(node.handles.decision_control.as_ref().unwrap()).await;
	stop_test_task(node.handles.decision_maintenance.as_ref().unwrap()).await;

	let admission = expire_before_fresh.then(|| {
		let (reached, release) = node
			.data_server
			.pause_coordinator_for_test(PauseStage::VerifierBeforeReserve);
		(reached, ReleasePause(release))
	});
	let stage = if renew_same_generation {
		PauseStage::BeforeChildren
	} else {
		PauseStage::AfterReserve
	};
	let (reserved, send_children) = node.data_server.pause_coordinator_for_test(stage);
	let send_children = ReleasePause(send_children);
	let (children_done, send_finalize) = node
		.data_server
		.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let send_finalize = ReleasePause(send_finalize);
	let meta = write_meta(&descriptor, 4096, uuid_v7());
	let key = key_of(&descriptor, &meta);
	let batch = lineitem_rows(&descriptor, 0, 4096);
	let trace = node.data_server.write_stall_trace().unwrap();
	let watermark = trace.snapshot().recorded;
	crate::storage::manager::verifier_calls::watch(node.slab.verifier_frame_allowance());

	let held = time.clock.hold();
	manual_grant(&node).await;
	let (lease, generation, floor) = applied_test_lease(&node).await;
	held.move_to_at_least(floor + 1);
	assert!(node.clock.now_ms() < lease.lease_expiry.physical_ms);
	wait_for_lease_clock(&node, floor + 1).await;

	let (first, record) = tokio::join!(
		write_after_reserve_gap(&node.data_server, key, meta, batch.clone()),
		async {
			if let Some((reached, release)) = admission {
				super::super::write_deadline::until_reached("original claim signed", &reached)
					.await;
				let ttl = lease.lease_expiry.physical_ms - lease.lease_start.physical_ms;
				tokio::time::sleep(Duration::from_millis(ttl + 1)).await;
				drop(release);
			}
			super::super::write_deadline::until_reached("verifier parent Reserved", &reserved)
				.await;
			let record = parent(&node, key).await;
			assert_eq!(record.status, ParentStatus::Reserved);
			assert!(
				(lease.lease_start.physical_ms..lease.lease_expiry.physical_ms)
					.contains(&record.reserved_ms),
				"original reservation {} admitted at {}, lease {:?}",
				record.rsv,
				record.reserved_ms,
				lease
			);
			if renew_same_generation {
				assert!(node.clock.now_ms() < lease.lease_expiry.physical_ms);
				// The renewal is issued before expiry, held before apply. The holder must
				// decide under the old expired lease, before this renewal starts serving.
				let hold = node.state_machine.hold_next_lease_batch_apply_for_test();
				let release_apply = ReleasePause(hold.release.clone());
				let (granted, ()) = tokio::join!(
					node.data_server
						.refresh_leases_once(&node.ring, &*node.clock, 12_000),
					async {
						super::super::write_deadline::until_reached(
							"renewal at apply",
							&hold.entered,
						)
						.await;
						let held_index = hold
							.log_id
							.lock()
							.unwrap()
							.expect("held renewal log ID")
							.index;
						let applied = node
							.state_machine
							.read_state(|state| state.last_applied_log_id.map(|id| id.index))
							.await
							.expect("the original reservation was applied");
						assert!(
							record.rsv <= applied && applied < held_index,
							"reservation {}, applied {applied}, renewal held at {held_index}",
							record.rsv
						);
						assert!(node.clock.now_ms() < lease.lease_expiry.physical_ms);
						held.move_to_at_least(lease.lease_expiry.physical_ms + 1);
						wait_for_lease_clock(&node, lease.lease_expiry.physical_ms + 1).await;
						drop(send_children);
						super::super::write_deadline::until_reached(
							"child refused before renewal",
							&children_done,
						)
						.await;
						drop(release_apply);
					},
				);
				assert_eq!(granted, 1, "same-generation renewal reached the cache");
				let (renewed, current, _) = applied_test_lease(&node).await;
				assert_eq!(current, generation);
				assert!(renewed.lease_start < lease.lease_expiry);
				assert!(renewed.lease_expiry > lease.lease_expiry);
			} else {
				held.move_to_at_least(lease.lease_expiry.physical_ms + 1);
				wait_for_lease_clock(&node, lease.lease_expiry.physical_ms + 1).await;
				drop(send_children);
				super::super::write_deadline::until_reached(
					"child refused before regrant",
					&children_done,
				)
				.await;
			}
			drop(send_finalize);
			record
		},
	);
	drop(held);
	let snapshot = trace.snapshot();
	let stalled = answered_stall(&snapshot, watermark, meta, first);
	assert_eq!(stalled.site, StallSite::Finalize);
	assert_eq!(stalled.answer.kind, AnswerKind::AppliedDecision);
	assert_eq!(
		stalled.answer.decision,
		Some(DecisionResult::PendingEvidence)
	);
	assert_eq!(
		stalled.holder,
		Some(HolderSeen {
			refusal: Some(ChildRefusal::LeaseMissing.code()),
			acked: false
		})
	);
	assert_eq!(stalled.acks, 0);
	let [child] = record.claim.children.as_slice() else {
		panic!("the dense write has one child");
	};
	assert_eq!(child.lineage.generation, generation);
	let evidence = snapshot
		.records
		.iter()
		.zip(snapshot.leases)
		.find(|(entry, _)| entry.seq == stalled.seq)
		.and_then(|(_, evidence)| evidence)
		.expect("the stalled child has its own aligned lease evidence");
	assert!(evidence.hint_matches && !evidence.truncated, "{evidence:?}");
	assert_eq!(evidence.actual, (child.range_start, child.range_end));
	assert_eq!(evidence.class, RowClass::Expired);
	assert!(evidence.now_ms >= lease.lease_expiry.physical_ms);
	assert!(evidence.rows.iter().flatten().any(|row| {
		row.covered && row.holder == child.holder.node && row.digest == descriptor_digest(&lease)
	}));
	assert_eq!(parent(&node, key).await.rsv, record.rsv);
	require_no_verifier_copy(&node, record.rsv).await;

	let committed_meta = if renew_same_generation {
		let resumed = write_after_reserve_gap(&node.data_server, key, meta, batch).await;
		assert_committed(&resumed, "the same-generation diagnostic resume");
		assert_eq!(parent(&node, key).await.rsv, record.rsv);
		meta
	} else {
		manual_grant(&node).await;
		let (_, current, _) = applied_test_lease(&node).await;
		assert!(current > generation);
		let watermark = trace.snapshot().recorded;
		let ended = write_after_reserve_gap(&node.data_server, key, meta, batch.clone()).await;
		assert_eq!(
			answered_stall(&trace.snapshot(), watermark, meta, ended).site,
			StallSite::ResumeAuthorityEnded
		);
		let resolved = node
			.data_server
			.decision_proposals_for_test()
			.propose(ForwardedDecision::Resolve {
				key,
				request_digest: record.claim.request_digest,
			})
			.await;
		assert!(
			matches!(
				resolved,
				ProposalResponse::Applied {
					outcome: ProposalOutcome::Decision(DecisionResult::Terminal {
						status: ParentStatus::Refused {
							cause: RefusalCause::LineageClosed,
							..
						},
						..
					}),
					..
				}
			),
			"{resolved:?}"
		);
		let terminal = write_after_reserve_gap(&node.data_server, key, meta, batch.clone()).await;
		assert_eq!(terminal.write.status, WriteStatus::WRITE_REFUSED);
		assert_eq!(
			terminal.write.mutation_commit_knowledge(),
			MutationCommitKnowledge::KNOWN_NOT_COMMITTED
		);
		require_no_verifier_copy(&node, record.rsv).await;
		if expire_before_fresh {
			let (grant, _, _) = applied_test_lease(&node).await;
			wait_for_lease_clock(&node, grant.lease_expiry.physical_ms + 1).await;
		}
		node.state_machine.trace_fresh_leases(key);
		let previous = applied_test_lease(&node).await.0;
		let timing = DataRingLeaseTiming::try_from_duration(configured_ttl).unwrap();
		node.handles.lease_manager = node.data_server.clone().spawn_lease_manager(
			node.ring.clone(),
			node.clock.clone(),
			node.epoch_tx.subscribe(),
			timing.renew_interval(),
			timing.ttl_millis(),
		);
		let _abort_on_unwind = AbortRenewal(node.handles.lease_manager.abort_handle());
		tokio::time::timeout(BOUND, async {
			loop {
				let (grant, _, floor) = applied_test_lease(&node).await;
				let now = node.clock.now_ms();
				if grant.lease_expiry > previous.lease_expiry
					&& now > floor
					&& grant.lease_start.physical_ms <= now
					&& now < grant.lease_expiry.physical_ms
				{
					break;
				}
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		})
		.await
		.expect("fresh setup: manager did not establish a serving grant");
		let (lease, generation, floor) = applied_test_lease(&node).await;
		wait_for_lease_clock(&node, floor + 1).await;
		let now = node.clock.now_ms();
		assert!(lease.lease_start.physical_ms <= now && now < lease.lease_expiry.physical_ms);
		let fresh = write_meta(&descriptor, 4096, uuid_v7());
		let fresh_key = key_of(&descriptor, &fresh);
		let watermark = trace.snapshot().recorded;
		eprintln!(
			"fresh start original={key:?} fresh={fresh_key:?} now={} floor={floor} generation={generation} start={} expiry={}",
			node.clock.now_ms(),
			lease.lease_start.physical_ms,
			lease.lease_expiry.physical_ms
		);
		let write = write_after_reserve_gap(&node.data_server, fresh_key, fresh, batch);
		let (committed, held_reservation) = if expire_before_fresh {
			let (reached, release) = node
				.data_server
				.pause_coordinator_for_test(PauseStage::AfterReserve);
			let release = ReleasePause(release);
			let (answer, reservation) = tokio::join!(write, async {
				super::super::write_deadline::until_reached("fresh reservation", &reached).await;
				let held = parent(&node, fresh_key).await;
				assert_eq!(held.status, ParentStatus::Reserved);
				let (original, at_generation, at_floor) = applied_test_lease(&node).await;
				assert_eq!(held.claim.children[0].lineage.generation, at_generation);
				assert_eq!(at_generation, generation);
				eprintln!(
					"fresh reserved key={fresh_key:?} rsv={} now={} generation={at_generation} floor={at_floor} start={} expiry={}",
					held.rsv,
					node.clock.now_ms(),
					original.lease_start.physical_ms,
					original.lease_expiry.physical_ms
				);
				wait_for_lease_clock(&node, original.lease_expiry.physical_ms + 1).await;
				let (current, current_generation, _) = applied_test_lease(&node).await;
				assert_eq!(
					current_generation, at_generation,
					"fresh setup: lineage changed under hold"
				);
				let now = node.clock.now_ms();
				assert!(
					current.lease_start.physical_ms <= now
						&& now < current.lease_expiry.physical_ms,
					"fresh setup: no covering renewal at release"
				);
				let history = node
					.state_machine
					.fresh_lease_trace()
					.unwrap()
					.grants
					.lock()
					.unwrap();
				let start = history
					.iter()
					.position(|g| *g == original)
					.expect("reserved descriptor was observed at apply");
				let end = history
					.iter()
					.rposition(|g| *g == current)
					.expect("release descriptor was observed at apply");
				assert!(
					end > start
						&& history[start..=end]
							.windows(2)
							.all(|pair| pair[1].lease_start < pair[0].lease_expiry
								&& pair[1].lease_expiry >= pair[0].lease_expiry),
					"fresh setup: renewal chain did not cover reservation"
				);
				eprintln!(
					"fresh release key={fresh_key:?} rsv={} now={} expiry={}",
					held.rsv,
					node.clock.now_ms(),
					current.lease_expiry.physical_ms
				);
				drop(release);
				held.rsv
			});
			(answer, Some(reservation))
		} else {
			(write.await, None)
		};
		eprintln!(
			"fresh completed key={fresh_key:?} now={} status={:?}",
			node.clock.now_ms(),
			committed.write.status
		);
		if let Some(rsv) = held_reservation {
			let recorded = parent(&node, fresh_key).await;
			if committed.write.status == WriteStatus::WRITE_REFUSED {
				eprintln!(
					"fresh refused key={fresh_key:?} held_rsv={rsv} recorded_rsv={} status={:?}",
					recorded.rsv, recorded.status
				);
			}
			assert_eq!(recorded.rsv, rsv);
		}
		if expire_before_fresh && committed.write.status == WriteStatus::WRITE_STALLED {
			let snapshot = trace.snapshot();
			let stalled = answered_stall(&snapshot, watermark, fresh, committed);
			let evidence = snapshot
				.records
				.iter()
				.zip(snapshot.leases)
				.find(|(row, _)| row.seq == stalled.seq)
				.and_then(|(_, ev)| ev)
				.expect("fresh keyed holder capture");
			eprintln!(
				"fresh refusal key={fresh_key:?} rsv={held_reservation:?} holder_now={} evidence={evidence:?}",
				evidence.now_ms
			);
			assert!(evidence.hint_matches && !evidence.truncated);
			assert_eq!(evidence.class, RowClass::Expired);
			assert!(evidence.rows.iter().flatten().any(|row| row.covered
				&& row.digest == descriptor_digest(&lease)
				&& evidence.now_ms >= row.expiry.physical_ms));

			assert_eq!(stalled.site, StallSite::Finalize);
			assert_eq!(
				stalled.answer.decision,
				Some(DecisionResult::PendingEvidence)
			);
			assert_eq!(
				stalled.holder.unwrap().refusal,
				Some(ChildRefusal::LeaseMissing.code())
			);
			panic!("fresh identity stalled at finalize with PendingEvidence and LeaseMissing");
		}
		assert_committed(&committed, "a new identity after the terminal old one");
		assert_ne!(parent(&node, fresh_key).await.rsv, record.rsv);
		fresh
	};
	let (copies, frames) = frames_of(&node, &descriptor, &committed_meta).await;
	assert_eq!((copies, frames), (4096, 4));
	assert_eq!(
		calls(&node),
		vec![(frames as u64, (copies - frames) as u64)]
	);
	assert_eq!(node.slab.verifier_frame_allowance().used(), 0);
	close(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn verifier_diagnoses_the_lapse_that_keeps_the_original_reservation() {
	classify_dense_lease_lapse(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn verifier_diagnoses_the_lapse_that_closes_the_original_reservation() {
	classify_dense_lease_lapse(false, false).await;
}

#[test]
fn verifier_declines_finalize_and_unrelated_stall_records() {
	let record = WriteStallRecord {
		seq: 1,
		client_uuid: [9; 16],
		sequence_no: 1,
		attempts_remaining: 2,
		site: StallSite::Finalize,
		answer: StallAnswer {
			kind: AnswerKind::AppliedDecision,
			decision: Some(DecisionResult::PendingEvidence),
			proposal_refusal: None,
			lookup: None,
		},
		holder: Some(HolderSeen {
			refusal: Some(ChildRefusal::SchemaUnknown.code()),
			acked: false,
		}),
		acks: 0,
		elapsed: Duration::ZERO,
		at_unix_ms: 0,
	};
	assert!(!is_reserve_lineage_closed(record));
	assert!(!is_reserve_lineage_closed(WriteStallRecord {
		site: StallSite::Lookup,
		answer: StallAnswer::STATE,
		holder: None,
		..record
	}));
}

#[test]
fn verifier_requires_a_fresh_unambiguous_stall_record() {
	let mut meta = write_meta(&lineitem_like(), 1, [9; 16]);
	meta.set_attempts_remaining(2);
	let reply = TableWriteResponseMeta {
		write: crate::schema::WriteResponseMeta {
			status: WriteStatus::WRITE_STALLED,
			echoed_write_id: meta.parent_write_id,
			..bytemuck::Zeroable::zeroed()
		}
		.with_mutation_outcome(
			MutationCommitKnowledge::INDETERMINATE,
			MutationStopReason::NONE,
		),
		..bytemuck::Zeroable::zeroed()
	};
	let record = WriteStallRecord {
		seq: 1,
		client_uuid: [9; 16],
		sequence_no: 1,
		attempts_remaining: 2,
		site: StallSite::Reserve,
		answer: StallAnswer::STATE,
		holder: None,
		acks: 0,
		elapsed: Duration::ZERO,
		at_unix_ms: 0,
	};
	let snapshot = WriteStallSnapshot {
		recorded: 1,
		records: vec![record],
		..WriteStallSnapshot::default()
	};
	assert_eq!(answered_stall(&snapshot, 0, meta, reply), record);
	assert!(std::panic::catch_unwind(|| answered_stall(&snapshot, 1, meta, reply)).is_err());
	let ambiguous = WriteStallSnapshot {
		recorded: 2,
		records: vec![record, WriteStallRecord { seq: 2, ..record }],
		..WriteStallSnapshot::default()
	};
	assert!(std::panic::catch_unwind(|| answered_stall(&ambiguous, 0, meta, reply)).is_err());
	let overwritten = WriteStallSnapshot {
		recorded: 3,
		..ambiguous
	};
	assert!(std::panic::catch_unwind(|| answered_stall(&overwritten, 0, meta, reply)).is_err());
}

#[path = "lease_budget/tests.rs"]
mod lease_budget;

struct AbortRenewal(tokio::task::AbortHandle);
impl Drop for AbortRenewal {
	fn drop(&mut self) {
		self.0.abort();
	}
}
