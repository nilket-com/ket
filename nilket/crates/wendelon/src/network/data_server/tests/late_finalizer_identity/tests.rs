//! ADR 0153: the controls that need the recorded finalization identity, and so exist
//! only with the fix.
use crate::consensus::monitor::FakeClock;
use crate::consensus::{HybridLogicalClockDriver, TenantFinalization, WendelonRequest};
use crate::metrics::PendingFinalizationReplayPath;
use crate::network::data_server::tests::late_finalizer::{
	COUNTS, GATE_WAIT, assert_completed_in_foreground, complete_in_foreground, fixture, operation,
	pending, seed, stored, witness,
};
use crate::network::data_server::tests::{
	hlc, shutdown_lease_node, tenant, typed_table_batch, typed_table_descriptor, typed_table_meta,
	typed_table_schema_update,
};
use crate::network::data_server::{DeleteAttemptPoint, WendelonDataServer};
use crate::network::mutation_outcomes::{DurableMutationOutcome, FinalizationIdentity};
use crate::network::pending_finalizations::PendingFinalizationRecord;
use crate::schema::{
	ClientWriteId, DurabilityLevel, MutationOutcomeRequestMeta, MutationResolutionStatus,
	TableDeleteRowsRequestMeta, TenantId, WriteStatus, WriterNodeId,
	validate_table_write_request_batch,
};
use crate::storage::core::StorageEngine;
use std::sync::Arc;

fn with_finalization(
	write_id: ClientWriteId,
	finalization: TenantFinalization,
) -> PendingFinalizationRecord {
	PendingFinalizationRecord::new(write_id, true, finalization)
}

/// The committed response and trailing marker a completion of `record` would store.
fn committed(
	server: &WendelonDataServer,
	record: &PendingFinalizationRecord,
) -> (
	crate::schema::WriteResponseMeta,
	Option<crate::schema::FinalizationMarker>,
) {
	let mut marker = record.finalization.marker;
	marker.log_index = 41;
	marker.term = 1;
	marker.e_safe_index = 41;
	server.committed_response_for(record, marker)
}

/// A stored row and a present witness for the same write, which the consumer cannot
/// prove to be one finalization.
enum Unproved {
	NoIdentity,
	Undecodable,
	AnotherTenant { equal_identity: bool },
	AnotherWrite { equal_identity: bool },
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_an_unproved_stored_outcome_keeps_the_row_and_the_witness() {
	let (_dir, node, server) = fixture("adr0153-unproved").await;
	let cases = [
		Unproved::NoIdentity,
		Unproved::Undecodable,
		Unproved::AnotherTenant {
			equal_identity: true,
		},
		Unproved::AnotherTenant {
			equal_identity: false,
		},
		Unproved::AnotherWrite {
			equal_identity: true,
		},
		Unproved::AnotherWrite {
			equal_identity: false,
		},
	];
	for (index, case) in cases.into_iter().enumerate() {
		let record = witness(&server, 70 + index as u64, 15_370 + index as u64);
		let identity = FinalizationIdentity::of(&record.finalization);
		let mut other = record.finalization.clone();
		other.marker.payload_hash = [0x0D; 32];
		let other_identity = FinalizationIdentity::of(&other);
		let (response, trailing) = committed(&server, &record);
		let decodable = match case {
			Unproved::NoIdentity => {
				server
					.record_mutation_outcome(
						record.write_id,
						tenant(),
						response,
						trailing,
						Some(COUNTS),
						None,
					)
					.await
					.unwrap();
				true
			}
			Unproved::Undecodable => {
				server.mutation_outcomes.put_raw_outcome_for_test(
					record.write_id,
					tenant(),
					&[0xff, 0x01],
				);
				false
			}
			Unproved::AnotherTenant { equal_identity } => {
				let outcome = DurableMutationOutcome::new(
					record.write_id,
					TenantId::new(9),
					response,
					trailing,
					Some(COUNTS),
				);
				server.mutation_outcomes.put_raw_outcome_for_test(
					record.write_id,
					tenant(),
					&postcard::to_stdvec(&outcome).unwrap(),
				);
				server.mutation_outcomes.put_raw_identity_for_test(
					record.write_id,
					tenant(),
					Some(if equal_identity {
						identity
					} else {
						other_identity
					}),
				);
				true
			}
			Unproved::AnotherWrite { equal_identity } => {
				let another_write =
					with_finalization(operation(170 + index as u64), record.finalization.clone());
				let (another_response, another_trailing) = committed(&server, &another_write);
				server
					.mutation_outcomes
					.upsert(
						DurableMutationOutcome::new(
							record.write_id,
							tenant(),
							another_response,
							another_trailing,
							Some(COUNTS),
						),
						Some(if equal_identity {
							identity
						} else {
							other_identity
						}),
					)
					.await
					.unwrap();
				true
			}
		};
		let row_before = decodable.then(|| stored(&server, &record).unwrap());
		let identity_before = server
			.mutation_outcomes
			.stored_identity_for_test(record.write_id, tenant());
		seed(&server, &record, COUNTS).await;

		let error = match server
			.try_reconcile_pending_record_once(&record, PendingFinalizationReplayPath::Reconciler)
			.await
		{
			Ok(_) => panic!("an unproved identity must be refused (case {index})"),
			Err(error) => error,
		};
		assert!(
			error.to_string().contains("unproved"),
			"case {index}: {error}"
		);

		assert!(
			pending(&server, &record).await,
			"case {index}: the witness is kept"
		);
		if let Some(row_before) = row_before {
			assert_eq!(
				stored(&server, &record),
				Some(row_before),
				"case {index}: the row is kept"
			);
		} else {
			assert_eq!(
				server
					.mutation_outcomes
					.resolve(record.write_id, tenant())
					.await
					.expect_err("the damaged row is still there")
					.kind(),
				std::io::ErrorKind::InvalidData
			);
		}
		assert_eq!(
			server
				.mutation_outcomes
				.stored_identity_for_test(record.write_id, tenant()),
			identity_before,
			"case {index}: the identity row is kept"
		);
		server
			.pending_finalizations
			.remove(record.id)
			.await
			.unwrap();
	}
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_ttl_only_difference_still_proves_the_finalization() {
	let (_dir, node, server) = fixture("adr0153-ttl-only").await;
	let record = witness(&server, 80, 15_380);
	seed(&server, &record, COUNTS).await;
	let answer = complete_in_foreground(&server, &record, COUNTS).await;
	let completed = assert_completed_in_foreground(&server, &record, answer, COUNTS).await;

	let mut drifted_write = record.write_id;
	drifted_write.idempotency_ttl_ms = 60_000;
	let drifted = with_finalization(drifted_write, record.finalization.clone());
	assert_eq!(drifted.id, record.id, "the pending id is canonical");
	assert_ne!(drifted.write_id, record.write_id);

	// A late import: proved, retired, nothing written.
	server
		.pending_finalizations
		.upsert(drifted.clone())
		.await
		.unwrap();
	assert_eq!(
		server.reconcile_pending_finalizations_once().await.unwrap(),
		0
	);
	assert_eq!(stored(&server, &record), Some(completed.clone()));
	assert!(!pending(&server, &record).await);

	// A duplicate replay: the stored response, as DUPLICATE.
	server
		.pending_finalizations
		.upsert(drifted.clone())
		.await
		.unwrap();
	let outcome = server.recoverable_pending_outcome_for_record(&drifted);
	let (reply, _) = server
		.replay_write_outcome(tenant(), outcome)
		.await
		.unwrap();
	assert_eq!(reply.status, WriteStatus::DUPLICATE);
	assert_eq!(reply.commit_hlc, completed.response().unwrap().commit_hlc);
	assert_eq!(stored(&server, &record), Some(completed));
	assert!(!pending(&server, &record).await);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_restarted_clock_can_repeat_a_commit_hlc_without_retiring_another_attempt() {
	let (_dir, node, server) = fixture("adr0153-restarted-clock").await;
	let clock = Arc::new(FakeClock::new(15_390));
	let client = hlc(15_390, 4, 0);
	let before_restart =
		HybridLogicalClockDriver::new(server.local_node, clock.clone()).merge(client);
	let after_restart = HybridLogicalClockDriver::new(server.local_node, clock).merge(client);
	assert_eq!(
		before_restart, after_restart,
		"a fresh driver on one node, with a stalled clock and the same client stamp, repeats a stamp"
	);

	let mut first_finalization = witness(&server, 90, 0).finalization;
	first_finalization.marker.commit_hlc = before_restart;
	first_finalization.marker.payload_hash = [0xA1; 32];
	let mut second_finalization = first_finalization.clone();
	second_finalization.marker.commit_hlc = after_restart;
	second_finalization.marker.payload_hash = [0xB2; 32];
	let first = with_finalization(operation(90), first_finalization);
	let second = with_finalization(operation(90), second_finalization);
	assert_eq!(
		first.finalization.marker.epoch,
		second.finalization.marker.epoch
	);
	assert_eq!(
		first.finalization.marker.commit_hlc,
		second.finalization.marker.commit_hlc
	);
	assert_ne!(
		FinalizationIdentity::of(&first.finalization),
		FinalizationIdentity::of(&second.finalization)
	);

	seed(&server, &first, COUNTS).await;
	let answer = complete_in_foreground(&server, &first, COUNTS).await;
	assert_completed_in_foreground(&server, &first, answer, COUNTS).await;
	seed(&server, &second, [2, 0, 0]).await;

	let reconciled = server.reconcile_pending_finalizations_once().await.unwrap();

	assert_eq!(
		reconciled, 1,
		"the second attempt is completed, not retired by the first's outcome"
	);
	assert_eq!(
		server
			.mutation_outcomes
			.stored_identity_for_test(second.write_id, tenant()),
		Some(FinalizationIdentity::of(&second.finalization))
	);
	assert_eq!(
		stored(&server, &second).unwrap().delete_counts,
		Some([2, 0, 0])
	);
	assert!(!pending(&server, &second).await);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_pinned_outcome_from_before_identities_keeps_its_witness() {
	let (_dir, node, server) = fixture("adr0153-pre-identity").await;
	let record = witness(&server, 110, 15_310);
	let (response, trailing) = committed(&server, &record);
	// A row written before this change: the same encoding, with no identity row.
	server
		.record_mutation_outcome(
			record.write_id,
			tenant(),
			response,
			trailing,
			Some(COUNTS),
			None,
		)
		.await
		.unwrap();
	server
		.mutation_outcomes
		.pin(record.write_id, tenant())
		.await
		.unwrap();
	server
		.mutation_outcomes
		.expire_for_test(record.write_id, tenant())
		.await;
	let row = stored(&server, &record).unwrap();

	let resolved = server
		.resolve_mutation_outcome(MutationOutcomeRequestMeta {
			operation_id: record.write_id,
			tenant_id: tenant(),
		})
		.await
		.unwrap();
	assert_eq!(resolved.resolution, MutationResolutionStatus::PRESENT);
	assert_eq!(
		[
			resolved.deleted_count,
			resolved.already_deleted_count,
			resolved.not_found_count,
		],
		COUNTS
	);

	seed(&server, &record, COUNTS).await;
	assert!(
		server
			.try_reconcile_pending_record_once(&record, PendingFinalizationReplayPath::Reconciler)
			.await
			.is_err(),
		"a row with no identity cannot prove the witness final"
	);
	assert!(pending(&server, &record).await);
	assert_eq!(stored(&server, &record), Some(row));
	shutdown_lease_node(node).await;
}

/// Create the typed table and write one row to it. Returns the descriptor and the row's key.
async fn table_with_one_row(
	node: &crate::node::WendelonNode,
	server: &WendelonDataServer,
) -> (
	crate::schema::TableSchemaDescriptor,
	crate::schema::Identity,
) {
	let descriptor = typed_table_descriptor();
	node.raft
		.client_write(WendelonRequest::SchemaUpdate(typed_table_schema_update(
			&descriptor,
		)))
		.await
		.unwrap();
	let batch = typed_table_batch(vec![153]);
	let mut meta = typed_table_meta(&descriptor, batch.num_rows());
	meta.parent_write_id = operation(130);
	let (written, _) = server.table_write(meta, batch.clone()).await.unwrap();
	assert_eq!(written.write.status, WriteStatus::OK);
	let target = validate_table_write_request_batch(
		&meta,
		&batch,
		&descriptor,
		WriterNodeId::from_node_id(server.local_node),
		written.write.commit_hlc,
	)
	.unwrap()
	.key_identities[0];
	(descriptor, target)
}

/// A public table delete of one row, as operation `delete_id`.
fn delete_request(
	descriptor: &crate::schema::TableSchemaDescriptor,
	delete_id: ClientWriteId,
) -> TableDeleteRowsRequestMeta {
	let mut delete: TableDeleteRowsRequestMeta = bytemuck::Zeroable::zeroed();
	delete.parent_write_id = delete_id;
	delete.client_hlc = hlc(20, 0, 52);
	delete.expected_epoch = 1;
	delete.tenant_id = tenant();
	delete.table_object_id = descriptor.table_object_id;
	delete.schema_generation = descriptor.schema_generation;
	delete.row_count = 1;
	delete.durability = DurabilityLevel::QUORUM;
	delete
}

/// Write one row, then delete it through the public table delete. Returns the witness
/// the delete persisted, captured at its commit, and the delete's outcome.
async fn delete_one_row(
	node: &crate::node::WendelonNode,
	server: &WendelonDataServer,
	delete_id: ClientWriteId,
) -> (PendingFinalizationRecord, DurableMutationOutcome) {
	let (descriptor, target) = table_with_one_row(node, server).await;
	let delete = delete_request(&descriptor, delete_id);

	// Hold the delete just after its witness commits, to read the witness it persisted.
	let (ready, release) = server.pending_finalizations.test_commit_gate(2);
	let deleting = tokio::spawn({
		let server = server.clone();
		async move { server.table_delete(delete, vec![target]).await }
	});
	tokio::task::spawn_blocking(move || ready.recv_timeout(GATE_WAIT))
		.await
		.unwrap()
		.expect("the delete must persist its witness");
	let persisted = server
		.pending_finalizations
		.find_by_write_id(tenant(), delete_id)
		.await
		.unwrap()
		.expect("the delete's witness");
	release.send(()).unwrap();
	let (response, _) = deleting.await.unwrap().unwrap();

	assert_eq!(response.write.status, WriteStatus::OK);
	assert_eq!(
		[
			response.deleted_count,
			response.already_deleted_count,
			response.not_found_count,
		],
		[1, 0, 0]
	);
	assert!(
		!pending(server, &persisted).await,
		"the delete completed and removed its witness"
	);
	let outcome = stored(server, &persisted).expect("the delete stored its outcome");
	assert_eq!(outcome.delete_counts, Some([1, 0, 0]));
	assert_eq!(
		server
			.mutation_outcomes
			.stored_identity_for_test(delete_id, tenant()),
		Some(FinalizationIdentity::of(&persisted.finalization)),
		"the delete's stored outcome keeps its completion's identity"
	);
	(persisted, outcome)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_public_delete_is_proved_final_to_a_late_import() {
	let (_dir, node, server) = fixture("adr0153-public-delete-import").await;
	let delete_id = operation(131);
	let (persisted, outcome) = delete_one_row(&node, &server, delete_id).await;

	server
		.pending_finalizations
		.upsert(persisted.clone())
		.await
		.unwrap();
	assert_eq!(
		server.reconcile_pending_finalizations_once().await.unwrap(),
		0
	);

	assert!(
		!pending(&server, &persisted).await,
		"the imported witness is retired"
	);
	assert_eq!(stored(&server, &persisted), Some(outcome));
	assert_eq!(
		server
			.mutation_outcomes
			.stored_identity_for_test(delete_id, tenant()),
		Some(FinalizationIdentity::of(&persisted.finalization))
	);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_public_delete_answers_a_duplicate_replay() {
	let (_dir, node, server) = fixture("adr0153-public-delete-replay").await;
	let delete_id = operation(132);
	let (persisted, outcome) = delete_one_row(&node, &server, delete_id).await;

	server
		.pending_finalizations
		.upsert(persisted.clone())
		.await
		.unwrap();
	let replayed = server.recoverable_pending_outcome_for_record(&persisted);
	let (reply, _) = server
		.replay_write_outcome(tenant(), replayed)
		.await
		.unwrap();

	assert_eq!(reply.status, WriteStatus::DUPLICATE);
	assert_eq!(reply.commit_hlc, outcome.response().unwrap().commit_hlc);
	assert_eq!(stored(&server, &persisted), Some(outcome));
	assert!(!pending(&server, &persisted).await);
	shutdown_lease_node(node).await;
}

/// The stored outcome a `Gone` replay finds, after the witness it read was removed.
enum AfterRemoval {
	/// No outcome was recorded.
	Unknown,
	/// The completed outcome has expired.
	Expired,
	/// The outcome belongs to another commit of the same write.
	AnotherCommit,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_replay_of_a_removed_witness_without_a_proved_outcome_stays_pending() {
	let (_dir, node, server) = fixture("adr0153-gone-replay").await;
	for (index, case) in [
		AfterRemoval::Unknown,
		AfterRemoval::Expired,
		AfterRemoval::AnotherCommit,
	]
	.into_iter()
	.enumerate()
	{
		let sequence = 60 + index as u64;
		let record = witness(&server, sequence, 15_360 + index as u64);
		seed(&server, &record, COUNTS).await;
		let outcome = server.recoverable_pending_outcome_for_record(&record);
		let (reached, release) = server
			.arm_pending_consumer_gate(record.id, PendingFinalizationReplayPath::DuplicateReplay);
		let replay = tokio::spawn({
			let server = server.clone();
			async move { server.replay_write_outcome(tenant(), outcome).await }
		});
		tokio::time::timeout(GATE_WAIT, reached.notified())
			.await
			.expect("the replay must reach the gate after reading the witness");

		let expected = match case {
			AfterRemoval::Unknown => {
				server
					.pending_finalizations
					.remove(record.id)
					.await
					.unwrap();
				None
			}
			AfterRemoval::Expired => {
				let answer = complete_in_foreground(&server, &record, COUNTS).await;
				assert_completed_in_foreground(&server, &record, answer, COUNTS).await;
				server
					.mutation_outcomes
					.expire_for_test(record.write_id, tenant())
					.await;
				None
			}
			AfterRemoval::AnotherCommit => {
				let another = witness(&server, sequence, 15_380 + index as u64);
				seed(&server, &another, [3, 0, 0]).await;
				let answer = complete_in_foreground(&server, &another, [3, 0, 0]).await;
				let completed =
					assert_completed_in_foreground(&server, &another, answer, [3, 0, 0]).await;
				server
					.pending_finalizations
					.remove(record.id)
					.await
					.unwrap();
				Some(completed)
			}
		};
		release.notify_one();
		let (reply, _) = replay.await.unwrap().unwrap();

		assert_eq!(
			reply.status,
			WriteStatus::FINALIZATION_PENDING,
			"an unproved stored outcome keeps the retryable pending answer"
		);
		// Nothing is written: no outcome appears where there was none (or only an expired
		// one, which resolving reclaims), and another commit's outcome is left as it was.
		assert_eq!(stored(&server, &record), expected);
		assert!(!pending(&server, &record).await);
	}
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_delete_that_replays_another_attempts_outcome_answers_it_and_records_nothing() {
	let (_dir, node, server) = fixture("adr0153-delete-replays-another-attempt").await;
	let (descriptor, target) = table_with_one_row(&node, &server).await;
	let delete_id = operation(140);
	let (reached, release) =
		server.arm_delete_attempt_gate(delete_id, DeleteAttemptPoint::AfterReplayCheck);
	let deleting = tokio::spawn({
		let server = server.clone();
		let delete = delete_request(&descriptor, delete_id);
		async move { server.table_delete(delete, vec![target]).await }
	});
	tokio::time::timeout(GATE_WAIT, reached.notified())
		.await
		.expect("the delete must reach the gate after its replay check missed");

	// Another attempt of the operation completes now, with counts this attempt does not plan.
	let other = witness(&server, 140, 15_340);
	assert_eq!(other.write_id, delete_id);
	let identity = FinalizationIdentity::of(&other.finalization);
	let (response, trailing) = committed(&server, &other);
	server
		.record_mutation_outcome(
			delete_id,
			tenant(),
			response,
			trailing,
			Some([0, 1, 0]),
			Some(identity),
		)
		.await
		.unwrap();
	let completed = stored(&server, &other).unwrap();
	release.notify_one();
	let (reply, _) = deleting.await.unwrap().unwrap();

	assert_eq!(
		stored(&server, &other),
		Some(completed),
		"the replaying attempt must not record over the other attempt's outcome"
	);
	assert_eq!(
		server
			.mutation_outcomes
			.stored_identity_for_test(delete_id, tenant()),
		Some(identity)
	);
	assert_eq!(reply.write.status, WriteStatus::DUPLICATE);
	assert_eq!(reply.write.commit_hlc, response.commit_hlc);
	assert_eq!(
		[
			reply.deleted_count,
			reply.already_deleted_count,
			reply.not_found_count,
		],
		[0, 1, 0],
		"the reply carries the stored outcome's counts"
	);
	assert!(
		!node
			.slab
			.lookup(tenant(), target)
			.unwrap()
			.unwrap()
			.is_tombstone,
		"nothing of the replaying attempt was submitted"
	);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_pending_delete_does_not_record_over_a_completion_that_lands_first() {
	let (_dir, node, server) = fixture("adr0153-pending-delete-completion-first").await;
	let (descriptor, target) = table_with_one_row(&node, &server).await;
	// Without Raft the delete's finalization cannot commit, so the attempt answers pending.
	node.raft.shutdown().await.unwrap();
	let delete_id = operation(150);
	let (reached, release) =
		server.arm_delete_attempt_gate(delete_id, DeleteAttemptPoint::BeforeOutcomeRecord);
	let deleting = tokio::spawn({
		let server = server.clone();
		let delete = delete_request(&descriptor, delete_id);
		async move { server.table_delete(delete, vec![target]).await }
	});
	tokio::time::timeout(GATE_WAIT, reached.notified())
		.await
		.expect("the delete must reach the gate before recording its outcome again");

	// The reconciler, woken by the pending answer, completes the delete before that record.
	let persisted = server
		.pending_finalizations
		.find_by_write_id(tenant(), delete_id)
		.await
		.unwrap()
		.expect("the delete's witness");
	let identity = FinalizationIdentity::of(&persisted.finalization);
	let (response, trailing) = committed(&server, &persisted);
	server
		.record_mutation_outcome(
			delete_id,
			tenant(),
			response,
			trailing,
			Some([1, 0, 0]),
			Some(identity),
		)
		.await
		.unwrap();
	let completed = stored(&server, &persisted).unwrap();
	release.notify_one();
	let (reply, _) = deleting.await.unwrap().unwrap();

	assert_eq!(reply.write.status, WriteStatus::FINALIZATION_PENDING);
	assert_eq!(
		stored(&server, &persisted),
		Some(completed),
		"the pending answer must not be recorded over the completion"
	);
	assert_eq!(
		server
			.mutation_outcomes
			.stored_identity_for_test(delete_id, tenant()),
		Some(identity)
	);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_delete_that_finds_its_rows_deleted_by_another_attempt_answers_that_attempt() {
	let (_dir, node, server) = fixture("adr0153-competing-delete").await;
	let (descriptor, target) = table_with_one_row(&node, &server).await;
	let delete_id = operation(160);
	let (reached, release) =
		server.arm_delete_attempt_gate(delete_id, DeleteAttemptPoint::AfterReplayCheck);
	let held = tokio::spawn({
		let server = server.clone();
		let delete = delete_request(&descriptor, delete_id);
		async move { server.table_delete(delete, vec![target]).await }
	});
	tokio::time::timeout(GATE_WAIT, reached.notified())
		.await
		.expect("attempt A must reach the gate after its replay check missed");

	// Attempt B of the same operation deletes the row and completes, while A is held.
	let (winner, _) = server
		.table_delete(delete_request(&descriptor, delete_id), vec![target])
		.await
		.unwrap();
	assert_eq!(winner.write.status, WriteStatus::OK);
	assert_eq!(
		[
			winner.deleted_count,
			winner.already_deleted_count,
			winner.not_found_count,
		],
		[1, 0, 0]
	);
	assert!(
		node.slab
			.lookup(tenant(), target)
			.unwrap()
			.unwrap()
			.is_tombstone
	);
	let completed = server
		.mutation_outcomes
		.stored_outcome_for_test(delete_id, tenant())
		.expect("B's outcome");
	let identity = server
		.mutation_outcomes
		.stored_identity_for_test(delete_id, tenant());
	assert!(identity.is_some(), "B's completion recorded its identity");

	// A resumes, finds the row already tombstoned, and takes the nothing-to-tombstone exit.
	release.notify_one();
	let (reply, _) = held.await.unwrap().unwrap();

	assert_eq!(
		server
			.mutation_outcomes
			.stored_outcome_for_test(delete_id, tenant()),
		Some(completed),
		"A's no-op must not be recorded over B's outcome"
	);
	assert_eq!(
		server
			.mutation_outcomes
			.stored_identity_for_test(delete_id, tenant()),
		identity
	);
	assert_eq!(reply.write.status, WriteStatus::DUPLICATE);
	assert_eq!(reply.write.commit_hlc, winner.write.commit_hlc);
	assert_eq!(
		[
			reply.deleted_count,
			reply.already_deleted_count,
			reply.not_found_count,
		],
		[1, 0, 0],
		"A answers B's counts"
	);
	let cached = server
		.table_delete_idempotency
		.get(&WendelonDataServer::idempotency_key_for(
			tenant(),
			delete_id,
		))
		.map(|entry| *entry.value())
		.expect("the delete cache holds the answer");
	assert_eq!(
		bytemuck::bytes_of(&cached.response),
		bytemuck::bytes_of(&reply),
		"the cache holds the winning outcome's answer"
	);
	shutdown_lease_node(node).await;
}
