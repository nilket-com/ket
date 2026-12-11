//! ADR 0153: a late finalizer serves the terminal outcome instead of rewriting it.
//!
//! These controls use only interfaces that exist with and without the fix, so the same
//! file runs on both sides of the RED/GREEN comparison. Each race holds the consumer at
//! the pending-consumer gate after it has its observation of the witness and before it
//! takes the claim, and asserts that the gate was reached before the foreground
//! completion runs.
use crate::consensus::TenantFinalization;
use crate::metrics::PendingFinalizationReplayPath;
use crate::network::data_server::tests::{
	bootstrap_tempdir, hlc, shutdown_lease_node, tenant, typed_table_descriptor, typed_table_meta,
};
use crate::network::data_server::{BifurcatedTableWrite, WendelonDataServer};
use crate::network::mutation_outcomes::DurableMutationOutcome;
use crate::network::pending_finalizations::PendingFinalizationRecord;
use crate::node::{NodeBootstrapConfig, WendelonNode};
use crate::schema::{
	ClientWriteId, DurabilityLevel, FinalizationMarker, Identity, MutationCommitKnowledge,
	WriteResponseMeta, WriteStatus,
};
use std::time::Duration;

pub(super) const COUNTS: [u32; 3] = [1, 0, 0];
pub(super) const GATE_WAIT: Duration = Duration::from_secs(60);

pub(super) async fn fixture(
	tag: &str,
) -> (
	crate::test_support::TestDir,
	WendelonNode,
	WendelonDataServer,
) {
	let dir = bootstrap_tempdir(tag);
	let node = WendelonNode::bootstrap_single_node(NodeBootstrapConfig::dev(
		153,
		dir.to_path_buf(),
		"127.0.0.1:0".into(),
	))
	.await
	.unwrap();
	let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
	while node.raft.current_leader().await != Some(node.local_node.id) {
		assert!(
			tokio::time::Instant::now() < deadline,
			"leader wait expired"
		);
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	// Only the consumer each control drives may touch its witness.
	node.handles.pending_finalization_reconciler.abort();
	while !node.handles.pending_finalization_reconciler.is_finished() {
		assert!(
			tokio::time::Instant::now() < deadline,
			"reconciler cancellation expired"
		);
		tokio::task::yield_now().await;
	}
	let server = node.data_server.as_ref().clone().with_lease_gate(false);
	(dir, node, server)
}

pub(super) fn operation(sequence: u64) -> ClientWriteId {
	ClientWriteId {
		client_uuid: [0x53; 16],
		sequence_no: sequence,
		idempotency_ttl_ms: 30_000,
		_pad: 0,
	}
}

/// A witness as a producer persists it: log coordinates zero.
pub(super) fn witness(
	server: &WendelonDataServer,
	sequence: u64,
	physical_ms: u64,
) -> PendingFinalizationRecord {
	PendingFinalizationRecord::new(
		operation(sequence),
		true,
		TenantFinalization {
			marker: FinalizationMarker {
				log_index: 0,
				term: 0,
				epoch: 1,
				commit_hlc: hlc(physical_ms, 0, server.local_node.id),
				payload_hash: [0x53; 32],
				e_safe_index: 0,
				durability: DurabilityLevel::QUORUM,
				_pad: [0; 7],
			},
			tenant_id: tenant(),
			key_identity: Identity::new([0x53; 32]),
			charged_bytes: 153,
			record_count: 1,
		},
	)
}

pub(super) async fn seed(
	server: &WendelonDataServer,
	record: &PendingFinalizationRecord,
	counts: [u32; 3],
) {
	server
		.pending_finalizations
		.upsert_with_delete_counts(record.clone(), Some(counts))
		.await
		.unwrap();
}

/// The producer's own completion: claim, resolve, complete with its counts.
pub(super) async fn complete_in_foreground(
	server: &WendelonDataServer,
	record: &PendingFinalizationRecord,
	counts: [u32; 3],
) -> (WriteResponseMeta, Option<FinalizationMarker>) {
	let claim = server
		.try_claim_pending_finalization(record.id)
		.expect("the foreground holds the claim");
	let resolution = server.resolve_pending_finalization(record).await.unwrap();
	let answer = server
		.complete_pending_finalization(record, resolution, Some(counts))
		.await
		.unwrap();
	drop(claim);
	answer
}

pub(super) fn stored(
	server: &WendelonDataServer,
	record: &PendingFinalizationRecord,
) -> Option<DurableMutationOutcome> {
	server
		.mutation_outcomes
		.stored_outcome_for_test(record.write_id, record.finalization.tenant_id)
}

pub(super) async fn pending(
	server: &WendelonDataServer,
	record: &PendingFinalizationRecord,
) -> bool {
	server
		.pending_finalizations
		.get(record.id)
		.await
		.unwrap()
		.is_some()
}

/// The foreground completed and removed the witness; returns the outcome it stored.
pub(super) async fn assert_completed_in_foreground(
	server: &WendelonDataServer,
	record: &PendingFinalizationRecord,
	(response, _trailing): (WriteResponseMeta, Option<FinalizationMarker>),
	counts: [u32; 3],
) -> DurableMutationOutcome {
	assert_eq!(response.status, WriteStatus::OK);
	assert_eq!(
		response.mutation_commit_knowledge(),
		MutationCommitKnowledge::COMMITTED
	);
	assert!(
		!pending(server, record).await,
		"the foreground completion removes its witness"
	);
	let completed = stored(server, record).expect("the foreground stored its outcome");
	assert_eq!(completed.delete_counts, Some(counts));
	completed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_stale_sweep_leaves_a_completed_delete_and_its_counts() {
	let (_dir, node, server) = fixture("adr0153-stale-sweep").await;
	let record = witness(&server, 1, 15_301);
	seed(&server, &record, COUNTS).await;
	let (reached, release) =
		server.arm_pending_consumer_gate(record.id, PendingFinalizationReplayPath::Reconciler);
	let sweep = tokio::spawn({
		let server = server.clone();
		async move { server.reconcile_pending_finalizations_once().await }
	});
	tokio::time::timeout(GATE_WAIT, reached.notified())
		.await
		.expect("the sweep must reach the gate holding its snapshot");

	let answer = complete_in_foreground(&server, &record, COUNTS).await;
	let completed = assert_completed_in_foreground(&server, &record, answer, COUNTS).await;
	release.notify_one();
	let reconciled = sweep.await.unwrap().unwrap();

	assert_eq!(
		stored(&server, &record),
		Some(completed),
		"the stale sweep must not rewrite the completed outcome"
	);
	assert_eq!(reconciled, 0, "the sweep completed nothing");
	assert!(!pending(&server, &record).await);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_stale_duplicate_replay_answers_the_completed_delete() {
	let (_dir, node, server) = fixture("adr0153-stale-replay").await;
	let record = witness(&server, 2, 15_302);
	seed(&server, &record, COUNTS).await;
	let outcome = server.recoverable_pending_outcome_for_record(&record);
	let (reached, release) =
		server.arm_pending_consumer_gate(record.id, PendingFinalizationReplayPath::DuplicateReplay);
	let replay = tokio::spawn({
		let server = server.clone();
		async move { server.replay_write_outcome(tenant(), outcome).await }
	});
	tokio::time::timeout(GATE_WAIT, reached.notified())
		.await
		.expect("the replay must reach the gate after reading the witness");

	let answer = complete_in_foreground(&server, &record, COUNTS).await;
	let completed = assert_completed_in_foreground(&server, &record, answer, COUNTS).await;
	release.notify_one();
	let (reply, reply_trailing) = replay.await.unwrap().unwrap();

	assert_eq!(
		stored(&server, &record),
		Some(completed.clone()),
		"the stale replay must not rewrite the completed outcome"
	);
	assert_eq!(reply.status, WriteStatus::DUPLICATE);
	let original = completed.response().unwrap();
	assert_eq!(reply.commit_hlc, original.commit_hlc);
	assert_eq!(reply.log_index, original.log_index);
	assert_eq!(reply_trailing, completed.finalization().unwrap());
	assert!(!pending(&server, &record).await);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_a_late_import_of_a_completed_witness_is_retired() {
	let (_dir, node, server) = fixture("adr0153-late-import").await;
	for await_finalization in [true, false] {
		let mut meta = typed_table_meta(&typed_table_descriptor(), 1);
		meta.parent_write_id = operation(30 + u64::from(await_finalization));
		meta.await_finalization = u8::from(await_finalization);
		let bifurcated = BifurcatedTableWrite {
			children: Vec::new(),
			parent_key_identity: Identity::new([0x5C; 32]),
			payload_hash: [0x5C; 32],
			charged_bytes: 153,
			record_count: 1,
			record_body_compression_policy: Default::default(),
		};
		let record = server.pending_finalization_record_for_table(
			&meta,
			&bifurcated,
			hlc(
				15_330 + u64::from(await_finalization),
				0,
				server.local_node.id,
			),
		);
		assert_eq!(
			(
				record.finalization.marker.log_index,
				record.finalization.marker.term,
				record.finalization.marker.e_safe_index,
			),
			(0, 0, 0),
			"the producer builds its witness with zero coordinates"
		);
		seed(&server, &record, COUNTS).await;
		let answer = complete_in_foreground(&server, &record, COUNTS).await;
		let completed = assert_completed_in_foreground(&server, &record, answer, COUNTS).await;
		assert_eq!(
			completed.finalization().unwrap().is_some(),
			await_finalization,
			"a marker is stored only when the write awaits finalization"
		);

		// A late import, as `import_pending_witnesses_from_peer` makes it: a plain upsert
		// with no counts.
		server
			.pending_finalizations
			.upsert(record.clone())
			.await
			.unwrap();
		assert!(pending(&server, &record).await);
		let reconciled = server.reconcile_pending_finalizations_once().await.unwrap();

		assert_eq!(
			stored(&server, &record),
			Some(completed),
			"the late import must not rewrite the completed outcome (await_finalization={await_finalization})"
		);
		assert_eq!(reconciled, 0);
		assert!(
			!pending(&server, &record).await,
			"the recreated witness is retired"
		);
	}
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_an_unfinished_pending_delete_is_still_completed_with_its_counts() {
	let (_dir, node, server) = fixture("adr0153-ordinary-pending").await;
	let record = witness(&server, 4, 15_304);
	seed(&server, &record, COUNTS).await;
	assert!(stored(&server, &record).is_none());

	let reconciled = server.reconcile_pending_finalizations_once().await.unwrap();

	assert_eq!(reconciled, 1);
	let completed = stored(&server, &record).expect("the sweep stored the outcome");
	assert_eq!(completed.delete_counts, Some(COUNTS));
	let response = completed.response().unwrap();
	assert_eq!(response.status, WriteStatus::OK);
	assert_eq!(
		response.mutation_commit_knowledge(),
		MutationCommitKnowledge::COMMITTED
	);
	assert!(!pending(&server, &record).await);
	shutdown_lease_node(node).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adr0153_another_commit_of_the_same_write_is_not_taken_as_final() {
	let (_dir, node, server) = fixture("adr0153-another-commit").await;
	let first = witness(&server, 5, 15_305);
	let second = witness(&server, 5, 15_315);
	assert_eq!(first.write_id, second.write_id);
	assert_ne!(first.id, second.id);
	seed(&server, &first, COUNTS).await;
	let answer = complete_in_foreground(&server, &first, COUNTS).await;
	assert_completed_in_foreground(&server, &first, answer, COUNTS).await;

	seed(&server, &second, [2, 0, 0]).await;
	let reconciled = server.reconcile_pending_finalizations_once().await.unwrap();

	assert_eq!(reconciled, 1, "the second commit is completed, not retired");
	let outcome = stored(&server, &second).expect("an outcome for the write");
	assert_eq!(outcome.delete_counts, Some([2, 0, 0]));
	assert_eq!(
		outcome.response().unwrap().commit_hlc,
		second.finalization.marker.commit_hlc
	);
	assert!(!pending(&server, &second).await);
	shutdown_lease_node(node).await;
}
