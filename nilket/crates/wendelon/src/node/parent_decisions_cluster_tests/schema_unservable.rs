//! Wendelon ADR 0156 step S2: a ParentDecisions table whose retained schema generations
//! cannot be served (D6) refuses reads, fresh writes, fresh DELETEs and the backup roster
//! by name, while recorded outcomes are still answered and recovery (dropping the index)
//! stays open; admission (D7) refuses the schema updates that would make a table so.
//!
//! The unsafe state is reached by applying an index Create and an ALTER through Raft
//! directly, as two racing DDL requests would; admission refuses each of them on its own.

use super::mixed_generation_reads::{expect_rows, row};
use super::read_after_alter::{alter_update, with_nullable_note};
use super::*;
use crate::consensus::WendelonRequest;
use crate::network::data_server::child_writes::{MutationCutFault, PauseStage};
use crate::schema::{
	IndexObjectId, ReadStatus, SecondaryIndexDescriptor, SecondaryIndexDropRequest,
	TABLE_FIELD_DEFAULT_METADATA_KEY, encode_secondary_index_descriptor,
	encode_secondary_index_drop_request,
};

const INDEX: IndexObjectId = IndexObjectId::new([0x56; 16]);

/// The fixture's index on `v`, at `descriptor`'s generation.
pub(super) fn index_on(descriptor: &TableSchemaDescriptor) -> SecondaryIndexDescriptor {
	SecondaryIndexDescriptor::for_table_column(INDEX, "events_v_idx", descriptor, "v").unwrap()
}

/// A distinct intent for every schema update these tests build.
fn fresh_intent() -> SchemaIntentId {
	static NEXT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(1);
	let mut intent = [0x56; 16];
	intent[15] = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	SchemaIntentId::new(intent)
}

fn index_update(
	index: &SecondaryIndexDescriptor,
	mutation: SchemaMutationKind,
	payload: Vec<u8>,
) -> SchemaUpdateEnvelope {
	let generation = u64::from(mutation != SchemaMutationKind::Create);
	SchemaUpdateEnvelope {
		contract_version: COMPUTE_STORAGE_CONTRACT_VERSION,
		origin: SchemaIntentOrigin::WendelonOperator,
		tenant_id: TenantId::ZERO,
		object: SchemaObjectRef {
			kind: SchemaObjectKind::Index,
			namespace: index.namespace.clone(),
			name: index.index_name.clone(),
		},
		expected_generation: SchemaGeneration::new(generation),
		requested_generation: SchemaGeneration::new(generation + 1),
		intent_id: fresh_intent(),
		mutation,
		payload,
	}
}

pub(super) fn index_create(index: &SecondaryIndexDescriptor) -> SchemaUpdateEnvelope {
	index_update(
		index,
		SchemaMutationKind::Create,
		encode_secondary_index_descriptor(index).unwrap(),
	)
}

fn index_drop(index: &SecondaryIndexDescriptor) -> SchemaUpdateEnvelope {
	index_update(
		index,
		SchemaMutationKind::Drop,
		encode_secondary_index_drop_request(&SecondaryIndexDropRequest {
			index_object_id: index.index_object_id,
		})
		.unwrap(),
	)
}

/// `descriptor` at its next generation: its columns, then `added`.
pub(super) fn with_column(
	descriptor: &TableSchemaDescriptor,
	added: Field,
) -> TableSchemaDescriptor {
	let mut fields: Vec<Field> = descriptor
		.arrow_schema()
		.unwrap()
		.fields()
		.iter()
		.map(|field| field.as_ref().clone())
		.collect();
	fields.push(added);
	TableSchemaDescriptor::new_with_layout(
		descriptor.table_object_id,
		descriptor.schema_generation + 1,
		&descriptor.namespace,
		&descriptor.table_name,
		&Schema::new(fields),
		descriptor.row_identity_policy.clone(),
		descriptor.locality_policy.clone(),
		descriptor.record_layout_policy.clone(),
		descriptor.evolution_policy,
	)
	.unwrap()
}

fn counted_with_default(default: &str) -> Field {
	Field::new("count", DataType::Int32, false).with_metadata(
		[(
			TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(),
			default.to_owned(),
		)]
		.into(),
	)
}

/// Applies `bytes` through Raft at the leader, past admission; it must apply.
pub(super) async fn apply_directly(cluster: &Cluster, bytes: Vec<u8>, what: &str) {
	let leader = cluster.leader().await;
	let response = cluster
		.node(leader)
		.raft
		.client_write(WendelonRequest::SchemaUpdate(bytes))
		.await
		.unwrap_or_else(|error| panic!("{what}: {error}"));
	assert_eq!(
		response.data,
		crate::consensus::WendelonResponse::Success,
		"{what} applies"
	);
}

/// Waits until every node's own applied state says `table` is unservable, or not.
pub(super) async fn until_every_node(cluster: &Cluster, table: TableObjectId, unservable: bool) {
	let by = tokio::time::Instant::now() + BOUND;
	for node in NODES {
		loop {
			let now = cluster
				.node(node)
				.state_machine
				.read_state(move |state| {
					state
						.table_schema_unservable(TenantId::ZERO, table)
						.is_some()
				})
				.await;
			if now == unservable {
				break;
			}
			assert!(
				tokio::time::Instant::now() < by,
				"node {node} never applied unservable = {unservable}"
			);
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}
}

/// Makes the fixture's table unservable the way two racing DDL requests could: its index
/// (at generation 1), then an additive ALTER, both applied directly. Returns generation 2.
async fn index_then_alter(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
) -> TableSchemaDescriptor {
	apply_directly(
		cluster,
		encode_schema_update_envelope_v1(&index_create(&index_on(descriptor))).unwrap(),
		"the index",
	)
	.await;
	let altered = with_nullable_note(descriptor);
	apply_directly(cluster, alter_update(descriptor, &altered), "the ALTER").await;
	until_every_node(cluster, descriptor.table_object_id, true).await;
	altered
}

pub(super) fn row_identity(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	id: i64,
) -> crate::schema::Identity {
	cluster
		.node(leader)
		.data_server
		.row_identity_and_locality_for_test(
			TenantId::ZERO,
			descriptor,
			&named_rows(descriptor, &[(id, "x")]),
		)
		.0
}

fn delete_key(
	descriptor: &TableSchemaDescriptor,
	meta: &crate::schema::TableDeleteRowsRequestMeta,
) -> ParentKey {
	ParentKey {
		tenant: TenantId::ZERO,
		namespace: ParentNamespace::Table(descriptor.table_object_id),
		client_uuid: meta.parent_write_id.client_uuid,
		sequence_no: meta.parent_write_id.sequence_no,
	}
}

/// Whether the leader holds a decision body or a noop for `key`.
pub(super) async fn anything_recorded(cluster: &Cluster, key: ParentKey) -> bool {
	let leader = cluster.leader().await;
	cluster
		.node(leader)
		.state_machine
		.read_state(move |state| {
			let decisions = state.decisions.as_ref().unwrap();
			decisions
				.bodies()
				.values()
				.any(|body| body.claim.key == key)
				|| decisions.noops().values().any(|noop| noop.body.key == key)
		})
		.await
}

pub(super) fn assert_unservable_refusal(write: &crate::schema::WriteResponseMeta, what: &str) {
	assert_eq!(
		(write.status, write.mutation_commit_knowledge()),
		(
			WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE,
			MutationCommitKnowledge::INDETERMINATE
		),
		"{what}: {write:?}"
	);
}

async fn shut_down(cluster: Cluster) {
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// D6 end to end: once the table is unservable every node refuses its reads before any
/// row, a fresh write and a fresh DELETE are refused (27, INDETERMINATE) with nothing
/// recorded under their identities, recorded outcomes are answered as before, and the
/// backup roster refuses the table by name. Dropping the index stays open; once it is
/// removed, fresh writes and DELETEs commit again and reads answer every row over both
/// retained generations, among them one written before the ALTER, and the backup roster
/// takes the table at its latest generation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unservable_table_refuses_fresh_work_answers_recorded_work_and_recovers() {
	let (cluster, leader, descriptor) = ready().await;
	let table = descriptor.table_object_id;
	let written_meta = write_meta(&descriptor, 1, uuid_v7());
	let written = write_through(
		&cluster,
		leader,
		written_meta,
		named_rows(&descriptor, &[(1, "one")]),
	)
	.await;
	assert_committed(&written, "row 1");
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(2, "two")]),
		)
		.await,
		"row 2",
	);
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(5, "five")]),
		)
		.await,
		"row 5",
	);
	let deleted_meta = delete_meta(&descriptor);
	let deleted = delete_through(
		&cluster,
		leader,
		deleted_meta,
		vec![row_identity(&cluster, leader, &descriptor, 2)],
	)
	.await;
	assert_eq!(counts(&deleted), [1, 0, 0], "{deleted:?}");

	let altered = index_then_alter(&cluster, &descriptor).await;

	// Reads: refused at every node, at either generation, before any row.
	for node in NODES {
		for at in [&descriptor, &altered] {
			let answer = read_at(&cluster, node, at).await;
			assert_eq!(
				answer.status,
				Some(ReadStatus::TABLE_SCHEMA_UNSERVABLE),
				"generation {} at {node}: {answer:?}",
				at.schema_generation
			);
			assert!(answer.batches.is_empty(), "no row at {node}");
		}
	}

	// A fresh write and a fresh DELETE: refused, nothing recorded.
	let leader = cluster.leader().await;
	let fresh_write = write_meta(&descriptor, 1, uuid_v7());
	let refused = write_through(
		&cluster,
		leader,
		fresh_write,
		named_rows(&descriptor, &[(3, "three")]),
	)
	.await;
	assert_unservable_refusal(&refused.write, "a fresh write");
	assert!(!anything_recorded(&cluster, key_of(&descriptor, &fresh_write)).await);
	let fresh_delete = delete_meta(&descriptor);
	let refused = delete_through(
		&cluster,
		leader,
		fresh_delete,
		vec![row_identity(&cluster, leader, &descriptor, 1)],
	)
	.await;
	assert_unservable_refusal(&refused.write, "a fresh DELETE");
	assert!(!anything_recorded(&cluster, delete_key(&descriptor, &fresh_delete)).await);
	// The same identity is refused again: nothing was bound to it.
	let again = write_through(
		&cluster,
		leader,
		fresh_write,
		named_rows(&descriptor, &[(3, "three")]),
	)
	.await;
	assert_unservable_refusal(&again.write, "the fresh write, retried");

	// Recorded outcomes are answered as recorded.
	let retried = write_through(
		&cluster,
		leader,
		written_meta,
		named_rows(&descriptor, &[(1, "one")]),
	)
	.await;
	assert_committed(&retried, "a committed write, retried");
	assert_eq!(retried.write.commit_hlc, written.write.commit_hlc);
	let retried = delete_through(
		&cluster,
		leader,
		deleted_meta,
		vec![row_identity(&cluster, leader, &descriptor, 2)],
	)
	.await;
	assert_eq!(retried.write.status, WriteStatus::OK, "{retried:?}");
	assert_eq!(counts(&retried), [1, 0, 0]);
	assert_eq!(retried.write.commit_hlc, deleted.write.commit_hlc);

	// The backup roster refuses the table by name.
	let hold = begin_hold_through_raft(&cluster, 0x0156).await;
	let leader = cluster.leader().await;
	let roster = cluster
		.node(leader)
		.state_machine
		.read_state(move |state| crate::logical_backup::roster::roster_at(state, hold))
		.await;
	assert_eq!(
		roster,
		Err(
			crate::logical_backup::roster::RosterRefusal::SchemaGenerationsUnsafe {
				tenant_id: TenantId::ZERO,
				table_object_id: table,
			}
		)
	);
	release_hold_through_raft(&cluster, hold).await;

	// Recovery: the index drop is applied and collected; the table is servable again.
	apply_directly(
		&cluster,
		encode_schema_update_envelope_v1(&index_drop(&index_on(&descriptor))).unwrap(),
		"the index drop",
	)
	.await;
	cluster
		.until("the dropped index is removed", move |state| {
			state.secondary_indexes.get(TenantId::ZERO, INDEX).is_none()
		})
		.await;
	until_every_node(&cluster, table, false).await;
	let leader = cluster.leader().await;
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(4, "four")]),
		)
		.await,
		"a fresh write after recovery",
	);
	let recovered = delete_through(
		&cluster,
		leader,
		delete_meta(&descriptor),
		vec![row_identity(&cluster, leader, &descriptor, 1)],
	)
	.await;
	assert_eq!(recovered.write.status, WriteStatus::OK, "{recovered:?}");
	assert_eq!(counts(&recovered), [1, 0, 0]);
	// Reads are served again over both retained generations: the surviving rows were written
	// at generation 1, one before the ALTER and one after the recovery.
	expect_rows(
		&cluster,
		&altered,
		&[
			row([Some("4"), Some("four"), None]),
			row([Some("5"), Some("five"), None]),
		],
		"after recovery",
	)
	.await;
	let hold = begin_hold_through_raft(&cluster, 0x0157).await;
	let leader = cluster.leader().await;
	let roster = cluster
		.node(leader)
		.state_machine
		.read_state(move |state| crate::logical_backup::roster::roster_at(state, hold))
		.await
		.expect("a servable table can be backed up");
	let backed_up: Vec<_> = roster
		.tables
		.iter()
		.filter(|entry| entry.descriptor.table_object_id == table)
		.map(|entry| &entry.descriptor)
		.collect();
	assert_eq!(backed_up, [&altered]);
	release_hold_through_raft(&cluster, hold).await;
	shut_down(cluster).await;
}

/// D6, the write interleaving: attempt A saw its key absent, then its table unservable
/// at its cut; a copy B of the same request had cleared its own check before the table
/// became unservable and reserved. A's ordered relookup answers B's record, never 27:
/// once B has committed, and while B is still only Reserved (A resumes B's claim).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_that_saw_its_table_unservable_answers_a_copy_that_crossed_the_check() {
	let (cluster, leader, descriptor) = ready().await;
	let mut held = Vec::new();
	for id in [11_i64, 12] {
		let batch = rows(&descriptor, &[id]);
		let primary = cluster
			.node(leader)
			.data_server
			.primary_for_test(TenantId::ZERO, &descriptor, &batch)
			.await
			.expect("every position is leased");
		let server = cluster.node(primary).data_server.clone();
		let meta = write_meta(&descriptor, 1, uuid_v7());
		// A: absent, held before its check.
		let (reached, a_release) = server.pause_coordinator_for_test(PauseStage::AfterAbsent);
		let a = spawn_write(&cluster, primary, meta, batch.clone());
		reached.notified().await;
		// B: past its check (the table is still servable), Reserved, held.
		let (reached, b_release) = server.pause_coordinator_for_test(PauseStage::AfterReserve);
		let b = spawn_write(&cluster, primary, meta, batch);
		reached.notified().await;
		let reserved = record_of(&cluster, key_of(&descriptor, &meta))
			.await
			.expect("B reserved");
		assert_eq!(reserved.status, ParentStatus::Reserved);
		held.push((server, meta, a, a_release, b, b_release, reserved));
	}

	index_then_alter(&cluster, &descriptor).await;

	// Each A now checks at a cut that sees the table unservable, and is held there.
	let mut checked = Vec::new();
	for (server, meta, a, a_release, b, b_release, reserved) in held {
		let (reached, release) =
			server.pause_coordinator_for_test(PauseStage::AfterSchemaUnservable);
		a_release.notify_one();
		reached.notified().await;
		checked.push((meta, a, release, b, b_release, reserved));
	}
	let mut checked = checked.into_iter();

	// B commits first; A's relookup finds it Accepted.
	let (meta, a, a_release, b, b_release, reserved) = checked.next().unwrap();
	b_release.notify_one();
	let b = b.await.unwrap();
	assert_committed(&b, "B, accepted first");
	a_release.notify_one();
	let a = a.await.unwrap();
	assert_committed(&a, "A behind an accepted copy");
	assert_eq!(a.write.commit_hlc, reserved.claim.commit_hlc);
	assert_eq!(b.write.commit_hlc, reserved.claim.commit_hlc);
	let record = record_of(&cluster, key_of(&descriptor, &meta))
		.await
		.unwrap();
	assert!(matches!(record.status, ParentStatus::Accepted { .. }));

	// B still Reserved: A's relookup finds the reservation and resumes its claim.
	let (meta, a, a_release, b, b_release, reserved) = checked.next().unwrap();
	a_release.notify_one();
	let a = a.await.unwrap();
	assert_committed(&a, "A behind a reserved copy");
	b_release.notify_one();
	let b = b.await.unwrap();
	assert_committed(&b, "B, reserved first");
	let record = record_of(&cluster, key_of(&descriptor, &meta))
		.await
		.unwrap();
	assert_eq!(
		record.claim, reserved.claim,
		"the reserved claim is accepted"
	);
	assert_eq!(a.write.commit_hlc, reserved.claim.commit_hlc);
	assert_eq!(b.write.commit_hlc, reserved.claim.commit_hlc);
	shut_down(cluster).await;
}

/// D6, the DELETE interleaving at its evaluation: copy B of a DELETE cleared its check
/// before the table became unservable and is held at its evaluation; attempt A then sees
/// the table unservable at its own cut. B records its outcome (a tombstone, or a noop for
/// a row never written), and A's ordered relookup answers that record, never 27.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_delete_that_saw_its_table_unservable_answers_a_copy_that_crossed_the_check() {
	let (cluster, leader, descriptor) = ready().await;
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(21, "x")]),
		)
		.await,
		"row 21",
	);
	let mut held = Vec::new();
	// Row 21 is matched; row 29 was never written.
	for (id, expected) in [(21_i64, [1, 0, 0]), (29, [0, 0, 1])] {
		let row = row_identity(&cluster, leader, &descriptor, id);
		let entry = cluster
			.node(leader)
			.data_server
			.primary_for_test(
				TenantId::ZERO,
				&descriptor,
				&named_rows(&descriptor, &[(id, "x")]),
			)
			.await
			.expect("every position is leased");
		let server = cluster.node(entry).data_server.clone();
		let meta = delete_meta(&descriptor);
		let (reached, b_release) = server.pause_coordinator_for_test(PauseStage::DeleteEvaluation);
		let b = {
			let server = server.clone();
			tokio::spawn(async move { server.table_delete_for_test(meta, vec![row]).await })
		};
		reached.notified().await;
		held.push((server, meta, row, b, b_release, expected));
	}

	index_then_alter(&cluster, &descriptor).await;

	for (server, meta, row, b, b_release, expected) in held {
		let (reached, a_release) = server.pause_coordinator_for_test(PauseStage::DeleteEvaluation);
		let a = {
			let server = server.clone();
			tokio::spawn(async move { server.table_delete_for_test(meta, vec![row]).await })
		};
		// A evaluated nothing: its cut saw the table unservable.
		reached.notified().await;
		b_release.notify_one();
		let b = b.await.unwrap();
		assert_eq!(b.write.status, WriteStatus::OK, "B: {b:?}");
		assert_eq!(counts(&b), expected, "B: {b:?}");
		a_release.notify_one();
		let a = a.await.unwrap();
		assert_eq!(a.write.status, WriteStatus::OK, "A: {a:?}");
		assert_eq!(
			a.write.mutation_commit_knowledge(),
			MutationCommitKnowledge::COMMITTED,
			"A: {a:?}"
		);
		assert_eq!(counts(&a), expected, "A answers B's record");
		if expected == [1, 0, 0] {
			assert_eq!(a.write.commit_hlc, b.write.commit_hlc);
		}
	}
	shut_down(cluster).await;
}

/// D6: the check's own cut failing, or waiting for it to apply failing, answers stalled
/// (WRITE_STALLED, INDETERMINATE) with nothing proposed or recorded; the same identity
/// then commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_failed_schema_check_cut_or_wait_answers_stalled_and_records_nothing() {
	let (cluster, leader, descriptor) = ready().await;
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(31, "x")]),
		)
		.await,
		"row 31",
	);
	for fault in [MutationCutFault::Cut, MutationCutFault::WaitApplied] {
		// A write, at its coordinator.
		let batch = rows(&descriptor, &[32]);
		let primary = cluster
			.node(leader)
			.data_server
			.primary_for_test(TenantId::ZERO, &descriptor, &batch)
			.await
			.expect("every position is leased");
		let server = cluster.node(primary).data_server.clone();
		let meta = write_meta(&descriptor, 1, uuid_v7());
		*server
			.decision_peer_for_test()
			.mutation_cut_fault
			.lock()
			.unwrap() = Some(fault);
		let (stalled, _) = server
			.table_write_for_test(meta, batch.clone())
			.await
			.unwrap();
		assert_eq!(
			(
				stalled.write.status,
				stalled.write.mutation_commit_knowledge()
			),
			(
				WriteStatus::WRITE_STALLED,
				MutationCommitKnowledge::INDETERMINATE
			),
			"a write under {fault:?}: {stalled:?}"
		);
		assert!(
			server
				.decision_peer_for_test()
				.mutation_cut_fault
				.lock()
				.unwrap()
				.is_none(),
			"the fault was reached"
		);
		assert!(!anything_recorded(&cluster, key_of(&descriptor, &meta)).await);
		assert_committed(
			&write_retrying(&server, meta, batch).await,
			"the same write, after the fault",
		);

		// A DELETE, at the node that evaluates it.
		let row = row_identity(&cluster, leader, &descriptor, 31);
		let entry = cluster
			.node(leader)
			.data_server
			.primary_for_test(
				TenantId::ZERO,
				&descriptor,
				&named_rows(&descriptor, &[(31, "x")]),
			)
			.await
			.expect("every position is leased");
		let server = cluster.node(entry).data_server.clone();
		let meta = delete_meta(&descriptor);
		*server
			.decision_peer_for_test()
			.mutation_cut_fault
			.lock()
			.unwrap() = Some(fault);
		let stalled = server.table_delete_for_test(meta, vec![row]).await;
		assert_eq!(
			(
				stalled.write.status,
				stalled.write.mutation_commit_knowledge()
			),
			(
				WriteStatus::WRITE_STALLED,
				MutationCommitKnowledge::INDETERMINATE
			),
			"a DELETE under {fault:?}: {stalled:?}"
		);
		assert!(
			server
				.decision_peer_for_test()
				.mutation_cut_fault
				.lock()
				.unwrap()
				.is_none(),
			"the fault was reached"
		);
		assert!(!anything_recorded(&cluster, delete_key(&descriptor, &meta)).await);
		let answered = delete_through(&cluster, entry, meta, vec![row]).await;
		assert_eq!(answered.write.status, WriteStatus::OK, "{answered:?}");
	}
	shut_down(cluster).await;
}

/// D6 at a lagging coordinator: the cut a fresh write's check takes is the leader's, so a
/// follower that has not yet applied the entry that made its table unservable waits for it
/// before it reads, and refuses. Here the table is at generation 2 everywhere, the
/// follower F's apply of the next schema update is held, and a raw index Create commits
/// through the leader: F's own applied state still says servable. A fresh write
/// coordinated by F passes its cut while the hold is still active, cannot answer until the
/// hold is released, and then answers 27, INDETERMINATE, with nothing recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lagging_coordinator_waits_for_its_cut_and_refuses_the_unservable_table() {
	let (cluster, _, descriptor) = ready().await;
	let table = descriptor.table_object_id;
	let altered = with_nullable_note(&descriptor);
	apply_directly(&cluster, alter_update(&descriptor, &altered), "the ALTER").await;
	let by = tokio::time::Instant::now() + BOUND;
	for node in NODES {
		loop {
			let generations = cluster
				.node(node)
				.state_machine
				.read_state(move |state| {
					state
						.table_schemas
						.generations_of(TenantId::ZERO, table)
						.len()
				})
				.await;
			if generations == 2 {
				break;
			}
			assert!(
				tokio::time::Instant::now() < by,
				"node {node} never applied the ALTER"
			);
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}
	until_every_node(&cluster, table, false).await;

	// F: a follower that coordinates the row's write.
	let leader = cluster.leader().await;
	let (id, follower) = row_off_the_leader(&cluster, leader, &descriptor, 41).await;
	let hold = cluster
		.node(follower)
		.state_machine
		.hold_next_schema_update_apply_for_test();
	apply_directly(
		&cluster,
		encode_schema_update_envelope_v1(&index_create(&index_on(&altered))).unwrap(),
		"the raw index Create",
	)
	.await;
	tokio::time::timeout(BOUND, hold.entered.notified())
		.await
		.expect("F's apply of the index Create is held");
	let unservable_at = |node: u32| {
		let state_machine = cluster.node(node).state_machine.clone();
		async move {
			state_machine
				.read_state(move |state| {
					state
						.table_schema_unservable(TenantId::ZERO, table)
						.is_some()
				})
				.await
		}
	};
	assert!(
		unservable_at(cluster.leader().await).await,
		"premise: unservable at the leader"
	);
	assert!(
		!unservable_at(follower).await,
		"premise: F's own applied state lags, still servable"
	);

	let server = cluster.node(follower).data_server.clone();
	let (reached, release) = server.pause_coordinator_for_test(PauseStage::AfterSchemaCut);
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let mut write = {
		let server = server.clone();
		let batch = rows(&descriptor, &[id]);
		tokio::spawn(async move { server.table_write_for_test(meta, batch).await })
	};
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("F's write reaches its schema cut");
	// The pause first: the hold is still active, so a check that waits for its cut is
	// still waiting a second later.
	release.notify_one();
	if let Ok(answered) = tokio::time::timeout(std::time::Duration::from_secs(1), &mut write).await
	{
		panic!(
			"F answered while its apply of the unservable entry was held: {:?}",
			answered.map(|inner| inner.map(|(response, _)| response))
		);
	}
	hold.release.notify_one();
	let (answer, _) = tokio::time::timeout(BOUND, write)
		.await
		.expect("F answers once the hold is released")
		.unwrap()
		.unwrap();
	assert_unservable_refusal(&answer.write, "a fresh write at the lagging coordinator");
	assert!(!anything_recorded(&cluster, key_of(&descriptor, &meta)).await);
	assert!(unservable_at(follower).await, "F caught up");
	shut_down(cluster).await;
}

/// One schema update through the leader's control route, as an operator.
pub(super) async fn submit(
	cluster: &Cluster,
	envelope: &SchemaUpdateEnvelope,
) -> crate::network::control_server::SchemaUpdateResponseWire {
	use crate::network::control_server::{CONTROL_REASON_NOT_LEADER, SchemaUpdateResponseWire};
	use crate::network::core::{HRFT_MAGIC, HrftFrame};
	use crate::network::server::{HrftService, RequestContext};
	use crate::network::tls::{ActorIdentity, ActorRole};
	use crate::schema::{FrameHeader, MsgType};
	let meta = encode_schema_update_envelope_v1(envelope).unwrap();
	let operator = ActorIdentity::new(
		ActorRole::Operator,
		None,
		None,
		Vec::new(),
		b"adr0156-operator".to_vec(),
	)
	.unwrap();
	let by = tokio::time::Instant::now() + BOUND;
	loop {
		let leader = cluster.leader().await;
		let frame = HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: MsgType::SCHEMA_UPDATE_REQ.0,
				flags: 0,
				stream_id: 156,
				meta_len: meta.len() as u32,
				arrow_len: 0,
				trailing_len: 0,
			},
			meta: crate::network::pool::PooledBuf::orphan(meta.clone()),
			arrow_payload: None,
			trailing: None,
		};
		let context = RequestContext {
			remote: Some(crate::schema::NodeId {
				id: 99,
				_reserved: 0,
			}),
			actor: operator.clone(),
		};
		let response = cluster
			.node(leader)
			.router
			.handle_frame(context, frame)
			.await
			.unwrap()
			.expect("a response frame");
		let response: SchemaUpdateResponseWire =
			crate::network::wire::decode(&response.meta).unwrap();
		if response.reason_code != CONTROL_REASON_NOT_LEADER || tokio::time::Instant::now() >= by {
			return response;
		}
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
	}
}

pub(super) fn table_update(
	previous: &TableSchemaDescriptor,
	next: &TableSchemaDescriptor,
) -> SchemaUpdateEnvelope {
	SchemaUpdateEnvelope {
		contract_version: COMPUTE_STORAGE_CONTRACT_VERSION,
		origin: SchemaIntentOrigin::WendelonOperator,
		tenant_id: TenantId::ZERO,
		object: SchemaObjectRef {
			kind: SchemaObjectKind::Table,
			namespace: next.namespace.clone(),
			name: next.table_name.clone(),
		},
		expected_generation: SchemaGeneration::new(previous.schema_generation),
		requested_generation: SchemaGeneration::new(next.schema_generation),
		intent_id: fresh_intent(),
		mutation: SchemaMutationKind::Alter,
		payload: encode_table_schema_descriptor_v1(next).unwrap(),
	}
}

pub(super) fn assert_refused_at_admission(
	response: &crate::network::control_server::SchemaUpdateResponseWire,
	what: &str,
) {
	assert!(!response.accepted, "{what}: {response:?}");
	assert_eq!(
		response.reason_code,
		crate::network::control_server::CONTROL_REASON_INVALID_CONFIG,
		"{what}: {response:?}"
	);
	assert!(
		response
			.message
			.as_deref()
			.is_some_and(|message| message
				.starts_with("SCHEMA_UPDATE_REJECT_UNSERVABLE_UNDER_PARENT_DECISIONS")),
		"{what}: {response:?}"
	);
}

/// The catalog shape at the leader: retained generations and index rows of the table.
async fn shape(cluster: &Cluster, table: TableObjectId) -> (usize, usize) {
	let leader = cluster.leader().await;
	cluster
		.node(leader)
		.state_machine
		.read_state(move |state| {
			(
				state
					.table_schemas
					.generations_of(TenantId::ZERO, table)
					.len(),
				state
					.secondary_indexes
					.for_table(TenantId::ZERO, table)
					.len(),
			)
		})
		.await
}

/// D7 at the leader's control route under ParentDecisions: an ALTER of an indexed table,
/// an index on an altered table and an ALTER with an unsupported new default are each
/// refused by name with nothing applied; the index drop is admitted, and after its
/// removal the ALTER and a supported default are admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn parent_decisions_admission_refuses_each_update_that_would_make_a_table_unservable() {
	let (cluster, _, descriptor) = ready().await;
	let table = descriptor.table_object_id;
	let index = index_on(&descriptor);
	let altered = with_nullable_note(&descriptor);

	let created = submit(&cluster, &index_create(&index)).await;
	assert!(created.accepted, "the index on one generation: {created:?}");
	// (a) An ALTER of the indexed table.
	assert_refused_at_admission(
		&submit(&cluster, &table_update(&descriptor, &altered)).await,
		"an ALTER of an indexed table",
	);
	assert_eq!(shape(&cluster, table).await, (1, 1), "nothing applied");
	// Recovery stays open: the drop is admitted; once collected, the ALTER is too.
	let dropped = submit(&cluster, &index_drop(&index)).await;
	assert!(dropped.accepted, "the index drop: {dropped:?}");
	cluster
		.until("the dropped index is removed", move |state| {
			state.secondary_indexes.get(TenantId::ZERO, INDEX).is_none()
		})
		.await;
	let alter = submit(&cluster, &table_update(&descriptor, &altered)).await;
	assert!(alter.accepted, "the ALTER without an index: {alter:?}");
	cluster
		.until("both generations retained", move |state| {
			state
				.table_schemas
				.generations_of(TenantId::ZERO, table)
				.len()
				== 2
		})
		.await;
	// (b) An index on the altered table.
	assert_refused_at_admission(
		&submit(&cluster, &index_create(&index_on(&altered))).await,
		"an index on an altered table",
	);
	assert_eq!(shape(&cluster, table).await, (2, 0), "nothing applied");
	// (c) An ALTER whose new column's default is outside the grammar; a supported one is
	// admitted.
	for unsupported in ["1.5", " 1", "one"] {
		assert_refused_at_admission(
			&submit(
				&cluster,
				&table_update(
					&altered,
					&with_column(&altered, counted_with_default(unsupported)),
				),
			)
			.await,
			unsupported,
		);
	}
	assert_eq!(shape(&cluster, table).await, (2, 0), "nothing applied");
	let supported = submit(
		&cluster,
		&table_update(&altered, &with_column(&altered, counted_with_default("-1"))),
	)
	.await;
	assert!(supported.accepted, "a supported default: {supported:?}");
	shut_down(cluster).await;
}
