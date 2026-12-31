//! DC-404: a write to a table that was just made, at a node that has not applied it yet. CREATE
//! TABLE is answered when the leader has applied it; the next statement may go to a node that
//! is a little behind. That node waits until it has applied what was committed before the
//! write was asked, and looks again, as it does for a CTAS chunk. A table that does not exist
//! at that cut is still refused, with nothing recorded.
//!
//! Staged, not timed: one follower's apply of the CREATE is held.
use super::read_after_alter::{alter_update, with_nullable_note};
use super::schema_unservable::{anything_recorded, apply_directly};
use super::silent_coordinator::client_at;
use super::*;
use crate::client::TableWriteRequest;
use crate::network::data_server::child_writes::MutationCutFault;

/// A second table of `first`'s shape; nobody has made it.
pub(super) fn unmade_table(first: &TableSchemaDescriptor) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x44; 16]),
		first.schema_generation,
		"analytics",
		"just_made",
		&first.arrow_schema().unwrap(),
		first.row_identity_policy.clone(),
		first.locality_policy.clone(),
		first.record_layout_policy.clone(),
		first.evolution_policy,
	)
	.unwrap()
}

/// What a write is answered at a node whose apply of `update` is held: nothing for a second,
/// and then, the hold released, this.
async fn answered_after_the_hold<F, R>(
	cluster: &Cluster,
	behind: u32,
	update: Vec<u8>,
	table: (TableObjectId, u64),
	write: impl FnOnce(Arc<crate::network::data_server::WendelonDataServer>) -> F,
) -> R
where
	F: std::future::Future<Output = R> + Send + 'static,
	R: Send + std::fmt::Debug + 'static,
{
	let state_machine = cluster.node(behind).state_machine.clone();
	let hold = state_machine.hold_next_schema_update_apply_for_test();
	apply_directly(cluster, update, "the schema update").await;
	tokio::time::timeout(BOUND, hold.entered.notified())
		.await
		.expect("the node's apply is held");
	let known = state_machine
		.read_state(move |state| {
			state
				.table_schemas
				.get(TenantId::ZERO, table.0, table.1)
				.is_some()
		})
		.await;
	assert!(!known, "premise: the node does not know the table yet");
	let mut write = tokio::spawn(write(cluster.node(behind).data_server.clone()));
	if let Ok(answer) = tokio::time::timeout(std::time::Duration::from_secs(1), &mut write).await {
		hold.release.notify_one();
		panic!("answered while the node was behind: {answer:?}");
	}
	hold.release.notify_one();
	tokio::time::timeout(BOUND, write)
		.await
		.expect("answered once the node has caught up")
		.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_insert_into_a_table_just_made_waits_for_the_node() {
	let (cluster, leader, first) = ready().await;
	let made = unmade_table(&first);
	let (id, behind) = row_off_the_leader(&cluster, leader, &made, 1).await;
	let (meta, batch) = (write_meta(&made, 1, uuid_v7()), rows(&made, &[id]));
	let table = (made.table_object_id, made.schema_generation);
	let (answer, _) = answered_after_the_hold(
		&cluster,
		behind,
		schema_update(&made),
		table,
		|server| async move { server.table_write_for_test(meta, batch).await.unwrap() },
	)
	.await;
	assert_committed(&answer, "an INSERT into a table just made");
	write_deadline::shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_delete_from_a_table_just_made_waits_for_the_node() {
	let (cluster, leader, first) = ready().await;
	let made = unmade_table(&first);
	let (id, behind) = row_off_the_leader(&cluster, leader, &made, 1).await;
	let row = schema_unservable::row_identity(&cluster, leader, &made, id);
	let meta = delete_meta(&made);
	let table = (made.table_object_id, made.schema_generation);
	let answer = answered_after_the_hold(
		&cluster,
		behind,
		schema_update(&made),
		table,
		|server| async move { server.table_delete_for_test(meta, vec![row]).await },
	)
	.await;
	assert_eq!(answer.write.status, WriteStatus::OK, "{answer:?}");
	write_deadline::shut_down(cluster).await;
}

/// The same for a generation: the statement after an ALTER names one that the node does not
/// know yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_insert_at_a_generation_just_made_waits_for_the_node() {
	let (cluster, leader, first) = ready().await;
	let altered = with_nullable_note(&first);
	let (id, behind) = row_off_the_leader(&cluster, leader, &first, 1).await;
	let old = rows(&first, &[id]);
	let mut columns = old.columns().to_vec();
	columns.push(Arc::new(StringArray::from(vec![Some("noted")])));
	let batch = RecordBatch::try_new(Arc::new(altered.arrow_schema().unwrap()), columns).unwrap();
	let meta = write_meta(&altered, 1, uuid_v7());
	let table = (altered.table_object_id, altered.schema_generation);
	let (answer, _) = answered_after_the_hold(
		&cluster,
		behind,
		alter_update(&first, &altered),
		table,
		|server| async move { server.table_write_for_test(meta, batch).await.unwrap() },
	)
	.await;
	assert_committed(&answer, "an INSERT at a generation just made");
	write_deadline::shut_down(cluster).await;
}

/// The control: a table that nobody made is refused at every node, soon, with nothing recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_to_a_table_that_nobody_made_is_refused_soon() {
	let (cluster, _, first) = ready().await;
	let unmade = unmade_table(&first);
	for node in NODES {
		let server = cluster.node(node).data_server.clone();
		let meta = write_meta(&unmade, 1, uuid_v7());
		let (answer, _) = tokio::time::timeout(
			std::time::Duration::from_secs(5),
			server.table_write_for_test(meta, rows(&unmade, &[1])),
		)
		.await
		.expect("a refusal within the catch-up's bound")
		.unwrap();
		assert_eq!(
			answer.write.status,
			WriteStatus::INTERNAL_ERROR,
			"{answer:?}"
		);
		assert!(!anything_recorded(&cluster, key_of(&unmade, &meta)).await);
	}
	write_deadline::shut_down(cluster).await;
}

fn fail_the_next_cut(cluster: &Cluster, node: u32, fault: MutationCutFault) {
	let peer = cluster.node(node).data_server.decision_peer_for_test();
	*peer.mutation_cut_fault.lock().unwrap() = Some(fault);
}

fn is_unfailed(cluster: &Cluster, node: u32) -> bool {
	let peer = cluster.node(node).data_server.decision_peer_for_test();
	peer.mutation_cut_fault.lock().unwrap().is_some()
}

fn catch_ups(cluster: &Cluster) -> [usize; 3] {
	NODES.map(|node| {
		let peer = cluster.node(node).data_server.decision_peer_for_test();
		peer.catch_ups.load(std::sync::atomic::Ordering::Relaxed)
	})
}

/// A node that gets no cut, or does not apply it in time, cannot say that a table does not
/// exist. It says "try again", not a refusal, and has recorded nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_cannot_catch_up_does_not_refuse() {
	let (cluster, leader, first) = ready().await;
	let unmade = unmade_table(&first);
	let server = cluster.node(leader).data_server.clone();
	let stalled = (
		WriteStatus::WRITE_STALLED,
		MutationCommitKnowledge::INDETERMINATE,
	);
	for fault in [MutationCutFault::Cut, MutationCutFault::WaitApplied] {
		let meta = write_meta(&unmade, 1, uuid_v7());
		fail_the_next_cut(&cluster, leader, fault);
		let (answer, _) = server
			.table_write_for_test(meta, rows(&unmade, &[1]))
			.await
			.unwrap();
		let write = answer.write;
		assert_eq!(
			(write.status, write.mutation_commit_knowledge()),
			stalled,
			"an INSERT under {fault:?}"
		);
		assert!(!is_unfailed(&cluster, leader), "the fault was reached");
		assert!(!anything_recorded(&cluster, key_of(&unmade, &meta)).await);

		let row = schema_unservable::row_identity(&cluster, leader, &unmade, 1);
		fail_the_next_cut(&cluster, leader, fault);
		let write = server
			.table_delete_for_test(delete_meta(&unmade), vec![row])
			.await
			.write;
		assert_eq!(
			(write.status, write.mutation_commit_knowledge()),
			stalled,
			"a DELETE under {fault:?}"
		);
		assert!(!is_unfailed(&cluster, leader), "the fault was reached");
	}
	write_deadline::shut_down(cluster).await;
}

/// The price of that, known and accepted: a client told "try again" by one node and "no such
/// table" by the next does not know that the first recorded nothing, so its call ends unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_refusal_after_a_node_that_could_not_catch_up_ends_the_call_unknown() {
	let (cluster, leader, first) = ready().await;
	let unmade = unmade_table(&first);
	let (client, _way) = client_at(&cluster, leader);
	let meta = write_meta(&unmade, 1, uuid_v7());
	fail_the_next_cut(&cluster, leader, MutationCutFault::Cut);
	let answer = client
		.table_write(TableWriteRequest {
			meta,
			payload: rows(&unmade, &[1]),
			descriptor: unmade.clone(),
			deadline: Some(std::time::Instant::now() + std::time::Duration::from_secs(20)),
		})
		.await
		.unwrap();
	let write = answer.response.write;
	assert!(!is_unfailed(&cluster, leader), "the fault was reached");
	assert_eq!(
		(write.status, write.mutation_commit_knowledge()),
		(
			WriteStatus::WRITE_STALLED,
			MutationCommitKnowledge::INDETERMINATE
		),
	);
	assert!(!anything_recorded(&cluster, key_of(&unmade, &meta)).await);
	write_deadline::shut_down(cluster).await;
}

/// The wait ends with the caller's time, for an INSERT and for a DELETE.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_is_behind_keeps_no_caller_past_its_time() {
	const LESS_THAN_THE_CATCH_UP: std::time::Duration = std::time::Duration::from_secs(3);
	let (cluster, leader, first) = ready().await;
	let made = unmade_table(&first);
	let (id, behind) = row_off_the_leader(&cluster, leader, &made, 1).await;
	let node = cluster.node(behind);
	let hold = node.state_machine.hold_next_schema_update_apply_for_test();
	apply_directly(&cluster, schema_update(&made), "the CREATE").await;
	tokio::time::timeout(BOUND, hold.entered.notified())
		.await
		.expect("the node's apply is held");
	let mut insert = write_meta(&made, 1, uuid_v7());
	insert.deadline_remaining_millis = 500;
	let (answer, _) = tokio::time::timeout(
		LESS_THAN_THE_CATCH_UP,
		node.data_server
			.table_write_for_test(insert, rows(&made, &[id])),
	)
	.await
	.expect("an INSERT is answered at its caller's deadline")
	.unwrap();
	assert_eq!(answer.write.status, WriteStatus::WRITE_DEADLINE_EXCEEDED);
	let mut delete = delete_meta(&made);
	delete.deadline_remaining_millis = 500;
	let row = schema_unservable::row_identity(&cluster, leader, &made, id);
	let answer = tokio::time::timeout(
		LESS_THAN_THE_CATCH_UP,
		node.data_server.table_delete_for_test(delete, vec![row]),
	)
	.await
	.expect("a DELETE is answered at its caller's deadline");
	assert_eq!(answer.write.status, WriteStatus::WRITE_DEADLINE_EXCEEDED);
	hold.release.notify_one();
	write_deadline::shut_down(cluster).await;
}

/// Only a write that names what its node does not know pays for this.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_whose_table_is_known_does_not_catch_up() {
	let (cluster, leader, first) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let before = catch_ups(&cluster);
	let written = write_through(
		&cluster,
		leader,
		write_meta(&first, 1, uuid_v7()),
		rows(&first, &[1]),
	)
	.await;
	assert_committed(&written, "an INSERT into a table that is known");
	let row = schema_unservable::row_identity(&cluster, leader, &first, 1);
	server
		.table_delete_for_test(delete_meta(&first), vec![row])
		.await;
	assert_eq!(catch_ups(&cluster), before, "a known table");

	let unmade = unmade_table(&first);
	server
		.table_write_for_test(write_meta(&unmade, 1, uuid_v7()), rows(&unmade, &[1]))
		.await
		.unwrap();
	let after: usize = catch_ups(&cluster).iter().sum();
	assert_eq!(
		after,
		before.iter().sum::<usize>() + 1,
		"the counter counts"
	);
	write_deadline::shut_down(cluster).await;
}
