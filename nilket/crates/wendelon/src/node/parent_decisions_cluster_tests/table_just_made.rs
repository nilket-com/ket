//! DC-404: a write to a table that was just made, at a node that has not applied it yet. CREATE
//! TABLE is answered when the leader has applied it; the next statement may go to a node that
//! is a little behind. That node waits until it has applied what was committed before the
//! write was asked, and looks again, as it does for a CTAS chunk. A table that does not exist
//! at that cut is still refused, with nothing recorded.
//!
//! Staged, not timed: one follower's apply of the CREATE is held.
use super::read_after_alter::{alter_update, with_nullable_note};
use super::schema_unservable::{anything_recorded, apply_directly};
use super::*;

/// A second table of `first`'s shape; nobody has made it.
fn unmade_table(first: &TableSchemaDescriptor) -> TableSchemaDescriptor {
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
