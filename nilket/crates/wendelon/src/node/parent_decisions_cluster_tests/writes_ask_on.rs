//! "Try again" does not end a write while its caller has time: a client's write sent while the
//! cluster changes its leader, while a range changes its holder, or to a node that was taken out,
//! goes on until it is decided. And what can never be decided is not asked on.
use super::silent_coordinator::{Mute, client_at};
use super::*;
use crate::client::{TableDeleteRowsRequest, TableWriteRequest, WendelonClient};
use crate::schema::WriteResponseMeta;
use openraft::ChangeMembers;
use std::time::{Duration, Instant};

const CALLER: Duration = Duration::from_secs(20);
/// A leader has `DECISION_RPC_DEADLINE`, 5 s, to answer. An election takes less than one.
const NOT_THE_WHOLE_WAIT: Duration = Duration::from_secs(3);

struct Told {
	sent: Duration,
	took: Duration,
	write: WriteResponseMeta,
}

impl std::fmt::Debug for Told {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(
			f,
			"sent at {:?}, {:?} after {:?}, {:?}",
			self.sent,
			self.write.status,
			self.took,
			self.write.mutation_commit_knowledge()
		)
	}
}

async fn insert(
	client: &WendelonClient,
	descriptor: &TableSchemaDescriptor,
	rows: &[(i64, &str)],
	caller: Duration,
) -> WriteResponseMeta {
	let request = TableWriteRequest {
		meta: write_meta(descriptor, rows.len(), uuid_v7()),
		payload: named_rows(descriptor, rows),
		descriptor: descriptor.clone(),
		deadline: Some(Instant::now() + caller),
	};
	client.table_write(request).await.unwrap().response.write
}

/// One write each `every`, each of its own row, whatever became of the one before.
fn a_stream_of(
	client: &Arc<WendelonClient>,
	descriptor: &TableSchemaDescriptor,
	rows: &[i64],
	every: Duration,
	began: Instant,
) -> Vec<tokio::task::JoinHandle<Told>> {
	let one = |(n, row): (usize, &i64)| {
		let (client, descriptor, row) = (client.clone(), descriptor.clone(), *row);
		tokio::spawn(async move {
			tokio::time::sleep(every * n as u32).await;
			let sent = began.elapsed();
			let write = insert(&client, &descriptor, &[(row, "x")], CALLER).await;
			let took = began.elapsed() - sent;
			Told { sent, took, write }
		})
	};
	rows.iter().enumerate().map(one).collect()
}

/// Every write is told it is committed, and each row is there once.
async fn all_committed(
	cluster: &Cluster,
	at: u32,
	descriptor: &TableSchemaDescriptor,
	rows: &[i64],
	writes: Vec<tokio::task::JoinHandle<Told>>,
) {
	let mut told = Vec::new();
	for write in writes {
		told.push(write.await.unwrap());
	}
	let longest = told.iter().map(|told| told.took).max().unwrap();
	let not: Vec<_> = told
		.iter()
		.filter(|told| told.write.status != WriteStatus::OK)
		.collect();
	eprintln!(
		"asked on: {} of {} writes not committed, the longest took {longest:?}",
		not.len(),
		told.len()
	);
	assert!(not.is_empty(), "{} of {}: {not:?}", not.len(), told.len());
	let expected = rows.iter().map(|row| (*row, "x".to_owned())).collect();
	expect_at(cluster, at, descriptor, &expected, "each row once").await;
}

/// `count` rows whose ranges `holder` has.
async fn rows_held_by(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	holder: u32,
	count: usize,
) -> Vec<i64> {
	let server = &cluster.node(holder).data_server;
	let mut found = Vec::new();
	for id in 1..2_000 {
		let row = named_rows(descriptor, &[(id, "x")]);
		let lineage = server.lineage_for_test(TenantId::ZERO, descriptor, &row);
		if lineage.await.expect("every position is leased").1.holder.id == holder {
			found.push(id);
		}
		if found.len() == count {
			return found;
		}
	}
	panic!("{holder} has fewer than {count} of rows 1..2000");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn writes_sent_while_a_new_leader_is_elected_commit() {
	let (mut cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	// Its ranges stay where they are: only the leader is missing.
	let at = NODES.into_iter().find(|id| *id != leader).unwrap();
	let rows = rows_held_by(&cluster, &descriptor, at, 40).await;
	let (client, _) = client_at(&cluster, at);
	let every = Duration::from_millis(50);
	let writes = a_stream_of(&client, &descriptor, &rows, every, Instant::now());
	cluster.close(leader).await;
	all_committed(&cluster, at, &descriptor, &rows, writes).await;
}

async fn writes_while_a_range_changes_its_holder(it_leads: bool) {
	let (mut cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let gone = NODES
		.into_iter()
		.find(|id| (*id == leader) == it_leads)
		.unwrap();
	let at = NODES
		.into_iter()
		.find(|id| *id != leader && *id != gone)
		.unwrap();
	let rows = rows_held_by(&cluster, &descriptor, gone, 25).await;
	let (client, _) = client_at(&cluster, at);
	// The first admitted write records the placement. Nothing is taken over before it.
	let first = insert(&client, &descriptor, &[(rows[0], "x")], CALLER).await;
	assert_eq!(first.status, WriteStatus::OK, "premise: {first:?}");
	cluster.close(gone).await;
	let every = Duration::from_millis(200);
	let writes = a_stream_of(&client, &descriptor, &rows[1..], every, Instant::now());
	all_committed(&cluster, at, &descriptor, &rows, writes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn writes_to_a_range_whose_holder_is_gone_commit() {
	writes_while_a_range_changes_its_holder(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn writes_to_a_range_whose_holder_led_and_is_gone_commit() {
	writes_while_a_range_changes_its_holder(true).await;
}

/// The leader is cut off without a word: what is sent to it is not refused, it is not answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_write_does_not_wait_for_a_leader_that_has_been_replaced() {
	use crate::simulator::network::{
		InjectedSimulatedTransportFault as Fault, SimulatedTransportFaultAction as Action,
		SimulatedTransportFaultOp as Op,
	};
	let (cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let at = NODES.into_iter().find(|id| *id != leader).unwrap();
	let rows = rows_held_by(&cluster, &descriptor, at, 2).await;
	let (client, _) = client_at(&cluster, at);
	let first = insert(&client, &descriptor, &[(rows[0], "x")], CALLER).await;
	assert_eq!(first.status, WriteStatus::OK, "premise: {first:?}");
	for other in NODES.into_iter().filter(|id| *id != leader) {
		for _ in 0..2_000 {
			let silent = Fault::on(Op::OpenBi, Action::Delay(Duration::from_secs(600)));
			let silent = silent.from(node_id(other)).to(node_id(leader));
			cluster.network.inject(silent);
		}
		cluster.network.block_route(node_id(leader), node_id(other));
	}
	let began = Instant::now();
	let write = tokio::spawn({
		let (client, descriptor, row) = (client.clone(), descriptor.clone(), rows[1]);
		async move {
			let write = insert(&client, &descriptor, &[(row, "x")], CALLER).await;
			(began.elapsed(), write)
		}
	});
	let next = agreed_leader(&cluster, leader).await;
	let elected = began.elapsed();
	let (took, write) = write.await.unwrap();
	eprintln!("asked on: {next} leads after {elected:?}; the write took {took:?}: {write:?}");
	assert_eq!(write.status, WriteStatus::OK, "{write:?}");
	assert!(
		took < elected + NOT_THE_WHOLE_WAIT,
		"it waited {took:?}, and there was a leader after {elected:?}"
	);
}

/// The leader that the nodes other than `not` agree on, one of themselves.
async fn agreed_leader(cluster: &Cluster, not: u32) -> u32 {
	let deadline = tokio::time::Instant::now() + BOUND;
	loop {
		let others = NODES.into_iter().filter(|id| *id != not);
		let seen: Vec<_> = others.map(|id| raft_role(cluster, id).2).collect();
		if let Some(leader) = seen[0]
			&& leader != not
			&& seen.iter().all(|named| *named == Some(leader))
		{
			return leader;
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"no leader: {seen:?}"
		);
		tokio::time::sleep(Duration::from_millis(10)).await;
	}
}

/// A node that was taken out of the membership and runs on knows no leader. A client that took it
/// for the leader reaches another within one write, and does not begin there again. (That no node
/// can admit the write with one voter gone is another matter, so its end is not looked at.)
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_client_leaves_a_node_that_knows_no_leader() {
	let (cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let (client, way) = client_at(&cluster, leader);
	let survivors: std::collections::BTreeSet<u32> =
		NODES.into_iter().filter(|id| *id != leader).collect();
	cluster
		.node(leader)
		.raft
		.change_membership(ChangeMembers::ReplaceAllVoters(survivors.clone()), false)
		.await
		.expect("the leader commits its own removal");
	agreed_leader(&cluster, leader).await;
	let mut asked = Vec::new();
	for row in [2, 3] {
		way.asked.lock().unwrap().clear();
		insert(&client, &descriptor, &[(row, "x")], Duration::from_secs(3)).await;
		asked.push(way.asked.lock().unwrap().clone());
	}
	eprintln!("asked on: {leader} was taken out; the writes asked {asked:?}");
	assert!(
		asked[0].iter().any(|id| survivors.contains(id)),
		"the first write asked only {:?}",
		asked[0]
	);
	assert_ne!(asked[1].first(), Some(&leader), "the second began there");
}

/// What a call was told, and how many times a node was asked.
fn told(what: &str, way: &Mute, write: &WriteResponseMeta) -> (String, WriteStatus, usize) {
	let asks = way.asked.lock().unwrap().len();
	eprintln!("asked on: {what}: {:?} after {asks} asks", write.status);
	(what.to_owned(), write.status, asks)
}

/// A write whose rows lie in more ranges than a claim can have children.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_write_over_too_many_ranges_is_refused_at_once() {
	let (cluster, _, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let ids: Vec<i64> = (0..512).collect();
	let named: Vec<(i64, &str)> = ids.iter().map(|id| (*id, "x")).collect();
	let mut starts = std::collections::BTreeSet::new();
	for id in &ids {
		let one = named_rows(&descriptor, &[(*id, "x")]);
		let server = &cluster.node(NODES[0]).data_server;
		let lineage = server.lineage_for_test(TenantId::ZERO, &descriptor, &one);
		starts.insert(lineage.await.expect("every position is leased").0);
	}
	let most = crate::consensus::decisions::MAX_CHILDREN;
	assert!(starts.len() > most, "premise: {} ranges", starts.len());
	// At the holder of the first row, so that no redirect comes before the answer.
	let (_, first) = cluster
		.node(NODES[0])
		.data_server
		.lineage_for_test(
			TenantId::ZERO,
			&descriptor,
			&named_rows(&descriptor, &named),
		)
		.await
		.unwrap();
	let (client, way) = client_at(&cluster, first.holder.id);
	let write = insert(&client, &descriptor, &named, CALLER).await;
	let told = told("too many ranges", &way, &write);
	assert_eq!((told.1, told.2), (WriteStatus::PAYLOAD_TOO_LARGE, 1));
}

/// A table that is being dropped, and one whose drop is complete, take no more writes. One that
/// was accepted before is still told so.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_write_to_a_dropped_table_is_refused_at_once() {
	use crate::consensus::{TableDropPrepareRequest, WendelonRequest, WendelonResponse};
	use crate::integration::compute::{DropOperationId, SchemaGeneration};
	let (cluster, leader, descriptor) = ready().await;
	until_settled(&cluster, &descriptor).await;
	let rows = rows_held_by(&cluster, &descriptor, leader, 2).await;
	let (client, way) = client_at(&cluster, leader);
	let before = TableWriteRequest {
		meta: write_meta(&descriptor, 1, uuid_v7()),
		payload: named_rows(&descriptor, &[(rows[0], "x")]),
		descriptor: descriptor.clone(),
		deadline: Some(Instant::now() + CALLER),
	};
	let first = client.table_write(before.clone()).await.unwrap();
	assert_eq!(first.response.write.status, WriteStatus::OK, "premise");
	let drop_id = DropOperationId {
		tenant_id: TenantId::ZERO,
		table_object_id: descriptor.table_object_id,
		schema_generation: SchemaGeneration::new(descriptor.schema_generation),
	};
	let prepared = cluster
		.node(cluster.leader().await)
		.raft
		.client_write(WendelonRequest::TableDropPrepare(
			TableDropPrepareRequest::current(drop_id, drop_id.schema_generation),
		))
		.await
		.unwrap();
	assert!(matches!(prepared.data, WendelonResponse::Success));
	let mut all = Vec::new();
	for complete in [false, true] {
		if complete {
			let done = move |state: &crate::consensus::raft_storage::SmState| {
				state
					.table_drop_outcomes
					.get(drop_id.tenant_id, drop_id.table_object_id)
					.is_some()
			};
			cluster.until("the drop is complete", done).await;
		}
		let of = |kind: &str| format!("{kind}, the drop complete: {complete}");
		way.asked.lock().unwrap().clear();
		let write = insert(&client, &descriptor, &[(rows[1], "x")], CALLER).await;
		all.push(told(&of("an INSERT"), &way, &write));
		// The first row is there and the second is not: a claim, and the record of nothing.
		for row in [rows[0], rows[1]] {
			way.asked.lock().unwrap().clear();
			let mut meta = delete_meta(&descriptor);
			meta.parent_write_id = write_meta(&descriptor, 1, uuid_v7()).parent_write_id;
			let one = named_rows(&descriptor, &[(row, "x")]);
			let row_key_ids =
				crate::schema::table_row_identities(TenantId::ZERO, &descriptor, &one).unwrap();
			let answer = client.table_delete(TableDeleteRowsRequest {
				meta,
				descriptor: descriptor.clone(),
				row_key_ids,
				deadline: Some(Instant::now() + CALLER),
			});
			let write = answer.await.unwrap().response.write;
			let what = of(&format!("a DELETE of row {row}"));
			all.push(told(&what, &way, &write));
		}
		let again = TableWriteRequest {
			deadline: Some(Instant::now() + CALLER),
			..before.clone()
		};
		let again = client.table_write(again).await.unwrap().response.write;
		assert_eq!(again.status, WriteStatus::OK, "{}", of("the write before"));
	}
	let once =
		|told: &(String, WriteStatus, usize)| told.1 == WriteStatus::INTERNAL_ERROR && told.2 == 1;
	assert!(all.iter().all(once), "{all:?}");
}
