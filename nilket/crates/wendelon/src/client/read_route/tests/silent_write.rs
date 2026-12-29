//! DC-381 RED: a write whose stream opens and whose node then says nothing, on the scripted
//! nodes of the reads. A cached connection to a killed node behaves so for 300 s.

use super::*;
use crate::client::core::{TableWriteRequest, TableWriteResult};
use crate::schema::{ClientWriteId, DurabilityLevel, TableWriteRequestMeta, WriteStatus};
use arrow::array::{Int64Array, RecordBatch};

/// The caller's deadline of every write here.
const DEADLINE: u64 = 10_000;
/// Quiet for `FIRST_ANSWER_QUIET`, then `STATUS_WAIT` without an answer.
const LEFT_AFTER: u64 = 2_000;

fn write_id(sequence_no: u64) -> ClientWriteId {
	ClientWriteId {
		client_uuid: [7; 16],
		sequence_no,
		idempotency_ttl_ms: 1000,
		_pad: 0,
	}
}

fn write_request(sequence_no: u64) -> TableWriteRequest {
	let descriptor = descriptor();
	let payload = RecordBatch::try_new(
		Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
		vec![Arc::new(Int64Array::from(vec![1]))],
	)
	.unwrap();
	let mut meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
	meta.parent_write_id = write_id(sequence_no);
	meta.expected_epoch = 1;
	meta.tenant_id = TenantId::ZERO;
	meta.table_object_id = descriptor.table_object_id;
	meta.schema_generation = descriptor.schema_generation;
	meta.row_count = 1;
	meta.durability = DurabilityLevel::QUORUM;
	TableWriteRequest {
		meta,
		descriptor,
		payload,
		deadline: Some(tokio::time::Instant::now().into_std() + ms(DEADLINE)),
	}
}

/// Node 1 leads, takes every write and every STATUS, and answers none. The others answer
/// writes at once and name `leader` in a STATUS. Every node decides one identity once.
fn silent_leader(leader: Option<u32>) -> Setup {
	Setup {
		reads: vec![(1, vec![Read::Silence; 8])],
		parent_decisions: true,
		..Setup::silent_first(leader)
	}
}

impl Fixture {
	/// One write by the public call, with how long it took.
	async fn write(&self, sequence_no: u64) -> (TableWriteResult, u64) {
		let began = self.elapsed();
		let result = tokio::time::timeout(
			ms(600_000),
			self.client.table_write(write_request(sequence_no)),
		)
		.await
		.expect("the call ended")
		.expect("the write has a response");
		(result, self.elapsed() - began)
	}

	/// The nodes that got the write `sequence_no`, in order.
	fn wrote(&self, sequence_no: u64) -> Vec<u32> {
		self.nodes(Got::Write(write_id(sequence_no)))
	}
}

/// R1: the node that has the write is silent and another one would answer.
#[tokio::test(start_paused = true)]
async fn a_write_whose_node_is_silent_is_answered_by_another() {
	let fixture = start(silent_leader(Some(2)));
	let (result, took) = fixture.write(1).await;
	let seen = fixture.seen();
	assert_eq!(
		result.response.write.status,
		WriteStatus::OK,
		"after {took} ms: {seen:?}"
	);
	assert!(near(took, LEFT_AFTER), "after {took} ms: {seen:?}");
	let nodes = fixture.wrote(1);
	assert_eq!(nodes.len(), 2, "{seen:?}");
	assert_eq!(nodes[0], 1, "{seen:?}");
	assert_ne!(nodes[1], 1, "{seen:?}");
}

/// What names the silent node again before the second write.
#[derive(Clone, Copy, Debug)]
enum Again {
	/// Nothing: what the client remembers by itself.
	Memory,
	/// A topology snapshot in which it still leads.
	Snapshot,
	/// A living node's answer that sends the write to it.
	Hint,
}

/// R2: one write has found the node silent. The next one must not be sent there, whatever
/// names that node again.
async fn the_next_write_leaves_the_silent_node_alone(again: Again) {
	let fixture = start(silent_leader(Some(1)));
	fixture.write(1).await;
	let between = fixture.seen();
	match again {
		Again::Memory => {}
		Again::Snapshot => {
			let snapshot = fixture.script.status_wire(Some(1), None);
			fixture.client.apply_snapshot(&snapshot);
		}
		Again::Hint => {
			fixture.client.remember_leader(node(2));
			let mut reads = fixture.script.reads.lock().unwrap();
			reads.insert(2, [Read::Redirect(1)].into());
		}
	}
	let (result, took) = fixture.write(2).await;
	let asked: Vec<_> = between
		.iter()
		.filter(|seen| seen.got == Got::Status)
		.map(|seen| (seen.at, seen.node))
		.collect();
	let context = format!(
		"{again:?}: second write after {took} ms at nodes {:?}; STATUS before it (ms, node): {asked:?}",
		fixture.wrote(2)
	);
	assert!(!fixture.wrote(2).contains(&1), "{context}");
	assert_eq!(result.response.write.status, WriteStatus::OK, "{context}");
	assert!(near(took, 0), "{context}");
}

#[tokio::test(start_paused = true)]
async fn the_next_write_is_not_sent_to_the_node_that_was_silent() {
	the_next_write_leaves_the_silent_node_alone(Again::Memory).await;
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_that_names_the_silent_node_does_not_bring_it_back() {
	the_next_write_leaves_the_silent_node_alone(Again::Snapshot).await;
}

#[tokio::test(start_paused = true)]
async fn a_hint_that_names_the_silent_node_does_not_bring_it_back() {
	the_next_write_leaves_the_silent_node_alone(Again::Hint).await;
}

/// Control: with every node alive the write is answered at once by the leader.
#[tokio::test(start_paused = true)]
async fn a_write_to_a_living_leader_is_sent_once() {
	let fixture = start(Setup {
		parent_decisions: true,
		..Setup::default()
	});
	let (result, took) = fixture.write(1).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 0), "after {took} ms");
	assert_eq!(fixture.wrote(1), [1]);
}

/// Control: a node that is slow with the write but answers a STATUS keeps it.
#[tokio::test(start_paused = true)]
async fn a_slow_node_that_answers_status_keeps_the_write() {
	let fixture = start(Setup {
		reads: vec![(1, vec![Read::AnswerAfter(ms(7_000))])],
		parent_decisions: true,
		..Setup::default()
	});
	let (result, took) = fixture.write(1).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 7_000), "after {took} ms");
	assert_eq!(fixture.wrote(1), [1], "{:?}", fixture.seen());
}
