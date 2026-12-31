//! DC-381: a write whose stream opens and whose node then says nothing, on the scripted nodes
//! of the reads. A cached connection to a killed node behaves so for 300 s.

use super::*;
use crate::client::DATA_RETRY_BUDGET;
use crate::client::core::{TableWriteRequest, TableWriteResult};
use crate::client::read_route::STATUS_AGAIN;
use crate::consensus::decisions::RefusalCause;
use crate::network::update_fence::WriteRefusal;
use crate::schema::{
	ClientWriteId, DurabilityLevel, MutationCommitKnowledge, MutationStopReason, PbcRejectCode,
	TableWriteRequestMeta, WriteResponseMeta, WriteStatus,
};
use arrow::array::{Int64Array, RecordBatch};

mod asks_on;
mod back_soon;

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

/// An answer to a write that a script names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Say {
	/// A stall that does not say what it knows.
	Stalled,
	/// "Not decided here", as a node that decides one identity once says it.
	Undecided,
	Backpressured,
	NotLeader(u32),
	/// The same from a coordinator that has sent something: it says that nothing is decided.
	SendsTo(u32),
	/// A refusal out of the operation's record.
	Recorded,
	/// A refusal of this attempt alone.
	Unrecorded,
	Conflict,
	/// An error that says "not committed" without a record.
	Internal,
	TooLarge,
	/// Refused for its schema.
	Rejected,
}

impl Say {
	pub(super) fn put(self, answer: &mut TableWriteResponseMeta) {
		let not_committed = |write: WriteResponseMeta| {
			write.with_mutation_outcome(
				MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
				MutationStopReason::NONE,
			)
		};
		let write = &mut answer.write;
		match self {
			Self::Stalled => write.status = WriteStatus::WRITE_STALLED,
			Self::Undecided => {
				write.status = WriteStatus::WRITE_STALLED;
				*write = write.with_mutation_outcome(
					MutationCommitKnowledge::INDETERMINATE,
					MutationStopReason::NONE,
				);
			}
			Self::Backpressured => write.status = WriteStatus::BACKPRESSURED,
			Self::SendsTo(hint) => {
				Self::NotLeader(hint).put(answer);
				answer.write = answer.write.with_mutation_outcome(
					MutationCommitKnowledge::INDETERMINATE,
					MutationStopReason::NONE,
				);
			}
			Self::NotLeader(hint) => {
				write.status = WriteStatus::NOT_LEADER;
				write.leader_hint = node(hint);
			}
			Self::Recorded | Self::Unrecorded => {
				write.status = WriteStatus::WRITE_REFUSED;
				let refusal = if self == Self::Recorded {
					WriteRefusal::Recorded(RefusalCause::RowChanged)
				} else {
					WriteRefusal::BelowRequestedReplication
				};
				*write = not_committed(*write).with_write_refusal(refusal);
			}
			Self::Conflict => {
				write.status = WriteStatus::WRITE_KEY_CONFLICT;
				*write = not_committed(*write);
			}
			Self::Internal => {
				write.status = WriteStatus::INTERNAL_ERROR;
				*write = not_committed(*write);
			}
			Self::TooLarge => {
				write.status = WriteStatus::PAYLOAD_TOO_LARGE;
				*write = not_committed(*write);
			}
			Self::Rejected => {
				*write = not_committed(*write);
				answer.reject_code = PbcRejectCode::PBC_REJECT_SCHEMA_STALE.0;
			}
		}
	}
}

/// Nodes that are killed and started again at their address.
#[derive(Default)]
pub(super) struct Lives(Mutex<HashMap<u32, (usize, bool)>>);

impl Lives {
	/// The life a dial reaches. While the node is down it reaches none and does not end.
	pub(super) async fn dial(&self, node: u32) -> usize {
		let (life, down) = self.of(node);
		if down {
			std::future::pending::<()>().await;
		}
		life
	}

	fn of(&self, node: u32) -> (usize, bool) {
		*self.0.lock().unwrap().entry(node).or_default()
	}

	pub(super) fn reaches(&self, node: u32, life: usize) -> bool {
		self.of(node) == (life, false)
	}

	fn kill(&self, node: u32) {
		self.0.lock().unwrap().entry(node).or_default().1 = true;
	}

	fn restart(&self, node: u32) {
		let mut lives = self.0.lock().unwrap();
		let life = lives.entry(node).or_default();
		*life = (life.0 + 1, false);
	}
}

/// A stream on a connection whose node is gone: it takes what is sent and never answers.
pub(super) struct DeadStream;

impl AsyncRead for DeadStream {
	fn poll_read(
		self: Pin<&mut Self>,
		_: &mut Context<'_>,
		_: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		Poll::Pending
	}
}

impl AsyncWrite for DeadStream {
	fn poll_write(
		self: Pin<&mut Self>,
		_: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		Poll::Ready(Ok(buf.len()))
	}
	fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Poll::Ready(Ok(()))
	}
	fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Poll::Ready(Ok(()))
	}
}

#[async_trait::async_trait]
impl TransportStream for DeadStream {
	fn stream_id(&self) -> u64 {
		0
	}
	async fn finish(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

/// How a stream takes what is sent: this many bytes at a time, each part after `each`, and
/// nothing more after `parts` of them.
#[derive(Clone, Copy, Debug)]
pub(super) struct Upload {
	bytes: usize,
	each: Duration,
	parts: usize,
}

pub(super) struct SlowStream {
	inner: Box<dyn TransportStream>,
	upload: Upload,
	wait: Pin<Box<tokio::time::Sleep>>,
}

impl SlowStream {
	pub(super) fn new(inner: Box<dyn TransportStream>, upload: Upload) -> Self {
		Self {
			inner,
			upload,
			wait: Box::pin(tokio::time::sleep(upload.each)),
		}
	}
}

impl AsyncRead for SlowStream {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		Pin::new(&mut *self.inner).poll_read(cx, buf)
	}
}

impl AsyncWrite for SlowStream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		if self.upload.parts == 0 {
			return Poll::Pending;
		}
		std::task::ready!(self.wait.as_mut().poll(cx));
		let part = buf.len().min(self.upload.bytes);
		let sent = std::task::ready!(Pin::new(&mut *self.inner).poll_write(cx, &buf[..part]))?;
		self.upload.parts -= 1;
		let next = tokio::time::Instant::now() + self.upload.each;
		self.wait.as_mut().reset(next);
		Poll::Ready(Ok(sent))
	}
	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut *self.inner).poll_flush(cx)
	}
	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut *self.inner).poll_shutdown(cx)
	}
}

#[async_trait::async_trait]
impl TransportStream for SlowStream {
	fn stream_id(&self) -> u64 {
		self.inner.stream_id()
	}
	async fn finish(&mut self) -> std::io::Result<()> {
		self.inner.finish().await
	}
}

fn write_request(sequence_no: u64, deadline: u64) -> TableWriteRequest {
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
		deadline: Some(tokio::time::Instant::now().into_std() + ms(deadline)),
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
		self.write_within(sequence_no, DEADLINE).await
	}

	async fn write_within(&self, sequence_no: u64, deadline: u64) -> (TableWriteResult, u64) {
		let began = self.elapsed();
		let result = tokio::time::timeout(
			ms(600_000),
			self.client
				.table_write(write_request(sequence_no, deadline)),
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

/// A deadline that no call here should come near.
const LONG: u64 = 300_000;
const NOT_SETTLING: [Say; 8] = [
	Say::Stalled,
	Say::Backpressured,
	Say::NotLeader(0),
	Say::NotLeader(1),
	Say::Unrecorded,
	Say::Conflict,
	Say::Internal,
	Say::Rejected,
];
/// Those that spend an attempt when node 1 was left with the write. A redirect to it does not,
/// and neither does a full node.
const SPENDING: [Say; 6] = [
	Say::Stalled,
	Say::NotLeader(0),
	Say::Unrecorded,
	Say::Conflict,
	Say::Internal,
	Say::Rejected,
];

fn knowledge(result: &TableWriteResult) -> MutationCommitKnowledge {
	result.response.write.mutation_commit_knowledge()
}

/// Node 1 leads and answers no STATUS. Each node does this with its writes.
fn writes(first: Vec<Read>, others: Vec<Read>) -> Setup {
	Setup {
		reads: vec![(1, first), (2, others.clone()), (3, others)],
		..silent_leader(Some(2))
	}
}

/// T4: the node misses its STATUS and answers the write after all, while the other node still
/// has it.
#[tokio::test(start_paused = true)]
async fn the_answer_of_the_node_that_was_left_is_the_calls() {
	for (say, status) in [
		(Read::AnswerAfter(ms(3_000)), WriteStatus::OK),
		(
			Read::Says(ms(3_000), Say::Recorded),
			WriteStatus::WRITE_REFUSED,
		),
	] {
		let fixture = start(writes(vec![say], vec![Read::Silence; 3]));
		let (result, took) = fixture.write(1).await;
		assert_eq!(result.response.write.status, status);
		assert!(near(took, 3_000), "after {took} ms");
		assert_eq!(fixture.wrote(1).len(), 2, "{:?}", fixture.seen());
	}
}

/// T10, from the node that was left: an answer that does not settle the write ends nothing.
#[tokio::test(start_paused = true)]
async fn an_answer_of_the_left_node_that_settles_nothing_is_passed_over() {
	for say in NOT_SETTLING {
		let fixture = start(writes(
			vec![Read::Says(ms(3_000), say)],
			vec![Read::AnswerAfter(ms(2_000)); 3],
		));
		let (result, took) = fixture.write(1).await;
		assert_eq!(result.response.write.status, WriteStatus::OK, "{say:?}");
		assert!(near(took, 4_000), "{say:?} after {took} ms");
		assert_eq!(fixture.wrote(1).len(), 2, "{say:?}: {:?}", fixture.seen());
	}
}

/// T10, from the nodes asked later: the node that was left still settles the write.
#[tokio::test(start_paused = true)]
async fn an_answer_of_a_later_node_that_settles_nothing_leaves_the_first_its_answer() {
	for say in SPENDING {
		let fixture = start(writes(
			vec![Read::AnswerAfter(ms(4_000))],
			vec![Read::Says(ms(0), say); 3],
		));
		let (result, took) = fixture.write(1).await;
		assert_eq!(result.response.write.status, WriteStatus::OK, "{say:?}");
		assert!(near(took, 4_000), "{say:?} after {took} ms");
	}
	let fixture = start(writes(
		vec![Read::AnswerAfter(ms(4_000))],
		vec![Read::Cut; 3],
	));
	let (result, took) = fixture.write(1).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 4_000), "after {took} ms");
}

/// T11: the first node is dead for good. Whatever the others say without a record, the call
/// ends unknown, soon after its last attempt and far from its deadline.
#[tokio::test(start_paused = true)]
async fn a_dead_first_node_does_not_hold_the_call_to_its_deadline() {
	let again = STATUS_AGAIN.as_millis() as u64;
	let mut steps = SPENDING.map(|say| Read::Says(ms(0), say)).to_vec();
	steps.push(Read::Cut);
	for step in steps {
		let fixture = start(writes(vec![Read::Silence; 3], vec![step; 3]));
		let (result, took) = fixture.write_within(1, LONG).await;
		assert_eq!(
			knowledge(&result),
			MutationCommitKnowledge::INDETERMINATE,
			"{step:?}: {:?}",
			result.response.write.status
		);
		assert!(
			(LEFT_AFTER..=LEFT_AFTER + again + SLACK).contains(&took),
			"{step:?} after {took} ms"
		);
		let nodes = fixture.wrote(1);
		assert_eq!(
			nodes.iter().filter(|node| **node == 1).count(),
			1,
			"{step:?}: {nodes:?}"
		);
		assert!(nodes.len() <= 1 + DATA_RETRY_BUDGET, "{step:?}: {nodes:?}");
	}
}

/// T11: every node is dead. Each gets the write once, and then the same end.
#[tokio::test(start_paused = true)]
async fn with_every_node_silent_the_call_ends_unknown() {
	let fixture = start(Setup {
		statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
		..writes(vec![Read::Silence; 3], vec![Read::Silence; 3])
	});
	let (result, took) = fixture.write_within(1, LONG).await;
	assert_eq!(knowledge(&result), MutationCommitKnowledge::INDETERMINATE);
	assert!(near(took, 3 * LEFT_AFTER + 5_000), "after {took} ms");
	let mut nodes = fixture.wrote(1);
	nodes.sort_unstable();
	assert_eq!(nodes, [1, 2, 3]);
}

/// T11: a left node that shows itself alive while the call still listens keeps the write.
#[tokio::test(start_paused = true)]
async fn a_left_node_that_is_alive_again_is_waited_for() {
	let mut setup = writes(
		vec![Read::AnswerAfter(ms(30_000))],
		vec![Read::Says(ms(0), Say::Conflict); 3],
	);
	setup.statuses[0] = (1, vec![Status::Silence, Status::Names(Some(1))]);
	let fixture = start(setup);
	let (result, took) = fixture.write_within(1, LONG).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 30_000), "after {took} ms");
}

/// T11: two nodes were left. The first is alive again and its exchange ends without settling the
/// write; the second is dead for good. The first one's life is no reason to wait for the second,
/// whenever its exchange ends: before the last listening, in it, or after it was prolonged.
#[tokio::test(start_paused = true)]
async fn a_node_whose_exchange_has_ended_does_not_prolong_the_wait_for_a_dead_one() {
	let silent = || vec![Read::Silence; 3];
	let every = start(Setup {
		statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
		..writes(silent(), silent())
	});
	every.write_within(1, LONG).await;
	let order = every.wrote(1);
	assert_eq!((order.len(), order[0]), (3, 1), "premise: {order:?}");
	let (dead, last) = (order[1], order[2]);
	// The last attempt ends at 4 s; the listening is over 5 s later, or 10 s if the first node
	// was still at work and alive after the first five.
	for (ends_at, over_at) in [(3_000, 9_000), (6_000, 9_000), (11_000, 14_000)] {
		let fixture = start(Setup {
			reads: vec![
				(1, vec![Read::Says(ms(ends_at), Say::Conflict)]),
				(dead, silent()),
				(last, vec![Read::Says(ms(0), Say::Conflict)]),
			],
			statuses: vec![
				(1, vec![Status::Silence, Status::Names(Some(1))]),
				(dead, vec![Status::Silence]),
				(last, vec![Status::Names(Some(1))]),
			],
			parent_decisions: true,
			..Setup::default()
		});
		let (result, took) = fixture.write_within(1, LONG).await;
		assert_eq!(knowledge(&result), MutationCommitKnowledge::INDETERMINATE);
		assert_eq!(fixture.wrote(1), order, "ends at {ends_at}");
		assert!(near(took, over_at), "ends at {ends_at}: after {took} ms");
	}
}

/// Decision 7: the left node answers a STATUS again while the call is still trying. It is off the
/// client's list then and still leads, and the call has its answer to wait for: it does not get
/// the write a second time.
#[tokio::test(start_paused = true)]
async fn a_left_node_does_not_get_the_same_call_twice() {
	let mut setup = writes(
		vec![Read::Silence; 3],
		vec![Read::Says(ms(8_000), Say::Backpressured), ANSWER],
	);
	setup.statuses = [2, 3].map(|id| (id, vec![Status::Names(Some(1))])).into();
	setup
		.statuses
		.push((1, vec![Status::Silence, Status::Names(Some(1))]));
	let fixture = start(setup);
	let (result, _) = fixture.write_within(1, LONG).await;
	assert!(
		!fixture.client.silent_nodes.holds(node(1)),
		"premise: it is back"
	);
	assert_eq!(fixture.client.leader(), Some(node(1)), "premise: it leads");
	assert_ne!(
		knowledge(&result),
		MutationCommitKnowledge::KNOWN_NOT_COMMITTED
	);
	let nodes = fixture.wrote(1);
	assert_eq!(nodes.len(), 3, "premise: a third attempt: {nodes:?}");
	assert_eq!(
		nodes.iter().filter(|node| **node == 1).count(),
		1,
		"{nodes:?}"
	);
}

/// Decision 3, without a silent node: a refusal ends the call as it did.
#[tokio::test(start_paused = true)]
async fn a_refusal_of_a_living_node_ends_the_call_as_before() {
	for say in [Say::Unrecorded, Say::Conflict, Say::Internal, Say::Rejected] {
		let fixture = start(writes(vec![Read::Says(ms(0), say)], Vec::new()));
		let (result, took) = fixture.write(1).await;
		assert_eq!(
			knowledge(&result),
			MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
			"{say:?}"
		);
		assert!(near(took, 0), "{say:?} after {took} ms");
		assert_eq!(fixture.wrote(1), [1], "{say:?}");
	}
}

/// T3: an upload that goes on is not quiet, though its node answers no STATUS yet; also when it
/// goes on only while the STATUS is out.
#[tokio::test(start_paused = true)]
async fn a_slow_upload_is_not_left() {
	for each in [700, 1_500] {
		let fixture = start(Setup {
			upload: Some((
				1,
				Upload {
					bytes: 100,
					each: ms(each),
					parts: usize::MAX,
				},
			)),
			..writes(vec![ANSWER], Vec::new())
		});
		let (result, took) = fixture.write_within(1, LONG).await;
		assert_eq!(result.response.write.status, WriteStatus::OK);
		assert!(took > 2 * LEFT_AFTER, "the upload took {took} ms");
		assert_eq!(fixture.wrote(1), [1], "{each}: {:?}", fixture.seen());
	}
}

/// Decision 1: an upload that stops is checked like a missing answer.
#[tokio::test(start_paused = true)]
async fn an_upload_that_stops_at_a_silent_node_is_left() {
	let fixture = start(Setup {
		upload: Some((
			1,
			Upload {
				bytes: 100,
				each: ms(0),
				parts: 2,
			},
		)),
		..writes(Vec::new(), Vec::new())
	});
	let (result, took) = fixture.write(1).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, LEFT_AFTER), "after {took} ms");
	assert!(!fixture.wrote(1).contains(&1), "{:?}", fixture.seen());
}

/// T7: a peer without the capability. One identity could be decided twice there, so the write
/// waits as before; the next one passes the node over.
#[tokio::test(start_paused = true)]
async fn without_the_capability_a_write_is_not_sent_again() {
	let fixture = start(Setup {
		parent_decisions: false,
		..silent_leader(Some(1))
	});
	let (result, took) = fixture.write(1).await;
	assert_eq!(
		result.response.write.status,
		WriteStatus::WRITE_DEADLINE_EXCEEDED
	);
	assert!(near(took, DEADLINE), "after {took} ms");
	assert_eq!(fixture.wrote(1), [1]);
	let (result, took) = fixture.write(2).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 0), "after {took} ms");
	assert!(!fixture.wrote(2).contains(&1), "{:?}", fixture.wrote(2));
}

/// T8: a caller that gives up leaves no write running, and a client that is gone asks nobody.
#[tokio::test(start_paused = true)]
async fn nothing_of_a_write_runs_after_its_caller_or_its_client() {
	for given_up_at in [500, 1_500, 2_500, 6_000] {
		let fixture = start(Setup {
			statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
			..writes(vec![Read::Silence; 3], vec![Read::Silence; 3])
		});
		let write = tokio::time::timeout(ms(given_up_at), fixture.write(1)).await;
		assert!(write.is_err(), "given up at {given_up_at} ms");
		let sent = fixture.wrote(1).len();
		tokio::time::sleep(ms(60_000)).await;
		assert_eq!(fixture.wrote(1).len(), sent, "given up at {given_up_at} ms");
		let Fixture {
			script,
			client,
			active_streams,
			..
		} = fixture;
		assert_eq!(Arc::strong_count(&client), 1);
		let factory = Arc::downgrade(client.factory());
		drop(client);
		tokio::task::yield_now().await;
		assert!(factory.upgrade().is_none(), "a task of the client is left");
		assert_eq!(active_streams.load(Ordering::SeqCst), 0);
		let before = script.seen.lock().unwrap().len();
		tokio::time::sleep(ms(120_000)).await;
		assert_eq!(script.seen.lock().unwrap().len(), before);
	}
}

/// T9: no write goes to the node while it is silent, however long, and it is used again once
/// it answers a STATUS. Nothing is asked of it after that.
#[tokio::test(start_paused = true)]
async fn a_silent_node_is_used_again_when_it_answers() {
	let fixture = start(silent_leader(Some(1)));
	fixture.write(1).await;
	for sequence_no in 2..40 {
		tokio::time::sleep(ms(20_000)).await;
		let (result, took) = fixture.write(sequence_no).await;
		assert_eq!(result.response.write.status, WriteStatus::OK);
		assert!(near(took, 0), "write {sequence_no} after {took} ms");
		assert!(!fixture.wrote(sequence_no).contains(&1));
	}
	let answers = |status| {
		let mut statuses = fixture.script.statuses.lock().unwrap();
		statuses.insert(1, [status].into());
	};
	answers(Status::Names(Some(1)));
	fixture.script.reads.lock().unwrap().remove(&1);
	tokio::time::sleep(STATUS_AGAIN + ms(1_100)).await;
	fixture.client.remember_leader(node(1));
	fixture.write(40).await;
	assert_eq!(fixture.wrote(40), [1]);
	fixture.expect_nothing_more().await;
}

/// T9: the node is killed and started again at its address. Its old connection never ends here.
#[tokio::test(start_paused = true)]
async fn a_node_started_again_at_its_address_is_seen_at_its_next_status() {
	let fixture = start(Setup {
		parent_decisions: true,
		..Setup::default()
	});
	fixture.write(1).await;
	assert_eq!(fixture.wrote(1), [1]);
	fixture.lives.kill(1);
	let (result, took) = fixture.write(2).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, LEFT_AFTER), "after {took} ms");
	tokio::time::sleep(ms(60_000)).await;
	fixture.lives.restart(1);
	tokio::time::sleep(STATUS_AGAIN + ms(1_100)).await;
	fixture.client.remember_leader(node(1));
	fixture.write(3).await;
	assert_eq!(fixture.wrote(3), [1]);
}

/// The same with no STATUS in between that could have found the old connection dead: the
/// connection left the cache when the node was found silent.
#[tokio::test(start_paused = true)]
async fn a_node_started_again_at_once_is_seen_at_the_first_status() {
	let fixture = start(Setup {
		parent_decisions: true,
		..Setup::default()
	});
	fixture.write(1).await;
	fixture.lives.kill(1);
	fixture.write(2).await;
	fixture.lives.restart(1);
	assert!(fixture.client.silent_nodes.holds(node(1)));
	tokio::time::sleep(STATUS_AGAIN + ms(100)).await;
	assert!(!fixture.client.silent_nodes.holds(node(1)));
}

/// A node that comes back, takes a STATUS without answering, and is started once more: the
/// connection of its second life does not stay either.
#[tokio::test(start_paused = true)]
async fn a_node_started_twice_is_seen_in_its_last_life() {
	let fixture = start(Setup {
		statuses: vec![(1, vec![Status::Silence])],
		parent_decisions: true,
		..Setup::default()
	});
	fixture.write(1).await;
	fixture.lives.kill(1);
	fixture.write(2).await;
	fixture.lives.restart(1);
	tokio::time::sleep(STATUS_AGAIN + ms(2_000)).await;
	assert!(fixture.client.silent_nodes.holds(node(1)));
	assert!(
		fixture.nodes(Got::Status).contains(&1),
		"premise: it was asked"
	);
	fixture.lives.restart(1);
	let answers = [Status::Names(Some(1))].into();
	fixture.script.statuses.lock().unwrap().insert(1, answers);
	tokio::time::sleep(STATUS_AGAIN + ms(1_100)).await;
	assert!(!fixture.client.silent_nodes.holds(node(1)));
}

/// A write on the connection to the killed node, beside another that has already found it out:
/// the node that was started again answers a STATUS on a new connection, and knows nothing of it.
#[tokio::test(start_paused = true)]
async fn a_restarted_node_does_not_keep_a_write_of_its_former_life() {
	let fixture = start(Setup {
		parent_decisions: true,
		..Setup::default()
	});
	fixture.write(1).await;
	fixture.lives.kill(1);
	// Too late to share the STATUS that the first one sends after its quiet second.
	let second = async {
		tokio::time::sleep(ms(1_500)).await;
		fixture.write(3).await
	};
	let restart = async {
		tokio::time::sleep(ms(LEFT_AFTER + 50)).await;
		fixture.lives.restart(1);
	};
	let ((first, _), (second, took), ()) = tokio::join!(fixture.write(2), second, restart);
	assert_eq!(first.response.write.status, WriteStatus::OK);
	assert_eq!(second.response.write.status, WriteStatus::OK);
	assert!(near(took, LEFT_AFTER), "after {took} ms");
}

/// A node that gives no stream is passed over by the next write too.
#[tokio::test(start_paused = true)]
async fn a_node_that_gave_no_stream_is_not_dialled_by_the_next_write() {
	let fixture = start(Setup {
		parent_decisions: true,
		..Setup::default()
	});
	fixture.lives.kill(1);
	let (_, took) = fixture.write(1).await;
	assert!(near(took, 1_000), "after {took} ms");
	fixture.client.remember_leader(node(1));
	let (result, took) = fixture.write(2).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 0), "after {took} ms");
}

/// With every replica silent the list says nothing, and one that left the membership is off it.
#[tokio::test(start_paused = true)]
async fn the_list_never_leaves_a_write_without_a_node() {
	let fixture = start(Setup {
		statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
		..writes(vec![Read::Silence], vec![Read::Silence])
	});
	fixture.write_within(1, LONG).await;
	for id in [1, 2, 3] {
		assert!(fixture.client.silent_nodes.holds(node(id)), "node {id}");
	}
	let (result, took) = fixture.write(2).await;
	assert_eq!(result.response.write.status, WriteStatus::OK);
	assert!(near(took, 0), "after {took} ms");
	assert_eq!(fixture.wrote(2).len(), 1);
	let mut snapshot = fixture.script.status_wire(None, None);
	snapshot.peers.retain(|peer| peer.node_id == 1);
	fixture.client.apply_snapshot(&snapshot);
	for id in [2, 3] {
		assert!(!fixture.client.silent_nodes.holds(node(id)), "node {id}");
	}
}
