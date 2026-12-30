//! DC-388 on a live cluster: one write has several children at a holder that has gone silent. The
//! holder costs the attempt one child write deadline, not one for each of its children.
use super::write_deadline::shut_down;
use super::*;
use crate::consensus::decisions::{delete_row_position, write_replicas};
use crate::network::core::{HRFT_MAGIC, HrftFrame};
use crate::network::data_server::child_writes::{
	CHILD_WRITE_DEADLINE, ChildWriteMeta, ChildWriteResponse,
};
use crate::network::pool::PooledBuf;
use crate::network::server::{HrftService, RequestContext};
use crate::schema::{FrameHeader, Identity, MsgType};
use std::collections::BTreeMap;
use std::sync::Mutex;

/// What the holder does with a coordinator's child write. Every other frame is served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Does {
	/// Takes it and says nothing.
	Silent,
	/// Ends the stream without an answer to the first; serves the later ones.
	EndsTheFirst,
	/// Refuses the first in an answer; serves the later ones.
	RefusesTheFirst,
}

/// A holder's own service, but for the child writes of `from`.
struct Holder {
	inner: Arc<dyn HrftService>,
	from: u32,
	does: Does,
	/// The ordinals of the child writes that came, in order.
	came: Mutex<Vec<u16>>,
	released: tokio::sync::watch::Receiver<bool>,
}

#[async_trait::async_trait]
impl HrftService for Holder {
	async fn handle_frame(
		&self,
		context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		if frame.header.msg_type != MsgType::TABLE_CHILD_WRITE_REQ.0
			|| context.remote.map(|node| node.id) != Some(self.from)
		{
			return self.inner.handle_frame(context, frame).await;
		}
		let child: ChildWriteMeta = postcard::from_bytes(frame.meta.as_ref()).unwrap();
		let first = {
			let mut came = self.came.lock().unwrap();
			came.push(child.ordinal);
			came.len() == 1
		};
		match self.does {
			Does::Silent => {
				let _ = self.released.clone().wait_for(|released| *released).await;
				Err(std::io::Error::other("a silent holder answers nothing"))
			}
			Does::EndsTheFirst if first => Err(std::io::Error::other("the stream ends here")),
			Does::RefusesTheFirst if first => {
				let meta =
					postcard::to_stdvec(&ChildWriteResponse::Refused("not now".into())).unwrap();
				Ok(Some(HrftFrame {
					header: FrameHeader {
						magic: HRFT_MAGIC,
						version:
							crate::consensus::decision_mode::RAFT_FRAME_VERSION_PARENT_DECISIONS,
						msg_type: MsgType::TABLE_CHILD_WRITE_RESP.0,
						flags: 0,
						stream_id: frame.header.stream_id,
						meta_len: meta.len() as u32,
						arrow_len: 0,
						trailing_len: 0,
					},
					meta: PooledBuf::orphan(meta),
					arrow_payload: None,
					trailing: None,
				}))
			}
			_ => self.inner.handle_frame(context, frame).await,
		}
	}
}

/// `holder`'s service, replaced for the length of a test's fault.
struct Fault {
	service: Arc<Holder>,
	release: tokio::sync::watch::Sender<bool>,
}

impl Fault {
	fn begin(cluster: &Cluster, holder: u32, from: u32, does: Does) -> Self {
		let (release, released) = tokio::sync::watch::channel(false);
		let service = Arc::new(Holder {
			inner: cluster.node(holder).service.clone(),
			from,
			does,
			came: Default::default(),
			released,
		});
		cluster
			.network
			.publish(node_id(holder), &address(holder), service.clone());
		Self { service, release }
	}

	/// The holder serves again. The ordinals that came while it did not.
	fn end(self, cluster: &Cluster, holder: u32) -> Vec<u16> {
		cluster.network.publish(
			node_id(holder),
			&address(holder),
			cluster.node(holder).service.clone(),
		);
		self.release.send_replace(true);
		self.service.came.lock().unwrap().clone()
	}
}

fn identity(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	id: i64,
) -> Identity {
	cluster
		.node(leader)
		.data_server
		.row_identity_and_locality_for_test(TenantId::ZERO, descriptor, &rows(descriptor, &[id]))
		.0
}

/// Rows of one write, each of them a child of its own: `own` at the coordinator, `at_holder` at
/// one other node. Children are written in ring order: the coordinator's is the last of them, or
/// the first where `own_first`.
struct Spread {
	own: i64,
	at_holder: Vec<i64>,
	coordinator: u32,
	holder: u32,
}

impl Spread {
	/// The coordinator's row first: the first row of a write says who coordinates it.
	fn ids(&self) -> Vec<i64> {
		std::iter::once(self.own)
			.chain(self.at_holder.iter().copied())
			.collect()
	}
}

async fn spread(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	children: usize,
	own_first: bool,
) -> Spread {
	let segments = cluster
		.node(leader)
		.state_machine
		.read_state(|state| {
			write_replicas(state, state.decisions.as_ref().unwrap())
				.unwrap()
				.replica_segments()
		})
		.await;
	// One row in each segment that has one, with the segment's primary.
	let mut found: BTreeMap<u64, (i64, u32)> = BTreeMap::new();
	for id in 1..400 {
		let position = delete_row_position(
			TenantId::ZERO,
			descriptor,
			identity(cluster, leader, descriptor, id),
		)
		.unwrap();
		let start = segments
			.iter()
			.find(|segment| segment.start <= position && position <= segment.end)
			.unwrap()
			.start;
		if found.contains_key(&start) {
			continue;
		}
		let primary = cluster
			.node(leader)
			.data_server
			.primary_for_test(TenantId::ZERO, descriptor, &rows(descriptor, &[id]))
			.await
			.expect("every position is leased");
		found.insert(start, (id, primary));
	}
	for coordinator in NODES {
		let mut own = found
			.iter()
			.filter(|(_, (_, primary))| *primary == coordinator);
		let own = if own_first {
			own.next()
		} else {
			own.next_back()
		};
		let Some((at, (own, _))) = own else { continue };
		for holder in NODES.into_iter().filter(|node| *node != coordinator) {
			let at_holder: Vec<i64> = found
				.iter()
				.filter(|(start, (_, primary))| *primary == holder && (*start > at) == own_first)
				.map(|(_, (id, _))| *id)
				.take(children)
				.collect();
			if at_holder.len() == children {
				return Spread {
					own: *own,
					at_holder,
					coordinator,
					holder,
				};
			}
		}
	}
	panic!("no holder with {children} children beside a coordinator: {found:?}");
}

/// How many children of `rsv` the node has stored whole.
async fn stored(cluster: &Cluster, node: u32, rsv: u64) -> Vec<u16> {
	let index = cluster.node(node).slab.persistent_index().unwrap();
	let mut ordinals: Vec<u16> = complete_intents(&index)
		.await
		.into_iter()
		.filter(|intent| intent.rsv == rsv)
		.map(|intent| intent.ordinal)
		.collect();
	ordinals.sort_unstable();
	ordinals
}

/// Three children at a silent holder, then one at the coordinator. The attempt says "try again"
/// after one deadline, has asked the holder once and has written its own child. Sent again when
/// the holder answers, the same write asks it for every child and commits once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_silent_holder_of_three_children_costs_one_deadline() {
	let (cluster, leader, descriptor) = ready().await;
	let spread = spread(&cluster, leader, &descriptor, 3, false).await;
	let (coordinator, holder, ids) = (spread.coordinator, spread.holder, spread.ids());
	let meta = write_meta(&descriptor, ids.len(), uuid_v7());
	let key = key_of(&descriptor, &meta);
	let batch = rows(&descriptor, &ids);

	let fault = Fault::begin(&cluster, holder, coordinator, Does::Silent);
	let started = tokio::time::Instant::now();
	let mut write = spawn_attempt(&cluster, coordinator, meta, batch.clone());
	let first = tokio::time::timeout(CHILD_WRITE_ANSWER_BOUND, &mut write).await;
	let took = started.elapsed();
	let at_answer = records_of(&cluster, key).await;
	let own_stored = stored(&cluster, coordinator, at_answer[0].rsv).await;
	let holder_stored = stored(&cluster, holder, at_answer[0].rsv).await;
	let came = fault.end(&cluster, holder);
	let original = original_after_release(&first, &mut write).await;

	let retried = write_through(&cluster, coordinator, meta, batch).await;
	let records = records_of(&cluster, key).await;
	let reads = reads_everywhere(&cluster, &descriptor).await;
	shut_down(cluster).await;

	let children = &at_answer[0].claim.children;
	assert_eq!(
		children
			.iter()
			.map(|child| child.holder.node)
			.collect::<Vec<_>>(),
		[holder, holder, holder, coordinator],
		"the test's premise: three children at the holder, then the coordinator's"
	);
	let text = first_answer_text(&first);
	let Ok(Ok(Ok((first, _)))) = first else {
		panic!(
			"no answer within {CHILD_WRITE_ANSWER_BOUND:?}, the holder was asked for {came:?}: \
			 {text}; afterwards the attempt gave {original:?}"
		);
	};
	assert!(
		took >= CHILD_WRITE_DEADLINE,
		"the holder has its whole deadline once: {took:?}"
	);
	assert_eq!(came, [0], "the holder is asked once");
	assert_eq!(own_stored, [3], "the coordinator's own child is written");
	// It may keep a copy of the coordinator's child, which came as a copy and not as a child write.
	assert!(
		holder_stored.iter().all(|ordinal| *ordinal == 3),
		"none of its own children at the holder: {holder_stored:?}"
	);
	assert_eq!(
		(first.write.status, first.write.mutation_commit_knowledge()),
		(
			WriteStatus::WRITE_STALLED,
			MutationCommitKnowledge::INDETERMINATE
		),
		"try again: {first:?}"
	);
	assert_eq!(at_answer[0].status, ParentStatus::Reserved);
	assert_committed(&retried, "the same write, sent again");
	assert_eq!(records.len(), 1, "one parent: {records:?}");
	assert_eq!(
		records[0].status,
		ParentStatus::Accepted {
			dec: retried.write.log_index
		}
	);
	assert_reads(
		"after the second attempt",
		reads,
		&ids.iter().map(|id| (*id, format!("row-{id}"))).collect(),
	);
}

/// The same for a delete: the coordinator's child, then two at the silent holder.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_silent_holder_of_two_tombstone_children_costs_one_deadline() {
	let (cluster, leader, descriptor) = ready().await;
	let spread = spread(&cluster, leader, &descriptor, 2, true).await;
	let (coordinator, holder, ids) = (spread.coordinator, spread.holder, spread.ids());
	assert_committed(
		&write_through(
			&cluster,
			coordinator,
			write_meta(&descriptor, ids.len(), uuid_v7()),
			rows(&descriptor, &ids),
		)
		.await,
		"the rows to delete",
	);
	let meta = multi_row_delete::delete_meta_of(&descriptor, ids.len());
	let row_ids: Vec<Identity> = ids
		.iter()
		.map(|id| identity(&cluster, leader, &descriptor, *id))
		.collect();

	let fault = Fault::begin(&cluster, holder, coordinator, Does::Silent);
	let server = cluster.node(coordinator).data_server.clone();
	let asked = row_ids.clone();
	let mut delete = tokio::spawn(async move { server.table_delete_for_test(meta, asked).await });
	let first = tokio::time::timeout(CHILD_WRITE_ANSWER_BOUND, &mut delete).await;
	let came = fault.end(&cluster, holder);
	if first.is_err() {
		let _ = tokio::time::timeout(BOUND, &mut delete).await;
	}
	let again = delete_through(&cluster, coordinator, meta, row_ids).await;
	let reads = reads_everywhere(&cluster, &descriptor).await;
	shut_down(cluster).await;

	let Ok(first) = first else {
		panic!("no answer within {CHILD_WRITE_ANSWER_BOUND:?}, the holder was asked for {came:?}");
	};
	let first = first.unwrap();
	assert_eq!(came, [1], "the holder is asked once");
	assert_eq!(first.write.status, WriteStatus::WRITE_STALLED, "{first:?}");
	assert_eq!(again.write.status, WriteStatus::OK, "{again:?}");
	assert_eq!(counts(&again), [3, 0, 0], "{again:?}");
	assert_reads("after the delete", reads, &Expected::new());
}

/// Only a holder that let its deadline pass is not asked again. One that ended the stream, or
/// refused in an answer, is asked for its next child.
async fn the_next_child_is_sent(does: Does) {
	let (cluster, leader, descriptor) = ready().await;
	let spread = spread(&cluster, leader, &descriptor, 2, false).await;
	let (coordinator, holder, ids) = (spread.coordinator, spread.holder, spread.ids());
	let meta = write_meta(&descriptor, ids.len(), uuid_v7());
	let batch = rows(&descriptor, &ids);
	let fault = Fault::begin(&cluster, holder, coordinator, does);
	let started = tokio::time::Instant::now();
	let (first, _) = cluster
		.node(coordinator)
		.data_server
		.table_write_for_test(meta, batch.clone())
		.await
		.unwrap();
	let took = started.elapsed();
	let came = fault.end(&cluster, holder);
	let retried = write_through(&cluster, coordinator, meta, batch).await;
	shut_down(cluster).await;

	assert_eq!(came, [0, 1], "{does:?}: every child is sent");
	assert!(took < CHILD_WRITE_DEADLINE, "{does:?}: {took:?}");
	assert_eq!(
		first.write.status,
		WriteStatus::WRITE_STALLED,
		"{does:?}: {first:?}"
	);
	assert_committed(&retried, "the same write, sent again");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_holder_that_ended_the_stream_is_asked_for_its_next_child() {
	the_next_child_is_sent(Does::EndsTheFirst).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_holder_that_refused_is_asked_for_its_next_child() {
	the_next_child_is_sent(Does::RefusesTheFirst).await;
}

/// The kernel's own expiry, as a TCP transport passes it through, counts as a passed deadline.
/// How a stream or a connection ends does not.
#[test]
fn a_kernel_timeout_is_a_passed_deadline_and_an_ended_connection_is_not() {
	use crate::network::data_server::coordinator::let_its_deadline_pass;
	use std::io::{Error, ErrorKind};
	assert!(let_its_deadline_pass(&Error::from_raw_os_error(
		libc::ETIMEDOUT
	)));
	for ended in [
		ErrorKind::ConnectionReset,
		ErrorKind::ConnectionRefused,
		ErrorKind::NotConnected,
		ErrorKind::BrokenPipe,
		ErrorKind::UnexpectedEof,
	] {
		assert!(!let_its_deadline_pass(&ended.into()), "{ended:?}");
	}
}
