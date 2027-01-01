//! ADR 0160: the table reads of a node that stops.
//!
//! A read is held at its node after its cut, where a test lets it go on when it wants to. Half
//! of the stop's bound belongs to the reads; then the node ends them, and the client asks
//! another node. Nothing holds the stop for longer than its one bound.

use super::*;
use crate::client::core::{TableQueryAttempt, TableQueryAttemptGuard, WATCH_QUERY_ATTEMPTS};
use crate::client::{
	ClusterPeerWire, ClusterStatusWire, RowIdentityProjection, StaticTopologySource,
	TableQueryRequest, WendelonClient, WendelonClientConfig,
};
use crate::network::data_server::child_writes::PauseStage;
use crate::network::data_server::{QueryHold, QueryPoint};
use crate::network::tls::ActorIdentity;
use crate::network::transport::{NodeRole, NodeRoleSet, TransportProvider, TransportTierSet};
use crate::schema::ReadStatus;
use std::time::Duration;

const TIER: TransportTier = TransportTier::QuicIoUring;
const CLIENT_NODE: u32 = 99;
/// The bound of the stop's wait for open work in these tests.
const STOP_BOUND: Duration = Duration::from_secs(4);
/// What the stop's other steps may take on a busy machine.
const OTHER_STEPS: Duration = Duration::from_secs(20);

/// A formed cluster with three rows whose nodes stop with [`STOP_BOUND`], and a follower.
async fn cluster_with_rows() -> (Cluster, u32, TableSchemaDescriptor, Vec<(i64, String)>) {
	let (cluster, leader, descriptor) = ready_with(Cluster::start_with(|_, cfg| {
		cfg.storage_shutdown_timeout = STOP_BOUND;
		None
	}))
	.await;
	let mut rows = Vec::new();
	for id in 1..=3 {
		let written = write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7()),
			named_rows(&descriptor, &[(id, "r")]),
		)
		.await;
		assert_committed(&written, "a row");
		rows.push((id, "r".to_owned()));
	}
	let follower = NODES.into_iter().find(|node| *node != leader).unwrap();
	(cluster, follower, descriptor, rows)
}

/// A public client that knows `members` and asks `first` first.
pub(super) fn client(cluster: &Cluster, first: u32, members: &[u32]) -> Arc<WendelonClient> {
	let status = ClusterStatusWire {
		epoch: cluster.node(first).ring.current_epoch(),
		leader: Some(first),
		replication_factor: NODES.len() as u32,
		peers: members
			.iter()
			.map(|node_id| ClusterPeerWire {
				node_id: *node_id,
				address: address(*node_id),
				tier_bits: TransportTierSet::empty().with(TIER).as_u8(),
				role_bits: NodeRoleSet::empty()
					.with(NodeRole::Data)
					.with(NodeRole::Control)
					.as_u8(),
				capability_bits: 0,
			})
			.collect(),
	};
	let local = crate::schema::NodeId {
		id: CLIENT_NODE,
		_reserved: 0,
	};
	let provider: Arc<dyn TransportProvider> = Arc::new(
		SimulatedTransportProvider::new(
			local,
			cluster.network.clone(),
			crate::network::pool::BufPool::new(64, 1024 * 1024),
			TIER,
		)
		.with_caller(ActorIdentity::data_node(local)),
	);
	WendelonClient::new(WendelonClientConfig {
		local_tiers: TransportTierSet::empty().with(TIER),
		providers: [(TIER, provider)].into(),
		bootstrap: status.clone(),
		topology: Arc::new(StaticTopologySource::new(status)),
		pool_max_retained: 64,
		pool_max_cap_bytes: 1024 * 1024,
	})
}

/// The table's rows through `client`, sorted.
async fn rows_of(
	client: &WendelonClient,
	descriptor: &TableSchemaDescriptor,
) -> std::io::Result<Vec<(i64, String)>> {
	let mut meta: crate::schema::TableQueryRequestMeta = bytemuck::Zeroable::zeroed();
	meta.expected_epoch = client.epoch();
	meta.tenant_id = TenantId::ZERO;
	meta.table_object_id = descriptor.table_object_id;
	meta.schema_generation = descriptor.schema_generation;
	meta.physical_descriptor_fingerprint = *descriptor.physical_descriptor_fingerprint.as_bytes();
	meta.consistency = crate::schema::Consistency::LINEARIZABLE;
	meta.row_identity_projection = RowIdentityProjection::None.as_u8();
	let mut result = client
		.table_query(TableQueryRequest {
			meta,
			descriptor: descriptor.clone(),
			pbc: Vec::new(),
			runtime_filter: None,
			row_identity: RowIdentityProjection::None,
		})
		.await?;
	let mut rows = Vec::new();
	while let Some(batch) = result.next_batch().await? {
		let ids = batch
			.column_by_name("id")
			.and_then(|column| column.as_any().downcast_ref::<Int64Array>())
			.unwrap();
		let values = batch
			.column_by_name("v")
			.and_then(|column| column.as_any().downcast_ref::<StringArray>())
			.unwrap();
		for row in 0..batch.num_rows() {
			rows.push((ids.value(row), values.value(row).to_owned()));
		}
	}
	rows.sort();
	Ok(rows)
}

/// A public read in flight.
struct Read {
	answer: tokio::task::JoinHandle<std::io::Result<Vec<(i64, String)>>>,
	/// The nodes that the client asked for the rows, in order.
	asked: Arc<std::sync::Mutex<Vec<u32>>>,
}

impl Read {
	/// Asks `node` first, with a client that knows `members`. `hold` is for the first attempt.
	fn start(
		cluster: &Cluster,
		node: u32,
		members: &[u32],
		descriptor: &TableSchemaDescriptor,
		hold: Option<QueryHold>,
	) -> Self {
		let servers: std::collections::BTreeMap<_, _> = cluster
			.nodes
			.iter()
			.map(|node| (node.local_node.id, node.data_server.clone()))
			.collect();
		let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
		let (saved, hold) = (asked.clone(), std::sync::Mutex::new(hold));
		let observe = move |attempt: TableQueryAttempt| -> std::io::Result<TableQueryAttemptGuard> {
			saved.lock().unwrap().push(attempt.target.id);
			// The hold lives as long as its watch, which the attempt's guard keeps.
			Ok(Box::new(servers[&attempt.target.id].watch_query_attempt(
				attempt.request_id,
				hold.lock().unwrap().take(),
			)))
		};
		let (client, descriptor) = (client(cluster, node, members), descriptor.clone());
		let answer = tokio::spawn(WATCH_QUERY_ATTEMPTS.scope(Arc::new(observe), async move {
			rows_of(&client, &descriptor).await
		}));
		Self { answer, asked }
	}

	async fn answer(self) -> (std::io::Result<Vec<(i64, String)>>, Vec<u32>) {
		let answer = tokio::time::timeout(BOUND, self.answer)
			.await
			.expect("the read ended")
			.unwrap();
		let asked = self.asked.lock().unwrap().clone();
		(answer, asked)
	}
}

/// A public read held at `node`, by a client that knows `members`, and its release.
async fn held_read(
	cluster: &Cluster,
	node: u32,
	members: &[u32],
	descriptor: &TableSchemaDescriptor,
) -> (Read, Arc<tokio::sync::Notify>) {
	let (reached, release) = cluster
		.node(node)
		.data_server
		.pause_coordinator_for_test(PauseStage::ReaderAfterCut);
	let reading = Read::start(cluster, node, members, descriptor, None);
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the read reached its node");
	(reading, release)
}

/// `node` stopping. It stays published: what is sent to it from now on is its own to refuse.
struct Stopping {
	server: Arc<WendelonDataServer>,
	lifecycle: crate::network::server::ServerLifecycle,
	started: tokio::time::Instant,
	done: tokio::task::JoinHandle<(std::io::Result<()>, tokio::time::Instant)>,
}

impl Stopping {
	fn start(cluster: &mut Cluster, node: u32) -> Self {
		let at = cluster
			.nodes
			.iter()
			.position(|running| running.local_node.id == node)
			.unwrap();
		let node = cluster.nodes.remove(at);
		let (server, lifecycle) = (node.data_server.clone(), node.lifecycle.clone());
		let started = tokio::time::Instant::now();
		let done = tokio::spawn(async move {
			let stopped = node.shutdown().await;
			(stopped, tokio::time::Instant::now())
		});
		Self {
			server,
			lifecycle,
			started,
			done,
		}
	}

	async fn until(&self, what: &str, reached: impl Fn(&Self) -> bool) {
		let deadline = tokio::time::Instant::now() + BOUND;
		while !reached(self) {
			assert!(tokio::time::Instant::now() < deadline, "never: {what}");
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	}

	/// The drain has begun: nothing new is taken.
	async fn draining(&self) {
		self.until("the drain began", |stop| stop.lifecycle.is_draining())
			.await;
	}

	/// The reads' half is over and they were told to end.
	async fn reads_ended(&self) {
		self.until("the reads were ended", |stop| {
			stop.server.reads_ended_for_drain_for_test()
		})
		.await;
	}

	/// The stop's answer and how long it took.
	async fn finished(self) -> (std::io::Result<()>, Duration) {
		let (stopped, at) = tokio::time::timeout(STOP_BOUND + OTHER_STEPS, self.done)
			.await
			.expect("the stop returned")
			.unwrap();
		(stopped, at - self.started)
	}
}

/// The stop ends a read before its first frame, and the client gets the complete answer from
/// another node without a pause.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_the_stop_ends_is_answered_by_another_node() {
	let (mut cluster, node, descriptor, rows) = cluster_with_rows().await;
	let (reading, release) = held_read(&cluster, node, &NODES, &descriptor).await;
	let stop = Stopping::start(&mut cluster, node);
	stop.draining().await;
	// What the stop does at the half of its bound, brought forward: a node that drains answers no
	// STATUS, so a client that knows another one leaves it after some 2 s by itself (ADR 0159).
	assert_eq!(stop.server.end_reads_for_drain(), 1);
	assert!(!reading.answer.is_finished(), "held until now");
	release.notify_one();
	let released = tokio::time::Instant::now();
	let (answer, asked) = reading.answer().await;
	assert_eq!(answer.expect("answered by another node"), rows);
	assert!(
		asked.len() == 2 && asked[0] == node && asked[1] != node,
		"one more attempt, and not here: {asked:?}"
	);
	assert!(
		released.elapsed() < Duration::from_secs(2),
		"left at once, not after a silence: {:?}",
		released.elapsed()
	);
	let (stopped, _) = stop.finished().await;
	stopped.expect("a clean stop");
	assert!(
		cluster.configs[&node]
			.data_dir
			.join("CLEAN_SHUTDOWN")
			.exists()
	);
}

/// With no other node to ask, the caller learns why the read ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_the_stop_ends_names_it_when_no_other_node_is_known() {
	let (mut cluster, node, descriptor, _) = cluster_with_rows().await;
	let (reading, release) = held_read(&cluster, node, &[node], &descriptor).await;
	let stop = Stopping::start(&mut cluster, node);
	stop.reads_ended().await;
	release.notify_one();
	let (answer, asked) = reading.answer().await;
	let error = answer.unwrap_err();
	assert!(error.to_string().contains("node_draining"), "{error}");
	assert_eq!(asked, [node], "once");
	stop.finished().await.0.expect("a clean stop");
}

/// A read that needs no more than its half is served to its end by the node that stops: this
/// client knows no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_ends_within_its_half_is_complete() {
	let (mut cluster, node, descriptor, rows) = cluster_with_rows().await;
	let (reading, release) = held_read(&cluster, node, &[node], &descriptor).await;
	let stop = Stopping::start(&mut cluster, node);
	stop.draining().await;
	release.notify_one();
	let (answer, asked) = reading.answer().await;
	assert_eq!(answer.expect("served by the stopping node"), rows);
	assert_eq!(asked, [node]);
	assert!(
		!stop.server.reads_ended_for_drain_for_test(),
		"the control: it ended by itself"
	);
	stop.finished().await.0.expect("a clean stop");
}

/// A read that loses its authority while its node drains is not told to ask there again, where
/// nobody would answer: another node serves it at once. The reads' half is not over yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_is_refused_during_the_drain_is_answered_by_another_node() {
	use std::sync::atomic::Ordering::Release;
	let (mut cluster, node, descriptor, rows) = cluster_with_rows().await;
	let (reading, release) = held_read(&cluster, node, &NODES, &descriptor).await;
	let stop = Stopping::start(&mut cluster, node);
	stop.draining().await;
	let peer = stop.server.decision_peer_for_test();
	peer.read_checks_left.store(0, Release);
	release.notify_one();
	let released = tokio::time::Instant::now();
	let (answer, asked) = reading.answer().await;
	assert_eq!(answer.expect("answered by another node"), rows);
	assert!(
		asked.len() == 2 && asked[0] == node && asked[1] != node,
		"one more attempt, and not here: {asked:?}"
	);
	assert!(
		released.elapsed() < Duration::from_secs(2),
		"left at once, not after a silence: {:?}",
		released.elapsed()
	);
	assert!(
		!stop.server.reads_ended_for_drain_for_test(),
		"the control: the stop had not ended it"
	);
	stop.finished().await.0.expect("a clean stop");
}

/// The request frame of a table query.
fn query_frame(meta: &crate::schema::TableQueryRequestMeta) -> crate::network::core::HrftFrame {
	let meta = bytemuck::bytes_of(meta).to_vec();
	crate::network::core::HrftFrame {
		header: crate::schema::FrameHeader {
			magic: crate::network::core::HRFT_MAGIC,
			version: 1,
			msg_type: crate::schema::MsgType::TABLE_QUERY_REQ.0,
			flags: 0,
			stream_id: 160,
			meta_len: meta.len() as u32,
			arrow_len: 0,
			trailing_len: 0,
		},
		meta: crate::network::pool::PooledBuf::orphan(meta),
		arrow_payload: None,
		trailing: None,
	}
}

/// The status in a table query's answer.
fn answered_status(answer: &crate::network::core::HrftFrame) -> ReadStatus {
	use crate::schema::{MsgType, QueryResponseMeta};
	assert_eq!(answer.header.msg_type, MsgType::TABLE_QUERY_RESP.0);
	let meta: QueryResponseMeta =
		*bytemuck::from_bytes(&answer.meta[..std::mem::size_of::<QueryResponseMeta>()]);
	meta.status
}

/// A stream that a node has taken, and whose request it has not read yet.
struct Taken {
	client: write_deadline::PipeStream,
	pool: Arc<crate::network::pool::BufPool>,
	serving: std::pin::Pin<Box<dyn Future<Output = std::io::Result<()>> + Send>>,
}

impl Taken {
	async fn by(node: &WendelonNode, context: crate::network::server::RequestContext) -> Self {
		let (client, server) = write_deadline::pipe_pair();
		let (service, pool) = (node.service.clone(), node.pool.clone());
		let buffers = pool.clone();
		let mut serving: std::pin::Pin<Box<dyn Future<Output = _> + Send>> = Box::pin(async move {
			service
				.handle_stream(Box::new(server), buffers, context)
				.await
		});
		// Polled once: it is counted as open work and waits for its request.
		let waits = tokio::time::timeout(Duration::ZERO, &mut serving).await;
		assert!(waits.is_err(), "there is no request yet");
		Self {
			client,
			pool,
			serving,
		}
	}

	/// Sends the query now; the status of its answer.
	async fn ask(mut self, meta: &crate::schema::TableQueryRequestMeta) -> ReadStatus {
		use crate::network::core::{read_frame, write_frame};
		use tokio::io::AsyncWriteExt;
		let request = query_frame(meta);
		write_frame(&mut self.client, &request.header, &request.meta, None, None)
			.await
			.unwrap();
		self.client.shutdown().await.unwrap();
		let answer = async {
			self.serving.await.unwrap();
			read_frame(&mut self.client, &self.pool).await.unwrap()
		};
		let answer = tokio::time::timeout(BOUND, answer)
			.await
			.expect("an answer");
		answered_status(&answer)
	}
}

/// A read whose stream the node took before its stop may be refused at admission during it. It
/// is not told to ask there again either, on a stream or in one frame. The same two refusals
/// before the stop are the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_is_refused_at_admission_during_the_drain_names_the_stop() {
	let (mut cluster, node, descriptor, _) = cluster_with_rows().await;
	let local = crate::schema::NodeId {
		id: CLIENT_NODE,
		_reserved: 0,
	};
	let context = || crate::network::server::RequestContext {
		remote: Some(local),
		actor: ActorIdentity::data_node(local),
	};
	let meta = query_meta(&cluster, node, &descriptor);
	let router = cluster.node(node).router.clone();
	let in_one_frame = || async {
		let answer = router.handle_frame(context(), query_frame(&meta)).await;
		answered_status(&answer.unwrap().expect("an answer"))
	};
	let before = Taken::by(cluster.node(node), context()).await;
	let during = Taken::by(cluster.node(node), context()).await;
	cluster.node(node).data_server.saturate_for_test();
	assert_eq!(before.ask(&meta).await, ReadStatus::BACKPRESSURED);
	assert_eq!(in_one_frame().await, ReadStatus::BACKPRESSURED);

	let stop = Stopping::start(&mut cluster, node);
	stop.draining().await;
	assert_eq!(in_one_frame().await, ReadStatus::NODE_DRAINING);
	assert!(
		!stop.server.reads_ended_for_drain_for_test(),
		"the control: the reads may still go on"
	);
	assert_eq!(during.ask(&meta).await, ReadStatus::NODE_DRAINING);
	stop.finished().await.0.expect("a clean stop");
}

/// A read that does not react to its end holds the stop for its bound and no longer. The stop
/// says so and still closes the storage, which opens again with every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_ignores_its_end_holds_the_stop_for_one_bound() {
	let (mut cluster, node, descriptor, rows) = cluster_with_rows().await;
	let (reading, release) = held_read(&cluster, node, &[node], &descriptor).await;
	let stop = Stopping::start(&mut cluster, node);
	let (stopped, took) = stop.finished().await;
	let error = stopped.expect_err("work was left");
	assert_eq!(error.kind(), ErrorKind::TimedOut, "{error}");
	assert!(error.to_string().contains("quiescence"), "{error}");
	assert!(took >= STOP_BOUND, "{took:?}");
	release.notify_one();
	let (answer, _) = reading.answer().await;
	answer.expect_err("no answer from a closed node");
	cluster.network.unpublish(crate::schema::NodeId {
		id: node,
		_reserved: 0,
	});
	cluster.reopen(node).await;
	let answer = cluster.read_once_validated(node, &descriptor).await;
	assert_eq!(answer.into_iter().collect::<Vec<_>>(), rows);
}

/// The end of the reads is not the end of a write: one that still has to be finalized goes on
/// through the reads' half. It is acknowledged, and its row is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_in_flight_is_not_ended_with_the_reads() {
	let (mut cluster, _, descriptor, _) = cluster_with_rows().await;
	let leader = cluster.leader().await;
	let (id, node) = row_off_the_leader(&cluster, leader, &descriptor, 100).await;
	let server = cluster.node(node).data_server.clone();
	let (reached, release) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	// The write is open work of the node, as one that came over the network is.
	let open = cluster.node(node).lifecycle.track_work();
	let writing = tokio::spawn({
		let meta = write_meta(&descriptor, 1, uuid_v7());
		let batch = named_rows(&descriptor, &[(id, "w")]);
		async move {
			let written = server.table_write_for_test(meta, batch).await;
			drop(open);
			written
		}
	});
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the write is in flight");
	let stop = Stopping::start(&mut cluster, node);
	stop.reads_ended().await;
	release.notify_one();
	let (written, _) = tokio::time::timeout(BOUND, writing)
		.await
		.expect("the write ended")
		.unwrap()
		.unwrap();
	assert_committed(&written, "the write in flight");
	stop.finished().await.0.expect("a clean stop");
	let answer = cluster.read_once_validated(leader, &descriptor).await;
	assert_eq!(answer.get(&id).map(String::as_str), Some("w"));
}

/// A read that has begun to answer is not asked again at another node: its caller may have used
/// the rows. It ends with the reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_that_is_ended_after_its_first_frame_is_not_repeated() {
	let (mut cluster, node, descriptor, _) = cluster_with_rows().await;
	// More than one frame holds. Few rows and wide ones: each row of this table has a place of
	// its own on the ring, and one write may have 64 children at most.
	let wide = "w".repeat(64 * 1024);
	for write in 1..=4_i64 {
		let rows: Vec<_> = (0..48)
			.map(|row| (write * 100 + row, wide.as_str()))
			.collect();
		let leader = cluster.leader().await;
		let written = write_through(
			&cluster,
			leader,
			write_meta(&descriptor, rows.len(), uuid_v7()),
			named_rows(&descriptor, &rows),
		)
		.await;
		assert_committed(&written, "many rows");
	}
	let (entered, reached) = tokio::sync::oneshot::channel();
	let (release, released) = tokio::sync::oneshot::channel();
	let hold = QueryHold {
		at: QueryPoint::AfterFirstBatch,
		reached: entered,
		release: released,
	};
	let reading = Read::start(&cluster, node, &NODES, &descriptor, Some(hold));
	tokio::time::timeout(BOUND, reached)
		.await
		.expect("the first frame is out")
		.unwrap();
	let stop = Stopping::start(&mut cluster, node);
	stop.reads_ended().await;
	release.send(()).unwrap();
	let (answer, asked) = reading.answer().await;
	let error = answer.expect_err("the rest of the rows is missing");
	assert!(error.to_string().contains("node_draining"), "{error}");
	assert_eq!(asked, [node], "once");
	stop.finished().await.0.expect("a clean stop");
}

/// Every file below `dir` with its bytes.
fn files_below(dir: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
	let (mut files, mut dirs) = (std::collections::BTreeMap::new(), vec![dir.to_path_buf()]);
	while let Some(dir) = dirs.pop() {
		for entry in std::fs::read_dir(dir).unwrap() {
			let path = entry.unwrap().path();
			if path.is_dir() {
				dirs.push(path);
			} else {
				let bytes = std::fs::read(&path).unwrap();
				files.insert(path, bytes);
			}
		}
	}
	files
}

/// A handler that is left at the bound can write nothing here once the storage is closed: a
/// write, held just before its own node's storage through the whole stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_handler_that_is_left_writes_nothing_after_the_storage_close() {
	let (mut cluster, _, descriptor, _) = cluster_with_rows().await;
	let leader = cluster.leader().await;
	let (id, node) = row_off_the_leader(&cluster, leader, &descriptor, 100).await;
	let server = cluster.node(node).data_server.clone();
	let (reached, release) = server.pause_coordinator_for_test(PauseStage::BeforeHolderWrite);
	// The write is open work of the node, as one that came over the network is.
	let open = cluster.node(node).lifecycle.track_work();
	let writing = tokio::spawn({
		let meta = write_meta(&descriptor, 1, uuid_v7());
		let batch = named_rows(&descriptor, &[(id, "late")]);
		async move { server.table_write_for_test(meta, batch).await }
	});
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the write is before its storage");
	let stop = Stopping::start(&mut cluster, node);
	let (stopped, _) = stop.finished().await;
	let error = stopped.expect_err("work was left");
	assert!(error.to_string().contains("quiescence"), "{error}");
	let dir = cluster.configs[&node].data_dir.clone();
	let closed = files_below(&dir);
	assert!(!closed.is_empty());
	release.notify_one();
	let (answer, _) = tokio::time::timeout(BOUND, writing)
		.await
		.expect("the handler ended")
		.unwrap()
		.unwrap();
	drop(open);
	assert_ne!(answer.write.status, WriteStatus::OK, "{answer:?}");
	let after = files_below(&dir);
	let changed: Vec<_> = after
		.iter()
		.filter(|(path, bytes)| closed.get(*path) != Some(*bytes))
		.map(|(path, _)| path)
		.collect();
	assert!(changed.is_empty(), "{changed:?}");
	assert_eq!(after.len(), closed.len(), "and nothing went away");
}

/// DC-415: what a peer that went silent in the middle of its request leaves at a node. With
/// `trickles` a byte of it still comes every 100 ms, for longer than the stop can wait.
async fn stop_beside_a_half_request(kind: Option<crate::schema::MsgType>, trickles: bool) {
	use super::write_deadline::{QueuedConnection, pipe_pair, sender_to};
	use crate::network::server::{
		LifecycleService, ServedConnectionForTest, ServerAdmissionConfig,
	};
	use tokio::io::AsyncWriteExt;
	let (mut cluster, id, _, _) = cluster_with_rows().await;
	let node = cluster.node(id);
	let (lifecycle, context) = (node.lifecycle.clone(), sender_to(id));
	let (queue, streams) = tokio::sync::mpsc::unbounded_channel();
	let _served = ServedConnectionForTest::serve(
		Arc::new(QueuedConnection {
			remote: context.remote.unwrap(),
			actor: context.actor,
			streams: tokio::sync::Mutex::new(streams),
		}),
		Arc::new(LifecycleService::new(
			node.router.clone(),
			lifecycle.clone(),
		)),
		node.pool.clone(),
		lifecycle.clone(),
		ServerAdmissionConfig::default(),
	);
	let (mut client, server) = pipe_pair();
	assert!(queue.send(Box::new(server) as Box<_>).is_ok());
	let named = match kind {
		None => "no request read".to_owned(),
		Some(kind) => {
			let header = crate::schema::FrameHeader {
				magic: crate::network::core::HRFT_MAGIC,
				version: if kind == crate::schema::MsgType::APPEND_ENTRIES_REQ {
					crate::consensus::decision_mode::RAFT_FRAME_VERSION_PARENT_DECISIONS
				} else {
					1
				},
				msg_type: kind.0,
				flags: 0,
				stream_id: 0,
				meta_len: 1_000,
				arrow_len: 0,
				trailing_len: 0,
			};
			client.write_all(bytemuck::bytes_of(&header)).await.unwrap();
			client.write_all(&[0; 10]).await.unwrap();
			format!("msg_type 0x{:02x}", kind.0)
		}
	};
	let deadline = tokio::time::Instant::now() + BOUND;
	while !lifecycle
		.open_work()
		.iter()
		.any(|open| open.starts_with(&named))
	{
		assert!(
			tokio::time::Instant::now() < deadline,
			"premise: the node reads the request: {:?}",
			lifecycle.open_work()
		);
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	let peer = tokio::spawn(async move {
		while trickles && client.write_all(&[0]).await.is_ok() {
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		std::future::pending::<()>().await;
		drop(client);
	});
	let stop = Stopping::start(&mut cluster, id);
	let (stopped, took) = stop.finished().await;
	println!("DC415 {named} trickles {trickles}: {stopped:?} after {took:?}");
	stopped.expect("a clean stop");
	assert!(
		cluster.configs[&id]
			.data_dir
			.join("CLEAN_SHUTDOWN")
			.exists()
	);
	peer.abort();
	drop(queue);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_half_sent_raft_request_does_not_make_the_stop_unclean() {
	stop_beside_a_half_request(Some(crate::schema::MsgType::APPEND_ENTRIES_REQ), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_half_sent_table_write_does_not_make_the_stop_unclean() {
	stop_beside_a_half_request(Some(crate::schema::MsgType::TABLE_WRITE_REQ), false).await;
}

/// DC-416: a request that arrives too slowly to be complete in time does not hold the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_write_that_trickles_does_not_make_the_stop_unclean() {
	stop_beside_a_half_request(Some(crate::schema::MsgType::TABLE_WRITE_REQ), true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stream_without_a_request_does_not_make_the_stop_unclean() {
	stop_beside_a_half_request(None, false).await;
}
