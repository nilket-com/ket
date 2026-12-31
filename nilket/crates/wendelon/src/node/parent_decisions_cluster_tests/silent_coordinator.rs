//! DC-381 on a live cluster: the node that has a mutation says nothing more, and the client
//! sends the same identity to another. Whatever the first node had done with it, the operation
//! is decided once, its rows are there once, and the caller is never told "not committed" of a
//! write that is recorded as accepted.
use super::primary_down::{a_lineage_of, rows_in_lineage, until_leased_by, until_taken_over};
use super::*;
use crate::client::{
	ClusterPeerWire, ClusterStatusWire, StaticTopologySource, TableDeleteRowsRequest,
	TableWriteRequest, UpdateFence, UpdateFenceOutcome, WendelonClient, WendelonClientConfig,
};
use crate::consensus::decisions::conflicts::ReadCut;
use crate::consensus::decisions::{ParentRecord, RefusalCause, delete_row_position};
use crate::network::data_server::child_writes::PauseStage;
use crate::network::tls::ActorIdentity;
use crate::network::transport::{
	NodeCapability, NodeCapabilitySet, NodeRole, NodeRoleSet, TransportConnection,
	TransportProvider, TransportStream, TransportTier, TransportTierSet,
};
use crate::network::update_fence::WriteRefusal;
use crate::schema::{ClientWriteId, Identity, NodeId, WriteResponseMeta, table_row_identities};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const TIER: TransportTier = TransportTier::QuicIoUring;
/// Quiet, STATUS, and the listening after the last attempt, with room for a loaded machine.
const ENDS_WITHIN: Duration = Duration::from_secs(30);
pub(super) const CALLER: Duration = Duration::from_secs(120);
/// Enough for the quiet time and some rounds at the others.
const SHORT_CALLER: Duration = Duration::from_secs(6);
/// So often the others are asked before the silent node goes on.
const ASKED_ON: usize = 6;

/// The client's way to the cluster. While a node is mute, every new stream to it takes what is
/// sent and answers nothing; the streams that were open go on.
#[derive(Default)]
pub(super) struct Mute {
	node: AtomicU32,
	/// Streams opened to the other nodes since.
	elsewhere: AtomicUsize,
	/// Every node a stream was opened to, in order.
	pub(super) asked: std::sync::Mutex<Vec<u32>>,
	/// The connections to each node, and whether they are cut.
	connections: std::sync::Mutex<Vec<(u32, Arc<AtomicBool>)>>,
}

impl Mute {
	/// Nothing is heard any longer on the connections to `node`, without a word. The node works
	/// on, and a new connection is a good one.
	fn cut(&self, node: u32) -> usize {
		let connections = self.connections.lock().unwrap();
		let to_node = connections.iter().filter(|(to, _)| *to == node);
		to_node
			.map(|(_, cut)| cut.store(true, Ordering::SeqCst))
			.count()
	}
}

struct MuteProvider {
	inner: SimulatedTransportProvider,
	mute: Arc<Mute>,
}

#[async_trait::async_trait]
impl TransportProvider for MuteProvider {
	fn withdraw_local(
		&self,
		node_id: NodeId,
		address: &str,
		service: &Arc<dyn crate::network::server::HrftService>,
	) -> std::io::Result<()> {
		self.inner.withdraw_local(node_id, address, service)
	}

	async fn connect(
		&self,
		target: NodeId,
		address: &str,
	) -> std::io::Result<Arc<dyn TransportConnection>> {
		let inner = self.inner.connect(target, address).await?;
		let cut = Arc::new(AtomicBool::new(false));
		let connection = (target.id, cut.clone());
		self.mute.connections.lock().unwrap().push(connection);
		Ok(Arc::new(MuteConnection {
			inner,
			target: target.id,
			mute: self.mute.clone(),
			cut,
		}))
	}
}

struct MuteConnection {
	inner: Arc<dyn TransportConnection>,
	target: u32,
	mute: Arc<Mute>,
	cut: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl TransportConnection for MuteConnection {
	async fn open_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
		self.mute.asked.lock().unwrap().push(self.target);
		let mute = self.mute.node.load(Ordering::SeqCst);
		if mute == self.target {
			return Ok(Box::new(MuteStream));
		}
		if mute != 0 {
			self.mute.elsewhere.fetch_add(1, Ordering::SeqCst);
		}
		if self.cut.load(Ordering::SeqCst) {
			return Ok(Box::new(MuteStream));
		}
		Ok(Box::new(CutStream {
			inner: self.inner.open_bi().await?,
			cut: self.cut.clone(),
		}))
	}

	async fn accept_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
		self.inner.accept_bi().await
	}

	fn remote_id(&self) -> Option<NodeId> {
		self.inner.remote_id()
	}

	fn actor_identity(&self) -> &ActorIdentity {
		self.inner.actor_identity()
	}

	fn transport_type(&self) -> TransportTier {
		self.inner.transport_type()
	}

	fn is_closed(&self) -> bool {
		self.inner.is_closed()
	}
}

/// A stream of a connection that can be cut: from then on it is as a [`MuteStream`].
struct CutStream {
	inner: Box<dyn TransportStream>,
	cut: Arc<AtomicBool>,
}

impl AsyncRead for CutStream {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		if self.cut.load(Ordering::SeqCst) {
			return Poll::Pending;
		}
		Pin::new(&mut *self.inner).poll_read(cx, buf)
	}
}

impl AsyncWrite for CutStream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		if self.cut.load(Ordering::SeqCst) {
			return Poll::Ready(Ok(buf.len()));
		}
		Pin::new(&mut *self.inner).poll_write(cx, buf)
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut *self.inner).poll_flush(cx)
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut *self.inner).poll_shutdown(cx)
	}
}

#[async_trait::async_trait]
impl TransportStream for CutStream {
	fn stream_id(&self) -> u64 {
		self.inner.stream_id()
	}

	async fn finish(&mut self) -> std::io::Result<()> {
		self.inner.finish().await
	}

	async fn reject(&mut self) -> std::io::Result<()> {
		self.inner.reject().await
	}
}

struct MuteStream;

impl AsyncRead for MuteStream {
	fn poll_read(
		self: Pin<&mut Self>,
		_: &mut Context<'_>,
		_: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		Poll::Pending
	}
}

impl AsyncWrite for MuteStream {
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
impl TransportStream for MuteStream {
	fn stream_id(&self) -> u64 {
		0
	}

	async fn finish(&mut self) -> std::io::Result<()> {
		Ok(())
	}
}

/// A client whose leader is `first`, so that every mutation is sent there first.
pub(super) fn client_at(cluster: &Cluster, first: u32) -> (Arc<WendelonClient>, Arc<Mute>) {
	let roles = NodeRoleSet::empty()
		.with(NodeRole::Data)
		.with(NodeRole::Control);
	let capabilities = NodeCapabilitySet::empty().with(NodeCapability::ParentDecisions);
	let status = ClusterStatusWire {
		epoch: cluster.node(first).ring.current_epoch(),
		leader: Some(first),
		replication_factor: NODES.len() as u32,
		peers: NODES
			.into_iter()
			.map(|node_id| ClusterPeerWire {
				node_id,
				address: address(node_id),
				tier_bits: TransportTierSet::empty().with(TIER).as_u8(),
				role_bits: roles.as_u8(),
				capability_bits: capabilities.as_u8(),
			})
			.collect(),
	};
	let caller = NodeId {
		id: 99,
		_reserved: 0,
	};
	let mute = Arc::new(Mute::default());
	let provider: Arc<dyn TransportProvider> = Arc::new(MuteProvider {
		inner: SimulatedTransportProvider::new(
			caller,
			cluster.network.clone(),
			crate::network::pool::BufPool::new(64, 1024 * 1024),
			TIER,
		)
		.with_caller(ActorIdentity::data_node(caller)),
		mute: mute.clone(),
	});
	let client = WendelonClient::new(WendelonClientConfig {
		local_tiers: TransportTierSet::empty().with(TIER),
		providers: [(TIER, provider)].into(),
		bootstrap: status.clone(),
		topology: Arc::new(StaticTopologySource::new(status)),
		pool_max_retained: 64,
		pool_max_cap_bytes: 1024 * 1024,
	});
	(client, mute)
}

/// The four mutations of one row that a client sends by itself. A CTAS chunk takes the way of a
/// table write; what its chain does in between is in `ctas`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
	Insert,
	Append,
	Update,
	Delete,
}

/// How far the first node is with the operation when it falls silent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Had {
	/// It is decided, and the answer is lost.
	Committed,
	Reserved,
	/// It has the request and has reserved nothing.
	Nothing,
}

/// The node that holds the range of a one-row append, in `asked`'s applied state. The row's
/// place in the ring comes from its write's identity, not from its values.
pub(super) async fn holder_of_append(
	cluster: &Cluster,
	asked: u32,
	descriptor: &TableSchemaDescriptor,
	meta: &TableWriteRequestMeta,
) -> u32 {
	let identity = super::append_only::identity_of(meta, 0);
	let position = delete_row_position(TenantId::ZERO, descriptor, identity).unwrap();
	let found = cluster.node(asked).state_machine.read_state(move |state| {
		let lineages = state.decisions.as_ref()?.lineages();
		let (_, lineage) = lineages.range(..=position).next_back()?;
		(position <= lineage.range_end).then_some(lineage.holder.id)
	});
	found.await.expect("every position is leased")
}

/// One operation of a kind on one row.
pub(super) struct Operation {
	pub(super) kind: Kind,
	pub(super) descriptor: TableSchemaDescriptor,
	pub(super) row: i64,
	pub(super) id: ClientWriteId,
	pub(super) fence: Option<UpdateFence>,
	/// The caller's deadline, from each send.
	pub(super) within: Duration,
}

impl Operation {
	/// The row before the operation, where the kind needs one.
	pub(super) async fn prepared(
		kind: Kind,
		cluster: &Cluster,
		client: &WendelonClient,
		descriptor: &TableSchemaDescriptor,
		row: i64,
		holder: u32,
	) -> Self {
		if matches!(kind, Kind::Update | Kind::Delete) {
			let meta = write_meta(descriptor, 1, uuid_v7());
			let batch = named_rows(descriptor, &[(row, "old")]);
			assert_committed(
				&write_through(cluster, holder, meta, batch).await,
				"old row",
			);
		}
		let mut meta = write_meta(descriptor, 1, uuid_v7());
		if kind == Kind::Append {
			// Any other node answers with the range's holder, and has nothing to hold.
			let mut tried = 1;
			while holder_of_append(cluster, holder, descriptor, &meta).await != holder {
				assert!(tried < 200, "none of {tried} appends is {holder}'s");
				tried += 1;
				meta = write_meta(descriptor, 1, uuid_v7());
			}
		}
		let id = meta.parent_write_id;
		let fence = if kind == Kind::Update {
			let (table, generation) = (descriptor.table_object_id, descriptor.schema_generation);
			let asked = client.update_fence(TenantId::ZERO, table, generation, id);
			let UpdateFenceOutcome::Fresh(fence) = asked.await.unwrap() else {
				panic!("a fresh identity");
			};
			Some(fence)
		} else {
			None
		};
		Self {
			kind,
			descriptor: descriptor.clone(),
			row,
			id,
			fence,
			within: CALLER,
		}
	}

	fn write_request(&self) -> TableWriteRequest {
		let mut meta = write_meta(&self.descriptor, 1, self.id.client_uuid);
		meta.parent_write_id = self.id;
		TableWriteRequest {
			meta,
			descriptor: self.descriptor.clone(),
			payload: named_rows(&self.descriptor, &[(self.row, "new")]),
			deadline: Some(Instant::now() + self.within),
		}
	}

	fn delete_request(&self) -> TableDeleteRowsRequest {
		let mut meta = delete_meta(&self.descriptor);
		meta.parent_write_id = self.id;
		let row = named_rows(&self.descriptor, &[(self.row, "old")]);
		let ids: Vec<Identity> =
			table_row_identities(TenantId::ZERO, &self.descriptor, &row).unwrap();
		TableDeleteRowsRequest {
			meta,
			descriptor: self.descriptor.clone(),
			row_key_ids: ids,
			deadline: Some(Instant::now() + self.within),
		}
	}

	/// The operation by the public call of its kind.
	pub(super) async fn send(&self, client: &WendelonClient) -> WriteResponseMeta {
		match self.kind {
			Kind::Delete => {
				let answer = client.table_delete(self.delete_request()).await;
				answer.unwrap().response.write
			}
			Kind::Update => {
				let fence = self.fence.expect("an UPDATE has its fence");
				let answer = client.conditional_table_write(self.write_request(), fence);
				answer.await.unwrap().response.write
			}
			Kind::Insert | Kind::Append => {
				let answer = client.table_write(self.write_request()).await;
				answer.unwrap().response.write
			}
		}
	}

	/// Its record at the leader.
	pub(super) async fn record(&self, cluster: &Cluster) -> Option<ParentRecord> {
		let uuid = self.id.client_uuid;
		cluster
			.node(cluster.leader().await)
			.state_machine
			.read_state(move |state| {
				let mut found = state
					.decisions
					.as_ref()?
					.bodies()
					.values()
					.filter(|body| body.claim.key.client_uuid == uuid);
				let record = found.next().cloned();
				assert!(found.next().is_none(), "one identity, one record");
				record
			})
			.await
	}

	async fn accepted(&self, cluster: &Cluster) -> ParentRecord {
		let deadline = Instant::now() + BOUND;
		loop {
			if let Some(record) = self.record(cluster).await {
				if matches!(record.status, ParentStatus::Accepted { .. }) {
					return record;
				}
				assert_eq!(record.status, ParentStatus::Reserved, "{:?}", self.kind);
			}
			assert!(
				Instant::now() < deadline,
				"{:?} was never accepted",
				self.kind
			);
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	}
}

fn known_not_committed(answer: &WriteResponseMeta) -> bool {
	answer.mutation_commit_knowledge() == MutationCommitKnowledge::KNOWN_NOT_COMMITTED
}

/// One kind in one state: the first node falls silent there. Unless it had decided, it goes on
/// only after the call has asked the others over and over, and finishes what it had begun. It
/// stays silent to its caller, who learns the end from another node.
async fn one_identity_is_decided_once(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	kind: Kind,
	had: Had,
	from: i64,
) -> (i64, Option<&'static str>) {
	let what = format!("{kind:?}, the first node had {had:?}");
	let (row, holder) = if kind == Kind::Append {
		(from, leader)
	} else {
		row_off_the_leader(cluster, leader, descriptor, from).await
	};
	let (client, mute) = client_at(cluster, holder);
	let operation = Operation::prepared(kind, cluster, &client, descriptor, row, holder).await;
	let server = cluster.node(holder).data_server.clone();
	let answer = if had == Had::Committed {
		// The first call's answer counts as lost: a second client asks the mute node again.
		let first = operation.send(&client).await;
		assert_eq!(first.status, WriteStatus::OK, "{what}: {first:?}");
		mute.node.store(holder, Ordering::SeqCst);
		let began = Instant::now();
		let answer = operation.send(&client).await;
		assert!(
			began.elapsed() < ENDS_WITHIN,
			"{what}: {:?}",
			began.elapsed()
		);
		assert_eq!(answer.status, WriteStatus::OK, "{what}: {answer:?}");
		assert_eq!(answer.commit_hlc, first.commit_hlc, "{what}");
		answer
	} else {
		let stage = match (had, kind) {
			(Had::Reserved, Kind::Delete) => PauseStage::BeforeFinalize,
			(Had::Reserved, _) => PauseStage::AfterReserve,
			(_, Kind::Delete) => PauseStage::DeleteAfterAbsent,
			_ => PauseStage::AfterAbsent,
		};
		let (reached, release) = server.pause_coordinator_for_test(stage);
		let began = Instant::now();
		let answer = {
			let sending = operation.send(&client);
			tokio::pin!(sending);
			tokio::select! {
				early = &mut sending => panic!("{what}: answered before its hold: {early:?}"),
				held = tokio::time::timeout(BOUND, reached.notified()) => held.expect("held"),
			}
			mute.node.store(holder, Ordering::SeqCst);
			let asked_on = async {
				while mute.elsewhere.load(Ordering::SeqCst) < ASKED_ON {
					tokio::time::sleep(Duration::from_millis(10)).await;
				}
				release.notify_one();
			};
			tokio::join!(sending, asked_on).0
		};
		assert!(
			began.elapsed() < ENDS_WITHIN,
			"{what}: {:?}",
			began.elapsed()
		);
		assert_eq!(answer.status, WriteStatus::OK, "{what}: {answer:?}");
		answer
	};
	assert!(
		mute.elsewhere.load(Ordering::SeqCst) > 0,
		"{what}: premise: another node was asked"
	);
	let record = operation.accepted(cluster).await;
	assert_eq!(answer.commit_hlc, record.claim.commit_hlc, "{what}");
	(row, (kind != Kind::Delete).then_some("new"))
}

/// T5: a keyed INSERT, an UPDATE and a DELETE, in each state of the first node.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_mutation_whose_node_falls_silent_is_decided_once() {
	let (cluster, leader, descriptor) = ready().await;
	let mut expected = Expected::new();
	let mut from = 1;
	for kind in [Kind::Insert, Kind::Update, Kind::Delete] {
		for had in [Had::Committed, Had::Reserved, Had::Nothing] {
			let (row, now) =
				one_identity_is_decided_once(&cluster, leader, &descriptor, kind, had, from).await;
			expected.extend(now.map(|value| (row, value.to_owned())));
			from = row + 1;
			expect_everywhere(
				&cluster,
				&descriptor,
				&expected,
				&format!("{kind:?} {had:?}"),
			)
			.await;
		}
	}
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

/// T5: an append-only INSERT. A row sent twice would be there twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_append_only_row_whose_node_falls_silent_is_there_once() {
	let (cluster, leader, descriptor) = super::append_only::append_only_cluster().await;
	let mut expected = Vec::new();
	for (from, had) in [(1, Had::Committed), (2, Had::Reserved), (3, Had::Nothing)] {
		let (row, _) =
			one_identity_is_decided_once(&cluster, leader, &descriptor, Kind::Append, had, from)
				.await;
		expected.push((row, "new"));
		let what = format!("append {had:?}");
		super::ctas::read_multiset_everywhere(&cluster, &descriptor, &expected, &what).await;
	}
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

/// The first node goes on only after the caller's deadline has passed there too. A write that it
/// had reserved it still commits. What it had not, it never writes, and a DELETE that it had
/// reserved it leaves to be settled later. The caller was told neither.
async fn a_call_ends_before_its_node_goes_on(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	kind: Kind,
	had: Had,
	from: i64,
) -> (i64, bool) {
	let what = format!("{kind:?}, ended while the first node had {had:?}");
	let (row, holder) = if kind == Kind::Append {
		(from, leader)
	} else {
		row_off_the_leader(cluster, leader, descriptor, from).await
	};
	let (client, mute) = client_at(cluster, holder);
	let mut operation = Operation::prepared(kind, cluster, &client, descriptor, row, holder).await;
	operation.within = SHORT_CALLER;
	let stage = match (had, kind) {
		(Had::Reserved, Kind::Delete) => PauseStage::BeforeFinalize,
		(Had::Reserved, _) => PauseStage::AfterReserve,
		(_, Kind::Delete) => PauseStage::DeleteAfterAbsent,
		_ => PauseStage::AfterAbsent,
	};
	let server = cluster.node(holder).data_server.clone();
	let (reached, release) = server.pause_coordinator_for_test(stage);
	let (answer, ended_there) = {
		let sending = operation.send(&client);
		tokio::pin!(sending);
		tokio::select! {
			early = &mut sending => panic!("{what}: answered before its hold: {early:?}"),
			held = tokio::time::timeout(BOUND, reached.notified()) => held.expect("held"),
		}
		// The node counts the caller's time from the request's arrival, which was before this.
		let ended_there = tokio::time::Instant::now() + SHORT_CALLER;
		mute.node.store(holder, Ordering::SeqCst);
		(sending.await, ended_there)
	};
	assert!(
		mute.elsewhere.load(Ordering::SeqCst) > 0,
		"{what}: premise: another node was asked"
	);
	tokio::time::sleep_until(ended_there).await;
	let recorded = operation.record(cluster).await.map(|record| record.status);
	release.notify_one();
	assert_eq!(
		answer.mutation_commit_knowledge(),
		MutationCommitKnowledge::INDETERMINATE,
		"{what}: {answer:?}"
	);
	if had == Had::Reserved {
		assert_eq!(recorded, Some(ParentStatus::Reserved), "{what}: premise");
		if kind == Kind::Delete {
			tokio::time::sleep(Duration::from_secs(1)).await;
			let record = operation.record(cluster).await.unwrap();
			assert_eq!(record.status, ParentStatus::Reserved, "{what}");
			return (row, false);
		}
		operation.accepted(cluster).await;
		return (row, true);
	}
	assert_eq!(recorded, None, "{what}: premise");
	tokio::time::sleep(Duration::from_secs(1)).await;
	assert!(operation.record(cluster).await.is_none(), "{what}");
	(row, false)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_call_that_ends_before_its_silent_node_goes_on_says_unknown() {
	let (cluster, leader, descriptor) = ready().await;
	let mut expected = Expected::new();
	let mut from = 1;
	for kind in [Kind::Insert, Kind::Update, Kind::Delete] {
		for had in [Had::Reserved, Had::Nothing] {
			let (row, wrote) =
				a_call_ends_before_its_node_goes_on(&cluster, leader, &descriptor, kind, had, from)
					.await;
			from = row + 1;
			let there = match kind {
				Kind::Delete => (!wrote).then_some("old"),
				Kind::Update => Some(if wrote { "new" } else { "old" }),
				_ => wrote.then_some("new"),
			};
			expected.extend(there.map(|value| (row, value.to_owned())));
			let what = format!("{kind:?} {had:?}, after the call");
			expect_everywhere(&cluster, &descriptor, &expected, &what).await;
		}
	}
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_append_that_ends_before_its_silent_node_goes_on_says_unknown() {
	let (cluster, leader, descriptor) = super::append_only::append_only_cluster().await;
	let mut expected = Vec::new();
	for (from, had) in [(1, Had::Reserved), (2, Had::Nothing)] {
		let kind = Kind::Append;
		let (row, wrote) =
			a_call_ends_before_its_node_goes_on(&cluster, leader, &descriptor, kind, had, from)
				.await;
		expected.extend(wrote.then_some((row, "new")));
		let what = format!("append {had:?}, after the call");
		super::ctas::read_multiset_everywhere(&cluster, &descriptor, &expected, &what).await;
	}
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

/// The connection of the first ask is cut while its node works on. The node answers on a new one,
/// so it is asked again there, and that ask settles the call while the first is still held. When
/// the first goes on it finds the operation decided.
async fn a_node_is_asked_again_when_its_connection_is_cut(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	kind: Kind,
	had: Had,
	from: i64,
) -> i64 {
	let what = format!("{kind:?}, cut off while the node had {had:?}");
	let (row, holder) = if kind == Kind::Append {
		(from, leader)
	} else {
		row_off_the_leader(cluster, leader, descriptor, from).await
	};
	let (client, way) = client_at(cluster, holder);
	let operation = Operation::prepared(kind, cluster, &client, descriptor, row, holder).await;
	let stage = match (had, kind) {
		(Had::Reserved, Kind::Delete) => PauseStage::BeforeFinalize,
		(Had::Reserved, _) => PauseStage::AfterReserve,
		(_, Kind::Delete) => PauseStage::DeleteAfterAbsent,
		_ => PauseStage::AfterAbsent,
	};
	let server = cluster.node(holder).data_server.clone();
	let (reached, release) = server.pause_coordinator_for_test(stage);
	let sending = operation.send(&client);
	tokio::pin!(sending);
	tokio::select! {
		early = &mut sending => panic!("{what}: answered before its hold: {early:?}"),
		held = tokio::time::timeout(BOUND, reached.notified()) => held.expect("held"),
	}
	assert!(way.cut(holder) > 0, "{what}: premise");
	let began = Instant::now();
	let answer = tokio::time::timeout(ENDS_WITHIN, &mut sending)
		.await
		.unwrap_or_else(|_| panic!("{what}: asked {:?}", way.asked.lock().unwrap()));
	eprintln!(
		"cut: {what}: {:?} after {:?}",
		answer.status,
		began.elapsed()
	);
	assert_eq!(answer.status, WriteStatus::OK, "{what}: {answer:?}");
	let record = operation.accepted(cluster).await;
	assert_eq!(answer.commit_hlc, record.claim.commit_hlc, "{what}");
	release.notify_one();
	tokio::time::sleep(Duration::from_millis(500)).await;
	let after = operation.accepted(cluster).await;
	assert_eq!(after.claim.commit_hlc, record.claim.commit_hlc, "{what}");
	row
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_mutation_whose_connection_is_cut_is_decided_once() {
	let (cluster, leader, descriptor) = ready().await;
	let mut expected = Expected::new();
	let mut from = 1;
	for kind in [Kind::Insert, Kind::Update, Kind::Delete] {
		for had in [Had::Reserved, Had::Nothing] {
			let row = a_node_is_asked_again_when_its_connection_is_cut(
				&cluster,
				leader,
				&descriptor,
				kind,
				had,
				from,
			)
			.await;
			from = row + 1;
			expected.extend((kind != Kind::Delete).then(|| (row, "new".to_owned())));
			let what = format!("{kind:?} {had:?}, its connection cut");
			expect_everywhere(&cluster, &descriptor, &expected, &what).await;
		}
	}
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_append_whose_connection_is_cut_is_there_once() {
	let (cluster, leader, descriptor) = super::append_only::append_only_cluster().await;
	let mut expected = Vec::new();
	for (from, had) in [(1, Had::Reserved), (2, Had::Nothing)] {
		let kind = Kind::Append;
		let row = a_node_is_asked_again_when_its_connection_is_cut(
			&cluster,
			leader,
			&descriptor,
			kind,
			had,
			from,
		)
		.await;
		expected.push((row, "new"));
		let what = format!("append {had:?}, its connection cut");
		super::ctas::read_multiset_everywhere(&cluster, &descriptor, &expected, &what).await;
	}
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

/// T6: the first node holds an UPDATE, and another commit changes the row before the second
/// send. The UPDATE is decided once, against the row it had read, and the call says no more
/// than the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_update_sent_again_after_another_commit_is_refused_once() {
	let (cluster, leader, descriptor) = ready().await;
	let (row, holder) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
	let (client, mute) = client_at(&cluster, holder);
	let update =
		Operation::prepared(Kind::Update, &cluster, &client, &descriptor, row, holder).await;
	let server = cluster.node(holder).data_server.clone();
	let (reached, release) = server.pause_coordinator_for_test(PauseStage::AfterAbsent);
	let sending = update.send(&client);
	tokio::pin!(sending);
	tokio::select! {
		early = &mut sending => panic!("answered before its hold: {early:?}"),
		held = tokio::time::timeout(BOUND, reached.notified()) => held.expect("held"),
	}
	let between = write_meta(&descriptor, 1, uuid_v7());
	let batch = named_rows(&descriptor, &[(row, "between")]);
	assert_committed(
		&write_through(&cluster, holder, between, batch).await,
		"the commit in between",
	);
	mute.node.store(holder, Ordering::SeqCst);
	let asked = async {
		while mute.elsewhere.load(Ordering::SeqCst) == 0 {
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
		release.notify_one();
	};
	let (answer, ()) = tokio::join!(sending, asked);
	let record = update.record(&cluster).await.expect("decided");
	assert!(
		matches!(
			record.status,
			ParentStatus::Refused {
				cause: RefusalCause::RowChanged,
				..
			}
		),
		"{:?}",
		record.status
	);
	assert_eq!(
		answer.write_refusal().unwrap(),
		Some(WriteRefusal::Recorded(RefusalCause::RowChanged)),
		"{answer:?}"
	);
	let expected = Expected::from([(row, "between".to_owned())]);
	expect_everywhere(&cluster, &descriptor, &expected, "after the refusal").await;
	for node in cluster.nodes {
		let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
	}
}

/// T5b: two living coordinators on one identity. The first is past its lookup, or
/// has built its claim too, and has not reserved when its range moves; the second gets the same request, reserves and commits it; then
/// the first goes on. One decision, the row once, and the first says what the record says.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_coordinators_with_one_identity_decide_it_once() {
	let held_at = [PauseStage::AfterAbsent, PauseStage::StampedBeforeReserve];
	for (update, stage) in [false, true]
		.into_iter()
		.flat_map(|update| held_at.map(|stage| (update, stage)))
	{
		let kind = if update { "UPDATE" } else { "INSERT" };
		let what = &format!("{kind}, the first held at {stage:?}");
		let (cluster, leader, descriptor) = ready().await;
		let (_, holder) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
		let (range_start, _) = a_lineage_of(&cluster, leader, holder).await;
		let ids = rows_in_lineage(&cluster, leader, &descriptor, range_start, 2).await;
		let (row, other) = (ids[0], ids[1]);
		// No range moves before a first write has recorded the placement.
		let batch = named_rows(&descriptor, &[(other, "other")]);
		let earlier = write_meta(&descriptor, 1, uuid_v7());
		assert_committed(
			&write_through(&cluster, holder, earlier, batch).await,
			"another row",
		);
		let first = cluster.node(holder).data_server.clone();
		let cut = if update {
			let old = write_meta(&descriptor, 1, uuid_v7());
			let batch = named_rows(&descriptor, &[(row, "old")]);
			assert_committed(
				&write_through(&cluster, holder, old, batch).await,
				"old row",
			);
			Some(ReadCut {
				cluster: bound_cluster(&cluster, leader).await,
				k: first.fence_for_test().await.expect("a cut"),
				schema_generation: descriptor.schema_generation,
			})
		} else {
			None
		};
		let meta = write_meta(&descriptor, 1, uuid_v7());
		let batch = named_rows(&descriptor, &[(row, "new")]);
		let until = Instant::now() + CALLER;
		let (reached, release) = first.pause_coordinator_for_test(stage);
		let held = tokio::spawn({
			let (server, batch) = (first.clone(), batch.clone());
			async move {
				match cut {
					Some(cut) => {
						server
							.conditional_until_for_test(meta, batch, until, cut)
							.await
					}
					None => server.coordinate_until_for_test(meta, batch, until).await,
				}
			}
		});
		tokio::time::timeout(BOUND, reached.notified())
			.await
			.expect("the first coordinator reached its hold");

		// Its leases stop, and another node takes the range.
		let peer = first.decision_peer_for_test();
		peer.pause_lease_refresh
			.store(true, std::sync::atomic::Ordering::Release);
		peer.pause_takeover
			.store(true, std::sync::atomic::Ordering::Release);
		let successor = until_taken_over(&cluster, leader, range_start, holder).await;
		let second = successor.holder.id;
		assert_ne!(second, holder, "premise: two coordinators");
		for node in [holder, second] {
			until_taken_over(&cluster, node, range_start, holder).await;
			until_leased_by(&cluster, node, range_start, second).await;
		}
		let server = &cluster.node(second).data_server;
		let deadline = Instant::now() + BOUND;
		let winner = loop {
			let answer = match cut {
				Some(cut) => {
					let batch = batch.clone();
					server
						.conditional_until_for_test(meta, batch, until, cut)
						.await
				}
				None => {
					server
						.coordinate_until_for_test(meta, batch.clone(), until)
						.await
				}
			};
			if answer.write.status != WriteStatus::WRITE_STALLED || Instant::now() > deadline {
				break answer;
			}
			tokio::time::sleep(Duration::from_millis(100)).await;
		};
		assert_committed(&winner, &format!("{what}: the second coordinator"));

		release.notify_one();
		let late = tokio::time::timeout(BOUND, held).await.unwrap().unwrap();
		assert!(!known_not_committed(&late.write), "{what}: {late:?}");
		// Before its claim it sees that the range has moved; its Reserve meets the record.
		if stage == PauseStage::StampedBeforeReserve {
			assert_committed(&late, what);
			assert_eq!(late.write.commit_hlc, winner.write.commit_hlc, "{what}");
		} else {
			assert_eq!(
				(late.write.status, late.write.leader_hint.id),
				(WriteStatus::NOT_LEADER, second),
				"{what}: {late:?}"
			);
		}
		let record = record_of(&cluster, key_of(&descriptor, &meta))
			.await
			.unwrap();
		assert!(
			matches!(record.status, ParentStatus::Accepted { .. }),
			"{what}"
		);
		assert_eq!(record.claim.commit_hlc, winner.write.commit_hlc, "{what}");
		let expected = Expected::from([(row, "new".to_owned()), (other, "other".to_owned())]);
		expect_everywhere(&cluster, &descriptor, &expected, what).await;
		for node in cluster.nodes {
			let _ = tokio::time::timeout(Duration::from_secs(30), node.shutdown()).await;
		}
	}
}
