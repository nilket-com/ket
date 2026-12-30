//! ADR 0159: scripted nodes on the simulated network, under a paused clock. Every read is a
//! public call of the client. What each node received, and when, is kept in one log.

use super::*;
use crate::client::core::{
	CounterReadRequest, RowIdentityProjection, TableQueryAttempt, TableQueryAttemptGuard,
	TableQueryRequest, WendelonClientConfig,
};
use crate::client::topology::{
	ClusterPeerWire, ClusterStatusWire, ControlRingTopologySource, StaticTopologySource,
	TopologySource,
};
use crate::network::control_server::{
	CONTROL_REASON_AUTHORIZATION_FAILED, CONTROL_REASON_GRANTED, CONTROL_REASON_NOT_LEADER,
};
use crate::network::core::{HRFT_MAGIC, HrftFrame};
use crate::network::factory::TransportProviderFactory;
use crate::network::pool::{BufPool, PooledBuf};
use crate::network::server::{HrftService, RequestContext};
use crate::network::tls::ActorIdentity;
use crate::network::transport::{
	EpochCapabilityResolver, NodeCapability, NodeCapabilitySet, NodeRoleSet, TransportConnection,
	TransportProvider, TransportStream, TransportTier, TransportTierSet,
};
use crate::schema::{
	Consistency, CounterReadRequestMeta, CounterReadResponseMeta, FRAME_FLAG_STREAM_END,
	FrameHeader, LocalityPolicy, MsgType, PrimaryKeyDescriptor, QueryResponseMeta, ReadStatus,
	RowIdentityPolicy, SchemaEvolutionPolicy, TableDescriptorGetResponseMeta, TableObjectId,
	TableQueryCancelRequestMeta, TableQueryCancelResponseMeta, TableQueryCancelStatus,
	TableQueryRequestId, TableQueryRequestMeta, TableSchemaDescriptor, TableWriteRequestMeta,
	TableWriteResponseMeta, TenantId, WriteStatus,
};
use crate::simulator::network::{SimulatedTransportNetwork, SimulatedTransportProvider};
use arrow::datatypes::{DataType, Field, Schema};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
	pin::Pin,
	task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

mod fence_again;
mod silent_write;

const TIER: TransportTier = TransportTier::QuicIoUring;
/// A caller's deadline is taken from the real clock, which runs on a little.
const SLACK: u64 = 400;

/// One case on a paused clock of its own, which starts with the real one: a deadline is taken
/// from the real clock.
fn paused(case: impl Future<Output = ()>) {
	tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.start_paused(true)
		.build()
		.unwrap()
		.block_on(case);
}

fn node(id: u32) -> NodeId {
	NodeId { id, _reserved: 0 }
}

fn ms(millis: u64) -> Duration {
	Duration::from_millis(millis)
}

/// The seven reads that this route serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Request {
	Table,
	Counter,
	DescriptorGet,
	DescriptorList,
	Facts,
	TypeGet,
	TypeList,
}

impl Request {
	const ALL: [Self; 7] = [
		Self::Table,
		Self::Counter,
		Self::DescriptorGet,
		Self::DescriptorList,
		Self::Facts,
		Self::TypeGet,
		Self::TypeList,
	];
	const DATA: [Self; 2] = [Self::Table, Self::Counter];
	const CATALOG: [Self; 5] = [
		Self::DescriptorGet,
		Self::DescriptorList,
		Self::Facts,
		Self::TypeGet,
		Self::TypeList,
	];

	/// Its request and response message types.
	fn types(self) -> (MsgType, MsgType) {
		match self {
			Self::Table => (MsgType::TABLE_QUERY_REQ, MsgType::TABLE_QUERY_RESP),
			Self::Counter => (MsgType::COUNTER_READ_REQ, MsgType::COUNTER_READ_RESP),
			Self::DescriptorGet => (
				MsgType::TABLE_DESCRIPTOR_GET_REQ,
				MsgType::TABLE_DESCRIPTOR_GET_RESP,
			),
			Self::DescriptorList => (
				MsgType::TABLE_DESCRIPTOR_LIST_REQ,
				MsgType::TABLE_DESCRIPTOR_LIST_RESP,
			),
			Self::Facts => (
				MsgType::TABLE_OPTIMIZER_FACTS_GET_REQ,
				MsgType::TABLE_OPTIMIZER_FACTS_GET_RESP,
			),
			Self::TypeGet => (
				MsgType::LOGICAL_TYPE_GET_REQ,
				MsgType::LOGICAL_TYPE_GET_RESP,
			),
			Self::TypeList => (
				MsgType::LOGICAL_TYPE_LIST_REQ,
				MsgType::LOGICAL_TYPE_LIST_RESP,
			),
		}
	}
}

/// What a node does with one read.
#[derive(Clone, Copy, Debug)]
enum Read {
	AnswerAfter(Duration),
	/// Not the leader; hints this node, or none for 0.
	Redirect(u32),
	Silence,
	/// The stream ends without an answer.
	Cut,
	/// ADR 0160: the node is stopping. Only a table query is told so.
	Stopping,
	Refuse,
	Malformed,
	/// A table query's first frame, and then the end of the stream without the last one.
	FirstFrameOnly,
	/// A write's answer after this time.
	Says(Duration, silent_write::Say),
	/// A read barrier is unavailable until this long after the start of the case.
	AbleFrom(Duration),
	/// A read barrier is unavailable, which the node says after this time.
	UnavailableAfter(Duration),
	/// A read barrier's answer under another stream's number.
	WrongStream,
}

const ANSWER: Read = Read::AnswerAfter(Duration::ZERO);

/// What a node does with a STATUS.
#[derive(Clone, Copy, Debug)]
enum Status {
	/// This leader, or none.
	Names(Option<u32>),
	Silence,
	Cut,
	Malformed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Got {
	Fenced(crate::client::UpdateFence),
	Read,
	Write(crate::schema::ClientWriteId),
	Status,
	Cancel(TableQueryRequestId),
}

#[derive(Clone, Copy, Debug)]
struct Seen {
	at: u64,
	node: u32,
	got: Got,
}

/// The scripts of all nodes and what they received.
struct Script {
	started: tokio::time::Instant,
	/// The cluster's members with their roles.
	members: Vec<(u32, NodeRoleSet)>,
	/// Whether every member has the ParentDecisions capability.
	parent_decisions: bool,
	reads: Mutex<HashMap<u32, VecDeque<Read>>>,
	/// The last one of a node holds from then on.
	statuses: Mutex<HashMap<u32, VecDeque<Status>>>,
	/// What a node answers to a cancel; `None`: it is received and never answered.
	cancels: Option<TableQueryCancelStatus>,
	seen: Mutex<Vec<Seen>>,
}

impl Script {
	fn status_wire(&self, leader: Option<u32>, only: Option<u32>) -> ClusterStatusWire {
		let mut capabilities = NodeCapabilitySet::empty();
		if self.parent_decisions {
			capabilities = capabilities.with(NodeCapability::ParentDecisions);
		}
		ClusterStatusWire {
			epoch: 1,
			leader,
			replication_factor: 3,
			peers: self
				.members
				.iter()
				.filter(|(id, _)| only.is_none_or(|only| only == *id))
				.map(|(id, roles)| ClusterPeerWire {
					node_id: *id,
					address: format!("node-{id}"),
					tier_bits: TransportTierSet::empty().with(TIER).as_u8(),
					role_bits: roles.as_u8(),
					capability_bits: capabilities.as_u8(),
				})
				.collect(),
		}
	}
}

struct Node {
	id: u32,
	script: Arc<Script>,
}

fn frame(msg_type: MsgType, flags: u16, meta: Vec<u8>, trailing: Option<Vec<u8>>) -> HrftFrame {
	HrftFrame {
		header: FrameHeader {
			magic: HRFT_MAGIC,
			version: 1,
			msg_type: msg_type.0,
			flags,
			stream_id: 0,
			meta_len: meta.len() as u32,
			arrow_len: 0,
			trailing_len: trailing.as_ref().map_or(0, |bytes| bytes.len() as u32),
		},
		meta: PooledBuf::orphan(meta),
		arrow_payload: None,
		trailing: trailing.map(PooledBuf::orphan),
	}
}

/// The five catalog responses have one layout.
fn catalog_answer(request: Request, accepted: u8, reason: u8, hint: u32) -> HrftFrame {
	let found = match request {
		Request::DescriptorList if accepted == 1 => {
			Some(crate::schema::table::encode_table_schema_descriptors(&[]).unwrap())
		}
		Request::TypeList if accepted == 1 => {
			Some(crate::integration::compute::encode_logical_type_definitions(&[]).unwrap())
		}
		_ => None,
	};
	let mut meta: TableDescriptorGetResponseMeta = bytemuck::Zeroable::zeroed();
	meta.accepted = accepted;
	meta.reason_code = reason;
	meta.leader_hint = node(hint);
	meta.descriptor_len = found.as_ref().map_or(0, |bytes| bytes.len() as u32);
	let (_, response) = request.types();
	frame(response, 0, bytemuck::bytes_of(&meta).to_vec(), found)
}

/// A counter's value is the answering node's ID, so a test sees whose value it got.
fn data_answer(
	from: u32,
	request: Request,
	flags: u16,
	status: ReadStatus,
	hint: u32,
) -> HrftFrame {
	let (_, response) = request.types();
	let meta = if request == Request::Table {
		let mut meta: QueryResponseMeta = bytemuck::Zeroable::zeroed();
		meta.status = status;
		meta.leader_hint = node(hint);
		bytemuck::bytes_of(&meta).to_vec()
	} else {
		let mut meta: CounterReadResponseMeta = bytemuck::Zeroable::zeroed();
		meta.status = status;
		meta.value = u64::from(from);
		meta.leader_hint = node(hint);
		bytemuck::bytes_of(&meta).to_vec()
	};
	frame(response, flags, meta, None)
}

#[async_trait::async_trait]
impl HrftService for Node {
	async fn handle_frame(
		&self,
		_context: RequestContext,
		received: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		let msg_type = MsgType(received.header.msg_type);
		let note = |got| {
			self.script.seen.lock().unwrap().push(Seen {
				at: self.script.started.elapsed().as_millis() as u64,
				node: self.id,
				got,
			})
		};
		let cut = || std::io::Error::other("scripted: no answer");
		if msg_type == MsgType::UPDATE_FENCE_REQ {
			use crate::network::update_fence as fence;
			let request: fence::Request = fence::decode(&received, msg_type)?;
			note(Got::Read);
			let step = self
				.script
				.reads
				.lock()
				.unwrap()
				.get_mut(&self.id)
				.and_then(VecDeque::pop_front)
				.unwrap_or(ANSWER);
			match step {
				Read::Silence => return std::future::pending().await,
				Read::AnswerAfter(delay) => tokio::time::sleep(delay).await,
				Read::Cut => return Err(cut()),
				Read::Stopping | Read::AbleFrom(_) | Read::WrongStream => {}
				Read::UnavailableAfter(delay) => tokio::time::sleep(delay).await,
				Read::Malformed => {
					return Ok(Some(frame(MsgType::STATUS_RESP, 0, Vec::new(), None)));
				}
				_ => panic!("unexpected fence script {step:?}"),
			}
			let able = match step {
				Read::Stopping | Read::UnavailableAfter(_) => false,
				Read::AbleFrom(at) => self.script.started.elapsed() >= at,
				_ => true,
			};
			let answer = able.then_some(fence::UpdateFenceOutcome::Retired);
			let meta = fence::encode((request, answer))?;
			let mut reply = frame(MsgType::UPDATE_FENCE_RESP, 0, meta, None);
			reply.header = fence::header(MsgType::UPDATE_FENCE_RESP, 0, reply.meta.len());
			if matches!(step, Read::WrongStream) {
				reply.header.stream_id = 1;
			}
			return Ok(Some(reply));
		}
		if msg_type == MsgType::STATUS_REQ {
			note(Got::Status);
			let status = {
				let mut statuses = self.script.statuses.lock().unwrap();
				let script = statuses.get_mut(&self.id).unwrap();
				if script.len() > 1 {
					script.pop_front().unwrap()
				} else {
					script[0]
				}
			};
			return match status {
				Status::Names(leader) => Ok(Some(frame(
					MsgType::STATUS_RESP,
					0,
					crate::network::wire::encode(&self.script.status_wire(leader, None))?,
					None,
				))),
				Status::Silence => std::future::pending().await,
				Status::Cut => Err(cut()),
				Status::Malformed => Ok(Some(frame(MsgType::STATUS_RESP, 0, vec![0xff; 3], None))),
			};
		}
		if msg_type == MsgType::TABLE_QUERY_CANCEL_REQ {
			let cancel: TableQueryCancelRequestMeta = bytemuck::pod_read_unaligned(&received.meta);
			note(Got::Cancel(cancel.request_id));
			let Some(status) = self.script.cancels else {
				return std::future::pending().await;
			};
			let answer = TableQueryCancelResponseMeta {
				status,
				_pad: [0; 7],
			};
			return Ok(Some(frame(
				MsgType::TABLE_QUERY_CANCEL_RESP,
				0,
				bytemuck::bytes_of(&answer).to_vec(),
				None,
			)));
		}
		if msg_type == MsgType::TABLE_WRITE_REQ {
			let meta: TableWriteRequestMeta = bytemuck::pod_read_unaligned(&received.meta);
			note(Got::Write(meta.parent_write_id));
			let step = self
				.script
				.reads
				.lock()
				.unwrap()
				.get_mut(&self.id)
				.and_then(VecDeque::pop_front)
				.unwrap_or(ANSWER);
			let mut answer: TableWriteResponseMeta = bytemuck::Zeroable::zeroed();
			answer.write.echoed_write_id = meta.parent_write_id;
			match step {
				Read::Silence => return std::future::pending().await,
				Read::AnswerAfter(delay) => {
					tokio::time::sleep(delay).await;
					answer.write.status = WriteStatus::OK;
				}
				Read::Redirect(hint) => {
					answer.write.status = WriteStatus::NOT_LEADER;
					answer.write.leader_hint = node(hint);
				}
				Read::Cut => return Err(cut()),
				Read::Says(delay, say) => {
					tokio::time::sleep(delay).await;
					say.put(&mut answer);
				}
				_ => panic!("unexpected write script {step:?}"),
			}
			let meta = bytemuck::bytes_of(&answer).to_vec();
			return Ok(Some(frame(MsgType::TABLE_WRITE_RESP, 0, meta, None)));
		}
		let request = if msg_type == MsgType::FENCED_TABLE_QUERY_REQ {
			let meta = bytemuck::pod_read_unaligned(
				&received.meta[..std::mem::size_of::<crate::schema::TableQueryRequestMeta>()],
			);
			let f = crate::network::update_fence::query_fence(&received, &meta)?
				.expect("missing fence");
			note(Got::Fenced(f));
			Request::Table
		} else {
			Request::ALL
				.into_iter()
				.find(|request| request.types().0 == msg_type)
				.expect("a scripted request")
		};
		note(Got::Read);
		let read = self
			.script
			.reads
			.lock()
			.unwrap()
			.get_mut(&self.id)
			.and_then(VecDeque::pop_front)
			.unwrap_or(ANSWER);
		let catalog = Request::CATALOG.contains(&request);
		Ok(Some(match read {
			Read::AnswerAfter(wait) => {
				tokio::time::sleep(wait).await;
				if catalog {
					let lists = matches!(request, Request::DescriptorList | Request::TypeList);
					if lists {
						catalog_answer(request, 1, CONTROL_REASON_GRANTED, 0)
					} else {
						let absent = crate::network::control_server::CONTROL_REASON_NOT_FOUND;
						catalog_answer(request, 0, absent, 0)
					}
				} else {
					data_answer(self.id, request, FRAME_FLAG_STREAM_END, ReadStatus::OK, 0)
				}
			}
			Read::Redirect(hint) if catalog => {
				catalog_answer(request, 0, CONTROL_REASON_NOT_LEADER, hint)
			}
			Read::Redirect(hint) => data_answer(self.id, request, 0, ReadStatus::NOT_LEADER, hint),
			Read::Silence => std::future::pending().await,
			Read::Cut => return Err(cut()),
			Read::Stopping => {
				assert_eq!(request, Request::Table);
				let status = ReadStatus::NODE_DRAINING;
				data_answer(self.id, request, FRAME_FLAG_STREAM_END, status, 0)
			}
			Read::Refuse if catalog => {
				catalog_answer(request, 0, CONTROL_REASON_AUTHORIZATION_FAILED, 0)
			}
			Read::Refuse => data_answer(self.id, request, 0, ReadStatus::QUERY_CANCELLED, 0),
			Read::Malformed => frame(MsgType::STATUS_RESP, 0, Vec::new(), None),
			Read::FirstFrameOnly => {
				// An empty first frame that does not end its stream.
				data_answer(self.id, request, 0, ReadStatus::KEY_NOT_FOUND, 0)
			}
			Read::Says(..) | Read::AbleFrom(_) | Read::UnavailableAfter(_) | Read::WrongStream => {
				panic!("unexpected read script {read:?}")
			}
		}))
	}
}

/// How the cluster is set up before the client starts. Nodes 1, 2 and 3 are members with both
/// roles, node 1 is the client's leader, and every node answers unless it is scripted.
struct Setup {
	members: Vec<(u32, NodeRoleSet)>,
	/// Whether every member has the ParentDecisions capability.
	parent_decisions: bool,
	leader: Option<u32>,
	/// The client starts with this member only.
	knows_only: Option<u32>,
	bootstrap_peers: Vec<u32>,
	/// The production source has connections of its own, to the members it was seeded with:
	/// all, or these.
	source_knows: Option<Vec<u32>>,
	source: Option<Arc<dyn TopologySource>>,
	/// Nodes whose connect is refused.
	refused: Vec<u32>,
	reads: Vec<(u32, Vec<Read>)>,
	statuses: Vec<(u32, Vec<Status>)>,
	cancels: Option<TableQueryCancelStatus>,
	/// This node resets the second stream of every connection, and only that one.
	refuses_second_stream: Option<u32>,
	/// This node denies every stream after so many.
	denies_stream: Option<(u32, usize)>,
	/// How the first stream to a node takes what is sent.
	upload: Option<(u32, silent_write::Upload)>,
}

fn both() -> NodeRoleSet {
	NodeRoleSet::empty()
		.with(NodeRole::Data)
		.with(NodeRole::Control)
}

impl Default for Setup {
	fn default() -> Self {
		Self {
			members: [1, 2, 3].map(|id| (id, both())).into(),
			parent_decisions: false,
			leader: Some(1),
			knows_only: None,
			bootstrap_peers: Vec::new(),
			source_knows: None,
			source: None,
			refused: Vec::new(),
			reads: Vec::new(),
			statuses: Vec::new(),
			cancels: Some(TableQueryCancelStatus::ACCEPTED),
			refuses_second_stream: None,
			denies_stream: None,
			upload: None,
		}
	}
}

impl Setup {
	/// Node 1 takes a read and answers nothing, STATUS included. The others name `leader`.
	fn silent_first(leader: Option<u32>) -> Self {
		Self {
			reads: vec![(1, vec![Read::Silence; 3])],
			statuses: vec![
				(1, vec![Status::Silence]),
				(2, vec![Status::Names(leader)]),
				(3, vec![Status::Names(leader)]),
			],
			..Self::default()
		}
	}
}

#[test]
fn dc380_silent_lowest_fence_target_does_not_consume_its_whole_share() {
	paused(async {
		let fixture = start(Setup::silent_first(Some(2)));
		let id = crate::schema::ClientWriteId {
			client_uuid: [3; 16],
			sequence_no: 1,
			idempotency_ttl_ms: 1000,
			_pad: 0,
		};
		let answer = fixture
			.client
			.update_fence(TenantId::ZERO, TableObjectId::new([4; 16]), 1, id)
			.await
			.unwrap();
		assert_eq!(answer, crate::client::UpdateFenceOutcome::Retired);
		assert_eq!(fixture.nodes(Got::Read), [1, 2]);
		let elapsed = fixture.script.started.elapsed();
		assert!(
			(ms(25)..ms(100)).contains(&elapsed),
			"silent first target cost {elapsed:?}"
		);
	});
}

#[test]
fn dc380_fence_limits_concurrency_and_refills_only_retryable_attempts() {
	for (steps, nodes, error, lower, upper) in [
		(vec![ANSWER], vec![1], None, 0, 25),
		(
			vec![Read::Stopping, Read::Stopping],
			vec![1, 2, 3],
			None,
			0,
			25,
		),
		(vec![Read::Cut, Read::Silence], vec![1, 2, 3], None, 25, 100),
		(
			vec![Read::Silence, Read::Malformed],
			vec![1, 2],
			Some(ErrorKind::InvalidData),
			25,
			100,
		),
		(
			vec![Read::AnswerAfter(ms(60)), Read::Silence],
			vec![1, 2],
			None,
			60,
			100,
		),
		(vec![Read::Silence; 2], vec![1, 2, 3], None, 3333, 3400),
		(
			vec![Read::Silence; 3],
			vec![1, 2, 3, 1, 2, 3],
			Some(ErrorKind::TimedOut),
			10000,
			10005,
		),
	] {
		paused(async {
			let fixture = start(Setup {
				reads: steps
					.into_iter()
					.enumerate()
					// A silent node stays silent when it is asked again.
					.map(|(i, step)| {
						let again = if matches!(step, Read::Silence) { 9 } else { 1 };
						(i as u32 + 1, vec![step; again])
					})
					.collect(),
				..Setup::default()
			});
			let id = crate::schema::ClientWriteId {
				client_uuid: [3; 16],
				sequence_no: 1,
				idempotency_ttl_ms: 1000,
				_pad: 0,
			};
			let result = fixture
				.client
				.update_fence(TenantId::ZERO, TableObjectId::new([4; 16]), 1, id)
				.await;
			assert_eq!(fixture.nodes(Got::Read), nodes);
			assert_eq!(result.as_ref().err().map(|e| e.kind()), error);
			let elapsed = fixture.script.started.elapsed();
			assert!(
				(ms(lower)..ms(upper)).contains(&elapsed),
				"targets {nodes:?} took {elapsed:?}"
			);
		});
	}
}

struct Fixture {
	script: Arc<Script>,
	client: Arc<WendelonClient>,
	active_streams: Arc<AtomicUsize>,
	lives: Arc<silent_write::Lives>,
}

fn start(setup: Setup) -> Fixture {
	let mut statuses: HashMap<u32, VecDeque<Status>> = setup
		.members
		.iter()
		.map(|(id, _)| (*id, VecDeque::from([Status::Names(setup.leader)])))
		.collect();
	for (id, script) in setup.statuses {
		statuses.insert(id, script.into());
	}
	let script = Arc::new(Script {
		started: tokio::time::Instant::now(),
		members: setup.members,
		parent_decisions: setup.parent_decisions,
		reads: Mutex::new(
			setup
				.reads
				.into_iter()
				.map(|(id, script)| (id, script.into()))
				.collect(),
		),
		statuses: Mutex::new(statuses),
		cancels: setup.cancels,
		seen: Mutex::default(),
	});
	let network = Arc::new(SimulatedTransportNetwork::default());
	for (id, _) in &script.members {
		if !setup.refused.contains(id) {
			let service = Arc::new(Node {
				id: *id,
				script: script.clone(),
			});
			network.publish(node(*id), &format!("node-{id}"), service);
		}
	}
	let active_streams = Arc::new(AtomicUsize::new(0));
	let lives = Arc::new(silent_write::Lives::default());
	let provider: Arc<dyn TransportProvider> = Arc::new(RefusingProvider {
		inner: SimulatedTransportProvider::new(
			node(99),
			network,
			BufPool::new(64, 1024 * 1024),
			TIER,
		),
		refuses: setup.refuses_second_stream,
		denies: setup.denies_stream,
		active_streams: active_streams.clone(),
		lives: lives.clone(),
		upload: Mutex::new(setup.upload),
	});
	let source = setup.source.unwrap_or_else(|| {
		let mut seed = script.status_wire(None, None);
		if let Some(known) = setup.source_knows {
			seed.peers.retain(|peer| known.contains(&peer.node_id));
		}
		let seed = Arc::new(seed.to_membership());
		let (_, members) = tokio::sync::watch::channel(seed);
		let factory = TransportProviderFactory::new(
			TransportTierSet::empty().with(TIER),
			[(TIER, provider.clone())].into(),
			Arc::new(EpochCapabilityResolver::new(members.clone())),
			members,
		);
		Arc::new(ControlRingTopologySource::new(
			factory,
			BufPool::new(64, 1024 * 1024),
			setup.bootstrap_peers.into_iter().map(node).collect(),
		))
	});
	let client = WendelonClient::new(WendelonClientConfig {
		local_tiers: TransportTierSet::empty().with(TIER),
		providers: [(TIER, provider)].into(),
		bootstrap: script.status_wire(setup.leader, setup.knows_only),
		topology: source,
		pool_max_retained: 64,
		pool_max_cap_bytes: 1024 * 1024,
	});
	Fixture {
		script,
		client,
		active_streams,
		lives,
	}
}

/// The simulated transport, on which one node refuses a stream as a QUIC peer does.
struct RefusingProvider {
	inner: SimulatedTransportProvider,
	refuses: Option<u32>,
	denies: Option<(u32, usize)>,
	active_streams: Arc<AtomicUsize>,
	lives: Arc<silent_write::Lives>,
	upload: Mutex<Option<(u32, silent_write::Upload)>>,
}

#[async_trait::async_trait]
impl TransportProvider for RefusingProvider {
	fn withdraw_local(
		&self,
		node_id: NodeId,
		address: &str,
		service: &Arc<dyn HrftService>,
	) -> std::io::Result<()> {
		self.inner.withdraw_local(node_id, address, service)
	}

	async fn connect(
		&self,
		target: NodeId,
		address: &str,
	) -> std::io::Result<Arc<dyn TransportConnection>> {
		let life = self.lives.dial(target.id).await;
		let inner = self.inner.connect(target, address).await?;
		let upload = self
			.upload
			.lock()
			.unwrap()
			.take_if(|(slow, _)| *slow == target.id);
		Ok(Arc::new(RefusingConnection {
			inner,
			refuses: self.refuses == Some(target.id),
			denies: self
				.denies
				.filter(|(node, _)| *node == target.id)
				.map(|(_, after)| after),
			opened: AtomicUsize::new(0),
			active_streams: self.active_streams.clone(),
			target: target.id,
			life,
			lives: self.lives.clone(),
			upload: Mutex::new(upload.map(|(_, upload)| upload)),
		}))
	}
}

struct RefusingConnection {
	inner: Arc<dyn TransportConnection>,
	refuses: bool,
	denies: Option<usize>,
	opened: AtomicUsize,
	active_streams: Arc<AtomicUsize>,
	target: u32,
	/// Which life of its node this connection reaches.
	life: usize,
	lives: Arc<silent_write::Lives>,
	upload: Mutex<Option<silent_write::Upload>>,
}

#[async_trait::async_trait]
impl TransportConnection for RefusingConnection {
	async fn open_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
		if self
			.denies
			.is_some_and(|after| self.opened.load(Ordering::SeqCst) >= after)
		{
			return Err(std::io::Error::new(
				ErrorKind::PermissionDenied,
				"scripted stream admission",
			));
		}
		if self.opened.fetch_add(1, Ordering::SeqCst) == 1 && self.refuses {
			return Err(quinn::ReadError::Reset(0u32.into()).into());
		}
		let inner = if self.lives.reaches(self.target, self.life) {
			self.inner.open_bi().await?
		} else {
			Box::new(silent_write::DeadStream)
		};
		let inner = match self.upload.lock().unwrap().take() {
			Some(upload) => Box::new(silent_write::SlowStream::new(inner, upload)),
			None => inner,
		};
		self.active_streams.fetch_add(1, Ordering::SeqCst);
		Ok(Box::new(CountedStream {
			inner,
			active: self.active_streams.clone(),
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

struct CountedStream {
	inner: Box<dyn TransportStream>,
	active: Arc<AtomicUsize>,
}

impl Drop for CountedStream {
	fn drop(&mut self) {
		assert!(self.active.fetch_sub(1, Ordering::SeqCst) > 0);
	}
}

impl AsyncRead for CountedStream {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		Pin::new(&mut self.inner).poll_read(cx, buf)
	}
}

impl AsyncWrite for CountedStream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		Pin::new(&mut self.inner).poll_write(cx, buf)
	}
	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut self.inner).poll_flush(cx)
	}
	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		Pin::new(&mut self.inner).poll_shutdown(cx)
	}
}

#[async_trait::async_trait]
impl TransportStream for CountedStream {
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

#[test]
fn dc380_fence_permission_failure_is_fatal_while_another_attempt_waits() {
	paused(async {
		let fixture = start(Setup {
			reads: vec![(1, vec![Read::Silence])],
			denies_stream: Some((2, 0)),
			..Setup::default()
		});
		let id = crate::schema::ClientWriteId {
			client_uuid: [3; 16],
			sequence_no: 1,
			idempotency_ttl_ms: 1000,
			_pad: 0,
		};
		let result = fixture
			.client
			.update_fence(TenantId::ZERO, TableObjectId::new([4; 16]), 1, id)
			.await;
		assert!(
			matches!(&result, Err(error) if error.kind() == ErrorKind::PermissionDenied),
			"DC380_PERMISSION_FATAL: the fence must preserve the fatal permission result: {result:?}"
		);
		let error = result.unwrap_err();
		assert_eq!(error.kind(), ErrorKind::PermissionDenied);
		assert_eq!(fixture.nodes(Got::Read), [1]);
		assert_eq!(fixture.active_streams.load(Ordering::SeqCst), 0);
		assert!((ms(25)..ms(100)).contains(&fixture.script.started.elapsed()));
		assert!(fixture.nodes(Got::Status).is_empty());
	});
}

#[test]
fn dc380_cancelling_a_fence_drops_both_live_attempts_without_a_fallback() {
	paused(async {
		let fixture = start(Setup {
			reads: vec![(1, vec![Read::Silence]), (2, vec![Read::Silence])],
			..Setup::default()
		});
		let id = crate::schema::ClientWriteId {
			client_uuid: [3; 16],
			sequence_no: 1,
			idempotency_ttl_ms: 1000,
			_pad: 0,
		};
		let mut call = Box::pin(fixture.client.update_fence(
			TenantId::ZERO,
			TableObjectId::new([4; 16]),
			1,
			id,
		));
		tokio::select! {
			biased;
			answer = &mut call => panic!("silent attempts answered: {answer:?}"),
			_ = tokio::time::sleep(ms(50)) => {}
		}
		assert_eq!(fixture.nodes(Got::Read), [1, 2]);
		assert_eq!(fixture.active_streams.load(Ordering::SeqCst), 2);
		drop(call);
		assert_eq!(fixture.active_streams.load(Ordering::SeqCst), 0);
		tokio::time::advance(ms(10_000)).await;
		assert_eq!(fixture.nodes(Got::Read), [1, 2]);
		assert!(fixture.nodes(Got::Status).is_empty());
	});
}

/// A source that cannot bound itself: it hangs, or fails at once.
struct Unbounded {
	hangs: bool,
}

#[async_trait::async_trait]
impl TopologySource for Unbounded {
	async fn fetch(&self) -> std::io::Result<ClusterStatusWire> {
		if self.hangs {
			std::future::pending::<()>().await;
		}
		Err(std::io::Error::other("scripted: no snapshot"))
	}
}

fn descriptor() -> TableSchemaDescriptor {
	TableSchemaDescriptor::new(
		TableObjectId::new([0x51; 16]),
		3,
		"client",
		"items",
		&Schema::new(vec![Field::new("id", DataType::Int64, false)]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::IdentityProjection,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn table_request(deadline_ms: u64) -> TableQueryRequest {
	let descriptor = descriptor();
	let mut meta: TableQueryRequestMeta = bytemuck::Zeroable::zeroed();
	meta.expected_epoch = 1;
	meta.tenant_id = TenantId::ZERO;
	meta.table_object_id = descriptor.table_object_id;
	meta.schema_generation = descriptor.schema_generation;
	meta.physical_descriptor_fingerprint = *descriptor.physical_descriptor_fingerprint.as_bytes();
	meta.consistency = Consistency::LINEARIZABLE;
	meta.row_identity_projection = RowIdentityProjection::None.as_u8();
	meta.deadline_remaining_millis = deadline_ms;
	TableQueryRequest {
		meta,
		descriptor,
		pbc: Vec::new(),
		runtime_filter: None,
		row_identity: RowIdentityProjection::None,
	}
}

impl Fixture {
	/// One public call; the table query with this caller deadline (0: none).
	async fn read_within(&self, request: Request, deadline_ms: u64) -> std::io::Result<()> {
		let client = &self.client;
		let tenant = TenantId::ZERO;
		match request {
			Request::Table => client
				.table_query(table_request(deadline_ms))
				.await
				.map(|_| ()),
			Request::Counter => {
				let mut meta: CounterReadRequestMeta = bytemuck::Zeroable::zeroed();
				meta.expected_epoch = 1;
				client
					.counter_read(CounterReadRequest { meta })
					.await
					.map(|_| ())
			}
			Request::DescriptorGet => client
				.get_table_schema_descriptor(tenant, "client", "items")
				.await
				.map(|_| ()),
			Request::DescriptorList => client
				.list_table_schema_descriptors(tenant)
				.await
				.map(|_| ()),
			Request::Facts => client
				.get_table_optimizer_facts(tenant, "client", "items", &descriptor())
				.await
				.map(|_| ()),
			Request::TypeGet => client
				.get_logical_type_definition(tenant, "money")
				.await
				.map(|_| ()),
			Request::TypeList => client
				.list_logical_type_definitions(tenant)
				.await
				.map(|_| ()),
		}
	}

	async fn read(&self, request: Request) -> std::io::Result<()> {
		// Ten minutes on the paused clock: a call that never ends is a failure, not a hang.
		tokio::time::timeout(ms(600_000), self.read_within(request, 0))
			.await
			.expect("the call ended")
	}

	fn elapsed(&self) -> u64 {
		self.script.started.elapsed().as_millis() as u64
	}

	fn seen(&self) -> Vec<Seen> {
		self.script.seen.lock().unwrap().clone()
	}

	/// The nodes that got `what`, in order.
	fn nodes(&self, what: Got) -> Vec<u32> {
		let seen = self.seen();
		seen.iter()
			.filter(|seen| seen.got == what)
			.map(|seen| seen.node)
			.collect()
	}

	fn cancels(&self) -> Vec<(u32, TableQueryRequestId)> {
		let seen = self.seen();
		seen.iter()
			.filter_map(|seen| match seen.got {
				Got::Cancel(id) => Some((seen.node, id)),
				_ => None,
			})
			.collect()
	}

	/// Whatever the client may have left behind would show within this time.
	async fn expect_nothing_more(&self) {
		let before = self.seen().len();
		tokio::time::sleep(Duration::from_secs(120)).await;
		assert_eq!(self.seen().len(), before, "{:?}", self.seen());
	}
}

/// The replicas of the table's range, in the order the client has them.
fn replicas(fixture: &Fixture, request: Request) -> Vec<u32> {
	let locality = match request {
		Request::Table => {
			crate::client::core::table_query_route_locality(TenantId::ZERO, &descriptor()).unwrap()
		}
		_ => Locality::from(crate::schema::Identity::new([0; 32])),
	};
	let replicas = fixture.client.replicas_for_locality(locality);
	replicas.iter().map(|node| node.id).collect()
}

fn near(actual: u64, expected: u64) -> bool {
	(expected..=expected + SLACK).contains(&actual)
}

fn deadline_exceeded(error: &Error) -> bool {
	error
		.get_ref()
		.and_then(|source| source.downcast_ref::<crate::client::core::QueryStatusError>())
		.is_some_and(|status| status.status == ReadStatus::QUERY_DEADLINE_EXCEEDED)
}

/// D1, D2, D4: a node that gives neither a first answer nor a STATUS is left after 2 s for the
/// leader that the other nodes name.
#[tokio::test(start_paused = true)]
async fn a_silent_first_node_is_left_for_the_leader_of_a_refreshed_topology() {
	for request in Request::ALL {
		let fixture = start(Setup::silent_first(Some(3)));
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 2_000, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1, 3], "{request:?}");
		let statuses = fixture.nodes(Got::Status);
		assert_eq!(
			statuses[0], 1,
			"{request:?}: the asked node is probed first"
		);
		assert_eq!(statuses.len(), 2, "{request:?}: one probe, one refresh");
		assert_ne!(statuses[1], 1, "{request:?}");
		assert_eq!(fixture.client.leader(), Some(node(3)), "{request:?}");
		// The next call goes straight to the new leader.
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 2_000, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1, 3, 3], "{request:?}");
		fixture.expect_nothing_more().await;
	}
}

/// D1: a STATUS that is cut or does not decode is no sign of life either.
#[tokio::test(start_paused = true)]
async fn a_probe_that_fails_or_does_not_decode_means_silent() {
	for status in [Status::Cut, Status::Malformed] {
		for request in Request::ALL {
			let mut setup = Setup::silent_first(Some(2));
			setup.statuses[0].1 = vec![status];
			let fixture = start(setup);
			fixture.read(request).await.unwrap();
			assert_eq!(fixture.elapsed(), 1_000, "{request:?} {status:?}");
			assert_eq!(fixture.nodes(Got::Read), [1, 2], "{request:?} {status:?}");
		}
	}
}

/// D1: a slow read on a live node is never left, and its node is asked every 5 s.
#[tokio::test(start_paused = true)]
async fn a_quiet_node_that_answers_status_is_not_left() {
	for request in Request::ALL {
		let fixture = start(Setup {
			reads: vec![(1, vec![Read::AnswerAfter(ms(30_500))])],
			..Setup::default()
		});
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 30_500, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1], "{request:?}");
		let probes: Vec<_> = fixture
			.seen()
			.iter()
			.filter(|seen| seen.got == Got::Status)
			.map(|seen| (seen.node, seen.at))
			.collect();
		let expected = [1_000, 6_000, 11_000, 16_000, 21_000, 26_000].map(|at| (1, at));
		assert_eq!(probes, expected, "{request:?}");
	}
}

/// D1: a refused STATUS shows that the node is alive at that moment and no longer. When the node
/// then goes silent, the next STATUS finds out, and the call leaves it.
#[tokio::test(start_paused = true)]
async fn a_node_that_refused_a_status_and_then_went_silent_is_left() {
	for request in Request::ALL {
		let fixture = start(Setup {
			refuses_second_stream: Some(1),
			..Setup::silent_first(Some(3))
		});
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 7_000, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1, 3], "{request:?}");
		assert_eq!(fixture.nodes(Got::Status)[0], 1, "{request:?}");
	}
}

/// D2: the first attempt goes on beside the probe and beside the refresh, and its answer wins.
#[tokio::test(start_paused = true)]
async fn an_answer_during_the_probe_or_the_refresh_ends_the_call() {
	for request in Request::ALL {
		for answer_at in [1_500, 2_500] {
			let fixture = start(Setup {
				reads: vec![(1, vec![Read::AnswerAfter(ms(answer_at))])],
				statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
				..Setup::default()
			});
			fixture.read(request).await.unwrap();
			assert_eq!(fixture.elapsed(), answer_at, "{request:?}");
			assert_eq!(fixture.nodes(Got::Read), [1], "{request:?}");
			let refreshing = fixture.nodes(Got::Status).len() > 1;
			assert_eq!(refreshing, answer_at > 2_000, "{request:?}: the premise");
			assert!(fixture.cancels().is_empty());
		}
	}
}

/// D2: an answer that is ready in the same poll as the replacement wins over it.
#[tokio::test(start_paused = true)]
async fn an_answer_that_is_ready_with_the_replacement_wins() {
	// This source names node 3 without a wait, so the replacement is chosen in the very poll in
	// which the STATUS runs out.
	let named = start(Setup::default()).script.status_wire(Some(3), None);
	let fixture = start(Setup {
		source: Some(Arc::new(StaticTopologySource::new(named))),
		..Setup::silent_first(Some(3))
	});
	let locality = Locality::from(crate::schema::Identity::new([0; 32]));
	for (answer_at, answered) in [(2_000, true), (2_001, false)] {
		let mut call = ReadCall::new(ReadRange::Data(locality), None);
		let attempt = async {
			tokio::time::sleep(ms(answer_at)).await;
			Ok::<_, AttemptError>(())
		};
		let asked = fixture.client.ask(&mut call, node(1), false, attempt).await;
		assert_eq!(matches!(asked, Asked::Answered(Ok(()))), answered);
		assert_eq!(call.next.is_none(), answered);
	}
}

/// D6: a failed exchange is searched around at once, with no probe and no cancel.
#[tokio::test(start_paused = true)]
async fn a_failed_transport_is_replaced_at_once() {
	for request in Request::ALL {
		for refused in [false, true] {
			let mut setup = Setup::silent_first(Some(2));
			setup.reads = vec![(1, vec![Read::Cut])];
			setup.refused = if refused { vec![1] } else { Vec::new() };
			let fixture = start(setup);
			fixture.read(request).await.unwrap();
			assert_eq!(fixture.elapsed(), 0, "{request:?}");
			let reads: &[u32] = if refused { &[2] } else { &[1, 2] };
			assert_eq!(fixture.nodes(Got::Read), reads, "{request:?}");
			assert_eq!(fixture.nodes(Got::Status), [2], "{request:?}");
			assert!(fixture.cancels().is_empty(), "{request:?}");
			fixture.expect_nothing_more().await;
		}
	}
}

/// D6: without a replacement, or on the last attempt, the call ends with the transport error.
#[tokio::test(start_paused = true)]
async fn a_failed_transport_without_a_replacement_is_the_calls_error() {
	for request in Request::ALL {
		let fixture = start(Setup {
			reads: vec![(1, vec![Read::Cut])],
			statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
			..Setup::default()
		});
		let error = fixture.read(request).await.unwrap_err();
		assert_eq!(
			error.kind(),
			ErrorKind::UnexpectedEof,
			"{request:?}: {error}"
		);
		assert_eq!(fixture.elapsed(), 2_000, "{request:?}: one refresh");
		assert_eq!(fixture.nodes(Got::Read), [1], "{request:?}");

		let fixture = start(Setup {
			reads: [1, 2, 3].map(|id| (id, vec![Read::Cut])).into(),
			..Setup::default()
		});
		let error = fixture.read(request).await.unwrap_err();
		assert_eq!(
			error.kind(),
			ErrorKind::UnexpectedEof,
			"{request:?}: {error}"
		);
		let mut reads = fixture.nodes(Got::Read);
		reads.sort();
		assert_eq!(reads, [1, 2, 3], "{request:?}: each node once");
		assert_eq!(
			fixture.nodes(Got::Status).len(),
			2,
			"{request:?}: none after the last"
		);
	}
}

/// ADR 0160: a node that is stopping says so instead of a first frame. It is left as after a
/// failed exchange: at once, with no probe and no cancel, and not asked again.
#[tokio::test(start_paused = true)]
async fn a_node_that_is_stopping_is_left_at_once() {
	let mut setup = Setup::silent_first(Some(2));
	setup.reads = vec![(1, vec![Read::Stopping])];
	let fixture = start(setup);
	fixture.read(Request::Table).await.unwrap();
	assert_eq!(fixture.elapsed(), 0);
	assert_eq!(fixture.nodes(Got::Read), [1, 2]);
	assert_eq!(fixture.nodes(Got::Status), [2]);
	assert!(fixture.cancels().is_empty());
	fixture.expect_nothing_more().await;
}

/// ADR 0160: when every node is stopping, each is asked once and the error names the status.
#[tokio::test(start_paused = true)]
async fn a_read_whose_nodes_are_all_stopping_names_the_status() {
	let fixture = start(Setup {
		reads: [1, 2, 3].map(|id| (id, vec![Read::Stopping])).into(),
		..Setup::default()
	});
	let error = fixture.read(Request::Table).await.unwrap_err();
	let status = error
		.get_ref()
		.and_then(|source| source.downcast_ref::<crate::client::core::QueryStatusError>())
		.map(|failed| failed.status);
	assert_eq!(status, Some(ReadStatus::NODE_DRAINING), "{error}");
	let mut reads = fixture.nodes(Got::Read);
	reads.sort();
	assert_eq!(reads, [1, 2, 3], "each node once");
}

/// ADR 0160: the reason stays the stopping node when the nodes after it cannot be reached, or
/// are reached and cut the read. The controls: without a stopping node the error is the failed
/// exchange's.
#[tokio::test(start_paused = true)]
async fn a_stopping_node_is_the_reason_also_when_no_other_can_be_reached() {
	for (first, others, expected) in [
		(Read::Stopping, None, Some(ReadStatus::NODE_DRAINING)),
		(
			Read::Stopping,
			Some(Read::Cut),
			Some(ReadStatus::NODE_DRAINING),
		),
		(Read::Cut, None, None),
		(Read::Cut, Some(Read::Cut), None),
	] {
		let mut reads = vec![(1, vec![first])];
		reads.extend(
			others
				.iter()
				.flat_map(|then| [2, 3].map(|node| (node, vec![*then]))),
		);
		let fixture = start(Setup {
			reads,
			refused: if others.is_some() { vec![] } else { vec![2, 3] },
			..Setup::default()
		});
		let error = fixture.read(Request::Table).await.unwrap_err();
		let status = error
			.get_ref()
			.and_then(|source| source.downcast_ref::<crate::client::core::QueryStatusError>())
			.map(|failed| failed.status);
		assert_eq!(status, expected, "{first:?} {others:?}: {error}");
		let mut asked = fixture.nodes(Got::Read);
		asked.sort_unstable();
		let all: &[u32] = if others.is_some() { &[1, 2, 3] } else { &[1] };
		assert_eq!(asked, all, "{first:?} {others:?}");
	}
}

/// D3, D4: a refresh that hangs, fails, names no leader or names the silent node still leads to
/// a node that is not silent.
#[tokio::test(start_paused = true)]
async fn a_refresh_without_a_usable_leader_leads_to_another_node() {
	for request in Request::ALL {
		for hangs in [true, false] {
			let fixture = start(Setup {
				source: Some(Arc::new(Unbounded { hangs })),
				..Setup::silent_first(None)
			});
			fixture.read(request).await.unwrap();
			// Two candidates and one more second for a source that does not keep its bound.
			let expected = if hangs { 5_000 } else { 2_000 };
			assert_eq!(fixture.elapsed(), expected, "{request:?}");
			let reads = fixture.nodes(Got::Read);
			assert!(reads.len() == 2 && reads[1] != 1, "{request:?}: {reads:?}");
		}
		for names in [None, Some(1)] {
			let fixture = start(Setup::silent_first(names));
			fixture.read(request).await.unwrap();
			assert_eq!(fixture.elapsed(), 2_000, "{request:?} {names:?}");
			let reads = fixture.nodes(Got::Read);
			assert!(reads.len() == 2 && reads[1] != 1, "{request:?}: {reads:?}");
		}
	}
}

/// D3: the source's own peers are asked when the client knows no other member.
#[tokio::test(start_paused = true)]
async fn a_client_that_knows_only_the_silent_node_asks_the_bootstrap_peers() {
	for request in Request::ALL {
		let fixture = start(Setup {
			knows_only: Some(1),
			bootstrap_peers: vec![1, 2, 3],
			..Setup::silent_first(Some(3))
		});
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 2_000, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1, 3], "{request:?}");
		assert_eq!(fixture.nodes(Got::Status), [1, 2], "{request:?}");
	}
}

/// D3: a member that the source has no address of is asked over the client's own connections,
/// and is not taken for silent: an ordinary redirect to it is followed.
#[tokio::test(start_paused = true)]
async fn a_member_that_the_source_cannot_address_is_still_asked() {
	for request in Request::ALL {
		let fixture = start(Setup {
			bootstrap_peers: vec![1],
			source_knows: Some(vec![1]),
			..Setup::silent_first(Some(3))
		});
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 2_000, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1, 3], "{request:?}");
		assert_eq!(fixture.client.leader(), Some(node(3)), "{request:?}");

		let fixture = start(Setup {
			bootstrap_peers: vec![1],
			source_knows: Some(vec![1]),
			reads: vec![(1, vec![Read::Redirect(3)])],
			..Setup::default()
		});
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 0, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1, 3], "{request:?}");
	}
}

/// D5: the refresh of a catalog read that knows no leader passes a silent peer after 1 s, and a
/// snapshot that names this peer does not lead to it.
#[tokio::test(start_paused = true)]
async fn a_catalog_read_without_a_known_leader_passes_a_silent_peer() {
	for request in Request::CATALOG {
		for (names, read) in [(Some(3), 3), (Some(1), 2)] {
			let fixture = start(Setup {
				leader: None,
				bootstrap_peers: vec![1, 2, 3],
				..Setup::silent_first(names)
			});
			fixture.read(request).await.unwrap();
			assert_eq!(fixture.elapsed(), 1_000, "{request:?}");
			assert_eq!(fixture.nodes(Got::Status), [1, 2], "{request:?}");
			assert_eq!(fixture.nodes(Got::Read), [read], "{request:?}");
		}
		// No node is silent and none names a leader: the error is the one from before.
		let fixture = start(Setup {
			leader: None,
			..Setup::default()
		});
		let error = fixture.read(request).await.unwrap_err();
		assert_eq!(error.kind(), ErrorKind::NotConnected, "{request:?}");
		assert!(
			error
				.to_string()
				.ends_with("requires a known Control Ring leader"),
			"{request:?}: {error}"
		);
		assert!(fixture.nodes(Got::Read).is_empty(), "{request:?}");
	}
}

/// D5: the refresh after an ordinary redirect passes a silent node after 1 s, and the hint to
/// it is not followed.
#[tokio::test(start_paused = true)]
async fn a_redirect_to_a_silent_node_is_bounded_and_not_followed() {
	for request in Request::ALL {
		let fixture = start(Setup {
			leader: Some(2),
			reads: vec![(2, vec![Read::Redirect(1)]), (1, vec![Read::Silence])],
			..Setup::silent_first(Some(1))
		});
		// `silent_first` set its own reads above; this is the script that counts.
		fixture.read(request).await.unwrap();
		assert!(
			near(fixture.elapsed(), 1_000),
			"{request:?} {}",
			fixture.elapsed()
		);
		let reads = fixture.nodes(Got::Read);
		assert!(!reads.contains(&1), "{request:?}: {reads:?}");
		assert_eq!(reads[0], 2, "{request:?}");
	}
}

/// D5: neither a hint nor a snapshot leads back to a node that the call has left, and the
/// client does not remember such a hint.
#[tokio::test(start_paused = true)]
async fn a_hint_back_to_a_silent_node_is_not_followed() {
	for request in Request::ALL {
		let mut setup = Setup::silent_first(Some(2));
		setup.reads.push((2, vec![Read::Redirect(1)]));
		setup.statuses[1].1 = vec![Status::Names(Some(2)), Status::Names(None)];
		setup.statuses[2].1 = vec![Status::Names(None)];
		let fixture = start(setup);
		fixture.read(request).await.unwrap();
		let reads = fixture.nodes(Got::Read);
		assert_eq!(reads[..2], [1, 2], "{request:?}");
		assert!(reads.len() == 3 && reads[2] != 1, "{request:?}: {reads:?}");
		assert_eq!(fixture.client.leader(), None, "{request:?}");
	}
}

/// D2, D3: with every node silent the first attempt goes on, and the search is repeated, so a
/// node that is back later is found. A read without a deadline has no other way out.
#[tokio::test(start_paused = true)]
async fn all_nodes_silent_keeps_the_attempt_until_one_is_back() {
	for request in Request::ALL {
		let fixture = start(Setup {
			statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
			..Setup::silent_first(None)
		});
		let read = fixture.read(request);
		tokio::pin!(read);
		assert!(tokio::time::timeout(ms(60_000), &mut read).await.is_err());
		assert_eq!(fixture.nodes(Got::Read), [1], "{request:?}");
		fixture
			.script
			.statuses
			.lock()
			.unwrap()
			.insert(3, [Status::Names(Some(3))].into());
		// At most one probe round (5 s + 1 s) and the refresh past node 2 (1 s) from here.
		tokio::time::timeout(ms(9_000), &mut read)
			.await
			.expect("the node that is back is found")
			.unwrap();
		assert_eq!(fixture.nodes(Got::Read), [1, 3], "{request:?}");
	}
}

/// The caller's deadline ends a table read whose nodes are all silent, or that is shorter than
/// the probe.
#[test]
fn the_callers_deadline_ends_a_read_that_found_no_other_node() {
	for (deadline, statuses) in [(20_000, 9), (1_500, 1), (700, 0)] {
		paused(async {
			let fixture = start(Setup {
				statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
				..Setup::silent_first(None)
			});
			let error = fixture
				.read_within(Request::Table, deadline)
				.await
				.unwrap_err();
			assert!(deadline_exceeded(&error), "{error}");
			assert!(near(fixture.elapsed(), deadline), "{}", fixture.elapsed());
			assert_eq!(fixture.nodes(Got::Read), [1]);
			assert_eq!(fixture.nodes(Got::Status).len(), statuses, "{deadline}");
			fixture.expect_nothing_more().await;
		});
	}
}

/// A caller that runs again only after its deadline starts nothing further, at any step.
#[test]
fn a_caller_that_is_late_for_its_deadline_starts_no_request() {
	// Held before the first probe, during it, and during the refresh.
	for (held_at, received) in [(0, 1), (1_200, 2), (2_200, 3)] {
		paused(async {
			let mut setup = Setup::silent_first(Some(2));
			setup.statuses = [1, 2, 3].map(|id| (id, vec![Status::Silence])).into();
			let fixture = start(setup);
			let read = fixture.read_within(Request::Table, 10_000);
			tokio::pin!(read);
			assert!(tokio::time::timeout(ms(held_at), &mut read).await.is_err());
			tokio::time::sleep(ms(1)).await;
			let before = fixture.seen().len();
			assert_eq!(before, received);
			tokio::time::sleep(ms(30_000)).await;
			assert!(deadline_exceeded(&read.await.unwrap_err()));
			fixture.expect_nothing_more().await;
			assert_eq!(fixture.seen().len(), before, "held at {held_at}");
		});
	}
}

/// Nothing is left running when the caller gives up, whatever the call was doing.
#[tokio::test(start_paused = true)]
async fn nothing_runs_after_the_caller_gives_up() {
	for request in Request::ALL {
		for given_up_at in [500, 1_500, 2_500, 4_500] {
			let fixture = start(Setup {
				statuses: [1, 2, 3].map(|id| (id, vec![Status::Silence])).into(),
				..Setup::silent_first(None)
			});
			let read = tokio::time::timeout(ms(given_up_at), fixture.read(request)).await;
			assert!(read.is_err(), "{request:?}");
			fixture.expect_nothing_more().await;
		}
	}
}

/// Silence on the last attempt is waited out: no probe and no search, only the deadline.
#[test]
fn the_last_attempt_is_not_left() {
	for cancels in [Some(TableQueryCancelStatus::ACCEPTED), None] {
		paused(async {
			let mut setup = Setup::silent_first(Some(2));
			setup.reads = [1, 2, 3].map(|id| (id, vec![Read::Silence])).into();
			setup.statuses = vec![
				(1, vec![Status::Silence]),
				(2, vec![Status::Names(Some(2)), Status::Silence]),
				(3, vec![Status::Names(Some(3)), Status::Silence]),
			];
			setup.cancels = cancels;
			let fixture = start(setup);
			let error = fixture
				.read_within(Request::Table, 30_000)
				.await
				.unwrap_err();
			assert!(deadline_exceeded(&error), "{error}");
			assert_eq!(fixture.nodes(Got::Read), [1, 2, 3]);
			assert_eq!(fixture.nodes(Got::Status), [1, 2, 2, 3]);
			let left: Vec<u32> = fixture.cancels().iter().map(|(node, _)| *node).collect();
			assert_eq!(left, [1, 2], "two abandoned attempts, two cancels");
			fixture.expect_nothing_more().await;
		});
	}
}

/// D6: an answer stays an answer. Nobody else is asked after a refusal, a malformed frame or a
/// permission error.
#[tokio::test(start_paused = true)]
async fn a_refusal_or_a_malformed_frame_ends_the_call_as_before() {
	for request in Request::ALL {
		for (read, kind) in [
			(Read::Malformed, ErrorKind::InvalidData),
			(Read::Refuse, ErrorKind::PermissionDenied),
		] {
			let fixture = start(Setup {
				reads: vec![(1, vec![read])],
				..Setup::default()
			});
			let answer = fixture.read(request).await;
			let kind = match (request, read) {
				// A counter's status is its result, and a cancelled query has its own kind.
				(Request::Counter, Read::Refuse) => None,
				(Request::Table, Read::Refuse) => Some(ErrorKind::Interrupted),
				_ => Some(kind),
			};
			assert_eq!(answer.err().map(|error| error.kind()), kind, "{request:?}");
			assert_eq!(fixture.nodes(Got::Read), [1], "{request:?} {read:?}");
			assert!(
				fixture.nodes(Got::Status).is_empty(),
				"{request:?} {read:?}"
			);
		}
	}
	for kind in [
		ErrorKind::InvalidData,
		ErrorKind::InvalidInput,
		ErrorKind::PermissionDenied,
	] {
		let error = AttemptError::of_exchange(Error::new(kind, "scripted"));
		assert!(matches!(error, AttemptError::Final(_)), "{kind:?}");
	}
}

/// D4: a table or counter read goes only to replicas of its range, a catalog read only to Control
/// peers. A hint leads nowhere else, after a silent node or without one, and a catalog read does
/// not keep such a hint for the next call. Nor does a snapshot lead a table or counter read to a
/// leader without the range.
#[tokio::test(start_paused = true)]
async fn only_eligible_nodes_are_asked() {
	let data = NodeRoleSet::empty().with(NodeRole::Data);
	let control = NodeRoleSet::empty().with(NodeRole::Control);
	for request in Request::ALL {
		let reads_data = Request::DATA.contains(&request);
		let wrong = if reads_data { 2 } else { 3 };
		for first_is_silent in [true, false] {
			for (named, hint) in [(None, 0), (None, wrong), (Some(4), wrong), (Some(2), 0)] {
				if named == Some(2) && !reads_data {
					continue;
				}
				let first = if first_is_silent {
					(Read::Silence, Status::Silence)
				} else {
					(Read::Redirect(hint), Status::Names(named))
				};
				let fixture = start(Setup {
					members: vec![(1, both()), (2, control), (3, data), (4, both())],
					statuses: vec![
						(1, vec![first.1]),
						(2, vec![Status::Names(named)]),
						(3, vec![Status::Names(named)]),
						(4, vec![Status::Names(named)]),
					],
					reads: vec![
						(1, vec![first.0; 3]),
						(2, vec![Read::Redirect(hint); 3]),
						(3, vec![Read::Redirect(hint); 3]),
						(4, vec![Read::Redirect(hint); 3]),
					],
					..Setup::default()
				});
				let _ = fixture.read(request).await;
				let reads = fixture.nodes(Got::Read);
				let case = format!("{request:?}, {first_is_silent}, {named:?}, {hint}: {reads:?}");
				assert!(reads.len() > 1 || !first_is_silent, "{case}");
				assert!(!reads.contains(&wrong), "{case}");
				if reads_data {
					let replicas = replicas(&fixture, request);
					assert!(reads.iter().all(|node| replicas.contains(node)), "{case}");
				} else {
					assert_ne!(fixture.client.leader(), Some(node(wrong)), "{case}");
				}
			}
		}
	}
}

/// D2: a snapshot whose leader is the silent node itself is no replacement. With no other
/// Control peer the attempt is kept, and its answer still counts.
#[tokio::test(start_paused = true)]
async fn a_catalog_read_is_not_left_for_its_own_silent_leader() {
	let data = NodeRoleSet::empty().with(NodeRole::Data);
	for request in Request::CATALOG {
		let fixture = start(Setup {
			members: vec![(1, both()), (2, data)],
			statuses: vec![
				(1, vec![Status::Silence]),
				(2, vec![Status::Names(Some(1))]),
			],
			reads: vec![(1, vec![Read::AnswerAfter(ms(10_000))])],
			..Setup::default()
		});
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.elapsed(), 10_000, "{request:?}");
		assert_eq!(fixture.nodes(Got::Read), [1], "{request:?}");
	}
}

/// D2: node 1 sends the read on to 2, which the refresh finds silent, and nobody knows another
/// leader. The read goes to 3, which it has not asked, and not back to 1.
#[tokio::test(start_paused = true)]
async fn a_catalog_read_tries_a_peer_it_has_not_asked() {
	for request in Request::CATALOG {
		let fixture = start(Setup {
			members: vec![(1, both()), (2, both()), (3, both())],
			leader: Some(1),
			statuses: vec![
				(1, vec![Status::Names(Some(2))]),
				(2, vec![Status::Silence]),
				(3, vec![Status::Names(Some(2))]),
			],
			reads: vec![(1, vec![Read::Redirect(2)])],
			..Setup::default()
		});
		fixture.read(request).await.unwrap();
		assert_eq!(fixture.nodes(Got::Read), [1, 3], "{request:?}");
	}
}

/// D4: an epoch advance can take the Control role from a node that goes on leading the Control
/// Ring. STATUS then names a leader without that role, and catalog reads still go there: at once,
/// in place of a silent node, and after a redirect.
#[tokio::test(start_paused = true)]
async fn the_leader_that_the_control_ring_names_is_asked_whatever_its_roles() {
	let data = NodeRoleSet::empty().with(NodeRole::Data);
	for request in Request::CATALOG {
		for (leader, first, status, asked) in [
			(2, ANSWER, Status::Names(Some(2)), vec![2]),
			(1, Read::Silence, Status::Silence, vec![1, 2]),
			(1, Read::Redirect(2), Status::Names(Some(2)), vec![1, 2]),
			(1, Read::Redirect(0), Status::Names(Some(2)), vec![1, 2]),
		] {
			let fixture = start(Setup {
				members: vec![(1, both()), (2, data), (3, both())],
				leader: Some(leader),
				statuses: vec![
					(1, vec![status]),
					(2, vec![Status::Names(Some(2))]),
					(3, vec![Status::Names(Some(2))]),
				],
				reads: vec![(1, vec![first])],
				..Setup::default()
			});
			fixture.read(request).await.unwrap();
			assert_eq!(fixture.nodes(Got::Read), asked, "{request:?}, {first:?}");
			assert_eq!(
				fixture.client.leader(),
				Some(node(2)),
				"{request:?}, {first:?}"
			);
		}
	}
}

/// D4: of five Data nodes three hold the range. A hint to one of the other two is not followed.
#[tokio::test(start_paused = true)]
async fn a_hint_outside_the_range_is_not_followed() {
	for request in Request::DATA {
		for first_is_silent in [true, false] {
			let members: Vec<_> = (1..=5).map(|id| (id, both())).collect();
			let setup = |leader, reads, statuses| Setup {
				members: members.clone(),
				leader: Some(leader),
				reads,
				statuses,
				..Setup::default()
			};
			let held = replicas(&start(setup(1, vec![], vec![])), request);
			assert_eq!(held.len(), 3);
			let outside = (1..=5).find(|id| !held.contains(id)).unwrap();
			let silent = first_is_silent.then_some(held[0]);
			let fixture = start(setup(
				held[0],
				(1..=5)
					.map(|id| {
						let read = if silent == Some(id) {
							Read::Silence
						} else {
							Read::Redirect(outside)
						};
						(id, vec![read; 3])
					})
					.collect(),
				silent
					.map(|id| (id, vec![Status::Silence]))
					.into_iter()
					.collect(),
			));
			let _ = fixture.read(request).await;
			let reads = fixture.nodes(Got::Read);
			assert_eq!(reads.len(), 3, "{request:?}: {reads:?}");
			assert!(
				reads.iter().all(|node| held.contains(node)),
				"{request:?}: {reads:?} of {held:?}"
			);
		}
	}
}

/// D4: the replica that is asked in place of a silent leader answers with the committed value
/// that it has. The caller gets it as it is, behind the leader's or not.
#[tokio::test(start_paused = true)]
async fn a_counter_read_takes_the_other_replicas_own_value() {
	let fixture = start(Setup::silent_first(Some(3)));
	let mut meta: CounterReadRequestMeta = bytemuck::Zeroable::zeroed();
	meta.expected_epoch = 1;
	let read = fixture.client.counter_read(CounterReadRequest { meta });
	let answer = read.await.unwrap();
	let (status, value) = (answer.response.status, answer.response.value);
	assert_eq!((status, value), (ReadStatus::OK, 3));
	assert_eq!(fixture.nodes(Got::Read), [1, 3]);
}

/// D7: each attempt has its own fresh request ID and one guard, and the guard of an attempt that
/// is left is gone before the next one is registered.
#[tokio::test(start_paused = true)]
async fn each_attempt_has_a_fresh_request_id_and_its_own_guard() {
	struct Guard(Arc<AtomicUsize>);
	impl Drop for Guard {
		fn drop(&mut self) {
			self.0.fetch_sub(1, Ordering::SeqCst);
		}
	}
	let mut setup = Setup::silent_first(Some(2));
	setup.reads.push((2, vec![Read::Redirect(3)]));
	let fixture = start(setup);
	let live = Arc::new(AtomicUsize::new(0));
	let mut attempts: Vec<TableQueryAttempt> = Vec::new();
	let result = fixture
		.client
		.table_query_with_attempt_hook(table_request(0), |attempt| {
			assert_eq!(
				live.fetch_add(1, Ordering::SeqCst),
				0,
				"one guard at a time"
			);
			attempts.push(attempt);
			Ok(Box::new(Guard(live.clone())) as TableQueryAttemptGuard)
		})
		.await
		.unwrap();
	assert_eq!(live.load(Ordering::SeqCst), 1, "the answer holds its guard");
	drop(result);
	assert_eq!(live.load(Ordering::SeqCst), 0);
	let targets: Vec<u32> = attempts.iter().map(|attempt| attempt.target.id).collect();
	assert_eq!(targets, [1, 2, 3]);
	for (index, attempt) in attempts.iter().enumerate() {
		assert!(
			attempts[..index]
				.iter()
				.all(|earlier| earlier.request_id != attempt.request_id)
		);
	}
	// D8: the abandoned ID alone is cancelled, at the node that had it.
	assert_eq!(fixture.cancels(), [(1, attempts[0].request_id)]);
}

/// D8: one cancel for an abandoned table query, beside the replacement: one that hangs delays
/// neither the answer nor the end of the call, and it ends with the call or after 1 s.
#[tokio::test(start_paused = true)]
async fn an_abandoned_table_query_is_cancelled_once_beside_the_replacement() {
	for cancels in [Some(TableQueryCancelStatus::ACCEPTED), None] {
		for answer_after in [300, 4_000] {
			let mut setup = Setup::silent_first(Some(2));
			setup
				.reads
				.push((2, vec![Read::AnswerAfter(ms(answer_after))]));
			setup.cancels = cancels;
			let fixture = start(setup);
			fixture.read(Request::Table).await.unwrap();
			assert_eq!(fixture.elapsed(), 2_000 + answer_after);
			assert_eq!(fixture.cancels().len(), 1);
			assert_eq!(fixture.cancels()[0].0, 1);
			fixture.expect_nothing_more().await;
		}
	}
	for request in Request::ALL {
		if request != Request::Table {
			let fixture = start(Setup::silent_first(Some(2)));
			fixture.read(request).await.unwrap();
			assert!(fixture.cancels().is_empty(), "{request:?}");
		}
	}
}

/// D8: a caller may cancel an attempt at the very moment at which the call leaves it: Toron takes
/// its list of registered attempts first and sends then. The node gets the same ID twice and
/// never the winner's, and the winner answers in its time whatever the node says to either.
#[tokio::test(start_paused = true)]
async fn a_callers_cancel_beside_the_calls_own_leaves_the_winner_alone() {
	for cancels in [
		Some(TableQueryCancelStatus::ACCEPTED),
		Some(TableQueryCancelStatus::TERMINAL),
		None,
	] {
		let mut setup = Setup::silent_first(Some(2));
		setup.reads.push((2, vec![Read::AnswerAfter(ms(300))]));
		setup.cancels = cancels;
		let fixture = start(setup);
		let attempts = Mutex::new(Vec::<TableQueryAttempt>::new());
		let read = async {
			let answer = fixture
				.client
				.table_query_with_attempt_hook(table_request(0), |attempt| {
					attempts.lock().unwrap().push(attempt);
					Ok(Box::new(()) as TableQueryAttemptGuard)
				})
				.await;
			(answer.map(|_| ()), fixture.elapsed())
		};
		let caller = async {
			tokio::time::sleep(ms(1_999)).await;
			let (target, tenant, id) = {
				let registered = attempts.lock().unwrap();
				let first = &registered[0];
				(first.target, first.tenant_id, first.request_id)
			};
			tokio::time::sleep(ms(1)).await;
			let cancel = fixture
				.client
				.cancel_table_query_attempt(target, tenant, id);
			let _ = tokio::time::timeout(ms(1_000), cancel).await;
			id
		};
		let ((answer, answered_at), cancelled) = tokio::join!(read, caller);
		answer.unwrap();
		assert_eq!(answered_at, 2_300, "{cancels:?}");
		assert_eq!(attempts.lock().unwrap().len(), 2);
		assert_eq!(
			fixture.cancels(),
			[(1, cancelled), (1, cancelled)],
			"{cancels:?}"
		);
		fixture.expect_nothing_more().await;
	}
}

/// D7: after the first frame nothing is asked again, whatever becomes of the stream.
#[tokio::test(start_paused = true)]
async fn a_stream_that_was_handed_out_is_not_retried() {
	let fixture = start(Setup {
		reads: vec![(1, vec![Read::FirstFrameOnly])],
		..Setup::default()
	});
	let mut result = fixture.client.table_query(table_request(0)).await.unwrap();
	let _ = result.next_batch().await;
	assert_eq!(fixture.nodes(Got::Read), [1]);
	assert!(fixture.nodes(Got::Status).is_empty());
	fixture.expect_nothing_more().await;
}

/// Calls of one client share the probe of a node, and when the call that sent it gives up the
/// others still get an answer.
#[tokio::test(start_paused = true)]
async fn quiet_calls_share_one_probe_of_a_node() {
	let fixture = start(Setup {
		reads: vec![(1, vec![Read::AnswerAfter(ms(5_500)); 20])],
		..Setup::default()
	});
	let mut calls = tokio::task::JoinSet::new();
	for _ in 0..20 {
		let client = fixture.client.clone();
		calls.spawn(async move { client.table_query(table_request(0)).await.map(|_| ()) });
	}
	while let Some(call) = calls.join_next().await {
		call.unwrap().unwrap();
	}
	assert_eq!(
		fixture.nodes(Got::Status),
		[1],
		"20 quiet calls, one STATUS"
	);

	let fixture = start(Setup::silent_first(Some(2)));
	let first = fixture.read(Request::Table);
	// The second call starts a little later, so it waits for the probe of the first.
	let second = async {
		tokio::time::sleep(ms(100)).await;
		fixture.read(Request::Counter).await
	};
	let (first, second) = tokio::join!(tokio::time::timeout(ms(1_500), first), second);
	assert!(first.is_err(), "the caller that sent the probe gave up");
	second.unwrap();
	assert_eq!(fixture.elapsed(), 2_500, "the other sent its own at 1.5 s");
	assert_eq!(fixture.nodes(Got::Status)[..2], [1, 1]);
}

/// A custom source can use the default fetch_from_candidates_within, which does not check
/// the deadline itself. Do not even poll it if the probe resumes after the deadline.
#[test]
fn a_late_probe_starts_no_custom_refresh() {
	struct UnexpectedRefresh;
	#[async_trait::async_trait]
	impl TopologySource for UnexpectedRefresh {
		async fn fetch(&self) -> std::io::Result<ClusterStatusWire> {
			panic!("polled a custom topology source past the caller's deadline")
		}
	}

	paused(async {
		let mut setup = Setup::silent_first(Some(2));
		setup.statuses = [1, 2, 3].map(|id| (id, vec![Status::Silence])).into();
		setup.source = Some(Arc::new(UnexpectedRefresh));
		let fixture = start(setup);
		let read = fixture.read_within(Request::Table, 10_000);
		tokio::pin!(read);
		assert!(tokio::time::timeout(ms(1_200), &mut read).await.is_err());
		tokio::time::sleep(ms(1)).await;
		assert_eq!(fixture.seen().len(), 2);
		assert_eq!(fixture.nodes(Got::Status), [1]);
		tokio::time::sleep(ms(30_000)).await;
		assert!(deadline_exceeded(&read.await.unwrap_err()));
		fixture.expect_nothing_more().await;
		assert_eq!(fixture.seen().len(), 2);
	});
}

#[tokio::test(start_paused = true)]
async fn fenced_table_query_never_reacquires_or_drops_the_fence_on_a_move_or_redirect() {
	let mut setup = Setup::silent_first(Some(2));
	setup.reads.push((2, vec![Read::Redirect(3)]));
	let fixture = start(setup);
	let request = table_request(0);
	let fence = crate::client::UpdateFence::for_query_test(&request.meta, [8; 16], 431);
	let mut bad = request.clone();
	bad.meta.as_of_hlc.physical_ms = 9;
	let rejected = fixture.client.fenced_table_query(bad, fence).await;
	assert!(matches!(rejected, Err(e) if e.kind() == ErrorKind::InvalidInput));
	assert!(fixture.nodes(Got::Read).is_empty());
	let mut ids = Vec::new();
	let result = fixture
		.client
		.fenced_table_query_with_attempt_hook(request, fence, |attempt| {
			assert!(!ids.contains(&attempt.request_id));
			ids.push(attempt.request_id);
			Ok(Box::new(()) as TableQueryAttemptGuard)
		})
		.await
		.unwrap();
	drop(result);
	assert_eq!(ids.len(), 3);
	assert_eq!(fixture.nodes(Got::Read), [1, 2, 3]);
	assert_eq!(fixture.nodes(Got::Fenced(fence)), [1, 2, 3]);
}
