//! HRFT dispatch server, transport-agnostic above the listener.
//!
//! The supported day-one transport is QUIC. Data Ring, Control
//! Ring, and Raft internal RPCs are multiplexed on message-type
//! discriminants inside the frame header rather than separated by
//! port. The accept loop in [`serve`] is the QUIC-specific piece
//! in this file; every other function operates on the
//! [`TransportConnection`] / [`TransportStream`] seam kept by
//! ADR 011 so compatibility paths or future transports can be
//! added without rewriting the dispatch layer.
//!
//! ## Request lifecycle
//!
//! 1. [`serve`] loops on `endpoint.accept()`. Each accepted
//!    `quinn::Incoming` is handed to [`tokio::spawn`] and the loop
//!    returns to `accept()` immediately.
//! 2. [`serve_quic_connection`] awaits the QUIC handshake, wraps
//!    the resulting `quinn::Connection` in a
//!    [`QuicTransportConnection`], and hands it to
//!    [`handle_connection`] as `Arc<dyn TransportConnection>`.
//! 3. [`handle_connection`] drains `accept_bi()` calls. Most bidi
//!    streams are one logical RPC: client sends one [`HrftFrame`],
//!    server replies with zero or one frame. Bulk client-streaming
//!    RPCs override this via [`HrftService::handle_stream`] and
//!    exchange multiple frames on the same stream.
//! 4. Unary streams are parsed with [`read_frame`] and routed
//!    through [`HrftService::handle_frame`]. If the service
//!    returns a response frame, [`write_frame`] sends it, then
//!    the stream's `finish` cleanly signals end-of-response.
//!
//! ## Why one frame per stream by default
//!
//! QUIC bidi streams are cheap; a new stream per RPC gives free
//! per-request isolation (one slow handler does not block others)
//! and avoids needing an application-level correlation id. Bulk
//! streams that carry many frames (for example
//! `BULK_WRITE_REQ`) opt into a dedicated handler without forcing
//! the rest of the protocol off the simpler unary path.
//!
//! ## Per-stream peer identity
//!
//! The server extracts the real peer id from the validated client
//! certificate's canonical DNS SAN before constructing the
//! `QuicTransportConnection`. Peer-aware routing can therefore rely
//! on [`TransportConnection::remote_id`] without a second trust
//! lookup.
//!
//! ## What is not here yet
//!
//! * Unidirectional stream handling (needed for
//!   [`crate::schema::MsgType::STREAM_FIN_EVT`] push).
//! * 0-RTT or datagram paths.
//! * Backpressure / per-tenant quotas.

use crate::consensus::raft_storage::RevocationSnapshot;
use crate::metrics::global as metrics;
use crate::network::core::{
	HrftFrame, read_frame, read_frame_from_header, read_frame_header, write_frame,
};
use crate::network::pool::BufPool;
use crate::network::quic_transport::QuicTransportConnection;
use crate::network::tcp_tls_transport::InboundTcpTlsConnection;
use crate::network::tls::{ActorIdentity, ActorPermission, ActorTrustRoots, authorize_actor};
use crate::network::tls::{
	verified_peer_actor_identity_from_chain_with_trust_roots_and_revocations,
	verified_peer_actor_identity_with_trust_roots_and_revocations,
	verified_transport_peer_from_chain_with_revocations, verified_transport_peer_with_revocations,
};
use crate::network::transport::{TransportConnection, TransportStream};
use crate::schema::{FrameHeader, NodeId};
use async_trait::async_trait;
use quinn::Endpoint;
use std::collections::HashMap;
use std::io::{Error, ErrorKind};
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio_rustls::TlsAcceptor;

// ============================================================
//  LIFECYCLE
// ============================================================

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestContext {
	pub remote: Option<NodeId>,
	pub actor: ActorIdentity,
}

impl RequestContext {
	/// Return the authenticated node identity for node-only ingress.
	///
	/// A SAN alone is not enough: the actor must also carry the `DataNode`
	/// role, and both independently-derived identities must agree.
	pub fn require_authenticated_node(&self, operation: &str) -> std::io::Result<NodeId> {
		authorize_actor(&self.actor, ActorPermission::InterNodeTransport).map_err(|error| {
			Error::new(
				ErrorKind::PermissionDenied,
				format!("{operation} requires an authenticated data node: {error}"),
			)
		})?;
		let remote = self.remote.ok_or_else(|| {
			Error::new(
				ErrorKind::PermissionDenied,
				format!("{operation} requires an authenticated node identity"),
			)
		})?;
		if self.actor.node_id != Some(remote) {
			return Err(Error::new(
				ErrorKind::PermissionDenied,
				format!("{operation} node identity disagrees with the authenticated actor"),
			));
		}
		Ok(remote)
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct LifecycleState {
	draining: bool,
	/// DC-416: requests that have not arrived whole are not waited for any more.
	unread_ended: bool,
	in_flight: usize,
}

struct LifecycleInner {
	/// ADR 0160: the only copy. It is changed in place, so a waiter never sees an older state
	/// after a newer one.
	state: watch::Sender<LifecycleState>,
	/// ADR 0160: the connections and streams in flight, so that a stop can name what is left.
	open: Mutex<std::collections::BTreeMap<u64, Arc<OpenWork>>>,
	next_open: std::sync::atomic::AtomicU64,
}

/// One connection or stream in flight.
struct OpenWork {
	since: std::time::Instant,
	/// The peer: its node if it has one, else its address.
	peer: String,
	/// A stream's message type once its header was read; 0 before that and for a connection.
	msg_type: std::sync::atomic::AtomicU8,
	lifecycle: watch::Receiver<LifecycleState>,
}

tokio::task_local! {
	static STREAM_WORK: Arc<OpenWork>;
}

/// The header of the stream that this task serves was read.
pub(crate) fn note_stream_msg_type(msg_type: u8) {
	let _ = STREAM_WORK.try_with(|work| {
		work.msg_type
			.store(msg_type, std::sync::atomic::Ordering::Relaxed);
	});
}

/// DC-415: how long a request may stay without a further byte once the node has begun to drain.
pub(crate) const SILENCE_IN_A_DRAIN: std::time::Duration = std::time::Duration::from_secs(1);

/// The stream of a request that is being read, with the time of its last byte.
struct Arriving<'a> {
	stream: &'a mut dyn TransportStream,
	last_byte: &'a Mutex<tokio::time::Instant>,
}

impl AsyncRead for Arriving<'_> {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		let before = buf.filled().len();
		let polled = Pin::new(&mut *self.stream).poll_read(cx, buf);
		if buf.filled().len() > before {
			*lock_last(self.last_byte) = tokio::time::Instant::now();
		}
		polled
	}
}

fn lock_last(
	last_byte: &Mutex<tokio::time::Instant>,
) -> std::sync::MutexGuard<'_, tokio::time::Instant> {
	last_byte
		.lock()
		.unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The header of a request, under [`while_it_arrives`]'s bound.
pub(crate) async fn read_request_header(
	stream: &mut dyn TransportStream,
) -> std::io::Result<FrameHeader> {
	let last_byte = Mutex::new(tokio::time::Instant::now());
	let mut arriving = Arriving {
		stream,
		last_byte: &last_byte,
	};
	while_it_arrives(read_frame_header(&mut arriving), &last_byte).await
}

/// The rest of a request whose header has been read, under the same bound.
pub(crate) async fn read_request_frame(
	stream: &mut dyn TransportStream,
	pool: &Arc<BufPool>,
	header: FrameHeader,
) -> std::io::Result<HrftFrame> {
	let last_byte = Mutex::new(tokio::time::Instant::now());
	let mut arriving = Arriving {
		stream,
		last_byte: &last_byte,
	};
	while_it_arrives(
		read_frame_from_header(&mut arriving, pool, header),
		&last_byte,
	)
	.await
}

/// A whole request, or the next one of its stream, under the same bound.
pub(crate) async fn read_whole_request(
	stream: &mut dyn TransportStream,
	pool: &Arc<BufPool>,
) -> std::io::Result<HrftFrame> {
	let last_byte = Mutex::new(tokio::time::Instant::now());
	let mut arriving = Arriving {
		stream,
		last_byte: &last_byte,
	};
	while_it_arrives(read_frame(&mut arriving, pool), &last_byte).await
}

/// Reads a part of the request of the stream that this task serves. A peer can go silent in the
/// middle of it, and the connection would say so only after minutes. So once the drain has
/// begun, the part is given up [`SILENCE_IN_A_DRAIN`] after its last byte, and in any case when
/// [`ServerLifecycle::end_unread_requests`] is called (DC-416). Nothing of it has begun.
async fn while_it_arrives<T>(
	part: impl Future<Output = std::io::Result<T>>,
	last_byte: &Mutex<tokio::time::Instant>,
) -> std::io::Result<T> {
	let Ok(mut lifecycle) = STREAM_WORK.try_with(|work| work.lifecycle.clone()) else {
		return part.await;
	};
	let mut unread = lifecycle.clone();
	let silent = async {
		drain_begun(&mut lifecycle).await;
		let begun = tokio::time::Instant::now();
		loop {
			let until = (*lock_last(last_byte)).max(begun) + SILENCE_IN_A_DRAIN;
			if tokio::time::Instant::now() >= until {
				break;
			}
			tokio::time::sleep_until(until).await;
		}
	};
	let gave_up = |why| Err(Error::new(ErrorKind::ConnectionAborted, why));
	tokio::select! {
		// First, so that a stream whose next request is always there already ends too.
		biased;
		() = unread_ended(&mut unread) => {
			gave_up("the server is draining and the request did not arrive in time")
		}
		done = part => done,
		() = silent => {
			gave_up("the server is draining and nothing more of the request arrived")
		}
	}
}

/// Returns once the drain has begun. An error would say that the lifecycle is gone, and the
/// server with it.
async fn drain_begun(lifecycle: &mut watch::Receiver<LifecycleState>) {
	let _ = lifecycle.wait_for(|state| state.draining).await;
}

/// As [`drain_begun`], for [`ServerLifecycle::end_unread_requests`].
async fn unread_ended(lifecycle: &mut watch::Receiver<LifecycleState>) {
	let _ = lifecycle.wait_for(|state| state.unread_ended).await;
}

/// DC-415: a peer can go silent in the middle of its handshake. A connection that is made after
/// the drain began is not served, so nothing is lost when its handshake ends with it.
async fn handshake_until_drained<T>(
	handshake: impl Future<Output = std::io::Result<T>>,
	lifecycle: &ServerLifecycle,
) -> std::io::Result<T> {
	tokio::select! {
		biased;
		done = handshake => done,
		() = async { drain_begun(&mut lifecycle.subscribe()).await } => Err(Error::new(
			ErrorKind::ConnectionAborted,
			"the server is draining and the handshake was not complete",
		)),
	}
}

/// Shared request-lifecycle gate for a published HRFT surface.
///
/// `begin_drain()` flips the surface into a "no new work" mode.
/// Existing requests keep running until their guards drop; callers
/// awaiting [`wait_for_quiescence`](Self::wait_for_quiescence)
/// observe completion only after every in-flight guard has drained.
#[derive(Clone)]
pub struct ServerLifecycle {
	inner: Arc<LifecycleInner>,
}

impl Default for ServerLifecycle {
	fn default() -> Self {
		Self::new()
	}
}

impl ServerLifecycle {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(LifecycleInner {
				state: watch::Sender::new(LifecycleState::default()),
				open: Mutex::default(),
				next_open: std::sync::atomic::AtomicU64::new(0),
			}),
		}
	}

	pub fn begin_drain(&self) {
		self.inner.state.send_modify(|state| state.draining = true);
	}

	/// DC-416: gives up every request that is still arriving, in a drain that has lasted long
	/// enough. Those that were read go on.
	pub(crate) fn end_unread_requests(&self) {
		self.inner
			.state
			.send_modify(|state| state.unread_ended = true);
	}

	pub fn is_draining(&self) -> bool {
		self.snapshot().draining
	}

	pub fn in_flight(&self) -> usize {
		self.snapshot().in_flight
	}

	fn subscribe(&self) -> watch::Receiver<LifecycleState> {
		self.inner.state.subscribe()
	}

	pub async fn wait_for_quiescence(&self) {
		let mut rx = self.subscribe();
		loop {
			let state = *rx.borrow();
			if state.in_flight == 0 {
				return;
			}
			if rx.changed().await.is_err() {
				return;
			}
		}
	}

	/// Test-only: counts work whatever the state.
	#[cfg(test)]
	pub(crate) fn track_work(&self) -> LifecycleGuard {
		self.inner.state.send_modify(|state| state.in_flight += 1);
		LifecycleGuard {
			lifecycle: self.clone(),
		}
	}

	/// Counts new work, or refuses it once the drain has begun. So from then on the count only
	/// falls, and quiescence is final.
	fn try_track_work(&self) -> Option<LifecycleGuard> {
		let admitted = self.inner.state.send_if_modified(|state| {
			state.in_flight += usize::from(!state.draining);
			!state.draining
		});
		admitted.then(|| LifecycleGuard {
			lifecycle: self.clone(),
		})
	}

	/// [`try_track_work`](Self::try_track_work) for a connection or a stream of `peer`, which
	/// [`open_work`](Self::open_work) names while it is in flight.
	fn try_track_open(&self, peer: String) -> Option<OpenWorkGuard> {
		let tracked = self.try_track_work()?;
		let work = Arc::new(OpenWork {
			since: std::time::Instant::now(),
			peer,
			msg_type: std::sync::atomic::AtomicU8::new(0),
			lifecycle: self.subscribe(),
		});
		let id = self
			.inner
			.next_open
			.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
		self.lock_open().insert(id, work.clone());
		Some(OpenWorkGuard { id, work, tracked })
	}

	fn lock_open(
		&self,
	) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<u64, Arc<OpenWork>>> {
		self.inner
			.open
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
	}

	/// The connections and streams in flight, oldest first: message type, peer and age.
	pub(crate) fn open_work(&self) -> Vec<String> {
		self.lock_open()
			.values()
			.map(|work| {
				let age = work.since.elapsed();
				match work.msg_type.load(std::sync::atomic::Ordering::Relaxed) {
					0 => format!("no request read, {}, {age:.1?}", work.peer),
					kind => format!("msg_type 0x{kind:02x}, {}, {age:.1?}", work.peer),
				}
			})
			.collect()
	}

	fn try_track_request(&self) -> std::io::Result<LifecycleGuard> {
		self.try_track_work().ok_or_else(draining_error)
	}

	fn finish_work(&self) {
		self.inner.state.send_modify(|state| {
			state.in_flight = state.in_flight.saturating_sub(1);
		});
	}

	fn snapshot(&self) -> LifecycleState {
		*self.inner.state.borrow()
	}
}

pub(crate) struct LifecycleGuard {
	lifecycle: ServerLifecycle,
}

impl Drop for LifecycleGuard {
	fn drop(&mut self) {
		self.lifecycle.finish_work();
	}
}

/// A [`LifecycleGuard`] whose work is named.
struct OpenWorkGuard {
	id: u64,
	work: Arc<OpenWork>,
	tracked: LifecycleGuard,
}

impl Drop for OpenWorkGuard {
	fn drop(&mut self) {
		self.tracked.lifecycle.lock_open().remove(&self.id);
	}
}

fn draining_error() -> std::io::Error {
	Error::new(
		ErrorKind::ConnectionAborted,
		"server is draining; refusing new work",
	)
}

// ============================================================
//  ADMISSION
// ============================================================

const DEFAULT_MAX_INBOUND_CONNECTIONS: usize = 1024;
const DEFAULT_MAX_INBOUND_CONNECTIONS_PER_IP: usize = 64;
const DEFAULT_MAX_INBOUND_STREAMS_PER_CONNECTION: usize = 64;
const DEFAULT_MAX_CONCURRENT_STREAM_TASKS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerAdmissionConfig {
	pub max_inbound_connections: usize,
	pub max_inbound_connections_per_ip: usize,
	pub max_inbound_streams_per_connection: usize,
	pub max_concurrent_stream_tasks: usize,
}

impl Default for ServerAdmissionConfig {
	fn default() -> Self {
		Self {
			max_inbound_connections: DEFAULT_MAX_INBOUND_CONNECTIONS,
			max_inbound_connections_per_ip: DEFAULT_MAX_INBOUND_CONNECTIONS_PER_IP,
			max_inbound_streams_per_connection: DEFAULT_MAX_INBOUND_STREAMS_PER_CONNECTION,
			max_concurrent_stream_tasks: DEFAULT_MAX_CONCURRENT_STREAM_TASKS,
		}
	}
}

impl ServerAdmissionConfig {
	pub fn validate(&self) -> std::io::Result<()> {
		if self.max_inbound_connections == 0 {
			return Err(Error::new(
				ErrorKind::InvalidInput,
				"transport_admission.max_inbound_connections must be greater than zero",
			));
		}
		if self.max_inbound_connections_per_ip == 0 {
			return Err(Error::new(
				ErrorKind::InvalidInput,
				"transport_admission.max_inbound_connections_per_ip must be greater than zero",
			));
		}
		if self.max_inbound_streams_per_connection == 0 {
			return Err(Error::new(
				ErrorKind::InvalidInput,
				"transport_admission.max_inbound_streams_per_connection must be greater than zero",
			));
		}
		if self.max_concurrent_stream_tasks == 0 {
			return Err(Error::new(
				ErrorKind::InvalidInput,
				"transport_admission.max_concurrent_stream_tasks must be greater than zero",
			));
		}
		Ok(())
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdmissionRejectionReason {
	ConnectionLimit,
	PerIpConnectionLimit,
	PerConnectionStreamLimit,
	GlobalStreamTaskLimit,
}

#[derive(Clone)]
struct AdmissionController {
	config: ServerAdmissionConfig,
	connection_slots: Arc<Semaphore>,
	per_ip_counts: Arc<Mutex<HashMap<IpAddr, usize>>>,
	stream_task_slots: Arc<Semaphore>,
}

impl AdmissionController {
	fn new(config: ServerAdmissionConfig) -> Self {
		let controller = Self {
			connection_slots: Arc::new(Semaphore::new(config.max_inbound_connections)),
			per_ip_counts: Arc::new(Mutex::new(HashMap::new())),
			stream_task_slots: Arc::new(Semaphore::new(config.max_concurrent_stream_tasks)),
			config,
		};
		controller.refresh_metrics();
		controller
	}

	fn try_acquire_connection_for_peer(
		&self,
		peer_ip: Option<IpAddr>,
	) -> Result<ConnectionAdmissionGuard, AdmissionRejectionReason> {
		let permit = self
			.connection_slots
			.clone()
			.try_acquire_owned()
			.map_err(|_| AdmissionRejectionReason::ConnectionLimit)?;
		if let Some(peer_ip) = peer_ip {
			let mut counts = self.per_ip_counts.lock().unwrap();
			let current = counts.get(&peer_ip).copied().unwrap_or_default();
			if current >= self.config.max_inbound_connections_per_ip {
				drop(counts);
				drop(permit);
				return Err(AdmissionRejectionReason::PerIpConnectionLimit);
			}
			counts.insert(peer_ip, current.saturating_add(1));
		}
		let guard = ConnectionAdmissionGuard {
			controller: self.clone(),
			_permit: permit,
			peer_ip,
			stream_slots: Arc::new(Semaphore::new(
				self.config.max_inbound_streams_per_connection,
			)),
		};
		self.refresh_metrics();
		Ok(guard)
	}

	fn try_acquire_stream(
		&self,
		connection: &ConnectionAdmissionGuard,
	) -> Result<StreamAdmissionGuard, AdmissionRejectionReason> {
		let connection_stream_permit = connection
			.stream_slots
			.clone()
			.try_acquire_owned()
			.map_err(|_| AdmissionRejectionReason::PerConnectionStreamLimit)?;
		let task_permit = self
			.stream_task_slots
			.clone()
			.try_acquire_owned()
			.map_err(|_| AdmissionRejectionReason::GlobalStreamTaskLimit)?;
		let guard = StreamAdmissionGuard {
			controller: self.clone(),
			_connection_stream_permit: connection_stream_permit,
			_task_permit: task_permit,
		};
		self.refresh_metrics();
		Ok(guard)
	}

	fn record_rejection(&self, reason: AdmissionRejectionReason) {
		match reason {
			AdmissionRejectionReason::ConnectionLimit => {
				metrics()
					.transport_admission_rejections_connection_limit_total
					.inc();
			}
			AdmissionRejectionReason::PerIpConnectionLimit => {
				metrics()
					.transport_admission_rejections_connection_per_ip_limit_total
					.inc();
			}
			AdmissionRejectionReason::PerConnectionStreamLimit => {
				metrics()
					.transport_admission_rejections_stream_limit_total
					.inc();
			}
			AdmissionRejectionReason::GlobalStreamTaskLimit => {
				metrics()
					.transport_admission_rejections_task_limit_total
					.inc();
			}
		}
	}

	fn refresh_metrics(&self) {
		metrics().transport_active_connections.set(
			self.config
				.max_inbound_connections
				.saturating_sub(self.connection_slots.available_permits()) as u64,
		);
		metrics().transport_active_stream_handlers.set(
			self.config
				.max_concurrent_stream_tasks
				.saturating_sub(self.stream_task_slots.available_permits()) as u64,
		);
	}
}

struct ConnectionAdmissionGuard {
	controller: AdmissionController,
	_permit: OwnedSemaphorePermit,
	peer_ip: Option<IpAddr>,
	stream_slots: Arc<Semaphore>,
}

impl Drop for ConnectionAdmissionGuard {
	fn drop(&mut self) {
		if let Some(peer_ip) = self.peer_ip {
			let mut counts = self.controller.per_ip_counts.lock().unwrap();
			if let Some(count) = counts.get_mut(&peer_ip) {
				*count = count.saturating_sub(1);
				if *count == 0 {
					counts.remove(&peer_ip);
				}
			}
		}
		self.controller.refresh_metrics();
	}
}

struct StreamAdmissionGuard {
	controller: AdmissionController,
	_connection_stream_permit: OwnedSemaphorePermit,
	_task_permit: OwnedSemaphorePermit,
}

impl Drop for StreamAdmissionGuard {
	fn drop(&mut self) {
		self.controller.refresh_metrics();
	}
}

/// Drain-aware wrapper around any [`HrftService`].
///
/// This is the node-facing gate: published services and loopback
/// harnesses can reject new requests through the same lifecycle
/// object even when they do not pass through the QUIC listener.
pub struct LifecycleService {
	inner: Arc<dyn HrftService>,
	lifecycle: ServerLifecycle,
}

impl LifecycleService {
	pub fn new(inner: Arc<dyn HrftService>, lifecycle: ServerLifecycle) -> Self {
		Self { inner, lifecycle }
	}
}

#[async_trait]
impl HrftService for LifecycleService {
	async fn handle_frame(
		&self,
		context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		let _guard = self.lifecycle.try_track_request()?;
		self.inner.handle_frame(context, frame).await
	}

	async fn handle_stream(
		&self,
		stream: Box<dyn TransportStream>,
		pool: Arc<BufPool>,
		context: RequestContext,
	) -> std::io::Result<()> {
		let _guard = self.lifecycle.try_track_request()?;
		self.inner.handle_stream(stream, pool, context).await
	}
}

// ============================================================
//  SERVICE TRAIT
// ============================================================

/// One-frame-in / at-most-one-frame-out RPC handler.
///
/// Implementors route on `frame.header.msg_type` to the right
/// business logic (Data Ring write, Control Ring lease, Raft
/// AppendEntries, etc.) and return the encoded response frame.
///
/// Returning `Ok(None)` means the request is fire-and-forget; the
/// server will close the bidi stream without sending bytes back.
/// Returning `Err` causes the connection task to log and drop the
/// stream — it does not tear down the whole connection.
#[async_trait]
pub trait HrftService: Send + Sync + 'static {
	async fn handle_frame(
		&self,
		context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>>;

	/// Per-stream entry point. The default implementation keeps the
	/// unary "one frame in, at most one frame out" behavior; routers
	/// can override it for client-streaming RPCs such as bulk write.
	async fn handle_stream(
		&self,
		mut stream: Box<dyn TransportStream>,
		pool: Arc<BufPool>,
		context: RequestContext,
	) -> std::io::Result<()> {
		let frame = read_whole_request(&mut *stream, &pool).await?;

		match self.handle_frame(context, frame).await? {
			Some(resp) => {
				write_frame(
					&mut *stream,
					&resp.header,
					&resp.meta,
					resp.arrow_payload.as_deref(),
					resp.trailing.as_deref(),
				)
				.await?;
				stream.finish().await?;
			}
			None => {
				stream.finish().await?;
			}
		}

		Ok(())
	}
}

// ============================================================
//  SERVER ENTRY POINT
// ============================================================

/// Accept loop. Runs until the endpoint is closed.
///
/// This function never returns `Ok(())` in normal operation; it
/// either runs forever or returns the I/O error that caused the
/// accept loop to fail. Spawn it as a top-level task.
///
/// The `pool` is shared across every stream accepted on `endpoint`;
/// all HRFT frame payloads (meta / arrow / trailing) and any
/// postcard-encoded response bodies recycle through it.
///
/// QUIC is currently the only listener; an RDMA listener (when it
/// arrives) will get its own `serve_rdma` entry point that wraps
/// each accepted queue pair into a `RdmaTransportConnection` and
/// then delegates to [`handle_connection`] just like this one does.
pub async fn serve<S: HrftService>(
	endpoint: Endpoint,
	service: Arc<S>,
	pool: Arc<BufPool>,
	lifecycle: ServerLifecycle,
	cluster_domain: impl Into<String>,
) -> std::io::Result<()> {
	serve_with_admission(
		endpoint,
		service,
		pool,
		lifecycle,
		ServerAdmissionConfig::default(),
		cluster_domain,
		None,
		None,
	)
	.await
}

/// Accepts connections until the drain begins or the endpoint closes. The connections and
/// streams that are in flight then go on, counted by `lifecycle`; waiting for them, and for how
/// long, is the caller's (ADR 0160).
pub async fn serve_with_admission<S: HrftService>(
	endpoint: Endpoint,
	service: Arc<S>,
	pool: Arc<BufPool>,
	lifecycle: ServerLifecycle,
	admission: ServerAdmissionConfig,
	cluster_domain: impl Into<String>,
	revocations: Option<watch::Receiver<Arc<RevocationSnapshot>>>,
	trust_roots: Option<Arc<ActorTrustRoots>>,
) -> std::io::Result<()> {
	admission.validate()?;
	let cluster_domain = cluster_domain.into();
	let admission = AdmissionController::new(admission);
	let mut drain_rx = lifecycle.subscribe();
	loop {
		if drain_rx.borrow().draining {
			break;
		}
		tokio::select! {
			changed = drain_rx.changed() => {
				if changed.is_err() || drain_rx.borrow().draining {
					break;
				}
			}
			incoming = endpoint.accept() => {
				let Some(incoming) = incoming else {
					break;
				};
				let connection_admission = match admission.try_acquire_connection_for_peer(Some(incoming.remote_address().ip())) {
					Ok(guard) => guard,
					Err(reason) => {
						admission.record_rejection(reason);
						incoming.refuse();
						continue;
					}
				};
				let service = service.clone();
				let pool = pool.clone();
				let lifecycle = lifecycle.clone();
				let admission = admission.clone();
				let cluster_domain = cluster_domain.clone();
				let revocations = revocations.clone();
				let trust_roots = trust_roots.clone();
				let peer = format!("connection {}", incoming.remote_address());
				let Some(_connection_guard) = lifecycle.try_track_open(peer) else {
					incoming.refuse();
					break;
				};
				tokio::spawn(async move {
					let _connection_guard = _connection_guard;
					let _connection_admission = connection_admission;
					if let Err(e) =
						serve_quic_connection(
							incoming,
							service,
							pool,
							lifecycle,
							admission,
							_connection_admission,
							cluster_domain,
							revocations,
							trust_roots,
						)
							.await
					{
						// One bad connection should not kill the server.
						// A structured logger will go here once the tracing
						// macros are threaded through.
						let _ = e;
					}
				});
			}
		}
	}
	Ok(())
}

pub async fn serve_tcp_tls<S: HrftService>(
	listener: TcpListener,
	acceptor: TlsAcceptor,
	service: Arc<S>,
	pool: Arc<BufPool>,
	lifecycle: ServerLifecycle,
	cluster_domain: impl Into<String>,
) -> std::io::Result<()> {
	serve_tcp_tls_with_admission(
		listener,
		acceptor,
		service,
		pool,
		lifecycle,
		ServerAdmissionConfig::default(),
		cluster_domain,
		None,
		None,
	)
	.await
}

pub async fn serve_tcp_tls_with_admission<S: HrftService>(
	listener: TcpListener,
	acceptor: TlsAcceptor,
	service: Arc<S>,
	pool: Arc<BufPool>,
	lifecycle: ServerLifecycle,
	admission: ServerAdmissionConfig,
	cluster_domain: impl Into<String>,
	revocations: Option<watch::Receiver<Arc<RevocationSnapshot>>>,
	trust_roots: Option<Arc<ActorTrustRoots>>,
) -> std::io::Result<()> {
	admission.validate()?;
	let cluster_domain = cluster_domain.into();
	let admission = AdmissionController::new(admission);
	let mut drain_rx = lifecycle.subscribe();
	loop {
		if drain_rx.borrow().draining {
			break;
		}
		tokio::select! {
			changed = drain_rx.changed() => {
				if changed.is_err() || drain_rx.borrow().draining {
					break;
				}
			}
			accepted = listener.accept() => {
				let Ok((stream, peer)) = accepted else {
					break;
				};
				let connection_admission = match admission.try_acquire_connection_for_peer(Some(peer.ip())) {
					Ok(guard) => guard,
					Err(reason) => {
						admission.record_rejection(reason);
						drop(stream);
						continue;
					}
				};
				let acceptor = acceptor.clone();
				let service = service.clone();
				let pool = pool.clone();
				let lifecycle = lifecycle.clone();
				let admission = admission.clone();
				let cluster_domain = cluster_domain.clone();
				let revocations = revocations.clone();
				let trust_roots = trust_roots.clone();
				let peer = format!("connection {peer}");
				let Some(_connection_guard) = lifecycle.try_track_open(peer) else {
					break;
				};
				tokio::spawn(async move {
					let _connection_guard = _connection_guard;
					let _connection_admission = connection_admission;
					if let Err(e) = serve_tcp_tls_connection(
						stream,
						acceptor,
						service,
						pool,
						lifecycle,
						admission,
						_connection_admission,
						cluster_domain,
						revocations,
						trust_roots,
					)
					.await
					{
						let _ = e;
					}
				});
			}
		}
	}
	Ok(())
}

// ============================================================
//  PER-CONNECTION TASKS
// ============================================================

/// Complete the QUIC handshake on `incoming`, wrap the resulting
/// connection in a [`QuicTransportConnection`], and hand it off
/// to the trait-typed [`handle_connection`].
///
/// This is the only function in this file that names quinn types;
/// when other transports land they each get their own
/// `serve_<tier>_connection` shim with the same shape.
async fn serve_quic_connection<S: HrftService>(
	incoming: quinn::Incoming,
	service: Arc<S>,
	pool: Arc<BufPool>,
	lifecycle: ServerLifecycle,
	admission: AdmissionController,
	connection_admission: ConnectionAdmissionGuard,
	cluster_domain: String,
	revocations: Option<watch::Receiver<Arc<RevocationSnapshot>>>,
	trust_roots: Option<Arc<ActorTrustRoots>>,
) -> std::io::Result<()> {
	let handshake = async {
		incoming.await.map_err(|e| {
			metrics().quic_handshake_failures_transport_total.inc();
			Error::new(ErrorKind::ConnectionAborted, e)
		})
	};
	let connection = handshake_until_drained(handshake, &lifecycle).await?;
	let revocation_snapshot = revocations.as_ref().map(|rx| rx.borrow().clone());
	let actor = if let Some(trust_roots) = trust_roots.as_deref() {
		verified_peer_actor_identity_with_trust_roots_and_revocations(
			&connection,
			&cluster_domain,
			Some(trust_roots),
			revocation_snapshot.as_deref(),
		)
	} else {
		verified_transport_peer_with_revocations(
			&connection,
			&cluster_domain,
			revocation_snapshot.as_deref(),
		)
		.map(|peer| peer.actor_identity)
	}
	.map_err(|err| {
		match err.kind() {
			ErrorKind::PermissionDenied => {
				metrics().quic_handshake_failures_authorization_total.inc()
			}
			_ => metrics().quic_handshake_failures_identity_total.inc(),
		}
		err
	})?;
	let connection: Arc<dyn TransportConnection> =
		Arc::new(QuicTransportConnection::new_inbound(connection, actor));
	handle_connection(
		connection,
		service,
		pool,
		lifecycle,
		admission,
		connection_admission,
	)
	.await
}

async fn serve_tcp_tls_connection<S: HrftService>(
	stream: TcpStream,
	acceptor: TlsAcceptor,
	service: Arc<S>,
	pool: Arc<BufPool>,
	lifecycle: ServerLifecycle,
	admission: AdmissionController,
	connection_admission: ConnectionAdmissionGuard,
	cluster_domain: String,
	revocations: Option<watch::Receiver<Arc<RevocationSnapshot>>>,
	trust_roots: Option<Arc<ActorTrustRoots>>,
) -> std::io::Result<()> {
	let handshake = async {
		acceptor
			.accept(stream)
			.await
			.map_err(|e| Error::new(ErrorKind::ConnectionAborted, e))
	};
	let stream = handshake_until_drained(handshake, &lifecycle).await?;
	let certs = stream.get_ref().1.peer_certificates().ok_or_else(|| {
		Error::new(
			ErrorKind::PermissionDenied,
			"peer presented no TLS identity",
		)
	})?;
	let revocation_snapshot = revocations.as_ref().map(|rx| rx.borrow().clone());
	let actor = if let Some(trust_roots) = trust_roots.as_deref() {
		verified_peer_actor_identity_from_chain_with_trust_roots_and_revocations(
			certs,
			&cluster_domain,
			Some(trust_roots),
			revocation_snapshot.as_deref(),
		)?
	} else {
		verified_transport_peer_from_chain_with_revocations(
			certs,
			&cluster_domain,
			revocation_snapshot.as_deref(),
		)?
		.actor_identity
	};
	let connection: Arc<dyn TransportConnection> =
		Arc::new(InboundTcpTlsConnection::new(actor, stream));
	handle_connection(
		connection,
		service,
		pool,
		lifecycle,
		admission,
		connection_admission,
	)
	.await
}

/// Per-connection accept loop. Spawns one task per inbound bidi
/// stream and exits when the connection is closed (cleanly or
/// otherwise).
///
/// Errors from `accept_bi` collapse the loop. The QUIC wrapper
/// already maps clean-close into `ErrorKind::ConnectionAborted`
/// and transport faults into `ErrorKind::ConnectionReset`, so a
/// future logging hook can branch on the kind without touching
/// quinn's enum.
async fn handle_connection<S: HrftService>(
	connection: Arc<dyn TransportConnection>,
	service: Arc<S>,
	pool: Arc<BufPool>,
	lifecycle: ServerLifecycle,
	admission: AdmissionController,
	connection_admission: ConnectionAdmissionGuard,
) -> std::io::Result<()> {
	let context = RequestContext {
		remote: connection.remote_id(),
		actor: connection.actor_identity().clone(),
	};
	let mut drain_rx = lifecycle.subscribe();
	loop {
		if drain_rx.borrow().draining {
			return Ok(());
		}
		tokio::select! {
			changed = drain_rx.changed() => {
				if changed.is_err() || drain_rx.borrow().draining {
					return Ok(());
				}
			}
			stream = connection.accept_bi() => {
				let stream = match stream {
					Ok(s) => s,
					Err(_) => return Ok(()),
				};
				let stream_admission = match admission.try_acquire_stream(&connection_admission) {
					Ok(guard) => guard,
					Err(reason) => {
						admission.record_rejection(reason);
						reject_stream(stream).await;
						continue;
					}
				};
				let service = service.clone();
				let pool = pool.clone();
				let context = context.clone();
				let peer = match context.remote {
					Some(node) => format!("{} {}", context.actor.role, node.id),
					None => context.actor.role.to_string(),
				};
				let Some(_stream_guard) = lifecycle.try_track_open(peer) else {
					return Ok(());
				};
				// Keep `_stream_admission` inside the spawned task so the
				// per-connection stream slot and the global task permit are
				// released together when the handler returns. Rejected
				// streams never create this guard, so their permits drop
				// immediately in the local reject path above.
				tokio::spawn(async move {
					let _stream_guard = _stream_guard;
					let _stream_admission = stream_admission;
					let work = _stream_guard.work.clone();
					let handled = handle_stream(stream, service, pool, context.clone());
					if let Err(error) = STREAM_WORK.scope(work, handled).await {
						tracing::warn!(
							remote_node_id = ?context.remote.map(|node| node.id),
							actor_role = %context.actor.role,
							%error,
							"wendelon request stream failed"
						);
					}
				});
			}
		}
	}
}

// ============================================================
//  PER-STREAM TASK
// ============================================================

async fn handle_stream<S: HrftService>(
	stream: Box<dyn TransportStream>,
	service: Arc<S>,
	pool: Arc<BufPool>,
	context: RequestContext,
) -> std::io::Result<()> {
	service.handle_stream(stream, pool, context).await
}

async fn reject_stream(mut stream: Box<dyn TransportStream>) {
	let _ = stream.reject().await;
}

// ============================================================
//  NO-OP SERVICE (compilation harness)
//
//  A drop-in service that rejects every frame with
//  `ErrorKind::Unsupported`. Lets binaries wire up the server and
//  endpoint plumbing ahead of the real handler and fail loudly if
//  traffic arrives before the dispatcher has been installed.
// ============================================================

pub struct UnroutedService;

#[async_trait]
impl HrftService for UnroutedService {
	async fn handle_frame(
		&self,
		_context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		Err(Error::new(
			ErrorKind::Unsupported,
			format!(
				"no HRFT handler installed for msg_type=0x{:02x}",
				frame.header.msg_type
			),
		))
	}
}

/// Test-only: one inbound connection served by the production accept loop,
/// with the admission it was given: what a control outside this module needs
/// to see that a stream's handler still holds its stream permit.
#[cfg(test)]
pub(crate) struct ServedConnectionForTest {
	admission: AdmissionController,
	_task: tokio::task::JoinHandle<std::io::Result<()>>,
}

#[cfg(test)]
impl ServedConnectionForTest {
	/// Serves `connection` with `service` under `lifecycle` and `config`, as
	/// a listener does once a connection is admitted.
	pub(crate) fn serve(
		connection: Arc<dyn TransportConnection>,
		service: Arc<LifecycleService>,
		pool: Arc<BufPool>,
		lifecycle: ServerLifecycle,
		config: ServerAdmissionConfig,
	) -> Self {
		let admission = AdmissionController::new(config);
		let connection_admission = admission
			.try_acquire_connection_for_peer(None)
			.expect("a fresh controller admits one connection");
		let task = tokio::spawn(handle_connection(
			connection,
			service,
			pool,
			lifecycle,
			admission.clone(),
			connection_admission,
		));
		Self {
			admission,
			_task: task,
		}
	}

	/// Stream-task permits taken now.
	pub(crate) fn stream_tasks_admitted(&self) -> usize {
		self.admission
			.config
			.max_concurrent_stream_tasks
			.saturating_sub(self.admission.stream_task_slots.available_permits())
	}
}

#[cfg(test)]
mod tests {
	use super::{
		AdmissionController, AdmissionRejectionReason, HrftService, RequestContext,
		ServerAdmissionConfig, ServerLifecycle, handle_connection,
	};
	use crate::network::pool::BufPool;
	use crate::network::tls::ActorIdentity;
	use crate::network::transport::{TransportConnection, TransportStream, TransportTier};
	use crate::schema::NodeId;
	use async_trait::async_trait;
	use std::collections::VecDeque;
	use std::io::{Error, ErrorKind};
	use std::pin::Pin;
	use std::sync::Arc;
	use std::sync::Mutex;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::task::{Context, Poll};
	use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
	use tokio::sync::Notify;

	#[derive(Default)]
	struct FakeStreamState {
		finish_calls: AtomicUsize,
		reject_calls: AtomicUsize,
		finished: Notify,
	}

	struct FakeStream {
		state: Arc<FakeStreamState>,
	}

	impl FakeStream {
		fn new(state: Arc<FakeStreamState>) -> Self {
			Self { state }
		}
	}

	#[async_trait]
	impl TransportStream for FakeStream {
		fn stream_id(&self) -> u64 {
			0
		}

		async fn finish(&mut self) -> std::io::Result<()> {
			self.state.finish_calls.fetch_add(1, Ordering::SeqCst);
			self.state.finished.notify_waiters();
			Ok(())
		}

		async fn reject(&mut self) -> std::io::Result<()> {
			self.state.reject_calls.fetch_add(1, Ordering::SeqCst);
			self.state.finished.notify_waiters();
			Ok(())
		}
	}

	impl AsyncRead for FakeStream {
		fn poll_read(
			self: Pin<&mut Self>,
			_cx: &mut Context<'_>,
			_buf: &mut ReadBuf<'_>,
		) -> Poll<std::io::Result<()>> {
			Poll::Ready(Ok(()))
		}
	}

	impl AsyncWrite for FakeStream {
		fn poll_write(
			self: Pin<&mut Self>,
			_cx: &mut Context<'_>,
			buf: &[u8],
		) -> Poll<std::io::Result<usize>> {
			Poll::Ready(Ok(buf.len()))
		}

		fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
			Poll::Ready(Ok(()))
		}

		fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
			Poll::Ready(Ok(()))
		}
	}

	struct FakeConnection {
		remote: NodeId,
		actor: ActorIdentity,
		streams: Mutex<VecDeque<Box<dyn TransportStream>>>,
	}

	impl FakeConnection {
		fn new(
			remote: NodeId,
			actor: ActorIdentity,
			streams: impl IntoIterator<Item = Box<dyn TransportStream>>,
		) -> Self {
			Self {
				remote,
				actor,
				streams: Mutex::new(streams.into_iter().collect()),
			}
		}
	}

	#[async_trait]
	impl TransportConnection for FakeConnection {
		async fn open_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
			Err(Error::new(
				ErrorKind::Unsupported,
				"fake inbound connection does not open outbound streams",
			))
		}

		async fn accept_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
			self.streams.lock().unwrap().pop_front().ok_or_else(|| {
				Error::new(
					ErrorKind::ConnectionAborted,
					"fake connection has no more inbound streams",
				)
			})
		}

		fn remote_id(&self) -> Option<NodeId> {
			Some(self.remote)
		}

		fn actor_identity(&self) -> &ActorIdentity {
			&self.actor
		}

		fn transport_type(&self) -> TransportTier {
			TransportTier::QuicIoUring
		}

		fn is_closed(&self) -> bool {
			self.streams.lock().unwrap().is_empty()
		}
	}

	struct BlockingStreamService {
		started: Arc<Notify>,
		release: Arc<Notify>,
		calls: AtomicUsize,
	}

	#[async_trait]
	impl HrftService for BlockingStreamService {
		async fn handle_frame(
			&self,
			_context: RequestContext,
			_frame: crate::network::core::HrftFrame,
		) -> std::io::Result<Option<crate::network::core::HrftFrame>> {
			Err(Error::new(
				ErrorKind::Unsupported,
				"test service only handles streams",
			))
		}

		async fn handle_stream(
			&self,
			_stream: Box<dyn TransportStream>,
			_pool: Arc<BufPool>,
			_context: RequestContext,
		) -> std::io::Result<()> {
			self.calls.fetch_add(1, Ordering::SeqCst);
			self.started.notify_waiters();
			self.release.notified().await;
			Ok(())
		}
	}

	#[tokio::test]
	async fn per_connection_stream_limit_rejects_excess_streams() {
		let remote = NodeId {
			id: 91,
			_reserved: 0,
		};
		let first_stream_state = Arc::new(FakeStreamState::default());
		let second_stream_state = Arc::new(FakeStreamState::default());
		let connection: Arc<dyn TransportConnection> = Arc::new(FakeConnection::new(
			remote,
			ActorIdentity::data_node(remote),
			[
				Box::new(FakeStream::new(first_stream_state)) as Box<dyn TransportStream>,
				Box::new(FakeStream::new(second_stream_state.clone())) as Box<dyn TransportStream>,
			],
		));
		let service = Arc::new(BlockingStreamService {
			started: Arc::new(Notify::new()),
			release: Arc::new(Notify::new()),
			calls: AtomicUsize::new(0),
		});
		let lifecycle = ServerLifecycle::new();
		let admission = AdmissionController::new(ServerAdmissionConfig {
			max_inbound_connections: 1,
			max_inbound_connections_per_ip: 1,
			max_inbound_streams_per_connection: 1,
			max_concurrent_stream_tasks: 4,
		});
		let connection_admission = admission.try_acquire_connection_for_peer(None).unwrap();
		let started = service.started.clone();
		let release = service.release.clone();
		let task = tokio::spawn(handle_connection(
			connection,
			service.clone(),
			BufPool::new(8, 1024),
			lifecycle,
			admission,
			connection_admission,
		));

		started.notified().await;
		tokio::time::timeout(std::time::Duration::from_secs(1), async {
			while second_stream_state.reject_calls.load(Ordering::SeqCst) == 0 {
				tokio::task::yield_now().await;
			}
		})
		.await
		.unwrap();
		assert_eq!(service.calls.load(Ordering::SeqCst), 1);
		assert_eq!(second_stream_state.reject_calls.load(Ordering::SeqCst), 1);
		assert_eq!(second_stream_state.finish_calls.load(Ordering::SeqCst), 0);

		release.notify_waiters();
		task.await.unwrap().unwrap();
	}

	#[tokio::test]
	async fn global_stream_task_limit_rejects_additional_connections() {
		let remote_a = NodeId {
			id: 92,
			_reserved: 0,
		};
		let remote_b = NodeId {
			id: 93,
			_reserved: 0,
		};
		let first_rejected_state = Arc::new(FakeStreamState::default());
		let second_rejected_state = Arc::new(FakeStreamState::default());
		let connection_a: Arc<dyn TransportConnection> = Arc::new(FakeConnection::new(
			remote_a,
			ActorIdentity::data_node(remote_a),
			[Box::new(FakeStream::new(first_rejected_state)) as Box<dyn TransportStream>],
		));
		let connection_b: Arc<dyn TransportConnection> = Arc::new(FakeConnection::new(
			remote_b,
			ActorIdentity::data_node(remote_b),
			[Box::new(FakeStream::new(second_rejected_state.clone()))
				as Box<dyn TransportStream>],
		));
		let service = Arc::new(BlockingStreamService {
			started: Arc::new(Notify::new()),
			release: Arc::new(Notify::new()),
			calls: AtomicUsize::new(0),
		});
		let admission = AdmissionController::new(ServerAdmissionConfig {
			max_inbound_connections: 2,
			max_inbound_connections_per_ip: 2,
			max_inbound_streams_per_connection: 4,
			max_concurrent_stream_tasks: 1,
		});
		let lifecycle = ServerLifecycle::new();
		let started = service.started.clone();
		let release = service.release.clone();

		let task_a = tokio::spawn(handle_connection(
			connection_a,
			service.clone(),
			BufPool::new(8, 1024),
			lifecycle.clone(),
			admission.clone(),
			admission.try_acquire_connection_for_peer(None).unwrap(),
		));
		started.notified().await;
		let task_b = tokio::spawn(handle_connection(
			connection_b,
			service.clone(),
			BufPool::new(8, 1024),
			lifecycle,
			admission.clone(),
			admission.try_acquire_connection_for_peer(None).unwrap(),
		));

		tokio::time::timeout(std::time::Duration::from_secs(1), async {
			while second_rejected_state.reject_calls.load(Ordering::SeqCst) == 0 {
				tokio::task::yield_now().await;
			}
		})
		.await
		.unwrap();
		assert_eq!(service.calls.load(Ordering::SeqCst), 1);
		assert_eq!(second_rejected_state.reject_calls.load(Ordering::SeqCst), 1);
		assert_eq!(second_rejected_state.finish_calls.load(Ordering::SeqCst), 0);

		release.notify_waiters();
		task_a.await.unwrap().unwrap();
		task_b.await.unwrap().unwrap();
	}

	#[test]
	fn per_ip_connection_limit_rejects_excess_connections_from_same_peer() {
		let admission = AdmissionController::new(ServerAdmissionConfig {
			max_inbound_connections: 4,
			max_inbound_connections_per_ip: 1,
			max_inbound_streams_per_connection: 4,
			max_concurrent_stream_tasks: 4,
		});
		let first = admission
			.try_acquire_connection_for_peer(Some("127.0.0.1".parse().unwrap()))
			.unwrap();
		let err = admission
			.try_acquire_connection_for_peer(Some("127.0.0.1".parse().unwrap()))
			.err()
			.unwrap();
		assert_eq!(err, AdmissionRejectionReason::PerIpConnectionLimit);
		let second = admission
			.try_acquire_connection_for_peer(Some("127.0.0.2".parse().unwrap()))
			.unwrap();
		drop(first);
		drop(second);
	}

	#[test]
	fn server_admission_config_rejects_zero_limits() {
		let err = ServerAdmissionConfig {
			max_inbound_connections: 0,
			max_inbound_connections_per_ip: 1,
			max_inbound_streams_per_connection: 1,
			max_concurrent_stream_tasks: 1,
		}
		.validate()
		.unwrap_err();
		assert!(
			err.to_string()
				.contains("transport_admission.max_inbound_connections")
		);
		let err = ServerAdmissionConfig {
			max_inbound_connections: 1,
			max_inbound_connections_per_ip: 0,
			max_inbound_streams_per_connection: 1,
			max_concurrent_stream_tasks: 1,
		}
		.validate()
		.unwrap_err();
		assert!(
			err.to_string()
				.contains("transport_admission.max_inbound_connections_per_ip")
		);
	}

	/// ADR 0160: requests that end at the same moment, beside the start of the drain. Nothing
	/// changes afterwards, so a waiter has to see the last state. When the state was published
	/// after its lock, more than a tenth of these rounds left an older one behind, on 24 CPUs.
	/// It takes threads that really run at once: on two CPUs the defect did not show.
	#[test]
	fn a_waiter_sees_the_last_state_of_requests_that_end_together() {
		const REQUESTS: usize = 4;
		const ROUNDS: usize = 20_000;
		let requests: [Mutex<Option<super::LifecycleGuard>>; REQUESTS] = Default::default();
		let (round, ended) = (AtomicUsize::new(0), AtomicUsize::new(0));
		let mut stale = Vec::new();
		std::thread::scope(|scope| {
			for request in &requests {
				let (round, ended) = (&round, &ended);
				scope.spawn(move || {
					for mine in 1..=ROUNDS {
						while round.load(Ordering::SeqCst) < mine {
							std::thread::yield_now();
						}
						let request = request.lock().unwrap().take();
						drop(request);
						ended.fetch_add(1, Ordering::SeqCst);
					}
				});
			}
			for next in 1..=ROUNDS {
				let lifecycle = ServerLifecycle::new();
				for request in &requests {
					*request.lock().unwrap() = lifecycle.try_track_request().ok();
				}
				ended.store(0, Ordering::SeqCst);
				round.store(next, Ordering::SeqCst);
				lifecycle.begin_drain();
				while ended.load(Ordering::SeqCst) < REQUESTS {
					std::thread::yield_now();
				}
				let seen = *lifecycle.subscribe().borrow();
				if !seen.draining || seen.in_flight != 0 {
					stale.push((next, seen));
				}
			}
		});
		assert!(
			stale.is_empty(),
			"{} of {ROUNDS} rounds, the first: {:?}",
			stale.len(),
			stale[0]
		);
	}

	/// The same with the order forced: a request ends while the drain is still changing the
	/// state. Its change has to wait until the one before it can be seen, so it cannot be
	/// published first and then be covered by the older one.
	#[test]
	fn a_change_waits_until_the_one_before_it_is_published() {
		let lifecycle = ServerLifecycle::new();
		let request = lifecycle.try_track_request().unwrap();
		let (entered, inside) = std::sync::mpsc::channel();
		let (go, wait) = std::sync::mpsc::channel::<()>();
		let draining = lifecycle.clone();
		std::thread::scope(|scope| {
			scope.spawn(move || {
				draining.inner.state.send_modify(|state| {
					state.draining = true;
					entered.send(()).unwrap();
					wait.recv().unwrap();
				});
			});
			inside.recv().unwrap();
			let (begun, ready) = std::sync::mpsc::channel();
			let ending = scope.spawn(move || {
				begun.send(()).unwrap();
				drop(request);
			});
			ready.recv().unwrap();
			std::thread::sleep(std::time::Duration::from_millis(50));
			let overtook = ending.is_finished();
			// First, so that a failure below leaves no thread waiting.
			go.send(()).unwrap();
			assert!(!overtook, "it overtook the drain");
		});
		let seen = *lifecycle.subscribe().borrow();
		assert!(seen.draining && seen.in_flight == 0, "{seen:?}");
	}

	/// One end of an in-memory stream.
	struct Pipe(tokio::io::DuplexStream);

	impl AsyncRead for Pipe {
		fn poll_read(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
			buf: &mut ReadBuf<'_>,
		) -> Poll<std::io::Result<()>> {
			Pin::new(&mut self.0).poll_read(cx, buf)
		}
	}

	impl AsyncWrite for Pipe {
		fn poll_write(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
			bytes: &[u8],
		) -> Poll<std::io::Result<usize>> {
			Pin::new(&mut self.0).poll_write(cx, bytes)
		}

		fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
			Pin::new(&mut self.0).poll_flush(cx)
		}

		fn poll_shutdown(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
		) -> Poll<std::io::Result<()>> {
			Pin::new(&mut self.0).poll_shutdown(cx)
		}
	}

	#[async_trait]
	impl TransportStream for Pipe {
		fn stream_id(&self) -> u64 {
			0
		}

		async fn finish(&mut self) -> std::io::Result<()> {
			tokio::io::AsyncWriteExt::shutdown(&mut self.0).await
		}
	}

	/// Reads a request of `length` bytes of which one comes after each of `gaps`, and no other
	/// ever, in a stream's task of `lifecycle`. Returns what came of it and when.
	async fn read_bytes_that_come(
		lifecycle: &ServerLifecycle,
		length: u32,
		gaps: Vec<u64>,
	) -> (std::io::Result<usize>, std::time::Duration) {
		let (mut peer, served) = tokio::io::duplex(64);
		let sending = tokio::spawn(async move {
			for gap in gaps {
				tokio::time::sleep(std::time::Duration::from_millis(gap)).await;
				let _ = tokio::io::AsyncWriteExt::write_all(&mut peer, &[7]).await;
			}
			std::future::pending::<()>().await;
		});
		let header = crate::schema::FrameHeader {
			magic: crate::network::core::HRFT_MAGIC,
			version: 1,
			msg_type: 0,
			flags: 0,
			stream_id: 0,
			meta_len: length,
			arrow_len: 0,
			trailing_len: 0,
		};
		let work = lifecycle
			.inner
			.open
			.lock()
			.unwrap()
			.values()
			.next()
			.cloned();
		let (pool, mut stream) = (BufPool::new(8, 1024), Pipe(served));
		let asked = tokio::time::Instant::now();
		let read = super::STREAM_WORK
			.scope(
				work.expect("a stream is open"),
				super::read_request_frame(&mut stream, &pool, header),
			)
			.await;
		sending.abort();
		(read.map(|frame| frame.meta.len()), asked.elapsed())
	}

	/// DC-415 and DC-416: until the drain begins a request is waited for without a limit. From
	/// then on it is given up a second after its last byte, and not while it still arrives.
	#[tokio::test(start_paused = true)]
	async fn a_drain_ends_a_request_that_stopped_arriving_and_not_a_slow_one() {
		let hundredths = |elapsed: std::time::Duration| elapsed.as_millis() / 10;
		let lifecycle = ServerLifecycle::new();
		let _stream = lifecycle.try_track_open("data_node 1".to_owned()).unwrap();
		let (read, after) = read_bytes_that_come(&lifecycle, 1, vec![200_000]).await;
		assert_eq!((read.unwrap(), hundredths(after)), (1, 20_000));
		let drain = async {
			tokio::time::sleep(std::time::Duration::from_secs(50)).await;
			lifecycle.begin_drain();
		};
		let ((read, after), ()) =
			tokio::join!(read_bytes_that_come(&lifecycle, 2, vec![100]), drain);
		assert_eq!(read.unwrap_err().kind(), ErrorKind::ConnectionAborted);
		assert_eq!(hundredths(after), 5_100, "a second after the drain began");
		let (read, after) = read_bytes_that_come(&lifecycle, 10, vec![900; 10]).await;
		assert_eq!(read.expect("a request that still arrives is taken"), 10);
		assert_eq!(hundredths(after), 900);
		let (read, after) = read_bytes_that_come(&lifecycle, 10, vec![900; 3]).await;
		assert_eq!(read.unwrap_err().kind(), ErrorKind::ConnectionAborted);
		assert_eq!(hundredths(after), 370, "a second after the last byte");
	}

	/// DC-416: late in a drain a request that still arrives is given up, and no other is read,
	/// also when it is there already.
	#[tokio::test(start_paused = true)]
	async fn unread_requests_end_late_in_a_drain() {
		let lifecycle = ServerLifecycle::new();
		let _stream = lifecycle.try_track_open("data_node 1".to_owned()).unwrap();
		lifecycle.begin_drain();
		let (read, _) = read_bytes_that_come(&lifecycle, 0, vec![]).await;
		assert_eq!(read.expect("premise: nothing of it is missing"), 0);
		let end = async {
			tokio::time::sleep(std::time::Duration::from_secs(5)).await;
			lifecycle.end_unread_requests();
		};
		let ((read, after), ()) =
			tokio::join!(read_bytes_that_come(&lifecycle, 20, vec![900; 20]), end);
		assert_eq!(read.unwrap_err().kind(), ErrorKind::ConnectionAborted);
		assert_eq!(after.as_millis() / 10, 500);
		let (read, after) = read_bytes_that_come(&lifecycle, 0, vec![]).await;
		assert_eq!(read.unwrap_err().kind(), ErrorKind::ConnectionAborted);
		assert_eq!(after.as_millis(), 0);
	}

	fn material() -> crate::network::tls::TlsMaterial {
		let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/pki");
		crate::network::tls::TlsMaterial::load(
			root.join("server.crt"),
			root.join("server.key"),
			root.join("ca.crt"),
		)
		.unwrap()
	}

	/// The work in flight while a handshake is stuck, and how long the drain waits for it.
	async fn drains_beside_a_stuck_handshake(lifecycle: ServerLifecycle) {
		use std::time::Duration;
		tokio::time::timeout(Duration::from_secs(10), async {
			while lifecycle.in_flight() == 0 {
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		})
		.await
		.expect("premise: the handshake has begun");
		tokio::time::sleep(Duration::from_millis(300)).await;
		let open = lifecycle.open_work();
		assert!(
			open.len() == 1 && open[0].starts_with("no request read, connection 127.0.0.1:"),
			"premise: it is stuck: {open:?}"
		);
		lifecycle.begin_drain();
		tokio::time::timeout(Duration::from_secs(1), lifecycle.wait_for_quiescence())
			.await
			.unwrap_or_else(|_| panic!("held by {:?}", lifecycle.open_work()));
	}

	/// DC-415: the client's first datagram arrives and no other ever does.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_stuck_quic_handshake_does_not_hold_the_drain() {
		let bound = "127.0.0.1:0".parse().unwrap();
		let server = crate::network::quic_transport::endpoint_from_tls(&material(), bound).unwrap();
		let address = server.local_addr().unwrap();
		let lifecycle = ServerLifecycle::new();
		let _serving = tokio::spawn(super::serve_with_admission(
			server,
			Arc::new(super::UnroutedService),
			BufPool::new(8, 1024),
			lifecycle.clone(),
			ServerAdmissionConfig::default(),
			"cluster.local",
			None,
			None,
		));
		let relay = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let client = crate::network::quic_transport::endpoint_from_tls(&material(), bound).unwrap();
		let _connecting = client
			.connect(relay.local_addr().unwrap(), "node-1.cluster.local")
			.unwrap();
		let mut datagram = [0; 2048];
		let length = relay.recv(&mut datagram).await.unwrap();
		relay.send_to(&datagram[..length], address).await.unwrap();
		drains_beside_a_stuck_handshake(lifecycle).await;
	}

	/// DC-415: a peer that connects and says nothing.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_stuck_tls_handshake_does_not_hold_the_drain() {
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let address = listener.local_addr().unwrap();
		let config = crate::network::tls::rustls_server_config(&material()).unwrap();
		let lifecycle = ServerLifecycle::new();
		let _serving = tokio::spawn(super::serve_tcp_tls(
			listener,
			tokio_rustls::TlsAcceptor::from(Arc::new(config)),
			Arc::new(super::UnroutedService),
			BufPool::new(8, 1024),
			lifecycle.clone(),
			"cluster.local",
		));
		let _peer = tokio::net::TcpStream::connect(address).await.unwrap();
		drains_beside_a_stuck_handshake(lifecycle).await;
	}

	/// ADR 0160: once the drain has begun the count only falls.
	#[test]
	fn nothing_is_admitted_once_the_drain_has_begun() {
		let lifecycle = ServerLifecycle::new();
		let request = lifecycle.try_track_request().unwrap();
		let stream = lifecycle.try_track_open("data_node 1".to_owned()).unwrap();
		lifecycle.begin_drain();
		assert!(lifecycle.try_track_request().is_err());
		assert!(lifecycle.try_track_open("data_node 2".to_owned()).is_none());
		assert_eq!(lifecycle.in_flight(), 2);
		let open = lifecycle.open_work();
		assert_eq!(open.len(), 1, "{open:?}");
		assert!(
			open[0].starts_with("no request read, data_node 1, "),
			"{open:?}"
		);
		drop((request, stream));
		assert_eq!(lifecycle.in_flight(), 0);
		assert!(lifecycle.open_work().is_empty());
	}

	/// A connection whose stream arrives together with the drain, a moment after it.
	struct AcceptsAfterTheDrain {
		inner: FakeConnection,
		lifecycle: ServerLifecycle,
	}

	#[async_trait]
	impl TransportConnection for AcceptsAfterTheDrain {
		async fn open_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
			self.inner.open_bi().await
		}

		async fn accept_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
			self.lifecycle.begin_drain();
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

	#[tokio::test]
	async fn a_stream_that_arrives_after_the_drain_is_not_served() {
		let remote = NodeId {
			id: 93,
			_reserved: 0,
		};
		let lifecycle = ServerLifecycle::new();
		let stream = Box::new(FakeStream::new(Arc::default())) as Box<dyn TransportStream>;
		let connection = Arc::new(AcceptsAfterTheDrain {
			inner: FakeConnection::new(remote, ActorIdentity::data_node(remote), [stream]),
			lifecycle: lifecycle.clone(),
		});
		let service = Arc::new(BlockingStreamService {
			started: Arc::new(Notify::new()),
			release: Arc::new(Notify::new()),
			calls: AtomicUsize::new(0),
		});
		let admission = AdmissionController::new(ServerAdmissionConfig::default());
		let connection_admission = admission.try_acquire_connection_for_peer(None).unwrap();
		handle_connection(
			connection.clone(),
			service.clone(),
			BufPool::new(8, 1024),
			lifecycle.clone(),
			admission,
			connection_admission,
		)
		.await
		.unwrap();
		tokio::task::yield_now().await;
		assert!(connection.is_closed(), "the control: the stream was taken");
		assert_eq!(lifecycle.in_flight(), 0);
		assert_eq!(service.calls.load(Ordering::SeqCst), 0);
	}
}
