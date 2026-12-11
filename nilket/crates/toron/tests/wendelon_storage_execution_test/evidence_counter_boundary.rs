//! The evidence counter boundary: every durable counter call the optimizer evidence makes
//! through the Wendelon client, recorded at the transport and pinned in fixture files under
//! `tests/fixtures/behaviour/`.
//!
//! A recording `TransportProvider` wraps the live fixture's simulated transport. When the
//! client finishes a stream, the recorder parses the HRFT request frame the stream carried
//! and keeps counter adds (write id, key, delta) and counter reads (key identity). A retried
//! add carries the same write id; it is recorded once and its retries are counted
//! separately. The same wrapper can refuse every counter frame with an io error, which
//! stands in for an unavailable backend.
//!
//! Key names come from the key matrix another test pins
//! (`behaviour/counter_key_matrix.txt`). Its window keys are written for windows 1000 and
//! 999; they are expanded here for the current window W and for W-1, and the recorded names
//! carry the literal `W` and `W-1`. An identity outside the expanded matrix fails the test.
//!
//! A run stays inside one evidence window: the window is read before and after it, and a
//! rollover discards the attempt and starts again from a fresh node, evidence handle and
//! recorder, up to three times.
use super::*;

use std::collections::BTreeSet;
use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::LargeBinaryArray;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use wendelon::network::core::HRFT_MAGIC;
use wendelon::network::server::HrftService;
use wendelon::network::tls::ActorIdentity;
use wendelon::network::transport::{TransportConnection, TransportStream};
use wendelon::schema::{
	CounterAddRequestMeta, CounterReadRequestMeta, FrameHeader, Identity, MsgType, NodeId,
};

#[path = "../support/fixture_file.rs"]
mod fixture_file;

use fixture_file::{FixtureFile, Outcome, hex, read_fixture};

const KEY_MATRIX: &str = "behaviour/counter_key_matrix.txt";
const WINDOW_KEY_PREFIX: &str = "optimizer_evidence/window/";
/// The key matrix writes its window keys for this window and the one before it.
const MATRIX_CURRENT_WINDOW: &str = "1000";
const MATRIX_PREVIOUS_WINDOW: &str = "999";
/// `OPTIMIZER_EVIDENCE_WINDOW_BUCKET` in runtime_evidence.rs.
const WINDOW_BUCKET_SECS: u64 = 60;
const ROLLOVER_RETRIES: u32 = 3;
const HEADER_LEN: usize = std::mem::size_of::<FrameHeader>();
const REFUSAL: &str = "evidence counter frame refused: backend unavailable";

const TRACED_NODE_ID: u32 = 7480;
const UNAVAILABLE_NODE_ID: u32 = 7490;

/// The run's segments, in order: the corpus queries, then the daemon loop's flushes and
/// its refresh. Each segment's calls are one trace case, `trace.N.<segment>`.
const SEGMENTS: [&str; 7] = [
	"star_query",
	"probe_linearity_query",
	"demoted_star_query",
	"flush_decisions",
	"flush_probe_linearity",
	"flush_windows",
	"refresh",
];

const TRACE_CASES: [&str; 8] = [
	"retries",
	"trace.0.star_query",
	"trace.1.probe_linearity_query",
	"trace.2.demoted_star_query",
	"trace.3.flush_decisions",
	"trace.4.flush_probe_linearity",
	"trace.5.flush_windows",
	"trace.6.refresh",
];

/// The corpus queries, in order; `result.N.<query>` names their digests.
const QUERIES: [&str; 3] = ["star_query", "probe_linearity_query", "demoted_star_query"];

const REFRESH_CASES: [&str; 4] = [
	"refresh_report",
	"result.0.star_query",
	"result.1.probe_linearity_query",
	"result.2.demoted_star_query",
];

const UNAVAILABLE_CASES: [&str; 14] = [
	"information_schema.decisions_flat_star_reordered_native",
	"information_schema.probe_linearity_hash_fallback_non_broadcast_join",
	"information_schema.verdicts_flat_star",
	"information_schema.verdicts_flat_star_demoted",
	"information_schema.verdicts_flat_star_over_eager",
	"refresh_report",
	"result.0.star_query",
	"result.1.probe_linearity_query",
	"result.2.demoted_star_query",
	"status.0.after_corpus",
	"status.1.after_flush_decisions",
	"status.2.after_flush_probe_linearity",
	"status.3.after_flush_windows",
	"status.4.after_refresh",
];

/// The key matrix's evidence families and sizes, as its pinning test declares them
/// (`counter_key_matrix_is_pinned_as_strings` in runtime_evidence.rs). The `prefix.*`
/// cases name no counter.
const MATRIX_FAMILIES: [(&str, usize); 4] = [
	("verdict", 80),
	("decision", 140),
	("probe_linearity", 14),
	("window", 468),
];

/// The families the corpus adds to. The star query measures a verdict, flushed inline,
/// and records a reorder decision; the demoted query measures a demoted verdict; the
/// hash-fallback plan records a probe-linearity fence; and every verdict, decision and
/// fence also accrues a window counter.
const EXERCISED_FAMILIES: [&str; 4] = ["verdict", "decision", "probe_linearity", "window"];

fn all_ok(cases: &[&'static str]) -> Vec<(&'static str, Outcome)> {
	cases.iter().map(|case| (*case, Outcome::Ok)).collect()
}

fn matrix_key_count() -> usize {
	MATRIX_FAMILIES.iter().map(|(_, size)| size).sum()
}

// ---------------------------------------------------------------------------
// The recorder
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum CounterCall {
	Add {
		/// `(client_uuid, sequence_no)`: the part of the write id a retry repeats.
		write_id: ([u8; 16], u64),
		key: Vec<u8>,
		delta: u64,
		retries: u32,
	},
	Read {
		identity: Identity,
	},
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum RecordingMode {
	/// Calls pass through unrecorded (fixture setup).
	#[default]
	Idle,
	/// Calls go into the trace.
	Tracing,
	/// The trace is closed; calls go into a separate log.
	Sealed,
}

#[derive(Default)]
struct RecorderState {
	mode: RecordingMode,
	refusing: bool,
	trace: Vec<CounterCall>,
	after_seal: Vec<CounterCall>,
	refused_frames: usize,
}

#[derive(Default)]
struct CounterRecorder {
	state: Mutex<RecorderState>,
}

impl CounterRecorder {
	fn start_trace(&self) {
		let mut state = self.state.lock().expect("recorder lock");
		assert_eq!(state.mode, RecordingMode::Idle, "the trace starts once");
		state.mode = RecordingMode::Tracing;
	}

	fn seal(&self) {
		let mut state = self.state.lock().expect("recorder lock");
		assert_eq!(
			state.mode,
			RecordingMode::Tracing,
			"only an open trace seals"
		);
		state.mode = RecordingMode::Sealed;
	}

	fn refuse_counter_frames(&self) {
		self.state.lock().expect("recorder lock").refusing = true;
	}

	/// The calls traced since the previous call to this method.
	fn take_trace(&self) -> Vec<CounterCall> {
		std::mem::take(&mut self.state.lock().expect("recorder lock").trace)
	}

	fn after_seal(&self) -> Vec<CounterCall> {
		self.state.lock().expect("recorder lock").after_seal.clone()
	}

	fn refused_frames(&self) -> usize {
		self.state.lock().expect("recorder lock").refused_frames
	}

	/// Whether a write of `buf`, after the `sent` bytes already on the stream, completes the
	/// header of a counter frame while counter frames are refused. A refused frame never
	/// reaches the node.
	fn refuses(&self, sent: &[u8], buf: &[u8]) -> bool {
		if sent.len() >= HEADER_LEN || sent.len() + buf.len() < HEADER_LEN {
			return false;
		}
		let mut head = sent.to_vec();
		head.extend_from_slice(&buf[..HEADER_LEN - sent.len()]);
		if counter_msg_type(&head).is_none() {
			return false;
		}
		let mut state = self.state.lock().expect("recorder lock");
		if !state.refusing {
			return false;
		}
		state.refused_frames += 1;
		true
	}

	/// Record the request a stream carried, if it is a counter frame.
	fn observe(&self, sent: &[u8]) {
		let Some(call) = parse_counter_request(sent) else {
			return;
		};
		let mut guard = self.state.lock().expect("recorder lock");
		let state = &mut *guard;
		let mode = state.mode;
		let log = match mode {
			RecordingMode::Idle => return,
			RecordingMode::Tracing => &mut state.trace,
			RecordingMode::Sealed => &mut state.after_seal,
		};
		if let CounterCall::Add { write_id, .. } = &call {
			for recorded in log.iter_mut() {
				if let CounterCall::Add {
					write_id: recorded_id,
					retries,
					..
				} = recorded && recorded_id == write_id
				{
					*retries += 1;
					return;
				}
			}
		}
		log.push(call);
	}
}

/// The message type of a counter request header; `None` for any other frame.
fn counter_msg_type(head: &[u8]) -> Option<u8> {
	let header: FrameHeader = bytemuck::pod_read_unaligned(&head[..HEADER_LEN]);
	let counter = header.msg_type == MsgType::COUNTER_ADD_REQ.0
		|| header.msg_type == MsgType::COUNTER_READ_REQ.0;
	if header.magic == HRFT_MAGIC && counter {
		Some(header.msg_type)
	} else {
		None
	}
}

/// Parse one request frame, `[FrameHeader][meta][arrow?][trailing?]` (wendelon
/// network/core.rs). A counter add carries `CounterAddRequestMeta` and its key as a one-row
/// LargeBinary Arrow batch; a counter read carries `CounterReadRequestMeta` alone.
fn parse_counter_request(sent: &[u8]) -> Option<CounterCall> {
	if sent.len() < HEADER_LEN {
		return None;
	}
	let msg_type = counter_msg_type(sent)?;
	let header: FrameHeader = bytemuck::pod_read_unaligned(&sent[..HEADER_LEN]);
	let meta_end = HEADER_LEN + header.meta_len as usize;
	let arrow_end = meta_end + header.arrow_len as usize;
	let frame_end = arrow_end + header.trailing_len as usize;
	assert_eq!(sent.len(), frame_end, "a counter request is one frame");
	let meta = &sent[HEADER_LEN..meta_end];
	if msg_type == MsgType::COUNTER_READ_REQ.0 {
		let meta: CounterReadRequestMeta = bytemuck::pod_read_unaligned(meta);
		return Some(CounterCall::Read {
			identity: meta.key_identity,
		});
	}
	let meta: CounterAddRequestMeta = bytemuck::pod_read_unaligned(meta);
	let batch = wendelon::network::ipc::wire_decode_batch(&sent[meta_end..arrow_end])
		.expect("decode the counter add key batch");
	let keys = batch
		.column(0)
		.as_any()
		.downcast_ref::<LargeBinaryArray>()
		.expect("the counter add key is LargeBinary");
	assert_eq!(keys.len(), 1, "a counter add carries one key");
	let key = keys.value(0).to_vec();
	assert_eq!(
		key.len(),
		meta.key_len as usize,
		"key_len is the key's length"
	);
	assert_eq!(
		Client::counter_identity_for_key(&key),
		meta.key_identity,
		"the add's identity is its key's counter identity"
	);
	Some(CounterCall::Add {
		write_id: (meta.write_id.client_uuid, meta.write_id.sequence_no),
		key,
		delta: meta.delta,
		retries: 0,
	})
}

struct RecordingProvider {
	inner: Arc<dyn TransportProvider>,
	recorder: Arc<CounterRecorder>,
}

// Neither this provider nor the simulated one caches sessions, so `discard` keeps the
// trait's no-op default.
#[async_trait::async_trait]
impl TransportProvider for RecordingProvider {
	async fn connect(
		&self,
		target: NodeId,
		address: &str,
	) -> std::io::Result<Arc<dyn TransportConnection>> {
		let inner = self.inner.connect(target, address).await?;
		Ok(Arc::new(RecordingConnection {
			inner,
			recorder: Arc::clone(&self.recorder),
		}))
	}

	fn withdraw_local(
		&self,
		node_id: NodeId,
		address: &str,
		service: &Arc<dyn HrftService>,
	) -> std::io::Result<()> {
		self.inner.withdraw_local(node_id, address, service)
	}

	fn publish_local(
		&self,
		node_id: NodeId,
		address: &str,
		service: Arc<dyn HrftService>,
	) -> std::io::Result<()> {
		self.inner.publish_local(node_id, address, service)
	}
}

struct RecordingConnection {
	inner: Arc<dyn TransportConnection>,
	recorder: Arc<CounterRecorder>,
}

#[async_trait::async_trait]
impl TransportConnection for RecordingConnection {
	async fn open_bi(&self) -> std::io::Result<Box<dyn TransportStream>> {
		let inner = self.inner.open_bi().await?;
		Ok(Box::new(RecordingStream {
			inner,
			sent: Vec::new(),
			recorder: Arc::clone(&self.recorder),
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

struct RecordingStream {
	inner: Box<dyn TransportStream>,
	/// Every byte the client wrote on this stream: one request frame.
	sent: Vec<u8>,
	recorder: Arc<CounterRecorder>,
}

impl AsyncRead for RecordingStream {
	fn poll_read(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		let this = self.get_mut();
		Pin::new(&mut *this.inner).poll_read(cx, buf)
	}
}

impl AsyncWrite for RecordingStream {
	fn poll_write(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		let this = self.get_mut();
		if this.recorder.refuses(&this.sent, buf) {
			let refusal = std::io::Error::new(std::io::ErrorKind::ConnectionReset, REFUSAL);
			return Poll::Ready(Err(refusal));
		}
		let polled = Pin::new(&mut *this.inner).poll_write(cx, buf);
		if let Poll::Ready(Ok(written)) = &polled {
			this.sent.extend_from_slice(&buf[..*written]);
		}
		polled
	}

	fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		let this = self.get_mut();
		Pin::new(&mut *this.inner).poll_flush(cx)
	}

	fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		let this = self.get_mut();
		Pin::new(&mut *this.inner).poll_shutdown(cx)
	}
}

#[async_trait::async_trait]
impl TransportStream for RecordingStream {
	fn stream_id(&self) -> u64 {
		self.inner.stream_id()
	}

	/// The client finishes a stream once its request frame is written.
	async fn finish(&mut self) -> std::io::Result<()> {
		self.recorder.observe(&self.sent);
		self.inner.finish().await
	}

	async fn reject(&mut self) -> std::io::Result<()> {
		self.inner.reject().await
	}
}

impl LiveWendelonFixture {
	/// `start`, with the client's transport wrapped by `recorder`.
	async fn start_recorded(node_id: u32, recorder: Arc<CounterRecorder>) -> Self {
		let serial_permit = live_wendelon_fixture_semaphore()
			.clone()
			.acquire_owned()
			.await
			.expect("live Wendelon fixture semaphore open");
		let data_dir = std::env::temp_dir().join(format!(
			"toron-wendelon-live-{node_id}-{}",
			rand::random::<u64>()
		));
		std::fs::create_dir_all(&data_dir).expect("create Wendelon data dir");
		let address = format!("sim://node-{node_id}");
		let node = WendelonNode::bootstrap_single_node(NodeBootstrapConfig::dev(
			node_id,
			data_dir.clone(),
			address.clone(),
		))
		.await
		.expect("bootstrap Wendelon node");
		wait_for_single_node_leader(&node).await;
		create_live_tenant(&node, LIVE_TENANT).await;
		node.data_server
			.refresh_leases_once(&node.ring, &*node.clock, 60_000)
			.await;

		let pool = BufPool::new(64, 8 * 1024 * 1024);
		let network = Arc::new(SimulatedTransportNetwork::default());
		let client_node = wendelon::schema::NodeId {
			id: node_id + 10_000,
			_reserved: 0,
		};
		let simulated: Arc<dyn TransportProvider> = Arc::new(SimulatedTransportProvider::new(
			client_node,
			network,
			pool,
			TransportTier::QuicIoUring,
		));
		simulated
			.publish_local(node.local_node, &address, node.service.clone())
			.expect("publish simulated Wendelon service");
		let provider: Arc<dyn TransportProvider> = Arc::new(RecordingProvider {
			inner: simulated,
			recorder,
		});
		let snapshot = single_node_snapshot(node_id, address);
		let mut providers = HashMap::new();
		providers.insert(TransportTier::QuicIoUring, provider);
		let inner = wendelon::client::WendelonClient::new(wendelon::client::WendelonClientConfig {
			local_tiers: TransportTierSet::empty().with(TransportTier::QuicIoUring),
			providers,
			bootstrap: snapshot.clone(),
			topology: Arc::new(StaticTopologySource::new(snapshot)),
			pool_max_retained: 64,
			pool_max_cap_bytes: 8 * 1024 * 1024,
		});
		let client = Arc::new(Client::from_inner(inner.clone()));

		Self {
			node,
			client,
			inner,
			data_dir,
			_serial_permit: serial_permit,
		}
	}
}

// ---------------------------------------------------------------------------
// Key names
// ---------------------------------------------------------------------------

/// The key matrix expanded for one window: every key with its name and family, and the
/// maps from a recorded key or identity back to its name.
struct CounterKeys {
	/// `(name, key)`, sorted by name.
	keys: Vec<(String, Vec<u8>)>,
	names_by_key: HashMap<Vec<u8>, String>,
	names_by_identity: HashMap<Identity, String>,
	families_by_key: HashMap<Vec<u8>, String>,
}

impl CounterKeys {
	fn for_window(matrix: &[(String, String, String)], window: u64) -> Self {
		let mut keys = Vec::new();
		let mut families_by_key = HashMap::new();
		let mut sizes = BTreeMap::new();
		for (case, outcome, value) in matrix {
			assert_eq!(outcome, "ok", "key matrix case {case} is not ok");
			let family = case
				.split_once('.')
				.map_or(case.as_str(), |(family, _)| family);
			let (name, key) = match family {
				"prefix" => continue,
				"verdict" | "decision" | "probe_linearity" => {
					(value.clone(), value.clone().into_bytes())
				}
				"window" => window_key(value, window),
				other => panic!("key matrix case {case} has the unknown family {other}"),
			};
			*sizes.entry(family).or_insert(0_usize) += 1;
			families_by_key.insert(key.clone(), family.to_string());
			keys.push((name, key));
		}
		let expected: BTreeMap<&str, usize> = MATRIX_FAMILIES.into_iter().collect();
		assert_eq!(sizes, expected, "the key matrix's families and their sizes");
		keys.sort();
		let mut names_by_key = HashMap::new();
		let mut names_by_identity = HashMap::new();
		for (name, key) in &keys {
			let identity = Client::counter_identity_for_key(key);
			assert!(
				names_by_key.insert(key.clone(), name.clone()).is_none(),
				"the key {name} appears twice in the matrix"
			);
			assert!(
				names_by_identity.insert(identity, name.clone()).is_none(),
				"two matrix keys share the identity of {name}"
			);
		}
		Self {
			keys,
			names_by_key,
			names_by_identity,
			families_by_key,
		}
	}

	fn names(&self) -> BTreeSet<&str> {
		self.keys.iter().map(|(name, _)| name.as_str()).collect()
	}

	fn name_of_add(&self, key: &[u8]) -> &str {
		let Some(name) = self.names_by_key.get(key) else {
			let key = String::from_utf8_lossy(key);
			panic!("a counter add of {key:?} is outside the key matrix");
		};
		name
	}

	fn family_of_add(&self, key: &[u8]) -> &str {
		self.name_of_add(key);
		&self.families_by_key[key]
	}

	fn name_of_read(&self, identity: &Identity) -> &str {
		let Some(name) = self.names_by_identity.get(identity) else {
			panic!("a counter read of {identity:?} is outside the key matrix");
		};
		name
	}

	fn render(&self, call: &CounterCall) -> String {
		match call {
			CounterCall::Add { key, delta, .. } => {
				format!("add {} {delta}", self.name_of_add(key))
			}
			CounterCall::Read { identity } => format!("read {}", self.name_of_read(identity)),
		}
	}
}

/// A matrix window key, written for window 1000 or 999, as `(name, key)` for `window` or the
/// window before it. The name writes the window as `W` or `W-1`.
fn window_key(matrix_key: &str, window: u64) -> (String, Vec<u8>) {
	let rest = matrix_key
		.strip_prefix(WINDOW_KEY_PREFIX)
		.unwrap_or_else(|| panic!("the window key {matrix_key} lacks the window prefix"));
	let (matrix_window, suffix) = rest
		.split_once('/')
		.unwrap_or_else(|| panic!("the window key {matrix_key} lacks a window id"));
	let (label, actual) = match matrix_window {
		MATRIX_CURRENT_WINDOW => ("W", window),
		MATRIX_PREVIOUS_WINDOW => ("W-1", window - 1),
		other => panic!("the window key {matrix_key} names the unexpected window {other}"),
	};
	let name = format!("{WINDOW_KEY_PREFIX}{label}/{suffix}");
	let key = format!("{WINDOW_KEY_PREFIX}{actual}/{suffix}");
	(name, key.into_bytes())
}

fn key_matrix() -> Vec<(String, String, String)> {
	read_fixture(
		env!("CARGO_MANIFEST_DIR"),
		env!("CARGO_PKG_NAME"),
		KEY_MATRIX,
	)
}

/// The evidence window now, computed as runtime_evidence.rs computes it.
fn current_window() -> u64 {
	let now = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or(Duration::ZERO);
	now.as_secs() / WINDOW_BUCKET_SECS
}

/// The names of the reads among `calls`, in order.
fn read_names<'a>(keys: &'a CounterKeys, calls: &[CounterCall]) -> Vec<&'a str> {
	calls
		.iter()
		.filter_map(|call| match call {
			CounterCall::Read { identity } => Some(keys.name_of_read(identity)),
			CounterCall::Add { .. } => None,
		})
		.collect()
}

/// Assert that `observed` names every matrix key exactly once and nothing else.
fn assert_covers_matrix(what: &str, keys: &CounterKeys, observed: &[&str]) {
	let expected = keys.names();
	let seen: BTreeSet<&str> = observed.iter().copied().collect();
	let missing: Vec<&str> = expected.difference(&seen).copied().collect();
	let extra: Vec<&str> = seen.difference(&expected).copied().collect();
	assert!(
		missing.is_empty() && extra.is_empty() && observed.len() == expected.len(),
		"{what} must name each of the {} matrix keys once: {} observed, missing {missing:?}, \
		 extra {extra:?}",
		expected.len(),
		observed.len()
	);
}

/// Assert that the trace is not empty and adds to every family the corpus exercises.
fn assert_exercised_families(keys: &CounterKeys, segments: &[Vec<CounterCall>]) {
	let trace = render_trace(keys, segments);
	assert!(
		segments.iter().any(|calls| !calls.is_empty()),
		"the trace is empty: {trace}"
	);
	let mut adds: BTreeMap<&str, usize> = BTreeMap::new();
	for call in segments.iter().flatten() {
		if let CounterCall::Add { key, .. } = call {
			*adds.entry(keys.family_of_add(key)).or_insert(0) += 1;
		}
	}
	let missing: Vec<&str> = EXERCISED_FAMILIES
		.iter()
		.copied()
		.filter(|family| !adds.contains_key(family))
		.collect();
	assert!(
		missing.is_empty(),
		"the trace adds to no {missing:?} counter; adds per family {adds:?}; trace: {trace}"
	);
}

// ---------------------------------------------------------------------------
// Readouts
// ---------------------------------------------------------------------------

fn result_digest(batch: &RecordBatch) -> String {
	let digest = canonical_arrow_ipc_digest(std::slice::from_ref(batch), SortPolicy::FullRowLex)
		.expect("digest a query result");
	let digest = hex(&digest.get());
	let rows = batch.num_rows();
	format!("digest={digest} rows={rows}")
}

/// The evidence handle `durable_optimizer_runtime_evidence` builds, with the same binding,
/// whose setup refresh must read every matrix key. The failure message carries the whole
/// report and the handle's status.
async fn setup_runtime_evidence(fixture: &LiveWendelonFixture) -> Arc<OptimizerRuntimeEvidence> {
	let evidence = OptimizerRuntimeEvidence::with_wendelon(DurableEvidenceBinding::new(
		Arc::clone(&fixture.client),
		LIVE_TENANT,
		Duration::from_secs(1),
	));
	let report = evidence.refresh_durable_cache().await;
	assert!(
		!report.failed && report.refreshed_keys == matrix_key_count(),
		"the setup refresh must read all {} matrix keys: {report:?}; {evidence:?}",
		matrix_key_count()
	);
	evidence
}

/// The one row of `information_schema.optimizer_evidence_status`.
#[derive(Debug)]
struct EvidenceStatus {
	mode: String,
	state: String,
	pending_deltas: i64,
	dropped_deltas: i64,
	ambiguous_deltas: i64,
	refresh_failures: i64,
	last_error: Option<String>,
}

impl EvidenceStatus {
	fn render(&self) -> String {
		let last_error = self.last_error.as_deref().unwrap_or("none");
		format!(
			"mode={} state={} pending_deltas={} dropped_deltas={} ambiguous_deltas={} \
			 refresh_failures={} last_error={last_error}",
			self.mode,
			self.state,
			self.pending_deltas,
			self.dropped_deltas,
			self.ambiguous_deltas,
			self.refresh_failures
		)
	}
}

async fn evidence_status(coordinator: &QueryCoordinator) -> EvidenceStatus {
	let plan = toron::sql_planner::SqlPlanner::new()
		.plan("SELECT * FROM information_schema.optimizer_evidence_status")
		.expect("plan optimizer evidence status query");
	let batch = execute_single_coordinator_batch(coordinator, &plan).await;
	assert_eq!(batch.num_rows(), 1, "the evidence status is one row");
	let errors = batch
		.column(6)
		.as_any()
		.downcast_ref::<StringArray>()
		.expect("last_error is Utf8");
	EvidenceStatus {
		mode: string_column_values(&batch, 0)[0].clone(),
		state: string_column_values(&batch, 1)[0].clone(),
		pending_deltas: int64_column_values(&batch, 2)[0],
		dropped_deltas: int64_column_values(&batch, 3)[0],
		ambiguous_deltas: int64_column_values(&batch, 4)[0],
		refresh_failures: int64_column_values(&batch, 5)[0],
		last_error: (!errors.is_null(0)).then(|| errors.value(0).to_string()),
	}
}

/// The unavailable run's cases, in the order they are observed.
#[derive(Default)]
struct Observations {
	entries: Vec<(&'static str, String)>,
	/// Counter frames refused up to the previous status case.
	refused_before: usize,
}

impl Observations {
	fn record(&mut self, case: &'static str, value: String) {
		self.entries.push((case, value));
	}

	/// A status case: the counter frames refused since the previous status case, then the
	/// evidence status.
	fn record_status(
		&mut self,
		case: &'static str,
		recorder: &CounterRecorder,
		status: &EvidenceStatus,
	) {
		let refused_now = recorder.refused_frames();
		let refused = refused_now - self.refused_before;
		self.refused_before = refused_now;
		let status = status.render();
		self.record(case, format!("refused_frames={refused} {status}"));
	}
}

fn render_calls(keys: &CounterKeys, calls: &[CounterCall]) -> String {
	if calls.is_empty() {
		return "none".to_string();
	}
	calls
		.iter()
		.map(|call| keys.render(call))
		.collect::<Vec<_>>()
		.join("; ")
}

fn render_trace(keys: &CounterKeys, segments: &[Vec<CounterCall>]) -> String {
	SEGMENTS
		.iter()
		.zip(segments)
		.map(|(segment, calls)| format!("{segment}: {}", render_calls(keys, calls)))
		.collect::<Vec<_>>()
		.join(" | ")
}

/// Each retried add as `segment#position=retries`, or `none`.
fn render_retries(segments: &[Vec<CounterCall>]) -> String {
	let mut retried = Vec::new();
	for (segment, calls) in SEGMENTS.iter().zip(segments) {
		for (position, call) in calls.iter().enumerate() {
			if let CounterCall::Add { retries, .. } = call
				&& *retries > 0
			{
				retried.push(format!("{segment}#{position}={retries}"));
			}
		}
	}
	if retried.is_empty() {
		"none".to_string()
	} else {
		retried.join("; ")
	}
}

// ---------------------------------------------------------------------------
// The traced run
// ---------------------------------------------------------------------------

struct TracedRun {
	/// One entry per `SEGMENTS` entry, in order.
	segments: Vec<Vec<CounterCall>>,
	/// `(name, value)` for every matrix key, in the order of `CounterKeys::keys`.
	readback: Vec<(String, Option<u64>)>,
	refresh_report: String,
	/// One digest per `QUERIES` entry, in order.
	results: Vec<String>,
}

/// One healthy run in `window`, or `None` when the window rolled over during it. The
/// assertions that map counters to matrix names run only once the window is known to hold.
async fn traced_run(node_id: u32, keys: &CounterKeys, window: u64) -> Option<TracedRun> {
	let recorder = Arc::new(CounterRecorder::default());
	let fixture = LiveWendelonFixture::start_recorded(node_id, Arc::clone(&recorder)).await;
	let (catalog, storage) = durable_star_fixture().await;
	// The setup refresh is asserted inside and is not traced.
	let runtime_evidence = setup_runtime_evidence(&fixture).await;
	recorder.start_trace();
	let coordinator = durable_star_coordinator(catalog, storage, Arc::clone(&runtime_evidence), 1);

	let mut segments = Vec::new();
	let star = execute_star_query(&coordinator).await;
	segments.push(recorder.take_trace());
	let probe = execute_single_coordinator_batch(
		&coordinator,
		&durable_probe_linearity_hash_fallback_plan(),
	)
	.await;
	segments.push(recorder.take_trace());
	let demoted = execute_demoted_star_query(&coordinator).await;
	segments.push(recorder.take_trace());
	let results = vec![
		result_digest(&star),
		result_digest(&probe),
		result_digest(&demoted),
	];

	// The daemon loop's order.
	runtime_evidence.flush_decision_deltas().await;
	segments.push(recorder.take_trace());
	runtime_evidence.flush_probe_linearity_deltas().await;
	segments.push(recorder.take_trace());
	runtime_evidence.flush_window_deltas().await;
	segments.push(recorder.take_trace());
	let report = runtime_evidence.refresh_durable_cache().await;
	segments.push(recorder.take_trace());
	recorder.seal();

	let mut readback = Vec::with_capacity(keys.keys.len());
	let mut failures = Vec::new();
	for (name, key) in &keys.keys {
		match fixture.client.counter_read(LIVE_TENANT, key).await {
			Ok(value) => readback.push((name.clone(), value)),
			Err(error) => failures.push(format!("{name}: {error}")),
		}
	}
	let after_seal = recorder.after_seal();
	fixture.node.handles.abort();
	let _ = std::fs::remove_dir_all(&fixture.data_dir);
	if current_window() != window {
		return None;
	}

	assert_eq!(
		segments.len(),
		SEGMENTS.len(),
		"one trace entry per segment"
	);
	assert!(
		!report.failed && report.refreshed_keys == matrix_key_count(),
		"the corpus refresh must read all {} matrix keys: {report:?}; {runtime_evidence:?}",
		matrix_key_count()
	);
	let refresh_reads = read_names(keys, &segments[SEGMENTS.len() - 1]);
	assert_covers_matrix("the corpus refresh's reads", keys, &refresh_reads);
	assert_exercised_families(keys, &segments);
	assert!(
		failures.is_empty(),
		"the sealed readback must read every matrix key: {failures:?}"
	);
	let adds = after_seal
		.iter()
		.filter(|call| matches!(call, CounterCall::Add { .. }))
		.count();
	assert_eq!(
		adds, 0,
		"nothing adds to a counter after the trace is sealed"
	);
	let wire_reads = read_names(keys, &after_seal);
	assert_covers_matrix("the readback's reads on the wire", keys, &wire_reads);
	let names: Vec<&str> = readback.iter().map(|(name, _)| name.as_str()).collect();
	assert_covers_matrix("the readback", keys, &names);

	Some(TracedRun {
		segments,
		readback,
		refresh_report: format!("{report:?}"),
		results,
	})
}

#[tokio::test]
async fn evidence_counter_trace_readback_and_refresh() {
	// Every case is declared before the run, from static inputs: the segment and query
	// lists, and the key matrix, whose names do not depend on the window.
	for (position, segment) in SEGMENTS.iter().enumerate() {
		let case = format!("trace.{position}.{segment}");
		assert_eq!(TRACE_CASES[position + 1], case, "trace case {position}");
	}
	for (position, query) in QUERIES.iter().enumerate() {
		let case = format!("result.{position}.{query}");
		assert_eq!(REFRESH_CASES[position + 1], case, "refresh case {position}");
	}
	let matrix = key_matrix();
	let declared_keys = CounterKeys::for_window(&matrix, current_window());
	let readback_cases: Vec<(&str, Outcome)> = declared_keys
		.keys
		.iter()
		.map(|(name, _)| (name.as_str(), Outcome::Ok))
		.collect();
	let mut trace = FixtureFile::new(
		env!("CARGO_MANIFEST_DIR"),
		env!("CARGO_PKG_NAME"),
		"behaviour/counter_trace.txt",
		&all_ok(&TRACE_CASES),
	);
	let mut readback = FixtureFile::new(
		env!("CARGO_MANIFEST_DIR"),
		env!("CARGO_PKG_NAME"),
		"behaviour/counter_readback.txt",
		&readback_cases,
	);
	let mut refresh = FixtureFile::new(
		env!("CARGO_MANIFEST_DIR"),
		env!("CARGO_PKG_NAME"),
		"behaviour/counter_refresh.txt",
		&all_ok(&REFRESH_CASES),
	);

	let mut attempt = 0;
	let (keys, run) = loop {
		let window = current_window();
		let keys = CounterKeys::for_window(&matrix, window);
		if let Some(run) = traced_run(TRACED_NODE_ID + attempt, &keys, window).await {
			break (keys, run);
		}
		assert!(
			attempt < ROLLOVER_RETRIES,
			"the evidence window rolled over in every one of {} attempts",
			attempt + 1
		);
		attempt += 1;
	};
	assert_eq!(
		keys.names(),
		declared_keys.names(),
		"the matrix names do not depend on the window"
	);

	trace.ok(TRACE_CASES[0], render_retries(&run.segments));
	for (position, calls) in run.segments.iter().enumerate() {
		trace.ok(TRACE_CASES[position + 1], render_calls(&keys, calls));
	}
	trace.finish();

	for (name, value) in &run.readback {
		let value = match value {
			Some(value) => format!("some({value})"),
			None => "none".to_string(),
		};
		readback.ok(name, value);
	}
	readback.finish();

	refresh.ok(REFRESH_CASES[0], &run.refresh_report);
	for (position, digest) in run.results.iter().enumerate() {
		refresh.ok(REFRESH_CASES[position + 1], digest);
	}
	refresh.finish();
}

// ---------------------------------------------------------------------------
// The unavailable backend
// ---------------------------------------------------------------------------

async fn unavailable_run(node_id: u32) -> Vec<(&'static str, String)> {
	let recorder = Arc::new(CounterRecorder::default());
	let fixture = LiveWendelonFixture::start_recorded(node_id, Arc::clone(&recorder)).await;
	let (catalog, storage) = durable_star_fixture().await;
	// The setup refresh runs against the healthy backend and is asserted inside.
	let runtime_evidence = setup_runtime_evidence(&fixture).await;
	recorder.refuse_counter_frames();
	let coordinator = durable_star_coordinator(
		Arc::clone(&catalog),
		Arc::clone(&storage),
		Arc::clone(&runtime_evidence),
		1,
	);
	// Readouts go through a coordinator that measures nothing, so they add no evidence.
	let readout = durable_star_coordinator(catalog, storage, Arc::clone(&runtime_evidence), 0);
	let mut observed = Observations::default();

	let star = execute_star_query(&coordinator).await;
	observed.record("result.0.star_query", result_digest(&star));
	let probe = execute_single_coordinator_batch(
		&coordinator,
		&durable_probe_linearity_hash_fallback_plan(),
	)
	.await;
	observed.record("result.1.probe_linearity_query", result_digest(&probe));
	let demoted = execute_demoted_star_query(&coordinator).await;
	observed.record("result.2.demoted_star_query", result_digest(&demoted));
	let status = evidence_status(&readout).await;
	observed.record_status("status.0.after_corpus", &recorder, &status);

	// The daemon loop's order.
	runtime_evidence.flush_decision_deltas().await;
	let status = evidence_status(&readout).await;
	observed.record_status("status.1.after_flush_decisions", &recorder, &status);
	runtime_evidence.flush_probe_linearity_deltas().await;
	let status = evidence_status(&readout).await;
	observed.record_status("status.2.after_flush_probe_linearity", &recorder, &status);
	runtime_evidence.flush_window_deltas().await;
	let status = evidence_status(&readout).await;
	observed.record_status("status.3.after_flush_windows", &recorder, &status);
	let report = runtime_evidence.refresh_durable_cache().await;
	let status = evidence_status(&readout).await;

	let refused = recorder.refused_frames();
	assert!(
		refused > 0,
		"no counter frame was refused; status {status:?}; {report:?}; {runtime_evidence:?}"
	);
	assert!(
		report.failed && report.refreshed_keys == 0,
		"the refresh must fail at its first, refused read: {report:?}; status {status:?}; \
		 {refused} frames refused"
	);
	assert!(
		status.mode == "degraded"
			&& status.state == "stale"
			&& status.refresh_failures == 1
			&& status.last_error.as_deref() == Some(REFUSAL),
		"the refused flushes must leave the evidence degraded, and the refused refresh must \
		 leave it stale with the refusal as its last error: status {status:?}; {report:?}; \
		 {refused} frames refused; {runtime_evidence:?}"
	);
	observed.record_status("status.4.after_refresh", &recorder, &status);
	observed.record("refresh_report", format!("{report:?}"));

	let decisions = optimizer_decision_count(&readout).await;
	let case = "information_schema.decisions_flat_star_reordered_native";
	observed.record(case, decisions.to_string());
	let (recent, lifetime) =
		optimizer_probe_linearity_fence_counts(&readout, "hash_fallback", "non_broadcast_join")
			.await;
	let case = "information_schema.probe_linearity_hash_fallback_non_broadcast_join";
	observed.record(case, format!("recent={recent} lifetime={lifetime}"));
	let flat_star = optimizer_runtime_flat_star_verdict_count(&readout).await;
	let case = "information_schema.verdicts_flat_star";
	observed.record(case, flat_star.to_string());
	let demoted =
		optimizer_runtime_flat_star_verdict_count_by_provenance(&readout, "demoted").await;
	let case = "information_schema.verdicts_flat_star_demoted";
	observed.record(case, demoted.to_string());
	let over_eager = optimizer_runtime_verdict_count(&readout).await;
	let case = "information_schema.verdicts_flat_star_over_eager";
	observed.record(case, over_eager.to_string());

	fixture.node.handles.abort();
	let _ = std::fs::remove_dir_all(&fixture.data_dir);
	observed.entries
}

#[tokio::test]
async fn evidence_counters_with_an_unavailable_backend() {
	// Declared before the run, from the static case list.
	let mut fixture = FixtureFile::new(
		env!("CARGO_MANIFEST_DIR"),
		env!("CARGO_PKG_NAME"),
		"behaviour/counter_unavailable.txt",
		&all_ok(&UNAVAILABLE_CASES),
	);

	let mut attempt = 0;
	let observed = loop {
		let window = current_window();
		let observed = unavailable_run(UNAVAILABLE_NODE_ID + attempt).await;
		if current_window() == window {
			break observed;
		}
		assert!(
			attempt < ROLLOVER_RETRIES,
			"the evidence window rolled over in every one of {} attempts",
			attempt + 1
		);
		attempt += 1;
	};

	for (case, value) in observed {
		fixture.ok(case, value);
	}
	fixture.finish();
}

// ---------------------------------------------------------------------------
// The evidence store seam
// ---------------------------------------------------------------------------
//
// The same corpus, segments and window discipline, with the evidence bound to a recording
// in-memory `EvidenceStore` instead of the Wendelon client. Its logical calls must equal
// the committed transport trace case by case (the `retries` case is transport-only), its
// final counters the committed readback, and its refresh and results the committed
// refresh file. The committed files are read straight from the source tree and nothing
// is written, so the capture command that runs this module keeps one writer.

#[derive(Clone, Debug)]
enum StoreCall {
	Add { key: Vec<u8>, delta: u64 },
	Read { key: Vec<u8> },
}

#[derive(Default)]
struct RecordingStoreState {
	tracing: bool,
	trace: Vec<StoreCall>,
	counters: BTreeMap<Vec<u8>, u64>,
}

/// Counters in memory: an add returns the value after it, and a counter never added to
/// reads as absent, as a fresh Wendelon node answers.
#[derive(Default)]
struct RecordingStore {
	state: Mutex<RecordingStoreState>,
}

impl RecordingStore {
	fn start_trace(&self) {
		self.state.lock().expect("recording store").tracing = true;
	}

	fn take_trace(&self) -> Vec<StoreCall> {
		std::mem::take(&mut self.state.lock().expect("recording store").trace)
	}

	fn counter(&self, key: &[u8]) -> Option<u64> {
		self.state
			.lock()
			.expect("recording store")
			.counters
			.get(key)
			.copied()
	}
}

#[async_trait::async_trait]
impl toron::binder::EvidenceStore for RecordingStore {
	async fn counter_fetch_add(
		&self,
		key: &[u8],
		delta: u64,
	) -> Result<u64, toron::binder::EvidenceStoreError> {
		let mut state = self.state.lock().expect("recording store");
		let counter = state.counters.entry(key.to_vec()).or_insert(0);
		*counter += delta;
		let value = *counter;
		if state.tracing {
			state.trace.push(StoreCall::Add {
				key: key.to_vec(),
				delta,
			});
		}
		Ok(value)
	}

	async fn counter_read(
		&self,
		key: &[u8],
	) -> Result<Option<u64>, toron::binder::EvidenceStoreError> {
		let mut state = self.state.lock().expect("recording store");
		if state.tracing {
			state.trace.push(StoreCall::Read { key: key.to_vec() });
		}
		Ok(state.counters.get(key).copied())
	}
}

fn store_key_name<'a>(keys: &'a CounterKeys, key: &[u8]) -> &'a str {
	let Some(name) = keys.names_by_key.get(key) else {
		let key = String::from_utf8_lossy(key);
		panic!("an evidence store call on {key:?} is outside the key matrix");
	};
	name
}

/// The calls as the transport trace renders them.
fn render_store_calls(keys: &CounterKeys, calls: &[StoreCall]) -> String {
	if calls.is_empty() {
		return "none".to_string();
	}
	calls
		.iter()
		.map(|call| match call {
			StoreCall::Add { key, delta } => format!("add {} {delta}", store_key_name(keys, key)),
			StoreCall::Read { key } => format!("read {}", store_key_name(keys, key)),
		})
		.collect::<Vec<_>>()
		.join("; ")
}

/// A committed fixture file's `(case, outcome, value)` lines, read from the source tree
/// whatever `NILKET_FIXTURE_CAPTURE_DIR` says.
fn committed_fixture(relative: &str) -> Vec<(String, String, String)> {
	let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
		.join("tests/fixtures")
		.join(relative);
	let text = std::fs::read_to_string(&file)
		.unwrap_or_else(|error| panic!("read committed fixture {file:?}: {error}"));
	text.lines()
		.map(|line| {
			let mut fields = line.splitn(3, '\t');
			let case = fields.next().expect("case field").to_string();
			let outcome = fields
				.next()
				.unwrap_or_else(|| panic!("outcome in {line:?}"));
			let value = fields.next().unwrap_or_else(|| panic!("value in {line:?}"));
			(case, outcome.to_string(), committed_unescape(value))
		})
		.collect()
}

/// The fixture files' value escaping, undone as `read_fixture` undoes it.
fn committed_unescape(value: &str) -> String {
	let mut out = String::with_capacity(value.len());
	let mut chars = value.chars();
	while let Some(ch) = chars.next() {
		if ch != '\\' {
			out.push(ch);
			continue;
		}
		match chars.next() {
			Some('\\') => out.push('\\'),
			Some('t') => out.push('\t'),
			Some('n') => out.push('\n'),
			Some('r') => out.push('\r'),
			other => panic!("bad escape \\{other:?} in {value:?}"),
		}
	}
	out
}

/// `case -> value`, requiring every case to be `ok`.
fn committed_ok_values(relative: &str) -> BTreeMap<String, String> {
	committed_fixture(relative)
		.into_iter()
		.map(|(case, outcome, value)| {
			assert_eq!(outcome, "ok", "{relative} case {case} is not ok");
			(case, value)
		})
		.collect()
}

struct StoreRun {
	/// One entry per `SEGMENTS` entry, in order.
	segments: Vec<Vec<StoreCall>>,
	/// `(name, value)` for every matrix key, in the order of `CounterKeys::keys`.
	readback: Vec<(String, Option<u64>)>,
	refresh_report: String,
	/// One digest per `QUERIES` entry, in order.
	results: Vec<String>,
}

/// One run through the recording store in `window`, or `None` when the window rolled over
/// during it.
async fn store_run(keys: &CounterKeys, window: u64) -> Option<StoreRun> {
	let store = Arc::new(RecordingStore::default());
	let (catalog, storage) = durable_star_fixture().await;
	let runtime_evidence =
		OptimizerRuntimeEvidence::with_store(toron::binder::EvidenceStoreBinding::new(
			Arc::clone(&store) as Arc<dyn toron::binder::EvidenceStore>,
			Duration::from_secs(1),
		));
	// The setup refresh is recorded apart from the corpus segments: once the window is known
	// to hold, its reads must name every matrix key once.
	store.start_trace();
	let report = runtime_evidence.refresh_durable_cache().await;
	assert!(
		!report.failed && report.refreshed_keys == matrix_key_count(),
		"the setup refresh must read all {} matrix keys: {report:?}; {runtime_evidence:?}",
		matrix_key_count()
	);
	let setup = store.take_trace();
	let coordinator = durable_star_coordinator(catalog, storage, Arc::clone(&runtime_evidence), 1);

	let mut segments = Vec::new();
	let star = execute_star_query(&coordinator).await;
	segments.push(store.take_trace());
	let probe = execute_single_coordinator_batch(
		&coordinator,
		&durable_probe_linearity_hash_fallback_plan(),
	)
	.await;
	segments.push(store.take_trace());
	let demoted = execute_demoted_star_query(&coordinator).await;
	segments.push(store.take_trace());
	let results = vec![
		result_digest(&star),
		result_digest(&probe),
		result_digest(&demoted),
	];

	// The daemon loop's order.
	runtime_evidence.flush_decision_deltas().await;
	segments.push(store.take_trace());
	runtime_evidence.flush_probe_linearity_deltas().await;
	segments.push(store.take_trace());
	runtime_evidence.flush_window_deltas().await;
	segments.push(store.take_trace());
	let report = runtime_evidence.refresh_durable_cache().await;
	segments.push(store.take_trace());

	let readback = keys
		.keys
		.iter()
		.map(|(name, key)| (name.clone(), store.counter(key)))
		.collect();
	if current_window() != window {
		return None;
	}
	assert_eq!(
		segments.len(),
		SEGMENTS.len(),
		"one trace entry per segment"
	);
	let setup_reads: Vec<&str> = setup
		.iter()
		.map(|call| match call {
			StoreCall::Read { key } => store_key_name(keys, key),
			StoreCall::Add { key, .. } => {
				panic!("the setup refresh adds to {}", store_key_name(keys, key))
			}
		})
		.collect();
	assert_covers_matrix("the setup refresh's reads", keys, &setup_reads);
	Some(StoreRun {
		segments,
		readback,
		refresh_report: format!("{report:?}"),
		results,
	})
}

#[tokio::test]
async fn evidence_store_sequence() {
	let matrix = committed_fixture(KEY_MATRIX);
	let trace = committed_ok_values("behaviour/counter_trace.txt");
	let readback = committed_ok_values("behaviour/counter_readback.txt");
	let refresh = committed_ok_values("behaviour/counter_refresh.txt");
	let trace_cases: Vec<&str> = trace.keys().map(String::as_str).collect();
	let mut declared: Vec<&str> = TRACE_CASES.to_vec();
	declared.sort();
	assert_eq!(trace_cases, declared, "the committed trace's cases");
	let refresh_cases: Vec<&str> = refresh.keys().map(String::as_str).collect();
	let mut declared: Vec<&str> = REFRESH_CASES.to_vec();
	declared.sort();
	assert_eq!(refresh_cases, declared, "the committed refresh's cases");

	let mut attempt = 0;
	let (keys, run) = loop {
		let window = current_window();
		let keys = CounterKeys::for_window(&matrix, window);
		if let Some(run) = store_run(&keys, window).await {
			break (keys, run);
		}
		assert!(
			attempt < ROLLOVER_RETRIES,
			"the evidence window rolled over in every one of {} attempts",
			attempt + 1
		);
		attempt += 1;
	};

	// The `retries` case (TRACE_CASES[0]) counts transport resends: not compared here.
	for (position, calls) in run.segments.iter().enumerate() {
		let case = TRACE_CASES[position + 1];
		assert_eq!(
			render_store_calls(&keys, calls),
			trace[case],
			"the evidence store's calls in {case}"
		);
	}

	let names: Vec<&str> = run.readback.iter().map(|(name, _)| name.as_str()).collect();
	assert_covers_matrix("the recording store's readback", &keys, &names);
	assert_eq!(
		readback.len(),
		run.readback.len(),
		"the committed readback names every matrix key"
	);
	for (name, value) in &run.readback {
		let value = match value {
			Some(value) => format!("some({value})"),
			None => "none".to_string(),
		};
		assert_eq!(
			Some(&value),
			readback.get(name),
			"the recording store's final value of {name}"
		);
	}

	assert_eq!(
		run.refresh_report, refresh[REFRESH_CASES[0]],
		"the refresh report"
	);
	for (position, digest) in run.results.iter().enumerate() {
		let case = REFRESH_CASES[position + 1];
		assert_eq!(digest, &refresh[case], "{case}");
	}
}
