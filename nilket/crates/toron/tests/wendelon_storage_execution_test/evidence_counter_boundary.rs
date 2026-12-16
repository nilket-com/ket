//! An embedder's logical store calls must still match the historical trace,
//! readback and query results after removal of Toron's database adapter.
use super::*;
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[path = "../support/fixture_file.rs"]
mod fixture_file;
use fixture_file::{FixtureFile, Outcome, hex};

const KEY_MATRIX: &str = "behaviour/counter_key_matrix.txt";
const WINDOW_KEY_PREFIX: &str = "optimizer_evidence/window/";
/// The key matrix writes its window keys for this window and the one before it.
const MATRIX_CURRENT_WINDOW: &str = "1000";
const MATRIX_PREVIOUS_WINDOW: &str = "999";
/// `OPTIMIZER_EVIDENCE_WINDOW_BUCKET` in runtime_evidence.rs.
const WINDOW_BUCKET_SECS: u64 = 60;
const ROLLOVER_RETRIES: u32 = 3;

/// The run's segments, in order: the corpus queries, then the historical flushes and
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
const REFRESH_CASES: [&str; 4] = [
	"refresh_report",
	"result.0.star_query",
	"result.1.probe_linearity_query",
	"result.2.demoted_star_query",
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

fn matrix_key_count() -> usize {
	MATRIX_FAMILIES.iter().map(|(_, size)| size).sum()
}
struct CounterKeys {
	/// `(name, key)`, sorted by name.
	keys: Vec<(String, Vec<u8>)>,
	names_by_key: HashMap<Vec<u8>, String>,
}

impl CounterKeys {
	fn for_window(matrix: &[(String, String, String)], window: u64) -> Self {
		let mut keys = Vec::new();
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
			keys.push((name, key));
		}
		let expected: BTreeMap<&str, usize> = MATRIX_FAMILIES.into_iter().collect();
		assert_eq!(sizes, expected, "the key matrix's families and their sizes");
		keys.sort();
		let mut names_by_key = HashMap::new();
		for (name, key) in &keys {
			assert!(
				names_by_key.insert(key.clone(), name.clone()).is_none(),
				"duplicate key {name}"
			);
		}
		Self { keys, names_by_key }
	}
	fn names(&self) -> BTreeSet<&str> {
		self.keys.iter().map(|(name, _)| name.as_str()).collect()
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

/// The evidence window now, computed as runtime_evidence.rs computes it.
fn current_window() -> u64 {
	let now = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or(Duration::ZERO);
	now.as_secs() / WINDOW_BUCKET_SECS
}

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

fn result_digest(batch: &RecordBatch) -> String {
	let digest = canonical_arrow_ipc_digest(std::slice::from_ref(batch), SortPolicy::FullRowLex)
		.expect("digest a query result");
	let digest = hex(&digest.get());
	let rows = batch.num_rows();
	format!("digest={digest} rows={rows}")
}

#[derive(Clone, Debug)]
enum StoreCall {
	Add { key: Vec<u8>, delta: u64 },
	Read { key: Vec<u8> },
}

#[derive(Default)]
struct RecordingStoreState {
	refusals: Option<usize>,
	tracing: bool,
	trace: Vec<StoreCall>,
	counters: BTreeMap<Vec<u8>, u64>,
}

impl RecordingStoreState {
	fn check_available(&mut self) -> Result<(), toron::binder::EvidenceStoreError> {
		if let Some(count) = &mut self.refusals {
			*count += 1;
			return Err(toron::binder::EvidenceStoreError::Other {
				detail: REFUSAL.into(),
			});
		}
		Ok(())
	}
}

/// Counters in memory: an add returns the value after it, and a counter never added to
/// reads as absent, as a fresh Wendelon node answers.
#[derive(Default)]
pub(super) struct RecordingStore {
	state: Mutex<RecordingStoreState>,
}

impl RecordingStore {
	fn refused_calls(&self) -> usize {
		self.state.lock().unwrap().refusals.unwrap()
	}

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
		state.check_available()?;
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
		state.check_available()?;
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

	// The historical flush order.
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

// The historical fixture calls each refused request a "frame". At the Rust
// interface one request is one store call. No wire protocol runs here.
const REFUSAL: &str = "evidence counter frame refused: backend unavailable";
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

fn all_ok(cases: &[&'static str]) -> Vec<(&'static str, Outcome)> {
	cases.iter().map(|case| (*case, Outcome::Ok)).collect()
}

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
	/// Store calls refused up to the previous status case.
	refused_before: usize,
}

impl Observations {
	fn record(&mut self, case: &'static str, value: String) {
		self.entries.push((case, value));
	}

	/// A status case: the store calls refused since the previous status case, then the
	/// evidence status.
	fn record_status(
		&mut self,
		case: &'static str,
		recorder: &RecordingStore,
		status: &EvidenceStatus,
	) {
		let refused_now = recorder.refused_calls();
		let refused = refused_now - self.refused_before;
		self.refused_before = refused_now;
		let status = status.render();
		self.record(case, format!("refused_frames={refused} {status}"));
	}
}

async fn unavailable_run() -> Vec<(&'static str, String)> {
	let recorder = Arc::new(RecordingStore::default());
	let (catalog, storage) = durable_star_fixture().await;
	let runtime_evidence = bound_optimizer_evidence(&recorder).await;
	recorder.state.lock().unwrap().refusals = Some(0);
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

	// The historical flush order.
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

	let refused = recorder.refused_calls();
	assert!(
		refused > 0,
		"no store call was refused; status {status:?}; {report:?}; {runtime_evidence:?}"
	);
	assert!(
		report.failed && report.refreshed_keys == 0,
		"the refresh must fail at its first, refused read: {report:?}; status {status:?}; \
		 {refused} calls refused"
	);
	assert!(
		status.mode == "degraded"
			&& status.state == "stale"
			&& status.refresh_failures == 1
			&& status.last_error.as_deref() == Some(REFUSAL),
		"the refused flushes must leave the evidence degraded, and the refused refresh must \
		 leave it stale with the refusal as its last error: status {status:?}; {report:?}; \
		 {refused} calls refused; {runtime_evidence:?}"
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
		let observed = unavailable_run().await;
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

#[tokio::test]
async fn local_diagnostics_are_shared_within_a_daemon_and_reset_on_restart() {
	let (catalog, storage) = durable_star_fixture().await;
	let handle = Arc::new(OptimizerRuntimeEvidence::local_only());
	let writer = durable_star_coordinator(catalog.clone(), storage.clone(), handle.clone(), 1);
	let readout = durable_star_coordinator(catalog.clone(), storage.clone(), handle, 0);
	let other = durable_star_coordinator(
		catalog,
		storage,
		Arc::new(OptimizerRuntimeEvidence::local_only()),
		0,
	);

	execute_star_query(&writer).await;
	assert!(optimizer_runtime_verdict_count(&readout).await > 0);
	assert_eq!(optimizer_runtime_verdict_count(&other).await, 0);
	let status = evidence_status(&readout).await;
	assert_eq!(status.mode, "local_only");
	assert_eq!(status.state, "ok");
	assert_eq!(status.pending_deltas, 0);
}
