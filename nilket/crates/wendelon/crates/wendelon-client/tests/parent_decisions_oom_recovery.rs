//! Recovery of a one-voter ParentDecisions store: after the store's daemon ends, the SAME store
//! reopened must serve every acknowledged write that its certified retention floor still
//! covers, and hide every governed row strictly below that floor.
//!
//! The pieces, all real processes and the public client:
//! - a fresh disposable profile from `nilket local init --decision-authority parent-decisions`,
//!   with one key added before the first boot (`[cluster] parent_decisions_retention_window_secs`)
//!   and never changed again;
//! - the profile's real `nilket wendelon <config>` role, started by this driver INSIDE a memory
//!   cgroup leaf of its own (the experiment runner's entry helper enters the leaf before the
//!   daemon's program is executed). The driver, its journal and the control stay outside it;
//! - one replica, no peer: nothing can answer for the store or repair it;
//! - a journal file outside the store, synced record by record: each write's identity and
//!   payload digest BEFORE it is offered, its committed receipt (with the commit HLC) before it
//!   counts;
//! - an inheriting AppendOnly table (governed by the window) and a primary-key sentinel;
//! - after the reopen: readiness, ONE exact read, readiness. The first bracket whose two
//!   observations name the same live process, the same store, Ready and the same certificate
//!   gives the read's certified floor; `oracle::judge` decides from the journal and that floor.
//!
//! What this file runs unless told otherwise is the FAULT-FREE REHEARSAL: the daemon is stopped by SIGTERM and
//! exits by itself, which is a controlled orderly reopen and is labelled so. It validates the
//! credentials, the placement in the leaf, the certificate observation on the real JSON path,
//! the journal, the bracket and the read. It induces no memory fault and proves nothing about
//! one. The fault itself (the leaf's limit lowered under the live daemon; `fault.rs`) is
//! attempted only with `WENDELON_OOM_RECOVERY_FAULT=lowered-limit`, needs its own clearance, and
//! is exercised offline by `fault_controls.rs`.
//!
//! Two edits are made to the generated configuration before the first boot and none after: the
//! window, and the four generated loopback endpoints moved to free ports (they are fixed, and a
//! standing local deployment on the same machine may hold them).
//!
//! Run alone, inside a delegated cgroup scope, with the binaries named:
//! `systemd-run --user --scope -p Delegate=yes -- env WENDELON_SMOKE_NILKET_BIN=…
//! NILKET_EXPERIMENT_BIN=… WENDELON_OOM_RECOVERY_OUT=<fresh dir> <this test binary> --ignored
//! --exact a_one_voter_store_reopened_serves_what_its_floor_covers --nocapture`.
//! Only the memory controller is asked of the scope.
//!
//! Everything here is Linux: cgroup v2 files, `/proc`, process groups and signals. The default
//! controls need none of the host's services (no systemd journal, no cgroup); only the live
//! fault reads the host's kernel journal, and the probe of it is an explicit, ignored test.

#![cfg(target_os = "linux")]

#[path = "parent_decisions_oom_recovery/fault.rs"]
mod fault;
#[path = "parent_decisions_oom_recovery/fault_controls.rs"]
mod fault_controls;
#[path = "parent_decisions_oom_recovery/oracle.rs"]
mod oracle;
#[path = "parent_decisions_oom_recovery/oracle_controls.rs"]
mod oracle_controls;
#[path = "parent_decisions_oom_recovery/oracle_r1.rs"]
mod oracle_r1;
#[path = "parent_decisions_oom_recovery/outcome.rs"]
mod outcome;
#[path = "parent_decisions_oom_recovery/outcome_controls.rs"]
mod outcome_controls;

use std::io::{Read as _, Write as _};
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{Int64Array, LargeStringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use oracle::{Attempt, Certificate, Journal, Observed, ReadRow, Readiness, Table, Verdict};
use outcome::{Basis, Mode, Recovery, Run};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use wendelon::integration::compute::SchemaIntentId;
use wendelon::schema::{
	ClientWriteId, HybridTimestamp, LocalityPolicy, MultiRowLayoutDescriptor, PrimaryKeyDescriptor,
	RecordLayoutPolicy, RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
	TableSchemaDescriptor, TenantId,
};
use wendelon_client::{
	BootstrapPeer, Client, ClientConfig, ClientError, TableQueryOptions, TableSchemaUpdateRequest,
	TlsPaths, WriteOptions,
};

/// The local profile's tenant: its storage credential is confined to it.
const TENANT: u64 = 0;
const DOMAIN: &str = "cluster.local";
const NODE: u32 = 1;
/// The four loopback endpoints `local init` generates. They are fixed, and a standing local
/// deployment on the same machine may hold them, so the disposable profile is moved to free
/// ports before its first boot (the second and last declared edit of its configuration).
const GENERATED_ENDPOINTS: [(&str, u16); 4] = [
	("advertise_address", 7001),
	("health", 7431),
	("ready", 7432),
	("metrics", 7433),
];
/// The store's row-retention window, set once before the first boot.
const WINDOW_SECS: u64 = 120;
/// The leaf's memory limit in the rehearsal: far above what the daemon uses, so the rehearsal
/// induces no memory fault. Swap is off in the leaf.
const REHEARSAL_MEMORY_MAX: u64 = 4 << 30;
const READY_BOUND: Duration = Duration::from_secs(180);
const CALL_BOUND: Duration = Duration::from_secs(30);
const STOP_BOUND: Duration = Duration::from_secs(120);
/// How long the floor may take to pass the aged rows: the window, two age steps and a margin.
const AGE_BOUND: Duration = Duration::from_secs(WINDOW_SECS + 2 * (WINDOW_SECS / 4) + 60);
/// The bracket: at most this many attempts, and no later than this after the first.
const BRACKET_ATTEMPTS: usize = 5;
const BRACKET_BOUND: Duration = Duration::from_secs(60);
/// The one memory fault, declared here and nowhere else. It is attempted only when
/// `WENDELON_OOM_RECOVERY_FAULT=lowered-limit` is set; without it the run is the rehearsal.
/// The limit written to the daemon's leaf, and the bound on the write and on the wait for the
/// daemon's death together.
const FAULT_TARGET_LIMIT: u64 = 4 << 20;
const FAULT_BOUND: Duration = Duration::from_secs(60);
/// The bound on writing the original limits back.
const RESTORE_BOUND: Duration = Duration::from_secs(30);
/// What the leaf is created with, and what the fault restores before anything re-enters it.
const LEAF_SWAP_MAX: &str = "0";

fn named_binary(variable: &str) -> PathBuf {
	match std::env::var_os(variable) {
		Some(path) if !path.is_empty() => PathBuf::from(path),
		_ => panic!("{variable} is not set"),
	}
}

fn sha256_hex(bytes: &[u8]) -> String {
	Sha256::digest(bytes)
		.iter()
		.map(|byte| format!("{byte:02x}"))
		.collect()
}

fn unix_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64
}

/// The generated profile: where its configuration and credentials are. No secret is read here.
struct Profile {
	config: PathBuf,
	/// The daemon's data address and its ready listener, as moved, and all four for the record.
	data_address: String,
	ready_endpoint: String,
	endpoints: Vec<(String, String)>,
	operator_cert: PathBuf,
	operator_key: PathBuf,
	storage_cert: PathBuf,
	storage_key: PathBuf,
	node_ca: PathBuf,
}

/// `nilket local init` on a fresh directory, then the one declared edit: the retention window,
/// under `[cluster]`, before the store has ever started.
fn fresh_profile(nilket: &Path, root: &Path) -> Profile {
	let init = Command::new(nilket)
		.args(["local", "init", "--data-dir"])
		.arg(root)
		.args(["--decision-authority", "parent-decisions"])
		.stdin(Stdio::null())
		.output()
		.expect("run nilket local init");
	assert!(init.status.success(), "local init: {:?}", init.status);
	let config = root.join("config/wendelon.toml");
	let text = std::fs::read_to_string(&config).expect("the generated wendelon configuration");
	assert!(
		!text.contains("parent_decisions_retention_window_secs"),
		"the generated configuration already sets a window"
	);
	let anchor = "decision_authority = \"parent-decisions\"\n";
	assert_eq!(
		text.matches(anchor).count(),
		1,
		"the generated configuration names the authority once"
	);
	let edited = text.replacen(
		anchor,
		&format!("{anchor}parent_decisions_retention_window_secs = {WINDOW_SECS}\n"),
		1,
	);
	// Free loopback ports, held together while they are chosen so no two are the same. The
	// data address is QUIC, so its port is free for UDP too.
	let mut edited = edited;
	let mut moved = Vec::new();
	let mut held = Vec::new();
	for (key, generated) in GENERATED_ENDPOINTS {
		let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a free loopback port");
		let port = listener.local_addr().unwrap().port();
		let datagram =
			std::net::UdpSocket::bind(("127.0.0.1", port)).expect("the port is free for UDP");
		held.push((listener, datagram));
		let line = format!("{key} = \"127.0.0.1:{generated}\"\n");
		assert_eq!(
			edited.matches(&line).count(),
			1,
			"the generated configuration has one {key}"
		);
		edited = edited.replacen(&line, &format!("{key} = \"127.0.0.1:{port}\"\n"), 1);
		moved.push(format!("127.0.0.1:{port}"));
	}
	let distinct: std::collections::BTreeSet<&String> = moved.iter().collect();
	assert_eq!(distinct.len(), moved.len(), "four distinct ports");
	drop(held);
	assert!(
		!edited.contains("127.0.0.1:7"),
		"no generated endpoint is left"
	);
	std::fs::write(&config, edited).expect("write the declared edits into the configuration");
	let pki = root.join("pki");
	Profile {
		config,
		data_address: moved[0].clone(),
		ready_endpoint: moved[2].clone(),
		endpoints: GENERATED_ENDPOINTS
			.iter()
			.map(|(key, _)| (*key).to_owned())
			.zip(moved.iter().cloned())
			.collect(),
		operator_cert: pki.join("local-operator.crt"),
		operator_key: pki.join("local-operator.key"),
		storage_cert: pki.join("toron-storage.crt"),
		storage_key: pki.join("toron-storage.key"),
		node_ca: pki.join("node-ca.crt"),
	}
}

/// A bounded child command: its exit, its stdout and a line for the record.
fn bounded(mut command: Command, bound: Duration) -> (bool, String, String) {
	let mut child = command
		.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.expect("run a nilket command");
	let by = Instant::now() + bound;
	let status = loop {
		match child.try_wait().expect("wait for a nilket command") {
			Some(status) => break Some(status),
			None if Instant::now() >= by => {
				let _ = child.kill();
				let _ = child.wait();
				break None;
			}
			None => std::thread::sleep(Duration::from_millis(20)),
		}
	};
	let (mut stdout, mut stderr) = (String::new(), String::new());
	if let Some(mut pipe) = child.stdout.take() {
		let _ = pipe.read_to_string(&mut stdout);
	}
	if let Some(mut pipe) = child.stderr.take() {
		let _ = pipe.read_to_string(&mut stderr);
	}
	let raw = format!(
		"exit {status:?}; stdout: {}; stderr: {}",
		stdout.trim(),
		stderr.trim()
	);
	(status.is_some_and(|status| status.success()), stdout, raw)
}

/// `nilket wendelon inspect --json` against the ready listener, as the operator: whether it
/// answered Ready, and the body it passed through.
fn inspect(nilket: &Path, profile: &Profile) -> (bool, Option<Value>, String) {
	let mut command = Command::new(nilket);
	command
		.args([
			"wendelon",
			"inspect",
			"--endpoint",
			&profile.ready_endpoint,
			"--server-name",
		])
		.arg(format!("node-{NODE}.{DOMAIN}"))
		.arg("--cert")
		.arg(&profile.operator_cert)
		.arg("--key")
		.arg(&profile.operator_key)
		.arg("--ca")
		.arg(&profile.node_ca)
		.arg("--json");
	let (ready, stdout, raw) = bounded(command, CALL_BOUND);
	(ready, serde_json::from_str(stdout.trim()).ok(), raw)
}

/// The kernel's start time of a process (field 22 of its stat line), read with one read. With
/// the pid it names one process for as long as the machine is up.
fn start_time(pid: u32) -> Option<u64> {
	let mut file = std::fs::File::open(format!("/proc/{pid}/stat")).ok()?;
	let mut bytes = [0u8; 2048];
	let n = file.read(&mut bytes).ok()?;
	let text = std::str::from_utf8(&bytes[..n]).ok()?;
	// The command name is in parentheses and may hold anything; the fields follow its last `)`.
	let after = &text[text.rfind(')')? + 1..];
	after.split_whitespace().nth(19)?.parse().ok()
}

/// One readiness observation of the daemon `pid`, with the process's identity read on both
/// sides of the call: an answer taken while the process changed names no process.
fn observe(nilket: &Path, profile: &Profile, pid: u32) -> (Readiness, String) {
	let before = start_time(pid);
	let (ready, body, raw) = inspect(nilket, profile);
	let after = start_time(pid);
	let certificate = match body
		.as_ref()
		.and_then(|body| body.get("certified_generation"))
	{
		None => Observed::NotReported,
		Some(Value::Null) => Observed::NoCertificate,
		Some(pair) => match (
			pair.get("generation_id").and_then(Value::as_u64),
			pair.get("retention_floor_ms").and_then(Value::as_u64),
		) {
			(Some(generation_id), Some(retention_floor_ms)) => Observed::Certificate(Certificate {
				generation_id,
				retention_floor_ms,
			}),
			_ => Observed::NotReported,
		},
	};
	let readiness = Readiness {
		pid,
		// A process that is gone, or was replaced during the call, has no start time here.
		start_time: match (before, after) {
			(Some(a), Some(b)) if a == b => a,
			_ => 0,
		},
		ready: ready && before.is_some() && before == after,
		store: body
			.as_ref()
			.and_then(|body| body.get("store_incarnation"))
			.and_then(Value::as_str)
			.map(str::to_owned),
		certificate,
	};
	(readiness, raw)
}

fn readiness_json(readiness: &Readiness) -> Value {
	json!({
		"pid": readiness.pid,
		"start_time": readiness.start_time,
		"ready": readiness.ready,
		"store_incarnation": readiness.store,
		"certificate": match readiness.certificate {
			Observed::NotReported => json!("not reported"),
			Observed::NoCertificate => Value::Null,
			Observed::Certificate(certificate) => json!({
				"generation_id": certificate.generation_id,
				"retention_floor_ms": certificate.retention_floor_ms,
			}),
		},
	})
}

/// The journal: one JSON record a line, each synced before the driver goes on.
struct JournalFile {
	file: std::fs::File,
}

impl JournalFile {
	fn create(path: &Path) -> Self {
		Self {
			file: std::fs::File::options()
				.write(true)
				.create_new(true)
				.open(path)
				.expect("create the journal"),
		}
	}

	fn record(&mut self, record: Value) {
		let mut line = record.to_string();
		line.push('\n');
		self.file
			.write_all(line.as_bytes())
			.expect("append to the journal");
		self.file.sync_data().expect("sync the journal");
	}
}

fn governed_descriptor() -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x6f; 16]),
		1,
		"recovery",
		"governed_rows",
		&row_schema(),
		RowIdentityPolicy::AppendOnly,
		LocalityPolicy::default_table_spread(),
		RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn sentinel_descriptor() -> TableSchemaDescriptor {
	TableSchemaDescriptor::new(
		TableObjectId::new([0x70; 16]),
		1,
		"recovery",
		"sentinel_rows",
		&row_schema(),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::default_table_spread(),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn row_schema() -> Schema {
	Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("body", DataType::LargeUtf8, true),
	])
}

/// The body of row `id`: fixed by the id and this run's seed, so its digest can be journalled
/// before the row is offered.
fn body_of(seed: &str, id: i64) -> String {
	format!(
		"{seed}:{id}:{}",
		sha256_hex(format!("{seed}/{id}").as_bytes())
	)
}

fn payload_digest(id: i64, body: &str) -> String {
	sha256_hex(format!("{id}\n{body}").as_bytes())
}

async fn connect(profile: &Profile, cert: &Path, key: &Path) -> Client {
	try_connect(profile, cert, key)
		.await
		.unwrap_or_else(|why| panic!("{why}"))
}

async fn try_connect(profile: &Profile, cert: &Path, key: &Path) -> Result<Client, String> {
	let mut config = ClientConfig::new(
		"127.0.0.1:0".parse().unwrap(),
		vec![BootstrapPeer {
			node_id: NODE,
			address: profile.data_address.clone(),
		}],
		TlsPaths {
			cert_path: cert.to_path_buf(),
			key_path: key.to_path_buf(),
			ca_path: profile.node_ca.clone(),
		},
	);
	config.cluster_domain = DOMAIN.into();
	tokio::time::timeout(CALL_BOUND, Client::connect_quic(config))
		.await
		.map_err(|_| "the client did not connect within its bound".to_owned())?
		.map_err(|error| format!("the client: {error:?}"))
}

fn hlc_json(hlc: HybridTimestamp) -> Value {
	json!({"physical_ms": hlc.physical_ms, "logical": hlc.logical, "node_id": hlc.node_id})
}

/// One write of one row: journalled before it is offered, and its outcome journalled before
/// anything is concluded from it. Returns the commit HLC of a committed write.
async fn offer(
	client: &Client,
	journal: &mut JournalFile,
	seq: u64,
	table: Table,
	descriptor: &TableSchemaDescriptor,
	seed: &str,
	id: i64,
) -> Option<HybridTimestamp> {
	let body = body_of(seed, id);
	let operation = ClientWriteId {
		client_uuid: *uuid::Uuid::now_v7().as_bytes(),
		sequence_no: 0,
		idempotency_ttl_ms: 60_000,
		_pad: 0,
	};
	journal.record(json!({
		"kind": "offer", "seq": seq, "table": table.name(), "row_id": id,
		"payload_sha256": payload_digest(id, &body),
		"operation": {
			"client_uuid": operation.client_uuid.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
			"sequence_no": operation.sequence_no,
			"idempotency_ttl_ms": operation.idempotency_ttl_ms,
		},
		"offered_unix_ms": unix_ms(),
	}));
	let batch = RecordBatch::try_new(
		Arc::new(row_schema()),
		vec![
			Arc::new(Int64Array::from(vec![id])),
			Arc::new(LargeStringArray::from(vec![body.as_str()])),
		],
	)
	.unwrap();
	let options = WriteOptions {
		deadline: Some(Instant::now() + CALL_BOUND),
		operation_id: Some(operation),
		..WriteOptions::default()
	};
	let answer = tokio::time::timeout(
		CALL_BOUND + Duration::from_secs(5),
		client.table_write(TenantId::new(TENANT), descriptor, batch, options),
	)
	.await;
	match answer {
		Ok(Ok(receipt)) => {
			journal.record(json!({
				"kind": "committed", "seq": seq, "commit_hlc": hlc_json(receipt.commit_hlc),
				"log_index": receipt.log_index, "term": receipt.term, "epoch": receipt.epoch,
				"rows": receipt.rows, "duplicate": receipt.duplicate,
			}));
			Some(receipt.commit_hlc)
		}
		Ok(Err(ClientError::MutationStopped {
			status, knowledge, ..
		})) if status == wendelon::schema::WriteStatus::WRITE_REFUSED
			&& knowledge == wendelon::schema::MutationCommitKnowledge::KNOWN_NOT_COMMITTED =>
		{
			journal.record(json!({"kind": "refused", "seq": seq}));
			None
		}
		Ok(Err(error)) => {
			journal.record(json!({"kind": "unknown", "seq": seq, "error": format!("{error:?}")}));
			None
		}
		Err(_) => {
			journal.record(
				json!({"kind": "unknown", "seq": seq, "error": "no answer within the bound"}),
			);
			None
		}
	}
}

/// ONE LINEARIZABLE streamed scan of a table: its rows as (id, payload digest), and the
/// answer's own highest row HLC. An error or a missing answer is returned, not raised: after a
/// fault the caller has a record to keep whatever the read does.
async fn try_read_all(
	client: &Client,
	table: Table,
	descriptor: &TableSchemaDescriptor,
) -> Result<(Vec<ReadRow>, Option<oracle::Hlc>), String> {
	let options = TableQueryOptions {
		deadline: Some(Instant::now() + CALL_BOUND),
		..TableQueryOptions::default()
	};
	let result = tokio::time::timeout(
		CALL_BOUND + Duration::from_secs(5),
		client.table_query(TenantId::new(TENANT), descriptor, Vec::new(), options),
	)
	.await
	.map_err(|_| format!("the {} read had no answer within its bound", table.name()))?
	.map_err(|error| format!("the {} read: {error:?}", table.name()))?;
	let mut rows = Vec::new();
	for batch in &result.batches {
		let ids = batch
			.column_by_name("id")
			.and_then(|column| column.as_any().downcast_ref::<Int64Array>())
			.ok_or("the answer has no id column")?;
		let bodies = batch
			.column_by_name("body")
			.and_then(|column| column.as_any().downcast_ref::<LargeStringArray>())
			.ok_or("the answer has no body column")?;
		for at in 0..batch.num_rows() {
			rows.push(ReadRow {
				table,
				row_id: ids.value(at),
				payload_sha256: payload_digest(ids.value(at), bodies.value(at)),
			});
		}
	}
	if rows.len() as u64 != result.rows {
		return Err(format!(
			"the {} answer holds {} rows and says {}",
			table.name(),
			rows.len(),
			result.rows
		));
	}
	let highest = (!rows.is_empty()).then_some((
		result.value_hlc.physical_ms,
		result.value_hlc.logical,
		result.value_hlc.node_id,
	));
	Ok((rows, highest))
}

/// A memory cgroup leaf that holds the daemon and nothing else. Only the memory controller is
/// needed, and only it is asked of the delegated scope.
struct Leaf {
	path: PathBuf,
}

/// This process's cgroup directory.
fn own_cgroup() -> PathBuf {
	let text = std::fs::read_to_string("/proc/self/cgroup").expect("this process's cgroup");
	let path = text
		.lines()
		.find_map(|line| line.strip_prefix("0::"))
		.expect("a cgroup v2 entry");
	Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'))
}

impl Drop for Leaf {
	/// Teardown only: the owned leaf is removed once it is empty; a leaf that still holds a
	/// process, or cannot be removed, is reported and left for the scope's own bound.
	fn drop(&mut self) {
		if !self.path.exists() {
			return;
		}
		let left = std::fs::read_to_string(self.path.join("cgroup.procs")).unwrap_or_default();
		match std::fs::remove_dir(&self.path) {
			Ok(()) => {}
			Err(error) => eprintln!(
				"RECOVERY-REHEARSAL teardown: the leaf {} was not removed ({error}); processes left: {:?}",
				self.path.display(),
				left.split_whitespace().collect::<Vec<_>>()
			),
		}
	}
}

impl Leaf {
	/// Whether any of the leaf's own out-of-memory counters is above zero.
	fn oom_events(&self) -> Vec<String> {
		let mut seen = Vec::new();
		for file in ["memory.events", "memory.events.local"] {
			for line in self.file(file).lines() {
				if let Some((key, value)) = line.split_once(' ')
					&& matches!(key, "oom" | "oom_kill" | "oom_group_kill")
					&& value.trim() != "0"
				{
					seen.push(format!("{file} {key}={value}"));
				}
			}
		}
		seen
	}

	/// Takes over the delegated scope this driver was started in: the driver moves into a
	/// `driver` group of its own, the scope turns the memory controller on for its children,
	/// and the daemon's leaf is made beside the driver with its limit and no swap, each read
	/// back. The driver is never in the leaf.
	fn beside_the_driver(scope: &Path, memory_max: u64) -> Self {
		let write = |path: PathBuf, value: &str| {
			std::fs::write(&path, value)
				.unwrap_or_else(|error| panic!("writing {value:?} to {}: {error}", path.display()));
		};
		let driver = scope.join("driver");
		std::fs::create_dir(&driver).unwrap_or_else(|error| {
			panic!("this test needs a delegated scope of its own: {error}")
		});
		write(driver.join("cgroup.procs"), &std::process::id().to_string());
		let left =
			std::fs::read_to_string(scope.join("cgroup.procs")).expect("the scope's processes");
		assert!(
			left.trim().is_empty(),
			"the scope still holds processes: {left:?}"
		);
		write(scope.join("cgroup.subtree_control"), "+memory");
		let path = scope.join("wendelon");
		std::fs::create_dir(&path).expect("the daemon's leaf");
		write(path.join("memory.max"), &memory_max.to_string());
		write(path.join("memory.swap.max"), "0");
		let leaf = Self { path };
		assert_eq!(leaf.file("memory.max"), memory_max.to_string());
		assert_eq!(leaf.file("memory.swap.max"), "0");
		assert_eq!(leaf.file("memory.oom.group"), "0");
		assert_eq!(own_cgroup(), driver, "the driver is in its own group");
		leaf
	}

	fn file(&self, name: &str) -> String {
		std::fs::read_to_string(self.path.join(name))
			.unwrap_or_else(|error| panic!("reading the leaf's {name}: {error}"))
			.trim()
			.to_owned()
	}

	/// The leaf as the kernel names it in its records: from the cgroup root. (A fixture
	/// directory that is no cgroup is named by its own path.)
	fn kernel_path(&self) -> String {
		match self.path.strip_prefix("/sys/fs/cgroup") {
			Ok(below) => format!("/{}", below.display()),
			Err(_) => self.path.display().to_string(),
		}
	}

	fn local_counters(&self) -> Option<fault::Counters> {
		fault::Counters::parse(&self.file("memory.events.local"))
	}

	fn processes(&self) -> Vec<u32> {
		self.file("cgroup.procs")
			.split_whitespace()
			.map(|pid| pid.parse().expect("a process id"))
			.collect()
	}

	/// The leaf's own memory readings, now: its limit, charge and peak, and its event counters,
	/// both the hierarchical file and the leaf-local one.
	fn readings(&self) -> Value {
		let keyed = |name: &str| {
			let pairs: serde_json::Map<String, Value> = self
				.file(name)
				.lines()
				.filter_map(|line| {
					let (key, value) = line.split_once(' ')?;
					Some((key.to_owned(), json!(value.parse::<u64>().ok()?)))
				})
				.collect();
			Value::Object(pairs)
		};
		json!({
			"path": self.path.display().to_string(),
			"processes": self.processes(),
			"memory.max": self.file("memory.max"),
			"memory.swap.max": self.file("memory.swap.max"),
			"memory.current": self.file("memory.current"),
			"memory.peak": self.file("memory.peak"),
			"memory.stat": {"anon": keyed("memory.stat").get("anon"), "file": keyed("memory.stat").get("file")},
			"memory.events": keyed("memory.events"),
			"memory.events.local": keyed("memory.events.local"),
		})
	}

	fn wait_empty(&self, bound: Duration) -> usize {
		let by = Instant::now() + bound;
		loop {
			let left = self.processes().len();
			if left == 0 || Instant::now() >= by {
				return left;
			}
			std::thread::sleep(Duration::from_millis(20));
		}
	}
}

/// The daemon in its leaf.
struct Daemon {
	child: Child,
	pid: u32,
	start_time: u64,
}

impl Drop for Daemon {
	/// Teardown only: a daemon this driver started and that is still running when the driver
	/// gives up (a panic, an early failure) is ended and reaped, and that is said. This is never
	/// the fault and never the rehearsal's stop.
	fn drop(&mut self) {
		if matches!(self.child.try_wait(), Ok(None)) {
			eprintln!(
				"RECOVERY-REHEARSAL teardown: ending the owned daemon {} that was still running",
				self.pid
			);
			let _ = self.child.kill();
			let _ = self.child.wait();
		}
	}
}

impl Daemon {
	/// How the daemon ended, when it has: `exit=N` or `exit=signal-N`.
	fn exited(&mut self) -> Option<String> {
		let status = self.child.try_wait().expect("the daemon's status")?;
		Some(match (status.code(), status.signal()) {
			(Some(code), _) => format!("exit={code}"),
			(None, Some(signal)) => format!("exit=signal-{signal}"),
			(None, None) => "exit=unknown".to_owned(),
		})
	}
}

/// Starts the profile's real `nilket wendelon <config>` in the leaf through the experiment
/// runner's entry helper: the helper writes ITSELF into the leaf, records that, and only then
/// executes the daemon in its place, so the daemon's program never runs outside the leaf and
/// every page it allocates is charged there. The helper inherits nothing of the driver's
/// environment. The leaf must then hold exactly that one process.
fn start_daemon(
	leaf: &Leaf,
	runner: &Path,
	nilket: &Path,
	profile: &Profile,
	records: &Path,
	name: &str,
) -> Daemon {
	let scratch = records.join("tmp");
	std::fs::create_dir_all(&scratch).unwrap();
	let entered = records.join(format!("{name}.entered"));
	let executed = records.join(format!("{name}.executed"));
	let log = std::fs::File::options()
		.write(true)
		.create_new(true)
		.open(records.join(format!("{name}.log")))
		.expect("the daemon's log");
	let child = Command::new(runner)
		.arg("enter-cgroup")
		.arg("--procs")
		.arg(leaf.path.join("cgroup.procs"))
		.arg("--entered")
		.arg(&entered)
		.arg("--executed")
		.arg(&executed)
		.arg("--")
		.arg(nilket)
		.arg("wendelon")
		.arg(&profile.config)
		.current_dir(records)
		.env_clear()
		.env("PATH", "/usr/bin:/bin")
		.env("TMPDIR", &scratch)
		.stdin(Stdio::null())
		.process_group(0)
		.stdout(log.try_clone().expect("the daemon's log"))
		.stderr(log)
		.spawn()
		.expect("start the entry helper");
	let pid = child.id();
	let mut daemon = Daemon {
		child,
		pid,
		start_time: 0,
	};
	// The helper records the file it executes just before it becomes it.
	let by = Instant::now() + Duration::from_secs(30);
	let record = loop {
		if let Some(record) = std::fs::read_to_string(&executed)
			.ok()
			.and_then(|text| serde_json::from_str::<Value>(&text).ok())
		{
			break record;
		}
		if let Some(exit) = daemon.exited() {
			panic!("the entry helper ended ({exit}) before the daemon was executed");
		}
		assert!(
			Instant::now() < by,
			"the daemon was not executed in its leaf in time"
		);
		std::thread::sleep(Duration::from_millis(20));
	};
	assert_eq!(
		record.get("pid").and_then(Value::as_u64),
		Some(u64::from(pid)),
		"{record}"
	);
	assert_eq!(
		std::fs::read_to_string(&entered)
			.ok()
			.map(|text| text.trim().to_owned()),
		Some(pid.to_string()),
		"the daemon's process entered the leaf before its program ran"
	);
	assert_eq!(
		leaf.processes(),
		vec![pid],
		"the leaf holds exactly the daemon"
	);
	daemon.start_time = start_time(pid).expect("the daemon's start time");
	daemon
}

fn wait_ready(nilket: &Path, profile: &Profile, daemon: &mut Daemon, what: &str) -> Readiness {
	let by = Instant::now() + READY_BOUND;
	loop {
		if let Some(exit) = daemon.exited() {
			panic!("{what}: the daemon ended ({exit}) before it was Ready");
		}
		let (readiness, raw) = observe(nilket, profile, daemon.pid);
		if readiness.ready && readiness.store.is_some() {
			return readiness;
		}
		assert!(
			Instant::now() < by,
			"{what}: not Ready within the bound: {raw}"
		);
		std::thread::sleep(Duration::from_millis(250));
	}
}

/// The rehearsal's stop: SIGTERM to the daemon alone, and its own exit. An orderly stop.
fn stop_in_order(daemon: &mut Daemon) -> String {
	// SAFETY: a plain signal to a child this driver started and still owns.
	let sent = unsafe { libc::kill(daemon.pid as i32, libc::SIGTERM) };
	assert_eq!(sent, 0, "SIGTERM to the daemon");
	let by = Instant::now() + STOP_BOUND;
	loop {
		if let Some(exit) = daemon.exited() {
			return exit;
		}
		assert!(
			Instant::now() < by,
			"the daemon did not stop within the bound"
		);
		std::thread::sleep(Duration::from_millis(50));
	}
}

/// The real leaf and daemon behind the fault's interface: every answer is read from the
/// leaf's own files or from the daemon's status as its parent sees it, and every write of a
/// limit goes through the bounded writer.
struct LiveLeaf<'a> {
	leaf: &'a Leaf,
	daemon: &'a mut Daemon,
	out: &'a Path,
	journal: KernelJournal,
}

/// Where the kernel's records come from. The live fault reads the host's own kernel journal,
/// and nothing else can attribute a kill; the default controls are given records of their own
/// and ask nothing of the host.
enum KernelJournal {
	Host,
	Fixture { cursor: String, lines: Vec<String> },
}

impl LiveLeaf<'_> {
	fn read(&self, name: &str) -> Result<String, String> {
		std::fs::read_to_string(self.leaf.path.join(name))
			.map(|text| text.trim().to_owned())
			.map_err(|error| format!("{name}: {error}"))
	}
}

fn boot_id() -> Result<String, String> {
	std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
		.map(|id| id.trim().to_owned())
		.map_err(|error| format!("the boot id: {error}"))
}

impl fault::Leafside for LiveLeaf<'_> {
	fn capture(&mut self) -> Result<fault::Captured, String> {
		let members = self
			.read("cgroup.procs")?
			.split_whitespace()
			.map(|pid| {
				pid.parse::<u32>()
					.map_err(|error| format!("cgroup.procs: {error}"))
			})
			.collect::<Result<Vec<_>, _>>()?;
		Ok(fault::Captured {
			pid: self.daemon.pid,
			start_time: start_time(self.daemon.pid)
				.ok_or("the daemon's start time could not be read")?,
			members,
			leaf: self.leaf.kernel_path(),
			memory_max: self.read("memory.max")?,
			memory_swap_max: self.read("memory.swap.max")?,
			memory_current: self
				.read("memory.current")?
				.parse()
				.map_err(|error| format!("memory.current: {error}"))?,
			local: fault::Counters::parse(&self.read("memory.events.local")?)
				.ok_or("memory.events.local is not a whole reading")?,
			boot_id: boot_id()?,
			journal_cursor: match &self.journal {
				KernelJournal::Host => fault::kernel_cursor_now(Instant::now() + CALL_BOUND)?,
				KernelJournal::Fixture { cursor, .. } => cursor.clone(),
			},
		})
	}

	fn write_limit(&mut self, value: &str, by: Instant) -> fault::Writer {
		fault::bounded_write(&self.leaf.path.join("memory.max"), value, by)
	}

	fn read_limit(&mut self) -> Option<String> {
		self.read("memory.max").ok()
	}

	fn write_swap_limit(&mut self, value: &str, by: Instant) -> fault::Writer {
		fault::bounded_write(&self.leaf.path.join("memory.swap.max"), value, by)
	}

	fn read_swap_limit(&mut self) -> Option<String> {
		self.read("memory.swap.max").ok()
	}

	fn reap(&mut self, by: Instant) -> Option<fault::Death> {
		loop {
			if let Some(status) = self.daemon.exited() {
				return Some(fault::Death {
					status,
					leaf_empty: self.leaf.wait_empty(Duration::from_secs(5)) == 0,
				});
			}
			if Instant::now() >= by {
				return None;
			}
			std::thread::sleep(Duration::from_millis(20));
		}
	}

	fn local_counters(&mut self) -> Option<fault::Counters> {
		fault::Counters::parse(&self.read("memory.events.local").ok()?)
	}

	fn boot_id(&mut self) -> String {
		boot_id().unwrap_or_default()
	}

	fn kernel_lines(
		&mut self,
		cursor: &str,
		pid: u32,
		leaf: &str,
		by: Instant,
	) -> Option<Vec<String>> {
		if let KernelJournal::Fixture { lines, .. } = &self.journal {
			return Some(lines.clone());
		}
		// The kernel writes its record before it kills; the journal may take a moment to hold
		// it. Wait for the record that names the kill, no longer than the bound.
		loop {
			let lines = fault::kernel_lines_after(cursor, by);
			match &lines {
				Ok(found) if fault::kernel_names_the_kill(found, pid, leaf) => return lines.ok(),
				_ if Instant::now() >= by => return lines.ok(),
				_ => std::thread::sleep(Duration::from_millis(200)),
			}
		}
	}

	fn record(&mut self, name: &str, value: Value) {
		std::fs::write(self.out.join(name), format!("{value:#}\n")).expect("write evidence");
	}
}

/// What a caught panic said.
fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
	payload
		.downcast_ref::<String>()
		.cloned()
		.or_else(|| {
			payload
				.downcast_ref::<&str>()
				.map(|text| (*text).to_owned())
		})
		.unwrap_or_else(|| "a panic with no message".to_owned())
}

fn tenant_command(nilket: &Path, profile: &Profile, arguments: &[&str]) -> (bool, String) {
	let mut command = Command::new(nilket);
	command
		.args(["wendelon", "tenant"])
		.args(arguments)
		.arg("--bootstrap")
		.arg(format!("{NODE}@{}", profile.data_address))
		.arg("--cert")
		.arg(&profile.operator_cert)
		.arg("--key")
		.arg(&profile.operator_key)
		.arg("--ca")
		.arg(&profile.node_ca)
		.args(["--cluster-domain", DOMAIN]);
	let (ok, _, raw) = bounded(command, CALL_BOUND);
	(ok, raw)
}

/// Offline, on fixture paths only: the live leaf's own reads and its bounded writer behind
/// the fault's interface. The "leaf" is a scratch directory of ordinary files and the "daemon"
/// is a sleeping child; nothing here is a cgroup and no memory is limited.
#[test]
fn the_live_leaf_writes_nothing_when_refused_and_the_target_once_when_admitted() {
	let dir = std::env::temp_dir().join(format!("oom-recovery-live-leaf-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	let fixture = |name: &str, members: &dyn Fn(u32) -> String, current: &str| {
		let path = dir.join(name);
		std::fs::create_dir_all(&path).unwrap();
		let child = Command::new("sleep")
			.arg("60")
			.spawn()
			.expect("a stand-in daemon");
		let pid = child.id();
		for (file, text) in [
			("cgroup.procs", members(pid)),
			("memory.max", REHEARSAL_MEMORY_MAX.to_string()),
			("memory.swap.max", LEAF_SWAP_MAX.to_owned()),
			("memory.current", current.to_owned()),
			(
				"memory.events.local",
				"low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n".to_owned(),
			),
		] {
			std::fs::write(path.join(file), format!("{text}\n")).unwrap();
		}
		let daemon = Daemon {
			child,
			pid,
			start_time: start_time(pid).expect("the stand-in's start time"),
		};
		(Leaf { path }, daemon)
	};
	let plan = fault::Plan {
		target_limit: FAULT_TARGET_LIMIT,
		bound: Duration::from_millis(400),
		restore_bound: Duration::from_secs(5),
	};
	let attempt = |leaf: &Leaf, daemon: &mut Daemon| {
		let expected = fault::Expected {
			pid: daemon.pid,
			start_time: daemon.start_time,
			memory_max: REHEARSAL_MEMORY_MAX.to_string(),
			memory_swap_max: LEAF_SWAP_MAX.to_owned(),
		};
		fault::attempt(
			&mut LiveLeaf {
				leaf,
				daemon,
				out: &leaf.path,
				// No host journal: the control's own, empty, records.
				journal: KernelJournal::Fixture {
					cursor: "fixture-cursor".to_owned(),
					lines: Vec::new(),
				},
			},
			&expected,
			plan,
		)
	};
	let limit = |leaf: &Leaf| std::fs::read_to_string(leaf.path.join("memory.max")).unwrap();

	// A crowded leaf: refused, the refusal on disk, and the limit file as it was.
	let (leaf, mut daemon) = fixture(
		"crowded",
		&|pid| format!("{pid}\n{}", std::process::id()),
		"30302208",
	);
	let attempted = attempt(&leaf, &mut daemon);
	assert!(
		matches!(&attempted.induction, fault::Induction::AttemptStopped(why) if why[0].contains("not exactly the daemon"))
	);
	assert_eq!(limit(&leaf).trim(), REHEARSAL_MEMORY_MAX.to_string());
	assert!(leaf.path.join("fault-refused.json").exists());
	assert!(!leaf.path.join("fault.json").exists());
	std::mem::forget(leaf);

	// A charge at the target: this target cannot exhaust it. Refused, nothing written.
	let (leaf, mut daemon) = fixture(
		"small",
		&|pid| pid.to_string(),
		&FAULT_TARGET_LIMIT.to_string(),
	);
	let attempted = attempt(&leaf, &mut daemon);
	assert!(
		matches!(&attempted.induction, fault::Induction::AttemptStopped(why) if why[0].contains("is not above the declared target"))
	);
	assert_eq!(limit(&leaf).trim(), REHEARSAL_MEMORY_MAX.to_string());
	std::mem::forget(leaf);

	// A valid placement: the target is written once and reads back; the stand-in is an ordinary
	// file's "daemon", so nothing kills it and the bound passes: the kill is observed absent.
	// Nothing is restored, because nothing was confirmed.
	let (leaf, mut daemon) = fixture("valid", &|pid| pid.to_string(), "30302208");
	let attempted = attempt(&leaf, &mut daemon);
	assert!(
		matches!(
			&attempted.induction,
			fault::Induction::IntendedKillAbsent(_)
		),
		"{:?}",
		attempted.induction
	);
	assert_eq!(attempted.recovery_gate, None);
	assert_eq!(limit(&leaf), FAULT_TARGET_LIMIT.to_string());
	let record: Value =
		serde_json::from_str(&std::fs::read_to_string(leaf.path.join("fault.json")).unwrap())
			.unwrap();
	assert_eq!(
		record["memory.max_read_back_after_the_write"],
		FAULT_TARGET_LIMIT.to_string()
	);
	assert!(
		daemon.exited().is_none(),
		"the driver sent the stand-in no signal"
	);
	std::mem::forget(leaf);
	drop(daemon);
	std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a real daemon in a cgroup leaf on the local profile's fixed ports; run alone in a delegated scope (see the module text)"]
async fn a_one_voter_store_reopened_serves_what_its_floor_covers() {
	// Which stop this run makes is decided before anything is started, and is on disk first.
	let mode = Mode::parse(std::env::var("WENDELON_OOM_RECOVERY_FAULT").ok().as_deref())
		.unwrap_or_else(|why| panic!("{why}"));
	let nilket = named_binary("WENDELON_SMOKE_NILKET_BIN");
	let runner = named_binary("NILKET_EXPERIMENT_BIN");
	let out = named_binary("WENDELON_OOM_RECOVERY_OUT");
	std::fs::create_dir(&out).expect("the evidence directory must be fresh");
	let records = out.join("records");
	std::fs::create_dir(&records).unwrap();
	let mut run = Run::create(&out.join("outcome.json"), mode);
	let seed = format!("{:032x}", uuid::Uuid::now_v7().as_u128());
	let note = |name: &str, value: &Value| {
		std::fs::write(out.join(name), format!("{value:#}\n")).expect("write evidence");
	};

	// The store: fresh, one voter, one replica, the window set once.
	let profile = fresh_profile(&nilket, &out.join("profile"));
	let mut journal = JournalFile::create(&out.join("journal.jsonl"));
	journal.record(json!({"kind": "note", "text": "the stop this run was started to make", "selected_stop": mode.stop(),
		"window_secs": WINDOW_SECS, "seed": seed}));

	// The leaf: this driver leaves the scope for its own group; the daemon gets a leaf alone.
	let scope = own_cgroup();
	let leaf = Leaf::beside_the_driver(&scope, REHEARSAL_MEMORY_MAX);
	note(
		"endpoints.json",
		&json!({"moved_to": profile.endpoints, "generated": GENERATED_ENDPOINTS,
			"authenticated_with": "the fresh profile's own node CA and credentials"}),
	);

	// First boot.
	let mut daemon = start_daemon(
		&leaf,
		&runner,
		&nilket,
		&profile,
		&records,
		"wendelon-first",
	);
	let first = wait_ready(&nilket, &profile, &mut daemon, "first boot");
	let store = first.store.clone().expect("the store names itself");
	journal.record(
		json!({"kind": "store", "store_incarnation": store, "pid": daemon.pid,
		"start_time": daemon.start_time, "leaf": leaf.path.display().to_string()}),
	);
	note(
		"first-boot.json",
		&json!({"readiness": readiness_json(&first), "leaf": leaf.readings()}),
	);
	run.phase("first boot Ready");

	// The tenant and the two tables, as the operator.
	let tenant = TENANT.to_string();
	let (found, got) = tenant_command(&nilket, &profile, &["get", "--tenant", &tenant]);
	let created = if found {
		"the tenant existed".to_owned()
	} else {
		let (created, output) = tenant_command(
			&nilket,
			&profile,
			&["create", "--tenant", &tenant, "--replication-factor", "1"],
		);
		assert!(created, "tenant create: {output}; the earlier get: {got}");
		output
	};
	journal.record(json!({"kind": "note", "text": "tenant", "tenant": TENANT, "how": created}));
	let (governed, sentinel) = (governed_descriptor(), sentinel_descriptor());
	let operator = connect(&profile, &profile.operator_cert, &profile.operator_key).await;
	for (descriptor, intent) in [(&governed, [0x6f; 16]), (&sentinel, [0x70; 16])] {
		tokio::time::timeout(
			CALL_BOUND,
			operator.submit_table_schema_update(TableSchemaUpdateRequest::create(
				TenantId::new(TENANT),
				descriptor.clone(),
				SchemaIntentId::new(intent),
			)),
		)
		.await
		.expect("the schema update had no answer within its bound")
		.unwrap_or_else(|error| panic!("the schema update: {error:?}"));
	}
	drop(operator);

	// The writes, as the storage credential. First the sentinel and the rows meant to age.
	let client = connect(&profile, &profile.storage_cert, &profile.storage_key).await;
	let mut seq = 0_u64;
	let mut write = |table: Table, id: i64| {
		let at = seq;
		seq += 1;
		(at, table, id)
	};
	let mut aged_hlcs = Vec::new();
	let (at, table, id) = write(Table::Sentinel, 1);
	offer(&client, &mut journal, at, table, &sentinel, &seed, id)
		.await
		.expect("the sentinel committed");
	for id in 100..103 {
		let (at, table, id) = write(Table::Governed, id);
		aged_hlcs.push(
			offer(&client, &mut journal, at, table, &governed, &seed, id)
				.await
				.expect("an early governed row committed"),
		);
	}
	// The floor passes them by the store's own certified decisions; this driver only watches.
	let oldest_needed = aged_hlcs.iter().map(|hlc| hlc.physical_ms).max().unwrap();
	let by = Instant::now() + AGE_BOUND;
	let mut watched = Vec::new();
	let aged_under = loop {
		let (readiness, raw) = observe(&nilket, &profile, daemon.pid);
		watched.push(json!({"unix_ms": unix_ms(), "readiness": readiness_json(&readiness)}));
		if let Observed::Certificate(certificate) = readiness.certificate
			&& certificate.retention_floor_ms > oldest_needed
		{
			break certificate;
		}
		assert!(
			Instant::now() < by,
			"the certified floor did not pass the early rows ({oldest_needed}) within the bound: {raw}"
		);
		std::thread::sleep(Duration::from_secs(2));
	};
	note(
		"floor-watch.json",
		&json!({"needed_above_ms": oldest_needed, "observations": watched}),
	);
	journal.record(
		json!({"kind": "note", "text": "the floor passed the early rows",
		"generation_id": aged_under.generation_id, "retention_floor_ms": aged_under.retention_floor_ms}),
	);

	// The survivors, written last, then the certificate as last seen before the stop.
	for id in 200..203 {
		let (at, table, id) = write(Table::Governed, id);
		offer(&client, &mut journal, at, table, &governed, &seed, id)
			.await
			.expect("a late governed row committed");
	}
	drop(client);
	let (last, raw) = observe(&nilket, &profile, daemon.pid);
	let Observed::Certificate(before_stop) = last.certificate else {
		panic!("no certificate before the stop: {raw}");
	};
	assert_eq!(last.store.as_deref(), Some(store.as_str()));
	journal.record(
		json!({"kind": "certificate", "generation_id": before_stop.generation_id,
		"retention_floor_ms": before_stop.retention_floor_ms, "observed_unix_ms": unix_ms()}),
	);
	journal.record(json!({"kind": "closed", "offers": seq}));
	drop(journal);
	run.phase("writes journalled and the journal closed");

	// The stop that was selected. The fault's own result and the recovery's are separate
	// entries of the run's record; from here on nothing is allowed to end the run before the
	// record says what happened.
	let (stop_as_selected, baseline) = match mode {
		Mode::OrderlyReopen => {
			let events_before = leaf.readings();
			let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
				stop_in_order(&mut daemon)
			}));
			let exit =
				stopped.unwrap_or_else(|panic| format!("not stopped: {}", panic_text(panic)));
			let left = leaf.wait_empty(Duration::from_secs(10));
			let oom_events = leaf.oom_events();
			let stop = json!({"kind": mode.stop(), "exit": exit, "left_in_leaf": left,
				"pid": daemon.pid, "start_time": daemon.start_time,
				"leaf_before": events_before, "leaf_after": leaf.readings(), "leaf_oom_events": oom_events});
			note("stop.json", &stop);
			run.set(
				"stop",
				json!({"exit": exit, "left_in_leaf": left, "leaf_oom_events": oom_events}),
			);
			(
				exit == "exit=0" && left == 0 && oom_events.is_empty(),
				leaf.local_counters(),
			)
		}
		Mode::LoweredLimit => {
			let expected = fault::Expected {
				pid: daemon.pid,
				start_time: daemon.start_time,
				memory_max: REHEARSAL_MEMORY_MAX.to_string(),
				memory_swap_max: LEAF_SWAP_MAX.to_owned(),
			};
			let plan = fault::Plan {
				target_limit: FAULT_TARGET_LIMIT,
				bound: FAULT_BOUND,
				restore_bound: RESTORE_BOUND,
			};
			let attempted = fault::attempt(
				&mut LiveLeaf {
					leaf: &leaf,
					daemon: &mut daemon,
					out: &out,
					// The live fault is attributed by the host's kernel journal and nothing else.
					journal: KernelJournal::Host,
				},
				&expected,
				plan,
			);
			// The fault's result is on disk before anything reopens.
			run.set(
				"fault",
				json!({"state": match &attempted.induction {
						fault::Induction::Confirmed => "confirmed",
						fault::Induction::IntendedKillAbsent(_) => "the intended kill was observed absent",
						fault::Induction::UnattributedDeath(_) => "unattributed death",
						fault::Induction::TreatmentUnproven { .. } => "treatment unproven",
						fault::Induction::AttemptStopped(_) => "attempt stopped",
					},
					"induction": format!("{:?}", attempted.induction),
					"recovery_gate": format!("{:?}", attempted.recovery_gate),
					"daemon_status": daemon.exited(), "leaf": leaf.readings()}),
			);
			match attempted.recovery_gate {
				Some(Ok(baseline)) => (true, Some(baseline)),
				_ => (false, None),
			}
		}
	};
	run.phase("the selected stop was made and recorded");

	// The reopen and the judged read: the same profile, configuration and leaf, no re-init, no
	// write. Every way this can end is a value, so the record is updated on each.
	let mut reopened_daemon: Option<Daemon> = None;
	let mut bracket_record = Vec::new();
	let recovery = if !stop_as_selected {
		Recovery::NotStarted
	} else {
		run.recovery(&Recovery::Pending);
		'recovery: {
			let started = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
				start_daemon(
					&leaf,
					&runner,
					&nilket,
					&profile,
					&records,
					"wendelon-reopen",
				)
			}));
			let mut second = match started {
				Ok(second) => second,
				Err(panic) => {
					break 'recovery Recovery::ReopenFailed {
						why: panic_text(panic),
						daemon: None,
					};
				}
			};
			let ready = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
				wait_ready(&nilket, &profile, &mut second, "reopen")
			}));
			let reopened = match ready {
				Ok(reopened) => reopened,
				Err(panic) => {
					let status = second.exited();
					reopened_daemon = Some(second);
					break 'recovery Recovery::ReopenFailed {
						why: panic_text(panic),
						daemon: status,
					};
				}
			};
			note(
				"reopen.json",
				&json!({"readiness": readiness_json(&reopened), "leaf": leaf.readings()}),
			);
			run.phase("reopened and Ready");
			let pid = second.pid;
			reopened_daemon = Some(second);
			let client =
				match try_connect(&profile, &profile.storage_cert, &profile.storage_key).await {
					Ok(client) => client,
					Err(why) => break 'recovery Recovery::Inconclusive { why },
				};
			// The bracket: readiness, the exact read, readiness; the first stable one is judged.
			let mut attempts = Vec::new();
			let bracket_by = Instant::now() + BRACKET_BOUND;
			while attempts.len() < BRACKET_ATTEMPTS && Instant::now() < bracket_by {
				let (before, _) = observe(&nilket, &profile, pid);
				let read = async {
					let (mut rows, governed_value_hlc) =
						try_read_all(&client, Table::Governed, &governed).await?;
					let (sentinels, _) = try_read_all(&client, Table::Sentinel, &sentinel).await?;
					rows.extend(sentinels);
					Ok::<_, String>((rows, governed_value_hlc))
				}
				.await;
				let (rows, governed_value_hlc) = match read {
					Ok(read) => read,
					Err(why) => {
						bracket_record.push(
							json!({"unix_ms": unix_ms(), "before": readiness_json(&before), "read_error": why}),
						);
						note("bracket.json", &json!({"attempts": bracket_record}));
						break 'recovery Recovery::Inconclusive { why };
					}
				};
				let (after, _) = observe(&nilket, &profile, pid);
				bracket_record.push(json!({
					"unix_ms": unix_ms(), "before": readiness_json(&before), "after": readiness_json(&after),
					"governed_value_hlc": governed_value_hlc,
					"rows": rows.iter().map(|row| json!([row.table.name(), row.row_id, row.payload_sha256])).collect::<Vec<_>>(),
				}));
				let stable =
					before == after && matches!(before.certificate, Observed::Certificate(_));
				attempts.push(Attempt {
					before,
					rows,
					governed_value_hlc,
					after,
				});
				if stable {
					break;
				}
				std::thread::sleep(Duration::from_secs(1));
			}
			drop(client);
			note("bracket.json", &json!({"attempts": bracket_record}));
			run.phase("bracket taken");
			// The verdict, from the journal as it is on disk.
			let journal = match std::fs::read_to_string(out.join("journal.jsonl")) {
				Ok(text) => Journal::parse(&text),
				Err(error) => {
					break 'recovery Recovery::Inconclusive {
						why: format!("the journal could not be read back: {error}"),
					};
				}
			};
			let verdict = oracle::judge(&journal, std::slice::from_ref(&reopened), &attempts);
			Recovery::Judged {
				pass: matches!(verdict, Verdict::Pass(_)),
				verdict: format!("{verdict:?}"),
			}
		}
	};
	run.recovery(&recovery);
	run.set(
		"store",
		json!({"store_incarnation": store, "certificate_before_stop": {"generation_id": before_stop.generation_id,
			"retention_floor_ms": before_stop.retention_floor_ms},
			"reopened_daemon_status": reopened_daemon.as_mut().map(|daemon| daemon.exited())}),
	);
	run.phase("recovery ended");

	// Teardown, of what this driver owns and nothing else. Each step is recorded. A success
	// needs this driver's own orderly stop of the reopened daemon: a daemon that had already
	// ended by itself is not that, whatever its status.
	let mut teardown = Vec::new();
	let mut steps = Vec::new();
	let reopened_stop = match reopened_daemon.as_mut() {
		None => None,
		Some(second) => match second.exited() {
			Some(status) => {
				teardown.push(format!(
					"the reopened daemon had already ended ({status}) before this driver stopped it"
				));
				None
			}
			None => {
				let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
					stop_in_order(second)
				}));
				match stopped {
					Ok(exit) => {
						if exit == "exit=0" {
							steps.push("the reopened daemon stopped in order: exit=0".to_owned());
						} else {
							teardown.push(format!(
								"the reopened daemon ended with {exit} at its final stop"
							));
						}
						Some(exit)
					}
					Err(panic) => {
						teardown.push(format!(
							"the reopened daemon's final stop: {}",
							panic_text(panic)
						));
						None
					}
				}
			}
		},
	};
	if daemon.exited().is_none() {
		// Still alive after an unconfirmed fault attempt: ended here, as teardown. This kill is
		// the driver's own, comes after the attempt was classified, and is never the fault.
		let _ = daemon.child.kill();
		let _ = daemon.child.wait();
		steps.push(format!(
			"the first daemon {} was still alive and was ended by teardown (not the fault)",
			daemon.pid
		));
	}
	let left = leaf.wait_empty(Duration::from_secs(10));
	if left != 0 {
		teardown.push(format!("the leaf still holds {left} process(es)"));
	}
	// The leaf's counters after the last stop and before the leaf is removed: a change since
	// the baseline is a further out-of-memory event and stands against any success.
	let final_counters = leaf.local_counters();
	let further = outcome::further_events(
		baseline,
		final_counters,
		matches!(recovery, Recovery::Judged { .. }),
	);
	run.set(
		"final_local_counters",
		json!({"baseline": baseline.map(fault::Counters::to_json),
			"after_the_last_stop_before_removal": final_counters.map(fault::Counters::to_json)}),
	);
	let last_reading = leaf.readings();
	match std::fs::remove_dir(&leaf.path) {
		Ok(()) => steps.push("the leaf was removed".to_owned()),
		Err(error) => teardown.push(format!("the leaf was not removed: {error}")),
	}
	note(
		"end.json",
		&json!({"steps": steps, "problems": teardown, "leaf_before_removal": last_reading,
			"driver_group": own_cgroup().display().to_string()}),
	);
	let overall = run.finalize(&Basis {
		mode,
		stop_as_selected,
		recovery: recovery.clone(),
		reopened_stop,
		further_events: further.clone(),
		teardown: if teardown.is_empty() {
			Ok(())
		} else {
			Err(teardown)
		},
	});
	eprintln!(
		"RECOVERY overall {overall}; recovery {recovery:?}; further out-of-memory events {further:?}"
	);
	assert_eq!(
		overall, "PASS",
		"see outcome.json in the evidence directory"
	);
}
