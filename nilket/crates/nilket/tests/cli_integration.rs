use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nilket::local::LocalReady;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

use wendelon::audit::{
	AuditAuthority, AuditEvent, AuditOperation, AuditRootSigner, AuditSink, LocalAuditSink,
	emit_signed_chain_root,
};
use wendelon::config::render_example_config;
use wendelon::schema::NodeId;

fn nilket(args: &[&str]) -> Output {
	Command::new(env!("CARGO_BIN_EXE_nilket"))
		.args(args)
		.output()
		.expect("run nilket")
}

fn nilket_command() -> Command {
	Command::new(env!("CARGO_BIN_EXE_nilket"))
}

fn stdout(output: &Output) -> String {
	String::from_utf8(output.stdout.clone()).expect("stdout is utf8")
}

fn stderr(output: &Output) -> String {
	String::from_utf8(output.stderr.clone()).expect("stderr is utf8")
}

fn fresh_dir(tag: &str) -> PathBuf {
	let nanos = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.expect("system time after epoch")
		.as_nanos();
	let dir =
		std::env::temp_dir().join(format!("nilket-cli-{tag}-{}-{}", std::process::id(), nanos));
	std::fs::create_dir_all(&dir).expect("create temp dir");
	dir
}

const DOGFOOD_SQL: &str = include_str!("fixtures/toron_dogfood.sql");
static LIVE_LOCAL_LOCK: Mutex<()> = Mutex::new(());

fn dogfood_statements() -> Vec<String> {
	DOGFOOD_SQL
		.lines()
		.map(str::trim)
		.filter(|line| !line.is_empty() && !line.starts_with("--"))
		.map(|line| {
			line.strip_suffix(';')
				.unwrap_or_else(|| panic!("contract statement lacks semicolon: {line}"))
				.to_owned()
		})
		.collect()
}

struct LiveLocal {
	child: Child,
	ready: LocalReady,
	child_pids: Vec<u32>,
}

impl LiveLocal {
	fn spawn(profile: &std::path::Path, stderr_log: &std::path::Path) -> Self {
		let stderr = std::fs::OpenOptions::new()
			.create(true)
			.append(true)
			.open(stderr_log)
			.expect("open local-profile stderr log");
		let mut child = nilket_command()
			.args([
				"local",
				"--data-dir",
				profile.to_str().expect("utf8 live profile path"),
			])
			.stdout(Stdio::piped())
			.stderr(stderr)
			.spawn()
			.expect("spawn live local profile");
		let stdout = child.stdout.take().expect("local profile stdout");
		let (sender, receiver) = std::sync::mpsc::sync_channel(1);
		thread::spawn(move || {
			let mut line = String::new();
			let result = BufReader::new(stdout).read_line(&mut line).map(|_| line);
			let _ = sender.send(result);
		});
		let line = receiver
			.recv_timeout(Duration::from_secs(60))
			.unwrap_or_else(|error| {
				let _ = child.kill();
				let _ = child.wait();
				panic!("local profile did not publish readiness: {error}")
			})
			.expect("read local readiness line");
		let ready =
			LocalReady::parse(&line).unwrap_or_else(|error| panic!("parse {line:?}: {error}"));
		let child_pids = wait_for_direct_children(child.id(), 2, Duration::from_secs(10));
		assert_eq!(child_pids.len(), 2, "real local profile owns two roles");
		assert_ne!(child_pids[0], child_pids[1]);
		Self {
			child,
			ready,
			child_pids,
		}
	}

	fn stop_gracefully(mut self) {
		kill(Pid::from_raw(self.child.id() as i32), Signal::SIGINT)
			.expect("signal local supervisor");
		let status = wait_for_child(&mut self.child, Duration::from_secs(90));
		assert!(status.success(), "local supervisor exit: {status}");
		for pid in &self.child_pids {
			assert!(
				wait_for_process_exit(*pid, Duration::from_secs(5)),
				"role process {pid} survived graceful supervisor exit"
			);
		}
	}
}

impl Drop for LiveLocal {
	fn drop(&mut self) {
		if self.child.try_wait().ok().flatten().is_none() {
			let _ = self.child.kill();
			let _ = self.child.wait();
		}
	}
}

fn direct_children(pid: u32) -> Vec<u32> {
	std::fs::read_to_string(format!("/proc/{pid}/task/{pid}/children"))
		.unwrap_or_default()
		.split_ascii_whitespace()
		.filter_map(|value| value.parse().ok())
		.collect()
}

fn wait_for_direct_children(pid: u32, count: usize, timeout: Duration) -> Vec<u32> {
	let deadline = Instant::now() + timeout;
	loop {
		let children = direct_children(pid);
		if children.len() == count || Instant::now() >= deadline {
			return children;
		}
		thread::sleep(Duration::from_millis(25));
	}
}

fn wait_for_child(child: &mut Child, timeout: Duration) -> std::process::ExitStatus {
	let deadline = Instant::now() + timeout;
	loop {
		if let Some(status) = child.try_wait().expect("poll local supervisor") {
			return status;
		}
		if Instant::now() >= deadline {
			let _ = child.kill();
			return child.wait().expect("reap timed-out local supervisor");
		}
		thread::sleep(Duration::from_millis(25));
	}
}

fn wait_for_process_exit(pid: u32, timeout: Duration) -> bool {
	let deadline = Instant::now() + timeout;
	loop {
		if !std::path::Path::new(&format!("/proc/{pid}")).exists() {
			return true;
		}
		if Instant::now() >= deadline {
			return false;
		}
		thread::sleep(Duration::from_millis(25));
	}
}

fn run_live_sql(endpoint: std::net::SocketAddr, statement: &str) -> Output {
	nilket_command()
		.args([
			"toron",
			"sql",
			"--endpoint",
			&endpoint.to_string(),
			statement,
		])
		.output()
		.expect("run dogfood SQL")
}

fn assert_sql_success(endpoint: std::net::SocketAddr, statement: &str) -> String {
	let output = run_live_sql(endpoint, statement);
	assert!(
		output.status.success(),
		"statement={statement:?} {output:?}"
	);
	stdout(&output)
}

fn assert_sql_scalar(endpoint: std::net::SocketAddr, statement: &str, expected: &str) {
	let rendered = assert_sql_success(endpoint, statement);
	assert!(
		rendered
			.lines()
			.any(|line| line.split('|').any(|cell| cell.trim() == expected)),
		"missing exact scalar {expected:?} in {rendered}"
	);
}

fn assert_executed_or_typed_refusal(endpoint: std::net::SocketAddr, statement: &str) {
	let output = run_live_sql(endpoint, statement);
	if output.status.success() {
		eprintln!("dogfood executed: {statement}");
		return;
	}
	let refusal = stderr(&output);
	assert_eq!(output.status.code(), Some(1), "{output:?}");
	assert!(refusal.contains("Toron "), "untyped refusal: {refusal}");
	assert!(
		!refusal.contains("connection"),
		"connectivity failure: {refusal}"
	);
	assert!(
		!refusal.contains("timed out"),
		"timeout is not a SQL refusal: {refusal}"
	);
	eprintln!("dogfood typed refusal: {statement}: {}", refusal.trim());
}

fn minimal_toron_config(task_listener_bind: &str) -> String {
	format!(
		r#"[node]
worker_id = "00000000-0000-0000-0000-000000000042"
tenant_id = 1
drain_timeout_seconds = 1

[worker]
task_listener_bind = "{task_listener_bind}"
memory_budget_bytes = 1048576

[storage.wendelon]
bootstrap_peers = [
  {{ node_id = 1, address = "127.0.0.1:7001" }},
]

[catalog]

[observability]
level = "info"
format = "pretty"
"#
	)
}

fn minimal_toron_config_with_sql(task_listener_bind: &str, sql_listener_bind: &str) -> String {
	let mut config = minimal_toron_config(task_listener_bind);
	config.push_str(&format!(
		r#"
[sql]
transport = "quic"
listener_bind = "{sql_listener_bind}"
statement_timeout_seconds = 60

[coordinator]
include_self_worker = true
"#
	));
	config
}

fn spawn_toron_sql_daemon(tag: &str) -> (Child, String) {
	let dir = fresh_dir(tag);
	let path = dir.join("toron.toml");
	std::fs::write(
		&path,
		minimal_toron_config_with_sql("127.0.0.1:0", "127.0.0.1:0"),
	)
	.expect("write toron config");
	let mut child = nilket_command()
		.args(["toron", "start", path.to_str().expect("utf8 config path")])
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.expect("spawn nilket toron start");
	let stdout = child.stdout.take().expect("child stdout");
	let mut reader = BufReader::new(stdout);
	let mut ready_line = String::new();
	let mut sql_ready_line = String::new();
	reader.read_line(&mut ready_line).expect("read READY line");
	reader
		.read_line(&mut sql_ready_line)
		.expect("read SQL_READY line");
	assert!(
		ready_line.starts_with("READY 127.0.0.1:"),
		"unexpected READY line: {ready_line:?}"
	);
	let sql_endpoint = sql_ready_line
		.strip_prefix("SQL_READY ")
		.unwrap_or_else(|| panic!("unexpected SQL_READY line: {sql_ready_line:?}"))
		.trim()
		.to_string();
	(child, sql_endpoint)
}

fn node(id: u32) -> NodeId {
	NodeId { id, _reserved: 0 }
}

#[test]
fn nilket_no_args_selects_local_and_reports_missing_profile_location_honestly() {
	let output = nilket_command()
		.env_remove("XDG_DATA_HOME")
		.env_remove("HOME")
		.output()
		.expect("run bare nilket");

	assert_eq!(output.status.code(), Some(1), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert!(
		stderr(&output).contains("pass --data-dir PATH"),
		"{output:?}"
	);
}

#[test]
fn nilket_unknown_root_command_exits_nonzero_with_usage() {
	let output = nilket(&["frobnicate"]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	let stderr = stderr(&output);
	assert!(
		stderr.contains("unknown nilket command: frobnicate"),
		"{stderr}"
	);
	assert!(stderr.contains("wendelon"), "{stderr}");
	assert!(stderr.contains("toron"), "{stderr}");
}

#[test]
fn nilket_version_prints_single_coordinate() {
	let output = nilket(&["--version"]);

	assert!(output.status.success(), "{output:?}");
	assert_eq!(stdout(&output), "nilket 0.1.0\n");
	assert!(stderr(&output).is_empty(), "{output:?}");
}

#[test]
fn nilket_root_sql_still_rejected() {
	let output = nilket(&["sql", "SELECT 1"]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	let stderr = stderr(&output);
	assert!(stderr.contains("unknown nilket command: sql"), "{stderr}");
	assert!(stderr.contains("wendelon"), "{stderr}");
	assert!(stderr.contains("toron"), "{stderr}");
}

#[test]
fn nilket_toron_sql_requires_statement() {
	let output = nilket(&["toron", "sql"]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert_eq!(
		stderr(&output),
		"toron sql requires <statement...> or --file <path>\n"
	);
}

#[test]
fn nilket_toron_start_requires_config_path() {
	let output = nilket(&["toron", "start"]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert_eq!(
		stderr(&output),
		"toron start requires <path/to/toron.toml>\n"
	);
}

#[test]
fn nilket_toron_start_rejects_missing_config_file() {
	let dir = fresh_dir("toron-missing-config");
	let missing = dir.join("missing.toml");
	let output = nilket(&[
		"toron",
		"start",
		missing.to_str().expect("utf8 missing config path"),
	]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	let stderr = stderr(&output);
	assert!(
		stderr.contains(&format!("failed to load {}", missing.display())),
		"{stderr}"
	);
}

#[test]
fn nilket_toron_start_rejects_non_loopback_bind() {
	let dir = fresh_dir("toron-non-loopback");
	let path = dir.join("toron.toml");
	std::fs::write(&path, minimal_toron_config("0.0.0.0:0")).expect("write toron config");

	let output = nilket(&["toron", "start", path.to_str().expect("utf8 config path")]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert!(
		stderr(&output).contains(
			"worker listener requires authenticated transport for non-loopback bind address"
		),
		"{output:?}"
	);
}

#[test]
fn nilket_toron_sql_dials_endpoint_from_flag() {
	let (mut child, endpoint) = spawn_toron_sql_daemon("toron-sql-flag");
	let output = nilket_command()
		.args([
			"toron",
			"sql",
			"--endpoint",
			&endpoint,
			"SELEC * FROM missing",
		])
		.env("TORON_SQL_ENDPOINT", "127.0.0.1:9")
		.output()
		.expect("run nilket toron sql");
	let _ = child.kill();
	let _ = child.wait();

	assert_eq!(output.status.code(), Some(1), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert!(stderr(&output).contains("Toron SyntaxError"), "{output:?}");
}

#[test]
fn nilket_toron_sql_dials_endpoint_from_env() {
	let (mut child, endpoint) = spawn_toron_sql_daemon("toron-sql-env");
	let output = nilket_command()
		.args(["toron", "sql", "SELEC * FROM missing"])
		.env("TORON_SQL_ENDPOINT", endpoint)
		.output()
		.expect("run nilket toron sql");
	let _ = child.kill();
	let _ = child.wait();

	assert_eq!(output.status.code(), Some(1), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert!(stderr(&output).contains("Toron SyntaxError"), "{output:?}");
}

#[test]
fn nilket_toron_sql_reports_connection_failure() {
	let output = nilket(&[
		"toron",
		"sql",
		"--endpoint",
		"127.0.0.1:9",
		"SELECT * FROM missing",
	]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert!(
		stderr(&output).contains("Toron connection timed out"),
		"{output:?}"
	);
}

#[test]
fn nilket_toron_sql_refuses_positional_script_before_connecting() {
	let output = nilket(&[
		"toron",
		"sql",
		"--endpoint",
		"127.0.0.1:9",
		"SELECT 1; SELECT 2",
	]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert_eq!(
		stderr(&output),
		"Toron SQL execution accepts exactly one statement per request; use `nilket toron sql --file <path>` for a script\n"
	);
}

#[test]
fn nilket_toron_sql_file_rejects_invalid_sources_before_connecting() {
	let dir = fresh_dir("toron-sql-file-invalid");
	let empty = dir.join("empty.sql");
	let comments = dir.join("comments.sql");
	let non_utf8 = dir.join("non-utf8.sql");
	let unterminated = dir.join("unterminated.sql");
	let missing = dir.join("missing.sql");
	std::fs::write(&empty, "").expect("write empty SQL");
	std::fs::write(&comments, "-- only\n/* comments */;").expect("write comments SQL");
	std::fs::write(&non_utf8, [0xff]).expect("write non-UTF-8 SQL");
	std::fs::write(&unterminated, "SELECT * FROM first; SELECT 'unterminated")
		.expect("write unterminated SQL");

	for (path, expected) in [
		(&empty, "contains no SQL statements"),
		(&comments, "contains no SQL statements"),
		(&non_utf8, "not valid UTF-8"),
		(&unterminated, "could not be tokenized"),
		(&missing, "No such file"),
		(&dir, "toron sql --file"),
	] {
		let output = nilket(&[
			"toron",
			"sql",
			"--endpoint",
			"127.0.0.1:9",
			"--file",
			path.to_str().expect("utf8 fixture path"),
		]);
		assert_eq!(output.status.code(), Some(2), "{output:?}");
		assert!(stdout(&output).is_empty(), "{output:?}");
		assert!(stderr(&output).contains(expected), "{output:?}");
		assert!(!stderr(&output).contains("timed out"), "{output:?}");
	}
}

#[test]
fn nilket_toron_sql_file_first_failure_keeps_ordinary_exit_classification() {
	let (mut child, endpoint) = spawn_toron_sql_daemon("toron-sql-file-first-failure");
	let dir = fresh_dir("toron-sql-file-first-failure-source");
	let path = dir.join("first-fails.sql");
	std::fs::write(
		&path,
		"SELEC * FROM missing; SELECT * FROM never_dispatched;",
	)
	.expect("write first-failure SQL file");
	let output = nilket(&[
		"toron",
		"sql",
		"--endpoint",
		&endpoint,
		"--file",
		path.to_str().expect("utf8 SQL path"),
	]);
	let _ = child.kill();
	let _ = child.wait();

	assert_eq!(output.status.code(), Some(1), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	let error = stderr(&output);
	assert!(
		error.contains("statement 1/2 failed after 0 completed statements"),
		"{error}"
	);
	assert!(error.contains("Toron SyntaxError"), "{error}");
	assert!(!error.contains("statement 2/2"), "{error}");
}

#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn nilket_toron_sql_file_executes_in_order_and_attributes_results() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("toron-sql-file-success");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let local = LiveLocal::spawn(&profile, &log);
	let path = harness.join("four.sql");
	std::fs::write(
		&path,
		"CREATE TABLE file_one (id BIGINT NOT NULL, label TEXT);\nINSERT INTO file_one (id, label) VALUES (1, 'one'), (2, 'two');\nCREATE TABLE file_two (id BIGINT NOT NULL, label TEXT);\nINSERT INTO file_two (id, label) VALUES (1, 'one'), (2, 'two'), (3, 'three');",
	)
		.expect("write SQL file");
	let output = nilket_command()
		.args([
			"toron",
			"sql",
			"--endpoint",
			&local.ready.sql_endpoint.to_string(),
			"--file",
			path.to_str().expect("utf8 SQL path"),
		])
		.output()
		.expect("run four-statement SQL file");

	assert!(output.status.success(), "{output:?}");
	assert!(stderr(&output).is_empty(), "{output:?}");
	let output_text = stdout(&output);
	for heading in [
		"statement 1/4",
		"statement 2/4",
		"statement 3/4",
		"statement 4/4",
	] {
		assert_eq!(output_text.matches(heading).count(), 1, "{output_text}");
	}
	assert_eq!(output_text.matches("OK").count(), 4, "{output_text}");
	assert_sql_scalar(
		local.ready.sql_endpoint,
		"SELECT COUNT(*) FROM file_one",
		"2",
	);
	assert_sql_scalar(
		local.ready.sql_endpoint,
		"SELECT COUNT(*) FROM file_two",
		"3",
	);
	local.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove SQL-file success fixture");
}

#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn nilket_toron_sql_file_stops_with_partial_application_diagnostic() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("toron-sql-file-partial");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let local = LiveLocal::spawn(&profile, &log);
	let path = harness.join("partial.sql");
	let failing = "INSERT INTO missing\n  VALUES (1)";
	std::fs::write(
		&path,
		format!(
			"CREATE TABLE partial_one (id BIGINT NOT NULL);\nINSERT INTO partial_one (id) VALUES (1), (2);\n{failing};\nCREATE TABLE partial_four (id BIGINT NOT NULL);"
		),
	)
	.expect("write partial SQL file");
	let output = nilket_command()
		.args([
			"toron",
			"sql",
			"--endpoint",
			&local.ready.sql_endpoint.to_string(),
			"-f",
			path.to_str().expect("utf8 SQL path"),
		])
		.output()
		.expect("run partial SQL file");

	assert_eq!(output.status.code(), Some(3), "{output:?}");
	let output_text = stdout(&output);
	assert!(output_text.contains("statement 1/4"), "{output:?}");
	assert!(output_text.contains("statement 2/4"), "{output:?}");
	assert!(!output_text.contains("statement 3/4"), "{output:?}");
	assert!(!output_text.contains("statement 4/4"), "{output:?}");
	let error = stderr(&output);
	assert!(
		error.contains("statement 3/4 failed after 2 completed statements"),
		"{error}"
	);
	assert!(
		error.contains("prior effects were not rolled back"),
		"{error}"
	);
	assert!(
		error.contains(&format!(
			"--- failing SQL ---\n{failing}\n--- end failing SQL ---"
		)),
		"{error}"
	);
	assert!(error.contains("Toron CatalogError"), "{error}");
	assert_sql_scalar(
		local.ready.sql_endpoint,
		"SELECT COUNT(*) FROM partial_one",
		"2",
	);
	let tables = assert_sql_success(
		local.ready.sql_endpoint,
		"SELECT * FROM information_schema.tables",
	);
	assert!(!tables.contains("partial_four"), "{tables}");
	local.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove SQL-file partial fixture");
}

#[test]
fn nilket_toron_inspect_routes_to_toron_cli() {
	let output = nilket(&["toron", "inspect", "workers"]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert_eq!(
		stderr(&output),
		"toron inspect does not accept positional arguments\n"
	);
}

#[test]
fn nilket_wendelon_inspect_routes_to_wendelon_cli() {
	let output = nilket(&["wendelon", "inspect"]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	assert!(stdout(&output).is_empty(), "{output:?}");
	assert_eq!(
		stderr(&output),
		"wendelon inspect requires --server-name, --cert, --key, and --ca\n"
	);
}

#[test]
fn nilket_toron_print_example_config() {
	let output = nilket(&["toron", "--print-example-config"]);

	assert!(output.status.success(), "{output:?}");
	assert_eq!(stdout(&output), toron::config::render_example_config());
	assert!(stderr(&output).is_empty(), "{output:?}");
}

#[test]
fn nilket_toron_write_example_config_refuses_overwrite() {
	let dir = fresh_dir("toron-write-example");
	let path = dir.join("toron.toml");
	let path_str = path.to_str().expect("utf8 config path");

	let first = nilket(&["toron", "--write-example-config", path_str]);
	assert!(first.status.success(), "{first:?}");
	assert_eq!(
		std::fs::read_to_string(&path).expect("read written config"),
		toron::config::render_example_config()
	);

	let second = nilket(&["toron", "--write-example-config", path_str]);
	assert_eq!(second.status.code(), Some(2), "{second:?}");
	assert!(
		stderr(&second).contains("failed to write starter config"),
		"{second:?}"
	);
}

#[test]
fn toron_daemon_prints_ready_endpoint() {
	let dir = fresh_dir("toron-ready");
	let path = dir.join("toron.toml");
	std::fs::write(&path, minimal_toron_config("127.0.0.1:0")).expect("write toron config");
	let mut child = nilket_command()
		.args(["toron", "start", path.to_str().expect("utf8 config path")])
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.expect("spawn nilket toron start");
	let stdout = child.stdout.take().expect("child stdout");
	let mut reader = BufReader::new(stdout);
	let mut line = String::new();
	reader.read_line(&mut line).expect("read READY line");
	let _ = child.kill();
	let _ = child.wait();

	assert!(
		line.starts_with("READY 127.0.0.1:"),
		"unexpected READY line: {line:?}"
	);
}

/// A child that is killed and reaped if the test ends before it has exited.
struct ReapOnDrop(Child);

impl Drop for ReapOnDrop {
	fn drop(&mut self) {
		if self.0.try_wait().ok().flatten().is_none() {
			let _ = self.0.kill();
			let _ = self.0.wait();
		}
	}
}

/// ADR 630: `nilket toron start` drains on `signal` sent right after its readiness line.
fn assert_toron_daemon_drains_on(tag: &str, signal: Signal) {
	let dir = fresh_dir(tag);
	let path = dir.join("toron.toml");
	std::fs::write(&path, minimal_toron_config("127.0.0.1:0")).expect("write toron config");
	let mut child = ReapOnDrop(
		nilket_command()
			.args(["toron", "start", path.to_str().expect("utf8 config path")])
			.stdout(Stdio::piped())
			.stderr(Stdio::piped())
			.spawn()
			.expect("spawn nilket toron start"),
	);
	let stderr = child.0.stderr.take().expect("child stderr");
	let stderr = thread::spawn(move || {
		let mut text = String::new();
		let _ = std::io::Read::read_to_string(&mut BufReader::new(stderr), &mut text);
		text
	});
	let stdout = child.0.stdout.take().expect("child stdout");
	let (sender, receiver) = std::sync::mpsc::sync_channel(1);
	thread::spawn(move || {
		let mut reader = BufReader::new(stdout);
		let mut line = String::new();
		let result = reader.read_line(&mut line).map(|_| line);
		let _ = sender.send((reader, result));
	});
	// The reader comes back with the line and stays open until the child has exited, so a later
	// stdout line cannot fail.
	let (reader, line) = receiver
		.recv_timeout(Duration::from_secs(60))
		.unwrap_or_else(|error| panic!("toron did not publish readiness: {error}"));
	let line = line.expect("read READY line");
	assert!(
		line.starts_with("READY 127.0.0.1:"),
		"unexpected READY line: {line:?}"
	);
	kill(Pid::from_raw(child.0.id() as i32), signal).expect("signal toron");
	let status = wait_for_child(&mut child.0, Duration::from_secs(20));
	drop(reader);
	let stderr = stderr.join().expect("stderr reader");
	assert!(
		status.success(),
		"toron exit after {signal:?}: {status}; stderr: {stderr}"
	);
	let draining = stderr
		.find("toron: draining")
		.unwrap_or_else(|| panic!("no drain line after {signal:?}: {stderr}"));
	let complete = stderr
		.find("toron: shutdown complete")
		.unwrap_or_else(|| panic!("no completion line after {signal:?}: {stderr}"));
	assert!(draining < complete, "drain lines out of order: {stderr}");
}

#[test]
fn toron_daemon_drains_on_sigterm() {
	assert_toron_daemon_drains_on("toron-sigterm", Signal::SIGTERM);
}

#[test]
fn toron_daemon_drains_on_sigint() {
	assert_toron_daemon_drains_on("toron-sigint", Signal::SIGINT);
}

#[test]
fn toron_daemon_prints_sql_ready_endpoint() {
	let dir = fresh_dir("toron-sql-ready");
	let path = dir.join("toron.toml");
	std::fs::write(
		&path,
		minimal_toron_config_with_sql("127.0.0.1:0", "127.0.0.1:0"),
	)
	.expect("write toron config");
	let mut child = nilket_command()
		.args(["toron", "start", path.to_str().expect("utf8 config path")])
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.expect("spawn nilket toron start");
	let stdout = child.stdout.take().expect("child stdout");
	let mut reader = BufReader::new(stdout);
	let mut ready_line = String::new();
	let mut sql_ready_line = String::new();
	reader.read_line(&mut ready_line).expect("read READY line");
	reader
		.read_line(&mut sql_ready_line)
		.expect("read SQL_READY line");
	let _ = child.kill();
	let _ = child.wait();

	assert!(
		ready_line.starts_with("READY 127.0.0.1:"),
		"unexpected READY line: {ready_line:?}"
	);
	assert!(
		sql_ready_line.starts_with("SQL_READY 127.0.0.1:"),
		"unexpected SQL_READY line: {sql_ready_line:?}"
	);
}

#[test]
fn nilket_wendelon_sql_is_rejected_by_wendelon() {
	let output = nilket(&["wendelon", "sql", "SELECT 1"]);

	assert_eq!(output.status.code(), Some(2), "{output:?}");
	let stderr = stderr(&output);
	assert!(stderr.contains("nilket wendelon <path/to/wendelon.toml>"));
	assert!(!stderr.contains("unknown nilket command"), "{stderr}");
}

#[test]
fn nilket_wendelon_example_config_matches_existing_behavior() {
	fn key_bytes(text: &str) -> [u8; 32] {
		assert_eq!(
			text.len(),
			64,
			"signing material must encode exactly 32 bytes"
		);
		assert!(text.bytes().all(|byte| byte.is_ascii_hexdigit()));
		std::array::from_fn(|index| {
			u8::from_str_radix(&text[2 * index..2 * index + 2], 16).unwrap()
		})
	}
	fn validated_non_key_output(text: &str, previous: &mut Vec<[u8; 32]>) -> String {
		use wendelon::network::{
			audit_root_verifying_key_bytes, dev_audit_root_signing_secret,
			dev_lease_signing_secret, dev_transfer_signing_secret, lease_verifying_key_bytes,
			transfer_verifying_key_bytes,
		};
		let config: toml::Value = text.parse().expect("rendered config must be valid TOML");
		let node_id = u32::try_from(config["node"]["node_id"].as_integer().unwrap()).unwrap();
		let identity = &config["identity"];
		assert_eq!(identity["allow_dev_keys"].as_bool(), Some(false));
		let roles: [(&str, &str, fn([u8; 32]) -> [u8; 32]); 3] = [
			(
				"lease_signing_secret",
				"trusted_lease_signers",
				lease_verifying_key_bytes,
			),
			(
				"transfer_signing_secret",
				"trusted_transfer_signers",
				transfer_verifying_key_bytes,
			),
			(
				"audit_root_signing_secret",
				"trusted_audit_root_keys",
				audit_root_verifying_key_bytes,
			),
		];
		let known_dev = [
			dev_lease_signing_secret(node_id),
			dev_transfer_signing_secret(node_id),
			dev_audit_root_signing_secret(node_id),
		];
		let mut normalized = text.to_owned();
		for (secret_field, trusted_field, verifying_key) in roles {
			let secret_hex = identity[secret_field].as_str().unwrap();
			let secret = key_bytes(secret_hex);
			assert_ne!(secret, [0; 32]);
			assert!(!known_dev.contains(&secret), "rendered a public dev key");
			assert!(
				!previous.contains(&secret),
				"a role or invocation reused a secret"
			);
			previous.push(secret);
			let trusted = identity[trusted_field].as_table().unwrap();
			assert_eq!(trusted.len(), 1, "starter must enroll only its own node");
			let public_hex = trusted[&node_id.to_string()].as_str().unwrap();
			assert_eq!(key_bytes(public_hex), verifying_key(secret));
			// Keep exact delegation coverage for every other byte, including
			// comments/formatting. Mask only the six independently validated values.
			for (value, marker) in [(secret_hex, secret_field), (public_hex, trusted_field)] {
				let quoted = format!("\"{value}\"");
				assert_eq!(normalized.matches(&quoted).count(), 1);
				normalized = normalized.replace(&quoted, &format!("\"<{marker}>\""));
			}
		}
		normalized
	}

	let mut previous = Vec::new();
	let expected = validated_non_key_output(&render_example_config(), &mut previous);
	// Two actual CLI invocations must each provision independent keys; a
	// hard-coded wrapper config must not pass merely by differing from the API.
	for _ in 0..2 {
		let output = nilket(&["wendelon", "--print-example-config"]);
		assert!(output.status.success(), "{output:?}");
		assert!(stderr(&output).is_empty(), "{output:?}");
		assert_eq!(
			validated_non_key_output(&stdout(&output), &mut previous),
			expected
		);
	}
	assert_eq!(previous.len(), 9);
}

#[test]
fn nilket_wendelon_audit_verify_round_trips() {
	let dir = fresh_dir("audit");
	let good_path = dir.join("good.ndjson");
	let sink: Arc<dyn AuditSink> = Arc::new(LocalAuditSink::open(&good_path).unwrap());
	sink.emit(AuditEvent::new(
		AuditAuthority::NodeLocal,
		AuditOperation::CryptoStartup,
		node(41),
		"selected_cipher=aes256-gcm",
	))
	.unwrap();
	sink.emit(
		AuditEvent::new(
			AuditAuthority::RaftLog,
			AuditOperation::ControlRingEpochAdvanced,
			node(41),
			"advanced epoch",
		)
		.with_raft_log_index(401),
	)
	.unwrap();
	let signer = AuditRootSigner::from_seed([41; 32]);
	emit_signed_chain_root(&*sink, node(41), &signer).unwrap();

	let trust_path = dir.join("trust.json");
	std::fs::write(
		&trust_path,
		format!(
			r#"{{"version":1,"keys":{{"n-41":"{}"}}}}"#,
			signer.verifying_key_hex()
		),
	)
	.unwrap();
	let unanchored = nilket(&["wendelon", "audit", "verify", good_path.to_str().unwrap()]);
	assert_eq!(unanchored.status.code(), Some(1));
	assert!(stdout(&unanchored).contains("audit_root_unanchored"));
	assert!(stdout(&unanchored).contains("\"signed_roots_verified\": 0"));

	let good_output = nilket(&[
		"wendelon",
		"audit",
		"verify",
		good_path.to_str().expect("utf8 path"),
		"--trusted-audit-roots",
		trust_path.to_str().unwrap(),
	]);
	assert!(good_output.status.success(), "{good_output:?}");
	let good_stdout = stdout(&good_output);
	assert!(good_stdout.contains("\"signed_roots_verified\": 1"));
	assert!(good_stdout.contains("\"last_materialized_raft_log_index\": 401"));
	assert!(good_stdout.contains("\"issues\": []"));

	let bad_path = dir.join("bad.ndjson");
	std::fs::write(&bad_path, "{not-json\n").expect("write bad audit fixture");
	let bad_output = nilket(&[
		"wendelon",
		"audit",
		"verify",
		bad_path.to_str().expect("utf8 path"),
	]);
	assert_eq!(bad_output.status.code(), Some(1), "{bad_output:?}");
	assert!(stdout(&bad_output).contains("\"code\": \"malformed_json\""));
}

#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_dogfood_contract_survives_restart_and_exposes_catalog() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("local-profile-dogfood");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let statements = dogfood_statements();
	assert_eq!(statements.len(), 10, "contract fixture shape changed");

	let first = LiveLocal::spawn(&profile, &log);
	toron_client::blocking_health_loopback(&first.ready.sql_endpoint.to_string())
		.expect("public Toron health probe");
	assert_sql_success(first.ready.sql_endpoint, &statements[0]);
	assert_eq!(
		assert_sql_success(first.ready.sql_endpoint, &statements[1]),
		"OK rows=3\n"
	);
	let first_session = first.ready.session_nonce;
	let profile_marker = std::fs::read(profile.join("profile.toml")).expect("profile marker");
	first.stop_gracefully();

	let second = LiveLocal::spawn(&profile, &log);
	assert_ne!(second.ready.session_nonce, first_session);
	assert_eq!(
		std::fs::read(profile.join("profile.toml")).expect("retained profile marker"),
		profile_marker,
		"restart must retain profile provenance"
	);
	let rows = assert_sql_success(second.ready.sql_endpoint, &statements[2]);
	for value in ["one", "two", "three", "(3 rows)"] {
		assert!(rows.contains(value), "missing {value:?} in {rows}");
	}
	let schemata = assert_sql_success(second.ready.sql_endpoint, &statements[3]);
	assert!(schemata.contains("default"), "{schemata}");
	for statement in &statements[4..6] {
		let catalog = assert_sql_success(second.ready.sql_endpoint, statement);
		assert!(catalog.contains("dogfood"), "{statement}: {catalog}");
	}
	for statement in &statements[6..] {
		assert_executed_or_typed_refusal(second.ready.sql_endpoint, statement);
	}
	second.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove dogfood fixture");
}

/// A rendered query answer as `nilket toron sql` prints it (an Arrow pretty
/// table, then `(N rows)`): its header, every row's cells in order, and the
/// reported count.
#[derive(Debug, PartialEq, Eq)]
struct RenderedRows {
	header: Vec<String>,
	rows: Vec<Vec<String>>,
	reported: Option<usize>,
}

impl RenderedRows {
	fn of(header: &[&str], rows: &[(&str, &str)]) -> Self {
		Self {
			header: header.iter().map(|cell| (*cell).to_owned()).collect(),
			rows: rows
				.iter()
				.map(|(a, b)| vec![(*a).to_owned(), (*b).to_owned()])
				.collect(),
			reported: Some(rows.len()),
		}
	}
}

fn rendered_rows(rendered: &str) -> RenderedRows {
	let mut table = rendered
		.lines()
		.map(str::trim)
		.filter(|line| line.starts_with('|'))
		.map(|line| {
			line.trim_matches('|')
				.split('|')
				.map(|cell| cell.trim().to_owned())
				.collect::<Vec<_>>()
		});
	let header = table.next().unwrap_or_default();
	let rows = table.collect();
	let reported = rendered.lines().rev().find_map(|line| {
		line.trim()
			.strip_prefix('(')?
			.strip_suffix(" rows)")?
			.parse()
			.ok()
	});
	RenderedRows {
		header,
		rows,
		reported,
	}
}

/// The row oracle's own negative controls: swapped labels, a missing row, an
/// extra row and a wrong count all differ from the expected answer.
#[test]
fn the_rendered_row_oracle_rejects_swapped_missing_extra_and_miscounted_rows() {
	let render = |rows: &[(&str, &str)], count: usize| {
		let mut text = "+----+-------+\n| id | label |\n+----+-------+\n".to_owned();
		for (id, label) in rows {
			text.push_str(&format!("| {id}  | {label}   |\n"));
		}
		text.push_str(&format!("+----+-------+\n({count} rows)"));
		text
	};
	let expected = RenderedRows::of(&["id", "label"], &[("1", "one"), ("2", "two")]);
	assert_eq!(
		rendered_rows(&render(&[("1", "one"), ("2", "two")], 2)),
		expected
	);
	for (rows, count) in [
		(&[("1", "two"), ("2", "one")][..], 2),
		(&[("1", "one")][..], 1),
		(&[("1", "one"), ("2", "two"), ("3", "three")][..], 3),
		(&[("1", "one"), ("2", "two")][..], 3),
		(&[("2", "two"), ("1", "one")][..], 2),
	] {
		assert_ne!(
			rendered_rows(&render(rows, count)),
			expected,
			"{rows:?} ({count} rows)"
		);
	}
}

/// APPENDONLY-01, the public baseline: on a fresh ParentDecisions local profile, an
/// ordinary table with no PRIMARY KEY (an AppendOnly table) is created, written
/// with two identical-valued rows and a third row, and read: all three rows,
/// the duplicate kept, also after a restart. Each statement's whole outcome is
/// printed, so the first failing step is visible.
#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_parent_decisions_append_only_table_keeps_identical_rows() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("local-profile-pd-append-only");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let init = nilket(&[
		"local",
		"init",
		"--data-dir",
		profile.to_str().expect("utf8 profile path"),
		"--decision-authority",
		"parent-decisions",
	]);
	assert!(init.status.success(), "{init:?}");
	let step = |sql, statement: &str| {
		let ran = run_live_sql(sql, statement);
		eprintln!(
			"APPENDONLY-01 baseline: {statement:?} -> exit={:?} stdout={:?} stderr={:?}",
			ran.status.code(),
			stdout(&ran),
			String::from_utf8_lossy(&ran.stderr)
		);
		ran
	};
	let expected = RenderedRows::of(
		&["id", "label"],
		&[("1", "same"), ("1", "same"), ("2", "other")],
	);
	let first = LiveLocal::spawn(&profile, &log);
	let sql = first.ready.sql_endpoint;
	let created = step(
		sql,
		"CREATE TABLE pd_append (id BIGINT NOT NULL, label TEXT)",
	);
	let inserted = step(
		sql,
		"INSERT INTO pd_append (id, label) VALUES (1, 'same'), (1, 'same'), (2, 'other')",
	);
	let read = step(sql, "SELECT id, label FROM pd_append ORDER BY id");
	first.stop_gracefully();
	let second = LiveLocal::spawn(&profile, &log);
	let reread = step(
		second.ready.sql_endpoint,
		"SELECT id, label FROM pd_append ORDER BY id",
	);
	second.stop_gracefully();
	assert!(created.status.success(), "the CREATE: {created:?}");
	assert!(
		inserted.status.success() && stdout(&inserted) == "OK rows=3\n",
		"the INSERT: {inserted:?}"
	);
	for (what, ran) in [("the read", &read), ("the read after a restart", &reread)] {
		assert!(ran.status.success(), "{what}: {ran:?}");
		assert_eq!(rendered_rows(&stdout(ran)), expected, "{what}");
	}
	std::fs::remove_dir_all(harness).expect("remove the fixture");
}

/// Wendelon ADR 0120 S3, the public controls on a fresh ParentDecisions local
/// profile, over a named AppendOnly source holding duplicates. A plain CTAS, an
/// empty one and IF NOT EXISTS on a fresh name publish exactly the source's
/// multiset; IF NOT EXISTS over a bound same-schema name succeeds with no
/// effect; a plain CTAS over a bound name and OR REPLACE are refused, the bound
/// table unchanged. Every target reads the same after a restart. (Several chunks:
/// `local_profile_parent_decisions_create_table_as_select_spans_several_chunks`.)
#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_parent_decisions_create_table_as_select_publishes_exact_rows() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("local-profile-pd-ctas");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let init = nilket(&[
		"local",
		"init",
		"--data-dir",
		profile.to_str().expect("utf8 profile path"),
		"--decision-authority",
		"parent-decisions",
	]);
	assert!(init.status.success(), "{init:?}");
	let step = |sql, statement: &str| {
		let ran = run_live_sql(sql, statement);
		eprintln!(
			"ADR0120-S3: {statement:?} -> exit={:?} stdout={:?} stderr={:?}",
			ran.status.code(),
			stdout(&ran),
			String::from_utf8_lossy(&ran.stderr)
		);
		ran
	};
	let ok = |what: &str, ran: &std::process::Output| {
		assert!(ran.status.success(), "{what}: {ran:?}");
	};
	let refused = |what: &str, ran: &std::process::Output| {
		assert!(!ran.status.success(), "{what} must be refused: {ran:?}");
	};
	let source = RenderedRows::of(
		&["id", "label"],
		&[("1", "same"), ("1", "same"), ("2", "other")],
	);
	let first = LiveLocal::spawn(&profile, &log);
	let sql = first.ready.sql_endpoint;
	ok(
		"the source",
		&step(sql, "CREATE TABLE src (id BIGINT NOT NULL, label TEXT)"),
	);
	ok(
		"its rows",
		&step(
			sql,
			"INSERT INTO src (id, label) VALUES (1, 'same'), (1, 'same'), (2, 'other')",
		),
	);
	ok(
		"the bound target",
		&step(sql, "CREATE TABLE taken (id BIGINT NOT NULL, label TEXT)"),
	);
	ok(
		"plain",
		&step(sql, "CREATE TABLE t_plain AS SELECT id, label FROM src"),
	);
	ok(
		"empty",
		&step(
			sql,
			"CREATE TABLE t_empty AS SELECT id, label FROM src WHERE id < 0",
		),
	);
	ok(
		"IF NOT EXISTS, fresh",
		&step(
			sql,
			"CREATE TABLE IF NOT EXISTS t_ine AS SELECT id, label FROM src",
		),
	);
	ok(
		"IF NOT EXISTS, bound",
		&step(
			sql,
			"CREATE TABLE IF NOT EXISTS taken AS SELECT id, label FROM src",
		),
	);
	refused(
		"a plain CTAS over a bound name",
		&step(sql, "CREATE TABLE taken AS SELECT id, label FROM src"),
	);
	refused(
		"OR REPLACE",
		&step(
			sql,
			"CREATE OR REPLACE TABLE taken AS SELECT id, label FROM src",
		),
	);
	let reads = |sql| {
		let read = |statement: &str| {
			let ran = step(sql, statement);
			assert!(ran.status.success(), "{statement}: {ran:?}");
			rendered_rows(&stdout(&ran))
		};
		assert_eq!(
			read("SELECT id, label FROM t_plain ORDER BY id"),
			source,
			"t_plain"
		);
		assert_eq!(
			read("SELECT id, label FROM t_ine ORDER BY id"),
			source,
			"t_ine"
		);
		// An empty result renders as a bare OK; a missing table is an error.
		for (statement, what) in [
			("SELECT id, label FROM t_empty", "t_empty"),
			("SELECT id, label FROM taken", "taken, unchanged"),
		] {
			let ran = step(sql, statement);
			assert!(
				ran.status.success() && stdout(&ran) == "OK\n",
				"{what}: {ran:?}"
			);
		}
	};
	reads(sql);
	first.stop_gracefully();
	let second = LiveLocal::spawn(&profile, &log);
	reads(second.ready.sql_endpoint);
	second.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove the fixture");
}

/// Wendelon ADR 0120 S3 r2 (Codex 01a1fb6a §4): a public CTAS whose result spans
/// several chunks. 90 rows of about 100 KB of pseudo-random text each (each
/// INSERT within one command-line argument) exceed one table-write section
/// (5 MiB) even compressed, so the production planner splits the result by
/// encoded bytes. The declared chunk count is read from the profile's log;
/// the copy reads exactly its source, before and after a restart.
#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_parent_decisions_create_table_as_select_spans_several_chunks() {
	const ROWS: u64 = 90;
	const WIDTH: usize = 100_000;
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("local-profile-pd-ctas-chunks");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let init = nilket(&[
		"local",
		"init",
		"--data-dir",
		profile.to_str().expect("utf8 profile path"),
		"--decision-authority",
		"parent-decisions",
	]);
	assert!(init.status.success(), "{init:?}");
	let first = LiveLocal::spawn(&profile, &log);
	let sql = first.ready.sql_endpoint;
	let run = |sql, statement: &str| {
		let ran = run_live_sql(sql, statement);
		assert!(
			ran.status.success(),
			"{}: {ran:?}",
			&statement[..statement.len().min(120)]
		);
		ran
	};
	run(sql, "CREATE TABLE wide (id BIGINT NOT NULL, payload TEXT)");
	const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
	for id in 0..ROWS {
		let mut state = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
		let payload: String = (0..WIDTH)
			.map(|_| {
				state ^= state << 13;
				state ^= state >> 7;
				state ^= state << 17;
				char::from(ALPHABET[(state % ALPHABET.len() as u64) as usize])
			})
			.collect();
		let ran = run(
			sql,
			&format!("INSERT INTO wide (id, payload) VALUES ({id}, '{payload}')"),
		);
		assert_eq!(stdout(&ran), "OK rows=1\n");
	}
	let copied = run(
		sql,
		"CREATE TABLE wide_copy AS SELECT id, payload FROM wide",
	);
	eprintln!("ADR0120-S3r2 wide CTAS: stdout={:?}", stdout(&copied));
	let declared: Vec<u64> = std::fs::read_to_string(&log)
		.expect("the profile's log")
		.lines()
		.filter(|line| line.contains("ParentDecisions CTAS declared"))
		.filter_map(|line| {
			// The log is colored: drop ANSI escape sequences first.
			let mut plain = String::new();
			let mut chars = line.chars();
			while let Some(c) = chars.next() {
				if c == '\u{1b}' {
					for c in chars.by_ref() {
						if c.is_ascii_alphabetic() {
							break;
						}
					}
				} else {
					plain.push(c);
				}
			}
			let at = plain.find("chunks=")?;
			plain[at..]
				.chars()
				.skip_while(|c| !c.is_ascii_digit())
				.take_while(char::is_ascii_digit)
				.collect::<String>()
				.parse()
				.ok()
		})
		.collect();
	eprintln!("ADR0120-S3r2 declared chunk counts: {declared:?}");
	assert!(
		declared.iter().any(|chunks| *chunks >= 2),
		"the wide CTAS declared several chunks: {declared:?}"
	);
	let compare = |sql| {
		let source = stdout(&run(sql, "SELECT id, payload FROM wide ORDER BY id"));
		let copy = stdout(&run(sql, "SELECT id, payload FROM wide_copy ORDER BY id"));
		assert!(copy == source, "the copy reads exactly its source");
		let counted = rendered_rows(&stdout(&run(sql, "SELECT count(*) AS n FROM wide_copy")));
		assert_eq!(counted.rows, vec![vec![ROWS.to_string()]], "every row");
	};
	compare(sql);
	first.stop_gracefully();
	let second = LiveLocal::spawn(&profile, &log);
	compare(second.ready.sql_endpoint);
	second.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove the fixture");
}

/// The normal public entry point creates a fresh single-node ParentDecisions
/// profile on request: init, start, a committed primary-key write, an exact
/// ordered read, a stop, a re-run of init that regenerates nothing and reissues
/// no formation intent, a restart and the same exact read.
#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_parent_decisions_init_commits_reads_and_survives_restart() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("local-profile-parent-decisions");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let profile_arg = profile.to_str().expect("utf8 profile path");
	let init = nilket(&[
		"local",
		"init",
		"--data-dir",
		profile_arg,
		"--decision-authority",
		"parent-decisions",
	]);
	assert!(init.status.success(), "{init:?}");
	let config_path = profile.join("config/wendelon.toml");
	let intent = profile.join("data/wendelon/FORMATION_INTENT");
	let config = std::fs::read(&config_path).expect("generated wendelon config");
	assert!(
		String::from_utf8_lossy(&config).contains("decision_authority = \"parent-decisions\""),
		"the profile's Wendelon config selects ParentDecisions"
	);
	assert!(
		intent.exists(),
		"a fresh profile holds its one formation intent"
	);

	let first = LiveLocal::spawn(&profile, &log);
	assert!(!intent.exists(), "formation consumed the intent");
	let sql = first.ready.sql_endpoint;
	assert_sql_success(
		sql,
		"CREATE TABLE pd_rows (id BIGINT NOT NULL PRIMARY KEY, label TEXT)",
	);
	assert_eq!(
		assert_sql_success(
			sql,
			"INSERT INTO pd_rows (id, label) VALUES (1, 'one'), (2, 'two')"
		),
		"OK rows=2\n",
		"a committed primary-key write"
	);
	let expected = [("1", "one"), ("2", "two")];
	assert_eq!(
		rendered_rows(&assert_sql_success(
			sql,
			"SELECT id, label FROM pd_rows ORDER BY id"
		)),
		RenderedRows::of(&["id", "label"], &expected),
		"exactly the committed rows, in order"
	);
	first.stop_gracefully();

	// Re-running init on the initialized profile regenerates no key and
	// reissues no formation intent.
	let rerun = nilket(&[
		"local",
		"init",
		"--data-dir",
		profile_arg,
		"--decision-authority",
		"parent-decisions",
	]);
	assert!(rerun.status.success(), "{rerun:?}");
	// Compared without printing: the config holds the profile's decision key.
	assert!(
		std::fs::read(&config_path).expect("retained config") == config,
		"re-running init changed the retained Wendelon config"
	);
	assert!(
		!intent.exists(),
		"a consumed formation intent is never reissued"
	);

	let second = LiveLocal::spawn(&profile, &log);
	assert_eq!(
		rendered_rows(&assert_sql_success(
			second.ready.sql_endpoint,
			"SELECT id, label FROM pd_rows ORDER BY id"
		)),
		RenderedRows::of(&["id", "label"], &expected),
		"the same rows, in order, after the restart"
	);
	second.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove parent-decisions profile fixture");
}

/// A multi-row SQL DELETE through the public ParentDecisions path is ONE
/// statement with one outcome: both matched rows go, the unmatched row stays,
/// exactly, before and after a restart.
#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_parent_decisions_multi_row_delete_is_one_statement() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("local-profile-parent-decisions-delete");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let init = nilket(&[
		"local",
		"init",
		"--data-dir",
		profile.to_str().expect("utf8 profile path"),
		"--decision-authority",
		"parent-decisions",
	]);
	assert!(init.status.success(), "{init:?}");

	let first = LiveLocal::spawn(&profile, &log);
	let sql = first.ready.sql_endpoint;
	assert_sql_success(
		sql,
		"CREATE TABLE pd_del (id BIGINT NOT NULL PRIMARY KEY, label TEXT)",
	);
	assert_eq!(
		assert_sql_success(
			sql,
			"INSERT INTO pd_del (id, label) VALUES (1, 'one'), (2, 'two'), (3, 'three')"
		),
		"OK rows=3\n"
	);
	let delete = run_live_sql(sql, "DELETE FROM pd_del WHERE id IN (1, 2)");
	assert!(
		delete.status.success() && stdout(&delete) == "OK rows=2\n",
		"one multi-row DELETE statement: {delete:?}"
	);
	// A multi-row predicate, and RETURNING whose rows are exactly the receipt's.
	assert_eq!(
		assert_sql_success(
			sql,
			"INSERT INTO pd_del (id, label) VALUES (4, 'four'), (5, 'five'), (6, 'six'), (7, 'seven')"
		),
		"OK rows=4\n"
	);
	let predicate = run_live_sql(sql, "DELETE FROM pd_del WHERE id > 3 AND id < 6");
	assert!(
		predicate.status.success() && stdout(&predicate) == "OK rows=2\n",
		"a multi-row predicate: {predicate:?}"
	);
	// RETURNING promises the rows, not their order.
	let mut returned = rendered_rows(&assert_sql_success(
		sql,
		"DELETE FROM pd_del WHERE id >= 6 RETURNING id, label",
	));
	returned.rows.sort();
	assert_eq!(
		returned,
		RenderedRows::of(&["id", "label"], &[("6", "six"), ("7", "seven")]),
		"RETURNING names exactly the deleted rows"
	);
	let remaining = RenderedRows::of(&["id", "label"], &[("3", "three")]);
	assert_eq!(
		rendered_rows(&assert_sql_success(
			sql,
			"SELECT id, label FROM pd_del ORDER BY id"
		)),
		remaining,
		"exactly the unmatched row remains"
	);
	first.stop_gracefully();

	let second = LiveLocal::spawn(&profile, &log);
	assert_eq!(
		rendered_rows(&assert_sql_success(
			second.ready.sql_endpoint,
			"SELECT id, label FROM pd_del ORDER BY id"
		)),
		remaining,
		"the same after the restart"
	);
	second.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove parent-decisions delete fixture");
}

/// Wendelon ADR 0113: the public mutation-outcome contract through the public SQL
/// client, on each authority's fresh local profile. A committed INSERT and DELETE
/// resolve as committed (the DELETE with its counts) and a never-used id as
/// UNKNOWN. Under ParentDecisions a table operation id is tenant-wide: reusing it
/// on another table is refused and writes nothing there, and the id still resolves
/// to the first statement. Every answer is recorded before any assertion. Today is
/// the control (its reuse answer is DC-266, registered separately).
#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_public_mutation_outcomes_resolve_on_both_authorities() {
	use toron_client::{
		MutationCommitKnowledge, MutationResolution, QueryId, ResolvedOperationOutcome,
	};
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let mut observed = Vec::new();
	for authority in ["today", "parent-decisions"] {
		let harness = fresh_dir(&format!("local-profile-resolve-{authority}"));
		let profile = harness.join("profile");
		let log = harness.join("local.stderr.log");
		let init = nilket(&[
			"local",
			"init",
			"--data-dir",
			profile.to_str().expect("utf8 profile path"),
			"--decision-authority",
			authority,
		]);
		assert!(init.status.success(), "{authority}: {init:?}");
		let live = LiveLocal::spawn(&profile, &log);
		let sql = live.ready.sql_endpoint;
		assert_sql_success(
			sql,
			"CREATE TABLE pd_res (id BIGINT NOT NULL PRIMARY KEY, label TEXT)",
		);
		assert_sql_success(
			sql,
			"CREATE TABLE pd_res_other (id BIGINT NOT NULL PRIMARY KEY, label TEXT)",
		);
		let run = toron_client::blocking_with_loopback(&sql.to_string(), |client| async move {
			let (insert, delete, never) = (QueryId::new(), QueryId::new(), QueryId::new());
			let wrote = client
				.execute_with_query_id(
					insert,
					"INSERT INTO pd_res (id, label) VALUES (1, 'one'), (2, 'two'), (3, 'three')",
					"UTC",
				)
				.await
				.map(|_| ());
			let deleted = client
				.execute_with_query_id(delete, "DELETE FROM pd_res WHERE id IN (1, 2)", "UTC")
				.await
				.map(|_| ());
			let insert_outcome = client.resolve_mutation(insert).await;
			let delete_outcome = client.resolve_mutation(delete).await;
			let never_outcome = client.resolve_mutation(never).await;
			// The INSERT's id reused on another table, its rows, and the id again.
			let reused = client
				.execute_with_query_id(
					insert,
					"INSERT INTO pd_res_other (id, label) VALUES (9, 'nine')",
					"UTC",
				)
				.await
				.map(|_| ());
			let other_rows = client
				.execute("SELECT id FROM pd_res_other")
				.await
				.map(|result| result.row_count);
			let after_reuse = client.resolve_mutation(insert).await;
			Ok((
				wrote,
				deleted,
				insert_outcome,
				delete_outcome,
				never_outcome,
				reused,
				other_rows,
				after_reuse,
			))
		})
		.expect("the public client runs");
		eprintln!("RESOLVE {authority}: {run:?}");
		observed.push((authority, run));
		live.stop_gracefully();
		std::fs::remove_dir_all(harness).expect("remove resolve fixture");
	}
	for (authority, (wrote, deleted, insert, delete, never, reused, other_rows, after_reuse)) in
		observed
	{
		assert!(
			wrote.is_ok() && deleted.is_ok(),
			"{authority}: {wrote:?} {deleted:?}"
		);
		let mutation = |outcome: Result<ResolvedOperationOutcome, toron_client::ClientError>,
		                what: &str| match outcome {
			Ok(ResolvedOperationOutcome::Mutation(outcome)) => outcome,
			other => panic!("{authority}: {what}: {other:?}"),
		};
		let insert = mutation(insert, "the committed INSERT resolves");
		assert_eq!(
			insert.resolution,
			MutationResolution::Present,
			"{authority}"
		);
		assert_eq!(
			insert.commit_knowledge,
			MutationCommitKnowledge::Committed,
			"{authority}"
		);
		assert_eq!(insert.delete_counts, None, "{authority}");
		let delete = mutation(delete, "the committed DELETE resolves");
		assert_eq!(
			delete.resolution,
			MutationResolution::Present,
			"{authority}"
		);
		assert_eq!(
			delete.commit_knowledge,
			MutationCommitKnowledge::Committed,
			"{authority}"
		);
		assert_eq!(delete.delete_counts, Some([2, 0, 0]), "{authority}");
		let never = mutation(never, "a never-used id answers");
		assert_eq!(never.resolution, MutationResolution::Unknown, "{authority}");
		if authority == "parent-decisions" {
			assert!(
				reused.is_err(),
				"a reused id on another table is refused: {reused:?}"
			);
			assert_eq!(
				other_rows.expect("the other table reads"),
				0,
				"and writes nothing there"
			);
			let again = mutation(after_reuse, "the id still resolves");
			assert_eq!(again, insert, "to the first statement");
		}
	}
}
/// DC-268, then wendelon ADR 0118: a public DROP TABLE on each authority's fresh
/// local profile, on a synthetic table. Today drops it (the control, unchanged).
/// ParentDecisions drops it too, answering at its logical finalize: the table is
/// gone, an unrelated table keeps its rows, and the name is re-created as a fresh
/// table that keeps its own rows, also after a restart.
#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_drop_table_on_both_authorities() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let rows = |rendered: &str| rendered_rows(rendered);
	for authority in ["today", "parent-decisions"] {
		let harness = fresh_dir(&format!("local-profile-drop-{authority}"));
		let profile = harness.join("profile");
		let log = harness.join("local.stderr.log");
		let init = nilket(&[
			"local",
			"init",
			"--data-dir",
			profile.to_str().expect("utf8 profile path"),
			"--decision-authority",
			authority,
		]);
		assert!(init.status.success(), "{authority}: {init:?}");
		let first = LiveLocal::spawn(&profile, &log);
		let sql = first.ready.sql_endpoint;
		assert_sql_success(
			sql,
			"CREATE TABLE drop_probe (id BIGINT NOT NULL PRIMARY KEY, label TEXT)",
		);
		let keep = RenderedRows::of(&["id", "label"], &[("7", "seven")]);
		let fresh = RenderedRows::of(&["id", "label"], &[("3", "three")]);
		if authority != "today" {
			assert_sql_success(
				sql,
				"CREATE TABLE keep_probe (id BIGINT NOT NULL PRIMARY KEY, label TEXT)",
			);
			assert_sql_success(
				sql,
				"INSERT INTO keep_probe (id, label) VALUES (7, 'seven')",
			);
		}
		assert_sql_success(
			sql,
			"INSERT INTO drop_probe (id, label) VALUES (1, 'one'), (2, 'two')",
		);
		let dropped = run_live_sql(sql, "DROP TABLE drop_probe");
		let stderr = String::from_utf8_lossy(&dropped.stderr).to_string();
		eprintln!(
			"DC-268 {authority} drop: exit={:?} stderr={stderr:?}",
			dropped.status.code()
		);
		let catalog = |sql| {
			rendered_rows(&assert_sql_success(
				sql,
				"SELECT table_name FROM information_schema.tables",
			))
		};
		if authority == "today" {
			assert!(
				dropped.status.success() && stdout(&dropped) == "OK\n",
				"{dropped:?}"
			);
			let gone = run_live_sql(sql, "SELECT id, label FROM drop_probe ORDER BY id");
			assert!(!gone.status.success(), "the table is gone: {gone:?}");
			assert_eq!(catalog(sql).rows.len(), 0);
		} else {
			// Wendelon ADR 0118: the ParentDecisions DROP succeeds at its logical
			// finalize.
			assert!(
				dropped.status.success() && stdout(&dropped) == "OK\n",
				"{dropped:?}"
			);
			let gone = run_live_sql(sql, "SELECT id, label FROM drop_probe ORDER BY id");
			assert!(!gone.status.success(), "the table is gone: {gone:?}");
			assert_eq!(catalog(sql).rows, vec![vec!["keep_probe".to_owned()]]);
			assert_eq!(
				rows(&assert_sql_success(
					sql,
					"SELECT id, label FROM keep_probe ORDER BY id"
				)),
				keep,
				"the unrelated table keeps its rows"
			);
			assert_sql_success(
				sql,
				"CREATE TABLE drop_probe (id BIGINT NOT NULL PRIMARY KEY, label TEXT)",
			);
			assert_sql_success(
				sql,
				"INSERT INTO drop_probe (id, label) VALUES (3, 'three')",
			);
			assert_eq!(
				rows(&assert_sql_success(
					sql,
					"SELECT id, label FROM drop_probe ORDER BY id"
				)),
				fresh,
				"the re-created name holds only its own rows"
			);
		}
		first.stop_gracefully();
		let second = LiveLocal::spawn(&profile, &log);
		let sql = second.ready.sql_endpoint;
		if authority == "today" {
			let gone = run_live_sql(sql, "SELECT id, label FROM drop_probe ORDER BY id");
			assert!(
				!gone.status.success(),
				"still gone after a restart: {gone:?}"
			);
		} else {
			assert_eq!(
				rows(&assert_sql_success(
					sql,
					"SELECT id, label FROM drop_probe ORDER BY id"
				)),
				fresh,
				"after a restart, the re-created name keeps only its rows"
			);
			assert_eq!(
				rows(&assert_sql_success(
					sql,
					"SELECT id, label FROM keep_probe ORDER BY id"
				)),
				keep
			);
			let mut tables = catalog(sql).rows;
			tables.sort();
			assert_eq!(
				tables,
				vec![vec!["drop_probe".to_owned()], vec!["keep_probe".to_owned()]]
			);
		}
		second.stop_gracefully();
		std::fs::remove_dir_all(harness).expect("remove drop fixture");
	}
}

#[test]
#[ignore = "requires Linux io_uring and the fixed local-profile ports"]
fn local_profile_parent_death_reaps_roles_and_allows_stale_manifest_restart() {
	let _serial = LIVE_LOCAL_LOCK.lock().expect("live-profile test lock");
	let harness = fresh_dir("local-profile-parent-death");
	let profile = harness.join("profile");
	let log = harness.join("local.stderr.log");
	let mut first = LiveLocal::spawn(&profile, &log);
	let role_pids = first.child_pids.clone();
	kill(Pid::from_raw(first.child.id() as i32), Signal::SIGKILL).expect("kill local supervisor");
	let status = wait_for_child(&mut first.child, Duration::from_secs(5));
	assert!(!status.success(), "SIGKILL fixture unexpectedly succeeded");
	for pid in role_pids {
		assert!(
			wait_for_process_exit(pid, Duration::from_secs(10)),
			"parent-death contract left role {pid} alive"
		);
	}
	drop(first);

	let restarted = LiveLocal::spawn(&profile, &log);
	toron_client::blocking_health_loopback(&restarted.ready.sql_endpoint.to_string())
		.expect("restart health after stale runtime manifest");
	restarted.stop_gracefully();
	std::fs::remove_dir_all(harness).expect("remove parent-death fixture");
}
