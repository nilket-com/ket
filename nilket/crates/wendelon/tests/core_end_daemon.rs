//! DC-402: the real daemon, whose Raft core ends because its log cannot be written, says so and
//! exits with a status of its own, and starts again on the same directory. The daemon has no test
//! hook: its file-size limit is lowered from outside while it runs, so that the next write which
//! makes the log longer fails.

#[path = "../src/test_support/test_dir.rs"]
mod test_dir;

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use wendelon::cli::RAFT_CORE_FAULT_EXIT;

struct Daemon {
	child: Child,
	said: Arc<Mutex<Vec<String>>>,
}

impl Daemon {
	fn start(config: &Path) -> Self {
		let mut command = Command::new(env!("CARGO_BIN_EXE_wendelon"));
		command
			.arg(config)
			.stdout(Stdio::null())
			.stderr(Stdio::piped());
		// A write past the file-size limit then fails with EFBIG and does not kill the process.
		unsafe {
			command.pre_exec(|| {
				libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
				Ok(())
			});
		}
		let mut child = command.spawn().unwrap();
		let said = Arc::new(Mutex::new(Vec::new()));
		let (lines, sink) = (BufReader::new(child.stderr.take().unwrap()), said.clone());
		std::thread::spawn(move || {
			for line in lines.lines().map_while(Result::ok) {
				sink.lock().unwrap().push(line);
			}
		});
		let mut daemon = Self { child, said };
		daemon.wait_for("wendelon: ready listening on");
		daemon
	}

	fn said(&self) -> String {
		self.said.lock().unwrap().join("\n")
	}

	fn wait_for(&mut self, text: &str) {
		let end = Instant::now() + Duration::from_secs(60);
		while !self.said().contains(text) {
			let ended = self.child.try_wait().unwrap();
			assert!(
				ended.is_none() && Instant::now() < end,
				"{ended:?}, never said {text:?}:\n{}",
				self.said()
			);
			std::thread::sleep(Duration::from_millis(20));
		}
	}

	/// The exit status and the time it took from now.
	fn wait_for_exit(&mut self, bound: Duration) -> (Option<i32>, Duration) {
		let began = Instant::now();
		loop {
			if let Some(status) = self.child.try_wait().unwrap() {
				// The reader has the last lines a moment later.
				std::thread::sleep(Duration::from_millis(200));
				return (status.code(), began.elapsed());
			}
			assert!(
				began.elapsed() < bound,
				"still running after {bound:?}:\n{}",
				self.said()
			);
			std::thread::sleep(Duration::from_millis(20));
		}
	}

	fn limit_file_size(&self, bytes: u64) {
		let limit = libc::rlimit {
			rlim_cur: bytes,
			rlim_max: libc::RLIM_INFINITY,
		};
		let pid = libc::pid_t::try_from(self.child.id()).unwrap();
		let result =
			unsafe { libc::prlimit(pid, libc::RLIMIT_FSIZE, &limit, std::ptr::null_mut()) };
		assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
	}

	fn terminate(&self) {
		let pid = libc::pid_t::try_from(self.child.id()).unwrap();
		assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
	}
}

impl Drop for Daemon {
	fn drop(&mut self) {
		let _ = self.child.kill();
		let _ = self.child.wait();
	}
}

/// The regular files below `dir` with their lengths, longest first.
fn files(dir: &Path) -> Vec<(u64, PathBuf)> {
	let mut found = Vec::new();
	let mut open = vec![dir.to_path_buf()];
	while let Some(dir) = open.pop() {
		for entry in std::fs::read_dir(dir).unwrap() {
			let entry = entry.unwrap();
			let kind = entry.metadata().unwrap();
			if kind.is_dir() {
				open.push(entry.path());
			} else if kind.is_file() {
				found.push((kind.len(), entry.path()));
			}
		}
	}
	found.sort_by(|a, b| b.cmp(a));
	found
}

fn free_address() -> String {
	let socket = TcpListener::bind("127.0.0.1:0").unwrap();
	socket.local_addr().unwrap().to_string()
}

#[test]
fn a_daemon_whose_log_cannot_be_written_exits_with_its_own_status_and_starts_again() {
	let root = test_dir::TestDir::new("core-end-daemon");
	let pki_dir = root.join("pki");
	std::fs::create_dir_all(&pki_dir).unwrap();
	let pki = tls_pki::write_local_development_pki(&pki_dir).unwrap();
	let data = root.join("data");
	std::fs::create_dir(&data).unwrap();
	let address = free_address();
	let config = root.join("wendelon.toml");
	let text = wendelon::config::render_local_profile_config(&data, &pki)
		.replace("127.0.0.1:7001", &address)
		.replace("127.0.0.1:7431", &free_address())
		.replace("127.0.0.1:7432", &free_address())
		.replace("127.0.0.1:7433", &free_address());
	std::fs::write(&config, text).unwrap();
	let tenant = |operation: &str, id: &str| -> Output {
		Command::new(env!("CARGO_BIN_EXE_wendelon"))
			.args(["tenant", operation, "--bootstrap", &format!("1@{address}")])
			.arg("--cert")
			.arg(&pki.operator_cert)
			.arg("--key")
			.arg(&pki.operator_key)
			.arg("--ca")
			.arg(&pki.node_ca_cert)
			.args(["--tenant", id])
			.output()
			.unwrap()
	};
	let until_it_works = |operation: &str, id: &str| {
		let end = Instant::now() + Duration::from_secs(60);
		loop {
			let output = tenant(operation, id);
			if output.status.success() {
				return;
			}
			assert!(Instant::now() < end, "tenant {operation} {id}: {output:?}");
			std::thread::sleep(Duration::from_millis(200));
		}
	};

	let mut daemon = Daemon::start(&config);
	until_it_works("create", "9");

	let before = files(&data);
	for (length, path) in &before {
		println!("T3 before {length} {}", path.display());
	}
	let (log, segment) = before
		.iter()
		.find(|(_, path)| path.extension().is_some_and(|suffix| suffix == "seg"))
		.expect("premise: the log has a segment");
	println!("T3 limit {log}, the length of {}", segment.display());
	daemon.limit_file_size(*log);
	let refused = tenant("create", "10");
	println!("T3 a write after the limit: {refused:?}");
	assert!(!refused.status.success(), "premise: the log could not grow");

	let (status, took) = daemon.wait_for_exit(Duration::from_secs(90));
	println!("T3 exit {status:?} after {took:?}\n{}", daemon.said());
	assert!(
		daemon
			.said()
			.contains("wendelon: the Raft core ended on a fault: "),
		"{}",
		daemon.said()
	);
	assert_eq!(status, Some(i32::from(RAFT_CORE_FAULT_EXIT)));

	// Started again without the limit, as by its supervisor.
	let mut daemon = Daemon::start(&config);
	until_it_works("get", "9");
	until_it_works("create", "11");
	daemon.terminate();
	let (status, took) = daemon.wait_for_exit(Duration::from_secs(90));
	println!("T3 stop {status:?} after {took:?}\n{}", daemon.said());
	assert_eq!(status, Some(0), "a stop is still a stop");
}
