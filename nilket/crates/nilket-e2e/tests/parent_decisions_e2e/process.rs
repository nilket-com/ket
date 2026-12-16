//! Process-group-owned daemon lifecycle and bounded CLI runner (ADR 0769 D5).

use std::ffi::OsStr;
use std::io::Read as _;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

pub const STOP_BOUND: Duration = Duration::from_secs(40);

fn send_signal(pid: u32, sig: libc::c_int) -> bool {
	// SAFETY: `kill` operates solely on OS process IDs and touches no Rust memory.
	unsafe { libc::kill(pid as libc::pid_t, sig) == 0 }
}

fn kill_process_group(pgid: u32) {
	// SAFETY: `killpg` operates solely on OS process group IDs created by `process_group(0)`.
	unsafe {
		libc::killpg(pgid as libc::pid_t, libc::SIGKILL);
	}
}

pub struct ManagedProcess {
	pub label: String,
	child: Child,
}

impl ManagedProcess {
	pub fn spawn<S: AsRef<OsStr>>(
		label: String,
		binary: &Path,
		args: &[S],
		log_path: &Path,
	) -> Self {
		let log = std::fs::OpenOptions::new()
			.create(true)
			.append(true)
			.open(log_path)
			.unwrap_or_else(|error| panic!("open daemon log {}: {error}", log_path.display()));
		let child = Command::new(binary)
			.args(args)
			.stdin(Stdio::null())
			.stdout(log.try_clone().expect("clone log fd"))
			.stderr(log)
			.process_group(0)
			.spawn()
			.unwrap_or_else(|error| panic!("spawn {label}: {error}"));
		Self { label, child }
	}

	pub fn pid(&self) -> u32 {
		self.child.id()
	}

	pub fn try_exited(&mut self) -> Option<String> {
		match self.child.try_wait().expect("poll child status") {
			Some(status) => Some(format!(
				"{} (pid {}) exited: {status}",
				self.label,
				self.child.id()
			)),
			None => None,
		}
	}

	/// Terminates the process group with `SIGKILL`, reaps the child, and verifies the exit
	/// status observed `SIGKILL` for the recorded PID.
	pub fn sigkill_verified(mut self, bound: Duration) -> (u32, ExitStatus) {
		let pid = self.child.id();
		kill_process_group(pid);
		let deadline = Instant::now() + bound;
		let status = loop {
			if let Some(status) = self.child.try_wait().expect("reap SIGKILLed daemon") {
				break status;
			}
			assert!(
				Instant::now() < deadline,
				"{} (pid {pid}) did not exit within {bound:?} after SIGKILL",
				self.label
			);
			std::thread::sleep(Duration::from_millis(20));
		};
		assert_eq!(
			status.signal(),
			Some(libc::SIGKILL),
			"{} (pid {pid}) expected SIGKILL termination, observed {status:?}",
			self.label
		);
		(pid, status)
	}

	/// Gracefully stops the daemon with `sig` (`SIGTERM` for Wendelon, `SIGINT` for Toron)
	/// and asserts clean exit 0 within `bound`.
	pub fn stop_graceful_with(mut self, sig: libc::c_int, bound: Duration) {
		let pid = self.child.id();
		let _ = send_signal(pid, sig);
		let deadline = Instant::now() + bound;
		let status = loop {
			if let Some(status) = self.child.try_wait().expect("wait for graceful stop") {
				break status;
			}
			if Instant::now() >= deadline {
				kill_process_group(pid);
				let _ = self.child.wait();
				panic!(
					"{} (pid {pid}) did not stop cleanly within {bound:?} after signal {sig}",
					self.label
				);
			}
			std::thread::sleep(Duration::from_millis(50));
		};
		assert!(
			status.success(),
			"{} (pid {pid}) exited non-zero on graceful stop (signal {sig}): {status:?}",
			self.label
		);
	}
}

impl Drop for ManagedProcess {
	fn drop(&mut self) {
		if self.child.try_wait().ok().flatten().is_none() {
			kill_process_group(self.child.id());
			let _ = self.child.wait();
		}
	}
}

#[derive(Debug)]
pub struct CommandOutput {
	pub status: Option<ExitStatus>,
	pub stdout: String,
	pub stderr: String,
}

impl CommandOutput {
	pub fn succeeded(&self) -> bool {
		self.status.is_some_and(|status| status.success())
	}

	pub fn summary(&self) -> String {
		format!(
			"status={:?}; stdout={:?}; stderr={:?}",
			self.status,
			self.stdout.trim(),
			self.stderr.trim()
		)
	}
}

/// Runs a short-lived CLI command in its own process group under a hard wall-clock bound.
pub fn run_bounded<S: AsRef<OsStr>>(binary: &Path, args: &[S], bound: Duration) -> CommandOutput {
	let mut child = Command::new(binary)
		.args(args)
		.stdin(Stdio::null())
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.process_group(0)
		.spawn()
		.unwrap_or_else(|error| panic!("spawn {}: {error}", binary.display()));

	let stdout_handle = child.stdout.take().map(|mut pipe| {
		std::thread::spawn(move || {
			let mut buf = String::new();
			let _ = pipe.read_to_string(&mut buf);
			buf
		})
	});
	let stderr_handle = child.stderr.take().map(|mut pipe| {
		std::thread::spawn(move || {
			let mut buf = String::new();
			let _ = pipe.read_to_string(&mut buf);
			buf
		})
	});

	let deadline = Instant::now() + bound;
	let status = loop {
		match child.try_wait().expect("wait for bounded CLI command") {
			Some(status) => break Some(status),
			None if Instant::now() >= deadline => {
				kill_process_group(child.id());
				let _ = child.wait();
				break None;
			}
			None => std::thread::sleep(Duration::from_millis(20)),
		}
	};

	let stdout = stdout_handle
		.and_then(|handle| handle.join().ok())
		.unwrap_or_default();
	let stderr = stderr_handle
		.and_then(|handle| handle.join().ok())
		.unwrap_or_default();

	CommandOutput {
		status,
		stdout,
		stderr,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn managed_process_sigkill_verified_and_bounded_command_enforces_timeout() {
		let tmp =
			std::env::temp_dir().join(format!("nilket-e2e-proc-unit-{}", uuid::Uuid::new_v4()));
		std::fs::create_dir_all(&tmp).unwrap();
		let log = tmp.join("sleep.log");

		let proc = ManagedProcess::spawn(
			"unit-sleep".to_owned(),
			Path::new("/bin/sleep"),
			&["60"],
			&log,
		);
		let expected_pid = proc.pid();
		let (killed_pid, status) = proc.sigkill_verified(Duration::from_secs(5));
		assert_eq!(killed_pid, expected_pid);
		assert_eq!(status.signal(), Some(libc::SIGKILL));

		let timed_out = run_bounded(Path::new("/bin/sleep"), &["60"], Duration::from_millis(150));
		assert!(timed_out.status.is_none(), "expected bounded timeout");

		let _ = std::fs::remove_dir_all(&tmp);
	}
}
