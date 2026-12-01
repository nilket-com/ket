//! An arm's cgroup, through the delegated cgroup v2 interface: files under a subtree this user
//! owns. No `systemd-run`, no `taskset`, no shell.
//!
//! The lifecycle is create (with limits that are read back), enter (the arm's process writes
//! itself into `cgroup.procs` before it executes the arm's program), account, kill everything
//! left, and remove. Every enumeration either succeeds or is reported as unavailable; a count
//! is never made up from a read that failed.
//!
//! The file operations go through `CgroupFs`, so the whole lifecycle runs against a directory
//! that imitates the kernel's side in tests.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::digest::Sha256Hex;

/// The few file operations the lifecycle needs.
pub trait CgroupFs {
	fn make_dir(&self, path: &Path) -> io::Result<()>;
	fn remove_dir(&self, path: &Path) -> io::Result<()>;
	fn read(&self, path: &Path) -> io::Result<String>;
	/// Writes to an interface file that already exists; it is never created.
	fn write(&self, path: &Path, text: &str) -> io::Result<()>;
	/// Whether an arm's sampler takes its samples on the node's request, stamped with the
	/// node's times, instead of pacing itself (see the sampler's plan). Only an imitation of
	/// the kernel can say so, for a fixture whose node asks. The kernel's own file system
	/// never does, and nothing in a profile can make it: a real arm is sampled on the
	/// sampler's own clock.
	fn samples_on_request(&self) -> bool {
		false
	}
}

/// The kernel's cgroup filesystem.
#[derive(Clone, Copy, Debug, Default)]
pub struct KernelFs;

impl CgroupFs for KernelFs {
	fn make_dir(&self, path: &Path) -> io::Result<()> {
		std::fs::create_dir(path)
	}

	fn remove_dir(&self, path: &Path) -> io::Result<()> {
		std::fs::remove_dir(path)
	}

	fn read(&self, path: &Path) -> io::Result<String> {
		std::fs::read_to_string(path)
	}

	fn write(&self, path: &Path, text: &str) -> io::Result<()> {
		use std::io::Write;
		std::fs::OpenOptions::new()
			.write(true)
			.open(path)?
			.write_all(text.as_bytes())
	}
}

/// An arm's limits. Each is written and then read back; an arm never runs under a limit that
/// did not take effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
	pub memory_max: u64,
	pub memory_swap_max: u64,
	/// A CPU list as the kernel writes it back, such as `16` or `16-19`.
	pub cpuset_cpus: String,
}

const CONTROLLERS: [&str; 4] = ["cpuset", "cpu", "io", "memory"];

fn failed(what: impl std::fmt::Display, path: &Path, error: impl std::fmt::Display) -> String {
	format!("{what} {}: {error}", path.display())
}

/// A cgroup subtree delegated to this user, under which arms get their own groups.
pub struct Delegated<F> {
	fs: F,
	root: PathBuf,
}

impl<F: CgroupFs> Delegated<F> {
	/// Opens the subtree and turns the needed controllers on for its children. Refuses when a
	/// controller is not delegated here.
	pub fn open(fs: F, root: &Path) -> Result<Self, String> {
		let controllers_file = root.join("cgroup.controllers");
		let available = fs
			.read(&controllers_file)
			.map_err(|e| failed("reading", &controllers_file, e))?;
		let missing: Vec<&str> = CONTROLLERS
			.into_iter()
			.filter(|needed| !available.split_whitespace().any(|have| have == *needed))
			.collect();
		if !missing.is_empty() {
			return Err(format!(
				"{} is not delegated the controllers {missing:?} (it has {:?})",
				root.display(),
				available.trim()
			));
		}
		let control = root.join("cgroup.subtree_control");
		let enable: Vec<String> = CONTROLLERS.iter().map(|name| format!("+{name}")).collect();
		fs.write(&control, &enable.join(" "))
			.map_err(|e| failed("writing", &control, e))?;
		let enabled = fs
			.read(&control)
			.map_err(|e| failed("reading", &control, e))?;
		if let Some(off) = CONTROLLERS
			.iter()
			.find(|name| !enabled.split_whitespace().any(|on| on == **name))
		{
			return Err(format!(
				"the {off} controller did not turn on for {}",
				root.display()
			));
		}
		Ok(Self {
			fs,
			root: root.to_owned(),
		})
	}

	/// Takes over a delegated scope that this process is running in. The process moves into a
	/// `runner` leaf, so the scope itself holds no process and can turn controllers on for its
	/// children; the arms' groups then live under a fresh `arms` subtree, which the control
	/// process is outside of.
	pub fn adopt_scope(fs: F, scope: &Path, pid: u32) -> Result<Self, String> {
		let runner = scope.join("runner");
		fs.make_dir(&runner)
			.map_err(|e| failed("creating", &runner, e))?;
		let entry = runner.join("cgroup.procs");
		fs.write(&entry, &pid.to_string())
			.map_err(|e| failed("entering", &entry, e))?;
		let procs = scope.join("cgroup.procs");
		let still_here = fs.read(&procs).map_err(|e| failed("reading", &procs, e))?;
		if !still_here.trim().is_empty() {
			return Err(format!(
				"{} still holds processes after this one left it: {}",
				scope.display(),
				still_here.split_whitespace().collect::<Vec<_>>().join(" ")
			));
		}
		let control = scope.join("cgroup.subtree_control");
		let enable: Vec<String> = CONTROLLERS.iter().map(|name| format!("+{name}")).collect();
		fs.write(&control, &enable.join(" "))
			.map_err(|e| failed("writing", &control, e))?;
		let arms = scope.join("arms");
		fs.make_dir(&arms)
			.map_err(|e| failed("creating", &arms, e))?;
		Self::open(fs, &arms)
	}

	/// The subtree's own directory.
	pub fn root(&self) -> &Path {
		&self.root
	}

	/// Keeps the runner's own leaf (the `runner` group beside this subtree, which
	/// `adopt_scope` made) on the given CPUs, read back from the kernel as the effective set.
	/// The runner polls its roles while an arm runs; this keeps that off the node's CPUs.
	pub fn place_runner(&self, cpus: &str) -> Result<(), String> {
		let runner = self
			.root
			.parent()
			.ok_or("the arms' subtree has no parent")?
			.join("runner");
		let path = runner.join("cpuset.cpus");
		self.fs
			.write(&path, cpus)
			.map_err(|e| failed("writing", &path, e))?;
		let effective_path = runner.join("cpuset.cpus.effective");
		let effective = self
			.fs
			.read(&effective_path)
			.map_err(|e| failed("reading", &effective_path, e))?;
		if effective.trim() == cpus {
			Ok(())
		} else {
			Err(format!(
				"the runner's cpuset.cpus.effective is {:?} after writing {cpus:?}",
				effective.trim()
			))
		}
	}

	/// Removes the subtree's directory, which must hold no group any more.
	pub fn close(self) -> Result<(), String> {
		self.fs
			.remove_dir(&self.root)
			.map_err(|e| failed("removing", &self.root, e))
	}

	/// The file operations this subtree goes through.
	pub fn fs(&self) -> &F {
		&self.fs
	}

	/// Creates an arm's group with its limits. The group must not exist, and a group whose
	/// limits do not read back as written is removed again.
	pub fn create_arm(&self, name: &str, limits: &Limits) -> Result<ArmGroup<'_, F>, String> {
		if name.is_empty() || name.contains(['/', '\0']) || name.starts_with('.') {
			return Err(format!("{name:?} is not a group name"));
		}
		let path = self.root.join(name);
		self.fs
			.make_dir(&path)
			.map_err(|e| failed("creating", &path, e))?;
		let group = ArmGroup { fs: &self.fs, path };
		match group.apply(limits) {
			Ok(()) => Ok(group),
			Err(why) => {
				let removed = match group.remove() {
					Ok(()) => "the group was removed".to_owned(),
					Err(error) => format!("and the group could not be removed: {error}"),
				};
				Err(format!("{why}; {removed}"))
			}
		}
	}
}

/// One arm's cgroup. It is removed explicitly, after everything in it is gone.
pub struct ArmGroup<'a, F> {
	fs: &'a F,
	path: PathBuf,
}

impl<F: CgroupFs> ArmGroup<'_, F> {
	pub fn path(&self) -> &Path {
		&self.path
	}

	/// One of the group's interface files, trimmed.
	pub fn setting(&self, file: &str) -> Result<String, String> {
		let path = self.path.join(file);
		self.fs
			.read(&path)
			.map(|text| text.trim().to_owned())
			.map_err(|e| failed("reading", &path, e))
	}

	/// The file a process writes its own pid into to enter the group.
	pub fn procs_file(&self) -> PathBuf {
		self.path.join("cgroup.procs")
	}

	fn set(&self, file: &str, value: &str, read_back: &str) -> Result<(), String> {
		let path = self.path.join(file);
		self.fs
			.write(&path, value)
			.map_err(|e| failed("writing", &path, e))?;
		let effective_path = self.path.join(read_back);
		let effective = self
			.fs
			.read(&effective_path)
			.map_err(|e| failed("reading", &effective_path, e))?;
		if effective.trim() == value {
			Ok(())
		} else {
			Err(format!(
				"{read_back} is {:?} after writing {value:?} to {file}",
				effective.trim()
			))
		}
	}

	fn apply(&self, limits: &Limits) -> Result<(), String> {
		self.set("memory.max", &limits.memory_max.to_string(), "memory.max")?;
		self.set(
			"memory.swap.max",
			&limits.memory_swap_max.to_string(),
			"memory.swap.max",
		)?;
		self.set("cpuset.cpus", &limits.cpuset_cpus, "cpuset.cpus.effective")
	}

	/// The processes in the group. An error is an enumeration that failed: unavailable, not none.
	pub fn processes(&self) -> Result<Vec<u32>, String> {
		let path = self.procs_file();
		let text = self
			.fs
			.read(&path)
			.map_err(|e| failed("reading", &path, e))?;
		text.split_whitespace()
			.map(|pid| {
				pid.parse()
					.map_err(|_| format!("{} lists {pid:?}", path.display()))
			})
			.collect()
	}

	/// Kills every process in the group, through the kernel's own switch.
	pub fn kill_all(&self) -> Result<(), String> {
		let path = self.path.join("cgroup.kill");
		self.fs
			.write(&path, "1")
			.map_err(|e| failed("writing", &path, e))
	}

	/// Waits until the group is empty. `Ok(n)` is the number of processes left at the deadline;
	/// an error is an enumeration that failed.
	pub fn wait_empty(&self, limit: Duration) -> Result<usize, String> {
		let deadline = Instant::now() + limit;
		loop {
			let left = self.processes()?.len();
			if left == 0 || Instant::now() >= deadline {
				return Ok(left);
			}
			std::thread::sleep(Duration::from_millis(5));
		}
	}

	/// The group's accounting files, read now. A file that cannot be read or parsed is recorded
	/// as unavailable with the reason; it is never a zero.
	pub fn accounting(&self) -> Value {
		let read = |file: &str, parse: fn(&str) -> Option<Value>| {
			let path = self.path.join(file);
			match self.fs.read(&path) {
				Ok(text) => parse(&text)
					.unwrap_or_else(|| json!({"unavailable": format!("{file} is malformed")})),
				Err(error) => json!({"unavailable": format!("{file}: {error}")}),
			}
		};
		json!({
			"memory_current": read("memory.current", single_number),
			"memory_peak": read("memory.peak", single_number),
			"memory_max": read("memory.max", limit),
			"memory_swap_max": read("memory.swap.max", limit),
			"memory_stat": read("memory.stat", flat_keyed),
			"memory_events": read("memory.events", flat_keyed),
			"cpu_stat": read("cpu.stat", flat_keyed),
			"io_stat": read("io.stat", nested_keyed),
			"cpu_pressure": read("cpu.pressure", pressure),
			"io_pressure": read("io.pressure", pressure),
			"memory_pressure": read("memory.pressure", pressure),
		})
	}

	/// Removes the empty group. A group that still holds a process cannot be removed.
	pub fn remove(self) -> Result<(), String> {
		self.fs
			.remove_dir(&self.path)
			.map_err(|e| failed("removing", &self.path, e))
	}
}

fn single_number(text: &str) -> Option<Value> {
	text.trim().parse::<u64>().ok().map(Value::from)
}

/// A limit file: a number of bytes, or `max` for none.
fn limit(text: &str) -> Option<Value> {
	match text.trim() {
		"max" => Some(Value::from("max")),
		number => number.parse::<u64>().ok().map(Value::from),
	}
}

/// `key value` lines, as in `memory.stat`, `memory.events` and `cpu.stat`.
fn flat_keyed(text: &str) -> Option<Value> {
	let mut fields = BTreeMap::new();
	for line in text.lines().filter(|line| !line.trim().is_empty()) {
		let (key, value) = line.split_once(' ')?;
		fields.insert(key.to_owned(), value.trim().parse::<u64>().ok()?);
	}
	(!fields.is_empty()).then(|| json!(fields))
}

/// `name key=value key=value` lines, as in `io.stat` (one line per device). No line at all is
/// a group that has done no I/O yet, which is a valid empty reading.
fn nested_keyed(text: &str) -> Option<Value> {
	let mut devices = BTreeMap::new();
	for line in text.lines().filter(|line| !line.trim().is_empty()) {
		let mut words = line.split_whitespace();
		let device = words.next()?;
		let mut fields = BTreeMap::new();
		for word in words {
			let (key, value) = word.split_once('=')?;
			fields.insert(key.to_owned(), value.parse::<u64>().ok()?);
		}
		devices.insert(device.to_owned(), fields);
	}
	Some(json!(devices))
}

/// A pressure file: the `total` microseconds of its `some` and `full` lines.
fn pressure(text: &str) -> Option<Value> {
	let mut totals = BTreeMap::new();
	for line in text.lines().filter(|line| !line.trim().is_empty()) {
		let mut words = line.split_whitespace();
		let kind = words.next()?;
		let total = words
			.find_map(|word| word.strip_prefix("total="))?
			.parse::<u64>()
			.ok()?;
		totals.insert(kind.to_owned(), total);
	}
	totals.contains_key("some").then(|| json!(totals))
}

/// The cgroup this process is in, as a directory under the cgroup v2 mount.
pub fn own_cgroup(mount: &Path) -> Result<PathBuf, String> {
	let listing = Path::new("/proc/self/cgroup");
	let text = std::fs::read_to_string(listing).map_err(|e| failed("reading", listing, e))?;
	let path = text
		.lines()
		.find_map(|line| line.strip_prefix("0::"))
		.ok_or_else(|| format!("{} has no cgroup v2 line", listing.display()))?;
	Ok(mount.join(path.trim_start_matches('/')))
}

/// The exit codes of `enter_and_exec` itself, when the arm's program never ran.
pub const EXIT_NOT_ENTERED: i32 = 125;
pub const EXIT_NOT_EXECUTED: i32 = 127;

/// Where a process enters and what it records before it becomes its program.
pub struct Entry<'a> {
	pub procs_file: &'a Path,
	/// Receives this process's id once it is in the group.
	pub entered: &'a Path,
	/// Receives the digest of the file that is then executed, when there is a place for it.
	pub executed: Option<&'a Path>,
	/// The digest the program's file must have. Another file is not executed.
	pub pinned_sha256: Option<&'a str>,
	/// Variables set for the program alone, at its execution: this process does not run
	/// with them itself.
	pub env: &'a [(OsString, OsString)],
}

/// The names of the variables a program is executed with: this process's own and `env`'s.
fn environment_names(env: &[(OsString, OsString)]) -> Vec<String> {
	let mut names: Vec<String> = std::env::vars_os()
		.map(|(name, _)| name)
		.chain(env.iter().map(|(name, _)| name.clone()))
		.map(|name| name.to_string_lossy().into_owned())
		.collect();
	names.sort();
	names.dedup();
	names
}

/// What the arm's process does first: it writes itself into the group, records that it did,
/// and only then becomes the arm's program. It returns only on failure, with the exit code to
/// use; a program that was never started in its group never runs outside it.
///
/// A program named by a path is opened once, hashed through that descriptor and executed
/// through it, so the digest it records is of the file that ran and of no file that took the
/// path's place in between. A program that is not its pin is not executed.
pub fn enter_and_exec(entry: &Entry<'_>, program: &[OsString]) -> (i32, String) {
	use std::io::Write;
	use std::os::fd::AsRawFd;
	let pid = std::process::id();
	let enter = std::fs::OpenOptions::new()
		.append(true)
		.open(entry.procs_file)
		.and_then(|mut file| file.write_all(format!("{pid}\n").as_bytes()));
	if let Err(error) = enter {
		return (
			EXIT_NOT_ENTERED,
			failed("entering", entry.procs_file, error),
		);
	}
	if let Err(error) = std::fs::write(entry.entered, format!("{pid}\n")) {
		return (
			EXIT_NOT_ENTERED,
			failed("recording the entry in", entry.entered, error),
		);
	}
	let Some((first, rest)) = program.split_first() else {
		return (EXIT_NOT_EXECUTED, "no program to execute".to_owned());
	};
	let path = Path::new(first);
	if !first.as_encoded_bytes().contains(&b'/') {
		// A bare command name is looked up by the system; nothing can be said about its file.
		if entry.pinned_sha256.is_some() {
			return (
				EXIT_NOT_EXECUTED,
				format!("{} is pinned and must be named by its path", path.display()),
			);
		}
		let error = Command::new(first)
			.args(rest)
			.envs(entry.env.iter().map(|(name, value)| (name, value)))
			.exec();
		return (EXIT_NOT_EXECUTED, failed("executing", path, error));
	}
	let file = match File::open(path) {
		Ok(file) => file,
		Err(error) => return (EXIT_NOT_EXECUTED, failed("opening", path, error)),
	};
	let digest = match Sha256Hex::of_reader(&file) {
		Ok(digest) => digest,
		Err(error) => return (EXIT_NOT_EXECUTED, failed("reading", path, error)),
	};
	if let Some(pinned) = entry.pinned_sha256
		&& digest.as_str() != pinned
	{
		return (
			EXIT_NOT_EXECUTED,
			format!(
				"{} is not the pinned file: its sha256 is {digest}, the pin is {pinned}",
				path.display()
			),
		);
	}
	if let Some(executed) = entry.executed {
		// The environment is the one the program gets: nothing is added after this line.
		let record = json!({
			"pid": pid,
			"program": path.display().to_string(),
			"sha256": digest.as_str(),
			"environment": environment_names(entry.env),
		});
		if let Err(error) = std::fs::write(executed, format!("{record}\n")) {
			return (
				EXIT_NOT_EXECUTED,
				failed("recording the executed file in", executed, error),
			);
		}
	}
	// The descriptor stays open across the exec: the kernel executes the file it names, and a
	// script's interpreter reads its text through it.
	if let Err(error) = rustix::io::fcntl_setfd(&file, rustix::io::FdFlags::empty()) {
		return (EXIT_NOT_EXECUTED, failed("keeping open", path, error));
	}
	let error = Command::new(format!("/proc/self/fd/{}", file.as_raw_fd()))
		.arg0(first)
		.args(rest)
		.envs(entry.env.iter().map(|(name, value)| (name, value)))
		.exec();
	(EXIT_NOT_EXECUTED, failed("executing", path, error))
}

/// One process to run inside an arm's group.
pub struct ArmProcess<'a> {
	/// This runner's executable, which enters the group and then executes the program.
	pub runner: &'a Path,
	pub program: &'a [OsString],
	/// The arm's directory: the program's working directory, and where its output and the
	/// record of its entry go.
	pub dir: &'a Path,
	pub wall_cap: Duration,
	/// How long to wait for the group to empty after it is killed.
	pub kill_wait: Duration,
}

/// How a process in an arm's group ended, with what was left behind.
#[derive(Clone, Debug, PartialEq)]
pub struct ArmProcessRecord {
	/// `exit=<n>`, `exit=signal-<n>`.
	pub exit: String,
	/// The process wrote itself into the group before anything of the program ran.
	pub entered: bool,
	pub timed_out: bool,
	/// The wait for the process failed, which is neither an exit nor a timeout.
	pub wait_error: Option<String>,
	/// Whether the group's kill switch was used, and how that went.
	pub kill: Option<Result<(), String>>,
	/// Processes left in the group at the end. An error is an enumeration that failed.
	pub left: Result<usize, String>,
	/// The digest of the file the process executed, as it recorded it before executing that
	/// same file. `None` when the program was a bare command name or never ran.
	pub executed_sha256: Option<String>,
	/// The names of the variables that file was executed with, from the same record.
	pub environment: Option<Vec<String>>,
	pub accounting: Value,
}

impl ArmProcessRecord {
	/// The program ran in its group to its own exit and nothing is left.
	pub fn clean(&self) -> bool {
		self.entered
			&& !self.timed_out
			&& self.wait_error.is_none()
			&& self.kill.is_none()
			&& self.left == Ok(0)
	}

	/// The accounting files that could not be read or parsed, by field name.
	pub fn unavailable_accounting(&self) -> Vec<String> {
		self.accounting
			.as_object()
			.into_iter()
			.flatten()
			.filter(|(_, reading)| reading.get("unavailable").is_some())
			.map(|(field, _)| field.clone())
			.collect()
	}

	pub fn to_json(&self) -> Value {
		json!({
			"exit": self.exit,
			"entered": self.entered,
			"timed_out": self.timed_out,
			"wait_error": self.wait_error,
			"kill": self.kill.as_ref().map(|kill| match kill {
				Ok(()) => "the group's kill switch was written".to_owned(),
				Err(error) => format!("the group's kill switch failed: {error}"),
			}),
			"processes_left": match &self.left {
				Ok(left) => json!(left),
				Err(error) => json!({"unavailable": error}),
			},
			"executed_sha256": self.executed_sha256,
			"accounting": self.accounting,
		})
	}
}

/// Runs one process in the group and waits for it within the wall cap. Past the cap the
/// started process is stopped and everything in the group is killed; when anything is left in
/// the group after the process exits, that is killed too. Every wait after a kill is bounded.
/// `Err` means the process could not be started at all; the group is then still empty.
pub fn run_in_arm<F: CgroupFs>(
	group: &ArmGroup<'_, F>,
	process: &ArmProcess<'_>,
) -> Result<ArmProcessRecord, String> {
	let started = start_in_group(
		group,
		process.runner,
		&RoleStart {
			program: process.program,
			dir: process.dir,
			name: "arm",
			pinned: None,
			env: &[],
			log: None,
		},
	)?;
	Ok(finish_in_group(
		group,
		started,
		Instant::now() + process.wall_cap,
		process.kill_wait,
	))
}

/// A process started in a group and not yet waited for.
pub struct Started {
	child: std::process::Child,
	entered_file: PathBuf,
	executed_file: PathBuf,
}

impl Started {
	pub fn pid(&self) -> u32 {
		self.child.id()
	}

	/// The process's exit when it has ended, without waiting for it.
	pub fn exited(&mut self) -> Result<Option<String>, String> {
		match self.child.try_wait() {
			Ok(status) => Ok(status.map(exit_of)),
			Err(error) => Err(format!("waiting for process {}: {error}", self.child.id())),
		}
	}

	/// The digest of the file this process executed, once it has recorded it.
	pub fn executed(&self) -> Option<String> {
		executed_by(&self.executed_file, self.child.id())
	}

	/// The process wrote itself into its group before anything of its program ran.
	pub fn entered(&self) -> bool {
		std::fs::read_to_string(&self.entered_file)
			.is_ok_and(|pid| pid.trim() == self.child.id().to_string())
	}
}

fn exit_of(status: std::process::ExitStatus) -> String {
	match (status.code(), status.signal()) {
		(Some(code), _) => format!("exit={code}"),
		(None, Some(signal)) => format!("exit=signal-{signal}"),
		(None, None) => "exit=unknown".to_owned(),
	}
}

/// One program to start in a group.
pub struct RoleStart<'a> {
	pub program: &'a [OsString],
	/// The program's working directory, and where the records of its entry go.
	pub dir: &'a Path,
	/// What the records are named after.
	pub name: &'a str,
	/// The digest the program's file must have, when it is pinned.
	pub pinned: Option<&'a str>,
	/// Variables the program alone is executed with.
	pub env: &'a [(OsString, OsString)],
	/// One file for both of the program's output streams, in the order it writes them. Without
	/// it they go to `<name>.out` and `<name>.err` in `dir`.
	pub log: Option<&'a Path>,
}

/// What every started program finds for its commands, whoever started the runner.
const ROLE_PATH: &str = "/usr/bin:/bin";

/// Starts one process in the group: this runner's executable enters the group, records that
/// in `<name>.entered`, and executes the program. Its scratch directory is `dir`'s `tmp`, so
/// what it leaves there is counted with the arm. With `pinned`, the program's file must have
/// that digest or it is not executed; either way the digest of the executed file is recorded
/// in `<name>.executed`, with the names of the variables it was executed with.
///
/// The program inherits nothing of this runner's environment: it gets a fixed search path,
/// its scratch directory and the start's own variables, so a variable that happens to be set
/// where the runner was started (an allocator setting, a preload) reaches no role. `Err`
/// means it could not be started at all.
pub fn start_in_group<F: CgroupFs>(
	group: &ArmGroup<'_, F>,
	runner: &Path,
	start: &RoleStart<'_>,
) -> Result<Started, String> {
	let RoleStart {
		program,
		dir,
		name,
		pinned,
		env,
		log,
	} = *start;
	let scratch = dir.join("tmp");
	std::fs::create_dir_all(&scratch).map_err(|e| failed("creating", &scratch, e))?;
	let entered_file = dir.join(format!("{name}.entered"));
	let executed_file = dir.join(format!("{name}.executed"));
	let (out, err) = match log {
		Some(log) => {
			let file = File::options()
				.write(true)
				.create_new(true)
				.open(log)
				.map_err(|e| failed("creating", log, e))?;
			let second = file.try_clone().map_err(|e| failed("creating", log, e))?;
			(file, second)
		}
		None => {
			let output = |suffix: &str| {
				File::create(dir.join(format!("{name}.{suffix}")))
					.map_err(|e| failed("creating", dir, e))
			};
			(output("out")?, output("err")?)
		}
	};
	let mut command = Command::new(runner);
	command
		.arg("enter-cgroup")
		.arg("--procs")
		.arg(group.procs_file())
		.arg("--entered")
		.arg(&entered_file)
		.arg("--executed")
		.arg(&executed_file);
	if let Some(pinned) = pinned {
		command.arg("--sha256").arg(pinned);
	}
	for (variable, value) in env {
		let mut setting = variable.clone();
		setting.push("=");
		setting.push(value);
		command.arg("--env").arg(setting);
	}
	let child = command
		.arg("--")
		.args(program)
		.current_dir(dir)
		.env_clear()
		.env("PATH", ROLE_PATH)
		.env("TMPDIR", &scratch)
		.stdin(Stdio::null())
		// Its own process group, so a terminal's signals do not reach an arm.
		.process_group(0)
		.stdout(out)
		.stderr(err)
		.spawn()
		.map_err(|error| failed("starting", runner, error))?;
	Ok(Started {
		child,
		entered_file,
		executed_file,
	})
}

/// Waits for a started process until `deadline` and then cleans its group up, as `run_in_arm`
/// describes. The group must hold nothing but this process and what it started.
pub fn finish_in_group<F: CgroupFs>(
	group: &ArmGroup<'_, F>,
	started: Started,
	deadline: Instant,
	kill_wait: Duration,
) -> ArmProcessRecord {
	let Started {
		mut child,
		entered_file,
		executed_file,
	} = started;
	// How the wait for the started process ended: its own exit, the wall cap, or a wait that
	// failed. A failed wait is its own outcome, not a timeout.
	let (mut status, timed_out, wait_error) = loop {
		match child.try_wait() {
			Ok(Some(status)) => break (Some(status), false, None),
			Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
			Ok(None) => break (None, true, None),
			Err(error) => {
				break (
					None,
					false,
					Some(format!("waiting for process {}: {error}", child.id())),
				);
			}
		}
	};
	// The first failure of the kill switch is the one that is kept.
	let switched = |earlier: Option<Result<(), String>>, now: Result<(), String>| match earlier {
		Some(Err(first)) => Some(Err(first)),
		_ => Some(now),
	};
	let mut kill = None;
	if status.is_none() {
		// The process this runner started is stopped first, whether or not it has entered the
		// group yet: a process that enters after the group was emptied would otherwise run the
		// program past the cap. Then everything already in the group, then the reaping.
		let _ = child.kill();
		kill = switched(kill, group.kill_all());
		status = reap_within(&mut child, kill_wait);
	}
	// The started process is gone, so nothing new can enter. Whatever is in the group now,
	// including what an entry concurrent with the first kill left there, goes too.
	let mut left = group.wait_empty(Duration::ZERO);
	if left != Ok(0) {
		kill = switched(kill, group.kill_all());
		left = group.wait_empty(kill_wait);
	}
	let exit = status.map_or_else(|| "exit=unreaped".to_owned(), exit_of);
	let entered = std::fs::read_to_string(&entered_file)
		.is_ok_and(|pid| pid.trim() == child.id().to_string());
	ArmProcessRecord {
		exit,
		entered,
		timed_out,
		wait_error,
		kill,
		left,
		executed_sha256: executed_by(&executed_file, child.id()),
		environment: environment_of(&executed_file, child.id()),
		accounting: group.accounting(),
	}
}

/// The digest a started process recorded of the file it executed.
fn executed_by(record: &Path, pid: u32) -> Option<String> {
	let record = crate::json::read(record).ok()?;
	(record["pid"].as_u64() == Some(u64::from(pid)))
		.then(|| record["sha256"].as_str().map(str::to_owned))
		.flatten()
}

/// The names of the variables a started process recorded for the file it executed.
fn environment_of(record: &Path, pid: u32) -> Option<Vec<String>> {
	let record = crate::json::read(record).ok()?;
	(record["pid"].as_u64() == Some(u64::from(pid)))
		.then(|| serde_json::from_value(record["environment"].clone()).ok())
		.flatten()
}

/// Waits for a process that has been killed, for at most `limit`. `None` is a process that
/// could not be reaped in that time.
fn reap_within(
	child: &mut std::process::Child,
	limit: Duration,
) -> Option<std::process::ExitStatus> {
	let deadline = Instant::now() + limit;
	loop {
		match child.try_wait() {
			Ok(Some(status)) => return Some(status),
			Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(2)),
			_ => return None,
		}
	}
}

/// One bounded process to take through the whole lifecycle on a host.
pub struct DelegationCheck<'a> {
	pub limits: Limits,
	pub runner: &'a Path,
	pub program: &'a [OsString],
	pub dir: &'a Path,
	pub wall_cap: Duration,
}

/// Checks a host's delegation by doing everything once, in the delegated scope this process
/// runs in: adopt the scope, create a group with limits, run one process in it, account,
/// remove the group and the subtree. The report has what each step found; `ok` is true only
/// when every step succeeded, the process was clean and nothing is left.
pub fn check_delegation<F: CgroupFs>(
	fs: F,
	scope: &Path,
	pid: u32,
	check: &DelegationCheck<'_>,
) -> Value {
	let mut report = serde_json::Map::new();
	report.insert("scope".to_owned(), json!(scope.display().to_string()));
	let step =
		|report: &mut serde_json::Map<String, Value>, name: &str, result: Result<Value, String>| {
			let ok = result.is_ok();
			report.insert(
				name.to_owned(),
				result.unwrap_or_else(|error| json!({"failed": error})),
			);
			ok
		};
	let finish = |mut report: serde_json::Map<String, Value>, ok: bool| {
		report.insert("ok".to_owned(), json!(ok));
		Value::Object(report)
	};
	let tree = match Delegated::adopt_scope(fs, scope, pid) {
		Ok(tree) => tree,
		Err(error) => {
			step(&mut report, "adopted", Err(error));
			return finish(report, false);
		}
	};
	let controllers = tree
		.fs
		.read(&tree.root.join("cgroup.controllers"))
		.map(|text| json!({"arms": tree.root.display().to_string(), "controllers": text.trim()}))
		.map_err(|e| failed("reading the controllers of", &tree.root, e));
	let mut ok = step(&mut report, "adopted", controllers);
	match tree.create_arm("check", &check.limits) {
		Err(error) => ok &= step(&mut report, "group", Err(error)),
		Ok(group) => {
			// A setting that cannot be read back is a failed step, not a value.
			let settings = (|| {
				Ok(json!({
					"path": group.path().display().to_string(),
					"cpuset_cpus_effective": group.setting("cpuset.cpus.effective")?,
					"memory_max": group.setting("memory.max")?,
					"memory_swap_max": group.setting("memory.swap.max")?,
				}))
			})();
			ok &= step(&mut report, "group", settings);
			let process = ArmProcess {
				runner: check.runner,
				program: check.program,
				dir: check.dir,
				wall_cap: check.wall_cap,
				kill_wait: Duration::from_secs(5),
			};
			match run_in_arm(&group, &process) {
				Ok(record) => {
					// A clean process is one thing; evidence that could be read is another.
					// An accounting file that is missing or malformed fails the check even
					// when the process ran and was cleaned up. An empty io.stat was read.
					let unavailable = record.unavailable_accounting();
					ok &= record.clean() && record.exit == "exit=0" && unavailable.is_empty();
					step(&mut report, "process", Ok(record.to_json()));
					report.insert("accounting_unavailable".to_owned(), json!(unavailable));
				}
				Err(error) => ok &= step(&mut report, "process", Err(error)),
			}
			ok &= step(
				&mut report,
				"group_removed",
				group.remove().map(|()| json!(true)),
			);
		}
	}
	ok &= step(
		&mut report,
		"subtree_removed",
		tree.close().map(|()| json!(true)),
	);
	finish(report, ok)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn accounting_files_parse_to_their_fields() {
		assert_eq!(single_number("530018304\n"), Some(json!(530_018_304u64)));
		assert_eq!(single_number("max\n"), None);
		assert_eq!(limit("max\n"), Some(json!("max")));
		assert_eq!(limit("805306368\n"), Some(json!(805_306_368u64)));
		assert_eq!(
			flat_keyed("anon 4096\nfile 266592256\n"),
			Some(json!({"anon": 4096, "file": 266_592_256}))
		);
		assert_eq!(flat_keyed("anon lots\n"), None);
		assert_eq!(flat_keyed(""), None);
		assert_eq!(
			nested_keyed("259:0 rbytes=758145024 wbytes=25399508992 rios=1 wios=2\n"),
			Some(
				json!({"259:0": {"rbytes": 758_145_024, "wbytes": 25_399_508_992u64, "rios": 1, "wios": 2}})
			)
		);
		assert_eq!(nested_keyed(""), Some(json!({})));
		assert_eq!(nested_keyed("259:0 rbytes\n"), None);
		assert_eq!(
			pressure(
				"some avg10=1.11 avg60=0.90 avg300=0.29 total=1410801\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=181900\n"
			),
			Some(json!({"some": 1_410_801, "full": 181_900}))
		);
		assert_eq!(pressure("full avg10=0.00 total=1\n"), None);
	}
}
