//! The runner's sampler: one process, in its own group outside the arms, that writes what the
//! isolation reading and the arm summary read. Read-only: it signals nothing and reads no
//! command line or environment of another process.
//!
//! Once a second it writes one line to each of three files:
//!
//! - `host.jsonl`: `io.stat` of the root cgroup and of every top-level cgroup on the work
//!   device's stack, every other user's slice, and this user's processes outside the kit. An
//!   unreadable group is listed as missing, never as zero. The first line is a header with the
//!   device mapping; the last is the sampler's own cost.
//! - `roles.jsonl`: the arm's node and support groups (pressure totals and CPU time), the node
//!   process's I/O, the host's pressure, the block device, per-CPU jiffies, and every tenth
//!   line the placement of every thread in the arm's groups.
//! - `cgroup.jsonl`: the node group's memory and CPU counters with a monotonic time.
//!
//! The line formats are the ones the serial pair's samplers wrote, so one reader serves replays
//! and live runs. Additions here: the census of this user's processes is on every line and
//! carries each process's start time, and a process that could not be read for a reason other
//! than having exited is counted.
//!
//! The file system roots are parameters, so the sampler runs against directories in tests.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// Where the kernel's files are. The host's own, or directories that imitate them.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Roots {
	pub cgroup: PathBuf,
	pub proc: PathBuf,
	pub sys: PathBuf,
}

impl Roots {
	pub fn host() -> Self {
		Self {
			cgroup: "/sys/fs/cgroup".into(),
			proc: "/proc".into(),
			sys: "/sys".into(),
		}
	}
}

/// What one sampler run is told.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
	pub roots: Roots,
	/// Where the three files go; they must not exist.
	pub out_dir: PathBuf,
	/// The sampler stops when this file appears.
	pub stop_file: PathBuf,
	pub max_secs: u64,
	pub interval_ms: u64,
	/// The directory whose file system the arm writes to.
	pub work_root: PathBuf,
	/// That file system's device, as `major:minor`.
	pub work_dev: String,
	/// The disk under it, by name, for its utilisation.
	pub block_device: String,
	pub uid: u32,
	/// The kit's cgroup as a process's `/proc/<pid>/cgroup` shows it. Processes at or under it
	/// (the runner, this sampler, the arms) are the kit.
	pub kit_cgroup: String,
	/// The session of the launch connection, which is also the kit.
	pub kit_session: Option<u32>,
	pub arm_unit: String,
	/// The arm's node group and its support group, as directories under the cgroup root.
	pub node_group: PathBuf,
	pub support_group: PathBuf,
	pub node_pid: Option<u32>,
	/// The sampler also stops when this process is gone.
	pub parent: u32,
	/// The role lines carry the placement of every thread on every this-many-th line.
	#[serde(default = "every_tenth")]
	pub placement_every: u64,
	/// An imitation's clock. With it the sampler does not pace itself: it takes one sample
	/// each time this file names a new request, stamps that sample's lines with the request's
	/// times, and writes the request's number to `<file>.served`. A fixture whose node asks
	/// for a sample just before each of its ticks gets ticks and samples on one clock of its
	/// own, so what its readers find does not depend on how the machine schedules either
	/// process. The runner sets this only for an imitation backend; a real arm has no such
	/// file and no profile can ask for one.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub clock: Option<PathBuf>,
}

/// A request on an imitation's clock: its number and the times its sample is stamped with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SampleRequest {
	pub seq: u64,
	pub t_unix_ns: u64,
	pub mono_ns: u64,
}

impl SampleRequest {
	/// Publishes the request: written beside the clock file and renamed onto it, so the
	/// sampler reads a whole request or the one before.
	pub fn publish(&self, clock: &Path) -> io::Result<()> {
		let mut pending = clock.as_os_str().to_owned();
		pending.push(".pending");
		std::fs::write(
			&pending,
			serde_json::to_vec(self).map_err(io::Error::other)?,
		)?;
		std::fs::rename(&pending, clock)
	}

	/// The number of the last request the sampler served, when it has served one.
	pub fn served(clock: &Path) -> Option<u64> {
		let mut served = clock.as_os_str().to_owned();
		served.push(".served");
		std::fs::read_to_string(served).ok()?.trim().parse().ok()
	}
}

/// One read of a small kernel file. `Ok(None)` is a file that is not there (the process
/// exited, the group was removed); an error is a file that is there and could not be read.
fn read_once(path: &Path) -> io::Result<Option<String>> {
	let mut buffer = vec![0u8; 64 * 1024];
	let opened = File::open(path);
	let mut file = match opened {
		Ok(file) => file,
		Err(error) if gone(&error) => return Ok(None),
		Err(error) => return Err(error),
	};
	let mut filled = 0;
	loop {
		match file.read(&mut buffer[filled..]) {
			Ok(0) => break,
			Ok(read) => {
				filled += read;
				// A kernel file is generated per read; one read is the whole of a small one.
				// Only a file larger than the buffer is continued.
				if filled < buffer.len() {
					break;
				}
				buffer.resize(buffer.len() * 2, 0);
			}
			Err(error) if gone(&error) => return Ok(None),
			Err(error) => return Err(error),
		}
	}
	Ok(Some(
		String::from_utf8_lossy(&buffer[..filled]).into_owned(),
	))
}

/// The error of a file whose process or group is no longer there.
fn gone(error: &io::Error) -> bool {
	error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(3)
}

fn text(path: &Path) -> Option<String> {
	read_once(path).ok().flatten()
}

fn unix_ns() -> u64 {
	let elapsed = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or_default();
	u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
}

fn monotonic_ns() -> u64 {
	let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
	u64::try_from(now.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap_or(0)
}

fn subdirectories(dir: &Path) -> io::Result<Vec<String>> {
	let mut names: Vec<String> = std::fs::read_dir(dir)?
		.flatten()
		.filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
		.filter_map(|entry| entry.file_name().into_string().ok())
		.collect();
	names.sort();
	Ok(names)
}

fn first_entry(dir: &Path) -> Option<String> {
	let mut names: Vec<String> = std::fs::read_dir(dir)
		.ok()?
		.flatten()
		.filter_map(|e| e.file_name().into_string().ok())
		.collect();
	names.sort();
	names.into_iter().next()
}

/// A file system's device number as the kernel prints it.
fn major_minor(dev: u64) -> String {
	let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff);
	let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
	format!("{major}:{minor}")
}

/// `some` and `full` totals of a pressure file, in microseconds.
fn pressure_totals(text: Option<&str>) -> (Option<u64>, Option<u64>) {
	let total = |kind: &str| {
		text?
			.lines()
			.find(|line| line.starts_with(kind))?
			.split_whitespace()
			.find_map(|word| word.strip_prefix("total="))?
			.parse()
			.ok()
	};
	(total("some"), total("full"))
}

fn keyed(text: &str, key: &str) -> Option<u64> {
	text.lines().find_map(|line| {
		line.strip_prefix(key)?
			.strip_prefix(' ')?
			.trim()
			.parse()
			.ok()
	})
}

/// One counter of a process's `io` file (`key: value` lines).
fn io_value(io: &str, key: &str) -> Option<u64> {
	io.lines().find_map(|line| {
		line.strip_prefix(key)?
			.strip_prefix(':')?
			.trim()
			.parse()
			.ok()
	})
}

/// The device stack of the work root, as the kernel names it now.
struct Devices {
	work_root_dev: Option<String>,
	dm_name: Option<String>,
	dm_parent: Option<String>,
	dm_parent_dev: Option<String>,
	disk: Option<String>,
	disk_dev: Option<String>,
}

impl Devices {
	fn discover(plan: &Plan) -> Self {
		let sys = &plan.roots.sys;
		let trimmed = |path: PathBuf| {
			text(&path)
				.map(|t| t.trim().to_owned())
				.filter(|t| !t.is_empty())
		};
		let work = sys.join("dev/block").join(&plan.work_dev);
		let dm_parent = first_entry(&work.join("slaves"));
		let class = |name: &str| sys.join("class/block").join(name);
		let dm_parent_dev = dm_parent
			.as_deref()
			.and_then(|name| trimmed(class(name).join("dev")));
		// The partition under the dm parent, and the disk that holds it.
		let partition = dm_parent
			.as_deref()
			.and_then(|name| first_entry(&class(name).join("slaves")));
		let disk = partition.as_deref().and_then(|name| {
			class(name)
				.canonicalize()
				.ok()?
				.parent()?
				.file_name()?
				.to_str()
				.map(str::to_owned)
		});
		Self {
			work_root_dev: std::fs::metadata(&plan.work_root)
				.ok()
				.map(|meta| major_minor(meta.dev())),
			dm_name: trimmed(work.join("dm/name")),
			dm_parent_dev,
			disk_dev: disk
				.as_deref()
				.and_then(|name| trimmed(class(name).join("dev"))),
			disk,
			dm_parent,
		}
	}

	/// The devices whose `io.stat` lines are kept: the work device and what is under it.
	fn stack(&self, work_dev: &str) -> Vec<String> {
		[
			Some(work_dev.to_owned()),
			self.dm_parent_dev.clone(),
			self.disk_dev.clone(),
		]
		.into_iter()
		.flatten()
		.collect()
	}
}

/// A group's `io.stat` on the stack's devices: `[rbytes, wbytes, rios, wios, dbytes, dios]`
/// each. A readable file without a device's line is no I/O on that device; `None` is a file
/// that could not be read.
fn io_stat(dir: &Path, stack: &[String]) -> Option<Value> {
	let text = text(&dir.join("io.stat"))?;
	let mut devices = Map::new();
	for line in text.lines() {
		let mut words = line.split_whitespace();
		let Some(device) = words
			.next()
			.filter(|device| stack.iter().any(|d| d == device))
		else {
			continue;
		};
		let mut counters = [0u64; 6];
		for word in words {
			let Some((key, value)) = word.split_once('=') else {
				continue;
			};
			let slot = ["rbytes", "wbytes", "rios", "wios", "dbytes", "dios"]
				.iter()
				.position(|k| *k == key);
			if let (Some(slot), Ok(value)) = (slot, value.parse()) {
				counters[slot] = value;
			}
		}
		devices.insert(device.to_owned(), json!(counters));
	}
	Some(Value::Object(devices))
}

/// A process's real uid, session, start time and command name, from one read of each file.
struct Process {
	pid: u32,
	uid: u32,
	session: u32,
	start_ticks: u64,
	comm: String,
}

/// `Ok(None)` is a process that exited during the enumeration, which is ordinary. An error is
/// a process that is there and could not be read.
fn process(proc_root: &Path, pid: u32) -> io::Result<Option<Process>> {
	let dir = proc_root.join(pid.to_string());
	let (Some(status), Some(stat)) = (
		read_once(&dir.join("status"))?,
		read_once(&dir.join("stat"))?,
	) else {
		return Ok(None);
	};
	let malformed = || io::Error::other(format!("{} is malformed", dir.display()));
	let uid = status
		.lines()
		.find_map(|line| {
			line.strip_prefix("Uid:")?
				.split_whitespace()
				.next()?
				.parse()
				.ok()
		})
		.ok_or_else(malformed)?;
	let (open, close) = (
		stat.find('(').ok_or_else(malformed)?,
		stat.rfind(')').ok_or_else(malformed)?,
	);
	let fields: Vec<&str> = stat[close + 1..].split_ascii_whitespace().collect();
	// After the name: state, parent, group, session, ...; the start time is the 20th.
	let field = |index: usize| -> io::Result<u64> {
		fields
			.get(index)
			.and_then(|field| field.parse().ok())
			.ok_or_else(malformed)
	};
	Ok(Some(Process {
		pid,
		uid,
		session: field(3)? as u32,
		start_ticks: field(19)?,
		comm: stat[open + 1..close]
			.chars()
			.filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
			.collect(),
	}))
}

fn pids(proc_root: &Path) -> io::Result<Vec<u32>> {
	let mut pids: Vec<u32> = std::fs::read_dir(proc_root)?
		.flatten()
		.filter_map(|entry| entry.file_name().to_str()?.parse().ok())
		.collect();
	pids.sort_unstable();
	Ok(pids)
}

struct Sampler<'a> {
	plan: &'a Plan,
	devices: Devices,
	stack: Vec<String>,
	tops: Vec<String>,
	users: Vec<String>,
	/// The boot time on the wall clock, in milliseconds, from the kernel's `btime`.
	boot_ms: Option<u64>,
	ticks_per_second: u64,
}

impl Sampler<'_> {
	fn enumerate(&mut self) {
		let root = &self.plan.roots.cgroup;
		self.tops = subdirectories(root).unwrap_or_default();
		let own = format!("user-{}.slice", self.plan.uid);
		self.users = subdirectories(&root.join("user.slice"))
			.unwrap_or_default()
			.into_iter()
			.filter(|name| name.starts_with("user-") && name.ends_with(".slice") && *name != own)
			.collect();
	}

	fn header(&self) -> Value {
		let plan = self.plan;
		let own = plan.roots.proc.join(std::process::id().to_string());
		let cpus = text(&own.join("status")).and_then(|status| {
			status.lines().find_map(|l| {
				l.strip_prefix("Cpus_allowed_list:")
					.map(|c| c.trim().to_owned())
			})
		});
		json!({
			"header": true,
			"t": unix_ns(),
			"work_root_dev": self.devices.work_root_dev,
			"work_dev": plan.work_dev,
			"dm_name": self.devices.dm_name,
			"dm_parent": self.devices.dm_parent,
			"dm_parent_dev": self.devices.dm_parent_dev,
			"disk": self.devices.disk,
			"disk_dev": self.devices.disk_dev,
			"sampler_pid": std::process::id(),
			"sampler_cpus": cpus,
			"session": plan.kit_session,
			"uid": plan.uid,
			"arm_unit": plan.arm_unit,
			"max_secs": plan.max_secs,
		})
	}

	fn other_users(&self) -> Value {
		let mut users = Map::new();
		for user in &self.users {
			let dir = self.plan.roots.cgroup.join("user.slice").join(user);
			let memory = text(&dir.join("memory.stat"));
			let (some, full) = pressure_totals(text(&dir.join("io.pressure")).as_deref());
			users.insert(
				user.clone(),
				json!({
					"cpu": text(&dir.join("cpu.stat")).and_then(|stat| keyed(&stat, "usage_usec")),
					"dirty": memory.as_deref().and_then(|stat| keyed(stat, "file_dirty")),
					"wb": memory.as_deref().and_then(|stat| keyed(stat, "file_writeback")),
					"iop": [some, full],
				}),
			);
		}
		Value::Object(users)
	}

	/// This user's processes outside the kit, and how many could not be read.
	fn own_processes(&self) -> (Vec<Value>, usize, bool) {
		let plan = self.plan;
		let Ok(pids) = pids(&plan.roots.proc) else {
			return (Vec::new(), 0, false);
		};
		let mut own = Vec::new();
		let mut unread = 0;
		for pid in pids {
			let process = match process(&plan.roots.proc, pid) {
				Ok(Some(process)) => process,
				// It exited while it was being read: an ordinary exit, not a failed read.
				Ok(None) => continue,
				Err(_) => {
					unread += 1;
					continue;
				}
			};
			if process.uid != plan.uid || Some(process.session) == plan.kit_session {
				continue;
			}
			let dir = plan.roots.proc.join(pid.to_string());
			let cgroup = text(&dir.join("cgroup"))
				.and_then(|text| {
					text.lines()
						.find_map(|line| line.strip_prefix("0::").map(str::to_owned))
				})
				.unwrap_or_default();
			let in_kit = cgroup == plan.kit_cgroup
				|| cgroup
					.strip_prefix(&plan.kit_cgroup)
					.is_some_and(|rest| rest.starts_with('/'));
			if in_kit {
				continue;
			}
			let io = text(&dir.join("io"));
			let bytes = |key: &str| io.as_deref().and_then(|io| io_value(io, key));
			let mut entry = json!({
				"pid": process.pid,
				"comm": process.comm,
				"cg": cgroup,
				"sid": process.session,
				"start": process.start_ticks,
				// When the process started, on the wall clock: the boot time plus its start
				// in clock ticks. The reader compares it with the measured window's start.
				"start_ms": self.boot_ms.map(|boot| boot + process.start_ticks * 1000 / self.ticks_per_second),
			});
			match (bytes("read_bytes"), bytes("write_bytes")) {
				(Some(read), Some(written)) => {
					entry["rb"] = json!(read);
					entry["wb"] = json!(written);
				}
				_ => entry["io"] = json!("unreadable"),
			}
			own.push(entry);
		}
		(own, unread, true)
	}

	fn host_line(&mut self, k: u64) -> Value {
		if k.is_multiple_of(10) {
			self.enumerate();
		}
		let root = &self.plan.roots.cgroup;
		let mut io = Map::new();
		let mut missing = Vec::new();
		let mut read = |name: &str, dir: &Path| match io_stat(dir, &self.stack) {
			Some(stat) => {
				io.insert(name.to_owned(), stat);
			}
			None => missing.push(name.to_owned()),
		};
		read("(root)", root);
		for top in &self.tops {
			read(top, &root.join(top));
		}
		let (own, unread, enumerated) = self.own_processes();
		let mut line = json!({
			"t": unix_ns(),
			"k": k,
			"io": io,
			"miss": missing,
			"ou": self.other_users(),
			"own": if enumerated { json!(own) } else { Value::Null },
			"own_unread": unread,
		});
		if k.is_multiple_of(10) {
			let mut kids = Map::new();
			let mut unreadable = Vec::new();
			let system = root.join("system.slice");
			for child in subdirectories(&system).unwrap_or_default() {
				match io_stat(&system.join(&child), &self.stack) {
					Some(stat) => {
						kids.insert(child, stat);
					}
					None => unreadable.push(child),
				}
			}
			line["tops"] = json!(self.tops);
			line["kids"] = Value::Object(kids);
			line["kmiss"] = json!(unreadable);
		}
		line
	}

	fn group(&self, dir: &Path) -> Value {
		let totals = |file: &str| {
			let (some, full) = pressure_totals(text(&dir.join(file)).as_deref());
			let mut totals = Map::new();
			for (kind, total) in [("some", some), ("full", full)] {
				if let Some(total) = total {
					totals.insert(kind.to_owned(), json!(total));
				}
			}
			Value::Object(totals)
		};
		json!({
			"cpu": totals("cpu.pressure"),
			"io": totals("io.pressure"),
			"memory": totals("memory.pressure"),
			"usage_usec": text(&dir.join("cpu.stat")).and_then(|stat| keyed(&stat, "usage_usec")),
		})
	}

	/// Every process in the arm's groups, with every live thread's allowed CPUs.
	fn placement(&self) -> Value {
		let plan = self.plan;
		let mut processes = Vec::new();
		for group in [&plan.support_group, &plan.node_group] {
			let listed = text(&group.join("cgroup.procs")).unwrap_or_default();
			for pid in listed.split_whitespace() {
				let dir = plan.roots.proc.join(pid);
				let Some(comm) = text(&dir.join("comm")) else {
					continue;
				};
				let cgroup = text(&dir.join("cgroup")).and_then(|t| {
					t.lines()
						.find_map(|line| line.strip_prefix("0::").map(str::to_owned))
				});
				let mut threads = Vec::new();
				for task in subdirectories(&dir.join("task")).unwrap_or_default() {
					let Some(status) = text(&dir.join("task").join(&task).join("status")) else {
						continue;
					};
					let allowed = status.lines().find_map(|line| {
						line.strip_prefix("Cpus_allowed_list:")
							.map(|cpus| cpus.trim().to_owned())
					});
					threads.push(
						json!({"tid": task.parse::<u64>().ok(), "cpus_allowed_list": allowed}),
					);
				}
				processes.push(json!({
					"pid": pid.parse::<u64>().ok(),
					"comm": comm.trim().chars().filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-')).collect::<String>(),
					"cgroup": cgroup,
					"threads": threads,
				}));
			}
		}
		json!(processes)
	}

	fn role_line(&self, k: u64) -> Value {
		let plan = self.plan;
		let proc_root = &plan.roots.proc;
		let host = |file: &str| {
			let (some, full) =
				pressure_totals(text(&proc_root.join("pressure").join(file)).as_deref());
			json!({"some": some, "full": full})
		};
		let node_io = plan
			.node_pid
			.and_then(|pid| text(&proc_root.join(pid.to_string()).join("io")))
			.map(|io| {
				let fields: BTreeMap<&str, u64> = io
					.lines()
					.filter_map(|line| line.split_once(": "))
					.filter_map(|(key, value)| Some((key, value.trim().parse().ok()?)))
					.collect();
				json!(fields)
			});
		let device = text(
			&plan
				.roots
				.sys
				.join("block")
				.join(&plan.block_device)
				.join("stat"),
		)
		.and_then(|stat| {
			let fields: Vec<u64> = stat
				.split_whitespace()
				.filter_map(|field| field.parse().ok())
				.collect();
			(fields.len() >= 10).then(|| {
				json!({"reads": fields[0], "sectors_read": fields[2], "writes": fields[4],
					"sectors_written": fields[6], "io_ticks_ms": fields[9]})
			})
		});
		// Jiffies per CPU: busy is everything but idle and iowait.
		let mut cpus = Map::new();
		for line in text(&proc_root.join("stat")).unwrap_or_default().lines() {
			let mut words = line.split_whitespace();
			let Some(cpu) = words
				.next()
				.and_then(|name| name.strip_prefix("cpu"))
				.filter(|n| !n.is_empty())
			else {
				continue;
			};
			let jiffies: Vec<u64> = words.filter_map(|word| word.parse().ok()).collect();
			if jiffies.len() >= 8 && cpu.bytes().all(|b| b.is_ascii_digit()) {
				let busy =
					jiffies[0] + jiffies[1] + jiffies[2] + jiffies[5] + jiffies[6] + jiffies[7];
				cpus.insert(cpu.to_owned(), json!([busy, jiffies[3] + jiffies[4]]));
			}
		}
		let mut line = json!({
			"t_unix_ns": unix_ns(),
			"node": self.group(&plan.node_group),
			"main": self.group(&plan.support_group),
			"node_io": node_io,
			"host_psi": {"cpu": host("cpu"), "io": host("io"), "memory": host("memory")},
			"dev": device,
			"cpu": cpus,
		});
		if k.is_multiple_of(self.plan.placement_every.max(1)) {
			line["placement"] = self.placement();
		}
		line
	}

	fn cgroup_line(&self) -> Value {
		let dir = &self.plan.node_group;
		let number = |file: &str| text(&dir.join(file)).and_then(|t| t.trim().parse::<u64>().ok());
		let flat = |file: &str| {
			text(&dir.join(file)).map(|text| {
				let fields: BTreeMap<&str, u64> = text
					.lines()
					.filter_map(|line| line.split_once(' '))
					.filter_map(|(key, value)| Some((key, value.trim().parse().ok()?)))
					.collect();
				json!(fields)
			})
		};
		let status = self
			.plan
			.node_pid
			.and_then(|pid| text(&self.plan.roots.proc.join(pid.to_string()).join("status")));
		let node = status.map(|status| {
			let fields: BTreeMap<&str, &str> = status
				.lines()
				.filter_map(|line| line.split_once(':'))
				.filter(|(key, _)| {
					matches!(
						*key,
						"Threads" | "VmRSS" | "RssAnon" | "RssFile" | "Cpus_allowed_list"
					)
				})
				.filter_map(|(key, value)| Some((key, value.split_whitespace().next()?)))
				.collect();
			json!(fields)
		});
		json!({
			"t_unix_ns": unix_ns(),
			"mono_ns": monotonic_ns(),
			"memory_current": number("memory.current"),
			"memory_peak": number("memory.peak"),
			"memory_swap_current": number("memory.swap.current"),
			"memory_events": flat("memory.events"),
			"memory_stat": flat("memory.stat"),
			"cpu_stat": flat("cpu.stat"),
			"node": node,
		})
	}
}

/// How a sampler run ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ended {
	pub samples: u64,
	pub stopped_by: &'static str,
}

fn append(file: &mut File, line: &Value) -> io::Result<()> {
	let mut bytes = line.to_string().into_bytes();
	bytes.push(b'\n');
	file.write_all(&bytes)
}

/// Runs the sampler until its stop file appears, its parent is gone, or its time is up.
pub fn run(plan: &Plan) -> io::Result<Ended> {
	let create = |name: &str| {
		std::fs::OpenOptions::new()
			.append(true)
			.create_new(true)
			.open(plan.out_dir.join(name))
	};
	let (mut host, mut roles, mut cgroup) = (
		create("host.jsonl")?,
		create("roles.jsonl")?,
		create("cgroup.jsonl")?,
	);
	let devices = Devices::discover(plan);
	let stack = devices.stack(&plan.work_dev);
	let mut sampler = Sampler {
		plan,
		devices,
		stack,
		tops: Vec::new(),
		users: Vec::new(),
		boot_ms: text(&plan.roots.proc.join("stat"))
			.and_then(|stat| keyed(&stat, "btime"))
			.map(|seconds| seconds * 1000),
		ticks_per_second: rustix::param::clock_ticks_per_second().max(1),
	};
	sampler.enumerate();
	append(&mut host, &sampler.header())?;

	let started = Instant::now();
	let interval = Duration::from_millis(plan.interval_ms);
	let parent = plan.roots.proc.join(plan.parent.to_string());
	let mut samples = 0u64;
	let mut served = None;
	let stopped_by = loop {
		if plan.stop_file.exists() {
			break "stop-file";
		}
		if started.elapsed() > Duration::from_secs(plan.max_secs) {
			break "max-secs";
		}
		if !parent.exists() {
			break "parent-gone";
		}
		// On an imitation's clock a sample is taken when one is asked for, and only then.
		let request = match &plan.clock {
			None => None,
			Some(clock) => {
				let asked = std::fs::read(clock)
					.ok()
					.and_then(|bytes| serde_json::from_slice::<SampleRequest>(&bytes).ok())
					.filter(|request| Some(request.seq) != served);
				let Some(request) = asked else {
					std::thread::sleep(Duration::from_millis(1));
					continue;
				};
				Some((clock, request))
			}
		};
		let (mut host_line, mut role_line, mut cgroup_line) = (
			sampler.host_line(samples),
			sampler.role_line(samples),
			sampler.cgroup_line(),
		);
		if let Some((_, request)) = &request {
			host_line["t"] = json!(request.t_unix_ns);
			role_line["t_unix_ns"] = json!(request.t_unix_ns);
			cgroup_line["t_unix_ns"] = json!(request.t_unix_ns);
			cgroup_line["mono_ns"] = json!(request.mono_ns);
		}
		append(&mut host, &host_line)?;
		append(&mut roles, &role_line)?;
		append(&mut cgroup, &cgroup_line)?;
		samples += 1;
		if let Some((clock, request)) = request {
			// The lines are written before the request counts as served.
			served = Some(request.seq);
			let mut record = clock.as_os_str().to_owned();
			record.push(".served");
			std::fs::write(record, format!("{}\n", request.seq))?;
			continue;
		}
		// The next line is due one interval after this one was due, whatever the lines cost.
		let due = interval * u32::try_from(samples).unwrap_or(u32::MAX);
		std::thread::sleep(due.saturating_sub(started.elapsed()));
	};

	// The sampler's own cost: its CPU ticks and its I/O.
	let own = plan.roots.proc.join(std::process::id().to_string());
	let stat = text(&own.join("stat")).unwrap_or_default();
	let fields: Vec<&str> = stat
		.rfind(')')
		.map(|close| stat[close + 1..].split_ascii_whitespace().collect())
		.unwrap_or_default();
	// After the name: the state is field 0, and user, system, children's user and children's
	// system time are fields 11 to 14.
	let ticks = |index: usize| {
		fields
			.get(index)
			.and_then(|field| field.parse::<u64>().ok())
	};
	let io = text(&own.join("io")).unwrap_or_default();
	let io_field = |key: &str| io_value(&io, key);
	append(
		&mut host,
		&json!({
			"end": true,
			"t": unix_ns(),
			"samples": samples,
			"self": {
				"utime_ticks": ticks(11),
				"stime_ticks": ticks(12),
				"cutime_ticks": ticks(13),
				"cstime_ticks": ticks(14),
				"clk_tck": rustix::param::clock_ticks_per_second(),
				"rchar": io_field("rchar"),
				"wchar": io_field("wchar"),
				"read_bytes": io_field("read_bytes"),
				"write_bytes": io_field("write_bytes"),
			},
			"stopped_by": stopped_by,
		}),
	)?;
	Ok(Ended {
		samples,
		stopped_by,
	})
}

fn every_tenth() -> u64 {
	10
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_device_number_prints_as_the_kernel_prints_it() {
		assert_eq!(major_minor((252 << 8) | 1), "252:1");
		assert_eq!(major_minor(259 << 8), "259:0");
	}

	#[test]
	fn pressure_totals_are_read_per_kind_and_a_missing_kind_is_none() {
		let text =
			"some avg10=1.11 avg60=0.90 avg300=0.29 total=1410801\nfull avg10=0.00 total=181900\n";
		assert_eq!(
			pressure_totals(Some(text)),
			(Some(1_410_801), Some(181_900))
		);
		assert_eq!(
			pressure_totals(Some("some avg10=0.00 total=7\n")),
			(Some(7), None)
		);
		assert_eq!(pressure_totals(None), (None, None));
	}
}
