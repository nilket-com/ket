//! Test support: an imitation of the kernel's side of a cgroup tree, and of a host around it.
#![allow(dead_code)]

use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};

use nilket_experiment::cgroup::CgroupFs;
use nilket_experiment::procfs;

pub const PRESSURE: &str = "some avg10=0.00 avg60=0.00 avg300=0.00 total=7\n\
                        full avg10=0.00 avg60=0.00 avg300=0.00 total=3\n";

/// What the imitation gets wrong on purpose.
#[derive(Default)]
pub struct Faults {
	/// The cpuset written to a group does not become its effective cpuset.
	pub cpuset_does_not_take_effect: bool,
	/// The group's process list cannot be read.
	pub processes_unreadable: AtomicBool,
	/// The group's kill switch refuses the write.
	pub kill_refused: bool,
	/// Not a fault: this imitation's sampler serves the node's requests for samples instead
	/// of pacing itself, which only an imitation can ask of the runner.
	pub samples_on_request: bool,
}

/// The kernel's side of a cgroup tree, over a plain directory. A group's members are the
/// live processes of the process groups whose leaders wrote themselves into `cgroup.procs`,
/// which is how the imitation sees children the way the kernel's inheritance does.
pub struct FakeKernel {
	pub faults: Faults,
}

impl FakeKernel {
	pub fn tree(dir: &Path, controllers: &str) -> PathBuf {
		let root = dir.join("delegated");
		std::fs::create_dir(&root).unwrap();
		std::fs::write(root.join("cgroup.controllers"), format!("{controllers}\n")).unwrap();
		std::fs::write(root.join("cgroup.subtree_control"), "").unwrap();
		std::fs::write(root.join("cgroup.procs"), "").unwrap();
		root
	}

	pub fn members(&self, group: &Path) -> Vec<u32> {
		let leaders: Vec<u32> = std::fs::read_to_string(group.join("cgroup.procs"))
			.unwrap_or_default()
			.split_whitespace()
			.filter_map(|pid| pid.parse().ok())
			.collect();
		// Each stat line is read with one call: a process that executes between two calls
		// would otherwise give the halves of two different lines.
		let mut members: Vec<u32> = procfs::pids()
			.unwrap()
			.into_iter()
			.filter(|pid| {
				procfs::stat(*pid)
					.is_some_and(|stat| stat.state != 'Z' && leaders.contains(&stat.process_group))
			})
			.collect();
		members.sort_unstable();
		members
	}
}

impl CgroupFs for FakeKernel {
	fn make_dir(&self, path: &Path) -> io::Result<()> {
		std::fs::create_dir(path)?;
		for (file, text) in [
			("cgroup.procs", ""),
			("cgroup.kill", ""),
			("memory.max", "max\n"),
			("memory.swap.max", "max\n"),
			("cpuset.cpus", ""),
			("cpuset.cpus.effective", "0-23\n"),
			("memory.current", "69996544\n"),
			("memory.peak", "530018304\n"),
			("memory.stat", "anon 4096\nfile 266592256\n"),
			("memory.events", "low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n"),
			(
				"cpu.stat",
				"usage_usec 5759461\nuser_usec 4828566\nsystem_usec 930895\n",
			),
			(
				"io.stat",
				"259:0 rbytes=758145024 wbytes=25399508992 rios=10 wios=20\n",
			),
			("cpu.pressure", PRESSURE),
			("io.pressure", PRESSURE),
			("memory.pressure", PRESSURE),
		] {
			std::fs::write(path.join(file), text)?;
		}
		// A group has the controllers its parent turned on for its children.
		let inherited =
			std::fs::read_to_string(path.parent().unwrap().join("cgroup.subtree_control"))
				.unwrap_or_default();
		std::fs::write(path.join("cgroup.controllers"), inherited)?;
		std::fs::write(path.join("cgroup.subtree_control"), "")
	}

	fn remove_dir(&self, path: &Path) -> io::Result<()> {
		if !self.members(path).is_empty() {
			return Err(io::Error::new(
				io::ErrorKind::ResourceBusy,
				"the group is not empty",
			));
		}
		std::fs::remove_dir_all(path)
	}

	fn read(&self, path: &Path) -> io::Result<String> {
		if path.file_name().is_some_and(|name| name == "cgroup.procs") {
			if self.faults.processes_unreadable.load(Ordering::Relaxed) {
				return Err(io::Error::new(
					io::ErrorKind::PermissionDenied,
					"not readable",
				));
			}
			let group = path.parent().unwrap();
			if !group.is_dir() {
				return Err(io::Error::new(io::ErrorKind::NotFound, "no such group"));
			}
			let members: Vec<String> = self.members(group).iter().map(u32::to_string).collect();
			return Ok(members.join("\n"));
		}
		std::fs::read_to_string(path)
	}

	fn samples_on_request(&self) -> bool {
		self.faults.samples_on_request
	}

	fn write(&self, path: &Path, text: &str) -> io::Result<()> {
		if !path.is_file() {
			return Err(io::Error::new(
				io::ErrorKind::NotFound,
				"no such interface file",
			));
		}
		let group = path.parent().unwrap();
		match path.file_name().and_then(|name| name.to_str()).unwrap() {
			"cgroup.kill" => {
				if self.faults.kill_refused {
					return Err(io::Error::new(io::ErrorKind::PermissionDenied, "refused"));
				}
				for pid in self.members(group) {
					Command::new("kill")
						.arg("-KILL")
						.arg(pid.to_string())
						.status()?;
				}
				Ok(())
			}
			"cgroup.subtree_control" => {
				// A group that holds a process cannot turn controllers on for its children.
				if !std::fs::read_to_string(group.join("cgroup.procs"))?
					.trim()
					.is_empty()
				{
					return Err(io::Error::new(
						io::ErrorKind::ResourceBusy,
						"the group holds a process",
					));
				}
				std::fs::write(path, format!("{}\n", text.replace('+', "")))
			}
			"cgroup.procs" => {
				// Entering a group leaves the parent group.
				let parent = group.parent().unwrap().join("cgroup.procs");
				if let Ok(listed) = std::fs::read_to_string(&parent) {
					let kept: Vec<&str> = listed.lines().filter(|pid| *pid != text).collect();
					std::fs::write(&parent, kept.join("\n"))?;
				}
				let mut entered = std::fs::read_to_string(path)?;
				entered.push_str(&format!("{text}\n"));
				std::fs::write(path, entered)
			}
			"cpuset.cpus" => {
				std::fs::write(path, format!("{text}\n"))?;
				if !self.faults.cpuset_does_not_take_effect {
					std::fs::write(group.join("cpuset.cpus.effective"), format!("{text}\n"))?;
				}
				Ok(())
			}
			_ => std::fs::write(path, format!("{text}\n")),
		}
	}
}

/// A host around an imitation cgroup tree: a cgroup mount with a delegated scope in it, a
/// `/sys` with the work device's stack, and a `/proc` that shows the processes of the
/// imitation's groups the way the kernel would (their cgroup, their CPU set), kept current by
/// a background thread. Real processes run in it; nothing here needs a privilege.
pub struct ImitationHost {
	pub roots: nilket_experiment::sampler::Roots,
	/// The delegated scope, as a directory and as a process's cgroup file names it.
	pub scope: PathBuf,
	pub kit_cgroup: String,
	/// The device of the directory the imitation lives in, as `major:minor`.
	pub work_dev: String,
	pub uid: u32,
	outside: std::sync::Arc<std::sync::Mutex<Vec<(u32, String, bool)>>>,
	stop: std::sync::Arc<AtomicBool>,
	thread: Option<std::thread::JoinHandle<()>>,
}

pub const IMITATION_DISK: &str = "imitdisk";
pub const IMITATION_DISK_DEV: &str = "259:9";
pub const IMITATION_DM_NAME: &str = "imitation-lv";
pub const IMITATION_DM_PARENT_DEV: &str = "253:9";

fn put(path: &Path, text: &str) {
	std::fs::create_dir_all(path.parent().unwrap()).unwrap();
	// Written beside and renamed, so a reader never sees half a file.
	let beside = path.with_extension("writing");
	std::fs::write(&beside, text).unwrap();
	std::fs::rename(&beside, path).unwrap();
}

fn read_once(path: &Path) -> Option<String> {
	use std::io::Read;
	let mut buffer = vec![0u8; 16 * 1024];
	let read = std::fs::File::open(path).ok()?.read(&mut buffer).ok()?;
	Some(String::from_utf8_lossy(&buffer[..read]).into_owned())
}

/// The live processes of a group: those in the process groups whose leaders entered it.
pub fn group_members(group: &Path) -> Vec<u32> {
	FakeKernel {
		faults: Faults::default(),
	}
	.members(group)
}

impl ImitationHost {
	pub fn new(dir: &Path) -> Self {
		use std::os::unix::fs::MetadataExt;
		let uid = std::fs::metadata("/proc/self").unwrap().uid();
		std::fs::create_dir_all(dir).unwrap();
		let device = std::fs::metadata(dir).unwrap().dev();
		let work_dev = format!(
			"{}:{}",
			((device >> 8) & 0xfff) | ((device >> 32) & !0xfff),
			(device & 0xff) | ((device >> 12) & !0xff)
		);
		let (mount, proc_root, sys) = (dir.join("cgroup"), dir.join("proc"), dir.join("sys"));

		let io = format!("{work_dev} rbytes=1000 wbytes=2000 rios=1 wios=2 dbytes=0 dios=0\n");
		put(&mount.join("io.stat"), &io);
		put(&mount.join("system.slice/io.stat"), &io);
		put(&mount.join("init.scope/io.stat"), "");
		put(&mount.join("user.slice/io.stat"), &io);
		let kit_cgroup =
			format!("/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/run-1.scope");
		let scope = mount.join(kit_cgroup.trim_start_matches('/'));
		put(
			&scope.join("cgroup.controllers"),
			"cpuset cpu io memory pids\n",
		);
		put(&scope.join("cgroup.subtree_control"), "");
		put(
			&scope.join("cgroup.procs"),
			&format!("{}\n", std::process::id()),
		);

		put(
			&sys.join("dev/block").join(&work_dev).join("dm/name"),
			&format!("{IMITATION_DM_NAME}\n"),
		);
		std::fs::create_dir_all(sys.join("dev/block").join(&work_dev).join("slaves/dm-9")).unwrap();
		put(
			&sys.join("class/block/dm-9/dev"),
			&format!("{IMITATION_DM_PARENT_DEV}\n"),
		);
		let partition = format!("{IMITATION_DISK}p1");
		std::fs::create_dir_all(sys.join("class/block/dm-9/slaves").join(&partition)).unwrap();
		std::fs::create_dir_all(sys.join("devices").join(IMITATION_DISK).join(&partition)).unwrap();
		std::os::unix::fs::symlink(
			format!("../../devices/{IMITATION_DISK}/{partition}"),
			sys.join("class/block").join(&partition),
		)
		.unwrap();
		put(
			&sys.join("class/block").join(IMITATION_DISK).join("dev"),
			&format!("{IMITATION_DISK_DEV}\n"),
		);
		put(
			&sys.join("block").join(IMITATION_DISK).join("stat"),
			"100 0 2000 0 300 0 4000 0 0 5000 0\n",
		);

		let mut stat = String::from("cpu  10 0 5 100 2 0 1 0 0 0\n");
		for cpu in 16..24 {
			stat.push_str(&format!("cpu{cpu} 10 0 5 100 2 0 1 0 0 0\n"));
		}
		stat.push_str("btime 1796000000\n");
		put(&proc_root.join("stat"), &stat);
		for file in ["cpu", "io", "memory"] {
			put(&proc_root.join("pressure").join(file), PRESSURE);
		}

		let outside = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
		let stop = std::sync::Arc::new(AtomicBool::new(false));
		let thread = {
			let (scope, proc_root, kit, outside, stop) = (
				scope.clone(),
				proc_root.clone(),
				kit_cgroup.clone(),
				outside.clone(),
				stop.clone(),
			);
			std::thread::spawn(move || {
				let mut round = 0u64;
				let mut written = std::collections::HashMap::new();
				while !stop.load(Ordering::Relaxed) {
					show_processes(
						&scope,
						&proc_root,
						&kit,
						uid,
						&outside.lock().unwrap(),
						round,
						&mut written,
					);
					round += 1;
					std::thread::sleep(std::time::Duration::from_millis(20));
				}
			})
		};
		Self {
			roots: nilket_experiment::sampler::Roots {
				cgroup: mount,
				proc: proc_root,
				sys,
			},
			scope,
			kit_cgroup,
			work_dev,
			uid,
			outside,
			stop,
			thread: Some(thread),
		}
	}

	/// Shows a process of this user outside the kit: a name, and whether it keeps writing.
	pub fn show_outside_process(&self, pid: u32, name: &str, writes: bool) {
		self.outside
			.lock()
			.unwrap()
			.push((pid, name.to_owned(), writes));
	}
}

impl Drop for ImitationHost {
	fn drop(&mut self) {
		self.stop.store(true, Ordering::Relaxed);
		if let Some(thread) = self.thread.take() {
			let _ = thread.join();
		}
	}
}

/// One round of the imitation's `/proc`: every live process of the scope's groups, with the
/// cgroup and CPU set its group gives it, and the processes shown from outside the kit.
fn show_processes(
	scope: &Path,
	proc_root: &Path,
	kit: &str,
	uid: u32,
	outside: &[(u32, String, bool)],
	round: u64,
	written: &mut std::collections::HashMap<PathBuf, String>,
) {
	let mut groups = vec![scope.join("runner")];
	if let Ok(arms) = std::fs::read_dir(scope.join("arms")) {
		groups.extend(
			arms.flatten()
				.map(|entry| entry.path())
				.filter(|path| path.is_dir()),
		);
	}
	// A file is written only when what it says changed, and the host's processes are listed
	// once a round for all groups: the imitation must not be the load on the machine.
	let mut put = |path: &Path, text: &str| {
		if written.get(path).map(String::as_str) != Some(text) {
			put(path, text);
			written.insert(path.to_owned(), text.to_owned());
		}
	};
	let live: Vec<(u32, u32)> = procfs::pids()
		.unwrap_or_default()
		.into_iter()
		.filter_map(|pid| Some((pid, procfs::stat(pid).filter(|stat| stat.state != 'Z')?)))
		.map(|(pid, stat)| (pid, stat.process_group))
		.collect();
	let mut shown: Vec<u32> = outside.iter().map(|(pid, ..)| *pid).collect();
	for group in groups {
		let Ok(relative) = group.strip_prefix(scope) else {
			continue;
		};
		let cpus = std::fs::read_to_string(group.join("cpuset.cpus.effective"))
			.map_or_else(|_| "0-23".to_owned(), |cpus| cpus.trim().to_owned());
		let leaders: Vec<u32> = std::fs::read_to_string(group.join("cgroup.procs"))
			.unwrap_or_default()
			.split_whitespace()
			.filter_map(|pid| pid.parse().ok())
			.collect();
		let mut members: Vec<u32> = live
			.iter()
			.filter(|(_, process_group)| leaders.contains(process_group))
			.map(|(pid, _)| *pid)
			.collect();
		// The control process is in its leaf whether or not it leads a process group.
		if relative == Path::new("runner") {
			members.push(std::process::id());
		}
		for pid in members {
			let real = PathBuf::from(format!("/proc/{pid}"));
			let (Some(comm), Some(stat)) =
				(read_once(&real.join("comm")), read_once(&real.join("stat")))
			else {
				continue;
			};
			let dir = proc_root.join(pid.to_string());
			put(
				&dir.join("cgroup"),
				&format!("0::{kit}/{}\n", relative.display()),
			);
			put(&dir.join("comm"), &comm);
			put(&dir.join("stat"), &stat);
			put(
				&dir.join("status"),
				&format!(
					"Name:\t{}\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\nCpus_allowed_list:\t{cpus}\n",
					comm.trim()
				),
			);
			if let Some(io) = read_once(&real.join("io")) {
				put(&dir.join("io"), &io);
			}
			for task in std::fs::read_dir(real.join("task"))
				.into_iter()
				.flatten()
				.flatten()
			{
				put(
					&dir.join("task").join(task.file_name()).join("status"),
					&format!("Cpus_allowed_list:\t{cpus}\n"),
				);
			}
			shown.push(pid);
		}
	}
	for (pid, name, writes) in outside {
		let dir = proc_root.join(pid.to_string());
		put(
			&dir.join("status"),
			&format!("Name:\t{name}\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\n"),
		);
		put(
			&dir.join("stat"),
			&format!(
				"{pid} ({name}) S 1 {pid} {pid} 0 -1 4194304 1 0 0 0 1 1 0 0 20 0 1 0 12345 100 200\n"
			),
		);
		put(
			&dir.join("cgroup"),
			&format!("0::/user.slice/user-{uid}.slice/session-5.scope\n"),
		);
		let written = if *writes { round * 4096 } else { 0 };
		put(
			&dir.join("io"),
			&format!("rchar: 1\nwchar: 2\nread_bytes: 8192\nwrite_bytes: {written}\n"),
		);
	}
	// A process that is gone is no longer shown.
	for entry in std::fs::read_dir(proc_root).into_iter().flatten().flatten() {
		let pid = entry
			.file_name()
			.to_str()
			.and_then(|name| name.parse::<u32>().ok());
		if pid.is_some_and(|pid| !shown.contains(&pid)) {
			let _ = std::fs::remove_dir_all(entry.path());
			written.retain(|path, _| !path.starts_with(entry.path()));
		}
	}
}
