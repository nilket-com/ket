//! One host arm: three roles in groups the runner owns, sampled by the runner's sampler,
//! recorded, sealed and summarized.
//!
//! The order within an arm: the node starts in its group and must report ready; the sampler
//! starts in its own group; the release is published; the driver runs in the support group
//! within the arm's wall cap; the node is asked to stop and is killed if it does not; the
//! evaluator runs; the sampler is stopped; the groups must read empty and are removed. Then
//! the record is written and sealed with the block, and the summary and the isolation reading
//! are read from what is on disk.
//!
//! Whatever goes wrong after a group exists, everything in the arm's groups is killed and the
//! groups are removed before the arm returns.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::cgroup::{
	ArmGroup, ArmProcessRecord, CgroupFs, Delegated, Limits, RoleStart, Started, finish_in_group,
	start_in_group,
};
use crate::evidence::{self, Events, unix_ns, write_json_new, write_new};
use crate::exact;
use crate::interference::{self, Inputs};
use crate::profile::{ArmProfile, HostProfile, NodeStop, RoleLimits, Roles, Shape, Timestamps};
use crate::sampler::{Plan, Roots};
use crate::summarize;

/// Everything one host arm is given.
pub struct HostArm<'a, F> {
	pub tree: &'a Delegated<F>,
	/// This runner's executable and its digest.
	pub runner: &'a Path,
	pub runner_sha256: &'a str,
	pub arm: &'a ArmProfile,
	/// `default` or `treatment`, for the progress log.
	pub role: &'a str,
	/// `A` or `B`: the arm's group prefix.
	pub letter: &'a str,
	pub other_node_sha256: &'a str,
	pub host: &'a HostProfile,
	pub shape: &'a Shape,
	pub timestamps: Timestamps,
	/// The arm's directory, which already holds its admission.
	pub dir: &'a Path,
	/// The block's identity for the roles: the arm's label and the run's serial id.
	pub block_id: &'a str,
	/// The kit: the adopted scope as a process's cgroup file shows it, and the launch session.
	pub kit_cgroup: &'a str,
	pub kit_session: Option<u32>,
	pub uid: u32,
}

/// How a host arm ended.
pub enum HostArmEnd {
	/// The arm could not be started; nothing of it ran to its release.
	Abort(String),
	/// The arm ran. `exit` is `exit=0` only when every role ended as it should.
	Ended {
		exit: String,
		summary: Value,
		isolation: Value,
		census: Value,
	},
}

fn limits(role: &RoleLimits) -> Limits {
	Limits {
		memory_max: role.memory_max,
		memory_swap_max: role.memory_swap_max,
		cpuset_cpus: role.cpus.clone(),
	}
}

fn io(path: &Path) -> impl Fn(std::io::Error) -> String + '_ {
	move |error| format!("{}: {error}", path.display())
}

fn exit_code(exit: &str) -> Value {
	exit.strip_prefix("exit=")
		.and_then(|code| code.parse::<i64>().ok())
		.map_or(Value::Null, Value::from)
}

fn words(arm: &ArmProfile, command: &[String], block: &Path) -> Vec<OsString> {
	arm.resolve(command, Some(block))
		.into_iter()
		.map(PathBuf::into_os_string)
		.collect()
}

/// The driver's command, which may name the node's process.
fn drive_words(arm: &ArmProfile, command: &[String], block: &Path, node_pid: u32) -> Vec<OsString> {
	let named: Vec<String> = command
		.iter()
		.map(|word| word.replace("{node_pid}", &node_pid.to_string()))
		.collect();
	words(arm, &named, block)
}

/// The variables the node alone is executed with, a pinned file by its path.
fn node_env(arm: &ArmProfile, roles: &Roles) -> Vec<(OsString, OsString)> {
	roles
		.node_env
		.iter()
		.map(|(name, value)| {
			let value = match value.strip_prefix('@') {
				Some(pin) => arm.pins[pin].path.clone().into_os_string(),
				None => value.into(),
			};
			(name.into(), value)
		})
		.collect()
}

/// A role's start: its records in the arm's directory, both of its output streams in one
/// file of the block.
fn role_start<'a>(
	arm: &'a HostArm<'_, impl CgroupFs>,
	program: &'a [OsString],
	name: &'a str,
	command: &[String],
	env: &'a [(OsString, OsString)],
	log: &'a Path,
) -> Result<RoleStart<'a>, String> {
	Ok(RoleStart {
		program,
		dir: arm.dir,
		name,
		pinned: Some(pin_of(arm.arm, command)?),
		env,
		log: Some(log),
	})
}

/// The three groups of one arm. Dropping them removes nothing: `close` does, explicitly.
struct Groups<'a, F> {
	node: ArmGroup<'a, F>,
	support: ArmGroup<'a, F>,
	sampler: ArmGroup<'a, F>,
}

impl<F: CgroupFs> Groups<'_, F> {
	/// Kills whatever is left in the arm's groups and removes them. Returns what it found:
	/// processes left before the kill (or that the list could not be read), and each removal.
	fn close(self, wait: Duration) -> Value {
		let mut report = serde_json::Map::new();
		let mut complete = true;
		// The number of processes left is a number only when every group's list was read.
		let mut left_total = Some(0usize);
		for (name, group) in [
			("node", self.node),
			("support", self.support),
			("sampler", self.sampler),
		] {
			let left = group.wait_empty(Duration::ZERO);
			if left != Ok(0) {
				let _ = group.kill_all();
			}
			let after = group.wait_empty(wait);
			let removed = group.remove();
			complete &= left.is_ok() && after == Ok(0) && removed.is_ok();
			left_total = left_total
				.zip(left.as_ref().ok())
				.map(|(total, left)| total + left);
			let shown = |result: &Result<usize, String>| match result {
				Ok(count) => json!(count),
				Err(error) => json!({"unavailable": error}),
			};
			report.insert(
				name.to_owned(),
				json!({
					"left_at_end": shown(&left),
					"left_after_kill": shown(&after),
					"removed": match &removed { Ok(()) => json!(true), Err(error) => json!({"failed": error}) },
				}),
			);
		}
		json!({"groups": report, "processes": left_total, "complete": complete})
	}
}

/// What the roles left on record, for the arm's `roles.json`.
fn role_json(record: &ArmProcessRecord) -> Value {
	let mut value = record.to_json();
	// The full accounting is in the record's final files; the role record keeps the outcome.
	if let Some(object) = value.as_object_mut() {
		object.remove("accounting");
	}
	value
}

/// Asks the node to stop the way its profile says.
fn request_stop(node: &Started, block: &Path, stop: NodeStop) -> Result<(), String> {
	match stop {
		NodeStop::StopFile => write_new(&block.join("stop"), b"").map_err(io(block)),
		NodeStop::Sigterm => {
			let pid = i32::try_from(node.pid())
				.ok()
				.and_then(rustix::process::Pid::from_raw);
			let pid = pid.ok_or_else(|| format!("{} is not a process id", node.pid()))?;
			rustix::process::kill_process(pid, rustix::process::Signal::TERM)
				.map_err(|error| format!("signalling the node: {error}"))
		}
	}
}

/// Runs the arm. `Err` is a failure of the runner itself after which the arm's groups have
/// still been emptied and removed.
pub fn run<F: CgroupFs>(arm: &HostArm<'_, F>, events: &mut Events) -> Result<HostArmEnd, String> {
	let dir = arm.dir;
	let label = arm.arm.label.as_str();
	let block = dir.join("block");
	let record = dir.join(format!("cap-{label}")).join("record");
	let samples = dir.join("samples");
	for made in [&block, &record, &samples] {
		std::fs::create_dir_all(made).map_err(io(made))?;
	}
	let manifest = &arm.arm.pins["manifest"].path;
	std::fs::copy(manifest, block.join("manifest.json")).map_err(io(manifest))?;
	write_json_new(
		&block.join("expected-pair.json"),
		&json!({"pair_barrier": dir.display().to_string()}),
	)
	.map_err(io(&block))?;
	write_json_new(
		&block.join("block-id.json"),
		&json!({"block_id": arm.block_id}),
	)
	.map_err(io(&block))?;
	let roles_profile = arm.arm.roles.as_ref().ok_or("a host arm without roles")?;
	for (name, value) in &roles_profile.block_files {
		write_json_new(&block.join(name), value).map_err(io(&block))?;
	}

	let group_name = |role: &str| format!("{}-{role}", arm.letter);
	// An arm that ends before any of its groups held a process has written nothing into its
	// block but the runner's own files, and says so in the same record every other end writes.
	let nothing_ran = || {
		write_json_new(
			&dir.join("working-data.json"),
			&dispose_working_data(&block, dir, Quiescence::NothingStarted),
		)
		.map_err(io(dir))
	};
	let node_group = match arm
		.tree
		.create_arm(&group_name("node"), &limits(&arm.host.node))
	{
		Ok(group) => group,
		Err(why) => {
			nothing_ran()?;
			return Err(why);
		}
	};
	let support_group = match arm
		.tree
		.create_arm(&group_name("support"), &limits(&arm.host.support))
	{
		Ok(group) => group,
		Err(why) => {
			let undone = [node_group.remove()];
			nothing_ran()?;
			return Ok(HostArmEnd::Abort(with_removals(why, &undone)));
		}
	};
	let sampler_group = match arm
		.tree
		.create_arm(&group_name("sampler"), &limits(&arm.host.sampler))
	{
		Ok(group) => group,
		Err(why) => {
			let undone = [node_group.remove(), support_group.remove()];
			nothing_ran()?;
			return Ok(HostArmEnd::Abort(with_removals(why, &undone)));
		}
	};
	let groups = Groups {
		node: node_group,
		support: support_group,
		sampler: sampler_group,
	};
	let kill_wait = Duration::from_millis(arm.host.kill_wait_ms);

	let outcome = roles(arm, &groups, &block, &samples, events);
	// Whatever happened, the arm's groups are emptied and removed here, and what that found
	// is written and carried whether the arm ran, aborted or failed.
	let closed = groups.close(kill_wait);
	let census = census_of(label, &closed, dir);
	let written = write_json_new(&dir.join("cleanup.json"), &census).map_err(io(dir));
	// And whatever happened, the roles' working data leaves the block, once nothing of the
	// arm can still be writing it: every group was read empty and removed. A node that
	// aborted made its store and keys too. When the groups could not be shown empty, a writer
	// may still run; then nothing is touched, and nothing here is sealed.
	let quiescence = if closed["complete"] == true {
		Quiescence::GroupsEmptyAndRemoved
	} else {
		Quiescence::NotShown
	};
	let working = dispose_working_data(&block, dir, quiescence);
	let working_written = write_json_new(&dir.join("working-data.json"), &working).map_err(io(dir));
	let quiescent = working["quiescent"] == true;
	let left = working["left"].as_array().map_or(0, Vec::len);
	let clean = census["complete"] == true && census["processes"] == 0 && census["scratch"] == 0;
	let mut unclean = if clean {
		String::new()
	} else {
		format!(
			"; the arm's cleanup census is not clean: processes {}, scratch {}, complete {}",
			census["processes"], census["scratch"], census["complete"]
		)
	};
	if !quiescent {
		unclean.push_str(
			"; the arm's groups were not shown empty and removed, so its block is not sealed",
		);
	}
	if left > 0 {
		unclean.push_str(&format!(
			"; working data could not be taken out of the block ({}), so it is not sealed",
			working["left"]
		));
	}
	let ran = match outcome {
		Ok(Ok(ran)) => {
			written?;
			working_written?;
			ran
		}
		Ok(Err(abort)) => {
			written?;
			working_written?;
			return Ok(HostArmEnd::Abort(format!("{abort}{unclean}")));
		}
		Err(why) => {
			let unwritten = written
				.and(working_written)
				.err()
				.map_or_else(String::new, |error| {
					format!("; and the arm's cleanup record could not be written: {error}")
				});
			return Err(format!("{why}{unclean}{unwritten}"));
		}
	};
	if left > 0 || !quiescent {
		// The original outcome is the roles' own; what stops here is the seal.
		return Err(format!("the arm ended with {}{unclean}", ran.exit));
	}
	// The record in the files the summary reads, then both seals.
	write_record(arm, &ran, &block, &record, &samples)?;
	write_json_new(&record.join("working-data.json"), &working).map_err(io(&record))?;
	evidence::seal(&block).map_err(io(&block))?;
	evidence::seal(&record).map_err(io(&record))?;

	let summary = match summarize::summarize(&block, &record, false, arm.timestamps, arm.shape) {
		Ok(summary) => summary,
		Err(error) => {
			write_new(&dir.join("summary.error"), format!("{error}\n").as_bytes())
				.map_err(io(dir))?;
			Value::Null
		}
	};
	write_json_new(&dir.join("summary.json"), &summary).map_err(io(dir))?;
	let isolation = isolation_reading(arm, &block, &samples)?;
	write_json_new(&dir.join("isolation.json"), &isolation).map_err(io(dir))?;
	Ok(HostArmEnd::Ended {
		exit: ran.exit.clone(),
		summary,
		isolation,
		census,
	})
}

/// Disposes of the block's subdirectories and says what became of each. A block's evidence
/// is the files directly in it. What a role keeps in a directory of its own there is its
/// working data (a node's store, its object tier, its keys, its control files): large, never
/// read by the summary, and in part secret, so it is never sealed.
///
/// This runs on every end of an arm that created its block, after its groups are gone:
/// a node that made its store and keys and then failed its readiness or its preload leaves
/// them just as a node that ran does. Each directory is counted and removed. One that cannot
/// be removed is moved out of the evidence directory, beside it, where no seal reaches. One
/// that can be neither removed nor moved is `left`, and a block with something left is not
/// sealed, nor is the run's directory. Nothing here fails: what could not be done is in the
/// report.
///
/// Disposal needs proof that nothing of the arm still writes: its groups were each read
/// empty and removed. Without that proof a role's process may be alive in a group that could
/// not be emptied, so the directories are listed as `left` and not touched, and the record
/// says the arm was not shown quiescent, which alone refuses the seals.
fn dispose_working_data(block: &Path, dir: &Path, quiescence: Quiescence) -> Value {
	fn measure(dir: &Path, files: &mut u64, bytes: &mut u64) -> std::io::Result<()> {
		for entry in std::fs::read_dir(dir)? {
			let entry = entry?;
			let kind = entry.file_type()?;
			if kind.is_dir() {
				measure(&entry.path(), files, bytes)?;
			} else {
				*files += 1;
				// A link is counted as itself, not as what it names.
				*bytes += entry.path().symlink_metadata()?.len();
			}
		}
		Ok(())
	}
	// Beside the run's directory: `<run>.unsealed/<arm>/`.
	let aside = dir.parent().and_then(|out| {
		let mut name = out.file_name()?.to_owned();
		name.push(".unsealed");
		Some(out.parent()?.join(name).join(dir.file_name()?))
	});
	let (mut removed, mut moved, mut left) = (Vec::new(), Vec::new(), Vec::new());
	let quiescent = quiescence != Quiescence::NotShown;
	let entries = std::fs::read_dir(block).and_then(Iterator::collect::<std::io::Result<Vec<_>>>);
	let mut entries = match entries {
		Ok(entries) => entries,
		Err(error) => {
			// A block that cannot be listed may hold anything.
			left.push(json!({"directory": ".", "why": format!("listing the block: {error}")}));
			Vec::new()
		}
	};
	entries.sort_by_key(std::fs::DirEntry::file_name);
	for entry in entries {
		let path = entry.path();
		let name = entry.file_name().to_string_lossy().into_owned();
		match entry.file_type() {
			Ok(kind) if !kind.is_dir() => continue,
			Ok(_) => {}
			Err(error) => {
				left.push(json!({"directory": name, "why": format!("its kind: {error}")}));
				continue;
			}
		}
		if !quiescent {
			left.push(json!({
				"directory": name,
				"why": "the arm's groups were not shown empty and removed, so a process of \
						the arm may still be writing; nothing was touched",
			}));
			continue;
		}
		let (mut files, mut bytes) = (0, 0);
		let counted = measure(&path, &mut files, &mut bytes).is_ok();
		let size = json!({
			"directory": name,
			"files": counted.then_some(files),
			"bytes": counted.then_some(bytes),
		});
		let not_removed = match std::fs::remove_dir_all(&path) {
			Ok(()) => {
				removed.push(size);
				continue;
			}
			Err(error) => error.to_string(),
		};
		let put_aside = aside
			.as_ref()
			.ok_or_else(|| "the run's directory has no place beside it".to_owned())
			.and_then(|aside| {
				std::fs::create_dir_all(aside).map_err(|error| error.to_string())?;
				let to = aside.join(&name);
				std::fs::rename(&path, &to).map_err(|error| error.to_string())?;
				Ok(to)
			});
		let mut entry = size;
		entry["not_removed"] = json!(not_removed);
		match put_aside {
			Ok(to) => {
				entry["to"] = json!(to.display().to_string());
				moved.push(entry);
			}
			Err(not_moved) => {
				entry["why"] = json!(format!("not removed and not moved aside: {not_moved}"));
				left.push(entry);
			}
		}
	}
	json!({
		"quiescent": quiescent,
		"quiescence": match quiescence {
			Quiescence::NothingStarted => "no process of the arm was started",
			Quiescence::GroupsEmptyAndRemoved => "each of the arm's groups was read empty and removed",
			Quiescence::NotShown => "not shown: a group could not be read, emptied or removed",
		},
		"removed": removed,
		"moved_aside": moved,
		"left": left,
		"rule": "a block's evidence is the files directly in it; a role's own directories there \
				 are its working data: removed on every end of the arm once its groups are \
				 shown empty, moved out of the evidence when they cannot be removed, and never \
				 sealed",
	})
}

/// What is known about an arm's processes when its working data is to be disposed of.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Quiescence {
	/// The arm ended before any of its groups held a process.
	NothingStarted,
	/// Every group was read empty and removed.
	GroupsEmptyAndRemoved,
	/// A group could not be read, emptied or removed: something of the arm may still run.
	NotShown,
}

/// The reason an arm was not started, with any group made before the failure that could not
/// be removed again.
fn with_removals(why: String, removals: &[Result<(), String>]) -> String {
	removals
		.iter()
		.filter_map(|removal| removal.as_ref().err())
		.fold(why, |why, error| {
			format!("{why}; and a group made before it was not removed: {error}")
		})
}

/// The digest of the pin a role's command executes: its first word names it.
fn pin_of<'a>(arm: &'a ArmProfile, command: &[String]) -> Result<&'a str, String> {
	command
		.first()
		.and_then(|word| word.strip_prefix('@'))
		.and_then(|name| arm.pins.get(name))
		.map(|pin| pin.sha256.as_str())
		.ok_or_else(|| "a role's program is not a pinned file".to_owned())
}

/// The process of the node group that runs the pinned node build: the node role itself, or
/// a process the role started. Each process's executable is hashed through the kernel's own
/// link to the file it is running, so a file that merely has the node's path does not
/// count. `Err` names what the group was running instead.
fn node_build<F: CgroupFs>(group: &ArmGroup<'_, F>, pinned: &str) -> Result<Value, String> {
	use std::os::unix::fs::MetadataExt;
	let mut digests: Vec<((u64, u64), String)> = Vec::new();
	let mut saw = Vec::new();
	for pid in group.processes()? {
		let exe = PathBuf::from(format!("/proc/{pid}/exe"));
		// A process that has ended since it was listed runs nothing.
		let Ok(file) = std::fs::metadata(&exe) else {
			continue;
		};
		let key = (file.dev(), file.ino());
		let digest = match digests.iter().find(|(known, _)| *known == key) {
			Some((_, digest)) => digest.clone(),
			None => {
				let digest = crate::digest::Sha256Hex::of_file(&exe)
					.map_err(|error| format!("the executable of process {pid}: {error}"))?
					.as_str()
					.to_owned();
				digests.push((key, digest.clone()));
				digest
			}
		};
		let path = std::fs::read_link(&exe)
			.map_or_else(|_| "?".to_owned(), |path| path.display().to_string());
		if digest == pinned {
			return Ok(json!({"verified": true, "pid": pid, "sha256": digest, "executable": path}));
		}
		saw.push(format!("{path} ({})", &digest[..12]));
	}
	Err(format!(
		"no process in the node's group runs the pinned node build {}: it runs {}",
		&pinned[..12.min(pinned.len())],
		if saw.is_empty() {
			"nothing".to_owned()
		} else {
			saw.join(", ")
		}
	))
}

/// The CPUs this process may run on, as the kernel lists them; `None` when that cannot be read.
fn own_cpus_allowed() -> Option<String> {
	std::fs::read_to_string("/proc/self/status")
		.ok()?
		.lines()
		.find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
		.map(|list| list.trim().to_owned())
}

/// The pinned files the node's variables name, each found loaded in the node build's
/// process: a line of its memory map names the pin's path and is the pin's own file (the
/// same inode), and that file still has the pin's digest. `Err` names a file that is not
/// loaded; a map that cannot be read is an error, not an empty one.
fn loaded_pins(arm: &ArmProfile, roles: &Roles, pid: u32) -> Result<Value, String> {
	use std::os::unix::fs::MetadataExt;
	let pins: Vec<(&String, &str)> = roles
		.node_env
		.iter()
		.filter_map(|(name, value)| value.strip_prefix('@').map(|pin| (name, pin)))
		.collect();
	if pins.is_empty() {
		return Ok(json!([]));
	}
	let maps_file = PathBuf::from(format!("/proc/{pid}/maps"));
	let maps = std::fs::read_to_string(&maps_file).map_err(io(&maps_file))?;
	let mut loaded = Vec::new();
	for (variable, name) in pins {
		let pin = &arm.pins[name];
		let path = pin.path.canonicalize().map_err(io(&pin.path))?;
		let inode = std::fs::metadata(&path).map_err(io(&path))?.ino();
		// address, permissions, offset, device, inode, path
		let mapped = maps.lines().any(|line| {
			let mut fields = line.splitn(6, ' ');
			let line_inode = fields.nth(4).and_then(|inode| inode.parse::<u64>().ok());
			line_inode == Some(inode) && fields.next().map(str::trim) == path.to_str()
		});
		if !mapped {
			return Err(format!(
				"the node (process {pid}) was started with {variable} naming {} and has not \
				 loaded that file",
				path.display()
			));
		}
		let digest = crate::digest::Sha256Hex::of_file(&path).map_err(io(&path))?;
		if digest.as_str() != pin.sha256 {
			return Err(format!(
				"{} is loaded in the node and is not its pin: its sha256 is {digest}",
				path.display()
			));
		}
		loaded.push(json!({
			"variable": variable,
			"pin": name,
			"path": path.display().to_string(),
			"sha256": digest.as_str(),
		}));
	}
	Ok(Value::Array(loaded))
}

/// What the roles of a completed arm left.
struct Ran {
	exit: String,
	node: ArmProcessRecord,
	drive: ArmProcessRecord,
	evaluate: ArmProcessRecord,
	sampler: ArmProcessRecord,
	node_finals: Vec<(&'static str, Result<String, String>)>,
	node_pid: u32,
	/// Which process of the node group ran the pinned node build.
	node_build: Value,
}

/// The arm's roles, from the node's start to the sampler's stop. The outer error is a failure
/// of the runner; the inner one is an arm that could not be started.
fn roles<F: CgroupFs>(
	arm: &HostArm<'_, F>,
	groups: &Groups<'_, F>,
	block: &Path,
	samples: &Path,
	events: &mut Events,
) -> Result<Result<Ran, String>, String> {
	let host = arm.host;
	let dir = arm.dir;
	let label = arm.arm.label.as_str();
	let roles = arm.arm.roles.as_ref().ok_or("a host arm without roles")?;
	let kill_wait = Duration::from_millis(host.kill_wait_ms);
	let emit = |error: std::io::Error| format!("the progress log: {error}");

	// The node, in its own group, with the variables that are the node's alone.
	let node_words = words(arm.arm, &roles.node, block);
	let node_env = node_env(arm.arm, roles);
	let node_log = block.join("node.log");
	let mut node = match start_in_group(
		&groups.node,
		arm.runner,
		&role_start(arm, &node_words, "node", &roles.node, &node_env, &node_log)?,
	) {
		Ok(node) => node,
		Err(why) => return Ok(Err(why)),
	};
	// The sampler, from before the node is ready until after the evaluator.
	let roots = host.roots.clone().unwrap_or_else(Roots::host);
	let plan = Plan {
		roots,
		out_dir: samples.to_owned(),
		stop_file: dir.join("samples.stop"),
		max_secs: arm.arm.wall_cap_secs + host.node_ready_timeout_ms / 1000 + 60,
		interval_ms: host.sample_interval_ms,
		work_root: dir.to_owned(),
		work_dev: host.work_dev.clone(),
		block_device: host.block_device.clone(),
		uid: arm.uid,
		kit_cgroup: arm.kit_cgroup.to_owned(),
		kit_session: arm.kit_session,
		arm_unit: label.to_owned(),
		node_group: groups.node.path().to_owned(),
		support_group: groups.support.path().to_owned(),
		node_pid: Some(node.pid()),
		parent: std::process::id(),
		placement_every: host.placement_every_samples,
		// Only an imitation backend asks for this; the kernel's never does.
		clock: arm
			.tree
			.fs()
			.samples_on_request()
			.then(|| dir.join(crate::helper::SAMPLE_CLOCK)),
	};
	let plan_file = dir.join("sampler-plan.json");
	write_json_new(
		&plan_file,
		&serde_json::to_value(&plan).map_err(|e| e.to_string())?,
	)
	.map_err(io(dir))?;
	let sample_command: Vec<OsString> = [
		arm.runner.as_os_str(),
		"sample".as_ref(),
		"--plan".as_ref(),
		plan_file.as_os_str(),
	]
	.map(OsString::from)
	.into();
	let mut sampler = match start_in_group(
		&groups.sampler,
		arm.runner,
		&RoleStart {
			program: &sample_command,
			dir,
			name: "sampler",
			pinned: Some(arm.runner_sha256),
			env: &[],
			log: None,
		},
	) {
		Ok(sampler) => sampler,
		Err(why) => {
			finish_in_group(&groups.node, node, Instant::now(), kill_wait);
			return Ok(Err(why));
		}
	};

	// Before anything is released the node must report ready and the sampler must have
	// written its first line, so the samples cover the release.
	let ready = block.join("node-ready.json");
	let first_sample = samples.join("host.jsonl");
	let sampling = || std::fs::metadata(&first_sample).is_ok_and(|file| file.len() > 0);
	let ready_by = Instant::now() + Duration::from_millis(host.node_ready_timeout_ms);
	let not_ready = loop {
		let node_ready = ready.exists();
		if node_ready && sampling() {
			break None;
		}
		if let Some(exit) = node.exited()? {
			break Some(format!("the node ended ({exit}) before it was ready"));
		}
		if let Some(exit) = sampler.exited()? {
			break Some(format!(
				"the sampler ended ({exit}) before its first sample"
			));
		}
		if Instant::now() >= ready_by {
			break Some(format!(
				"{} within {} ms",
				if node_ready {
					"the sampler had not written a sample"
				} else {
					"the node was not ready"
				},
				host.node_ready_timeout_ms
			));
		}
		std::thread::sleep(Duration::from_millis(2));
	};
	// And the pinned node build must be what runs in the node's group. An arm whose node
	// cannot be shown to be its pin is not released: nothing would be attributable to it.
	// So must every pinned file the node's variables name: a preload that the loader did not
	// take leaves a node that is not the arm's treatment, and it says so nowhere else.
	let verified = match not_ready {
		Some(why) => Err(why),
		None => node_build(&groups.node, &arm.arm.pins["node"].sha256).and_then(|mut found| {
			let pid = found["pid"]
				.as_u64()
				.and_then(|pid| u32::try_from(pid).ok());
			let loaded = loaded_pins(arm.arm, roles, pid.ok_or("the node build's process")?)?;
			found["loaded"] = loaded;
			Ok(found)
		}),
	};
	// The node's start time, which with its id names this process and no later one.
	let verified = verified.and_then(|found| {
		match crate::procfs::read_stat(node.pid()) {
			Ok(Some(stat)) => stat
				.start_time
				.ok_or_else(|| "the node's start time could not be read".to_owned()),
			Ok(None) => Err("the node ended before its start time was read".to_owned()),
			Err(error) => Err(format!("the node's start time: {error}")),
		}
		.map(|start_time| (found, start_time))
	});
	let (node_build, node_start_time) = match verified {
		Ok(found) => found,
		Err(why) => {
			finish_in_group(&groups.node, node, Instant::now(), kill_wait);
			write_new(&dir.join("samples.stop"), b"").map_err(io(dir))?;
			finish_in_group(
				&groups.sampler,
				sampler,
				Instant::now() + kill_wait,
				kill_wait,
			);
			write_new(&dir.join("abort"), format!("{why}\n").as_bytes()).map_err(io(dir))?;
			return Ok(Err(why));
		}
	};

	// Released: the arm's one start is spent from here.
	write_json_new(
		&dir.join(format!("{label}.started")),
		&json!({"started_unix_ns": unix_ns(), "pid": node.pid()}),
	)
	.map_err(io(dir))?;
	write_json_new(
		&dir.join("release"),
		&json!({"released_unix_ns": unix_ns()}),
	)
	.map_err(io(dir))?;
	write_json_new(
		&block.join("pair-barrier.json"),
		&json!({"pair_barrier": dir.display().to_string(), "outcome": "released"}),
	)
	.map_err(io(block))?;
	events
		.emit(
			"started",
			json!({"arm": arm.role, "label": label, "pid": node.pid()}),
		)
		.map_err(emit)?;

	// The driver, within the arm's wall cap.
	let cap = Instant::now() + Duration::from_secs(arm.arm.wall_cap_secs);
	let drive_words = drive_words(arm.arm, &roles.drive, block, node.pid());
	let drive_log = block.join("drive.log");
	let drive = match start_in_group(
		&groups.support,
		arm.runner,
		&role_start(arm, &drive_words, "drive", &roles.drive, &[], &drive_log)?,
	) {
		Ok(drive) => finish_in_group(&groups.support, drive, cap, kill_wait),
		Err(why) => {
			finish_in_group(&groups.node, node, Instant::now(), kill_wait);
			write_new(&dir.join("samples.stop"), b"").map_err(io(dir))?;
			finish_in_group(
				&groups.sampler,
				sampler,
				Instant::now() + kill_wait,
				kill_wait,
			);
			return Err(format!(
				"the driver could not be started after the release: {why}"
			));
		}
	};

	// The node is asked to stop; one that does not is killed.
	let node_pid = node.pid();
	let already = node.exited()?;
	let node_stop = match &already {
		Some(_) => "exited-before-stop".to_owned(),
		None => match request_stop(&node, block, host.node_stop) {
			Ok(()) => match host.node_stop {
				NodeStop::Sigterm => "sigterm".to_owned(),
				NodeStop::StopFile => "stop-file".to_owned(),
			},
			Err(error) => format!("stop-request-failed: {error}"),
		},
	};
	// The node's final accounting is read while its group still exists.
	let stop_by = Instant::now() + Duration::from_millis(host.node_stop_timeout_ms);
	let node = finish_in_group(&groups.node, node, stop_by, kill_wait);
	let node_stop = if node.timed_out {
		format!("killed-after-{}ms", host.node_stop_timeout_ms)
	} else {
		node_stop
	};
	let node_finals = [
		"memory.peak",
		"memory.max",
		"memory.swap.max",
		"memory.events",
	]
	.map(|file| (file, groups.node.setting(file)))
	.into();

	// What the evaluator reads of how the roles ended, written before it starts: the block
	// and manifest it belongs to, the driver's and the node's exits, how the node was
	// stopped, and which process the node was.
	let manifest = block.join("manifest.json");
	let manifest_sha256 = crate::digest::Sha256Hex::of_file(&manifest).map_err(io(&manifest))?;
	write_json_new(
		&block.join("process.json"),
		&json!({
			"block_id": arm.block_id,
			"manifest_sha256": manifest_sha256.as_str(),
			"drive_exit_code": exit_code(&drive.exit),
			"drive_timed_out": drive.timed_out,
			"driver_deadline_secs": arm.arm.wall_cap_secs,
			"node_exit_code": exit_code(&node.exit),
			"node_stop": node_stop,
			"node_pid": node_pid,
			"node_pid_start_time": node_start_time,
		}),
	)
	.map_err(io(block))?;

	// The evaluator, then the sampler's stop.
	let evaluate_words = words(arm.arm, &roles.evaluate, block);
	let evaluate_log = block.join("evaluate.log");
	let evaluate = match start_in_group(
		&groups.support,
		arm.runner,
		&role_start(
			arm,
			&evaluate_words,
			"evaluate",
			&roles.evaluate,
			&[],
			&evaluate_log,
		)?,
	) {
		Ok(evaluate) => finish_in_group(
			&groups.support,
			evaluate,
			Instant::now() + Duration::from_millis(host.evaluate_cap_ms),
			kill_wait,
		),
		Err(why) => {
			write_new(&dir.join("samples.stop"), b"").map_err(io(dir))?;
			finish_in_group(
				&groups.sampler,
				sampler,
				Instant::now() + kill_wait,
				kill_wait,
			);
			return Err(format!("the evaluator could not be started: {why}"));
		}
	};
	write_new(&dir.join("samples.stop"), b"").map_err(io(dir))?;
	let sampler = finish_in_group(
		&groups.sampler,
		sampler,
		Instant::now() + kill_wait,
		kill_wait,
	);

	// The arm's exit is `exit=0` only when every role ran in its group to its own clean end;
	// otherwise it names the first role that did not, and why.
	let node_fault = fault(&node).or_else(|| {
		(!matches!(node_stop.as_str(), "sigterm" | "stop-file"))
			.then(|| format!("it was not stopped by the runner's request ({node_stop})"))
	});
	let exit = [
		("driver", fault(&drive)),
		("node", node_fault),
		("evaluator", fault(&evaluate)),
		("sampler", fault(&sampler)),
	]
	.into_iter()
	.find_map(|(role, fault)| fault.map(|why| format!("{role}: {why}")))
	.unwrap_or_else(|| "exit=0".to_owned());
	write_new(&dir.join("exit"), format!("{exit}\n").as_bytes()).map_err(io(dir))?;
	events
		.emit("arm_exit", json!({"arm": arm.role, "exit": exit}))
		.map_err(emit)?;
	Ok(Ok(Ran {
		exit,
		node,
		drive,
		evaluate,
		sampler,
		node_finals,
		node_pid,
		node_build,
	}))
}

/// Why a role did not run in its group to its own clean end, or `None` when it did.
fn fault(role: &ArmProcessRecord) -> Option<String> {
	if let Some(error) = &role.wait_error {
		Some(error.clone())
	} else if role.timed_out {
		Some(format!(
			"it outlived its cap and was killed ({})",
			role.exit
		))
	} else if !role.entered {
		Some(format!("it did not enter its group ({})", role.exit))
	} else if role.left != Ok(0) {
		Some("its group could not be emptied".to_owned())
	} else if role.kill.is_some() {
		Some("it left processes in its group, which were killed".to_owned())
	} else if role.executed_sha256.is_none() {
		Some(format!(
			"it did not execute its pinned program ({})",
			role.exit
		))
	} else if role.exit != "exit=0" {
		Some(format!("it ended with {}", role.exit))
	} else {
		None
	}
}

/// The arm's cleanup census: what was left in its groups and in its scratch directory.
fn census_of(label: &str, closed: &Value, dir: &Path) -> Value {
	// The roles' scratch directory, which every role was started with. A listing that fails is
	// no count.
	let scratch = std::fs::read_dir(dir.join("tmp")).map(Iterator::count);
	let groups_complete = closed["complete"] == true;
	json!({
		"kind": "runner-census",
		"label": label,
		"processes": closed["processes"],
		"scratch": scratch.as_ref().ok(),
		"sources": {
			"processes": {"ok": groups_complete, "query": "each of the arm's groups, read until empty and removed"},
			"scratch": {"ok": scratch.is_ok(), "query": "entries of the arm's tmp directory"},
		},
		"groups": closed["groups"],
		"complete": groups_complete && scratch.is_ok(),
		"scope": "processes left in the arm's groups and entries left in its scratch directory; a \
				  failed enumeration is unavailable, never zero",
	})
}

/// Writes the arm's record in the files the summary reads.
fn write_record<F>(
	arm: &HostArm<'_, F>,
	ran: &Ran,
	block: &Path,
	record: &Path,
	samples: &Path,
) -> Result<(), String> {
	let label = arm.arm.label.as_str();
	let identity = &arm.arm.identity;
	let put =
		|name: &str, value: &Value| write_json_new(&record.join(name), value).map_err(io(record));
	let text =
		|name: &str, text: &str| write_new(&record.join(name), text.as_bytes()).map_err(io(record));

	let group = |role: &str| format!("{}/arms/{}-{role}", arm.kit_cgroup, arm.letter);
	put(
		"record.json",
		&json!({
			"run_label": label,
			"block_device": arm.host.block_device,
			"groups": {"node": group("node"), "support": group("support")},
			"runner_sha256": arm.runner_sha256,
			// Where the profile keeps the runner's own process, and where that process may
			// run as the kernel reports it at the arm's end.
			"runner_cpus": {
				"profile": arm.host.runner_cpus,
				"allowed": own_cpus_allowed(),
			},
			"timestamps": arm.timestamps,
		}),
	)?;
	let manifest = block.join("manifest.json");
	let manifest_sha256 = crate::digest::Sha256Hex::of_file(&manifest)
		.map_err(io(&manifest))?
		.as_str()
		.to_owned();
	put(
		"identities.json",
		&json!({
			// The node build that was found running in the node's group, and the manifest as
			// the block holds it: what ran and was read, not what the profile declared.
			"node_binary_sha256": ran.node_build["sha256"],
			"manifest_sha256": manifest_sha256,
			"pair": {
				"arm": identity.pair_arm,
				"storage_index_cache_budget": identity.cache_budget,
				"other_arm_node_binary_sha256": arm.other_node_sha256,
			},
		}),
	)?;
	// A role is verified when it entered its group and executed the file its command pins;
	// entering a group shows where a process ran, not what it was.
	let roles = arm.arm.roles.as_ref().ok_or("a host arm without roles")?;
	let mut executed = serde_json::Map::new();
	let mut roles_verified = ran.node_build["verified"] == true;
	for (name, role, command) in [
		("node", &ran.node, &roles.node),
		("drive", &ran.drive, &roles.drive),
		("evaluate", &ran.evaluate, &roles.evaluate),
	] {
		let pinned = pin_of(arm.arm, command)?;
		let verified = role.entered && role.executed_sha256.as_deref() == Some(pinned);
		roles_verified &= verified;
		executed.insert(
			name.to_owned(),
			json!({
				"pinned": pinned,
				"executed": role.executed_sha256,
				"verified": verified,
				"environment": role.environment,
			}),
		);
	}
	put(
		"executed.json",
		&json!({"node_build": ran.node_build, "roles": executed}),
	)?;
	put(
		"treatment-decision.json",
		&json!({"treatment_and_roles_verified": roles_verified}),
	)?;
	put(
		"roles.json",
		&json!({
			"node": role_json(&ran.node),
			"drive": role_json(&ran.drive),
			"evaluate": role_json(&ran.evaluate),
			"sampler": role_json(&ran.sampler),
		}),
	)?;
	// Anything that makes the arm's instrumentation invalid, one reason per line.
	let mut invalid = Vec::new();
	for (name, role) in [
		("node", &ran.node),
		("driver", &ran.drive),
		("evaluator", &ran.evaluate),
	] {
		if !role.entered {
			invalid.push(format!("the {name} did not enter its group"));
		}
		if !role.unavailable_accounting().is_empty() {
			invalid.push(format!("the {name}'s group accounting is unavailable"));
		}
	}
	text("invalid.txt", &format!("{}\n", invalid.join("; ")))?;
	let sampler_exit = ran
		.sampler
		.exit
		.strip_prefix("exit=")
		.unwrap_or(&ran.sampler.exit);
	text("sampler.exit", &format!("{sampler_exit}\n"))?;
	text("pressure-sampler.exit", &format!("{sampler_exit}\n"))?;
	let finals = record.join("final");
	std::fs::create_dir(&finals).map_err(io(&finals))?;
	for (file, value) in &ran.node_finals {
		match value {
			Ok(value) => write_new(&finals.join(file), format!("{value}\n").as_bytes())
				.map_err(io(&finals))?,
			// A final that could not be read is absent, and the summary fails on it by name.
			Err(error) => write_new(
				&finals.join(format!("{file}.unread")),
				format!("{error}\n").as_bytes(),
			)
			.map_err(io(&finals))?,
		}
	}
	let node_limit = |file: &str| {
		ran.node_finals
			.iter()
			.find(|(name, _)| *name == file)
			.and_then(|(_, v)| v.clone().ok())
	};
	put(
		"pair-placement.json",
		&json!({
			"processes": [ran.node_pid],
			"node_memory_max": node_limit("memory.max"),
			"node_memory_swap_max": node_limit("memory.swap.max"),
		}),
	)?;
	put(
		"preflight.json",
		&json!({"profile": {"node_cpu": arm.host.node.cpus, "runner_cpus": arm.host.support.cpus}}),
	)?;
	for (from, to) in [
		("cgroup.jsonl", "cgroup-samples.jsonl"),
		("roles.jsonl", "pressure-samples.jsonl"),
	] {
		std::fs::copy(samples.join(from), record.join(to)).map_err(io(samples))?;
	}
	Ok(())
}

/// The arm's isolation reading, from the sampler's host lines and the block's measured ticks.
fn isolation_reading<F>(
	arm: &HostArm<'_, F>,
	block: &Path,
	samples: &Path,
) -> Result<Value, String> {
	let path = samples.join("host.jsonl");
	let text = std::fs::read_to_string(&path).map_err(io(&path))?;
	let lines: Vec<Value> = text
		.lines()
		.filter(|line| !line.trim().is_empty())
		.map(exact::parse)
		.collect::<Result<_, _>>()
		.map_err(|error| format!("{}: {error}", path.display()))?;
	// A block without a verdict has no measured window; the reading then has no coverage.
	let ticks = interference::ticks(block).unwrap_or_else(|_| json!({"w": []}));
	Ok(interference::read_under(
		&arm.host.interference,
		&Inputs {
			samples: &lines,
			ticks: &ticks,
			label: &arm.arm.label,
			journal: None,
			snap_start: None,
			snap_end: None,
			sources: None,
			reader_sha256: arm.runner_sha256,
			timestamps: arm.timestamps,
			shape: arm.shape,
		},
		arm.host.isolation_policy,
	))
}
