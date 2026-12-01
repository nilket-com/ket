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
	ArmGroup, ArmProcessRecord, CgroupFs, Delegated, Limits, Started, finish_in_group,
	start_in_group,
};
use crate::evidence::{self, Events, unix_ns, write_json_new, write_new};
use crate::exact;
use crate::interference::{self, Inputs};
use crate::profile::{ArmProfile, HostProfile, NodeStop, RoleLimits, Shape, Timestamps};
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

	let group_name = |role: &str| format!("{}-{role}", arm.letter);
	let node_group = arm
		.tree
		.create_arm(&group_name("node"), &limits(&arm.host.node))?;
	let support_group = match arm
		.tree
		.create_arm(&group_name("support"), &limits(&arm.host.support))
	{
		Ok(group) => group,
		Err(why) => {
			let undone = [node_group.remove()];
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
	let census = census_of(label, &groups.close(kill_wait), dir);
	let written = write_json_new(&dir.join("cleanup.json"), &census).map_err(io(dir));
	let clean = census["complete"] == true && census["processes"] == 0 && census["scratch"] == 0;
	let unclean = if clean {
		String::new()
	} else {
		format!(
			"; the arm's cleanup census is not clean: processes {}, scratch {}, complete {}",
			census["processes"], census["scratch"], census["complete"]
		)
	};
	let ran = match outcome {
		Ok(Ok(ran)) => {
			written?;
			ran
		}
		Ok(Err(abort)) => {
			written?;
			return Ok(HostArmEnd::Abort(format!("{abort}{unclean}")));
		}
		Err(why) => {
			let unwritten = written.err().map_or_else(String::new, |error| {
				format!("; and the cleanup census could not be written: {error}")
			});
			return Err(format!("{why}{unclean}{unwritten}"));
		}
	};
	// The record in the files the summary reads, then both seals.
	write_record(arm, &ran, &block, &record, &samples)?;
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

/// What the roles of a completed arm left.
struct Ran {
	exit: String,
	node: ArmProcessRecord,
	node_stop: String,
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

	// The node, in its own group.
	let mut node = match start_in_group(
		&groups.node,
		arm.runner,
		&words(arm.arm, &roles.node, block),
		dir,
		"node",
		Some(pin_of(arm.arm, &roles.node)?),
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
		&sample_command,
		dir,
		"sampler",
		Some(arm.runner_sha256),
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
	let verified = match not_ready {
		Some(why) => Err(why),
		None => node_build(&groups.node, &arm.arm.pins["node"].sha256),
	};
	let node_build = match verified {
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
	let drive = match start_in_group(
		&groups.support,
		arm.runner,
		&words(arm.arm, &roles.drive, block),
		dir,
		"drive",
		Some(pin_of(arm.arm, &roles.drive)?),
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

	// The evaluator, then the sampler's stop.
	let evaluate = match start_in_group(
		&groups.support,
		arm.runner,
		&words(arm.arm, &roles.evaluate, block),
		dir,
		"evaluate",
		Some(pin_of(arm.arm, &roles.evaluate)?),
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
		node_stop,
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

	write_json_new(
		&block.join("process.json"),
		&json!({
			"drive_exit_code": exit_code(&ran.drive.exit),
			"node_exit_code": exit_code(&ran.node.exit),
			"node_stop": ran.node_stop,
			"node_pid": ran.node_pid,
		}),
	)
	.map_err(io(block))?;
	let group = |role: &str| format!("{}/arms/{}-{role}", arm.kit_cgroup, arm.letter);
	put(
		"record.json",
		&json!({
			"run_label": label,
			"block_device": arm.host.block_device,
			"groups": {"node": group("node"), "support": group("support")},
			"runner_sha256": arm.runner_sha256,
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
			json!({"pinned": pinned, "executed": role.executed_sha256, "verified": verified}),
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
