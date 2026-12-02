//! The one memory fault this harness may induce, when it is told to: the daemon leaf's
//! `memory.max` lowered under the live daemon ("lowered limit"). This module holds the whole
//! attempt as one function over a small interface to the leaf (`attempt` over `Leafside`), what
//! is decided about it, and the pieces of I/O that have to be bounded. It starts nothing by
//! itself and is exercised offline by `fault_controls.rs`, with fixtures behind the interface.
//!
//! The order of an attempt, and what each step may do:
//! 1. A fresh capture of the leaf and the daemon. Nothing is written yet.
//! 2. `preconditions`: the daemon is the exact process that was started (pid and start time),
//!    it is the leaf's only member, the leaf's limits are the expected originals, and its
//!    charge is above the declared target. An unreadable or inconsistent input is a refusal,
//!    recorded, and THE LIMIT IS NOT WRITTEN.
//! 3. The one write of the target limit, by a separate bounded process.
//! 4. The limit read back, independently of the writer and before anything restores it.
//! 5. The daemon's death awaited within the same bound, then the counters and kernel records.
//! 6. `classify`, recorded whatever it is.
//! 7. Only for a confirmed fault: the original limits written back, read back, and the
//!    counters taken as the baseline for the recovery that follows.
//!
//! Kept apart, always: whether the FAULT was induced (this module) and whether RECOVERY then
//! held (`oracle`). An attempt is exactly one of:
//! - `Confirmed`: the leaf's own limit killed the sole daemon. That needs all of: the
//!   preconditions; the write finished successfully within the bound AND the limit read back as
//!   the target; the driver, the daemon's parent, reaped it with a SIGKILL status and sent it
//!   no signal itself; the leaf empty; leaf-local `oom` risen and `oom_kill` up by exactly one;
//!   the same boot; and the kernel's own record after the cursor naming that pid killed under a
//!   memory-cgroup constraint with this leaf as the constraining group;
//! - `IntendedKillAbsent`: the limit is proven applied, the bound passed, the daemon is alive;
//! - `UnattributedDeath`: the limit is proven applied, the daemon is dead, and the evidence
//!   does not make it this fault;
//! - `TreatmentUnproven`: the write did not end successfully, or the limit did not read back
//!   as the target. Nothing is attributed to the treatment either way; what was seen of the
//!   daemon and of out-of-memory events is kept beside it as facts;
//! - `AttemptStopped`: refused before writing, or the write was still in progress at the bound
//!   and was stopped from outside.
//!
//! Only `Confirmed`, followed by a verified restore, lets a recovery process enter the leaf. A
//! cleanup kill never qualifies.
//!
//! Kernel semantics relied on (cgroup v2, `memory.max`, `memory.events.local`):
//! <https://docs.kernel.org/admin-guide/cgroup-v2.html#memory>. A write that lowers
//! `memory.max` below the charge reclaims and can invoke the group's out-of-memory killer from
//! inside the write, which is why the write is made by a separate process that can be stopped,
//! never by a thread that would merely be abandoned.

use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// What is declared before any attempt: the one limit written, the one bound that covers the
/// write and the wait for the daemon's death, and the bound on writing the originals back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
	pub target_limit: u64,
	pub bound: Duration,
	pub restore_bound: Duration,
}

/// The leaf-local event counters (`memory.events.local`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
	pub max: u64,
	pub oom: u64,
	pub oom_kill: u64,
	pub oom_group_kill: u64,
}

impl Counters {
	/// Reads the counters' file text. A file without all four is not a reading.
	pub fn parse(text: &str) -> Option<Self> {
		let field = |name: &str| -> Option<u64> {
			text.lines().find_map(|line| {
				line.strip_prefix(name)?
					.strip_prefix(' ')?
					.trim()
					.parse()
					.ok()
			})
		};
		Some(Self {
			max: field("max")?,
			oom: field("oom")?,
			oom_kill: field("oom_kill")?,
			oom_group_kill: field("oom_group_kill")?,
		})
	}

	pub fn to_json(self) -> Value {
		json!({"max": self.max, "oom": self.oom, "oom_kill": self.oom_kill, "oom_group_kill": self.oom_group_kill})
	}
}

/// What the driver knows of the daemon and the leaf from having started them: the process it
/// started and the limits it gave the leaf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expected {
	pub pid: u32,
	pub start_time: u64,
	pub memory_max: String,
	pub memory_swap_max: String,
}

/// One fresh reading of the leaf and the daemon, taken before the limit is touched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Captured {
	pub pid: u32,
	pub start_time: u64,
	/// The leaf's `cgroup.procs`, as read.
	pub members: Vec<u32>,
	/// The leaf's cgroup path as the kernel names it (from the cgroup root, with its leading `/`).
	pub leaf: String,
	pub memory_max: String,
	pub memory_swap_max: String,
	pub memory_current: u64,
	pub local: Counters,
	pub boot_id: String,
	/// A journal cursor taken before the write: only kernel records after it count.
	pub journal_cursor: String,
}

impl Captured {
	pub fn to_json(&self) -> Value {
		json!({"pid": self.pid, "start_time": self.start_time, "members": self.members, "leaf": self.leaf,
			"memory.max": self.memory_max, "memory.swap.max": self.memory_swap_max,
			"memory.current": self.memory_current, "memory.events.local": self.local.to_json(),
			"boot_id": self.boot_id, "journal_cursor": self.journal_cursor})
	}
}

/// How a limit write ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Writer {
	/// The writing process exited by itself within the bound, with this status.
	Finished {
		exit: String,
		elapsed_ms: u64,
	},
	/// The bound passed with the write still in progress; the writing process was killed from
	/// outside. `reaped` says it is known to be gone.
	StoppedAtBound {
		reaped: bool,
	},
	NotStarted(String),
}

impl Writer {
	fn succeeded(&self) -> bool {
		matches!(self, Writer::Finished { exit, .. } if exit == "exit=0")
	}
}

/// The daemon as the driver, its parent, found it at its death.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Death {
	/// As reaped: `exit=signal-9`, `exit=0`, ...
	pub status: String,
	pub leaf_empty: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Evidence {
	pub plan: Plan,
	pub before: Captured,
	pub writer: Writer,
	/// `memory.max` read after the write and before any restore; `None` when unreadable.
	pub target_readback: Option<String>,
	/// Every signal the driver itself sent to the daemon before its death was reaped.
	pub driver_signals: Vec<String>,
	/// `None`: the daemon was still alive when the bound passed.
	pub death: Option<Death>,
	/// The leaf-local counters after the death (or at the bound).
	pub after_local: Option<Counters>,
	pub boot_id_after: String,
	/// The kernel's records after the cursor; `None` when they could not be read.
	pub kernel_lines: Option<Vec<String>>,
}

/// What was seen of the daemon and of out-of-memory events, kept as facts when nothing may be
/// attributed to the treatment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OomFacts {
	pub daemon: Option<Death>,
	pub local_before: Counters,
	pub local_after: Option<Counters>,
	pub kernel_names_the_kill: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Induction {
	Confirmed,
	IntendedKillAbsent(Vec<String>),
	UnattributedDeath(Vec<String>),
	TreatmentUnproven { why: Vec<String>, facts: OomFacts },
	AttemptStopped(Vec<String>),
}

/// Whether the kernel's records hold its own summary of a memory-cgroup out-of-memory kill of
/// `pid` with `leaf` as both the constraining group and the task's group. The line is the
/// kernel's `oom-kill:constraint=CONSTRAINT_MEMCG,…,oom_memcg=<group>,task_memcg=<group>,
/// task=<name>,pid=<pid>,uid=<uid>`.
pub fn kernel_names_the_kill(lines: &[String], pid: u32, leaf: &str) -> bool {
	lines.iter().any(|line| {
		let Some(summary) = line
			.find("oom-kill:")
			.map(|at| &line[at + "oom-kill:".len()..])
		else {
			return false;
		};
		let field = |name: &str| {
			summary
				.split(',')
				.find_map(|pair| pair.trim().strip_prefix(name)?.strip_prefix('='))
		};
		field("constraint") == Some("CONSTRAINT_MEMCG")
			&& field("oom_memcg") == Some(leaf)
			&& field("task_memcg") == Some(leaf)
			&& field("pid") == Some(pid.to_string().as_str())
	})
}

/// Whether the limit may be written at all: every reason it may not.
pub fn preconditions(
	captured: &Captured,
	expected: &Expected,
	plan: &Plan,
) -> Result<(), Vec<String>> {
	let mut refusals = Vec::new();
	if (captured.pid, captured.start_time) != (expected.pid, expected.start_time) {
		refusals.push(format!(
			"the process read now is pid {} started at {}, not the daemon that was started (pid {} at {})",
			captured.pid, captured.start_time, expected.pid, expected.start_time
		));
	}
	if captured.start_time == 0 {
		refusals.push("the daemon's start time could not be read".into());
	}
	if captured.members != vec![expected.pid] {
		refusals.push(format!(
			"the leaf holds {:?}, not exactly the daemon {}",
			captured.members, expected.pid
		));
	}
	if captured.memory_max != expected.memory_max {
		refusals.push(format!(
			"the leaf's memory.max reads {:?}, not the original {}",
			captured.memory_max, expected.memory_max
		));
	}
	if captured.memory_swap_max != expected.memory_swap_max {
		refusals.push(format!(
			"the leaf's memory.swap.max reads {:?}, not the original {}",
			captured.memory_swap_max, expected.memory_swap_max
		));
	}
	if captured.memory_current <= plan.target_limit {
		refusals.push(format!(
			"the leaf's charge {} is not above the declared target {}: lowering the limit to it could not exhaust the leaf",
			captured.memory_current, plan.target_limit
		));
	}
	if !captured.leaf.starts_with('/')
		|| captured.boot_id.is_empty()
		|| captured.journal_cursor.is_empty()
	{
		refusals.push("the leaf's name, the boot id or the journal cursor is missing".into());
	}
	if refusals.is_empty() {
		Ok(())
	} else {
		Err(refusals)
	}
}

/// What the attempt was. The evidence is of an attempt whose preconditions held.
pub fn classify(evidence: &Evidence) -> Induction {
	let before = &evidence.before;
	match &evidence.writer {
		Writer::Finished { .. } => {}
		Writer::StoppedAtBound { reaped } => {
			return Induction::AttemptStopped(vec![format!(
				"the limit write did not finish within the bound and was stopped from outside (writer gone: {reaped})"
			)]);
		}
		Writer::NotStarted(why) => {
			return Induction::AttemptStopped(vec![format!(
				"the limit write was not started: {why}"
			)]);
		}
	}
	// Whether the treatment was applied is its own question, answered before anything is
	// attributed to it: the writer must have succeeded, and the limit must read back as the
	// target by a read that owes nothing to the writer.
	let target = evidence.plan.target_limit.to_string();
	let mut unproven = Vec::new();
	if !evidence.writer.succeeded() {
		unproven.push(format!(
			"the limit write did not succeed: {:?}",
			evidence.writer
		));
	}
	match evidence.target_readback.as_deref() {
		Some(read) if read == target => {}
		Some(read) => unproven.push(format!(
			"memory.max read back as {read:?} after the write, not the target {target}"
		)),
		None => unproven.push("memory.max could not be read back after the write".into()),
	}
	if !unproven.is_empty() {
		return Induction::TreatmentUnproven {
			why: unproven,
			facts: OomFacts {
				daemon: evidence.death.clone(),
				local_before: before.local,
				local_after: evidence.after_local,
				kernel_names_the_kill: evidence
					.kernel_lines
					.as_ref()
					.map(|lines| kernel_names_the_kill(lines, before.pid, &before.leaf)),
			},
		};
	}
	let Some(death) = &evidence.death else {
		return Induction::IntendedKillAbsent(vec![format!(
			"the limit {target} was written and read back, and the daemon {} was alive when the bound of {:?} passed; leaf-local counters {:?} before, {:?} after",
			before.pid, evidence.plan.bound, before.local, evidence.after_local
		)]);
	};
	let mut missing = Vec::new();
	if !evidence.driver_signals.is_empty() {
		missing.push(format!(
			"the driver itself signalled the daemon ({}): a kill of its own cannot qualify",
			evidence.driver_signals.join(", ")
		));
	}
	if death.status != "exit=signal-9" {
		missing.push(format!(
			"the daemon was reaped with {}, not a SIGKILL status",
			death.status
		));
	}
	if !death.leaf_empty {
		missing.push("the leaf is not empty after the death".into());
	}
	match evidence.after_local {
		None => missing.push("the leaf-local counters could not be read after the death".into()),
		Some(after) => {
			if after.oom_kill != before.local.oom_kill + 1 {
				missing.push(format!(
					"the leaf-local oom_kill went from {} to {}, not up by exactly one",
					before.local.oom_kill, after.oom_kill
				));
			}
			if after.oom <= before.local.oom {
				missing.push(format!(
					"the leaf-local oom did not rise ({} before, {} after)",
					before.local.oom, after.oom
				));
			}
		}
	}
	if evidence.boot_id_after != before.boot_id {
		missing.push("the machine's boot changed during the attempt".into());
	}
	match &evidence.kernel_lines {
		None => missing.push("the kernel's records could not be read".into()),
		Some(lines) => {
			if !kernel_names_the_kill(lines, before.pid, &before.leaf) {
				missing.push(format!(
					"no kernel record after the cursor names pid {} killed under the memory limit of {}",
					before.pid, before.leaf
				));
			}
		}
	}
	if missing.is_empty() {
		Induction::Confirmed
	} else {
		Induction::UnattributedDeath(missing)
	}
}

/// What the restore of the original limits found, read back from the leaf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
	pub max_writer: Writer,
	pub swap_writer: Writer,
	pub memory_max: Option<String>,
	pub memory_swap_max: Option<String>,
}

/// Whether a recovery process may enter the leaf: only after a confirmed fault, with the
/// original ceiling and swap limit written back by writers that succeeded and read back as
/// they were captured.
pub fn may_reopen(
	induction: &Induction,
	before: &Captured,
	restored: &Restored,
) -> Result<(), Vec<String>> {
	let mut why_not = Vec::new();
	if *induction != Induction::Confirmed {
		why_not.push("the fault is not confirmed".into());
	}
	for (what, writer) in [
		("memory.max", &restored.max_writer),
		("memory.swap.max", &restored.swap_writer),
	] {
		if !writer.succeeded() {
			why_not.push(format!(
				"the restore of {what} did not finish cleanly: {writer:?}"
			));
		}
	}
	if restored.memory_max.as_deref() != Some(before.memory_max.as_str()) {
		why_not.push(format!(
			"memory.max reads {:?} after the restore, not the original {}",
			restored.memory_max, before.memory_max
		));
	}
	if restored.memory_swap_max.as_deref() != Some(before.memory_swap_max.as_str()) {
		why_not.push(format!(
			"memory.swap.max reads {:?} after the restore, not the original {}",
			restored.memory_swap_max, before.memory_swap_max
		));
	}
	if why_not.is_empty() {
		Ok(())
	} else {
		Err(why_not)
	}
}

/// The out-of-memory counters that differ between two readings of one leaf: `oom`, `oom_kill`
/// and `oom_group_kill`, all three. This is the one comparison; the live driver and the reader
/// of the records on disk both use it.
pub fn counters_that_changed(baseline: Counters, later: Counters) -> Vec<&'static str> {
	[
		("oom", baseline.oom, later.oom),
		("oom_kill", baseline.oom_kill, later.oom_kill),
		(
			"oom_group_kill",
			baseline.oom_group_kill,
			later.oom_group_kill,
		),
	]
	.into_iter()
	.filter(|(_, was, is)| was != is)
	.map(|(name, _, _)| name)
	.collect()
}

/// A change of the leaf's out-of-memory counters since the baseline taken after the fault's
/// own kill was attributed: recovery ran under a further event, and its result must say so.
pub fn further_kills(baseline: Counters, later: Counters) -> Option<String> {
	let changed = counters_that_changed(baseline, later);
	(!changed.is_empty()).then(|| {
		format!(
			"the leaf counted further out-of-memory events ({}): {baseline:?} at the baseline, {later:?} later",
			changed.join(", ")
		)
	})
}

/// Everything the attempt asks of the leaf and the daemon. The live harness answers from the
/// real leaf; the controls answer from fixtures and record what was asked of them.
pub trait Leafside {
	/// A fresh reading; `Err` says what could not be read.
	fn capture(&mut self) -> Result<Captured, String>;
	/// THE mutation: writes `value` to the leaf's `memory.max`, bounded by `by`.
	fn write_limit(&mut self, value: &str, by: Instant) -> Writer;
	/// `memory.max` as it reads now, by a read that owes nothing to the writer.
	fn read_limit(&mut self) -> Option<String>;
	fn write_swap_limit(&mut self, value: &str, by: Instant) -> Writer;
	fn read_swap_limit(&mut self) -> Option<String>;
	/// The daemon's death as its parent reaps it, waited for until `by`; `None` if alive then.
	fn reap(&mut self, by: Instant) -> Option<Death>;
	fn local_counters(&mut self) -> Option<Counters>;
	fn boot_id(&mut self) -> String;
	/// The kernel's records after `cursor`, waited for until `by` or until they name the kill.
	fn kernel_lines(
		&mut self,
		cursor: &str,
		pid: u32,
		leaf: &str,
		by: Instant,
	) -> Option<Vec<String>>;
	/// Evidence, kept whatever happens next.
	fn record(&mut self, name: &str, value: Value);
}

/// The result of one attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempted {
	pub induction: Induction,
	/// After a confirmed fault: the leaf's counters once the original limits are verified back
	/// (the baseline for recovery), or why no recovery process may enter the leaf.
	pub recovery_gate: Option<Result<Counters, Vec<String>>>,
}

fn induction_json(induction: &Induction) -> Value {
	json!(format!("{induction:?}"))
}

/// The whole attempt, in the module text's order. The driver sends the daemon no signal here.
pub fn attempt(host: &mut dyn Leafside, expected: &Expected, plan: Plan) -> Attempted {
	let refused = |host: &mut dyn Leafside, why: Vec<String>| {
		host.record(
			"fault-refused.json",
			json!({"refused_before_writing": why, "limit_written": false}),
		);
		Attempted {
			induction: Induction::AttemptStopped(
				why.into_iter()
					.map(|why| format!("refused before writing: {why}"))
					.collect(),
			),
			recovery_gate: None,
		}
	};
	let before = match host.capture() {
		Ok(before) => before,
		Err(why) => return refused(host, vec![format!("the leaf could not be read: {why}")]),
	};
	if let Err(why) = preconditions(&before, expected, &plan) {
		host.record("fault-capture.json", before.to_json());
		return refused(host, why);
	}
	host.record(
		"fault-before.json",
		json!({"plan": {"target_limit": plan.target_limit, "bound_ms": plan.bound.as_millis() as u64,
			"restore_bound_ms": plan.restore_bound.as_millis() as u64}, "captured": before.to_json()}),
	);
	let by = Instant::now() + plan.bound;
	let writer = host.write_limit(&plan.target_limit.to_string(), by);
	// Read back before anything else can change it, and before any restore.
	let target_readback = host.read_limit();
	let death = host.reap(by);
	let after_local = host.local_counters();
	let kernel_lines = host.kernel_lines(
		&before.journal_cursor,
		before.pid,
		&before.leaf,
		Instant::now() + Duration::from_secs(10),
	);
	let evidence = Evidence {
		plan,
		before: before.clone(),
		writer,
		target_readback,
		driver_signals: Vec::new(),
		death,
		after_local,
		boot_id_after: host.boot_id(),
		kernel_lines,
	};
	let induction = classify(&evidence);
	host.record(
		"fault.json",
		json!({"induction": induction_json(&induction), "writer": format!("{:?}", evidence.writer),
			"target_limit": plan.target_limit, "memory.max_read_back_after_the_write": evidence.target_readback,
			"daemon": evidence.death.as_ref().map(|death| json!({"status": death.status, "leaf_empty": death.leaf_empty})),
			"local_before": before.local.to_json(), "local_after": evidence.after_local.map(Counters::to_json),
			"boot_before": before.boot_id, "boot_after": evidence.boot_id_after,
			"kernel_records_after_cursor": evidence.kernel_lines}),
	);
	if induction != Induction::Confirmed {
		return Attempted {
			induction,
			recovery_gate: None,
		};
	}
	// The limit writer has finished (a confirmed fault requires it). The original limits go
	// back, each by a bounded writer, and are read back before anything may enter the leaf.
	let restore_by = Instant::now() + plan.restore_bound;
	let restored = Restored {
		max_writer: host.write_limit(&before.memory_max, restore_by),
		swap_writer: host.write_swap_limit(&before.memory_swap_max, restore_by),
		memory_max: host.read_limit(),
		memory_swap_max: host.read_swap_limit(),
	};
	let baseline = host.local_counters();
	let gate = may_reopen(&induction, &before, &restored).and_then(|()| {
		baseline.ok_or_else(|| {
			vec!["the leaf's counters could not be read after the restore".to_owned()]
		})
	});
	host.record(
		"fault-restore.json",
		json!({"max_writer": format!("{:?}", restored.max_writer), "swap_writer": format!("{:?}", restored.swap_writer),
			"memory.max": restored.memory_max, "memory.swap.max": restored.memory_swap_max,
			"refused": gate.as_ref().err(), "baseline_after_restore": baseline.map(Counters::to_json)}),
	);
	Attempted {
		induction,
		recovery_gate: Some(gate),
	}
}

/// How long reaping may take once cleanup has begun: the wait for a command that was just
/// killed to become reapable. It starts when cleanup starts and is separate from the bound.
pub const CLEANUP_ALLOWANCE: Duration = Duration::from_secs(2);

/// Whether a process with this `SIGCHLD` disposition keeps its exited children until it waits
/// for them. A process that ignores `SIGCHLD`, or sets `SA_NOCLDWAIT`, has its children reaped
/// by the kernel: their exits cannot be observed, and a child's pid, with the group it leads,
/// is free for reuse the moment the child exits.
pub fn waitable(handler: libc::sighandler_t, flags: libc::c_int) -> Result<(), String> {
	if handler == libc::SIG_IGN {
		return Err("this process ignores SIGCHLD: the kernel reaps its children, so a child's exit cannot be observed and its process group cannot be owned".to_owned());
	}
	if flags & libc::SA_NOCLDWAIT != 0 {
		return Err("this process sets SA_NOCLDWAIT: the kernel reaps its children, so a child's exit cannot be observed and its process group cannot be owned".to_owned());
	}
	Ok(())
}

/// `waitable`, for this process as it is now.
pub fn children_are_waitable() -> Result<(), String> {
	// SAFETY: `sigaction` with a null new action only reads the current one into `current`.
	unsafe {
		let mut current: libc::sigaction = std::mem::zeroed();
		if libc::sigaction(libc::SIGCHLD, std::ptr::null(), &mut current) != 0 {
			return Err(format!(
				"the SIGCHLD disposition could not be read: {}",
				std::io::Error::last_os_error()
			));
		}
		waitable(current.sa_sigaction, current.sa_flags)
	}
}

/// Whether the child `pid` has exited and is still unreaped. The exit is only observed
/// (`WNOWAIT`): the child stays a zombie, so its pid, and with it the id of the process group
/// it leads, stays owned and cannot be given to anything else.
fn exited_unreaped(pid: i32) -> std::io::Result<bool> {
	// SAFETY: `waitid` fills the zeroed `siginfo_t` it is given; `si_pid` is read only after a
	// successful call, where it is 0 when no child has changed state.
	unsafe {
		let mut info: libc::siginfo_t = std::mem::zeroed();
		let found = libc::waitid(
			libc::P_PID,
			pid as libc::id_t,
			&mut info,
			libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
		);
		if found != 0 {
			return Err(std::io::Error::last_os_error());
		}
		Ok(info.si_pid() != 0)
	}
}

/// SIGKILL to the process group `leader` leads.
fn kill_group(leader: i32) -> std::io::Result<()> {
	// SAFETY: a signal to a process group; the caller holds the unreaped child that leads it.
	if unsafe { libc::kill(-leader, libc::SIGKILL) } == 0 {
		Ok(())
	} else {
		Err(std::io::Error::last_os_error())
	}
}

/// The two things the bounded runner asks of the system about its child. The live runner uses
/// the system's own; the controls substitute them to drive the paths the system rarely takes
/// and to count what was asked.
pub struct ChildSystem<'a> {
	/// Has the child `pid` exited, unreaped?
	pub observe: &'a mut dyn FnMut(i32) -> std::io::Result<bool>,
	/// SIGKILL the process group `pid` leads.
	pub signal_group: &'a mut dyn FnMut(i32) -> std::io::Result<()>,
}

/// Runs `command` to its end or to `by`, whichever comes first: its exit status and output, or
/// that it was stopped at the bound.
///
/// What is bounded, exactly: the wait for the command ends at `by`; reaping a command that
/// had to be killed then takes at most `CLEANUP_ALLOWANCE`, counted from the start of cleanup;
/// after that the captured output, a regular file of whatever the command wrote, is read to
/// its end with no deadline of its own.
///
/// The output goes to an unlinked scratch file, not a pipe, so nothing here waits for an end
/// of file that a descendant of the command could hold open, and a command cannot block on its
/// own output. The command leads a process group of its own, and whatever it left running in
/// that group is killed before the call returns, but only while the group's id is PROVEN to be
/// this call's: the process must keep its exited children (`children_are_waitable`, checked
/// before anything is started); the command's exit is observed without reaping it; the group
/// is signalled; and only then is the command reaped. If the command's state cannot be
/// observed, ownership is lost: the error is returned and nothing is signalled. A capture that
/// cannot be created or read is an error, never an empty output.
pub fn run_bounded(
	command: Command,
	by: Instant,
) -> Result<(std::process::ExitStatus, String), String> {
	run_bounded_traced(command, by).0
}

/// `run_bounded`, with the order of its cleanup steps.
pub fn run_bounded_traced(
	command: Command,
	by: Instant,
) -> (
	Result<(std::process::ExitStatus, String), String>,
	Vec<String>,
) {
	run_bounded_with(
		command,
		by,
		&mut ChildSystem {
			observe: &mut exited_unreaped,
			signal_group: &mut kill_group,
		},
	)
}

/// `run_bounded` over a given `ChildSystem`.
pub fn run_bounded_with(
	mut command: Command,
	by: Instant,
	system: &mut ChildSystem<'_>,
) -> (
	Result<(std::process::ExitStatus, String), String>,
	Vec<String>,
) {
	use std::io::{Read as _, Seek as _};
	static CAPTURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
	let mut trace = Vec::new();
	// Nothing is started in a process whose children the kernel reaps.
	if let Err(why) = children_are_waitable() {
		return (Err(why), trace);
	}
	let path = std::env::temp_dir().join(format!(
		"bounded-capture-{}-{}",
		std::process::id(),
		CAPTURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
	));
	let prepared = (|| {
		let capture = std::fs::File::options()
			.read(true)
			.write(true)
			.create_new(true)
			.open(&path)
			.map_err(|error| format!("the output capture could not be created: {error}"))?;
		// Unlinked at once: the capture lives only as long as its descriptors.
		std::fs::remove_file(&path)
			.map_err(|error| format!("the output capture could not be unlinked: {error}"))?;
		let output = capture
			.try_clone()
			.map_err(|error| format!("the output capture could not be shared: {error}"))?;
		Ok::<_, String>((capture, output))
	})();
	let (mut capture, output) = match prepared {
		Ok(prepared) => prepared,
		Err(why) => return (Err(why), trace),
	};
	let mut child = match command
		.stdin(Stdio::null())
		.stdout(output)
		.stderr(Stdio::null())
		.process_group(0)
		.spawn()
	{
		Ok(child) => child,
		Err(error) => return (Err(format!("not started: {error}")), trace),
	};
	let leader = child.id() as i32;
	// The command's exit is observed, never reaped, until its group has been signalled. An
	// interrupted observation is made again, within the bound; any other failure means the
	// command can no longer be shown to be this call's unreaped child.
	let ended = loop {
		match (system.observe)(leader) {
			Ok(true) => break Ok(true),
			Ok(false) if Instant::now() < by => std::thread::sleep(Duration::from_millis(5)),
			Ok(false) => break Ok(false),
			Err(error)
				if error.kind() == std::io::ErrorKind::Interrupted && Instant::now() < by => {}
			Err(error) => break Err(error),
		}
	};
	let ended = match ended {
		Ok(ended) => ended,
		Err(error) => {
			// Ownership is lost. The numeric group id may be anyone's now, so nothing is
			// signalled; the child is collected only if it happens to be collectable.
			trace.push(format!(
				"lost sight of the command ({error}): its group is not proven to be this call's and was not signalled"
			));
			let _ = child.try_wait();
			return (
				Err(format!(
					"the command's state could not be observed ({error}); nothing was signalled, and the command or what it started may still be running"
				)),
				trace,
			);
		}
	};
	if ended {
		trace.push("observed the command's exit without reaping it".to_owned());
	}
	// The group's id is the command's pid, which the unreaped command still holds, whether it
	// is a zombie or still running. Whatever is left in the group ends here. (The state named
	// in the trace is a reading for the reader; ownership rests on the observation above.)
	let state = std::fs::read_to_string(format!("/proc/{leader}/stat"))
		.ok()
		.and_then(|stat| {
			let after = stat.rfind(')')?;
			stat[after + 1..]
				.split_whitespace()
				.next()
				.map(str::to_owned)
		});
	let state = match state.as_deref() {
		Some("Z") => "zombie",
		Some(_) => "running",
		None => "unreadable",
	};
	let signalled = (system.signal_group)(leader);
	match &signalled {
		Ok(()) => trace.push(format!("signalled the group while its leader was {state}")),
		Err(error) => trace.push(format!(
			"signalling the group while its leader was {state} failed: {error}"
		)),
	}
	// Only now is the command reaped. One that was running was just killed: wait for it, no
	// longer than the cleanup allowance, which starts here.
	let reap_by = Instant::now() + CLEANUP_ALLOWANCE;
	let reaped = loop {
		match child.try_wait() {
			Ok(Some(status)) => break Ok(status),
			Ok(None) if Instant::now() < reap_by => std::thread::sleep(Duration::from_millis(5)),
			Ok(None) => break Err("not reaped within the cleanup allowance".to_owned()),
			Err(error) => break Err(format!("its status could not be read: {error}")),
		}
	};
	if reaped.is_ok() {
		trace.push("reaped the command".to_owned());
	}
	let result = (|| {
		if let Err(error) = &signalled {
			return Err(format!(
				"the command's group could not be signalled ({error}); what it started may still be running{}",
				if ended {
					""
				} else {
					", and the command had outlived its bound"
				}
			));
		}
		if !ended {
			return Err(match &reaped {
				Ok(_) => "stopped at its bound".to_owned(),
				Err(why) => format!("stopped at its bound and {why}"),
			});
		}
		let status = reaped.clone()?;
		let mut out = Vec::new();
		capture
			.rewind()
			.and_then(|()| capture.read_to_end(&mut out))
			.map_err(|error| format!("the output capture could not be read: {error}"))?;
		Ok((status, String::from_utf8_lossy(&out).into_owned()))
	})();
	(result, trace)
}

/// Writes `value` to `path` from a separate process, bounded from outside: the writing process
/// is this driver's child (so it is charged to the driver's group, never the daemon's leaf),
/// in a process group of its own. If it has not exited by `by` it is killed and reaped, and
/// the result says whether it is known to be gone. A write into a cgroup file can sit in the
/// kernel for as long as reclaim takes; a thread doing it could only be abandoned.
pub fn bounded_write(path: &Path, value: &str, by: Instant) -> Writer {
	let started = Instant::now();
	let child = Command::new("/bin/sh")
		.args(["-c", "printf %s \"$1\" > \"$2\"", "sh", value])
		.arg(path)
		.stdin(Stdio::null())
		.stdout(Stdio::null())
		.stderr(Stdio::null())
		.process_group(0)
		.spawn();
	let mut child = match child {
		Ok(child) => child,
		Err(error) => return Writer::NotStarted(error.to_string()),
	};
	loop {
		match child.try_wait() {
			Ok(Some(status)) => {
				return Writer::Finished {
					exit: match (status.code(), status.signal()) {
						(Some(code), _) => format!("exit={code}"),
						(None, Some(signal)) => format!("exit=signal-{signal}"),
						(None, None) => "exit=unknown".to_owned(),
					},
					elapsed_ms: started.elapsed().as_millis() as u64,
				};
			}
			Ok(None) if Instant::now() < by => std::thread::sleep(Duration::from_millis(10)),
			_ => break,
		}
	}
	// The bound passed. Stop the writer from outside and learn whether it is gone: a process
	// stuck in the kernel dies at its next chance, so the wait for it is bounded as well.
	let _ = child.kill();
	let gone_by = Instant::now() + Duration::from_secs(10);
	let reaped = loop {
		match child.try_wait() {
			Ok(Some(_)) => break true,
			Ok(None) if Instant::now() < gone_by => std::thread::sleep(Duration::from_millis(10)),
			_ => break false,
		}
	};
	Writer::StoppedAtBound { reaped }
}

/// The kernel's records after `cursor`, one message a line, or why they could not be read.
pub fn kernel_lines_after(cursor: &str, by: Instant) -> Result<Vec<String>, String> {
	let mut command = Command::new("journalctl");
	command
		.args(["-k", "--no-pager", "-o", "cat"])
		.arg(format!("--after-cursor={cursor}"));
	let (status, out) = run_bounded(command, by).map_err(|why| format!("journalctl: {why}"))?;
	if !status.success() {
		return Err(format!("journalctl ended {status:?}"));
	}
	Ok(out.lines().map(str::to_owned).collect())
}

/// A cursor at the end of the kernel's records now.
pub fn kernel_cursor_now(by: Instant) -> Result<String, String> {
	let mut command = Command::new("journalctl");
	command.args(["-k", "-n", "0", "--show-cursor", "--no-pager"]);
	let (status, out) = run_bounded(command, by).map_err(|why| format!("journalctl: {why}"))?;
	out.lines()
		.find_map(|line| line.strip_prefix("-- cursor: "))
		.map(str::to_owned)
		.ok_or_else(|| format!("journalctl gave no cursor (ended {status:?})"))
}
