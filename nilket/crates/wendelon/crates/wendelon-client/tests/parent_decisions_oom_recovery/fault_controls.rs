//! Offline controls of the lowered-limit fault: its decisions, the whole attempt driven through
//! its interface by a fixture that records every write asked of it, and the bounded pieces of
//! I/O. No daemon, no cgroup and no memory fault: the kernel records are two real ones from
//! earlier sealed kills on another host, and the bounded writer is run against a regular file,
//! a pipe nobody reads, and a directory, all under the test's own scratch directory.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::fault::*;

const LEAF: &str =
	"/user.slice/user-1003.slice/user@1003.service/app.slice/run-p1-i2.scope/wendelon";
const PID: u32 = 475_720;
const START: u64 = 471_800_826;
const BOOT: &str = "729c153d-8123-42db-94ab-71c8292f59f1";
const ORIGINAL_MAX: &str = "4294967296";
const TARGET: &str = "4194304";

fn plan() -> Plan {
	Plan {
		target_limit: 4 << 20,
		bound: Duration::from_secs(60),
		restore_bound: Duration::from_secs(30),
	}
}

fn expected() -> Expected {
	Expected {
		pid: PID,
		start_time: START,
		memory_max: ORIGINAL_MAX.into(),
		memory_swap_max: "0".into(),
	}
}

/// A real kernel summary of a memory-cgroup kill, with the group rewritten to this fixture's.
fn kernel_record(pid: u32, leaf: &str) -> String {
	format!(
		"oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=(null),cpuset=user.slice,mems_allowed=0,oom_memcg={leaf},task_memcg={leaf},task=nilket,pid={pid},uid=1003"
	)
}

fn captured() -> Captured {
	Captured {
		pid: PID,
		start_time: START,
		members: vec![PID],
		leaf: LEAF.into(),
		memory_max: ORIGINAL_MAX.into(),
		memory_swap_max: "0".into(),
		memory_current: 30_302_208,
		local: Counters::default(),
		boot_id: BOOT.into(),
		journal_cursor: "s=1;i=2".into(),
	}
}

fn finished(exit: &str) -> Writer {
	Writer::Finished {
		exit: exit.into(),
		elapsed_ms: 12,
	}
}

fn killed() -> Counters {
	Counters {
		max: 0,
		oom: 1,
		oom_kill: 1,
		oom_group_kill: 0,
	}
}

fn dead() -> Death {
	Death {
		status: "exit=signal-9".into(),
		leaf_empty: true,
	}
}

/// The confirmed case: everything the fault needs.
fn evidence() -> Evidence {
	Evidence {
		plan: plan(),
		before: captured(),
		writer: finished("exit=0"),
		target_readback: Some(TARGET.into()),
		driver_signals: Vec::new(),
		death: Some(dead()),
		after_local: Some(killed()),
		boot_id_after: BOOT.into(),
		kernel_lines: Some(vec![
			"some unrelated kernel line".into(),
			kernel_record(PID, LEAF),
			format!(
				"Memory cgroup out of memory: Killed process {PID} (nilket) total-vm:2304844kB, anon-rss:783268kB"
			),
		]),
	}
}

fn unattributed(evidence: &Evidence, needle: &str) {
	match classify(evidence) {
		Induction::UnattributedDeath(why) => assert!(
			why.iter().any(|reason| reason.contains(needle)),
			"expected an unattributed death naming {needle:?}: {why:?}"
		),
		other => panic!("expected an unattributed death naming {needle:?}: {other:?}"),
	}
}

fn unproven(evidence: &Evidence, needle: &str) -> OomFacts {
	match classify(evidence) {
		Induction::TreatmentUnproven { why, facts } => {
			assert!(
				why.iter().any(|reason| reason.contains(needle)),
				"expected an unproven treatment naming {needle:?}: {why:?}"
			);
			facts
		}
		other => panic!("expected an unproven treatment naming {needle:?}: {other:?}"),
	}
}

#[test]
fn the_whole_evidence_confirms_the_fault() {
	assert_eq!(classify(&evidence()), Induction::Confirmed);
}

#[test]
fn a_failed_limit_write_attributes_nothing_and_keeps_the_facts() {
	// The writer ended with exit 1 and every other piece qualifies: the daemon is dead by
	// SIGKILL, the counters moved, the kernel names the kill. Whether THIS limit did it is
	// unproven, so it is not a confirmed fault; what was seen is kept as facts.
	let mut failed = evidence();
	failed.writer = finished("exit=1");
	let facts = unproven(&failed, "the limit write did not succeed");
	assert_eq!(
		facts,
		OomFacts {
			daemon: Some(dead()),
			local_before: Counters::default(),
			local_after: Some(killed()),
			kernel_names_the_kill: Some(true),
		}
	);
	// The same failed write with a live daemon: not "the intended kill was absent", because
	// the limit is not shown to have been applied at all.
	let mut alive = evidence();
	alive.writer = finished("exit=1");
	alive.target_readback = Some(ORIGINAL_MAX.into());
	alive.death = None;
	alive.after_local = Some(Counters::default());
	alive.kernel_lines = Some(Vec::new());
	let facts = unproven(&alive, "the limit write did not succeed");
	assert_eq!(facts.daemon, None);
	assert_eq!(facts.kernel_names_the_kill, Some(false));
	// A writer killed by a signal is no success either.
	let mut signalled = evidence();
	signalled.writer = finished("exit=signal-15");
	unproven(&signalled, "the limit write did not succeed");
}

#[test]
fn a_limit_that_does_not_read_back_as_the_target_attributes_nothing() {
	// The writer reports success; the leaf says otherwise, or cannot be read.
	let mut other = evidence();
	other.target_readback = Some(ORIGINAL_MAX.into());
	unproven(&other, "not the target 4194304");
	let mut unreadable = evidence();
	unreadable.target_readback = None;
	let facts = unproven(&unreadable, "could not be read back");
	assert_eq!(facts.daemon, Some(dead()));
	// With a live daemon as well.
	let mut alive = evidence();
	alive.target_readback = Some("max".into());
	alive.death = None;
	unproven(&alive, "not the target");
}

#[test]
fn a_late_writer_stops_the_attempt_whatever_else_happened() {
	for reaped in [true, false] {
		let mut late = evidence();
		late.writer = Writer::StoppedAtBound { reaped };
		assert!(
			matches!(classify(&late), Induction::AttemptStopped(why) if why[0].contains("did not finish within the bound"))
		);
	}
	let mut unstarted = evidence();
	unstarted.writer = Writer::NotStarted("no such file".into());
	assert!(matches!(classify(&unstarted), Induction::AttemptStopped(_)));
}

#[test]
fn no_kill_is_an_observed_absence_only_when_the_limit_is_proven_applied() {
	let mut alive = evidence();
	alive.death = None;
	alive.after_local = Some(Counters::default());
	alive.kernel_lines = Some(Vec::new());
	assert!(
		matches!(classify(&alive), Induction::IntendedKillAbsent(why) if why[0].contains("was written and read back"))
	);
}

#[test]
fn a_death_without_attribution_is_unattributed() {
	let mut silent = evidence();
	silent.kernel_lines = Some(vec!["some unrelated kernel line".into()]);
	unattributed(&silent, "no kernel record after the cursor");
	let mut unreadable = evidence();
	unreadable.kernel_lines = None;
	unattributed(&unreadable, "could not be read");
	let mut other_pid = evidence();
	other_pid.kernel_lines = Some(vec![kernel_record(PID + 1, LEAF)]);
	unattributed(&other_pid, "no kernel record after the cursor");
	let mut other_group = evidence();
	other_group.kernel_lines = Some(vec![kernel_record(PID, "/user.slice/another")]);
	unattributed(&other_group, "no kernel record after the cursor");
	let mut parent_group = evidence();
	parent_group.kernel_lines = Some(vec![kernel_record(PID, LEAF).replace(
		&format!("oom_memcg={LEAF}"),
		"oom_memcg=/user.slice/user-1003.slice",
	)]);
	unattributed(&parent_group, "no kernel record after the cursor");
	let mut global = evidence();
	global.kernel_lines = Some(vec![
		kernel_record(PID, LEAF).replace("CONSTRAINT_MEMCG", "CONSTRAINT_NONE"),
	]);
	unattributed(&global, "no kernel record after the cursor");
	let mut killed_line_only = evidence();
	killed_line_only.kernel_lines = Some(vec![format!(
		"Memory cgroup out of memory: Killed process {PID} (nilket) total-vm:1kB"
	)]);
	unattributed(&killed_line_only, "no kernel record after the cursor");
	let mut rebooted = evidence();
	rebooted.boot_id_after = "00000000-0000-0000-0000-000000000000".into();
	unattributed(&rebooted, "boot changed");
}

#[test]
fn counters_that_did_not_move_as_required_do_not_attribute() {
	let mut none = evidence();
	none.after_local = Some(Counters::default());
	unattributed(&none, "not up by exactly one");
	let mut two = evidence();
	two.after_local = Some(Counters {
		oom: 2,
		oom_kill: 2,
		..Counters::default()
	});
	unattributed(&two, "not up by exactly one");
	let mut foreign = evidence();
	foreign.after_local = Some(Counters {
		oom_kill: 1,
		..Counters::default()
	});
	unattributed(&foreign, "oom did not rise");
	let mut unread = evidence();
	unread.after_local = None;
	unattributed(&unread, "could not be read after the death");
}

#[test]
fn another_way_of_dying_is_not_this_fault() {
	let mut exited = evidence();
	exited.death = Some(Death {
		status: "exit=86".into(),
		leaf_empty: true,
	});
	unattributed(&exited, "not a SIGKILL status");
	let mut crowded = evidence();
	crowded.death = Some(Death {
		status: "exit=signal-9".into(),
		leaf_empty: false,
	});
	unattributed(&crowded, "not empty");
}

#[test]
fn a_cleanup_kill_cannot_qualify() {
	let mut cleaned = evidence();
	cleaned.driver_signals = vec!["SIGKILL (teardown)".into()];
	unattributed(&cleaned, "a kill of its own cannot qualify");
}

#[test]
fn the_limit_may_be_written_only_under_every_precondition() {
	assert_eq!(preconditions(&captured(), &expected(), &plan()), Ok(()));
	let refused = |alter: &dyn Fn(&mut Captured), needle: &str| {
		let mut altered = captured();
		alter(&mut altered);
		let why = preconditions(&altered, &expected(), &plan()).expect_err(needle);
		assert!(
			why.iter().any(|reason| reason.contains(needle)),
			"{needle}: {why:?}"
		);
	};
	refused(
		&|c| c.members = vec![PID, PID + 7],
		"not exactly the daemon",
	);
	refused(&|c| c.members = Vec::new(), "not exactly the daemon");
	refused(&|c| c.members = vec![PID + 7], "not exactly the daemon");
	refused(&|c| c.pid = PID + 1, "not the daemon that was started");
	refused(
		&|c| c.start_time = START + 1,
		"not the daemon that was started",
	);
	refused(&|c| c.start_time = 0, "start time could not be read");
	refused(
		&|c| c.memory_max = "max".into(),
		"not the original 4294967296",
	);
	refused(
		&|c| c.memory_max = TARGET.into(),
		"not the original 4294967296",
	);
	refused(
		&|c| c.memory_swap_max = "max".into(),
		"memory.swap.max reads",
	);
	refused(
		&|c| c.memory_current = 4 << 20,
		"is not above the declared target",
	);
	refused(
		&|c| c.memory_current = 0,
		"is not above the declared target",
	);
	refused(&|c| c.journal_cursor = String::new(), "is missing");
	refused(&|c| c.boot_id = String::new(), "is missing");
	refused(&|c| c.leaf = "wendelon".into(), "is missing");
}

// ---- the whole attempt, through its interface, with a recording fixture ----

/// A leaf that exists only here. It answers from what it was given and records every write
/// asked of it and every evidence record handed to it.
struct Fixture {
	capture: Result<Captured, String>,
	/// Results of successive `write_limit` calls; a call beyond them is a test error.
	limit_writers: VecDeque<Writer>,
	/// What `memory.max` reads after each `write_limit` call, in order.
	limit_reads: VecDeque<Option<String>>,
	swap_writer: Writer,
	swap_read: Option<String>,
	death: Option<Death>,
	/// Successive `local_counters` readings.
	counters: VecDeque<Option<Counters>>,
	kernel: Option<Vec<String>>,
	// What was asked.
	limit_writes: Vec<String>,
	swap_writes: Vec<String>,
	records: Vec<(String, Value)>,
}

impl Fixture {
	/// Answers for the confirmed case with a clean restore.
	fn confirmed() -> Self {
		Self {
			capture: Ok(captured()),
			limit_writers: VecDeque::from([finished("exit=0"), finished("exit=0")]),
			limit_reads: VecDeque::from([Some(TARGET.into()), Some(ORIGINAL_MAX.into())]),
			swap_writer: finished("exit=0"),
			swap_read: Some("0".into()),
			death: Some(dead()),
			counters: VecDeque::from([Some(killed()), Some(killed())]),
			kernel: Some(vec![kernel_record(PID, LEAF)]),
			limit_writes: Vec::new(),
			swap_writes: Vec::new(),
			records: Vec::new(),
		}
	}

	fn record(&self, name: &str) -> &Value {
		&self
			.records
			.iter()
			.find(|(found, _)| found == name)
			.unwrap_or_else(|| panic!("no {name} among {:?}", self.names()))
			.1
	}

	fn names(&self) -> Vec<&str> {
		self.records.iter().map(|(name, _)| name.as_str()).collect()
	}
}

impl Leafside for Fixture {
	fn capture(&mut self) -> Result<Captured, String> {
		self.capture.clone()
	}

	fn write_limit(&mut self, value: &str, _by: Instant) -> Writer {
		self.limit_writes.push(value.to_owned());
		self.limit_writers
			.pop_front()
			.expect("a limit write the fixture was not told about")
	}

	fn read_limit(&mut self) -> Option<String> {
		self.limit_reads
			.pop_front()
			.expect("a limit read the fixture was not told about")
	}

	fn write_swap_limit(&mut self, value: &str, _by: Instant) -> Writer {
		self.swap_writes.push(value.to_owned());
		self.swap_writer.clone()
	}

	fn read_swap_limit(&mut self) -> Option<String> {
		self.swap_read.clone()
	}

	fn reap(&mut self, _by: Instant) -> Option<Death> {
		self.death.clone()
	}

	fn local_counters(&mut self) -> Option<Counters> {
		self.counters
			.pop_front()
			.expect("a counters read the fixture was not told about")
	}

	fn boot_id(&mut self) -> String {
		BOOT.into()
	}

	fn kernel_lines(
		&mut self,
		_cursor: &str,
		_pid: u32,
		_leaf: &str,
		_by: Instant,
	) -> Option<Vec<String>> {
		self.kernel.clone()
	}

	fn record(&mut self, name: &str, value: Value) {
		self.records.push((name.to_owned(), value));
	}
}

/// A refusal: no write of either limit was asked for, and the refusal is on record saying so.
fn refused_without_a_write(mut fixture: Fixture, needle: &str) {
	let attempted = attempt(&mut fixture, &expected(), plan());
	assert_eq!(
		fixture.limit_writes,
		Vec::<String>::new(),
		"{needle}: the limit was written"
	);
	assert_eq!(
		fixture.swap_writes,
		Vec::<String>::new(),
		"{needle}: the swap limit was written"
	);
	match &attempted.induction {
		Induction::AttemptStopped(why) => assert!(
			why.iter()
				.any(|reason| reason.starts_with("refused before writing")
					&& reason.contains(needle)),
			"{needle}: {why:?}"
		),
		other => panic!("{needle}: {other:?}"),
	}
	assert_eq!(attempted.recovery_gate, None);
	let refusal = fixture.record("fault-refused.json");
	assert_eq!(refusal["limit_written"], false);
	assert!(
		refusal["refused_before_writing"]
			.to_string()
			.contains(needle),
		"{refusal}"
	);
	assert!(
		!fixture.names().contains(&"fault.json"),
		"nothing was classified"
	);
}

#[test]
fn a_crowded_leaf_or_a_wrong_target_is_refused_with_no_write() {
	let altered = |alter: &dyn Fn(&mut Captured)| {
		let mut fixture = Fixture::confirmed();
		let mut reading = captured();
		alter(&mut reading);
		fixture.capture = Ok(reading);
		fixture
	};
	refused_without_a_write(
		altered(&|c| c.members = vec![PID, 99]),
		"not exactly the daemon",
	);
	refused_without_a_write(
		altered(&|c| c.members = Vec::new()),
		"not exactly the daemon",
	);
	refused_without_a_write(
		altered(&|c| c.pid = PID + 1),
		"not the daemon that was started",
	);
	refused_without_a_write(
		altered(&|c| c.start_time = START + 9),
		"not the daemon that was started",
	);
	refused_without_a_write(
		altered(&|c| c.memory_max = "max".into()),
		"not the original 4294967296",
	);
	refused_without_a_write(
		altered(&|c| c.memory_swap_max = "max".into()),
		"memory.swap.max reads",
	);
	// A charge at or below the declared target: this target cannot exhaust this leaf.
	refused_without_a_write(
		altered(&|c| c.memory_current = 3 << 20),
		"is not above the declared target",
	);
	// A leaf that cannot be read at all.
	let mut unreadable = Fixture::confirmed();
	unreadable.capture = Err("memory.events.local: permission denied".into());
	refused_without_a_write(unreadable, "the leaf could not be read");
}

#[test]
fn a_valid_placement_gets_exactly_one_write_of_the_target_then_a_verified_restore() {
	let mut fixture = Fixture::confirmed();
	let attempted = attempt(&mut fixture, &expected(), plan());
	assert_eq!(attempted.induction, Induction::Confirmed);
	// One write of the target; then, and only because the fault is confirmed, the originals.
	assert_eq!(
		fixture.limit_writes,
		vec![TARGET.to_owned(), ORIGINAL_MAX.to_owned()]
	);
	assert_eq!(fixture.swap_writes, vec!["0".to_owned()]);
	assert_eq!(attempted.recovery_gate, Some(Ok(killed())));
	assert_eq!(
		fixture.names(),
		vec!["fault-before.json", "fault.json", "fault-restore.json"]
	);
	// The limit as read back after the write, before the restore, is on record.
	assert_eq!(
		fixture.record("fault.json")["memory.max_read_back_after_the_write"],
		TARGET
	);
	assert_eq!(
		fixture.record("fault-restore.json")["memory.max"],
		ORIGINAL_MAX
	);
}

#[test]
fn an_unconfirmed_attempt_gets_its_one_write_and_no_restore_and_no_gate() {
	// The daemon survived the proven limit.
	let mut alive = Fixture::confirmed();
	alive.death = None;
	alive.counters = VecDeque::from([Some(Counters::default())]);
	alive.kernel = Some(Vec::new());
	let attempted = attempt(&mut alive, &expected(), plan());
	assert!(matches!(
		attempted.induction,
		Induction::IntendedKillAbsent(_)
	));
	assert_eq!(alive.limit_writes, vec![TARGET.to_owned()]);
	assert_eq!(alive.swap_writes, Vec::<String>::new());
	assert_eq!(attempted.recovery_gate, None);
	assert_eq!(alive.names(), vec!["fault-before.json", "fault.json"]);
	// The write failed and the daemon died anyway: unproven, one write, no restore, the facts
	// on record.
	let mut failed = Fixture::confirmed();
	failed.limit_writers = VecDeque::from([finished("exit=1")]);
	failed.limit_reads = VecDeque::from([Some(ORIGINAL_MAX.into())]);
	failed.counters = VecDeque::from([Some(killed())]);
	let attempted = attempt(&mut failed, &expected(), plan());
	assert!(
		matches!(&attempted.induction, Induction::TreatmentUnproven { facts, .. } if facts.daemon == Some(dead()))
	);
	assert_eq!(failed.limit_writes, vec![TARGET.to_owned()]);
	assert_eq!(attempted.recovery_gate, None);
	assert!(
		failed.record("fault.json")["induction"]
			.to_string()
			.contains("TreatmentUnproven")
	);
	// The write was still in progress at the bound.
	let mut late = Fixture::confirmed();
	late.limit_writers = VecDeque::from([Writer::StoppedAtBound { reaped: true }]);
	late.limit_reads = VecDeque::from([Some(TARGET.into())]);
	late.counters = VecDeque::from([Some(killed())]);
	let attempted = attempt(&mut late, &expected(), plan());
	assert!(matches!(attempted.induction, Induction::AttemptStopped(_)));
	assert_eq!(late.limit_writes, vec![TARGET.to_owned()]);
	assert_eq!(attempted.recovery_gate, None);
}

#[test]
fn a_failed_restore_closes_the_gate_after_a_confirmed_fault() {
	let gate = |alter: &dyn Fn(&mut Fixture)| {
		let mut fixture = Fixture::confirmed();
		alter(&mut fixture);
		let attempted = attempt(&mut fixture, &expected(), plan());
		assert_eq!(attempted.induction, Induction::Confirmed);
		let refusal = attempted
			.recovery_gate
			.expect("a gate")
			.expect_err("a closed gate");
		assert!(fixture.record("fault-restore.json")["refused"].is_array());
		refusal.join("; ")
	};
	// The ceiling reads back as the lowered target.
	assert!(
		gate(&|f| f.limit_reads = VecDeque::from([Some(TARGET.into()), Some(TARGET.into())]))
			.contains("not the original 4294967296")
	);
	// The restore writer was stopped at its bound, or failed.
	assert!(
		gate(&|f| f.limit_writers =
			VecDeque::from([finished("exit=0"), Writer::StoppedAtBound { reaped: false }]))
		.contains("memory.max did not finish cleanly")
	);
	assert!(
		gate(&|f| f.swap_writer = finished("exit=1"))
			.contains("memory.swap.max did not finish cleanly")
	);
	// The swap limit or the ceiling cannot be read back, or reads as something else.
	assert!(gate(&|f| f.swap_read = Some("max".into())).contains("memory.swap.max reads"));
	assert!(
		gate(&|f| f.limit_reads = VecDeque::from([Some(TARGET.into()), None]))
			.contains("memory.max reads None")
	);
	// The counters cannot be read for the baseline.
	assert!(
		gate(&|f| f.counters = VecDeque::from([Some(killed()), None]))
			.contains("could not be read after the restore")
	);
}

#[test]
fn recovery_enters_only_after_a_confirmed_fault_and_a_verified_restore() {
	let restored = Restored {
		max_writer: finished("exit=0"),
		swap_writer: finished("exit=0"),
		memory_max: Some(ORIGINAL_MAX.into()),
		memory_swap_max: Some("0".into()),
	};
	assert_eq!(
		may_reopen(&Induction::Confirmed, &captured(), &restored),
		Ok(())
	);
	for induction in [
		Induction::IntendedKillAbsent(vec![]),
		Induction::UnattributedDeath(vec![]),
		Induction::AttemptStopped(vec![]),
		Induction::TreatmentUnproven {
			why: vec![],
			facts: OomFacts {
				daemon: None,
				local_before: Counters::default(),
				local_after: None,
				kernel_names_the_kill: None,
			},
		},
	] {
		assert!(may_reopen(&induction, &captured(), &restored).is_err());
	}
}

#[test]
fn a_further_kill_during_recovery_is_reported() {
	assert_eq!(further_kills(killed(), killed()), None);
	let again = Counters {
		oom: 2,
		oom_kill: 2,
		..killed()
	};
	assert!(
		further_kills(killed(), again)
			.unwrap()
			.contains("further out-of-memory events")
	);
}

#[test]
fn the_counters_file_is_read_whole_or_not_at_all() {
	let text = "low 0\nhigh 0\nmax 3\noom 1\noom_kill 1\noom_group_kill 0\nsock_throttled 0\n";
	assert_eq!(
		Counters::parse(text),
		Some(Counters {
			max: 3,
			oom: 1,
			oom_kill: 1,
			oom_group_kill: 0,
		})
	);
	// `oom` must not be read out of `oom_kill`, and a file missing a counter is no reading.
	assert_eq!(
		Counters::parse("max 0\noom_kill 1\noom_group_kill 0\n"),
		None
	);
	assert_eq!(Counters::parse(""), None);
}

#[test]
fn the_kernel_record_is_matched_on_its_own_fields() {
	// The two real summaries, unchanged, name their own pids and groups and no others.
	let real = [
		"oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=(null),cpuset=user.slice,mems_allowed=0,oom_memcg=/user.slice/user-1003.slice/user@1003.service/app.slice/cap-20261126sn3-bigfoot-pd-p1.service/node,task_memcg=/user.slice/user-1003.slice/user@1003.service/app.slice/cap-20261126sn3-bigfoot-pd-p1.service/node,task=s7-measure,pid=475720,uid=1003".to_owned(),
		"oom-kill:constraint=CONSTRAINT_MEMCG,nodemask=(null),cpuset=user.slice,mems_allowed=0,oom_memcg=/user.slice/user-1003.slice/user@1003.service/app.slice/cap-20261126sn2-bigfoot-pd-p1.service/node,task_memcg=/user.slice/user-1003.slice/user@1003.service/app.slice/cap-20261126sn2-bigfoot-pd-p1.service/node,task=s7-measure,pid=64661,uid=1003".to_owned(),
	];
	let third = "/user.slice/user-1003.slice/user@1003.service/app.slice/cap-20261126sn3-bigfoot-pd-p1.service/node";
	assert!(kernel_names_the_kill(&real, 475_720, third));
	assert!(
		!kernel_names_the_kill(&real, 64_661, third),
		"the other kill's pid under this group"
	);
	assert!(
		!kernel_names_the_kill(&real, 47_572, third),
		"a prefix of the pid"
	);
	assert!(
		!kernel_names_the_kill(&real, 475_720, &third[..third.len() - 5]),
		"a parent of the group"
	);
	let prefixed = vec![format!("Dec 01 20:00:00 slim kernel: {}", real[0])];
	assert!(kernel_names_the_kill(&prefixed, 475_720, third));
}

#[test]
fn the_bounded_writer_finishes_on_a_file_and_is_stopped_on_a_pipe_nobody_reads() {
	let dir = std::env::temp_dir().join(format!("oom-recovery-writer-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).unwrap();
	// A regular file: the writer finishes and the value is there.
	let file = dir.join("memory.max");
	let wrote = bounded_write(&file, TARGET, Instant::now() + Duration::from_secs(10));
	assert!(
		matches!(&wrote, Writer::Finished { exit, .. } if exit == "exit=0"),
		"{wrote:?}"
	);
	assert_eq!(std::fs::read_to_string(&file).unwrap(), TARGET);
	// A pipe with no reader: opening it for writing blocks in the kernel, as a limit write can.
	// The bound passes, the writer is killed from outside and is known to be gone, and this
	// call itself returns soon after the bound.
	let pipe = dir.join("blocked");
	let made = std::process::Command::new("mkfifo")
		.arg(&pipe)
		.status()
		.unwrap();
	assert!(made.success());
	let started = Instant::now();
	let late = bounded_write(&pipe, TARGET, Instant::now() + Duration::from_millis(300));
	assert_eq!(late, Writer::StoppedAtBound { reaped: true });
	assert!(
		started.elapsed() < Duration::from_secs(5),
		"{:?}",
		started.elapsed()
	);
	// A path that cannot be written: the writer ends by itself, badly. A finished writer with a
	// failure proves no limit and passes no restore.
	let refused = bounded_write(&dir, "0", Instant::now() + Duration::from_secs(10));
	assert!(
		matches!(&refused, Writer::Finished { exit, .. } if exit != "exit=0"),
		"{refused:?}"
	);
	let mut unwritten = evidence();
	unwritten.writer = refused.clone();
	unproven(&unwritten, "the limit write did not succeed");
	let restored = Restored {
		max_writer: refused,
		swap_writer: finished("exit=0"),
		memory_max: Some(ORIGINAL_MAX.into()),
		memory_swap_max: Some("0".into()),
	};
	assert!(may_reopen(&Induction::Confirmed, &captured(), &restored).is_err());
	std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_command_that_outlives_its_bound_is_stopped_and_said_to_be() {
	let mut sleeper = std::process::Command::new("sleep");
	sleeper.arg("30");
	let started = Instant::now();
	let stopped = run_bounded(sleeper, Instant::now() + Duration::from_millis(200));
	assert_eq!(
		stopped.map(|(_, out)| out),
		Err("stopped at its bound".to_owned())
	);
	assert!(started.elapsed() < Duration::from_secs(5));
	let mut quick = std::process::Command::new("printf");
	quick.arg("done");
	let (status, out) = run_bounded(quick, Instant::now() + Duration::from_secs(10)).unwrap();
	assert!(status.success());
	assert_eq!(out, "done");
}

#[test]
fn a_command_whose_output_exceeds_a_pipe_ends_within_its_bound() {
	// Four mebibytes, far more than a pipe holds. A helper that waited for the exit before
	// reading would leave the command blocked on its own output until the bound.
	let mut large = std::process::Command::new("head");
	large.args(["-c", "4194304", "/dev/zero"]);
	let started = Instant::now();
	let (status, out) = run_bounded(large, Instant::now() + Duration::from_secs(1))
		.expect("the command ends by itself well inside one second");
	assert!(status.success());
	assert_eq!(out.len(), 4_194_304);
	assert!(
		started.elapsed() < Duration::from_secs(1),
		"{:?}",
		started.elapsed()
	);
}

#[test]
fn a_descendant_holding_the_output_does_not_stretch_the_bound() {
	// The command exits at once and leaves a child of its own holding its output for 0.8 s.
	// The call returns the command's success without waiting for that child, which is ended
	// with the command's group.
	let mut early = std::process::Command::new("/bin/sh");
	early.args(["-c", "sleep 0.8 & echo started; exit 0"]);
	let started = Instant::now();
	let (status, out) = run_bounded(early, Instant::now() + Duration::from_millis(100))
		.expect("the command itself ended inside the bound");
	assert!(status.success());
	assert_eq!(out, "started\n");
	assert!(
		started.elapsed() < Duration::from_millis(500),
		"{:?}",
		started.elapsed()
	);
	// The command waits for that child and so outlives its bound: stopped at the bound, not
	// after the child's 0.8 s.
	let mut waiting = std::process::Command::new("/bin/sh");
	waiting.args(["-c", "sleep 0.8 & wait"]);
	let started = Instant::now();
	let stopped = run_bounded(waiting, Instant::now() + Duration::from_millis(100));
	assert_eq!(
		stopped.map(|(_, out)| out),
		Err("stopped at its bound".to_owned())
	);
	assert!(
		started.elapsed() < Duration::from_millis(500),
		"{:?}",
		started.elapsed()
	);
}

#[test]
fn a_commands_group_is_signalled_before_the_command_is_reaped() {
	// The order, on both paths. No process id is reused here or needs to be: what is checked
	// is that the group is signalled while the command that leads it is still unreaped, which
	// is what keeps the group's id from being anyone else's.
	// A command that ends by itself: its exit is observed without reaping, the group is
	// signalled while the command is a zombie, and only then is it reaped.
	let mut quick = std::process::Command::new("/bin/sh");
	quick.args(["-c", "sleep 0.8 & echo started; exit 0"]);
	let (result, trace) = run_bounded_traced(quick, Instant::now() + Duration::from_secs(5));
	assert_eq!(
		result.map(|(status, out)| (status.success(), out)),
		Ok((true, "started\n".to_owned()))
	);
	assert_eq!(
		trace,
		vec![
			"observed the command's exit without reaping it".to_owned(),
			"signalled the group while its leader was zombie".to_owned(),
			"reaped the command".to_owned(),
		]
	);
	// A command that outlives its bound: nothing is observed as an exit; the group is
	// signalled while the command is still running; then it is reaped, within the allowance.
	let mut slow = std::process::Command::new("sleep");
	slow.arg("30");
	let started = Instant::now();
	let (result, trace) = run_bounded_traced(slow, Instant::now() + Duration::from_millis(200));
	assert_eq!(
		result.map(|(_, out)| out),
		Err("stopped at its bound".to_owned())
	);
	assert_eq!(
		trace,
		vec![
			"signalled the group while its leader was running".to_owned(),
			"reaped the command".to_owned(),
		]
	);
	assert!(
		started.elapsed() < Duration::from_millis(200) + CLEANUP_ALLOWANCE,
		"{:?}",
		started.elapsed()
	);
}

#[test]
fn a_command_that_cannot_be_observed_is_never_signalled() {
	// The observation fails as it does when the kernel has already reaped the child (ECHILD).
	// Ownership of the group's id is lost, so the group must not be signalled: the signal is
	// counted here, and the count stays zero. No process id is reused; the system's own
	// observation is merely replaced by one that fails.
	let signals = std::cell::Cell::new(0);
	let mut quick = std::process::Command::new("true");
	quick.arg("");
	let (result, trace) = run_bounded_with(
		quick,
		Instant::now() + Duration::from_secs(5),
		&mut ChildSystem {
			observe: &mut |_| Err(std::io::Error::from_raw_os_error(libc::ECHILD)),
			signal_group: &mut |_| {
				signals.set(signals.get() + 1);
				Ok(())
			},
		},
	);
	assert_eq!(
		signals.get(),
		0,
		"a group that is not proven ours was signalled"
	);
	let why = result.expect_err("an unobservable command is an error");
	assert!(
		why.contains("could not be observed") && why.contains("nothing was signalled"),
		"{why}"
	);
	assert_eq!(trace.len(), 1, "{trace:?}");
	assert!(
		trace[0].starts_with("lost sight of the command"),
		"{trace:?}"
	);
	assert!(trace[0].ends_with("was not signalled"), "{trace:?}");
	// The same when the observation fails after the bound has passed while the command runs.
	let signals = std::cell::Cell::new(0);
	let mut calls = 0;
	let mut slow = std::process::Command::new("sleep");
	slow.arg("0.3");
	let (result, trace) = run_bounded_with(
		slow,
		Instant::now() + Duration::from_millis(50),
		&mut ChildSystem {
			observe: &mut |_| {
				calls += 1;
				if calls < 3 {
					Ok(false)
				} else {
					Err(std::io::Error::from_raw_os_error(libc::EINVAL))
				}
			},
			signal_group: &mut |_| {
				signals.set(signals.get() + 1);
				Ok(())
			},
		},
	);
	assert_eq!(signals.get(), 0);
	assert!(result.is_err());
	assert!(
		trace[0].starts_with("lost sight of the command"),
		"{trace:?}"
	);
}

#[test]
fn an_interrupted_observation_is_made_again_and_a_failed_signal_is_reported() {
	// Interrupted twice, then the system's own answer: the command is observed, its group
	// signalled once and the command reaped, as on the ordinary path.
	let signals = std::cell::Cell::new(0);
	let mut interruptions = 2;
	let mut quick = std::process::Command::new("printf");
	quick.arg("done");
	let (result, trace) = run_bounded_with(
		quick,
		Instant::now() + Duration::from_secs(5),
		&mut ChildSystem {
			observe: &mut |pid| {
				if interruptions > 0 {
					interruptions -= 1;
					return Err(std::io::Error::from_raw_os_error(libc::EINTR));
				}
				// The system's own observation, as the live runner makes it.
				// SAFETY: as in `exited_unreaped`.
				unsafe {
					let mut info: libc::siginfo_t = std::mem::zeroed();
					if libc::waitid(
						libc::P_PID,
						pid as libc::id_t,
						&mut info,
						libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
					) != 0
					{
						return Err(std::io::Error::last_os_error());
					}
					Ok(info.si_pid() != 0)
				}
			},
			signal_group: &mut |_| {
				signals.set(signals.get() + 1);
				Ok(())
			},
		},
	);
	assert_eq!(
		result.map(|(status, out)| (status.success(), out)),
		Ok((true, "done".to_owned()))
	);
	assert_eq!(signals.get(), 1);
	assert_eq!(trace.len(), 3, "{trace:?}");
	// A signal that fails is said, in the trace and in the result, and is not taken for done.
	let mut soon = std::process::Command::new("sleep");
	soon.arg("0.3");
	let (result, trace) = run_bounded_with(
		soon,
		Instant::now() + Duration::from_millis(50),
		&mut ChildSystem {
			observe: &mut |_| Ok(false),
			signal_group: &mut |_| Err(std::io::Error::from_raw_os_error(libc::EPERM)),
		},
	);
	let why = result.expect_err("a failed signal is an error");
	assert!(
		why.contains("could not be signalled") && why.contains("outlived its bound"),
		"{why}"
	);
	assert!(
		trace[0].starts_with("signalling the group while its leader was running failed"),
		"{trace:?}"
	);
	// The command, unsignalled, ended by itself inside the allowance and was reaped.
	assert_eq!(trace.last().map(String::as_str), Some("reaped the command"));
}

#[test]
fn a_process_that_does_not_keep_its_children_is_refused() {
	// This process keeps its exited children, as a test process does.
	assert_eq!(children_are_waitable(), Ok(()));
	assert_eq!(waitable(libc::SIG_DFL, 0), Ok(()));
	assert_eq!(
		waitable(0x1000, libc::SA_RESTART),
		Ok(()),
		"a handler of its own"
	);
	// Ignoring SIGCHLD, or SA_NOCLDWAIT with any handler: the kernel reaps, nothing is started.
	assert!(
		waitable(libc::SIG_IGN, 0)
			.unwrap_err()
			.contains("ignores SIGCHLD")
	);
	assert!(
		waitable(libc::SIG_DFL, libc::SA_NOCLDWAIT)
			.unwrap_err()
			.contains("SA_NOCLDWAIT")
	);
	assert!(waitable(0x1000, libc::SA_NOCLDWAIT | libc::SA_RESTART).is_err());
}

#[test]
fn every_counter_counts_when_two_readings_are_compared() {
	let baseline = Counters {
		max: 0,
		oom: 61,
		oom_kill: 1,
		oom_group_kill: 0,
	};
	assert_eq!(
		counters_that_changed(baseline, baseline),
		Vec::<&str>::new()
	);
	assert_eq!(further_kills(baseline, baseline), None);
	for (name, later) in [
		(
			"oom",
			Counters {
				oom: 62,
				..baseline
			},
		),
		(
			"oom_kill",
			Counters {
				oom_kill: 2,
				..baseline
			},
		),
		(
			"oom_group_kill",
			Counters {
				oom_group_kill: 1,
				..baseline
			},
		),
	] {
		assert_eq!(counters_that_changed(baseline, later), vec![name]);
		assert!(
			further_kills(baseline, later)
				.unwrap()
				.contains(&format!("({name})"))
		);
	}
	// `max` is not an out-of-memory event of the group and is not compared.
	assert_eq!(
		further_kills(baseline, Counters { max: 9, ..baseline }),
		None
	);
}

/// Explicit, never in the default lane: the host's own kernel journal gives a cursor and its
/// records can be read. Run before a live fault, which needs exactly this.
#[test]
#[ignore = "reads the host's kernel journal; run explicitly before a live fault"]
fn the_kernel_journal_gives_a_cursor_and_nothing_names_this_fixture_after_it() {
	// Read-only: a cursor now, and the records after it. Nothing here is killed, so no record
	// can name this fixture's pid and group.
	let by = Instant::now() + Duration::from_secs(30);
	let cursor =
		kernel_cursor_now(by).expect("the kernel journal must be readable for attribution");
	let lines = kernel_lines_after(&cursor, by).expect("the kernel journal's records");
	assert!(!kernel_names_the_kill(&lines, PID, LEAF));
}
