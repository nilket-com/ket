//! An arm's cgroup lifecycle against a directory that imitates the kernel's side: limits that
//! read back, a process that enters before it executes, the kill switch on a timeout and on
//! leftovers, enumerations that fail, and the group's removal.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use nilket_experiment::cgroup::{
	ArmGroup, ArmProcess, ArmProcessRecord, CgroupFs, Delegated, DelegationCheck, Limits,
	RoleStart, check_delegation, finish_in_group, run_in_arm, start_in_group,
};
use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::testdir::TestDir;
use serde_json::json;

const RUNNER: &str = env!("CARGO_BIN_EXE_nilket-experiment");
mod support;
use support::{FakeKernel, Faults};

const ALL: &str = "cpuset cpu io memory pids";

fn limits() -> Limits {
	Limits {
		memory_max: 805_306_368,
		memory_swap_max: 0,
		cpuset_cpus: "16".to_owned(),
	}
}

struct Fixture {
	dir: TestDir,
	tree: Delegated<FakeKernel>,
}

fn fixture(name: &str, faults: Faults) -> Fixture {
	let dir = TestDir::new(name);
	let root = FakeKernel::tree(dir.path(), ALL);
	let tree = Delegated::open(FakeKernel { faults }, &root).unwrap();
	Fixture { dir, tree }
}

fn shell(script: &str) -> Vec<OsString> {
	["/bin/sh", "-c", script].map(OsString::from).into()
}

fn run(
	fixture: &Fixture,
	group: &ArmGroup<'_, FakeKernel>,
	program: &[OsString],
	wall_cap_ms: u64,
) -> Result<ArmProcessRecord, String> {
	run_in_arm(
		group,
		&ArmProcess {
			runner: Path::new(RUNNER),
			program,
			dir: fixture.dir.path(),
			wall_cap: Duration::from_millis(wall_cap_ms),
			kill_wait: Duration::from_secs(5),
		},
	)
}

fn arm_err(fixture: &Fixture) -> String {
	std::fs::read_to_string(fixture.dir.path().join("arm.err")).unwrap()
}

#[test]
fn a_subtree_without_a_needed_controller_is_refused() {
	let dir = TestDir::new("controllers");
	let root = FakeKernel::tree(dir.path(), "cpu memory pids");
	let error = Delegated::open(
		FakeKernel {
			faults: Faults::default(),
		},
		&root,
	)
	.err()
	.unwrap();
	assert!(
		error.contains("is not delegated the controllers [\"cpuset\", \"io\"]"),
		"{error}"
	);
}

#[test]
fn a_group_is_created_with_limits_that_read_back() {
	let fixture = fixture("limits", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let read = |file: &str| std::fs::read_to_string(group.path().join(file)).unwrap();
	assert_eq!(read("memory.max"), "805306368\n");
	assert_eq!(read("memory.swap.max"), "0\n");
	assert_eq!(read("cpuset.cpus.effective"), "16\n");
	assert_eq!(group.processes(), Ok(Vec::new()));

	// A name is used once.
	let error = fixture
		.tree
		.create_arm("arm-default", &limits())
		.err()
		.unwrap();
	assert!(error.starts_with("creating"), "{error}");
	let error = fixture
		.tree
		.create_arm("../outside", &limits())
		.err()
		.unwrap();
	assert!(error.contains("is not a group name"), "{error}");

	let path = group.path().to_owned();
	group.remove().unwrap();
	assert!(!path.exists());
}

#[test]
fn a_limit_that_does_not_take_effect_leaves_no_group() {
	let fixture = fixture(
		"ineffective",
		Faults {
			cpuset_does_not_take_effect: true,
			..Faults::default()
		},
	);
	let error = fixture
		.tree
		.create_arm("arm-default", &limits())
		.err()
		.unwrap();
	assert_eq!(
		error,
		"cpuset.cpus.effective is \"0-23\" after writing \"16\" to cpuset.cpus; the group was removed"
	);
	assert!(!fixture.dir.path().join("delegated/arm-default").exists());
}

#[test]
fn a_program_enters_the_group_before_it_runs_and_leaves_it_empty() {
	let fixture = fixture("positive", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	// The program sees itself listed in the group it was started in.
	let script = format!("cat {}; echo; exit 0", group.procs_file().display());
	let record = run(&fixture, &group, &shell(&script), 10_000).unwrap();
	assert_eq!(record.exit, "exit=0");
	assert!(record.clean(), "{record:?}");
	let entered = std::fs::read_to_string(fixture.dir.path().join("arm.entered")).unwrap();
	let listed = std::fs::read_to_string(fixture.dir.path().join("arm.out")).unwrap();
	assert_eq!(
		listed.trim(),
		entered.trim(),
		"the program was not in its group when it ran"
	);

	assert_eq!(record.accounting["memory_peak"], 530_018_304);
	assert_eq!(record.accounting["memory_max"], 805_306_368);
	assert_eq!(record.accounting["memory_swap_max"], 0);
	assert_eq!(record.accounting["memory_stat"]["file"], 266_592_256);
	assert_eq!(record.accounting["memory_events"]["oom_kill"], 0);
	assert_eq!(record.accounting["cpu_stat"]["usage_usec"], 5_759_461);
	assert_eq!(
		record.accounting["io_stat"]["259:0"]["wbytes"],
		25_399_508_992u64
	);
	assert_eq!(
		record.accounting["io_pressure"],
		json!({"some": 7, "full": 3})
	);
	assert_eq!(record.to_json()["processes_left"], 0);
	group.remove().unwrap();
}

#[test]
fn past_its_wall_cap_everything_in_the_group_is_killed() {
	let fixture = fixture("timeout", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let started = Instant::now();
	// The program and a child it started: both are in the group.
	let record = run(&fixture, &group, &shell("sleep 60 & exec sleep 60"), 300).unwrap();
	assert!(
		started.elapsed() < Duration::from_secs(10),
		"{:?}",
		started.elapsed()
	);
	assert!(record.timed_out);
	assert_eq!(record.kill, Some(Ok(())));
	assert_eq!(record.exit, "exit=signal-9");
	assert_eq!(record.left, Ok(0), "a process outlived the group's kill");
	assert!(record.entered);
	assert!(!record.clean());
	group.remove().unwrap();
}

#[test]
fn a_process_left_behind_after_the_program_exits_is_killed_too() {
	let fixture = fixture("leftover", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let script = "sleep 60 > /dev/null 2>&1 < /dev/null & exit 0";
	let record = run(&fixture, &group, &shell(script), 10_000).unwrap();
	assert_eq!(record.exit, "exit=0");
	assert!(!record.timed_out);
	assert_eq!(record.kill, Some(Ok(())), "the leftover was not killed");
	assert_eq!(record.left, Ok(0));
	assert!(
		!record.clean(),
		"a run that needed the kill switch is not clean"
	);
	group.remove().unwrap();
}

#[test]
fn a_runner_that_cannot_be_started_returns_with_the_group_still_empty() {
	let fixture = fixture("no-runner", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let error = run_in_arm(
		&group,
		&ArmProcess {
			runner: Path::new("/nonexistent/nilket-experiment"),
			program: &shell("exit 0"),
			dir: fixture.dir.path(),
			wall_cap: Duration::from_secs(10),
			kill_wait: Duration::from_secs(5),
		},
	)
	.unwrap_err();
	assert!(
		error.starts_with("starting /nonexistent/nilket-experiment"),
		"{error}"
	);
	assert_eq!(group.processes(), Ok(Vec::new()));
	group.remove().unwrap();
}

#[test]
fn a_program_that_cannot_be_executed_is_reported_and_nothing_is_left() {
	let fixture = fixture("no-program", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let program = [OsString::from("/nonexistent/node")];
	let record = run(&fixture, &group, &program, 10_000).unwrap();
	assert_eq!(record.exit, "exit=127");
	assert!(record.entered);
	assert_eq!(record.left, Ok(0));
	assert_eq!(record.executed_sha256, None);
	assert!(
		arm_err(&fixture).contains("opening /nonexistent/node"),
		"{}",
		arm_err(&fixture)
	);
	group.remove().unwrap();
}

#[test]
fn a_process_that_cannot_enter_the_group_never_runs_the_program() {
	let fixture = fixture("no-entry", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	std::fs::remove_file(group.procs_file()).unwrap();
	let ran = fixture.dir.path().join("ran");
	let record = run(
		&fixture,
		&group,
		&shell(&format!("touch {}", ran.display())),
		10_000,
	)
	.unwrap();
	assert_eq!(record.exit, "exit=125");
	assert!(!record.entered);
	assert!(!record.clean());
	assert!(!ran.exists(), "the program ran outside its group");
	assert!(
		arm_err(&fixture).contains("entering"),
		"{}",
		arm_err(&fixture)
	);
}

#[test]
fn a_process_list_that_cannot_be_read_is_unavailable_not_empty() {
	let fixture = fixture("unreadable", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	fixture
		.tree
		.fs()
		.faults
		.processes_unreadable
		.store(true, Ordering::Relaxed);
	let record = run(&fixture, &group, &shell("exit 0"), 10_000).unwrap();
	assert_eq!(record.exit, "exit=0");
	let error = record.left.clone().unwrap_err();
	assert!(error.contains("cgroup.procs"), "{error}");
	assert!(!record.clean());
	// Nothing could be shown empty, so the kill switch was used.
	assert_eq!(record.kill, Some(Ok(())));
	let left = &record.to_json()["processes_left"];
	assert!(
		left["unavailable"]
			.as_str()
			.unwrap()
			.contains("not readable"),
		"{left}"
	);
}

#[test]
fn a_refused_kill_switch_is_recorded_and_the_started_process_is_still_stopped() {
	let fixture = fixture(
		"kill-refused",
		Faults {
			kill_refused: true,
			..Faults::default()
		},
	);
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let record = run(&fixture, &group, &shell("exec sleep 60"), 300).unwrap();
	assert!(record.timed_out);
	let refusal = record.kill.clone().unwrap().unwrap_err();
	assert!(refusal.contains("cgroup.kill"), "{refusal}");
	assert_eq!(record.exit, "exit=signal-9");
	assert_eq!(record.left, Ok(0));
	let shown = record.to_json()["kill"].as_str().unwrap().to_owned();
	assert!(
		shown.starts_with("the group's kill switch failed"),
		"{shown}"
	);
}

#[test]
fn a_group_with_a_process_in_it_cannot_be_removed() {
	let fixture = fixture(
		"busy",
		Faults {
			kill_refused: true,
			..Faults::default()
		},
	);
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	// With the kill switch refused, the child the program started outlives the timeout.
	let record = run_in_arm(
		&group,
		&ArmProcess {
			runner: Path::new(RUNNER),
			program: &shell("sleep 60 & exec sleep 60"),
			dir: fixture.dir.path(),
			wall_cap: Duration::from_millis(300),
			kill_wait: Duration::from_millis(200),
		},
	)
	.unwrap();
	assert_eq!(record.left, Ok(1), "{record:?}");
	let survivor = group.processes().unwrap();
	let path = group.path().to_owned();
	let error = group.remove().unwrap_err();
	assert!(error.contains("the group is not empty"), "{error}");
	assert!(path.exists());
	for pid in survivor {
		Command::new("kill")
			.arg("-KILL")
			.arg(pid.to_string())
			.status()
			.unwrap();
	}
}

#[test]
fn an_accounting_file_that_is_missing_or_malformed_is_unavailable() {
	let fixture = fixture("accounting", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	std::fs::remove_file(group.path().join("memory.peak")).unwrap();
	std::fs::write(group.path().join("cpu.stat"), "usage_usec many\n").unwrap();
	std::fs::write(group.path().join("io.stat"), "").unwrap();
	let accounting = group.accounting();
	let unavailable = |field: &str| {
		accounting[field]["unavailable"]
			.as_str()
			.unwrap()
			.to_owned()
	};
	assert!(
		unavailable("memory_peak").starts_with("memory.peak: "),
		"{accounting}"
	);
	assert_eq!(unavailable("cpu_stat"), "cpu.stat is malformed");
	// A group that has done no I/O has an empty reading, which is not a failure.
	assert_eq!(accounting["io_stat"], json!({}));
	assert_eq!(accounting["memory_current"], 69_996_544);
}

/// A process that is slow to reach the group must not run the program after the cap. The
/// runner here takes 350 ms before it becomes the real one; the cap is 25 ms. Killing only the
/// (still empty) group would let it enter later and run the program.
#[test]
fn a_process_that_would_enter_after_the_cap_never_runs_the_program() {
	use std::os::unix::fs::PermissionsExt;
	let fixture = fixture("late-entry", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let slow = fixture.dir.path().join("slow-runner");
	std::fs::write(
		&slow,
		format!("#!/bin/sh\nsleep 0.35\nexec {RUNNER} \"$@\"\n"),
	)
	.unwrap();
	std::fs::set_permissions(&slow, std::fs::Permissions::from_mode(0o755)).unwrap();
	let ran = fixture.dir.path().join("ran");
	let program = shell(&format!("touch {}; sleep 0.25", ran.display()));

	let started = Instant::now();
	let record = loop {
		let attempt = run_in_arm(
			&group,
			&ArmProcess {
				runner: &slow,
				program: &program,
				dir: fixture.dir.path(),
				wall_cap: Duration::from_millis(25),
				kill_wait: Duration::from_secs(2),
			},
		);
		match attempt {
			// A script written a moment ago can still be busy when another thread forks.
			Err(error) if error.contains("Text file busy") => continue,
			other => break other.unwrap(),
		}
	};
	let waited = started.elapsed();
	assert!(record.timed_out);
	assert!(!record.entered);
	assert_eq!(record.exit, "exit=signal-9");
	assert_eq!(record.kill, Some(Ok(())));
	assert_eq!(record.left, Ok(0));
	assert_eq!(record.wait_error, None);
	assert!(!record.clean());

	// Well past the time the slow process would have entered and run the program. This is
	// what the test is for, and it is checked whatever the wait above took.
	std::thread::sleep(Duration::from_millis(800));
	assert!(!ran.exists(), "the program ran after the cap");
	assert_eq!(group.processes(), Ok(Vec::new()));
	group.remove().unwrap();
	// Separately: the wait itself ended with the cap and not with the slow process's own
	// start. On a machine that is busy enough this bound has been missed (312 ms, once, at a
	// load of about sixty on twenty-four CPUs) while the program still never ran.
	assert!(
		waited < Duration::from_millis(300),
		"the wait was not bounded by the cap: {waited:?} (the program did not run)"
	);
}

/// A delegated scope with this test process in it, as a host hands one over.
fn scope_with_this_process(dir: &Path) -> PathBuf {
	let scope = FakeKernel::tree(dir, ALL);
	std::fs::write(
		scope.join("cgroup.procs"),
		format!("{}\n", std::process::id()),
	)
	.unwrap();
	scope
}

fn delegation_check<'a>(dir: &'a Path, program: &'a [OsString]) -> DelegationCheck<'a> {
	DelegationCheck {
		limits: limits(),
		runner: Path::new(RUNNER),
		program,
		dir,
		wall_cap: Duration::from_secs(10),
	}
}

#[test]
fn a_delegated_scope_is_taken_over_checked_once_and_left_empty() {
	let dir = TestDir::new("check");
	let scope = scope_with_this_process(dir.path());
	let program = shell("exit 0");
	let report = check_delegation(
		FakeKernel {
			faults: Faults::default(),
		},
		&scope,
		std::process::id(),
		&delegation_check(dir.path(), &program),
	);
	assert_eq!(report["ok"], true, "{report}");
	assert_eq!(report["adopted"]["controllers"], "cpuset cpu io memory");
	assert_eq!(report["group"]["cpuset_cpus_effective"], "16");
	assert_eq!(report["group"]["memory_max"], "805306368");
	assert_eq!(report["group"]["memory_swap_max"], "0");
	assert_eq!(report["process"]["exit"], "exit=0");
	assert_eq!(report["process"]["processes_left"], 0);
	assert_eq!(report["group_removed"], true);
	assert_eq!(report["subtree_removed"], true);

	// The control process sits in its own leaf, outside the arms' subtree, which is gone.
	let runner_leaf = std::fs::read_to_string(scope.join("runner/cgroup.procs")).unwrap();
	assert_eq!(runner_leaf.trim(), std::process::id().to_string());
	assert_eq!(
		std::fs::read_to_string(scope.join("cgroup.procs"))
			.unwrap()
			.trim(),
		""
	);
	assert!(!scope.join("arms").exists());
}

#[test]
fn a_scope_that_still_holds_another_process_is_not_taken_over() {
	let dir = TestDir::new("check-busy");
	let scope = scope_with_this_process(dir.path());
	// Another live process in the scope, in its own process group.
	let mut other = {
		use std::os::unix::process::CommandExt;
		Command::new("sleep")
			.arg("60")
			.process_group(0)
			.spawn()
			.unwrap()
	};
	std::fs::write(
		scope.join("cgroup.procs"),
		format!("{}\n{}\n", std::process::id(), other.id()),
	)
	.unwrap();
	let program = shell("exit 0");
	let report = check_delegation(
		FakeKernel {
			faults: Faults::default(),
		},
		&scope,
		std::process::id(),
		&delegation_check(dir.path(), &program),
	);
	other.kill().unwrap();
	other.wait().unwrap();
	assert_eq!(report["ok"], false, "{report}");
	let failed = report["adopted"]["failed"].as_str().unwrap();
	let expected = format!(
		"still holds processes after this one left it: {}",
		other.id()
	);
	assert!(failed.contains(&expected), "{failed}");
	assert!(
		report.get("process").is_none(),
		"a process was run in a scope that was not adopted"
	);
}

#[test]
fn a_check_whose_process_does_not_exit_cleanly_is_not_ok() {
	let dir = TestDir::new("check-exit");
	let scope = scope_with_this_process(dir.path());
	let program = shell("exit 3");
	let report = check_delegation(
		FakeKernel {
			faults: Faults::default(),
		},
		&scope,
		std::process::id(),
		&delegation_check(dir.path(), &program),
	);
	assert_eq!(report["ok"], false, "{report}");
	assert_eq!(report["process"]["exit"], "exit=3");
	assert_eq!(report["group_removed"], true);
	assert_eq!(report["subtree_removed"], true);
}

/// The check with a payload that changes the group's own accounting files while it runs.
fn check_with_payload(name: &str, payload: &str) -> serde_json::Value {
	let dir = TestDir::new(name);
	let scope = scope_with_this_process(dir.path());
	let group = scope.join("arms/check");
	let program = shell(&payload.replace("GROUP", &group.display().to_string()));
	check_delegation(
		FakeKernel {
			faults: Faults::default(),
		},
		&scope,
		std::process::id(),
		&delegation_check(dir.path(), &program),
	)
}

#[test]
fn accounting_that_cannot_be_read_fails_the_check_though_the_process_was_clean() {
	let report = check_with_payload("check-no-io", "rm GROUP/io.stat; exit 0");
	assert_eq!(report["ok"], false, "{report}");
	assert_eq!(report["accounting_unavailable"], json!(["io_stat"]));
	// The process itself ran and was cleaned up; the two facts are reported apart.
	assert_eq!(report["process"]["exit"], "exit=0");
	assert_eq!(report["process"]["processes_left"], 0);
	assert_eq!(report["group_removed"], true);
	assert_eq!(report["subtree_removed"], true);

	let report = check_with_payload("check-bad-cpu", "echo 'usage_usec many' > GROUP/cpu.stat");
	assert_eq!(report["ok"], false, "{report}");
	assert_eq!(report["accounting_unavailable"], json!(["cpu_stat"]));
}

#[test]
fn an_empty_io_stat_that_was_read_is_valid_accounting() {
	let report = check_with_payload("check-empty-io", ": > GROUP/io.stat");
	assert_eq!(report["ok"], true, "{report}");
	assert_eq!(report["accounting_unavailable"], json!([]));
	assert_eq!(report["process"]["accounting"]["io_stat"], json!({}));
}

#[test]
fn a_setting_that_cannot_be_read_back_fails_the_check() {
	// The effective cpuset disappears between the group's creation and the report.
	struct LosesSetting(FakeKernel, std::cell::Cell<u32>);
	impl CgroupFs for LosesSetting {
		fn make_dir(&self, path: &Path) -> io::Result<()> {
			self.0.make_dir(path)
		}
		fn remove_dir(&self, path: &Path) -> io::Result<()> {
			self.0.remove_dir(path)
		}
		fn read(&self, path: &Path) -> io::Result<String> {
			if path.ends_with("check/cpuset.cpus.effective") {
				self.1.set(self.1.get() + 1);
				if self.1.get() > 1 {
					return Err(io::Error::new(
						io::ErrorKind::PermissionDenied,
						"not readable",
					));
				}
			}
			self.0.read(path)
		}
		fn write(&self, path: &Path, text: &str) -> io::Result<()> {
			self.0.write(path, text)
		}
	}
	let dir = TestDir::new("check-setting");
	let scope = scope_with_this_process(dir.path());
	let program = shell("exit 0");
	let report = check_delegation(
		LosesSetting(
			FakeKernel {
				faults: Faults::default(),
			},
			std::cell::Cell::new(0),
		),
		&scope,
		std::process::id(),
		&delegation_check(dir.path(), &program),
	);
	assert_eq!(report["ok"], false, "{report}");
	let failed = report["group"]["failed"].as_str().unwrap();
	assert!(failed.contains("cpuset.cpus.effective"), "{failed}");
	assert_eq!(report["process"]["exit"], "exit=0");
	assert_eq!(report["subtree_removed"], true);
}

/// A started program records the digest of the file it then executes, taken through the
/// descriptor it is executed through. A file that is not its pin is not executed, and a pinned
/// program cannot be a bare command name the system would look up.
#[test]
fn a_program_records_the_file_it_executes_and_one_that_is_not_its_pin_never_runs() {
	let fixture = fixture("executed", Faults::default());
	let group = fixture.tree.create_arm("arm-default", &limits()).unwrap();
	let dir = fixture.dir.path();
	let sh = Sha256Hex::of_file(Path::new("/bin/sh")).unwrap();
	let ran = dir.join("ran");
	let program = shell(&format!("echo ran > {}", ran.display()));
	let run = |name: &str, program: &[OsString], pinned: Option<&str>| {
		let started = start_in_group(
			&group,
			Path::new(RUNNER),
			&RoleStart {
				program,
				dir,
				name,
				pinned,
				env: &[],
				log: None,
			},
		)
		.unwrap();
		finish_in_group(
			&group,
			started,
			Instant::now() + Duration::from_secs(10),
			Duration::from_secs(5),
		)
	};
	let said = |name: &str| std::fs::read_to_string(dir.join(format!("{name}.err"))).unwrap();

	let pinned = run("pinned", &program, Some(sh.as_str()));
	assert_eq!(
		(pinned.exit.as_str(), pinned.executed_sha256.as_deref()),
		("exit=0", Some(sh.as_str())),
		"{}",
		said("pinned")
	);
	assert!(pinned.clean() && ran.exists());
	// Without a pin the file is executed and still recorded.
	let unpinned = run("unpinned", &program, None);
	assert_eq!(unpinned.executed_sha256.as_deref(), Some(sh.as_str()));

	std::fs::remove_file(&ran).unwrap();
	let another = "0".repeat(64);
	let refused = run("refused", &program, Some(&another));
	assert_eq!(
		(refused.exit.as_str(), refused.executed_sha256.as_deref()),
		("exit=127", None)
	);
	assert!(refused.entered && !ran.exists());
	assert!(
		said("refused").contains("is not the pinned file"),
		"{}",
		said("refused")
	);

	let by_name: Vec<OsString> = ["sh", "-c", "exit 0"].map(OsString::from).into();
	let named = run("named", &by_name, Some(sh.as_str()));
	assert_eq!(
		(named.exit.as_str(), named.executed_sha256.as_deref()),
		("exit=127", None)
	);
	assert!(
		said("named").contains("must be named by its path"),
		"{}",
		said("named")
	);
	// A bare name without a pin is looked up and run; nothing is said about its file.
	let looked_up = run("looked-up", &by_name, None);
	assert_eq!(
		(
			looked_up.exit.as_str(),
			looked_up.executed_sha256.as_deref()
		),
		("exit=0", None)
	);
	assert!(!ran.exists());
}
