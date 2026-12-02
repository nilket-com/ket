//! Offline controls of the run record: what is on disk after each way a run can end.

use serde_json::{Value, json};

use super::fault::Counters;
use super::outcome::*;

fn scratch(name: &str) -> std::path::PathBuf {
	let dir = std::env::temp_dir().join(format!(
		"oom-recovery-outcome-{}-{name}",
		std::process::id()
	));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).unwrap();
	dir.join("outcome.json")
}

fn on_disk(path: &std::path::Path) -> Value {
	serde_json::from_str(&std::fs::read_to_string(path).expect("the record on disk"))
		.expect("a whole record")
}

fn pass() -> Recovery {
	Recovery::Judged {
		verdict: "Pass(Passed { attempt: 0 })".into(),
		pass: true,
	}
}

fn basis(mode: Mode, recovery: Recovery) -> Basis {
	Basis {
		mode,
		stop_as_selected: true,
		recovery,
		reopened_stop: Some("exit=0".into()),
		further_events: None,
		teardown: Ok(()),
	}
}

#[test]
fn the_mode_is_parsed_before_anything_and_a_misspelt_fault_is_refused() {
	assert_eq!(Mode::parse(None), Ok(Mode::OrderlyReopen));
	assert_eq!(Mode::parse(Some("")), Ok(Mode::OrderlyReopen));
	assert_eq!(Mode::parse(Some("lowered-limit")), Ok(Mode::LoweredLimit));
	for other in ["lowered_limit", "Lowered-Limit", "1", "true", "sigkill"] {
		assert!(Mode::parse(Some(other)).is_err(), "{other}");
	}
	assert!(Mode::OrderlyReopen.stop().contains("fault-free"));
	assert!(!Mode::LoweredLimit.stop().contains("fault-free"));
	assert!(!Mode::LoweredLimit.stop().contains("SIGTERM"));
}

#[test]
fn the_record_exists_before_the_first_start_and_names_the_selected_stop() {
	let path = scratch("created");
	let _run = Run::create(&path, Mode::LoweredLimit);
	let record = on_disk(&path);
	assert_eq!(record["mode"], "LoweredLimit");
	assert!(
		record["selected_stop"]
			.as_str()
			.unwrap()
			.starts_with("lowered limit")
	);
	assert_eq!(record["last_completed_phase"], "none");
	assert_eq!(record["fault"]["state"], "not attempted");
	assert_eq!(record["recovery"]["state"], "not started");
	assert_eq!(record["overall"]["result"], "INCOMPLETE");
}

#[test]
fn a_run_that_ends_without_finishing_leaves_its_last_phase_and_no_result() {
	// The driver panics, or the scope's bound ends it: nothing more is written.
	let path = scratch("unfinished");
	let mut run = Run::create(&path, Mode::OrderlyReopen);
	run.phase("first boot Ready");
	run.phase("writes journalled and closed");
	drop(run);
	let record = on_disk(&path);
	assert_eq!(
		record["last_completed_phase"],
		"writes journalled and closed"
	);
	assert_eq!(record["overall"]["result"], "INCOMPLETE");
}

#[test]
fn a_confirmed_fault_is_on_disk_before_the_reopen_and_a_failed_reopen_is_recorded_as_one() {
	let path = scratch("failed-reopen");
	let mut run = Run::create(&path, Mode::LoweredLimit);
	run.phase("writes journalled and closed");
	// The fault is confirmed and the limits are back: persisted BEFORE anything reopens.
	run.set(
		"fault",
		json!({"state": "confirmed", "baseline_after_restore": {"oom": 1, "oom_kill": 1}}),
	);
	run.recovery(&Recovery::Pending);
	run.phase("fault confirmed and original limits verified");
	let before_reopen = on_disk(&path);
	assert_eq!(before_reopen["fault"]["state"], "confirmed");
	assert_eq!(
		before_reopen["recovery"]["state"],
		"pending: the store is being reopened"
	);
	assert_eq!(before_reopen["overall"]["result"], "INCOMPLETE");
	// The reopened daemon ends before it is Ready.
	let failed = Recovery::ReopenFailed {
		why: "the daemon ended before it was Ready".into(),
		daemon: Some("exit=86".into()),
	};
	run.recovery(&failed);
	let after = on_disk(&path);
	assert_eq!(
		after["fault"]["state"], "confirmed",
		"the fault's record is untouched"
	);
	assert_eq!(after["recovery"]["state"], "failed reopen");
	assert_eq!(after["recovery"]["daemon_status"], "exit=86");
	assert_eq!(
		after["last_completed_phase"],
		"fault confirmed and original limits verified"
	);
	assert_eq!(
		after["overall"]["result"], "INCOMPLETE",
		"no result before teardown"
	);
	// Finalized after teardown: the store did not come back.
	assert_eq!(run.finalize(&basis(Mode::LoweredLimit, failed)), "FAIL");
	let last = on_disk(&path);
	assert_eq!(last["overall"]["result"], "FAIL");
	assert!(
		last["overall"]["why"]
			.to_string()
			.contains("the store did not come back")
	);
	assert_eq!(last["fault"]["state"], "confirmed");
	// A Ready timeout is the same kind of ending, with no daemon status.
	let (result, why) = overall(&basis(
		Mode::LoweredLimit,
		Recovery::ReopenFailed {
			why: "not Ready within the bound".into(),
			daemon: None,
		},
	));
	assert_eq!(result, "FAIL");
	assert!(why[0].contains("not Ready within the bound"));
}

#[test]
fn a_read_error_after_ready_is_an_inconclusive_observation_not_a_failed_reopen() {
	let path = scratch("inconclusive");
	let mut run = Run::create(&path, Mode::LoweredLimit);
	run.set("fault", json!({"state": "confirmed"}));
	let inconclusive = Recovery::Inconclusive {
		why: "the governed read: no answer within its bound".into(),
	};
	assert_eq!(
		run.finalize(&basis(Mode::LoweredLimit, inconclusive)),
		"INCONCLUSIVE"
	);
	let record = on_disk(&path);
	assert_eq!(record["recovery"]["state"], "inconclusive observation");
	assert_eq!(record["overall"]["result"], "INCONCLUSIVE");
	// The oracle's own "not judgeable" is inconclusive too; its failure is a failure.
	let not_judgeable = Recovery::Judged {
		verdict: "NotJudgeable([\"no stable bracket within the bound\"])".into(),
		pass: false,
	};
	assert_eq!(
		overall(&basis(Mode::LoweredLimit, not_judgeable)).0,
		"INCONCLUSIVE"
	);
	let failed = Recovery::Judged {
		verdict: "Fail([\"governed row 200 (offer 4): acknowledged and missing\"])".into(),
		pass: false,
	};
	assert_eq!(overall(&basis(Mode::LoweredLimit, failed)).0, "FAIL");
}

#[test]
fn a_second_out_of_memory_event_never_coexists_with_a_successful_result() {
	let path = scratch("second-oom");
	let mut run = Run::create(&path, Mode::LoweredLimit);
	run.set("fault", json!({"state": "confirmed"}));
	run.recovery(&pass());
	let mut contaminated = basis(Mode::LoweredLimit, pass());
	contaminated.further_events = Some(
		"the leaf counted further out-of-memory events during recovery: oom 1 -> 2, oom_kill 1 -> 2".into(),
	);
	assert_eq!(run.finalize(&contaminated), "INCONCLUSIVE");
	let record = on_disk(&path);
	// Both facts are on disk, and the result is not a pass.
	assert_eq!(record["recovery"]["pass"], true);
	assert!(
		record["further_out_of_memory_events"]
			.as_str()
			.unwrap()
			.contains("further out-of-memory events")
	);
	assert_eq!(record["overall"]["result"], "INCONCLUSIVE");
	assert!(
		record["overall"]["why"]
			.to_string()
			.contains("further out-of-memory events")
	);
}

#[test]
fn a_success_needs_the_stop_as_selected_and_a_complete_teardown() {
	// Everything good: the only way to a pass.
	let path = scratch("pass");
	let mut run = Run::create(&path, Mode::OrderlyReopen);
	assert_eq!(run.finalize(&basis(Mode::OrderlyReopen, pass())), "PASS");
	let record = on_disk(&path);
	assert_eq!(record["overall"]["result"], "PASS");
	assert_eq!(record["overall"]["why"], json!([]));
	assert_eq!(record["teardown"], "complete");
	// A clean verdict with an incomplete teardown, or with a stop that was not the one
	// selected, is not a success.
	let mut unclean = basis(Mode::OrderlyReopen, pass());
	unclean.teardown = Err(vec![
		"the leaf was not removed: Device or resource busy".into(),
	]);
	let (result, why) = overall(&unclean);
	assert_eq!(result, "INCONCLUSIVE");
	assert!(why[0].contains("teardown did not complete"));
	let mut other_stop = basis(Mode::LoweredLimit, pass());
	other_stop.stop_as_selected = false;
	assert_eq!(overall(&other_stop).0, "INCONCLUSIVE");
	// Recovery never started or left pending: never a result of the store.
	assert_eq!(
		overall(&basis(Mode::LoweredLimit, Recovery::NotStarted)).0,
		"INCONCLUSIVE"
	);
	assert_eq!(
		overall(&basis(Mode::LoweredLimit, Recovery::Pending)).0,
		"INCONCLUSIVE"
	);
}

// ---- the driver's own orderly stop, and the counters read after it ----

#[test]
fn a_reopened_daemon_that_had_already_ended_withholds_the_pass_on_disk() {
	// Everything else is good: the oracle passed, nothing further was counted, teardown has no
	// problem. But the driver made no orderly stop, because the child was already gone.
	let path = scratch("already-ended");
	let mut run = Run::create(&path, Mode::LoweredLimit);
	let mut gone = basis(Mode::LoweredLimit, pass());
	gone.reopened_stop = None;
	assert_eq!(run.finalize(&gone), "INCONCLUSIVE");
	let record = on_disk(&path);
	assert_eq!(record["overall"]["result"], "INCONCLUSIVE");
	assert_eq!(record["reopened_daemon_orderly_stop"], Value::Null);
	assert!(
		record["overall"]["why"]
			.to_string()
			.contains("no orderly stop of a reopened daemon")
	);
	assert_eq!(
		record["recovery"]["pass"], true,
		"the oracle's verdict stays on record"
	);
	// Stopped by the driver, but not with exit 0.
	let mut unclean = basis(Mode::LoweredLimit, pass());
	unclean.reopened_stop = Some("exit=signal-9".into());
	let (result, why) = overall(&unclean);
	assert_eq!(result, "INCONCLUSIVE");
	assert!(why[0].contains("exit=signal-9"));
}

#[test]
fn a_counter_that_rose_after_the_baseline_withholds_the_pass_on_disk() {
	// The reading is the one taken after the last stop and before the leaf is removed.
	let path = scratch("later-increase");
	let mut run = Run::create(&path, Mode::LoweredLimit);
	let mut later = basis(Mode::LoweredLimit, pass());
	later.further_events = Some(
		"the leaf counted further out-of-memory events during recovery: oom_kill 1 at the baseline, 2 later".into(),
	);
	assert_eq!(run.finalize(&later), "INCONCLUSIVE");
	let record = on_disk(&path);
	assert_eq!(record["overall"]["result"], "INCONCLUSIVE");
	assert!(
		record["further_out_of_memory_events"]
			.as_str()
			.unwrap()
			.contains("2 later")
	);
	assert_eq!(record["reopened_daemon_orderly_stop"], "exit=0");
}

// ---- the acceptance rule over the records on disk: the live fault run, and two negatives ----

const FAULT_OUTCOME: &str = include_str!("fixtures/fault-1/outcome.json");
const FAULT_END: &str = include_str!("fixtures/fault-1/end.json");

fn fault_records() -> (Value, Value) {
	(
		serde_json::from_str(FAULT_OUTCOME).expect("the fault run's outcome"),
		serde_json::from_str(FAULT_END).expect("the fault run's end record"),
	)
}

#[test]
fn the_unmodified_fault_run_record_is_accepted() {
	let (outcome, end) = fault_records();
	assert_eq!(accepted(&outcome, &end), Ok(()));
	// What the acceptance rests on, as that run recorded it.
	assert_eq!(
		end["steps"][0],
		"the reopened daemon stopped in order: exit=0"
	);
	assert_eq!(
		end["leaf_before_removal"]["memory.events.local"]["oom_kill"],
		1
	);
	assert_eq!(outcome["final_local_counters"]["baseline"]["oom_kill"], 1);
}

#[test]
fn the_same_record_without_the_orderly_stop_is_withheld() {
	// As an already-exited child leaves it: the stop step is absent, nothing else differs, and
	// the recorded result still says PASS.
	let (outcome, mut end) = fault_records();
	let steps = end["steps"].as_array_mut().unwrap();
	steps.retain(|step| step != "the reopened daemon stopped in order: exit=0");
	assert_eq!(outcome["overall"]["result"], "PASS");
	let withheld = accepted(&outcome, &end).expect_err("withheld");
	assert_eq!(withheld.len(), 1, "{withheld:?}");
	assert!(withheld[0].contains("no explicit orderly stop of the reopened daemon"));
}

#[test]
fn the_same_record_with_a_later_counter_increase_is_withheld() {
	// One more kill counted in the leaf by the time it is removed.
	for counter in ["oom", "oom_kill", "oom_group_kill"] {
		let (outcome, mut end) = fault_records();
		let was = end["leaf_before_removal"]["memory.events.local"][counter]
			.as_u64()
			.unwrap();
		end["leaf_before_removal"]["memory.events.local"][counter] = json!(was + 1);
		let withheld = accepted(&outcome, &end).expect_err("withheld");
		assert_eq!(withheld.len(), 1, "{withheld:?}");
		assert!(
			withheld[0].contains(&format!("the leaf's {counter} before its removal")),
			"{withheld:?}"
		);
	}
	// A leaf that was not empty, a leaf that was not removed, a teardown problem, a result that
	// is not PASS: each withheld by itself.
	let (outcome, mut end) = fault_records();
	end["leaf_before_removal"]["processes"] = json!([4242]);
	assert!(accepted(&outcome, &end).unwrap_err()[0].contains("not empty"));
	let (outcome, mut end) = fault_records();
	end["steps"]
		.as_array_mut()
		.unwrap()
		.retain(|step| step != "the leaf was removed");
	assert!(accepted(&outcome, &end).unwrap_err()[0].contains("leaf's removal"));
	let (outcome, mut end) = fault_records();
	end["problems"] = json!(["the leaf was not removed: Device or resource busy"]);
	assert!(accepted(&outcome, &end).unwrap_err()[0].contains("teardown problems"));
	let (mut outcome, end) = fault_records();
	outcome["overall"]["result"] = json!("INCONCLUSIVE");
	assert!(accepted(&outcome, &end).unwrap_err()[0].contains("the recorded result is"));
}

// ---- the live decision path: counter readings -> further events -> the result on disk ----

/// The baseline of the live fault run: 61 out-of-memory events, one kill, no group kill.
const BASELINE: Counters = Counters {
	max: 0,
	oom: 61,
	oom_kill: 1,
	oom_group_kill: 0,
};

/// What the driver does with two readings at the end of a judged, otherwise good run, and
/// what is then on disk.
fn decided(
	name: &str,
	baseline: Option<Counters>,
	before_removal: Option<Counters>,
) -> (String, Value) {
	let path = scratch(name);
	let mut run = Run::create(&path, Mode::LoweredLimit);
	let mut basis = basis(Mode::LoweredLimit, pass());
	basis.further_events = further_events(baseline, before_removal, true);
	let result = run.finalize(&basis).to_owned();
	(result, on_disk(&path))
}

#[test]
fn unchanged_counters_leave_the_pass_and_each_counter_alone_withholds_it() {
	let (result, record) = decided("counters-same", Some(BASELINE), Some(BASELINE));
	assert_eq!(result, "PASS");
	assert_eq!(record["further_out_of_memory_events"], Value::Null);
	for (name, later) in [
		(
			"oom",
			Counters {
				oom: 62,
				..BASELINE
			},
		),
		(
			"oom_kill",
			Counters {
				oom_kill: 2,
				..BASELINE
			},
		),
		// Only the group-kill counter moves: (61, 1, 1) against (61, 1, 0).
		(
			"oom_group_kill",
			Counters {
				oom_group_kill: 1,
				..BASELINE
			},
		),
	] {
		let (result, record) = decided(&format!("counters-{name}"), Some(BASELINE), Some(later));
		assert_eq!(result, "INCONCLUSIVE", "{name}");
		assert_eq!(record["overall"]["result"], "INCONCLUSIVE", "{name}");
		assert!(
			record["further_out_of_memory_events"]
				.as_str()
				.unwrap()
				.contains(&format!("({name})")),
			"{name}: {record}"
		);
		assert_eq!(
			record["recovery"]["pass"], true,
			"{name}: the oracle's verdict stays on record"
		);
	}
}

#[test]
fn a_missing_reading_in_a_judged_run_withholds_the_pass() {
	for (name, baseline, last) in [
		("no-baseline", None, Some(BASELINE)),
		("no-last", Some(BASELINE), None),
		("neither", None, None),
	] {
		let (result, record) = decided(name, baseline, last);
		assert_eq!(result, "INCONCLUSIVE", "{name}");
		assert!(
			record["further_out_of_memory_events"]
				.as_str()
				.unwrap()
				.contains("could not be compared"),
			"{name}: {record}"
		);
	}
	// A run that was never judged has no baseline by design; that is not an event.
	assert_eq!(further_events(None, Some(BASELINE), false), None);
	assert_eq!(further_events(None, None, false), None);
	// But a baseline that exists is compared whether or not the run was judged.
	assert!(
		further_events(
			Some(BASELINE),
			Some(Counters {
				oom_kill: 2,
				..BASELINE
			}),
			false
		)
		.is_some()
	);
}

#[test]
fn the_driver_and_the_record_reader_decide_alike_on_the_fault_run() {
	// The live run's own two readings, through both: accepted by both.
	let (outcome, end) = fault_records();
	assert_eq!(accepted(&outcome, &end), Ok(()));
	assert_eq!(further_events(Some(BASELINE), Some(BASELINE), true), None);
	// (61, 1, 1) before removal: withheld by both.
	let (outcome, mut end) = fault_records();
	end["leaf_before_removal"]["memory.events.local"]["oom_group_kill"] = json!(1);
	let withheld = accepted(&outcome, &end).expect_err("withheld");
	assert!(withheld[0].contains("oom_group_kill"), "{withheld:?}");
	let later = Counters {
		oom_group_kill: 1,
		..BASELINE
	};
	assert!(
		further_events(Some(BASELINE), Some(later), true)
			.unwrap()
			.contains("(oom_group_kill)")
	);
	// A reading that is not whole in the records is withheld.
	let (outcome, mut end) = fault_records();
	end["leaf_before_removal"]["memory.events.local"]
		.as_object_mut()
		.unwrap()
		.remove("oom_group_kill");
	assert!(accepted(&outcome, &end).unwrap_err()[0].contains("not whole"));
}
