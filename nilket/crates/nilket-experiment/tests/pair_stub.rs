//! One serial pair of stub arms through the command line: the positive pair, and the controls
//! that must stop it before the treatment arm.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::evidence::{read_events, unix_ns, verify_seal};
use nilket_experiment::json::read;
use nilket_experiment::profile::{Profile, StubIsolation};
use nilket_experiment::status::status;
use nilket_experiment::stub::{stub_profile, write_profile};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

const RUNNER: &str = env!("CARGO_BIN_EXE_nilket-experiment");

struct Kit {
	dir: TestDir,
	profile: Profile,
}

impl Kit {
	fn new(name: &str) -> Self {
		let dir = TestDir::new(name);
		let profile = stub_profile(&dir.path().join("kit"), Path::new(RUNNER)).unwrap();
		Self { dir, profile }
	}

	fn out(&self) -> PathBuf {
		self.dir.path().join("run")
	}

	fn command(&self) -> Command {
		let profile = self.dir.path().join("profile.json");
		write_profile(&self.profile, &profile).unwrap();
		let mut command = Command::new(RUNNER);
		command
			.arg("pair")
			.arg("--profile")
			.arg(profile)
			.arg("--out")
			.arg(self.out());
		command
	}

	/// Runs the pair and returns the launcher's exit.
	fn run(&self) -> i32 {
		let output = self.command().output().unwrap();
		output.status.code().expect("the runner exited")
	}

	fn json(&self, file: &str) -> Value {
		read(&self.out().join(file)).unwrap()
	}

	fn events(&self) -> Vec<String> {
		read_events(&self.out())
			.unwrap()
			.iter()
			.map(|event| {
				let arm = event["arm"]
					.as_str()
					.map(|arm| format!(":{arm}"))
					.unwrap_or_default();
				format!("{}{arm}", event["event"].as_str().unwrap())
			})
			.collect()
	}

	/// The receipt agrees with the exit, and the seal verifies.
	fn receipt(&self, exit: i32, stage: &str) -> Value {
		let receipt = self.json("result.json");
		assert_eq!(receipt["launcher_exit"], exit, "{receipt}");
		assert_eq!(receipt["stage"], stage, "{receipt}");
		verify_seal(&self.out()).unwrap();
		receipt
	}
}

fn extend(run: &mut Vec<String>, words: &[&str]) {
	run.extend(words.iter().map(|word| (*word).to_owned()));
}

#[test]
fn a_positive_pair_runs_both_arms_in_order_and_decides() {
	let kit = Kit::new("positive");
	assert_eq!(kit.run(), 0);
	kit.receipt(0, "decision");

	assert_eq!(kit.json("gate.json")["result"], "GO");
	assert_eq!(kit.json("gate.json"), kit.json("gate.recheck.json"));
	let decision = kit.json("decision.json");
	assert_eq!(
		decision["outcome"], "FAVOURS FURTHER EVALUATION",
		"{decision}"
	);
	assert_eq!(decision["failed_checks"], serde_json::json!([]));
	assert_eq!(decision["margin"]["d_kib"], 32000.0);
	assert_eq!(decision["margin"]["strict_rss"], "strict pass");

	// The treatment arm's admission names the gate that admitted it.
	let gate_sha256 = Sha256Hex::of_file(&kit.out().join("gate.json")).unwrap();
	assert_eq!(
		kit.json("B/admitted.json")["gate_sha256"],
		gate_sha256.as_str()
	);
	assert_eq!(kit.json("B/admitted.json")["mode"], "serial-treatment");
	assert_eq!(kit.json("A/admitted.json")["mode"], "serial-default");

	assert_eq!(
		kit.events(),
		[
			"entry",
			"pins_verified",
			"admitted:default",
			"started:default",
			"arm_exit:default",
			"arm_read:default",
			"gate",
			"admitted:treatment",
			"started:treatment",
			"arm_exit:treatment",
			"arm_read:treatment",
			"decision",
			"result",
			"sealed",
		]
	);
	let view = status(&kit.out(), unix_ns()).unwrap();
	assert_eq!(view.finished.as_ref().map(|(exit, ..)| *exit), Some(0));
	assert!(view.sealed.is_some());
}

#[test]
fn an_unverified_isolation_read_of_the_default_arm_stops_before_the_treatment_arm() {
	let mut kit = Kit::new("isolation");
	kit.profile.default.stub_isolation = Some(StubIsolation::Unverified {
		reason: "own process outside the arm and the kit: a status viewer".to_owned(),
	});
	assert_eq!(kit.run(), 6);
	let receipt = kit.receipt(6, "gate");
	assert!(
		receipt["why"]
			.as_str()
			.unwrap()
			.contains("no treatment admission"),
		"{receipt}"
	);
	assert_eq!(
		kit.json("gate.json")["failing"],
		serde_json::json!(["isolation"])
	);
	assert!(
		!kit.out().join("B").exists(),
		"the treatment arm was admitted"
	);
	assert!(!kit.out().join("decision.json").exists());
	assert!(
		!kit.events()
			.iter()
			.any(|event| event.ends_with(":treatment"))
	);
}

#[test]
fn a_treatment_binary_that_changed_during_the_default_arm_is_not_admitted() {
	let mut kit = Kit::new("provenance-changed");
	// The treatment arm gets its own copy of the node build, which the default arm changes.
	let treatment_node = kit.dir.path().join("kit/node-treatment");
	std::fs::copy(RUNNER, &treatment_node).unwrap();
	let copy = nilket_experiment::stub::pin(&treatment_node).unwrap();
	kit.profile.treatment.identity.node_binary_sha256 = copy.sha256.clone();
	kit.profile.treatment.pins.insert("node".to_owned(), copy);
	extend(
		&mut kit.profile.default.run,
		&["--append-to", treatment_node.to_str().unwrap()],
	);
	assert_eq!(kit.run(), 7);
	let receipt = kit.receipt(7, "treatment");
	assert!(
		receipt["why"].as_str().unwrap().contains("pin node"),
		"{receipt}"
	);
	assert_eq!(kit.json("gate.json")["result"], "GO");
	assert!(
		!kit.out().join("B").exists(),
		"the treatment arm was admitted"
	);
}

#[test]
fn a_default_summary_of_an_unpinned_binary_stops_at_the_gate() {
	let mut kit = Kit::new("provenance-summary");
	let other = format!("node_binary_sha256=\"{}\"", "0".repeat(64));
	extend(&mut kit.profile.default.run, &["--set", &other]);
	assert_eq!(kit.run(), 6);
	kit.receipt(6, "gate");
	assert_eq!(
		kit.json("gate.json")["failing"],
		serde_json::json!(["identity"])
	);
	assert!(
		!kit.out().join("B").exists(),
		"the treatment arm was admitted"
	);
}

#[test]
fn a_pin_that_does_not_match_at_entry_starts_nothing() {
	let mut kit = Kit::new("provenance-entry");
	let wrong = "0".repeat(64);
	kit.profile.treatment.pins.get_mut("node").unwrap().sha256 = wrong.clone();
	kit.profile.treatment.identity.node_binary_sha256 = wrong;
	assert_eq!(kit.run(), 3);
	let receipt = kit.receipt(3, "entry");
	assert!(
		receipt["why"]
			.as_str()
			.unwrap()
			.contains("nothing was started"),
		"{receipt}"
	);
	assert!(
		!kit.out().join("A").exists(),
		"the default arm was admitted"
	);
	assert_eq!(kit.events(), ["entry", "result", "sealed"]);
}

#[test]
fn a_default_arm_that_exits_nonzero_ends_the_pair_without_a_gate() {
	let mut kit = Kit::new("default-exit");
	extend(&mut kit.profile.default.run, &["--exit", "3"]);
	assert_eq!(kit.run(), 5);
	let receipt = kit.receipt(5, "default");
	assert!(
		receipt["why"].as_str().unwrap().contains("exit=3"),
		"{receipt}"
	);
	assert!(!kit.out().join("gate.json").exists());
	assert!(!kit.out().join("B").exists());
}

#[test]
fn a_default_arm_past_its_wall_cap_is_stopped_and_ends_the_pair() {
	let mut kit = Kit::new("wall-cap");
	kit.profile.default.wall_cap_secs = 1;
	extend(&mut kit.profile.default.run, &["--sleep-ms", "20000"]);
	let started = Instant::now();
	assert_eq!(kit.run(), 5);
	// Well before the arm would have ended by itself (20 s): it was stopped. How long the
	// rest of the run takes on a busy machine is not what this is about.
	assert!(
		started.elapsed() < Duration::from_secs(18),
		"{:?}",
		started.elapsed()
	);
	let receipt = kit.receipt(5, "default");
	assert!(
		receipt["why"].as_str().unwrap().contains("exit=wall-cap"),
		"{receipt}"
	);
}

#[test]
fn scratch_left_behind_by_the_default_arm_fails_cleanup() {
	let mut kit = Kit::new("scratch");
	extend(&mut kit.profile.default.run, &["--leave-scratch"]);
	assert_eq!(kit.run(), 6);
	kit.receipt(6, "gate");
	assert_eq!(
		kit.json("gate.json")["failing"],
		serde_json::json!(["cleanup"])
	);
	assert_eq!(kit.json("A/cleanup.json")["scratch"], 1);
}

/// The same leftover in the treatment arm: both arms ran, so the run completes, and the
/// decision is INCONCLUSIVE on the treatment arm's census with the question's answer kept.
#[test]
fn scratch_left_behind_by_the_treatment_arm_makes_the_decision_inconclusive() {
	let mut kit = Kit::new("scratch-treatment");
	extend(&mut kit.profile.treatment.run, &["--leave-scratch"]);
	assert_eq!(kit.run(), 0);
	kit.receipt(0, "decision");
	assert_eq!(kit.json("B/cleanup.json")["scratch"], 1);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], "INCONCLUSIVE", "{decision}");
	assert_eq!(decision["question_outcome"], "FAVOURS FURTHER EVALUATION");
	assert_eq!(decision["checks"]["treatment_cleanup"], false);
	assert!(
		decision["why"]
			.as_str()
			.unwrap()
			.starts_with("treatment cleanup: "),
		"{decision}"
	);
}

#[test]
fn an_evidence_directory_is_never_reused() {
	let kit = Kit::new("reuse");
	assert_eq!(kit.run(), 0);
	let sealed = verify_seal(&kit.out()).unwrap();
	assert_eq!(kit.run(), 2);
	assert_eq!(verify_seal(&kit.out()).unwrap(), sealed);
}

#[test]
fn a_profile_cannot_ask_for_an_arm_kind_or_a_shape_it_does_not_carry() {
	let kit = Kit::new("arm-kinds");
	let path = kit.dir.path().join("profile.json");
	write_profile(&kit.profile, &path).unwrap();
	let stub = std::fs::read_to_string(&path).unwrap();
	let with_kind = |kind: &str| {
		std::fs::write(&path, stub.replace("\"stub\"", &format!("\"{kind}\""))).unwrap();
		Profile::load(&path).unwrap_err()
	};
	// A kind the code does not have does not parse.
	let unknown = with_kind("remote");
	assert!(unknown.contains("unknown variant"), "{unknown}");
	// A host arm needs its roles and the host section; a stub profile has neither.
	let host = with_kind("host");
	assert!(host.contains("a host arm needs its roles"), "{host}");
}

fn decision_with(name: &str, treatment_words: &[&str]) -> Value {
	let mut kit = Kit::new(name);
	extend(&mut kit.profile.treatment.run, treatment_words);
	assert_eq!(kit.run(), 0);
	kit.receipt(0, "decision");
	kit.json("decision.json")
}

#[test]
fn arms_that_did_different_work_are_inconclusive_with_both_verdicts_kept() {
	let decision = decision_with("work", &["--set", "work.measured_acked_rows=300000"]);
	assert_eq!(decision["outcome"], "INCONCLUSIVE", "{decision}");
	assert_eq!(decision["failed_checks"], serde_json::json!(["work_match"]));
	assert_eq!(decision["raw_verdicts"]["default"]["verdict"], "FAIL");
	assert_eq!(decision["raw_verdicts"]["treatment"]["verdict"], "PASS");
}

#[test]
fn a_missing_treatment_input_is_inconclusive_and_named() {
	let decision = decision_with("missing", &["--set", "latency_ms.p99=null"]);
	assert_eq!(decision["outcome"], "INCONCLUSIVE", "{decision}");
	assert_eq!(
		decision["failed_checks"],
		serde_json::json!(["evidence", "cost"])
	);
	let failures = &decision["evidence_failures"];
	assert_eq!(
		*failures,
		serde_json::json!(["treatment: missing input(s): latency_ms.p99"])
	);
}

#[test]
fn a_treatment_margin_too_close_to_the_default_does_not_favour() {
	let decision = decision_with("no-effect", &["--set", "m_kib=29000"]);
	assert_eq!(decision["outcome"], "DOES NOT FAVOUR", "{decision}");
	assert_eq!(decision["why"], "no resolvable effect");
	assert_eq!(decision["margin"]["strict_rss"], "not near");
}

#[test]
fn a_treatment_that_costs_too_much_latency_does_not_favour() {
	let decision = decision_with("cost", &["--set", "latency_ms.p99=2000.0"]);
	assert_eq!(decision["outcome"], "DOES NOT FAVOUR", "{decision}");
	assert_eq!(decision["why"], "cost");
}

/// A treatment arm that exits 0 with broken evidence completes the pair, and the decision is
/// INCONCLUSIVE with the failing evidence named and both raw verdicts kept.
fn broken_treatment_evidence(name: &str, set: &str, failure: &str) {
	let decision = decision_with(name, &["--set", set]);
	assert_eq!(decision["outcome"], "INCONCLUSIVE", "{decision}");
	assert_eq!(decision["why"], "evidence");
	assert_eq!(decision["failed_checks"], serde_json::json!(["evidence"]));
	assert_eq!(decision["evidence_failures"], serde_json::json!([failure]));
	assert_eq!(decision["raw_verdicts"]["default"]["verdict"], "FAIL");
	assert_eq!(decision["raw_verdicts"]["treatment"]["verdict"], "PASS");
	assert_eq!(decision["margin"]["d_kib"], 32000.0);
}

#[test]
fn a_treatment_whose_block_seal_does_not_verify_is_inconclusive() {
	broken_treatment_evidence(
		"block-seal",
		"block_seal_verifies=false",
		"treatment: block seal does not verify",
	);
}

#[test]
fn a_treatment_without_live_readings_on_its_measured_ticks_is_inconclusive() {
	broken_treatment_evidence(
		"live-ticks",
		"evidence.e4.measured_ticks_live=0",
		"treatment: LIVE missing on a measured tick",
	);
}

#[test]
fn the_treatment_admission_records_that_it_follows_the_default_arm() {
	let kit = Kit::new("after");
	assert_eq!(kit.run(), 0);
	assert_eq!(kit.json("B/admitted.json")["after"], "stub-default");
	assert!(kit.json("A/admitted.json").get("after").is_none());
	assert_eq!(kit.json("decision.json")["checks"]["evidence"], true);
}

/// The progress view reads the copy that `mirror` keeps from the runner's echoed events: a
/// status read while the default arm runs touches only that copy.
#[test]
fn progress_is_read_from_the_mirrored_copy_while_an_arm_runs() {
	let mut kit = Kit::new("progress");
	extend(&mut kit.profile.default.run, &["--sleep-ms", "1500"]);
	kit.profile.default.expected_secs = 2;
	let copy = kit.dir.path().join("copy");

	let mut runner = kit
		.command()
		.arg("--echo-events")
		.stdout(Stdio::piped())
		.spawn()
		.unwrap();
	let mut mirror = Command::new(RUNNER)
		.arg("mirror")
		.arg(&copy)
		.stdin(runner.stdout.take().unwrap())
		.stderr(Stdio::null())
		.spawn()
		.unwrap();

	let deadline = Instant::now() + Duration::from_secs(10);
	let running = loop {
		if let Ok(view) = status(&copy, unix_ns())
			&& view.running.is_some()
		{
			break view;
		}
		assert!(
			Instant::now() < deadline,
			"the copy never showed a running arm"
		);
		std::thread::sleep(Duration::from_millis(20));
	};
	assert_eq!(running.phase, "default arm running");
	assert_eq!(running.pair, ["stub-default", "stub-treatment"]);
	let (arm, _, expected) = running.running.unwrap();
	assert_eq!((arm.as_str(), expected), ("default", Some(2.0)));
	assert!(running.finished.is_none());

	assert_eq!(runner.wait().unwrap().code(), Some(0));
	assert!(mirror.wait().unwrap().success());
	let finished = status(&copy, unix_ns()).unwrap();
	assert_eq!(finished.finished.as_ref().map(|(exit, ..)| *exit), Some(0));
	assert_eq!(
		finished.sealed.as_deref(),
		Some(verify_seal(&kit.out()).unwrap().as_str())
	);
	// The copy is the runner's own progress log, line for line.
	assert_eq!(
		read_events(&copy).unwrap(),
		read_events(&kit.out()).unwrap()
	);
}

/// A live run declared its arms in a profile: a treatment summary that does not bind to that
/// identity, or whose verdict the evaluator never emits, cannot be favourable. The raw value
/// and the reason are kept.
fn unbound_treatment(name: &str, set: &str, failure: &str) -> Value {
	let decision = decision_with(name, &["--set", set]);
	assert_eq!(decision["outcome"], "INCONCLUSIVE", "{decision}");
	assert_eq!(decision["why"], "live_binding");
	assert_eq!(
		decision["failed_checks"],
		serde_json::json!(["live_binding"])
	);
	assert_eq!(
		decision["live_binding_failures"],
		serde_json::json!([failure])
	);
	assert_eq!(decision["evidence_failures"], serde_json::json!([]));
	assert_eq!(decision["raw_verdicts"]["default"]["verdict"], "FAIL");
	decision
}

#[test]
fn a_treatment_verdict_the_evaluator_never_emits_is_not_favourable() {
	let decision = unbound_treatment(
		"verdict",
		"verdict=\"PAS\"",
		"treatment: verdict \"PAS\" is not PASS or FAIL",
	);
	assert_eq!(decision["raw_verdicts"]["treatment"]["verdict"], "PAS");
}

#[test]
fn a_treatment_summary_of_another_manifest_is_not_favourable() {
	let zeros = "0".repeat(64);
	let expected = Sha256Hex::of_bytes(b"stub manifest");
	unbound_treatment(
		"manifest",
		&format!("manifest_sha256=\"{zeros}\""),
		&format!("treatment: manifest_sha256 is \"{zeros}\", not \"{expected}\""),
	);
}

#[test]
fn a_positive_live_pair_is_decided_under_the_frozen_table_and_its_profile_binding() {
	let decision = decision_with("live-rules", &[]);
	assert_eq!(
		decision["outcome"], "FAVOURS FURTHER EVALUATION",
		"{decision}"
	);
	assert_eq!(
		decision["rules"],
		"the frozen table and the live run's profile binding"
	);
	assert_eq!(decision["checks"]["live_binding"], true);
	assert_eq!(decision["live_binding_failures"], serde_json::json!([]));
}

#[test]
fn a_run_records_the_timestamp_mode_of_its_profile() {
	let kit = Kit::new("timestamps");
	assert_eq!(kit.run(), 0);
	assert_eq!(kit.json("result.json")["timestamps"], "exact");
	let entry = &read_events(&kit.out()).unwrap()[0];
	assert_eq!(entry["timestamps"], "exact");
	assert_eq!(
		entry["runner_sha256"],
		kit.json("result.json")["runner_sha256"]
	);
}

/// A viewer that goes away mid-run: the connection's pipes close under the runner while the
/// default arm runs. The run goes on to its sealed end with the exit it would have had; the
/// copy stops early and shows its age, and the run's own log completes it afterwards.
#[test]
fn a_viewer_that_disconnects_mid_run_neither_stops_nor_changes_the_run() {
	let mut kit = Kit::new("disconnect");
	extend(&mut kit.profile.default.run, &["--sleep-ms", "1500"]);
	let copy = kit.dir.path().join("copy");

	let mut runner = kit
		.command()
		.arg("--echo-events")
		.stdout(Stdio::piped())
		.stderr(Stdio::piped())
		.spawn()
		.unwrap();
	let mut mirror = Command::new(RUNNER)
		.arg("mirror")
		.arg(&copy)
		.stdin(runner.stdout.take().unwrap())
		.stderr(Stdio::null())
		.spawn()
		.unwrap();
	let deadline = Instant::now() + Duration::from_secs(10);
	while !status(&copy, unix_ns()).is_ok_and(|view| view.running.is_some()) {
		assert!(
			Instant::now() < deadline,
			"the copy never showed a running arm"
		);
		std::thread::sleep(Duration::from_millis(20));
	}
	// The connection drops: nothing reads the runner's output or its messages any more.
	mirror.kill().unwrap();
	mirror.wait().unwrap();
	drop(runner.stderr.take());

	assert_eq!(runner.wait().unwrap().code(), Some(0));
	kit.receipt(0, "decision");
	assert_eq!(
		kit.json("decision.json")["outcome"],
		"FAVOURS FURTHER EVALUATION"
	);

	// The copy stopped where the connection did, and says how old its last event is.
	let stale = status(&copy, unix_ns() + 60_000_000_000).unwrap();
	assert_eq!(stale.phase, "default arm running");
	assert!(stale.finished.is_none() && stale.sealed.is_none());
	assert!(stale.last_event_age_secs >= 60.0, "{}", stale.render());

	// After the run, its own log completes the copy.
	let log = std::fs::File::open(kit.out().join("events.jsonl")).unwrap();
	let completed = Command::new(RUNNER)
		.arg("mirror")
		.arg(&copy)
		.stdin(log)
		.stderr(Stdio::null())
		.status()
		.unwrap();
	assert!(completed.success());
	let finished = status(&copy, unix_ns()).unwrap();
	assert_eq!(finished.finished.as_ref().map(|(exit, ..)| *exit), Some(0));
	assert_eq!(
		finished.sealed.as_deref(),
		Some(verify_seal(&kit.out()).unwrap().as_str())
	);
	assert_eq!(
		std::fs::read(copy.join("events.jsonl")).unwrap(),
		std::fs::read(kit.out().join("events.jsonl")).unwrap()
	);
}

/// The launching side's one command runs the connection, keeps the copy from what it prints,
/// and ends with the run's launcher exit. Here the connection is the runner itself and the
/// pair stops at the gate.
#[test]
fn launch_keeps_the_copy_and_ends_with_the_runs_exit() {
	let mut kit = Kit::new("launch");
	kit.profile.default.stub_isolation = Some(StubIsolation::Unverified {
		reason: "own process outside the arm and the kit: a status viewer".to_owned(),
	});
	let copy = kit.dir.path().join("copy");
	let pair = kit.command();
	let launched = Command::new(RUNNER)
		.arg("launch")
		.arg("--copy")
		.arg(&copy)
		.arg("--")
		.arg(pair.get_program())
		.args(pair.get_args())
		.arg("--echo-events")
		.output()
		.unwrap();
	assert_eq!(launched.status.code(), Some(6));
	kit.receipt(6, "gate");
	let finished = status(&copy, unix_ns()).unwrap();
	assert_eq!(finished.finished.as_ref().map(|(exit, ..)| *exit), Some(6));
	assert_eq!(
		finished.sealed.as_deref(),
		Some(verify_seal(&kit.out()).unwrap().as_str())
	);
	let said = String::from_utf8_lossy(&launched.stderr);
	assert!(said.contains("the run is sealed"), "{said}");

	// A connection that fails before the run prints anything is its own exit, and no copy
	// claims a run.
	let none = kit.dir.path().join("none");
	let failed = Command::new(RUNNER)
		.arg("launch")
		.arg("--copy")
		.arg(&none)
		.arg("--")
		.arg(RUNNER)
		.arg("pair")
		.output()
		.unwrap();
	assert_eq!(failed.status.code(), Some(2));
	let said = String::from_utf8_lossy(&failed.stderr);
	assert!(said.contains("the copy is not sealed"), "{said}");
}

/// A summary must embed the whole admission the runner issued for its arm. A treatment
/// summary that carries another pins digest, no admission, or something that is not one is
/// not this run's evidence: the comparison is withheld with the arm and the reason, and the
/// question's own answer is kept. The same change in the default arm stops at the gate.
#[test]
fn a_summary_that_does_not_embed_its_issued_admission_withholds_the_comparison() {
	let other_pins = format!("pair.admitted.pins_sha256=\"{}\"", "0".repeat(64));
	for (name, setting, reason) in [
		(
			"admission-pins",
			other_pins.as_str(),
			"admission: treatment: the summary's admission is not the one the runner issued: \
			 pins_sha256 differs",
		),
		(
			"admission-missing",
			"pair.admitted=null",
			"admission: treatment: the summary embeds no admission",
		),
		(
			"admission-malformed",
			"pair.admitted=\"admitted\"",
			"admission: treatment: the summary's admission is not an admission: \"admitted\"",
		),
	] {
		let mut kit = Kit::new(name);
		extend(&mut kit.profile.treatment.run, &["--set", setting]);
		assert_eq!(kit.run(), 0, "{name}");
		kit.receipt(0, "decision");
		let decision = kit.json("decision.json");
		assert_eq!(decision["outcome"], "INCONCLUSIVE", "{name}: {decision}");
		assert!(
			decision["why"].as_str().unwrap().starts_with(reason),
			"{name}: {decision}"
		);
		assert_eq!(decision["checks"]["admission"], false, "{name}");
		let admissions = &decision["lifecycle"]["admissions"];
		assert_eq!(
			(
				&admissions["default"]["pass"],
				&admissions["treatment"]["pass"]
			),
			(&serde_json::json!(true), &serde_json::json!(false)),
			"{name}: {decision}"
		);
		// The runner's own admission of the treatment arm is untouched and genuine.
		assert_ne!(
			kit.json("B/admitted.json")["pins_sha256"],
			"0".repeat(64),
			"{name}"
		);
	}

	// With only the pins digest changed, the question itself found nothing wrong.
	let mut kit = Kit::new("admission-kept");
	extend(&mut kit.profile.treatment.run, &["--set", &other_pins]);
	assert_eq!(kit.run(), 0);
	let decision = kit.json("decision.json");
	assert_eq!(decision["question_outcome"], "FAVOURS FURTHER EVALUATION");
	assert_eq!(
		decision["failed_checks"],
		serde_json::json!(["admission"]),
		"{decision}"
	);

	// The default arm's summary is bound at the gate, before any treatment arm.
	let mut kit = Kit::new("admission-default");
	extend(&mut kit.profile.default.run, &["--set", &other_pins]);
	assert_eq!(kit.run(), 6);
	kit.receipt(6, "gate");
	assert_eq!(
		kit.json("gate.json")["failing"],
		serde_json::json!(["integrity"])
	);

	// A clean pair embeds both.
	let kit = Kit::new("admission-positive");
	assert_eq!(kit.run(), 0);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], "FAVOURS FURTHER EVALUATION");
	assert!(decision.get("question_outcome").is_none());
	for arm in ["default", "treatment"] {
		assert_eq!(decision["lifecycle"]["admissions"][arm]["pass"], true);
	}
}

/// A staged kit is checked without starting anything: the profile is loaded, each pin is
/// read where it is, and a file that is not its pin, or is not there, is named.
#[test]
fn a_profile_and_its_pins_are_checked_without_starting_anything() {
	let mut kit = Kit::new("check-profile");
	let profile = kit.dir.path().join("profile.json");
	let check = |profile: &Path| {
		let output = Command::new(RUNNER)
			.arg("check-profile")
			.arg("--profile")
			.arg(profile)
			.output()
			.unwrap();
		let report: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
		(output.status.code().unwrap(), report)
	};
	write_profile(&kit.profile, &profile).unwrap();
	let (exit, report) = check(&profile);
	assert_eq!((exit, &report["ok"]), (0, &json!(true)), "{report:#}");

	let wrong = "0".repeat(64);
	kit.profile.treatment.pins.get_mut("node").unwrap().sha256 = wrong.clone();
	kit.profile.treatment.identity.node_binary_sha256 = wrong;
	let gone = kit.dir.path().join("kit/no-such-file");
	kit.profile.default.pins.insert(
		"extra".to_owned(),
		nilket_experiment::profile::Pin {
			path: gone,
			sha256: "1".repeat(64),
		},
	);
	write_profile(&kit.profile, &profile).unwrap();
	let (exit, report) = check(&profile);
	assert_eq!((exit, &report["ok"]), (1, &json!(false)), "{report:#}");
	let pins = |role: &str| report["arms"][role]["pins"].clone();
	assert_eq!(pins("treatment")["node"]["ok"], false, "{report:#}");
	assert!(pins("treatment")["node"]["found"].is_string(), "{report:#}");
	assert_eq!(pins("default")["node"]["ok"], true, "{report:#}");
	assert!(pins("default")["extra"]["unread"].is_string(), "{report:#}");
	// Nothing was created.
	assert!(!kit.out().exists());
}

/// A run limited to the default arm spends one start and no more. The gate is evaluated as
/// in any pair and is on record; on its GO as on its STOP no treatment arm is admitted,
/// started or left on disk, and the receipt says which it was.
#[test]
fn a_run_limited_to_the_default_arm_admits_no_treatment_arm_on_a_go_or_a_stop() {
	let limited = |kit: &Kit| {
		let output = kit.command().arg("--default-arm-only").output().unwrap();
		output.status.code().expect("the runner exited")
	};
	let no_treatment = |kit: &Kit| {
		assert!(
			!kit.out().join("B").exists(),
			"the treatment arm was admitted"
		);
		assert!(!kit.out().join("decision.json").exists());
		let events = kit.events();
		assert!(
			!events.iter().any(|event| event.ends_with(":treatment")),
			"{events:?}"
		);
		assert_eq!(events.last().map(String::as_str), Some("sealed"));
		assert_eq!(kit.json("gate.json"), kit.json("gate.recheck.json"));
	};

	// The gate says GO: the same kit as the positive pair, which goes on to its treatment arm.
	let go = Kit::new("limited-go");
	assert_eq!(limited(&go), 10);
	let receipt = go.receipt(10, "gate");
	assert_eq!(
		(&receipt["extent"], &receipt["gate"]),
		(&json!("default-arm-only"), &json!("GO")),
		"{receipt}"
	);
	assert!(
		receipt["why"]
			.as_str()
			.unwrap()
			.contains("limited to the default arm"),
		"{receipt}"
	);
	assert_eq!(go.json("gate.json")["result"], "GO");
	assert_eq!(go.json("gate.json")["failing"], json!([]));
	no_treatment(&go);

	// The gate says STOP: the ordinary stop, and the receipt records the limit all the same.
	let mut stop = Kit::new("limited-stop");
	stop.profile.default.stub_isolation = Some(StubIsolation::Unverified {
		reason: "own process outside the arm and the kit: a status viewer".to_owned(),
	});
	assert_eq!(limited(&stop), 6);
	let receipt = stop.receipt(6, "gate");
	assert_eq!(
		(&receipt["extent"], &receipt["gate"]),
		(&json!("default-arm-only"), &json!("STOP")),
		"{receipt}"
	);
	no_treatment(&stop);

	// An ordinary pair says what it was too.
	let whole = Kit::new("limited-not");
	assert_eq!(whole.run(), 0);
	let receipt = whole.receipt(0, "decision");
	assert_eq!(
		(&receipt["extent"], &receipt["gate"], &receipt["seal"]),
		(&json!("pair"), &json!("GO"), &json!("sealed")),
		"{receipt}"
	);
	assert!(whole.out().join("B").exists());
}
