//! The paired decision's rules, case by case, on synthetic summaries of the serial cache pair.
//!
//! Every case is one break of a positive pair, with the outcome and the failed checks it must
//! produce. When the frozen decision tool of that pair is at hand, the same inputs go through
//! it too and the two implementations must agree on the outcome, on every check and on the
//! number of evidence failures: `NILKET_EXPERIMENT_FROZEN_DECIDE=<path to the tool>`.

use std::path::{Path, PathBuf};
use std::process::Command;

use nilket_experiment::decide::{DecisionInputs, decide};
use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::profile::{ArmIdentity, EvaluationProfile};
use nilket_experiment::stub::{CLEAR, RSS_PREDICATE, set_path, summary_template};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

const FROZEN_DECIDE_SHA256: &str =
	"d198a3afa00149865b5af3e25ab1132a42f0a4e0989f45fd05a6b34c0d7c974f";
const DEFAULT_LABEL: &str = "pair-default";
const TREATMENT_LABEL: &str = "pair-treatment";

fn profile() -> EvaluationProfile {
	let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join("profiles/serial-cache-pair.evaluation.json");
	EvaluationProfile::load(&path).unwrap()
}

#[derive(Clone)]
struct Pair {
	default: Value,
	treatment: Value,
	default_isolation: Option<Value>,
	treatment_isolation: Option<Value>,
}

/// One arm's summary as a completed arm would leave it.
fn arm(identity: &ArmIdentity, other: &ArmIdentity, treatment: bool) -> Value {
	let mut summary = summary_template(identity, &other.node_binary_sha256, treatment);
	let label = if treatment {
		TREATMENT_LABEL
	} else {
		DEFAULT_LABEL
	};
	let mut admitted = json!({
		"labels": [label],
		"mode": if treatment { "serial-treatment" } else { "serial-default" },
		"pair": [DEFAULT_LABEL, TREATMENT_LABEL],
		"serial_id": "0123456789abcdef0123456789abcdef",
	});
	if treatment {
		admitted["after"] = json!(DEFAULT_LABEL);
		admitted["gate_sha256"] = json!("a".repeat(64));
	}
	let (first_admit, last_capture) = if treatment {
		(3000, 4000)
	} else {
		(1000, 2000)
	};
	for (path, value) in [
		("node_binary_sha256", json!(identity.node_binary_sha256)),
		("evidence.run_label", json!(label)),
		("pair.admitted", admitted),
		("pair.release", json!({"released_unix_ns": 1})),
		("pair.barrier", json!({"outcome": "released"})),
		(
			"pair.first_batch",
			json!({"index": 0, "t_admit_ns": first_admit}),
		),
		("pair.final_ns", json!(last_capture)),
	] {
		set_path(&mut summary, path, value);
	}
	summary
}

fn positive() -> Pair {
	let profile = profile();
	let clear = json!({"result": CLEAR, "reasons": [], "adequate": true});
	Pair {
		default: arm(&profile.default, &profile.treatment, false),
		treatment: arm(&profile.treatment, &profile.default, true),
		default_isolation: Some(clear.clone()),
		treatment_isolation: Some(clear),
	}
}

fn remove(summary: &mut Value, path: &str) {
	let (parent, key) = path
		.rsplit_once('.')
		.map_or((None, path), |(p, k)| (Some(p), k));
	let object = match parent {
		Some(parent) => parent
			.split('.')
			.fold(summary, |value, key| &mut value[key]),
		None => summary,
	};
	object
		.as_object_mut()
		.expect("an object to remove from")
		.remove(key);
}

fn intervals(summary: &mut Value) -> &mut Vec<Value> {
	summary["pair"]["contention"]["per_interval"]
		.as_array_mut()
		.unwrap()
}

type Break = fn(&mut Pair);
type Case = (&'static str, Break, &'static str, &'static [&'static str]);

/// The cases: name, the break, the outcome, the checks that must fail (in the decision's order).
fn cases() -> Vec<Case> {
	const INC: &str = "INCONCLUSIVE";
	const DNF: &str = "DOES NOT FAVOUR";
	const FAV: &str = "FAVOURS FURTHER EVALUATION";
	const EVIDENCE: &[&str] = &["evidence"];
	macro_rules! t {
		($path:literal = $($value:tt)+) => {
			|pair: &mut Pair| set_path(&mut pair.treatment, $path, json!($($value)+))
		};
	}
	macro_rules! d {
		($path:literal = $($value:tt)+) => {
			|pair: &mut Pair| set_path(&mut pair.default, $path, json!($($value)+))
		};
	}
	let all: &[Case] = &[
		("positive", |_| {}, FAV, &[]),
		// The treatment arm's own evidence.
		(
			"t block seal",
			t!("block_seal_verifies" = false),
			INC,
			EVIDENCE,
		),
		(
			"t record seal",
			t!("record_seal_verifies" = false),
			INC,
			EVIDENCE,
		),
		(
			"t another node",
			t!("node_binary_sha256" = "0".repeat(64)),
			INC,
			EVIDENCE,
		),
		(
			"t names the other arm",
			t!("evidence.pair_arm" = "default"),
			INC,
			EVIDENCE,
		),
		(
			"t roles unverified",
			t!("evidence.treatment_and_roles_verified" = false),
			INC,
			EVIDENCE,
		),
		(
			"t invalid instrumentation",
			t!("evidence.invalid_txt" = "sampler died"),
			INC,
			EVIDENCE,
		),
		(
			"t verdict INVALID",
			t!("verdict" = "INVALID"),
			INC,
			EVIDENCE,
		),
		(
			"t invalid reasons",
			t!("invalid_reasons" = ["no first tiering"]),
			INC,
			EVIDENCE,
		),
		(
			"t non-RSS predicate",
			t!("failed_predicates" = ["rate floor"]),
			INC,
			EVIDENCE,
		),
		(
			"t workload errors",
			t!("work.errors" = 1),
			INC,
			&["evidence", "cost"],
		),
		(
			"t no tier windows",
			|p| remove(&mut p.treatment, "tier.windows"),
			INC,
			EVIDENCE,
		),
		(
			"t short RSS window",
			t!("evidence.e4.first_n" = 10),
			INC,
			EVIDENCE,
		),
		(
			"t a tick without payloads",
			t!("evidence.e4.window_ticks_four_payloads" = 59),
			INC,
			EVIDENCE,
		),
		(
			"t no LIVE readings",
			t!("evidence.e4.measured_ticks_live" = 0),
			INC,
			EVIDENCE,
		),
		(
			"t sampler exit",
			t!("evidence.sampler_exit" = "1"),
			INC,
			EVIDENCE,
		),
		(
			"t pressure sampler exit",
			t!("evidence.pressure_sampler_exit" = "137"),
			INC,
			EVIDENCE,
		),
		(
			"t no placement record",
			|p| remove(&mut p.treatment, "pair.placement_check.at_node_check"),
			INC,
			EVIDENCE,
		),
		(
			"t another memory cap",
			t!("pair.placement_check.at_node_check.node_memory_max" = "1073741824"),
			INC,
			EVIDENCE,
		),
		(
			"t few placement samples",
			t!("pair.placement_check.samples" = 100),
			INC,
			EVIDENCE,
		),
		(
			"t a thread off its mask",
			t!("pair.placement_check.bad_thread_masks" = [{"tid": 7}]),
			INC,
			EVIDENCE,
		),
		(
			"t a process off its unit",
			t!("pair.placement_check.bad_cgroups" = ["x"]),
			INC,
			EVIDENCE,
		),
		(
			"t no node thread seen",
			t!("pair.placement_check.node_threads_seen" = 0),
			INC,
			EVIDENCE,
		),
		(
			"t barrier aborted",
			t!("pair.barrier.outcome" = "aborted"),
			INC,
			EVIDENCE,
		),
		(
			"t admitted as the default",
			t!("pair.admitted.mode" = "serial-default"),
			INC,
			EVIDENCE,
		),
		(
			"t no release",
			|p| remove(&mut p.treatment, "pair.release"),
			INC,
			EVIDENCE,
		),
		(
			"t no first batch",
			|p| remove(&mut p.treatment, "pair.first_batch"),
			INC,
			EVIDENCE,
		),
		(
			"t thin contention coverage",
			t!("pair.contention.usable" = 10),
			INC,
			EVIDENCE,
		),
		// The default arm's own evidence.
		(
			"d block seal",
			d!("block_seal_verifies" = false),
			INC,
			EVIDENCE,
		),
		(
			"d record seal",
			d!("record_seal_verifies" = false),
			INC,
			EVIDENCE,
		),
		(
			"d no LIVE readings",
			d!("evidence.e4.measured_ticks_live" = 0),
			INC,
			EVIDENCE,
		),
		(
			"d non-RSS predicate",
			d!("failed_predicates" = [RSS_PREDICATE, "rate floor"]),
			INC,
			EVIDENCE,
		),
		(
			"d verdict INVALID",
			d!("verdict" = "INVALID"),
			INC,
			&["gate", "evidence"],
		),
		(
			"d incomplete batches",
			d!("work.incomplete" = 2),
			INC,
			&["gate", "evidence"],
		),
		(
			"d no margin",
			|p| remove(&mut p.default, "m_kib"),
			INC,
			&["gate", "evidence"],
		),
		// The pair's record: reciprocal identity and order.
		(
			"one label for both arms",
			t!("evidence.run_label" = DEFAULT_LABEL),
			INC,
			EVIDENCE,
		),
		(
			"d names another pair arm",
			d!("evidence.other_arm_node" = "0".repeat(64)),
			INC,
			EVIDENCE,
		),
		(
			"t names another pair arm",
			t!("evidence.other_arm_node" = "0".repeat(64)),
			INC,
			EVIDENCE,
		),
		(
			"t admitted after another arm",
			t!("pair.admitted.after" = "someone-else"),
			INC,
			EVIDENCE,
		),
		(
			"t admission has no after",
			|p| remove(&mut p.treatment, "pair.admitted.after"),
			INC,
			EVIDENCE,
		),
		(
			"t admission names no gate",
			|p| remove(&mut p.treatment, "pair.admitted.gate_sha256"),
			INC,
			EVIDENCE,
		),
		(
			"t another serial id",
			t!("pair.admitted.serial_id" = "another"),
			INC,
			EVIDENCE,
		),
		(
			"t first batch before d's last capture",
			t!("pair.first_batch.t_admit_ns" = 1500),
			INC,
			EVIDENCE,
		),
		(
			"t other CPUs",
			t!("pair.arm_cpus" = [20, 21, 22, 23]),
			INC,
			EVIDENCE,
		),
		(
			"t another device",
			t!("block_device" = "sda"),
			INC,
			EVIDENCE,
		),
		// The default arm alone must reproduce the decision problem.
		(
			"d margin within tolerance",
			d!("m_kib" = 4000),
			INC,
			&["gate"],
		),
		(
			"d small late payload",
			d!("payload.si_last_median_kib" = 30000),
			INC,
			&["gate", "selection"],
		),
		(
			"d tier exposure not met",
			d!("tier.exposure_rule_met" = false),
			INC,
			&["gate"],
		),
		(
			"d generation stalled",
			d!("generation.non_advancing" = 3),
			INC,
			&["gate", "work_match"],
		),
		(
			"d another budget selected",
			d!("selection.open_lines" = [{"branch": "fresh", "budget": "Some(1)"}]),
			INC,
			&["gate"],
		),
		// Selection, exposure and work match.
		(
			"t reopened line",
			t!("selection.open_lines" = [{"branch": "reopened", "budget": "Some(25165824)"}]),
			INC,
			&["selection"],
		),
		(
			"t late payload over the cap",
			t!("payload.si_last_median_kib" = 30000),
			INC,
			&["selection"],
		),
		(
			"t tier exposure not met",
			t!("tier.exposure_rule_met" = false),
			INC,
			&["treatment_exposure"],
		),
		(
			"t fewer rows",
			t!("work.measured_acked_rows" = 300000),
			INC,
			&["work_match"],
		),
		(
			"t more large windows",
			t!("tier.large" = 9),
			INC,
			&["work_match"],
		),
		(
			"t fewer rows pruned",
			t!("tier.rows_pruned" = 100000),
			INC,
			&["work_match"],
		),
		// Screens and isolation.
		(
			"t foreign CPU run",
			|p| {
				intervals(&mut p.treatment)[5..8]
					.iter_mut()
					.for_each(|i| i["foreign_cores"] = json!(0.75))
			},
			INC,
			&["screens_clear"],
		),
		(
			"d host memory pressure",
			|p| {
				intervals(&mut p.default)[0..5]
					.iter_mut()
					.for_each(|i| i["host_mem_full"] = json!(0.2))
			},
			INC,
			&["screens_clear"],
		),
		(
			"t isolation unverified",
			|p| {
				p.treatment_isolation =
					Some(json!({"result": "UNVERIFIED", "reasons": ["a viewer"], "adequate": true}))
			},
			INC,
			&["isolation_clear"],
		),
		(
			"d isolation missing",
			|p| p.default_isolation = None,
			INC,
			&["isolation_clear"],
		),
		// Cost and margin.
		(
			"t p99 latency",
			t!("latency_ms.p99" = 2000.0),
			DNF,
			&["cost"],
		),
		("t rate", t!("work.rate" = 200.0), DNF, &["cost"]),
		(
			"t memory peak",
			t!("cgroup.memory_peak" = 600_000_000u64),
			DNF,
			&["cost"],
		),
		("t no resolvable effect", t!("m_kib" = 29000), DNF, &[]),
		("t partial", t!("m_kib" = 8000), DNF, &[]),
		("t near miss", t!("m_kib" = 3000), FAV, &[]),
		(
			"t missing p99",
			t!("latency_ms.p99" = null),
			INC,
			&["evidence", "cost"],
		),
	];
	all.to_vec()
}

fn rust_decision(pair: &Pair) -> Value {
	let profile = profile();
	decide(&DecisionInputs {
		gate: &profile.gate,
		decision: &profile.decision,
		default_identity: &profile.default,
		treatment_identity: &profile.treatment,
		default: &pair.default,
		treatment: &pair.treatment,
		default_isolation: pair.default_isolation.as_ref(),
		treatment_isolation: pair.treatment_isolation.as_ref(),
		gate_sha256: None,
		live: None,
	})
}

fn broken(case: &Case) -> Pair {
	let mut pair = positive();
	(case.1)(&mut pair);
	pair
}

#[test]
fn every_break_of_a_positive_pair_gives_its_outcome_and_failed_checks() {
	for case in cases() {
		let (name, _, outcome, failed) = case;
		let decision = rust_decision(&broken(&case));
		assert_eq!(decision["outcome"], outcome, "{name}: {decision}");
		assert_eq!(
			decision["failed_checks"],
			json!(failed),
			"{name}: {decision}"
		);
		assert_eq!(decision["raw_verdicts"]["default"]["ratio"], 1.4, "{name}");
		assert_eq!(
			decision["raw_verdicts"]["treatment"]["ratio"], 1.08,
			"{name}"
		);
		if failed.contains(&"evidence") {
			let failures = decision["evidence_failures"].as_array().unwrap();
			assert!(
				!failures.is_empty(),
				"{name}: evidence failed without a named failure"
			);
		}
	}
}

#[test]
fn evidence_failures_are_named_by_arm() {
	let named = |name: &str| {
		let case = cases().into_iter().find(|case| case.0 == name).unwrap();
		rust_decision(&broken(&case))["evidence_failures"].clone()
	};
	assert_eq!(
		named("t block seal"),
		json!(["idx24: block seal does not verify"])
	);
	assert_eq!(
		named("d record seal"),
		json!(["default: record seal does not verify"])
	);
	assert_eq!(
		named("t no tier windows"),
		json!(["idx24: missing input(s): tier.windows"])
	);
	assert_eq!(
		named("t admitted after another arm"),
		json!(["order: the treatment admission is not after the default"])
	);
	assert_eq!(
		named("d names another pair arm"),
		json!(["the arms are not each other's pair"])
	);
	assert_eq!(
		named("t pressure sampler exit"),
		json!(["idx24: incomplete sampling (sampler exit 0, pressure sampler exit 137)"])
	);
}

#[test]
fn a_treatment_admission_that_names_another_gate_is_an_evidence_failure() {
	let profile = profile();
	let pair = positive();
	let with_gate = |gate: &str| {
		decide(&DecisionInputs {
			gate: &profile.gate,
			decision: &profile.decision,
			default_identity: &profile.default,
			treatment_identity: &profile.treatment,
			default: &pair.default,
			treatment: &pair.treatment,
			default_isolation: pair.default_isolation.as_ref(),
			treatment_isolation: pair.treatment_isolation.as_ref(),
			gate_sha256: Some(gate),
			live: None,
		})
	};
	assert_eq!(
		with_gate(&"a".repeat(64))["outcome"],
		"FAVOURS FURTHER EVALUATION"
	);
	let other = with_gate(&"b".repeat(64));
	assert_eq!(other["outcome"], "INCONCLUSIVE");
	assert_eq!(
		other["evidence_failures"],
		json!(["order: the treatment admission names another gate"])
	);
}

/// The frozen tool's decision for the same inputs.
fn frozen_decision(tool: &Path, dir: &Path, pair: &Pair) -> Value {
	let write = |name: &str, value: Option<&Value>| {
		let path = dir.join(name);
		let _ = std::fs::remove_file(&path);
		if let Some(value) = value {
			std::fs::write(&path, value.to_string()).unwrap();
		}
		path
	};
	let output = Command::new("bash")
		.arg(tool)
		.arg("decide")
		.arg(write("default.json", Some(&pair.default)))
		.arg(write("treatment.json", Some(&pair.treatment)))
		.arg(write(
			"isolation-default.json",
			pair.default_isolation.as_ref(),
		))
		.arg(write(
			"isolation-treatment.json",
			pair.treatment_isolation.as_ref(),
		))
		.output()
		.unwrap();
	serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
		panic!(
			"the frozen tool: {error}: {}",
			String::from_utf8_lossy(&output.stderr)
		)
	})
}

#[test]
fn the_frozen_decision_tool_agrees_on_every_case_when_present() {
	let Ok(tool) = std::env::var("NILKET_EXPERIMENT_FROZEN_DECIDE") else {
		eprintln!("NILKET_EXPERIMENT_FROZEN_DECIDE is not set; the frozen tool was not consulted");
		return;
	};
	let tool = PathBuf::from(tool);
	assert_eq!(
		Sha256Hex::of_file(&tool).unwrap().as_str(),
		FROZEN_DECIDE_SHA256,
		"{} is not the frozen decision tool",
		tool.display()
	);
	let dir = TestDir::new("frozen-decide");
	let mut disagreements = Vec::new();
	let mut compared = 0;
	for case in cases() {
		let name = case.0;
		let pair = broken(&case);
		let ours = rust_decision(&pair);
		let theirs = frozen_decision(&tool, dir.path(), &pair);
		let outcome = theirs["outcome"].as_str().unwrap_or("missing");
		if !outcome.starts_with(ours["outcome"].as_str().unwrap()) {
			disagreements.push(format!(
				"{name}: outcome {} against frozen {outcome}",
				ours["outcome"]
			));
		}
		for (check, pass) in ours["checks"].as_object().unwrap() {
			if theirs["checks"][check] != *pass {
				disagreements.push(format!(
					"{name}: {check} {pass} against frozen {}",
					theirs["checks"][check]
				));
			}
		}
		let count = |decision: &Value| decision["evidence_failures"].as_array().map(Vec::len);
		if count(&ours) != count(&theirs) {
			disagreements.push(format!(
				"{name}: evidence failures {} against frozen {}",
				ours["evidence_failures"], theirs["evidence_failures"]
			));
		}
		compared += 1;
	}
	assert!(
		disagreements.is_empty(),
		"{compared} cases:\n{}",
		disagreements.join("\n")
	);
	eprintln!("the frozen decision tool agrees on all {compared} cases");
}

#[test]
fn a_historical_replay_is_decided_under_the_frozen_table_alone() {
	let decision = rust_decision(&positive());
	assert_eq!(decision["rules"], "the frozen table (historical replay)");
	assert!(decision["checks"].get("live_binding").is_none());
	assert!(decision["live_binding_failures"].is_null());
}
