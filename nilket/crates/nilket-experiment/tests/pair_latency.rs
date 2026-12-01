//! A second question through the same pair command: at equal completed work, is the
//! treatment's latency lower. Its profile and its arms' summaries carry nothing of caches,
//! tiers or memory, and the pair's lifecycle (admission in order, the gate before the
//! treatment arm, the census of both arms, the receipt and the seal) is the same code that
//! runs the cache pair.

use std::path::{Path, PathBuf};
use std::process::Command;

use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::evidence::{read_events, verify_seal};
use nilket_experiment::json::read;
use nilket_experiment::latency::{CONDITION_NAMES, FASTER, INCONCLUSIVE, NO_DIFFERENCE, SLOWER};
use nilket_experiment::profile::Profile;
use nilket_experiment::stub::{latency_profile, stub_profile, write_profile};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

const RUNNER: &str = env!("CARGO_BIN_EXE_nilket-experiment");

/// The words of the cache question. None of them may appear in this question's files.
const CACHE_WORDS: [&str; 6] = ["storage_index", "cache", "tier", "rss", "payload", "budget"];

struct Kit {
	dir: TestDir,
	profile: Profile,
}

impl Kit {
	fn new(name: &str) -> Self {
		let dir = TestDir::new(name);
		let profile = latency_profile(&dir.path().join("kit"), Path::new(RUNNER)).unwrap();
		Self { dir, profile }
	}

	fn out(&self) -> PathBuf {
		self.dir.path().join("run")
	}

	fn profile_path(&self) -> PathBuf {
		self.dir.path().join("profile.json")
	}

	/// Runs the pair through the command line and returns the launcher's exit.
	fn run(&self) -> i32 {
		write_profile(&self.profile, &self.profile_path()).unwrap();
		let output = Command::new(RUNNER)
			.arg("pair")
			.arg("--profile")
			.arg(self.profile_path())
			.arg("--out")
			.arg(self.out())
			.output()
			.unwrap();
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

	fn receipt(&self, exit: i32, stage: &str) {
		let receipt = self.json("result.json");
		assert_eq!(receipt["launcher_exit"], exit, "{receipt}");
		assert_eq!(receipt["stage"], stage, "{receipt}");
		verify_seal(&self.out()).unwrap();
	}

	fn set(&mut self, treatment: bool, setting: &str) {
		let arm = if treatment {
			&mut self.profile.treatment
		} else {
			&mut self.profile.default
		};
		arm.run.extend(["--set".to_owned(), setting.to_owned()]);
	}
}

fn no_cache_words(file: &Path) {
	let text = std::fs::read_to_string(file).unwrap().to_lowercase();
	for word in CACHE_WORDS {
		assert!(!text.contains(word), "{} names {word:?}", file.display());
	}
}

#[test]
fn a_latency_pair_runs_through_the_same_lifecycle_and_decides_without_any_cache_field() {
	let kit = Kit::new("latency-positive");
	assert_eq!(kit.run(), 0);
	kit.receipt(0, "decision");

	// The same order of steps as any pair, and the treatment arm admitted under the gate.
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
	let gate = kit.json("gate.json");
	assert_eq!(gate["result"], "GO", "{gate}");
	assert_eq!(gate["kind"], "latency-comparison-gate");
	assert_eq!(gate, kit.json("gate.recheck.json"));
	let conditions: Vec<&String> = gate["conditions"].as_object().unwrap().keys().collect();
	let mut expected = CONDITION_NAMES.to_vec();
	expected.sort_unstable();
	assert_eq!(conditions, expected);
	assert_eq!(
		kit.json("B/admitted.json")["gate_sha256"],
		Sha256Hex::of_file(&kit.out().join("gate.json"))
			.unwrap()
			.as_str()
	);
	assert_eq!(kit.json("B/admitted.json")["mode"], "serial-treatment");

	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], FASTER, "{decision}");
	assert_eq!(decision["kind"], "latency-comparison-decision");
	assert_eq!(decision["failed_checks"], json!([]));
	assert_eq!(decision["latency_ms"]["median_ratio"], 0.8);
	assert_eq!(
		decision["work"],
		json!({"default": 20000.0, "treatment": 20000.0})
	);
	assert_eq!(decision["lifecycle"]["treatment_cleanup"]["pass"], true);

	// Nothing of the cache question is in the profile, the summaries, the gate or the decision.
	no_cache_words(&kit.profile_path());
	for file in [
		"A/summary.json",
		"B/summary.json",
		"gate.json",
		"decision.json",
	] {
		no_cache_words(&kit.out().join(file));
	}
}

/// A metric the default arm does not carry stops the pair before the treatment arm: nothing
/// could be compared, so the treatment's start is not spent.
#[test]
fn a_default_arm_without_the_metric_stops_before_the_treatment_arm() {
	let mut kit = Kit::new("latency-default-metric");
	kit.set(false, "latency_ms.median=null");
	assert_eq!(kit.run(), 6);
	kit.receipt(6, "gate");
	let gate = kit.json("gate.json");
	assert_eq!(gate["failing"], json!(["metric"]), "{gate}");
	assert_eq!(
		gate["conditions"]["metric"]["detail"],
		"missing: latency_ms.median"
	);
	assert!(!kit.out().join("B").exists());
	assert!(!kit.out().join("decision.json").exists());
}

/// A metric the treatment arm does not carry is not a zero and not a win: the decision is
/// INCONCLUSIVE and names the missing number.
#[test]
fn a_treatment_arm_without_the_metric_is_inconclusive_and_named() {
	let mut kit = Kit::new("latency-treatment-metric");
	kit.set(true, "latency_ms.median=null");
	assert_eq!(kit.run(), 0);
	kit.receipt(0, "decision");
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], INCONCLUSIVE, "{decision}");
	assert_eq!(decision["failed_checks"], json!(["metric"]));
	assert_eq!(
		decision["why"],
		"metric: treatment: latency_ms.median is missing"
	);
	assert_eq!(decision["latency_ms"]["median_ratio"], Value::Null);

	// The whole section missing is the same answer, with every number named.
	let mut kit = Kit::new("latency-treatment-section");
	kit.set(true, "latency_ms=null");
	assert_eq!(kit.run(), 0);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], INCONCLUSIVE, "{decision}");
	assert_eq!(
		decision["failures"],
		json!([
			"metric: treatment: latency_ms.n is missing",
			"metric: treatment: latency_ms.median is missing",
			"metric: treatment: latency_ms.p99 is missing",
		])
	);
}

#[test]
fn unequal_work_is_inconclusive_and_the_comparison_reads_both_ways() {
	let mut kit = Kit::new("latency-work");
	kit.set(true, "work.completed=15000");
	assert_eq!(kit.run(), 0);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], INCONCLUSIVE, "{decision}");
	assert_eq!(decision["failed_checks"], json!(["work_match"]));

	let mut kit = Kit::new("latency-slower");
	kit.set(true, "latency_ms.median=12.5");
	assert_eq!(kit.run(), 0);
	assert_eq!(kit.json("decision.json")["outcome"], SLOWER);

	let mut kit = Kit::new("latency-same");
	kit.set(true, "latency_ms.median=9.6");
	assert_eq!(kit.run(), 0);
	assert_eq!(kit.json("decision.json")["outcome"], NO_DIFFERENCE);

	// A lower median with a tail out of bound is not a faster treatment.
	let mut kit = Kit::new("latency-tail");
	kit.set(true, "latency_ms.p99=50");
	assert_eq!(kit.run(), 0);
	assert_eq!(kit.json("decision.json")["outcome"], NO_DIFFERENCE);
}

/// The lifecycle's conditions hold for this question as for the other: a default arm that
/// leaves scratch stops at the gate on cleanup, and a treatment arm that does makes the
/// decision INCONCLUSIVE with the comparison kept.
#[test]
fn the_lifecycles_conditions_hold_for_this_question_too() {
	let mut kit = Kit::new("latency-default-scratch");
	kit.profile.default.run.push("--leave-scratch".to_owned());
	assert_eq!(kit.run(), 6);
	assert_eq!(kit.json("gate.json")["failing"], json!(["cleanup"]));

	let mut kit = Kit::new("latency-treatment-scratch");
	kit.profile.treatment.run.push("--leave-scratch".to_owned());
	assert_eq!(kit.run(), 0);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], INCONCLUSIVE, "{decision}");
	assert_eq!(decision["question_outcome"], FASTER);
	assert_eq!(decision["checks"]["treatment_cleanup"], false);

	// A summary that names another node build is not this arm's.
	let mut kit = Kit::new("latency-identity");
	let other = format!("node_binary_sha256=\"{}\"", "0".repeat(64));
	kit.set(false, &other);
	assert_eq!(kit.run(), 6);
	assert_eq!(kit.json("gate.json")["failing"], json!(["identity"]));
}

/// A profile selects one question and names only what that question reads. Thresholds do not
/// turn one question's code into another's.
#[test]
fn a_profile_names_one_question_and_only_its_fields() {
	let dir = TestDir::new("latency-profiles");
	let path = dir.path().join("profile.json");
	let load = |profile: &Value| {
		std::fs::write(&path, profile.to_string()).unwrap();
		Profile::load(&path).map(|_| ()).unwrap_err()
	};
	let latency = serde_json::to_value(
		latency_profile(&dir.path().join("latency"), Path::new(RUNNER)).unwrap(),
	)
	.unwrap();
	let cache =
		serde_json::to_value(stub_profile(&dir.path().join("cache"), Path::new(RUNNER)).unwrap())
			.unwrap();

	// Both kits load as they are written.
	for profile in [&latency, &cache] {
		std::fs::write(&path, profile.to_string()).unwrap();
		Profile::load(&path).unwrap();
	}
	assert_eq!(latency["evaluation"]["kind"], "latency-comparison");
	assert_eq!(cache["evaluation"]["kind"], "serial-cache-pair");
	assert!(latency["default"]["identity"].get("cache_budget").is_none());

	// A latency profile that names a cache budget, and a cache profile that names none.
	let mut with_budget = latency.clone();
	with_budget["default"]["identity"]["cache_budget"] = json!("None");
	assert!(load(&with_budget).contains("reads no cache budget"));
	let mut without_budget = cache.clone();
	without_budget["treatment"]["identity"]
		.as_object_mut()
		.unwrap()
		.remove("cache_budget");
	assert!(load(&without_budget).contains("needs the arm's cache budget"));

	// A question this runner does not have, a threshold of the other question, and a cache
	// question handed the latency thresholds.
	let mut unknown = latency.clone();
	unknown["evaluation"]["kind"] = json!("throughput-comparison");
	assert!(load(&unknown).contains("unknown variant"));
	let mut foreign = latency.clone();
	foreign["evaluation"]["gate"] = cache["evaluation"]["gate"].clone();
	assert!(
		load(&foreign).contains("unknown field"),
		"{}",
		load(&foreign)
	);
	let mut swapped = latency.clone();
	swapped["evaluation"]["kind"] = json!("serial-cache-pair");
	assert!(load(&swapped).contains("unknown field") || load(&swapped).contains("missing field"));

	// The earlier format, which named no question, is refused.
	let mut old = cache.clone();
	old["format_version"] = json!(1);
	assert!(load(&old).contains("is not this runner's format 2"));
}

/// The admission binding is the lifecycle's, so it holds for this question without this
/// question's code knowing of it: a treatment summary with another pins digest is not
/// compared, the default arm's stops at the gate, and a clean pair embeds both.
#[test]
fn a_summary_that_does_not_embed_its_issued_admission_withholds_this_comparison_too() {
	let other_pins = format!("pair.admitted.pins_sha256=\"{}\"", "0".repeat(64));
	let mut kit = Kit::new("latency-admission");
	kit.set(true, &other_pins);
	assert_eq!(kit.run(), 0);
	kit.receipt(0, "decision");
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], INCONCLUSIVE, "{decision}");
	assert_eq!(
		decision["why"],
		"admission: treatment: the summary's admission is not the one the runner issued: \
		 pins_sha256 differs"
	);
	assert_eq!(decision["question_outcome"], FASTER);
	assert_eq!(decision["failed_checks"], json!(["admission"]));
	assert_eq!(
		decision["lifecycle"]["admissions"]["treatment"]["pass"],
		false
	);
	assert_ne!(kit.json("B/admitted.json")["pins_sha256"], "0".repeat(64));
	assert_eq!(
		kit.json("B/summary.json")["pair"]["admitted"]["pins_sha256"],
		"0".repeat(64)
	);

	let mut kit = Kit::new("latency-admission-missing");
	kit.set(true, "pair.admitted=null");
	assert_eq!(kit.run(), 0);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], INCONCLUSIVE, "{decision}");
	assert!(
		decision["failed_checks"]
			.as_array()
			.unwrap()
			.contains(&json!("admission")),
		"{decision}"
	);

	let mut kit = Kit::new("latency-admission-default");
	kit.set(false, &other_pins);
	assert_eq!(kit.run(), 6);
	assert_eq!(kit.json("gate.json")["failing"], json!(["integrity"]));

	let kit = Kit::new("latency-admission-positive");
	assert_eq!(kit.run(), 0);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], FASTER);
	assert!(decision.get("question_outcome").is_none());
	for arm in ["default", "treatment"] {
		assert_eq!(decision["lifecycle"]["admissions"][arm]["pass"], true);
	}
}
