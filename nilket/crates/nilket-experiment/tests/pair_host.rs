//! One serial pair of host arms on an imitation host: helper roles in groups the runner owns,
//! sampled by the runner's sampler, through the same admission, gate and decision as any pair.

use std::path::{Path, PathBuf};

use nilket_experiment::cgroup::Delegated;
use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::evidence::{read_events, verify_seal};
use nilket_experiment::gate;
use nilket_experiment::helper::HelperPlan;
use nilket_experiment::interference::InterferenceParams;
use nilket_experiment::json::read;
use nilket_experiment::pair::{
	ArmCall, ArmHost, ArmOutcome, Extent, HostArms, PairOutcome, run_pair_to,
};
use nilket_experiment::profile::{
	ArmIdentity, ArmKind, ArmProfile, DecisionParams, Evaluation, FORMAT_VERSION, GateParams,
	HostProfile, IsolationPolicy, NodeStop, Pin, Profile, RoleLimits, Roles, Shape, Timestamps,
};
use nilket_experiment::stub::{CLEAR, decision_params, gate_params};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

mod support;
use support::{
	FakeKernel, Faults, IMITATION_DISK, IMITATION_DISK_DEV, IMITATION_DM_NAME,
	IMITATION_DM_PARENT_DEV, ImitationHost,
};

const RUNNER: &str = env!("CARGO_BIN_EXE_nilket-experiment");
const BUDGET_TREATMENT: &str = "Some(25165824)";
/// Above the peak the imitation kernel reports for every group.
const NODE_MEMORY_MAX: u64 = 805_306_368;

/// A run shape of tenth-of-a-second ticks: four of warm-up, cycles every two ticks. A sample
/// counts for a tick within 75 ms of it, several times the sampling interval, so a
/// loaded machine does not leave a tick without one.
fn short_shape() -> Shape {
	Shape {
		tick_ns: 100_000_000.0,
		sample_proximity_ns: 75_000_000.0,
		min_interval_ns: 50_000_000.0,
		warmup_ticks: 4.0,
		cycle_period_ticks: 2.0,
		cycle_length_ticks: 1.0,
		first_cycle_tick: 4.0,
		last_cycle_tick: 14.0,
		cycles: 6,
		large_cycle_rows: 15000.0,
		large_cycles_min: 2,
		large_cycles_max: 4,
		edge_cycles: 1,
	}
}

/// What an arm's raw files show of its coverage, read here and not taken from the runner: of
/// the intervals between its measured ticks, how many have a sample of their own at each end
/// (the last line at or before the tick, no older than the shape's proximity, the two at
/// least its minimum interval apart), for each of the sampler's two streams the readers use.
struct RawCoverage {
	/// The host lines, which the isolation reading is made from.
	host: usize,
	/// The role lines, which the summary's contention intervals and placement are made from.
	roles: usize,
	intervals: usize,
	/// Whether the host lines have a sample for the first and for the last measured tick,
	/// which the reading's totals over the whole window are taken between.
	host_ends: bool,
}

impl RawCoverage {
	fn of(arm: &Path) -> Self {
		let shape = short_shape();
		let lines = |file: &Path| -> Vec<Value> {
			std::fs::read_to_string(file)
				.unwrap_or_default()
				.lines()
				.filter_map(|line| serde_json::from_str(line).ok())
				.collect()
		};
		// The measured ticks are those inside the evaluator's own measured interval, as the
		// readers take them.
		let verdict = read(&arm.join("block/verdict.json")).unwrap_or_default();
		let (start, end) = (
			verdict["detail"]["measured_start_ns"]
				.as_f64()
				.unwrap_or(f64::MAX),
			verdict["detail"]["final_ns"].as_f64().unwrap_or(f64::MIN),
		);
		let ticks: Vec<f64> = lines(&arm.join("block/observations.jsonl"))
			.iter()
			.filter(|line| {
				line["kind"] == "tick"
					&& line["t_mono_ns"]
						.as_f64()
						.is_some_and(|at| at >= start && at <= end)
			})
			.filter_map(|line| line["t_wall_unix_ms"].as_f64())
			.map(|ms| ms * 1e6)
			.collect();
		let usable = |file: &str, field: &str| {
			let times: Vec<f64> = lines(&arm.join("samples").join(file))
				.iter()
				.filter_map(|line| line[field].as_f64())
				.collect();
			let at = |tick: f64| {
				times
					.iter()
					.copied()
					.rfind(|time| *time <= tick)
					.filter(|time| tick - time <= shape.sample_proximity_ns)
			};
			ticks
				.windows(2)
				.filter(|pair| {
					at(pair[0])
						.zip(at(pair[1]))
						.is_some_and(|(from, to)| to - from >= shape.min_interval_ns)
				})
				.count()
		};
		let host_times: Vec<f64> = lines(&arm.join("samples/host.jsonl"))
			.iter()
			.filter_map(|line| line["t"].as_f64())
			.collect();
		let host_at = |tick: &f64| {
			host_times
				.iter()
				.rfind(|time| *time <= tick)
				.is_some_and(|time| tick - time <= shape.sample_proximity_ns)
		};
		Self {
			host: usable("host.jsonl", "t"),
			roles: usable("roles.jsonl", "t_unix_ns"),
			intervals: ticks.len().saturating_sub(1),
			host_ends: ticks.first().is_some_and(host_at) && ticks.last().is_some_and(host_at),
		}
	}

	/// Under the readers' 90 % in either stream, or no host sample for an end of the window:
	/// either way the raw lines are missing something the readers need.
	fn short(&self) -> bool {
		self.host.min(self.roles) * 10 < self.intervals * 9 || !self.host_ends
	}
}

impl std::fmt::Display for RawCoverage {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(
			f,
			"host lines {}/{}, role lines {}/{}, host samples at both ends of the window: {}",
			self.host, self.intervals, self.roles, self.intervals, self.host_ends
		)
	}
}

/// An arm's summary with its coverage made whole: every contention interval usable and every
/// placement sample present. What still fails on it fails for another reason.
fn with_coverage_whole(summary: &Value) -> Value {
	let mut whole = summary.clone();
	whole["pair"]["contention"]["usable"] =
		whole["pair"]["contention"]["expected_intervals"].clone();
	whole["pair"]["placement_check"]["samples"] =
		whole["pair"]["placement_check"]["expected"].clone();
	whole
}

/// The reasons of an isolation reading, when each of them is what missing host lines alone
/// produce and the raw host lines show exactly that: too few usable intervals, and, when no
/// sample stands for an end of the window, the window's discard total not read. Any other
/// reason, or one of these without its raw fact, is an error that names it.
fn only_coverage_reasons(reading: &Value, raw: &RawCoverage) -> Result<Vec<String>, String> {
	let reasons: Vec<String> = reading["reasons"]
		.as_array()
		.ok_or("the isolation reading has no list of reasons")?
		.iter()
		.filter_map(|reason| reason.as_str().map(str::to_owned))
		.collect();
	for reason in &reasons {
		let backed = if reason.starts_with("coverage ") {
			raw.host < raw.intervals
		} else if reason == "foreign discard/maintenance bytes null in the window" {
			!raw.host_ends
		} else {
			return Err(format!(
				"the isolation reading has a reason that is not missing coverage: {reason}"
			));
		};
		if !backed {
			return Err(format!(
				"the reading says {reason:?} and the raw host lines do not show it ({raw})"
			));
		}
	}
	Ok(reasons)
}

/// Whether missing coverage, and nothing else, explains a default arm the gate stopped.
///
/// Each condition that reads coverage is tied to its own stream: the isolation reading to the
/// host lines, the measurement and the placement to the role lines. A condition may fail only
/// when its stream's raw coverage is in fact short, and with the coverage made whole the arm
/// must pass every condition of its own and bind to its profile. `Err` says what else is
/// wrong: an identity that does not match, a workload that failed, another isolation reason.
fn coverage_alone_stops_the_default_arm(kit: &Kit, raw: &RawCoverage) -> Result<(), String> {
	let gate = kit.json("gate.json");
	let summary = kit.json("A/summary.json");
	let Evaluation::SerialCachePair { gate: params, .. } = &kit.profile.evaluation else {
		return Err("the kit asks another question".to_owned());
	};
	let (expect, label) = (
		&kit.profile.default.identity,
		kit.profile.default.label.as_str(),
	);
	let failing: Vec<&str> = gate["failing"]
		.as_array()
		.ok_or("the gate has no list of failing conditions")?
		.iter()
		.filter_map(Value::as_str)
		.collect();
	if failing.is_empty() {
		return Err("the gate did not stop".to_owned());
	}
	if let Some(other) = failing
		.iter()
		.find(|name| !["G2_measurement", "identity", "isolation"].contains(name))
	{
		return Err(format!(
			"{other} fails, which does not read coverage: {}",
			gate["conditions"][other]["detail"]
		));
	}
	// The isolation reading, from the host lines.
	let reasons = only_coverage_reasons(&kit.json("A/isolation.json"), raw)?;
	if failing.contains(&"isolation") != !reasons.is_empty() {
		return Err(format!(
			"the isolation condition and the reading's reasons disagree: {reasons:?}"
		));
	}
	// The measurement and the placement, from the role lines.
	if (failing.contains(&"G2_measurement") || failing.contains(&"identity"))
		&& raw.roles == raw.intervals
	{
		return Err(format!(
			"{failing:?} fail and the role lines cover every interval"
		));
	}
	// With the coverage whole, nothing of the arm's own is wrong and it is the profile's arm.
	let whole = with_coverage_whole(&summary);
	if let Some(still) = gate::interpretation(params, expect, &whole)
		.iter()
		.find(|condition| !condition.pass)
	{
		return Err(format!(
			"with its coverage whole the arm still fails {}: {}",
			still.name, still.detail
		));
	}
	let unbound = gate::identity_mismatches(expect, label, &whole);
	if !unbound.is_empty() {
		return Err(format!(
			"with its coverage whole the arm still does not bind to its profile: {unbound:?}"
		));
	}
	for name in ["integrity", "cleanup", "screens"] {
		if gate["conditions"][name]["pass"] != true {
			return Err(format!(
				"{name} fails: {}",
				gate["conditions"][name]["detail"]
			));
		}
	}
	Ok(())
}

/// Whether missing coverage of the treatment arm, and nothing else, explains a decision that
/// withheld itself: the failed checks are those that read coverage, every reason given for
/// them is a coverage reason of the treatment arm, each is backed by its stream's raw
/// coverage, and the treatment arm binds to its profile once its coverage is made whole.
fn coverage_alone_withholds_the_decision(kit: &Kit, raw: &RawCoverage) -> Result<(), String> {
	let decision = kit.json("decision.json");
	if decision["outcome"] != "INCONCLUSIVE" {
		return Err(format!("the decision is {}", decision["outcome"]));
	}
	let failed: Vec<&str> = decision["failed_checks"]
		.as_array()
		.ok_or("the decision has no list of failed checks")?
		.iter()
		.filter_map(Value::as_str)
		.collect();
	if let Some(other) = failed
		.iter()
		.find(|name| !["evidence", "live_binding", "isolation_clear"].contains(name))
	{
		return Err(format!(
			"the check {other} failed, which does not read coverage"
		));
	}
	let strings = |value: &Value| -> Vec<String> {
		value
			.as_array()
			.map(|list| {
				list.iter()
					.filter_map(|item| item.as_str().map(str::to_owned))
					.collect()
			})
			.unwrap_or_default()
	};
	let evidence = strings(&decision["evidence_failures"]);
	if let Some(other) = evidence
		.iter()
		.find(|failure| !failure.starts_with("treatment: contention coverage "))
	{
		return Err(format!(
			"an evidence failure that is not the treatment's coverage: {other}"
		));
	}
	let binding = strings(&decision["live_binding_failures"]);
	if let Some(other) = binding
		.iter()
		.find(|failure| !failure.contains("pair.placement_check.samples"))
	{
		return Err(format!(
			"a binding failure that is not placement coverage: {other}"
		));
	}
	if (!evidence.is_empty() || !binding.is_empty()) && raw.roles == raw.intervals {
		return Err(
			"coverage failures are reported and the role lines cover every interval".to_owned(),
		);
	}
	let reasons = only_coverage_reasons(&kit.json("B/isolation.json"), raw)?;
	if failed.contains(&"isolation_clear") != !reasons.is_empty() {
		return Err(format!(
			"the isolation check and the treatment reading's reasons disagree: {reasons:?}"
		));
	}
	if evidence.is_empty() && binding.is_empty() && reasons.is_empty() {
		return Err("nothing about coverage explains the decision".to_owned());
	}
	let whole = with_coverage_whole(&kit.json("B/summary.json"));
	let unbound = gate::identity_mismatches(
		&kit.profile.treatment.identity,
		&kit.profile.treatment.label,
		&whole,
	);
	if !unbound.is_empty() {
		return Err(format!(
			"with its coverage whole the treatment arm still does not bind: {unbound:?}"
		));
	}
	if decision["lifecycle"]["treatment_cleanup"]["pass"] != true {
		return Err("the treatment arm's cleanup did not pass".to_owned());
	}
	Ok(())
}

/// The default arm grows past the RSS limit with a large cache; the treatment arm stays flat
/// with a small one.
fn helper_plan(treatment: bool) -> HelperPlan {
	HelperPlan {
		shape: short_shape(),
		measured_ticks: 12,
		rss_kib: 100_000.0,
		rss_step_kib: if treatment { 100.0 } else { 4000.0 },
		cache_bytes: 20_000_000.0,
		cache_step_bytes: if treatment { 300_000.0 } else { 4_000_000.0 },
		cache_budget: if treatment { BUDGET_TREATMENT } else { "None" }.to_owned(),
		rows_per_tick: 1000,
		large_cycle_extra_rows: 20_000,
		batch_rows: 410,
		node_leaves_a_child: false,
		driver_hangs: false,
		node_never_ready: false,
		node_leaves_scratch: false,
		node_keeps_working_data: false,
		node_locks_working_data: false,
		// These tests are about the runner's order, cleanup and classification, not about the
		// sampler's timing: the node asks for its samples, which the kit's imitation serves.
		// The positive pair below turns both off and runs against the live sampler.
		asks_for_samples: true,
		holds_before_tick: None,
		handshake_timeout_ms: 30_000,
	}
}

fn pin(path: PathBuf) -> Pin {
	Pin {
		sha256: Sha256Hex::of_file(&path).unwrap().as_str().to_owned(),
		path,
	}
}

struct Kit {
	// The host goes first: its thread writes under the directory until it is stopped.
	host: ImitationHost,
	dir: TestDir,
	profile: Profile,
	/// The sampler paces itself, as on a real host, instead of serving the node's requests.
	live_sampler: bool,
}

impl Kit {
	fn new(name: &str) -> Self {
		let dir = TestDir::new(name);
		let host = ImitationHost::new(&dir.path().join("host"));
		let kit = dir.path().join("kit");
		std::fs::create_dir(&kit).unwrap();
		let manifest = kit.join("manifest.json");
		std::fs::write(
			&manifest,
			json!({"label": "DIAG", "rss_window_secs": 0.65, "rss_window_min_samples": 4, "rss_ratio_limit": 1.10})
				.to_string(),
		)
		.unwrap();
		let manifest = pin(manifest);
		// The helper roles are this runner, pinned where it is: the node role runs the node
		// build, and the support roles run the same file under their own pin. Both arms run
		// one build; they differ by their plans.
		let runner = pin(Path::new(RUNNER).canonicalize().unwrap());
		let node = |_treatment: bool| runner.clone();
		let arm = |treatment: bool, node: Pin| {
			let role = if treatment { "treatment" } else { "default" };
			let plan = kit.join(format!("plan-{role}.json"));
			std::fs::write(&plan, serde_json::to_vec(&helper_plan(treatment)).unwrap()).unwrap();
			let words = |role: &str| -> Vec<String> {
				[
					if role == "node" { "@node" } else { "@support" },
					"helper-role",
					role,
					"--block",
					"{block}",
					"--plan",
					"@plan",
				]
				.map(str::to_owned)
				.into()
			};
			ArmProfile {
				label: format!("helper-{role}"),
				identity: ArmIdentity {
					node_binary_sha256: node.sha256.clone(),
					pair_arm: role.to_owned(),
					cache_budget: Some(
						if treatment { BUDGET_TREATMENT } else { "None" }.to_owned(),
					),
					manifest_label: "DIAG".to_owned(),
					manifest_sha256: manifest.sha256.clone(),
					arm_cpus: vec![16, 17, 18, 19],
					block_device: IMITATION_DISK.to_owned(),
					node_memory_max: NODE_MEMORY_MAX.to_string(),
					node_memory_swap_max: "0".to_owned(),
				},
				pins: [
					("support".to_owned(), runner.clone()),
					("node".to_owned(), node),
					("manifest".to_owned(), manifest.clone()),
					("plan".to_owned(), pin(plan)),
				]
				.into(),
				run: Vec::new(),
				roles: Some(Roles {
					node: words("node"),
					drive: words("drive"),
					evaluate: words("evaluate"),
					node_env: Default::default(),
					block_files: Default::default(),
				}),
				wall_cap_secs: 20,
				expected_secs: 1,
				stub_isolation: None,
			}
		};
		let limits = |cpus: &str| RoleLimits {
			cpus: cpus.to_owned(),
			memory_max: NODE_MEMORY_MAX,
			memory_swap_max: 0,
		};
		let profile = Profile {
			format_version: FORMAT_VERSION,
			name: "helper-pair".to_owned(),
			arm_kind: ArmKind::Host,
			timestamps: Timestamps::Exact,
			shape: short_shape(),
			default: arm(false, node(false)),
			treatment: arm(true, node(true)),
			evaluation: Evaluation::SerialCachePair {
				// The helper arms' medians are of a few ticks each, not of thirty.
				gate: GateParams {
					window_min_samples: 4.0,
					..gate_params()
				},
				// Helper latencies are scheduling noise, and the helper rate is of its own short ticks.
				decision: DecisionParams {
					cost_rate_min: 1.0,
					cost_p99_max_ratio: 1000.0,
					cost_median_max_ratio: 1000.0,
					..decision_params()
				},
			},
			host: Some(HostProfile {
				roots: Some(host.roots.clone()),
				work_dev: host.work_dev.clone(),
				block_device: IMITATION_DISK.to_owned(),
				node: limits("16"),
				support: limits("17-19"),
				sampler: limits("20"),
				runner_cpus: None,
				sample_interval_ms: 10,
				placement_every_samples: 1,
				// Generous: on a busy machine the roles take seconds to start, and a test that
				// is about a node that is never ready sets its own.
				node_ready_timeout_ms: 30_000,
				node_stop: NodeStop::StopFile,
				node_stop_timeout_ms: 5_000,
				evaluate_cap_ms: 10_000,
				kill_wait_ms: 5_000,
				interference: InterferenceParams {
					work_dev: host.work_dev.clone(),
					dm_name: IMITATION_DM_NAME.to_owned(),
					dm_parent_dev: IMITATION_DM_PARENT_DEV.to_owned(),
					disk: IMITATION_DISK.to_owned(),
					disk_dev: IMITATION_DISK_DEV.to_owned(),
					heavy_units: Vec::new(),
					heavy_messages: Vec::new(),
					build_commands: vec!["rustc".to_owned()],
					interval_ratio_max: 0.25,
					flagged_intervals_max_fraction: 0.10,
					window_ratio_max: 0.10,
					coverage_min_fraction: 0.9,
				},
				isolation_policy: IsolationPolicy::FastDiagnostic,
			}),
		};
		Self {
			host,
			dir,
			profile,
			live_sampler: false,
		}
	}

	fn out(&self) -> PathBuf {
		self.dir.path().join("run")
	}

	fn run(&self) -> PairOutcome {
		self.run_on(Faults::default())
	}

	fn run_on(&self, faults: Faults) -> PairOutcome {
		self.run_to(faults, Extent::Pair)
	}

	/// The default arm and its gate, and no more.
	fn run_default_arm(&self) -> PairOutcome {
		self.run_to(Faults::default(), Extent::DefaultArmOnly)
	}

	fn run_to(&self, faults: Faults, extent: Extent) -> PairOutcome {
		let faults = Faults {
			samples_on_request: !self.live_sampler,
			..faults
		};
		let tree =
			Delegated::adopt_scope(FakeKernel { faults }, &self.host.scope, std::process::id())
				.unwrap();
		let mut arms = HostArms {
			tree,
			kit_cgroup: self.host.kit_cgroup.clone(),
			kit_session: None,
			uid: self.host.uid,
		};
		let outcome = run_pair_to(
			&self.profile,
			&self.out(),
			false,
			Path::new(RUNNER),
			&mut arms,
			extent,
		)
		.unwrap();
		arms.tree.close().unwrap();
		outcome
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
}

impl Kit {
	/// What a stopped pair leaves: a sealed receipt for the exit, and no treatment arm.
	fn stopped(&self, outcome: &PairOutcome, exit: i32, stage: &str) {
		assert_eq!(
			(outcome.exit_code, outcome.stage),
			(exit, stage),
			"{}",
			outcome.why
		);
		let receipt = self.json("result.json");
		assert_eq!(receipt["launcher_exit"], exit, "{receipt}");
		verify_seal(&self.out()).unwrap();
		assert!(
			!self.out().join("B").exists(),
			"the treatment arm was admitted"
		);
		assert!(
			!self
				.events()
				.iter()
				.any(|event| event.ends_with(":treatment"))
		);
	}

	/// The arm's groups are gone: nothing is left under the scope's `arms`.
	fn groups_left(&self) -> usize {
		std::fs::read_dir(self.host.scope.join("arms")).map_or(0, Iterator::count)
	}

	/// Makes the default arm abort after its node is ready: the node's environment names a
	/// pinned file that is not a library, which the loader refuses, so the node runs, makes
	/// what it makes, reports ready and is then not released.
	fn refuse_the_nodes_preload(&mut self) {
		let roles = self.profile.default.roles.as_mut().unwrap();
		roles
			.node_env
			.insert("LD_PRELOAD".to_owned(), "@manifest".to_owned());
	}

	/// The default arm's driver is told the node's process, so it ends when the node does
	/// instead of waiting out its cap.
	fn tell_the_driver_the_node(&mut self) {
		let roles = self.profile.default.roles.as_mut().unwrap();
		roles
			.drive
			.extend(["--node-pid", "{node_pid}"].map(str::to_owned));
	}

	fn default_plan(&self, change: impl FnOnce(&mut HelperPlan)) -> Pin {
		self.plan(false, change)
	}

	/// One arm's helper plan with a change, written beside the kit's and pinned.
	fn plan(&self, treatment: bool, change: impl FnOnce(&mut HelperPlan)) -> Pin {
		let mut plan = helper_plan(treatment);
		change(&mut plan);
		let role = if treatment { "treatment" } else { "default" };
		let path = self
			.dir
			.path()
			.join(format!("kit/plan-{role}-changed.json"));
		std::fs::write(&path, serde_json::to_vec(&plan).unwrap()).unwrap();
		pin(path)
	}
}

#[test]
fn a_helper_pair_runs_both_arms_in_their_groups_and_decides() {
	let mut kit = Kit::new("host-positive");
	// The live sampler, uncoordinated: ticks on their due times, samples as they come.
	let default = kit.plan(false, |plan| plan.asks_for_samples = false);
	let treatment = kit.plan(true, |plan| plan.asks_for_samples = false);
	kit.profile.default.pins.insert("plan".to_owned(), default);
	kit.profile
		.treatment
		.pins
		.insert("plan".to_owned(), treatment);
	kit.live_sampler = true;
	let outcome = kit.run();
	let gate = kit.json("gate.json");

	// Against the live sampler the raw timeline decides what the right outcome is. When the
	// machine left an arm's ticks without samples close enough, the runner must say exactly
	// that and nothing else may be wrong; when it did not, the pair must decide.
	let default_raw = RawCoverage::of(&kit.out().join("A"));
	if default_raw.short() {
		eprintln!("live sampler: the default arm's raw coverage is {default_raw}");
		kit.stopped(&outcome, 6, "gate");
		coverage_alone_stops_the_default_arm(&kit, &default_raw)
			.unwrap_or_else(|why| panic!("{why}\nraw {default_raw}\ngate {gate:#}"));
		let working = kit.json("A/working-data.json");
		assert_eq!(
			(&working["quiescent"], &working["left"]),
			(&json!(true), &json!([])),
			"{working:#}"
		);
		assert_eq!(kit.groups_left(), 0);
		return;
	}
	if kit.out().join("B/samples").exists() {
		let treatment_raw = RawCoverage::of(&kit.out().join("B"));
		if treatment_raw.short() {
			eprintln!("live sampler: the treatment arm's raw coverage is {treatment_raw}");
			// Both arms ran: the run completes, sealed, and the decision withholds itself
			// for the treatment arm's coverage and for nothing else.
			assert_eq!(outcome.exit_code, 0, "{}: {}", outcome.stage, outcome.why);
			verify_seal(&kit.out()).unwrap();
			coverage_alone_withholds_the_decision(&kit, &treatment_raw).unwrap_or_else(|why| {
				panic!(
					"{why}\nraw {treatment_raw}\ndecision {:#}",
					kit.json("decision.json")
				)
			});
			let working = kit.json("B/working-data.json");
			assert_eq!(
				(&working["quiescent"], &working["left"]),
				(&json!(true), &json!([])),
				"{working:#}"
			);
			assert_eq!(kit.groups_left(), 0);
			return;
		}
	}

	assert_eq!(
		outcome.exit_code,
		0,
		"{} at {}: {}\ngate {gate:#}\ndecision {:#}",
		outcome.exit_code,
		outcome.stage,
		outcome.why,
		read(&kit.out().join("decision.json")).unwrap_or_default(),
	);
	verify_seal(&kit.out()).unwrap();
	assert_eq!(gate["result"], "GO", "{gate:#}");
	assert_eq!(gate, kit.json("gate.recheck.json"));
	let decision = kit.json("decision.json");
	// Each arm's summary, computed from its sealed block and record, embeds the admission the
	// runner issued for it.
	for arm in ["default", "treatment"] {
		assert_eq!(
			decision["lifecycle"]["admissions"][arm]["pass"], true,
			"{decision:#}"
		);
	}
	assert_eq!(
		decision["outcome"], "FAVOURS FURTHER EVALUATION",
		"{decision:#}"
	);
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
	// The treatment arm's admission names the gate that admitted it.
	assert_eq!(
		kit.json("B/admitted.json")["gate_sha256"],
		Sha256Hex::of_file(&kit.out().join("gate.json"))
			.unwrap()
			.as_str()
	);

	for (letter, label, budget) in [
		("A", "helper-default", "None"),
		("B", "helper-treatment", BUDGET_TREATMENT),
	] {
		let file = |name: &str| kit.json(&format!("{letter}/{name}"));
		// Every role entered its own group, ran to its end and left nothing.
		let record = format!("cap-{label}/record");
		let roles = file(&format!("{record}/roles.json"));
		for role in ["node", "drive", "evaluate", "sampler"] {
			let role = &roles[role];
			assert_eq!(
				(
					&role["exit"],
					&role["entered"],
					&role["timed_out"],
					&role["processes_left"]
				),
				(&json!("exit=0"), &json!(true), &json!(false), &json!(0)),
				"{roles:#}"
			);
		}
		let groups = &file(&format!("{record}/record.json"))["groups"];
		let group = |role: &str| format!("{}/arms/{letter}-{role}", kit.host.kit_cgroup);
		assert_eq!(
			groups,
			&json!({"node": group("node"), "support": group("support")})
		);
		let cleanup = file("cleanup.json");
		assert_eq!(
			(&cleanup["processes"], &cleanup["complete"]),
			(&json!(0), &json!(true)),
			"{cleanup:#}"
		);
		for role in ["node", "support", "sampler"] {
			assert_eq!(cleanup["groups"][role]["removed"], true, "{cleanup:#}");
		}
		verify_seal(&kit.out().join(letter).join(&record)).unwrap();
		verify_seal(&kit.out().join(letter).join("block")).unwrap();

		// The summary is of this arm, placed where the profile put it, from the runner's own
		// samples: the node's threads on the node's CPU and in the node's group.
		let summary = file("summary.json");
		// What the record says ran is what ran: each role executed the file its command pins,
		// and the node build was found running in the node's group.
		let executed = file(&format!("{record}/executed.json"));
		let node = &kit.profile.default.pins["node"].sha256;
		assert_eq!(
			(
				&executed["node_build"]["verified"],
				&executed["node_build"]["sha256"]
			),
			(&json!(true), &json!(node)),
			"{executed:#}"
		);
		for role in ["node", "drive", "evaluate"] {
			let role = &executed["roles"][role];
			assert_eq!(
				(&role["verified"], &role["executed"]),
				(&json!(true), &role["pinned"]),
				"{executed:#}"
			);
		}
		assert_eq!(&summary["node_binary_sha256"], node);
		assert_eq!(summary["evidence"]["treatment_and_roles_verified"], true);
		let placement = &summary["pair"]["placement_check"];
		assert_eq!(summary["storage_index_cache_budget"], budget, "{summary:#}");
		assert_eq!(summary["evidence"]["run_label"], label);
		assert_eq!(summary["pair"]["arm_cpus"], json!([16, 17, 18, 19]));
		assert_eq!(placement["bad_thread_masks"], json!([]), "{placement:#}");
		assert_eq!(placement["bad_cgroups"], json!([]), "{placement:#}");
		assert!(
			placement["node_threads_seen"].as_u64().unwrap() >= 1,
			"{placement:#}"
		);
		assert_eq!(
			placement["at_node_check"]["node_memory_max"],
			NODE_MEMORY_MAX.to_string()
		);

		// The reading is the fast-diagnostic one, over the measured window.
		let isolation = file("isolation.json");
		assert!(
			isolation["policy"]
				.as_str()
				.unwrap()
				.starts_with("fast-diagnostic"),
			"{isolation:#}"
		);
		assert_eq!(isolation["result"], CLEAR, "{isolation:#}");
	}
	assert_eq!(kit.groups_left(), 0);
}

/// A default arm that passes the predicate leaves nothing for a treatment to improve: the gate
/// stops the pair, and no treatment arm is admitted, started or given a group.
#[test]
fn a_default_arm_that_does_not_fail_the_predicate_stops_before_the_treatment_arm() {
	let mut kit = Kit::new("host-stop");
	let plan = kit.default_plan(|plan| plan.rss_step_kib = 100.0);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	let outcome = kit.run();
	kit.stopped(&outcome, 6, "gate");
	let gate = kit.json("gate.json");
	assert_eq!(gate["result"], "STOP");
	assert_eq!(gate["failing"], json!(["G5_margin"]), "{gate:#}");
	assert_eq!(gate["conditions"]["cleanup"]["pass"], true, "{gate:#}");
	assert_eq!(kit.json("A/summary.json")["verdict"], "PASS");
	assert_eq!(kit.events().last().map(String::as_str), Some("sealed"));
	assert_eq!(kit.groups_left(), 0);
}

/// A driver that outlives the arm's wall cap is killed with everything in its group; the arm
/// ends with a recorded failure and its groups are still emptied and removed.
#[test]
fn a_driver_past_the_wall_cap_is_killed_and_the_pair_stops_at_the_default_arm() {
	let mut kit = Kit::new("host-cap");
	let plan = kit.default_plan(|plan| plan.driver_hangs = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.profile.default.wall_cap_secs = 1;
	let outcome = kit.run();
	kit.stopped(&outcome, 5, "default");
	assert!(
		outcome.why.contains("driver: it outlived its cap"),
		"{}",
		outcome.why
	);
	let roles = kit.json("A/cap-helper-default/record/roles.json");
	assert_eq!(roles["drive"]["timed_out"], true, "{roles:#}");
	assert_eq!(roles["node"]["exit"], "exit=0", "{roles:#}");
	let cleanup = kit.json("A/cleanup.json");
	assert_eq!(
		(&cleanup["processes"], &cleanup["complete"]),
		(&json!(0), &json!(true)),
		"{cleanup:#}"
	);
	assert_eq!(kit.groups_left(), 0);
}

/// A node that leaves a process behind when it stops: the process is found in the node's
/// group, recorded and killed, and the arm does not count as ended cleanly.
#[test]
fn a_process_the_node_leaves_behind_is_recorded_and_killed() {
	let mut kit = Kit::new("host-leftover");
	let plan = kit.default_plan(|plan| plan.node_leaves_a_child = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	let outcome = kit.run();
	kit.stopped(&outcome, 5, "default");
	let roles = kit.json("A/cap-helper-default/record/roles.json");
	assert!(
		outcome
			.why
			.contains("node: it left processes in its group, which were killed"),
		"{}",
		outcome.why
	);
	assert_eq!(
		(
			&roles["node"]["timed_out"],
			&roles["node"]["processes_left"]
		),
		(&json!(false), &json!(0)),
		"{roles:#}"
	);
	assert!(
		roles["node"]["kill"]
			.as_str()
			.unwrap()
			.contains("was written"),
		"{roles:#}"
	);
	assert_eq!(kit.groups_left(), 0);
}

/// A file a role leaves in its scratch directory is counted by the arm's census, and the gate
/// stops the pair on cleanup alone.
#[test]
fn scratch_a_role_leaves_behind_fails_cleanup_and_stops_before_the_treatment_arm() {
	let mut kit = Kit::new("host-scratch");
	let plan = kit.default_plan(|plan| plan.node_leaves_scratch = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	let outcome = kit.run();
	kit.stopped(&outcome, 6, "gate");
	assert_eq!(kit.json("gate.json")["failing"], json!(["cleanup"]));
	let cleanup = kit.json("A/cleanup.json");
	assert_eq!(
		(
			&cleanup["processes"],
			&cleanup["scratch"],
			&cleanup["complete"]
		),
		(&json!(0), &json!(1), &json!(true)),
		"{cleanup:#}"
	);
	assert_eq!(kit.groups_left(), 0);
}

/// A profile that declares one file as the node build while the node role runs another: no
/// process in the node's group runs the declared build, so the arm is not released and the
/// pair ends before anything could be attributed to that build.
#[test]
fn a_node_build_that_is_not_what_the_node_role_runs_is_not_released() {
	let mut kit = Kit::new("host-identity");
	let declared = kit.dir.path().join("kit/declared-node");
	std::fs::write(&declared, "a node build nothing runs\n").unwrap();
	let declared = pin(declared);
	kit.profile.default.identity.node_binary_sha256 = declared.sha256.clone();
	kit.profile
		.default
		.pins
		.insert("node".to_owned(), declared.clone());
	kit.profile.default.roles.as_mut().unwrap().node[0] = "@support".to_owned();
	let outcome = kit.run();
	kit.stopped(&outcome, 4, "default");
	assert!(
		outcome
			.why
			.contains("no process in the node's group runs the pinned node build"),
		"{}",
		outcome.why
	);
	assert!(
		outcome.why.contains(&declared.sha256[..12]),
		"{}",
		outcome.why
	);
	let arm = kit.out().join("A");
	assert!(arm.join("abort").exists() && !arm.join("release").exists());
	// An arm that was never released still leaves its census: its groups were emptied and
	// removed, and that is on record.
	let cleanup = kit.json("A/cleanup.json");
	assert_eq!(
		(&cleanup["processes"], &cleanup["complete"]),
		(&json!(0), &json!(true)),
		"{cleanup:#}"
	);
	assert!(!arm.join("summary.json").exists());
	assert!(!kit.out().join("decision.json").exists());
	assert_eq!(kit.groups_left(), 0);
}

/// The treatment arm's census is read before the comparison stands. Scratch that only the
/// treatment arm leaves behind does not stop the run (both arms ran), and the question's own
/// answer is kept, but the pair's decision is INCONCLUSIVE and says why.
#[test]
fn scratch_the_treatment_arm_leaves_behind_makes_the_decision_inconclusive() {
	let mut kit = Kit::new("host-treatment-scratch");
	let plan = kit.plan(true, |plan| plan.node_leaves_scratch = true);
	kit.profile.treatment.pins.insert("plan".to_owned(), plan);
	let outcome = kit.run();
	assert_eq!(outcome.exit_code, 0, "{} {}", outcome.stage, outcome.why);
	verify_seal(&kit.out()).unwrap();
	let cleanup = kit.json("B/cleanup.json");
	assert_eq!(
		(
			&cleanup["processes"],
			&cleanup["scratch"],
			&cleanup["complete"]
		),
		(&json!(0), &json!(1), &json!(true)),
		"{cleanup:#}"
	);
	let decision = kit.json("decision.json");
	assert_eq!(decision["outcome"], "INCONCLUSIVE", "{decision:#}");
	assert_eq!(decision["question_outcome"], "FAVOURS FURTHER EVALUATION");
	assert_eq!(decision["checks"]["treatment_cleanup"], false);
	assert!(
		decision["failed_checks"]
			.as_array()
			.unwrap()
			.contains(&json!("treatment_cleanup"))
	);
	let why = decision["why"].as_str().unwrap();
	assert!(
		why.starts_with("treatment cleanup: ") && why.contains("scratch 1"),
		"{why}"
	);
	assert_eq!(decision["lifecycle"]["treatment_cleanup"]["pass"], false);
	assert!(outcome.why.contains("INCONCLUSIVE"), "{}", outcome.why);
	assert_eq!(kit.groups_left(), 0);
}

/// A node that never reports ready: nothing is released, the arm is an abort, and its groups
/// are emptied and removed.
#[test]
fn a_node_that_is_never_ready_aborts_the_arm_before_its_release() {
	let mut kit = Kit::new("host-not-ready");
	let plan = kit.default_plan(|plan| plan.node_never_ready = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.profile.host.as_mut().unwrap().node_ready_timeout_ms = 300;
	let outcome = kit.run();
	kit.stopped(&outcome, 4, "default");
	assert!(
		outcome.why.contains("not ready within 300 ms"),
		"{}",
		outcome.why
	);
	let arm = kit.out().join("A");
	assert!(arm.join("abort").exists());
	// An arm that was never released still leaves its census: its groups were emptied and
	// removed, and that is on record.
	let cleanup = kit.json("A/cleanup.json");
	assert_eq!(
		(&cleanup["processes"], &cleanup["complete"]),
		(&json!(0), &json!(true)),
		"{cleanup:#}"
	);
	assert!(!arm.join("release").exists() && !arm.join("helper-default.started").exists());
	assert!(!kit.events().iter().any(|event| event == "started:default"));
	assert_eq!(kit.groups_left(), 0);
}

/// A build by the same user outside the kit that writes during the measured window is
/// measured interference under the fast-diagnostic policy too: the reading is not clear, and
/// the pair stops before the treatment arm.
#[test]
fn a_build_outside_the_kit_that_writes_in_the_window_stops_before_the_treatment_arm() {
	let kit = Kit::new("host-build");
	kit.host.show_outside_process(4_000_001, "rustc", true);
	let outcome = kit.run();
	kit.stopped(&outcome, 6, "gate");
	assert_eq!(kit.json("gate.json")["failing"], json!(["isolation"]));
	let reading = kit.json("A/isolation.json");
	assert_eq!(reading["result"], "UNVERIFIED", "{:#}", reading["reasons"]);
	let reasons = reading["reasons"].as_array().unwrap();
	assert_eq!(reasons.len(), 1, "{reasons:?}");
	assert!(
		reasons[0].as_str().unwrap().contains("rustc[4000001]"),
		"{reasons:?}"
	);
	assert_eq!(kit.groups_left(), 0);
}

/// Another look at the host while the default arm runs, by a process of the same user that
/// is no build and does no I/O in the measured window: the frozen rule names it, the
/// fast-diagnostic policy records it as background, and the pair goes on to its decision.
#[test]
fn a_look_from_outside_the_kit_mid_arm_is_recorded_as_background_and_the_pair_decides() {
	let mut kit = Kit::new("host-look");
	// The default arm's node holds four ticks into its measured interval. The look begins
	// while it holds and is in the imitation's process list before it goes on, so the look
	// falls between two samples of the window however the machine paces the test.
	let plan = kit.default_plan(|plan| plan.holds_before_tick = Some(8));
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	let (holding, release) = (kit.out().join("A/hold"), kit.out().join("A/hold.release"));
	let shown = kit.host.roots.proc.join("4000002");
	let outcome = std::thread::scope(|scope| {
		scope.spawn(|| {
			let wait_for = |path: &Path| {
				let deadline = std::time::Instant::now() + std::time::Duration::from_secs(50);
				while !path.exists() && std::time::Instant::now() < deadline {
					std::thread::sleep(std::time::Duration::from_millis(1));
				}
				path.exists()
			};
			let held = wait_for(&holding);
			kit.host.show_outside_process(4_000_002, "ket-jobs", false);
			let listed = wait_for(&shown);
			std::fs::write(&release, b"").unwrap();
			assert!(held && listed, "held {held}, listed {listed}");
		});
		kit.run()
	});
	let reading = kit.json("A/isolation.json");
	assert_eq!(
		outcome.exit_code,
		0,
		"{} at {}: {}\n{:#}",
		outcome.exit_code,
		outcome.stage,
		outcome.why,
		json!([
			reading["reasons"],
			reading["background"],
			reading["own_processes"]
		])
	);
	assert_eq!(reading["result"], CLEAR);
	assert_eq!(reading["reasons"], json!([]));
	let named = |list: &Value| {
		list.as_array()
			.unwrap()
			.iter()
			.any(|reason| reason.as_str().unwrap().contains("ket-jobs[4000002]"))
	};
	assert!(
		named(&reading["frozen_rule_reasons"]) && named(&reading["background"]),
		"{:#}",
		json!([
			reading["frozen_rule_reasons"],
			reading["background"],
			reading["own_processes"]
		])
	);
	assert_eq!(
		kit.json("decision.json")["outcome"],
		"FAVOURS FURTHER EVALUATION"
	);
}

/// What the roles of a real node expect of their launcher, shown with helper roles: the block
/// names itself and carries the files the profile gives it; each role's output is one log in
/// the block; the driver is told the node's process; the evaluator finds how the roles ended
/// already written; a role inherits nothing of the runner's environment; and a directory a
/// role keeps in the block is counted, removed and never sealed.
#[test]
fn the_block_carries_what_the_roles_read_and_none_of_their_working_data() {
	let mut kit = Kit::new("host-block");
	let plan = kit.default_plan(|plan| plan.node_keeps_working_data = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	for arm in [&mut kit.profile.default, &mut kit.profile.treatment] {
		let roles = arm.roles.as_mut().unwrap();
		roles
			.drive
			.extend(["--node-pid", "{node_pid}"].map(str::to_owned));
		roles.block_files.insert(
			"expected-authority.json".to_owned(),
			json!({"authority": "parent_decisions"}),
		);
	}
	// The default arm shows all of it; its gate says GO and the run ends there.
	let outcome = kit.run_default_arm();
	kit.stopped(&outcome, 10, "gate");

	let block = kit.out().join("A/block");
	let file = |name: &str| read(&block.join(name)).unwrap();
	let serial = kit.json("result.json")["serial_id"]
		.as_str()
		.unwrap()
		.to_owned();
	let block_id = format!("helper-default-{serial}");
	assert_eq!(file("block-id.json"), json!({"block_id": block_id}));
	assert_eq!(
		file("expected-authority.json"),
		json!({"authority": "parent_decisions"})
	);
	// How the roles ended, for the evaluator: written before it started, since its verdict
	// carries it.
	let process = file("process.json");
	assert_eq!(process["block_id"], block_id.as_str(), "{process:#}");
	assert_eq!(
		process["manifest_sha256"],
		kit.profile.default.pins["manifest"].sha256.as_str()
	);
	assert_eq!(
		(
			&process["drive_exit_code"],
			&process["node_exit_code"],
			&process["node_stop"],
			&process["drive_timed_out"],
			&process["driver_deadline_secs"],
		),
		(
			&json!(0),
			&json!(0),
			&json!("stop-file"),
			&json!(false),
			&json!(20)
		),
		"{process:#}"
	);
	assert!(
		process["node_pid_start_time"].as_u64().unwrap() > 0,
		"{process:#}"
	);
	assert_eq!(file("verdict.json")["detail"]["process"], process);
	// The driver was told the process the runner started as the node.
	assert_eq!(file("driver.json")["node_pid"], process["node_pid"]);
	// Each role's output is its log in the block.
	let log = std::fs::read_to_string(block.join("node.log")).unwrap();
	assert!(
		log.contains("storage index database opened branch=\"fresh\" cache_budget_bytes=None"),
		"{log}"
	);
	assert!(block.join("drive.log").exists() && block.join("evaluate.log").exists());
	// No role got a variable of the process that ran the pair, which has others.
	assert!(std::env::vars_os().any(|(name, _)| name != "PATH" && name != "TMPDIR"));
	let record = kit.out().join("A/cap-helper-default/record");
	let executed = read(&record.join("executed.json")).unwrap();
	for role in ["node", "drive", "evaluate"] {
		assert_eq!(
			executed["roles"][role]["environment"],
			json!(["PATH", "TMPDIR"]),
			"{executed:#}"
		);
	}
	assert_eq!(executed["node_build"]["loaded"], json!([]));
	// The node's directory is gone from the block, on record, and the seal lists files only.
	assert!(!block.join("store").exists());
	assert_eq!(
		read(&record.join("working-data.json")).unwrap()["removed"],
		json!([{"directory": "store", "files": 1, "bytes": 12}])
	);
	verify_seal(&block).unwrap();
	verify_seal(&record).unwrap();
	assert_eq!(kit.groups_left(), 0);
}

/// A library found on this machine that the runner itself does not load.
fn spare_library() -> Option<PathBuf> {
	[
		"/lib/x86_64-linux-gnu/libutil.so.1",
		"/usr/lib/x86_64-linux-gnu/libutil.so.1",
		"/lib/aarch64-linux-gnu/libutil.so.1",
		"/usr/lib/aarch64-linux-gnu/libutil.so.1",
		"/lib64/libutil.so.1",
		"/usr/lib64/libutil.so.1",
	]
	.iter()
	.filter_map(|path| Path::new(path).canonicalize().ok())
	.next()
}

/// A treatment that is a variable of the node's alone, naming a pinned file: the node is
/// executed with it and is found with the file loaded; the other roles are executed without
/// it.
#[test]
fn a_file_the_nodes_environment_names_is_loaded_in_the_node_and_given_to_no_other_role() {
	let Some(library) = spare_library() else {
		eprintln!("no spare library on this machine: the loaded-file check was not run");
		return;
	};
	let mut kit = Kit::new("host-preload");
	let library = pin(library);
	for arm in [&mut kit.profile.default, &mut kit.profile.treatment] {
		arm.pins.insert("preload".to_owned(), library.clone());
		let roles = arm.roles.as_mut().unwrap();
		roles
			.node_env
			.insert("LD_PRELOAD".to_owned(), "@preload".to_owned());
		roles
			.node_env
			.insert("HELPER_OPTION".to_owned(), "0".to_owned());
	}
	let outcome = kit.run_default_arm();
	kit.stopped(&outcome, 10, "gate");
	{
		let executed = kit.json("A/cap-helper-default/record/executed.json");
		assert_eq!(
			executed["roles"]["node"]["environment"],
			json!(["HELPER_OPTION", "LD_PRELOAD", "PATH", "TMPDIR"]),
			"{executed:#}"
		);
		for role in ["drive", "evaluate"] {
			assert_eq!(
				executed["roles"][role]["environment"],
				json!(["PATH", "TMPDIR"]),
				"{executed:#}"
			);
		}
		assert_eq!(
			executed["node_build"]["loaded"],
			json!([{
				"variable": "LD_PRELOAD",
				"pin": "preload",
				"path": library.path.display().to_string(),
				"sha256": library.sha256,
			}]),
			"{executed:#}"
		);
	}
}

/// A preload the loader did not take leaves a node that runs, reports ready and is not the
/// arm's treatment. The arm is not released.
#[test]
fn a_node_that_has_not_loaded_the_file_its_environment_names_is_not_released() {
	let mut kit = Kit::new("host-not-loaded");
	// Not a library: the loader says so on the node's log and goes on without it.
	let roles = kit.profile.default.roles.as_mut().unwrap();
	roles
		.node_env
		.insert("LD_PRELOAD".to_owned(), "@manifest".to_owned());
	let outcome = kit.run();
	kit.stopped(&outcome, 4, "default");
	assert!(
		outcome.why.contains("LD_PRELOAD") && outcome.why.contains("has not loaded that file"),
		"{}",
		outcome.why
	);
	let arm = kit.out().join("A");
	assert!(arm.join("abort").exists() && !arm.join("release").exists());
	let cleanup = kit.json("A/cleanup.json");
	assert_eq!(
		(&cleanup["processes"], &cleanup["complete"]),
		(&json!(0), &json!(true)),
		"{cleanup:#}"
	);
	assert_eq!(kit.groups_left(), 0);
}

/// What a profile cannot say about a host arm's roles.
#[test]
fn a_profile_cannot_name_an_unpinned_file_a_runner_file_or_the_nodes_process_too_early() {
	let kit = Kit::new("host-profile");
	let refused = |change: &dyn Fn(&mut Roles)| {
		let mut profile = kit.profile.clone();
		change(profile.default.roles.as_mut().unwrap());
		profile.check().unwrap_err()
	};
	let why = refused(&|roles| {
		roles
			.node_env
			.insert("LD_PRELOAD".to_owned(), "@nothing".to_owned());
	});
	assert!(why.contains("names an unpinned file \"nothing\""), "{why}");
	let why = refused(&|roles| {
		roles.node_env.insert("PATH".to_owned(), "/tmp".to_owned());
	});
	assert!(why.contains("PATH is set by the runner"), "{why}");
	let why = refused(&|roles| {
		roles.node_env.insert("A=B".to_owned(), "1".to_owned());
	});
	assert!(why.contains("is not a variable's name"), "{why}");
	// A block file is an input of the launcher's namespace: never a file a role signals with
	// (the node's ready file releases the driver), a piece of evidence, a seal, one of the
	// runner's own files, or a path.
	for name in [
		"node-ready.json",
		"verdict.json",
		"SHA256SUMS",
		"observations.jsonl",
		"process.json",
		"block-id.json",
		"expected-pair.json",
		"expected-.json",
		"expected-Authority.json",
		"control/expected-request.json",
		"../expected-authority.json",
		"stop",
	] {
		let why = refused(&|roles| {
			roles.block_files.insert(name.to_owned(), json!({}));
		});
		assert!(
			why.contains(&format!("block_files: {name:?} is not an input")),
			"{name}: {why}"
		);
	}
	let mut accepted = kit.profile.clone();
	let roles = accepted.default.roles.as_mut().unwrap();
	roles
		.block_files
		.insert("expected-authority.json".to_owned(), json!({}));
	accepted.check().unwrap();
	let why = refused(&|roles| roles.node.push("{node_pid}".to_owned()));
	assert!(
		why.contains("only the drive command can name {node_pid}"),
		"{why}"
	);
}

/// The runner's own process is kept on the CPUs the profile names for it, as the kernel
/// reports them back; a placement that did not take effect is an error, not a request.
#[test]
fn the_runners_own_placement_is_read_back() {
	let kit = Kit::new("host-runner-cpus");
	let tree = Delegated::adopt_scope(
		FakeKernel {
			faults: Faults::default(),
		},
		&kit.host.scope,
		std::process::id(),
	)
	.unwrap();
	tree.place_runner("17-19").unwrap();
	let effective =
		std::fs::read_to_string(kit.host.scope.join("runner/cpuset.cpus.effective")).unwrap();
	assert_eq!(effective.trim(), "17-19");
	tree.close().unwrap();

	let kit = Kit::new("host-runner-cpus-refused");
	let tree = Delegated::adopt_scope(
		FakeKernel {
			faults: Faults {
				cpuset_does_not_take_effect: true,
				..Faults::default()
			},
		},
		&kit.host.scope,
		std::process::id(),
	)
	.unwrap();
	let why = tree.place_runner("17-19").unwrap_err();
	assert!(
		why.contains("the runner's cpuset.cpus.effective is") && why.contains("\"17-19\""),
		"{why}"
	);
	tree.close().unwrap();
}

/// The same limit with host arms, on a pair whose gate says GO: the treatment arm gets no
/// admission, no group and no process.
#[test]
fn a_host_run_limited_to_the_default_arm_makes_no_treatment_group_on_a_go() {
	let kit = Kit::new("host-limited");
	let outcome = kit.run_default_arm();
	kit.stopped(&outcome, 10, "gate");
	let gate = kit.json("gate.json");
	assert_eq!(gate["result"], "GO", "{gate:#}");
	assert_eq!(kit.json("result.json")["gate"], "GO");
	assert_eq!(kit.json("result.json")["extent"], "default-arm-only");
	// The default arm itself ran whole, and nothing of a second arm was ever made.
	assert_eq!(kit.json("A/summary.json")["verdict"], "FAIL");
	assert!(kit.out().join("A/release").exists());
	assert!(!kit.out().join("decision.json").exists());
	assert_eq!(kit.groups_left(), 0);
}

/// A node that made its working data, reported ready, and was then found without the file its
/// environment names (so it had certainly made its directory): the arm aborts, and its
/// working data is still taken out of the block and recorded, so the run's seal lists none of
/// it. The abort's own reason and the arm's census are kept.
#[test]
fn working_data_of_an_arm_that_aborts_is_removed_and_is_not_in_the_seal() {
	let mut kit = Kit::new("host-abort-working-data");
	let plan = kit.default_plan(|plan| plan.node_keeps_working_data = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.refuse_the_nodes_preload();
	let outcome = kit.run();
	kit.stopped(&outcome, 4, "default");
	assert!(
		outcome.why.contains("has not loaded that file"),
		"{}",
		outcome.why
	);
	let arm = kit.out().join("A");
	assert!(arm.join("abort").exists() && !arm.join("release").exists());
	assert!(!arm.join("block/store").exists());
	let working = kit.json("A/working-data.json");
	assert_eq!(
		working["removed"],
		json!([{"directory": "store", "files": 1, "bytes": 12}]),
		"{working:#}"
	);
	assert_eq!(
		(&working["moved_aside"], &working["left"]),
		(&json!([]), &json!([]))
	);
	let cleanup = kit.json("A/cleanup.json");
	assert_eq!(
		(&cleanup["processes"], &cleanup["complete"]),
		(&json!(0), &json!(true)),
		"{cleanup:#}"
	);
	// The seal of the run verifies and names nothing of the store.
	verify_seal(&kit.out()).unwrap();
	let seal = std::fs::read_to_string(kit.out().join("SHA256SUMS")).unwrap();
	assert!(!seal.contains("store"), "{seal}");
	assert_eq!(kit.json("result.json")["seal"], "sealed");
	assert_eq!(kit.groups_left(), 0);
}

/// Working data that cannot be removed is moved out of the evidence, beside the run's
/// directory, where no seal reaches; the arm's own end and the run's seal are unchanged.
#[test]
fn working_data_that_cannot_be_removed_is_moved_out_of_the_evidence() {
	use std::os::unix::fs::PermissionsExt;
	let mut kit = Kit::new("host-locked-working-data");
	let plan = kit.default_plan(|plan| plan.node_locks_working_data = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.refuse_the_nodes_preload();
	let outcome = kit.run();
	let aside = kit.dir.path().join("run.unsealed/A/store");
	// Whatever is asserted below, the scratch directory must be removable afterwards.
	let unlock =
		std::fs::set_permissions(aside.join("locked"), std::fs::Permissions::from_mode(0o755));
	kit.stopped(&outcome, 4, "default");
	unlock.unwrap();
	assert!(!kit.out().join("A/block/store").exists());
	assert_eq!(std::fs::read(aside.join("locked/data")).unwrap(), b"locked");
	let working = kit.json("A/working-data.json");
	assert_eq!(
		(&working["removed"], &working["left"]),
		(&json!([]), &json!([])),
		"{working:#}"
	);
	let moved = &working["moved_aside"][0];
	assert_eq!(moved["directory"], "store", "{working:#}");
	assert_eq!(moved["to"], aside.display().to_string(), "{working:#}");
	assert!(moved["not_removed"].is_string(), "{working:#}");
	verify_seal(&kit.out()).unwrap();
	assert_eq!(kit.json("result.json")["seal"], "sealed");
}

/// Working data that can be neither removed nor moved stays where it is, and then nothing
/// around it is sealed: the arm's end names it, the receipt says the seal was refused and
/// why, and the run's directory has no seal that would list it.
#[test]
fn working_data_that_cannot_be_disposed_of_refuses_the_seal() {
	use std::os::unix::fs::PermissionsExt;
	let mut kit = Kit::new("host-undisposed-working-data");
	let plan = kit.default_plan(|plan| plan.node_locks_working_data = true);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.refuse_the_nodes_preload();
	// The place beside the run where it would be moved cannot be made.
	std::fs::write(kit.dir.path().join("run.unsealed"), b"in the way").unwrap();
	let outcome = kit.run();
	let store = kit.out().join("A/block/store");
	let unlock =
		std::fs::set_permissions(store.join("locked"), std::fs::Permissions::from_mode(0o755));
	// The arm's own end is kept, with what could not be done after it.
	assert_eq!(
		(outcome.exit_code, outcome.stage),
		(4, "default"),
		"{}",
		outcome.why
	);
	assert!(
		outcome.why.contains("has not loaded that file")
			&& outcome
				.why
				.contains("working data could not be taken out of the block"),
		"{}",
		outcome.why
	);
	unlock.unwrap();
	let working = kit.json("A/working-data.json");
	assert_eq!(working["left"][0]["directory"], "store", "{working:#}");
	assert_eq!(
		(&working["removed"], &working["moved_aside"]),
		(&json!([]), &json!([]))
	);
	let receipt = kit.json("result.json");
	assert_eq!(receipt["launcher_exit"], 4, "{receipt:#}");
	assert_eq!(
		receipt["seal"],
		json!({
			"refused": "an arm's working data is left in its block, or its groups were not shown quiescent",
			"left": ["A/block/store", "A: its record lists working data left in the block"],
		}),
		"{receipt:#}"
	);
	assert!(!kit.out().join("SHA256SUMS").exists());
	assert!(!kit.out().join("A/block/SHA256SUMS").exists());
	assert_eq!(
		kit.events().last().map(String::as_str),
		Some("seal_refused")
	);
	assert!(!kit.out().join("B").exists());
	assert_eq!(kit.groups_left(), 0);
}

/// Host arms after each of which something happens to the arm's directory, as if a file of
/// it went missing between the arm's end and the run's seal.
struct Then(HostArms<FakeKernel>, fn(&Path));

impl ArmHost for Then {
	fn run_arm(
		&mut self,
		call: &ArmCall<'_>,
		events: &mut nilket_experiment::evidence::Events,
	) -> Result<ArmOutcome, String> {
		let ended = self.0.run_arm(call, events);
		(self.1)(call.admission.dir());
		ended
	}
}

/// A pair whose default arm's teardown cannot be completed: the node leaves a process behind
/// and the group's kill switch is refused, so the node's group can be neither emptied nor
/// removed. `then` is done to the arm's directory after the arm has ended. What the node
/// left is stopped here, by its process id, before anything is asserted.
fn failed_teardown(name: &str, then: Option<fn(&Path)>) -> (Kit, PairOutcome) {
	let mut kit = Kit::new(name);
	let plan = kit.default_plan(|plan| {
		plan.node_leaves_a_child = true;
		plan.node_keeps_working_data = true;
	});
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.profile.host.as_mut().unwrap().kill_wait_ms = 300;
	let tree = Delegated::adopt_scope(
		FakeKernel {
			faults: Faults {
				kill_refused: true,
				samples_on_request: true,
				..Faults::default()
			},
		},
		&kit.host.scope,
		std::process::id(),
	)
	.unwrap();
	let arms = HostArms {
		tree,
		kit_cgroup: kit.host.kit_cgroup.clone(),
		kit_session: None,
		uid: kit.host.uid,
	};
	let run = |arms: &mut dyn ArmHost| {
		run_pair_to(
			&kit.profile,
			&kit.out(),
			false,
			Path::new(RUNNER),
			arms,
			Extent::Pair,
		)
		.unwrap()
	};
	let outcome = match then {
		Some(then) => run(&mut Then(arms, then)),
		None => {
			let mut arms = arms;
			run(&mut arms)
		}
	};
	let survivors = support::group_members(&kit.host.scope.join("arms/A-node"));
	for pid in &survivors {
		let _ = std::process::Command::new("kill")
			.args(["-KILL", &pid.to_string()])
			.status();
	}
	assert_eq!(survivors.len(), 1, "{survivors:?}");
	(kit, outcome)
}

/// A teardown that cannot be completed. Nothing shows that the arm has stopped writing, so
/// its working data is not touched, its block is not sealed and the run is not sealed; the
/// arm's own end is kept in the reason.
#[test]
fn a_teardown_that_cannot_show_the_groups_empty_touches_nothing_and_refuses_the_seal() {
	let (kit, outcome) = failed_teardown("host-failed-teardown", None);

	// The arm's own end is in the reason, with what could not be shown after it.
	assert!(
		outcome.why.contains("node: its group could not be emptied")
			&& outcome
				.why
				.contains("the arm's groups were not shown empty and removed"),
		"{} at {}: {}",
		outcome.exit_code,
		outcome.stage,
		outcome.why
	);
	assert_ne!(outcome.exit_code, 0);
	// Nothing of the working data was touched, and the record says why.
	assert_eq!(
		std::fs::read(kit.out().join("A/block/store/data")).unwrap(),
		b"working data"
	);
	let working = kit.json("A/working-data.json");
	assert_eq!(working["quiescent"], false, "{working:#}");
	assert_eq!(working["left"][0]["directory"], "store", "{working:#}");
	assert_eq!(
		(&working["removed"], &working["moved_aside"]),
		(&json!([]), &json!([]))
	);
	let cleanup = kit.json("A/cleanup.json");
	assert_eq!(cleanup["complete"], false, "{cleanup:#}");
	// No seal anywhere, and the receipt says which arm and why.
	assert!(!kit.out().join("SHA256SUMS").exists());
	assert!(!kit.out().join("A/block/SHA256SUMS").exists());
	let receipt = kit.json("result.json");
	let left = receipt["seal"]["left"].to_string();
	assert!(
		left.contains("A/block/store")
			&& left.contains("A: its groups were not shown empty and removed"),
		"{receipt:#}"
	);
	assert_eq!(
		kit.events().last().map(String::as_str),
		Some("seal_refused")
	);
	assert!(!kit.out().join("B").exists());
}

/// The deliberate missing-coverage case, against the live sampler: a sampler that writes a
/// line only every four ticks leaves most free-running ticks without a sample close enough,
/// and the runner says so. The default arm's reading is not adequate and the pair stops
/// before the treatment arm.
#[test]
fn a_sampler_too_slow_for_free_running_ticks_loses_coverage_and_stops_the_pair() {
	let mut kit = Kit::new("host-uncovered");
	// Free-running: the node does not ask, the sampler paces itself.
	let plan = kit.default_plan(|plan| plan.asks_for_samples = false);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.live_sampler = true;
	kit.profile.host.as_mut().unwrap().sample_interval_ms = 400;
	let outcome = kit.run_default_arm();
	kit.stopped(&outcome, 6, "gate");
	let gate = kit.json("gate.json");
	let failing = gate["failing"].to_string();
	assert!(
		failing.contains("isolation") && failing.contains("G2_measurement"),
		"{gate:#}"
	);
	let reading = kit.json("A/isolation.json");
	assert_eq!(reading["result"], "UNVERIFIED", "{reading:#}");
	assert!(
		reading["reasons"].to_string().contains("coverage"),
		"{reading:#}"
	);
}

/// The same kit with its samples taken on the node's request instead: each tick has a sample
/// of its own, stamped on the node's clock a millisecond before it, so every interval is
/// covered whatever pace the sampler is given and however the two processes are scheduled,
/// and the arm's gate says GO. This is what the tests about cleanup and classification rely
/// on. Only the imitation's backend can ask the runner for it; no profile can.
#[test]
fn samples_taken_on_the_nodes_request_cover_every_tick_whatever_the_samplers_pace() {
	let mut kit = Kit::new("host-coordinated");
	kit.profile.host.as_mut().unwrap().sample_interval_ms = 400;
	let outcome = kit.run_default_arm();
	let gate = kit.json("gate.json");
	assert_eq!(gate["result"], "GO", "{gate:#}");
	kit.stopped(&outcome, 10, "gate");
	let reading = kit.json("A/isolation.json");
	assert_eq!(reading["result"], CLEAR, "{reading:#}");
	assert_eq!(reading["reasons"], json!([]), "{reading:#}");
}

/// The same failed teardown, and then the arm's block is gone before the run is sealed. The
/// arm's record of the failure still refuses the seal: a block that is no longer there does
/// not take back that its arm was never shown to have stopped.
#[test]
fn a_failed_teardown_on_record_refuses_the_seal_even_when_the_block_is_gone() {
	let (kit, outcome) = failed_teardown(
		"host-failed-teardown-no-block",
		Some(|arm| {
			std::fs::remove_dir_all(arm.join("block")).unwrap();
		}),
	);
	assert_ne!(outcome.exit_code, 0);
	assert!(
		outcome
			.why
			.contains("the arm's groups were not shown empty and removed"),
		"{}",
		outcome.why
	);
	assert!(!kit.out().join("A/block").exists());
	assert!(kit.out().join("A/admitted.json").exists());
	let working = kit.json("A/working-data.json");
	assert_eq!(working["quiescent"], false, "{working:#}");
	let receipt = kit.json("result.json");
	assert_eq!(
		receipt["seal"]["left"],
		json!([
			"A: its groups were not shown empty and removed",
			"A: its record lists working data left in the block",
		]),
		"{receipt:#}"
	);
	assert!(!kit.out().join("SHA256SUMS").exists());
	assert_eq!(
		kit.events().last().map(String::as_str),
		Some("seal_refused")
	);
	assert!(!kit.out().join("B").exists());
}

/// A fixture handshake that is never answered ends the node with an error that names it,
/// before the tick is written: here the node asks for a sample of a sampler that paces
/// itself and serves no request.
#[test]
fn a_sample_request_that_is_never_served_ends_the_node_and_names_the_request() {
	let mut kit = Kit::new("host-unserved");
	let plan = kit.default_plan(|plan| plan.handshake_timeout_ms = 300);
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.live_sampler = true;
	kit.tell_the_driver_the_node();
	let outcome = kit.run_default_arm();
	kit.stopped(&outcome, 5, "default");
	// The driver ended because the node did, not because a cap ran out.
	assert!(
		outcome.why.contains("driver: it ended with exit=2"),
		"{}",
		outcome.why
	);
	let log = std::fs::read_to_string(kit.out().join("A/block/node.log")).unwrap();
	assert!(
		log.contains("sample request 1 (for tick 0) was not served within 300 ms"),
		"{log}"
	);
	let roles = kit.json("A/cap-helper-default/record/roles.json");
	assert_eq!(roles["node"]["exit"], "exit=2", "{roles:#}");
	// No tick was written without its sample.
	let observations =
		std::fs::read_to_string(kit.out().join("A/block/observations.jsonl")).unwrap();
	assert!(
		!observations.contains("\"kind\":\"tick\""),
		"{observations}"
	);
	assert_eq!(kit.groups_left(), 0);
}

/// The same for a hold that nobody releases: the node ends naming the tick it held before,
/// and that tick is not written.
#[test]
fn a_hold_that_is_never_released_ends_the_node_and_names_the_tick() {
	let mut kit = Kit::new("host-unreleased");
	let plan = kit.default_plan(|plan| {
		plan.holds_before_tick = Some(2);
		plan.handshake_timeout_ms = 300;
	});
	kit.profile.default.pins.insert("plan".to_owned(), plan);
	kit.tell_the_driver_the_node();
	let outcome = kit.run_default_arm();
	kit.stopped(&outcome, 5, "default");
	assert!(
		outcome.why.contains("driver: it ended with exit=2"),
		"{}",
		outcome.why
	);
	let log = std::fs::read_to_string(kit.out().join("A/block/node.log")).unwrap();
	assert!(
		log.contains("the hold before tick 2 was not released within 300 ms"),
		"{log}"
	);
	let ticks: Vec<u64> = std::fs::read_to_string(kit.out().join("A/block/observations.jsonl"))
		.unwrap()
		.lines()
		.filter_map(|line| serde_json::from_str::<Value>(line).ok())
		.filter(|line| line["kind"] == "tick")
		.filter_map(|line| line["index"].as_u64())
		.collect();
	assert_eq!(ticks, [0, 1]);
	assert_eq!(kit.groups_left(), 0);
}

/// No profile can ask for the fixture's clock. The production commands refuse a host profile
/// that names it, with the host's roots left out and with them spelled out as the real ones,
/// before anything is created or started.
#[test]
fn no_profile_can_ask_for_samples_on_request_through_the_production_commands() {
	let kit = Kit::new("host-profile-clock");
	let written = kit.dir.path().join("profile.json");
	for roots in [
		Value::Null,
		json!({"cgroup": "/sys/fs/cgroup", "proc": "/proc", "sys": "/sys"}),
	] {
		let mut profile = serde_json::to_value(&kit.profile).unwrap();
		profile["host"]["roots"] = roots.clone();
		// The profile is one this runner takes as it is.
		std::fs::write(&written, profile.to_string()).unwrap();
		Profile::load(&written).unwrap();
		// And with the fixture's clock asked for, it is not a profile at all.
		profile["host"]["samples_on_request"] = json!(true);
		std::fs::write(&written, profile.to_string()).unwrap();
		let out = kit.dir.path().join("never");
		for arguments in [
			vec!["check-profile", "--profile", written.to_str().unwrap()],
			vec![
				"pair",
				"--profile",
				written.to_str().unwrap(),
				"--out",
				out.to_str().unwrap(),
			],
		] {
			let output = std::process::Command::new(RUNNER)
				.args(&arguments)
				.output()
				.unwrap();
			let said = String::from_utf8_lossy(&output.stderr);
			assert_eq!(output.status.code(), Some(2), "{arguments:?}: {said}");
			assert!(
				said.contains("unknown field `samples_on_request`"),
				"{arguments:?} with roots {roots}: {said}"
			);
		}
		assert!(!out.exists(), "the run's directory was created");
		assert!(!kit.host.scope.join("runner").exists());
	}
}

/// The same failed teardown, and then the arm's admission file is gone before the run is
/// sealed, with the failed record and the block still there. The runner admitted the arm and
/// knows it; the record says the teardown failed; the block still holds the directory. Any
/// one of these refuses the seal, and a missing marker clears none of them.
#[test]
fn a_failed_teardown_refuses_the_seal_even_when_the_admission_file_is_gone() {
	let (kit, outcome) = failed_teardown(
		"host-failed-teardown-no-admission",
		Some(|arm| {
			std::fs::remove_file(arm.join("admitted.json")).unwrap();
		}),
	);
	// The original failure of the teardown is what the run ended with.
	assert_ne!(outcome.exit_code, 0);
	assert!(
		outcome.why.contains("node: its group could not be emptied")
			&& outcome
				.why
				.contains("the arm's groups were not shown empty and removed"),
		"{}",
		outcome.why
	);
	assert!(!kit.out().join("A/admitted.json").exists());
	assert_eq!(
		std::fs::read(kit.out().join("A/block/store/data")).unwrap(),
		b"working data"
	);
	let working = kit.json("A/working-data.json");
	assert_eq!(working["quiescent"], false, "{working:#}");
	let receipt = kit.json("result.json");
	assert_eq!(
		receipt["seal"]["left"],
		json!([
			"A/block/store",
			"A: its groups were not shown empty and removed",
			"A: its record lists working data left in the block",
		]),
		"{receipt:#}"
	);
	// No seal anywhere: nothing inventories the store.
	assert!(!kit.out().join("SHA256SUMS").exists());
	assert!(!kit.out().join("A/block/SHA256SUMS").exists());
	assert_eq!(
		kit.events().last().map(String::as_str),
		Some("seal_refused")
	);
	assert!(!kit.out().join("B").exists());
}

/// The live pair's oracle, shown both ways on a default arm whose live sampler is paced just
/// past the proximity (a line every 125 ms against ticks every 100 ms), which leaves most
/// intervals without a sample pair whatever the machine does. Missing coverage alone is
/// accepted. The same arm with a manifest label that is not its profile's is stopped on the
/// same three conditions, and the oracle refuses it and names the label.
#[test]
fn the_live_pairs_oracle_accepts_missing_coverage_alone_and_refuses_an_accompanying_mismatch() {
	let uncovered = |name: &str, change: &dyn Fn(&mut Kit)| {
		let mut kit = Kit::new(name);
		let plan = kit.default_plan(|plan| plan.asks_for_samples = false);
		kit.profile.default.pins.insert("plan".to_owned(), plan);
		kit.live_sampler = true;
		kit.profile.host.as_mut().unwrap().sample_interval_ms = 125;
		change(&mut kit);
		let outcome = kit.run_default_arm();
		kit.stopped(&outcome, 6, "gate");
		let raw = RawCoverage::of(&kit.out().join("A"));
		assert!(raw.short(), "{raw}");
		let verdict = coverage_alone_stops_the_default_arm(&kit, &raw);
		(kit, verdict)
	};
	let (kit, alone) = uncovered("host-oracle-coverage", &|_| {});
	alone.unwrap_or_else(|why| panic!("{why}\n{:#}", kit.json("gate.json")));

	let (kit, mixed) = uncovered("host-oracle-mixed", &|kit| {
		kit.profile.default.identity.manifest_label = "wrong-manifest-label".to_owned();
	});
	// The gate stops on the same conditions as for coverage alone.
	assert_eq!(
		kit.json("gate.json")["failing"],
		json!(["G2_measurement", "identity", "isolation"])
	);
	let why = mixed.unwrap_err();
	assert!(
		why.contains("still does not bind to its profile") && why.contains("manifest"),
		"{why}"
	);
}
