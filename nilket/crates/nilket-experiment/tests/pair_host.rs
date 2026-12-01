//! One serial pair of host arms on an imitation host: helper roles in groups the runner owns,
//! sampled by the runner's sampler, through the same admission, gate and decision as any pair.

use std::path::{Path, PathBuf};

use nilket_experiment::cgroup::Delegated;
use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::evidence::{read_events, verify_seal};
use nilket_experiment::helper::HelperPlan;
use nilket_experiment::interference::InterferenceParams;
use nilket_experiment::json::read;
use nilket_experiment::pair::{HostArms, PairOutcome, run_pair_with};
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
				sample_interval_ms: 10,
				placement_every_samples: 1,
				node_ready_timeout_ms: 10_000,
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
		Self { host, dir, profile }
	}

	fn out(&self) -> PathBuf {
		self.dir.path().join("run")
	}

	fn run(&self) -> PairOutcome {
		self.run_on(Faults::default())
	}

	fn run_on(&self, faults: Faults) -> PairOutcome {
		let tree =
			Delegated::adopt_scope(FakeKernel { faults }, &self.host.scope, std::process::id())
				.unwrap();
		let mut arms = HostArms {
			tree,
			kit_cgroup: self.host.kit_cgroup.clone(),
			kit_session: None,
			uid: self.host.uid,
		};
		let outcome = run_pair_with(
			&self.profile,
			&self.out(),
			false,
			Path::new(RUNNER),
			&mut arms,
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
	let kit = Kit::new("host-positive");
	let outcome = kit.run();
	let gate = kit.json("gate.json");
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
	let kit = Kit::new("host-look");
	// The look begins once the default arm is four ticks into its measured interval.
	let observations = kit.out().join("A/block/observations.jsonl");
	let measuring = || {
		std::fs::read_to_string(&observations).is_ok_and(|text| {
			text.lines()
				.filter_map(|line| serde_json::from_str::<Value>(line).ok())
				.any(|line| line["kind"] == "tick" && line["index"].as_u64() >= Some(8))
		})
	};
	let outcome = std::thread::scope(|scope| {
		scope.spawn(|| {
			let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
			while !measuring() && std::time::Instant::now() < deadline {
				std::thread::sleep(std::time::Duration::from_millis(1));
			}
			kit.host.show_outside_process(4_000_002, "ket-jobs", false);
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
