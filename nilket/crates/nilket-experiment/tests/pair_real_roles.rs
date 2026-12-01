//! The pinned measurement roles themselves (`s7-measure node`, `drive`, `evaluate`) through the
//! runner, on an imitation host: real processes and a real block, imitation cgroup files.
//!
//! The roles are built elsewhere and are not part of this repository, so this runs only when
//! `NILKET_EXPERIMENT_REAL_ROLES` names a directory that holds them:
//! `<arm>/s7-measure` is the node build of the arm named by `NILKET_EXPERIMENT_REAL_ARM`
//! (`default` when not set) and `roles/s7-measure` the build the driver and the evaluator run.
//! `NILKET_EXPERIMENT_REAL_PRELOAD` names the library the node alone is started with, and
//! `NILKET_EXPERIMENT_REAL_BUDGET` what that node build reports as its cache budget (`None`
//! when not set). `NILKET_EXPERIMENT_REAL_MANIFEST` names a manifest of the roles to use in
//! place of this file's one-minute one (its warm-up and measured interval in whole ticks of
//! ten seconds), for rehearsing a profile's workload. `NILKET_EXPERIMENT_REAL_OUT` names a directory, which must not exist, to
//! keep the run's evidence in. Without the first variable the test says so and passes.

use std::path::{Path, PathBuf};

use nilket_experiment::cgroup::Delegated;
use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::evidence::verify_seal;
use nilket_experiment::interference::InterferenceParams;
use nilket_experiment::json::read;
use nilket_experiment::pair::{Extent, HostArms, run_pair_to};
use nilket_experiment::profile::{
	ArmIdentity, ArmKind, ArmProfile, Evaluation, FORMAT_VERSION, HostProfile, IsolationPolicy,
	NodeStop, Pin, Profile, RoleLimits, Roles, Shape, Timestamps,
};
use nilket_experiment::stub::{decision_params, gate_params};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

mod support;
use support::{
	FakeKernel, Faults, IMITATION_DISK, IMITATION_DISK_DEV, IMITATION_DM_NAME,
	IMITATION_DM_PARENT_DEV, ImitationHost,
};

const RUNNER: &str = env!("CARGO_BIN_EXE_nilket-experiment");
const NODE_MEMORY_MAX: u64 = 805_306_368;
const WARMUP_SECS: u64 = 20;
const MEASURED_SECS: u64 = 60;

/// The roles' manifest: the small-node diagnostic's, with a warm-up and a measured interval
/// of seconds and RSS windows that fit them.
fn manifest() -> Value {
	json!({
		"format_version": 1,
		"label": "DIAG",
		"scale_factor": 1.05,
		"target_rows_per_sec": 250,
		"batch_rows": 410,
		"max_in_flight": 4,
		"warmup_secs": WARMUP_SECS,
		"measured_secs": MEASURED_SECS,
		"tenant_id": 1,
		"node_id": 1,
		"slab_max_bytes": 4_194_304,
		"sweeper_scan_interval_ms": 1000,
		"sweeper_min_slab_bytes": 0,
		"cluster_retention_window_secs": 15,
		"tick_secs": 10,
		"tick_late_tolerance_ms": 2000,
		"tick_missing_tolerance": 0,
		"ack_timeout_secs": 30,
		"drain_timeout_secs": 120,
		"node_ready_timeout_secs": 180,
		"diagnostic_quiesce_secs": 10,
		"setup_timeout_secs": 120,
		"dataset_allowance_secs": 900,
		"node_shutdown_timeout_secs": 120,
		"phase_timing_allowance_ms": 2000,
		"rate_window_secs": 60,
		"rate_window_step_secs": 10,
		"rate_floor_fraction": 0.9,
		"rss_window_secs": 20,
		"rss_window_min_samples": 2,
		"rss_ratio_limit": 1.10,
		"lineage_quarter_cap": 262_144,
		"generation_observation": true,
		"write_stall_trace": true
	})
}

fn pin(path: PathBuf) -> Pin {
	Pin {
		sha256: Sha256Hex::of_file(&path).unwrap().as_str().to_owned(),
		path,
	}
}

fn words(words: &[&str]) -> Vec<String> {
	words.iter().map(|&word| word.to_owned()).collect()
}

#[test]
fn the_pinned_roles_run_through_the_runner_when_present() {
	let Some(roles_dir) = std::env::var_os("NILKET_EXPERIMENT_REAL_ROLES").map(PathBuf::from)
	else {
		eprintln!("NILKET_EXPERIMENT_REAL_ROLES is not set: the pinned roles were not run");
		return;
	};
	let arm_name =
		std::env::var("NILKET_EXPERIMENT_REAL_ARM").unwrap_or_else(|_| "default".to_owned());
	let budget =
		std::env::var("NILKET_EXPERIMENT_REAL_BUDGET").unwrap_or_else(|_| "None".to_owned());
	let preload = std::env::var_os("NILKET_EXPERIMENT_REAL_PRELOAD").map(PathBuf::from);

	let dir = TestDir::new("real-roles");
	// The host goes last in, first out: its thread writes under the directory until it stops.
	let host = ImitationHost::new(&dir.path().join("host"));
	let kit = dir.path().join("kit");
	std::fs::create_dir(&kit).unwrap();
	let manifest_file = kit.join("manifest.json");
	let manifest = match std::env::var_os("NILKET_EXPERIMENT_REAL_MANIFEST") {
		Some(given) => read(Path::new(&given)).unwrap(),
		None => manifest(),
	};
	let (warmup_secs, measured_secs) = (
		manifest["warmup_secs"].as_u64().unwrap(),
		manifest["measured_secs"].as_u64().unwrap(),
	);
	let manifest_label = manifest["label"].as_str().unwrap().to_owned();
	std::fs::write(
		&manifest_file,
		serde_json::to_string_pretty(&manifest).unwrap(),
	)
	.unwrap();
	let manifest_pin = pin(manifest_file);
	let node = pin(roles_dir.join(&arm_name).join("s7-measure"));
	let support = pin(roles_dir.join("roles/s7-measure"));

	let arm = |role: &str, label: &str| {
		let mut pins: std::collections::BTreeMap<String, Pin> = [
			("node".to_owned(), node.clone()),
			("roles".to_owned(), support.clone()),
			("manifest".to_owned(), manifest_pin.clone()),
		]
		.into();
		let mut node_env = std::collections::BTreeMap::new();
		if let Some(preload) = &preload {
			pins.insert("allocator".to_owned(), pin(preload.canonicalize().unwrap()));
			node_env.insert("LD_PRELOAD".to_owned(), "@allocator".to_owned());
			node_env.insert("MIMALLOC_PURGE_DELAY".to_owned(), "0".to_owned());
		}
		ArmProfile {
			label: label.to_owned(),
			identity: ArmIdentity {
				node_binary_sha256: node.sha256.clone(),
				pair_arm: role.to_owned(),
				cache_budget: Some(budget.clone()),
				manifest_label: manifest_label.clone(),
				manifest_sha256: manifest_pin.sha256.clone(),
				arm_cpus: vec![16, 17, 18, 19],
				block_device: IMITATION_DISK.to_owned(),
				node_memory_max: NODE_MEMORY_MAX.to_string(),
				node_memory_swap_max: "0".to_owned(),
			},
			pins,
			run: Vec::new(),
			roles: Some(Roles {
				node: words(&[
					"@node",
					"node",
					"--manifest",
					"{block}/manifest.json",
					"--block-dir",
					"{block}",
					"--authority",
					"parent-decisions",
				]),
				drive: words(&[
					"@roles",
					"drive",
					"--manifest",
					"{block}/manifest.json",
					"--block-dir",
					"{block}",
					"--node-pid",
					"{node_pid}",
				]),
				evaluate: words(&[
					"@roles",
					"evaluate",
					"--manifest",
					"{block}/manifest.json",
					"--block-dir",
					"{block}",
					"--arm",
					"fix",
					"--expect-authority",
					"parent-decisions",
				]),
				node_env,
				block_files: [(
					"expected-authority.json".to_owned(),
					json!({"authority": "parent_decisions"}),
				)]
				.into(),
			}),
			// The driver's own deadline for this manifest (`s7-measure deadline`).
			wall_cap_secs: 1600 + warmup_secs + measured_secs,
			expected_secs: warmup_secs + measured_secs + 30,
			stub_isolation: None,
		}
	};
	let limits = |cpus: &str| RoleLimits {
		cpus: cpus.to_owned(),
		memory_max: NODE_MEMORY_MAX,
		memory_swap_max: 0,
	};
	let warmup_ticks = (warmup_secs / 10) as f64;
	let measured_ticks = (measured_secs / 10) as f64;
	let profile = Profile {
		format_version: FORMAT_VERSION,
		name: "real-roles".to_owned(),
		arm_kind: ArmKind::Host,
		timestamps: Timestamps::Exact,
		shape: Shape {
			warmup_ticks,
			cycle_period_ticks: 2.0,
			cycle_length_ticks: 1.0,
			first_cycle_tick: warmup_ticks,
			last_cycle_tick: warmup_ticks + measured_ticks - 2.0,
			cycles: 3,
			large_cycles_min: 0,
			large_cycles_max: 3,
			edge_cycles: 1,
			..Shape::default()
		},
		default: arm("default", "real-default"),
		// Never started: this build's gate does not pass on a minute of an imitation host.
		treatment: arm("treatment", "real-treatment"),
		evaluation: Evaluation::SerialCachePair {
			gate: gate_params(),
			decision: decision_params(),
		},
		host: Some(HostProfile {
			roots: Some(host.roots.clone()),
			work_dev: host.work_dev.clone(),
			block_device: IMITATION_DISK.to_owned(),
			node: limits("16"),
			support: limits("17-19"),
			sampler: limits("20"),
			runner_cpus: None,
			sample_interval_ms: 1000,
			placement_every_samples: 10,
			node_ready_timeout_ms: 180_000,
			node_stop: NodeStop::Sigterm,
			node_stop_timeout_ms: 120_000,
			evaluate_cap_ms: 60_000,
			kill_wait_ms: 10_000,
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

	let out = std::env::var_os("NILKET_EXPERIMENT_REAL_OUT")
		.map_or_else(|| dir.path().join("run"), PathBuf::from);
	let tree = Delegated::adopt_scope(
		FakeKernel {
			faults: Faults::default(),
		},
		&host.scope,
		std::process::id(),
	)
	.unwrap();
	let mut arms = HostArms {
		tree,
		kit_cgroup: host.kit_cgroup.clone(),
		kit_session: None,
		uid: host.uid,
	};
	// One arm and no more, whatever its gate says.
	let outcome = run_pair_to(
		&profile,
		&out,
		false,
		Path::new(RUNNER),
		&mut arms,
		Extent::DefaultArmOnly,
	)
	.unwrap();
	arms.tree.close().unwrap();
	let json = |file: &str| read(&out.join(file)).unwrap();
	let text = |file: &str| std::fs::read_to_string(out.join(file)).unwrap();
	eprintln!(
		"pair: exit {} at {}: {}",
		outcome.exit_code, outcome.stage, outcome.why
	);

	// The default arm ran to its own end: every role in its group, executing its pin, ended 0,
	// and the node was stopped by the runner's signal.
	assert_eq!(text("A/exit").trim(), "exit=0", "{}", text("A/exit"));
	let record = out.join("A/cap-real-default/record");
	let executed = read(&record.join("executed.json")).unwrap();
	assert_eq!(executed["node_build"]["verified"], true, "{executed:#}");
	assert_eq!(executed["node_build"]["sha256"], node.sha256.as_str());
	for role in ["node", "drive", "evaluate"] {
		assert_eq!(executed["roles"][role]["verified"], true, "{executed:#}");
	}
	// The node alone was executed with the preload and its one option, and has the pinned
	// library loaded; the driver and the evaluator got the runner's two variables and no more.
	let plain = json!(["PATH", "TMPDIR"]);
	if preload.is_some() {
		assert_eq!(
			executed["roles"]["node"]["environment"],
			json!(["LD_PRELOAD", "MIMALLOC_PURGE_DELAY", "PATH", "TMPDIR"])
		);
		let loaded = &executed["node_build"]["loaded"][0];
		assert_eq!(loaded["variable"], "LD_PRELOAD", "{executed:#}");
		assert_eq!(
			loaded["sha256"],
			profile.default.pins["allocator"].sha256.as_str()
		);
	} else {
		assert_eq!(executed["roles"]["node"]["environment"], plain);
		assert_eq!(executed["node_build"]["loaded"], json!([]));
	}
	assert_eq!(executed["roles"]["drive"]["environment"], plain);
	assert_eq!(executed["roles"]["evaluate"]["environment"], plain);

	// The evaluator bound its verdict to this block and to how the runner says the roles
	// ended: nothing about the process record, the block's identity or the authority is
	// among its reasons.
	let block = out.join("A/block");
	let verdict = read(&block.join("verdict.json")).unwrap();
	let process = read(&block.join("process.json")).unwrap();
	assert_eq!(verdict["block_id"], process["block_id"], "{process:#}");
	assert_eq!(process["node_stop"], "sigterm", "{process:#}");
	assert_eq!(process["node_exit_code"], 0, "{process:#}");
	assert_eq!(process["drive_exit_code"], 0, "{process:#}");
	let reasons = verdict["invalid_reasons"].to_string();
	eprintln!(
		"verdict {} invalid {reasons} failed {}",
		verdict["verdict"], verdict["failed_predicates"]
	);
	for word in [
		"process",
		"block",
		"authority",
		"manifest",
		"node_stop",
		"pid",
		"shutdown",
		"control",
	] {
		assert!(!reasons.contains(word), "{reasons}");
	}

	// The block is sealed without the node's working data, which was counted and removed.
	verify_seal(&block).unwrap();
	assert!(
		std::fs::read_dir(&block).unwrap().all(|entry| entry
			.unwrap()
			.file_type()
			.unwrap()
			.is_file())
	);
	let working = read(&record.join("working-data.json")).unwrap();
	let removed: Vec<&str> = working["removed"]
		.as_array()
		.unwrap()
		.iter()
		.map(|entry| entry["directory"].as_str().unwrap())
		.collect();
	assert!(
		removed.contains(&"store") && removed.contains(&"pki"),
		"{working:#}"
	);

	// The summary is read from that block: the node's own open line gives the budget, and
	// the arm left nothing behind.
	let summary = json("A/summary.json");
	assert!(
		summary.is_object(),
		"{}",
		std::fs::read_to_string(out.join("A/summary.error")).unwrap_or_default()
	);
	eprintln!("open lines {}", summary["selection"]["open_lines"]);
	assert_eq!(
		summary["selection"]["open_lines"][0]["budget"],
		budget.as_str(),
		"{:#}",
		summary["selection"]
	);
	let census = json("A/cleanup.json");
	assert_eq!(
		(
			&census["processes"],
			&census["scratch"],
			&census["complete"]
		),
		(&json!(0), &json!(0), &json!(true)),
		"{census:#}"
	);
	// The gate is evaluated as in any pair and is on record; whatever it says, the run was
	// limited to this arm.
	let gate = json("gate.json");
	eprintln!("gate {} failing {}", gate["result"], gate["failing"]);
	for name in gate["failing"].as_array().unwrap() {
		eprintln!("  {name}: {}", gate["conditions"][name.as_str().unwrap()]);
	}
	let receipt = json("result.json");
	assert_eq!(receipt["extent"], "default-arm-only", "{receipt:#}");
	assert_eq!(receipt["gate"], gate["result"], "{receipt:#}");
	assert_eq!(
		outcome.exit_code,
		if gate["result"] == "GO" { 10 } else { 6 },
		"{}",
		outcome.why
	);
	assert!(!out.join("B").exists());
	verify_seal(&out).unwrap();
}
