//! Stub arms: a stand-in for a real arm that runs in milliseconds, so the runner's ordering,
//! provenance, gate and decision are exercised end to end with no node and no host time.
//!
//! A stub arm is this executable run as `stub-arm`. It reports the digest of the binary that
//! actually ran, embeds the admission and release it found in its directory, and otherwise
//! writes its template. Its knobs are the negative controls.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Map, Value, json};

use crate::digest::Sha256Hex;
use crate::evidence::{unix_ns, write_json_new};
use crate::json::read;
use crate::profile::{
	ArmIdentity, ArmKind, ArmProfile, DecisionParams, Evaluation, FORMAT_VERSION, GateParams, Pin,
	Profile, ScreenParams, StubIsolation, Timestamps,
};

pub const CLEAR: &str = "screen clear within observed scope";
pub const RSS_PREDICATE: &str = "rss median last/first window < limit";
const STUB_BUDGET_TREATMENT: &str = "Some(25165824)";

/// Sets `value` at a dotted path, creating the objects on the way.
pub fn set_path(root: &mut Value, path: &str, value: Value) {
	let mut cursor = root;
	let mut keys = path.split('.').peekable();
	while let Some(key) = keys.next() {
		if !cursor.is_object() {
			*cursor = Value::Object(Map::new());
		}
		let object = cursor.as_object_mut().expect("just made an object");
		if keys.peek().is_none() {
			object.insert(key.to_owned(), value);
			return;
		}
		cursor = object.entry(key.to_owned()).or_insert(Value::Null);
	}
}

/// The stub arm's knobs, as it reads them from its arguments.
#[derive(Debug, Default)]
pub struct StubArm {
	pub template: PathBuf,
	pub sets: Vec<(String, Value)>,
	pub sleep_ms: u64,
	pub exit_code: i32,
	pub append_to: Option<PathBuf>,
	pub leave_scratch: bool,
}

impl StubArm {
	pub fn parse(args: &[String]) -> Result<Self, String> {
		let mut stub = Self::default();
		let mut it = args.iter();
		while let Some(flag) = it.next() {
			if flag == "--leave-scratch" {
				stub.leave_scratch = true;
				continue;
			}
			let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
			let number = |text: &str| text.parse::<u64>().map_err(|_| format!("{flag} {text:?}"));
			match flag.as_str() {
				"--template" => stub.template = value.into(),
				"--set" => {
					let (path, json) = value
						.split_once('=')
						.ok_or_else(|| format!("--set {value:?}"))?;
					let json = serde_json::from_str(json)
						.map_err(|error| format!("--set {path}: {error}"))?;
					stub.sets.push((path.to_owned(), json));
				}
				"--sleep-ms" => stub.sleep_ms = number(value)?,
				"--exit" => stub.exit_code = number(value)? as i32,
				"--append-to" => stub.append_to = Some(value.into()),
				_ => return Err(format!("unknown stub-arm flag {flag}")),
			}
		}
		if stub.template.as_os_str().is_empty() {
			return Err("stub-arm needs --template".to_owned());
		}
		Ok(stub)
	}

	/// Runs the stub arm in the directory the runner gave it and returns its exit code.
	pub fn run(&self) -> Result<i32, String> {
		let env = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
		let dir = PathBuf::from(env("NILKET_EXPERIMENT_ARM_DIR")?);
		let label = env("NILKET_EXPERIMENT_LABEL")?;
		// The arm does no work before its release is published.
		let release = dir.join("release");
		let mut waited = 0;
		while !release.exists() {
			if waited >= 5_000 {
				return Err("no release was published within 5 s".to_owned());
			}
			std::thread::sleep(Duration::from_millis(1));
			waited += 1;
		}
		let first_admit_ns = unix_ns();
		// The node build this arm reports is the file it is running as.
		let this = std::env::current_exe().map_err(|error| error.to_string())?;
		let node = Sha256Hex::of_file(&this).map_err(|error| error.to_string())?;

		if let Some(target) = &self.append_to {
			let mut file = std::fs::OpenOptions::new()
				.append(true)
				.open(target)
				.map_err(|error| format!("{}: {error}", target.display()))?;
			file.write_all(b"\n").map_err(|error| error.to_string())?;
		}
		if self.leave_scratch {
			let scratch = PathBuf::from(env("TMPDIR")?).join("left-behind");
			std::fs::write(&scratch, b"scratch").map_err(|error| error.to_string())?;
		}
		std::thread::sleep(Duration::from_millis(self.sleep_ms));

		let mut summary = read(&self.template)?;
		let barrier = dir.display().to_string();
		set_path(
			&mut summary,
			"node_binary_sha256",
			Value::from(node.as_str()),
		);
		set_path(&mut summary, "evidence.run_label", Value::from(label));
		set_path(
			&mut summary,
			"pair.admitted",
			read(&dir.join("admitted.json"))?,
		);
		set_path(&mut summary, "pair.release", read(&release)?);
		set_path(
			&mut summary,
			"pair.barrier",
			json!({"pair_barrier": barrier, "outcome": "released"}),
		);
		set_path(
			&mut summary,
			"pair.first_batch",
			json!({"index": 0, "t_admit_ns": first_admit_ns}),
		);
		set_path(&mut summary, "pair.final_ns", Value::from(unix_ns()));
		for (path, value) in &self.sets {
			set_path(&mut summary, path, value.clone());
		}
		write_json_new(
			&dir.join("expected-pair.json"),
			&json!({"pair_barrier": barrier}),
		)
		.map_err(|error| error.to_string())?;
		write_json_new(&dir.join("summary.json"), &summary).map_err(|error| error.to_string())?;
		Ok(self.exit_code)
	}
}

/// A stub arm's summary template: the fields the gate and the decision read, with values that
/// pass both. The default arm fails the RSS predicate by a resolvable margin and the treatment
/// arm passes it, so the positive pair's decision is the favourable one.
pub fn summary_template(identity: &ArmIdentity, other_arm_node: &str, treatment: bool) -> Value {
	let (first, last) = if treatment {
		(100_000.0, 108_000.0)
	} else {
		(100_000.0, 140_000.0)
	};
	let failed = if treatment {
		json!([])
	} else {
		json!([RSS_PREDICATE])
	};
	let interval = json!({
		"data": true,
		"node_cpu_some": 0.05,
		"node_io_some": 0.10,
		"node_mem_some": 0.0,
		"host_io_full": 0.05,
		"host_mem_full": 0.0,
		"dev_util": 0.20,
		"foreign_cores": 0.001,
	});
	json!({
		"verdict": if treatment { "PASS" } else { "FAIL" },
		"failed_predicates": failed,
		"invalid_reasons": [],
		"rss": {
			"first_median_kib": first,
			"last_median_kib": last,
			"ratio": last / first,
			"first_n": 30,
			"last_n": 30,
		},
		"m_kib": last - 1.10 * first,
		"label": identity.manifest_label,
		"manifest_sha256": identity.manifest_sha256,
		"stand_in": false,
		"storage_index_cache_budget": identity.cache_budget,
		"block_device": identity.block_device,
		"block_seal_verifies": true,
		"record_seal_verifies": true,
		"payload": {
			"si_first_median_kib": if treatment { 20_000.0 } else { 23_000.0 },
			"si_last_median_kib": if treatment { 24_000.0 } else { 56_000.0 },
		},
		"work": {
			"measured_acked_rows": 450_000,
			"rate": 250.0,
			"min_window": 246.0,
			"errors": 0,
			"incomplete": 0,
		},
		"process": {"drive_exit_code": 0, "node_exit_code": 0, "node_stop": "sigterm"},
		"cgroup": {"memory_peak": 530_000_000u64, "memory_max": 805_306_368u64, "oom_kill": 0},
		"tier": {
			"windows": 18,
			"large": 6,
			"large_first": 0,
			"large_last": 1,
			"rows_pruned": 196_000,
			"rewritten": 62,
			"exposure_rule_met": true,
		},
		"generation": {"gid_last_measured": 581, "non_advancing": 0},
		"selection": {"open_lines": [{
			"branch": "fresh",
			"budget": identity.cache_budget,
		}]},
		"latency_ms": {"n": 1098, "median": 92.4, "p95": 591.3, "p99": 811.6, "max": 1240.0},
		"evidence": {
			"treatment_and_roles_verified": true,
			"invalid_txt": "",
			"sampler_exit": "0",
			"pressure_sampler_exit": "0",
			"pair_arm": identity.pair_arm,
			"other_arm_node": other_arm_node,
			"e4": {
				"min_samples": 29,
				"first_n": 30,
				"last_n": 30,
				"window_ticks": 60,
				"window_ticks_four_payloads": 60,
				"measured_ticks": 180,
				"measured_ticks_live": 180,
			},
		},
		"pair": {
			"arm_cpus": identity.arm_cpus,
			"placement_check": {
				"samples": 180,
				"expected": 180,
				"node_threads_seen": 5,
				"bad_thread_masks": [],
				"bad_cgroups": [],
				"at_node_check": {
					"node_memory_max": identity.node_memory_max,
					"node_memory_swap_max": identity.node_memory_swap_max,
				},
			},
			"contention": {
				"expected_intervals": 20,
				"usable": 20,
				"per_interval": vec![interval; 20],
			},
		},
	})
}

/// The gate thresholds of the serial cache pair, with the runner's own census.
pub fn gate_params() -> GateParams {
	GateParams {
		rss_predicate: RSS_PREDICATE.to_owned(),
		rss_ratio_limit: 1.10,
		margin_min_kib: 5120.0,
		payload_delta_min_kib: 16384.0,
		payload_late_min_kib: 40960.0,
		window_min_samples: 29.0,
		coverage_min_fraction: 0.9,
		max_non_advancing_ticks: 2.0,
		isolation_clear: CLEAR.to_owned(),
		isolation_reader_sha256: None,
		census_kind: "runner-census".to_owned(),
		census_counts: vec!["processes".to_owned(), "scratch".to_owned()],
		census_sources: 2,
		screens: ScreenParams {
			foreign_cpu_mean_max_cores: 0.10,
			foreign_cpu_run_cores: 0.50,
			foreign_cpu_run_intervals: 3,
			host_memory_full_fraction: 0.05,
			host_memory_full_intervals_max_fraction: 0.10,
		},
	}
}

pub fn decision_params() -> DecisionParams {
	DecisionParams {
		tolerance_kib: 5120.0,
		treatment_payload_late_max_kib: 25600.0,
		payload_between_arms_min_kib: 16384.0,
		rows_within_fraction: 0.01,
		generation_within_fraction: 0.05,
		large_windows_max_difference: 1.0,
		rows_pruned_within_fraction: 0.15,
		rewritten_within_fraction: 0.10,
		cost_rate_min: 225.0,
		cost_p99_max_ratio: 1.5,
		cost_median_max_ratio: 1.2,
		cost_memory_peak_max_ratio: 1.05,
	}
}

fn role_of(treatment: bool) -> &'static str {
	if treatment { "treatment" } else { "default" }
}

/// A file pinned as it is, where it is.
pub fn pin(path: &Path) -> Result<Pin, String> {
	let sha256 = Sha256Hex::of_file(path)
		.map_err(|error| format!("{}: {error}", path.display()))?
		.as_str()
		.to_owned();
	Ok(Pin {
		path: path.to_owned(),
		sha256,
	})
}

fn stub_identity(node: &Pin, treatment: bool) -> ArmIdentity {
	ArmIdentity {
		node_binary_sha256: node.sha256.clone(),
		pair_arm: role_of(treatment).to_owned(),
		cache_budget: Some(
			if treatment {
				STUB_BUDGET_TREATMENT
			} else {
				"None"
			}
			.to_owned(),
		),
		manifest_label: "DIAG".to_owned(),
		manifest_sha256: Sha256Hex::of_bytes(b"stub manifest").as_str().to_owned(),
		arm_cpus: vec![0],
		block_device: "stub0".to_owned(),
		node_memory_max: "805306368".to_owned(),
		node_memory_swap_max: "0".to_owned(),
	}
}

fn stub_arm(dir: &Path, node: Pin, other: &Pin, treatment: bool) -> Result<ArmProfile, String> {
	let role = role_of(treatment);
	let io_error = |error: std::io::Error| format!("{}: {error}", dir.display());
	let identity = stub_identity(&node, treatment);
	let template = dir.join(format!("summary-{role}.json"));
	write_json_new(
		&template,
		&summary_template(&identity, &other.sha256, treatment),
	)
	.map_err(io_error)?;
	let template = pin(&template)?;
	Ok(ArmProfile {
		label: format!("stub-{role}"),
		pins: [("node".to_owned(), node), ("template".to_owned(), template)].into(),
		run: ["@node", "stub-arm", "--template", "@template"]
			.map(str::to_owned)
			.into(),
		wall_cap_secs: 30,
		expected_secs: 1,
		identity,
		stub_isolation: Some(StubIsolation::Clear),
		roles: None,
	})
}

/// A ready stub pair under `dir`: `runner` pinned where it is as both arms' node build, which
/// each stub arm runs as and reports, a summary template for each arm, and the profile that
/// names them. The caller may adjust the profile before writing it with `write_profile`.
pub fn stub_profile(dir: &Path, runner: &Path) -> Result<Profile, String> {
	std::fs::create_dir_all(dir).map_err(|error| format!("{}: {error}", dir.display()))?;
	let dir = dir
		.canonicalize()
		.map_err(|error| format!("{}: {error}", dir.display()))?;
	let node = runner
		.canonicalize()
		.map_err(|error| format!("{}: {error}", runner.display()))
		.and_then(|runner| pin(&runner))?;
	Ok(Profile {
		format_version: FORMAT_VERSION,
		name: "stub-pair".to_owned(),
		arm_kind: ArmKind::Stub,
		timestamps: Timestamps::Exact,
		shape: crate::profile::Shape::default(),
		default: stub_arm(&dir, node.clone(), &node, false)?,
		treatment: stub_arm(&dir, node.clone(), &node, true)?,
		evaluation: Evaluation::SerialCachePair {
			gate: gate_params(),
			decision: decision_params(),
		},
		host: None,
	})
}

/// A stub arm's summary for the latency comparison: completed work, errors and latency, and
/// the fields every pair's lifecycle reads. Nothing of caches, tiers or memory. The
/// treatment's median is resolvably lower at the same work.
pub fn latency_summary_template(identity: &ArmIdentity, treatment: bool) -> Value {
	json!({
		"label": identity.manifest_label,
		"manifest_sha256": identity.manifest_sha256,
		"evidence": {"pair_arm": identity.pair_arm},
		"work": {"completed": 20_000, "errors": 0},
		"latency_ms": {
			"n": 400,
			"median": if treatment { 8.0 } else { 10.0 },
			"p99": if treatment { 26.0 } else { 30.0 },
		},
	})
}

/// The lifecycle's checks of the stub kits: the runner's own census and clear reading.
pub fn lifecycle_checks() -> crate::profile::LifecycleChecks {
	gate_params().lifecycle()
}

/// A ready stub pair for the latency comparison under `dir`: the same kind of arms, pins
/// and lifecycle as `stub_profile`, asked another question. Its profile and its summaries
/// carry no cache budget, storage index or tier field.
pub fn latency_profile(dir: &Path, runner: &Path) -> Result<Profile, String> {
	std::fs::create_dir_all(dir).map_err(|error| format!("{}: {error}", dir.display()))?;
	let dir = dir
		.canonicalize()
		.map_err(|error| format!("{}: {error}", dir.display()))?;
	let node = runner
		.canonicalize()
		.map_err(|error| format!("{}: {error}", runner.display()))
		.and_then(|runner| pin(&runner))?;
	let arm = |treatment: bool| -> Result<ArmProfile, String> {
		let role = role_of(treatment);
		let identity = ArmIdentity {
			node_binary_sha256: node.sha256.clone(),
			pair_arm: role.to_owned(),
			cache_budget: None,
			manifest_label: "LATENCY".to_owned(),
			manifest_sha256: Sha256Hex::of_bytes(b"latency stub manifest")
				.as_str()
				.to_owned(),
			arm_cpus: vec![0],
			block_device: "stub0".to_owned(),
			node_memory_max: "805306368".to_owned(),
			node_memory_swap_max: "0".to_owned(),
		};
		let template = dir.join(format!("summary-{role}.json"));
		write_json_new(&template, &latency_summary_template(&identity, treatment))
			.map_err(|error| format!("{}: {error}", template.display()))?;
		Ok(ArmProfile {
			label: format!("latency-{role}"),
			pins: [
				("node".to_owned(), node.clone()),
				("template".to_owned(), pin(&template)?),
			]
			.into(),
			run: ["@node", "stub-arm", "--template", "@template"]
				.map(str::to_owned)
				.into(),
			wall_cap_secs: 30,
			expected_secs: 1,
			identity,
			stub_isolation: Some(StubIsolation::Clear),
			roles: None,
		})
	};
	Ok(Profile {
		format_version: FORMAT_VERSION,
		name: "latency-comparison".to_owned(),
		arm_kind: ArmKind::Stub,
		timestamps: Timestamps::Exact,
		shape: crate::profile::Shape::default(),
		default: arm(false)?,
		treatment: arm(true)?,
		evaluation: Evaluation::LatencyComparison {
			lifecycle: lifecycle_checks(),
			comparison: crate::latency::LatencyParams {
				work_within_fraction: 0.01,
				resolved_median_ratio: 0.9,
				p99_max_ratio: 1.5,
			},
		},
		host: None,
	})
}

pub fn write_profile(profile: &Profile, path: &Path) -> Result<(), String> {
	let mut bytes = serde_json::to_vec_pretty(profile).map_err(|error| error.to_string())?;
	bytes.push(b'\n');
	std::fs::write(path, bytes).map_err(|error| format!("{}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn set_path_creates_the_objects_on_the_way() {
		let mut value = json!({"pair": {"arm_cpus": [0]}});
		set_path(&mut value, "pair.barrier.outcome", json!("released"));
		set_path(&mut value, "m_kib", json!(1));
		assert_eq!(value["pair"]["barrier"]["outcome"], "released");
		assert_eq!(value["pair"]["arm_cpus"], json!([0]));
		assert_eq!(value["m_kib"], 1);
	}
}
