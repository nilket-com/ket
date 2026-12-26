//! The arm summary over a synthetic sealed block and record, and over variants of it.
//!
//! The lane checks the summary's facts by construction. When the serial pair's frozen reader
//! is at hand (`NILKET_EXPERIMENT_FROZEN_DECIDE=<path to the tool>`), every variant also goes through its
//! `summarize`, and the two summaries must be equal as JSON values with the frozen reader's
//! timestamp rounding.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::exact;
use nilket_experiment::summarize::{Shape, Timestamps, differences, summarize};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

const FROZEN_DECIDE_SHA256: &str =
	"d198a3afa00149865b5af3e25ab1132a42f0a4e0989f45fd05a6b34c0d7c974f";
const LABEL: &str = "20990101syn-host-pd";
const MONO_0: u64 = 1_000_000_000_000;
const WALL_0_MS: u64 = 1_796_000_000_000;
const TICK_NS: u64 = 10_000_000_000;
const RSS_PREDICATE: &str = "rss median last/first window < limit";

/// What a variant changes about the synthetic arm.
#[derive(Clone, Copy, Default)]
struct Variant {
	no_pressure_samples: bool,
	thread_off_its_mask: bool,
	process_outside_the_unit: bool,
	no_treatment_decision: bool,
	/// A cycle tick whose scrape lacks the rows-pruned counter.
	cycle_tick_without_counter: Option<u64>,
	/// A tick whose generation did not advance.
	stalled_tick: Option<u64>,
	/// A tick with one store not in the payload state.
	tick_without_payload: Option<u64>,
	no_node_log: bool,
	/// A tick with no live reading.
	tick_without_live: Option<u64>,
	/// A block file changed after sealing.
	block_changed_after_seal: bool,
	no_barrier: bool,
}

struct Arm {
	_dir: TestDir,
	block: PathBuf,
	record: PathBuf,
}

fn write(path: &Path, text: &str) {
	std::fs::create_dir_all(path.parent().unwrap()).unwrap();
	std::fs::write(path, text).unwrap();
}

fn lines(values: &[Value]) -> String {
	values.iter().fold(String::new(), |mut text, value| {
		writeln!(text, "{value}").unwrap();
		text
	})
}

/// Seals every file below `dir` in the `sha256sum` format, names prefixed as given.
fn seal(dir: &Path, prefix: &str) {
	fn files(dir: &Path, relative: &Path, out: &mut Vec<PathBuf>) {
		for entry in std::fs::read_dir(dir).unwrap() {
			let entry = entry.unwrap();
			let path = relative.join(entry.file_name());
			if entry.file_type().unwrap().is_dir() {
				files(&entry.path(), &path, out);
			} else {
				out.push(path);
			}
		}
	}
	let mut listed = Vec::new();
	files(dir, Path::new(""), &mut listed);
	listed.sort();
	let mut sums = String::new();
	for file in listed {
		let digest = Sha256Hex::of_file(&dir.join(&file)).unwrap();
		writeln!(sums, "{digest}  {prefix}{}", file.display()).unwrap();
	}
	std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

fn rows_pruned(tick: u64) -> u64 {
	// A burst just after every second cycle start makes that cycle large.
	tick * 1000 + 20_000 * tick.div_ceil(20)
}

fn scrape(tick: u64, with_rows: bool) -> String {
	let mut text = String::from("# HELP wendelon_x x\n# TYPE wendelon_x counter\n");
	if with_rows {
		writeln!(
			text,
			"wendelon_storage_table_retention_l2_rows_pruned_total{{kind=\"data\"}} {}",
			rows_pruned(tick)
		)
		.unwrap();
	}
	writeln!(
		text,
		"wendelon_storage_table_retention_l2_rows_pruned_total{{kind=\"tombstone\"}} 0"
	)
	.unwrap();
	writeln!(
		text,
		"wendelon_certified_tier_steps_total{{outcome=\"rewritten\"}} {}",
		tick * 3
	)
	.unwrap();
	writeln!(
		text,
		"wendelon_l2_upload_latency_seconds_count {}",
		tick / 10
	)
	.unwrap();
	writeln!(text, "wendelon_storage_tiered_slabs_total {}", tick / 10).unwrap();
	writeln!(
		text,
		"wendelon_storage_tiering_failures_total {}",
		tick / 100
	)
	.unwrap();
	writeln!(text, "wendelon_storage_tiering_pass_errors_total 0").unwrap();
	text
}

fn observations(variant: &Variant) -> Vec<Value> {
	let mut out = vec![
		json!({"kind": "start", "note": "the reader skips this line"}),
		json!({"kind": "ready"}),
	];
	let mut gid = 100;
	for tick in 0..=244u64 {
		if variant.stalled_tick != Some(tick) {
			gid += 1;
		}
		if tick == 60 {
			out.push(json!({"kind": "reset_ack", "pre_scrape": scrape(60, true)}));
		}
		let store = |used: u64, payload: bool| {
			json!({
				"state": if payload { "payload" } else { "opening" },
				"used_bytes": used,
				"read_hits": tick * 1000,
				"read_misses": tick,
				"evictions": 0,
			})
		};
		let mut observation = json!({
			"kind": "tick",
			"index": tick,
			"t_mono_ns": MONO_0 + tick * TICK_NS + 1234,
			"t_wall_unix_ms": WALL_0_MS + tick * 10_000,
			"rss_kib": 100_000 + tick * 100,
			"decisions": {"current_gid": gid},
			"redb_cache": {"stores": {
				"storage_index": store(20_000_000 + tick * 100_000, true),
				"pending_finalizations": store(12_608, variant.tick_without_payload != Some(tick)),
				"mutation_outcomes": store(8_512, true),
				"drop_reclaim_progress": store(8_512, true),
			}},
			"live_requested": {"bytes": 1000 + tick},
			"metrics": scrape(tick, variant.cycle_tick_without_counter != Some(tick)),
		});
		if variant.tick_without_live == Some(tick) {
			observation["live_requested"] = Value::Null;
		}
		out.push(observation);
	}
	out.push(json!({"kind": "final", "metrics": scrape(240, true)}));
	out
}

fn pressure_samples(variant: &Variant) -> Vec<Value> {
	let unit = format!("/user.slice/user@1003.service/cap-{LABEL}-p1.service");
	(0..1870u64)
		.map(|k| {
			// Nineteen-digit times with varied low digits, to exercise their rounding.
			let nanos = (WALL_0_MS + 550_000 + k * 1000) * 1_000_000 + (k * 7919 % 1000) * 373;
			let placement = (k % 10 == 0).then(|| {
				let node_mask = if variant.thread_off_its_mask && k == 700 {
					"0-23"
				} else {
					"16"
				};
				let mut processes = vec![
					json!({"pid": 1, "comm": "s7-measure", "cgroup": format!("{unit}/node"),
						"threads": [{"tid": 11, "cpus_allowed_list": node_mask}]}),
					json!({"pid": 2, "comm": "s7-measure", "cgroup": format!("{unit}/main"),
						"threads": [{"tid": 21, "cpus_allowed_list": "17-19"},
							{"tid": 22, "cpus_allowed_list": "17,18,19"}]}),
				];
				if variant.process_outside_the_unit && k == 900 {
					processes.push(json!({"pid": 3, "comm": "viewer",
						"cgroup": "/user.slice/user-1003.slice/session-7.scope", "threads": []}));
				}
				processes
			});
			json!({
				"t_unix_ns": nanos,
				"node": {"cpu": {"some": k * 100}, "io": {"some": k * 200 + k % 7},
					"memory": {"some": 0}, "usage_usec": k * 50_000},
				"main": {"usage_usec": k * 10_000 + k % 3},
				"node_io": {"rchar": k * 10, "wchar": k * 20},
				"host_psi": {"io": {"full": k * 300 + k % 11}, "memory": {"full": k * 3}},
				"dev": {"io_ticks_ms": k * 2},
				"cpu": {"16": [k * 10, 0], "17": [k * 2, 0], "18": [k, 0], "19": [k, 0]},
				"placement": placement,
			})
		})
		.collect()
}

fn synthetic(name: &str, variant: Variant) -> Arm {
	let dir = TestDir::new(name);
	let root = dir.path().canonicalize().unwrap();
	let block = root.join("block");
	let record = root.join(format!("cap-{LABEL}/record-p1"));
	let barrier = root.join("barrier");

	write(
		&block.join("observations.jsonl"),
		&lines(&observations(&variant)),
	);
	let batch = |index: u64, phase: &str, ok: bool, latency_us: u64| {
		let admit = MONO_0 + index * 1_000_000_000;
		json!({"index": index, "phase": phase, "ok": ok, "t_sched_ns": admit - 1000,
			"t_admit_ns": admit, "t_ack_ns": admit + latency_us * 1000})
	};
	let mut batches = vec![batch(0, "warmup", true, 500)];
	batches.extend((1..=100).map(|index| batch(index, "measured", true, index * 137 % 1000 + 1)));
	batches.push(batch(101, "measured", false, 9_999_999));
	write(&block.join("driver-batches.jsonl"), &lines(&batches));
	if !variant.no_node_log {
		write(
			&block.join("node.log"),
			"\u{1b}[2m2099-01-01T00:00:00Z\u{1b}[0m \u{1b}[32m INFO\u{1b}[0m started\n\
			 \u{1b}[2m2099-01-01T00:00:01Z\u{1b}[0m \u{1b}[32m INFO\u{1b}[0m storage index database \
			 opened \u{1b}[3mbranch\u{1b}[0m\u{1b}[2m=\u{1b}[0m\"fresh\" \
			 \u{1b}[3mcache_budget_bytes\u{1b}[0m\u{1b}[2m=\u{1b}[0mSome(25165824)\n",
		);
	}
	let verdict = json!({
		"verdict": "FAIL",
		"invalid_reasons": [],
		"failed_predicates": [RSS_PREDICATE],
		"detail": {
			"measured_start_ns": MONO_0 + 60 * TICK_NS + 500,
			"final_ns": MONO_0 + 240 * TICK_NS + 5000,
			"rss": {"first_median_kib": 107450.0, "last_median_kib": 122550.0,
				"ratio": 1.1405304792926944, "first_samples": 30, "last_samples": 30},
			"workload": {"measured_acked_rows": 450_180, "measured_rate_rows_per_sec":
				250.0549724024647, "min_window_rate_rows_per_sec": 246.0, "errors": 0,
				"incomplete": 0},
		},
	});
	write(&block.join("verdict.json"), &verdict.to_string());
	write(
		&block.join("manifest.json"),
		&json!({"label": "DIAG", "rss_window_secs": 300, "rss_window_min_samples": 29}).to_string(),
	);
	write(
		&block.join("process.json"),
		&json!({"drive_exit_code": 0, "node_exit_code": 0, "node_stop": "sigterm", "node_pid": 9})
			.to_string(),
	);
	let barrier_path = barrier.display().to_string();
	write(
		&block.join("pair-barrier.json"),
		&json!({"pair_barrier": barrier_path, "outcome": "released",
			"ready_unix_ns": 1_796_114_694_959_038_268u64})
		.to_string(),
	);
	write(
		&block.join("expected-pair.json"),
		&json!({"pair_barrier": barrier_path}).to_string(),
	);
	if !variant.no_barrier {
		write(
			&barrier.join("admitted.json"),
			&json!({"labels": [LABEL], "mode": "serial-default", "serial_id": "0123"}).to_string(),
		);
		write(
			&barrier.join("release"),
			&json!({"released_unix_ns": 1_796_114_695_070_639_257u64}).to_string(),
		);
	}

	let cgroup: Vec<Value> = (0..250u64)
		.map(|k| json!({"mono_ns": MONO_0 + k * TICK_NS, "memory_stat": {"file": 1_000_000 + k}}))
		.collect();
	write(&record.join("cgroup-samples.jsonl"), &lines(&cgroup));
	write(
		&record.join("identities.json"),
		&json!({
			"node_binary_sha256": "c".repeat(64),
			"manifest_sha256": "d".repeat(64),
			"pair": {"arm": "default", "storage_index_cache_budget": "None",
				"other_arm_node_binary_sha256": "3".repeat(64)},
		})
		.to_string(),
	);
	write(&record.join("final/memory.peak"), "530018304\n");
	write(&record.join("final/memory.max"), "805306368\n");
	write(&record.join("final/memory.swap.max"), "0\n");
	write(
		&record.join("final/memory.events"),
		"low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n",
	);
	if !variant.no_treatment_decision {
		write(
			&record.join("treatment-decision.json"),
			&json!({"treatment_and_roles_verified": true}).to_string(),
		);
	}
	write(&record.join("invalid.txt"), "\n");
	write(&record.join("sampler.exit"), "0\n");
	write(&record.join("pressure-sampler.exit"), "0\n");
	write(
		&record.join("run-point-snm.sh"),
		"#!/usr/bin/env bash\nreadonly PAIR_BLOCK_DEVICE=nvme0n1\n",
	);
	if !variant.no_pressure_samples {
		write(
			&record.join("pressure-samples.jsonl"),
			&lines(&pressure_samples(&variant)),
		);
	}
	write(
		&record.join("pair-placement.json"),
		&json!({"processes": [1, 2, 3, 4], "node_memory_max": "805306368",
			"node_memory_swap_max": "0"})
		.to_string(),
	);
	write(
		&record.join("preflight.json"),
		&json!({"profile": {"node_cpu": "16", "runner_cpus": "17,18,19"}}).to_string(),
	);
	seal(&block, "");
	seal(&record, "./");
	if variant.block_changed_after_seal {
		write(&block.join("process.json"), "{\"drive_exit_code\":0}");
	}
	Arm {
		_dir: dir,
		block,
		record,
	}
}

fn summary(arm: &Arm, timestamps: Timestamps) -> Value {
	summarize(
		&arm.block,
		&arm.record,
		false,
		timestamps,
		&Shape::default(),
	)
	.unwrap()
}

#[test]
fn a_sealed_block_summarizes_to_the_facts_it_was_built_with() {
	let arm = synthetic("base", Variant::default());
	let s = summary(&arm, Timestamps::Exact);

	assert_eq!(s["block_seal_verifies"], true);
	assert_eq!(s["record_seal_verifies"], true);
	assert_eq!(s["verdict"], "FAIL");
	assert_eq!(s["label"], "DIAG");
	assert_eq!(s["evidence"]["run_label"], LABEL);
	assert_eq!(s["block_device"], "nvme0n1");
	assert_eq!(s["storage_index_cache_budget"], "None");
	assert_eq!(s["evidence"]["pair_arm"], "default");

	// Ticks 60 to 89 and 211 to 240 are the two five-minute windows; 60 to 240 is measured.
	assert_eq!(
		s["windows"],
		json!({"first_ticks": [60, 89], "last_ticks": [211, 240]})
	);
	assert_eq!(s["rss"]["recomputed_first"], 107_450);
	assert_eq!(s["rss"]["recomputed_last"], 122_550);
	assert_eq!(s["m_kib"].as_f64(), Some(122_550.0 - 1.1 * 107_450.0));
	assert_eq!(
		s["evidence"]["e4"],
		json!({
			"min_samples": 29, "first_n": 30, "last_n": 30, "window_ticks": 60,
			"window_ticks_four_payloads": 60, "measured_ticks": 181, "measured_ticks_live": 181,
		})
	);
	assert_eq!(s["payload"]["others"], json!([12_608, 8_512, 8_512]));
	assert_eq!(s["payload"]["others_constant"], true);
	assert_eq!(s["reads"]["hits"], 180_000);
	assert_eq!(
		s["generation"],
		json!({"gid_last_measured": 341, "non_advancing": 0})
	);

	// Eighteen cycles from tick 60 to 230; every second one carries the burst.
	assert_eq!(s["tier"]["windows"], 18);
	assert_eq!(s["tier"]["large"], 9);
	assert_eq!(s["tier"]["large_first"], 2);
	assert_eq!(s["tier"]["large_last"], 1);
	assert_eq!(s["tier"]["exposure_rule_met"], true);
	assert_eq!(s["tier"]["rewritten"], 18 * 9);

	assert_eq!(s["latency_ms"]["n"], 100);
	assert_eq!(s["cgroup"]["memory_peak"], 530_018_304);
	assert_eq!(s["cgroup"]["oom_kill"], 0);
	assert_eq!(s["cgroup"]["swap_max"], "0");
	assert_eq!(
		s["selection"]["open_lines"],
		json!([{"branch": "fresh", "budget": "Some(25165824)"}])
	);
	assert_eq!(s["dc314"]["first_tier_uploads"], 18);
	assert_eq!(s["dc314"]["tier_failures"], 2);
	assert_eq!(
		s["process"],
		json!({"drive_exit_code": 0, "node_exit_code": 0, "node_stop": "sigterm"})
	);

	let pair = &s["pair"];
	assert_eq!(pair["arm_cpus"], json!([16, 17, 18, 19]));
	assert_eq!(pair["admitted"]["mode"], "serial-default");
	assert_eq!(
		pair["release"]["released_unix_ns"],
		1_796_114_695_070_639_257u64
	);
	assert_eq!(
		pair["barrier"]["ready_unix_ns"],
		1_796_114_694_959_038_268u64
	);
	assert_eq!(pair["contention"]["expected_intervals"], 180);
	assert_eq!(pair["contention"]["intervals"], 180);
	assert_eq!(pair["contention"]["usable"], 180);
	assert_eq!(pair["placement_check"]["bad_thread_masks"], json!([]));
	assert_eq!(pair["placement_check"]["bad_cgroups"], json!([]));
	assert_eq!(pair["placement_check"]["at_node_check"]["processes"], 4);
	assert!(
		pair["placement_check"]["node_threads_seen"]
			.as_u64()
			.unwrap()
			> 0
	);
}

#[test]
fn what_is_missing_or_wrong_in_the_block_shows_in_the_summary() {
	let field = |variant: Variant, path: &str| {
		let arm = synthetic("variant", variant);
		let summary = summary(&arm, Timestamps::Exact);
		path.split('.')
			.fold(&summary, |value, key| &value[key])
			.clone()
	};
	let with = |change: fn(&mut Variant)| {
		let mut variant = Variant::default();
		change(&mut variant);
		variant
	};
	assert_eq!(
		field(
			with(|v| v.block_changed_after_seal = true),
			"block_seal_verifies"
		),
		false
	);
	assert_eq!(
		field(
			with(|v| v.no_pressure_samples = true),
			"pair.contention.usable"
		),
		0
	);
	assert_eq!(
		field(
			with(|v| v.no_pressure_samples = true),
			"pair.placement_check.samples"
		),
		0
	);
	assert_eq!(
		field(
			with(|v| v.thread_off_its_mask = true),
			"pair.placement_check.bad_thread_masks"
		),
		json!([{"pid": 1, "comm": "s7-measure", "tid": 11, "cpus_allowed_list": "0-23"}])
	);
	assert_eq!(
		field(
			with(|v| v.process_outside_the_unit = true),
			"pair.placement_check.bad_cgroups"
		),
		json!([{"pid": 3, "comm": "viewer", "cgroup": "/user.slice/user-1003.slice/session-7.scope"}])
	);
	assert_eq!(
		field(
			with(|v| v.no_treatment_decision = true),
			"evidence.treatment_and_roles_verified"
		),
		Value::Null
	);
	assert_eq!(
		field(
			with(|v| v.stalled_tick = Some(150)),
			"generation.non_advancing"
		),
		1
	);
	assert_eq!(
		field(
			with(|v| v.tick_without_payload = Some(70)),
			"evidence.e4.window_ticks_four_payloads"
		),
		59
	);
	assert_eq!(
		field(
			with(|v| v.tick_without_live = Some(100)),
			"evidence.e4.measured_ticks_live"
		),
		180
	);
	assert_eq!(
		field(with(|v| v.no_node_log = true), "selection.open_lines"),
		json!([])
	);
	assert_eq!(
		field(with(|v| v.no_barrier = true), "pair.admitted"),
		Value::Null
	);
}

#[test]
fn a_cycle_tick_whose_scrape_lacks_a_tier_counter_is_an_error_not_a_shorter_summary() {
	let variant = Variant {
		cycle_tick_without_counter: Some(100),
		..Variant::default()
	};
	let arm = synthetic("no-counter", variant);
	let error = summarize(
		&arm.block,
		&arm.record,
		false,
		Timestamps::Exact,
		&Shape::default(),
	)
	.unwrap_err();
	assert_eq!(error, "tick 100: a tier counter is missing from its scrape");
}

#[test]
fn exact_times_move_only_the_interval_shares_and_only_slightly() {
	let arm = synthetic("timestamps", Variant::default());
	let exact = summary(&arm, Timestamps::Exact);
	let frozen = summary(&arm, Timestamps::AsFrozenReader);
	let mut differing = Vec::new();
	differences(&exact, &frozen, "", &mut differing);
	assert!(
		!differing.is_empty(),
		"the synthetic times do not exercise the rounding"
	);
	assert!(
		differing
			.iter()
			.all(|d| d.starts_with("pair.contention.per_interval.")),
		"{differing:?}"
	);
	let share = |summary: &Value, k: usize| {
		summary["pair"]["contention"]["per_interval"][k]["node_io_some"]
			.as_f64()
			.unwrap()
	};
	for k in 0..180 {
		let (a, b) = (share(&exact, k), share(&frozen, k));
		assert!(
			(a - b).abs() <= 1e-6 * b.abs(),
			"interval {k}: {a} against {b}"
		);
	}
}

fn frozen_summary(tool: &Path, arm: &Arm) -> Value {
	let output = Command::new("bash")
		.arg(tool)
		.arg("summarize")
		.arg(&arm.block)
		.arg(&arm.record)
		.env("TMPDIR", std::env::temp_dir())
		.output()
		.unwrap();
	let text = String::from_utf8(output.stdout).unwrap();
	exact::parse(&text).unwrap_or_else(|error| {
		panic!(
			"the frozen reader: {error}: {}",
			String::from_utf8_lossy(&output.stderr)
		)
	})
}

#[test]
fn the_frozen_reader_gives_the_same_summary_for_every_variant_when_present() {
	let Ok(tool) = std::env::var("NILKET_EXPERIMENT_FROZEN_DECIDE") else {
		eprintln!(
			"NILKET_EXPERIMENT_FROZEN_DECIDE is not set; the frozen reader was not consulted"
		);
		return;
	};
	let tool = PathBuf::from(tool);
	assert_eq!(
		Sha256Hex::of_file(&tool).unwrap().as_str(),
		FROZEN_DECIDE_SHA256
	);
	let variants: [(&str, Variant); 12] = [
		("base", Variant::default()),
		(
			"no pressure samples",
			Variant {
				no_pressure_samples: true,
				..Variant::default()
			},
		),
		(
			"thread off its mask",
			Variant {
				thread_off_its_mask: true,
				..Variant::default()
			},
		),
		(
			"process outside the unit",
			Variant {
				process_outside_the_unit: true,
				..Variant::default()
			},
		),
		(
			"no treatment decision",
			Variant {
				no_treatment_decision: true,
				..Variant::default()
			},
		),
		(
			"cycle tick without counter",
			Variant {
				cycle_tick_without_counter: Some(100),
				..Variant::default()
			},
		),
		(
			"stalled tick",
			Variant {
				stalled_tick: Some(150),
				..Variant::default()
			},
		),
		(
			"tick without payload",
			Variant {
				tick_without_payload: Some(70),
				..Variant::default()
			},
		),
		(
			"no node log",
			Variant {
				no_node_log: true,
				..Variant::default()
			},
		),
		(
			"tick without live",
			Variant {
				tick_without_live: Some(100),
				..Variant::default()
			},
		),
		(
			"block changed after seal",
			Variant {
				block_changed_after_seal: true,
				..Variant::default()
			},
		),
		(
			"no barrier",
			Variant {
				no_barrier: true,
				..Variant::default()
			},
		),
	];
	let mut disagreements = Vec::new();
	for (name, variant) in variants {
		let arm = synthetic("frozen", variant);
		let theirs = frozen_summary(&tool, &arm);
		let ours = match summarize(
			&arm.block,
			&arm.record,
			false,
			Timestamps::AsFrozenReader,
			&Shape::default(),
		) {
			Ok(ours) => ours,
			// Where this reader refuses, the frozen one loses everything but the pair's facts.
			Err(error) => {
				if theirs.get("verdict").is_some() {
					disagreements.push(format!(
						"{name}: refused ({error}) but the frozen reader summarized"
					));
				}
				continue;
			}
		};
		let mut differing = Vec::new();
		differences(&ours, &theirs, "", &mut differing);
		if !differing.is_empty() {
			differing.truncate(6);
			disagreements.push(format!("{name}: {differing:#?}"));
		}
	}
	assert!(disagreements.is_empty(), "{}", disagreements.join("\n"));
	eprintln!("the frozen reader gives the same summary for all 12 variants");
}
