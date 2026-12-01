//! Helper roles: short stand-ins for an arm's node, driver and evaluator, so the whole
//! real-arm path (groups, sampler, record, summary, reading, gate, decision) runs locally in a
//! couple of seconds with no database.
//!
//! They write the same block a real arm writes, in real time: the node ticks on the wall
//! clock, the driver sends batches for the warm-up and the measured interval, and the
//! evaluator reads the observations and writes a verdict that is consistent with them. Their
//! knobs are the controls. Nothing here measures anything.
//!
//! What a block says does not depend on how busy the machine is. The node's ticks begin when
//! the driver does and are stamped with the time each was due; the driver follows the node's
//! ticks and places a fixed number of batches inside each interval between two of them. Two
//! arms with the same plan therefore do the same work, however late a process was scheduled.

use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::exact;
use crate::profile::Shape;

pub const RSS_PREDICATE: &str = "rss median last/first window < limit";

/// What the helper roles of one arm are told. It is a pinned file of a helper profile.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HelperPlan {
	pub shape: Shape,
	/// Ticks in the measured interval, after `shape.warmup_ticks` of warm-up.
	pub measured_ticks: u64,
	/// The RSS at the first tick, and what each tick adds, in KiB.
	pub rss_kib: f64,
	pub rss_step_kib: f64,
	/// The storage-index cache's bytes at the first tick, and what each tick adds.
	pub cache_bytes: f64,
	pub cache_step_bytes: f64,
	/// The cache budget the node's open line reports.
	pub cache_budget: String,
	/// Rows pruned per tick, and the extra rows of every second cycle (a large one).
	pub rows_per_tick: u64,
	pub large_cycle_extra_rows: u64,
	pub batch_rows: u64,
	/// A node that leaves a process behind when it stops.
	#[serde(default)]
	pub node_leaves_a_child: bool,
	/// A driver that never ends.
	#[serde(default)]
	pub driver_hangs: bool,
	/// A node that never reports ready.
	#[serde(default)]
	pub node_never_ready: bool,
	/// A node that leaves a file in its scratch directory.
	#[serde(default)]
	pub node_leaves_scratch: bool,
}

impl HelperPlan {
	pub fn load(path: &Path) -> Result<Self, String> {
		let value = crate::json::read(path)?;
		serde_json::from_value(value).map_err(|error| format!("{}: {error}", path.display()))
	}

	fn tick(&self) -> Duration {
		Duration::from_nanos(self.shape.tick_ns as u64)
	}

	fn total_ticks(&self) -> u64 {
		self.shape.warmup_ticks as u64 + self.measured_ticks
	}
}

fn unix_ms() -> u64 {
	let elapsed = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or_default();
	u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn monotonic_ns() -> u64 {
	let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
	u64::try_from(now.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap_or(0)
}

fn append(path: &Path, line: &Value) -> Result<(), String> {
	let mut file = std::fs::OpenOptions::new()
		.append(true)
		.create(true)
		.open(path)
		.map_err(|error| format!("{}: {error}", path.display()))?;
	// One write for the whole line, so a reader that follows the file sees whole lines.
	file.write_all(format!("{line}\n").as_bytes())
		.map_err(|error| format!("{}: {error}", path.display()))
}

/// The file the driver leaves in the block when it begins; the node's ticks begin then.
const DRIVER_STARTED: &str = "driver-started";
const BATCHES_PER_TICK: u64 = 4;

/// The node's counters as its scrape shows them at a tick.
fn scrape(plan: &HelperPlan, tick: u64) -> String {
	let shape = &plan.shape;
	let period = shape.cycle_period_ticks.max(1.0) as u64;
	// Every second cycle carries a burst just after its start, which makes it large.
	let bursts = tick.div_ceil(2 * period);
	let rows = tick * plan.rows_per_tick + bursts * plan.large_cycle_extra_rows;
	format!(
		"wendelon_storage_table_retention_l2_rows_pruned_total{{kind=\"data\"}} {rows}\n\
		 wendelon_certified_tier_steps_total{{outcome=\"rewritten\"}} {}\n\
		 wendelon_l2_upload_latency_seconds_count {}\n\
		 wendelon_storage_tiered_slabs_total {}\n\
		 wendelon_storage_tiering_failures_total 0\n\
		 wendelon_storage_tiering_pass_errors_total 0\n",
		tick * 3,
		tick / period,
		tick / period,
	)
}

/// The helper node: it reports ready, waits for the driver to begin, ticks on the wall clock
/// until its stop file appears, then writes its final observation and exits. Each tick is
/// stamped with the time it was due, a whole number of ticks after the first.
pub fn node(block: &Path, plan: &HelperPlan) -> Result<i32, String> {
	std::fs::write(
		block.join("node.log"),
		format!(
			"2099-01-01T00:00:00Z  INFO helper node started\n2099-01-01T00:00:00Z  INFO storage index \
			 database opened branch=\"fresh\" cache_budget_bytes={}\n",
			plan.cache_budget
		),
	)
	.map_err(|error| format!("{}: {error}", block.display()))?;
	let observations = block.join("observations.jsonl");
	append(
		&observations,
		&json!({"kind": "start", "note": "readers skip this line"}),
	)?;
	let stop = block.join("stop");
	if !plan.node_never_ready {
		std::fs::write(block.join("node-ready.json"), "{\"ready\":true}\n")
			.map_err(|error| format!("{}: {error}", block.display()))?;
	}
	let driver = block.join(DRIVER_STARTED);
	while !driver.exists() && !stop.exists() {
		std::thread::sleep(Duration::from_millis(1));
	}
	let started = Instant::now();
	let (first_mono_ns, first_wall_ms) = (monotonic_ns(), unix_ms());
	let tick_ns = plan.shape.tick_ns as u64;
	let warmup = plan.shape.warmup_ticks as u64;
	let mut tick = 0u64;
	loop {
		if tick == warmup {
			append(
				&observations,
				&json!({"kind": "reset_ack", "pre_scrape": scrape(plan, tick)}),
			)?;
		}
		let store = |used: f64| {
			json!({"state": "payload", "used_bytes": used as u64, "read_hits": tick * 1000,
				"read_misses": tick, "evictions": 0})
		};
		append(
			&observations,
			&json!({
				"kind": "tick",
				"index": tick,
				"t_mono_ns": first_mono_ns + tick * tick_ns,
				"t_wall_unix_ms": first_wall_ms + tick * tick_ns / 1_000_000,
				"rss_kib": (plan.rss_kib + tick as f64 * plan.rss_step_kib) as u64,
				"decisions": {"current_gid": 100 + tick},
				"redb_cache": {"stores": {
					"storage_index": store(plan.cache_bytes + tick as f64 * plan.cache_step_bytes),
					"pending_finalizations": store(12_608.0),
					"mutation_outcomes": store(8_512.0),
					"drop_reclaim_progress": store(8_512.0),
				}},
				"live_requested": {"bytes": 1000 + tick},
				"metrics": scrape(plan, tick),
			}),
		)?;
		if stop.exists() {
			break;
		}
		tick += 1;
		// The next tick is due one tick after this one was due.
		let due = plan.tick() * u32::try_from(tick).unwrap_or(u32::MAX);
		std::thread::sleep(due.saturating_sub(started.elapsed()));
	}
	append(
		&observations,
		&json!({"kind": "final", "metrics": scrape(plan, tick)}),
	)?;
	if plan.node_leaves_scratch {
		let scratch = std::env::temp_dir().join("left-behind");
		std::fs::write(&scratch, b"scratch")
			.map_err(|error| format!("{}: {error}", scratch.display()))?;
	}
	if plan.node_leaves_a_child {
		// A process the node started and did not wait for.
		std::process::Command::new("sleep")
			.arg("60")
			.spawn()
			.map_err(|error| format!("the node's left-behind child: {error}"))?;
	}
	Ok(0)
}

/// The times of the node's ticks so far, by index, from the whole lines of its observations.
fn tick_times(observations: &Path) -> Result<Vec<u64>, String> {
	let text = match std::fs::read_to_string(observations) {
		Ok(text) => text,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
		Err(error) => return Err(format!("{}: {error}", observations.display())),
	};
	let mut times = Vec::new();
	for line in text
		.split_inclusive('\n')
		.filter(|line| line.ends_with('\n'))
	{
		let line: Value = serde_json::from_str(line)
			.map_err(|error| format!("{}: {error}", observations.display()))?;
		if line["kind"] != "tick" {
			continue;
		}
		match (line["index"].as_u64(), line["t_mono_ns"].as_u64()) {
			(Some(index), Some(time)) if index == times.len() as u64 => times.push(time),
			_ => {
				return Err(format!(
					"{}: a tick is out of order",
					observations.display()
				));
			}
		}
	}
	Ok(times)
}

/// The helper driver: it begins the node's ticks, then follows them through the warm-up and
/// the measured interval, placing its batches inside each interval between two ticks, and
/// ends when the last measured interval is done.
pub fn drive(block: &Path, plan: &HelperPlan) -> Result<i32, String> {
	let batches = block.join("driver-batches.jsonl");
	let observations = block.join("observations.jsonl");
	std::fs::write(block.join(DRIVER_STARTED), "")
		.map_err(|error| format!("{}: {error}", block.display()))?;
	let warmup = plan.shape.warmup_ticks as u64;
	let total = plan.total_ticks();
	// The intervals whose batches are written: interval `k` is between ticks `k` and `k + 1`.
	let mut done = 0u64;
	while done < total {
		let times = tick_times(&observations)?;
		while done < total && done + 1 < times.len() as u64 {
			let (from, to) = (times[done as usize], times[done as usize + 1]);
			for batch in 0..BATCHES_PER_TICK {
				let admit = from + (to - from) * (2 * batch + 1) / (2 * BATCHES_PER_TICK);
				append(
					&batches,
					&json!({
						"index": done * BATCHES_PER_TICK + batch,
						"phase": if done < warmup { "warmup" } else { "measured" },
						"rows": plan.batch_rows,
						"t_sched_ns": admit - 1000,
						"t_admit_ns": admit,
						"t_ack_ns": admit + (batch + 1) * 300_000,
						"ok": true,
					}),
				)?;
			}
			done += 1;
		}
		std::thread::sleep(Duration::from_millis(1));
	}
	if plan.driver_hangs {
		// A driver that never ends: only its cap ends it.
		loop {
			std::thread::sleep(Duration::from_millis(50));
		}
	}
	Ok(0)
}

fn median(mut values: Vec<f64>) -> Option<f64> {
	values.sort_by(f64::total_cmp);
	let n = values.len();
	match n {
		0 => None,
		_ if n % 2 == 1 => Some(values[(n - 1) / 2]),
		_ => Some((values[n / 2 - 1] + values[n / 2]) / 2.0),
	}
}

/// The helper evaluator: a verdict consistent with the block's own observations. The measured
/// interval runs from the first tick after the warm-up to the last tick the driver's interval
/// covers; the RSS predicate compares the medians of its first and last windows.
pub fn evaluate(block: &Path, plan: &HelperPlan) -> Result<i32, String> {
	let read_lines = |name: &str| -> Result<Vec<Value>, String> {
		let path = block.join(name);
		let text = std::fs::read_to_string(&path)
			.map_err(|error| format!("{}: {error}", path.display()))?;
		text.lines()
			.skip(usize::from(name == "observations.jsonl"))
			.map(exact::parse)
			.collect()
	};
	let manifest = crate::json::read(&block.join("manifest.json"))?;
	let window_ns = manifest["rss_window_secs"]
		.as_f64()
		.ok_or("the manifest has no rss_window_secs")?
		* 1e9;
	let limit = manifest["rss_ratio_limit"].as_f64().unwrap_or(1.10);
	let ticks: Vec<(f64, f64, f64)> = read_lines("observations.jsonl")?
		.iter()
		.filter(|line| line["kind"] == "tick")
		.filter_map(|line| {
			Some((
				line["index"].as_f64()?,
				line["t_mono_ns"].as_f64()?,
				line["rss_kib"].as_f64()?,
			))
		})
		.collect();
	let warmup = plan.shape.warmup_ticks;
	let last_index = warmup + plan.measured_ticks as f64;
	let time_of = |index: f64| ticks.iter().find(|tick| tick.0 == index).map(|tick| tick.1);
	let (Some(first_time), Some(last_time)) = (time_of(warmup), time_of(last_index)) else {
		return Err(format!("the observations do not reach tick {last_index}"));
	};
	// One nanosecond either side, so the two boundary ticks are inside the interval.
	let (start, end) = (first_time - 1.0, last_time + 1.0);
	let rss = |from: f64, to: f64| -> Vec<f64> {
		ticks
			.iter()
			.filter(|tick| tick.1 >= from && tick.1 <= to)
			.map(|tick| tick.2)
			.collect()
	};
	let (first, last) = (rss(start, start + window_ns), rss(end - window_ns, end));
	let (Some(first_median), Some(last_median)) = (median(first.clone()), median(last.clone()))
	else {
		return Err("an RSS window holds no tick".to_owned());
	};
	let ratio = last_median / first_median;

	let batches = read_lines("driver-batches.jsonl")?;
	let measured: Vec<&Value> = batches
		.iter()
		.filter(|batch| {
			batch["t_admit_ns"]
				.as_f64()
				.is_some_and(|t| t >= start && t <= end)
		})
		.collect();
	let rows = measured.len() as f64 * plan.batch_rows as f64;
	let rate = rows / ((end - start) / 1e9);
	let failed: Vec<&str> = if ratio >= limit {
		vec![RSS_PREDICATE]
	} else {
		Vec::new()
	};
	let verdict = json!({
		"verdict": if failed.is_empty() { "PASS" } else { "FAIL" },
		"invalid_reasons": [],
		"failed_predicates": failed,
		"detail": {
			"measured_start_ns": start,
			"final_ns": end,
			"rss": {
				"first_median_kib": first_median,
				"last_median_kib": last_median,
				"ratio": ratio,
				"first_samples": first.len(),
				"last_samples": last.len(),
			},
			"workload": {
				"measured_acked_rows": rows,
				"measured_rate_rows_per_sec": rate,
				"min_window_rate_rows_per_sec": rate,
				"errors": 0,
				"incomplete": 0,
			},
		},
	});
	std::fs::write(block.join("verdict.json"), format!("{verdict}\n"))
		.map_err(|error| format!("{}: {error}", block.display()))?;
	Ok(0)
}

/// Runs one helper role: `node`, `drive` or `evaluate`, with `--block DIR --plan FILE`.
pub fn run(role: &str, block: &Path, plan: &Path) -> Result<i32, String> {
	let plan = HelperPlan::load(plan)?;
	match role {
		"node" => node(block, &plan),
		"drive" => drive(block, &plan),
		"evaluate" => evaluate(block, &plan),
		other => Err(format!("{other:?} is not a helper role")),
	}
}
