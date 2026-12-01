//! The helper roles write a block in real time that is consistent with itself: the verdict's
//! interval and medians are the observations' own.

use std::path::Path;
use std::time::Duration;

use nilket_experiment::exact;
use nilket_experiment::helper::{HelperPlan, RSS_PREDICATE, drive, evaluate, node};
use nilket_experiment::profile::Shape;
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

/// A run shape of twenty-millisecond ticks: four of warm-up, cycles every two ticks.
pub fn short_shape() -> Shape {
	Shape {
		tick_ns: 20_000_000.0,
		sample_proximity_ns: 15_000_000.0,
		min_interval_ns: 10_000_000.0,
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

fn plan(rss_step_kib: f64) -> HelperPlan {
	HelperPlan {
		shape: short_shape(),
		measured_ticks: 12,
		rss_kib: 100_000.0,
		rss_step_kib,
		cache_bytes: 20_000_000.0,
		cache_step_bytes: 4_000_000.0,
		cache_budget: "None".to_owned(),
		rows_per_tick: 1000,
		large_cycle_extra_rows: 20_000,
		batch_rows: 410,
		node_leaves_a_child: false,
		driver_hangs: false,
		node_never_ready: false,
		node_leaves_scratch: false,
	}
}

/// Runs the three roles as an arm runs them: the node until the driver is done.
fn block(dir: &Path, plan: &HelperPlan) {
	std::fs::write(
		dir.join("manifest.json"),
		json!({"label": "DIAG", "rss_window_secs": 0.1, "rss_window_min_samples": 4, "rss_ratio_limit": 1.10}).to_string(),
	)
	.unwrap();
	let (node_dir, node_plan) = (dir.to_owned(), plan.clone());
	let running = std::thread::spawn(move || node(&node_dir, &node_plan).unwrap());
	while !dir.join("node-ready.json").exists() {
		std::thread::sleep(Duration::from_millis(1));
	}
	assert_eq!(drive(dir, plan).unwrap(), 0);
	std::fs::write(dir.join("stop"), "").unwrap();
	assert_eq!(running.join().unwrap(), 0);
	assert_eq!(evaluate(dir, plan).unwrap(), 0);
}

fn lines(dir: &Path, name: &str) -> Vec<Value> {
	std::fs::read_to_string(dir.join(name))
		.unwrap()
		.lines()
		.map(|line| exact::parse(line).unwrap())
		.collect()
}

#[test]
fn a_growing_node_fails_the_rss_predicate_and_the_verdict_matches_its_ticks() {
	let dir = TestDir::new("helper-fail");
	block(dir.path(), &plan(4000.0));
	let verdict =
		exact::parse(&std::fs::read_to_string(dir.path().join("verdict.json")).unwrap()).unwrap();
	assert_eq!(verdict["verdict"], "FAIL");
	assert_eq!(verdict["failed_predicates"], json!([RSS_PREDICATE]));
	let rss = &verdict["detail"]["rss"];
	let (first, last) = (
		rss["first_median_kib"].as_f64().unwrap(),
		rss["last_median_kib"].as_f64().unwrap(),
	);
	assert_eq!(rss["ratio"].as_f64().unwrap(), last / first);
	assert!(last / first >= 1.10, "{rss}");
	assert!(rss["first_samples"].as_u64().unwrap() >= 4, "{rss}");

	// The measured interval is from the first tick after the warm-up to the twelfth after it.
	let observations = lines(dir.path(), "observations.jsonl");
	assert_eq!(observations[0]["kind"], "start");
	let time_of = |index: u64| {
		observations
			.iter()
			.find(|o| o["kind"] == "tick" && o["index"] == index)
			.unwrap()["t_mono_ns"]
			.as_f64()
			.unwrap()
	};
	assert_eq!(
		verdict["detail"]["measured_start_ns"].as_f64().unwrap(),
		time_of(4) - 1.0
	);
	assert_eq!(
		verdict["detail"]["final_ns"].as_f64().unwrap(),
		time_of(16) + 1.0
	);
	assert!(observations.iter().any(|o| o["kind"] == "reset_ack"));
	assert_eq!(observations.last().unwrap()["kind"], "final");

	// The driver's batches cover the warm-up and the measured interval, in that order.
	let batches = lines(dir.path(), "driver-batches.jsonl");
	assert_eq!(batches[0]["phase"], "warmup");
	assert_eq!(batches.last().unwrap()["phase"], "measured");
	assert!(
		verdict["detail"]["workload"]["measured_acked_rows"]
			.as_f64()
			.unwrap() > 0.0
	);
	let log = std::fs::read_to_string(dir.path().join("node.log")).unwrap();
	assert!(log.contains("storage index database opened branch=\"fresh\" cache_budget_bytes=None"));
}

#[test]
fn a_flat_node_passes_the_rss_predicate() {
	let dir = TestDir::new("helper-pass");
	block(dir.path(), &plan(100.0));
	let verdict =
		exact::parse(&std::fs::read_to_string(dir.path().join("verdict.json")).unwrap()).unwrap();
	assert_eq!(verdict["verdict"], "PASS", "{verdict}");
	assert_eq!(verdict["failed_predicates"], json!([]));
}
