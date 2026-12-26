//! The stop-before-treatment gate: ten conditions on the default arm's sealed outputs. The
//! treatment arm is admitted only on a GO that a second evaluation reproduces byte for byte.
//!
//! The report has no clock in it, so two evaluations of the same inputs are identical. A missing
//! input fails the condition that needs it; it is never a zero.

use serde_json::{Map, Value, json};

use crate::digest::Sha256Hex;
use crate::json::{at, flag, list, num, show, text};
use crate::profile::{ArmIdentity, GateParams, LifecycleChecks};

pub const CONDITION_NAMES: [&str; 10] = [
	"G1_valid",
	"G2_measurement",
	"G3_e1",
	"G4_exposure",
	"G5_margin",
	"identity",
	"integrity",
	"isolation",
	"cleanup",
	"screens",
];

/// Everything the gate reads besides its thresholds.
#[derive(Clone, Debug)]
pub struct GateInputs {
	pub summary: Value,
	pub admission: Option<Value>,
	pub release: Option<Value>,
	pub started: bool,
	pub aborted: bool,
	/// The arm's recorded exit, as the launcher wrote it (`exit=0`).
	pub arm_exit: Option<String>,
	/// The arm's barrier directory, as the launcher knows it.
	pub barrier_dir: String,
	/// The barrier directory the arm itself recorded.
	pub arm_recorded_barrier: Option<String>,
	pub isolation: Option<Value>,
	pub cleanup: Option<Value>,
	pub serial_id: String,
	pub label_default: String,
	pub label_treatment: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Condition {
	pub name: &'static str,
	pub pass: bool,
	pub detail: String,
}

#[derive(Clone, Debug)]
pub struct GateReport {
	pub conditions: Vec<Condition>,
	value: Value,
}

impl GateReport {
	pub fn go(&self) -> bool {
		self.conditions.iter().all(|condition| condition.pass)
	}

	pub fn failing(&self) -> Vec<&'static str> {
		self.conditions
			.iter()
			.filter(|c| !c.pass)
			.map(|c| c.name)
			.collect()
	}

	pub fn value(&self) -> &Value {
		&self.value
	}

	/// The report as it is written to disk.
	pub fn to_bytes(&self) -> Vec<u8> {
		crate::evidence::json_line(&self.value)
	}
}

/// Proof that the gate said GO and that a second evaluation agreed byte for byte. The treatment
/// arm's admission takes one, and this module's `authorize` is the only way to make one.
#[derive(Clone, Debug)]
pub struct GateGo {
	sha256: Sha256Hex,
}

impl GateGo {
	pub fn sha256(&self) -> &Sha256Hex {
		&self.sha256
	}
}

pub fn authorize(first: &GateReport, recheck: &GateReport) -> Result<GateGo, String> {
	let bytes = first.to_bytes();
	if bytes != recheck.to_bytes() {
		return Err("the gate's recomputation is not identical".to_owned());
	}
	if !first.go() {
		return Err(format!("the gate is STOP: failing {:?}", first.failing()));
	}
	Ok(GateGo {
		sha256: Sha256Hex::of_bytes(&bytes),
	})
}

fn numbers(values: &[u32]) -> Value {
	Value::from(values.to_vec())
}

fn empty_list(value: &Value, path: &str) -> bool {
	list(value, path).is_some_and(Vec::is_empty)
}

/// The failed-predicate list, when it is a list of distinct strings.
fn failed_predicates(summary: &Value) -> Option<Vec<&str>> {
	let items = list(summary, "failed_predicates")?;
	let names: Vec<&str> = items.iter().map(Value::as_str).collect::<Option<_>>()?;
	let mut distinct = names.clone();
	distinct.sort_unstable();
	distinct.dedup();
	(distinct.len() == names.len()).then_some(names)
}

fn valid(params: &GateParams, x: &Value) -> Condition {
	let predicates = failed_predicates(x);
	let non_rss: Vec<&str> = match &predicates {
		Some(names) => names
			.iter()
			.copied()
			.filter(|n| *n != params.rss_predicate)
			.collect(),
		None => vec!["malformed predicate list"],
	};
	let ratio = num(x, "rss.ratio");
	let first = num(x, "rss.first_median_kib");
	let last = num(x, "rss.last_median_kib");
	let ratio_ok = match (ratio, first, last) {
		(Some(ratio), Some(first), Some(last)) => {
			first > 0.0 && (ratio - last / first).abs() <= 1e-9 * ratio
		}
		_ => false,
	};
	let margin = num(x, "m_kib");
	let rss_ok = match (&predicates, ratio, margin) {
		(Some(names), Some(ratio), Some(margin)) if ratio_ok => {
			let over = ratio >= params.rss_ratio_limit;
			names.contains(&params.rss_predicate.as_str()) == over && (margin >= 0.0) == over
		}
		_ => false,
	};
	let verdict = text(x, "verdict");
	let verdict_ok = match (&predicates, verdict) {
		(Some(names), Some(verdict)) => verdict == if names.is_empty() { "PASS" } else { "FAIL" },
		_ => false,
	};
	let block_seal = flag(x, "block_seal_verifies") == Some(true);
	let record_seal = flag(x, "record_seal_verifies") == Some(true);
	Condition {
		name: "G1_valid",
		pass: verdict_ok
			&& rss_ok
			&& non_rss.is_empty()
			&& empty_list(x, "invalid_reasons")
			&& block_seal
			&& record_seal,
		detail: format!(
			"verdict {} (well-formed and consistent: {verdict_ok}); invalid reasons {}; failed \
			 predicates {} (non-RSS: {non_rss:?}); RSS ratio {} consistent with the medians \
			 {ratio_ok}, with the predicate list and the margin {rss_ok}; seals block \
			 {block_seal} record {record_seal}",
			show(x, "verdict"),
			show(x, "invalid_reasons"),
			show(x, "failed_predicates"),
			show(x, "rss.ratio"),
		),
	}
}

fn measurement(params: &GateParams, expect: &ArmIdentity, x: &Value) -> Condition {
	let e4 = |field: &str| num(x, &format!("evidence.e4.{field}"));
	let windows = match (e4("first_n"), e4("last_n"), e4("min_samples")) {
		(Some(first), Some(last), Some(min)) => {
			first >= params.window_min_samples
				&& last >= params.window_min_samples
				&& first >= min
				&& last >= min
		}
		_ => false,
	};
	let payloads = match (e4("window_ticks"), e4("window_ticks_four_payloads")) {
		(Some(ticks), Some(with_payloads)) => ticks > 0.0 && with_payloads == ticks,
		_ => false,
	};
	let live = match (e4("measured_ticks"), e4("measured_ticks_live")) {
		(Some(ticks), Some(live)) => ticks > 0.0 && live == ticks,
		_ => false,
	};
	let samplers = text(x, "evidence.sampler_exit") == Some("0")
		&& text(x, "evidence.pressure_sampler_exit") == Some("0");
	let zero = |path: &str| num(x, path) == Some(0.0);
	let work = zero("work.errors")
		&& zero("work.incomplete")
		&& zero("process.drive_exit_code")
		&& zero("process.node_exit_code")
		&& zero("cgroup.oom_kill");
	let coverage = coverage(params, x);
	let open_lines = list(x, "selection.open_lines");
	let selection = open_lines.is_some_and(|lines| {
		lines.len() == 1
			&& text(&lines[0], "branch") == Some("fresh")
			&& text(&lines[0], "budget") == Some(cache_budget(expect))
	});
	Condition {
		name: "G2_measurement",
		pass: windows && payloads && live && samplers && work && coverage && selection,
		detail: format!(
			"windows {}/{} (min {}), payload ticks {}/{}, LIVE {}/{}, samplers {}/{}; errors {} \
			 incomplete {} driver {} node {} oom {}; coverage {}/{}; open lines {}",
			show(x, "evidence.e4.first_n"),
			show(x, "evidence.e4.last_n"),
			show(x, "evidence.e4.min_samples"),
			show(x, "evidence.e4.window_ticks_four_payloads"),
			show(x, "evidence.e4.window_ticks"),
			show(x, "evidence.e4.measured_ticks_live"),
			show(x, "evidence.e4.measured_ticks"),
			show(x, "evidence.sampler_exit"),
			show(x, "evidence.pressure_sampler_exit"),
			show(x, "work.errors"),
			show(x, "work.incomplete"),
			show(x, "process.drive_exit_code"),
			show(x, "process.node_exit_code"),
			show(x, "cgroup.oom_kill"),
			show(x, "pair.contention.usable"),
			show(x, "pair.contention.expected_intervals"),
			show(x, "selection.open_lines"),
		),
	}
}

/// Enough of the measured intervals carry pressure data.
pub fn coverage(params: &GateParams, x: &Value) -> bool {
	match (
		num(x, "pair.contention.expected_intervals"),
		num(x, "pair.contention.usable"),
	) {
		(Some(expected), Some(usable)) => {
			expected > 0.0 && usable >= params.coverage_min_fraction * expected
		}
		_ => false,
	}
}

fn payload_exposure(params: &GateParams, x: &Value) -> Condition {
	let early = num(x, "payload.si_first_median_kib");
	let late = num(x, "payload.si_last_median_kib");
	Condition {
		name: "G3_e1",
		pass: matches!((early, late), (Some(early), Some(late))
			if late - early >= params.payload_delta_min_kib && late >= params.payload_late_min_kib),
		detail: format!(
			"payload early {} late {} KiB",
			show(x, "payload.si_first_median_kib"),
			show(x, "payload.si_last_median_kib")
		),
	}
}

/// The tier exposure rule is met and the generation kept advancing.
pub fn tier_exposure(params: &GateParams, x: &Value) -> bool {
	flag(x, "tier.exposure_rule_met") == Some(true)
		&& num(x, "generation.non_advancing")
			.is_some_and(|ticks| ticks <= params.max_non_advancing_ticks)
}

fn exposure(params: &GateParams, x: &Value) -> Condition {
	Condition {
		name: "G4_exposure",
		pass: tier_exposure(params, x),
		detail: format!(
			"tier windows {}, large {}; non-advancing {}",
			show(x, "tier.windows"),
			show(x, "tier.large"),
			show(x, "generation.non_advancing")
		),
	}
}

fn margin(params: &GateParams, x: &Value) -> Condition {
	Condition {
		name: "G5_margin",
		pass: num(x, "m_kib").is_some_and(|margin| margin > params.margin_min_kib),
		detail: format!(
			"margin {} KiB (> {})",
			show(x, "m_kib"),
			params.margin_min_kib
		),
	}
}

/// The cache budget a profile names for an arm. A profile that names none matches no summary:
/// the cache pair's rules never pass on a budget that was not stated.
pub fn cache_budget(expect: &ArmIdentity) -> &str {
	expect
		.cache_budget
		.as_deref()
		.unwrap_or("(the profile names no cache budget)")
}

/// Where the summary does not name the arm this profile expects, for any question: the node
/// build, the arm, the run label and the manifest. Each mismatch carries the raw value.
pub fn binding_mismatches(expect: &ArmIdentity, label: &str, x: &Value) -> Vec<String> {
	[
		("node_binary_sha256", expect.node_binary_sha256.as_str()),
		("evidence.pair_arm", expect.pair_arm.as_str()),
		("evidence.run_label", label),
		("label", expect.manifest_label.as_str()),
		("manifest_sha256", expect.manifest_sha256.as_str()),
	]
	.into_iter()
	.filter(|(path, expected)| text(x, path) != Some(expected))
	.map(|(path, expected)| format!("{path} is {}, not {expected:?}", show(x, path)))
	.collect()
}

/// Where the summary does not name the arm this profile expects: binary, arm, budget, run
/// label, manifest, placement. Each mismatch carries the raw value it found.
pub fn identity_mismatches(expect: &ArmIdentity, label: &str, x: &Value) -> Vec<String> {
	let placement = |field: &str| format!("pair.placement_check.{field}");
	let mut mismatches = Vec::new();
	let mut expect_text = |path: &str, expected: &str| {
		if text(x, path) != Some(expected) {
			mismatches.push(format!("{path} is {}, not {expected:?}", show(x, path)));
		}
	};
	expect_text("node_binary_sha256", &expect.node_binary_sha256);
	expect_text("evidence.pair_arm", &expect.pair_arm);
	expect_text("storage_index_cache_budget", cache_budget(expect));
	expect_text("evidence.run_label", label);
	expect_text("label", &expect.manifest_label);
	expect_text("manifest_sha256", &expect.manifest_sha256);
	expect_text("evidence.invalid_txt", "");
	expect_text("block_device", &expect.block_device);
	expect_text(
		&placement("at_node_check.node_memory_max"),
		&expect.node_memory_max,
	);
	expect_text(
		&placement("at_node_check.node_memory_swap_max"),
		&expect.node_memory_swap_max,
	);
	let mut expect_that = |holds: bool, path: &str, what: &str| {
		if !holds {
			mismatches.push(format!("{path} is {}, not {what}", show(x, path)));
		}
	};
	expect_that(flag(x, "stand_in") == Some(false), "stand_in", "false");
	expect_that(
		flag(x, "evidence.treatment_and_roles_verified") == Some(true),
		"evidence.treatment_and_roles_verified",
		"true",
	);
	expect_that(
		at(x, "pair.arm_cpus") == Some(&numbers(&expect.arm_cpus)),
		"pair.arm_cpus",
		"the profile's CPUs",
	);
	for path in ["bad_thread_masks", "bad_cgroups"] {
		expect_that(
			empty_list(x, &placement(path)),
			&placement(path),
			"an empty list",
		);
	}
	let seen = match (
		num(x, &placement("samples")),
		num(x, &placement("expected")),
	) {
		(Some(samples), Some(expected)) => expected > 0.0 && samples >= 0.9 * expected,
		_ => false,
	};
	expect_that(
		seen,
		&placement("samples"),
		"at least 90 % of the expected intervals",
	);
	expect_that(
		num(x, &placement("node_threads_seen")).is_some_and(|threads| threads > 0.0),
		&placement("node_threads_seen"),
		"above zero",
	);
	mismatches
}

/// The summary names the arm this profile expects.
pub fn identity_matches(expect: &ArmIdentity, label: &str, x: &Value) -> bool {
	identity_mismatches(expect, label, x).is_empty()
}

fn identity(expect: &ArmIdentity, label: &str, x: &Value) -> Condition {
	Condition {
		name: "identity",
		pass: identity_matches(expect, label, x),
		detail: format!(
			"stand-in {}; node {}; arm {}; budget {}; label {}; manifest {} {}; roles {}; \
			 invalid {}; cpus {}; device {}; caps {}/{}; bad masks {} cgroups {}; placement \
			 {}/{}, node threads {}",
			show(x, "stand_in"),
			show(x, "node_binary_sha256"),
			show(x, "evidence.pair_arm"),
			show(x, "storage_index_cache_budget"),
			show(x, "evidence.run_label"),
			show(x, "label"),
			show(x, "manifest_sha256"),
			show(x, "evidence.treatment_and_roles_verified"),
			show(x, "evidence.invalid_txt"),
			show(x, "pair.arm_cpus"),
			show(x, "block_device"),
			show(x, "pair.placement_check.at_node_check.node_memory_max"),
			show(x, "pair.placement_check.at_node_check.node_memory_swap_max"),
			show(x, "pair.placement_check.bad_thread_masks"),
			show(x, "pair.placement_check.bad_cgroups"),
			show(x, "pair.placement_check.samples"),
			show(x, "pair.placement_check.expected"),
			show(x, "pair.placement_check.node_threads_seen"),
		),
	}
}

/// The arm ran once, under this pair's admission, to its own exit, behind its own barrier.
pub fn integrity(inputs: &GateInputs) -> Condition {
	let x = &inputs.summary;
	let (a, b) = (
		inputs.label_default.as_str(),
		inputs.label_treatment.as_str(),
	);
	let admission_ok = inputs.admission.as_ref().is_some_and(|admission| {
		at(admission, "labels") == Some(&json!([a]))
			&& text(admission, "mode") == Some("serial-default")
			&& at(admission, "pair") == Some(&json!([a, b]))
			&& text(admission, "serial_id") == Some(inputs.serial_id.as_str())
			&& at(x, "pair.admitted") == Some(admission)
	});
	let released = inputs
		.release
		.as_ref()
		.is_some_and(|release| num(release, "released_unix_ns").is_some());
	let barrier_ok = inputs.arm_recorded_barrier.as_deref() == Some(inputs.barrier_dir.as_str())
		&& text(x, "pair.barrier.outcome") == Some("released");
	Condition {
		name: "integrity",
		pass: inputs.arm_exit.as_deref() == Some("exit=0")
			&& admission_ok
			&& inputs.started
			&& released
			&& !inputs.aborted
			&& barrier_ok,
		detail: format!(
			"arm {}; admission {}; started {}; release {}; abort {}; the arm's barrier {}, \
			 outcome {}",
			inputs.arm_exit.as_deref().unwrap_or("exit missing"),
			if admission_ok {
				"serial-default for this pair and serial id"
			} else {
				"NOT ACCEPTED"
			},
			inputs.started,
			if released { "published" } else { "absent" },
			inputs.aborted,
			if inputs.arm_recorded_barrier.as_deref() == Some(inputs.barrier_dir.as_str()) {
				"is this directory"
			} else {
				"is ANOTHER directory"
			},
			show(x, "pair.barrier.outcome"),
		),
	}
}

/// The default arm's isolation reading is clear, adequate, of this arm, and by the pinned reader.
pub fn isolation(params: &LifecycleChecks, inputs: &GateInputs) -> Condition {
	let reading = inputs.isolation.as_ref();
	let reader_ok = match (&params.isolation_reader_sha256, reading) {
		(Some(pinned), Some(reading)) => text(reading, "reader_sha256") == Some(pinned.as_str()),
		_ => false,
	};
	let pass = reading.is_some_and(|reading| {
		text(reading, "result") == Some(params.isolation_clear.as_str())
			&& flag(reading, "adequate") == Some(true)
			&& text(reading, "label") == Some(inputs.label_default.as_str())
	}) && reader_ok;
	let detail = match reading {
		Some(reading) => format!(
			"{}; adequate {}; reasons {}; reader {}",
			show(reading, "result"),
			show(reading, "adequate"),
			show(reading, "reasons"),
			if reader_ok {
				"pinned"
			} else {
				"NOT the pinned reader"
			},
		),
		None => "no isolation read".to_owned(),
	};
	Condition {
		name: "isolation",
		pass,
		detail,
	}
}

/// The default arm's census is complete and clean.
pub fn cleanup(params: &LifecycleChecks, inputs: &GateInputs) -> Condition {
	cleanup_of(params, inputs.cleanup.as_ref(), &inputs.label_default)
}

/// An arm's census is of that arm, complete, with every source read and every count zero. A
/// census that is missing, unreadable in part, or that reports a group it could not remove
/// does not pass.
pub fn cleanup_of(params: &LifecycleChecks, census: Option<&Value>, label: &str) -> Condition {
	let Some(census) = census else {
		return Condition {
			name: "cleanup",
			pass: false,
			detail: "no cleanup census".to_owned(),
		};
	};
	let sources = at(census, "sources").and_then(Value::as_object);
	let sources_ok = sources.is_some_and(|sources| {
		sources.len() == params.census_sources
			&& sources
				.values()
				.all(|source| flag(source, "ok") == Some(true))
	});
	let counts_ok = !params.census_counts.is_empty()
		&& params
			.census_counts
			.iter()
			.all(|count| num(census, count) == Some(0.0));
	let unavailable: Vec<&String> = sources
		.map(|sources| {
			sources
				.iter()
				.filter(|(_, s)| flag(s, "ok") != Some(true))
				.map(|(k, _)| k)
				.collect()
		})
		.unwrap_or_default();
	let counts: Vec<String> = params
		.census_counts
		.iter()
		.map(|c| format!("{c} {}", show(census, c)))
		.collect();
	Condition {
		name: "cleanup",
		pass: text(census, "label") == Some(label)
			&& text(census, "kind") == Some(params.census_kind.as_str())
			&& flag(census, "complete") == Some(true)
			&& sources_ok
			&& counts_ok,
		detail: format!(
			"{}; complete {}; unavailable {unavailable:?}",
			counts.join(", "),
			show(census, "complete")
		),
	}
}

/// One arm's readings for the two kept screens, over its usable measured intervals: foreign
/// CPU on the arm's reserved cores, and host memory pressure.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScreenReading {
	pub usable: usize,
	/// The mean foreign CPU in cores; `None` with no usable interval.
	pub foreign_mean: Option<f64>,
	/// The longest run of intervals over the run threshold.
	pub foreign_longest_run: usize,
	/// The intervals with host memory "full" over its threshold.
	pub memory_over: usize,
}

impl ScreenReading {
	/// Foreign CPU on the arm's cores: the mean over its bound, or a long enough run.
	pub fn cpu_fires(&self, params: &GateParams) -> bool {
		self.foreign_mean.unwrap_or(0.0) > params.screens.foreign_cpu_mean_max_cores
			|| self.foreign_longest_run >= params.screens.foreign_cpu_run_intervals
	}

	/// Host memory pressure in too large a share of the usable intervals.
	pub fn memory_fires(&self, params: &GateParams) -> bool {
		self.memory_over as f64 / self.usable.max(1) as f64
			> params.screens.host_memory_full_intervals_max_fraction
	}
}

pub fn screen_reading(params: &GateParams, x: &Value) -> ScreenReading {
	const FIELDS: [&str; 7] = [
		"node_cpu_some",
		"node_io_some",
		"node_mem_some",
		"host_io_full",
		"host_mem_full",
		"dev_util",
		"foreign_cores",
	];
	let screens = &params.screens;
	let usable: Vec<&Value> = list(x, "pair.contention.per_interval")
		.map(|intervals| {
			intervals
				.iter()
				.filter(|interval| {
					!matches!(
						at(interval, "data"),
						None | Some(Value::Null | Value::Bool(false))
					) && FIELDS.iter().all(|field| num(interval, field).is_some())
				})
				.collect()
		})
		.unwrap_or_default();
	let foreign: Vec<f64> = usable
		.iter()
		.filter_map(|interval| num(interval, "foreign_cores"))
		.collect();
	let mut longest = 0usize;
	let mut current = 0usize;
	for cores in &foreign {
		current = if *cores > screens.foreign_cpu_run_cores {
			current + 1
		} else {
			0
		};
		longest = longest.max(current);
	}
	ScreenReading {
		usable: usable.len(),
		foreign_mean: (!foreign.is_empty())
			.then(|| foreign.iter().sum::<f64>() / foreign.len() as f64),
		foreign_longest_run: longest,
		memory_over: usable
			.iter()
			.filter(|interval| {
				num(interval, "host_mem_full")
					.is_some_and(|full| full > screens.host_memory_full_fraction)
			})
			.count(),
	}
}

/// The gate's screens condition on the default arm: at least one usable interval, and
/// neither screen fires.
pub fn screens_clear(params: &GateParams, x: &Value) -> (bool, String) {
	let reading = screen_reading(params, x);
	if reading.usable == 0 {
		return (false, "no usable interval".to_owned());
	}
	let screens = &params.screens;
	let detail = format!(
		"foreign CPU on the arm's reserved cores: mean {} core (fires > {}), longest run over \
		 {} core {} intervals (fires >= {}); host memory full > {} in {} of {} usable intervals \
		 (fires > {})",
		reading.foreign_mean.unwrap_or(0.0),
		screens.foreign_cpu_mean_max_cores,
		screens.foreign_cpu_run_cores,
		reading.foreign_longest_run,
		screens.foreign_cpu_run_intervals,
		screens.host_memory_full_fraction,
		reading.memory_over,
		reading.usable,
		screens.host_memory_full_intervals_max_fraction,
	);
	(
		!reading.cpu_fires(params) && !reading.memory_fires(params),
		detail,
	)
}

/// The five conditions on the default arm's measurement alone, which the paired decision
/// checks again on the sealed summaries.
pub fn interpretation(params: &GateParams, expect: &ArmIdentity, x: &Value) -> Vec<Condition> {
	vec![
		valid(params, x),
		measurement(params, expect, x),
		payload_exposure(params, x),
		exposure(params, x),
		margin(params, x),
	]
}

pub fn evaluate(params: &GateParams, expect: &ArmIdentity, inputs: &GateInputs) -> GateReport {
	let x = &inputs.summary;
	let mut conditions = interpretation(params, expect, x);
	conditions.push(identity(expect, &inputs.label_default, x));
	conditions.push(integrity(inputs));
	let lifecycle = params.lifecycle();
	conditions.push(isolation(&lifecycle, inputs));
	conditions.push(cleanup(&lifecycle, inputs));
	let (clear, detail) = screens_clear(params, x);
	conditions.push(Condition {
		name: "screens",
		pass: clear,
		detail,
	});
	debug_assert!(conditions.iter().map(|c| c.name).eq(CONDITION_NAMES));

	report(
		"serial-gate",
		conditions,
		inputs,
		json!({
			"verdict": at(x, "verdict"),
			"invalid_reasons": at(x, "invalid_reasons"),
			"failed_predicates": at(x, "failed_predicates"),
			"rss_ratio": at(x, "rss.ratio"),
			"m_default_kib": at(x, "m_kib"),
		}),
	)
}

/// The gate's report from its conditions: GO only if every one passes. `detail` is what the
/// question's own report shows of the default arm.
pub fn report(
	kind: &str,
	conditions: Vec<Condition>,
	inputs: &GateInputs,
	detail: Value,
) -> GateReport {
	let go = conditions.iter().all(|condition| condition.pass);
	let mut by_name = Map::new();
	for condition in &conditions {
		by_name.insert(
			condition.name.to_owned(),
			json!({"pass": condition.pass, "detail": condition.detail}),
		);
	}
	let failing: Vec<&str> = conditions
		.iter()
		.filter(|c| !c.pass)
		.map(|c| c.name)
		.collect();
	let value = json!({
		"kind": kind,
		"result": if go { "GO" } else { "STOP" },
		"failing": failing,
		"serial_id": inputs.serial_id,
		"pair": [inputs.label_default, inputs.label_treatment],
		"conditions": by_name,
		"report": detail,
		"rule": "GO only if every condition passes; any failure spends the default start and \
				 ends the pair (no treatment admission, no replacement)",
	});
	GateReport { conditions, value }
}
