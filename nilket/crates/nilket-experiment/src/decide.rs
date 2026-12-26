//! The paired decision over two sealed arm summaries, rule for rule the frozen serial decision.
//!
//! M is an arm's RSS margin in KiB (the summary's `m_kib`) and D = M_default - M_treatment.
//! The checks are kept apart by what they are about:
//!
//! - `gate`: the default arm alone reproduces the decision problem (its margin and its cache
//!   and tier exposure). These thresholds apply to the default arm only.
//! - `evidence`: each arm carries its own verified evidence (seals, identity, verdict,
//!   complete sampling, placement, admission, release), and the pair's order record holds.
//! - `selection`, `treatment_exposure`, `work_match`, `screens_clear`, `isolation_clear`.
//! - `cost`: what the treatment costs against the default.
//!
//! A missing or mistyped input fails the check that reads it; it is never a zero. Whatever
//! fails, both raw verdicts are kept in the result.

use serde_json::{Value, json};

use crate::gate;
use crate::json::{at, flag, list, num, text};
use crate::profile::{ArmIdentity, DecisionParams, GateParams};

pub const FAVOURS: &str = "FAVOURS FURTHER EVALUATION";
pub const DOES_NOT_FAVOUR: &str = "DOES NOT FAVOUR";
pub const INCONCLUSIVE: &str = "INCONCLUSIVE";

/// Every numeric input of the gate, the work match, the cost and the margin.
pub const REQUIRED_NUMBERS: [&str; 22] = [
	"m_kib",
	"rss.first_median_kib",
	"rss.last_median_kib",
	"payload.si_first_median_kib",
	"payload.si_last_median_kib",
	"work.measured_acked_rows",
	"work.rate",
	"work.min_window",
	"work.errors",
	"work.incomplete",
	"generation.gid_last_measured",
	"generation.non_advancing",
	"tier.windows",
	"tier.large",
	"tier.large_first",
	"tier.large_last",
	"tier.rows_pruned",
	"tier.rewritten",
	"latency_ms.median",
	"latency_ms.p99",
	"cgroup.memory_peak",
	"cgroup.memory_max",
];

pub struct DecisionInputs<'a> {
	pub gate: &'a GateParams,
	pub decision: &'a DecisionParams,
	pub default_identity: &'a ArmIdentity,
	pub treatment_identity: &'a ArmIdentity,
	pub default: &'a Value,
	pub treatment: &'a Value,
	pub default_isolation: Option<&'a Value>,
	pub treatment_isolation: Option<&'a Value>,
	/// The digest of the gate that admitted the treatment arm, when the caller holds it. The
	/// treatment admission must then name exactly this gate; without it, it must name one.
	pub gate_sha256: Option<&'a str>,
	/// A live run's arm labels. With them, each summary must also bind to its profile identity
	/// and carry a recognized verdict; without them the decision is a historical replay under
	/// the frozen table alone.
	pub live: Option<LiveLabels<'a>>,
}

/// A value as it reads inside a failure message: a string bare, anything else as JSON.
fn shown(value: &Value, path: &str) -> String {
	match at(value, path) {
		Some(Value::String(text)) => text.clone(),
		Some(other) => other.to_string(),
		None => "null".to_owned(),
	}
}

/// The field is present and empty: an empty list, object or string, or the number zero.
/// Absent, null, false and true are not empty, so a list that must be empty fails closed.
fn empty(value: &Value, path: &str) -> bool {
	match at(value, path) {
		Some(Value::Array(items)) => items.is_empty(),
		Some(Value::Object(fields)) => fields.is_empty(),
		Some(Value::String(text)) => text.is_empty(),
		Some(Value::Number(number)) => number.as_f64() == Some(0.0),
		_ => false,
	}
}

fn is(value: &Value, path: &str, expected: &str) -> bool {
	text(value, path) == Some(expected)
}

fn zero(value: &Value, path: &str) -> bool {
	num(value, path) == Some(0.0)
}

fn at_least(value: Option<f64>, bound: f64) -> bool {
	value.is_some_and(|value| value >= bound)
}

fn at_most(value: Option<f64>, bound: f64) -> bool {
	value.is_some_and(|value| value <= bound)
}

fn difference(a: Option<f64>, b: Option<f64>) -> Option<f64> {
	Some(a? - b?)
}

fn within(a: Option<f64>, b: Option<f64>, fraction: f64) -> bool {
	matches!((a, b), (Some(a), Some(b)) if (a - b).abs() <= fraction * a.max(b))
}

fn close(a: Option<f64>, b: Option<f64>, limit: f64) -> bool {
	matches!((a, b), (Some(a), Some(b)) if (a - b).abs() <= limit)
}

/// The failed predicates other than the RSS one, or `None` when the list is not a list.
fn non_rss_predicates<'a>(summary: &'a Value, rss_predicate: &str) -> Option<Vec<&'a Value>> {
	let predicates = list(summary, "failed_predicates")?;
	Some(
		predicates
			.iter()
			.filter(|p| p.as_str() != Some(rss_predicate))
			.collect(),
	)
}

/// One arm's own evidence: everything that must hold before its numbers are read.
fn arm_evidence(
	inputs: &DecisionInputs<'_>,
	x: &Value,
	identity: &ArmIdentity,
	admission_mode: &str,
) -> Vec<String> {
	let arm = identity.pair_arm.as_str();
	let mut failures = Vec::new();
	let mut fail = |failed: bool, what: String| {
		if failed {
			failures.push(format!("{arm}: {what}"));
		}
	};
	fail(
		flag(x, "block_seal_verifies") != Some(true),
		"block seal does not verify".into(),
	);
	fail(
		flag(x, "record_seal_verifies") != Some(true),
		"record seal does not verify".into(),
	);
	fail(
		!is(x, "node_binary_sha256", &identity.node_binary_sha256),
		format!("node is not the intended {arm} build"),
	);
	fail(
		!is(x, "evidence.pair_arm", arm),
		format!("the record does not name arm {arm}"),
	);
	fail(
		flag(x, "evidence.treatment_and_roles_verified") != Some(true),
		"treatment and roles not verified".into(),
	);
	fail(
		!is(x, "evidence.invalid_txt", ""),
		format!(
			"sealed invalid instrumentation: {}",
			shown(x, "evidence.invalid_txt")
		),
	);
	fail(is(x, "verdict", "INVALID"), "verdict INVALID".into());
	fail(
		!empty(x, "invalid_reasons"),
		format!("invalid reasons {}", shown(x, "invalid_reasons")),
	);
	match non_rss_predicates(x, &inputs.gate.rss_predicate) {
		Some(others) => fail(
			!others.is_empty(),
			format!("non-RSS correctness failure {}", json!(others)),
		),
		None => fail(
			true,
			format!(
				"the failed predicates are not a list: {}",
				shown(x, "failed_predicates")
			),
		),
	}
	fail(
		!zero(x, "work.errors") || !zero(x, "work.incomplete"),
		"workload errors or incomplete batches".into(),
	);
	let missing: Vec<&str> = REQUIRED_NUMBERS
		.iter()
		.copied()
		.filter(|path| num(x, path).is_none())
		.collect();
	fail(
		!missing.is_empty(),
		format!("missing input(s): {}", missing.join(", ")),
	);

	let e4 = |field: &str| num(x, &format!("evidence.e4.{field}"));
	let windows = match (e4("first_n"), e4("last_n"), e4("min_samples")) {
		(Some(first), Some(last), Some(min)) => first >= min && last >= min,
		_ => false,
	};
	fail(
		!windows,
		format!(
			"an RSS window under {} samples",
			shown(x, "evidence.e4.min_samples")
		),
	);
	let complete = |ticks: Option<f64>, with: Option<f64>| {
		ticks.is_some_and(|ticks| ticks != 0.0 && with == Some(ticks))
	};
	fail(
		!complete(e4("window_ticks"), e4("window_ticks_four_payloads")),
		"not all four cache payloads on every window tick".into(),
	);
	fail(
		!complete(e4("measured_ticks"), e4("measured_ticks_live")),
		"LIVE missing on a measured tick".into(),
	);
	fail(
		!is(x, "evidence.sampler_exit", "0") || !is(x, "evidence.pressure_sampler_exit", "0"),
		format!(
			"incomplete sampling (sampler exit {}, pressure sampler exit {})",
			shown(x, "evidence.sampler_exit"),
			shown(x, "evidence.pressure_sampler_exit")
		),
	);

	let placement = |field: &str| format!("pair.placement_check.{field}");
	fail(
		matches!(at(x, &placement("at_node_check")), None | Some(Value::Null)),
		"no placement record at the node check".into(),
	);
	fail(
		!is(
			x,
			&placement("at_node_check.node_memory_max"),
			&identity.node_memory_max,
		) || !is(
			x,
			&placement("at_node_check.node_memory_swap_max"),
			&identity.node_memory_swap_max,
		),
		format!(
			"node caps are not {} and swap {}",
			identity.node_memory_max, identity.node_memory_swap_max
		),
	);
	let sampled = match (
		num(x, &placement("samples")),
		num(x, &placement("expected")),
	) {
		(Some(samples), Some(expected)) => expected != 0.0 && samples >= 0.9 * expected,
		_ => false,
	};
	fail(
		!sampled,
		format!(
			"placement samples {} of {} expected intervals",
			shown(x, &placement("samples")),
			shown(x, &placement("expected"))
		),
	);
	fail(
		!empty(x, &placement("bad_thread_masks")),
		"thread masks outside the arm".into(),
	);
	fail(
		!empty(x, &placement("bad_cgroups")),
		"processes outside the arm unit".into(),
	);
	fail(
		!num(x, &placement("node_threads_seen")).is_some_and(|threads| threads != 0.0),
		"no node thread in the placement samples".into(),
	);
	fail(
		!is(x, "pair.barrier.outcome", "released"),
		format!(
			"barrier not released ({})",
			shown(x, "pair.barrier.outcome")
		),
	);
	let alone = at(x, "evidence.run_label")
		.is_some_and(|label| at(x, "pair.admitted.labels") == Some(&json!([label])));
	fail(
		!alone || !is(x, "pair.admitted.mode", admission_mode),
		format!("no serial admission naming this arm alone as the {arm}"),
	);
	fail(
		matches!(at(x, "pair.release"), None | Some(Value::Null)),
		"no published release".into(),
	);
	fail(
		num(x, "pair.first_batch.t_admit_ns").is_none(),
		"no first admission time".into(),
	);
	let covered = match (
		num(x, "pair.contention.usable"),
		num(x, "pair.contention.expected_intervals"),
	) {
		(Some(usable), Some(expected)) => expected != 0.0 && usable >= 0.9 * expected,
		_ => false,
	};
	fail(
		!covered,
		format!(
			"contention coverage {} of {} expected intervals",
			shown(x, "pair.contention.usable"),
			shown(x, "pair.contention.expected_intervals")
		),
	);
	failures
}

/// The pair's own record: two different arms that name each other, admitted in order in one
/// serial run on the same CPUs and device.
fn pair_evidence(inputs: &DecisionInputs<'_>) -> Vec<String> {
	let (d, t) = (inputs.default, inputs.treatment);
	let mut failures = Vec::new();
	let mut fail = |failed: bool, what: &str| {
		if failed {
			failures.push(what.to_owned());
		}
	};
	let label_d = at(d, "evidence.run_label").unwrap_or(&Value::Null);
	let label_t = at(t, "evidence.run_label").unwrap_or(&Value::Null);
	fail(label_d == label_t, "the arms share a label");
	fail(
		!is(
			d,
			"evidence.other_arm_node",
			&inputs.treatment_identity.node_binary_sha256,
		) || !is(
			t,
			"evidence.other_arm_node",
			&inputs.default_identity.node_binary_sha256,
		),
		"the arms are not each other's pair",
	);
	let pair = json!([label_d, label_t]);
	fail(
		at(d, "pair.admitted.pair") != Some(&pair) || at(t, "pair.admitted.pair") != Some(&pair),
		"order: the admissions do not name this pair [default, treatment]",
	);
	let serial = text(d, "pair.admitted.serial_id");
	fail(
		serial.is_none() || at(t, "pair.admitted.serial_id") != at(d, "pair.admitted.serial_id"),
		"order: the admissions are not one serial run (serial id)",
	);
	fail(
		at(t, "pair.admitted.after").unwrap_or(&Value::Null) != label_d,
		"order: the treatment admission is not after the default",
	);
	let named = text(t, "pair.admitted.gate_sha256");
	fail(
		named.is_none(),
		"order: the treatment admission names no gate",
	);
	fail(
		inputs
			.gate_sha256
			.is_some_and(|gate| named.is_some_and(|named| named != gate)),
		"order: the treatment admission names another gate",
	);
	let ordered = matches!(
		(num(t, "pair.first_batch.t_admit_ns"), num(d, "pair.final_ns")),
		(Some(first), Some(last)) if first > last
	);
	fail(
		!ordered,
		"order: the treatment's first admission is not after the default's final capture",
	);
	let cpus = Value::from(inputs.default_identity.arm_cpus.clone());
	fail(
		at(d, "pair.arm_cpus") != Some(&cpus) || at(t, "pair.arm_cpus") != Some(&cpus),
		"order: the arms did not both run on the pair's CPUs",
	);
	let device = inputs.default_identity.block_device.as_str();
	fail(
		!is(d, "block_device", device) || !is(t, "block_device", device),
		"order: the arms did not both use the pair's block device",
	);
	failures
}

fn open_line_selected(summary: &Value, budget: &str) -> bool {
	list(summary, "selection.open_lines").is_some_and(|lines| {
		lines.len() == 1 && is(&lines[0], "branch", "fresh") && is(&lines[0], "budget", budget)
	})
}

fn tier_exposed(inputs: &DecisionInputs<'_>, summary: &Value) -> bool {
	flag(summary, "tier.exposure_rule_met") == Some(true)
		&& at_most(
			num(summary, "generation.non_advancing"),
			inputs.gate.max_non_advancing_ticks,
		)
}

/// The default arm alone reproduces the decision problem. Default-only thresholds.
fn interpretation_gate(inputs: &DecisionInputs<'_>) -> bool {
	let d = inputs.default;
	let early = num(d, "payload.si_first_median_kib");
	let late = num(d, "payload.si_last_median_kib");
	!is(d, "verdict", "INVALID")
		&& empty(d, "invalid_reasons")
		&& zero(d, "work.errors")
		&& zero(d, "work.incomplete")
		&& num(d, "m_kib").is_some_and(|margin| margin > inputs.decision.tolerance_kib)
		&& at_least(difference(late, early), inputs.gate.payload_delta_min_kib)
		&& at_least(late, inputs.gate.payload_late_min_kib)
		&& tier_exposed(inputs, d)
		&& open_line_selected(d, gate::cache_budget(inputs.default_identity))
}

fn selection(inputs: &DecisionInputs<'_>) -> bool {
	let late_d = num(inputs.default, "payload.si_last_median_kib");
	let late_t = num(inputs.treatment, "payload.si_last_median_kib");
	open_line_selected(
		inputs.treatment,
		gate::cache_budget(inputs.treatment_identity),
	) && at_most(late_t, inputs.decision.treatment_payload_late_max_kib)
		&& at_least(
			difference(late_d, late_t),
			inputs.decision.payload_between_arms_min_kib,
		)
}

fn work_match(inputs: &DecisionInputs<'_>) -> bool {
	let (d, t, p) = (inputs.default, inputs.treatment, inputs.decision);
	let both = |path: &str| (num(d, path), num(t, path));
	let ticks = inputs.gate.max_non_advancing_ticks;
	let (rows_d, rows_t) = both("work.measured_acked_rows");
	let (gid_d, gid_t) = both("generation.gid_last_measured");
	let (stalled_d, stalled_t) = both("generation.non_advancing");
	let (pruned_d, pruned_t) = both("tier.rows_pruned");
	let (rewritten_d, rewritten_t) = both("tier.rewritten");
	within(rows_d, rows_t, p.rows_within_fraction)
		&& within(gid_d, gid_t, p.generation_within_fraction)
		&& at_most(stalled_d, ticks)
		&& at_most(stalled_t, ticks)
		&& ["tier.large", "tier.large_first", "tier.large_last"]
			.iter()
			.all(|path| {
				let (large_d, large_t) = both(path);
				close(large_d, large_t, p.large_windows_max_difference)
			})
		&& within(pruned_d, pruned_t, p.rows_pruned_within_fraction)
		&& within(rewritten_d, rewritten_t, p.rewritten_within_fraction)
}

fn cost(inputs: &DecisionInputs<'_>) -> bool {
	let (d, t, p) = (inputs.default, inputs.treatment, inputs.decision);
	let ratio = |path: &str, max: f64| matches!((num(t, path), num(d, path)), (Some(t), Some(d)) if t <= max * d);
	at_least(num(t, "work.rate"), p.cost_rate_min)
		&& at_least(num(t, "work.min_window"), p.cost_rate_min)
		&& ratio("latency_ms.p99", p.cost_p99_max_ratio)
		&& ratio("latency_ms.median", p.cost_median_max_ratio)
		&& ratio("cgroup.memory_peak", p.cost_memory_peak_max_ratio)
		&& matches!(
			(num(t, "cgroup.memory_peak"), num(t, "cgroup.memory_max")),
			(Some(peak), Some(max)) if peak < max
		)
		&& zero(t, "work.errors")
		&& zero(t, "work.incomplete")
}

/// The labels of a live run's two arms.
#[derive(Clone, Copy, Debug)]
pub struct LiveLabels<'a> {
	pub default: &'a str,
	pub treatment: &'a str,
}

/// A live run declared its arms in a profile, so each summary must name that arm (binary,
/// manifest, run label, budget, placement) and carry a recognized raw verdict. The frozen
/// table alone checks neither the manifest nor that the verdict is one the evaluator emits.
fn live_binding(inputs: &DecisionInputs<'_>, labels: &LiveLabels<'_>) -> Vec<String> {
	let mut failures = Vec::new();
	for (summary, identity, label) in [
		(inputs.default, inputs.default_identity, labels.default),
		(
			inputs.treatment,
			inputs.treatment_identity,
			labels.treatment,
		),
	] {
		let arm = identity.pair_arm.as_str();
		if !matches!(text(summary, "verdict"), Some("PASS" | "FAIL")) {
			failures.push(format!(
				"{arm}: verdict {} is not PASS or FAIL",
				at(summary, "verdict").map_or_else(|| "null".to_owned(), Value::to_string)
			));
		}
		for mismatch in gate::identity_mismatches(identity, label, summary) {
			failures.push(format!("{arm}: {mismatch}"));
		}
	}
	failures
}

fn raw_verdict(summary: &Value) -> Value {
	json!({
		"verdict": at(summary, "verdict"),
		"invalid_reasons": at(summary, "invalid_reasons"),
		"failed_predicates": at(summary, "failed_predicates"),
		"ratio": at(summary, "rss.ratio"),
	})
}

/// The decision as JSON: outcome, every check, the evidence failures by arm, the margins and
/// both raw verdicts.
pub fn decide(inputs: &DecisionInputs<'_>) -> Value {
	let (d, t) = (inputs.default, inputs.treatment);
	let tolerance = inputs.decision.tolerance_kib;

	let mut evidence = arm_evidence(inputs, d, inputs.default_identity, "serial-default");
	evidence.extend(arm_evidence(
		inputs,
		t,
		inputs.treatment_identity,
		"serial-treatment",
	));
	evidence.extend(pair_evidence(inputs));

	let screen_d = gate::screen_reading(inputs.gate, d);
	let screen_t = gate::screen_reading(inputs.gate, t);
	let cpu_fires = screen_d.cpu_fires(inputs.gate) || screen_t.cpu_fires(inputs.gate);
	let memory_fires = screen_d.memory_fires(inputs.gate) || screen_t.memory_fires(inputs.gate);
	let screens = json!({
		"external_cpu_interference": cpu_fires,
		"host_memory_pressure": memory_fires,
	});
	let screens_clear = !cpu_fires && !memory_fires;

	let isolation_of = |reading: Option<&Value>| {
		reading.map_or_else(|| "missing".to_owned(), |reading| shown(reading, "result"))
	};
	let isolation = [
		isolation_of(inputs.default_isolation),
		isolation_of(inputs.treatment_isolation),
	];
	let isolation_clear = isolation
		.iter()
		.all(|result| *result == inputs.gate.isolation_clear);

	let binding = inputs
		.live
		.as_ref()
		.map(|labels| live_binding(inputs, labels));
	let mut checks = vec![
		("gate", interpretation_gate(inputs)),
		("evidence", evidence.is_empty()),
		("selection", selection(inputs)),
		("treatment_exposure", tier_exposed(inputs, t)),
		("work_match", work_match(inputs)),
		("screens_clear", screens_clear),
		("isolation_clear", isolation_clear),
		("cost", cost(inputs)),
	];
	if let Some(failures) = &binding {
		checks.insert(2, ("live_binding", failures.is_empty()));
	}
	let passed = |name: &str| checks.iter().any(|(check, pass)| *check == name && *pass);

	let m_default = num(d, "m_kib");
	let m_treatment = num(t, "m_kib");
	let d_kib = difference(m_default, m_treatment);
	let resolvable = at_least(d_kib, tolerance);
	let margin_class = if !passed("cost") {
		"DOES NOT FAVOUR (cost)"
	} else if at_most(m_treatment, tolerance) && resolvable {
		FAVOURS
	} else if resolvable {
		"DOES NOT FAVOUR (partial: D is resolvable but the treatment margin is beyond tolerance)"
	} else {
		"DOES NOT FAVOUR (no resolvable effect)"
	};
	let mut before_isolation = vec![
		"evidence",
		"selection",
		"treatment_exposure",
		"work_match",
		"screens_clear",
	];
	if binding.is_some() {
		before_isolation.insert(1, "live_binding");
	}
	let (outcome, why) = if !passed("gate") {
		(
			INCONCLUSIVE,
			"the default did not reproduce the decision problem".to_owned(),
		)
	} else if !before_isolation.iter().all(|name| passed(name)) {
		let failed: Vec<&str> = before_isolation
			.iter()
			.copied()
			.filter(|name| !passed(name))
			.collect();
		(INCONCLUSIVE, failed.join(", "))
	} else if !isolation_clear {
		(
			INCONCLUSIVE,
			format!(
				"isolation: default {}, treatment {}; attribution withheld",
				isolation[0], isolation[1]
			),
		)
	} else if margin_class == FAVOURS {
		(
			FAVOURS,
			"cost passes, the treatment margin is within tolerance and D is resolvable".to_owned(),
		)
	} else if !passed("cost") {
		(DOES_NOT_FAVOUR, "cost".to_owned())
	} else if resolvable {
		(DOES_NOT_FAVOUR, "partial".to_owned())
	} else {
		(DOES_NOT_FAVOUR, "no resolvable effect".to_owned())
	};
	let strict_rss = match m_treatment {
		None => "not computed",
		Some(margin) if margin < 0.0 => "strict pass",
		Some(margin) if margin <= tolerance => "near miss",
		Some(_) => "not near",
	};
	let failed_checks: Vec<&str> = checks
		.iter()
		.filter(|(_, pass)| !pass)
		.map(|(name, _)| *name)
		.collect();
	let checks: serde_json::Map<String, Value> = checks
		.iter()
		.map(|(name, pass)| ((*name).to_owned(), Value::from(*pass)))
		.collect();
	json!({
		"kind": "serial-decision",
		"outcome": outcome,
		"why": why,
		"checks": checks,
		"failed_checks": failed_checks,
		"evidence_failures": evidence,
		"rules": if binding.is_some() {
			"the frozen table and the live run's profile binding"
		} else {
			"the frozen table (historical replay)"
		},
		"live_binding_failures": binding,
		"screens": screens,
		"isolation": {"default": isolation[0], "treatment": isolation[1]},
		"margin_class": margin_class,
		"raw_verdicts": {"default": raw_verdict(d), "treatment": raw_verdict(t)},
		"margin": {
			"m_default_kib": m_default,
			"m_treatment_kib": m_treatment,
			"d_kib": d_kib,
			"tolerance_kib": tolerance,
			"strict_rss": strict_rss,
		},
		"gate_sha256": inputs.gate_sha256,
		"scope": "one serial pair: no causal magnitude and no repeatability; serial order, \
				  time of day and host page cache are not separable from the treatment; \
				  diagnostic only",
	})
}
