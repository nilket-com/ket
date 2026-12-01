//! A second question for a pair: at equal completed work, is the treatment's latency lower.
//!
//! It reads three things of an arm's summary: the work it completed, its errors, and its
//! latency (count, median, 99th percentile). It knows nothing of caches, tiers or memory. The
//! conditions that belong to running a pair (integrity, isolation, cleanup, the arm's binding
//! to its profile) are the lifecycle's and are the same code as for any other question.
//!
//! A metric that is missing is never a number: in the default arm it stops the pair before the
//! treatment arm, and in the treatment arm it makes the decision INCONCLUSIVE, by name.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::evaluation::{PairEvidence, order_failures};
use crate::gate::{self, Condition, GateInputs, GateReport};
use crate::json::{num, show, text};
use crate::profile::{ArmIdentity, LifecycleChecks};

pub const FASTER: &str = "TREATMENT FASTER";
pub const SLOWER: &str = "TREATMENT SLOWER";
pub const NO_DIFFERENCE: &str = "NO RESOLVED DIFFERENCE";
pub const INCONCLUSIVE: &str = "INCONCLUSIVE";

/// The gate's conditions, in order: the question's two, then the lifecycle's four.
pub const CONDITION_NAMES: [&str; 6] = [
	"work",
	"metric",
	"identity",
	"integrity",
	"isolation",
	"cleanup",
];

/// The numbers the comparison reads of each arm.
const METRICS: [&str; 3] = ["latency_ms.n", "latency_ms.median", "latency_ms.p99"];

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LatencyParams {
	/// The arms did equal work when their completed counts differ by at most this fraction.
	pub work_within_fraction: f64,
	/// The treatment is faster when its median is at most this fraction of the default's, and
	/// slower when the default's is at most this fraction of its own.
	pub resolved_median_ratio: f64,
	/// A faster treatment's 99th percentile may be at most this many times the default's.
	pub p99_max_ratio: f64,
}

/// The metrics an arm's summary does not carry as positive numbers.
fn missing_metrics(x: &Value) -> Vec<&'static str> {
	METRICS
		.into_iter()
		.filter(|path| num(x, path).is_none_or(|value| value <= 0.0))
		.collect()
}

fn work(x: &Value) -> Condition {
	let completed = num(x, "work.completed");
	Condition {
		name: "work",
		pass: completed.is_some_and(|completed| completed > 0.0)
			&& num(x, "work.errors") == Some(0.0),
		detail: format!(
			"completed {}, errors {}",
			show(x, "work.completed"),
			show(x, "work.errors")
		),
	}
}

fn metric(x: &Value) -> Condition {
	let missing = missing_metrics(x);
	Condition {
		name: "metric",
		pass: missing.is_empty(),
		detail: if missing.is_empty() {
			format!(
				"latency n {}, median {} ms, p99 {} ms",
				show(x, "latency_ms.n"),
				show(x, "latency_ms.median"),
				show(x, "latency_ms.p99")
			)
		} else {
			format!("missing: {}", missing.join(", "))
		},
	}
}

fn identity(expect: &ArmIdentity, label: &str, x: &Value) -> Condition {
	let mismatches = gate::binding_mismatches(expect, label, x);
	Condition {
		name: "identity",
		pass: mismatches.is_empty(),
		detail: if mismatches.is_empty() {
			format!(
				"node {}; arm {}; label {}; manifest {} {}",
				show(x, "node_binary_sha256"),
				show(x, "evidence.pair_arm"),
				show(x, "evidence.run_label"),
				show(x, "label"),
				show(x, "manifest_sha256"),
			)
		} else {
			mismatches.join("; ")
		},
	}
}

/// The stop-before-treatment gate: the default arm completed its work without errors and
/// carries the metric, and the lifecycle's conditions hold.
pub fn gate(lifecycle: &LifecycleChecks, expect: &ArmIdentity, inputs: &GateInputs) -> GateReport {
	let x = &inputs.summary;
	let conditions = vec![
		work(x),
		metric(x),
		identity(expect, &inputs.label_default, x),
		gate::integrity(inputs),
		gate::isolation(lifecycle, inputs),
		gate::cleanup(lifecycle, inputs),
	];
	debug_assert!(conditions.iter().map(|c| c.name).eq(CONDITION_NAMES));
	gate::report(
		"latency-comparison-gate",
		conditions,
		inputs,
		json!({
			"work_completed": x.pointer("/work/completed"),
			"latency_ms": x.pointer("/latency_ms"),
		}),
	)
}

/// What the two arms show together. Every check is kept, with what failed it; the outcome is
/// a comparison only when all of them hold.
pub fn decide(
	lifecycle: &LifecycleChecks,
	params: &LatencyParams,
	pair: &PairEvidence<'_>,
) -> Value {
	let (d, t) = (pair.default, pair.treatment);
	let mut failures: Vec<(&str, String)> = Vec::new();

	// Each arm is the arm its profile names, admitted in order under the gate that said GO.
	for (role, identity, label, x) in [
		("default", pair.default_identity, pair.default_label, d),
		(
			"treatment",
			pair.treatment_identity,
			pair.treatment_label,
			t,
		),
	] {
		for mismatch in gate::binding_mismatches(identity, label, x) {
			failures.push(("identity", format!("{role}: {mismatch}")));
		}
	}
	for failure in order_failures(pair) {
		failures.push(("order", failure));
	}
	// The metric and the work, in both arms. A missing number is named, never read as zero.
	for (role, x) in [("default", d), ("treatment", t)] {
		for path in missing_metrics(x) {
			failures.push(("metric", format!("{role}: {path} is missing")));
		}
		let arm_work = work(x);
		if !arm_work.pass {
			failures.push(("work", format!("{role}: {}", arm_work.detail)));
		}
	}
	let completed = (num(d, "work.completed"), num(t, "work.completed"));
	if let (Some(default), Some(treatment)) = completed
		&& (default - treatment).abs() > params.work_within_fraction * default
	{
		failures.push((
			"work_match",
			format!("the arms completed {default} and {treatment}"),
		));
	}
	for (role, label, reading) in [
		("default", pair.default_label, pair.default_isolation),
		("treatment", pair.treatment_label, pair.treatment_isolation),
	] {
		let clear = text(reading, "result") == Some(lifecycle.isolation_clear.as_str())
			&& text(reading, "label") == Some(label);
		if !clear {
			failures.push((
				"isolation_clear",
				format!("{role}: {}", show(reading, "result")),
			));
		}
	}

	let checks: serde_json::Map<String, Value> = [
		"identity",
		"order",
		"metric",
		"work",
		"work_match",
		"isolation_clear",
	]
	.into_iter()
	.map(|check| {
		(
			check.to_owned(),
			json!(!failures.iter().any(|(failed, _)| *failed == check)),
		)
	})
	.collect();
	let failed_checks: Vec<&str> = checks
		.iter()
		.filter(|(_, pass)| **pass == false)
		.map(|(check, _)| check.as_str())
		.collect();
	let medians = (num(d, "latency_ms.median"), num(t, "latency_ms.median"));
	let p99s = (num(d, "latency_ms.p99"), num(t, "latency_ms.p99"));
	let (outcome, why) = match (failures.first(), medians, p99s) {
		(Some((check, what)), ..) => (INCONCLUSIVE, format!("{check}: {what}")),
		(None, (Some(default), Some(treatment)), (Some(default_p99), Some(treatment_p99))) => {
			if treatment <= params.resolved_median_ratio * default
				&& treatment_p99 <= params.p99_max_ratio * default_p99
			{
				(
					FASTER,
					"at equal work the treatment's median is resolvably lower and its p99 is within bound".to_owned(),
				)
			} else if default <= params.resolved_median_ratio * treatment {
				(
					SLOWER,
					"at equal work the treatment's median is resolvably higher".to_owned(),
				)
			} else {
				(
					NO_DIFFERENCE,
					"at equal work the medians are within the resolved ratio, or the p99 is out of bound".to_owned(),
				)
			}
		}
		// Unreachable while a missing metric is a failure; kept as the answer it would be.
		(None, ..) => (INCONCLUSIVE, "metric: a latency is missing".to_owned()),
	};
	let latency = |x: &Value| {
		json!({
			"n": x.pointer("/latency_ms/n"),
			"median": x.pointer("/latency_ms/median"),
			"p99": x.pointer("/latency_ms/p99"),
		})
	};
	json!({
		"kind": "latency-comparison-decision",
		"outcome": outcome,
		"why": why,
		"checks": checks,
		"failed_checks": failed_checks,
		"failures": failures.iter().map(|(check, what)| format!("{check}: {what}")).collect::<Vec<_>>(),
		"gate_sha256": pair.gate_sha256,
		"work": {"default": completed.0, "treatment": completed.1},
		"latency_ms": {
			"default": latency(d),
			"treatment": latency(t),
			"median_ratio": match medians {
				(Some(default), Some(treatment)) if default > 0.0 => json!(treatment / default),
				_ => Value::Null,
			},
		},
		"isolation": {
			"default": pair.default_isolation.get("result"),
			"treatment": pair.treatment_isolation.get("result"),
		},
		"rules": "equal completed work, then the medians against the resolved ratio and the p99 against its bound",
		"scope": "one serial pair: no causal magnitude and no repeatability; serial order, time of \
				  day and host state are not separable from the treatment; diagnostic only",
	})
}
