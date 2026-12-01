//! The seam between running a pair and deciding what it shows.
//!
//! Running a pair is the same whatever is asked of it: pins, admission in order, the arms, the
//! census of each, the isolation reading of each, the receipt and the seal. What the default
//! arm must show before a treatment arm is worth its start, and what the two arms show
//! together, is the question's: a profile's `evaluation` selects tested code in this crate for
//! it. The lifecycle calls a question through the two functions here and never reads a
//! question's own fields.
//!
//! The lifecycle's conditions cannot be dropped by a question. The gate of every kind is built
//! from the same integrity, isolation and cleanup conditions, and whatever a question decides,
//! an arm whose summary does not embed the admission the runner issued for it, or a treatment
//! arm whose census is not clean, makes the pair's decision INCONCLUSIVE here.

use serde_json::{Value, json};

use crate::decide::{self, DecisionInputs, LiveLabels};
use crate::gate::{self, GateInputs, GateReport};
use crate::json::{at, text};
use crate::latency;
use crate::profile::{ArmIdentity, Evaluation, LifecycleChecks};

/// What a live pair hands a question for its decision: both arms' identities and labels as
/// the profile names them, both sealed summaries, both isolation readings, and the digest of
/// the gate that admitted the treatment arm.
pub struct PairEvidence<'a> {
	pub default_identity: &'a ArmIdentity,
	pub treatment_identity: &'a ArmIdentity,
	pub default_label: &'a str,
	pub treatment_label: &'a str,
	pub default: &'a Value,
	pub treatment: &'a Value,
	pub default_isolation: &'a Value,
	pub treatment_isolation: &'a Value,
	/// The treatment arm's cleanup census, as it is on disk; `None` when there is none.
	pub treatment_cleanup: Option<&'a Value>,
	/// Each arm's admission exactly as the runner issued it, from the runner's own memory.
	pub default_admission: &'a Value,
	pub treatment_admission: &'a Value,
	pub gate_sha256: &'a str,
}

/// Where the two summaries do not record one pair admitted in order: two labels, both
/// admissions naming this pair and one serial run, the default admitted first and the
/// treatment after it under exactly the gate that said GO.
pub fn order_failures(pair: &PairEvidence<'_>) -> Vec<String> {
	let (d, t) = (pair.default, pair.treatment);
	let mut failures = Vec::new();
	let mut fail = |failed: bool, what: &str| {
		if failed {
			failures.push(what.to_owned());
		}
	};
	let labels = json!([pair.default_label, pair.treatment_label]);
	fail(
		pair.default_label == pair.treatment_label,
		"the arms share a label",
	);
	fail(
		at(d, "pair.admitted.pair") != Some(&labels)
			|| at(t, "pair.admitted.pair") != Some(&labels),
		"the admissions do not name this pair [default, treatment]",
	);
	let serial = text(d, "pair.admitted.serial_id");
	fail(
		serial.is_none() || serial != text(t, "pair.admitted.serial_id"),
		"the admissions are not of one serial run",
	);
	fail(
		text(d, "pair.admitted.mode") != Some("serial-default")
			|| text(t, "pair.admitted.mode") != Some("serial-treatment"),
		"the admissions are not a default then a treatment",
	);
	fail(
		text(t, "pair.admitted.after") != Some(pair.default_label),
		"the treatment admission does not follow the default arm",
	);
	fail(
		text(t, "pair.admitted.gate_sha256") != Some(pair.gate_sha256),
		"the treatment admission does not name the gate that said GO",
	);
	failures
}

impl Evaluation {
	/// The lifecycle's checks as this question's profile states them, with the runner's own
	/// reader where the profile pins none.
	pub fn lifecycle(&self, reader_sha256: &str) -> LifecycleChecks {
		let mut checks = match self {
			Evaluation::SerialCachePair { gate, .. } => gate.lifecycle(),
			Evaluation::LatencyComparison { lifecycle, .. } => lifecycle.clone(),
		};
		checks
			.isolation_reader_sha256
			.get_or_insert_with(|| reader_sha256.to_owned());
		checks
	}

	/// The stop-before-treatment gate over the default arm.
	pub fn gate(
		&self,
		reader_sha256: &str,
		expect: &ArmIdentity,
		inputs: &GateInputs,
	) -> GateReport {
		match self {
			Evaluation::SerialCachePair { gate, .. } => {
				let mut params = gate.clone();
				params
					.isolation_reader_sha256
					.get_or_insert_with(|| reader_sha256.to_owned());
				gate::evaluate(&params, expect, inputs)
			}
			Evaluation::LatencyComparison { .. } => {
				latency::gate(&self.lifecycle(reader_sha256), expect, inputs)
			}
		}
	}

	/// The pair's decision: the question's own, and then the lifecycle's hold on it.
	pub fn decide(&self, reader_sha256: &str, pair: &PairEvidence<'_>) -> Value {
		let lifecycle = self.lifecycle(reader_sha256);
		let mut decision = match self {
			Evaluation::SerialCachePair { gate, decision } => {
				let mut params = gate.clone();
				params.isolation_reader_sha256 = lifecycle.isolation_reader_sha256.clone();
				decide::decide(&DecisionInputs {
					gate: &params,
					decision,
					default_identity: pair.default_identity,
					treatment_identity: pair.treatment_identity,
					default: pair.default,
					treatment: pair.treatment,
					default_isolation: Some(pair.default_isolation),
					treatment_isolation: Some(pair.treatment_isolation),
					gate_sha256: Some(pair.gate_sha256),
					live: Some(LiveLabels {
						default: pair.default_label,
						treatment: pair.treatment_label,
					}),
				})
			}
			Evaluation::LatencyComparison { comparison, .. } => {
				latency::decide(&lifecycle, comparison, pair)
			}
		};
		hold_on_admissions(&mut decision, pair);
		hold_on_treatment_cleanup(&mut decision, &lifecycle, pair);
		decision
	}
}

/// Withholds the comparison: the pair's decision becomes INCONCLUSIVE for a reason of the
/// lifecycle's, and the question's own answer is kept beside it. The first hold's reason is
/// the decision's; every hold is listed.
fn hold(decision: &mut Value, check: &str, why: String) {
	if decision.get("question_outcome").is_none() {
		decision["question_outcome"] = decision["outcome"].take();
		decision["question_why"] = decision["why"].take();
		decision["outcome"] = json!(latency::INCONCLUSIVE);
		decision["why"] = json!(why);
	}
	if let Some(checks) = decision["checks"].as_object_mut() {
		checks.insert(check.to_owned(), json!(false));
	}
	if let Some(failed) = decision["failed_checks"].as_array_mut()
		&& !failed.iter().any(|name| name == check)
	{
		failed.push(json!(check));
	}
}

/// Each arm's summary must embed the whole admission the runner issued for that arm: its
/// labels, pair, mode, serial id, the digest of its verified pins and its time, and for the
/// treatment arm the gate and the arm it follows. A summary that carries no admission, one
/// that is not an admission, or one that differs in any field is not this run's evidence for
/// that arm, and no question compares it.
fn hold_on_admissions(decision: &mut Value, pair: &PairEvidence<'_>) {
	let mut report = serde_json::Map::new();
	for (role, summary, issued) in [
		("default", pair.default, pair.default_admission),
		("treatment", pair.treatment, pair.treatment_admission),
	] {
		let embedded = at(summary, "pair.admitted");
		let detail = match embedded {
			Some(embedded) if embedded == issued => None,
			None | Some(Value::Null) => Some("the summary embeds no admission".to_owned()),
			Some(Value::Object(embedded)) => {
				let issued_fields = issued.as_object();
				let mut names: Vec<&str> = embedded
					.keys()
					.chain(issued_fields.into_iter().flat_map(|fields| fields.keys()))
					.map(String::as_str)
					.filter(|name| embedded.get(*name) != issued.get(*name))
					.collect();
				names.sort_unstable();
				names.dedup();
				Some(format!(
					"the summary's admission is not the one the runner issued: {} differ{}",
					names.join(", "),
					if names.len() == 1 { "s" } else { "" }
				))
			}
			Some(other) => Some(format!(
				"the summary's admission is not an admission: {other}"
			)),
		};
		report.insert(
			role.to_owned(),
			json!({"pass": detail.is_none(), "detail": detail}),
		);
		if let Some(detail) = detail {
			hold(
				decision,
				"admission",
				format!("admission: {role}: {detail}"),
			);
		}
	}
	decision["lifecycle"]["admissions"] = Value::Object(report);
}

/// The default arm's census was a gate condition. The treatment arm's is read here, before
/// any comparison stands: something it left behind, a census it could not complete or a group
/// it could not remove makes the decision INCONCLUSIVE, with the question's own answer kept
/// beside it.
fn hold_on_treatment_cleanup(
	decision: &mut Value,
	lifecycle: &LifecycleChecks,
	pair: &PairEvidence<'_>,
) {
	let cleanup = gate::cleanup_of(lifecycle, pair.treatment_cleanup, pair.treatment_label);
	decision["lifecycle"]["treatment_cleanup"] =
		json!({"pass": cleanup.pass, "detail": cleanup.detail});
	if !cleanup.pass {
		hold(
			decision,
			"treatment_cleanup",
			format!("treatment cleanup: {}", cleanup.detail),
		);
	}
}
