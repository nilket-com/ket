//! Replays the gate over sealed evidence of an earlier run and compares it, condition by
//! condition, with the gate that run recorded. A replay never admits anything.

use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::{Value, json};

use crate::gate::{self, GateInputs, GateReport};
use crate::json::{flag, read, read_optional, text};
use crate::profile::EvaluationProfile;

/// Where the gate's inputs are inside an evidence directory (`replay.json` there).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayManifest {
	/// The default arm's summary.
	pub summary: PathBuf,
	/// The launcher's record of the arm's exit.
	pub arm_exit: PathBuf,
	/// The arm's barrier directory: admission, release, start marker, abort marker.
	pub barrier_dir: PathBuf,
	/// That directory's path on the measured host, as the launcher gave it to the gate.
	pub barrier_path_on_host: String,
	/// The file in which the arm recorded the barrier it used (`pair_barrier`).
	pub arm_recorded_barrier: PathBuf,
	pub isolation: PathBuf,
	pub cleanup: PathBuf,
	/// The gate the run recorded.
	pub recorded_gate: PathBuf,
}

pub struct Replay {
	pub report: GateReport,
	pub recorded_result: String,
	/// Per condition: its name, what the run recorded and what the replay finds.
	pub conditions: Vec<(&'static str, Option<bool>, bool)>,
}

impl Replay {
	/// The replay reaches the recorded result and the recorded pass or fail of every condition.
	pub fn agrees(&self) -> bool {
		let result = if self.report.go() { "GO" } else { "STOP" };
		result == self.recorded_result
			&& self
				.conditions
				.iter()
				.all(|(_, recorded, replayed)| *recorded == Some(*replayed))
	}

	pub fn to_json(&self) -> Value {
		let conditions: Vec<Value> = self
			.conditions
			.iter()
			.map(|(name, recorded, replayed)| {
				json!({"name": name, "recorded_pass": recorded, "replayed_pass": replayed})
			})
			.collect();
		json!({
			"kind": "gate-replay",
			"agrees": self.agrees(),
			"recorded_result": self.recorded_result,
			"replayed_result": if self.report.go() { "GO" } else { "STOP" },
			"replayed_failing": self.report.failing(),
			"conditions": conditions,
			"replayed_gate": self.report.value(),
		})
	}
}

pub fn replay(profile: &EvaluationProfile, evidence: &Path) -> Result<Replay, String> {
	let manifest_path = evidence.join("replay.json");
	let manifest: ReplayManifest = serde_json::from_value(read(&manifest_path)?)
		.map_err(|error| format!("{}: {error}", manifest_path.display()))?;
	let recorded = read(&evidence.join(&manifest.recorded_gate))?;
	let label = |index: usize| {
		recorded["pair"][index]
			.as_str()
			.map(str::to_owned)
			.ok_or_else(|| "the recorded gate names no pair".to_owned())
	};
	let (label_default, label_treatment) = (label(0)?, label(1)?);
	let barrier = evidence.join(&manifest.barrier_dir);
	let inputs = GateInputs {
		summary: read_optional(&evidence.join(&manifest.summary)).unwrap_or(Value::Null),
		admission: read_optional(&barrier.join("admitted.json")),
		release: read_optional(&barrier.join("release")),
		started: std::fs::metadata(barrier.join(format!("{label_default}.started")))
			.is_ok_and(|meta| meta.len() > 0),
		aborted: barrier.join("abort").exists(),
		arm_exit: std::fs::read_to_string(evidence.join(&manifest.arm_exit))
			.ok()
			.map(|exit| exit.trim_end().to_owned()),
		barrier_dir: manifest.barrier_path_on_host.clone(),
		arm_recorded_barrier: read_optional(&evidence.join(&manifest.arm_recorded_barrier))
			.and_then(|expected| text(&expected, "pair_barrier").map(str::to_owned)),
		isolation: read_optional(&evidence.join(&manifest.isolation)),
		cleanup: read_optional(&evidence.join(&manifest.cleanup)),
		serial_id: text(&recorded, "serial_id")
			.ok_or_else(|| "the recorded gate names no serial id".to_owned())?
			.to_owned(),
		label_default,
		label_treatment,
	};
	let report = gate::evaluate(&profile.gate, &profile.default, &inputs);
	let conditions = report
		.conditions
		.iter()
		.map(|condition| {
			let recorded_pass = flag(&recorded, &format!("conditions.{}.pass", condition.name));
			(condition.name, recorded_pass, condition.pass)
		})
		.collect();
	Ok(Replay {
		report,
		recorded_result: text(&recorded, "result").unwrap_or("missing").to_owned(),
		conditions,
	})
}
