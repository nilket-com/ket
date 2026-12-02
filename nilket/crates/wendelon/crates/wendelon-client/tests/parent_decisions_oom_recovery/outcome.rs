//! The run's own record of what happened, on disk from before the daemon first starts and
//! rewritten whole at every step, so that whatever ends the run (a result, a refusal, a panic,
//! the scope's bound) leaves an honest account: which stop was selected, the last phase that
//! completed, what the fault attempt was, how recovery ended, and an overall result that is a
//! success only when everything it rests on, teardown included, is on record as good.
//!
//! The fault's induction and the recovery are separate entries and are never merged. Recovery
//! ends in one of: not started; pending (the store is being reopened); a FAILED REOPEN (the
//! daemon ended, or never became Ready: the store did not come back); an INCONCLUSIVE
//! observation (it came back and the read or the evidence could not carry a verdict); or the
//! oracle's verdict.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

use super::fault::{Counters, counters_that_changed, further_kills};

/// Which stop the run was started to make. Decided before anything is started.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
	/// SIGTERM and the daemon's own exit: the fault-free rehearsal.
	OrderlyReopen,
	/// The one declared memory fault.
	LoweredLimit,
}

impl Mode {
	/// From `WENDELON_OOM_RECOVERY_FAULT`: unset or empty is the rehearsal; `lowered-limit` is
	/// the fault; anything else is refused, so a misspelt request never runs as a rehearsal.
	pub fn parse(requested: Option<&str>) -> Result<Self, String> {
		match requested {
			None | Some("") => Ok(Mode::OrderlyReopen),
			Some("lowered-limit") => Ok(Mode::LoweredLimit),
			Some(other) => Err(format!(
				"WENDELON_OOM_RECOVERY_FAULT={other:?} is not a fault this harness knows"
			)),
		}
	}

	pub fn stop(self) -> &'static str {
		match self {
			Mode::OrderlyReopen => {
				"controlled orderly stop: SIGTERM and the daemon's own exit (fault-free rehearsal)"
			}
			Mode::LoweredLimit => {
				"lowered limit: the daemon leaf's memory.max written below its charge (the one declared fault)"
			}
		}
	}
}

/// How recovery ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recovery {
	NotStarted,
	Pending,
	/// The store did not come back: the daemon ended (its status) or never became Ready.
	ReopenFailed {
		why: String,
		daemon: Option<String>,
	},
	/// The store came back, and the observation could not carry a verdict.
	Inconclusive {
		why: String,
	},
	/// The oracle's verdict, as text, and whether it is a pass.
	Judged {
		verdict: String,
		pass: bool,
	},
}

impl Recovery {
	fn to_json(&self) -> Value {
		match self {
			Recovery::NotStarted => json!({"state": "not started"}),
			Recovery::Pending => json!({"state": "pending: the store is being reopened"}),
			Recovery::ReopenFailed { why, daemon } => {
				json!({"state": "failed reopen", "why": why, "daemon_status": daemon})
			}
			Recovery::Inconclusive { why } => {
				json!({"state": "inconclusive observation", "why": why})
			}
			Recovery::Judged { verdict, pass } => {
				json!({"state": "judged", "pass": pass, "verdict": verdict})
			}
		}
	}
}

/// What the overall result rests on, gathered at the end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Basis {
	pub mode: Mode,
	/// The selected stop happened as selected: the orderly stop exited 0 with no out-of-memory
	/// event, or the fault was confirmed and the original limits verified back.
	pub stop_as_selected: bool,
	pub recovery: Recovery,
	/// This driver's own orderly stop of the reopened daemon, as the daemon's exit. `None`:
	/// no such stop was made (nothing was reopened, or the reopened daemon had already ended
	/// by itself, which is not an orderly stop whatever its status).
	pub reopened_stop: Option<String>,
	/// A change of the leaf's out-of-memory counters between the baseline and the reading
	/// taken after the last stop and before the leaf was removed.
	pub further_events: Option<String>,
	/// The leaf was empty and removed, and nothing else of teardown went wrong.
	pub teardown: Result<(), Vec<String>>,
}

/// The overall result and what it rests on. A success needs every part.
pub fn overall(basis: &Basis) -> (&'static str, Vec<String>) {
	let mut against = Vec::new();
	if !basis.stop_as_selected {
		against.push("the selected stop did not happen as selected".to_owned());
	}
	match basis.reopened_stop.as_deref() {
		Some("exit=0") => {}
		Some(other) => against.push(format!(
			"the reopened daemon ended with {other} when this driver stopped it, not exit=0"
		)),
		None => against.push(
			"this driver made no orderly stop of a reopened daemon (none was running to stop)"
				.to_owned(),
		),
	}
	if let Some(events) = &basis.further_events {
		against.push(events.clone());
	}
	if let Err(why) = &basis.teardown {
		against.push(format!("teardown did not complete: {}", why.join("; ")));
	}
	let result = match &basis.recovery {
		Recovery::Judged { pass: true, .. } if against.is_empty() => "PASS",
		// A clean verdict that something else stands against is not a success, and is not the
		// store's failure either.
		Recovery::Judged { pass: true, .. } => "INCONCLUSIVE",
		Recovery::Judged {
			pass: false,
			verdict,
		} => {
			if verdict.starts_with("Fail") {
				against.push("the oracle failed the recovery".to_owned());
				"FAIL"
			} else {
				against.push("the oracle could not judge the recovery".to_owned());
				"INCONCLUSIVE"
			}
		}
		Recovery::ReopenFailed { why, .. } => {
			against.push(format!("the store did not come back: {why}"));
			"FAIL"
		}
		Recovery::Inconclusive { why } => {
			against.push(format!("the observation was inconclusive: {why}"));
			"INCONCLUSIVE"
		}
		Recovery::NotStarted | Recovery::Pending => {
			against.push("recovery was not carried through".to_owned());
			"INCONCLUSIVE"
		}
	};
	(result, against)
}

/// The record on disk.
pub struct Run {
	path: PathBuf,
	record: Map<String, Value>,
}

impl Run {
	/// Creates the record before anything is started: the mode and the stop it selects, and an
	/// overall result that says the run has not finished.
	pub fn create(path: &Path, mode: Mode) -> Self {
		let mut run = Self {
			path: path.to_owned(),
			record: Map::new(),
		};
		run.record.insert("mode".into(), json!(format!("{mode:?}")));
		run.record
			.insert("selected_stop".into(), json!(mode.stop()));
		run.record
			.insert("last_completed_phase".into(), json!("none"));
		run.record
			.insert("fault".into(), json!({"state": "not attempted"}));
		run.record
			.insert("recovery".into(), Recovery::NotStarted.to_json());
		run.record.insert(
			"overall".into(),
			json!({"result": "INCOMPLETE", "why": ["the run has not finished"]}),
		);
		run.persist();
		run
	}

	/// A phase completed.
	pub fn phase(&mut self, name: &str) {
		self.record
			.insert("last_completed_phase".into(), json!(name));
		self.persist();
	}

	/// Any other entry (the stop as it happened, the fault's induction, counters, teardown).
	pub fn set(&mut self, key: &str, value: Value) {
		self.record.insert(key.to_owned(), value);
		self.persist();
	}

	pub fn recovery(&mut self, recovery: &Recovery) {
		self.record.insert("recovery".into(), recovery.to_json());
		self.persist();
	}

	/// The overall result, written last.
	pub fn finalize(&mut self, basis: &Basis) -> &'static str {
		let (result, against) = overall(basis);
		self.record
			.insert("recovery".into(), basis.recovery.to_json());
		self.record.insert(
			"reopened_daemon_orderly_stop".into(),
			json!(basis.reopened_stop),
		);
		self.record.insert(
			"further_out_of_memory_events".into(),
			json!(basis.further_events),
		);
		self.record.insert(
			"teardown".into(),
			match &basis.teardown {
				Ok(()) => json!("complete"),
				Err(why) => json!({"incomplete": why}),
			},
		);
		self.record
			.insert("overall".into(), json!({"result": result, "why": against}));
		self.persist();
		result
	}

	/// The whole record replaces the file: written beside it, synced, renamed over it.
	fn persist(&self) {
		let beside = self.path.with_extension("json.writing");
		let mut file = std::fs::File::create(&beside).expect("the run record");
		file.write_all(format!("{:#}\n", Value::Object(self.record.clone())).as_bytes())
			.expect("write the run record");
		file.sync_all().expect("sync the run record");
		std::fs::rename(&beside, &self.path).expect("place the run record");
	}
}

/// The acceptance rule read from the two records a run leaves on disk, `outcome.json` and
/// `end.json`, owing nothing to the driver's own conclusion beyond its stated result: the
/// overall result is PASS; `end.json` holds this driver's explicit orderly stop of the reopened
/// daemon with exit 0; the leaf was empty and was removed, with no teardown problem; and the
/// leaf's own `oom`, `oom_kill` and `oom_group_kill`, as read just before the leaf was removed,
/// are the baseline's.
pub fn accepted(outcome: &Value, end: &Value) -> Result<(), Vec<String>> {
	let mut withheld = Vec::new();
	if outcome["overall"]["result"] != "PASS" {
		withheld.push(format!(
			"the recorded result is {}",
			outcome["overall"]["result"]
		));
	}
	let steps: Vec<&str> = end["steps"]
		.as_array()
		.map(|steps| steps.iter().filter_map(Value::as_str).collect())
		.unwrap_or_default();
	if !steps.contains(&"the reopened daemon stopped in order: exit=0") {
		withheld.push(
			"end.json has no explicit orderly stop of the reopened daemon with exit 0".to_owned(),
		);
	}
	if !steps.contains(&"the leaf was removed") {
		withheld.push("end.json does not record the leaf's removal".to_owned());
	}
	if end["problems"]
		.as_array()
		.is_none_or(|problems| !problems.is_empty())
	{
		withheld.push(format!(
			"end.json records teardown problems: {}",
			end["problems"]
		));
	}
	let before_removal = &end["leaf_before_removal"];
	if before_removal["processes"]
		.as_array()
		.is_none_or(|left| !left.is_empty())
	{
		withheld.push(format!(
			"the leaf was not empty before its removal: {}",
			before_removal["processes"]
		));
	}
	// The same three-counter comparison the live driver makes, over the two readings as the
	// records hold them. A reading that is not whole withholds.
	let reading = |value: &Value| -> Option<Counters> {
		Some(Counters {
			max: value["max"].as_u64()?,
			oom: value["oom"].as_u64()?,
			oom_kill: value["oom_kill"].as_u64()?,
			oom_group_kill: value["oom_group_kill"].as_u64()?,
		})
	};
	match (
		reading(&outcome["final_local_counters"]["baseline"]),
		reading(&before_removal["memory.events.local"]),
	) {
		(Some(baseline), Some(last)) => {
			for counter in counters_that_changed(baseline, last) {
				withheld.push(format!(
					"the leaf's {counter} before its removal is not the baseline's: {baseline:?} at the baseline, {last:?} before removal"
				));
			}
		}
		(baseline, last) => withheld.push(format!(
			"the leaf's counters are not whole in the records: baseline {baseline:?}, before removal {last:?}"
		)),
	}
	if withheld.is_empty() {
		Ok(())
	} else {
		Err(withheld)
	}
}

/// The live driver's decision about the leaf's counters: the baseline against the reading
/// taken after the last stop and before the leaf is removed. In a run whose recovery was
/// judged, a reading that is missing on either side counts against it, exactly as a change
/// does: nothing is assumed about a counter that was not read.
pub fn further_events(
	baseline: Option<Counters>,
	before_removal: Option<Counters>,
	judged: bool,
) -> Option<String> {
	match (baseline, before_removal) {
		(Some(baseline), Some(last)) => further_kills(baseline, last),
		(None, _) if !judged => None,
		(baseline, last) => Some(format!(
			"the leaf's out-of-memory counters could not be compared: baseline {baseline:?}, before removal {last:?}"
		)),
	}
}
