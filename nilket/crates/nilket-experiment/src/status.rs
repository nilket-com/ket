//! The progress view. It reads the run's progress log from a local directory and nothing else:
//! the run's own evidence directory, or the copy `mirror` keeps on the launching side. Reading
//! it opens no session and starts no process on the measured host.

use std::io::{BufRead, Write};
use std::path::Path;

use serde_json::{Value, json};

use crate::evidence::{EVENTS_FILE, json_line, read_events};
use crate::json::{num, text};

#[derive(Clone, Debug, PartialEq)]
pub struct Status {
	pub name: String,
	pub pair: Vec<String>,
	pub phase: String,
	/// The arm that is running now, with its seconds so far and its expected seconds.
	pub running: Option<(String, f64, Option<f64>)>,
	pub last_event: String,
	pub last_event_age_secs: f64,
	/// The receipt, once the run has ended: launcher exit, stage and reason.
	pub finished: Option<(i64, String, String)>,
	pub sealed: Option<String>,
}

fn seconds_between(earlier_ns: f64, later_ns: f64) -> f64 {
	((later_ns - earlier_ns) / 1e9).max(0.0)
}

pub fn status(dir: &Path, now_unix_ns: u64) -> Result<Status, String> {
	let events = read_events(dir)?;
	let now = now_unix_ns as f64;
	let entry = events
		.first()
		.filter(|event| text(event, "event") == Some("entry"))
		.ok_or_else(|| format!("{} does not begin with a run's entry", dir.display()))?;
	let pair = entry["pair"]
		.as_array()
		.map(|labels| {
			labels
				.iter()
				.filter_map(Value::as_str)
				.map(str::to_owned)
				.collect()
		})
		.unwrap_or_default();
	let mut view = Status {
		name: text(entry, "name").unwrap_or("unnamed").to_owned(),
		pair,
		phase: "entry checks".to_owned(),
		running: None,
		last_event: "entry".to_owned(),
		last_event_age_secs: 0.0,
		finished: None,
		sealed: None,
	};
	for event in &events {
		let kind = text(event, "event").unwrap_or("unknown");
		let arm = text(event, "arm").unwrap_or("?");
		let at = num(event, "unix_ns").unwrap_or(now);
		view.last_event = kind.to_owned();
		view.last_event_age_secs = seconds_between(at, now);
		match kind {
			"pins_verified" => view.phase = "pins verified".to_owned(),
			"admitted" => view.phase = format!("{arm} arm admitted"),
			"started" => {
				let expected = num(entry, &format!("plan.{arm}.expected_secs"));
				view.running = Some((arm.to_owned(), seconds_between(at, now), expected));
				view.phase = format!("{arm} arm running");
			}
			"arm_exit" => {
				view.running = None;
				view.phase = format!(
					"{arm} arm ended ({})",
					text(event, "exit").unwrap_or("exit unknown")
				);
			}
			"arm_read" => view.phase = format!("{arm} arm census and isolation read"),
			"gate" => {
				view.phase = format!(
					"gate {} (failing {})",
					text(event, "result").unwrap_or("?"),
					event["failing"]
				);
			}
			"decision" => {
				view.phase = format!("decision {}", text(event, "outcome").unwrap_or("?"));
			}
			"result" => {
				view.running = None;
				view.finished = Some((
					event["launcher_exit"].as_i64().unwrap_or(-1),
					text(event, "stage").unwrap_or("?").to_owned(),
					text(event, "why").unwrap_or("?").to_owned(),
				));
			}
			"sealed" => view.sealed = text(event, "sha256").map(str::to_owned),
			_ => {}
		}
	}
	Ok(view)
}

impl Status {
	pub fn to_json(&self) -> Value {
		json!({
			"name": self.name,
			"pair": self.pair,
			"phase": self.phase,
			"running": self.running.as_ref().map(|(arm, elapsed, expected)| {
				json!({"arm": arm, "elapsed_secs": elapsed, "expected_secs": expected})
			}),
			"last_event": self.last_event,
			"last_event_age_secs": self.last_event_age_secs,
			"finished": self.finished.as_ref().map(|(exit, stage, why)| {
				json!({"launcher_exit": exit, "stage": stage, "why": why})
			}),
			"sealed": self.sealed,
		})
	}

	pub fn render(&self) -> String {
		let mut out = format!("{}: {}\n", self.name, self.pair.join(" then "));
		match &self.finished {
			Some((exit, stage, why)) => {
				out.push_str(&format!(
					"  ended: launcher exit {exit} at {stage}: {why}\n"
				));
				out.push_str(&format!("  last phase: {}\n", self.phase));
			}
			None => out.push_str(&format!("  phase: {}\n", self.phase)),
		}
		if let Some((arm, elapsed, expected)) = &self.running {
			let remaining = expected.map_or_else(
				|| "no expected duration".to_owned(),
				|expected| {
					format!(
						"about {:.0} s left of {expected:.0}",
						(expected - elapsed).max(0.0)
					)
				},
			);
			out.push_str(&format!(
				"  {arm} arm: {elapsed:.0} s so far, {remaining}\n"
			));
		}
		if let Some(sealed) = &self.sealed {
			out.push_str(&format!("  sealed: {sealed}\n"));
		}
		out.push_str(&format!(
			"  last event: {} ({:.0} s ago); read from local files only\n",
			self.last_event, self.last_event_age_secs
		));
		out
	}
}

/// Keeps a local copy of a run's progress log from the lines the runner echoes. A line that
/// is not the next event ends the copy with an error; lines that are not JSON objects (a login
/// banner, a warning) are passed to `noise` and skipped. Returns the number of events in the
/// copy.
///
/// A copy that already exists is continued: a connection that dropped leaves a copy that
/// stops early, and the run's own log, read after the run, completes it. An event the copy
/// already has must be the same event, so a copy is never continued from another run.
pub fn mirror(input: impl BufRead, dir: &Path, mut noise: impl FnMut(&str)) -> Result<u64, String> {
	std::fs::create_dir_all(dir).map_err(|error| format!("{}: {error}", dir.display()))?;
	let path = dir.join(EVENTS_FILE);
	let io_error = |error: std::io::Error| format!("{}: {error}", path.display());
	let mut file = std::fs::OpenOptions::new()
		.append(true)
		.create(true)
		.open(&path)
		.map_err(io_error)?;
	// What the copy already holds. A last line cut off mid-write is dropped from the file, so
	// the next event is not appended to half of one.
	let text = std::fs::read(&path).map_err(io_error)?;
	let whole = text
		.iter()
		.rposition(|byte| *byte == b'\n')
		.map_or(0, |last| last + 1);
	if whole != text.len() {
		file.set_len(whole as u64).map_err(io_error)?;
	}
	let held = read_events(dir)?;
	let mut copied = held.len() as u64;
	for line in input.lines() {
		let line = line.map_err(|error| format!("reading the runner's events: {error}"))?;
		let event = match serde_json::from_str::<Value>(&line) {
			Ok(event) if event.is_object() && event.get("event").is_some() => event,
			_ => {
				noise(&line);
				continue;
			}
		};
		let seq = event["seq"].as_u64();
		if let Some(seq) = seq.filter(|seq| (1..=held.len() as u64).contains(seq)) {
			if held[seq as usize - 1] != event {
				return Err(format!(
					"event {seq} is not the event {seq} this copy already has"
				));
			}
			continue;
		}
		if seq != Some(copied + 1) {
			return Err(format!(
				"event {} arrived after event {copied}",
				event["seq"]
			));
		}
		file.write_all(&json_line(&event))
			.and_then(|()| file.sync_data())
			.map_err(io_error)?;
		copied += 1;
	}
	Ok(copied)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::evidence::Events;
	use crate::testdir::TestDir;

	fn at(seconds: u64) -> u64 {
		seconds * 1_000_000_000
	}

	#[test]
	fn a_running_arm_shows_its_time_so_far_against_the_plan() {
		let dir = TestDir::new("status-running");
		let mut events = Events::create(dir.path(), false).unwrap();
		events
			.emit(
				"entry",
				json!({"name": "pair", "pair": ["a", "b"], "plan": {"default": {"expected_secs": 2400}}}),
			)
			.unwrap();
		events.emit("started", json!({"arm": "default"})).unwrap();
		let started = num(&read_events(dir.path()).unwrap()[1], "unix_ns").unwrap() as u64;

		let view = status(dir.path(), started + at(600)).unwrap();
		assert_eq!(view.phase, "default arm running");
		let (arm, elapsed, expected) = view.running.clone().unwrap();
		assert_eq!(arm, "default");
		assert!((elapsed - 600.0).abs() < 0.001, "{elapsed}");
		assert_eq!(expected, Some(2400.0));
		assert!(view.finished.is_none());
		assert!(
			view.render().contains("about 1800 s left of 2400"),
			"{}",
			view.render()
		);
	}

	#[test]
	fn the_mirror_copies_events_in_order_and_refuses_a_gap() {
		let dir = TestDir::new("mirror");
		let lines = "Welcome to the host\n{\"seq\":1,\"event\":\"entry\",\"name\":\"p\",\"pair\":[]}\n\
		             {\"seq\":2,\"event\":\"started\",\"arm\":\"default\"}\n";
		let mut noise = Vec::new();
		let copied = mirror(lines.as_bytes(), &dir.path().join("copy"), |line| {
			noise.push(line.to_owned())
		})
		.unwrap();
		assert_eq!(copied, 2);
		assert_eq!(noise, ["Welcome to the host"]);
		assert_eq!(
			status(&dir.path().join("copy"), 0).unwrap().phase,
			"default arm running"
		);

		let gap = "{\"seq\":1,\"event\":\"entry\"}\n{\"seq\":3,\"event\":\"gate\"}\n";
		let error = mirror(gap.as_bytes(), &dir.path().join("gap"), |_| {}).unwrap_err();
		assert!(error.contains("event 3 arrived after event 1"), "{error}");
	}

	#[test]
	fn a_copy_that_stopped_early_is_completed_from_the_same_run_only() {
		let dir = TestDir::new("mirror-resume");
		let copy = dir.path().join("copy");
		let event = |seq: u64, name: &str| format!("{{\"event\":\"{name}\",\"seq\":{seq}}}\n");
		let whole = [event(1, "entry"), event(2, "started"), event(3, "gate")].concat();

		// The connection dropped after the first event and in the middle of the second.
		assert_eq!(
			mirror(event(1, "entry").as_bytes(), &copy, |_| {}).unwrap(),
			1
		);
		let path = copy.join(EVENTS_FILE);
		let mut torn = std::fs::read(&path).unwrap();
		torn.extend_from_slice(b"{\"event\":\"star");
		std::fs::write(&path, torn).unwrap();

		// The run's whole log completes the copy, and doing it again changes nothing.
		for _ in 0..2 {
			assert_eq!(mirror(whole.as_bytes(), &copy, |_| {}).unwrap(), 3);
			assert_eq!(std::fs::read_to_string(&path).unwrap(), whole);
		}

		// Another run's log does not continue this copy, and neither does a log with a gap.
		let other = [event(1, "entry"), event(2, "admitted")].concat();
		let error = mirror(other.as_bytes(), &copy, |_| {}).unwrap_err();
		assert!(
			error.contains("event 2 is not the event 2 this copy already has"),
			"{error}"
		);
		let error = mirror(event(5, "sealed").as_bytes(), &copy, |_| {}).unwrap_err();
		assert!(error.contains("event 5 arrived after event 3"), "{error}");
		assert_eq!(std::fs::read_to_string(&path).unwrap(), whole);
	}
}
