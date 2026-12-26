//! The isolation reading of one arm: was anything else doing I/O on the arm's device, or
//! running on its host, while it was measured?
//!
//! One accounting layer only: cgroup `io.stat` bytes read plus written on the work device.
//! The numerator F is every top-level cgroup other than `user.slice` (which holds the arm), the
//! denominator R is the root cgroup, over the same measured-tick intervals the summary uses.
//! Beside the byte screen there is separate evidence with no denominator (discards, this
//! user's own processes outside the arm, other users, the journal, snap changes, the cgroup
//! set); each can only make the result UNVERIFIED.
//!
//! The result is "clear within observed scope" only with no reason at all, adequate coverage
//! and the pinned device mapping. It is never a claim of verified physical isolation, and the
//! blind spots are always listed. A source that was not read is a reason, never a zero.
//!
//! This is the serial pair's frozen reader, rule for rule.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::exact;
use crate::json::at;
use crate::profile::{IsolationPolicy, Shape, Timestamps};

/// The host's pinned device mapping and what counts as known foreign work there.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InterferenceParams {
	/// The work device, as `major:minor`, on which bytes are counted.
	pub work_dev: String,
	pub dm_name: String,
	pub dm_parent_dev: String,
	pub disk: String,
	pub disk_dev: String,
	/// Maintenance units (`<name>.service` or `<name>.timer`) whose start is foreign work.
	pub heavy_units: Vec<String>,
	/// Maintenance jobs whose "Starting"/"Started" journal message is foreign work.
	pub heavy_messages: Vec<String>,
	/// Command names that are build or measurement work wherever they run.
	pub build_commands: Vec<String>,
	pub interval_ratio_max: f64,
	pub flagged_intervals_max_fraction: f64,
	pub window_ratio_max: f64,
	pub coverage_min_fraction: f64,
}

/// What the reader is given besides the sampler's lines.
pub struct Inputs<'a> {
	/// The host sampler's lines.
	pub samples: &'a [Value],
	/// The measured window: `{ms, me, w: [each measured tick's wall-clock ms]}`.
	pub ticks: &'a Value,
	pub label: &'a str,
	/// The journal extract's entries, or `None` when there is no extract.
	pub journal: Option<&'a [Value]>,
	/// The text of the snap change list at each end, when it was captured.
	pub snap_start: Option<&'a str>,
	pub snap_end: Option<&'a str>,
	/// The launcher's record of each source query's exit status.
	pub sources: Option<&'a Value>,
	/// The identity of the reader that produced this reading.
	pub reader_sha256: &'a str,
	pub timestamps: Timestamps,
	/// The run's tick spacing and sample-matching bounds.
	pub shape: &'a Shape,
}

fn number(value: f64) -> Value {
	if value.is_finite() && value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
		Value::from(value as i64)
	} else {
		serde_json::Number::from_f64(value).map_or(Value::Null, Value::Number)
	}
}

fn optional(value: Option<f64>) -> Value {
	value.map_or(Value::Null, number)
}

/// A value inside a reason: a string bare, anything else as JSON, an absent one as `null`.
fn shown(value: &Value) -> String {
	match value {
		Value::String(text) => text.clone(),
		other => other.to_string(),
	}
}

fn strings(value: &Value) -> Vec<&str> {
	value
		.as_array()
		.map(|items| items.iter().filter_map(Value::as_str).collect())
		.unwrap_or_default()
}

fn unique(mut names: Vec<&str>) -> Vec<&str> {
	names.sort_unstable();
	names.dedup();
	names
}

/// The measured window's ticks from a sealed block, as the summary selects them.
pub fn ticks(block: &Path) -> Result<Value, String> {
	let verdict = crate::json::read(&block.join("verdict.json"))?;
	let bound = |path: &str| {
		at(&verdict, path)
			.and_then(Value::as_f64)
			.ok_or_else(|| format!("the verdict has no {path}"))
	};
	let (start, end) = (
		bound("detail.measured_start_ns")?,
		bound("detail.final_ns")?,
	);
	let path = block.join("observations.jsonl");
	let text =
		std::fs::read_to_string(&path).map_err(|error| format!("{}: {error}", path.display()))?;
	let mut walls = Vec::new();
	for (index, line) in text.lines().enumerate().skip(1) {
		let observation = exact::parse(line)
			.map_err(|error| format!("{} line {}: {error}", path.display(), index + 1))?;
		let measured = observation["kind"] == "tick"
			&& observation["t_mono_ns"]
				.as_f64()
				.is_some_and(|t| t >= start && t <= end)
			&& !observation["t_wall_unix_ms"].is_null();
		if measured {
			walls.push(observation["t_wall_unix_ms"].clone());
		}
	}
	Ok(
		json!({"ms": verdict["detail"]["measured_start_ns"], "me": verdict["detail"]["final_ns"], "w": walls}),
	)
}

/// The snap change ids of a captured change list, when its query succeeded.
fn snap_ids(text: Option<&str>, query_status: &str) -> Option<Vec<String>> {
	let text = text.filter(|_| query_status == "0")?;
	Some(
		text.lines()
			.skip(1)
			.filter_map(|line| line.split_whitespace().next())
			.filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
			.map(str::to_owned)
			.collect(),
	)
}

struct Reader<'a> {
	params: &'a InterferenceParams,
	/// The sampler's byte lines, in time order, with their times.
	samples: Vec<(&'a Value, f64)>,
	shape: &'a Shape,
	/// Every top-level group seen in the window except `user.slice` and the root.
	foreign: Vec<&'a str>,
}

impl<'a> Reader<'a> {
	/// The last sample at or before a wall-clock millisecond, if it is within two seconds.
	fn sample_at(&self, wall_ms: f64) -> Option<(&'a Value, f64)> {
		let target = wall_ms * 1_000_000.0;
		let index = self
			.samples
			.partition_point(|(_, time)| *time <= target)
			.checked_sub(1)?;
		(target - self.samples[index].1 <= self.shape.sample_proximity_ns)
			.then(|| self.samples[index])
	}

	/// Whether the group could be read in this sample.
	fn readable(sample: &Value, group: &str) -> bool {
		!strings(&sample["miss"]).contains(&group) && sample["io"].get(group).is_some()
	}

	fn counter(sample: &Value, group: &str, device: &str, index: usize) -> f64 {
		// A group with no line for the device has done nothing on it.
		sample["io"][group]
			.get(device)
			.map_or(0.0, |line| line[index].as_f64().unwrap_or(0.0))
	}

	/// Bytes read plus written by a group on the work device, or `None` when unreadable.
	fn bytes(&self, sample: &Value, group: &str) -> Option<f64> {
		Self::readable(sample, group).then(|| {
			let work = &self.params.work_dev;
			Self::counter(sample, group, work, 0) + Self::counter(sample, group, work, 1)
		})
	}

	/// Discard bytes of a group on the disk and on the work device.
	fn discards(&self, sample: &Value, group: &str) -> Option<f64> {
		Self::readable(sample, group).then(|| {
			Self::counter(sample, group, &self.params.disk_dev, 4)
				+ Self::counter(sample, group, &self.params.work_dev, 4)
		})
	}

	fn foreign_bytes(&self, sample: &Value) -> Option<f64> {
		self.foreign
			.iter()
			.map(|group| self.bytes(sample, group))
			.sum()
	}

	fn interval(
		&self,
		from: Option<(&Value, f64)>,
		to: Option<(&Value, f64)>,
	) -> Map<String, Value> {
		let object = |value: Value| value.as_object().cloned().unwrap_or_default();
		let Some(((a, from), (b, to))) = from
			.zip(to)
			.filter(|((_, a), (_, b))| b - a >= self.shape.min_interval_ns)
		else {
			return object(json!({"data": false, "class": "missing", "why": "no sample pair"}));
		};
		let _ = (from, to);
		let ends = (
			self.bytes(a, "(root)"),
			self.bytes(b, "(root)"),
			self.foreign_bytes(a),
			self.foreign_bytes(b),
		);
		let (Some(root_a), Some(root_b), Some(foreign_a), Some(foreign_b)) = ends else {
			let mut missing = strings(&a["miss"]);
			missing.extend(strings(&b["miss"]));
			return object(json!({"data": true, "class": "missing", "why": unique(missing)}));
		};
		let (root, foreign) = (root_b - root_a, foreign_b - foreign_a);
		let decreased = self.foreign.iter().any(|group| {
			self.bytes(b, group)
				.zip(self.bytes(a, group))
				.is_some_and(|(b, a)| b - a < 0.0)
		});
		object(if root < 0.0 || foreign < 0.0 || decreased {
			json!({"data": true, "class": "reset", "R": number(root), "F": number(foreign)})
		} else if root == 0.0 && foreign == 0.0 {
			json!({"data": true, "class": "zero/zero", "R": 0, "F": 0, "flagged": false})
		} else if root == 0.0 {
			json!({"data": true, "class": "nonzero/zero", "R": 0, "F": number(foreign), "flagged": true})
		} else if foreign > root {
			json!({"data": true, "class": "over-root", "R": number(root), "F": number(foreign),
				"ratio": number(foreign / root), "flagged": true})
		} else {
			json!({"data": true, "class": "ratio", "R": number(root), "F": number(foreign),
				"ratio": number(foreign / root),
				"flagged": foreign / root > self.params.interval_ratio_max})
		})
	}
}

fn sample_time(sample: &Value, timestamps: Timestamps) -> Option<f64> {
	let time = &sample["t"];
	match (time.as_u64(), timestamps) {
		(Some(nanos), Timestamps::AsFrozenReader) => Some(exact::as_frozen_reader_double(nanos)),
		(Some(nanos), Timestamps::Exact) => Some(nanos as f64),
		(None, _) => time.as_f64(),
	}
}

fn heavy_unit(params: &InterferenceParams, unit: &str) -> bool {
	unit.strip_suffix(".service")
		.or_else(|| unit.strip_suffix(".timer"))
		.is_some_and(|name| params.heavy_units.iter().any(|heavy| heavy == name))
}

fn foreign_journal_entry(params: &InterferenceParams, label: &str, entry: &Value) -> bool {
	let unit = entry["unit"].as_str().unwrap_or("");
	let message = entry["msg"].as_str().unwrap_or("");
	let started = message
		.strip_prefix("Starting ")
		.or_else(|| message.strip_prefix("Started "));
	heavy_unit(params, unit)
		|| started.is_some_and(|job| {
			params
				.heavy_messages
				.iter()
				.any(|heavy| job.starts_with(heavy.as_str()))
		})
		|| (entry["id"] == "anacron"
			&& message
				.find("Job ")
				.is_some_and(|at| message[at + 4..].contains(" started")))
		|| (entry["scope"] == "user"
			&& started.is_some()
			&& !unit.starts_with(&format!("cap-{label}")))
}

const BLIND_SPOTS: [&str; 6] = [
	"user.slice is one aggregate: the arm, this uid's other processes and other users' sessions are not separable by bytes",
	"root-only I/O (kernel threads, journal commits, root-charged writeback) is unattributable; reported, never subtracted",
	"other users' and non-dumpable processes' per-process I/O is unreadable",
	"processes that live and die between the 10 s census lines are not seen",
	"SSD-internal activity (FTL, garbage collection) and NVMe SMART are unobservable",
	"the device layer below the work device (dm-crypt, the disk) is outside the screen's one layer",
];
const SOURCES: [(&str, &str); 7] = [
	(
		"the system journal query (journalctl)",
		"journal.system.query_rc",
	),
	("the system journal filter (jq)", "journal.system.filter_rc"),
	(
		"the user journal query (journalctl --user)",
		"journal.user.query_rc",
	),
	("the user journal filter (jq)", "journal.user.filter_rc"),
	("the journal extract assembly", "journal.assembled_rc"),
	(
		"the snap change list at the start (snap changes)",
		"snap.start_rc",
	),
	(
		"the snap change list at the end (snap changes)",
		"snap.end_rc",
	),
];

/// The isolation reading under the frozen rules, as JSON: exactly what the serial pair's
/// reader gives.
pub fn read(params: &InterferenceParams, inputs: &Inputs<'_>) -> Value {
	read_under(params, inputs, IsolationPolicy::Frozen)
}

/// The isolation reading under a policy. Under the frozen rules every reason makes the result
/// UNVERIFIED. Under the fast-diagnostic rules only measured interference and missing sources
/// do; background activity is listed beside them, and so are the frozen rules' reasons.
pub fn read_under(
	params: &InterferenceParams,
	inputs: &Inputs<'_>,
	policy: IsolationPolicy,
) -> Value {
	let header = inputs.samples.iter().find(|line| line["header"] == true);
	let end = inputs.samples.iter().find(|line| line["end"] == true);
	let mut samples: Vec<(&Value, f64)> = inputs
		.samples
		.iter()
		.filter(|line| !line["io"].is_null())
		.filter_map(|line| Some((line, sample_time(line, inputs.timestamps)?)))
		.collect();
	samples.sort_by(|a, b| a.1.total_cmp(&b.1));

	let walls: Vec<&Value> = inputs.ticks["w"]
		.as_array()
		.map(|w| w.iter().collect())
		.unwrap_or_default();
	let wall = |index: Option<&&Value>| index.and_then(|wall| wall.as_f64()).unwrap_or(0.0);
	let (first_wall, last_wall) = (wall(walls.first()), wall(walls.last()));
	let expected = match (inputs.ticks["me"].as_f64(), inputs.ticks["ms"].as_f64()) {
		(Some(end), Some(start)) => ((end - start) / inputs.shape.tick_ns).floor(),
		_ => 0.0,
	};
	let window: Vec<(&Value, f64)> = samples
		.iter()
		.copied()
		.filter(|(_, time)| {
			*time >= first_wall * 1_000_000.0 - inputs.shape.sample_proximity_ns
				&& *time <= last_wall * 1_000_000.0
		})
		.collect();
	let mut seen: Vec<&str> = Vec::new();
	for (sample, _) in &window {
		seen.extend(
			sample["io"]
				.as_object()
				.into_iter()
				.flat_map(|io| io.keys().map(String::as_str)),
		);
		seen.extend(strings(&sample["miss"]));
		seen.extend(strings(&sample["tops"]));
	}
	let foreign: Vec<&str> = unique(seen)
		.into_iter()
		.filter(|group| *group != "user.slice" && *group != "(root)")
		.collect();
	let reader = Reader {
		shape: inputs.shape,
		params,
		samples,
		foreign,
	};

	// The byte screen, per measured-tick interval and over the window.
	let intervals: Vec<Map<String, Value>> = walls
		.windows(2)
		.map(|pair| {
			let at = |wall: &Value| reader.sample_at(wall.as_f64().unwrap_or(0.0));
			let mut interval = reader.interval(at(pair[0]), at(pair[1]));
			interval.insert("tick_w".to_owned(), pair[1].clone());
			interval
		})
		.collect();
	let class = |interval: &Map<String, Value>| interval["class"].as_str().unwrap_or("").to_owned();
	let usable: Vec<&Map<String, Value>> = intervals
		.iter()
		.filter(|i| !matches!(class(i).as_str(), "missing" | "reset"))
		.collect();
	let flagged = usable
		.iter()
		.filter(|interval| interval.get("flagged") == Some(&json!(true)))
		.count();
	let (start, finish) = (reader.sample_at(first_wall), reader.sample_at(last_wall));
	let whole = reader.interval(start, finish);
	let total = |key: &str| {
		usable
			.iter()
			.filter_map(|interval| interval[key].as_f64())
			.sum::<f64>()
	};
	let any_reset = intervals.iter().any(|interval| class(interval) == "reset");
	let (basis, root, foreign_bytes) =
		if matches!(class(&whole).as_str(), "missing" | "reset") || any_reset {
			(
				"sum of usable intervals",
				Some(total("R")),
				Some(total("F")),
			)
		} else {
			("window endpoints", whole["R"].as_f64(), whole["F"].as_f64())
		};
	let window_ratio = match (root, foreign_bytes) {
		(Some(root), Some(foreign)) if root > 0.0 => number(foreign / root),
		(_, Some(foreign)) if foreign > 0.0 => Value::from("nonzero/zero"),
		_ => json!(0),
	};
	let interval_flag =
		flagged as f64 > params.flagged_intervals_max_fraction * usable.len() as f64;
	let window_flag = window_ratio
		.as_f64()
		.is_none_or(|ratio| ratio > params.window_ratio_max);

	let ends = start.zip(finish).map(|((a, _), (b, _))| (a, b));
	let change =
		|read: &dyn Fn(&Value) -> Option<f64>| ends.and_then(|(a, b)| Some(read(b)? - read(a)?));
	let user_slice = change(&|sample| reader.bytes(sample, "user.slice"));
	let root_discard = change(&|sample| reader.discards(sample, "(root)"));
	let foreign_discard: Option<f64> = match ends {
		Some(_) => reader
			.foreign
			.iter()
			.map(|group| change(&|sample| reader.discards(sample, group)))
			.sum(),
		None => None,
	};

	// Attribution detail: the children of system.slice nearest the window's ends.
	let with_kids: Vec<&Value> = window
		.iter()
		.map(|(sample, _)| *sample)
		.filter(|sample| !sample["kids"].is_null())
		.collect();
	let attribution = match (with_kids.first(), with_kids.last()) {
		(Some(first), Some(last)) => {
			let bytes = |kids: &Value, unit: &str| {
				let line = &kids[unit][params.work_dev.as_str()];
				line[0].as_f64().unwrap_or(0.0) + line[1].as_f64().unwrap_or(0.0)
			};
			let mut units: Vec<(&String, f64)> = last["kids"]
				.as_object()
				.into_iter()
				.flatten()
				.map(|(unit, _)| {
					(
						unit,
						bytes(&last["kids"], unit) - bytes(&first["kids"], unit),
					)
				})
				.filter(|(_, change)| *change != 0.0)
				.collect();
			units.sort_by(|a, b| b.1.total_cmp(&a.1));
			units.truncate(12);
			json!(
				units
					.iter()
					.map(|(unit, bytes)| json!({"unit": unit, "bytes": number(*bytes)}))
					.collect::<Vec<_>>()
			)
		}
		_ => Value::Null,
	};
	let unreadable_children = unique(
		window
			.iter()
			.flat_map(|(sample, _)| strings(&sample["kmiss"]))
			.collect(),
	);

	// Set changes in the window.
	let mut top_sets: Vec<Vec<&str>> = window
		.iter()
		.filter(|(sample, _)| !sample["tops"].is_null())
		.map(|(sample, _)| {
			unique(
				strings(&sample["tops"])
					.into_iter()
					.filter(|g| *g != "user.slice")
					.collect(),
			)
		})
		.collect();
	top_sets.sort();
	top_sets.dedup();
	let mut user_sets: Vec<Vec<&str>> = window
		.iter()
		.map(|(sample, _)| {
			unique(
				sample["ou"]
					.as_object()
					.into_iter()
					.flat_map(|ou| ou.keys().map(String::as_str))
					.collect(),
			)
		})
		.collect();
	user_sets.sort();
	user_sets.dedup();

	// Other users: dirty and writeback pages, and whether their I/O pressure rose.
	let mut by_user: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
	for (sample, _) in &window {
		for (user, reading) in sample["ou"].as_object().into_iter().flatten() {
			by_user.entry(user).or_default().push(reading);
		}
	}
	let other_users: Vec<Value> = by_user
		.iter()
		.map(|(user, readings)| {
			let highest = |key: &str| {
				readings
					.iter()
					.map(|reading| reading[key].as_f64())
					.collect::<Option<Vec<f64>>>()
					.map(|all| all.into_iter().fold(f64::NEG_INFINITY, f64::max))
			};
			let rise = |read: &dyn Fn(&Value) -> Option<f64>| {
				Some(read(readings.last()?)? - read(readings.first()?)?)
			};
			json!({
				"user": user,
				"max_dirty": optional(highest("dirty")),
				"max_writeback": optional(highest("wb")),
				"io_some_delta": optional(rise(&|reading| reading["iop"][0].as_f64())),
				"cpu_usec_delta": optional(rise(&|reading| reading["cpu"].as_f64())),
			})
		})
		.collect();
	let active = |user: &&Value| {
		["max_dirty", "max_writeback", "io_some_delta"]
			.iter()
			.any(|key| user[*key].as_f64().unwrap_or(1.0) > 0.0)
	};

	// This user's own processes outside the arm and the launcher's session, from the census.
	let census: Vec<(&Value, &Value)> = window
		.iter()
		.filter(|(sample, _)| !sample["own"].is_null())
		.flat_map(|(sample, _)| {
			sample["own"]
				.as_array()
				.into_iter()
				.flatten()
				.map(move |p| (p, &sample["t"]))
		})
		.collect();
	let first_census = window
		.iter()
		.find(|(sample, _)| !sample["own"].is_null())
		.map(|(sample, _)| &sample["t"]);
	let mut by_pid: BTreeMap<u64, Vec<(&Value, &Value)>> = BTreeMap::new();
	for (process, time) in census {
		by_pid
			.entry(process["pid"].as_u64().unwrap_or(0))
			.or_default()
			.push((process, time));
	}
	let own: Vec<Value> = by_pid
		.values()
		.map(|sightings| {
			let (first, first_time) = sightings[0];
			let bytes: Vec<f64> = sightings
				.iter()
				.filter(|(process, _)| process["rb"].is_number())
				.map(|(process, _)| {
					process["rb"].as_f64().unwrap_or(0.0) + process["wb"].as_f64().unwrap_or(0.0)
				})
				.collect();
			json!({
				"pid": first["pid"],
				"comm": first["comm"],
				"cg": first["cg"],
				"first_seen_at_window_start": Some(first_time) == first_census,
				"unreadable": sightings.iter().all(|(process, _)| process["io"] == "unreadable"),
				"bytes_delta": optional((bytes.len() >= 2).then(|| bytes[bytes.len() - 1] - bytes[0])),
				"bytes_at_first_sight": optional(bytes.first().copied()),
			})
		})
		.collect();
	let own_hits: Vec<&Value> = own
		.iter()
		.filter(|process| {
			process["bytes_delta"].as_f64().unwrap_or(0.0) > 0.0
				|| (process["first_seen_at_window_start"] == false
					&& process["bytes_at_first_sight"].as_f64().unwrap_or(0.0) > 0.0)
				|| process["comm"]
					.as_str()
					.is_some_and(|comm| params.build_commands.iter().any(|b| b == comm))
		})
		.collect();
	// Under the fast-diagnostic policy a process counts when its I/O was measured inside the
	// window: its bytes grew while it was watched, or it started inside the window (so the
	// bytes it had when first seen are the window's), or it is build or measurement work. A
	// process that was only first noticed during the window, having started before it, is
	// background.
	let window_start_ms = first_wall - inputs.shape.sample_proximity_ns / 1e6;
	let started_in_window = |process: &Value| {
		let pid = process["pid"].as_u64().unwrap_or(0);
		by_pid.get(&pid).is_some_and(|sightings| {
			sightings[0].0["start_ms"]
				.as_f64()
				.is_some_and(|start| start >= window_start_ms)
		})
	};
	let measured = |process: &&Value| {
		process["bytes_delta"].as_f64().unwrap_or(0.0) > 0.0
			|| (started_in_window(process)
				&& process["bytes_at_first_sight"].as_f64().unwrap_or(0.0) > 0.0)
			|| process["comm"]
				.as_str()
				.is_some_and(|comm| params.build_commands.iter().any(|b| b == comm))
	};
	let own_measured: Vec<&Value> = own.iter().filter(measured).collect();
	let unreadable_own = unique(
		own.iter()
			.filter(|p| p["unreadable"] == true)
			.filter_map(|p| p["comm"].as_str())
			.collect(),
	);

	// The journal extract's entries inside the window (its times are microseconds).
	let journal: Vec<&Value> = inputs
		.journal
		.unwrap_or_default()
		.iter()
		.filter(|entry| {
			entry["t"]
				.as_f64()
				.is_some_and(|t| t >= first_wall * 1000.0 && t <= last_wall * 1000.0)
		})
		.collect();
	let foreign_work: Vec<&Value> = journal
		.iter()
		.copied()
		.filter(|entry| foreign_journal_entry(params, inputs.label, entry))
		.collect();

	// Each required source's exit status: zero succeeded; anything else, or no record, fails.
	let sources = inputs
		.sources
		.filter(|record| record["kind"] == "interference-sources");
	let source_failures: Vec<String> = match sources {
		None => vec![
			"no source status record (the exit status of the journal and snap queries unknown)"
				.to_owned(),
		],
		Some(record) => SOURCES
			.iter()
			.filter_map(|(name, path)| {
				let status = at(record, path).unwrap_or(&Value::Null);
				(status.as_f64() != Some(0.0)).then(|| {
					let shown = if status.is_null() {
						"unrecorded".to_owned()
					} else {
						shown(status)
					};
					format!("{name} did not succeed (exit status {shown})")
				})
			})
			.collect(),
	};
	let status = |path: &str| {
		sources.map_or_else(
			|| "null".to_owned(),
			|record| shown(at(record, path).unwrap_or(&Value::Null)),
		)
	};
	let snap_start = snap_ids(inputs.snap_start, &status("snap.start_rc"));
	let snap_end = snap_ids(inputs.snap_end, &status("snap.end_rc"));
	let new_snaps: Option<Vec<&String>> = snap_start
		.as_ref()
		.zip(snap_end.as_ref())
		.map(|(before, after)| after.iter().filter(|id| !before.contains(id)).collect());

	let pinned = |observed: &str, field: &str| header.is_some_and(|h| h[field] == observed);
	let mapping_ok = pinned(&params.work_dev, "work_root_dev")
		&& pinned(&params.work_dev, "work_dev")
		&& pinned(&params.dm_name, "dm_name")
		&& pinned(&params.disk, "disk")
		&& pinned(&params.dm_parent_dev, "dm_parent_dev")
		&& pinned(&params.disk_dev, "disk_dev");
	let covered = expected > 0.0 && usable.len() as f64 >= params.coverage_min_fraction * expected;
	let seen_or = |field: &str| {
		header.map_or_else(
			|| "?".to_owned(),
			|h| {
				if h[field].is_null() {
					"?".to_owned()
				} else {
					shown(&h[field])
				}
			},
		)
	};
	let or_unknown = |value: &Value| {
		if value.is_null() {
			"?".to_owned()
		} else {
			shown(value)
		}
	};

	// Every reason, in the frozen reader's order, with whether the fast-diagnostic policy
	// judges it (measured interference, or a source the reading needs) or only records it
	// (background activity).
	let mut noted: Vec<(bool, String)> = Vec::new();
	if !mapping_ok {
		noted.push((
			true,
			format!(
				"device mapping not as pinned (work root {}, dm {}, disk {})",
				seen_or("work_root_dev"),
				seen_or("dm_name"),
				seen_or("disk")
			),
		));
	}
	if !covered {
		noted.push((
			true,
			format!(
				"coverage {} of {} expected intervals usable (< 90 %)",
				usable.len(),
				number(expected)
			),
		));
	}
	if interval_flag {
		noted.push((
			true,
			format!(
				"foreign bytes > 10 % of root bytes in {flagged} of {} usable intervals (> 10 %)",
				usable.len()
			),
		));
	}
	if window_flag {
		noted.push((
			true,
			format!(
				"foreign bytes {} of root {} over the window ({}; > 1 %)",
				optional(foreign_bytes),
				optional(root),
				shown(&window_ratio)
			),
		));
	}
	if foreign_discard.is_none_or(|bytes| bytes > 0.0) {
		noted.push((
			true,
			format!(
				"foreign discard/maintenance bytes {} in the window",
				optional(foreign_discard)
			),
		));
	}
	let described = |processes: &[&Value]| -> String {
		let each: Vec<String> = processes
			.iter()
			.map(|process| {
				format!(
					"{}[{}] +{} B ({} B at first sight)",
					shown(&process["comm"]),
					process["pid"],
					or_unknown(&process["bytes_delta"]),
					or_unknown(&process["bytes_at_first_sight"])
				)
			})
			.collect();
		each.join(", ")
	};
	// The own-process reason differs between the policies, so it is placed after the fact.
	let own_position = noted.len();
	let own_reason = (!own_hits.is_empty()).then(|| {
		format!(
			"own process(es) outside the arm and the kit with I/O or a build/measurement process: {}",
			described(&own_hits)
		)
	});
	let active_users: Vec<String> = other_users
		.iter()
		.filter(active)
		.map(|user| {
			format!(
				"{} dirty {} writeback {} io some +{}",
				shown(&user["user"]),
				user["max_dirty"],
				user["max_writeback"],
				user["io_some_delta"]
			)
		})
		.collect();
	if !active_users.is_empty() {
		noted.push((
			false,
			format!(
				"other-uid activity indicated (bytes unobservable): {}",
				active_users.join("; ")
			),
		));
	}
	if top_sets.len() > 1 {
		noted.push((
			false,
			"the top-level group set changed in the window".to_owned(),
		));
	}
	if user_sets.len() > 1 {
		noted.push((
			false,
			"another user's slice appeared or vanished in the window".to_owned(),
		));
	}
	if inputs.journal.is_none() {
		noted.push((false, "no journal extract".to_owned()));
	}
	if !foreign_work.is_empty() {
		let named: Vec<String> = foreign_work
			.iter()
			.map(|entry| {
				let source = if entry["unit"].is_null() || entry["unit"] == false {
					&entry["id"]
				} else {
					&entry["unit"]
				};
				format!("{}: {}", shown(source), shown(&entry["msg"]))
			})
			.collect();
		noted.push((
			false,
			format!("known foreign work in the journal: {}", named.join("; ")),
		));
	}
	if snap_start.is_none() || snap_end.is_none() {
		noted.push((false, "snap state unread at an end".to_owned()));
	}
	if let Some(new) = new_snaps.as_ref().filter(|new| !new.is_empty()) {
		noted.push((
			false,
			format!("new snap change(s) during the arm: {}", json!(new)),
		));
	}
	if end.is_none() {
		noted.push((true, "no sampler end record (its cost unknown)".to_owned()));
	}
	for failure in &source_failures {
		noted.push((false, format!("source unavailable: {failure}")));
	}

	// The frozen rules: every reason counts.
	let mut frozen_reasons: Vec<String> = noted.iter().map(|(_, text)| text.clone()).collect();
	if let Some(own) = &own_reason {
		frozen_reasons.insert(own_position, own.clone());
	}
	// The fast-diagnostic rules: judged reasons count, the rest is recorded as background.
	let mut judged: Vec<String> = noted
		.iter()
		.filter(|(judged, _)| *judged)
		.map(|(_, text)| text.clone())
		.collect();
	let judged_before_own = noted
		.iter()
		.take(own_position)
		.filter(|(judged, _)| *judged)
		.count();
	if !own_measured.is_empty() {
		judged.insert(
			judged_before_own,
			format!(
				"own process(es) outside the arm and the kit with I/O measured in the window, or a \
				 build/measurement process: {}",
				described(&own_measured)
			),
		);
	}
	let mut background: Vec<String> = noted
		.iter()
		.filter(|(judged, _)| !*judged)
		.map(|(_, text)| text.clone())
		.collect();
	let noticed: Vec<&Value> = own_hits
		.iter()
		.copied()
		.filter(|process| {
			!own_measured
				.iter()
				.any(|measured| measured["pid"] == process["pid"])
		})
		.collect();
	if !noticed.is_empty() {
		background.insert(
			0,
			format!(
				"own process(es) first noticed in the window, started before it, with no I/O \
				 measured in it: {}",
				described(&noticed)
			),
		);
	}
	let reasons = match policy {
		IsolationPolicy::Frozen => frozen_reasons.clone(),
		IsolationPolicy::FastDiagnostic => judged,
	};

	let mut classes: BTreeMap<String, usize> = BTreeMap::new();
	for interval in &intervals {
		*classes.entry(class(interval)).or_default() += 1;
	}
	let observed = header.map_or(Value::Null, |h| {
		json!({
			"work_root_dev": h["work_root_dev"], "work_dev": h["work_dev"], "dm_name": h["dm_name"],
			"dm_parent": h["dm_parent"], "dm_parent_dev": h["dm_parent_dev"], "disk": h["disk"],
			"disk_dev": h["disk_dev"],
		})
	});
	let root_only = match (root, foreign_bytes, user_slice) {
		(Some(root), Some(foreign), Some(user)) => Some(root - foreign - user),
		_ => None,
	};
	let self_cost = end.map(|end| &end["self"]);
	let ticks_of = |key: &str| self_cost.and_then(|cost| cost[key].as_f64());
	let cpu_secs = (|| {
		Some(
			(ticks_of("utime_ticks")?
				+ ticks_of("stime_ticks")?
				+ ticks_of("cutime_ticks")?
				+ ticks_of("cstime_ticks")?)
				/ ticks_of("clk_tck")?,
		)
	})();
	let run_secs = end.zip(header).and_then(|(end, header)| {
		Some((sample_time(end, inputs.timestamps)? - sample_time(header, inputs.timestamps)?) / 1e9)
	});
	let or_null = |value: Option<&Value>| {
		value
			.filter(|v| !v.is_null() && **v != false)
			.cloned()
			.unwrap_or(Value::Null)
	};

	let mut reading = json!({
		"reader_sha256": inputs.reader_sha256,
		"label": inputs.label,
		"result": if reasons.is_empty() { "screen clear within observed scope" } else { "UNVERIFIED" },
		"reasons": reasons,
		"adequate": header.is_some()
			&& pinned(&params.work_dev, "work_root_dev")
			&& pinned(&params.dm_name, "dm_name")
			&& pinned(&params.disk, "disk")
			&& covered,
		"device": {
			"pinned": {"work": params.work_dev, "dm_name": params.dm_name, "dm_parent": params.dm_parent_dev,
				"disk": params.disk, "disk_dev": params.disk_dev},
			"observed": observed,
		},
		"layer": {
			"kind": format!("cgroup io.stat rbytes + wbytes on {}", params.work_dev),
			"numerator_groups": reader.foreign,
			"denominator": "(root)",
			"excluded": ["user.slice (holds the arm; not separable)"],
		},
		"intervals": {
			"expected": number(expected),
			"usable": usable.len(),
			"flagged": flagged,
			"classes": classes,
			"per_interval": intervals,
		},
		"window": {
			"basis": basis,
			"R": optional(root),
			"F": optional(foreign_bytes),
			"ratio": window_ratio,
			"user_slice_bytes": optional(user_slice),
			"root_only_bytes_reported_only": optional(root_only),
			"foreign_discard_bytes": optional(foreign_discard),
			"root_discard_bytes": optional(root_discard),
		},
		"flags": {
			"interval": {"flagged": flagged, "usable": usable.len(),
				"threshold": "F/R > 10 % in > 10 % of usable intervals", "fired": interval_flag},
			"window": {"ratio": window_ratio, "threshold": "F/R > 1 % over the measured window",
				"fired": window_flag},
			"note": "frozen pragmatic flags, not validated noise bounds",
		},
		"attribution": {
			"system_slice_children_top": attribution,
			"unreadable_children": unreadable_children,
			"note": "children explain system.slice; they are never added to it",
		},
		"other_uid": other_users,
		"own_processes": {
			"outside_arm_and_kit": own.len(),
			"with_io_or_build": own_hits,
			"unreadable": unreadable_own,
		},
		"journal": {
			"given": inputs.journal.is_some(),
			"entries_in_window": journal.len(),
			"known_foreign_work": foreign_work,
			"named": journal.iter().take(40)
				.map(|entry| json!({"unit": entry["unit"], "id": entry["id"], "msg": entry["msg"]}))
				.collect::<Vec<_>>(),
		},
		"snap": {"start": snap_start, "end": snap_end},
		"sources": {
			"record": sources,
			"failed": source_failures,
			"rule": "a required source that did not succeed is UNVERIFIED; a successful query with zero entries or an empty snap list is valid",
		},
		"sampler": {
			"cpus": or_null(header.map(|h| &h["sampler_cpus"])),
			"samples_total": reader.samples.len(),
			"samples_in_window": window.len(),
			"window_secs": number((last_wall - first_wall) / 1000.0),
			"cost": or_null(self_cost),
			"stopped_by": or_null(end.map(|end| &end["stopped_by"])),
			"cpu_secs": optional(cpu_secs),
			"run_secs": optional(run_secs),
		},
		"blind_spots": BLIND_SPOTS,
		"label_note": "a clear result is a screen clear within observed scope, never verified physical isolation",
	});
	if policy == IsolationPolicy::FastDiagnostic {
		reading["policy"] = json!(
			"fast-diagnostic: background activity is recorded, measured interference is judged"
		);
		reading["background"] = json!(background);
		reading["frozen_rule_reasons"] = json!(frozen_reasons);
	}
	reading
}
