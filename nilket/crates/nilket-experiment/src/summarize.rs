//! One arm's facts, read from its sealed block and record directories: the summary the gate
//! and the decision consume. Read-only.
//!
//! The block's seal lists its configuration file, so verifying the seal hashes that file's
//! bytes. Nothing else touches it: the summary does not parse it or report anything from it.
//! The first line of the observations is skipped.
//!
//! This is the serial pair's frozen reader, step for step. Every number is a double, as it is
//! there, so the arithmetic and its rounding are the same. A missing input is `null` in the
//! summary, never a zero; an input of the wrong shape is an error, never a guess.

use std::cmp::Ordering;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use serde_json::{Map, Value, json};

use crate::digest::Sha256Hex;
use crate::json::{at, read_optional};
pub use crate::profile::{Shape, Timestamps};

const ROWS_PRUNED: &str = "table_retention_l2_rows_pruned_total{kind=\"data\"} ";
const STEPS_REWRITTEN: &str = "certified_tier_steps_total{outcome=\"rewritten\"} ";
const TIER_COUNTERS: [(&str, &str); 4] = [
	(
		"first_tier_uploads",
		"wendelon_l2_upload_latency_seconds_count",
	),
	(
		"counted_successes_tiered_slabs",
		"wendelon_storage_tiered_slabs_total",
	),
	("tier_failures", "wendelon_storage_tiering_failures_total"),
	("pass_errors", "wendelon_storage_tiering_pass_errors_total"),
];

const INTERVAL_FIELDS: [&str; 7] = [
	"node_cpu_some",
	"node_io_some",
	"node_mem_some",
	"host_io_full",
	"host_mem_full",
	"dev_util",
	"foreign_cores",
];

type Outcome<T> = Result<T, String>;

/// A double as the summary carries it: an integer when it is one, `null` when it is not finite.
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

fn field(value: &Value, path: &str) -> Value {
	at(value, path).cloned().unwrap_or(Value::Null)
}

fn double(value: &Value, path: &str) -> Option<f64> {
	at(value, path)?.as_f64()
}

fn required(value: &Value, path: &str, what: &str) -> Outcome<f64> {
	double(value, path).ok_or_else(|| format!("{what}: {path} is not a number"))
}

fn lines(path: &Path) -> Outcome<impl Iterator<Item = Outcome<String>>> {
	let file = File::open(path).map_err(|error| format!("{}: {error}", path.display()))?;
	let shown = path.display().to_string();
	Ok(BufReader::new(file)
		.lines()
		.map(move |line| line.map_err(|e| format!("{shown}: {e}"))))
}

fn json_lines(path: &Path, skip: usize) -> Outcome<Vec<Value>> {
	let mut values = Vec::new();
	for (index, line) in lines(path)?.enumerate().skip(skip) {
		let line = line?;
		if line.trim().is_empty() {
			continue;
		}
		let value = crate::exact::parse(&line)
			.map_err(|error| format!("{} line {}: {error}", path.display(), index + 1))?;
		values.push(value);
	}
	Ok(values)
}

/// A file's text without its trailing newlines, as a shell substitution reads it.
fn trimmed(path: &Path) -> Option<String> {
	std::fs::read_to_string(path)
		.ok()
		.map(|text| text.trim_end_matches('\n').to_owned())
}

/// The digits after the first occurrence of `prefix`, as a number.
fn counter_after(metrics: &str, prefix: &str) -> Option<f64> {
	let rest = &metrics[metrics.find(prefix)? + prefix.len()..];
	let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
	rest[..digits].parse().ok()
}

/// The median as the reader takes it: the middle value, or the mean of the two middle ones.
fn median(mut values: Vec<f64>) -> Option<f64> {
	values.sort_by(f64::total_cmp);
	let n = values.len();
	match n {
		0 => None,
		_ if n % 2 == 1 => Some(values[(n - 1) / 2]),
		_ => Some((values[n / 2 - 1] + values[n / 2]) / 2.0),
	}
}

/// The `p` quantile of sorted values: the value at rank `ceil(p * n)`.
fn quantile(sorted: &[f64], p: f64) -> Option<f64> {
	let rank = (p * sorted.len() as f64).ceil() as usize;
	sorted.get(rank.checked_sub(1)?).copied()
}

/// Verifies a `sha256sum` list in `dir` strictly: every line well formed, every listed file
/// present with its digest. A missing list does not verify.
fn seal_verifies(dir: &Path) -> bool {
	let Ok(list) = std::fs::read_to_string(dir.join("SHA256SUMS")) else {
		return false;
	};
	!list.is_empty()
		&& list.lines().all(|line| {
			let Some((digest, name)) = line.split_once(' ') else {
				return false;
			};
			let name = name.strip_prefix([' ', '*']).unwrap_or("");
			!name.is_empty()
				&& Sha256Hex::parse(digest).is_ok()
				&& Sha256Hex::of_file(&dir.join(name)).is_ok_and(|actual| actual.as_str() == digest)
		})
}

fn seal_sha256(dir: &Path) -> String {
	Sha256Hex::of_file(&dir.join("SHA256SUMS"))
		.map_or_else(|_| String::new(), |digest| digest.as_str().to_owned())
}

/// One tick of the node's observations, reduced to what the summary reads.
struct Tick {
	index: f64,
	mono_ns: Option<f64>,
	rss_kib: Option<f64>,
	gid: Value,
	storage_index_bytes: Option<f64>,
	others: Value,
	hits: Option<f64>,
	misses: Option<f64>,
	evictions: Option<f64>,
	live: Value,
	states: Vec<Value>,
	/// Rows pruned and steps rewritten, on the ticks that begin or end a tier cycle. A counter
	/// that is not in the tick's scrape is `None`.
	cycle: Option<(Option<f64>, Option<f64>)>,
}

fn tick(observation: &Value, shape: &Shape) -> Outcome<Option<Tick>> {
	let index = required(observation, "index", "a tick")?;
	let stores = at(observation, "redb_cache.stores").unwrap_or(&Value::Null);
	let used = |store: &str| field(stores, &format!("{store}.used_bytes"));
	let phase = index.rem_euclid(shape.cycle_period_ticks);
	let on_cycle = phase == 0.0 || phase == shape.cycle_length_ticks;
	let cycle = if on_cycle {
		// A cycle tick with no scrape text at all is not a tick of the summary.
		let Some(metrics) = at(observation, "metrics").and_then(Value::as_str) else {
			return Ok(None);
		};
		Some((
			counter_after(metrics, ROWS_PRUNED),
			counter_after(metrics, STEPS_REWRITTEN),
		))
	} else {
		None
	};
	Ok(Some(Tick {
		index,
		mono_ns: double(observation, "t_mono_ns"),
		rss_kib: double(observation, "rss_kib"),
		gid: field(observation, "decisions.current_gid"),
		storage_index_bytes: double(stores, "storage_index.used_bytes"),
		others: json!([
			used("pending_finalizations"),
			used("mutation_outcomes"),
			used("drop_reclaim_progress")
		]),
		hits: double(stores, "storage_index.read_hits"),
		misses: double(stores, "storage_index.read_misses"),
		evictions: double(stores, "storage_index.evictions"),
		live: field(observation, "live_requested.bytes"),
		states: stores
			.as_object()
			.map(|stores| stores.values().map(|store| field(store, "state")).collect())
			.unwrap_or_default(),
		cycle,
	}))
}

/// Both tier counters of a tick that begins or ends a cycle. A cycle cannot be measured from
/// a scrape that lacks one, so that is an error, never a shorter list of cycles.
fn tier_counters_of(tick: &Tick) -> Outcome<(f64, f64)> {
	match tick.cycle {
		Some((Some(rows), Some(rewritten))) => Ok((rows, rewritten)),
		_ => Err(format!(
			"tick {}: a tier counter is missing from its scrape",
			tick.index
		)),
	}
}

fn between(ticks: &[Tick], from: f64, to: f64) -> Vec<&Tick> {
	ticks
		.iter()
		.filter(|tick| tick.mono_ns.is_some_and(|t| t >= from && t <= to))
		.collect()
}

/// The storage-index open lines of the node log: branch and cache budget.
fn open_lines(block: &Path) -> Value {
	let Ok(log) = std::fs::read(block.join("node.log")) else {
		return json!([]);
	};
	let log = String::from_utf8_lossy(&log);
	let lines: Vec<Value> = log
		.lines()
		.map(strip_colour)
		.filter(|line| line.contains("storage index database opened"))
		.map(|line| {
			let (branch, budget) = open_line(&line).unwrap_or_else(|| {
				let mut words = line.split(' ');
				(
					words.next().map(str::to_owned),
					words.next().map(str::to_owned),
				)
			});
			json!({"branch": branch, "budget": budget})
		})
		.collect();
	Value::from(lines)
}

/// Removes terminal colour sequences (`ESC [ digits and semicolons m`).
fn strip_colour(line: &str) -> String {
	let mut out = String::with_capacity(line.len());
	let mut rest = line;
	while let Some(start) = rest.find("\u{1b}[") {
		let sequence = &rest[start + 2..];
		let length = sequence
			.bytes()
			.take_while(|b| b.is_ascii_digit() || *b == b';')
			.count();
		if sequence.as_bytes().get(length) == Some(&b'm') {
			out.push_str(&rest[..start]);
			rest = &sequence[length + 1..];
		} else {
			out.push_str(&rest[..start + 2]);
			rest = sequence;
		}
	}
	out.push_str(rest);
	out
}

/// `branch=<quoted or bare lowercase word> ... cache_budget_bytes=<word>`, taking the last
/// `branch=` and the last `cache_budget_bytes=` after it that fit, as a greedy match does.
fn open_line(line: &str) -> Option<(Option<String>, Option<String>)> {
	for (branch_at, _) in line.rmatch_indices("branch=") {
		let rest = line[branch_at + "branch=".len()..].trim_start_matches('"');
		let word = rest.bytes().take_while(u8::is_ascii_lowercase).count();
		let after = rest[word..].strip_prefix('"').unwrap_or(&rest[word..]);
		if word == 0 || !after.starts_with(' ') {
			continue;
		}
		for (budget_at, _) in after.rmatch_indices("cache_budget_bytes=") {
			let value = &after[budget_at + "cache_budget_bytes=".len()..];
			let length = value
				.bytes()
				.take_while(|b| b.is_ascii_alphanumeric() || matches!(b, b'(' | b')'))
				.count();
			if length > 0 {
				return Some((
					Some(rest[..word].to_owned()),
					Some(value[..length].to_owned()),
				));
			}
		}
	}
	None
}

/// The four tier counters between the reset acknowledgement's scrape and the final scrape.
fn tier_counters(observations: &[Value]) -> Value {
	let scrape = |kind: &str| {
		let observation = observations.iter().find(|o| o["kind"] == kind)?;
		let text = ["metrics", "pre_scrape"]
			.iter()
			.find_map(|key| {
				observation
					.get(key)
					.filter(|v| !v.is_null() && **v != false)
			})
			.and_then(Value::as_str)
			.unwrap_or("");
		Some(text.to_owned())
	};
	let counter = |text: &Option<String>, name: &str| -> Option<f64> {
		text.as_ref()?
			.lines()
			.filter_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
			.filter(|value| {
				!value.is_empty()
					&& value
						.bytes()
						.all(|b| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'+'))
			})
			.filter_map(|value| value.parse().ok())
			.next_back()
	};
	let (start, end) = (scrape("reset_ack"), scrape("final"));
	let mut out = Map::new();
	for (name, metric) in TIER_COUNTERS {
		let delta = counter(&end, metric)
			.zip(counter(&start, metric))
			.map(|(b, a)| b - a);
		out.insert(name.to_owned(), optional(delta));
	}
	out.insert(
		"basis".to_owned(),
		Value::from(
			"reset_ack.pre_scrape to final.metrics (the frozen predicate's endpoints); \
			 counted_successes is the predicate's counter, unchanged",
		),
	);
	Value::Object(out)
}

/// `"16,18-19"` as CPU numbers.
fn cpu_list(text: &str) -> Outcome<Vec<f64>> {
	let mut cpus = Vec::new();
	for part in text
		.split(',')
		.filter(|part| !text.is_empty() || !part.is_empty())
	{
		let parse = |cpu: &str| cpu.parse::<i64>().map_err(|_| format!("CPU list {text:?}"));
		match part.split_once('-') {
			Some((from, to)) => cpus.extend((parse(from)?..=parse(to)?).map(|cpu| cpu as f64)),
			None => cpus.push(parse(part)? as f64),
		}
	}
	Ok(cpus)
}

/// A thread's allowed-CPU list as the strings it names, ranges expanded.
fn cpu_mask(text: &str) -> Vec<String> {
	text.split(',')
		.flat_map(|part| match part.split_once('-') {
			Some((from, to)) => match (from.parse::<i64>(), to.parse::<i64>()) {
				(Ok(from), Ok(to)) => (from..=to).map(|cpu| cpu.to_string()).collect(),
				_ => vec![part.to_owned()],
			},
			None => vec![part.to_owned()],
		})
		.collect()
}

/// The cgroup is the arm unit's `main` or `node` child.
fn in_arm_unit(cgroup: &str) -> bool {
	let Some(unit) = cgroup
		.strip_suffix("/main")
		.or_else(|| cgroup.strip_suffix("/node"))
	else {
		return false;
	};
	unit.strip_suffix("-p1.service")
		.and_then(|rest| rest.rsplit_once('/'))
		.and_then(|(_, name)| name.strip_prefix("cap-"))
		.is_some_and(|label| !label.is_empty())
}

/// The reader's ordering of sort keys: numbers before strings, each in its own order.
fn key_order(a: &Value, b: &Value) -> Ordering {
	match (a.as_f64(), b.as_f64(), a.as_str(), b.as_str()) {
		(Some(a), Some(b), ..) => a.total_cmp(&b),
		(Some(_), None, ..) => Ordering::Less,
		(None, Some(_), ..) => Ordering::Greater,
		(.., Some(a), Some(b)) => a.cmp(b),
		_ => a.to_string().cmp(&b.to_string()),
	}
}

/// The first entry of each key, in key order, at most twenty.
fn first_of_each(mut entries: Vec<Value>, key: &str) -> Value {
	entries.sort_by(|a, b| key_order(&a[key], &b[key]));
	entries.dedup_by(|later, earlier| later[key] == earlier[key]);
	entries.truncate(20);
	Value::from(entries)
}

fn sample_time(sample: &Value, timestamps: Timestamps) -> Outcome<f64> {
	let time = &sample["t_unix_ns"];
	match (time.as_u64(), timestamps) {
		(Some(nanos), Timestamps::AsFrozenReader) => {
			Ok(crate::exact::as_frozen_reader_double(nanos))
		}
		(Some(nanos), Timestamps::Exact) => Ok(nanos as f64),
		(None, _) => time
			.as_f64()
			.ok_or_else(|| "a pressure sample has no time".to_owned()),
	}
}

/// The last pressure sample at or before a wall-clock millisecond, if it is within two
/// seconds, with its time.
fn sample_at<'a>(
	samples: &'a [Value],
	times: &[f64],
	wall_ms: f64,
	shape: &Shape,
) -> Option<(&'a Value, f64)> {
	let target = wall_ms * 1_000_000.0;
	let index = times
		.partition_point(|time| *time <= target)
		.checked_sub(1)?;
	(target - times[index] <= shape.sample_proximity_ns).then(|| (&samples[index], times[index]))
}

/// The change of one counter between two samples, when both ends are numbers.
fn delta(from: &Value, to: &Value, path: &str) -> Option<f64> {
	Some(double(to, path)? - double(from, path)?)
}

type Sample<'a> = Option<(&'a Value, f64)>;

fn interval(tick: f64, from: Sample<'_>, to: Sample<'_>, cpus: &[f64], shape: &Shape) -> Value {
	let ends = from.zip(to).map(|((a, from), (b, to))| (a, b, to - from));
	let Some((a, b, span)) = ends.filter(|(.., span)| *span >= shape.min_interval_ns) else {
		return json!({"tick": number(tick), "data": false});
	};
	let dt = span / 1000.0;
	let share = |path: &str| optional(delta(a, b, path).map(|change| change / dt));
	let busy: Option<Vec<f64>> = cpus
		.iter()
		.map(|cpu| {
			let jiffies = |sample: &Value| sample["cpu"][number(*cpu).to_string()][0].as_f64();
			Some(jiffies(b)? - jiffies(a)?)
		})
		.collect();
	let foreign = match (
		busy,
		delta(a, b, "node.usage_usec"),
		delta(a, b, "main.usage_usec"),
	) {
		(Some(busy), Some(node), Some(main)) if !busy.is_empty() => {
			Some((busy.iter().sum::<f64>() * 10000.0 - (node + main)) / dt)
		}
		_ => None,
	};
	json!({
		"tick": number(tick),
		"data": true,
		"node_cpu_some": share("node.cpu.some"),
		"node_io_some": share("node.io.some"),
		"node_mem_some": share("node.memory.some"),
		"host_io_full": share("host_psi.io.full"),
		"host_mem_full": share("host_psi.memory.full"),
		"dev_util": optional(delta(a, b, "dev.io_ticks_ms").map(|ticks| ticks * 1000.0 / dt)),
		"foreign_cores": optional(foreign),
	})
}

fn usable(interval: &Value) -> bool {
	interval["data"] == true
		&& INTERVAL_FIELDS
			.iter()
			.all(|field| interval[*field].is_number())
}

/// The pair's facts and the contention screen's inputs, per measured tick interval.
fn pair_facts(
	block: &Path,
	record: &Path,
	observations: &[Value],
	measured_start: f64,
	final_ns: f64,
	timestamps: Timestamps,
	shape: &Shape,
) -> Outcome<Value> {
	let measured: Vec<(f64, f64)> = observations
		.iter()
		.filter(|o| o["kind"] == "tick")
		.filter_map(|o| {
			Some((
				double(o, "index")?,
				double(o, "t_mono_ns")?,
				double(o, "t_wall_unix_ms")?,
			))
		})
		.filter(|(_, mono, _)| *mono >= measured_start && *mono <= final_ns)
		.map(|(index, _, wall)| (index, wall))
		.collect();
	let (Some(first), Some(last)) = (measured.first(), measured.last()) else {
		return Err("no measured tick carries a wall-clock time".to_owned());
	};
	let samples_path = record.join("pressure-samples.jsonl");
	let samples = if samples_path.metadata().is_ok_and(|meta| meta.len() > 0) {
		json_lines(&samples_path, 0).unwrap_or_default()
	} else {
		Vec::new()
	};
	let times: Vec<f64> = samples
		.iter()
		.map(|sample| sample_time(sample, timestamps))
		.collect::<Outcome<_>>()?;
	let cpus = read_optional(&record.join("preflight.json"))
		.and_then(|preflight| {
			let cpu = |key: &str| preflight["profile"][key].as_str().map(str::to_owned);
			Some(format!("{},{}", cpu("node_cpu")?, cpu("runner_cpus")?))
		})
		.map_or_else(|| Ok(Vec::new()), |text| cpu_list(&text))?;
	let at_wall = |wall_ms: f64| sample_at(&samples, &times, wall_ms, shape);

	let intervals: Vec<Value> = measured
		.windows(2)
		.map(|pair| {
			interval(
				pair[1].0,
				at_wall(pair[0].1),
				at_wall(pair[1].1),
				&cpus,
				shape,
			)
		})
		.collect();
	let usable_intervals = intervals.iter().filter(|interval| usable(interval)).count();
	let expected = ((final_ns - measured_start) / shape.tick_ns).floor();

	let node_cpu: Vec<String> = cpus
		.first()
		.map(|cpu| number(*cpu).to_string())
		.into_iter()
		.collect();
	let support: Vec<String> = cpus
		.iter()
		.skip(1)
		.map(|cpu| number(*cpu).to_string())
		.collect();
	let (from, to) = (first.1 * 1_000_000.0, last.1 * 1_000_000.0);
	let placements: Vec<&Value> = samples
		.iter()
		.zip(&times)
		.filter(|(sample, time)| !sample["placement"].is_null() && **time >= from && **time <= to)
		.flat_map(|(sample, _)| sample["placement"].as_array().into_iter().flatten())
		.collect();
	let placement_samples = samples
		.iter()
		.zip(&times)
		.filter(|(sample, time)| !sample["placement"].is_null() && **time >= from && **time <= to)
		.count();
	// The runner's own record names the arm's two groups. A record of the frozen kit has no
	// such file, and its groups are recognised by the arm unit's name.
	let groups = read_optional(&record.join("record.json")).map(|record| {
		let group = |role: &str| record["groups"][role].as_str().map(str::to_owned);
		(group("node"), group("support"))
	});
	let is_node = |process: &Value| {
		let cgroup = process["cgroup"].as_str();
		match &groups {
			Some((node, _)) => cgroup.is_some() && cgroup == node.as_deref(),
			None => cgroup.is_some_and(|c| c.ends_with("/node")),
		}
	};
	let in_arm = |cgroup: &str| match &groups {
		Some((node, support)) => {
			Some(cgroup) == node.as_deref() || Some(cgroup) == support.as_deref()
		}
		None => in_arm_unit(cgroup),
	};
	let threads = |process: &Value| process["threads"].as_array().cloned().unwrap_or_default();
	let mut bad_threads = Vec::new();
	let mut bad_cgroups = Vec::new();
	let mut threads_seen = 0usize;
	let mut node_threads_seen = 0usize;
	for process in placements.iter().copied() {
		let expected_mask = if is_node(process) {
			&node_cpu
		} else {
			&support
		};
		for thread in threads(process) {
			threads_seen += 1;
			node_threads_seen += usize::from(is_node(process));
			let mask = thread["cpus_allowed_list"].as_str().map(cpu_mask);
			if mask.as_ref() != Some(expected_mask) {
				bad_threads.push(json!({
					"pid": process["pid"],
					"comm": process["comm"],
					"tid": thread["tid"],
					"cpus_allowed_list": thread["cpus_allowed_list"],
				}));
			}
		}
		if !process["cgroup"].as_str().is_some_and(in_arm) {
			bad_cgroups.push(json!({
				"pid": process["pid"],
				"comm": process["comm"],
				"cgroup": process["cgroup"],
			}));
		}
	}

	let barrier_dir = read_optional(&block.join("expected-pair.json"))
		.and_then(|expected| expected["pair_barrier"].as_str().map(str::to_owned))
		.unwrap_or_default();
	let from_barrier = |name: &str| {
		if barrier_dir.is_empty() {
			return Value::Null;
		}
		read_optional(&Path::new(&barrier_dir).join(name)).unwrap_or(Value::Null)
	};
	let first_batch = lines(&block.join("driver-batches.jsonl"))
		.ok()
		.and_then(|mut lines| lines.next()?.ok())
		.and_then(|line| crate::exact::parse(&line).ok())
		.map_or(Value::Null, |batch| {
			json!({
				"index": batch["index"],
				"t_sched_ns": batch["t_sched_ns"],
				"t_admit_ns": batch["t_admit_ns"],
			})
		});
	let placement = read_optional(&record.join("pair-placement.json")).unwrap_or(Value::Null);
	let at_node_check = if placement.is_null() {
		Value::Null
	} else {
		json!({
			"processes": placement["processes"].as_array().map_or(0, Vec::len),
			"node_memory_max": placement["node_memory_max"],
			"node_memory_swap_max": placement["node_memory_swap_max"],
		})
	};
	let node_io = |sample: Option<&Value>| sample.and_then(|s| s["node_io"].as_object().cloned());
	let node_io_measured = match (
		node_io(at_wall(first.1).map(|s| s.0)),
		node_io(at_wall(last.1).map(|s| s.0)),
	) {
		(Some(start), Some(end)) => {
			let mut keys: Vec<&String> = start.keys().collect();
			keys.sort();
			let changes: Map<String, Value> = keys
				.into_iter()
				.map(|key| {
					let change = start[key]
						.as_f64()
						.zip(end.get(key).and_then(Value::as_f64));
					(key.clone(), optional(change.map(|(a, b)| b - a)))
				})
				.collect();
			Value::Object(changes)
		}
		_ => Value::Null,
	};
	Ok(json!({
		"barrier": read_optional(&block.join("pair-barrier.json")).unwrap_or(Value::Null),
		"first_batch": first_batch,
		"measured_start_ns": number(measured_start),
		"final_ns": number(final_ns),
		"arm_cpus": cpus.iter().map(|cpu| number(*cpu)).collect::<Vec<_>>(),
		"placement": placement,
		"admitted": from_barrier("admitted.json"),
		"release": from_barrier("release"),
		"placement_check": {
			"samples": placement_samples,
			"expected": number(expected),
			"threads_seen": threads_seen,
			"node_threads_seen": node_threads_seen,
			"bad_thread_masks": first_of_each(bad_threads, "tid"),
			"bad_cgroups": first_of_each(bad_cgroups, "pid"),
			"at_node_check": at_node_check,
		},
		"contention": {
			"intervals": intervals.len(),
			"expected_intervals": number(expected),
			"usable": usable_intervals,
			"with_data": usable_intervals,
			"samples": samples.len(),
			"per_interval": intervals,
		},
		"node_io_measured": node_io_measured,
	}))
}

/// The arm's summary from its sealed block directory and its record directory.
pub fn summarize(
	block: &Path,
	record: &Path,
	stand_in: bool,
	timestamps: Timestamps,
	shape: &Shape,
) -> Outcome<Value> {
	let read = |path: &Path| crate::json::read(path);
	let verdict = read(&block.join("verdict.json"))?;
	let manifest = read(&block.join("manifest.json"))?;
	let identities = read(&record.join("identities.json"))?;
	let observations = json_lines(&block.join("observations.jsonl"), 1)?;
	let mut ticks = Vec::new();
	for observation in observations.iter().filter(|o| o["kind"] == "tick") {
		ticks.extend(tick(observation, shape)?);
	}

	let measured_start = required(&verdict, "detail.measured_start_ns", "the verdict")?;
	let final_ns = required(&verdict, "detail.final_ns", "the verdict")?;
	let window = required(&manifest, "rss_window_secs", "the manifest")? * 1_000_000_000.0;
	let first = between(&ticks, measured_start, measured_start + window);
	let last = between(&ticks, final_ns - window, final_ns);
	let measured = between(&ticks, measured_start, final_ns);
	let first_median = required(&verdict, "detail.rss.first_median_kib", "the verdict")?;
	let last_median = required(&verdict, "detail.rss.last_median_kib", "the verdict")?;

	let rss_median = |ticks: &[&Tick]| median(ticks.iter().filter_map(|t| t.rss_kib).collect());
	let ends = |ticks: &[&Tick]| {
		let index = |tick: Option<&&Tick>| optional(tick.map(|tick| tick.index));
		json!([index(ticks.first()), index(ticks.last())])
	};
	let payload_median = |ticks: &[&Tick]| {
		let bytes: Vec<f64> = ticks.iter().filter_map(|t| t.storage_index_bytes).collect();
		if bytes.len() == ticks.len() {
			median(bytes.into_iter().map(|bytes| bytes / 1024.0).collect())
		} else {
			None
		}
	};
	let mut distinct_others: Vec<&Value> = measured.iter().map(|tick| &tick.others).collect();
	distinct_others.dedup();
	let others_constant = distinct_others.len() == 1
		|| (!measured.is_empty()
			&& measured
				.iter()
				.all(|tick| tick.others == measured[0].others));

	let rows = double(&verdict, "detail.workload.measured_acked_rows");
	let reads = match (measured.first(), measured.last()) {
		(Some(start), Some(end)) if start.hits.is_some() && end.hits.is_some() => {
			let change = |a: Option<f64>, b: Option<f64>, what: &str| {
				a.zip(b)
					.map(|(a, b)| b - a)
					.ok_or_else(|| format!("the {what} counter is missing"))
			};
			let hits = change(start.hits, end.hits, "read hits")?;
			let misses = change(start.misses, end.misses, "read misses")?;
			let evictions = change(start.evictions, end.evictions, "evictions")?;
			let rows = rows.ok_or("the verdict's measured rows are missing")?;
			json!({
				"hits": number(hits),
				"misses": number(misses),
				"evictions": number(evictions),
				"per_1000_rows": {
					"hits": number(hits * 1000.0 / rows),
					"misses": number(misses * 1000.0 / rows),
				},
			})
		}
		_ => json!({
			"unavailable": "the build does not record storage_index read hits and misses"
		}),
	};

	let mut latencies = Vec::new();
	for batch in json_lines(&block.join("driver-batches.jsonl"), 0)? {
		if batch["phase"] == "measured" && batch["ok"] == true {
			let ack = required(&batch, "t_ack_ns", "a measured batch")?;
			let admit = required(&batch, "t_admit_ns", "a measured batch")?;
			latencies.push((ack - admit) / 1e6);
		}
	}
	latencies.sort_by(f64::total_cmp);

	let non_advancing = ticks
		.windows(2)
		.filter(|pair| {
			pair[1].index >= shape.warmup_ticks + 1.0
				&& pair[1].gid == pair[0].gid
				&& pair[1].mono_ns.is_none_or(|t| t <= final_ns)
		})
		.count();

	// Tier cycles: from each tick at a multiple of ten (60 to 230) to the tick three later.
	let cycles: Vec<&Tick> = ticks.iter().filter(|tick| tick.cycle.is_some()).collect();
	let mut windows = Vec::new();
	for start in cycles.iter().filter(|tick| {
		tick.index.rem_euclid(shape.cycle_period_ticks) == 0.0
			&& tick.index >= shape.first_cycle_tick
			&& tick.index <= shape.last_cycle_tick
	}) {
		for end in cycles
			.iter()
			.filter(|tick| tick.index == start.index + shape.cycle_length_ticks)
		{
			let (start_rows, start_rewritten) = tier_counters_of(start)?;
			let (end_rows, end_rewritten) = tier_counters_of(end)?;
			windows.push((
				start.index,
				end_rows - start_rows,
				end_rewritten - start_rewritten,
			));
		}
	}
	let large = |starts: &[f64]| {
		windows
			.iter()
			.filter(|(start, rows, _)| {
				*rows >= shape.large_cycle_rows && (starts.is_empty() || starts.contains(start))
			})
			.count()
	};
	let total = |pick: fn(&(f64, f64, f64)) -> f64| {
		(!windows.is_empty()).then(|| windows.iter().map(pick).sum::<f64>())
	};
	let large_windows = large(&[]);
	let exposure_rule_met = windows.len() == shape.cycles
		&& (shape.large_cycles_min..=shape.large_cycles_max).contains(&large_windows);

	let final_file = json_lines(&record.join("cgroup-samples.jsonl"), 0)?
		.iter()
		.rfind(|sample| double(sample, "mono_ns").is_none_or(|t| t <= final_ns))
		.and_then(|sample| double(sample, "memory_stat.file"));
	let cgroup_number = |name: &str| -> Outcome<f64> {
		let path = record.join("final").join(name);
		trimmed(&path)
			.and_then(|text| text.parse().ok())
			.ok_or_else(|| format!("{} is not a number", path.display()))
	};
	let oom_kill = trimmed(&record.join("final/memory.events"))
		.and_then(|events| {
			events
				.lines()
				.find_map(|line| line.strip_prefix("oom_kill ")?.trim().parse().ok())
		})
		.ok_or("final/memory.events has no oom_kill count")?;
	// The runner's record carries the run label and the block device as fields. A record of
	// the frozen kit carries them in its directory's name and in a line of its run script.
	let runner_record = read_optional(&record.join("record.json"));
	let field_of = |name: &str| {
		runner_record
			.as_ref()
			.and_then(|record| record[name].as_str().map(str::to_owned))
	};
	let run_label = field_of("run_label").unwrap_or_else(|| {
		record
			.parent()
			.and_then(Path::file_name)
			.and_then(|name| name.to_str())
			.map(|name| name.strip_prefix("cap-").unwrap_or(name).to_owned())
			.unwrap_or_default()
	});
	let block_device = match &runner_record {
		Some(_) => field_of("block_device").filter(|device| !device.is_empty()),
		None => trimmed(&record.join("run-point-snm.sh")).and_then(|script| {
			script
				.lines()
				.find_map(|line| line.strip_prefix("readonly PAIR_BLOCK_DEVICE="))
				.filter(|device| !device.is_empty())
				.map(str::to_owned)
		}),
	};
	let process = read_optional(&block.join("process.json")).map_or(Value::Null, |process| {
		json!({
			"drive_exit_code": process["drive_exit_code"],
			"node_exit_code": process["node_exit_code"],
			"node_stop": process["node_stop"],
		})
	});
	let all_payload = |tick: &&&Tick| {
		tick.states.len() == 4 && tick.states.iter().all(|state| state == "payload")
	};
	let pair = pair_facts(
		block,
		record,
		&observations,
		measured_start,
		final_ns,
		timestamps,
		shape,
	)?;

	Ok(json!({
		"block": block.display().to_string(),
		"block_seal_sha256": seal_sha256(block),
		"block_seal_verifies": seal_verifies(block),
		"record_seal_sha256": seal_sha256(record),
		"record_seal_verifies": seal_verifies(record),
		"stand_in": stand_in,
		"label": manifest["label"],
		"node_binary_sha256": identities["node_binary_sha256"],
		"verdict": verdict["verdict"],
		"invalid_reasons": verdict["invalid_reasons"],
		"failed_predicates": verdict["failed_predicates"],
		"rss": {
			"first_median_kib": number(first_median),
			"last_median_kib": number(last_median),
			"ratio": field(&verdict, "detail.rss.ratio"),
			"first_n": field(&verdict, "detail.rss.first_samples"),
			"last_n": field(&verdict, "detail.rss.last_samples"),
			"recomputed_first": optional(rss_median(&first)),
			"recomputed_last": optional(rss_median(&last)),
		},
		"m_kib": number(last_median - 1.1 * first_median),
		"windows": {"first_ticks": ends(&first), "last_ticks": ends(&last)},
		"payload": {
			"si_first_median_kib": optional(payload_median(&first)),
			"si_last_median_kib": optional(payload_median(&last)),
			"others_constant": others_constant,
			"others": measured.first().map_or(Value::Null, |tick| tick.others.clone()),
		},
		"reads": reads,
		"work": {
			"measured_acked_rows": field(&verdict, "detail.workload.measured_acked_rows"),
			"rate": field(&verdict, "detail.workload.measured_rate_rows_per_sec"),
			"min_window": field(&verdict, "detail.workload.min_window_rate_rows_per_sec"),
			"errors": field(&verdict, "detail.workload.errors"),
			"incomplete": field(&verdict, "detail.workload.incomplete"),
		},
		"latency_ms": {
			"n": latencies.len(),
			"median": optional(quantile(&latencies, 0.5)),
			"p95": optional(quantile(&latencies, 0.95)),
			"p99": optional(quantile(&latencies, 0.99)),
			"max": optional(latencies.last().copied()),
		},
		"generation": {
			"gid_last_measured": measured.last().map_or(Value::Null, |tick| tick.gid.clone()),
			"non_advancing": non_advancing,
		},
		"tier": {
			"windows": windows.len(),
			"large": large_windows,
			"large_first": large(&shape.edge_cycle_starts(true)),
			"large_last": large(&shape.edge_cycle_starts(false)),
			"rows_pruned": optional(total(|window| window.1)),
			"rewritten": optional(total(|window| window.2)),
			"exposure_rule_met": exposure_rule_met,
		},
		"cgroup": {
			"memory_peak": number(cgroup_number("memory.peak")?),
			"memory_max": number(cgroup_number("memory.max")?),
			"swap_max": trimmed(&record.join("final/memory.swap.max")).unwrap_or_default(),
			"oom_kill": number(oom_kill),
			"file_at_final_capture": optional(final_file),
		},
		"selection": {"open_lines": open_lines(block)},
		"evidence": {
			"treatment_and_roles_verified": read_optional(&record.join("treatment-decision.json"))
				.map_or(Value::Null, |decision| {
					let verified = decision["treatment_and_roles_verified"].clone();
					if verified == false { Value::Null } else { verified }
				}),
			"invalid_txt": trimmed(&record.join("invalid.txt")).unwrap_or_else(|| "MISSING".into()),
			"sampler_exit": trimmed(&record.join("sampler.exit")).unwrap_or_else(|| "missing".into()),
			"pressure_sampler_exit": trimmed(&record.join("pressure-sampler.exit"))
				.unwrap_or_else(|| "missing".into()),
			"run_label": run_label,
			"pair_arm": field(&identities, "pair.arm"),
			"other_arm_node": field(&identities, "pair.other_arm_node_binary_sha256"),
			"e4": {
				"min_samples": manifest["rss_window_min_samples"],
				"first_n": field(&verdict, "detail.rss.first_samples"),
				"last_n": field(&verdict, "detail.rss.last_samples"),
				"window_ticks": first.len() + last.len(),
				"window_ticks_four_payloads":
					first.iter().chain(&last).filter(all_payload).count(),
				"measured_ticks": measured.len(),
				"measured_ticks_live": measured
					.iter()
					.filter(|tick| tick.live.as_f64().is_some_and(|live| live > 0.0))
					.count(),
			},
		},
		"dc314": tier_counters(&observations),
		"process": process,
		"block_device": block_device,
		"manifest_sha256": identities["manifest_sha256"].as_str().filter(|sha| !sha.is_empty()),
		"storage_index_cache_budget": field(&identities, "pair.storage_index_cache_budget"),
		"pair": pair,
	}))
}

/// Two JSON numbers are the same number. Whole numbers compare exactly, so two adjacent
/// 19-digit integers differ even though they round to one double. A whole number equals a
/// decimal only when the decimal is exactly that whole number (`154490` and `154490.0`).
fn same_number(a: &serde_json::Number, b: &serde_json::Number) -> bool {
	let whole = |n: &serde_json::Number| {
		n.as_u64()
			.map(i128::from)
			.or_else(|| n.as_i64().map(i128::from))
	};
	let exactly = |whole: i128, decimal: f64| {
		decimal.is_finite()
			&& decimal.fract() == 0.0
			&& decimal.abs() < 1.7e38
			&& decimal as i128 == whole
	};
	match (whole(a), whole(b), a.as_f64(), b.as_f64()) {
		(Some(a), Some(b), ..) => a == b,
		(Some(a), None, _, Some(b)) => exactly(a, b),
		(None, Some(b), Some(a), _) => exactly(b, a),
		(None, None, a, b) => a == b,
		_ => false,
	}
}

/// Where two summaries differ as JSON values. Key order and the spelling of a number
/// (`154490` or `154490.0`) are not differences; any other difference in a number is.
pub fn differences(ours: &Value, theirs: &Value, path: &str, out: &mut Vec<String>) {
	match (ours, theirs) {
		(Value::Object(a), Value::Object(b)) => {
			let mut keys: Vec<&String> = a.keys().chain(b.keys()).collect();
			keys.sort();
			keys.dedup();
			for key in keys {
				let child = if path.is_empty() {
					key.clone()
				} else {
					format!("{path}.{key}")
				};
				match (a.get(key), b.get(key)) {
					(Some(a), Some(b)) => differences(a, b, &child, out),
					(Some(_), None) => out.push(format!("{child}: only in ours")),
					_ => out.push(format!("{child}: only in theirs")),
				}
			}
		}
		(Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
			for (index, (a, b)) in a.iter().zip(b).enumerate() {
				differences(a, b, &format!("{path}.{index}"), out);
			}
		}
		(Value::Number(a), Value::Number(b)) if same_number(a, b) => {}
		(a, b) if a == b => {}
		(a, b) => {
			let short = |value: &Value| value.to_string().chars().take(80).collect::<String>();
			out.push(format!("{path}: {} against {}", short(a), short(b)));
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn the_median_and_the_quantile_follow_the_readers_ranks() {
		assert_eq!(median(vec![3.0, 1.0, 2.0]), Some(2.0));
		assert_eq!(median(vec![4.0, 1.0, 2.0, 3.0]), Some(2.5));
		assert_eq!(median(Vec::new()), None);
		let sorted = [10.0, 20.0, 30.0, 40.0];
		assert_eq!(quantile(&sorted, 0.5), Some(20.0));
		assert_eq!(quantile(&sorted, 0.95), Some(40.0));
		assert_eq!(quantile(&[], 0.5), None);
	}

	#[test]
	fn a_counter_is_read_after_its_first_occurrence_anywhere_in_the_scrape() {
		let scrape = "# HELP x\nwendelon_storage_table_retention_l2_rows_pruned_total{kind=\"data\"} \
		              67652\nother 1\n";
		assert_eq!(counter_after(scrape, ROWS_PRUNED), Some(67652.0));
		assert_eq!(counter_after(scrape, STEPS_REWRITTEN), None);
	}

	#[test]
	fn an_open_line_gives_its_branch_and_budget_through_terminal_colours() {
		let line = "\u{1b}[2m2026\u{1b}[0m \u{1b}[32m INFO\u{1b}[0m storage index database opened \
		            \u{1b}[3mbranch\u{1b}[0m\u{1b}[2m=\u{1b}[0m\"fresh\" \
		            \u{1b}[3mcache_budget_bytes\u{1b}[0m\u{1b}[2m=\u{1b}[0mSome(25165824)";
		let plain = strip_colour(line);
		assert!(
			plain.contains("branch=\"fresh\" cache_budget_bytes=Some(25165824)"),
			"{plain}"
		);
		assert_eq!(
			open_line(&plain),
			Some((Some("fresh".to_owned()), Some("Some(25165824)".to_owned())))
		);
		assert_eq!(open_line("opened branch=fresh no budget"), None);
	}

	#[test]
	fn cpu_lists_and_masks_expand_their_ranges() {
		assert_eq!(cpu_list("16,17-19").unwrap(), [16.0, 17.0, 18.0, 19.0]);
		assert_eq!(cpu_list("").unwrap(), Vec::<f64>::new());
		assert_eq!(cpu_mask("17-19"), ["17", "18", "19"]);
		assert_eq!(cpu_mask("16"), ["16"]);
	}

	#[test]
	fn only_the_arm_units_main_and_node_children_are_in_the_arm() {
		assert!(in_arm_unit(
			"/user.slice/x/cap-20261201snw-bigfoot-pd-p1.service/node"
		));
		assert!(in_arm_unit("/a/cap-l-p1.service/main"));
		assert!(!in_arm_unit("/a/cap-l-p1.service/other"));
		assert!(!in_arm_unit("/a/cap--p1.service/node"));
		assert!(!in_arm_unit("/a/session-66479.scope"));
	}

	#[test]
	fn a_sample_is_the_last_one_at_or_before_the_time_within_two_seconds() {
		let samples = [json!({"n": 0}), json!({"n": 1}), json!({"n": 2})];
		let times = [1_000_000_000.0, 2_000_000_000.0, 9_000_000_000.0];
		assert_eq!(
			sample_at(&samples, &times, 2500.0, &Shape::default()).map(|s| s.0),
			Some(&samples[1])
		);
		assert_eq!(
			sample_at(&samples, &times, 2000.0, &Shape::default()).map(|s| s.0),
			Some(&samples[1])
		);
		assert_eq!(
			sample_at(&samples, &times, 4500.0, &Shape::default()).map(|s| s.0),
			None
		);
		assert_eq!(
			sample_at(&samples, &times, 500.0, &Shape::default()).map(|s| s.0),
			None
		);
	}

	#[test]
	fn summaries_differ_by_value_not_by_the_spelling_of_a_number() {
		let mut out = Vec::new();
		differences(
			&json!({"a": 154490, "b": [1, 2]}),
			&json!({"b": [1, 2.5], "a": 154490.0}),
			"",
			&mut out,
		);
		assert_eq!(out, ["b.1: 2 against 2.5"]);
	}

	#[test]
	fn adjacent_nineteen_digit_integers_differ_though_they_round_to_one_double() {
		let (a, b) = (1_796_114_695_125_971_099u64, 1_796_114_695_125_971_100u64);
		assert_eq!(a as f64, b as f64);
		let mut out = Vec::new();
		differences(&json!({"t": a}), &json!({"t": b}), "", &mut out);
		assert_eq!(out, ["t: 1796114695125971099 against 1796114695125971100"]);

		// A whole number and a decimal are the same only when the decimal is that number.
		let mut out = Vec::new();
		differences(
			&json!([b, 3, -7]),
			&json!([b as f64, 3.0, -7.0]),
			"",
			&mut out,
		);
		assert_eq!(
			out,
			[".0: 1796114695125971100 against 1.7961146951259712e+18"]
		);
	}
}
