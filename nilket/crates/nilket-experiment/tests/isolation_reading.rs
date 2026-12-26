//! The isolation reading over synthetic host samples: a clear window, and one variant for
//! each thing that makes it UNVERIFIED.
//!
//! When the serial pair's frozen reader is at hand (`NILKET_EXPERIMENT_FROZEN_DECIDE` names the
//! frozen decide tool; the reader sits beside it), every variant also goes through it, and the
//! two readings must be equal as JSON values.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use nilket_experiment::digest::Sha256Hex;
use nilket_experiment::exact;
use nilket_experiment::interference::{Inputs, read};
use nilket_experiment::profile::{EvaluationProfile, Shape, Timestamps};
use nilket_experiment::summarize::differences;
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

const FROZEN_READER_SHA256: &str =
	"e56fb8f9fd268b62829b263e7aad88e0e24a01783f9ff763007c985ae4598f54";
const LABEL: &str = "20990101syn-host-pd";
const WALL_0_MS: u64 = 1_796_000_600_000;
const INTERVALS: u64 = 20;
const CLEAR: &str = "screen clear within observed scope";

fn profile() -> EvaluationProfile {
	let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
		.join("profiles/serial-cache-pair.evaluation.json");
	EvaluationProfile::load(&path).unwrap()
}

/// What a variant changes about an otherwise clear window.
#[derive(Clone, Copy, Default)]
struct Variant {
	/// A read-only viewer of this user appears mid-window, already having done I/O.
	viewer_appears: bool,
	/// One of this user's processes outside the arm keeps writing.
	own_process_writes: bool,
	/// A build tool of this user is present, doing no I/O.
	build_tool_present: bool,
	/// A system service does a fifth of the device's bytes.
	foreign_bytes: bool,
	foreign_discards: bool,
	other_user_dirty: bool,
	new_top_level_group: bool,
	new_user_slice: bool,
	no_journal: bool,
	journal: Option<&'static str>,
	new_snap_change: bool,
	snap_end_failed: bool,
	no_end_record: bool,
	no_sources: bool,
	journal_query_failed: bool,
	another_disk: bool,
	/// The sampler has no lines for half of the window.
	half_the_samples: bool,
	root_counter_reset: bool,
	group_unreadable_once: bool,
}

struct Window {
	samples: Vec<Value>,
	ticks: Value,
	journal: Option<Vec<Value>>,
	snap_start: String,
	snap_end: String,
	sources: Option<Value>,
}

fn io_line(bytes: u64, discards: u64) -> Value {
	json!({"252:1": [bytes, bytes / 2, 10, 20, 0, 0], "259:0": [bytes, bytes / 2, 10, 20, discards, 1]})
}

fn window(variant: &Variant) -> Window {
	let mut samples = vec![json!({
		"header": true, "t": (WALL_0_MS - 10_000) * 1_000_000, "work_root_dev": "252:1",
		"work_dev": "252:1", "dm_name": "ubuntu--vg-ubuntu--lv", "dm_parent": "dm-0",
		"dm_parent_dev": "252:0", "disk": if variant.another_disk { "sda" } else { "nvme0n1" },
		"disk_dev": "259:0", "sampler_pid": 99, "sampler_cpus": "20-23", "session": 1, "uid": 1003,
		"arm_unit": format!("cap-{LABEL}-p1.service"), "max_secs": 6000,
	})];
	let seconds = INTERVALS * 10 + 10;
	for k in 0..seconds {
		let in_second_half = k > seconds / 2;
		if variant.half_the_samples && in_second_half {
			continue;
		}
		// Nineteen-digit times with varied low digits.
		let nanos = (WALL_0_MS - 5_000 + k * 1000) * 1_000_000 + (k * 7919 % 1000) * 373;
		let mut root = 1_000_000_000 + k * 1_000_000;
		if variant.root_counter_reset && k >= 100 {
			root -= 500_000_000;
		}
		let foreign_rate = if variant.foreign_bytes { 200_000 } else { 100 };
		let discards = if variant.foreign_discards {
			k * 4096
		} else {
			0
		};
		let mut io = json!({
			"(root)": io_line(root, 0),
			"init.scope": io_line(5_000, 0),
			"system.slice": io_line(50_000 + k * foreign_rate, discards),
			"user.slice": io_line(900_000_000 + k * 990_000, 0),
		});
		let mut tops = vec!["init.scope", "system.slice", "user.slice"];
		if variant.new_top_level_group && in_second_half {
			io["snap-thing.mount"] = io_line(100, 0);
			tops.push("snap-thing.mount");
		}
		// Sample 74 is the one the tick at 70 s reads (the last one at or before it).
		let unreadable = variant.group_unreadable_once && k == 74;
		let mut other_users = json!({
			"user-60578.slice": {"cpu": 5_000_000 + k, "wb": 0, "iop": [81_100_422, 81_090_213],
				"dirty": if variant.other_user_dirty && k == 60 { 4096 } else { 0 }},
		});
		if variant.new_user_slice && in_second_half {
			other_users["user-1001.slice"] = json!({"cpu": 1, "dirty": 0, "wb": 0, "iop": [0, 0]});
		}
		let mut sample = json!({
			"t": nanos, "k": k, "io": io, "ou": other_users,
			"miss": if unreadable { json!(["system.slice"]) } else { json!([]) },
		});
		if k % 10 == 0 {
			let mut own = vec![
				json!({"pid": 300, "comm": "systemd", "cg": "/user.slice/x/init.scope", "sid": 300, "io": "unreadable"}),
				json!({"pid": 310, "comm": "tmux: server", "cg": "/user.slice/x/tmux.scope", "sid": 310, "rb": 4096, "wb": 8192}),
			];
			if variant.viewer_appears && k >= 150 {
				own.push(json!({"pid": 777, "comm": "viewer", "cg": "/user.slice/x/session-9.scope", "sid": 777, "rb": 585_728, "wb": 0}));
			}
			if variant.own_process_writes {
				own.push(json!({"pid": 555, "comm": "rsync", "cg": "/user.slice/x/session-3.scope", "sid": 555, "rb": 0, "wb": k * 100}));
			}
			if variant.build_tool_present {
				own.push(json!({"pid": 888, "comm": "cargo", "cg": "/user.slice/x/session-4.scope", "sid": 888, "rb": 0, "wb": 0}));
			}
			sample["tops"] = json!(tops);
			sample["kids"] = json!({
				"cron.service": {"252:1": [1000, 0, 1, 0, 0, 0]},
				"journald.service": {"252:1": [50_000 + k * foreign_rate, 10, 1, 1, 0, 0]},
			});
			sample["kmiss"] = json!([]);
			sample["own"] = json!(own);
		}
		samples.push(sample);
	}
	if !variant.no_end_record {
		samples.push(json!({
			"end": true, "t": (WALL_0_MS + seconds * 1000) * 1_000_000, "samples": seconds,
			"self": {"utime_ticks": 1868, "stime_ticks": 1390, "cutime_ticks": 0, "cstime_ticks": 1,
				"clk_tck": 100, "read_bytes": 0, "write_bytes": 6_647_808},
			"stopped_by": "stop-file",
		}));
	}
	let walls: Vec<u64> = (0..=INTERVALS).map(|i| WALL_0_MS + i * 10_000).collect();
	let ticks = json!({"ms": 3_377_000_000_000_000u64, "me": 3_377_000_000_000_000u64 + INTERVALS * 10_000_000_000 + 4321, "w": walls});
	let at = |second: u64| (WALL_0_MS + second * 1000) * 1000;
	let mut journal = vec![
		json!({"t": at(30), "scope": "system", "id": "systemd", "unit": "sysstat-collect.service",
			"msg": "Starting sysstat-collect.service - system activity accounting tool..."}),
		json!({"t": at(31), "scope": "user", "id": "systemd", "unit": format!("cap-{LABEL}-p1.service"),
			"msg": "Started the arm's unit"}),
		json!({"t": at(40), "scope": "system", "id": "CRON", "unit": "cron.service",
			"msg": "(root) CMD (command not recorded)"}),
	];
	match variant.journal {
		Some("heavy unit") => {
			journal.push(json!({"t": at(50), "scope": "system", "id": "systemd",
			"unit": "fstrim.service", "msg": "Starting fstrim.service - Discard unused blocks..."}))
		}
		Some("heavy message") => journal
			.push(json!({"t": at(50), "scope": "system", "id": "systemd",
			"unit": "other.service", "msg": "Started logrotate.service - Rotate log files."})),
		Some("anacron") => journal.push(json!({"t": at(50), "scope": "system", "id": "anacron",
			"msg": "Job `cron.daily' started"})),
		Some("user unit") => journal.push(json!({"t": at(50), "scope": "user", "id": "systemd",
			"unit": "backup.service", "msg": "Started backup.service - Nightly backup."})),
		Some("outside the window") => journal.push(json!({"t": at(100_000), "scope": "system",
			"id": "systemd", "unit": "fstrim.service", "msg": "Starting fstrim.service"})),
		Some(other) => panic!("unknown journal variant {other}"),
		None => {}
	}
	let snaps = "ID   Status  Spawn               Ready               Summary\n\
	             487  Done    today at 02:34 CST  today at 02:34 CST  Hold auto-refreshes\n\
	             488  Done    today at 02:36 CST  today at 02:36 CST  Remove the hold\n";
	let mut snap_end = snaps.to_owned();
	if variant.new_snap_change {
		writeln!(
			snap_end,
			"490  Doing   today at 03:00 CST  -                   Refresh snap \"core\""
		)
		.unwrap();
	}
	let sources = (!variant.no_sources).then(|| {
		json!({
			"kind": "interference-sources",
			"journal": {
				"system": {"query_rc": i32::from(variant.journal_query_failed), "filter_rc": 0},
				"user": {"query_rc": 0, "filter_rc": 0},
				"assembled_rc": 0,
			},
			"snap": {"start_rc": 0, "end_rc": i32::from(variant.snap_end_failed), "query": "snap changes"},
		})
	});
	Window {
		samples,
		ticks,
		journal: (!variant.no_journal).then_some(journal),
		snap_start: snaps.to_owned(),
		snap_end,
		sources,
	}
}

fn reading(window: &Window, timestamps: Timestamps) -> Value {
	read(
		&profile().interference,
		&Inputs {
			samples: &window.samples,
			ticks: &window.ticks,
			label: LABEL,
			journal: window.journal.as_deref(),
			snap_start: Some(&window.snap_start),
			snap_end: Some(&window.snap_end),
			sources: window.sources.as_ref(),
			reader_sha256: FROZEN_READER_SHA256,
			timestamps,
			shape: &Shape::default(),
		},
	)
}

fn reasons(variant: Variant) -> Vec<String> {
	let reading = reading(&window(&variant), Timestamps::Exact);
	let reasons: Vec<String> = reading["reasons"]
		.as_array()
		.unwrap()
		.iter()
		.map(|r| r.as_str().unwrap().to_owned())
		.collect();
	assert_eq!(reading["result"] == CLEAR, reasons.is_empty(), "{reading}");
	reasons
}

fn with(change: fn(&mut Variant)) -> Variant {
	let mut variant = Variant::default();
	change(&mut variant);
	variant
}

#[test]
fn a_quiet_window_is_clear_within_observed_scope_and_says_what_it_cannot_see() {
	let reading = reading(&window(&Variant::default()), Timestamps::Exact);
	assert_eq!(reading["result"], CLEAR, "{reading}");
	assert_eq!(reading["reasons"], json!([]));
	assert_eq!(reading["adequate"], true);
	assert_eq!(reading["label"], LABEL);
	assert_eq!(reading["intervals"]["expected"], 20);
	assert_eq!(reading["intervals"]["usable"], 20);
	assert_eq!(reading["intervals"]["flagged"], 0);
	assert_eq!(reading["intervals"]["classes"], json!({"ratio": 20}));
	assert_eq!(reading["window"]["basis"], "window endpoints");
	// 200 s of 1.5 MB/s on the root and 150 B/s on the one foreign group that moves.
	assert_eq!(reading["window"]["R"], 300_000_000);
	assert_eq!(reading["window"]["F"], 30_000);
	assert_eq!(
		reading["layer"]["numerator_groups"],
		json!(["init.scope", "system.slice"])
	);
	assert_eq!(reading["own_processes"]["outside_arm_and_kit"], 2);
	assert_eq!(reading["own_processes"]["with_io_or_build"], json!([]));
	assert_eq!(reading["own_processes"]["unreadable"], json!(["systemd"]));
	assert_eq!(reading["journal"]["entries_in_window"], 3);
	assert_eq!(
		reading["snap"],
		json!({"start": ["487", "488"], "end": ["487", "488"]})
	);
	assert_eq!(reading["sampler"]["cpu_secs"], 32.59);
	assert_eq!(reading["blind_spots"].as_array().unwrap().len(), 6);
}

#[test]
fn a_viewer_that_appears_mid_window_makes_the_reading_unverified() {
	// The sealed stop's case: read-only, no bytes in the window, but bytes before it was seen.
	assert_eq!(
		reasons(with(|v| v.viewer_appears = true)),
		[
			"own process(es) outside the arm and the kit with I/O or a build/measurement process: \
		  viewer[777] +0 B (585728 B at first sight)"
		]
	);
	assert_eq!(
		reasons(with(|v| v.own_process_writes = true)),
		[
			"own process(es) outside the arm and the kit with I/O or a build/measurement process: \
		  rsync[555] +19000 B (1000 B at first sight)"
		]
	);
	assert_eq!(
		reasons(with(|v| v.build_tool_present = true)),
		[
			"own process(es) outside the arm and the kit with I/O or a build/measurement process: \
		  cargo[888] +0 B (0 B at first sight)"
		]
	);
}

#[test]
fn foreign_bytes_discards_and_other_users_each_have_their_reason() {
	assert_eq!(
		reasons(with(|v| v.foreign_bytes = true)),
		[
			"foreign bytes > 10 % of root bytes in 20 of 20 usable intervals (> 10 %)",
			"foreign bytes 60000000 of root 300000000 over the window (0.2; > 1 %)",
		]
	);
	assert_eq!(
		reasons(with(|v| v.foreign_discards = true)),
		["foreign discard/maintenance bytes 819200 in the window"]
	);
	assert_eq!(
		reasons(with(|v| v.other_user_dirty = true)),
		[
			"other-uid activity indicated (bytes unobservable): user-60578.slice dirty 4096 writeback 0 io some +0"
		]
	);
}

#[test]
fn a_changed_set_of_groups_or_users_is_a_reason() {
	let tops = reasons(with(|v| v.new_top_level_group = true));
	assert!(
		tops.contains(&"the top-level group set changed in the window".to_owned()),
		"{tops:?}"
	);
	// A group that is not in every sample cannot be summed, so its intervals are not usable.
	assert!(
		tops.iter().any(|reason| reason.starts_with("coverage ")),
		"{tops:?}"
	);
	assert_eq!(
		reasons(with(|v| v.new_user_slice = true)),
		["another user's slice appeared or vanished in the window"]
	);
}

#[test]
fn the_journal_names_known_foreign_work_inside_the_window_only() {
	let journal = |kind: &'static str| {
		reasons(Variant {
			journal: Some(kind),
			..Variant::default()
		})
	};
	assert_eq!(
		journal("heavy unit"),
		[
			"known foreign work in the journal: fstrim.service: Starting fstrim.service - Discard unused blocks..."
		]
	);
	assert_eq!(
		journal("heavy message"),
		[
			"known foreign work in the journal: other.service: Started logrotate.service - Rotate log files."
		]
	);
	assert_eq!(
		journal("anacron"),
		["known foreign work in the journal: anacron: Job `cron.daily' started"]
	);
	assert_eq!(
		journal("user unit"),
		[
			"known foreign work in the journal: backup.service: Started backup.service - Nightly backup."
		]
	);
	assert_eq!(journal("outside the window"), Vec::<String>::new());
	assert_eq!(
		reasons(with(|v| v.no_journal = true)),
		["no journal extract"]
	);
}

#[test]
fn a_source_that_was_not_read_is_a_reason_never_an_empty_answer() {
	assert_eq!(
		reasons(with(|v| v.new_snap_change = true)),
		["new snap change(s) during the arm: [\"490\"]"]
	);
	assert_eq!(
		reasons(with(|v| v.snap_end_failed = true)),
		[
			"snap state unread at an end",
			"source unavailable: the snap change list at the end (snap changes) did not succeed (exit status 1)",
		]
	);
	assert_eq!(
		reasons(with(|v| v.journal_query_failed = true)),
		[
			"source unavailable: the system journal query (journalctl) did not succeed (exit status 1)"
		]
	);
	assert_eq!(
		reasons(with(|v| v.no_sources = true)),
		[
			"snap state unread at an end",
			"source unavailable: no source status record (the exit status of the journal and snap queries unknown)",
		]
	);
	assert_eq!(
		reasons(with(|v| v.no_end_record = true)),
		["no sampler end record (its cost unknown)"]
	);
}

#[test]
fn the_device_mapping_coverage_and_counter_resets_are_checked() {
	let another_disk = with(|v| v.another_disk = true);
	assert_eq!(
		reasons(another_disk),
		["device mapping not as pinned (work root 252:1, dm ubuntu--vg-ubuntu--lv, disk sda)"]
	);
	assert_eq!(
		reading(&window(&another_disk), Timestamps::Exact)["adequate"],
		false
	);

	let half = reasons(with(|v| v.half_the_samples = true));
	assert!(half[0].starts_with("coverage 1"), "{half:?}");
	assert!(
		half[0].ends_with("of 20 expected intervals usable (< 90 %)"),
		"{half:?}"
	);

	let reset = reading(
		&window(&with(|v| v.root_counter_reset = true)),
		Timestamps::Exact,
	);
	assert_eq!(
		reset["intervals"]["classes"]["reset"], 1,
		"{}",
		reset["intervals"]["classes"]
	);
	assert_eq!(reset["window"]["basis"], "sum of usable intervals");

	// One unreadable sample costs the intervals that touch it; the rest still cover the window.
	let once = reading(
		&window(&with(|v| v.group_unreadable_once = true)),
		Timestamps::Exact,
	);
	assert_eq!(once["result"], CLEAR, "{once}");
	assert_eq!(
		once["intervals"]["classes"],
		json!({"missing": 2, "ratio": 18})
	);
	assert_eq!(once["intervals"]["usable"], 18);
	assert_eq!(once["adequate"], true);
}

fn frozen_reading(reader: &Path, dir: &Path, window: &Window) -> Value {
	let write = |name: &str, text: String| {
		let path = dir.join(name);
		std::fs::write(&path, text).unwrap();
		path
	};
	let lines = |values: &[Value]| {
		values.iter().fold(String::new(), |mut text, value| {
			writeln!(text, "{value}").unwrap();
			text
		})
	};
	let samples = write("host.jsonl", lines(&window.samples));
	let ticks = write("ticks.json", window.ticks.to_string());
	let journal = match &window.journal {
		Some(journal) => write("journal.jsonl", lines(journal)),
		None => dir.join("no-journal.jsonl"),
	};
	let _ = std::fs::remove_file(dir.join("no-journal.jsonl"));
	let snap_start = write("snap-start.txt", window.snap_start.clone());
	let snap_end = write("snap-end.txt", window.snap_end.clone());
	let sources = match &window.sources {
		Some(sources) => write("sources.json", sources.to_string()),
		None => {
			let _ = std::fs::remove_file(dir.join("sources.json"));
			dir.join("sources.json")
		}
	};
	let output = Command::new("bash")
		.arg(reader)
		.arg("read")
		.args([&samples, &ticks])
		.arg(LABEL)
		.args([&journal, &snap_start, &snap_end, &sources])
		.output()
		.unwrap();
	exact::parse(&String::from_utf8(output.stdout).unwrap()).unwrap_or_else(|error| {
		panic!(
			"the frozen reader: {error}: {}",
			String::from_utf8_lossy(&output.stderr)
		)
	})
}

#[test]
fn the_frozen_reader_gives_the_same_reading_for_every_variant_when_present() {
	let Ok(decide) = std::env::var("NILKET_EXPERIMENT_FROZEN_DECIDE") else {
		eprintln!(
			"NILKET_EXPERIMENT_FROZEN_DECIDE is not set; the frozen reader was not consulted"
		);
		return;
	};
	let reader = Path::new(&decide).with_file_name("interference-read.sh");
	assert_eq!(
		Sha256Hex::of_file(&reader).unwrap().as_str(),
		FROZEN_READER_SHA256
	);
	let journal = |kind: &'static str| Variant {
		journal: Some(kind),
		..Variant::default()
	};
	let variants: Vec<(&str, Variant)> = vec![
		("clear", Variant::default()),
		("viewer appears", with(|v| v.viewer_appears = true)),
		("own process writes", with(|v| v.own_process_writes = true)),
		("build tool present", with(|v| v.build_tool_present = true)),
		("foreign bytes", with(|v| v.foreign_bytes = true)),
		("foreign discards", with(|v| v.foreign_discards = true)),
		("other user dirty", with(|v| v.other_user_dirty = true)),
		(
			"new top-level group",
			with(|v| v.new_top_level_group = true),
		),
		("new user slice", with(|v| v.new_user_slice = true)),
		("no journal", with(|v| v.no_journal = true)),
		("journal heavy unit", journal("heavy unit")),
		("journal heavy message", journal("heavy message")),
		("journal anacron", journal("anacron")),
		("journal user unit", journal("user unit")),
		("journal outside the window", journal("outside the window")),
		("new snap change", with(|v| v.new_snap_change = true)),
		("snap end failed", with(|v| v.snap_end_failed = true)),
		("no end record", with(|v| v.no_end_record = true)),
		("no sources", with(|v| v.no_sources = true)),
		(
			"journal query failed",
			with(|v| v.journal_query_failed = true),
		),
		("another disk", with(|v| v.another_disk = true)),
		("half the samples", with(|v| v.half_the_samples = true)),
		("root counter reset", with(|v| v.root_counter_reset = true)),
		(
			"group unreadable once",
			with(|v| v.group_unreadable_once = true),
		),
	];
	let dir = TestDir::new("frozen-reader");
	let mut disagreements = Vec::new();
	let count = variants.len();
	for (name, variant) in variants {
		let window = window(&variant);
		let ours = reading(&window, Timestamps::AsFrozenReader);
		let theirs = frozen_reading(&reader, dir.path(), &window);
		let mut differing = Vec::new();
		differences(&ours, &theirs, "", &mut differing);
		if !differing.is_empty() {
			differing.truncate(5);
			disagreements.push(format!("{name}: {differing:#?}"));
		}
	}
	assert!(disagreements.is_empty(), "{}", disagreements.join("\n"));
	eprintln!("the frozen reader gives the same reading for all {count} variants");
}

fn fast_reading(variant: Variant) -> Value {
	let window = window(&variant);
	nilket_experiment::interference::read_under(
		&profile().interference,
		&Inputs {
			samples: &window.samples,
			ticks: &window.ticks,
			label: LABEL,
			journal: window.journal.as_deref(),
			snap_start: Some(&window.snap_start),
			snap_end: Some(&window.snap_end),
			sources: window.sources.as_ref(),
			reader_sha256: FROZEN_READER_SHA256,
			timestamps: Timestamps::Exact,
			shape: &Shape::default(),
		},
		nilket_experiment::profile::IsolationPolicy::FastDiagnostic,
	)
}

#[test]
fn fast_diagnostics_record_background_activity_and_judge_measured_interference() {
	// Background: recorded by name, and the reading stays clear.
	let background = |variant: Variant, text: &str| {
		let reading = fast_reading(variant);
		assert_eq!(reading["result"], CLEAR, "{text}: {reading}");
		assert_eq!(reading["reasons"], json!([]), "{text}");
		let listed = reading["background"].as_array().unwrap();
		assert!(
			listed
				.iter()
				.any(|entry| entry.as_str().unwrap().starts_with(text)),
			"{text}: {listed:?}"
		);
	};
	background(
		with(|v| v.other_user_dirty = true),
		"other-uid activity indicated",
	);
	background(
		with(|v| v.new_user_slice = true),
		"another user's slice appeared",
	);
	background(with(|v| v.no_journal = true), "no journal extract");
	background(
		Variant {
			journal: Some("heavy unit"),
			..Variant::default()
		},
		"known foreign work in the journal",
	);
	background(
		with(|v| v.new_snap_change = true),
		"new snap change(s) during the arm",
	);
	background(
		with(|v| v.snap_end_failed = true),
		"snap state unread at an end",
	);
	background(with(|v| v.no_sources = true), "source unavailable");

	// Measured interference and the sources the reading needs: still reasons.
	let judged = |variant: Variant, text: &str| {
		let reading = fast_reading(variant);
		assert_eq!(reading["result"], "UNVERIFIED", "{text}: {reading}");
		let listed = reading["reasons"].as_array().unwrap();
		assert!(
			listed
				.iter()
				.any(|entry| entry.as_str().unwrap().starts_with(text)),
			"{text}: {listed:?}"
		);
	};
	judged(
		with(|v| v.foreign_bytes = true),
		"foreign bytes > 10 % of root bytes",
	);
	judged(
		with(|v| v.foreign_discards = true),
		"foreign discard/maintenance bytes",
	);
	judged(
		with(|v| v.another_disk = true),
		"device mapping not as pinned",
	);
	judged(with(|v| v.half_the_samples = true), "coverage ");
	judged(with(|v| v.no_end_record = true), "no sampler end record");
	judged(
		with(|v| v.own_process_writes = true),
		"own process(es) outside the arm and the kit with I/O measured in the window",
	);
	judged(
		with(|v| v.build_tool_present = true),
		"own process(es) outside the arm and the kit with I/O measured in the window",
	);

	// A quiet window reads the same under both policies, and says which policy it is.
	let quiet = fast_reading(Variant::default());
	assert_eq!(quiet["result"], CLEAR);
	assert_eq!(quiet["background"], json!([]));
	assert!(
		quiet["policy"]
			.as_str()
			.unwrap()
			.starts_with("fast-diagnostic")
	);
	assert_eq!(quiet["frozen_rule_reasons"], json!([]));
}

#[test]
fn a_process_first_seen_mid_window_counts_only_when_it_started_in_the_window() {
	// The synthetic viewer's census lines carry no start time: it is taken as started before
	// the window, so its earlier bytes are background, while the frozen rules still stop on it.
	let noticed = fast_reading(with(|v| v.viewer_appears = true));
	assert_eq!(noticed["result"], CLEAR, "{noticed}");
	assert!(
		noticed["background"][0].as_str().unwrap().starts_with(
			"own process(es) first noticed in the window, started before it, with no I/O measured in it: viewer[777]"
		),
		"{}",
		noticed["background"]
	);
	assert_eq!(noticed["frozen_rule_reasons"].as_array().unwrap().len(), 1);

	// The same viewer with a start time inside the window: everything it read is the window's.
	let mut started_inside = window(&with(|v| v.viewer_appears = true));
	for sample in &mut started_inside.samples {
		for process in sample["own"].as_array_mut().into_iter().flatten() {
			if process["pid"] == 777 {
				process["start_ms"] = json!(WALL_0_MS + 140_000);
			}
		}
	}
	let reading = nilket_experiment::interference::read_under(
		&profile().interference,
		&Inputs {
			samples: &started_inside.samples,
			ticks: &started_inside.ticks,
			label: LABEL,
			journal: started_inside.journal.as_deref(),
			snap_start: Some(&started_inside.snap_start),
			snap_end: Some(&started_inside.snap_end),
			sources: started_inside.sources.as_ref(),
			reader_sha256: FROZEN_READER_SHA256,
			timestamps: Timestamps::Exact,
			shape: &Shape::default(),
		},
		nilket_experiment::profile::IsolationPolicy::FastDiagnostic,
	);
	assert_eq!(reading["result"], "UNVERIFIED");
	assert_eq!(
		reading["reasons"],
		json!([
			"own process(es) outside the arm and the kit with I/O measured in the window, or a \
		        build/measurement process: viewer[777] +0 B (585728 B at first sight)"
		])
	);

	// Started before the window, by its own start time: background again.
	for sample in &mut started_inside.samples {
		for process in sample["own"].as_array_mut().into_iter().flatten() {
			if process["pid"] == 777 {
				process["start_ms"] = json!(WALL_0_MS - 3_600_000);
			}
		}
	}
	let before = nilket_experiment::interference::read_under(
		&profile().interference,
		&Inputs {
			samples: &started_inside.samples,
			ticks: &started_inside.ticks,
			label: LABEL,
			journal: started_inside.journal.as_deref(),
			snap_start: Some(&started_inside.snap_start),
			snap_end: Some(&started_inside.snap_end),
			sources: started_inside.sources.as_ref(),
			reader_sha256: FROZEN_READER_SHA256,
			timestamps: Timestamps::Exact,
			shape: &Shape::default(),
		},
		nilket_experiment::profile::IsolationPolicy::FastDiagnostic,
	);
	assert_eq!(before["result"], CLEAR, "{before}");
}
