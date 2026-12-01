//! The sampler's lines over directories that imitate the kernel's files: what it reads, what
//! it lists as missing instead of zero, which processes are the kit, and how it stops.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use nilket_experiment::exact;
use nilket_experiment::interference::{Inputs, read};
use nilket_experiment::profile::{EvaluationProfile, Shape, Timestamps};
use nilket_experiment::sampler::{Ended, Plan, Roots, run};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

const UID: u32 = 1003;
const PRESSURE: &str = "some avg10=0.00 avg60=0.00 avg300=0.00 total=7\n\
                        full avg10=0.00 avg60=0.00 avg300=0.00 total=3\n";
const KIT: &str = "/user.slice/user-1003.slice/user@1003.service/app.slice/run-1.scope";

fn write(path: &Path, text: &str) {
	std::fs::create_dir_all(path.parent().unwrap()).unwrap();
	std::fs::write(path, text).unwrap();
}

/// One imitation process: its status, stat, cgroup and, when given, its I/O counters.
fn process(
	proc_root: &Path,
	pid: u32,
	uid: u32,
	session: u32,
	comm: &str,
	cgroup: &str,
	io: Option<(u64, u64)>,
) {
	let dir = proc_root.join(pid.to_string());
	write(
		&dir.join("status"),
		&format!("Name:\t{comm}\nUid:\t{uid}\t{uid}\t{uid}\t{uid}\nCpus_allowed_list:\t20-23\n"),
	);
	// Fields after the name: state, parent, group, session, then filler up to the start time.
	let filler = "0 -1 4194304 1 0 0 0 11 12 13 14 20 0 1 0";
	write(
		&dir.join("stat"),
		&format!("{pid} ({comm}) S 1 {pid} {session} {filler} 987654 100 200\n"),
	);
	write(&dir.join("cgroup"), &format!("0::{cgroup}\n"));
	write(&dir.join("comm"), &format!("{comm}\n"));
	write(
		&dir.join(format!("task/{pid}/status")),
		"Cpus_allowed_list:\t16\n",
	);
	if let Some((read, written)) = io {
		write(
			&dir.join("io"),
			&format!("rchar: 1\nwchar: 2\nread_bytes: {read}\nwrite_bytes: {written}\n"),
		);
	}
}

struct Host {
	dir: TestDir,
	plan: Plan,
}

fn host(name: &str) -> Host {
	let dir = TestDir::new(name);
	let root = dir.path().canonicalize().unwrap();
	let (cgroup, proc_root, sys) = (root.join("cgroup"), root.join("proc"), root.join("sys"));

	// The cgroup tree: the root, four top-level groups (one unreadable), one service, two users.
	let io = |read: u64, written: u64| {
		format!(
			"252:1 rbytes={read} wbytes={written} rios=1 wios=2 dbytes=0 dios=0\n\
			 259:0 rbytes={read} wbytes={written} rios=1 wios=2 dbytes=4096 dios=1\n\
			 8:0 rbytes=999 wbytes=999 rios=9 wios=9 dbytes=9 dios=9\n"
		)
	};
	write(&cgroup.join("io.stat"), &io(1000, 2000));
	write(&cgroup.join("system.slice/io.stat"), &io(10, 20));
	write(&cgroup.join("system.slice/cron.service/io.stat"), &io(1, 2));
	write(
		&cgroup.join("system.slice/broken.service/note"),
		"no io.stat here",
	);
	write(&cgroup.join("init.scope/io.stat"), "");
	write(&cgroup.join("user.slice/io.stat"), &io(900, 1800));
	std::fs::create_dir_all(cgroup.join("unreadable.mount")).unwrap();
	let other = cgroup.join("user.slice/user-60578.slice");
	write(
		&other.join("cpu.stat"),
		"usage_usec 5643795035\nuser_usec 1\n",
	);
	write(
		&other.join("memory.stat"),
		"anon 1\nfile_dirty 4096\nfile_writeback 0\n",
	);
	write(&other.join("io.pressure"), PRESSURE);
	std::fs::create_dir_all(cgroup.join(format!("user.slice/user-{UID}.slice"))).unwrap();

	// The arm's two role groups, under the kit's scope.
	let scope = cgroup.join(KIT.trim_start_matches('/'));
	let (node, support) = (scope.join("arms/a/node"), scope.join("arms/a/support"));
	for (group, usage, pid) in [(&node, 6_373_102u64, 500), (&support, 13_691_036, 501)] {
		for file in ["cpu.pressure", "io.pressure", "memory.pressure"] {
			write(&group.join(file), PRESSURE);
		}
		write(
			&group.join("cpu.stat"),
			&format!("usage_usec {usage}\nuser_usec 5\n"),
		);
		write(&group.join("cgroup.procs"), &format!("{pid}\n"));
		write(&group.join("memory.current"), "69996544\n");
		write(&group.join("memory.peak"), "71553024\n");
		write(&group.join("memory.swap.current"), "0\n");
		write(&group.join("memory.stat"), "anon 4096\nfile 266592256\n");
		write(
			&group.join("memory.events"),
			"low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n",
		);
	}

	// Processes: the kit (by cgroup and by session), another user, and this user's others.
	process(
		&proc_root,
		500,
		UID,
		9,
		"s7-measure",
		&format!("{KIT}/arms/a/node"),
		Some((1, 1)),
	);
	process(
		&proc_root,
		501,
		UID,
		9,
		"s7-measure",
		&format!("{KIT}/arms/a/support"),
		Some((1, 1)),
	);
	process(
		&proc_root,
		600,
		UID,
		42,
		"sshd-session",
		"/user.slice/user-1003.slice/session-42.scope",
		Some((5, 5)),
	);
	process(
		&proc_root,
		700,
		0,
		1,
		"systemd",
		"/init.scope",
		Some((7, 7)),
	);
	process(
		&proc_root,
		800,
		UID,
		77,
		"viewer (v1)",
		"/user.slice/user-1003.slice/session-77.scope",
		Some((585_728, 0)),
	);
	process(
		&proc_root,
		801,
		UID,
		78,
		"sd-pam",
		"/user.slice/user-1003.slice/user@1003.service/init.scope",
		None,
	);
	// A process that is there but whose status is not a status.
	write(&proc_root.join("900/status"), "garbage\n");
	write(&proc_root.join("900/stat"), "900 (odd) S 1 900 900\n");
	// The sampler itself and its parent.
	let this = std::process::id();
	process(
		&proc_root,
		this,
		UID,
		9,
		"nilket-experime",
		&format!("{KIT}/sampler"),
		Some((0, 6_647_808)),
	);
	write(
		&proc_root.join("stat"),
		"cpu  10 0 5 100 2 0 1 0 0 0\ncpu16 10 1 5 100 2 3 4 5 0 0\ncpu17 1 1 1 9 1 0 0 0 0 0\nintr 5\nbtime 1796000000\n",
	);
	for file in ["cpu", "io", "memory"] {
		write(&proc_root.join("pressure").join(file), PRESSURE);
	}

	// The device stack: the work device is a dm volume on dm-0, on a partition of nvme0n1.
	write(
		&sys.join("dev/block/252:1/dm/name"),
		"ubuntu--vg-ubuntu--lv\n",
	);
	std::fs::create_dir_all(sys.join("dev/block/252:1/slaves/dm-0")).unwrap();
	write(&sys.join("class/block/dm-0/dev"), "252:0\n");
	std::fs::create_dir_all(sys.join("class/block/dm-0/slaves/nvme0n1p3")).unwrap();
	std::fs::create_dir_all(sys.join("devices/nvme0n1/nvme0n1p3")).unwrap();
	std::os::unix::fs::symlink(
		"../../devices/nvme0n1/nvme0n1p3",
		sys.join("class/block/nvme0n1p3"),
	)
	.unwrap();
	write(&sys.join("class/block/nvme0n1/dev"), "259:0\n");
	write(
		&sys.join("block/nvme0n1/stat"),
		"125606079 0 21364046472 0 666603489 0 88765137882 0 0 340488447 0\n",
	);

	let out_dir = root.join("out");
	std::fs::create_dir(&out_dir).unwrap();
	let plan = Plan {
		roots: Roots {
			cgroup,
			proc: proc_root,
			sys,
		},
		out_dir,
		stop_file: root.join("stop"),
		max_secs: 30,
		interval_ms: 5,
		work_root: root.clone(),
		work_dev: "252:1".to_owned(),
		block_device: "nvme0n1".to_owned(),
		uid: UID,
		kit_cgroup: KIT.to_owned(),
		kit_session: Some(42),
		arm_unit: "arm-a".to_owned(),
		node_group: node,
		support_group: support,
		node_pid: Some(500),
		parent: this,
		placement_every: 10,
		clock: None,
	};
	Host { dir, plan }
}

fn lines(path: PathBuf) -> Vec<Value> {
	std::fs::read_to_string(path)
		.unwrap()
		.lines()
		.map(|line| exact::parse(line).unwrap())
		.collect()
}

/// Runs the sampler until it has written `samples` lines, then stops it by its stop file.
fn sample(host: &Host, samples: usize) -> Ended {
	let plan = host.plan.clone();
	let stop = plan.stop_file.clone();
	let roles = plan.out_dir.join("roles.jsonl");
	let handle = std::thread::spawn(move || run(&plan).unwrap());
	let deadline = std::time::Instant::now() + Duration::from_secs(20);
	while std::fs::read_to_string(&roles).map_or(0, |text| text.lines().count()) < samples {
		assert!(
			std::time::Instant::now() < deadline,
			"the sampler wrote too few lines"
		);
		std::thread::sleep(Duration::from_millis(2));
	}
	std::fs::write(stop, "").unwrap();
	handle.join().unwrap()
}

#[test]
fn the_host_lines_carry_the_device_stack_the_groups_and_this_users_other_processes() {
	let host = host("host-lines");
	let ended = sample(&host, 12);
	assert_eq!(ended.stopped_by, "stop-file");
	let host_lines = lines(host.plan.out_dir.join("host.jsonl"));
	assert_eq!(
		host_lines.len() as u64,
		ended.samples + 2,
		"a header, the samples and the end"
	);

	let header = &host_lines[0];
	assert_eq!(header["header"], true);
	let device = std::fs::metadata(host.dir.path()).unwrap().dev();
	let expected = format!(
		"{}:{}",
		(device >> 8) & 0xfff,
		(device & 0xff) | ((device >> 12) & !0xff)
	);
	assert_eq!(header["work_root_dev"], expected.as_str());
	assert_eq!(header["work_dev"], "252:1");
	assert_eq!(header["dm_name"], "ubuntu--vg-ubuntu--lv");
	assert_eq!(header["dm_parent"], "dm-0");
	assert_eq!(header["dm_parent_dev"], "252:0");
	assert_eq!(header["disk"], "nvme0n1");
	assert_eq!(header["disk_dev"], "259:0");
	assert_eq!(header["sampler_cpus"], "20-23");
	assert_eq!(header["session"], 42);

	let first = &host_lines[1];
	assert_eq!(first["k"], 0);
	// The stack's devices only; a group with an empty io.stat has done no I/O; a group with
	// no io.stat is missing, not zero.
	assert_eq!(
		first["io"]["(root)"],
		json!({"252:1": [1000, 2000, 1, 2, 0, 0], "259:0": [1000, 2000, 1, 2, 4096, 1]})
	);
	assert_eq!(first["io"]["init.scope"], json!({}));
	assert_eq!(
		first["io"]["system.slice"]["252:1"],
		json!([10, 20, 1, 2, 0, 0])
	);
	assert_eq!(first["miss"], json!(["unreadable.mount"]));
	assert_eq!(
		first["tops"],
		json!([
			"init.scope",
			"system.slice",
			"unreadable.mount",
			"user.slice"
		])
	);
	assert_eq!(
		first["kids"]["cron.service"]["252:1"],
		json!([1, 2, 1, 2, 0, 0])
	);
	assert_eq!(first["kmiss"], json!(["broken.service"]));
	assert_eq!(
		first["ou"],
		json!({"user-60578.slice": {"cpu": 5_643_795_035u64, "dirty": 4096, "wb": 0, "iop": [7, 3]}})
	);

	// This user's processes outside the kit: not the arm's or the sampler's (by cgroup), not
	// the launch session's, not another user's. The name is reduced to plain characters.
	// Each carries when it started on the wall clock: the boot time plus its start in ticks.
	let ticks = host_lines.last().unwrap()["self"]["clk_tck"]
		.as_u64()
		.unwrap();
	let started = 1_796_000_000_000u64 + 987_654 * 1000 / ticks;
	assert_eq!(
		first["own"],
		json!([
			{"pid": 800, "comm": "viewerv1", "cg": "/user.slice/user-1003.slice/session-77.scope",
				"sid": 77, "start": 987_654, "start_ms": started, "rb": 585_728, "wb": 0},
			{"pid": 801, "comm": "sd-pam", "cg": "/user.slice/user-1003.slice/user@1003.service/init.scope",
				"sid": 78, "start": 987_654, "start_ms": started, "io": "unreadable"},
		])
	);
	// One process was there and could not be read: counted, not skipped as an exit.
	assert_eq!(first["own_unread"], 1);
	// The census is on every line; the set of groups is re-read every tenth.
	assert!(host_lines[2]["own"].is_array());
	assert!(host_lines[2].get("tops").is_none());
	assert!(host_lines[11]["tops"].is_array());

	let end = host_lines.last().unwrap();
	assert_eq!(end["end"], true);
	assert_eq!(end["samples"], ended.samples);
	assert_eq!(end["stopped_by"], "stop-file");
	assert_eq!(end["self"]["utime_ticks"], 11);
	assert_eq!(end["self"]["cstime_ticks"], 14);
	assert_eq!(end["self"]["write_bytes"], 6_647_808);
	assert!(end["self"]["clk_tck"].as_u64().unwrap() > 0);
}

#[test]
fn the_role_and_cgroup_lines_carry_what_the_summary_reads() {
	let host = host("role-lines");
	sample(&host, 3);
	let roles = lines(host.plan.out_dir.join("roles.jsonl"));
	let line = &roles[0];
	assert!(line["t_unix_ns"].as_u64().unwrap() > 1_700_000_000_000_000_000);
	assert_eq!(
		line["node"],
		json!({"cpu": {"some": 7, "full": 3}, "io": {"some": 7, "full": 3},
		"memory": {"some": 7, "full": 3}, "usage_usec": 6_373_102})
	);
	assert_eq!(line["main"]["usage_usec"], 13_691_036);
	assert_eq!(
		line["node_io"],
		json!({"rchar": 1, "wchar": 2, "read_bytes": 1, "write_bytes": 1})
	);
	assert_eq!(line["host_psi"]["io"], json!({"some": 7, "full": 3}));
	assert_eq!(line["dev"]["io_ticks_ms"], 340_488_447);
	// Busy jiffies are all but idle and iowait; only per-CPU lines.
	assert_eq!(line["cpu"], json!({"16": [28, 102], "17": [3, 10]}));
	assert_eq!(
		line["placement"],
		json!([
			{"pid": 501, "comm": "s7-measure", "cgroup": format!("{KIT}/arms/a/support"),
				"threads": [{"tid": 501, "cpus_allowed_list": "16"}]},
			{"pid": 500, "comm": "s7-measure", "cgroup": format!("{KIT}/arms/a/node"),
				"threads": [{"tid": 500, "cpus_allowed_list": "16"}]},
		])
	);
	assert!(roles[1].get("placement").is_none());

	let cgroup = lines(host.plan.out_dir.join("cgroup.jsonl"));
	assert_eq!(cgroup[0]["memory_stat"]["file"], 266_592_256);
	assert_eq!(cgroup[0]["memory_peak"], 71_553_024);
	assert_eq!(cgroup[0]["memory_events"]["oom_kill"], 0);
	assert_eq!(cgroup[0]["node"]["Cpus_allowed_list"], "20-23");
	let (first, second) = (
		cgroup[0]["mono_ns"].as_u64().unwrap(),
		cgroup[1]["mono_ns"].as_u64().unwrap(),
	);
	assert!(second > first, "the monotonic time did not advance");
}

#[test]
fn the_sampler_stops_when_its_parent_is_gone_or_its_time_is_up_and_never_overwrites() {
	let mut gone = host("parent-gone");
	gone.plan.parent = 4_000_000;
	assert_eq!(
		run(&gone.plan).unwrap(),
		Ended {
			samples: 0,
			stopped_by: "parent-gone"
		}
	);
	let end = lines(gone.plan.out_dir.join("host.jsonl")).pop().unwrap();
	assert_eq!(end["stopped_by"], "parent-gone");

	let mut timed = host("max-secs");
	timed.plan.max_secs = 0;
	assert_eq!(run(&timed.plan).unwrap().stopped_by, "max-secs");
	// Its files are evidence: a second run in the same directory is refused.
	assert!(run(&timed.plan).is_err());
}

#[test]
fn the_isolation_reader_reads_the_samplers_lines() {
	let host = host("reader");
	sample(&host, 25);
	let samples = lines(host.plan.out_dir.join("host.jsonl"));
	let times: Vec<u64> = samples
		.iter()
		.filter(|l| l["io"].is_object())
		.map(|l| l["t"].as_u64().unwrap() / 1_000_000)
		.collect();
	// A measured window inside the sampled span, with a tick at every fifth sample.
	let walls: Vec<u64> = times.iter().step_by(5).copied().collect();
	let ticks = json!({"ms": 0, "me": (walls.len() as u64 - 1) * 10_000_000_000, "w": walls});
	let profile = EvaluationProfile::load(
		&PathBuf::from(env!("CARGO_MANIFEST_DIR"))
			.join("profiles/serial-cache-pair.evaluation.json"),
	)
	.unwrap();
	let reading = read(
		&profile.interference,
		&Inputs {
			samples: &samples,
			ticks: &ticks,
			label: "arm-a",
			journal: None,
			snap_start: None,
			snap_end: None,
			sources: None,
			reader_sha256: "test",
			timestamps: Timestamps::Exact,
			shape: &Shape::default(),
		},
	);
	// The reader takes the lines as they are: the groups, the missing one, the other processes.
	assert_eq!(
		reading["layer"]["numerator_groups"],
		json!(["init.scope", "system.slice", "unreadable.mount"])
	);
	assert_eq!(reading["own_processes"]["outside_arm_and_kit"], 2);
	assert_eq!(reading["own_processes"]["unreadable"], json!(["sd-pam"]));
	assert_eq!(reading["device"]["observed"]["disk"], "nvme0n1");
	assert_eq!(reading["sampler"]["stopped_by"], "stop-file");
	// A group that cannot be read makes every interval unusable: coverage is a reason.
	assert_eq!(reading["result"], "UNVERIFIED");
	let reasons: Vec<&str> = reading["reasons"]
		.as_array()
		.unwrap()
		.iter()
		.filter_map(Value::as_str)
		.collect();
	// One interval per tick after the first; how many lines the sampler wrote before its stop
	// file was seen is not fixed.
	let none_usable = format!(
		"coverage 0 of {} expected intervals usable (< 90 %)",
		walls.len() - 1
	);
	assert!(reasons.contains(&none_usable.as_str()), "{reasons:?}");
	assert!(reasons.contains(&"no journal extract"), "{reasons:?}");
	// Whether the scratch directory's own device is the pinned one depends on the machine
	// the test runs on, so the device-mapping reason is not asserted either way.
}
