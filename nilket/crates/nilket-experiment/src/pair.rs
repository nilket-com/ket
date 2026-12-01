//! One serial A/B pair from a single invocation: the default arm, the stop-before-treatment
//! gate, the treatment arm only on a reproduced GO, then the decision and the seal.
//!
//! The order is carried by values that only the previous step can make: an arm is admitted
//! with `VerifiedPins`, started with its `Admission`, and the treatment arm is admitted with a
//! `GateGo`. There is one start per arm and no replacement.

use std::fs::File;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::cgroup::{CgroupFs, Delegated};
use crate::digest::Sha256Hex;
use crate::evaluation::PairEvidence;
use crate::evidence::{self, Events, unix_ns, write_json_new, write_new};
use crate::gate::{self, GateGo, GateInputs};
use crate::hostarm::{self, HostArm, HostArmEnd};
use crate::json::{read_optional, text};
use crate::profile::{ArmKind, ArmProfile, Profile, StubIsolation};

pub const EXIT_COMPLETE: i32 = 0;
pub const EXIT_GUARD: i32 = 2;
pub const EXIT_DEFAULT_NOT_ADMITTED: i32 = 3;
pub const EXIT_DEFAULT_ABORT: i32 = 4;
pub const EXIT_DEFAULT_EXIT: i32 = 5;
pub const EXIT_GATE_STOP: i32 = 6;
pub const EXIT_TREATMENT_NOT_ADMITTED: i32 = 7;
pub const EXIT_TREATMENT_ABORT: i32 = 8;
pub const EXIT_TREATMENT_EXIT: i32 = 9;
/// The gate is GO and the run was limited to the default arm: no treatment arm was admitted.
pub const EXIT_DEFAULT_ARM_ONLY: i32 = 10;

/// How far a run may go. The limit is the launch's, not the profile's: the same profile runs
/// as a whole pair or as its default arm alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
	/// The whole pair: the treatment arm follows a reproduced GO.
	Pair,
	/// The default arm and its real gate, and nothing after. No treatment arm is admitted
	/// whatever the gate says, so the run can spend one start and no more.
	DefaultArmOnly,
}

impl Extent {
	pub fn name(self) -> &'static str {
		match self {
			Self::Pair => "pair",
			Self::DefaultArmOnly => "default-arm-only",
		}
	}
}

/// How a pair ended. `exit_code` is the process's exit and the receipt's `launcher_exit`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairOutcome {
	pub exit_code: i32,
	pub stage: &'static str,
	pub why: String,
}

impl PairOutcome {
	fn new(exit_code: i32, stage: &'static str, why: impl Into<String>) -> Self {
		Self {
			exit_code,
			stage,
			why: why.into(),
		}
	}
}

/// Proof that every pinned file of one arm had its pinned digest when it was last read.
struct VerifiedPins {
	digest: Sha256Hex,
}

fn verify_pins(arm: &ArmProfile) -> Result<VerifiedPins, String> {
	let mut listing = String::new();
	for (name, pin) in &arm.pins {
		let actual = Sha256Hex::of_file(&pin.path)
			.map_err(|error| format!("pin {name} ({}): {error}", pin.path.display()))?;
		if actual.as_str() != pin.sha256 {
			return Err(format!(
				"pin {name} ({}) is {}, not the pinned {}",
				pin.path.display(),
				actual.short(),
				&pin.sha256[..8]
			));
		}
		listing.push_str(&format!("{actual}  {name}\n"));
	}
	Ok(VerifiedPins {
		digest: Sha256Hex::of_bytes(listing.as_bytes()),
	})
}

/// Each pin of both arms against the file that is there now, without starting anything: what
/// `pair` would verify at its entry, for a kit that is being staged. `ok` is true only when
/// every pin's file was read and has its digest.
pub fn check_pins(profile: &Profile) -> Value {
	let mut ok = true;
	let mut arms = serde_json::Map::new();
	for (role, arm) in [
		("default", &profile.default),
		("treatment", &profile.treatment),
	] {
		let mut pins = serde_json::Map::new();
		for (name, pin) in &arm.pins {
			let found = Sha256Hex::of_file(&pin.path);
			let matches = found
				.as_ref()
				.is_ok_and(|actual| actual.as_str() == pin.sha256);
			ok &= matches;
			pins.insert(
				name.clone(),
				json!({
					"path": pin.path.display().to_string(),
					"pinned": pin.sha256,
					"found": found.as_ref().ok().map(Sha256Hex::as_str),
					"unread": found.as_ref().err().map(ToString::to_string),
					"ok": matches,
				}),
			);
		}
		arms.insert(role.to_owned(), json!({"label": arm.label, "pins": pins}));
	}
	json!({"profile": profile.name, "ok": ok, "arms": arms})
}

/// An arm's admission, written to its directory before anything of the arm runs. Only the
/// pair's own admission step makes one, so an arm cannot be run without it.
pub struct Admission {
	dir: PathBuf,
	/// The admission as the runner issued it, kept in the runner: what a summary must embed.
	issued: Value,
}

impl Admission {
	/// The arm's directory, which holds the admission.
	pub fn dir(&self) -> &Path {
		&self.dir
	}

	/// The admission exactly as it was issued.
	pub fn issued(&self) -> &Value {
		&self.issued
	}
}

struct Pair<'a> {
	profile: &'a Profile,
	out: &'a Path,
	runner: &'a Path,
	extent: Extent,
	/// The arms this runner admitted, by letter, as it admitted them: what finalization
	/// goes by, whatever has become of an arm's files since.
	admitted: std::cell::RefCell<Vec<String>>,
	serial_id: String,
	runner_sha256: Sha256Hex,
}

impl Pair<'_> {
	fn labels(&self) -> Value {
		json!([self.profile.default.label, self.profile.treatment.label])
	}

	fn admit(
		&self,
		arm: &ArmProfile,
		letter: &str,
		mode: &str,
		pins: &VerifiedPins,
		gate: Option<&GateGo>,
	) -> Result<Admission, String> {
		let dir = self.out.join(letter);
		std::fs::create_dir(&dir).map_err(|error| format!("{}: {error}", dir.display()))?;
		// From here the arm has a directory and may come to have a block: it counts as
		// admitted for the run's seal even if the admission file is never read again.
		self.admitted.borrow_mut().push(letter.to_owned());
		let mut admission = json!({
			"labels": [arm.label],
			"mode": mode,
			"pair": self.labels(),
			"serial_id": self.serial_id,
			"pins_sha256": pins.digest.as_str(),
			"admitted_unix_ns": unix_ns(),
		});
		if let Some(gate) = gate {
			// Only the treatment arm is admitted with a gate, and only after the default arm.
			admission["after"] = Value::from(self.profile.default.label.as_str());
			admission["gate_sha256"] = Value::from(gate.sha256().as_str());
		}
		write_json_new(&dir.join("admitted.json"), &admission)
			.map_err(|error| format!("{}: {error}", dir.display()))?;
		Ok(Admission {
			dir,
			issued: admission,
		})
	}
}

enum ArmEnd {
	/// The arm could not be started. Nothing of it ran.
	Abort(String),
	/// The arm ran and its exit is recorded, as `exit=<n>`.
	Exited { exit: String, process_group: u32 },
}

fn recorded_exit(status: std::process::ExitStatus) -> String {
	match (status.code(), status.signal()) {
		(Some(code), _) => format!("exit={code}"),
		(None, Some(signal)) => format!("exit=signal-{signal}"),
		(None, None) => "exit=unknown".to_owned(),
	}
}

/// Starts the admitted arm once, publishes its release, waits for it within the wall cap and
/// records its exit.
fn run_arm(
	arm: &ArmProfile,
	role: &str,
	admission: &Admission,
	events: &mut Events,
) -> Result<ArmEnd, String> {
	let dir = &admission.dir;
	let io_error = |error: std::io::Error| format!("{}: {error}", dir.display());
	let scratch = dir.join("tmp");
	std::fs::create_dir(&scratch).map_err(io_error)?;
	let command = arm.command();
	let stdout = File::create(dir.join("arm.out")).map_err(io_error)?;
	let stderr = File::create(dir.join("arm.err")).map_err(io_error)?;
	let spawned = Command::new(&command[0])
		.args(&command[1..])
		.current_dir(dir)
		.env_clear()
		.env("NILKET_EXPERIMENT_ARM_DIR", dir)
		.env("NILKET_EXPERIMENT_LABEL", &arm.label)
		.env("NILKET_EXPERIMENT_ARM", role)
		.env("TMPDIR", &scratch)
		.stdin(Stdio::null())
		.stdout(stdout)
		.stderr(stderr)
		.process_group(0)
		.spawn();
	let mut child = match spawned {
		Ok(child) => child,
		Err(error) => {
			let why = format!("{} could not be started: {error}", command[0].display());
			write_new(&dir.join("abort"), format!("{why}\n").as_bytes()).map_err(io_error)?;
			return Ok(ArmEnd::Abort(why));
		}
	};
	let process_group = child.id();
	write_json_new(
		&dir.join(format!("{}.started", arm.label)),
		&json!({"started_unix_ns": unix_ns(), "pid": process_group}),
	)
	.map_err(io_error)?;
	write_json_new(
		&dir.join("release"),
		&json!({"released_unix_ns": unix_ns()}),
	)
	.map_err(io_error)?;
	events
		.emit(
			"started",
			json!({"arm": role, "label": arm.label, "pid": process_group}),
		)
		.map_err(io_error)?;

	let deadline = Instant::now() + Duration::from_secs(arm.wall_cap_secs);
	let exit = loop {
		if let Some(status) = child.try_wait().map_err(io_error)? {
			break recorded_exit(status);
		}
		if Instant::now() >= deadline {
			let _ = child.kill();
			let _ = child.wait();
			break "exit=wall-cap".to_owned();
		}
		std::thread::sleep(Duration::from_millis(10));
	};
	write_new(&dir.join("exit"), format!("{exit}\n").as_bytes()).map_err(io_error)?;
	events
		.emit("arm_exit", json!({"arm": role, "exit": exit}))
		.map_err(io_error)?;
	Ok(ArmEnd::Exited {
		exit,
		process_group,
	})
}

/// What the arm left behind: processes still in its process group and entries in its scratch
/// directory. A count comes only from an enumeration that succeeded; a failed one is recorded
/// as unavailable and the census is not complete.
fn census(label: &str, dir: &Path, process_group: u32, proc_root: &Path) -> Value {
	// Live processes of the arm's process group. A process that exits while the list is being
	// read is an ordinary exit; one that is there and cannot be read is counted as unread, and
	// the census is then not complete: it might have been one of the arm's.
	let processes = crate::procfs::group_census(proc_root, process_group);
	let scratch = std::fs::read_dir(dir.join("tmp")).map(Iterator::count);
	let count = |result: &std::io::Result<usize>| result.as_ref().ok().copied();
	let enumerated = processes.as_ref().is_ok_and(|census| census.unread == 0);
	json!({
		"kind": "runner-census",
		"label": label,
		"processes": processes.as_ref().ok().map(|census| census.live),
		"unread_processes": processes.as_ref().ok().map(|census| census.unread),
		"scratch": count(&scratch),
		"sources": {
			"processes": {
				"ok": enumerated,
				"query": format!("/proc/<pid>/stat with process group {process_group}"),
			},
			"scratch": {"ok": scratch.is_ok(), "query": "entries of the arm's tmp directory"},
		},
		"complete": enumerated && scratch.is_ok(),
		"scope": "processes left in the arm's process group and entries left in its scratch \
				  directory; a failed enumeration is unavailable, never zero",
	})
}

fn stub_isolation(arm: &ArmProfile, clear: &str, reader: &Sha256Hex) -> Value {
	let (result, reasons) = match &arm.stub_isolation {
		Some(StubIsolation::Clear) => (clear, Vec::new()),
		Some(StubIsolation::Unverified { reason }) => ("UNVERIFIED", vec![reason.clone()]),
		None => (
			"UNVERIFIED",
			vec!["the profile gives no stub reading".to_owned()],
		),
	};
	json!({
		"result": result,
		"adequate": true,
		"label": arm.label,
		"reasons": reasons,
		"reader_sha256": reader.as_str(),
		"source": "the profile's stub reading; a real arm's reading is the interference reader's",
	})
}

/// One admitted arm to run. The arm's directory already holds its admission.
pub struct ArmCall<'a> {
	pub profile: &'a Profile,
	pub arm: &'a ArmProfile,
	/// The pair's other arm, whose node this arm's record names.
	pub other: &'a ArmProfile,
	/// `default` or `treatment`, and the arm's letter `A` or `B`.
	pub role: &'a str,
	pub letter: &'a str,
	pub admission: &'a Admission,
	pub runner: &'a Path,
	pub runner_sha256: &'a Sha256Hex,
}

/// How one arm ended, whatever its kind.
pub enum ArmOutcome {
	/// The arm could not be started.
	Abort(String),
	/// The arm ran: its recorded exit and its isolation reading. Its summary, census and
	/// reading are in its directory.
	Ended { exit: String, isolation: Value },
}

/// What runs an admitted arm and leaves its exit, summary, census and isolation reading in the
/// arm's directory. The pair's ordering, gate and decision are the same for every kind.
pub trait ArmHost {
	fn run_arm(&mut self, call: &ArmCall<'_>, events: &mut Events) -> Result<ArmOutcome, String>;
}

/// Stub arms: one command per arm that writes its own summary.
pub struct StubArms;

impl ArmHost for StubArms {
	fn run_arm(&mut self, call: &ArmCall<'_>, events: &mut Events) -> Result<ArmOutcome, String> {
		let admission = call.admission;
		let dir = admission.dir();
		let io_error = |error: std::io::Error| format!("{}: {error}", dir.display());
		let (exit, process_group) = match run_arm(call.arm, call.role, admission, events)? {
			ArmEnd::Abort(why) => return Ok(ArmOutcome::Abort(why)),
			ArmEnd::Exited {
				exit,
				process_group,
			} => (exit, process_group),
		};
		let census = census(&call.arm.label, dir, process_group, Path::new("/proc"));
		write_json_new(&dir.join("cleanup.json"), &census).map_err(io_error)?;
		let isolation = stub_isolation(
			call.arm,
			&call
				.profile
				.evaluation
				.lifecycle(call.runner_sha256.as_str())
				.isolation_clear,
			call.runner_sha256,
		);
		write_json_new(&dir.join("isolation.json"), &isolation).map_err(io_error)?;
		events
			.emit(
				"arm_read",
				json!({
					"arm": call.role,
					"census_complete": census["complete"],
					"isolation": isolation["result"],
				}),
			)
			.map_err(io_error)?;
		Ok(ArmOutcome::Ended { exit, isolation })
	}
}

/// Host arms: three roles in groups of a delegated scope the runner has taken over.
pub struct HostArms<F> {
	pub tree: Delegated<F>,
	/// The kit: the scope as a process's cgroup file shows it, and the launch session.
	pub kit_cgroup: String,
	pub kit_session: Option<u32>,
	pub uid: u32,
}

impl<F: CgroupFs> ArmHost for HostArms<F> {
	fn run_arm(&mut self, call: &ArmCall<'_>, events: &mut Events) -> Result<ArmOutcome, String> {
		let host = call
			.profile
			.host
			.as_ref()
			.ok_or("host arms without the profile's host section")?;
		let arm = HostArm {
			tree: &self.tree,
			runner: call.runner,
			runner_sha256: call.runner_sha256.as_str(),
			arm: call.arm,
			role: call.role,
			letter: call.letter,
			other_node_sha256: &call.other.identity.node_binary_sha256,
			host,
			shape: &call.profile.shape,
			timestamps: call.profile.timestamps,
			dir: call.admission.dir(),
			block_id: &format!(
				"{}-{}",
				call.arm.label,
				call.admission.issued()["serial_id"].as_str().unwrap_or("")
			),
			kit_cgroup: &self.kit_cgroup,
			kit_session: self.kit_session,
			uid: self.uid,
		};
		match hostarm::run(&arm, events)? {
			HostArmEnd::Abort(why) => Ok(ArmOutcome::Abort(why)),
			HostArmEnd::Ended {
				exit,
				isolation,
				census,
				..
			} => {
				events
					.emit(
						"arm_read",
						json!({
							"arm": call.role,
							"census_complete": census["complete"],
							"isolation": isolation["result"],
						}),
					)
					.map_err(|error| format!("the progress log: {error}"))?;
				Ok(ArmOutcome::Ended { exit, isolation })
			}
		}
	}
}

fn summary_of(dir: &Path) -> Value {
	read_optional(&dir.join("summary.json")).unwrap_or(Value::Null)
}

fn serial_id() -> Result<String, String> {
	use std::io::Read;
	let mut bytes = [0u8; 16];
	File::open("/dev/urandom")
		.and_then(|mut file| file.read_exact(&mut bytes))
		.map_err(|error| format!("/dev/urandom: {error}"))?;
	Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn run_admitted_pair(
	pair: &Pair<'_>,
	events: &mut Events,
	arms: &mut dyn ArmHost,
) -> Result<PairOutcome, String> {
	let profile = pair.profile;
	let emit_error = |error: std::io::Error| format!("the progress log: {error}");

	// Entry: both arms' pins, before anything is admitted.
	let at_entry = |role: &str, arm: &ArmProfile| {
		verify_pins(arm).map_err(|why| {
			PairOutcome::new(
				EXIT_DEFAULT_NOT_ADMITTED,
				"entry",
				format!("{role} arm: {why}; nothing was started"),
			)
		})
	};
	let default_pins = match at_entry("default", &profile.default) {
		Ok(pins) => pins,
		Err(outcome) => return Ok(outcome),
	};
	if let Err(outcome) = at_entry("treatment", &profile.treatment) {
		return Ok(outcome);
	}
	events
		.emit("pins_verified", json!({"arms": ["default", "treatment"]}))
		.map_err(emit_error)?;

	// The default arm: first and alone.
	let default_admission =
		pair.admit(&profile.default, "A", "serial-default", &default_pins, None)?;
	events
		.emit(
			"admitted",
			json!({"arm": "default", "label": profile.default.label}),
		)
		.map_err(emit_error)?;
	let default_dir = default_admission.dir.clone();
	let (default_exit, default_isolation) = match arms.run_arm(
		&ArmCall {
			profile,
			arm: &profile.default,
			other: &profile.treatment,
			role: "default",
			letter: "A",
			admission: &default_admission,
			runner: pair.runner,
			runner_sha256: &pair.runner_sha256,
		},
		events,
	)? {
		ArmOutcome::Abort(why) => return Ok(PairOutcome::new(EXIT_DEFAULT_ABORT, "default", why)),
		ArmOutcome::Ended { exit, isolation } => (exit, isolation),
	};
	if default_exit != "exit=0" {
		return Ok(PairOutcome::new(
			EXIT_DEFAULT_EXIT,
			"default",
			format!("the default arm ended with {default_exit}"),
		));
	}

	// The gate, evaluated twice from the files.
	let reader = pair.runner_sha256.as_str();
	let gate_inputs = || GateInputs {
		summary: summary_of(&default_dir),
		admission: read_optional(&default_dir.join("admitted.json")),
		release: read_optional(&default_dir.join("release")),
		started: std::fs::metadata(default_dir.join(format!("{}.started", profile.default.label)))
			.is_ok_and(|meta| meta.len() > 0),
		aborted: default_dir.join("abort").exists(),
		arm_exit: std::fs::read_to_string(default_dir.join("exit"))
			.ok()
			.map(|exit| exit.trim_end().to_owned()),
		barrier_dir: default_dir.display().to_string(),
		// A stub arm records its barrier beside its summary; a host arm's is in its block.
		arm_recorded_barrier: read_optional(&default_dir.join("expected-pair.json"))
			.or_else(|| read_optional(&default_dir.join("block/expected-pair.json")))
			.and_then(|expected| text(&expected, "pair_barrier").map(str::to_owned)),
		isolation: read_optional(&default_dir.join("isolation.json")),
		cleanup: read_optional(&default_dir.join("cleanup.json")),
		serial_id: pair.serial_id.clone(),
		label_default: profile.default.label.clone(),
		label_treatment: profile.treatment.label.clone(),
	};
	let report = profile
		.evaluation
		.gate(reader, &profile.default.identity, &gate_inputs());
	let gate_path = pair.out.join("gate.json");
	write_new(&gate_path, &report.to_bytes()).map_err(|error| format!("gate.json: {error}"))?;
	let recheck = profile
		.evaluation
		.gate(reader, &profile.default.identity, &gate_inputs());
	write_new(&pair.out.join("gate.recheck.json"), &recheck.to_bytes())
		.map_err(|error| format!("gate.recheck.json: {error}"))?;
	events
		.emit(
			"gate",
			json!({
				"result": report.value()["result"],
				"failing": report.failing(),
				"sha256": Sha256Hex::of_bytes(&report.to_bytes()).as_str(),
			}),
		)
		.map_err(emit_error)?;
	let go = match gate::authorize(&report, &recheck) {
		Ok(go) => go,
		Err(why) => {
			return Ok(PairOutcome::new(
				EXIT_GATE_STOP,
				"gate",
				format!("{why}; the default start is spent; no treatment admission"),
			));
		}
	};

	// A run limited to the default arm ends here, on the gate's own GO as on its STOP: the
	// gate was evaluated unchanged and is on record, and nothing of a treatment arm exists.
	if pair.extent == Extent::DefaultArmOnly {
		return Ok(PairOutcome::new(
			EXIT_DEFAULT_ARM_ONLY,
			"gate",
			"the gate is GO; this run is limited to the default arm, so no treatment arm was \
			 admitted",
		));
	}

	// The treatment arm: its pins as they are now, and the gate file as it is now.
	let treatment_pins = match verify_pins(&profile.treatment) {
		Ok(pins) => pins,
		Err(why) => {
			return Ok(PairOutcome::new(
				EXIT_TREATMENT_NOT_ADMITTED,
				"treatment",
				format!("{why}; the treatment arm was not admitted"),
			));
		}
	};
	match Sha256Hex::of_file(&gate_path) {
		Ok(on_disk) if &on_disk == go.sha256() => {}
		_ => {
			return Ok(PairOutcome::new(
				EXIT_TREATMENT_NOT_ADMITTED,
				"treatment",
				"gate.json is not the gate that was evaluated; the treatment arm was not admitted",
			));
		}
	}
	let treatment_admission = pair.admit(
		&profile.treatment,
		"B",
		"serial-treatment",
		&treatment_pins,
		Some(&go),
	)?;
	events
		.emit(
			"admitted",
			json!({"arm": "treatment", "label": profile.treatment.label}),
		)
		.map_err(emit_error)?;
	let treatment_dir = treatment_admission.dir.clone();
	let (treatment_exit, treatment_isolation) = match arms.run_arm(
		&ArmCall {
			profile,
			arm: &profile.treatment,
			other: &profile.default,
			role: "treatment",
			letter: "B",
			admission: &treatment_admission,
			runner: pair.runner,
			runner_sha256: &pair.runner_sha256,
		},
		events,
	)? {
		ArmOutcome::Abort(why) => {
			return Ok(PairOutcome::new(EXIT_TREATMENT_ABORT, "treatment", why));
		}
		ArmOutcome::Ended { exit, isolation } => (exit, isolation),
	};
	if treatment_exit != "exit=0" {
		return Ok(PairOutcome::new(
			EXIT_TREATMENT_EXIT,
			"treatment",
			format!("the treatment arm ended with {treatment_exit}"),
		));
	}

	// The decision, from the summaries on disk.
	let default_summary = summary_of(&default_dir);
	let treatment_summary = summary_of(&treatment_dir);
	// The treatment arm's census is read with them: the question's answer does not stand on
	// an arm that left something behind or could not be counted.
	let treatment_cleanup = read_optional(&treatment_dir.join("cleanup.json"));
	let decision = profile.evaluation.decide(
		reader,
		&PairEvidence {
			default_identity: &profile.default.identity,
			treatment_identity: &profile.treatment.identity,
			default_label: &profile.default.label,
			treatment_label: &profile.treatment.label,
			default: &default_summary,
			treatment: &treatment_summary,
			default_isolation: &default_isolation,
			treatment_isolation: &treatment_isolation,
			treatment_cleanup: treatment_cleanup.as_ref(),
			default_admission: default_admission.issued(),
			treatment_admission: treatment_admission.issued(),
			gate_sha256: go.sha256().as_str(),
		},
	);
	write_json_new(&pair.out.join("decision.json"), &decision)
		.map_err(|error| format!("decision.json: {error}"))?;
	events
		.emit(
			"decision",
			json!({"outcome": decision["outcome"], "why": decision["why"]}),
		)
		.map_err(emit_error)?;
	Ok(PairOutcome::new(
		EXIT_COMPLETE,
		"decision",
		format!(
			"both arms released and exited 0; decision {}",
			decision["outcome"]
		),
	))
}

/// Runs the pair into `out`, which must not exist: an evidence directory is never reused.
/// `Err` means the runner refused before it created anything (a guard); every other end is a
/// sealed directory with a receipt in `result.json`.
pub fn run_pair(
	profile: &Profile,
	out: &Path,
	echo_events: bool,
	extent: Extent,
) -> Result<PairOutcome, String> {
	let runner = std::env::current_exe().map_err(|error| format!("this executable: {error}"))?;
	if profile.arm_kind == ArmKind::Stub {
		return run_pair_to(profile, out, echo_events, &runner, &mut StubArms, extent);
	}
	// Host arms: this process must be alone in a delegated scope, which it takes over before
	// anything of the run exists. The scope is the kit.
	let mount = profile
		.host
		.as_ref()
		.and_then(|host| host.roots.as_ref())
		.map_or_else(
			|| crate::sampler::Roots::host().cgroup,
			|roots| roots.cgroup.clone(),
		);
	let scope = crate::cgroup::own_cgroup(&mount)?;
	let kit_cgroup = scope
		.strip_prefix(&mount)
		.map(|relative| format!("/{}", relative.display()))
		.map_err(|_| format!("{} is not under {}", scope.display(), mount.display()))?;
	let tree = Delegated::adopt_scope(crate::cgroup::KernelFs, &scope, std::process::id())?;
	// The runner's own placement, before anything of the run exists.
	if let Some(cpus) = profile
		.host
		.as_ref()
		.and_then(|host| host.runner_cpus.as_deref())
		&& let Err(why) = tree.place_runner(cpus)
	{
		return Err(match tree.close() {
			Ok(()) => why,
			Err(left) => format!("{why}; and {left}"),
		});
	}
	let mut arms = HostArms {
		tree,
		kit_cgroup,
		kit_session: rustix::process::getsid(None)
			.ok()
			.and_then(|session| u32::try_from(session.as_raw_nonzero().get()).ok()),
		uid: rustix::process::getuid().as_raw(),
	};
	let outcome = run_pair_to(profile, out, echo_events, &runner, &mut arms, extent);
	// Every arm removed its own groups and recorded that; the subtree they lived in goes last.
	if let Err(why) = arms.tree.close() {
		use std::io::Write;
		let _ = writeln!(
			std::io::stderr(),
			"nilket-experiment pair: the arms' subtree was not removed: {why}"
		);
	}
	outcome
}

/// Runs the whole pair with the given kind of arms. See `run_pair_to`.
pub fn run_pair_with(
	profile: &Profile,
	out: &Path,
	echo_events: bool,
	runner: &Path,
	arms: &mut dyn ArmHost,
) -> Result<PairOutcome, String> {
	run_pair_to(profile, out, echo_events, runner, arms, Extent::Pair)
}

/// Why the run's directory cannot be sealed, or nothing.
///
/// Three things are honoured independently, and none of them can be cleared by a file that
/// is missing or cannot be read:
/// - **What is on disk.** A record of an arm's working data (see `hostarm`) that does not say
///   the arm's groups were shown quiescent, or that lists something left, refuses the seal
///   wherever it is found, whether or not the arm's block or its admission file is still
///   there. So does a record that cannot be read as one, and so does a subdirectory in an
///   arm's block or a block that cannot be listed.
/// - **What the runner did.** A host arm that this runner admitted (`admitted`, kept in the
///   runner as the admissions were made, not read back from the arm's directory) must have
///   left such a record. Without one it is not known what became of its working data.
/// - A stub arm makes no block and leaves no record, and an arm that was never admitted has
///   no directory: neither has anything on disk to honour and neither is asked for a record.
fn unsealable(out: &Path, arm_kind: ArmKind, admitted: &[String]) -> Vec<String> {
	let mut why = Vec::new();
	for arm in ["A", "B"] {
		let dir = out.join(arm);
		let record_file = dir.join("working-data.json");
		match std::fs::read(&record_file) {
			Ok(bytes) => match serde_json::from_slice::<Value>(&bytes) {
				Ok(record) => {
					if record["quiescent"] != true {
						why.push(format!(
							"{arm}: its groups were not shown empty and removed"
						));
					}
					if record["left"]
						.as_array()
						.is_none_or(|left| !left.is_empty())
					{
						why.push(format!(
							"{arm}: its record lists working data left in the block"
						));
					}
				}
				Err(error) => why.push(format!(
					"{arm}: the record of its working data cannot be read ({error})"
				)),
			},
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
				if arm_kind == ArmKind::Host && admitted.iter().any(|letter| letter == arm) {
					why.push(format!(
						"{arm}: admitted, and no record of its working data"
					));
				}
			}
			Err(error) => why.push(format!(
				"{arm}: the record of its working data cannot be read ({error})"
			)),
		}
		let block = Path::new(arm).join("block");
		match std::fs::read_dir(out.join(&block)) {
			Ok(entries) => {
				for entry in entries {
					match entry.and_then(|entry| Ok((entry.file_type()?, entry.file_name()))) {
						Ok((kind, _)) if !kind.is_dir() => {}
						Ok((_, name)) => why.push(block.join(name).display().to_string()),
						Err(error) => why.push(format!("{} ({error})", block.display())),
					}
				}
			}
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
			Err(error) => why.push(format!("{} ({error})", block.display())),
		}
	}
	why.sort();
	why.dedup();
	why
}

/// Runs the pair with the given kind of arms, as far as `extent` allows; `runner` is this
/// crate's executable, which starts every role and the sampler. See `run_pair`.
pub fn run_pair_to(
	profile: &Profile,
	out: &Path,
	echo_events: bool,
	runner: &Path,
	arms: &mut dyn ArmHost,
	extent: Extent,
) -> Result<PairOutcome, String> {
	// A profile that does not hold together is refused before anything is created.
	profile.check()?;
	std::fs::create_dir(out).map_err(|error| format!("{}: {error}", out.display()))?;
	let out = out
		.canonicalize()
		.map_err(|error| format!("{}: {error}", out.display()))?;
	let pair = Pair {
		profile,
		out: &out,
		runner,
		extent,
		admitted: std::cell::RefCell::new(Vec::new()),
		serial_id: serial_id()?,
		runner_sha256: Sha256Hex::of_file(runner)
			.map_err(|error| format!("{}: {error}", runner.display()))?,
	};
	let mut events =
		Events::create(&out, echo_events).map_err(|error| format!("the progress log: {error}"))?;
	let plan = |arm: &ArmProfile| {
		json!({
			"label": arm.label,
			"expected_secs": arm.expected_secs,
			"wall_cap_secs": arm.wall_cap_secs,
		})
	};
	events
		.emit(
			"entry",
			json!({
				"name": profile.name,
				"pair": pair.labels(),
				"serial_id": pair.serial_id,
				"runner_sha256": pair.runner_sha256.as_str(),
				"timestamps": profile.timestamps,
				"extent": extent.name(),
				"plan": {"default": plan(&profile.default), "treatment": plan(&profile.treatment)},
			}),
		)
		.map_err(|error| format!("the progress log: {error}"))?;

	let outcome = match run_admitted_pair(&pair, &mut events, arms) {
		Ok(outcome) => outcome,
		Err(why) => PairOutcome::new(EXIT_GUARD, "runner", format!("the runner failed: {why}")),
	};
	// Working data that an arm could not take out of its block is never sealed: the receipt
	// says so and the run's directory stays without a seal.
	let unsealable = unsealable(&out, profile.arm_kind, &pair.admitted.borrow());
	let receipt = json!({
		"name": profile.name,
		"pair": pair.labels(),
		"serial_id": pair.serial_id,
		"runner_sha256": pair.runner_sha256.as_str(),
		"timestamps": profile.timestamps,
		"extent": extent.name(),
		// The gate as it was evaluated, when the run reached it.
		"gate": read_optional(&out.join("gate.json")).map(|gate| gate["result"].clone()),
		"launcher_exit": outcome.exit_code,
		"stage": outcome.stage,
		"why": outcome.why,
		"seal": if unsealable.is_empty() {
			json!("sealed")
		} else {
			json!({
				"refused": "an arm's working data is left in its block, or its groups were not \
							shown quiescent",
				"left": unsealable,
			})
		},
	});
	let finish = |events: &mut Events| -> std::io::Result<()> {
		write_json_new(&out.join("result.json"), &receipt)?;
		events.emit("result", receipt.clone())?;
		if !unsealable.is_empty() {
			return events.emit("seal_refused", json!({"left": unsealable}));
		}
		let sealed = evidence::seal(&out)?;
		events.emit("sealed", json!({"sha256": sealed.as_str()}))
	};
	finish(&mut events).map_err(|error| format!("the receipt and seal: {error}"))?;
	Ok(outcome)
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::testdir::TestDir;

	/// The seal decision goes by what the runner admitted and by what is on disk, each on its
	/// own: neither a missing block nor a missing admission file clears a failed record, and
	/// a stub arm or an arm never admitted is asked for nothing.
	#[test]
	fn the_seal_is_refused_on_a_failed_record_whatever_else_is_missing() {
		let dir = TestDir::new("pair-unsealable");
		let out = dir.path();
		let arm = out.join("A");
		std::fs::create_dir_all(&arm).unwrap();
		let record = |text: &str| std::fs::write(arm.join("working-data.json"), text).unwrap();
		let (nobody, a): (Vec<String>, Vec<String>) = (Vec::new(), vec!["A".to_owned()]);
		let none: Vec<String> = Vec::new();
		// Nothing on disk and nothing admitted, of either kind.
		assert_eq!(unsealable(out, ArmKind::Host, &nobody), none);
		// A stub arm the runner admitted leaves no record and is asked for none.
		assert_eq!(unsealable(out, ArmKind::Stub, &a), none);
		// A host arm the runner admitted, with no record: refused, with or without the
		// admission file, which this decision does not read.
		assert_eq!(
			unsealable(out, ArmKind::Host, &a),
			["A: admitted, and no record of its working data"]
		);
		// A failed teardown on record refuses on its own: with no block, with no admission
		// file, and even for a runner that does not remember admitting the arm.
		record(r#"{"quiescent": false, "left": [{"directory": "store"}]}"#);
		let failed = [
			"A: its groups were not shown empty and removed",
			"A: its record lists working data left in the block",
		];
		assert_eq!(unsealable(out, ArmKind::Host, &a), failed);
		assert_eq!(unsealable(out, ArmKind::Host, &nobody), failed);
		assert_eq!(unsealable(out, ArmKind::Stub, &nobody), failed);
		// A record that is not one, and one that cannot be read at all.
		record(r#"{"quiescent": true}"#);
		assert_eq!(
			unsealable(out, ArmKind::Host, &a),
			["A: its record lists working data left in the block"]
		);
		record("not json");
		assert!(
			unsealable(out, ArmKind::Host, &nobody)[0]
				.starts_with("A: the record of its working data cannot be read"),
		);
		// A clean record: sealable without a block; a directory in the block refuses again,
		// whoever admitted the arm.
		record(r#"{"quiescent": true, "left": []}"#);
		assert_eq!(unsealable(out, ArmKind::Host, &a), none);
		std::fs::create_dir_all(arm.join("block/store")).unwrap();
		std::fs::write(arm.join("block/verdict.json"), "{}").unwrap();
		assert_eq!(unsealable(out, ArmKind::Host, &a), ["A/block/store"]);
		assert_eq!(unsealable(out, ArmKind::Stub, &nobody), ["A/block/store"]);
	}

	/// The census of an arm whose process group cannot be counted for certain is not complete,
	/// whichever way it fails; a process that merely exited during the listing changes nothing.
	#[test]
	fn a_census_is_complete_only_when_every_listed_process_was_read() {
		let dir = TestDir::new("pair-census");
		let (arm, root) = (dir.path().join("arm"), dir.path().join("proc"));
		std::fs::create_dir_all(arm.join("tmp")).unwrap();
		let process = |pid: u32, stat: Option<&str>| {
			std::fs::create_dir_all(root.join(pid.to_string())).unwrap();
			if let Some(stat) = stat {
				std::fs::write(root.join(pid.to_string()).join("stat"), stat).unwrap();
			}
		};
		// One of another group, one that exited after it was listed.
		process(201, Some("201 (other) S 1 90 90 0 -1 0\n"));
		process(202, None);
		let clean = census("arm", &arm, 77, &root);
		assert_eq!(
			(
				&clean["processes"],
				&clean["unread_processes"],
				&clean["complete"]
			),
			(&json!(0), &json!(0), &json!(true)),
			"{clean:#}"
		);

		// One that is there and cannot be read: it may be the arm's.
		process(203, Some("torn"));
		let unread = census("arm", &arm, 77, &root);
		assert_eq!(
			(
				&unread["processes"],
				&unread["unread_processes"],
				&unread["complete"]
			),
			(&json!(0), &json!(1), &json!(false)),
			"{unread:#}"
		);
		assert_eq!(unread["sources"]["processes"]["ok"], false);

		// A listing that fails gives no count at all.
		let unlisted = census("arm", &arm, 77, &dir.path().join("absent"));
		assert_eq!(
			(&unlisted["processes"], &unlisted["complete"]),
			(&Value::Null, &json!(false)),
			"{unlisted:#}"
		);
	}
}
