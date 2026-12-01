//! ```text
//! nilket-experiment pair --profile <json> --out <new dir> [--echo-events] [--default-arm-only]   one serial A/B pair
//! nilket-experiment check-profile --profile <json>                          the profile and its pins, nothing started
//! nilket-experiment replay-gate --profile <evaluation json> --evidence <dir>   the gate over sealed evidence
//! nilket-experiment decide --profile <evaluation json> --default <summary> --treatment <summary>
//!                [--isolation-default <json>] [--isolation-treatment <json>] [--gate-sha256 <hex>]
//! nilket-experiment summarize --block <dir> --record <dir> [--compare <summary>]   one arm's facts
//! nilket-experiment status <dir> [--json]                                   progress, from local files
//! nilket-experiment mirror <dir>                                            copy echoed events from stdin
//! nilket-experiment launch --copy <dir> -- <command...>                     run the connection, keep the copy
//! nilket-experiment stub-profile <dir> [--evaluation <kind>]                write a ready stub pair
//! nilket-experiment stub-arm --template <json> [knobs]                      a stub arm (run by `pair`)
//! ```
//!
//! `pair` exits with the launcher exit it records: 0 both arms exited 0 and the decision is
//! written; 2 refused before anything was created; 3 the default arm was not admitted; 4 or 5
//! the default arm aborted or exited nonzero; 6 the gate is STOP; 7 the treatment arm was not
//! admitted; 8 or 9 the treatment arm aborted or exited nonzero. With `--default-arm-only` the
//! run ends after the default arm's gate whatever it says: 6 on its STOP, 10 on its GO, and no
//! treatment arm is admitted.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use nilket_experiment::decide::{self, DecisionInputs};
use nilket_experiment::evidence::unix_ns;
use nilket_experiment::profile::{EvaluationProfile, Profile};
use nilket_experiment::stub::StubArm;
use nilket_experiment::{
	cgroup, helper, interference, json, pair, replay, sampler, status, stub, summarize,
};

const USAGE: &str = "usage: nilket-experiment pair --profile P --out DIR [--echo-events] [--default-arm-only]\n\
                     \x20      nilket-experiment check-profile --profile P\n\
                     \x20      nilket-experiment replay-gate --profile P --evidence DIR\n\
                     \x20      nilket-experiment decide --profile P --default D --treatment T\n\
                     \x20      nilket-experiment summarize --block B --record X [--profile P] [--compare S]\n\
                     \x20      nilket-experiment status DIR [--json]\n\
                     \x20      nilket-experiment mirror DIR\n\
                     \x20      nilket-experiment launch --copy DIR -- COMMAND...\n\
                     \x20      nilket-experiment stub-profile DIR";

/// The value of `--name`, when the flag is present with a value.
fn option<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
	args.windows(2)
		.find(|pair| pair[0] == name)
		.map(|pair| pair[1].as_str())
}

fn required<'a>(args: &'a [String], name: &str) -> Result<&'a str, String> {
	option(args, name).ok_or_else(|| format!("{name} is required\n{USAGE}"))
}

fn run(command: &str, args: &[String]) -> Result<u8, String> {
	match command {
		"pair" => {
			let profile = Profile::load(Path::new(required(args, "--profile")?))?;
			let out = PathBuf::from(required(args, "--out")?);
			let echo = args.iter().any(|arg| arg == "--echo-events");
			let extent = if args.iter().any(|arg| arg == "--default-arm-only") {
				pair::Extent::DefaultArmOnly
			} else {
				pair::Extent::Pair
			};
			let outcome = pair::run_pair(&profile, &out, echo, extent)?;
			note(&format!(
				"nilket-experiment pair: launcher exit {} at {}: {}",
				outcome.exit_code, outcome.stage, outcome.why
			));
			Ok(outcome.exit_code as u8)
		}
		// A staged kit's check: the profile holds together and every pinned file is its pin.
		// Nothing is created and nothing is started.
		"check-profile" => {
			let profile = Profile::load(Path::new(required(args, "--profile")?))?;
			let report = pair::check_pins(&profile);
			println!("{report}");
			Ok(u8::from(report["ok"] != true))
		}
		"replay-gate" => {
			let profile = EvaluationProfile::load(Path::new(required(args, "--profile")?))?;
			let replayed = replay::replay(&profile, Path::new(required(args, "--evidence")?))?;
			println!("{}", replayed.to_json());
			Ok(if replayed.agrees() { 0 } else { 1 })
		}
		// The measured window's ticks of a sealed block, as the isolation reading needs them.
		"measured-ticks" => {
			println!(
				"{}",
				interference::ticks(Path::new(required(args, "--block")?))?
			);
			Ok(0)
		}
		"read-isolation" => {
			let profile = EvaluationProfile::load(Path::new(required(args, "--profile")?))?;
			let lines = |name: &str| -> Result<Vec<serde_json::Value>, String> {
				let path = Path::new(required(args, name)?);
				let text = std::fs::read_to_string(path)
					.map_err(|error| format!("{}: {error}", path.display()))?;
				text.lines()
					.filter(|line| !line.trim().is_empty())
					.map(nilket_experiment::exact::parse)
					.collect::<Result<_, _>>()
					.map_err(|error| format!("{}: {error}", path.display()))
			};
			let text =
				|name: &str| option(args, name).and_then(|path| std::fs::read_to_string(path).ok());
			let samples = lines("--samples")?;
			let ticks = json::read(Path::new(required(args, "--ticks")?))?;
			let journal = match option(args, "--journal") {
				Some(path) if Path::new(path).is_file() => Some(lines("--journal")?),
				_ => None,
			};
			let (snap_start, snap_end) = (text("--snap-start"), text("--snap-end"));
			let sources =
				option(args, "--sources").and_then(|path| json::read_optional(Path::new(path)));
			let reading = interference::read(
				&profile.interference,
				&interference::Inputs {
					samples: &samples,
					ticks: &ticks,
					label: required(args, "--label")?,
					journal: journal.as_deref(),
					snap_start: snap_start.as_deref(),
					snap_end: snap_end.as_deref(),
					sources: sources.as_ref(),
					reader_sha256: required(args, "--reader-sha256")?,
					timestamps: profile.timestamps,
					shape: &profile.shape,
				},
			);
			println!("{reading}");
			let Some(other) = option(args, "--compare") else {
				return Ok(0);
			};
			let mut differences = Vec::new();
			summarize::differences(
				&reading,
				&json::read(Path::new(other))?,
				"",
				&mut differences,
			);
			for difference in &differences {
				eprintln!("nilket-experiment read-isolation: differs: {difference}");
			}
			eprintln!(
				"nilket-experiment read-isolation: {} differences from {other}",
				differences.len()
			);
			Ok(if differences.is_empty() { 0 } else { 1 })
		}
		"summarize" => {
			let block = Path::new(required(args, "--block")?);
			let record = Path::new(required(args, "--record")?);
			let stand_in = args.iter().any(|arg| arg == "--stand-in");
			// The mode is the evaluation profile's when one is given, so a replay uses the
			// mode its evidence was read with.
			let (timestamps, shape) = if let Some(profile) = option(args, "--profile") {
				let profile = EvaluationProfile::load(Path::new(profile))?;
				(profile.timestamps, profile.shape)
			} else if args.iter().any(|arg| arg == "--as-frozen-reader") {
				(
					summarize::Timestamps::AsFrozenReader,
					summarize::Shape::default(),
				)
			} else {
				(summarize::Timestamps::Exact, summarize::Shape::default())
			};
			let summary = summarize::summarize(block, record, stand_in, timestamps, &shape)?;
			println!("{summary}");
			let Some(other) = option(args, "--compare") else {
				return Ok(0);
			};
			let mut differences = Vec::new();
			summarize::differences(
				&summary,
				&json::read(Path::new(other))?,
				"",
				&mut differences,
			);
			for difference in &differences {
				eprintln!("nilket-experiment summarize: differs: {difference}");
			}
			eprintln!(
				"nilket-experiment summarize: {} differences from {other}",
				differences.len()
			);
			Ok(if differences.is_empty() { 0 } else { 1 })
		}
		"decide" => {
			let profile = EvaluationProfile::load(Path::new(required(args, "--profile")?))?;
			let default = json::read(Path::new(required(args, "--default")?))?;
			let treatment = json::read(Path::new(required(args, "--treatment")?))?;
			let isolation = |name: &str| {
				option(args, name).and_then(|path| json::read_optional(Path::new(path)))
			};
			let default_isolation = isolation("--isolation-default");
			let treatment_isolation = isolation("--isolation-treatment");
			let decision = decide::decide(&DecisionInputs {
				gate: &profile.gate,
				decision: &profile.decision,
				default_identity: &profile.default,
				treatment_identity: &profile.treatment,
				default: &default,
				treatment: &treatment,
				default_isolation: default_isolation.as_ref(),
				treatment_isolation: treatment_isolation.as_ref(),
				gate_sha256: option(args, "--gate-sha256"),
				live: None,
			});
			println!("{decision}");
			Ok(0)
		}
		"status" => {
			let dir = args.first().ok_or(USAGE)?;
			let view = status::status(Path::new(dir), unix_ns())?;
			if args.iter().any(|arg| arg == "--json") {
				println!("{}", view.to_json());
			} else {
				print!("{}", view.render());
			}
			Ok(0)
		}
		// The launching side's one command: it runs the connection to the measured host (whose
		// command is `pair --echo-events`), keeps the local copy from what that prints, and
		// ends with the connection's exit, which is the run's launcher exit when the
		// connection lasted. Nothing else is opened to the host.
		"launch" => {
			let split = args.iter().position(|arg| arg == "--").ok_or(USAGE)?;
			let copy = Path::new(required(&args[..split], "--copy")?);
			let (program, rest) = args[split + 1..].split_first().ok_or(USAGE)?;
			let mut connection = std::process::Command::new(program)
				.args(rest)
				.stdin(std::process::Stdio::null())
				.stdout(std::process::Stdio::piped())
				.spawn()
				.map_err(|error| format!("{program}: {error}"))?;
			let output = connection
				.stdout
				.take()
				.ok_or("the connection has no output")?;
			let copied = status::mirror(std::io::BufReader::new(output), copy, |line| {
				note(&format!("nilket-experiment launch: not an event: {line}"));
			});
			let ended = connection
				.wait()
				.map_err(|error| format!("waiting for {program}: {error}"))?;
			let view = status::status(copy, unix_ns());
			let complete = view.as_ref().is_ok_and(|view| view.sealed.is_some());
			note(&match (&copied, complete) {
				(Ok(events), true) => {
					format!("nilket-experiment launch: {events} events copied; the run is sealed")
				}
				(Ok(events), false) => format!(
					"nilket-experiment launch: the connection ended ({ended}) after {events} events and the copy is \
					 not sealed; the run may still be going on the host, and its own log completes \
					 the copy afterwards"
				),
				(Err(why), _) => format!("nilket-experiment launch: the copy stopped: {why}"),
			});
			// 255 is the connection's own failure, as the connection program reports it.
			Ok(ended
				.code()
				.and_then(|code| u8::try_from(code).ok())
				.unwrap_or(255))
		}
		"mirror" => {
			let dir = args.first().ok_or(USAGE)?;
			let copied = status::mirror(std::io::stdin().lock(), Path::new(dir), |line| {
				eprintln!("nilket-experiment mirror: not an event: {line}");
			})?;
			eprintln!("nilket-experiment mirror: {copied} events copied");
			Ok(0)
		}
		"stub-profile" => {
			let dir = Path::new(args.first().ok_or(USAGE)?);
			let runner = std::env::current_exe().map_err(|error| error.to_string())?;
			// The same kit asked either question.
			let profile = match option(args, "--evaluation") {
				None | Some("serial-cache-pair") => stub::stub_profile(dir, &runner)?,
				Some("latency-comparison") => stub::latency_profile(dir, &runner)?,
				Some(other) => {
					return Err(format!("{other:?} is not an evaluation this runner has"));
				}
			};
			let path = dir.join("profile.json");
			stub::write_profile(&profile, &path)?;
			println!("{}", path.display());
			Ok(0)
		}
		// Run by the runner in its own group: the host and role sampler, until its stop file.
		"sample" => {
			let path = Path::new(required(args, "--plan")?);
			let plan: sampler::Plan = serde_json::from_value(json::read(path)?)
				.map_err(|error| format!("{}: {error}", path.display()))?;
			let ended = sampler::run(&plan).map_err(|error| format!("the sampler: {error}"))?;
			eprintln!(
				"nilket-experiment sample: {} samples, stopped by {}",
				ended.samples, ended.stopped_by
			);
			Ok(0)
		}
		// Checks a host's cgroup delegation by taking one bounded process through the whole
		// lifecycle. It must itself run in a delegated scope, which it takes over.
		"check-delegation" => {
			let split = args.iter().position(|arg| arg == "--").ok_or(USAGE)?;
			let (options, program) = (&args[..split], &args[split + 1..]);
			let program: Vec<std::ffi::OsString> = program.iter().map(Into::into).collect();
			let number = |name: &str| -> Result<u64, String> {
				required(options, name)?
					.parse()
					.map_err(|_| format!("{name} is not a number"))
			};
			let runner = std::env::current_exe().map_err(|error| error.to_string())?;
			let scope = cgroup::own_cgroup(Path::new("/sys/fs/cgroup"))?;
			let report = cgroup::check_delegation(
				cgroup::KernelFs,
				&scope,
				std::process::id(),
				&cgroup::DelegationCheck {
					limits: cgroup::Limits {
						memory_max: number("--memory-max")?,
						memory_swap_max: number("--swap-max")?,
						cpuset_cpus: required(options, "--cpus")?.to_owned(),
					},
					runner: &runner,
					program: &program,
					dir: Path::new(required(options, "--dir")?),
					wall_cap: std::time::Duration::from_millis(number("--wall-cap-ms")?),
				},
			);
			println!("{report}");
			Ok(if report["ok"] == true { 0 } else { 1 })
		}
		// Run by `cgroup::run_in_arm`, never by hand: enter the arm's group, then become its
		// program.
		"enter-cgroup" => {
			let split = args.iter().position(|arg| arg == "--").ok_or(USAGE)?;
			let (options, program) = (&args[..split], &args[split + 1..]);
			let program: Vec<std::ffi::OsString> = program.iter().map(Into::into).collect();
			let (code, why) = cgroup::enter_and_exec(
				&cgroup::Entry {
					procs_file: Path::new(required(options, "--procs")?),
					entered: Path::new(required(options, "--entered")?),
					executed: option(options, "--executed").map(Path::new),
					pinned_sha256: option(options, "--sha256"),
					env: &options
						.windows(2)
						.filter(|pair| pair[0] == "--env")
						.map(|pair| {
							pair[1]
								.split_once('=')
								.map(|(name, value)| (name.into(), value.into()))
								.ok_or_else(|| format!("--env {} is not NAME=VALUE", pair[1]))
						})
						.collect::<Result<Vec<(std::ffi::OsString, std::ffi::OsString)>, String>>(
						)?,
				},
				&program,
			);
			eprintln!("nilket-experiment enter-cgroup: {why}");
			Ok(code as u8)
		}
		"stub-arm" => Ok(StubArm::parse(args)?.run()? as u8),
		// A stand-in for an arm's node, driver or evaluator:
		// `helper-role ROLE --block D --plan F [--node-pid P]`.
		"helper-role" => {
			let role = args.first().ok_or(USAGE)?;
			let code = helper::run(
				role,
				Path::new(required(args, "--block")?),
				Path::new(required(args, "--plan")?),
				option(args, "--node-pid")
					.map(|pid| pid.parse().map_err(|_| "--node-pid is not a process id"))
					.transpose()?,
			)?;
			Ok(code as u8)
		}
		_ => Err(USAGE.to_owned()),
	}
}

/// Says something on standard error. The connection that started a run may be gone by the
/// time the run ends, and a message that cannot be written must not change how it ends.
fn note(text: &str) {
	use std::io::Write;
	let _ = writeln!(std::io::stderr(), "{text}");
}

fn main() -> ExitCode {
	let argv: Vec<String> = std::env::args().skip(1).collect();
	let Some((command, args)) = argv.split_first() else {
		eprintln!("{USAGE}");
		return ExitCode::from(2);
	};
	match run(command, args) {
		Ok(code) => ExitCode::from(code),
		Err(error) => {
			note(&format!("nilket-experiment {command}: {error}"));
			ExitCode::from(2)
		}
	}
}
