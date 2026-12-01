//! The profile: everything about one experiment that is a parameter, kept apart from the tested
//! runner code. Pins, labels, identities and thresholds live here; the rules that use them live
//! in `gate`, `decide` and `pair`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::digest::Sha256Hex;

/// The run profile's format. Format 2 names the question a pair is asked (`evaluation`).
pub const FORMAT_VERSION: u32 = 2;
/// The format of an evaluation profile, which replays and decides sealed cache-pair evidence.
pub const EVALUATION_FORMAT_VERSION: u32 = 1;

/// What the arms are. A profile that asks for a kind the code does not have does not parse, so
/// nothing can be started through an interface that is not built.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ArmKind {
	/// One command per arm that writes its own summary. For the runner's ordering controls.
	Stub,
	/// An arm of three roles (node, driver, evaluator) that the runner places in cgroups,
	/// samples, records and summarizes itself.
	Host,
}

/// The commands of a host arm's three roles. A word `@name` is the pinned file of that name;
/// inside any word `{block}` is the arm's block directory and `{node_pid}` the process the
/// runner started as the node. Each command's program must be a pinned file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Roles {
	pub node: Vec<String>,
	pub drive: Vec<String>,
	pub evaluate: Vec<String>,
	/// Variables the node's program alone is executed with, beside the environment every role
	/// gets. A value `@name` is the pinned file of that name, and the node must then be found
	/// with that file loaded before the arm is released.
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub node_env: BTreeMap<String, String>,
	/// Inputs the roles read from the block that say nothing the runner knows itself: each is
	/// written into the block, as this JSON, before the node starts. Only a name of the
	/// launcher's own input namespace, `expected-<words>.json`, and not the runner's
	/// `expected-pair.json`: a profile cannot write a file a role signals with (the node's
	/// ready file), a piece of evidence (a verdict, the observations) or a seal.
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	pub block_files: BTreeMap<String, serde_json::Value>,
}

/// Whether a profile may place a file of this name in a block: `expected-<words>.json`, the
/// words lower-case letters, digits and hyphens, and not the runner's own `expected-pair.json`.
pub fn is_block_input_name(name: &str) -> bool {
	name.strip_prefix("expected-")
		.and_then(|rest| rest.strip_suffix(".json"))
		.is_some_and(|words| {
			!words.is_empty()
				&& words != "pair"
				&& words
					.bytes()
					.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
		})
}

/// A role group's placement and limits.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoleLimits {
	/// A CPU list as the kernel writes it back, such as `16` or `17-19`.
	pub cpus: String,
	pub memory_max: u64,
	pub memory_swap_max: u64,
}

/// How the runner asks an arm's node to stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NodeStop {
	/// The termination signal, as the database node expects.
	Sigterm,
	/// A file named `stop` in the block directory, for a helper node.
	StopFile,
}

/// How an isolation reading judges what it saw.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IsolationPolicy {
	/// The serial pair's frozen rules, for replays of its evidence.
	Frozen,
	/// Record background activity; judge measured interference.
	FastDiagnostic,
}

/// What a host arm needs to know about the host, beside the arms themselves.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostProfile {
	/// Where the kernel's files are; the host's own when not given.
	#[serde(default)]
	pub roots: Option<crate::sampler::Roots>,
	/// The device of the file system the arm writes to, as `major:minor`, and the disk under it.
	pub work_dev: String,
	pub block_device: String,
	pub node: RoleLimits,
	pub support: RoleLimits,
	pub sampler: RoleLimits,
	/// The CPUs the runner's own process is kept on while the pair runs, as the kernel writes
	/// the list back: off the node's. Not given, the runner stays where it was started.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub runner_cpus: Option<String>,
	pub sample_interval_ms: u64,
	/// The sampler records thread placement on every this-many-th line; every tenth by default.
	#[serde(default = "every_tenth")]
	pub placement_every_samples: u64,
	pub node_ready_timeout_ms: u64,
	pub node_stop: NodeStop,
	pub node_stop_timeout_ms: u64,
	pub evaluate_cap_ms: u64,
	/// How long a group may take to empty after it is killed.
	pub kill_wait_ms: u64,
	pub interference: crate::interference::InterferenceParams,
	pub isolation_policy: IsolationPolicy,
}

/// How a whole number of more than 17 significant digits (a nanosecond wall-clock time)
/// becomes a double when the reader does arithmetic on it. A profile names the mode, so a
/// later replay of its evidence selects the same one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Timestamps {
	/// The nearest double. For new diagnostics.
	Exact,
	/// As the serial pair's frozen reader took it: rounded to 17 significant digits first. It
	/// can be one double (256 ns) away from the nearest, which moves an interval's shares in
	/// the eighth digit. For replaying that reader's summaries.
	AsFrozenReader,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
	pub format_version: u32,
	pub name: String,
	pub arm_kind: ArmKind,
	pub timestamps: Timestamps,
	/// The run's shape as the readers assume it; the 40-minute diagnostic when not given.
	#[serde(default)]
	pub shape: Shape,
	pub default: ArmProfile,
	pub treatment: ArmProfile,
	/// The question the pair is asked, with its thresholds.
	pub evaluation: Evaluation,
	/// Required for host arms, absent for stub arms.
	#[serde(default)]
	pub host: Option<HostProfile>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArmProfile {
	pub label: String,
	/// Every file the arm executes or reads as an input, by name. `node` is required; a host
	/// arm also pins its `manifest`.
	pub pins: BTreeMap<String, Pin>,
	/// A stub arm's command. An element `@name` is replaced by the pinned file of that name,
	/// and the first element must be one.
	#[serde(default)]
	pub run: Vec<String>,
	/// A host arm's three roles.
	#[serde(default)]
	pub roles: Option<Roles>,
	pub wall_cap_secs: u64,
	/// How long the arm is expected to take, for the progress view only.
	pub expected_secs: u64,
	pub identity: ArmIdentity,
	/// The isolation reading a stub arm reports. A host arm's reading comes from the runner's
	/// own sampler and reader.
	#[serde(default)]
	pub stub_isolation: Option<StubIsolation>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
	pub path: PathBuf,
	pub sha256: String,
}

/// What an arm's sealed summary must say about itself.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArmIdentity {
	pub node_binary_sha256: String,
	pub pair_arm: String,
	/// The storage-index cache budget the arm's node reports. Only the serial cache pair
	/// reads it; a profile of another question does not name one.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache_budget: Option<String>,
	pub manifest_label: String,
	pub manifest_sha256: String,
	pub arm_cpus: Vec<u32>,
	pub block_device: String,
	pub node_memory_max: String,
	pub node_memory_swap_max: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case", tag = "result")]
pub enum StubIsolation {
	Clear,
	Unverified { reason: String },
}

/// What the conditions of the pair's own lifecycle read, whatever question it is asked: which
/// isolation reading is clear and whose reading is accepted, and what a clean census is.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleChecks {
	pub isolation_clear: String,
	/// The identity of the reader whose isolation reading is accepted. `None` means the
	/// runner's own binary, which `pair` fills in.
	#[serde(default)]
	pub isolation_reader_sha256: Option<String>,
	pub census_kind: String,
	/// The census's counts; each must be present and zero.
	pub census_counts: Vec<String>,
	/// How many enumerations the census must report, every one successful.
	pub census_sources: usize,
}

/// The question a pair is asked. Each kind is tested evaluation code in this crate with its
/// own thresholds; a profile selects one. Running a pair (pins, admission, the arms, cleanup,
/// the receipt and the seal) is the same for every kind. What the default arm must show
/// before a treatment arm is worth its start, and what the two arms show together, is the
/// kind's.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Evaluation {
	/// Does a storage-index cache budget remove a node's RSS growth at equal work and
	/// acceptable cost: the ten-condition gate and the frozen paired decision.
	SerialCachePair {
		gate: GateParams,
		decision: DecisionParams,
	},
	/// At equal completed work, is the treatment's latency lower.
	LatencyComparison {
		lifecycle: LifecycleChecks,
		comparison: crate::latency::LatencyParams,
	},
}

/// The stop-before-treatment gate's thresholds and the names it matches.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateParams {
	pub rss_predicate: String,
	pub rss_ratio_limit: f64,
	pub margin_min_kib: f64,
	pub payload_delta_min_kib: f64,
	pub payload_late_min_kib: f64,
	pub window_min_samples: f64,
	pub coverage_min_fraction: f64,
	pub max_non_advancing_ticks: f64,
	pub isolation_clear: String,
	/// The identity of the interference reader whose reading is accepted. `None` means the
	/// runner's own binary, which `pair` fills in.
	pub isolation_reader_sha256: Option<String>,
	pub census_kind: String,
	/// The census's counts; each must be present and zero.
	pub census_counts: Vec<String>,
	/// How many enumerations the census must report, every one successful.
	pub census_sources: usize,
	pub screens: ScreenParams,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScreenParams {
	pub foreign_cpu_mean_max_cores: f64,
	pub foreign_cpu_run_cores: f64,
	pub foreign_cpu_run_intervals: usize,
	pub host_memory_full_fraction: f64,
	pub host_memory_full_intervals_max_fraction: f64,
}

/// The paired decision's thresholds.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionParams {
	pub tolerance_kib: f64,
	pub treatment_payload_late_max_kib: f64,
	pub payload_between_arms_min_kib: f64,
	pub rows_within_fraction: f64,
	pub generation_within_fraction: f64,
	pub large_windows_max_difference: f64,
	pub rows_pruned_within_fraction: f64,
	pub rewritten_within_fraction: f64,
	pub cost_rate_min: f64,
	pub cost_p99_max_ratio: f64,
	pub cost_median_max_ratio: f64,
	pub cost_memory_peak_max_ratio: f64,
}

/// What evaluating sealed evidence needs: the thresholds and both arms' identities, and no
/// pins on disk. A gate replay reads `gate` and `default`; a decision reads all of it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvaluationProfile {
	pub format_version: u32,
	pub name: String,
	pub timestamps: Timestamps,
	#[serde(default)]
	pub shape: Shape,
	pub gate: GateParams,
	pub decision: DecisionParams,
	/// The measured host's device mapping and known foreign work, for the isolation reading.
	pub interference: crate::interference::InterferenceParams,
	pub default: ArmIdentity,
	pub treatment: ArmIdentity,
}

impl GateParams {
	/// The part of these thresholds that the pair's own lifecycle reads.
	pub fn lifecycle(&self) -> LifecycleChecks {
		LifecycleChecks {
			isolation_clear: self.isolation_clear.clone(),
			isolation_reader_sha256: self.isolation_reader_sha256.clone(),
			census_kind: self.census_kind.clone(),
			census_counts: self.census_counts.clone(),
			census_sources: self.census_sources,
		}
	}
}

impl Profile {
	pub fn load(path: &Path) -> Result<Self, String> {
		let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
		let profile: Self = serde_json::from_slice(&bytes)
			.map_err(|error| format!("{}: {error}", path.display()))?;
		profile.check()?;
		Ok(profile)
	}

	/// The profile holds together: its format, its arms, the identity its question reads.
	pub fn check(&self) -> Result<(), String> {
		if self.format_version != FORMAT_VERSION {
			return Err(format!(
				"profile format {} is not this runner's format {FORMAT_VERSION}",
				self.format_version
			));
		}
		// Each question names the identity it reads and no other.
		for (role, arm) in [("default", &self.default), ("treatment", &self.treatment)] {
			match (&self.evaluation, &arm.identity.cache_budget) {
				(Evaluation::SerialCachePair { .. }, None) => {
					return Err(format!(
						"{role} arm: the serial cache pair needs the arm's cache budget"
					));
				}
				(Evaluation::LatencyComparison { .. }, Some(_)) => {
					return Err(format!(
						"{role} arm: the latency comparison reads no cache budget, and the profile names one"
					));
				}
				_ => {}
			}
		}
		if self.default.label == self.treatment.label {
			return Err("the two arms share one label".to_owned());
		}
		for (role, arm) in [("default", &self.default), ("treatment", &self.treatment)] {
			arm.check(self.arm_kind)
				.map_err(|error| format!("{role} arm: {error}"))?;
		}
		match (self.arm_kind, &self.host) {
			(ArmKind::Host, None) => Err("host arms need the profile's host section".to_owned()),
			(ArmKind::Stub, Some(_)) => Err("stub arms take no host section".to_owned()),
			_ => Ok(()),
		}
	}
}

impl ArmProfile {
	fn check(&self, kind: ArmKind) -> Result<(), String> {
		if self.label.is_empty() || self.label.contains(['/', '\0']) || self.label.starts_with('.')
		{
			return Err(format!("label {:?} is not a plain name", self.label));
		}
		for (name, pin) in &self.pins {
			Sha256Hex::parse(&pin.sha256).map_err(|error| format!("pin {name}: {error}"))?;
			if !pin.path.is_absolute() {
				return Err(format!(
					"pin {name}: {} is not absolute",
					pin.path.display()
				));
			}
		}
		let node = self
			.pins
			.get("node")
			.ok_or_else(|| "no pin named node".to_owned())?;
		if node.sha256 != self.identity.node_binary_sha256 {
			return Err("identity.node_binary_sha256 is not the node pin".to_owned());
		}
		let pinned_command = |what: &str, command: &[String]| {
			let first = command
				.first()
				.ok_or_else(|| format!("empty {what} command"))?;
			if !first.starts_with('@') {
				return Err(format!("the {what} command's program is not a pinned file"));
			}
			match command
				.iter()
				.filter_map(|word| word.strip_prefix('@'))
				.find(|name| !self.pins.contains_key(*name))
			{
				Some(name) => Err(format!(
					"the {what} command names an unpinned file {name:?}"
				)),
				None => Ok(()),
			}
		};
		match (kind, &self.roles) {
			(ArmKind::Stub, None) if self.stub_isolation.is_none() => {
				Err("a stub arm needs its stub isolation reading".to_owned())
			}
			(ArmKind::Stub, None) => pinned_command("run", &self.run),
			(ArmKind::Stub, Some(_)) => Err("a stub arm has no roles".to_owned()),
			(ArmKind::Host, None) => Err("a host arm needs its roles".to_owned()),
			(ArmKind::Host, Some(roles)) => {
				if !self.run.is_empty() {
					return Err("a host arm has roles, not a run command".to_owned());
				}
				let manifest = self.pins.get("manifest").ok_or("no pin named manifest")?;
				if manifest.sha256 != self.identity.manifest_sha256 {
					return Err("identity.manifest_sha256 is not the manifest pin".to_owned());
				}
				pinned_command("node", &roles.node)?;
				pinned_command("drive", &roles.drive)?;
				pinned_command("evaluate", &roles.evaluate)?;
				// Only the driver is started after the node's process is known to the roles.
				if [&roles.node, &roles.evaluate]
					.iter()
					.any(|command| command.iter().any(|word| word.contains("{node_pid}")))
				{
					return Err("only the drive command can name {node_pid}".to_owned());
				}
				for (name, value) in &roles.node_env {
					let plain = !name.is_empty()
						&& name
							.bytes()
							.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
						&& !name.as_bytes()[0].is_ascii_digit();
					if !plain {
						return Err(format!("node_env: {name:?} is not a variable's name"));
					}
					if ["PATH", "TMPDIR"].contains(&name.as_str()) {
						return Err(format!("node_env: {name} is set by the runner"));
					}
					if let Some(pin) = value.strip_prefix('@')
						&& !self.pins.contains_key(pin)
					{
						return Err(format!("node_env: {name} names an unpinned file {pin:?}"));
					}
				}
				for name in roles.block_files.keys() {
					if !is_block_input_name(name) {
						return Err(format!(
							"block_files: {name:?} is not an input a profile can place in a \
							 block (expected-<words>.json, and not expected-pair.json)"
						));
					}
				}
				Ok(())
			}
		}
	}

	/// A command with each `@name` replaced by its pinned path and, inside any other word,
	/// `{block}` by the block directory.
	pub fn resolve(&self, command: &[String], block: Option<&Path>) -> Vec<PathBuf> {
		command
			.iter()
			.map(|word| match (word.strip_prefix('@'), block) {
				(Some(name), _) => self.pins[name].path.clone(),
				(None, Some(block)) if word == "{block}" => block.to_owned(),
				(None, Some(block)) if word.contains("{block}") => {
					PathBuf::from(word.replace("{block}", &block.display().to_string()))
				}
				_ => PathBuf::from(word),
			})
			.collect()
	}

	/// The stub arm's command with each `@name` replaced by its pinned path.
	pub fn command(&self) -> Vec<PathBuf> {
		self.resolve(&self.run, None)
	}
}

impl EvaluationProfile {
	pub fn load(path: &Path) -> Result<Self, String> {
		let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
		let profile: Self = serde_json::from_slice(&bytes)
			.map_err(|error| format!("{}: {error}", path.display()))?;
		if profile.format_version != EVALUATION_FORMAT_VERSION {
			return Err(format!(
				"gate profile format {} is not this runner's format {EVALUATION_FORMAT_VERSION}",
				profile.format_version
			));
		}
		if profile.default.cache_budget.is_none() || profile.treatment.cache_budget.is_none() {
			return Err(format!(
				"{}: the serial cache pair needs each arm's cache budget",
				path.display()
			));
		}
		Ok(profile)
	}
}

/// The shape of a run that the readers assume: how far apart the node's ticks are, where the
/// measured interval starts, and where the tier cycles fall. The default is the 40-minute
/// small-node diagnostic the frozen readers were written for; a shorter profile states its own.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Shape {
	/// The time between two ticks of the node, in nanoseconds.
	pub tick_ns: f64,
	/// A sample stands for a tick when it is the last one at or before it and no older than this.
	pub sample_proximity_ns: f64,
	/// Two samples make an interval only when they are at least this far apart.
	pub min_interval_ns: f64,
	/// The ticks before the measured interval.
	pub warmup_ticks: f64,
	/// A tier cycle starts every this many ticks and ends this many ticks after its start.
	pub cycle_period_ticks: f64,
	pub cycle_length_ticks: f64,
	/// The first and the last tick at which a counted cycle starts.
	pub first_cycle_tick: f64,
	pub last_cycle_tick: f64,
	/// How many cycles the measured interval must hold, and how many of them must be large.
	pub cycles: usize,
	pub large_cycle_rows: f64,
	pub large_cycles_min: usize,
	pub large_cycles_max: usize,
	/// How many cycles at each end are reported separately (inside the two RSS windows).
	pub edge_cycles: usize,
}

impl Default for Shape {
	fn default() -> Self {
		Self {
			tick_ns: 10_000_000_000.0,
			sample_proximity_ns: 2_000_000_000.0,
			min_interval_ns: 5_000_000_000.0,
			warmup_ticks: 60.0,
			cycle_period_ticks: 10.0,
			cycle_length_ticks: 3.0,
			first_cycle_tick: 60.0,
			last_cycle_tick: 230.0,
			cycles: 18,
			large_cycle_rows: 15000.0,
			large_cycles_min: 5,
			large_cycles_max: 9,
			edge_cycles: 3,
		}
	}
}

impl Shape {
	/// The start ticks of the first or the last `edge_cycles` cycles.
	pub fn edge_cycle_starts(&self, first: bool) -> Vec<f64> {
		(0..self.edge_cycles)
			.map(|k| {
				let offset = k as f64 * self.cycle_period_ticks;
				if first {
					self.first_cycle_tick + offset
				} else {
					self.last_cycle_tick - offset
				}
			})
			.collect()
	}
}

fn every_tenth() -> u64 {
	10
}
