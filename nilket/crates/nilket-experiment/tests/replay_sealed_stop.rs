//! The gate replayed over the sealed inputs of a real serial pair that stopped on isolation
//! alone, and single breaks of those inputs as the gate's negative controls.

use std::path::{Path, PathBuf};

use nilket_experiment::gate::{self, CONDITION_NAMES};
use nilket_experiment::json::read;
use nilket_experiment::profile::EvaluationProfile;
use nilket_experiment::replay::{Replay, replay};
use nilket_experiment::stub::{CLEAR, set_path};
use nilket_experiment::testdir::TestDir;
use serde_json::{Value, json};

fn crate_dir() -> PathBuf {
	PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn profile() -> EvaluationProfile {
	EvaluationProfile::load(&crate_dir().join("profiles/serial-cache-pair.evaluation.json"))
		.unwrap()
}

fn sealed() -> PathBuf {
	crate_dir().join("tests/fixtures/sealed-stop-isolation")
}

/// A copy of the sealed inputs that a test may break.
fn copy_of_sealed(name: &str) -> TestDir {
	let dir = TestDir::new(name);
	std::fs::create_dir(dir.path().join("barrier")).unwrap();
	for entry in std::fs::read_dir(sealed())
		.unwrap()
		.chain(std::fs::read_dir(sealed().join("barrier")).unwrap())
	{
		let path = entry.unwrap().path();
		if path.is_file() {
			let relative = path.strip_prefix(sealed()).unwrap();
			std::fs::copy(&path, dir.path().join(relative)).unwrap();
		}
	}
	dir
}

fn edit(dir: &Path, file: &str, path: &str, value: Value) {
	let mut json = read(&dir.join(file)).unwrap();
	set_path(&mut json, path, value);
	std::fs::write(dir.join(file), json.to_string()).unwrap();
}

/// The sealed inputs with the one failed condition repaired: a clear isolation read.
fn copy_with_clear_isolation(name: &str) -> TestDir {
	let dir = copy_of_sealed(name);
	edit(dir.path(), "isolation.json", "result", json!(CLEAR));
	edit(dir.path(), "isolation.json", "reasons", json!([]));
	dir
}

fn failing(replayed: &Replay) -> Vec<&'static str> {
	replayed.report.failing()
}

#[test]
fn the_sealed_stop_replays_as_stop_on_isolation_alone() {
	let replayed = replay(&profile(), &sealed()).unwrap();
	assert_eq!(replayed.recorded_result, "STOP");
	assert_eq!(failing(&replayed), ["isolation"]);
	assert!(replayed.agrees(), "{}", replayed.to_json());
	let names: Vec<&str> = replayed
		.conditions
		.iter()
		.map(|(name, _, _)| *name)
		.collect();
	assert_eq!(names, CONDITION_NAMES);
	for (name, recorded, replayed_pass) in &replayed.conditions {
		assert_eq!(*recorded, Some(*replayed_pass), "{name}");
	}
	let detail = replayed.report.value()["conditions"]["isolation"]["detail"]
		.as_str()
		.unwrap();
	assert!(detail.contains("ket-jobs"), "{detail}");
}

#[test]
fn the_same_inputs_with_a_clear_isolation_read_are_go() {
	let dir = copy_with_clear_isolation("clear");
	let replayed = replay(&profile(), dir.path()).unwrap();
	assert!(replayed.report.go(), "{:?}", failing(&replayed));
	assert!(
		!replayed.agrees(),
		"a GO cannot agree with the recorded STOP"
	);
}

#[test]
fn a_stop_or_a_differing_recheck_never_authorizes_the_treatment_arm() {
	let stop = replay(&profile(), &sealed()).unwrap().report;
	let error = gate::authorize(&stop, &stop).unwrap_err();
	assert!(error.contains("STOP"), "{error}");

	let dir = copy_with_clear_isolation("authorize");
	let go = replay(&profile(), dir.path()).unwrap().report;
	let error = gate::authorize(&go, &stop).unwrap_err();
	assert!(error.contains("not identical"), "{error}");
	let token = gate::authorize(&go, &go).unwrap();
	assert_eq!(token.sha256().as_str().len(), 64);
}

/// One break of the otherwise-GO inputs, and the conditions that must fail for it.
fn broken(name: &str, breakage: impl FnOnce(&Path)) -> Vec<&'static str> {
	let dir = copy_with_clear_isolation(name);
	breakage(dir.path());
	failing(&replay(&profile(), dir.path()).unwrap())
}

#[test]
fn a_missing_margin_fails_its_conditions_instead_of_reading_as_zero() {
	let failed = broken("margin", |dir| {
		let mut summary = read(&dir.join("summary.json")).unwrap();
		summary.as_object_mut().unwrap().remove("m_kib");
		std::fs::write(dir.join("summary.json"), summary.to_string()).unwrap();
	});
	assert_eq!(failed, ["G1_valid", "G5_margin"]);
}

#[test]
fn a_failed_predicate_other_than_rss_fails_validity() {
	let failed = broken("predicate", |dir| {
		edit(
			dir,
			"summary.json",
			"failed_predicates",
			json!(["rss median last/first window < limit", "rate floor"]),
		);
	});
	assert_eq!(failed, ["G1_valid"]);
}

#[test]
fn a_summary_of_another_node_binary_fails_identity() {
	let failed = broken("identity", |dir| {
		edit(
			dir,
			"summary.json",
			"node_binary_sha256",
			json!("0".repeat(64)),
		);
	});
	assert_eq!(failed, ["identity"]);
}

#[test]
fn an_abort_marker_or_another_serial_id_fails_integrity() {
	let failed = broken("abort", |dir| {
		std::fs::write(dir.join("barrier/abort"), b"").unwrap()
	});
	assert_eq!(failed, ["integrity"]);
	let failed = broken("serial", |dir| {
		edit(dir, "barrier/admitted.json", "serial_id", json!("another"));
	});
	assert_eq!(failed, ["integrity"]);
}

#[test]
fn a_census_enumeration_that_failed_is_not_a_clean_census() {
	let failed = broken("census", |dir| {
		edit(dir, "cleanup.json", "sources.units.ok", json!(false));
	});
	assert_eq!(failed, ["cleanup"]);
	let failed = broken("census-missing", |dir| {
		std::fs::remove_file(dir.join("cleanup.json")).unwrap();
	});
	assert_eq!(failed, ["cleanup"]);
}

#[test]
fn an_isolation_read_by_another_reader_is_not_accepted() {
	let failed = broken("reader", |dir| {
		edit(
			dir,
			"isolation.json",
			"reader_sha256",
			json!("f".repeat(64)),
		);
	});
	assert_eq!(failed, ["isolation"]);
}

#[test]
fn three_consecutive_intervals_of_foreign_cpu_fire_the_screen() {
	let failed = broken("screen", |dir| {
		let mut summary = read(&dir.join("summary.json")).unwrap();
		let intervals = summary["pair"]["contention"]["per_interval"]
			.as_array_mut()
			.unwrap();
		for interval in &mut intervals[40..43] {
			interval["foreign_cores"] = json!(0.75);
		}
		std::fs::write(dir.join("summary.json"), summary.to_string()).unwrap();
	});
	assert_eq!(failed, ["screens"]);
}

/// The whole sealed directory of the run, when it is at hand (it is kept outside the
/// repository): `NILKET_EXPERIMENT_SEALED_STOP_DIR=<dir>`.
#[test]
fn the_full_sealed_directory_replays_the_same_way_when_present() {
	let Ok(dir) = std::env::var("NILKET_EXPERIMENT_SEALED_STOP_DIR") else {
		eprintln!(
			"NILKET_EXPERIMENT_SEALED_STOP_DIR is not set; the reduced fixture covers the replay"
		);
		return;
	};
	let replayed = replay(&profile(), Path::new(&dir)).unwrap();
	assert!(replayed.agrees(), "{}", replayed.to_json());
	assert_eq!(failing(&replayed), ["isolation"]);
}

/// The measured host's log root as the checked-in files write it.
const HOST_ROOT_PLACEHOLDER: &str = "/measured-host/logs";

/// Each checked-in file and the file of the sealed result it is, with the sha256 of that
/// origin.
const ORIGINS: [(&str, &str, &str); 7] = [
	(
		"gate.json",
		"launch/gate.json",
		"6d8473000b9a434cb19ac7f819a238f51dc3d24c76413a88de42f481df2d9a76",
	),
	(
		"summary.json",
		"summary-A.json",
		"633af763e1b5e982f5f35d00e5de31e44a6e3486daa2d0649ff33d86bdbea334",
	),
	(
		"cleanup.json",
		"launch/cleanup-A.json",
		"2fe1621d55c5ba85e273ed6936bb08721b94cae748da9d76fa125a82ab71d194",
	),
	(
		"barrier/admitted.json",
		"barrier-A/admitted.json",
		"17652bba3bdb57c8a360f7e66ef869521c9c88f722995d110cedf78e1ed0e9d9",
	),
	(
		"barrier/release",
		"barrier-A/release",
		"04d95304e50a6c9762ecb15cd4b4832e19e0392737d8714d684598740e860eca",
	),
	(
		"barrier/20261201snw-bigfoot-pd.started",
		"barrier-A/20261201snw-bigfoot-pd.started",
		"c263e0d90af23a054bf3475889f7353b171b2c68addbd81a5e2f5c3dbc6d7cf7",
	),
	(
		"arm.exit",
		"launch/A.20261201snw-bigfoot-pd.exit",
		"19eaf43821a7660ec323a87c8457bf74823beb296c39f5e01aa8a683aa50f061",
	),
];

/// No checked-in file names a path of the host it came from.
#[test]
fn the_checked_in_inputs_carry_no_host_path() {
	let mut files = vec![sealed().join("SOURCE.md")];
	for dir in [sealed(), sealed().join("barrier")] {
		files.extend(
			std::fs::read_dir(dir)
				.unwrap()
				.map(|entry| entry.unwrap().path())
				.filter(|path| path.is_file()),
		);
	}
	assert!(files.len() >= 11, "{files:?}");
	for file in files {
		let text = std::fs::read_to_string(&file).unwrap();
		assert!(!text.contains("/home/"), "{}", file.display());
	}
}

/// With the sealed result at hand (it is kept outside the repository), every checked-in file
/// is its origin with the host's log root written as the placeholder, and nothing else:
/// `NILKET_EXPERIMENT_SEALED_STOP_ORIGIN=<the result directory>` and
/// `NILKET_EXPERIMENT_SEALED_STOP_HOST_ROOT=<that root on the measured host>`.
#[test]
fn the_checked_in_inputs_are_their_sealed_origins_with_the_host_root_replaced_when_present() {
	let (Ok(origin), Ok(root)) = (
		std::env::var("NILKET_EXPERIMENT_SEALED_STOP_ORIGIN"),
		std::env::var("NILKET_EXPERIMENT_SEALED_STOP_HOST_ROOT"),
	) else {
		eprintln!(
			"NILKET_EXPERIMENT_SEALED_STOP_ORIGIN and _HOST_ROOT are not set; the checked-in \
			 inputs were not compared with their origins"
		);
		return;
	};
	let origin = Path::new(&origin);
	for (here, there, sha256) in ORIGINS {
		let original = std::fs::read(origin.join(there)).unwrap();
		let digest = nilket_experiment::digest::Sha256Hex::of_bytes(&original);
		assert_eq!(digest.as_str(), sha256, "{there}");
		let normalized = String::from_utf8(original)
			.unwrap()
			.replace(&root, HOST_ROOT_PLACEHOLDER);
		assert_eq!(
			std::fs::read_to_string(sealed().join(here)).unwrap(),
			normalized,
			"{here}"
		);
	}
	// The isolation read is reduced to the fields the gate reads.
	let full = read(&origin.join("launch/isolation-A.json")).unwrap();
	let reduced: Value = ["result", "adequate", "label", "reader_sha256", "reasons"]
		.into_iter()
		.map(|field| (field.to_owned(), full[field].clone()))
		.collect::<serde_json::Map<_, _>>()
		.into();
	assert_eq!(read(&sealed().join("isolation.json")).unwrap(), reduced);
	// The barrier the block recorded, with the same replacement.
	let recorded = read(&origin.join("sealed-inputs/block/expected-pair.json")).unwrap();
	assert_eq!(
		read(&sealed().join("expected-pair.json")).unwrap()["pair_barrier"],
		recorded["pair_barrier"]
			.as_str()
			.unwrap()
			.replace(&root, HOST_ROOT_PLACEHOLDER)
	);
}
