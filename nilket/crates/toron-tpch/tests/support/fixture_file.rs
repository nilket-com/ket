//! Behaviour fixtures: committed `case<TAB>outcome<TAB>value` files that pin what the
//! code does today (ADR 0748 S0).
//!
//! A fixture declares its file and its complete case list, with each case's expected
//! outcome, before anything is observed. `finish` then fails, in either mode, when the
//! observed cases differ from the declared ones or a case's outcome differs from its
//! declaration.
//!
//! - Normal mode compares every observed line with the committed file under
//!   `tests/fixtures/` and reports every difference.
//! - Capture mode, selected by `NILKET_FIXTURE_CAPTURE_DIR`, writes the observations to
//!   `<root>/<package>/<file>` and never into the source tree. The root must be an
//!   absolute, existing directory outside the checkout.
//!
//! This file is duplicated in each crate that uses it, so no shared test crate enters
//! the workspace.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

pub const CAPTURE_ENV: &str = "NILKET_FIXTURE_CAPTURE_DIR";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
	Ok,
	Refused,
}

impl Outcome {
	fn as_str(self) -> &'static str {
		match self {
			Outcome::Ok => "ok",
			Outcome::Refused => "refused",
		}
	}
}

/// Where a fixture file is read from and written to.
enum Root {
	Committed { file: PathBuf },
	Capture { file: PathBuf },
}

fn resolve(manifest_dir: &str, package: &str, relative: &str) -> Root {
	assert!(
		!relative.starts_with('/') && !relative.contains(".."),
		"fixture path {relative:?} must be relative and stay inside the fixture tree"
	);
	match std::env::var_os(CAPTURE_ENV) {
		None => Root::Committed {
			file: Path::new(manifest_dir)
				.join("tests/fixtures")
				.join(relative),
		},
		Some(root) => {
			let root = PathBuf::from(root);
			assert!(
				root.is_absolute(),
				"{CAPTURE_ENV} must be absolute: {root:?}"
			);
			let root = root
				.canonicalize()
				.unwrap_or_else(|error| panic!("{CAPTURE_ENV} {root:?}: {error}"));
			assert!(root.is_dir(), "{CAPTURE_ENV} must be a directory: {root:?}");
			let checkout = checkout_root(Path::new(manifest_dir));
			assert!(
				!root.starts_with(&checkout),
				"{CAPTURE_ENV} {root:?} is inside the checkout {checkout:?}"
			);
			Root::Capture {
				file: root.join(package).join(relative),
			}
		}
	}
}

/// The nearest ancestor of the manifest directory that holds `.git`.
fn checkout_root(manifest_dir: &Path) -> PathBuf {
	let manifest_dir = manifest_dir
		.canonicalize()
		.unwrap_or_else(|error| panic!("manifest dir {manifest_dir:?}: {error}"));
	manifest_dir
		.ancestors()
		.find(|dir| dir.join(".git").exists())
		.unwrap_or_else(|| panic!("no checkout root above {manifest_dir:?}"))
		.to_path_buf()
}

/// Escape a value so that it is one line with no tab.
fn escape(value: &str) -> String {
	let mut out = String::with_capacity(value.len());
	for ch in value.chars() {
		match ch {
			'\\' => out.push_str("\\\\"),
			'\t' => out.push_str("\\t"),
			'\n' => out.push_str("\\n"),
			'\r' => out.push_str("\\r"),
			_ => out.push(ch),
		}
	}
	out
}

/// Lowercase hex of a byte string.
pub fn hex(bytes: &[u8]) -> String {
	let mut out = String::with_capacity(bytes.len() * 2);
	for byte in bytes {
		write!(out, "{byte:02x}").expect("write to string");
	}
	out
}

pub struct FixtureFile {
	relative: &'static str,
	root: Root,
	declared: BTreeMap<String, Outcome>,
	observed: BTreeMap<String, (Outcome, String)>,
}

impl FixtureFile {
	/// `relative` is the file's path under `tests/fixtures/`. Pass
	/// `env!("CARGO_MANIFEST_DIR")` and `env!("CARGO_PKG_NAME")` from the caller.
	pub fn new(
		manifest_dir: &str,
		package: &str,
		relative: &'static str,
		declared: &[(&str, Outcome)],
	) -> Self {
		let mut cases = BTreeMap::new();
		for (case, outcome) in declared {
			assert!(
				!case.is_empty() && !case.contains(['\t', '\n', '\r']),
				"case name {case:?} must be non-empty and one field"
			);
			assert!(
				cases.insert((*case).to_string(), *outcome).is_none(),
				"case {case:?} is declared twice in {relative}"
			);
		}
		Self {
			relative,
			root: resolve(manifest_dir, package, relative),
			declared: cases,
			observed: BTreeMap::new(),
		}
	}

	/// Record one observation. Recording a case twice panics.
	pub fn record(&mut self, case: &str, outcome: Outcome, value: impl AsRef<str>) {
		let previous = self
			.observed
			.insert(case.to_string(), (outcome, escape(value.as_ref())));
		assert!(
			previous.is_none(),
			"case {case:?} recorded twice in {}",
			self.relative
		);
	}

	/// Record an `Ok` value.
	pub fn ok(&mut self, case: &str, value: impl AsRef<str>) {
		self.record(case, Outcome::Ok, value);
	}

	/// Record a `Refused` value: the error's observed form.
	pub fn refused(&mut self, case: &str, value: impl AsRef<str>) {
		self.record(case, Outcome::Refused, value);
	}

	/// Record a `Result`: `Ok` renders the value, `Err` renders the error.
	pub fn result<T, E>(
		&mut self,
		case: &str,
		result: Result<T, E>,
		ok: impl FnOnce(T) -> String,
		err: impl FnOnce(E) -> String,
	) {
		match result {
			Ok(value) => self.ok(case, ok(value)),
			Err(error) => self.refused(case, err(error)),
		}
	}

	fn render(&self) -> String {
		let mut out = String::new();
		for (case, (outcome, value)) in &self.observed {
			writeln!(out, "{case}\t{}\t{value}", outcome.as_str()).expect("write to string");
		}
		out
	}

	/// Every way the observations differ from the declaration: a declared case not
	/// observed, an observed case not declared, or a case whose outcome differs.
	pub fn declaration_problems(&self) -> Vec<String> {
		let mut problems = Vec::new();
		for case in self.declared.keys() {
			if !self.observed.contains_key(case) {
				problems.push(format!("declared case {case:?} was not observed"));
			}
		}
		for (case, (outcome, value)) in &self.observed {
			match self.declared.get(case) {
				None => problems.push(format!("observed case {case:?} is not declared")),
				Some(expected) if expected != outcome => problems.push(format!(
					"case {case:?} was declared {} but observed {}: {value}",
					expected.as_str(),
					outcome.as_str()
				)),
				Some(_) => {}
			}
		}
		problems
	}

	/// Check the declaration, then compare (normal mode) or write (capture mode).
	pub fn finish(self) {
		let problems = self.declaration_problems();
		assert!(
			problems.is_empty(),
			"fixture {} does not match its declaration:\n{}",
			self.relative,
			problems.join("\n")
		);
		let rendered = self.render();
		match &self.root {
			Root::Capture { file } => {
				let parent = file.parent().expect("capture file has a parent");
				std::fs::create_dir_all(parent)
					.unwrap_or_else(|error| panic!("create {parent:?}: {error}"));
				assert!(!file.exists(), "capture file {file:?} already exists");
				std::fs::write(file, rendered)
					.unwrap_or_else(|error| panic!("write {file:?}: {error}"));
			}
			Root::Committed { file } => {
				let committed = std::fs::read_to_string(file)
					.unwrap_or_else(|error| panic!("read committed fixture {file:?}: {error}"));
				if committed != rendered {
					panic!(
						"fixture {} differs from the committed file {file:?}:\n{}",
						self.relative,
						line_diff(&committed, &rendered)
					);
				}
			}
		}
	}
}

/// Read a fixture produced by another test (for example, a key list). In capture mode
/// it is read from the capture root, which must already hold it; otherwise from the
/// committed file. Returns `(case, outcome, unescaped value)` triples.
pub fn read_fixture(
	manifest_dir: &str,
	package: &str,
	relative: &'static str,
) -> Vec<(String, String, String)> {
	let file = match resolve(manifest_dir, package, relative) {
		Root::Committed { file } | Root::Capture { file } => file,
	};
	let text = std::fs::read_to_string(&file)
		.unwrap_or_else(|error| panic!("read input fixture {file:?}: {error}"));
	text.lines()
		.map(|line| {
			let mut fields = line.splitn(3, '\t');
			let case = fields.next().expect("case field").to_string();
			let outcome = fields
				.next()
				.unwrap_or_else(|| panic!("outcome in {line:?}"));
			let value = fields.next().unwrap_or_else(|| panic!("value in {line:?}"));
			(case, outcome.to_string(), unescape(value))
		})
		.collect()
}

fn unescape(value: &str) -> String {
	let mut out = String::with_capacity(value.len());
	let mut chars = value.chars();
	while let Some(ch) = chars.next() {
		if ch != '\\' {
			out.push(ch);
			continue;
		}
		match chars.next() {
			Some('\\') => out.push('\\'),
			Some('t') => out.push('\t'),
			Some('n') => out.push('\n'),
			Some('r') => out.push('\r'),
			other => panic!("bad escape \\{other:?} in {value:?}"),
		}
	}
	out
}

fn line_diff(committed: &str, observed: &str) -> String {
	let committed: BTreeMap<&str, &str> = committed
		.lines()
		.map(|line| line.split_once('\t').unwrap_or((line, "")))
		.collect();
	let observed: BTreeMap<&str, &str> = observed
		.lines()
		.map(|line| line.split_once('\t').unwrap_or((line, "")))
		.collect();
	let mut out = String::new();
	for (case, value) in &committed {
		match observed.get(case) {
			None => writeln!(out, "- {case}\t{value}"),
			Some(now) if now != value => writeln!(out, "~ {case}\n  was\t{value}\n  now\t{now}"),
			Some(_) => Ok(()),
		}
		.expect("write to string");
	}
	for (case, value) in &observed {
		if !committed.contains_key(case) {
			writeln!(out, "+ {case}\t{value}").expect("write to string");
		}
	}
	out
}

/// The declaration check itself: an omitted, an undeclared and a mis-declared case are
/// each reported. These controls never write a fixture.
#[cfg(test)]
mod declaration_controls {
	use super::{FixtureFile, Outcome};

	fn file(declared: &[(&str, Outcome)]) -> FixtureFile {
		FixtureFile::new(
			env!("CARGO_MANIFEST_DIR"),
			env!("CARGO_PKG_NAME"),
			"declaration_controls/never_written.txt",
			declared,
		)
	}

	#[test]
	fn an_omitted_declared_case_is_reported() {
		let mut fixture = file(&[("kept", Outcome::Ok), ("omitted", Outcome::Ok)]);
		fixture.ok("kept", "1");
		assert_eq!(
			fixture.declaration_problems(),
			vec!["declared case \"omitted\" was not observed".to_string()]
		);
	}

	#[test]
	fn an_undeclared_case_is_reported() {
		let mut fixture = file(&[("kept", Outcome::Ok)]);
		fixture.ok("kept", "1");
		fixture.ok("extra", "2");
		assert_eq!(
			fixture.declaration_problems(),
			vec!["observed case \"extra\" is not declared".to_string()]
		);
	}

	#[test]
	fn a_case_with_another_outcome_is_reported() {
		let mut fixture = file(&[("kept", Outcome::Ok)]);
		fixture.refused("kept", "boom");
		assert_eq!(
			fixture.declaration_problems(),
			vec!["case \"kept\" was declared ok but observed refused: boom".to_string()]
		);
	}
}
