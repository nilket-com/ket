//! What a run leaves behind: files that are written once, an append-only progress log, and a
//! seal over the files.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

use crate::digest::Sha256Hex;

pub const EVENTS_FILE: &str = "events.jsonl";
pub const SEAL_FILE: &str = "SHA256SUMS";

pub fn unix_ns() -> u64 {
	let elapsed = SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.unwrap_or_default();
	u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
}

/// Writes a file that must not exist yet, and syncs it. Evidence is never overwritten.
pub fn write_new(path: &Path, bytes: &[u8]) -> io::Result<()> {
	let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
	file.write_all(bytes)?;
	file.sync_all()
}

pub fn json_line(value: &Value) -> Vec<u8> {
	let mut bytes = value.to_string().into_bytes();
	bytes.push(b'\n');
	bytes
}

pub fn write_json_new(path: &Path, value: &Value) -> io::Result<()> {
	write_new(path, &json_line(value))
}

/// The run's progress log: one JSON object per line, numbered from 1, each line synced before
/// the step it reports is built on. With `echo`, every line also goes to standard output so
/// the launching side can keep a copy (`mirror`); a closed pipe there never stops the run.
pub struct Events {
	file: File,
	seq: u64,
	echo: bool,
}

impl Events {
	pub fn create(dir: &Path, echo: bool) -> io::Result<Self> {
		let file = OpenOptions::new()
			.append(true)
			.create_new(true)
			.open(dir.join(EVENTS_FILE))?;
		Ok(Self { file, seq: 0, echo })
	}

	pub fn emit(&mut self, event: &str, fields: Value) -> io::Result<()> {
		self.seq += 1;
		let mut line = Map::new();
		line.insert("seq".to_owned(), Value::from(self.seq));
		line.insert("unix_ns".to_owned(), Value::from(unix_ns()));
		line.insert("event".to_owned(), Value::from(event));
		if let Value::Object(fields) = fields {
			line.extend(fields);
		}
		let bytes = json_line(&Value::Object(line));
		self.file.write_all(&bytes)?;
		self.file.sync_data()?;
		if self.echo {
			let mut out = io::stdout().lock();
			let _ = out.write_all(&bytes).and_then(|()| out.flush());
		}
		Ok(())
	}
}

/// The progress log's complete lines. A torn last line (a copy caught mid-write) is left out.
pub fn read_events(dir: &Path) -> Result<Vec<Value>, String> {
	let path = dir.join(EVENTS_FILE);
	let text =
		std::fs::read_to_string(&path).map_err(|error| format!("{}: {error}", path.display()))?;
	let mut events = Vec::new();
	for (index, line) in text.split_inclusive('\n').enumerate() {
		if !line.ends_with('\n') {
			break;
		}
		let event: Value = serde_json::from_str(line)
			.map_err(|error| format!("{} line {}: {error}", path.display(), index + 1))?;
		events.push(event);
	}
	Ok(events)
}

fn files_below(dir: &Path, prefix: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
	for entry in std::fs::read_dir(dir)? {
		let entry = entry?;
		let relative = prefix.join(entry.file_name());
		let kind = entry.file_type()?;
		if kind.is_dir() {
			files_below(&entry.path(), &relative, out)?;
		} else if kind.is_file() {
			out.push(relative);
		} else {
			return Err(io::Error::other(format!(
				"{} is neither a file nor a directory",
				entry.path().display()
			)));
		}
	}
	Ok(())
}

/// Seals every file below `dir` except the progress log and the seal itself, in the
/// `sha256sum` format, and returns the seal's own digest.
pub fn seal(dir: &Path) -> io::Result<Sha256Hex> {
	let mut files = Vec::new();
	files_below(dir, Path::new(""), &mut files)?;
	files.retain(|path| path != Path::new(EVENTS_FILE) && path != Path::new(SEAL_FILE));
	files.sort();
	let mut sums = String::new();
	for file in &files {
		let digest = Sha256Hex::of_file(&dir.join(file))?;
		sums.push_str(&format!("{digest}  {}\n", file.display()));
	}
	write_new(&dir.join(SEAL_FILE), sums.as_bytes())?;
	Ok(Sha256Hex::of_bytes(sums.as_bytes()))
}

/// Checks a seal: every listed file has its digest and no unlisted file is present.
pub fn verify_seal(dir: &Path) -> Result<Sha256Hex, String> {
	let seal_path = dir.join(SEAL_FILE);
	let sums = std::fs::read_to_string(&seal_path)
		.map_err(|error| format!("{}: {error}", seal_path.display()))?;
	let mut listed = Vec::new();
	for line in sums.lines() {
		let (digest, name) = line
			.split_once("  ")
			.ok_or_else(|| format!("malformed seal line {line:?}"))?;
		let actual = Sha256Hex::of_file(&dir.join(name))
			.map_err(|error| format!("sealed file {name}: {error}"))?;
		if actual.as_str() != digest {
			return Err(format!("sealed file {name} has changed"));
		}
		listed.push(PathBuf::from(name));
	}
	let mut present = Vec::new();
	files_below(dir, Path::new(""), &mut present).map_err(|error| error.to_string())?;
	present.retain(|path| path != Path::new(EVENTS_FILE) && path != Path::new(SEAL_FILE));
	present.sort();
	listed.sort();
	if present != listed {
		return Err("the sealed directory holds files the seal does not list".to_owned());
	}
	Ok(Sha256Hex::of_bytes(sums.as_bytes()))
}

#[cfg(test)]
mod tests {
	use serde_json::json;

	use super::*;
	use crate::testdir::TestDir;

	#[test]
	fn a_seal_verifies_until_a_file_changes_or_appears() {
		let dir = TestDir::new("seal");
		std::fs::create_dir(dir.path().join("A")).unwrap();
		write_new(&dir.path().join("A/summary.json"), b"{}\n").unwrap();
		write_new(&dir.path().join("gate.json"), b"{}\n").unwrap();
		let sealed = seal(dir.path()).unwrap();
		assert_eq!(verify_seal(dir.path()).unwrap(), sealed);

		std::fs::write(dir.path().join("extra.json"), b"{}").unwrap();
		assert!(
			verify_seal(dir.path())
				.unwrap_err()
				.contains("does not list")
		);
		std::fs::remove_file(dir.path().join("extra.json")).unwrap();

		std::fs::write(dir.path().join("gate.json"), b"{\"result\":\"GO\"}\n").unwrap();
		assert!(
			verify_seal(dir.path())
				.unwrap_err()
				.contains("gate.json has changed")
		);
	}

	#[test]
	fn the_progress_log_numbers_its_lines_and_drops_a_torn_tail() {
		let dir = TestDir::new("events");
		let mut events = Events::create(dir.path(), false).unwrap();
		events.emit("entry", json!({"name": "pair"})).unwrap();
		events.emit("admitted", json!({"arm": "A"})).unwrap();
		drop(events);
		let mut file = OpenOptions::new()
			.append(true)
			.open(dir.path().join(EVENTS_FILE))
			.unwrap();
		file.write_all(b"{\"seq\":3,\"eve").unwrap();
		let read = read_events(dir.path()).unwrap();
		assert_eq!(read.len(), 2);
		assert_eq!(read[1]["seq"], 2);
		assert_eq!(read[1]["arm"], "A");
	}
}
