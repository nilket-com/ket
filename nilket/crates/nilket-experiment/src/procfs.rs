//! The kernel's per-process files.
//!
//! The kernel generates `/proc/<pid>/stat` anew for each read call. A general read-to-end
//! makes two calls (a small first probe, then the rest), and a process that executes another
//! program in between yields the first bytes of one line joined to the rest of another. So a
//! stat line is read here with one call into a buffer larger than any line.

use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

/// What this crate reads of a process's stat line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcessStat {
	/// The state letter; `Z` is a process that has exited and is waiting to be reaped.
	pub state: char,
	pub process_group: u32,
	/// When the process started, in clock ticks since boot: with its id, what tells it from a
	/// later process that was given the same id. `None` when the line ends before the field.
	pub start_time: Option<u64>,
}

/// Parses a stat line. The command name is in parentheses and may itself hold spaces and
/// parentheses, so the fields are read after the last closing one: state, parent, group, and
/// the start time seventeen fields on.
pub fn parse_stat(line: &str) -> Option<ProcessStat> {
	let mut fields = line[line.rfind(')')? + 1..].split_ascii_whitespace();
	let state = fields.next()?.chars().next()?;
	let process_group = fields.nth(1)?.parse().ok()?;
	let start_time = fields.nth(16).and_then(|ticks| ticks.parse().ok());
	Some(ProcessStat {
		state,
		process_group,
		start_time,
	})
}

/// A process's stat, from one read. `Ok(None)` is a process that is gone: it exited before
/// or while it was read, which during an enumeration is an ordinary exit. An error is a
/// process that is there and could not be read, which is not the same thing.
pub fn read_stat(pid: u32) -> io::Result<Option<ProcessStat>> {
	read_stat_at(Path::new("/proc"), pid)
}

/// `read_stat` under a given proc root.
pub fn read_stat_at(root: &Path, pid: u32) -> io::Result<Option<ProcessStat>> {
	// The process is gone when its file is not there or the kernel says there is no such
	// process (error 3) in the middle of the read.
	let gone = |error: &io::Error| {
		error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(3)
	};
	let mut buffer = [0u8; 4096];
	let read = match File::open(root.join(pid.to_string()).join("stat"))
		.and_then(|mut file| file.read(&mut buffer))
	{
		Ok(read) => read,
		Err(error) if gone(&error) => return Ok(None),
		Err(error) => return Err(error),
	};
	std::str::from_utf8(&buffer[..read])
		.ok()
		.and_then(parse_stat)
		.map(Some)
		.ok_or_else(|| {
			io::Error::new(
				io::ErrorKind::InvalidData,
				format!("{}/{pid}/stat is malformed", root.display()),
			)
		})
}

/// A process's stat, or `None` when it is gone or cannot be read. For callers that only look
/// for processes they know to be there.
pub fn stat(pid: u32) -> Option<ProcessStat> {
	read_stat(pid).ok().flatten()
}

/// Every process id listed now. An error is an enumeration that failed.
pub fn pids() -> io::Result<Vec<u32>> {
	pids_at(Path::new("/proc"))
}

/// `pids` under a given proc root.
pub fn pids_at(root: &Path) -> io::Result<Vec<u32>> {
	Ok(std::fs::read_dir(root)?
		.flatten()
		.filter_map(|entry| entry.file_name().to_str()?.parse().ok())
		.collect())
}

/// What a census of one process group found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupCensus {
	/// Live processes of the group; one that has exited and only waits to be reaped is not
	/// counted.
	pub live: usize,
	/// Processes that are there and could not be read: any of them might be the group's.
	pub unread: usize,
}

/// Counts a process group's live processes under a proc root. A process that exits while
/// the list is being read is an ordinary exit and is not counted either way; one that is
/// there and cannot be read is counted as unread. An error is a listing that failed.
pub fn group_census(root: &Path, process_group: u32) -> io::Result<GroupCensus> {
	let mut census = GroupCensus { live: 0, unread: 0 };
	for pid in pids_at(root)? {
		match read_stat_at(root, pid) {
			Ok(Some(stat)) if stat.process_group == process_group && stat.state != 'Z' => {
				census.live += 1;
			}
			Ok(_) => {}
			Err(_) => census.unread += 1,
		}
	}
	Ok(census)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn the_fields_are_read_past_a_command_name_with_spaces_and_parentheses() {
		let line = "4242 (tmux: server (1)) S 1 4200 4200 0 -1 4194304";
		assert_eq!(
			parse_stat(line),
			Some(ProcessStat {
				state: 'S',
				process_group: 4200,
				start_time: None,
			})
		);
		// The start time is the twenty-second field of a whole line.
		let whole = "7 (a b) R 1 7 7 0 -1 4194304 1 2 3 4 5 6 7 8 20 0 1 0 468327499 1000 10";
		assert_eq!(
			parse_stat(whole).and_then(|stat| stat.start_time),
			Some(468_327_499)
		);
		assert_eq!(parse_stat("garbage"), None);
		// The joined halves of two lines can still parse, as another process's group. That is
		// why a line is read with one call rather than trusted to fail when it is torn.
		assert_eq!(
			parse_stat("4242 (sh) S 1 42(sleep) S 1 4300 4300"),
			Some(ProcessStat {
				state: 'S',
				process_group: 4300,
				start_time: None,
			})
		);
		assert_eq!(parse_stat("4242 (sh) S 1 x"), None);
	}

	#[test]
	fn this_process_is_listed_and_its_stat_reads() {
		let this = std::process::id();
		assert!(pids().unwrap().contains(&this));
		assert!(stat(this).is_some_and(|stat| stat.state != 'Z'));
		assert_eq!(stat(0), None);
	}

	/// A listing in which one process exited before its line was read and another is there
	/// but cannot be read: the first is an ordinary exit, the second makes the count
	/// incomplete, and neither is counted as the group's or as not the group's.
	#[test]
	fn a_census_tells_an_exit_during_the_listing_from_a_process_it_could_not_read() {
		let dir = crate::testdir::TestDir::new("procfs-census");
		let root = dir.path();
		let line = |pid: u32, state: char, group: u32| {
			let process = root.join(pid.to_string());
			std::fs::create_dir(&process).unwrap();
			std::fs::write(
				process.join("stat"),
				format!("{pid} (helper node) {state} 1 {group} {group} 0 -1 4194304\n"),
			)
			.unwrap();
		};
		line(101, 'S', 77);
		line(102, 'Z', 77);
		line(105, 'R', 78);
		// Listed, then gone before its line could be opened.
		std::fs::create_dir(root.join("103")).unwrap();
		assert_eq!(read_stat_at(root, 103).unwrap(), None);
		assert_eq!(
			group_census(root, 77).unwrap(),
			GroupCensus { live: 1, unread: 0 }
		);

		// There, and unreadable: once as a line that is not a stat line, once as a read that
		// fails.
		std::fs::create_dir(root.join("104")).unwrap();
		std::fs::write(root.join("104/stat"), "not a stat line").unwrap();
		std::fs::create_dir_all(root.join("106/stat")).unwrap();
		assert!(read_stat_at(root, 104).is_err() && read_stat_at(root, 106).is_err());
		assert_eq!(
			group_census(root, 77).unwrap(),
			GroupCensus { live: 1, unread: 2 }
		);
		// Entries that are not processes are not part of the listing.
		std::fs::write(root.join("uptime"), "1 1\n").unwrap();
		assert_eq!(group_census(root, 78).unwrap().live, 1);
		// A listing that fails is an error, never a count of zero.
		assert!(group_census(&root.join("absent"), 77).is_err());
	}
}
