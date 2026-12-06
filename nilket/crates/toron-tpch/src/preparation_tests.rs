use super::*;
use std::cell::RefCell;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

type Hook = Box<dyn Fn(&str) -> Result<(), String>>;
thread_local! { static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) }; }

pub(super) fn event(site: &str) -> Result<(), String> {
	HOOK.with_borrow(|hook| hook.as_ref().map_or(Ok(()), |hook| hook(site)))
}

fn observing<T>(hook: Hook, work: impl FnOnce() -> T) -> T {
	struct Clear;
	impl Drop for Clear {
		fn drop(&mut self) {
			HOOK.set(None);
		}
	}
	HOOK.set(Some(hook));
	let _clear = Clear;
	work()
}

struct Root(PathBuf);
impl Root {
	fn new() -> Self {
		static SEQ: AtomicU64 = AtomicU64::new(0);
		loop {
			let path = std::env::temp_dir().join(format!(
				"tpch-0746-{}-{}",
				std::process::id(),
				SEQ.fetch_add(1, Ordering::Relaxed)
			));
			match std::fs::create_dir(&path) {
				Ok(()) => return Self(path),
				Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
				Err(e) => panic!("create fixture root: {e}"),
			}
		}
	}
}
impl Drop for Root {
	fn drop(&mut self) {
		let _ = std::fs::remove_dir_all(&self.0);
	}
}

fn channel() -> UdpSocket {
	let s = UdpSocket::bind("127.0.0.1:0").unwrap();
	s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
	s
}

fn receive(s: &UdpSocket) -> (String, SocketAddr) {
	let mut buf = [0; 8192];
	let (n, addr) = s.recv_from(&mut buf).expect("bounded fixture handshake");
	(String::from_utf8(buf[..n].to_vec()).unwrap(), addr)
}

fn identity(d: &TpchPersistedDataset) -> String {
	use std::os::unix::fs::MetadataExt;
	let mut id = d.manifest_fingerprint.clone();
	for t in d.tables.values() {
		let m = std::fs::metadata(&t.path).unwrap();
		id.push_str(&format!("/{}:{}:{}", m.ino(), m.mtime(), m.mtime_nsec()));
	}
	id
}

fn participant(root: &Path, parent: SocketAddr, reader: bool) {
	let s = channel();
	s.connect(parent).unwrap();
	let signal = s.try_clone().unwrap();
	let result = observing(
		Box::new(move |site| {
			if site
				== (if reader {
					"manifest-read"
				} else {
					"customer-written"
				}) {
				signal.send(b"parked").unwrap();
				assert_eq!(receive(&signal).0, "release");
			}
			Ok(())
		}),
		|| {
			if reader {
				load_persisted_tpch_dataset("strict", 0.01, root)
			} else {
				prepare_persisted_tpch_dataset("strict", 0.01, root)
			}
		},
	);
	let msg = match result {
		Ok(dataset) => identity(&dataset),
		Err(error) => format!("verification error: {error}"),
	};
	s.send(msg.as_bytes()).unwrap();
}

#[test]
fn exact_child_participant() {
	if let Some(root) = std::env::var_os("ADR0746_CHILD_ROOT") {
		participant(
			Path::new(&root),
			std::env::var("ADR0746_PARENT").unwrap().parse().unwrap(),
			false,
		);
	}
}

// Release the parked participant even when the coordinator unwinds before reaching its hook.
struct ReleaseOnDrop<'a>(&'a UdpSocket);
impl Drop for ReleaseOnDrop<'_> {
	fn drop(&mut self) {
		let _ = self.0.send(b"cancel");
	}
}

fn coordinate(root: &Path, socket: &UdpSocket) {
	let (msg, peer) = receive(socket);
	assert_eq!(msg, "parked");
	socket.connect(peer).unwrap();
	let _release = ReleaseOnDrop(socket);
	let signal = socket.try_clone().unwrap();
	let result = std::rc::Rc::new(RefCell::new(None));
	let captured = result.clone();
	let a = observing(
		Box::new(move |site| {
			if site == "writer-contended" {
				signal.send(b"release").unwrap();
				*captured.borrow_mut() = Some(receive(&signal).0);
			}
			Ok(())
		}),
		|| prepare_persisted_tpch_dataset("strict", 0.01, root),
	)
	.unwrap();
	let observed = result.take().expect("interleave witnessed");
	assert_eq!(
		observed,
		identity(&a),
		"contended writer must reuse every published table: {observed}"
	);
}

fn pair(child: bool, stale: bool, reader: bool) {
	let root = Root::new();
	if stale || reader {
		let d = prepare_persisted_tpch_dataset("strict", 0.01, &root.0).unwrap();
		if stale {
			std::fs::write(d.manifest_path, b"invalid manifest").unwrap();
		}
	}
	let socket = channel();
	let parent = socket.local_addr().unwrap();
	if child {
		let mut proc = std::process::Command::new(std::env::current_exe().unwrap())
			.args([
				"--exact",
				"preparation_tests::exact_child_participant",
				"--nocapture",
			])
			.env("ADR0746_CHILD_ROOT", &root.0)
			.env("ADR0746_PARENT", parent.to_string())
			.spawn()
			.unwrap();
		let outcome = std::panic::catch_unwind(|| coordinate(&root.0, &socket));
		if outcome.is_err() {
			let _ = proc.kill();
		}
		let status = proc.wait().unwrap();
		if let Err(error) = outcome {
			std::panic::resume_unwind(error);
		}
		assert!(status.success());
	} else {
		std::thread::scope(|scope| {
			scope.spawn(|| participant(&root.0, parent, reader));
			coordinate(&root.0, &socket);
		});
	}
}
#[test]
fn same_process_preparers() {
	pair(false, false, false);
}
#[test]
fn cross_process_preparers() {
	pair(true, false, false);
}

#[test]
fn stale_manifest_regenerated_once() {
	pair(false, true, false);
}

#[test]
fn loader_holds_reader_lock_through_validation() {
	pair(false, false, true);
}

fn entries(path: &Path) -> Vec<std::ffi::OsString> {
	let mut names: Vec<_> = std::fs::read_dir(path)
		.unwrap()
		.map(|e| e.unwrap().file_name())
		.collect();
	names.sort();
	names
}

fn inject(site: &'static str, root: &Path) -> String {
	observing(
		Box::new(move |at| {
			if at == site {
				Err(format!("injected {site}"))
			} else {
				Ok(())
			}
		}),
		|| prepare_persisted_tpch_dataset("strict", 0.01, root),
	)
	.unwrap_err()
}

#[test]
fn staging_error_preserves_other_attempt_files() {
	let root = Root::new();
	let dir = persisted_dataset_dir(&root.0, "strict", 0.01);
	std::fs::create_dir_all(&dir).unwrap();
	let planted = dir.join(".part.parquet.tmp-other");
	std::fs::write(&planted, b"another attempt").unwrap();
	assert_eq!(
		inject("customer-written", &root.0),
		"injected customer-written"
	);
	assert_eq!(entries(&dir), [planted.file_name().unwrap()]);
	assert_eq!(std::fs::read(planted).unwrap(), b"another attempt");
	let d = prepare_persisted_tpch_dataset("strict", 0.01, &root.0).unwrap();
	assert_eq!(d.tables.len(), 8);
}

#[test]
fn interrupted_publication_leaves_whole_uncommitted_tables() {
	let root = Root::new();
	let dir = persisted_dataset_dir(&root.0, "strict", 0.01);
	assert_eq!(
		inject("before-third-rename", &root.0),
		"injected before-third-rename"
	);
	assert_eq!(
		entries(&dir),
		[
			std::ffi::OsStr::new("lineitem.parquet"),
			std::ffi::OsStr::new("part.parquet")
		]
	);
	for name in entries(&dir) {
		let f = File::open(dir.join(name)).unwrap();
		let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)
			.unwrap()
			.build()
			.unwrap();
		assert!(reader.map(|b| b.unwrap().num_rows()).sum::<usize>() > 0);
	}
	assert!(load_persisted_tpch_dataset("strict", 0.01, &root.0).is_err());
	let d = prepare_persisted_tpch_dataset("strict", 0.01, &root.0).unwrap();
	assert_eq!(
		identity(&d),
		identity(&load_locked("strict", 0.01, &root.0, DatasetVerification::FullHash).unwrap())
	);
}

#[test]
fn failed_directory_sync_reports_visible_publication() {
	let root = Root::new();
	assert_eq!(
		inject("directory-sync", &root.0),
		"manifest published; directory durability uncertain: injected directory-sync"
	);
	assert_eq!(
		load_persisted_tpch_dataset_with_verification(
			"strict",
			0.01,
			&root.0,
			DatasetVerification::FullHash
		)
		.unwrap()
		.tables
		.len(),
		8
	);
}

#[test]
fn read_only_dataset_loads_without_sidecar() {
	use std::os::unix::fs::PermissionsExt;
	let root = Root::new();
	if let Some(program) = std::env::var_os("TORON_TPCH_ADR0746_LEGACY_PREPARE") {
		assert!(
			std::process::Command::new(program)
				.args([
					"prepare",
					"--mode",
					"strict",
					"--sf",
					"0.01",
					"--data-source",
					"parquet",
					"--data-dir"
				])
				.arg(&root.0)
				.status()
				.unwrap()
				.success()
		);
	} else {
		prepare_persisted_tpch_dataset("strict", 0.01, &root.0).unwrap();
	}
	let dir = persisted_dataset_dir(&root.0, "strict", 0.01);
	let before = entries(&dir);
	assert_eq!(before.len(), 9);
	let enclosing = dir.parent().unwrap();
	let restore = |p: &Path, mode| {
		std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
	};
	restore(&dir, 0o555);
	restore(enclosing, 0o555);
	let parents_before = entries(enclosing);
	let loaded = load_persisted_tpch_dataset("strict", 0.01, &root.0);
	let after = entries(&dir);
	let parents_after = entries(enclosing);
	restore(enclosing, 0o755);
	restore(&dir, 0o755);
	assert_eq!(loaded.unwrap().tables.len(), 8);
	assert_eq!(before, after);
	assert_eq!(parents_before, parents_after);
}
