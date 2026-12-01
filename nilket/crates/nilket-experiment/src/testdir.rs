//! Test support: a scratch directory that is removed when it goes out of scope, unless
//! `NILKET_EXPERIMENT_KEEP_TESTDIR` is set.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

pub struct TestDir(PathBuf);

impl TestDir {
	pub fn new(name: &str) -> Self {
		let unique = format!(
			"nilket-experiment-{name}-{}-{}-{}",
			std::process::id(),
			crate::evidence::unix_ns(),
			NEXT.fetch_add(1, Ordering::Relaxed)
		);
		let path = std::env::temp_dir().join(unique);
		std::fs::create_dir_all(&path).expect("scratch directory");
		Self(path)
	}

	pub fn path(&self) -> &Path {
		&self.0
	}
}

impl Drop for TestDir {
	fn drop(&mut self) {
		// `NILKET_EXPERIMENT_KEEP_TESTDIR` keeps the directory, for looking at what a failing
		// test left; its path is printed.
		if std::env::var_os("NILKET_EXPERIMENT_KEEP_TESTDIR").is_some() {
			eprintln!("kept {}", self.0.display());
			return;
		}
		let _ = std::fs::remove_dir_all(&self.0);
	}
}
