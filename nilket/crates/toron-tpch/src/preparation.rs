//! Files become visible individually. Publishing the manifest commits the prepared dataset.
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) fn open_directory(path: &Path) -> Result<File, String> {
	use std::os::unix::fs::OpenOptionsExt;
	File::options()
		.read(true)
		.custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
		.open(path)
		.map_err(|e| format!("open dataset directory {}: {e}", path.display()))
}

pub(super) fn lock_writer(dir: &File, path: &Path) -> Result<(), String> {
	#[cfg(test)]
	match dir.try_lock() {
		Ok(()) => return Ok(()),
		Err(std::fs::TryLockError::WouldBlock) => {
			super::preparation_tests::event("writer-contended")?
		}
		Err(std::fs::TryLockError::Error(e)) => {
			return Err(format!("lock {}: {e}", path.display()));
		}
	}
	dir.lock()
		.map_err(|e| format!("lock {}: {e}", path.display()))
}

pub(super) struct StagedFile {
	temporary: PathBuf,
	destination: PathBuf,
	published: bool,
}

impl StagedFile {
	pub(super) fn new(dir: &Path, name: &str) -> Result<Self, String> {
		static NEXT: AtomicU64 = AtomicU64::new(0);
		loop {
			let nonce = NEXT.fetch_add(1, Ordering::Relaxed);
			let temporary = dir.join(format!(".{name}.tmp-{}-{nonce}", std::process::id()));
			match File::create_new(&temporary) {
				Ok(_) => {
					return Ok(Self {
						temporary,
						destination: dir.join(name),
						published: false,
					});
				}
				Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
				Err(e) => return Err(format!("create {}: {e}", temporary.display())),
			}
		}
	}

	pub(super) fn path(&self) -> &Path {
		&self.temporary
	}

	pub(super) fn sync(&self) -> Result<(), String> {
		File::open(self.path())
			.and_then(|f| f.sync_all())
			.map_err(|e| format!("sync {}: {e}", self.temporary.display()))
	}

	pub(super) fn publish(mut self) -> Result<(), String> {
		std::fs::rename(&self.temporary, &self.destination)
			.map_err(|e| format!("publish {}: {e}", self.destination.display()))?;
		self.published = true;
		Ok(())
	}
}

impl Drop for StagedFile {
	fn drop(&mut self) {
		if !self.published {
			let _ = std::fs::remove_file(&self.temporary);
		}
	}
}

pub(super) struct PublishedDurabilityUncertain(String);
impl std::fmt::Display for PublishedDurabilityUncertain {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(
			f,
			"manifest published; directory durability uncertain: {}",
			self.0
		)
	}
}

pub(super) fn sync_publication(dir: &File) -> Result<(), PublishedDurabilityUncertain> {
	#[cfg(test)]
	super::preparation_tests::event("directory-sync").map_err(PublishedDurabilityUncertain)?;
	dir.sync_all()
		.map_err(|e| PublishedDurabilityUncertain(e.to_string()))
}
