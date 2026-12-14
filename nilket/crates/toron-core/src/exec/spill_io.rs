//! ADR 0762: the join spill's file IO, behind core's own traits. Core's spill code makes these seven
//! calls and no others. `StdSpillFileOps` is the default; it makes the same std calls that
//! Wendelon's unowned `BlockingFileOps` made before.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

/// Where join spill files are created and removed.
#[async_trait::async_trait]
pub trait SpillFileOps: Send + Sync {
	/// Creates `path` for reading and writing; fails if something is already there.
	async fn create_new(&self, path: &Path) -> std::io::Result<Arc<dyn SpillFile>>;

	async fn create_dir_all(&self, path: &Path) -> std::io::Result<()>;

	async fn unlink(&self, path: &Path) -> std::io::Result<()>;
}

/// One open join spill file.
#[async_trait::async_trait]
pub trait SpillFile: Send + Sync {
	/// Reads up to `len` bytes at `offset`: fewer at the end of the file.
	async fn read_plain_at(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>>;

	/// Writes a prefix of `bytes` at `offset` and returns its length.
	async fn write_plain_at(&self, offset: u64, bytes: Vec<u8>) -> std::io::Result<usize>;

	async fn set_len(&self, len: u64) -> std::io::Result<()>;

	async fn fdatasync(&self) -> std::io::Result<()>;
}

/// The std implementation: each operation is one std call on Tokio's blocking pool.
#[derive(Clone, Copy, Debug, Default)]
pub struct StdSpillFileOps;

struct StdSpillFile {
	file: Arc<File>,
}

async fn run_blocking<T, F>(f: F) -> std::io::Result<T>
where
	T: Send + 'static,
	F: FnOnce() -> std::io::Result<T> + Send + 'static,
{
	tokio::task::spawn_blocking(f)
		.await
		.map_err(|err| std::io::Error::other(format!("blocking file op task failed: {err}")))?
}

#[async_trait::async_trait]
impl SpillFileOps for StdSpillFileOps {
	async fn create_new(&self, path: &Path) -> std::io::Result<Arc<dyn SpillFile>> {
		let path = path.to_path_buf();
		let file = run_blocking(move || {
			let file = OpenOptions::new()
				.read(true)
				.write(true)
				.create_new(true)
				.open(path)?;
			// The fstat Wendelon's FileHandle::new made for its identity, kept with its failure path.
			file.metadata()?;
			Ok(file)
		})
		.await?;
		Ok(Arc::new(StdSpillFile {
			file: Arc::new(file),
		}))
	}

	async fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
		let path = path.to_path_buf();
		run_blocking(move || std::fs::create_dir_all(path)).await
	}

	async fn unlink(&self, path: &Path) -> std::io::Result<()> {
		let path = path.to_path_buf();
		run_blocking(move || std::fs::remove_file(path)).await
	}
}

#[async_trait::async_trait]
impl SpillFile for StdSpillFile {
	async fn read_plain_at(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
		let file = self.file.try_clone()?;
		run_blocking(move || {
			let mut buf = vec![0u8; len];
			let read = file.read_at(&mut buf, offset)?;
			buf.truncate(read);
			Ok(buf)
		})
		.await
	}

	async fn write_plain_at(&self, offset: u64, bytes: Vec<u8>) -> std::io::Result<usize> {
		let file = self.file.try_clone()?;
		run_blocking(move || file.write_at(&bytes, offset)).await
	}

	async fn set_len(&self, len: u64) -> std::io::Result<()> {
		let file = self.file.try_clone()?;
		run_blocking(move || file.set_len(len)).await
	}

	async fn fdatasync(&self) -> std::io::Result<()> {
		let file = self.file.try_clone()?;
		run_blocking(move || file.sync_data()).await
	}
}
