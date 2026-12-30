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
	/// Only a local execution attaches a cooperative stop to its spill operations.
	fn local_cancel(&self) -> Option<&super::local::LocalCancel> {
		None
	}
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

use super::{
	BudgetDimension, ExecutionContext, ExecutionError,
	local::{self, LocalState},
};
use std::os::unix::fs::DirBuilderExt;
use std::{collections::HashMap, io, path::PathBuf, sync::Mutex};

// Register before submitting. The closure owns the registration even if the
// awaiting future is dropped during unwind or the job never starts.
async fn tracked<T: Send + 'static>(
	state: &Arc<LocalState>,
	f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
	let registered = state.register();
	run_blocking(move || {
		let _job = registered;
		f()
	})
	.await
}

fn failure(operation: &str, path: &Path, error: io::Error) -> ExecutionError {
	ExecutionError::Kernel {
		message: format!("local spill {operation} {} failed: {error}", path.display()),
	}
}

pub(super) async fn prepare(context: &mut ExecutionContext) -> Result<(), ExecutionError> {
	let state = context.local.as_ref().expect("local owner");
	let limit = context.task_budget.spill_bytes.get();
	if limit != 0 {
		let owner = state.clone();
		let root = context.join_spill_dir.clone();
		context.join_spill_dir = tracked(state, move || {
			std::fs::create_dir_all(&root)?;
			loop {
				let dir = root.join(format!("toron-{}", uuid::Uuid::new_v4()));
				match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
					Ok(()) => {
						*owner.directory.lock().unwrap() = Some(dir.clone());
						return Ok(dir);
					}
					Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
					Err(err) => return Err(err),
				}
			}
		})
		.await
		.map_err(|err| failure("create", &context.join_spill_dir, err))?;
	}
	context.join_spill_file_ops = Arc::new(LocalStore {
		state: state.clone(),
		limit,
		ledger: Arc::new(Mutex::new(SpillLedger::default())),
	});
	context.check()
}

pub(super) async fn finish(state: &Arc<LocalState>) -> Result<(), ExecutionError> {
	let unlink = state.unlink_error.lock().unwrap().take();
	let directory = state.directory.lock().unwrap().clone();
	if let Some(path) = directory {
		let owner = state.clone();
		let result = tracked(state, move || {
			let dir = owner.directory.lock().unwrap().take().unwrap();
			std::fs::remove_dir_all(dir)
		})
		.await;
		if let Err(error) = result {
			let mut message = failure("remove directory", &path, error).to_string();
			if let Some(unlink) = unlink {
				message.push_str(&format!(" after {unlink}"));
			}
			return Err(ExecutionError::Kernel { message });
		}
	}
	if let Some(message) = unlink {
		return Err(ExecutionError::Kernel { message });
	}
	Ok(())
}

impl Drop for LocalState {
	fn drop(&mut self) {
		// Only abandoned executions reach this fallback. The last outstanding
		// registration keeps the owner alive until blocking work has stopped.
		if let Some(dir) = self
			.directory
			.get_mut()
			.unwrap_or_else(|e| e.into_inner())
			.take()
			&& let Ok(runtime) = tokio::runtime::Handle::try_current()
		{
			runtime.spawn_blocking(move || {
				let _ = std::fs::remove_dir_all(dir);
			});
		}
	}
}

#[derive(Default)]
struct SpillLedger {
	used: u64,
	sizes: HashMap<PathBuf, u64>,
}

fn exhausted(requested: u64, limit: u64) -> io::Error {
	io::Error::other(super::join::budget_exhausted(
		BudgetDimension::SpillBytes,
		"local spill files",
		requested,
		limit,
	))
}

impl SpillLedger {
	// Lock spans the blocking write, never an await. Concurrent writers
	// cannot release each other's reservations. An uncertain error retains
	// the whole reservation until a successful truncate or removal.
	fn resize<T>(
		&mut self,
		path: &Path,
		end: u64,
		limit: u64,
		op: impl FnOnce() -> io::Result<(T, u64)>,
	) -> io::Result<T> {
		let size = self
			.sizes
			.get_mut(path)
			.ok_or_else(|| io::Error::other("unregistered spill file"))?;
		let others = self.used - *size;
		let requested = others
			.checked_add(end)
			.ok_or_else(|| exhausted(u64::MAX, limit))?;
		if requested > limit {
			return Err(exhausted(requested, limit));
		}
		let old = *size;
		*size = old.max(end);
		self.used = others + *size;
		let (value, actual) = op()?;
		*size = actual;
		self.used = others + actual;
		Ok(value)
	}
}

#[derive(Clone)]
struct LocalStore {
	state: Arc<LocalState>,
	ledger: Arc<Mutex<SpillLedger>>,
	limit: u64,
}

struct LocalFile {
	store: LocalStore,
	path: PathBuf,
	file: Arc<File>,
}

impl LocalStore {
	fn check(&self) -> io::Result<()> {
		local::check(Some(&self.state.cancel))
			.map_err(|e| io::Error::other(ExecutionError::from(e)))?;
		if self.limit == 0 {
			return Err(exhausted(1, 0));
		}
		Ok(())
	}
	async fn operation<T: Send + 'static>(
		&self,
		op: impl FnOnce() -> io::Result<T> + Send + 'static,
	) -> io::Result<T> {
		self.check()?;
		let store = self.clone();
		let value = tracked(&self.state, move || {
			store.check()?;
			#[cfg(test)]
			if let Some(hook) = &store.state.io_hook {
				hook();
			}
			op()
		})
		.await?;
		self.check()?;
		Ok(value)
	}
}

#[async_trait::async_trait]
impl SpillFileOps for LocalStore {
	fn local_cancel(&self) -> Option<&local::LocalCancel> {
		Some(&self.state.cancel)
	}

	async fn create_dir_all(&self, path: &Path) -> io::Result<()> {
		self.check()?;
		if self.state.directory.lock().unwrap().as_deref() != Some(path) {
			return Err(io::Error::other("unexpected spill directory"));
		}
		Ok(())
	}
	async fn create_new(&self, path: &Path) -> io::Result<Arc<dyn SpillFile>> {
		self.create_dir_all(
			path.parent()
				.ok_or_else(|| io::Error::other("no spill directory"))?,
		)
		.await?;
		let path = path.to_owned();
		let store = self.clone();
		self.operation(move || {
			let file = OpenOptions::new()
				.read(true)
				.write(true)
				.create_new(true)
				.open(&path)?;
			store.ledger.lock().unwrap().sizes.insert(path.clone(), 0);
			file.metadata()?;
			Ok(Arc::new(LocalFile {
				file: Arc::new(file),
				path,
				store,
			}) as Arc<dyn SpillFile>)
		})
		.await
	}
	async fn unlink(&self, path: &Path) -> io::Result<()> {
		// Failed exclusive creation did not grant ownership of an existing file.
		let ledger = self.ledger.clone();
		let target = path.to_owned();
		let result = tracked(&self.state, move || {
			let mut ledger = ledger.lock().unwrap();
			if !ledger.sizes.contains_key(&target) {
				return Ok(());
			}
			std::fs::remove_file(&target)?;
			ledger.used -= ledger.sizes.remove(&target).unwrap();
			Ok(())
		})
		.await;
		if let Err(error) = &result {
			self.state
				.unlink_error
				.lock()
				.unwrap()
				.get_or_insert_with(|| {
					format!("local spill unlink {} failed: {error}", path.display())
				});
		}
		result
	}
}

#[async_trait::async_trait]
impl SpillFile for LocalFile {
	async fn read_plain_at(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
		let file = self.file.clone();
		self.store
			.operation(move || {
				let mut buf = vec![0; len];
				let n = file.read_at(&mut buf, offset)?;
				buf.truncate(n);
				Ok(buf)
			})
			.await
	}
	async fn write_plain_at(&self, offset: u64, bytes: Vec<u8>) -> io::Result<usize> {
		let end = offset
			.checked_add(bytes.len() as u64)
			.ok_or_else(|| exhausted(u64::MAX, self.store.limit))?;
		let store = self.store.clone();
		let file = self.file.clone();
		let path = self.path.clone();
		self.store
			.operation(move || {
				let mut ledger = store.ledger.lock().unwrap();
				let old = ledger.sizes.get(&path).copied().unwrap_or_default();
				ledger.resize(&path, end, store.limit, || {
					let n = file.write_at(&bytes, offset)?;
					Ok((
						n,
						if n == 0 {
							old
						} else {
							old.max(offset + n as u64)
						},
					))
				})
			})
			.await
	}
	async fn set_len(&self, len: u64) -> io::Result<()> {
		let store = self.store.clone();
		let file = self.file.clone();
		let path = self.path.clone();
		self.store
			.operation(move || {
				store
					.ledger
					.lock()
					.unwrap()
					.resize(&path, len, store.limit, || {
						file.set_len(len)?;
						Ok(((), len))
					})
			})
			.await
	}
	async fn fdatasync(&self) -> io::Result<()> {
		let file = self.file.clone();
		self.store.operation(move || file.sync_data()).await
	}
}

#[cfg(test)]
mod adr0773 {
	use super::*;
	use crate::exec::local::{LocalCancel, LocalExecution};
	use std::os::unix::fs::PermissionsExt;
	fn root() -> PathBuf {
		std::env::temp_dir().join(uuid::Uuid::new_v4().to_string())
	}
	fn exhausted_error(err: &io::Error) -> bool {
		matches!(
			err.get_ref()
				.and_then(|e| e.downcast_ref::<ExecutionError>()),
			Some(ExecutionError::BudgetExhausted {
				dimension: BudgetDimension::SpillBytes,
				..
			})
		)
	}

	#[tokio::test]
	async fn zero_spill_and_shared_high_water() {
		let root = root();
		let mut zero = LocalExecution::fixture(root.clone(), 0, LocalCancel::new());
		let ctx = zero.test_context();
		prepare(ctx).await.unwrap();
		let error = ctx
			.join_spill_file_ops
			.create_new(&root.join("blocked"))
			.await
			.err()
			.unwrap();
		assert!(exhausted_error(&error));
		assert!(!root.exists());
		let mut owner = LocalExecution::fixture(root.clone(), 8, LocalCancel::new());
		let ctx = owner.test_context();
		prepare(ctx).await.unwrap();
		let dir = &ctx.join_spill_dir;
		assert_eq!(
			std::fs::metadata(dir).unwrap().permissions().mode() & 0o777,
			0o700
		);
		let ops = &ctx.join_spill_file_ops;
		let a = dir.join("a");
		let b = dir.join("b");
		let first = ops.create_new(&a).await.unwrap();
		let second = ops.create_new(&b).await.unwrap();
		assert_eq!(first.write_plain_at(0, vec![1; 6]).await.unwrap(), 6);
		first.write_plain_at(1, vec![0; 4]).await.unwrap();
		second.set_len(2).await.unwrap();
		assert!(exhausted_error(
			&second.write_plain_at(2, vec![1]).await.unwrap_err()
		));
		assert!(exhausted_error(&first.set_len(7).await.unwrap_err()));
		assert!(exhausted_error(
			&second.write_plain_at(u64::MAX, vec![1]).await.unwrap_err()
		));
		assert_eq!(std::fs::metadata(&b).unwrap().len(), 2);
		first.set_len(3).await.unwrap();
		second.set_len(5).await.unwrap();
		drop(first);
		ops.unlink(&a).await.unwrap();
		second.set_len(8).await.unwrap();
		drop(second);
		ops.unlink(&b).await.unwrap();
		finish(ctx.local.as_ref().unwrap()).await.unwrap();
		std::fs::remove_dir(root).unwrap();
	}

	#[test]
	fn partial_write_reconciles_and_failed_write_retains_reservation() {
		let mut ledger = SpillLedger::default();
		let path = Path::new("partial");
		ledger.sizes.insert(path.into(), 0);
		ledger.resize(path, 8, 8, || Ok(((), 3))).unwrap();
		assert_eq!(ledger.used, 3);
		ledger.resize(path, 8, 8, || Ok(((), 8))).unwrap();
		assert_eq!(ledger.used, 8);
		ledger.resize(path, 4, 8, || Ok(((), 4))).unwrap();
		ledger
			.resize::<()>(path, 7, 8, || Err(io::Error::other("short write")))
			.unwrap_err();
		assert_eq!(ledger.used, 7);
	}

	#[tokio::test]
	async fn private_children_and_cleanup_diagnostics() {
		let root = root();
		std::fs::create_dir(&root).unwrap();
		let marker = root.join("sentinel");
		std::fs::write(&marker, b"keep").unwrap();
		let mut a = LocalExecution::fixture(root.clone(), 8, LocalCancel::new());
		let mut b = LocalExecution::fixture(root.clone(), 8, LocalCancel::new());
		let (a, b) = (a.test_context(), b.test_context());
		let (one, two) = tokio::join!(prepare(a), prepare(b));
		one.unwrap();
		two.unwrap();
		assert_ne!(a.join_spill_dir, b.join_spill_dir);
		let path = a.join_spill_dir.join("file");
		let ops = &a.join_spill_file_ops;
		drop(ops.create_new(&path).await.unwrap());
		assert!(ops.create_new(&path).await.is_err());
		std::fs::remove_file(&path).unwrap();
		std::fs::create_dir(&path).unwrap();
		assert!(ops.unlink(&path).await.is_err());
		let failure = finish(a.local.as_ref().unwrap())
			.await
			.unwrap_err()
			.to_string();
		assert!(failure.contains("unlink") && failure.contains(path.to_str().unwrap()));
		assert!(!a.join_spill_dir.exists());
		assert!(b.join_spill_dir.exists());
		std::fs::remove_dir(&b.join_spill_dir).unwrap();
		std::fs::write(&b.join_spill_dir, b"removal fault").unwrap();
		let failure = finish(b.local.as_ref().unwrap())
			.await
			.unwrap_err()
			.to_string();
		assert!(
			failure.contains("remove directory")
				&& failure.contains(b.join_spill_dir.to_str().unwrap())
		);
		std::fs::remove_file(&b.join_spill_dir).unwrap();
		assert_eq!(std::fs::read(&marker).unwrap(), b"keep");
		std::fs::remove_file(marker).unwrap();
		std::fs::remove_dir(root).unwrap();
	}

	#[tokio::test(flavor = "current_thread")]
	async fn pending_io_is_reaped_even_on_cancellation() {
		use std::sync::atomic::{AtomicBool, Ordering};
		for write in [true, false] {
			let root = root();
			let token = LocalCancel::new();
			let mut execution = LocalExecution::fixture(root.clone(), 8, token.clone());
			let ctx = execution.test_context();
			let armed = Arc::new(AtomicBool::new(false));
			let gate = armed.clone();
			let (tx, rx) = std::sync::mpsc::channel();
			let release = Mutex::new(rx);
			let entered = Arc::new(tokio::sync::Notify::new());
			let signal = entered.clone();
			Arc::get_mut(ctx.local.as_mut().unwrap()).unwrap().io_hook =
				Some(Arc::new(move || {
					if gate.load(Ordering::Acquire) {
						signal.notify_one();
						release
							.lock()
							.unwrap()
							.recv_timeout(std::time::Duration::from_secs(10))
							.unwrap();
					}
				}));
			prepare(ctx).await.unwrap();
			let state = ctx.local.as_ref().unwrap();
			let file = ctx
				.join_spill_file_ops
				.create_new(&ctx.join_spill_dir.join("io"))
				.await
				.unwrap();
			file.set_len(1).await.unwrap();
			armed.store(true, Ordering::Release);
			let job = async move {
				if write {
					file.write_plain_at(0, vec![1]).await.map(|_| ())
				} else {
					file.read_plain_at(0, 1).await.map(|_| ())
				}
			};
			let stop = async {
				entered.notified().await;
				token.cancel();
				let mut wait = Box::pin(state.drain());
				assert!(futures::poll!(&mut wait).is_pending());
				assert!(ctx.join_spill_dir.exists());
				tx.send(()).unwrap();
				wait.await;
			};
			let (result, _) = tokio::join!(job, stop);
			let error = result.unwrap_err();
			assert!(matches!(
				error.get_ref().unwrap().downcast_ref::<ExecutionError>(),
				Some(ExecutionError::Storage(
					crate::error::StorageError::Cancelled
				))
			));
			assert_eq!(state.outstanding(), 0);
			finish(state).await.unwrap();
			std::fs::remove_dir(root).unwrap();
		}
	}
}
