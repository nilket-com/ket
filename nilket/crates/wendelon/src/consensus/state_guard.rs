//! Wendelon ADR 0178: how the applied state's guard is read and written.
//!
//! The state's lock is fair. A reader's release hands the guard to the writer that waits and
//! wakes it. A task woken from a runtime worker goes to that worker's own next-task slot,
//! where no other worker can take it. If the reader then works on in the same poll, the writer
//! owns the guard and cannot run, and every later read of the state waits behind it.
//!
//! So a read whose release woke a writer ends its task's poll once before it returns: the
//! worker's next task is the writer. The writer's waker tells the releasing thread; the read
//! asks right after its release. No thread is added and none is woken.
//!
//! A guard that is dropped by scope (the tier lease) cannot end a poll. Its holder asks
//! itself, with [`after_release`], where it goes on into work after the drop.

use crate::metrics::global as metrics;
use std::cell::Cell;
use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};
use tokio::sync::{RwLock, RwLockWriteGuard};

thread_local! {
	/// Whether a release of the state's guard on this thread has woken a waiting writer since
	/// the thread last cleared this.
	static WOKE_A_WRITER: Cell<bool> = const { Cell::new(false) };
}

/// Reads the state behind `lock`. If the release of the guard hands it to a waiting writer,
/// the caller's task ends its poll once before this returns, so that its worker runs the
/// writer next.
///
/// The read can therefore be dropped after `read` ran and before its answer is returned: what
/// `read` does must be its answer, or bear being done without one.
pub(crate) async fn read<T, R>(lock: &RwLock<T>, read: impl FnOnce(&T) -> R) -> R {
	let guard = lock.read().await;
	let answer = read(&guard);
	release(guard).await;
	answer
}

/// Drops `guard`, a guard of the state; if that woke a waiting writer, ends the caller's poll
/// once. The drop and the question are one poll on one thread, and the mark is cleared right
/// before the drop: a wake that some other release left on this thread does not count.
async fn release<G>(guard: G) {
	WOKE_A_WRITER.set(false);
	drop(guard);
	after_release().await;
}

/// For the holder of a guard of the state that it has just dropped, in the same poll, and
/// that goes on into work: if a release on this thread woke a waiting writer, ends the
/// caller's poll once. A wake that an earlier release left on the thread costs one poll that
/// was not needed.
pub(crate) async fn after_release() {
	if WOKE_A_WRITER.replace(false) {
		writer_first().await;
	}
}

/// Ends the caller's poll once with its task already woken: the task goes to the back of its
/// worker's queue, behind the writer the worker holds as its next task. (`yield_now` would
/// leave the task aside until the worker next parks.)
async fn writer_first() {
	let mut gave_up = false;
	std::future::poll_fn(|cx| {
		if gave_up {
			return Poll::Ready(());
		}
		gave_up = true;
		cx.waker().wake_by_ref();
		Poll::Pending
	})
	.await
}

/// The write guard of the applied state behind `lock`, for the state's writers.
pub(crate) async fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
	write_noting(lock, |handed| metrics().observe_state_write_wait(handed)).await
}

/// [`write`]; a writer that waited tells `waited` how long the guard was its own before it
/// ran: from the lock's wake to the guard in its hands.
async fn write_noting<T>(
	lock: &RwLock<T>,
	waited: impl FnOnce(Duration),
) -> RwLockWriteGuard<'_, T> {
	let mut acquire = std::pin::pin!(lock.write());
	let woken = Arc::new(OnceLock::new());
	let mut waited = Some(waited);
	std::future::poll_fn(|cx| {
		let waker = Waker::from(Arc::new(Handed {
			writer: cx.waker().clone(),
			woken: woken.clone(),
		}));
		let guard = std::task::ready!(acquire.as_mut().poll(&mut Context::from_waker(&waker)));
		// No wake before the guard: it was free.
		if let (Some(handed), Some(waited)) = (woken.get(), waited.take()) {
			waited(handed.elapsed());
		}
		Poll::Ready(guard)
	})
	.await
}

/// The waker the lock holds for one waiting writer.
struct Handed {
	writer: Waker,
	/// When the lock handed this writer the guard.
	woken: Arc<OnceLock<Instant>>,
}

impl Wake for Handed {
	fn wake(self: Arc<Self>) {
		self.wake_by_ref();
	}

	fn wake_by_ref(self: &Arc<Self>) {
		let _ = self.woken.set(Instant::now());
		WOKE_A_WRITER.set(true);
		self.writer.wake_by_ref();
	}
}

#[cfg(test)]
mod tests;
