//! Wendelon ADR 0178: a read whose release hands the state's guard to a waiting writer gives
//! its worker up before it goes on.

use super::*;
use std::cell::RefCell;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const BOUND: Duration = Duration::from_secs(20);

/// How long the reader's poll goes on after its release before the control lets it end. Only
/// when to let go: a failing run waits this long twice.
const WINDOW: Duration = Duration::from_secs(2);

async fn until(what: &str, done: impl Fn() -> bool) {
	tokio::time::timeout(BOUND, async {
		while !done() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.unwrap_or_else(|_| panic!("control setup: {what}"));
}

/// A writer task that waits behind `lock`'s readers; `ran` once it has held the guard, and
/// what it was told about its wait.
fn writer(
	lock: &Arc<RwLock<u64>>,
) -> (
	tokio::task::JoinHandle<()>,
	Arc<AtomicBool>,
	Arc<Mutex<Vec<Duration>>>,
) {
	let ran = Arc::new(AtomicBool::new(false));
	let told: Arc<Mutex<Vec<Duration>>> = Arc::default();
	let task = tokio::spawn({
		let (lock, ran, told) = (lock.clone(), ran.clone(), told.clone());
		async move {
			let mut guard = write_noting(&lock, |handed| told.lock().unwrap().push(handed)).await;
			*guard += 1;
			ran.store(true, Ordering::Release);
		}
	});
	(task, ran, told)
}

/// Counts the wakes of a future polled by hand.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
	fn wake(self: Arc<Self>) {
		self.0.fetch_add(1, Ordering::Relaxed);
	}
}

/// The rule itself, polled by hand on one thread, with no runtime. A writer queues while the
/// read holds the guard. The read's release wakes it, so the read ends its poll once, woken,
/// and returns its answer at the next poll.
#[test]
fn a_read_whose_release_wakes_a_writer_ends_its_poll_once() {
	let lock = RwLock::new(7u64);
	let (reader_wakes, writer_wakes) = (Arc::new(Wakes::default()), Arc::new(Wakes::default()));
	let (reader_waker, writer_waker) = (
		Waker::from(reader_wakes.clone()),
		Waker::from(writer_wakes.clone()),
	);
	let told = RefCell::new(Vec::new());
	let writer = RefCell::new(Box::pin(write_noting(&lock, |handed| {
		told.borrow_mut().push(handed)
	})));
	let mut reader = std::pin::pin!(read(&lock, |value| {
		let queued = writer
			.borrow_mut()
			.as_mut()
			.poll(&mut Context::from_waker(&writer_waker));
		assert!(queued.is_pending(), "the writer waits behind this read");
		*value
	}));
	assert!(
		reader
			.as_mut()
			.poll(&mut Context::from_waker(&reader_waker))
			.is_pending(),
		"a read whose release woke a writer went on in the same poll"
	);
	assert_eq!(writer_wakes.0.load(Ordering::Relaxed), 1);
	assert_eq!(
		reader_wakes.0.load(Ordering::Relaxed),
		1,
		"the read ends its poll already woken"
	);
	let Poll::Ready(guard) = writer
		.borrow_mut()
		.as_mut()
		.poll(&mut Context::from_waker(&writer_waker))
	else {
		panic!("the writer was handed the guard");
	};
	drop(guard);
	assert_eq!(told.borrow().len(), 1, "a writer that waited says so once");
	assert_eq!(
		reader
			.as_mut()
			.poll(&mut Context::from_waker(&reader_waker)),
		Poll::Ready(7)
	);
	assert_eq!(reader_wakes.0.load(Ordering::Relaxed), 1);
}

/// A read whose release woke nobody returns in the poll that read. A wake some other release
/// left on the thread is not this read's.
#[test]
fn a_read_whose_release_wakes_nobody_goes_on_in_the_same_poll() {
	let lock = RwLock::new(7u64);
	let waker = Waker::from(Arc::new(Wakes::default()));
	for left_by_another_release in [false, true] {
		WOKE_A_WRITER.set(left_by_another_release);
		let mut reader = std::pin::pin!(read(&lock, |value| *value));
		assert_eq!(
			reader.as_mut().poll(&mut Context::from_waker(&waker)),
			Poll::Ready(7)
		);
		assert!(!WOKE_A_WRITER.get());
	}
}

/// A writer that finds the guard free takes it at its first poll and did not wait.
#[test]
fn a_writer_that_finds_the_guard_free_did_not_wait() {
	let lock = RwLock::new(0u64);
	let wakes = Arc::new(Wakes::default());
	let waker = Waker::from(wakes.clone());
	let told = RefCell::new(Vec::new());
	let mut writer = std::pin::pin!(write_noting(&lock, |handed| told.borrow_mut().push(handed)));
	assert!(
		writer
			.as_mut()
			.poll(&mut Context::from_waker(&waker))
			.is_ready()
	);
	assert!(told.borrow().is_empty());
	assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
}

/// On several workers. A read releases the guard to a waiting writer; when it returns, the
/// reader keeps its worker. The writer must have run, and a read must then be answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_writer_queued_behind_a_read_runs_before_the_reader_goes_on() {
	let lock = Arc::new(RwLock::new(0u64));
	let (reading, released) = (
		Arc::new(AtomicBool::new(false)),
		Arc::new(AtomicBool::new(false)),
	);
	let (let_go, goes_on) = std::sync::mpsc::channel::<()>();
	let reader = tokio::spawn({
		let (lock, reading, released) = (lock.clone(), reading.clone(), released.clone());
		async move {
			read(&lock, |_| {
				reading.store(true, Ordering::Release);
				// Until a writer waits: the fair lock then lets no further read in.
				let deadline = Instant::now() + BOUND;
				while lock.try_read().is_ok() {
					assert!(Instant::now() < deadline, "control setup: no writer waited");
					std::thread::yield_now();
				}
			})
			.await;
			released.store(true, Ordering::Release);
			// The reader works on: this worker runs nothing else until the control lets go.
			let _ = goes_on.recv_timeout(BOUND);
		}
	});
	until("the reader never held the guard", || {
		reading.load(Ordering::Acquire)
	})
	.await;
	let (writer, ran, told) = writer(&lock);
	until("the reader never released the guard", || {
		released.load(Ordering::Acquire)
	})
	.await;
	let writer_ran = tokio::time::timeout(WINDOW, async {
		while !ran.load(Ordering::Acquire) {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.is_ok();
	let read_answered = tokio::time::timeout(WINDOW, read(&lock, |_| ()))
		.await
		.is_ok();
	let _ = let_go.send(());
	reader.await.unwrap();
	writer.await.unwrap();
	eprintln!(
		"ADR 0178 lock: while the reader worked on, the queued writer ran: {writer_ran}; a read was answered: {read_answered}; told {:?}",
		told.lock().unwrap()
	);
	assert!(
		writer_ran,
		"a writer that was handed the guard waited for the reader's poll to end"
	);
	assert!(
		read_answered,
		"a read of the state waited for the reader's poll to end"
	);
	assert_eq!(
		told.lock().unwrap().len(),
		1,
		"a writer that waited says so once"
	);
	assert_eq!(*lock.read().await, 1);
}

/// With one thread for the tasks. The reader holds a guard across a wait, as the tier lease
/// does, so that a writer on the same thread can queue; it then releases as a read does. What
/// the reader sees when it goes on: the writer has run. An order, not a time.
async fn the_writer_has_run_when_the_reader_goes_on() {
	let lock = Arc::new(RwLock::new(0u64));
	let (holding, queued) = (
		Arc::new(tokio::sync::Notify::new()),
		Arc::new(tokio::sync::Notify::new()),
	);
	let writer_ran = Arc::new(AtomicBool::new(false));
	let reader = tokio::spawn({
		let (lock, holding, queued, writer_ran) = (
			lock.clone(),
			holding.clone(),
			queued.clone(),
			writer_ran.clone(),
		);
		async move {
			let guard = lock.read().await;
			holding.notify_one();
			queued.notified().await;
			release(guard).await;
			writer_ran.load(Ordering::Acquire)
		}
	});
	holding.notified().await;
	let writer = tokio::spawn({
		let (lock, writer_ran) = (lock.clone(), writer_ran.clone());
		async move {
			let mut guard = write_noting(&lock, |_| ()).await;
			*guard += 1;
			writer_ran.store(true, Ordering::Release);
		}
	});
	until("the writer never waited", || lock.try_read().is_err()).await;
	queued.notify_one();
	assert!(
		reader.await.unwrap(),
		"the reader went on before the writer its release had woken"
	);
	writer.await.unwrap();
	assert_eq!(*lock.read().await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn with_one_worker_the_writer_has_run_when_the_reader_goes_on() {
	the_writer_has_run_when_the_reader_goes_on().await;
}

#[tokio::test]
async fn on_one_thread_the_writer_has_run_when_the_reader_goes_on() {
	the_writer_has_run_when_the_reader_goes_on().await;
}

/// A writer that is dropped while it waits leaves the lock's queue: reads are let in again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_waiting_writer_that_is_dropped_leaves_the_queue() {
	let lock = Arc::new(RwLock::new(0u64));
	let guard = lock.clone().read_owned().await;
	let (writer, ran, _) = writer(&lock);
	until("the writer never waited", || lock.try_read().is_err()).await;
	writer.abort();
	assert!(writer.await.unwrap_err().is_cancelled());
	until("the dropped writer stayed in the queue", || {
		lock.try_read().is_ok()
	})
	.await;
	drop(guard);
	assert!(!ran.load(Ordering::Acquire));
	assert_eq!(*lock.read().await, 0);
}

/// A guard dropped by scope, as the tier lease is. The holder that asks after the drop ends
/// its poll once when the drop woke a writer, and goes on at once when it woke nobody.
#[test]
fn a_holder_that_asks_after_its_release_ends_its_poll_once_for_a_writer_it_woke() {
	let lock = RwLock::new(0u64);
	let (holder_wakes, writer_wakes) = (Arc::new(Wakes::default()), Arc::new(Wakes::default()));
	let (holder_waker, writer_waker) = (
		Waker::from(holder_wakes.clone()),
		Waker::from(writer_wakes.clone()),
	);
	WOKE_A_WRITER.set(false);
	let mut unasked = std::pin::pin!(after_release());
	assert!(
		unasked
			.as_mut()
			.poll(&mut Context::from_waker(&holder_waker))
			.is_ready(),
		"no release woke a writer"
	);
	let guard = lock.try_read().unwrap();
	let mut writer = std::pin::pin!(write_noting(&lock, |_| ()));
	assert!(
		writer
			.as_mut()
			.poll(&mut Context::from_waker(&writer_waker))
			.is_pending()
	);
	drop(guard);
	assert_eq!(writer_wakes.0.load(Ordering::Relaxed), 1);
	let mut asked = std::pin::pin!(after_release());
	assert!(
		asked
			.as_mut()
			.poll(&mut Context::from_waker(&holder_waker))
			.is_pending(),
		"a holder whose release woke a writer went on in the same poll"
	);
	assert_eq!(holder_wakes.0.load(Ordering::Relaxed), 1);
	assert!(
		writer
			.as_mut()
			.poll(&mut Context::from_waker(&writer_waker))
			.is_ready()
	);
	assert!(
		asked
			.as_mut()
			.poll(&mut Context::from_waker(&holder_waker))
			.is_ready()
	);
}
