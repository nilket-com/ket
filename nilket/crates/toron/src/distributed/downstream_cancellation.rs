//! Downstream cancellation: the registry of in-flight downstream attempts that a cancelled
//! query or task stops. It holds no Wendelon type; cancellation.rs registers Wendelon
//! table-query attempts through DownstreamAttemptCancel.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore};

/// The registry's warnings keep the target they had before this file was split out.
const CANCELLATION_LOG_TARGET: &str = "toron::distributed::cancellation";
pub(crate) const DOWNSTREAM_CANCEL_ACK_TIMEOUT: Duration = Duration::from_millis(100);
pub(crate) const MAX_DOWNSTREAM_CANCEL_FANOUTS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DownstreamCancellationTrigger {
	StatementTimeout,
	ClientDisconnect,
	SqlCancel,
	WorkerCancelTask,
}

impl DownstreamCancellationTrigger {
	pub const ALL: [Self; 4] = [
		Self::StatementTimeout,
		Self::ClientDisconnect,
		Self::SqlCancel,
		Self::WorkerCancelTask,
	];

	pub const fn as_str(self) -> &'static str {
		match self {
			Self::StatementTimeout => "statement_timeout",
			Self::ClientDisconnect => "client_disconnect",
			Self::SqlCancel => "sql_cancel",
			Self::WorkerCancelTask => "worker_cancel_task",
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DownstreamCancellationOutcome {
	Accepted,
	AlreadyTerminal,
	RemoteTimeout,
	RemoteError,
}

impl DownstreamCancellationOutcome {
	pub const ALL: [Self; 4] = [
		Self::Accepted,
		Self::AlreadyTerminal,
		Self::RemoteTimeout,
		Self::RemoteError,
	];

	pub const fn as_str(self) -> &'static str {
		match self {
			Self::Accepted => "accepted",
			Self::AlreadyTerminal => "already_terminal",
			Self::RemoteTimeout => "remote_timeout",
			Self::RemoteError => "remote_error",
		}
	}
}

#[derive(Debug, Default)]
pub struct DownstreamCancellationMetrics {
	statement_timeout: DownstreamCancellationOutcomeCounters,
	client_disconnect: DownstreamCancellationOutcomeCounters,
	sql_cancel: DownstreamCancellationOutcomeCounters,
	worker_cancel_task: DownstreamCancellationOutcomeCounters,
}

impl DownstreamCancellationMetrics {
	pub fn record(
		&self,
		trigger: DownstreamCancellationTrigger,
		outcome: DownstreamCancellationOutcome,
	) {
		self.counters(trigger).increment(outcome);
	}

	pub fn get(
		&self,
		trigger: DownstreamCancellationTrigger,
		outcome: DownstreamCancellationOutcome,
	) -> u64 {
		self.counters(trigger).get(outcome)
	}

	fn counters(
		&self,
		trigger: DownstreamCancellationTrigger,
	) -> &DownstreamCancellationOutcomeCounters {
		match trigger {
			DownstreamCancellationTrigger::StatementTimeout => &self.statement_timeout,
			DownstreamCancellationTrigger::ClientDisconnect => &self.client_disconnect,
			DownstreamCancellationTrigger::SqlCancel => &self.sql_cancel,
			DownstreamCancellationTrigger::WorkerCancelTask => &self.worker_cancel_task,
		}
	}
}

#[derive(Debug, Default)]
struct DownstreamCancellationOutcomeCounters {
	accepted: AtomicU64,
	already_terminal: AtomicU64,
	remote_timeout: AtomicU64,
	remote_error: AtomicU64,
}

impl DownstreamCancellationOutcomeCounters {
	fn increment(&self, outcome: DownstreamCancellationOutcome) {
		self.counter(outcome).fetch_add(1, Ordering::Relaxed);
	}

	fn get(&self, outcome: DownstreamCancellationOutcome) -> u64 {
		self.counter(outcome).load(Ordering::Relaxed)
	}

	fn counter(&self, outcome: DownstreamCancellationOutcome) -> &AtomicU64 {
		match outcome {
			DownstreamCancellationOutcome::Accepted => &self.accepted,
			DownstreamCancellationOutcome::AlreadyTerminal => &self.already_terminal,
			DownstreamCancellationOutcome::RemoteTimeout => &self.remote_timeout,
			DownstreamCancellationOutcome::RemoteError => &self.remote_error,
		}
	}
}
/// One registered downstream attempt that can be asked to stop. The registry wraps each call
/// in DOWNSTREAM_CANCEL_ACK_TIMEOUT and records the outcome it returns.
#[async_trait::async_trait]
pub trait DownstreamAttemptCancel: Send + Sync {
	async fn cancel(&self) -> DownstreamCancellationOutcome;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownstreamRegistrationError {
	AlreadyCancelled,
}

impl fmt::Display for DownstreamRegistrationError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::AlreadyCancelled => {
				f.write_str("downstream table-query attempt already cancelled")
			}
		}
	}
}

impl std::error::Error for DownstreamRegistrationError {}

#[derive(Clone)]
pub struct DownstreamCancellationContext {
	registry: DownstreamAttemptRegistry,
}

impl DownstreamCancellationContext {
	pub fn is_cancelled(&self) -> bool {
		self.registry.is_cancelled()
	}

	pub async fn cancelled(&self) {
		self.registry.cancelled().await;
	}

	pub fn register_attempt(
		&self,
		cancel: Arc<dyn DownstreamAttemptCancel>,
	) -> Result<DownstreamAttemptGuard, DownstreamRegistrationError> {
		self.registry.register_attempt(cancel)
	}

	pub fn cancel_registered_attempts(&self, trigger: DownstreamCancellationTrigger) {
		self.registry.cancel_registered_attempts(trigger);
	}
}

impl fmt::Debug for DownstreamCancellationContext {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("DownstreamCancellationContext")
			.field("cancelled", &self.is_cancelled())
			.finish_non_exhaustive()
	}
}

#[derive(Clone)]
pub struct DownstreamAttemptRegistry {
	inner: Arc<Mutex<DownstreamAttemptRegistryInner>>,
	fanout_permits: Arc<Semaphore>,
	metrics: Option<Arc<DownstreamCancellationMetrics>>,
	notify: Arc<Notify>,
}

#[derive(Default)]
struct DownstreamAttemptRegistryInner {
	cancelled: bool,
	next_registration_id: u64,
	attempts: HashMap<u64, RegisteredDownstreamAttempt>,
}

#[derive(Clone)]
struct RegisteredDownstreamAttempt {
	cancel: Arc<dyn DownstreamAttemptCancel>,
}

pub struct DownstreamAttemptGuard {
	registry: Weak<Mutex<DownstreamAttemptRegistryInner>>,
	registration_id: u64,
}

impl DownstreamAttemptRegistry {
	pub fn new(
		fanout_permits: Arc<Semaphore>,
		metrics: Option<Arc<DownstreamCancellationMetrics>>,
	) -> Self {
		Self {
			inner: Arc::new(Mutex::new(DownstreamAttemptRegistryInner::default())),
			fanout_permits,
			metrics,
			notify: Arc::new(Notify::new()),
		}
	}

	pub fn with_default_limits(metrics: Option<Arc<DownstreamCancellationMetrics>>) -> Self {
		Self::new(
			Arc::new(Semaphore::new(MAX_DOWNSTREAM_CANCEL_FANOUTS)),
			metrics,
		)
	}

	pub fn context(&self) -> DownstreamCancellationContext {
		DownstreamCancellationContext {
			registry: self.clone(),
		}
	}

	pub fn is_cancelled(&self) -> bool {
		self.inner
			.lock()
			.expect("downstream attempt registry poisoned")
			.cancelled
	}

	pub async fn cancelled(&self) {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if self.is_cancelled() {
				return;
			}
			notified.await;
		}
	}

	pub fn active_len(&self) -> usize {
		self.inner
			.lock()
			.expect("downstream attempt registry poisoned")
			.attempts
			.len()
	}

	pub fn register_attempt(
		&self,
		cancel: Arc<dyn DownstreamAttemptCancel>,
	) -> Result<DownstreamAttemptGuard, DownstreamRegistrationError> {
		let mut inner = self
			.inner
			.lock()
			.expect("downstream attempt registry poisoned");
		if inner.cancelled {
			return Err(DownstreamRegistrationError::AlreadyCancelled);
		}
		let registration_id = inner.next_registration_id;
		inner.next_registration_id = inner.next_registration_id.wrapping_add(1);
		inner
			.attempts
			.insert(registration_id, RegisteredDownstreamAttempt { cancel });
		Ok(DownstreamAttemptGuard {
			registry: Arc::downgrade(&self.inner),
			registration_id,
		})
	}

	pub fn cancel_registered_attempts(&self, trigger: DownstreamCancellationTrigger) {
		let attempts = {
			let mut inner = self
				.inner
				.lock()
				.expect("downstream attempt registry poisoned");
			if inner.cancelled {
				return;
			}
			inner.cancelled = true;
			inner.attempts.values().cloned().collect::<Vec<_>>()
		};
		self.notify.notify_waiters();
		if attempts.is_empty() {
			return;
		}
		let Ok(permit) = self.fanout_permits.clone().try_acquire_owned() else {
			if let Some(metrics) = &self.metrics {
				for _ in &attempts {
					metrics.record(trigger, DownstreamCancellationOutcome::RemoteError);
				}
			}
			tracing::warn!(
				target: CANCELLATION_LOG_TARGET,
				"downstream Wendelon table-query cancel fan-out limit exhausted"
			);
			return;
		};
		let metrics = self.metrics.clone();
		tokio::spawn(async move {
			let _permit = permit;
			for registered in attempts {
				let result =
					tokio::time::timeout(DOWNSTREAM_CANCEL_ACK_TIMEOUT, registered.cancel.cancel())
						.await;
				let outcome = match result {
					Ok(outcome) => outcome,
					Err(_) => {
						tracing::warn!(
							target: CANCELLATION_LOG_TARGET,
							"downstream Wendelon table-query cancel timed out"
						);
						DownstreamCancellationOutcome::RemoteTimeout
					}
				};
				if let Some(metrics) = &metrics {
					metrics.record(trigger, outcome);
				}
			}
		});
	}
}

impl fmt::Debug for DownstreamAttemptRegistry {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("DownstreamAttemptRegistry")
			.field("cancelled", &self.is_cancelled())
			.field("active_len", &self.active_len())
			.finish_non_exhaustive()
	}
}

impl fmt::Debug for DownstreamAttemptGuard {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("DownstreamAttemptGuard")
			.field("registration_id", &self.registration_id)
			.finish_non_exhaustive()
	}
}

impl Drop for DownstreamAttemptGuard {
	fn drop(&mut self) {
		let Some(registry) = self.registry.upgrade() else {
			return;
		};
		if let Ok(mut inner) = registry.lock() {
			inner.attempts.remove(&self.registration_id);
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::atomic::AtomicUsize;
	use std::time::Instant;

	use super::*;

	/// A downstream attempt that counts its cancel calls and answers with a fixed outcome, or
	/// never answers.
	struct FakeAttempt {
		outcome: Option<DownstreamCancellationOutcome>,
		calls: AtomicUsize,
	}

	impl FakeAttempt {
		fn answering(outcome: DownstreamCancellationOutcome) -> Arc<Self> {
			Arc::new(Self {
				outcome: Some(outcome),
				calls: AtomicUsize::new(0),
			})
		}

		fn hanging() -> Arc<Self> {
			Arc::new(Self {
				outcome: None,
				calls: AtomicUsize::new(0),
			})
		}

		fn calls(&self) -> usize {
			self.calls.load(Ordering::SeqCst)
		}
	}

	#[async_trait::async_trait]
	impl DownstreamAttemptCancel for FakeAttempt {
		async fn cancel(&self) -> DownstreamCancellationOutcome {
			self.calls.fetch_add(1, Ordering::SeqCst);
			match self.outcome {
				Some(outcome) => outcome,
				None => std::future::pending().await,
			}
		}
	}

	async fn wait_for_metric(
		metrics: &DownstreamCancellationMetrics,
		trigger: DownstreamCancellationTrigger,
		outcome: DownstreamCancellationOutcome,
		expected: u64,
	) {
		tokio::time::timeout(Duration::from_secs(10), async {
			while metrics.get(trigger, outcome) < expected {
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("timed out waiting for the downstream cancellation metric");
	}

	#[tokio::test]
	async fn cancel_wakes_a_waiter_that_subscribed_before_it() {
		let registry = DownstreamAttemptRegistry::with_default_limits(None);
		let context = registry.context();
		let waiter = context.cancelled();
		tokio::pin!(waiter);
		assert!(futures::poll!(waiter.as_mut()).is_pending());

		registry.cancel_registered_attempts(DownstreamCancellationTrigger::SqlCancel);

		tokio::time::timeout(Duration::from_secs(1), waiter)
			.await
			.expect("cancel wakes the subscribed waiter");
		assert!(context.is_cancelled());
	}

	#[tokio::test]
	async fn a_waiter_that_subscribes_after_cancel_returns_at_once() {
		let registry = DownstreamAttemptRegistry::with_default_limits(None);
		registry.cancel_registered_attempts(DownstreamCancellationTrigger::ClientDisconnect);

		let context = registry.context();
		let waiter = context.cancelled();
		tokio::pin!(waiter);
		assert!(futures::poll!(waiter.as_mut()).is_ready());
	}

	#[test]
	fn registration_after_cancel_is_already_cancelled() {
		let registry = DownstreamAttemptRegistry::with_default_limits(None);
		let context = registry.context();
		registry.cancel_registered_attempts(DownstreamCancellationTrigger::StatementTimeout);

		let attempt = FakeAttempt::answering(DownstreamCancellationOutcome::Accepted);
		assert_eq!(
			registry.register_attempt(attempt.clone()).err(),
			Some(DownstreamRegistrationError::AlreadyCancelled)
		);
		assert_eq!(
			context.register_attempt(attempt.clone()).err(),
			Some(DownstreamRegistrationError::AlreadyCancelled)
		);
		assert_eq!(registry.active_len(), 0);
		assert_eq!(attempt.calls(), 0);
	}

	#[test]
	fn dropping_a_guard_unregisters_its_attempt() {
		let registry = DownstreamAttemptRegistry::with_default_limits(None);
		let context = registry.context();
		let first = registry
			.register_attempt(FakeAttempt::answering(
				DownstreamCancellationOutcome::Accepted,
			))
			.expect("register first attempt");
		let second = context
			.register_attempt(FakeAttempt::answering(
				DownstreamCancellationOutcome::Accepted,
			))
			.expect("register second attempt");
		assert_eq!(registry.active_len(), 2);

		drop(first);
		assert_eq!(registry.active_len(), 1);
		drop(second);
		assert_eq!(registry.active_len(), 0);
	}

	#[tokio::test]
	async fn cancel_calls_each_registered_attempt_once_and_records_its_outcome() {
		let metrics = Arc::new(DownstreamCancellationMetrics::default());
		let registry = DownstreamAttemptRegistry::with_default_limits(Some(metrics.clone()));
		let accepted = FakeAttempt::answering(DownstreamCancellationOutcome::Accepted);
		let terminal = FakeAttempt::answering(DownstreamCancellationOutcome::AlreadyTerminal);
		let _accepted_guard = registry
			.register_attempt(accepted.clone())
			.expect("register");
		let _terminal_guard = registry
			.register_attempt(terminal.clone())
			.expect("register");
		let trigger = DownstreamCancellationTrigger::WorkerCancelTask;

		registry.cancel_registered_attempts(trigger);
		wait_for_metric(
			&metrics,
			trigger,
			DownstreamCancellationOutcome::Accepted,
			1,
		)
		.await;
		wait_for_metric(
			&metrics,
			trigger,
			DownstreamCancellationOutcome::AlreadyTerminal,
			1,
		)
		.await;
		registry.cancel_registered_attempts(trigger);

		assert_eq!((accepted.calls(), terminal.calls()), (1, 1));
		for outcome in DownstreamCancellationOutcome::ALL {
			let expected = u64::from(matches!(
				outcome,
				DownstreamCancellationOutcome::Accepted
					| DownstreamCancellationOutcome::AlreadyTerminal
			));
			assert_eq!(
				metrics.get(trigger, outcome),
				expected,
				"{}",
				outcome.as_str()
			);
		}
	}

	#[test]
	fn exhausted_fanout_permits_record_remote_error_for_each_attempt() {
		let metrics = Arc::new(DownstreamCancellationMetrics::default());
		let registry =
			DownstreamAttemptRegistry::new(Arc::new(Semaphore::new(0)), Some(metrics.clone()));
		let first = FakeAttempt::answering(DownstreamCancellationOutcome::Accepted);
		let second = FakeAttempt::answering(DownstreamCancellationOutcome::Accepted);
		let _first_guard = registry.register_attempt(first.clone()).expect("register");
		let _second_guard = registry.register_attempt(second.clone()).expect("register");

		registry.cancel_registered_attempts(DownstreamCancellationTrigger::SqlCancel);

		assert_eq!(
			metrics.get(
				DownstreamCancellationTrigger::SqlCancel,
				DownstreamCancellationOutcome::RemoteError
			),
			2
		);
		assert_eq!((first.calls(), second.calls()), (0, 0));
	}

	#[tokio::test]
	async fn a_hanging_attempt_is_recorded_as_remote_timeout() {
		let metrics = Arc::new(DownstreamCancellationMetrics::default());
		let registry = DownstreamAttemptRegistry::with_default_limits(Some(metrics.clone()));
		let hanging = FakeAttempt::hanging();
		let _guard = registry
			.register_attempt(hanging.clone())
			.expect("register");
		let started = Instant::now();

		registry.cancel_registered_attempts(DownstreamCancellationTrigger::StatementTimeout);
		wait_for_metric(
			&metrics,
			DownstreamCancellationTrigger::StatementTimeout,
			DownstreamCancellationOutcome::RemoteTimeout,
			1,
		)
		.await;

		assert!(started.elapsed() >= DOWNSTREAM_CANCEL_ACK_TIMEOUT);
		assert_eq!(hanging.calls(), 1);
	}
}
