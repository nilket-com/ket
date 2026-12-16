//! A scripted embedder store tests the four flush lanes without a database.
use std::sync::{Arc, Mutex, atomic::AtomicUsize};
use std::time::Duration;

use crate::adapter_access;
use crate::adapter_test_support as runtime_evidence_tests;
use crate::adapter_test_support;
use crate::adapter_test_support::{
	OptimizerDecisionKind, OptimizerDecisionOutcome, OptimizerEvidenceMode, OptimizerEvidenceState,
	OptimizerProbeLinearityConsumer, OptimizerRuntimeVerdictClass, OptimizerRuntimeVerdictKey,
	OptimizerRuntimeVerdictProvenance, ProbeLinearityFence,
};
use crate::binder::OptimizerRuntimeEvidence;
use crate::binder::{EvidenceStore, EvidenceStoreBinding, EvidenceStoreError};
use nilket_primitives::schema::WriteStatus;

#[test]
fn the_store_error_displays_its_detail() {
	let error = EvidenceStoreError::WriteKeyConflict {
		detail: "the detail".to_string(),
	};
	assert_eq!(error.to_string(), "the detail");
	let _: &dyn std::error::Error = &error;
}

/// How the scripted store answers every add.
#[derive(Clone)]
enum Answer {
	Fail(EvidenceStoreError),
	Never,
}

struct ScriptedStore {
	answer: Answer,
	adds: Mutex<Vec<Vec<u8>>>,
	attempts: Arc<AtomicUsize>,
}

impl ScriptedStore {
	fn adds(&self) -> Vec<Vec<u8>> {
		self.adds.lock().expect("scripted store").clone()
	}
}

#[async_trait::async_trait]
impl EvidenceStore for ScriptedStore {
	async fn counter_fetch_add(&self, key: &[u8], _delta: u64) -> Result<u64, EvidenceStoreError> {
		self.attempts
			.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
		self.adds.lock().expect("scripted store").push(key.to_vec());
		match self.answer.clone() {
			Answer::Fail(error) => Err(error),
			Answer::Never => std::future::pending().await,
		}
	}

	async fn counter_read(&self, _key: &[u8]) -> Result<Option<u64>, EvidenceStoreError> {
		panic!("the flush-arm tests never refresh")
	}
}

#[derive(Clone, Copy, Debug)]
enum Lane {
	Verdict,
	Decision,
	ProbeLinearity,
	Window,
}

const LANES: [Lane; 4] = [
	Lane::Verdict,
	Lane::Decision,
	Lane::ProbeLinearity,
	Lane::Window,
];

/// One `record_*` call with ordinary provenance. It queues two deltas: the lane's
/// lifetime delta and its window delta. The window lane is seeded through the verdict.
/// Returns the verdict keys the verdict flush takes.
fn record(evidence: &OptimizerRuntimeEvidence, lane: Lane) -> Vec<OptimizerRuntimeVerdictKey> {
	match lane {
		Lane::Verdict | Lane::Window => {
			let keys = adapter_access::record_verdict(
				evidence,
				OptimizerDecisionKind::StarCandidate,
				OptimizerRuntimeVerdictClass::MissedWin,
				OptimizerRuntimeVerdictProvenance::Native,
			);
			assert_eq!(keys.len(), 1, "{lane:?}");
			keys
		}
		Lane::Decision => {
			let keys = adapter_test_support::record_decision(
				evidence,
				OptimizerDecisionKind::FlatStar,
				OptimizerDecisionOutcome::Reordered,
				OptimizerRuntimeVerdictProvenance::Native,
			);
			assert_eq!(keys.len(), 1, "{lane:?}");
			Vec::new()
		}
		Lane::ProbeLinearity => {
			adapter_test_support::record_probe_linearity_fence(
				evidence,
				OptimizerProbeLinearityConsumer::HashFallback,
				ProbeLinearityFence::Exchange,
			);
			Vec::new()
		}
	}
}

/// The evidence window now, as runtime_evidence.rs computes it (60-second buckets).
fn window_now() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.expect("time after the epoch")
		.as_secs()
		/ 60
}

/// The key a flush of `lane` attempts for the one `record` call. A window key carries
/// the window the record fell in, which lies between `windows.0` and `windows.1`.
fn assert_attempted_key(lane: Lane, key: &[u8], windows: (u64, u64)) {
	let key = std::str::from_utf8(key).expect("evidence keys are UTF-8");
	match lane {
		Lane::Verdict => {
			assert_eq!(key, "optimizer_evidence/verdict/star_candidate/missed_win")
		}
		Lane::Decision => assert_eq!(key, "optimizer_evidence/decision/flat_star/reordered"),
		Lane::ProbeLinearity => {
			assert_eq!(
				key,
				"optimizer_evidence/probe_linearity/hash_fallback/exchange"
			)
		}
		Lane::Window => {
			let window = key
				.strip_prefix("optimizer_evidence/window/")
				.and_then(|rest| rest.strip_suffix("/verdict/star_candidate/missed_win"))
				.and_then(|window| window.parse::<u64>().ok())
				.unwrap_or_else(|| panic!("{key} is not the seeded verdict's window key"));
			assert!(
				(windows.0..=windows.1).contains(&window),
				"{key}: window {window} outside {windows:?}"
			);
		}
	}
}

async fn flush(
	evidence: &OptimizerRuntimeEvidence,
	lane: Lane,
	verdict_keys: &[OptimizerRuntimeVerdictKey],
) {
	match lane {
		Lane::Verdict => adapter_access::flush_keys(evidence, verdict_keys.iter().copied()).await,
		Lane::Decision => evidence.flush_decision_deltas().await,
		Lane::ProbeLinearity => evidence.flush_probe_linearity_deltas().await,
		Lane::Window => evidence.flush_window_deltas().await,
	}
}

fn bound(
	answer: Answer,
	flush_timeout: Duration,
) -> (Arc<OptimizerRuntimeEvidence>, Arc<ScriptedStore>) {
	let store = Arc::new(ScriptedStore {
		answer,
		adds: Mutex::new(Vec::new()),
		attempts: Arc::default(),
	});
	let evidence = OptimizerRuntimeEvidence::with_store(EvidenceStoreBinding::new(
		Arc::clone(&store) as Arc<dyn EvidenceStore>,
		flush_timeout,
	));
	(evidence, store)
}

#[tokio::test]
async fn a_replication_unsupported_add_latches_every_flush() {
	let detail = "replication unsupported".to_string();
	for lane in LANES {
		let (evidence, store) = bound(
			Answer::Fail(EvidenceStoreError::ReplicationUnsupported {
				detail: detail.clone(),
			}),
			Duration::from_secs(5),
		);
		let before = window_now();
		let keys = record(&evidence, lane);
		assert_eq!(
			adapter_access::status_snapshot(&evidence).pending_deltas,
			2,
			"{lane:?}"
		);

		flush(&evidence, lane, &keys).await;
		let adds = store.adds();
		assert_eq!(adds.len(), 1, "{lane:?}: one add for the attempted key");
		assert_attempted_key(lane, &adds[0], (before, window_now()));
		let status = adapter_access::status_snapshot(&evidence);
		assert_eq!(status.mode, OptimizerEvidenceMode::Degraded, "{lane:?}");
		assert_eq!(
			status.state,
			OptimizerEvidenceState::ReplicationUnsupported,
			"{lane:?}"
		);
		assert_eq!(status.pending_deltas, 1, "{lane:?}: the other lane's delta");
		assert_eq!(status.dropped_deltas, 1, "{lane:?}");
		assert_eq!(status.ambiguous_deltas, 1, "{lane:?}");
		assert_eq!(
			status.last_error.as_deref(),
			Some(detail.as_str()),
			"{lane:?}"
		);

		let keys = record(&evidence, lane);
		flush(&evidence, lane, &keys).await;
		assert_eq!(
			store.adds().len(),
			1,
			"{lane:?}: the latch stops later adds"
		);
	}
}

#[tokio::test]
async fn a_timed_out_add_is_dropped_as_ambiguous_without_retry() {
	for lane in LANES {
		let (evidence, store) = bound(Answer::Never, Duration::from_millis(10));
		let before = window_now();
		let keys = record(&evidence, lane);
		assert_eq!(
			adapter_access::status_snapshot(&evidence).pending_deltas,
			2,
			"{lane:?}"
		);

		flush(&evidence, lane, &keys).await;
		let adds = store.adds();
		assert_eq!(adds.len(), 1, "{lane:?}: one add for the attempted key");
		assert_attempted_key(lane, &adds[0], (before, window_now()));
		let status = adapter_access::status_snapshot(&evidence);
		assert_eq!(
			status.mode,
			OptimizerEvidenceMode::Durable,
			"{lane:?}: one failure leaves the circuit closed"
		);
		assert_eq!(
			status.state,
			OptimizerEvidenceState::Unavailable,
			"{lane:?}"
		);
		assert_eq!(status.pending_deltas, 1, "{lane:?}: the other lane's delta");
		assert_eq!(status.dropped_deltas, 1, "{lane:?}");
		assert_eq!(status.ambiguous_deltas, 1, "{lane:?}");
		assert_eq!(
			status.last_error.as_deref(),
			Some("counter fetch-add timed out"),
			"{lane:?}"
		);

		flush(&evidence, lane, &keys).await;
		assert_eq!(
			store.adds().len(),
			1,
			"{lane:?}: the dropped delta is not retried"
		);
	}
}
fn conflicting_evidence() -> (Arc<OptimizerRuntimeEvidence>, Arc<AtomicUsize>) {
	evidence_answered(WriteStatus::WRITE_KEY_CONFLICT)
}

fn evidence_answered(status: WriteStatus) -> (Arc<OptimizerRuntimeEvidence>, Arc<AtomicUsize>) {
	let error = if status == WriteStatus::WRITE_KEY_CONFLICT {
		EvidenceStoreError::WriteKeyConflict {
			detail: "write_key_conflict".into(),
		}
	} else if status == WriteStatus::WRITE_OPERATION_EXPIRED {
		EvidenceStoreError::WriteOperationExpired {
			detail: "expired".into(),
		}
	} else {
		assert_eq!(status, WriteStatus::WRITE_IDENTITY_INVALID);
		EvidenceStoreError::Other {
			detail: "invalid".into(),
		}
	};
	let (evidence, store) = bound(Answer::Fail(error), Duration::from_secs(5));
	(evidence, Arc::clone(&store.attempts))
}

#[tokio::test]
async fn verdict_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::verdict_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn decision_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::decision_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn probe_linearity_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::probe_linearity_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn window_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::window_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn expired_flush_write_id_drops_ambiguous_and_degrades() {
	runtime_evidence_tests::expired_flush_write_id_drops_ambiguous_and_degrades(evidence_answered)
		.await;
}

#[tokio::test]
async fn invalid_flush_write_identity_drops_through_the_ambiguous_catch_all() {
	runtime_evidence_tests::invalid_flush_write_identity_drops_through_the_ambiguous_catch_all(
		evidence_answered,
	)
	.await;
}
