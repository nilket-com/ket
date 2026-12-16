//! The flush checks the scripted store tests run (ADR 0761), with the helpers they share with
//! runtime_evidence's own tests. A child of runtime_evidence, so they keep its private state; compiled for tests
//! and under `adapter-test-support` (ADR 0767).

use super::*;

pub(super) fn star_missed() -> OptimizerRuntimeVerdictKey {
	OptimizerRuntimeVerdictKey {
		kind: OptimizerDecisionKind::StarCandidate,
		verdict: OptimizerRuntimeVerdictClass::MissedWin,
		lane: OptimizerRuntimeEvidenceLane::Total,
	}
}

/// A write-key conflict drops the delta as known-unapplied (not ambiguous),
/// opens the circuit and degrades at once, records the error, merges nothing
/// and leaves nothing in flight; the open circuit stops the next flush.
fn assert_conflict_latched(
	evidence: &OptimizerRuntimeEvidence,
	adds: &std::sync::atomic::AtomicUsize,
	lane: &str,
) {
	let status = evidence.status_snapshot();
	assert_eq!(adds.load(std::sync::atomic::Ordering::SeqCst), 1, "{lane}");
	assert_eq!(status.mode, OptimizerEvidenceMode::Degraded, "{lane}");
	assert_eq!(status.state, OptimizerEvidenceState::Unavailable, "{lane}");
	assert_eq!(status.dropped_deltas, 3, "{lane}");
	assert_eq!(status.ambiguous_deltas, 0, "{lane}: not ambiguous");
	assert_eq!(status.pending_deltas, 0, "{lane}");
	assert!(
		status
			.last_error
			.as_deref()
			.is_some_and(|error| error.contains("write_key_conflict")),
		"{lane}: {:?}",
		status.last_error
	);
	let state = evidence.state.lock().expect("optimizer runtime evidence");
	assert!(state.circuit_open, "{lane}");
	assert!(state.in_flight.is_empty(), "{lane}");
	assert!(state.decision_in_flight.is_empty(), "{lane}");
	assert!(state.probe_linearity_in_flight.is_empty(), "{lane}");
	assert!(state.window_in_flight.is_empty(), "{lane}");
	assert!(state.durable_cache.is_empty(), "{lane}: nothing merged");
	assert!(
		state.decision_durable_cache.is_empty(),
		"{lane}: nothing merged"
	);
	assert!(state.probe_linearity_durable_cache.is_empty(), "{lane}");
	assert!(state.window_durable_cache.is_empty(), "{lane}");
}

// ADR 0631 exercises these checks with classified errors from a scripted store.
pub type EvidenceAndAdds = (
	Arc<OptimizerRuntimeEvidence>,
	Arc<std::sync::atomic::AtomicUsize>,
);

pub async fn verdict_flush_write_key_conflict_drops_without_merging(
	conflicting_evidence: impl Fn() -> EvidenceAndAdds,
) {
	let (evidence, adds) = conflicting_evidence();
	let key = star_missed();
	evidence.state.lock().unwrap().pending.insert(key, 3);
	evidence.flush_keys([key]).await;
	assert_conflict_latched(&evidence, &adds, "verdict");
	evidence.state.lock().unwrap().pending.insert(key, 1);
	evidence.flush_keys([key]).await;
	assert_eq!(
		adds.load(std::sync::atomic::Ordering::SeqCst),
		1,
		"circuit open"
	);
}

pub async fn decision_flush_write_key_conflict_drops_without_merging(
	conflicting_evidence: impl Fn() -> EvidenceAndAdds,
) {
	let (evidence, adds) = conflicting_evidence();
	let key = all_decision_counter_keys()[0].0;
	evidence
		.state
		.lock()
		.unwrap()
		.decision_pending
		.insert(key, 3);
	evidence.flush_decision_deltas().await;
	assert_conflict_latched(&evidence, &adds, "decision");
}

pub async fn probe_linearity_flush_write_key_conflict_drops_without_merging(
	conflicting_evidence: impl Fn() -> EvidenceAndAdds,
) {
	let (evidence, adds) = conflicting_evidence();
	let key = all_probe_linearity_counter_keys()[0].0;
	evidence
		.state
		.lock()
		.unwrap()
		.probe_linearity_pending
		.insert(key, 3);
	evidence.flush_probe_linearity_deltas().await;
	assert_conflict_latched(&evidence, &adds, "probe linearity");
}

pub async fn window_flush_write_key_conflict_drops_without_merging(
	conflicting_evidence: impl Fn() -> EvidenceAndAdds,
) {
	let (evidence, adds) = conflicting_evidence();
	let key =
		all_window_counter_keys(OptimizerEvidenceWindowId(9), OptimizerEvidenceWindowId(8))[0].0;
	evidence.state.lock().unwrap().window_pending.insert(key, 3);
	evidence.flush_window_deltas().await;
	assert_conflict_latched(&evidence, &adds, "window");
}

/// Flush 3 pending on `lane` against `evidence`.
async fn flush_lane(evidence: &OptimizerRuntimeEvidence, lane: &str) {
	match lane {
		"verdict" => {
			let key = star_missed();
			evidence.state.lock().unwrap().pending.insert(key, 3);
			evidence.flush_keys([key]).await;
		}
		"decision" => {
			let key = all_decision_counter_keys()[0].0;
			evidence
				.state
				.lock()
				.unwrap()
				.decision_pending
				.insert(key, 3);
			evidence.flush_decision_deltas().await;
		}
		"probe linearity" => {
			let key = all_probe_linearity_counter_keys()[0].0;
			evidence
				.state
				.lock()
				.unwrap()
				.probe_linearity_pending
				.insert(key, 3);
			evidence.flush_probe_linearity_deltas().await;
		}
		_ => {
			let key =
				all_window_counter_keys(OptimizerEvidenceWindowId(9), OptimizerEvidenceWindowId(8))
					[0]
				.0;
			evidence.state.lock().unwrap().window_pending.insert(key, 3);
			evidence.flush_window_deltas().await;
		}
	}
}

const LANES: [&str; 4] = ["verdict", "decision", "probe linearity", "window"];

// Store contract: an expired flush write id (22) may name an add that
// committed earlier, so every lane drops its delta as ambiguous, merges
// nothing, and degrades at once (under SDK rotation an expiry means clock
// skew or a rotation fault). The request is sent once.
pub async fn expired_flush_write_id_drops_ambiguous_and_degrades(
	evidence_answered: impl Fn(WriteStatus) -> EvidenceAndAdds,
) {
	for lane in LANES {
		let (evidence, adds) = evidence_answered(WriteStatus::WRITE_OPERATION_EXPIRED);
		flush_lane(&evidence, lane).await;
		let status = evidence.status_snapshot();
		assert_eq!(adds.load(std::sync::atomic::Ordering::SeqCst), 1, "{lane}");
		assert_eq!(status.mode, OptimizerEvidenceMode::Degraded, "{lane}");
		assert_eq!(status.state, OptimizerEvidenceState::Unavailable, "{lane}");
		assert_eq!(status.dropped_deltas, 3, "{lane}");
		assert_eq!(status.ambiguous_deltas, 3, "{lane}: ambiguous");
		assert_eq!(status.pending_deltas, 0, "{lane}");
		let state = evidence.state.lock().expect("optimizer runtime evidence");
		assert!(state.circuit_open, "{lane}");
		assert!(state.durable_cache.is_empty(), "{lane}: nothing merged");
		assert!(state.decision_durable_cache.is_empty(), "{lane}");
		assert!(state.probe_linearity_durable_cache.is_empty(), "{lane}");
		assert!(state.window_durable_cache.is_empty(), "{lane}");
	}
}

// Store contract: an invalid write identity (25) reaches the catch-all
// ambiguous drop, which does not degrade on one failure. The control: a
// write-key conflict (24) stays a known-unapplied drop.
pub async fn invalid_flush_write_identity_drops_through_the_ambiguous_catch_all(
	evidence_answered: impl Fn(WriteStatus) -> EvidenceAndAdds,
) {
	for lane in LANES {
		let (evidence, adds) = evidence_answered(WriteStatus::WRITE_IDENTITY_INVALID);
		flush_lane(&evidence, lane).await;
		let status = evidence.status_snapshot();
		assert_eq!(adds.load(std::sync::atomic::Ordering::SeqCst), 1, "{lane}");
		assert_eq!(
			(status.dropped_deltas, status.ambiguous_deltas),
			(3, 3),
			"{lane}"
		);
		assert_eq!(status.state, OptimizerEvidenceState::Unavailable, "{lane}");
		assert_eq!(
			status.mode,
			OptimizerEvidenceMode::Durable,
			"{lane}: one failure"
		);

		let (evidence, _) = evidence_answered(WriteStatus::WRITE_KEY_CONFLICT);
		flush_lane(&evidence, lane).await;
		let status = evidence.status_snapshot();
		assert_eq!(
			(status.dropped_deltas, status.ambiguous_deltas),
			(3, 0),
			"{lane}: control"
		);
	}
}

#[cfg(test)]
mod local {
	use super::*;

	fn record_each_lane(evidence: &OptimizerRuntimeEvidence) {
		evidence.record_verdict(
			OptimizerDecisionKind::StarCandidate,
			OptimizerRuntimeVerdictClass::MissedWin,
			OptimizerRuntimeVerdictProvenance::Demoted,
		);
		evidence.record_decision(
			OptimizerDecisionKind::FlatStar,
			OptimizerDecisionOutcome::Reordered,
			OptimizerRuntimeVerdictProvenance::Demoted,
		);
		evidence.record_probe_linearity_fence(
			OptimizerProbeLinearityConsumer::HashFallback,
			ProbeLinearityFence::Exchange,
		);
	}

	#[test]
	fn local_elapsed_minute_boundaries() {
		let evidence = OptimizerRuntimeEvidence::local_only();
		let source = &evidence.window_id_source;
		let OptimizerEvidenceWindowIdSource::Elapsed(start) = source else {
			panic!("local evidence needs a monotonic clock");
		};
		for (seconds, minute) in [(0, 0), (59, 0), (60, 1), (119, 1), (120, 2), (86400, 1440)] {
			assert_eq!(
				source.sample(|| *start + Duration::from_secs(seconds)),
				OptimizerEvidenceWindowId(minute),
				"elapsed seconds {seconds}"
			);
		}
	}

	#[test]
	fn local_minute_zero_counts_each_lane_once() {
		let evidence = OptimizerRuntimeEvidence::local_only_with_window_id(0);
		record_each_lane(&evidence);
		let snapshot = evidence.receipt_gate_snapshot();
		assert_eq!(snapshot.window.current_window, OptimizerEvidenceWindowId(0));
		assert_eq!(snapshot.window.recent_count, 3);
		assert_eq!(snapshot.window.lifetime_count, 3);
		assert_eq!(snapshot.recent_decisions, snapshot.decisions);
		assert_eq!(snapshot.health.mode, OptimizerEvidenceMode::LocalOnly);
		assert_eq!(snapshot.health.state, OptimizerEvidenceState::Ok);
		assert_eq!(snapshot.health.pending_deltas, 0);
		let fresh = OptimizerRuntimeEvidence::local_only().receipt_gate_snapshot();
		assert_eq!(fresh.window.lifetime_count, 0);
		assert_eq!(fresh.window.recent_count, 0);
	}

	#[test]
	fn local_window_storage_plateaus_and_idle_snapshots_prune() {
		let evidence = OptimizerRuntimeEvidence::local_only_with_window_id(0);
		for minute in 0..1440 {
			evidence.set_window_id_for_test(minute);
			record_each_lane(&evidence);
			let state = evidence.state.lock().unwrap();
			// Two keys each for the demoted verdict and decision, one for the fence.
			assert_eq!(state.window_pending.len(), if minute == 0 { 5 } else { 10 });
			assert_eq!(
				(
					state.pending.len(),
					state.decision_pending.len(),
					state.probe_linearity_pending.len()
				),
				(2, 2, 1)
			);
			assert!(state.window_in_flight.is_empty() && state.window_durable_cache.is_empty());
		}
		let snapshot = evidence.receipt_gate_snapshot();
		assert_eq!(snapshot.window.recent_count, 6);
		assert_eq!(snapshot.window.lifetime_count, 4320);
		assert_eq!(snapshot.recent_decisions[0].count, 2);
		assert_eq!(snapshot.health.pending_deltas, 0);
		evidence.set_window_id_for_test(1500);
		let after_idle = evidence.receipt_gate_snapshot();
		assert_eq!(after_idle.window.recent_count, 0);
		assert_eq!(after_idle.window.stale_lifetime_count, 4320);
		assert!(after_idle.recent_decisions.is_empty());
		assert!(evidence.state.lock().unwrap().window_pending.is_empty());
	}

	#[test]
	fn delayed_local_writer_cannot_reopen_an_expired_minute() {
		let evidence = OptimizerRuntimeEvidence::local_only_with_window_id(1);
		record_each_lane(&evidence);
		std::thread::scope(|scope| {
			let state = evidence.state.lock().unwrap();
			let (started, waiting) = std::sync::mpsc::sync_channel(0);
			let shared = &evidence;
			scope.spawn(move || {
				started.send(()).unwrap();
				record_each_lane(shared);
			});
			waiting.recv().unwrap();
			evidence.set_window_id_for_test(99);
			drop(state);
		});
		// Even a faulty source reading an older minute can't revive old buckets.
		evidence.set_window_id_for_test(1);
		record_each_lane(&evidence);
		let snapshot = evidence.receipt_gate_snapshot();
		assert_eq!(
			snapshot.window.current_window,
			OptimizerEvidenceWindowId(99)
		);
		assert_eq!(snapshot.window.lifetime_count, 9);
		assert_eq!(snapshot.window.recent_count, 6);
		assert_eq!(evidence.state.lock().unwrap().window_pending.len(), 5);
	}
}
