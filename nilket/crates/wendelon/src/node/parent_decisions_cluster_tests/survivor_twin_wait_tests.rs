//! The ordinary twin's outcome is independent of the production leg's proof budget.
use super::*;
use crate::network::data_server::certification::reference_progress::ReferenceProgress;
use crate::network::data_server::certification::reference_progress::twin::{
	ProofEnd, StageAck, TwinSnapshot,
};
use crate::storage::index::certified_base::chunk_sums;

#[derive(Debug)]
pub(super) enum BuildOutcome {
	Staged(Vec<BaseEntry>),
	Refused(String),
}

impl BuildOutcome {
	pub(super) fn expect_refusal(self) -> String {
		match self {
			Self::Refused(reason) => reason,
			Self::Staged(entries) => panic!("expected refusal, staged {} entries", entries.len()),
		}
	}
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct WaitFailure(pub(super) String);

#[derive(Clone, Copy)]
pub(super) struct WaitLimits {
	production: Duration,
	proof: ComparisonLimits,
}

impl WaitLimits {
	pub(super) const DEFAULT: Self = Self {
		production: BOUND,
		proof: REFERENCE_LIMITS,
	};
}

fn twin_phase(
	invocation: u64,
	wait_began: Instant,
	now: Instant,
	attempt: Option<&TwinSnapshot>,
	limits: WaitLimits,
) -> Result<[Duration; 3], WaitFailure> {
	let fail = |reason: String| {
		WaitFailure(format!(
			"reference (ordinary twin) invocation {invocation}: {reason}"
		))
	};
	let terminal = attempt.and_then(|a| a.end.as_ref());
	let proof = attempt.and_then(|a| a.proof);
	let end = match terminal {
		Some(ProofEnd::Abandoned) => return Err(fail("abandoned".into())),
		Some(ProofEnd::Refused { at, .. } | ProofEnd::Proved(at)) => Some(*at),
		None => None,
	};
	let elapsed = now.saturating_duration_since(wait_began);
	let Some(proof) = proof else {
		return if elapsed < limits.production {
			Ok([elapsed, Duration::ZERO, Duration::ZERO])
		} else {
			Err(fail(
				"production lead-up: the armed twin build never began".into(),
			))
		};
	};

	let proving_until = end.unwrap_or(now);
	let duration = proving_until.saturating_duration_since(proof.began);
	if duration >= limits.proof.hard {
		return Err(fail(format!(
			"hit the hard cap at {} proved after {duration:?}",
			proof.proved
		)));
	}
	let gap = proof
		.max_gap
		.max(proving_until.saturating_duration_since(proof.last_progress));
	if gap >= limits.proof.no_progress {
		return Err(fail(format!(
			"stalled at {} proved, gap {gap:?}",
			proof.proved
		)));
	}
	let lead_up = proof.began.saturating_duration_since(wait_began);
	let staging = end.map_or(Duration::ZERO, |at| {
		now.saturating_duration_since(at.max(wait_began))
	});
	if lead_up + staging >= limits.production {
		return Err(fail(if end.is_some() {
			if attempt.is_some_and(|a| a.ack.is_some()) {
				"production staging: matching stage read exceeded the remaining budget".into()
			} else {
				"production staging: proved but no stage acknowledgement within the remaining budget".into()
			}
		} else {
			"production lead-up: proving started after the budget expired".into()
		}));
	}
	Ok([lead_up, duration, staging])
}

impl Store {
	pub(super) async fn twin_outcome(
		&self,
		watch: &ArmedTwin<'_>,
		limits: WaitLimits,
	) -> Result<BuildOutcome, WaitFailure> {
		let invocation = watch.invocation();
		let reference = self.node.data_server.reference_progress_for_test();
		let index = self.node.slab.persistent_index().unwrap();
		let began = Instant::now();
		let read = async {
			loop {
				let proposal = reference.twin_snapshot(invocation);
				let ack = proposal.as_ref().and_then(|a| a.ack.clone());
				let staged = if let Some(expected) = ack.clone() {
					index
						.base_snapshot_for_test(move |meta| expected.matching_table(meta))
						.await
						.map_err(|error| WaitFailure(format!("read twin candidate: {error}")))?
				} else {
					None
				};
				let snapshot = reference.twin_snapshot(invocation);
				let times =
					twin_phase(invocation, began, Instant::now(), snapshot.as_ref(), limits)?;
				if let Some(snapshot) = snapshot {
					let outcome = match snapshot.end.as_ref() {
						Some(ProofEnd::Refused { text, .. }) => {
							Some(BuildOutcome::Refused(text.clone()))
						}
						Some(ProofEnd::Proved(_)) => match (ack, staged) {
							(Some(ack), Some(entries)) if snapshot.ack.as_ref() == Some(&ack) => {
								if chunk_sums(&entries) != ack.chunks {
									return Err(WaitFailure(format!(
										"reference (ordinary twin) invocation {invocation}: stage inventory differs from acknowledgement"
									)));
								}
								Some(BuildOutcome::Staged(entries))
							}
							_ => None,
						},
						_ => None,
					};
					if let Some(outcome) = outcome {
						let proof = snapshot.proof;
						let after_last = proof.map(|p| match snapshot.end.as_ref().unwrap() {
							ProofEnd::Refused { at, .. } | ProofEnd::Proved(at) => {
								at.saturating_duration_since(p.last_progress)
							}
							ProofEnd::Abandoned => unreachable!("abandonment has no outcome"),
						});
						let max_gap = proof.zip(after_last).map(|(p, tail)| p.max_gap.max(tail));
						let terminal = match outcome {
							BuildOutcome::Refused(_) => "refused",
							BuildOutcome::Staged(_) => "staged",
						};
						eprintln!(
							"ADR0143 reference (ordinary twin) invocation {invocation}: {terminal}, lead-up/proof/staging {times:?}, proved {}, max_gap {max_gap:?}, first_after {:?}, after_last_proof {after_last:?}",
							proof.map_or(0, |p| p.proved),
							proof.and_then(|p| p.first_after)
						);
						return Ok(outcome);
					}
				}
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		};
		let monitor = async {
			loop {
				let snapshot = reference.twin_snapshot(invocation);
				twin_phase(invocation, began, Instant::now(), snapshot.as_ref(), limits)?;
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
		};
		tokio::pin!(read, monitor);
		tokio::select! {
			biased;
			failure = &mut monitor => failure,
			outcome = &mut read => outcome,
		}
	}
}

fn snapshot(began: Instant, proved: u64, last: Instant, max_gap: Duration) -> TwinSnapshot {
	TwinSnapshot {
		invocation: 1,
		proof: Some(Snapshot {
			invocation: 1,
			began,
			proved,
			last_progress: last,
			max_gap,
			first_after: None,
			published: None,
		}),
		end: None,
		ack: None,
	}
}

#[test]
fn twin_phase_charges_exact_overlap_even_when_proof_finished_before_wait() {
	let second = Duration::from_secs;
	let zero = Duration::ZERO;
	let wait = Instant::now() + second(100);
	let began = wait - second(53);
	let end = wait - second(3);
	let mut done = snapshot(began, 50, end - second(1), second(1));
	done.end = Some(ProofEnd::Proved(end));
	let phase = |at, evidence: Option<&TwinSnapshot>| {
		twin_phase(1, wait, at, evidence, WaitLimits::DEFAULT)
	};
	assert_eq!(
		phase(wait + second(4), Some(&done)),
		Ok([zero, second(50), second(4)])
	);
	assert!(
		phase(wait + BOUND, Some(&done))
			.unwrap_err()
			.0
			.contains("production staging")
	);
	let began = wait + second(10);
	let end = began + second(90);
	let mut crossing = snapshot(began, 90, end - second(1), second(1));
	crossing.end = Some(ProofEnd::Proved(end));
	assert_eq!(
		phase(end + second(4), Some(&crossing)),
		Ok([second(10), second(90), second(4)])
	);
	assert!(phase(end + second(50), Some(&crossing)).is_err());
	let late = snapshot(wait + BOUND, 1, wait + BOUND, zero);
	assert!(
		phase(wait + BOUND, Some(&late))
			.unwrap_err()
			.0
			.contains("lead-up")
	);
	let mut pre_loop = late;
	pre_loop.proof = None;
	pre_loop.end = Some(ProofEnd::Refused {
		at: wait,
		text: "before proofs".into(),
	});
	assert!(phase(wait + second(1), Some(&pre_loop)).is_ok());
	assert!(phase(wait + BOUND, Some(&pre_loop)).is_err());
}

#[test]
fn twin_phase_catches_stalls_between_polls_and_after_last_proof() {
	let began = Instant::now();
	let last = began + Duration::from_secs(40);
	let limits = WaitLimits::DEFAULT;
	let mut state = snapshot(began, 40, last, Duration::from_secs(30));
	state.end = Some(ProofEnd::Proved(last + Duration::from_secs(1)));
	let phase = |now, state: &TwinSnapshot| twin_phase(1, began, now, Some(state), limits);
	assert!(
		phase(last + Duration::from_secs(2), &state)
			.unwrap_err()
			.0
			.contains("stalled")
	);
	state.proof.as_mut().unwrap().max_gap = Duration::from_secs(1);
	state.end = Some(ProofEnd::Proved(last + Duration::from_secs(30)));
	assert!(
		phase(last + Duration::from_secs(31), &state)
			.unwrap_err()
			.0
			.contains("stalled")
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twin_watch_distinguishes_first_middle_and_final_stalls() {
	for at in [0, 3, 16] {
		let mut ordinary = store().await;
		ordinary.write(16).await;
		ordinary.node.data_server.prove_ungrouped_for_test();
		let reference = ordinary.node.data_server.reference_progress_for_test();
		let hold = reference.park_after_for_test(at);
		let watch = ordinary.watch_twin();
		ordinary.due().await;
		tokio::time::timeout(BOUND, hold.reached())
			.await
			.expect("twin reached hold");
		let limits = WaitLimits {
			proof: ComparisonLimits {
				no_progress: Duration::from_millis(250),
				..REFERENCE_LIMITS
			},
			..WaitLimits::DEFAULT
		};
		let result = ordinary.twin_outcome(&watch, limits).await;
		drop(hold);
		drop(watch);
		ordinary.node.shutdown().await.unwrap();
		assert!(
			result
				.unwrap_err()
				.0
				.contains(&format!("stalled at {at} proved"))
		);
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twin_watch_reports_the_hard_cap_while_proofs_progress() {
	let mut ordinary = store().await;
	ordinary.write(24).await;
	ordinary.node.data_server.prove_ungrouped_for_test();
	let reference = ordinary.node.data_server.reference_progress_for_test();
	reference.delay_proofs_for_test(Duration::from_millis(70));
	let watch = ordinary.watch_twin();
	ordinary.due().await;
	let limits = WaitLimits {
		proof: ComparisonLimits {
			hard: Duration::from_millis(900),
			..REFERENCE_LIMITS
		},
		..WaitLimits::DEFAULT
	};
	let result = ordinary.twin_outcome(&watch, limits).await;
	let proved = reference
		.twin_snapshot(watch.invocation())
		.unwrap()
		.proof
		.unwrap()
		.proved;
	reference.delay_proofs_for_test(Duration::ZERO);
	drop(watch);
	ordinary.node.shutdown().await.unwrap();
	assert!(proved > 1);
	assert!(result.unwrap_err().0.contains("hit the hard cap"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn early_outcome_still_expires_under_its_production_bound() {
	let mut early = store().await;
	early.write(16).await;
	let (held, release) = early.hold(PauseStage::CertificationEarlyProofsMade);
	early.due().await;
	reached(&held, "early CertificationEarlyProofsMade").await;
	let result = early.outcome_with_bound(Duration::from_millis(150)).await;
	release.notify_one();
	early.node.shutdown().await.unwrap();
	assert!(result.unwrap_err().0.starts_with("production (early)"));
}

#[tokio::test]
async fn twin_retries_leave_the_first_refusal_and_late_events_alone() {
	let reference = ReferenceProgress::default();
	let old_watch = reference.arm_twin();
	let old = reference.claim_twin().unwrap();
	old.begin().await;
	old.refused("first".into());
	assert!(
		reference.claim_twin().is_none(),
		"a retry got the spent token"
	);
	assert!(
		matches!(reference.twin_snapshot(old_watch.invocation()).unwrap().end, Some(ProofEnd::Refused { text, .. }) if text == "first")
	);
	let watch = reference.arm_twin();
	assert_eq!(watch.invocation(), old_watch.invocation() + 1);
	let current = reference.claim_twin().unwrap();
	current.begin().await;
	old.after_proof().await;
	old.proved();
	old.refused("late".into());
	old.staged(StageAck {
		gid: 1,
		target_digest: [1; 32],
		chunks: Vec::new(),
	});
	let snapshot = reference.twin_snapshot(watch.invocation()).unwrap();
	assert_eq!(snapshot.proof.unwrap().proved, 0);
	assert!(snapshot.end.is_none() && snapshot.ack.is_none());
	current.refused("current".into());
	assert!(
		matches!(reference.twin_snapshot(watch.invocation()).unwrap().end, Some(ProofEnd::Refused { text, .. }) if text == "current")
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_begin_and_foreign_preloop_refusal_do_not_count_as_outcomes() {
	let ordinary = store().await;
	let reference = ordinary.node.data_server.reference_progress_for_test();
	let old_watch = reference.arm_twin();
	reference
		.claim_twin()
		.unwrap()
		.refused("previous pre-loop refusal".into());
	drop(old_watch);
	let watch = ordinary.watch_twin();
	let limits = WaitLimits {
		production: Duration::from_millis(150),
		..WaitLimits::DEFAULT
	};
	let error = ordinary.twin_outcome(&watch, limits).await.unwrap_err();
	assert!(error.0.contains("never began"), "{error:?}");
	reference
		.claim_twin()
		.unwrap()
		.refused("watched pre-loop refusal".into());
	let outcome = ordinary
		.twin_outcome(&watch, WaitLimits::DEFAULT)
		.await
		.unwrap();
	assert_eq!(outcome.expect_refusal(), "watched pre-loop refusal");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twin_proof_without_stage_ack_cannot_adopt_readable_entries() {
	let mut ordinary = store().await;
	ordinary.write(16).await;
	ordinary.due().await;
	let BuildOutcome::Staged(previous) = ordinary.outcome_with_bound(BOUND).await.unwrap() else {
		panic!("untracked setup must stage data");
	};
	assert_eq!(previous.len(), 16);
	let reference = ordinary.node.data_server.reference_progress_for_test();
	let watch = ordinary.watch_twin();
	let run = reference.claim_twin().unwrap();
	run.begin().await;
	run.proved();
	drop(run);
	let limits = WaitLimits {
		production: Duration::from_millis(150),
		..WaitLimits::DEFAULT
	};
	let result = ordinary.twin_outcome(&watch, limits).await;
	assert!(result.unwrap_err().0.contains("no stage acknowledgement"));
}

#[tokio::test]
async fn dropping_claimed_observer_leaves_its_build_running() {
	let reference = ReferenceProgress::default();
	let watch = reference.arm_twin();
	let id = watch.invocation();
	let run = reference.claim_twin().unwrap();
	run.begin().await;
	drop(watch);
	run.after_proof().await;
	run.refused("build finished".into());
	let snapshot = reference.twin_snapshot(id).unwrap();
	assert_eq!(snapshot.proof.unwrap().proved, 1);
	assert!(
		matches!(snapshot.end, Some(ProofEnd::Refused { text, .. }) if text == "build finished")
	);
}

#[tokio::test]
async fn cancelling_claimed_future_publishes_abandonment_and_releases_the_slot() {
	let reference = ReferenceProgress::default();
	let watch = reference.arm_twin();
	let hold = reference.park_after_for_test(0);
	let mut build = Box::pin(async {
		let run = reference.claim_twin().unwrap();
		run.begin().await;
		panic!("fixture should be cancelled at the first proof hold");
	});
	tokio::select! {
		reached = tokio::time::timeout(BOUND, hold.reached()) => reached.expect("claimed build reached hold"),
		_ = &mut build => panic!("claimed build completed before cancellation"),
	}
	drop(build);
	drop(hold);
	let snapshot = reference.twin_snapshot(watch.invocation()).unwrap();
	let now = Instant::now();
	let error = twin_phase(
		watch.invocation(),
		now,
		now,
		Some(&snapshot),
		WaitLimits::DEFAULT,
	)
	.unwrap_err();
	assert!(error.0.contains("abandoned"));
	let next = reference.arm_twin();
	assert_eq!(next.invocation(), watch.invocation() + 1);
	let run = reference.claim_twin().unwrap();
	run.begin().await;
	assert!(
		reference
			.twin_snapshot(next.invocation())
			.unwrap()
			.proof
			.is_some()
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn twin_stage_ack_matches_the_readback_candidate() {
	let mut ordinary = store().await;
	ordinary.write(16).await;
	let versions = ordinary.versions().await;
	ordinary.node.data_server.prove_ungrouped_for_test();
	let watch = ordinary.watch_twin();
	ordinary.due().await;
	let BuildOutcome::Staged(entries) = ordinary
		.twin_outcome(&watch, WaitLimits::DEFAULT)
		.await
		.unwrap()
	else {
		panic!("watched ordinary build must stage its own candidate");
	};
	assert_candidate(&entries, &versions);
}
