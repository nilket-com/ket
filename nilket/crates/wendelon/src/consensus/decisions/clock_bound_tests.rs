//! Wendelon ADR 0157 D1: no accepted command commits a clock on which the commit high-water's
//! bound is not a time, so a state the reducer made is one its own snapshot reads back. The CTAS
//! commands' cases are in `decisions/ctas_tests.rs`.

use super::*;
use crate::consensus::raft_storage::decision_mode_tests::read_back;

/// The last clock on which the commit high-water's bound is a time.
pub(crate) const LAST_CLOCK: u64 = u64::MAX - DECISION_COMMIT_HLC_LEAD_MS;
/// Stamps past it.
const PAST: [u64; 2] = [LAST_CLOCK + 1, u64::MAX];
/// Stamps before it, at it and past it.
const ANY: [u64; 4] = [T0, LAST_CLOCK, PAST[0], PAST[1]];
/// The last time a 48-bit identity names.
const LAST_ISSUED: u64 = (1 << 48) - 1;

/// `state` is `before` in every field; the pattern is exhaustive, so in one added later too.
pub(crate) fn unchanged(state: &SmState, before: &SmState, what: &str) {
	macro_rules! fields {
		($($field:ident),* $(,)?) => {
			let SmState { $($field),* } = state;
			$(assert_eq!($field, &before.$field, "{what}: {}", stringify!($field));)*
		};
	}
	fields!(
		last_applied_log_id,
		last_membership,
		epoch_history,
		leases,
		e_safe_watermarks,
		last_e_safe_index,
		tiered_slabs,
		incarnations,
		op_tables,
		slab_terminal,
		migrations,
		tombstones,
		tenants,
		tenant_keysets,
		revoked_actor_keys,
		table_schemas,
		logical_types,
		secondary_indexes,
		table_lifecycle,
		table_drop_fences,
		table_drop_outcomes,
		ctas_sagas,
		materialization_certificates,
		table_drop_tombstones,
		table_drop_reclaim_debts,
		decisions,
		root_check,
		pd_finalize_indices,
	);
}

/// `state` passes its own validation and comes back whole from its own snapshot.
pub(crate) fn reads_back(state: &SmState, what: &str) {
	if let Err(error) = decisions(state).validate() {
		panic!("{what}: the accepted state is refused: {error}");
	}
	let mut read =
		read_back(state).unwrap_or_else(|error| panic!("{what}: not read back: {error}"));
	// The artifact names its own log position.
	read.last_applied_log_id = state.last_applied_log_id;
	unchanged(&read, state, what);
}

/// From `state`, `command` stamped `last` is accepted, commits that clock and leaves a state that
/// reads back; stamped later, up to the greatest stamp there is, it is refused with the whole
/// state unchanged. The accepted state and its answer.
fn last_accepted_at(
	last: u64,
	state: &SmState,
	command: impl Fn(u64) -> DecisionCommand,
) -> (SmState, DecisionResult) {
	let mut accepted = state.clone();
	let answer = decide(&mut accepted, command(last));
	assert!(
		!matches!(answer, DecisionResult::Refused(_)),
		"at {last}: {answer:?}"
	);
	assert_eq!(decisions(&accepted).clock_ms(), last);
	reads_back(&accepted, "at the last clock");
	for stamp_ms in [last + 1].into_iter().chain(PAST) {
		let mut state_after = state.clone();
		assert_eq!(
			decide(&mut state_after, command(stamp_ms)),
			refused(DecisionRefusal::CounterOverflow),
			"stamped {stamp_ms}"
		);
		unchanged(&state_after, state, "a refused advance");
	}
	(accepted, answer)
}

/// [`last_accepted_at`] the last clock D1 allows.
pub(crate) fn stops_at_the_last_clock(
	state: &SmState,
	command: impl Fn(u64) -> DecisionCommand,
) -> (SmState, DecisionResult) {
	last_accepted_at(LAST_CLOCK, state, command)
}

/// `command` leaves the clock, and the whole state, alone: it answers `expected` whatever its
/// stamp.
pub(crate) fn answers_at_any_stamp(
	state: &SmState,
	command: impl Fn(u64) -> DecisionCommand,
	expected: DecisionResult,
) {
	for stamp_ms in ANY {
		let mut after = state.clone();
		assert_eq!(
			decide(&mut after, command(stamp_ms)),
			expected,
			"stamped {stamp_ms}"
		);
		unchanged(&after, state, "an answer that leaves the clock");
	}
}

fn floor_to(floor_ms: u64) -> impl Fn(u64) -> DecisionCommand {
	move |stamp_ms| DecisionCommand::AdvanceFloor { floor_ms, stamp_ms }
}

/// A formed state at floor 0, and one whose floor would retire a key.
#[test]
fn a_floor_advance_stops_at_the_last_clock() {
	let (raised, answer) = stops_at_the_last_clock(&base(3), floor_to(1));
	assert_eq!(
		answer,
		DecisionResult::FloorAdvanced {
			floor_ms: 1,
			retired_keys: 0,
		}
	);
	// A floor refused for itself keeps that answer.
	for (floor_ms, refusal) in [
		(1, DecisionRefusal::FloorNotAdvanced),
		(u64::MAX, DecisionRefusal::FloorTooRecent),
	] {
		answers_at_any_stamp(&raised, floor_to(floor_ms), refused(refusal));
	}
	let (mut state, claim, reservation) = reserved_parent(1);
	finalize(&mut state, &claim, quorum_acks(&claim, reservation));
	let (retired, answer) = stops_at_the_last_clock(&state, floor_to(T0));
	assert_eq!(
		answer,
		DecisionResult::FloorAdvanced {
			floor_ms: T0,
			retired_keys: 1,
		}
	);
	assert_eq!(decisions(&state).retry_keys(), 1);
	assert_eq!(decisions(&retired).retry_keys(), 0);
}

/// A grant that begins a generation, by the batch's stamp; a renewal begins none and leaves the
/// clock.
#[test]
fn a_granted_generation_stops_at_the_last_clock() {
	let state = base(3);
	let (holder, range) = universe()[0];
	let granted_at = |state: &SmState, stamp_ms: u64, expiry: u64| {
		let mut after = state.clone();
		let batch = lease_batch_at(state, stamp_ms, vec![lease(holder, range, 0, expiry)]);
		let answer = granted(apply_next(&mut after, batch));
		(after, answer)
	};
	let (accepted, answer) = granted_at(&state, LAST_CLOCK, 1_000);
	assert_eq!(answer, WendelonResponse::Success);
	assert_eq!(decisions(&accepted).clock_ms(), LAST_CLOCK);
	assert_eq!(decisions(&accepted).lineages[&range.0].floor_ms, u64::MAX);
	reads_back(&accepted, "a generation begun at the last clock");
	for stamp_ms in PAST {
		let (after, answer) = granted_at(&state, stamp_ms, 1_000);
		assert_eq!(answer, WendelonResponse::LeaseDenied, "stamped {stamp_ms}");
		unchanged(&after, &state, "a denied grant");
	}
	let (ordinary, _) = granted_at(&state, T0, 1_000);
	for stamp_ms in ANY {
		let (renewed, answer) = granted_at(&ordinary, stamp_ms, 2_000);
		assert_eq!(answer, WendelonResponse::Success, "stamped {stamp_ms}");
		assert_eq!(decisions(&renewed), decisions(&ordinary), "a renewal");
	}
}

/// A takeover's protection ends after its clock by more than the commit lead, so it stops sooner;
/// here by the shortest protection there is.
#[test]
fn a_takeover_stops_where_its_protection_is_the_last_time() {
	let (state, claim, _) = reserved_parent(1);
	let child = claim.children[usize::from(claim.coordinator)].clone();
	let range_start = child.lineage.range_start;
	let generation = decisions(&state).lineages[&range_start].generation;
	let successor = (1..=3).find(|id| *id != child.holder.node).unwrap();
	let takeover = |stamp_ms| DecisionCommand::TakeOverLineage {
		takeover: sign_for_test(
			TakeOverBody {
				range_start,
				generation,
				successor: signer(successor),
			},
			signer(successor),
		),
		stamp_ms,
	};
	let last = u64::MAX - TAKEOVER_PROTECT_MIN_MS;
	assert!(last < LAST_CLOCK);
	let (taken, answer) = last_accepted_at(last, &state, takeover);
	assert!(
		matches!(answer, DecisionResult::TookOver { .. }),
		"{answer:?}"
	);
	assert_eq!(
		decisions(&taken).lineages[&range_start].protected_until_ms,
		u64::MAX
	);
	// The generation it ended is refused as stale, whatever the stamp.
	answers_at_any_stamp(&taken, takeover, refused(DecisionRefusal::TakeoverStale));
}

/// A new key is judged on its issuance, 48 bits of milliseconds, so the clock its Reserve or noop
/// commits is at most the expiry past that: no last clock is in reach of either.
#[test]
fn a_new_keys_clock_stops_at_its_identitys_expiry() {
	let mut state = base(3);
	grant_all(&mut state);
	let write = claim(key(LAST_ISSUED, 1), children(&state, 2), 0);
	let holder = write.children[0].holder;
	let reserve = |stamp_ms| DecisionCommand::Reserve {
		claim: sign_for_test(write.clone(), holder),
		stamp_ms,
	};
	let body = NoopBody {
		key: key(LAST_ISSUED, 2),
		..noop_body(&state, 2, 1)
	};
	let noop = |stamp_ms| DecisionCommand::RecordNoop {
		noop: sign_for_test(body.clone(), body.coordinator),
		stamp_ms,
	};
	let last = LAST_ISSUED + DECISION_EXPIRY_MS - 1;
	for (what, command) in [
		("a Reserve", &reserve as &dyn Fn(u64) -> DecisionCommand),
		("a noop", &noop),
	] {
		let mut accepted = state.clone();
		let answer = decide(&mut accepted, command(last));
		assert!(
			!matches!(answer, DecisionResult::Refused(_)),
			"{what}: {answer:?}"
		);
		assert_eq!(decisions(&accepted).clock_ms(), last, "{what}");
		reads_back(&accepted, what);
		for (stamp_ms, refusal) in [
			(last + 1, DecisionRefusal::OutcomeUnavailable),
			(LAST_CLOCK, DecisionRefusal::CounterOverflow),
			(PAST[0], DecisionRefusal::CounterOverflow),
			(PAST[1], DecisionRefusal::CounterOverflow),
		] {
			let mut after = state.clone();
			assert_eq!(
				decide(&mut after, command(stamp_ms)),
				refused(refusal),
				"{what} stamped {stamp_ms}"
			);
			unchanged(&after, &state, what);
		}
		// Recorded, the same command answers whatever its stamp.
		let recorded = decide(&mut accepted.clone(), command(T0));
		assert!(
			!matches!(recorded, DecisionResult::Refused(_)),
			"{what}: {recorded:?}"
		);
		answers_at_any_stamp(&accepted, command, recorded);
	}
}

#[test]
fn a_settlement_stops_at_the_last_clock() {
	use crate::consensus::decisions::settlement::tests::{body_for, settle_command};
	let (state, claim, reservation) = reserved_parent(1);
	let body = body_for(&state, reservation);
	let settle = |stamp_ms| settle_command(body.clone(), stamp_ms);
	let (settled, answer) = stops_at_the_last_clock(&state, settle);
	assert!(
		matches!(
			answer,
			DecisionResult::Terminal {
				status: ParentStatus::Refused {
					cause: RefusalCause::GraceElapsed,
					..
				},
				..
			}
		),
		"{answer:?}"
	);
	// A replay answers the recorded status, whatever its stamp.
	answers_at_any_stamp(&settled, settle, answer);
	// A closed lineage concludes the parent with the clock untouched, whatever the stamp.
	let mut closed = state.clone();
	let start = claim.children[usize::from(claim.coordinator)]
		.lineage
		.range_start;
	let (holder, range) = universe()
		.into_iter()
		.find(|(_, range)| range.0 == start)
		.unwrap();
	close_by_gap_regrant(&mut closed, holder, range);
	for stamp_ms in ANY {
		let mut after = closed.clone();
		let answer = decide(&mut after, settle(stamp_ms));
		assert!(
			matches!(
				answer,
				DecisionResult::Terminal {
					status: ParentStatus::Refused {
						cause: RefusalCause::LineageClosed,
						..
					},
					..
				}
			),
			"stamped {stamp_ms}: {answer:?}"
		);
		assert_eq!(decisions(&after).clock_ms(), decisions(&closed).clock_ms());
	}
}

#[test]
fn a_generation_target_stops_at_the_last_clock() {
	let (state, _, dec) = accepted_retired();
	let propose = |gid, window_ms| {
		let state = &state;
		move |stamp_ms| DecisionCommand::ProposeTarget {
			target: generations::Target {
				retention: cut(window_ms, stamp_ms, 0),
				..target(state, gid, dec, 0)
			},
		}
	};
	let (_, answer) = stops_at_the_last_clock(&state, propose(1, 0));
	assert_eq!(answer, DecisionResult::TargetRecorded { gid: 1 });
	// A target refused for itself keeps that answer.
	for (gid, window_ms, refusal) in [
		(2, 0, DecisionRefusal::StaleGeneration),
		(1, WINDOW_MS, DecisionRefusal::RetentionCutInadmissible),
	] {
		answers_at_any_stamp(&state, propose(gid, window_ms), refused(refusal));
	}
}
