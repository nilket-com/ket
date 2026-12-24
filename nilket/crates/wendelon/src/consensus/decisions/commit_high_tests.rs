//! Wendelon ADR 0157 D1 and D2: the greatest commit HLC ever admitted, and the absent answer
//! that carries it. The states built here that no history reaches are refused at decode and
//! install by `consensus/raft_storage/decision_mode_tests.rs`.

use super::*;

fn hlc(physical_ms: u64, logical: u32, node_id: u32) -> HybridTimestamp {
	HybridTimestamp {
		physical_ms,
		logical,
		node_id,
	}
}

fn high(state: &SmState) -> HybridTimestamp {
	decisions(state).commit_high()
}

fn leased() -> SmState {
	let mut state = base(3);
	grant_all(&mut state);
	state
}

/// A one-child table write stamped `commit_hlc`.
fn write_at(state: &SmState, sequence_no: u64, commit_hlc: HybridTimestamp) -> Claim {
	Claim {
		commit_hlc,
		..claim(key(T0, sequence_no), children(state, 1), 0)
	}
}

/// Admits `claim` at T0.
fn admit(state: &mut SmState, claim: &Claim) -> u64 {
	match reserve(state, claim, T0) {
		DecisionResult::Reserved { reservation } => reservation,
		other => panic!("not admitted: {other:?}"),
	}
}

/// D1: an admission raises the high-water to its own commit HLC, compared as the full HLC, and
/// one with a lower HLC leaves it.
#[test]
fn an_admitted_write_raises_the_commit_high_water_and_a_lower_one_does_not_lower_it() {
	let mut state = leased();
	assert_eq!(high(&state), hlc(0, 0, 0), "zero at formation");
	assert!(decisions(&state).placement().is_none());
	for (sequence_no, stamped, expected) in [
		(1, hlc(T0, 0, 1), hlc(T0, 0, 1)),
		(2, hlc(T0 + 2, 0, 1), hlc(T0 + 2, 0, 1)),
		(3, hlc(T0 - 60_000, 9, 9), hlc(T0 + 2, 0, 1)),
		(4, hlc(T0 + 2, 5, 1), hlc(T0 + 2, 5, 1)),
		(5, hlc(T0 + 2, 4, 9), hlc(T0 + 2, 5, 1)),
		(6, hlc(T0 + 2, 5, 2), hlc(T0 + 2, 5, 2)),
	] {
		let write = write_at(&state, sequence_no, stamped);
		admit(&mut state, &write);
		assert_eq!(high(&state), expected, "after {stamped:?}");
		decisions(&state).validate().unwrap();
	}
	let position = point_child(&state, position_of(1));
	let put = Claim {
		commit_hlc: hlc(T0 + 3, 0, 1),
		first_row_position: position.range_start,
		..claim(
			ParentKey {
				namespace: ParentNamespace::Kv,
				..key(T0, 7)
			},
			vec![position],
			0,
		)
	};
	admit(&mut state, &put);
	assert_eq!(high(&state), hlc(T0 + 3, 0, 1), "a KV PUT's");
	decisions(&state).validate().unwrap();
}

#[test]
fn an_admitted_ctas_chunk_raises_the_commit_high_water() {
	let (mut state, mut chunk) =
		crate::consensus::decisions::settlement::tests::begun_chunk_state();
	let before = high(&state);
	chunk.commit_hlc = hlc(T0 + 4, 0, 1);
	assert!(before < chunk.commit_hlc);
	let reservation = admit(&mut state, &chunk);
	assert_eq!(
		decisions(&state).body(reservation).unwrap().admission,
		Admission::CtasChunk
	);
	assert_eq!(high(&state), chunk.commit_hlc);
	decisions(&state).validate().unwrap();
}

#[test]
fn an_admitted_delete_raises_the_commit_high_water() {
	let mut state = leased();
	let write = write_at(&state, 1, hlc(T0 - 10, 0, 1));
	admit(&mut state, &write);
	let delete = delete_claim(&state, 2, 1, T0 - 20);
	assert!(high(&state) < delete.commit_hlc);
	admit(&mut state, &delete);
	assert_eq!(high(&state), delete.commit_hlc);
	decisions(&state).validate().unwrap();
}

/// D1: only an admission moves it. A refused Reserve, a replay under another stamp, a recorded
/// noop, a Finalize and an Abort each leave it.
#[test]
fn a_refusal_a_replay_a_noop_and_a_decision_leave_the_commit_high_water() {
	let mut state = leased();
	let first = write_at(&state, 1, hlc(T0, 0, 1));
	let reservation = admit(&mut state, &first);
	let expected = high(&state);
	let ahead = write_at(&state, 2, hlc(T0 + DECISION_COMMIT_HLC_LEAD_MS + 1, 0, 1));
	assert_eq!(
		reserve(&mut state, &ahead, T0),
		refused(DecisionRefusal::CommitFromFuture)
	);
	assert_eq!(high(&state), expected, "a claim from the future");
	// A KV claim of a two-row child.
	let mut malformed = write_at(&state, 3, hlc(T0 + 1, 0, 1));
	malformed.key.namespace = ParentNamespace::Kv;
	assert_eq!(
		reserve(&mut state, &malformed, T0),
		refused(DecisionRefusal::MalformedClaim)
	);
	assert_eq!(high(&state), expected, "a malformed claim");
	let replay = Claim {
		commit_hlc: hlc(T0 + 1, 0, 1),
		..first.clone()
	};
	assert_eq!(
		reserve(&mut state, &replay, T0),
		DecisionResult::Reserved { reservation }
	);
	assert_eq!(high(&state), expected, "a replay stamped higher");
	let noop = noop_body(&state, 4, 1);
	assert!(matches!(
		record_noop(&mut state, noop),
		DecisionResult::Terminal {
			status: ParentStatus::Noop { .. },
			..
		}
	));
	assert_eq!(high(&state), expected, "a noop");
	finalize(&mut state, &first, quorum_acks(&first, reservation));
	assert_eq!(high(&state), expected, "a Finalize");
	let second = write_at(&state, 5, hlc(T0 + 5, 0, 1));
	let reservation = admit(&mut state, &second);
	abort(&mut state, &second, reservation);
	assert_eq!(
		high(&state),
		second.commit_hlc,
		"an aborted claim's versions may be staged: it counts as admitted"
	);
	decisions(&state).validate().unwrap();
}

/// A state whose one write left no trace but the high-water: its key retired by the floor, its
/// body erased by a certified generation. The second value is that write's commit HLC.
pub(crate) fn pruned_of_every_write() -> (SmState, HybridTimestamp) {
	let (mut state, rsv, dec) = accepted_retired();
	let admitted = decisions(&state).body(rsv).unwrap().claim.commit_hlc;
	assert_eq!(
		propose(&mut state, 1, dec, 0),
		DecisionResult::TargetRecorded { gid: 1 }
	);
	commit_with(&mut state, None);
	let pruned = decisions(&state);
	assert!(pruned.bodies.is_empty() && pruned.keys.is_empty() && pruned.noops.is_empty());
	(state, admitted)
}

/// D1: neither the floor nor a certified generation touches it; D2: the next lookup still says
/// what was admitted.
#[test]
fn the_commit_high_water_outlives_every_record_of_the_write_that_set_it() {
	let (state, admitted) = pruned_of_every_write();
	assert_eq!(high(&state), admitted);
	decisions(&state).validate().unwrap();
	assert_eq!(
		lookup_parent(
			decisions(&state),
			&key(T0 + DECISION_EXPIRY_MS, 2),
			&[9; 32]
		),
		Lookup::Absent {
			eligible: true,
			commit_high: admitted,
		}
	);
}

/// D2: both absent answers carry the high-water of the state they were read from; every other
/// answer keeps its variant and its body.
#[test]
fn only_an_absent_answer_carries_the_commit_high_water() {
	let mut state = leased();
	let first = write_at(&state, 1, hlc(T0 + 7, 3, 1));
	let reservation = admit(&mut state, &first);
	let noop = noop_body(&state, 4, 1);
	let noop_key = noop.key;
	let noop_digest = noop.request_digest;
	record_noop(&mut state, noop);
	let tag = |found: &Lookup| postcard::to_stdvec(found).unwrap()[0];
	let found = |state: &SmState, key: &ParentKey, digest: &[u8; 32]| {
		lookup_parent(decisions(state), key, digest)
	};
	let fresh = key(T0, 99);
	let absent = found(&state, &fresh, &[9; 32]);
	assert_eq!(
		absent,
		Lookup::Absent {
			eligible: true,
			commit_high: first.commit_hlc,
		}
	);
	assert_eq!(tag(&absent), 0);
	let mut aged = state.clone();
	aged.decisions.as_mut().unwrap().floor_ms = T0 + 1;
	assert_eq!(
		found(&aged, &fresh, &[9; 32]),
		Lookup::Absent {
			eligible: false,
			commit_high: first.commit_hlc,
		}
	);
	let record = decisions(&state).body(reservation).unwrap().clone();
	let mut recorded = vec![1u8];
	recorded.extend(postcard::to_stdvec(&record).unwrap());
	let answer = found(&state, &first.key, &first.request_digest);
	assert_eq!(answer, Lookup::Recorded { record });
	assert_eq!(postcard::to_stdvec(&answer).unwrap(), recorded);
	let conflict = found(&state, &first.key, &[1; 32]);
	assert_eq!(postcard::to_stdvec(&conflict).unwrap(), [2], "{conflict:?}");
	let mut malformed = fresh;
	malformed.client_uuid[6] = 0x40;
	let invalid = found(&state, &malformed, &[9; 32]);
	assert_eq!(postcard::to_stdvec(&invalid).unwrap(), [3], "{invalid:?}");
	let noop = found(&state, &noop_key, &noop_digest);
	assert!(matches!(noop, Lookup::Noop { .. }), "{noop:?}");
	assert_eq!(tag(&noop), 4);
	let (settled, receipt, _) = settled_receipt();
	let settled = found(&settled, &receipt.key, &receipt.request_digest);
	assert!(matches!(settled, Lookup::Settled { .. }), "{settled:?}");
	assert_eq!(tag(&settled), 5);
}

/// A state whose one write left only its settled receipt; the claim, and its decision.
fn settled_receipt() -> (SmState, Claim, u64) {
	let mut state = windowed_base();
	let write = write_at(&state, 1, hlc(T0, 3, 1));
	let (_, dec) = accept_claim(&mut state, &write, T0);
	settle_through(&mut state, dec);
	assert!(decisions(&state).bodies.is_empty());
	assert!(matches!(
		record_kind(&state, &write.key),
		Some(RecordKind::Settled(Settlement::Accepted { .. }))
	));
	(state, write, dec)
}

// ============================================================
//  STATES NO HISTORY REACHES (refused at decode and install)
// ============================================================

fn with_high(mut state: SmState, commit_high: HybridTimestamp) -> SmState {
	state.decisions.as_mut().unwrap().commit_high = commit_high;
	state
}

/// A high-water in a state that admitted no write, inside the clock's bound.
pub(crate) fn raised_with_no_admitted_write() -> SmState {
	let state = leased();
	assert!(decisions(&state).placement().is_none());
	with_high(state, hlc(1, 0, 0))
}

/// No high-water in a state that admitted a write whose every record is pruned.
pub(crate) fn zero_after_an_admitted_write() -> SmState {
	with_high(pruned_of_every_write().0, hlc(0, 0, 0))
}

/// A high-water below a retained claim by the last field of the HLC alone.
pub(crate) fn below_a_retained_claim() -> SmState {
	let (state, claim, _) = reserved_parent(1);
	let held = claim.commit_hlc;
	with_high(state, hlc(held.physical_ms, held.logical, held.node_id - 1))
}

/// A high-water below a settled receipt by the logical counter alone, no body retained.
pub(crate) fn below_a_settled_receipt() -> SmState {
	let (state, write, _) = settled_receipt();
	let held = write.commit_hlc;
	with_high(state, hlc(held.physical_ms, held.logical - 1, u32::MAX))
}

/// A high-water `past_ms` past the greatest the clock allows; 0 is that greatest one.
pub(crate) fn past_the_clocks_bound(past_ms: u64) -> SmState {
	let (state, _, _) = reserved_parent(1);
	let latest = decisions(&state).clock_ms + DECISION_COMMIT_HLC_LEAD_MS;
	with_high(state, hlc(latest + past_ms, u32::MAX, u32::MAX))
}

/// A clock at which the high-water's bound is not a time.
pub(crate) fn with_an_overflowing_bound() -> SmState {
	let (mut state, _, _) = reserved_parent(1);
	state.decisions.as_mut().unwrap().clock_ms = u64::MAX - DECISION_COMMIT_HLC_LEAD_MS + 1;
	state
}
