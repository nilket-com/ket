//! Wendelon ADR 0739 reducer controls (7, 8, 11, 12, 13), through applied Raft requests on the
//! decision fixture's three-voter state. Every refusal is compared by the encoded
//! `DecisionState` before and after.

use super::*;
use crate::consensus::decisions::evidence;
use crate::consensus::decisions::tests as fixture;
use crate::consensus::decisions::{AbortBody, Claim, DecisionCommand, Settlement};
use crate::consensus::raft_storage::apply_request_at_index_for_test;
use crate::consensus::{WendelonRequest, WendelonResponse};
use fixture::{T0, TENANT};

/// The state's decision bytes, as a snapshot would encode them.
pub(crate) fn encoded(state: &SmState) -> Vec<u8> {
	postcard::to_stdvec(state.decisions.as_ref().unwrap()).unwrap()
}

fn decisions(state: &SmState) -> &DecisionState {
	state.decisions.as_ref().unwrap()
}

/// The settlement the recorded coordinator would sign for the body at `rsv`.
pub(crate) fn body_for(state: &SmState, rsv: u64) -> SettlementBody {
	let body = decisions(state).body(rsv).unwrap();
	let coordinator = body.claim.coordinator_child().unwrap();
	SettlementBody {
		key: body.claim.key,
		reservation: rsv,
		claim_digest: body.claim_digest,
		coordinator: coordinator.holder,
		lineage: coordinator.lineage,
		reserved_ms: body.reserved_ms,
	}
}

pub(crate) fn settle_command(body: SettlementBody, stamp_ms: u64) -> DecisionCommand {
	let coordinator = body.coordinator;
	DecisionCommand::SettleReserved {
		settlement: fixture::sign_for_test(body, coordinator),
		stamp_ms,
	}
}

fn settle(state: &mut SmState, rsv: u64, stamp_ms: u64) -> DecisionResult {
	let command = settle_command(body_for(state, rsv), stamp_ms);
	fixture::decide(state, command)
}

/// Applies `command` at exactly `index`.
fn decide_at(state: &mut SmState, command: DecisionCommand, index: u64) -> DecisionResult {
	match apply_request_at_index_for_test(state, WendelonRequest::Decision(command), index) {
		WendelonResponse::Decision(result) => result,
		other => panic!("unexpected response {other:?}"),
	}
}

/// `command` is refused `refusal` and the encoded decision state is unchanged.
fn refused_unchanged(state: &mut SmState, command: DecisionCommand, refusal: DecisionRefusal) {
	let before = encoded(state);
	assert_eq!(
		fixture::decide(state, command),
		DecisionResult::Refused(refusal)
	);
	assert_eq!(encoded(state), before, "{refusal:?} changed the state");
}

fn status(state: &SmState, rsv: u64) -> ParentStatus {
	decisions(state).body(rsv).unwrap().status
}

/// The settleable index rebuilt from the bodies equals the maintained one.
fn index_agrees(state: &SmState) {
	assert_eq!(
		derive_settleable(&decisions(state).bodies),
		decisions(state).settleable
	);
	decisions(state).validate().unwrap();
}

#[test]
fn a_reserve_records_its_admission_clock_and_ordinary_branch_and_enters_the_index() {
	let (state, claim, rsv) = fixture::reserved_parent(1);
	let body = decisions(&state).body(rsv).unwrap();
	assert_eq!(body.reserved_ms, T0, "the entry's max(clock, stamp)");
	assert_eq!(body.reserved_ms, decisions(&state).clock_ms());
	assert_eq!(body.admission, Admission::Ordinary);
	let coordinator = claim.children[usize::from(claim.coordinator)].holder;
	assert_eq!(
		decisions(&state)
			.settleable()
			.iter()
			.copied()
			.collect::<Vec<_>>(),
		vec![(coordinator, T0, rsv)]
	);
	index_agrees(&state);
}

/// Control 7: `T - 1` is NotYetSettleable with no change; `T` concludes GraceElapsed at the
/// entry's own index and moves the clock to the stamp; the index entry leaves.
#[test]
fn the_threshold_is_exact_and_a_refusal_changes_nothing() {
	let (mut state, _, rsv) = fixture::reserved_parent(1);
	let threshold = T0 + PARENT_SETTLEMENT_GRACE_MS;
	let early = settle_command(body_for(&state, rsv), threshold - 1);
	refused_unchanged(&mut state, early, DecisionRefusal::NotYetSettleable);
	assert_eq!(status(&state, rsv), ParentStatus::Reserved);
	let at = fixture::peek_index();
	assert_eq!(
		settle(&mut state, rsv, threshold),
		DecisionResult::Terminal {
			reservation: rsv,
			status: ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				dec: at,
			},
		}
	);
	assert_eq!(decisions(&state).clock_ms(), threshold);
	assert!(decisions(&state).settleable().is_empty());
	index_agrees(&state);
	// A late or duplicate settlement answers the existing result with no change (D9).
	let before = encoded(&state);
	assert!(matches!(
		settle(&mut state, rsv, threshold + 1),
		DecisionResult::Terminal {
			status: ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				dec,
			},
			..
		} if dec == at
	));
	assert_eq!(encoded(&state), before);
}

/// Control 7: the ring clock alone can reach `T`: a stamp below `T` concludes once the
/// committed clock is past it.
#[test]
fn the_committed_clock_counts_with_the_stamp() {
	let (mut state, _, rsv) = fixture::reserved_parent(1);
	let threshold = T0 + PARENT_SETTLEMENT_GRACE_MS;
	// Another Reserve, later, moves the committed clock to `T`.
	let later = fixture::claim(fixture::key(T0, 2), fixture::children(&state, 2), 0);
	assert!(matches!(
		fixture::reserve(&mut state, &later, threshold),
		DecisionResult::Reserved { .. }
	));
	assert!(matches!(
		settle(&mut state, rsv, T0),
		DecisionResult::Terminal {
			status: ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				..
			},
			..
		}
	));
	assert_eq!(decisions(&state).clock_ms(), threshold);
	index_agrees(&state);
}

/// Control 11: each refusal leaves the encoded decision state byte-identical.
#[test]
fn every_settlement_refusal_is_failure_atomic() {
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let threshold = T0 + PARENT_SETTLEMENT_GRACE_MS;
	let good = body_for(&state, rsv);
	// NotYetSettleable.
	refused_unchanged(
		&mut state,
		settle_command(good.clone(), threshold - 1),
		DecisionRefusal::NotYetSettleable,
	);
	// SignerMismatch: signed by another node than the body binds.
	refused_unchanged(
		&mut state,
		DecisionCommand::SettleReserved {
			settlement: fixture::sign_for_test(good.clone(), fixture::signer(3)),
			stamp_ms: threshold,
		},
		DecisionRefusal::SignerMismatch,
	);
	// Unverifiable: the right signer, a corrupted signature.
	let mut forged = fixture::sign_for_test(good.clone(), good.coordinator);
	forged.signature[0] ^= 0xff;
	refused_unchanged(
		&mut state,
		DecisionCommand::SettleReserved {
			settlement: forged,
			stamp_ms: threshold,
		},
		DecisionRefusal::Unverifiable,
	);
	// EvidenceMismatch: each bound fact in turn.
	for broken in [
		SettlementBody {
			reserved_ms: good.reserved_ms + 1,
			..good.clone()
		},
		SettlementBody {
			reservation: good.reservation + 1,
			..good.clone()
		},
		SettlementBody {
			lineage: LineageRef {
				generation: good.lineage.generation + 1,
				..good.lineage
			},
			..good.clone()
		},
	] {
		refused_unchanged(
			&mut state,
			settle_command(broken, threshold),
			DecisionRefusal::EvidenceMismatch,
		);
	}
	let other = claim.children[1].holder;
	refused_unchanged(
		&mut state,
		settle_command(
			SettlementBody {
				coordinator: other,
				..good.clone()
			},
			threshold,
		),
		DecisionRefusal::EvidenceMismatch,
	);
	// Conflict: another claim digest under the key.
	refused_unchanged(
		&mut state,
		settle_command(
			SettlementBody {
				claim_digest: [0xee; 32],
				..good.clone()
			},
			threshold,
		),
		DecisionRefusal::Conflict,
	);
	// LogIndexOutOfOrder: an entry at or below the reservation's index.
	let before = encoded(&state);
	assert_eq!(
		decide_at(&mut state, settle_command(good.clone(), threshold), rsv),
		DecisionResult::Refused(DecisionRefusal::LogIndexOutOfOrder)
	);
	assert_eq!(
		encoded(&state),
		before,
		"LogIndexOutOfOrder changed the state"
	);
	// CounterOverflow: a reservation clock within `G` of the top of the range.
	state
		.decisions
		.as_mut()
		.unwrap()
		.set_reserved_ms_for_test(rsv, u64::MAX - 1);
	let overflowing = body_for(&state, rsv);
	refused_unchanged(
		&mut state,
		settle_command(overflowing, u64::MAX),
		DecisionRefusal::CounterOverflow,
	);
	assert_eq!(status(&state, rsv), ParentStatus::Reserved);
}

/// Control 12: neither domain's signature verifies as the other's, and an early Abort still
/// concludes Aborted at once.
#[test]
fn abort_keeps_its_contract_and_the_domains_are_separate() {
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let good = body_for(&state, rsv);
	let abort = AbortBody {
		key: good.key,
		reservation: good.reservation,
		claim_digest: good.claim_digest,
		coordinator: good.coordinator,
		lineage: good.lineage,
	};
	// An Abort signature over the same facts does not verify as a settlement, nor the reverse.
	let abort_signed = fixture::sign_for_test(abort.clone(), good.coordinator);
	let settlement_signed = fixture::sign_for_test(good.clone(), good.coordinator);
	let swapped_settlement = Signed {
		body: good.clone(),
		signer: good.coordinator,
		signature: abort_signed.signature.clone(),
	};
	let swapped_abort = Signed {
		body: abort,
		signer: good.coordinator,
		signature: settlement_signed.signature.clone(),
	};
	assert!(evidence::verify(decisions(&state), &swapped_settlement).is_err());
	assert!(evidence::verify(decisions(&state), &swapped_abort).is_err());
	assert!(evidence::verify(decisions(&state), &settlement_signed).is_ok());
	refused_unchanged(
		&mut state,
		DecisionCommand::SettleReserved {
			settlement: swapped_settlement,
			stamp_ms: T0 + PARENT_SETTLEMENT_GRACE_MS,
		},
		DecisionRefusal::Unverifiable,
	);
	refused_unchanged(
		&mut state,
		DecisionCommand::Abort {
			abort: swapped_abort,
		},
		DecisionRefusal::Unverifiable,
	);
	// An early Abort (before `T`) concludes Aborted, as ADR 0715's item 4 requires.
	let at = fixture::peek_index();
	assert_eq!(
		fixture::decide(&mut state, fixture::abort_command(&claim, rsv)),
		DecisionResult::Terminal {
			reservation: rsv,
			status: ParentStatus::Refused {
				cause: RefusalCause::Aborted,
				dec: at,
			},
		}
	);
	index_agrees(&state);
}

/// Control 13: a lineage closed between the visit and the apply concludes LineageClosed with
/// the clock untouched, and a racing Resolve keeps that one terminal status.
#[test]
fn a_lineage_closed_en_route_concludes_lineage_closed() {
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let command = settle_command(body_for(&state, rsv), T0 + PARENT_SETTLEMENT_GRACE_MS);
	let coordinator = &claim.children[usize::from(claim.coordinator)];
	let range = fixture::universe()
		.into_iter()
		.find(|(_, range)| range.0 == coordinator.lineage.range_start)
		.unwrap();
	fixture::close_by_gap_regrant(&mut state, range.0, range.1);
	let clock = decisions(&state).clock_ms();
	let at = fixture::peek_index();
	assert_eq!(
		fixture::decide(&mut state, command),
		DecisionResult::Terminal {
			reservation: rsv,
			status: ParentStatus::Refused {
				cause: RefusalCause::LineageClosed,
				dec: at,
			},
		}
	);
	assert_eq!(
		decisions(&state).clock_ms(),
		clock,
		"the clock is untouched"
	);
	let before = encoded(&state);
	assert!(matches!(
		fixture::decide(
			&mut state,
			DecisionCommand::Resolve {
				key: claim.key,
				request_digest: claim.request_digest,
			}
		),
		DecisionResult::Terminal { status: ParentStatus::Refused { cause: RefusalCause::LineageClosed, dec }, .. } if dec == at
	));
	assert_eq!(encoded(&state), before);
	index_agrees(&state);
}

/// Control 13: a settlement against an Accepted parent, a parent Refused by each other cause,
/// an erased receipt (matching and non-matching digest) and a Noop key answers the existing
/// result or Conflict, with no change.
#[test]
fn a_settlement_against_a_recorded_outcome_answers_it_or_conflicts() {
	let threshold = T0 + PARENT_SETTLEMENT_GRACE_MS;
	// Accepted.
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let command = settle_command(body_for(&state, rsv), threshold);
	let acks = fixture::quorum_acks(&claim, rsv);
	let DecisionResult::Terminal { status, .. } = fixture::finalize(&mut state, &claim, acks)
	else {
		panic!("finalize");
	};
	assert!(matches!(status, ParentStatus::Accepted { .. }));
	let before = encoded(&state);
	assert_eq!(
		fixture::decide(&mut state, command),
		DecisionResult::Terminal {
			reservation: rsv,
			status,
		}
	);
	assert_eq!(encoded(&state), before);
	// Aborted.
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let command = settle_command(body_for(&state, rsv), threshold);
	let aborted = fixture::decide(&mut state, fixture::abort_command(&claim, rsv));
	let before = encoded(&state);
	assert_eq!(fixture::decide(&mut state, command), aborted);
	assert_eq!(encoded(&state), before);
	// An erased record's receipt: the matching digest answers it, another conflicts.
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let good = body_for(&state, rsv);
	let receipt = Settlement::Refused {
		dec: rsv + 5,
		claim_digest: good.claim_digest,
		cause: RefusalCause::TableDropped,
		kind: crate::consensus::decisions::OperationKind::Write,
	};
	state
		.decisions
		.as_mut()
		.unwrap()
		.settle_key_for_test(&claim.key, receipt);
	let before = encoded(&state);
	assert_eq!(
		fixture::decide(&mut state, settle_command(good.clone(), threshold)),
		DecisionResult::Terminal {
			reservation: rsv,
			status: ParentStatus::Refused {
				cause: RefusalCause::TableDropped,
				dec: rsv + 5,
			},
		}
	);
	assert_eq!(encoded(&state), before);
	refused_unchanged(
		&mut state,
		settle_command(
			SettlementBody {
				claim_digest: [0xee; 32],
				..good
			},
			threshold,
		),
		DecisionRefusal::Conflict,
	);
	// A Noop key conflicts.
	let (mut state, _, rsv) = fixture::reserved_parent(1);
	let good = body_for(&state, rsv);
	state
		.decisions
		.as_mut()
		.unwrap()
		.noop_key_for_test(&good.key);
	refused_unchanged(
		&mut state,
		settle_command(good, threshold),
		DecisionRefusal::Conflict,
	);
	// No record at all: the unrecorded refusal.
	let (mut state, _, rsv) = fixture::reserved_parent(1);
	let mut absent = body_for(&state, rsv);
	absent.key.sequence_no += 100;
	refused_unchanged(
		&mut state,
		settle_command(absent, threshold),
		DecisionRefusal::UnknownParent,
	);
}

fn ctas_declaration(
	sequence_no: u64,
	digest: [u8; 32],
) -> crate::consensus::decisions::ctas::CtasDeclarationBytes {
	crate::consensus::decisions::ctas::encode_declaration(&[
		crate::consensus::decisions::ctas::ChunkDecl {
			sequence_no,
			rows: 4,
			request_digest: digest,
		},
	])
	.unwrap()
}

fn ctas_descriptor(object: crate::schema::TableObjectId) -> crate::schema::TableSchemaDescriptor {
	use arrow::datatypes::{DataType, Field, Schema};
	crate::schema::TableSchemaDescriptor::new_with_layout(
		object,
		1,
		"analytics",
		"copy",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		crate::schema::RowIdentityPolicy::AppendOnly,
		crate::schema::LocalityPolicy::default_table_spread(),
		crate::schema::RecordLayoutPolicy::MultiRow(
			crate::schema::MultiRowLayoutDescriptor::default(),
		),
		crate::schema::SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// Control 8 (reducer form): an ordinary write to A reserves under UUID `U`; then
/// `CtasBegin(U)` begins a chain for a new table B, whose declared chunk reserves. The raw
/// routing predicate now holds for A's body, yet A stays `Ordinary` in its record and in the
/// index, after incremental apply and after a decode rebuild, and settles GraceElapsed; B's
/// chunk is `CtasChunk`, outside the index, and a forged settlement of it is refused
/// OutOfScope with no effect.
/// Control 8's premise, shared with control 15: an ordinary body A under UUID `U` (reserved
/// first), then a chain begun under `U` for a new table B and one of B's declared chunks
/// reserved. Returns the state, A's claim, A's and the chunk's reservations.
pub(crate) fn two_admissions_state() -> (SmState, Claim, u64, u64) {
	let (mut state, a_claim, a, chunk) = begun_chunk();
	let DecisionResult::Reserved { reservation: b } = fixture::reserve(&mut state, &chunk, T0)
	else {
		panic!("B's chunk reserves");
	};
	(state, a_claim, a, b)
}

/// [`two_admissions_state`] before its chunk is reserved: the state and the declared chunk.
pub(crate) fn begun_chunk_state() -> (SmState, Claim) {
	let (state, _, _, chunk) = begun_chunk();
	(state, chunk)
}

fn begun_chunk() -> (SmState, Claim, u64, Claim) {
	let mut state = fixture::base(3);
	fixture::grant_all(&mut state);
	let uuid = fixture::uuid_v7(T0, 0x39);
	let a_claim = fixture::claim(
		ParentKey {
			tenant: TENANT,
			namespace: ParentNamespace::Table(fixture::TABLE),
			client_uuid: uuid,
			sequence_no: 1,
		},
		fixture::children(&state, 2),
		0,
	);
	let DecisionResult::Reserved { reservation: a } = fixture::reserve(&mut state, &a_claim, T0)
	else {
		panic!("A reserves");
	};
	let b_object = crate::schema::TableObjectId::new([0xb0; 16]);
	let chunk_seq = 0x4354_4153_0000_0001;
	let chunk_digest = [0xd0; 32];
	let begun = fixture::decide(
		&mut state,
		DecisionCommand::CtasBegin {
			begin: crate::consensus::decisions::ctas::CtasBegin {
				tenant: TENANT,
				op: uuid,
				fingerprint: [1; 32],
				descriptor: ctas_descriptor(b_object),
				declaration: ctas_declaration(chunk_seq, chunk_digest),
				dispatch_hash: *blake3::hash(&[5; 32]).as_bytes(),
				stamp_ms: T0,
			},
		},
	);
	assert!(
		matches!(
			begun,
			DecisionResult::CtasBegun {
				replayed: false,
				..
			}
		),
		"{begun:?}"
	);
	// The premise: the routing predicate now holds for A's claim.
	assert!(crate::consensus::decisions::ctas::is_chunk(
		decisions(&state),
		&a_claim,
		fixture::TABLE
	));
	let mut chunk: Claim = fixture::claim(
		ParentKey {
			tenant: TENANT,
			namespace: ParentNamespace::Table(b_object),
			client_uuid: uuid,
			sequence_no: chunk_seq,
		},
		fixture::children(&state, 2),
		0,
	);
	// Provisional CTAS chunks have no conflict filter.
	for child in &mut chunk.children {
		child.buckets = Default::default();
	}
	chunk.request_digest = chunk_digest;
	(state, a_claim, a, chunk)
}

#[test]
fn an_ordinary_body_stays_ordinary_after_a_chain_begins_under_its_uuid() {
	let (mut state, a_claim, a, b) = two_admissions_state();
	// The premise: the routing predicate holds for A's claim.
	assert!(crate::consensus::decisions::ctas::is_chunk(
		decisions(&state),
		&a_claim,
		fixture::TABLE
	));
	let check = |state: &SmState| {
		let decided = decisions(state);
		assert_eq!(decided.body(a).unwrap().admission, Admission::Ordinary);
		assert_eq!(decided.body(b).unwrap().admission, Admission::CtasChunk);
		let indexed: Vec<u64> = decided.settleable().iter().map(|entry| entry.2).collect();
		assert_eq!(indexed, vec![a], "A in the index, B's chunk never");
		decided.validate().unwrap();
	};
	check(&state);
	// Rebuild on decode, from the recorded fields only.
	let mut decoded: DecisionState = postcard::from_bytes(&encoded(&state)).unwrap();
	decoded.restore_table_operations().unwrap();
	let mut rebuilt = state.clone();
	rebuilt.decisions = Some(decoded);
	check(&rebuilt);
	assert_eq!(encoded(&rebuilt), encoded(&state));
	// A forged settlement of B's chunk, signed by its coordinator: OutOfScope, no effect.
	let threshold = T0 + PARENT_SETTLEMENT_GRACE_MS;
	let forged = settle_command(body_for(&state, b), threshold);
	refused_unchanged(&mut state, forged, DecisionRefusal::OutOfScope);
	assert_eq!(status(&state, b), ParentStatus::Reserved);
	// A settles after `T`.
	assert!(matches!(
		settle(&mut state, a, threshold),
		DecisionResult::Terminal {
			status: ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				..
			},
			..
		}
	));
	check_after(&state, b);
}

fn check_after(state: &SmState, chunk: u64) {
	assert!(decisions(state).settleable().is_empty());
	assert_eq!(status(state, chunk), ParentStatus::Reserved);
	index_agrees(state);
}

/// D8: the authority passes only for the recorded coordinator's Signer, an open lineage and
/// a due hint; each failing check names its reason.
#[test]
fn the_authority_checks_its_body_signer_lineage_and_hint() {
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let coordinator = claim.children[usize::from(claim.coordinator)].holder;
	let key = fixture::test_key(coordinator.node);
	let due = T0 + PARENT_SETTLEMENT_GRACE_MS;
	let check = |state: &SmState, signer: Signer, hint: u64, rsv: u64| {
		SettlementAuthority::check(state, signer, &key, hint, rsv)
			.map(|authority| authority.reservation())
	};
	assert_eq!(
		check(&state, coordinator, due - 1, rsv),
		Err(SettleSkip::NotYetDue)
	);
	assert_eq!(check(&state, coordinator, due, rsv), Ok(rsv));
	assert_eq!(
		check(&state, claim.children[1].holder, due, rsv),
		Err(SettleSkip::NotOwn)
	);
	assert_eq!(
		check(&state, coordinator, due, rsv + 1),
		Err(SettleSkip::NotReserved)
	);
	// The authority's settlement applies at `T`.
	let authority = SettlementAuthority::check(&state, coordinator, &key, due, rsv).unwrap();
	let crate::network::decision_proposals::ForwardedDecision::SettleReserved { settlement } =
		authority.into_forwarded()
	else {
		panic!("a settlement");
	};
	assert!(matches!(
		fixture::decide(
			&mut state,
			DecisionCommand::SettleReserved {
				settlement,
				stamp_ms: due
			}
		),
		DecisionResult::Terminal {
			status: ParentStatus::Refused {
				cause: RefusalCause::GraceElapsed,
				..
			},
			..
		}
	));
	assert_eq!(
		check(&state, coordinator, due, rsv),
		Err(SettleSkip::NotReserved)
	);
	// A closed coordinator lineage is left to Resolve.
	let (mut state, claim, rsv) = fixture::reserved_parent(1);
	let child = &claim.children[usize::from(claim.coordinator)];
	let range = fixture::universe()
		.into_iter()
		.find(|(_, range)| range.0 == child.lineage.range_start)
		.unwrap();
	fixture::close_by_gap_regrant(&mut state, range.0, range.1);
	assert_eq!(
		check(&state, child.holder, due, rsv),
		Err(SettleSkip::LineageClosed)
	);
}

/// D10: a lap's end is the greatest own entry due by the hint; the walk after the cursor
/// stops at it.
#[test]
fn a_lap_end_and_the_walk_follow_the_index_order() {
	let (mut state, claim, first) = fixture::reserved_parent(1);
	let coordinator = claim.children[usize::from(claim.coordinator)].holder;
	let mut later = Vec::new();
	for (n, stamp) in [(2, T0 + 1_000), (3, T0 + 2_000)] {
		let next = fixture::claim(fixture::key(T0, n), fixture::children(&state, 2), 0);
		let DecisionResult::Reserved { reservation } = fixture::reserve(&mut state, &next, stamp)
		else {
			panic!("reserve");
		};
		later.push((stamp, reservation));
	}
	let decided = decisions(&state);
	assert_eq!(
		lap_end(decided, coordinator, T0 + PARENT_SETTLEMENT_GRACE_MS - 1),
		None
	);
	assert_eq!(
		lap_end(
			decided,
			coordinator,
			T0 + PARENT_SETTLEMENT_GRACE_MS + 1_500
		),
		Some(later[0])
	);
	let end = lap_end(decided, coordinator, u64::MAX).unwrap();
	assert_eq!(end, later[1]);
	assert_eq!(
		next_in_lap(decided, coordinator, None, end),
		Some((T0, first))
	);
	assert_eq!(
		next_in_lap(decided, coordinator, Some((T0, first)), end),
		Some(later[0])
	);
	assert_eq!(next_in_lap(decided, coordinator, Some(end), end), None);
	assert_eq!(
		next_in_lap(decided, coordinator, None, (T0, first)),
		Some((T0, first))
	);
	// Another Signer's range is empty.
	assert_eq!(lap_end(decided, claim.children[1].holder, u64::MAX), None);
}

/// Control 15: `validate` refuses an intentionally inconsistent IN-MEMORY index (an extra
/// entry, a missing entry, a chunk's entry); the index is never serialized, so no bytes can
/// carry one.
#[test]
fn validate_refuses_an_inconsistent_in_memory_index() {
	let (state, _, a, b) = two_admissions_state();
	let valid = decisions(&state).clone();
	valid.validate().unwrap();
	let entry = |rsv: u64| {
		let body = valid.body(rsv).unwrap();
		(
			body.claim.coordinator_child().unwrap().holder,
			body.reserved_ms,
			rsv,
		)
	};
	let mut extra = valid.clone();
	extra
		.settleable_mut_for_test()
		.insert((fixture::signer(3), T0, a + 1_000));
	let mut missing = valid.clone();
	missing.settleable_mut_for_test().remove(&entry(a));
	let mut chunk = valid.clone();
	chunk.settleable_mut_for_test().insert(entry(b));
	for (what, broken) in [("extra", extra), ("missing", missing), ("chunk", chunk)] {
		let error = broken.validate().unwrap_err().to_string();
		assert!(error.contains("settleable index"), "{what}: {error}");
	}
	// Serialization carries no index: an encoding of each equals the valid state's.
	assert_eq!(
		postcard::to_stdvec(&valid).unwrap(),
		postcard::to_stdvec(&{
			let mut extra = valid.clone();
			extra
				.settleable_mut_for_test()
				.insert((fixture::signer(3), T0, a + 1_000));
			extra
		})
		.unwrap()
	);
}

/// Control 15: the immutable admission facts are checked on read: a reservation clock ahead
/// of the clock, reservation clocks decreasing along the reservations, and a CTAS chunk
/// outside a table namespace are each refused.
#[test]
fn the_immutable_admission_facts_are_checked_on_read() {
	let (state, _, a, b) = two_admissions_state();
	let valid = decisions(&state).clone();
	let clock = valid.clock_ms;
	let mut ahead = valid.clone();
	ahead.set_reserved_ms_for_test(a, clock + 1);
	assert!(
		ahead
			.validate()
			.unwrap_err()
			.to_string()
			.contains("ahead of the clock"),
		"ahead"
	);
	let mut decreasing = valid.clone();
	decreasing.set_reserved_ms_for_test(a, clock);
	decreasing.set_reserved_ms_for_test(b, clock - 1);
	assert!(
		decreasing
			.validate()
			.unwrap_err()
			.to_string()
			.contains("decrease"),
		"decreasing"
	);
	let mut kv_chunk = valid.clone();
	let body = kv_chunk.bodies.get_mut(&a).unwrap();
	body.claim.key.namespace = ParentNamespace::Kv;
	body.admission = Admission::CtasChunk;
	assert!(kv_chunk.validate().is_err(), "a moved namespace is refused");
	// The namespace check alone, the digest kept consistent.
	let mut kv_chunk = valid.clone();
	let body = kv_chunk.bodies.get_mut(&a).unwrap();
	body.admission = Admission::CtasChunk;
	body.claim.key.namespace = ParentNamespace::Kv;
	body.claim_digest = crate::consensus::decisions::claim_digest(&body.claim);
	body.claim_bytes = postcard::to_stdvec(&body.claim).unwrap().len() as u64;
	assert!(
		validate_recorded(&kv_chunk)
			.unwrap_err()
			.contains("CTAS chunk outside a table namespace")
	);
}
