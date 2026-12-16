//! Wendelon ADR 0739: a Reserved parent admitted as an ordinary parent is settled by its
//! recorded coordinator once the ring clock reaches its reservation's admission clock plus
//! [`PARENT_SETTLEMENT_GRACE_MS`]. The coordinator schedules from a local hint; only the
//! healthy leader's stamp and [`settle_reserved`] decide time. First-terminal-wins decides
//! every race, and Abort, Finalize, Resolve and Takeover are unchanged.

use std::collections::{BTreeMap, BTreeSet};

use ed25519_dalek::SigningKey;
use serde::{Deserialize, Serialize};

use crate::consensus::decisions::{
	Admission, DecisionRefusal, DecisionResult, DecisionState, LineageRef,
	PARENT_SETTLEMENT_GRACE_MS, ParentKey, ParentNamespace, ParentRecord, ParentStatus, RecordKind,
	RefusalCause, Signed, Signer,
};
use crate::consensus::raft_storage::SmState;

/// D4: what the recorded coordinator signs. Every field is copied from the record, so
/// apply binds the signature to that exact reservation, claim, coordinator incarnation,
/// coordinator lineage and anchor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementBody {
	pub key: ParentKey,
	pub reservation: u64,
	pub claim_digest: [u8; 32],
	pub coordinator: Signer,
	pub lineage: LineageRef,
	pub reserved_ms: u64,
}

impl crate::consensus::decisions::evidence::Evidence for SettlementBody {
	/// Distinct from Abort's, so neither signature verifies as the other (D5).
	const DOMAIN: &'static str = "wendelon parent decision reserved settlement v1";
	fn bound_signer(&self) -> Option<Signer> {
		Some(self.coordinator)
	}
}

/// D10: a body's index entry, `(recorded coordinator, reserved_ms, rsv)`, when it was
/// admitted `Ordinary`. From the recorded fields only, so incremental maintenance and
/// rebuild agree (I7); the caller decides the status.
pub(crate) fn settleable_entry(body: &ParentRecord) -> Option<(Signer, u64, u64)> {
	if body.admission != Admission::Ordinary {
		return None;
	}
	let coordinator = body.claim.coordinator_child()?;
	Some((coordinator.holder, body.reserved_ms, body.rsv))
}

/// D10: the index the bodies imply: every Reserved body admitted `Ordinary`.
pub(crate) fn derive_settleable(
	bodies: &BTreeMap<u64, ParentRecord>,
) -> BTreeSet<(Signer, u64, u64)> {
	bodies
		.values()
		.filter(|body| body.status == ParentStatus::Reserved)
		.filter_map(settleable_entry)
		.collect()
}

/// D2, I2: the immutable admission facts a decoded state (an installed snapshot included)
/// must hold: every `reserved_ms` at most the applied clock and non-decreasing in `rsv`,
/// and `CtasChunk` only in a table namespace.
pub(crate) fn validate_recorded(decisions: &DecisionState) -> Result<(), String> {
	let mut previous = 0u64;
	for body in decisions.bodies.values() {
		if body.reserved_ms > decisions.clock_ms {
			return Err(format!(
				"decisions: a reservation clock {} is ahead of the clock {}",
				body.reserved_ms, decisions.clock_ms
			));
		}
		if body.reserved_ms < previous {
			return Err("decisions: reservation clocks decrease along the reservations".into());
		}
		previous = body.reserved_ms;
		if body.admission == Admission::CtasChunk
			&& !matches!(body.claim.key.namespace, ParentNamespace::Table(_))
		{
			return Err("decisions: a CTAS chunk outside a table namespace".into());
		}
	}
	Ok(())
}

/// D4: applies a `SettleReserved` at `log_index`, in the order of the decision's table.
/// Steps 1 to 6 and 8 write nothing; step 7 writes a terminal `LineageClosed`, step 9 the
/// clock and a terminal `GraceElapsed`. Every check, the log-index check included, runs
/// before any state is written, so a refusal leaves the state unchanged (I8).
pub(crate) fn settle_reserved(
	state: &SmState,
	decisions: &mut DecisionState,
	signed: &Signed<SettlementBody>,
	stamp_ms: u64,
	log_index: u64,
) -> Result<DecisionResult, DecisionRefusal> {
	use crate::consensus::decisions::{
		any_lineage_closed, conclude, evidence, existing_result, unrecorded,
	};
	// 1. The key, as Abort reads it: no entry, a noop, or an erased record's receipt.
	let Some(entry) = decisions.keys.get(&signed.body.key).copied() else {
		return Err(unrecorded(decisions, &signed.body.key));
	};
	match entry.record {
		RecordKind::Body => {}
		RecordKind::Noop => return Err(DecisionRefusal::Conflict),
		RecordKind::Settled(settled) => {
			return match settled.claim_digest() {
				Some(digest) if digest == signed.body.claim_digest => Ok(existing_result(
					entry.reservation,
					settled.status(entry.reservation),
				)),
				_ => Err(DecisionRefusal::Conflict),
			};
		}
	}
	// 2. The body: another claim conflicts; a terminal one answers as recorded.
	let body = &decisions.bodies[&entry.reservation];
	if body.claim_digest != signed.body.claim_digest {
		return Err(DecisionRefusal::Conflict);
	}
	if body.status.is_terminal() {
		return Ok(existing_result(entry.reservation, body.status));
	}
	// 3. The signature, in this domain, against the exact signer incarnation's key.
	let verified = evidence::verify(decisions, signed)?;
	let settlement = verified.body();
	// 4. Bound to the body's coordinator child and anchor.
	let coordinator = body
		.claim
		.coordinator_child()
		.expect("a reserved claim names its coordinator");
	if settlement.reservation != entry.reservation
		|| settlement.coordinator != coordinator.holder
		|| settlement.lineage != coordinator.lineage
		|| settlement.reserved_ms != body.reserved_ms
	{
		return Err(DecisionRefusal::EvidenceMismatch);
	}
	// 5. Scope: the recorded admission, never a re-derived routing predicate.
	if body.admission == Admission::CtasChunk {
		return Err(DecisionRefusal::OutOfScope);
	}
	// 6. The log index, so `conclude` below cannot fail after a write.
	if log_index <= entry.reservation {
		return Err(DecisionRefusal::LogIndexOutOfOrder);
	}
	// 7. A closed bound lineage concludes, the clock untouched.
	if any_lineage_closed(state, decisions, &body.claim) {
		return conclude(
			decisions,
			entry.reservation,
			Some(RefusalCause::LineageClosed),
			log_index,
		);
	}
	// 8. The ring clock with the leader's stamp against the threshold.
	let now = decisions.clock_ms.max(stamp_ms);
	let threshold = body
		.reserved_ms
		.checked_add(PARENT_SETTLEMENT_GRACE_MS)
		.ok_or(DecisionRefusal::CounterOverflow)?;
	if now < threshold {
		return Err(DecisionRefusal::NotYetSettleable);
	}
	// 9. The clock, refused with nothing changed where the commit high-water's bound on it is not
	// a time (Wendelon ADR 0157 D1); then the terminal status, which cannot fail after step 6.
	decisions.clock_ms = decisions.raised_clock(stamp_ms)?;
	conclude(
		decisions,
		entry.reservation,
		Some(RefusalCause::GraceElapsed),
		log_index,
	)
}

/// D8, D10: why a visit's check did not pass. Counted and logged; never evidence about the
/// parent beyond this visit's one applied-state read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SettleSkip {
	/// The body is absent or no longer Reserved.
	NotReserved,
	/// The coordinator lineage is closed for this Signer (an old generation included):
	/// left to Resolve.
	LineageClosed,
	/// The hint is below the threshold (the local clock stepped back).
	NotYetDue,
	/// Not this Signer's coordinator child, or not admitted `Ordinary`. The index holds
	/// neither for this Signer's range; counted rather than assumed.
	NotOwn,
}

impl SettleSkip {
	pub(crate) fn label(self) -> &'static str {
		match self {
			Self::NotReserved => "not_reserved",
			Self::LineageClosed => "lineage_closed",
			Self::NotYetDue => "not_yet_due",
			Self::NotOwn => "not_own",
		}
	}
}

/// D8: the authority to propose one settlement. [`SettlementAuthority::check`] is its only
/// constructor; it reads one applied-state snapshot and yields the body copied from the
/// record, signed with this incarnation's decision key.
pub(crate) struct SettlementAuthority {
	settlement: Signed<SettlementBody>,
}

impl SettlementAuthority {
	/// Passes only if the body at `rsv` is Reserved and admitted `Ordinary`, its
	/// coordinator child's holder is `signer` (node and incarnation), that lineage is open
	/// for it, and `reserved_ms + G <= hint_ms`. The hint schedules; it never decides time.
	pub(crate) fn check(
		state: &SmState,
		signer: Signer,
		key: &SigningKey,
		hint_ms: u64,
		rsv: u64,
	) -> Result<Self, SettleSkip> {
		let decisions = state.decisions.as_ref().ok_or(SettleSkip::NotReserved)?;
		let body = decisions.body(rsv).ok_or(SettleSkip::NotReserved)?;
		if body.status != ParentStatus::Reserved {
			return Err(SettleSkip::NotReserved);
		}
		let coordinator = body.claim.coordinator_child().ok_or(SettleSkip::NotOwn)?;
		if body.admission != Admission::Ordinary || coordinator.holder != signer {
			return Err(SettleSkip::NotOwn);
		}
		if !crate::consensus::decisions::lineage_open(state, decisions, coordinator.lineage, signer)
		{
			return Err(SettleSkip::LineageClosed);
		}
		let due = body
			.reserved_ms
			.checked_add(PARENT_SETTLEMENT_GRACE_MS)
			.is_some_and(|threshold| threshold <= hint_ms);
		if !due {
			return Err(SettleSkip::NotYetDue);
		}
		let settlement = crate::consensus::decisions::evidence::sign(
			key,
			SettlementBody {
				key: body.claim.key,
				reservation: body.rsv,
				claim_digest: body.claim_digest,
				coordinator: signer,
				lineage: coordinator.lineage,
				reserved_ms: body.reserved_ms,
			},
			signer,
		);
		Ok(Self { settlement })
	}

	/// The reservation this authority settles.
	pub(crate) fn reservation(&self) -> u64 {
		self.settlement.body.reservation
	}

	/// The full key, for the proposal's log line.
	pub(crate) fn key(&self) -> ParentKey {
		self.settlement.body.key
	}

	/// The only production `ForwardedDecision::SettleReserved` (D5).
	pub(crate) fn into_forwarded(self) -> crate::network::decision_proposals::ForwardedDecision {
		crate::network::decision_proposals::ForwardedDecision::SettleReserved {
			settlement: self.settlement,
		}
	}
}

/// D10: a lap's end, captured at its start: the greatest of `signer`'s entries whose
/// `reserved_ms + G <= hint_ms`, as `(reserved_ms, rsv)`. `None`: no eligible own entry.
pub(crate) fn lap_end(
	decisions: &DecisionState,
	signer: Signer,
	hint_ms: u64,
) -> Option<(u64, u64)> {
	let latest = hint_ms.checked_sub(PARENT_SETTLEMENT_GRACE_MS)?;
	decisions
		.settleable
		.range((signer, 0, 0)..=(signer, latest, u64::MAX))
		.next_back()
		.map(|(_, reserved_ms, rsv)| (*reserved_ms, *rsv))
}

/// D10: the first of `signer`'s entries strictly after `after` (from its lowest when
/// `None`) and at or below `end`, as `(reserved_ms, rsv)`.
pub(crate) fn next_in_lap(
	decisions: &DecisionState,
	signer: Signer,
	after: Option<(u64, u64)>,
	end: (u64, u64),
) -> Option<(u64, u64)> {
	use std::ops::Bound;
	let low = match after {
		None => Bound::Included((signer, 0, 0)),
		Some((reserved_ms, rsv)) => Bound::Excluded((signer, reserved_ms, rsv)),
	};
	decisions
		.settleable
		.range((low, Bound::Included((signer, end.0, end.1))))
		.next()
		.map(|(_, reserved_ms, rsv)| (*reserved_ms, *rsv))
}

#[cfg(test)]
#[path = "settlement_tests.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "settlement_model_tests.rs"]
mod model_tests;
