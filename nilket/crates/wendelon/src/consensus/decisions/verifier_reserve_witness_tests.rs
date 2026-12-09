//! The verifier fixture's exact Reserve refusal and the applied grant that closed its claim.

use super::{
	Claim, DecisionCommand, DecisionRefusal, DecisionResult, GrantEffect, ParentKey, Signed,
	Signer, claim_digest, current_epoch, current_incarnation,
};
use crate::consensus::core::{WendelonRequest, WendelonResponse};
use crate::consensus::raft_storage::SmState;
use crate::network::decision_proposals::{ProposalOutcome, ProposalResponse};
use crate::schema::{HybridTimestamp, LeaseDescriptor};
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Range {
	start: u64,
	end: u64,
	epoch: u64,
	holder: Signer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Lease {
	range: Range,
	generation: u64,
	start: HybridTimestamp,
	expiry: HybridTimestamp,
}

impl Lease {
	fn applied(state: &SmState, start: u64) -> Option<Self> {
		let lineage = state.decisions.as_ref()?.lineages().get(&start)?;
		let lease = state.leases.get(&start)?;
		let holder = Signer {
			node: lineage.holder.id,
			incarnation: lineage.incarnation,
		};
		if (
			lease.range_start,
			lease.range_end,
			lease.epoch,
			lease.holder,
		) != (start, lineage.range_end, lineage.epoch, lineage.holder)
			|| current_epoch(state) != Some(lineage.epoch)
			|| current_incarnation(state, holder.node) != Some(holder.incarnation)
		{
			return None;
		}
		Some(Self {
			range: Range {
				start,
				end: lease.range_end,
				epoch: lease.epoch,
				holder,
			},
			generation: lineage.generation,
			start: lease.lease_start,
			expiry: lease.lease_expiry,
		})
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Selected {
	body: [u8; 32],
	applied_index: u64,
	lease: Lease,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ClaimIdentity {
	body: [u8; 32],
	signature: blake3::Hash,
	signer: Signer,
}

impl ClaimIdentity {
	fn of(claim: &Signed<Claim>) -> Self {
		Self {
			body: claim_digest(&claim.body),
			signature: blake3::hash(&claim.signature),
			signer: claim.signer,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Transition {
	// The last applied index at entry to the grant, before its old lease is overwritten.
	predecessor: u64,
	previous: Lease,
	granted: Lease,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Refusal {
	index: u64,
	claim: ClaimIdentity,
	lease: Lease,
}

#[derive(Debug, Default)]
struct Evidence {
	selected: Option<Selected>,
	submitted: Option<ClaimIdentity>,
	transition: Option<Transition>,
	refusal: Option<Refusal>,
	answered_index: Option<u64>,
	ambiguous: bool,
}

struct Watched {
	key: ParentKey,
	evidence: Mutex<Evidence>,
}

static WATCHED: Mutex<BTreeMap<ParentKey, Arc<Watched>>> = Mutex::new(BTreeMap::new());

tokio::task_local! {
	static ATTEMPT: Arc<Watched>;
}

/// One call for one exact write key. Dropping the watch retires its applied-state observation.
pub(crate) struct Watch(Arc<Watched>);

impl Watch {
	pub(crate) fn new(key: ParentKey) -> Self {
		let watched = Arc::new(Watched {
			key,
			evidence: Mutex::new(Evidence::default()),
		});
		let mut slots = WATCHED.lock().unwrap();
		let std::collections::btree_map::Entry::Vacant(slot) = slots.entry(key) else {
			panic!("the verifier already has an active Reserve watch for {key:?}");
		};
		slot.insert(watched.clone());
		Self(watched)
	}

	pub(crate) async fn run<T>(&self, attempt: impl Future<Output = T>) -> T {
		ATTEMPT.scope(self.0.clone(), attempt).await
	}

	pub(crate) fn require_lineage_gap(&self) {
		let observed = self.0.evidence.lock().unwrap();
		let (Some(pick), Some(submitted), Some(grant), Some(refusal), Some(index)) = (
			observed.selected,
			observed.submitted,
			observed.transition,
			observed.refusal,
			observed.answered_index,
		) else {
			panic!(
				"incomplete Reserve/LineageClosed evidence for {:?}: {observed:?}",
				self.0.key
			);
		};
		assert!(
			!observed.ambiguous
				&& pick.body == submitted.body
				&& submitted == refusal.claim
				&& submitted.signer == pick.lease.range.holder
				&& index == refusal.index
				&& pick.applied_index <= grant.predecessor
				&& grant.predecessor < index
				&& pick.lease.range == grant.previous.range
				&& grant.previous.range == grant.granted.range
				&& grant.granted.range == refusal.lease.range
				&& pick.lease.generation == grant.previous.generation
				&& grant.previous.generation < grant.granted.generation
				&& grant.granted.generation == refusal.lease.generation
				&& pick.lease.expiry <= grant.previous.expiry
				&& grant.previous.expiry <= grant.granted.start,
			"unbound Reserve/LineageClosed for {:?}: {observed:?}",
			self.0.key
		);
		eprintln!(
			"ADR 0140 bound Reserve/LineageClosed for {:?}: {observed:?}",
			self.0.key
		);
	}
}

impl Drop for Watch {
	fn drop(&mut self) {
		WATCHED.lock().unwrap().remove(&self.0.key);
	}
}

pub(crate) fn watching_attempt() -> bool {
	ATTEMPT.try_with(|_| ()).is_ok()
}

/// Wendelon ADR 0149: what [`selected`] compares, owned, from the state read that chose the
/// claim's facts.
#[derive(Clone, Debug, Default)]
pub(crate) struct Seen {
	leases: BTreeMap<u64, Option<Lease>>,
	applied_index: Option<u64>,
}

/// Under the state read that chose the claim's facts: each selected lineage's applied lease,
/// and the applied index. Nothing is read outside a watched attempt.
pub(crate) fn seen(state: &SmState, lineages: impl IntoIterator<Item = u64>) -> Seen {
	if !watching_attempt() {
		return Seen::default();
	}
	Seen {
		leases: lineages
			.into_iter()
			.map(|start| (start, Lease::applied(state, start)))
			.collect(),
		applied_index: state.last_applied_log_id.map(|applied| applied.index),
	}
}

/// After the claim is assembled, against what its facts' state read saw. The fixture has one
/// child on one voter.
pub(crate) fn selected(seen: &Seen, claim: Option<&Claim>) {
	let _ = ATTEMPT.try_with(|watched| {
		let Some(claim) = claim.filter(|claim| claim.key == watched.key) else {
			return;
		};
		let [child] = claim.children.as_slice() else {
			return;
		};
		let Some(lease) = seen
			.leases
			.get(&child.lineage.range_start)
			.copied()
			.flatten()
		else {
			return;
		};
		let Some(applied_index) = seen.applied_index else {
			return;
		};
		if child.holder != lease.range.holder
			|| child.lineage.generation != lease.generation
			|| child.range_start < lease.range.start
			|| child.range_end > lease.range.end
		{
			return;
		}
		let mut evidence = watched.evidence.lock().unwrap();
		evidence.ambiguous |= evidence
			.selected
			.replace(Selected {
				body: claim_digest(claim),
				applied_index,
				lease,
			})
			.is_some();
	});
}

pub(crate) fn submitted(claim: &Signed<Claim>) {
	let _ = ATTEMPT.try_with(|watched| {
		if watched.key == claim.body.key {
			let mut evidence = watched.evidence.lock().unwrap();
			evidence.ambiguous |= evidence
				.submitted
				.replace(ClaimIdentity::of(claim))
				.is_some();
		}
	});
}

pub(crate) fn answered(answer: &ProposalResponse) {
	let ProposalResponse::Applied {
		outcome: ProposalOutcome::Decision(DecisionResult::Refused(DecisionRefusal::LineageClosed)),
		log_index,
	} = answer
	else {
		return;
	};
	let _ = ATTEMPT.try_with(|watched| {
		let mut evidence = watched.evidence.lock().unwrap();
		evidence.ambiguous |= evidence.answered_index.replace(*log_index).is_some();
	});
}

/// Called only at the accepted grant write, under the apply lock before the old lease is lost.
pub(crate) fn grant(state: &SmState, lease: &LeaseDescriptor, effect: GrantEffect) {
	let GrantEffect::NewLineage {
		generation,
		incarnation,
		..
	} = effect
	else {
		return;
	};
	let Some(predecessor) = state.last_applied_log_id else {
		return;
	};
	let Some(previous) = Lease::applied(state, lease.range_start) else {
		return;
	};
	if previous.range.holder.incarnation != incarnation
		|| previous.range.holder.node != lease.holder.id
		|| previous.range.epoch != lease.epoch
		|| previous.range.end != lease.range_end
	{
		return;
	}
	let transition = Transition {
		predecessor: predecessor.index,
		previous,
		granted: Lease {
			range: previous.range,
			generation,
			start: lease.lease_start,
			expiry: lease.lease_expiry,
		},
	};
	for watched in WATCHED.lock().unwrap().values() {
		let mut evidence = watched.evidence.lock().unwrap();
		if evidence.selected.is_some_and(|pick| {
			pick.lease.range == previous.range && pick.applied_index <= predecessor.index
		}) {
			evidence.ambiguous |= evidence.transition.replace(transition).is_some();
		}
	}
}

pub(crate) fn applied(
	state: &SmState,
	index: u64,
	request: &WendelonRequest,
	answer: &WendelonResponse,
) {
	let (
		WendelonRequest::Decision(DecisionCommand::Reserve { claim, .. }),
		WendelonResponse::Decision(DecisionResult::Refused(DecisionRefusal::LineageClosed)),
	) = (request, answer)
	else {
		return;
	};
	let watched = WATCHED.lock().unwrap().get(&claim.body.key).cloned();
	let Some(watched) = watched else {
		return;
	};
	let [child] = claim.body.children.as_slice() else {
		return;
	};
	let Some(lease) = Lease::applied(state, child.lineage.range_start) else {
		return;
	};
	let mut evidence = watched.evidence.lock().unwrap();
	evidence.ambiguous |= evidence
		.refusal
		.replace(Refusal {
			index,
			claim: ClaimIdentity::of(claim),
			lease,
		})
		.is_some();
}
