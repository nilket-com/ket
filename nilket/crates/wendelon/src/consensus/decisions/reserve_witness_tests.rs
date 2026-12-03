//! Test-only (Codex 01a23a20, 01a23a32): passive attribution of one watched write's Reserve
//! refusals.
//!
//! A test watches the exact `ParentKey` it sends; only watched keys are recorded, and the
//! watch's registration is released when it is dropped (on completion or unwind). For a
//! watched key the coordinator records the floor of each claim it actually proposes (its
//! commit HLC, client HLC and the floor read for it), and each applied Reserve refused for it
//! is bound to that command: its `stamp_ms`, its claim's `commit_hlc`, its log index and the
//! Raft identity (term, node) of the leader that appended the entry. Of the refused applies
//! observed, the lowest log index is kept. Nothing is read later; absent or ambiguous evidence
//! is reported as such.

use super::{DecisionRefusal, ParentKey};
use crate::schema::HybridTimestamp;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// The bound on one watched key's proposed-claim floors.
const MAX_FLOORS: usize = 16;

/// One applied Reserve refusal, as its command and its log entry carried it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AppliedRefusal {
	pub(crate) log_index: u64,
	pub(crate) leader_term: u64,
	pub(crate) leader_node: u32,
	pub(crate) stamp_ms: u64,
	pub(crate) commit_hlc: HybridTimestamp,
	pub(crate) refusal: DecisionRefusal,
}

/// What a coordinator read for one claim it proposed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClaimFloor {
	pub(crate) coordinator: u32,
	pub(crate) commit_hlc: HybridTimestamp,
	pub(crate) client_hlc: HybridTimestamp,
	pub(crate) floor_ms: u64,
}

/// One watched key's evidence.
#[derive(Clone, Debug, Default)]
pub(crate) struct Evidence {
	/// The refused apply with the lowest log index observed.
	pub(crate) lowest: Option<AppliedRefusal>,
	/// A second, different command observed at that same index (no single account).
	pub(crate) conflicting: bool,
	pub(crate) floors: Vec<ClaimFloor>,
	pub(crate) floors_dropped: u64,
}

static WATCHED: Mutex<BTreeMap<ParentKey, Evidence>> = Mutex::new(BTreeMap::new());

/// A watch on one exact key; dropping it releases the registration and its evidence.
pub(crate) struct Watch {
	key: ParentKey,
}

/// Watches `key`. A key already watched is a fixture error.
pub(crate) fn watch(key: ParentKey) -> Watch {
	let fresh = match WATCHED.lock().unwrap().entry(key) {
		std::collections::btree_map::Entry::Vacant(slot) => {
			slot.insert(Evidence::default());
			true
		}
		std::collections::btree_map::Entry::Occupied(_) => false,
	};
	assert!(fresh, "{key:?} is already watched");
	Watch { key }
}

impl Drop for Watch {
	fn drop(&mut self) {
		if let Ok(mut watched) = WATCHED.lock() {
			watched.remove(&self.key);
		}
	}
}

/// At apply: when `request` is a Reserve that `response` refused, records it against the claim's
/// key, bound to this entry's index and the leader (term, node) that appended it.
pub(crate) fn observe_applied(
	log_id: &openraft::LogId<u32>,
	request: &crate::consensus::core::WendelonRequest,
	response: &crate::consensus::core::WendelonResponse,
) {
	use super::{DecisionCommand, DecisionResult};
	use crate::consensus::core::{WendelonRequest, WendelonResponse};
	if let (
		WendelonRequest::Decision(DecisionCommand::Reserve { claim, stamp_ms }),
		WendelonResponse::Decision(DecisionResult::Refused(refusal)),
	) = (request, response)
	{
		record_refusal(
			claim.body.key,
			AppliedRefusal {
				log_index: log_id.index,
				leader_term: log_id.leader_id.term,
				leader_node: log_id.leader_id.node_id,
				stamp_ms: *stamp_ms,
				commit_hlc: claim.body.commit_hlc,
				refusal: *refusal,
			},
		);
	}
}

/// At apply: a refused Reserve for `key`, if watched.
pub(crate) fn record_refusal(key: ParentKey, refusal: AppliedRefusal) {
	let mut watched = WATCHED.lock().unwrap();
	let Some(evidence) = watched.get_mut(&key) else {
		return;
	};
	match &evidence.lowest {
		Some(lowest) if lowest.log_index < refusal.log_index => {}
		Some(lowest) if lowest.log_index == refusal.log_index => {
			// The same entry applied at another node; a different command there is no account.
			if *lowest != refusal {
				evidence.conflicting = true;
			}
		}
		_ => {
			evidence.lowest = Some(refusal);
			evidence.conflicting = false;
		}
	}
}

/// At the coordinator: the floor of a claim it is about to propose for `key`, if watched.
pub(crate) fn record_claim_floor(key: ParentKey, floor: ClaimFloor) {
	let mut watched = WATCHED.lock().unwrap();
	let Some(evidence) = watched.get_mut(&key) else {
		return;
	};
	if evidence.floors.len() < MAX_FLOORS {
		evidence.floors.push(floor);
	} else {
		evidence.floors_dropped += 1;
	}
}

impl Watch {
	pub(crate) fn key(&self) -> ParentKey {
		self.key
	}

	pub(crate) fn evidence(&self) -> Evidence {
		WATCHED
			.lock()
			.unwrap()
			.get(&self.key)
			.cloned()
			.unwrap_or_default()
	}

	/// A failure message's account of the watched write, given the identity the response
	/// echoed. An echo that is not the sent key's identity refuses attribution.
	pub(crate) fn report(&self, echoed_uuid: [u8; 16], echoed_sequence_no: u64) -> String {
		report_of(&self.key, &self.evidence(), echoed_uuid, echoed_sequence_no)
	}
}

/// The account of `evidence` for the sent `key` and the echoed identity.
pub(crate) fn report_of(
	key: &ParentKey,
	evidence: &Evidence,
	echoed_uuid: [u8; 16],
	echoed_sequence_no: u64,
) -> String {
	let mut out = format!(
		"\nRESERVE-WITNESS sent key tenant {:?} namespace {:?} write {} seq {}; echoed write {} \
		 seq {echoed_sequence_no}:",
		key.tenant,
		key.namespace,
		uuid::Uuid::from_bytes(key.client_uuid),
		key.sequence_no,
		uuid::Uuid::from_bytes(echoed_uuid),
	);
	if (echoed_uuid, echoed_sequence_no) != (key.client_uuid, key.sequence_no) {
		out.push_str("\n  ATTRIBUTION REFUSED: the echoed identity is not the sent key's");
		return out;
	}
	let Some(lowest) = &evidence.lowest else {
		out.push_str("\n  no refused Reserve observed for this key while watched");
		return out;
	};
	if evidence.conflicting {
		out.push_str(&format!(
			"\n  AMBIGUOUS: conflicting refusal observations at lowest log index {}",
			lowest.log_index
		));
		return out;
	}
	out.push_str(&format!(
		"\n  lowest refused log index observed {}: {:?}, appended by leader term {} node {}, \
		 stamp_ms {}, claim commit_hlc {:?} (leads the stamp by {} ms)",
		lowest.log_index,
		lowest.refusal,
		lowest.leader_term,
		lowest.leader_node,
		lowest.stamp_ms,
		lowest.commit_hlc,
		i128::from(lowest.commit_hlc.physical_ms) - i128::from(lowest.stamp_ms),
	));
	if evidence.floors_dropped > 0 {
		out.push_str(&format!(
			"\n  that claim's floor: UNKNOWN ({} observations exceeded the bound)",
			evidence.floors_dropped
		));
		return out;
	}
	let matching: Vec<&ClaimFloor> = evidence
		.floors
		.iter()
		.filter(|floor| floor.commit_hlc == lowest.commit_hlc)
		.collect();
	out.push_str(&match matching.as_slice() {
		[] => format!(
			"\n  that claim's floor: ABSENT (no proposed claim with that commit HLC among {} \
			 recorded)",
			evidence.floors.len()
		),
		[floor, rest @ ..] if rest.iter().all(|other| other == floor) => format!(
			"\n  that claim's coordinator {}: floor_ms {} (leads the stamp by {} ms), client_hlc \
			 {:?}",
			floor.coordinator,
			floor.floor_ms,
			i128::from(floor.floor_ms) - i128::from(lowest.stamp_ms),
			floor.client_hlc
		),
		many => format!(
			"\n  that claim's floor: AMBIGUOUS ({} differing proposed claims share its commit \
			 HLC)",
			many.len()
		),
	});
	out
}

#[test]
fn a_report_refuses_an_echo_mismatch_and_names_absent_or_ambiguous_floors() {
	let key = ParentKey {
		tenant: crate::schema::TenantId::ZERO,
		namespace: super::ParentNamespace::Kv,
		client_uuid: [7; 16],
		sequence_no: 1,
	};
	let hlc = |physical_ms| HybridTimestamp {
		physical_ms,
		logical: 1,
		node_id: 41,
	};
	let refusal = AppliedRefusal {
		log_index: 9,
		leader_term: 1,
		leader_node: 41,
		stamp_ms: 1_000,
		commit_hlc: hlc(5_000),
		refusal: DecisionRefusal::CommitFromFuture,
	};
	let floor = |floor_ms| ClaimFloor {
		coordinator: 42,
		commit_hlc: hlc(5_000),
		client_hlc: hlc(0),
		floor_ms,
	};
	let evidence = Evidence {
		lowest: Some(refusal),
		conflicting: false,
		floors: vec![floor(4_999)],
		floors_dropped: 0,
	};
	assert!(report_of(&key, &evidence, [8; 16], 1).contains("ATTRIBUTION REFUSED"));
	assert!(report_of(&key, &evidence, [7; 16], 2).contains("ATTRIBUTION REFUSED"));
	let named = report_of(&key, &evidence, [7; 16], 1);
	assert!(
		named.contains("floor_ms 4999 (leads the stamp by 3999 ms)"),
		"{named}"
	);
	let absent = Evidence {
		floors: Vec::new(),
		..evidence.clone()
	};
	assert!(report_of(&key, &absent, [7; 16], 1).contains("ABSENT"));
	let ambiguous = Evidence {
		floors: vec![floor(4_999), floor(4_998)],
		..evidence.clone()
	};
	assert!(report_of(&key, &ambiguous, [7; 16], 1).contains("AMBIGUOUS"));
	let truncated = Evidence {
		floors_dropped: 1,
		..evidence.clone()
	};
	let report = report_of(&key, &truncated, [7; 16], 1);
	assert!(
		report.contains("UNKNOWN") && !report.contains("floor_ms 4999"),
		"{report}"
	);
	let conflicting = Evidence {
		conflicting: true,
		..evidence
	};
	let report = report_of(&key, &conflicting, [7; 16], 1);
	assert!(
		report.contains("AMBIGUOUS") && !report.contains("appended by"),
		"{report}"
	);
	assert!(
		report_of(&key, &Evidence::default(), [7; 16], 1).contains("no refused Reserve observed")
	);

	// Only a watched key is recorded, and only while watched.
	let refusal = AppliedRefusal {
		log_index: 3,
		leader_term: 1,
		leader_node: 41,
		stamp_ms: 1_000,
		commit_hlc: hlc(5_000),
		refusal: DecisionRefusal::CommitFromFuture,
	};
	let other = ParentKey {
		tenant: crate::schema::TenantId::new(9),
		..key
	};
	let watched = watch(key);
	record_refusal(other, refusal.clone());
	assert!(watched.evidence().lowest.is_none(), "another tenant's key");
	record_refusal(
		key,
		AppliedRefusal {
			log_index: 5,
			..refusal.clone()
		},
	);
	record_refusal(key, refusal.clone());
	record_refusal(
		key,
		AppliedRefusal {
			log_index: 4,
			..refusal.clone()
		},
	);
	assert!(std::panic::catch_unwind(|| watch(key)).is_err());
	assert_eq!(
		watched.evidence().lowest.as_ref().map(|r| r.log_index),
		Some(3)
	);
	drop(watched);
	let again = watch(key);
	assert!(again.evidence().lowest.is_none(), "released with its watch");
}
