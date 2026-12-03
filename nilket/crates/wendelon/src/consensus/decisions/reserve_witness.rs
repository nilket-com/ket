//! Test-only (Codex 01a23a20): passive attribution of a coordinated write's Reserve refusals.
//!
//! Each applied Reserve that is refused is bound, at its apply, to the actual command: its
//! `stamp_ms`, its claim's `commit_hlc`, its log index and the Raft identity (term, node) of the
//! leader that appended it. The coordinator records the lineage floor it read for that same
//! claim, keyed by the claim's key and commit HLC. Nothing is read later: a field with no
//! observation stays unavailable. One entry per key (an operation identity; a retry of the
//! same write shares it), the first refusal kept, at most [`MAX_KEYS`] keys.

use super::{DecisionRefusal, ParentKey};
use crate::schema::HybridTimestamp;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// The bound on recorded keys, for refusals and for claim floors alike.
const MAX_KEYS: usize = 4096;

/// One applied Reserve refusal, as its command and its log entry carried it.
#[derive(Clone, Debug)]
pub(crate) struct AppliedRefusal {
	pub(crate) log_index: u64,
	pub(crate) leader_term: u64,
	pub(crate) leader_node: u32,
	pub(crate) stamp_ms: u64,
	pub(crate) commit_hlc: HybridTimestamp,
	pub(crate) refusal: DecisionRefusal,
}

/// A key's refusals: the first (lowest log index) and how many distinct entries.
#[derive(Clone, Debug)]
pub(crate) struct KeyRefusals {
	pub(crate) first: AppliedRefusal,
	pub(crate) last_log_index: u64,
	pub(crate) entries: u64,
}

/// What a coordinator read when it built one claim.
#[derive(Clone, Debug)]
pub(crate) struct ClaimFloor {
	pub(crate) coordinator: u32,
	pub(crate) client_hlc: HybridTimestamp,
	pub(crate) floor_ms: u64,
}

struct Witness {
	refusals: BTreeMap<ParentKey, KeyRefusals>,
	floors: BTreeMap<(ParentKey, HybridTimestamp), ClaimFloor>,
	dropped: u64,
}

static WITNESS: Mutex<Witness> = Mutex::new(Witness {
	refusals: BTreeMap::new(),
	floors: BTreeMap::new(),
	dropped: 0,
});

/// At apply: a refused Reserve. Every node applies the same entry; each node applies in log
/// order, so the first insert is the key's lowest refused index and a later entry counts once.
pub(crate) fn record_refusal(key: ParentKey, refusal: AppliedRefusal) {
	let mut witness = WITNESS.lock().unwrap();
	let full = witness.refusals.len() >= MAX_KEYS;
	match witness.refusals.get_mut(&key) {
		Some(known) => {
			if refusal.log_index > known.last_log_index {
				known.last_log_index = refusal.log_index;
				known.entries += 1;
			}
		}
		None if full => witness.dropped += 1,
		None => {
			witness.refusals.insert(
				key,
				KeyRefusals {
					last_log_index: refusal.log_index,
					entries: 1,
					first: refusal,
				},
			);
		}
	}
}

/// At the coordinator: the floor it read for the claim `(key, commit_hlc)` it built.
pub(crate) fn record_claim_floor(key: ParentKey, commit_hlc: HybridTimestamp, floor: ClaimFloor) {
	let mut witness = WITNESS.lock().unwrap();
	if witness.floors.len() >= MAX_KEYS && !witness.floors.contains_key(&(key, commit_hlc)) {
		witness.dropped += 1;
		return;
	}
	witness.floors.entry((key, commit_hlc)).or_insert(floor);
}

/// The refusals recorded for the write `(client_uuid, sequence_no)`, by key, with the floor
/// recorded for the first refusal's own claim, if any.
pub(crate) fn refusals_of(
	client_uuid: [u8; 16],
	sequence_no: u64,
) -> Vec<(ParentKey, KeyRefusals, Option<ClaimFloor>)> {
	let witness = WITNESS.lock().unwrap();
	witness
		.refusals
		.iter()
		.filter(|(key, _)| key.client_uuid == client_uuid && key.sequence_no == sequence_no)
		.map(|(key, refusals)| {
			let floor = witness
				.floors
				.get(&(*key, refusals.first.commit_hlc))
				.cloned();
			(*key, refusals.clone(), floor)
		})
		.collect()
}

/// A failure message's account of the write `(client_uuid, sequence_no)`.
pub(crate) fn report(client_uuid: [u8; 16], sequence_no: u64) -> String {
	let found = refusals_of(client_uuid, sequence_no);
	let dropped = WITNESS.lock().unwrap().dropped;
	let mut out = format!(
		"\nRESERVE-WITNESS write {} seq {sequence_no}:",
		uuid::Uuid::from_bytes(client_uuid)
	);
	if found.is_empty() {
		out.push_str(" no applied Reserve refusal recorded for this write");
	}
	for (key, refusals, floor) in &found {
		let first = &refusals.first;
		out.push_str(&format!(
			"\n  key {:?}: first refusal {:?} at log index {} (leader term {} node {}), \
			 stamp_ms {}, claim commit_hlc {:?} (lead {} ms); {} refused entries, last at {}",
			key.namespace,
			first.refusal,
			first.log_index,
			first.leader_term,
			first.leader_node,
			first.stamp_ms,
			first.commit_hlc,
			i128::from(first.commit_hlc.physical_ms) - i128::from(first.stamp_ms),
			refusals.entries,
			refusals.last_log_index,
		));
		out.push_str(&match floor {
			Some(floor) => format!(
				"\n  that claim's coordinator {}: floor_ms {}, client_hlc {:?}",
				floor.coordinator, floor.floor_ms, floor.client_hlc
			),
			None => "\n  that claim's coordinator floor: UNAVAILABLE (not recorded)".into(),
		});
	}
	if dropped > 0 {
		out.push_str(&format!(
			"\n  {dropped} records dropped at the bound: absence above is not proof"
		));
	}
	out
}
