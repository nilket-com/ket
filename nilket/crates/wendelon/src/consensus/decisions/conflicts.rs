//! Wendelon ADR 0171. The reducer knows bucket bounds, never individual rows.
//! A collision can require another signed verdict but cannot decide a conflict.
use super::*;
use crate::schema::{LocalityPolicy, RowIdentityPolicy, TableSchemaDescriptor};
use crate::storage::index::parent_intents::OwnedVersion;

pub const N: usize = 1024;
const BYTES: usize = N / 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadCut {
	pub cluster: [u8; 16],
	#[serde(with = "postcard::fixint::le")]
	pub schema_generation: u64,
	#[serde(with = "postcard::fixint::le")]
	pub k: u64,
}

pub fn eligible(descriptor: &TableSchemaDescriptor) -> bool {
	descriptor.table_object_id != TableObjectId::DEFAULT_KV
		&& matches!(
			descriptor.row_identity_policy,
			RowIdentityPolicy::PrimaryKey(_)
		)
		&& !matches!(
			descriptor.locality_policy,
			LocalityPolicy::ColumnProjection(_)
		)
}

pub fn bucket(identity: &[u8; 32]) -> usize {
	// The canonical identity is already a digest.
	usize::from(u16::from_le_bytes([identity[0], identity[1]])) % N
}

/// Empty for out-of-scope claims. A 128-byte payload is always a bitmap.
/// Smaller sets are packed little-endian u16s, independent of postcard varints.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Buckets(#[serde(with = "serde_bytes")] Vec<u8>);

impl Buckets {
	pub(crate) fn for_manifest(
		descriptor: &TableSchemaDescriptor,
		manifest: &[OwnedVersion],
	) -> Self {
		if !eligible(descriptor) {
			return Self::default();
		}
		Self::from_ids(manifest.iter().map(|v| bucket(&v.key_identity)))
	}

	pub(crate) fn from_ids(ids: impl IntoIterator<Item = usize>) -> Self {
		let mut bitmap = [0u8; BYTES];
		for i in ids {
			bitmap[i / 8] |= 1 << (i % 8);
		}
		let count: usize = bitmap.iter().map(|byte| byte.count_ones() as usize).sum();
		if 2 * count >= BYTES {
			return Self(bitmap.to_vec());
		}
		let mut bytes = Vec::with_capacity(2 * count);
		for (n, b) in bitmap.into_iter().enumerate() {
			let mut remaining = b;
			while remaining != 0 {
				let index = n * 8 + remaining.trailing_zeros() as usize;
				bytes.extend_from_slice(&(index as u16).to_le_bytes());
				remaining &= remaining - 1;
			}
		}
		Self(bytes)
	}

	fn valid(&self, rows: u32) -> bool {
		let size = self.0.len();
		if size == BYTES {
			let count: u32 = self.0.iter().map(|b| b.count_ones()).sum();
			return count >= (BYTES / 2) as u32 && count <= rows;
		}
		if size == 0 || size > BYTES || !size.is_multiple_of(2) || size / 2 > rows as usize {
			return false;
		}
		let mut prev = None;
		self.ids().all(|i| {
			let ok = i < N && prev.is_none_or(|p| p < i);
			prev = Some(i);
			ok
		})
	}

	pub fn ids(&self) -> impl Iterator<Item = usize> + '_ {
		let bitmap = self.0.len() == BYTES;
		self.0
			.as_chunks::<2>()
			.0
			.iter()
			.take(if bitmap { 0 } else { BYTES / 2 })
			.map(|pair| usize::from(u16::from_le_bytes([pair[0], pair[1]])))
			.chain(
				(0..if bitmap { N } else { 0 }).filter(|i| self.0[*i / 8] & (1 << (*i % 8)) != 0),
			)
	}
}

type Table = (TenantId, TableObjectId);
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
	dec: u64,
	high: HybridTimestamp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Filter {
	floor: HybridTimestamp,
	buckets: BTreeMap<usize, Entry>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Filters(BTreeMap<Table, Filter>);

impl Filters {
	pub(super) fn accept(&mut self, claim: &Claim, dec: u64) {
		let ParentNamespace::Table(table) = claim.key.namespace else {
			return;
		};
		if claim.children[0].buckets.0.is_empty() {
			return;
		}
		let filter = self
			.0
			.entry((claim.key.tenant, table))
			.or_insert_with(|| Filter {
				floor: NO_COMMIT_HLC,
				buckets: BTreeMap::new(),
			});
		// All children share the same decision and stamp. Each bucket
		// needs only one map lookup, including during snapshot validation.
		let mut record = |id| {
			let entry = filter.buckets.entry(id).or_insert(Entry {
				dec,
				high: claim.commit_hlc,
			});
			entry.dec = entry.dec.max(dec);
			entry.high = entry.high.max(claim.commit_hlc);
		};
		if let [child] = claim.children.as_slice() {
			child.buckets.ids().for_each(record);
			return;
		}
		let mut union = [0_u8; BYTES];
		for child in &claim.children {
			if child.buckets.0.len() == BYTES {
				for (byte, mask) in union.iter_mut().zip(&child.buckets.0) {
					*byte |= mask;
				}
			} else {
				for id in child.buckets.ids() {
					union[id / 8] |= 1 << (id % 8);
				}
			}
		}
		for (n, mut byte) in union.into_iter().enumerate() {
			while byte != 0 {
				record(8 * n + byte.trailing_zeros() as usize);
				byte &= byte - 1;
			}
		}
	}

	/// Only CommitGeneration calls this. The decision at T+1 must survive
	/// even when the certificate is committed at a much higher index.
	pub(super) fn fold(&mut self, state: &SmState, t: u64) {
		self.0.retain(|&(tenant, table), filter| {
			// During apply the decision state is detached. drop_excluded_at
			// also checks that it is attached, so use the same permanent index directly.
			if state
				.table_drop_outcomes
				.get(tenant, table)
				.is_some_and(|outcome| outcome.finalize_log_index <= t)
			{
				return false;
			}
			filter.buckets.retain(|_, entry| {
				if entry.dec > t {
					return true;
				}
				filter.floor = filter.floor.max(entry.high);
				false
			});
			true
		});
	}

	/// Reconstruct every live bucket from the accepted tail, irrespective of
	/// reservation order. A surviving bucket may also remember a higher stamp
	/// from a decision covered by an earlier certificate.
	pub(super) fn validate(&self, state: &DecisionState) -> Result<(), String> {
		let t = state.generations.fr();
		let mut tail = Self::default();
		for body in state.bodies.values() {
			let claim = &body.claim;
			let Some(first) = claim.children.first() else {
				return Err("decisions: empty conflict claim".into());
			};
			if claim
				.read_cut
				.is_some_and(|c| state.retention().map(|b| b.cluster) != Some(c.cluster))
			{
				return Err("decisions: foreign read cut".into());
			}
			let indexed = !first.buckets.0.is_empty();
			if indexed && !matches!(claim.key.namespace, ParentNamespace::Table(_)) {
				return Err("decisions: conflict buckets outside a table".into());
			}
			if claim.children.iter().any(|child| {
				if indexed {
					!child.buckets.valid(child.rows)
				} else {
					!child.buckets.0.is_empty()
				}
			}) || (claim.read_cut.is_some() && !indexed)
			{
				return Err("decisions: malformed conflict claim".into());
			}
			if let ParentStatus::Accepted { dec } = body.status {
				tail.accept(claim, dec);
			}
		}
		for (table, filter) in &self.0 {
			if (filter.floor != NO_COMMIT_HLC && t == 0)
				|| filter.floor > state.commit_high
				|| (filter.floor == NO_COMMIT_HLC && filter.buckets.is_empty())
			{
				return Err("decisions: impossible conflict floor".into());
			}
			let mut expected = tail.0.remove(table).map(|f| f.buckets).unwrap_or_default();
			for (id, entry) in &filter.buckets {
				let Some(live) = expected.remove(id) else {
					return Err("decisions: extraneous conflict bucket".into());
				};
				if *id >= N
					|| entry.dec <= t
					|| entry.dec != live.dec
					|| entry.high < live.high
					|| entry.high > state.commit_high
					|| (t == 0 && entry.high != live.high)
				{
					return Err("decisions: incorrect conflict bucket bound".into());
				}
			}
			if !expected.is_empty() {
				return Err("decisions: missing conflict bucket".into());
			}
		}
		if !tail.0.is_empty() {
			return Err("decisions: missing conflict filter".into());
		}
		Ok(())
	}
}

impl DecisionState {
	pub(crate) fn bucket_bound(&self, key: &ParentKey, id: usize) -> (HybridTimestamp, u64) {
		if let ParentNamespace::Table(table) = key.namespace
			&& let Some(filter) = self.conflicts.0.get(&(key.tenant, table))
		{
			return filter
				.buckets
				.get(&id)
				.map_or((filter.floor, 0), |e| (e.high.max(filter.floor), e.dec));
		}
		(NO_COMMIT_HLC, 0)
	}
}

pub(super) fn admit(
	state: &SmState,
	decisions: &DecisionState,
	claim: &Claim,
	admission: Admission,
	rsv: u64,
) -> Result<(), DecisionRefusal> {
	let descriptor = match claim.key.namespace {
		ParentNamespace::Table(table) if admission == Admission::Ordinary => state
			.table_schemas
			.latest_by_id(claim.key.tenant, table)
			.filter(|d| eligible(d)),
		_ => None,
	};
	for child in &claim.children {
		if descriptor.is_some() {
			if !child.buckets.valid(child.rows) {
				return Err(DecisionRefusal::MalformedClaim);
			}
		} else if !child.buckets.0.is_empty() {
			return Err(DecisionRefusal::MalformedClaim);
		}
	}
	if let Some(cut) = claim.read_cut {
		if decisions.retention().map(|binding| binding.cluster) != Some(cut.cluster)
			|| cut.k >= rsv
			|| claim.operation != Operation::Write
			|| descriptor.is_none()
		{
			return Err(DecisionRefusal::MalformedClaim);
		}
		let current = descriptor.unwrap().schema_generation;
		if cut.schema_generation < current {
			return Err(DecisionRefusal::StaleSchemaCut);
		}
		if cut.schema_generation != current {
			return Err(DecisionRefusal::MalformedClaim);
		}
		if cut.k < decisions.generations.fr() {
			return Err(DecisionRefusal::CutExpired);
		}
	}
	Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Verdict {
	pub cluster: [u8; 16],
	pub key: ParentKey,
	pub reservation: u64,
	pub claim_digest: [u8; 32],
	pub ordinal: u16,
	pub lineage: LineageRef,
	pub holder: Signer,
	#[serde(with = "postcard::fixint::le")]
	pub applied: u64,
	pub clock_clear: bool,
	pub read_clear: Option<bool>,
}

impl evidence::Evidence for Verdict {
	const DOMAIN: &'static str = "wendelon holder verdict v1";
	fn bound_signer(&self) -> Option<Signer> {
		Some(self.holder)
	}
}

pub(super) enum Outcome {
	Accept,
	Refuse(RefusalCause),
	Need(u64),
}

pub(super) fn judge(
	decisions: &DecisionState,
	parent: &ParentRecord,
	verdicts: &[Signed<Verdict>],
	index: u64,
) -> Result<Outcome, DecisionRefusal> {
	let claim = &parent.claim;
	let mut at = [None; MAX_CHILDREN];
	let mut clock_failure = false;
	let mut stale_read = false;
	if verdicts.len() > claim.children.len() {
		return Err(DecisionRefusal::EvidenceMismatch);
	}
	for signed in verdicts {
		let verified = evidence::verify(decisions, signed)?;
		let v = verified.body();
		let n = usize::from(v.ordinal);
		let child = claim
			.children
			.get(n)
			.ok_or(DecisionRefusal::EvidenceMismatch)?;
		if child.buckets.0.is_empty()
			|| decisions.retention().map(|binding| binding.cluster) != Some(v.cluster)
			|| v.key != claim.key
			|| v.claim_digest != parent.claim_digest
			|| v.reservation != parent.rsv
			|| v.holder != child.holder
			|| v.lineage != child.lineage
			|| !(parent.rsv..index).contains(&v.applied)
			|| at[n].is_some()
			|| v.read_clear.is_some() != claim.read_cut.is_some()
		{
			return Err(DecisionRefusal::EvidenceMismatch);
		}
		at[n] = Some(v.applied);
		clock_failure |= !v.clock_clear;
		stale_read |= v.read_clear == Some(false);
	}
	let t = decisions.generations.fr();
	if claim.read_cut.is_some_and(|cut| cut.k < t) {
		return Ok(Outcome::Refuse(RefusalCause::CutExpired));
	}
	if stale_read {
		return Ok(Outcome::Refuse(RefusalCause::RowChanged));
	}
	if clock_failure {
		return Ok(Outcome::Refuse(RefusalCause::NewerVersion));
	}
	let mut need = 0;
	for (n, child) in claim.children.iter().enumerate() {
		let mut hit = false;
		let mut last = 0;
		for id in child.buckets.ids() {
			let (high, dec) = decisions.bucket_bound(&claim.key, id);
			hit |= high >= claim.commit_hlc;
			last = last.max(dec);
		}
		hit |= claim.read_cut.is_some_and(|cut| last > cut.k);
		if hit && !at[n].is_some_and(|a| a >= t && a >= last) {
			need |= 1u64 << n
		}
	}
	Ok(if need == 0 {
		Outcome::Accept
	} else {
		Outcome::Need(need)
	})
}

/// Plain requests, including CTAS chunks, retain their original identity.
pub(crate) fn request_digest(plain: [u8; 32], cut: Option<ReadCut>) -> [u8; 32] {
	let Some(cut) = cut else { return plain };
	let mut h = blake3::Hasher::new_derive_key("wendelon conditional write v1");
	h.update(&plain)
		.update(&cut.cluster)
		.update(&cut.schema_generation.to_le_bytes())
		.update(&cut.k.to_le_bytes());
	*h.finalize().as_bytes()
}

#[cfg(test)]
pub(super) mod tests;
