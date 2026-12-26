//! Wendelon ADR 0171. The holder is the only signer. A renewal transmits
//! just the reservation, child ordinal and digest over the authenticated leg.
use super::child_writes::{ChildRpc, ChildWriteResponse, send_child_frame};
use super::reader::{AcceptedChild, LocalChild, local_child_in};
use super::*;
use crate::consensus::decisions::{
	self as d,
	conflicts::{self, Verdict},
};
use crate::network::decision_proposals::{
	DecisionProposals, ForwardedDecision, ProposalOutcome, ProposalResponse,
};
use std::{
	collections::HashSet,
	time::{Duration, Instant},
};

pub(super) type Proof = d::Signed<Verdict>;

#[derive(serde::Serialize, serde::Deserialize)]
struct Request {
	rsv: u64,
	ordinal: u16,
	digest: [u8; 32],
	activation_ms: u16,
}

fn manifest_ref(body: &d::ParentRecord, i: usize) -> AcceptedChild {
	let child = &body.claim.children[i];
	AcceptedChild {
		rsv: body.rsv,
		ordinal: i as u16,
		claim_digest: body.claim_digest,
		rows: child.rows,
		content: child.content,
		commit_hlc: body.claim.commit_hlc,
	}
}

// Start the fallback proof budget before the first proposal on both paths.
// An explicit caller deadline is never renewed.
pub(super) fn proof_end(deadline: Option<Instant>) -> Instant {
	deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(60))
}

async fn within<T>(end: Instant, f: impl std::future::Future<Output = T>) -> Option<T> {
	if Instant::now() >= end {
		return None;
	}
	let answer = tokio::time::timeout_at(end.into(), f).await.ok()?;
	(Instant::now() < end).then_some(answer)
}

// A clear pass is reusable only inside one holder call. Keep the entire
// key set, including keys that did not need a base lookup in the first pass.
const MAX_CONTINUATIONS: usize = 3;

struct ClearPass {
	through: Verdict,
	generation: u64,
	gid: u64,
	keys: HashSet<[u8; 32]>,
}

impl ClearPass {
	fn covers(&self, next: &Verdict, generation: u64, gid: u64, floor: u64) -> bool {
		let mut expected = self.through.clone();
		expected.applied = next.applied;
		expected == *next
			&& self.generation == generation
			&& self.gid == gid
			&& (floor..=next.applied).contains(&self.through.applied)
	}
}

// Freeze the decision cut, generation and manifest references together. Neither
// hashing a row nor waiting for the store may hold the applied-state lock.
struct PassView {
	verdict: Verdict,
	table: TableObjectId,
	generation: u64,
	gid: u64,
	own: AcceptedChild,
	checks: Option<Box<[bool; conflicts::N]>>,
	tail: Vec<(AcceptedChild, bool, bool)>,
	changed: bool,
}

impl PassView {
	fn capture(
		state: &SmState,
		req: &Request,
		sender: u32,
		holder: d::Signer,
		previous: Option<&ClearPass>,
	) -> Option<Self> {
		let a = state.last_applied_log_id?.index;
		let ds = state.decisions.as_ref()?;
		let body = ds.body(req.rsv)?;
		let c = &body.claim;
		let d::ParentNamespace::Table(table) = c.key.namespace else {
			return None;
		};
		let child = c.children.get(req.ordinal as usize)?;
		if body.claim_digest != req.digest
			|| body.status_at(a) != Some(d::ParentStatus::Reserved)
			|| child.holder != holder
			|| c.children.get(c.coordinator as usize)?.holder.node != sender
			|| !d::lineage_is_open(state, child.lineage, holder)
		{
			return None;
		}
		let generation = state
			.table_schemas
			.latest_by_id(c.key.tenant, table)?
			.schema_generation;
		let verdict = Verdict {
			cluster: ds.retention()?.cluster,
			key: c.key,
			reservation: req.rsv,
			claim_digest: req.digest,
			ordinal: req.ordinal,
			lineage: child.lineage,
			holder,
			applied: a,
			clock_clear: true,
			read_clear: c.read_cut.map(|_| true),
		};

		let gid = ds.generations().current_gid();
		let since = previous
			.filter(|pass| pass.covers(&verdict, generation, gid, ds.generations().fr()))
			.map(|pass| pass.through.applied);
		// A stale pass must replace the whole inventory, even when the new
		// generation has already folded the conflicting parent out of the tail.
		let checks = since.is_none().then(|| {
			let mut bounds = Box::new([false; conflicts::N]);
			for id in child.buckets.ids() {
				bounds[id] = ds.bucket_bound(&c.key, id).0 >= c.commit_hlc;
			}
			bounds
		});
		let mut tail = Vec::new();
		let mut changed = false;
		for old in ds.bodies().range(..=a).map(|(_, b)| b) {
			if old.claim.key.tenant != c.key.tenant || old.claim.key.namespace != c.key.namespace {
				continue;
			}
			let Some(d::ParentStatus::Accepted { dec }) = old.status_at(a) else {
				continue;
			};
			// Reservation order does not imply decision order.
			if since.is_some_and(|a1| dec <= a1) {
				continue;
			}
			changed = true;
			let p1 = old.claim.commit_hlc >= c.commit_hlc;
			let p2 = c.read_cut.is_some_and(|cut| dec > cut.k);
			if !p1 && !p2 {
				continue;
			}
			for (i, other) in old.claim.children.iter().enumerate() {
				if other.range_end >= child.range_start && other.range_start <= child.range_end {
					tail.push((manifest_ref(old, i), p1, p2));
				}
			}
		}

		Some(Self {
			verdict,
			table,
			generation,
			gid,
			own: manifest_ref(body, req.ordinal as usize),
			checks,
			tail,
			changed,
		})
	}
}

impl WendelonDataServer {
	#[cfg(test)]
	pub(crate) async fn prove_for_test(&self, parent: &d::ParentRecord) -> Option<Proof> {
		assert_eq!(parent.claim.children.len(), 1);
		self.holder_proof(
			parent.claim.children[0].holder.node,
			Request {
				rsv: parent.rsv,
				digest: parent.claim_digest,
				ordinal: 0,
				activation_ms: 250,
			},
		)
		.await
	}

	pub(super) async fn proof_reply(&self, sender: u32, bytes: &[u8]) -> ChildWriteResponse {
		if let Ok((req, [])) = postcard::take_from_bytes::<Request>(bytes) {
			if let Some(proof) = self.holder_proof(sender, req).await {
				return ChildWriteResponse::Proof(Box::new(proof));
			}
		}
		ChildWriteResponse::Refused("proof unavailable".into())
	}

	async fn holder_proof(&self, sender: u32, req: Request) -> Option<Proof> {
		// The coordinator also bounds the entire RPC by its original deadline.
		// Cap an abandoned remote request even if the transport loses cancellation.
		let activation_end =
			Instant::now() + Duration::from_millis(u64::from(req.activation_ms.min(250)));
		let signer = self.decisions.signer.clone()?;
		let holder = signer.signer;
		let index = self.slab.persistent_index()?;
		let mut previous: Option<ClearPass> = None;
		let mut rounds = 0;
		loop {
			let mut activation = self.decisions.activations.subscribe();
			activation.borrow_and_update();
			let PassView {
				mut verdict,
				table,
				generation,
				gid,
				own,
				checks,
				tail,
				changed,
			} = self
				.state_machine
				.read_state(|state| {
					PassView::capture(state, &req, sender, holder, previous.as_ref())
				})
				.await?;
			let auth = self.proof_authority(verdict.applied, holder);
			let authority = auth.check_typed().await;
			// Make a late notification race the wait, after the watch subscription.
			// Poison A in this test observation so reusing it would be visible.
			#[cfg(test)]
			let authority = if previous.is_some() && inject(verdict.key.client_uuid, 3) {
				verdict.applied = 0;
				self.decisions.activations.send_replace(gid);
				Err(super::reader::AuthorityRefusal::ActivationLag {
					committed: gid,
					active: gid.saturating_sub(1),
				})
			} else {
				authority
			};
			match authority {
				Ok(()) => {}
				Err(super::reader::AuthorityRefusal::ActivationLag { committed, .. })
					if committed == gid =>
				{
					within(activation_end, activation.changed()).await?.ok()?;
					// The old cut, even on the first pass, predates this wait.
					previous = None;
					continue;
				}
				Err(_) => return None,
			}
			drop(activation);
			if index.base_meta().await.ok()?.active_gid != gid {
				return None;
			}
			let tenant = verdict.key.tenant;
			let full = checks.is_some();
			let keys = if let Some(checks) = checks {
				drop(previous.take());
				let (keys, clear) = check_candidate(&index, table, tenant, &own, &checks).await?;
				verdict.clock_clear = clear;
				#[cfg(test)]
				count_pass(verdict.key.client_uuid);
				keys
			} else {
				previous.take()?.keys
			};
			for (old, p1, p2) in tail {
				// A missing child on a successor holder is a gap even if repair
				// succeeds. Restart with a new A and a new base fence after repair.
				let observed = local_child_in(&index, table, tenant, &old).await.ok()?;
				#[cfg(test)]
				let observed = if inject(verdict.key.client_uuid, 1)
					|| (!full && inject(verdict.key.client_uuid, 4))
				{
					LocalChild::Missing
				} else {
					observed
				};
				let LocalChild::Ready(versions) = observed else {
					let _ = self.repair_child(old.rsv, old.ordinal, generation).await;
					return None;
				};
				if versions.iter().any(|v| keys.contains(&v.key_identity)) {
					if p1 {
						verdict.clock_clear = false
					}
					if p2 {
						verdict.read_clear = Some(false)
					}
				}
			}
			auth.check().await.ok()?;
			let observed = index.base_meta().await.ok()?.active_gid;
			#[cfg(test)]
			let observed = if inject(verdict.key.client_uuid, 2) {
				gid + 1
			} else {
				observed
			};
			if observed != gid {
				return None;
			}
			let valid = self
				.state_machine
				.read_state(|state| {
					let ds = state.decisions.as_ref()?;
					let now = state.last_applied_log_id?.index;
					let record = ds.body(req.rsv)?;
					Some(
						now >= verdict.applied
							&& record.status_at(now) == Some(d::ParentStatus::Reserved)
							&& record.claim_digest == verdict.claim_digest
							&& record.claim.key == verdict.key
							&& record
								.claim
								.children
								.get(usize::from(req.ordinal))
								.is_some_and(|child| {
									child.holder == holder && child.lineage == verdict.lineage
								})
							&& ds.generations().current_gid() == gid
							&& state
								.table_schemas
								.latest_by_id(tenant, table)?
								.schema_generation
								== generation
							&& d::lineage_is_open(state, verdict.lineage, holder),
					)
				})
				.await?;
			if !valid {
				return None;
			}
			if verdict.clock_clear
				&& verdict.read_clear != Some(false)
				&& (full || changed)
				&& rounds < MAX_CONTINUATIONS
			{
				rounds += 1;
				#[cfg(test)]
				self.decisions
					.pause_at(super::child_writes::PauseStage::AfterProofPass)
					.await;
				previous = Some(ClearPass {
					through: verdict,
					generation,
					gid,
					keys,
				});
				continue;
			}
			#[cfg(test)]
			{
				if inject(verdict.key.client_uuid, 8) {
					std::future::pending::<()>().await
				}
			}
			let signed = d::evidence::sign(&signer.key, verdict, holder);
			return Some(signed);
		}
	}

	async fn fetch_proof(&self, node: u32, req: Request) -> Option<Proof> {
		if node == self.local_node.id {
			return self.holder_proof(node, req).await;
		}
		let meta = postcard::to_stdvec(&req).ok()?;
		let reply = send_child_frame(
			self.factory.clone(),
			self.pool.clone(),
			NodeId {
				id: node,
				_reserved: 0,
			},
			ChildRpc::Proof,
			meta,
			Arc::new(Vec::new()),
		)
		.await
		.ok()?;
		let ChildWriteResponse::Proof(proof) = reply else {
			return None;
		};
		Some(*proof)
	}

	/// Only a MissingProof response can start additional work. A terminal
	/// first answer still counts when the owned write outlives its caller.
	pub(super) async fn continue_finalize(
		&self,
		proposals: &DecisionProposals,
		c: &d::Claim,
		rsv: u64,
		acks: Vec<d::Signed<d::ChildAckBody>>,
		end: Instant,
		mut answer: ProposalResponse,
	) -> Option<ProposalResponse> {
		let command = |verdicts| ForwardedDecision::Finalize {
			key: c.key,
			request_digest: c.request_digest,
			acks: acks.clone(),
			verdicts,
		};
		let mut proofs: Vec<Option<Proof>> = vec![None; c.children.len()];
		let mut digest = None;
		let mut pause_ms = 10;
		while let ProposalResponse::Applied {
			outcome: ProposalOutcome::Decision(d::DecisionResult::MissingProof { children }),
			..
		} = answer
		{
			#[cfg(test)]
			if let Some(f) = FAULT.lock().unwrap().get_mut(&c.key.client_uuid) {
				f.missing += 1;
			}
			if Instant::now() >= end {
				return None;
			}
			let digest = *digest.get_or_insert_with(|| d::claim_digest(c));
			let mut incomplete = false;
			let mut sends = tokio::task::JoinSet::new();
			for (i, child) in c.children.iter().enumerate() {
				if children & (1u64 << i) == 0 {
					continue;
				}
				let remaining = end.saturating_duration_since(Instant::now());
				if remaining.is_zero() {
					return None;
				}
				let req = Request {
					activation_ms: remaining.as_millis().min(250) as u16,
					rsv,
					ordinal: i as u16,
					digest,
				};
				let server = self.clone();
				let node = child.holder.node;
				#[cfg(test)]
				if let Some(f) = FAULT.lock().unwrap().get_mut(&c.key.client_uuid) {
					f.spawns += 1;
				}
				sends.spawn(async move {
					let proof = within(end, server.fetch_proof(node, req)).await.flatten();
					(i, proof)
				});
			}
			// A single deadline covers all children. Dropping the set on expiry
			// also cancels any outstanding local calls and transport waits.
			while let Some(joined) = within(end, sends.join_next()).await? {
				let (i, proof) = joined.ok()?;
				incomplete |= proof.is_none();
				proofs[i] = proof;
			}
			// Even an unavailable holder can race settlement, expiry or revocation.
			// Re-enter the reducer, retaining every other child's independent evidence.
			if incomplete {
				within(end, tokio::time::sleep(Duration::from_millis(pause_ms))).await?;
				pause_ms = (pause_ms * 2).min(250);
			} else {
				pause_ms = 10;
			}
			let request = command(proofs.iter().flatten().cloned().collect());
			answer = within(end, proposals.propose(request)).await?;
		}
		Some(answer)
	}
}

// One fault per operation. Count stable starts independently of the
// injected observations so falling through to signing fails the test.
#[cfg(test)]
struct Fault {
	point: u8,
	fired: bool,
	passes: usize,
	missing: usize,
	spawns: usize,
}
#[cfg(test)]
static FAULT: std::sync::Mutex<std::collections::BTreeMap<[u8; 16], Fault>> =
	std::sync::Mutex::new(std::collections::BTreeMap::new());
#[cfg(test)]
pub(crate) fn proof_fault(id: [u8; 16], point: u8) {
	let old = FAULT.lock().unwrap().insert(
		id,
		Fault {
			point,
			fired: false,
			passes: 0,
			missing: 0,
			spawns: 0,
		},
	);
	assert!(old.is_none());
}
#[cfg(test)]
fn count_pass(id: [u8; 16]) {
	if let Some(f) = FAULT.lock().unwrap().get_mut(&id) {
		f.passes += 1;
	}
}
#[cfg(test)]
fn inject(id: [u8; 16], point: u8) -> bool {
	if let Some(f) = FAULT
		.lock()
		.unwrap()
		.get_mut(&id)
		.filter(|f| f.point == point && !f.fired)
	{
		f.fired = true;
		return true;
	}
	false
}
#[cfg(test)]
pub(crate) fn proof_passes(id: [u8; 16]) -> usize {
	let f = FAULT.lock().unwrap().remove(&id).unwrap();
	assert!(f.fired || f.point == 0);
	f.passes
}

#[cfg(test)]
pub(crate) fn proof_round_counts(id: [u8; 16]) -> (usize, usize) {
	let f = FAULT.lock().unwrap().remove(&id).unwrap();
	assert_eq!(f.point, 0);
	(f.missing, f.spawns)
}

async fn check_candidate(
	index: &crate::storage::index::PersistentLocalIndex,
	table: TableObjectId,
	tenant: TenantId,
	own: &AcceptedChild,
	checks: &[bool; conflicts::N],
) -> Option<(HashSet<[u8; 32]>, bool)> {
	let LocalChild::Ready(rows) = local_child_in(index, table, tenant, own).await.ok()? else {
		return None;
	};
	let keys: HashSet<_> = rows.into_iter().map(|v| v.key_identity).collect();
	let base_keys = keys
		.iter()
		.filter(|k| checks[conflicts::bucket(k)])
		.copied()
		.collect();
	let clear = index
		.proof_base_clear(tenant, table, base_keys, own.commit_hlc)
		.await
		.ok()?;
	Some((keys, clear))
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::consensus::StoreIncarnation;

	#[test]
	fn continued_proof_binds_the_entire_pass_and_both_generations() {
		let mut next = Verdict {
			cluster: [42; 16],
			key: d::ParentKey {
				tenant: TenantId::ZERO,
				namespace: d::ParentNamespace::Table(TableObjectId::new([9; 16])),
				client_uuid: [1; 16],
				sequence_no: 1,
			},
			reservation: 10,
			claim_digest: [7; 32],
			ordinal: 1,
			lineage: d::LineageRef {
				range_start: 42,
				generation: 4,
			},
			holder: d::Signer {
				node: 2,
				incarnation: StoreIncarnation::from_raw(17),
			},
			applied: 12,
			clock_clear: true,
			read_clear: Some(true),
		};
		let pass = ClearPass {
			through: next.clone(),
			generation: 5,
			gid: 2,
			keys: HashSet::new(),
		};
		next.applied = 19;
		assert!(pass.covers(&next, 5, 2, 12));
		assert!(!pass.covers(&next, 5, 2, 13));
		assert!(!pass.covers(&next, 6, 2, 9));
		assert!(!pass.covers(&next, 5, 3, 9));
		let rejected = |change: fn(&mut Verdict)| {
			let mut other = next.clone();
			change(&mut other);
			assert!(!pass.covers(&other, 5, 2, 9), "{other:?}");
		};
		rejected(|v| v.applied = 11);
		rejected(|v| v.cluster[0] ^= 1);
		rejected(|v| v.key.sequence_no += 1);
		rejected(|v| v.reservation += 1);
		rejected(|v| v.claim_digest[0] ^= 1);
		rejected(|v| v.ordinal += 1);
		rejected(|v| v.lineage.generation += 1);
		rejected(|v| v.holder.incarnation = StoreIncarnation::from_raw(18));
		rejected(|v| v.read_clear = None);
	}
}
