//! ADR 0726's formation readout, shared by the restart matrix and its control.

use crate::consensus::WendelonStateMachine;
use crate::crypto::{CryptoManager, RootBindingStatus};
use crate::schema::{TenantId, TenantKekId};
use std::time::Duration;

/// What one poll found in the local binding for tenant 0: one admitted binding, one keyset
/// read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalKeyset {
	/// No keyset for the tenant: its delivery has not been made.
	Absent,
	/// A keyset without an active KEK.
	WithoutActive,
	/// A keyset whose active KEK is this one.
	Active(TenantKekId),
}

/// Test-only: holds the wait at its first local observation, after the read and before the
/// observation is classified, so a control can change the binding in between.
pub(crate) struct FirstObservationGate {
	pub(crate) observed: tokio::sync::mpsc::UnboundedSender<LocalKeyset>,
	pub(crate) proceed: std::sync::Arc<tokio::sync::Notify>,
}

/// Completes once the forming node has one authoritative root check, the value its own root
/// produces, its root verified against it, and the default tenant's committed active KEK
/// installed in its local binding.
///
/// The local keyset is delivered after the apply that commits it (ADR 0726 D11), so a poll
/// between the two finds the replicated keyset and no local one. Each poll classifies one local
/// observation: an absent keyset is waited for, within `bound`; a keyset without an active KEK,
/// a wrong active KEK, a root mismatch and a failed read fail at once. The bound is checked
/// before a success is accepted. Every failure carries `label` and the first absence seen.
pub(crate) async fn formation_settles(
	state_machine: &WendelonStateMachine,
	crypto: &CryptoManager,
	label: &str,
	bound: Duration,
) {
	formation_settles_gated(state_machine, crypto, label, bound, None).await
}

/// `formation_settles`, its first local observation held at `gate` when one is given.
pub(crate) async fn formation_settles_gated(
	state_machine: &WendelonStateMachine,
	crypto: &CryptoManager,
	label: &str,
	bound: Duration,
	mut gate: Option<FirstObservationGate>,
) {
	let deadline = tokio::time::Instant::now() + bound;
	let mut first_absence: Option<String> = None;
	let mut poll = 0_u64;
	loop {
		poll += 1;
		let state = state_machine.state_snapshot().await;
		let seeded = state.tenants.contains_key(&TenantId::ZERO);
		let status = crypto.root_binding_status();
		if let RootBindingStatus::Mismatch(id) = status {
			panic!(
				"{label}: the root mismatches the committed check {id:?}; first absence {first_absence:?}"
			);
		}
		let settled = if seeded && matches!(status, RootBindingStatus::Verified(_)) {
			let check = state.root_check.clone().unwrap_or_else(|| {
				panic!("{label}: a tenant without a root check; first absence {first_absence:?}")
			});
			assert_eq!(
				check,
				crypto.candidate_root_check().unwrap(),
				"{label}: the root check is not this root's; first absence {first_absence:?}"
			);
			assert_eq!(
				status,
				RootBindingStatus::Verified(check.id()),
				"{label}; first absence {first_absence:?}"
			);
			let committed = state.tenant_keysets[&TenantId::ZERO]
				.active_tenant_kek_id
				.unwrap_or_else(|| {
					panic!(
						"{label}: the committed keyset has no active KEK; first absence {first_absence:?}"
					)
				});
			let local = match crypto.tenant_keysets_snapshot() {
				Ok(keysets) => match keysets.get(&TenantId::ZERO) {
					None => LocalKeyset::Absent,
					Some(keyset) => keyset
						.active_tenant_kek_id
						.map_or(LocalKeyset::WithoutActive, LocalKeyset::Active),
				},
				Err(error) => panic!(
					"{label}: the local binding's keyset read failed: {error:?}; first absence {first_absence:?}"
				),
			};
			if let Some(gate) = gate.take() {
				let _ = gate.observed.send(local);
				gate.proceed.notified().await;
			}
			match local {
				LocalKeyset::Absent => {
					first_absence.get_or_insert_with(|| {
						format!("no local keyset for tenant 0 at poll {poll}")
					});
					false
				}
				LocalKeyset::WithoutActive => panic!(
					"{label}: the local keyset has no active KEK; committed {committed:?}; first absence {first_absence:?}"
				),
				LocalKeyset::Active(local) => {
					assert_eq!(
						local, committed,
						"{label}: the local binding lacks the committed keyset; first absence {first_absence:?}"
					);
					true
				}
			}
		} else {
			false
		};
		assert!(
			tokio::time::Instant::now() < deadline,
			"{label}: formation did not complete within {bound:?}: check={} seeded={seeded} \
			 status={status:?} settled={settled} first absence={first_absence:?}",
			state.root_check.is_some()
		);
		if settled {
			return;
		}
		tokio::time::sleep(Duration::from_millis(25)).await;
	}
}
