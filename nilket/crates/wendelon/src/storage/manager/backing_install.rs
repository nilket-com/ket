//! The backing selection: the six inputs from which a read's backing is
//! selected (`select_in_snapshot`), and every change of them.
//!
//! - Every installation of a backing or a published tier generation into the
//!   manager state (ADR 0696, plan r3 D and F): the writes the disposal
//!   evidence and the §8 lineage census must see, in one place, so an
//!   architecture census can hold them to it.
//! - Every other change of the six inputs as well. The rest of the manager
//!   holds them as values it can read and cannot change: the methods that
//!   change one are private to this module, and each advances the selection
//!   epoch after its change. A reader that holds a frame asks the epoch, not
//!   the state lock, whether the selection it was read under still stands.
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;

use super::disposal_evidence::DisposalEvidence;
use super::{LocalSlabStore, ManagerState, RehydratedCopy, SlabId, TierLayout, TieredSlabPointer};

/// A count of the changes of one manager's backing selection. It only grows.
/// Two resolutions made at one value selected from the same six inputs.
#[derive(Debug, Default)]
pub(crate) struct SelectionEpoch(AtomicU64);

impl SelectionEpoch {
	pub(crate) fn current(&self) -> u64 {
		self.0.load(Ordering::Acquire)
	}

	/// Private to this module: only a change of the selection advances it.
	fn advance(&self) {
		self.0.fetch_add(1, Ordering::Release);
	}
}

/// One of the selection's maps, as the rest of the manager sees it: read only.
pub(super) struct Installed<V> {
	map: DashMap<SlabId, V>,
	epoch: Arc<SelectionEpoch>,
}

impl<V> Installed<V> {
	pub(super) fn contains_key(&self, slab_id: &SlabId) -> bool {
		self.map.contains_key(slab_id)
	}

	pub(super) fn get(&self, slab_id: &SlabId) -> Option<dashmap::mapref::one::Ref<'_, SlabId, V>> {
		self.map.get(slab_id)
	}

	pub(super) fn iter(&self) -> dashmap::iter::Iter<'_, SlabId, V> {
		self.map.iter()
	}

	pub(super) fn len(&self) -> usize {
		self.map.len()
	}
}

/// The store that takes appends, read only: it is replaced through
/// [`ManagerState::replace_active`] alone.
pub(super) struct ActiveSlab {
	store: Arc<LocalSlabStore>,
	epoch: Arc<SelectionEpoch>,
}

impl Deref for ActiveSlab {
	type Target = Arc<LocalSlabStore>;

	fn deref(&self) -> &Self::Target {
		&self.store
	}
}

/// The disposal evidence, read only (see `disposal_evidence.rs`).
pub(super) struct RecordedDisposals {
	evidence: DisposalEvidence,
	epoch: Arc<SelectionEpoch>,
}

impl RecordedDisposals {
	pub(super) fn contains(&self, slab_id: SlabId) -> bool {
		self.evidence.contains(slab_id)
	}

	#[cfg(test)]
	pub(super) fn len_for_test(&self) -> usize {
		self.evidence.len_for_test()
	}
}

/// The six inputs as a manager is opened with them, and their epoch. The only
/// way to make any of the six values.
pub(super) struct OpenedSelection {
	pub(super) active: ActiveSlab,
	pub(super) sealed: Installed<Arc<LocalSlabStore>>,
	pub(super) tiered: Installed<TieredSlabPointer>,
	pub(super) rehydrated: Installed<RehydratedCopy>,
	pub(super) tier_layouts: Installed<Arc<TierLayout>>,
	pub(super) disposal_evidence: RecordedDisposals,
	pub(super) epoch: Arc<SelectionEpoch>,
}

impl OpenedSelection {
	pub(super) fn new(
		active: Arc<LocalSlabStore>,
		sealed: DashMap<SlabId, Arc<LocalSlabStore>>,
		tiered: DashMap<SlabId, TieredSlabPointer>,
		rehydrated: DashMap<SlabId, RehydratedCopy>,
	) -> Self {
		let epoch = Arc::new(SelectionEpoch::default());
		Self {
			active: ActiveSlab {
				store: active,
				epoch: epoch.clone(),
			},
			sealed: Installed {
				map: sealed,
				epoch: epoch.clone(),
			},
			tiered: Installed {
				map: tiered,
				epoch: epoch.clone(),
			},
			rehydrated: Installed {
				map: rehydrated,
				epoch: epoch.clone(),
			},
			tier_layouts: Installed {
				map: DashMap::new(),
				epoch: epoch.clone(),
			},
			disposal_evidence: RecordedDisposals {
				evidence: DisposalEvidence::default(),
				epoch: epoch.clone(),
			},
			epoch,
		}
	}
}

impl ManagerState {
	/// Install `slab_id`'s sealed backing. Every insertion into `sealed`
	/// goes through here, so a disposed slab's evidence never outlives a
	/// backing installed for it again.
	pub(super) fn install_sealed(
		&self,
		budget: &Arc<super::tier_budget::TierMemoryBudget>,
		slab_id: SlabId,
		slab: Arc<super::LocalSlabStore>,
	) {
		self.forget_disposal(budget, slab_id);
		self.sealed.map.insert(slab_id, slab);
		self.sealed.epoch.advance();
	}

	/// Install `slab_id`'s tier pointer (see `install_sealed`).
	pub(super) fn install_tiered(
		&self,
		budget: &Arc<super::tier_budget::TierMemoryBudget>,
		slab_id: SlabId,
		pointer: super::TieredSlabPointer,
	) {
		self.forget_disposal(budget, slab_id);
		self.tiered.map.insert(slab_id, pointer);
		self.tiered.epoch.advance();
	}

	/// Install `slab_id`'s rehydrated copy (see `install_sealed`). Every insertion into
	/// `rehydrated` goes through here, and registers the copy's file in `ledger` in the
	/// same critical section (ADR 0132 D5).
	pub(super) fn install_rehydrated(
		&self,
		budget: &Arc<super::tier_budget::TierMemoryBudget>,
		ledger: &super::local_file_ledger::LocalFileLedger,
		slab_id: SlabId,
		copy: super::RehydratedCopy,
	) {
		self.forget_disposal(budget, slab_id);
		ledger.register(slab_id, copy.store.cached_file_identity());
		self.rehydrated.map.insert(slab_id, copy);
		self.rehydrated.epoch.advance();
	}

	/// ADR 0132 D5: remove `slab_id`'s rehydrated copy. Every removal from `rehydrated`
	/// goes through here, and withdraws the copy's registration in `ledger` in the same
	/// critical section. With `Release` the caller records the copy's release; with
	/// `Evidence` the file stays as quarantine evidence and nothing may unlink it.
	pub(super) fn take_rehydrated(
		&self,
		ledger: &super::local_file_ledger::LocalFileLedger,
		slab_id: SlabId,
		disposition: super::local_file_ledger::CopyDisposition,
	) -> Option<super::RehydratedCopy> {
		let (_, copy) = self.rehydrated.map.remove(&slab_id)?;
		ledger.unregister(slab_id, disposition);
		self.rehydrated.epoch.advance();
		Some(copy)
	}

	/// Publish `layout` as `slab_id`'s current generation. Every write of
	/// `tier_layouts` goes through here or `remove_tier_layout`, the exact
	/// transitions the §8 lineage census counts.
	pub(super) fn install_tier_layout(
		&self,
		budget: &Arc<super::tier_budget::TierMemoryBudget>,
		slab_id: SlabId,
		layout: Arc<super::TierLayout>,
	) {
		let _new = layout.history_len();
		let replaced = self.tier_layouts.map.insert(slab_id, layout);
		self.tier_layouts.epoch.advance();
		let _old = replaced.map(|old| old.history_len());
		#[cfg(any(test, feature = "test-support"))]
		budget.census().replace(_old, Some(_new));
		let _ = budget;
	}

	/// Remove `slab_id`'s published generation (see `install_tier_layout`).
	pub(super) fn remove_tier_layout(
		&self,
		budget: &Arc<super::tier_budget::TierMemoryBudget>,
		slab_id: SlabId,
	) -> Option<Arc<super::TierLayout>> {
		let old = self
			.tier_layouts
			.map
			.remove(&slab_id)
			.map(|(_, layout)| layout);
		self.tier_layouts.epoch.advance();
		let _old = old.as_ref().map(|old| old.history_len());
		#[cfg(any(test, feature = "test-support"))]
		budget.census().replace(_old, None);
		let _ = budget;
		old
	}

	/// The epoch of the selection as this guard sees it. Every change is made
	/// under the same lock, so a selection read under this guard was made at
	/// exactly this value.
	pub(super) fn selection_epoch(&self) -> u64 {
		self.active.epoch.current()
	}

	/// Replace the store that takes appends and hand back the one it replaces.
	/// Every replacement of `active` goes through here.
	pub(super) fn replace_active(&mut self, next: Arc<LocalSlabStore>) -> Arc<LocalSlabStore> {
		let replaced = std::mem::replace(&mut self.active.store, next);
		self.active.epoch.advance();
		replaced
	}

	/// Remove `slab_id`'s sealed backing. Every removal from `sealed` goes
	/// through here.
	pub(super) fn remove_sealed(&self, slab_id: SlabId) -> Option<Arc<LocalSlabStore>> {
		let removed = self.sealed.map.remove(&slab_id).map(|(_, slab)| slab);
		self.sealed.epoch.advance();
		removed
	}

	/// Remove `slab_id`'s tier pointer. Every removal from `tiered` goes
	/// through here.
	pub(super) fn remove_tiered(&self, slab_id: SlabId) -> Option<TieredSlabPointer> {
		let removed = self.tiered.map.remove(&slab_id).map(|(_, pointer)| pointer);
		self.tiered.epoch.advance();
		removed
	}

	/// Change the tier pointer that is installed for `slab_id`. It installs
	/// nothing: with no pointer there it returns false and `change` is not
	/// run, so it cannot bring a slab back, and it has no disposal evidence
	/// to forget (evidence is recorded for a missing slab only).
	pub(super) fn change_tier_pointer(
		&self,
		slab_id: SlabId,
		change: impl FnOnce(&mut TieredSlabPointer),
	) -> bool {
		let Some(mut live) = self.tiered.map.get_mut(&slab_id) else {
			return false;
		};
		change(live.value_mut());
		drop(live);
		self.tiered.epoch.advance();
		true
	}

	/// An authorized disposal of `slab_id` completed. Returns false, recording
	/// nothing, when the budget cannot hold the copy.
	pub(super) fn record_disposal(
		&self,
		budget: &Arc<super::tier_budget::TierMemoryBudget>,
		slab_id: SlabId,
	) -> bool {
		let recorded = self.disposal_evidence.evidence.record(budget, slab_id);
		self.disposal_evidence.epoch.advance();
		recorded
	}

	/// A backing for `slab_id` is installed again: its evidence no longer
	/// holds. Private, and no change of its own: it is the first step of the
	/// three installations, inside their critical section, and the one epoch
	/// call each of them makes comes after it. A second call here would hide
	/// the loss of theirs.
	fn forget_disposal(&self, budget: &Arc<super::tier_budget::TierMemoryBudget>, slab_id: SlabId) {
		self.disposal_evidence.evidence.forget(budget, slab_id);
	}

	/// A bulk authority event: no disposal evidence survives it.
	pub(super) fn clear_disposals(&self) {
		self.disposal_evidence.evidence.clear();
		self.disposal_evidence.epoch.advance();
	}
}

#[cfg(test)]
mod tests;
