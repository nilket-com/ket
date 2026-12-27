//! Test-only changes of the backing selection. They are written here, in the module that
//! owns the selection's fields, because nothing outside it can change them; each advances the
//! epoch as every change does.

use super::*;

impl ManagerState {
	/// Put a sealed backing in place as it is, with no evidence forgotten.
	pub(in crate::storage::manager) fn insert_sealed_for_test(
		&self,
		slab_id: SlabId,
		slab: Arc<LocalSlabStore>,
	) {
		self.sealed.map.insert(slab_id, slab);
		self.sealed.epoch.advance();
	}

	/// Put a tier pointer in place as it is, with no evidence forgotten.
	pub(in crate::storage::manager) fn insert_tiered_for_test(
		&self,
		slab_id: SlabId,
		pointer: TieredSlabPointer,
	) {
		self.tiered.map.insert(slab_id, pointer);
		self.tiered.epoch.advance();
	}

	/// Change a rehydrated copy in place.
	pub(in crate::storage::manager) fn change_rehydrated_for_test(
		&self,
		slab_id: SlabId,
		change: impl FnOnce(&mut RehydratedCopy),
	) -> bool {
		let Some(mut live) = self.rehydrated.map.get_mut(&slab_id) else {
			return false;
		};
		change(live.value_mut());
		drop(live);
		self.rehydrated.epoch.advance();
		true
	}
}
