use super::*;

impl WendelonDataServer {
	/// The fixture owns the cleanup call while periodic cleanup is held.
	pub(crate) async fn certified_cleanup_step_unpaused(&self) -> std::io::Result<usize> {
		if !self.may_clean() {
			return Ok(0);
		}
		self.under_permit(self.certified_cleanup_work()).await
	}

	/// DC-340: this store's paged base reclaim progress; none without an index.
	pub(crate) async fn base_reclaim_progress_for_test(
		&self,
	) -> crate::storage::index::certified_base::BaseReclaimProgress {
		match self.slab.persistent_index() {
			Some(index) => index.base_reclaim_progress_for_test().await,
			None => Default::default(),
		}
	}
}
