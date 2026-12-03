use super::*;

impl WendelonDataServer {
	/// The fixture owns the cleanup call while periodic cleanup is held.
	pub(crate) async fn certified_cleanup_step_unpaused(&self) -> std::io::Result<usize> {
		if !self.may_clean() {
			return Ok(0);
		}
		self.under_permit(self.certified_cleanup_work()).await
	}
}
