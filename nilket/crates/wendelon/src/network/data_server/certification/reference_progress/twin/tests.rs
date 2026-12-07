//! The ordinary twin's watched maintenance attempt and its proof clock.
use super::{ReferenceProgress, Snapshot};
use crate::consensus::decisions::generations::ChunkSum;
use crate::storage::index::certified_base::BaseMeta;
use std::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StageAck {
	pub(crate) gid: u64,
	pub(crate) target_digest: [u8; 32],
	pub(crate) chunks: Vec<ChunkSum>,
}

impl StageAck {
	pub(crate) fn matching_table(&self, meta: &BaseMeta) -> Option<bool> {
		if meta.staged.as_ref().is_some_and(|s| {
			s.gid == self.gid && s.target_digest == self.target_digest && s.chunks == self.chunks
		}) {
			Some(true)
		} else if meta.active_gid == self.gid && meta.active_chunks == self.chunks {
			Some(false)
		} else {
			None
		}
	}
}

#[derive(Clone, Debug)]
pub(crate) enum ProofEnd {
	Refused { at: Instant, text: String },
	Proved(Instant),
	Abandoned,
}

#[derive(Clone, Debug)]
pub(crate) struct TwinSnapshot {
	pub(crate) invocation: u64,
	pub(crate) proof: Option<Snapshot>,
	pub(crate) end: Option<ProofEnd>,
	pub(crate) ack: Option<StageAck>,
}

#[derive(Default)]
pub(super) struct State {
	armed: Option<u64>,
	attempt: Option<TwinSnapshot>,
}

pub(crate) struct ArmedTwin<'a> {
	progress: &'a ReferenceProgress,
	invocation: u64,
}

impl ArmedTwin<'_> {
	pub(crate) fn invocation(&self) -> u64 {
		self.invocation
	}
}

impl Drop for ArmedTwin<'_> {
	fn drop(&mut self) {
		let mut state = self.progress.twin.lock().unwrap();
		if state.armed == Some(self.invocation) {
			state.armed = None;
		}
	}
}

pub(crate) struct TwinRun<'a> {
	progress: &'a ReferenceProgress,
	invocation: u64,
}

impl ReferenceProgress {
	pub(crate) fn arm_twin(&self) -> ArmedTwin<'_> {
		let mut state = self.twin.lock().unwrap();
		assert!(state.armed.is_none(), "a twin watch is already armed");
		let invocation = self.reserve_invocation();
		state.armed = Some(invocation);
		ArmedTwin {
			progress: self,
			invocation,
		}
	}

	pub(crate) fn claim_twin(&self) -> Option<TwinRun<'_>> {
		let mut state = self.twin.lock().unwrap();
		let invocation = state.armed.take()?;
		assert!(
			state.attempt.as_ref().is_none_or(|a| a.end.is_some()),
			"overlapping twin builds"
		);
		state.attempt = Some(TwinSnapshot {
			invocation,
			proof: None,
			end: None,
			ack: None,
		});
		Some(TwinRun {
			progress: self,
			invocation,
		})
	}

	pub(crate) fn twin_snapshot(&self, invocation: u64) -> Option<TwinSnapshot> {
		self.twin
			.lock()
			.unwrap()
			.attempt
			.as_ref()
			.filter(|a| a.invocation == invocation)
			.cloned()
	}
}

impl TwinRun<'_> {
	fn update<T>(&self, f: impl FnOnce(&mut TwinSnapshot) -> T) -> Option<T> {
		let mut state = self.progress.twin.lock().unwrap();
		state
			.attempt
			.as_mut()
			.filter(|a| a.invocation == self.invocation)
			.map(f)
	}

	pub(crate) async fn begin(&self) {
		if self
			.update(|attempt| {
				assert!(attempt.proof.is_none() && attempt.end.is_none());
				attempt.proof = Some(Snapshot::new(self.invocation));
			})
			.is_some()
		{
			self.progress.controls_at(0).await;
		}
	}

	pub(crate) async fn after_proof(&self) {
		let proved = self.update(|attempt| {
			assert!(attempt.end.is_none());
			let proof = attempt.proof.as_mut().expect("twin proof phase began");
			proof.record_proof();
			proof.proved
		});
		if let Some(proved) = proved {
			self.progress.controls_at(proved).await;
		}
	}

	pub(crate) fn refused(&self, text: String) {
		self.update(|attempt| {
			assert!(attempt.end.is_none());
			attempt.end = Some(ProofEnd::Refused {
				at: Instant::now(),
				text,
			});
		});
	}

	pub(crate) fn proved(&self) {
		self.update(|attempt| {
			assert!(attempt.proof.is_some() && attempt.end.is_none());
			attempt.end = Some(ProofEnd::Proved(Instant::now()));
		});
	}

	pub(crate) fn staged(&self, ack: StageAck) {
		self.update(|attempt| {
			assert!(matches!(attempt.end, Some(ProofEnd::Proved(_))) && attempt.ack.is_none());
			attempt.ack = Some(ack);
		});
	}
}

impl Drop for TwinRun<'_> {
	fn drop(&mut self) {
		self.update(|attempt| {
			if attempt.end.is_none() {
				attempt.end = Some(ProofEnd::Abandoned);
			}
		});
	}
}
