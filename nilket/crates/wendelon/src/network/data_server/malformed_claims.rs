//! Says in the log when one operation's claims are refused as malformed again and again. The
//! caller is told to try again, because the state that a claim was built from can move before
//! its Reserve; a claim that is refused each time is a defect of this node.

use crate::consensus::decisions::{DecisionRefusal, DecisionResult, ParentKey};
use crate::network::decision_proposals::{ProposalOutcome, ProposalResponse};
use std::collections::VecDeque;
use std::sync::Mutex;

/// The operations watched at once. The oldest makes room.
const WATCHED: usize = 32;
/// The refusal of one operation that is logged first, and then each time the count has doubled.
const FIRST_LOGGED: u32 = 4;

#[derive(Default)]
pub(crate) struct MalformedClaims(Mutex<VecDeque<(ParentKey, u32)>>);

impl MalformedClaims {
	pub(super) fn note(&self, key: ParentKey, answer: &ProposalResponse) {
		if let ProposalResponse::Applied {
			outcome: ProposalOutcome::Decision(DecisionResult::Refused(why)),
			..
		} = answer
		{
			self.note_refusal(key, *why);
		}
	}

	pub(super) fn note_refusal(&self, key: ParentKey, why: DecisionRefusal) {
		if why != DecisionRefusal::MalformedClaim {
			return;
		}
		let refused = self.count(key);
		if refused >= FIRST_LOGGED && refused.is_power_of_two() {
			tracing::warn!(
				?key,
				refused,
				"the claims of one operation are refused as malformed again and again"
			);
		}
	}

	/// How often `key` has been refused, this time included.
	fn count(&self, key: ParentKey) -> u32 {
		let mut watched = self.0.lock().unwrap();
		if let Some((_, refused)) = watched.iter_mut().find(|(known, _)| *known == key) {
			*refused = refused.saturating_add(1);
			return *refused;
		}
		if watched.len() == WATCHED {
			watched.pop_front();
		}
		watched.push_back((key, 1));
		1
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::consensus::decisions::ParentNamespace;
	use crate::schema::{TableObjectId, TenantId};

	fn key(sequence_no: u64) -> ParentKey {
		ParentKey {
			tenant: TenantId::ZERO,
			namespace: ParentNamespace::Table(TableObjectId::DEFAULT_KV),
			client_uuid: [1; 16],
			sequence_no,
		}
	}

	#[test]
	fn each_operation_is_counted_and_the_oldest_makes_room() {
		let claims = MalformedClaims::default();
		assert_eq!([claims.count(key(0)), claims.count(key(0))], [1, 2]);
		for other in 1..WATCHED as u64 {
			assert_eq!(claims.count(key(other)), 1);
		}
		assert_eq!(claims.count(key(0)), 3);
		assert_eq!(claims.count(key(WATCHED as u64)), 1);
		assert_eq!(claims.count(key(0)), 1);
		assert_eq!(claims.0.lock().unwrap().len(), WATCHED);
	}
}
