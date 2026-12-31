//! DC-399 (ADR 0190): how a replication read ends once a later leader is known here.
//!
//! OpenRaft does not join its replication tasks when a leader steps down. An old task can read
//! the log after a later leader has replaced the entries it was created for. Such a read is
//! answered with one [`ObsoleteRead`] in place of entries, and the network client that receives
//! it answers the task in turn, without sending anything.
use openraft::{LeaderId, Vote};

/// Never a record. It is made only by the log store, for a replication read whose stream was
/// created under `created`, after the store has saved the committed vote `observed` of a later
/// leader. It cannot be encoded. Nothing outside `consensus` can make one, which is what keeps it
/// out of every proposal; the WAL refuses it besides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObsoleteRead {
	/// `None`: no later leader is known here, and the start of the read has been purged.
	observed: Option<Vote<u32>>,
	created: LeaderId<u32>,
}

/// What the network client answers the replication task with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::consensus) enum ObsoleteAnswer {
	/// The task reports the vote and ends.
	HigherVote(Vote<u32>),
	/// An error of the exchange: the task's progress is dropped and it waits for its channel.
	/// No vote is claimed.
	Purged,
}

impl ObsoleteRead {
	/// `None` unless `observed` is the committed vote of a later leader than `created`.
	pub(in crate::consensus) fn new(observed: Vote<u32>, created: LeaderId<u32>) -> Option<Self> {
		(observed.is_committed() && observed.leader_id > created).then_some(Self {
			observed: Some(observed),
			created,
		})
	}

	/// For a read whose start is at or below the purge boundary, with no later leader known.
	pub(in crate::consensus) fn purged(created: LeaderId<u32>) -> Self {
		Self {
			observed: None,
			created,
		}
	}

	/// The answer for a frame, if this is the frame of the stream it was made for: a committed
	/// vote of the same node, not above the stream's creation. A vote in the answer is the one
	/// this node's own store has saved; nothing is said of the receiver.
	pub(in crate::consensus) fn answers(&self, frame: &Vote<u32>) -> Option<ObsoleteAnswer> {
		if !(frame.is_committed()
			&& frame.leader_id.node_id == self.created.node_id
			&& frame.leader_id <= self.created)
		{
			return None;
		}
		match self.observed {
			None => Some(ObsoleteAnswer::Purged),
			Some(observed) => {
				(observed.leader_id > self.created).then_some(ObsoleteAnswer::HigherVote(observed))
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::consensus::WendelonRequest;

	fn stream() -> LeaderId<u32> {
		LeaderId::new(4, 2)
	}

	fn obsolete() -> ObsoleteRead {
		ObsoleteRead::new(Vote::new_committed(5, 1), stream()).unwrap()
	}

	#[test]
	fn it_is_made_only_for_the_committed_vote_of_a_later_leader() {
		assert!(ObsoleteRead::new(Vote::new(5, 1), stream()).is_none());
		assert!(ObsoleteRead::new(Vote::new_committed(4, 2), stream()).is_none());
		assert!(ObsoleteRead::new(Vote::new_committed(4, 1), stream()).is_none());
		assert!(ObsoleteRead::new(Vote::new_committed(4, 3), stream()).is_some());
	}

	#[test]
	fn it_answers_only_a_committed_frame_of_its_own_stream() {
		let observed = Some(ObsoleteAnswer::HigherVote(Vote::new_committed(5, 1)));
		assert_eq!(obsolete().answers(&Vote::new_committed(4, 2)), observed);
		// The same node under an earlier vote of its own: a stream rebuilt during a candidacy.
		assert_eq!(obsolete().answers(&Vote::new_committed(3, 2)), observed);
		let purged = ObsoleteRead::purged(stream());
		assert_eq!(
			purged.answers(&Vote::new_committed(4, 2)),
			Some(ObsoleteAnswer::Purged)
		);
		assert_eq!(purged.answers(&Vote::new_committed(4, 1)), None);
		assert_eq!(purged.answers(&Vote::new(4, 2)), None);
		assert_eq!(obsolete().answers(&Vote::new(4, 2)), None);
		assert_eq!(obsolete().answers(&Vote::new_committed(4, 1)), None);
		assert_eq!(obsolete().answers(&Vote::new_committed(5, 2)), None);
		assert_eq!(obsolete().answers(&Vote::new_committed(6, 2)), None);
	}

	#[test]
	fn it_cannot_be_encoded() {
		let request = WendelonRequest::ObsoleteRead(obsolete());
		assert!(postcard::to_stdvec(&request).is_err());
		assert!(postcard::experimental::serialized_size(&request).is_err());
	}

	/// The other half of "never a record": no frame and no log page can bring one in. Every tag
	/// that one or two bytes can carry is tried before a body of zeros and before one of 0xff.
	#[test]
	fn no_bytes_decode_to_it() {
		for tag in 0u32..16_384 {
			for fill in [0u8, 0xff] {
				let mut bytes = postcard::to_stdvec(&tag).unwrap();
				bytes.resize(bytes.len() + 256, fill);
				let decoded = postcard::take_from_bytes::<WendelonRequest>(&bytes);
				assert!(
					!matches!(decoded, Ok((WendelonRequest::ObsoleteRead(_), _))),
					"tag {tag} before a body of {fill:#x} decoded to the marker"
				);
			}
		}
	}
}
