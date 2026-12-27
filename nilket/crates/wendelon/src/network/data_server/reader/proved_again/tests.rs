//! Wendelon ADR 0181: how a second proof's refusal ends a proved scan's execution.

use super::*;

/// A Transient refusal ends the execution with the error the stream answers BACKPRESSURED,
/// never as an execution failure; the statement's own end stays its status; a refusal that
/// is not retryable stays a failure.
#[test]
fn a_refusal_ends_the_execution_as_what_it_is() {
	let transient = ReadRefusal::Transient("moved".into())
		.in_execution()
		.expect("an error");
	assert_eq!(transient.kind(), ErrorKind::Interrupted);
	assert_eq!(transient.to_string(), "ParentDecisions read: moved");
	assert_eq!(
		ReadRefusal::Status(ReadStatus::QUERY_STALLED)
			.in_execution()
			.unwrap_err(),
		ReadStatus::QUERY_STALLED
	);
	for refusal in [ReadRefusal::Final("wrong".into()), ReadRefusal::Budget] {
		let failure = refusal.in_execution().expect("an error");
		assert_eq!(failure.kind(), ErrorKind::Unsupported);
	}
}

/// Validation 9 and decision 3. A projected read whose place has left answers "not served
/// here", as it does for a layout it does not read: the row goes to the whole-frame read,
/// the one place that proves again. Any other error of a projected read stays its error.
#[test]
fn a_projected_read_of_a_place_that_left_is_not_served_there() {
	use crate::storage::manager::{StaleLocationReason, stale_location_error};
	let slab = crate::schema::SlabId::new(3);
	for left in [
		StaleLocationReason::Superseded,
		StaleLocationReason::OutsideGeneration,
		StaleLocationReason::RowIndexMoved,
	] {
		let unserved = projected_or_unserved::<u8>(Err(stale_location_error(slab, left)), true);
		assert!(matches!(unserved, Ok(None)), "{left:?}: {unserved:?}");
		// A base scan has no proof to repeat: its error stays.
		let base = projected_or_unserved::<u8>(Err(stale_location_error(slab, left)), false);
		assert!(base.is_err(), "{left:?}: {base:?}");
	}
	let gone = || Err(Error::new(ErrorKind::NotFound, "the slab's file is gone"));
	assert!(matches!(
		projected_or_unserved::<u8>(gone(), true),
		Ok(None)
	));
	assert!(projected_or_unserved::<u8>(gone(), false).is_err());
	for stays in [
		stale_location_error(slab, StaleLocationReason::ConflictingVersion),
		stale_location_error(slab, StaleLocationReason::VersionGone),
		Error::other("an I/O error"),
		Error::new(ErrorKind::InvalidData, "a frame that does not decode"),
	] {
		let text = stays.to_string();
		let error = projected_or_unserved::<u8>(Err(stays), true).expect_err("its error");
		assert_eq!(error.to_string(), text);
	}
	for proved in [true, false] {
		assert!(matches!(
			projected_or_unserved(Ok(Some(7u8)), proved),
			Ok(Some(7))
		));
		assert!(matches!(
			projected_or_unserved::<u8>(Ok(None), proved),
			Ok(None)
		));
	}
}
