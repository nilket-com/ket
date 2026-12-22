// ADR 0632 compatibility checks against the pre-change wire format.
// These literals are independent of the encoder and of the response struct.
use toron_client::{
	MutationCommitKnowledge as Knowledge, MutationResolution as Resolution,
	MutationStopReason as Stop, QueryId, SqlErrorCode, SqlFrame, SqlMessage, SqlProtocolVersion,
};

#[test]
fn legacy_outcomes_keep_their_exact_frame_bytes() {
	// Current, request id, MutationOutcome (10), operation id. Distinct UUIDs
	// catch an accidental replacement of the caller's id by the resolve id.
	let prefix: &[u8] = &[
		0, 16, 1, 32, 0, 0, 0, 0, 112, 0, 128, 0, 0, 0, 0, 0, 0, 2, 10, 16, 1, 32, 0, 0, 0, 0, 112,
		0, 128, 0, 0, 0, 0, 0, 0, 1,
	];
	type Case = (
		&'static [u8],
		Resolution,
		u8,
		Stop,
		Knowledge,
		Option<[u32; 3]>,
	);
	let cases: &[Case] = &[
		(
			&[0, 0, 0, 1, 0],
			Resolution::Present,
			0,
			Stop::None,
			Knowledge::Committed,
			None,
		),
		(
			&[0, 26, 0, 2, 0],
			Resolution::Present,
			26,
			Stop::None,
			Knowledge::KnownNotCommitted,
			None,
		),
		(
			&[0, 19, 1, 3, 0],
			Resolution::Present,
			19,
			Stop::Deadline,
			Knowledge::Indeterminate,
			None,
		),
		(
			&[1, 22, 0, 0, 0],
			Resolution::Expired,
			22,
			Stop::None,
			Knowledge::Unspecified,
			None,
		),
		(
			&[2, 23, 0, 0, 0],
			Resolution::Unknown,
			23,
			Stop::None,
			Knowledge::Unspecified,
			None,
		),
		(
			&[0, 0, 0, 1, 1, 1, 128, 1, 172, 2],
			Resolution::Present,
			0,
			Stop::None,
			Knowledge::Committed,
			Some([1, 128, 300]),
		),
	];
	for &(tail, resolution, status, stop, knowledge, counts) in cases {
		let bytes = [prefix, tail].concat();
		let (frame, rest) = postcard::take_from_bytes::<SqlFrame>(&bytes).unwrap();
		assert!(rest.is_empty());
		assert_eq!(frame.protocol_version, SqlProtocolVersion::Current);
		assert_eq!(
			frame.query_id,
			QueryId::from_u128(0x0120_0000_0000_7000_8000_0000_0000_0002)
		);
		let SqlMessage::MutationOutcome(outcome) = &frame.message else {
			panic!("legacy response decoded as another message");
		};
		assert_eq!(
			outcome.operation_query_id,
			QueryId::from_u128(0x0120_0000_0000_7000_8000_0000_0000_0001)
		);
		assert_eq!(outcome.resolution, resolution);
		assert_eq!(outcome.refusal_cause, None);
		assert_eq!(outcome.write_status, status);
		assert_eq!(outcome.stop_reason, stop);
		assert_eq!(outcome.commit_knowledge, knowledge);
		assert_eq!(outcome.delete_counts, counts);
		assert_eq!(postcard::to_stdvec(&frame).unwrap(), bytes);
	}
}

#[test]
fn legacy_error_codes_keep_their_wire_numbers() {
	use SqlErrorCode::*;
	let old = [
		SyntaxError,
		PlanningError,
		BindingError,
		CatalogError,
		StorageError,
		TenantMismatch,
		StatementTimeout,
		Cancelled,
		CancellationUnsupported,
		NoLiveWorker,
		ResourceExhausted,
		Internal,
	];
	assert_eq!(postcard::to_stdvec(&WriteConflict).unwrap(), [12]);
	assert_eq!(postcard::to_stdvec(&OperationRecorded).unwrap(), [13]);
	for (index, code) in old.into_iter().enumerate() {
		assert_eq!(postcard::to_stdvec(&code).unwrap(), [index as u8]);
		assert_eq!(
			postcard::from_bytes::<SqlErrorCode>(&[index as u8]).unwrap(),
			code
		);
	}
}
