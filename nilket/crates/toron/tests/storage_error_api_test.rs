//! The `StorageError` surface as a downstream crate sees it. Every variant is built and
//! matched with every field bound, a `Result<_, ClientError>` converts with `?`, and each
//! variant's Display, audit class and source chain are recorded in
//! `behaviour/storage_error_api.txt`.
//!
//! When the error moves to another crate, only the construction, payload-inspection and
//! `?` sections below may change. The recorded values must not.

#[path = "support/fixture_file.rs"]
mod fixture_file;

use std::error::Error;
use std::fmt;

use arrow::error::ArrowError;
use fixture_file::{FixtureFile, Outcome};
use toron::audit::worker_task_error_class;
use toron::error::{QueryError, StorageError};
use toron::ir::TableId;
use toron::wendelon_storage_error::ClientResultExt;
use wendelon::schema::{PbcRejectCode, ReadStatus, TableObjectId, TenantId, WriteStatus};
use wendelon_client::{
	ClientError, HeldDropProgress, TableReferenceIntegrityFailure, WendelonAdminError,
};

const TABLE: TableId = TableId(1);
const READ_STATUS: ReadStatus = ReadStatus::RETENTION_EXPIRED;
const QUERY_STATUS: ReadStatus = ReadStatus::QUERY_BUDGET_EXCEEDED;
const WRITE_REJECT: PbcRejectCode = PbcRejectCode::PBC_REJECT_SCHEMA_STALE;
const DELETE_REJECT: PbcRejectCode = PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE;
const HOLD_PROGRESS: HeldDropProgress = HeldDropProgress::Fenced;
const INVALID_PROGRAM: &str = "fixed invalid program";
const ARROW_MESSAGE: &str = "fixed arrow failure";
const INTERNAL_MESSAGE: &str = "fixed internal failure";

/// The innermost cause in `Unavailable`'s chain.
#[derive(Debug)]
struct LeafCause;

impl fmt::Display for LeafCause {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("leaf cause")
	}
}

impl Error for LeafCause {}

/// The payload of `Unavailable`'s io error. Its own source is a distinct `LeafCause`.
#[derive(Debug)]
struct InnerTransportError {
	leaf: LeafCause,
}

impl fmt::Display for InnerTransportError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("inner transport error")
	}
}

impl Error for InnerTransportError {
	fn source(&self) -> Option<&(dyn Error + 'static)> {
		Some(&self.leaf)
	}
}

// Construction. Every StorageError and ClientError value in this file is built here.

fn integrity_failure() -> TableReferenceIntegrityFailure {
	TableReferenceIntegrityFailure {
		tenant_id: TenantId::new(7),
		table_object_id: TableObjectId::new([0xa5; 16]),
		reference_kind: 1,
		missing_slab_id: 4,
		origin: 2,
	}
}

fn transport_io_error() -> std::io::Error {
	std::io::Error::new(
		std::io::ErrorKind::ConnectionReset,
		InnerTransportError { leaf: LeafCause },
	)
}

/// One representative of each variant: its name, whether it carries a `ClientError`,
/// and its constructor.
const VARIANTS: [(&str, bool, fn() -> StorageError); 25] = [
	("TableNotFound", false, || StorageError::TableNotFound {
		table: TABLE,
	}),
	("TableAlreadyDropped", false, || {
		StorageError::TableAlreadyDropped { table: TABLE }
	}),
	("StorageTableMissing", false, || {
		StorageError::StorageTableMissing { table: TABLE }
	}),
	("DescriptorEvolved", false, || {
		StorageError::DescriptorEvolved { table_id: TABLE }
	}),
	("Cancelled", false, || StorageError::Cancelled),
	("ReadBoundUnavailable", true, || {
		StorageError::ReadBoundUnavailable {
			source: Box::new(ClientError::ReadFailed {
				status: READ_STATUS,
			}),
		}
	}),
	("TableWriteRejected", true, || {
		StorageError::TableWriteRejected {
			reject_code: WRITE_REJECT,
			source: Box::new(ClientError::TableWriteRejected {
				reject_code: WRITE_REJECT,
			}),
		}
	}),
	("TableDeleteRejected", true, || {
		StorageError::TableDeleteRejected {
			reject_code: DELETE_REJECT,
			source: Box::new(ClientError::TableDeleteRejected {
				reject_code: DELETE_REJECT,
			}),
		}
	}),
	("InvalidPbcProgram", false, || {
		StorageError::InvalidPbcProgram {
			message: INVALID_PROGRAM.to_string(),
		}
	}),
	("PermissionDenied", true, || {
		StorageError::PermissionDenied {
			source: Box::new(ClientError::AuthorizationFailed),
		}
	}),
	("Unavailable", true, || StorageError::Unavailable {
		source: Box::new(ClientError::Io(transport_io_error())),
	}),
	("QueryFailed", true, || StorageError::QueryFailed {
		status: QUERY_STATUS,
		source: Box::new(ClientError::QueryFailed {
			status: QUERY_STATUS,
		}),
	}),
	("TableReferenceIntegrity", true, || {
		StorageError::TableReferenceIntegrity {
			failure: integrity_failure(),
			source: Box::new(ClientError::TableReferenceIntegrityFailed {
				failure: integrity_failure(),
			}),
		}
	}),
	("UnsupportedUnderParentDecisions", true, || {
		StorageError::UnsupportedUnderParentDecisions {
			source: Box::new(ClientError::Admin(
				WendelonAdminError::UnsupportedUnderParentDecisions,
			)),
		}
	}),
	("BackupHoldActive", true, || {
		StorageError::BackupHoldActive {
			progress: HOLD_PROGRESS,
			source: Box::new(ClientError::Admin(WendelonAdminError::BackupHoldActive {
				progress: HOLD_PROGRESS,
			})),
		}
	}),
	("Client", true, || StorageError::Client {
		source: Box::new(ClientError::WriteFailed {
			status: WriteStatus::INTERNAL_ERROR,
		}),
	}),
	("Arrow", false, || {
		StorageError::Arrow(ArrowError::ComputeError(ARROW_MESSAGE.to_string()))
	}),
	("WriteConflict", false, || {
		StorageError::WriteConflict(toron::storage::WriteConflictCause::RowChanged)
	}),
	("OperationRecorded", false, || {
		StorageError::OperationRecorded("applied".into())
	}),
	("UpdateTableChanged", false, || {
		StorageError::UpdateTableChanged
	}),
	("MutationUnknown", false, || StorageError::MutationUnknown),
	("MutationTimeout", false, || StorageError::MutationTimeout),
	("UpdateNotBegun", false, || StorageError::UpdateNotBegun),
	("UpdateNotBegunInTime", false, || {
		StorageError::UpdateNotBegunInTime
	}),
	("Internal", false, || StorageError::Internal {
		message: INTERNAL_MESSAGE.to_string(),
	}),
];

/// Client errors converted with `?`.
const CONVERTED: [(&str, fn() -> ClientError); 10] = [
	("authorization_failed", || ClientError::AuthorizationFailed),
	("io_connection_reset", || {
		ClientError::Io(transport_io_error())
	}),
	("read_failed", || ClientError::ReadFailed {
		status: READ_STATUS,
	}),
	("query_failed", || ClientError::QueryFailed {
		status: QUERY_STATUS,
	}),
	("table_write_rejected", || ClientError::TableWriteRejected {
		reject_code: WRITE_REJECT,
	}),
	("table_delete_rejected", || {
		ClientError::TableDeleteRejected {
			reject_code: DELETE_REJECT,
		}
	}),
	("table_reference_integrity_failed", || {
		ClientError::TableReferenceIntegrityFailed {
			failure: integrity_failure(),
		}
	}),
	("admin_unsupported_under_parent_decisions", || {
		ClientError::Admin(WendelonAdminError::UnsupportedUnderParentDecisions)
	}),
	("admin_backup_hold_active", || {
		ClientError::Admin(WendelonAdminError::BackupHoldActive {
			progress: HOLD_PROGRESS,
		})
	}),
	("write_failed", || ClientError::WriteFailed {
		status: WriteStatus::INTERNAL_ERROR,
	}),
];

// Payload inspection. Every field of every variant is bound, with no wildcard, so a new
// variant or field stops this from compiling.

fn inspect(error: &StorageError) -> &'static str {
	match error {
		StorageError::TableNotFound { table } => {
			assert_eq!(*table, TABLE);
			"TableNotFound"
		}
		StorageError::TableAlreadyDropped { table } => {
			assert_eq!(*table, TABLE);
			"TableAlreadyDropped"
		}
		StorageError::StorageTableMissing { table } => {
			assert_eq!(*table, TABLE);
			"StorageTableMissing"
		}
		StorageError::DescriptorEvolved { table_id } => {
			assert_eq!(*table_id, TABLE);
			"DescriptorEvolved"
		}
		StorageError::WriteConflict(cause) => {
			assert_eq!(*cause, toron::storage::WriteConflictCause::RowChanged);
			"WriteConflict"
		}
		StorageError::OperationRecorded(answer) => {
			assert_eq!(answer, "applied");
			"OperationRecorded"
		}
		StorageError::UpdateTableChanged => "UpdateTableChanged",
		StorageError::MutationUnknown => "MutationUnknown",
		StorageError::MutationTimeout => "MutationTimeout",
		StorageError::UpdateNotBegun => "UpdateNotBegun",
		StorageError::UpdateNotBegunInTime => "UpdateNotBegunInTime",
		StorageError::Cancelled => "Cancelled",
		StorageError::ReadBoundUnavailable { source } => {
			assert!(
				matches!(source.downcast_ref::<ClientError>(), Some(ClientError::ReadFailed { status }) if *status == READ_STATUS),
				"{source:?}"
			);
			"ReadBoundUnavailable"
		}
		StorageError::TableWriteRejected {
			reject_code,
			source,
		} => {
			assert_eq!(*reject_code, WRITE_REJECT);
			assert!(
				matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::TableWriteRejected { reject_code }) if *reject_code == WRITE_REJECT
				),
				"{source:?}"
			);
			"TableWriteRejected"
		}
		StorageError::TableDeleteRejected {
			reject_code,
			source,
		} => {
			assert_eq!(*reject_code, DELETE_REJECT);
			assert!(
				matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::TableDeleteRejected { reject_code }) if *reject_code == DELETE_REJECT
				),
				"{source:?}"
			);
			"TableDeleteRejected"
		}
		StorageError::InvalidPbcProgram { message } => {
			assert_eq!(message, INVALID_PROGRAM);
			"InvalidPbcProgram"
		}
		StorageError::PermissionDenied { source } => {
			assert!(
				matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::AuthorizationFailed)
				),
				"{source:?}"
			);
			"PermissionDenied"
		}
		StorageError::Unavailable { source } => {
			let Some(ClientError::Io(io_error)) = source.downcast_ref::<ClientError>() else {
				panic!("Unavailable carries an io error: {source:?}");
			};
			assert_eq!(io_error.kind(), std::io::ErrorKind::ConnectionReset);
			let inner = io_error
				.get_ref()
				.and_then(|inner| inner.downcast_ref::<InnerTransportError>());
			assert!(inner.is_some(), "the io error's payload is the inner error");
			"Unavailable"
		}
		StorageError::QueryFailed { status, source } => {
			assert_eq!(*status, QUERY_STATUS);
			assert!(
				matches!(source.downcast_ref::<ClientError>(), Some(ClientError::QueryFailed { status }) if *status == QUERY_STATUS),
				"{source:?}"
			);
			"QueryFailed"
		}
		StorageError::TableReferenceIntegrity { failure, source } => {
			assert_eq!(*failure, integrity_failure());
			assert!(
				matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::TableReferenceIntegrityFailed { failure: carried })
						if *carried == integrity_failure()
				),
				"{source:?}"
			);
			"TableReferenceIntegrity"
		}
		StorageError::UnsupportedUnderParentDecisions { source } => {
			assert!(
				matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::Admin(
						WendelonAdminError::UnsupportedUnderParentDecisions
					))
				),
				"{source:?}"
			);
			"UnsupportedUnderParentDecisions"
		}
		StorageError::BackupHoldActive { progress, source } => {
			assert_eq!(*progress, HOLD_PROGRESS);
			assert!(
				matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::Admin(WendelonAdminError::BackupHoldActive { progress }))
						if *progress == HOLD_PROGRESS
				),
				"{source:?}"
			);
			"BackupHoldActive"
		}
		StorageError::Client { source } => {
			assert!(
				matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::WriteFailed { status }) if *status == WriteStatus::INTERNAL_ERROR
				),
				"{source:?}"
			);
			"Client"
		}
		StorageError::Arrow(error) => {
			assert!(
				matches!(error, ArrowError::ComputeError(message) if message == ARROW_MESSAGE),
				"{error:?}"
			);
			"Arrow"
		}
		StorageError::Internal { message } => {
			assert_eq!(message, INTERNAL_MESSAGE);
			"Internal"
		}
	}
}

// `?` conversion: the adapter's `map_storage_err` applied before the operator.

fn convert(result: Result<(), ClientError>) -> Result<(), StorageError> {
	result.map_storage_err()?;
	Ok(())
}

// Rendering.

/// The variant name, read from the derived Debug.
fn variant_name(error: &StorageError) -> String {
	format!("{error:?}")
		.chars()
		.take_while(char::is_ascii_alphanumeric)
		.collect()
}

fn link_type(link: &(dyn Error + 'static)) -> &'static str {
	if link.is::<StorageError>() {
		"StorageError"
	} else if link.is::<ClientError>() {
		"ClientError"
	} else if link.is::<std::io::Error>() {
		"io::Error"
	} else if link.is::<InnerTransportError>() {
		"InnerTransportError"
	} else if link.is::<LeafCause>() {
		"LeafCause"
	} else if link.is::<ArrowError>() {
		"ArrowError"
	} else {
		"unknown"
	}
}

/// Each link of the source chain, outermost first, as `type: Display`.
fn source_chain(error: &StorageError) -> String {
	let mut links = Vec::new();
	let mut next: Option<&(dyn Error + 'static)> = Some(error);
	while let Some(link) = next {
		links.push(format!("{}: {link}", link_type(link)));
		next = link.source();
	}
	links.join(" -> ")
}

#[test]
fn storage_error_api_is_pinned() {
	let mut fixture = {
		let mut declared = Vec::new();
		for (variant, _, _) in VARIANTS {
			for aspect in ["display", "class", "chain"] {
				declared.push((format!("{variant}.{aspect}"), Outcome::Ok));
			}
		}
		for (client_error, _) in CONVERTED {
			declared.push((format!("question_mark.{client_error}"), Outcome::Refused));
		}
		let declared = declared
			.iter()
			.map(|(case, outcome)| (case.as_str(), *outcome))
			.collect::<Vec<_>>();
		FixtureFile::new(
			env!("CARGO_MANIFEST_DIR"),
			env!("CARGO_PKG_NAME"),
			"behaviour/storage_error_api.txt",
			&declared,
		)
	};

	for (variant, carries_client_error, build) in VARIANTS {
		let error = build();
		assert_eq!(inspect(&error), variant);
		let source = error.source();
		if carries_client_error {
			let source = source.expect("a client-carrying variant has a source");
			assert!(source.downcast_ref::<ClientError>().is_some(), "{variant}");
		} else {
			assert!(
				source.is_none_or(|source| !source.is::<ClientError>()),
				"{variant}"
			);
		}
		fixture.ok(&format!("{variant}.display"), error.to_string());
		fixture.ok(&format!("{variant}.chain"), source_chain(&error));
		fixture.ok(
			&format!("{variant}.class"),
			worker_task_error_class(&QueryError::Storage(build())),
		);
	}

	// Unavailable over `ClientError::Io(io::Error::new(kind, Inner))`: ClientError::Io is
	// transparent and `io::Error::source()` returns Inner's own source, so the chain is
	// StorageError -> ClientError -> LeafCause.
	let unavailable = VARIANTS
		.into_iter()
		.find(|(variant, _, _)| *variant == "Unavailable")
		.map(|(_, _, build)| build())
		.expect("Unavailable is a representative");
	let client = unavailable.source().expect("StorageError -> ClientError");
	assert!(client.is::<ClientError>());
	let leaf = client.source().expect("ClientError -> LeafCause");
	assert!(leaf.is::<LeafCause>(), "{leaf}");
	assert!(leaf.source().is_none());

	for (client_error, build) in CONVERTED {
		let error = convert(Err(build())).expect_err("`?` propagates the client error");
		fixture.refused(
			&format!("question_mark.{client_error}"),
			format!(
				"{} | {error} | {}",
				variant_name(&error),
				source_chain(&error)
			),
		);
	}

	fixture.finish();
}
