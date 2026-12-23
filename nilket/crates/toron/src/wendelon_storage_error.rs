//! The Wendelon client side of the storage error boundary. `StorageError` carries its backend
//! failure as a boxed [`BackendError`](crate::error::BackendError); this module owns how a
//! Wendelon `ClientError` becomes a `StorageError`, and how a caller gets the client error back.

use wendelon_client::ClientError;

use crate::error::StorageError;

#[cfg(test)]
pub(crate) mod test_errors;

/// Maps a client error onto a storage error: Toron's classification policy, arm for arm in the
/// order the former `From<ClientError> for StorageError` used. Each backend source is boxed as
/// [`BackendError`](crate::error::BackendError), so `source()` still returns the client error.
pub fn storage_error_from_client(source: ClientError) -> StorageError {
	match source {
		source @ ClientError::AuthorizationFailed => StorageError::PermissionDenied {
			source: Box::new(source),
		},
		ClientError::Io(error)
			if error.kind() == std::io::ErrorKind::Interrupted
				&& (error.to_string().contains("QUERY_CANCELLED")
					|| error.to_string().contains("TABLE_QUERY_CANCELLED")) =>
		{
			StorageError::Cancelled
		}
		ClientError::TableDescriptorEvolved { .. } => StorageError::Internal {
			message: "descriptor evolved without table context".to_string(),
		},
		ClientError::TableReferenceIntegrityFailed { failure } => {
			StorageError::TableReferenceIntegrity {
				failure: failure.clone(),
				source: Box::new(ClientError::TableReferenceIntegrityFailed { failure }),
			}
		}
		ClientError::Io(error)
			if wendelon_client::table_reference_integrity_failure_from_io(&error).is_some() =>
		{
			let failure = wendelon_client::table_reference_integrity_failure_from_io(&error)
				.expect("integrity failure checked above");
			StorageError::TableReferenceIntegrity {
				failure,
				source: Box::new(ClientError::Io(error)),
			}
		}
		source @ ClientError::QueryFailed { .. } => {
			let ClientError::QueryFailed { status } = source else {
				unreachable!("bound by the arm pattern above");
			};
			StorageError::QueryFailed {
				status,
				source: Box::new(ClientError::QueryFailed { status }),
			}
		}
		source @ ClientError::QuotaExceeded { .. }
		| source @ ClientError::TenantSuspended { .. }
		| source @ ClientError::TenantUnavailable { .. }
		| source @ ClientError::Io(_) => StorageError::Unavailable {
			source: Box::new(source),
		},
		source @ ClientError::Admin(wendelon_client::WendelonAdminError::Transport { .. }) => {
			StorageError::Unavailable {
				source: Box::new(source),
			}
		}
		source @ ClientError::ReadFailed { .. } => StorageError::ReadBoundUnavailable {
			source: Box::new(source),
		},
		ClientError::TableWriteRejected { reject_code } => StorageError::TableWriteRejected {
			reject_code,
			source: Box::new(ClientError::TableWriteRejected { reject_code }),
		},
		ClientError::TableDeleteRejected { reject_code } => StorageError::TableDeleteRejected {
			reject_code,
			source: Box::new(ClientError::TableDeleteRejected { reject_code }),
		},
		source @ ClientError::WriteFailed { .. }
		| source @ ClientError::MutationStopped { .. }
		| source @ ClientError::MutationAnswerInconsistent { .. }
		| source @ ClientError::SchemaUpdateRejected { .. }
		| source @ ClientError::Admin(_) => StorageError::Client {
			source: Box::new(source),
		},
	}
}

/// `?` support for client results: `client_call().map_storage_err()?` in place of the former
/// `From<ClientError>` conversion.
pub trait ClientResultExt<T> {
	fn map_storage_err(self) -> Result<T, StorageError>;
}

impl<T> ClientResultExt<T> for Result<T, ClientError> {
	fn map_storage_err(self) -> Result<T, StorageError> {
		self.map_err(storage_error_from_client)
	}
}

/// The client error a storage error carries as its backend source, if it carries one.
pub fn client_error(error: &StorageError) -> Option<&ClientError> {
	std::error::Error::source(error)?.downcast_ref::<ClientError>()
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::error::BackendError;
	use arrow::datatypes::{DataType, Field, Schema};
	use wendelon::schema::{
		LocalityPolicy, PbcRejectCode, PrimaryKeyDescriptor, ReadStatus, RowIdentityPolicy,
		SchemaEvolutionPolicy, TableObjectId, TableSchemaDescriptor, TenantId,
	};

	#[test]
	fn wendelon_client_errors_preserve_origin() {
		let err = storage_error_from_client(ClientError::AuthorizationFailed);
		assert!(matches!(
			err,
			StorageError::PermissionDenied { ref source }
				if matches!(source.downcast_ref::<ClientError>(), Some(ClientError::AuthorizationFailed))
		));

		let err = storage_error_from_client(ClientError::TenantUnavailable {
			tenant_id: TenantId::new(7),
		});
		assert!(matches!(
			err,
			StorageError::Unavailable { ref source }
				if matches!(
					source.downcast_ref::<ClientError>(),
					Some(ClientError::TenantUnavailable { .. })
				)
		));

		let err = storage_error_from_client(ClientError::ReadFailed {
			status: ReadStatus::RETENTION_EXPIRED,
		});
		match err {
			StorageError::ReadBoundUnavailable { source } => {
				match source.downcast_ref::<ClientError>() {
					Some(ClientError::ReadFailed { status }) => {
						assert_eq!(*status, ReadStatus::RETENTION_EXPIRED)
					}
					other => panic!("unexpected storage error source: {other:?}"),
				}
			}
			other => panic!("unexpected storage error mapping: {other:?}"),
		}

		// Wendelon ADR 0112: a delete refusal is reported as a delete.
		let err = storage_error_from_client(ClientError::TableDeleteRejected {
			reject_code: PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
		});
		assert_eq!(
			err.to_string(),
			"table delete rejected: PBC_REJECT_BATCH_TOO_LARGE (0x3709)"
		);

		let err = storage_error_from_client(ClientError::TableWriteRejected {
			reject_code: PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
		});
		assert_eq!(
			err.to_string(),
			"table write rejected: PBC_REJECT_SCHEMA_STALE (0x3701)"
		);
		match err {
			StorageError::TableWriteRejected {
				reject_code: stored_code,
				source,
			} => {
				let Some(ClientError::TableWriteRejected { reject_code }) =
					source.downcast_ref::<ClientError>()
				else {
					panic!("unexpected storage error source: {source:?}");
				};
				assert_eq!(stored_code, PbcRejectCode::PBC_REJECT_SCHEMA_STALE);
				assert_eq!(*reject_code, PbcRejectCode::PBC_REJECT_SCHEMA_STALE);
			}
			other => panic!("unexpected storage error mapping: {other:?}"),
		}

		let err = storage_error_from_client(ClientError::TableDescriptorEvolved {
			expected: descriptor_fingerprint(),
			observed: Some(descriptor_fingerprint()),
		});
		assert!(matches!(err, StorageError::Internal { .. }));

		let failure = wendelon_client::TableReferenceIntegrityFailure {
			tenant_id: TenantId::new(7),
			table_object_id: TableObjectId::new([0xA5; 16]),
			reference_kind: 1,
			missing_slab_id: 4,
			origin: 2,
		};
		let err = storage_error_from_client(ClientError::TableReferenceIntegrityFailed {
			failure: failure.clone(),
		});
		match err {
			StorageError::TableReferenceIntegrity {
				failure: actual, ..
			} => assert_eq!(actual, failure),
			other => panic!("integrity diagnosis degraded at Toron boundary: {other:?}"),
		}
	}

	fn descriptor_fingerprint() -> wendelon::schema::PhysicalDescriptorFingerprint {
		let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
		TableSchemaDescriptor::new(
			TableObjectId::new([0xEE; 16]),
			1,
			"local",
			"errors",
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor")
		.physical_descriptor_fingerprint
	}

	fn integrity_failure() -> wendelon_client::TableReferenceIntegrityFailure {
		wendelon_client::TableReferenceIntegrityFailure {
			tenant_id: TenantId::new(7),
			table_object_id: TableObjectId::new([0xA5; 16]),
			reference_kind: 1,
			missing_slab_id: 4,
			origin: 2,
		}
	}

	type BackendCase = (
		&'static str,
		fn() -> ClientError,
		fn(BackendError) -> StorageError,
	);

	/// Each of the ten backend variants, built directly with a client error source. Two of them
	/// (UnsupportedUnderParentDecisions and BackupHoldActive) come only from the storage
	/// adapter's admin mapping, not from `storage_error_from_client`.
	fn backend_cases() -> Vec<BackendCase> {
		vec![
			(
				"ReadBoundUnavailable",
				|| ClientError::ReadFailed {
					status: ReadStatus::RETENTION_EXPIRED,
				},
				|source| StorageError::ReadBoundUnavailable { source },
			),
			(
				"TableWriteRejected",
				|| ClientError::TableWriteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
				},
				|source| StorageError::TableWriteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
					source,
				},
			),
			(
				"TableDeleteRejected",
				|| ClientError::TableDeleteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
				},
				|source| StorageError::TableDeleteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
					source,
				},
			),
			(
				"PermissionDenied",
				|| ClientError::AuthorizationFailed,
				|source| StorageError::PermissionDenied { source },
			),
			(
				"Unavailable",
				|| {
					ClientError::Io(std::io::Error::new(
						std::io::ErrorKind::ConnectionReset,
						"peer reset",
					))
				},
				|source| StorageError::Unavailable { source },
			),
			(
				"QueryFailed",
				|| ClientError::QueryFailed {
					status: ReadStatus::QUERY_BUDGET_EXCEEDED,
				},
				|source| StorageError::QueryFailed {
					status: ReadStatus::QUERY_BUDGET_EXCEEDED,
					source,
				},
			),
			(
				"TableReferenceIntegrity",
				|| ClientError::TableReferenceIntegrityFailed {
					failure: integrity_failure(),
				},
				|source| StorageError::TableReferenceIntegrity {
					failure: integrity_failure(),
					source,
				},
			),
			(
				"UnsupportedUnderParentDecisions",
				|| {
					ClientError::Admin(
						wendelon_client::WendelonAdminError::UnsupportedUnderParentDecisions,
					)
				},
				|source| StorageError::UnsupportedUnderParentDecisions { source },
			),
			(
				"BackupHoldActive",
				|| {
					ClientError::Admin(wendelon_client::WendelonAdminError::BackupHoldActive {
						progress: wendelon_client::HeldDropProgress::Fenced,
					})
				},
				|source| StorageError::BackupHoldActive {
					progress: wendelon_client::HeldDropProgress::Fenced,
					source,
				},
			),
			(
				"Client",
				|| ClientError::WriteFailed {
					status: wendelon::schema::WriteStatus::INTERNAL_ERROR,
				},
				|source| StorageError::Client { source },
			),
		]
	}

	#[test]
	fn client_error_downcasts_every_backend_source() {
		let cases = backend_cases();
		assert_eq!(cases.len(), 10);
		for (variant, client, wrap) in cases {
			let error = wrap(Box::new(client()));
			assert!(
				format!("{error:?}").starts_with(variant),
				"{variant}: {error:?}"
			);
			let kept =
				client_error(&error).unwrap_or_else(|| panic!("{variant}: no client source"));
			assert_eq!(format!("{kept:?}"), format!("{:?}", client()), "{variant}");
		}
	}

	#[test]
	fn client_error_is_none_for_a_foreign_backend_source() {
		let error = StorageError::Client {
			source: Box::new(std::io::Error::other("not a client error")),
		};
		let source = std::error::Error::source(&error).expect("the backend source is kept");
		assert!(source.downcast_ref::<std::io::Error>().is_some());
		assert!(client_error(&error).is_none());
	}

	#[test]
	fn client_error_is_none_without_a_source() {
		for error in [
			StorageError::Cancelled,
			StorageError::Internal {
				message: "internal".to_string(),
			},
			StorageError::DescriptorEvolved {
				table_id: crate::ir::TableId(1),
			},
		] {
			assert!(client_error(&error).is_none(), "{error:?}");
		}
	}

	#[test]
	fn map_storage_err_matches_storage_error_from_client() {
		let ok: Result<u8, ClientError> = Ok(7);
		assert_eq!(ok.map_storage_err().expect("Ok passes through"), 7);

		let mapped = Err::<(), _>(ClientError::AuthorizationFailed)
			.map_storage_err()
			.expect_err("Err is mapped");
		let direct = storage_error_from_client(ClientError::AuthorizationFailed);
		assert_eq!(format!("{mapped:?}"), format!("{direct:?}"));
		assert_eq!(mapped.to_string(), direct.to_string());
	}
}

#[cfg(test)]
mod adr540_query_status_tests {
	use super::*;

	/// The typed status arm outranks the Unavailable catch-all, the rendering names
	/// the status with its numeric value, and `storage unavailable` is reserved for
	/// failures that genuinely carry no server status.
	#[test]
	fn named_status_maps_typed_and_unavailable_stays_reserved() {
		let status = wendelon::schema::ReadStatus::QUERY_BUDGET_EXCEEDED;
		let mapped =
			storage_error_from_client(wendelon_client::ClientError::QueryFailed { status });
		assert!(matches!(
			mapped,
			StorageError::QueryFailed {
				status: wendelon::schema::ReadStatus::QUERY_BUDGET_EXCEEDED,
				..
			}
		));
		assert_eq!(
			mapped.to_string(),
			"wendelon query failed: query_budget_exceeded(11)"
		);

		// Wendelon ADR 0160: a stopping node is the reason, not a storage that is unavailable.
		let stopping = storage_error_from_client(wendelon_client::ClientError::QueryFailed {
			status: wendelon::schema::ReadStatus::NODE_DRAINING,
		});
		assert!(matches!(
			stopping,
			StorageError::QueryFailed {
				status: wendelon::schema::ReadStatus::NODE_DRAINING,
				..
			}
		));
		assert_eq!(
			toron_core::error::storage_error_class(&stopping),
			"node_draining"
		);

		let transport = storage_error_from_client(wendelon_client::ClientError::Io(
			std::io::Error::new(std::io::ErrorKind::ConnectionReset, "peer reset"),
		));
		assert_eq!(transport.to_string(), "storage unavailable");
	}
}

/// Pins every arm of `storage_error_from_client`, in order, in
/// `behaviour/storage_error_from_client_error.txt`: the resulting variant, its Display, and
/// the source it keeps.
#[cfg(test)]
mod client_error_conversion_tests {
	use std::error::Error as _;
	use std::io::{Error as IoError, ErrorKind};

	use arrow::datatypes::{DataType, Field, Schema};
	use wendelon::schema::{
		ClientWriteId, IndexObjectId, LocalityPolicy, MutationCommitKnowledge, MutationStopReason,
		PbcRejectCode, PhysicalDescriptorFingerprint, PrimaryKeyDescriptor, ReadStatus,
		RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
		TableReferenceIntegrityFailureMeta, TableSchemaDescriptor, TenantId, WriteStatus,
	};
	use wendelon_client::{
		ClientError, DropOperationId, HeldDropProgress, SchemaGeneration,
		TableReferenceIntegrityFailure, WendelonAdminError,
	};

	use super::{StorageError, storage_error_from_client};
	use crate::fixture_file::{FixtureFile, Outcome};

	fn descriptor_fingerprint() -> PhysicalDescriptorFingerprint {
		let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
		TableSchemaDescriptor::new(
			TableObjectId::new([0xee; 16]),
			1,
			"local",
			"errors",
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor")
		.physical_descriptor_fingerprint
	}

	fn io(kind: ErrorKind, message: &str) -> ClientError {
		ClientError::Io(IoError::new(kind, message))
	}

	/// Every `ClientError` shape, named by the mapping arm it probes. A `miss` case is
	/// one that arm's guard must let through.
	fn client_error_cases() -> Vec<(&'static str, ClientError)> {
		let tenant_id = TenantId::new(7);
		let table_object_id = TableObjectId::new([0xa5; 16]);
		let operation_id = ClientWriteId {
			client_uuid: [0x11; 16],
			sequence_no: 7,
			idempotency_ttl_ms: 1_000,
			_pad: 0,
		};
		let integrity_meta = TableReferenceIntegrityFailureMeta {
			tenant_id,
			table_object_id: [0xa5; 16],
			missing_slab_id: 4,
			reference_kind: 1,
			origin: 2,
			_pad: [0; 6],
		};
		vec![
			(
				"arm01.authorization_failed",
				ClientError::AuthorizationFailed,
			),
			(
				"arm02.io_interrupted_query_cancelled",
				io(ErrorKind::Interrupted, "QUERY_CANCELLED"),
			),
			(
				"arm02.io_interrupted_table_query_cancelled",
				io(ErrorKind::Interrupted, "TABLE_QUERY_CANCELLED"),
			),
			(
				"arm02.miss_io_interrupted_typed_cancelled_status",
				ClientError::Io(IoError::new(
					ErrorKind::Interrupted,
					wendelon::client::QueryStatusError {
						status: ReadStatus::QUERY_CANCELLED,
					},
				)),
			),
			(
				"arm02.miss_io_other_kind_query_cancelled",
				io(ErrorKind::Other, "QUERY_CANCELLED"),
			),
			(
				"arm02.miss_io_interrupted_without_marker",
				io(ErrorKind::Interrupted, "read interrupted"),
			),
			(
				"arm03.table_descriptor_evolved",
				ClientError::TableDescriptorEvolved {
					expected: descriptor_fingerprint(),
					observed: None,
				},
			),
			(
				"arm04.table_reference_integrity_failed",
				ClientError::TableReferenceIntegrityFailed {
					failure: TableReferenceIntegrityFailure {
						tenant_id,
						table_object_id,
						reference_kind: 1,
						missing_slab_id: 4,
						origin: 2,
					},
				},
			),
			(
				"arm05.io_table_reference_integrity",
				ClientError::Io(IoError::new(
					ErrorKind::InvalidData,
					wendelon::client::TableReferenceIntegrityQueryError {
						failure: integrity_meta,
					},
				)),
			),
			(
				"arm06.query_failed",
				ClientError::QueryFailed {
					status: ReadStatus::QUERY_BUDGET_EXCEEDED,
				},
			),
			(
				"arm07.quota_exceeded",
				ClientError::QuotaExceeded { tenant_id },
			),
			(
				"arm07.tenant_suspended",
				ClientError::TenantSuspended { tenant_id },
			),
			(
				"arm07.tenant_unavailable",
				ClientError::TenantUnavailable { tenant_id },
			),
			(
				"arm07.io_connection_reset",
				io(ErrorKind::ConnectionReset, "fixed transport failure"),
			),
			(
				"arm08.admin_transport",
				ClientError::Admin(WendelonAdminError::Transport {
					message: "fixed transport failure".to_string(),
				}),
			),
			(
				"arm09.read_failed",
				ClientError::ReadFailed {
					status: ReadStatus::RETENTION_EXPIRED,
				},
			),
			(
				"arm10.table_write_rejected",
				ClientError::TableWriteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_SCHEMA_STALE,
				},
			),
			(
				"arm11.table_delete_rejected",
				ClientError::TableDeleteRejected {
					reject_code: PbcRejectCode::PBC_REJECT_BATCH_TOO_LARGE,
				},
			),
			(
				"arm12.write_failed",
				ClientError::WriteFailed {
					status: WriteStatus::INTERNAL_ERROR,
				},
			),
			(
				"arm12.mutation_stopped",
				ClientError::MutationStopped {
					operation_id,
					status: WriteStatus::INTERNAL_ERROR,
					reason: MutationStopReason::DEADLINE,
					knowledge: MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
					refusal: None,
				},
			),
			(
				"arm12.mutation_answer_inconsistent",
				ClientError::MutationAnswerInconsistent {
					operation_id,
					status: WriteStatus::OK,
					knowledge: MutationCommitKnowledge::UNSPECIFIED,
				},
			),
			(
				"arm12.schema_update_rejected",
				ClientError::SchemaUpdateRejected {
					reason_code: 3,
					message: "fixed schema refusal".to_string(),
				},
			),
			(
				"arm12.admin_table_missing",
				ClientError::Admin(WendelonAdminError::TableMissing { table_object_id }),
			),
			(
				"arm12.admin_generation_mismatch",
				ClientError::Admin(WendelonAdminError::GenerationMismatch {
					expected: SchemaGeneration::new(2),
					committed: SchemaGeneration::new(3),
				}),
			),
			(
				"arm12.admin_table_already_dropping",
				ClientError::Admin(WendelonAdminError::TableAlreadyDropping {
					table_object_id,
					existing_operation_id: DropOperationId {
						tenant_id,
						table_object_id,
						schema_generation: SchemaGeneration::new(2),
					},
				}),
			),
			(
				"arm12.admin_table_already_dropped",
				ClientError::Admin(WendelonAdminError::TableAlreadyDropped { table_object_id }),
			),
			(
				"arm12.admin_dependent_indexes_present",
				ClientError::Admin(WendelonAdminError::DependentIndexesPresent {
					indexes: vec![IndexObjectId::new([0x1c; 16])],
				}),
			),
			(
				"arm12.admin_unsupported_under_parent_decisions",
				ClientError::Admin(WendelonAdminError::UnsupportedUnderParentDecisions),
			),
			(
				"arm12.admin_backup_hold_not_begun",
				ClientError::Admin(WendelonAdminError::BackupHoldActive {
					progress: HeldDropProgress::NotBegun,
				}),
			),
			(
				"arm12.admin_backup_hold_fenced",
				ClientError::Admin(WendelonAdminError::BackupHoldActive {
					progress: HeldDropProgress::Fenced,
				}),
			),
		]
	}

	/// `variant | Display | source`, the variant read from the derived Debug.
	fn describe(error: &StorageError) -> String {
		let variant = format!("{error:?}")
			.chars()
			.take_while(char::is_ascii_alphanumeric)
			.collect::<String>();
		let source = match error.source() {
			Some(source) => format!("kept: {source}"),
			None => "none".to_string(),
		};
		format!("{variant} | {error} | source {source}")
	}

	#[test]
	fn every_from_client_error_arm_is_pinned() {
		let cases = client_error_cases();
		let mut fixture = {
			let declared = cases
				.iter()
				.map(|(case, _)| (*case, Outcome::Ok))
				.collect::<Vec<_>>();
			FixtureFile::new(
				env!("CARGO_MANIFEST_DIR"),
				env!("CARGO_PKG_NAME"),
				"behaviour/storage_error_from_client_error.txt",
				&declared,
			)
		};
		for (case, client_error) in cases {
			fixture.ok(case, describe(&storage_error_from_client(client_error)));
		}
		fixture.finish();
	}
}
