//! Errors that other modules' tests need but cannot spell: architecture rules keep some
//! identifiers out of those modules' source text. Test-only and on the adapter side (ADR 0760), so
//! the core error module does not name the client error.

use wendelon_client::ClientError;

use crate::error::StorageError;

/// The permission-denied storage error, with the one client error that maps to it.
pub(crate) fn permission_denied() -> StorageError {
	StorageError::PermissionDenied {
		source: Box::new(ClientError::AuthorizationFailed),
	}
}
