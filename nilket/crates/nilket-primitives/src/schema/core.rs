use bytemuck::{Pod, Zeroable};
use serde::{Deserialize, Serialize};

// ============================================================
//  HYBRID LOGICAL CLOCK — 16 bytes, fixed
//
//  Comparison order: physical_ms → logical → node_id.
//  Merge rule at leader: max(local, remote) + 1 on logical.
//  physical_ms must not drift >250ms from NTP source.
//  node_id breaks ties deterministically — set to Raft node
//  ID of the stamp originator.
// ============================================================
#[derive(
	Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Pod, Zeroable, Serialize, Deserialize,
)]
#[repr(C)]
pub struct HybridTimestamp {
	/// Wall-clock milliseconds since Unix epoch (48 bits used, upper 16 reserved)
	pub physical_ms: u64,
	/// Monotonic counter; reset to 0 when physical_ms advances
	pub logical: u32,
	/// Originating node ID (the numeric `id` portion of a `NodeId`); breaks ties for identical (physical, logical) pairs
	pub node_id: u32,
}

// ============================================================
//  CLIENT WRITE ID — 32 bytes, fixed
//
//  Provides exactly-once semantics across client retries.
//
//  Idempotency contract:
//    • client_uuid: 16-byte UUIDv7 (the SDK default), immutable for the
//      lifetime of one client instance and never shared with another:
//      no two client instances, concurrent or sequential, in any process,
//      may issue counter adds under one client_uuid.
//    • sequence_no: strictly monotonic per client instance.
//    • (client_uuid, sequence_no) names exactly one logical write. A
//      counter add presented under a known pair with a different counter
//      key or delta is refused (WRITE_KEY_CONFLICT), never replayed.
//    • Leader maintains cache keyed on (client_uuid, sequence_no)
//      → WriteResponseMeta. Entries expire after idempotency_ttl_ms
//      OR piggy-backed ack (client's next write implicitly acks
//      all seq < current_seq - ack_window).
//    • Server clamps ttl to [1_000, 300_000] ms.
// ============================================================
#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable, Serialize, Deserialize)]
#[repr(C)]
pub struct ClientWriteId {
	/// 16-byte UUIDv7; unique to one client instance for all time
	pub client_uuid: [u8; 16],
	/// Strictly monotonic within one client instance
	pub sequence_no: u64,
	/// Client-suggested cache retention in ms; server clamps to [1s, 300s]
	pub idempotency_ttl_ms: u32,
	/// Pad to 32-byte alignment
	pub _pad: u32,
}

impl ClientWriteId {
	/// Canonical idempotency identity: the bytes that must agree
	/// across retries of the same logical write. Matches the
	/// server-side idempotency cache key
	/// (`(client_uuid, sequence_no)`) — `idempotency_ttl_ms` is a
	/// hint, `_pad` is alignment, neither contributes to identity.
	///
	/// Anything that needs a retry-stable derivation off
	/// `ClientWriteId` (e.g., the ADR 045 §4a append-only
	/// locality preimage) MUST use these bytes — never the raw
	/// 32-byte struct via `bytemuck::bytes_of`, which would also
	/// hash TTL / padding and break retry convergence.
	pub fn canonical_idempotency_bytes(&self) -> [u8; 24] {
		let mut bytes = [0u8; 24];
		bytes[..16].copy_from_slice(&self.client_uuid);
		bytes[16..24].copy_from_slice(&self.sequence_no.to_le_bytes());
		bytes
	}

	/// The issuance time of this write id: the unix milliseconds its UUIDv7
	/// `client_uuid` carries, or `None` when the uuid is not a UUIDv7.
	pub fn issued_unix_millis(&self) -> Option<u64> {
		uuid_v7_unix_millis(self.client_uuid)
	}
}

/// The unix milliseconds a UUIDv7 carries, or `None` for any other uuid. The one
/// issuance predicate: a write id is a v7 identity exactly when this is `Some`,
/// and its issuance time is that value. Mutation-outcome expiry, CTAS operation
/// ids, the SDK's caller-id check and the counter dedup horizon all use it.
pub fn uuid_v7_unix_millis(bytes: [u8; 16]) -> Option<u64> {
	if bytes[6] >> 4 != 7 || bytes[8] >> 6 != 2 {
		return None;
	}
	Some(
		(u64::from(bytes[0]) << 40)
			| (u64::from(bytes[1]) << 32)
			| (u64::from(bytes[2]) << 24)
			| (u64::from(bytes[3]) << 16)
			| (u64::from(bytes[4]) << 8)
			| u64::from(bytes[5]),
	)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
#[repr(C)]
pub struct WriteStatus(pub u8);

impl WriteStatus {
	pub const OK: Self = Self(0);
	pub const EPOCH_STALE: Self = Self(1);
	pub const NOT_LEADER: Self = Self(2);
	pub const DUPLICATE: Self = Self(3); // Idempotency cache hit; original replayed
	pub const PROXY_LIMIT: Self = Self(4); // proxy_hop > 2
	pub const PAYLOAD_TOO_LARGE: Self = Self(5);
	pub const LEASE_EXPIRED: Self = Self(6);
	pub const INVALID_LEASE_SIGNATURE: Self = Self(7);
	pub const INTERNAL_ERROR: Self = Self(8);
	pub const QUOTA_EXCEEDED: Self = Self(9);
	pub const TENANT_SUSPENDED: Self = Self(10);
	pub const TENANT_UNAVAILABLE: Self = Self(11);
	pub const AUTHORIZATION_FAILED: Self = Self(12);
	/// The data branch is already durable and the leader durably
	/// recorded pending-finalization intent, but the Control Ring
	/// finalization has not committed yet. Retrying the same write
	/// id is safe and should either reconcile the write to a
	/// committed result or return this same status again.
	pub const FINALIZATION_PENDING: Self = Self(13);
	/// The request was rejected by bounded post-auth admission
	/// control before the data path began durable work. Retrying
	/// after a short backoff is allowed.
	pub const BACKPRESSURED: Self = Self(14);
	/// ADR 075 D5: a `COUNTER_ADD` with `delta == 0` (a mutation must
	/// move the counter; explicit point reads observe the value). No
	/// mutation occurred. Not retryable as-is.
	pub const COUNTER_ZERO_DELTA: Self = Self(15);
	/// ADR 075 D5: a `COUNTER_ADD` whose `previous + delta` would
	/// overflow `u64`. Rejected WITHOUT mutating — no wrap, no
	/// saturate. Not retryable as-is.
	pub const COUNTER_OVERFLOW: Self = Self(16);
	/// ADR 075: a `COUNTER_ADD` was rejected because the cluster runs
	/// with replication factor > 1 but multi-node counter replication
	/// (ring-driven participant set + peer-identity witness, cut-8b) is
	/// not yet wired. Fail-closed: the add would otherwise be durable
	/// only on the primary, silently violating D3's durable-quorum.
	/// `rf = 1` (the default) is unaffected.
	pub const COUNTER_REPLICATION_UNSUPPORTED: Self = Self(17);
	/// The target table is fenced because a published reference points at a
	/// missing backing slab. No append is acknowledged while that state holds.
	pub const TABLE_REFERENCE_INTEGRITY_FAILED: Self = Self(18);
	/// ADR 542: the caller's original end-to-end mutation deadline expired.
	pub const WRITE_DEADLINE_EXCEEDED: Self = Self(19);
	/// ADR 542: no durability progress occurred for the server stall bound.
	pub const WRITE_STALLED: Self = Self(20);
	/// ADR 542: the caller consumed its bounded attempt budget before either clock.
	pub const WRITE_ATTEMPTS_EXHAUSTED: Self = Self(21);
	/// ADR 542: the retained outcome was reclaimed; this id may never be applied anew.
	pub const WRITE_OPERATION_EXPIRED: Self = Self(22);
	pub const WRITE_OPERATION_UNKNOWN: Self = Self(23);
	/// This write id already names a different add (`COUNTER_ADD`: another
	/// counter key or delta). Nothing was applied, and the response carries
	/// zero values rather than the recorded add's outcome. Not retryable as-is.
	pub const WRITE_KEY_CONFLICT: Self = Self(24);
	/// A counter add's write id is not a UUIDv7 identity, or was issued further
	/// in the future than the server's clock-skew allowance. Nothing was applied,
	/// and the same write id is refused again. Not retryable as-is.
	pub const WRITE_IDENTITY_INVALID: Self = Self(25);
	/// ADR 0732: this operation's recorded outcome is a refusal; it did not commit and
	/// will not under this identity. Always with knowledge `KNOWN_NOT_COMMITTED`.
	pub const WRITE_REFUSED: Self = Self(26);
	/// Wendelon ADR 0156 D6: under ParentDecisions the table's retained schema generations
	/// cannot be served (a secondary index across an ALTER, or an ALTER-introduced default
	/// outside the supported grammar). This attempt staged and proposed nothing, and nothing
	/// is recorded under its identity; a copy of the same request that crossed the check may
	/// still commit, so it is always sent with knowledge `INDETERMINATE`. Retrying the same
	/// identity answers that copy's outcome, is refused again while the table stays unsafe,
	/// and proceeds once the index rows are gone. Not retryable as-is.
	pub const WRITE_TABLE_SCHEMA_UNSERVABLE: Self = Self(27);

	pub const fn as_str(self) -> &'static str {
		match self {
			Self::OK => "ok",
			Self::EPOCH_STALE => "epoch_stale",
			Self::NOT_LEADER => "not_leader",
			Self::DUPLICATE => "duplicate",
			Self::PROXY_LIMIT => "proxy_limit",
			Self::PAYLOAD_TOO_LARGE => "payload_too_large",
			Self::LEASE_EXPIRED => "lease_expired",
			Self::INVALID_LEASE_SIGNATURE => "invalid_lease_signature",
			Self::INTERNAL_ERROR => "internal_error",
			Self::QUOTA_EXCEEDED => "quota_exceeded",
			Self::TENANT_SUSPENDED => "tenant_suspended",
			Self::TENANT_UNAVAILABLE => "tenant_unavailable",
			Self::AUTHORIZATION_FAILED => "authorization_failed",
			Self::FINALIZATION_PENDING => "finalization_pending",
			Self::BACKPRESSURED => "backpressured",
			Self::COUNTER_ZERO_DELTA => "counter_zero_delta",
			Self::COUNTER_OVERFLOW => "counter_overflow",
			Self::COUNTER_REPLICATION_UNSUPPORTED => "counter_replication_unsupported",
			Self::TABLE_REFERENCE_INTEGRITY_FAILED => "table_reference_integrity_failed",
			Self::WRITE_DEADLINE_EXCEEDED => "write_deadline_exceeded",
			Self::WRITE_STALLED => "write_stalled",
			Self::WRITE_ATTEMPTS_EXHAUSTED => "write_attempts_exhausted",
			Self::WRITE_OPERATION_EXPIRED => "write_operation_expired",
			Self::WRITE_OPERATION_UNKNOWN => "write_operation_unknown",
			Self::WRITE_KEY_CONFLICT => "write_key_conflict",
			Self::WRITE_IDENTITY_INVALID => "write_identity_invalid",
			Self::WRITE_REFUSED => "write_refused",
			Self::WRITE_TABLE_SCHEMA_UNSERVABLE => "write_table_schema_unservable",
			_ => "unknown",
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable, Serialize, Deserialize)]
#[repr(C)]
pub struct Consistency(pub u8);

impl Consistency {
	pub const LINEARIZABLE: Self = Self(0); // Requires valid lease or quorum check
	pub const SERIALIZABLE: Self = Self(1); // Leader's committed state, no lease needed
	pub const STALE: Self = Self(2); // Any replica, no freshness guarantee
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Pod, Zeroable)]
#[repr(C)]
pub struct ReadStatus(pub u8);

impl ReadStatus {
	pub const OK: Self = Self(0);
	pub const KEY_NOT_FOUND: Self = Self(1);
	pub const EPOCH_STALE: Self = Self(2);
	pub const NOT_LEADER: Self = Self(3);
	pub const LEASE_EXPIRED: Self = Self(4);
	pub const INVALID_LEASE_SIGNATURE: Self = Self(5);
	pub const E_SAFE_BEHIND: Self = Self(6); // Follower's e_safe < required; retry leader
	/// The query path could not complete its lazy-migration fan-out
	/// (Plan 019). One or more ledger-overlapping source replicas
	/// were unreachable or returned a non-OK status, so a local
	/// scan would miss versions only held on those sources. The
	/// client must retry; the answer is explicitly *not* partial.
	pub const MIGRATION_INCOMPLETE: Self = Self(7);
	pub const TENANT_UNAVAILABLE: Self = Self(8);
	pub const AUTHORIZATION_FAILED: Self = Self(9);
	/// The query's PBC program failed validation or referenced an
	/// unsupported column shape. The caller must fix the program;
	/// retrying unchanged bytes will not succeed.
	pub const QUERY_INVALID_PROGRAM: Self = Self(10);
	/// The server terminated the query after it exceeded its bounded
	/// execution envelope (rows, slabs, or wall time).
	pub const QUERY_BUDGET_EXCEEDED: Self = Self(11);
	/// The caller requested a snapshot older than the node's MVCC
	/// retention floor. Retrying the same `as_of_hlc` is not useful
	/// unless retention policy changes.
	pub const RETENTION_EXPIRED: Self = Self(12);
	/// The request was rejected by bounded post-auth admission
	/// control before the read or query work began. Retrying after
	/// a short backoff is allowed.
	pub const BACKPRESSURED: Self = Self(13);
	/// The table-query request was planned against a physical
	/// descriptor fingerprint that no longer matches the server's
	/// descriptor for the requested table generation.
	pub const TABLE_DESCRIPTOR_EVOLVED: Self = Self(14);
	/// The table-query request was cancelled through TABLE_QUERY_CANCEL_REQ.
	pub const QUERY_CANCELLED: Self = Self(15);
	/// A published table reference points at a slab that is no longer
	/// resolvable. The accompanying query-response trailer carries the
	/// table/reference/slab/origin diagnostic; retrying cannot make the
	/// acknowledged state readable.
	pub const TABLE_REFERENCE_INTEGRITY_FAILED: Self = Self(16);
	/// The query made no progress for the server's sliding no-progress bound. A
	/// progressing scan never carries this status; a stalled one always does.
	pub const QUERY_STALLED: Self = Self(17);
	/// The caller's end-to-end deadline expired. The deadline is absolute and
	/// non-resetting; it travels as remaining duration and is derived into a local
	/// monotonic instant on receipt.
	pub const QUERY_DEADLINE_EXCEEDED: Self = Self(18);

	/// ADR 0091: a server-side execution failure after dispatch. Reported as a
	/// typed terminal frame instead of an unframed stream close, so a query
	/// that dies mid-stream names itself rather than surfacing as `early eof`.
	pub const QUERY_EXECUTION_FAILED: Self = Self(19);

	/// Wendelon ADR 0156 D6: under ParentDecisions the table's retained schema generations
	/// cannot be served (a secondary index across an ALTER, or an ALTER-introduced default
	/// outside the supported grammar). Refused before any row; a refresh does not help, and
	/// the table serves again once its index rows are gone.
	pub const TABLE_SCHEMA_UNSERVABLE: Self = Self(20);

	/// Wendelon ADR 0160: this node is stopping and has ended or refused the read. Another
	/// replica can answer it; this one will not.
	pub const NODE_DRAINING: Self = Self(21);

	/// The canonical named-status list. ADR 540's totality guard holds the mapping
	/// honest: a new status constant added without an entry here (and an `as_str`
	/// name) fails the guard, because a status the server can emit but the boundary
	/// cannot name is how failures collapse into generic errors.
	pub const ALL_NAMED: [Self; 22] = [
		Self::OK,
		Self::KEY_NOT_FOUND,
		Self::EPOCH_STALE,
		Self::NOT_LEADER,
		Self::LEASE_EXPIRED,
		Self::INVALID_LEASE_SIGNATURE,
		Self::E_SAFE_BEHIND,
		Self::MIGRATION_INCOMPLETE,
		Self::TENANT_UNAVAILABLE,
		Self::AUTHORIZATION_FAILED,
		Self::QUERY_INVALID_PROGRAM,
		Self::QUERY_BUDGET_EXCEEDED,
		Self::RETENTION_EXPIRED,
		Self::BACKPRESSURED,
		Self::TABLE_DESCRIPTOR_EVOLVED,
		Self::QUERY_CANCELLED,
		Self::TABLE_REFERENCE_INTEGRITY_FAILED,
		Self::QUERY_STALLED,
		Self::QUERY_DEADLINE_EXCEEDED,
		Self::QUERY_EXECUTION_FAILED,
		Self::TABLE_SCHEMA_UNSERVABLE,
		Self::NODE_DRAINING,
	];

	pub const fn as_str(self) -> &'static str {
		match self {
			Self::OK => "ok",
			Self::KEY_NOT_FOUND => "key_not_found",
			Self::EPOCH_STALE => "epoch_stale",
			Self::NOT_LEADER => "not_leader",
			Self::LEASE_EXPIRED => "lease_expired",
			Self::INVALID_LEASE_SIGNATURE => "invalid_lease_signature",
			Self::E_SAFE_BEHIND => "e_safe_behind",
			Self::MIGRATION_INCOMPLETE => "migration_incomplete",
			Self::TENANT_UNAVAILABLE => "tenant_unavailable",
			Self::AUTHORIZATION_FAILED => "authorization_failed",
			Self::QUERY_INVALID_PROGRAM => "query_invalid_program",
			Self::QUERY_BUDGET_EXCEEDED => "query_budget_exceeded",
			Self::RETENTION_EXPIRED => "retention_expired",
			Self::BACKPRESSURED => "backpressured",
			Self::TABLE_DESCRIPTOR_EVOLVED => "table_descriptor_evolved",
			Self::QUERY_CANCELLED => "query_cancelled",
			Self::TABLE_REFERENCE_INTEGRITY_FAILED => "table_reference_integrity_failed",
			Self::QUERY_STALLED => "query_stalled",
			Self::QUERY_DEADLINE_EXCEEDED => "query_deadline_exceeded",
			Self::QUERY_EXECUTION_FAILED => "query_execution_failed",
			Self::TABLE_SCHEMA_UNSERVABLE => "table_schema_unservable",
			Self::NODE_DRAINING => "node_draining",
			_ => "unknown",
		}
	}
}

#[cfg(test)]
mod adr540_read_status_tests {
	use super::*;

	#[test]
	fn every_named_status_has_a_distinct_name_and_code() {
		let mut codes = std::collections::BTreeSet::new();
		let mut names = std::collections::BTreeSet::new();
		for status in ReadStatus::ALL_NAMED {
			assert_ne!(
				status.as_str(),
				"unknown",
				"status {} is in ALL_NAMED without an as_str name",
				status.0
			);
			assert!(codes.insert(status.0), "duplicate code {}", status.0);
			assert!(names.insert(status.as_str()), "duplicate name");
		}
	}

	/// Wendelon ADR 0156 D6: the unservable-schema refusals keep their codes and names.
	#[test]
	fn the_unservable_schema_statuses_keep_their_codes_and_names() {
		assert_eq!(ReadStatus::TABLE_SCHEMA_UNSERVABLE.0, 20);
		assert_eq!(
			ReadStatus::TABLE_SCHEMA_UNSERVABLE.as_str(),
			"table_schema_unservable"
		);
		assert!(ReadStatus::ALL_NAMED.contains(&ReadStatus::TABLE_SCHEMA_UNSERVABLE));
		assert_eq!(WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE.0, 27);
		assert_eq!(
			WriteStatus::WRITE_TABLE_SCHEMA_UNSERVABLE.as_str(),
			"write_table_schema_unservable"
		);
	}
}
