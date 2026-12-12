# ADR 0757: Move the error classification into the core error module

This is step S3-II-A of ADR 0748 (R0, toron-core), planned on main 9c0ad6f7 (S3-II-C2, ADR 0756, pushed). It is the last S3-II step.

**Approval:** S3-II's scope was approved 3/3 by Claude, Codex and Gemini: the order E, P, S, C, A, and for A, "classification stays in core and export moves to the adapter". This plan reaches that split by moving the classification out of audit.rs, not the export. The Decision says why. It needs its own 3/3, and A's build packet gets its own vote.

## Context
**What ADR 0748 places where:**
- core: "the `StorageError` enum and its pure `storage_error_class` (from error.rs and audit.rs)";
- toron: "cli.rs and cli/, config.rs, telemetry.rs, and audit export".

ADR 0751 D7 lists audit.rs among the core files "whole until S3-II splits them", and its D6 leaves audit.rs's config, sql_wire, network::observability and observability edges to this step.

**audit.rs at main** is 1,880 lines. Its production code ends at :1495; the test module runs from :1496 to the end.
- Its only classification is ten functions at :926-1079: worker_task_error_class and task_failure_error_class (pub), and runtime_, execution_, storage_, binding_, catalog_, frontend_, wire_ and spill_error_class (private).
  - Each is an exhaustive match from a `crate::error` type to a `&'static str`.
  - They name only BindingError, CatalogError, ExecutionError, FrontendError, QueryError, RuntimeError, SpillError, StorageError, TaskFailureKind and WireError.
  - error.rs defines eight of those and imports RuntimeError and TaskFailureKind (`pub use distributed::{...}`).
- Everything else is the audit event and its export:
  - the event vocabulary: ToronAuditOperation, ToronAuditEventClass, StatementClass, DurationBucket, RowCountBucket, SqlErrorCodeClass and the rest;
  - ToronAuditEvent and its conversion to observability's AuditEvent;
  - the metrics, the observer, the emitter and the worker.
- Nothing outside the ten functions names any of the ten error types. The test module names none of them, and none of the ten functions.

**The 10 crossing rows** (of 77 at main) are all audit.rs prod rows:
- crate::config::AuditConfig;
- observability::audit, and the six names audit.rs re-exports from it: ArchiveAuditConfig, AuditArchiveLockMode, AuditOutcome, AuditSinksConfig, DEFAULT_AUDIT_ARCHIVE_MAX_SEGMENT_BYTES and SyslogAuditConfig;
- crate::network::observability::ReadinessState;
- crate::sql_wire::SqlErrorCode.

Every one is used by the event or export code, none by the classification.

**Who uses audit.rs:** no core file imports anything from `crate::audit`. Its users are adapter files and tests:
- server/mod.rs, coordinator.rs, daemon.rs, telemetry.rs, config.rs and network/observability.rs;
- tests/sql_listener_test.rs, observability_listener_test.rs and storage_error_api_test.rs;
- the architecture modules observability_audit.rs and observability_telemetry.rs.

The classification has three callers, all through the audit path: coordinator.rs:8334 (`crate::audit::worker_task_error_class`), server/mod.rs:8 and :1361, and storage_error_api_test.rs:17 and :454 (`toron::audit::worker_task_error_class`). task_failure_error_class has no caller outside audit.rs.

**Readers of the two files' text:**
- **toron's src/audit.rs** is read by 30 of observability_audit.rs's 93 tests (its other reads are Wendelon's audit.rs).
- **src/error.rs** is read at 7 sites, two of them String helpers shared by several tests:
  - descriptor_sync.rs (:460, :643, :655), nominal_type_identity.rs:46 (error_source), qualified_resolution.rs:16 (error_source), sql_planner_surface.rs:2250 and storage_wendelon_boundary/wendelon_catalog.rs:16;
  - plus core_invariants.rs:61 and error.rs's own scan, which skip error.rs by path.
- **Whole-tree scans:** error.rs's three `architecture_guard_*` scans read every src file line by line. They look for a public `Result<_, String>`, a RecordBatch column-name lookup, and stream collection outside the coordinator. The ten functions contain none of these.
- **A prototype on slim** (the change below, rustfmt-clean) was checked with a per-test reader audit, which maps each test to the toron files it reads, directly or through a String helper. It changes the count of 13 literals and the presence of none that matters:
  - 11 are `error.contains(..)` names that go from 1 to 2 occurrences: TableAlreadyExists, SchemaMismatch, AdminUnavailable, AdminFailed, FingerprintResolution, UnknownTableRef, AmbiguousTableRef, UnknownColumnInRelation, AmbiguousColumnRef, NominalTypeMismatch and LogicalTypeNotFound. All stay true.
  - 2 are tests that read error.rs and check the literal against another file: descriptor_sync.rs:464 against daemon.rs, nominal_type_identity.rs:1296 against catalog.rs.
  - No literal in a test that reads audit.rs changes count in audit.rs.

**The guard.** core_boundary.rs's `CORE_FILES: [&str; 25]` includes "audit.rs" (:37). The packet's scanner, core_crossings.py, carries the same list.

## Decision
**D1. The ten functions move to error.rs, byte for byte.**
- The block audit.rs:926-1079, with the blank line after it, is cut from audit.rs. It is inserted in error.rs after QueryError's closing brace (:405) and before `#[cfg(test)] mod tests` (:406).
- Visibility is unchanged: two pub, eight private.
- audit.rs loses 155 lines and error.rs gains 155. rustfmt leaves both as they are.

**D2. audit.rs keeps the public paths.**
- Its `use crate::error::{BindingError, ..., WireError};` (four lines, :16-19) becomes `pub use crate::error::{task_failure_error_class, worker_task_error_class};`. All ten error-type imports are unused once D1 moves the functions.
- `toron::audit::worker_task_error_class` and `toron::audit::task_failure_error_class` stay valid. No caller changes.
- core_split_path_identity.rs gains `error_classification_is_one_function_item_at_both_paths`. It asserts `item_type_id` equality for both functions, at toron::audit and toron::error, the pattern of `record_bounded_route_is_one_function_item_at_both_paths`. The module doc gains one sentence for ADR 0757.

**D3. audit.rs leaves the core file set.**
- With the classification in error.rs, nothing in audit.rs is core under ADR 0748. The audit event, its vocabulary and its export are "audit export".
- No core file imports audit.rs, so reclassifying it adds no row.
- In core_boundary.rs, CORE_FILES becomes `[&str; 24]` without "audit.rs". The packet's scanner copy drops it the same way.
- core_boundary_crossings.tsv loses its 10 audit.rs rows (77 -> 67) and gains none. error.rs gains no row: the moved code names only error.rs's own types.
- This records the S3-II split ADR 0751 D7 anticipated ("whole until S3-II splits them"), the way S and C moved their adapter halves out. The split here is by file, not by a new adapter file.

**D4. A placement pin.** core_boundary.rs (844 lines at main, under ADR 077's 2,500) gains `error_classification_lives_in_core_error_module`. It asserts that:
- error.rs defines each of the ten functions once;
- audit.rs defines none of them;
- audit.rs's only `crate::error` import is D2's re-export line.

**Why not move the export out instead.** Keeping audit.rs core and moving the event and export code (most of its 1,880 lines) to a new adapter file would:
- re-export its 23 public items and the 6 observability names from a core file, each a new crossing row, against the S/C advice to prefer an adapter facade;
- repoint the 30 observability_audit.rs tests that read src/audit.rs;
- leave a core file holding only the classification of types error.rs owns.

D1-D3 is a 155-line move with no re-export crossing and no reader change.

## Verification (A's build packet, its own vote)
**On slim, before sealing:**
- a generator applies D1-D4 to main's tree, and rustfmt gives the commit's files byte for byte;
- the crossing scan, with audit.rs out of the scanner's core list, equals main's list minus the 10 rows;
- the reader audit's rows are sealed as expected and classified. The packet re-derives them and compares;
- the moved block is byte-identical: audit.rs:926-1080 at main equals the inserted error.rs span at the tip.

**On bigfoot,** C's packet structure:
- seal check, preflight and change-set;
- regeneration, crossings and controls;
- clippy compare;
- diag in default and feature-matrix mode with the per-target readout;
- the nilket lane through the judge;
- required tests: D2's and D4's pins, error.rs's and audit.rs's unit tests, the 30 observability_audit tests that read audit.rs, the 13 reader tests above, storage_error_api_test's classification test and core_boundary's tests. Exact names come from `--list`.

## Out of scope
- **S3-III:** the spill IO trait and the remaining imports the source guard reports.
- **S4:** the crate move. At S4, error.rs moves to toron-core and audit.rs stays in toron. D2's re-export then names toron-core's path, and the ten functions stay pub/private as they are, because their callers reach only the two pub ones.
