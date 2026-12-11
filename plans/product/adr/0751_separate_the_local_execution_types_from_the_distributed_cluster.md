# ADR 0751: Separate the local execution types from the distributed cluster

This is step S3-I of ADR 0748 (R0, toron-core), planned on main 623015f7.

**Approval:** the step plan was reviewed in three rounds and approved 3/3 by Claude, Codex and Gemini (round 3, seal 6a367a9fb451). Amendment 1, written during implementation before any build, was approved 3/3 (seal ed343a5fd071). S3-I is one packet, with its own sealed build packet and its own vote.

## Context
ADR 0748 S3-I is "the distributed split": local and cluster halves of budget, determinism and the task types, and a local cancellation token, separate from distributed cancellation. Files stay in the toron crate. S4 moves them.

Measured at 623015f7:
- **Core-bound use of `crate::distributed`:** 74 references in 22 files. By distributed module:
  - **task:** TaskTelemetry is used in 10 files. The other items are TaskTelemetryPhases, TaskPhaseReceipt, JoinSpillPath, JoinSpillObservation, JoinInputReplayLedger, JoinRuntimeObservation and its Mode, JoinBuildProfile, ExistenceSummaryProfile, JoinSelectionLocality and its Sides, PartitionWorkConcurrencyObservation and its Path, RowCount, RuntimeFilterFragment, RUN_LENGTH_BUCKET_MINIMUMS, INPUT_BATCH_COUNT_BUCKET_MINIMUMS, MAX_TASK_ROUTE_LABELS and record_bounded_route.
  - **budget:** QueryBudget, ByteCount, BudgetDimension, TaskBudget, TenantBudget, TenantBudgetPolicy and TenantDescriptorSyncAccountant.
  - **determinism:** SortPolicy and canonical_arrow_ipc_digest.
  - **cancellation:**
    - DownstreamCancellationContext (exec.rs, storage.rs);
    - DownstreamAttemptRegistry and DownstreamCancellationTrigger, in tests;
    - WendelonTableQueryAttempt and WendelonTableQueryCancelSender (storage.rs).
  - **identity:** QueryId, StageId, AttemptId, TaskId and WorkerId.
  - **fragment:** FragmentError (error.rs).
  - **arrow_ipc:** encode_record_batch (binder/tests.rs).
- **task.rs** (1,395 lines):
  - **Lines 18-920** hold the telemetry and observation types, from ArrowIpcDigest's derive through the end of the test module that starts at :858. Their edges are identity's ExchangeId and StageId, crate::ir, crate::phase_ledger, and nilket-primitives types reached as wendelon::schema.
  - **Lines 922 onward** hold the cluster task spec: ScanShare, TaskSpec, the shuffle and partition refs, PartitionManifest, PartitionEntry and RetryPolicy. Its edges are WorkerEndpoint, TaskExecutionContext, server::spill::SpillId and TaskBudget.
  - **RuntimeFilterFragment (lines 1119-1124)** is pure: a u32 and two nilket-primitives types. Core's exec/runtime_filter.rs uses it.
- **budget.rs** (2,670 lines) imports identity::FrameByteLen, crate::storage::TenantId (toron's own `u64` newtype) and tokio. **determinism.rs** (311 lines) imports task::ArrowIpcDigest, and calls `wendelon::hash::blake3::digest` at :56; that is `nilket_primitives::hash::blake3::digest`.
- **identity.rs** (206 lines): its only crate edge is `pub use toron_client::QueryId;`. ir.rs:5 re-exports QueryId from identity.
  - **QueryId** is defined in toron-client/src/protocol.rs:14-39: a `Uuid` newtype with derives (Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize), an inherent impl (new via now_v7, from_uuid, from_u128, get) and Default.
  - **toron-client** depends on quinn, rustls, tls-pki and tokio. It has uuid with the serde and v7 features, and no arrow.
- **cancellation.rs** (1,556 lines):
  - **DownstreamCancellationContext** wraps a DownstreamAttemptRegistry. It has four inherent methods:
    - is_cancelled;
    - cancelled;
    - register_wendelon_table_query_attempt (:286);
    - cancel_registered_attempts (:294). partition_store.rs:264 calls it on reader drop, with the WorkerCancelTask trigger.
  - **The registry is generic except at one point.** It marks the cancelled bit and wakes waiters (notify_waiters). Then it fans out, holding a Semaphore permit (MAX_DOWNSTREAM_CANCEL_FANOUTS = 64, :19, also used by ActiveTaskRegistry at :627), and each attempt runs under DOWNSTREAM_CANCEL_ACK_TIMEOUT (:18). The outcome is recorded in DownstreamCancellationMetrics.
    - The one Wendelon point is the cancel call, `sender.cancel_table_query_attempt(target, tenant_id, request_id)`, and its mapping: ACCEPTED → Accepted, TERMINAL → AlreadyTerminal, any other status → RemoteError, error → RemoteError, timeout → RemoteTimeout. Each non-accepted path has its own `tracing::warn!` text.
    - Registration returns `Result<DownstreamAttemptGuard, DownstreamRegistrationError>`, which is AlreadyCancelled once the bit is set. The guard unregisters on drop.
  - **Callers of register_wendelon_table_query_attempt:** storage.rs:1051 (WendelonTableStorage's attempt hook), and cancellation.rs's own tests (:1286, :1320, :1340).
- **toron has no direct nilket-primitives dependency.**
- **Tests that name these files** (toron and wendelon tests):

  | File | References | Files | Kinds |
  |---|---|---|---|
  | task.rs | 17 | 9 | source reads; two scan lists (predicate_pushdown.rs:1222, :1311); two lists in binder_decomposition.rs (:277, and :407 for cancellation.rs); the filename exclusion exec_decomposition.rs:1200, which exempts the sole `counters.matched_rows =` writer, now in task.rs's telemetry half |
  | budget.rs | 35 | 7 | unchanged, since budget.rs does not move |
  | cancellation.rs | 21 | 4 | — |

  Wendelon's architecture_test reads cancellation.rs (:7600, :7872). It needs WendelonTableQueryCancelSender, cancel_table_query_attempt and DownstreamAttemptRegistry there, and register_wendelon_table_query_attempt and table_query_stream_with_runtime_filter_and_attempt_hook in storage.rs.
- **Line caps** on files this step edits:

  | File | Now | Cap | Headroom |
  |---|---|---|---|
  | binder.rs | 6,484 | 6,484 | 0 |
  | exec.rs | 7,593 | 7,597 | 4 |
  | exec/join.rs | 3,464 | 3,465 | 1 |

  exec/join.rs has 15 inline `crate::distributed::task::` paths. Architecture modules are capped at 2,500 lines.
- **The crossing baseline** (core_crossings.py, sealed with this plan, run at 623015f7) is in baseline-623015f7.tsv: 563 crossings in core files, 327 of them prod and 236 test. By target:

  | Target | Crossings |
  |---|---|
  | wendelon_client | 240 |
  | wendelon | 233 |
  | distributed/task.rs | 48 |
  | lib.rs (the test-support fixture_file module) | 12 |
  | observability | 7 |
  | distributed/cancellation.rs | 7 |
  | telemetry.rs | 5 |
  | toron_client | 2 |
  | wendelon_evidence_store.rs | 2 |
  | coordinator.rs | 2 |
  | config.rs, sql_wire.rs, network/observability.rs, distributed/fragment.rs, distributed/arrow_ipc.rs | 1 each |

  It includes edges no earlier list named: exec.rs → crate::coordinator::materialize_scan_stream; exec/join/streaming.rs, exec/scan_open.rs and storage.rs → crate::telemetry; sql_planner.rs → toron_client::TemporalInterval; audit.rs → config, sql_wire and network::observability.

## Decisions
- **D1. Whole files that become core, in place.** budget.rs, determinism.rs and identity.rs are core-assigned and keep their paths. determinism imports ArrowIpcDigest from task_telemetry (D2) and calls `nilket_primitives::hash::blake3::digest` (D5). identity's QueryId follows D4.
- **D2. The task split.**
  - task.rs lines 18-920 and lines 1119-1124 (RuntimeFilterFragment) move byte-identically to a new core file, src/distributed/task_telemetry.rs. Only its import block is new.
  - task.rs keeps the rest and adds `pub use super::task_telemetry::*;`, so `crate::distributed::task::X` and `toron::distributed::task::X` still resolve for every moved item.
  - Core-bound files import the moved items from `crate::distributed::task_telemetry`. exec/join.rs takes its 15 inline paths through one short `use` block, so the file stays within its cap.
- **D3. Downstream cancellation: the generic registry moves to core, and only the Wendelon call stays.**
  - **A new core file, src/distributed/downstream_cancellation.rs,** receives byte-identically from cancellation.rs:
    - DOWNSTREAM_CANCEL_ACK_TIMEOUT and MAX_DOWNSTREAM_CANCEL_FANOUTS;
    - DownstreamCancellationTrigger (with ALL and as_str);
    - DownstreamCancellationOutcome, DownstreamCancellationMetrics and their counters;
    - DownstreamRegistrationError;
    - DownstreamCancellationContext, DownstreamAttemptRegistry and DownstreamAttemptGuard, with their Debug and Drop impls.
  - **The registry stores `Arc<dyn DownstreamAttemptCancel>`** instead of the Wendelon sender and attempt. DownstreamAttemptCancel is a new core trait:

    ```rust
    #[async_trait::async_trait]
    pub trait DownstreamAttemptCancel: Send + Sync {
    	async fn cancel(&self) -> DownstreamCancellationOutcome;
    }
    ```

    The fan-out keeps its timeout, the RemoteTimeout outcome and its warn text. The only change is the awaited call, `registered.cancel()`.
  - **The generic methods are inherent:**
    - `DownstreamAttemptRegistry::register_attempt(Arc<dyn DownstreamAttemptCancel>) -> Result<DownstreamAttemptGuard, DownstreamRegistrationError>`;
    - `DownstreamCancellationContext::register_attempt(...)`.

    is_cancelled, cancelled, cancel_registered_attempts and context() stay inherent and unchanged.
  - **cancellation.rs keeps:**
    - WendelonTableQueryAttempt, WendelonTableQueryCancelSender and its wendelon_client::Client impl, unchanged;
    - `impl From<CancellationTrigger> for DownstreamCancellationTrigger`;
    - a private `WendelonTableQueryCancel { sender, attempt }`, implementing DownstreamAttemptCancel with today's status mapping and its two warn texts, byte-identical;
    - the extension trait `WendelonTableQueryAttemptRegistration`, implemented for DownstreamCancellationContext and for DownstreamAttemptRegistry. Its methods are `register_wendelon_table_query_attempt(sender, attempt)` and `register_table_query_attempt(sender, attempt)`, each wrapping the pair and calling register_attempt.
  - **cancellation.rs re-exports** every name that moved: `pub use super::downstream_cancellation::{...}`.
  - **Behaviour is unchanged** because the context and registry are concrete types, as today. There is no downcast and no other handle type. Specifically:
    - AlreadyCancelled is returned once the bit is set;
    - the guard unregisters on drop;
    - cancel_registered_attempts sets the bit, wakes waiters, and fans out sequentially under one permit;
    - an exhausted permit records RemoteError for each attempt;
    - the metrics, outcomes and warn texts are the same.
  - **ADR 0748's "local cancellation token"** is this core context, built from `DownstreamAttemptRegistry::with_default_limits(None).context()`. It holds no Wendelon type. Core tests use it directly.
  - **Declared public API delta,** amending ADR 0748's out-of-scope line as S2's D4 did:
    - register_wendelon_table_query_attempt and the registry's register_table_query_attempt become methods of the extension trait, so a caller outside cancellation.rs adds `use toron::distributed::cancellation::WendelonTableQueryAttemptRegistration;`. storage.rs gains that one import, and every call keeps its text;
    - register_attempt and DownstreamAttemptCancel are new.
  - **Wendelon's architecture_test does not change.** Every string it reads stays in cancellation.rs or storage.rs.
- **D4. QueryId goes to a new leaf crate, nilket/crates/toron-query-id** (chosen 3/3 in round 1 as option (b)).
  - **It holds QueryId alone,** moved byte-identically: the derives, the inherent impl and Default.
  - **Its normal dependencies** are serde (derive) and uuid (serde and v7, as toron-client has them today).
  - **Re-exports:** toron-client re-exports it at protocol.rs and at its crate root, where `toron_client::QueryId` resolves today. identity.rs does `pub use toron_query_id::QueryId;`, and toron depends on toron-query-id.
  - **The denylist proof** applies to toron-query-id with ADR 0748's names. A separate check confirms that `cargo tree -p toron-client -e normal` contains no arrow and no nilket-primitives, under the default, `--no-default-features` and `--all-features` feature sets.
- **D5. nilket-primitives becomes a direct toron dependency.** task_telemetry.rs, downstream_cancellation.rs and determinism.rs name S1-moved types at nilket_primitives paths. Other files keep their wendelon paths until their own step. Cargo.toml and Cargo.lock change, and `cargo metadata --locked` proves the lock.
- **D6. Placements outside ADR 0748's list.** They stay crossings until the named step:
  - **core:** identity (D1, D4) and the tenant budget items (budget.rs is core);
  - **S3-II:** FragmentError (the error split); the Wendelon query-attempt types and storage.rs's telemetry edges (the storage split); audit.rs's config, sql_wire, network::observability and observability edges (the audit split);
  - **S3-III:**
    - exec.rs → coordinator::materialize_scan_stream;
    - exec/join/streaming.rs and exec/scan_open.rs → telemetry::storage_scan_span;
    - sql_planner.rs → toron_client::TemporalInterval;
    - binder/tests.rs → arrow_ipc and coordinator;
    - binder.rs → wendelon_evidence_store::DurableEvidenceBinding (S2's re-export, which S4 places in toron's re-export module);
    - every remaining wendelon and wendelon_client path;
    - the test-support fixture_file edges.
- **D7. The source guard, as a ratchet with an independent baseline.**
  - **The core file set:** ir/, binder/, sql_planner/ and exec/; ir.rs, binder.rs, sql_planner.rs, planner.rs and rune_engine.rs; exec.rs, aggregate_kernel.rs, canonical_expression.rs, cast_support.rs, date32.rs, timestamp.rs, temporal_format.rs, similar_to.rs, scan_metering.rs, phase_ledger.rs and pbc.rs; catalog.rs, storage.rs, error.rs and audit.rs (whole until S3-II splits them); and distributed/budget.rs, determinism.rs, identity.rs, task_telemetry.rs and downstream_cancellation.rs.
  - **A crossing** is a `crate::`, `super::` or `self::` path that resolves to a non-core file, or a path rooted at a denylisted crate: wendelon, wendelon_client, toron_client, quinn, rustls, rcgen, tls_pki or observability. It is checked in `use` trees (grouped trees expanded, `as` aliases removed) and in inline paths, with comments stripped.
  - **Each crossing is prod or test.** It is test when it sits in a `#[cfg(test)]` item or block, or in a file that a `#[cfg(test)] mod name;` declares (binder/tests.rs). A test row never matches a prod occurrence, so a test-only edge cannot authorise a production import.
  - **The baseline** is core_crossings.py's scan at 623015f7 (baseline-623015f7.tsv, sealed here). This step's expected tip set is the baseline minus the removals below. The packet seals it as expected-crossings.tsv, and every difference from the baseline is listed by row. S3-I removes:
    - every row targeting distributed/task.rs;
    - the rows targeting distributed/cancellation.rs that name moved items (DownstreamCancellationContext, DownstreamAttemptRegistry and DownstreamCancellationTrigger). storage.rs's WendelonTableQueryAttempt and WendelonTableQueryCancelSender rows stay, for S3-II;
    - identity.rs's toron_client row;
    - determinism.rs's wendelon::hash row.

    The moved code in task_telemetry.rs and downstream_cancellation.rs adds no row. One row is added: storage.rs's new production import, `crate::distributed::cancellation::WendelonTableQueryAttemptRegistration` (D3). It is removed with the storage split in S3-II. Every other row matches exactly.
  - **The Rust guard,** `core_files_import_only_core` in a new architecture module tests/architecture/core_boundary.rs, implements the same rule. It reads the committed list tests/architecture/core_boundary_crossings.tsv (file, kind, target, path).
    - It fails on a crossing that is not listed.
    - It fails on a listed row that no longer occurs, so the list only shrinks. S3-III ends with it empty.
    - The packet checks that the committed list equals expected-crossings.tsv, and that core_crossings.py on the final tip produces the same list. Two independent implementations must agree.
  - **The guard's in-test controls,** on altered in-memory copies of real core files. Each must be caught:
    - an added `crate::coordinator` import;
    - `use wendelon_client::ClientError;`;
    - a grouped `use crate::{distributed::{scheduler::X}}`;
    - an inline `crate::distributed::fragment::` path;
    - `use super::scheduler::X` in distributed/budget.rs;
    - `use quinn::Endpoint;`;
    - a `#[cfg(test)]` import moved out of its gate;
    - a listed row deleted from the source, which the list then reports stale.

    A path inside a comment must not be caught. core_crossings.py has the same controls in its self-test.

## Checks
1. **Moved code.**
   - task_telemetry.rs's body equals task.rs lines 18-920, then a blank line, then lines 1119-1124 of the parent;
   - downstream_cancellation.rs's moved items equal their parent text, with each changed line listed: the stored attempt type and the awaited call;
   - toron-query-id's QueryId text equals protocol.rs:14-39.

   The packet checks all three byte for byte.
2. **Identity of moved items,** in a new test.
   - Types: TypeId equality at the old and new paths, for every moved type: the task_telemetry items, the downstream_cancellation items, and QueryId at `toron_query_id::QueryId`, `toron_client::QueryId`, `toron::distributed::identity::QueryId` and `toron::ir::QueryId`.
   - toron-client's protocol module stays private, so a unit test inside toron-client checks that `protocol::QueryId`, `crate::QueryId` and `toron_query_id::QueryId` have one TypeId.
   - Constants: equal values at both paths (the bucket arrays, MAX_TASK_ROUTE_LABELS).
   - Functions: the TypeId of the uncoerced function item, through a generic helper `fn item_type_id<T: 'static>(_: &T) -> TypeId`, for record_bounded_route at `distributed::task` and `distributed::task_telemetry`. It is the only free function with two paths; determinism.rs's functions do not move.
   - Values: cross-assignment old ↔ new for QueryId and DownstreamCancellationContext.
3. **Wire bytes:** the postcard bytes of `QueryId::from_u128(0x0123456789abcdef0123456789abcdef)` are pinned. The value is captured at the parent and compared at the tip.
4. **Cancellation behaviour,** in new core tests with a fake DownstreamAttemptCancel:
   - waking a waiter that subscribed before cancel, and returning at once for one that subscribed after it;
   - AlreadyCancelled after cancel;
   - the guard unregistering on drop;
   - the fan-out calling each registered attempt once;
   - an exhausted permit recording RemoteError;
   - a slow attempt giving RemoteTimeout.

   partition_store's reader-drop cancel is covered by its existing tests, which run unchanged. cancellation.rs's tests module is byte-identical to the parent's.
5. **The suites:** the full toron, toron-tpch and wendelon suites, and all architecture tests, with the S0 fixtures and the capture rerun.
   - The packet requires these by exact name: the new guard, D7's controls, the identity test, the wire-bytes test, the cancellation tests, and every existing test the table re-points.
6. **Line caps.** binder.rs, exec.rs and exec/join.rs stay within their caps with no cap change. The impl is prototyped with rustfmt on slim, and each count is recorded. Any cap change would stop the step for a fresh decision. New and edited architecture modules stay at 2,500 lines or fewer.
7. **Dependencies:** the denylist trees for nilket-primitives and toron-query-id, D4's toron-client no-arrow check, and `cargo metadata --locked`.
8. **Clippy compare-exact,** fmt and the history checker.

## The test-change rule
Existing tests change only to follow code that moved. The packet's sealed table lists every test line that names task.rs or cancellation.rs, with its kind and what changes:
- **A source read** reads the file that now holds every string the test asserts. If the strings are in both files, it reads both, concatenated in parent order. The packet checks that each asserted string is in the new source.
- **A scan list** (a list of files scanned for forbidden or required tokens, such as predicate_pushdown.rs:1222 and :1311) keeps the old file and adds the new one. The scanned surface stays at least as large.
- **An allowlist** (binder_decomposition.rs:277 and :407, and others the packet finds) keeps the old file and adds the new one only where the allowed code moved there.
- **A filename exclusion** (exec_decomposition.rs:1200) moves to the file that now holds the exempted writer (task_telemetry.rs). The old file is then scanned, so the exemption does not widen.

No assertion is added to, removed from or weakened in an existing test. Wendelon's tests do not change. Every other test change is an addition: the guard module, the identity, wire and cancellation tests, and toron-query-id's tests.

## Sub-steps
One packet, S3-I, with plan then impl commits. It changes:
- in toron/src:
  - task.rs, cancellation.rs, identity.rs and determinism.rs;
  - the new task_telemetry.rs and downstream_cancellation.rs, and distributed/mod.rs (two `pub mod` lines);
  - the import lines of the core-bound files that use moved items;
  - storage.rs (one import);
- toron's Cargo.toml;
- the new crate nilket/crates/toron-query-id;
- toron-client's protocol.rs (which re-exports QueryId from the leaf) and Cargo.toml. lib.rs's existing root re-export is unchanged;
- Cargo.lock (the workspace's `crates/*` member glob already includes the new crate);
- the tests above.

## Risks and notes
- **One boxed future per cancelled attempt** (DownstreamAttemptCancel). It runs only on cancellation, beside a network round trip.
- **The glob re-export in task.rs** can shadow names. The identity test and clippy compare-exact catch any ambiguity.
- **The line caps leave little slack.** They are measured before sealing, as stated in check 6.
- **core_crossings.py is a text scanner,** not a compiler. Its agreement with the Rust guard, and both sets of controls, are the evidence. A crossing both miss is a shared blind spot, and S4's compile boundary is the final proof.

## Out of scope
- The storage, catalog, audit and error splits (S3-II).
- Spill IO and the remaining crossings (S3-III).
- Moving files between crates (S4).
- Any change to behaviour, wire bytes, metrics, log text or error text.

## Amendment 1 (during implementation, before any build)
While implementing on slim, before any build, four items came up that the plan did not cover. One review round approved them 3/3, with option (b) for A2.
- **A1. The fan-out identity test, `adr060_no_toron_identity_crosses_wendelon_cancel_wire`, cannot follow its strings.**
  - It reads the `tokio::spawn(async move` block in cancellation.rs that contains `cancel_table_query_attempt`. Under D3 the spawn is in core, and the Wendelon call is in `impl DownstreamAttemptCancel for WendelonTableQueryCancel`.
  - The test keeps its name and claim on that impl block: `self.attempt.target`, `.tenant_id` and `.request_id`, and none of its six forbidden strings.
  - It also checks the core fan-out block (the one containing `registered.cancel.cancel()`): none of the six strings, and no `cancel_table_query_attempt`.
- **A2. QueryId's 26 lines left toron-client's protocol.rs, which many tests read or scan.** No positive assertion depended on them. Those tests stay unchanged, and two checks are added:
  - a guard, `toron_query_id_crate_holds_only_query_id`, in toron-query-id's tests. The crate's src must hold only lib.rs, and that file's code after its crate doc must equal the pinned QueryId definition, impl bodies and imports. A new item, module, file or impl change fails it.
  - a packet check that every negative literal a test asserts against protocol.rs's own text is absent from the leaf at the tip.
- **A3. The root Cargo.lock also changes,** because crates/polariton depends on toron-client by path. The packet runs `cargo metadata --locked --offline` on the root manifest and on nilket's.
- **A4. Declared changes:**
  - the moved fan-out warns keep their tracing target, toron::distributed::cancellation, through an explicit target constant, and their text is unchanged;
  - MAX_DOWNSTREAM_CANCEL_FANOUTS becomes `pub(crate)`, because cancellation.rs still sizes ActiveQueryRegistry's semaphore with it;
  - the extension trait's two methods exist on both the context and the registry, with `register_wendelon_table_query_attempt` as a default method;
  - rustfmt reflows one moved `insert` call.
- **The test-change table also gains these entries:**
  - **optimizer.rs:1519** reads both task halves. Gemini found it: it reads task.rs only for negative assertions, so the file's narrower surface would weaken them. A sweep of every read for negative assertions over the whole file found it and optimizer_accrual.rs:446, and no other.
  - **Shared readers:** reads of both halves go through two helpers in tests/architecture/support.rs, `task_source_with_telemetry` and `cancellation_source_with_downstream`.
- **Check 1** compares downstream_cancellation.rs's moved items. The file's new `#[cfg(test)] mod tests` holds check 4's tests and is not part of the comparison.
