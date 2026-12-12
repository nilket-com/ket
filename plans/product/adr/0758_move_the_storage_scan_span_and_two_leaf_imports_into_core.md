# ADR 0758: Move the storage scan span and two leaf imports into core

This is step S3-III-L of ADR 0748 (R0, toron-core), planned on main 5c30f9c5 (S3-II-A, ADR 0757, pushed). It is the first S3-III step.

**Approval:** S3-III's scope r2 was approved 3/3 by Claude, Codex and Gemini: the order L, K, T, IO, F, with these terms for L:
- the tracing target pinned;
- `storage_scan_trace_context` moving with the private id helper;
- one enabled switch and one hash recipe;
- the ADR 068/069 guards retargeted without weakening.

This plan needs its own 3/3, and L's build packet gets its own vote.

**Sequencing.** ADR 0748's prose has "the spill IO trait ..., then the remaining imports". S3-III takes the small leaf imports (L, K, T) first and the spill IO trait (probe, then ADR) after them. F closes S3. This is an explicit adjustment of that order, recorded here. IO's design does not depend on L, K or T.

## Context
**The four rows.** L takes these rows of core_boundary_crossings.tsv (67 at main), all prod:

| Core file | Line | Path | Target |
|---|---|---|---|
| sql_planner.rs | :45 | `toron_client::TemporalInterval` | extern:toron_client |
| exec.rs | :474 | `crate::coordinator::materialize_scan_stream` | coordinator.rs |
| exec/scan_open.rs | :27 | `crate::telemetry::storage_scan_span` | telemetry.rs |
| exec/join/streaming.rs | :23428 | `crate::telemetry::storage_scan_span` | telemetry.rs |

**TemporalInterval.** toron-client/src/lib.rs:13 is `pub use boson::{TemporalInterval, TemporalIntervalError};`, so `toron_client::TemporalInterval` is boson's type. boson (shared/boson) has no dependencies, and toron already depends on it (Cargo.toml:54).

**materialize_scan_stream** is at coordinator.rs:148-152:
- it is `pub(crate)`;
- its body is `stream.try_collect().await` over a `MeteredScanStream`;
- its callers are exec.rs:474 and coordinator/delete.rs:35 (`super::materialize_scan_stream`);
- it is the only `TryStreamExt` use in coordinator.rs (:9 imports `{StreamExt, TryStreamExt}`).

Two whole-tree guards keep scan-stream collection in one place. Each scans every file under src/ and allows `try_collect`, `ScanStream::collect` and `.batches.collect` only in src/coordinator.rs (and error.rs, which holds a guard's own markers):
- error.rs `architecture_guard_scan_stream_collection_localized` (:663);
- core_invariants.rs `scan_stream_collection_localized` (:54).

coordinator.rs:151 is the only such line in src/ at main.

**The scan span** is built in telemetry.rs (844 lines). telemetry.rs imports observability (:6-21), config, audit and network::observability, so it is adapter. Its pieces:
- `storage_scan_span` (pub, :453) takes the request's trace context:
  - with one, it calls `child_span("toron.storage.scan", parent.trace_id, storage_scan_span_id(request), parent.span_id, true)`;
  - without one, it calls `unsampled_span("toron.storage.scan", request.query_id, storage_scan_span_id(request))`.
- Both helpers return `Span::none()` unless `enabled()`, then hex the ids and match the name to one `tracing::info_span!` arm. The other arms (planning, dispatch) are telemetry's own.
- `storage_scan_trace_context` (pub(crate), :470) maps an existing parent to `TraceContext { trace_id: parent.trace_id, span_id: storage_scan_span_id(request) }`. It does not consult `enabled()`. wendelon_storage.rs:201 and :697 call it.
- `storage_scan_span_id` (private, :753) is BLAKE3 over STORAGE_SCAN_SPAN_DOMAIN (:48), the query id, the table id (u64 BE) and the morsel (u32 BE, u32 BE) when present, through `span_id_from_hash` (:775) and `nonzero_span_id` (:788).
- The unsampled span's trace id is `trace_id_for_query` (pub, :702): BLAKE3 over TRACE_ID_DOMAIN (:44) and the query id, through `nonzero_trace_id` (:781).
- `hex_trace_id` and `hex_span_id` (pub, :795/:799) are over the private `hex_bytes` and `hex_digit`.
- `enabled()` (pub, :309) reads `static TELEMETRY_ENABLED: AtomicBool` (:51). Only `TelemetryHandle::shutdown` (:86, false) and `install_global` (:113, true) write it.

**The tracing target.** Neither `info_span!` arm names a target, so `tracing` uses `module_path!()`, "toron::telemetry". That target is what TORON_LOG's EnvFilter (`build_env_filter`, :146; `.with_target(true)` at :132/:170) filters and prints. observability's OTLP layer exports it as the `tracing.target` attribute (observability/src/telemetry/mod.rs:530/:584). Moving the macro calls to another module would change it silently.

**Readers of the moved text** (a per-test reader audit of the prototype, plus a hand check of every tree-walking test whose literals occur in the added lines):
- observability_telemetry.rs reads src/telemetry.rs on 18 lines. The guards whose literals move are:
  - adr068_trace_id_is_derived_blake3_not_literal_query_id;
  - adr068_query_id_is_not_exported_as_span_attribute;
  - adr068_boundary_span_ids_are_toron_derived_nonzero;
  - adr068_error_status_and_bounded_error_class_on_failed_spans;
  - adr068_storage_scan_spans_do_not_change_storage_results, which also reads scan_open.rs's call text;
  - adr069_wendelon_trace_consumer_is_toron_only;
  - adr069_storage_scan_span_id_remains_private_to_telemetry.
- predicate_pushdown.rs has two negative scans over a list that includes src/telemetry.rs (:1215, :1305), and optimizer_accrual.rs:2389 has a negative check on it.
- **wendelon/tests/architecture_test.rs:8215 `adr074_no_toron_production_change`** reads toron's src/telemetry.rs and asserts `pub(crate) fn storage_scan_trace_context(` is there.
- toron-tpch/src/main.rs:18496 `include_str!`s streaming.rs for ADR 587's line pins. L's streaming.rs change replaces one line in place, so no line number moves.
- The other count changes are incidental, and none changes a presence:
  - `\n}\n` and `\n` delimiters in coordinator.rs (core_invariants.rs:582/:591, resource_governance.rs:206/:756/:1025);
  - "or" in sql_planner.rs (dml_delete_update.rs:232/:1293, read inside the lower_insert and update blocks, which L does not touch);
  - ".await" in coordinator.rs (row_identity.rs:231, read inside the MutationSourceExecutor block).

## Decision
**D1. TemporalInterval through boson.** sql_planner.rs:45 becomes `use boson::TemporalInterval as LoweredIntervalLiteral;`. This is the same type, so nothing else changes (temporal.rs:569's `LoweredIntervalLiteral::CalendarMonths` needle stays true).

**D2. materialize_scan_stream moves to scan_metering.rs (core).**
- The function moves byte for byte, its parameter written `MeteredScanStream` in its own module. It goes just before scan_metering.rs's test module, and scan_metering.rs imports `TryStreamExt`.
- exec.rs:474 and coordinator/delete.rs:35 call `crate::scan_metering::materialize_scan_stream`.
- coordinator.rs drops the function and its now-unused `TryStreamExt` import.
- **The two collection guards are retargeted.** They now allow src/scan_metering.rs where they allowed src/coordinator.rs, and each also asserts that scan_metering.rs holds exactly one collection line. The invariant stays "one place collects a scan stream". The place is now one line, not a whole exempt file.

**D3. The scan span and the trace identity move to a new core file, scan_trace.rs.** It is declared `mod scan_trace;` in lib.rs (private: its items are public through telemetry.rs).
- **It holds, byte for byte:**
  - TRACE_ID_DOMAIN and `trace_id_for_query` (pub);
  - STORAGE_SCAN_SPAN_DOMAIN and `storage_scan_span_id` (private);
  - `storage_scan_trace_context` (pub(crate));
  - `span_id_from_hash` (now pub(crate), for telemetry's other span ids);
  - `nonzero_trace_id` and `nonzero_span_id`;
  - `hex_trace_id` and `hex_span_id` (pub), with `hex_bytes` and `hex_digit`.
- **It holds the one switch:** `static TELEMETRY_ENABLED`, `pub fn enabled()`, and `pub(crate) fn set_enabled(bool)`. telemetry.rs's two stores become `set_enabled(false)` and `set_enabled(true)`. Its other span builders keep calling `enabled()`.
- **The storage scan span** is `pub fn storage_scan_span(request)`, which is `storage_scan_span_with_enabled(request, enabled())`. That function:
  - returns `Span::none()` when disabled;
  - otherwise builds the sampled or unsampled span from the two former arms. They have the same name, fields, field order and values (`otel.sampled = true` / `false`, `toron.error_class = field::Empty`).
  - **The target is pinned:** each `info_span!` names `target: "toron::telemetry"`, so TORON_LOG filtering and the exported `tracing.target` are unchanged.
  - Only the callsite's module path and file/line change. Nothing in toron or observability reads those.
- **The trace context still maps a parent whatever the switch.** It is moved unchanged.
- **telemetry.rs re-exports:**
  - `pub use crate::scan_trace::{enabled, hex_span_id, hex_trace_id, storage_scan_span, trace_id_for_query};`
  - `pub(crate) use crate::scan_trace::storage_scan_trace_context;`

  Every `crate::telemetry::` and `toron::telemetry::` path keeps resolving: daemon.rs, server/mod.rs and wendelon_storage.rs are unchanged. telemetry.rs imports `set_enabled` and `span_id_from_hash`, and loses its two scan arms, the moved items, AtomicBool and ScanRequest. telemetry.rs goes from 844 to 737 lines.
- **exec/scan_open.rs:27 and exec/join/streaming.rs:23428** call `crate::scan_trace::storage_scan_span(&req)`.

**D4. Pins in scan_trace.rs's tests.**
- **`storage_scan_ids_keep_the_base_recipe`** checks golden values computed from main's recipe. They were computed independently on slim with a reference BLAKE3, checked against the BLAKE3 test vectors for "" and "abc":
  - `trace_id_for_query(QueryId::from_u128(2))` = a903ed660a9f91c1eb1bea3728b7b0bd;
  - the scan span id for query 2, table 4, no morsel = 48281331cdf4c7f0;
  - with morsel (3, 4) = aff45c6e81c78f0e;
  - the trace context is None without a parent, and with one it is (the parent's trace id, 48281331cdf4c7f0).
- **`storage_scan_span_keeps_the_telemetry_target_and_fields`** captures spans with a test subscriber under `tracing::subscriber::with_default`. It asserts:
  - for the sampled and unsampled span: target "toron::telemetry", name "toron.storage.scan", the exact field list in order, and the recorded values;
  - when disabled: `Span::none()` and no span created.

  The switch is a parameter here, so no test touches the global switch.

**D5. The guards are retargeted, none weakened.**
- **Every positive needle on a moved item reads src/scan_trace.rs,** and a new check asserts that telemetry.rs no longer defines that item (trace_id_for_query, TRACE_ID_DOMAIN, STORAGE_SCAN_SPAN_DOMAIN, nonzero_span_id, "toron.storage.scan", storage_scan_span_id).
- **Every negative needle that covered telemetry.rs now covers both files.** These are all of them, found by reading each of the 18 observability_telemetry tests that read telemetry.rs and each other reader:
  - the query-id attribute markers in production (adr068_query_id_is_not_exported_as_span_attribute);
  - the nine span-attribute markers (sql, statement, table and column names, tenant and session ids, descriptor fingerprint, peer, query id) in production (adr068_no_sql_table_tenant_session_descriptor_peer_queryid_span_attrs);
  - the three V1 names (adr068_toron_telemetry_surface_is_brand_clean_no_v1);
  - `mod otlp` and `fn encode_export_trace_service_request` (adr068_toron_telemetry_wrapper_uses_observability_telemetry);
  - `Uuid::from_u128` and the literal-id copy (adr068_trace_id_is_derived_blake3_not_literal_query_id);
  - `error = %` (adr068_error_status_and_bounded_error_class_on_failed_spans);
  - projected_columns and pbc_predicate (adr068_storage_scan_spans_do_not_change_storage_results);
  - optimizer_evidence (optimizer_accrual.rs adr207);
  - predicate_pushdown's markers (its two file lists).

  Sampling stays query-root only: adr068_sampling_is_head_based_deterministic_and_query_root_only keeps its count of two `head_sample(` calls in telemetry.rs and asserts scan_trace.rs has none.

  Plan r1 missed the span-attribute and V1 guards (Gemini found them), and r2 adds them. Reading the other tests then added the otlp-wrapper and sampling ones.

  For projected_columns and pbc_predicate, scan_trace.rs's check reads its production code, because D4's test builds a whole ScanRequest. telemetry.rs's check still reads all of telemetry.rs.
- **New checks:**
  - scan_trace.rs's production code holds `target: "toron::telemetry",` exactly twice;
  - telemetry.rs imports `set_enabled` and `span_id_from_hash` from scan_trace.rs;
  - telemetry.rs re-exports `storage_scan_trace_context`.
- **`adr069_storage_scan_span_id_remains_private_to_telemetry` keeps its name,** for test continuity. It now asserts the helper is private to scan_trace.rs and that telemetry.rs does not name it at all. The comment says why.
- **scan_open.rs's needle** becomes `let span = crate::scan_trace::storage_scan_span(&req);`.
- **Wendelon's adr074_no_toron_production_change** reads `pub(crate) fn storage_scan_trace_context(` in scan_trace.rs and the re-export line in telemetry.rs.

**D6. The boundary.**
- core_boundary.rs's `CORE_FILES` becomes `[&str; 25]` with "scan_trace.rs", and the packet scanner's copy gains it.
- The four rows leave core_boundary_crossings.tsv (67 -> 63). scan_trace.rs adds none: it imports only crate::distributed::identity and crate::storage, both core, plus tracing and blake3, and its tests add crate::ir, nilket_primitives and postcard.

**S4 visibility, named now.** When scan_trace.rs and scan_metering.rs move to toron-core, toron (the adapter) needs:
- `set_enabled` and `span_id_from_hash` as `pub` (hidden from docs);
- `storage_scan_trace_context` as `pub`, still re-exported as pub(crate) by telemetry.rs;
- `materialize_scan_stream` as `pub`, for coordinator/delete.rs.

S4's packet makes exactly these visibility changes.

## Verification (L's build packet, its own vote)
**On slim, before sealing:**
- a generator applies D1-D6 to main's tree, and rustfmt gives the commit's files byte for byte;
- the crossing scan, with scan_trace.rs added to the scanner's core list, equals main's list minus the four rows;
- the reader audit's rows are sealed as expected and classified. The packet re-derives them and compares;
- every retargeted needle is evaluated statically against the tip (check_l.py's needle checks, all as intended);
- the moved items are byte-identical to their main text, apart from D3's stated changes: the switch setter, the two pub(crate) visibilities and the scan span builder.

**On bigfoot,** A's packet structure:
- seal check, preflight and change-set;
- regeneration, crossings and controls;
- clippy compare;
- diag in default and feature-matrix mode;
- the nilket lane through the judge;
- **required tests:**
  - D4's two pins;
  - every observability_telemetry test D5 touches, and wendelon's adr074_no_toron_production_change;
  - both collection guards, telemetry.rs's two unit tests and scan_metering's tests;
  - wendelon_storage's adr069 trace tests;
  - temporal.rs's LoweredIntervalLiteral test and core_boundary's tests;
  - the incidental readers above.

  Exact names come from `--list`.

## Out of scope
- **K, T, IO and F:** the CTAS intent fingerprint, the test homes, the spill IO trait and the facade close.
- **telemetry.rs's other spans** (query, planning, dispatch, task) and their ids stay in the adapter. No core file builds them.
