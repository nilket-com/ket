# ADR 0754: Split the Wendelon storage adapter out of the core storage module

This is step S3-II-S of ADR 0748 (R0, toron-core), planned on main bb96442b (S3-II-P pushed).

**Approval:** S3-II's scope was approved 3/3 by Claude, Codex and Gemini: the order E, P, S, C, A, and for S, "WendelonStorage* and the mapping and trace helpers go to a new adapter file. storage.rs keeps the core half and re-exports the moved names at their current paths." ADR 0753 (approved 3/3) left "the PBC wrappers' core-side choice (ADR 0749 D1)" to this plan. This plan was revised three times on review (r2: the shared test helpers, a line-neutral list rule under ADR 077's ceiling, and the benchmark that builds an in-memory scan; r3: D3's public metric effect, the fixture worker's change, and the exact change sets; r4: production-only readers, two cross-crate readers, exact item ranges with their doc comments, exec.rs's PBC test call, and a path-identity pin for D2). It needs its own 3/3, and S's build packet gets its own vote.

## Context
Every fact below was read at bb96442b.

**storage.rs** is 2,327 lines and holds 55 of the 207 rows in core_boundary_crossings.tsv. Its layout:
- core:
  - :1-547: the imports, the request and outcome types, ScanStream, the four traits StorageScan, StorageWrite, StorageDeleteRows and StorageAdmin, and InMemoryStorageScan and InMemoryTableStorage;
  - :686-931: UnsupportedStorageAdmin and the in-memory helpers (scan_in_memory_batch, projection and row-identity functions).
- adapter:
  - :548-684: WendelonStorageAdmin, its StorageAdmin impl, and the private map_wendelon_admin_error_to_storage and map_wendelon_client_error_to_storage;
  - :933-1373: WendelonStorageScan, WendelonStorageWrite and WendelonStorageDeleteRows with their impls; the private wendelon_table_query_trace_context, wendelon_table_query_trace_context_with_enabled and wendelon_table_query_options;
  - :1375-1390: the private append_projection. Its only caller is WendelonStorageScan (:1039), so it is adapter code.
- tests:
  - `mod tests` (:1392-2032). Each test and helper below is an item with its leading doc comments and attributes; the move check extracts them that way. 8 of its 17 tests use adapter items:
    - an_unsupported_drop_is_typed_and_a_transport_failure_stays_unavailable;
    - adr069_disabled_local_telemetry_sends_absent_even_with_context, adr069_enabled_unsampled_sends_unsampled_carrier and adr069_enabled_sampled_sends_sampled_carrier;
    - adr541_caller_deadline_crosses_to_wendelon_options and adr541_absent_caller_deadline_stays_absent;
    - wendelon_query_cancelled_maps_to_toron_cancelled and adr0093_already_dropped_never_collapses_into_table_not_found.

    The other 9 tests are core. Of its 14 helpers, adr069_scan_request is used only by adapter tests. Three are used by both modules:
    - table_scan_request (:1879) directly: 2 adapter calls and 8 core;
    - test_request (:1928), through adr069_scan_request, which calls test_request(None);
    - fingerprint (:1990), which both test_request and table_scan_request call.

    The other 10 are core only. The module's second `use` block (:1435-1444: DownstreamAttemptRegistry, DownstreamCancellationTrigger, Int32Array, and the runtime-filter constructors) serves only core tests and stays.
  - `mod table_error_mapping_tests` (:2034-2327, including its `///` doc comment at :2034-2036) pins the two mappers against behaviour/storage_error_table_mapping.txt. All of it is adapter.

**The boundary inside the file:**
- Core code names nothing in the adapter ranges.
- The adapter code reaches core only through its public items. It builds ScanStream only through ScanStream::new and ScanStream::from_batches, never through its private fields.
- None of the adapter's private functions is used outside storage.rs.

**The 55 rows:**
- 53 are names that only the adapter code and adapter tests use. They are:
  - the wendelon_client and wendelon paths;
  - crate::wendelon_storage_error::storage_error_from_client;
  - crate::telemetry::{enabled, storage_scan_trace_context};
  - crate::distributed::cancellation's three Wendelon attempt types, imported at :2-5;
  - the test-support crate::fixture_file rows in table_error_mapping_tests.
- 2 are core: scan_in_memory_batch's calls of wendelon::schema::pbc::execute_program (:790) and wendelon::schema::pbc::execute (:796).

**The PBC wrappers (ADR 0749 D1).** wendelon::schema::pbc::{execute, execute_program} are Wendelon's own functions. They call nilket-primitives' execute_program_observed with an observer that records into Wendelon's global metrics registry. nilket_primitives::schema::pbc exposes the same execution unobserved, as execute and execute_program.
- **Where the in-memory scans are built:**
  - in tests: toron's lib tests, daemon.rs's and exec's test modules, coordinator test modules and the integration tests;
  - in one benchmark: benches/distributed_runtime.rs:214, in spawn_worker. That bench builds its fragments directly, and its text has no `pbc`, `predicate` or `filter`, so its scans never reach the PBC calls. (benches/distributed_inner_equi_join.rs:773 names InMemoryStorageScan only in a comment.)
  - The two types are public (`toron::storage::InMemoryStorageScan` and `InMemoryTableStorage`). An outside caller that scans with a PBC predicate will see one change: the five PBC metrics in Wendelon's process-global registry (pbc_rows_scanned, pbc_rows_returned, pbc_exec_micros, pbc_kernel_error_total and pbc_intermediate_arrays, recorded by observe_pbc_execution, registry.rs:4117) are no longer recorded for those scans. No caller in the tree reads them for an in-memory scan.
- No toron test reads a PBC metric. The toron guards that name PBC check opcodes and markers in the source, not metrics.
- Two more core rows call a wrapper, both in tests:
  - pbc.rs's test at :645 runs a compiled program through wendelon::schema::pbc::execute;
  - exec.rs:6055, in the `#[cfg(test)]` RecordingStorageScan, calls wendelon::schema::pbc::execute.

  The list has no other core wrapper rows.
- **Guards on these calls:**
  - distributed_fixture.rs:108 asserts that storage.rs contains `wendelon::schema::pbc::execute`. Its test, adr238_reuses_production_pbc_evaluator, says the fixture worker reuses "the same call the real in-memory scan makes". Line :107 asserts the worker contains the same text, at src/bin/toron_fixture_worker.rs:834.
  - optimizer.rs:2164 asserts it of a test harness's scan. That harness is not core and does not change.

**Users of the moved names:**
- daemon.rs:71-72 and 112-115 and 189-201, through crate::storage;
- tests/sql_listener_test.rs:1731 and tests/wendelon_storage_execution_test.rs:27 (with its acceptance8 module), through toron::storage.

**Readers of storage.rs's text:**
- The literal "src/storage.rs" occurs 114 times in 22 test files, all under tests/architecture. (r1's count of 127 also counted calls of a local `storage_source()` and of wendelon_raft_storage_source.) Of the 114:
  - 72 read the file and assert text in it, including text in the adapter ranges such as `impl StorageScan for WendelonStorageScan`. One of them is the body of nominal_type_identity.rs's local storage_source() (:81-83), which its 8 callers use.
  - 41 are entries in a file array that a loop scans: `for path in [` (34, including optimizer.rs:2295), `for relative in [` (predicate_pushdown.rs: 4), `for source_file in [` (rune_frontend.rs:289, inline, and :1320), and `let sources = [` (row_identity.rs:602). Of these, 35 are PathBuf entries (the `for path` and `let sources` arrays) and 6 are `&str` entries (the `for relative` and `for source_file` arrays).
  - 1 is scan_attribution.rs:58's exemption.
- **Line pressure (ADR 077: 2,500 lines per architecture module, core_invariants.rs:337).** These affected files have the least room:

  | File | Lines | Array sites |
  |---|---|---|
  | join_order.rs | 2,488 | 16 |
  | optimizer_accrual.rs | 2,487 | 11 |
  | rune_frontend.rs | 2,487 | 2 |
  | predicate_pushdown.rs | 2,418 | 4 |
  | optimizer.rs | 2,414 | 1 |
  | sql_planner_surface.rs | 2,400 | 2 |
  | nominal_type_identity.rs | 2,320 | 0 |

  One added line per entry would put join_order.rs at 2,504.
- **Production-only readers.** Four read sites cut the text at its first `#[cfg(test)]`: observability_telemetry.rs reads storage.rs at :766, :918, :976 and :1041, and the split at :768, :920, :978 and :1043 keeps the production part. On a plain storage.rs-then-adapter concatenation, the split would drop the whole adapter file, because storage.rs's own tests come first. In storage.rs the first `#[cfg(test)]` is :1392, the start of `mod tests`.
- **Cross-crate readers.** wendelon/tests/architecture_test.rs reads crates/toron/src/storage.rs twice:
  - :7871, in adr073_toron_storage_scan_consumer_claim_is_retargeted_by_adr060, asserts table_query_stream_with_runtime_filter_and_attempt_hook and register_wendelon_table_query_attempt;
  - :8195, in adr074_no_toron_production_change, asserts `fn wendelon_table_query_trace_context(` and `wendelon_client::TableQueryTraceContext`.

  All four texts move to the adapter.
- **Readers that need no change:**
  - error.rs:490 (a toron unit test) reads storage.rs for `struct ScanRequest`, which stays.
  - core_boundary.rs:35 lists storage.rs as core, which it stays.
  - binder_decomposition.rs:400 is an allowlist entry for `git status --porcelain`, which sees only uncommitted changes.
  - nominal_type_identity.rs:906 and :936 label text that comes from its local storage_source().
- 20 architecture files also scan the whole src tree. Those scans pick up a new file without change.
- One guard exempts storage.rs by name: scan_attribution.rs:58 allows `.into_metered_parts()` only there. The adapter code does not call it.

## Decision
- **D1, the adapter file.**
  - New `src/wendelon_storage.rs`, declared `pub mod wendelon_storage;` in lib.rs next to wendelon_storage_error. It is not a core file.
  - It receives these in their current order, byte for byte, except for its own `use` lines:
    - :548-684;
    - :933-1390 (the three Wendelon types, the trace and option helpers, and append_projection).
  - Their `use` lines move with them. Core keeps only the imports core code still uses. The private functions stay private.
- **D2, the old paths.**
  - storage.rs gains `pub use crate::wendelon_storage::{WendelonStorageAdmin, WendelonStorageDeleteRows, WendelonStorageScan, WendelonStorageWrite};`. So `crate::storage::X` and `toron::storage::X` resolve for daemon.rs and both integration tests unchanged.
  - These are 4 declared rows (storage.rs → wendelon_storage.rs). This is ADR 0751 D6's pattern for binder.rs → wendelon_evidence_store::DurableEvidenceBinding: S4 places the re-export in toron's re-export module, and the rows leave with it.
  - No other file's path changes.
  - tests/core_split_path_identity.rs gains a test, storage_adapter_types_are_one_type_at_both_paths. It asserts with `same_type!` that each `toron::storage::WendelonStorage{Admin,DeleteRows,Scan,Write}` is `toron::wendelon_storage::` of the same name. This follows ADR 0751's and ADR 0752's pins.
- **D3, the PBC choice: core runs the shared executor.**
  - scan_in_memory_batch calls nilket_primitives::schema::pbc::execute_program and execute. Same program, same batch and same result, with no observation into Wendelon's metrics. The one behaviour change is public: an in-memory scan with a PBC predicate no longer adds to Wendelon's five PBC metrics. No test or caller in the tree reads them for an in-memory scan. The benchmark builds its scans without a PBC predicate, so it is unaffected.
  - pbc.rs's test at :645 and exec.rs's RecordingStorageScan at :6055 call nilket_primitives::schema::pbc::execute. At :6055 the line grows from 86 to 95 columns, so exec.rs stays at 7,593 lines, under its 7,597 cap. At storage.rs:790 the line grows from 94 to 103 columns, so rustfmt rewraps that one statement; storage.rs has no line cap.
  - After this, no core file calls Wendelon's wrappers.
  - The fixture worker (src/bin/toron_fixture_worker.rs, not core) changes its call at :834 to nilket_primitives::schema::pbc::execute, and its comment at :830 to name that function. So adr238's statement stays literally true: the worker and the in-memory scan call the same evaluator.
  - distributed_fixture.rs:107 and :108 retarget to `nilket_primitives::schema::pbc::execute`.
  - optimizer.rs:2164 and the integration-test harnesses keep Wendelon's wrapper.
- **D4, the tests.**
  - wendelon_storage.rs gets `#[cfg(test)] mod tests` with the 8 adapter tests and adr069_scan_request, byte for byte.
  - It also gets copies of the three shared helpers, table_scan_request, test_request and fingerprint. The copies are byte-identical, so test_request keeps its projection `Some(vec![ColumnOrdinal(1)])` and its morsel `Some((MorselId(1), 2))`. The module imports exactly what its tests and helpers name, and the move check lists those imports.
  - An architecture test, in storage_wendelon_boundary/descriptor_invalidation.rs (100 lines), extracts each of the three helpers from both files and asserts equal text, so they cannot drift.
  - `mod table_error_mapping_tests` moves whole, byte for byte, with its doc comment (:2034-2327). The S0 capture runs it by name filter (`cargo test -p toron --lib -- ... table_error_mapping_tests ...`). The filter matches `wendelon_storage::table_error_mapping_tests` as it matched `storage::table_error_mapping_tests`. Its fixture path is unchanged.
  - The 9 core tests and 13 helpers stay in storage.rs: the 10 core-only helpers and the originals of the 3 shared ones.
- **D5, the readers.**
  - support.rs gains `toron_storage_source()`: storage.rs's text followed by wendelon_storage.rs's. This is ADR 0749's moved-items pattern.
  - support.rs also gains `toron_storage_production_source()`. It cuts each file at its first `#[cfg(test)]` and then concatenates the two production parts. The result contains no `#[cfg(test)]`, so each existing split keeps all of it.
  - support.rs also gains `with_storage_adapter(entries)`. It returns the entries in order, and after each entry that names src/storage.rs it inserts the matching src/wendelon_storage.rs entry. A small trait, implemented for PathBuf and `&'static str`, keeps each loop variable's type.
  - Each of the 113 toron sites (the 114 minus the exemption) and the 2 wendelon sites (115 sites in 23 files) is changed by one rule, and the packet carries the site table:
    - **A production-only read site** (observability_telemetry.rs :766, :918, :976 and :1041) reads `toron_storage_production_source()`. Its split line is unchanged.
    - **Any other read site** reads `toron_storage_source()` instead. nominal_type_identity.rs's local storage_source() changes only its body, so its 8 callers are unchanged. Positives still see the moved text, and negatives widen to the adapter file.
    - **An array site** wraps the array: `for path in [` becomes `for path in with_storage_adapter([`, and `] {` becomes `]) {`. After rustfmt this adds no line to a vertical array. rune_frontend.rs:289's inline array may become vertical: at most 4 more lines, which leaves rune_frontend.rs at 2,491 or less.
    - **A cross-crate read site** (wendelon architecture_test.rs :7871 and :8195) reads a local helper in that file, `toron_storage_and_adapter_source()`. It uses the file's own read_workspace and concatenates the two files in the same order.
    - **A site whose assertion is only about core text** is still switched. The concatenation and the expanded list are supersets, so the switch is uniform and needs no per-site judgement.
  - The whole-tree scans need no change, and scan_attribution's exemption needs none either. Its single file stays the only exempt path, and the adapter does not call into_metered_parts.
- **D6, the crossing list.**
  - storage.rs's 55 rows leave, and so do the Wendelon wrapper test rows of pbc.rs and exec.rs. D2's 4 rows are added. Expected: 207 → 154 rows: 57 removed, 4 added.
  - The new file is not core, so its own imports are not rows.
- **D7, the record.** This ADR is the plan record (`plan: adr 0754 ...`). The implementation is one signed commit, `impl: adr 0754 ...`.

## Verification (S's build packet, its own vote)
**On slim, before sealing:**
- rustfmt --check; the commit subject checker.
- **A move check:**
  - the adapter file's items equal the base ranges byte for byte;
  - the moved tests equal their base text;
  - each of the three helper copies equals its original;
  - storage.rs equals the base minus the ranges, plus D2's re-export and D3's two PBC paths (with rustfmt's rewrap of :790), and minus the `use` lines that served only adapter code;
  - exec.rs's only change is :6055's path, and pbc.rs's only change is :645's path.
- **The crossing scan:**
  - the tip's scan equals the committed list (154);
  - the removed rows are exactly storage.rs's 55 plus the pbc.rs and exec.rs wrapper rows;
  - the added rows are exactly D2's 4.
- **The reader table:**
  - every one of the 115 sites, with its rule and its text before and after;
  - the line count, after rustfmt, of every changed file under tests/architecture except support.rs, each at most 2,500;
  - Change sets are taken from the plan commit to the implementation tip, so the plan record is not counted.
  - the change set under nilket/crates/toron/tests equals the union of:
    - the reader table's toron files;
    - core_split_path_identity.rs (D2's pin);
    - distributed_fixture.rs (D3's guard);
    - descriptor_invalidation.rs (D4's copy test);
    - support.rs (D5's three helpers; it has no reader sites);
    - core_boundary_crossings.tsv (D6).
  - The change set under nilket/crates/toron/src is exactly lib.rs, storage.rs, wendelon_storage.rs (new), pbc.rs, exec.rs and bin/toron_fixture_worker.rs.
  - Outside toron, the only change is nilket/crates/wendelon/tests/architecture_test.rs.
  - No other path in the repository changes.
- **A marker audit:**
  - every site that locates a block by marker (find, split, brace_blocks_after_marker, source_block, first_block), or cuts at a test section (`#[cfg(test)]`, `mod tests`), over storage's text;
  - for each, the marker's occurrence count and the block it selects, before (storage.rs at the base) and after (the helper's text at the tip);
  - each selected block must be identical text. Otherwise the site is listed and justified.
- **The needle audit (ADR 0753's r2 method):**
  - every test literal of three characters or more, from both revisions;
  - for each changed source file, and with storage.rs and wendelon_storage.rs judged as one text, its presence before and after;
  - each flip classified by its reader.
- **The Product CI dry run** (expected: nilket only).

**On bigfoot (the packet):** P's packet structure:
- seal, pins, signatures and the history checker;
- `cargo metadata --locked` with the stale-lock control; fmt;
- Clippy at main and at the tip, compared exactly;
- the S0 capture rerun into an empty root, equal to the committed fixtures. It includes toron-unit's table_error_mapping_tests, now under wendelon_storage;
- the default and feature-matrix cargo checks;
- the nilket lane with an empty allowlist. Its named required tests each pass once, among them:
  - the 8 moved adapter tests and the table_error_mapping_tests module's tests, at their new paths;
  - the 9 core tests;
  - adr238_reuses_production_pbc_evaluator;
  - the D4 helper-copy test;
  - storage_adapter_types_are_one_type_at_both_paths;
  - the two wendelon tests adr073_toron_storage_scan_consumer_claim_is_retargeted_by_adr060 and adr074_no_toron_production_change;
  - adr077_no_architecture_module_exceeds_line_ceiling;
  - core_boundary's two tests;
  - every test whose site D5 changes.

## Out of scope
- **The catalog split:** C (CtasCatalog extension trait).
- **The audit split:** A.
- **Moving D2's re-export:** S4.
- **The other crossings:**
  - Wendelon's own PBC wrappers stay unchanged. Only core stops calling them.
  - pbc.rs's fixture_file test rows and the rest of S3-III's list.
