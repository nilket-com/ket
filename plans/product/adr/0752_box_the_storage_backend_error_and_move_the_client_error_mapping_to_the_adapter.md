# ADR 0752: Box the storage backend error and move the client-error mapping to the adapter

This is step S3-II-E of ADR 0748 (R0, toron-core), planned on main 1e843626.

**Approval:** S3-II's scope (the order E, P, S, C, A; the CTAS extension trait; a two-pass diagnostic probe before E's plan) was approved 3/3 by Claude, Codex and Gemini. The two probe packets were each approved 3/3 before they ran. This plan was revised twice on review (r2: FragmentError's placement, the adapter tests, the matrix readout, the capture rerun; r3: the adr117 guard on FragmentError's removed text, and errata); it needs its own 3/3, and E's build packet gets its own vote.

## Context
ADR 0748's "error boundary" fixes the design:
- StorageError's backend payload `source` becomes `BackendError = Box<dyn std::error::Error + Send + Sync + 'static>`, still `#[source]`;
- the adapter owns `storage_error_from_client` (error.rs:126's body, unchanged apart from wrapping the source), a `ClientResultExt` with `.map_storage_err()`, and `client_error(&StorageError) -> Option<&ClientError>`;
- the S0 compile fixture (toron/tests/storage_error_api_test.rs) may change only in its construction, payload-inspection and `?` sections, and its recorded values must not change.

E does this in place; the files stay in the toron crate. S4 moves them.

**Measured by the probes** (disposable commits, never pushed; receipts in dc22-ordered-evidence):
- Probe 1 (da1d7a75) applies only error.rs's change. Its receipt is d9027bc4, from packet r2, seal 02eb1649.
- Probe 2 (e7fbf401) adds the 8 non-test library sites. Its receipt is 057a8a0d, from packet r2, seal 61a7518b.
- Both ran `cargo check --locked --workspace --all-targets --keep-going` on nilket. Probe 2 also used an 18-entry feature matrix: every workspace feature except fips, kafka and audit-kafka. The resolved graphs held no node with those three.
- In probe 2, both modes built toron's library and left no target without build evidence.
- --all-features cannot build on bigfoot: the aws-lc-fips-sys and rdkafka-sys build scripts fail, and fips and non-fips are exclusive. So the excluded profiles are not covered.

**The 65 sites**, in 7 files (default and matrix agree):

| File | Sites | Kind |
|---|---|---|
| src/storage.rs | 8 | non-test library: 605, 608, 609, 613 (`.map_err(StorageError::from)`); 645, 648 (`source @ ClientError::Admin(..)` into UnsupportedUnderParentDecisions and BackupHoldActive); 652, 671 (`other => StorageError::from(other)` in map_wendelon_{admin,client}_error_to_storage) |
| src/error.rs | 15 | tests: `StorageError::from(ClientError)` in `tests::wendelon_client_errors_preserve_origin`, `adr540_query_status_tests` and `client_error_conversion_tests`; constructions in `test_errors::permission_denied` and the others |
| src/server/mod.rs | 10 | test constructions (8502-8686) |
| src/daemon.rs | 9 | test constructions (3648-3832) |
| src/coordinator.rs | 1 | a test construction (8284) |
| tests/storage_error_api_test.rs | 21 | the compile fixture: 10 constructions, 10 payload inspections, 1 `?` |
| tests/drop_table_test.rs | 1 | a test construction (1107) |

Every test site outside the fixture is a construction (`source: ClientError::X`), a `StorageError::from(ClientError)`, or, in `wendelon_client_errors_preserve_origin` alone, a payload check (`source: ClientError::X`, four sites: two `matches!` and two `match` blocks).

**Guards that read the touched files:**
- **storage_wendelon_boundary/query_status.rs:46-56** reads src/error.rs. It needs `ClientError::QueryFailed { .. } =>` before `| source @ ClientError::Io(_) => Self::Unavailable { source }`, which is the mapping's arm order.
- **distributed_execution/descriptor_sync.rs:676-678 (adr054)** asserts that src/error.rs does not contain `ClientError::TableDescriptorEvolved { .. } => Self::DescriptorEvolved`. This is a negative over the whole file.
- **Other readers of src/error.rs** need only text that does not move:
  - descriptor_sync.rs:473 (ResourceExhausted) and :664 (DescriptorEvolved);
  - qualified_resolution.rs and nominal_type_identity.rs (error variant names);
  - storage_wendelon_boundary/wendelon_catalog.rs (CatalogError variants).
- **Whole-tree walks with exemptions:**
  - core_invariants.rs:61 and error.rs's own architecture_guard_scan_stream_collection_localized exempt src/error.rs from the scan-stream-collection markers. The code moving out of error.rs holds none of those markers (checked).
  - Wendelon's architecture_test walks of toron/src forbid only cancel-wire and trace-context names, which E does not write.
  - binder_decomposition.rs's adr176 list reads `git status` and is empty on a clean checkout.
- **Line caps:** none of E's files is capped (the caps are binder.rs and the exec roots). The two architecture modules E edits are 81 and 1,035 lines, under the 2,500 ceiling.
- **The crossing guard** (core_boundary.rs, equality against core_boundary_crossings.tsv, 509 rows at main):
  - error.rs's prod rows include `wendelon_client::ClientError`, `wendelon_client::WendelonAdminError::Transport` and `wendelon_client::table_reference_integrity_failure_from_io`, which are used only by the From impl.
  - storage.rs is a core file. Its adapter half (WendelonStorageAdmin, the map_wendelon_* functions and WendelonTableStorage) leaves it in S.

**FragmentError** (ADR 0751 D6 and the S3-II scope place it in E):
- It is defined at distributed/fragment.rs:95-149 (`#[derive(Debug, Clone, PartialEq, Eq, Error)]`, 19 variants, each with its `#[error]` text). Its payloads name only usize, u32, JoinKind (crate::ir, core) and StageId (distributed::identity, core).
- error.rs imports it (`use crate::distributed::fragment::FragmentError;`, error.rs:3) for `QueryError::Fragment(#[from] FragmentError)`. That import is the crossing row `error.rs prod distributed/fragment.rs crate::distributed::fragment::FragmentError`.
- **Users of its old path:**
  - toron: coordinator.rs:30 and daemon.rs:3018;
  - toron's tests: drop_table, ctas, insert, create_table, update, delete and sort_ordering;
  - toron-tpch: lib.rs:70 (classify_fragment_error).
- **Readers of fragment.rs's text.** Every string literal in a `.contains`, `.find` or `.matches` call in a file that names distributed/fragment.rs was scanned for needles inside lines 95-149.
  - Each such positive needle also occurs elsewhere in fragment.rs, because the variants are used there.
  - No negative needle over fragment.rs occurs in the block. The negatives over fragment.rs were also read for text that a FragmentError definition would carry. One check guards the enum: sql_planner_surface.rs:2248-2249 (adr117_multiple_global_sorts_split_recursively) asserts that fragment.rs has neither `multiple global sort barriers are not supported in V1` (a removed variant's `#[error]` text) nor `FragmentError::MultipleGlobalSortBarriers`. Once the enum lives in error.rs, that check must read error.rs too (D7). The other negatives (join_order, select_distinct, window_functions, recursive_cte, optimizer_accrual, row_identity) concern the fragmenter's logic, which stays.
  - No test reads `enum FragmentError` or the variant definitions.
  - quantile.rs:95's filename filter is about FragmentPlanConfig::new_for_test, which does not move.

**A pre-existing break outside E:** under `toron-tpch/polars-sql-reference`, src/main.rs:11936 fails with E0063 (PerfAttempt's fields from 4d2a39ae5, ADR 0584, are missing in the feature-gated polars_fail_attempt). The probes do not touch toron-tpch. E does not fix it, and it is recorded as a separate finding.

## Decisions
- **D1. error.rs.**
  - Add `pub type BackendError = Box<dyn std::error::Error + Send + Sync + 'static>;` before StorageError, documented as the backend source.
  - The 10 backend fields become `source: BackendError`, still `#[source]`.
  - Every variant name, field name, other field type and `#[error]` text is unchanged.
  - Remove `impl From<wendelon_client::ClientError> for StorageError` (error.rs:126-190).

  Probe 1 is exactly this.
- **D1b. FragmentError moves to error.rs.**
  - The enum moves byte-identically, with its derives, variants and `#[error]` texts, from fragment.rs:95-149 to error.rs, just before QueryError. error.rs imports JoinKind from crate::ir and StageId from crate::distributed::identity, both core.
  - error.rs:3's import is removed.
  - fragment.rs gains `pub use crate::error::FragmentError;`, so `crate::distributed::fragment::FragmentError` and `toron::distributed::fragment::FragmentError` resolve for every user above, unchanged. fragment.rs drops its `use thiserror::Error;` if the enum was its only user.
  - core_split_path_identity.rs gains `fragment_error_is_one_type_at_both_paths`: `toron::distributed::fragment::FragmentError` and `toron::error::FragmentError` are one type.
  - Variants, Display, `PartialEq`, `From<FragmentError> for QueryError` and toron-tpch's classify_fragment_error are unchanged.
- **D2. A new adapter file, src/wendelon_storage_error.rs,** declared `pub mod wendelon_storage_error;` in lib.rs after `mod wendelon_evidence_store;` and before `pub mod wire;`. It is adapter-assigned: not in core_boundary.rs's core list, and ADR 0748's file assignment gains it. It holds:
  - **`pub fn storage_error_from_client(source: ClientError) -> StorageError`:** the removed From's match, arm for arm in the same order and with the same guards. Each backend source is `Box::new(..)`. `Self::` becomes `StorageError::`. This is probe 2's function, moved here.
  - **`pub trait ClientResultExt<T> { fn map_storage_err(self) -> Result<T, StorageError>; }`,** implemented for `Result<T, ClientError>` as `self.map_err(storage_error_from_client)`.
  - **`pub fn client_error(error: &StorageError) -> Option<&ClientError>`:** `std::error::Error::source(error)?.downcast_ref::<ClientError>()`. It is None for a variant without a backend source.
- **D3. storage.rs's 8 library sites** (probe 2, with the function now imported):
  - `use crate::wendelon_storage_error::storage_error_from_client;`
  - 605/608/609/613 become `.map_err(storage_error_from_client)`;
  - 652 and 671 become `other => storage_error_from_client(other)`;
  - 645 and 648 become `source: Box::new(source)`.

  storage.rs uses the function directly rather than ClientResultExt, so it gains one crossing row and not two (D8).
- **D4. Tests that test the mapping move with it.** They move to `#[cfg(test)]` modules in wendelon_storage_error.rs with their module and test names unchanged, and `StorageError::from(x)` becomes `storage_error_from_client(x)`:
  - `client_error_conversion_tests` (error.rs:716-993). Its fixture is `behaviour/storage_error_from_client_error.txt`, named explicitly, so the moved test reads the same file, and the file does not change.
  - `adr540_query_status_tests` (error.rs:667-696);
  - from error.rs's `mod tests`: `wendelon_client_errors_preserve_origin` and its only helper, `descriptor_fingerprint` (error.rs:435-530), into a `mod tests` of the new file. Its four payload checks become downcasts of `source` to ClientError: two are `matches!` (error.rs:438, :448), and two are `match err` blocks binding `status` and `reject_code` (error.rs:458, :481). Each keeps its bindings and assertions, comparing `source.downcast_ref::<ClientError>()` against `Some(ClientError::X ..)`.

  New tests in the adapter's `mod tests`:
  - `client_error_downcasts_every_backend_source`: every one of the 10 backend variants is constructed explicitly, each with a ClientError source. That includes UnsupportedUnderParentDecisions and BackupHoldActive, which only storage.rs's admin mapping creates; the generic mapping sends those Admin inputs to Client. For each, `client_error` is Some, and its Debug equals the input's Debug.
  - `client_error_is_none_for_a_foreign_backend_source`: the widened API allows a non-client source. `StorageError::Client { source: Box::new(std::io::Error::other("x")) }` has a standard `source()` that downcasts to io::Error, and `client_error` is None.
  - `client_error_is_none_without_a_source`: it is None for each sourceless variant (Cancelled, Internal, DescriptorEvolved).
  - `map_storage_err_matches_storage_error_from_client`: Ok passes through, and Err maps to the same variant and Display.

  The moved-test accounting lists every moved test by its old and new path, and requires every other toron test name to be unchanged.
- **D5. Other test sites** become `source: Box::new(ClientError::X { .. })`, with no other change:
  - error.rs's test_errors::permission_denied, its sole remaining construction after D4;
  - server/mod.rs (10), daemon.rs (9), coordinator.rs (1), drop_table_test.rs (1).
- **D6. The compile fixture's declared API delta.** Only these sections of storage_error_api_test.rs change, as ADR 0748 allows:
  - **construction:** the 10 `source: ClientError::X` become `source: Box::new(ClientError::X)`;
  - **payload inspection:** the 10 arms bind `source` (now `&BackendError`) and match `source.downcast_ref::<ClientError>()` against `Some(ClientError::X ..)`, with the same guards and messages;
  - **`?`:** `convert` imports `toron::wendelon_storage_error::ClientResultExt` and uses `result.map_storage_err()?`. The comment above it names map_storage_err.

  The fixture file behaviour/storage_error_api.txt does not change. That covers every variant's display, class and chain, with `ClientError` at the next link and its nested cause reachable after it, plus the `question_mark.*` cases. The packet shows the fixture's diff as the API delta.
- **D7. Guards that follow the move:**
  - **query_status.rs** reads src/wendelon_storage_error.rs for the arm-order check. It finds `ClientError::QueryFailed { .. } =>` before `| source @ ClientError::Io(_) => StorageError::Unavailable {` (the rustfmt'd text). The assertion and its message are otherwise unchanged.
  - **sql_planner_surface.rs adr117** keeps its two negatives on fragment.rs and adds them on src/error.rs. It adds `!error.contains("multiple global sort barriers are not supported in V1")` and `!error.contains("MultipleGlobalSortBarriers")`; the definition names the variant without the `FragmentError::` path. The file is 2,395 lines, under the 2,500 ceiling.
  - **descriptor_sync.rs adr054** keeps its negative on src/error.rs. It adds the same negative on src/wendelon_storage_error.rs, with `StorageError::DescriptorEvolved` in place of `Self::DescriptorEvolved`, so the moved mapping is still covered.
- **D8. The crossing list is updated by the scanner, never by hand.**
  - Expected changes:
    - error.rs's three prod rows above leave, with its FragmentError row (D1b);
    - error.rs's test rows used only by the moved tests leave;
    - storage.rs gains one prod row: `storage.rs	prod	wendelon_storage_error.rs	crate::wendelon_storage_error::storage_error_from_client`.
  - The one added row is declared here. It points from storage.rs's adapter half to the adapter file, and leaves with that half in S. No other row may be added.
  - The packet runs core_crossings.py at main and at E, and the TSV must equal E's scan. The added rows must be exactly the declared one.

## Verification (E's build packet, its own vote)
- **On slim:**
  - rustfmt --check;
  - the commit subject checker;
  - the crossing scan (D8);
  - the moved-test accounting (D4);
  - a check that only the D6 sections of storage_error_api_test.rs change;
  - a check that behaviour/storage_error_api.txt and behaviour/storage_error_from_client_error.txt are byte-identical to main;
  - the Product CI dry run, which must select the nilket lane only (no Cargo.lock or manifest change).
- **On bigfoot,** with S3-I r2's lanes:
  - the full nilket suite (the toron suite included), with the required tests listed by name:
    - the two fixture tests;
    - the moved tests;
    - D4's four new adapter tests;
    - D1b's fragment_error_is_one_type_at_both_paths;
    - core_boundary's two tests;
    - query_status, adr054 and adr117_multiple_global_sorts_split_recursively;
  - clippy compare-exact against main;
  - the S0 capture rerun:
    - S3-I's capture function runs into an empty NILKET_FIXTURE_CAPTURE_DIR, and the result is diffed against the committed fixtures;
    - its toron-unit filter names client_error_conversion_tests, which still matches at the moved path;
    - the storage-error-api command runs the adapted fixture test;
  - `cargo check --locked --workspace --all-targets --keep-going --message-format json`, with probe 2's extractor and resolved-graph check:
    - under default features it must succeed (exit 0, no error rows);
    - under the 18-entry matrix the one allowed result is:
      - exit 101, with exactly one error row: toron-tpch, bin:toron-tpch, E0063 at src/main.rs:11936 in polars_fail_attempt, naming the three fields join_input_replay_ledger, join_input_total_concats and targeted_local_join_admissions;
      - toron's normal library and test:storage_error_api_test produce artifacts;
      - no eligible target lacks build evidence;
      - nothing forbidden resolves or builds.
- **No behaviour change:** every variant's Display, audit class and chain is pinned by the two fixtures, and the mapping arms are compared arm for arm against error.rs:126-190 at main.

## Out of scope
- **P, S, C and A:**
  - repointing error.rs's remaining prod rows: PbcRejectCode, ReadStatus, HeldDropProgress and TableReferenceIntegrityFailure, with HeldDropProgress's variants. These types already live in nilket-primitives (moved in S1); error.rs names them through the wendelon::schema and wendelon_client re-exports. toron already depends on nilket-primitives directly (toron/Cargo.toml:53). Repointing these imports is left to P, the pure-types step, to keep E to the error boundary. Until then, the rows stay;
  - the storage, catalog and audit splits.
- **Excluded feature profiles:** fips, kafka and audit-kafka.
- **The pre-existing toron-tpch polars-sql-reference break.**
