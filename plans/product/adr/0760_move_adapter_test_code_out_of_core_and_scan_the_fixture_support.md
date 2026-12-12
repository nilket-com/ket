# ADR 0760: Move adapter test code out of core and scan the fixture support

This is step S3-III-T1 of ADR 0748 (R0, toron-core), planned on main 59ed4b97 (S3-III-K1, ADR 0759, pushed).

**Approval:** S3-III's scope r2 was approved 3/3 by Claude, Codex and Gemini: the order L, K, T, IO, F. T was then split 3/3 into T1 (this record: 11 rows) and T2 (runtime_evidence.rs's other 24 rows). The split vote's terms:
- **(a)** The fixture support is scanned under its logical module `fixture_file`, bound to its actual `cfg(test)` mount. A changed mount or a shadowing file is rejected. Its std-only claim gets its own check and control, because the core denylist alone would pass an arrow import.
- **(b)** `error::test_errors` moves to a separate adapter-only `cfg(test)` file, not daemon.rs. The ADR 043, 044 and 049 guards and the real client-error mapping fixture stay as they are.
- **(c)** The six binder tests are five coordinator tests and one IPC test. The private work stays in core: adapter tests inject the encoder and the coordinator through test-only helpers, with no production widening. The ADR 138 guard (optimizer.rs:991-998) follows the moved test and keeps its estimator checks. The six tests are accounted for by name, old to new, and the first coordinator test keeps both of its calls.

This plan needs its own 3/3, and T1's build packet gets its own vote.

## Context
**The eleven rows.** All are `test` rows of core_boundary_crossings.tsv (60 at main):

| Core file | Line | Path | Target |
|---|---|---|---|
| binder/runtime_evidence.rs | :2806 | `crate::fixture_file::{FixtureFile, Outcome}` | lib.rs (2 rows) |
| binder/tests.rs | :28774 | `crate::fixture_file::{FixtureFile, Outcome, hex}` | lib.rs (3 rows) |
| pbc.rs | :736 | `crate::fixture_file::{FixtureFile, Outcome, hex}` | lib.rs (3 rows) |
| binder/tests.rs | :6 | `crate::coordinator::QueryCoordinator` | coordinator.rs |
| binder/tests.rs | :7 | `crate::distributed::arrow_ipc::encode_record_batch` | distributed/arrow_ipc.rs |
| error.rs | :750 | `wendelon_client::ClientError` | extern:wendelon_client |

**fixture_file.** lib.rs:45-47 mounts it: `#[cfg(test)]`, `#[path = "../tests/support/fixture_file.rs"]`, `pub(crate) mod fixture_file;`. The file is outside `src`, so the guard's tree (a walk of `src`) does not hold it, and its paths resolve to lib.rs, which is not core. Its 367 lines import only std (`std::collections::BTreeMap`, `std::fmt::Write`, `std::path`), plus `use super::{FixtureFile, Outcome};` in its own tests.

**error::test_errors** (error.rs:745-758) builds `StorageError::PermissionDenied` around `ClientError::AuthorizationFailed`. Its one user is daemon.rs:3735 (`storage_error_sql_mapping_tests::representative_storage_errors`). Per its comment, it is built outside daemon.rs because the ADR 043 and 044 guards keep the variant name out of daemon.rs. Those guards, and ADR 049's, read named files only: cli.rs, daemon.rs, quic.rs, network/tls.rs, server/transport.rs and toron-client's protocol.rs. So a new adapter file is outside their scan, and daemon.rs still does not name the variant.

**The six binder tests** use the two adapter imports:
- `estimated_size_over_counts_encoded_payload` (:7716) compares the binder's private `estimate_materialized_byte_size` with `encode_record_batch`'s output length, over `representative_estimate_batches`;
- five go through `execute_star_order_query_with_coordinator` (:25934), which builds a `QueryCoordinator` over an `Executor`:
  - `measured_verdicts_accrue_for_sampled_queries` (:15237, two coordinator calls);
  - `measured_accrual_off_by_default_is_zero_overhead` (:15275);
  - `sampled_query_returns_user_data_not_analyze_table` (:15307);
  - `measured_accrual_samples_every_nth_query` (:15343);
  - `sampled_runtime_verdicts_record_per_level_for_recursive_snowflake` (:16249).

Between them they use 14 private helpers of binder/tests.rs: star and snowflake fixtures, verdict row readers, SQL texts, config and row normalizers, and `representative_estimate_batches`. binder.rs mounts its tests as `#[cfg(test)]\nmod tests;` at its last line, 6484, which is its cap.

## Decision
- **D1. The fixture support is a core file.**
  - core_boundary.rs's tree gets the file as `fixture_file.rs`, the file its module path names, after two checks:
    - lib.rs holds the exact three-line mount once, and `mod fixture_file` once;
    - no `src/fixture_file.rs` or `src/fixture_file/` exists to shadow it.

    Either failure fails every guard that builds the tree.
  - `"fixture_file.rs"` joins CORE_FILES (25 to 26). Its rows are `test`, because the guard's existing rule for files declared by a `#[cfg(test)] mod name;` covers the mount (that rule skips the `#[path]` attribute).
  - With the file in the tree, `crate::fixture_file::` paths resolve to a core file, so the 8 rows leave. The file's own `super::` paths resolve to itself.
  - A new test, `fixture_support_uses_only_std`, requires the support's `use` declarations to be rooted at std, core, super or self. Its control is an added `use arrow::array::ArrayRef;`, which is reported. It checks `use` roots only: an inline path to a third-party crate outside a `use` is not covered by it. The core denylist still reports inline paths to the crates ADR 0748 bars (the inline `wendelon::` control below).
  - New controls in `core_boundary_guard_catches_each_control`:
    - an added `use crate::coordinator::CoreBoundaryControl;` in the fixture support adds exactly one `test` row to coordinator.rs;
    - an inline `wendelon::` path adds exactly one `test` row to extern:wendelon;
    - a mount moved to another path is refused;
    - a shadowing `src/fixture_file.rs` is refused.
  - The packet scanner core_crossings.py gets the same mount binding, list entry and controls in its self-test.
- **D2. The client-error helper goes to the adapter.**
  - The module leaves error.rs whole, with its doc comment. error.rs then names no client type.
  - It is re-created as `src/wendelon_storage_error/test_errors.rs`, mounted by `#[cfg(test)]\npub(crate) mod test_errors;` in wendelon_storage_error.rs. Its `permission_denied` is unchanged, and it imports `crate::error::StorageError`.
  - daemon.rs:3733-3735 calls `crate::wendelon_storage_error::test_errors::permission_denied()`, and the comment names the new file. daemon.rs still does not name the variant.
- **D3. The six tests go to the adapter.**
  - binder.rs's mount becomes `#[cfg(test)]\npub(crate) mod tests;` (one line, so still 6484 lines). The 14 helpers become `pub(crate)` in that test-only module. No production item changes visibility.
  - The five coordinator tests and `execute_star_order_query_with_coordinator` move byte for byte to a new `src/coordinator/binder_tests.rs`, mounted by `#[cfg(test)]\nmod binder_tests;` after coordinator.rs's other test mount. The first test keeps both calls.
  - The IPC test splits at the encoder:
    - binder/tests.rs keeps the check as `pub(crate) fn assert_estimates_cover_encoded_payload(encoded_len: impl Fn(&RecordBatch) -> usize)`. That is the old body, with the encoder call replaced by `encoded_len(&batch)` and the message's argument by `{encoded}`. The private estimate stays private to the binder;
    - the adapter's `estimated_size_over_counts_encoded_payload` passes `encode_record_batch(batch).expect(..).len()`.
  - The two imports leave binder/tests.rs.
  - Test names: `binder::tests::X` becomes `coordinator::binder_tests::X`, for all six.
- **D4. The guards over the changed text.**
  - optimizer.rs's `adr138_estimate_over_counts_encoded_payload_unit` reads the adapter file. It requires:
    - the adapter test calls `assert_estimates_cover_encoded_payload(` with `encode_record_batch(batch)`;
    - the shared check calls `representative_estimate_batches(rows)` and `estimate_materialized_byte_size(`, and holds `estimate.get() >= u64::try_from(encoded)`;
    - the binder source names no `encode_record_batch`.

    Its estimator and per-row checks are unchanged.
  - binder_decomposition.rs's `adr176_test_module_is_extracted` requires the new spelling of the mount. Its other check, no inline `mod tests {`, is unchanged.
- **D5. The ratchet.** The 11 rows leave core_boundary_crossings.tsv: 60 rows go to 49, with no row added.

## Verification
T1's build packet runs the same gate as K1's (ADR 0759). These checks are specific to T1:
- **The change set:** the plan record, 10 changed files and 2 new ones.
  - Changed source files: binder.rs, binder/tests.rs, coordinator.rs, daemon.rs, error.rs, wendelon_storage_error.rs.
  - New source files: coordinator/binder_tests.rs, wendelon_storage_error/test_errors.rs.
  - Changed test files: core_boundary.rs, core_boundary_crossings.tsv, optimizer.rs, binder_decomposition.rs.
  - lib.rs and tests/support/fixture_file.rs are unchanged.
- **A static check, independent of the generator (check_t1.py).** It requires:
  - each of the five tests and the coordinator helper byte-identical in the adapter file, and gone from binder/tests.rs;
  - the adapter's tests exactly the six;
  - the shared estimate check exactly the old body under the four stated substitutions;
  - binder/tests.rs naming no coordinator, IPC module or encoder;
  - binder.rs changed in the one line and within its cap;
  - exactly 15 `pub(crate)` helpers added (the 14 and the shared check);
  - error.rs naming no client error;
  - the moved `permission_denied`, its mount and daemon.rs's path (with no variant name in daemon.rs);
  - lib.rs and the fixture support unchanged, the guard's bound mount equal to lib.rs's, and the fixture support's `use` roots only std and super (roots only, as D1 says);
  - D4's text.

  Rehearsed negative controls: one changed byte in the moved coordinator helper, and a `use crate::coordinator::QueryCoordinator;` restored in binder/tests.rs. Each fails.
- **Regeneration:** the generator on main's tree, then rustfmt, gives the final files byte for byte.
- **The reader audit** over the six changed source files: 281 READS rows. 7 tests see a literal count change:
  - adr176's old mount text (1 -> 0), retargeted by D4;
  - three resource_governance tests counting `\n` in coordinator.rs as a join separator;
  - adr049's `bind` (130 -> 131, from `binder_tests`), searched only inside `execute_query_with_admission`'s body;
  - adr0577's `wendelon` in daemon.rs (92 -> 94, from the new path), which it checks only in liveness.rs;
  - adr0094's `#[cfg(test)]`, used to split write.rs; coordinator.rs is checked only for `MAX_SECTION_BYTES`.

  All are incidental except adr176's.
- **The whole-tree audit (walker_audit.py).** The reader audit lists 147 tests that walk a source directory. For each, every literal of length 3 or more is counted over the 11 files that differ, at main and at the final commit. 34 distinct literals change, and all are incidental:
  - English words used as labels or local markers (`name`, `insert`, `state`, `wendelon` and `coordinator` as labels in tuples);
  - `lib.rs`, `\n\t}`, `),\n\t\t` and `\nuse `, which are used as split points or labels in files T1 does not change.

  No fixed inventory names a coordinator or wendelon_storage_error sibling file in a way the two new files would break. The inventories found (predicate_pushdown.rs:1171, rune_frontend.rs adr101) read named files for markers the new files do not contain.
- **The crossing scan:** 60 at main, equal to the committed list; 49 at the final commit, equal to the committed list; exactly the 11 rows removed. The new scanner at main finds 52: D1's mount alone resolves the 8 fixture rows into core.
- **The nilket lane** with an empty allowlist, and these required tests, each reported ok exactly once:
  - the six `coordinator::binder_tests::` tests;
  - core_boundary's `core_files_import_only_core`, `core_boundary_guard_catches_each_control`, `fixture_support_uses_only_std` and `error_classification_lives_in_core_error_module`;
  - `adr138_estimate_over_counts_encoded_payload_unit` and `adr176_test_module_is_extracted`;
  - `daemon::storage_error_sql_mapping_tests::storage_errors_map_to_sql_codes`;
  - `adr043_no_remote_sql_auth_policy`, `adr044_does_not_change_sql_wire_or_add_token_auth_models` and `adr049_no_sql_wire_tenant_claim_or_message_variant`;
  - and the old `binder::tests::` names of the six, reported zero times.
- **Clippy, the diagnostic check and the fixture captures**, as in K1.

## Out of scope
- runtime_evidence.rs's 24 other rows (T2).
- The IO rows (spill.rs, spill_placement.rs, streaming.rs) and the facade list (F1).
- Any change to the fixture support's text or to its mount.
- S4's test-support wiring and fixture paths. The handoff below records what S4 must do; T1 implements none of it.

## S4 handoff
T1 leaves the two adapter test files in the toron crate, where `cfg(test)` and `pub(crate)` reach them. S4's crate split breaks both, and moving core tests changes their fixture paths. S4 is bound to:
- **H1. A narrow dev-only test-support feature.** In S4, the adapter crate depends on toron-core, and toron-core's `cfg(test)` and `pub(crate)` items are invisible to it. S4 adds one toron-core feature, `adapter-test-support`, enabled only through the adapter crate's `[dev-dependencies]` entry, never by a normal dependency. It exports only the items the moved adapter tests call: `assert_estimates_cover_encoded_payload` and the 14 helpers D3 names. It does not expose binder/tests.rs as a whole: that module stays `cfg(test)`, and the feature re-exports the named items from a module made for it.
- **H2. The adapter-backed fixture family in binder/tests.rs.** It imports `crate::catalog::WendelonCatalog` (:4) and returns or builds one in eleven descriptor-sidecar helpers (:20800-21013 at 09ff1868; 13 mentions in all). The path resolves to catalog.rs, a core file, which re-exports the type from the adapter (`pub use crate::wendelon_catalog::{...}`, catalog.rs:20-23, listed as six prod rows, one of them `WendelonCatalog`). So the direct crossing count does not show these uses. They are recorded here for the S4 inventory, to be relocated or re-pointed before F1 closes the facade list. T1 does not move them.
- **H3. Fixture root and capture namespace.** `FixtureFile::new` takes `env!("CARGO_MANIFEST_DIR")` and `env!("CARGO_PKG_NAME")` from its caller (binder/tests.rs:28637-28638 at 09ff1868; pbc.rs:1166-1167; runtime_evidence.rs:2870-2871). It reads the committed file at `<manifest dir>/tests/fixtures/<relative>`, and a capture writes `<capture root>/<package>/<relative>`. A test moved into toron-core or the adapter crate would take both from its new crate. S4 passes an explicit Toron fixture root and package name for every moved case, so the committed files under crates/toron/tests/fixtures and the `toron` capture namespace stay as S0's inventory records them. No fixture is regenerated, renamed or moved.
