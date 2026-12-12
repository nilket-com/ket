# ADR 0763: Move the query error and its classifiers out of core

This is step S3-III-F0a of ADR 0748 (R0, toron-core), planned on main b6f6c56d (S3-III-IO, ADR 0762, pushed).

**Approval:**
- The F probe was approved 3/3 in two rounds. Round 1 (Codex 47426, Gemini 47429): two edges the source guard cannot see block the S3 close, and F is split into F0 (code) then F1 (the guard). Round 2 (Codex 47441, Gemini 47444): F0a = this ADR (G1), F0b = ADR 0764 (G2), F1 = ADR 0765, and this ADR's mount.
- This plan needs its own 3/3, and its build packet gets its own vote.

## Context
**The edge the guard cannot see.** error.rs is core (CORE_FILES). At main:
- error.rs:1 declares `pub mod distributed;`, which mounts error/distributed.rs. That file is not core: `error/` is not in CORE_DIRS.
- error.rs:6-8 re-exports `distributed::{EstablishmentFailure, PartitionMissingReason, RuntimeError, TaskFailureKind}` through a bare relative path. The guard and its packet scanner follow only `crate::`, `super::` and `self::` roots, so neither the mount nor the re-export is a listed crossing.
- error/distributed.rs (194 lines, from ADR 003) imports `wendelon::schema::PhysicalDescriptorFingerprint`, `crate::wire::ProtocolVersion` and `crate::distributed::{task, namespace_lifecycle}`. In S4, a moved error.rs could not mount it.
- No other core file mounts a non-core module (F probe r1, every `mod` in the 80 core files). ir.rs's two `#[path]` mounts stay in ir/.

**What core does with those types.** Only error.rs names them, in four items (error.rs:372-450):
- `QueryError` (:372-404), whose `Runtime(#[from] RuntimeError)` variant names one of them;
- `worker_task_error_class` (:406, pub), which matches on `QueryError` and calls the seven classifiers of core errors (`execution`, `storage`, `binding`, `catalog`, `frontend`, `wire` and `spill`, all private);
- `runtime_error_class` (:426, private) and `task_failure_error_class` (:435, pub).

No other core file names `QueryError` or `worker_task_error_class`. 11 adapter files use `QueryError` and 3 use `worker_task_error_class`. audit.rs:16 re-exports `crate::error::{task_failure_error_class, worker_task_error_class}`.

**Guards that read this code.**
- core_boundary.rs's `error_classification_lives_in_core_error_module` (ADR 0757) requires each of the ten `fn *_error_class(` definitions exactly once in src/error.rs, none in audit.rs, and audit.rs's one `crate::error` import line.
- core_split_path_identity.rs's `error_classification_is_one_function_item_at_both_paths` requires the two public classifiers to be one function item at `toron::audit::` and `toron::error::`.
- Four architecture tests read src/error/distributed.rs by path (binder_decomposition.rs:417, descriptor_sync.rs:644, worker_lifecycle.rs:30 and observability_audit.rs:1566), so the file stays where it is.

## Decision
- **D1. A new adapter file, src/query_error.rs.** `QueryError`, `worker_task_error_class`, `runtime_error_class` and `task_failure_error_class` move there verbatim, as error.rs:372-450's block (its sha256 is pinned by the generator). The file imports the core error types and the seven classifiers from `crate::error`, and `RuntimeError` and `TaskFailureKind` from its child module. It is not core: it is in neither CORE_FILES nor CORE_DIRS.
- **D2. The mount.** lib.rs declares `mod query_error;`, private, in its sorted place (rustfmt orders it between `pub mod planner;` and `pub mod quic;`). query_error.rs declares `#[path = "error/distributed.rs"] pub mod distributed;` at file scope, so the file keeps its path and gains no items. A `#[path]` in a non-mod-rs file is relative to that file's directory, as in ir.rs. error.rs no longer declares a module.
  - The probe's inline-parent form (`mod error_adapter { #[path = "../error/distributed.rs"] ... }`) fails to open the file: the relative path goes through src/error_adapter/, which does not exist (Gemini, with rustc).
  - Because query_error is private, it adds no public path: `toron::query_error` is rejected with E0603 (Gemini, with rustc; pinned again by the build packet's compile control).
- **D3. error.rs's re-exports.** error.rs keeps every public name it had, each through a `crate::` path:
  ```rust
  pub use crate::query_error::distributed;
  pub use crate::query_error::distributed::{
  	EstablishmentFailure, PartitionMissingReason, RuntimeError, TaskFailureKind,
  };
  pub use crate::query_error::{QueryError, task_failure_error_class, worker_task_error_class};
  ```
  `toron::error::distributed::*`, `toron::error::{QueryError, RuntimeError, …}` and `toron::audit::*` resolve as before. audit.rs does not change.
- **D4. The seven core classifiers become `pub(crate)`.** worker_task_error_class, now in query_error.rs, calls them. Nothing else about them changes, and they stay off toron::error's public re-exports.
- **D5. ADR 0757's guard, amended.** `error_classification_lives_in_core_error_module` keeps its name, so the lane's test list does not change. It now requires:
  - each of the seven core classifiers defined once in error.rs, as `pub(crate) fn`;
  - each of the three query classifiers defined once in query_error.rs and not in error.rs;
  - none of the ten in audit.rs (or the seven in query_error.rs);
  - audit.rs's one import line, unchanged.

  This amends ADR 0757 D1 and D4, which placed all ten in error.rs.
- **D6. The crossings list.** error.rs's three new statements are 8 production crossings (target query_error.rs): `QueryError`, `distributed`, `distributed::{EstablishmentFailure, PartitionMissingReason, RuntimeError, TaskFailureKind}`, `task_failure_error_class` and `worker_task_error_class`. They are added to core_boundary_crossings.tsv in its C order (16 -> 24, none removed). They are re-export lines only, the form F1 (ADR 0765) takes into its facade list. Today's scanner already resolves them to query_error.rs, a real file.
- **D7. The public paths, pinned from outside the crate.** One test is added to core_split_path_identity.rs, `query_error_items_keep_their_toron_error_paths`. It requires:
  - the four distributed types to be one type at `toron::error::` and `toron::error::distributed::`;
  - `toron::error::worker_task_error_class` and `toron::error::task_failure_error_class` to have their signatures over `toron::error::QueryError` and `TaskFailureKind`, with one class each (`schema_instability` and `cancelled`).

  It compiles at main too. The header comment names ADR 0763.

The implementation changes 6 files (lib.rs, error.rs, query_error.rs (new), core_boundary.rs, core_boundary_crossings.tsv and core_split_path_identity.rs) plus this record. No production behaviour changes: the moved items are byte-identical, and the seven classifiers change only their visibility.

## S4 handoff
- In S4, error.rs moves to toron-core and query_error.rs stays in toron.
- toron's facade (F1's list) re-exports the moved items at `toron::error::…`.
- worker_task_error_class needs the seven classifiers across the crate boundary, and `pub(crate)` cannot cross it. S4 makes them `#[doc(hidden)] pub` in toron-core, reached by toron at `toron_core::error::…`. They stay off `toron::error`'s re-export list, so toron's public surface does not grow. S4's packet records this.

## Verification
F0a's build packet runs IO's gate. These checks are specific to F0a:
- **The change set:** this record and the 6 files above. No fixture changes, and no file outside toron changes.
- **A static check (check_f0a.py), independent of the generator.** It requires:
  - query_error.rs's moved block byte-identical to main's error.rs:372-450;
  - error.rs equal to main's with exactly D2's, D3's and D4's edits;
  - lib.rs with exactly one added line;
  - the guard text of D5, the 8 rows of D6 and the identity test of D7.

  Its controls must fail: a classifier left private, one of the 3 left in error.rs, a moved block with one changed token, and a missing re-export.
- **Regeneration:** the generator on main's tree, then rustfmt, gives the final files byte for byte.
- **The test-code audit, the reference search and a text-predicate scan,** workspace-wide. The audit is T2's tool with IO's classifier and F0a's notes. The search is F0a's own: QueryError, all ten classifiers' names (the three query classifiers and the seven core ones), the four distributed types, the module paths and every changed path. The scan covers the string predicates in each test that reads src/error.rs by name. Every hit is accounted for.
- **The crossing scan:** 16 at main, equal to the committed list; 24 at the final commit, equal to the committed list; exactly D6's 8 rows added.
- **A compile control:** on an archive of the final commit, a line naming `toron::query_error::QueryError` added to toron-tpch fails with E0603 only.
- **The nilket lane** with an empty allowlist. Each of these must be reported ok exactly once:
  - `error_classification_lives_in_core_error_module`;
  - the three other core_boundary tests: `core_files_import_only_core`, `core_boundary_guard_catches_each_control` and `fixture_support_uses_only_std`;
  - `error_classification_is_one_function_item_at_both_paths`;
  - `query_error_items_keep_their_toron_error_paths` (new);
  - `query_error::distributed::tests::task_failure_taxonomy_has_nine_variants`. Its libtest path changes with its module, from `error::distributed::tests::task_failure_taxonomy_has_nine_variants`, which must be reported zero times.

  The lane's ok lines equal IO run1's as a multiset, with exactly that rename and the one new test: 12641 passed, 0 failed, 87 ignored.
- **Clippy, the diagnostic check and the fixture captures,** as in IO.

## Out of scope
- G2: binder/tests.rs's use of `WendelonCatalog` through `crate::catalog`. That is F0b, ADR 0764.
- The guard changes that make both edges visible (child-module mounts, facade-path laundering), the facade list, the file classification and the ADR 0748 amendment. Those are F1, ADR 0765.
