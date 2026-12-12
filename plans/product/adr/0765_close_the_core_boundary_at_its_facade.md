# ADR 0765: Close the core boundary at its facade

This is step S3-III-F1 of ADR 0748 (R0, toron-core), planned on F0b's final commit c2ec9d92, which is origin/main. It closes S3: the source guard passes with the final core file list.

**Approval:**
- The F probe split F into F0a (ADR 0763), F0b (ADR 0764) and F1 (this ADR), 3/3. F0a and F0b are pushed.
- F1's probe r1 (Codex 47616, Gemini 47618) agreed on its shape:
  - one exact statement row per facade statement;
  - an explicit adapter file list;
  - the crossings list removed;
  - F0b's pin retired into the facade-name rule;
  - no transitive mount-following.
- Both asked for more controls; Codex also asked for a ceiling independent of the editable list and for the amendment's scope. These are in the Decision.
- Plan r1 (c8a13538, impl 0393a2c6) got CHANGES from both reviewers (Codex 47636, Gemini 47644); both approved D6. r2 fixes these:
  - D2 missed a `#[path]` separated from its `mod` by a blank line, a comment or a multi-line attribute, as well as a multi-line, raw-string or `cfg_attr` path.
  - D2 treated fixture_file.rs as a target and skipped it as a source.
  - D1 accepted a facade statement under a multi-line `#[cfg(…)]`.
  - D1 and D2 missed `pub(in …)`.
  - D3 turned `distributed` into an item if error.rs's `distributed::{…}` statement were removed, which made D1's shrink unsafe.
  - Each fix has paired controls (D5).
- Plan r2 (f53f6b0c, impl 1dd86aae) got CHANGES from both reviewers (Codex and Gemini on packet 2a1e7b63); both approved D6 again, and both compiled r2's guard with stubs (7/7 tests passing). r3 fixes these:
  - A path attribute on an inline module itself redirects its child mounts. `#[path = "server"] mod join { mod spill; }` in exec.rs mounts the adapter server/spill.rs, but both guards resolved exec/join/spill.rs.
  - The inline-module tracker lost a module's name when an attribute stood on the same line (`#[allow(dead_code)] mod inner {`), so the check for a `#[path]` inside an inline module missed it (Gemini).

## Context

- **The crossings.** core_boundary.rs's guard lists every crossing (a core path that reaches a non-core file or a denylisted crate) in core_boundary_crossings.tsv. Since F0a the list has 24 rows, all `prod`. They come from 7 module-scope `pub use crate::…;` statements in 4 core files:
  - catalog.rs: `crate::ctas_catalog::{5}` and `crate::wendelon_catalog::{6}`;
  - storage.rs: `crate::wendelon_storage::{4}`;
  - binder.rs: `crate::wendelon_evidence_store::DurableEvidenceBinding`;
  - error.rs: `crate::query_error::distributed`, `crate::query_error::distributed::{4}` and `crate::query_error::{3}`.

  These are facades. They keep every public path (`toron::catalog::WendelonCatalog`, `toron::error::QueryError`, …) while the items live in adapter files.
- **The gaps F0 closed.**
  - F0a moved `distributed`'s mount out of error.rs, so no core file mounts a non-core module.
  - F0b stopped binder/tests.rs from naming WendelonCatalog, so no core file names a facade export except in its facade statement.
  - Both were read from source at c2ec9d92, with comments stripped. The only `error::distributed`/bare `distributed::<facade item>` text in core is error.rs's own facade lines. Every other core `distributed::` path is `crate::distributed::{budget, identity, task_telemetry, …}`, and those files are core.
- **Classification.** toron/src has 129 .rs files.
  - 80 are core by CORE_FILES/CORE_DIRS. (CORE_FILES also names fixture_file.rs, the virtual file lib.rs mounts from tests/support, which ADR 0760 binds.)
  - The other 49 are adapter only by omission. ADR 0748:197 says an unnamed file "is classified in S3 by the source guard. It is not assigned silently."
  - ADR 0751 D1 already moved distributed/identity.rs into core, superseding 0748:193's listing of identity among the cluster parts.
- **What remains.** The guard can list facade crossings forever. Nothing stops a new crossing from being added together with its row; nothing names the adapter files; and a facade's exports can be named from core.

## Decision

All rules are in core_boundary.rs (tests/architecture). They read the same tree as today: src plus the fixture_file mount. Comments are stripped and `#[cfg(test)]` scope is tracked as today.

- **D1. The facade list.** core_boundary_crossings.tsv is removed. core_boundary_facade.tsv lists the 7 facade statements, one row each: `<file>\t<statement>`.
  - The statement is `pub use <tree>;` with whitespace removed around `::`, `{`, `}` and `,`. A trailing `,` before `}` is dropped, so rustfmt's wrapping does not change a row. Visibility, aliases and grouping are kept.
  - A `use` statement starts a line, after an optional `pub` or `pub(…)` of any content on that line (`pub(crate)`, `pub(in crate::exec)`).
  - A **facade statement** is a `use` statement that:
    - is exactly `pub use`;
    - is at the file's root (brace depth 0, in no inline module);
    - is not test (not in a `#[cfg(test)]` scope or test file);
    - has no attached outer attribute. An outer attribute is a bracket-balanced `#[…]` that starts a line or follows another on its line, and it may span lines. It is attached when only whitespace separates it from the statement or from the next attached attribute; blank lines and stripped comments count as whitespace.
    - reaches at least one non-core file or denylisted crate.
  - **The rule:** every crossing occurrence must lie inside a facade statement's span. Coverage is by byte position, not by path, so the same path written again elsewhere is still a crossing. The facade statements found must equal the listed rows as a multiset.
  - **The ceiling:** a constant in core_boundary.rs, FACADE_CEILING, holds the 7 rows. Each listed row must be in it, at most as often as it appears there (once). Adding a facade therefore needs a change to the source, the list and the guard, which review sees.
  - Independently, the build packet checks that the ceiling and the list at the final commit are subsets of the 7 statements at c2ec9d92.
  - The list may only shrink (S4).
- **D2. Core mounts only core.** It reads every core file, fixture_file.rs included, with comments stripped.
  - **Declarations.** Each `mod` keyword, with literals blanked, must start a one-line declaration: same-line attributes, an optional `pub` or `pub(…)`, then `mod NAME;` (a mount) or `mod NAME {` (inline). Any other `mod` fails as unrecognised, for example one split across lines. No core file may use `include!`.
  - **Attributes.** A mount's attributes are its attached outer attributes, as in D1, so they may be separated from it by blank lines or comments and may span lines. An attached attribute that names `path` must be exactly `#[path = "…"]`, with a plain string and no escape; otherwise the mount fails as `<unparsed path attribute>`. That covers a raw string, `cfg_attr(…, path = …)` and two path attributes.
  - **Resolution.** Every mount must resolve to an existing core file other than the virtual fixture_file.rs.
    - Resolution follows Rust's file rules. `x.rs` or `x/mod.rs` is looked up under the declaring file's directory. The file's own stem is added unless it is a `mod.rs` or lib.rs, and inline module names are added after that.
    - A `#[path]` is relative to the file's directory. One on a mount inside an inline module fails as `<path in an inline module>` (none exists).
  - **Inline modules.** An attached attribute that names `path` on an inline module (`mod NAME {`), including `cfg_attr(…, path = …)`, fails as `mod NAME { with a path attribute`, because it redirects the module's child mounts. None of the 64 inline modules in core has one. The inline-module tracker that D2 and the crossing scan share reads a module's name as D2 reads declarations, so same-line attributes keep it. No core file's line contexts or crossings change.
    - `..` is normalised. A target outside src, or a missing or ambiguous one, fails.
  - **fixture_file.rs.** It mounts nothing, and no mount resolves to it.
  - Today the 55 core mounts all resolve to core files. That includes ir.rs's two `#[path]` mounts and exec/join.rs's `pub(in crate::exec) mod stage_attribution;`, which r1 did not read.
- **D3. Core names no facade export.** With comments stripped, string and char literals blanked, and the facade spans blanked:
  - none of the 23 item exports appears as an identifier in a core file;
  - the module export `distributed` appears neither as a path root (followed by `::`, not preceded by `::`) nor as `error::distributed`;
  - an export is a module when FACADE_CEILING's statements in its file export a path below it, so removing a statement (D1's shrink) never turns `distributed` into an item;
  - no `crate::`/`super::`/`self::` path resolves to a facade file with a facade export as its next segment.

  A path that reaches the export's own file is already a crossing under D1. For example, `use crate::error::{distributed as d};` resolves to error/distributed.rs.

  F0b's pin `binder_tests_name_no_adapter_catalog` retires. Its control (`use crate::catalog::WendelonCatalog;` prepended to binder/tests.rs) becomes one of D3's controls.
- **D4. Every source file has one class.** ADAPTER_FILES lists the 49 adapter files exactly. distributed/ and error/ are mixed, so no directories are used.
  - Every physical src .rs file must be in exactly one of core and ADAPTER_FILES.
  - Every ADAPTER_FILES entry must exist.
  - fixture_file.rs stays core and virtual.
- **D5. Tests.**
  - core_files_import_only_core checks D1.
  - New: core_files_mount_only_core (D2), core_files_name_no_facade_export (D3) and every_source_file_has_one_class (D4).
  - core_boundary_guard_catches_each_control keeps its crossing controls. Its stale-row control, which needed a listed crossing, now deletes a facade statement, which leaves its row stale. It adds these controls, each failing only its rule with the stated finding:
    - D1: an unlisted facade-shaped statement; a listed statement altered; a private and a `pub(crate)` use crossing; an inline path crossing; a listed statement moved into an inline module; a listed statement gated by `#[cfg(feature)]`; a new statement added to the source and the list together (over the ceiling); a listed statement duplicated in the source and the list (over the ceiling); a grouped alias of the facade module; `self::distributed::…` in error.rs.
    - D1, r2: a listed statement under a multi-line `#[cfg(…)]`; a grouped `pub(in crate::exec) use crate::{coordinator::…};`.
    - D2: a `#[path]` mount of a non-core file; one out of src; a `mod` with no file.
    - D2, r2:
      - on ir.rs's `execution` mount: a `#[path]` separated from it by a blank line; one separated by a comment line; a multi-line `#[path]`; a `#[path]` before a multi-line `#[cfg]`; a raw-string `#[path]`; a `cfg_attr` path;
      - a `pub(in …)` mount with a `#[path]`;
      - a `mod` split across lines;
      - a mount inside fixture_file.rs, and a core `#[path]` to it;
      - a `#[path]` mount inside an inline module;
      - r3: a `#[path]` on an inline module (Codex's `#[path = "server"] mod join { mod spill; }` in exec.rs) and a `cfg_attr` path on one; a `#[path]` mount inside an inline module opened after a same-line attribute;
      - `include!`.
    - D3: F0b's WendelonCatalog control; bare `distributed::…` in error.rs; `error::distributed::…` after `use crate::error;`; a facade item in a core body.
    - D4: an unclassified file; an ADAPTER_FILES entry with no file; a file in both classes.
    - Positives:
      - names in comments and literals name nothing;
      - a blank line between ir.rs's `#[path]` and its mount keeps the core target;
      - removing error.rs's `distributed::{…}` statement from the source and the list passes every rule.
    - The Rust controls and f1_guard.py's are the same 39 edits with the same expected rule.
- **D6. The amendment to ADR 0748.** The vote on this ADR approves it, as the votes on ADRs 0762 and 0764 did for theirs. ADR 0748's text is not edited.
  - **:242** ("files assigned to core may import only core modules, the shared crate and the allowed external crates") and **:326** (S3 accepts "when the source guard passes with the final core file list") gain a temporary exception: the 7 facade statements of D1, a closed list that may only shrink, with no other crossing. S4 deletes it, when the core files move to toron-core and the facades become toron's re-exports of toron-core and adapter paths.
  - **:197** is satisfied by D4.
  - **:193** stands as superseded by ADR 0751 D1 (identity.rs is core).

## S4 handoff
- Core moves to toron-core. The 7 facade statements stay in toron, the adapter crate, as re-exports, and core_boundary_facade.tsv is deleted.
- error/distributed.rs and query_error.rs stay adapter. ADAPTER_FILES becomes toron's file list.

## Verification
- **No build:** the packet's scanner core_crossings.py stays unchanged. A new packet tool, f1_guard.py, checks D1–D4 at the final commit, with self-test controls equal to D5's. A replay (replay_controls.py) runs the 17 controls added since r1, and the shrink positive, through r1's, r2's and r3's f1_guard.py:
  - r1 reports nothing for 12 of r2's 14 controls. It already failed the split `mod` and the inline-module `#[path]`, by other findings.
  - r1 and r2 report nothing for r3's 3 controls.
  - On the shrink, r1 fails D3 with 68 false names; r2 and r3 pass.

  The packet also checks:
  - the ceiling and the list against c2ec9d92's 7 statements;
  - the change set (core_boundary.rs, the two tsv files, this record);
  - the line ceiling (ADR 077);
  - the test-code audit, as in F0a and F0b.
- **Build:** the nilket lane, with required tests:
  - the four D1–D4 tests;
  - the control test;
  - fixture_support_uses_only_std;
  - error_classification_lives_in_core_error_module;
  - ADR 077's ceiling.

  Retired: binder_tests_name_no_adapter_catalog, reported zero times. The passed list is read with F0b's lane_passed.py v2.

## Out of scope
- Moving any item, adding a crate, or changing a public path.
- Adding rustls_pki_types and tokio_rustls to the external denylist. No core file reaches them today, and S4's crate split enforces dependencies.
- Codex's F0b note on MockCatalog's doc (distinct ids and unqualified names); it stays for S4's doc pass.
