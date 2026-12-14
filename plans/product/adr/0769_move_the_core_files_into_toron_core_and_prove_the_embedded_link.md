# ADR 0769: Move the core files into toron-core and prove the embedded link

This is steps S4-B and S4-C of ADR 0748 (R0, toron-core), planned on 7a0300df, which is origin/main (Toron ADR 0630 pushed). S4-B moves the 85 core files into crates/toron-core, and toron re-exports every public path it had. S4-C adds the embedding host check and the dependency guard. The two are one gate: B is never pushed alone. ADR 0748's Amendment 1 records where the build departs from 0748's S4 text.

**Approval:**
- The S4 scope r2 is 3/3 (D -> A -> B -> C, one combined B+C gate, B never pushed alone). S4-A is pushed: ADRs 0766, 0767 and 0768 (main 243f7f59).
- The design r1 (5df3a9eb) got CHANGES from both. The design r2 (9b88f7a0) is 3/3: Codex 01a27290-d7e6, Gemini 01a27290-f094. It fixed the explicit shims, the hidden-inclusive surface, the guard's place and strictness, the commits and the lane selection (Q7: every lane the full range selects).
- Gemini confirmed the number (01a27291-92f0): nilket-e2e stays held and renumbers to max+1 at its rebase.

## Context

- **Why.** After S4-A every core file imports only core, the adapter reaches core only through items S4-A named, and every architecture guard reads source through an owner resolver (ADR 0768). The move is now mechanical, and the compiler takes over the boundary the source guard held.
- **What the probes found** (unsealed, bigfoot, rustc 1.98.1, on 7a0300df):
  - gen_probe4's glob shims leak: toron's public surface gained 45 entries (46 with hidden items), all in the 7 modules that hold the 28 D3 items. Explicit shims fix it.
  - With explicit shims, toron's 19 uses of D3 items stop compiling through toron's paths. They name toron-core's path instead.
  - toron's warnings: the same 14 keys as main's (level, file with toron-core/src mapped to toron/src, message).
  - toron-core's public API takes arrow and nilket-primitives types, so an embedding host names both crates.
  - The host's resolved tree, in all three modes, is toron-core's default tree plus the host itself.
  - core's tracing targets are "toron::telemetry" and "toron::distributed::cancellation" string literals, so `toron` cannot be an inline root for the source guard.

## Decision

- **B1. The move.** The 85 files of core-files-3.txt (support.rs's CORE_FILES plus CORE_DIRS, both ways) move from crates/toron/src to crates/toron-core/src at the same relative paths. toron-core's lib.rs and distributed/mod.rs are new. Six logical paths exist in both crates (ADR 0768): lib.rs, distributed/mod.rs, binder.rs, catalog.rs, error.rs, storage.rs.
- **B2. The only body changes in moved files,** generated (gen_b.py, every rewrite asserted to its count):
  - D3's 28 `pub(crate) ` -> `pub ` tokens, each pinned by file, line at 7a0300df and exact text;
  - the 7 facade statements leave binder.rs, catalog.rs, error.rs and storage.rs, with error.rs's 2 comment lines;
  - the 4 `#[cfg_attr(not(test), allow(dead_code))]` lines (binder.rs 3, runtime_evidence.rs 1);
  - rustfmt: storage.rs loses the blank line the lifted statement left. The other 84 files equal main's with these classes applied.
- **B3. toron-core's lib.rs** declares:
  - pub: binder, catalog, distributed (its 5 children pub), error, exec, ir, pbc, phase_ledger, planner, rune_engine, scan_metering, sql_planner, storage;
  - `#[doc(hidden)] pub`, the adapter's wiring with no stability promise: adapter_access, canonical_expression (with its comment and allow), scan_trace, timestamp;
  - `#[cfg(any(test, feature = "adapter-test-support"))] pub`: adapter_test_support;
  - private: aggregate_kernel, cast_support, date32, similar_to, temporal_format;
  - fixture_file under cfg(test), mounted from toron's tests/support by #[path].
- **B4. toron's re-exports.**
  - By name in the 7 modules that hold D3 items, each listing the public children it had at 7a0300df (hidden included, facade names out):
    - shim files: binder (16, with the hidden bind_with_explain_summary), catalog (25), error (11). Each keeps its facade statements, and storage keeps its facade and re-exports core's storage whole;
    - inline in lib.rs: `pub mod exec` (19, node_attribution whole), `pub mod scan_metering` (6), `pub mod sql_planner` (1);
    - inline in distributed/mod.rs: `pub mod downstream_cancellation` (8).
    - So the duplicate-name set stays 0768's six.
  - Whole, with their main visibility: ir, pbc, phase_ledger, planner, rune_engine and distributed's other 4 children pub; adapter_access and canonical_expression `pub(crate)`; scan_trace and timestamp private; adapter_test_support under cfg(test).
  - toron's 19 uses of D3 items name toron-core's path, each an asserted edit: wendelon_catalog.rs (5 names), query_error.rs (7), ctas_catalog.rs (2), coordinator.rs (7 in 2 imports), coordinator/write.rs, coordinator/delete.rs, server/mod.rs (2), distributed/scheduler.rs, distributed/fragment.rs (2), distributed/cancellation.rs, cli.rs, and lib.rs's 5 calls of descriptor_optimizer_facts_from_storage.
- **B5. Manifests.**
  - toron-core: toron's package fields, its 24 dependency lines verbatim in toron's order, features `default = ["non-fips"]`, non-fips, fips and adapter-test-support, and toron's `[lints.clippy]`.
  - toron: toron-core with default features off, a dev-dependency that enables adapter-test-support, and its own adapter-test-support feature removed.
  - Cargo.lock gains toron-core's entry, and toron's entry gains toron-core. toron-tpch's include_str! of streaming.rs follows the file.
- **B6. Tests and scripts that follow a moved file.** Each is listed here, and none is weakened:
  - the resolver's B switch (ADR 0768 D1's four marked bodies) and Wendelon architecture_test's two roots;
  - drop_table_test reads toron-core's catalog.rs, and classify_fold_perf.py and .rn accept both crates' aggregate path (historical captures name crates/toron);
  - the visibility pins read `pub fn` for D3 items (exec_decomposition adr350; join_order adr180, adr183, adr184, adr185; optimizer_accrual adr188; core_boundary's 7 error classifiers), and each asserts `!toron_reexports(module, name)`. The new support.rs helper reads toron's `pub use toron_core::` statements and counts a name, a glob of the module, or the module re-exported whole. Three positive controls cover those: Executor, ir whole, storage's glob;
  - nilket/.config/serial-allowlist.txt's 2 entries name the toron-core path of join_table_size_scaling.rs;
  - binder_decomposition adr176 runs git status in toron's and toron-core's directories. Its allowlist gains the toron-core form of each of its 51 core paths, and its binder exemption gains toron-core's binder.rs and binder/;
  - core_boundary's post-move form (below), and its facade list names each row's file by owner (`toron:binder.rs`).
- **B7. core_boundary after the move.** Its four rules (ADR 0765) keep running, by owner (ADR 0768 design r2 section 2):
  - Sources are two maps, toron-core's and toron's, never merged by name. Each owner's lib.rs must exist, and each mounts the fixture support exactly as bound for it (toron-core's from ../../toron/tests/support).
  - D1 scans toron-core's files and toron's four shims. A core file's `crate::`, `super::` and `self::` paths resolve in toron-core's tree, so its crossings are the denylisted crates, and `toron` joins them in `use` trees. A shim's path into any toron file is a crossing, so its facade statements are the listed ones.
  - D2 and D3 scan toron-core's files, mounts resolve in toron-core's tree, and toron-core's fixture mount is left to its exact-binding check. A core path to a shim's facade name through the core file of the same name is a D3 finding.
  - D4 by owner: every toron-core file is core (CORE_FILES, CORE_DIRS, or toron-core's lib.rs and distributed/mod.rs). Every toron file is listed (ADAPTER_FILES gains the four shims). A core name in toron, or a toron name in toron-core, other than the six, is a finding, and so is a file missing from its own crate though the other crate holds it.
  - Controls, rewritten for the new form:
    - crate-path controls become `toron::` imports, and two `crate::`/`super::` paths that now resolve in toron-core are pinned to add nothing;
    - inline controls use `wendelon::` paths, and a "toron::" literal is pinned to add nothing;
    - one token per copy of a shared name (toron-core's lib.rs and catalog.rs, toron's catalog shim);
    - each owner's fixture mount, and the other owner's form refused;
    - the three new class findings;
    - query_error and coordinator mount targets now read `<unresolved>` (not in toron-core).
  - The file is 2492 lines (ceiling 2500).
- **C1. toron-core-host-check** (publish = false, a member through crates/*). It depends on toron-core (default features), arrow and nilket-primitives (for RecordBatch and TableSchemaDescriptor), and tokio with only `rt`.
  - A synchronous main builds a current-thread runtime. It writes t(k, v) into InMemoryTableStorage, registers t's descriptor in a MockCatalog, then runs SqlPlanner, bind and Executor::execute_bound on `SELECT k, SUM(v) FROM t GROUP BY k`.
  - It checks the rows [(1, 11), (2, 20), (3, 3)] and exits non-zero on any difference. A #[test] runs the same function, so the lane runs it.
- **C2. nilket/scripts/core-dependency-guard.sh,** run by ci/nilket-check.sh after the workspace check. A guard-only change selects the nilket lane.
  - It runs `cargo tree --locked --offline -e normal --target x86_64-unknown-linux-gnu --prefix none` for toron-core, nilket-primitives and toron-core-host-check, under the default features, --no-default-features and --all-features.
  - Each tree is bounded at 1 MiB, kept, and must start at its package.
  - Denied below the root:
    - for toron-core and the host: toron, every toron-* but toron-core and toron-query-id, wendelon, wendelon-client, toron-client, quinn, rustls, rcgen, tls-pki, observability;
    - for nilket-primitives (ADR 0749): every toron package, wendelon, wendelon-client, quinn, rustls, rcgen, tls-pki, observability, key-guard, aws-lc-rs.
  - No serial setting.
- **C3. FIPS:** `cargo check -p toron-core --no-default-features --features fips` passes with bigfoot's Go. `--all-features` is a pinned refusal: aws-lc-rs build.rs:8, "`fips` and `non-fips` are mutually exclusive crate features", as for wendelon on main.
- **C4.** The packet runs `cargo test -p nilket-primitives -p toron-core` and `cargo run -p toron-core-host-check` explicitly.

## Verification (one sealed packet on the tip; B is never pushed alone)

- **Commits:**
  - `plan: adr 0748 product s4 as built for the move and the host check` (Amendment 1);
  - `plan: adr 0769 move the core files into toron-core and prove the embedded link`;
  - `impl: adr 0769 move the core files into toron-core`;
  - `impl: adr 0769 add the embedded host check and the dependency guard`.
  - The checker passes on each.
- **Generation:** gen_b.py, then gen_c.py, then rustfmt on the changed .rs files gives the two impl trees byte for byte.
- **The rename-aware body check** (body_check.py): 84 moved files equal main's with B2's classes applied, and storage.rs differs by the one blank line.
- **Surface:** surface.py on hidden-inclusive rustdoc JSON (RUSTC_BOOTSTRAP=1, the pinned toolchain) gives toron's surface at the tip with toron-core's. Against main's 8145 entries: 0 removed, 0 added.
  - Controls: a planted extra re-export (1 added), and bind_with_explain_summary dropped from the binder shim (1 removed). The drop also fails the workspace check at toron-tpch lib.rs:61.
  - The doc(hidden) census: binder/explain.rs:2976 and daemon.rs:141 are present in both surfaces.
- **Builds:** warnings equal main's; Clippy compare-exact with -p toron-core -p toron-core-host-check added; fmt.
- **Tests:**
  - toron architecture_test fully green (0768's nine pinned scratch failures fixed, nothing else changed), and Wendelon's architecture_test;
  - C2 with a planted denied dependency control, C3, C4;
  - the fixture captures and the diagnostic check;
  - the selections for both ranges (main..tip: ket, nilket, cross; plan..tip: nilket), and every lane of the full range.
- **The nilket lane's passed list** equals 0630 run1's (12648) plus fixture_file's 3 declaration controls, which now also run in toron-core, and the host check's test. libtest names do not carry the crate, so moved tests keep their names. The packet pins the list.

## Out of scope

- S5 (qualification and the SF8 pair), the R1 embedded session.
- Any public path change, or a toron re-export of the 28 D3 items.
