# ADR 0768: Read Toron's source through an owner resolver

This is step S4-A-III of ADR 0748 (R0, toron-core), planned on b7b0e282, which is origin/main (ADR 0767 pushed). It removes the last way toron's tests depend on where a core file lives. Every architecture guard that reads Toron's source by path reads it through one logical resolver instead of `CARGO_MANIFEST_DIR`. The three core fixtures name Toron's root explicitly, and error.rs's four self-scanning tests move into the architecture suite. At A the resolver has one root and every read lands on the same file as before. S4-B switches four marked function bodies to two roots, and no guard changes again. No production code changes.

**Approval:**
- The S4 scope r2 is 3/3 (D -> A -> B -> C, one combined B+C gate, B never pushed alone). The S4-A split r3 (df45fe7c, 3/3) gave 0768 H3: core tests that read files by path, and core tests' fixture roots.
- The sizing probe r1 (028894eb) was 3/3 for ONE ADR covering A3 (fixture roots), A4 (error.rs's self-scans) and A5 (the resolver).
- The design r2 (ca72d3dc) is 3/3: Codex 01a270ce-97aa, Gemini 01a270ce-d0a7. It fixed the API, identity as (owner, logical path), the core list's move, the per-site strip verdicts, fail-closed roots, the scratch-B bounds and classify_fold_perf. Codex added two packet requirements, taken in Verification: select toron-tpch's `tests::adr587_line_classes_match_the_measured_tree` (bin toron-tpch) and toron's `drop_table_test::wendelon_create_row_identity_policy_is_request_driven_after_adr062` explicitly, and pin scratch-only failures per test, with no carryover to A or the real B.

## Context

- **Why.** At B the core files move to crates/toron-core/src. About 1,600 guard sites read `CARGO_MANIFEST_DIR/src/...` (census below). If B rewrote them, B would mix a tree move with a guard rewrite, and a guard that silently stopped reading anything would pass. Doing it at A, with one root, makes every rewrite checkable against an unchanged tree: the same files, the same tests passing.
- **Census** (census.py r2, sealed in the design r2 packet). At b7b0e282, 1,623 sites in 71 files join Toron's manifest directory:
  - read 1,206 (`RECV.join("src/F")`);
  - root 65 (`"src"`) and dir 57 (`"src/D"`), of which 36 name src/distributed, which holds core and Toron files;
  - absent 12 (`!RECV.join(..).exists()`);
  - var 56 (a variable joined to the manifest: the module `source` helpers and their kin);
  - strip 11 (`strip_prefix` of the manifest);
  - other 216, all outside src/ (tests, plans, Cargo.toml, `..`). They keep `manifest_dir()`: those files stay in toron at B.
- **Names in both crates at B.** gen_probe4's B shape (sealed in 0767's packet) writes toron-core/src/{lib.rs, distributed/mod.rs, binder.rs, catalog.rs, error.rs, storage.rs}. The last four stay in toron as facade shims. So six logical paths exist in both roots, and a file's identity is (owner, logical path), never the path alone.

## Decision

- **D1. The resolver, in tests/architecture/support.rs.**
  - `CORE_DIRS` and `CORE_FILES` move there from core_boundary.rs, unchanged and `pub(crate)`. core_boundary.rs reads them from there. One list classifies the boundary and gives each path its owner.
  - `enum Owner { Core, Toron }`.
  - `toron_src_roots()`: the physical roots in walk order, each asserted to exist. At A: crates/toron/src.
  - `toron_default_owner(rel)`: Core for a path in CORE_FILES or under CORE_DIRS, Toron otherwise. It panics on a directory that holds files of both owners (src/distributed).
  - `toron_src(rel)`: the default owner's file. `toron_src_owned(owner, rel)`: that owner's file, asserted to exist, so a missing expected owner fails even when the other root has the name.
  - `toron_src_trees(rel)`: every root's copy of a file or directory (`"src"` is the whole tree), in root order, never merged by name; at least one must exist.
  - `toron_src_paths(&[..])`: an ordered list. A directory expands to every root's copy, a file is its default owner's, and an entry outside src/ stays relative to toron.
  - `toron_src_absent(rel)`: no root holds it.
  - `toron_owner(path) -> (Owner, PathBuf)`: identity, panicking outside the roots. `toron_is(path, rel)` and `toron_is_under(path, dir)` compare identity for exemptions. `toron_display(path)`: a message path; never panics.
  - `toron_source_lines(rel)` and `toron_source_files(rel)`: source_lines and source_files over every root's copy.
  - `toron_crate_path(rel)`: for the module helpers that read any crate path. A `src/` path goes through toron_src; anything else stays relative to toron.
  - Every function that reads the filesystem calls toron_src_roots first, so a missing root fails each of them, including toron_src_absent. The exceptions touch no source path: toron_display (messages, never panics), the pure toron_default_owner, and toron_crate_path for a path outside src/.
  - Every function that takes a logical path rejects `src/fixture_file.rs`: CORE_FILES' fixture_file.rs is lib.rs's `#[path]` mount of tests/support/fixture_file.rs, not a source file.
  - **The B switch** is four bodies, each marked in its doc comment: `owner_dir` (Core becomes crates/toron-core), `toron_src_roots` (two roots, Core first), `toron_owner` (strip either root) and `toron_display` (strip either crate).
- **D2. Rewrites by rule**, generated (gen_impl.py, asserted counts) from the census:
  - **R1 read:** `RECV.join("src/F")` becomes `toron_src("src/F")`: 1,089 sites. The three chained `.join("src").join("binder.rs")` (optimizer.rs:143, :225; optimizer_accrual.rs:388) become `toron_src("src/binder.rs")`.
  - **R2 helper bodies:** 50 sites where a variable is joined to the manifest become `toron_crate_path(var)`: the 26 module `source(relative)` helpers, scan_attribution's `toron_source`, support.rs's toron_storage_file and its two closures, and the other variable reads. Their callers pass `src/...` and `tests/...` paths alike, and only the first move.
  - **R3 walks:** `source_lines(&RECV.join("src[/D]"))` and source_files likewise become `toron_source_lines(..)` and `toron_source_files(..)`: 64 sites.
  - **R4 lists:** 31 arrays whose elements are all manifest joins and that hold src/distributed or src become `toron_src_paths(&[..])`, keeping their order and their non-src entries (../wendelon/src, ../toron-client/src/protocol.rs).
  - **R5 absent:** the 12 `!RECV.join("src/X").exists()` (src/optimizer.rs ×6, src/optimizer ×6) become `toron_src_absent("src/X")`.
  - `let manifest = manifest_dir();` bindings that the rewrites leave unused are removed (44), and the four modules that import support by name import exactly what they use. The build adds no warning.
- **D3. Named sites** (each an asserted edit):
  - **R6, the 11 strips, by site:**
    - binder_decomposition.rs:54 and evidence_store_seam.rs:130 list logical names, so they take `toron_owner(&path).1`;
    - core_invariants.rs:60, scheduler_dispatch.rs:52, sql_ingress.rs:75 and sql_planner_surface.rs:1825 are exemptions, so they become `toron_is` / `toron_is_under`;
    - rune_frontend.rs:901 is a message, so it becomes `toron_display`;
    - error.rs:520, :550 and :596 move with D5 (two messages, one exemption);
    - support.rs:570 format_offenders is generic (Wendelon passes its own root, converted_predicate_pushdown.rs:171). It still strips the passed root and falls back to toron_display, so it never panics;
    - core_invariants.rs:375 strips a tests/architecture path: unchanged.
  - **Derived paths:** support.rs's binder_source_files and exec_source_files take toron_src("src/binder"), ("src/binder.rs"), ("src/exec") and ("src/exec.rs"). Their `if module_root.exists()` becomes an assertion: a missing tree fails instead of silently skipping its children. This is a deliberate strengthening.
  - **R7:** StorageSourceEntry and CatalogSourceEntry for PathBuf (support.rs) find the adapter siblings by identity: `*self == toron_src("src/storage.rs")` adds toron_src("src/wendelon_storage.rs"), and src/catalog.rs adds src/wendelon_catalog.rs and src/ctas_catalog.rs, instead of `ends_with` and `with_file_name`. At B the core file and its Toron adapters are in different roots.
  - **Lists that walk directory names:** worker_lifecycle.rs's `["src/server", "src/distributed"]` loop takes toron_source_lines; nominal_type_identity.rs's `["src", "../wendelon/src"]` loop takes toron_src_paths; scan_attribution.rs's walk and predicate_pushdown.rs:381's mixed list walk toron_src_trees("src").
  - **The ten readers of a name both crates hold that is not a core file** name their owner with toron_src_owned:
    - aggregate_catalog.rs (`mod aggregate_kernel;`) and exec_decomposition.rs (`pub mod exec;`) check a core module's declaration: Core's lib.rs;
    - heavy_hitter, join_cardinality, optimizer, outer_join_completion, range_skew and rune_frontend check test names in Toron's lib.rs test module, and ring_placement checks `pub mod config;`: Toron's lib.rs;
    - row_identity.rs checks `pub mod context;` in distributed/mod.rs: Toron's.

    The shims' names (storage 37, catalog 14, error 10, binder 5 reads) are core files, so they default to Core and read the moved content.
  - **Walk order.** A walk returns roots in order, each root sorted; there is no global sort by name after B. order_flags.py lists the 101 multi-root walks and flags 20 with an order-sensitive use nearby. On review, one compares order: evidence_store_seam's counter-caller list, which now sorts by logical path. The other 19 count, number the lines of one file, or index into one file's text.
- **D4. A3: the three core fixtures** (pbc.rs:1165, binder/runtime_evidence.rs:2395, binder/tests.rs:27897) pass `concat!(env!("CARGO_MANIFEST_DIR"), "/../toron")` and `"toron"` to FixtureFile::new, instead of their own manifest and package. Their fixtures stay in toron/tests/fixtures (the split), and fixture_file.rs's checkout_root canonicalizes the path. At A it is the same directory.
- **D5. A4: error.rs's four self-scanning tests** move to tests/architecture/error_source_scans.rs, registered in tests/architecture/mod.rs. They are architecture_guard_no_public_result_string_boundaries, architecture_guard_no_record_batch_name_lookup, architecture_guard_scan_request_requires_descriptor_pin and architecture_guard_scan_stream_collection_localized, with their collect_rs_files helper.
  - Their bodies are unchanged but for: one indentation level; `pub(crate)`; the three `collect_rs_files(&manifest_dir.join("src"), ..)` becoming loops over toron_src_trees("src"); R1 at error.rs:568 (src/storage.rs) and :623 (src/scan_metering.rs); the strips of D3, with the src/error.rs and src/scan_metering.rs exemptions by identity; and the four `let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));` bindings they no longer use.
  - error.rs's test module keeps binding_error_experimental_kernel_is_constructible and drops its now-unused `use std::path::{Path, PathBuf};`.
  - The expected passed list renames `error::tests::<4 names>` to `architecture::error_source_scans::<4 names>`. Every other name is unchanged.
- **D6. Wendelon's architecture_test** reads Toron's tree by owner:
  - its own `ToronOwner`, `toron_workspace_rel(owner, rel)`, `toron_workspace_roots()` and `walk_toron`;
  - the three `read_workspace("crates/toron/src/{storage,catalog,scan_trace}.rs")` (core files) take ToronOwner::Core. Its other seven Toron reads name Toron files and are unchanged;
  - the five Toron source walks (three `walk_dir(&workspace_root().join("crates/toron/src"), ..)` and the two through `let toron_src`, :9203 and :9527) take walk_toron;
  - the ADR 075 counter-consumer allowed list (:9205) is a list of (owner, logical path) workspace paths: runtime_evidence.rs under Core, wendelon_evidence_store.rs under Toron.

  Its B switch is the Core arm of toron_workspace_rel and toron_workspace_roots.
- **D7. core_boundary.rs at A and at B.** At A only the lists move. Its src_tree reads one root, keyed by name: the one raw source join left, pinned in the owner inventory. B makes it `BTreeMap<(Owner, String), String>` over both roots, with no key collision possible, as specified by the design r2 (section 2):
  - each owner's crate root and mount graph;
  - the generated shims and toron-core's lib.rs and distributed/mod.rs classified explicitly;
  - the fixture_file mount per owner;
  - owner-specific exemptions;
  - an expected owner's missing file fails.

  B's evidence includes a control that both same-name texts reach the consuming guard: a token planted in each copy separately is seen each time.
- **D8. B's literal edits stay in B** (design Q3): toron-tpch's include_str (gen_probe4 line 205), drop_table_test.rs:619's concat read of src/catalog.rs, and classify_fold_perf's AGGREGATE_SRC. The last must accept crates/toron/src/exec/aggregate.rs (the historical captures) and crates/toron-core/src/exec/aggregate.rs, in both classify_fold_perf.py and .rn.

## Probe results (unsealed, on the draft impl)

On bigfoot, unsealed, the draft impl (gen_impl.py from b7b0e282, then rustfmt 1.9.0):

- **A:** `cargo check -p toron -p wendelon --tests` gives no error and no warning in a file the impl touches. toron's architecture_test passes, 2,170 passed and 0 failed. wendelon's architecture_test passes, 214 passed. The three D4 fixture tests pass: pbc::bytecode_golden_tests::compiled_bytecode_is_pinned, binder::runtime_evidence::tests::counter_key_matrix_is_pinned_as_strings and binder::tests::ctas_intent_fingerprint_bytes_are_pinned.
- **Static:**
  - owner_inventory.py: 2,100 sites (Core 1,104, Toron 757, both 36, absent 12, crate-relative 190, the one pinned raw join), and 2,099 physical checks with 0 failures;
  - order_flags.py: 101 multi-root walks, 20 flagged, verdicts in D3;
  - the moved error.rs tests diff from their source only as D5 lists.
- **Scratch B:** a git repository holding the whole tree at one commit. It is built from the draft by 0766's bview.py and 0767's gen_probe4.py (both output lists identical to 0767's sealed expected lists), then the B switch (b_switch.py) and D8's edits (b_literal.py).
  - **toron's architecture_test:** 2,161 passed, 9 failed. Each failure is a named B transition, none of them the resolver's:
    - core_boundary::error_classification_lives_in_core_error_module (core_boundary.rs:2224, "error.rs defines execution_error_class once, crate-visible", left 0) and core_boundary::core_boundary_guard_catches_each_control (core_boundary.rs:1513, "no entry found for key"): core_boundary.rs's A form (D7);
    - aggregate_catalog::adr561_aggregate_catalog_is_the_single_classification_seam (aggregate_catalog.rs:14, `!lib.contains("pub mod aggregate_kernel")`): gen_probe4's diagnostic layout declares every core root module `pub`, and B decides each module's visibility;
    - exec_decomposition::adr350_exec_public_surface_is_still_rooted (exec_decomposition.rs:1109, `pub(crate) fn materialize_scalar_rows(`), join_order::adr180_rune_and_sql_share_analyze_renderer, ::adr183_cockpit_is_frontend_shared, ::adr184_cockpit_is_frontend_shared and ::adr185_cockpit_is_frontend_shared (join_order.rs:11, "missing block for pub(crate) fn render_explain_analyze"), and optimizer_accrual::adr188_measured_accrual_reuses_capture_and_verdict (optimizer_accrual.rs:449, `pub(crate) fn measured_explain_analyze_verdicts`): 0766's D3 B-view tokens, which make these `pub`. B re-pins the guards.
  - **The rest:** wendelon's architecture_test passes, 214 passed. toron-tpch's `tests::adr587_line_classes_match_the_measured_tree` passes, 1 passed. The drop_table_test passes, 1 passed.
  - **Earlier scratch-B attempts** failed only on scratch construction: the archive omitted shared/, plans/ and packaging/, read by boson's path dependency, sql_file_execution.rs:94 and adr081's sampler. The build packet's scratch B is the whole tree.
- **classify_fold_perf with D8's edit:** classify_fold_perf.py prints expected.out byte for byte on the historical fixture, and also on a copy whose perf stream names crates/toron-core/src/exec/aggregate.rs (10 lines). main's unedited script differs on the moved copy, which is the control.
  - The Rune half cannot run end to end: the installed rnx (slim and bigfoot) has no `host::read`, and main's unedited classify_fold_perf.rn fails the same way (line 188, "Missing item host::read"). That breakage predates this ADR and is reported, not fixed here.
  - In its place, a harness (rn_harness.py) holds the script's aggregate_srcs, is_digit and aggregate_line verbatim and runs them under the installed rnx on four lines. The edited function gives Some(2187), Some(2166), None, None, equal to the Python pattern; main's gives None for the toron-core line.

## S4 handoff
- **B:** switch the four marked support.rs bodies and Wendelon's two; core_boundary.rs's post-move form (D7); D8's literal edits; FixtureFile's root stays "../toron".
- **C:** unchanged from the scope.

## Verification
- **No build** (the plan packet, then the build packet):
  - the change set is exactly the 74 paths gen_impl.py writes, plus this record; regenerating from b7b0e282 and running rustfmt reproduces the impl byte for byte;
  - owner_inventory.py on the impl: every resolver call's logical path, its owner and its physical file in A's tree; each exists in its owner's root, or is absent from every root (R5), or is crate-relative and exists; no raw source join but core_boundary.rs's src_tree, pinned to its one site; lib.rs and distributed/mod.rs read only with a named owner; toron_src never names a mixed directory or the mount. Planted controls (a raw join, toron_src of src/distributed, of the mount, and an unowned lib.rs read) each fail it;
  - order_flags.py's list, with D3's verdicts;
  - the moved error.rs tests are token-identical to their sources apart from D5's listed changes.
- **Build** (bigfoot, one sealed packet):
  - **A:** `cargo check -p toron -p wendelon --tests` with no warning beyond main's; the toron lane (the full toron tests) passes with the expected list equal to main's apart from D5's four renames; wendelon's architecture_test passes; toron-tpch's `tests::adr587_line_classes_match_the_measured_tree` (bin toron-tpch) and toron's `drop_table_test::wendelon_create_row_identity_policy_is_request_driven_after_adr062` are selected explicitly.
  - **Scratch B** (never committed anywhere but its own repository):
    - a git repository holding the whole tree: `git init`, then one commit of bview.py and gen_probe4's B shape plus the B switch and D8's edits, so binder_decomposition.rs:246's `git status` runs against a real baseline;
    - it builds and runs toron's architecture_test and wendelon's architecture_test, bounded. Every test passes except a pinned expected-failure set, each with its exact failure text and a named B transition as its reason (core_boundary.rs's A form, the diagnostic layout's module visibility, 0766's B-view tokens). The set is the nine tests of Probe results, with their texts, sealed. A failure outside the set, or a pinned test that passes or fails differently, is RED. Nothing from the set carries over to A or to the real B;
    - owner_inventory.py with the two crate directories: each single-owner path exists in its owner's crate and, unless both crates hold the name, not in the other; src and src/distributed exist in both; R5's names in neither;
    - controls (resolver_controls.rs, added for the control phase only): both copies of src/lib.rs and of src/catalog.rs are visited by a `"src"` walk, once each, under their own owners; a token planted in each copy separately is caught by a walk guard each time; a file planted at an absent name in either root fails its R5 test; deleting each root in turn makes toron_src_trees("src/distributed"), toron_src_absent("src/optimizer.rs") and toron_src("src/catalog.rs") panic;
    - toron-tpch's adr587 test and the drop_table_test above pass in scratch B (D8);
    - classify_fold_perf with B's edit: classify_fold_perf.py on the historical fixture (scripts/fixtures/classify_fold_perf, its README's command) gives expected.out unchanged, and on a copy whose perf stream names the toron-core path gives expected.out too, where main's script differs. The Rune half runs as rn_harness.py's function harness, whose four outputs must equal the Python pattern's, because the installed rnx cannot run main's script (Probe results). Each selected test must report exactly 1 passed: a selection that matches nothing is RED.

## Out of scope
- The move itself, core_boundary.rs's post-move form and D8's edits (B).
- Reads outside src/ (the census's other 216), and every non-Toron root (Wendelon, toron-client, nilket-primitives).
- Changing any guard's meaning: each reads the same files at A.
