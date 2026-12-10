# ADR 0749: move the shared primitives out of wendelon

## Decision and scope

This is step S1 of ADR 0748 (extract toron-core with existing behaviour preserved). It creates the crate `nilket-primitives` and moves into it the pure Wendelon types and functions that toron-core will need, keeping every old path through re-exports. S1 changes no Toron source, no behaviour, no persisted byte and no public path, and it widens no public API.

**Approval:** the step plan was reviewed in three rounds and approved 3/3 by Claude, Codex and Gemini (round 3, seal 750583c87ee5). Each sub-step (S1-A, S1-B, S1-C) has its own sealed build packet and its own vote.

Facts were read at 08194da9 (the S0 base, 76124c82, has the same Wendelon tree). Those marked * were re-read by the author for a design decision.

## Corrections to ADR 0748's S1 facts
1. `PbcRejectCode` is defined in schema/table.rs:602-705*, not schema/pbc.rs. It is pure.
2. The descriptor's 19 methods do not reach schema::pbc. `validate()` does reach about 31 more free functions in table.rs, the private `validate` methods of 9 more family types, `aggregate::validate_kll_k` and `AggRejectCode`, the units KllK, TargetRowCount, MaxRowCount and ByteCount, and many constants (STORAGE_ROW_*, COLUMN_STATS_*, AGG_KLL_*). `declared_record_batch_rows` (ipc.rs:165) is not reached.
3. `LogicalSchemaFingerprint` (hash/descriptor_fingerprint.rs:15) is a descriptor field and is needed by aggregate. descriptor_fingerprint.rs imports 7 family types, so its compute functions and table.rs move together. The compute functions build the fingerprints through their private tuple fields (:78*, :95*).
4. The descriptor family is about 30 types, including ColumnStatsPolicy, the 7 Column*Spec types, 4 caps newtypes, RecordLayoutPolicy, MultiRowLayoutDescriptor, RecordBodyCompressionPolicy and PrimaryKeyEncoding. None implements a Wendelon-owned trait anywhere in the workspace. Every trait impl is foreign (std, serde, bytemuck), so all impls move with their types.
5. Of the ADR's "known edges", table.rs's client edge is a doc link (:340), its content_hash edge in code is only :882 and its metrics edges (:1092, :1102) are in a free function no moved method reaches. The real impure edge is **pbc → metrics**:
   - `execute_program_vectorized` (pbc.rs:811*) records rows scanned and returned, the duration, kernel errors and intermediate arrays into the global registry, only when the result is Ok (:833*);
   - a runtime trap is normalised to an empty batch, so it returns Ok with `kernel_errors` incremented and is recorded (:824-828*);
   - a compile error, or a `validate_program_against_batch` error, returns before the measured interval starts (:788-795*) and records nothing;
   - the cfg(test) scalar reference records under `PbcRuntime::ScalarReference` (:1629*); no production code records that series;
   - Toron's InMemory storage path calls `wendelon::schema::pbc::{Program::compile, survival_mask, execute_program, execute}` (toron/src/storage.rs:763-782*).
6. sketch's edge to storage::stats (sketch.rs:5-6*) is pure: `ColumnStatsHllPayload`, `estimate_hll_distinct_count` and the private helpers `validate_hll_payload_shape` and `hll_register_count`. `hll_register_count` also has callers that stay in stats.rs (:1243*, :2320*, :3145*).
7. The moved items also need pure types the ADR does not list:
   - from units.rs, the units TenantId, KllK, RowCount, AggregateRequestId, AggregateExpressionIndex, LocationCount, PartialStateLength, ByteCount, DurationMillis, TargetRowCount and MaxRowCount, and Identity, Locality and LocalityRange with hash/identity.rs;
   - from core.rs, HybridTimestamp and Consistency;
   - `uuid_v7_unix_millis` for ClientWriteId.
8. These restricted items are used from code that stays in Wendelon:
   - the fingerprint `from_bytes` constructors (descriptor_fingerprint.rs:18, :43; `pub(crate)`; used non-test across schema, storage and consensus files);
   - `KllSketch::from_legacy_levels` (sketch.rs:244) and `KllSketch::compaction_seed` (:478), both `pub(crate)`;
   - `encode_descriptor_wire_name` and `decode_descriptor_wire_name` (table.rs:2960, :2970; `pub(crate)`), used by client/core.rs and network/control_server.rs;
   - `validate_ipc_stream_envelope` (ipc.rs:120; `pub(crate)`; 8 more call sites) and its private helpers `read_message_prefix` and `pad_to_alignment`, which the staying `declared_record_batch_rows` and `record_batch_compression_policy_from_ipc` also use;
   - `hll_register_count` (correction 6).
9. **About 35 existing source-scanning tests break when the text moves files**, and about 110 absence checks keep passing while no longer covering moved code. The full list goes in each sub-step's test-change table. Examples:
   - wendelon architecture_test.rs :1095, :1291*, :1863-2004, :2063, :2168-2235*, :6129, :6320, :7668, :9091;
   - toron tests/architecture query_status.rs:62-85, optimizer.rs (:1671-2464, ten tests), heavy_hitter.rs, join_cardinality.rs, range_skew.rs, range_distribution.rs, quantile.rs, predicate_pushdown.rs.
10. Checks outside the test suites also lose the moved code:
    - wendelon/ci/check_pbc_fuzz_ladder.sh runs `cargo test pbc_surface_survives_weekly_fuzz_ladder -- --ignored` unqualified*. Once the test (pbc.rs:2751*) moves, that command finds no test in Wendelon and still exits 0;
    - wendelon/ci/check_blake3_confinement.{sh,rn} scan Wendelon's src only, with boundary files src/hash/{blake3,content,identity}.rs*.
11. `tests/support/manifest_dependency_guard.rs:156-160*` (root workspace) treats as a Nilket engine crate only `nilket`, `toron`, `toron-*` (except toron-client), `wendelon` and `wendelon-*`. `nilket-primitives` would not be caught.
12. The ladder template (step B fmt at :103*, per-package test steps at :104-117*) and nilket/scripts/fix-gate (:59*, :74*) list packages with `-p`, so unit tests that move with the code would leave them.
13. pbc.rs:805* and :828* call `tracing::debug!` without a target, so a move changes the target from `wendelon::schema::pbc`.
14. `ci/product-check.sh` `changed` ends `((cross)) && run_cross`*. When cross is not selected, the function and the script exit 1, both in a dry run and after the nilket lane has passed. S1-B and S1-C select nilket alone, so this affects them.
15. No golden, serialized form or stored value carries a module path or `type_name`. The S0 fixtures use old paths and keep working through re-exports.

## Decisions
- **D1, the PBC metrics edge: an observer hook.**
  - nilket-primitives' pbc has `execute_program_observed(program, batch, observe: impl FnOnce(PbcExecutionSample))`. Its body is today's `execute_program` plus `execute_program_vectorized`, unchanged:
    - `validate_program_against_batch` runs first, outside the interval;
    - the `Instant` starts where it does now;
    - `observe` is called exactly where `observe_pbc_execution` is now, only on Ok, so a normalised trap gives one sample with its incremented kernel errors, and an Err gives none;
    - `PbcExecutionSample` carries the same five values.
  - Plain `execute` and `execute_program` in nilket-primitives pass a no-op observer.
  - The cfg(test) scalar reference moves with the module and takes the same observer, so the scalar/vector parity tests keep their shape; `rand` becomes a dev-dependency.
  - wendelon::schema::pbc keeps `execute` and `execute_program` as thin wrappers with today's signatures. Each passes an observer that calls `metrics().observe_pbc_execution(PbcRuntime::Vectorized, ...)` as `observe_pbc_execution` does now.
  - Its other public items are an explicit `pub use` list naming exactly today's public items of schema/pbc.rs, not a wildcard. So `execute_program_observed` and `PbcExecutionSample` do not appear at a Wendelon path. The path-identity test checks the list against the base's public items.
  - Toron is unchanged in S1, so it keeps calling the wrappers and its metrics are unchanged. The core-side choice is S3's, and is declared there.
- **D2, restricted items stay restricted: a bridge module, no widening.**
  - In nilket-primitives the inherent items keep their current visibility: the fingerprint `from_bytes` constructors and `KllSketch::{from_legacy_levels, compaction_seed}` stay `pub(crate)`, so every Wendelon type re-exported publicly has exactly today's public API.
  - For the Wendelon code that needs them (correction 8), nilket-primitives has a `#[doc(hidden)] pub mod wendelon_bridge` of narrowly named free functions:
    - `logical_schema_fingerprint_from_bytes` and `physical_descriptor_fingerprint_from_bytes` (both `const fn`);
    - `kll_sketch_from_legacy_levels` and `kll_sketch_compaction_seed`;
    - `encode_descriptor_wire_name` and `decode_descriptor_wire_name`;
    - `validate_ipc_stream_envelope`, `read_message_prefix` and `pad_to_alignment`;
    - `hll_register_count`.
  - Each delegates to the private item.
  - Wendelon imports them with private `use` or `pub(crate) use`, and never re-exports the module. Wendelon call sites that used an inherent method call the bridge function instead. Each such site is a declared substitution (see the move check).
  - In S1-A the two compute functions still in Wendelon (descriptor_fingerprint.rs:78, :95) build their result with the bridge constructors. S1-C moves them into nilket-primitives, where they use the tuple fields again, as at the base.
  - **Pinned:** an external compile-fail probe (a packet-built crate depending only on wendelon) must fail to compile each of `LogicalSchemaFingerprint::from_bytes`, `PhysicalDescriptorFingerprint::from_bytes`, `KllSketch::from_legacy_levels` and `KllSketch::compaction_seed` with E0624, and a positive control calling `as_bytes` must compile. It runs on the base and on each sub-step, with the same outcomes.
  - **The one consumer needle that changes:** architecture_test.rs:2241* requires the literal `LogicalSchemaFingerprint::from_bytes` inside storage/stats.rs, where the CSB decoder builds the header fingerprint. That call becomes `logical_schema_fingerprint_from_bytes`, so the needle changes to that text, still checked in stats.rs only. The same test's ban on `physical_descriptor_fingerprint` in stats.rs (:2248*) stays, and it also catches a wrong `physical_descriptor_fingerprint_from_bytes` call there. The private-constructor needle `pub(crate) const fn from_bytes` (:2177*) is only retargeted to the new file. A search of the wendelon, toron and nilket test trees for needles naming a bridged call found no other consumer needle; toron's wendelon_catalog.rs:53* is an absence check on Toron's own catalog and is unaffected.
  - **Residual:** a crate depending on nilket-primitives directly can reach `wendelon_bridge`. The crate is `publish = false`, the root guard (D7) keeps editor crates off it, and in R0 only Wendelon and later toron-core depend on it. ADR 051's guard text `pub(crate) const fn from_bytes` stays true at the new file, so that test is only retargeted.
- **D3, the unit macro:** nilket-primitives gets its own private `impl_unit!`, byte-identical to units.rs:9-67*, for the units it defines. Wendelon keeps its copy for the units that stay; its derives resolve at the call site.
- **D4, other visibility:** none. Free functions keep their current visibility in nilket-primitives where no Wendelon code outside the moved set calls them, and otherwise they are reached through D2's bridge. Wendelon's re-exports keep each item's current visibility.
- **D5, log targets:** the two moved `tracing::debug!` calls get `target: "wendelon::schema::pbc"`, which keeps today's target.
- **D6, the crate's lints:** nilket-primitives/src/lib.rs carries Wendelon's crate-level `#![allow(clippy::...)]` list verbatim (wendelon lib.rs:1-36*). Pruning it is later cleanup.
- **D7, the root manifest guard:**
  - add `|| package == "nilket-primitives"` to the engine predicate (manifest_dependency_guard.rs:156);
  - add a unit test beside `editor_heads_cannot_reach_nilket_engines_directly`* that an editor crate and boson depending on `nilket-primitives` are refused;
  - the packet confirms that the new manifest is in the guard's engine scan.
- **D8, the ladder and fix-gate:** in run-ladder.sh.template, add `-p nilket-primitives` to `step B fmt` and a bounded `step B nilket-primitives-test` (`test --locked -p nilket-primitives --no-fail-fast`, with a budget that satisfies test_parallelism_policy.rs). Regenerate nilket/scripts/ladder/SHA256SUMS. fix-gate's package lists gain `-p nilket-primitives`, and its selftest runs. A new out-of-repo ladder driver version must be minted, byte-identical to the template, before the next ladder. This is S1-A.
- **D9, the record:** this ADR is the plan record (`plan: adr 0749 move the shared primitives out of wendelon`). The three impl commits are `impl: adr 0749 ...`. ADR 0748 is not edited; this ADR states its corrections.
- **D10, product-check selection:** S1-A changes `run_changed`'s last three lines to `if ((x)); then run_x; fi`, so the exit status is the lanes' status alone. The packet controls (sealed, using a temporary git repo):
  - a nilket-only change dry-runs to exactly `selected: nilket`, exit 0;
  - a plans/product change dry-runs to all three, exit 0;
  - with a lane stubbed to exit 7, `changed` exits 7.
- **D11, crate manifest pins:** nilket-primitives declares each external dependency with Wendelon's exact declared spec: arrow `58.1.0` with `ipc_compression` (wendelon/Cargo.toml:17), plus serde, serde_bytes, postcard (workspace), blake3, bytemuck, twox-hash and tracing. That keeps the resolved graph and feature unification unchanged. The packet diffs Cargo.lock: only the new package entry and Wendelon's new dependency line may differ.

## Sub-steps
S1 is three sub-steps in dependency order. Each is one signed impl commit with its own sealed build packet and 3/3 vote, and each keeps every old path.

**S1-A, the crate and the leaves.**
- The crate: nilket/crates/nilket-primitives, `publish = false`, edition 2024, in the workspace members glob, with D11's dependencies.
- Moves:
  - from units.rs: the units of correction 7, with Identity, Locality, LocalityRange and hash/identity.rs;
  - from core.rs: HybridTimestamp, Consistency, ClientWriteId with uuid_v7_unix_millis, ReadStatus and WriteStatus;
  - hash/blake3.rs;
  - from table.rs: TableObjectId, STORAGE_ROW_* and PbcRejectCode;
  - from descriptor_fingerprint.rs: the two fingerprint types with their impls (the compute functions stay until S1-C);
  - HeldDropProgress (integration/compute.rs:202), re-exported by integration/compute.rs;
  - TableReferenceIntegrityFailure (wendelon-client lib.rs:531). Wendelon re-exports it from nilket-primitives, and wendelon-client keeps its old path with `pub use wendelon::...` through Wendelon. wendelon-client gains no dependency, which keeps the Cargo.lock delta of D11;
  - schema/optimizer_facts.rs and schema/runtime_filter.rs, whole.
- The bridge functions for the fingerprints (D2), plus D3, D6, D7, D8, D10 and D11.
- The BLAKE3 confinement .sh and .rn also scan nilket-primitives/src, with the boundary files at their new paths. The packet records their output at the base and at S1-A, and the only difference allowed is in paths.

**S1-B, PBC.**
- schema/pbc.rs moves whole, apart from D1's Wendelon wrappers. D5 applies.
- wendelon/ci/check_pbc_fuzz_ladder.sh:
  1. lists `cargo test -p nilket-primitives --lib -- --ignored --list`;
  2. takes the unique fully qualified ID ending in `::pbc_surface_survives_weekly_fuzz_ladder: test` (exactly one, else it fails);
  3. runs that full ID with `--ignored --exact`;
  4. requires the run to report that test as `ok` and `1 passed`.

  A bare function name with `--exact` selects zero tests and exits 0, so it is not used.
- **A new integration test binary, wendelon/tests/pbc_execution_metrics.rs.** It is its own process, so no concurrent PBC caller can change the registry, and it uses old public paths only. It pins the wrapper's metrics against the registry's PBC counters, read before and after each call:
  - a successful `execute` and `execute_program` each add one sample with the expected rows;
  - a compile error and a validation error add none;
  - a normalised runtime trap adds one sample with one kernel error. Its input is the bytecode and batch of the existing `runtime_trap_returns_empty_projected_batch` (pbc.rs:2716*: PushCol(1), PushBool(true), Raw(OP_AND), Project(&[0]) over the users batch), copied into the test;
  - `survival_mask` adds none.

  The packet runs it on the base too (the test file applied to 08194da9), and it must pass on both.

**S1-C, the descriptor cluster.** These move together because they depend on each other:
- the descriptor family types and impls, the 19 methods and every function and constant `validate()` reaches (correction 2), including encode/decode_arrow_schema_ipc;
- validate_descriptor_name (which stays `pub(crate)`), and encode/decode_descriptor_wire_name (reached through the bridge);
- the compute functions of descriptor_fingerprint.rs;
- validate_ipc_stream_envelope, read_message_prefix and pad_to_alignment. ipc.rs keeps `pub(crate) use` of the envelope check and calls the helpers through the bridge;
- schema/aggregate.rs whole, and storage/sketch.rs whole;
- from storage/stats.rs: ColumnStatsHllPayload, estimate_hll_distinct_count, validate_hll_payload_shape and hll_register_count. stats.rs re-exports what was public, and its three staying callers use the bridge.

What stays in table.rs:
- the wire Meta structs, TableSchemaCatalog and PlacementKey;
- the postcard descriptor codec (`encode/decode_table_schema_descriptor_v1` and the list forms);
- `validate_table_write_request_batch`, `admit_append_only_write`, `column_projection_predicate_ranges`, `normalize_clustering_literal` and `default_kv_table_descriptor_v1`.

Each calls moved code through its old path.

## How each move is checked
- **The move check, move_check.py, sealed with negative controls.** The packet declares, for every moved item, its old file and new file. The script extracts each item's text at the base and at the sub-step commit. They must be identical apart from:
  - exact substitutions listed in the packet: `crate::` path rewrites, D5's target argument, and the call sites switched to D2's bridge;
  - named exceptions, each a sealed before/after hunk: D1's observer wiring, the scalar reference's observer, and the S1-A interim fingerprint construction.

  Any other difference fails, as does any item missing from the declaration (each moved file is accounted for line by line). Negative controls: a changed body line, an undeclared item and an unlisted substitution must each fail.
- **The old paths: a new test file, wendelon/tests/primitives_path_identity.rs.** It has a case for each moved public item, at both its `wendelon::` paths and its `wendelon_client::` re-export paths:
  - for each type, `TypeId::of` the old path equals `TypeId::of` the new, a value built at each path is assigned to a binding typed at the other, and the value is passed to a function taking the old path;
  - for each function, both paths coerce to the same fn pointer type (compile-only);
  - for each constant, the values are equal.

  D1's wrappers are not re-exports; the S1-B metrics test and the S0 PBC fixtures cover them.
- **D2's compile-fail probe,** on the base and on each sub-step.
- **Behaviour:**
  - all 25 S0 fixture files are unchanged in every sub-step diff;
  - each packet runs the seven captures in normal mode, then the capture rerun into an empty root, which must equal the committed files byte for byte.
- **The denylist:** `cargo tree -p nilket-primitives -e normal --target x86_64-unknown-linux-gnu` with the default features, `--no-default-features` and `--all-features`. It may not contain wendelon, wendelon-client, any toron package, quinn, rustls, rcgen, tls-pki, observability, key-guard or aws-lc-rs.
- **Clippy, by revision:**
  - the base set is wendelon, toron and toron-tpch; the sub-step set adds nilket-primitives;
  - both runs go through S0's `clippy_oracle.py extract` (an accounted invocation);
  - a new `compare-exact` mode requires the multisets to be equal with no line mapping, every row's file to be absent from the sub-step's diff, and no row under nilket-primitives;
  - its controls: a new row in the leaf, a row in an edited file and a missing base row must each fail;
  - today's base rows are the four sealed Wendelon rows, in files S1 does not touch.
- **Lockfile integrity:** packet-owned cargo commands use `--locked`. The canonical nilket lane's `cargo check` and `cargo test` do not, so before the lanes the packet runs `cargo metadata --locked --offline --manifest-path nilket/Cargo.toml`, and after every lane it re-verifies that the checkout is clean.
- **Lanes:**
  - `cargo test -p nilket-primitives` runs explicitly.
  - Then each Product CI lane the selection chooses runs separately, and all must pass.
  - **Selection base:** each sub-step's selection is taken against its parent commit, which is the commit before it on the branch. S1-A's parent is this ADR's plan commit. S1-A touches tests/support and ci/product-check.sh, so it selects all three lanes. S1-B and S1-C select nilket alone.
  - Each packet seals that expected selection, checks the dry run's output and exit status against it, and runs exactly the selected lanes. A cumulative diff against 08194da9 would include plans/product and select all three; it is not used. S0's closure exception does not apply to S1; a PD-32, PD-33 or PD-34 recurrence returns for a decision.

## The test-change rule
S1 changes existing tests only in these ways. Each change is listed per sub-step in a table (test, file:line, old text, new text, reason) that the packet seals and the review reads line by line:
1. **Retarget:** a test that reads a moved file reads the file the text now lives in. Where the text is split across files, it reads their concatenation. Its needles do not change.
2. **Widen:** an absence check whose scan covered moved code also scans nilket-primitives/src. A scan never narrows.
3. **D2's one consumer needle:** architecture_test.rs:2241's `LogicalSchemaFingerprint::from_bytes` in storage/stats.rs becomes `logical_schema_fingerprint_from_bytes`, as D2 states.
4. **Doc and needle together:** the network/ipc.rs:4 doc text naming `src/schema/table.rs::encode_arrow_schema_ipc` and its needle in architecture_test.rs:2886 change together to the new location.

No test is deleted and no assertion is weakened. A test that needs anything else stops the sub-step for a fresh decision.

## Risks and notes
- **The S5 SF8 pair:** toron-tpch's adr588 manifest gate (main.rs:5825) refuses a pair whose arms' recipe digests differ, and the digest covers Cargo.lock. Every R0 pair against 08194da9 differs there, so this is for the S5 plan.
- **Size:** S1-C moves about 8,000 lines. Its move check and the retarget table carry the review.

## Out of scope
- Toron changes (S2 onwards).
- Unifying the unit macro, and pruning the lint list.
- Moving the postcard descriptor codec.
- R2/R3 items: `encode_row_canonical`, `canonical_schema` and the CTAS saga types.
