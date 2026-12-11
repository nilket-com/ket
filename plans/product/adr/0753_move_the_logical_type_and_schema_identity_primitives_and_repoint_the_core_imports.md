# ADR 0753: Move the logical-type and schema-identity primitives, and repoint the core imports

This is step S3-II-P of ADR 0748 (R0, toron-core), planned on main 077f8e7c (S3-II-E pushed).

**Approval:** S3-II's scope was approved 3/3 by Claude, Codex and Gemini: the order E, P, S, C, A, and for P, "the 7 pure types move to nilket-primitives; Wendelon re-exports them at their current paths; S1's pattern". ADR 0752 (approved 3/3) left the repointing of the names already in nilket-primitives to P. This plan was revised once on review (r2: two guards over repointed text, the identity-coverage split, the identity test's shape, the denylist's feature sets, and the repoint check's direction). It needs its own 3/3, and P's build packet gets its own vote.

## Context
Every fact below was read at 077f8e7c.

**The seven types and their closure.** They are in wendelon/src/integration/compute.rs, where S1 took HeldDropProgress from:
- SchemaGeneration (:104-130, with its inherent impl and both From impls);
- DropOperationId (:132-137). Its fields use TenantId and TableObjectId, which are already in nilket-primitives;
- SchemaIntentId (:203-233, with its inherent impl and both From impls);
- the logical-type model (:349 and :351-570):
  - LOGICAL_TYPE_RESERVED_STATIC_MAX_ID;
  - LogicalTypePhysical, UnitScale, UnitQuantityKind (with its Default impl), UnitOffset and LogicalTypeUnit;
  - LogicalTypeRefinementPredicate, LogicalTypeRefinementValue and LogicalTypeRefinementComparisonOp;
  - LogicalTypeDefinitionCreate and LogicalTypeDefinition.
  Each type moves with its impls.
- the private validators those impls call (:851-974):
  - validate_logical_type_refinement_comparison, validate_logical_type_refinement_literal and logical_type_refinement_op_allowed;
  - validate_logical_type_name and validate_logical_type_unit_dimension;
  - validate_contract_name.

Notes on the closure:
- **LogicalTypeDefinitionCreate** is not named by core. It moves anyway: it calls validate_logical_type_name, and leaving it would need a second bridge function.
- **validate_contract_name** is also called by `SchemaUpdateEnvelope::validate` (:301-302), which stays.
- **What stays in compute.rs:** LOGICAL_TYPE_INTERNAL_NAMESPACE (Wendelon-only), LogicalTypeCatalog and the logical-type codecs (:573-849, which call only the moved types' public `validate` methods), and everything else.
- **compute.rs's own tests** (:1141-1293) test none of the moved items.

**Callers.** Wendelon names these items through `crate::integration::compute` in 38 files besides compute.rs (one with a glob import, decisions/ctas_tests.rs:487). wendelon-client re-exports them from that path (lib.rs:81), and two of its tests name them. toron names them in 24 files and toron-tpch in 1. Re-exports keep all of these working.

**The crossing list** (tests/architecture/core_boundary_crossings.tsv) has 478 rows. Each row was classified by the deepest path segment that names a nilket-primitives item: a public item, or a unit made by `impl_unit!`. Methods and variants follow their type.

| Class | Rows |
|---|---|
| Already in nilket-primitives (S1's moves) | 233 |
| Moved by P (the items above) | 38 |
| PBC wrappers `wendelon::schema::pbc::{execute, execute_program}` | 4 |
| Not Wendelon (crate-internal, observability, toron_client) | 35 |
| Stays (client, CTAS, error boundary, transport, mutation and index types) | 168 |

- **The PBC wrappers** are Wendelon functions, not re-exports: they record PBC metrics (ADR 0749 D1). ADR 0749 leaves the core-side choice to S3, so they stay for S's plan.
- **The 271 repointable rows** are in 16 core files: catalog.rs 61, storage.rs 47, binder.rs 26, exec/runtime_filter.rs 21, pbc.rs 19, binder/tests.rs 19, exec.rs 18, sql_planner.rs 13, exec/aggregate.rs 13, exec/scan_open.rs 6, exec/join/streaming.rs 6, error.rs 6, ir/execution.rs 5, ir.rs 5, exec/density.rs 4 and binder/runtime_evidence.rs 2.

**Identity at the old paths is already pinned.** wendelon/tests/primitives_path_identity.rs (S1) asserts it at each old path: TypeId for types, the function item's TypeId for functions, and values for constants. It covers 102 of the 123 old paths the repoint rewrites:
- 7 of the other 21 are variants or associated constants of asserted types: WriteStatus's 4 constants, AggregateState::Kll and HeldDropProgress's 2 variants;
- the 14 others are P's own items: 13 at `wendelon_client::` and `wendelon::integration::compute::SchemaIntentId`. D5 adds them.

**Guards over this text.** Every reader of compute.rs goes through `wendelon_source_with_moved_items("src/integration/compute.rs")`. That helper exists in toron's architecture support.rs:398 and in wendelon's architecture_test.rs, and both map the file to nilket-primitives' integration/compute.rs since S1. So needles over moved text, positive or negative, keep reading it. The readers are:
- toron's predicate_pushdown.rs:2385, observability_telemetry.rs:168, :179 and :426, and nominal_type_identity.rs:59;
- wendelon's architecture_test.rs:238.

Two searches of toron's tests and src found these needles over core files. The first looked for string literals that contain an old path the repoint rewrites. The second (r2) looked for every literal containing `wendelon` that occurs in one of the 16 core files; it catches partial prefixes and whole use lines:

| Needle | Reads | Kind |
|---|---|---|
| nominal_type_identity.rs:1489 `unit: Option<wendelon_client::LogicalTypeUnit>` | ir/execution.rs:365 | positive |
| nominal_type_identity.rs:1490 `pub unit: Option<wendelon_client::LogicalTypeUnit>` | storage.rs:148 | positive |
| tenant_admission.rs:174 `descriptors: HashMap<(TenantId, TableId), wendelon_client::TableSchemaDescriptor>` | catalog.rs | positive |
| descriptor_invalidation.rs:20-22, the same text | catalog.rs | positive |
| descriptor_invalidation.rs:35 `HashMap<TableId, wendelon_client::TableSchemaDescriptor>` | storage.rs adapter bodies | negative |
| evidence_store_seam.rs:14, `RUNTIME_EVIDENCE_TEST_ONLY_IMPORTS[1]` `use wendelon::schema::{TenantId, WriteStatus};` | binder/runtime_evidence.rs:9 | the exact gated import the seam test allows |
| optimizer.rs:1781 `binder.contains("wendelon_client::{")` (adr144_range_scalar_tags_are_schema_owned) | binder.rs:48 | positive |
| optimizer.rs:1783 `!binder.contains("wendelon::storage::stats")` | binder.rs | negative |

The second search's other hits are names that only contain "wendelon" (such as `wendelon_table_query_trace_context`), paths that stay, or negatives over non-core files (cli.rs, the rune engine, the observability manifest and telemetry, the SQL wire). No guard forbids `nilket_primitives` text in a core file.

The two `wendelon_client::TableSchemaDescriptor` needles in ring_placement.rs:407-408 and descriptor_sync.rs:126 read config.rs, which is not core and does not change.

**Line caps.** binder.rs is at its cap (6,484 of 6,484, binder_decomposition.rs:235), exec.rs is at 7,593 of 7,597 and exec/join.rs at 3,458 of 3,465.

## Decisions
- **D1, the move.**
  - The items above move to nilket-primitives' integration/compute.rs, after HeldDropProgress. Each is byte-identical to its text at 077f8e7c, apart from:
    - the module's imports: `use crate::schema::{TableObjectId, TenantId};`, `std::io::{Error, ErrorKind}` and serde's derives;
    - `fn validate_contract_name` becomes `pub(crate) fn validate_contract_name` (for D2).
  - Wendelon's compute.rs replaces them with one explicit re-export that includes the existing HeldDropProgress: `pub use nilket_primitives::integration::compute::{DropOperationId, HeldDropProgress, LOGICAL_TYPE_RESERVED_STATIC_MAX_ID, LogicalTypeDefinition, LogicalTypeDefinitionCreate, LogicalTypePhysical, LogicalTypeRefinementComparisonOp, LogicalTypeRefinementPredicate, LogicalTypeRefinementValue, LogicalTypeUnit, SchemaGeneration, SchemaIntentId, UnitOffset, UnitQuantityKind, UnitScale};`. No Wendelon or wendelon-client path changes. No Cargo.toml or Cargo.lock changes: nilket-primitives already depends on serde, and Wendelon and toron already depend on nilket-primitives.
- **D2, the bridge.** nilket-primitives' `#[doc(hidden)] pub mod wendelon_bridge` gains `pub fn validate_contract_name(label: &str, value: &str) -> std::io::Result<()>`, which delegates to the `pub(crate)` function (ADR 0749 D2's pattern). Wendelon's compute.rs imports it privately, so SchemaUpdateEnvelope's two call sites (:301-302) are textually unchanged. No public API widens.
- **D3, the repoint.**
  - In each of the 16 core files, every occurrence of a repointable old path is rewritten to the same item's nilket-primitives path. Rows are per file, so each row then leaves the list.
  - **The new path is a root swap where the module exists:** `wendelon::schema::X` becomes `nilket_primitives::schema::X`, and likewise for `schema::pbc`, `schema::optimizer_facts`, `schema::aggregate`, `storage::sketch` and `integration::compute`.
  - **A `wendelon_client::X` path** becomes:
    - `nilket_primitives::schema::X` when nilket-primitives' schema module exports X;
    - otherwise `nilket_primitives::integration::compute::X` for P's items and HeldDropProgress, and `nilket_primitives::client::TableReferenceIntegrityFailure`.
  - Use trees are split or merged only as far as the roots require. The text is rustfmt-formatted (edition 2024, hard tabs).
  - **Nothing else changes in toron's source:**
    - the PBC wrappers and the 168 staying rows keep their paths;
    - non-core files keep their paths;
    - no core file names `nilket_primitives::wendelon_bridge`.
- **D4, the caps.** No capped file grows past its cap, and no cap changes: binder.rs ≤ 6,484, exec.rs ≤ 7,597 and exec/join.rs ≤ 3,465.
- **D5, the tests.** S1's rule: retarget, widen, or change a needle together with its text. No test is deleted and no assertion is weakened.
  - **primitives_path_identity.rs gains P's 14 items** at `wendelon::integration::compute::` and `wendelon_client::`. P moves 13 public types, 1 public constant and no public function:
    - the 13 types go into `every_moved_type_is_one_type_at_each_old_path` (TypeId) and into the compile-time `mod values_cross_paths` (`takes_old` and `new_to_old`: assignment both ways and a function taking the old path);
    - LOGICAL_TYPE_RESERVED_STATIC_MAX_ID goes into `every_moved_constant_has_its_value_at_each_old_path`;
    - `every_moved_function_is_one_function_at_each_old_path` is unchanged.
  - **The test-change table:**

    | Test | Old | New | Why |
    |---|---|---|---|
    | nominal_type_identity.rs:1489 | `unit: Option<wendelon_client::LogicalTypeUnit>` | `unit: Option<nilket_primitives::integration::compute::LogicalTypeUnit>` | needle with its text (ir/execution.rs:365) |
    | nominal_type_identity.rs:1490 | `pub unit: Option<wendelon_client::LogicalTypeUnit>` | the same with the new path | needle with its text (storage.rs:148) |
    | tenant_admission.rs:174 | `...wendelon_client::TableSchemaDescriptor>` | `...nilket_primitives::schema::TableSchemaDescriptor>` | needle with its text (catalog.rs) |
    | descriptor_invalidation.rs:20-22 | the same text | the same new text | needle with its text (catalog.rs) |
    | descriptor_invalidation.rs:35 | `!body.contains("HashMap<TableId, wendelon_client::TableSchemaDescriptor>")` | the same negative for both the old and the new path | widen: a negative over rewritten text must cover the new form |
    | evidence_store_seam.rs:14 | `"use wendelon::schema::{TenantId, WriteStatus};"` | `"use nilket_primitives::schema::{TenantId, WriteStatus};"` | retarget: the allowed gated import follows its text. EVIDENCE_CLIENT_NAMES is unchanged, so the ungated control still finds violations |
    | optimizer.rs:1781 | `binder.contains("wendelon_client::{")` | `binder.contains("nilket_primitives::schema::{")` | needle with its text (binder.rs's tag import) |
    | optimizer.rs:1783 | `!binder.contains("wendelon::storage::stats")` | that negative and `!binder.contains("nilket_primitives::storage::stats")` | widen |

    If rustfmt wraps a rewritten line differently, the needle follows the committed text, and the packet records the exact before and after.
  - **core_boundary_crossings.tsv is regenerated by the scanner only:** 478 → 207 rows, all removals, no row added.
- **D6, the record.** This ADR is the plan record (`plan: adr 0753 ...`). The implementation is one signed commit, `impl: adr 0753 ...`.

## Verification (P's build packet, its own vote)
**On slim, before sealing:**
- rustfmt --check; the commit subject checker;
- the crossing scan (D3): 207 rows, equal to the committed list. The removed rows are exactly the 271 classified rows, and none is added;
- a repoint check:
  - every changed line in toron's src differs from the base only by D3's path rewrites and the use-tree reshaping they need. The check applies D3's forward map to the base, because a core file can name one item through both old roots and a new path cannot recover which. Both sides are canonicalised to one primitive path per name, keeping aliases, scope and visibility, and must be equal;
  - only the 16 core files change in src;
- a move check (S1's method): each moved item's text in nilket-primitives equals its text at 077f8e7c, apart from D1's declared substitutions;
- the line counts of the three capped files;
- a needle audit: string literals in the toron and wendelon test trees whose presence flips, in either direction, between the base and the tip, in any changed source file. Each flip must be in D5's table or read a file the guard does not depend on;
- the Product CI dry run (expected: nilket only).

**On bigfoot (the packet):** E's packet structure:
- seal, pins, signatures and the history checker;
- `cargo metadata --locked` with the stale-lock control; fmt;
- the nilket-primitives denylist tree with the default features, `--no-default-features` and `--all-features`, against S1's list (ADR 0749);
- Clippy at main and at the tip, compared exactly;
- the S0 capture rerun into an empty root, which must equal the committed fixtures;
- the default and feature-matrix cargo checks: default clean, and the matrix's only error the pinned toron-tpch E0063 row;
- the nilket lane with an empty allowlist, and named required tests each passing once. They include:
  - primitives_path_identity's three tests;
  - the D5 guards, including evidence_store_seam_keeps_runtime_evidence_off_the_client and adr144_range_scalar_tags_are_schema_owned;
  - core_boundary's two tests;
  - the cap tests (adr176_binder_root_is_bounded, adr354_exec_root_is_bounded_after_expr_carve, adr352_exec_join_root_is_bounded_after_streaming_carve).

## Out of scope
- **The PBC wrappers' core-side choice (ADR 0749 D1):** S's plan.
- **The CTAS saga types and the Catalog CTAS methods:** C (the CtasCatalog extension trait).
- **The client, transport, mutation and index types, and the error boundary's remaining names:** S, C and A.
- **Wendelon-internal paths, and toron's non-core files:** they keep their paths.
- **The toron-tpch E0063 under the feature matrix:** a separate finding, as in ADR 0752.
