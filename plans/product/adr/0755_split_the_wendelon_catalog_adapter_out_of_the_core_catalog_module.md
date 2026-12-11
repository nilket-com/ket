# ADR 0755: Split the Wendelon catalog adapter out of the core catalog module

This is step S3-II-C1 of ADR 0748 (R0, toron-core), planned on main 947e4c60 (S3-II-S pushed).

**Approval:** S3-II's scope was approved 3/3 by Claude, Codex and Gemini: the order E, P, S, C, A, and for C, "WendelonCatalog, the registry, the client traits, sync flights and PD-CTAS go to a new adapter file, with re-exports", with the CTAS methods on a `CtasCatalog: Catalog` extension trait. C's own scope was then settled 3/3:
- C is two steps: C1 (this ADR) moves the Wendelon catalog code, and C2 (ADR 0756) splits the CTAS methods onto CtasCatalog.
- C1 keeps `From<WendelonTenantId> for TenantId` and wendelon_tenant_id (:4437-4445) in core.
- Every helper shared between core and the adapter stays in core. This ADR states its S4 visibility.
- The public names C1 moves keep their catalog paths through re-exports in catalog.rs (ADR 0748's stable-path promise), not through a caller repoint.

This plan was revised once on review (r2: the import accounting counts only bare uses, separately for production and test code, which drops LogicalTypeDefinition from core and three fact imports from the adapter's tests and moves TableOptimizerFacts into them; an import audit with a control; TableRef's range and the reader file count). It needs its own 3/3, and C1's build packet gets its own vote.

## Context
Every fact below was read at 947e4c60.

**catalog.rs** is 7,490 lines and holds 88 of the 154 rows in core_boundary_crossings.tsv: 58 production and 30 test, all rooted at wendelon or wendelon_client. Its test module is :4872-7490. An item below is a top-level item with its leading doc comments and attributes; the move check extracts items that way.

**The Wendelon-side items (49, all moving):**
- :1314-1522:
  - the private traits SchemaUpdateClient and DescriptorSyncClient, and their impls for wendelon_client::Client;
  - DescriptorSyncMetrics, DescriptorSyncMetricSnapshot and the metrics impl.
- :2381-4435:
  - the descriptor sync flights (DescriptorSyncKey, DescriptorSyncOutcome, DescriptorSyncFlight, DescriptorSyncFlights, DescriptorSyncParticipant, DescriptorSyncOwner and its Drop);
  - WendelonCatalog, WendelonDescriptorRegistry and its 832-line impl, FinalizedDropCompletion and WendelonDescriptorState;
  - insert_wendelon_descriptor_locked, allocate_wendelon_table_id_locked, same_descriptor_identity and default_descriptor_sync_flights;
  - `impl WendelonCatalog` and `impl Catalog for WendelonCatalog` (33 Wendelon paths, the CTAS overrides included).
- :4468-4663:
  - canonical_table_ref and descriptor_sync_resource_exhausted;
  - the PD-CTAS constants (PD_CTAS_SEQUENCE_BASE, PD_CTAS_RENEW_EVERY, PD_CTAS_ADOPT_BOUND), the second `impl WendelonCatalog`, the pd_* helpers and PdAdopted;
  - map_ctas_saga_reject and descriptor_sync_admin_failed.
- :4671-4718: bump_next_wendelon_table_id and map_wendelon_admin_error.

canonical_table_ref, descriptor_sync_resource_exhausted, descriptor_sync_admin_failed and bump_next_wendelon_table_id have no Wendelon path, but only Wendelon-side code calls them.

**What stays core:**
- :35-1312: TableRef (from its derive at :35), the facts, TableBinding, the storage-fact mappers, the Catalog trait (with its 7 CTAS methods, which C2 moves), PdCtasRequest, PdCtasOutcome, CtasProvisionRequest and CtasProvisionOutcome;
- :1524-2379: DescriptorRefreshMetrics and MockCatalog, its CTAS methods and the ctas_sagas state included (C2's);
- :4437-4466: the From impl, wendelon_tenant_id, sorted_descriptors_for_tenant and table_name;
- :4665-4669 bump_next_table_id and :4720-4870, the row-identity and PBC helpers.

**Shared between core and the adapter** (each called by both sides; an item-level scan of the token use of every item):
- wendelon_tenant_id, sorted_descriptors_for_tenant, table_name and create_table_row_identity_policy, private today;
- TableRowIdentity::matches_create_identity (:67), private today, which the adapter calls at :4307 and :4363;
- descriptor_optimizer_facts_from_storage (:283), already pub(crate).

No moved code reads a private field or calls any other private method of a core type. No core item names a moving private item.

**The tests (:4872-7490):**
- 50 of its 62 tests use Wendelon-side items, as do 17 helpers and fakes: FakeDescriptorSyncClient, FakeSchemaUpdateClient and ScriptedPdClient with their impls, scripted_catalog, pd_request, decided, catalog_with_fake_client, descriptor_sync_accountant, expect_catalog_error, logical_descriptor and default_descriptor_with_identity.
- The other 12 tests are core.
- Four helpers are used by both sides:
  - descriptor (:7410), used by 20 adapter-side items and 12 core;
  - descriptor_with_identity (:7442);
  - descriptor_optimizer_facts (:7446);
  - named_descriptor_with_identity (:7466).

**Users of the moved names:**
- The six public items moved are WendelonCatalog, WendelonDescriptorRegistry, FinalizedDropCompletion, DescriptorSyncMetrics, DescriptorSyncMetricSnapshot and PD_CTAS_RENEW_EVERY. They are used through `crate::catalog::` or `toron::catalog::` by:
  - 6 src files: daemon.rs, wendelon_storage.rs, network/observability.rs, coordinator.rs, lib.rs's tests and binder/tests.rs;
  - 9 integration-test files: config_test, create_table_test, drop_table_test, logical_type_ddl_test, logical_type_definition_test, observability_listener_test, sql_listener_test, wendelon_storage_execution_test and its acceptance8 module;
  - 8 architecture files.
- The two client traits are private. Outside catalog.rs only tests name them, as text.

**Readers of catalog.rs's text** (`git grep` over every tests/ tree and toron/src):
- 59 read sites in 14 architecture files: descriptor_sync.rs 23, wendelon_catalog.rs 20, ddl_admin.rs 4, tenant_admission.rs 2, and one each in descriptor_invalidation.rs, row_identity.rs, logical_properties.rs and the local catalog_source() helpers of heavy_hitter.rs, join_cardinality.rs, nominal_type_identity.rs, optimizer.rs, range_distribution.rs, range_skew.rs and rune_frontend.rs.
- 12 path-list entries: cockpit.rs 2, join_order.rs 8, descriptor_invalidation.rs 1 (all already inside S's with_storage_adapter), and optimizer.rs:1087 (a bare array).
- 2 cross-crate or integration readers:
  - wendelon/tests/architecture_test.rs:7477. adr072 asserts `trait DescriptorSyncClient`, `Client::get_table_schema_descriptor` and `sync_descriptor_for_tenant`, all moving text.
  - drop_table_test.rs:616. Its needles are core (create_table_row_identity_policy), but its negative widens with the adapter.
- Not readers:
  - binder_decomposition.rs:385, the ADR176 git-status allowlist (clean in a sealed run);
  - core_boundary.rs's CORE_FILES;
  - core_invariants.rs:392, an architecture module name.
- No reader cuts catalog text at `#[cfg(test)]`, so C1 needs no production-only helper.
- The selecting helpers are:
  - wendelon_catalog_method_body (support.rs:79): split at `impl Catalog for WendelonCatalog`, then the first block;
  - brace_blocks_after_marker;
  - two different local source_block helpers: logical_properties.rs (split, then cut at `\n}\n`) and nominal_type_identity.rs (the first block).

## Decision
- **D1, the adapter file.**
  - New `src/wendelon_catalog.rs`, declared `pub mod wendelon_catalog;` in lib.rs before wendelon_evidence_store. It is not a core file.
  - It receives the four production blocks above in their current order, byte for byte, after its own `use` lines. Items that are adjacent in catalog.rs stay adjacent; blocks are separated by one blank line.
  - The `use` lines follow the code:
    - a name counts as used only where it appears bare: not after `::` or `.`, outside comments and string literals. A path-qualified `nilket_primitives::schema::TableOptimizerFacts` is no use of an import. Production imports count only production uses;
    - the adapter imports exactly the names its production code uses: the base imports it needs, and the core catalog items it calls, from `crate::catalog`;
    - core drops the 15 imports its remaining production code does not use: Client, ClientError, CtasSagaResponse, DropOperationId, LogicalTypeDefinition, Mutex, Notify, QueryBudget, SchemaGeneration, SchemaIntentId, SchemaUpdateReceipt, StorageError, TableSchemaUpdateRequest, TenantBudgetPolicy and TenantDescriptorSyncAccountant. LogicalTypeDefinition was already unused there: its one use (:1529) is path-qualified;
    - the remaining import lines keep their order and grouping.
  - Private items stay private.
- **D2, the old paths.**
  - catalog.rs gains `pub use crate::wendelon_catalog::{DescriptorSyncMetricSnapshot, DescriptorSyncMetrics, FinalizedDropCompletion, PD_CTAS_RENEW_EVERY, WendelonCatalog, WendelonDescriptorRegistry};`. Every current `crate::catalog::X` and `toron::catalog::X` path resolves unchanged, so no caller changes.
  - These are 6 declared rows (catalog.rs → wendelon_catalog.rs), the pattern of ADR 0754 D2. S4 places the re-export in toron's facade, and the rows leave with it.
  - The client traits get no shim.
  - tests/core_split_path_identity.rs gains catalog_adapter_items_are_one_item_at_both_paths. It asserts with `same_type!` that the five types are one type at both paths, and that PD_CTAS_RENEW_EVERY is equal at both.
- **D3, the shared core helpers and their S4 visibility.**
  - matches_create_identity, wendelon_tenant_id, sorted_descriptors_for_tenant, table_name and create_table_row_identity_policy become `pub(crate)`. They are the only visibility changes. The From impl stays in core.
  - At S4 catalog.rs moves to toron-core and wendelon_catalog.rs stays in toron. These five items and descriptor_optimizer_facts_from_storage then cross a crate boundary. S4 must make them reachable from toron, either `pub` in a `#[doc(hidden)]` module of toron-core or `pub` with `#[doc(hidden)]`. That choice is S4's.
  - The From impl needs nothing: TenantId is local to toron-core, so the impl is legal there.
- **D4, the tests.**
  - wendelon_catalog.rs gets `#[cfg(test)] mod tests`. It holds the 50 adapter tests and their 17 helpers and fakes, as five base blocks byte for byte (:4893-5558, :5593-5611, :5702-5721, :5773-6126, :6472-7489).
  - The last block carries byte-identical copies of the four shared helpers. Their originals stay in catalog.rs with the 12 core tests.
  - The module imports exactly what its tests and helpers name bare and do not reach through `super::*`. From `crate::catalog` that is DistinctCountFact, RangeDistributionBucket and TableOptimizerFacts (the adapter's production code names only the qualified nilket_primitives type). The move check lists those imports.
  - storage_wendelon_boundary/descriptor_invalidation.rs (118 lines) gains catalog_and_adapter_shared_test_helpers_stay_identical. It extracts each of the four helpers from both files and asserts equal text. Markers are full signatures where a shorter one is ambiguous: `fn descriptor() -> TableSchemaDescriptor`, because the registry has a `pub fn descriptor(`.
  - catalog.rs's test module keeps only the test imports its remaining code uses. No name its tests reached through `super::*` loses its production import.
- **D5, the readers.**
  - support.rs gains three items:
    - `toron_catalog_source()`: catalog.rs's text, then wendelon_catalog.rs's;
    - a CatalogSourceEntry trait for PathBuf and `&'static str`;
    - `with_wendelon_adapters(entries)`: the entries in order, with wendelon_storage.rs after storage.rs (through S's with_storage_adapter) and wendelon_catalog.rs after catalog.rs.
  - Each of the 61 read sites and 12 list entries is changed by one rule. The packet carries the site table.
    - **A read site** reads `toron_catalog_source()`. The local catalog_source() helpers change only their bodies, so their callers are unchanged. Positives still see the moved text, and negatives widen to the adapter.
    - **A list entry already inside with_storage_adapter** (11): the call becomes with_wendelon_adapters, which still expands storage.rs.
    - **A bare list** (optimizer.rs:1087): `for path in [` becomes `for path in with_wendelon_adapters([` and `] {` becomes `]) {`. After rustfmt this adds no line.
    - **The cross-crate site** (wendelon architecture_test.rs:7477) reads a local `toron_catalog_and_adapter_source()`, built on the file's read_workspace, as ADR 0754 did for storage.
    - **drop_table_test.rs:616** reads the two files, joined in the same order. It is an integration test, so it cannot reach support.rs.
  - Every changed architecture file keeps its line count or shrinks. The largest stay at join_order.rs 2,488, optimizer.rs 2,414 and nominal_type_identity.rs 2,320, all under ADR 077's 2,500.
- **D6, the crossing list.**
  - 79 rows leave (catalog.rs's 49 Wendelon-side production rows and all 30 test rows), and D2's 6 rows are added. Expected: 154 → 81.
  - catalog.rs keeps 9 production rows, all CTAS: CtasChain, CtasExpectedBinding, CtasIntentFingerprint, CtasOperationId, CtasSagaEntry, CtasSagaMutation, CtasSagaPhase, CtasTerminalCause and MATERIALIZATION_CERTIFICATE_MAX_BYTES. They come from the Catalog trait's CTAS signatures, the CTAS request and outcome types, and MockCatalog's CTAS state and methods. C2 removes them.
  - The new file is not core, so its imports are not rows.
- **D7, the record.** This ADR is the plan record (`plan: adr 0755 ...`). The implementation is one signed commit, `impl: adr 0755 ...`.

## Verification (C1's build packet, its own vote)
**On slim, before sealing** (each rehearsed on a scratch clone at 947e4c60):
- rustfmt --check; the commit subject checker.
- **Regeneration:** the source and test generators, applied to main and followed by rustfmt, reproduce every changed file of the implementation commit byte for byte.
- **A move check** (independent of the generators), with seven self-test controls:
  - the adapter holds the nine base blocks verbatim, once each and in base order. Outside them it holds only its listed imports and test-module header;
  - catalog.rs equals the base less the moved lines. The listed difference is the import changes, D2's re-export and D3's five `pub(crate)`;
  - each shared helper is once in each file, byte for byte;
  - lib.rs's difference is the one module line.
- **The crossing scan:**
  - main's scan equals the committed list (154);
  - the tip's scan equals the new list (81);
  - removed and added rows exactly as D6 says.
- **The reader classification:** every remaining text reference to `src/catalog.rs"` in a test or toron src file is classified (helper, adapter entry, list, D4 test, the two cross-crate pairs, the ADR176 allowlist); an unclassified one fails.
- **The change sets:**
  - Change sets are taken from the plan commit to the implementation tip, so the plan record is not counted.
  - Under toron/src: exactly catalog.rs, wendelon_catalog.rs (new) and lib.rs.
  - Under toron/tests: the reader files, support.rs, descriptor_invalidation.rs, core_split_path_identity.rs, drop_table_test.rs and core_boundary_crossings.tsv.
  - Outside toron: only wendelon/tests/architecture_test.rs.
- **A marker audit:**
  - every marker a guard locates in catalog text (block helpers modelled by their definitions, split chains, find/matches), compared base against tip;
  - at 947e4c60's rehearsal, 70 marker uses. 8 cut different text, and each is justified:
    - 7 then select a block that is byte-identical (the WendelonCatalog or MockCatalog method bodies);
    - storage_wendelon_boundary/wendelon_catalog.rs:219 (`pub trait Catalog` .. `#[derive(Default)]`) now ends at the trait's own close. The base cut also swept in the two client traits. The tip cut is a prefix of the base cut. Its positive (`async fn drop_table`) holds, and its six negatives are absent in both.
- **The needle audit (ADR 0753's r2 method):**
  - catalog.rs and wendelon_catalog.rs are judged as one text;
  - at the rehearsal, 3 literal pairs flip, absent to present, and none is a catalog reader:
    - scheduler_dispatch.rs `use arrow::datatypes::SchemaRef;` reads the partition store;
    - scalar_functions.rs `pub(crate) fn matches` reads similar_to.rs;
    - wendelon `pub use ` is a line rule over wendelon's mod.rs manifests.
- **Whole-tree guards:**
  - no moved code reads a private field or private method of a core type;
  - no `pub(super)`, `pub(in ..)` or feature gate is in the moved code;
  - **an import audit**, independent of the generators. For each file, separately for production code and for `mod tests`, every imported name has a bare use in that scope. Every bare use of a name the base catalog.rs defined or imported resolves in its scope: tests may also reach it through `super::*`. At the rehearsal it reports 0 findings. Run against r1's tree as a control, it reports r1's 5 unused imports;
  - the one intra-doc link moved (`[`Catalog::complete_table_drop`]`) resolves through the adapter's Catalog import.
- **The Product CI dry run** (expected: nilket only).

**On bigfoot (the packet):** S's packet structure:
- seal, pins, signatures and the history checker;
- `cargo metadata --locked` with the stale-lock control; fmt;
- Clippy at main and at the tip, compared exactly. The base's four wendelon rows are in files C1 does not change;
- the S0 capture rerun into an empty root;
- the default and feature-matrix cargo checks;
- the nilket lane with an empty allowlist. Its 168 named required tests each pass exactly once:
  - every test whose code D5 changed, or which calls a changed local helper (103 architecture tests, among them core_boundary's two and ADR 077's ceiling);
  - the 12 core catalog tests and the 50 moved tests at `wendelon_catalog::tests::`;
  - the D2 pin, drop_table_test's reader and wendelon's adr072_no_toron_descriptor_sync_stub.

## Out of scope
- **The CTAS methods, their request and outcome types, and MockCatalog's CTAS state:** C2 (ADR 0756), after its diagnostic probe.
- **The audit split:** A.
- **Moving D2's re-export and D3's S4 visibility:** S4.
- **binder/tests.rs's WendelonCatalog use** (a core test that reaches the adapter through D2's re-export): S3-III, before S4 moves binder/.
