# ADR 0756: Move the CTAS catalog capability out of the core catalog module

This is step S3-II-C2 of ADR 0748 (R0, toron-core), planned on main 8558de49 (S3-II-C1, ADR 0755, pushed).

**Approval:**
- C's scope was settled 3/3 by Claude, Codex and Gemini (C-Q1 to C-Q4). For C2 it says:
  - the CTAS methods move onto a `CtasCatalog: Catalog` extension trait;
  - CtasCatalog and the four CTAS request/outcome types keep their catalog paths through re-exports, as declared crossing rows pinned in core_split_path_identity.rs, with no caller repoint (C-Q2);
  - MockCatalog's CTAS state becomes opaque state under its one RwLock (C-Q3), reached through lock-scoped read/write hooks that expose MockCatalogInner's core state together with the slot. Absent is distinct from wrong type: wrong type is an error, never a reset. The slot is shared across scoped views and keeps tenant keys. The hook's S4 cross-crate visibility is stated, and pins cover same-operation-id/different-tenant and provisional->published visibility through both views;
  - every CTAS override is preserved, and scoped_ctas mirrors scoped with no blanket return-self default (C-Q4). The constructor API delta is recorded apart from import paths.
- C-Q4's separately voted diagnostic ran 3/3 (packet toron-core-r0-c2diag-r3, 555b7437; receipt f0d854c7). Its readout stood 3/3, with corrections from both reviewers that are folded in below.

This plan was revised on review. r2 (Codex):
- five lock sites, not four: descriptor_for_ctas_binding's :2019 is added;
- Default's initializer;
- slot restoration on a failing closure, with a fourth pin;
- the two coordinator fields;
- what the 43 as_ref occurrences are;
- toron lib.rs in D8;
- per-target status checks in both modes.

It was revised a second time (r3, Gemini):
- D10, the source readers: the aggregation helpers cover ctas_catalog.rs, and the two `.scoped(` needles follow D5;
- the readers' context;
- the reader classification, marker and needle audits, and the change sets.

This plan needs its own 3/3. C2's build packet gets its own vote.

## Context
Every fact below was read at 8558de49 unless it names the diagnostic's receipt.

**catalog.rs** is 2,936 lines and holds 15 of the 81 rows in core_boundary_crossings.tsv:
- 9 production rows rooted at wendelon_client: CtasChain, CtasExpectedBinding, CtasIntentFingerprint, CtasOperationId, CtasSagaEntry, CtasSagaMutation, CtasSagaPhase, CtasTerminalCause and MATERIALIZATION_CERTIFICATE_MAX_BYTES;
- the 6 rows declared for ADR 0755's re-exports.

Every one of the 9 comes from the CTAS code:
- the four types PdCtasRequest, PdCtasOutcome, CtasProvisionRequest and CtasProvisionOutcome (:1125-1172);
- the seven CTAS methods of `trait Catalog` (:1174) with their default bodies (:1211-1272): provision_ctas, mutate_ctas_saga, resolve_ctas_saga, resolve_pd_ctas, run_pd_ctas, resolve_ctas_object and descriptor_for_ctas_binding;
- MockCatalog's five CTAS overrides in `impl Catalog for MockCatalog` (:1556): provision_ctas :1665, mutate_ctas_saga :1769, resolve_ctas_saga :1976, resolve_ctas_object :1989, descriptor_for_ctas_binding :2015. provision_ctas holds the one use of MATERIALIZATION_CERTIFICATE_MAX_BYTES (:1671);
- `MockCatalogInner.ctas_sagas: HashMap<(TenantId, CtasOperationId), CtasSagaEntry>` (:1365).

**MockCatalogInner** (:1354) is the only state behind MockCatalog's one `Arc<RwLock<_>>`. Field by field, as read in the source:
- ctas_sagas is the only field typed with wendelon_client names. The CTAS methods are its only users: provision_ctas, mutate_ctas_saga and resolve_ctas_saga.
- The CTAS methods also read and write fields that core uses: by_ref, by_id, descriptors, provisional, next_table_id and logical_types.
- materialization_certificates is written by mutate_ctas_saga and read by core's materialization_certificate (:1403), drop_table and complete_table_drop. It holds `TableObjectId` (nilket_primitives) and `Vec<u8>`, so no crossing.

**The diagnostic** (receipt toron-core-r0-c2diag-r3-run1):
- Pass 1 was the trait split alone. It failed only in coordinator.rs, with 30 errors: CTAS methods called on a `dyn Catalog` receiver.
- Pass 2 retyped coordinator.rs's production code and daemon.rs's coordinator binding to CtasCatalog. The toron library then checked clean, and an `Arc<dyn CtasCatalog>` -> `Arc<dyn Catalog>` upcast compiled in it. There are 43 production `catalog.as_ref()` occurrences in coordinator.rs. Those that pass into `&dyn Catalog` binder functions, such as binder.rs:308, are reference upcasts, and they compile too. Not all 43 are binder upcasts: :1205 passes to execute_catalog_plan, for example.
- What pass 2 still exposed, in default mode and the C1 feature matrix:
  - 23 E0407: the 23 CTAS overrides in integration-test `impl Catalog` blocks (ctas_parent_decisions_test 3, ctas_test 15, sql_listener_test 5);
  - 33/34 E0599 on concrete receivers without the trait in scope (ctas_test 27; sql_listener_test 6, or 7 in the matrix);
  - 17/18 E0277: Catalog-only test types given to a coordinator constructor;
  - 11 E0308: an erased `Arc<dyn Catalog>` given to one.
- toron-tpch's library failed at :10726, so its 3 bins and 7 tests were not built. Coverage of those targets is still owed.

**The test catalogs that reach a coordinator** (E0277 directly, or behind E0308):

| Type | File | scoped body | CTAS overrides |
|---|---|---|---|
| RefreshingCatalog | src/coordinator.rs :7932, cfg(test) | `self` | none |
| PdCatalog | tests/ctas_parent_decisions_test.rs :104 | `self` | 3 |
| HidesTargetOnFirstResolve | tests/ctas_test.rs :1626 | `self` | 5 |
| RacingCatalog | tests/ctas_test.rs :1735 | `self` | 5 |
| ExpiredLeaseCatalog | tests/ctas_test.rs :2092 | `self` | 5 |
| PublicationRace | tests/sql_listener_test.rs :1861 | `self` | 5 |
| RefreshingTableDescriptorCatalog | tests/logical_type_ddl_test.rs :5035 | a new Self with the given tenant | none |

RefreshingLogicalTypeCatalog (logical_type_ddl_test.rs :5223) never reaches a coordinator and stays Catalog-only.

**Erased holders on a path into a coordinator constructor:**
- **logical_type_ddl_test.rs:** nine bindings. Eight erase an `Arc<RefreshingTableDescriptorCatalog>`, at :3697, :3738, :3819, :3888, :4031, :4058, :4155 and :4372. The ninth erases an `Arc<MockCatalog>` (:4426).
- **toron src/lib.rs, cfg(test):** the fixtures SkewedJoinFixture (:4025), MultiKeyGroupTopKFixture (:4188) and RangeSkewJoinFixture (:4804), and the helpers run_local_join_query_with_catalog_config (:5480), run_distributed_join_query_with_catalog_config (:5495), run_distributed_join_query_with_catalog_config_and_budget (:5527), run_distributed_join_query_with_catalog_config_budget_storage_and_replay_signal (:5603) and run_distributed_attempts_with_replay_signal (:5675). Each takes or holds `Arc<dyn Catalog>`. The diagnostic observed the use site :5582.
- **toron-tpch src/lib.rs, production:** the three builders build_execution_census_coordinator (:10661), ..._with_placement (:10683) and ..._with_placement_and_registry (:10705), each with a `catalog: Arc<dyn Catalog>` parameter. They are fed by three bindings that erase an owned MockCatalog: the timing-atlas setup_cell (:6010), the placement A/B setup_cell (:6391) and run_execution_census_input (:11281).
- **toron daemon.rs:274**, production: `coordinator_catalog: Arc<dyn crate::catalog::Catalog>`.

toron-tpch's bins, tests and benches name none of `dyn Catalog`, a CTAS method, or a coordinator constructor. The one textual match is toron-tpch/tests/architecture.rs:355, which counts `DistributedQueryCoordinator::new(` in the library's text; this ADR leaves that count unchanged. No other crate names `dyn Catalog` or a coordinator constructor.

**Coordinator constructors taking a catalog** (coordinator.rs):
- DistributedQueryCoordinator: new :335, with_context :357, with_writer :380, with_writer_and_deleter :404, with_writer_deleter_and_admin :434, with_context_writer_and_deleter :460 and with_context_writer_deleter_and_admin :486;
- QueryCoordinator: new :4427, with_writer :4439, with_writer_and_deleter :4455 and with_writer_deleter_and_admin :4483.
There are 130 constructor call sites in 22 .rs files (the diagnostic's inventory).

**Readers of the changed text** (`git grep` over every tests/ tree, with per-file pathspecs):
- **Catalog text:**
  - since ADR 0755, the architecture guards read catalog.rs through support.rs's toron_catalog_source() (catalog.rs, then wendelon_catalog.rs) or with_wendelon_adapters (via CatalogSourceEntry, which inserts wendelon_catalog.rs after catalog.rs);
  - wendelon/tests/architecture_test.rs reads through its toron_catalog_and_adapter_source() (:6942);
  - drop_table_test.rs:616 joins catalog.rs and wendelon_catalog.rs itself.
- **Not catalog readers:** descriptor_invalidation.rs:121 compares test helpers that stay in catalog.rs's test module, binder_decomposition.rs:385 is the ADR176 git-status allowlist, and core_boundary.rs has CORE_FILES.
- **Guards that split the catalog text:** they split at `impl Catalog for MockCatalog` or `impl Catalog for WendelonCatalog` (wendelon_catalog.rs :57, :82, :167, :189; nominal_type_identity.rs :1227, :1262, :1268, :2198; support.rs:79's wendelon_catalog_method_body), then select the first block of a non-CTAS method (create_table, create_table_with_outcome, drop_table, complete_table_drop, resolve_table, resolve_table_id, resolve_durable_logical_type_by_name, refreshed_table_schema_descriptors, scoped). No architecture guard selects or names a moved CTAS method body, `ctas_sagas`, or one of the four types in catalog text. ring_placement.rs:297, ddl_admin.rs :514 and :1252, and wendelon_catalog.rs :259 and :698 find `provision_ctas` in coordinator text, which keeps its calls.
- **Coordinator needles that D5 changes** (Gemini, r3): tenant_admission.rs:159 (adr049_coordinator_scopes_catalog_before_binding) finds `Arc::clone(&self.catalog).scoped(context.tenant_id)`, and ddl_admin.rs:221 asserts it is present. ddl_admin.rs:205's prefix `let catalog = Arc::clone(&self.catalog).scoped` still matches after D5. No architecture guard names `dyn Catalog`.
- The architecture modules are under core_invariants.rs:348's 2,500-line ceiling: support.rs 795, tenant_admission.rs 357, ddl_admin.rs 1,492. wendelon/tests/architecture_test.rs (13,655) is not an architecture module of toron.

## Decision
- **D1, the CTAS module.**
  - New `src/ctas_catalog.rs`, declared `pub mod ctas_catalog;` in lib.rs after `pub mod coordinator;`. It is not a core file (core_crossings.py's CORE_FILES).
  - It receives, byte for byte and in their current order:
    - the four types (:1125-1172);
    - the seven CTAS methods with their docs and default bodies, as `#[async_trait::async_trait] pub trait CtasCatalog: Catalog`. Its one new item is the required `fn scoped_ctas(self: Arc<Self>, tenant_id: TenantId) -> Arc<dyn CtasCatalog>;`, which has no default.
  - It also receives MockCatalog's CTAS capability:
    - `pub(crate) struct MockCtasSagas(HashMap<(TenantId, CtasOperationId), CtasSagaEntry>)` with Default;
    - `impl CtasCatalog for MockCatalog`, holding the five overrides. Their bodies change only in how state is reached: `inner.ctas_sagas` becomes the slot reached through D3's hooks, and the other fields are reached through the hook's core-state reference. Every other line is unchanged. The implementation's site log records each changed line;
    - a scoped_ctas that mirrors MockCatalog's scoped. MockCatalog's fields are private to catalog.rs, so catalog.rs gains `pub(crate) fn with_tenant(&self, tenant_id: TenantId) -> MockCatalog`. It builds the same three fields scoped builds (tenant_id, a clone of inner's Arc, a clone of descriptor_refresh_metrics' Arc), and scoped_ctas is `Arc::new(self.with_tenant(tenant_id))`. scoped itself stays byte for byte.
  - Its `use` lines follow C1's bare-use rule, counted separately for production and tests.
- **D2, the old paths.**
  - catalog.rs gains `pub use crate::ctas_catalog::{CtasCatalog, CtasProvisionOutcome, CtasProvisionRequest, PdCtasOutcome, PdCtasRequest};`. Every `crate::catalog::X` and `toron::catalog::X` path resolves unchanged. These are 5 declared rows (catalog.rs -> ctas_catalog.rs), the pattern of ADR 0755 D2. S4 places the re-export in toron's facade, and the rows leave with it.
  - catalog.rs drops `use wendelon_client::{...}`. Its 9 wendelon_client rows leave the crossings file: 81 - 9 + 5 = 77 rows.
  - tests/core_split_path_identity.rs gains ctas_catalog_items_are_one_item_at_both_paths. With `same_type!` it asserts that the four types, and `dyn CtasCatalog`, are one type at both paths.
- **D3, MockCatalog's slot (C-Q3).**
  - MockCatalogInner's `ctas_sagas` is replaced by a private `extension: Option<Box<dyn Any + Send + Sync>>`.
  - The fields the CTAS impl uses become `pub(crate)`: by_ref, by_id, descriptors, provisional, materialization_certificates, logical_types and next_table_id. The struct becomes `pub(crate)`. MockCatalog gains `pub(crate) fn tenant_id(&self) -> TenantId`.
  - Two hooks on MockCatalog, each holding the one RwLock for exactly the closure's run:
    - `with_extension_mut::<S: Any + Send + Sync + Default, R>(&self, f: impl FnOnce(&mut MockCatalogInner, &mut S) -> R) -> Result<R, CatalogError>` takes the write lock.
      - The slot is taken out for the closure's run and put back before the lock is released, on every path. That includes a closure whose result is an `Err`: nothing between the take and the restore returns early (r2, Codex). The slot is private to catalog.rs, so the closure cannot reach it through the core-state reference.
      - Absent: `S::default()` is created and kept.
      - Holding another type: the call returns `CatalogError::AdminFailed { message: "MockCatalog extension slot holds another type" }`. The slot is put back untouched, never reset.
    - `with_extension::<S: Any + Send + Sync, R>(&self, f: impl FnOnce(&MockCatalogInner, Option<&S>) -> R) -> Result<R, CatalogError>` takes the read lock. Absent gives `None`; holding another type is the same error.
  - Scoped views share `inner`, so they share the slot. The map's keys keep the tenant.
  - S4 visibility: at S4 catalog.rs moves to toron-core and ctas_catalog.rs stays in toron. The two hooks, tenant_id, with_tenant, create_table_descriptor, wendelon_tenant_id, MockCatalogInner and its seven listed fields then cross a crate boundary, and S4 must make them reachable from toron (`pub` with `#[doc(hidden)]`, or `pub` in a `#[doc(hidden)]` module). That choice is S4's.
  - Core helpers the moved impl calls stay in core. create_table_descriptor (:2221, private) becomes `pub(crate)`. wendelon_tenant_id is already `pub(crate)` (ADR 0755), and TableBinding::from_descriptor_with_logical_types and LogicalTypeResolver are `pub`. create_table_descriptor and wendelon_tenant_id are listed for S4 with the hooks and with_tenant.
  - The moved bodies have five `self.inner` lock sites (r2, Codex), and each becomes a logged rewrite onto a hook:
    - provision_ctas (:1669) and mutate_ctas_saga (:1774) take the write hook;
    - resolve_ctas_saga (:1980) takes the read hook and reads the slot;
    - resolve_ctas_object (:1993) and descriptor_for_ctas_binding (:2019) take the read hook and ignore the slot. Their lookup keys and their TableNotFound errors are unchanged.
  - MockCatalogInner's Default (:1389) initializes `extension: None` where it initialized `ctas_sagas: HashMap::new()`.
  - These are D3's only visibility changes: MockCatalogInner and its seven fields, tenant_id, with_tenant, the two hooks, and create_table_descriptor.
- **D4, WendelonCatalog.** Its seven CTAS overrides move from `impl Catalog for WendelonCatalog` to `impl CtasCatalog for WendelonCatalog` in wendelon_catalog.rs, byte for byte. Its scoped_ctas mirrors its scoped body.
- **D5, the coordinator: the constructor API delta.** This is the diagnostic's pass 2, measured clean for the toron library.
  - coordinator.rs's production code, everything before its first test module (`#[cfg(test)] #[path = "coordinator_adr629_tests.rs"]`, :4839), changes in two ways:
    - each of its 32 `dyn Catalog` lines becomes `dyn CtasCatalog`;
    - its 9 `.scoped(` producers become `.scoped_ctas(`, at :672, :878, :896, :1007, :1179, :1366, :4522, :4561 and :4724.
  - So the two struct fields, DistributedQueryCoordinator's (:292) and QueryCoordinator's (:4417), and the eleven constructors above take or hold `Arc<dyn CtasCatalog>`, and the helpers take `&dyn CtasCatalog`.
  - daemon.rs:274's binding becomes `Arc<dyn crate::catalog::CtasCatalog>`.
  - These are the constructor API changes. Import-path changes are recorded separately in D8.
  - Narrowing read-only helpers back to `&dyn Catalog` (the upcast compiles) is out of scope.
- **D6, the test catalogs.**
  - Each of the seven types above gains `impl CtasCatalog`:
    - its CTAS overrides move from its `impl Catalog` byte for byte (23 in all);
    - its `scoped_ctas` mirrors its `scoped` body: `self` for six types, and for RefreshingTableDescriptorCatalog the same new Self with the given tenant.
  - The two types with no overrides take the trait's defaults.
  - RefreshingLogicalTypeCatalog is unchanged.
- **D7, the erased holders.**
  - Every `Arc<dyn Catalog>` binding, field or parameter on a path into a coordinator constructor becomes `Arc<dyn CtasCatalog>`. These are:
    - the nine logical_type_ddl_test.rs bindings;
    - toron src/lib.rs's three fixtures and five helpers above;
    - toron-tpch's three builders and three bindings;
    - daemon.rs:274 (D5).
  - Where such a value also feeds a `Catalog`-only parameter, the Arc upcast does the conversion and the parameter stays as it is.
  - The implementation's site log records every retyped line. Any further hop that the build exposes is retyped the same way and logged.
- **D8, imports.** `CtasCatalog` is imported where a CTAS method is called on a concrete receiver, or where an `impl CtasCatalog` is written. That covers ctas_test.rs, sql_listener_test.rs, ctas_parent_decisions_test.rs, logical_type_ddl_test.rs, coordinator.rs (production and its test module), wendelon_catalog.rs, toron src/lib.rs's cfg(test) module (for D7's fixtures and helpers, unless they spell the path in full) and toron-tpch's lib.rs. These files are recorded separately from D5's API delta.
- **D9, the pins (C-Q3).** ctas_catalog.rs gets `#[cfg(test)] mod tests`:
  - same_operation_id_in_two_tenants_is_two_sagas: one MockCatalog with views scoped to tenants 1 and 2. The same CtasOperationId is provisioned in each, and each view's resolve_ctas_saga returns its own entry. A transition in one view leaves the other's entry unchanged;
  - provisional_table_is_published_to_both_views: after provision_ctas, resolve_table through both the `scoped` (Catalog) view and the `scoped_ctas` view of that tenant is TableNotFound. After the saga's publish transition, both views resolve the same binding;
  - extension_slot_absent_and_wrong_type: on a fresh MockCatalog, a read hook gives `None`. Once a slot of another type is installed, both hooks return the error, and the installed value survives both calls;
  - rejected_transition_keeps_the_saga (r2, Codex): after a provision, a mutate_ctas_saga that MockCatalog rejects returns its error, and resolve_ctas_saga then returns the original entry unchanged. That pins the slot's restoration when the closure fails.

- **D10, the readers** (Gemini, r3). ADR 0755 D5's rule, extended to the third file:
  - support.rs's toron_catalog_source() appends ctas_catalog.rs after wendelon_catalog.rs.
  - CatalogSourceEntry inserts ctas_catalog.rs after wendelon_catalog.rs, for PathBuf and `&'static str`, so with_wendelon_adapters expands catalog.rs to all three files.
  - wendelon/tests/architecture_test.rs's toron_catalog_and_adapter_source() appends crates/toron/src/ctas_catalog.rs.
  - drop_table_test.rs:616 joins the three files in that order.
  - Guards over the catalog text therefore keep scanning the moved code: positives still see it and negatives cover it. Their doc comments name ADR 0756.
  - Because ctas_catalog.rs comes last, every first-match selection above stays in catalog.rs or wendelon_catalog.rs.
  - tenant_admission.rs:159 and ddl_admin.rs:221 change `.scoped(context.tenant_id)` to `.scoped_ctas(context.tenant_id)`. Their ordering assertions are unchanged.
  - No other guard changes. Every changed toron architecture file stays under 2,500 lines.

## Verification (C2's build packet, its own vote)
**On slim, before sealing** (each rehearsed on a scratch clone at 8558de49):
- generators that apply D1-D8 to main's tree reproduce, after rustfmt, every changed .rs file byte for byte, with a site log;
- a move check, independent of the generators: the moved blocks verbatim in their new files and absent from their old ones, and every changed line outside them in the site log;
- the import audit (C1's rule), with its control;
- the reader classification (C1's): every text reference to `src/catalog.rs"` or `src/coordinator.rs"` in a test or in toron/src is classified, and an unclassified one fails;
- the marker audit (C1's): every marker a guard locates in catalog or coordinator text, base against tip. Each one that cuts different text is justified in the packet (a byte-identical selected block, or a prefix with its assertions shown to hold);
- the needle audit (ADR 0753's r2 method): catalog.rs, wendelon_catalog.rs and ctas_catalog.rs are judged as one text, and coordinator.rs alone. Every literal that flips between base and tip is listed. The only allowed flips are D10's two `.scoped_ctas(` needles;
- the change sets, from the plan commit to the implementation tip:
  - under toron/src: catalog.rs, ctas_catalog.rs (new), wendelon_catalog.rs, coordinator.rs, daemon.rs and lib.rs;
  - under toron/tests: support.rs, tenant_admission.rs, ddl_admin.rs, drop_table_test.rs, core_split_path_identity.rs, core_boundary_crossings.tsv, and D6/D8's test files;
  - outside toron: toron-tpch/src/lib.rs and wendelon/tests/architecture_test.rs.
  - Any other file fails, unless each of its changed lines is a D7 hop in the site log;
- core_crossings.py: main equals its committed list (81), the final commit equals the expected list (77), 9 rows removed and D2's 5 added.

**On bigfoot (the packet):** the structure of S's and C1's packets.
- Clippy at main and at the final commit, compared exactly.
- The diagnostic check, default and feature matrix:
  - default must be clean;
  - the matrix's only error must be the pinned pre-existing toron-tpch E0063, observed. That proves toron-tpch's bins were reached.
  - In both modes, every workspace target's status is checked as specified (r2, Codex; E0063 alone witnesses only its own bin). Every target has an artifact, except toron-tpch's bin toron-tpch in the matrix, whose status is error from the pinned E0063. no-build-evidence must be 0, and feature-gated may hold only what main's default mode gates (s7-measure).
  - The diagnostic's static inventory, regenerated at the final commit, must have each call, constructor and override row reached with no diagnostic, in both modes.
- The nilket lane judged with an empty allowlist, and every required test, including D9's four pins and D2's path-identity test, reported ok exactly once.

## Out of scope
- Narrowing the coordinator's read-only helpers to `&dyn Catalog`.
- Moving CTAS callers off the catalog paths (C-Q2: no repoint).
- S3-II-A.
- S4's crate split and its visibility choices.
