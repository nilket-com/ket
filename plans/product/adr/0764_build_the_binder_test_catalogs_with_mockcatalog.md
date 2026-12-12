# ADR 0764: Build the binder test catalogs with MockCatalog

This is step S3-III-F0b of ADR 0748 (R0, toron-core), planned on F0a's final commit c9d31f61 (ADR 0763, whose build packet is running). If F0a changes before it lands, this plan is rebased onto it.

**Approval:**
- The F probe split F into F0a (ADR 0763), F0b (this ADR) and F1 (ADR 0765), 3/3.
- F0b's probe was reviewed in two rounds.
  - Round 1 (Codex 47501, Gemini 47503) asked for four changes:
    - the crossings list stays as it is;
    - the terminal builder is named correctly;
    - the builders and the differential share one construction path;
    - the differential's fixtures stay within the adapter.
  - Round 2: Gemini 47519 said YES. Codex 47516 said YES with one change: the new constructor is a declared API change, so this ADR amends ADR 0748, as ADR 0762 D4 did.
- This plan, including that amendment, needs its own 3/3, and its build packet gets its own vote.

## Context
**The edge the guard cannot see (GAP2).**
- binder/tests.rs is core: binder/ is in CORE_DIRS, and binder.rs mounts the file under `#[cfg(test)]`. It imports `WendelonCatalog`, the adapter's catalog, through `crate::catalog`.
- catalog.rs is core and re-exports `WendelonCatalog` from wendelon_catalog.rs. That re-export is a listed crossing.
- The use in binder/tests.rs resolves to catalog.rs, a core file, so neither the guard nor the packet scanner reports it. At c9d31f61, core_boundary_crossings.tsv has 24 rows and none is in binder/tests.rs.
- In S4, binder/tests.rs moves to toron-core, where `WendelonCatalog` does not exist.

**What binder/tests.rs does with it.**
- `WendelonCatalog` appears 13 times: once in the import, and as the return type of 11 builders (`descriptor_sidecar_join_catalog` and its 10 `_with_*` variants, binder/tests.rs:20799-21016).
- All 11 builders end in `descriptor_sidecar_join_catalog_with_customers_schema_ndv_range_distributions_and_heavy_hitters` (:20997). It calls `WendelonCatalog::from_descriptors_with_optimizer_facts` with two tables: TableId(1) orders, whose facts are optional, and TableId(2) customers, whose facts are always present.
- 105 tests call the builders, from 116 lines. Each passes the catalog only as `&catalog` to a `&dyn Catalog` parameter (`bind`, `bind_with_trace` and `bind_filtered_customers*`). None calls a method only `WendelonCatalog` has.

**Why MockCatalog gives the same catalog** (read from source at c9d31f61, for these fixtures: two distinct tables, no descriptor-sync client):
- **Tenant.** Both constructors give tenant 1.
- **Bindings.**
  - The adapter builds each binding with `TableBinding::from_descriptor_with_logical_types_and_optimizer_facts`. That sets `optimizer_facts` to `facts.for_descriptor(descriptor)`, or to the default when there are no facts (catalog.rs:972).
  - MockCatalog's `register_descriptor` builds the binding with the same function and no facts (catalog.rs:934). Seeding `facts.for_descriptor(descriptor)` afterwards gives the same value.
  - Both use the same logical-type resolver.
  - Both register the qualified name (namespace and table), the unqualified name, the table id and the descriptor.
- **Lookups.**
  - `resolve_table`: a miss is `TableNotFound { table_name(table) }` on both. Without a client, the adapter's `resolve_table_after_local_miss` returns exactly that (wendelon_catalog.rs:1466).
  - `resolve_table_id`: a miss is `TableNotFound { "{table:?}" }` on both.
  - `resolve_table_local`: the adapter reads its registry, and MockCatalog's trait default calls the same lookup.
  - Without a client, the logical-type registry, `refreshed_logical_type_registry`, `resolve_durable_logical_type_by_name` and `refreshed_table_schema_descriptors` give the same results on both. The last gives `sorted_descriptors_for_tenant` over the tenant's descriptors.
- **Where they differ.** The adapter's registry rejects a repeated qualified name or table id, and keeps the first table registered under an unqualified name. MockCatalog replaces the earlier entry. These fixtures register two distinct tables, so the difference cannot arise.

## Decision
- **D1. MockCatalog gains a fixture constructor.** catalog.rs adds one associated fn, directly after `MockCatalog::new`:
  ```rust
  pub fn from_descriptors_with_optimizer_facts(
  	descriptors: impl IntoIterator<Item = (TableId, TableSchemaDescriptor, Option<DescriptorOptimizerFacts>)>,
  ) -> Result<Self, CatalogError>
  ```
  - For each table it calls `register_descriptor`, then `seed_optimizer_facts_for_table_id` with `facts.map(|f| f.for_descriptor(&descriptor)).unwrap_or_default()`.
  - Its doc comment states its semantics: tenant 1; each table registered under its qualified and its unqualified name; facts seeded only when their schema generation and fingerprint match the descriptor's, otherwise left at the default; equivalent to the adapter's constructor only for distinct tables; a repeated name or id replaces the earlier entry.
  - MockCatalog is already public and outside any `#[cfg(test)]`. toron-tpch, three of toron's benches and 36 files under toron/tests use it, and its seeding API is public.
- **D2. binder/tests.rs.**
  - `WendelonCatalog` leaves its `crate::catalog` import.
  - The 11 builders keep their names and bodies and return `MockCatalog`.
  - The terminal builder calls `MockCatalog::from_descriptors_with_optimizer_facts` with the same tuples and the same `.expect`.
  - rustfmt then joins one builder signature onto a single line (`descriptor_sidecar_join_catalog_with_customer_timestamp_range`), since it now fits.
  - Nothing else in the file changes.
- **D3. The adapter's differential test.** wendelon_catalog.rs's `#[cfg(test)] mod tests` gains `mock_fixture_catalog_matches_the_adapter_catalog`, a tokio test.
  - Its fixtures are its own: two descriptor builders in the module, `differential_descriptor` and `differential_facts`, which use only public types. No `#[cfg(test)]` item crosses modules, so S4's handoff H1 (adapter-test-support) needs no change.
  - It builds orders (3 columns) and customers (4 columns), and asserts that their physical descriptor fingerprints differ.
  - The customers facts are always present: byte bound 4096, row bound 64, NDV 5 on column 2. The orders facts take four cases:
    - none;
    - the same values, matching the descriptor;
    - those values with `schema_generation + 1`, and nothing else changed;
    - those values with customers' fingerprint, and nothing else changed.
  - In each case it builds `WendelonCatalog::from_descriptors_with_optimizer_facts` and D1's constructor from the same inputs. For both tables it requires, field by field, equal bindings from `resolve_table` and `resolve_table_local` (each by qualified and unqualified name) and from `resolve_table_id`. The fields are `local_table_id`, `table`, `schema_generation`, `fingerprint`, `schema`, `row_identity`, `pbc_eligible_columns`, `primary_key_columns`, `optimizer_facts` and `unique_key_proofs()`. TableBinding derives only Clone, so it cannot be compared whole.
  - It requires the concrete facts to survive where they match (the orders facts in the matching case, the customers facts in every case), and the orders facts to be the default in the other three cases.
  - It requires equal misses (their Debug forms) for:
    - a missing name, through `resolve_table` and through `resolve_table_local`;
    - a missing table id;
    - a missing durable logical type.
  - It requires equal logical-type registries, plain and refreshed, and an equal 2-descriptor snapshot.
- **D4. The pin until F1.** core_boundary.rs gains `binder_tests_name_no_adapter_catalog`.
  - It requires src/binder/tests.rs not to contain `WendelonCatalog`.
  - Its control prepends a `use crate::catalog::WendelonCatalog;` line, which must be caught.
  - F1 (ADR 0765) replaces it with its facade-use rule.
- **D5. The crossings list is unchanged** (24 -> 24, byte-identical). The binder/tests.rs edge was never a row, and catalog.rs's re-export of `WendelonCatalog` stays: it is F1's facade.
- **D6. The API change, and the amendment to ADR 0748.**
  - toron's public API gains one associated fn, `toron::catalog::MockCatalog::from_descriptors_with_optimizer_facts`. The change is additive: no path is renamed and no signature changes.
  - `#[doc(hidden)]` is not used, because it would still leave the fn public and callable.

  **Amendment to ADR 0748.** The vote on this ADR approves this change to ADR 0748, as ADR 0762's vote did for its delta. ADR 0748's text is not edited:
  - **:7 and :378** ("one declared change to the public Rust API"; out of scope: "any API change beyond the declared StorageError payload delta") gain a third declared delta: the D1 constructor.

## S4 handoff
- MockCatalog moves to toron-core with catalog.rs, and the D1 constructor moves with it.
- binder/tests.rs then builds its catalogs with no adapter type.
- The differential stays in toron's wendelon_catalog.rs and reaches MockCatalog as a public item of toron-core, re-exported at `toron::catalog::MockCatalog`.

## Verification
F0b's build packet runs F0a's gate. These checks are specific to F0b:
- **The change set:** this record and the 4 files above. No fixture changes, and no file outside toron changes.
- **A static check (check_f0b.py), independent of the generator.** It requires:
  - binder/tests.rs equal to F0a's with exactly D2's 13 replacements and the one rustfmt join, and no `WendelonCatalog` left in it;
  - catalog.rs with exactly D1's block added after `MockCatalog::new`;
  - wendelon_catalog.rs with exactly D3's import change and D3's additions to its test module;
  - core_boundary.rs with exactly D4's test added.

  Its controls must fail:
  - a builder still returning `WendelonCatalog`;
  - D1's constructor with one changed token;
  - the differential with a case removed;
  - D4's test missing.
- **Regeneration:** the generator on F0a's tree, then rustfmt, gives the final files byte for byte.
- **The test-code audit, the reference search and a text-predicate scan,** workspace-wide.
  - The audit is T2's tool, with F0b's classifier notes.
  - The search covers `WendelonCatalog`, `MockCatalog`, `from_descriptors_with_optimizer_facts`, the 11 builders' names and every changed path.
  - The scan covers the string predicates in each test that reads one of the four changed files by name.
  - Every hit is accounted for.
- **The crossing scan:** 24 at F0a's final commit and 24 at F0b's, each equal to the committed list, which does not change.
- **The nilket lane** with an empty allowlist. Each of these must be reported ok exactly once:
  - `binder_tests_name_no_adapter_catalog` (new);
  - the four core_boundary tests from F0a;
  - `wendelon_catalog::tests::mock_fixture_catalog_matches_the_adapter_catalog` (new);
  - the 105 binder tests that call the builders.

  The lane's ok lines must equal F0a run1's as a multiset, plus the two new tests. Assuming F0a lands as packaged, that is 12643 passed, 0 failed and 87 ignored.
- **Clippy, the diagnostic check and the fixture captures,** as in F0a.

## Out of scope
- The guard changes that make GAP1 and GAP2 visible: child-module mounts and laundering through facade paths. The same goes for the facade list, the file classification, crossings 0 and their amendment to ADR 0748. All of these are F1, ADR 0765.
- MockCatalog's behaviour on repeated names or ids.
