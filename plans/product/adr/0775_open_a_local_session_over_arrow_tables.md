# ADR 0775: Open a local session over Arrow tables

Draft 4, 2026-12-30, landed as a plan only, ahead of its implementation, to keep the ADR numbers in order. Draft 4 changes only this paragraph. Draft 1: ACCEPT from Codex (01a2c3c4-5542), whose notes on D1 and D6 are taken in here. Draft 2: CHANGES from Gemini (01a2c3c8-6865), four seams for L1b, all taken in here. Draft 3: ACCEPT from Gemini (01a2c3e3-6a4f); Codex accepted draft 1, and its notes and the later seams are included. This is step L1a of ADR 0771 (part 1, approved by the user). Implementation starts only after 0773, 0774 and 0777 through 0780 are on main: until 0780 the local memory limit does not count everything a query holds, and this step is the first to let a caller run queries under it.

## Decision

A new crate, `nilket/crates/toron-local`, runs SQL and hand-built plans over registered Arrow tables in the caller's process. It uses only toron-core's public API. L1b (0776) adds Parquet through the same table interface.

**D1. The session.**
- `LocalSession::new(LocalConfig)`. The config holds what L0c1's constructor takes: memory limit, spill allowance, spill root and parallelism. Nothing is read from the environment.
- `register_arrow(name, schema, batches)` checks everything, then adds the table. A failed registration leaves the session as it was. It ends in a crate-private `register_table(name, descriptor, facts, table)`, which checks the name, gives out the `TableId` and replaces the map; `register_parquet` (L1b) uses the same one with its own facts.
- `plan_sql(text)` goes through `SqlPlanner::plan_relation`, so only a query is accepted.
- `collect(&LogicalPlan, cancel)` is async and starts no runtime or thread; the caller chooses them (Gemini's note on 0771). It refuses a plan whose root writes or changes the catalog, which covers hand-built plans that never pass `plan_relation`.
- The result has the schema and the batches. The schema comes from `ExecutionPlan::schema()`, so a query with no rows still has one.
- Each `collect` has its own query id, spill directory and cancel token. Two may run at once on one session, each with its own limit.

**D2. The catalog.** `LocalCatalog` implements `Catalog` over an immutable map. Registration replaces the map, and a `collect` holds the one it started with, so binding and scanning see the same tables.
- Names are exact and unqualified. An empty or duplicate name is refused; there is no replace and no unregister in R1.
- `create_table_with_outcome`, `drop_table`, `complete_table_drop` and `invalidate_table_descriptor` return `AdminUnavailable`. There are no durable logical types.
- `MockCatalog` is not used: it accepts DDL, and its contents can change between bind and scan.

**D3. Admission.** `types.rs` holds 0771 D4's table in two functions: `admit_schema` maps a source schema to the engine schema or refuses, naming the table and column, and `convert_column` converts one column's array and checks its nulls. L1b calls the second per decoded column, so it needs no full-width batch and no second copy of the rules. Arrow tables convert at registration, so value-dependent errors appear there. A column that needs no conversion keeps its buffers.
- Also refused: two columns with the same name, an empty column name, any of the five names the binder reserves (`STORAGE_SYNTHETIC_COLUMN_NAMES`, `binder.rs:118`; the list is private, so `types.rs` names the five public constants), a batch whose schema differs from the declared one, and a table with no columns.
- Schema and field metadata are dropped. Toron reads logical types from field metadata, so a file could otherwise claim one.
- Nullability is kept as declared. A null in a column declared non-null is refused.

**D4. The scan.** One type implements `StorageScan` and passes each request to its table through a crate-private trait, which L1b implements for Parquet.
- The shared part checks each request once for both kinds of table: table id, object id and descriptor fingerprint (`DescriptorEvolved` on a mismatch), no update fence, no row identity, projection ordinals in range, a morsel with `total > 0` and `id < total`, the compiled predicate, the runtime filter, and the cancel token before opening. The trait receives the checked request, the output schema and the token.
- The order matches `scan_in_memory_batch`: morsel, runtime filter, predicate, projection, row limit. A runtime filter that fails validation is ignored, as it is there.
- A morsel is a row range over the whole table, by the same formula. Batches are sliced, not joined, and hold at most 65,536 rows. The shared part drops empty batches, and sends one empty batch with the output schema when a scan has no rows, so Arrow and Parquet cannot differ.
- An empty projection keeps the row count.
- The cancel token is checked before each batch.

**D5. Table facts.** `row_upper_bound` is the exact row count. `byte_upper_bound` is the sum of the converted batches' array memory size, which is never below the live bytes. No distinct counts, ranges or unique keys are claimed.

**D6. Whose memory registered tables are.** The caller put them in memory before any query, so they do not count toward a query's limit; what the query allocates does. Otherwise, a table larger than the limit could not even be scanned into a result. A retained slice of a registered table shares its buffers, so the session gives each `collect` the registered buffers it started with, and 0774 tells them apart by backing allocation, validity included. Codex accepted this for 0774. It does not make every query over a large table fit: ORDER BY with LIMIT may still copy its input into one batch (`exec.rs:1914`), and that copy is charged. The exemption is only for Arrow tables registered before the query. Batches decoded from Parquet are the query's own allocations and count.

## Files

- New: `nilket/crates/toron-local/Cargo.toml`, `src/{lib,session,catalog,types,scan,arrow_table}.rs`, `tests/{session,types,scan,limits}.rs`.
- Changed: `nilket/Cargo.lock`; `nilket/scripts/core-dependency-guard.sh` (adds `toron-local` under core's denylist, with itself, `toron-core` and `toron-query-id` allowed).
- `nilket/Cargo.toml` does not change: its members are `crates/*`. No file of `toron`, `toron-core` or Wendelon changes. If one must, the plan comes back to review.

## Accept when

1. **Session:** the host check's query, a two-table join, ORDER BY with LIMIT, and a hand-built plan return exact rows. A query with no rows returns its schema. Two concurrent collects are right.
2. **Refusals:** each root that writes or changes the catalog, from SQL and hand-built; each refusal in D2 and D3, by table and column name.
3. **Types:** every row of 0771 D4 that Arrow can carry, each with a null; a timestamp before 1970; each value-dependent error; a zone-less timestamp in arithmetic, which fails today.
4. **Scan against `InMemoryTableStorage`:** the same table in one batch and in several gives equal rows for every combination of morsel, runtime filter, predicate, projection (none, empty, reordered, duplicated) and row limit.
5. **Limits and cancellation:** a table larger than the limit can be scanned and aggregated; a query whose own allocations pass the limit fails. A cancel between batches returns `Cancelled`, leaves the spill root empty, and the next query succeeds.
6. The dependency guard passes in all three feature modes. fmt, clippy and the nilket lane pass.

The corpus comparison with one-worker and four-worker clusters (0771, acceptance 2, SQL half) comes after L1b in a harness outside this crate, so `toron-local` stays independent of `toron`.
