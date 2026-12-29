# ADR 0771: Embed Toron in rnx as an in-process dataframe engine

Draft 5, 2026-12-29, on main 1a479e27; none of the 10 commits to 16f4e581 touches toron or toron-core. Approved by the user on 2026-12-29: part 1 starts, part 2 stays parked until the old VM is retired. Draft 5: ACCEPT from Codex (01a2c3bd-a65e) and Gemini (01a2c3bd-9d7e). Draft 4: ACCEPT from Codex and Gemini. Draft 5 adds the rnx team's answers (nano, 01a2c3bc-b7a4) and splits the steps into two parts. Draft 1/2 reviews: CHANGES from Codex (01a2bfb7-05f0) and Gemini (01a2bfb9-8a26); both accept their steps. Draft 3: ACCEPT from Gemini (01a2bfbb-5652), CHANGES from Codex (01a2bfbb-36ab), answered here. The number is provisional until landing.

## Decision

This is stage R1 of ADR 0748. An rnx script can load Arrow or Parquet data, build a lazy query in Rune, and run it on `toron-core` in its own process: no daemon, Wendelon, network or cluster.

**From the user, 2026-12-29:**
1. The interface is Rune.
2. The first user is rnx.
3. A timestamp without a zone is read as UTC, offset 0.
4. The operations use Toron's names, not polars'.
5. The rnx adapter lives in ket.

SQL is accepted as a second way to build the same plan. It does not drive the design.

**Not in R1:** CSV, local writes and DDL, CTAS, a durable local store (R2), push to a cluster (R3), a Python or public Rust dataframe API, `:dep toron`, and any change to the server's daemon, coordinator, storage or wire format. **Two shared changes do reach the server,** each its own pair: L0a (a query that was answered wrongly is refused) and D3a (new syntax).

## Facts

Measured on micro with a scratch program (rnx 55289c0e5, ket 1a479e27, debug build), not committed:
- **One rnx executable links and runs toron-core.** rnx's Rune fork (0.15.0) and toron-core's Rune (0.14.2 as resolved) coexist. No Wendelon, quinn, openraft or io-uring crate is in the tree.
- **The aggregation in rnx's `demos/polars/sales.rn` runs** over its 24-row CSV, from SQL and from a plan built only with public `toron_core::ir` types. The two agree on all four regions.
- **`SELECT * EXCLUDE (month, region)` returns every column.** This confirms the census's candidate 7d.
- **A `Timestamp(us, None)` column loads and survives `SELECT *`,** then fails in arithmetic. There is no type check at load.

Read from source:
- `RuneDataFrame` and `RuneExpr` are types of Rune 0.14, so rnx's Rune cannot register them. Their plan-building code is in `rune_engine.rs`; the join helpers it calls are `pub(crate)`.
- `Executor::execute_bound` returns every batch at once. Its default budget is `QueryBudget::test_default()`.
- `single_partition_execution` still leaves exchanges under grouped aggregates, DISTINCT and most joins.
- **From the rnx team, at their main 67e7b5f4 (not repeated by us):**
  - rnx has an execution engine that is replacing its VM. A host function needs a signature the engine can certify. If one function of a program has none, the whole program runs on the VM, and only `--debug-engine` says so. Once the VM is gone, such a function will not run.
  - The declaration rules for adapters are not settled, and their team advises against writing the adapter's surface before they are. Chains of methods that consume `self` on opaque values are unmeasured.
  - In a session, an interrupted host call returns the `VmError` that the handoff gives it. In `run`, the handoff gives None and the adapter must return an ordinary value; a `VmError` there is reported as a script failure.
  - `rnx::interchange` (dense finite floats, no nulls) and `rnx::column` are not result types. No stability is promised for them or for `rnx::present`.
  - The user told them that Toron in rnx is parked until the user says otherwise, and that the VM's retirement comes first.
- rnx's catalog adapters live in its own checkout. Others are declared with explicit native tables.

## Design

**D1. Three pieces.**

| piece | place | depends on |
|---|---|---|
| `toron_core::frame`: plan-building operations with no Rune type | toron-core | core only |
| `toron-local`: session, local catalog, Arrow and Parquet scans | new crate, `nilket/crates/toron-local` | toron-core, nilket-primitives, arrow, parquet |
| `rnx-toron`: the `toron` module for rnx | its own workspace, `nilket/adapters/rnx-toron` | rnx, toron-local |

`toron-local` never depends on `toron`, and joins the crates that `core-dependency-guard.sh` checks. The adapter is outside the nilket workspace, so no nilket crate depends on rnx.

**D2. One set of plan-building rules.** `toron_core::frame` holds the operations that carry policy: joins (key validation, pin source, exchange derivation), windows, density, and argument checks. `rune_engine.rs` delegates to it, and the rnx adapter wraps it in rnx's Rune types. Mechanical nodes (filter, project, aggregate) are built directly in both places, with a paired test of plans and refusals for every operation. Every plan the server's Rune scripts build today must be unchanged.

**D3. The Rune surface is Toron's own.** Names, arguments and meaning are those of `create_toron_module`: `ctx.table`, `ctx.range`, `ctx.sql`, `filter`, `project`, `project_named`, `aggregate`, `join` and its kinds, `sort`, `limit`, `distinct`, `window`, and the functions `col`, `lit`, `sum`, `count_all` and so on.
- **The same query function runs in both places.** A function that takes `ctx` and returns a relation gives the same plan in rnx and on the server. The server registers its functions at the root and rnx registers them under `toron`, so an rnx script adds one `use toron::{..}` line.
- **rnx adds only what a local session needs:** `toron::session()`, whose value serves as `ctx`; `register_parquet(name, path)` on it; and `collect()` on a relation, with a result that can be read and previewed.
- **Not offered in rnx, each refused by name:** `materialize` (a write) and the `optimizer_*` readouts (server evidence).
- **Values move as they do on the server:** a relation method consumes its receiver, so a script that reuses one fails in both places.
- **Results are readable from Rune:** `height()`, column names, and typed column access with nulls, in a type of our own. The preview uses `rnx::present`.
- **Every function and method has a signature that rnx's engine certifies.** A test runs the demo and the corpus with `--debug-engine` and fails if the VM ran them.
- **A test compares the two registered name lists,** so an operation added to one and not the other fails unless it is listed as an exception.

**D3a. One addition to Toron's Rune: a name on an aggregate,** `sum(col("units")).named("units")`. Today two aggregates of the same kind in one `aggregate` call get internal names (`__agg_0`, `__agg_1`), so a script cannot refer to either; `rune_duplicate_aggregate_output_name_is_not_addressable` pins this. The sales demo needs two sums. The addition applies to the server and rnx alike. The name becomes a projection over the internal names, as SQL aliases already do, so `ir.rs` and `binder.rs` do not change. An unnamed aggregate behaves as it does today, and that test stays.

**D4. Types are admitted by one function in `toron-local`,** which maps a source type to an engine type or refuses it, naming the column.

| source type | engine type |
|---|---|
| Boolean, Int32, Int64, Float32, Float64, Utf8, Date32 | the same |
| Int8, Int16, UInt8, UInt16 | Int32 |
| UInt32 | Int64 |
| LargeUtf8, Utf8View | Utf8 |
| Dictionary(_, V) | the rule for V |
| Decimal128(p, s) with 1 <= p <= 38 and 0 <= s <= p | the same |
| Timestamp(ms, us or ns, none) | the same unit, "UTC", same integers |
| Timestamp(ms, us or ns, valid zone) | the same unit, "UTC", same instant (Parquet's "+00:00" needs this) |
| Timestamp(s, none or a valid zone) | ms, "UTC", checked multiply |
| Parquet INT96 | ns, "UTC" |
| everything else, including UInt64, Float16, Decimal256, negative scale, Date64, Time, Binary, List, Struct, Map, Null, and an empty or invalid zone | refused |

- **The type is decided at registration.** Errors that depend on values (a second overflow, a Utf8 offset overflow, an INT96 outside the i64 nanosecond range) are found at registration for Arrow tables and per batch during the scan for Parquet. Each is an error, never a null or a wrapped value. L1b first checks whether the parquet crate wraps an out-of-range INT96, and guards it if so.
- **This keeps ADR 150:** `Timestamp(_, None)` is never constructed inside Toron. The zone is applied at the boundary.

**D5. Execution and limits.** Each `collect` runs on a joined thread with its own current-thread Tokio runtime, because a script already runs inside rnx's runtime.
- **A separate constructor for local execution** takes memory, spill allowance, spill root and parallelism. It never calls `test_default` or reads the environment. Existing constructors keep their behaviour.
- **What the memory limit covers:** batches retained by scans, projections, UNION, sort, joins, aggregates and the final result, added together across live operators. Today a budget below 64 MiB turns the scan check off, and larger ones allow 16 times the figure; neither applies to local execution.
  - A charge follows its batch from the operator or worker that retains it, through transfer, to release. Workers charge as they produce, not when the parent collects, so inputs or outputs that fit one by one still fail when their sum does not.
  - An Arrow buffer shared by several retained batches is charged once, until its last holder releases it.
  - Join indexes and the duplicate-match vector are charged as they grow.
  - This is a limit on retained query data, not on process memory. Not covered, and documented: one decoded batch per open Parquet reader, other short-lived scratch, and allocator overhead.
- rnx's own memory ceiling still applies on top.
- **Local hash joins** need `single_partition_execution`, the same memory figure in `local_hash_join_memory_per_task`, and table facts (D7).

**D6. Cancellation.**
- **rnx needs one small addition** (step L2a, in the rnx repository): its interrupt flag and its handoff to the invocation are private. It exposes a read-only probe, callable from any thread, and that handoff to adapters. No second signal handler is installed. The rnx team makes this change, under its own record.
- **The adapter** polls the probe while it waits, sets a fresh token for that `collect`, then waits for the engine to drain and for spill cleanup before it calls the handoff. If the handoff gives an error, the adapter returns it; if it gives None, as in `run`, the adapter returns its ordinary `Err` result and rnx reports the interruption. The executor's future is never dropped to cancel it.
- **The engine** checks the token between batches, at bounded intervals inside join build, probe and duplicate-match loops, between spill page reads, and in fused scans. `ScanRequest` carries it, so a Parquet scan checks between row groups and batches. The error is the existing `StorageError::Cancelled`.
- **Spill files** go in a private directory for each `collect`, removed after the drain on success, error, interruption and unwind. A failed removal is reported.

**D7. Parquet.** A new scan; `toron-tpch`'s `ParquetHarnessScan` is a reference, not a source to copy.
- **Columns:** read the sorted, distinct union of the columns needed by projection, predicate and runtime filter; apply D4; filter; then project in the order asked for. An empty projection keeps the row count.
- **Request fields:** check the descriptor fingerprint, stop at `row_limit`, and refuse row identity.
- **Pruning** uses the predicate already in `ScanRequest`, through `Program::predicate_tree()`, and only current-format statistics. When a statistic cannot be mapped exactly, the row group is read. Date32, Timestamp and Decimal128 filters do not prune in R1, because the pushdown compiler declines them.
- **Facts:** Arrow tables give exact `row_upper_bound` and `byte_upper_bound`. Parquet gives `row_upper_bound` from the footer and leaves `byte_upper_bound` empty, because footer sizes do not bound decoded bytes (one long dictionary string can repeat on every row) and the binder treats that field as a hard limit. The row bound is enough for a local hash join. A size may be given as an estimate, in the field for estimates. A dictionary-expansion case is tested.
- **Five faults in the harness get tests in the new scan first:** a predicate or a runtime filter with no projection list (two), unsorted or duplicate projections, ignored request fields, and empty projections.

## Steps

Each step is a plan and impl pair, reviewed by all three agents.

**Part 1, the engine: L0a, L0c1, L0c2, L1a, L1b.** Nothing here depends on rnx. It ends with a tested Rust crate that runs SQL and hand-built plans over Arrow and Parquet in one process, with limits and cancellation. It has no Rune surface yet.

**Part 2, the rnx surface: L0b, L2a, L2b, L3.** It starts when the rnx team has settled its adapter rules and made L2a, and the user has lifted the hold there. L0b waits too, because only the adapter needs it. Before L2b, the measurements under Facts are repeated on the rnx revision to be pinned, with `--debug-engine`, recording which engine ran the sales query and whether a chain of consuming methods works.

| step | content | owner | files |
|---|---|---|---|
| L0a | refuse wildcard options in SELECT, RETURNING and EXISTS | Codex | `sql_planner.rs`; guards `sql_planner_surface.rs`, `storage_wendelon_boundary/returning.rs` |
| L0b | `toron_core::frame`; then D3a as its own pair | Claude | `frame.rs`, `rune_engine.rs`, `sql_planner.rs` (helpers), `lib.rs`; guards `rune_frontend.rs`, `support.rs`, `binder_decomposition.rs` |
| L0c1 | local constructor, cancel token and drain, spill cleanup | Codex | `storage.rs`, `scan_metering.rs`, `scan_trace.rs`, `exec.rs`, `exec/{local,scan_open,aggregate,spill_io,density,exchange}.rs`, `exec/join.rs`, `exec/join/{streaming,spill,build_rows,batch_local_probe}.rs`; `toron/tests/runtime_filter_pushdown_test.rs`; guards `exec_decomposition.rs`, `binder_decomposition.rs`, `support.rs` |
| L0c2 | combined limit on retained data | Codex | from the L0c1 list, narrowed in its plan |
| L1a | session, local catalog, D4, Arrow tables | Claude | `toron-local`, `core-dependency-guard.sh` |
| L1b | Parquet scan | Gemini | `toron-local` |
| L2a | interrupt probe and handoff | rnx team | rnx repository, its own record there |
| L2b | rnx adapter | Claude | `nilket/adapters/rnx-toron` |
| L3 | measure against the polars adapter, then remove needless single-node exchanges | Codex | harness; `binder.rs`, `binder/{aggregate_exchange,join,tests}.rs`; guard `select_distinct.rs` |

Paths are under `toron-core/src`; guards are under `toron/tests/architecture`. `exec.rs`, `exec/join.rs` and `binder.rs` are within ten lines of their size ceilings, so each step carves out a helper before adding to them.

L0a and L0c1 are independent. L0b follows L0a, because both touch `sql_planner.rs`. L0c2 follows L0c1, and L1 needs both. L2b needs L0b, L1a and L2a. L3 needs L2b.

No step edits `toron/src/coordinator.rs`, `daemon.rs`, `ctas_catalog.rs`, `wendelon_catalog.rs` or `wendelon_storage.rs`, which slim's team expects to change. Each pair's exact file list goes to slim before its first edit.

## Accept when

Part 1 is accepted on 4, 6, the SQL half of 2, and 5 with the cancel token in place of Ctrl-C. Part 2 needs all of them.

1. **The rnx sales demo runs on Toron:** `demos/polars/sales.rn`, rewritten with Toron's names and reading the same 24 rows from a Parquet file made by a committed script, prints output byte-equal to the polars version's two lines, from an rnx executable with no daemon running, on rnx's execution engine.
2. **Embedded and server agree:** one corpus of Rune query functions and SQL queries, with identical text in both, gives equal digests through `toron-local`, a one-worker cluster and a four-worker cluster.
   - `SortPolicy::None` only where the ordering is total; `FullRowLex` otherwise.
   - The quantile seed is fixed. Float sums use values whose sums are exact.
   - `determinism.rs` leaves the bytes under nulls as they are for Date32, Timestamp and Decimal128, and gives no batches and one empty batch different digests. The harness normalizes both before hashing.
   - Decimal tables are written through storage, because DDL refuses DECIMAL.
3. **L0b changes no plan:** the existing Rune and result-digest tests pass unedited. An architecture guard that inspects moved code follows it to its new file and keeps its assertion.
4. **Types:** a test for each row of D4, with nulls, a pre-1970 timestamp, each value-dependent error, and each refusal.
5. **Limits and interruption:** tests with small limits for scan, a widening projection, UNION, sort, a parallel join and zero spill, and a join whose inputs, and whose worker outputs, each fit alone but not together. An interrupt, in a session and in `run`, sent mid-`collect`, during spill and inside a join worker gives no partial result, leaves the spill root empty, and the next query succeeds.
6. **The dependency guard passes** for `toron-local`.

L3 reports times and peak memory beside the polars adapter on the same Parquet files, and records which exchanges actually run before any is removed. No speed target is set until the first measurement.

## Settled in review

- **CSV waits.** Gemini would add a small reader; Codex would defer it. Deferred: it adds surface that no R1 decision needs, and the demo's rows convert to Parquet.
- **The shared builder is kept, but only for operations that carry policy** (D2), between Codex's smaller version and Gemini's full one.

Settled by the user: Toron's names, and the adapter in ket. The known cost of the second is that `:dep toron` does not work, because rnx's catalog lists only adapters in its own checkout; a project declares the adapter with an explicit native table.
