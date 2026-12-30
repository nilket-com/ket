# ADR 0774 — Limit retained query data across local execution

Draft 1 for review, 2026-12-30. Provisional number. ADR 0771 part 1, L0c2, on `d1b8ef6bc4d9e89044beb796ce46bf499701311e`. Depends on 0773. ADR 0775 D6 supplies registered Arrow tables. Recheck the base, paths and guards at landing. The local memory limit is incomplete until ADRs 0777 through 0780 are implemented.

## Decision

One local collect has one limit, `LocalLimits.memory`, in bytes. At every admission the sum below must fit, including work on other threads.

- Count the capacity of each distinct, non-exempt Arrow backing allocation held by the query once.
- Add the live storage for operator state, indexes, selections, cached data and pending output described below. Charge simultaneous old and new storage during growth.

This bounds retained query data. Process RSS can exceed the limit. Exclude the supplied plan, catalog and schema, batch handles and accounting metadata, allocator overhead, one decoded batch per open Parquet reader while it is being processed, and short-lived scratch inside a kernel, codec or file operation. A table of rows, an operator's accumulating output, a reusable allocation kept across calls or a worker result waiting for its consumer is retained data. Calling it scratch or moving it to a blocking thread gives no exemption. The caller owns results after return. The spill allowance, quantile population limit and eventual rnx process limit remain separate.

Today `exec/scan_open.rs` skips the accumulator check below 64 MiB. Sort, join output and resident spill checks can use 16 times the task memory. Summing `get_array_memory_size()` can also count the same buffer several times. These checks cannot implement the local limit. Preserve server behavior, including its defaults, diagnostics, admission and multiplier checks. No change to the optimizer, distributed budget or wire types, storage traits, Arrow version, dependencies, runtime or environment.

Server row limits, `TABLE_WRITE_MAX_ROWS` and the write path are unchanged. DC-389 is separate.

## D1. One owner and a fallible reservation

Put a private `QueryMemory` in `exec/local/memory.rs`. Each `LocalExecution::new` creates one shared owner under `LocalState`. Cloning an executor or submitting work shares this owner. Neither a session nor a cancel token owns it. Keep the supplied memory in the task budget for planning and route selection. In 0775 set the same figure on the binder's local hash admission. No new ledger for an ordinary `ExecutionContext`.

- Under one short mutex keep limit, used bytes, a map of live Arrow allocations with holder counts, and the immutable registration set. Keep peak and per-kind live counts for tests. A reservation owns a reference to the ledger, with no cycle. A drop releases exactly its bytes or buffer references. The live entry keeps a cloned buffer until the last lease retires its key. Move that pin out under lock and drop it after unlocking. The owner outlives queued jobs. Never hold this lock across a kernel, callback, await, blocking operation, or dropping an Arrow owner.
- Compute the unique keys and sizes outside the lock. Under the lock validate counts, calculate the entire increment against the current total and check it before publishing **any** change. A second holder of a live allocation adds a reference and zero bytes. Concurrent first holders cannot both reserve it. A failed multi-buffer acquisition must leave even already-present counts unchanged. Remove a live key on the last release. Never infer liveness from `Buffer::strong_count()`, the worker count or a sweep.
- Use checked conversion, addition and multiplication, including growth, offsets and references. Exact fit passes. On exhaustion return `ExecutionError::BudgetExhausted` with dimension `Memory`, a stable producer naming the site, requested equal to the attempted **combined** live total and available equal to the collect limit. Use `u64::MAX` for an unrepresentable request. Use the existing typed constructor in `join/spilled_hash.rs`. A failed allocation rolls back its pending reservation. Compute an admission as `requested = used + new_bytes`, where `new_bytes` omits registered and already live keys. For example, two views of one 4,096-byte allocation use 4,096 bytes. With a 5,000-byte limit a further 1,024-byte copy fails at 5,120. The shared charge survives the first view dropping. Never retry a failed retained-data admission as an unmetered path or publish partial rows.
- An explicit private argument or owner field carries accounting into free functions. On the server path keep ordinary vectors and skip buffer walks, locks and accounting allocations. Choose the path at a batch, container or growth boundary. Keep 0773's cancellation cadence. A lookup or insertion into already paid storage takes no ledger lock. Only actual growth or a newly retained payload needs admission. Never rescan all keys on each insert. No global flag, thread-local context or accounting by sampling.

## D2. The Arrow table boundary

Add one consuming builder to `LocalExecution`.

```rust
pub fn with_registered_batches<'a>(
    self,
    batches: impl IntoIterator<Item = &'a RecordBatch>,
) -> Result<Self, ExecutionError>
```

By default the exemption set is empty. Before starting execution, 0775 passes the converted batches of the registered Arrow tables scanned by the plan, a subset of the same session snapshot used by that collect. Any omitted allocation is charged normally. Allow one call on the unused owner, including an empty iterator. Reject a second call. Freeze the set before execution. The call takes no raw addresses. This is a trusted declaration by the embedding session. No scan can declare exemptions, and registration changes after the snapshot have no effect. Build the set with cancellation checks between batches. Keep one cloned `Buffer` per registered allocation pinned through drain, including during unwind. The caller need not keep the batch headers alive. A failed bind or abandoned unused owner releases its pins. Never register Parquet buffers or query outputs.

Use the **same** walker for registration and retention. For every column inspect physical buffers in `Array::to_data()`, recurse through `child_data()`, and include the actual validity allocation from `Array::nulls()` and each `ArrayData::nulls()` via `NullBuffer::buffer()`. Check the array directly too because converting to data can drop an all-valid bitmap. Include offsets, Boolean values, string data and all value buffers. Do not synthesize a logical null mask. Deduplicate within a holder before applying its changes.

Arrow 58.3.0 exposes `Buffer::data_ptr()` at the start of the backing storage, even for an offset slice. Use its address as a non-dereferenced integer plus `capacity()` as the allocation key. Pin the backing while its key can match. Use full capacity even for a zero-length view of a nonempty allocation. Skip true zero-capacity empty buffers. Check `ptr_offset() + len() <= capacity()` and fail closed on a nonempty buffer with unknown or inconsistent extent. For foreign memory the measurable boundary is the allocation exposed to Arrow. Two independent wrappers over different subranges of a foreign mapping have no public common owner identity. Do not infer sharing from overlapping ranges. Do not use unsafe code or infer identity from contents, a view pointer, an array object or a schema tag.

A projection, reordered or repeated column, slice or zero-copy gather keeps the exemption only for the buffers actually shared. A fresh bitmap over registered values costs its own capacity. A copied filter, widening cast, concatenation, sort or take pays for every new allocation. A retained Parquet slice pins and pays for its whole decoded backing, even when LIMIT keeps one row. A same-sized allocation at a recycled address cannot inherit a stale exemption.

## D3. Transfer at the point of retention

Use private owners for a batch with its reservation and for a list of such batches. Keep a slice of ordinary batches available to existing borrowed kernels, with the corresponding leases owned by the list. Encapsulate push, consuming iteration, split, append, clear and transfer. A borrowed slice cannot outlive its owner. A shallow clone shares a lease until the last identical holder drops. A projection or slice takes its own set of keys while the source is still held, so dropping unused columns releases their allocations. Dropping a partially consumed iterator drops the unvisited leases. Never return a bare vector from a retaining private producer and reconstruct its charges at the caller.

For a newly produced Arrow object, measure and admit it immediately on completion, before retaining it, producing the next object or handing it to another operator. Charge independently retained columns as they accumulate. Acquire the destination before releasing live inputs. A kernel may allocate its return value before its capacity is knowable. On refusal drop it immediately. Transient kernel allocations may exceed the limit. Preserve any proven lower-bound preflight that can reject impossible output before allocating. A prediction based on the entire input must not veto an exempt alias.

Factor the implementation of `Executor::execute_bound` into a shared private bound entry. The public wrapper keeps its signature. `LocalExecution::execute_bound` consumes the charged result from that same entry, including the common cancellation and receipt checks. Return charged batches through `execute_bound_node` and local execution. Keep the final leases across drain, spill cleanup and the last cancellation check. Strip them only at the successful handoff to the caller. Keep the complete parent panic arm, error precedence, legacy signatures and the two ADR 031 expression forwards unchanged.

| Retention site | Required lifetime |
|---|---|
| Scan, range, system table and empty input | Admit each accumulated batch before the next read or generation. In a fused consumer the current reader batch may be consumed directly. Anything saved beyond that step, including a slice, needs a lease first. No blanket scan exemption. |
| Filter, projection, exchange, repeat and take | Account for both unconsumed input and growing output. Hold partition selections and partition batches until gathered or moved. Transfer passthrough and LIMIT slices without copying. Release discarded batches promptly. |
| UNION and recursive CTE | Keep the left side live while evaluating the right. Move both into the result. Share the working batch and accumulated result, and charge owned scalar rows, strings and copies used in recursive substitution until released. |
| Sort and window | Keep input, concatenated batch, sort indices, partition and peer vectors, retained window columns and gathered output charged for their actual overlap. Apply LIMIT to the output without erasing the cost of a preceding copy. |
| Aggregation and density | Charge global and grouped states through finalization, including simultaneous output. Cover generic, primitive, two-phase, fused and streaming paths, retained distinct values, ordered strings, group IDs, density samples and generated rows. Use the existing declared quantile footprint once per live population. Preserve the independent population admission guard. |
| Join | Keep both children, concatenations, retained filter descriptors, indexes, duplicate lists, selection, matched bitmap, lazy indices, cached pages and all output chunks charged until release or transfer. Apply the same rule to cross, semi, anti, outer, batch-local, spilled and streamed paths. |

Local scans bypass the old threshold and multiplier. Replace local retention checks based on independent estimates in sort, repeat, window, aggregate, join and spill with this common admission. Preserve type, overflow, format and semantic guards. Route estimates may choose a legal spill path or fewer workers before allocating. They grant no memory credit. A spill writes against 0773's disk ledger and frees memory only when the resident data is dropped. Never subtract the same bytes twice via a resident baseline and a live reservation.

## D4. Growth of retained state

Use a movable byte reservation beside the data structure that owns its storage. Count allocated capacity times element width, including unused room, plus separately owned payloads. Clearing a reusable vector releases dropped payloads, but its outer capacity remains charged. A move transfers a reservation. A deep copy requires a new one. No second charge for inline storage already counted in its parent.

1. Reserve before constructing a container with capacity or growing it. For a replacement, reserve the full new backing while the old one is live. Allocate fallibly, reconcile against the obtained capacity before installing it and release the old charge only after the old backing drops. Roll back on failure. Where automatic growth cannot be priced first, use explicit reserve and a replacement container on the local path. A push with free capacity and no new payload needs no ledger operation.
2. Use the existing engine accounting model for opaque containers. For the generic join hash table use capacity times the entry width plus 16 bytes per capacity slot as in `JoinBuildRows::accounted_bytes`, plus owned key and duplicate overflow capacities. For other hash maps use the same slot rule with their actual key and value types. For trees count live key and value payloads with their inline widths and separately owned capacities. Internal tree links and allocator bookkeeping are overhead. Price new storage before insertion and reconcile actual capacity, including a larger-than-requested table, before committing the change. The charge is deterministic even where Rust hides the allocator layout.
3. In `exec/aggregate/group_table.rs` integrate at construction, group ID reserve, vacant entry initialization, rehash and finalize. Reuse the existing current/peak split and declared sketch charge. Do not reserve the whole table again on each call to `guard`. Keep a reservation for growth overlap until replacement is complete. Extend the same policy to `PrimitiveInt64Groups`, owned string values and sort keys in `StringAggState`, and global accumulators. Hold sorted-entry storage only while in use.
4. In `join/build_rows.rs` cover hash, inline generic and primitive build tables, heap overflow of `BuildRowList` and windowed inserts. Use deltas at growth, with the existing full walk as a test oracle. In `join.rs` reserve capacity before the first and every growing push of `JoinOutputRow`, including unmatched rows and the innermost duplicate run. Cover deferred-index backfill in `join/output_materialization.rs`. Apply this to spilled and streamed match vectors, page locators, per-page row references, membership sets and reindexing too. Charge encoded cache bytes and pinned decoded batches separately. Moving a page from a cache into loaded work transfers its charge. Eviction releases only the evicted holder.
5. Keep the existing optional runtime filter fallback. If the optional filter cannot reserve its construction or retained payload, discard it with its reservations before any probe uses it. Retain a charge for each actual descriptor copy, including a copy held by a reader, for its lifetime. Keep the request lease in the calling scan scope through stream drop. Preserve mandatory cancellation and substantive errors. A required index, output or selection never uses the optional fallback.

## D5. Parallel joins, failure and drain

`LoadedPartitionWork` owns charged build pages and the probe batch **before** submission. Pass the shared owner through the serial path, reused loaded index and parallel path. A worker reserves its own index and match storage as it grows, and each output chunk before pushing it. `LoadedPartitionResult`, the completed task waiting for its handle, the parent's ordered slots and the final output all move the same reservations. Charging only on join of the handle leaves an unbounded queue of results. The semaphore limits concurrency and supplies no separate memory budget.

Use 0773's first-error and drain path. A refused worker reservation stops further work and wakes a producer parked on a permit. Preserve the original memory error over secondary cancellation. A refusal in the parent during loading, submission or ordered emission must still drain all started handles and clean unvisited builds. No early return past live handles. Worker-local charges release before the last registration is dropped. After a parent unwind a completed but unobserved task can still own a result, so its reservations must be safe even when the outer owner has gone away. No ledger-to-task cycle or wait for a result held by the caller. Preserve the distinction between a worker panic reported through `JoinError` and a parent panic resumed after cleanup.

## Exact files

Two signed source commits land together. The first covers the ledger, leases, scan, filter, projection, UNION, recursive CTE, repeat, exchange, sort, window and result transfer. The second covers state growth, joins and workers. Each must compile and pass its tests.

The plan commit contains only `plans/product/adr/0774_limit_retained_query_data_across_local_execution.md`. Proposed implementation paths relative to `nilket/crates/` follow. Tests live with the owners.

- `toron-core/src/exec.rs`
- `toron-core/src/exec/local.rs`
- `toron-core/src/exec/local/memory.rs` (new, ledger, leases and unit tests)
- `toron-core/src/exec/scan_open.rs`
- `toron-core/src/exec/expr.rs`
- `toron-core/src/exec/exchange.rs`
- `toron-core/src/exec/aggregate.rs`
- `toron-core/src/exec/aggregate/group_table.rs`
- `toron-core/src/exec/density.rs`
- `toron-core/src/exec/runtime_filter.rs`
- `toron-core/src/exec/join.rs`
- `toron-core/src/exec/join/build_rows.rs`
- `toron-core/src/exec/join/batch_local_probe.rs`
- `toron-core/src/exec/join/output_materialization.rs`
- `toron-core/src/exec/join/spill.rs`
- `toron-core/src/exec/join/spilled_hash.rs`
- `toron-core/src/exec/join/streamed_spill.rs`
- `toron-core/src/exec/join/streaming.rs`
- `toron/tests/architecture/binder_decomposition.rs` adds only the exact ADR 176 allowance for `crates/toron-core/src/exec/local/memory.rs`.

The group table and lazy indices own their allocations. Their growth cannot be handled by a check on the returned batch. Keep the 7,597 and 3,465 line ceilings on `exec.rs` and `exec/join.rs` (7,565 and 3,446 at this base). Keep list and growth mechanics in the new module. Move the private batch transfer helpers and join selection storage into their owning modules as needed. Keep existing architecture assertions, including 026, 031 and 176. Return any additional path to Claude for slim clearance before editing it.

## Acceptance

Use deterministic tests with small explicit limits, real backing capacities and test-only live/peak counters. Test exact fit and one byte less at each boundary. Compare successful rows and order against the existing executor. Assert the typed dimension, producer, attempted total and actual limit on failure. Check the peak never exceeds the configured limit, and live bytes and holder counts return to zero after release, including failures. Test transient overlap with independent expected byte calculations. Reading a total from the ledger and asserting it equals itself is insufficient.

1. **Keys and release.** Exercise cloned batches, nonzero-offset and disjoint slices, zero-length slices, Boolean bit offsets, nullable and all-valid arrays, repeated columns, UTF-8 offsets and data, and a shared bitmap. A tiny slice of a large unregistered allocation costs the full capacity. Drop owners in both orders. Keep a projected owner after releasing a wide source and prove unrelated columns become available. Test a foreign buffer and an offset slice against the actual capacity reported by Arrow 58.3.0. Exercise a failed multi-buffer reservation, checked overflow, retry and concurrent first/last holders.
2. **Registration seam.** Use the builder over converted Arrow batches larger than the limit. A scan and direct projection, including reordered columns and LIMIT, succeed under a tiny limit. A fresh validity buffer, equivalent copied values, a widening expression and a concatenating ORDER BY with LIMIT must pay for their own allocations. Repeat without registration and with an independent reader yielding new buffers of the same shape. Verify a live registration pin survives the source header dropping. A second collect on another snapshot cannot inherit it. 0775 repeats this through the session and 0776 with a real Parquet file.
3. **Batch lifetimes.** Below 64 MiB, two independent scan batches, UNION branches and join inputs each fit alone and fail together. A shared slice does fit. Cover coexistence of input and a widening projection, filter copy, exchange partitions, sort indices, window, repeat and the final result. Include a long sequence that only fits by promptly releasing earlier batches, recursive accumulation, zero rows and an empty projection with positive row count. An indivisible new array rejected at admission cannot reach the consumer.
4. **State growth.** Force group-table rehash with old and new storage overlapping, a second independently fitting group table, primitive and generic folds, group IDs, string payloads, density and declared quantiles. Check exact and one-over growth with both spare and exhausted capacity. For joins force a single key with many duplicates, unmatched outer output, a deferred gather that backfills, a compact and a generic index, a cached spill reload and reindexing. Prove a match-vector growth refusal precedes output materialization. Verify fallback of an optional filter releases its bytes.
5. **Workers.** With 0773's forced two-worker fixture and barriers, admit two sets of inputs, hold one completed output uncollected and force the other worker's next output to exceed the remaining budget. Each output must fit alone. Observe refusal inside the worker before parent collection. At exact fit hold both results through ordered transfer, verify no extra charge and compare with serial output. Force refusal while siblings are live and a producer waits for a permit. Separately cancel during growth and unwind the parent with work outstanding. Use a watchdog, no timing sleeps. Assert started equals completed on joined paths, no surviving registrations or late work, no partial result, the owned spill child gone, an unrelated sibling intact and a fresh collect successful.
6. **Isolation and cost.** Run two collects with the same identifiers and different limits concurrently. Exercise clone, failure and drop of one without changing the other. On server execution require no ledger creation or buffer walk. Keep the existing tests for server scan, sort and join limits unchanged. In a coordinated slot compare release `toron-tpch perf-run-one` on strict in-process Q01 and Q14 against the landing base, retain all runs and check fingerprints, digests and Q14's in-memory route. Also compare Q01 and Q14 with the ledger in local execution against the same local path in 0773, for information without a threshold. Never use a running database for this comparison.

Run from `nilket/` in the agreed build slot, first against the dirty implementation for the path guard and again on the landing base. Use four build jobs, four test threads, `RUST_MIN_STACK=67108864` and the lane file limit. Record all command statuses, counts, ignored tests, source hashes, diff digest and results with the review.

```sh
cargo test --locked -p toron-core --lib adr0774
cargo test --locked -p toron-core --lib adr0773
cargo test --locked -p toron-core
cargo test --locked -p toron --test architecture_test
cargo test --locked -p toron --test runtime_filter_pushdown_test --test scan_global_aggregate_streaming_test --test hash_join_fast_path_parity_test --test hash_join_kinds_test --test cross_join_test
cargo test --locked -p toron-core-host-check
cargo fmt -p toron-core -p toron -- --check
git diff --check
```

No implementation starts on the strength of this draft. The plan and file list go to review first. The full landing lane is separate.
