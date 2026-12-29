# ADR 0773 — Local execution, cancellation and spill cleanup

Draft 2 for review, 2026-12-29. Provisional number. ADR 0771 part 1, L0c1. Source inspected at `1a479e27ac915bc964ad98ed2656e0c1d82bfb64`. Recheck the source and paths on the landing base before implementation.

## Scope

Give one local execution an explicit configuration, a cooperative stop signal and ownership of its workers and spill files. L1a binds and awaits it. L0c2 (0774) adds combined accounting for retained data. Until 0774 lands, memory is the input to the existing operator checks, which still include the 64 MiB scan threshold and the 16× materialization allowances. L1a waits for both steps.

This pair adds no rnx dependency, host interrupt handler, thread to run a script, runtime, cluster protocol, new dependency or Wendelon change. The caller supplies a running Tokio runtime. The existing blocking pool still serves partition work and file operations.

## D1. One execution per collect

Expose three types in `toron_core::exec::local`.

- `LocalLimits` holds memory and spill allowance as `ByteCount`, an absolute spill root as `PathBuf` and partition parallelism as `usize`. Reject zero memory, zero parallelism, an empty or relative root and unrepresentable limits. Zero spill is valid and forbids spill. Configured parallelism remains an upper bound subject to the host and resident-memory checks at `streaming.rs` 8413–8475.
- `LocalCancel::new()` makes a fresh cloneable handle. `cancel()` is idempotent, thread safe and sticky. `is_cancelled()` is a cheap read. Use an atomic stop flag and a wakeable notification with registration before the final flag check to avoid a lost wake. Never clear or recycle a token. Each collect supplies a distinct handle. Clones of the same handle deliberately share cancellation.
- `LocalExecution::new(session_id, query_id, tenant_id, read_bound, limits, cancel)` returns a fallible, single-use owner. L1a supplies the existing identity types and gives `binder::bind_with_statement_timestamp` the owner's `statement_timestamp_nanos()`. Check the token before and after binding. Keep the existing random quantile seed and allowance, with an explicit per-execution seed override for the parity harness. Use the same memory value for local hash admission in L1a.
- `execute_bound(self, storage: Arc<dyn StorageScan>, plan: &ExecutionPlan)` is async and returns `Result<Vec<RecordBatch>, ExecutionError>`. It consumes the owner, runs `Executor::with_context` and its bound entry with no morsel, drains and cleans up before returning. No directory or background work exists at construction, so a binding failure has nothing to reap. No public local path to the legacy executor or mutable context is needed.

Factor a common private context initializer out of `exec.rs` 237–270. Pass settings in explicitly. Preserve the existing constructors' defaults, statement clock, observation mode and test hooks. Only the existing path evaluates `QueryBudget::test_default()`, `default_partition_parallelism()` and `default_join_spill_dir()`. Construct the local `TaskBudget` directly with the two supplied byte counts. Set unused network-only shuffle, broadcast and IPC frame fields to zero. No local executor reads those fields at this base. Keep execution diagnostics and existing server configuration behavior outside this constructor change. The environment restriction applies to local configuration. The existing aggregate switches `LOCAL_GROUPED_EXCHANGE_BYPASS_ENV`, `BORROW_SINGLE_UTF8_GROUP_KEY_ENV` and `PRIMITIVE_INT64_COUNT_ENV` in `exec/aggregate.rs` still select execution paths after construction.

## D2. Propagation and stop points

Use optional per-execution state on `ExecutionContext`. Absent means the existing behavior, without a new cancellation allocation or flag read. Explicitly pass the local handle through private call paths, borrowing for synchronous loops and cloning for owned work. Preserve external signatures and non-local callers with forwarding wrappers where necessary. No process-wide flag, implicit thread inheritance or overloading of downstream Wendelon cancellation.

Add `local_cancel: Option<LocalCancel>` on `ScanRequest`. Set it on bound scans and initialize to None in `unfenced`, legacy construction and the trace fixture. Keep descriptor pins, update fences, existing cancellation, deadline, runtime filters and metering intact. This request is an in-process type. Do not change serialized distributed types.

| Boundary | Required checks |
|---|---|
| Bound entry and dispatch, `exec.rs` 897–1186 | Before starting, at each node, between retained batches and recursive iterations, and after the last kernel before publishing a local result. A cancelled success returns no rows. |
| `exec/scan_open.rs` 42–112 and `scan_metering.rs` 480–545 | Check before open, after open and at stream polls, including the disabled meter. Preserve the single metered open. Apply the local poll rules below before reporting cancellation. Include fused aggregate and join paths. |
| `exec/{expr,aggregate,density,exchange}.rs` and bound sort/window paths | Check between batches, including filter, grouped and global folds, repartition and output collection. Check immediately before and after indivisible Arrow calls. |
| `exec/join.rs`, `build_rows.rs`, `batch_local_probe.rs`, `runtime_filter.rs` | Check build, probe, match expansion and local filter construction. Preserve advisory filter fallback but propagate cancellation even across the optional filter's current `.ok()??` at `streaming.rs` 302. |
| `spilled_hash.rs`, `streamed_spill.rs`, `spill.rs`, `streaming.rs` | Check before each page read or write, between pages during reload and reindex, between batches and output chunks, and inside build, probe and duplicate loops for serial, parallel, resident and streamed paths. |

For long join loops check on entry and at least once per 1,024 iterations, including the innermost matches for one key. Use a local counter for irregular row IDs. A check only at output chunk boundaries misses the entire duplicate expansion at `streaming.rs` 7130–7153 and 7249–7272. Keep the interval a named constant and test the bound with counters. This is a work bound. An Arrow kernel or an OS operation already running can take longer.

Track idle, in-flight and ended states for local streams independently of `acquisition_opened_micros`, which exists only with metering enabled. Preserve the non-local pass-through. When idle, check the token before polling. If cancelled, emit one `StorageError::Cancelled` and end without polling the reader. Once the inner poll returns Pending, keep polling it on wake until Ready, including after cancellation. Let the reader reap its work. Finish the existing measurement exactly once. If cancellation is set, replace a ready batch or EOF with one `StorageError::Cancelled` and end. Forward an inner error once and end, preserving any substantive failure. Further polls after termination return EOF without touching the reader.

A local reader must observe the request token between batches and row groups and wake pending waits on cancellation. Expose a lost-wake-safe async `cancelled()` on the handle for that purpose. Do not abandon an outstanding read to return early. An in-flight operation finishes and its owner reaps any offloaded work before reporting stop. L1a and L1b own this contract for their scans. Never promise forced interruption of an arbitrary storage implementation.

## D3. Drain before returning

In `exec/join/streaming.rs` 27220–27399, check before taking a build, after acquiring a permit, between loaded pages and before spawning. A pending permit wait may wake on cancellation. If a build was taken, clean it even on a cancelled wait. Stop issuing work and enter the existing first-error path. Never return through a new early `?` that bypasses live handles or unvisited builds.

Pass the cloned handle into `run_loaded_partition_work`, index construction and both loaded visitors. Keep spill handles out of the resident worker. The serial call at 27483 and reused index at 26766 must observe the same signal. Release permits on all exits. Drain **every** started handle, record completion even for an error or panic, discard partial slots on failure, and preserve ordered emission on success. Finish cleaning remaining builds. Cleanup never polls for cancellation.

The owner tracks outstanding local blocking work with an RAII registration taken before submission and released by the closure on return or unwind, including a job dropped before starting. Cover CPU work and local spill IO. Normal completion awaits handles. The registration also lets the outer owner wait for zero outstanding work after a parent unwind. Use a wakeable wait, never a blocking wait on the runtime thread. Catch unwinding at the local execution boundary, signal cancellation on unwind, drop query state, drain, finalize the directory and resume the panic. Preserve the original failure if cleanup also fails and report the cleanup failure. The workspace release profile aborts on panic, so unwind guarantees apply only to unwinding builds.

The drain has no timeout. On a parent panic, signal cancellation and log an error before awaiting the drain so a stuck worker cannot hide the panic. A running CPU partition observes cancellation at its next cooperative check, including the 1,024-iteration bound in long join loops. An indivisible kernel must finish first. A queued closure must be scheduled or dropped to release its registration. A running blocking filesystem call has no wall-clock bound. Wait for it to return even after cancellation, since removing files under a live worker would break cleanup. Resume the original panic after cleanup, including when cleanup failed.

The supported shutdown protocol is to signal and keep awaiting the future. An ordinary cancellation returns `ExecutionError::Storage(StorageError::Cancelled)`. Preserve an earlier substantive execution error. Check cancellation again before returning success after cleanup. Dropping a future, aborting the process and power loss cannot supply a synchronous drain receipt. Keep a best-effort cleanup guard shared with outstanding work for abandoned futures. Do not sweep other queries' directories on startup.

## D4. Spill ownership and limits

Use the configured root as a parent. The local owner creates a unique private child with exclusive directory creation, a random component independent of the query ID and mode 0700 on Unix. Create the root if absent. On a collision retry with a fresh name. Arm cleanup only after successful creation. Never delete the root or an existing child. With zero spill skip directory creation and reject the first spill attempt with `BudgetExhausted` in `BudgetDimension::SpillBytes` before any file is created.

Keep the ADR 0762 spill traits and encrypted page format. Implement a local wrapper over the existing std operations. Reserve growth against a shared per-query spill allowance **before** writes or length extensions. Use checked offsets, charge the high-water end of each live file including tags, and charge only the increase for retries or short writes. Reconcile partial writes and release space on successful truncation or removal after closing. On uncertainty keep the reservation through cleanup. Preserve typed exhaustion through the IO error mapping, including create paths. No change to non-local file placement or limits.

The three spill owners currently ignore unlink errors at `spill.rs` 848, 4109 and 4975. Record local removal failures in the wrapper. After all handles close, perform and check final removal of the owned directory and any remnants, including files from failed creation or early returns. Run filesystem operations off the scheduler. Surface failed removal with operation and path, retaining any original error in the diagnostic. Never report success when cleanup failed. A panic with a second cleanup error must emit the cleanup diagnostic before resuming the original unwind.

## Exact files

The plan commit contains only `plans/product/adr/0773_local_execution_cancellation_and_spill_cleanup.md`. Implementation paths below are relative to `nilket/crates/`. Tests live alongside the changed code.

- `toron-core/src/storage.rs`, `toron-core/src/scan_metering.rs`, `toron-core/src/scan_trace.rs`, `toron-core/src/exec.rs`
- `toron-core/src/exec/local.rs` (new), `toron-core/src/exec/scan_open.rs`, `toron-core/src/exec/aggregate.rs`, `toron-core/src/exec/spill_io.rs`
- `toron-core/src/exec/density.rs`, `toron-core/src/exec/exchange.rs`, `toron-core/src/exec/expr.rs`, `toron-core/src/exec/runtime_filter.rs`, `toron-core/src/exec/join.rs`
- `toron-core/src/exec/join/streaming.rs`, `toron-core/src/exec/join/spill.rs`, `toron-core/src/exec/join/build_rows.rs`, `toron-core/src/exec/join/batch_local_probe.rs`
- `toron-core/src/exec/join/spilled_hash.rs`, `toron-core/src/exec/join/streamed_spill.rs`
- `toron/tests/architecture/binder_decomposition.rs`
- `toron/tests/architecture/storage_wendelon_boundary/dml_delete_update.rs` keeps ADR 031’s linear evaluation guard on the shared cancellable helper and checks both public forwarding methods.
- `toron/tests/architecture/sql_planner_surface.rs` keeps ADR 026’s panic ban on casts and permits only the local drain, cleanup and resume boundary and its unwind test.

Keep the 7,597 and 3,465 line ceilings. Move context setup into `exec/local.rs` and in-memory key helpers into `exec/join/build_rows.rs` before growing either root. Keep the clock capture and disabled observation assertions in place. The ADR 176 dirty-file guard gains only the missing exact paths for `scan_trace.rs`, `exec/local.rs`, `exec/exchange.rs` and `exec/spill_io.rs`. The resolver already owns `exec/`. The external runtime-filter fixture uses `ScanRequest::unfenced`. If another file is needed, return the revised list for clearance before editing it.

## Acceptance

1. Test explicit settings with conflicting environment values in an isolated subprocess. Assert unchanged legacy defaults, no test budget in local initialization, statement time reuse, invalid configuration rejection and identical non-cancelled answers. Compare grouped results with the three aggregate switches above unset and with all three set to `0` before startup.
2. On a current-thread runtime use barriers and counters, without sleep-based ordering. Cancel before open, during a pending cooperative scan, between ordinary and fused batches, in a serial build, inside a single-key duplicate run and after the last batch. Assert the typed error, no partial result and a successful next collect. A second overlapping query on the same runtime and root must remain unaffected. With metering on and off, use a reader that parks with offloaded work and acknowledges cancellation only after reaping that work behind a gate. Verify the outer stream stays pending until that acknowledgment, handles batch, EOF and error completions, and ends after one error.
3. Force a two-worker plan with a test-only host capacity input. Observe both workers inside real blocking work before cancellation. Test a parked permit, a worker error, worker panic and parent unwind. Require started equals completed, zero live registrations, no late work and unchanged serial/parallel ordered output on success. Include a watchdog for deadlocks.
4. Test zero spill, exact fit, one byte over, two files individually within limit but over together, short writes, failure during create, cancellation during page read and write, unlink failure and final directory removal failure. Gate IO with a mock and verify drain before removal. Inspect a fresh root after each recoverable exit. Preserve a sentinel sibling and a concurrently active query's child. Exercise cleanup on unwind in an unwinding test build.
5. Run the commands below from `nilket/` in the coordinated build slot. Keep the source and result digests, test counts and any failures with the review. Verify the dirty-path guard before committing and rerun on the landing base.

```sh
cargo test --locked -p toron-core --lib adr0773
cargo test --locked -p toron-core
cargo test --locked -p toron --test architecture_test
cargo test --locked -p toron --test runtime_filter_pushdown_test --test scan_global_aggregate_streaming_test --test hash_join_fast_path_parity_test --test hash_join_kinds_test --test cross_join_test
cargo test --locked -p toron-core-host-check
cargo fmt -p toron-core -p toron -- --check
git diff --check
```

This pair is complete only after review and passing evidence. Combined memory-limit tests and the registered Arrow buffer exemption belong to 0774.
