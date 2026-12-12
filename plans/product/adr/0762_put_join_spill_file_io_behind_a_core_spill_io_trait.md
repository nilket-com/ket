# ADR 0762: Put join spill file IO behind a core spill IO trait

This is step S3-III-IO of ADR 0748 (R0, toron-core), planned on main 4bc0f9e9 (S3-III-T2, ADR 0761, pushed).

**Approval:**
- S3-III's scope r2 was approved 3/3 by Claude, Codex and Gemini: the order L, K, T, IO, F, with IO as "probe, then ADR", and any API delta needing an ADR 0748 amendment voted 3/3.
- The IO probe was approved 3/3 in round 2: Codex 47351, Gemini 47354.
- This plan, including its amendment to ADR 0748 (below), needs its own 3/3, and IO's build packet gets its own vote.

## Context
**The nine rows.** IO takes the last rows of core_boundary_crossings.tsv (25 at main) outside the facade:
- exec.rs, prod, 4 rows: `wendelon::storage::{AsyncFileOps, BlockingFileOps, FileHandle, OpenFlags}`, the import at exec.rs:65;
- spill.rs, test, 2 rows: `wendelon::storage::{AlignedBuf, DirectoryEntry}` (:5450);
- spill_placement.rs, test, 1 row: `wendelon::storage::BlockingFileOps` (:26);
- streaming.rs, test, 2 rows: `wendelon::storage::AlignedBuf` and `wendelon::storage::DirectoryEntry`, written inline in a mock's signatures.

**What core does with file IO** (probe r2, at main):
- Core's production code calls 7 of `AsyncFileOps`'s methods, all in exec/join/spill.rs: `open` (3 sites, each with read, write and create_new, never direct), `read_plain_at`, `write_plain_at`, `set_len`, `fdatasync`, `create_dir_all` and `unlink`.
- It never uses `AlignedBuf`, `O_DIRECT`, `FileHandle::identity`, `raw_fd` or the owned-admission methods.
- exec.rs, join.rs, spilled_hash.rs, streamed_spill.rs and streaming.rs only carry the `Arc<dyn AsyncFileOps>` along. The three spill structs (`SpilledJoinBuild` :527, `SpilledInnerJoinBuild` :2049 and the one at :4457) each hold `file_ops: Arc<dyn AsyncFileOps>` and `file: FileHandle`. Five page helpers (:5038-5180) take `(file_ops: &dyn AsyncFileOps, file: &FileHandle)`.
- toron's server/spill.rs and lib.rs:104 use `AsyncFileOps` too, but they are adapter files and do not change.

**The only backend in use.** `ExecutionContext`'s default (exec.rs:265) is `Arc::new(BlockingFileOps)`, the unowned const. Every caller of `with_join_spill_store` passes the same backend, except one test mock:
- toron-tpch/src/lib.rs:4978;
- spill_placement.rs:67;
- streaming.rs:28554, :28970 and :30422;
- streaming.rs:31286, which passes `CountingFileOps`, a test mock that counts `read_plain_at`.

No production path passes an io_uring or an owned backend into spill.

**BlockingFileOps, unowned, for these 7 methods.** Each op is one `tokio::task::spawn_blocking` around one std call; a join error maps to `"blocking file op task failed: {err}"`:
- `open`: `OpenOptions` with the flags, `.open(path)`, then `FileHandle::new`, which calls `file.metadata()?` for ADR 0131's identity and fails if it fails;
- the per-file ops (`read_plain_at`, `write_plain_at`, `set_len`, `fdatasync`) call `handle.try_clone()?` on the calling task, then do the std call (`FileExt::read_at` with `truncate`, `FileExt::write_at`, `set_len`, `sync_data`) in the blocking closure;
- `create_dir_all` and `unlink` call `std::fs::create_dir_all` and `std::fs::remove_file`.

The owner permit is `None`, so it is a no-op. The closure also carries Wendelon's `finality_observation::current_work()`. That task-local is set only by Wendelon's `pub(crate)` `with_work` and `carry_work`, which never wrap a Toron execution future, so it is `None` on every spill call.

**The public method.** `ExecutionContext::with_join_spill_store(self, file_ops: Arc<dyn AsyncFileOps>, spill_dir: PathBuf) -> Self` is `pub` (exec.rs:331). Outside toron it is called once, at toron-tpch/src/lib.rs:4978, which names `wendelon::storage::BlockingFileOps` inline. toron-tpch's `adr430_tpch_execution_paths_share_disk_backed_join_spill_placement` asserts that lib.rs contains `".with_join_spill_store("`. There are no method-path uses. Everything else that carries the trait object is `pub(in crate::exec)` or private.

**Guards that read this code.**
- scheduler_dispatch.rs's `g19_join_hash_spill_uses_m10_async_file_ops` (:1035-1062) reads `exec_source()` (exec.rs and every file under exec/) and the slice from `struct SpilledJoinBuild` to `fn encode_join_spill_page`. In the whole source it requires `use wendelon::storage::{AsyncFileOps`. In the slice it requires `Arc<dyn AsyncFileOps>`, `.open(`, `.write_plain_at(`, `.read_plain_at(`, `.fdatasync(` and `.unlink(`, and it forbids `std::fs::remove_file`, `OpenOptions::new`, `.seek(`, `.read_exact(` and `.write_all(`.
- core_boundary.rs's `core_boundary_guard_catches_each_control` (:841-852) takes a listed `test` row from the committed list, moves its import out of its gate, and expects a new `prod` row. With no `test` row left, its `.expect` panics.

## Decision
- **D1. Core's spill IO module.** A new file, exec/spill_io.rs (core, under CORE_DIRS' `exec/`), defines two `#[async_trait]` traits sized to the 7 calls, and their std implementation:

  ```rust
  pub trait SpillFileOps: Send + Sync {
      async fn create_new(&self, path: &Path) -> std::io::Result<Arc<dyn SpillFile>>;
      async fn create_dir_all(&self, path: &Path) -> std::io::Result<()>;
      async fn unlink(&self, path: &Path) -> std::io::Result<()>;
  }
  pub trait SpillFile: Send + Sync {
      async fn read_plain_at(&self, offset: u64, len: usize) -> std::io::Result<Vec<u8>>;
      async fn write_plain_at(&self, offset: u64, bytes: Vec<u8>) -> std::io::Result<usize>;
      async fn set_len(&self, len: u64) -> std::io::Result<()>;
      async fn fdatasync(&self) -> std::io::Result<()>;
  }
  pub struct StdSpillFileOps;
  ```

  `StdSpillFileOps` repeats unowned `BlockingFileOps`' calls exactly:
  - `create_new` opens with `OpenOptions` read, write and create_new, then calls `file.metadata()?` and discards the result, in the same blocking closure. That keeps the failure path of `FileHandle::new` (probe r2: kept 3/3). It returns a private `StdSpillFile` holding `Arc<std::fs::File>`.
  - Each per-file op calls `try_clone()?` on the calling task, then runs the same std call in `spawn_blocking`.
  - `create_dir_all` and `unlink` run `std::fs::create_dir_all` and `std::fs::remove_file`.
  - A join error maps to `std::io::Error::other(format!("blocking file op task failed: {err}"))`.

  The file is unix-only through `std::os::unix::fs::FileExt`, as today's code is. Per call there is one dynamic call and one boxed future, as today.
- **D2. Core uses it.**
  - exec.rs declares `mod spill_io;`, and line 65 becomes `pub use spill_io::{SpillFile, SpillFileOps, StdSpillFileOps};`. That is the public path `toron::exec::{SpillFile, SpillFileOps, StdSpillFileOps}`. The `use super::*` chains bring the names into exec's submodules, as the Wendelon names were brought before.
  - `join_spill_file_ops` becomes `Arc<dyn SpillFileOps>`, defaulting to `Arc::new(StdSpillFileOps)`.
  - Every `Arc<dyn AsyncFileOps>` in core becomes `Arc<dyn SpillFileOps>`.
  - In spill.rs:
    - each spill struct's `file: FileHandle` becomes `file: Arc<dyn SpillFile>`;
    - each `file_ops.open(&path, OpenFlags { read, write, create_new, .. })` becomes `file_ops.create_new(&path)`;
    - `self.file_ops.set_len(&self.file, n)` and `self.file_ops.fdatasync(&self.file)` become `self.file.set_len(n)` and `self.file.fdatasync()`.
  - The five page helpers drop their `file_ops` parameter and take `file: &dyn SpillFile`. Their calls change to match: `file_ops.read_plain_at(file, …)` becomes `file.read_plain_at(…)`, and so on.

  Error text, the order of calls, retries and the partial-read and partial-write loops are unchanged.
- **D3. The tests keep their backends and their mocks.**
  - Every core test's `BlockingFileOps` becomes `StdSpillFileOps`. spill_placement.rs's test import becomes `use crate::exec::StdSpillFileOps;`.
  - spill.rs's `CoalescedFaultFileOps` and streaming.rs's `CountingFileOps` implement `SpillFileOps`, wrapping `StdSpillFileOps`. Their `create_new` returns a wrapping `SpillFile`.
  - State is shared through an `Arc` with every file a mock opens:
    - `CoalescedFaultFileOps`' one-shot `fired` flag is one `Arc<AtomicBool>`, shared by the ops object and every file it opens. Its three faults stay where they were: Write on `SpillFile::write_plain_at`, Finish on `SpillFile::fdatasync`, Cleanup on `SpillFileOps::unlink`. The same messages are returned.
    - `CountingFileOps`' read counter is one `Arc<AtomicU64>`, shared with the files it opens. Its injection through `with_join_spill_store` stays.
  - spill.rs's `use wendelon::storage::{AlignedBuf, DirectoryEntry};` goes, and so do the mocks' methods that `SpillFileOps` does not have.
- **D4. The API delta, and the amendment to ADR 0748.**
  - `ExecutionContext::with_join_spill_store` takes `Arc<dyn SpillFileOps>`. toron::exec gains the three public names.
  - toron-tpch/src/lib.rs:4978 passes `Arc::new(toron::exec::StdSpillFileOps)`. That makes the same calls on the same unowned backend. Its architecture assertion still holds.
  - No shape keeps the old signature: an inherent method cannot take Wendelon's trait object without naming Wendelon, and after S4 the orphan rule bars an implementation for `Arc<dyn wendelon::storage::AsyncFileOps>`.
  - A caller outside the workspace that passes its own `AsyncFileOps` must wrap it in a `SpillFileOps`.

  **Amendment to ADR 0748.** The vote on this ADR approves these changes to ADR 0748, as ADR 0750's vote did for its delta. ADR 0748's text is not edited:
  - **:7 and :378** ("one declared change to the public Rust API"; out of scope: "any API change beyond the declared StorageError payload delta") gain a second declared delta: `with_join_spill_store`'s parameter type, and the three new public names.
  - **:137** ("toron-tpch ... compile unchanged"): toron-tpch changes one line, lib.rs:4978.
  - **:167 and :325** ("the adapter wires it in"; "the Wendelon one in the adapter") are deferred. No caller wires a Wendelon backend into spill today, so R0 adds none. An adapter `SpillFileOps` over Wendelon's `AsyncFileOps` (io_uring, or owned write admission) is added when a caller needs one, under its own ADR.
  - **:213** (the declared delta's form) gains the compile controls below. As with the StorageError delta, they are reviewed in the build packet.
- **D5. G19 follows the boundary.** `g19_join_hash_spill_uses_m10_async_file_ops` keeps its name, its slice and its forbidden list. Its positive needles change:
  - in the source: `pub trait SpillFileOps`, `pub trait SpillFile` and `mod spill_io;`, replacing `use wendelon::storage::{AsyncFileOps`;
  - in the slice: `Arc<dyn SpillFileOps>`, `Arc<dyn SpillFile>` and `.create_new(` (replacing `Arc<dyn AsyncFileOps>` and `.open(`), with `.write_plain_at(`, `.read_plain_at(`, `.fdatasync(` and `.unlink(` kept, and `.set_len(` and `.create_dir_all(` added.

  The forbidden list still applies to the slice only. `StdSpillFileOps`' `OpenOptions::new` is in spill_io.rs, which is outside the slice. A comment names this ADR as the reason for the change.
- **D6. core_boundary's gated-import control becomes synthetic.** `core_boundary_guard_catches_each_control` no longer takes a listed `test` row. It uses a fixed file, exec/join/spill.rs, the file the last listed test import lived in, and a fixed import, `use wendelon::storage::AlignedBuf;`:
  - The import is inserted right after the file's one `#[cfg(test)]\nmod tests {` line. The control expects exactly one new row: `exec/join/spill.rs`, `test`, `extern:wendelon`, `wendelon::storage::AlignedBuf`.
  - The same import is then inserted at the top of the file, outside the gate. The control expects the same crossing as exactly one new `prod` row. This is the old control's case, a gated import moved out of its gate.

  Each case asserts that the gate line is found exactly once, so the control cannot pass vacuously. The stale-row control (`prod_row`) is unchanged; the 16 facade rows feed it until F1.
- **D7. The ratchet.** The 9 rows leave core_boundary_crossings.tsv and none is added: 25 rows go to 16, which are F's 16 facade rows.

## S4 handoff
exec/spill_io.rs moves with exec/ into toron-core. `toron::exec::{SpillFile, SpillFileOps, StdSpillFileOps}` stays a path through toron's re-export of `exec`. A Wendelon spill backend, when one is needed, goes in the adapter crate (D4).

## Verification
IO's build packet runs the gate T2's did. These checks are specific to IO:
- **The change set:** the plan record, the new exec/spill_io.rs, and these changed files:
  - exec.rs, exec/join.rs, spill.rs, spilled_hash.rs, streamed_spill.rs, streaming.rs and spill_placement.rs;
  - toron-tpch/src/lib.rs;
  - scheduler_dispatch.rs, core_boundary.rs and core_boundary_crossings.tsv.

  No fixture file changes. No file outside toron and toron-tpch changes.
- **A static check (check_io.py), independent of the generator.** It requires:
  - spill_io.rs's traits and methods exactly as D1, `StdSpillFileOps`' op bodies as D1 (`metadata()?` in the open closure, `try_clone()?` before every per-file spawn, the join-error text);
  - no `wendelon` name left in any core file's production text, and none in its tests;
  - in core, every changed line is one of D2's or D3's rewrites. Each rewrite is listed by form, and no line elsewhere changes;
  - the three `"… spill open failed: {error}"` messages, the `join_spill_io_error` calls and the page helpers' loops unchanged, token for token apart from D2's parameters;
  - D3's mocks: each fault and the counter on the method named in D3, with `Arc`-shared state;
  - D5's and D6's guard text, and D7's 9 rows out with none added.

  Rehearsed controls, each shown to fail:
  - a dropped `metadata()?`;
  - a mock fault moved to another method;
  - an unshared `fired` flag;
  - an `OpenOptions::new` inserted into G19's slice with every positive needle kept, which must fail on the forbidden call (static check and G19 both).
- **Regeneration:** the generator on main's tree, then rustfmt, gives the final files byte for byte.
- **The API controls (D4), compiled on bigfoot.** Each is a copy of toron-tpch with one line changed, checked with `cargo check -p toron-tpch`:
  - lib.rs:4978 restored to `Arc::new(wendelon::storage::BlockingFileOps)` must fail with E0277: `BlockingFileOps` does not implement `SpillFileOps`, required for the cast to `Arc<dyn SpillFileOps>`. There must be no unresolved-name error;
  - `Arc::new(StdSpillFileOps)` without its path must fail with E0425 (unresolved value) only;
  - the committed line compiles.
- **The test-code audit and the reference search** (T2's tools, workspace-wide). The search covers every name spill_io.rs defines, the removed Wendelon names and every changed core file's path. Every hit is accounted for in the packet.
- **The crossing scan:** 25 at main, equal to the committed list; 16 at the final commit, equal to the committed list; exactly D7's 9 rows removed.
- **The nilket lane** with an empty allowlist. These required tests must each be reported ok exactly once:
  - `coalesced_index_at_flush_fails_closed_on_write_finish_insert_and_cleanup_errors`;
  - `sequential_partitioned_scan_build_loads_spill_pages_once_for_repeated_matches`;
  - the 5 spill_placement tests;
  - `committed_partition_reservoir_budget_failure_is_loud_and_cleans_scratch`;
  - `g19_join_hash_spill_uses_m10_async_file_ops`;
  - the four core_boundary tests;
  - toron-tpch's `adr430_tpch_execution_paths_share_disk_backed_join_spill_placement`.

  The lane's pass count equals T2's (12640). No test is added or removed.
- **Clippy, the diagnostic check and the fixture captures**, as in T2.
- **Performance.** The default path makes the same calls with the same dispatch depth. ADR 0748's spill-hot-path risk is measured by the strix pair. The SF8 cells that do not spill do not reach this code.

## Out of scope
- A Wendelon or io_uring spill backend (D4: deferred).
- toron's server/spill.rs and its `SpillManager`, which are adapter code.
- The facade list (F1), and S4.
- Any change to what spill writes: page format, encryption, paths, cleanup.
