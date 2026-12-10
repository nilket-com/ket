# ADR 0014: the render loop hands line-index persistence to a writer

Status: proposed. Subjects: `plan: adr 0014 libaryon …`, `impl: adr 0014 libaryon …`. Drafted for PD-35 (with PD-33
folded in) and reviewed with Codex and Gemini over chatd (draft r1 was numbered product 0750).

## Context

PD-35 (and PD-33, folded in) is a set of timeouts in libaryon's lib tests, seen only under the parallel lanes. The
families are F1 (system.rs:4994 "expected viewport after command"), F2 (the other system.rs viewport waits, including
PD-33's :4906), F3 (runtime.rs:6531) and others.

D1 (static reading) found the following:
- `render_frame` (engine/render.rs:214-216) calls `svp::ingest::persist_line_index` on the engine's run loop, for every
  root in `drain_metric_inflations()`, before the frame is sent on `tx_view`.
- `persist_line_index` builds a `SparseLineIndex` from the registry, then calls `create_dir_all` and
  `SparseLineIndex::save_atomic`.
- `save_atomic` (svp/line_index.rs:128-146) creates the temporary with `create_new`, then writes it, calls `sync_all` and
  renames it into place. Its temporary is `<sidecar>.tmp-<pid>`. On any error it removes that path, even when
  `create_new` failed because another writer in the same process owns it.

D2 (receipt pd35-libaryon-waits-d2-run1, b91264d3) ran r6's ket step 03 under io.max on the root disk (W=2). Only the
line-index cache's location differed between the arms:
- with the cache on ext4, 42, 40 and 44 failures (F1, F2 and F3, with :4906 three times in each run);
- with it on tmpfs, 0, 0 and 0;
- with no throttle, 0, 0 and 0.

Under strace, the sidecar's fsyncs had a median of about 5.4 s and a maximum near 16 s, while the scope's other fsyncs
had a median near 0. This directly measures multi-second syncs on a path placed before frame publication. It does not
pair a blocked frame with a syscall, and r5's own cause is not attributed. Both reviewers accepted that reading.

## Decision

D1. **`render_frame` never persists.** For each inflated root, the loop still builds the `SparseLineIndex` and its
sidecar path from registry state (that needs the registry). It then hands both, as owned immutable data, to a
line-index writer, and goes on to send the frame. During `render_frame`, nothing touches the filesystem for cache
persistence. Opening a file still reads its sidecar on the engine loop
(`load_root_from_path` → `ingest_svp_file` → `load_validated`, svp/ingest.rs:88), as D3 keeps.

D2. **One writer per engine, bounded and non-blocking.**
- The writer is a dedicated thread, started with the engine. Its queue is a map from sidecar path to the latest index,
  so a newer index for the same path replaces a queued one.
- The bound is a fixed number of distinct pending paths. At the bound, a new path is dropped: the cache is
  best-effort, and a later inflation queues it again. Handing work over takes a short lock and never waits on I/O.
- When the engine shuts down, the writer is told to stop. Its queued entries are cleared and the writer is woken, so
  an idle writer, or one finishing a save, exits at once instead of lingering (Gemini). Shutdown does not wait on a
  sync; work still queued is lost, which a cache allows.

D3. **Persistence stays atomic and validated.**
- The writer keeps `save_atomic`'s order: create, write, `sync_all`, rename. A reader still sees either the old
  sidecar or a complete new one.
- Reads stay `load_validated` (identity and checksum), unchanged.
- Each save uses a temporary unique within the process (the pid and a per-process sequence). It removes the temporary
  only if this save created it. The direct `persist_line_index` call that tests use stays synchronous, with the same
  temporary rule.

D4. **Out of scope, tracked separately** (D1 and D2 findings):
- F5 (host.rs:631) timed out once in three CPU-quota runs, in a different test from D1's case; the mechanism is open.
- D1's 75 ms retarget race.
- The wrong hydration comment in `send_cmd_and_recv`.
- Fixtures that drop the DMA-wake receiver.
- Test runs leave thousands of sidecars in the user's `~/.cache/baryon/line-index`. Giving test fixtures their own
  cache root needs the root threaded through ingest. It is a separate change (Gemini).

## Rationale

The cache is an optimisation for reopening large files. Its durability must never decide whether a frame is published.
Moving the work off the loop keeps the sync, so the crash behaviour is the same, while frame publication no longer
waits on the disk. Coalescing by path and dropping at the bound keep the writer from growing without limit, and from
pushing back on the loop under a slow disk.

## Consequences (The "Negatives")

- A sidecar can now land after the frame that triggered it, or not at all if the engine stops first. A reopen soon
  after an edit may cold-ingest instead of warm-loading. That costs speed, not correctness.
- One more thread per engine.
- Under a slow disk, at the bound, some sidecars are not written.

## Validation

- **The decisive control (Codex).** A test-only hook parks the cache save. The control starts with the sidecar absent.
  - It waits for the hook to be entered. It then issues a command with a distinguishable viewport effect.
  - GREEN, with the change: only that command's settled frame counts, and it must arrive before the release. After
    the release and the writer's completion, the sidecar must load with `load_validated`.
  - RED, on main, with the same hook inside the synchronous persist: the same frame is withheld until the release,
    then appears.
  - An earlier queued frame or an old cache file cannot satisfy the control.
- **The bound and coalescing.** With the writer parked: more distinct paths than the bound queue at most the bound, and
  the loop keeps publishing frames. Repeated indexes for one path leave one queued entry, the latest.
- **Shutdown.** An idle writer, and one parked in a save that is then released, both exit when the engine stops.
- **Temporaries.** Two saves of one path in one process use different temporaries. A save whose `create_new` fails
  removes nothing it did not create.
- **Existing tests:** the existing line-index and ingest tests (warm load, validation, the direct persist) unchanged.
- **Checks:** formatting, the pinned Clippy comparison and both architecture binaries.
- **Under load.**
  - D2's harness reruns arms A and Bd (three blocks each, io.max as calibrated) on the fix commit. Arm Bd's sidecar-path
    families (F1, F2, F3) must not appear. Any failure is reported, never dropped.
  - Then one loaded ket and nilket lane run on the combined revision (the 2026-12-08 rule), with no PD-35 or PD-33
    allowance.
