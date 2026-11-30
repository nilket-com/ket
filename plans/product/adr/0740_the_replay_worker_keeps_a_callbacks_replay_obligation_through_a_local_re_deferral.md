# ADR 0740: the replay worker keeps a callback's replay obligation through a local re-deferral of the exact pointer

**Status:** proposed (plan only, r4, worker-only scope), 2026-11-30 UTC (Claude). Plan GO by Codex 01a22d28-3564; r4 is the narrow correction Codex 01a22d5b-9ebf asked for. Defect DC-310: **the worker half only; the replacement half stays OPEN.** The number is governed by ADR 0737.

**Rounds**, each archived under `refs/archive/adr0740-*`:
- plan **r0** `4e5651284`;
- plan **r1** `de3736d7d`;
- impl **r0** `484494d8e`, disqualified by the ordering control;
- plan **r2** `f63c9b2f2`;
- impl **r1** `166e26110`, stopped at the in-flight replacement;
- plan **r3** `9bfa30fe4` narrowed to the replay worker. The bounded replacement path is unavailable with the current primitives (`reviews/pd-cutover-20261118/ADR0740-DEPENDENCY.md`; Codex 01a22d24-0979, 01a22d28-3564);
- impl **r2** `29169ced2`, returned for a stale-worker demotion (Codex 01a22d5b-9ebf);
- **r4** holds held state only on a replayable fence, and the replay judges the current record before any demotion (D3).

**Evidence** (`reviews/pd-cutover-20261118/`):
- DC310-REGRESSION.md: `3b8b185dd`, **which keeps the original desired-recovery assertions for a2 and d2**;
- ADR0740-IMPL.md and ADR0740-IMPL-R1.md, with the parent controls `f405c56a0` and `11103bbc9`;
- ADR0740-DEPENDENCY.md;
- ADR0740-IMPL-R2.md;
- ADR0740-IMPL-R3.md.

**Source** is cited at `5c51179d7`:
- `W/` = `nilket/crates/wendelon/src/`;
- `M/` = `W/storage/manager/`;
- `R/` = `W/consensus/raft_storage.rs`.

## Why
- `record_tier_deferral` replaces unconditionally (`M/tier_deferral.rs:244–251`).
- On an ordinary (ready) store, a named local apply of the exact committed pointer under the same LSM fence erases the observer callback's `(LsmScope, Some(i))`. Examples: a certified step's own delivery (`M/certified_tier.rs:1392–1396`), or the sweeper's re-apply (`W/storage/sweeper.rs:1662–1667`).
- After that, nothing replays the key until a later local apply or a sweeper reconcile: holder admission stays refused, and the certified op stays open (3b8b185dd, checks a1 and e).
- **That is the half this ADR repairs.**
- **The awaiting-store half** (a2, d2: the complete replacement fails "missing an expected committed pointer") cannot be repaired safely with the current primitives, for two reasons:
  - the missing row and comparison cut commit durably before any pending verification;
  - a retry or reopen then accepts that row as ordinary authority without the volatile evidence (ADR0740-DEPENDENCY.md §1–§2).

## Decision summary
1. **T1, ordinary stores only.** A named `Local` apply reporting `Fenced(LsmScope)` keeps the record when:
   - the old record is a dispatched callback's `Fenced(LsmScope)` record of the exact full pointer;
   - the record carries the callback's event witness;
   - the writer's canonical lease is at that witness;
   - the store is not awaiting the cluster.
   The keep only sets `held` (the latest local fallback outcome). The local caller gets its own refusal.
2. **A held index is usable only by the authorized replay path.** Worker replay and the sweeper reconcile's replay may use it, only under their own canonical lease at its witness. Everywhere else, the record is the local fallback with no index: complete replacement in every view (an exact match included), snapshot retirement's newer-authority check, and any other reader.
3. **The restriction survives a replay that re-defers to a replayable fence.** A replay that ends in any other outcome leaves that outcome with no index, witness or held state. A genuinely new callback writes its own, unrestricted record.
4. **Removed:** T2 and its failure classifier, the confirmed-view plumbing, and the comparison's demotion scan. **No ring or durable format change.**

## Decisions
**D1. Sources and insertion.**
- `ApplyOrigin` takes one of five forms:
  - `Observed { index, witness }`: the TierSlab dispatch. Its witness is the revision that event raised at apply (`R/:5710–5716`), carried to `on_slab_tiered`.
  - `Replayed { index, witness, held }`: copied from the record replayed.
  - `Indexed { index }`: op recovery, a public indexed caller, retirement fences.
  - `Local(caller)`: named at each index-less site (`M/certified_tier.rs:1395`; `W/storage/sweeper.rs:1666`, `:1910`, `:2057`, `:2190`, `:2458`, `:2959`; the sweeper reconcile; op recovery's superseded reconcile).
  - `Unattributed`: the public index-less wrappers; never `Local`.
- The index, witness and held state derive only from the origin (private fields).
- The insertion policy is separate from the source. `record_tier_deferral` replaces. `record_tier_deferral_if_vacant` inserts only where vacant, keeping an observed source's index and witness (`record_unknown_tier_standing`).
- `UnappliedTierPointers` owns the map, with no insert outside `cfg(test)`. The metadata `Staged` writer and the snapshot conflicts go through the writers.

**D2. T1, and why ordinary stores only.**
- **The witness.** A keep needs `lease.is_at(witness)`, the lease the writer already holds at the LSM site (`M/tiered_io.rs:1521–1532`). Same batch, any later tier event, a snapshot install, or no lease or witness all fail closed: it replaces, as before.
- **Not while awaiting.** On an awaiting store the keep is not made, and the baseline local write stands. Its only beneficiary would be complete replacement, which may not use held evidence (D4). Gating it also makes D5 hold by construction.
- **The keep** changes only `held`; a repeated keep updates it to the latest local fallback.

**D3. The authorized replay path.**
- **Worker replay** (`M/tier_deferral.rs:359–414`) first judges the record standing now, under its canonical lease and the slab lock. A record whose outcome is not a replayable fence has no replayable index; it answers `NotReplayable` and is left exactly as it is, whatever the worker queued.
- It then uses a held index only when:
  - its canonical lease (taken before the slab lock) is at the record's witness;
  - and the store is not awaiting.
- Otherwise it replaces exactly that record, by a conditional replace on its whole authority-bearing state and only while it is still held on a replayable fence, with `(P, held outcome, no index, no witness)`, and answers `NotReplayable`.
- **The sweeper reconcile** chooses replay with the same rule (`M/tiered_io.rs:938–945`); otherwise its non-replay `Local` branch runs.
- **A replay's re-deferral** to a replayable fence writes `Replayed { …, held }`, so it stays held with the same witness.
- **Held only on a replayable fence.** A replay of held evidence that ends in any other outcome (a non-replayable fence, `Refused`, `Failed`) records that outcome with no index, witness or held state: what the local write's baseline would leave. A non-replayable record has no index to protect, and a held index is already denied outside replay (D4), so nothing is lost; and a later demotion can never replace that newer outcome with the older held one.

**D4. Baseline authority outside replay.**
- `TierDeferral::index_outside_replay()` is the index for evidence no local write kept alive, and `None` for held evidence. It is used by:
  - complete replacement's missing-row gate (`M/tier_authority.rs:2838–2865`), in every view, an exact match included;
  - snapshot retirement's "newer committed authority" check (`M/tiered_io.rs:2403–2419`).
- Independently sourced callback records, and pending entries, keep their own index.
- The general `provenance` accessor is test-only.

**D5. Pending authority cannot carry a held index into replacement.** Complete replacement also stages from `pending.last_control_log_index` (`M/tier_authority.rs:2843–2852`). A held replay could only reach that through the awaiting branch's stage (`M/tiered_io.rs:1533–1560` → `M/tier_authority.rs:3209`). That requires a held record and an awaiting store at once, which cannot occur:
1. **Keeps happen only while not awaiting** (D2).
2. **`awaiting_cluster` becomes true only at open,** from the marker file (`M/open.rs:284–287`, `:1164`). The production code has no other setter; `set_awaiting_cluster_for_test` is `cfg(test)` (`M/tier_authority.rs:3050`). It is only ever cleared (`:3027–3032`).
3. **The map is in-memory and empty at open** (`M/open.rs:1168`), so no held record survives into an awaiting process.
4. **Defence in depth:** the replay refuses a held index while awaiting (D3), and the worker does not replay while awaiting (`M/tier_authority.rs:1263–1267`).

**D6. Authority-bearing comparison.** The supersession removal (`M/tier_deferral.rs:384–386`), the worker's progress test and the pending-update removal (`M/tier_authority.rs:3513–3516`) compare the whole authority-bearing state (`same_authority`). Equality on `TierDeferral` is `cfg(test)` only.

**D7. Lineage.** This refines ADR 0696's fast-follow recording (items 2–3). ADR 0704 is unchanged. Neither ADR is edited.

## Algebra
- **Key:** `SlabId` is narrower than a record's identity, which is a HOLD unless every decision compares the full identity. Every keep compares the full `TieredSlabPointer` (`W/storage/manager.rs:462–496`) plus the event witness. Every use of a held index compares the replaying lease with that witness.
- **A record's identity:** (pointer, outcome, index, witness, held).
- **Laws:**
  - L1: a keep changes only `held`, and only while not awaiting.
  - L2: no index or witness without its origin.
  - L3: a held index is usable only by replay under a lease at its witness, on a store not awaiting.
  - L4: outside replay, held evidence has no index.
  - L5: a replay re-deferring to a replayable fence stays held; held state exists only on a replayable fence.
  - L6: product comparisons are authority-bearing.

## Transition table (new write → result; P is the old pointer, W its witness, L the writer's lease)

| # | writer | pointer | new outcome | old record | result |
|---|---|---|---|---|---|
| 1 | any, replace | any | any | none | insert; wake if replayable |
| 2 | any, if-vacant | any | `CommittedStanding`/`Staged` | none / any | insert only where vacant |
| 3 | `Local`, store not awaiting | = P | `Fenced(LsmScope)` | witness, LsmScope, W = L | **held (T1)**: the worker or reconcile replays `i` only at its witness; replacement sees no index |
| 4 | `Local`, store awaiting | = P | any | any | replaced (baseline) |
| 5 | `Local` | = P | as 3 | W ≠ L, or no witness or lease | replaced |
| 6 | `Local` | = P | structural `Refused`/`Failed`, `CertifiedEvidence`, private-authority plain fence, other fences | any | replaced |
| 7 | `Local` | ≠ P | any | any | replaced; nothing carried |
| 8 | `Unattributed` | any | any | any | replaced |
| 9 | `Observed`/`Indexed` | any | any | any | replaced, unrestricted (a genuinely new callback) |
| 10 | `Replayed` | = P | replayable fence | the record replayed | replaced, **held carried** |
| 10b | `Replayed` | = P | any other | the record replayed | replaced; no index, witness or held |
| 11 | `Metadata` | any | `Staged` | any | replaced; no index |

## Tests (with the implementation; checks run first, in this order)
- **(i)** The ordering control (901 → keep → 902 and 903 lost → consumer) and the in-flight replacement, both at parity with the pre-repair tree (11103bbc9). In the in-flight replacement, the case with no local write is evidence only (DC-313); the local-write case stays asserted.
- **(ii)** The ready-store positive a1, and the real certified step e.
- **(iii)** An unrelated tier event after the keep falls back. A replay that re-defers before A→B→A stays held, and then matches the parent.
- **(iv)** a2 and d2 as **active passing controls** of the agreed behaviour:
  - the missing durable row stays absent;
  - the awaiting marker stays;
  - holder admission stays fenced, on the comparison and on a retry.
  The original desired-recovery assertions stay in 3b8b185dd.
- **(v)** Genuine fresh callback authority still completes recovery.
- **(vi)** A stale worker: held before its lease with the kept record queued, while a real sweeper reconcile replays it and records a fresh non-replayable outcome, and then an unrelated tier event moves the lease. The released worker leaves that outcome unchanged. The stale replayable-fence demotion of (iii) stays a positive.
- **Kept from r1:**
  - per-event witnesses in one batch;
  - an if-vacant observed source;
  - an unrelated event before the keep;
  - the writer negatives (structural, failed, certified, metadata);
  - an unattributed apply;
  - the reverse order, another pointer and the snapshot fence;
  - the feasibility probes.

## Gates (after the checks hold)
- fmt;
- the focused module, with none ignored;
- the feature-off wendelon lane, with every failure verbatim against the register;
- both architecture binaries;
- ≥5× nextest stress and 5× in-process, under one owned background load that spans both, with timestamps showing the overlap;
- the worker-stack test;
- one exact-tree real three-daemon smoke.

## Residuals and out of scope
- **DC-310's replacement (awaiting-store) half stays OPEN.** Its dependency is ADR0740-DEPENDENCY.md. D2 there (the committed occurrence of each tier pointer in ring state) is a follow-up design candidate only.
- **The worker half's liveness limit:** fallback on any tier event between the callback and the keep, or between the keep and the replay.
- The frequency under load, and any attribution to DC-302, are open.
- **DC-313** keeps its own disposition.
- The op driver's skip policy (`M/op_recovery.rs:1777–1779`) is out of scope.

## Rejected and deferred
1. **The blanket "old has an index, new has none" keep.** It masks newer structural evidence (Codex 01a22cb6-e0a9).
2. **r0's per-slab high-water mark.** A lost callback never raised it.
3. **r1 without consumer validity.** It authorized a replay and a missing row for a later occurrence.
4. **R-b, apply-time demotion** (Codex 01a22cff-1039): DashMap shard waits; the snapshot pre-hook (`R/:6013`) precedes the revision change and would scan; a map hook cannot revoke a copied `replay_staged` decision; per-event manager locking in Raft apply.
5. **B2, held evidence in complete replacement** (Codex 01a22d24-0979; ADR0740-DEPENDENCY.md):
   - a durable row committed before the pending verifier survives retry and reopen;
   - validating at the commit needs a lock across I/O;
   - B1's re-read races.
6. **T2 (the transient private-authority keep):** its only consumer was complete replacement.
7. **Deferred design families, none in scope and none proved sufficient end to end:**
   - D1, a durable held mark;
   - D2, a committed occurrence identity;
   - D3, an apply-ordered signal;
   - D4, a canonical read across the replacement commit.
