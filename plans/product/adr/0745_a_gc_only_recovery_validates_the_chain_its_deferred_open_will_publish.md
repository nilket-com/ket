# ADR 0745: a GC-only recovery validates the chain its deferred open will publish

Status: proposed, with its implementation, for landing review (Codex 01a23936). Off main, on c50e0f709aaa. It narrows how `open` applies the row-tombstone chain check of ADR 050 while ADR 0696's prune deferral stands. Neither ADR is edited.

## Why
- **The defect (reproduced, diagnostic 374ce4618937).**
  - A certified LSM rewrite completes and copies a row's winning tombstone to its output. Its inputs stay on disk, recorded in the durable manifest as Retired and then DeletePending, until GC removes them.
  - A GC removal of one input has a durable Control intent when the store stops. On the real node this happens through an ordinary orderly close that records the directory clean.
  - At the next open:
    1. The intent is fenced (an operation-linked Control intent, open.rs).
    2. Any unresolved intent turns off `remove_non_live_lsm_rows_from_index` for the whole store (ADR 0696), so every DeletePending input is drained into `key_index` beside its successor.
    3. The aggregate check (`validate_row_tombstone_chain` over every key) then sees the input's copy of the tombstone next to the output's copy and refuses the store: InvalidData "duplicate row tombstone recovered for the same tenant/key".
  - The store cannot be opened. Recovery, which would remove those locations and resolve the GC, never runs.
- **What is not established:** that the historical gate failure took this order, or that wrong data was ever served.

## Decisions
**D1. Positively identified GC-only recovery.** `open` takes the narrower check only when all of these hold:
- index authority is available (a durable snapshot was read);
- the store is not awaiting the cluster;
- at least one install intent remains after local reconciliation;
- every remaining intent's commit is a GC lifecycle commit (`CompactionCommit::is_lsm_gc_lifecycle_commit`: delete-pending marks or removals, and no retire, add or sidecar swap).

Anything else keeps today's check unchanged: no intents, a data install, mixed intents, unavailable authority, or awaiting the cluster.

**D2. The superseded set comes from the durable manifest's typed lifecycle.** A slab is superseded for this check only if it has a durable run whose `SlabState` is not `Live` (`Retired { .. }` or `DeletePending`), and it is not the active slab.
- This is the set `remove_non_live_lsm_rows_from_index` already removes when no intent stands, and the set the deferred open's `remove_rows_of_slabs_no_longer_here` removes once the intents resolve. The check therefore sees exactly the chain the store will publish.
- A slab with no durable run (unknown), the active slab, and every live run are never superseded.

**D3. The projected chain is validated in order.** For each key, a location is left out only if its slab is superseded AND the durable index holds no row for that exact (tenant, key, location). A location with an exact durable row stays in the chain whatever its slab.
- The remaining locations keep their order and are checked by the same rule as `validate_row_tombstone_chain`, through its sequence form `validate_row_tombstone_sequence`: the projection is a filtered iterator, never a copied vector. Adjacency the projection exposes is checked like any other.
- Equal HLCs are not collapsed; nothing is deduplicated.

**D4. Nothing is removed at open on this path.** `key_index` keeps every drained location, as ADR 0696 requires while an intent stands: the GC's recovery reads its own evidence as before. The deferral, the fences and the readiness reasons are unchanged.

**D5. The deferred open validates the final authoritative chain before it publishes.** `finish_deferred_open`:
1. loads the unopened live runs;
2. removes the locations of slabs no longer here;
3. **(new)** checks `validate_row_tombstone_chain` over every key;
4. only then rebuilds the durable mirror and clears `deferred_open`.

A refusal leaves `deferred_open` set: readiness stays refused (`DeferredOpenIncomplete`), the mirror is not rebuilt, and the next pass tries again. Everything that pass redoes is idempotent.

**D6. Readers are fenced until then.**
- From `open` until the deferred open completes: `require_tier_authority_ready` and the holder location admission both refuse while `deferred_open` stands.
- Before an intent resolves: a recovered intent's scope is `keys_unknown` (open's scopes are recovering), which fences private applies.

No new fence is added; the tests show the refusal on this path.

**D7. Kept as they are:**
- the per-slab chain checks in slab recovery and blob recovery;
- the open-time check on every other path;
- delete and resurrection chains;
- `refuse_unaccounted_durable_versions`.

## Boundary
- **How a mixed set arises.** Live paths admit one manifest-changing LSM job at a time:
  - a GC mark waits while another LSM job is unresolved;
  - a data install planned beside a held GC removal races the ring's manifest.

  A mixed set at open therefore comes from durable state rather than live interleaving. The rule must keep the whole check for it whatever produced it.
- **A data install, or a GC intent beside one,** still refuses a store whose unpruned index holds a superseded tombstone copy. Exempting it would need the install's own outcome (it may cancel, and its inputs are then Live), which this rule does not have. **If that shape must recover, it needs broader authority and its own ADR.**
- **The rule is a projection for one check, not a removal.** A superseded location's bytes, rows and runs are left for the GC and the deferred open, which remove them under their own authority.
- **GC shutdown draining is a separate question** (Codex 01a23936): recovery must handle an interrupted store either way.

## Algebra
- **Identity of a version:** (tenant, key, location), with the location's slab, offset, length, HLC and row index. The check keys on the slab only to decide exclusion; it keeps or drops whole locations.
- **Key versus identity:** the superseded set is keyed by slab. It is applied to a location only when the exact (tenant, key, location) has no durable row. A durable row at a superseded slab is a conflict and stays in the chain, so no key narrower than the version's identity decides a version on its own.

## Tests (with the implementation)
1. **Storage, real control ring.**
   - A completed rewrite with a winning tombstone and elided versions, its GC held at the disposal entry and stopped. Then:
     - the store reopens;
     - readers are refused until recovery completes;
     - the ordinary driver and GC sweep resolve it;
     - the tombstone is indexed once in the output;
     - the elided versions are absent;
     - a second reopen gives the same answers.
   - The same with no GC interruption (baseline).
2. **Genuine malformed chains while the GC-only path is active:** two tombstones of one key in live data, same slab and across slabs, refuse the open.
   - **Mixed intents keep the whole check.** The aggregate is the one test 1 opens: the projection accepts it. Beside it stands a distinct operation-linked data install, whose real intent was written by the product at its rename. That intent was set aside while the GC ran and then restored. The open refuses with the duplicate-tombstone InvalidData.
   - The run-state premises of tests 1 and 5 require each input and output they witness to be present, in the expected state.
3. **Unit tests of the rule:**
   - with the D1 gate's inputs false (an intent not GC-only, no authority, awaiting the cluster) there is no superseded set and the full check runs;
   - the active slab and unknown slabs are never superseded;
   - a durable row at a superseded location stays in the chain;
   - adjacency exposed by the projection is refused.
4. **The deferred open refuses a malformed final chain:**
   - `deferred_open` stays set and readiness refused;
   - the mirror is not rebuilt. The witness is a valid row whose durable row was lost before the stop: it stays absent before recovery and after each refusal;
   - a later pass, with the chain repaired, finishes and restores exactly that row.
5. **Node, orderly close:**
   - the certified step completes (job, three elisions);
   - the leader's GC is held at its disposal entry with its GC intent asserted;
   - the close records clean;
   - the reopen succeeds;
   - a read is exact or refused retryably;
   - after recovery the reads are exact, the winners are kept and the obsolete versions are gone;
   - a second reopen answers the same.
6. **Existing controls, unchanged and run with it:**
   - duplicate row tombstones (same slab);
   - cross-slab consecutive tombstones;
   - delete/resurrection recovery;
   - recovery of a valid unmirrored row;
   - tombstone compaction survivors;
   - the per-cut install probes;
   - the ADR 0706 close test.
7. **Mutation controls, never committed:**
   - with D3's projection ignoring the durable-row condition, test 3's conflict case fails;
   - without D5's check, test 4 fails;
   - with the gate in D1 dropped, test 3's mixed case fails;
   - with the open-time classification changed from every intent to any intent, test 2's mixed control fails;
   - with D5's check moved after the durable rebuild (still before readiness), test 4's witness fails.

## Rejected
- **Prune early for GC-only intents.** It would remove locations the GC's recovery may read while its intent stands, and it changes ADR 0696's deferral rather than one check.
- **Skip the chain check while any intent stands.** It would accept a genuinely malformed live chain.
- **Drain GC at close only.** It does not repair a store interrupted by a crash.
