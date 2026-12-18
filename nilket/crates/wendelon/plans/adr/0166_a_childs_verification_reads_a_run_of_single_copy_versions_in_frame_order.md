# ADR 0166. A child's verification reads a run of single-copy versions in frame order

## Status

Proposed on 2026-12-18 (draft 2) on main 060abb72. Found by DC-334 part (a). Shape agreed in chatd 57654 (proposal), 57660 (Codex CHANGES, accepted) and 57664 (Gemini). Draft 2 takes Codex's three text corrections on draft 1 (57678). The lost-UPDATE ADR moves to 0167. Line references are at 060abb72.

This ADR narrows ADR 0128's Scope line "no prelisting and no reordered I/O" and its Rationale "Option 2 over reordering". It does so for one case only: bounded runs of single-copy versions. ADR 0128 is not edited. Everything else in it stays: the per-call set, its entries, the node allowance, the charge, the release order, D3's no-wait fallback, D4's slice lifetime and D5's refusals.

## Evidence

**From the local measurement** (packet `dc334-local-split-r1` b9fb23d5, test-only 3102ef94; receipt `dc334-local-split-r1-run1` 8622274f, one start). One isolated holder, release build, store on tmpfs. The first persist, then the same reservation's Complete retry. Readout confirmed independently by all three reviewers.
- 16,384 rows: verify 287 / 280 ms. 4 distinct frames, 4 frame reads, 0 evictions.
- 65,536 rows: verify 17.92 / 17.78 s, persist 18.95 / 17.78 s.
  - The stored-row phase took 16.83 / 16.69 s. Owner lookup took 858 ms, resolve 206 ms.
  - 16 distinct frames of 4,096 rows. 49,223 frame reads, which is 0.751 per row against 1 − 4/16 = 0.75 for uniform interleaving over the 4-entry set. 49,219 evictions, 16,313 reuses.
  - 201,617,408 rows decoded, which is 49,223 × 4,096. not_kept 0.
  - The largest single held frame was 1,128,328 B by the per-frame counter `peak_held_bytes` (`lsm_driver.rs:5298-5315`: frame capacity + Arrow `get_array_memory_size` + parsed index, for ONE frame). That is neither the sum of the frames held together nor the allowance charge, which uses its own accounting. The allowance's peak (`FrameAllowance::peak`) was not recorded.
- The A1 cluster runs (DC-334, `dc334-diag-run-r1-run1`) saw replica persists of more than 20 s against the 5 s replicate budget. This ADR claims no causal saving and no cluster timing until the release remeasurement below.

**From ADR 0128.** Its evidence had a child of 4,096 rows in 4 frames, and it sized the set at 4 entries because "a child had 4 frames in every shape measured". It listed as open "whether a child's frame count is always the fixture's 4", and it described the cliff: with k of F frames kept, reads fall only to about 1 − k/F of the copies. At 65,536 rows F is 16.

## Context

- `verify_owned_rows_waiting` (`child_writes.rs:1489-1559`) walks the manifest in order. For an ordinary version it does three things:
  - the owner lookup (`index.version_owner`);
  - the version's list admission and locations, and a read of each copy through the call's charged set (`stored_rows_at_version_keeping_frames`, `version_identity.rs:820-839`, then `stored_row_reusing_frame`, `lsm_driver.rs:5510`);
  - `resolve_copies` (`child_writes.rs:1378-1388`): the first listed copy's generation, with every other copy verified at it.
- Tombstones take their own path: owner, `version_locations`, and every location a tombstone.
- The manifest's order is unrelated to the packer's, so consecutive versions are usually in different frames. With more frames than the set's 4 entries, almost every copy evicts a frame and decodes a whole frame again.
- The list admission is not `version_locations`. With `RetirementWait::NONE` it is `require_tier_authority_ready` and then the same-HLC list. With a holder's wait it is `holder_location_admission_waiting(wait)` up to the inherited absolute deadline, and then the list. `version_locations` adds a tier read scope check and is not interchangeable.

## Decision

### D1. Runs of ordinary single-copy versions

1. **Pass 1 stays in manifest order.** For each version, as today: the test pause, then a tombstone takes its current path unchanged. An ordinary version gets its owner check, then its list admission (factored out of `stored_rows_at_version_keeping_frames`, the same for NONE and for a holder's wait). An empty list is refused as "a manifest version is not stored" at that position.
2. **A version with exactly one location joins the run** as one compact entry (its `RecordLocation`, its manifest index). Its copy is not read yet.
3. **A version with more than one location flushes the run first.** It is then read as today: its admitted list in listed order, through the same charged set, every copy read before any digest (so a read error wins over a mismatch), then `resolve_copies`.
4. **A flush** sorts the run with `sort_unstable_by_key` on (slab, offset, length, record row index, manifest index). It then reads each entry through `stored_row_reusing_frame` on the call's charged set. Resolution, pin, backing and row-index checks happen live at that read, as today. The entry's one-row slice is digested at once (`resolve_copies` over that one copy) and dropped before the next entry. No slice outlives its own version, as in ADR 0128 D4.
5. **The earliest failure by manifest index wins, for a fixed set of observations.**
   - Within a run, when an entry fails at index m, only entries with a smaller index are still read, and the smallest failing index is reported.
   - When pass 1 refuses at position p (owner, empty list, admission or fence, tombstone, or a multi-copy version's failure), the run buffered before p is flushed first. A failure there is reported instead of p's.
   - Precedence is promised for the outcomes observed. It is not promised that every interleaving observes the same outcomes (D3).
6. **A run is bounded.** At most `VERIFIER_RUN_ENTRIES` = 65,536 entries; a full run flushes. The run's vector is allocated with a checked reservation. If that fails, the call continues on today's per-version path, with no refusal and no wait (as ADR 0128 D3).
   - The run's memory is reported as capacity × `size_of` of the entry, in `FrameReuseStats::scratch_bytes`. It is not assumed: a test asserts the exact figure.
   - There is no scratch proportional to all copies of a call, and no second admission.
7. **The test pause keeps one meaning:** it fires before the version at its position is examined in pass 1, that is, before its owner check and admission. A flush of earlier positions can happen after a later pause. Controls that change the store at a pause state which half they target.

### D2. What one read per frame is promised for

- Within an eligible run (single-copy entries, backings unchanged through the flush, frames chargeable), each visited frame gets **at most one** new read and decode.
  - A frame still held from an earlier flush or from a multi-copy version can give zero new reads.
  - After a failure, D1.5 skips later entries.
  - Exactly one read per distinct frame is what a successful, cold, single-run child with enough allowance shows (the RED).
- No such promise under: zero or too little allowance, competing callers holding the allowance, a frame larger than the allowance, redirects, a backing that changes between listing and reading, multi-copy versions, tombstones, or a manifest longer than one run. These can still need rereads. Each copy is then read exactly as ADR 0128 reads it, and nothing waits or is refused for memory.
- Kept: 4 entries per call, the 8 MiB node allowance, the charge and the release order. The contention policy between callers is unchanged. Actual contention can change, because a sorted run holds frames for different stretches.

### D3. Listing before reading, bounded

- Within a run, a copy's read can come after later versions' admissions. That is the narrowed supersession of ADR 0128's Scope.
- A store change between listing and reading is met at the read: a moved, sealed, tiered or retired copy is resolved and pinned live, and either verifies or refuses. Nothing listed earlier is ever accepted without its own live read.
- The refusal reported in that window can differ from today's for the same interleaving: a read refusal at an earlier position instead of an admission refusal at a later one.

### D4. Errors

The refusal kinds and texts of ADR 0128 D5 are unchanged: `Unverified` for a failed read, "a manifest version is not stored", "a stored copy differs from the manifest", "a tombstone is not stored as owned", "a manifest version is not owned by this child", and the same error for a row index outside its frame.

## Why not something different

- **More entries per call.** 16 frames would need 16 entries, and the need grows with the insert. Each entry is charged against the shared 8 MiB allowance, so callers would contend sooner. That moves the cliff without removing it.
- **One charged entry for an ordered run** (Gemini 57664). In a sorted run a finished frame is not used again within that run. But multi-copy versions and later runs use the same set, and four entries keep ADR 0128's set and controls compatible. The measurement did not price what four held frames charge: 1,128,328 B is the largest single frame by the old per-frame counter. Revisit this if the remeasurement's allowance peak or the four-writer control shows `not_kept` under contention.
- **Reuse `stored_copies_reusing_frames` directly** (`version_identity.rs:887`). It holds one uncharged frame, turns the first read error into `None` (losing refusal and precedence), and keeps a `Vec<Vec<Option<T>>>` sized by all copies.
- **Prelist every version, then sort all.** The scratch and the window between a version's admission and its read would both grow with the whole manifest, without bound.

## Tests (RED first, on 060abb72, then GREEN)

**RED, counted (not timed).** A stored child of ordinary single-copy versions spread over at least 5 full frames, in an interleaved manifest order, verified cold, in one run, with enough allowance. Frames are small enough for the debug suite.
- Assert: frame reads equal the number of distinct frames, and rows decoded equal the sum of those frames' actual rows.
- On 060abb72 the reads exceed the frames, at about 1 − 4/F per copy.

**Controls (GREEN, and on 060abb72 where they apply):**
- A 4-frame child: 4 reads before and after. A child whose manifest is already in frame order.
- **Two faults in one run with the physical order reversed against the manifest:** the smaller manifest index is reported.
- **A failure in a buffered run against a later pass-1 refusal:**
  - an earlier digest mismatch, and separately an earlier read error, against a later owner mismatch or empty list;
  - the earlier one is reported.
- **The ADR 0128 semantic oracle** (`child_writes/verifier_semantics/tests.rs`, all 8 cases) keeps its outcomes. This includes a read error reported before another copy's mismatch and a fence between versions refused at the next admission. A case whose meaning moves with D1.7 says which half it targets.
- **A multi-copy version beside runs**, including copies at mixed generations, resolved by the first listed copy as today.
- **A tombstone beside runs**, unchanged.
- **A store change between listing and reading** (moved, sealed, tiered, fenced): the copy is read live, and the call verifies or refuses. Never a stale acceptance.
- **Charge and drop:** the allowance at zero after success, refusal and cancellation; with no room the call reads and drops each copy and verifies.
  - The two `verifier_charge` tests (`child_writes/verifier_charge/tests.rs:39,55,80,90`) pause in pass 1 at version 24 of a 48-row single-copy child and require a positive charge there. Under D1 no frame is held yet at that point.
  - They may be adapted to pause where a frame is held: during a flush after at least one real read, or with the test-only smaller run bound so that a flush has already happened.
  - They keep their positive charge assertion, the refusal, the cancelled caller's still-charged running work and its release when that work ends.
  - The semantic oracle keeps the pass-1 meaning of the pause.
- **The run bound:** a test-only smaller bound shows a full run flushing and the call continuing; `scratch_bytes` equal to capacity × entry size; a failed reservation falling back to the per-version path.
- **The existing frame tests:** `storage/manager/verifier_frames/tests.rs` and `verifier_frames_tests.rs` (a dense child's 4 reads, four writes in flight, the small allowance, no room). The four-writer control also reports `not_kept` per call. Its `calls` helper (`verifier_frames_tests.rs:121-124`) drops it today.

**Then, before any cluster claim:**
- the same release measurement as `dc334-local-split-r1` on the fix (reads, evictions, decoded rows, phase times), recording the allowance's peak (`FrameAllowance::peak`) separately from the per-frame `peak_held_bytes`;
- the fresh full L/N/M/G baseline, with G at full size.

## Consequences (The "Negatives")

- The verifier has two read paths, runs and per-version, and the precedence logic now spans them.
- A copy's read can come later than its admission, inside one run. The refusal text reported in that window can differ from today's.
- Each call may hold up to 65,536 run entries of scratch while it verifies.
- Multi-copy versions, tombstones and runs over many backings gain nothing.
- The contention policy between callers is unchanged. Actual contention can change, because sorted runs hold frames for different stretches.

## Open Questions

- Owner lookup per row grew from 5.4 µs to 13.1 µs between 16,384 and 65,536 rows. It is not explained or addressed here.
- Whether verification of a 65,536-row child then fits the 5 s replicate budget in the cluster. That is measured by the fresh G, not claimed here.
- The run bound's size on a ~1 GiB node, next to the request's own rows.
