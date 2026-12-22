# ADR 0169. Reuse the verified stage when installing a committed generation

## Status

Consolidated on Wendelon main `2df73d04` for DC-345. This decision amends ADR 0168 D3 for an unchanged stage in one open index.
The lost-UPDATE work follows separately as 0170 with Toron 0632. Its previous source and evidence retain their historical names.

## Problem

After CommitGeneration applies, the new generation is authoritative. A member still using its predecessor cannot admit a
streamed read at the new cut. Its local admission wait expires after five seconds, subject to earlier cancellation or deadline.
The caller can retry. A holder in the conditional-write prototype waits at most 250 ms per request and may have to retry too.

On that baseline the installer rechecks all staged rows and aged evidence after the commit. In D-W5-b (receipt `e4b7abe0`), at
308,224, 602,112 and 1,975,296 rows, the intervals from the harness GEN to the last node's DC340_GEN were approximately
2.92, 5.27 and 18.16 seconds. Those observations bracket different events from local apply and flip. The workload issued
no reads. They motivate an admission test and direct local clocks. They do not establish a failed read or a B2 result.

## Decision

1. **Carry the existing check.** Before publication, stage_candidate_pages reads the provisional root and aged root under
   the staged-slot guard, checks the complete cursor, count, decoded chunks and aged count and digest. Carry this proof
   through the same transaction that renames those exact roots, writes the staged metadata and advances the revision.
   Install the in-memory proof only after a successful durable commit while still owning the slot, including when the
   submitting future is cancelled. No second inventory scan before signing. No change to the four-page checkpoint rule,
   row or byte limits, on-disk format, report, certificate, consensus or read-authority rules.
2. **Bind all inputs.** Use a private proof per open PersistentLocalIndex, never serialized, cloned into another open or
   inferred from built_gid. Bind the post-publication revision, gid, target digest, predecessor, target cut T, chunks,
   oldest_visible and complete optional aged evidence. Carry T from the actual pending target through ordinary and D9
   publication and matched restage. The in-memory PublishedStage stores T alongside StagedCandidate and the revision. Do not fill it from the later certificate.
   Keep the report derived from durable metadata. Recheck target and stop before sending. A reused stage can reuse
   only its original live proof. Reopening, a skipped publication, a report retry or matching metadata cannot create one.
3. **Revoke under the slot guard.** Invalidate before any possible change of the staged inventory, its binding or either
   root, even on cancellation or failure. Cover reset, replacement, supersession, restage, clear, publish, recovery and
   position correction, rename, deletion, aged reclaim, activation and test damage. Keep helpers that damage bytes with
   unchanged metadata and revision. Revision alone cannot prove identity, especially at saturation. Treat an exhausted
   revision as ineligible. Inventory every writer and make bypass fail an architecture test. Drop the slot guard before
   waiting for a report, consensus, another worker or shutdown. A lost or rejected report must never pin the slot.
4. **Activate under exclusion.** Reacquire the slot before opening the read snapshot. Consume a matching proof only for
   the current certificate and predecessor, on the validated same-open path. Require both root types, metadata, cut,
   revision, certificate fields and clear prior reclaim state. Use the existing full read-back when no proof qualifies,
   including restart, invalidation and unbound direct callers. Do not turn mismatched evidence, wrong table types, storage
   errors or failed validation into success. Preserve behind-boundary handling, readiness and unclean recovery obligations.
   Explicit injected scan faults must reach the full scan. A pause used to detect a scan must not itself force that scan.
5. **Keep the install protocol.** Hold the slot from this check through the database commit. Retain the cut barrier, the
   validated intent snapshot through T, ordered producer fences and the existing write transaction. Recheck binding,
   predecessor, root types, revision, reclaim state and barrier/fence identity before mutation. Publish active root,
   metadata, cut and reclaim cursor atomically. Release on every exit. A consumed proof cannot authorize another flip.

## When a report is still due

Release the staged slot before submission. After signing, check the stop signal, then use `report_still_due` to read
the locally applied pending target. Submit only if the gid and digest still match and this reporter has no recorded
report. Check stop again after that read. This avoids sending an obsolete report when the local state already shows
the successor. The check cannot exclude a later replacement. Raft still decides whether the submitted report is valid.

The ADR 0162 fixture requires a stale command in the log. Its original pause preceded the last check, so the leader
correctly skipped the command and the fixture failed. Pause that case after the check, immediately before submission.
Require the exact leader command, replay its refusal as `StaleGeneration`, then verify successor certification and
replacement activation. A second case pauses before the check. Once the leader sees the successor, require no stale
submission or committed command from that leader and require its signed successor report. The two cases cover
opposite orders of the same race.

## Costs and limits

The second scan could catch untracked damage between publication and activation. Every supported writer must now revoke
the proof. Raw writes bypassing exclusion or media damage in that longer interval can escape detection at flip. Preserve
redb errors and the independent active-base validation on reopen. This change gives no concurrent media-scrub guarantee.
The proof retains at most one candidate's fixed-size metadata and bounded chunk list, never rows or an open snapshot.
Post-commit work still includes scheduling, validation of the intents since the preceding cut, fence waits and durability.
Fallback still scales with the base. Moving no scan into the report path avoids an additional full pass before consensus.
Measure the effect on generation cadence. Do not assume that saved activation time translates directly to a shorter gap.

The two latest generation gaps in the measured arm were 95.500 s and 127.000 s. The last leaves about 5 s of the
132 s budget. The earlier reference also slowed as the base grew. One arm cannot establish how much further the
gap grows. Recheck cadence on larger bases during resizing and production qualification.

The process high-water mark rose from 16,132,784 to 17,275,816 kB. The reference committed seven generations
and this arm committed eight. At generation seven, node 41 reported 13,855,208 kB resident against 14,956,384 kB
in the reference. G8 is report-only on this single candidate arm. These observations do not isolate a memory
cost for the change.

## Verification in order

1. On the signed plan over `2df73d04`, run the reviewed test-only controls before product edits. Use a real held member
   at generation 1 with active predecessor 0. Release its activation into the first staged row. Demand a fresh linearizable
   streamed attempt at K covering the commit on that member alone. On main observe lag, expiry of the five-second local
   wait with no admission and no earlier deadline, then release and obtain exact rows. Fail only at the positive assertion
   that no such inventory scan intervenes. On the new path require first-attempt success with the same rows and cut bound.
2. Count provisional and activation row visits separately for staged and aged data at 1,000 and 50,000 rows with fixed
   intent delta. Require exactly one provisional read-back of both inventories, zero activation visits on proof hits and a
   complete read-back on reopen. Include unchanged-metadata row and aged damage between publication and flip. Verify no
   root, cut, debt or owner change on refusal. Preserve the existing read-fault, wrong-type, cancellation and recovery tests.
3. Before GREEN acceptance force every binding mismatch, supersession, restage, old-proof replay, failed publication and
   shutdown while awaiting a report. Exercise both ordinary and D9 paths. Mutate proof installation, revocation, fallback,
   certificate matching and the writer guard. Require each mutation to compile and fail at a predeclared control. Run
   focused repetitions, full library unloaded and loaded, architecture, formatting, Clippy parity and qualification on the
   exact candidate. Review the stage delta and rerun both D2 calibration arms if the calibrated path changes.
4. After separate votes run one candidate D-W5 arm with the approved 600 counted seconds, warm-up, tail, trace origin,
   preload and schedule of `e4b7abe0`. No U1. Require all 3,150 writes accepted, at least seven GENs by counted end,
   every consecutive harness GEN gap at most 132 s and the applicable absolute ADR 0168 correctness and writer bounds.
   Report all gaps against the earlier 115 s maximum. Retain failures and invalid runs. No automatic rerun.
5. For each committed gid and each voter record a monotonic timestamp at local successful CommitGeneration apply before
   exposing it, and one immediately after the matching root transaction commits. Join by node, gid, T and target digest.
   Include scheduling and retries. Count D as the sum of manifest versions actually validated in the closed-intent range
   (previous installed T, new T] on the successful barrier pass, once per version, including refused intents. For each
   proof hit require **apply to flip <= 1,000 ms + min(D, 500,000) microseconds**. Compare in integer nanoseconds.
   This budgets two maintenance ticks for dispatch and fixed work, and up to 500 ms for delta work independent of base
   size. The ceiling stays below the five-second wait. It cannot certify the later B2 gate. Record intent count, bytes,
   stripes, barrier, fence and transaction times, scan counts, proof outcome and reason, report times and all fallbacks.
   Require every fresh-arm install to hit, with zero post-commit inventory visits. Missing, duplicate or unmatched evidence
   invalidates the run. Any fallback in this healthy arm puts acceptance on hold. Test restart costs separately.

## Results

Receipt identifiers below are prefixes of the SHA-256 digest of each receipt's SHA256SUMS.

* **Before the change.** The RED controls on the baseline exposed the repeated scan and the member's admission
  wait (`8f46427b`). On `ca8b590d`, DEV receipt `411d152d` recorded 34 checks and caught all 23 mutations.
* **Report race and qualification.** The original fixture failure is retained in `f7460354`. The test repair
  `b025018f` changes only test code. The first combined runner stopped on a stale sccache temporary path
  (`c3478f01`). Receipt `acb3fd54` carries the 13 completed steps, including five runs of the repaired case.
  It completes the new report-check mutation without compiler wrappers and repeats qualification. The first
  22 mutation results from `411d152d` cover unchanged paths. The D9 mutation ran again. Each unloaded and loaded
  library run passed 4,997 tests with 21 ignored. All 219 Wendelon architecture tests passed. Formatting passed.
  Five-crate check and Clippy matched the baseline diagnostic multisets, including four existing Clippy errors.
* **Four-page calibration.** The D2 overlay on `ca8b590d` exercised the same index code as the repaired candidate.
  Both arms passed (`a2e73505`). Transaction p99 and maximum were 2.02 and 7.69 ms on tmpfs and 80.32 and
  107.75 ms on NVMe. This evidence covers the calibrated path only.
* **Activation.** Build `66d12f58` added the trace overlay `e59976c5` to `b025018f` for measurement only.
  In `96649d7f` the structural control passed before the one measured arm. All 3,150 writes were accepted and
  all three nodes closed cleanly. Eight generations committed by counted end. The 24 installs each hit the
  proof on the first attempt with zero post-apply inventory visits. The median local window was 110.74 ms and
  the maximum 408.24 ms. The largest share of an individual budget was 30.4%. At generation seven, the three
  activation spans fell from 17.45–18.00 s in `e4b7abe0` to 102–107 ms. Each span measures activation, whereas
  the local window also includes the wait from successful apply.
* **Planning check.** Projecting the slowest local windows at generations two and three onto the five B2
  schedules exposed 1, 3, 1, 2 and 3 due times, all within 20. B2 latency and p99 remain unmeasured here.
  The lost-UPDATE work still needs its own U1 run.
