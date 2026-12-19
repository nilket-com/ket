# ADR 0167. The reopen fixture waits for local removals that advance after open

## Status

Proposed. Test only. Narrows the new-key refusal in ADR 0139 D3 and ADR 0152 D3.

## Context

In the ADR 0166 qualification run on ae820f18 (receipt 65091603), the real-node
compaction test stopped before its post-restart query. The open witness for node 38
named one operation, sequence 364, a Submittable GcRemove at RunDropped with a
recorded file for slab 181. The startup seed list was empty. The helper admitted 364.
Its later receipt scan found 364 absent and a different qualifying key, 368.
The test refused 368 with about 255 seconds left.

The observer then saw the same store's 368 at Submittable RunDropped with a file
for slab 183 and a live workflow. The leader recorded a fence clear about 6.8 ms
after failure. By the sample at 102.6 ms, 368 was absent and readiness was clear.
These readings were sequential. They cannot establish which row changed first,
when 368 was allocated, whether every row survived the restart, or whether ADR
0166 changed the chances of this interleaving.

The node resumes ordinary maintenance after open. A removal can reach the point
where it needs a receipt while the fixture is still waiting for a different
removal. The open witness identifies the operations that justified the initial
fence. It does not enumerate the work the reopened node may start.

The second removal could already have been reserved at open. In
storage/manager/lsm_driver.rs, allocate_mark reserves the complete GcRemove
with the mark. The command is immutable (consensus/slab_ops.rs, GcRemove).
The sweep uses the same key after the mark is handed off. In
storage/manager/tests.rs, GcStop::MarkHandedOff has no progress recorded,
and a_gc_resumes_from_a_handed_off_mark_after_a_reopen exercises its recovery.
op_needs_receipt excludes this stage. The old witness omitted such rows.
The recorded failure cannot distinguish this history from a fresh allocation.

## DC-336 diagnostic on the signed implementation

The separate debug probe on 1a1aa50a is sealed at
`dc336-probe-dev-r1-run1`, SHA256SUMS 856c46b6. Four fresh processes
used a three-voter ring and held the removal before Complete. The digits
name the leader at submission and recovery. Node 1 owns the operation.

Arm 11 applied Complete for the exact key and digest, dropped its answer,
and completed recovery in one pass with node 1 still leading. Arm 13
applied the same kind of Complete and dropped its answer. With node 1
following node 3, 12 recovery passes kept the PurgeAuthorized row and
reported AwaitingLeadership. This follows the owner-leader rule in
`op_driver.rs`: the follower path leaves GC removals awaiting leadership.

In arms 31 and 33, the submit from node 1 failed with a forwarding
error after node 3 became leader. `RemovalFaults` unwrapped the error
and its worker panicked. The ring retained no decision for the exact
key and digest. The fixture nonetheless advanced its local row to
PurgeAuthorized. Twelve recovery passes left the row present. This is
a history constructed by the test fixture. The earlier parallel t2
failure has no leadership record, so its cause remains unattributed.

## Decision

D1. Keep the immutable admission at open. Only a wait justified by at least one
admitted open removal, with no unsupported contributor, can use D3 below. This
depends on the witness at entry, even when every admitted key is already absent
from the first poll. Preserve the sole-contributor condition on a Reserved
removal at open. Preserve the seed-only path when there is no admitted removal.

D2. Capture the reopened store's next unallocated sequence in test builds during
the original open fence check, before the manager is returned to its caller
(storage/manager/open.rs, fence_unresolved_ops_at_open). Keep it in the first
witness. Read validated counters. Missing, invalid or unread evidence cannot
grant this exception. Do not infer a boundary from the largest surviving key.

In storage/index/op_state.rs, initialize_op_state starts a new store at 1.
Both allocate_ops_with and allocate_charged allocate from next, check addition
for overflow and advance META_NEXT_OP_SEQ in the transaction that writes the
intents. read_counters requires valid metadata and known_acked_through below
next. Reopening the same owner preserves the counter. Deleting a completed row
does not recycle its sequence. For that owner, a sequence **greater than or
equal to** next at open lies strictly above every previously allocated sequence.

Also record every GcRemove from the very load used for the open fence,
including rows that need no receipt. Preserve full key, typed command, digest,
Reserved or Submittable state, typed progress including file identity where
present, and open seed links. Keep these records separate from contributors.
An early reservation alone never justifies a wait.

D3. In the existing receipt scan, classify each new receipt obligation from
the same loaded operation used for op_needs_receipt. Wait only if all of the
following hold.

- Both the full OpKey owner and the command's slab owner equal the reopened
  node and store incarnation. The key has no link to an open seed.
- The key either lies at or above next at open and was absent at open, or
  lies below next and matches an earlier reservation recorded under D2.
  For the latter require the identical full key, GcRemove (job, slab and
  expected run) and digest. The open row must be unlinked, Reserved and at
  no progress or QuarantineRecorded(file). If that file was recorded, require
  the identical file in the later stage. Reject missing or inconsistent evidence.
- The command is a typed GcRemove. A Reserved row must be at RunDropped(Some(file)).
  A Submittable row must be at RunDropped(Some(file)), PurgeAuthorized or Purged.
  Use typed state throughout. The last two stages follow a file-backed drop
  (OpProgress::follows). A Reserved drop can become Submittable on that same key.

Keep checking every qualifying stranger on every poll, including those seen
alongside an eligible removal. Reject any unsupported one before waiting.
An unmatched older key, Tier, Retire, foreign owner, seed link,
RunDropped(None) or unread snapshot cannot gain admission. Earlier rows that
do not need receipts retain their existing treatment.

D4. Remember the full keys of the newly witnessed eligible removals. Require
actual absence of every tracked key, including the originals. Recheck the
identity and supported stage of each new removal while present. Reject a
changed command, digest, file or regression in stage. A change in
receipt classification alone cannot count as absence. Continue to check the
original seed obligations and reject other readiness failures. Require the
raw fence clear, readiness clear and completion observed by the original
absolute deadline. No poll or new key extends it. Preserve the original failure
line, admitted keys, tracked keys, last loaded rows and bounded observer report
on failure. A later clear cannot reverse a failure.

Keep the existing restart, lease refresh, ordinary sweep and resolver, time
bounds, exact row comparisons before and after reopening and final shutdown.
Change no production behavior, disk format, policy or service schedule.

D5. For all four stops that enable the dropped-reply fault
(CompleteAppliedAnswerLost, PurgeAuthorizedEntryPresent,
PurgeAuthorizedEntryGone and Purged), make setup prove the Complete
after the sweep joins. This proof precedes any synthetic purge progress.
Propagate an error from `RemovalFaults`' inner `submit_op` in
the dropped-answer path. Return the injected lost-answer error only
after the inner submit succeeds. Preserve the applied receipt and its
index in diagnostic output when available. A forwarding error cannot
be converted into a dropped answer.

After the sweep joins, read the ring through its current leader with
`ensure_linearizable` for every dropped-reply stop. The same check
precedes writing PurgeAuthorized or Purged where that stop requires it.
Check the exact full OpKey, including owner incarnation, and digest
against the loaded local ticket. Require an unpruned entry with
`RecordedOutcome::Applied` and record its index. Missing owner table,
pruned prefix, absent entry, digest mismatch, rejection, unstable
leader is a setup failure naming the evidence. Accept the sweep's
injected lost-answer error only when the ring proves Applied for that
ticket. Any other sweep error fails setup. The state check must precede each synthetic advance and must not
change production recovery or its decision rule. Keep the existing
fault controls for earlier stops intact.

D6. Establish node 1 as leader for every removal submitted by node 1
through this fixture, before releasing submission. For finish paths that
assert clearance, including `assert_gc_finishes_from`, establish node 1
as leader before the original finish passes. Elect it when setup observes
another leader. The explicit follower controls retain their intended
follower role while calling `original_finish_passes` and must still
observe an unchanged row and AwaitingLeadership. For every submission
and finish pass, record all three voters' id, role, term and current
leader at both ends of the bracket. Require one stable term and the
expected roles for that test. A role change within a bracket fails setup
with both captured views and never counts as a recovery pass. Preserve
the original 12-pass limit and final assertions. A following owner with
a pending GC removal is an expected AwaitingLeadership state, not proof
of a recovery defect.

D7. Keep the DC-336 diagnostic patch and its four exits as separate
evidence. Do not land that patch. Add permanent test-only controls
that force both the forwarded-submit shape and the following-owner
shape. The former must fail setup before a fabricated purge progress.
The latter must first show the exact key, digest and stage retained
with AwaitingLeadership during a bounded follower observation. It must
then explicitly restore owner leadership before finish and clear by
ordinary recovery. Use the same real ring and exact key/digest checks as the fixture, and retain the original focused set
at four test threads. The earlier t2 failure remains unattributed.

## Rationale

A key allocated after open cannot be an overlooked open-time contributor.
For an older key, only a matching earlier reservation proves continuity.
Checking both owners and the durable removal stage limits what the test may
wait for. Continuing to require clearance protects the test against a stalled
recovery. An unconditional wait on UnresolvedOpIntent would mask other faults.

## Consequences (The "Negatives")

The fixture retains extra evidence and can discover a stuck eligible removal
later, at the shared deadline. It can still fail if new work keeps replacing
completed work. The evidence from this change applies only to this local
single-node test. It offers no general rule for serving a fenced store.

## Validation

- Before implementing the exception, run the same two deterministic controls on
  060abb72 and ae820f18. Reopen with a supported removal. Resolve the original
  row before the fence release check, then hold a distinct newly allocated
  local removal at a file-backed Submittable run drop. Repeat with the
  second removal already reserved at open, unlinked and at no progress,
  advancing only after the original row disappears. Prove the old key
  absent, new key present and fence still set. Require the old helper to
  reject that exact new key on each base. No timing lottery or synthetic
  readiness override. Keep the natural failure separately.
- With the change, witness Wait in both orderings. Release the hold, finish
  through ordinary recovery and prove absence and clearance before success.
  Hold through the deadline in a separate case and check the failure evidence.
- Pair a legitimate pending removal with a new ineligible key and require
  immediate refusal. Cover Tier and Retire, a sequence just below the boundary
  and one exactly at it, both owner mismatches including incarnation, seed
  links, unavailable evidence, fileless drops, every admitted typed stage,
  multiple eligible rows and a tracked row still present without a receipt.
  Exercise matching earlier reservations with and without a recorded file.
  Reject an unseen older key, an open seed link, inconsistent boundary,
  changed command, digest or file, and a regressed stage.
  Exercise the original mixed, seed-only, deadline and reopen controls.
- Before D5-D7 implementation, build test-only RED controls on
  1a1aa50a. Force node 3 to lead after the removal reaches the
  pre-Complete hold while node 1 owns the submit. Prove the current
  fixture advances to PurgeAuthorized despite a forwarded submit,
  worker panic and absent exact-key ring decision. Force node 3 to
  lead recovery after a real applied Complete and prove the original
  12-pass finish fails with the owner following. Write the permanent
  control bodies once with the D5-D7 expectations and keep those bodies
  byte-identical through GREEN. Retain one run and its first result
  for each control.
- With D5-D7, require the forwarded-submit control to report a named
  setup failure without changing the local row to PurgeAuthorized or
  Purged. Require the real applied lost-answer control to show the
  linearizable exact-key and digest decision, stable owner leadership,
  the helper's Wait and recovery within the original 12 passes.
  Preserve the negative controls and all existing focused tests at
  four test threads. A failed setup never becomes a qualifying pass.
- Require the full compaction workflow to reach its exact post-reopen read.
  Run a fresh, separately reviewed loaded qualification on the combined
  revision, retaining the earlier failure. Remeasure the full L/N/M/G workload
  only after qualification passes.
