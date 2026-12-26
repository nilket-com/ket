# ADR 0176. A restart test waits for whatever the stop left

## Status

Accepted, 3 of 3 (Claude wrote it; Fable, chatd 67405; Gemini, chatd 67417). The voted text has sha256
72f1087ad616df859f546462bf7356e184ea7d75a23fd81f8c6353c260423148.
Two changes since the vote: this section, and the sentence on the tier authority's failure in D2 (Fable, chatd 67405).
Test only. For the compaction workflow test it replaces the lists of ADR 0139 D2 and D3,
ADR 0152 D1 and ADR 0167 D1 to D4. Those ADRs stand as the record of the older helper.
The approach was agreed 3 of 3 before the draft (chatd 67363, 67364, 67368, 67370). It lands in the push of ADR 0174 and
0175. ADR 0174 named the execution's ADR by the number this one takes; its text no longer names a number.

## Context

`a_node_compacts_real_writes_and_serves_them_after_a_reopen` stops a node wherever its own
compaction and GC happen to be, and opens a fresh node on the same directory. The older helper
names one by one what such a stop may leave: ADR 0139, 0152 and 0167 each added a stage after a
qualification run was spent on it.

On 2026-12-25 a landing run was spent again (run1 of `claude-adr0174-landing-d1` on slim, the
library under load; DC-366). 240 more starts of the test under the same load failed twice. The
three leftovers:

| Seen in | What the stop left | What the test did |
|---|---|---|
| the landing run | an accepted compaction of 14 slabs, not yet on disk | compared the manifest epoch at once: 538 before, 537 after |
| main `fc8b3d56`, 1 of 120 | a compaction's intent, Prepared, one operation | refused the seed: not in the list |
| `71614142`, 1 of 120 | the cleanup of an abandoned output that never had a file: a Submittable Complete at `RunDropped(None)`, no seed | refused the operation: not in the list |

In each the store was right. An accepted compaction or GC mark raises the manifest epoch in memory
first and on disk after. A stop in between leaves memory one epoch ahead, and the job's intent on
disk. The reopened store's ordinary resolver finishes the job and is at the same epoch again. Held
at that point on purpose, on main and on the candidate, 5 of 5 each: 1 before the stop, 0 right
after the reopen, 1 when the job is finished.

## Decision

D1. After the reopen the workflow test waits, within the deadline it already has, until the
ordinary resolver has finished what the stop left, of any kind. It is finished when the store is
ready and every LSM job that open seeded is gone from memory and from disk. No stage, number or
mixture of leftovers is listed.

D2. The wait fails at once on what nothing in the process clears. It reads the state, never the
text of a readiness reason:
- the owner fence;
- an integrity error;
- the index authority unavailable, the cleanup authority missing, or an index publication without
  its owner, each until a restart;
- the tier authority closed;
- a fenced LSM job that open did not seed;
- an operation fence that open did not set.

A failed tier authority is not in this list and would fail at the deadline (D3). It cannot occur
here: the workflow has one node and no remote tier.

Open alone sets the operation fence. New work of the reopened store therefore never raises it, and
the work ADR 0167 describes, an operation that advances after the open, keeps it up only while it
is unfinished.

D3. Anything else still there at the deadline fails the test, with the last state and with
everything open recorded. Each state the wait passes through is printed.

D4. Right after the reopen, before the wait, the test still checks what it can: the collected
inputs are gone, and the epoch is lower by at most one for each job the stop left. After the wait
the epoch, the lineage of the outputs and every row are compared exactly as before.

D5. The stop stays where it lands. Nothing steers it away from running work.

D6. The leader-change test of the retention window orders its election through `elect_source`,
which orders again after a lost round (DC-293). It ordered one election and waited: a candidate
whose log is one entry short, or that asks inside the old leader's lease, loses it, and the old
leader is elected again.

## What the wait can meet, and the test that owns its recovery

In `storage/manager/tests.rs` unless noted.

| Leftover | Its own recovery test |
|---|---|
| a compaction the ring was not asked for | `an_undecided_install_cancels_from_its_temp_file_after_a_reopen`, `an_undecided_install_cancels_from_its_final_path_after_a_reopen` |
| a compaction the ring accepted (the landing run; main's seed is this or the one above) | `an_applied_install_publishes_after_a_reopen`, `an_install_accepted_after_gc_ends_after_a_reopen_with_inputs_sealed_after_it`, `…_before_it` |
| a compaction published and not handed off | `cuts_around_an_applied_installs_publication_resume` |
| a compaction the ring rejected | `a_reopen_after_a_rejected_install_neither_adopts_nor_deletes_its_outputs`, `a_recorded_non_cancel_rejection_recovers_an_install_after_a_reopen` |
| a GC mark, before and after it applied | `dc259_a_gc_mark_cut_before_submission_is_resolved_after_reopen`, `dc259_a_gc_mark_cut_after_it_applied_is_resolved_after_reopen` (`network/data_server/tests.rs`) |
| a GC removal, from the mark's handoff to its purge | the `a_gc_resumes_from_…` tests, one for each stage |
| the cleanup of an abandoned output with a file | `a_cut_cleanup_resumes_across_a_real_reopen` |
| the same without a file (`71614142`) | none before; `a_cut_cleanup_of_an_output_without_a_file_resumes_across_a_real_reopen`, new here |
| a refused cleanup, and the burn of a reserved id | `a_refused_cleanup_resumes_across_a_real_reopen_from_every_cut`, `a_burn_resumes_after_a_reopen_and_stays_burned` |

The workflow has one node and no remote tier, so no tier or retire operation is left there.

## Rationale

ADR 0167 kept the list because "an unconditional wait on UnresolvedOpIntent would mask other
faults". This wait is not unconditional: D2 fails at once on what stays, D3 on what does not end.
The list did not protect more. It could not tell a wrong store from an unlisted right one, and four
times it was the second. The exact recovery of each stage is owned by the tests above, which hold
their stage on purpose. The workflow test owns what none of them has: that a real stop, wherever it
lands, ends in a ready store with every epoch and every row.

Leaving the epoch comparison where it was and allowing for the unfinished jobs would prove less:
the epoch must come back, and only the finished store shows that.

## Consequences (The "Negatives")

- A leftover that is never finished now fails at the deadline, up to 270 seconds in, not at once.
- A stop that leaves an operation the store should have finished before it no longer fails this
  test if recovery finishes it.
- An operation fence that open sets without need, and that clears by itself, no longer fails this
  test. It fails the reopen fixtures of the storage suite, which from this change on state at every
  stage whether open sets it: `assert_gc_stopped_at` (from the run drop on, and at no earlier
  stage), `reopen_install_seeded_on_ring` (never), and the cleanup without a file. Before this
  change no test stated when open must not set it.
- The older helper, `wait_for_startup_gc_obligations`, keeps one caller, `dc283_helper_task` in
  `storage/manager/tests.rs`. That caller serves only the helper's own controls, which hold their
  stage on purpose, so no control depends on where a stop lands. Removing the helper and its
  controls is a separate decision.

## Validation

- The state of the landing run on purpose, on a real node: the node's own compaction is held right
  after the ring accepted it, the node is stopped there, and the reopened node must reach the epoch
  and return every row. With the wait removed it fails with "the epoch is not lower". The same with
  the ring not yet asked.
- One control for each reason in D2, which must end the wait at once and by its own name.
- A held leftover: named at the deadline, and waited for until it is finished.
- The cleanup without a file, across a real reopen, at every cut of its own transactions. The test
  requires that at least one cut leaves the row of `71614142`.
- The workflow test 120 times under the load that failed it, 12 copies beside 8 CPU burners.
- The whole library under load, five passes.
