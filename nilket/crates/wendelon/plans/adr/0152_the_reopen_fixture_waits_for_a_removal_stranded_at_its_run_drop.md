# ADR 0152. The reopen fixture waits for a removal stranded at its run drop

## Status

Proposed (test-only). Amends ADR 0139 D2 by one stage.

## Context

The compaction/reopen fixture (`a_node_compacts_real_writes_and_serves_them_after_a_reopen`) failed under load in two
qualification runs (PD-34): ADR 0748 S0's qual-r4 (op_seq 392) and ADR 0749 S1-A's r5 (op_seq 372). Both times it
failed with `the startup GC obligations []: an
obstruction outside the restart's GC obligations: readiness "UnresolvedOpIntent", pending false`. In each run the
open-time witness had one contributor: an own-store `GcRemove`, `Reserved`, at `RunDropped(Some(file))`. The receipts
establish that state at open, the same key's later handoff to `MayBeSubmitted`, and the fence's clearance.

The sweep runs its removal's disposal as a detached task, and turns the op into a ticket only after that. The
disposal's last transaction drops the run, records `RunDropped` on the still-Reserved op and completes the LSM intent.
If the fixture's restart aborts the node during the disposal, the disposal still commits and the reopened store holds
this P3-Reserved stage. That is a mechanism that can produce it. When the recorded failures' aborts happened was not
recorded. Recovery resolves it: its `RunDropped` arm hands a Reserved op on with `mark_may_be_submitted`
and sends Complete (`a_gc_resumes_from_p3_still_reserved_after_a_reopen`).

ADR 0139 D2 admits only a Submittable removal, and its validation refuses reserved cases
(`dc283_helper_refuses_a_pending_reserved_run_drop`). That was a conservative fixture scope: the wider wait was limited
to the state the gate had attributed. It was not a product invariant. The scope came from the Dec 4 review record and the
Dec 6 DC-283 desk and plan.

Admission is decided once, from the open witness, so a Reserved contributor stays unadmitted after its promotion. The
fixture fails on any first live read while `UnresolvedOpIntent` persists. It passes only if the removal has finished,
and readiness cleared, before that read. Whether the fixture fails is therefore a race with recovery.

## Decision

D1. Admit one more open-time stage. The contributor must be:
- a `Reserved` `GcRemove` at `RunDropped(Some(file))`;
- the sole open-time contributor;
- matched by its full open-time `OpKey`;
- with the key's owner and the removal's typed slab owner both equal to the reopened store's node and incarnation;
- not seed-linked.

`RunDropped(None)`, and every earlier Reserved stage, stay refused. So does a Reserved removal beside any other
contributor.

D2. The witness says the stage in typed data. `StartupOpState` gains a separate test-only field: the slab owner of a
Reserved `GcRemove` at `RunDropped(Some)`. `gc_remove_receipt_pending` keeps its meaning, a Submittable removal awaiting
its receipt. Admission reads the typed fields and never parses formatted strings.

D3. An admitted Reserved removal is waited on exactly as ADR 0139 waits on an admitted Submittable one, and every ADR
0139 D3 refusal still applies: mixed unsupported contributors, an unread snapshot, foreign pending operations, a new
qualifying key after open, and the original deadline. Recovery stays the ordinary one, and clearance must be observed
in time. The exact post-reopen rows must read back.

D4. The compaction fixture's restart is unchanged. It keeps aborting the node wherever it lands, including during the
detached disposal.

## Rationale

Production recovery resolves P3-Reserved on purpose, and the fixture's real restart reaches it naturally. Steering the
restart away from the disposal window would hide a supported crash state from the only real-node workflow test. The
admission is as narrow as ADR 0139's: one exact key, both owner identities, no seed link, file-backed. Product
readiness and recovery keep their own checks; this ADR changes only what the fixture accepts.

## Consequences (The "Negatives")

- A regression that left a P3-Reserved removal unresolved would now fail at the fixture's deadline, not at once. The
  signal arrives later, but it is not lost.
- `dc283_helper_refuses_a_pending_reserved_run_drop` changes its expectation on purpose. It becomes an admission test,
  and a new negative control keeps the exclusions.
- `StartupOpState`'s Debug output changes. The ADR 0749 lane judge's `gc-remove-run-dropped` witness pattern then no
  longer matches; it was a one-run allowance for this failure, and it is retired with it.

## Validation

- **RED and GREEN, on one fixture.** Both use the held Reserved fixture at `GcStop::RunDroppedReserved`.
  - RED, on main: the helper fails with PD-34's first line and never waits, as `dc283_helper_refuses_a_pending_reserved_run_drop`
    shows today.
  - GREEN, with the change: the op is held from recovery, and the helper's `Wait` is witnessed before the op is
    released to ordinary recovery. The helper then returns `[]`, with the fence cleared and no rows left.
- **The seed-only regression (ed1727ff7) keeps its meaning.**
  - `dc283_a_resolved_unsupported_open_contributor_allows_the_seed_only_step_to_finish` uses the Reserved P3 stage,
    which D1 now admits. It is retargeted, or supplemented, with a genuinely unsupported contributor that was fenced at
    open and is cleared before the helper starts.
  - The test asserts that the open shape is excluded by both typed fields (receipt pending, and Reserved at
    `RunDropped(Some)`), and that the helper returns `[]` without waiting.
  - A still-pending unsupported row must fail, as in `dc283_helper_refuses_a_tier_at_open_before_waiting`.
- **The sole-contributor rule, tested on its own.** A classifier control over an actual witness set, with two
  otherwise eligible own-store, unlinked keys (a Reserved P3 and an admitted Submittable P3), must refuse before any
  `Wait`. This rule applies only to the new Reserved admission. Several Submittable removals stay admissible, as under
  ADR 0139.
- **Negative controls, all refused:**
  - a Reserved removal at `RunDropped(None)`;
  - a Reserved removal at progress `None` or `QuarantineRecorded`;
  - a Reserved removal beside a tier contributor (the mixed witness);
  - a foreign node, and a foreign incarnation, for the key and for the slab owner;
  - a seed-linked Reserved removal.

  Where a fixture cannot construct a stage, the pure admission function covers it, and the scope is recorded.
- **Kept unchanged:** ADR 0139's and DC-283's other controls (the Submittable steps, the deadline naming, the mixed and
  stranger refusals, the incomplete-observation test) and the DC-283 real-node reopen control.
- **Checks:** formatting, the pinned Clippy comparison and both architecture binaries. Then one loaded run of the
  wendelon lib lane on the combined revision, under the 2026-12-08 qualification rule, with no PD-34 allowance.
