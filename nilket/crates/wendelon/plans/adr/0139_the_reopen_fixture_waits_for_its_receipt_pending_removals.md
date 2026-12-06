# ADR 0139. The reopen fixture waits for its receipt-pending removals

## Status

Accepted for test implementation on the ADR 0138 candidate 0ade9ada0fc4.

## Context

Under loaded S1f, released main reopened a store with a Submittable
own-store `GcRemove` at `Purged`. The startup fence correctly reported
`UnresolvedOpIntent` until the ordinary resolver cleared that row.
The compaction/reopen fixture considered only startup-seeded LSM jobs
and refused this independent receipt obligation. The empty list in
that failure is specific to the fixture.

## Decision

D1. Port the held fold's test observer and fixture classification,
including both 2c2567448 and its seed-only correction ed1727ff7. Keep
the seed-only rule for named LSM jobs. In the absence of an admitted
removal, it continues to judge the current obstruction.

D2. Admit an open-time Submittable `GcRemove` at `RunDropped(Some)`,
`PurgeAuthorized`, or `Purged`. The typed witness retains the step
and the slab owner. Match the exact open-time `OpKey` and require
both its owner and the slab owner to match the reopened store's node
and incarnation. Seed-linked rows retain their separate rule.

D3. With at least one admitted removal, refuse mixed unsupported
contributors, an unread snapshot, foreign pending operations, and
a new qualifying key after open before evaluating a wait. A removal
can account only for its own unresolved-operation fence. Named seed
work must independently justify its existing readiness reasons.
Use the original deadline, require timely observation of row
clearance and readiness, and retain the exact post-reopen rows.

## Validation

A one-shot control restores the narrower open-time admission. Its
`Purged` witness must fail before the candidate accepts the exact
same row and then observes clearance. Keep the previously reviewed
seed-only, mixed, deadline and stranger controls. Cover the three
admitted steps, the refused stages, both owner identities, and both
live and synthetic reserved cases. A real Purged reopen establishes
the same typed key at open. If the existing pause cannot keep that
row on disk across reopen, record the constructed witness's scope
and retain the separate loaded natural series.

Run Rust 1.98.1 formatting, the pinned Clippy diagnostic comparison,
both architecture binaries and five focused loaded starts with
symlinked scratch after the respective reviews. Execution follows
acceptance of ADR 0138's loaded receipt.

## Fold rebase

Drop or deduplicate both ported fixture commits when rebasing the
fold onto this change. The range diff must account for their
disposition and show that the narrower admitted-step rule does not
survive. Production readiness, storage recovery and on-disk formats
are unchanged by this test change.
