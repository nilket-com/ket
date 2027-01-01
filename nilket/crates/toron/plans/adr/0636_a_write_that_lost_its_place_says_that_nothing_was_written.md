# ADR 0636 - A write that lost its place says that nothing was written

## Status
Plan accepted, 3 of 3 (Claude wrote it; Fable, chatd 72417; Gemini, chatd 72420). Built, see "As built". It is Toron's answer to
DC-394 and extends decisions 7 and 10 of ADR 0632. Nothing changes in Wendelon. Names are of main
ff0bb061, under `nilket/crates`.

## Context
Under ParentDecisions a write is first reserved and then decided. Wendelon can refuse it for good although nothing conflicts with
it, and records one of three causes:

| cause | when |
|---|---|
| `LineageClosed` | a range that the write touches was taken over by another holder before the write was decided (wendelon ADR 0146) |
| `GraceElapsed` | the write was not decided in time, and its coordinator's node settled it (wendelon ADR 0739) |
| `Aborted` | its coordinator ended it |

Each is a final status of the record, written once; rows are seen only when a write is accepted. So nothing was written and
nothing will be. Wendelon's client says so: WRITE_REFUSED, KNOWN_NOT_COMMITTED, `Recorded(cause)`.

Toron does not pass it on. `conflict_cause` in toron/src/wendelon_storage.rs knows `NewerVersion`, `RowChanged` and `CutExpired`;
the three causes above become `StorageError::Client`. Its user reads **"storage client error"**, and `ResolveMutation` names no
cause. Nobody can tell from it that the statement may be sent again.

**Seen:** 28 INSERTs in 160 uncounted live rounds of node stops beside writers, every one `LineageClosed`
(`dc22-ordered-evidence/claude-dc414-live`). The other two causes were not seen.

## Decision
1. **One new cause,** `WriteConflictCause::PlaceLost` in toron-core, for all three. The user can do the same in each case.
2. **The error is the one of ADR 0632:** `StorageError::WriteConflict`, `SqlErrorCode::WriteConflict`, class `write_conflict`. No new
   code. The text is "write_conflict (place lost: the write was ended before it was decided). Nothing was written. The statement
   may be sent again with a new operation id."
   **Who writes plain SQL sends the statement again as it is;** Toron's client gives each statement a new id by itself.
3. **Only with KNOWN_NOT_COMMITTED,** as for the other causes. Without it the outcome stays as today.
4. **`ResolveMutation` names it:** `MutationRefusalCause::PlaceLost`, appended after `CutExpired`. It travels only under message tag 14.
   A client built before it cannot decode that one answer and reports a protocol error; it does not misread it. ADR 0632 chose
   the same for the tag.
5. **Toron does not send the statement again itself.** The write's identity is the statement's query id, by which a user asks later what
   became of it. After a second write under another identity that question would be answered "refused" for a statement whose rows
   are there.
6. **Unchanged:** `TableDropped`, for sending again cannot help; `CtasAbandoned`, which belongs to chunks of a CTAS and has its
   own answer; the placement bounds; every uncertain outcome.

## Algebra
No set, generator or law changes. One element is added to a set of names, and to its encoding at the end. What is said follows from
the record alone: a parent that is refused is never accepted.

## What this does not do
- The write is still refused. Fewer are since the cure of DC-414; that is another matter.
- "May be sent again" is for a whole statement. An application that runs several statements has to know what belongs together, as
  with the other causes.
- A dropped table is still "storage client error" here.

## Verification
RED first (own vote), then the change:
- T1: `only_definite_conflicts_advise_retry_and_table_change_is_distinct` with the three causes: `PlaceLost` when it is known that nothing
  was committed, no conflict when it is indeterminate. `TableDropped` and `CtasAbandoned` are still no conflict.
- T2: `public_mutation_outcome` carries the cause, and toron-client decodes it. The bytes of all four causes are pinned; those of the
  three old ones are the ones of main. A decoder with the three old causes refuses the new one.
- T3: in a cluster of three, through Toron: an INSERT is reserved, its range is taken over, the statement ends with the new error;
  the same rows under a new id are accepted once; the old id resolves to refused with the cause.
- The fixtures storage_error_api.txt and sql_storage_error_mapping.txt: no row changes. Exhaustive matches are found by the compiler.
- T4: nilket-e2e/tests/stopping_nodes.rs, the rounds of stops beside writers, checks today that acknowledged rows are there once. It gets
  a second check: no row of an INSERT that ended with `write_conflict` is there after the restart.
- Live, uncounted: 80 rounds with T4, and no "storage client error" in them.

Mutations, each to be caught: one of the three causes left out (T1); the knowledge not asked (T1); the new cause put before an old one
(T2); mapped to another public cause (T2, T3); `TableDropped` added (T1).

Files: toron-core/src/storage.rs; toron/src/wendelon_storage.rs and daemon.rs; toron-client/src/protocol.rs; the tests, nilket-e2e's among
them. wendelon none.

## As built
The decision is built as written. Three things about the tests:
- **T3** stages a takeover, so only `LineageClosed` is shown live. `GraceElapsed` and `Aborted` are shown by T1 alone. Six writers send
  INSERTs of 64 rows, one node that does not lead is killed, and the next round kills the other one. It takes up to eight kills until
  a reserved write is caught, and fails on its premise if none is.
- **T4** is a hard check. Most rounds refuse no INSERT, and then it has nothing to check: in 76 of its 81 rounds. In the other five 16
  INSERTs ended with the new error, and none of their rows was there after the restart.
- The fixtures did not change.

Uncounted, on bigfoot: T1 and T3 fail on main's code (T3 in 3 of 3 runs, "storage client error"); with the change T3 passed 8 of 8 and the 81
rounds of stops ended clean, without "storage client error". The five mutations were each caught: those of T1 by T1, those of T2
by T2. That the public cause is also checked by T3 was not shown by a mutation.
