# ADR 0635 - An UPDATE that could not begin says that it sent no write

## Status
Built on main 90817714 and landed with Wendelon's ADRs 0190 to 0195. It is Toron's half of DC-395 and closes it; Wendelon's ADR
0187 is the client's half. Names are under `nilket/crates`.

## Context
Under ParentDecisions an UPDATE asks the decision leader for a barrier before it reads or sends anything: the first
`writer.begin_update(target)` in the Update arm of toron/src/coordinator.rs. `update_fence` in
toron/src/wendelon_storage.rs turns every failure of that question into `MutationUnknown`, "mutation outcome unknown.
Resolve the original operation id.", or, when the deadline passed, `MutationTimeout`, "statement timeout: mutation outcome
unresolved. ...". It says `MutationUnknown` also for answers that it cannot use: an id that storage calls invalid, a record of an
unknown kind, a fence of another operation. All of them send the caller to look for a write that this statement never sent.

**Seen:** one UPDATE after a leader's stop in order, after 3.3 s; on an older main two after a holder's kill, after 0.06 and
0.10 s (`dc22-ordered-evidence/claude-dc391-live-runs/REHEARSAL-d2.md`). None had a record. ADR 0187 makes the question go on
until its 10 s are up, so this gets rarer. It does not go away.

**What may be said.** The operation id comes from the query id, and a caller may give the same query id again. Toron cannot
tell a second try from a first one: the first may have gone through another node, or before a restart. So "nothing was
written" may not be said about the operation. What is always true is less: this attempt sent no write.

## Decision
1. **Two new kinds of `StorageError`,** beside the two that exist:
   - `UpdateNotBegun`: "the UPDATE did not begin: storage did not confirm the state of its operation. This attempt sent no
     write. If this operation id was used before, resolve that operation; otherwise the statement may be sent again."
   - `UpdateNotBegunInTime`: the same after "statement timeout: ".
2. **Only at the first `begin_update` of an UPDATE,** in the coordinator: `MutationUnknown` becomes the first,
   `MutationTimeout` the second. Every other error that the adapter names passes as it is: a record (`OperationRecorded`), a changed
   table, a refusal that is made before the question.
3. **The codes stay.** `UpdateNotBegun` has `StorageError`, `UpdateNotBegunInTime` has `StatementTimeout`, as the two have
   today. No new `SqlErrorCode`: that is the wire protocol. Their classes are `update_not_begun` and
   `update_not_begun_in_time`.
4. **Unchanged, all "unknown" as today:** the second `begin_update`, after a source without rows (a concurrent run of the same
   id may have removed the match); `lookup_record`; the look-up after an uncertain send; `conditional_write`; an authority of
   the wrong kind at the second barrier.
5. **Toron does not ask again itself.** The client does, since ADR 0187, and ends at the statement's deadline or after 10 s.

## Algebra
Nothing is added to a set, a generator or the wire's codes. The change is in what is said of an attempt that is over. It says
less than "nothing was written" and claims nothing about earlier attempts. Knowledge of an operation still comes from its
record alone.

## What this does not do
- An INSERT ... SELECT and a DELETE have no such first barrier, and keep their errors.
- The caller still has to know whether it used the id before. Toron's own client makes a new id for each `execute`.
- An id that is not a UUIDv7 is refused each time. The adapter says `MutationUnknown` for it, so the coordinator cannot tell it
  apart, and "may be sent again" does not help with that id. That this attempt sent no write is true for it too.
- `update_fence` turns every error of the client into `MutationUnknown`, a permission that the server refuses included. Such an
  UPDATE says now that it did not begin, which is true, and still does not say why.
- `UpdateNotBegunInTime` will not always reach the caller. The statement's deadline and the daemon's own time limit are set from
  the same duration, one just after the other, and whichever is seen first answers: the new text or "statement timeout
  exceeded". It is so for `MutationTimeout` today.
- The two old texts stay as they are wherever a write may have been sent.

## Verification
**RED (own vote),** with a storage whose barrier can be told to fail, in toron/tests/distributed_write_context_test.rs:
- T1: the first barrier says `MutationUnknown`: the error is `UpdateNotBegun`, the source was not read, no write was sent.
- T2: the same with `MutationTimeout`: `UpdateNotBegunInTime`.
- T3: through `daemon.rs`: the caller gets the two texts whole, with the codes of decision 3. It tests the mapping of the two errors and
  runs into no real deadline.
Guards, green before and after (T4 and the record of T5 are there already, as `LookupFailed` and `KnownBefore`):
- T4: the first barrier answers, the source has no rows, the second fails: still `MutationUnknown`.
- T5: the first barrier answers with the operation's record: the record's error, no write.
- T6: a refused permission, a changed table and a cancellation, when the storage names them at the first barrier, pass as they
  are. (The adapter does not name a refusal by the server; see above.)
- T7: a conditional write whose answer is lost and whose look-up fails: still `MutationUnknown`.
The fixtures storage_error_api.txt and sql_storage_error_mapping.txt get the rows of the two new kinds, and no row changes.
The guards that look for `writer.begin_update(target).await?` in the coordinator's text
(toron/tests/architecture/storage_wendelon_boundary/dml_delete_update.rs and sql_planner_surface.rs) keep what they check: the
barrier before the source, the source before the second barrier. Only the text they look for may change.
Files: toron-core/src/error.rs (the kinds and their classes), toron/src/coordinator.rs and toron/src/daemon.rs, the tests named
here, storage_error_api_test.rs, and the two fixtures.

**Mutations,** each to be caught: the mapping at the second barrier too (T4); inside `begin_update` or `update_fence` instead of
at the caller (T4, T7); all errors mapped (T5, T6); the time-out mapped to the first kind (T2); the
second kind left out of the codes in daemon.rs (T3 or the fixture).

## As built
- The product change is one mapping in `coordinator.rs`, two kinds in `toron-core/src/error.rs` and one arm in `daemon.rs`.
- RED: only the test of T1 and T2 fails on main, on both executors. With the fix 5,958 tests of toron and toron-core pass, 0 fail.
- Every mutation is caught. The one that maps inside the adapter was at first caught only by a guard that looks for uncommitted
  changes and would have failed for any edit. A guard of its own was added. It reads source text and pins where the wording is
  made, so a rename will break it.
- T7 is held by `a_missing_answer_never_invites_a_fresh_id`.
- A client that matches on "mutation outcome unknown" for this case sees a new text.
