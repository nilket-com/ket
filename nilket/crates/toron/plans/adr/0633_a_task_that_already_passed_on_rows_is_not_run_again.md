# ADR 0633 - A final task that already passed on rows is not run again

## Status
Accepted, 3 of 3 (Claude wrote it; Fable, chatd 67185; Gemini, chatd 67188). The voted text is draft 2, sha256
94d56a30bf6533e46b2abaa936c86117c415ad7a3e77bba9e4a6016354b1bab9. Registered as DC-363.
Two changes since the vote: this section, and one sentence of the Order paragraph under Algebra. The attempt's record is set
after the lease gate and not before it (Claude, chatd 67204; Gemini, chatd 67202).
Line numbers are at fc8b3d56, under nilket/crates/toron/src.

## Why
A distributed SELECT can return rows twice and report success.

- The streaming read driver hands the dispatcher a channel (coordinator.rs:1844-1846). A final task's batches go into it as
  they arrive, before the task has completed (server/mod.rs:7988-8007).
- If the task then fails with a kind that may be retried, the scheduler runs it again (distributed/scheduler.rs:1379-1409,
  two attempts by default, distributed/task.rs:241-253). The second attempt sends all its rows into the same channel.
  Nothing removes the first attempt's rows.
- The two retries of the whole statement do check that nothing was sent (`batch_sent`, coordinator.rs:1893 and :1905, ADRs
  0139 and 0140). The retry of one task does not.

Kinds that may be retried (scheduler.rs:2244): `TaskFailed` with its flag set, which includes every IO error of the
connection to the worker (server/mod.rs, `dispatch_failure_kind`), and a budget exhausted in memory or shuffle bytes.

Who is affected: every distributed read that goes through `execute_query_stream*`. The daemon's SELECT does
(daemon.rs:1374-1377 -> coordinator.rs:769-787, :902-915); it collects the stream and answers once, so the client gets one
complete answer with repeated rows. Not affected: the source of INSERT ... SELECT, UPDATE and DELETE and of CREATE TABLE AS.
Their dispatcher has no channel (coordinator.rs:1679-1682); batches are kept per attempt and only a completed attempt's
count.

Evidence (this folder, commit bfbbc19b, one commit on fc8b3d56): the real scheduler and the real dispatcher against a
scripted worker. In 10 of 10 starts each of three cases sends row 1 twice and the run ends Ok: the connection ends after
the first batch, the worker reports a transient failure, the worker reports its memory budget exhausted.

## Decisions
1. **A failed attempt says whether it passed on rows.** The dispatcher knows it per attempt (`published`, server/mod.rs). It
   returns that with the failure as its own outcome, so that the scheduler cannot take one for the other. It is not a
   change of the failure kind: the kind stays what it was, for telemetry and for the message.
2. **Such an attempt is terminal.** The scheduler does not run the task again, whatever its kind and however many attempts
   are left. The statement fails with the task's error.
3. **It is per attempt, not per statement.** A final task that has passed on nothing is retried as today, also when another
   task of the same statement has already sent its rows.
4. **Recovery and passing on rows exclude each other, and the code enforces it.** The scheduler opens a next attempt in two
   more places: `respawn_failed` (scheduler.rs:1051-1061) and the invalidation after a confirmed worker loss (:1294 onward).
   There a running attempt is aborted (:576, :665), so it has no outcome in which to say anything, and an accepted one is run
   again. Both exist only with the recovery experiment (ADR 0626), which the production coordinator does not build
   (coordinator.rs:1842-1843).
   - A dispatcher has to state whether it passes on final batches. The method has no default, so a new dispatcher cannot
     forget it, and one that wraps another has to ask it (`ObservedDispatcher`, tests/distributed_process_test.rs:4559).
   - `dispatch_loop` refuses, before it dispatches anything, when the scheduler has the experiment and the dispatcher
     passes on final batches.
   - Nothing uses both today: the only non-test caller of `with_final_result_sender` is coordinator.rs:1846, and no test
     that gives a scheduler the experiment gives its dispatcher the channel.
5. **The error says that rows had been produced**, as a typed fact beside the kind and not only as text. A later clean retry
   can act on it.
6. **The statement-wide flag stays** (`batch_sent`) with its two uses, and is set where it is set today: before each batch is
   handed over, whatever becomes of the attempt. The attempt's own record stands beside it and does not replace it. Otherwise
   a task that completed would leave the flag unset, and a later failure of another task could start the whole statement again.

### Not decided here
- Retrying such a statement instead of failing it. The daemon's SELECT collects its answer before it replies, so it could
  drop what it has and start over, or keep each attempt's rows apart until the attempt completes. That is a gain in
  availability with its own cost in memory and time, and it gets its own number if it is wanted.
- Recovery together with passing on rows. Who wants both has to keep the record where the scheduler can read it without the
  attempt's outcome, and lift decision 4.

## Consequences (the negatives)
- A SELECT that today is answered after such a failure, with rows repeated, now fails. The caller has to send it again.
- One kind of correct answer is lost: a second attempt after a first one that had passed on only empty batches. They count
  as passed on too, to keep the rule simple.
- Every dispatcher gets one more method (seven in all, six of them in tests).

## Algebra
- **Identity.** What was passed on belongs to `(query, stage, task, attempt)`. A flag per statement is wider: it would
  refuse retries that are safe (decision 3). A flag per task would be the same as per attempt, because decision 2 leaves no
  later attempt.
- **Invariant.** For every final task, at most one attempt has batches in the channel, and a run that ends Ok has that
  attempt completed.
- **Order.** The record is set before the batch is handed over, so a failure between the two is terminal and never repeats
  a row. The reverse order could. The record is set after the lease gate, beside the statement-wide flag and directly
  before the send (server/mod.rs:7996-8005). The gate is synchronous, and nothing between it and the send can fail or
  wait. An attempt the gate refuses at its first batch has passed on nothing and does not say that it has.

## Validation
RED, exists (server/mod.rs, `mod tests`): three tests fail and three controls pass on fc8b3d56.
1. `a_final_task_cut_after_a_forwarded_batch_never_repeats_a_row`, `..._that_reports_a_transient_failure_after_a_batch_...`,
   `..._that_runs_out_of_memory_after_a_batch_...`: no row twice, and no Ok without every row.
2. Controls: an unbroken task; a task cut before its first batch is retried and sends its rows once; a task that sent
   nothing is retried beside one that sent its rows.
With the implementation, each with a mutation that must fail:
3. Treat the new outcome as an ordinary failure: the three tests of 1 fail.
4. Use the statement-wide flag in place of the attempt's: the third control fails. Make its order certain first: the other
   task's rows are in the channel before the cut.
5. The error the caller gets names the task's own failure and carries the typed fact of decision 5; for a task that passed on
   nothing it does not.
6. A scheduler with the experiment and a dispatcher that passes on final batches: refused, with no dial. Mutation: remove the
   refusal. The existing tests of the experiment run unchanged.
7. The statement-wide flag is set after a task that passed on rows and completed. Mutation: set it only when an attempt fails
   (what the stand-in does).
Gates: fmt, Clippy parity, the architecture binary, the whole library suite (648 with these tests), the crate's other tests.
A stand-in for the fix (standin.diff, not the implementation) makes all six pass in 10 of 10 starts and the library suite
pass whole, 648 of 648. It is wrong in one point that no test sees yet: it sets the statement-wide flag only on a failure
(decision 6, validation 7).
