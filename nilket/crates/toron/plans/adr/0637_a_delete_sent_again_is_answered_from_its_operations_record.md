# ADR 0637 - A delete that is sent again is answered from its operation's record

## Status
Plan, second version, for a vote (the first, 3e510dff, left a false answer standing that Claude found: the fourth
row of the first table). Cures DC-365 (registered 2026-12-25; its order was voted 3 of 3: fixed before production
qualification). Nothing is built. Line numbers are at main f3ae4b64, under nilket/crates/toron/src and
nilket/crates/wendelon/src.

## The property
One operation has one record (Toron ADR 0634). A delete computes the rows it names from a read, so a later send of
the same operation can name other rows, or none. What the first send did is in the record, and that is what a later
send is answered with. ADR 0634 gave this to writes of derived rows; a delete is the other statement whose rows are
derived, and it has none of it yet.

## Why
A DELETE reads its candidates (coordinator.rs:4160-4163), takes their row ids, and sends them under the statement's
query id as the operation id (:4177-4192). Wendelon binds the id to a digest over the table, the count and every row
id in canonical order (consensus/decisions.rs:426, `delete_request_digest`), and looks the id up with that digest
before anything else (network/data_server/deletes.rs:397-404).

For a DELETE that WAS applied and whose answer was lost, the rows it deleted are gone, so the second send cannot read
them again:

| what the second send reads | what the caller is told today |
|---|---|
| no candidate | **OK, 0 deleted.** `execute_delete_with_candidates` answers `(0, 0, 0, 0)` without asking the storage (coordinator/delete.rs:140-142). That is false: the first send deleted rows. |
| other rows (rows that match the predicate have arrived since) | a storage error, `WRITE_KEY_CONFLICT` (deletes.rs:642-645: the id is bound to another digest). Nothing more is deleted, but the caller does not learn that the first send was applied. |
| the same row ids (they were written again in between), without RETURNING | the first send's three counts, from the record (deletes.rs:404-460). Right. |
| the same row ids, with RETURNING | **the rows of the LATER read, as deleted.** The coordinator projects RETURNING from this send's candidates (coordinator.rs:4164-4170) before it sends; the same ids give the same digest, so Wendelon answers the first send's counts; `verify_delete_returning_receipt` (coordinator.rs:4453) compares counts only. Example: `DELETE .. WHERE id = 1 RETURNING v` deletes v = 10; another operation inserts id 1 with v = 20; the first is sent again and answers v = 20 as deleted. It was not, and it is still there. Found by Claude by reading (chatd 72609); not run. |

The first row is DC-365. It and the fourth were read in the code and have not been run; the RED below is their first
run.

What is there to build on:
- The look-up of an operation's record, `StorageWrite::operation_unrecorded` (toron-core/src/storage.rs:465), by the
  operation's own identity, `OperationTarget`. Wendelon's adapter answers it with one read barrier at the decision
  leader and one mapping (wendelon_storage.rs:526-551): no record is `Ok`; a record is the typed error
  `operation_recorded` with "applied", "still open", "refused (cause)" or "retired, outcome no longer known". In
  Today mode it answers "no record".
- INSERT ... SELECT asks it before its "0 rows" (coordinator.rs:3655-3668), and the adapter asks it after a refused
  payload of derived rows (wendelon_storage.rs:582-604, `write`).
- The caller of a SQL statement receives `operation_recorded` as `SqlErrorCode::OperationRecorded` and asks the outcome
  with the resolve message. For a delete that answer carries the three counts: the record keeps them
  (`delete_counts`, decisions.rs:4613; wendelon_storage.rs:882).

## Decisions
1. **A delete says "0 deleted" only of an operation that has no record.** When the read gives no candidate, the
   coordinator asks `operation_unrecorded` with the statement's operation before it answers. `Ok`: "0 deleted", as
   today. `operation_recorded`: that error. A look-up that fails: the look-up's error (`MutationTimeout` when the
   deadline passed, else `MutationUnknown`), never "0 deleted". This is ADR 0634's decision 4, for the second writer
   that needs it.
2. **A delete whose rows were refused for its operation id is answered from the record.** In Wendelon's adapter,
   `delete_rows` looks the operation up after `WRITE_KEY_CONFLICT`, with the function that `write` uses for derived
   rows, and answers `operation_recorded` when there is a record. No record, or a look-up that fails, leaves the
   refusal as it was.
3. **No new entry and no new field.** The look-up is the one ADR 0634 built; the delete's request already carries
   what `OperationTarget` needs (tenant, table, table object, operation id, deadline). Every delete in Toron computes
   its rows from a read, so its request gets no `payload_origin`: there is no delete of fixed rows to tell apart. If
   one is ever written, it names its origin then, as ADR 0634's decision 1 says of writers.
4. **The empty case moves to the coordinator.** `execute_delete_with_candidates` takes only the delete half of the
   storage and cannot look anything up. The coordinator's DELETE arm has both halves, as the INSERT ... SELECT arm
   has. The helper keeps sending a delete that has candidates, and loses its short cut; its unit test of that short
   cut (coordinator/delete.rs:205) goes, and the case is tested at the coordinator.
5. **A delete with RETURNING asks the look-up before its read.** Its answer is rows, and rows come only from this
   send's read: no record can give the rows of an earlier send, and the storage's counts cannot tell which send they
   belong to. So a record, whatever it says, is answered `operation_recorded`, and only an operation without a record
   goes on to read, delete and return. Decision 1's look-up is then not asked a second time. A delete without
   RETURNING does not pay this: its answer is counts, and the record's counts are the first send's.
6. **Today mode keeps today's answers,** as in ADR 0634's decision 7: the look-up answers "no record".

With these, every later send of an applied DELETE is covered:

| what the second send reads | answer |
|---|---|
| the same row ids, without RETURNING | the first send's counts, as today |
| any of these, with RETURNING | look-up before the read, `operation_recorded` "applied"; nothing is read or returned |
| other rows | refused, look-up, `operation_recorded` "applied" |
| no candidate | look-up, `operation_recorded` "applied" |
| the read fails | that error; nothing false is said |

### Not chosen
- **Answering OK with the first send's counts from the record.** The record of a delete has them, unlike that of an
  INSERT. It would make the second row of the first table an OK. Against it: a second mapping of a record beside the
  one ADR 0634 made the only one; RETURNING still could not be answered; and the caller of an INSERT ... SELECT and
  of a DELETE would learn the same fact in two ways. The resolve message gives the counts to whoever asks.
  **This is the one question of taste in the plan, and the voters may turn it.**
- A look-up before the read of every delete. Not chosen in ADR 0634, for the same reasons: every first send would pay
  for it. Decision 5 takes it for RETURNING alone, where the answer is otherwise false.
- **For RETURNING, an answer of the storage that tells whether its record stood before this send** (Claude's first
  form). It would cost a first send nothing. But the client repeats one send by itself when an answer is lost, and the
  record it then meets is its own: that must not be read as an earlier send, and telling the two apart needs a mark
  of the send in Wendelon's record or answer. A change there, for a statement form that can pay one barrier. It can
  replace decision 5's look-up later without changing what a caller sees.

### Not cured here
- **A first send that is still on its way when a later send is answered.** A later send that reads no candidate and
  finds no record says "0 deleted"; if the first send then deletes rows, that answer was given of an operation that
  deleted. For a DELETE this needs more than for an INSERT ... SELECT: the rows must be gone at the later send's read
  and there again at the first send's evaluation, so another operation must have deleted and written them in between.
  With RETURNING the same window is there after decision 5: a first send on its way has no record yet.
  ADR 0634 names the same limit and its cure (a recorded "nothing written", which would refuse the late first send).
  Wendelon can record a delete that matched nothing (`RecordNoop`), but only for a statement that names at least one
  row (deletes.rs:321); a delete without candidates names none. Registered beside DC-365; not a condition of this ADR.
- DC-370: the plan nodes and trait entries named after statements.

## Algebra
No fold and no order changes. The answer of a later send becomes a function of the operation's record where it was a
function of the later read. Over an operation without a record the function is the old one.

## Consequences
- Every DELETE with RETURNING costs one read barrier at the decision leader under ParentDecisions, before its read.
- A DELETE that matches nothing costs one read barrier at the decision leader under ParentDecisions. Such deletes can
  be frequent (a job that deletes what has expired and usually finds nothing). Measured in verification 7; if it is
  too dear, the cure is the recorded "nothing written" above, which also needs the barrier, so there is no cheaper
  honest form that I see.
- A caller that sends an applied DELETE again gets an error code where it got a false "0 deleted" or a storage error.
  A caller that treated "0 deleted" on a retry as success must now resolve the operation; that is the point.
- ADR 0542's census of the calls that carry the statement's deadline grows by the look-ups.

## Verification
RED first, on main:
1. **The defect, in Toron's coordinator with a storage that keeps records** (the fixture of ADR 0634's tests): a DELETE
   is applied, the same statement is sent again under its operation id. Today: OK, 0 deleted. Wanted:
   `operation_recorded` "applied". The test first shows that the first send deleted its rows.
2. **The same through three daemons** (nilket-e2e, beside leader_loss_outcome.rs): DELETE, then the same query id
   again; the answer is `OperationRecorded`, and the resolve message gives the first send's counts.
3. **RETURNING of rows that were not deleted:** `DELETE .. WHERE id = 1 RETURNING v` deletes v = 10; id 1 is written
   again with v = 20; the first statement is sent again under its operation id. Today: v = 20 is returned as deleted.
   Wanted: `operation_recorded` "applied", and the row with v = 20 is still read afterwards.
GREEN beside it:
4. Other rows under the same id: `operation_recorded` "applied", and not one of the new rows is deleted.
5. Controls that must stay as they are: a first DELETE that matches nothing answers "0 deleted" and leaves no record;
   a look-up that fails gives its own error and never "0 deleted"; Today mode answers as today; a DELETE with
   RETURNING on a first send returns the rows it deleted, and no rows when it has no candidate; a delete without
   RETURNING whose read gives candidates asks no look-up.
6. Mutations, each to be caught: the look-up before the read is skipped for RETURNING; a failed look-up is read as "no record"; the
   adapter looks up after every error and not only after the refusal for the id; the look-up runs when candidates
   exist.
7. Measured, no verdict, told at the SOURCE: the time of a DELETE that matches nothing and of a DELETE with RETURNING,
   before and after, in a release build against three daemons, with the decision leader on another node than the
   coordinator's, which is the dear case.

Files: toron coordinator.rs and coordinator/delete.rs, wendelon_storage.rs, their tests; nilket-e2e. No wire, no
stored form, no change in Wendelon.
