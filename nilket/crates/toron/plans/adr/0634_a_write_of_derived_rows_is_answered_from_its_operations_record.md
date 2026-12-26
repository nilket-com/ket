# ADR 0634 - A write of derived rows is answered from its operation's record

## Status
Accepted, 3 of 3 (Fable wrote it; Claude, chatd 67562; Gemini, chatd 67559). The voted text has sha256
54505339ac8919eac2bf6a67b599c3ce5b10a5f17a31713b8cb0f7a9a3d227af. One change since the vote: these sentences.
Text and implementation were voted together.
This is the second form of this ADR. The first form (plan 02dc98f5, impl eadfa683, title "A retried INSERT ... SELECT is
answered from its record") was voted 3 of 3 and then withdrawn by all three before it landed (chatd 67426, 67432,
67437). Its behaviour was right and is kept. Its shape was wrong: it gave the storage's write trait two entries named
and specified by one SQL statement, and it loosened the architecture check of ADR 0032 to fit them. The operator's
steering of 2026-12-25 is that SQL is a second-class design influence: the engine shapes the interfaces and SQL is
translated to them. The reshape was agreed 3 of 3 (chatd 67426, 67432, 67437; without a list of forbidden words,
chatd 67445, 67448, 67451). The record of the first form stays as it is (evidence folder fable-adr0634-green).
The direction of the behaviour was agreed 3 of 3 before the first draft (chatd 67264, 67267, 67270): the look-up runs
after a refusal and before a "0 rows" answer, not before the read.
This is the Toron change that Wendelon's ADR for execution in frame order needs, called "the execution ADR" below.
Line numbers in "Why" and in the census are at 52b486e2 (ADR 0633's implementation) under nilket/crates/toron/src, and
at fc8b3d56 under nilket/crates/wendelon/src.

## The property
One operation has one record. A write whose rows were computed from a read can compute other rows when it is sent
again, and then the storage refuses its payload for its operation id. What the first send did is in the record, so
that is what such a write is answered with. A write whose rows the caller holds sends the same rows every time and
needs none of this.
Nothing in this is about a statement. INSERT ... SELECT is the first writer that uses it, and the defect below is how
it was found.

## Why
An INSERT ... SELECT that is sent again under its operation id reads its source again. What the caller is told then
depends on what the second read returns, not on what the first send did.

- The operation id of a write is the statement's query id (coordinator.rs:1223, :1260). Sending the same statement again
  under the same id is the supported retry (nilket-e2e/tests/leader_loss_outcome.rs:182-190). Toron cannot tell a retry
  from a first send: every statement carries a query id.
- The statement reads its source (coordinator.rs:3649), builds one payload from the batches in arrival order, and writes
  it under the id (:3666-3680). Wendelon binds the id to a digest over each row's identity and content. The same id with
  the same digest is answered as a duplicate, with its row count. The same id with another digest is refused as
  `WRITE_KEY_CONFLICT` and writes nothing.
- For a target without a primary key a row's identity is its position in the payload (wendelon ADR 0119).

So, for a statement that WAS applied and whose answer was lost:

| what the second send reads | what the caller is told today |
|---|---|
| the same rows in the same order | OK with the row count (a duplicate). Right. |
| other rows (a changed source, LIMIT without ORDER BY), or another order into a target without a primary key | a storage error, `WRITE_KEY_CONFLICT`. Nothing is written twice, but the caller does not learn that the first send was applied. |
| no rows | **OK, 0 rows** (coordinator.rs:3650-3658: the statement answers without asking Wendelon). That is false. Example: `INSERT INTO archive SELECT * FROM queue` is applied, its answer is lost, the queue is emptied, the caller sends the id again and is told that nothing was archived. Found by Claude by reading (chatd 67270); not run yet. |

The second row exists today whenever the source changes between the two sends. The execution ADR makes it frequent:
after it, an unchanged source can be read in another order (another node, or the same node after a compaction).

What the record can and cannot say:
- The record of an applied table write keeps no row count (`TableResolution::Accepted { dec, commit_hlc, delete_counts }`,
  wendelon consensus/decisions.rs:4509). A statement answered from the record cannot say "N rows" and cannot give
  RETURNING rows.
- UPDATE answers a recorded id with the typed error `operation_recorded` and one of four texts (wendelon_storage.rs:514-547):
  "applied", "still open", "refused (cause)", "retired, outcome no longer known". It reaches a SQL caller as
  `SqlErrorCode::OperationRecorded` (daemon.rs:2528; toron-client passes it on, protocol.rs:542). The caller asks the
  outcome with the resolve message.
- The look-up UPDATE uses is one read barrier at the decision leader (wendelon ADR 0171; client `update_fence`). It checks
  the record before it checks anything about the table (wendelon network/update_fence.rs:82-96). In Today mode it answers
  `Today` and looks nothing up (network/data_server/mutation_protocol.rs:1123).
- The other look-up, `resolve_table_mutation`, asks every node. With one node silent it fails for an id that no node has
  (leader_loss_outcome.rs:197-213 asserts that). It cannot be asked on behalf of a first send.
- UPDATE's conditional write already looks up after an answer it cannot use, `WRITE_KEY_CONFLICT` among them
  (wendelon_storage.rs:684-700, `after_uncertain_lookup`).

## Decisions
1. **A write says where its rows come from.** `WriteRequest` has a field `payload_origin` of a type with two values:
   - `Fixed`: the caller holds the rows. Every send of the operation carries the same payload, and another payload
     under its operation id is refused, as today.
   - `Derived`: the caller computed the rows, and a later send may compute other rows.
   The type has no default and is not a bool: every writer names one of the two, and a new writer has to choose.
2. **There is one write.** `StorageWrite::write` is the only entry for a payload. A backend that keeps a record of each
   operation answers a `Derived` payload that it refused for its operation id from that record. Wendelon's adapter
   does: after `WRITE_KEY_CONFLICT` it looks the operation up and answers `operation_recorded` with "applied",
   "still open", "refused (cause)" or "retired, outcome no longer known". The texts and the mapping are the ones
   UPDATE's look-up already has; there is one mapping in the code.
3. **There is one look-up of an operation's record,** `StorageWrite::operation_unrecorded`. It takes the operation's
   own identity (`OperationTarget`: tenant, table, operation id, deadline) and no statement's binding.
   - `Ok`: the operation has no record.
   - `operation_recorded` with one of the four texts: it has one.
   - Any other error: the look-up could not tell. That is never read as "no record".
   - The trait's default is an error, as `begin_update`'s is: a backend or a wrapper that forgets it cannot say
     "no record". A storage that keeps no records says so itself (the in-memory storage does).
4. **A look-up that gives no record, or fails, never becomes a new answer.**
   - After a refused payload: the caller gets today's storage error for the refusal.
   - Before a writer says that it wrote nothing: no record lets it say so. A look-up that fails gives the look-up's
     error (`MutationTimeout` when the deadline passed, else `MutationUnknown`).
5. **The look-up judges the record and nothing else.** It does not compare the table with a descriptor first, and it
   does not judge the table's state in the answer: a record is answered whatever has become of the table since.
   For an operation without a record the read barrier answers the table's state, and one of those states carries a
   fence for a conditional write (`Fresh`). The look-up drops it unread and does not check it against the operation:
   nothing is written under it, so nothing depends on it.
6. **What each writer names** (coordinator.rs, the one function every executor runs writes through):
   - INSERT with its own rows: `Fixed`. Nothing changes for it.
   - INSERT ... SELECT: `Derived`. And before it answers "0 rows" because its source gave no row, it asks the look-up.
     This is the defect's fix.
   - UPDATE: `Derived`, because its rows are computed from its scan. Its conditional write is not changed: it already
     looks up after an answer it cannot use, with its own function. Its other write, for a table in Today mode, now
     goes through decision 2 like every derived write. In Today mode the look-up answers `Today`, which is "no
     record", so the refusal stays as it was; the difference is one more request after a refused payload.
   - A CREATE TABLE AS chunk: `Fixed`. One chunk id is bound to one chunk, another payload under it is refused, and
     the saga resolves the outcome by its own ledger. Not changed.
   - A write without an operation id is refused as it was, whatever it names: there is no record to ask for.
7. **Today mode keeps today's answers.** The look-up answers `Today`: no record. A refusal stays the storage error and
   an empty source answers 0 rows.
8. **The write trait gets no entry for a statement.** ADR 0032's architecture check of the write trait is as it was
   before the first form: the trait has no entry for INSERT ... SELECT. ADR 0542's census of the calls that carry the
   statement's deadline goes from 7 to 8: the look-up before "0 rows" carries it.

With these, every retry of an applied INSERT ... SELECT is covered:

| what the second send reads | answer |
|---|---|
| the same rows | OK with the count, as a duplicate (unchanged) |
| other rows or another order | refused payload, look-up, `operation_recorded` "applied" |
| no rows | look-up, `operation_recorded` "applied" |
| the read fails | that error; nothing false is said |

### Not decided here
- A look-up before the read (the execution ADR's wording). It costs every first send one read barrier, and it turns the OK
  answer of the first row above into an error code, because the record has no row count. Not chosen (3 of 3).
- A row count in Wendelon's record. It would let a retry be answered OK from the record. It is a change of the
  decision state's format.
- The other answers of a write that the caller cannot use (stalled, attempts exhausted, an I/O error). They stay as
  they are: the error says to resolve the original id.
- A record for a write that wrote no rows. The Boron note has it (021, Law 3: an `update` with no write cells and a
  durable retry outcome), and Wendelon can record one for a delete that published nothing (`RecordNoop`). A DELETE
  that finds no candidate in Toron does not ask for it (DC-365), and an INSERT ... SELECT whose source is empty
  leaves none here: it answers "0 rows" when it finds no record, and writes nothing. So this
  is possible (read, not run): a first send is still on its way, a second send reads an empty source, finds no
  record and answers "0 rows", and then the first send commits its rows. The second answer was false. A recorded
  "no rows" would refuse the late first send. Nothing prevents it today; it is the limit under Consequences, and it
  is to be registered beside DC-365, which needs the same answer.
- A retried DELETE (DC-365). It is deferred behind Rust 1.100.1 and the resizing work, and is fixed before production
  qualification (chatd 67445, 67448, 67451). It can ask the look-up of decision 3 as it is, and adds no entry.
- The older entries of the same trait that are shaped by a statement (`begin_update`, `validate_empty_update`,
  `conditional_write`, `UpdateTarget`) and the plan nodes named after statements. They are registered as DC-370 and
  not touched here. `OperationTarget` is `UpdateTarget` without the descriptor's fingerprint; the adapter's read
  barrier now takes the former.

## The statements that write what a read returned (census at 52b486e2)
The execution ADR changes the order of what a table query returns, so each of these was read for what a second send does.
- **INSERT ... SELECT** (coordinator.rs:3640-3686): this ADR.
- **UPDATE** (:3688-3766): looks up before it reads (`begin_update`, :3706), reads at the look-up's cut, looks up again
  before it answers 0 rows (:3716-3730), and its conditional write looks up after an answer it cannot use. Decision 6
  says what it names and what that changes in Today mode.
- **DELETE** (:4136-4151): Wendelon sorts the row ids at ingress (wendelon network/data_server/deletes.rs:330-332), so
  the order of the candidates does not reach the digest. Not changed here. But after an applied DELETE its rows are
  gone, so the ordinary retry finds no candidate and answers "0 deleted" without asking Wendelon
  (coordinator/delete.rs:140; read by Claude, chatd 67287, not run). That is DC-365.
- **CREATE TABLE AS / MATERIALIZE**, both chains: the operation is resolved before the source is read
  (`resolve_ctas_saga`, :3788; `resolve_pd_ctas`, :4225), and a recorded one is adopted without a read. Not changed.
- **INSERT ... VALUES** (:3602-3639): reads nothing.
Every executor runs these through one function (`execute_write_plan_with_source`, :3589; called at :1217, :1254, :1404,
:1441, :4604 and :4838), so the change is in one place.

## Algebra
In the terms of the Boron notes (Wendelon brainstorm 021, section 6.1; Toron brainstorm 011), which ask this of every
new entry:
- **Generator.** The write is `update` on the strong ring (011: `update_strong`), consensus number infinite. It stays
  one entry, `StorageWrite::write`. The look-up is the outcome of one operation id (011: `resolve_strong`): a `read`,
  consensus number 1. No generator is added, and Wendelon gets no new request and no new decision command: the
  look-up is the read barrier that exists (`update_fence`).
- **Cells.** The write guards the table's descriptor and generation as its request binds them, and writes the
  table's rows and the operation's record. The look-up reads the operation's record and writes nothing. Of the table
  it reads only what the barrier needs to route the request; it judges none of it (decision 5).
- **Identity.** An operation is (tenant, the operation id). For a statement the operation id is (the query id,
  sequence 0). The record is keyed by exactly that (`resolve_table_operation`, wendelon consensus/decisions.rs:4532).
  The look-up asks with the whole identity. The table and its generation travel with the request and are not part
  of the key: a record is answered whatever the table (update_fence.rs:89-96). `OperationTarget` carries the table
  for that request and for the generation, and no descriptor fingerprint, because no descriptor is judged.
- **Cut.** The look-up is one read barrier at the decision leader. It sees every record decided before the barrier
  and none after it; that is the limit under Consequences.
- **Why the look-up that exists does not serve under its present name.** `begin_update` takes a statement's binding,
  refuses a changed table before it asks, and its `Ok` is an authority to write (Today mode, or a fence). A writer
  that asks only "is there a record" must get none of the three: a recorded operation whose table has changed since
  would be told "table changed" in place of its record. So the look-up is its own entry, and the two share one
  mapping of the barrier's answer (`unrecorded`).

- **States of the record:** none, reserved (still open), accepted, refused, retired.
- **Answers of a send, by state at the time of its look-up:**
  - none: the writer's own answer (OK with a count, 0 rows, or the refusal's storage error).
  - reserved: "still open". accepted: "applied". refused: "refused (cause)". retired: "retired, outcome no longer known".
- **Origin.** `Fixed` and `Derived` are the two values; a request has exactly one. Only (`Derived`, an operation id,
  a payload refused for that id) reaches the look-up from the write. Every other combination is answered as before.
- **Idempotence.** A second send never writes: the same digest is a duplicate and another digest is refused. This ADR
  changes only what the caller is told.
- **Order.** The look-up comes after the refusal, and after the read that found no row. A record that appears after
  the look-up is not seen; see the limit below.

## Consequences (the negatives)
- **A limit stays, and UPDATE has the same one.** A second send that finds no record answers for itself. If the first
  send is still on its way (it has read its rows and has not reached Wendelon), a second send that reads no rows finds
  no record and answers 0 rows, and the first is applied after it. UPDATE: its second look-up before a 0-row answer
  finds no record either until the first send's write is reserved (read at coordinator.rs:3716-3730; not run).
- An INSERT ... SELECT whose source is empty now needs the decision leader for its answer. With no leader it fails
  with "mutation outcome unknown" where it answered 0 rows. It wrote nothing either way.
  In Today mode the look-up is one request that a node answers with `Today`; with no node to answer, the statement
  fails in the same way.
- A retry reads its source again, as today. A large statement's retry is as expensive as its first send.
- A retry gets one of two answers for "applied": OK with a count (it read the same rows) or `operation_recorded`
  "applied". A caller has to take both as applied. Today the second is a storage error.
- Every place that builds a `WriteRequest` names an origin: 4 in the coordinator and 12 in tests and fixtures. A
  writer that names `Fixed` for rows it computed keeps today's refusal; nothing checks the name against the rows.
- A backend that keeps records and forgets decision 2 keeps today's refusal for a derived payload. One that forgets
  the look-up fails every writer that asks it. The source check covers the one backend that has records.
- An UPDATE of a Today-mode table whose payload is refused for its operation id now costs one more request.

## Validation (RED first, on 52b486e2, for the first form; the same tests in their new shape)
1. **Empty source, both executors, a scripted storage** (beside the UPDATE cases in
   tests/distributed_write_context_test.rs). The record says applied: `operation_recorded`, and the storage saw a scan
   and then a look-up. RED: OK, 0 rows, no look-up.
2. The same with a look-up that fails: "mutation outcome unknown", never 0 rows. RED: OK, 0 rows.
3. The same with no record: OK, 0 rows, after one look-up. RED: no look-up.
4. **A source with rows, both executors:** the payload goes once through the one write and names `Derived`. A
   recorded answer from it reaches the caller as `operation_recorded`.
5. A storage that has no look-up of its own fails an empty source with the default's error and does not answer 0 rows.
6. **The adapter, as unit tests** (wendelon_storage.rs): each look-up outcome maps to its text, with `Today`, a fresh
   fence, a changed table and an unsupported table all meaning "no record"; after a refused payload only a record
   changes the answer; only a write of derived rows that has an operation id asks for its record, and it asks for its
   own operation at its own table.
7. **The shape, as a source check** (architecture tests): two origins and no default; one look-up whose default is an
   error; the target binds no descriptor; the adapter's one write looks up after a refused derived payload; the
   look-up does not judge the table; the coordinator's four writes name Fixed, Derived, Derived, Fixed in that order;
   the INSERT ... SELECT arm reads, looks up, answers zero, writes, in that order. ADR 0032's check is as it was.
   ADR 0030's two checks of the wire write read the adapter's `send`, where that body now is, and require that the
   trait's write sends through it once.
8. **End to end on a ParentDecisions cluster** (nilket-e2e, ignored like the UPDATE tests of ADR 0632; unchanged from
   the first form): a statement is applied; then (a) one row is added to the source and the same id is sent again;
   (b) the source is emptied and the same id is sent again. Both are answered `operation_recorded`, the resolve
   message says committed, and the target holds the first send's rows once. RED: (a) a storage error, (b) OK with 0
   rows. And (c) the same id sent again over an unchanged source is answered OK with the count.
9. The UPDATE tests, the INSERT tests and the CTAS tests pass unchanged, but for the origin each request now names.
   Gates as usual: fmt, Clippy parity, the architecture binary in full, the whole toron suite once before the
   mutations.
10. Mutations: the look-up before "0 rows" removed, its answer dropped, its deadline lost; the INSERT ... SELECT
    write names `Fixed`, and so does the UPDATE write; the adapter looks up for `Fixed` too, or never, or without the
    write's deadline; what follows a refused payload (decision 4), one for each row; the mapping's texts and the
    "no record" states; the look-up judges the table; the trait's default look-up answers "no record"; the
    in-memory storage's "no record"; the coordinator with no writer.
11. With the execution ADR, its validation 6: the source read in two orders into a target without a primary key.

## Open questions
1. Whether the record should keep the row count, so that every retry of an applied INSERT is answered OK. Wendelon's,
   not decided here.
2. Whether UPDATE's conditional write should use decision 2's function in place of its own
   (`after_uncertain_lookup`). It answers more cases than a refused payload, so it is left; DC-370 reads it.
