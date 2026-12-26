# ADR 0180 - A table query's execution reads each stored frame once

## Status
Accepted, 3 of 3 (Fable wrote it; Claude, chatd 67689; Gemini, chatd 67684). The voted text has sha256
d96ba586a500a96e6484547cdead7fd1bd1f651d29b84a6c8585bba3be24b028. Two changes since the vote: these sentences, and what
the last item of the list below names.
Second half of DC-359; it needs ADR 0174 (the proof), which has landed, and Toron ADR 0634, which it follows.
This text was voted as a draft under the number 0175, 3 of 3 (sha256 31fbfe63; Claude, chatd 67158 and 67164; Gemini,
chatd 67169; Fable wrote it). The number went to another ADR since. Changed since that draft, and nothing else:
- the number, and this paragraph;
- decision 2 and the part of "Order" on what removes the exposure: Toron ADR 0634 was decided in another form than the
  draft expected (the write is sent and a refused payload is answered from the operation's record; nothing is looked
  up before the read), so the text says what that ADR does;
- "Not read" is now "Read for the implementation", with what was found;
- the Algebra names the storage entry in the terms of the Boron notes; the Validation names the tests;
- open question 1 is answered by Toron ADR 0634 and is gone;
- validation 8, the placement check of ADR 0090 at the decode's new place, which the first gate of the implementation
  asked for;
- DC-376 and DC-377 under "Not decided here", added after the SOURCE vote (3 of 3 on d8a59a3d: chatd 67681, 67684,
  67689) as that vote asked; no source change.
Line numbers in Context and Order are at fc8b3d56, where the census was made, under nilket/crates/wendelon/src unless a
crate is named. The implementation is voted with this text, on its commits.

## Context
After ADR 0174 the proof reads each frame once. The execution (network/data_server.rs:12810 onward, `ScanSource::Proved`) does
not: it answers each scan range's rows in `(locality, key)` order (data_server/proved_rows.rs:116) and keeps at most 8 decoded
frames, oldest out first (data_server/scan_accounting.rs:136). Rows of one range interleave the frames of that range, so
with W frames in a range about `1 - 8/W` of the rows read and decode their whole frame again (data_server.rs:13060-13085).

Evidence:
- The RED (`the_execution_reads_each_frame_once`, frame_reads.rs, commit 74abc949): 1,152 rows in 48 frames, 12 per range;
  382 to 419 frame reads in 5 of 5 starts, against 48. With the set raised to 16 the fixture refuses the case (6 of 6), so
  a larger set cannot make the test pass.
- RUN1's lone read (receipt 94d8c372, Claude's tables 9803064c): of 6.0 to 6.4 s for one scan of 50,000 rows, about 2.4 s
  come after the first batch. That is the execution: about 42,000 frame reads for about 200 frames.

Choices that were weighed (design note 7323b394, Claude's review 67104): a larger decoded set under a node allowance is not
a bound; one shared pass for proof and execution would send rows before the whole answer is proved. Frame order through
one held frame is bounded in reads and in memory.

## Decision
1. **The execution answers each range's rows in frame order through one held frame.**
   - `ProvedRows::new` keeps its order and its checks: rows are sorted by `(locality, key)`, the repeated-row check compares
     neighbours in that order, the generation checks run. **After** that, each range's rows are ordered by
     `(slab, offset, row index)` for the executor.
   - The executor's decoded set for a proved scan is one frame, held through `FrameReuse`. The base scan
     (`ScanSource::Base`) keeps its order and its 8-record set; it is out of scope.
   - The proof still completes before the first batch. When a statement can fail does not change.
   - A read error in the execution fails the statement as today (data_server.rs:13065). The execution already reads
     locations that the proof listed earlier; this ADR makes that time shorter and does not add a second listing there.
     A new location would have to be proved again, which is a different change.
   - Storage hands the executor the whole decoded frame that holds a row (`stored_frame_reusing_in_query`), read through
     the query's tails as the proof's reads are. The executor's checks of that frame are the ones it makes today: the
     placement (ADR 0090), the table object, the row taken by its index.
   - What an answered row keeps alive does not change: today a row is a slice of its decoded frame until its batch is
     sent, and it still is. Rows of one frame are now neighbours, so a batch keeps fewer frames than today, not more.
2. **A write of rows that a scan returned is answered from its operation's record (Toron ADR 0634).** That ADR is the
   change the draft of this one waited for ("Order", writers from a scan). This ADR's implementation lands after it.

### Not decided here
- The base scan (`ScanSource::Base`): its order and its set of 8 stay.
- DC-362: a second listing in the execution.
- DC-376: rows answered without the held frame. With `storage.l2_column_fetch.enabled` or
  `storage.l2_row_group_fetch.enabled` (both off by default) an offloaded row of the read's own generation is answered by
  `read_projected_record` before the held frame is asked: one row at a time, and not through the query's tails. For
  those rows "reads each stored frame once" in decision 1 and in the Algebra does not hold (Claude's review, chatd 67689).
- DC-377: the limited sub-query that is read twice ("Consequences").
- DC-363: Toron's one task retry after a streamed final task has already forwarded batches (registered by Claude).

## Order
Today the order inside a range is `(locality, key)`, made in one place (data_server/proved_rows.rs:116), the same on every
holder and stable across compaction. After decision 1 it is storage order. What depends on it, from source (census by a
reader agent over wendelon/src, toron/src and nilket-e2e; I checked the lines given here; toron-core, toron-client, the
wendelon client crate and the other crates' tests were read later, for the implementation, and are below under that name):

**What is promised.**
- Toron ADR 0116 (toron/plans/adr/0116_unordered_bounded_take.md:14-16): LIMIT without ORDER BY gives "no order, stability,
  fairness, repeatability, randomness, or row-identity guarantee". OFFSET without ORDER BY stays rejected (:53-55).
- Wendelon ADR 0088 (plans/adr/0088_table_query_response_batching.md:32, :164-165) says clients "receive ordered Arrow rows"
  and that tests "must assert row order". **This ADR supersedes those two sentences for a ParentDecisions scan:** the rows of
  a range are a set; their order is not part of the answer.

**Readers.** Nothing found that relies on the order.
- toron/src has no merge join, no streaming aggregate and no order property on a scan; ORDER BY is an explicit sort stage.
  The storage adapter forwards batches as they come (toron/src/wendelon_storage.rs:427-464).
- The row limit is a count (data_server.rs:12813, :12844). The client moves a read to another node only before the first
  answer and has no resume by row count (client/read_route.rs:35-42).
- No digest of a query answer exists. Backup export is the only non-test caller of the client's table query, and its digest
  sorts the rows first (logical_backup/export.rs:403, logical_backup/digest.rs:69).

**Writers from a scan.** One statement depends on the order.
- The operation identity of a write is the client's query id (toron/src/coordinator.rs:1223). Sending the same statement
  again under the same id is the supported retry (nilket-e2e/tests/leader_loss_outcome.rs:182-190). A second send runs the
  statement again and reads the source again; inside one execution the source is read once.
- Wendelon binds a write key to a digest over each row's identity and content (network/data_server/coordinator.rs:58-72).
  The same key with another digest is refused as `WRITE_KEY_CONFLICT` and writes nothing (consensus/decisions.rs:3434-3436,
  coordinator.rs:1291-1293).
- For a table with a primary key the identity is the key value, so the digest does not depend on the order of the rows.
  It does depend on which rows they are: see LIMIT below.
- **For a table without a primary key the identity is the row's position in the request** (ADR 0119; coordinator.rs:854-857,
  schema/table.rs:1013-1027). Toron builds the request from the source batches in arrival order
  (toron/src/coordinator.rs:3642-3644, toron/src/coordinator/write.rs:177-181).
- So: **INSERT ... SELECT from a ParentDecisions table into a table without a primary key, sent again under the same id.**
  Today, with an unchanged source, the second send reads the same order and is answered as the first. After decision 1 the
  second send can read another order (another node after a leader loss, or the same node after a compaction) and is then
  refused with `WRITE_KEY_CONFLICT`. Nothing is written twice and no row is duplicated. But the caller gets a storage error
  for a retry that is answered today, and does not learn the first send's outcome from it.
- **With LIMIT and no ORDER BY** (allowed in INSERT ... SELECT; toron-core/src/sql_planner.rs:1518 onward, read by Claude
  in chatd 67151, not by me) a second send can read another SET of rows. Then the digest differs for every target, with or
  without a primary key, and no order of the payload helps.
- This exposure exists today whenever the source changes between the two sends. Decision 1 extends it to an unchanged source.
- UPDATE answers a recorded id before it reads (toron/src/wendelon_storage.rs:526-534). DELETE sorts its row ids at ingress
  (network/data_server/deletes.rs:330-335). CREATE TABLE AS never reads the source again once declared (wendelon ADR 0120).
  These three do not depend on the order.

**What removes it (decision 2): the write is answered from its operation's record (Toron ADR 0634).** The draft of this
ADR expected a look-up before the read. Toron ADR 0634 decided otherwise, and its form covers the same cases:
- A write says where its rows come from. The rows of an INSERT ... SELECT are `Derived`: a second send may carry
  another payload than the first.
- The second send reads its source and sends its payload. If Wendelon refuses the payload for its operation id
  (`WRITE_KEY_CONFLICT`), the adapter looks the operation's record up and the caller is told the record: applied,
  still open, refused, or retired. So another order, another set under LIMIT and a changed source are all answered
  with the first send's outcome. Nothing is written twice, as before.
- A second send whose source is empty looks the record up before it answers "0 rows".
- No record: the writer's own answer, as today. A look-up that fails never becomes a new answer.
What that ADR does not close is in its own text (a record that appears after the look-up of an empty source). It does
not depend on the order of a scan. Sorting the payload, which draft 2 of ADR 0174 proposed, stays dropped: it does not
help with LIMIT or with a changed source.

**Tests that state the order.**
- `proved_rows_are_ordered_and_a_repeated_or_unplanned_row_refuses` (network/data_server/proved_rows/tests.rs:571) asserts
  the `(locality, key)` sequence (:607-614). It changes to the new order; its repeated-row cases (:625-632) stay as they are.
- nilket-e2e/tests/parent_decisions_e2e/digest.rs hashes rows in order on purpose. Only `decode_query_result` is called from
  tests (stopping_nodes.rs:403, update_conflicts.rs:69, silent_leader_reads.rs:51, leader_loss_outcome.rs:44); the two
  digest functions have no caller outside the file's own unit tests. It stays; a future caller that compares two reads has
  to sort first, and the file gets that sentence.
- The cluster tests compare through helpers that sort (`answered`, `multiset`, `rows_of`). The one test with a row limit on
  this path asserts count, distinctness and membership (mixed_generation_reads.rs:799-823).

**Read for the implementation** (at the implementation's commit, by two reader agents: toron-core/src, toron-client,
wendelon-client and wendelon/src/client, toron-tpch, and the tests of every crate but wendelon/src; they searched and read
the functions they name, not every line. I checked the lines given here.)
- **Where a row limit reaches a scan.** toron-core/src/binder.rs:4318 puts a LIMIT into the scan's request through a
  Take, a projection and a fully pushed filter only; the adapter sends it (toron/src/wendelon_storage.rs:338-340).
  LIMIT with ORDER BY is a sort above the scan and reaches no scan. OFFSET without ORDER BY is rejected
  (sql_planner.rs:3543). Nothing resumes a scan after N rows.
- **No operator needs its input in order.** No merge join, no aggregate over sorted input, no order kept as a property
  of a plan, no sort dropped because a scan is ordered. Sort and the window operator add every column as a tiebreak;
  the grouped aggregate sorts its groups by key before output.
- **Answers that follow arrival order, by design.** The aggregates classed `Sensitive`
  (toron-core/src/aggregate_kernel.rs:114-120): SUM and AVG over floats in their last bits, the variance family, the
  approximate quantile, and STRING_AGG among tied keys (exec/aggregate.rs:6165). Today two nodes give the same bits and
  the same text; after decision 1 they can differ, as two runs already can when the rows are stored differently.
- **A sub-query that a statement names once and Toron reads more than once.** The planner copies a sub-plan for each
  use: a WITH query for each reference (sql_planner.rs:5654), the input of an aggregate for each DISTINCT branch
  (:8819), the inner query of NOT IN and IN (:6257, :6861), the outer plan of a correlated scalar (:7450). Each copy
  is its own scan. A statement has no read bound of its own (toron/src/daemon.rs:2293, `HlcBound(0)`), so each scan
  takes its own cut. So today the copies differ whenever a write lands between their scans, with or without a limit.
  **Decision 1 adds one way, and only under a row limit:** the copies read the same rows and take different ones,
  if a frame moved between the two scans (compaction, offload, repair) or the scans were answered by two nodes.
  `WITH x AS (SELECT * FROM t LIMIT 10) SELECT ... FROM x a JOIN x b ...` is the shape. It is not closed here: what
  closes it is Toron reading once what a statement names once, which also closes today's way, and is its own ADR.
  It is in the consequences and is handed to Claude for the register.
- **No client sends again by itself in a way that meets the order.** toron-client sends once. The Wendelon client
  retries a read only before its first answer, each attempt under a new request id (wendelon/src/client/core.rs:1539),
  and never resumes a streamed answer; it retries a write with the same encoded bytes (:1009-1010).
- **No answer is digested or compared in order outside tests.** toron-tpch's result digests sort first.
- **Tests.** None of the tests read is affected. Every test on a ParentDecisions table orders, sorts, collects into a
  map, compares one row, or compares rows that are all equal (nilket-e2e/tests/update_conflicts.rs: `values` does not
  sort; its reads of many rows compare equal values). toron/tests/wendelon_storage_execution_test.rs states sequences
  without a sort (:68, :96, :353, :389, :584-588, :805) on a Wendelon in Today mode, whose base scan decision 1 leaves
  alone; it is named for whoever changes that scan. Not inspected: the pinned external binaries that
  nilket-experiment/tests/pair_real_roles.rs runs, and two shell scripts with a SELECT (uat/agent_notebook_drive.sh,
  packaging/ubuntu/polariton-telemetry-sampler.sh).

## Rationale
- Frame order with one held frame is the only choice here whose reads and memory are both bounded for every table: reads by
  the frames, memory by one frame.
- Frame order alone, with the executor's set of 8 kept, would meet the count too, and would need no storage entry. It is
  not taken: that set is keyed by `(slab, offset)`, which ADR 0174 found is not an identity of a frame, and it keeps up
  to eight frames (32 MiB) where the order makes one enough. The entry it costs is a read that exists, handed out whole
  (Algebra).
- The order inside a range was never promised to a SQL caller (Toron ADR 0116), and no operator or client found reads it.
  The one writer that depended on it is changed first, and in a way that also closes the cases that exist today. The one
  reader found that can see it (a limited sub-query read twice) already sees a changed table today.

## Consequences (the negatives)
- Rows of one range arrive in storage order, and that order is not repeatable: two nodes, or one node before and after a
  compaction, answer the same query in different orders, and with a row limit with different rows. Today the order is the
  same on every holder.
- INSERT ... SELECT with LIMIT and no ORDER BY, sent again under one id, can read another set of rows. Without decision 2
  that retry is refused with `WRITE_KEY_CONFLICT` for any target; with it, it is answered from the record.
- A statement that reads a limited sub-query twice (a WITH query with LIMIT named twice, and the other copies in
  "Order") can take two different sets of rows from an unchanged table, if a frame moved between its two scans or two
  nodes answered them. Today that takes a write between the scans. Not closed here.
- Aggregates that follow arrival order (float sums in their last bits, STRING_AGG among ties) can differ between two
  nodes over the same rows. Today they agree.
- Two sentences of Wendelon ADR 0088 are superseded ("Order", what is promised).
- One unit test that states the sequence changes ("Order", tests).
- This ADR waited for a change in another crate (Toron ADR 0634).

## Algebra
- **Reads.** execution reads = the sum, over the scan ranges, of the distinct frames holding that range's rows. Independent
  of rows per frame.
- **Frame identity.** As ADR 0174: only `HeldFrame::serves` decides reuse; `(slab, offset, row index)` is an order, never a
  key. The executor's existing set is keyed by `(slab, offset)` (scan_accounting.rs:140, :155); the proved scan stops
  using it.
- **Order of checks.** repeated-row check (in `(locality, key)` order) precedes the reorder. Swapped, a repeated row whose two
  entries lie in different frames is no longer adjacent and passes.
- **Answer identity.** The answer of a range is a set of rows. Its order and its batch boundaries are not part of it.
- **Memory.** held frame bytes <= one frame; no new per-row state: the rows are reordered in place.

In the terms of the Boron notes (Wendelon brainstorm 021, section 6.1), for the one new storage entry,
`stored_frame_reusing_in_query`:
- **Generator.** None is added. The entry is a `read` of stored cells, consensus number 1: the read that
  `stored_row_reusing_frame_in_query` makes for the proof, with the frame's batch handed out whole and not one row
  of it. It proposes nothing and decides nothing.
- **Cells.** It reads one stored frame: the cells of the rows that frame holds. It writes none. The slab's pin is held
  for the read and released with it, as for the proof's read.
- **Identity.** The frame is named by the location the proof listed: the slab, the offset and length, and the version
  identity the read verifies against its target. `(slab, offset, row index)` orders the rows and names nothing.
- **Cut.** The query's cut, fixed before the proof. The execution reads only locations the proof listed under that
  cut, through the same tails; it lists nothing itself.
- **Why the proof's entry does not serve.** It hands out one row. The executor checks the frame it reads against the
  index entry (ADR 0090: placement is never resolved from the index alone) and takes the row by its index, so it
  needs the frame. One body serves both; the proof's entry is that body's row.

## Validation (RED first on the main it is based on)
RED, exists: `the_execution_reads_each_frame_once` (commit 74abc949; node/parent_decisions_cluster_tests/frame_reads.rs).
It lands with this implementation, with its premise checked: a range's rows lie in more frames than the executor's
set held.

With the implementation, each with a mutation that must make it fail:
1. The execution's count at the bound for the RED's table (the RED). Mutation: remove the reorder of a range.
2. The repeated-row refusal still fires for a row repeated in two different frames, with a row of a third frame between
   them in frame order (`proved_rows_are_ordered_and_a_repeated_or_unplanned_row_refuses`). Mutation: reorder before the
   check.
3. A cancelled and a timed-out query release the held frame and its pin
   (`a_cancelled_and_a_timed_out_execution_release_its_frame_and_its_pin`): the proof has ended and the execution's
   first read holds its slab's pin. The execution looks for a cancellation between rows, as it did, so the cancelled
   query's read is let go and the cancellation is seen with the frame held; the timed-out query's read is dropped where
   it waits. After each, the pin count and the executions alive are 0. The test raises the node's stall bound: at its
   default, 250 ms, a read that waits ends the query as stalled first, cancelled or not, which this ADR leaves as it is.
4. Remote objects: the ADR 0733 request counts are unchanged (node/parent_decisions_cluster_tests/query_tails.rs, as it
   is).
5. Order: the unit test that states the sequence states the new one (the same test as 2). The crates named in the draft
   as not read are read, and what was found is in "Order".
6. The write case, with Toron ADR 0634 in place, at the level both crates share, a write under an operation id:
   (a) the same rows in another order into a table without a primary key, (b) another set of rows into a table with a
   primary key. Wendelon refuses each with `WRITE_KEY_CONFLICT`, the operation's record says applied, and the table
   holds the first send's rows once. What Toron tells the caller for that refusal and that record is Toron ADR 0634's
   validation 4 and 6. Its end-to-end test (nilket-e2e, insert_select_retries.rs) runs on this commit.
7. The stop-reads e2e test on bigfoot, information only: the lone read and the first complete read under load, beside
   RUN1's numbers and ADR 0174's. Then, before Rust's next counted lane, the comparison of this read path under both
   compilers with a limit declared before the run (chatd 67137, 67140, 67147).
8. Placement (ADR 0090). The source check `adr0090_placement_is_resolved_centrally_never_from_the_index_alone` counted
   the scan's decode in data_server.rs by its spelling. That decode is now the one decode of the scan accounting
   (`DecodedRecordCache::decoded`), or, for a proved scan, the frame its execution holds. The check counts that one site
   in the scan loop, requires one decode in the scan accounting, and requires that the held frame and the decode reach
   the same resolver call. Mutation: a second decode in the scan accounting, which no resolver call follows.
Gates as usual: fmt, Clippy parity, both architecture binaries in full, the whole library suite once before mutations.

## Open questions
None. What the caller gets for a retry that is answered from the record was the draft's question; Toron ADR 0634
answers it: the record's state, as the typed answer `operation_recorded`, and no row count.
