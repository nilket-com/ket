# ADR 0174 - A table query's proof reads each stored frame once

## Status
Accepted, 3 of 3 (Claude, chatd 67164; Gemini, chatd 67169; Fable). The voted text has sha256 68e448d7d18797add663d047b73766f0fcb2f86e851d54955bc54befa5fdf2e5.
Changes since the vote. From the vote itself: this section, and decision 4 names `budget.max_locations` where it named
`budget.max_rows` (Gemini, chatd 67169). From the review of the implementation (Claude, chatd 67209): decision 2 has the
rule for a slab that answered `NotFound`; decision 4 gives turns while the winners are listed; validation 3 says that a
repaired child's frame is read once, where it said twice; validation 10 and 11 are new. Registered as DC-359.
This ADR is the proof and changes no order. The execution has its own ADR; it changes the order of an answer and lands after a
Toron change. Each ADR has one plan and one implementation.
Line numbers are at fc8b3d56, under nilket/crates/wendelon/src unless a crate is named.

## Context
A ParentDecisions table query has two phases (network/data_server/reader.rs:1263 `parent_decisions_table_query`):
- **the proof** (`prove_rows` -> `proved_winners`, reader.rs:1218 and :1106): it selects each key's newest Accepted version from the
  children's manifests and the certified base, then proves every winner stored here by reading its stored copies and
  comparing their digest;
- **the execution** (network/data_server.rs:12810 onward, `ScanSource::Proved`): it answers the table's scan ranges one after
  another, each range's rows in `(locality, key)` order (data_server/proved_rows.rs:116).

Both read a whole frame for one row.
- The proof calls, per winner, `proved_version_in` (reader.rs:896) -> `stored_rows_at_version`
  (storage/manager/version_identity.rs:788) -> `rows_at_locations` (:845). Per copy that is one resolution
  (storage/manager/tier_generation.rs:427), one read, checksum and copy of the whole frame, and one decode of the whole
  frame, of which one row is kept.
- The execution keeps at most 8 decoded frames, oldest out first (data_server/scan_accounting.rs:136). Rows of one range
  interleave the frames of that range, so with W frames in a range about `1 - 8/W` of the rows read and decode their frame
  again (data_server.rs:13060-13085).

For R rows in F frames that is R reads and decodes in the proof and about `R x (1 - 8/W)` in the execution, against F.

Evidence:
- The RED (node/parent_decisions_cluster_tests/frame_reads.rs, commit 74abc949): 1,152 rows in 48 frames, 12 per range. Proof
  1,152 reads every time, execution 382 to 419, in 5 of 5 starts.
- One read alone, nothing else running (RUN1, receipt 94d8c372; figures from Claude's tables 9803064c, which I read and did
  not recompute): a scan of 50,000 rows in about 200 frames on idle nodes gives its first batch after 3.8 s and ends after
  6.0 to 6.4 s, with one core busy, in 24 of 24 starts. That is about 50,000 frame reads in the proof and about 42,000 in the
  execution for 200 frames.
- Under load (96 readers, 30 s window) the same test completes its first read between 10.9 and 29.4 s on bigfoot and has
  failed two counted gate runs with no complete read (receipts b97fe0d2, f975d83a).

The same defect was removed from compaction by ADR 0097 and from the base scan's decode by ADR 0089. Certification and the
verifier already read in frame order through `FrameReuse` (storage/manager/lsm_driver.rs:5069, ADR 0128 and 0166;
`stored_copies_reusing_frames`, version_identity.rs:880). The proof was written after those and does not use them.

## Decision
1. **The proof reads its copies in frame order through one `FrameReuse`.**
   - Winners are selected as today. No frame is read for that, and the conflict check stays where it is.
   - Every winner's locations are listed (`version_locations`) and classified (`version_kind`) as today. Tombstones and
     unproved versions are not read.
   - The copies of all row winners form one work list, sorted by `(slab, offset, row index)`. The proof owns the loop. It
     reads each copy through a row-level call that shares the frame (`stored_row_resolved`, lsm_driver.rs:5528), extended
     to take the query's `QueryTails` so that ADR 0733's counts for remote objects stay as they are.
   - Each copy is still resolved, pinned and verified against its own target, per row, exactly as `FrameReuse` does it
     today. Only the read and the decode are shared.
   - Each copy's one-row slice is checked at once, exactly as `resolve_copies` checks it (digest at the generation the
     first copy resolves at, every other copy equal at that generation). The digest is computed per row as today. Only
     the result is kept: locality, location, generation position. No row bytes are retained.
   - `stored_copies_reusing_frames` is not used as it is: it drops the error, and the proof needs it for its refusal.
2. **A copy whose listed location no longer reads is listed and read once more.**
   Today a winner is listed immediately before its read. With one listing for all winners the time between the two grows
   from one row's read to the whole proof. Nothing keeps a listed location readable: the pin is taken inside the read
   (tier_generation.rs:435), and the listing takes none (version_identity.rs:108-118, :165-193). The ways a location can change are
   listed in "Ways a listed location can change" below.
   - **Which answers:** a typed stale location with reason `Superseded`, `OutsideGeneration` or `RowIndexMoved`, and
     `ErrorKind::NotFound` (a slab pending collection, lsm_driver.rs:5052-5057; a slab that is gone, :5570-5578).
   - **What happens:** the version is marked. After the first pass the marked versions' locations are listed again, and
     the new copies are read in a second frame-ordered pass. Once per version per statement.
   - **What a second failure gives** is what the first failure gives today: the Transient refusal for an error, the repair
     path or the refusal for a version with no location. It is not a new refusal and not a loop. The engine already has
     this rule for a read that names its version (ADR 0705 section 6, lsm_driver.rs:3853-3857: one re-resolution, the
     second answer is final).
   - **A slab that answered `NotFound` is not asked again in the same pass.** Its other copies in that pass are not
     read; their versions are marked like the one that was read, and the next pass asks the slab again. A slab or a
     remote object that is gone is gone for every row it held, and one read of a missing object costs two requests.
     Without this rule a missing object would cost two requests for each of its rows, where today it costs two.
   - **Which answers do not:** a fence or `WouldBlock`, `ConflictingVersion`, "requires restart reconciliation", and every
     other error. The listing refuses for the same reason (version_identity.rs:116, :172), so these stay the Transient refusal.
   - **The location kept for the execution is the one of the listing whose copies were proved.** After a second listing
     that is the new location, never the first one.
   - **Why this cannot answer a wrong row:** every copy that is read is checked against the winner's committed digest. A
     stale listing can cost a read or a refusal. It cannot pass another version's bytes.
3. **Repair is a second pass over the marked children only.** A winner that is not proved and has a child marks that child.
   After the passes of decision 2 each marked child is repaired once, as today's `repaired` set does, and only that child's
   unproved winners are listed and read again. A winner still unproved refuses as today.
4. **The loops yield.** After each frame, inside a frame after every `budget.max_locations` rows checked (the
   executor's existing yield unit), and after every `budget.max_locations` winners listed, the proof yields to the
   runtime. Neither one large frame nor the listing of many winners holds a runtime thread. A listing reads nothing and
   waits for nothing; today a read stands between two listings, and here all listings come before the first read.
5. **Cancellation and deadline are unchanged.** The proof runs inside `bound.run`, which drops its future at an await.
   Dropping it drops the `FrameReuse`, its frame and its pin.
6. **The execution is not changed here.** It reads the locations the proof hands it, in `(locality, key)` order, with its
   set of 8 decoded frames, as today. The order of an answer does not change: `ProvedRows::new` sorts whatever the proof
   hands out (reader.rs:1228-1259, data_server/proved_rows.rs:116), and the only other caller of the proof collects into an
   ordered map (reader.rs:2144-2187). So the order in which the proof finishes its rows is seen by nobody.

### Not decided here
- The execution's frame reads: the execution's ADR.
- Resolution stays per row. Every read takes the manager's state lock once (tier_generation.rs:439). Whether that lock
  limits a node after this fix is measured then; a change to it gets its own number (Claude, chatd 67128).
- The same pattern in two other places, registered by Claude: `network/data_server/repair.rs:254` reads a whole frame per
  row when it serves a child, and `network/data_server/base_fetch.rs:326` per base row of a page. Both matter for repair
  and for moving data to a new member.
- DC-362: the execution reads locations that the proof listed earlier, and a read error there fails the statement
  (data_server.rs:13065). A second listing there would need the new location proved again.
- DC-360 (the transport's stream limit is not a typed refusal) and DC-361 (a synced audit record per refusal).

## Ways a listed location can change
From the publishers (census by a reader agent; I checked every line given here against the source). "Reads" means a read
of the location as it was listed.

| Way | Publisher | Read of the old location | Second listing |
|---|---|---|---|
| Active slab sealed | storage/manager.rs:3395 | reads: same slab id, same location (tier_generation.rs:376-379) | not needed |
| Sealed slab offloaded to the object tier | tiered_io.rs:1924-1957 | reads from the object, same location | not needed |
| Tier generation republished (retention, table drop, rewrap, certified rewrite) | tiered_io.rs:1949-1967, version_identity.rs:545-552 | a surviving row: redirected by the slab's layout (tier_generation.rs:126-141); `RowIndexMoved` if its row index changed (:454); a pruned row: `Superseded` (:134) | survivor: gives the new location. Pruned: empty |
| Local copy of an offloaded slab installed or dropped | rehydration_install.rs:743, tiered_io.rs:2685 | reads; else `OutsideGeneration` | gives the same location, which then reads |
| Maintenance rewrite into a new slab | compaction.rs:1956-1969 | follows the redirect (manager.rs:3448), or reads the old slab, which is kept for stale readers (:1947) | gives the new location |
| LSM compaction install | lsm_driver.rs:2199-2206, no redirect (:2180) | reads the old slab while it is still there | gives the new location |
| **Collection of a compacted source slab** | marked lsm_driver.rs:4718 or forced on apply :1170; removed :4626 | `NotFound` "delete-pending for LSM GC" (:5052-5057), then `Superseded`, or `NotFound` if no evidence was kept (:5570-5578) | gives the new location: collection requires that no index row names the slab (:4597-4606, :4709) |
| Maintenance of a fully dead slab | compaction.rs:1557-1647 | as the row above | empty: every record was reclaimed |
| Retirement of an offloaded slab | tiered_io.rs:2327-2349 | fenced while it runs, then `Superseded` | empty: the slab's rows are removed |
| Fences (retirement mark, pending pointer, restart required) | tier_authority.rs:596-622, compaction.rs:1931 | `WouldBlock`, `Fenced`, or "requires restart reconciliation" | refuses too (version_identity.rs:116, :172) |
| Conflict mark | version_identity.rs:348 | `ConflictingVersion` | the new location carries the mark |

What follows from it:
- The one way that makes a version that is still stored unreadable at its listed location is compaction followed by
  collection of the source slab. Collection runs on a 1 s tick on the leader (storage/lsm.rs:807). A second listing is the
  remedy, because the index is moved before the slab may be collected.
- "Empty" rows are versions that were reclaimed with authority. For a winner that is today's absent version: the repair
  path, or the refusal. Whether a winner of a running statement can be reclaimed at all is open question 1; the outcome is
  a refusal, not a wrong row.
- A listing can already be stale when it returns: publishers change the backing first and the index after it
  (tiered_io.rs:1949 before :1965; compaction.rs:1956 before :1969). So the remedy belongs to the read, not to the listing.
- A read of a slab that is gone records a table integrity failure only for tables that still reference that slab
  (manager.rs:2001-2010). A stale holder reads a slab that no row names any more, so it records nothing. This is from
  reading; validation 3 tests it, because a mistake here would refuse later queries on the table.

## Rationale
- The mechanism exists and has its own evidence (ADR 0128, 0166): each copy is still resolved, pinned and verified against
  its own target, and a held frame serves a later copy only for the same backing generation and the same frame.
- Reads are bounded by the frames and memory by one frame, for every table.
- One more listing, once, is the engine's existing rule for a stale location (ADR 0705 section 6), applied where the read
  does not name its version.
- It changes nothing a caller can see except time, so it can land before the order question of the execution's ADR is settled.

## What this ADR gives alone
An estimate from RUN1's lone read, not a measurement: of 6.0 to 6.4 s for one scan of 50,000 rows, 3.8 s pass before the
first batch, which is the proof. With about 200 frame reads in place of about 50,000 the proof should take a small part of
a second, and the scan about 2.4 s, all of it the execution's. The execution's part stays until the execution's ADR.
Whether that is enough for the stop-reads test's 30 s window under load is measured (validation 9), not assumed.

## Consequences (the negatives)
- The time between listing a copy and reading it grows from one row's read to the proof's time. Decision 2 exists for
  that, and it is new code on the read path of every table query.
- The proof holds one more list: one entry per copy, which is the copy's location and its winner's position, 72 bytes
  (a location is 64 bytes; a proved row is 104, both measured with the existing size test). Draft 3 said "at most 32
  bytes"; that was wrong, because the read needs the whole location.
- The peak does not grow with it for a table with one copy per version. The list is held in pieces, in read order, and each
  piece is freed when it has been read, while the proved rows grow. So at any time a row costs its list entry or its proved
  row, not both: at most max(72 x copies, 104) bytes where it costs 104 today. With two copies of every version that is
  144 in place of 104, beside the winners map (at least about 120 bytes per row, from reading the struct). One bit per
  winner marks a second listing, and a version with several copies keeps its verdict between its first and its last copy.
- This ADR does not make the proof's memory independent of the table: the winners map and the proved rows stay as they
  are, about 220 MiB for a million rows. That is the larger question for 1 GiB nodes, and it is not answered here.
- A frame's rows are checked without an await between yields. Decision 4 bounds that by the yield unit.
- With a row limit, a query still proves the whole answer set before it executes. That is today's behaviour.
- The scan is still slow in its second half until the execution's ADR.

## Algebra
- **Reads.** proof reads = F + frames read again after a second listing or a repair. Independent of rows per frame.
- **Frame identity.** A held frame serves a copy only if the copy's own resolution names the same backing generation and the
  same `(slab, offset, length)` (`HeldFrame::serves`, lsm_driver.rs:5502-5507). `(slab, offset)` alone is narrower than that
  identity, because a tiered slab keeps its id across layouts. So nothing in this ADR keys a decoded frame by
  `(slab, offset)`: no map, no cache. The sort key `(slab, offset, row index)` is an order only. A wrong order reads more
  often and proves the same.
- **Row identity.** The work list names a winner by its position in the winners collection, fixed before the first read and
  not changed until the last. A copy is checked against that winner's committed digest, never against a neighbour's.
- **Location identity.** The location handed to the execution belongs to the listing whose copies passed the digest check.
- **Bound of the second listing.** At most one per version per statement, so at most one more read per copy.
- **Memory.** held frame bytes <= one frame. Per row at any time: max(72 x its copies still to read, 104 once proved),
  because a piece of the work list is freed when it has been read. Nothing is proportional to rows per frame or to frames.

## Validation (RED first on the main it is based on)
RED, exists: `the_proof_reads_each_frame_once` (node/parent_decisions_cluster_tests/frame_reads.rs, commit 74abc949). Counts,
never time. The same file holds `the_execution_reads_each_frame_once`; it stays red after this ADR, so it is not landed
with it. It lands with the execution's ADR.

With the implementation, each with a mutation that must make it fail:
1. The proof's count at the bound for the RED's table. Mutation: remove the sort of the work list.
2. A listed location changes between the listing and the read, held open by a pause point after the listing:
   a. compaction install and collection of the source slab: the query answers the same rows; the reads are the bound plus
      the frames read again; the table has no integrity failure afterwards. Mutation: remove the second listing (the
      query must then refuse). Mutation: hand the first location to the execution (the execution must then fail).
   b. maintenance rewrite into a new slab, and c. offload of the slab: the query answers the same rows with no second
      listing.
   d. the second listing is empty: the outcome is today's (repair or refusal), once, with no loop.
   e. a fence: the Transient refusal, with no second listing.
3. A repaired child: its frame is read once, after the repair, and no frame is read twice. A version that is repaired at
   this stage had no listed copy, so nothing of it was read before. A child that cannot be repaired refuses as today.
4. A cancelled and a timed-out query release the held frame and its pin (`held_stores_alive_for_test`).
5. Remote objects: the ADR 0733 request counts (query_tails.rs) are unchanged.
6. One frame of many rows: the proof yields inside it. Mutation: remove the inner yield.
7. Size: a test fixes the work entry's size at 72 bytes, so growth is a decision; and a test shows that a piece of the
   work list is freed before the next is read. Mutation: keep the pieces.
8. Order unchanged: the existing order test passes as it is
   (`proved_rows_are_ordered_and_a_repeated_or_unplanned_row_refuses`, data_server/proved_rows/tests.rs:571).
9. The stop-reads e2e test on bigfoot, information only: the lone read and the first complete read under load, beside
   RUN1's numbers.
10. A remote object that is gone: the requests for it do not grow with the rows it held. Mutation: remove the rule of
    decision 2 for a slab that answered `NotFound`.
11. The turns while winners are listed are counted, in the first listings and in a later pass. Mutation: no turn while
    listing.
Gates as usual: fmt, Clippy parity, both architecture binaries in full, the whole library suite once before mutations.

## Open questions
Each of the three ends in a refusal, never in a wrong row, and may stay open (Claude, chatd 67151).
1. Whether a winner of a running statement can be reclaimed with authority (certified cleanup, certified compaction or
   tier rewrite) before its proof reads it. The census did not trace the selection rules. The question is how often.
2. Whether retirement outside Raft apply (deferred retry, recovery delivery, snapshot retirement) is fenced for the whole
   time between removing the backing and removing the rows. If not, a read in that time gets `Superseded` and a second
   listing may still name the old location.
3. Whether a maintenance redirect can change a row's index (then `RowIndexMoved` also occurs there; decision 2 covers it).
