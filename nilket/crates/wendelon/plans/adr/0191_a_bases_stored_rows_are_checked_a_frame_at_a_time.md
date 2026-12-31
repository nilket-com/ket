# ADR 0191 - A base's stored rows are checked a frame at a time

## Status
Built for DC-369 as unit B of the RZ-3 start and landed (hashes and date: see the landing's table). The plan
below is the text that was voted (draft 2), unchanged from "Context" on; names and lines in it are of main 16f4e581,
under `nilket/crates/wendelon/src`. "As built" follows it and says where the code differs, what was measured and
what is owed. **The declared line of 10 s is shown only for a table without a primary key.** For a keyed table there
is no number: every keyed lane ended while its base was being written, on main as well. It lands before RZ-3's code.

## Context
A certified base's entry names one version of one row. Four places prove that the version is stored here with the
certified content, and each does it one entry at a time (this unit changes the first three):
1. the validation of the active base after an unclean stop (network/data_server/certification.rs:907, the loop over
   `entry_is_stored`);
2. a recovered replacement's proof of what it inherits, inside the build of a candidate (certification.rs:2421);
3. a replacement's validation of the base it fetched (node/replacement_recovery.rs:1164, pages of 1,024 entries);
4. the source's row page for a replacement (network/data_server/base_fetch.rs:328, at most 1,024 rows a page).

Each goes through `stored_rows_at_version`, and `rows_at_locations` (storage/manager/version_identity.rs:845) reads and
decodes the WHOLE frame of a copy to take one row from it. Places 1 to 3 also read the state machine once for each
entry, for the table's recorded generations.

Measured (`fable-dc369-run1`, seal 888c3a54, bigfoot, release build, stores on tmpfs; the layout Toron gives its
tables, MultiRow): after an unclean stop the stored check of 1,000,000 rows took 404.8 s and 403.2 s with about 4,070
rows in a frame (206 GiB decoded) and 56.5 s and 56.1 s with 251 rows in a frame. One frame was read and decoded for
each row. From the two frame sizes: about 1.7 µs for each KB of frame, and about 30 µs a row that does not depend on the
frame (the locations, the state read, the read, the digest). I did not measure which of those is how much.

The store already has the reader this needs. `stored_copies_reusing_frames` (version_identity.rs:876) takes the
locations of many versions, visits their copies in location order, and reads and decodes each frame once
(`FrameReuse`, at most one frame held). Its own text says each copy is read exactly as `stored_rows_at_version` reads
it. Certification's content evidence and the query path (ADRs 0128, 0166, 0174, 0180) use it. These four places do not.

What that reader does not have (Claude, read at version_identity.rs:926): when it cannot read a copy it ends at that
copy, in LOCATION order, and returns nothing, neither the entry nor the error's words. And it asks no stop between two
frames: `each` can only return a value.

## Decision
1. **One function proves many entries.** `entries_are_stored(slab, state_machine, entries, stop)` beside
   `entry_is_stored`. It answers "all proved", or the refusal of one entry. **A refusal is never the reader's own
   answer:** see rule 3.
2. **How.** For a chunk of at most `STORED_CHECK_CHUNK` (65,536) entries:
   - the locations of each entry, by the same call as today (`version_locations`), with today's two checks on them (none
     stored; a tombstone stored as a row). A tombstone entry is done here, as today. For a row entry these are the
     copies that are read: all of them, none left out. Today's function lists a second time inside
     `stored_rows_at_version`; it is the same list (`same_hlc_locations`, every location of the key at that time
     stamp, with no filter for tombstones), so a row entry that has a tombstone location among its copies has it read
     as today, and whatever main answers for it comes by rule 3.
   - the recorded generations of each table that occurs in the chunk, read once for the chunk, not once for an entry.
   - `stored_copies_reusing_frames` over the chunk's row entries. For each copy it keeps a mark for every recorded
     generation of the entry's table: whether the copy's digest at that generation is the entry's `row_digest`
     (`admits` and `stored_row_digest`, as `resolve` asks them).
   - the judgement of `resolve_copies` on those marks: the newest generation at which the FIRST copy carries the digest,
     and every other copy carrying it at that same generation.
   No row and no frame is kept beyond the one frame the reader holds.
3. **Whatever is not "all proved" is asked again, one entry at a time.** When the reader fails for a chunk, or the
   marks refuse an entry of it, or a listing fails, the function goes through THAT chunk in the order given with today's
   `entry_is_stored`, each entry listed anew and read by itself, and that answer counts: the first entry it refuses, with
   its words, or none, and then the chunk is proved. So the entry reported, the words, and what happens to a failure
   that passes (a location that went stale between the listing and the read, while tiering or cleanup worked beside)
   are today's. The plan does not depend on locations staying good for the seconds a chunk takes. The cost is today's
   cost for that one chunk, 65,536 whole-frame reads at most; a base that is damaged pays it once, at the chunk where
   it ends.
4. **The places.**
   - Place 1 gives its entries to it in chunks, in the order it has them.
   - Place 2 collects the inherited entries of a build that proves them (`reprove_inherited`) and proves them in chunks
     before the loop that proves the children; the loop then skips them as it does when it does not prove them. A
     difference, accepted in the vote on draft 1: a build that ends at a damaged inherited entry no longer repairs its
     missing children first (`repair_child` runs in that loop). Both are a build without a candidate, and nothing is
     signed.
   - Place 3 proves what its pages hold when 65,536 entries have come together, and at the end.
   - **Place 4, the row page, is not changed and leaves this unit.** Its loop ends at the row that passes the page's
     bytes, so a source holds about one page; reading a page's candidates first would give that bound up and would let
     a damaged row behind the page's end refuse a page that main serves. Its gain would be about a quarter of the
     reads. It gets its own unit, with frames kept across pages under a bound, if L2 says it matters.
5. **The stop.** The reader gets a stop: it asks before every frame it reads and for every copy, and ends there. Its
   other user (cleanup's content evidence) passes none and behaves as before. A pass that can be stopped (place 1 under
   `Pass::ValidateStored`, place 2 under the build's stop) is thereby asked at least once for every entry, as today,
   also while rule 3 goes through a chunk. A stop ends the call with today's answer. The bounds of ADR 0183 (a stop
   within its time at 3,000,000 rows) hold with this function in place.
6. **`entry_is_stored` stays** as it is: for one entry, for rule 3, and for the row page's neighbours that use it.
   `stored_rows_at_version` stays for its callers.
7. **What is counted.** The function returns what the reader did (`FrameReuseStats`: frames read, copies served by a
   held frame, rows decoded), how many chunks went through rule 3, and the time of its parts apart: listing, reading
   and decoding, digests. The node logs them once for a validation after an unclean stop; nothing on the wire and no
   new metric. So a missed line names its cause without a second run.

## Algebra
- **Generators, commands, requests, cuts, durable state, wire:** none added, none changed. A read is done in another
  order and less often.
- **The law used:** the proof of an entry is a function of the entry, the locations indexed for its version, the bytes
  of those copies and the table's recorded generations. No proof reads what another proof made, so the proofs commute,
  and a "yes" for a set read in location order is a "yes" for each entry alone. The reader's own claim (a copy read
  through a held frame is the copy read alone: same resolution, pin and verification, only the frame's bytes shared)
  is ADR 0128's and has its tests.
- **Only "yes" is taken from the new order.** The store is not still while a chunk is read (tiering, cleanup), and the
  reader's "no" has no entry and no words. So every "no" is asked again by today's function in today's order (rule 3),
  and the answer of a pass that fails is today's by construction, not by argument. A "yes" needs no such care: each
  copy was read and verified as today, at some moment in the chunk.
- **The generations read once for a chunk, not for each entry:** recorded generations of a table only grow. An entry
  judged against a list read earlier in the same chunk can be refused where a later read would have known a newer
  generation. Places 1 to 3 run on a base that is certified, whose rows were written at generations recorded before
  its cut, so the list read at the start of a chunk holds them. If it did not, the entry is refused by the marks and
  rule 3 asks again with a fresh read.
- **Bound:** one frame held, as the reader says. For a chunk: its locations (the size of a `RecordLocation` for
  each copy; I did not read it, the evidence measures it), its marks (a byte a copy for each generation), and its tables' generations.
- **Collision check:** no new key, tag or domain.

## What this does not do
- **It does not make a clean start faster.** Measured: 18 to 19 s at 1,000,000 rows until the base is validated,
  8 to 10 s of it the open and 8.8 s the hashing of the entries. That is not the stored check. RZ-3's decision 4 waits
  for it; it is named here so that nobody takes this unit for its cure.
- **The row page (place 4) stays as slow as it is:** by arithmetic from the run, 0.41 s a page with 4,070 rows in a
  frame, 404 s for a base of 1,000,000 rows, at the source of a replacement. L2 measures it. A replacement of a node
  with a large base is slow until that unit exists; it is not wrong.
- A chunk's entries lie in every frame of a large base, so each chunk reads each frame once: 16 chunks at 1,000,000
  rows. A larger chunk reads less and holds more; 65,536 is a choice, and the evidence has the scratch it costs.
- It does not change what is proved, what a failed proof does, or the order of the passes.
- The row that costs about 30 µs without its frame is not all read time. If the digest is most of it, 1,000,000 rows
  stay above 10 s whatever is read. See L1.

## Verification
RED first, on 16f4e581, test code only:
- R1: on a base of some thousand rows in frames of many rows, an unclean start reads one frame for each entry (the count
  of `rows_at_locations`' decodes equals the entries). R2: the same for a replacement's validation. They pass on main and state what it does; the unit turns each into "at most the frames the entries lie in,
  once for a chunk".
Then, on the unit:
- T1: for bases built by the harness (a keyed table with one row in a frame, the table without a primary key with
  many, updates over the base, tombstones, two tables in one base, a table with two recorded generations and rows of
  each), `entries_are_stored` and `entry_is_stored` over every entry agree, entry by entry.
- T2: each refusal, with the same words and the same entry as today: no stored copy; a tombstone stored as a row; a
  row stored where a tombstone is certified; an unknown table; a copy that does not decode; a record index outside its
  frame; a copy with other content; two copies of which the second differs; a row entry with a tombstone location
  among its copies; two failing entries in one chunk, in both
  orders of their locations, where the first in the given order is reported. For each, that the chunk went through
  rule 3 and no other chunk did.
- T2b: a location made stale between the listing and the read of a chunk (a hook in the reader, test only): the entry
  is proved by rule 3 and the pass goes on, as main does when it lists and reads at once. And one that stays bad: the
  entry and words of main.
- T3: the three places, each with a damaged copy at the first, a middle and the last entry of a chunk and across a
  chunk boundary: the node is not validated, the build has no candidate, the replacement refuses the base, as on main.
  For place 2 also: a damaged inherited entry and a missing child in one build (the difference named in rule 4).
- T4: the stop: ADR 0183's tests for `ValidateStored` and the build stay green unchanged, and its test at 3,000,000
  rows runs with this function. A stop while the reader is inside a frame's rows, between two frames, and while rule 3
  goes through a chunk. Cleanup's content evidence: its tests green unchanged.
- T5: the row page's tests green unchanged, and no line of base_fetch.rs changed.
- T6: the counts: frames read is at most (frames the chunk's entries lie in) for each chunk; nothing is read for a
  tombstone.
- Each rule has a mutation, its failing test and line written down before it is built. Among them: the reader's order
  not by location; the generations read for each entry again; the first copy's rule applied to the copy read first
  and not to the first listed; the reader's "no" taken as the answer without rule 3; rule 3 over the whole base and not
  the one chunk; the stop asked for each chunk only.
- **L1, measured, declared before the run, on bigfoot alone, release build, main beside the unit:** the lanes of
  `fable-dc369-run1` again, and the keyed lanes with the resend that my test lacked (a write refused by a takeover is
  sent again as a new write). Declared: frames read is the frames of the base times the chunks, within 1 %; the stored
  check at 1,000,000 rows is below 10 s in every lane. **If the second is missed, the readout says by how much and what
  the rest is (the digest, the locations), and the vote on the result decides whether more belongs in this unit.** I
  would rather declare the line and miss it in the open than leave it out.
- L2, the same build: one fetch of a base of 1,000,000 rows by a replacement, the source's frames read and the time.
  No limit, and the unit does not change it: it is the number that says whether the row page needs its own unit soon.
- Not in this unit's evidence: a real kill, a disk. The packet says so again.

## Settled in the vote on draft 1
- Place 2's order is free (Claude): both are a build without a candidate. The difference is named in rule 4.
- 65,536 entries a chunk for all places (Claude): sixteen passes over the frames of a base of 1,000,000 rows are little
  against the run, and one size is worth that.
- The row page: (b) of Claude's two ways, it leaves the unit. Gemini's two points on it (the page's one table, the
  rows behind its end) go to that unit.
- Gemini asked for a reader that keeps each copy's own error, so that the first failing entry can be found without a
  second pass. Rule 3 is taken in its place: it gives the entry and the words too, and it also covers the location
  that went stale while the chunk was read, which a kept error would report as a failure.
- Gemini's third point (a row entry's tombstone locations left out before the read): the source does not leave them
  out today, as rule 2 now says, so the unit does not either.

## As built (differences from the voted text)

1. **The yield in the listing.** `chunk_is_stored` gives up its turn once for each entry it lists
   (`tokio::task::consume_budget`). The plan does not name it; the vote on the first source packet asked for it. It
   has no test and no mutation: taking it out changes no answer and no count.
2. **The judgement from marks.** `SchemaGenerations::copy_mark` says what one copy says by itself (the first copy
   listed: the generation it resolves at; any other: a bit for each recorded generation at which it carries the
   digest), and `marks_resolve` is `resolve_copies` on those. A table with more than 64 recorded generations gives
   no mark, and its chunk goes one entry at a time.
3. **"The first copy" is the first listed, in both proofs.** The plan's mutation "the first copy's rule applied to
   the copy read first" is built and caught, but the mutant gives no wrong answer: it sends the chunk one by one. In
   465 lists of one to three copies no proved list stops being proved when its copies are turned round. No stored
   state is known in which the order changes the answer. The rule is kept as `resolve_copies` has it.
4. **Place 2 gathers the inherited entries inside the off-worker helper,** under the pass's stop, and proves them in
   one call before the children's loop. The architecture tests asked for that form; none of them was changed.
5. **A stop is asked before every copy,** and at least once for every entry, where it was asked once for every
   entry.
6. **The chunk's size in tests.** 65,536 is met only in the measured lanes. The tests set 500 or 512 entries for
   one store, by a setting that exists in test builds only.

## Figures (each read from its file on 2026-12-30)

Folders under `dc22-ordered-evidence`. bigfoot, release build, stores on tmpfs.

* **Tests** (`fable-dc369-b-source-d2/SOURCE.md`): on main's code the two RED tests fail, 2 of 2. For a base of
  2,000 entries in statements of 250, main reads 2,000 whole frames after an unclean stop and at a replacement; the
  unit reads 32 and 64, and no whole frame for one row. The unit's 15 tests passed 10 of 10; 15 mutations, each
  caught by the test named for it before it was built.
* **One of the unit's tests failed once in the whole library on micro** (`claude-combined-micro/result/lib.log`:
  5,357 passed, 2 failed): `a_replacement_reads_each_frame_of_its_base_once`, on an unwrap of None at
  parent_decisions_cluster_tests.rs:267. By Claude's reading of the log the harness's `leader()` named a node it
  had already closed; the harness was repaired (a test-only commit of this landing) and the unit was not changed.
  The test passes in the later whole-library run on bigfoot (5,383 passed, 0 failed). One pass does not show that a
  rare event is gone.
* **L1, the stored check after an unclean stop, table without a key** (`fable-dc369-l1-readout/READOUT.md`):

  | rows, rows in a statement | frames | frames read | stored check | main |
  |---|---|---|---|---|
  | 250,000, 1,000 | 1,000 | 4,000 | 1.71 s | 13.56 s |
  | 1,000,000, 1,000 | 4,000 | 63,956 and 63,947 | 9.23 and 9.34 s | 56.51 and 56.12 s |
  | 250,000, 65,535 | 71 and 69 | 282 and 276 | 1.52 and 1.53 s | 97.77 s |
  | 1,000,000, 65,535 | 274, 277 and 281 | 4,357, 4,382 and 4,436 | 7.49, 7.50 and 7.46 s | 404.77 and 403.15 s |

  No chunk went one by one and no whole frame was read for one row, in any lane.
  - **Below 10 s: met in all five lanes at 1,000,000 rows.**
  - **Frames within 1 % of (frames of the base times the chunks): missed in two of eight lanes,** by 0.13 and 0.33
    points, on the low side. The declared number is an upper bound and was declared as the value: a frame is read
    for a chunk only if one of its rows is in that chunk.
  - What is left of the 7.5 to 9.3 s: the digests 3.3 to 3.4 s, reading 2.9 to 4.7 s, listing 1.1 to 1.2 s.
  - The whole validation at 1,000,000 rows: 17.8 to 19.3 s after a clean stop, 24.8 to 27.2 s after an unclean one.
  - Main's numbers are those of the first run (`fable-dc369-run1`), the same host and day; main was not run again
    beside the unit.
* **The keyed lanes** (the same readout, and `fable-dc369-k2/READOUT.md`): at L1 two on the unit and one on
  main ran to their end (a third on the unit was stopped by hand and shows nothing), and one more ran on
  2026-12-30. None reached the stored check: each ended with status 20 while the base was being written, the last
  with one statement answered WRITE_STALLED until the test's limit. In that one the ring went on applying
  decisions to the end. That is a defect or a limit of main under 16 writers, with its own entry in the register; it is not
  this unit's, and it is why this unit has no keyed number.
* **In the whole library, with all the landing's units** (the same two logs; the run on micro is the one with
  two failures above, the run on bigfoot has none): the two tests that wait for a base to validate after an
  unclean start, `a_stop_during_the_stored_copy_proofs_ends_them_at_the_next_row` and
  `a_stop_during_the_verification_before_an_activation_ends_it_after_an_unclean_start`, pass in both. On main they
  failed in the whole library on micro; that they would pass with this unit was written down before the run.

## Owed

* **The keyed number,** after the write stall has its cause.
* **L2,** one fetch of a base of 1,000,000 rows by a replacement: not run. It says whether the row page needs its
  own unit soon.
* **Of the plan's tests:** damage at chosen positions at places 2 and 3 (shown at place 1 and at the function); a
  missing child beside a damaged inherited entry at place 2; an unknown table and a record index outside its frame
  in T2; a chunk boundary at the real size outside the measured lanes.
* **Of the plan's mutations, four are not built:** the reader's order not by location; the generations read for
  each entry again; rule 3 over the whole base; the stop asked for each chunk only. The first two change cost and no
  answer.
* A real kill and a disk, as the plan says.
