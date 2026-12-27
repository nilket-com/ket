# ADR 0181 - A table query whose proved rows moved proves them again and answers

## Status
Accepted, 4 of 4 (Claude wrote it, chatd 68135; Gemini, chatd 68139; Fable, chatd 68147; Codex, chatd 68228). The voted
text is draft 3 and has sha256 cae26118f95ce5871f38f517b6d558fbf7411f78c2c17759ebfb39cb53107a05. Changed since the vote:
these sentences; the last section, "As built", which the implementation adds and which names what differs from the text; and
the number. It was voted and built as ADR 0183 and lands before the two units then numbered 0181 (DC-378) and 0182 (DC-380),
so it takes the next free number, and they take theirs when they land. The record of its build says 0183.
Reviews of the drafts: Gemini, chatd 68112 (pins do not cover it), 68120 (draft 1, sha256 4bce2a36),
68130 (draft 2, sha256 4409a90e); Fable, 68128 (draft 1). Changed since draft 2: what a second proof may answer, how the
three are counted, its page, the held frame, validations 3 to 5. Changed since draft 1: the digest is carried and not looked up (decision 2), the aggregate read is
out of scope (decision 3), up to three second proofs and not one (decision 1), open question 1 is answered.
Closes DC-362 (also registered as DC-382). Line numbers are at main 11fe0b7d, under nilket/crates/wendelon/src.

## Context
A table query proves its rows and then reads them again to execute. The proof hands each row on at the location its listing
gave (network/data_server/reader/proof_reads.rs:533). When cleanup rewrites that row and GC disposes of the old slab
before the execution reads it, the redirect is gone too (storage/manager/gc_disposal.rs:649), the read answers
`Superseded` or `NotFound`, and the statement fails with QUERY_EXECUTION_FAILED (19). The rows are stored here, proved,
and nothing is wrong with them.

Evidence:
- RED on main, 3 of 3, with a control that differs only in the disposal, 3 of 3 correct
  (claude-dc362-red, seal 6d080ed8, commit a800cfa0).
- Loaded starts: main 0 of 53. The builds of DC-378's unit fail the cleanup test in 12 of 64, some of them this way. Why it
  moves the timing is being measured by Fable.

The proof has an answer to the same event: it lists the version once more and proves it where it is now
(proof_reads.rs, `listed_location_left`, `list_and_read`). The execution has none. ADR 0180 left it out and named it.

## Decision
1. **A proved row whose location left is proved again and then read.** When the execution's frame read
   (data_server.rs:13063) answers an error for which `listed_location_left` is true:
   - it takes the rows of this range that are not answered yet and lie in the same slab, the row at hand among them, at most
     8,192 at a time (`PIECE_COPIES`);
   - it lists and reads their copies through `ProofReads`, which checks every copy against the committed digest
     (decision 2) and reads each frame once;
   - for each it requires a live row, at the generation and the locality the first proof found. A tombstone, or no copy,
     refuses: a row that was proved is never dropped in silence;
   - it puts the rows back at their new locations, in frame order, and goes on. A row put back is not counted a second time
     against the statement's location budget.
   A frame held from the old slab answers none of them: each is read at its new location.
   A version is listed again at most three times by the execution, whoever asks: `ProofReads`' own second listing counts
   (proof_reads.rs:285). If it leaves once more, or cannot be proved, the statement
   ends with the Transient refusal (BACKPRESSURED), never status 19 for this reason. Before the first batch that refusal is
   retried as today. After it, it is the statement's visible failure: the client's retry covers only the first frame of
   an answer (client/core.rs:1540; `next_batch` returns the error), and Toron does not run a final task again once a batch was
   passed on (Toron ADR 0633), so no row is repeated. That is why the limit is three.
2. **A proved row carries its committed digest.** The proof has it in hand; it is 32 bytes a row. Looking it up later was
   draft 1. While a new base is being installed, the digest of a live version can be in the active base, the parked base, an
   intent at or below the installed cut, the staged aged entries or the debt records (storage/index/certified_base/
   paged_reclaim.rs), so the look-up would be a five-way read tied to the phases of that work.
3. **There is one place that proves again.** The projected read (data_server.rs:12989) does not: on a location that left it
   answers "not served here", and the row goes to the whole-frame read, as today for an unsupported layout. The statistics
   check (:12869) has no such error: a slab without a pointer is scanned. The aggregate read (:12905) is reached only from a
   base scan (`ScanSource::Base`, :12738), which has no proof; it stays as it is.
4. **The existing test holds what it assumes.** `a_winner_rewritten_by_cleanup_after_the_listing_reads_as_it_was_listed`
   asserts that nothing is listed again. That is true only while the old slab is not disposed of. The test holds the
   disposal, and its assertions stay. The other case has its own test (validation 3).

## Rationale
Rejected: the statement pins every slab it proved until its execution ends.
- A pin does not stop every removal: the two tier retirements (tiered_io.rs:2352, :2517) ask for none, and
  `force_delete_pending` (lsm_driver.rs:1175) sets the mark whatever the count, after which a new read of that slab refuses.
- The execution sends batches without a bound on the wait (data_server.rs:13040): a client that reads slowly would hold
  cleanup back for as long as it likes.
The price of decision 2: at most 2^20 rows a statement (`CHECKPOINT_MAX_VERSIONS`), so at most 32 MiB more, for as long as the
statement runs. The proof's own list of winners holds the same digests today, until the proof ends.
Not chosen now: one pass for proof and execution. ADR 0180 weighed it: rows would leave before the whole answer is proved.

## Consequences
- Every proved row grows by 32 bytes. By Gemini's count: about 112 to 144; the statement's peak, which is in the proof, grows by
  about 15%, and the execution stays below that peak.
- The statement keeps its schema generations until the execution ends; today they are dropped after the proof.
- A new base may supersede a version while the statement runs. The second listing is by the full version identity, so it
  finds the version or nothing; the first proof already refused two parents at one full HLC, and the second relies on it.
- The test that holds a proved row's size (proved_rows/tests.rs:147) changes with this ADR.
- A statement that meets a moved slab reads the moved frames once more. Without one, it reads what it reads today.
- The second proof runs in the middle of a scan, under the statement's clocks, as its frame reads do.

## Algebra
- **Answer identity.** The answer is a set of `(key, hlc, bytes)` fixed at the cut K. Proving again changes where a row is
  read, never which version is answered: the second listing is by `(tenant, key, hlc)` and the content by its digest.
- **Content.** Bytes are served only from a copy equal to the committed digest at the generation first proved. The digest
  is the one the first proof checked; no second source for it exists.
- **Progress.** Each version is listed again at most three times by the execution. No loop.
- **Reads.** Frames read by one second proof <= distinct frames that hold the moved rows. Never one frame for each row.
- **Memory.** 32 bytes for each proved row, always; and at most 8,192 moved rows at a time while they are proved again.
- **Order.** Rows of a range stay in frame order after they are put back. No row is answered twice: only rows not
  answered yet are taken.
- **Generator, cells, cut (Boron).** No new entry: the listing and the frame reads are the proof's. The cut is the
  statement's K, unchanged.

## Validation (RED first)
1. RED, exists: `a_winner_disposed_of_between_the_proof_and_the_execution_is_answered`.
2. Control, exists: the same with the disposal held; nothing is proved again.
3. Exists: disposal before the proof's read; listed again exactly once, and the whole answer equal.
4. Many rows of several frames moved, the first moved row in the middle of a frame: all answered, each once. The second proof
   reads each new frame once, and the execution reads it once.
5. A slab retired by the tier authority between proof and execution. RED to be written first. If main
   does not fail it, the reason is written here and the test stays as a control.
6. The version leaves a fourth time: BACKPRESSURED, no partial answer taken for a whole one, no loop.
7. The move happens while a new base is being installed: answered (the case a look-up would have missed).
8. A copy at the new place with other bytes: refused, not served.
9. A projected read of a moved row: answered through the whole frame.
10. A second proof that finds a tombstone: refused, no row dropped.
11. A statement with a location budget equal to its rows: answered after a move.
Mutations, each caught: no second proof; the digest check left out; the generation check left out; one proof for each row
instead of each slab; the limit of three removed; a projected read that fails instead.

## Open questions
1. How often this happens in ordinary use: a counter of second proofs, if the implementation finds a cheap place for it.

## As built (differences from the voted text, Fable, 2026-12-27)
Where: `network/data_server/reader/proved_again.rs` (the second proof, the refusal's way out, the projected read's rule),
`proved_rows.rs` (the row, taking and putting back rows), `scan_accounting.rs` (`HeldScanFrame::frame`, the one place).
1. **Order (decision 1).** The rows of one second proof are answered next, before the rest of the range: the other rows of
   the frame the row at hand is in now, then the later frames in frame order, then the earlier ones. They are not merged
   into the frame order of the whole range. Each new frame is still read once by the execution. The row at hand is read in
   place at its new location, so it is neither given nor counted a second time.
   This replaces two sentences of the voted text: decision 1's "it puts the rows back at their new locations, in frame
   order", and the Algebra's "Rows of a range stay in frame order after they are put back". It is safe because the order
   of a range is storage's and not part of the answer (`proved_rows.rs`, `ProvedRows::new`: it differs between two
   holders and before and after a compaction), and because the rows of one new frame stay together, which is all the
   execution's one held frame needs.
2. **Page (decision 1).** One second proof takes the row at hand and the unanswered rows of its slab that follow it in the
   range, 8,192 at most. The other rows of that slab stay in the range and are taken when one of them is at hand. A row
   proved again whose new slab leaves too is taken with the rows proved with it, never with rows of the rest of the range,
   so the execution holds at most one second proof's rows beside the range.
   By slab, over what: a range is in frame order, so in it the rows of a slab are one run and the run is all of them. The
   rows put back are not one run by slab (item 1: the frames before the row at hand's come last, behind other slabs'),
   so all of them are looked at and every one in the slab that left is taken: a slab that leaves again costs one proof,
   not one for each run. What it does not do: take rows of that slab from the rest of the range together with rows put
   back. Those are a piece of their own, proved when one of them is at hand, as the pieces of a page are.
3. **Clocks.** Each read of a second proof runs under the execution's stall and deadline clocks, as the execution's own
   frame read does. The first proof's reads are as they were.
   A cancellation ends a second proof at its next await, as QUERY_CANCELLED: the execution looks for one between rows
   only, and a second proof is up to 8,192 rows' reads, each of which is progress to the clocks. The token is the one
   that ends the reads at a node's stop. The proof's future is dropped, and with it its frames and its pin.
4. **The refusal's way out.** The Transient refusal ends the execution as an `Interrupted` error, which the stream already
   answers BACKPRESSURED (table_query.rs, "a read authority lost mid-statement"). No new status path.
5. **Decision 3 is narrower.** Only the projected read of a proved scan (data_server.rs:13000) answers "not served here"
   on a place that left. The shared function and its two other callers are as they were, and so is a base scan.
6. **Validation 5.** In ParentDecisions mode an ordinary tier retirement is refused, and a certified one retires a slab only
   when every version in it is reclaimed. A proved row is in a retired slab only if a later generation made it obsolete
   after the statement's read authority check. The statement's cut is then below that generation's: the test expects
   BACKPRESSURED and no row, and a new statement's answer. Main answered status 19 (RED, 3 of 3). A certified tier step that
   replaces a slab's object is not a failure on main (the listed place still reads): it stays as a control.
7. **Validations by fault.** A place that really leaves four times cannot be set up, so 6 uses a test fault: the
   execution's frame read answers "left" n times. 8 makes the second proof expect another digest than the stored copy has;
   no stored byte is changed. 9 has a statement test where each projected read of a tiered row answers "left", and a unit
   test of the rule. 7 holds the reclaim of the replaced base on its first page.
8. **Validation 10** is a unit test (`a_second_proof_must_find_the_row_the_first_found`): a second proof lists a version by
   its identity, and a stored version does not become a tombstone, so no statement reaches it.
9. **Validation 11** is a count test of the range (`rows_whose_place_left_are_taken_by_slab_and_each_given_once`): a table
   query's budget enforces no location total (`caller_totals` is false, data_server.rs:10971).
10. **Row size.** 104 bytes a proved row before, 136 after (printed by `a_proved_row_is_its_key_locality_location_and_digest`):
   the digest. The count of listings took padding.
11. **Open question 1.** No production counter: the count exists for tests only (`second_proofs_for_test`).
