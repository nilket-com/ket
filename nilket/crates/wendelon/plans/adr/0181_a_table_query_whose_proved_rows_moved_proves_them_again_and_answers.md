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
