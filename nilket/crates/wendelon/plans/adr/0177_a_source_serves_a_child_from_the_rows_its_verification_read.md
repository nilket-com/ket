# ADR 0177 - A source serves a child from the rows its verification read

## Status
Accepted, 3 of 3 (Fable wrote it; Claude, chatd 67510; Gemini, chatd 67516). The voted text has sha256
e57c24520f081d57c92805a2ff7155912b7ec753aad057790b6d5d2440a5708c. One change since the vote: these sentences.
The direction was agreed 3 of 3 before the draft (Claude, chatd 67390; Gemini, chatd 67398; Fable, chatd 67395).
Registered as DC-367.
The text of the first vote request (chatd 67457) has sha256 2e96f8a2669955430bbdf4cd11445bc629b5078499c5fa039fbf18dda870ce09,
the second's (chatd 67486) b587f0ddf6a91984ab8bb61799dfd4c6d7f0c4aaf7dde9d2699be3ad6960d5e3.
Changes since the first request, all for dictionary columns and all from Claude's two reviews. The first (chatd 67474)
measured that a copied dictionary column kept its frame's whole dictionary. The second (chatd 67498) measured that
rows which each had a dictionary of their own were refused under a small key type where today's answer is not: Arrow's
joining of dictionaries may repeat a value. Changed: this paragraph; decision 2 and the consequences say how a
dictionary column is kept and answered and what of the answer is today's; validation 4 has the tests; the mutations.
Line numbers are at 21ba3720, under nilket/crates/wendelon/src unless a crate is named.

## Context
A store in a child's plan that lacks the child fetches its rows from another member of the plan (ADR 0699 S4,
network/data_server/repair.rs). It asks one source after another and gives each 5 s (`SOURCE_BOUND`, repair.rs:23, :481).
Every try starts at the beginning.

The source (`serve_child_fetch`, repair.rs:175) works under the parent's lock (:209) in two steps.
- **It verifies the child** (`verify_owned_rows`, :228; network/data_server/child_writes.rs:1506). The verification reads
  the child's rows in frame order through one charged `FrameReuse` (child_writes.rs:1620 `flush_run`, ADR 0128 and 0166),
  so it reads and decodes each stored frame once. It checks every listed copy against the manifest's digest and keeps
  nothing.
- **It reads every row again** (repair.rs:253-280). For each manifest version it calls `stored_rows_at_version`
  (storage/manager/version_identity.rs:788) -> `rows_at_locations` (:845): one resolution, one read, checksum and copy of
  the whole frame and one decode of the whole frame, of which it keeps a one-row slice. The slice shares the frame's
  buffers. All slices are held until they are joined (:287), so every row holds its own decoded copy of its frame.

For a child of R rows in F frames the serving reads and decodes F + R frames and holds R decoded frames at once. A frame
of the default layout holds up to 4,096 rows or 1 MiB (nilket-primitives/src/schema/table.rs:192-196).

Evidence.
- The cause record (Claude, /home/me/work/dc22-ordered-evidence/claude-dc367-cause, SHA256SUMS d9ae46a4; print lines in a
  test build on slim, nothing else running, one child of about 5 MiB): 79 rows of 64 KiB are served in 1.8 to 2.1 s; 400
  rows of 12,000 bytes in 5.5 s with 372 MiB more memory, and both sources are too late; 1,000 rows of 4,000 bytes are
  not served by either source. Because every try starts over, such a child cannot be repaired by asking again.
- `a_near_limit_append_only_child_is_repaired_over_the_wire` (79 rows) failed in 5 of the 7 loaded library passes read
  so far, on main and on the candidate.
- The RED of this ADR (commit c748ac78, bigfoot, a test build): a child of 256 rows of 2,000 bytes lies in one frame. Its
  source decoded 257 frames to serve it and held 136 MB for an answer of 0.5 MB. A child of 1,000 rows of 5,000 bytes
  was not repaired: the read at the lacking replica was refused.
- By arithmetic, not measured before this ADR: ADR 0166's release figure is about 0.34 ms for one read of a 1.1 MB frame
  of 4,096 rows. A child of 16,384 such rows then takes more than 5 s to serve and holds about 18 GB. A repair can take
  down the member that serves it.

The same defect was removed from compaction (ADR 0097), from the base scan's decode (ADR 0089), from the verifier and
certification (ADR 0128, 0166) and from a table query's proof (ADR 0174). The serving was written before the verifier
read in frame order and was not changed with it.

## Decision
1. **The verification hands over each row it verifies.**
   - `check_copies` (child_writes.rs:1555) is where every listed copy of one version has been read and compared. When
     they all carry the manifest's content it hands the first listed copy to its caller's taker, with the manifest
     position and the generation the copies resolved at (`VerifiedRows`).
   - The row is handed over in the call that verified it and is a slice of its frame. The taker copies what it needs
     before it returns. No slice outlives its own version, as ADR 0128 D4 and ADR 0166 require: the frame set stays the
     only holder of decoded frames, and it stays charged to the node's allowance.
   - A typed tombstone has no row and is not handed over.
   - Rows are handed over in the order the verification reads them, which is frame order within a run and not the
     manifest's order.
   - The other callers of the verification need no rows (the proof an acknowledgement attests, child_writes.rs:2066; a
     table's recovered rows, node.rs:143; a replacement's recovery, node/replacement_recovery.rs:1231). They pass a
     taker that takes nothing (`NoRows`). Their reads, their order and their refusals do not change.
2. **The serving builds its answer from the rows handed over and reads no frame.**
   - Its taker (`ServedRows`, network/data_server/served_rows.rs) projects each row to the generation it resolved at and
     copies the projected row out of the frame. Nothing it keeps shares a buffer with a stored frame.
   - A dictionary column is not kept as a column. `take` copies such a column's key and shares its values, which are
     the frame's; and Arrow's joining of dictionary columns may repeat a value, which uses up a key that a small key
     type does not have. So each different value of such a column is kept once for the child, in Arrow's row format,
     however many rows name it, and a row keeps its value's number. The answer's column gets one dictionary: the
     values its rows name, each once, in the order the manifest's rows first name them.
   - The answer is therefore refused for a dictionary column only when its rows name more different values than the
     column's key type can name. No answer of that type holds such rows, so every child that today's joining answers
     is answered. A row whose key is NULL, or names a NULL value, is NULL in the answer. No dictionary whose values
     are a dictionary reaches the serving: a table declared with one has a dictionary of the innermost values in its
     descriptor, and a stored row whose column is not of its generation's type is not projected.
   - A keyed table's descriptor and row digest accept a dictionary column; an append-only table refuses it. No other
     column type that shares values (a view, a nested or a union column) has a row digest, so none reaches the
     serving.
   - It keeps, for each manifest position, where that row's copy is. The answer is assembled in the manifest's order
     after the verification has passed. Its rows and their order are those of today's answer, and each row has the
     digest of its stored row. Without a dictionary column its encoded bytes are today's too. With one they need not
     be: the dictionary's order is the one above and not the one Arrow's joining gives. It depends on the child's
     manifest and rows only, and not on the order the frames were read in.
   - One copied row costs a few hundred bytes for each column beside its values. The copies are therefore joined 1,024
     at a time, and the answer is taken from the joined chunks.
   - The delete child (every version a typed tombstone) is answered from its manifest as today.
3. **The refusals of the answer are decided after the verification, in the manifest's order, as today.**
   - First the verification's own refusal, unchanged: it is the same call with the same reads.
   - Then, for each manifest position in order: its row resolved at another generation than the rows before it ("a
     child's rows resolve at two generations"); its row cannot be projected.
   - Then a schema or a join that fails (`Storage`), then the size bound, as today.
4. **Two refusals of the second read have no read to come from and are removed.**
   - "a version vanished": the second listing of a version was empty.
   - "a stored copy differs from the manifest" from the second read. The verification's refusal with the same text
     stays.
   - See "What the second read protected" below.
5. **A child of rows and typed tombstones is refused by name.** No writer makes one: a write child's versions are rows
   and a delete child's are tombstones (network/data_server/deletes.rs:54). Today the second read of such a child's
   tombstone answers whatever its frame decodes to. A manifest position that the verification handed no row for, among
   rows, now refuses with "a child holds rows and typed tombstones".
6. **The 5 s for a source, the lock, the sources' order, the requester's checks and the wire format do not change.**

### Not decided here
- `base_fetch.rs:326` reads a page of base rows the same way, one frame for each row. DC-363 has it, before RZ-3.
- The 5 s is not raised. With one read of each frame the serving no longer grows with the rows of a frame; whether 5 s
  is right for a slow store or network is a separate question (the slow, variable network is a supported case).

## What the second read protected
The second read listed each version again, resolved and pinned each listed copy again, and checked every copy again
against the manifest's digest.
- Both reads run under the parent's lock. No child write and no cleanup of this parent runs between them. What can
  change between them is where a copy is stored (a compaction, a tier step, a collected slab), never the content of a
  version.
- So the second read could find a copy in a new place and read the same row there, or fail to read it and refuse. It
  could not serve a row that the first read would not have verified, because it checked the same digest.
- After this ADR the answer is the rows the verification read. Each was resolved and pinned at its read and checked
  against the manifest's digest in the same call that hands it over. Nothing that happens to the store after that read
  can change the answer, and there is no second moment at which the store is asked.
- What is lost is a way to refuse: a child whose copy stopped being readable between the two reads was refused, and is
  now served from the verified read. That answer is the committed content.
- The requester trusts nothing it receives. It checks the rows against the recorded claim as before.

## Rationale
- The rows are already in memory, verified, when the verification is done with them. Reading them again buys nothing
  and costs one frame for each row.
- The hand-over is at the one place where a version's copies are known to carry the manifest's content. A serving that
  takes its rows from there cannot serve a row that was not verified, and cannot verify one row and serve another.
- Copying out at the hand-over keeps ADR 0128's bound true. Collecting slices and copying them later would keep every
  frame of the child alive outside the allowance, which is the defect in another place.
- The alternative of giving the serving its own frame-ordered second read (as ADR 0174 gave the proof) keeps two reads
  of every frame and a second moment at which the store is asked, for nothing.

## Consequences (the negatives)
- The verification has a type parameter for its taker. The three callers that take nothing compile to the code they
  had.
- While a child is served the source holds, beside the verifier's charged frame set: the child's rows once (the
  copies, with each different value of a dictionary column once), then twice while the answer is joined, then the
  answer and its encoded bytes. Today it holds the answer and
  its bytes beside one decoded frame for each row. The copies are not charged to the verifier's allowance, as the
  answer and its bytes are not today. A child's rows are bounded by the write's section.
- A copy is made of every row (one `take` of one row for each column), where today a slice is taken. For a dictionary
  column the row's value is taken, written in Arrow's row format and looked up among the child's values. This is small
  beside a frame's decode and is not measured apart.
- The serving builds a dictionary column's dictionary itself and does not leave it to Arrow's joining. Every other
  place that joins dictionary columns keeps Arrow's: DC-372 (Claude) asks whether such columns are refused in every
  table or joined exactly everywhere. Not decided here.
- If the node's allowance cannot hold a frame (ADR 0128: other verifications hold it, or the frame is larger), the
  verification itself reads that frame again for a later row, as today. This ADR does not change that; the serving adds
  no read to it.
- Two refusal texts no longer occur (decision 4) and one is new (decision 5).

## Algebra
- **Identity of a served row:** the manifest position. One row is kept for each position that is a row, and the answer
  has exactly the manifest's positions in the manifest's order.
- **The key of the hand-over** is the position, not the frame and not the key identity. Two positions with equal
  content, or in one frame, are two rows.
- **Idempotence:** a served answer depends only on the manifest and on the verified content of each version. Serving the
  same child twice gives the same bytes, whatever the frames' layout and the order of the reads.
- **Order:** the order rows are handed over in does not reach the answer. Refusals are decided in the manifest's order.
- **Reads:** for a child in F frames whose frames the allowance holds, the serving decodes F frames, for any number of
  rows.

## Validation (RED first, on 21ba3720)
1. **RED, counts:** `a_source_decodes_each_frame_of_the_child_it_serves_once` and
   `the_rows_a_source_holds_for_its_answer_keep_no_frame` (node/parent_decisions_cluster_tests/repair_serving.rs): one
   child of 256 rows of 2,000 bytes, repaired over the wire on three nodes. At the source, for this child only: the
   frames the serving decoded are the child's frames; the rows held for the answer keep at most four times the child's write
   alive. Counts, never time. They come from two test-only seams: a count of the batches one task decodes
   (storage/multirow.rs) and the record of a served fetch that a test arms for its own child (repair.rs).
2. **RED, the repair:** `a_near_limit_child_of_many_rows_is_repaired_over_the_wire`: 1,000 rows in a child near the
   section's limit are repaired and read at every node. Shown before and after. A time in a test build is not what
   accepts this ADR; the counts of 1 are.
3. **The answer's bytes:** for a stored child, and for rows handed over in a scrambled order with chunks of 1, 4, 11 and
   1,024 rows, with a NULL among the rows and with none, the answer encodes to the bytes of the answer joined from
   slices in the manifest's order (network/data_server/child_writes/serving/tests.rs).
4. **No buffer of a frame is kept:** three rows handed over from a frame of 2 MiB keep less than 48 KiB. And for a
   dictionary column, with a signed and an unsigned key type: one row from each of 16 stored frames of 200 KB keeps
   less than 64 KiB in all, and each row of the answer has the digest of its stored row, a row with a NULL key among
   them. **Each value once:** 8,000 rows in 80 stored frames, each frame with a dictionary of its own, handed over
   against a manifest in the reverse order. With 128 and with 256 different values under unsigned-byte keys, and with
   128 under signed-byte keys, the answer has the stored rows (the text and the digest of every row) and one
   dictionary entry for each value, and less than a quarter of the rows' bytes was kept. With 257, and with 129 under
   signed-byte keys, it is refused. The same rows handed over in three orders give the same encoded answer, whose
   dictionary holds the values named, in the order the manifest names them, and not the frame's unnamed value. A
   table declared with a dictionary of dictionaries has a dictionary of the innermost values, and a row whose
   column is the nested one is refused at its projection.
5. **Refusals in the manifest's order:** six cases of two generations and a row that cannot be projected, handed over
   last position first, one of them a row that is both; a child of rows and tombstones.
6. **The verification is unchanged for a caller that takes nothing:** the verifier's existing tests (order, runs,
   charge, admission) pass unchanged but for one call that names `NoRows`; a refused verification gives the same refusal
   with and without a taker.
7. **A version with several listed copies** is served once, as the second read served it.
8. **Existing controls:** the near-limit repair of 79 rows, the tampered source, the refusing source and the delete
   child's repair pass unchanged.
9. **One large row count, in the record only:** the first test of validation 1 with 16,384 rows, run under a memory
   limit on the process, before and after.
10. **Mutations:** the hand-over removed from a run; the hand-over before the check; the copy replaced by the slice;
    a dictionary value met again kept as a new one; a NULL value kept as a value; a key its type cannot name answered
    as NULL; the answer's dictionary in the order kept; the answer in the order handed over; the generation check
    dropped; the tombstone gap served.
11. **Gate:** fmt, the focused tests 5 starts under load, both architecture binaries in full, the whole library once
    before the mutations, Clippy parity.

## Open questions
- None for this ADR. The page of base rows (DC-363) and the bound of 5 s are named under "Not decided here".
