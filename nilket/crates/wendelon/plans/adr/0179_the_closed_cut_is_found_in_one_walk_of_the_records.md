# ADR 0179 - The closed cut is found in one walk of the records

## Status
Accepted, 3 of 3 (Fable wrote it; Claude, chatd 67645; Gemini, chatd 67638). The voted text has sha256
a0ec6a518befc33689e427f4d185fd0712b5b49b8ba6de82ea22a23fe138a297. One change since the vote: these sentences.
Registered as DC-374. Found and proven by Claude with the daemon harness built for ADR 0178 (chatd 67601,
record `claude-dc374-closed-cut`, SHA256SUMS sha256 fc0abfe3...); taken into this landing by all three (67601, 67605).
The walk is Claude's design (`one-walk.patch` in that record). This text and its implementation are voted together, on
their commits.
Line numbers are at 78e22def, under nilket/crates/wendelon/src.

## Context
A generation covers the decision records up to a cut `T`. The leader proposes the next one from
`next_target_with_reason` (consensus/decisions/generations.rs:723), which first needs the highest cut at or below the
applied index that is closed: a cut that no record blocks.

What blocks a cut (`blocking_point`, :455):
- a parent that is still open blocks every cut at or above its reservation;
- a settled parent blocks the cuts from its reservation up to the one before its decision;
- at retention window 0, a record whose retry key is still live blocks every cut at or above it (`live_key_blocks`,
  :236). A key lives for about 66 minutes.

The search (:734-745) starts at the applied index, asks for the highest record that blocks the cut, steps to the cut
below that record, and asks again. Every question reads every record at or below the cut. At window 0, which is the
default, every recent record has a live key, so each of the `n` recent records blocks in turn: about `n*n/2` key
lookups for one answer. The leader asks every 500 ms, inside a read of the applied state.

Measured by Claude (three release daemons, one client, one-row INSERTs, 300 s, one run an arm):

| | latency at the start | at the end | writes in 300 s |
|---|---|---|---|
| main fc8b3d56 | 13 ms | 1,080 ms | 3,936 |
| 92534f24 (ADR 0178's relay form) | 18 ms | 1,077 ms | 3,409 |
| 92534f24 with one walk | 18 ms | 29 ms | 12,787 |

One read of the state was held 25 ms at about 900 records, 223 ms at 2,300, 486 ms at the end, and the leader kept a
core busy from then on. Nothing was lost and no answer was wrong. Every default store reaches this within minutes of
small writes. While the read is held, every apply waits for it: this is a long read under the state's guard, not ADR
0178's wait after a release.

## Decision
1. **The highest closed cut is found in one walk from the oldest record** (`highest_closed_cut`).
   - The first noop with a live key bounds the answer: no cut at or above its decision is closed.
   - The parents are then read in order of reservation. The cut below a reservation is closed if it lies at or above
     every earlier parent's decision. A parent with no decision, or whose key is live, ends the walk: no cut at or
     above its reservation is closed. Any other parent's decision is remembered.
   - If no parent ends the walk, the bound itself is the answer when it lies at or above every decision.
2. **`next_target_with_reason` asks it once** and then compares the cut with the generation's floor as before. Nothing
   else of the function changes: what a target may cover, what starts a generation and the reasons are as they were.
3. **The search it replaces stays in the tests as the oracle.** `blocking_point` is compiled for tests only, where
   three test files already read it.

### Not decided here
- **The four periodic passes that copy the whole state to read a few fields** (DC-375). With one walk they are the next
  limit: about 0.5 ms for each 1,000 records, 38 copies a second on the leader (the same record, its last two arms).
  Their own ADR, before production qualification.
- **The other walks of the records in the same function** (`retired_key_erasure`, `releases_at_least`, `age_due`'s).
  Each is one pass that stops at its first hit; none was measured as a cost.

## Rationale
- **Why the answers are the same.** Whether a record blocks a cut depends on the record and the cut alone. A record
  that blocks for good (an open parent, a live key) blocks every cut at or above it, so the highest closed cut lies
  below the first such record. Below it only settled parents are left, and a settled parent blocks exactly the cuts
  from its reservation to the one before its decision. A cut between two reservations is therefore closed exactly when
  it lies at or above the latest decision of the parents before it, and the highest cut in such a gap is the one just
  below the next reservation. The walk keeps the highest gap for which that holds. The search it replaces finds the
  same cut by stepping down; it is kept and compared.
- **Why a walk from the oldest and not a step down that remembers.** The oldest records are the settled ones, so the
  walk ends at the first record that blocks for good, which at window 0 is the oldest record with a live key. Its cost
  is the count of records before that one, not of all.
- **Why no index of blockers.** A second structure would have to be kept true by every command that opens, settles or
  retires a record, and it would enter the encoded state or be rebuilt on decode. The walk needs neither.

## Consequences (the negatives)
- **The walk is still linear** in the records before the first one that blocks for good. With a positive window no key
  blocks, and with every parent settled the walk reads every retained record once, each 500 ms, under the state's read
  guard. That is what the replaced search cost in its best case; DC-375 is where the state's periodic readers are
  taken up.
- **Two descriptions of one rule.** `covered` (:243) and the walk each say what closes a cut. The tests compare the
  walk with the old search, not with `covered`.
- **A test-only counter in the walk:** the records a search reads are counted on a thread-local, in two statements
  compiled for tests only. The product has neither the counter nor the calls.

## Algebra
- **Boron:** no generator is added and none changes. The function reads the decision records and writes nothing; the
  target it returns is proposed and applied as before.
- **Identity and order:** the cut named is the same cut, so targets, their order and what a generation covers are the
  same.
- **Determinism:** the walk reads two ordered maps in key order and no clock.

## Validation (RED first)
The RED is this implementation with `next_target_with_reason` asking the old search, which is kept in the tests.
1. **RED:** `the_search_for_a_closed_cut_reads_no_record_twice` (consensus/decisions_tests.rs). 256 accepted parents at
   window 0, every key live. The search for the next target's cut reads no more records than there are. The old search
   reads each of them again for every one that blocks. A count, not a time; the test prints it.
2. **The same answer, from the reducer's own states:** the settlement model test
   (consensus/decisions/settlement_model_tests.rs) applies real signed commands on both fixtures, window 0 and a
   positive window. After every step of its named corpus and of its seed sweep, and at every cut up to the applied
   index, the walk's answer equals the old search's and the walk has read no more records than there are.
3. **The cuts by hand:** `the_closed_cut_of_a_history_made_by_hand` (consensus/decisions_tests.rs). Two settled
   parents with closed cuts before, between and after them, a third reserved inside the second and aborted before
   the second is decided, and a noop whose key has retired; then, each on its own copy, a parent with no decision,
   reserved right after the last decision, a noop whose key is live, and a parent with no decision reserved inside
   the second before that one is decided. The cut for every bound is written out, and both the walk and the old
   search must give it.
4. **The existing tests of targets, cuts and generations** are unchanged and pass.
5. **Mutations:** the next target asks the old search (the RED); a live noop not bounding, any noop bounding, a noop
   bounding at itself; a live key not ending the walk; the gap taken without its condition, or only above the latest
   decision; the decision not remembered; the latest decision replaced by the last; the bound returned without its
   condition, or only above the latest decision; the cut below a parent that ends the walk taken without its
   condition. Each is caught by a named test or is named as a gap.
6. **Gate:** format, both architecture binaries, the whole library once, Clippy with the base's rows, and the tests
   above 5 starts beside a CPU load.

## Open questions
- **Whether the model test's histories, at most four parents each, reach every shape the walk tells apart.** The
  mutations say which shapes are held.
