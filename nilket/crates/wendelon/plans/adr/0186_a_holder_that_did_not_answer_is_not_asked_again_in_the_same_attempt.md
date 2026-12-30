# ADR 0186 - A holder that did not answer is not asked again in the same attempt

## Status
Built on main a50d25c1 and landed on main on 2026-12-30 as 1cad0f22 (plan bd2e14b8, tests d3c06d7c). It closes DC-388.

## Context
`write_children` (`network/data_server/coordinator.rs`) sends the children of one parent one after the other. A child
whose holder is another node may take `CHILD_WRITE_DEADLINE`, 10 s, connection included. A holder that is gone costs
this once for every child it holds: two children 20 s, three 30 s, up to `MAX_CHILDREN`, 64.

Seen, each time after a node had gone, each write refused and truly not committed:
- 21.0 s: two children planned at the killed node (DC-388's record);
- 21.5 s and 10.0 s in DC-381's live run; 31.0 s and 10.1 s in DC-391's live rehearsal. The number of children of
  these four was not recorded. One, two and three children at the gone node fit the times.

Everything after the first 10 s is lost time. An accepted parent needs a majority for every child, and a majority must
hold the holder's own acknowledgement (`ChildClaim::majority`). A child whose send timed out has none, so from then on
this attempt cannot be accepted. `finalize` answers `PendingEvidence`, or `LineageClosed` if a takeover has closed the
lineage; it looks at closure first.

The cause is read from the code. The RED test below is what shows it.

## Decision
1. **When a remote child write ends with `ErrorKind::TimedOut`, the attempt sends no further child to that node.**
   Those children give no acknowledgement, as a failed send does today, and their rows are not encoded. A debug line
   says so for each. The kind is our own expiry, or the kernel's ETIMEDOUT, which TCP passes through; both count.
2. Children at other holders, the coordinator's own included, are sent as before, in the same order.
3. Every other error, and every answer, a refusal too, changes nothing: the next child at that node is sent. A
   connection that has just ended may be dialled again with success, and such errors come fast. QUIC reports an ended
   connection as ConnectionReset, NotConnected or ConnectionRefused, never as TimedOut.
4. The set of such nodes belongs to one call of `write_children`. The next attempt asks every node again.
5. Nothing else changes: no limit, no wire or stored format, no rule of `finalize`, no order of sends.

So the wait for gone holders in one attempt is at most 10 s for each gone node, not for each child. Table writes, CTAS
chunks, KV writes and deletes all go through this one function. The Proof requests (`continue_finalize`) are already
sent side by side under one deadline.

## Rationale
- **Not side by side.** Sending the children concurrently would also bound the wait, and might make healthy writes
  faster. But it changes every healthy write: more rows in memory, more streams (a connection admits 64), another load
  on the holders. A write of Fable's has 28 or more children. That needs its own measurement and is not needed for
  this defect.
- **Not one deadline for all children.** A large healthy write may need more than 10 s in all.
- **Not a shorter deadline.** It covers the holder's persistence and its own sends, which have no proven bound.
- **Not a look at the lineages before each child.** It would end a write early once a takeover is applied, also with
  two nodes gone, but adds a read of the state to every healthy child. It can follow if 10 s is too long.

## Consequences
- One gone holder still costs 10 s, and two gone holders 20 s.
- **An attempt is bounded, not the whole call.** If no takeover has closed the lineage when the attempt ends, the
  answer is "try again" and the client's next attempt may wait 10 s again. With DC-391 the client goes on for up to 10
  s after the first such answer, and an open exchange may finish: three attempts, about 30 s. After a takeover, which
  INSERTs in the rehearsal saw within 1.5 s, the first `finalize` ends the write.
- **A holder that lives but needs more than 10 s for a child** gets one child per attempt, where today it gets all of
  them. Such an attempt cannot commit today either, but it leaves more children stored for the next one. A write with
  n children there may then need n attempts. Not seen so far; the debug line would show it.

## Verification
- **RED (own vote), in the ParentDecisions cluster tests:** one write with three children at one remote holder and one
  at the coordinator, which is written last. The holder takes child writes and never answers them.
  - T1: the attempt says "try again" within one deadline plus the usual 5 s margin; the holder saw exactly one child
    frame and stored nothing; the coordinator's child is stored. On main it takes about 30 s and the holder sees
    three.
  - T2: the holder answers again; the same write, sent again under its id, commits once, and every node reads its rows
    once.
  - T3: the stream of the first child ends without an answer: the next child at that node IS sent. Green on main.
  - T4: the holder refuses the first child with an answer: the next child IS sent. Green on main.
  - T5: a delete, first the coordinator's child, then two at the silent holder: as T1.
- **Mutations:** never skip (T1, T5 fail); skip after any error (T3); skip after a refusal (T4); end the loop instead
  of skipping one node (T1: the coordinator's child); keep the set over attempts (T2).
- **Healthy path:** no timeout, no difference in what is sent; shown by reading the diff and by the whole test lane.
- **Live:** none of its own. DC-391's next live packet has the case, with its limits unchanged (30 s).

## As built (differences from the voted text)
The voted text is above, draft 2 (sha256 240bee40), its lines wrapped anew, its title numbered and its Status brought
up to date. The decisions are built as voted, in `network/data_server/coordinator.rs` only: `let_its_deadline_pass`
names the one kind of error that counts, and `write_children` keeps the set.

**The tests** are in `node/parent_decisions_cluster_tests/silent_holder.rs`: T1 to T5 and one for the kind of error.
Two things differ from the RED commit. "Nothing is stored at the holder" of T1 was wrong and had never run on main,
which fails before it: the holder may keep the copy of the coordinator's own child. The check is now that none of the
holder's own children is stored there. And the test for the kind of error was added with the code.

**Shown before the SOURCE vote** (bigfoot, scratch builds): on main T1 and T5 fail in 20 of 20 rounds and T3 and T4
pass. With the code all five pass in 20 of 20. The five mutations of the Verification were each caught by the test it
names.

**Not shown by a live run.** The case is in the next live run of DC-391.
