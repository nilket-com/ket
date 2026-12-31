# ADR 0196 - A write that names a table its node does not know catches up and looks again

## Status
Built on main e3689083. The plan was voted before its code was written (E/claude-dc404-plan, dac7ac57). It closes DC-404
and comes before the switch to ParentDecisions.

## Context
CREATE TABLE is answered once the leader has applied it. The node that coordinates the next INSERT may not have
applied it yet. On main that node finds no descriptor and refuses with INTERNAL_ERROR at once; the user reads "storage
client error". Nothing is written. The same happens to a DELETE, and after a change of the schema to a write that
names the new generation (SQL has no ALTER; the storage connection can do it). It was seen once on main in a healthy
cluster: node 2 applied the table 1.84 ms after the INSERT was sent. CREATE and an INSERT right after it is what every
user does first.

## Decision
When the first look finds no descriptor, the coordinator of an INSERT or a DELETE catches up once and looks again. To
catch up is to take the cluster's cut and to wait, at most 5 s, until this node has applied it. A CTAS chunk did this
already at the same place (ADR 0120 D6); one function now serves all three.

1. **Found at the second look:** the write goes on as ever.
2. **Not found:** the table did not exist at a cut taken after the write came in. The refusal is the one of main,
   INTERNAL_ERROR, with nothing recorded.
3. **No cut, or not applied in time:** WRITE_STALLED, which is "try again" and not a refusal. This node cannot say
   whether the table exists. It has reserved nothing.
4. **The wait ends with the caller's time.** An INSERT's whole attempt is bounded by it already; a DELETE's catch-up now
   is too. The answer is then WRITE_DEADLINE_EXCEEDED.
5. **A write whose table is known takes no new step.**

The cut is the leader's read index, confirmed by a majority (`ensure_linearizable`). A leader that has been replaced
cannot give one, so "not found" is never told from an old state.

## What needs no change (read in the code)
- **The holder and the replicas of a child write** wait until they have applied the parent's reservation, which is
  later in the log than the CREATE.
- **Table reads and the first step of an UPDATE** take a cut and wait for it before they look.
- **A node behind on a DROP** finds the table and goes on; Reserve refuses it, as before.
- **A write that names an old generation** finds it while it is retained, as before.
- **A second Toron** that does not know the table asks the leader, which applied the CREATE before it was answered.
  During a change of leader it can be told "not found" wrongly: DC-405, open, not touched here.
- **A CDC subscription** looks once and rejects: DC-406, open, not touched here.

## Price
- A write to a table that does not exist costs one cut and a wait before it is refused. An ordinary new write takes one
  cut already (ADR 0156 D6), so a client with an old name costs no more cuts than one that writes. Waiting calls do not
  share a cut.
- **A new "unknown", known and accepted.** A write to a table that does not exist, sent while a node gets no cut, is
  told "try again" there and refused by the next node. The client cannot know that the first recorded nothing, so the
  call ends INDETERMINATE (ADR 0194, rule 6). On main it is refused at once. The answer is true but says too little; the
  case needs a missing table and a missing leader together. To say more would need a new meaning on the wire.

## Verification
`node/parent_decisions_cluster_tests/table_just_made.rs`: eight tests that hold a node's apply, so none needs luck.
- Without the cure 3 fail: an INSERT into a new table, a DELETE from one, an INSERT at a new generation. The control:
  a table that nobody made, is refused at each node with nothing recorded (claude-dc404-runs).
- With the cure all eight pass. Three faults together make exactly the four expected tests fail: catching up
  always, refusing without a cut, a DELETE without its caller's bound (claude-dc404-2-runs).
- The whole Wendelon library, before the rebase on e3689083: 5,449 passed, 0 failed, 32 ignored (claude-dc404-3-runs).
- **Live it was not shown.** Three daemons with three Torons, CREATE TABLE and at once six INSERTs through two of the
  Torons, the number of rounds set before the run: 0 of 3,600 INSERTs failed without the cure, and 0 of 3,600 with it
  (claude-dc404-live-runs). So the fault is rare on a healthy cluster at rest, and the cure rests on the tests above,
  which hold the apply. The run shows no harm; it did not measure cost.

## Open Questions
- A slow or loaded cluster was not run live.
- DC-405 and DC-406, as said above.
