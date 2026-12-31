# ADR 0197 - A Control leader answers from its state only when a majority has confirmed it

## Status
Built on ADR 0196. The plan was voted before its code was written (E/claude-dc405-plan2, 14873c3b), and its amendment 1
after the first runs (E/claude-dc405-amendment, 92e02f8f). It closes DC-405 and comes before the switch to
ParentDecisions.

## Context
Nine kinds of request to the Control leader are let in by `is_leader()`, which is this node's own belief, and are
answered from this node's applied state. That state may be behind. Then the answer is wrong, and the caller takes it as
final:

- **A new leader** that has not applied all that was committed before it: a table that was made and answered is "not
  there".
- **A replaced leader that does not know it.** It may be cut off. Or it was restarted: a node that led comes up as the
  leader of its old term and gives that up some milliseconds later, in 10 of 10 restarts looked at
  (fable-dc407-run, 4cf9828f).

| request | wrong answer | how known |
|---|---|---|
| table get, table list | not found; missing in the list | a test that is red without the cure |
| logical type get, list | the same | the same |
| tenant get | the same | the same |
| revocation list | a revoked key is missing | the same |
| DROP TABLE | "missing", before anything is proposed | the same |
| tenant KEK rotation | refused, before anything is proposed | the same |
| tenant create, KEK retirement | refused from the old state | read; the same handler as the row above |
| schema update under ParentDecisions | refused as unservable from the old state | read |
| CTAS Resolve | not found for an operation that was begun | read; only before the switch, for under ParentDecisions it is refused first |

## Decision
1. **One function, `confirmed_leader()`, is asked where these nine handlers asked `is_leader()`.** It calls
   `ensure_linearizable()`: a majority confirms the leader, and this node has applied what was committed when it was
   asked. All nine read the one applied state that this waits for, and none holds a lock when it is called.
2. **A node that does not lead** says so at once and names the leader it knows, as before.
3. **While no majority confirms it, the node asks again every 50 ms.** A caller makes three attempts and would spend
   them in a few milliseconds while a new leader is elected.
4. **The bound of that is 5 s, or four times the longest election timeout if that is longer.** At the default timing
   (150 to 300 ms) it is 5 s, at the slowest that can be set (3 to 6 s) it is 24 s. After it the answer is "not the
   leader". It is never "not there".
   Why four: in 32 measured cuts at the default timing the others had a new leader after 0.66 s at most, 2.2 times the
   longest timeout. Where the multiple decides, the margin is therefore less than two, and a split vote that needs a
   second round can use it up. The answer is then an error and still not a wrong one.
5. **A client leaves a node that says it does not lead and names itself,** for the rest of that one call, and asks
   another. Such a node still answers a STATUS, so ADR 0159 does not call it silent. This holds for the five catalog
   reads. The client sets no time of its own for an attempt while the node answers a STATUS, so it does not leave before
   the bound.

Nothing changes on the wire. An older client asks the same node three times and gets an error, not a wrong answer.

## Price
- **One round to a majority for each of these requests.** Toron asks when a statement names a table or a type it does
  not know, and when the whole list is asked for; a table it knows costs nothing. An unknown name costs two such
  requests, the types and the table; statements that miss the same name at the same time share them (read in
  `toron/src/wendelon_catalog.rs`).
- **While no majority answers, these requests end in an error,** where an old state might have been right.
- **A lookup sent to a leader that is cut off takes the bound, 5 s,** and then finds the table at another node. After
  that the client knows the new leader.
- A healthy leader that cannot be confirmed within the bound, for a stalled disk say, is left for that call; its peers
  name it again, and the call ends in an error. The next call asks it again.

## Verification
`node/parent_decisions_cluster_tests/table_asked_of_a_new_leader.rs`, twelve tests. The new leader's apply is held and
the old leader is cut off by the test, so none needs luck.
- Without the cure ten fail. The other two are controls there: a table that nobody made is not found, soon; and a
  leader that loses its majority for half a second is still right about its table.
- With it all pass. Fourteen parts were switched off one at a time: twelve were each noticed by the test named for it.
  The two others are CTAS and schema update, which are read and not forced (claude-dc405-amendment).
- `the_confirmation_of_a_leader_outlasts_an_election_at_every_timing` holds the bound at three timings.

**Lookups of an existing table, one after another, through five changes of leader of each kind** (one quiet machine,
default timing, uncounted). "Not there" was never answered.

| | leader asked to go | leader cut off |
|---|---|---|
| without the cure | 3 errors | no error, but the old leader answers from its old state |
| the leader's part alone | 2 errors | 5 errors, each after 15 s |
| the whole cure | 1 and 2 errors in two runs | no error in two runs; one lookup a round takes 5.0 s |
| the whole cure without the wait of rule 3 | 2 errors | 423 errors |

The errors of the middle column come within 1 ms and are there without the cure too: the three attempts are spent before
a new leader is known.

**A DROP sent to a leader that is cut off:** without the cure no answer within 60 s, in three of three; with it "not the
leader" after 5.0 s, in three of three, and nothing is proposed. The client's own retries send it up to three times to
the same node, so its caller waits up to about 15 s (the retries are read, not run).

## Left out
- **Leases, epochs and membership** are decided from the leader's own belief too: DC-408, to be read before the switch.
- **The optimizer facts** are not confirmed. An old answer costs a worse plan until the next ask.
- **A CDC subscription** looks once and rejects: DC-406.
- **DROP, tenant administration and schema updates keep their own retries** in the client. Rule 5 is not in them.
