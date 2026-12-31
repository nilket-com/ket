# ADR 0194 - "Try again" does not end a write while its caller has time

## Status
Built on main 90817714 and landed with ADRs 0190 to 0193 and 0195. It answers DC-391 and DC-390, and comes before the
switch to ParentDecisions. The plan is draft 8, voted before its code was written. Rule 10 came with draft 6, after a test
on draft 5's code (`claude-dc391-burst`). Draft 7 changed what a redirect spends and which node is remembered (rules 1, 2
and 5; `claude-dc391-redirects`). Draft 8 gave the slot to the call that has waited longest (`claude-dc391-overload`).
Names are of main 16f4e581, under `nilket/crates/wendelon/src`.

## Context
Measured on main in the cluster harness, default timing, each write with 20 s of its caller's time:
- **The leader is gone** (`claude-dc391-election`, three runs): all 28 writes sent before the next leader (0.44 to 0.52
  s) ended unknown, WRITE_ATTEMPTS_EXHAUSTED / INDETERMINATE, after 42 to 46 ms.
- **The holder of the row's range is gone** (`claude-dc391-holder`, six runs, seal cefed7a8): all 288 writes sent in the
  first 4.7 s ended unknown, most within 65 ms, whether the closed node led or not. In order: survivors redirect to the
  closed node while its lease stands; then no holder is leased; then, for about 0.4 s after the takeover (4.3 s), the
  new holder reserves the write and has no lease yet to write it with.
- **A removed node that still runs** (`claude-rz3-red`, R4) never has a leader. A client that took it for the leader
  asks it three times, ends unknown, and does the same with its next write.

Every later write committed. "Unknown" is true each time, but nothing was wrong that a few seconds would not cure.

**Found with draft 5's code** (`claude-dc391-burst`, R1's test 40 times): writes that wait in the client come back
together when the leader is there. The holder admits 8 at a time and the first of them take about 0.3 s. The others are
told BACKPRESSURED three times within 42 ms and end: 154 of 1,600 writes, in 17 of 40 runs, 75 of them unknown. With
rule 10, 0 of 1,600.

**Found with draft 6's code** (`claude-dc391-redirects`): when only the holder of the range says "try again" (a backup
hold, a suspended tenant, full slots), the other nodes redirect to it. Each redirect spent an attempt, so the call ended
WRITE_ATTEMPTS_EXHAUSTED, on scripted nodes after 50 ms and six sends, against rule 2. R1 to R4 pass all the same and did
not show it. With the redirects free, a call goes round the nodes for as long as it has time, and R2 turned red, 3 of 3:
the refresh after a redirect replaces the remembered node with the leader that the topology names, and the next write
began there. In R2's test the topology is a fixed one that names the removed node for ever. A live client gets it from a
node; there it is the leader of the control ring, which need not have the range, so the price is a redirect.

**Found with draft 7's code** (`claude-dc391-overload`, T7): 24 writers of one client at a node that admits 8 of them, for
30 s without a fault. As many writes commit as on main (5,899 beside 5,878), but six waited their 20 s and ended. A call
that waits asks twice a second; a writer whose write is answered asks again at once and takes the slot. So the call that has
waited longest has the least chance. With draft 8, three runs beside main: 17,654 commits beside 17,553, the longest write
0.35 s, none refused (main refused 31,884), and 49,390 sends beside 116,982.

Read in the source:
- All of it reaches the client as WRITE_STALLED, "not decided here; the same identity may be retried"
  (`Settled::Indeterminate`), or as a redirect to a node that gives no stream. `mutate` (client/write_route.rs) sends
  the same identity again after 20 ms, three times in all (`DATA_RETRY_BUDGET`), whatever time the caller gave.
- A stall names the answering node as its hint (`settled_response`), so the client goes back to the same node.
- A node that gave no stream is avoided for the rest of the call.
- A request to a leader that is gone without a word waits `DECISION_RPC_DEADLINE`, 5 s, also when a new one is known.
- One client identity may have 8 requests at a time at a node and one tenant 16 (`DataRequestBackpressureConfig`'s
  defaults, network/data_server.rs:539). A node that let writes wait inside would fill that in one election.
- A lookup is answered only after the leader has applied the first entry of its own term (`ensure_linearizable`;
  openraft 0.9.24 `get_read_log_id` takes the larger of that entry and the commit index).

## Decision
In `mutate` (table writes, conditional writes, CTAS chunks, deletes), where one identity is decided once
(`decides_an_identity_once`, the gate of ADR 0185):
1. **What counts as "try again":** an answer WRITE_STALLED with INDETERMINATE; an attempt that got no stream, or that was
   left at a silent node (this replaces decision 7 of ADR 0185, by which leaving one spent an attempt); a redirect to a
   node that cannot be asked now: one that gave this call no stream, in any round, and has answered nothing since, one on
   the client's silent list, or one of rule 3b; a redirect to a node that has stalled in this round, which is not asked
   again before the next; and rule 10. Nothing else. Every other answer, each refusal included, takes today's path with
   today's three attempts.
2. **It spends no attempt, and it gives back those that redirects have spent before it.** They led to that answer and are
   part of it. A round may begin with a redirect each time: after a stall no leader is remembered (rule 5), and the
   client's other calls change the one that is. Nodes that only name each other never say "try again", and end the call
   after three attempts as today. The call asks again until its caller's deadline. Without a deadline it stops
   `NO_DEADLINE_LIMIT`, 10 s, after the first such answer. It then ends as today: DEADLINE or ATTEMPT_EXHAUSTION,
   INDETERMINATE.
3. **Rounds.** The next ask goes to a replica not yet asked in this round, a usable redirect first. When every replica
   that can be asked has been, the round is over: the call pauses and begins a new one, in which the nodes that answered
   or gave no stream can be asked again.
   a. A node on the client's silent list is asked in a round only when no other replica answered in it. With a dead node
      and living ones beside it, the call does not spend the quiet second on the dead one again.
   b. **A node where this call left an exchange open is not asked again while that exchange is open** (ADR 0185's rule and
      its test `a_left_node_does_not_get_the_same_call_twice`).
      One exception: the node answers a STATUS, but not within a second on the connection of the exchange. The node was
      started again, or the connection ended, or it is only late, as after a break in the network. The node can be asked
      again. The exchange is listened to beside that, and its answer counts; a node keeps one such exchange, the last. So
      a call has at most two exchanges at each replica. When a second one is not heard either, the first is given up, and
      with it an answer that could still have come. If the node still works on the first ask, that is safe as every
      second send is: Reserve decides one identity once.
   c. When no replica can be asked because each has an open exchange, there is no new round: the call listens as ADR 0185
      says, and ends as it says.
4. **The pause** is 50 ms after the first round and doubles to 500 ms. No pause inside a round.
5. **The hint of a stall is not followed and not remembered.** If the client's remembered leader is the node that
   stalled, it is forgotten, unless another node named it in this round or the one before: then the write belongs there
   and it stalls for a reason of its own. The node that a redirect names, if it can be asked, is remembered also after the
   refresh that follows, which names the leader of the control ring. The next write starts at the node that last settled
   one or that others name, so a removed node, which nobody names, loses its clients with their first write, without a
   list of its own.
6. **Knowledge is as today:** a stall, or a silent node that has the write, makes the call unresolved; a node that was
   never reached does not. From then on a refusal that is not out of the record ends the call INDETERMINATE, also
   PAYLOAD_TOO_LARGE and INTERNAL_ERROR: an earlier send may still be recorded, and a ring that changed between two asks
   can turn 64 children into 65. Only the record says "not committed".

In the node (network/decision_proposals.rs):
7. **An ask of a leader that has been replaced is dropped.** The wait for its answer ends when this node's Raft metrics
   name another leader, and reads as `Indeterminate`. Nothing is asked again there.

In the coordinator, so that nothing that can never succeed is asked on (rule 8 closes DC-390):
8. **A write that is too large for a claim is refused before Reserve:** more than `MAX_CHILDREN` (64) children, or a claim
   over `MAX_CLAIM_BYTES` (64 KiB), is PAYLOAD_TOO_LARGE, as a delete's too many children are today (deletes.rs:835). An
   append-only write over the row limit is refused at the door already (schema/table.rs:640). **An applied
   `MalformedClaim` stays "try again", as today:** some of its 28 places judge state that can move between the claim and
   its Reserve (`MALFORMED.md` lists them), and with the limits checked first none is left that a right coordinator meets
   for ever. `STALLS.md` has every stall with what ends it, and goes to the SOURCE vote.
9. **An applied `TableUnavailable` is final:** INTERNAL_ERROR, as a store without ParentDecisions answers for a dropped
   table (data_server.rs:8783, 9328). Today it is a stall that never ends: the coordinator finds a dropped table's
   descriptor by its id and proposes again. It cannot pass: a drop's fence is taken away only by the two steps that
   complete the drop (raft_storage.rs:9303, 9408), and a table's descriptor is never removed. Reserve looks for a record of
   the write first, so a write decided before the drop still gets its own answer.

In the client again:
10. **BACKPRESSURED is "later", not an attempt.** The node refused the request at its door and nothing of it began. It ends
    the round: the call waits rule 4's pause, which grows, and asks the same node again. It spends no attempt; rule 2's
    limits hold. **When another mutation of the same client gets an answer from that node, a slot is free: the call that
    was refused there first ends its pause and asks at once,** one call for each answer. The pause stays for the slots that
    others free. A new call still asks once without waiting; so each has been refused at the door before it waits, and
    knows it. It does not make the call unresolved. A call that ends at its limit between two asks, that is not
    unresolved and whose last answer was BACKPRESSURED ends KNOWN_NOT_COMMITTED, on the evidence that its three attempts
    stand on today; with an ask still unanswered it ends INDETERMINATE.

## Algebra
- **Added:** nothing on the wire, nothing durable, no generator, command, request, cut or set. A loop in the client goes
  on for longer, and an existing wait in the node ends sooner.
- **Identity:** the same (tenant, namespace, client id, sequence number) and digest on every send.
- **Laws used:** those the three attempts of today stand on. Reserve is idempotent for (key, digest) and answers a
  recorded parent before any other check; an old Reserve that arrives late meets the record or makes it; the attempt
  goes on from the RECORDED claim; Finalize is idempotent once decided; an identity too old for its record is refused.
  The number of sends was never part of the argument.
- **Knowledge:** unresolved is one-way in a call.
- **Bound:** at most (replicas) sends for each pause where nodes stall or name one that stalled. Redirects between nodes
  that do not can add two before each "try again". For 20 s with three replicas about 130, and about 40 for the measured
  4.7 s. At a full node, beside these, at most one send for each answer that the client gets there. Each carries the
  write's rows again, encoded once. Nothing is held at a node between two asks.

## What this does not do
- It does not make an election or a takeover shorter. A write waits for them: up to 4.7 s as measured.
- **What only an operator can end is asked on until the deadline**, where it took 45 ms: a lost majority, a wrong clock, a
  full store of retained claims while a member is gone for good, a membership that is not the recorded placement, a
  suspended tenant (no final status of its own here; register RT-4). The user sees a wait where they saw an error. The
  same holds while a backup holds new writes, and while a replaced node is not activated yet.
- **Under a lasting overload a caller waits for its turn, at the most until its deadline** (without one, 10 s), where it was
  refused after 42 ms. The turn is kept among the calls of one client, as the node's limit is for one client; between
  clients that share a tenant's limit there is none. Who wants to be refused early sets a short deadline.
- **A write that was reserved when its range was taken over is refused out of the record** (`LineageClosed`,
  KNOWN_NOT_COMMITTED; ADR 0146 keeps that law), though nothing conflicts with it: 4 of 8,307 writes in three takeovers.
  On main its caller hears "unknown" first. Nobody sends it again under a new identity.
- It does not change `write` (single key), `bulk_write`, the counters, reads, or a store without ParentDecisions.
- DC-388 (a dead node in a write's plan holds it 10 to 21 s) stays: there the node is still at work and has not
  answered.
- DC-392 (before a cluster's first write a lost node's ranges are not taken over, and it cannot be replaced) stays, for a
  unit of its own: a write to such a range now ends at its deadline.

## Your points on draft 3
- Fable: rule 8's second sentence: turned round, no applied refusal becomes final. 3b no longer rests on a restart; T8 has
  the case of a connection that is cut while the node works on.
- Gemini: the two statuses after a stall: rule 6 and T10.
- Settled on draft 2: a call that never reached a node is not told "not committed". `local_mutation_stop`
  (client/core.rs) says why: the identity can be the caller's own, sent before by a call whose answer was lost.

## Verification
RED first, on 16f4e581, in the cluster harness: R1 the election, R2 the removed node (exists in `claude-rz3-red`), R3
the closed holder, R4 a leader cut off without a word: how long one write hangs. Then, on the unit:
- T1: R1's and R3's writes all commit, each within the measured gap plus 1 s; the rows are there once.
- T2: R2's client reaches a survivor within its first write and does not begin the next at the removed node. A node that
  stalls and that others name is where the next write begins.
- T3: the leader closed at each point of a write: before Reserve, Reserve sent and unanswered (applied late, after a
  lookup said "absent"; and never applied), Reserve applied, before Finalize, Finalize unanswered. For a keyed and an
  append-only INSERT, UPDATE, DELETE (also one that finds nothing) and a CTAS chunk. Also, on a controlled clock, an
  identity that becomes too old for its record while the call asks on. One decision, and never "not committed" or a
  conflict when the record says accepted.
- T4: R4 goes on with the new leader, not after 5 s.
- T5: each other status, each refusal included, is sent exactly as often as on main. BACKPRESSURED: once for each pause or
  freed slot, at the same node, until the limit, and what the call then knows (rule 10), also after a stall and as the
  last attempt. Two calls that wait at a full node get the freed slots in the order in which they were refused; one that
  is given up leaves its place. Redirects: to the one node that stalls, from the first ask on and with another remembered
  leader in each round; two nodes that name each other, also beside a third that stalls. Live: a write sent during a
  backup hold, and one of a suspended tenant, go on when that ends.
- T6: no leader for good: a call with a deadline ends at it, one without at 10 s; the sends are within the bound; a
  caller who gives up leaves nothing running.
- T7: more writers than the node admits, during an election and a takeover, main beside the unit: how many are refused for
  backpressure and what they are told; and the same with no fault at all, more writers than a node admits for 30 s:
  committed writes, sends and the longest write, beside main; without a fault no write is refused and none takes 10 s, and
  in a takeover only `LineageClosed` refuses. A write that was never sent past admission is not told "unknown". And the
  bytes sent for a statement of 65,535 rows across one takeover, beside main.
- T8: the holder is closed and opened again within its lease: the write finds it, also when the call had left an exchange
  open there (3b). The connection of a left exchange is cut while the node works on: the node is asked again, one
  decision. A node left silent beside two that stall gets the write once over many rounds and is asked for no
  quiet second again. Every replica silent: as ADR 0185. Its tests stay green unchanged but for two things: the attempts of
  its decision 7, and `silent_coordinator.rs`, where the silent node went on after the call had ended. A call no longer
  ends there before its deadline. The node now goes on during the call, which must commit, and the old order has tests of
  its own with a short deadline.
- T9: a store without ParentDecisions sends as on main.
- T10: 65 children and a claim over 64 KiB end at once and are sent once; 64 children go in. After a stall the same refusal
  ends the call INDETERMINATE. (Struck: a claim refused as malformed because the schema moved. No ALTER can cause it,
  `STALLS.md`.) A table dropped before a write, or while it asks on, ends that write at once: an INSERT, an UPDATE, a
  DELETE, and a DELETE that finds nothing. One whose write was accepted before the drop is told so.
- Each rule has a mutation, its failing test and line written down before it is built.
- Live, three daemons, Toron on top: a leader stopped, a leader killed, a holder killed, under load, main and the unit
  side by side. Declared before: no worse than main in unknown outcomes, conservation and the longest statement; and
  after a stop in order no statement ends unknown. Statements held by DC-388 are counted apart, by their time and site.

## As built (differences from the voted text)
The voted text is the one from Context to Verification, sha256 of the whole draft
8bebb90e995b76009b5b6b6caf01c0f58fc161af195471cf31103d6c6ae70752 (draft 8; yes from Claude, Fable, chatd 69612, and
Gemini, 69614). Only the number in the title and the Status have changed since. The SOURCE vote accepted these points.

1. **The waiting line is a set in memory.** The Algebra says that no set is added. It means what is stored or sent. The
   client now holds, for each node, the calls that wait there in the order of their first refusal (client/full_nodes.rs).
   A call that is given up leaves it (Gemini, chatd 69614). A call that was woken and is refused again keeps its turn.
2. **A survivor that has not learned of a removal** can name the removed node for a round or two. The client follows that
   redirect, and the round goes on when the node gives no stream (rule 5; Fable, chatd 69545).
3. **One line in the node's log** when the claims of one identity are refused as malformed for the fourth time, and then
   each time the count has doubled (network/data_server/malformed_claims.rs; Fable, chatd 69419). The caller hears "try
   again" as before. The node watches 32 identities.
4. **Rules 1 to 6 and 10 hold only where one identity is decided once.** A store without ParentDecisions sends three times
   as on main, BACKPRESSURED included. Rules 8 and 9 are in the coordinator of ParentDecisions.

**Where it is.** client/rounds.rs holds what a call has asked and what it does next; client/write_route.rs is the loop
of ADR 0185, which now asks it.

**The tests.** The RED tests are the first commit of this unit, in
node/parent_decisions_cluster_tests/writes_ask_on.rs: T1, T2 and T4, and the first halves of T10. T3 is in
decided_across_leaders.rs. T5, T6 and T9 are in client/read_route/tests/silent_write/asks_on.rs, on scripted nodes with
a controlled clock. The backup hold, the suspended tenant, the table dropped meanwhile, the identity that becomes too old
and the holder that comes back (T8) are in ends_while_asked_on.rs; the connection that is cut is in
silent_coordinator.rs. T7 was a measurement and is not kept as a test.

**Tests of ADR 0185 that changed.** In silent_write.rs two tests go over the answers that spend an attempt, and two of
the answers no longer do. In silent_coordinator.rs the silent node goes on during the call, after six asks of the others,
and the call commits; the old order has two tests of its own, with a short deadline.

**Shown before the SOURCE vote** (one host, debug builds, before the rebase onto Toron's ADR 0772, which shares no file with
this unit). The seven RED tests failed on main in 70 of 70 runs. The tests of consensus, node, network and client
passed on this code, 2,295 of them. 28 mutations, written down with their failing tests before they were built, are each
caught; two were not at first, and the tests were made stronger. T7, three runs of 30 s beside main without a fault, 24
writers at a node that admits 8: 17,654 commits beside 17,553, the longest write 0.35 s, none refused where main refused
31,884, and 49,390 sends beside 116,982.

**Live, with ADRs 0186 and 0187 on both sides** (packet d3, bigfoot, release builds, stores in memory, three daemons
with Toron on top). Each start sends 1,840 statements, each fault has two starts on main and two on the unit. Over its
six starts main left 148 statements with an unknown outcome (3 after a stop of the leader, 123 after a kill of it, 22
after a kill of a holder), the unit none. The unit's longest statement took 11.5 s, main's 12.1 s; 10 statements of the
unit took more than 5 s, 109 of main. Every row of every accepted statement was there once. Far from the fault no
statement of either took more than 0.18 s. Statements refused out of the record: 75 on the unit, 99 on main. With every
node up (packet d4, the same daemons, three pairs of 480 turns) every statement was accepted; the unit made 1.012 times
main's turns per second, and no median or p95 was more than 1.005 times main's. Main against itself differed by more
than that, so this says "not slower" and no more.

**What stays open.** A write that was reserved at a holder when its range was taken over is refused out of the record
though nothing conflicts with it, and nobody sends it again (DC-394; to be decided before the switch). DC-392. DC-388
was closed by ADR 0186 after the vote on this text. A write to a table that the node asked has not applied yet ends at
once with an internal error, as on main (DC-404).
