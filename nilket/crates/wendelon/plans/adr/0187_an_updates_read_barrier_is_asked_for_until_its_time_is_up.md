# ADR 0187 - An UPDATE's read barrier is asked for until its time is up

## Status
Built on main a50d25c1 and landed on main on 2026-12-30 as 38984fd7 (plan 5721fa09, tests 4aff8a91). It is the client's
half of DC-395; Toron's half, the text of the error, is open. Changes ADR 0183 D4.

## Context
Before an UPDATE reads or writes, Toron asks for a read barrier: `WendelonClient::update_fence` (`client/core.rs`).
The question has a budget of 10 s (`MUTATION_RESOLVE_BUDGET`). It asks each data node once, two at the most at a time,
each for an equal share of the time left. When every node has failed, the call fails, however much of the budget is
left. Toron reports this as "mutation outcome unknown. Resolve the original operation id.", though nothing was sent.

Seen:
- After a leader's stop in order (DC-391's live rehearsal): an UPDATE offered at 0.01 s ended so after 3,335 ms. With
  three nodes the first one's share is 3,333 ms. INSERTs were accepted again after 1.4 s.
- After a holder's kill, on main: two UPDATEs after 55 and 100 ms. Every node had failed at once.

That the first case is one silent node and two that said "unavailable" is read from the time and the code, not from a
log.

## Decision
1. **While the budget lasts, a node that has failed is asked again.** It may be asked again 50 ms after its first
   failure; the pause doubles with each failure of that node in this call, up to 500 ms.
2. **There are no rounds.** Two questions are open at the most, never two to one node. A place freed by a failure is
   filled at once; an unanswered question opens the second place 25 ms after it began. A place goes to the node that
   was asked longest ago, one not yet asked first, in ascending order. If none may be asked yet, the call waits for
   the first that may, or for an open question.
3. **No question stays open longer than 3.5 s.** That is a little over the 3 s a server may take before it says
   "unavailable" (`PD_RESOLVE_READ_BUDGET`). The first question to a node keeps D4's share, the time left divided by
   the nodes not yet asked, where that is less. After its limit a silent node has failed, as in 1.
4. The nodes are those of the topology at the moment of asking. **With no data node at the start the call fails at
   once**, as today.
5. **What ends the call stays the same:** the first valid answer; `PermissionDenied`, `InvalidData`, an answer on the
   wrong stream, at once; the budget; the caller's deadline or its going away, which drop the open questions. At the
   end of the budget a call with a question still open gives `TimedOut`, else the last failure.

**ADR 0183 D4.** These sentences no longer hold: "Use each target once", and "Preserve the ... exhaustion errors"
where all nodes have failed before the budget ends. The division of the time holds for the first question to a node
only, with 3 as its upper bound. The rest stays: ascending order at first, 25 ms, two in flight, refill at once, the
original ten seconds, no attempt renewed, the empty list's error, the first valid answer of any kind, the two final
errors.

Nothing on the wire, on the server or in Toron changes.

## Rationale
- **It is safe.** The question writes nothing. It is a barrier at the decision leader and answers the operation's
  record first, so a later answer is as good as an earlier one. This holds for all four places in Toron: the first
  question of an UPDATE, the one after an empty source, the look-up after an uncertain write and the look-up of a
  record.
- **Why a limit for each question.** With D4's rule the last node may hold its place to the end. That was right when
  nobody was asked again. Now two silent nodes would hold both places while the third could answer. With 2 and 3 the
  third is asked again at the latest when the first of the two reaches its limit.
- **In the client, not in Toron.** The client sees which failures are final; Toron gets one error for all.
- DC-391 gives a mutation the same behaviour: "try again" does not end a call that has time.

## Consequences
- With no leader for good, a barrier without a deadline ends after 10 s where today it may end in 0.06 s. An UPDATE
  whose source is empty asks for two, so about 20 s in all.
- **The class of the error can change.** With a deadline under 10 s, a statement that got `MutationUnknown` after a
  fast failure now gets `MutationTimeout`, another SQL error code.
- More questions while there is no leader: each node at the most twice a second once its pause has grown. There is no
  jitter; calls that failed together ask again together. Each question takes a place in the server's admission for as
  long as it is open.
- **The words stay wrong when the budget does run out.** Toron says "outcome unknown", or "unresolved" at a deadline,
  though this attempt sent nothing. That is the second half of DC-395, a unit in Toron, for both errors. micro-claude
  has set its limits: only at the first question of an UPDATE, and "this attempt sent no write", never "nothing was
  written", for the id may be a second try.

## Verification
- **An existing test changes:** `dc380_fence_limits_concurrency_and_refills_only_retryable_attempts`, last row only.
  Three silent nodes are asked 1, 2, 3 and then 1, 2, 3 again; it ends as before, `TimedOut` at 10,000 ms. The other
  six rows and `dc380_silent_lowest_fence_target_...` stay as they are: they guard the healthy path.
- **RED (own vote), against scripted nodes with the client's own time:**
  - T1: all nodes say "unavailable" at first, one answers at 1.5 s: the call gives that answer by 2.1 s. Main fails at
    once.
  - T2: node 1 silent, 2 and 3 "unavailable" until 1.5 s: answered by 2.1 s, node 1 asked once. The same with node 3
    silent.
  - T3: node 1 "unavailable" at once, able to answer from 1.5 s; 2 and 3 silent: answered by 3.6 s. Main fails at 10
    s.
  - T4: two nodes fall silent only when asked again; the third becomes able to answer afterwards: answered before 10
    s.
  - T5: a node that says "unavailable" only after 3 s is heard and not cut off when it is asked again.
  - T6: never an answer: ends at 10 s; the questions to each node are within the bound; never three open, never two to
    one.
  - T7: `PermissionDenied`, `InvalidData`, a wrong stream, in a first and in a later question: ends at once.
  - T8: the caller's deadline at 2 s, and a dropped call: no question begins afterwards.
  - T9: a node that joins during the call is asked. No data node at the start: `NotConnected` at once (green on main).
- **On a live cluster:** the leader is stopped in order while UPDATEs begin; each ends as applied or with its record.
- **Mutations:** never ask again; no limit for a question; the limit under 3 s; ask a node twice at once; always the
  lowest node; no pause; go on after a final error; old topology.
- **Live:** DC-391's next packet: no "unknown" after a stop in order, the limit as it was.

## As built (differences from the voted text)
The voted text is above, draft 2 (sha256 77b869c4), its lines wrapped anew, its title numbered and its Status brought
up to date. The decisions are built as voted, in `client/core.rs` only. The limits are 3.5 s (decision 3) for one
question, 50 ms for the first pause and 500 ms for the longest.

1. **A change of the topology ends a wait.** Decision 4 takes the nodes at the moment of asking. The call also wakes
   when they change, so a node that joins is asked at once and not after the pause.
2. **The test on a live cluster covers the barrier, not the whole UPDATE** as the Verification says. 40 barriers begin
   while the leader stops in order, and each is given. The write after the barrier needs DC-391; the whole UPDATE is
   in its next live run.

**The tests.** T1 to T9 are in `client/read_route/tests/fence_again.rs`, on scripted nodes with the client's own time;
the changed row is in `client/read_route/tests.rs`; the live cluster is in
`node/parent_decisions_cluster_tests/update_fence.rs`. One test was added after the RED commit,
`the_node_that_was_asked_longest_ago_is_next`: with three nodes and two places never more than one node may be asked,
so the order of decision 2 did not show, and the mutation "always the lowest node" survived.

**Shown before the SOURCE vote** (bigfoot, scratch builds): on main 12 tests of the client fail, those of this unit,
and with the code all 80 pass in 100 of 100 rounds. On the live cluster main gives no round of 20 in which all 40
barriers are given, the code 20 of 20, the longest barrier 0.76 s. Ten mutations were each caught.

**Still open in DC-395:** Toron's words when the time does run out, a unit of its own.
