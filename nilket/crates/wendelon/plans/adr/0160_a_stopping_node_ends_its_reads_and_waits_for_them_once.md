# ADR 0160. A stopping node ends its reads and waits for them once

## Status

Proposed, on main e5602731ce2d459459cef99f3c88d08b388ceecd. The design was approved 3/3 at r3 (dc22-ordered-evidence/wendelon-adr0160-plan-r3, SHA256SUMS 73b2283f; Codex 01a280c1-4837, Gemini 01a280c1-adfb). Since then one rule was added to decision 2, for a read that is refused with BACKPRESSURED during the drain, and the open measurement was made. A third live case was added. The review of the first implementation (Codex 01a2817e-fc4a) found two gaps, which are closed here: that rule did not cover a read refused at admission (decision 2), and a control-only node's handoff that gave up on open work left its directory held (decision 4). The registry of the running reads moved out of `data_server.rs` into `data_server/active_queries.rs`, because that file is at its size limit. It must land before ParentDecisions becomes the default (operator, 2026-12-16, step 2).

## Evidence

Measured: main bde3a459 plus log lines, release build, three `nilket wendelon` daemons on one host, `storage_shutdown_timeout` 5 s. SIGTERM to one node after the other.

| Case | Runs | Result |
|---|---|---|
| 96 readers of a 50,000-row table for 60 s, then their client goes away | 4 | the loaded node stops clean once (4.8 s) and exits 1 three times, after 14.9, 18.3 and 19.2 s |
| the leader was killed, the two others stop | 5 | all ten stops clean, in 0.1 to 2.0 s |

In each of the four loaded stops the node waited for 16 handlers of TABLE_QUERY_REQ, 1 to 11 s old when the stop began, and from the first report at 2 s on for nothing else. In the three bad ones:

1. `request quiescence` gave up after 5.0 s with all 16 still open, recorded its error and went on, as designed.
2. `transport servers` then waited for the same 16 for another 9.8 to 14.0 s, until they ended by themselves.
3. The storage close took 4 ms.

From the code, not from a run:

- The accept loops end with `lifecycle.wait_for_quiescence()` without a bound (`network/server.rs`). That is the condition that step 1 has just given up on. The endpoint is closed only after it, so nothing cuts the streams that are waited for. Only the watchdog ends this: 2 x `storage_shutdown_timeout` + 25 s, which is 35 s in these tests. This fits the earlier sightings of "shutdown exceeded 35s" after the same load.
- Nothing cancels a table read when its node drains. The registry that TABLE_QUERY_CANCEL uses holds a token for each active read.
- A read whose client has gone is not told either. It ends when it has finished or when it writes.
- Two subscriptions never end by themselves and do not listen for the drain: STREAM_FIN_REQ, and CDC_SUBSCRIBE_REQ with a live bound. ParentDecisions refuses both (`DecisionPeer::opens`, `network/data_server/child_writes.rs`; its test `the_mode_opens_exactly_the_surfaces_it_serves`). No code outside the tests opens one; the client library offers the change feed.
- A read that is refused with BACKPRESSURED goes back to the same node: the client waits 20 ms, refreshes nothing and excludes nothing (`client/core.rs`, `RetryDirective::backpressure`; `client/read_route.rs`, `read_target`). A draining node no longer accepts streams, so that attempt gets no answer, and the call leaves the node only after the 2 s of ADR 0159.
- `DataDirectoryOwner::close` refuses new writes, waits for the admitted ones and joins the workers, inside its own bound. So the wait in `transport servers` is not what keeps a late handler from writing.

**The count itself can be wrong.** `ServerLifecycle` (`network/server.rs`) changes its state under a mutex, releases it, and then publishes its copy to the watch that everyone waits on. Two changes can be published in the wrong order, and the last one stays. Main's code, copied unchanged into a small program (`evidence/lifecycle-race`), 24 CPUs, requests that end together beside the start of the drain:

| Program | Requests | Stops | Left with an old state |
|---|---|---|---|
| debug build, threads that stay | 4 | 3 x 20,000 | 3,065, 3,260 and 3,354 |
| debug build, threads that stay | 2 | 3 x 20,000 | 11, 25 and 4 |
| release build, a new thread for each request | 4 | 20,000 | 9 that still show open work, 1 without the drain |

A wait for such a count does not end until something else changes the state. In a stop that is the next step, whose `begin_drain()` publishes again. So the stop loses exactly one bound, reports "quiescence did not complete" and is then fast.

That is the picture of the one failure that r2 could not explain (adr0159 d10-alone run 2, a survivor of a killed leader): the drain began at 12:22:10.0 and the process wrote its last line 5.13 s later, with a bound of 5 s. It fits; it is not proven, because a request that ended just after the bound would look the same. It did not come back in the five runs above.

## Decision

1. **A drain ends the reads.** The clock is that of the `request quiescence` step, which began at most 5.4 ms after the drain in the 22 measured stops. A table read may go on for half of the step's bound. Then the node cancels every active one through the registry, and a read that registers later is refused at once. The second half is for the scans to unwind. A read that is nearly done can finish that way, also when its first frame is out and no retry is possible. A read without a first frame, whose client knows another replica, may leave earlier by itself: a node that drains answers no STATUS, so ADR 0159 takes it for silent after some 2 s. A write keeps the whole bound, as now.
2. **The answer says that this node is stopping.** A read that the drain ends or refuses before its first frame gets a status of its own, NODE_DRAINING. The client treats it as it treats a failed exchange (ADR 0159, decision 6): the node is left out for the rest of the call, and the search for another replica starts at once, without a wait. If there is none, the call ends with an error that names the status. That holds also when the nodes that are tried after it cannot be reached: the stopping node stays the reason, typed, up to Toron's `StorageError::QueryFailed`. A caller's deadline and its cancel keep their precedence. BACKPRESSURED keeps its meaning, "ask again here". So a node whose drain has begun does not give that answer any more, also while its reads may still go on: the read gets NODE_DRAINING instead. That covers a table query refused at admission as well as one that was already running, because a stream taken before the drain may bring its request during it. Every other refusal keeps its status. And QUERY_CANCELLED stays the answer to a caller's own cancel. After the first frame the read ends with an error, as for any lost node.
3. **The count is true.** The lifecycle has one copy of its state, the watch's own, which is changed in place. So a waiter never sees an older state after a newer one. Once the drain has begun, no connection, stream or request is admitted, in the same step that would count it. From then on the count only falls, and quiescence is final.
4. **One wait, one bound.** The node waits for open work once, in `request quiescence`. The accept tasks end when they stop accepting. After the wait the endpoint is closed, which cuts the streams that are left; each transport stop has only its present close grace. A control-only node waits the same way, with its own bound; there it had none. This holds for its stop and for its handoff to a full member. A handoff that fails at this wait, or before it, changes no role. It ends the checkpoint task, which never ends by itself and holds the log store, and closes the directory. So the same process can open the node again. If the close itself stays incomplete, that is the error, as in a stop. `QuicServerHandle::shutdown` and `TcpTlsServerHandle::shutdown`, which an embedder can call, still wait for the open work first.
5. **What is left is named.** If work is still open at the bound, the log names each item: message type, peer and age. The error and the exit status 1 stay. The storage close still decides whether the stop is recorded as clean.
   - The storage close fences local writes and joins the local workers. It does not close connections to peers, so a handler that is left can still send a peer request until the process exits. Such a request carries no more than the handler could have sent a moment earlier, and the peer checks it as always. Raft has been shut down before, so this node commits nothing new. An embedder that keeps its process should not count on silence after a stop that returned the error.
6. **Not changed:** the storage close and its bound, the watchdog, the order of the steps, the frame layouts (one read status is added). Ending a read because its client has gone is a separate matter and is registered, not done here. So is the cleanup after a failed start (`node/startup.rs`), which has a wait of the same kind.
   - **The two subscriptions** are out of scope. Only Today serves them, and Today goes in the next step. Until then an open one costs a stop its one bound and the error, no longer the watchdog's 35 s. The ADR that brings a change feed to ParentDecisions has to define its drain. Registered for it, from the reviews: the drain ends an idle feed, a blocked send and a catch-up alike; a consumer goes on from the last event it has applied, not from what was sent or queued; the relay behind STREAM_FIN_REQ (`data_server.rs`, `stream_finalization`) has to notice that its receiver is gone.

## Verification

- **RED first, in one process:** a table read held by a test for longer than the bound. On main the stop outlasts the bound in `transport servers`. GREEN: it returns inside the bound.
- **The read moves:** three nodes, a client that reads from one that begins to drain. The answer is complete and comes from another node, with one more attempt, no wait of 2 s and no second request to the stopping node. The same with every other replica gone: one error that names the status.
- A read that is cut after its first frame ends with an error and is not repeated.
- **The count, RED first:** the program above as a test of the product's type. A stream that arrives a moment after the drain is neither counted nor served.
- The stopping node and then nodes that cannot be reached: the error is NODE_DRAINING, typed, in the client and in Toron. The control: without a stopping node it is the failed exchange.
- A handler that ignores its cancel: the stop returns after one bound, names it, and the handler cannot write after the storage close. The existing late-write test is extended by a live handler.
- A write in flight at the drain is not cancelled and is acknowledged when it ends inside the bound.
- A read that ends within its half is complete and unchanged.
- A read that registers after the cancel is refused.
- A read whose stream was taken before the drain and which is refused at admission during it gets NODE_DRAINING, on a stream and in a single frame. The control: the same two refusals before the drain are BACKPRESSURED.
- A handoff beside work that does not end fails after its bound with the role unchanged. The node opens again as control-only in the same process, and its second handoff succeeds. A handoff whose preparation task failed leaves the directory free too.
- **How soon a running scan notices its cancel** was open at r3 and is measured now: the loaded case above with this change, three stops that had to end reads, 16 scans in each. The last of them was gone 1.7, 2.6 and 6.9 ms after the cancel, and the second half of the bound is 2.5 s. So decision 1 needs no further check inside the scan. This was a table of 50,000 short rows; one very large slab was not measured.
- **Live, three cases** (`nilket-e2e/tests/stopping_nodes.rs`), at least 10 runs each, with a release build: a debug one finishes none of the heavy reads in their time. Every node exits 0, and the cluster opens again with every acknowledged row, none of them twice:
  - the survivors of a killed leader stop;
  - a node stops after heavy reads whose client has gone;
  - each node in turn stops and starts again beside four writers, with INSERTs under way at each stop.
- What the live cases prove was measured with the first and third as controls. The test ran three times against main e5602731's daemon: the second case failed each time (exit 1 after 9.9, 10.4 and 12.5 s), the two others passed each time. With this change all three pass.
- Mutants for each rule (21), the architecture suites, the full suites.
