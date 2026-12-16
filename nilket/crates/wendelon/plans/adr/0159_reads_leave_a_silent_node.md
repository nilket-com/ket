# ADR 0159. Reads leave a silent node

## Status

Proposed, on main 07086ac0a77d67036a53531c774c95f13f3048f7. It must land before ParentDecisions becomes the default. The design was approved 3/3 at r4 (dc22-ordered-evidence/adr0159-plan-r4, SHA256SUMS a1be6334; Codex 01a27ed4-c21b, Gemini 01a27ed4-9010). Since then the three times of decision 1 were settled, the results of the measurement added, and after code review r1 (Codex 01a27f56-a0dc, CHANGES) the rules on hints and leaders in decision 4 (also r2, Codex 01a27f71-9fe1).

## Evidence

Three `nilket wendelon` daemons and two `nilket toron`s on mTLS, development build of ADR 0155 (f8628e6a plus the probe, revision 2adc26d6). Node 1, the leader, was killed and stayed down. The survivors agreed on node 2 after 0.7 s.

- A Toron that then resolved an outcome read the row in 26 ms and 22 ms.
- A Toron that had only read before the kill failed four SELECTs in a row, each at its 60 s statement bound. One `resolve_mutation` on it took 5353 ms, and its next SELECTs took 31 ms.
- Its log ends each of the four with `downstream Wendelon table-query cancel timed out`. So each SELECT had reached the table read, and the node it had asked was silent. The table was already known to that Toron, so no catalog read was needed.
- After that, the same Toron logged `toron: draining` on SIGINT and had not exited 40 s later. Its drain timeout is 15 s.

A second measurement (revision 832618ce on the ADR 0155 candidate 5e4aaa74) sent SIGINT to three Torons that had run no statement at all:

| Cluster | Age at SIGINT | Result |
|---|---|---|
| healthy | 64 s | exit 0 after 21 ms |
| leader killed, survivors agree | 20 s | exit 0 after 21 ms |
| leader killed, survivors agree | 69 s | had not exited after 40 s |

The optimizer evidence refresh starts 60 s after the Toron does. In these runs the stop hung only when that refresh had started with a dead leader. The code says why: the refresh reads counters with `counter_read`, which waits for the cached leader with no bound; its task does not listen for the shutdown while a refresh runs (`toron/src/daemon.rs`, the `select!` around `refresh_interval.tick()`); and `ToronDaemon::shutdown` waits for that task before its bounded drain starts. The await itself was not observed in the process.

From the code at ef9c5e48, not from a run:

- `table_query_with_attempt_hook_internal` bounds an attempt only by the caller's deadline. An attempt that fails in transport ends the call.
- `get_table_schema_descriptor`, `list_table_schema_descriptors`, `get_table_optimizer_facts`, `get_logical_type_definition` and `list_logical_type_definitions` ask the cached leader with no bound, and a transport error ends the call without a refresh. A table that a Toron does not know yet should hang here.
- Nothing in Toron refreshes the topology, and the QUIC idle timeout is 300 s. A connection to a dead node therefore stays usable to the client for minutes.

## Decision

This covers the table read before its first frame, the five catalog reads above, and `counter_read`, which Toron's evidence refresh uses.

1. **A quiet node must show that it is alive.** When an attempt has had no first answer for 1 s, the client sends STATUS to that same node, to no other, and gives it 1 s. A STATUS response that decodes means that the node is alive, and it is asked again after every further 5 s without a first answer. No response in time, or a transport or decoding error of the probe, means that the node is silent. One error is no silence: the node's own refusal of the STATUS stream. A node takes 64 streams from one connection by default and resets the next one, so slow healthy reads that hold them all would make it look silent just when it is busiest, and all of them would leave it. A refusal shows that the node is alive. It is recognised on QUIC. On the TCP fallback a refused stream is a closed connection, which a dead process leaves too, so it still counts as silence there. The time to a first answer is not bounded itself, because a scan may be quiet for long and still be healthy. A live node whose read is stuck is not left; the caller's deadline bounds it, as now. The three times stand as measured (Measured, below).
2. **The attempt goes on while the client looks elsewhere.** The probe, and after a silent probe the refresh, run beside the original attempt. If its answer is ready at the same time as any of them, the answer wins. The attempt is dropped only when a replacement is chosen and another attempt is left in the budget of 3. Otherwise it keeps waiting: when every other node is silent too, when no other node is eligible, or when it is the last attempt. It then ends as it does now, at the caller's deadline, or without a bound if the caller set none.
3. **The refresh is bounded by itself.** Its candidates are the known members and the bootstrap peers, without the silent nodes; 1 s for each and never past the caller's deadline. The whole call is bounded here as well, because the default of `fetch_from_candidates_within` ignores exclusions and limits. A snapshot that names only silent nodes is no replacement. The looking is repeated after the next silent probe, so a leader elected later is found. Two rules from the implementation:
   - A node that failed only this call's refresh counts as silent until a search has found no other node. The next search asks it again. Otherwise a read without a deadline would wait for ever once all nodes had been silent at the same time, even after the others were back.
   - The source may know fewer addresses than the client: the production source has connections of its own, to the configured bootstrap peers only. A member that it cannot address is not silent. It is asked over the client's connections when the source has no snapshot, so a redirect to it is still followed.
4. **The replacement.** Table read: the leader of the refreshed topology if it is a replica of the range, else the next replica that is not silent. Only eligible Data replicas are asked. `counter_read` goes by the locality of its key and follows the same rule. Another replica answers with the committed value that it has, which can lag; this is the counter contract of ADR 0076 and no more is promised. Catalog read: the leader of the refreshed topology; if the refresh failed, names no leader or names a silent one, a Control peer that this call has not asked, whose answer or not-leader hint is then used. The two routes stay separate.
   - A hint is followed only to a node that has what the call reads: a replica of the range for a table or counter read, a Control peer for a catalog read. Otherwise the node is not asked, and a catalog read does not keep it as the leader for later calls. The call then goes to an eligible node, or ends with the error that no leader is known. A table or counter read asks the leader of a snapshot only if it is a replica of the range. This holds for every redirect of these reads, after a silent node or without one.
   - The leader that a snapshot names is asked by catalog reads, and kept, whatever its roles. An epoch advance can take the Control role from a node that goes on leading the Control Ring and serving the catalog. To refuse it would end every catalog read of such a cluster, which works today.
   - With the default roles and a stable placement nothing changes: a node names itself, or nobody, in the redirect of a data read, and every node has both roles.
5. **Refreshes that a read already makes get the same bound.** Two can hang today: the one that a catalog read makes when it knows no leader, and the one after an ordinary redirect. Neither asks a node that this call found silent, and neither a hint nor a snapshot leads back to one.
6. **A failed transport starts the same search at once.** Today it ends the call and leaves the cached leader in place, so every later read on that client fails the same way. The attempt is over, so there is nothing to wait for: the node counts as silent for the call, and if no replacement is found the call ends with the transport error. An answer stays an answer: a refusal, a malformed frame or a permission error ends the attempt with the result that it has now.
7. **Only before the stream is handed out.** Once the caller has the first frame, nothing is retried or spliced. Each attempt keeps its own request ID, its hook and the rest of the caller's deadline.
8. **One cancel for an abandoned table read.** Dropping an attempt's guard only removes its registration at Toron. It does not stop the work at the node. So when the client leaves a table-query attempt for a replacement, it sends that node one `TABLE_QUERY_CANCEL` for the dropped request ID. Catalog and counter reads have no such request, and none is added.
   - The cancel runs inside the call, beside the replacement attempt. It is never a task of its own. It ends with its answer, after 1 s, or with the call, whichever is first. So it delays nothing and nothing outlives the call. The price: a call that ends before the cancel is out leaves the node's work to the deadline that its request carries, or to the write that fails on the closed stream.
   - A call abandons at most two attempts, so it sends at most two cancels.
   - The winner is never cancelled: every attempt has its own request ID, and the call cancels only IDs that it has dropped.
   - A caller that cancels at the same moment can send a second cancel for the same ID, because `cancel_registered_attempts` takes its list of registrations before it sends. That is harmless: the node keys cancels by tenant and request ID. It answers ACCEPTED or TERMINAL, depending on whether it still remembers that the read has ended. No other read is touched. A caller's cancel drops the call, and the call's own cancel with it.
9. **Not changed:** writes and every other request that can change state, the consistency a read asks for, the transport settings, the wire format. The silent node's pooled connection is left as it is, so a later call that picks the same node pays the 2 s again until the topology no longer leads there. `cdc_subscribe`, the older `read` and `query`, index listing and tenant administration have the same cached-leader pattern and are left for a later decision.
10. **A Toron stops in its bound and keeps hold of its tasks.**
   - The refresh task listens for the shutdown while a refresh runs, and drops the refresh then, as the end of the process would.
   - The one drain timeout covers the listener tasks first and then the connection tasks. Today the wait for the listener tasks is outside it.
   - Shutdown owns every listener task until that task has ended. When the timeout expires, or a listener task ends with a join error, shutdown aborts the listener tasks that are left and waits until each has ended. Only then does it abort and collect the connection tasks. So no listener can admit a connection after that. A handle is never dropped while its task runs.
   - The result is the first error, as now, but an error no longer skips the rest of the cleanup.
   - The telemetry export keeps its own separate budget after a clean drain.

**Cost of a false alarm.** A live node that does not answer STATUS in time can be left while it was about to answer. The read is then repeated on another node, and that attempt can fail or run out of time. So a false alarm can lose an answer that would have come. It cannot give a wrong one.

**Cost of the probe.** STATUS copies the whole Control state under its read lock to list the leases (`cluster_status_leases`, through `state_snapshot`). Many quiet reads at once would each ask for that. Calls of one client share one running probe for each node, and the lease list is read with `read_state`, which copies only the leases.

## Verification

- **RED on real daemons:** warm the second Toron on the old leader. After the survivors agree, a SELECT is its first operation, with no refresh, write or lookup before it. Record target and stage. One case with a table it knows, and one with a table it has never read. GREEN: both answer with exact rows while the old leader is down.
- **The stop, on real daemons:** the three cases of the table above, each without a statement. GREEN: all three exit 0 inside the drain timeout. The two parts of decision 10 and the bound on `counter_read` are each shown alone, because either would hide that the other is missing.
- **Scripted, paused clock, each route held by itself:** silent first node; a connection that fails or is cut, with and without a replacement; a ready first frame while STATUS is pending, and while the refresh is pending; a quiet node that answers STATUS is not left, nor one that refuses the STATUS because slow reads hold all its streams (real QUIC); a refresh that hangs, fails, names no leader or names only silent nodes; a client whose membership holds only the silent node; no known leader and a silent bootstrap peer; an ordinary redirect with a silent bootstrap peer; a hint back to a silent node; a hint that names a node with the wrong role, or a Data node outside the range, after a silent node and without one; a leader that has lost the Control role, scripted and on a real Control Ring; all nodes silent; silence on the last attempt; no caller deadline; a caller deadline shorter than the probe; a caller that was not scheduled until its deadline had passed starts no further request; nothing left running after the caller gives up; one guard and one fresh request ID for each attempt; refusals, malformed frames and permission errors unchanged.
- **Measured on real daemons:** the latency of STATUS and the number of false alarms during slow healthy reads under load, with many reads that probe at once, before and after the change to the lease list.
- **The cancel of decision 8:** one for each abandoned table-query attempt and none for another read; never the winner's ID; a caller that cancels at the same moment, with the winner unaffected whatever the node answers; a cancel that hangs delays neither the answer nor the end of the call; at most two for a call whose attempts all go silent; nothing left running after the call. What the node does with an attempt whose cancel never came is recorded.
- **The shutdown of decision 10, in one process:** a listener that is held through the timeout, and separately a refresh that never returns. The test checks that each task has really ended, not only that shutdown returned, and that no connection is admitted afterwards. A listener task that panics does not skip the cleanup of the others.
- **A lagging counter replica:** its older committed value is accepted as the contract allows, and the evidence refresh stays correct with it.
- **After the first frame:** a node that goes silent then ends the read with an error. No second attempt is sent.
- **Catalog flight:** the owner is cancelled while it waits, and its waiters are released with an error and not left waiting.
- Mutants for each rule, the architecture suites, and the affected client and Toron suites.

## Measured

Three release daemons on one host with 24 CPUs, built without link-time optimisation, loopback network, one ParentDecisions table of 50,000 rows. Each reader reads the whole table again and again, and all of them start at the leader. The first answer of such a read took 14 to 40 s as a rule and more than 1 s always, so every completed read was probed. The logs do not show it for the reads that a node refused. Logs: dc22-ordered-evidence/adr0159-work/measure-a and measure-b.

- **STATUS on a node that carries its load.** Idle: 0.7 ms at most. 256 at once: 10.6 ms at most. Beside 8 readers: 4 ms at most. Beside 16 readers: 230 ms at most, in 25,274 requests over a connection of their own. No read left its node, and no read failed.
- **STATUS on an overloaded node.** From 32 readers on, the node refuses most of the reads itself, with main's client too. STATUS then takes more than 1 s now and then, 9.4 s at most, also over a connection of its own. So the node is slow, not only the client. Reads do leave it then, although it is alive.
- **What such a false alarm costs.** Three rounds for each client against the same daemons, complete reads per minute:

| Readers | main's client | this client, 1 s for STATUS | this client, 3 s for STATUS |
|---|---|---|---|
| 16 | 33.1 | 32.1 | 32.7 |
| 32 | 27.0 | 32.6 | 28.1 |
| 60 | 20.7 | 31.3 | 28.2 |

  A read that leaves the overloaded leader finds a replica with room. A longer wait lowers the number of false alarms and completes fewer reads. So the three times stay at 1 s, 1 s and 5 s.
- **The lease list.** No difference was seen between a daemon with the change and one without it. The stores were small, so this says nothing about one with many leases.
- **Not measured:** a cluster whose nodes are all overloaded, where leaving a node finds no room elsewhere, and a slow or lossy network between client and node.
