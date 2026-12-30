# ADR 0185 - A write asks another node when the one it asked is silent

## Status
Built on main f1a89b38 and landed on main on 2026-12-29 as 1bf005a7 (plan bba805e8, RED tests 1feeb315). It closes
DC-381. ADR 0189 changes decision 5 and takes back note 9 of "As built". The text below this paragraph is the voted
plan, unchanged. What was built differently, the live run and the landing are in the last section, "As built".

Draft 3 for the plan vote (Claude wrote it). Draft 2 (sha256 7fcac69c) had three yes; draft 3 changes the end of
decision 2 and adds T11, nothing else. Draft 1 (sha256 bf9eefa7) had Fable's changes (chatd 69118), which are in this
text: two coordinators at work on one identity, how a silent node comes back, and CTAS chunks; and Gemini's (chatd
69121): the Algebra, exchanges side by side, other stores, and a restarted node behind a dead connection. It answers
DC-381. No product code before the plan has three yes on one digest. Based on main f1a89b38; every name and line below
is of that commit, under `nilket/crates/wendelon/src`. The number is the next free one when it lands. It builds on ADR
0159 (reads leave a silent node), product ADR 0729 (a mutation's budget for one node, and its per-call list of avoided
nodes) and ADR 0113 (one identity, one outcome).

## Context
Measured (DC-381 in the register): after a node is killed, a write whose stream was opened to it waits for its
caller's whole deadline, 60 s in those runs, and gets no byte back. One Toron sent five INSERTs in a row to the dead
node; none reached a coordinator, and the first accepted one came 300 s after the kill, while two healthy nodes served
the others.

Read in the source:
- `open_mutation_stream` (client/core.rs:2352) gives a node 1 s for a stream. A stream on a cached QUIC connection
  opens locally, so a dead node passes. The connection is given up after 300 s of silence (network/tls.rs).
- `table_write_with` (965) and `table_delete` (1102) then wait under the caller's deadline alone.
- What the call learned is dropped with it. The next call asks `self.leader()` again, which is what the last answer
  hinted (`observe_write_response`), and a hint can name a range's holder that has since died.
- A topology snapshot also sets the leader (`apply_snapshot`, 480), but a write that ends at its deadline asks for no
  refresh, and `prepare_mutation_retry` asks only when an answer's directive says so. I found no refresh by time in
  the client. Whether one ran during the 300 s of the measured start is not known (Fable, chatd 69111).
- The connection cache (network/factory.rs, `lookup_fresh`) drops an entry only when it is closed. STATUS uses the same
  cached connection (client/topology.rs, `request_status`), so a node killed and started again at its address stays
  unseen behind the dead connection until the 300 s are over.
- A read has the missing check (client/read_route.rs): 1 s without a first answer, then a STATUS with 1 s to be
  answered; a node that answers neither is silent and the read goes elsewhere.
- Under ParentDecisions one identity is decided once. `reserve` (consensus/decisions.rs) and `coordinate`
  (network/data_server/coordinator.rs) look the identity and its request digest up first, and a recorded parent
  answers as recorded. The digest depends on no clock and no node; an append-only row is keyed by its place in the
  request; an UPDATE's read cut is in the digest; a DELETE's digest covers the rows asked for, not the rows found. A
  CTAS chunk goes through the same lookup, and its digest is checked against its chain's declaration. It holds over
  time too: an identity old enough for its record to be gone is refused (`fresh_clock`), never decided again. The
  client already sends the same identity again after an answered indeterminate attempt.

## Decision
1. **The check of ADR 0159, for a write's answer.** Once the last byte of its request is out, an attempt of
   `table_write_with` (CTAS chunks included) or `table_delete` that has no answer for `FIRST_ANSWER_QUIET` has its
   node asked for STATUS, with the same waits and the same shared probes as a read. A send that makes no progress for
   the same quiet time is checked the same way. A node that answers, or refuses the stream itself, is alive: the write
   stays, and the node is asked again after `STATUS_AGAIN`. A node that answers its STATUS in time is never left.
2. **The first attempt keeps listening.** When the node is silent the call sends the SAME request and identity to
   another node and goes on polling the first exchange beside it, inside the caller's own future. An answer that
   settles the write (committed, or a refusal out of the record) ends the call, whichever exchange it comes from. An
   exchange that ends without settling it (a transport error, NOT_LEADER, a stall, backpressure, a redirect, a refusal
   that is not out of the record) ends alone, and the call stays unresolved. An exchange left at a silent node never
   holds up the next attempt: the retry directive of the attempt that was answered is followed at once, within the
   call's attempts, while the left ones are listened to. When there is nothing more to try, the call listens to the
   left ones for at most `STATUS_AGAIN` more, or to its deadline if that is sooner, and then ends INDETERMINATE.
3. **Only the record says "not committed" after a silent attempt.** An attempt left without an answer counts as
   unresolved, as an answered indeterminate one does today (`route.unresolved`). From then on a refusal or a conflict
   from ANY exchange, the first or a later one, is the call's answer only if it comes from the recorded decision.
   Otherwise the call ends INDETERMINATE, as it does at the caller's deadline and after the last attempt. No attempt
   goes out under a new identity.
4. **A second send only where one identity is decided once:** when every known peer has the ParentDecisions
   capability, the test `parent_decisions_append_only_preview` makes today. On any other store the check of decision 1
   runs too and puts the silent node on the list of decision 5, but the write is not sent again and does not end
   early: it waits for its answer until the caller's deadline, as now.
5. **The next call remembers, until the node answers.** The client keeps the nodes found silent: by decision 1, or
   because they gave a mutation no stream (`MutationStream::Unreachable`). A write's target passes over such a node
   while another replica is left, hints included, whatever the remembered leader is: a snapshot or a hint that names
   the node again does not bring it back. A node leaves the list when it answers anything, a STATUS or any other
   request, or when a snapshot no longer has it. While the list is not empty the client asks each node on it for
   STATUS every `STATUS_AGAIN`, through the shared probe, with no write waiting on it. That needs a task of the
   client, the first it has: one, started with the first entry, ended with the last one or with the client. When every
   replica is on the list, the list is ignored.
6. **A silent node's connection leaves the cache.** When a node is put on the list, the connection its exchange used
   is taken out of the factory's cache, if it is still the cached one. It is not closed: the exchanges on it go on and
   it ends with the last of them. The next STATUS therefore dials the node again, so one that was started again at its
   address is seen at its next STATUS, not after 300 s.
7. **Attempts.** Leaving a silent node spends one of the three (`DATA_RETRY_BUDGET`). A redirect to a node on the
   call's list is not followed; the call waits the retry's backoff and asks a living node again.

## Algebra
- **What it adds.** One set in one client process: the nodes that gave no answer. Owner: `WendelonClient`. A node
  enters by silence (decision 1) or by giving no stream, and leaves by any answer, or with the membership that had it.
  It is never written, sent or proposed.
- **Identity.** None is added. A write is (tenant, table namespace, client id, sequence number) with its request
  digest, before and after. Both exchanges of a call carry the same one.
- **Laws used.** Reserve is idempotent for (key, digest); a key with another digest conflicts; an identity whose
  record may be gone is refused. So the outcome does not depend on how many nodes were asked, in which order, or
  whether they worked at once. The set only orders the replicas: with any content of it, the allowed answers are the
  same.
- **Knowledge.** Unresolved is one-way within a call: only the record ends it.
- **Collision check.** The set is keyed by node id, as the connection cache and the shared probes are. A node replaced
  under the same id answers for itself and leaves the set. No durable key, map or index is touched.
- **Bound.** The set holds at most the members. At most one probe for each node runs at a time, and one task. A call
  has at most three exchanges open (`DATA_RETRY_BUDGET`) and one encoded request, shared by them.

In the terms of the Boron notes (Wendelon brainstorm 021, section 6.1): no generator, no command or request variant,
no boundary between the rings, no operation identity and no cut K is added. The client applies an existing idempotent
operation again and reads an existing STATUS.

## What this does not do
- It does not shorten the takeover of a dead holder's range. A write whose parent the dead node had Reserved ends as
  recorded, or INDETERMINATE after the last attempt.
- It does not change the plan of a write that the leader still spreads over the dead node soon after a kill (refused
  after 21 s in one measured start). That is on the server: DC-388, its own unit.
- It does not change Toron's default of one statement at a time without a `[tenant_budgets]` section. That is a decision
  for the operator before production.
- `write` (single key), `bulk_write` and the counters are not changed. They are to be read before the SOURCE vote and
  named there with what each does on a silent node.

## Verification
RED first, on f1a89b38, with controlled time and a transport whose stream opens and whose node never answers:
- R1: a table write whose asked node is silent and whose second node answers. Main: ends at the caller's deadline.
- R2: the next write of the same client. Main: asks the silent node again. It records whether a refresh ran between
  the two writes and which node answered it, and runs also with a snapshot, and with a hint, that names the silent node.
Then, on the unit:
- T1: R1 is answered within 2 s of quiet and STATUS, plus the second node's own time. T2: R2's first send goes to a
  living node, in all three cases.
- T3: a node that is slow but answers STATUS is never left, and gets the write exactly once; also with a slow upload.
- T4: a node that misses the STATUS and then answers: its answer is the call's, while the second attempt is still open.
- T5: the silent node had committed, reserved, or never seen the parent: the write is decided once, "not committed" is
  never said of a write recorded as accepted, and an accepted write's rows are there once. For a keyed INSERT, an
  append-only INSERT, UPDATE, DELETE and a CTAS chunk, the chunk also with its chain published or abandoned in between.
- T5b: two living coordinators on one identity, for a keyed INSERT and for an UPDATE: the first is past its fence and
  before its Reserve when the second gets the write; then both run on. One decision, the rows once, and the call never
  says "not committed" or conflict if the record ends accepted. The rule of decision 3 has its own mutation here.
- T6: an UPDATE sent twice with another commit between the sends: refused or accepted once, as the record says.
- T7: a peer without the capability: no second send, the write waits as on main, and the next one avoids the silent node.
- T8: a caller who gives up leaves nothing of its call running. A dropped client leaves no probe task.
- T9: while the node stays down, no later write is sent to it, however long. When it answers again it is used again; also
  when it was killed and started again at the same address, at its next STATUS and not after the idle timeout.
- T10: with two exchanges open, each kind of answer that does not settle the write, from the first and from the second:
  the other goes on, and the call never says "not committed" without the record.
- T11: the first node dead for good and the second answering with a redirect to it, a stall, or a refusal that is not out
  of the record: the call ends INDETERMINATE within `STATUS_AGAIN` after its last attempt, not at the caller's deadline.
- Each rule of the decision has a mutation, its failing test and line written down before it is built.
- Live: three daemons, a node killed under load. No statement hangs to its deadline because of the dead node; a Toron
  accepts INSERTs again without waiting for the 300 s; the conservation checks pass. Limits for the times are declared
  before that run and voted with its packet.
- With no node down: the healthy A/B of DC-380's shape, since each write gains a timer.

## Consequences
A write to a dead node costs about 2 s more, not 60. A big write may be sent twice, and with a node that is alive but
mute for 2 s two nodes work on it at once; the record lets it be decided once. A STATUS goes out to each node whose
writes are quiet for over 1 s, shared by the calls that wait for it.

## Open questions
- Can three attempts end before the dead holder's range is taken over? If the live run shows it, the budget for a
  silent node's write is a change to this plan and goes back to the vote.

## As built (differences from the voted text)
The voted text is the one above this section, sha256 10847b3dffd3ef4148c86875e8c343822aeb23684ff7a2415877814645b74413
(draft 3; yes from Claude, Fable, chatd 69151, and Gemini, 69153), unchanged but for the number in its title and the
paragraph that heads the Status. Each difference is for the SOURCE vote to accept or to send back.

1. **The STATUS runs on the connection of the exchange it is about.** Decision 1 asks through the shared probe, which
   takes the cached connection. After decision 6 another call may have taken this exchange's connection out of the
   cache; the shared probe then dials anew, and a node that was started again answers there and knows nothing of the
   exchange, which would wait on the dead connection to the caller's deadline. While the connection is the cached one
   the shared probe is used; else the STATUS goes over the exchange's own connection (`answers_beside`).
2. **A left node that shows itself alive is waited for** (Fable, chatd 69151). While the call listens after its last
   attempt it asks the left nodes for STATUS, so that the answer is due at the end of `STATUS_AGAIN`. While one of
   them answers, the call goes on listening to it, to the caller's deadline at most; when none does, it ends
   INDETERMINATE.
3. **What moves while the STATUS is out is not silent.** An upload or an answer that goes on during the STATUS starts the
   quiet time anew. Without this a slow upload was left although it went on.
4. **A silent node is left at the last attempt too, and when no other is left to ask.** "Nothing more to try" of decision
   2 includes both. So with one Data node, or with all others silent, a write whose node is mute for about 7 s (quiet,
   STATUS and `STATUS_AGAIN`) ends INDETERMINATE where main waited and would have had the answer later.
5. **One loop for both mutations.** `table_write_with` and `table_delete` had the same loop twice. It is now `mutate` in
   client/write_route.rs, with the encoding of a request behind it, once for each call and shared by its exchanges.
   The caller's remaining time is written into the request when its stream is open, no longer before the connect.
6. **A retry's refresh asks the silent nodes last.** The candidates of `prepare_mutation_retry` are the same; their order
   puts the nodes on the list at the end, so that a refresh does not first spend its budget on a dead one.
7. **A chunk of a closed chain.** The server's definite refusal of a new chunk whose chain has left Dispatching carries
   no record, so after a silent attempt it ends INDETERMINATE by decision 3.
8. **T5b is at the server, and no mutation is tied to it** (Fable, chatd 69165). The plan gives the rule of decision 3 a
   mutation in T5b. Two coordinators can work on one keyed identity at once only when the range is taken over in
   between, so T5b runs both directly at their servers and does not see the client's rule. It shows the server's half:
   held after its lookup, the late coordinator answers NOT_LEADER and names its successor; held with its claim built,
   its Reserve meets the record and it answers the successor's commit. The client's half is m11 on the scripted nodes.
9. **An exchange of a node's former life can list the node again.** It finds its own dead connection mute and puts the
   node on the list although the new process is alive. Writes pass it over until its next STATUS, at most
   `STATUS_AGAIN` later. The list is a preference and the answers are the same.

**The tests.** T1 and T2 are the RED tests of commit 1feeb315. T3, T4, T7, T8, T9, T10 and T11 are in
client/read_route/tests/silent_write.rs, on scripted nodes that can be killed and started again. T5, T5b and T6 are in
node/parent_decisions_cluster_tests/silent_coordinator.rs, on three real nodes: an INSERT, an UPDATE, a DELETE and an
append-only INSERT whose first node had committed, reserved or not begun; the range taken over between the first
coordinator's lookup and its Reserve, for an INSERT and an UPDATE; an UPDATE with another commit between its sends.
The server's side of a chunk that is sent again was already held by
`a_new_chunk_crossing_abandonment_is_refused_and_a_committed_one_replays` and
`a_held_chunk_whose_key_committed_meanwhile_answers_that_commit`; no test sends a chunk through a client whose node is
silent.

**Shown before the SOURCE vote** (bigfoot, scratch builds; the counted run is the landing's). The whole library and
the architecture tests of Wendelon and Toron passed on this commit; the census of transport providers has one more
row, for the provider of the new cluster tests. 22 mutations, one for each rule, with their failing tests written down
before the build, were each killed on this commit. Two had survived at first because their tests could not see them, a
task left after the client (m17) and a second send to a node that came back within the call (m21); the tests were made
stronger. The first commit sent to the vote had a fault that Gemini found (chatd 69162): an exchange that had ended
left its node among those that the last listening asks for STATUS, so a living node with nothing open kept the call
waiting for a dead one, to the caller's deadline. An exchange and its node are now one entry; the test is
`a_node_whose_exchange_has_ended_does_not_prolong_the_wait_for_a_dead_one`, the mutation m22.

**A changed test.** One older test asked for what decision 5 changes:
`a_node_remembered_from_a_last_redirect_does_not_consume_the_next_call` wanted the second call to begin at the node
that had just given the first no stream, and to spend its budget there. It now wants no second dial, and the answer
within that budget.

**What is not changed.** `write`, `bulk_write`, `counter_add` and `counter_read` do not look at the list. The first
three have no check at all: on a silent node they wait until its connection ends (300 s) and then give an error, as on
main, unless their caller gives up before. `counter_read` has the check of ADR 0159. `write` and the counters are
calls of the SDK. Toron sends no `write` or `bulk_write`; it adds to counters for its runtime evidence, each add under
a time limit of its own (`flush_timeout`), so a silent node costs such an add its limit and does not hang it. They are
a unit of their own.

**Consequences.** Two more consequences. After a silent attempt some statements end INDETERMINATE that main would have
ended refused, a conflict without a record for one (Fable, chatd 69129). How often is not measured: no statement of
the live run can conflict. And item 4 above.

**The live run** (2026-12-29, one counted run on one host, stores in memory; main f1a89b38 against this unit). A node
was killed under load in three starts of each arm, 1,840 statements in each start. On main 47, 71 and 68 statements
hung to the statement timeout of 60 s; here none did, and the longest took 21.5, 10.0 and 7.1 s. Not accepted were 221
statements on main and 103 here, and none of them was found in the tables afterwards. More of them were told an error
at once here (96 against 31). On both arms the last statement that was not accepted was offered 3.5 to 4.4 s after the
kill, and all tables were the same at the three nodes. With every node up, 480 turns: the medians of the four kinds of
statement were 0.987 to 1.008 of main's, the 95th percentiles 0.982 to 1.012.
Not shown by it: the 300 s without an accepted INSERT of the Context did not appear on main either, which accepted
INSERTs again within 4 s. The two longest statements here, wide INSERTs refused after 21.5 and 20.0 s, fit DC-388;
their cause was not traced.
The open question of the plan: refusals ended with the first 4.4 s after the kill, as on main, so the budget of three
attempts stays.

**The landing.** The first counted landing run, on 3051fc2a, failed on one host in a new test,
`an_append_only_row_whose_node_falls_silent_is_there_once`. The fault was the test's: it took the leader for the holder
of the row's range, but an append-only row is placed by its identity, and when another node held the range the leader
redirected the write. 16 of 60 repeats failed. The test now draws identities until the held node owns the range.
1bf005a7 differs from 3051fc2a in that test file only, and its daemon is the same bytes as the live run's. The four
cluster tests were then repeated 60 times each and the 26 client tests 40 times each without a failure, and the second
landing run passed on both hosts.
