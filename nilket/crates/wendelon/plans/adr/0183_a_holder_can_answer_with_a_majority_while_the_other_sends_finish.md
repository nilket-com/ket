# ADR 0183 - A holder can answer with a majority while the other sends finish

## Status

PLAN TEXT draft 4 was approved 4/4 in packet `780c2eda`. Landed on main on 2026-12-28 as 0f94261e (plan 38538c56);
it closes DC-380. Added after the landing: this and D2's sentence on calling `begin_drain` first.
Code is composed on landed DC-378 `1a479e27` as ADR 0183; draft history stays in the evidence folders.
Legacy source references are to main 11fe0b7d unless qualified; measurement approvals remain separate.

This ADR supersedes product ADR 0710's wait for the whole replicate set and the timing of its held-replica
control. It supersedes only the replicate part of the “Ordinary writes” rule of product ADR 0699 S4
for the narrow case in D3. Those documents remain unchanged.

## Context

The accepted RED is DC-380 d2, packet f63510f2, receipt
`357349d8b71f908262a106619391e59f64d54d2c736218bbb6fd099aaa0268f6`
in `dc22-ordered-evidence/codex-dc380-measure-d2-result` (votes 67969, 67974, 67977).
The ledger and rejoin passed in both fresh three-node starts. Node 1 led at both kills.
Medians of successful statements in turns strictly after the kill turn, before rejoin, in seconds follow.

| Stopped node | UPDATE | Fence | One child, majority to last join | INSERT VALUES | Sum of four such gaps per INSERT |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 8.502 | 3.335 | 4.997 | 20.068 | 19.963 |
| 2 | 5.172 | 0.000234 | 4.998 | 20.075 | 19.965 |

Each start had 20 UPDATE and ten 1,024-row INSERT successes there. Four is the observed occupied segment
count for those INSERTs. The holder already had a candidate majority in about 4 ms or 10 ms respectively.
119 of 120 child drains ended with the absent peer timing out. Apart from the fence and the serial gaps,
the observed medians left about 0.18 s and 0.11 s. These data support changing two waits. They do not
separate leader role from placement or explain the calls that straddled the kill.

## Algebra

The approved draft 3 added this section to draft 2 (chatd 68025, 68027). D1 and D2 keep
their rules. Evidence and resource accounting use different keys.

- **Identity.** Within one cluster, child C = (parent key, reservation, claim digest, ordinal).
  Member M = (node ID, store incarnation). One logical send S = (C, holder M, destination M).
  Two attempts of S have separate tasks and charges. Neither can consume the other's reply.
- **Ownership.** The foreground owns the set until the locked handoff, then the holder's shared
  owner owns it through the last join. Shutdown seals and drains it. A holder crash loses the volatile
  set. Restart restores no sends or evidence from it. Replacement or a membership change neither
  retargets nor rekeys an outstanding attempt. Its plan stays fixed and current authority is rechecked.
- **Retry and visibility.** For C, a late replicate, a duplicate and a fetched repair in any order
  converge on one owned version per row at the destination. The stripe serializes them, existing
  copies are verified and retirement bars replay. Cancellation equals timeout for evidence, leaving
  storage unknown. Reserved is invisible even with Complete. Accepted makes the decision visible at
  an eligible cut before the late copy exists. A missing local proof still needs repair or refusal.
  Complete records local persistence and adds no visibility or vote by itself.
- **Collision check.** D1's ACK set is per C and keyed by exact M. Only after matching plan and
  current incarnation can the reducer count node IDs (decisions.rs 4155–4167). Two incarnations of
  one node can never give two votes. D2 tracks each live set separately. Its per-destination counter
  uses node ID alone so a replacement shares the old 128 until reap. Churn cannot reset that limit.
  Total sends and bytes share one holder process budget. The local intent key (reservation, ordinal)
  binds one claim and manifest. The owner key (tenant, table, row identity, full HLC) binds that intent
  (parent_intents.rs 107–123, 408–490). Conflicting bindings refuse. Fence attempts are local to one
  invocation, one per target ID, with the same tenant, object, generation and operation ID. One intact
  answer supplies its own cut. No results are merged or cached across invocations.
- **Razor, shared owner.** Handoff generates a volatile entry per fan-out attempt over its remaining S.
  At the locked admission cut it reads seal and charges and writes the set and counters, released on
  reap. The request's JoinSet alone aborts on return and cannot account across requests.
- **Razor, stored without signature.** A late Replica of C returns a volatile result after durable
  completion. Its cut is the Accepted check under the stripe. It reads decision, claim, cut, intent, owners and
  copies and writes only existing durable intent, ownership, index and missing row state. A signed ACK
  would grant evidence and a refusal would discard usable rows. No new durable operation or cut.

## Decision

### D1. Keep the plan, the holder and the decision

Change `network/data_server/child_writes.rs` at holder_write and fan_out_child (3046, 3514), including
the remote holder path (3587). This is the shared ParentDecisions path. Cover local and remote holders,
table writes including conditional writes and CTAS chunks, KV and deletes (coordinator.rs 628, 734,
1333–1497, deletes.rs 654–689, write_replication.rs 266). Leave Today, proof RPCs, fetched repairs, child
ordering, leases, admission, Reserve, abort, replay and conflict decisions alone.

The holder still persists and signs first. Read the plan of this ordinal from this reservation, send once to
**every** other member as today, and collect actual replies. Require floor(plan length / 2) + 1 distinct
member nodes **including the named holder**, separately for each child. No inference from the live roster,
the replication setting, the coordinator's own node, or a count of messages. For lengths 1 through 5 the
thresholds are 1, 2, 2, 3, 3. A malformed or missing plan never enables early return.

Join replies as they arrive. When distinct candidate ACKs reach that threshold, use try_join_next
to collect ready replies. If the set is empty return as today. Otherwise verify the evidence below
and give the remaining sends to D2. **No grace timer.** At 64 children, 50 ms each adds 3.2 s.
Return all ACKs collected through the cut, once, in collection order. Later results cannot change the
vector or cause another Finalize. Never filter an observed bad ACK to manufacture a passing subset.
With insufficient or suspect evidence keep joining as today. A refusal, timeout or failed join contributes
no ACK. Preserve pending evidence and unknown outcomes.

For a possible early return keep the destination of each replicate. Require one matching ACK for each
counted response, binding its signed acker to that destination. Include the holder's own ACK. Verify key,
reservation, claim digest, ordinal, range, lineage, holder incarnation, rows, content, exact plan member,
current incarnation, signer binding, key, strict signature and uniqueness. Share predicates with
`consensus/decisions.rs` (3172, 4114–4168). Copy only the child facts, member incarnations and public
keys needed from the plan read. Do extra signature work outside the guard (ADR 0178) only for an early
return. Finalize still verifies all submitted evidence and decides against applied state. A later change
of incarnation or lineage can invalidate the holder's snapshot.

If the **holder** is dead, another replica cannot sign in its place. The coordinator still waits under the
10 s Write budget and any existing enclosing bound. Leave takeover, lineage closure and same-identity
recovery as they stand (product ADR 0729). No parallel child dispatch, rerouting to a substitute, new
unknown-to-terminal conversion or whole-write latency promise.

### D2. Bound the sends left after the answer, without putting the wait back

At five seconds per silent peer the old 128-set limit fills at 25.6 children/s per holder. Raising it
moves the failure. Change what happens at capacity. Only a **verified holder majority** permits cutting
off an outstanding attempt for space. No change to sending to the whole plan or waiting short of quorum.

Use the existing JoinSet per fan-out. One owner shared by all data-server clones accepts the intact set
under a short synchronous lock. Reap finished joins without waiting before each handoff. Remove empty
sets and zero-count destinations immediately. Under that lock check admission, charge capacity and move
the whole set on success. Otherwise the foreground still owns it.
No await, network or store work under the lock. No new worker, retry, queue, timer or detached task.
Each transferred task runs independently on its original 5 s Replicate budget, from before connection
through decode (child_writes.rs 3665–3792). Client loss cannot cancel it after transfer.

| Per holder node, across requests | Why this limit exists |
| --- | --- |
| 128 outstanding sends to any one node | Leaves task slots for a different peer when one peer is silent. Count each destination in each remaining set. |
| 256 outstanding sends total | Bounds tasks and unreaped results across peers and topology changes. Each nonempty set costs at least one slot. Original width is at most 15 (MAX_PLAN_MEMBERS is 16). |
| 64 MiB of retained request allocations total | A few wide children can exhaust memory long before a task limit. Charge backing capacities of rows and trailing once per set plus per-send metadata and other request copies. |

Keep the charges until the last join in the set. Count unreaped results even at idle. Reject overflow,
unknown size and oversize. Under pressure **end the new surplus sends** if the set cannot fit. Call abort_all
and join them to empty locally, outside the lock, before returning. Do not wait for network I/O, free an older
slot on an abort request, or detach a task. Keeping the older attempts gives slow peers time
to finish even under continuous load. A multi-peer remainder that cannot fit loses the whole remainder,
including possibly a responsive peer. A shared byte cap can bind before the per-peer cap. Charge and
report these cases separately. A sealed owner uses the same cancellation path. Ordinary foreground
cancellation before transfer retains ADR 0710's abort-on-drop. Never evict or detach an owned set.

Cancellation has the evidence semantics of a timeout. The peer may have received nothing, a partial
frame, or the entire child, and may already be persisting. Do not mark a copy missing or present, retry,
abort the parent or close the shared connection. If the copy is absent, an actual read or certification
proof can fetch from a recorded source and repair it. Replacement uses its existing recovery proofs.
There is no promise of immediate catch-up on rejoin. Count capacity losses, late completions and any
subsequent fetches. D7 measures both progress and recovery.

The byte bound covers request allocations after transfer. Existing request controls cover the foreground.
Send tasks own network inputs, pool, factory and outcome only. No server, index guard, slab, batch,
request permit, stripe, write claim or reference back to the owner. Receiver persistence keeps its own
guards. Do not retain raw replies or error strings in completed tasks. Keep typed outcomes and the
foreground ACK semantics. Report decoder, reply, allocator, transport and pool costs separately from
the cap. The generic frame can read three sections of up to 5 MiB each (network/core.rs 31, 54–135)
before the 1 MiB metadata check. Measure memory high water alongside slot counts.

Seal and signal abort under the same lock in data_server.begin_drain (table_query.rs 114), covering both
node.begin_drain and direct shutdown (node.rs 4375, 4414). Join to empty concurrently with request
quiescence before closing transports, within its one existing absolute bound (1955, 4435). Include the
owner in wait_for_drain too; its caller must have called begin_drain, which alone stops new sends from
joining the sets. Share completion, with one joiner polling sets in place and releasing the
lock before waiting. A cancelled waiter leaves the sets with the owner and another waiter can finish.
Never report quiescence while tasks remain. On timeout retain the error with existing precedence, abort
on drop and proceed through fail-closed shutdown. No extension of the read drain or extra five-second
wait. Keep product ADR 0714's claimed coordination and stream duties. DC-339 remains separate.

### D3. Two signatures can still leave three copies

| Reader or stage | Effect of omitting the third ACK |
| --- | --- |
| Holder, coordinator and delete path | Smaller Acked reply or local vector, smaller carried count in write_stall_trace.rs 603–632. The holder's local write and lease observations still describe that write. |
| Proposal, log, replay and proof continuation | The actual vector is in DecisionCommand::Finalize (network/decision_proposals.rs 48, 615 and consensus/decisions.rs 560, 3284). Replay verifies those bytes. MissingProof carries the same collected evidence into the next proposal (data_server/proof.rs 400–475). |
| Finalize and outcome lookup | Terminal lookup and closure precede verification. All submitted ACKs must verify and bind, every child needs its holder majority, and conflict judgment still runs. A missing surplus signature has no negative meaning. ParentRecord and conclude (decisions.rs 1244, 4046–4089) persist the claim and outcome without an ACK roster. Resolution and publication read that outcome. |
| Reads, certification and repair | reader.rs 992–1032, 1823, 2038 and certification.rs 1299, 2087 check actual local evidence and ownership. repair.rs 48–110, 419–514 uses Accepted, claim, recorded sources starting with the holder, and verified contents. It does not select from Finalize signers. |
| Cleanup, drop and disposal | cleanup.rs 45–90, 129–349 and storage/manager/certified_cleanup use local debt, survivor facts, guards and actual copies. Drop reclaim needs its own evidence. GC, tier retirement and clean-close disposal use backing authority, absence proofs and registration (storage/manager/disposal_evidence.rs, ADR 0132). No signature count grants deletion or charges a missing copy. |
| Replacement and resizing | node/replacement_recovery.rs 585–715, 1126–1234 checks Complete and real copies. consensus/decisions/placement.rs 173–225 uses recorded placement, FullCopy and plan membership. Replacement ancestry and recovery proofs still govern substitution. No resizing rule gets a shorter replica list. |

**Use a late replicate as the input for local repair.** Today a fresh ordinary replicate finding Accepted
under the stripe gets ParentAccepted (child_writes.rs 2013–2037). This loses a slow third copy even
when its rows arrive intact. There is a safe narrower alternative to a second network fetch.

1. Keep the authenticated Replicate entry (3228–3262) and its own wire rules. Require the applied reservation,
   retention gate, index admission before descriptor lookup, exact recorded holder as sender, exact
   current local plan member, and the same claim digest and ordinal (3390–3493, 644–737). Keep Replica
   row planning outside the state guard (739–890). Recompute identities, canonical manifest, rows,
   content and buckets, including delete targets, range and schema checks. Append-only Replicate carries
   **ordinals**. Fetched Repair carries **identities**. Changing the role before decoding would be wrong.
   This path gets no repair ancestry allowance or new choice of schema generation.
2. Under the existing reservation stripe inside persist_locked, branch on the applied decision.
   Reserved follows the existing write path. Unknown, erased and Refused cannot start repair. A Holder
   without matching Complete still returns ParentAccepted. Keep the Holder's existing retry checks.
   For Replica finding Accepted, under one applied-state read rebind reservation,
   digest, child, sender and local signer to the admitted plan. Require distinct endpoints, both exact
   current incarnations, the recorded holder's lineage still open, the same descriptor and no DROP
   admission block or object exclusion at the applied index. Fail closed on any missing fact. The
   authenticated transport names a node. Do not infer process identity or a live lease from that name.
   A replaced holder, closed lineage or changed local incarnation seen here disqualifies the shortcut.
3. Only then use the **persistence** half of typed repair (repair.rs 507, child_writes.rs 2038–2165)
   with the existing admitted plan and stripe. No re-entry through admission, second fetch or lock.
   Run begin_parent_intent even for matching Complete, as repair does. Reject foreign or conflicting
   ownership. Append only missing versions or typed tombstones. Verify all stored copies against owners
   and the manifest, set Complete when needed and recheck the decision. Concurrency with a fetched repair
   or duplicate serializes on the same stripe. Never append a second copy for an already stored version.
   Keep the admission and stripe through worker completion even if the stream goes away.
4. Return a distinct internal stored-without-signature outcome. Map it to an empty vector in the existing Acked
   variant on Replicate only (handle_child_frame 3608). It contributes zero evidence. Propagate it
   through child_write_keyed to handle_child_frame without the Option-to-WrongSender conversion at
   1980. Its other caller, holder_write, still requires a signature. No new wire variant. A replica that began
   while Reserved keeps today's final recheck. Leave fetched repair and its replacement eligibility alone.

**Why a late copy cannot undo retirement.**

- The stripe alone is insufficient. In storage/index/parent_intents.rs 408–490, begin_parent_intent
  checks the raised activation barrier and the installed cut in the actual admitting transaction under
  the index writer lock, ahead of even the matching-intent case. A covering cut refuses, and unconfirmed
  state refuses. If begin won first, the post-barrier intent snapshot includes this stripe, and activation
  must acquire it before flipping (child_writes.rs 58–98, certified_base/paged_install.rs 36–87, ADR 0168). Thus
  activation either accounts for this producer or fences it out. A stale Complete cannot bypass the cut.
- Cleanup needs positive debt for an obsolete version and keeps owned copies. After retirement the
  covering cut still bars the old reservation, including after debt removal, physical disposal or reopen.
  Storage uses ordinary append, verification, index and backing guards. No retired location, file,
  registration or disposal evidence is restored or used as a destination.
- A retained descriptor alone proves nothing. Check table_drop_blocks_admission and pd_excluded_at
  (consensus/raft_storage.rs 3417–3455, 3612), including retired CTAS. A concurrent logical DROP can
  hide a table while an earlier admitted producer finishes. The excluding activation must still cover
  that producer as above. Permanent object IDs prevent reuse under another name (ADRs 0115–0118, 0120).
  The same cut protects versions retired by age. A replacement or old holder cannot create an outcome,
  renew authority or change a version. Even a replay racing a later takeover can only supply the bytes
  of an already Accepted immutable claim, without evidence for a new decision.

An immediate read or certification may beat the late send to the stripe and fetch rows independently.
Keep that safety path. Count any such transfer independently of the ACK count.

### D4. Try the next Data node after 25 ms

Keep the existing ascending Data node ID order in `client/core.rs` 1191–1252, 1415. Change only UPDATE fence
scheduling. Start one immediately. If still unanswered after 25 ms, start the next. At most two in flight.
Refill immediately on retryable error or unavailable answer. Use each target once. At launch divide
remaining time by the count of unstarted targets including this one. Clip to the original ten-second
deadline and never renew an existing attempt. Preserve the empty list and exhaustion errors. Drop losing
request futures and streams on return or cancellation, never the shared connection. Each server still
has admission and its three-second bound. Leave public resolution, routing pins and write retries alone.

Use existing stream, frame, version, echo and outcome validation (network/update_fence.rs 82–150).
Take the first fully validated authoritative answer of any kind, including a recorded or retired identity.
No ranking, combining or waiting for another answer. An observed InvalidData or PermissionDenied ends
the call as an error. A retryable error or unavailable response grants nothing.

Each attempt uses the identical tenant, table object, generation and operation identity. Each server
still authorizes and admits, obtains a linearizable barrier, waits for apply and in **one** state read
resolves identity and checks schema, eligibility and cluster binding (data_server/mutation_protocol.rs
1110–1144). A Fresh answer carries that request and cluster with nonzero applied K at least the barrier.
Each successful read linearizes inside this invocation. Another concurrent writer may reserve after that
point, just as with one request. A fence reserves nothing. Enforce the same cut, identity, version checks
and conditional Reserve on the subsequent scan and write, including redirects and retries (ADR 0171
D6–D7). No fallback to an unfenced scan or unconditional write.

### D5. DC-381 stays separate

DC-381's kill-overlap stalls have their own trace packets; no common cause is established.
Preserve unknown outcomes and resolve original identities. No DC-381 fix, related timeout/retry
change or resubmission experiment belongs here. D7 reports kill-turn stalls separately.

## Validation and acceptance

### D6. Deterministic controls before live measurement

1. Hold a replica by handshake (node/parent_decisions_cluster_tests.rs 7471). Require the first Accepted
   answer and a still-live send before release and before the five-second deadline. Release it and observe
   completion and exact rows everywhere. Test both holder paths, already-ready third, empty ACK vector,
   refusal, timeout, insufficient evidence (7537), dead holder (7392), duplicate retry, MissingProof and
   multi-child plans. Vary plan lengths 1–5, using predicate tests for unsupported cluster shapes.
   Check missing holder, duplicate acker, wrong destination, stale incarnation, wrong claim or signature,
   closure and membership change against the reducer. A pending response must survive handoff. A bad
   observed ACK cannot make the early path succeed.
2. Freeze a fresh replicate before its stripe until Accepted. Require Complete from those rows, zero
   signatures, Acked([]), zero fetches and exact versions before any read. Also delay only the ACK after
   Complete. Keep the fresh Holder refusal (child_writes/tests.rs 1248). Test tampering, wrong sender,
   stale receiver, revoked holder authority, Refused, erased parent, duplicate frames, typed tombstones,
   append-only ordinals, altered schema and concurrent fetched repair in both orders. Prove one durable
   version per row and no extra index entry. Exercise CTAS, KV, DELETE and UPDATE.
3. Pause a late Replica **inside** persistence, after Accepted and the eligibility checks but before
   begin. With no prior intent on its stripe, finalize DROP and install the excluding generation.
   Resume and require ErasedByInstalledCut and zero writes. Repeat in index fixtures after debt removal
   and backing disposal. Also test a raised barrier, unconfirmed cut and stale physical Complete.
   If the body is already gone, require the earlier refusal. In the converse race pause just after
   begin, prove activation waits, then prove correct
   survivors, retired debt and no resurrection after cleanup, restart, replacement or name reuse.
4. With stalled sends and a controlled clock, exceed each send and byte limit in isolation. Sustain
   repeated five-second cohorts for two simulated hours. Include a fast different destination, a
   multi-peer set, oversize, overflow and idle completions. Prove no network wait after majority under
   pressure, no eviction of needed evidence, exact charges, bounded unreaped work, reuse and later
   catch-up. Exercise cancellation either side of transfer, panic, clone races, shutdown during abort,
   cancelled drain waiter, direct shutdown and forced timeout. Check task destructors, buffers and zero
   live sends before clean close. Keep ADR 0160, 0178 and product 0710, 0714 and 0715 controls subject to
   the timing change above.
5. Force a silent lowest ID, silent later node, one or many targets, two unavailable, all silent,
   prompt answer without hedge, overlapping replies, invalid frame, permission failure, cancellation,
   stale scan, recorded identity, leader change and apply lag. Prove order, cap, existing budget and
   no fallback to a plain scan or write.

### D7. Live gates fixed before any build

Use the accepted d2 RED above. Require separate source, reader, controls and scheduling approval before
execution. Use the same slim release settings (Rust 1.100.1, locked offline, no LTO, 16 codegen units),
fresh clusters and one monotonic host clock. Keep diagnostics out of the landing. No substitute starts,
outlier removal or changed limits. A failed assertion or measured miss blocks acceptance. Incomplete
coverage, dropped events, ambiguous links, incomplete runs or unmatched work give no verdict and block
acceptance. Use ordinary medians and nearest-rank p95.

Every lane retains all submissions, conflicts, errors, overlap, retries, plans, leaders, holders,
membership, segment counts and terminal outcomes. Link query, reservation, ordinal, attempt, holder and
peer. Never subtract overlapping drains from caller time. The old reader assumes the last join precedes
return and applies only to RED. Exclude transport retransmission from application bytes. Never infer a
copy from an ACK count or a subsequent read. Missing or ambiguous evidence blocks acceptance in every lane.

**Recording in lanes 1–3.** Use the event journal. Separate majority, holder return, transfer, abort,
peer completion and reap. Account for every remaining send through completion, timeout or cancellation.
Record per node the high water of actual and charged sends, request bytes, results, live sets and process
RSS, plus cancellation cause, destructor completion and zero balances at shutdown. Record ACK counts,
extra verifications, fence attempts, ordinary and late Complete, fetch count, row bytes by route and
repeated application payload bytes by child and destination.

**Recording in lane 4, A/A and A/B.** The D7 recording packet `663457d6cbd7467efc516e53ad2986803732cbe741e4653cdecca91c6e72b426` keeps the full specification in README.md.
Require zero final balances, peer peaks below 128, charged peak below 256, bytes below 64 MiB, `cap` zero,
and zero fetches and repeated bytes. Prove original copies by the before-read three-member census, never a count.
Both arms use that same contract through warm-up and clean shutdown; calibration does not change the limits.

**1. Down.** Repeat d2's two serial starts of
`nilket-e2e/tests/update_conflicts_support/leadership.rs::all_increments_are_conserved_during_failover`,
victim 1 then 2 at the same paired kill point. Keep overlap proof, signal, survivor checks, goal,
resolution, ledger, rejoin and conservation. Score all successes in turns strictly after the kill turn
before rejoin. Require per victim at least ten UPDATE and five 1,024-row INSERT successes. Use the
same limits even if segments merge. Require a missing non-holder on every scored plan. Record any
dead holder, never silently filter one. Require no timeouts after the kill turn, no lost increments,
no capacity cancellations in these two light starts and both tests passing. Report kill-turn stalls
separately as DC-381.

| For each victim and for the load lane separately | Median at most | p95 at most |
| --- | ---: | ---: |
| UPDATE | 0.50 s | 1.00 s |
| INSERT VALUES | 0.75 s | 1.50 s |
| UPDATE fence, whole call | 0.10 s | 0.25 s |
| Child majority to holder return | 0.10 s | 0.20 s |

**2. Down under load.** One additional fresh cluster. Stop node 3, wait for surviving authority, then
offer 32 independent single-child INSERTs/s to **one surviving holder** for 30 seconds (960 unique
keys selected by range on a separate table). Also offer one UPDATE and one wide INSERT per second
on the fixture table. Use an open schedule and enough independent clients. Measure caller latency from scheduled
time, including queueing. Keep the intrinsic fence and holder spans.
Require every submission accepted, exact results and rejoin. Apply the table above to UPDATE,
small and wide INSERTs separately. Verify actual plans and at least 30 majority returns/s on the
same holder for the small writes over the counted interval.
Never average over holders. This exceeds 128/5 even without the wide writes.

For this lane only, force silence at the missing destination with a diagnostic wait inside the original
Replicate timeout by holding that attempt pending from its first poll. Keep every attempt charged and cancellable
with real row buffers, task, deadline and handoff. At 32/s a five-second window offers 160. Require
observed saturation, capacity cancellation, successful statements during saturation, slot reuse and
no caller waiting out a peer deadline. Publish latency separately for calls that hit capacity, subject
to the same limits. Show memory high water and exact balances, missing-copy recovery and repeated
bytes. The first two failure lanes still test the real transport.

**3. Slow but alive.** Two fresh healthy starts. Delay every Replicate to node 3 by 100 ms in one,
300 ms in the other, after frame receipt before admission. Leave other RPCs, Raft and ACKs alone.
Use 60 unique single-child writes per start at five/s with a different node holding the range. Observe
the actual delay, decision at the stripe and ordinary or late persistence. Require every write accepted,
at least 50 late Accepted arrivals per start, majority-to-return p95 at most 25 ms and every return
before its delayed peer answers. Require all three verified Complete events by two seconds after
each acceptance, with zero capacity cancellations, zero TABLE_CHILD_FETCH requests and zero
repeated row bytes. Count local reuse of the original payload separately. No reader, verification
query or restart may fill the gap. Leave certification running and count its fetches too. Check exact
rows only after observing the copies.

**4. Healthy cost and calibration.** A is the landed DC-378 parent (ADR 0182), B adds only this change. Use equivalent
hooks, identical topology, matched placement and occupied counts, same setup, alternating paired
statements and fresh identities. No kill or delay. Ten warm-up turns then N counted turns per start.
Keep warm-up outcomes. Require at least N successful UPDATEs and floor(5N/12) successful
wide INSERTs per start. Measure successful caller medians and p95 and direct accepted operations per
second by kind over the entire counted loop including conflicts. For each statistic and kind take the
median of three paired ratios. Publish every pair and raw count.

| Ratio of second arm to reference | Limit |
| --- | ---: |
| Median latency | at most 1.05 |
| p95 latency | at most 1.10 |
| Accepted throughput | at least 0.95 |

Before any A/B starts run three **A/A** pairs on the same reader at N = 60. Require the limits in
both directions for each statistic and kind, using the same three-pair median. On a complete calibration
outside tolerance increase N to 240, then 960. Use three fresh A/A pairs at each size. Keep all attempts. Only the first passing N is used for comparison. If 960 fails,
stop with no verdict for a larger sample plan. Never widen the limits or increase N after seeing B.
Inject just-over-limit synthetic changes into reader controls for each statistic to prove rejection.
Calibration checks repeatability on this host, without a statistical power claim.

Run three fresh comparison pairs in order AB, BA, AB and orient each ratio B/A. Require the limits
above. In all healthy pairs including warm-up require ledger agreement, no timeouts, unknown outcomes
or saturation and every Accepted child complete on all three members from the original delivery,
with zero missing-copy fetches or repeated row bytes. Count a late local completion as original delivery.
Do not accept a successful repairing read as proof of this condition.

## Consequences

An available majority can advance the next child immediately. A slow third member can use the rows it
already receives. Under pressure a surplus attempt can end early and a missing copy can require later
repair. A silent first fence target costs one hedge delay when the second is prompt. This plan makes
no readiness, whole-write, DC-339 or DC-381 claim and authorizes no build or landing.
