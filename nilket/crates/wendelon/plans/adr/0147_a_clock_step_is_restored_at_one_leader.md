# ADR 0147: a clock step is restored at one leader

The loaded S1f gate on released main `134c0a49fadf` (receipt `e75759275ec5`) failed `retention_window::one_generation_excludes_a_dropped_table_and_omits_an_aged_row` in clock step 8: `leadership moved from 41 to 42`. ADR 0146 covers three other failures. `retention_window::a_certified_lsm_job_counts_its_aged_elisions_only` recorded a directed sample that was Indeterminate twice. Only {41} responded, which is not enough for a quorum, and no term change was recorded. It remains unclassified and outside this plan. This plan settles the ADR 0110 D3 leader contract that the advancer's judgment enforces. It does not change the step, its predicates or its deadline.

## The contract today

ADR 0110 D3 step 5 lists the restoration predicates and does not mention leadership. The advancer's module doc adds "all observed together at the same leader". `judge()` (time_advance.rs:256) fails whenever `post.leader != pre.leader`. It compares slots only. A re-election to another slot fails the step at its deadline. If leadership returns to the original slot, the check passes, and the term change in between goes unnoticed. Meanwhile the judgment loop reads the post-step view, the applied log entries and the clock samples from the leader slot the step selected. It sets only `post.leader` from `cluster.leader()`, and the generation scan reads the same original slot. In #12's step 8, the predicates were therefore judged on slot 41's data while 42 led. Whether 42 would have supplied a coherent restoration before the deadline is unknown.

## One coherent observation at one leader

Restoration requires every D3 step 5 predicate, verbatim, to hold in one observation made at one leader:

- every other voter's FRESH sample is `≥ W`, with at least ⌊n/2⌋ such samples, and `clock_gate` is Ok;
- the applied decision clock is `≥ W`;
- for every live Full lease, an applied renewal witness: an `AcquireLeases` entry past the original pre-step index, with leader stamp `≥ W`, the same tenure, continuing the lease, equal to the applied lease, expiring past `W + margin`;
- no Full lineage changed;
- the latch is empty, and every Full maintenance owner is running.

**The observation's identity.** An observation belongs to one triple: (leader slot, Raft instance, term), with that node reporting itself leader. The judgment reads that triple immediately before and after reading its inputs. Its inputs are the post-step view, the applied log entries from the original pre-step index, the clock samples, `leader_now_ms`, and the generation-scan entries. All of them are read from that node. If the triple differs between the two reads, or the node stops reporting itself leader, the observation is invalid. A new term at the same slot also invalidates it. An invalid observation is discarded whole: it neither passes nor fails a predicate, and the generation-scan cursor does not advance. Applied-state witnesses (renewals, decision-clock entries) carry over only by being re-read from the new leader's applied history. A judgment never combines inputs from two triples.

**A transition.** When a step detects that the triple has changed, at selection, during the wake or during judgment, it re-runs only the wake (D3 step 4) at the new triple. It keeps the original target W, the pre-step applied index, the pre-step tenures and the step's one absolute deadline. The deadline is not extended, and the lease slack still bounds it. The wake recomputes the follower set as the Full voters other than the new leader. It requests a directed sample from each follower that lacks a fresh post-step sample at the new leader, then fresh maintenance tickets, then lease tickets. A Full lineage change remains a failure. Owner-less voters stay governed by the existing fresh-sample rule (`remote ≥ W`).

**Directed samples (DC-297).** The single retry stays inside an unchanged triple. A triple change detected during a `directed_sample` invocation ends that invocation with a distinct transition result, not a failure. The step handles it as a transition. A transition never grants a retry for the triple that was left. The new triple's wake samples afresh under the same rule.

**Diagnostics.** Every transition is reported distinctly, even on a passing run, like the DC-297 retry report. Each report gives the old and new triples, the stage at which the change was seen (selection, wake, a named directed sample, or judgment), and the time remaining to the deadline. A failed step lists its transitions with the missing predicates of its last valid observation. If there was no valid observation, it says so.

The module doc is updated to state this contract. Production code, the D3 predicates, `W`, the step size, TTL, E, the skew bound, consensus timing and the authority rules are unchanged.

## Deterministic controls

- **RED, forced transfer (integration).** On the plan parent plus the test seam, force a transfer to a surviving Full follower after `W = advance(s)` and before the first judgment, using the real OpenRaft `trigger().elect()`. Credit RED only when that step fails with `leadership moved` naming the forced transfer as its only missing predicate. The same control on GREEN must restore at the new triple, report the transition, and keep the original W, baselines and deadline.
- **Negative, interrupted observation (integration).** The observation's reads are pinned to the selected node's handle, and a real transfer does not redirect them. Using a cfg(test) hook between two judgment input reads, force a real transfer while the observation is being read. GREEN must see the closing bracket fail and discard the observation. It must also show that no verdict was reached and the scan cursor did not move.
- **Negative, mixing across triples (unit).** Script two observations with different triples. The old one satisfies only one set of predicates and the new one only the complementary set. Together they would satisfy every predicate, but neither does alone. GREEN must credit neither, and the step stays unrestored. Optionally supply a new-triple observation that passes in full; the step then restores at that triple. If a timeout variant is tested, it requires expiry with no credited pass. Its credit does not depend on any passing observation's triple.
- **Same slot, new term.** Force a term change without a change of leader slot. GREEN must invalidate the old observation and re-run the wake.
- **Retry budget.** A transition during a DC-297 retry ends that invocation with a transition result and grants no further retry for the old triple.
- The forced-transfer and read-boundary hooks are cfg(test) only, specified and reviewed with the implementation before any RED run. New test cases live in `tests.rs` modules.

## Evidence and landing

Approve this plan before authoring the RED tests and GREEN implementation. Qualify with fmt, the fixed Clippy oracle, the complete architecture checks on the literal plan and implementation, the exact RED, negative and GREEN controls, and at least five focused loaded rounds on slim. The rounds cover #12, every other `advance_to` caller in `parent_decisions_cluster_tests`, and the new controls. Preserve each lane's first outcome, and report each transition diagnostic seen.

Keep `e75759275ec5` sealed. #2 stays unclassified. Its next failure in any lane is read against the new transition reports. Stall instrumentation is deferred until a question needs it. Stack Product CI, publication and the next loaded S1f gate on main have separate votes.
