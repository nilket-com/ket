# ADR 0146: snapshot catch-up fixtures and the lapse control hold under load

The loaded S1f gate on released main `134c0a49fadf` stopped at 5,470 of 5,475 passes. Receipt `e75759275ec5` records five failures in `parent_decisions_cluster_tests`. The paired A/B `d5f3df190574` found them all 0/20 on `d6d62d39c4cf` and `134c0a49fadf` in isolation. This plan hardens two snapshot fixtures implicated by the gate and the fresh-write lease control. A third snapshot-only fixture shares their pattern. The actual catch-up routes in the RED runs are unknown. Of the two remaining failures, `retention_window::one_generation_excludes_a_dropped_table_and_omits_an_aged_row` recorded a pre/post leader mismatch; `retention_window::a_certified_lsm_job_counts_its_aged_elisions_only` recorded insufficient quorum, and its cause is open. Both are outside this plan.

## Snapshot-only catch-up needs every possible source purged

Three fixtures stop a member, take a snapshot through index `at` on the leader, purge the leader's log through `at`, and require the reopened member to catch up by installing that snapshot:

- `control_only::a_control_only_member_installs_applies_snapshots_and_replays_without_a_slab_manager` (control_only.rs:238)
- `retention_window::a_member_installed_with_another_window_neither_serves_nor_signs` (retention_window.rs:757)
- `retention_window::a_settled_receipt_survives_log_replay_and_snapshot_install` (retention_window.rs:3487)

Each one purges only the leader. The surviving follower keeps its log, so after a leadership change it can bring the member up to date by `AppendEntries` alone. `a_member_installed_with_another_window_neither_serves_nor_signs` also reopens the member without waiting for the purge it triggered. `Trigger::purge_log` is asynchronous, and the other two sites already wait for `purged >= at`. In r2, `control_only` passed `until_same_state` and then failed its snapshot-index assertion. `a_member_installed_with_another_window` waited out its 60-second `BOUND` for a snapshot. Neither trace records which node supplied the catch-up, so the route in either failure is unknown. The synchronization gap in `a_member_installed_with_another_window` is demonstrated.

Add one shared helper that establishes the observable precondition before the member reopens. For every live voter that could become leader and supply the missing entries, the helper performs these steps in order:

1. observe `last_applied >= at` in that node's metrics before triggering its snapshot. `at` is read from the leader, so a follower may still lag, and a snapshot triggered earlier would end below `at`;
2. trigger the snapshot and observe a snapshot through at least `at` in that node's metrics;
3. trigger the purge through `at` and observe `purged >= at` in that node's metrics.

All three sites call the helper in place of their leader-only snapshot and purge. Every observation shares one absolute deadline within the existing `BOUND`. An expired wait names the node and the missing condition. Keep each site's receiver-side assertion that the member's own snapshot index reaches `at`. With no unpurged source left, a member that caught up without installing the snapshot would indicate a real defect, so that assertion must stay.

## The lapse control renews only after the old identity is adjudicated

`verifier_lease_gap_controls_tests::verifier_diagnoses_the_lapse_that_closes_the_original_reservation` stops the lease manager. In the closing arm it relies on one `manual_grant`, which calls `refresh_leases_once(.., 6_000)`. That single 6-second lease has to cover the old identity's resume, its Resolve, its terminal refusal, the verifier-copy check, the lease-clock wait and the fresh 4,096-row write. In r2 the grant fell between 1796724427741 and about 1796724427748. The fresh write started at about 1796724431413, took 2.800933019 s, and was refused with `LeaseMissing` (`refusal: Some(8)`) about 6.47 s after the grant. Finalize then applied `PendingEvidence` with one ack, and `write_after_reserve_gap` returned `WRITE_STALLED` as an unhandled stall.

Keep the deliberate lapse, the `ResumeAuthorityEnded` stall site, the `LineageClosed` terminal refusal with `KNOWN_NOT_COMMITTED`, the absent verifier copy and the distinct-reservation assertion. After the old identity is adjudicated, call `manual_grant` again. If the earlier grant has already expired, this installs a new generation with a higher floor. So re-read `applied_test_lease` and wait for the lease clock to pass the new `floor + 1`, as `verifier_frames_tests.rs:709–715` does. Then assert that the applied lease covers the fresh write's start, and only after that issue the fresh positive control. This is a local change: no global timing value, TTL or retry budget changes.

Audit the other `manual_grant` callers, `verifier_frames_tests.rs:690` and `:709`, for the same pattern: a fixed 6-second lease covering work after a deliberate lapse. The audit is reported with the implementation. A caller found exposed is fixed the same way within this ADR only if its fix is the same local re-grant. Any other fix needs its own plan.

## Deterministic controls

- **RED, catch-up source.** On the plan parent plus the test seam, run a snapshot-only fixture. After the leader-only purge, force leadership to the unpurged follower before reopening the member, using the cluster's leadership-transfer control if one exists, otherwise a cfg(test) seam named in the implementation review. Credit RED only when the member reaches `until_same_state` while its snapshot index stays below `at`.
- **GREEN, catch-up source.** Run the same forced transfer after the helper. Require that the member installs a snapshot through `at` and that no live voter retains entries at or below `at`.
- **RED, purge race.** Using a cfg(test) hold on purge application at the leader, reopen the member before `purged >= at` in `a_member_installed_with_another_window`. Credit RED only when the member catches up with no snapshot through `at` before the hold is released.
- **GREEN, purge race.** Under the same hold, the helper must not reopen the member until every source reports `purged >= at`.
- **RED, lapse budget.** On the plan parent, hold the lease clock past the single grant's expiry before the fresh write. Credit RED only on `LeaseMissing` for the fresh identity, finalize `PendingEvidence`, and `WRITE_STALLED`.
- **GREEN, lapse budget.** With the re-grant after adjudication, the same hold yields `OK` for the fresh identity, and the old identity's terminal assertions still pass.
- The seams named here (leadership transfer, the purge hold and the lease-clock hold) are cfg(test) only. Each is specified and reviewed with the implementation before any RED run, and none changes production paths.
- New test cases live in `tests.rs` modules.

## Evidence and landing

Approve this plan before authoring the RED tests and GREEN implementation. Qualify with fmt, the fixed Clippy oracle, the complete architecture checks on the literal plan and implementation, the exact RED and GREEN controls, and at least five focused loaded rounds on slim. Those rounds cover the three snapshot-only fixtures, the lapse control's both arms, any re-granted `manual_grant` caller, and the new controls. Preserve each lane's first outcome.

Keep `e75759275ec5` sealed as the spent main S1f result and `d5f3df190574` as the unresolved A/B. The leader-stability contract for clock steps (ADR 0110) is outside this plan. Stack Product CI, publication and the next loaded S1f gate on main have separate votes.

## Post-gate amendment to the lapse control

The following approved amendment governs the fresh-write phase and its qualification.

Evidence. Stack 11f4c7af, receipt 79eea4fc1d46, is RED. The fresh write took 7.786 s to report its stall. Its holder returned LeaseMissing; finalize returned PendingEvidence. The exact lease window at the holder check was not captured.

Scope. In classify_dense_lease_lapse(false, _) keep renewal and decision maintenance stopped through deliberate expiry, adjudication, terminal replay and no-copy assertions. Resume production lease renewal for the fresh identity in BOTH closing variants. Only false,true deliberately expires the pre-adjudicated grant and holds the fresh identity across a second expiry. The true,false same-generation resume arm keeps its existing schedule and assertions. Keep 4,096 rows, four frames, distinct reservations, verifier counts and allowance checks.

Timing and ownership. At 11f4c7af, verifier_frames_tests.rs:143 uses store_with without timing overrides; one_voter.rs:13 selects dev config. crates/wendelon/src/node.rs:800 and :1897 supply a 3,000 ms TTL; :1934 derives a 1,000 ms interval. Bootstrap at :3796 supplies both to the manager. network/data_server.rs:6586 seeds immediately, then schedules the next timer from pass completion; epoch changes can also wake it. The nominal interval leaves 2,000 ms of the TTL before accounting for issuance-to-completion delay and scheduling. The fixture assumes at least one same-generation refresh can complete before expiry under this load; show this from applied evidence. The 6,000 ms manual grants used to construct the original lapse are a separate fixture setting.

Fresh phase. Start the normal manager with the fixture's actual ring, clock, epoch receiver and validated configuration. Use its applied grants to establish readiness. A 3,000 ms seed may initially be refused if it would shorten a still-live 6,000 ms grant; wait boundedly for an applied grant covering admission past the current lineage floor, and for evidence of a manager-issued extension or regrant. Read back generation and floor. Install the manager as an owned task; ensure cleanup through fixture teardown and unwinding. Keep decision maintenance stopped. Avoid any unbounded wait or TTL increase.

Control. RED is the failing 11f4c7af implementation plus the amendment plan and control-only delta, without the manager restart. Keep its existing final manual regrant so it reaches fresh reservation. GREEN includes the same observer and hold plus the restart. Reuse pause_coordinator_for_test(PauseStage::AfterReserve), child_writes.rs:2302 and coordinator.rs:965–968; arm it anew for the fresh identity after the original write has finished. No production pause hook is proposed. Record the reserved identity, lineage and descriptor. In both trees hold past that descriptor's expiry. On GREEN require a same-generation extension issued while the previous lease was live, with a current lease covering release. Credit RED only for the exact fresh identity with expired holder evidence, LeaseMissing, WRITE_STALLED and finalize PendingEvidence. GREEN must commit that same reservation and satisfy the original frame and verifier assertions. Setup timeout or an incidental refusal is a separate outcome.

Diagnostics. Print keyed, timestamped stderr records for applied floor, grant start/expiry and generation, reservation, fresh-write start, renewal observations, release and completion. Capture each relevant applied renewal rather than claiming a poll saw every pass. At holder check record the clock, classification and matching lease expiry, using aligned holder evidence for refusals. If success-path holder timing or renewal tracing needs instrumentation, specify the test-only observation site and its coverage in source review before build. Use the records to compute expiry minus floor+1 and the actual admission-to-holder margin.

Loaded smoke. One concurrent wave on the GREEN binary: 12 isolated instances of the named expiry-before-fresh test, one execution per process, private temp directories, all within the single shared S1f CPU/memory quota on CPUs 0–11 with eight yes workers on 0–7. Prebuild once. Verify all 12 test lifetimes overlapped and worker coverage spanned the wave. A shortfall is an invalid load setup. Require all 12 exact results PASS with fresh-identity commit and renewal evidence, no aborts or retries; preserve all logs on failure. This targets LeaseMissing at finalize under concurrent dense writes. It samples contention without claiming to reproduce the full gate's workload mix.

Sequence. Review the plan and control delta, build both trees, run one unloaded RED/GREEN pair, then vote on the focused loaded smoke. Only after successful qualification propose the signed combined revision and a fresh full S1f packet. Stack r2 is spent.

### Source election after gate r4

Gate r4 (receipt `bbcc15d5766e`) timed out waiting for both survivors to observe the requested source. The receipt contains no vote history. OpenRaft 0.9.24 starts a new term on an explicit election trigger, even if the requester is already a candidate. A grant for the earlier term can no longer elect it.

Poll the requested core's role and vote. Request an election at most once per observed follower vote. A candidate relies on Raft's election timer for failed rounds. Retain the existing deadline, survivor agreement, marker and snapshot-install checks. Record survivor views on deadline.

In a two-survivor control, disable automatic elections on both members and block their route in both directions. Observe a failed vote RPC to the live peer for the exact candidate vote. Drive the fixture poll once, then read the core state behind a barrier. RED requires the poll to advance the same candidate's term. GREEN requires the vote to remain identical. Heal the route and enable automatic elections on the source alone; without another fixture nudge, both survivors must observe the source's later committed vote. The test holds no vote RPC across controller work. It does not establish the cause of the historical timeout.

### Order original lease admission in all three dense lapse controls

The r5 reservation landed 1,017 ms past the applied six-second grant. Reserve checks claim lineage and floor and records replicated time. Holder admission checks live lease authority. All three callers of `classify_dense_lease_lapse` need a reservation inside the original grant, regardless of time spent hashing. A grant at `VerifierBeforeReserve` could change the generation or floor after the claim is signed. The existing lineage-gap control exercises the resulting refusal.

Hold the one-voter fixture wall clock before manual grant. Read the applied floor and step above it inside the original descriptor. In the same-generation arm, issue the twelve-second renewal inside that window, observe its held apply after Reserve, then move past the original expiry before releasing children. Release the held renewal only after holder refusal. In the other two arms, move past expiry after observing Reserve and before releasing children. Restore advancing time after the original write, before resume, adjudication or fresh-write measurement.

Clock audit (source paths relative to src):

- node.rs selects the configured TestTime clock and passes the node clock to the drift monitor. consensus/monitor.rs reads it for drift and requires two peer samples. This fixture starts one voter.
- verifier_frames_tests.rs passes node.clock to refresh_leases_once. network/data_server/lease_batch.rs samples the injected clock. network/decision_proposals.rs uses decision_clock_now to stamp Reserve. consensus/decisions.rs records the maximum of that stamp and replicated decision time.
- network/data_server/child_writes.rs samples the server clock for the traced holder lease read. wait_for_lease_clock polls node.clock. Each wall-time threshold inside the hold is advanced explicitly. Raft timers, the pre-Reserve sleep and operation deadlines run on monotonic time.

Delay the signed claim in the expiry-before-fresh control by the applied TTL plus one millisecond on both trees. Credit RED only for the original reservation stamped at or past its applied expiry. GREEN requires an in-window original reservation, an expired-holder refusal and the existing successful fresh-write evidence with a covering renewal chain. Verify the same-generation and closing sibling outcomes on GREEN, then run twelve loaded instances of each of the three controls before the combined gate.
