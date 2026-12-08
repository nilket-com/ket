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
