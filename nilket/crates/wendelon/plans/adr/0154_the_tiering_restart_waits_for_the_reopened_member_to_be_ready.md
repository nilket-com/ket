# ADR 0154. The tiering restart waits for the reopened member to be ready

## Status

Proposed. Wendelon test code only, on main 947e4c600241e986cf96ffa76ff75079977638e6.

## Evidence

ADR 0755 C1 run 1 on bf8c3d10 (receipt SHA256SUMS 6b8f4b908584eac140dd0fbd95b823b6886df6c6f65827e52550be6d29053a81)
failed only at tests/three_node_workflow.rs:854. Node 1, initially leader, reclaimed slab 0,
and all three answered after tiering. After a graceful restart the lookup reported WouldBlock
with UnresolvedOpIntent. We do not know the role at that read, which intent set the bit,
whether the intent still existed or whether the node would have recovered. The workflow
passed in ADR 0754 run 1. The only Wendelon file changed by C1 belongs to another test binary.

The workflow checks the incarnation and waits for agreement on a leader. Neither proves local
recovery. SlabManager::lookup (src/storage/manager.rs:3537) calls require_tier_read_scope
(manager/tier_authority.rs:2280). That check can pass with unresolved_op_fence set. If it
fails, the refusal selector (:1970) checks the owner fence first, then this bit, ahead of
integrity and several other reasons. The message identifies the bit at selection time.
It cannot identify which scope check failed. Retrying the string until lookup succeeds
would leave the recovery premise unproved.

The open check (manager/open.rs:1346 and manager/op_hooks.rs:85-170) sets the bit for any
op_needs_receipt row. These include submittable Tier or Retire and RunDropped, PurgeAuthorized
or Purged progress. Clearing needs a fresh load without such rows. This allows other rows.
The driver sleeps before its first pass (op_driver.rs:220, default 500 ms in sweeper.rs:144).
A follower allowed to offload can finish first publications. A leader-only operation may
require its owner to lead. Another node leading does not guarantee that owner's local recovery.
See ADR 0725 and the orderly GC close test in src/node/parent_decisions_cluster_tests.rs:5662.

## Which operations can survive the stop

Finding a reclaimed payload file absent is no drain barrier. First tier constructs a
Tier with certified None, replaces None (src/storage/sweeper.rs:1580-1621, :538-563).
Apply installs the pointer and unlinks the released local file
(manager/tiered_io.rs:1935-1975). The caller hands off after submit returns
(sweeper.rs:620-645). The earlier unlink does not prove handoff. Neither does it
cover other slabs. This is a first publication per consensus/owner_ops.rs:223-229.
Under ADR 0725 a following owner may recover these tickets
(storage/manager/op_recovery.rs:1710-1745, storage/op_driver.rs:29-44, :167-193).
Local unlink on first tier does not itself create a GC removal.

The original fixture also starts maintenance. Its defaults alone do not exclude
leader-only work. A pre-stop Ready snapshot would miss newly allocated operations
and checking for an empty queue with producers running would race shutdown.
For this test establish the following producer bounds from fresh store creation
until after the tiering restart checks, on every member regardless of role.

- Tier replacements or Retire. Pause the LSM service before spawn (node.rs:3750-3758,
  storage/lsm_worker.rs:196-206). This excludes its certified tier and compaction
  calls (node.rs:5423-5460). Set max_plaintext_rewrites_per_pass and
  max_dek_rewraps_per_pass to zero for this phase (sweeper.rs:1714-1722, :1962-1970).
  The supersession backfill needs Untracked (:2898-2911, :2953-2982). These fresh
  pointers carry None or Earliest from the first publication (:1594,
  storage/manager.rs:3211-3237). There are no legacy pointers. Retention rewrite
  and retirement are skipped (:2261-2281, storage/retention.rs:80-85). Dev starts
  with MVCC retention disabled (node.rs:846), and this fixture creates a single
  table with no fixed window (tests/three_node_workflow.rs:347-359, :1024-1049).
  No migration, tombstone, drop, administrative rewrite or key rotation is issued.
- RunDropped, PurgeAuthorized or Purged progress, reserved or submittable. The GC
  worker still runs. Its plan selects Retired and DeletePending runs and skips Live
  (storage/lsm_worker.rs:482-503). Fresh stores, inserts only and no compaction
  install leave it no retired inputs (storage/manager/lsm_driver.rs:810, :1072).
  No old disposal is imported. Therefore no such removal is started.
- This leaves first publications, including on slabs other than the row's. The
  classification is for the constrained fixture only. It does not identify the
  failed run's ticket or guarantee progress through an unrelated product failure.

## Why a follower can make progress

The startup bit is only one readiness check. A follower also reports AwaitingLeadership
(manager/tier_authority.rs:2384-2405) when its driver sees a reserved operation or a
submittable command other than a first publication. Without permission to offload,
any outstanding intent suffices (storage/op_driver.rs:29-44).

- **Reserved operations.** First tier allocates exactly one command with no linked
  install (storage/sweeper.rs:538-563). Allocation writes offset zero as MayBeSubmitted
  and only subsequent offsets as Reserved (storage/index/op_state.rs:1849-1859,
  :2029-2040). That single ticket is Submittable. Even concurrent first publications
  allocate independent one-command spans. The multi-command install and GC mark paths
  (manager/lsm_driver.rs:1598-1610, :4763) have no inputs under the producer bounds above.
- **Reserved output slab IDs.** drive_reserved_ids (manager/reservations.rs:243-280)
  reads a separate durable set. Allocation through reserve_slab_ids (:107-169) and
  its exposed variants (:196-213) serves LSM outputs (manager/lsm_driver.rs:1152,
  :3729, :3764) and maintenance replacements (manager/compaction.rs:972, :1400).
  Neither ordinary appends nor first tier request these output reservations.
  Fresh stores have no inherited jobs. Compaction is paused and there is no recluster,
  tombstone, table drop or retention work to create a replacement. Thus no dead
  reservation can initiate a burn or abandoned-output cleanup here. In particular
  the latter's Claim/Complete pair, which reserves Complete, requires an exposed
  abandoned output (storage/index/op_state.rs:1443-1474, :745-770).
- **Follower routing.** The workflow selects ParentDecisions (three_node_workflow.rs:
  184-185, node.rs:1252-1255). On successful bootstrap, including reopen, node.rs:
  3177-3232 and :3255-3257 supply both DecisionProposals and a signer to the data
  server. Thus owner_authority() (network/data_server/child_writes.rs:2180-2187)
  supplies the owner channel to RaftCommitter, the actual OpDriver committer
  (node.rs:3721-3726, :3772-3778). Its may_offload override (storage/sweeper.rs:
  1034-1045) permits a follower when the channel knows a leader.
  DecisionProposals::leader_known (network/decision_proposals.rs:2887) reads
  metrics.current_leader.is_some() on the same Raft handle as current_leader()
  (pinned openraft 0.9.24, src/raft/mod.rs:531-533). The workflow observes Some
  for the reopened node while checking agreement before the gate
  (three_node_workflow.rs:469-491, :1082-1087). This is a sample, not a lease.
  A new election can intervene. An earlier AwaitingLeadership can also persist
  until a later driver pass. Each pass checks again and a permitted follower
  with first publications alone resets that reason and enters drive_offload_once
  (storage/op_driver.rs:29-44, :165-193, :220-230). Recovery still needs working
  routing, registration and local application within the original bound.
- The real follower restart control below also uses ParentDecisions and
  bootstrap_with_provider (node/parent_decisions_cluster_tests.rs:57, :116-158,
  its offload.rs:241-262, :695-736). It exercises recovery while following.
  Its 200 ms driver interval differs from the workflow's 500 ms. It proves no
  deadline guarantee for the workflow.

## Decision

0. Isolate only the tiering restart workflow in formed_cluster. Select the three
   settings above on the initial bootstrap configs of all three members and on
   the tiering member's first reopen. No live pause after admission. Keep the original
   configs for subsequent restarts. The worker-stack caller of formed_cluster and the
   separate placement fixture keep their existing settings. Immediately before stop,
   and after the tiering restart's exact-set check, require every live member's
   handles.lsm_compaction_control to report is_paused() and admitted_ticks() == 0
   (storage/lsm_worker.rs:128-144). Assert the effective bootstrap knobs before use.
   Then resume compaction on all live nodes and verify the controls resumed before
   the next restart. Sweep rewrite limits are bootstrap settings and remain zero
   on those instances until each next restarts. No change to the first-tier scan,
   op driver, GC, writes, row placement, role choice, object checks or failover.
   This deliberately excludes concurrent compaction during the first restart.
   Keep the separate real leader-only recovery controls below.

1. In the shared tiering restart only, after the same incarnation check and wait_for_leader
   and before wait_while_the_reopened_slab_is_fenced, require a fresh, positive
   node.readiness_reporter().snapshot().await.is_ready() for the reopened node. Use the node
   selected by tiered.node_id. Keep the existing bootstrap and other restart phases unchanged.
   NodeReadinessView::snapshot (src/node.rs:4200-4211) includes the slab readiness reason
   via data_server/observation.rs:17. An earlier degraded reason or AwaitingLeadership can
   mask UnresolvedOpIntent but still prevents readiness. ReadinessSnapshot::is_ready
   (metrics/observability.rs:561) also requires zero audit lag and no control retention
   violation. This is the same predicate as bootstrap (three_node_workflow.rs:409-424).
   Report an audit or retention failure separately from unresolved operations. A positive observation establishes readiness at that sample only.
2. Poll with the existing 50 ms readiness cadence and the original absolute polls_end.
   Check time and absence of the local payload before and after every sample and on wake.
   Bound each in-flight sample with timeout_at and reject even an immediately returned
   Ready at or beyond the deadline. Bound sleep by the same deadline. Check again before
   the first strict lookup. Do not grant a new budget. Preserve the Fenced-only predicate,
   local absence checks and backoff of the existing lookup loop. No new retry for lookup
   errors. Preserve the subsequent object, served-row, exact-set and failover assertions
   in order. Log the node, elapsed time and changes of degraded reason (including the first
   observation and Ready), lag and retention state. A timeout reports the last observation
   or that no snapshot completed. A file returning at any check fails immediately.
3. No forced election in the workflow. An owner that cannot reach readiness within the
   bound fails. Preserve its evidence for a product investigation. No broader retry,
   service changes, special treatment of an error string or change to the CI judge.

## Controls and qualification

Use complementary controls. The library's test-only storage hooks are unavailable to an
integration test. Record which evidence each control supplies.

- Isolation control. Check that the workflow bootstrap transform leaves the original
  config intact for normal starts, selects the paused service and both zero limits
  for the isolated starts and rejects a live or previously admitted service before
  stop. Assert the live checks and resume in both ordinary workflow runs.
- Real manager, held recovery. Extend the existing sweeper offload test
  a_lost_applied_answer_resolves_to_its_record_and_keeps_its_live_object at the existing
  simulated reopen fence, before drive_once. Require a successful lookup returning the
  expected row location with UnresolvedOpIntent witnessed on both sides, no driver pass in
  between. Then retain the real follower pass, empty intent set, readiness clearance,
  exact object and read checks. This uses the existing test hook, not an actual restart.
- Gate control in three_node_workflow. Exercise the same wait and continuation used in
  the workflow with scripted observations and a counted strict lookup that would return
  Ok(Some(expected)). Hold readiness false with UnresolvedOpIntent while lookup could
  succeed. RED bypasses only the new gate and must fail at a named early-lookup assertion.
  GREEN observes no lookup before Ready, then one successful continuation. Exercise a
  transition via AwaitingLeadership and an unrelated degraded reason. Use paused Tokio
  time and synchronization, with bounded waits. Persistent unready, a hung sample, a late
  Ready and a returning local payload must each fail for the intended reason with zero
  lookup credit. Keep synthetic evidence separate from the live bit witness.
- Real restart. Require a_restarted_follower_completes_the_offload_committed_while_it_was_down
  to pass with the reopened owner following, its intent drained and the row checks intact.
  For leader-only work require both
  a_leader_only_intent_keeps_a_follower_unready_after_its_first_publication_resolves and
  an_orderly_close_with_the_leaders_gc_held_after_a_certified_lsm_step_reopens_and_recovers.
  The latter observes the interrupted removal as follower, elects that owner, then checks
  recovery and exact reads. The election is confined to that existing control. Do not
  require an indefinitely following owner to finish leader-only work.
- Require both non-ignored three_nodes_keep_every_acknowledged_row workflows including
  the original failing ID. Keep the external RustFS variant ignored in ordinary CI.
  Run the scoped RED control, GREEN controls, formatting, Clippy comparison, architecture
  guards and affected Product CI lane with no allowlist under a separately reviewed packet.
  Stop on unexplained failure. No C1 rerun or publication is authorized here.
