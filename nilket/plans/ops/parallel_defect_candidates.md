# Parallel-only defect candidates

Status: open register. Policy: `nilket/plans/ops/test_parallelism.md` (section
4: a parallel-only failure is a defect candidate, never a flake, and never
fixed by serialization; section 7: each blocks only its own closure, ADR 0694).

Found 2026-10-20 on slim when cargo-cgroup's default moved to 1024 test
threads (CPUS 0-7, quota 800%, another session sharing CPUs 0-11). Every test
below passed when run alone by exact name (`-- --exact`, 5/5 for the lib tests
and 3/3 for the integration tests), so concurrency is the trigger. A
hypothesis below is unverified until a control confirms it.

Repro, lib (PD-01 to PD-09):

```bash
TMPDIR=$CARGO_TARGET_DIR/tmp CARGO_CGROUP_CPUS=0-7 CARGO_CGROUP_CPU_QUOTA=800% \
  nilket/scripts/cargo-cgroup test --locked -p wendelon --lib --no-fail-fast
```

Repro, integration (PD-10 to PD-12): the same with `--test <binary>`.

Rates are failures out of full runs with the open-file limit fixed: two lib
runs (one with the memory and task caps lifted for measurement, one at the
final defaults) and four runs of each integration binary. A third, earlier lib run with a
1024 open-file soft limit failed 484 tests on EMFILE and is not counted.

| ID | Test | Rate | Symptom | Hypothesis (unverified) | Status |
|---|---|---|---|---|---|
| PD-01 | `storage::maintenance_policy::tests::three_deterministic_failures_quarantine_and_only_requeue_clears_it` | 2/2 | metric delta 6 or 9, expected 3 | asserts a delta on a process-global counter that concurrent tests also increment | `233760152`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-02 | `storage::manager::tests::a_compaction_tick_is_policed_and_its_success_is_recorded` | 2/2 | metric delta 3 or 6, expected 1 | same as PD-01 | `233760152`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-03 | `network::data_server::tests::table_write_seals_secondary_index_active_buffer_after_slab_rotation` | 2/2 | `[SlabId(0), SlabId(1)]`, expected `[SlabId(0)]` | none yet | `611dede80`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-04 | `consensus::raft_storage::recovery_tests::checkpoint_coordinator_flushes_on_timer` | 1/2 | checkpoint `None` after the timer | timer deadline under CPU contention | `7c7686ffa`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-05 | `storage::manager::tests::append_durable_coalesces_concurrent_fdatasyncs` | 1/2 | 2 fdatasyncs, expected 1 | the 20 ms group-commit window misses the second append under contention | `4b1866b23`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-06 | `network::data_server::tests::no_match_full_scan_progresses_per_examined_location` | 1/2 | `ReadStatus(17)`, expected `ReadStatus(1)` | none yet | `ab32e6e91`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-07 | `storage::mutation_visibility::root2::provisioning::tests::owner_log::a_forked_child_cannot_extend_a_dropped_owner_lock` | 1/2 | fork fails with `ENOMEM` | unverified; two competing hypotheses: (a) stack address space reserved by many test threads under heuristic overcommit; (b) a memory-cgroup charge failure at fork (the unit's MemoryMax/MemoryHigh, or the shared slice), which the kernel reports as ENOMEM | `d048ba810`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-08 | `network::data_server::tests::table_write_populates_building_secondary_index_active_buffer` | 1/2 | `NotFound` on a file | none yet | `611dede80` + `df86421f6`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-09 | `network::control_server::tests::maintenance_control_is_node_local_authenticated_and_durable_across_reopen` | 1/2 | `DataDirectoryBusy` on reopen | a forking lib test's child briefly holding the inherited flock (the F-OWN-1 fork window); needs a control | `0453d30e8`: implemented; exact focused receipt below; loaded/final adoption pending |
| PD-10 | `stream_finalization` (`stream_finalization_replays_after_floor_and_stays_ordered_under_write_load`) | 4/4 before oracle repair | replayed sequence differs | write-only expected list omitted other valid Finalize entries; historical unexpected entry identities not recovered | `dd936a775`: full committed-prefix oracle plus real heartbeat controls; focused stress passed, final candidate gate pending |
| PD-11 | `multinode_bootstrap` (binary) | 4/4 before scoped repair | join rejection, epoch wait timeout, or SIGABRT without result | completed self-JOIN retry after leader handoff reproduced separately | `e0edea2a0`: guarded completed-state replay; focused stress passed; incomplete epoch, replacement timeout and abort remain separate/open |
| PD-12 | `chaos::chaos_smoke_catalog` | 2/4 before fix | timed out waiting for leader 1 (current leader 2) | fixture assumed founding-node leadership | `e508e8a4d`: elected-leader fixture; focused stress passed, final candidate gate pending |
| PD-13 | `toron` `distributed_process_test` (binary) | 0/25 since | historically two concurrent tests parked every process in a futex wait that never returned | unexplained; the serial nextest group was removed so the binary keeps being tested, and ladder v5 stresses it | open |


## Additional candidates PD-14–19 (reconciled 2026-10-21)

These entries reconcile the implementation history with the original register.
A fix commit alone does not close a candidate: required concurrency receipts
and final stack acceptance remain pending. Source/evidence inventory:
`reviews/readiness-uring-snapshot-20261021/REPORT.md`.

| ID | Candidate / observed failure | Recorded context | Implementation / remaining evidence |
|---|---|---|---|
| PD-14 | `expired_table_outcome_keeps_warm_cache_replay_but_cold_replay_is_indeterminate`: premature EXPIRED | 1/5 full-lib runs at 1024 threads | `919f4170f`: maximum supported fixture TTL and deliberate hook-driven expiry; closure receipts pending |
| PD-15 | `full_scan_completes_far_beyond_the_former_lifetime_cap`: QUERY_STALLED | 1/1 loaded run at 24 threads | `ad3812629`: explicit scan-test stall budget and per-location progress assertions; product stall-default decision and closure evidence remain separate |
| PD-16 | `single_node_bootstrap_starts_background_tiering_when_l2_is_configured`: L1 file remains | 1/3 diagnostic full-lib runs at 1024 threads | `d73b8b651`: wait for actual unlink rather than earlier tier-pointer installation; closure receipts pending |
| PD-17 | `post_dispatch_expiry_resolves_and_replays_as_one_indeterminate_operation_after_restart`: KNOWN_NOT_COMMITTED instead of INDETERMINATE | 1/3 diagnostic full-lib runs at 1024 threads | `e434342c7`: hold append after dispatch through caller expiry; closure receipts pending |
| PD-18 | `shutdown_lease_node`: fixture shutdown timeout | Four simultaneous failures in one of nine full-lib runs at 1024 threads; five with additional disk load | `6abc3b464`: fixture hang detector above component shutdown budgets; closure receipts pending |
| PD-19 | Restart reports foreign WAL record / duplicate index | Exact failing test and measured rate not recovered; unknown | `28f4dbaf7` independently reproduces and repairs queued bare-fd reuse; connection to this restart failure is unconfirmed. The separate enter-error P1 below does not establish causality. Retained restart evidence and closure remain required. |

Existing-entry corrections from source history: PD-08 has both fixture-lifecycle
isolation (`611dede80`) and same-path sidecar publication (`df86421f6`) fixes.
PD-09's fork-window hypothesis was refuted by `0453d30e8` (5/5 immediate reopen
failures without fork); joined shutdown addresses retained ownership. PD-07's
`d048ba810` removes the fork mechanisms without identifying which kernel ENOMEM
cause occurred. These observations do not substitute for closure receipts.

Sidecar deletion/retirement ordering and orphan staging-file recovery now have
separate implementations and focused receipts below. Neither is closed by the
publication UUID or io_uring fixes alone; full adoption evidence remains pending.
See the snapshot report and `SIDECAR-STRIPE-ASSIGNMENT.md`.

The leader-replay test
`network::data_server::tests::fresh_leader_recovers_peer_witness_before_duplicate_write_replays`
passed in both lib runs at 1024 threads; it stays a candidate from earlier
reports, outside this register.

Closing an entry needs its fix commit and a stress result at the same
concurrency (nextest `--stress-count` and repeated in-process libtest runs),
recorded here.

## Additional P1: io_uring enter-error lifetime (2026-10-21)

Found in the independent review of fd-retention fix `28f4dbaf7`. The enter-error
path predates that fix: `submit_and_wait` errors called `drain_with_error`, which
returned or freed buffers before outstanding kernel requests had completed.
An `EINTR` while waiting is not cancellation or a CQE. This finding is separate
from the suspected PD-19 cause; neither review establishes PD-19 causality.

Implementation in `storage/io_uring.rs` and `storage/io_uring/lifetime.rs`:

- Retry `EINTR`, `EAGAIN` and `EBUSY`, reaping available CQEs and retaining all
  other requests, files, owners and permits.
- On a terminal enter error, stop admission and attempt bounded synchronous
  cancellation. Only a request's actual CQE authorizes releasing its resources;
  even a successful cancel-all return is not treated as a per-request proof.
- Without a CQE, retain the allocation, file, owner and permit until process
  exit, including on worker unwind. Wake the waiter with an error and no
  buffer. For unresolved writes, retained write permits prevent a false clean
  shutdown or LOCK release. The existing shutdown budget and process watchdog
  apply once shutdown begins; terminal ring failure does not initiate shutdown.
  Older kernels without synchronous cancellation take this same safe path.

Regression evidence: inject `EINTR` after submitting a real socket read while
its peer has supplied no bytes. The old handler returned `-EINTR` (red); the
fixed handler waits for the real read completion. Additional controls cover
resource-pressure errors, real cancellation, unsupported cancellation, a
successful cancellation return without a CQE, worker unwind, and a receiver
waker that panics while other kernel requests remain pending. The retention
controls use child processes so intentional quarantine does not leak resources
into the rest of the test suite; they do not serialize concurrent tests.

Status: implemented in the parallel-defects worktree; focused validation and
stress receipts accompany the review package. This does not close the v5
adoption gate or replace the pending full ladder and audit.

Local validation (CPU bounded; no added serial settings): all 12 io_uring
tests passed in each of 30 nextest stress iterations (360 executions), and
io_uring + file_ops + ownership passed 10 in-process runs at 1024 test threads
(28 per run, 280 executions). Architecture tests passed 180 + 42. Raw logs,
the patch and source hashes are retained in
`reviews/codex-uring-p1-fix-20261021-1/`. No ignored tests were added.

Independent Astra source review approved the scoped lifetime fix with no
must-fix correctness findings; its report is retained as `astra-review.json`
in the package above. Three optional coverage additions now assert known-CQE
reclamation without cancellation support, terminal EIO through the real worker
with queued requests and subsequent admission refusal, and explicit close
failure/no clean-shutdown record with a quarantined write permit. These tests
strengthen coverage; they do not change the production implementation.

Followup receipt: `reviews/codex-uring-p1-followup-20261021-1/review.json`
records 15 io_uring tests across 30 nextest iterations (450 executions), and
31 io_uring/file-operations/ownership tests across 10 in-process runs at 1024
threads (310 executions), all passing. These are retained focused receipts;
the full v5 ladder/audit and candidate closure remain pending.

PD-12 focused receipt (2026-10-21): signed fix `e508e8a4d`, reviewed chaos
source hash `c01703296d512c0729f550697bd9e805e437116435626e265c84615fd87869dd`.
The complete five-test chaos binary passed 30 nextest repetitions (150
executions) and 10 in-process repetitions at 1024 threads (50 executions).
Receipts: `reviews/readiness-chaos-focused-stress-20261021/summary.json`.
A new real-majority-failover control exercises nonfounder leadership; its
initial election-only setup failure is retained in the firstpass evidence.
This is focused concurrent evidence, not a full-suite loaded reproduction
or a completed v5 adoption gate. The signed enter-error P1 checkpoint is
`58eb2d68a`; neither commit establishes PD-19 causality.

PD-10 focused receipt (2026-10-21): signed test repair `dd936a775` leaves
product behavior unchanged. It injects real heartbeat finalizations before
replay and after subscription, derives all expected receipts from independent
raw committed entries through the final write, and compares the entire marker
vector with strict ordering and exactly-once write/heartbeat checks. Collection
has a count cap and correctness hang detectors. Both stream tests passed 30
nextest repetitions (60 executions) and 10 in-process repetitions at 1024
threads (20 executions). Receipts:
`reviews/readiness-pd10-focused-stress-20261021/summary.json`.

Sidecar ordering followup: signed `4b7a17ae0` orders delete and replaced-slab
retirement against same-key publication. A deterministic missing-guard RED
control reached unlink while publication was parked; the fresh GREEN executable
passed. All five publication tests passed 30 nextest repetitions (150 executions)
and 10 in-process repetitions at 1024 threads (50 executions); catalog and
architecture checks passed. Receipts:
`reviews/readiness-sidecar-focused-stress-20261021/summary.json`. A stale RED
artifact reused by the first GREEN attempt was rejected as invalid provenance;
package artifacts were invalidated and actual fresh GREEN execution verified.
The repair preserves restored stored-path behavior. Logical late resurrection,
blocking publication work after cancellation, and read/publication consistency
remain separate unresolved questions; this is ordering evidence only. Startup
orphan recovery has its own scoped implementation and receipt below.

PD-19 evidence recovery: the stopped bigfoot hunt has 40 historical runs at
intended source `df86421f6`, before both io_uring fixes. One retention reopen
reported a WAL checksum mismatch; the implicated segment was not retained.
This is not a current-source rate or causal proof. See
`reviews/readiness-focused-reviews-20261021/pd19-hunt/REPORT.md` for exact
provenance limits and all 22 failing test names. Neither old failures nor its
one passing run close the current candidates.

Orphan sidecar recovery receipt (2026-10-21): signed `c5b9db554` performs
startup-only cleanup under the directory owner, before producers start. It
recognizes only the publisher's UUID-v4 temporary spelling at the exact sidecar
directory depth; descriptor-relative traversal does not follow child symlinks.
Committed catalogs/segments, legacy temporary names, unrelated files and
malformed paths remain intact. Cleanup retains ownership and the write permit
through cancellation, and fsyncs a changed leaf even after a later sweep error.
This assumes an operator-trusted root and cooperative ownership; it does not
claim protection against arbitrary hostile filesystem mutation.

Independent Astra production review and Sol regression review passed. Actual
publisher interruption, repeated reopen, ownership cancellation, symlink and
partial-failure controls are included. Architecture passed 180/180; the exact
11-test selection passed 30 nextest repetitions (330 executions) and 10
in-process repetitions at explicit 1024 threads (110 executions). Receipts:
`reviews/readiness-sidecar-orphans-stress-r4-20261021/summary.json`. The initial
179/180 architecture failure is preserved; adding the new production module to
the pinned module census restored the guard without weakening it. The tests'
child-process guard bounds execution and reaps children on cancellation. These
are focused checks, without additional background suite load; full-stack
concurrency adoption and lifecycle/read-coherence followups remain pending.

PD-11 completed-state retry receipt (2026-10-21): signed `e0edea2a0` repairs
the reproduced self-ID rejection when an already joined voter becomes leader
and receives its matching request through a follower. The authenticated request
passes ordinary framing, shape and protocol checks; the self path then requires
a fresh quorum/applied-state fence and a coherent completed membership/epoch
proof before returning success without JOIN mutation. Joint/incomplete state,
raw field mismatches, incompatible protocol, unauthorized requests and stale
former leaders remain refused. This is current-state idempotence; no historical
operation ID or actor-key identity is invented.

The exact primary RED reached reason-5 self-ID rejection with completed epoch3.
GREEN preserves both retry acceptance and the original pending bootstrap's
success. Three pure proof tests and the nine-test bootstrap firstpass passed;
all nine bootstrap tests then passed 30 nextest repetitions (270 executions)
and 10 in-process repetitions at explicit 1024 threads (90 executions). All
180 architecture checks passed. Receipts:
`reviews/readiness-pd11-self-replay-r5-stress-20261021/summary.json`.

Two earlier incomplete-stage controls failed while establishing leadership,
before invoking the retry; those failures are retained. Diagnostics exposed
a candidate behind its surviving voter's log. The reviewed setup now partitions
in stages and waits for the joining voter to apply a fresh incumbent storage
prefix before the second cut, checking the incumbent's core leadership/vote
remains stable. A proposed cached-metrics bound was rejected in source review
before execution. These changes preserve the original timeout and election
settings. Focused passes do not close the independent incomplete-epoch handoff,
replacement follower epoch timeout, unexplained SIGABRT, full-suite loaded
evidence or final v5 adoption gate.

PD-19 capture prerequisite: signed `290131659` retains the exact retention
fixture on reopen error before temporary-directory cleanup and optionally copies
root artifacts to an explicitly configured persistent capture directory. It
records per-file pre/copy/post BLAKE3 hashes, identity/namespace checks and the
expected raw entries; partial errors retain the original directory and original
error. This is a checked per-file copy, without an atomic-snapshot or global
writer-quiescence claim. All three forced-error controls passed. Receipts:
`reviews/readiness-pd19-capture-focused-20261021/summary.json`. No current-source
retention hunt or PD-19 causal closure follows from those helper controls.

## PD-20: counter write-key gate reclamation (2026-10-21)

The historical dropped-caller counter test failed its idle gate-count assertion
5/40 times in the old hunt. A separate current-source deterministic regression
now proves an idle gate leak: Tokio unlock can synchronously wake a terminal
waiter before destroying the old guard's mutex Arc. Both destructors observe
extra strong references and skip reclamation, leaving a map-only entry. The
test uses the real mutex, a bounded waker handshake and a second OS thread;
phase, exact reference counts and one wake are verified before the strict idle
map assertion. Sole-owner and after-owner-destruction controls pass. This proves
the mechanism without assigning it to the historical failure unconditionally.

Signed repair `14bfbbb0c` reserves explicit logical admission tickets before
waiting.
Queued cancellation and acquired guards retire one ticket each; unlock runs
outside the map lock, then the final logical participant removes the matching
entry. Mutex reference counts no longer determine liveness. Nine reclamation
controls and 17 write-key/crash-cut tests passed; the exact 26-test selection
passed 30 nextest repetitions (780 executions) and 10 in-process repetitions at
explicit 1024 threads (260 executions). Receipts:
`reviews/readiness-counter-gate-logical-stress-20261021/summary.json`.

The initial architecture result was 179/180 because its canonical-key map guard
pinned the old direct mutex field type. The reviewed correction follows the
new alias and retains the exact canonical-key map and mutex checks. The failed
receipt remains; the fresh complete architecture run passed 180/180. Combined
receipt: `reviews/readiness-counter-gate-logical-r2-architecture-20261021/summary.json`.
These focused checks have no extra background suite load and do not close final v5
adoption. The analogous replica `reclaim_gate2` pattern was subsequently
reproduced and repaired separately as PD-21 below. Duplicate admission or wrong
counter values have not been established. The initial source-only audit remains
`reviews/readiness-counter-replica-gate-source-audit-20261021.json`.

PD-01–09 focused reconciliation (2026-10-21): all implementing commits above
are ancestors of the signed integration stack, and all nine candidate test
bodies plus the five inspected mechanism helpers match their fix postimages.
The exact nine original candidates passed a firstpass at eight threads, 30
nextest repetitions (270 executions), and 10 in-process repetitions at explicit
1024 threads (90 executions). Frozen metadata reused the existing executable;
no build, source edit or retry was needed. Receipts:
`reviews/readiness-pd01-09-focused-20261021/summary.json`; implementation and
remaining-prerequisite matrix:
`reviews/readiness-pd01-09-reconcile-20261021.json`. No extra background suite
load was present, so these receipts do not replace loaded closure or final v5
acceptance. Original table hypotheses remain historical where later source
notes above refute or narrow them.

Read-stall diagnostic (2026-10-21): the exact row-limit, whole-record cancelled
consumer and typed midstream-error tests passed 18 baseline executions and 39
executions under a recorded background nextest run of the remaining Wendelon
library. Source and executable hashes stayed fixed. The background was
intentionally terminated after foreground completion; it is not a full-suite
pass. Receipt: `reviews/readiness-read-stall-execution-r2-20261021/summary.json`.
This lower-width process load does not recreate the old wide in-process hunt
or establish why the historical failures disappeared. No stall budget or
production timeout was changed.

## PD-21: replica operation gate reclamation (2026-10-21)

Three deterministic regressions reproduce idle replica gate retention: terminal
rollback inside owner unlock, assigned-waiter cancellation inside unlock, and
assigned-waiter cancellation after owner release. Each retains one map-only
mutex. Three controls pass, including actual tentative/rollback/commit pending
retention. Historical RED uses a manual owner with production drop ordering
and a real rollback waiter; it is not a full owner RPC reproduction. No wrong
counter value or duplicate mutation is established. Original source, executable
and receipts: `reviews/readiness-counter-replica-red-20261021/summary.json`.

Signed repair `e95ddbe06` replaces mutex reference-count cleanup with logical
admission tickets reserved before waiting. Unlock runs outside map locks; final
retirement checks pending state freshly under the admission-map shard, retaining
gates for pending tentative data. Queued and assigned cancellation retire their
tickets. The test pause helper also holds a counted admission. Regressions retain
the original pending-to-empty handoff and add a waiter creating pending during
unlock, which guards against a stale pending check. Independent source review:
`reviews/readiness-replica-gate-repair-review-20261021-r2.json`.

Firstpass: 141 passed and one existing measurement ignore; architecture: 180
passed. The exact 26-test selection passed 30 nextest repetitions (780 executions),
10 in-process repetitions at explicit 1024 threads (260), three baseline runs
(78), and three runs overlapping recorded background library load (78). Source
and executable hashes remained unchanged. The background run was deliberately
stopped after foreground completion and is not a full-suite pass. Receipts:
`reviews/readiness-counter-replica-green-20261021/summary.json`. Focused repair
evidence does not close final stacked v5 adoption or establish storage append
cancellation atomicity.

PD-11 forwarding prerequisite (2026-10-21): signed integration `0194ccc31`
repairs a separate reproduced routing gap. When epoch 2 lacks promoted leader 3,
a follower retry previously failed before entering that leader's JOIN handler;
a direct-ingress control reached it and safely refused incomplete JOIN. The
JOIN-only fallback now uses the applied uniform voter membership's trusted
address, rechecks the leader hint, and preserves the normal epoch route and
authentication errors. It grants no JOIN acceptance or recovery mutation.

The first stress candidate failed once on completed handoff repetition 27,
before forwarding: survivor log tail 147 exceeded the joining candidate's 146.
That failure, source and executable remain retained. The reviewed fixture
revision extends existing staged partition and applied-prefix checks to both
handoff cuts, preserving completion/bootstrap assertions and all deadlines.
Final focused receipts: 13 firstpass, 180 nextest stress executions, 60
in-process executions at explicit 1024 threads, four baseline and eight loaded
controls, all passed with zero selected ignores or retries. Earlier architecture
180/180 is reused on unchanged production/guard bytes. Background load was
deliberately stopped, not a full-suite pass. Evidence:
`reviews/readiness-pd11-forwarding-20261021/r2/summary.json`; independent audit:
`reviews/readiness-next-cut-independent-evidence-audit-20261021.json`.
Incomplete epoch recovery, replacement timeout, historical abort, startup
lifecycle cleanup and final stacked v5 adoption remain separate/open. State
nonmutation checks observe the follower plus shared promotion-call count,
not direct leader durable-state closure.

PD-16 focused load evidence (2026-10-21): the actual-unlink regression passed
one firstpass, three baseline runs, 30 nextest repetitions, ten in-process runs
at explicit 1024 threads and three loaded runs, with zero selected ignores or
retries. Receipt: `reviews/readiness-pd16-focused-20261021/summary.json`.
The frozen prior executable's node/tiering/unlink sources match integration
`e92a84dd7`; three replica files differ. Later startup changes are outside this
receipt, which is not a full current-stack pass. Loaded
checks sampled only background-nextest descendants (minimum 2/7/7), with sparse
sampling because the foreground test takes about 0.1–0.25 seconds. Background
runs were deliberately stopped. An initial ancestry-sampler setup failure
stopped before loaded execution; only previously unrun loaded samples followed.
Final stacked v5 acceptance remains pending.

PD-11 startup ownership prerequisite (2026-10-21): signed `b704a10f3` owns
the five existing background task handles and transports during post-publish
cluster initialization/JOIN through visibility. Failure or cancellation drains
admission synchronously, retains tracked cleanup and prevents directory closure
until actual joins finish. Successful startup transfers the same handles back.
Typed incomplete errors retain their original kind and cause; observer timeout
does not cancel cleanup. Earlier startup prefixes and later node construction
remain outside this guard. Provider-only probes make no socket-closure claim.

The original failed/cancelled JOIN controls each retained five live tasks,
open write admission and a busy directory before explicit fixture teardown.
The reviewed repair passed 23 firstpass checks, 180 architecture checks, four
existing multi-node JOIN regressions and 506 repeated/control executions
(330 nextest, 110 in-process at explicit 1024 threads, 33 baseline, 33 loaded).
Recorded background load was deliberately stopped, not a full-suite pass.
Evidence: `reviews/readiness-pd11-startup-green-20261021/summary.json`; final
audit: `reviews/readiness-pd11-startup-final-independent-evidence-audit-20261021.json`.

The WAL5 compatibility prerequisite is signed `063217be6`: a test-only frozen
27-variant spine and 29 immutable fixture samples, checked against production
replay and suffix refusal. All 28 selected compatibility controls and 180
architecture checks passed. Receipt: `reviews/readiness-pd11-conditional-20261021/summary.json`.
The samples do not freeze every nested payload shape; changed historical leaves
must be forked before a successor decoder is activated. No format bump or
conditional recovery command is emitted. Incomplete-epoch recovery, cluster
command-support gating and final stacked v5 acceptance remain open.

## Review candidates PD-22–25 (2026-10-22)

Independent source review found these pre-existing candidates. None has a RED
execution or confirmed measured rate yet. They are registered for investigation,
not claimed as Cut A closures or regressions. Source reviews:
`reviews/claude-review-sidecar-20261022/review.md` and
`reviews/claude-review-join-startup-20261022/review.md`.

| ID | Review name | Candidate and required first proof | State / next cut |
|---|---|---|---|
| PD-22 | S1 | Sidecar file identity omits the logical schema fingerprint present in the catalog key. Confirm or refute that an object id changes on every fingerprint change; if not, reproduce new publication followed by old-row retirement unlinking the live file. A missing file currently loads as `Ok(None)`, so this may silently lose index data. | Confirmed component/storage API RED; repaired in Cut C S1 (8024efdf2 + db3d24a62), source cleared. Focused repeated stress passed; exact combined gate and final adoption remain pending. No production interleaving rate claimed. |
| PD-23 | S2 | Active-buffer sealing may publish after GC retires its source slab because sealing has no source-slab lease/claim. Reproduce a publish/retire overlap and inspect the catalog row and coverage for the retired slab. | Unconfirmed; RED first after PD-22; no parallel-load reproduction yet. |
| PD-24 | S3 | Catalog failure after sidecar rename removes the new file while an old row may still name that path. Inject the catalog failure after a same-path replacement and prove whether the old row loses its file. | Unconfirmed; RED first after PD-22; no parallel-load reproduction yet. |
| PD-25 | J1 | Startup ownership guard currently spans only the initialization/JOIN block. Earlier producer/transport setup and later epoch reconcile, tenant seeding and LSM-worker construction failures may leave writes admitted, serving transports, detached tasks and LOCK held. Inject failures at both prefixes and observe actual closure. | Confirmed producer-prefix RED (c5b105f82); repaired in Cut C B0 through 797585f64, source cleared. Corrected focused nextest30 and in-process10 at1024 passed. Exact combined gate and final adoption remain pending. |

Every confirmed candidate needs its RED before repair. PD-22 through PD-25
block the default flip until each is repaired after a RED or refuted with
evidence; parallel-load reproduction is an additional classification, not a
condition for blocking. The target flip uses the cpuset CPU count plus an
explicit 1024 stress lane. Cut A retains default 1 and runs the v4 gate.

Additional source-review notes, not yet demonstrated defects: forwarded JOIN
has no hop limit; the counter-key `locks` map does not shrink; the test-only
`CounterReplica` harness can remove gates with queued waiters; leader and replica
gate-drop invariant failures use different release-build policies. Record a
separate RED and scope before promoting any note to an implementation change.

PD-25 oracle note: `startup_ownership_tests.rs` computes `service_retained`
without asserting it. The later startup-prefix REDs must assert actual resource
closure, retaining a real-socket control alongside provider fixtures.


#### Cut C PD22 review notes: normalized reference checks and post-commit cleanup

The db3d24a62 repair deliberately keeps reference census fail-closed when any
other catalog row has an invalid relative-safe path. That malformed metadata is
outside the ordinary production writer contract; refusing the unlink exposes it
without assuming how a future restored-path normalizer may interpret it. This
can block delete/retire until the malformed legacy row is repaired. Follow-up:
classify and surface malformed restored paths in the legacy census, then consider
skipping proven non-aliasing entries with explicit diagnostics (review N1).

Old-path unlink or parent-fsync failure after a successful replacement catalog
commit is returned as an error. The new row is already durable; callers may retry
an idempotent publish. This intentionally reports uncompleted cleanup/durability
work rather than silently certifying it. It can leave an unreferenced legacy file
until an operator/census repair. Follow-up: distinguish publication success from
post-commit reclamation debt in a typed outcome if that debt can be scheduled and
observed durably (review N2). Neither note blocks the jointly reviewed source.



### Security incident follow-up: eMudhra trust roots and starter signing keys

- Public advisory milestone: [RUSTSEC-2026-0381](https://rustsec.org/advisories/RUSTSEC-2026-0381) and [RUSTSEC-2026-0383](https://rustsec.org/advisories/RUSTSEC-2026-0383) were issued 2026-10-20 (reported 10-19, modified 10-21); the [Chrome public report](https://blog.google/security/protecting-chrome-and-android-users-from-compromised-emudhra-intermediate-ca-certificates/) is also dated 10-20. These sources provide date precision for publication. Chrome Root Program's private receipt at 2026-10-17 18:05 UTC is separate context, not the public-advisory start.
- Project exposure was detected **by** 2026-10-22 18:19:46.509 UTC: Claude's first durable exposure request `01a164d7-2fcd-764e-bf07-8dc41b6a62eb`. The finding occurred minutes before the request; no earlier precise project detection timestamp is established. Bundled PostgreSQL TLS roots retained emSign ECC Root CA - G3. The advisories require roots/root-certs >=1.0.10 for the resolved 1.x bundles.
- Source remediation was ready at 2026-10-22 18:54:34 UTC (`114288cdc1d18a192f37a8d4b9806a6b8c5558c8`): both lockfiles update the bundles to 1.0.10 with a root-absence regression; starter signing keys use independent OS randomness with `allow_dev_keys=false` and consistent enrollment. First source/local gate-ready clearance was 20:30:37.484 UTC (`01a1654e-fbac-7322-ab12-108bfdd1a0d8`, candidate `83503319a2192330c1c5c19b72cf15706dd0a7a5`). This was not full gate acceptance or publication.
- Cut C **published** as `b16dc4ef349e7546e95efb6bf61e1663b976576e` (tree `20196e154ba8d14ca3a845f17482df965f30b2e3`): `origin/main` publication confirmed 2026-10-23 01:02:43.434962 UTC after a fast-forward from `892dc9d26e8207a28f5a1a2fe24100e7f5252a9b` and a push with the exact previous-ref lease. This is repository publication confirmation, not a fleet deployment timestamp. Quorum clearance: `01a16647-5deb-72dc-a682-9e1bab62cb30`; receipts: `/home/me/work/reviews/cut-c-publication-20261023/`.

#### E3 remediation intervals and gate history

| Interval | Measured result and precision |
|---|---|
| Public advisory -> durable project detection request | 2026-10-20 (date only) -> 2026-10-22 18:19:46.509 UTC: about 42–66 hours. Actual discovery preceded the request by an unmeasured few minutes; no exact detection-latency claim. |
| Durable exposure request -> first source/local gate-ready clearance | 2h 10m 50.975s; source-fix-ready submilestone at 18:54:34 UTC. |
| First source/local gate-ready clearance -> repository publication confirmation | 4h 32m 05.950962s, including the stopped first gate, fixture repair, fresh complete gates and joint audit. |

The operator estimated 12+ hours of delay associated with hospital/surgery
availability. This is an operator-reported estimate, not a measured interval or
a medical inference. There was no automated project advisory check. A watch
could have flagged the RustSec entries from their database availability on
10-20 and its first successful scheduled check, not from Chrome's private
10-17 receipt. The planned advisory gate/watch is a separate follow-up.

The first gate's `nilket-test rc=101` at 2026-10-22 21:18:15 UTC exposed an
E2 caller-audit miss: a CLI wrapper equality assertion assumed deterministic
renders. The observer stopped the supervisor once; this run remains STOP,
never PASS. The stronger fixture checks nine independent secrets across API
and two CLI renders while retaining equality for every other byte. Candidate
`b16dc4ef3` passed full local Nilket coverage before the approved fresh gate.
Main2 completed 51/51 rc0, DONE+CLEANED (last command 2026-10-23 00:43:17 UTC);
root2 completed 2/2 rc0, DONE+CLEANED (distrust test completed 01:00:54 UTC,
exactly one named test passed, zero failed/ignored). Both supervisors finished
inactive-success with empty owned slices. Independent joint audit receipts:
`/home/me/work/reviews/cut-c-claude-audit-20261023/`. The first gate-ready clock
is preserved across the failed gate and repair.

- Lockfile metadata also reconciles existing key-guard serde_json/zeroize dependency edges in the root workspace (no package version change); polariton adds explicit dev dependencies for the two root bundle regression checks.
- Follow-up OPEN: gate deterministic `NodeBootstrapConfig::dev()` and `dev_*_signing_secret` behind test support after a complete integration-fixture caller/feature audit. This incident patch preserves the explicit in-code API; starter TOML never opts into those keys. Avoid globally forcing unrelated test-support behavior or dropping integration test names during that migration.

#### Cut C startup matrix pre-hook failure (captured fixture race; locally closed)

On signed B0 source `7fd0f944a`, in-process explicit1024 run4 failed after
three passing runs: `pd25_every_adopted_prefix_err_cancel_panic_releases_real_tls_socket_and_reboots`
did not reach `set_pending_finalization_reconciler` / Cancel within30s.
The other13 cases passed. Separate nextest30x14 passed. Receipt:
`/home/me/work/reviews/cut-c-b0-green-20261022/inprocess-04.log`.

The fixture discarded an early constructor outcome at this branch, so that
receipt alone cannot classify a production refusal, stalled progress, or a
fixture resource assumption. Diagnostic revision retains the original typed
error/join outcome and last checkpoint, including early completion racing the
notification. Reproduce under the same resources/concurrency; no timeout
widening, serialization, retry-to-green, or B0 stress acceptance while open.

The diagnostic reproduced on observation14 with exact `AddrInUse` (OS98),
`last_site=None`: refusal precedes all constructor fault hooks. Controlled
UDP occupancy reproduces the TCP-only reservation defect while startup
correctly fences/releases the owner. The fixture now binds both actual
listeners with `:0` and records the live TCP address before any injection;
there is no release/rebind gap and no bootstrap retry. The original run4's
exact early error was discarded and cannot be retrospectively recovered;
its attribution is consistent/probable, while diagnostic run14 is captured.
Closure was held until the corrected full1024 stress cycle recorded below.

Healthy shutdown of a retaining provider does not yet withdraw the published
registration (pre-existing behavior; failed-startup withdrawal is repaired by
B0). Track a separate healthy-shutdown registration retirement change; current
lifecycle draining refuses new calls, but stale registrations may retain
service/storage aliases until the provider network is dropped.

#### Cut C slow-withdrawal control: observer-interference (captured)

R2 nextest iteration1 and in-process iteration1 both failed the panic half of
`pd25_slow_partial_publish_withdrawal_keeps_lock_but_not_trusted_workers`:
the active `Raft::is_initialized()` external request did not answer within the
unchanged5s observation bound. Original receipts remain in
`/home/me/work/reviews/cut-c-b0-r2-20261022/final/`.

The pinned-observer control reproduced on diagnosticR3 observation3:
`/home/me/work/reviews/cut-c-b0-slow-diagnostic-r3-20261022/full-003.log`.
BEFORE cancelling that observer, all registered handles were finished,
current cleanup stage was `provider withdrawal join`, and Raft metrics were
`Shutdown` / `Err(Stopped)`. That stage is written after the actual awaited
Raft shutdown, every task/factory join, lifecycle quiescence and transport
shutdown. Cancelling ONLY the probe left that completed stage unchanged,
with `foreign_released=false`. Trusted cleanup was already independent of
foreign work; the active API query was an invalid shutdown-completion oracle.
Claude confirmed the captured classification in durable chatd
`01a1651c-1e50-7440-9c75-e0bb218d1649`.

The repaired control waits on that passive producer stage, then requires the
finished handles and Shutdown metrics before releasing the foreign job. It
keeps the post-cleanup Raft API check after the owned cleanup joins and before
fixture teardown. The forever-withdrawal child uses the same passive ordering
proof. No bound increase, bootstrap retry or serialization is used. The original
STOPs and diagnostic failures are retained; local GREEN closure is recorded
below after the complete corrected cycle, without erasing either STOP.


#### Cut C local startup control closure (2026-10-22)

Signed source `797585f64d8481e6c792c5899bf8b2cfb62bf4ae` passed the complete
corrected focused cycle: nextest30 x18 =540 passes and in-process10 x18 =180
passes at explicit1024, with zero failed or ignored selected cases. The cycle
includes3600 constructor site/mode observations,120 partial-restore mode cases,
and200 bounded hard-exit child cases; these are repetitions inside the18 tests,
not additional top-level test names. Single-run182 architecture checks and
formatting also passed. Receipt:
`/home/me/work/reviews/cut-c-b0-passive-oracle-20261022/`.

This closes the captured TCP/UDP fixture reservation race and captured active
Raft observer-interference failure for B0 local acceptance. It does not claim a
recovered exact error for the original run4 whose early outcome was discarded.
Both original STOPs, all diagnostic variants and the pinned failing control are
retained. The source and classification were cleared by Claude; final combined
Cut C gate/main-plus-root-supplement acceptance remains pending. The wrapper
default remains1, and every broader PD/adoption/activation hold remains in force.

### PD-25 combined Cut C storage-close fixture correction (2026-10-22)

The exact combined candidate `40cc57bbcc540bb0dc4427b00edb90240e0607f5`
failed the slow partial-publication fixture after foreign withdrawal was released.
The retained diagnostic repeat 06 captured `stage=storage close`, trusted joins
complete, no live producer handles, registration removed, and a completed cleanup
slot reporting typed `TimedOut` / `ShutdownIncomplete` with zero outstanding
writes. This is a captured fixture assumption: its deliberate 20 ms storage close
expired correctly and retained LOCK, while the test wrongly waited for automatic
retry. It is not evidence of a PD-22 stripe deadlock. Chief classification and
fixture-only repair agreement: chatd `01a1653c-289b-7197-be83-a57a9a867f16`.

The corrected fixture preserves 20 ms, joins the actual cleanup slot, accepts only
certified completion or that exact typed storage-close timeout, and checks closed
admission, retained LOCK, and absent CLEAN_SHUTDOWN before explicitly resuming
close. A held actual StorageWorker deterministically forces the timeout branch;
a separate realistic-bound control requires first-attempt certification without
resume. Both run error and panic publication and report their chosen branch.
The worker is inserted first through a cfg(test)-only registration helper so
unrelated filesystem closers cannot consume the tiny budget before the causal
control is reached. Product cleanup and watchdog behavior are unchanged.

Evidence: `/home/me/work/reviews/cut-c-combined-diagnostic-20261022/` and
`/home/me/work/reviews/cut-c-close-fixture-repair-20261022/`. Pairwise comparison
B0+S1 (no E) passed its first 51-case run and ten additional 51-case in-process
runs at 1024 threads. B0+E (no S1) passed its first 36-case run and ten additional
36-case runs under the same conditions. Corrected B0 `d129ccce7` passed all 20
focused tests, 182 architecture checks and formatting, followed by 30 process
stress iterations (600 passes) and ten in-process iterations at 1024 threads
(200 passes). Both deterministic branches occurred for error and panic in every
iteration: held-worker timeout/resume and first-close success. The tolerant
20 ms case took first-close success in all 80 stress observations; the forced
timeout control separately proves the resume branch without relying on load.

Combined `528baa33b` passed the 53-case union plus ten additional 53-case runs
at 1024 threads, 38 config tests, 183 architecture checks and formatting.
`stress-summary.json` records all branch tallies and exact source/executable
identities. The original combined STOP remains retained; passing repetitions do
not erase it. Final frozen combined checks and the main v4 plus actual root
Polariton supplement remain required before publication.

### Cut C E2 CLI delegation fixture refusal (2026-10-22)

Main v4 candidate `83503319a2192330c1c5c19b72cf15706dd0a7a5`, run
`cut-c-ladder-1-20261022`, stopped at `nilket-test rc=101`: the Nilket CLI
wrapper test compared two independent starter renders byte for byte, although
E2 intentionally provisions fresh signing keys for every render. The E2 caller
audit had missed this wrapper assertion. The security behavior is retained.
The corrected test validates all three role secrets, refusal of deterministic
dev keys, own-node enrollment and derived public keys, and independence across
the direct API plus two actual CLI invocations. It masks only those six validated
values and still requires exact equality of every other output byte. The stale
template header is corrected while preserving the local-only dev-insecure Root
KEK custody warning.

The sluice event observer captured the nonzero receipt at 21:18:16.134 UTC,
submitted one durable stop intent, and recorded supervisor STOP success at
21:18:16.778 UTC. Ownership reaping certified no live owned process. Eleven
completed steps passed before this refusal; the failed run is NOT a gate PASS,
and no root supplement was launched. Raw logs and remote/local hash equality:
`/home/me/work/reviews/cut-c-main-stop-20261022-1/`. A corrected source freeze,
local full Nilket CLI checks, review and a new named complete gate are required;
the original run is retained and must not be retried or overwritten.

### CRYPTO-01: slab seal adapter exposes a body-only slice (2026-10-23)

Severity: latent unsoundness on published main 71e096320; no observed
corruption. This is a deterministic crypto compatibility defect, not a
parallel-only candidate. Wendelon's ChunkSealBuffer exposes only the plaintext
body through AsMut<[u8]>, while its Extend writes into a separate suffix.
With aws-lc-rs 1.16.3, combined sealing passed that body pointer to FFI with
plaintext-plus-tag output capacity: an out-of-bounds write relative to the Rust
slice, correct in practice only because split_at_mut kept the reserved suffix
adjacent in the underlying allocation. aws-lc-rs 1.18.2 checks the actual
post-extend slice length and rejects the adapter before that write.

Cut E1 e584b3b76 exposed the defect in cut-e1-ladder-1-20261023:
raft-storage-pins rc=101, 195 passed / 1 failed / 2 ignored, at
tenant_keysets_survive_snapshot_reopen_and_presnapshot_slabs_still_decrypt
with "slab chunk encrypt failed". The supervisor stopped once; owned processes
were reaped, logs and the failing executable retained, and only disposable
source/build/tmp state removed. The root supplement never launched. This run
remains STOP and must not be retried or overwritten.

Bounded slim controls at one test thread passed on base 71e096320 and failed
on unchanged E1: both fixed-input cipher controls and the exact recovery test.
Both probes selected AES-256-GCM-SIV. The separate fixed-input controls cover
AES-256-GCM as well. The recovery fixture generates random keys; the format
controls fix the DEK, nonce, AAD and plaintext. A single-family downgrade is
incompatible with rustls 0.23.46's aws-lc-rs ^1.18 requirement.

E1.1 repairs both stats-block and multi-chunk sealing by using
seal_in_place_separate_tag on the body, checking the tag length and copying the
tag into its reserved suffix; the custom adapter is removed. Frozen vectors
come from the base build, covering both ciphers, stats blocks and three chunks.
The controls require exact ciphertext/tag identity and use the actual readers
to decrypt the base outputs. Nonce/AAD formats and cipher selection stay fixed.
Evidence: /home/me/work/reviews/cut-e1-crypto-repair-20261023/.

State: source repair and focused validation in progress. Joint source review,
fresh named main ladder-2, root supplement, final audit and publication remain
required. Successful controls do not convert ladder-1 into a PASS.

## Candidates found by the §7 fast follow slice 2 gate (2026-11-01)

Found on bigfoot, `CARGO_TARGET_DIR=~/work/target-s7`, at the cargo-cgroup default parallelism, during `cargo-cgroup test --locked -p wendelon --features test-support --lib --no-fail-fast`.

| ID | Test | Rate | Symptom | Hypothesis / finding | Status |
|---|---|---|---|---|---|
| PD-26 | `storage::manager::tests::committed_tier_retirement_records_gap_when_cleanup_authority_is_missing` (and the same assertion in the reopen gap test beside it) | 1/1 full lib run, then 0/3 after the fix | `storage_cleanup_unrecorded_supersessions_total` delta 8, expected 7 | Confirmed by source: an exact `+1` on a process-global counter that seven cleanup-table-removing tests also increment. The same class as PD-01 and PD-02. | Fixed on `claude/s7-fast-follow`: the global counter is asserted only to advance, and the exact per-manager `cleanup_authority_gap_count() == 1` is kept. 3 later full lib runs passed. |
| PD-27 | `storage::manager::tests::b1t_real_follower_debt_completes_after_leadership_change` | 1/7 full in-process lib runs (slice 1: 0/3; slice 2: 1/4); 0/30 nextest `--stress-count 30` under full-lib load; never alone | `participant2 must win a real election before the campaign deadline: Elapsed` (60 s) | Unverified. Election timing under in-process CPU contention. Not reproduced cross-process. Slice 2's new tier-deferral replay worker was checked and refuted as a spinner: 8 replay attempts in 90 s, with and without a progress guard. | Open: needs repeated in-process runs at a fixed `--test-threads` to measure, and an election-progress trace on failure. |
| PD-28 | `storage::manager::tests::a_node_restarted_while_fenced_converges_to_its_committed_pointer` (the §7 slice-4b control) | 1/20 nextest `--stress-count 20` of the §7 controls; 3/20 under full-lib load; 0/30 alone | "premise after the reopen: readiness closed", or the reconcile pass returning `WouldBlock` ("tier verification is pending") | Confirmed by reproduction. The control assembled the restart by hand and skipped `node.rs` bootstrap's startup staging (`seed_installed_snapshot_index`, `fence_local_tiers_absent_from_committed`, `stage_bootstrap_tier_authority` before the voter starts). That left a window in which the reopened manager's local verification opened readiness at P0 before any committed authority was staged. No production path skips that staging on a plain restart. | Fixed in the test: it now follows the bootstrap order, asserts on every poll that readiness never opens while the node names P0, and converges through verification alone. Stress result is recorded in the slice-4b evidence. |

## The live local-profile tests' fixed ports (2026-11-19)

Found on bigfoot during the `nilket local init --decision-authority parent-decisions` unit, running two ignored `cli_integration` live tests in one nextest invocation (`--run-ignored only`).

| ID | Test | Rate | Symptom | Hypothesis / finding | Status |
|---|---|---|---|---|---|
| PD-29 | `local_profile_dogfood_contract_survives_restart_and_exposes_catalog`, run together with `local_profile_parent_death_reaps_roles_and_allows_stale_manifest_restart` | 1/1 together; 0/1 alone (2.78 s) | the supervisor exited at once: "local creation conflict: Wendelon UDP endpoint 127.0.0.1:7001 is unavailable: Address already in use"; the test then failed to parse an empty `LOCAL_READY` line | a genuine shared resource, not a product defect: the five ignored live local-profile tests bind the profile's fixed public endpoints (127.0.0.1:7001, 7742, 7431-7433), and their in-file `LIVE_LOCAL_LOCK` mutex serializes them only within one process, while nextest runs each test in its own; the second test's refusal is the supervisor's intended preflight | grouped: nextest test-group `live-local-fixed-ports` (`nilket/.config/nextest.toml`, allowlisted with its reason) gives exactly those five tests cross-process exclusion; every other test stays parallel. Validated by running them all in one nextest invocation |

## Candidates found by the F2 delivery lanes (2026-11-23)

Found on bigfoot, `CARGO_TARGET_DIR=~/work/target-pd-cutover`, at the cargo-cgroup default parallelism. Review records: DC-293 and DC-294 in the PD-cutover review register (`DEFECTS-REGISTERED.md`); delivery receipt `RECEIPT-F2.md` (main `279fca02d`). Log identities are the bigfoot `~/work/reviews-logs/pd-delete/` files named below, with their SHA-256 prefixes. "Foreground" is the suspect stressed alone with nextest `--stress-count 30`; "load" is the rest of the wendelon lib suite running beside it in a separate nextest process.

| ID | Test | Rate | Symptom | Hypothesis / finding | Status |
|---|---|---|---|---|---|
| PD-30 (DC-293) | `node::parent_decisions_cluster_tests::retention_window::the_watermark_survives_a_leader_change_and_a_restart_and_spaces_the_next_settlement` | 1/1 in the focused lane (398 tests, parallel) on `279fca02d` (`f2c-focus.log` `8182c71f`); 0/1 in the same tree's `fix-gate --full`; 0/20 in earlier focused and gate logs; foreground under load 0/30 on `279fca02d` (`wm-stress-candidate.log` `b89bf384`) and 0/30 on `231ecbe97` (`wm-stress-base.log` `db5921ce`) | `node 42 never led` after 62.1 s (normally about 3 s): the named successor's election wait, before the restart and watermark assertions | None yet. Leadership transfer under cross-test contention, like PD-27's election deadline; not reproduced under nextest load. | Open: the cause and rate are unmeasured. Next: repeated in-process runs at a fixed `--test-threads`, and an election-progress trace on failure. |
| PD-31 (DC-294) | `node::tests::the_parent_decisions_mode_serves_only_its_surfaces_and_binds_its_store` | 1/1 in a load run (the full wendelon lib suite, 4,243 tests) on `231ecbe97` (`wm-load-base.log` `b8a44242`); 0/1 in the load run on `279fca02d` (`wm-load-candidate.log` `d43f1c82`, 4,244/4,244); passed in about 100 other logged runs | `unexpected readiness Some("RetentionUnbound")` at `node.rs:5252`, in 0.065 s | None yet. It predates F2 (seen on its parent). | Open: the cause and rate are unmeasured. Next: stress it in the foreground under load, and in-process at a fixed `--test-threads`. |

## Candidate found by the ADR 0748 qualification (2026-12-10)

Found on bigfoot in Product CI's nilket lane (`ci/nilket-check.sh`: `cargo test --workspace --no-fail-fast`, libtest's default thread count) at `c68f54ef3`, a commit that changes no Wendelon library code. Receipt: `toron-core-r0-s0-qual-r2-run1` (SHA256SUMS `4f6ea6c7`), `product-ci.log`.

| ID | Test | Rate | Symptom | Hypothesis / finding | Status |
|---|---|---|---|---|---|
| PD-32 | `node::startup_ownership_tests::pd25_replacement_listener_at_released_address` | 1/1 in that lane run (wendelon lib: 4,717 passed, 1 failed); the same lane passed in `adr0145-0747-product-r1` | `replacement setup: bind 127.0.0.1:33027: Address already in use (os error 98)` at `startup_ownership_tests.rs:689`, after the test's injected `io_workers` constructor panic | Unverified. `bind_replacement` re-binds the exact address the failed listener released; another test running in parallel can take that ephemeral port in between. The ADR 0142 controls left historical port reuse unconfirmed. | Open: rate and cause unmeasured. Next: nextest `--stress-count` under full-lib load and repeated in-process runs at a fixed `--test-threads`. |
| PD-33 | `engine::runtime::system::tests::scroll_viewport_to_line_reaches_end_of_wrapped_document` and `engine::runtime::system::tests::scroll_full_page_back_moves_viewport_anchor_on_real_engine_file` (libaryon, Product CI's ket lane, both in the controlled lane) | The first: 1/1 in the first `scripts/cargo-ctrl --locked` pass of `toron-core-r0-s0-qual-r3-run1` (SHA256SUMS `055ac7f8`); it passed in both passes of `toron-core-r0-s0-qual-r2-run1` and of `adr0145-0747-product-r1`, and in `toron-core-r0-s0-qual-r4-run1`. The second: 1/1 in `toron-core-r0-s0-qual-r4-run1` (SHA256SUMS `c8650922`); it passed in both passes of `toron-core-r0-s0-qual-r2-run1` and of `adr0145-0747-product-r1` | `viewport after refresh: Timeout` at `system.rs:4906`, the 2 s `recv_timeout` in the shared helper `load_rs_and_wait_for_graft`'s wait for DMA completion; each ran in the controlled lane (CPUs 22-23, one test at a time) while the general lane ran 22 workers | Unverified. A fixed 2 s wait for each refreshed viewport under host load, in the helper both tests share. `libaryon/plans/impl/0008-latest-viewport-delivery-findings.md` already lists the first among the tests that fail under plain all-worker `cargo test`; these are the first failures recorded in the controlled lane. | Fixed, pending publication, with PD-35: both tests fail at PD-35's F2 site (`system.rs:4906`), and ADR 0014 libaryon (plan `0375f338`, impl `f5981e2c`; tested as `908d81d0`/`8d63def9`) hands line-index persistence from the render loop to a writer. Combined gate on `f5981e2c` (`claude/pd-fixes-on-s1a`, both fixes on the ADR 0749 S1-A tip; design `pd-fixes-gate-design-r2`, 3/3): G1 `pd-fixes-gate-g1-r4-run1` (SHA256SUMS `6f474111`) clean in the ket, nilket and cross lanes with no allowance; G2 `pd-fixes-gate-g2-r4-run1` (`a00101fd`) PASS, the D2 rerun with A and Bd clean, Bd 0/0/0 failures against D2's 42/40/44 at matched io.max pressure (window p50 511.6/512.0/511.7 ms). |
| PD-34 | `network::data_server::tests::a_node_compacts_real_writes_and_serves_them_after_a_reopen` (wendelon lib, Product CI's nilket lane) | 1/1 in `toron-core-r0-s0-qual-r4-run1` (wendelon lib: 4,717 passed, 1 failed); it passed in `toron-core-r0-s0-qual-r2-run1` and `adr0145-0747-product-r1`; 1/1 again in `toron-core-r0-s1a-r5-run1` (SHA256SUMS `de425d8f`, wendelon lib: 4,698 passed, 1 failed) on ADR 0749's S1-A commit `17b64867`, whose wendelon lib changes are re-exports and three test imports, nowhere near the op fence; it also failed in `unit4-s1f-a-e4134e78-run1` | At `data_server/tests/op_fence/tests.rs:85`: `an obstruction outside the restart's GC obligations: readiness "UnresolvedOpIntent"`, with empty startup GC obligations. The open-time witness was fenced by a `GcRemove` op intent (`op_seq` 392); a later sample showed `gc_remove_receipt_pending` `RunDropped`, and the fence was clear by the sample at about 1.115 s. The S1-A observation is the same assertion with the same witness: empty startup GC obligations, `UnresolvedOpIntent`, a `GcRemove` intent (`op_seq` 372) that a later sample showed `RunDropped`; the fence was clear by the sample at about 1.62 s | Unverified. The reopened node observed a still-unresolved `GcRemove` intent that the test's restart obligations did not name; whether this is a test-oracle gap or a product ordering defect is not established. | Fixed, pending publication: ADR 0152 wendelon (plan `0c95ef2a`, impl `b05b2281`; tested as `338df786`/`460f3b19`) makes the reopen fixture wait for a removal stranded at its run drop. Deterministic controls `adr0152-impl-r4-run1` (`36447ba8`): RED at the plan, GREEN 21/21. Combined gate on `f5981e2c` (`claude/pd-fixes-on-s1a`, both fixes on the ADR 0749 S1-A tip; design `pd-fixes-gate-design-r2`, 3/3): G1 `pd-fixes-gate-g1-r4-run1` (SHA256SUMS `6f474111`) clean in the ket, nilket and cross lanes with no allowance; G2 `pd-fixes-gate-g2-r4-run1` (`a00101fd`) PASS, the D2 rerun with A and Bd clean, Bd 0/0/0 failures against D2's 42/40/44 at matched io.max pressure (window p50 511.6/512.0/511.7 ms). |

## Candidate found by the ADR 0749 S1-A qualification (2026-12-10)

Found on bigfoot in Product CI's ket lane (`ci/check.sh`, the first `scripts/cargo-ctrl --locked` pass: the general lane with 22 workers, the controlled lane on CPUs 22-23) at `17b64867`, a commit that changes no ket code outside the root manifest guard. Receipt: `toron-core-r0-s1a-r5-run1` (SHA256SUMS `de425d8f`), `product-ci-ket.log`. The system and user journals show no other unit in that window, and sar's one-minute load was 1.61 at 12:50 local; the lane ran 12:53-12:54.

| ID | Test | Rate | Symptom | Hypothesis / finding | Status |
|---|---|---|---|---|---|
| PD-35 | 46 libaryon lib tests, listed below: 45 in the general lane and `engine::runtime::system::tests::write_file_as_redetects_language_and_re_resolves_theme` in the controlled lane | 1/1 for each in `toron-core-r0-s1a-r5-run1`. The general lane's libaryon binary reported 1,534 passed and 45 failed; the controlled lane stopped at its second test. `cargo test --workspace --lib` stops at the first failing binary, so the libraries after libaryon and the blocking-backend pass did not run | Every failure is a fixed wait timing out: `expected viewport after command` (31, `system.rs:4994`), `viewport after refresh: Timeout` (10, at `system.rs:4835`, `4906`, `5328`, `5954`, `7937` and `8008`), `viewport unavailable: timed out waiting on channel` (3, `runtime.rs:6531`), `expected viewport update: Timeout` (1, `test_support.rs:665`) and `timed out waiting for document B to load` (1, `host.rs:631`) | Unverified. PD-33's 2 s viewport wait, and its siblings in the other helpers, expiring in the general lane. That is far wider than PD-33's two controlled-lane tests; `libaryon/plans/impl/0008-latest-viewport-delivery-findings.md` already records all-worker failures. Why S0's qualification saw one failure and this run 46, with no outside load, is not established | Fixed, pending publication: the D2 reproduction (`pd35-libaryon-waits-d2-run1`) found the failures with the line-index cache on disk and none with it on tmpfs, in 3 of 3 blocks, which points to the sidecar's create, write, fsync and rename on the render loop; ADR 0014 libaryon (plan `0375f338`, impl `f5981e2c`; tested as `908d81d0`/`8d63def9`) hands that persistence to a writer. Deterministic controls `adr0014-impl-r2-run1` (`f54e81c6`): RED at `05312b8a` and GREEN 16/16, under both SVP backends. Combined gate on `f5981e2c` (`claude/pd-fixes-on-s1a`, both fixes on the ADR 0749 S1-A tip; design `pd-fixes-gate-design-r2`, 3/3): G1 `pd-fixes-gate-g1-r4-run1` (SHA256SUMS `6f474111`) clean in the ket, nilket and cross lanes with no allowance; G2 `pd-fixes-gate-g2-r4-run1` (`a00101fd`) PASS, the D2 rerun with A and Bd clean, Bd 0/0/0 failures against D2's 42/40/44 at matched io.max pressure (window p50 511.6/512.0/511.7 ms). |

PD-35's tests, by panic site (paths under `crates/libaryon/src/`; "controlled" marks the one controlled-lane test):

- `engine/runtime/system.rs:4994`, `expected viewport after command`:
  - `engine::runtime::system::tests::adjacent_cursors_retain_preferred_column_across_short_lines`
  - `engine::runtime::system::tests::automatic_git_refresh_stays_bound_to_the_open_panels_repository`
  - `engine::runtime::system::tests::canonical_tabedit_reuses_one_buffer`
  - `engine::runtime::system::tests::close_after_browser_focused_split_keeps_focus_on_existing_pane`
  - `engine::runtime::system::tests::diff_split_rejects_the_current_buffer_through_a_path_alias`
  - `engine::runtime::system::tests::engine_poll_refreshes_without_a_frontend_timer`
  - `engine::runtime::system::tests::failed_write_file_as_does_not_change_language_theme`
  - `engine::runtime::system::tests::git_status_opens_a_reusable_styled_output_panel_and_shows_porcelain_entries`
  - `engine::runtime::system::tests::load_file_applies_detected_language_theme`
  - `engine::runtime::system::tests::load_file_from_focused_browser_targets_the_editor_pane`
  - `engine::runtime::system::tests::local_theme_override_survives_global_theme_change_and_tab_switch`
  - `engine::runtime::system::tests::markdown_preview_command_opens_rendered_side_pane`
  - `engine::runtime::system::tests::markdown_preview_refreshes_after_source_edits`
  - `engine::runtime::system::tests::markdown_preview_rejects_edit_commands`
  - `engine::runtime::system::tests::multicursor_adjacent_insert_undo_redo_and_collapse`
  - `engine::runtime::system::tests::multicursor_arbitrary_add_promotes_and_plain_click_collapses`
  - `engine::runtime::system::tests::multicursor_boundary_noops_do_not_block_other_carets`
  - `engine::runtime::system::tests::multicursor_point_edits_and_relative_motions_are_transactional`
  - `engine::runtime::system::tests::multicursor_state_obeys_tab_visual_fold_and_reload_boundaries`
  - `engine::runtime::system::tests::multicursor_unicode_replacements_preserve_boundaries_and_undo`
  - `engine::runtime::system::tests::multicursor_word_find_and_vertical_motions_apply_to_every_caret`
  - `engine::runtime::system::tests::new_pane_owns_an_independent_empty_buffer`
  - `engine::runtime::system::tests::page_down_on_wrapped_markdown_preview_syncs_preview_snapshot`
  - `engine::runtime::system::tests::page_motion_moves_every_caret`
  - `engine::runtime::system::tests::page_motion_retains_preferred_column_across_short_lines`
  - `engine::runtime::system::tests::revision_diff_refuses_paths_containing_newlines`
  - `engine::runtime::system::tests::revision_diff_reports_files_outside_a_repository`
  - `engine::runtime::system::tests::search_matches_from_an_older_session_pattern_are_hidden`
  - `engine::runtime::system::tests::shared_views_clamp_anchors_after_reload_replaces_the_root`
  - `engine::runtime::system::tests::split_commands_from_focused_browser_target_the_editor_pane`
  - `engine::runtime::system::tests::write_file_as_redetects_language_and_re_resolves_theme` (controlled)
- `engine/runtime/system.rs:4906`, `viewport after refresh: Timeout`:
  - `engine::runtime::system::tests::append_at_line_end_full_engine_grafted_rust_file`
  - `engine::runtime::system::tests::clear_search_clears_active_search_state_on_real_engine_file`
  - `engine::runtime::system::tests::open_line_below_full_engine_grafted_rust_file`
- `engine/runtime/system.rs:5328`, `viewport after refresh: Timeout`:
  - `engine::runtime::system::tests::check_file_reload_refreshes_clean_changed_buffer`
  - `engine::runtime::system::tests::reload_file_prompts_before_discarding_dirty_buffer`
  - `engine::runtime::system::tests::reload_file_refreshes_clean_buffer_from_disk`
- `engine/host.rs:631`, `timed out waiting for document B to load; last status=None`:
  - `engine::host::tests::saving_multiple_documents_keeps_their_cold_backings_isolated`
- `engine/runtime.rs:6531`, `viewport unavailable: timed out waiting on channel; last=Some((None, None))`:
  - `engine::runtime::event_bus_integration_tests::goto_definition_focuses_an_already_visible_target_without_losing_dirty_source`
- `engine/runtime.rs:6531`, `viewport unavailable: timed out waiting on channel; last=Some((None, Some("/tmp/baryon-generation-parking.txt-2345116-1796928793340087144")))`:
  - `engine::runtime::event_bus_integration_tests::generation_ping_pong_parks_roots_after_the_first_ingest`
- `engine/runtime.rs:6531`, `viewport unavailable: timed out waiting on channel; last=Some((None, Some("/tmp/baryon-goto-retarget-replacement-2345116-1796928793347409732")))`:
  - `engine::runtime::event_bus_integration_tests::goto_definition_rejects_a_response_after_the_requesting_view_is_retargeted`
- `engine/runtime/system.rs:4835`, `viewport after refresh: Timeout`:
  - `engine::runtime::system::tests::append_at_line_end_moves_cursor_and_sets_insert_mode_integration`
- `engine/runtime/system.rs:5954`, `viewport after refresh: Timeout`:
  - `engine::runtime::system::tests::replace_document_clears_the_file_association`
- `engine/runtime/system.rs:7937`, `viewport after refresh: Timeout`:
  - `engine::runtime::system::tests::large_csv_scroll_keeps_visible_bytes_highlighted`
- `engine/runtime/system.rs:8008`, `viewport after refresh: Timeout`:
  - `engine::runtime::system::tests::deep_short_row_csv_keeps_visible_coloring_after_context_gap`
- `engine/test_support.rs:665`, `expected viewport update: Timeout`:
  - `engine::runtime::system::tests::split_focus_and_close_pane_commands_update_the_layout_tree`

## Candidate found by the ADR 0749 S1-B qualification (2026-12-11)

Found on bigfoot in Product CI's nilket lane, in `toron-core-r0-s1b-r3-run1` (SHA256SUMS `f8064fb1`) at `92f65f36`. That commit changes nothing under `nilket/crates/wendelon/src/network`.

| ID | Test | Rate | Symptom | Hypothesis / finding | Status |
|---|---|---|---|---|---|
| PD-36 | `mutation_integrity_pins::delete_identity_replay_returns_original_counts_and_does_not_delete_a_different_key` and `mutation_integrity_pins::configured_tenant_replay_is_tenant_isolated` (toron `sql_listener_test`, Product CI's nilket lane) | 1/1 for each in `toron-core-r0-s1b-r3-run1` (binary: 39 passed, 2 failed). Both passed in the 14 earlier logged nilket lanes, including `pd-fixes-gate-g1-r4-run1` and `toron-core-r0-s1a-r6-run1`. | The DELETE reports one row, and its committed outcome resolves `Present`, `OK`, `Committed`, but with `delete_counts` `None` instead of `Some([1, 0, 0])`. In the first test, the original caller's first resolve fails (`:3538`). In the second, the original tenant's read passes (`:3771`); the replay tenant's `resolve_mutation` fails (`:3790`). | A mechanism found in code; the run's event order is not established. The foreground write completes the pending delete with its counts and then removes the witness and its counts. A reconciler or duplicate replay that loaded the record earlier then takes the free claim and finalizes it again with no counts hint (`data_server.rs` `try_reconcile_pending_record_once`). The counts lookup finds nothing, and `MutationOutcomeStore::upsert` replaces the terminal outcome with `delete_counts: None`. The retained run directories are kept in `toron-core-r0-s1b-r3-retained`. | Open. ADR 0153 (Wendelon) is proposed. |
