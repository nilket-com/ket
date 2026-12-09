# ADR 0149: a dense write hashes its rows outside the applied-state lock

The ADR 0146 lapse smoke (receipt `db455f0a8b3b`) ran 12 concurrent instances of `lease_budget::expired_positive_control_grant_is_reestablished_after_adjudication` on the GREEN binary, under the S1f quota with eight load workers. 11 passed. In instance 2, the fresh 4,096-row write completed 8.68 s after its release with `WriteStatus(26)`, WRITE_REFUSED. Its applied lease grants were about 1 s apart until log 26 (expiry `...673971`) and log 27 (start `...674116`): a 145 ms interval with no lease.

## What the code allows, and what the receipt shows

Line references are at `cc26193d`.

`WendelonStateMachine::read_state` (raft_storage.rs:5439) holds `inner.read()`, a tokio `RwLock<SmInner>` guard, for the whole closure it runs. Raft apply takes `inner.write()` (raft_storage.rs:5644, in `apply` at :5597). Two closures do row-proportional work under that guard:
- **Child admission.** `AdmittedPlan::admit` (child_writes.rs:472) runs the planning closure (child_writes.rs:2701) in `read_state`. `plan_child_keyed` then derives versions and the manifest over every row (child_writes.rs:709–713), or for a delete, `deletes::child_rows` and `deletes::child_manifest`.
- **Claim construction.** The coordinator runs `build_claim` in `read_state` (coordinator.rs:848). For each child group, `build_claim` calls `take_record_batch`, `child_versions_keyed` and `manifest_content` (coordinator.rs:282–319).

An apply on the same store cannot take the write guard while either closure runs. The lease manager resets its next deadline only after a pass completes (`run_lease_refresh_schedule`, data_server.rs:6626). So in the code, a planning guard held longer than TTL − tick, 3,000 − 1,000 = 2,000 ms in the fixture's configuration, can delay a renewal until the lease lapses.

What the receipt observed in all 12 instances, from each instance's log stamps and holder-read times:
- the time from the stamp of the grant live at the fresh write's second holder read to that read: 439–2,146 ms;
- the time from that read to the next grant's stamp: 987–1,001 ms in 12 of 12.

That pattern is consistent with the mechanism above. The receipt did not measure guard release, pass completion or any lock wait, and it does not record which command or branch refused instance 2's write. The causal account is therefore a hypothesis. The controls below test it prospectively, and the refusal evidence in the loaded check is keyed to the fresh identity.

The lease TTL, the renewal interval and every fixture setting stay unchanged.

## Decision: read the facts under the guard, hash after it

**Child admission.** In `plan_child_keyed`, every read of applied state comes before the row work, in this order:
1. the reservation, claim digest, ordinal and sender;
2. incarnation and plan membership;
3. for a holder, the lineage is open and the lease covers the range;
4. the recorded table descriptor.

The one later read is `secondary_index_admission_descriptors(&state.secondary_indexes, …)`, which never refuses. The retention gate runs before the call, in the closure.

The split keeps steps 1–4 and the retention gate under the guard, unchanged. It also reads the secondary-index descriptors there, and copies out an owned claim, descriptor and descriptors. Everything after the descriptor read then runs after release, as the same code in the same order on owned values:
- the delete branch (`child_rows`, `row_ids_of`, the generation check, `child_manifest`);
- for writes:
  - `child_request_meta`;
  - the append-only and section match, with its conditional `claim_rows`, row-bound and batch-count checks and decoding;
  - `child_versions_keyed`;
  - the manifest's `child.rows` and `child.content` comparison.

So every refusal keeps its scope, condition and precedence, and the plan is assembled exactly as before.

**Claim construction.** `build_claim` interleaves state reads and hashing per group, in segment order. The split keeps that order of outcomes. Under the guard, a facts pass walks the groups in the same order: segment, lineage, plan, holder and coordinator membership. It stops at the first group whose facts fail, keeping that failure. After release, the hashing pass runs the groups that passed in the same order, with `take_record_batch`, `child_request_meta` and the versions and manifest:
- a hashing error in an earlier group is returned before the later group's facts failure, as today;
- if every hashed group succeeds, the recorded facts failure is returned;
- otherwise the claim is assembled, and the final coordinator check runs last, as today.

The cfg(test) `verifier_reserve_witness::selected` is fed from the same guard. The facts pass captures each selected child's applied lease (`Lease::applied`) and `last_applied_log_id` as owned values, and the witness compares them with the assembled claim after release. There is no second, unrestricted state read.

**Ownership and ordering.**
- The secondary-index admission guard is still taken first and held through hashing and persistence (ADR 0108 D5).
- The state guard is taken second, only for the facts, and never held while the admission guard is acquired.
- No `&SmState` outlives its guard; every value used after release is owned or cloned. Cloning the claim adds a copy proportional to its children and, for a delete, its selection. That is accepted.
- Hashing still runs on the calling task. Moving it to a blocking thread is outside this plan.

**Concurrent state change.** While rows hash, applies now proceed. No decision relied on state frozen during hashing:
- The guard is already released before persistence, and before the Reserve proposal.
- Persistence re-reads the parent's status (`decision_allows`, child_writes.rs:1315), Finalize re-checks lineage closure, and Reserve apply validates the claim (`validate_claim`, decisions.rs:3422).
Implementation review cites each check on the exact tree, and the GREEN concurrent-change controls exercise them.

## Deterministic controls

Each control runs on the plan parent (RED) and the implementation (GREEN), and both trees carry the same cfg(test) seams.

**Seams.**
- **Pause.** One pause per site, armed for one store and one key, announced once the row work has begun. In RED it sits inside the `read_state` closure and blocks the planning thread on a std primitive. In GREEN it sits at the same step, after release. The pause is released by a guard whose drop releases it, so an error, timeout or panic on the controller side always releases it.
- **Apply observation.** It is armed for one store and records three things for one specific AcquireLeases entry, identified by its batch's range and lease descriptor:
  - attempt: apply reached `inner.write()`;
  - acquired: the write guard was obtained;
  - applied: the entry's response was produced.
  Traffic for other stores or entries is recorded separately and never credited.
- **Sequence.** Pause-announce, release, attempt, acquired and applied each take a number from one per-store sequence.

**Runtime.** The test runs on a multi-thread runtime with at least four workers. At most one worker is blocked by a pause. The AcquireLeases proposal runs on its own task, started independently of the pause controller, so it does not depend on the paused thread.

**Contention (per site; A child admission, B claim construction).**
1. Start one 4,096-row write on a one-voter store, and wait (bounded) for the site's pause to announce.
2. Propose one same-generation renewal, so the write's expected outcome stays commit, then wait (bounded) for its attempt.
3. **RED** is credited only when all of these hold:
   - attempt came before release;
   - no acquired was recorded before release;
   - a `try_write` probe made between attempt and release failed;
   - acquired came after release.

   The credited event is lock acquisition, not completed apply. A missing attempt or pause is a setup failure. An elapsed wait is never credited.
4. **GREEN** needs attempt, then acquired, then applied, all before release.
5. Both arms then release and require the write to commit.

**Concurrent change (GREEN, per site).** While the pause holds, propose the change the re-checks exist for, and wait for its applied event before releasing:
- **A:** a regrant past the floor that closes the holder's lineage. The write must not commit. Record the parent's recorded status, its cause and the index of the deciding entry.
- **B:** close a selected child's lineage before the Reserve proposal. Reserve apply must refuse the claim, with its recorded cause.

**Equivalence (unit).** On the same state and batch, the split planner must match the old one (the same `ChildPlan`, or the same `ChildRefusal` variant and payload) for:
- write, delete, append-only ordinals and repair identities;
- an append-only write without a section;
- a section on a non-append-only table.
The split `build_claim` must return the same `Claim` digest, or the same `ClaimStop`. That includes a two-group case where group 1 fails in hashing and group 2 fails in its facts: group 1's `INTERNAL_ERROR` must win, as today.

New test cases live in `tests.rs` modules.

## Evidence and landing

Approve this plan before authoring the RED tests and GREEN implementation. Qualify with:
- fmt;
- the fixed Clippy oracle;
- the complete architecture checks on the literal plan and implementation;
- the contention controls at both sites, the concurrent-change controls and the equivalence tests.

The loaded check is the ADR 0146 lapse smoke (`adr0146-lapse-smoke-r1`, unchanged), rerun on a stack carrying this ADR and the ADR 0146 amendment: the same 12-process wave, lease settings and 12/12 criterion. Its named target is a renewal lapse during dense planning. Each instance's stamp-to-read and read-to-next intervals are reported. A refused fresh write is reported with the recorded parent status, cause and deciding index for the fresh key and reservation. That is keyed to the fresh identity, and needs a print in ADR 0146's control, which is that ADR's change. A final record alone may not distinguish which command or branch concluded it, and the report says so. One wave, no automatic repeat.

`db455f0a8b3b` stays sealed as the STOP that found this defect. ADR 0146's amendment, the combined stack, the next full S1f gate, Stack Product CI and publication each have separate votes.

## Post-gate amendment: the architecture guards

Gate `stack-s1f-0146-0149-r3` (receipt `bc1109569367`) failed two `wendelon::architecture_test` guards. One failure, the ADR 0077 manifest, comes from this ADR. Reviewing the other failure, whose cause is the ADR 0146 amendment's selector, found a second defect from this ADR: a guard that passed while checking the wrong code. The qualification above required the complete architecture checks, but the build and control packets ran only the library tests, so neither was caught before the gate.

**The ADR 0077 manifest.** `adr077_data_server_source_concatenates_submodules` pins the production source files under `network/data_server/`. This ADR added `row_work_pause.rs`, the `cfg(test)` pause seam that the contention controls arm. Moving it under a `tests.rs` path would hide it from the crate-visible callers it serves. Instead, the manifest names it deliberately, with a comment that it is this ADR's test-only seam.

**The apply-lock literal.** `snapshot_lease_writers_do_not_await_local_publication_locks` finds the apply's lock by the literal `let pending_checkpoint = {` immediately followed by `let mut guard = self.inner.write().await;`. On the base, that literal occurs twice: once for apply and once for install. This ADR put the `cfg(test)` `Attempt` record between the two lines, so only install's occurrence was left. The guard still passed, but it inspected install where it meant apply. The `Attempt` record moves to just before `let pending_checkpoint = {`. It is still recorded before the apply awaits the write guard, and only the block's opening lies between them. The literal is byte-identical to the base again. The guard's selector is hardened separately in the ADR 0146 amendment's change; this ADR does not depend on that.

**Controls.**
- **RED** on the implementation commit (`d31df799`): the manifest guard fails with exactly `row_work_pause.rs` added, and the apply literal occurs once.
- **GREEN:** the full `wendelon::architecture_test` passes, the literal occurs twice, and `Attempt` still comes before `Acquired` in the GREEN contention controls at both sites.
- The RED contention arm is unchanged, because its pauses and the `Attempt` placement relative to the lock are unchanged.
- From now on, the combined-tree qualification runs the full `architecture_test` before an expensive gate.
