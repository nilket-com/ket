# ADR 0162. Takeover and settlement do not wait for a build

## Status

Accepted on 2026-12-17 (3/3), on main 26673dad plus ADR 0161. Lands before the ADR 0164 bench goes on. Numbered by the order of landing: drafts and evidence call the probe 0162, the split 0163, the survivor check 0164 and the lost UPDATE 0161.

## Evidence

**Proved by the RED test** on 26673dad (`dc22-ordered-evidence/adr0162-red-review-r1`, SHA256SUMS 283e766b). The holder of a range is stopped, both survivors are held at `CertificationStep`, and 31 directed CUTs keep the clock gate open. In 12 s the range is due for takeover in 19 of the observations, and nobody takes it. Once only the leader is released, it takes the range over and a write commits, while the other survivor is still held.

From the code on 26673dad:

- One maintenance loop per node (`node.rs:3446-3540`) runs, one after the other: signer, retention, floor, takeover, resolve, settlement, CTAS, refused intents, generation proposals, replacement, then validation of the base, activation, build and report, cleanup, debt sweep.
- Takeover is driven only by this loop, not by the lease renewer. If a holder dies while **every eligible survivor** builds, its ranges have no live holder until one of them has finished. One free eligible survivor can try the takeover, subject to quorum, clock gate and leases.
- Builds of tens of seconds were measured (ADR 0161), and their time grows with the data.

## Decision

1. **Control task:** signer, retention, floor, takeover, resolve, settlement, CTAS, generation proposals, replacement, in today's order. It touches neither the persistent index nor the parent locks.
2. **Data task:** refused intents first, then validation, activation, build and report, cleanup, debt sweep, in today's order. The sweep of refused intents belongs here because it reads all intents from the index and holds a parent stripe across an index write. In the control task it would wait for an activation again.
3. **No step relied on a result of the other half that is not checked again where it counts.** That is the result of the two censuses (Codex e6d39d47, Gemini 01a28338-bf80): reports are verified when they are applied, a pending target fixes its cut and its retention, every parent up to the cut is terminal. A report still goes through the stop-aware proposals.
4. **Stop.** Each task has its own step word and the same stop signal. All are signalled before one is awaited, under the one absolute drain bound of today. Of the two, only the data task holds lifecycle permits. A forced abort makes the shutdown return an error, as today. The clean record on disk says only that the storage writers have ended: an interrupted permit revokes it, as today, and the abort of the control task, which writes no storage, does not.
5. **Test time.** A requested pass is answered when **each** task has finished a pass that began after the request. Each task has its own ticket, and cleanup is recorded against the data task's. A test that holds a task after its next pass names the task. A test that relied on one pass doing control before data requests the two passes in that order. The production loops never wait for each other.
6. **Not changed:** formats, how a build works and what it costs, the order inside each half.

## Consequences (The "Negatives")

- A build now runs beside takeover, settlement, floor and replacement. Until now this happened only between different nodes.
- A replacement can supersede the target during a build. The work of that build is lost.
- The architecture guards for permits, stop order and biased selection have to check each task by itself.
- The split takes away a wait between steps. The two tasks still share the Raft state, the transport and the disk. It does not help against a build that never yields, and does not bound a shared lock.

## Verification

- **RED first:** the future lost holder first commits one write. Only an admitted write seals the placement, and an unsealed cluster has no takeover candidates, so without it the test would prove nothing. Then the holder of a range is stopped while **all** eligible survivors are held at `PauseStage::CertificationStep`. Directed CUTs keep the clock gate fed, so that ADR 0161 plays no part. On main the range has no live holder until one is released. GREEN: the takeover and a write to that range, while all are still held.
- A replacement during a paused build: once the target of the replacement has superseded the old one, the old report, correctly signed by a surviving reporter, is refused as `StaleGeneration`. After this one supersession `gid + 1` is built and committed.
- Settlement, floor and a refused intent during a held build: the first two go on, the third is done in the next data pass.
- An orderly close still waits for the build's permit and is recorded as clean (`an_orderly_close_waits_for_a_certification_step_and_records_clean`). A stop during a held step of either task names that step. A forced abort in the control task returns an error, and one in the data task under a permit leaves no clean record besides.
- The tests of the step order and the three architecture guards, for each task.
- The whole library suite. Then the load run again, with the ages of the samples and the place of each refusal in the log. What counts as a gap is fixed before the run.
