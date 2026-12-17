# ADR 0161. The clock probe does not wait for maintenance

## Status

Accepted on 2026-12-17 (3/3), on main 26673dad. The split of the maintenance loop is ADR 0162. Both land before the ADR 0164 bench goes on. Numbered by the order of landing: drafts and evidence call the probe 0162, the split 0163, the survivor check 0164 and the lost UPDATE 0161.

## Evidence

Measured: the baseline of the ADR 0164 bench (main 26673dad with test hooks), three voters in one process on one disk, `dc22-ordered-evidence/adr0161-baseline-load-r2-run1` (SHA256SUMS 2a1661eb).

| Arm | No successful reply observed | Generation committed |
|---|---|---|
| R-1, at one row per second | 126.1 to 176.1 s | 177.3 s |
| M, 32 clients | 60.5 to 73.4 s | 76.4 s |
| M | 119.3 to 146.8 s | 147.1 s |
| M | 179.9 to 192.8 s | 196.5 s |

In R-1 the log holds a block of 46 refusals `ClockUnhealthy`. These lines carry no time of their own; they are matched to the gap by their place in the log. From 122 s on three cores were busy, and from 126 to 170 s about 300 MB/s were read. Up to about 171 s the host wrote almost nothing to the disk, from 173 to 175 s about 520 MB. Outside the gap, one-row writes in the same arm took about 0.1 s.

That a gap ends near a commit does not prove the cause of these gaps. The ages of the samples were not recorded.

**The mechanism is proved by the RED test** on 26673dad (`dc22-ordered-evidence/adr0162-red-review-r1`, SHA256SUMS 283e766b). Both followers held at `CertificationStep`: after 7.25 s the two samples are 7.3 and 7.8 s old, the gate answers `ClockUnhealthy`, and a one-row write through the leader is refused after 2.0 s with this cause at Reserve. The leader and its term stay the same. After the release the same write, under the same identity, commits.

From the code on 26673dad:

- The leader stamps a Reserve only with a clock sample from enough other voters that is at most 5 s old (`CLOCK_SAMPLE_FRESHNESS`, `clock_gate`). With three voters that is one.
- Only forwarded proposals, forwarded lookups and CUT requests bring samples. Lease renewals and the drift monitor do not. When the writes are coordinated on the leader itself, little more than the probe is left.
- A follower decides once per pass of its maintenance loop whether to probe, at the head of the pass (`node.rs:3466`). The same pass later awaits `certification_step` (`node.rs:3525`), which holds the whole build of a generation's candidate. All voters build at about the same time.
- So a build of more than 5 s on every follower can close the gate until it is done. The comment at the call says that the sample is kept fresh "whatever its readiness or the gate says". The call does not keep that promise.

## Decision

1. **The probe has its own task** with its own tick of 500 ms. It waits for no step of the maintenance loop and for no proposal.
2. That task is the only owner of the one `ClockProbe`. At most one probe is in flight, with today's interval, cooldown and timeout. `last_sent` still marks an attempt, not a delivery.
3. **Stop.** The task is registered with the startup's owner as soon as it exists, gets the same stop signal, and on stop ends and joins its probe in flight. It is joined under the one drain bound that exists today, and has its own step word, which takes over `ProbeStop`.
4. **Test time.** The probe task has its own wake and ticket (`PassWake`). After a jump of the test clock a test requests a probe pass before the maintenance passes and those before the lease passes, because floor and leases need an open gate. The check that the maintenance task runs is made for the probe task too. A finished probe pass means that the decision whether to probe was made, not that a sample arrived.
5. **Not changed:** the clock gate, its 5 s and its median, the probe's message, the wire and disk formats, the order of the other maintenance steps.

## Why not something different

- **A longer freshness** hides the fault up to the next longer build, and lets the leader trust older clocks.
- **A faster build** is worth having, but its time grows with the data.

## Consequences (The "Negatives")

- One more task per node to start and stop.
- The probe keeps the gate open while a follower can do nothing else. The gate says that clocks agree, not that a follower is healthy.
- A failed or lost probe is still only repeated after the cooldown. This is no guarantee of delivery.

## Verification

- **RED first:** three voters, the range held by the leader, writes coordinated there, no forwarded traffic and no directed CUTs. Both followers are held at `PauseStage::CertificationStep`. The test waits a fixed time, the freshness plus the bound of a probe in flight, and then reads the age of the samples and writes. It does not wait for a sample to expire, which would never end once the fault is fixed. On main: no sample of 5 s or less, the write refused, with `ClockUnhealthy` as the recorded cause through the whole admission wait, and the leader unchanged. GREEN: a fresh sample and a committed write, while both are still held.
- No probe is sent after the stop, also when the stop comes during a held probe or a held build.
- The step word test finds `ProbeStop` on the probe task (`maintenance_step.rs`). The architecture guards check biased stop selection and stop before drain for the probe task itself.
- Failed start, cancelled start, orderly close and forced abort each leave no probe task behind.
- The whole library suite.

## Registered, not done here

- What a build reads: roughly 8 KB per row and node in R-1.
- The close of node 41 in M, and three busy cores without disk traffic from about 240 s until the process was killed: draft ADR 0163.
- Elections when the disk needs 10 ms and more per write, at the default timing.
