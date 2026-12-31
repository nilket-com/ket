# ADR 0195 - A daemon whose Raft core has ended says so and ends

## Status
Built on main 90817714 and landed with ADRs 0190 to 0194. It closes DC-402. Product ADR 0009, section 4, is amended with it.

## Context
openraft ends its core on a storage error, or when the core's task panics, and publishes that in
`metrics().running_state`. No product code read it. In release a panic ends the process (`panic = "abort"`) and a supervisor
starts it again. A storage error did not: the daemon waited only for its stop signal.

**Forced on main, 6 of 6** (test f9468e30): after one failed log write a node calls itself ready for 2.7 s, then
"PrimaryRangeNotLeased" for good, which is its run-out lease and not the cause. A former leader still names itself as leader
40 s later. By reading, a node that holds no range stays ready. So one voter of three can be gone until a person looks.

## Decision
1. **What counts.** `Err(StorageError)` or `Err(Panicked)`, or a core that is gone without a word: the core has *ended on a
   fault*. `Err(Stopped)` is an orderly end: the node's own shutdown, or a start behind a persisted distrust fence, which
   stops Raft on purpose and stays up.
2. **Said first.** Readiness reads this before every other reason: `RaftCoreEnded`, and `leader_id` is null. A node behind a
   distrust fence keeps that fence's reason, because its Raft was stopped in order. If a core ends on a fault while the fence
   is up, the fault is named. The error's text goes to stderr and the log, not into the readiness answer.
3. **Then it ends.** The full daemon and the control-only one wait for the stop signal **or** the faulty end, arm the shutdown
   watchdog and run the ordinary shutdown. If both have come, it is a stop, also if the stop comes during that shutdown.
4. **Its own status: 87.** A storage close that cannot be proven stays 86. 1, 2 and 75 keep their meaning.
   `configuration.md` and `nilket local` name 87.
5. **The supervisor's limit must be able to trip:** `StartLimitIntervalSec=600`, `StartLimitBurst=5`, in `configuration.md`
   and in the packaged unit. A round is the restart delay, the start, some time of service and a shutdown of at most 85 s
   by default. systemd's default, 5 starts in 10 s, would never trip.
6. **A stopping daemon does not die of its own words.** A full disk ends the core and can hold stderr's file too, and
   `eprintln!` panics when it cannot write. In the stopping paths the words may be lost; the status is not.

## Rationale
A node without a core can neither vote nor write, and nothing in the process can start the core again. The way to start with
recovery exists and is tested: the next start. Ending in order keeps the shutdown's proofs, and the watchdog bounds it.
To stay up and only report was considered: it needs a person, for a fault that one restart often cures.

## Consequences
- One failed write costs a restart with recovery. Which storage errors should be survivable is not decided here.
- The limit counts every start, an operator's too. After five in ten minutes the next is refused until
  `systemctl reset-failed <unit>`. The packaged file is a template: no installed unit changes by itself.
- **A control-only daemon whose storage close cannot be proven now ends with 86.** It was 1. It is so at an ordinary stop too,
  as in the full daemon. This is by reading; a test is owed (DC-402 in the register).
- If stop and activation have both come, a control-only daemon stops. Before, it was either.
- Started by hand, the daemon ends and stays down.
- The process ends while clients are served by leases that still run, as at any stop.

## Verification
- RED f9468e30. Unit tests for the end of a core, the wait and the status.
- **A real daemon,** its file-size limit lowered from outside, no hook: 87 after 0.34 s on disk; it starts again on the same
  directory with its rows; an ordinary stop is 0.
- **A replacement that is still control-only:** 87 after 2.2 s on disk.
- **Three daemons, one ends for its log five times** (on the landing's product code, bigfoot alone, 3 runs on disk and 3 on
  tmpfs, all pass): the longest round 5.4 s, no refusal, one election in each run, in the first round. The first row took
  up to 1.2 s, the others up to 0.15 s, but the third round's about 5 s in every run. Each round writes the same row in
  every run and the same node fails, so this is probably the row in that node's own range, which another node can take
  only when its lease has ended (read, not checked). An earlier run on disk, beside two builds, failed once in three: both
  healthy nodes stood still at the same moments. It did not come again.
- Seven breakages, each caught by its tests. One was caught by two tests more than foretold: a stop that counts as a fault
  would hide the distrust fence's reason.

## Open Questions
- A real full disk; a disk that hangs without an error (DC-399).
- By reading: a stopping daemon that stalls in storage can stand for election once more. In the register, not part of this.
