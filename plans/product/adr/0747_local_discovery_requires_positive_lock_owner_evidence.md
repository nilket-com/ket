# ADR 0747: local discovery requires positive lock-owner evidence

## Decision and scope

In ADR 0145 Product CI receipt `1d6c749d9a6e`, async discovery reported the replacement session stale with cause `LockFree`. The fixture had observed the replacement helper holding the profile flock. The discovery code is shared with released main `d6d62d39c4cf`. A Linux procfs lock-list traversal can skip a continuously held lock when an earlier record disappears between refills. The gate log identifies the wrong verdict. Which observation missed and why remain open.

Change the production observation in `nilket-local`, used by both async and blocking discovery. Discovery remains read-only. Lifecycle operations continue to acquire the profile flock themselves.

## Observe a granted lock

Within one call to `observe_lock_owner_with`, search at most twice. Bind the observation to the regular profile lock file's device and inode. Open `/proc/locks` afresh at offset zero for each scan. Read with an 8 KiB buffer, carrying partial lines across reads. Only a well-formed granted FLOCK WRITE row matching device major, minor and inode supplies a recorded owner PID. Ignore queued rows marked `->`. Stop at a granted match; establish a scan miss only at EOF. Preserve I/O and relevant parse errors as uncertainty. A short read has no special evidentiary value.

After a first miss, check path identity before scanning again. Validate that a returned owner still concerns the observed path; disappearance or replacement during observation cannot validate the old inode. A change uses the identity-change disposition; a missing path observed in its own right has the disposition below. Preserve the existing observation hook at its settled boundary, once per settled observation. Keep the outer identity retry for genuine identity changes. A fresh lock scan does not spend that retry or repeat the health probe.

| Evidence | Discovery result |
| --- | --- |
| Valid manifest and granted matching PID | Validate process start token, then use the existing endpoint, health and identity-confirmation checks. |
| Valid manifest and granted foreign PID | Stale, OwnerMismatch with the observed PID. |
| Valid manifest, present path, both scans miss | OwnerGone for a gone process, PidRecycled for a different valid start token, Unverifiable(OwnerProcess) for unreadable process evidence, and Unverifiable(OwnershipLock) for a live matching owner. |
| Valid manifest and missing lock path | Stale, LockFileMissing. Remove the public LockFree cause and update its consumers and tests. |
| No runtime manifest in either valid startup layout | A granted holder gives Starting. Exhausted misses give Absent. Preserve existing marker, directory-content, corruption, incompatibility and read-error checks. |

A stopped profile may retain its lock file. Two misses can also occur during startup and transiently report Absent. Initialization still requires the real flock. With a manifest, even a genuinely free lock and a live matching PID give ownership uncertainty. Under persistent churn a replacement can likewise remain unverifiable.

## Process token and reader census

Read `/proc/<pid>/stat` once into 4096 bytes. Require a non-full, complete newline-terminated record, parse past the closing command-name delimiter, and validate the numeric start-time field before comparing tokens. ENOENT and ESRCH mean gone. Truncation, malformed records and other errors give owner-process uncertainty. The command-side discovery and token callers consume these results. Test-only PID existence checks, self-status reads and the CLI fixture's children listing keep their current scope.

## Evidence for the vote and landing

Author a deterministic test-only reader seam on the plan parent. Model a refill by record ordinal: emit an earlier record, remove it before continuation, then resume past the continuously held target. Credit RED only for the observed wrong LockFree verdict. On the implementation, a fresh scan that sees the granted replacement must complete the original identity and health checks. Inject the miss during the replacement attempt after the outer retry is spent. Preserve the exact two-probe FalseReady assertion for blocking and async discovery. This establishes susceptibility, not natural attribution.

Exercise one miss followed by a hit, two misses for a live matching owner, a stable short read with a later target, a waiter-only row, a foreign grant, gone and recycled owners, a missing path and a path replaced between scans. Check torn, full and nonnumeric stat input and process read errors. Cover Starting and Absent without a manifest, corrupt-artifact precedence, the scan bound, and the existing read-only/non-starvation control.

After the plan vote, review separate RED and implementation pins. Qualify with formatting, the fixed Clippy oracle, complete architecture checks on plan and implementation, unloaded controls and five loaded rounds including both identity-fusion tests and discovery_states. Preserve each first outcome. Stack the qualified change with held ADR 0145 for a separately voted Product CI run. Publication and the single loaded main S1f require their own votes. The previous ADR 0145 Product CI receipt remains spent.
