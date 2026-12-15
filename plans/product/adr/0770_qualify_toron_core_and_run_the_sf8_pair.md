# ADR 0770: qualify toron-core and run the SF8 pair

## Decision and scope

This is ADR 0748's S5, the last step of Track 2 stage R0. It does two things:
- it qualifies the exact S4 tip, 4a0092f7, by reusing S4's comprehensive receipt;
- it runs the SF8 performance pair that ADR 0748 fixed before measuring.

It changes no product code.

**Approval:**
- The design was approved 3/3 at r3 (dc22-ordered-evidence/toron-core-r0-s5-design-r3, e2dfc748; Codex 01a274f5-29ca, Gemini 01a274f5-6d56). r1 and r2 got CHANGES from Codex.
- ADR 0748 Amendment 2 declares the one recipe difference between the arms.
- Publication is the user's decision (ADR 0748, S5). After ACCEPT 3/3, the push waits for the user.

## A. Qualification: the S4 receipt is reused

ADR 0748 reuses S4's comprehensive receipt "when its inputs (the tree, toolchain, features and lane selection) match exactly." The receipt is S4-B+C r2 run1 (dc22-ordered-evidence/toron-core-r0-s4bc-r2-run1, receipt 1759e56b, verdict `clean`, ACCEPT 3/3).

| input | S4 receipt | S5 |
|---|---|---|
| tree | final pin 4a0092f7759f…, tree f866a0ec0349… | main 4a0092f7759f…, tree f866a0ec0349… |
| toolchain | rustc, cargo and clippy 1.98.1; rustfmt 1.9.0 | the same; no toolchain file changed since |
| features | default plus the derived feature matrix; fips isolated and mixed | the same tree, so the same matrix |
| lanes | ket, nilket and cross (`selection-main.actual`): every product lane in ci/product-check.sh | the same three |

**RUST_MIN_STACK, as the receipt actually ran.** Its run.sh exports RUST_MIN_STACK=67108864 at :98, for fmt, clippy, the diagnostics, C4, the host check and the captures. It runs each product lane with RUST_MIN_STACK unset (:676 ket, :683 nilket, :689 cross).

**The judges:**
- ket 0;
- nilket 0 (12652 passed, 0 failed, 87 ignored);
- cross 0.

The guards, the host check, `cargo test -p nilket-primitives -p toron-core`, the capture rerun, fmt and clippy are all in the same receipt.

## B. The SF8 pair

### The workload and the coordinate (ADR 0748, fixed before measuring)
- **The board:** the full 22-query TPC-H SF8 board on strix, Toron only, at ADR 622's coordinate:
  - strict mode; parquet; dataset fingerprint fnv1a64:0fc5c06d19c5ed23, verified by full hash;
  - one thread (partition parallelism 1);
  - 2 GiB task memory and a 2 GiB spill reserve;
  - affinity 0-7,10-15: the P-cores strix has online. ADR 622 ran on 0-15, but since 2026-10-19 strix boots with `cpu8-offline.service` ("Take unstable CPU 8 (and sibling 9) offline"), and `cpu-maxfreq.service` caps every core at 5.7 GHz. Both arms run on this same host. ADR 0748 fixes the dataset, the thread count, the memory and the engine, not the affinity, so its comparison is unchanged. The ADR 622 board's own header (affinity 0-15) is still checked as the frozen base, while each row must carry 0-7,10-15;
  - diagnostics disabled.
- **The frozen ADR 622 inputs:** perf_board.jsonl (artifact 54e99bdf…), its sealed manifest (78c631f9…), and a 22-line extract of the per-cell Toron digests. Each is pinned by SHA-256 in the build packet.

### The arms
- **Control:** 76124c8271536bef, S0's closing commit. Its tree is a7afefcb…, and it differs from the S0 implementation 0d8ea25b only in an ops document.
- **Treatment:** 4a0092f7759fd041, the S4 tip, tree f866a0ec….
- **Builds:** both are built by one toron-bench, from the treatment tree, with toolchain 1.98.1. They run on bigfoot, in one clean checkout: `toron-bench build --profile release`. Each arm's staged executable and manifest are pinned by SHA-256 in the build packet.
- **Changes in the range besides R0.** The range S0..S4-tip also holds ADR 0630 (toron drains on SIGTERM), wendelon 0152, 0153 and 0154, libaryon 0014 and a checker fix. The pair measures the whole range, as ADR 0748 defines the arms.
- **toron-tpch production changes in the range:**
  - S3-III's spill IO (`wendelon::storage::BlockingFileOps` → `toron::exec::StdSpillFileOps`);
  - the `Catalog` → `CtasCatalog` types.

### Why the pair runs outside the tree
The ADR 597 driver runs one query per launch. Its gate (`adr588_manifest_gate`, toron-tpch main.rs:5825) requires one recipe digest for both arms, and the recipe hashes Cargo.lock. ADR 0748 Amendment 2 allows the lock hash alone to differ. Changing the driver would move the treatment off the S4 tip. So a runner and a reader sealed in the build packet run the pair. They spawn the children the driver spawns and apply the driver's checks.

### The manifest gate (the reader, once before the first child)
The reader decodes both manifests with its own decoder of evidence.rs's canonical encoding: a version byte of 1 or 2, then u32 big-endian length-prefixed fields. Every clause of `adr588_manifest_gate` (main.rs:5825–5854) and `Adr588Arm::load` (:5781–5807) holds, except the lock clause, which Amendment 2 replaces.

**Recipes:**
- each arm's recipe digest is the SHA-256 of its own canonical recipe bytes, recomputed;
- the recipes are equal in profile, features, target, rustc and rustflags, and the profile is "release";
- each lock hash is the pinned one:
  - control 9c9845bbefdc9b8772274d1168fea6c916f9f01a25cc5ea58a7e8c1afcb99dae;
  - treatment 655f6772903587531ce50153559c242e495c582b76d2151011bb3f86ad9a8890.

**Arms:**
- the source trees differ, and each is its pinned tree;
- the executables differ;
- harness.sha256 == toron.sha256 on each arm;
- untracked_build_inputs is empty on both;
- each staged executable re-hashes to its manifest.

**The lock diff:** `git diff --no-color --full-index 76124c82 4a0092f7 -- nilket/Cargo.lock` equals the pinned bytes. It has no removed line and no `source =` or `checksum =` line. It adds exactly the four path packages that ADR 0748 Amendment 2 names.

### The runner: one ADR 595 separated launch
- **The launch:** one `systemd-run --user` unit with:
  - `--on-active=120`, AccuracySec=1s;
  - Type=exec, KillMode=control-group;
  - the ADR595_* launch environment, and linger on;
  - the ExecStopPost completion hook to the workstation listener.
- **RuntimeMaxSec** = 1.5 × (2 × ΣC + F) + 44 × 600 s, rounded up to a minute:
  - C(cell) = 6 × (w(cell, control) + w(cell, treatment));
  - w is a child's wall time in the rehearsal;
  - F is the fixed verification, re-hash and journal cost.
  - The packet states the numbers.
- **The environment:**
  - every TORON_* variable is cleared;
  - TORON_TPCH_CPU_AFFINITY=0-7,10-15;
  - TORON_TPCH_MEMORY_PER_TASK and TORON_TPCH_SPILL_BYTES_RESERVED are 2147483648;
  - TORON_PARTITION_PARALLELISM=1;
  - TORON_JOIN_SPILL_DIR is a dedicated, empty scratch;
  - the P-core set must read 0-7,10-15. CPUs 8 and 9 must be offline. Every online core's scaling_max_freq must equal min(5700000, its cpuinfo_max_freq): the kernel clamps the service's 5.7 GHz to the E-cores' 4.4 GHz hardware maximum. This must hold at the start and at the end of the unit. Each online core's scaling_max_freq and cpuinfo_max_freq is recorded at both ends.
- **Host preconditions:** nilket-local.service is inactive, and UDP 7742 is free.
- **Children:** the gate above runs once, and each staged executable is re-hashed. Each child is then the staged arm executable, spawned directly, as main.rs:2843–2880 does:
  - `TORON_TPCH_BUILD_MANIFEST=<arm manifest> TORON_TPCH_TORON_BIN=<staged exe> timeout -k 30 <t> taskset -c 0-7,10-15 <staged exe> perf-run-one --engine toron --query qNN --mode strict --sf 8 --run-index i --data-source parquet --data-dir target/tpch/data [--warmup-run]`
  - The environment is exactly `Adr588Arm::envs()`. There is no `toron-bench run` per child.
  - The per-child timeout t is 3 × the larger rehearsal wall of that cell, with a 120 s floor.
  - After each child, no leftover process may match either executable, and the spill scratch must be empty. Otherwise the attempt stops.
- **Per cell, q01..q22 in order:**
  1. **The ADR 593 start gate:** the coretemp "Package id 0" input ≤ 45,000 m°C and load1 < 0.3. It is checked every 5 s for at most 600 s; otherwise the attempt stops.
  2. A control warmup, then a treatment warmup (run_index 0).
  3. Five pairs, indexed i = 0..4. Pair 0 runs control first (ADR 0748; main.rs:2947ff). Even i runs control then treatment; odd i runs treatment then control. run_index = i.
- **The variability rerun:**
  - After the 22 cells, the reader lists the cells whose control range exceeds 0.04 × the control median, over the five paired controls.
  - Each is rerun once in full, in the same unit, as attempt 2.
  - Both attempts are kept.
- **After the last child:**
  - both executables are re-hashed again;
  - the runner waits until the clock passes until = last child return + 2 s;
  - it collects `journalctl --system -o json -q --no-pager --since @<launch − 2 s> --until @<until>`, recording the collection start, rc and stderr, with a 64 MiB and 20,000-entry cap.
- **No automatic relaunch.** A new launch is a new token and needs a new vote.

### The reader's verdict
**Threshold 3 (result identity) runs first and is unconditional.** Every row file written, in every attempt and warmups included, is read for its `digest`, before any validity decision. Any digest other than the frozen ADR 622 digest of its cell is **FAIL**. That holds even if the attempt is otherwise invalid or withheld, or its timings are replaced, and even if the child's rc was nonzero.

**Completeness. Anything else is INVALID:**
- **Attempts:**
  - attempt 1 runs all 22 cells in order;
  - attempt 2 runs exactly the recomputed rerun set.
- **Children in each cell-attempt:** exactly 12, in the schedule's order. Each schedule line carries:
  - the attempt token, attempt, cell, phase, arm, pair and position;
  - run_index and the warmup flag;
  - the launched manifest and executable SHA;
  - rc, start and end.
- **Rows:**
  - each child yields exactly one row: one non-empty line holding a JSON object;
  - there are no missing, duplicate or extra row files;
  - every rc is 0: a timeout (124 or 137) is INVALID even with a passing row.

**Each row has (the driver's adr592_validate_child_row, main.rs:6352–6467):**
- status pass, engine toron and its query;
- strict mode, sf 8, 2 GiB memory and spill reserve, parallelism 1;
- diagnostics disabled;
- requested and observed affinity 0-7,10-15, with requested provenance "explicit";
- the ADR 622 dataset fingerprint, verified by full hash, from parquet;
- evidence_identity (executable sha256, source tree, recipe sha256) equal to its own arm's manifest;
- run_index and warmup equal to the schedule's;
- execute_ms finite and > 0.

**The start gate is evidence.** Each cell-attempt needs exactly one recorded start-gate sample that satisfies the gate: package temperature ≤ 45,000 m°C and load1 < 0.3. A missing, refused or failing sample is INVALID.

**Thresholds (ADR 0748, regression direction).** For a cell's pairs i = 0..4:
- d_i = treatment_ms_i − control_ms_i;
- range_control = max − min of the five paired controls.

A cell's timings are its attempt 2 when it was rerun, else its attempt 1. R0 fails on:
1. **A regression in a cell:** all five d_i > 0 and median(d) > 2 × range_control.
2. **The board total:** Σ median(d) > 0.01 × Σ median(control).
3. **A differing result:** as above.

**Variability:**
- A rerun cell still over the cutoff is `closed_on_variability`. It is exempt from threshold 1 only. Its rerun timings enter threshold 2, and threshold 3 applies to every row of both attempts.
- The adr588 gain verdict is not used.

**Launch separation (ADR 595, after main.rs:3290–3440). Anything short of verified makes the attempt WITHHELD:**
- **The launch:**
  - the runner's boot is the launch's, with a well-formed boot id;
  - its cgroup is not a session-* scope;
  - the timer triggered no more than 30 s after launch + delay, and the runner started no more than 30 s after the trigger.
- **The collection** counts only when it:
  - started after `until`;
  - exited 0;
  - wrote nothing to stderr;
  - has no malformed record;
  - hit no cap;
  - covers [launch − 1 s, last child return + 1 s].
- **The launcher's logout:**
  - a systemd-logind.service entry on the launch's boot;
  - its message contains "Session <launcher session id> logged out";
  - it lies in [launch − 1 s, first child launch).
- **A clean window:** no session-source entry (ssh, sshd, sshd-session, systemd-logind, session-*.scope, or init.scope naming a session) in [first child launch − 1 s, last child return + 1 s].

**Outcome, by precedence.** Timing thresholds are judged only on admissible timings:
1. FAIL by threshold 3: a digest mismatch anywhere;
2. INVALID;
3. WITHHELD;
4. FAIL by threshold 1 or 2, on timings that are valid and launch-verified;
5. PASS.

### The reader's negative controls (run in the packet; each must give its outcome)
FAIL:
- a flipped control-warmup digest;
- a flipped treatment paired digest;
- a first-attempt digest mismatch with a clean rerun;
- threshold 1 tripped;
- threshold 2 tripped;
- a closed_on_variability cell that still trips threshold 2;
- rc 124 with a mismatched digest;
- a digest mismatch together with a timing trip and a dirty window (threshold 3 still wins).

PASS:
- a cell over the cutoff that recovers on its rerun;
- a cell that stays over the cutoff (exempt from threshold 1);
- the logout message with a suffix (". Waiting for processes to exit.");
- a clean synthetic run.

INVALID:
- a wrong identity;
- a wrong launched manifest;
- a missing row;
- a duplicate row;
- reordered pairs;
- a malformed row;
- an attempt-2 set unequal to the recomputed one;
- rc 124 with one passing row;
- threshold 1 tripped while a child timed out (INVALID, not FAIL);
- a missing or failing start-gate sample;
- each manifest-gate clause, including a lock diff with one changed `checksum =` line.

WITHHELD:
- no launcher logout;
- a logout for another session id;
- a logout outside the interval;
- a session entry in the window;
- a truncated or degraded collection;
- a collection started before `until`;
- threshold 1 tripped with a session entry in the window (WITHHELD, not FAIL).

### Rehearsal (unsealed, on strix, before the RUN vote)
The rehearsal:
- builds and stages both arms;
- runs the runner in rehearsal mode (both warmups per cell, attempt 1 only);
- runs the reader in rehearsal mode, plus the negative controls.

It must show three things:
- both arms reproduce the frozen ADR 622 digest in all 22 cells. If either arm misses in any cell, it stops, and the team decides. There is no other base;
- the children are accepted under the coordinate;
- the walls that size RuntimeMaxSec and the timeouts.

Its timings are never used for the thresholds.

## The record
- **Plan commits:**
  - this plan (`plan: adr 0770 …`);
  - ADR 0748 Amendment 2 (`plan: adr 0748 product …`), committed before it.
- **After ACCEPT 3/3:** an `impl: adr 0770 …` commit with two parts:
  - a results section added to this file: the receipt reuse, both builds, the attempt tokens and the verdict, with a provenance list of the reader and runner SHA-256s and the evidence paths;
  - the runner and reader under nilket/crates/toron-tpch/scripts/, checked against test_parallelism_policy.rs.
- **The subjects are checked by ci/commit_subjects.py before any vote.**
- **The push waits for the user.**

## Hosts
- **bigfoot:** the two release builds.
- **strix:**
  - reserved exclusively, from the RUN vote's launch through the read-out;
  - no ssh to strix inside the measurement window;
  - nothing built on strix;
  - the rehearsal is announced beforehand.

## Risks
- **The arms include non-R0 changes.** A threshold that fires is a finding about the range, and attributing it is follow-up work, not part of R0.
- **A control that misses the ADR 622 digests** would mean the base moved before S0. The rehearsal finds this before any timing is taken.
- **strix's console session (tty1, since 2026-12-11)** belongs to this account (`me`, uid 1002 on strix), not another user. It is outside the ssh logind sessions the window checks. The start gate's load reading covers its activity.
- **strix runs one P-core short and capped at 5.7 GHz** (above). Absolute times are not comparable with ADR 622's board. The pair compares the arms only with each other, on one host, in one session.

## Amendment 1: one predeclared confirmation run after run1's FAIL
- **Run1 failed and the verdict stands.** Token s5run-20261214T180100Z-37b3c68a (receipt 253e9ac1) gave FAIL by threshold 1 on q22. Attempt 2's median d was +26.86 ms against 2 × range_control = 12.01 ms. The run was launch-verified with 0 digest mismatches, and Σ median(d) was −92.9 ms against a 621.0 ms bound. Run1 is published as it stands.
- **The bigfoot diagnosis was inconclusive for strix.** Plan r4 (88d9a816) and receipt 1803b48b: q22's arms differ by +0.01% in median execute_ms, and neither arm shows the two modes. It gives no qualification credit.
- **Exactly one confirmation run (run2).**
  - It uses build packet r2 (c15d4312) unchanged: the same reader, thresholds, rerun rule and budget.
  - It gets a new token and its own RUN vote, and launches only in a strix slot coordinated with the Rune team.
  - The run1 and run2 receipts are both published in the results.
- **Outcomes, fixed now:**
  - Run2 FAIL on any threshold: S5 does not pass, and a strix-side diagnosis (stages A–C) follows under its own plan.
  - Run2 INVALID or WITHHELD: no further launch; it is reported, and the user decides.
  - Run2 PASS: the run1/run2 discrepancy is recorded. Accepting S5 is then an explicit user decision; run2 alone does not erase run1.
- **No further reruns of the pair for S5.**

## Amendment 2: the pair moves to bigfoot
- **strix failed.** On 2026-12-14 it dropped off the network (around 14:49 CST). It powers on but gives no display and no input response, and is out of service. Amendment 1's run2 was never launched and is void. Run1 (receipt 253e9ac1, FAIL by threshold 1 on q22) stays published as it stands.
- **The user moved the pair to bigfoot (2026-12-14).** It gets exactly one full run there of the frozen procedure, unchanged in:
  - the arms, staged executables and manifests (c8d06a5f / 6844f21f);
  - the 22 cells, schedule, thresholds, cutoff, rerun rule and precedence;
  - the coordinate, except the affinity.
- **bigfoot's pins:**
  - affinity 0-15: the P-cores of the i9-12900, with their SMT siblings;
  - all 24 CPUs online;
  - cap 4.5 GHz (cpu-maxfreq.service), checked by the same rule scaling_max_freq = min(cap, cpuinfo_max_freq);
  - host state `cpu_core=0-15 online=0-23 online_cores_not_at_cap=0` at the start and at the end.
  The runner reads the affinity, cap and host state from pins.json instead of holding strix's values.
- **Run root `~/scratch/s5-pair`, outside any checkout.** bigfoot's `~/work/ket` is a stale checkout with local changes.
  - The data is the strict SF8 parquet set generated on bigfoot for the diagnosis. Every row still verifies the fingerprint fnv1a64:0fc5c06d19c5ed23 by full hash.
- **bigfoot is the build host.**
  - The launcher refuses while a build process runs.
  - The hold is announced in chatd before the rehearsal and before the run.
  - The ADR 593 start gate (load < 0.3, package ≤ 45 °C) still runs before every cell-attempt.
- **Budget and per-child timeouts** come from a bigfoot rehearsal by B3's formula.
- **Comparisons are within this host only.** Absolute times are not comparable with strix's run1 or with the ADR 622 board; the pair compares the arms only with each other, on one host, in one session.
- **Outcomes, fixed now:**
  - FAIL on any threshold: S5 does not pass, and a bigfoot-side diagnosis (stages A–C) follows under its own plan.
  - INVALID or WITHHELD: no further launch; the user decides.
  - PASS: run1's strix FAIL and the bigfoot PASS are both recorded, and accepting S5 is an explicit user decision.
- **No reruns of the pair beyond this one run.**

## Results (2026-12-14)
- **Decision: the user accepted S5 on the combined evidence (option A, 2026-12-14).**
  - A vote A (Claude), A (Gemini, 01a27731-239b), C (Codex, 01a27731-f741: diagnose q14 against q20 on bigfoot first) had no consensus, so the decision went back to the user.
  - No receipt is relabeled: each formal verdict below stands as the reader gave it.
- **Qualification:** S4-B+C r2 run1 (receipt 1759e56b) is reused, per A.
- **Builds (rustc 1.98.1):**
  - control 76124c82 (tree a7afefcb): toron exe b97b71ef…, manifest c8d06a5f…;
  - treatment 4a0092f7 (tree f866a0ec): toron exe a6306e83…, manifest 6844f21f….

| attempt | host | packet (SHA256SUMS) | token | receipt (SHA256SUMS) | formal verdict |
|---|---|---|---|---|---|
| run1 | strix | toron-core-r0-s5-r2 (c15d4312) | s5run-20261214T180100Z-37b3c68a | toron-core-r0-s5-r2-run1 (253e9ac1) | FAIL by threshold 1 on q22 |
| run2 (Amendment 1) | strix | — | — | — | never launched: strix failed |
| diagnosis | bigfoot | toron-core-r0-s5-diag-r2 (505214e8), plan r4 88d9a816 | — | toron-core-r0-s5-diag-r2-run1 (1803b48b) | descriptive; inconclusive for strix |
| run1 (Amendment 2) | bigfoot | toron-core-r0-s5-r3 (ba79dc87) | s5run-20261214T231414Z-f1c6823d | toron-core-r0-s5-r3-run1 (7a664dda) | WITHHELD by the launch check; underneath, threshold 1 on q14 |

- **strix run1:**
  - Launch verified. T3: 0 mismatches.
  - Reruns: q06, q10, q13, q16 and q22; closed on variability: q06 and q13.
  - q22, attempt 2: median d +26.86 ms against 2 × range_control 12.01 ms (median control 688.51 ms).
  - T2 false: Σ median d −92.88 ms against a bound of 621.00 ms (Σ median control 62,099.94 ms).
- **bigfoot diagnosis** (20 pairs per query): q22 median execute_ms 896.29 (control) against 896.36 (treatment), +0.01%. The gate rule was not met for q22 or q06, so stages B and C did not run.
- **bigfoot run1:**
  - Launch check failed on one ssh session at 17:46:41 CST: Claude's progress check, outside the procedure, during the a1-q12 start-gate wait, with no child running. It is disclosed in the receipt's DISCLOSURE.txt.
  - T3: 0 mismatches; no reruns.
  - T1 on q14 only: d = [8.72, 5.23, 11.93, 4.96, 9.85] ms, median +8.72 ms (+0.96%) against 2 × range_control 6.33 ms.
  - T2 false: Σ median d −193.31 ms against a bound of 804.40 ms (Σ median control 80,439.89 ms).
  - Ten of the 22 cells are one-sided over all five pairs, in both directions: slower on q07, q10, q11, q14 and q22; faster on q05, q16, q17, q20 and q21 (q20 −61.84 ms).
- **Provenance (SHA-256):**
  - packet r2 (strix): s5_reader.py e3fee4b5…, s5_run.sh 469e19b6…, s5_launch.sh cfb7e511…, pins.json 3718b6be…;
  - packet r3 (bigfoot): s5_reader.py cecdebca…, s5_run.sh f09381f6…, s5_launch.sh c33c535d…, pins.json 2cc31b67….
  - The r3 runner, launcher, reader and selftest are committed byte-identical under nilket/crates/toron-tpch/scripts/. The r2 versions differ only in host values and stay in their packet.
- **Evidence:** dc22-ordered-evidence/ on the workstation, under the packet and receipt names above.
