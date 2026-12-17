# ADR 0163. A rewrite checks its survivors in linear time

## Status

Accepted on 2026-12-17 (3/3), on main 26673dad plus ADR 0161 and ADR 0162. Found while the hang of arm M was diagnosed (ADR 0161, "Registered"). Numbered by the order of landing: the first drafts call it 0164.

## Evidence

**From the code on 26673dad.** `finish_compaction_with_replacement` (`storage/manager/compaction.rs:1649-1655`) checks before it installs a rewritten slab that no kept row is one of the reclaimed rows. For every kept row it walks through all rows of the slab. That is the number of kept rows times the number of all rows, synchronously on one runtime thread, without an await and without a stop check. An abort cannot end it. While it runs, it holds the maintenance publication gate and the slab's tier lock. The check is there since da2117e1f (2026-08-25), and ordinary maintenance rewrites and the recluster of a slab (`compaction.rs:1209`) use it too. A recluster reclaims nothing and still runs through all pairs.

**From arm M** (`adr0161-baseline-load-r2-run1`, 2a1661eb): each of the three nodes logged `CLEANUP … slab 0: debt 261, evidence 261, reclaim 261` once, and no other cleanup. This line is written directly before the rewrite. After it the log holds 602 refusals `ClockUnhealthy` and nothing else up to the failed close. From about 240 s on, exactly three cores were busy, with no system time and no disk traffic, until the process was killed at 1,800 s. About 544,000 rows had been accepted.

**Measured on the real path** (`dc22-ordered-evidence/adr0163-survivor-probe-r1`): one sealed slab with N ordinary rows, a certified cleanup that reclaims one row, release build without LTO.

| Rows | Rewrite |
|---|---|
| 25,000 | 1.2 s |
| 50,000 | 4.4 s |
| 100,000 | 15.5 s |
| 200,000 | 80.1 s |

Planning the same cleanup takes less than 0.4 s at every size. Three stack samples in the 200,000-row rewrite, 10 s apart, all show the same line: `compaction.rs:1653`, the inner walk of this check, called from `finish_certified_cleanup`.

**Not proved:** that this check is what hung in arm M. How many rows slab 0 held was not recorded. Four repeats of M ended normally, and none of them reached a cleanup. The log, the three cores and the time fit, and the defect stands without M.

A slab holds up to 64 MiB by default. The smaller the rows, the longer the check.

## Decision

1. The check builds the set of the reclaimed locations once and looks up each kept row in it. The set uses the `Eq` and `Hash` of `RecordLocation`, which compare the same six fields and leave out placement and partition. Rows are counted as records, as today, not as distinct locations. If nothing is reclaimed, there is nothing to look up. It refuses exactly what it refuses today, with the same error: another number of kept rows than declared, or a kept row that is reclaimed.
2. `ReclamationPlan::decide` (`certified_cleanup.rs:157`) compares every row that has debt with the whole evidence, which grows with the square of the debt. It uses `evidence_kinds`, which already solves this for the LSM path, by the position in the facts. The checks for ambiguity, table and protection stay as they are.
3. **Not changed:** what is kept or reclaimed, the order of publication, the locks, formats.

## Why not something different

- **Only moving the work to another task (ADR 0162)** keeps writes and takeover going, but leaves the data task without new generations and cleanup for many minutes, and a shutdown without an end.
- **Yielding or a stop check inside the loop** would make it possible to stop, but not faster.
- **Dropping the check** would give up a guard in front of a deletion.

## Consequences (The "Negatives")

- The set takes memory for the reclaimed rows of one slab while the check runs.
- A rewrite still has no stop check between its steps. Only the time of this one check becomes proportional to the rows.

## Verification

- **RED first, by counted steps as for `evidence_kinds`, not by time:** the steps of the check for N and 2N rows. On main they grow fourfold. GREEN: in proportion to the rows. For `decide` with N records and E evidence entries: no term N times E, only the sorting and the searches. The steps are counted on the path that production uses.
- The same answers as the old check, on generated sets: equal, one kept row too few, one too many, one kept row that is reclaimed, several copies of one key, tombstones, two rows of one frame, another placement for the same location, and one kept row twice while another is missing. The old check accepts the last case, and so does the new one.
- One certified cleanup of a slab with at least 200,000 rows through the real path, in a release build with the settings of the measurement above: the rewrite within 10 s. The old check takes 80 s. The bound was set before the first run with the new check.
- The whole library suite. The large cleanup above is the acceptance, not arm M: a run of M that reaches no cleanup says nothing about this change.

## Registered, not done here

- The join after an abort has no bound of its own (`node.rs:1757-1758`): a task that never yields still keeps a shutdown from ending.
- Other places that can grow with the square, for one key with very many versions in a slab (`compaction.rs:1820`, `relocation.rs:245-253` and `:322`), or with rows times range tombstones during a migration (`compaction.rs:795`). No sign that they played a part in M.
