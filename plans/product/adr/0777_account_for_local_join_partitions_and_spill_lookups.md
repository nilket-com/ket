# ADR 0777 — Account for local join partitions and spill lookups

Draft 8 for review, 2026-12-31. ADR 0774 landed on main at `90817714c4d4afd737d32f0ff6269a26c80c145b`. This base leaves the join data listed below uncounted during use. ADRs 0777 through 0780 must be implemented before ADR 0775 enables local collect.

## Decision

Use the existing local ledger under ADR 0774 D3. Keep private owners with their data through the last use or transfer. Expose borrows and explicit transfers so a caller must deliberately release a lease. Add no server accounting, buffer walks or locks. Preserve order, cancellation checks at least every 1,024 iterations and ADR 0773 cleanup. Lines refer to the base.

1. **Selected partitions.** Both selectors in `streamed_spill.rs` drop their column leases on return. Return a private batch owner carrying those leases through estimation, writing and probing, including awaits. Cover `streaming.rs` 8475, 11671, 11818, 12076, 12477 and 12508. An exchange lease covers only the input to a second selection. Replace the manual reacquisitions at `streamed_spill.rs` 439 and 825 with this owner.

2. **Spill lookups.** In `spill.rs` charge both hash copies (1416, 4266), compact reference expansion (1187), page number copies (474) and decoded row lists (884–900, 5826). Decode directly into one charged accumulator across pages. Reserve before growth, count overlapping allocations and reconcile actual capacity. Move storage and charge together into the consuming iterator, preserving exact remaining length and release on partial drop. Keep misses and inline singletons allocation free. Leave borrowed loaded-index hits borrowed.

   For a local copied hit, reserve the entire `LocalLookup` header before allocating its box. The header holds the charged vector, position and header reservation. A refusal releases the vector. The header reservation ends when the contents drop, just before the box storage is freed. Include the header in exact-fit and one-byte-under tests. Server copies use the ordinary vector without a box.

   Validate and downcast Int32 and Int64 keys once per probe chunk on the server and locally to offset lookup overhead. Apply this to `visit_projected_streamed_spilled_inner_join_chunks`, `visit_streamed_spilled_inner_join_chunks_profiled`, `visit_partitioned_spilled_left_outer_join_chunks`, `probe_streamed_spilled_left_semi_join`, `visit_streaming_spilled_left_outer_probe_batch` and `fold_projected_streamed_left_semi_grouped_aggregate`. Preserve generic and null-safe handling. Validate only nonempty chunks. Preserve the errors for wrong types and the behavior of empty batches.

   In residual semi and anti joins (5425–5460), borrow the held preserved rows. Charge grouping trees, group vectors and existence row lists through the page visit. Hold decoded and restored batches through predicate evaluation. Acquire each destination before releasing its source. Reuse the caller's bitmap reservation.

3. **Optional scan build.** At `streaming.rs` 13103 apply `try_local` only to the optional resident push. On local memory refusal drop the entire resident prefix, finish estimating and return the full estimate with no resident batches. Let the existing eligible spill route rescan before output. A small estimate may skip partitioning but still allow ordinary scan spill. If no spill route is eligible, preserve the match-filter restrictions and return to the ordinary executor once (10537). A refusal there is the final typed memory error. No second fallback or loop. Propagate cancellation, I/O, spill budget and required allocation errors.

4. **Projected spill columns.** Charge each missing default at construction in `streamed_spill.rs` 1552 and `streaming.rs` 6920, 7739 (loaded worker), 8051 and 8224. Charge unmatched right nulls at 8296. Private constructors in `streamed_spill.rs` return an array with its lease, including restored defaults at `spill.rs` 5509 and the already charged nulls at `streamed_spill.rs` 1811. Keep owners in pending maps, then transfer into the output holder before release. Add an inline source check over the three join files allowing direct calls to `default_array_for_unused_column` and `new_null_array` only inside these constructors.

## Acceptance

- For each missing charge, add an inline test that fails on the base because it wrongly admits live data over budget. Independently calculate simultaneous capacities. Where needed make another reservation inside the consumer. Test exact fit and one byte under, including a wide unused column and null fill. Check the memory error's producer, combined request and limit, no partial output, bounded peak and release to baseline on success, refusal, cancellation and early drop.
- Exercise both selectors, exchange re-selection, writer and probe overlap, hash and compact duplicates, single and synthetic multiple pages, malformed input, projected residual semi and anti joins, and loaded worker output. Check ordered rows and spill cleanup.
- Hold unrelated live bytes so a later resident push fails below the full estimate cap. Require prefix release, complete estimation, actual spill and identical rows where the base aborts. Separately force an ineligible spill with a residual and verify one ordinary attempt and final typed refusal. Inject cancellation and non-memory errors.
- Run the ADR 0774 standard checks, focused 0777 tests and standalone `toron-tpch`. Test key parity on all-NULL chunks, offset slices, generic and null-safe keys and wrong primitive types.

### Earlier server measurements

All ratios in this section compare candidate time to `90817714` in isolated processes on micro. The original decision used the median of 12 alternating pairs after one warmup per executable. A ratio above 1.02 failed. The four columns below cover many matching rows, an Int64 spilling inner join and two spilling joins with a residual predicate.

| Source | Many-match | Int64 inner | Semi | Anti |
| --- | ---: | ---: | ---: | ---: |
| 2, including the empty-selection fix | 0.990103 | 1.034444 | 0.961677 | 0.944253 |
| 3, restoring server vector copies and consuming iterators | 1.006762 | 1.033747 | 0.958567 | 0.960523 |
| 5, returning borrowed primitive index hits | 1.007157 | 1.024888 | 0.961012 | 0.959809 |

All three failed the Int64 inner case. Splitting source 3 gave 1.016861 for the lookup changes and 1.003573 for the rest. The same executable against itself gave 1.000538. Source 6 added the primitive check once per chunk to the inner loops. Its preliminary TEXT ratio was 1.007720 and its Int64 LEFT OUTER ratio was 1.024985. That failure led to extending the change to the outer probe, then to six loops. Sources 1, 4 and 7 have no separate timing result.

### Server measurements on source 8 (S), the six-loop revision

The TEXT observations ranged from 1.0077 to 1.0257 against `90817714`. Both the code and the benchmark harness changed between those measurements. The later harness also covers plain LEFT SEMI. The cause of the spread is unknown.

The only extension used unchanged binaries for TEXT. The original 12 pairs gave 1.025708. The new 48 gave 1.014658 and all 60 together gave 1.015543. The 24 identical-binary pairs gave 0.995101. The control had to fall within 0.99 to 1.01 and both the 48 and the 60 had to pass 1.02. No further extensions are allowed.

The Int64 LEFT OUTER ratio was 0.991855, plain LEFT SEMI was 0.995086 and many-match was 1.003026. The Int64 inner spill failed at 1.025326. Measurements stopped there, before residual joins and before the separate comparison with `16a13f2a` for accounting alone.

### What the timing results establish

On micro, none of the 12-pair comparisons established the effect to 1% precision, whether they passed or failed. This applies to the initial, third and fifth implementations, the separate lookup and complementary changes, the identical-binary comparison, both preliminary spill cases and all five cases measured on the six-loop revision. The 48 additional TEXT pairs also used one measured execution per process. Neither those pairs nor their combination with the first 12 establishes 1% precision. Retain the original decisions and limits.

The fastest of 40 measured executions after three warmups is the best observed warm run. It does not prove that the run was undisturbed. Report the final seven cases from one machine using a single method.

### Choosing the final source

S includes the primitive change in `16a13f2a`. A puts the retained local state behind one box. A0 removes the primitive change from A. B instead lets primitive server hits bypass the inner fallible result in S. These exploratory builds included a shared layout report. On micro the match value and iterator occupied 56 and 64 bytes in S and B, and 24 and 32 bytes in the base, A and A0.

The first 48 alternating pairs per variant on the Int64 inner case gave medians of 1.010394 for S, 0.971371 for A, 1.010247 for A0 and 1.031659 for B. A0 gave 0.998722 for LEFT OUTER. The 24 identical-binary pairs gave 1.008267. The single-execution measurements varied widely and depended on order.

The first warm method took the median of 40 executions after three warmups. Its two 12-pair identical-binary controls gave 1.016579 and 1.002004. The first missed the required 0.995 to 1.005 range. Adding six dependent multiply-XOR steps per row gave 1.012808 and 1.036123. On fresh data the fastest-of-40 method with 48 pairs gave identical-binary ratios of 0.997827 and 0.996522. With sixteen steps the ratios were 1.039029 and 1.030047, both above the required 1.01. This method passed both controls.

We counted user instructions for five processes per variant and case, each with 43 executions. The table gives differences between process medians divided by 43 × 262,144 probe rows. The reference pools ten base processes. Their maximum relative spread was below 0.007% in both cases. The times come from a separate rotation of 48 rounds per case. Each entry gives the geometric mean of same-round ratios with its 95% interval.

| Comparison | Inner instructions per row | Inner time | LEFT OUTER instructions per row | LEFT OUTER time |
| --- | ---: | --- | ---: | --- |
| S / base | −21.57 | 1.0140 (1.0054–1.0227) | −48.93 | 1.0097 (1.0037–1.0157) |
| A / base | −66.12 | 0.9894 (0.9835–0.9953) | −90.91 | 0.9871 (0.9816–0.9926) |
| A0 / base | −13.60 | 1.0034 (0.9971–1.0098) | −39.95 | 0.9927 (0.9863–0.9991) |
| B / base | −23.49 | 1.0306 (1.0232–1.0381) | −46.94 | 1.0128 (1.0070–1.0186) |
| A / S | −44.55 | 0.9758 (0.9672–0.9845) | −41.98 | 0.9776 (0.9716–0.9836) |
| A / A0 | −52.52 | 0.9860 (0.9797–0.9924) | −50.96 | 0.9943 (0.9888–0.9998) |

**Rule 1 was not met and remains unmet.** It required S to exceed the base instruction count and A to recover at least half the excess. S was below base in both cases. The earlier 1.025326 failure stands. Adding the estimated saving from A0 versus A to the S difference gives about +31 instructions per row for `spill_join` and about +2 for LEFT OUTER. This assumes independent effects across variants. Neither sum was observed.

The direct A versus S comparison shows that the box makes these cases faster. Why it does so remains unknown. A versus A0 supports keeping the primitive change. B gave no time improvement over S. We chose A after seeing these numbers, so a fresh measurement decides acceptance. Source 9 is A with a comment clarifying the header lifetime.

We retained two common slow phases on December 30 UTC. During qualification around 21:37–21:40, times rose from about 49 to 57 ms. From 21:57:07 to 21:59:05 all five variants slowed by about 15% on the inner case. Neither phase had a corresponding disruptive journal event.

### Final measurement on source 9

Use release builds on micro, pinned to CPU 3, with isolated in-memory fixtures. Check production source hashes before and after adding the separate harness. Omit the layout report and all diagnostic instrumentation. Require the same plan, schema, digest, row count and route, with spill writes and cleanup for spilling joins. The plain LEFT SEMI fixture reached `probe_streamed_spilled_left_semi_join` in the earlier route check. The residual fixtures enter the actual spilled stage with a predicate that accepts half of 65,536 rows. Both must return 32,768. The projected outer and grouped semi probes have no individual timings.

Each case is one session of 48 rounds. Rotate a reference, a second run of the same binary and source 9 by one position per round. For Int64 inner spill, Int64 LEFT OUTER and plain LEFT SEMI, append the primitive-only build of `16a13f2a` as a fourth entry before rotating. Each label then occupies each position 12 times. Use a fresh process for each, with three warmups followed by 40 executions. Divide each process minimum over the 40 by the first reference label's minimum in the same round, regardless of order. Report the geometric mean and a two-sided 95% Student interval on log ratios with 47 degrees of freedom, transformed back to ratios. Correlation between rounds can affect coverage. Use unrounded means for decisions.

A control outside 0.99 to 1.01 inclusive, a snap installation or refresh, a service manager reload or a concurrent build invalidates the session. Keep the data and repeat the whole affected case once. A second invalid session leaves the case unresolved. Retain all slow phases. No extension or retry for an unfavorable result. Every valid server ratio against `90817714` must be at most 1.02. For the three cases with the primitive change, also divide source 9 by the primitive-only time in each round. A geometric mean above 1.04 for accounting alone stops the run for a decision. The cumulative ADR 0780 limit still applies.

No server fixture takes the local `Retained` path. Measure `local_duplicates` last with the same method against S. This local spilling Int64 inner join has 262,144 rows per side, four rows per key and one quarter of keys in common. It emits 262,144 pairs. Report the result without a pass limit. A slowdown over 5% requires review before any push.

| Case | Source 9 / reference | 95% interval | Reference / reference | 95% interval |
| --- | ---: | --- | ---: | --- |
| Int64 inner spill | 0.988871 | 0.982784–0.994996 | 0.999312 | 0.994216–1.004435 |
| TEXT inner spill | 1.006869 | 1.004488–1.009255 | 0.998907 | 0.995151–1.002676 |
| Int64 LEFT OUTER | 0.993470 | 0.987144–0.999836 | 1.005207 | 0.997991–1.012474 |
| Plain LEFT SEMI | 0.978163 | 0.973018–0.983335 | 0.995370 | 0.991029–0.999731 |
| Many-match | 1.013702 | 1.012016–1.015391 | 0.999213 | 0.997308–1.001121 |
| Residual semi | 0.959664 | 0.954640–0.964714 | 1.001517 | 0.995949–1.007117 |
| Residual anti | 0.959644 | 0.955793–0.963511 | 1.000917 | 0.995687–1.006175 |
| Local duplicates / S | 1.021767 | 1.018044–1.025504 | 0.999477 | 0.996542–1.002420 |

All seven server cases passed on their first session. Many-match (`many_match`) was 1.4% slower than the base. At 00:02:54 UTC on December 31, logrotate restarted CUPS for less than a second during that session. The restart met none of the exclusion criteria, so the session counts.

In plain LEFT SEMI, all four builds slowed together by about 13–14% during rounds 2–7, 9–17 and 41–47, counting from zero. These periods ran from 23:46:12 to 23:47:24, 23:47:36 to 23:49:24 and 23:53:24 to 23:54:50 UTC on December 30. We kept every round.

The local duplicate-key join was 2.2% slower than S. Both builds refused the join at 24 and 26 MiB and completed it at 28 MiB with one spill file per execution. We used 28 MiB for both sessions. The first gave 1.022868 (95% interval 1.018966–1.026784) with a control of 1.001077 (0.996890–1.005281). Between 01:01:45 and 01:01:49 UTC on December 31, snapd requested five systemd manager reloads while mounting the CUPS snap. We retained that invalid session and repeated it in full. Only the replacement appears in the table.

| Accounting alone | Source 9 / `16a13f2a` | 95% interval |
| --- | ---: | --- |
| Int64 inner spill | 0.986854 | 0.982007–0.991726 |
| Int64 LEFT OUTER | 0.992381 | 0.986917–0.997875 |
| Plain LEFT SEMI | 0.983681 | 0.970428–0.997114 |

### Folder names and the timing results

After these sessions we found that the runner gave the reference, the control and the candidate folders names of different length. Path lengths move early heap allocations. In an ADR 0779 case the same executable took about 11.4 ms under one name and 8.1 ms under another, and the control does not show this because its name has a third length. The figures above stay as measured. We checked every server case again on December 31.

First we ran the original executables with the names of reference and candidate exchanged, eight pairs per case. A case passed if both assignments stayed within 1.02 and lay no more than 0.02 apart. The exchanged names gave 0.990529 for Int64 inner, 1.016884 for TEXT inner, 0.984414 for LEFT OUTER, 0.973186 for plain semi, 1.016663 for many-match, 0.967904 for residual semi and 0.954316 for residual anti. All seven passed. Within TEXT inner the four pairs that started with the reference gave 1.020468 and the other four 1.013313.

Then we measured the two cases closest to the limit in full, with paths, arguments and environment entries of equal length for all three labels and 16 lengths across the 48 rounds. The other rules stayed the same.

| Case | Source 9 / reference | 95% interval | Reference / reference | 95% interval |
| --- | ---: | --- | ---: | --- |
| TEXT inner spill | 1.012157 | 1.009559–1.014761 | 1.003931 | 1.000791–1.007081 |
| Many-match | 1.013436 | 1.011715–1.015160 | 1.000582 | 0.998870–1.002298 |

Both passed. Read these as a real cost: many-match and the TEXT inner spill are about 1 to 1.5% slower than before this change. The other five cases are not slower. From ADR 0779 on every runner uses names and paths of equal length.

## Scope and landing

Implementation paths under `nilket/crates/` are `toron-core/src/exec/join/{streaming,streamed_spill,spill}.rs` with inline tests and `toron-tpch/src/main.rs` for shifted line numbers only. Leave `exec/join.rs` and existing guards unchanged. Defer chunked residual evaluation, splitting the resident spill index across build groups and serial replay after parallel join memory refusal.

Keep all four plans under review through landing. Start the assembled series with a separate `docs: adr 0774` commit adding one header sentence, “The local memory limit is incomplete until ADRs 0777 through 0780 are implemented.” Claude inserts the accepted 0775 and 0776 plans alone. Then add this plan alone and two `impl: adr 0777` commits. First commit the primitive probe change and its tests alone, then the accounting and its tests. Each must compile independently. All commits are signed and subject only. Require `ci/commit_subjects.py` to return `PASS` on the assembled series.
