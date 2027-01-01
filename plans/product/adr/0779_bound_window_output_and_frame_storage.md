# ADR 0779 — Bound window output and frame storage

**2027-01-01 amendment superseding the earlier order and closing rules below.** All three reviewers accepted the reported failure without a preceding allocator change, required the ADR 0775 library guide to disclose the slowdown and host control of settings, and retained the closing exception only for `value_calls` under unchanged glibc, subject to the two review thresholds in ADR 0781.

Draft 12 for review, 2026-12-31. Target the accepted head of 0778. Line references use the 0774 tree at `90817714c4d4afd737d32f0ff6269a26c80c145b`, identical in Toron to the audit at `e09e5b21`. Apply 0777, 0778, 0779 and 0780 in order, all before 0775 enables local collect.

**The default value_calls timing gate failed.** In a fresh process running only this query on 196,609 rows, source4 took about 30% longer than 0778 with glibc defaults. The paired median-time ratio was 1.304196 (95% interval 1.223059 to 1.390716). The mean paired cost was 2.95 ms per execution. Taking the median of the process medians separately for each build gave 8.52 ms for 0778 and 13.54 ms for source4. These summaries differ because the paired comparison matches each process to its counterpart before averaging. The fastest-run ratio was 1.051973 (0.965830 to 1.145798). Both estimates exceed 1.02.

**The three reviewers voted unanimously to accept this failure.** On 2026-12-31 the user delegated the decision with the words “decide the slowdown by vote too”. The reviewers voted separately to accept the figures above for source4 patch `d0cdbe28` and to allow the same case in the closing comparison. Both decisions apply only to value_calls under unchanged glibc. The allocator work must precede activation of local collect in ADR 0775. If that order changes, the reviewers must vote again on accepting the 0779 failure.

## What a host program can experience

The query combines LAG by two with a cast default and FIRST_VALUE. A dedicated process can keep paying the cost. Repeating only this query showed no reliable fading through execution 400. Over calls 101–400 the median paired ratio was 1.148962 [0.911867, 1.604160]. The separate medians were 8.48 and 13.40 ms. This interval includes 1. The size and direction of the effect depended on the process layout.

Each of 16 equally matched layouts used a different padding width in bytes. The table groups the observed late ratios by width. In 5 of 16 layouts, source4 took about 1.60 to 1.64 times as long as 0778, adding about 5 ms per execution. In those layouts the slowdown persisted through calls 101–400 without fading. We did not measure beyond 400 calls.

| Padding bytes | Widths | Source4 / 0778 | Median minor faults per call, 0778 then source4 |
| --- | ---: | --- | --- |
| 8, 12, 16, 20, 28, 56 | 6 | 0.902 to 0.984 | 0 then 0 |
| 0, 4, 24, 44, 60 | 5 | 1.108 to 1.172 | 4,384 then 7,120 to 8,057 |
| 32, 36, 40, 48, 52 | 5 | 1.595 to 1.641 | 0 then 7,312 to 7,728 |

The slow state, identified here by a median of more than 1,000 minor faults per call, occurred at five widths on 0778 and ten on source4. The counts describe the observed layouts. They do not estimate how often users will see a slowdown.

### Earlier queries in the same process

The separate history experiments used glibc defaults and 16 matched layouts per history. Each ratio is the median across layouts of the paired process medians. Brackets give the fourth and thirteenth order statistics. The times are separate medians of those process medians in milliseconds. Each history below ran before 100 target calls. Only calls 41–100 decided the late effect.

| Earlier queries | Source4 / 0778 | 0778 ms | Source4 ms |
| --- | --- | ---: | ---: |
| Grouped sum, filter with projection, inner join, release inputs | 0.919243 [0.914793, 0.932839] | 15.32 | 14.05 |
| Same three queries, host keeps both tables | 0.926564 [0.888990, 0.936424] | 15.33 | 14.14 |
| Windows only, singletons, GROUPS edges and peer | 0.981714 [0.973546, 1.004458] | 14.17 | 13.85 |
| SF 1 Q01 | 0.925329 [0.919380, 0.934005] | 8.28 | 7.69 |
| SF 1 Q01, Q14, spilling join and peer | 0.912506 [0.905892, 0.920671] | 8.54 | 7.81 |

The first three histories used synthetic Arrow input without the TPC-H generator or its text pool. The two ordinary histories used inputs of 196,609 rows and left about 12 MiB free in the allocator arena before the first target call. The windows used 90,113, 65,537 and 196,609 rows and left 13.73 MiB free on 0778 and 2.66 MiB on source4. Both builds incurred faults in most late calls. The two SF 1 histories inherited about 733 MiB of free arena space from the generator. Their late calls had no measured execution faults. This limits what they tell us about an embedding program.

All five upper endpoints were at or below 1.02, meeting the prespecified rule for a bounded late effect in these histories. The three small histories are three samples. They provide no guarantee for other programs. These diagnostics leave the original gate result unchanged.

### Required follow-up before ADR 0775

Complete the allocator follow-up before ADR 0775 enables local collect. Evaluate mmap and trim thresholds at daemon startup against the default behavior, including retained memory and latency. Document in the library guide that host allocator settings and earlier queries can affect latency, including a persistent slowdown in a process dedicated to this window query. The library must leave the host allocator settings unchanged.

## Decision

Keep ADR 0774's one ledger, actual capacity, checked arithmetic, atomic transfer, typed combined-limit errors, cancellation and cleanup rules. Admit a completed array before the next kernel. Prepay retained containers including old and new storage during growth, reconcile obtained capacity and release only when dropped or transferred. Keep server behavior and public interfaces. Add no server ledger, server accounting checks, server buffer walks or dependencies.

Windows have no exempt site. Only ADR 0780 amends ADR 0774's exclusions.

## D1. Windows

In `exec.rs` 1830–2169 keep the current input, sort, boundary, rank and expression leases. Change 2174–2357 and 2639–2675 to build one typed output per aggregate call. Remove group and row array lists, repeat indices, peer takes and final concat. Reserve checked fixed-width capacity for all rows and validity before allocation, including physical rounding. Use a typed vector and explicit bitmap if an Arrow builder cannot expose its capacity. Account for lazily allocated validity at first need. Never charge slack that was not allocated.

Finalize to a nullable scalar with the same rules as `aggregate.rs` 4614–4686 and 4871–4953. Share the conversions. Support Int32/64, Float32/64 and Decimal128 with precision and scale. Preserve integer overflow, AVG rounding, NULL, empty COUNT and float extrema. Append once per ROWS, RANGE or GROUPS row. For the default frame repeat the scalar over the peer run, checking cancellation at the existing cadence even inside one long run. Keep output order and frame membership.

Keep charges for moved backing beside completed columns until `Charge::into_batch` transfers those bytes into the final output while other columns are still held. Merge only the bytes actually moved, with no second keep on that backing. Where finishing copies, admit the new column while the builder is still held.

- At 2364–2481 pay for the encoded ORDER BY key, each lower and upper encoding, offset literal and arithmetic column through conversion, and the returned slice vector. **RANGE casts occur.** `binder.rs` 4117 accepts mixed numeric types. An Int64 key with Int32 offset promotes to Int64 at `ir/execution.rs` 1212. Keep either cast at `expr.rs` 3242, 3247 from completion through arithmetic, including two-cast and error paths. Preserve temporal arithmetic.
- At 2682–2725 pay for GROUPS IDs and both growing edge vectors while constructing slices. Release construction-only buffers on return. The value_frame_slices helper calls the shared RANGE and GROUPS helpers and keeps the returned slices through index construction. It returns None for default and ROWS frames. For default frames borrow the partition starts and peer ends. Compute ROWS bounds one row at a time.
- At 2824–2949 build the UInt32 take index directly. Reserve the values before allocation and the packed validity bytes at the first missing position. Reconcile actual capacities and zero unused validity bits. Transfer both charges into one array lease before take. Admit the taken values while the index is live. For LAG or LEAD with a default, admit the literal and any cast as before, then derive the edge mask from the index validity and admit it before dropping the index. Keep in-range NULLs. Hold the mask, converted default and taken values through zip admission. Return a leased column even when the last operation is take.

The server uses the same typed builder in place of the old array lists, with identical rows and errors and no accounting. The server window timings below guard this change. In hand-built plans only, an unknown output type or an incompatible AVG or COUNT output can now fail in the builder before RecordBatch construction. The binder excludes those combinations.

## Acceptance

Before each fix add a regression that fails at the unpaid interval on the accepted 0778 base. For each new owner calculate the overlapping capacities independently, force exact fit and one byte under, and check the producer, combined request, collect limit, no partial result and return to baseline. Exercise cancellation, early drop, failed growth, registered aliases and copied validity. Removing each charge must fail its targeted test.

1. Cover one huge peer group, all singleton peers, a frame per row under ROWS/RANGE/GROUPS, mixed numeric offsets, peer ties, empty and null frames, multiple outputs, overflow and decimal rounding. Cover FIRST/LAST/NTH and LAG/LEAD with an offset, a cast default and IGNORE NULLS. Include cancellation during one long repeated run.
2. Run focused tests, ADR 0774 standard checks and standalone toron-tpch. Compare isolated release server processes to accepted 0778 for default, ROWS, RANGE, GROUPS and value windows, including one large peer group and singleton peers. Record plans, routes, row counts and digests. Use the qualified timing method from ADR 0777 with the prospective additions below. Run all six cases at all three allocator settings.

For each case run glibc defaults, then fixed mmap and trim thresholds of 32 and 64 MiB respectively, then both fixed at 128 KiB. Only the isolated runner sets them. The library never changes its host allocator. These are controlled comparisons. A running daemon’s allocator state remains unmeasured. Investigate process startup settings separately if needed.

Within each setting pin one CPU and rotate reference, identical-binary control and candidate for 48 rounds. Match path, argument and environment byte lengths across labels within a round. Pad the executable and working directory names by 0 to 60 bytes in steps of four. Each width occurs once in each order. In each fresh process take the fastest execution after three warmups from 40 measured executions. For each label count the processes with page faults at that fastest execution. For both minimum and median time per process report the geometric mean of same-round ratios and the two-sided 95% Student interval on log ratios. Retain all observations and report slow phases.

Decide on unrounded fastest-run ratios. A control outside [0.99, 1.01] or a named ADR 0777 disruption voids that session. Repeat the whole case at that setting exactly once. A second void leaves it unresolved. No other retries or extensions. A valid candidate ratio above 1.02 fails. A ratio at or below 1.02 with upper interval bound above 1.10 is undecided. Report the median first when the two measures diverge. If the fastest measure passes while the median interval lies wholly above 1.02, state that in the same sentence and notify reviewers before a landing vote.

Both fixed settings must pass. A failed or undecided default with two fixed passes still blocks landing unless all three reviewers explicitly accept the named case and figures under the delegation above. Keep the original result visible. ADR 0780 requires all 14 cases to pass in all three settings without exception. Its cumulative comparison uses 1.03 for all settings with matched and verified allocator thresholds across arms. After the allocator change, the separate unanimous closing vote allows only value_calls under unchanged glibc to exceed that limit. Report the figures even then. A closing median or fastest estimate above the corresponding 0779 upper endpoint given above requires fresh review by all voters, accounting for the change of reference from the 0778 tip to `90817714`. If the allocator change is refused or stalls, the original closing rules apply without exception. Leave 0777 and 0778 under their original rules.

A passing server timing limit means that the comparison detected no large slowdown. It does not establish 1% precision.

## Source checks through source3

The budget sweep in `adr0779::check` sees only new high-water marks. A charge below an earlier peak can disappear without changing the result. We therefore ran the focused suite on a scratch copy with one admission disabled per process. The script selected the existing no-ledger path only at that site and left the test module unchanged. We also removed each handoff separately. The source1 control passed all 35 tests. After the error-order and padding repairs we repeated the audit on source3. The control passed all 37 tests. All 28 changes failed their named test in both audits.

The table groups separate runs that share a detecting test. Each item in the first column was disabled on its own.

| Admission or handoff | Detecting test in `adr0779` |
|---|---|
| Output values | `one_large_peer_run` |
| Packed validity | `rows_first_null_in_second_bitmap_byte` |
| RANGE key, lower encoding, upper encoding, lower offset, upper offset, lower arithmetic, upper arithmetic, right cast, upper right cast alone, RANGE slices | `range_both_bounds_and_mixed_integer_offset` |
| Left cast | `two_range_casts_overlap_arithmetic_before_encoding_error` |
| GROUPS IDs, starts, ends, slices | `groups_edge_growth_and_returned_slices` |
| Default and ROWS slice allocation | `default_value_slices_survive_peer_resolution` |
| Targets, index | `lag_nullable_index_no_default` |
| Taken array | `lead_wide_take_holds_nullable_index` |
| Default literal, cast | `default_literal_and_cast_live_together` |
| Edge mask, zip result | `lag_literal_mask_zip_and_copied_validity` |
| Aggregate backing into the caller | `multiple_columns_transfer_once_and_early_drop` |
| Value lease into the caller | `aggregate_then_lag_and_first_transfer_value_columns` |
| Batch ownership when there is no aggregate | `rank_and_values_without_aggregate_keep_batch_lease` |

The index is hidden behind frame slices in some cases. LAG without a default makes the index itself set the peak. In mixed RANGE the upper offset need not set a new peak. Removing it changes the first refusal at the upper encoding limit from `window range upper` to `window slices`. The left cast is observable before the two-cast case reaches its encoding error.

The server regression for 11 nullable decimal rows compares the validity bytes and ordered IPC digest with the 0778 output. On source2 the last byte was `fd` instead of `05`. The logical arrays were equal but the digests differed. The builder now zeros unused bits at allocation.

## Preflight sizing and RANGE follow-up

The first warmup pilot used 24,577 rows for RANGE with offsets of two. `range_lower_index` and `range_upper_index` each scan from a partition edge for every row. This existing search can take quadratic time in the partition size on the server as well as locally. The pilot projected 134.5 minutes for RANGE alone and 139.4 minutes for all six cases. Track faster bound searches separately. ADR 0779 leaves the search algorithm unchanged.

Before collecting any measured rounds we kept the pilot and reduced RANGE to 2,049 rows. Some other warmups took under 5 ms, including a median of 1.84 ms for the candidate with singleton peers. We increased those case sizes to target roughly 5 to 50 ms per execution. No pilot results enter the comparison.

## Server comparison and proposed value-function repair

Source3 failed the original value-function comparison at 1.276971 against 0778, with control 0.998052. Exchanging the reference and candidate folder names in four diagnostic pairs gave 1.793445. Paths changed how much heap space the allocator returned between executions. The name lengths differed across labels, so the same-binary control could miss this effect.

In the confirmation the label, command arguments, executable and working paths and environment had equal byte lengths across arms within each round. We added 0 to 60 bytes in steps of four, repeating each of the 16 widths once per execution order. The result over 48 rounds was 1.345468 (95% interval 1.226715 to 1.475717), control 0.997650. The candidate was slower in 42 rounds. The three-round geometric means by width ranged from 0.718855 to 1.843359. This confirmation also failed. The other five original cases passed and retain their historical results.

A scalar default reduced work for sparse TEXT defaults but lost all 12 diagnostic rounds with all-default TEXT. Its value-function ratio against the current implementation was 1.091802. Delaying release of the uncast literal was slower in five of 12 layouts. Keep the existing default and cast behavior. Remove the temporary target vector and the default and ROWS slice vectors. At 196,609 rows this avoids two 3,145,744-byte target allocations and one 4,718,616-byte slice allocation across the two calls. Their lifetimes differ.

## Source4 checks

On source3, 16 of the 44 revised tests failed at the old memory boundaries. The literal byte and cast-error checks passed. On source4c all 44 passed, as did the separate transfer test in `exec/local/memory.rs`. The transfer test covers exact fit, a prior lease on the same array, excess credit, one byte short and the path without a ledger. The source4c removal audit passed its unmodified control and all 28 individual removals failed their named test. The following entries replace the value-function rows of the earlier table. The remaining checks still apply.

| Removed admission or handoff | Detecting test | Failed tests |
|---|---|---:|
| UInt32 values | `lag_nullable_index_no_default` | 16 |
| First missing index bitmap | `lag_nullable_index_no_default` | 9 |
| Index lease before take | `lag_take_shares_prepaid_validity_after_index_drop` | 14 |
| Taken array | `lead_wide_take_holds_nullable_index` | 16 |
| Default literal | `default_literal_and_cast_live_together` | 5 |
| Cast default | `default_literal_and_cast_live_together` | 3 |
| Edge mask | `lag_literal_mask_zip_and_copied_validity` | 4 |
| Zip result | `lag_literal_mask_zip_and_copied_validity` | 5 |
| Value lease into the caller | `aggregate_then_lag_and_first_transfer_value_columns` | 2 |
| Batch without an aggregate | `rank_and_values_without_aggregate_keep_batch_lease` | 1 |

The default and ROWS tests check first and last positions at the new exact limits. RANGE and GROUPS retain their paid slices alongside the index. A non-null primitive input lets Arrow share the index bitmap with the result. The 65-row case counts it once through take and after index drop. Eleven-row controls compare the physical slots behind NULLs, spare validity bits, decimals and UTF-8 offsets with source3. They cover LAG with and without defaults and FIRST_VALUE with an empty trailing frame. A supplied invalid default still fails at offset zero even when every target exists.

## Source4c diagnosis and revision

With the default allocator, the per-process median execution of value_calls slowed by 26.3% against 0778 (ratio 1.262906, 95% interval 1.142580 to 1.395903). The fastest-run ratio was 1.084468 (0.981906 to 1.197743), above the diagnostic limit. These were 32 paired comparisons over 16 widths in both orders. The slowdown in typical execution is visible even though some widths favored the candidate. Work stopped at this case.

The largest eligible anonymous mapping observed freed in the first warmup was 4,612 KiB for 0778 and 3,076 KiB for source4c. This is consistent with a lower dynamic trim threshold and more minor faults after the smaller allocations. In a separate one-pair-per-width diagnosis, fixing both mmap and trim thresholds gave ratios of 0.922153 at 32 and 64 MiB and 0.847371 at 128 KiB each. At 4,612 and 9,224 KiB the ratio was 0.939719 but varied from 0.504 to 1.660 across widths. Both knobs changed together. Those observations neither isolate trimming alone nor overturn the default failure.

Two architecture checks failed on source4c. Source4 restores the shared value_frame_slices function by extracting the RANGE and GROUPS dispatch and clarifies a validity-bitmap comment in a test. The guards remain unchanged. Use source4 for the prospective comparison.

## Source4 verification

All ten checks passed on source4, patch SHA256 `d0cdbe28e18e10a7ec8718cbedf8d1e33b77c79c5a0d3631708b53c216f00c9c` against the accepted 0778 source. The architecture suite passed all 2,174 checks. All 44 focused window tests passed. The core suite passed 1,591 tests and ignored two. It includes the separate transfer test. The ADR 0774 and 0773 checks, 57 integration tests, host check, formatting and diff checks, foreign-buffer test and standalone toron-tpch suite passed. The removal audit was repeated on this patch. The unmodified control passed and each of the 28 removals failed its intended test.

## Source4 server comparison on micro

Source4 was patch d0cdbe28 against 0778. We froze the rules b2ba6528 and manifest b4dc37be before preflight on 2026-12-31. Both arms matched the expected plans, schemas, row counts, ordered digests and Window over Exchange over Scan route. There were no spills. An independent calculation checked all 111,456 observations including warmups across 2,592 processes. All 18 sessions were valid on their first attempt.

The table gives candidate over reference geometric means with 95% intervals. The control uses the reference binary again. Faults count processes with at least one page fault on the fastest measured execution, in reference / control / candidate order, each out of 48. High fixes the mmap and trim thresholds at 32 and 64 MiB respectively. Low fixes both at 128 KiB.

| Case | Setting | Median ratio [95%] | Fastest ratio [95%] | Control fastest | Faults | Result |
| --- | --- | --- | --- | ---: | --- | --- |
| peer | Default | 0.998157 [0.992739, 1.003604] | 0.997847 [0.994050, 1.001659] | 1.006186 | 48 / 48 / 48 | PASS |
| peer | High | 0.993751 [0.990071, 0.997446] | 0.992690 [0.989597, 0.995793] | 1.002088 | 0 / 0 / 0 | PASS |
| peer | Low | 0.987461 [0.982299, 0.992650] | 0.988894 [0.983314, 0.994506] | 0.997787 | 48 / 48 / 48 | PASS |
| singletons | Default | 0.195720 [0.193497, 0.197968] | 0.190688 [0.188719, 0.192678] | 1.001817 | 45 / 45 / 48 | PASS |
| singletons | High | 0.152853 [0.152276, 0.153433] | 0.150100 [0.149630, 0.150571] | 1.004214 | 9 / 11 / 0 | PASS |
| singletons | Low | 0.194696 [0.194131, 0.195263] | 0.189839 [0.189331, 0.190348] | 1.001355 | 48 / 48 / 48 | PASS |
| rows | Default | 0.427283 [0.415332, 0.439577] | 0.437462 [0.425905, 0.449331] | 1.003514 | 20 / 16 / 48 | PASS |
| rows | High | 0.385307 [0.383706, 0.386915] | 0.384627 [0.382828, 0.386435] | 1.001693 | 2 / 2 / 1 | PASS |
| rows | Low | 0.418436 [0.408861, 0.428235] | 0.442231 [0.432699, 0.451972] | 1.005103 | 48 / 48 / 48 | PASS |
| range_offsets | Default | 0.960591 [0.955291, 0.965920] | 0.961117 [0.958663, 0.963578] | 1.001557 | 46 / 45 / 48 | PASS |
| range_offsets | High | 0.961093 [0.958220, 0.963974] | 0.962463 [0.960039, 0.964892] | 1.000496 | 16 / 14 / 11 | PASS |
| range_offsets | Low | 0.959992 [0.953997, 0.966025] | 0.961116 [0.957948, 0.964294] | 0.999390 | 46 / 47 / 48 | PASS |
| group_edges | Default | 0.510836 [0.505073, 0.516664] | 0.516354 [0.510126, 0.522657] | 1.000979 | 45 / 45 / 48 | PASS |
| group_edges | High | 0.501778 [0.492837, 0.510881] | 0.499003 [0.493207, 0.504866] | 0.997321 | 9 / 15 / 3 | PASS |
| group_edges | Low | 0.495305 [0.491221, 0.499423] | 0.495545 [0.486740, 0.504510] | 1.002983 | 48 / 48 / 48 | PASS |
| value_calls | Default | 1.304196 [1.223059, 1.390716] | 1.051973 [0.965830, 1.145798] | 0.999195 | 15 / 15 / 21 | FAIL |
| value_calls | High | 0.925099 [0.920558, 0.929664] | 0.926861 [0.923957, 0.929773] | 1.001858 | 0 / 0 / 0 | PASS |
| value_calls | Low | 0.848628 [0.846568, 0.850693] | 0.846930 [0.845243, 0.848620] | 0.999765 | 48 / 48 / 48 | PASS |

Only default value_calls had rounds where all three minima exceeded their session medians by more than 5%. The zero-based rounds were 10, 11, 26, 27, 28, 42 and 43, corresponding to 40, 44 and 48 padding bytes. All rounds remain in the comparison. The fixed settings show that the outcome depends on allocator behavior. No allocator setting was measured in a running daemon.

## Scope and landing

Commit only `plans/product/adr/0779_bound_window_output_and_frame_storage.md` as the plan. Change `nilket/crates/toron-core/src/exec.rs`, `exec/aggregate.rs` for shared scalar conversions and `exec/expr.rs` for range arithmetic. In `exec/local/memory.rs` add and test `Charge::into_array` using the same atomic transfer as `into_batch` because Arrow take can share the index validity with its output. Place the other inline tests in `exec/aggregate.rs` or `exec/expr.rs`. Keep `exec.rs` within its file limit. Preserve the architecture guards. No join edits.

Require plan approval before source edits. Commit after 0778. At most five signed `impl: adr 0779` commits, subject only. Require the assembled series to pass `ci/commit_subjects.py`.
