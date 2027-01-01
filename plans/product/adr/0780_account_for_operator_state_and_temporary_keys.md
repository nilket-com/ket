# ADR 0780 — Account for operator state and temporary keys

**2027-01-01 amendment superseding the earlier order and closing rules below.** The three reviewers cleared closing without a preceding allocator change, using the original three settings and the sole default-glibc `value_calls` exception in ADR 0781, with the primitive-only build reserved for separate four-arm diagnosis of failed or undecided sessions that leaves the original verdict intact.

Draft 7 for review, 2026-12-31. Target the accepted head of 0779. Line references use the 0774 tree at `90817714c4d4afd737d32f0ff6269a26c80c145b`, identical in Toron to the audit at `e09e5b21`. Apply 0777, 0778, 0779 and 0780 in order, all before 0775 enables local collect.

## Decision

Amend ADR 0774's exclusions as specified below. Keep its one ledger, actual capacity, checked arithmetic, atomic transfer, typed combined-limit errors, cancellation and cleanup rules. Admit a completed array before the next kernel. Prepay retained containers including old and new storage during growth, reconcile obtained capacity and release only when dropped or transferred. Keep server behavior and public interfaces. Add no server ledger, server accounting checks, server buffer walks or dependencies.

The storage reader's current directly consumed decoded batch and transient work inside Arrow remain outside this operator audit under the Decision and D3 of 0774 (E and K in the inventory). This stops at retained copies, completed intermediate results and reusable scratch.

## D1. Ownership in shared join files

Start 0778 from the accepted 0777 head. Reconcile the sites by function after each step. **0777** owns both `select_join_partition_batch*` results, `spill.rs` lookup result iterators, `matching_preserved_rows` page work and `restore_projected_batch`, default and null columns in projected materializers and the optional resident push in `streaming.rs` `load_or_estimate_streaming_scan_inner_build`. **0778** owns filter inputs, masks and results through handoff in every `filter_batch_with_bound_predicate` caller (including `streamed_spill.rs` and `spilled_hash.rs` folds and `streaming.rs` scan, join and sink callers), membership filtering in `emit_reoriented_chain_output` and the projections in `try_streaming_collapsing_global_aggregate` and `apply_streaming_scan_input_ops`. **0780** owns the keys supplied to these operations, including `probe_spilled_hash_join*` and `execute_spilled_hash_join*`, the scratch in selection and `precompute_join_partition_buckets`, and runtime filter descriptors from `build_local_terminal_runtime_filter` to `write_partitioned_streaming_scan_inner_build_batches`. Use the existing owners for earlier results and the same ledger for genuinely new storage.

## D2. Aggregate and expression data

In `aggregate.rs` reserve for the boxed StringAggState at initialization (3497, 3778) for global and grouped calls including all-null groups. Count only the real payload outside the inline enum and exclude ledger fields. Remove the delayed box charge at 6598. Continue charging each retained row, key, ordered reference and piece. Precompute checked joined UTF-8 length including separators, reserve before joining, reconcile and keep the returned string with its charge through Arrow admission (2272, 3275–3293, 6624–6667). Prefer direct append where it avoids the joined copy. Preserve tie order, offset width and empty behavior.

For aggregate output staging over groups (589–603, 3192–3336, 4688–4870, 4955–4982, 5146–5285), use a fallible reserved vector with measured capacity or build directly into paid output. Cover primitive conversion beside old totals, grouped text and scalar array slots, counts, numeric and group-key results. Transfer moved buffers only once. Keep the sorted table, state, references and copies while actually live. Keep one declared sketch charge per population and its independent count guard. Charge per-group boxed quantile call state separately from the shared sketch, once per real allocation. A plan-width item replicated per group is data.

In `expr.rs` 2553–2590 retain the equality mask and previous IN accumulator until OR admission and the last mask through NOT. For CASE, retain each zip result across the next zip. Acquire final root ownership before dropping intermediate leases, including single-item aliases. Preserve SQL NULLs, eager errors and cancellation. These completed arrays may span the whole input. Keep the single-kernel boundary for value loops such as WIDTH_BUCKET, formatting and casts whose internal arrays or vectors never leave a single kernel.

## D3. Filters and gathers

At `runtime_filter.rs` 75–169 and 265–345 retain exact hash slots and keys, pay for the concurrent sorted key vector, and measure actual encoded capacity. Logical serialized length is insufficient. Build the local payload with checked, prepriced growth, preserving encoded order, byte limit and shape. Keep bloom construction and distinct-key overlap. Move a private charged fragment into a charged descriptor including key types and probe ordinals. Preserve optional fallback for local memory refusal at every construction step, drop all partial storage and continue unfiltered before probe. Propagate cancellation in both modes. Local execution propagates other failures except memory refusal. On the server, filter construction remains advisory and any other failure leaves the scan unfiltered.

At `join/streaming.rs` 250–336, 12581–12596, 12732–12733, 22563–22623 and 27905–27998 move the descriptor with its reservation to the scan owner. At `scan_open.rs` 43–69 keep it across open and through stream drop, then release promptly. **No populated context filter is cloned on local entry.** `local.rs` 71, 220–287, 313–324 constructs a private context with None. The terminal route moves its filter into the request. Preserve that invariant at `exec.rs` 316. Every actual retained copy still needs its own charge.

At `join.rs` 1925–1938 use a reserved non-null u32 vector moved into the preserved take index. Charge its true capacity until the gathers finish. Eliminate the Option staging copy. At 2723–2788 keep residual pair admission through predicate consumption. Admit each completed take as built and hand off without double counting. One pair can contain wide cells. Keep the two single-index arrays under the bounded rule below. No chunked residual redesign.

## D4. Reusable storage

Charge every reused key buffer including free capacity. Compute checked widths for local encoding using `exec.rs` 2992–3181 (null tag, fixed width, or tag plus four length bytes plus UTF-8 bytes). Skip sizing when a fixed fast path does not encode. Grow fallibly only if capacity is insufficient, compare on hits and take the ledger lock only on growth. Preserve bytes, bucket values and null routing. Before growing an encoding buffer whose previous key is dead, drop that buffer and its charge. Reserve the full new width before allocating the replacement.

- The three partition scratch vectors are `aggregate.rs` 134–138 and `join/streamed_spill.rs` 614–639 and 687–708. Share a private local path through `join/spill.rs` 56–84, 121–153. Preserve the public bucket functions. `exec.rs` 690 is test-only. The inline vector at `join/build_rows.rs` 675 follows the local return at 625.
- This covers precomputation for `streamed_spill.rs` 384, 398 and `streaming.rs` 8462, 11570, 11584, 11989, 12937, 14337, 21447, 21653, 28157, 28253, 28526, plus direct selections at 12477 and 12508. Buckets and partition results keep their own owners.
- Pay for both reusable vectors at `aggregate.rs` 2905–2906 across both lookup loops. Borrow UTF-8 for hits wherever possible. Clear owned payloads promptly after lookup, keeping slot charges through reuse. At 162–205 include partition numbers retained alongside the exempt batch and lease handles until the exchange or fold consumes them. Prefer a partition-indexed result with prepaid slots if that avoids a parallel reservation. Preserve partition order. Apply the same rule to `partition_streaming_join_batch_with_buckets` and `partition_streaming_join_batch_active_group_with_buckets` in `join/streaming.rs`. Prepay one partition number per nonempty batch and hold the reservation through iteration.

## D5. Bounded exclusions added to 0774

Use one constant of 65,536 bytes. An exemption applies only to a fresh, short-lived copy of one key, cell or row fragment at the following sites. Measure the sum of backing capacities for a composite copy including encoded lengths and owned text. No allowance per field or per component. Above the threshold reserve the **whole** copy before allocation and reconcile capacity. Transfer on insertion into paid state. Even small copies require full admission before retention. Never apply this allowance to reusable buffers, a collection of rows, a completed output or an array spanning the input.

The table gives maximum concurrent exempt copies per worker within each operation after the changes. With non-nesting scopes the total over all sites is at most three copies or 192 KiB per worker, and at most 192 KiB times the number of active workers overall. End the indicated scopes before a callback, residual evaluation, next key or consumer can nest another operation. No per-row ledger calls for ordinary small hits. Large copies cost one reservation per copy plus reconciliation if needed.

| Sites | Maximum concurrent fresh copies | End of exemption |
|---|---|---|
| `aggregate.rs` 2976–3054, 3667–3706, 3718–3765 and `aggregate/group_table.rs` 919–994 | Three, at most 192 KiB. One owned lookup key, one serialized identity and one population encoding. | Avoid the extra single-key clone by passing the borrowed key to the encoder. Skip identity generation without quantiles. Key sketch sharing within one group by expression alone, preserving seed bytes. Never save a map of repeated group text. Drop encoding after hashing. |
| `aggregate.rs` 6518–6617 | Two, at most 128 KiB. One string value and one combined ordering key. | Preprice above the bound. Admit both at insertion including all sort strings. Drop lookup temporaries before updating aggregates. |
| `scan_open.rs` 1437–1443 and `aggregate.rs` 1585, 3091 | One scalar, at most 64 KiB. | Transfer UTF-8 capacity into the recursive or scalar payload charge before storing. |
| `density.rs` 80–106, 177–182 | Two, at most 128 KiB. One label and one key. Later one serialized identity alone. | Charge both retained strings before insertion using actual capacities. Drop duplicate copies at lookup and serialized bytes after hashing. |
| Join key sites below | One encoded key, at most 64 KiB. | Drop immediately after lookup and before expanding matches, or transfer into paid storage on insertion. Hold across an awaited lookup only for its actual use. |
| `join.rs` 2774–2788 | Two single u32 index buffers, at most 128 KiB combined by rule, normally eight bytes. | Drop each after its side. All gathered columns are charged under D3. |
| `runtime_filter.rs` 141–145, 287–291, 317–320 | One encoded key, at most 64 KiB. | Move the encoded key instead of cloning it, retaining the per-key admission on insertion. Terminal local keys are single Int32/64. |

Join key sites are `join.rs` 2543–2557, `join/build_rows.rs` 17–46 and 605, `join/spilled_hash.rs` 49, 246, 448, 625, 720, 818, 1001–1030, `join/spill.rs` 25, 3374, 3674, 3766, 5233, 5268, `join/streamed_spill.rs` 223, 855 and `join/streaming.rs` 6509, 6743, 7280, 7461, 7596, 16096, 16571, 18104, 27151, 27278. Use the same width calculation as D4. Stored build keys, staged lists, sets and duplicate rows keep their existing full charges. At `join/build_rows.rs` 605 the local insertion window at 600 is one for `JoinKeyPlan::Generic` and for null-safe keys. This bounds staging to one owned copy. Pin both cases with a test under the widest insertion mode. A window of 64 could otherwise hold 4 MiB of exempt data.

Also exclude execution metadata bounded solely by the supplied plan. This includes one template and kernel descriptor per call (`aggregate.rs` 2913–2925 and `aggregate/fold_kernel.rs` 173–221), reader and type descriptors per argument, expression-only dedup entries per distinct call (3667, 3887), global per-call wrappers, one empty table shell per operator before attach (`aggregate/group_table.rs` 638–676), and one empty builder or empty array header and initial storage per schema field (`density.rs` 134–138, `aggregate.rs` 1097). This does not remove existing charges. End the empty-state exception before any row, retained output or data-dependent allocation. No per-group exception. Fold kernel drives borrow paid arrays, group IDs and states. Its receipt maps and serialization are accounting metadata.

## Consequences

A local query near its memory limit may fail later in the scan even if it would fit without the optional filter, because the ledger counts the filter's memory until the reader is dropped.

Admitting each gathered column before the next increases the number of ledger locks per local residual pair. In a scratch build with ten pairs of Int64 rows and one computed inequality, the count rose from 4 to 6 for two input columns in total and from 4 to 34 for sixteen. Each admission and each release took one lock. Evaluating residual predicates in chunks remains a follow-up, to be done before rnx relies on joins with a residual predicate.

## Acceptance

Before each fix add a regression that fails on the accepted 0779 base at the unpaid interval. For each new owner calculate the overlapping capacities independently, force exact fit and one byte under, and check the producer, combined request, collect limit, no partial result and return to baseline. For optional filters assert discard before use. Exercise cancellation, early drop, failed growth, registered aliases and copied validity. Removing each charge must fail its targeted test.

1. Use a separator making joined text larger than all other live statement data. Cover global and grouped ordering, all-null groups, shared quantiles, non-power-of-two counts, old/new primitive storage and group finalization. Exercise multiple IN arms including NULL, NOT IN, and variable-width multi-arm CASE with a competing allocation between kernels.
2. Check exact and bloom construction, exact capacity larger than length, duplicate keys, fallback and a filter handed from build to a parked scan. Observe ownership during open, read, cancellation and drop. Check a preserved gather with a non-null selection and a wide residual pair.
3. Exercise 65,535, 65,536 and 65,537 bytes of actual backing including tags and lengths, composite text keys, repeated hits and misses, null-safe routing, growth and spill. Count reservations to show no per-hit accounting on paid or small keys. In separate tests cancel a parked spill lookup and fail a lookup with an I/O error in `spilled_hash.rs`. Observe the wide probe key charged across the await and released on both exits, including partial iterator drop and cleanup. Verify combined bounds on temporary copies and no exemption after insertion.
4. Run focused tests, ADR 0774 standard checks and standalone toron-tpch. Compare isolated release server processes against accepted 0779. Run ordered STRING_AGG, IN, CASE, exact and Bloom terminal filters with real pruning, plain and residual semi joins, resident and spilling TEXT and Int64 inner joins, composite grouping, single-text grouping with 65,536 groups of two (group_many), and an eight-way hash exchange. Verify plans, routes, filter use, rows, digests, spills and cleanup. Run all 14 cases under unchanged glibc, fixed mmap/trim thresholds of 32/64 MiB and fixed 128/128 KiB. No exception applies to 0780.
5. Decide 0780 first. Then resolve the allocator change and run the cumulative comparison before 0775 enables local collect. Compare against `90817714` on all 25 distinct server cases from 0777 through 0780, including group_many, the spilling TEXT inner and Int64 left outer joins, Q14 and the still outstanding SF 1 Q01 for 0778. Keep the route and output checks. Rotate the primitive probe change alone (`23691a61`) as a fourth entry. Report the candidate against both references, the primitive build against `90817714` and the control against `90817714`. Decide only against `90817714`.

Use 48 rounds per case and setting. Pin one CPU. Rotate reference, identical control and candidate left one place per round, adding the fourth entry for closing. Match path, argument and environment lengths within each round. Increase padding in four-byte steps through 60 bytes, cycling every 16 rounds. In closing advance the cycle by one extra step for each completed 16-round block. Each fresh child warms up three times and runs 40 measured executions. Retain every observation, faults and slow phases. Report geometric means of same-round ratios with 95% log Student intervals for both process minima and medians. Lead with medians where they diverge. Flag a passing minimum when the median interval lies wholly above the limit.

A disruption under the agreed event rules or a control mean outside inclusive [0.99, 1.01] voids the session. Replace the whole session once on the same schedule. A second void leaves it unresolved. Stop for corrupt records, incorrect results or a route mismatch. Decide on unrounded minimum-based means. A valid ratio above 1.02 in 0780 or 1.03 in closing fails in any setting. Otherwise an upper endpoint above 1.10 is undecided. Either outcome blocks landing until the cause is measured and all voters agree how to proceed. No rerun of a valid session.

For closing after the allocator change, use the daemon thresholds in place of 32/64 MiB, fixed 128/128 KiB and unchanged glibc. Require the same thresholds in every arm of each session, including reference and control. Each child must verify the effective policy after startup. Report one extra value_calls comparison of the old daemon as shipped against the new daemon as started, without a verdict.

On 2026-12-31 the user delegated the decision with the words “decide the slowdown by vote too”. All three reviewers voted to accept the failed 0779 figures and separately to allow a closing exception only for value_calls under unchanged glibc after the allocator change. The allocator work must precede activation of local collect in ADR 0775. If that order changes, the reviewers must vote again on accepting the 0779 failure. Always publish the closing figures. Against the 0778 tip, 0779 measured 1.304196 for process medians (95% interval 1.223059 to 1.390716) and 1.051973 for minima (0.965830 to 1.145798). A closing estimate above its corresponding upper endpoint is a new finding requiring review by all voters. Account for the different closing reference, `90817714`, when interpreting that comparison. No exception covers invalid evidence or another case or setting.

If the allocator change is refused or stalls, compare the final 0780 tree directly under the original three settings, including 32/64 MiB. Enforce 1.03 throughout without exceptions. Q01 remains mandatory in either sequence.

A passing server timing limit means that the comparison detected no large slowdown. It does not establish 1% precision. The limits remain unchanged.

## ADR 0780 server comparison

All 14 cases passed in each of three allocator settings. The largest paired process median ratio was 1.010603 for residual semi at 32/64 MiB. The largest fastest ratio was 1.010735 for ordered STRING_AGG under unchanged glibc. Its 95% upper endpoint was 1.017570, also the largest. No case required a median warning. This decision covers the incremental change from 0779 to 0780. The cumulative comparison against 90817714 remains outstanding.

The residual semi join consistently cost about 1% more. The paired median ratios were 1.008167 under unchanged glibc, 1.010603 at 32/64 MiB and 1.009732 at 128 KiB. All three 95% intervals lay above 1. The cause remains unexplained. These server executions had no local memory ledger, so the comparison gives no evidence of extra ledger locking.

Review semi, ordered (1.010735, 1.006397, 1.006399) and exchange (1.004748, 1.004833, 1.003260) first against the older closing reference `90817714` because their fastest-run 95% intervals lay wholly above 1 in all three settings.

The first Bloom controls measured 1.013113 under unchanged glibc and 0.989899 at 32/64 MiB, outside the inclusive 0.99 to 1.01 band. No qualifying disruption was recorded. Both whole sessions were retained and replaced once. The replacements passed. Control variation alone does not identify a cause.

The run lasted from 16:57:51 to 21:07:15 UTC on 2026-12-31. Independent replay verified all 272,448 executions in 6,336 fresh processes across 44 sessions, including the two invalid sessions. Each session rotated three arms over 48 rounds on CPU 3. Every child ran three warmups and 40 measured executions. Default means unchanged glibc. The two fixed settings set mmap and trim thresholds to 32 and 64 MiB respectively or both to 128 KiB. Only the child environments changed.

Ratios compare candidate or identical control to the accepted 0779 reference, pairing by round. Brackets give two-sided 95% Student intervals on log ratios transformed back to ratios. The unrounded geometric mean of ratios of within-process minima decides against 1.02, with an upper endpoint limit of 1.10. Faults count processes with minor or major faults on their first minimum, in reference, control and candidate order. Slow rounds are zero-based rounds where each arm exceeded its own session median of minima by more than 5%. All rounds count.

| Case | Setting | Attempt | Median | Fastest | Control fastest | Faults | Slow rounds | Decision |
|---|---|---:|---|---|---|---|---|---|
| ordered | Default | 1 | 1.004801 [0.994912, 1.014787] | 1.010735 [1.003946, 1.017570] | 1.001605 [0.997407, 1.005821] | 48 / 48 / 48 | – | PASS |
| ordered | 32/64 MiB | 1 | 1.008378 [1.000323, 1.016499] | 1.006397 [1.000395, 1.012435] | 0.998962 [0.994888, 1.003053] | 6 / 10 / 7 | – | PASS |
| ordered | 128 KiB | 1 | 1.004711 [0.998905, 1.010551] | 1.006399 [1.001012, 1.011816] | 0.999173 [0.995341, 1.003020] | 48 / 48 / 48 | – | PASS |
| in_mask | Default | 1 | 0.984352 [0.980780, 0.987937] | 0.977685 [0.973511, 0.981876] | 0.991069 [0.986371, 0.995788] | 48 / 48 / 48 | – | PASS |
| in_mask | 32/64 MiB | 1 | 0.973954 [0.970334, 0.977587] | 0.975718 [0.973261, 0.978180] | 0.998384 [0.996007, 1.000767] | 0 / 0 / 0 | – | PASS |
| in_mask | 128 KiB | 1 | 0.994404 [0.992846, 0.995964] | 0.991716 [0.990212, 0.993223] | 0.999940 [0.997857, 1.002028] | 48 / 48 / 48 | – | PASS |
| case_text | Default | 1 | 0.991940 [0.943274, 1.043117] | 1.005493 [0.999251, 1.011775] | 0.999901 [0.993751, 1.006090] | 6 / 8 / 6 | – | PASS |
| case_text | 32/64 MiB | 1 | 0.995684 [0.989058, 1.002356] | 0.998685 [0.996549, 1.000826] | 0.998961 [0.996399, 1.001531] | 2 / 3 / 3 | – | PASS |
| case_text | 128 KiB | 1 | 0.998298 [0.996123, 1.000478] | 1.000249 [0.997808, 1.002696] | 1.001869 [0.999324, 1.004420] | 48 / 48 / 48 | – | PASS |
| exact | Default | 1 | 0.997321 [0.987375, 1.007368] | 0.995296 [0.989650, 1.000973] | 0.999297 [0.992935, 1.005700] | 21 / 21 / 19 | – | PASS |
| exact | 32/64 MiB | 1 | 0.997103 [0.983519, 1.010875] | 0.996193 [0.990024, 1.002399] | 0.996517 [0.990393, 1.002679] | 23 / 22 / 20 | – | PASS |
| exact | 128 KiB | 1 | 0.996943 [0.985693, 1.008323] | 0.993346 [0.987786, 0.998937] | 0.996055 [0.989963, 1.002185] | 48 / 48 / 48 | – | PASS |
| bloom | Default | 1 | 1.024320 [0.981628, 1.068868] | 1.005028 [0.991300, 1.018946] | 1.013113 [0.968092, 1.060228] | 4 / 9 / 10 | – | VOID |
| bloom | Default | 2 | 0.995769 [0.987538, 1.004069] | 1.002521 [0.991508, 1.013656] | 0.997319 [0.985568, 1.009210] | 11 / 5 / 7 | – | PASS |
| bloom | 32/64 MiB | 1 | 1.003791 [0.994640, 1.013026] | 1.003691 [0.991620, 1.015908] | 0.989899 [0.978816, 1.001108] | 10 / 5 / 11 | – | VOID |
| bloom | 32/64 MiB | 2 | 1.000820 [0.991501, 1.010226] | 0.998523 [0.986675, 1.010513] | 0.999882 [0.986776, 1.013163] | 7 / 7 / 10 | – | PASS |
| bloom | 128 KiB | 1 | 1.005092 [0.996535, 1.013723] | 0.997202 [0.985839, 1.008696] | 0.996774 [0.986378, 1.007280] | 48 / 48 / 48 | – | PASS |
| plain_semi | Default | 1 | 0.997119 [0.990952, 1.003325] | 0.995943 [0.989036, 1.002899] | 0.991117 [0.983202, 0.999096] | 1 / 1 / 3 | 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47 | PASS |
| plain_semi | 32/64 MiB | 1 | 1.002008 [0.999833, 1.004188] | 0.998465 [0.990547, 1.006447] | 1.000586 [0.987071, 1.014285] | 1 / 2 / 3 | 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 26, 27, 28, 29, 31 | PASS |
| plain_semi | 128 KiB | 1 | 0.998973 [0.992031, 1.005964] | 0.999747 [0.992606, 1.006939] | 0.990548 [0.977514, 1.003757] | 48 / 48 / 48 | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 | PASS |
| semi | Default | 1 | 1.008167 [1.005269, 1.011074] | 1.006193 [1.002921, 1.009476] | 0.995050 [0.991644, 0.998468] | 48 / 46 / 48 | – | PASS |
| semi | 32/64 MiB | 1 | 1.010603 [1.008206, 1.013006] | 1.009463 [1.006489, 1.012446] | 0.999610 [0.996687, 1.002542] | 0 / 0 / 0 | – | PASS |
| semi | 128 KiB | 1 | 1.009732 [1.007385, 1.012085] | 1.008843 [1.005912, 1.011781] | 0.998346 [0.995492, 1.001209] | 48 / 48 / 48 | – | PASS |
| text_memory | Default | 1 | 0.998703 [0.996474, 1.000937] | 0.998051 [0.995565, 1.000544] | 1.000225 [0.997473, 1.002983] | 48 / 48 / 48 | – | PASS |
| text_memory | 32/64 MiB | 1 | 0.998577 [0.996026, 1.001136] | 0.998575 [0.995633, 1.001526] | 0.997786 [0.995654, 0.999923] | 48 / 48 / 48 | – | PASS |
| text_memory | 128 KiB | 1 | 0.998027 [0.996589, 0.999466] | 0.998460 [0.996395, 1.000530] | 1.000404 [0.998203, 1.002610] | 48 / 48 / 48 | – | PASS |
| int_memory | Default | 1 | 0.998769 [0.993445, 1.004122] | 1.003365 [0.999234, 1.007513] | 0.999431 [0.996014, 1.002861] | 6 / 6 / 6 | 3, 6, 19, 22, 35, 38 | PASS |
| int_memory | 32/64 MiB | 1 | 0.998012 [0.993816, 1.002227] | 0.998431 [0.995804, 1.001065] | 1.002401 [0.999683, 1.005126] | 0 / 0 / 0 | – | PASS |
| int_memory | 128 KiB | 1 | 1.002576 [0.999263, 1.005901] | 1.002283 [0.999437, 1.005137] | 1.000772 [0.998018, 1.003533] | 48 / 48 / 48 | – | PASS |
| text_spill | Default | 1 | 1.000601 [0.991605, 1.009679] | 0.999323 [0.994662, 1.004006] | 1.002155 [0.997400, 1.006932] | 8 / 9 / 11 | 1, 2, 35, 36, 37, 38, 39 | PASS |
| text_spill | 32/64 MiB | 1 | 0.994263 [0.991475, 0.997059] | 0.996950 [0.992141, 1.001782] | 1.001122 [0.996505, 1.005759] | 6 / 9 / 7 | 22, 23, 24, 25 | PASS |
| text_spill | 128 KiB | 1 | 0.999538 [0.996774, 1.002310] | 0.998211 [0.995483, 1.000947] | 1.000406 [0.994335, 1.006515] | 48 / 48 / 48 | 8, 9, 10, 11, 12, 42, 43, 44, 45, 46 | PASS |
| spill_join | Default | 1 | 0.999360 [0.988981, 1.009847] | 0.998906 [0.992698, 1.005152] | 0.991226 [0.984040, 0.998464] | 2 / 4 / 3 | 42, 43, 44, 45, 46, 47 | PASS |
| spill_join | 32/64 MiB | 1 | 1.003362 [0.999564, 1.007174] | 1.001292 [0.987641, 1.015132] | 0.997491 [0.985109, 1.010029] | 1 / 3 / 2 | 0, 1, 2, 3, 4, 6, 7, 9, 10, 11, 12, 13, 14, 15, 46, 47 | PASS |
| spill_join | 128 KiB | 1 | 1.006407 [0.999499, 1.013362] | 1.008514 [1.001524, 1.015553] | 0.997894 [0.990305, 1.005541] | 48 / 48 / 48 | 0, 1, 2, 3, 4, 5, 6, 7, 9, 10, 12, 13, 14, 15, 16 | PASS |
| group_text | Default | 1 | 0.998653 [0.992184, 1.005164] | 0.996378 [0.988960, 1.003852] | 0.999732 [0.992623, 1.006892] | 42 / 37 / 35 | – | PASS |
| group_text | 32/64 MiB | 1 | 1.004062 [0.999129, 1.009019] | 1.007194 [1.003047, 1.011357] | 1.003203 [1.000043, 1.006372] | 8 / 8 / 9 | – | PASS |
| group_text | 128 KiB | 1 | 1.000198 [0.994365, 1.006065] | 1.000145 [0.994511, 1.005811] | 0.997909 [0.994012, 1.001821] | 48 / 48 / 48 | – | PASS |
| group_many | Default | 1 | 1.002873 [0.999873, 1.005881] | 1.003298 [0.999372, 1.007239] | 1.002676 [0.998873, 1.006493] | 48 / 48 / 48 | – | PASS |
| group_many | 32/64 MiB | 1 | 1.003233 [0.999032, 1.007452] | 1.002361 [0.997706, 1.007039] | 0.999398 [0.994617, 1.004201] | 13 / 13 / 8 | – | PASS |
| group_many | 128 KiB | 1 | 0.999978 [0.996554, 1.003414] | 0.999770 [0.996575, 1.002975] | 0.997572 [0.993568, 1.001592] | 48 / 48 / 48 | – | PASS |
| exchange | Default | 1 | 0.998099 [0.990946, 1.005305] | 1.004748 [1.001864, 1.007640] | 1.000371 [0.998321, 1.002425] | 0 / 0 / 0 | – | PASS |
| exchange | 32/64 MiB | 1 | 1.002794 [0.998794, 1.006810] | 1.004833 [1.002339, 1.007333] | 1.000422 [0.998376, 1.002472] | 0 / 0 / 0 | – | PASS |
| exchange | 128 KiB | 1 | 1.005810 [1.002395, 1.009237] | 1.003260 [1.001106, 1.005418] | 0.999034 [0.996885, 1.001188] | 48 / 48 / 48 | – | PASS |

### Reachability through ordinary query dispatch

On the 0780 candidate, strict persisted TPC-H Q05 at SF 4 reached the grouped partitioned scan reservoir through the standard planner and executor. With 64 MiB task memory and 512 MiB reserved spill the engine selected 16 partitions and eight groups. The reservoir took all 23,996,604 lineitem rows with the runtime filter disabled and 3,844,955 with it enabled. Each diagnostic run returned five rows. The plan, schema and result digest matched. This shows that a real query uses the filter and prunes rows. It gives no timing verdict.

The two small synthetic queries took a different path through ordinary dispatch. Their reported timings cover the isolated reservoir stage, including construction of the descriptor, filtering, spilling, probing, grouped aggregation and cleanup. The benchmark supplied the partition and group counts. The executor built and applied the filter.

## Scope and landing

Plan only in `plans/product/adr/0780_account_for_operator_state_and_temporary_keys.md`. Source paths relative to `nilket/crates/toron-core/src` are `exec.rs`, `exec/{aggregate,density,exchange,expr,join,runtime_filter,scan_open}.rs`, `exec/aggregate/group_table.rs` and `exec/join/{streaming,spill,streamed_spill,spilled_hash,build_rows}.rs`. Read `exec/aggregate/fold_kernel.rs` for coverage only. Place inline tests in the corresponding subordinate modules, including `exec/join/build_rows.rs` and `exec/join/spilled_hash.rs`. Keep tests out of `exec.rs` and `exec/join.rs` to respect their file limits. In `nilket/crates/toron-tpch/src/main.rs` change only shifted line digits. Keep the architecture guards.

Require approval before source edits. Commit the plan alone after 0779. Use at most five implementation commits. Each compiles independently, includes its own tests and receives individual review. Sign every commit with a subject only.

1. `impl: adr 0780 account for aggregate state and output staging` covers D2 aggregate storage and D5 group, scalar and density copies. Test ordered strings, shared quantiles, capacity growth, finalization and temporary copy limits.
2. `impl: adr 0780 retain intermediate expression masks and case results` covers D2 expression storage. Test IN, NOT IN, NULL, CASE, aliases and refusal between kernels.
3. `impl: adr 0780 retain runtime filters through scan completion` covers D3 filter handoff and D5 filter keys. Test exact and bloom payloads, optional refusal, parked reads and cancellation.
4. `impl: adr 0780 account for preserved and residual join gathers` covers D3 gathers and D5 single indices. Test non-null selection, index lifetime and wide residual pairs.
5. `impl: adr 0780 bound partition scratch and temporary join keys` covers D4 and the remaining D5 keys. Test threshold widths, insertion window, repeated lookups, exchange, spill I/O failure and cancellation across awaits.

End the series with `docs: adr 0774` replacing the provisional header sentence with “Local memory accounting is complete with ADR 0780. The exemptions are in ADR 0780 D5.” Require the assembled series to pass `ci/commit_subjects.py`. No activation of local collect here.
