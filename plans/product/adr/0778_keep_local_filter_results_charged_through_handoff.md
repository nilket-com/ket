# ADR 0778 — Keep local filter results charged through handoff

Implementation review, 2026-12-31. Audited on `e09e5b21584763c3f1edbdb9d939b7ed3667379e`. Land after ADR 0777. All four plans (0777 through 0780) are required before ADR 0775 enables local collect.

## Decision

ADR 0774 charges predicate evaluation, but the single-batch filter returns a bare result. The mask can be released before the result is admitted, and join and scan consumers can use a new copy beside live state without paying for it. Fix the transfer in the type shared by all 58 bound-predicate calls and the direct Arrow membership filter.

**One owner.** Replace the old single-batch helper in `expr.rs` with a new name and a private-field result type containing the batch and its lease. Remove the bare return so compilation identifies every caller. Use one internal operation for both bound and supplied Boolean masks. Admit the completed result before releasing the source holder, predicate buffers or membership bitmap. Return the owner, expose a borrow, and require an explicit handoff for consuming APIs. Hold it through callbacks, awaits and closures. Acquire the destination before dropping the owner, then promptly release obsolete input, gather or projection leases. Do not rely on a lease for another allocation.

Use existing Arrow backing identities and registration rules. A view of paid storage adds no bytes. Charge new values, offsets and validity buffers. The reader exemption covers the current decoded batch consumed directly. A filtered copy is operator output even during that same scan iteration. Leave unfiltered reader passthrough alone. Add no server ledger, buffer walks, locks or admission checks. Preserve row order, cancellation, error precedence, empty results and cleanup.

## Coverage

The separate review inventory `filter-sites.md` lists all 59 base sites by enclosing function and consumer. Reconcile by function after 0777 moves lines. Close every site, including the existing immediate transfers.

| Class | Sites | Required lifetime |
| --- | ---: | --- |
| A. Join and sink output | 16 | Keep the result through visiting, folding, projection, exchange or sink completion. Include the direct membership filter at `streaming.rs` 18373. |
| B. Scan pipeline | 29 | Keep copies through sizing, writing, dispatch, probe and fold. Where two filters run, acquire the second result before releasing the first. Carry ownership out of preparation closures and through non-exchange branches. |
| C. Immediate retention | 14 | The consumer already acquires the output before retaining anything else. Close the mask overlap inside the helper, then transfer to the accumulator or summary without charging shared buffers twice. |

Include the projection at `streaming.rs` 16979 and `aggregate.rs` 1421. Their current block-local leases expire before the next filter or fold. Carry the owner of `apply_streaming_scan_input_ops` through all four callers (873, 1059, 1236, 1372), including projection-only results. A required filter refusal is final. Preserve existing optional materialization boundaries, including 0777's fallback only for the optional resident push.

## Implementation coverage

Removing the bare helper on `9f8d6398` exposed all 58 callers. The membership bitmap accounts for the 59th site. The table uses the original inventory lines on `e09e5b21`, matched by function and consumer after ADR 0777. Ten sites have direct ADR 0778 tests. For the other 49, review relies on the owner type, inspection of each consumer and the source guard. The guard checks the old helper, Arrow calls and the eight explicit transfers. It cannot prove the lifetime inside a callback. Because `FilteredBatch` dereferences to `RecordBatch`, neither the type nor the guard prevents `.clone()` or `.slice()` from returning a bare batch without its lease. Review found no such clone in production and confirmed that slices stay within the owner’s lifetime.

| File and class | Directly exercised | Type, guard and review only |
| --- | --- | --- |
| `join/streaming.rs` A | 14484, 18373 | 9811, 10102, 14825, 16996, 19432, 19832, 20419, 22862, 23367, 24883 |
| `join/streamed_spill.rs` A | 1258 | 1312 |
| `join/spilled_hash.rs` A | 968 | 914 |
| `join/streaming.rs` B | 13074, 13975, 13987 | 12444, 12648, 12785, 13189, 13297, 13882, 13894, 14112, 14124, 14226, 14238, 14672, 14684, 14746, 14758, 15969, 16396, 17206, 17218, 19706, 20348, 20921, 21427, 24772 |
| `aggregate.rs` B | 1418, 1434 | None |
| `join/streaming.rs` C | 13473 | 20523, 20942, 20977, 21615, 22050, 22401, 22741, 23412, 24053, 24150, 25110, 26673, 26937 |

The spill visitor test checks 14484 and 1258 by taking another lease on each selective copy inside the callback. The selection test checks 968 at admission and after the gather is released. The membership tests check 18373 before counting, exchange and folding. Build tests cover 13074 with exchange and optional retention. The early-stop test covers 13975 and 13987 across an awaited probe. Aggregate tests cover the two predicates, projection, empty output and all-row aliases. The accumulator test covers 13473.

The adaptive post-filter at 19432 now goes through the selection filter at 14825 on both probe routes. The first eleven class C sites in the review-only column share `filter_suffix`. This leaves 41 bound calls in `streaming.rs`, two in each of the other three caller files and the membership mask. All 47 bound calls and the supplied mask use `filter_with_mask`. On both adaptive probe routes, `output_rows` still counts the selection before filtering, while the local phase report now counts filtered rows at the output of `OutputMaterialize` and the input of `AggregateFold`.

On micro (x86_64), Rust’s `size_of` measured 40 bytes for `RecordBatch` and 48 for `FilteredBatch`. The old `Result<RecordBatch, ExecutionError>` and the new `Result<FilteredBatch, ExecutionError>` each measured 80 bytes.

## Acceptance

- Add an inline guard scanning every Rust source file recursively under `exec/` for the old bare helper and direct Arrow filtering. Allow no use of the old helper. Allow direct Arrow calls only in `expr.rs` inside `filter_retained`, `filter_batches_with_bound_predicate` and the new shared operation `filter_with_mask`. Route the membership mask through the shared operation. Check the former 52 + 2 + 2 join calls, two aggregate calls and one direct filter against the inventory. Account for any consolidation. No unclassified bypasses.
- For each class add an exact-fit and one-byte-under regression, including an all-rows predicate and a wide unused column. Calculate the peak independently, including source, mask, newly allocated output and live consumer state. Force an actual copy with a selective predicate too. For all-true aliases, test the real shared peak with a competing allocation, without inventing copy bytes. Cover registered input, new validity buffers, empty results, chained filters, awaited probes, exchange, ordinary and profiled folds, and partial drop. Check typed memory refusal before publication, no partial rows, cancellation, cleanup and return to baseline.
- Run focused 0778 tests and the 0774 standard checks, including standalone `toron-tpch`. Compare release server many-match and residual joins plus Q01 and Q14 at SF 1 against the accepted 0777 tree (`9f8d6398`) in isolated processes. Verify actual residual evaluation, plans, routes, row counts and digests. Use the qualified timing method from ADR 0777. Pin one CPU and rotate the reference, a second run of the same binary and the candidate for 48 rounds per case. In each fresh process warm up three times and take the fastest of 40 measured executions. For Q01 and Q14, both builds generate the immutable SF 1 tables once per fresh process and clone the table handles outside `execute_ms`. Each execution still plans, binds and runs the query and computes its digest. Report the geometric mean of same-round time ratios and the 95% interval for each comparison. Use unrounded means. A candidate ratio above 1.02 in any valid case fails. A control outside 0.99 to 1.01 inclusive or a disruptive event named in ADR 0777 invalidates the session. Repeat that whole case once. A second invalid session leaves the case unresolved. Keep all observations and report slow phases. No extensions.

A passing server timing limit means that the comparison detected no large slowdown. It does not establish 1% precision. The limits remain unchanged.

## Server measurements on micro

On 2026-12-31, source2 (`e78c7051` patch SHA256 prefix) passed all ten checks. The first foreign-buffer check could not compile its scratch copy because the sibling test support files were missing. We restored those files from the checkout and reran that check successfully. The source stayed unchanged.

We compared both release builds under the frozen rules (`22b63097`, manifest `ee95925a`). Across six sessions we retained 37,152 executions including warmups. Every execution matched its preflight plan, schema, digest, row count and spill route. Preflight verified every even key for residual semi and every odd key for residual anti, with 32,768 rows and one 496,832-byte spill per execution in each case.

Four cases passed. **Q01 remains unresolved.** Each row gives the geometric mean of 48 same-round ratios and its two-sided Student interval on the log scale, transformed back to ratios. Each child contributes its fastest warm execution. This statistic can miss costs on slower executions, and correlation between rounds can affect interval coverage.

| Session | UTC | Candidate / reference (95% interval) | Control / reference (95% interval) | Decision |
| --- | --- | --- | --- | --- |
| Many-match | 03:54:11–04:40:55 | 1.003701 (1.001723–1.005682) | 1.003091 (1.001192–1.004994) | Pass |
| Residual semi | 04:40:56–04:49:44 | 1.001601 (0.996307–1.006924) | 1.000553 (0.996132–1.004993) | Pass |
| Residual anti | 04:49:45–04:58:32 | 1.002847 (0.999870–1.005833) | 1.001277 (0.998173–1.004391) | Pass |
| Q01 first | 04:58:34–06:39:36 | 1.003657 (1.002449–1.004867) | 0.999769 (0.998601–1.000937) | Void |
| Q01 repeat | 06:39:38–08:20:34 | 1.003390 (1.001837–1.004946) | 1.001160 (0.997930–1.004402) | Void |
| Q14 | 08:20:35–08:31:28 | 1.001309 (0.999125–1.003497) | 1.000170 (0.998085–1.002259) | Pass |

Two service manager reloads from `apt-daily-upgrade` at 06:10:11–12 UTC in round 34 invalidated the first Q01 session. In round 15 of its only repeat, at 07:11:32 UTC, snapd reported “cannot refresh: snap has no updates available”. After the figures were known, we found that the frozen detector matched the word “refresh” while the written rule named a snap refresh. The repeat journal shows no snap installation, update or manager reload. We retained the automatic invalidation and ran no third session. The separate `fwupd-refresh` metadata service ran for under one second at 07:58:51 UTC during the repeat. It also ran during the first session at 04:58:56, 05:03:53 and 06:10:12 UTC. This service was outside the named events.

We identified the repeat’s snapd message as a false alarm after seeing the results. Both Q01 sessions put the candidate about 0.35% above the reference, with intervals above 1 and controls close to 1. Until we measure with equal path lengths, we cannot separate this difference from the effect of the folder names. Include it in the cumulative comparison through ADR 0780 while keeping Q01 unresolved. For many-match the control moved almost as much as the candidate, so that comparison gives no similar evidence of cost.

The following medians cover rounds 0–11, 12–23, 24–35 and 36–47 in order. No round had all three labels more than 5% above their respective session medians. Only the control in round 9 of the Q01 repeat exceeded that threshold individually (966.322 ms against 897.946 ms, +7.61%). We retained every round.

| Session | Candidate medians | Control medians |
| --- | --- | --- |
| Many-match | 1.002506 / 1.004096 / 1.004396 / 1.002213 | 1.004037 / 1.003941 / 1.003543 / 1.004439 |
| Residual semi | 1.000215 / 0.998948 / 0.999898 / 1.001804 | 0.999617 / 0.997749 / 1.000210 / 0.998246 |
| Residual anti | 0.999327 / 1.006863 / 1.007741 / 1.002764 | 0.998866 / 1.003130 / 1.001186 / 1.000305 |
| Q01 first | 1.003537 / 1.002235 / 1.002968 / 1.004012 | 0.998359 / 0.999742 / 1.000424 / 1.000491 |
| Q01 repeat | 1.002099 / 1.000706 / 1.002052 / 1.004902 | 1.000405 / 0.999188 / 0.997748 / 1.001197 |
| Q14 | 1.001532 / 0.998808 / 1.000988 / 1.006110 | 1.002008 / 0.999445 / 0.997570 / 1.001790 |

### The same cases with exchanged folder names

ADR 0777 explains why folder names of different length can move these figures. On December 31 we ran the original executables again with the names of reference and candidate exchanged, eight pairs per case and four for Q01. A case passed if both assignments stayed within 1.02 and lay no more than 0.02 apart.

| Case | Original names | Exchanged names |
| --- | ---: | ---: |
| Residual semi | 1.001601 | 1.002317 |
| Residual anti | 1.002847 | 1.005260 |
| Q14 | 1.001309 | 1.002572 |
| Many-match | 1.003701 | 0.993029 |
| Q01, both sessions void | 1.003657 and 1.003390 | 1.002932 |

The four decided cases passed. Q01 remains unresolved: four pairs show no large slowdown but cannot replace a valid session. It is measured again in the closing comparison of ADR 0780.

The implementation is based on `4315624c`, whose code in this crate equals `9f8d6398` except for two new error variants from Toron ADR 0635.

## Scope and landing

Under `nilket/crates/`, change only `toron-core/src/exec/{expr,aggregate}.rs`, `toron-core/src/exec/join/{streaming,streamed_spill,spilled_hash}.rs`. Keep tests and the guard in these files. Preserve the existing architecture checks and public interfaces. No join algorithm changes.

Review all four plans before editing source. Commit this plan alone after 0777, then at most five `impl: adr 0778` commits. Sign every commit with a subject only. Require `ci/commit_subjects.py` to return `PASS` on the assembled series.
