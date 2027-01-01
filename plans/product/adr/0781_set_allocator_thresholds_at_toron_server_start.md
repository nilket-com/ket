# ADR 0781 — Keep Toron's allocator settings unchanged

Decision record, 2027-01-01. **Set aside.** Neither tested pair qualified for timing or was eliminated. Both memory comparisons remain unresolved. The user declined a repeat. This ADR ships no code, default, startup switch or allocator setting. The host continues to own its process settings.

## What this changes for local execution

All three reviewers voted again on 2027-01-01 after the user set this work aside. They accepted the failed ADR 0779 comparison without assuming any future allocator change. They separately approved a single exception to the closing comparison and the order below. The votes are recorded in chatd on micro at 2956 (Codex) and 2961 (Gemini), and on slim at 72425 (Claude). These decisions supersede the earlier requirements in ADRs 0779 and 0780 to do the allocator work first and to allow no exception if it stopped.

- The ADR 0775 library guide must disclose the slowdown, the measured figures and the host's control of allocator settings. A server running unchanged glibc can incur the same cost.
- Closing uses the accepted ADR 0780 candidate against ADR 0774 at `90817714`, with unchanged glibc, fixed 32/64 MiB and fixed 128/128 KiB mmap/trim settings. For `value_calls` under unchanged glibc alone, report the 1.03 ratio and 1.10 upper interval checks without using them to decide. Publish both estimates and their intervals. All 74 other sessions retain both checks. A median ratio above 1.390716 or fastest ratio above 1.145798 requires fresh review by all voters. Keep the normal control, disruption, route, correctness and evidence requirements in every case.
- This document and the separate ADR 0782 change can land in order on their own reviews. Neither enters the closing candidate. ADR 0775 must wait for closing to clear before enabling local collect. There is no extra old-versus-new daemon run.

The original slowdown remains a measured failure. In a process dedicated to `LAG` with a cast default and `FIRST_VALUE` over 196,609 rows, ADR 0779 versus 0778 gave a paired median-time ratio of 1.304196 (95% interval 1.223059 to 1.390716) and a fastest-run ratio of 1.051973 (0.965830 to 1.145798). The mean paired cost was 2.95 ms per execution. In five of 16 layouts the query still took 1.60 to 1.64 times as long during calls 101–400, about 5 ms extra. In five other query histories the upper endpoints of the late ratios were at most 1.02. The layouts do not estimate how often a user will encounter the slowdown.

With both builds fixed at 32/64 MiB the median-time ratio was 0.925099. This compares two builds at the same settings. It does not measure the benefit of changing settings in one build. The memory study below gives no basis to recommend a pair.

## What we measured

Draft 4 put resident memory before latency. A private release driver based on `d4ab3fa5` exercised real Toron workers on micro with glibc 2.44. Nothing altered a running user service. We compared unchanged glibc, an identical unchanged control, and two fixed mmap/trim pairs of 8/16 and 32/64 MiB. Both calls returned 1 for every candidate launch. The two unchanged labels skipped both calls. An untimed trial checked eight processes and 56 waves before collection.

The memory block ran on disk from 04:13:39 to 12:22:06 UTC on 2027-01-01. We ran one query at a time, then 16 at once, each with four rounds. Each round used a fresh server for each label, rotating the four labels left one place per round. Each server used 16 workers. N = 1 represents the concurrency of the stock desktop profile, where the 64 MiB per-task and tenant budgets allow one such task. N = 16 used explicit test capacity.

After 60 seconds at rest each process ran three cycles. Each cycle ran `value_calls`, `group_many`, `text_spill`, `spill_join`, `many_match`, the SQL window and the SQL grouped aggregate in that order. Each case had three warmups and 40 further untimed waves. We released the case data before the immediate snapshot. We waited 60 seconds again after `value_calls` and after the final SQL query in every cycle. Later readings include earlier work. Three cycles cannot establish long-term stability.

All 32 launches completed. All 28,896 waves and 245,616 query signatures matched. No query timings entered this block. The 16-query launches showed overlapping work. We retained 637 worker handshake warnings and two stream acceptance warnings reporting peer closure at that load. Every query had a result record.

### Decision rules fixed before collection

Measure Toron alone for the decision. Use RSS from `smaps_rollup` for boundary samples. For each process use the larger of externally sampled RSS and lifetime VmHWM for the peak. A query releasing its memory charges does not show how much memory glibc returns to the OS.

| Additional Toron RSS in MiB | One query | 16 queries |
|---|---:|---:|
| Ready, before work | 8 | 8 |
| Whole-process peak and each immediate reading | 48 | 288 |
| Each quiet reading | 24 | 144 |
| Extra growth at each quiet point from cycle 1 to 3 | 8 | 8 |

Subtract the unchanged reference in the same round. For growth, subtract the reference's change between cycles from the label's change at the same quiet point. Compare the median of four differences to each cap separately. A candidate over any cap fails on valid evidence. An identical-control median outside the positive or negative cap, a disturbance or incomplete evidence blocks a decision. There is no replacement round. Stop before elimination or timing when the comparison is unresolved.

The disturbance rule included any host swap-out, positive Toron VmSwap or more than 256 pages of host swap-in during a launch. An earlier control study had counted any swap-in. Reviewers changed that rule after seeing some control data, before approving draft 4 and before measuring either candidate. We applied the frozen draft 4 rule throughout the memory block.

## Why neither load settled the decision

**One query.** The identical control crossed five caps. In cycle 2 the quiet differences were +25.711 MiB after `value_calls` and −27.824 MiB after the SQL group. In cycle 3 the first was −28.615 MiB. Both growth checks exceeded ±8 MiB. A separate event also invalidated this load. During the third round's control launch the host read 383 pages from swap. The daily package upgrade ran during that launch. The overlap does not establish a cause.

**16 queries.** The control's four end-of-cycle growth differences were −68.930, +48.406, +26.609 and +69.340 MiB. Their median was +37.508 MiB against ±8 MiB. No swap or journal event invalidated this load. The control alone was enough to block it.

### Paired observations, in MiB

The immediate and quiet columns give the largest signed median across their phases. The count checks all 31 phases independently, including both signs for the identical control. Negative readings mean lower RSS or less growth than unchanged glibc. The figures describe this run only.

| N | mmap/trim or control | Ready | Peak | Max immediate | Max quiet | value_calls growth | sql_group growth | Over caps / 31 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Identical | −0.859 | −14.934 | 25.711 | 25.711 | −20.797 | −10.570 | 5 |
| 1 | 8/16 | 0.461 | −163.143 | −7.939 | −12.279 | −74.354 | −123.465 | 0 |
| 1 | 32/64 | 0.354 | −80.924 | 30.871 | 14.479 | 14.049 | −71.578 | 1 |
| 16 | Identical | −0.492 | −17.881 | 70.795 | 62.777 | −3.875 | 37.508 | 1 |
| 16 | 8/16 | −0.125 | −265.379 | 34.055 | 34.055 | 21.666 | 49.613 | 2 |
| 16 | 32/64 | −0.244 | −89.627 | 385.926 | 343.201 | −125.291 | 97.209 | 12 |

At N = 16 the 8/16 pair crossed both growth caps. The 32/64 pair crossed five immediate caps, all six quiet caps and the final SQL growth cap. Its six quiet medians ranged from +158.359 to +343.201 MiB. Lower peak medians cannot cancel these findings. The failed controls prevent a verdict on either pair.

### Coverage and limitations

All 896 snapshots were present. The longest immediate delay was 25.054 ms. All 224 quiet samples were within 60 ± 1 seconds. The external reader targeted 10 ms intervals and took 2,929,483 readings. It skipped no scheduled ticks at N = 1 and 88 at N = 16, including 80 during the first reference launch. The longest observed gap was 220.179 ms. We did not interpolate. We recorded lifetime VmHWM in every process.

The host read 585 pages from swap at N = 1 and 402 at N = 16. Only the one launch described above exceeded 256. No host swap-out, Toron VmSwap, OOM kill or overlapping build was observed. The other processes and shared host measurements are separate from the Toron decision.

| N | Max Wendelon KiB | Max client KiB | Max simultaneous sum KiB | Min host available KiB | Max work bytes |
|---|---:|---:|---:|---:|---:|
| 1 | 218780 | 53140 | 936876 | 60432988 | 49946624 |
| 16 | 411444 | 92608 | 2204004 | 57853776 | 196366336 |

The sum uses simultaneous boundary readings for Toron, Wendelon and the client. Shared pages may count more than once. The shared cgroup peak cannot be attributed to these processes.

### Earlier control study

A separate study used only unchanged glibc at N = 16. Across 32 pairs the sample standard deviation of log minimum-time ratios fell from 0.10444 on disk to 0.01477 on tmpfs for `bloom` and from 0.10466 to 0.01782 for `text_spill`. CPU I/O wait fell from 5.594% and 5.964% to 0.005% and 0.003% respectively. The original swap rule invalidated the tmpfs bloom case. The revised rule accepted all pairs. The tmpfs comparison measures no disk latency. These observations concern measurement noise. They provide no timing comparison between allocator policies.

## Evidence retained

Independent replay agreed on all 928 changes from baseline, 744 paired differences, 186 comparisons and both unresolved decisions. The archive includes the voted draft, schedule, counter and journal records, absolute readings, every paired difference, worst individual excess, result proofs, raw samples and independent replay. The executable and private profiles stay outside the archive. The decision to stop leaves the measurement intact. No second memory block or candidate latency session was run. Any future proposal needs a new decision before measurements resume.

| Artifact | SHA-256 |
|---|---|
| Voted draft 4 | `c9776bb1a62a307d1574fea2286b9c9f8fd3f254081bbeb3b01dba59c06b7a34` |
| Experimental source patch | `7878687bb66f837eeb2718daf57d5885551e60e3c39a2a1017b4c1680fa1ee59` |
| Private driver | `2ca12793f5796957ac39e928fefbfdd693131c9d1522756e449018b9b1f3012a` |
| Schedule | `3612c520d543e1c5e2902b0fe3937ccf9a3c5d8c828df2ccd073dc8b9523aee2` |
| Frozen inputs | `61a68176a643cffe7224baf717acac9b4ffa417b220889c994d8f2a612bc16d4` |
| mem-review.tar.gz | `0498ab7529c963b499736fed8058133f01f8ca1b64aa102aaf8d3f147a8de242` |
| Renewed decisions in vote-aside.md | `bb3545758fd2872f59d3721516baf118bb67f03ccb105b2c4d3c5f9660622231` |
