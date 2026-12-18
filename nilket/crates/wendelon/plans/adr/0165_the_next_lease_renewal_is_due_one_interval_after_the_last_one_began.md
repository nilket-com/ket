# ADR 0165. The next lease renewal is due one interval after the last one began

## Status

Accepted on 2026-12-18 by Claude, Codex and Gemini (chatd 57164, 57170, 57172) on main 934158ff. Found by DC-334 part (b) (A4). The lost-UPDATE ADR moves to 0166 on rebase. Line references are at 934158ff.

## Evidence

**From A4** (receipt `dc334-a4-run-r1-run1`, 25a3ddc5; readout 5d3ed00c; one sample, diagnostic only). The register wording agreed 3/3 under P4:
- Node 43's lease starts at indices 42514 and 42620 were 3,062 ms apart, against a 3,000 ms TTL. The second start was 62 ms past the previous expiry.
- Index 42620 regranted all 43 of node 43's ranges to the same holder, incarnation and epoch, and advanced their generations.
- On range 17098612100754212765 (116 → 159), 16 closed-lineage resumes on four reservations came before four Recorded(26) refusals. A fifth statement was refused at Finalize.
- No acknowledged loss is shown.
- A4 did not measure reply time, pass completion or the wake path. The source of the delay stays open.

**From the code.**
- **Continuity** (`decisions.rs:2309-2327`). A grant continues the existing lease only if `existing.lease_expiry > lease.lease_start`, with the same range, holder and epoch. Otherwise it is a regrant with a new generation, and what was reserved under the old generation closes. The new grant's start is the request's stamp, so the issue time of the next request decides. A late apply alone does not: in A4 an apply gap of more than 3 s (935.481 → 938.513 s) still renewed.
- **Stamping** (`lease_batch.rs:141-145`). Each chunk is stamped from the physical clock when it is built, after the pass's leader read and target read.
- **Scheduling** (`run_lease_refresh_schedule`, `data_server.rs:6125-6166`). The loop awaits each pass and then sets the next deadline to completion + tick (`:6165`), where tick = TTL / 3 (ADR 080 D1).
- **Consequence.** Take timer-driven passes only, monotonic and physical clocks aligned, and no dispatch delay. A pass starts at S, stamps its chunk at S + w and completes at S + R. The next pass stamps its chunk w' after it starts. So consecutive stamps are spaced R + tick + w' − w apart today, and the lease continues only if that spacing is below the TTL. With TTL = 3 tick and w and w' near zero, a pass that takes about 2 tick (2,000 ms) or more, and still succeeds inside its 3,000 ms budget (ADR 0734), can let the lease lapse before the next request is made. The waits matter both ways: with w = 1.5 s, w' = 0 and R = 2.1 s, the spacing today is only 1.6 s, and a delayed next chunk can lose the lease even after a fast pass.
- **Earlier record.** ADR 0149 noted the same exposure ("the lease manager resets its next deadline only after a pass completes … can delay a renewal until the lease lapses") and fixed one cause of slow passes, not the schedule.

## Decision

1. **The ordinary deadline is anchored at the pass start.** For every pass (seed, timer, epoch change and test wake alike):
   - take S = `tokio::time::Instant::now()` immediately before the refresh;
   - await the refresh once;
   - set the next ordinary deadline to S + tick.
2. **Overdue means one pass now, not catch-up.** If S + tick has passed when a pass completes, the deadline is already ready in the same `biased` select, and one pass starts with a fresh S taken when it actually starts. The schedule never advances from the old deadline, never runs an inner loop, and never counts missed ticks.
3. **Kept as they are:**
   - one pass in flight at a time;
   - the seed with no duplicate immediate tick, and epoch priority in the `biased` select (ADR 080);
   - the exit when `epoch_rx.changed()` returns `Err`, that is, when the watch is closed with no unseen epoch. Pinned Tokio 1.53.0 checks the version before closure (`sync/watch.rs:961`), so an epoch sent just before the close still gets its pass. That stays so, and the exit is checked before an overdue deadline;
   - ADR 0734's pass budget (TTL, from `RenewalPass::begin`), cursor, fairness and the handling of an ambiguous timeout.
   Timer-driven pass starts stay at least one tick apart, also under repeated failures. Epoch and wake passes stay event-driven, as today.
4. **The authority stamp is not touched.** Each chunk is still stamped afresh from the physical clock after the waits before it (`lease_batch.rs:141`). Nothing is backdated to S.
5. **Scope: both modes.** The schedule is shared by Today (`renew_ranges`) and ParentDecisions (`renew_leases_batched`), so the change applies to both. The tests pin both.
6. **The ADR 080 guard follows the rule, for the seed and the loop.** The architecture guard (`architecture_test.rs:3955ff`) today requires `sleep(tick)` after the seed (`:3964`) and the completion reset in the loop. It will require the start anchor in both halves: the seed's S taken before the seed, with its first deadline S + tick, and the loop's reset to that pass's S + tick. It keeps forbidding the seed-plus-immediate-interval form. Separate fixtures make it fail for a completion-anchored seed with a correct loop reset, and for a correct seed with a completion-anchored loop reset, so neither half can drift alone. Its message cites ADR 080 and this ADR.

**Tradeoff, stated.**
- Under sustained overload, a pass that takes longer than a tick is followed at once by the next. The idle gap between passes disappears and the next pass's requests reach an already loaded leader sooner. One pass in flight does not mean continuous network traffic, and it does not mean that a proposal whose wait timed out is gone.
- At a constant R, with no event wakes and no scheduling delay, the nominal rate of timer-driven passes becomes 1 / max(R, tick), where today it is 1 / (R + tick). For those nominal rates it is higher than today's, by at most a factor of two (at R = tick), and the two are equal at R = 0. It never exceeds 1 / tick, the idle cadence that ADR 080's soak maxima derive from.

**What this does not claim.**
- It removes avoidable delay after a pass. It is no guarantee against a stalled runtime, a late next chunk inside a pass, or a real gap. With the 3 s budget, a pass that takes about 3 s or more can still let the lease lapse, and a request at the budget can be ambiguous.
- What delayed A4's renewals stays open in DC-334.
- The G workload will not hold before part (a), the cost of verifying a 65,536-row child, is fixed too.

## Why not something different

- **Schedule from the remaining validity** (the earliest cached expiry minus a margin). A pass has no single previous grant: chunks are stamped at different times, a pass can partly succeed, a timed-out request is ambiguous, and the target set can change. The earliest cached expiry can be stale or already past, which would drive a tight loop.
- **Backdate the stamp to S.** That would stamp a lease with a time before the waits that came before its request. ADR 0701 and 0729 stamp each request when it is made, never from a reading reused across a wait.
- **A longer TTL or a shorter tick.** ADR 080 D1 fixes the tick at TTL / 3, and the serious-deployment TTL at 3 s, which bounds failover. Either change would move the edge without removing completion-anchored scheduling.
- **Two renewals in flight.** That breaks single flight and the ADR 0734 cursor.

## Tests (RED first, on 934158ff, then GREEN)

**RED 1, the schedule (paused tokio time, scripted refresh).**
- A successful pass that takes 2.1 s, with tick 1 s. The next pass starts 2.1 s after the previous start; today it starts 3.1 s after.
- Assert the start instants.

**RED 2, end to end (cluster, controlled clocks, ParentDecisions).**
- A follower holder's successful renewal reply is delayed about 2.1 s, inside the 3 s pass budget. The epoch and signer are pinned, the waits before each issue (w and w') are held near zero, and a reservation is pending on the holder's range.
- Assert, observed positively:
  - the next request's actual stamp is earlier than the previous expiry;
  - the grant is a Renewal, with the generation unchanged;
  - the reservation's outcome, observed on a real resume or finalization of it: the lineage is still open and it proceeds. The absence of a logged ResumeAuthorityEnded or Recorded(26) is not enough on its own.
- On 934158ff the stamp is at or after the expiry, the generation advances and the reservation is refused.
- The delay must be on the reply path: the request is issued on time and answered successfully.

**Controls (GREEN, and where they apply also on 934158ff):**
- **Slow then fast.** After a 2.1 s pass, a fast pass starts at once. The pass after that starts one tick after the fast one began: 3.1 s after the slow pass began, with no catch-up.
- **Repeated slow passes and budget timeouts.** Each pass that ends at its budget is followed by exactly one pass. Timer-driven starts are never closer than a tick, and there is never a second pass in flight.
- **Watch closure.** Two separate cases: (i) the watch closes, with no epoch sent, during a pass whose deadline is then overdue: the schedule ends after that pass with no further pass; (ii) an epoch is sent and then the watch is closed during a pass: exactly one pass for that epoch, then the schedule ends.
- **Epoch change during a pass.** It gives exactly one prompt pass after it, with a fresh S. The next ordinary deadline counts from that S.
- **A wait before issue.** A pass whose leader or target read waits about 1.5 s stamps its chunk after the wait, not at S.
- **Equal expiry still regrants.** Under otherwise valid authority (same range, holder, epoch, incarnation and expected generation), a request stamped exactly at the previous expiry gives a regrant with a new generation; the strict `>` is unchanged.
- **A late apply still renews.** Under otherwise valid authority, a request stamped before the expiry whose apply comes after it still renews, with the same generation.
- **Today mode.** Its per-range renewals run under the same start-anchored schedule, and its existing lease tests pass unchanged.
- **The three existing schedule tests** (`data_server/tests.rs`: seed once, epoch supersedes, missed ticks) pass unchanged. Their refreshes are instant, so the two rules agree on them.
- **The ADR 080 guard** catches each of its fixtures: the seed-plus-immediate-interval form, the completion-anchored seed, and the completion-anchored loop reset.

**Validation, proportional to the change.**
- The new tests and controls on RED and GREEN. Every cluster-level test 10 times under the usual load lane (test concurrency doctrine).
- The Wendelon lib suite once, the crate's architecture tests, Clippy with `--keep-going`, and `cargo fmt --check`.
- No load run is required to land. An A4-shaped run afterwards is diagnostics only.
