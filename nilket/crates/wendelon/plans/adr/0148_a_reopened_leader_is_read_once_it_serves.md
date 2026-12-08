# ADR 0148: a reopened leader is read once it serves

`retention_window::aged_rows_leave_the_leaders_tiered_objects_by_their_own_applied_effects` failed in 3 of 8 runs of the ADR 0147 first-versus-repeat diagnostic (receipt `415cbed22d5e`), on the RED and the implementation binaries alike. Each failure is at `retention_window.rs:99`, in `append_rows_everywhere`, called "after the reopen". The reopened member, slot 41, answered `ReadStatus(13)` (BACKPRESSURED) with no batches, where the helper requires an immediate OK. No leadership transition was reported. This plan settles what the fixture may expect from that read. The other signatures seen under the same load are a lease pass over its bound, a pre-step lease lapse, `WriteStatus(26)` and an observer child failure. They have their own evidence and are outside this plan.

## What the fixture waits for, and what the read may answer

The test stops the leader cleanly, reopens it, and waits with `until_settled`. That reaches `Cluster::until`, which polls the replicated state at whichever node leads for three signers, a fully leased ring and the schema. That is cluster-wide state. It establishes nothing about the reopened member's own read admission: its cut from the leader, the wait for that cut to apply, its read authority checks, its activation, and its stored copies of each child. The helper then reads at every member through `read_at` and asserts OK on the first answer.

The reader's contract allows a refusal at that point. `ReadRefusal::Transient` ("Retry: the cut, a child's copy or the read authority is not there yet") plans as BACKPRESSURED with no batches. Under ADR 0699 S4, a read authority lost mid-statement, or one failing its terminal check, also answers BACKPRESSURED and is retryable. Existing fixtures already read it that way:
- the CTAS helper of the same name retries BACKPRESSURED within a bound;
- `Cluster::read_once_validated` retries it until the certified base validates;
- ADR 0745's `early_read` accepts "exact, or refused retryably with nothing in it" before recovery.
No immediate OK is owed at the reopened member. The members that kept running are owed what they were owed before. The receipt establishes the status and the empty batches. The helper's `read_at` carries no capture recorder, so the receipt cannot say which refusal fired.

## Read until served, at the reopened member only

`aged_rows_leave_the_leaders_tiered_objects_by_their_own_applied_effects` reads "after the reopen" through a new helper. The helper takes the slot the fixture actually reopened, `fx.leader`; no slot number is written into it. Every member is read through `table_query_captured_for_test`.

The two members that kept running keep the existing contract: an immediate OK with exactly the expected rows.

The reopened slot alone is read until served, within one absolute deadline of the fixture's existing 60-second `BOUND`, with a 100 ms pause between attempts. The deadline covers each query in flight as well as each pause. A query that has not answered by the deadline is abandoned, and an OK that arrives after it earns no credit.
- An OK answer before the deadline ends the wait. Its rows must equal the expected rows exactly; the existing multiset check is kept unchanged.
- BACKPRESSURED with no batches is the only answer retried. Each one is reported, even on a passing run, with the slot, the attempt and its capture report naming the refusal path.
- Any other status, a missing terminal, BACKPRESSURED carrying batches, or an `Err` from `table_query_captured_for_test` fails immediately, with its capture report.
- An expired deadline fails with `never served after the reopen`, naming the slot and the attempt in flight. It includes the last completed capture report, or states that no attempt completed.

The other 21 calls to `append_rows_everywhere` keep the immediate-OK helper. The census found one other read after a reopen in this file: "served again" in `a_member_installed_with_another_window_neither_serves_nor_signs`. ADR 0146's approved implementation restructures that test. It is left unchanged here and revisited only after ADR 0146 lands, on new evidence. Production code, the reader's refusal paths, `until_settled` and `BOUND` are unchanged.

## Deterministic controls

- **Seam.** A cfg(test) arm on a member's data server makes the next table query at that member substitute `CutResponse::Indeterminate` for its cut, only after its ordinary read barrier succeeds. This is the substitution `arm_leaderless_cut` already makes for an armed capture, and it reaches a plain `read_at`. Once armed, the seam is consumed by one query, or by every query in its persistent form. It records each substitution. The seam is specified and reviewed with the implementation before any RED run.
- **RED.** On the plan parent plus the seam, run the test's fixture through the reopen and `until_settled`. Arm one substitution at the reopened member and read "after the reopen" with the original helper. Credit RED only when it fails at `retention_window.rs:99` with "after the reopen: at" the reopened member, `ReadStatus(13)` and no batches, and the seam recorded its one substitution. Any other failure or a pass gives no credit.
- **GREEN.** The same control with the new helper must pass with the exact rows. It must report exactly one refusal at the reopened member, and the capture must name the "no cut" refusal. The injected refusal is a deterministic witness of the retry. It does not attribute the gate's refusal to the same path.
- **Deadline.** With the persistent seam at the reopened member and a shortened deadline, the new helper must fail with `never served after the reopen`, naming that member and a last capture report showing the "no cut" refusal.
- **Negative (unit).** The helper's answer classification, by slot role. At the reopened slot, OK is served, BACKPRESSURED with no batches is retried, and BACKPRESSURED with batches, `QUERY_EXECUTION_FAILED`, a missing terminal and a query `Err` each fail at once. At a slot that kept running, the same BACKPRESSURED with no batches fails at once, as does every other non-OK answer.
- **Negative (integration).** With the one-shot seam armed at a member that kept running, the new helper must fail at once at that slot with `ReadStatus(13)` and no batches, and must report no retry.
- New test cases live in `tests.rs` modules.

## Evidence and landing

Approve this plan before authoring the RED test and GREEN implementation. Qualify with fmt, the fixed Clippy oracle, the complete architecture checks on the literal plan and implementation, and the exact RED, GREEN, deadline and negative controls. Then run at least five focused loaded rounds on slim, under the envelope of the ADR 0147 series, covering `aged_rows_leave_the_leaders_tiered_objects_by_their_own_applied_effects` and the new controls. Preserve each lane's first outcome, and report every refusal the new helper retried.

Keep the ADR 0147 series STOP (`933cd168b5af`) and diagnostic receipts sealed. ADR 0147's five-round criterion is unchanged. Its rerun, Stack Product CI, publication and the next loaded S1f gate on main have separate votes.
