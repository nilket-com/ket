# ADR 0140. The verifier fixture retries a witnessed Reserve lineage lapse

## Status

Accepted for test-only implementation in nilket as the original plan and
Reserve witness amended by Addenda B through E (cc2b104be431). This
revision follows held ADR 0139, implementation 25ff889427c1.

## Context

A first loaded run of ADR 0140 stopped at 5/8 (25595d465cbf). The
deterministic Reserve control had already passed. The unrestricted
four-write attempt hit ResumeAuthorityEnded on its first call. Its
Reserve index and settlement remain unobserved. The contending case
returned status 19 with a test-introduced wire deadline and no captured
phase. That failure remains unclassified. The same-generation renewal
control held apply while its own post-Reserve lookup waited for the held
entry. No later loaded round ran.

The allowance tests check frame and copy accounting under concurrent
writes. Keep conflicting lease turnover in dedicated recovery controls.

## Decision

1. The allowance tests form and warm the same one-voter store on its
   normal lease schedule. Stop the renewal owner after the warm write
   and require one real 600 s grant to apply. Require live local
   authority with headroom, then compare the applied range, membership
   epoch, holder incarnation, generation and expiry with the original
   lease before interpreting any collected write result. A changed or
   expired premise is a continuity failure distinct from a failure to
   install the lease. Use single-shot
   requests with released main's unchanged wire metadata, including no
   caller deadline. Preserve the concurrent writes, frame/copy counts,
   both allowances and zero remaining charges.
2. Keep the recovery controls on the normal lease store. A retry is
   admitted only for a fresh, unambiguous applied Reserve LineageClosed
   refusal joined to the exact request and a witnessed grant gap on its
   signed claim. The retry uses the same identity and bytes and one
   budget for submissions and backoff. Reserve CommitFromFuture stays
   outside admission. D3's child lease lapse and status 26 stay
   diagnostic without widening this retry policy.
3. In D3 2a, pause after the post-Reserve lookup and before sending
   children. The original reservation must already be applied below the
   held renewal index. Let the holder see the expired lease before
   releasing that renewal, and release waits on failure. Preserve the
   typed LeaseMissing result, original reservation and exact copy and
   frame assertions. D3 2b preserves its terminal original answer and
   fresh identity without a duplicate copy.
4. In test builds, opt-in write tracing retains a bounded node-local
   deadline snapshot per exact sent identity, with budget, monotonic
   entry and answer, ownership and child phase at the answer. Owned
   completion is recorded separately. No logging or I/O is required to
   take the snapshot, and the answer and ownership rules are unchanged.

## Controls and validation

The test-only RED revision disables C1's admitted retry, forces a real
regrant across expiry in the allowance continuity control, and withholds
the timer's test-only deadline observations. Confirm the intended
refusal, setup failure and missing observations before interpreting
GREEN. On GREEN check the pre-claim case through the write response and
absence of a reservation. In the owned case hold the local holder after
the child phase starts, receive the early answer and verify the
unchanged answer snapshot and one committed reservation after release.

Check both source pins with Rust 1.98.1 formatting and the frozen
four-diagnostic Clippy oracle. Run every new or changed control unloaded
by exact selection before any loaded start. Run both architecture
binaries and five fresh loaded, symlinked ext4 rounds under the existing
S1f envelope. Each of the four allowance tests, C1, N1–N3, D3 2a/2b and
the two deadline controls is required. Seal the first outcome and keep
the earlier stop. Builds and runs use separately reviewed packets.

## Follow-up

The earlier natural status 26 in the uncached fixture remains open.
Lease-proof and timeout controls provide evidence for this fixture change.
A product replan or a more specific answer to an applied Reserve refusal
would require a separate design for the same write identity.
