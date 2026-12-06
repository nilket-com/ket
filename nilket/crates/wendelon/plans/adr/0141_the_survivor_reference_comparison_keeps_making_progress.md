# ADR 0141. The survivor reference comparison keeps making progress

## Status

Accepted for test implementation in nilket, plan R1 e21f1c60d52a.
Stacked on the held ADR 0140.

## Context

The survivor proof fixture builds a grouped candidate and a second,
ordinary candidate on the same inputs. The second build exists only in
tests. Two loaded failures show it still running at its 120 second wall
limit. There is no result to distinguish slow progress from a stall.
The grouped candidate's production lead-up and staging retain their
original shared 60 second envelope.

## Decision

Capture a coherent, monotonic snapshot for the exact reference
invocation. Record its start, successfully proved survivors, last
progress, first and maximum gaps, and the result with its publication
time and final gap. Count nothing from the grouped build or a fixture
that uses the ordinary path by itself.

The reference must make progress within 30 seconds and finish within
600 seconds. A completed run is judged against the producer's observed
gaps and publication time even when it finishes between polls or
before the fixture starts observing. A pending run is judged from its
last producer progress. The watch remains live during a parked index
read, without restarting that read. Charge the lead-up and staging to
their existing bound, excluding only overlap with the comparison.

Keep all proof, equivalence, candidate, scratch and allowance
assertions. Seal the existing timing line with count and gap facts in
each loaded attempt. A reference stall is attributed to its phase.
A product failure requires independent evidence in a supported path.

## Validation

Use controls for a parked comparison with no proof, several proofs,
and all proofs recorded, a progressing slow comparison, the hard cap
with continuing progress, and a late publication between polls. Keep
the original production timing edge controls. The slow control uses
the real reference build and fails with the shortened old wall limit.
All holds release before teardown even when a test fails. Run the
two per-pin compile checks first, then the reviewed RED/GREEN and
five focused loaded starts after ADR 0140.
