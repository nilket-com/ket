# ADR 0198 - A lease does not start further ahead than two healthy clocks can differ

## Status
Built on ADR 0197. The plan was voted before its code was written (E/claude-dc409-plan, 360c5880). It closes DC-409 and
comes before the switch to ParentDecisions.

## Context
A holder stamps its lease request with its own bare clock. Only the leader's clock goes through a gate (ADR 0700). The
leader signed the lease from the request's stamp without comparing the two, and the reducer asks only that the start is
before the end. So a holder that was X ahead got leases that end X in the future.

The generation is the fence, so nothing wrong is written. But until that time nobody can take the range over (ADR 0729
says so at `TAKEOVER_GRACE_MS`), and the holder itself cannot renew once its clock is right, because the renewal would
shorten the lease. The drift monitor stops a node that is more than 500 ms off, but it looks once a second, and one
renewal can go out before.

## Decision
1. **The leader compares a request's stamp with its own gated stamp for that batch,** before it signs anything
   (`lease_outside_clock`).
2. **Ahead, it refuses more than 1,000 ms,** written as `TAKEOVER_GRACE_MS`: each of two healthy clocks may be 500 ms from
   the median. The way of the request only makes the difference smaller.
3. **Behind, it refuses only a lease that would be over already.** At the leader a request that is late looks the same as
   one from a clock that is behind, and a tight bound would refuse good renewals under load. This is no cure for a clock
   that is behind: such a holder still believes for a while that it holds a lease that the ring counts as over. The
   generation fences that, as before.
4. **The whole request is refused with `INTERNAL_ERROR`,** as when the leader has no gated stamp. The holder caches
   nothing, keeps what it has, and asks again at its next pass. The leader's warning names the holder and both numbers;
   it is the only place that says why.
5. **The leader's own batch passes the same function.** Its error is logged by its own lease manager.

The comparison is with the stamp and not with the ring's clock, which a takeover uses. That one can run ahead of every
wall clock; each renewal would then be refused until they caught up.

Nothing changes in the reducer, in the log or on the wire.

## Price
A holder whose clock is more than 1,000 ms ahead of the leader's is not renewed. Its leases run out and it stops taking
writes, and others take its ranges over.

## Verification
`node/parent_decisions_cluster_tests/lease_clock_ahead.rs`, six tests. The node's own lease manager is stopped and the
test asks once with a clock that is moved. Three rounds each, uncounted.

| | before | with it |
|---|---|---|
| a follower asks 600 s ahead | 34 of 34 ranges granted, the last lease ends in about 603 s | none granted, none cached |
| it asks again with a right clock | none granted | 34 of 34 |
| it asks 600 s ahead and stops | not all ranges taken over within 40 s | all after 3.8 to 4.0 s |
| it asks with a right clock and stops (control) | all after 4.5 s | all after 4.5 s |

The leader's own batch, the two bounds to the millisecond, and a request that is 1.5 s and 3 s behind have tests too. Four
parts were switched off one at a time, ahead, behind, the leader's own batch and the follower's request; each was noticed.
`a_lease_batch_is_stamped_when_it_is_built` asked with a clock 1,000 ms ahead; it now asks with 500 ms.

## Left out
- **A lease from before this, or from a leader of an older build,** has to run out. A bound in the reducer would change the
  replicated rule.
- **The mode Today.** Its single grants are not compared.
