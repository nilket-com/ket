# ADR 0200 - A holder that is refused its leases says so

## Status
Built on ADR 0198. The plan was voted before its code was written (E/fable-dc410-plan-r2, 7f846236). It closes DC-410.

## Context
A leader can refuse a lease request whole: it no longer leads, the request names another epoch, a target is not the
asker's, or it declines for a reason of its own. Since ADR 0198 one such reason is a clock: a holder more than 1,000 ms
ahead of the leader is refused with `INTERNAL_ERROR`.

The holder took every one of these as "nothing granted". It wrote no line and counted nothing, and asked again at its
next pass, until its leases ran out, it stopped taking writes and the others took its ranges over. ADR 0198 says so under
its decision 4: the leader's warning "is the only place that says why". On the node that loses its ranges nothing said
that anything was wrong.

## Decision
1. **The status of a whole refusal reaches the renewal pass.** `accept_leases_response` gives the granted leases or the
   status, and no longer an empty list for both.
2. **A refused request is counted:** `wendelon_data_ring_lease_refusals_total`, one for each request refused whole.
3. **One spell, from the first refused request until it ends.** A change of reason begins no new spell and does not set
   its time back; while leaders change the reasons can alternate.
4. **A pass is judged once, at its end.** A pass in which a request was refused is a refused one, whatever its other
   requests got. Otherwise:
   - **a lease was granted:** the spell ends with "granted again";
   - **the node had no range to ask for:** the spell ends with a line of its own, that the node asks for no lease any
     more. This is the case of ADR 0198 run to its end, and the line does not say "granted";
   - **anything else** (no leader, no answer, an error, the budget, nothing granted) leaves the spell as it is. A pass
     that reaches its budget before it has its targets is judged so too, where it ends.
5. **It speaks at the first refusal,** as a warning with the reason in words, the node asked, the epoch, the number of
   ranges with the first and the last, and how long the spell has lasted. **Again after 60 s** since its last line, and
   for **another reason than the one last named once that line is 10 s old.** The two ends are info lines.
6. **How long already is a gauge,** `wendelon_data_ring_lease_refused_seconds`: whole seconds, never less than 1 while a
   spell lasts, 0 written once when it ends. A node without a spell does not write it.
7. **The words do not claim a cause the status does not carry.** For `INTERNAL_ERROR`: the leader refused the request and
   its log says why, with the clock of ADR 0198 named as one case.

The rule is one function without a clock or a log of its own (`network/data_server/lease_pass/lease_refusal.rs`, `judge`). The
record is part of the node's decision state, so the bounded root file of the data server does not grow.

Nothing changes on the wire, in the reducer or in what the leader does.

## Price
One more line at the first refused request of a node, which during a change of leader is an ordinary event that ends with
the next pass. It is a warning all the same: a node cannot tell a short refusal from the beginning of a long one.

## Verification
Uncounted, on bigfoot.

- **The rule alone,** `network/data_server/lease_pass/lease_refusal.rs`, 13 tests without a cluster: the first line, the silence within
  the minute, the line after 60 s counted from the last one, another reason after 10 s and not after 9, alternating
  reasons as one spell whose time does not go back, both ends, a pass that settles nothing, the gauge, and a pass with one
  request granted and another refused.
- **In a cluster,** `node/parent_decisions_cluster_tests/lease_refusal_said.rs`, three tests with the staging of ADR 0198: the
  node's own lease manager is stopped and each pass is asked for with a clock of the test's choosing.

| a follower with 34 ranges | before (the tests alone, nothing feeding the record) | with it |
|---|---|---|
| refused six passes with a clock 600 s ahead, then asked with a right clock | no line, nothing counted; the test fails | one warning at the first pass with all 34 ranges, none at the next five, the counter up; then "granted again" once and the gauge at 0 |
| refused with the clock ahead until the others have taken its ranges | no line; the test fails | one warning, then after 19 to 37 refused passes in 4.8 to 9.3 s the line that it asks no more, and no "granted"; 3 rounds |

- A pass that ends before it asks is judged: the third cluster test calls that end twice on a node in a spell.
- **Seventeen parts were switched off one at a time:** the count, the status on its way to the pass, the first line, the 60 s,
  the 10 s in both directions, the new reason, a new reason as a new spell, the end without a range said as a grant, that
  end left out, an unsettled pass taken as a grant, a grant that outweighs a refusal, the gauge at 0 within a spell, the
  gauge not cleared at either end, the gauge not written by an unsettled pass, and a pass that ends before it asks
  left unjudged. Each was noticed by a named test.
- `only_a_whole_valid_leases_response_is_cached` now asks for the status of each of the four whole refusals.

## Left out
- **The leader's own refused batch** keeps its warning at each pass. It was never silent.
- **A range denied inside a granted answer** (`DENIED_OVERLAP`) is another case, with its own question of what is normal
  during a takeover. It is in the register.
- **A status on the wire that says "clock".** A change between builds for one line of text; the leader's log has the
  numbers.
- **The mode Today.** Its single grants do not pass here.
