# ADR 0199 - A lost node's ranges are taken over before the first write too

## Status
Built on ADR 0198. The plan was voted before its code was written (E/claude-dc392-plan, draft 2, 00d74ea9), and so were its
failing tests (E/claude-dc392-red, 68c883c2). It closes DC-392 but for the case under "Left to RZ-2", and comes before the
switch to ParentDecisions.

## Context
Under ParentDecisions the first admitted Reserve records the placement (ADR 0173). Until then `takeover_candidates` named no
range and `take_over` refused with `FormationIncomplete`. So in a cluster that nobody had written to, a lost node kept its
ranges for ever:
- a write to one of them never committed;
- the lost node could not be replaced, because `promote_incarnation` wants its lineages gone first. Nothing said so.

One write to a range of a living node ended both, but no operator can be expected to know that.

The takeover was tied to the record because it moves authority among the replicas of a fixed set (ADR 0720). That set is
known without the record: `placement_under` gives it when the applied membership is uniform, has no learner but a
replacement's, and equals the last epoch's peers. The first Reserve records exactly that, and `placement_replicas` already
answers from it while nothing is recorded.

## Decision
1. **`takeover_candidates` asks for no record.** It takes the ring of `placement_replicas` and names nothing if the cluster is
   not formed.
2. **`take_over` judges by the same rule.** With a record the applied membership must equal it, as before (`MembershipSealed`).
   Without one the formed membership counts. While there is none, the answer stays `FormationIncomplete`, and it is given
   where it was, before the checks for a migration and for the successor's store. A membership wider than a plan can name is
   refused there too (`PlacementBound`).
3. **A takeover records no placement.** Only an admitted Reserve does, so a cluster without a write can still grow. A JOIN's new
   epoch drops every lineage, one that was taken over like any other.
4. **All four ParentDecisions versions go up by one:** the Raft frame to 34, the WAL and the snapshot to 41, the store's marker
   to `parent-decisions-v31`. No stored form changes, but the same entry is applied by this build and refused by an earlier
   one. Two members of different age must refuse each other's frames, and an earlier build must refuse a store whose log it
   would replay differently. So this build refuses the stores of the earlier one as well. There is no conversion.

The lapse, the grace, the stagger, the protection, the floor, the generation and the promotion are as they were.

**Against the first Reserve:** both are log entries. If the takeover is first, a Reserve that names the old lineage is refused
and one that names the new one is judged under it. If the Reserve is first, the takeover is judged by the record.

## Price
- All nodes change together and none goes back. A cluster of an earlier build starts anew.
- After every node of an unwritten cluster was stopped, those that start first may take the ranges of a late one, and the ranges
  do not go back. A written cluster does the same today.

## Left to RZ-2
**A node that joins while another one is down, before the first write.** The new epoch drops the lineages. Each living node gets
its primary ranges anew, the absent one asks for none, and a range without a lineage can be taken over by nobody. It ends
when the absent node returns or is replaced. A node lost between a cluster's forming and its first lease should be the same
case (read, not run). RZ-2 gives every range of a new ring a lineage. **Until then the operator's rule is: no new node while
another one is down.**

## Verification
Uncounted, on bigfoot unless said. The failing tests were shown on 16f4e581, ten rounds each (slim).

| no write before the loss | before | with it |
|---|---|---|
| a node is closed: its range is taken over | not within 60 s, 10 of 10 | after 4.35 to 4.42 s; the first write, to that range, after 4.94 to 5.01 s; 3 rounds |
| a node loses its disk: the replacement is activated | not within 120 s, 10 of 10 | after 5.30 to 5.31 s, 3 rounds |
| the same with three real daemons: the replacement is a full member | not activated within 60 s, 3 of 3 | after 5.8 to 7.7 s, 3 of 3; the first INSERT through Toron is accepted |

- `node/parent_decisions_cluster_tests/before_the_first_write.rs`, six cluster tests. Beside the two above: a fourth node joins
  after a takeover without a write, and the first write names all four; a takeover outlives a snapshot and a restart; and
  the case left to RZ-2, which ends when the absent node returns and when it is replaced.
- Three tests of the reducer: what the takeover changes and that it changes nothing else; that it needs a formed membership
  and every other condition; that a node proposes the same takeovers with and without a record.
- Six parts were switched off one at a time: the candidates' gate, the reducer's gate, the comparison with a recorded
  placement, a takeover that records one, the check that the cluster is formed, and the place of that refusal. Each was
  noticed.
- Real daemons of this build and of the one before refuse each other's stores and leave every file as it was.
