# ADR 0134. An epoch advance checks both ends of the recorded edge

## Decision

U3 of the apply-time invariant census governs AdvanceEpoch in Today and ParentDecisions. Two independently proposed edges can have the same epoch number and different configurations. In the baseline witness a conflicting predecessor advanced the recorded history and pruned 129 ParentDecisions lineages. A snapshot taken afterward carried those effects into the suffix.

1. An edge joins consecutive representable epoch numbers. On empty history the reducer accepts the initial edge. Otherwise a new edge extends the latest recorded configuration exactly. A replay of an existing edge succeeds when both recorded configurations equal the proposal, even after subsequent advances. A conflict returns a typed refusal before changing either map or pruning. Raft still consumes the log index.
2. A valid new edge still passes the ParentDecisions placement seal. The control and replacement callers inspect the applied response. A duplicate fast path must check both endpoints. An application conflict must reach the caller even if Raft successfully committed the entry.
3. Under the pre-release format contract, both modes change their replay rule in place. Today uses WAL and snapshot format 38 and Raft frame 31. ParentDecisions uses store format 39, marker v28 and Raft frame 32. Format 22 was already assigned to ParentDecisions. An incompatible frame fails before its body is applied. General HRFT stays at version 1.
4. Opening older files refuses their format and preserves WAL and snapshot bytes. The earlier PD marker refuses at admission. Whole-directory preservation at node open also depends on RT-1 placing admission before ownership consumes CLEAN_SHUTDOWN. Nobody resets an operator store as part of this change.

## Algebra

The epoch number is the key in the history. An edge is identified by both complete configurations, including peer addresses, roles and capabilities. Applying the same recorded edge twice has the same domain effect as applying it once. A second edge with the same epoch numbers and a different endpoint is refused. For a new edge, recording its endpoints and pruning the old lineages happen in the same reducer transition.

## Consequences

A mixed-version group can lose quorum. The format refusal preserves existing WAL and snapshot bytes. Today replacement removal already reads the latest durable epoch and returns early on empty history, before changing Raft membership. ParentDecisions handles replacement through its separate instance protocol.

## Verification

Exercise genesis, normal successors, exact duplicates, conflicting endpoints, gaps and overflow, and the placement seal. Compare current replay with a snapshot and suffix in each mode. Exercise old-format open and the peer frame fence. Preserve the sealed baseline RED separately. RZ-1 allocates subsequent numbers.
