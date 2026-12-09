# ADR 0150: the swap fixture cuts every joint member from the failed leader

The loaded S1f gate `stack-s1f-0146-0149-r3` (receipt `bc1109569367`) failed `replacement::a_swap_stopped_after_its_joint_configuration_resumes_to_its_target` at `replacement_tests.rs:439`: "the replacement's log goes past the joint entry LogId { leader_id: LeaderId { term: 1, node_id: 41 }, index: 36 }: Some(37)". The surviving full member, checked first, passed with its log at or before the joint entry. The test passed in all seven earlier S1f receipts on disk. No ADR in that stack changes `replacement_tests.rs`.

## The cut leaves out the replacement

The fixture's own comment states the invariant: "A leader replicates an entry alongside its own write, so the cut is what keeps the uniform step out of every log". When the leader applies the swap's joint configuration, the armed hook blocks the leader from the other members and fails its next append, which poisons its log and stops its Raft. The cut is built from `NODES` minus the leader: the surviving full member and the replaced voter, which is already stopped. The replacement joins as `ALLOCATED_BASE`. It is a member of the joint configuration, but it is never cut. Nothing in the fixture stops the leader from sending it an entry after the joint one before its Raft stops. Unloaded, the poisoned Raft usually stops first. Under the gate's load, the replacement received index 37.

What entry 37 was is not recorded. That is an open question for this ADR's evidence, not part of its decision.

## Decision: cut every joint member, and check the cut covers them

The cut is every member of the swap's joint configuration other than the leader. Here that is `NODES` minus the leader, plus `ALLOCATED_BASE`. The heal after the check covers the same set. Once the joint entry is applied, and before the leader is closed, the fixture reads the leader's applied membership. It requires every node of the joint configuration other than the leader to be in the cut, and names any member that is not. This makes the fixture's invariant a checked precondition rather than a timing outcome. Production code, the hook, the append-failure seam and the test's later assertions are unchanged.

## Deterministic controls

The post-gate fixes qualify together, in one combined build. So the RED for this fixture runs in the same binary as the GREEN, against the cut this ADR replaces, rather than on a separate parent build. The cut is built by `swap_cut(leader)`. The coverage check is the pure function `uncut_joint_members(cut, joint voter sets, leader)`, which returns the symmetric difference between the cut and the joint members other than the leader. The live test asserts it is empty.

- **RED.** A unit test builds the original cut (the full members other than the leader) for every leader and replaced-voter pair the control can choose. It requires the check to return exactly `[ALLOCATED_BASE]`. It passes only if the check catches the defect gate r3 exposed.
- **Unit GREEN.** For the same pairs, `swap_cut` leaves nothing uncut.
- **GREEN.** With the corrected cut, the coverage check passes and the test completes: both members at or before the joint entry, the resumed swap Done with `r_new = ALLOCATED_BASE`, the target membership after the joint entry, and the replacement caught up.
- **Loaded smoke.** The failure appeared only under load, so the GREEN binary runs one 12-process concurrent wave of this test under the lapse smoke's envelope (eight pinned load workers, CPUs 0–11). Require 12/12 passes, with no abort or panic. One wave, no retry.

New test cases live in `tests.rs` modules. The fixture keeps its name.

## Evidence and landing

Approve this plan before authoring the RED and GREEN trees. Qualify with fmt, the fixed Clippy oracle, the full Wendelon and Toron architecture suites, the controls above and the loaded smoke. This ADR changes only a test fixture, disjoint from ADRs 0146, 0147 and 0149, so the next combined S1f gate carries it. Stack Product CI and publication each have separate votes.
