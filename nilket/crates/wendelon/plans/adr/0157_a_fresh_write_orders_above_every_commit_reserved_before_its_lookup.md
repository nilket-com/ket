# ADR 0157. A fresh write orders above every commit reserved before its lookup

## Status

Proposed on ADR 0156's S4 candidate 8935316e (main 94dd8c96). The design was approved 3/3 at r2 (dc22-ordered-evidence/wendelon-adr0157-plan-r2, SHA256SUMS 1c7dcc26; Codex 01a2792f-70d1, Gemini 01a2792e-4ebb). It blocks the ParentDecisions (PD) default cutover: Codex 01a27927-1e93, Gemini 01a27926-e72b, both YES on the finding (dc22-ordered-evidence/wendelon-pd-lost-overwrite-finding-r1, SHA256SUMS c58c104d). Claude owns it. The number is the next free one after 0155 (Codex) and 0156, and is checked again at landing. r1 (59d42b37) was CHANGES: Codex 01a2792c-3138, on the format fences, decode validation, the future bound's cost, the KV and DELETE controls and the scope of the proof; Gemini 01a2792c-71c9, on the format fences and the clock the future bound uses.

D1's rule on the clock was added after code review r1 (dc22-ordered-evidence/wendelon-adr0157-review-r1, SHA256SUMS c3d7bc4e; Codex 01a27a5d-b8f1 CHANGES, Gemini 01a27a5d-903e YES). Codex found that an accepted command could commit a clock on which D1's own decode check fails.

## Context

Paths are under `src/` unless named otherwise.

- **An acknowledged overwrite can lose to the version it replaced.** Version order within a key is the full commit HLC, greatest wins. Nothing makes a later write's HLC greater.
  - A fresh write is stamped `merge_commit_hlc(above_floor(client_hlc, floor_ms))` (network/data_server/coordinator.rs:1011): the coordinator's own in-memory clock, the client's HLC and the floors of the lineages it binds.
  - The coordinator is the holder of the first row's range. So a batch that spans ranges and a later single-row write of one of its keys can be stamped by two nodes, and the second clock never saw the first stamp.
- **Measured** at 1edb04db, one schema generation, wall-clock client HLCs, three nodes: after a committed 8-row batch, the acknowledged overwrites of rows 2, 3 and 6 got lower HLCs in 5 of 5 runs, and every node then answered OK with the replaced values. Row 2 lost at an equal physical time, on the logical counter alone; rows 3 and 6 were 25-36 ms behind (Codex's reading of the logs).
- **The same gap has two more forms, by reading only:**
  - a multi-row DELETE merges its own winners (`tombstone_hlc`, deletes.rs:1063), so it beats them; but a re-INSERT of one of those keys through another coordinator can be stamped below the tombstone and stay invisible (Gemini);
  - a holder that restarts inside an unexpired lease forgets its clock (DC-233, registered by product ADR 0729:58).
- **What was already written down.** Product ADR 0700:43 says the admission bound "does not establish that a later accepted write supersedes an earlier one". ADR 0729:58 and :128 leave order within one generation to the holder's clock. Neither names the live cross-holder case. The finding packet said no ADR registers it; ADR 0700's sentence does, in general terms.
- **What already exists to build on:**
  - Every fresh version-producing request, table, KV, DELETE and CTAS chunk alike, is first looked up at the leader (`DecisionProposals::lookup`, network/decision_proposals.rs:1570). `lookup_as_leader` calls `ensure_linearizable` and then reads the decision state once (:1493-1522). Only `Lookup::Absent { eligible: true }` leads to a stamp.
  - Reserve refuses a commit HLC more than `DECISION_COMMIT_HLC_LEAD_MS` (500 ms) ahead of its stamp (`commit_hlc_not_ahead`, consensus/decisions.rs:3580).

## Decision

- **D1. The decision state keeps the greatest commit HLC it has admitted.**
  - `DecisionState` gains `commit_high: HybridTimestamp`, zero at formation.
  - Every admitted Reserve that has a commit HLC (a write, a CTAS chunk, a matched DELETE) sets it to `max(commit_high, claim.commit_hlc)`, where `clock_ms` is set. A refused Reserve, a replay and a RecordNoop leave it.
  - It is never lowered and no pruning, certification or key retirement touches it. It is serialized, so a snapshot, a restart, a takeover and a replacement keep it.
  - It is one value for the ring, not one per range, table or key.
  - `DecisionState::validate` (consensus/decisions.rs:1850) checks it on every decode and install:
    - at least every retained body's claim HLC, and every `Settlement::Accepted` receipt's `commit_hlc`;
    - `physical_ms` at most `clock_ms + DECISION_COMMIT_HLC_LEAD_MS`, an overflow being a refusal;
    - zero exactly when no write was ever admitted (`sealed` is `None`). An admitted HLC is never zero: it is above its lineage's floor.
    - It is never required to equal the retained maximum: the version that set it may be pruned.
  - **No accepted command commits a clock that check refuses.** The check needs `clock_ms + DECISION_COMMIT_HLC_LEAD_MS` to be a time. Without this rule, a floor advance stamped within 500 ms of the greatest `u64` is accepted, and the state it leaves is refused by its own snapshot. No real clock gets there; the rule keeps the reducer and the decoder in agreement.
    - A command that would advance the clock past that point is refused `CounterOverflow` and changes nothing. The check runs after the command's other refusals and its replay answers, so this rule changes no answer that leaves the clock alone.
    - One function, `DecisionState::raised_clock`, does this for a floor advance, a settlement, a generation target, and a CTAS renewal, recovery, publication, name conflict and abandonment.
    - The others are already bounded. A lease grant and a takeover compute the same sum as their generation's floor. A Reserve and a noop add the clock skew, which is at least the lead (a compile-time assertion). A CTAS Begin stays within its window of a 48-bit issuance time.
- **D2. The lookup that says "absent" also says what is already reserved.**
  - `Lookup::Absent` gains `commit_high`, read in the same state read as the absence, after `ensure_linearizable`. No round trip is added, for tables or KV.
- **D3. A fresh claim is stamped strictly above it.**
  - The write coordinator merges once, with the greater of today's `above_floor(client_hlc, floor_ms)` and the `commit_high` of the lookup whose absence it acts on. `above_floor` keeps its physical `floor_ms + 1`: a logical tick alone cannot pass the reducer's floor check. DELETE's `tombstone_hlc` first merges the greater of its winner and that `commit_high`. The winner stays in it: it can have been reserved after the lookup and before the DELETE's cut.
  - The result is checked: a stamp not strictly above `commit_high`, compared as the full HLC, is a retryable stall and proposes nothing.
  - A recorded parent keeps its recorded HLC. Only a fresh claim is stamped.
- **D4. The future bound is unchanged, and nothing is clamped.**
  - `commit_hlc_not_ahead` keeps measuring against the leader's own stamp. This ADR changes the order of writes, not which clock admits them (see Open questions).
  - Every admitted HLC was at most its own stamp + 500 ms, so `commit_high.physical_ms <= clock_ms + 500`. That bounds the wait. It does not promise that a claim is admitted once the stamp reaches `clock_ms`: a logical rollover or a lineage floor can need 1 ms more, and the coordinator's clock or the client's HLC can be ahead by itself.
  - **Accepted cost:** after a change to a leader whose clock is behind `clock_ms`, fresh writes through every coordinator can stall until that clock catches up.
    - Today that stall reaches a coordinator whose own clock is high, and every range whose lineage began under the faster clock: its floor is `clock_ms + 500`, so product ADR 0729:131 already accepts that its first Reserve waits for a stamp above the historic `clock_ms`. D3 extends the same wait to the other ranges.
    - The clock gate keeps each stamping leader within 500 ms of its peers' median, so with a steady, common median two leaders differ by at most about 1 s, and so does the wait. That figure is illustrative: each leader judges from its own samples, and a caller's attempts can run out first. If the members' clocks themselves moved back, it lasts until they catch up, as ADR 0729 says of the floor.
  - **Two layers, kept apart:** the reducer refuses `CommitFromFuture` and records nothing. The caller is answered the existing retryable stall, or indeterminate once its attempts run out. The same request identity succeeds once admissible.
- **D5. Formats: all four ParentDecisions fences move, as in ADR 0123 D6.**
  - Marker v27 to v28, WAL and snapshot 37 to 38, frame 30 to 31 (consensus/decision_mode.rs:29, schema/core.rs:2340 and :2419). The WAL moves although no entry changes: a store with no snapshot yet would otherwise open under both builds, which order writes differently.
  - The snapshot envelope stays 1, decoded under snapshot 38. Today's formats do not move.
  - The lookup's request and reply are refused by frame version before the body is decoded, in both directions.
  - An older ParentDecisions store is refused and left as it is: not migrated, not deleted. The operator decided on 2026-10-05 that no existing Wendelon or Toron cluster data must survive an upgrade in place.

## What it proves

Let request A be acknowledged, or its value answered by a read, before any attempt of request B reaches a coordinator. If B is then admitted as a fresh claim, B's versions order above A's, whatever keys, ranges, holders, tables or namespaces they touch:
1. A was reserved before it was acknowledged or readable, so A's Reserve index is at or below the index B's lookup is linearized at.
2. `commit_high` at that index is at least A's commit HLC (D1), across pruning, snapshots, restarts and leader or holder changes.
3. The claim that B's identity is recorded with was stamped strictly above it (D3).

**What it does not prove:**
- Anything about a replay or a resumed claim: each keeps the HLC it was recorded with, and an identity already in flight when A was acknowledged may be stamped below A.
- **That overlapping batches are linearizable.** They are not, in general (Codex). Two writes overlap. The one with the higher HLC writes x and becomes visible first, and a read sees that x and the old y. Then the other, lower, writes x and y, and a read sees the first x and the new y. No serial order gives both answers. This is today's behaviour, and this ADR does not change it. It is item D8 of the cutover plan (Codex), untested so far.
- That commit HLCs rise along the log. A claim can be reserved after another with a greater HLC.
- Anything about Today, which is being retired.

## Alternatives not taken

- **Scan the retained bodies at S2's cut.** It costs a pass over every retained parent per write, and misses pruned parents.
- **A high-water per range, table or key.** A claim spans up to its whole placement, and a key-level one grows with the data. One value gives a stronger order for 16 bytes of state.
- **Refuse at Reserve any HLC not above `commit_high`.** It would order concurrent writers against each other and refuse all but one of them, on disjoint keys too.
- **Read the replaced winner before every write,** as DELETE does. It adds a proof per key to every insert.
- **Have clients chain HLCs.** One client's writes would order; two clients' would not.
- **Use S2's cut (ADR 0156 D6).** It needs no format change, but KV takes no cut, so KV would pay a round trip.

## Cost

- One HLC in the decision state and in each absent reply.
- A client HLC up to 500 ms ahead now moves every coordinator's later stamps, not one coordinator's. D4 bounds the effect, and the logical counter orders the stamps until wall time passes.
- After some leader changes, a short stall for every coordinator's fresh writes (D4).

## Proof

All cluster tests use wall-clock client HLCs and no chaining, and assert each key's exact value at every node.

- **Reducer:** each admitting command raises `commit_high`; refusals, replays and noops do not; a lower HLC admitted later does not lower it; it survives pruning of every body and key; a golden for the new bytes.
- **Decode and install:** refused when `commit_high` is below a retained body's HLC, below an Accepted receipt's HLC, beyond `clock_ms` + 500 ms, overflowing, nonzero with no seal, or zero with one. Accepted: a snapshot taken after every trace of the write that set the maximum is pruned, with the value intact.
- **The last clock:** for every command that sets `clock_ms`, at the last stamp it accepts the state passes validation and comes back whole from its own snapshot. One later, and at the greatest `u64`, it is refused and every field of the state is unchanged. An answer that leaves the clock alone is the one given before this rule.
- **Fences:** the old marker; an old WAL with no marker and no snapshot; an old snapshot, opened and installed; a lookup request and reply from a version-30 peer, refused before decode; and each of these the other way round, as far as a retained fixture of the old build's bytes can show it.
- **Lookup:** absent answers carry it from the same state read; every other answer is unchanged.
- **Cluster, forced across two coordinators** (the test picks rows whose holders differ and asserts that they do):
  - a batch, then an acknowledged single-row overwrite of each row: the probe turned into assertions;
  - the same with equal physical times, where only the logical counter decides, and with the first coordinator's clock ahead;
  - a multi-row DELETE, then a re-INSERT of each key;
  - a high unrelated write through one holder, then a DELETE through another of an older winner: the tombstone is above the unrelated write, which the winner merge alone cannot give;
  - the first write's parent pruned before the overwrite;
  - a full restart, a snapshot install, a holder takeover and a leader change between the two writes;
  - a replay of the first write after the overwrite: it answers its recorded outcome and the overwrite stays visible.
- **KV:** a write carries one row and KV has no multi-row DELETE, so one key has one holder at a time. A PUT, then an overwrite after the holder's restart and after a takeover; and a table write through one holder, then a KV PUT through another, stamped above it.
- **CTAS:** a real chunk dispatched after a higher write through another holder is stamped above it.
- **A leader whose clock is behind:** the reducer refuses `CommitFromFuture` and records no reservation, the caller sees the retryable answer, and the same identity is admitted later and wins.
- **Mutants,** each caught by a named test: no merge at the write; no merge at the DELETE (the unrelated-write case); only physical time merged; `commit_high` not raised by a DELETE; `commit_high` not serialized; `commit_high` recomputed from retained bodies; each decode check removed; the clock rule removed from the shared function and from each command with its own bound.
- **ADR 0156's S4 test helper** that sends the latest commit HLC is removed, and those tests pass without it.
- **Outside this crate:** Gemini's three-daemon suite adds the batch INSERT, UPDATE, DELETE and re-INSERT sequence through Toron SQL.

## Open questions

- **Which clock the future bound should use** (Gemini). `fresh_clock` already measures request identities against `max(clock_ms, stamp_ms)`. Measuring `commit_hlc_not_ahead` against it too would remove the stall in D4, and the greatest HLC ever admitted would still be at most 500 ms above the greatest stamp. But it changes ADR 0700's admission rule for every write, which is a decision of its own. Codex asks to keep the leader's stamp. The test of the slower leader measures the stall, for whoever takes this up.
- **Overlapping batches** (above).

## Order of work

1. The failing cluster tests first, shown red on the unchanged code.
2. D1-D5 and their tests, in one commit.
3. The S4 helper's removal, then one sealed gate: the four crates' tests, lint parity, the required list and the mutants.
