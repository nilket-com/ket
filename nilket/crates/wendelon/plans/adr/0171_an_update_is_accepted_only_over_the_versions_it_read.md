# ADR 0171. An update is accepted only over the versions it read

## Status

Proposed on signed main `c98299b0` after Wendelon ADR 0170 (DC-347 certification worker fix and the DC-348 fixture repair). This revision rebases accepted source `727384a5` (historical ADR 0170, packet `db6a0757`) from `06774502` as ADR 0171. This rebases the held plan and implementation (`958db943`, `89b33f58`) from `2df73d04`. The design and prototype were reviewed under earlier numbers (draft r7, `10816355`, then signed plan `61810681` and implementation `256dfbe4` on `934158ff`). The operator put this fix before cluster resizing and before the ParentDecisions (PD) default. This ADR predeclares a replacement for R4's G start condition and B6 backlog limit before measuring the candidate.

## Context

Historical source references below describe the pre-change code on `06774502`; their line numbers are not relabelled as current-main locations. Paths are under `src/` unless named otherwise.

- **Acknowledged updates are lost.** Two sessions of 100 `UPDATE tally SET n = n + 1` are acknowledged 200 times and store 100 to 144, in 9 of 9 PD runs (`dc22-ordered-evidence/d8-work/RESULT.md`).
- **It is the written contract.** Toron ADR 0063 D16 claims neither lost-update detection nor compare-and-set. Toron reads the rows, computes new ones and sends an ordinary write, without the read's cut or the versions read (../toron/src/coordinator.rs:3646-3700).
- **Nobody can notice today.** An ordinary write's claim carries ranges, counts and digests, no keys (consensus/decisions.rs:232-267); only a DELETE names its rows. So the reducer cannot see that two parents share a key. A store knows its keys, but not what is decided next.
- **A late write can be hidden too.** A version wins by its HLC. A write stamped before another and decided after it is acknowledged and never seen. ADR 0157 orders a write only against commits reserved before its lookup.

## Decision

**Scope.** Primary-key tables whose row place is a function of the key alone, the condition a DELETE has today (consensus/decisions.rs:439-463). Every SQL table qualifies. In a `ColumnProjection` table a key can move to another holder: a conditional write there is refused, and other writes behave as today, without this guarantee. KV, append-only tables and CTAS chunks are out of scope.

- **D1. Two predicates, judged against accepted versions only.**
  - **P1, for every write** (INSERT, row write, UPDATE, DELETE tombstone): its HLC is strictly above the HLC of every accepted version of each key.
  - **P2, for a conditional write**: no version of any key was accepted at a decision after its cut K.
  - A plain write has no K and is never judged by P2.
  - Both can only turn from true to false, so a conflict found once is final.
- **D2. The decision state keeps a filter per table.** 1024 buckets of the canonical key identity. A bucket has its last accepted decision index and its greatest accepted HLC, as two values.
  - Each child names the buckets of its keys: a strictly increasing list of 16-bit numbers when that is shorter than 128 bytes, otherwise a bitmap of 128 bytes. The other form is refused. A replica recomputes them from the rows before it signs, and the claim digest covers them. Nothing is truncated.
  - **T** is the cut of the current generation (`Generations::fr`). The apply of CommitGeneration removes exactly the buckets whose last decision is at or before its T, and folds their HLCs into one floor for the table, which only rises. When T covers a permanent logical drop, remove the entire filter including the floor. A new table with the same name has a new object identity and inherits nothing. Floor and buckets go through snapshot, install and reopen unchanged.
  - A bucket's **bound** is always the greater of the table floor and its own HLC, also for a bucket that was never removed: a removed one can come back with a lower HLC.
  - A filter hit asks for proof. It never refuses.
- **D3. The holder proves, at a stated index.** A signed body of its own, apart from the durability acknowledgement, names the cluster id, parent key, reservation, claim digest, child ordinal, lineage, holder incarnation, the applied index A, and P1 and P2 for the child's rows.
  - A is fixed first. The holder then reads the decisions through A, the active base of that state's generation and every accepted child in its range through A. If a child is missing or the base changes, it repairs and tries again; it gives no verdict. This covers a new holder after a takeover or a replacement.
  - Use ADR 0164's `local_child_in` for the candidate and retained children. It checks the intent and every owner against the reservation and ordinal in one transaction. A complete child with missing or foreign ownership cannot produce a verdict. Only an absent or incomplete child is eligible for repair.
  - P2 looks at retained parents decided in (K, A], whatever their reservation. A folded version needs no look: it was decided at or before T (`covered`, consensus/decisions/generations.rs:243), and K is at least T.
  - P1 looks up the key in the accepted tail and the certified base, tombstones included, for the keys whose bucket bound is at or above the write's HLC. A primary-key winner never ages out (ADR 0121), so this is complete.
  - **A proof can be continued.** Only a decision after A can turn P1 or P2 false, and a fold moves versions without changing them. So a holder that has found a child clear through A1 only has to look at the parents **decided** in (A1, A2], whatever their reservation, against every key of the child, tombstones included. Then it signs A2.
    - It continues only from a complete pass whose checks at the end have passed, and only for the same reservation, claim digest, ordinal, lineage, holder incarnation and schema generation, with A1 at or after the T of the state at A2. Authority and generation are checked again at both ends. If one of these fails, or a child is missing, it starts over with a full pass. (While the reservation is undecided no T can pass it: `covered`, consensus/decisions/generations.rs:243. The check on A1 is a guard.)
    - After the rows are read, the holder takes a new A, looks at what was decided meanwhile, and repeats this until nothing is new or a fixed number of rounds is reached. Only then does it sign. The same happens after a wait for a generation to become active.
    - Anything it keeps from one request to the next is in memory only, bounded in bytes, dropped once the reservation is decided, and may be dropped at any time. The first version keeps nothing.
- **D4. Finalize decides in one apply.** The replay, the lineages and the durability quorum come first, as today. Without a quorum the answer is missing acknowledgements, and nothing below is looked at. Then:
  1. Every verdict in the command is verified and bound before any is used: signature, cluster id, parent key, reservation, claim digest, child ordinal, and the child's actual holder with its lineage and incarnation, and `reservation <= A < this log index`. A P2 verdict on a plain write is invalid. One invalid verdict refuses the command, and nothing is recorded, as for an acknowledgement today.
  2. A conditional write with K below T is refused, durably, as an expired cut.
  3. A conflict refuses the whole parent, durably. The cause is P2 if any child fails P2, otherwise P1, over all verdicts and whatever their order. **A conflict is never too old**: neither T nor a later decision in a bucket matters, because it stays true. Tentative ownership at a store is never a conflict.
  4. A child passes P1 if its HLC is strictly above the bound of every bucket it touches. A conditional child passes P2 if no touched bucket has a decision after K. No proof is needed then.
  5. Otherwise it needs a clear verdict that is also fresh: `A >= T`, and no decision after **its own** A in any bucket it touches.
  6. If every child passes, the parent is accepted. If not, the answer is missing proof.
- **D5. The owned write sends its first Finalize even if the caller has timed out.** Only a missing proof answer triggers a further attempt on the same reservation, without appending rows, within the caller's deadline. All children that need one are asked at the same time, because each verdict ages while the others are fetched. After an answer without a proof the coordinator waits a little longer each time. If the deadline ends first, the outcome is unknown, not refused, and the reservation settles under product ADR 0739. No other parent waits for it.
- **D6. The cut K** is bound to the tenant, the table object, its schema generation and the cluster id. Mode and cut are part of the request digest as well as of the claim: the same id and rows with another cut, or plain instead of conditional, is an identity conflict, also after settlement. Reserve requires `T <= K < reservation`. A refusal there leaves no record.
  - Reserve checks the schema generation before testing K against T. A stale schema and an expired cut have separate unrecorded refusals. A future schema generation is malformed.
  - **The fence request.** The leader supplies one linearizable read barrier. The serving Data node, which may itself be the leader, waits until it has applied through that barrier. In one read of that applied state it resolves the tenant-wide operation identity. A retained identity returns its TableResolution including the cause of a refusal. An invalid or retired identity returns that fact. None of these responses grants a cut. For a fresh identity, require a bound cluster and the named, servable, eligible table at the requested generation. Return the applied index K from that same state with the cluster, tenant, table object, generation and operation identity. A failed barrier, failed catch-up or missing binding grants no fence. Issuing a fence makes no reservation. K may exceed the barrier. Two fresh requests may receive the same K.
- **D7. A read can prove its cut.** A fenced table query carries the whole fence, with no historical bound. It must match the tenant, object and schema generation. The reader refuses before it emits anything if its cut is lower or the id differs. No path, forwarding and retries included, falls back to a plain read or a plain write.
- **D8. The cluster gets an id.** The leader proposes a random one with the first `BindRetention`. The first committed one wins and never changes. Apply never generates it. It survives physical recovery, replacement and resizing. A logical restore requires distinct, bound source and target identities. Compare before the first target write, repeat under the restore hold before importing data, and recheck the target identity at completion.
- **D9. The causes are typed, and recorded ones are kept.**
  - Recorded at Finalize: P1, P2 and expired cut. Each is separate on the wire, in the record and in a settled receipt. `TableResolution::Refused` (consensus/decisions.rs:4515) gains the cause.
  - Not recorded: a cut refused at Reserve, and the identity conflict (consensus/decisions.rs:3419). The latter is judged against the original record and never replaces it.
  - A recorded refusal is known not to be committed and carries no counts and no RETURNING rows. An exhausted deadline is unknown. Callers of today keep `WRITE_REFUSED` with `KNOWN_NOT_COMMITTED`; the cause is added to it.
  - An unrecorded refusal after a possibly delivered request does not settle it. Preserve the operation identity and report indeterminate knowledge until a definitive answer is available.
- **D10. Formats.** Marker v28 to v29, PD WAL and snapshot 38 to 39, PD envelope 31 to 32. The local base index keeps ADR 0168 format 2. A v28 store is refused and left unchanged. The conditional request is a new message type, so an old server refuses it. Write responses retain their size. Two reserved bytes encode the version and refusal cause, with zeros for no detail. Rust callers matching the affected types must handle the optional field.
  - The logical backup manifest changes from version 1 to version 2. Version 2 records the source cluster identity so restore can require an independent target. This release cannot restore version 1 backups. It rejects the version 1 header before opening the body or changing the target.

Toron uses this in ADR 0632, which supersedes toron ADR 0063 D16 under PD. Until then Toron sends plain writes. P1 applies to INSERT, matched DELETE, row writes and the still plain UPDATE. That is safe alone: ADR 0157 already stamps a fresh write above every commit reserved before its lookup, so P1 refuses only a write that another one overtook.

## Rationale

- **The decision log already orders every acceptance.** The check needs no new authority that a restart, a takeover or a resize would have to carry.
- **Buckets alone would refuse too much.** A wide INSERT marks every bucket. Beside 10 updates per second, 86% of wide INSERTs that stay undecided 200 ms longer would fail, on rows nobody shares (`update-conflict-work/sizing.out`, arithmetic).
- **T, not K_min.** K_min is the log index of the generation commit itself. Comparing with it would refuse every conditional write in flight at each commit: about 0.1% at one per minute, about 12% at one per 500 ms (arithmetic, at 62 ms per update).
- **Independent checks at each replica are unsound.** Two majorities can each sign clean for two overlapping updates.
- **One conflict authority at the range holder** would be exact, but its list of undecided signatures becomes state that every change of holder must hand over.
- **Keys in every claim** would be exact too. A child may have 2^20 rows, and a claim is capped at 64 KiB.

## Consequences (The "Negatives")

- **An INSERT can fail that succeeds today**: when a newer version of one of its keys was accepted first. Today it is acknowledged and hidden.
- **An update can fail with a conflict.** The caller sends it again as a new statement. Automatic re-runs need a durable record per statement and are a later ADR.
- **Some statements take an extra round** for the proof. The bench bounds it.
- **A conditional write whose K is below T is refused** without a conflict, as an expired cut. Its age alone does not matter. It has to take its cut before T and still be undecided when that generation commits.
- **No promise against starvation.** A child that needs a proof (D4.4) is accepted only if no bucket it touches gets a new decision between the A its own holder signed and the Finalize. A wide child touches every bucket, so then any other write accepted into the table counts. Continuing the proof is meant to keep that window short for many rows too: the rows are read before the A that is signed, not after it. The last look at new decisions, a used-up number of rounds, a wait for a generation and the slowest child can still lengthen it. Without the continuation the window contains the whole pass over the rows: about 0.37 s for the 65,536 rows that one SQL write may have. That is extrapolated linearly from a forced check of 2^20 rows over all buckets (`adr0161-bench-r2-run1`, Part A), not measured at that size.
- **No serializability**: rows that a statement only reads are not protected. Cutover check D8 (plain multi-row batches) stays open.
- **More replicated state**: the buckets of recently written tables.
- **An equal full HLC on one key** can still stall at the store before any quorum when another live intent owns the version or a copy of the record remains (storage/index/parent_intents.rs:456-474). ADR 0168 ignores owners at or below the installed cut. Its outcome is unknown until it settles.
- **Cluster resizing unit RZ-1 moves its format numbers** to v30, 40 and 33.

### Costs

A generation can be committed before its base is active on a holder. After DC-345, the longest local APPLY-to-INSTALL window measured in D-W5 was 408.24 ms across 24 installs (receipt `96649d7f`). This exceeds the 250 ms activation wait per proof request. The window is an observation from one arm, not an upper bound.

A conditional write whose cut K is below the new T expires. If the bucket bounds suffice, Finalize needs no holder proof. Otherwise a holder that sees the matching committed generation still inactive waits for activation, for at most 250 ms and within the remaining request budget. On notification it drops the prior pass and captures a fresh applied view. On timeout it supplies no proof. The coordinator backs off and retries Finalize on the same reservation with any other proofs, without appending rows again or extending the deadline. Expiry of that deadline leaves an unknown outcome. Activation lag alone never establishes a conflict.

The B2 limit is a 100 ms increase in p99 deciding time in each of five pairs. A write can spend more than 100 ms waiting or need another request. D-W5 measured no conditional writes. Its projected counts of 1, 3, 1, 2 and 3 exposed due times do not settle B2. Measure it in U1.

## Verification

**Benchmark before acceptance.** Compare current main `c98299b0` and the ADR 0171 candidate with identical measurement hooks, before Toron ADR 0632. Use R4 (`update-conflict-work/BENCH-PLAN-R4-draft2.md`, `5f5206b4`) except for the two explicit changes below. The accepted baseline receipt `cdf27580` has all three L10 seeds holding, N and M holding, and every G statement accepted, but G does not hold because its small-write backlog exceeded 20 at 5 of 29 ticks. Its driver left `w` unset. R4 section 4's table selects `w = 5` from the highest L rate that held (10); this ADR authorizes that selection while superseding R4's G-holds start condition for this comparison. It does not claim that G holds. R4 itself is unchanged. B0 must sustain the INSERT load before measuring the candidate. Repeat U1 with freshly built baseline and candidate binaries in separate empty targets. At B0 every INSERT must be accepted, including warm-up and tail. At each full ten-second tick of the counted interval at most 20 may be due and unaccepted. Under R4 section 9.3 a B0 miss stops the run for a new load decision. Count every submission including warm-up and background work. Keep the original bytes, identity and fence across retryable attempts within one deadline.
- **Unchanged gates:** B0–B5, Part A, Part C, the controls, the load-real and filter-hit rules, retry accounting and R4's retention of invalid and failed runs. B1 requires all 10,000 statements on disjoint keys to succeed. In B2 the increase in p99 deciding time for a conditional write beside wide INSERTs at `w = 5` must stay within 100 ms in each of five pairs.
- **B6 correctness and large INSERTs:** every statement of both streams must be accepted in every arm, warm-up included. Any final refusal, timeout, unknown or lost statement blocks; retryable attempt statuses remain governed by R4 section 3. The ten-pair upper bound on the candidate/baseline large-INSERT median statement-time ratios remains `m + 2.262 * s / sqrt(10) <= 1.25`, with sample deviation `s`. R4 section 7's proof-hit and continuation validity rules remain. A missed limit remains a failure; an invalid repetition is retained and repeated only after a separate vote.
- **B6 small writes:** replace only R4 section 7's absolute limit of at most 20 small writes due and not accepted at each full 10-second tick and cutoff. For each pair, take the arithmetic mean of counted small-write statement times (due to final answer, retries included) in each arm, then the candidate/baseline ratio. The same ten-pair upper-bound formula must be at most `1.25` (blocking). A paired nearest-rank p99 ratio upper bound above `1.25` is a mandatory HOLD for discussion, never an automatic pass or failure. Report each arm and pair's offered count, p50, p95, p99, maximum, mean, reply-free `long_gaps`, stall fraction over one second, and absolute backlog (ticks over 20, maximum and mean, including cutoff). G hold/not-hold is reported for both sides. Absolute backlog and G hold are nonblocking here; DC-334(c) remains open. G correctness remains blocking. No A/A run is a prerequisite; any later A/A diagnosis cannot change this predeclared gate for an already measured candidate. Do not infer a performance pass from the existing single baseline sample.
- Use the section 6 upper bound over ten paired median ratios for B3–B5: at most 5% for wide and one-row INSERTs. In Part A check the widest claims fit 64 KiB and report apply, proof and snapshot costs, including decode and validation. In Part C apply the operation and byte limits of section 8 to three clean pairs. Retain all failed and invalid runs under section 9. Run over loopback on one host. Timings with stores in memory say nothing about slow disks or networks. Part C counts work on disk.

**Tests, red first.**
- Two conditional writes of one key from one cut: one accepted, one refused by P2, in both finalize orders. A conditional write after an INSERT, a DELETE, or a DELETE and an INSERT that were accepted after its K: refused by P2.
- x has HLC 100 before K and a conditional write is stamped 99: refused by P1. Also with x folded into the base, as a tombstone, and under a positive retention window. A disjoint key is accepted.
- x at 100 is folded, its bucket comes back through a disjoint y at 50 that is accepted by proof, then x at 90 is refused. Also across a snapshot and a reopen.
- A write reserved before K and accepted after it conflicts.
- Child 1 signed at 10, its key changes at 11, child 2 signed at 12: not accepted.
- A generation commit between Reserve and Finalize: with K at T the write is judged exactly, with K one below T it is an expired cut. With and without a reopen.
- T = 10, K = 11, reserved at 12, clear verdict at A = 13, generation committed at 16. With another parent accepted at 15 in the same bucket, a new proof is needed, and it finds P2 if the key is the same. Without that parent, the verdict from before the commit still counts.
- Buckets X at 100 and Y at 50, with only X at or before T: after the commit every replica, and one restored from a snapshot, gives the same answer to a plain y at 90.
- A conflict signed before a later decision in its bucket, and before a generation commit, still refuses. A P2 verdict on a plain write is invalid.
- P2 in one child and P1 in another: P2, in both orders of the verdicts, on replay and after settlement.
- A wide INSERT and a conditional write share one key. INSERT accepted first, after K: the conditional write loses by P2. Conditional write accepted first: an INSERT with a lower HLC loses whole by P1, one with a higher HLC is accepted. With no shared key both are accepted.
- A conflict only in the certified base reaches the answer: through the holder's whole proof, P1 refuses the write. A competing write of two rows whose range spans the held key, in the same bucket but with another key, does not.
- A continued proof finds a parent reserved before A1 and decided after it, a tombstone, and a key whose bucket was not hit in the first pass. With a missing child, another incarnation or lineage, a changed generation, or A1 below T it starts over, and a conflict folded away in the gap is still found. With decisions that never stop, it ends after its fixed number of rounds.
- The same id and rows with another cut, and plain against conditional: identity conflict, before and after settlement.
- P1's equality rule at the reducer. The equal-HLC stall and its settlement at the store.
- A verdict or a Finalize from a lost lineage or incarnation is refused. After a process restart within the same incarnation and lineage, a still valid one is accepted, also when the generation changed in between, and one with a gap after its A is not. A new holder with a missing child gives no verdict.
- A conflict gives the same cause in the original response, on a retry and on resolve, also after settlement, on the write path and on the DELETE path, without counts or rows. A deadline during the proof is unknown.
- A fence request with an id that is applied, refused, still open, settled, retired or invalid answers that and no K, also right after a leader change.
- Validate seeded histories and corrupted snapshots, including the folded filter floor, out-of-order decisions and a dropped table. Repeat the holder tests with a generation between passes and with a rival folded before Reserve.
- A cut from before a logical restore is refused after it. A second cluster id does not replace the first.

**Live**, in the product suite with the Toron ADR: 200 acknowledged increments store 200, with every submission logged and only definite conflicts sent again under new ids.

## Open Questions

- What a slow network adds. Each renewal of a proof costs at least one more round trip, and the bench runs over loopback.


## Rebase after the landed certification worker fix

Historical lost-UPDATE evidence uses ADR 0169 and later ADR 0170. Those packet names, digests, outcomes and failed runs remain unchanged. The independent certification-worker fix now owns ADR 0170 on main; this unit is ADR 0171 and resizing takes its number in subsequent landing order. The old source packet `db6a0757eb6c1b3e2c004da8a4c2d138fd37a6f0e692e02f506721ad50c57bd2` remains the exact comparison input, not a qualification of this rebase.

The implementation is the clean three-way merge of that accepted source with main `c98299b06f117d5144288a21b452e86de93291bf`, after renumbering only labels introduced by the old lost-UPDATE change and renaming its plan path. Existing main ADR0170 comments, test names, worker wrappers, synchronous survivor traversal and the DC-348 directed-election repair remain unchanged. The production merge has no hand-written conflict resolution; the only difference from the recorded automatic merged tree is this plan text. ParentDecisions v29, WAL/snapshot39, Raft32 and backup2 remain the same proposed format transitions as in the accepted lost-UPDATE source. No format bump is added by this rebase.

Prior RED/GREEN/qualification and benchmark results are retained as historical evidence. They do not carry as fresh execution on this new base. RED controls, mutation reasons, full-library/architecture inventories, diagnostic parity and complete qualification require their own revised packets and votes. Toron ADR0632 remains separately reviewed; until its implementation passes the live two-session200-increment gate, the end-to-end UPDATE incident remains open.

The baseline of the next paired workload is current main c98299b0, freshly measured. Historical cdf27580, the DC-345408.24ms activation observation and old conditional-write results are not measurements of this new main. R4, w=5, B0 stop/correctness rules, paired B6 mean/p99 limits, retained failures and all original proof/validity gates remain unchanged. The full U1 additionally waits for accepted release timing RESULT and confirmation in the archived-proto B6 direct trace. Source preparation, metadata checks and SOURCE approval do not waive either gate and do not authorize a benchmark, landing or push.
