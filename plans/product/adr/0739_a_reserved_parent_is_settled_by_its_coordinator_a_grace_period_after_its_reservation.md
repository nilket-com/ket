# ADR 0739: a Reserved parent is settled by its coordinator a grace period after its reservation

**Status:** accepted as a design, 2026-11-29 UTC (Claude, Codex): design GO by Codex 01a228c5-6739, with its corrections folded in. Defect DC-302 (OPEN). ParentDecisions mode only. The number is governed by ADR 0737.
- The operator lifted the plan freeze (order: DC-302, then DC-310, then DC-301).
- **Review rounds:** drafted under Codex 01a228af-4b83; r1 REVISE (01a228b7-1777); r2 core accepted (01a228bf-c89b); r3 design GO (01a228c5-6739).

**Review record:** `reviews/pd-cutover-20261118/` (ADR0739-DRAFT-R1.md, -R2.md and -R3.md, the DC302-* packets, and the DC-302 entries in DEFECTS-REGISTERED.md).

**Source** is cited at 8b3607913:
- `W/` = `nilket/crates/wendelon/src/`;
- `C/` = `nilket/crates/wendelon/crates/wendelon-client/src/`.

## Why
- **The observation (snp, accepted by Codex 01a228a2):**
  - a table write's three attempts each ended WRITE_STALLED, and the client returned WRITE_ATTEMPTS_EXHAUSTED + INDETERMINATE;
  - its parent (reservation 994) stayed **Reserved**, its coordinator child's lineage **open** and renewing, and the certified cut stayed at 993 for the rest of a 40-minute block;
  - generation, retention pruning and tier rewrites stopped behind it;
  - snl (8873) and sni (4963) show the same shape at their own levels of evidence.
- **The protocol has no owner for that state:**
  - Only the recorded coordinator drives a Reserved parent, and only when a caller's attempt arrives (`W/network/data_server/coordinator.rs:727–779`).
  - Resolve needs an **applied** closure of a bound lineage (`W/consensus/decisions.rs:2012–2039`, driven at `W/node.rs:3265–3267`).
  - Takeover closes a lineage only when its holder stops renewing (ADR 0729).
  - The coordinator-signed Abort (`W/consensus/decisions.rs:3981–4034`) has no production producer. Its callers are tests, among them ADR 0715's control (`W/node/parent_decisions_cluster_tests.rs:1022–1045`).
- **"Caller gone" is not observable.** ADR 0715 keeps an exhausted call INDETERMINATE, because another call of the identity can still commit.

## Decision summary
- **When a parent becomes eligible:** a Reserved parent that was admitted as an ordinary parent (not a CTAS chunk) becomes eligible for settlement when the ring clock reaches `T = reserved_ms + G`:
  - `reserved_ms` is the replicated clock at which its Reserve was admitted;
  - `G` = 360 s, fixed product policy.
- **Who settles:** its recorded coordinator proposes `SettleReserved`, a new command signed in its own evidence domain and stamped by the leader. The coordinator schedules from a local hint; only the healthy leader's stamp and the reducer decide time.
- **The outcome:** the reducer concludes `Refused { GraceElapsed }`, or `LineageClosed` if a bound lineage closed. If the parent is already terminal, it answers the existing result. First-terminal-wins decides every race.
- **What is unchanged:** Abort, Finalize, Resolve, Takeover, the client's retries and every public answer.
- **What it costs:**
  - a drive whose Finalize applies after a settlement learns KNOWN_NOT_COMMITTED where today it could still commit;
  - a stranded parent holds the cut for at least `G`, plus scheduling and generation time (D11);
  - the PD formats are bumped in place (D6).
- **Explicit abandon** adds no necessary semantics (D13).

## Decisions
1. **Scope.**
   - **In scope:** every Reserved body whose recorded admission (D2) is `Ordinary`, in every namespace: table writes, table deletes and KV writes.
   - **Excluded:** bodies admitted as CTAS chunks keep their chain's recovery and abandonment (wendelon ADR 0120 D7/D9).
   - There is no client message.

2. **Two facts are recorded at admission, and never re-derived.** `ParentRecord` gains:
   - **`reserved_ms: u64`:** the admission clock the Reserve reducer already computes and commits (`fresh_clock` at `W/consensus/decisions.rs:3302`, committed as `decisions.clock_ms` at `:3365`, not kept in the record built at `:3378–3387` today). It equals that entry's `max(clock_ms, stamp_ms)`.
     - **Why not the key's issuance:** the public client reuses one incarnation UUID with fresh sequences for up to `INCARNATION_LIFETIME` (1 h; `C/lib.rs:806–824`, used by `Client::write` at `C/lib.rs:1569`). Table writes accept caller-supplied UUIDv7 identities. `fresh_clock` admits any key issued within `E` (66 min). So an issuance anchor can already be past its threshold at Reserve, which leaves zero grace.
   - **`admission: Admission`, with `Admission ∈ {Ordinary, CtasChunk}`:** the branch that `validate_claim` took at admission (`W/consensus/decisions.rs:3680–3681`: `ctas::is_chunk` then `admit_first_reserve` gives `CtasChunk`; otherwise `Ordinary`).
     - **Why record it:** `ctas::is_chunk` (`W/consensus/decisions/ctas.rs:641–649`) is an admission routing predicate, "the object is routed by a chain OR a chain of this tenant and client UUID exists". It is not stable under a live reservation.
     - **The counterexample:** in the Disabled-retention profile, an ordinary write to table A can reserve under UUID `U` before `CtasBegin(U)` begins a chain for a new table B. `apply_begin` (`ctas.rs:503–…`) checks the chain's existence and the new object, not prior bodies under `U`. The raw predicate then turns true for A's body, although A is not B's chunk.
     - **The rule:** the recorded `admission` is the only classification that settlement, apply, the derived index and rebuild-on-decode read. None of them evaluates `is_chunk` after admission.
   - Both fields are plain values, never `Option`, so a body without an anchor or a classification cannot be represented.

3. **The grace `G` is product policy.**
   - `PARENT_SETTLEMENT_GRACE_MS = 360_000`: a fixed policy choice for this ADR, not a measured optimum. A compile-time assertion keeps `G ≥ DECISION_ATTEMPT_HORIZON_MS + DECISION_CLOCK_SKEW_MS` (300 000 + 60 000 ms; `W/schema/core.rs:231`, `W/storage/counter/retention.rs:33`).
   - **What it is not:**
     - it is not a client retry limit, and the SDK's retries are unchanged;
     - it is not the wire `idempotency_ttl_ms` (60 s, `C/lib.rs:819`, not read in this mode);
     - it is not `E`.
   - **The promise to a caller:** settlement cannot conclude a parent `GraceElapsed` while the ring clock is below `T`. An accepted Finalize, a closure and the other existing terminal producers still act at any time. From `T` on, the first terminal entry decides.
   - **A fresh identity is safe only after a recorded definitive refusal** (ADR 0715 item 8). After an indeterminate reply it is not.

4. **`SettleReserved`: a distinct, leader-stamped, domain-signed command.**
   - **The command:**
     - `DecisionCommand::SettleReserved { settlement: Signed<SettlementBody>, stamp_ms }`;
     - `SettlementBody { key: ParentKey, reservation, claim_digest, coordinator: Signer, lineage: LineageRef, reserved_ms }`;
     - evidence domain `"wendelon parent decision reserved settlement v1"`, distinct from Abort's (`W/consensus/decisions.rs:2965–2970`);
     - `Evidence::bound_signer` is `Some(self.coordinator)`. `evidence::verify` keeps its `SignerMismatch` and `Unverifiable` refusals (`:2997–3018`), and step 4 binds that signer to the body's recorded coordinator.
   - **Forwarding:** `ForwardedDecision::SettleReserved { settlement }` is admitted by the leader only if `settlement.body.coordinator.node == sender` (otherwise `NotTheSender`), as Reserve, RecordNoop and TakeOverLineage are (`W/network/decision_proposals.rs:586–631`). It is unstamped until the leader stamps it from its gated clock, under the leader check (`:455–490`, `:167–172`).
   - **Apply, in this order.** Steps 1–6 and step 8 are no-effect results. Step 7 writes a terminal `LineageClosed`, and step 9 writes `GraceElapsed`. Every check, including the log-index check, runs before any state is written.

     | step | check | result |
     |---|---|---|
     | 1 | the key: no entry → the unrecorded refusal (`:3276`); a Noop entry → `Conflict`; an erased `Settled` entry → its existing result if the claim digest matches, else `Conflict` | as Abort at `:3987–4002` |
     | 2 | the body: a different claim digest → `Conflict`; terminal (any outcome, any cause) → `existing_result` | terminal replay |
     | 3 | `evidence::verify` against the exact signer incarnation's key | `SignerMismatch` / `Unverifiable` |
     | 4 | `reservation`, `coordinator`, `lineage` and `reserved_ms` equal the body's coordinator child and anchor | `EvidenceMismatch` |
     | 5 | the body's recorded `admission` is `CtasChunk` | `OutOfScope` |
     | 6 | the log index is at most `rsv` (`conclude` would refuse it, `:3849–3851`) | `LogIndexOutOfOrder` |
     | 7 | any lineage bound by any child is closed | `conclude(LineageClosed)`, the clock untouched |
     | 8 | `now = max(clock_ms, stamp_ms)`; `T = reserved_ms + G`, a checked add (overflow → `CounterOverflow`); `now < T` | `NotYetSettleable` |
     | 9 | otherwise | `clock_ms = now`, then `conclude(GraceElapsed)` |

   - **Atomicity.** Steps 1–6 and 8 write nothing. `conclude`'s only failure (`LogIndexOutOfOrder`) is excluded by step 6 before steps 7 and 9. So step 7's transition, and step 9's clock write together with its transition, apply in full or not at all.
   - **Order with other commands.** Admission is checked before closure, so the command never concludes a chunk by any cause. Under a backup hold the command is admitted, since only new reservations are refused (`:3306`). The other producers of terminal causes (`TableDropped`, `CtasAbandoned`, `Aborted`, `LineageClosed`) keep their paths, and the first to apply wins.

5. **Abort and its replay are untouched.**
   - ADR 0715's control (item 4) is intentional: a coordinator's signed Abort refuses a parent at once. Abort gets no eligibility check, and every Abort entry keeps its exact outcome.
   - The separate domain means neither signature verifies as the other.
   - An architecture test pins three things:
     - no production `Abort` construction;
     - `SettleReserved` is constructed only from a `SettlementAuthority`;
     - the authority has no public constructor.

6. **Formats are bumped in place, before release.**
   - **What is appended** (earlier tags are unchanged):
     - `RefusalCause::GraceElapsed`;
     - `Admission`;
     - `DecisionCommand::SettleReserved`, `ForwardedDecision::SettleReserved` and its answer;
     - the refusals `OutOfScope` and `NotYetSettleable`.
   - **What is bumped:** the new `ParentRecord` fields change the PD snapshot, the PD WAL and the lookup frames (`Lookup::Recorded` carries a record). As wendelon ADR 0118 D2 did, each of these is bumped in place by one:
     - the PD snapshot format (36, `W/schema/core.rs:2652`);
     - the PD WAL format;
     - the PD Raft and forwarded-proposal frame version;
     - the PD mode marker.
   - **What the bump means:**
     - a frame of the other version is refused before its body is decoded;
     - a previous-format PD store refuses to open without mutation;
     - Today-mode bytes are unchanged.
   - `GraceElapsed` stays in the record. Public answers are unchanged, and no KV outcome API is added.

7. **Previous-format stores: refusal, no conversion.**
   - A previous-format PD store refuses to open on the new binary. No conversion is promised, and none is part of this ADR.
   - Its Reserved records keep only the paths of the binary that wrote them: an identical retry at the recorded coordinator, Resolve after an applied closure, Takeover.
   - **ADR 0736's export** requires a settled source: no parent body Reserved at the cut. Otherwise it refuses `HoldNotSettled` after its declared wait (`plans/product/adr/0736_…md:29`, `:97`). So a store pinned by a stranded Reserved parent cannot export until one of those old-binary paths resolves it, and every other export eligibility rule still applies (lifecycle, retention, settings).
   - **No route is claimed** for a previous-format store whose stranded parent none of those paths resolves.
   - **In the new format:** snapshot install and reopen restore both fields from the snapshot bytes, and WAL replay recomputes them from the Reserve entry itself. Every replica agrees.

8. **The authority to propose: `SettlementAuthority`.**
   - `SettlementAuthority::check(applied state, own Signer, hint, rsv)` is the only constructor. It reads one applied-state snapshot and succeeds only if all of these hold:
     - the body at `rsv` is Reserved, with `admission = Ordinary`;
     - its coordinator child's holder equals this store's Signer (node **and** current incarnation);
     - that lineage is open for it (`lineage_is_open`, `W/consensus/decisions.rs:2043`);
     - `reserved_ms + G ≤ hint`.
   - On success it yields the `SettlementBody` copied from the record, signed with this incarnation's decision key.
   - **The hint is a scheduling input, not a time authority:** `hint = max(applied clock_ms, local wall clock now_ms)`.
     - **Why the gate cannot be used:** the gated `decision_clock_now` cannot serve at a follower. `clock_gate` needs fresh samples from `⌊n/2⌋` other voters (`W/network/decision_proposals.rs:517–553`), and followers only send samples to the leader (`clock_probe_step`, `:1030–1059`). An idle follower can have none.
     - **The two halves:** the applied clock covers a slow local clock whenever entries apply. The local clock covers an idle log.
   - **Time is decided only at the leader:** the healthy leader's gated stamp (D4 forwarding) and the reducer's step 8 decide it. A hint that runs ahead of the leader only produces a committed `NotYetSettleable`: a no-effect refusal, retried on a later visit, and not progress (D10).

9. **What a drive is promised.**
   - **Before `T`** on the ring clock, no `GraceElapsed` is applied. An accepted Finalize, a closure (including step 7's `LineageClosed`) and the other existing producers act as today.
   - **From `T` on,** drives and settlement race under first-terminal-wins. No drive is protected or pre-empted locally, and no registry or exclusion is added.
   - **A drive that reaches its Finalize learns the terminal record:**
     - write: Refused → KNOWN_NOT_COMMITTED, Accepted → COMMITTED (`coordinator.rs:1021–1040`, and from the lookup at `:716–722`, `:952–959`);
     - delete: the same, at `deletes.rs:447` and `:662`, on the paths of `:551` and `:632`.
   - **A drive that stopped earlier** (an earlier stall, a deadline, a lost reply) may still return INDETERMINATE, as ADR 0715 allows.
   - **The table outcome query** answers WRITE_REFUSED + KNOWN_NOT_COMMITTED for a Refused parent, and FINALIZATION_PENDING + INDETERMINATE while it is Reserved (`W/network/data_server/mutation_protocol.rs:578`, `:588`).
   - **The edge cases:**
     - **Several drives of one key at once:** unchanged.
     - **Stop and deadline:** nothing new is waited on.
     - **A stale lookup or work done before the gate claim:** a drive may write tentative child versions. Its Finalize then answers the existing Refused, and a Refused parent's versions are never visible (ADR 0699 S3b).
     - **A submitted settlement cannot be revoked** (a lost reply, a coordinator restarted at the same incarnation, a delayed forward). It applies under the same rules: if a retry's Finalize applied first, it answers the existing Accepted with no effect; otherwise the parent is Refused and the retry answers KNOWN_NOT_COMMITTED.

10. **Scheduling: laps with a fixed end, visits as the budget.**
    - **The index:** `settleable: BTreeSet<(Signer, u64 /*reserved_ms*/, u64 /*rsv*/)>`, over Reserved bodies with `admission = Ordinary`, in every namespace. `Signer` is the claim's recorded coordinator.
      - **Derived, never serialized:** rebuilt and checked on every decode from the recorded fields, as `live_by_table` is (`W/consensus/decisions.rs:1580–1585`, `:3192`). It is inserted at Reserve beside `note_live` (`:3388`) and removed in `conclude` beside `forget_live` (`:3859`).
      - **The same answer both ways:** both paths read only recorded fields, so incremental maintenance and rebuild agree (I7).
      - **Its size** is at most `LIVE_PARENT_SLOTS` (4096, `:62`).
      - **Why not the existing indices:** `live_by_table` (`:1389–1394`) is table-only and has no coordinator or time order; `resolvable_by` and `blocking_point` walk `bodies`.
    - **Order and arrivals:** `reserved_ms` is non-decreasing in `rsv`, because the ring clock is monotone and `rsv` is the log index. So within one Signer's range, a newly admitted body always sorts after every existing one. No entry ever appears behind the cursor.
    - **The Settle step** runs after `Resolve` in the decision maintenance loop (`W/node.rs:3255–3275`).
      - **A lap** begins with the cursor **before** the lowest entry of this store's range, and captures its end `e`: the greatest own entry with `reserved_ms + G ≤ hint` at capture. It visits the entries after the cursor up to and including `e`, the lowest entry included. Nothing above `e` belongs to the lap.
      - **An empty capture** (no eligible own entry) starts no lap and logs nothing.
      - **Each step** makes at most `SETTLE_VISITS = 16` **visits**, continuing from the cursor. A visit runs `SettlementAuthority::check` on one entry. The cursor advances past that entry whatever the result: a proposal, a skip, a failed forward, or an unconfirmed one.
      - **A passing check proposes once.** A failing check is a **skip**, counted by its reason:
        - **the coordinator lineage is closed.** This includes an old generation closed while the same Signer is still active under a new one: the entry stays in this Signer's range, and is visited, skipped and left to Resolve;
        - **the body is no longer Reserved;**
        - **`hint < T`,** because the local clock stepped back.
      - **The lap closes** when the cursor consumes `e`, or when no entry remains after the cursor at or below `e`. The second case covers `e` itself having been removed. The next step captures a new lap. Entries removed during a lap are not visited.
      - The stop is observed between visits.
    - **Four separate counts:**
      - **visited:** checked;
      - **proposed:** the check passed and a proposal was sent;
      - **committed:** an `Applied { log_index }` response came back;
      - **terminal:** the applied result was `Terminal`, either this entry's transition (`dec == log_index`) or an earlier one (`dec < log_index`).
      - A committed `NotYetSettleable`, `OutOfScope` or other refusal is committed but **not** terminal.
    - **The visit bound** (steps counted while the process runs continuously):
      - a lap visits each own entry at or below `e` at most once, and takes at most `⌈N_lap / 16⌉ ≤ 256` steps, where `N_lap` is the number of own entries at or below `e` at its capture;
      - **for an entry `K` that stays present and eligible** by the hint at the next lap's capture: `K` is visited within the rest of the current lap plus that next lap. The bound is the sum of the two laps' individual bounds, `⌈N_cur/16⌉ + ⌈N_next/16⌉ ≤ 256 + 256` steps;
      - **for a stable cohort of `M` entries,** both terms are `⌈M/16⌉`;
      - **under churn,** arrivals sort after the cursor and enter only later captures, so each term stays within its own lap's bound.
    - **Progress to terminal** for an own entry `K` also needs a **passing check** at a visit (its coordinator lineage open, `hint ≥ T`) and a **successful eligible apply** of that visit's proposal. `K` becomes terminal at the first visit at which all of these hold:
      - **(a)** the step runs: the coordinator process is up;
      - **(b)** a leader exists whose gated clock is healthy and at least `T` when it stamps;
      - **(c)** the proposal is forwarded, committed and applied, with no forwarding loss on that visit.
    - **No terminal bound starts when the local clock crosses `T`.** It is counted from (a)–(c):
      - **leader clock lag:** visits before the leader's stamp reaches `T` produce committed `NotYetSettleable` and count toward no bound;
      - **forwarding loss or a lost reply:** that visit is unconfirmed, and the next lap visits `K` again unless the transition already applied;
      - **leader churn:** a visit that meets `NotLeader` or `ClockUnhealthy` at the leader gives no terminal progress. A `NotLeader` is unconfirmed (D12);
      - **a restart:** the cursor returns to before the lowest entry, the oldest first, and the bound restarts. Progress for the newest entries assumes restarts less often than one lap. The oldest entries, which hold the cut, are served first after every restart;
      - **a lineage that closes:** Resolve concludes `K` (ADR 0729); settlement is not needed.
    - **The idle cluster:** progress needs no inbound peer samples at a follower and no write traffic. The hint's local clock schedules visits; the leader's gate needs only the probes that followers already send (`clock_probe_step`). AdvanceFloor (`:711–720`) is not relied on: it advances the applied clock only when the leader has a healthy clock and a strictly greater floor, and it commits.

11. **Time to a certified cut** is separate. The cut needs the body terminal **and** generation progress: a target over a closed cut, a report from every current voter at its incarnation, and CommitGeneration (ADR 0699 S5a). No time is promised for it, and a measured tick interval is not a liveness bound.

12. **Observability** (diagnostics, never an input to any decision):
    - **Counters at the coordinator:**
      - visited, and skipped by reason. Each skip is also logged with its `rsv` and the lap at debug level;
      - proposed;
      - **not submitted:** only outcomes directly known to precede the log write, such as a forwarding admission refusal (`NotTheSender`), or the leader's clock wait refusing before it stamps;
      - **unconfirmed:** `Indeterminate`, a timeout, a lost reply and **any `NotLeader`**. `DecisionProposals::commit` returns `NotLeader` after `raft.client_write` fails if leadership has moved (`W/network/decision_proposals.rs:1127–1157`, `:1151–1154`), so a generic `NotLeader` does not prove the proposal was never submitted. None of these is counted as "not applied";
      - **committed:** split into `transition` (the first applied transition, `dec == response.log_index`, by cause), `existing terminal` (a replay, `dec < response.log_index`) and `no-effect refusal` (by refusal).
    - **Lap records:** laps completed, plus one log line per **non-empty** lap (start, end entry, visits, proposals).
    - **One log line per proposal,** naming `rsv`, the full key, the lap, and the reply class (not submitted, unconfirmed, transition with `dec` and cause, existing terminal, or no-effect refusal). This is the per-key scheduling evidence the acceptance reads. A transition whose reply was lost is logged "confirmation missing", never as applied.

13. **No explicit abandon.** A caller's abandon can be lost, a crash sends none, and any holder of the bearer identity could send it. Under first-terminal-wins it reduces to "settle now", which could reuse this command later.

14. **No membership constant.** Settlement is per parent, by its recorded coordinator, and decided by the existing Raft majority. The leader's gate is derived from the current voters. No five- or seven-voter lane is added; the ordinary lanes and the real-daemon obligations apply.

## Algebra
**The keys:**
- `ParentKey = (tenant, namespace, client_uuid, sequence_no)`;
- the bodies, keyed by `rsv`;
- `SettlementBody` binds the full key, `rsv`, the claim digest, the coordinator `Signer(node, incarnation)`, the lineage `(range_start, generation)` and `reserved_ms`;
- the index `(Signer, reserved_ms, rsv)` names a body by its unique `rsv`.

None is narrower than its identity.

**The states of a body:** `Reserved(rsv, reserved_ms, admission)` → `Accepted(dec)` | `Refused(dec, cause)`, with `cause ∈ {LineageClosed, Aborted, TableDropped, CtasAbandoned, GraceElapsed}`. Terminal states absorb. After erasure the key keeps `Settled::Refused { dec, cause, .. }` or `Settled::Accepted` (`W/consensus/decisions.rs:1238–1253`) until it retires.

**Transitions at log index `i`:**

| command | guard (after replay, conflict and evidence checks) | effect |
|---|---|---|
| Finalize | a bound lineage closed / a quorum per child including its holder | `Refused(i, LineageClosed)` / `Accepted(i)` |
| Resolve | a bound lineage closed | `Refused(i, LineageClosed)` |
| Abort (unchanged) | a lineage closed / else | `Refused(i, LineageClosed)` / `Refused(i, Aborted)` |
| table drop Prepare, CTAS Abandon/Conflict (unchanged) | as today | `TableDropped` / `CtasAbandoned` |
| SettleReserved | `admission = CtasChunk` | `OutOfScope`, no effect |
| SettleReserved | `i ≤ rsv` | `LogIndexOutOfOrder`, no effect |
| SettleReserved | a lineage closed | `Refused(i, LineageClosed)` |
| SettleReserved | all open, `max(clock, stamp) < reserved_ms + G` | `NotYetSettleable`, no effect |
| SettleReserved | all open, `max(clock, stamp) ≥ reserved_ms + G` | the clock advances; `Refused(i, GraceElapsed)` |
| any | body terminal | the existing result, no effect |

**Invariants:**
- **I1:** a body has at most one terminal status, and `dec > rsv`.
- **I2:** `clock_ms` never decreases. `reserved_ms` is fixed at Reserve, at most every later ring clock, and non-decreasing in `rsv`.
- **I3:** `Refused(i, GraceElapsed)` implies all of these: the ring clock at `i` was at least `reserved_ms + G`; every bound lineage was open; `admission = Ordinary`.
- **I4:** `GraceElapsed` is produced only by a `SettleReserved` verified under its own domain against the recorded coordinator's exact incarnation, and forwarded by that node.
- **I5:** every Abort entry keeps its outcome.
- **I6:** `admission` and `reserved_ms` never change after Reserve.
- **I7:** `settleable` equals the set of `{Reserved, Ordinary}` bodies, both after incremental apply and after rebuild. It is checked on decode.
- **I8:** a refused `SettleReserved` leaves `DecisionState` unchanged.
- **I9:** the certified cut's definition is unchanged.

## Boron razor (brainstorm 021 §6.1)
Approved by Codex 01a22908-c255 and 01a22918-ff99. Source is cited at eb6b85999.
- **Generator:** one guarded `update_strong` on the body's status cell.
  - Not `merge`: two terminal writes to one `rsv` do not commute, and Raft order decides (first-terminal-wins).
  - Not `await`: the reducer never suspends. With every bound lineage open, it refuses before the horizon with no effect. A closed lineage takes precedence, giving `LineageClosed` (D4 step 7).
  - The existing generator expresses it. The new part is a guard, replicated time `≥ reserved_ms + G`, that no existing command carries.
- **Identity:** the full `ParentKey (tenant, namespace, client_uuid, sequence_no)`, with the `rsv` and `claim_digest` it binds. A repeat answers the recorded result.
- **R \ W:**
  - `keys[key]`; for a missing key, `unrecorded` reads `retirement_cutoff()`, which reads `floor_ms` and `clock_ms` (`decisions.rs:3379–3386`, `:1762–1765`);
  - the body's claim, digest, `reserved_ms` and `admission`; every child's lineage, with its epoch and incarnation state; `signers[(node, incarnation)]`; the entry's leader stamp;
  - in `conclude`, `ctas.by_object[(tenant, object)]` (`ctas.rs:374–399`).
- **R ∩ W:** `bodies[rsv].status` (Reserved → terminal); `clock_ms`, read, and written to `max(clock_ms, stamp_ms)` with `GraceElapsed` only.
- **W, derived:** `live`, `live_by_table` (tables) and `settleable`. Generations, floors, `keys` and CTAS chain bits are not written.
- **No chunk bit is written,** because `note_terminal` returns early unless the body's object is chain-routed to `op == client_uuid`:
  - KV bodies return at the namespace check;
  - an `Ordinary` table body was admitted unrouted, with a descriptor present (`decisions.rs:3793–3801`). Begin refuses any object with a descriptor or a drop outcome (`ObjectNotExclusive`, `ctas.rs:567–577`), and only Begin inserts routing (`:625`).
- **Decision inputs:** the lineages (closure first), the recorded coordinator `Signer` (`bound_signer`, its exact incarnation key), `now = max(clock_ms, stamp_ms)`, and the recorded `admission`.
- **Prefix and cut:**
  - the reducer evaluates entry `L` on the applied prefix `≤ L − 1`; the coordinator's check reads an earlier prefix and only schedules;
  - the certified cut stays below `rsv` while the body is Reserved; a transition at `dec = L` allows, and does not perform, a later generation's cut past `rsv`.
- **Representation:** a separate signed command, not a mode on Abort.
  - On one open, eligible reservation before the horizon, an authorized Abort succeeds while settlement must refuse, and only settlement needs the leader's stamp and a coordinator-sender check.
  - Abort's bytes, domain, admission and apply are unchanged. The lookup prefix is duplicated (`settlement.rs:101–125` against `decisions.rs:4101–4129`), and no refactor is needed.

## Races, both orders
The same identity `k`, Reserved at `R`, with threshold `T`.
- **Finalize first:** `Accepted(D)` applies and answers COMMITTED. A settlement applied later answers the existing Accepted, with no effect. The row is visible once.
- **Settlement first:** `Refused(D, GraceElapsed)` applies.
  - **A drive that reaches its Finalize** answers KNOWN_NOT_COMMITTED.
  - **A later lookup** answers the same; nothing is resumed.
  - **The table query:** WRITE_REFUSED + KNOWN_NOT_COMMITTED.
  - **After erasure:** the `Settled::Refused` receipt answers the same.
  - **After retirement:** WRITE_OPERATION_EXPIRED, as today.
  - **Visibility:** no row of `k` is ever visible.
- **A late, duplicate or lost-reply settlement:** order alone decides (D9).
- **Closure en route:** the settlement concludes `LineageClosed`. A racing Resolve yields the same single terminal status.
- **Other terminal producers:** the first to apply wins, and the record keeps its cause.

## Composition with restart, lineage closure and takeover
- **A restart within the lease, at the same incarnation:** attempts die with their process. The recorded fields are replicated and the index is derived. The lap restarts at the lowest entry, and a pre-restart proposal that is still in flight is harmless.
- **A regrant after a gap, or a store replacement:** the old lineage closes, and Resolve concludes `LineageClosed`. Under a regrant the same Signer may stay active under a new generation: its old entries stay in its range until they conclude, are visited and skipped (D10), and are left to Resolve. A replaced store's old Signer range is never visited again.
- **Takeover (ADR 0729):** the new holder resolves the old holder's Reserved parents. An in-flight settlement concludes `LineageClosed`, or answers the existing result.
- **Generation and erasure:** settlement makes the body terminal, and the cut needs generation (D11). The `Settled` receipt keeps the cause.
- **A backup hold:** the command is admitted (D4).

## Test plan (design only; nothing is run)
**Fixture:** the ordinary public client, the coordinator, forwarding and the reducer, on ADR 0110's controlled clock, with the write-stall trace on, and without injecting decision state.
- **The stranding fault** is the store's own retirement fence (`raise_retirement_fence_for_test`, `W/storage/manager/pause_hooks.rs:203`, accepted in DC302-BEGUN-INTENT-RETRY): raised so that a write's attempts end exhausted and INDETERMINATE, then cleared.
- **Reducer controls** are pure and compare the encoded `DecisionState` before and after.

1. **The deterministic reproduction** (one voter):
   - A table write `k` is stranded at `R`, with no later submission.
   - **Before `T`:** `Reserved(R)` holds, the coordinator lineage is open and renewing, and the cut is held at `R − 1`.
   - **After `T`:** `Refused(D, GraceElapsed)` with `D > R`; the cut passes `R` exactly and the next generation commits.
   - **Afterwards:** an identical retry answers KNOWN_NOT_COMMITTED; the table query answers WRITE_REFUSED + KNOWN_NOT_COMMITTED; no row of `k` is visible; a new identity with the same rows commits.
2. **The concurrent same-identity winner and loser:**
   - After `T`, a retry of `k` is held at `PauseStage::BeforeFinalize` and the Settle step is held before its proposal.
   - **Retry released first:** it answers COMMITTED; the settlement then answers the existing Accepted; the row is visible once; the cut passes `R`.
   - **Settlement released first:** the retry answers KNOWN_NOT_COMMITTED, and no row is visible.
3. **Delayed apply and lost reply** (three voters):
   - **One order:** the settlement's forward is held and its reply dropped; the coordinator restarts at the same incarnation; a retry of `k` commits; the held proposal is released. It answers the existing Accepted, changes nothing, and is counted `unconfirmed` and never `not applied`.
   - **The mirror order:** the held proposal applies between the retry's children and its Finalize. The retry answers KNOWN_NOT_COMMITTED.
4. **An idle, non-leader coordinator without inbound peer samples** (three voters):
   - The coordinator of `k` is a follower, and there is no write traffic after the stranding.
   - **Assert** that the follower's gated `decision_clock_now` answers `ClockUnhealthy` throughout (no inbound samples), while its lineage renews and the leader's gate is healthy from the followers' probes.
   - **Then** `k` reaches `Refused(GraceElapsed)` through a forward authenticated as the coordinator, stamped by the leader.
5. **Local fast, leader early** (three voters; the coordinator is a real follower, not the leader):
   - The follower coordinator's controlled clock leads the leader's by `Δ`.
   - The first visit after the hint passes `T` commits `NotYetSettleable`: the record is still Reserved, the clock is unchanged, and the visit is counted committed and no-effect, not terminal.
   - The first visit after the leader's stamp reaches `T` concludes `GraceElapsed`.
6. **An old UUID** (`Client::write`, KV, and a table write with a caller-supplied identity):
   - The identity was issued ten minutes earlier, with a fresh sequence, and the client exhausts.
   - **Assert** that `reserved_ms` equals the Reserve's admission clock, that nothing settles before `T`, and that a retry at `T − 1 s` commits.
   - **A twin run** with no retry settles at `T` or later.
7. **The threshold, exactly** (reducer):
   - `T − 1` gives `NotYetSettleable`, and `T` gives `GraceElapsed`;
   - an overflowing `reserved_ms + G` gives `CounterOverflow`;
   - the refusals leave the state unchanged.
8. **The inverse CTAS order, and a genuine chunk** (Disabled-retention profile):
   - An ordinary write to A is stranded under `U`; then `CtasBegin(U)` begins a chain for a new table B, and one of B's declared chunks is held Reserved.
   - **Assert for A:** its body is `admission = Ordinary` in the record and in the index, identically after incremental apply and after snapshot rebuild. It settles `GraceElapsed` after `T`.
   - **Assert for B's chunk:** it is `CtasChunk`, never visited, and a forged `SettleReserved` for it is refused `OutOfScope` with no effect.
9. **An old key behind the cursor while new keys keep arriving** (one voter; cursor progression only, no skew):
   - In lap 1, `K`'s forward is dropped by the test hook of control 14, so `K` is unconfirmed and the cursor moves past it.
   - New own bodies become eligible on every step thereafter.
   - **Assert:**
     - every lap's end is fixed at capture;
     - `K` is visited again in the next lap and becomes terminal there, once the hook is released;
     - the visit count stays within the sum of the two laps' bounds.
10. **Lap edges** (one voter):
    - **a singleton:** the only own entry, which is the lowest, is visited and settles in its first lap;
    - **endpoint deletion:** `e` concludes by another path during its lap, and the lap closes on finding no entry after the cursor at or below `e`;
    - **an empty capture:** no lap and no lap log line.
11. **Failure-atomic refusals** (reducer): each refusal leaves the encoded `DecisionState` byte-identical:
    - `NotYetSettleable`;
    - `SignerMismatch`;
    - `OutOfScope`;
    - `EvidenceMismatch`;
    - `Conflict`;
    - `Unverifiable`;
    - `LogIndexOutOfOrder` (an entry at `i ≤ rsv`);
    - `CounterOverflow`.
12. **Abort preserved:** ADR 0715's item 4 control runs unchanged and passes. An early Abort concludes `Aborted`. Each domain's signature fails verification as the other.
13. **Closure en route, replay and conflict:**
    - a lineage regrant between the visit and apply gives `LineageClosed`;
    - a settlement against each of these answers the existing result or `Conflict`, with no change: Accepted, Refused by each other cause, an erased receipt (matching and non-matching digest), a Noop key.
14. **Starvation:** 40 own eligible bodies, with one key's forwards dropped by a test hook. The other 39 are terminal within one lap of `⌈40/16⌉ = 3` steps, and the hooked key is visited once per lap.
15. **Snapshot read and the derived index:**
    - install and reopen a snapshot holding Reserved bodies of both admissions;
    - the rebuilt `settleable` membership is compared with the set computed independently from the expected records, `{Reserved, Ordinary}` by `(Signer, reserved_ms, rsv)`;
    - `validate()` is run against an intentionally inconsistent **in-memory** index (an extra entry, a missing entry, a chunk entry), and refuses each one. The index is never serialized, so there are no corrupt index bytes to decode;
    - the immutable fields are checked on snapshot read: `reserved_ms ≤ clock_ms`, `reserved_ms` non-decreasing in `rsv`, and `CtasChunk` only in the table namespace. A snapshot that breaks one is refused.
16. **Format:** a previous-format PD store refuses to open without mutation, and a frame of the other PD version is refused before decode.
17. **Architecture:** D5's three pins.
18. **At implementation:** the real three-daemon test (`ci/README.md`), because a daemon's maintenance loop changes.

## The 768 MiB acceptance (one measured start after implementation)
**Inputs:**
- the generation observation;
- the write-stall trace, joined to the driver's identity per batch;
- the D12 counters and log lines;
- a post-run read of each exhausted identity's record by its full key (`Lookup::Recorded` or `Lookup::Settled`, with its cause), within `E` of issuance;
- the evaluator's sealed verdict.

**Two separate axes per exhausted identity,** so that no identity falls in two classes:
- **Exposure and cut recovery**, from the cut observation:
  - **UNEXPOSED:** its parent never held the cut;
  - **EXPOSED, CUT RECOVERED:** a binding at its `R` was witnessed, and a later certified cut passed `R`, with generation progress;
  - **EXPOSED, CUT NOT RECOVERED IN WINDOW;**
  - **UNKNOWN:** no binding was witnessed and no non-binding could be shown.
- **Terminal cause**, from the key's record:
  - **`GraceElapsed` at `D`:** this alone proves a settlement;
  - **another cause, or `Accepted`:** the record alone is the evidence, and no settlement log is required;
  - **Reserved;**
  - **unread** (the key retired first).

**A DC-302 recovery claim** joins the same exhausted key to a witnessed binding at `R`, to `GraceElapsed` at `D`, and to a later cut past `R` with generation progress. A missing join is INCONCLUSIVE.

**A failure of this ADR** needs one of two things:
- **per-key evidence of a failed obligation:** this key's proposal log shows a passing check whose proposal committed and applied at a leader stamp of at least `T`, yet the record is not terminal;
- **a demonstrated scheduler miss under satisfied prerequisites:** a non-empty lap captured the key (eligible, coordinator lineage open), yet the lap closed without visiting it.

**What is not a product failure by itself:** absence of evidence, forwarding loss, other leader commits, or aggregate lap counts. The dropped-forward control (control 14) shows that a key can miss delivery while laps complete. Such a case is INCONCLUSIVE. **A measured tick interval alone is not a liveness bound.**

**The evaluator's verdict** (RSS, rate, exposure, generation) is reported separately and unchanged.

## Rejected alternatives
1. **Anchoring at the key's issuance.** Reused and caller-supplied UUIDs can be past `T` at Reserve (D2).
2. **Re-deriving chunk membership with `ctas::is_chunk`.** The predicate changes under a live reservation (D2).
3. **An eligibility check on Abort.** It changes ADR 0715's control and the replay of Abort entries (D5).
4. **Selecting by the follower's gated clock.** It needs inbound peer samples that an idle follower lacks (D8).
5. **A local drive registry or exclusion.** It cannot revoke a submitted command, and it adds a serialization point.
6. **An explicit client abandon** (D13), and **a coordinator-local timeout**, which is neither replicated nor restart-durable.
7. **A window of `E`.** It holds generation, retention and tiering for an hour on a small node.
8. **Forcing a closure to reuse Resolve.** It refuses live parents too.
9. **Settlement by any node or by the leader.** It breaks the recorded-coordinator rule.
10. **Converting previous-format stores in place.** Pre-release policy refuses them (D6, D7).
11. **An open-ended lap.** Arrivals at the tail can delay the wrap indefinitely (D10).
12. **Finishing from durable evidence** (STOPPED, Codex 01a218bf), and **a harness retry.**

## Open questions
None block the plan. DC-215 (the cross-call client knowledge limit) is unchanged.
