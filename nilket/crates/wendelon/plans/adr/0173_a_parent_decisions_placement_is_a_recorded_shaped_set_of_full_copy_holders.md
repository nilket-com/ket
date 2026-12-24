# ADR 0173 - A ParentDecisions placement is a recorded, shaped set of full-copy holders

## Status
Proposed.

## Context
Under ParentDecisions, the first admitted write fixes `SealedMembership { placement }` (decisions.rs:975-987, 3455-3468). After that, every Reserve, epoch advance and takeover requires the placement to be unchanged (1057-1078, 2403-2407). Five places derive a segment's replicas from the ring at **the tenant's replication factor**:
- `validate_claim` (decisions.rs:3895-3899);
- `build_claim` (coordinator.rs:234-242);
- the delete plan (deletes.rs:917-921);
- the drop-reclaim stamp (drop_reclaim.rs:35);
- takeover's shape check, which refuses `UnsupportedShape` when any tenant's RF is below the data-member count (decisions.rs:2418-2430).

Three other paths require every Accepted child's plan to name the store, so a store with no copy can never serve or certify:
- reads (reader.rs:601-630, `Final`: "reads only complete local copies");
- certification (certification.rs:650-668, `None`);
- repair (repair.rs:84-115).

These are written as open-coded ancestry checks in each place.

Two consequences follow:
- **(a) A tenant with RF below the data-member count produces subset plans.** A member that a plan names passes the local check for that child. Every other member refuses to read it and cannot certify a closed set that contains it. A scan across children with different plans can therefore have no complete reader at all. Under PD it is admitted whenever no lineage is off its primary (raft_storage.rs:8057-8076). The default tenant takes `tuning.replication_factor`, whose default is **1** (config.rs:1682). The RT-9 hypothesis is that this stalls certification; it is unprobed.
- **(b) A placement can only be fixed, never extended.** The accepted resizing desk plan needs a placement that is a log-ordered, shaped record, with "holds" kept as one predicate distinct from plan naming.

## Decision
1. **A placement record replaces the seal.**
   - `DecisionState.sealed: Option<SealedMembership>` becomes `placement: Option<PlacementRecord>`:
     - `version: u64`, which starts at 1 and only increases;
     - `placement: BTreeSet<(slot, holds_data)>`;
     - `shape: PlacementShape`.
   - It is set by the same first admitted Reserve, under the same formed check as today. Only this ADR's first record exists; the resize commands that write later versions belong to the later units.
   - **Explicit tag (R2, Gemini).** The record stores the shape as a raw `shape_tag: u8`, so decoding never fails on an unknown tag. `PlacementRecord::shape() -> Result<PlacementShape, UnknownPlacementShape>` maps tag 0 to `FullCopy`, and every other tag is the typed `UnknownPlacementShape { tag }`. `validate()`, reached through the snapshot envelope path (raft_storage.rs:12108-12118), calls `shape()` and refuses the record with that exact typed error. A shape is never defaulted.
   - `validate()` (decisions.rs:1854-1874) keeps its current checks: records without a placement, an empty one, a duplicate node, retention bound. It also checks the version.
   **1b. Recovery checks the record against the state it came with (R5, Codex 2).** `DecisionState::validate` does not see `SmState`, so this check sits at the snapshot envelope boundary, after `validate()` and before the state is assembled (raft_storage.rs:12339-12343). With a recorded placement:
   - the placement equals the **latest** recorded epoch's placement, as exact `(slot, holds_data)` pairs and not as a count;
   - it has 1 to 16 data members;
   - no tenant that is not `Deleted` requests more copies than it has data members.

   It compares nothing else. Earlier epochs may differ, because formation grew through them. The Raft membership is not compared, because a replacement's joint membership is a valid recorded state. The errors are typed, `UnknownPlacementShape` included, and become text only at the envelope's own `String` boundary.
2. **Under `FullCopy`, a segment's replicas are every data member of the recorded placement.**
   - One function, `placement_replicas(state) -> (segments, ordered replicas)`, builds the ring at `rf = |data members|` for **order and segment boundaries only**. It is the single source for:
     - `validate_claim`;
     - `build_claim`;
     - the delete plan, whose `same_child` compares ordered plans, so both sides use this one builder;
     - the drop-reclaim stamp;
     - takeover's eligibility and stagger order (decisions.rs:2344-2371).
   - Plans are **built** in that ring-walk order. Claim validation keeps comparing both sides as sorted lists (decisions.rs:4000-4016), so the order of a submitted plan is not checked there. `same_child` does compare ordered plans, which is why both its sides use this one builder.
   - Takeover's per-tenant RF test (2423-2429) is **deleted**: the shape is the placement's, not the tenant's.
   - **Under PD, `placement_replicas` never reads a tenant's RF (R2, Gemini's blocking catch).** It takes the PD `DecisionState` **explicitly**: `placement_replicas(state, decisions: &DecisionState)`.
     - **R3 (Codex 1):** the authority is never inferred from `state.decisions.is_some()`. `decisions::apply` takes that field out (`state.decisions.take()`, decisions.rs:3134) and passes the PD state separately, so inside a PD reducer the field reads `None`.
     - Its source is: the recorded `decisions.placement` when it is `Some`; otherwise the **formed candidate** `placement_under(state, Some(decisions))`, which is the placement the first admitted Reserve would record; if there is neither, it returns `FormationIncomplete`, as today.

     The very first write therefore builds (`build_claim`) and validates (`validate_claim`) a full-copy plan against the same placement it then records. Neither a 1-member subset plan nor a builder/validator mismatch can occur.
   - The ring is built from the placement's own data slots, which hash by slot id (ring.rs:102-130), not from tenant settings.
   - **Ring-at-tenant-RF is a separate Today-only function.** It is selected only at a boundary that knows the authority from the store's mode, never from a field a reducer may have taken:
     - the raft_storage apply dispatch, for the drop-reclaim stamp (raft_storage.rs:9064);
     - the data server's mode, for build/delete planning.

     A PD caller has no path to it.
   **2b. Routing width is its own value (R4; rewritten in R5).** Two meanings share one number today, and they part here:
   - **Routing width:** how many replicas a range routes to. Under PD it is the number of peers with the Data role in the **same** membership epoch that supplies the routing addresses. Under Today it stays the configured copy count.
   - **Default requested copies:** what `wendelon tenant create` uses when the option is omitted. It stays the configured `tuning.replication_factor`, published as before in `ClusterStatusWire.replication_factor`. Growing a cluster never raises it.
   - **Server:** `RingRouter::spawn_updater` (ring.rs:474-492) captures one constant now. Under PD it recomputes the width from the epoch, for the synchronous seed **and** for each watch update.
   - **Client:** `WendelonClient` computes the width from the snapshot's own peers, at bootstrap and at every `apply_snapshot`. The width is the data-peer count only if there is at least one data peer and **every** data peer advertises both `ParentDecisions` and `PlacementShapes` (Decision 6). In every other case it is the advertised `replication_factor`: an older PD cluster, Today, a missing bit, mixed peers, or a synthetic bootstrap seed, which carries no bits. The rule does not rely on `check_joiner` having seen every peer: other epoch constructors can leave a peer's capabilities empty (control_server.rs:6889-6914). This adds no wire field. `client.replication_factor()` keeps its meaning.
   - **The recorded placement, or the formed candidate, stays the only source for claims.** Routing never feeds a plan.
   - For RZ-2: between Switch and Activate the joining member is in the placement and does not serve. Routing must leave it out then. RZ-2 owns that filter.

   **2c. The other ring sites (R5, both reviewers' census), not changed here:**

   | Site at 26673dad | Why it stays |
   |---|---|
   | control_server.rs:5962; decisions.rs:2336; child_writes.rs:2835 | Primary ranges only. The primary does not depend on the copy count |
   | data_server.rs:14050 (`aggregate_owner_subranges`) | AGG_REQ, which PD refuses |
   | repair.rs:471-484 | Lists repair sources from the recorded plan, not from a ring |
   | monitor.rs:517-591 | Eviction's quorum floor: a separate policy over voters |
3. **Requested RF is a minimum and is never rewritten.**
   - `tenant.replication_factor` keeps its value.
   - When the first placement is recorded, and on every later CreateTenant, every requested RF must be **≤ |data members of the placement|**.
     - **At the first record,** the first Reserve is refused (typed, `BelowRequestedReplication`, retryable after the cluster forms larger) if any existing tenant asks for more than the formed cluster holds. A cluster formed with `cfg.rf = 3` therefore cannot record a 1-member placement. Today it silently writes 1 copy (ring.rs:162).
     - **On a later CreateTenant** with RF > |data|, the CreateTenant is refused with the same typed refusal.
     - **First-record bounds come before any mutation, and before claim validation (R3, Codex 2).** `validate_claim` refuses a child plan longer than 16 as `MalformedClaim` (decisions.rs:3762-3769), and a shorter plan cannot match a 17-member full copy. A last-step check could therefore never produce `PlacementBound`. Order in `reserve`:
       1. The existing-result lookup, first and unchanged.
       2. **A read-only bounds step, before `validate_claim`:** it derives the placement (recorded or formed candidate) and checks:
          - `|data members| ≤ MAX_PLAN_MEMBERS` (16), else `PlacementBound`;
          - **only when no placement is recorded yet**, `max(requested RF over every non-deleted tenant) ≤ |data members|`, else `BelowRequestedReplication`.
       3. Claim validation and every other existing check.
       4. **The placement write, last**, as today.

       The same bounds step runs in `build_claim`, so a coordinator never builds a claim the reducer must refuse. A refused first Reserve leaves `placement` **unrecorded**, and `clock_ms`, `commit_high`, `retained_claim_bytes`, the conflict filters (ADR 0170), bodies and keys unchanged.
     - **What the caller sees (R7).** Both refusals happen before any record exists. `coordinate` turns every Reserve refusal it does not name into a stall (coordinator.rs, the last arm after Reserve), so without a rule the caller would retry until its deadline and get an unknown outcome. Both get their own unrecorded refusal beside ADR 0170's `ReserveCutExpired` and `ReserveTableChanged`, for plain and conditional writes, deletes and CTAS chunks: known not committed, with the requested and the available copy count in the server log. An earlier attempt whose answer was lost follows ADR 0170 D9: the refusal does not settle it.
   - The off-primary RF guard (raft_storage.rs:8057-8076, decisions.rs:2187-2200) is superseded and removed.
   - Logical restore into a smaller cluster is refused by the same rule. It is no longer silently capped.
4. **One `holds` predicate replaces the open-coded plan-naming checks.**
   - `holds(state, child, local) -> Holding` returns exactly one of:
     - `NamedInPlan`: the plan names the slot at an incarnation in the store's recorded ancestry (today's rule);
     - `NotHeld`.
   - The return type is designed to admit the later `CoveredThrough { gid, through }` variant (RZ-3) without changing callers.
   - Callers keep their own distinct meanings:
     - **read and certify eligibility** (reader.rs:612-630, certification.rs:650-668);
     - **repair requester eligibility** (repair.rs:84-99);
     - **repair-source authority** (repair.rs:104-115), which is granted only when the source then reads the child's payload locally before answering. That is today's behaviour, now named as a separate check;
     - **replacement recovery's owed children** (replacement_recovery.rs:1464-1475, R4).
   - Intake (child_writes.rs:595-608) and acks (decisions.rs:4033-4069) are **not** changed: acks keep the exact-incarnation plan majority.
   - `in_recorded_ancestry` stays the one ancestry helper. The `node.rs:5195` closure named `holds` is renamed.
5. **Format.** Pre-release, so it is bumped in place, once:
   - marker `parent-decisions-v29` → v30 (v29 is retired into the retired list);
   - PD WAL and snapshot format 39 → 40;
   - **the PD Raft envelope/frame version 32 → 33, required (R3, Codex 3).** This ADR changes apply semantics: the same serialized 3-member claim on an RF=1 tenant is admitted by a new reducer and refused by an old one. Join capability negotiation and the disk format do not cover Raft or forward traffic on connections that already exist. The envelope bump makes old and new PD peers refuse each other **before apply** (`check_raft_frame`, decision_mode.rs:348-358), as the v23 and v24 envelopes did (decision_mode.rs:916-917). Today's frame (15) is unchanged;
   - goldens regenerated and cross-checked against an independently written manifest.

   A v29 store is refused at open, **byte-preserving**, by the existing paths (decision_mode.rs:522-551; raft_storage.rs:11114-11125, 12002-12019). The message names the store's format and the supported one, says that the binary that wrote the store still reads it, and never suggests a reset.
6. **Capability bit.** `NodeCapability` bit 4 (`PlacementShapes`) is advertised by PD nodes and required by `check_joiner` under PD. It marks a joiner that can decode a tagged shape. A later shape gets its own bit and is proposed only when every voter advertises it. **R6:** for this version the bit also tells a client that the peer's cluster writes full-copy plans (Decision 2b). A later partial shape has to revisit that rule.
   - **Caution (census):** completed-join replay compares `capability_bits` exactly (control_server.rs:7168 and 7218 at 26673dad). After an upgrade, an identical re-join of an existing member is refused, and that is accepted under the format bump: a v29 store does not open anyway.

## Rationale
- **The recorded shape is the extension point** for partial replication. Nothing infers n = RF (desk plan guardrail 1).
- **Full copies make plan naming and holding coincide** for every member at a fixed size. This ADR changes behaviour only where today's shape was unsupported (RF < n) or silently capped (RF > n).
- **One builder and one predicate** remove the five independent ring derivations and the three open-coded naming checks that a resize would otherwise have to change in step.

## Consequences (the negatives)
- **An existing v29 PD store does not open under v30.** It is refused without change, the supported non-destructive refusal, and the binary that wrote it still reads it. The operator declared only Today stores disposable (2026-12-04); nothing here disposes of a PD store.
- **A PD cluster whose config asks for more copies than it has members cannot take its first write** until it grows. Today it silently writes fewer copies.
- **An RF < n tenant now gets full copies,** more storage than requested. That is at least the requested durability.
- **Fixtures whose premise is partial replication under PD are retired, not adapted:** multi_row_delete.rs:784 and :933 (rf 2 on 3), and decisions_tests.rs:3953 (`UnsupportedShape`).
- **Fixtures that assert RF > n succeeds** (decisions_tests.rs:4440-4445) **invert.**
- **Ack quorum at n data members is a majority of n,** unchanged in kind, but now for every tenant regardless of RF.

## Algebra
- **Placement.** Identified by `version`. It is immutable once recorded. A later version is a new record; none is written in this ADR.
- **Shape.** A property of the placement record, never of a tenant.
- **Requested RF.** A property of the tenant. It is never rewritten and is checked against the placement, never used to derive it.
- **Holding.** A property of (child, store), derived only by `holds`. Plan naming is one witness of holding, not its definition.

## Validation (RED first on the main it is based on)
- **R1.** Reducer: an RF=3 tenant under a recorded 5-data-member FullCopy placement admits a 5-member plan, and refuses a 3-subset plan. Today: the reverse. The placement is built in the reducer: no 5-node cluster formation is needed.
- **R2.** Reducer: takeover at 5 data members with an RF=3 tenant is admitted. Today: `UnsupportedShape`.
- **R3. First-write bounds, through both the normal write path and a direct reducer submission (Codex 2).**
  - The first Reserve with a tenant asking RF 3 on a 1-member formed cluster is refused `BelowRequestedReplication`. The first Reserve on a formed 17-data-member cluster is refused `PlacementBound`, **not** `MalformedClaim`.
  - In both cases the placement stays unrecorded and every field listed in Decision 3 is byte-equal before and after. `build_claim` refuses to build either claim.
  - CreateTenant RF 4 after a 3-member placement is refused. The same RF 3 on 3 members is admitted.
  - **R7:** through the client, both refusals arrive as known not committed with their own cause, well inside the deadline, for an INSERT, a conditional write, a DELETE and a CTAS chunk. The old mapping (a stall) is the control that must fail. After the cluster has formed large enough, a new write is accepted.
- **R3b (Gemini's catch; entered via `DecisionCommand` apply, Codex 1).**
  - The state is a genuinely unsealed, formed, 3-member PD `DecisionState` with an RF=1 tenant, passed the way `decisions::apply` passes it (`state.decisions` taken).
  - **(a)** A signed full 3-member plan is admitted and records placement v1 = those 3.
  - **(b)** A signed 1-member subset plan is refused **without** recording a placement.
  - **(c)** After a reopen, the identical full placement is present.
  - Cluster: the very first write's `build_claim` plan names all 3. Today it names 1.
- **R3c (Codex 3).** A v32-envelope peer and a v33 peer refuse each other's Raft frames before apply, in both directions, with no state change. Today's envelope is unchanged.
- **R4.** Cluster: a 3-node PD cluster with **default tuning** (default tenant RF 1) writes, certifies a generation, and reads on all three. The rows span several primaries, and a scan over all of them answers on every member (R5). This doubles as the RT-9 baseline; run the RT-9 probe first under its own vote if it is still pending.
- **R5.** The delete plan and the drop-reclaim stamp of an RF 1 tenant on 3 nodes name all 3.
- **R6.** Unknown shape tag (raw `shape_tag = 1`): the snapshot decodes, `validate()` refuses it with exactly `UnknownPlacementShape { tag: 1 }`, and the bytes are preserved.
  - **A v29 store (marker, WAL and snapshot) is refused byte-preserving through normal store startup with a CLEAN_SHUTDOWN record present:** the whole directory is compared before and after, and the message contains no reset suggestion. **This depends on RT-1's delivery:** RT-1 is the change that keeps CLEAN_SHUTDOWN through a refused start (storage/ownership.rs:1135-1139). RZ-1's implementation is based on a main that contains RT-1, or R6 is reported as blocked. **R4: met for the marker.** At 26673dad the marker check (`refuse_foreign_marker`, node.rs:2137 and the other five admission sites) runs under the lock before the CLEAN_SHUTDOWN record is consumed (ownership.rs:1134-1139), and a v29 store carries a v29 marker. A store whose marker does not match its WAL or snapshot is the cutover contract's D4, not this ADR.
- **R7.** `holds` has a unit table over (named / not named / ancestry) × (read, certify, repair requester, repair source). The repair-source arm reads the payload before answering.
- **R8 (R4; R5).** Routing and the default, kept apart:
  - client unit, at `new()` and at `apply_snapshot`, the same five data peers with an advertised copy count of 1: `ParentDecisions` alone gives width 1; both bits on all give 5; one peer without the new bit gives 1. The default for a new tenant is 1 in every case (R6);
  - server unit, five data members with a configured copy count of 1: width 5 at the synchronous seed and after a watch update;
  - same cluster: `tenant create` without the option requests 1, with an explicit 3 requests 3;
  - a Today snapshot routes by `replication_factor`, unchanged;
  - cluster, 3 nodes at default tuning: with one member silent, a data read that started there is answered by another. Now there is one replica to ask.
- **R9 (R4).** `validate` refuses a placement without a commit high-water and the reverse. A refused first Reserve changes neither.
- **R10 (RT-3; rewritten in R5).** Red first, then fixed in this ADR:
  - **Selector:** a recovered PD state with two real epochs whose primaries differ, so that the missing seed batch is not empty. `select_bootstrap_epoch` returns the previous epoch on the old code and the latest on the fixed PD path. Under Today it still returns the previous one, and the latest once the seeds are satisfied.
  - **Start:** the same state through a real reopen, observing the epoch the ring router is seeded with (node.rs:3234) **before** the local reconciliation (node.rs:3623 and 3699) can replace it.
- **R11 (R5).** Recovery refuses, each with its own typed cause and unchanged bytes: a placement with the same count but a swapped slot; the same slots with a swapped data flag; 17 data members; a live tenant above the count. It accepts: an earlier epoch with another placement, a joint replacement membership, and a deleted tenant above the count.
- **Gate.** The existing PD suite stays green; fixture retirements and inversions are listed one by one in the review packet. Full gate on the exact tree, first outcome kept.

## Open questions
- **The wire question is resolved (R3).** The PD envelope bumps for apply semantics regardless of whether a wire type carries the placement.
- **RT-10 is withdrawn (R3, Codex).** `generations::covered` (generations.rs:243-256) requires every reservation at or below t to be terminal with `dec ≤ t`, and both target admission and commit check it. A parent accepted after t therefore keeps t open; it cannot enter a closed set. A distinct repair-cut route, if one exists, is to be established separately before any probe.
