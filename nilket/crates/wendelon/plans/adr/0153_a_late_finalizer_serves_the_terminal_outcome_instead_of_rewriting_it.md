# ADR 0153. A late finalizer serves the terminal outcome instead of rewriting it

## Status

Proposed. Fixes PD-36.

## Context

A table write that reaches durable quorum persists a pending-finalization witness, together with its delete counts, under
a claim (`write_table_bifurcated`). Under the same claim it resolves the finalization and calls
`complete_pending_finalization` with the counts as its hint. Completion upserts the terminal `DurableMutationOutcome`
first, then removes the witness; `remove` also deletes the witness's row in `PENDING_FINALIZATION_DELETE_COUNTS_TABLE`.
The claim is released when the write returns.

Two consumers finalize a witness they observed earlier:

- the background sweep, `reconcile_pending_finalizations_once`, which loads every witness with `load_all` and then takes
  each record's claim in turn;
- duplicate replay, `replay_write_outcome`, which reads the witness with `get` and then takes its claim.

Both go through `try_reconcile_pending_record_once`. It takes the claim, but never checks that the record is still
pending. `resolve_pending_finalization` has no such check either: once the marker is applied it returns
`ObservedApplied`. Completion then runs with no counts hint. The counts lookup finds nothing, because the foreground
write's `remove` has deleted them, and `MutationOutcomeStore::upsert` replaces the terminal outcome outright. The
durable outcome is rewritten with `delete_counts: None`.

That is a mechanism that produces PD-36's symptom exactly: a committed DELETE that reports one row, whose outcome later
resolves `Present`, `OK`, `Committed` with no counts. The failing run's retained stores are final snapshots, so they
cannot establish its event order.

A third path can bring a finished witness back. `import_pending_witnesses_from_peer` does a `get`, then an `upsert`,
without the claim and without counts. A peer's copy of a witness that the local node has already finalized recreates the
witness locally, and a later sweep then completes it again with no counts. Checking presence under the claim does not
cover this case, because the recreated record is present.

The producers are different. `write_bifurcated` and `write_table_bifurcated` claim before they publish the witness. When
persisting the witness fails, each one deliberately finalizes at once from its in-memory record. That fallback must stay.

## Decision

D1. **The producers stay as they are.** Both foreground producers keep their claim, their counts hint, and their
immediate-finalization fallback when persistence fails.

D2. **A consumer re-reads under the claim.** After `try_reconcile_pending_record_once` takes the claim, it re-reads the
witness by id and works only from that re-read record. It also reads the counts under the same claim. It returns a
typed result, not an `Option`:
- `Completed(response, marker)`;
- `AlreadyFinal(outcome)`;
- `Gone`;
- `NotReady`, for a claim that is held elsewhere or a `WouldBlock`.

D3. **Completion records which finalization it completed.** A witness never holds the marker that its completion
stores. The producer builds the witness with `log_index`, `term` and `e_safe_index` set to zero, and completion stores
the canonical marker, with the applied entry's coordinates, only when the write awaits finalization
(`committed_response_for`). Timestamps alone cannot stand in for the marker. `node.rs` builds a fresh
`HybridLogicalClockDriver` at startup, starting from zero, and `merge_commit_hlc` merges the client's stamp. So after a
restart, two attempts on one node, in the same millisecond and with the same client stamp, can carry the same
`commit_hlc`.

Completion therefore records a finalization identity: a 256-bit BLAKE3 digest over every field that
`finalization_matches` compares in the witness's `TenantFinalization`, with a domain tag and fixed-width encoding. That is
how the crate builds its other domain-tagged identities (`table_write_parent_identity`), with the `blake3` dependency it
already has:
- tenant, key identity, charged bytes and record count;
- the marker's epoch, `commit_hlc`, `payload_hash` and durability.

The identity lives in a new table in `mutation_outcomes.redb`, `mutation_outcome_finalization_identity_v1`, keyed
exactly like `mutation_outcomes_v1`. `DurableMutationOutcome` and its postcard encoding are unchanged, so every existing
row, including a pinned one kept past its TTL for the Control Ring saga, decodes exactly as before. A row with no
identity row reads as identity `None`.
- `record_mutation_outcome` takes the identity as a required parameter, so each writer has to state it. On
  `f12d2f33` the production writers are `data_server.rs` :8704, :8913, :9181, :9402, :9707, :9937 and :10042,
  `mutation_protocol.rs` :96, :128, :179, :214 and :252, and `write_replication.rs` :1344. The impl commit records each
  site's value and why.
- `complete_pending_finalization` (`mutation_protocol.rs` :252) records through `record_completed_outcome`, whose
  identity is not optional: the identity of the record it completes, with or without await (D6, D8).
- `table_delete_rows` records the outcome again after `write_table_bifurcated` returns (:10042). It must pass the
  identity of the finalization that attempt completed, or the second write would clear the identity the first one
  stored. `TableAttemptAnswer` therefore carries the identity out of `write_table_bifurcated`: the completed record's
  identity when that attempt's `complete_pending_finalization` ran, and `None` when it returned a recoverable pending
  answer. An attempt that answered from a replay records nothing (D7). When a committed outcome is already stored,
  the second write keeps it (D8). Any other writer that records an attempt after a completion in the same attempt is
  handled the same way.
- Writers whose outcome has no finalization behind it (the expiry responses, the no-op commit, a delete with nothing to
  tombstone) pass `None`.
- `MutationOutcomeStore::upsert` takes the identity beside the outcome, and in the same transaction inserts the identity
  row (`Some`) or removes any previous one (`None`). Its replace semantics are otherwise unchanged.
- Every removal of an outcome row also removes its identity row, in the same transaction. That covers `resolve`'s expiry
  removal and `prune_outcomes`. `resolve` returns the identity with a `Present` outcome.

D3a. **The first terminal outcome wins when the finalization is proved.** Before it resolves or writes anything, a
consumer reads `mutation_outcomes.resolve` for the witness's tenant and write id, and classifies the result:

The checks run in this order, and the first that applies decides:

1. **Unproved**, if the stored record fails to decode.
2. **Unproved**, if the outcome's `tenant_id` differs from the witness's tenant, or its `echoed_write_id` has a different
   canonical write identity (`ClientWriteId::canonical_idempotency_bytes`: `client_uuid` and `sequence_no`, the bytes
   `MutationOutcomeStore::key` and `PendingFinalizationId::for_record` use; `idempotency_ttl_ms` and the padding are not
   compared). The store keys on those values, so a mismatch is a conflict, whatever the identities say.
3. **Disproved**, if the response is not `OK` and `COMMITTED`.
4. **Unproved**, if the identity is `None`: another writer wrote the row, or it predates this change.
5. **Disproved**, if the identity differs.
6. **Proved**, if the identity is equal.

What each result does:
- **Proved:** the consumer writes no outcome. It removes the witness through the same cleanup that completion uses (the
  CDC release, `remove`, the backlog metric), and returns `AlreadyFinal` with the stored response, marker and counts.
- **Disproved:** the consumer resolves and completes as it does today, with the counts it read under the claim.
- **Unproved:** identity cannot be established. The consumer writes nothing, keeps both the stored row and the witness,
  and returns an error, which is logged. A stored count is never overwritten on an unproved identity.
- **`Expired` or `Unknown`:** nothing is stored to compare against. The consumer completes as it does today, with the
  counts it read under the claim. When those are `None`, the outcome it writes carries no counts. That is today's limit
  (see Consequences).

The recovery invariant: two finalizations with equal identity are already indistinguishable to recovery.
`find_applied_finalization` decides that a witness's finalization is applied by `finalization_matches` over exactly these
fields. The proof is therefore as strong as the identity that recovery itself relies on, and it never reads the log,
which compaction may have removed.

D4. **Each consumer maps each result explicitly.**
- The sweep counts only `Completed` as a new reconciliation. `AlreadyFinal`, `Gone` and `NotReady` add nothing.
- Duplicate replay, for each result:
  - `Completed` or `AlreadyFinal`: `DUPLICATE`, with the stored response and marker.
  - `NotReady`: today's retryable pending answer.
  - `Gone`: replay applies D3a's classification to the witness it read before claiming.
    - Proved: `DUPLICATE`, with the stored response and marker (no marker when the write did not await finalization).
    - Disproved, `Expired` or `Unknown`: today's retryable pending answer. The witness's absence alone does not prove a
      commit, and these never take the `DUPLICATE` arm.
    - Unproved: the error is logged, and replay gives the retryable pending answer.
- The idempotency-cache branch is unchanged.

D5. **Peer import stays unchanged.** A witness it recreates for a commit that is already final is retired by D3a at the
next sweep, with the outcome left untouched. A witness that is genuinely outstanding is still imported and completed
as before.

D6. **`MutationOutcomeStore::upsert` keeps its replace semantics, and completion keeps using it.** The fix stops a
stale completion at its source (D2, D3a); the store does not mask one. D8 gives every other writer a conditional write.

D7. **A table delete records nothing over a replay.** `table_delete_rows` checks the durable outcome, then runs its
attempt through `write_table_bifurcated`, then records the attempt's answer again with its own counts (:10042). Another
attempt can finish between the first check and the attempt. Then the attempt answers from a replay, through any of five
exits:
- the durable replay at the head of `write_table_bifurcated`;
- its pending-witness replay;
- the lease gate's durable replay, on both of its exits;
- the lease gate's pending replay.

Recording that answer again would store the replay's `DUPLICATE` (or pending) status with this attempt's counts and no
identity, over the outcome it replayed. D3a would then disprove that outcome, and a late witness would rewrite it.
`TableAttemptAnswer` therefore marks a replay; it is built only by `TableAttemptAnswer::replaying`. For a replay,
`table_delete_rows` records nothing. It answers with the durable outcome as `durable_delete_replay` gives it, including
its recorded counts. If there is no durable outcome (the replay was of a pending witness), it answers with the replay
and the counts the witness holds, or zeros if there are none.

D8. **An attempt's own outcome never replaces a committed one.** Twelve production writers record an attempt's own
answer rather than a completion:
- the permit expiries of a table write and of a delete;
- the expiry checks in the table write, in the delete and in `write_table_bifurcated` (before durable work, and while
  waiting for quorum);
- the lease gate's clock expiry;
- the table write's no-op and the delete's nothing-to-tombstone exit;
- both last-attempt exhaustion records;
- the delete's second record (:10042).

Each runs after its attempt's replay check. Another attempt can commit the operation in between. For the second
record, this ordering is inherent to the pending answer: `write_table_bifurcated` wakes the reconciler, then returns,
and the reconciler can complete the write first. A real competing delete reaches the nothing-to-tombstone exit: it
finds the rows already tombstoned and would record `[0, 1, 0]` with no identity over the winner. So
`record_mutation_outcome` now writes through `MutationOutcomeStore::upsert_attempt_outcome`. That write classifies the
key exactly as `resolve` does, in the same transaction, and stores the attempt's outcome only where `resolve` would let
the attempt proceed:

| The key, as `resolve` classifies it | The write | Returns |
|---|---|---|
| A row, pinned or within its TTL, `OK` + `COMMITTED` | stores nothing; the row, counts and identity are kept | `PriorOutcome::Committed(row)` |
| A row, pinned or within its TTL, not committed | stores the outcome, as `upsert` does | `None` |
| A row past its TTL and unpinned (awaiting pruning), committed or not | `resolve`'s expiry of that row: it removes the row, its identity and its expiry entry, and inserts the expiry tombstone; it stores nothing | `PriorOutcome::Expired` |
| No row, with a retained expiry tombstone (after `prune_expired`) | stores nothing | `PriorOutcome::Expired` |
| No row, with a UUIDv7 identity provably past its TTL | stores nothing | `PriorOutcome::Expired` |
| No row, otherwise (`Unknown`) | stores the outcome, as `upsert` does | `None` |

An expired operation is never revived: neither an expired success nor the attempt's own outcome is served or stored
over it. The answer therefore does not depend on whether a resolver or a capacity prune has run.

What the writers do with the result:
- Eleven of the writers answer as the durable replay would now, through one helper per request shape
  (`prior_write_answer`, `prior_delete_answer`).
  - For `Committed`, the answer is `DUPLICATE` with the outcome's marker and, for a delete, its counts.
  - For `Expired`, it is `WRITE_OPERATION_EXPIRED` (indeterminate, zero counts).
  - `durable_mutation_replay` and `durable_delete_replay` build their expired answer with the same helpers.
- The nothing-to-tombstone exit caches a `Committed` answer, and nothing for `Expired`. The table write's no-op caches
  nothing in either case, so a duplicate finds the outcome through the durable replay.
- The second record keeps its attempt's own answer:
  - When the kept outcome is the attempt's own completion, that answer is the same outcome.
  - In the pending ordering, the answer stays the retryable pending one.
  - A committed answer reaches the second record only after `complete_pending_finalization` has recorded it (or from a
    replay, which records nothing, D7). Not storing over an expired operation therefore never drops the only record of
    a commit.
- An attempt whose UUIDv7 identity expires during the attempt now answers `WRITE_OPERATION_EXPIRED`, and records
  nothing. Its own retry would get that answer from its replay check.

Only completion (`record_completed_outcome`) replaces, with its identity (D6). An attempt's answer is never newer
knowledge than a committed outcome of its operation, so keeping the committed one never loses a commit.

## Rationale

The defect is a consumer finalizing from a record that has stopped describing the world. Rechecking presence under the
claim fixes the stale-snapshot case, but not a witness that a late import has recreated. Proving that the stored outcome
completed the witness's own finalization fixes both. It also gives the crash-left-both case an answer that matches what
was persisted first. Recording the identity at completion makes the proof independent of the await setting and of clock
uniqueness across restarts. The identity uses the same fields recovery already matches on. A tenant and write id alone
do not prove it, because a second attempt can share a write id. Where identity cannot be established, writing nothing
keeps a count that may be right, and the witness stays for inspection.

The producers are left alone because they own a record that they themselves just created, and their fallback has to
finalize even when the witness was never persisted. A blanket "absent means done" rule for every claimer would break
that.

A store that refused every downgrade would hide the next stale completion instead of preventing it, so completion
keeps replacing and D2/D3a stop the stale one. D8's rule is narrower: an attempt's own non-completion answer yields to
a committed outcome of its operation, which by construction is never older, and to its expiry, which `resolve` already
answers.

## Consequences (The "Negatives")

- A consumer now does one or two extra point reads (the witness and the outcome) before it finalizes. Both are keyed
  reads, and they sit on the recovery and replay paths, not on the foreground write path.
- A peer witness carries no delete counts. If the local outcome has already expired or been pruned when such a witness
  is imported, completion still writes an outcome with no counts, as it does today. This ADR records that limit and does
  not fix it.
- `try_reconcile_pending_record_once` changes its return type. Its two callers (the sweep and duplicate replay) change with it.
- An unproved identity leaves the witness in place and logs an error on every sweep, until someone inspects it. This is
  deliberate: guessing would risk overwriting a correct count.
- The outcome store gains a second table that has to follow the first. Every insert, replacement and removal of an
  outcome row must update the identity row in the same transaction. C12 checks each path.
- A row written before this change has no identity. While such a row is retained, a witness for the same write stays
  unproved, so it is kept and logged rather than retired.
- The impl commit carries test-only gates in production functions: one in the consumer, two in `table_delete_rows`. They
  compile only under `#[cfg(test)]`.
- When the delete's second record keeps a committed outcome, the delete's in-memory cache holds this attempt's own
  answer, as it does today. In the pending ordering (C15), a retry served from that cache may see a pending answer,
  which is retryable, while the durable outcome is committed.
- The checks added here would push the `data_server.rs` root past its ADR 077 cap: it was 16,102 lines against a cap
  of 16,120. So the impl carves the pending-finalization consumers into `network/data_server/pending_reconcile.rs`,
  following plans/conventions/module-decomposition.md. The carve moves the witness's resolution, the consumer and its
  D3a checks, the duplicate replay, the claim, the reconciler's sweep and its spawn, the ADR 0153 test gates, and the
  types they own. Only the items the root or the sibling test modules call are `pub(super)`. `adr077_root_is_bounded`
  ratchets the cap down to the root's new size, as the 0102 and 0129 carves did. Completion
  (`complete_pending_finalization`, in `mutation_protocol.rs`) and the ADR 054 CDC release it performs stay where they
  are.

## Validation

The impl commit adds one test-only seam: a bounded, one-shot gate in `try_reconcile_pending_record_once` that sits
after the consumer has its record and before it takes the claim. Both consumers pass that point: the sweep after its
`load_all`, and replay after its `get`. A test that arms the gate waits until the gate reports that the consumer has
reached it. It then performs the foreground completion, and only after that releases the consumer. Each race control
asserts that the gate was reached. Otherwise a consumer that starts after removal would see `None` from its own read
and pass for the wrong reason.

RED is the impl commit's own tests and gate, with only D2–D4 reverted, by a sealed reverse patch of exactly those
hunks. C1–C3 therefore use only interfaces that exist on both sides, and never name `finalization_identity` or the
new result type. A control counts as RED only for a durable overwrite from `Some([1, 0, 0])` to `None` on its own fixture. Each
control uses an independent fixture, drives the actual consumer, and starts from an applied finalization. Each one
shows the foreground outcome and the witness's removal before releasing the consumer. Afterwards it checks the durable
outcome for the tenant and write id: its response, its marker (or the absence of one) and its counts.

- **RED with D2–D4 reverted, GREEN with them:**
  - C1, the stale sweep. The sweep holds at the gate with a pre-completion snapshot of a pending delete with
    `Some([1, 0, 0])`. The foreground write completes. Once released, the sweep leaves the counts, response and marker
    unchanged, and reports zero new reconciliations.
  - C2, the stale duplicate replay. `replay_write_outcome` reads the witness, then holds at the gate. The foreground
    completes. Once released, the reply is `DUPLICATE`, with the original response and marker, and the durable counts
    are unchanged.
  - C3, a late import of the same id. The witness is built by the producer (`pending_finalization_record_for_table`,
    with coordinates zero), for both `await_finalization` settings. After the terminal delete, the witness is
    reinserted as `import_pending_witnesses_from_peer` does it: a plain `upsert`, without counts. The sweep then runs.
    The outcome keeps its counts, its response and its marker (or no marker), and the witness is removed.
- **GREEN in both, so that the fix does not overreach:**
  - C4, a positive control. An ordinary pending delete whose foreground finalization failed is completed by the sweep,
    with `Some([1, 0, 0])`.
  - C5, a genuinely different finalization. The stored outcome for the same tenant and write id was completed from a
    different witness (a different `commit_hlc`). The consumer resolves the witness and completes it with its own
    counts.
- **GREEN with the change. These cover behaviour that does not exist before it, so they are not compared with the
  reverted side:**
  - C6, `Gone` duplicate replay. Replay reads the witness, then holds at the gate. The foreground removes it, and the
    stored outcome is `Expired`, `Unknown` or a different commit. Once released, replay gives the retryable pending
    answer and the durable outcome is not rewritten. The gate is required here: a replay that starts after removal never
    reaches the `Gone` branch. With D2–D4 reverted, the consumer would complete again and could answer `DUPLICATE`.
  - C7, unproved. Each case starts with a stored row and a present witness:
    - a `Present`, `OK`, `COMMITTED` outcome with the same tenant and canonical write identity, but no identity row;
    - an undecodable record;
    - a tenant mismatch, and separately a canonical write-identity mismatch, each once with an equal identity and once
      with a different one.

    In every case the consumer writes nothing, keeps both the row and the witness, and returns the error. The stored
    counts are unchanged.
  - C8, a TTL-only difference. The witness and the stored outcome differ only in `idempotency_ttl_ms`. The identity is
    proved: the consumer writes nothing, the counts stay `Some([1, 0, 0])`, and the witness is retired. Replay answers
    `DUPLICATE`.
  - C9, a fresh clock on the same node. Two drivers built with `HybridLogicalClockDriver::new` for one node, with a
    stalled `FakeClock` and the same client stamp, issue the same `commit_hlc`. That is asserted first. Two witnesses
    with that epoch and `commit_hlc`, but a different payload hash, then give different identities. The outcome
    completed from the first does not retire the second: the consumer completes the second with its own counts.
  - C11, a row from before the change. A row is written in the old layout with no identity row, pinned, and taken past
    its TTL. Ordinary `resolve` still returns its response and counts. Reconciliation of a witness for that write keeps
    the witness (unproved), and the row is unchanged. Malformed bytes in that row still fail to decode.
  - C12, the identity row follows the outcome row:
    - an upsert with `Some` writes it;
    - a replacement with `None` removes it;
    - `resolve`'s expiry removal removes it;
    - capacity pruning in `prune_outcomes` removes it.

    No identity row ever remains without its outcome row.
  - C13, the full foreground DELETE. A DELETE goes through the public table-delete entry point, through
    `table_delete_rows`, with a tombstone. It succeeds and returns, including its record after the attempt (:10042).
    The identity row is then present and equal to the witness's. Two variants follow, each on its own fixture:
    - the witness is imported late, and the sweep retires it as proved;
    - a duplicate replay of the witness answers `DUPLICATE`.

    In both, the original counts `Some([deleted, already_deleted, not_found])` and the original response are preserved.
    This control fails if :10042 clears the identity.
  - C10, the identity. The digest covers each `finalization_matches` field: changing any one of them changes it, and
    changing only a coordinate (`log_index`, `term`, `e_safe_index`) does not.
  - C14, D7. A public DELETE is held after its durable replay check misses. Another attempt's committed outcome for
    the same operation is then recorded, with counts `[0, 1, 0]` that this attempt does not plan. Once released, the
    durable response, counts and identity are unchanged. The reply is `DUPLICATE` with `[0, 1, 0]`, and the row is
    still live, so nothing of the attempt was submitted.
  - C15, D8. With Raft shut down, a public DELETE answers pending. It is held before its second record. The
    reconciler's completion is then recorded with the witness's identity. Once released, the reply is pending and the
    durable response, counts and identity are the completion's.
  - C16, D8, a real competing delete. Attempt A is held after its replay check. Attempt B, with the same operation id,
    deletes the row and completes with `[1, 0, 0]` and its identity. A, once released, finds the row tombstoned and
    takes the nothing-to-tombstone exit. B's durable response, counts and identity are unchanged. A answers `DUPLICATE`
    with B's commit and `[1, 0, 0]`, and the delete cache holds that answer.
  - C17, D8 in the store, one row of the table at a time.
    - `upsert_attempt_outcome` keeps a live committed outcome and its identity, and returns it as `Committed`.
    - Over a live outcome that is not committed, it stores as `upsert` does and clears the identity.
    - `upsert` still replaces a committed outcome.
    - Committed and past its TTL:
      - while pinned, the row is `Committed` and kept;
      - once the pin is acknowledged, which leaves the row awaiting pruning, the write returns `Expired`. The row and
        its identity are gone, and nothing was stored.
    - With only the tombstone left, a second write, a committed no-op `[0, 1, 0]`, also returns `Expired`. No outcome
      or identity is recreated, and `resolve` answers `Expired`.
    - With no row and no tombstone:
      - a UUIDv7 identity past its TTL returns `Expired`, stores nothing, and `resolve` answers `Expired`;
      - a UUIDv7 identity within its TTL is stored.
    - A row that is not committed, past its TTL and unpinned, returns `Expired` and is not replaced.
- **Kept unchanged:** the existing pending-finalization, orphan-witness and mutation-outcome tests in the wendelon lib.
- **Corroboration, not evidence of order:** a read-only, keyed dump, with no TTL pruning, of disposable copies of the
  retained `toron-core-r0-s1b-r3-retained` `mutation_outcomes.redb` and `pending_finalizations.redb` stores, reported
  with each record's tenant and write id.
- **Checks:** formatting, the pinned Clippy comparison and both architecture binaries. Then, under the 2026-12-08
  qualification rule, one loaded gate on the combined revision: ADR 0749 S1-B rebased onto this change, re-gated with
  the S1-B tooling and an empty allowlist.
