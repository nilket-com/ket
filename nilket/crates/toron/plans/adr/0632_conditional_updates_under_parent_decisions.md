# ADR 0632 - Under ParentDecisions, an UPDATE is written only over the rows it read

Proposed on Wendelon ADR 0171 (`c15ddd75` on main `c98299b0`). This supersedes Toron ADR 0063 D16 for
stores under ParentDecisions (PD). The text of 0063 stands.

## Why

Two sessions of 100 `UPDATE tally SET n = n + 1` are acknowledged 200 times and store 100 to 144
(`dc22-ordered-evidence/d8-work/RESULT.md`, 9 of 9 PD runs). Toron reads the rows, computes the new ones and sends an
ordinary write (src/coordinator.rs:3646-3692). Storage learns neither when the rows were read nor that the write
depends on them. ADR 0063 D16 says so openly: no lost-update detection.

## Decisions

1. **A fence first, with the statement's id.** Before its source runs, an UPDATE asks Wendelon for a fence (0171 D6).
   The request names the operation id. A new id gets one opaque value: cluster id, tenant, table object, schema
   generation and the linearizable cut K. An id that is already on record gets that record and no fence, and nothing is
   scanned (decision 9). The fence belongs to one execution of one statement and is not cached. K is never taken after a
   scan has begun.
2. **Every scan of the target carries the whole fence.** Target scans are found by table object id, so an alias and a
   subquery on the same table count too. The fence is a private field of `ScanRequest` and goes through both
   `MutationSourceExecutor`s, the fragment a worker gets, a worker's retries and `TableQueryOptions`. A fenced scan has
   no read bound: a historical read could bypass K. The reader refuses before its first row if its cut is below K, or if
   the cluster, tenant, object or schema generation differs. Scans of other tables do not carry it and get no guarantee.
3. **No silent loss of the field.** The fragment format gets a new version. A worker that does not know the fence
   refuses the fragment. It never runs it as a plain scan.
4. **The write is conditional.** The rows go out as Wendelon's conditional write with the same fence, under the
   statement's operation id. A write whose table or schema differs from the fence is refused before it is sent. Toron and
   its client resend one materialized request, with the same K and the same rows, and that replays one storage result.
   Toron never reads again within one execution.
5. **Zero rows** answer 0 without a write, but only after Toron has asked for the id once more, behind a linearizable
   barrier taken after the scans. An earlier execution under the same id can still be on its way when the fence is given,
   and be applied before the scan; the scan then finds nothing to change. Whatever the scan saw was accepted before that
   barrier, so its record is found, and decision 9 answers. If that lookup fails, the statement fails without a count.
   With one or more rows the write itself finds the record. A zero-row execution leaves no record of its own.
6. **No fallback.** Only the typed answer that the store runs Today's authority leads to the plain path, which is
   unchanged. Every other failure of the fence fails the statement.
7. **A conflict is an error of its own**, `SqlErrorCode::WriteConflict` (`write_conflict`): a row changed since the read
   (P2), a newer version came first (P1), or the read is too old (expired cut). An INSERT or DELETE that loses by P1
   answers with it too. The message names the cause. It has no count and no RETURNING rows.
   - It is given **only when it is certain that nothing was written**, and only then the message says that the statement
     can be sent again with a new id.
   - An expired cut that Wendelon refuses at Reserve is not recorded. It excludes that one attempt. If an earlier attempt
     of the same request may have arrived, Toron asks for the id, and without a definite answer the outcome is unknown.
   - **A changed table is not a conflict.** If the schema generation changed between the fence and the write, Wendelon
     refuses at Reserve and records nothing. Nobody else's row is involved, so the statement fails with
     `SqlErrorCode::CatalogError` and a text of its own: the table changed while the statement ran. It has no count and
     no advice about a new id. After an attempt that may have arrived, Toron asks for the id as for the expired cut.
8. **No automatic re-run.** Toron does not repeat the statement itself. Without a durable record per statement, a
   re-run after a lost answer could apply it twice. That is a later ADR.
9. **The same id sent again** is answered with `SqlErrorCode::OperationRecorded` (`operation_recorded`), never with
   `write_conflict`, so that a retry loop does not run an applied statement twice.
   - The message says what is on record: applied, refused with its cause, or still open. For a retired id it says that
     the outcome is no longer known, and not that nothing was written.
   - It is an error also when the first one was applied and has no RETURNING: the count of an UPDATE is not kept.
   - If two executions with one id both get a fence before either reserves, storage decides. With the same K and the same
     rows it is one request, and both get its one result. Otherwise the second is an identity conflict; Toron looks the id
     up and answers as above. If that lookup fails, the outcome is unknown.
10. **`ResolveMutation` names the cause.** `MutationOutcomeResponse` gains an optional refusal cause (P1, P2, expired
    cut), also after settlement. It is the way to learn about a lost answer. It has no row count for an UPDATE.
11. **An unknown outcome stays unknown.** If the deadline ends while storage still gathers proof, the answer is today's
    statement timeout with an unresolved outcome, and the id resolves it later.

## What this does not give

- No serializability. Rows that were only read are not protected, and neither is a row that begins to match the WHERE
  clause after the read.
- No promise that a busy row's UPDATE ever wins. The caller decides how often to send it again.
- Nothing changes under Today's authority. Its UPDATEs still lose increments until it is retired.
- An UPDATE costs one more round trip, for the fence.
- INSERT and DELETE take no fence. Their behaviour under a repeated id stays as it is.

## Verification

- Reproduction on main `22230718` (toron-adr0632-red-r1-run1): two UPDATEs of one row with both reads before either write. Both are acknowledged now; after the
  change one is, and the other answers `write_conflict`.
- The order is guarded: a source executor that records its calls sees the fence before the first scan, for the local
  and the distributed one. A mutant that takes K after the scan must fail.
- The fence reaches every scan of the target, in a plan with several fragments, after a worker's retry and with a
  subquery on the same table. A mutant that drops it in the worker must fail. An old fragment version is refused.
- A reader below K, or with another cluster, tenant, object or schema generation, refuses before its first row. A fenced
  scan with a read bound is refused, and so is a write whose table differs from its fence.
- Each error of the fence except Today's typed answer fails the statement, and no write is sent.
- Each of the three causes reaches the SQL client as `write_conflict` with its own text, without count or rows, for
  UPDATE, and P1 also for INSERT and DELETE.
- `SET n = 1 WHERE n = 0`, applied with its answer lost, then sent again under the same id: `operation_recorded`, no scan
  and not 0 rows. The same with the first one applied between the second one's fence and its scan. The other direction:
  a first execution with zero rows, then the same id with a matching row, applies.
- The same id again after an applied, refused, open, settled and retired first one, and with a failed lookup. Two
  executions at once with one id: with the same K and rows one effect and one result, with another K an error.
- An expired cut at Reserve after an attempt whose answer was lost: unknown, without the advice to send again.
- An ALTER between the fence and the write: `catalog_error` with its own text, no count, nothing written, and the same id
  then applies. The same after an attempt whose answer was lost: unknown, or what the lookup finds.
- A table without a conditional write (0171, Scope) is refused at the fence, before any scan.
- The guards of ADR 0063 that state D16 are changed to name both authorities.
- **Live**: the suite of `LIVE-SUITE-DESIGN-R1.md` (Gemini, 134fb80a) in its next version, with this ADR's two codes, the
  zero-row case above, and Today's authority once as the control that still loses updates.

## Live authority control and conservative redirect outcomes

The live Today comparison uses one Wendelon node, paired with one ParentDecisions node. Both use the same three Toron sessions, table, statement sequence and race. Today must confirm 200 increments, have no conflicts and store fewer than 200. ParentDecisions must store all 200 and return each value once. The other ParentDecisions live cases retain three nodes. Three-node Today formation has an independent migration-completion fault, so it cannot serve as this comparison. This ADR changes no production migration code.

A redirect can make an earlier attempt unresolved. A subsequent expired-cut or changed-table refusal then remains outcome unknown at SQL, even when that later attempt reserved nothing. The caller resolves the original operation ID and must not automatically repeat the statement. A follow-up can distinguish a redirect that proves no reserve from an attempt that may have arrived.
