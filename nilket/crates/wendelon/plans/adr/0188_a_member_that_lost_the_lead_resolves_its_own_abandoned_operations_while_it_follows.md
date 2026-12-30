# ADR 0188 - A member that lost the lead resolves its own abandoned operations while it follows

## Status
Built on main a50d25c1 and landed on main on 2026-12-30 as 58001196 (plan 2bdc72da, tests 0fec7cf5). It closes DC-396.
Changes ADR 0697 section 6 point 4, and ADR 0725 (its point on the
operation driver, and the last sentence of "What stays leader-only").

## Context
A leader compacts, marks slabs for deletion and removes them. Each such job first leaves a durable intent, then asks
the ring. A job whose workflow ends early leaves the intent behind, and `SlabOpDriver::drive_once` resolves it. For a
follower that pass returns early: ADR 0697 made recovery leader-only, since a follower's recovery "would need a
forwarding/outcome protocol that this ADR does not supply". ADR 0725 supplied it later, and used it for first
publications only.

**Shown (fable-deposed-install-red, 6635158f, main, 3 of 3 runs):** a leader deposed after an install renamed its
outputs and before it was submitted commits no write of its ranges in 60 s, with about 570 refusals "unresolved
durable LSM installation" in each run. Leading again, it takes the same write within 0.1 s.

**Read, not shown.** Such a member is stopped in four ways, and nothing bounds the time:

| Stop | Raised by | Stops |
| --- | --- | --- |
| S1 `has_orphaned_lsm_intents` | the intent of an install, a mark or a removal, live and after a restart | appends and the store's own reads |
| S2 `deferred_open` | any such intent at a restart; it ends only when no job and no intent is left | the same |
| S3 `unresolved_op_fence` | at a restart: a sent tier or retire, or a removal or output cleanup at `RunDropped` or later | the same as S4 (it refuses no append and no read of the store itself) |
| S4 `AwaitingLeadership` | on a follower: any row that is not a first publication, also one only reserved | this store's answers as a ParentDecisions read authority (`reader.rs:397`), and readiness |

A leader with the same rows does not raise S4, so what S4 refuses is refused for the role alone.

## Decision
1. **A follower that may offload (ParentDecisions, its leader known) runs the leader's recovery pass**, in the
   leader's order: marks, removals, installs, deferred retirements, tier operations of every kind, the deferred open,
   rejected claims, hand-offs, the release of S3, acknowledgements.
2. **It never submits a new effect.** It reads decisions, cancels what is undecided, finishes or undoes locally what
   is decided, and acknowledges.
3. **An undecided removal is taken as far as it goes without a submission.** Its claim was decided, and that alone
   authorizes the local part (ADR 0697 section 6.1). The follower runs it with the leader's code: quarantine the file,
   drop the run, and close the intent in the same transaction, which records `RunDropped`. It stops there, before the
   Complete. No job and no intent is left, so S1 and S2 end with no exception in any check. What waits for the lead is
   one operation row and the quarantined file.
4. **S3 leaves out one state, and only once it is confirmed.** A removal or an output cleanup at `RunDropped` stops
   counting for S3 in this open after the follower has seen, for this very row: the owner is current, no decision, the
   claim is still held by this job, no run, no original, and the quarantined file is the recorded one by content (or
   none was recorded). A new open confirms again. `PurgeAuthorized` and `Purged` count as before: they exist only
   after an Applied Complete, and the follower finishes them. An output cleanup at an earlier state raises none of the
   four stops and waits.
5. **S4 is no longer raised by what only waits.** After its pass the follower reports what is left for a leader
   (undecided removals and cleanups, reserved ids) as a count and in the log, not as a reason against readiness.
   Whatever still stops the store has its own reason. A follower that may not offload, and a store on Today's
   authority, report as before.
6. The state machine's admission, the wire, the stored formats and the leader's own pass do not change. A follower
   still starts no compaction, no GC, no burn and no certified step.

## Rationale
- **It needs no new protocol.** A Cancel and an Ack of the owner are admitted whoever leads (ADR 0725 point 3). The
  recovery code asks for exactly these, reads behind a barrier, holds the operation's ownership, and checks before
  each local step that the decision is that of the current owner.
- **A Cancel is safe against a late submission.** The ring decides one of the two for one digest. If the submission
  came first, the view after the Cancel says Applied and the job is finished instead of undone.
- **What S3 protects at `RunDropped`.** The code says why it counts: the linked intent went with the run, so "a
  restart has not re-established that phase's authority". Decision 4 establishes exactly that. I looked for a second
  reason, the rows coming back from a tier object, since the check against it needs the run
  (`run_gave_its_rows_to_successors`). There is none: the ring refuses a claim on a tiered slab (`Tiered`) and a tier
  of a claimed one (`ClaimedBy`), so such a slab has no pointer.
- **Not: leave the undecided removal as it is and take it out of S1** (draft 1). S2, every tier publication after a
  restart (`check_tier_publication_lsm_scope`) and the repair of an orphaned index publication would still wait,
  without a bound.
- **Not: let a follower submit the Complete.** It would change what the state machine admits, on every member at once,
  for a job that can wait.
- **Not: hold the lead until the job has ended.** A member does not choose when it loses the lead.

## Consequences
- After a change of leader the member takes writes again after about one driver pass and two round trips, once it
  knows the leader. With no leader it waits, as every write does.
- A compaction that was nearly done is thrown away and done again later. Its outputs are moved aside and their ids
  reserved, as on a leader today.
- **What waits still holds the operation window** (1,024 sequences, oldest first; ADR 0725 says so). A member that
  follows for long with a removal waiting can offload about a thousand slabs more, and then stops offloading until it
  leads. This plan does not change that. If it proves to matter, letting an owner's Complete come from a follower is
  the next step, with its own record.
- A pinned slab, a frame of a counter still pending, or a copy being fetched back holds the local part of a removal,
  and S1 with it, until it is released. On a leader it is the same.
- I see DC-396 as a blocker of the switch to ParentDecisions: a change of leader is ordinary there, and the stops have
  no bound. A YES to this plan says so too.

## Verification
- **RED (own vote), ParentDecisions cluster, the change of leader forced at a held point.** "Serves" means: a write of
  its ranges commits, its own reads answer, it answers as a read authority, and readiness gives no reason.
  - T1: the install, as sealed: the member serves within 60 s while it follows. Main: no write.
  - T2: a GC mark, held after its intent is stored. As T1.
  - T3: a removal at each state (nothing recorded, `QuarantineRecorded`, `RunDropped`): it serves while it follows,
    offloads one more slab, and no Complete was sent. The quarantined file and the row are there. Leading again, the
    removal completes once.
  - T4: T1, T2 and each case of T3 with the member restarted in that state, following: it serves, and its deferred
    open has finished. Every row reads once, before and after.
  - T5: the install was applied, its answer lost: the follower finishes it; the rows are in the outputs once.
  - T6: a retire left undecided, the member restarted, following: it serves.
  - T7: an output cleanup at `RunDropped`, the member restarted, following: it serves, and the file stays until it
    leads.
  - T8: a removal only reserved, its mark handed off: the follower answers as a read authority. By reading, main
    refuses.
  - T9: the leader is not known: nothing is cancelled and nothing moves; once it is known, as T1.
  - T10: the lead comes back while the follower's pass is at work: each job is resolved once.
  - T11: at `RunDropped` with the quarantined file changed or missing, or the claim not this job's: S3 stays.
- **Existing tests that change:** `a_leader_only_intent_keeps_a_follower_unready_after_its_first_publication_resolves`
  (its retire is now resolved) and
  `an_orderly_close_with_the_leaders_gc_held_after_a_certified_lsm_step_reopens_and_recovers` (it waits for the status
  `AwaitingLeadership`). Other tests that name the status are on both modes; I will list each before the source vote,
  with the reason.
- **Mutations:** each recovery left out of the follower's pass; the follower submits a Complete; S3's exception
  without its confirmation; the exception for `PurgeAuthorized`; S4 raised again for a reserved row; act without a
  known leader; skip the check for the current owner.
- **After it:** one keyed lane of DC-369's measurement again, to see whether these refusals are gone.

## Not known
- How often a change of leader meets a job by itself.
- Why main's own keyed lane failed without this text. That is another defect or none, and not part of this.

## As built (differences from the voted text)
The voted text is above, draft 3 (sha256 0a39e201), its lines wrapped anew, its title numbered and its Status brought
up to date. The decisions are built as voted. A follower runs `OpDriver::drive_once`, the pass of the leader; ADR
0725's separate follower pass is removed. `confirm_dropped_run` does decision 4.

1. **A consequence of S3 that decision 4 does not name.** `append_refusal_clears_by_itself` asks S3 as well: while S3
   stands, an append that another, passing fence refuses is refused at once and not waited out.
2. **A third existing test changed**, which the Verification does not name:
   `every_slab_path_installer_uses_a_fresh_id_or_links_without_replacing` counts one more place in `op_recovery.rs`, a
   stat that installs nothing.
3. **Tests added while building it:** a claim the deposed leader lost to a tier, its Cancel unanswered; a retirement
   held for an install, with and without its operation row; a completed removal whose file is not the recorded one (it
   is not purged); a store that another has replaced; a run that is still there; the four states of a completed
   removal one by one; the two passes meeting in the other order.

**The tests** are in `storage/manager/following_owner/tests.rs` and
`node/parent_decisions_cluster_tests/install_after_deposition.rs`.

**Shown before the SOURCE vote** (bigfoot, debug): the 38 tests pass in three rounds; on main's product code 27 of
them fail, and the other 11 are guards and controls. Of 23 mutations 21 were caught. Two were not, and were accepted:
the hand-off loop left out of a follower's pass (the recovery of tier operations just before it does the same), and
the later owner check in the output cleanup (`preflight` refuses a replaced store first).

**Not shown:** a removal on a live cluster, and DC-369's keyed lane with this code, which is owed after the landing.

**To follow:** a Complete recorded as Cancelled at `QuarantineRecorded` contradicts its row. A leader says so; a
follower says nothing until it leads. It is to say so too.
