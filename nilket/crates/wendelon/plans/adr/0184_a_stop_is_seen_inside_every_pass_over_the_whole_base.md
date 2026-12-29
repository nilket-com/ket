# ADR 0184 - A stop is seen inside every pass over the whole base

## Status
Draft 2 for the plan vote (Fable wrote it, on Claude's request, chatd 68525). No product code before the plan has
three yes on one digest. Draft 1 (sha256 abecc314) had Gemini's yes (chatd 68653) and Claude's changes (chatd 68656),
which are in this text: pass 11 looks at the stop before every row; what `activate_committed` returns on a stop; and
the start that the test of pass 12 uses. It answers DC-339. Based on main 1a479e27 (Rust 1.100.1); every line number below is of that commit, under
`nilket/crates/wendelon/src`. The number is the next free one if DC-380 lands as ADR 0183 before it; until it lands,
the unit is named DC-339.
The RED and the measurement are in the record `fable-dc339-stop-in-pass` (commits 9d5757b0 and 72f655b1 on
1a479e27): two tests that fail on main for this reason, their two controls, the census, and the times of each pass.

## Context
An orderly close signals the stop of the four lifecycle services and waits for all of them under one bound,
`LIFECYCLE_SERVICES_DRAIN`, 15 s (node.rs:1299, `drain_lifecycle_services` at 1454). A service that misses it is
aborted, the close returns "did not stop within the lifecycle drain bound; aborted" (node.rs:1812), and the
directory is not recorded clean.

The data owner of the decision maintenance service (`run_data`, node.rs:2292) looks at the stop at the head of its
loop, between its steps, and inside its steps wherever earlier work put a check: between two children's proofs,
before each stage page, before the publication. What it does between two checks is not interrupted. Several things it
does between two checks visit every row of the certified base:

- **The read-back.** `stage_candidate_pages` (storage/index/certified_base/paged_stage.rs:95) checks the stop before
  each page it clears or writes. Then it reads the provisional rows back and hashes them, in one database job
  (paged_stage.rs:388 to 438; the loops at 403 and 413). The stop is looked at before (377) and after (442).
- **The hash in `publish_overlap`** (network/data_server/certification.rs:588). `chunk_sums` over all entries at 650
  and the aged evidence at 661 to 666; the stop is looked at before (593) and after (677).

DC-339's register entry (2026-12-23) has the first capture: a stop 4.2 s into a `stage_candidate_pages` that ran
19.2 s, so the method ended exactly 15.00 s after the stop, by the abort. For that base the page part took about 3 s
and the hash about 16 s. Both passes grow with the base; from about 15 s on, a stop at the start of either must miss
the bound.

A job given to `db.run` runs on a blocking thread (storage/owned_redb.rs:123), and
`cpu_bound_off_the_runtime_worker` (storage/sweeper.rs:331) blocks its worker in place. Neither can be ended from
outside: aborting the task that waits for them does not stop them. So the pass has to look at the stop itself.

### The census: every pass over the whole base in a lifecycle service
A pass over the whole base, here: one stretch of work with no look at the stop in it, whose length grows with the
number of rows of the certified base (active, staged, provisional or aged), or of a collection made one for one from
it (a candidate's entries). All of them are in the data owner's steps and in the overlap worker it owns. Times are of
`m339` in the record: one optimized build of 72f655b1, the index alone on tmpfs on bigfoot, medians of five, for
1,000,000 and 3,000,000 rows. "-" is not measured. The read-back's time includes the publication after it; the sort
of pass 5 is of rows already in order, as production hands them over.

| # | where (1a479e27) | what it visits | 1 M | 3 M |
|---|---|---|---|---|
| 1 | paged_stage.rs:388-438 | read-back: provisional rows decoded and hashed (403), aged rows (413) | 9.17 s | 28.24 s |
| 2 | certification.rs:650, 661-666 | `publish_overlap`: `chunk_sums` of the candidate, its aged evidence | 8.79 s | 26.51 s |
| 3 | certification.rs:1893-1901 | `prepare_report`, the ordinary path: the same hash and aged evidence | as 2 | as 2 |
| 4 | certification.rs:1741-1746 | `prepare_report`, a recovered candidate: aged evidence | - | - |
| 5 | paged_stage.rs:109-131 | before the first page: two sorts, two duplicate scans, aged evidence, on a restage `chunk_sums` | 0.03 + 0.02 s | 0.08 + 0.07 s |
| 6 | paged_stage.rs:150, certified_base.rs:1655-1697 | `staged_rows_match`: staged rows decoded and hashed, aged rows | 9.05 s | 27.74 s |
| 7 | certified_base.rs:1107-1129 | `base_entries`: the whole active base decoded into memory; from `build_candidate` (certification.rs:2110) and `validate_certified_base` (835) | 0.22 s | 0.67 s |
| 8 | certification.rs:2123, 2139, 2145, 2230, 2447 | `build_candidate`: tables collected, entries retained, the winners' map built, the aged taken out, the entries collected back | 0.16 + 0.07 s | 0.46 + 0.19 s |
| 9 | certification.rs:2050, 2072 | `oldest_visible`: tables collected, the least visible row | - | - |
| 10 | certification.rs:840 | `validate_certified_base`: `chunk_sums` of the active base, once a start | as 2 | as 2 |
| 11 | certification.rs:869-871 | `validate_certified_base` after an unclean start: one stored-copy proof for every row, with no look at the stop between rows | - | - |
| 12 | paged_install.rs:187, 224 | `verify_stage`, when no published proof covers the candidate (176): staged rows decoded and hashed, aged rows | 9.05 s | 27.14 s |

The hash is what costs: about 9 microseconds a row, the same in passes 1, 2, 3, 6, 10 and 12. A pass of that kind
reaches 15 s at about 1,700,000 rows on this host. Decoding the whole base (pass 7) and the map work (pass 8) are
forty times cheaper; they are in the census because they grow with the base too, and the worker's join waits for
them.

Passes 7 and 8 also run in the overlap worker (certification.rs:361). At a stop the data owner cancels and joins it
(`stop_and_join`, 1414; node.rs:2319 and 2340; certification.rs:754, 938 and 972), so the join waits for the pass the
worker is in.

Two tests fail on 1a479e27 for passes 1 and 2, each with a hold at the pass's first row that does not depend on the
size of the base: after the stop is seen and the hold released, the pass visits all 8,191 remaining rows of 8,192.

Bounded by something else, and so not in this census (each with its bound):
- the stage's pages: 2,048 rows or 512 KiB, the stop before each (paged_stage.rs:17, 255);
- `clear_stage_table`: 2,047 rows a page, the stop before each (paged_stage.rs:561);
- `reclaim_base_burst`: 32 pages of 1,000 rows a burst, no look at the stop inside a burst (paged_reclaim.rs:6-9, 39);
- the inherited run and the winners' loop of `build_candidate`: the stop at every row (certification.rs:2329, 2342);
- `debt_sweep_step`: 64 records (cleanup.rs:23, 349);
- `ProofWindow::reserved`: a fixed number of bytes (certification/survivor_proofs.rs:113);
- `Table::len` in redb 4.1.0 reads a stored count (its tree_store/btree.rs), it does not walk the table.

Growing with something that is not the base, with no look at the stop, and not measured by anyone yet:
- `certified_cleanup_step` (cleanup.rs:104): one sealed slab a pass, through its rewrite. It takes no stop.
- `validated_intent_stripes_through` (storage/index/parent_intents.rs:499): one database job over the intents between
  the installed cut and the new one.
- `closed_work` (certification.rs:1576): the decisions at or below the target and their children, under one state
  read.
- `sweep_refused_intents` (network/data_server/child_writes.rs:3043).

The other three lifecycle services (decision control, clock probe, LSM compaction) reach the base only by key
(`version_facts` for named versions, `base_meta`): every product caller of `base_entries`, `base_page`,
`staged_rows_match`, `chunk_sums` and `ChunkAccumulator` was listed, and none is in them. The recovery of a replaced
member (node/replacement_recovery.rs:794, 815, 857, 1147) makes passes over the whole base too, but at start-up,
before the lifecycle services exist; it is not under the drain bound and is not examined here.

Codex's earlier census (`codex-dc339-stop-census`, on fc8b3d56) names passes 1, 2 and 5 and the cleanup step. It does
not name 3, 4 and 6 to 12.

## Decision
1. **One value carries the stop into a pass: the pass stop.** It is made from the maintenance stop; the overlap
   worker's is made from the stop and its cancel. It can be cloned into a database job. It answers one question, "seen?",
   and it wraps the rows of a pass: the wrapped rows are handed out until the stop is seen. How often it is looked at
   depends on what a row costs, and there are two kinds. A pass whose row is only computed (decoded, hashed, compared,
   moved) looks before the first row and then after every 1,024 rows (`STOP_CHECK_ROWS`): passes 1 to 10 and 12. A
   pass whose row awaits a read looks before every row: pass 11, where each row is a lookup of locations, a state read
   and a read of the stored row (`entry_is_stored`, certification.rs:2457), of a length nobody has measured and
   longest on a small node with a slow disk. `build_candidate` already looks at every row for the same proof
   (certification.rs:2342). The kind is chosen by the constructor of the wrapped rows, so a pass states it. A caller with no stop says so with a
   named constructor, `never`, and a census names every place that does.
2. **A stopped pass has no result.** Each pass returns its value or "stopped", never a part of its value: the
   accumulator of a hash cannot be finished from outside the pass, a half-read base is dropped inside it. `chunk_sums`
   and `aged_evidence` get forms that take the pass stop; the forms without one stay for tests and for the recovery
   of a replaced member.
3. **Every pass of the census obeys it**, 1 to 12. The loops over rows are wrapped. The whole-collection calls of
   passes 8 and 9 (`collect`, `retain`, `min`) become loops over wrapped rows. The two sorts of pass 5 are one library
   call each and cannot be stopped inside; they are kept, behind a stoppable question: are the rows already in strictly
   ascending key order? That question is also the duplicate scan. Production hands the rows over in that order (the
   winners' map is ordered by tenant, table and key identity, and `base_key` is the same three in big-endian bytes,
   certified_base.rs:732), so the sort runs only for a caller that hands them over unordered, which today is a test.
4. **What "stopped" becomes at each caller.** Nothing new is written, and no outcome that means damage is reused:

   | pass | the caller's outcome | what is left |
   |---|---|---|
   | 1, 5, 6 | `StageRefusal::Stopped`, as for a stop between two pages today | the provisional rows; the candidate is not published; the next stage discards them (paged_stage.rs:163) |
   | 2, 3, 4, 9 | `Ok(None)`: nothing to report | nothing staged; the worker's proof is dropped |
   | 7, 8 | `BuildRefusal::Stopped`, as for a stop between two rows today | nothing |
   | 10, 11 | the validation ends with an error; the base is not validated and, after an unclean start, its recovery stays owed | as if the validation had not begun |
   | 12 | a new `ActivateRefusal::Stopped` | nothing installed; the staged candidate stays; the store is NOT marked behind the boundary |

   `activate_committed` matches every refusal by name (certification.rs:1560), so the new one cannot fall into the
   arm that marks the store behind the boundary without the compiler saying so. On `Stopped` it returns `Ok(())`, as
   for its other refusals, and has marked nothing. Nothing may follow it but a look at the stop, and its two callers
   in the service do that as their next thing: `certification_step` goes to `certify_pending`, which looks first
   (certification.rs:914), and `validate_certified_base` looks at the pass stop before it reads the base
   (before 835), so a stopped activation starts neither pass 7 nor pass 10. The third caller, the recovery of a
   replaced member (node/replacement_recovery.rs:509), names `never` and is in the census's list of those.
   In pass 4, and wherever a pass's value is an `Option`, "stopped" is never `None`: `None` is a legal aged evidence
   and a legal least visible row, and is compared with the staged one.
   In pass 12 the stop ends the loop also when a decode error was already seen.
5. **The stop parameters become the pass stop.** `stage_candidate_pages`, `clear_stage_table`, `stage_base_with_stop`,
   `restage_base_with_stop`, `CandidateBuild::stop` and the `CandidateProofMode` trait take it in place of an optional
   receiver; `StoreCertification` gets one for activation; `validate_certified_base` makes it from the data server's
   own stop. `stage_stopped` goes.
6. **A census test holds it.** For the functions of passes 1 to 12, an architecture test reads the source and names
   every loop and every whole-collection call in them. Each is under the pass stop or in a list of the bounded ones
   above, with its bound beside it. A loop that is in neither list fails the test. The test of ADR 0170 for the
   certification's CPU work is retargeted to the new names, not weakened.

### Not decided here
- The bound of 15 s stays. Raising it is not a fix.
- The four things that grow with something other than the base (the cleanup step, the intent stripes, the closed
  work, the refused-intent sweep). Each needs its own measurement first; this plan registers them and changes none.
- The passes of a replaced member's recovery.
- The blocking job that an abort leaves running. With this plan no pass of the census reaches the abort; the abort
  itself is as it was.

## Rationale
The code already says how a step ends at a stop: it returns through its ordinary path with nothing to report, so its
lifecycle permit completes and the close is orderly (DC-296). The inherited run of `build_candidate` already looks at
the stop at every row. What is missing is the same look inside the passes that were written as one call. Giving
them one value to ask, and making "no stop" a named choice, turns "every pass looks at the stop" from a rule into
something a census can count.

1,024 rows: the slowest measured pass costs 9.4 microseconds a row, so 1,024 rows are about 10 ms. The pages a stage
writes are already 2,048 rows between two looks.

## Consequences (the negatives)
- A stop during the validation after an unclean start now ends it before the next row. Today a validation that needs
  less than the rest of the 15 s finishes, and the close is clean; with this plan that close is not clean and the
  next start validates again from the beginning. A validation longer than the bound is aborted today with the same
  result and an error.
- A stop during the verification before an activation leaves the committed generation staged, not active. The next
  start activates it. The published proof of that stage was used up by the attempt (paged_install.rs:116), as by any
  refused attempt today.
- Every caller of the staging functions and every `StoreCertification` names a pass stop; most tests name `never`.
- One more refusal for activation, and a `Result` where `oldest_visible` returned a value.
- The sorts of pass 5 remain one call for a caller that hands over unordered rows.

## Algebra
- **What a pass is.** A function of the rows it is given: the chunk sums, the aged evidence, the decoded base, the
  least visible row, a yes or no. With the stop: `pass(rows, stop)` is either `f(rows)` or "stopped". `f(rows)` does
  not depend on where the stop was looked at. A stopped pass yields no part of `f`.
- **Identity.** None is added. A pass is named by what it was already named by: (this open of the store, the
  generation, the target digest). "Stopped" is not written anywhere and has no identity; it lives as long as the
  process that is closing.
- **Owner.** The data owner of the decision maintenance service, and the overlap worker it owns and joins. Change
  events: the stop, set once at close (`send_replace(true)`, child_writes.rs:3095) and never taken back; the worker's
  cancel, set when its tuple is no longer current.
- **Laws used by retries.** A stopped pass is run again from its beginning by the next owner, the next start. The
  passes read; the only rows a stopped stage leaves are provisional ones, which every stage discards before it writes
  (the law that already covers a stop between two pages, and its reopen test
  `dc339_stopped_stage_reopens_and_restarts_exactly`).
- **Visibility per phase.** Provisional, published (reportable), active. A stopped pass moves nothing forward: no
  publication, no report, no installed root, no validated flag, no recovery discharged, and no "behind the boundary".
- **Collision check.** No map, cache, index or table gets a new key. The durable keys a stage touches are unchanged.
- **Bound.** Rows visited after the stop is set: at most 1,024 in each pass whose row is only computed, and at most
  1 in pass 11, whose row awaits a read. Work after the stop for the step: that, plus what was already bounded (one
  page, one burst, one proof).

In the terms of the Boron notes (Wendelon brainstorm 021, section 6.1): no generator is added, no request or command
variant, no boundary between the rings. The stoppable forms are the existing `read` and `merge` of stored cells with
one more local input. The stop is a flag on one node; it is not replicated, proposes nothing and decides nothing. No
operation id and no cut are involved: a stopped pass has written nothing a cut could see.

## Validation
The acceptance limits, declared here before any product code:

- **L1, rows after the stop.** For each of the passes 1 to 12: held at its first row, the stop set and seen, the hold
  released, the pass visits at most 1,024 more rows; pass 11 at most 1 more row. Passes 1 and 2 have their tests now, in
  `node::parent_decisions_cluster_tests::maintenance_drain`; both fail on 1a479e27 with 8,191 of 8,192, 20 of 20
  starts. The other passes get one test each, with the same watch. Control for each of the twelve: with the stop taken
  out of that pass the test fails.
- **L2, nothing moves forward.** In each of those tests, after the stop: no stage transaction, no publication, no
  report, no activation, no validated flag, the store not behind the boundary; the close returns `Ok` inside its
  bound and the directory is recorded clean. For pass 11 the close returns `Ok` and the directory is not recorded
  clean, because the recovery is still owed. Pass 12 is tested from both starts, each with a candidate this run did
  not build (staged before the start), since that is when no published proof covers it. After a clean start: the
  close returns `Ok` and the directory is recorded clean. After an unclean start, `activate_committed` has required
  the base recovery before the verification (certification.rs:1505), so the close returns `Ok` and the directory is
  not recorded clean, as for pass 11. In both a real reopen follows: the store opens, activates the staged generation
  and serves it.
- **L3, the same values with no stop.** The stoppable `chunk_sums` and aged evidence equal the old ones on the same
  rows, for empty, one-row, 1,023-, 1,024-, 1,025- and 5,000-row inputs spread over the chunks. The four no-stop
  controls of the record pass, and the whole library, both architecture binaries and Toron's suites pass unchanged.
- **L4, no slower.** `m339` on bigfoot, the same build settings, five runs for 1,000,000 and for 3,000,000 rows, 72f655b1
  (main with the test-only watch) and the unit turn about: the unit's median is at most 1.05 times the other's for
  each column over 1 s, and at most 1.25 times for the shorter ones.
- **L5, the stop at scale.** On the index alone, 3,000,000 rows, tmpfs, bigfoot: a stop set while the read-back is
  held at its first row ends the stage with `Stopped` within 250 ms of the release, five of five. Today the same
  stretch is the whole read-back, 28,238 ms.
- **L6, census.** The architecture test of decision 6; `never` is named only where the list says. Control: a loop
  over a base table put into one of the twelve functions without the pass stop fails it.
- **Repeats.** The new tests run 50 times beside 8 CPU burners; any failure is a defect to explain, not a start to
  repeat.

Mutations, written before they are run: the stop taken out of each pass (12); the check interval made 4,096; pass 11's
interval made 1,024; "stopped" turned into `None` in pass 4; the
partial accumulator returned on a stop; `ActivateRefusal::Stopped` sent to the arm that marks the store behind the
boundary; the worker's cancel left out of its pass stop; a stopped validation marking the base validated.

## Open questions
- The hash costs about 9 microseconds a row. Whether that is what it should cost is a question of its own and is
  not touched here: this plan makes the passes stoppable, not shorter.
- The names of the pass stop and of its wrapped rows in code. No ADR or DC number in them.
- Whether the four unmeasured items of the census get one unit together or one each, once measured.
