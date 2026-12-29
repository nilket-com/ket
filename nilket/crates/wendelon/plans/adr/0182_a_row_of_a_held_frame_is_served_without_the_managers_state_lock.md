# ADR 0182 - A row of a held frame is served without the manager's state lock

## Status
Draft 2 for the plan vote (Fable wrote it, on Claude's request, chatd 67848). No code before the plan is 3 of 3.
Draft 1 (sha256 391bfdda) had Gemini's yes (chatd 67856) and Claude's three changes (chatd 67859), which are in this
text: the writer in metadata_observation.rs, the turn a served row gives up, and what a weak reference keeps.
It answers DC-378. Based on main 11fe0b7d (Rust 1.100.1); every line number below is of that commit, under
`nilket/crates/wendelon/src`. It needs ADR 0174 (the proof) and ADR 0180 (the execution reads each frame once), both
landed. It does not touch `base_fetch.rs`.
The plan was voted 3 of 3 on this text (Claude, chatd 67867; Gemini, chatd 67872). Added since, and nothing else: this
sentence, the number, the landing, and the last section, "As built".
Landed on main on 2026-12-27 as 1a479e27 (plan 1df4e061). It closes DC-378.
The number: it was voted and built as ADR 0181. DC-362's unit, voted as ADR 0183, landed before it and took 0181, the
next free number, so this one is ADR 0182 (Claude, chatd 68278). Its records and evidence folders say 0181.

## Context
Every read that returns a stored frame goes through `stored_frame_resolved` (storage/manager/lsm_driver.rs:5609). Its
first act for every row, before it looks whether the frame is already held, is `resolve_read_target`
(storage/manager/tier_generation.rs:427), which does, in this order:
1. `relocate_read_location`: follows the maintenance redirects of this location. Keyed by the whole location.
2. `wait_tier_read_scope`: the tier authority's read gates. Flags and counts, no lock on the common path.
3. `pin_lsm_read_location`: refuses when a maintenance publication needs a restart, then takes a pin on the slab in
   the pin table, a std mutex with a set allocated per call (storage/slab_pins.rs:22).
4. `self.state.lock().await` (tier_generation.rs:439), the manager's one `tokio::sync::Mutex<ManagerState>`
   (storage/manager.rs:684), for `select_in_snapshot`: which backing serves this slab now (the active store, a sealed
   store, a rehydrated copy, an L2 pointer, or none), the slab's published layout, and whether the slab is tiered.
5. `require_tier_read_scope` on the target's slab, the conflict set on the target, and the row index check.

Only then `HeldFrame::serves` (lsm_driver.rs:5532) is asked, and a row of a frame that is held is taken from memory.
The pin is dropped when the call returns.

The proof takes this path once per row since ADR 0174 (network/data_server/reader/proof_reads.rs:464), and the
execution once per row since ADR 0180 (network/data_server/scan_accounting.rs:287). A table query of R rows therefore
takes the state lock 2R times and the pin table 4R times (take and release), to read R / (rows per frame) frames.

tokio's mutex is fair: a release with a waiter hands the lock to that waiter, who must be woken and scheduled before it
runs. With two or more queries on a node each taking costs a task hand-over. Measured by Claude with ADR 0180
(`claude-adr0180-stop-reads`, a80ada1e): 50,000 rows, one node, complete reads in 20 s for 1, 2, 4 and 8 readers: 28,
46, 36, 32. With a probe that does not queue for the lock: 74 at 4 readers. At 16 readers the node uses 2 to 4 cores.
On main since ADR 0174. ADR 0180 did not cause it: it made the execution take the same path per row that the proof
already took.

### What the lock gives a reader, and what it does not
The guard is held for `select_in_snapshot` and nothing else. It gives one thing: the six inputs of the selection are
read at one instant, so a slab that is moving from one backing to another (sealed to tiered, for instance) is never
seen as absent. It is released before any byte is read. That the backing stays readable until its bytes are read is
the pin's work, not the lock's: a removal of a backing first marks the slab in the pin table, which fails while a pin
is held. That the row is the right version is the frame verification's work (`verify_entries_name_version`), and that
the location may be read at all is the work of the redirect, scope and conflict checks, none of which uses the lock.

So for a row whose frame is already in memory the lock is taken to learn something the reader can know without it:
that the selection has not changed since the frame was resolved. And the pin is taken to protect bytes that this row
does not read.

### The six inputs and their writers
`select_in_snapshot` (tier_generation.rs:372) reads `active`, `sealed`, `tiered`, `tier_layouts`, `rehydrated` and
`disposal_evidence` of `ManagerState`, and nothing else. Every change of them is made under the state lock. The
changes on main, outside tests:

| input | change | where |
|---|---|---|
| `active` | replaced at rollover; the old store goes to `sealed` | manager.rs:3395, lsm_driver.rs:3466, retention_reclaim.rs:2857, secondary_index_segments.rs:412, tier_authority.rs:3332 |
| `sealed` | installed | `install_sealed` (backing_install.rs), 8 callers |
| `sealed` | removed: tier publication, compaction, quarantine, recovery | tiered_io.rs:1931, :2333, :2492; compaction.rs:1622; slab_file_quarantine.rs:253; tier_authority.rs:3329 (and a test-only removal, witnessed_reads.rs:177) |
| `tiered` | installed | `install_tiered`, 2 callers |
| `tiered` | removed at retirement | tiered_io.rs:2340, :2499 |
| `tiered` | a pointer's metadata changed: in place, and by writing the whole pointer again | tier_authority.rs:2977; metadata_observation.rs:343 |
| `rehydrated` | installed, taken | `install_rehydrated`, `take_rehydrated`, 8 callers |
| `tier_layouts` | published, removed | `install_tier_layout`, `remove_tier_layout`, 4 callers |
| `disposal_evidence` | recorded, forgotten, cleared | disposal_evidence.rs:142, :152; `forget` in the three installers |

`backing_install.rs` already holds the installers in one place, for an architecture census. The removals and the
replacement of `active` are written at their sites.

The census has already missed one. `update_tier_pointer_metadata_with_token` (metadata_observation.rs:338 to :343)
writes a tier pointer with `.tiered.insert(` spread over four lines and not through `install_tiered`; the census
`every_backing_install_forgets_disposal_evidence` looks for that text in one piece, and so did the first draft of this
ADR (Claude found it, chatd 67859). It is a replacement, not an installation: the method holds the slab's tier
publication lock from its read of the pointer (:246) to this write, and retirement, which removes a pointer, takes
that lock too, so the pointer it replaces is there. Disposal evidence is recorded only for a slab that is missing
(disposal_evidence.rs:142), so none can exist for it, and there is nothing to forget.

## Decision
1. **The selection has an epoch.** One counter per manager. It advances with every change of any of the six inputs,
   inside the critical section that makes the change, after the change. It only grows.
2. **The six inputs can be changed in one module only, and every change there advances the epoch.** They move into
   one value, the backing selection, in the module that grows out of `backing_install.rs`. Its fields are private.
   The rest of the manager reads them through accessors that cannot change them (the maps are concurrent maps, so a
   shared reference to one is enough to write it today; the accessors hand out a read-only face). Every changing
   method is in that module and advances the epoch: the six existing installers and takers, and new ones for the
   replacement of `active`, the removal of a sealed store, the removal of a tier pointer, the change of a pointer's
   metadata, and the three changes of the disposal evidence. The change of a pointer's metadata is one method for
   both of its sites: it changes a pointer that is installed and refuses to install one, so it cannot be used to
   bring a slab back, and it forgets no evidence because none can exist (Context). A change that forgets the epoch
   cannot be written outside that module, and inside it a census test names every changing method and the epoch call
   in it.
3. **A resolution carries the epoch it was made at.** `resolve_read_target` reads the epoch under the same guard as
   the selection and returns it with the target.
4. **A held frame keeps its resolution.** With the frame the holder keeps: the slab the row's location was relocated
   to, the epoch, whether the slab is tiered, the tenant its backing names, and the layout the target was computed
   with. It owns nothing by this: the layout is kept as a weak reference, as the backing already is (`HeldBacking`),
   and the epoch cell is named by a weak reference too.
5. **A row of a held frame is served without the lock and without a pin when the epoch stands.** For each row, in
   today's order: relocate; wait for the read scope; refuse when a maintenance publication needs a restart. Then, for
   a held frame whose resolution names the same manager, the relocated slab and the current epoch: compute the target
   with the kept layout (a refusal of the layout is returned as it is today); check the read scope of the target's
   slab, the conflict set and the row index, as today; and if the target is that frame, serve the row from it, with
   the verification and the row bound as today.
   **Such a row still gives up its turn as often as today.** tokio's mutex spends the task's budget, so today a loop
   over rows is made to yield about every 128 rows even when the lock is free, and three of the four callers have
   nothing else that does it: the execution yields only every `max_locations` (data_server.rs:12836), and
   `flush_run` (child_writes.rs) and the verifier's loop (version_identity.rs:911) never; only the proof has its own
   turns. Measured by Claude (`claude-adr0181-plan-review/coop-turns`, tokio 1.52.3, one thread, 50,000 rows): another
   task gets 390 turns with the lock per row, 0 without it, 390 with `tokio::task::consume_budget().await` per row.
   So the served row awaits `consume_budget` once, in `stored_frame_resolved` itself, and every caller keeps today's
   cadence without knowing of it.
6. **Everything else is today's path, unchanged.** No frame held for this slab, an epoch that moved, a layout that is
   gone, a target in another frame: the row goes on from the pin, takes the lock, selects, and reads or reuses as it
   does now. A frame read from a backing is read under its pin.
7. **The other callers stay as they are** (census below).

After this a table query of R rows in F frames takes the state lock 2F times, plus once per row for each row that
arrives after a change of the selection and before its frame is resolved again, and the pin table as often.

### Why not the other shape
The other shape is a snapshot of the selection that readers do not queue for: the six inputs published as one value
that a reader loads, or the maps taken out from under the mutex with a sequence check around the read.
- It removes the queue and leaves the work. Every row would still take a pin (two takings of the pin table's mutex
  and a set allocated), look up three or four maps and copy a strong reference to the backing, all of them writes to
  memory that 16 readers share. The probe that only removed the queue reached 74 reads at 4 readers where four lone
  readers would make 112.
- It changes the writer side more. Today the mutex makes a move between two maps atomic for free. A reader outside
  the mutex needs every writer to bracket its change, or to publish a copy of all six after it, and a writer that
  holds the guard across an await would publish a half-made state.
- The engine's property is the other one: a frame of one backing generation never changes, so a reader that holds one
  has nothing to ask until the selection moves. Resolving again what is already known is the defect.
It would help a caller that has no frame, a point read under many concurrent point reads. That is not measured and
not decided here.

### What a reader relies on, writer by writer
A reader of a held frame relies on two things between two rows: the frame's bytes, which it owns, and that the
target it computes is the one the manager would select now. The second holds while the epoch stands, by decision 1
and 2. Nothing stops a writer, today or after this: the lock never did, it is released before the bytes are read.
What each writer does to a reader that holds a frame of the slab:

| writer | today, next row of the frame | after this |
|---|---|---|
| rollover (`active` to `sealed`, the same store) | resolved again, the same store, served from memory | the epoch moved: resolved again once, the same store, served from memory |
| tier publication (`sealed` out, `tiered` and layout in) | resolved to the L2 object or its layout's target; the local frame no longer serves; read again and verified | the same, through decision 6 |
| rehydration installed or taken | resolved to the copy, or back to L2 | the same |
| compaction, quarantine, recovery (`sealed` out) | the redirect leads elsewhere, or the slab is missing: not found, or `Superseded` with evidence | the same |
| retirement (`tiered` and layout out, evidence in) | `Superseded` | the same |
| a pointer's metadata changed | the L2 backing is another value; the frame no longer serves | the same |
| disposal evidence recorded, forgotten, cleared | decides between not found and `Superseded` for a missing slab | the same |

In every row the epoch moved before the reader's next row can see the old state as current, because the writer
advances it in the section that makes the change. A reader that loaded the epoch just before the change serves one
row as of before it. That window exists today between the release of the lock and the use of the frame.

One refusal is no longer made for a row served from memory, and this is the whole difference in outcome: the pin
table's refusal while the slab is marked for removal. The mark guards bytes that are about to be removed, and the row
reads none. The mark can stand long before the backing goes: `apply_lsm_pin_state_for_manifest_commit` sets it by
force with the manifest commit, and garbage collection removes the slab later. What bounds the reader is not the
removal but its own statement, which holds the frame and ends. The outcome is right: the row is the version that the
statement's cut named, read from a frame that was verified when it was read.
The restart refusal, the scope gates, the conflict set and the row index check stay per row.

No pin is held between rows, so there is none to release on a cancelled or stopped read, and none that can leak.

### Census of the callers of `resolve_read_target`
| caller | after this |
|---|---|
| `stored_frame_resolved` (lsm_driver.rs:5626): the proof, the execution, the verifier's `stored_row_reusing_frame` (version_identity.rs:911, child_writes.rs:1709, :1770) | per frame while the epoch stands (decision 5) |
| the same, entered from `local_row_witnessed` (witnessed_reads.rs:53) with a resolution made by the caller | per row, on purpose: ADR 0130 decides from the backing whether it reads at all, before it reads |
| `version_resolves_as_witnessed` (witnessed_reads.rs:144) | per call, on purpose: it asks for the selection and reads nothing |
| `read_expected_version_once` (lsm_driver.rs:3919) | per call: a point read, no frame is held |
| `read_projected_record`, `read_encoded_aggregate_record` (manager.rs:3620, :3688) | per call: they read pages, not frames (DC-359's page read, DC-376) |
| `read_projected_indexed_rows` through `resolve_read_targets` (manager.rs:3730) | per call, as above |
| `recovery_read_target` (lsm_driver.rs:3852, tier_authority.rs:1483) | per call: recovery, outside admission |
| `backing_class_for_test` | test only |

### Not decided here
- A snapshot for callers without a frame (above).
- The pin table's mutex and the per-row checks that stay (redirects, scope, conflict set): they are shared reads and
  no queue. If the curve of the acceptance shows one of them, it is its own defect.
- DC-360 (reads that move to another node), DC-359's page read in `base_fetch.rs`, DC-376, DC-377.

## Rationale
The read path already says what a held frame is: `HeldFrame::serves` compares the backing generation and the frame's
place. The missing piece is a cheap way to know that the generation is still the one the manager would select. A
counter that every change advances is that, and making the changes writable in one module turns "every change
advances it" from a rule into something the compiler holds.

## Consequences (the negatives)
- A change of the selection of any slab sends every reader through one resolution per held frame, also readers of
  other slabs. Changes are rollovers, tier moves and maintenance, not row traffic; a manager under a storm of them
  reads as it does today.
- Rows that alternate between more frames than the holder keeps resolve per row, as today. ADR 0180's order makes
  that rare for a table query; the uncharged holder keeps one frame.
- The read-only face of the six inputs touches every site that reads them, by name only.
- A row may be served from memory while a removal of its backing is in progress. Argued above; it is a change.

## Algebra
- **What is resolved once.** The selection of one slab: (manager, relocated slab, epoch) names (backing generation,
  layout, tiered, tenant). The epoch advances with every change of any slab's selection, so (slab, epoch) is never
  coarser than (slab, generation): two different generations of a slab never share an epoch.
- **Frame identity.** Unchanged: `HeldFrame::serves`, the backing generation and the target's slab, offset and length.
  The target is computed for every row, from that row's own location; the row index is checked for every row. The key
  of what is reused is therefore (manager, slab, epoch, backing generation, offset, length), which contains (slab,
  generation, frame).
- **The manager is part of the key.** A holder carried to another manager must not serve: two managers' epochs can be
  equal. The resolution names its epoch cell, not only its value.
- **Monotone.** The epoch is a 64-bit count of changes and never returns to a value.
- **Lock takings.** For a query whose selection does not change: state lock takings = frames read, for the proof and
  for the execution each. Independent of rows per frame.
- **Memory.** Per held frame: one slab id, one count, a tenant, and two weak references. No strong reference to a
  store or a layout. A weak reference is not two words: it keeps the allocation of what it names until the last weak
  reference goes, emptied of what that value owned. That is why the charge counts `WEAK_STORE_BYTES` for the store
  (lsm_driver.rs:5488). The same is counted here: the size of the layout's own record plus its two counts, and the
  size of the epoch cell plus its two counts, each as a constant beside that one and inside `heap_bytes`, so the
  holder's charge (ADR 0128) and its test cover them. What the layout owns (its redirect and superseded sets) is
  released with its last owner and is not kept by the holder.
- **Turns.** Awaits that spend the task's budget per row: today 2 (the lock, in the proof and in the execution),
  after this 2 (the lock or `consume_budget`). Never 0.

In the terms of the Boron notes (Wendelon brainstorm 021, section 6.1): no generator is added and no entry. The
change is inside one existing `read` of stored cells, consensus number 1. The epoch is a local count on one node; it
is not replicated, proposes nothing and decides nothing. Cells read and written are those of
`stored_frame_reusing_in_query` (ADR 0180), minus the pin for a row that reads no stored byte. No identity is added:
the epoch is not an identity of data, only of the manager's in-memory selection, and it is lost at restart with the
holders that name it.

## Validation (RED first on main 11fe0b7d)
1. **Lock takings per frame.** A count, in test builds, of the state lock takings made by the read resolution. At the
   storage level: the rows of one frame read through `stored_frame_reusing_in_query` take it once. RED today: once per
   row. At the query level: a proved scan and its execution over R rows in F frames take it 2F times. RED today: 2R.
2. **Pin takings per frame**, the same two tests, on the pin table's count.
3. **One RED per changing method** (the 13 of decision 2: `active` replaced, sealed installed, sealed removed, tier
   pointer installed, removed, changed, rehydrated installed, taken, layout published, removed, evidence recorded,
   forgotten, cleared). Each holds a frame, makes the change, reads the next row of that frame, and asserts that the
   row was resolved again (the count of 1 grows by one) and that its outcome is today's: the same store, the new
   generation's frame read and verified, not found, or `Superseded`. Control for each: with the epoch call taken out
   of that method the test fails. The change of a pointer's metadata has its RED through both of its callers
   (tier_authority.rs:2977 and `update_tier_pointer_metadata_with_token`), and one more test: asked to change a
   pointer that is not installed, it installs nothing.
4. **The per-row checks stay per row.** Between two rows of a held frame: the location becomes conflicted; the read
   scope closes; a maintenance publication asks for a restart; the redirect of the second row's location leads to
   another slab; the layout names another row index. Each is refused or followed exactly as today, without a new
   resolution being needed for the refusal. Control for each: the check taken out of the fast path.
5. **Another manager.** A holder with a frame of manager A, used on manager B at an equal epoch value with the same
   slab id, resolves again and does not serve A's frame.
6. **Owns nothing, and is charged for what it keeps.** With a frame held: the store's last owner dropped, and the
   layout replaced, both are released (the existing weak-store test, extended to the layout). The charge test of
   ADR 0128 counts the two new constants; control: one of them left out of `heap_bytes`.
7. **Census.** No changing method of the six inputs exists outside the module; every one in it advances the epoch;
   `select_in_snapshot` reads no input besides the six. The architecture test of placement (ADR 0090) and the
   backing install census are retargeted, not weakened. Every text census of this ADR, and the existing
   `every_backing_install_forgets_disposal_evidence`, reads the source with white space removed, so a call spread over
   lines is seen. Control: the four-line form of metadata_observation.rs:338 put back at a site makes the census fail.
8. **The served row gives up its turn.** On a one-thread runtime, while the rows of one held frame are served in a
   loop, another task gets turns. Control: 0 turns with the `consume_budget` call taken out. The same through each of
   the four callers' loops (the proof, the execution, `flush_run`, the verifier).
9. **Unchanged behaviour.** The whole library, Toron's suites and the live tests, repeated under load as for ADR 0180.
   The stale-location paths of the proof (`listed_location_left`) pass unchanged.
10. **Acceptance, Claude's packet and runs.** A curve of complete reads for 1, 2, 4, 8 and 16 readers on one node,
   main against this unit, with limits declared before the first start, and a lone read no slower. I ask for one more
   number beside it: the state lock takings per read, which should be 2F and not 2R, from a build with the test count,
   run apart from the binaries that are timed.

## Open questions
- The name of the module and of the epoch in code. No ADR number in them.
- Whether the holder of the verifier (up to four charged frames) keeps one resolution per frame or one per slab. Per
  frame is the plain reading of decision 4 and what I intend.
- Whether the read-only face is worth doing for `hot_read_counts` and the other fields of `ManagerState` too. Not in
  this ADR: they are not inputs of the selection.

## As built (differences from the voted text)
The voted text is the one above this section, sha256 0c6e2e9f6816404f5e859acf79035427ed599d2e41bdae3fa5ff0f7c029ec204,
unchanged but for the number in the heading and the sentences of the Status that name this section, the number and
the landing.
Each difference is for the SOURCE vote to accept or to send back.
1. **Decision 2, one value.** The six inputs are still six fields of `ManagerState`. Each has a type of
   `backing_install.rs` whose contents are private to that module (`ActiveSlab`, `Installed<V>`, `RecordedDisposals`),
   and all six are made by `OpenedSelection::new` alone, with one epoch cell. What the decision asks for holds: no
   code outside the module can change an input, and the read sites did not have to change.
2. **Decision 2 and validation 3, twelve advancing methods, not thirteen.** Forgetting a slab's disposal evidence is
   not a change of its own: it is the private first step of the three installers, inside their critical section, and
   each installer advances the epoch once after it. A second call there would let an installer lose its own call
   unseen. The twelve: `replace_active`, `install_sealed`, `remove_sealed`, `install_tiered`, `remove_tiered`,
   `change_tier_pointer`, `install_rehydrated`, `take_rehydrated`, `install_tier_layout`, `remove_tier_layout`,
   `record_disposal`, `clear_disposals`. Three more exist in test builds only (`backing_install/tests.rs`) and advance
   it too.
3. **Validation 3, the pointer change through its second caller.** The change of a pointer's metadata has its test
   on the method, a test through `update_tier_pointer_metadata`, the test that it installs nothing, and the census.
   It has no test through the snapshot comparison (tier_authority.rs): that caller clears the disposal evidence
   earlier in the same call, which advances the epoch, so no test through it could fail with the pointer change's
   own epoch call taken out.
4. **Decision 4, what is kept.** Not "whether the slab is tiered" but what the read decided from it and from the
   backing: whether a frame of this backing is verified against its target, and the tenant. The rest is as voted.
5. **Decision 5, the place of the turn.** A row first asks whether any held frame's selection stands for its
   relocated slab. If none does it goes to the ordinary path and spends nothing. If one does, the row awaits
   `consume_budget` before the read scope and every other check, so nothing checked is older than the turn it gave
   up; the epoch is read again after the last await, and from there to the served row nothing awaits.
6. **Validation 1 and 2 at the query.** "2F" holds for a table of one scan range. The test asserts what is true for
   any: the lock takings and the pins of one query equal its frame reads, the proof's and the execution's.
7. **Validation 8, the callers' loops: one control, at the store.** The call is in one place, the served row's own
   path, and the test at the store (1,023 rows of one held frame on a one-thread runtime) is its control: with the
   call taken out the other task gets 0 turns. The tests through the callers do not control it. Those of the proof,
   the execution and the verifier's run serve too few rows of one frame to exhaust the task's budget; they assert
   that every row either took the state lock or passed the place where the budget is spent, by a test count that
   stands beside the call and stays when the call is taken out. The evidence reader's loop (1,024 copies) gives the
   other task its turns with the call taken out too, so its turns are not this call's. What the voted text asked,
   "the same through each of the four callers' loops", is therefore shown for the path and not for the call.
8. **Decision 5, the redirects are asked once for a row.** The voted order, "relocate; ...", was first built as a
   lookup of the redirects in the served row's path and a second one in the resolution, when the row was not served.
   The second could find the redirect revoked by the disposal of the old slab in between and resolve the old slab,
   which is `Superseded` or not found, where the code before this ADR asked once and read the answer. In a query
   that cost a second listing in the proof and a failed statement in the execution; a cluster test showed both
   (`a_winner_rewritten_by_cleanup_after_the_listing_reads_as_it_was_listed`, 3 of 25 loaded starts, 0 of 25 on
   main; the cause was read from the code by Codex, chatd 68015). As built now: a read that resolves for itself asks
   the redirects once for each attempt, and the served row's path and the resolution (`resolve_relocated`) both go
   on from that answer. The store test `a_redirect_revoked_after_it_answered_still_reads_its_answer` disposes the
   old slab after the redirects answered, for a holder of nothing and for a holder whose selection the disposal
   ended, and the takings test counts one lookup for each row.
   Not changed, and not this ADR's: a query's proof hands its execution the listed location, not the one it read,
   so a disposal that ends before the execution's one lookup failed the statement on main 11fe0b7d (DC-382). On the
   base this lands on, ADR 0181 (DC-362) proves such a row again and answers.
