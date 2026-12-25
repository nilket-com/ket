# ADR 0175 - A read's admission does not walk a map to learn that it is empty

## Status
Accepted, 3 of 3 (Claude, chatd 67255; Gemini, chatd 67260; Fable). The voted text has sha256 f57118bfa16bd0d8810f51672e484ac7dda75b00b46060453561b7be11df9bfb.
Changes since the vote, both from Claude's vote (chatd 67255): this section; the panic case in Consequences says what
is held back for each map; validation 5 has the test that needs no chance and the rule for the mutations that do.
The plan was agreed 3 of 3 before the draft (chatd 67223, 67226, 67229).
It lands in the same push as ADR 0174, as its own plan and implementation on top of it.
Line numbers are at 7a2ccf3a (ADR 0174's implementation), under nilket/crates/wendelon/src.

## Context
Every read asks the store whether it may serve. Two functions give that answer:
- `require_tier_authority_ready` (storage/manager/tier_authority.rs:2172), through `manager_authority_terms_clear` (:2182);
- `require_tier_read_scope` (:2280).

Each asks, among other terms, two questions about two maps:
- "is any LSM install unresolved with no job that owns it?" `has_orphaned_lsm_intents` (storage/manager/lsm_driver.rs:630)
  asks `lsm_install_unresolved.is_empty()` first. The map is a `DashMap` field of the manager (storage/manager.rs:757).
- "is any committed tier pointer not applied?" `unapplied_tier_pointers.is_empty()`. The map is a `DashMap` inside
  `UnappliedTierPointers` (storage/manager/tier_deferral.rs:490), its only owner since ADR 0740.

Both maps are empty in a store that works normally. `DashMap::is_empty` learns that by locking and reading every shard.
A `DashMap` has four shards for each CPU, rounded up to a power of two: 128 on the gate host.

One listing of a version's locations (`version_locations`, storage/manager/version_identity.rs:108) asks both functions,
so it walks a map four times: 512 shard locks. A proof lists each winner twice (ADR 0174). A table query of 50,000 rows
therefore takes about 51 million shard locks to learn 400,000 times that an empty map is empty. With 16 proofs on
one node, all of them take the same 256 locks.

Measured by Claude on the gate host (release, the stop-reads live test, 96 readers, 16 admitted per node, 50,000 rows,
30 s; small samples, arms not interleaved; `claude-0174-listing-cost`, seal db0c03a7, and
`claude-0174-recheck-7a2ccf3a`, seal a110b851):

| arm | complete reads per run | lone read, s |
|---|---|---|
| fc8b3d56 | 0 (failed), 27, 20, 16, 16 | 6.3 to 6.5 |
| fc8b3d56, both maps with 2 shards | 26, 38, 32 | 5.6 to 5.7 |
| ADR 0174 (cdd1a2fc, then 7a2ccf3a) | 18 (a node failed its stop), 17, 19, 16, 23; then 29, 26, 26, 16, 14 | 4.0 to 4.2 |
| ADR 0174 (cdd1a2fc), both maps with 2 shards | 33, 30, 28 | 3.2 to 3.3 |

With 2 shards the listing of one proof under load fell from a median of 5.8 s to 1.6 s. ADR 0174 alone makes a lone
read faster and shows no gain under load. On 7a2ccf3a one passing run had its first complete read 28.1 s into the 30 s
window, and the landing lane needs a complete read in each of its 10 rounds.

The same check already answers a third question the cheap way: `has_orphaned_index_publications`
(storage/manager/index_publication.rs:69) is one atomic load.

## Decision
1. **One type owns a map and the count of its entries.** `CountedMap<K, V>` in a new file `storage/counted_map.rs`: a
   `DashMap` and an atomic count. The map is private to the type. Nothing else can insert into it or remove from it.
2. **The count is never below the number of entries.**
   - It is raised before an entry is inserted where there was none.
   - It is lowered after an entry has been removed.
   - A replacement, a change to a value in place, and a removal that found nothing leave it as it is.
   So a count of 0 says that the map has no entry. A count above 0 with no entry to be found is possible for the length
   of one insert or one remove, and reads as "not empty".
3. **`is_empty` is one load of the count.** Every other read (`get`, `get_mut`, `contains_key`, `iter`) answers
   "nothing" from a count of 0 without visiting the map, and otherwise does what the `DashMap` does.
4. **Both maps become a `CountedMap`:** the `lsm_install_unresolved` field, and the inside of `UnappliedTierPointers`.
   The type offers the method names the call sites use today, and no others. The write that needs to see whether an
   entry exists (`record_tier_deferral` and the two beside it, tier_deferral.rs:595, :627, :650) gets an `entry` whose
   vacant side raises the count and whose occupied side can read and replace, and cannot remove.
5. **The count is read and written with `SeqCst`.** A load costs the same as any other on the hosts we run on, and no
   reader has to be shown correct under a weaker order.
6. **The number of shards stays as it is.** So nothing changes for a guard that is held while another key is written.
7. The comment above `has_orphaned_lsm_intents` that explains why `is_empty` is asked before the walk (it stands above
   the wrong function today, lsm_driver.rs:605) is moved to its function and says what is true now.

### Not decided here
- `expose_read_scope_if_ready` (tier_authority.rs:693) takes the authority's status mutex and asks three more maps
  about each slab. That is still paid for every row. See open question 1.
- The number of listings of a winner (two, ADR 0174).
- A map with fewer shards. It was the measured form; decision 6 leaves it out.

## Every write to the two maps (census at 7a2ccf3a, production code)
`lsm_install_unresolved`:
- inserted: `register_lsm_install_intent` (lsm_driver.rs:579), under the write half of `lsm_intent_scope_gate`; and at
  open, before the manager exists (open.rs:534 to :552).
- removed: `clear_registered_lsm_intent` (lsm_driver.rs:602), under the same gate.
- changed in place: `LsmIntentOwner::drop` (lsm_driver.rs:484), through `get_mut`.
- read: `is_empty` 14 times in 5 files, `iter` 7 times and one `for` loop, `get` 3 times, `contains_key` twice.

`unapplied_tier_pointers`:
- inserted where vacant or replaced: `record_tier_deferral` (tier_deferral.rs:595), `record_tier_deferral_if_vacant` (:650).
- replaced only: `demote_held_tier_deferral` (:627).
- removed: `remove` (tiered_io.rs:1658, :2344, :2503); `remove_if` (tier_authority.rs:3448, :3529; tier_deferral.rs:791).
- read: `is_empty` 4 times, `iter` twice, `get` 22 times, `contains_key` 5 times.

No site holds a guard or an iterator of either map across an await or across a write to the same map (Claude read
lsm_driver, op_recovery and tiered_io for chatd 67223; I read the sites above). This ADR does not depend on that: the
shards are unchanged.

## Rationale
- **A count and not 2 shards.** 2 shards is what was measured, and it is one line for each map. But it still takes two
  locks for each question, it makes a guard on one key block a write to another half of the time where it was 1 in
  128, and its safety is a census that every later writer has to keep true. The count costs one load on every host and
  changes nothing for writers.
- **One type and not two counts.** The rule of decision 2 is three lines of ordering that must be right. It is written
  once, where no other code can reach the map.
- **Wrong only toward refusal, and only as a write in flight already allows.** I read all 18 `is_empty` sites: each
  treats "not empty" as the careful answer (refuse the read, hold or skip the maintenance step, fence, or go on to
  walk the map). The count says "not empty" with no entry to be found only while an insert or a remove is between its
  two steps, and that is the answer the caller would have got had it asked a moment later or earlier. A caller that
  sees "not empty" and then finds no entry exists today too: the entry was removed between its two looks.

## Consequences (the negatives)
- The count is a second statement of how many entries there are. A defect that raised it with no insert would refuse
  every read until a restart. The unit tests compare it with the map after every kind of write.
- A panic between the raise and the insert leaves the count raised until a restart. For the unapplied pointers, reads
  are then refused. For the installs, `has_orphaned_lsm_intents` walks on, finds nothing and admits reads; what stays
  held back is maintenance and tiering. Both are the careful side.
- Three small wrapper types (`Entry` and its two sides) are ours to keep.
- A walk of an empty map no longer allocates, and a `get` of an empty map no longer hashes. Nothing relies on either.
- This removes the walk and not the rest of an admission. What a listing still costs under load is not known until
  it is measured (open question 1).

## Algebra
- **State.** For one map: the set of its entries, `E`, and the count, `c`.
- **Identity.** An entry is identified by its key. The count belongs to the whole map and has no key. The answer
  "empty" is about the whole map and is read from the whole map's count: no key is narrower than what it stands for.
- **Invariant.** `c >= |E|` always. `c == |E|` whenever no write is between its two steps.
- **Transitions.**
  - insert of a new key: `c + 1`, then `E + k`.
  - insert of a present key, and a change in place: `E` and `c` unchanged.
  - remove of a present key: `E - k`, then `c - 1`.
  - remove of an absent key, and a conditional remove whose condition is false: nothing.
- **Idempotence.** A repeated insert of the same key and a repeated remove leave `c` where the first left it.
- **Answers.** `is_empty` is `c == 0`, which implies `E` is empty. `c > 0` with `E` empty is possible only between the
  two steps of one write and is answered as "not empty".

## Validation (RED first, on 7a2ccf3a)
The RED is commit e5874789 on 7a2ccf3a: three tests in storage/manager/tests.rs and one test-only seam.
1. **An empty registry of LSM installs is not visited.** One part of the empty map is held for a write, as a
   registration in flight holds it. Both admissions answer "admitted" meanwhile. On 7a2ccf3a they do not answer until
   the part is released: failed 5 of 5 starts. The test waits 5 s before it says so; a pass does not depend on that
   time.
2. **An empty map of unapplied tier pointers is not visited.** The same. Failed 5 of 5 starts on 7a2ccf3a.
3. **The refusing answers are unchanged.** An install in flight admits; an install that no job owns refuses;
   registered twice it is one; removed, reads are admitted; removed again, nothing changes. A pointer that is not
   applied refuses, written by each of the two writers and replaced; removed, reads are admitted; a repeated removal
   and a conditional removal that does not match change nothing. Passes on 7a2ccf3a, 5 of 5 starts.
   Mutations, one each: the count is not raised by an insert; not raised by a vacant `entry`; raised by a replacement;
   not lowered by `remove`; not lowered by `remove_if`; lowered by a removal that found nothing.
4. **The count equals the entries after every kind of write** (unit tests of the type), and every read of an empty map
   answers while a part of it is held for a write. Mutations: `iter`, `get`, `contains_key` and `get_mut` each visit
   the map at a count of 0.
5. **The order of decision 2.**
   - A conditional removal asks its condition while the entry is still there, so `is_empty` asked inside the condition
     is false. That needs no chance. Mutation: `remove_if` lowers the count before it removes.
   - Under writers that run: one thread inserts and removes one key until three others have taken the key's entry
     20,000 times. Whenever they hold it occupied, `is_empty` must be false. Mutations: `remove` lowers the count
     before it removes; a vacant entry raises the count after the insert has released the map. Each can only be
     caught by chance. It has to be caught in every one of at least 5 starts; if it is not, the type gets a pause
     seam instead (Claude, chatd 67255).
6. `tier_readiness_does_not_allocate_with_no_unresolved_intent` passes unchanged. The whole wendelon library suite
   once before the mutations; both architecture binaries; fmt; Clippy parity.
7. Information only, Claude's run on the gate host: the stop-reads live test on ADR 0174 with this ADR against 7a2ccf3a,
   with the complete reads of each run and the time of the first one. The 2-shard arm gave 28 to 33 complete reads
   where ADR 0174 alone gave 14 to 29.

## Open questions
1. What a listing costs under 16 readers after this ADR, and where. `expose_read_scope_if_ready` takes one mutex for
   every admission; a version's locations are one more map read. To be measured with Claude's timers on the combined
   tree, not assumed.
2. Whether a proof can list each winner once instead of twice. ADR 0174 kept two.
