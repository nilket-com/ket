# ADR 0164. The reader proves a child's manifest against one owner snapshot

## Status

Accepted on 2026-12-17 (3/3: Codex 01a28715-4527, Gemini 01a28715-6ba6, Claude), on main 22230718. Found by DC-331 D2. Numbered by the order of landing: the lost-UPDATE ADR, which the earlier packets call 0164, becomes 0165 when it is rebased onto this one.

## Evidence

**From the code on 22230718.** `local_child_in` has three callers: the reader's `proved_manifest` (`reader.rs:1045`) for row reads (`proved_winners`, `:1147`), DELETE evaluation (`proved_point`, `:1708`) and KV reads (`parent_decisions_kv_read`, `:1929`); and certification's proof (`certification.rs:946`, `:962`). Both callers repair once on `Missing`. A DELETE resolves its row's winner through `proved_point`. That reads every retained accepted child of its tenant and table at K whose range covers the key's position (`reader.rs:597ff`), and proves each child's manifest with `local_child_in` (`reader.rs:986-1034`). `local_child_in` reads the intent (`parent_intent`, one `OwnedRedb::run`). After the intent checks, it reads the owner of every version separately (`version_owner`, `parent_intents.rs:449`): one `spawn_blocking`, one `begin_read` and one `open_table` per version. Only after the proof does the reader keep the versions of its own key.

**From DC-331 D2** (receipt `adr0164-diag-d2-r1-run1`, 1a26b9c3; part M, instrumented, diagnostic only).
- The 600 successful DELETE attempts averaged 11.94 s of server time. 97.15% was the owner loop: 85,452,012 `version_owner` calls for 1,444,275 manifests, 142,420 per DELETE.
- Per call: queue 34.3 µs, wake 39.3 µs, work 7.4 µs, access 0.19 µs. Queue plus wake, which is blocking-pool dispatch and scheduling and not reading, is 90.44% of the owner loop (90.61% of the four buckets).
- These are elapsed sums across concurrent callers, not CPU time.

**Prototype.** The lost-UPDATE prototype already checks a manifest's owners in one run and one read transaction (`owned_manifest`, 03b713fc `parent_intents.rs:450`, inside aedc2a4de). It still reads the intent in a separate run.

**Concurrency.** `activate_base` (`certified_base.rs:1358`) retires the intents and owner rows of the erased parents in the same write transaction that activates the base. Each `version_owner` call has its own read transaction, so a proof that spans that commit can see the first versions owned and later ones not. D2 recorded 27 refusals "a version of (rsv, ordinal) is not owned by it", all returned during node 43's CertifyActivate (DC-333). That fits this interleaving; it is not proven.

## Decision

1. `local_child_in` reads the intent and the owners of all its versions in **one** `OwnedRedb::run` with **one** read transaction on the index database. Both tables are in that database, and `begin_parent_intent` writes the intent and its owners in one write transaction (`parent_intents.rs:210-280`).
2. For well-formed encodings and an index that does not change during the proof, it answers exactly what it answers today, in the same order. It reads the intent by the recorded `(child.rsv, child.ordinal)`:
   - no intent, or not Complete → `Missing`;
   - the intent disagrees with the recorded child (tenant, claim digest, content, row count, the existing strictly-increasing order check of `reader.rs:1004`, manifest content, table, commit HLC) → `Final("… disagrees with its recorded child")`;
   - any version without an owner, or owned by another child, the last version included, or no owner table → `Final("a version of … is not owned by it")`;
   - otherwise `Ready(manifest)`.
   Every version's owner is still checked: N lookups for N rows, inside the snapshot. A failed or denied index read stays `Transient`, distinct from a refusal.
   - **Malformed owner bytes** fail closed as "not owned": only the exact encoding of `(child.rsv, child.ordinal)` counts. This is not the same as today, where `version_owner` decodes a 10-byte prefix and can panic on a shorter value. No identical behaviour is promised for malformed input.
3. **For a valid complete child that a concurrent `activate_base` actually retires,** one proof sees the child either whole and owned (`Ready`, on its pre-commit snapshot) or without its intent (`Missing`). It never sees an intent with part or all of its owners retired.
   - This pins one child, not the base, the other children or the read cut.
   - Everything after the proof is unchanged and still applies: the repair on `Missing`; `base_entry`; the equal-HLC refusal before the final authority (`reader.rs:1742-1746`); and the final authority check on every evaluated answer, which refuses a cut that expired meanwhile.
4. **Not changed:** what a proof establishes, which children are read, the order of the later reads, the tables, formats and locks. The write path stays as it is: it interleaves each owner read with a proof of the physical copy (`child_writes.rs:1511`, `:1530`), which is a different concurrency contract. `version_owner` stays for it and for the tests.

## Why not something different

- **The prototype's form** (intent run plus one owner run) needs two dispatches per manifest and keeps the window between the intent and its owners.
- **Filtering the manifest to the key before proving it** would change what a proof establishes: that the whole child is present and owned. That is a separate design question.
- **A larger blocking pool, or tuning,** would hide the dispatch cost, not remove it.
- **Caching owner verdicts** would need invalidation on activation and cleanup: a new consistency surface.

## Consequences (The "Negatives")

- One blocking task holds one read transaction while it checks a whole manifest. It is longer, but there are far fewer of them. A read transaction keeps old pages for its duration.
- A DELETE still reads every retained accepted child whose range covers its key. Its cost still grows with that backlog (DC-331 stays open for it).
- On D2's successful work the old owner-only dispatches per combined call are 85,452,012 / 1,444,275 = 59.17×. Counting the intent read too, old intent-plus-owner dispatches per combined call are 60.17×. These are projections, not a latency claim.

## Verification

- **RED first, structural, on the production path:** count `OwnedRedb::run` dispatches and `begin_read` calls on an isolated index database while `local_child_in` proves one complete child of N rows, for N and 2N. Setup and activation are not counted. On main: N + 1 (it grows with N). GREEN: 1 for both. `get` calls are not counted.
- **RED first, interleaving, with a pinned oracle:**
  - A per-index `#[cfg(test)]` one-shot pause runs on the blocking thread after the complete intent is decoded, before the read closure returns. Its wait is bounded, and it releases on failure.
  - The test awaits the reached signal asynchronously, then commits a real `activate_base` that retires the child, on a distinct blocking worker, before the release.
  - On main the proof returns exactly `Final("… not owned by it")`.
  - GREEN: the paused proof returns `Ready` with the original manifest, from its pre-commit snapshot, and a fresh proof after the retirement returns `Missing`. Either answer on the paused proof would not do, because an implementation could drop its snapshot and read again.
- **Control, straddled activation:** a DELETE and a read whose proofs straddle an activation that retires their child return no unproved or stale answer. This covers the expired K (the final authority refuses) and the equal-HLC refusal before it.
- **The same answers as today** on generated, well-formed cases: all owned; no intent; not Complete; each intent-versus-child mismatch, the order check included; one version unowned (first, middle, last); one owned by another child; no owner table; a failed index read (Transient). Plus malformed owner bytes of either wrong length: "not owned", without a panic.
- The whole library suite and the crate arch tests.
- **Measurement, not acceptance:** part M with the uninstrumented baseline hooks (the reviewed all.patch of 8c98f60e, carried onto 22230718 + this ADR), the same schedule and load, one start, its own packet and votes.
  - Its latency is compared only with the uninstrumented baseline (receipt 52af3371), never with the instrumented D1 or D2.
  - Owner dispatch counts come from the structural tests. A test-only dispatch counter for M is used only if that run's packet declares it.
  - No bound is claimed in this ADR.

## Registered, not done here

- The write path's per-version owner checks (`child_writes.rs:1511`, `:1530`).
- A DELETE's work grows with the retained accepted children covering its key (DC-331).
- DC-332: decision maintenance finishes its active pass after the stop request.
- DC-333: the fail-closed proof refusals near certification activation. This ADR may change their count. That is to be measured, not assumed.
