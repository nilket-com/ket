# ADR 0156. A ParentDecisions read spans the table's additive schema generations

## Status

Proposed on main 94dd8c96. The design was approved 3/3 at r4 (dc22-ordered-evidence/wendelon-pd-read-after-alter-design-r4, SHA256SUMS e956a30c; Codex 01a27757-e331, Gemini 01a27757-bc02) after CHANGES on r1-r3. It is part of the Today retirement: Codex leads, and Claude owns read-after-ALTER. The operator's retained surface keeps ALTER (seq 48159). Gemini's E2E-1 reads back an additive ALTER through Toron SQL; it is in Gemini's unlanded suite on branch gemini/adr0769-parent-decisions-e2e (plan 616ffc18, impl ea3b672e). Product ADR 0769 on main is the toron-core move, and the suite will get a new number when it lands.

Amendment 1 (approved 3/3, below) makes a layout change that moves row positions unservable under PD. Amendment 2 (below) does the same for an ALTER that repeats a column name. Amendment 3 (below) lets a replacement recover a table of several generations. Amendment 4 (below) repairs a child at the generation its claim binds. Mixed slabs are tiered by ADR 0158, on which S5 depends.

## Context

Paths are under `src/` unless named otherwise.

- **An accepted ALTER makes a ParentDecisions (PD) table unreadable.**
  - `network/data_server/reader.rs:1327-1331` refuses TABLE_DESCRIPTOR_EVOLVED whenever an older generation is retained ("Children do not record their generation").
  - Toron refreshes once and then fails with `SchemaInstability` (toron/src/coordinator.rs:4677-4692).
  - Logical export reads through the same path (logical_backup/export.rs:373-400), so it fails as well.
- **ALTER is additive and metadata-only.**
  - `TableSchemaUpdateRequest::alter` (wendelon-client/src/lib.rs:377) is applied by `apply_table_schema_update` (consensus/raft_storage.rs:8373-8495), with `validate_table_schema_evolution` (schema/table.rs:1135-1290).
  - It may append a nullable column, append a NOT NULL column that has a non-empty `wendelon.default.v1`, relax NOT NULL, or change only the layout or compression.
  - Earlier columns never change (:1191-1250). Every generation is retained (:1566-1641).
  - Toron's SQL front end has no ALTER (toron-core/src/sql_planner.rs:2267).
- **Each stored row is tied to its generation only through a digest.**
  - `row_digest` binds the table, the generation and the canonical row (network/data_server/child_writes.rs:140-152).
  - No claim, intent, manifest, base entry or slab header records the generation. The tombstone digest binds it too (network/data_server/deletes.rs:37-53).
- **Every check of a stored row uses a single descriptor:**
  - reader.rs:686/695/745/896/905, and delete evaluation at :1514-1663 (deletes.rs:89-100);
  - certification.rs:649-653/1218/1346;
  - cleanup.rs:298, base_fetch.rs:247, repair.rs:273;
  - node.rs:151/191/203;
  - child_writes.rs:1275.
- **The executor would drop old rows silently if the refusal were removed.**
  - `Proved` carries locations only (reader.rs:35-42).
  - The executor's projected fast path (network/data_server.rs:13166-13224) falls back on SchemaMismatch.
  - The descriptor check then skips a mismatched row with `continue` (:13317-13334).
  - Today loses rows across an ALTER this way. This ADR does not change Today, which is being retired.
- **Secondary indexes:** an index is maintained only for writes whose descriptor matches its generation and fingerprint exactly (network/data_server.rs:8344-8361). After an ALTER, an index silently stops being maintained for new writes.
- **The default is never parsed anywhere.** CREATE does not check field metadata (nilket-primitives/src/schema/table.rs:487-524).

## Decision

- **D1. A stored row's generation is resolved from its committed digest. No format changes.**
  - `resolve_stored_row(candidates, committed_digest, stored)` returns the generation g and descriptor g, or refuses.
  - The candidates are the table's retained descriptors, newest first. One `read_state` clones them through a new `TableSchemaCatalog::generations_of(tenant, table)`, and hashing happens outside the lock.
  - **Pre-filter:** g is skipped unless the stored row has every one of g's columns, by name, with the same type. The digest stays the only authority.
  - **Match:** the first g for which `stored_row_digest(g)` equals the committed digest wins. Every stored copy is verified at g, and `version_locality` runs at g. Projecting to g's columns by name keeps any stored field outside the commitment from ever becoming visible.
  - **No match:** the row is refused as today.
  - **Ceiling:** the latest retained generation, so a stale-generation delete or write is evaluated against a newer winner and is not stranded.
  - **Tombstones** are resolved the same way, from the tombstone digest.
  - Every site listed in Context switches to the resolver. An architecture test pins that, outside the resolver and its tests, `stored_row_digest` and `stored_row_projected` are called only with a resolved descriptor.
- **D2. Old rows are projected forward in the executor, using the column's introducing descriptor.**
  - `Proved` gains each location's resolved generation (reader.rs:35-42, network/data_server.rs:12982-13008).
  - **Placement:** in the whole-record path, after the one-row materialize (:13291-13294) and before the descriptor check (:13317), a row of generation g is projected to the read's generation r.
  - **Values:**
    - columns that exist at g keep the row's values, including explicit NULLs;
    - a column c appended later takes the default from its introducing descriptor: the lowest retained generation that has c. If that descriptor has no default, c is NULL.
    - nullability comes from descriptor r. A later relaxation never changes the value.
  - **Fast paths:**
    - the projected fast path is bypassed explicitly when g < r;
    - stats pruning is unchanged, because a stats block of another generation already counts as "may match" (storage/manager.rs:2684-2705);
    - an architecture test pins that the aggregate path stays unreachable under PD (reader.rs:1402-1409);
    - the projection is per row, so streaming bounds and cancellation are unchanged.
- **D3. A proved row is never skipped silently.**
  - Under `ScanSource::Proved`, a descriptor mismatch after projection refuses with QUERY_EXECUTION_FAILED and a message naming the table and generation.
  - Each proved identity is consumed exactly once where proof becomes executor input. A repeat refuses.
  - Results may legitimately hold fewer rows than were proved (predicates, LIMIT, retention, cancellation), so there is no count equality check.
- **D4. The read refusal narrows.**
  - reader.rs:1327-1331 still refuses a request that is not at the latest generation (TABLE_DESCRIPTOR_EVOLVED; Toron refreshes once).
  - The older-generation clause is removed in the same change as D1-D3 and D5-D7. That change is the last step.
- **D5. Default grammar.** `parse_field_default(data_type, text)` in schema/table.rs:
  - **Int8 to Int64:** `-?[0-9]+`.
  - **UInt8 to UInt64:** `[0-9]+`. Both integer forms must be in range.
  - **Boolean:** `true` or `false`.
  - **Utf8 and LargeUtf8:** the exact string.
  - **Float32 and Float64:** a Rust decimal parse that `is_finite()`.
  - **No surrounding whitespace on any type.** Any other type has no supported default.
  - **Scope:** only defaults on columns introduced by an ALTER matter, since only they are projected. A CREATE-time default is never read and never refused, so CREATE and restore cannot produce a table that refuses all traffic.
- **D6. An unsafe table fails closed.** Under PD, a table is unsafe when any of these holds:
  - (a) `secondary_indexes.for_table(tenant, table)` is non-empty (Building, Ready, or Dropping until GC removes the row) and more than one generation is retained;
  - (b) a column introduced by an ALTER has a default that fails D5;
  - (c) (Amendment 1) its retained generations do not all share one `partitioned_prefix_width` (schema/table.rs:2054). Every retained generation is compared, so a None -> Some -> None reversal over three generations is caught;
  - (d) (Amendment 2) its latest generation names two columns alike. Generations only append columns, so the latest one shows every repeat. A table with one generation is not checked.
  An unsafe table:
  - **refuses reads** in reader.rs's applied-state closure (:1303-1339), with a new `ReadStatus` 20, TABLE_SCHEMA_UNSERVABLE. It is added to `ALL_NAMED` and `as_str` (nilket-primitives/src/schema/core.rs:216-273) and to Toron's status guard (toron/tests/architecture/storage_wendelon_boundary/query_status.rs:62-80). Toron maps it to a named QueryError.
  - **refuses fresh writes and DELETEs**, only on the fresh path. A request that resolves through an earlier arm (committed, refused, settled, noop, or Reserved, which resumes) never reaches the check, so it keeps its original answer. The lookup wire and its `Absent { eligible }` answer are unchanged.
    - **Write** (network/data_server/coordinator.rs), at the top of `Absent{eligible:true}` (:899), before the CTAS phase read, the claim and any Reserve:
      1. `proposals.cut()` gives k, then a bounded `wait_applied(k, …)`, the pattern at :737-743.
      2. In one `read_state` at k, check whether the table is unsafe.
      3. If the cut or the wait fails, answer `Settled::Indeterminate(WRITE_STALLED)` without staging or proposing.
      4. If the table is unsafe, do one ordered relookup through `proposals.lookup`, as in :919-929. A concurrent copy of the same request may have reserved or committed in between, so honor any terminal or Reserved result.
      5. If the relookup is still `Absent`, refuse this attempt. Otherwise continue on the existing path.
    - **DELETE** (deletes.rs) uses no extra barrier. The check joins `evaluate_delete`'s existing cut (:835-841): in its read at k, before any row is evaluated, an unsafe table makes evaluation return an unsafe result instead of a selection. The fresh arm (:485) then does the same ordered relookup as for a write (:379-385), honors a terminal or Reserved result, and refuses if the request is still absent. A failed cut keeps its existing stalled answer.
    - **Answer:** a new `WriteStatus` 27, `WRITE_TABLE_SCHEMA_UNSERVABLE` (nilket-primitives/src/schema/core.rs, with `as_str`), sent as `Settled::Refused` or `DeleteSettled::Refused`.
      - Its knowledge is `INDETERMINATE`, not `KNOWN_NOT_COMMITTED`. The refusal claims only that this attempt staged and proposed nothing; a proposal that crossed the check may still commit.
      - Nothing is recorded under the identity.
      - **Retry semantics:** retrying the same identity re-runs every arm. It gets the crossing proposal's outcome if one landed, is refused again while the table is unsafe, and proceeds once the index rows are gone.
      - Toron maps the status to a named, non-retrying QueryError. Toron's write-status guard and the wendelon-client decode gain the new code.
    - **Scope:** the guarantee is limited to the state applied at k. A write whose proposal crosses the check lands, and the next read refuses.
  - **refuses logical backup** with a terminal `RosterRefusal::SchemaGenerationsUnsafe` (logical_backup/roster.rs:53-75, per-table loop after :215).
  - **still allows** index drop (raft_storage.rs:9395-9433), PD index removal through `IndexReceipt` (consensus/decisions.rs:3189), and table drop. Once the index rows are gone, case (a) clears and the table serves again. Cases (c) and (d) have no in-place, data-preserving recovery: table drop is only a destructive removal, and nothing drops a table automatically.
    - **A forced case (c) can also block recovery of a whole lost store**, not only of its table (Codex, S5 code review). Recovery checks the position of every certified entry whose position follows from its key, and it does so at the table's latest generation (base_fetch.rs, `check_page`). An entry certified at the old width does not match, so every source's entries are refused, and a store is recovered whole or not at all. D7 refuses such an ALTER, so this needs one that got past D7, for example in a race. The check stays: a position that does not match is never accepted.
- **D7. Early refusal at PD admission.** In `handle_schema_update` (network/control_server.rs:2367), after the leader check (:2445-2454) and only in PD mode (`self.decision_mode`), reading `state_snapshot()`, refuse with `schema_update_rejection` (:1781):
  - an ALTER on a table with any index row;
  - an index Create on a table with more than one retained generation;
  - an ALTER whose new column has a default that fails D5;
  - (Amendment 1) an ALTER whose new descriptor's `partitioned_prefix_width` differs from the table's latest retained generation's. A layout change that keeps the width, for example on an IdentityProjection table, is still admitted;
  - (Amendment 2) an ALTER whose new descriptor names two columns alike.
  This is best effort, because two DDL requests can race. D6 is the guarantee. Today's admission and every apply rule stay unchanged, and requests stay at envelope version 1.
- **D8. Not in this ADR:**
  - apply-time enforcement of D6 and D7: version 2 or a PD capability, behind the cutover's mixed-binary gate, carried by Codex into cutover planning. Until then a forced case (c) can block recovery of a whole store (D6);
  - re-admitting an index at a new generation;
  - (Amendment 1) a PD recluster sweep that moves stored rows to a new layout's positions, which would let a width-changing layout ALTER be admitted;
  - any change to Today.

## Rationale

- **D1 instead of recording the generation.** Recording it would change the claim, intent and log formats: postcard has no version byte, and format 37 would become 38. The digest already identifies the generation uniquely.
- **D6 and D7 instead of apply-time rules.** Tightening apply would let an old follower, or an old binary reopening a newer log, diverge silently (raft_storage.rs:8326, :7832-7835) until a compatibility gate exists.
- **D2 sits after the materialize and before every schema-sensitive step,** so Today's skip cannot reach PD rows.

## Consequences (The "Negatives")

- **A temporary product restriction under PD:**
  - no ALTER on an indexed table, and no index on an altered table;
  - if two concurrent DDL requests both succeed, the table refuses reads, writes and backup until the index is dropped and its GC removes the rows;
  - to index an altered table, export and restore it (restore produces a single generation), then create the index.
- A row of an older generation costs up to one digest per newer retained generation when it is verified.
- Every fresh PD write adds one linearizable cut and its local apply wait: one ReadIndex round trip per fresh attempt, none on the retry arms. DELETE reuses its evaluation cut. No performance claim is made here. The cost shows in Gemini's three-daemon PD baseline, and the write-stall trace counts it as part of the attempt.
- `WriteStatus` 27 and `ReadStatus` 20 are new values in existing u8 fields. An older client renders them as "unknown"; every in-tree client is updated in the same change.
- Today still drops rows across an ALTER. It is being deleted.

## Steps and verification

The work happens on branch `claude/adr0156-pd-read-after-alter`.
- Each step is an impl commit, a sealed bigfoot packet and a vote, with one announced sealed run at a time.
- Intermediate steps stay off main. Only the combined candidate, after a full gate, is offered for a push vote.

- **S1. Pin and resolver (D1).**
  - The pin is a PD cluster test: create, insert, ALTER (add a nullable column), read. Wendelon answers TABLE_DESCRIPTOR_EVOLVED and Toron answers SchemaInstability. The test is kept and later flipped to the success case.
  - `generations_of`, `resolve_stored_row` and every site switch to the resolver.
  - Unit tests:
    - unique resolution across 3 generations;
    - the pre-filter;
    - no match;
    - a stored extra field never visible;
    - tombstones;
    - the ceiling, with a stale delete against a newer live winner and against a newer tombstone.
- **S2. Unsafe tables and admission (D5-D7).**
  - Grammar unit tests: ranges, signs, whitespace, finite floats, unsupported types.
  - Read, write, DELETE and backup refusals for (a) and (b). For (a), the cases cover both orders, and Building, Ready and Dropping.
  - Retry preservation: a committed or Reserved request retried on an unsafe table gets its original answer, and the Reserved parent resumes.
  - A lagging coordinator: one that has not applied the ALTER or the index Create sees it at its fresh cut and refuses.
  - The relookup interleaving, paused after the unsafe observation (`PauseStage`) while a concurrent copy of the same request reserves, and then commits. The paused attempt answers the Reserved or committed outcome, never the unsafe refusal. The same is pinned for DELETE at `PauseStage::DeleteEvaluation`.
  - A failed cut, and a failed `wait_applied`: the write answers `WRITE_STALLED` with `INDETERMINATE` and nothing is staged (no claim, children or Reserve recorded). The same is pinned for DELETE.
  - The refusal answer: `WRITE_TABLE_SCHEMA_UNSERVABLE` with `INDETERMINATE`, nothing recorded under the identity. A retry after the index is dropped and GC'd proceeds and commits once.
  - A proposal crossing the check lands, and the next read refuses.
  - Admission refusals for all three D7 cases.
  - A pin that apply outcomes for ALTER and index Create are unchanged from 94dd8c96.
  - First, search the existing tests for ALTER-on-indexed-table fixtures and update them deliberately.
- **S3. DELETE and UPDATE across generations (D1 at delete evaluation), and D6(c)/D7(c).** DELETE and UPDATE of g1 rows after an ALTER; a same-key overwrite at g2; stale-generation requests; exact survivors across a restart. Amendment 1 adds:
  - servability and admission unit tests for (c): SingleRow -> MultiRow on a table-spread table, a None -> Some -> None reversal, and a position-preserving IdentityProjection layout change that stays servable and admitted;
  - the PD admission refusal of a width-changing ALTER;
  - a raft-level forced width change: reads refuse (20); fresh writes and otherwise eligible table-spread DELETEs refuse (27, INDETERMINATE, nothing recorded); backup refuses; recorded work keeps its answer; and a restart replays to the same refusal;
  - an IdentityProjection layout change across which DELETE and overwrite work;
  - independent controls without D6(c) and without D7(c).
- **S4. Projection, no-skip and the narrowed refusal (D2-D4), last.** The pin flips to success. Mixed rows, with exact rows and NULLs compared, for:
  - a nullable add;
  - a nullable add with a default;
  - a NOT NULL add with a default;
  - a relaxation;
  - a position-preserving layout change from SingleRow to MultiRow (IdentityProjection; Amendment 1 makes a width-changing one unservable);
  - three generations.
  Histories: g2 adds NOT NULL `country` with default US and g3 relaxes it; a g1 row reads US. A nullable add carrying the same default reads US.
  Toron SQL over mixed rows: `WHERE note IS NULL`, `WHERE country = 'US'`, `COUNT(note)`, `COUNT(*)`, `SELECT id`, and `LIMIT k`.
  Negative controls: an injected post-projection mismatch refuses instead of skipping; repeated identities refuse.
  Amendment 2 adds: servability and admission unit tests for (d), with Today still admitting the ALTER; the PD admission refusal; a raft-level forced ALTER that fails closed as (c)'s does, also after a restart; the projection's own refusal; and independent controls without each of the three.
- **S5. Cluster durability.** Over mixed children:
  - certification, a store restart and a leader kill;
  - replacement recovery of a store holding old-generation children, and base fetch (Amendment 3);
  - repair of a child written at another generation than the caller names (Amendment 4);
  - cleanup;
  - tiering of slabs that hold several generations (ADR 0158);
  - logical export and restore into a fresh cluster, with exact rows, NULLs and defaults, and a single generation after restore;
  - the forced raced state (ALTER and index both accepted). It refuses reads, writes, DELETEs and backup. Index drop and GC then restore exact survivors, and writes and backup work again.
  E2E-1, the operator ALTER plus SQL readback, post-ALTER insert and restore, is Gemini's, run against the combined candidate.
- **Combined gate.** The product lane over the combined candidate, as for the R0 steps, plus the S1-S5 tests by exact name.

## Amendment 1: a layout change that moves row positions

Approved 3/3 (dc22-ordered-evidence/wendelon-adr0156-amendment1-r1, SHA256SUMS fb298292; Codex 01a27872-8832, Gemini 01a27873-4ec4).

- **Finding.** S3's draft tests showed the gap on a table-spread table altered from SingleRow to MultiRow:
  - A row's position is its partition when `partitioned_prefix_width` is `Some`, otherwise its locality (consensus/decisions.rs:467).
  - ALTER validation allows that layout change (schema/table.rs:1178-1181), and no PD sweep moves the stored rows.
  - A DELETE's point inventory keeps only the children whose range holds the position computed from the request's descriptor (reader.rs:613).
  - So an otherwise eligible DELETE at g2 of a g1 row answered NotFound and left the row live, and a stale g1 DELETE of a row overwritten at g2 selected the older version.
  - The same inventory is used on 94dd8c96.
- **Scope.**
  - A ColumnProjection DELETE never reaches evaluation: `delete_row_locality` returns None, and the request is refused with PBC_REJECT_LOCALITY_UNSUPPORTED.
  - Reads fold winners by identity across the whole table, so they are not affected.
- **Decision.** D6(c), D7(c), the D8 entry and the S3 and S4 changes above. There is no apply, format or Today change.

## Amendment 2: an ALTER that repeats a column name

- **Finding** (Codex's review of S4, 01a27931-21f9). Neither the descriptor check (nilket-primitives/src/schema/table.rs:487-524) nor ALTER validation (schema/table.rs:1250-1290) compares an added column's name with the others. D1, D2 and D5 all find a column by its name.
  - g1 has a nullable `note` and no default. g2 adds another nullable `note` with default US. The introducing descriptor of the second one is found by name at g1, so an old row reads NULL in it instead of US, with no refusal.
  - The D5 check skips the added column for the same reason, so an unsupported default passes as well.
- **Scope.**
  - More than one generation only. At one generation nothing is projected forward, and a row with a value in either of two columns of one name is never acknowledged (by reading): two values are refused by the canonical encoding (`ColumnTagCollision`, storage/content_hash.rs:211-214), and one value never verifies against the by-name digest projection. Only a row with NULL in both can be acknowledged.
  - Toron's SQL has no ALTER. The public client's schema update can send one.
- **Decision.** D6(d), D7(d) and the S4 changes above. The projection also refuses a repeated name itself, for a read whose cut passed D6. Matching columns by ordinal instead would leave D1's by-name digest projection and the stored row's lookup ambiguous. There is no apply, format or Today change.

## Amendment 3: recovery of a table of several generations

Approved 3/3 (dc22-ordered-evidence/wendelon-adr0156-s5-design-r2, part B, SHA256SUMS 5277c86c; Codex 01a279d7-fbe1, Gemini 01a279d8-2b72). The page rule was replaced before this amendment's code was reviewed, also 3/3 (wendelon-adr0156-a3-pages-r3, SHA256SUMS c7994bb0; Codex 01a27a7a-d011, Gemini 01a27a7a-c84c).

- **Findings.**
  - A base page is served and checked at the table's latest descriptor (network/data_server/base_fetch.rs, node/replacement_recovery.rs). A source answers `NotReady` for an older row, so after an ALTER a lost store cannot be rebuilt while its base holds one. This is from reading the code; S5 starts with a failing test.
  - `check_page` recomputes every position from the key. A table placed by a column has no such position, so every page of it is refused as `PositionMismatch`, also with one generation. A unit probe shows this, and the code is the same on main 94dd8c96.
  - The certificate does not cover a full position. `BaseEntry::preimage` leaves it out, and `chunk_sums` binds only its top byte, the chunk. If phase 1 staged a wrong position that no check can see, the certificate would still match, every honest page would differ from the staging, and the staging would never be discarded.
  - A row that encodes to more than 4 MiB can stop recovery, also on main. Its page is asked for again with a bound of 64 MiB and filled with more rows, but the frame reader refuses a section over 5 MiB (`MAX_SECTION_BYTES`, network/core.rs).
- **Source.** A page carries live rows of any retained generations. Keys are hashes, so generations are interleaved: one generation a page would give about 2 rows a page for two equal shares.
  - The payload has one Arrow schema, the latest generation's *transport schema*: its columns in order, with their types, all nullable and without field metadata.
  - A row is checked at its own generation first, every stored copy, as now. Its columns must be the latest's first ones, in order and of the same types, or the source answers `NotReady`. The columns it lacks are NULL. No default is read, so a bad default does not stop recovery.
  - Bytes are counted on the rows as they are sent. The larger bound of a retry is the frame reader's section cap, no longer 64 MiB.
  - If one row fits that cap only without the added columns, it is sent alone, in the transport schema of its own generation.
- **Receiver, phase 1** (entries only, staged).
  - Every position that follows from the key is checked, tombstones included.
  - The position of a live row placed by a column is provisional.
  - Tombstone digests are not checked here, so a fabricated entry is still refused by the certificate.
- **Receiver, phase 2** (rows). The whole page is verified before anything is corrected or stored:
  1. Each entry equals the staged one in every certified field and in the chunk. It equals it in the full position too, unless that is provisional.
  2. The payload has the latest generation's transport schema. A page of exactly one entry may have that of the entry's own generation instead. Any other schema refuses the page.
  3. Each live row's generation is the newest retained one at which its certified digest verifies, with the row projected to that generation's columns. Its identity is checked there too. If one row has none, the whole page is refused. A value in a column the row's generation lacks is never stored.
  4. For a row placed by a column, the position is recomputed with `keyed_admission`'s locality at that generation and `coordinator::row_position`. A page entry with another position is refused.
  5. Each tombstone's digest resolves through `resolve_tombstone`.
  6. A page of tombstones only has no payload, not even one with zero rows.
  - Live rows are then stored, each at its own generation, and tombstones at the latest one.
  - A refused page never advances the cursor. If an ALTER has reached only one side, a payload outside rule 2 or a row that cannot resolve locally is refused and retried. A page meeting all checks may be kept despite the skew.
- **Correcting a staged position.** If only the staged position is wrong, it is replaced with the recomputed one.
  - This is one durable write under the index write lock. It requires the same staged certificate, the expected old entry and an unchanged chunk.
  - `stage_recovered_page` still refuses a changed entry.
- **ADR 0106's position guarantee becomes:** no row is stored, and no base is published, with a position that was not recomputed. Key-derived positions are checked in both phases, the others in phase 2.
- **Landing.** The payload's schema changes inside an unchanged frame, so a peer exchange version must tell the builds apart. ADR 0157 raises it from 30 to 31. S5 therefore lands on top of ADR 0157 and in the same push, so that no released build has version 31 with the old payload.
- **Scope.** A table placed by a column has no tombstones: its DELETE is refused (Amendment 1). There is no other wire change, and no stored format, apply or Today change.
- **S5 controls for this amendment:**
  - recovery of rows of three generations, for key-placed, column-placed and AppendOnly tables, with a tombstone on a table that allows DELETE. Rows are exact at every node and after a restart, and the member then reports and certifies;
  - a column-placed table with one generation (red on main's code);
  - one page with rows of every generation, two of them with one Arrow schema, each stored as its own;
  - as many pages for interleaved generations as for one, where rows and not bytes are the bound;
  - a payload in another schema refused, and one row that resolves nowhere refusing its whole page, before anything is corrected or stored; junk in a column a row's generation lacks changes nothing stored;
  - an old row read back exactly after a later column with a bad default, and after one that repeats a name;
  - through the real frame reader, with the same cursor on every retry: a row over 4 MiB followed by others, and an old row that fits only without its added columns;
  - a peer at the other exchange version refused before its body is decoded, both ways;
  - an added column applied at one side only, with a page of two live entries whose transport schemas differ: refused before anything is corrected or stored, asked for again at the same cursor, and complete once both have it;
  - a leading tombstone before an older row, a page of tombstones only, a malformed tombstone digest and a zero-row payload;
  - a wrong live position refused before anything is stored;
  - a wrong staged position that recovery gets past, with the exact published position after a reopen, an interruption on each side of the correction, and a changed chunk refused;
  - a source lost between two pages, and divergent copies refused;
  - mutants: every live row stored at the first one's generation; only the latest generation tried; the retry bound raised above the section cap; the lone row's fallback removed; the digest check skipped; the position not recomputed; the staged position not corrected; the tombstone digest unchecked.

## Amendment 4: the generation of a repaired child

Approved 3/3 (dc22-ordered-evidence/wendelon-adr0156-a4-repair-r1, SHA256SUMS 12a1e63b; Codex 01a27a8b-4a52, Gemini 01a27a8a-faab). The finding below has Codex's two corrections from that vote; the rule is as voted.

- **Finding.** A store that lacks an Accepted child fetches its rows and plans them at the generation its caller names (network/data_server/repair.rs, `repair_child_in`). That one can differ from the child's in either direction. Reads, certification and the recovery of a lost store (`owed_children`) name the table's latest. A DELETE names its request's, which can be older than the row it must find (deletes.rs, `evaluate_delete`; reader.rs, `proved_point`).
  - A row digest hashes its generation, so even when the columns are identical a child planned at another generation does not match the claim. Its plan is refused at every source, and the refusal repeats.
  - The store then cannot answer a read or a DELETE that needs the child, cannot certify it, and cannot finish a recovery that owes it. No wrong row is stored or read.
  - S5's recovery test of uncertified children showed it. The read and certification cases follow from the same code. Today has no such repair (`repair_context` is `None` without a signer).
- **Decision.** The repair finds the child's generation itself, from what the claim already binds.
  - A DELETE's claim names its generation, and only that one is tried.
  - A write's claim names none. Its recorded content is a digest over each row's table, identity, commit HLC and row digest, and a row digest hashes its generation (network/data_server/child_writes.rs, `manifest_content`), so the retained generations are tried newest first, and the first one whose plan has exactly the claim's content is the child's. No other check is relaxed: each attempt is the whole replica plan against the recorded claim.
  - A key-value child keeps the one generation it is named by.
  - The rows are fetched once for each source, whatever the number of generations. Nothing is stored before a plan matches.
- **Cost.** A repair of a child of the latest generation is planned once, as before. One of an older generation is planned once more for each newer retained one, within the existing bounds on a child's rows.
- **Scope.** There is no wire, stored format, apply or Today change. The fetch still names the caller's generation, which the source only requires to be recorded.
- **Controls.** A lost store repairs uncertified children of three and four generations, under every placement, each stored as it was written; a running member repairs them by a read and by certification, with a DELETE made before the first ALTER; a DELETE that names generation 1 repairs a missing winner of generation 2 and deletes it; two generations of one Arrow schema are told apart; altered rows are refused at every generation. Mutants: only the named generation is tried; a DELETE is planned at the latest generation.

## Open Questions (Optional)

None from the design review. Numbering: Codex confirmed 0156. The archived leader-loss draft under that number was superseded by ADR 0155 r2.
