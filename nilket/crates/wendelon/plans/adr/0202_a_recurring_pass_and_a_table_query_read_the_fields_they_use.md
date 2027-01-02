# ADR 0202: a recurring pass and a table query read the fields they use, and do not copy the applied state

## Status
Plan, second version, for a vote. Cures DC-375. Read on main f3ae4b64; nothing built. Version 1 named seven passes; Fable and Gemini found the rest.

## Context
`WendelonStateMachine::state_snapshot` clones the whole applied state under its read guard. Under ParentDecisions the state holds a record for every write of
the decision window, so the copy grows with the writes. Measured on 2026-12-25 (register, DC-375): about 0.5 ms for each 1,000 records, 7 ms at 12,900;
a one-row INSERT went from 18 to 29 ms in 300 s with the copies, and from 19 to 21 ms when four passes read only what they use (12,787 against 14,598 writes).
By arithmetic only: 50 writes a second for an hour are some 200,000 records, a copy of about 100 ms.

Each node makes about 38 such copies a second at rest. Read today, who makes them and what each uses:

| pass | how often | uses |
|---|---|---|
| the epoch reconciler, control_server.rs `reconcile_pending_epoch_locked` | 50 ms | the newest key of `epoch_history`; the rest only when that is ahead of the visible epoch |
| the tenant policy cache, tenant_policy.rs `sync_tenant_policy_cache_once` | 100 ms | `last_applied_log_id` and five fields of each tenant |
| the gauge of deferred drops, observation.rs `refresh_table_drop_l2_deferral_gauge` | 200 ms | `table_drop_reclaim_debts` |
| the drop pass of the leader, data_server.rs `reconcile_drop_reclaim_once` | 200 ms | `table_drop_fences`, `table_drop_outcomes`, `table_drop_reclaim_debts` |
| the migration sweeper, data_server.rs: `pending_owned_migrations`, `reclaim_tombstoned_ranges_once`, `reclaim_mvcc_retention_once` | 5 s, three copies | `migrations`; `tombstones` and the two catalogs; `table_lifecycle` and the two catalogs |
| the tiering sweeper, where there is an object store, storage/sweeper.rs: `sm_tier_pointers`, `rewrite_tiered_slabs_for_retention_once`, `rewrite_one_tiered_slab_for_retention` (each slab), `reclaim_tombstoned_ranges_once`, `secondary_index_catalogs` | 5 s, or each slab | `tiered_slabs` and `incarnations`; `table_lifecycle`; that and `table_schemas`; `tombstones` and the two catalogs; the two catalogs |
| the certified cleanup and compaction steps, cleanup.rs 206 and 464 | maintenance | the two catalogs |
| the certification, certification.rs `build_candidate` | each generation | `table_lifecycle` |
| the index pass and the compaction tick, node.rs | by their own clocks | the two catalogs; the index pass also asks `decisions` for two receipts of each index |

"The two catalogs" are `table_schemas` and `secondary_indexes`.

**And every table query copies it once** (reader.rs `parent_decisions_table_query`, line 1544), to learn two numbers: the table's retention policy, which is refused
if set, and the floor of the current certificate. The register did not name it; read today, not measured.

**All callers outside tests: 72 calls** (E/claude-dc375-plan/plan-2/callers.txt, by callers.py). Besides those above:

| class | where | here |
|---|---|---|
| once at a start, or at a replacement's start | node.rs `construct`, `seed_default_tenant_kek_if_missing`; control_only_node.rs `hand_over`; raft_server.rs `confirm_replacement_replay` | stays |
| once for a control request or an operator's act | control_server.rs, but for the reconciler; node.rs `rotate_tenant_kek`, `create_tenant`, `remove_member_for_replacement` | stays |
| once for a subscription, or for a stream of finalizations | streaming.rs `handle_cdc_subscribe_stream`; data_server.rs `cdc_*`, `stream_finalization` | stays; under ParentDecisions both are to be refused streams (contract of the switch) |
| Today's requests | write_replication.rs `handle_table_replicate` (refuses at its head in this mode), `readmit_after_lease_gate_wait`; data_server.rs `table_write_answering` (this mode leaves at its head for the coordinator), `write_table_bifurcated`, `table_delete`, `read`, the two `prepare_*query*` and the aggregate | stays, goes with Today |
| a migration, a slice of drop reclaim | data_server.rs `try_migrate_point_read`, `pull_migration_range`, `run_drop_reclaim_slice`; descriptor_migration.rs `handle_migrate` | stays; whether a resize uses the first two is asked under DC-274 |

## Decision
1. Each pass of the first table takes what it uses in ONE `read_state` call, so its fields are of one applied state as today. Where a pass is made of several
   steps with a copy each (the two sweepers), each step keeps its own read, as today.
2. The epoch reconciler asks first for the newest epoch. Only when that is ahead of the visible one does it take a copy, as today: that
   happens when the membership changes, not twenty times a second. Nothing of the first read is carried over but the decision to go on; the newest epoch, the next
   and the previous one are taken again from the copy. Where there is none, it goes on as today, which needs no copy.
3. The closure only copies out: no hashing, no walk over `decisions` beyond the two look-ups for each index, for a Raft apply waits as long as it runs. Everything
   that waits, computes or writes happens after it. `read_state` already ends the poll once at its release (ADR 0170, 0178), so a waiting apply goes first.
4. The table query of ParentDecisions takes its two values in one `read_state` call, at the same place.
5. `state_snapshot` stays for starts, for control requests and for the paths of Today. Its comment says what it costs and that neither a recurring pass nor a table query
   of ParentDecisions may call it. An architecture test holds the list of its callers.

## Algebra
No fold and no order changes. Each pass is a function of the applied state through a projection; decision 1 takes the projection before the copy and not after it,
over the same state, so the pass sees the same value. The reconciler's second read may see a later state; that gives what its next tick would have given.

## Consequences
- The cost of these passes no longer grows with the writes, but with epochs, tenants, drops and tables.
- The read guard is held for less time; nothing holds it for longer.
- Another recurring pass can bring the copy back. Verification 1 and 3 are there for that.
- Other requests that call `state_snapshot` keep their cost (CTAS, control requests, a change data feed). Each is its own question; not here.

## Verification
RED first:
1. **No copies by the passes.** A counter of whole-state copies for each state machine, in test builds. A ParentDecisions cluster that has formed, with a table, an index
   and a certificate, makes none in 11 s, two rounds of the slowest pass, on the leader and on a follower. Today: about 38 a second. The test first shows that the
   counter counts, by one `state_snapshot` call. The tiering sweeper's steps are run once by hand, with a test object store.
2. **A table query copies nothing:** the same counter over one SELECT of one row, asked of the leader and of a follower, in a table with a certificate. None. Today: one.
3. **The list of callers,** an architecture test: every `state_snapshot(` outside test code, by file and function, against a list; a made-up caller is found, and a
   caller in the list that is gone is told too. Red today, for the passes and the query are not in the list.
GREEN beside it:
4. The first counter under writes: 200 committed writes, and no copy by any pass or write.
5. The passes still do their work: the existing tests of the epoch history, the tenant policy cache (ADR 0129's "later applied state" included), prepared drops that are
   rolled forward, the deferral gauge, index receipts, retention and both sweepers. I name them by their exact ids in the SOURCE packet, and add one where a pass has none.
6. Mutations, each to be caught: the reconciler never goes on to the copy; the policy cache takes `last_applied_log_id` in a second read; the drop pass leaves the
   outcomes out; the query does not refuse a table with a retention floor.
7. Measured, no verdict, told at the SOURCE: one-row INSERTs for 300 s in release build, before and after; then one-row SELECTs by key; the number of decision records
   at both, for the claim is about growth.

## Open questions
- None that holds the code. What a control request costs in a large state is not measured; none is frequent.

Files: consensus/raft_storage.rs (comment, counter), network/control_server.rs, network/data_server.rs, and its certification.rs, cleanup.rs, observation.rs, reader.rs,
tenant_policy.rs; storage/sweeper.rs; node.rs; tests/architecture_test.rs; tests.
No wire, no stored form, no new setting.
