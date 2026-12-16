# ADR 0158. A slab no single descriptor describes is tiered without statistics

## Status

Proposed, on main 94dd8c9624e3b9f7e1a7b24383e9446121d34a4b. Amends ADR 0039, decisions 4 and 26. Applies to every decision mode.

## Context

A store has one active slab. Rows of every table of the tenant go into it, and so do tombstones. ADR 0039 makes a statistics block mandatory for a typed slab, and `build_tiered_column_stats_block` (`src/storage/manager/stats_facts.rs`) builds one only if a single descriptor matches every record. Any other typed slab is an error. The sweeper logs it and tries again at the next scan, so the slab never leaves local disk.

Probes on 681e7cf8, where this code is the same as on main (packet `wendelon-adr0156-s5-design-r2`, SHA256SUMS 5277c86c554d7be45d873ff19294825942b7d3e1e18d97f2ad661e4e85cbcc09):

| Sealed slab | Result |
|---|---|
| Rows of one table | offloaded by all three members |
| Rows of one table and a DELETE of one of them | not offloaded by any member in 15 s, builder refuses |
| Rows of two tables | not offloaded by any member in 15 s, builder refuses |
| Rows of two generations of one table | builder refuses |
| Rows that match two generations of one table | builder refuses |

The first three ran in a three-member ParentDecisions cluster with ordinary writes and deletes. The last two ran against the builder alone.

Today uses the same builder and has the same defect. Control 1's Today test, run with main's builder, never offloads a slab with a row and a delete.

No data is lost. The slab stays readable from local disk, which is never reclaimed.

## Decision

**D1. The rule.** Every record is read, to the end of the slab. A live row is checked against all of the tenant's published descriptors. Then, in this order:

1. No live row matches a descriptor: no statistics, as before. Legacy KV slabs and slabs of tombstones only end here. So does a slab whose live rows are all unknown, so this verdict does not prove which of them it is. A tenant with no published descriptor gets this verdict before any record is read, also as before.
2. A record is unknown: the build is refused, as before. Unknown means a record that does not decode, a live row that matches no descriptor, or a tombstone whose stored table id is absent or names no published table.
3. Exactly one descriptor matches every live row and there is no tombstone: statistics, as before (`SLAB_ENVELOPE_FORMAT_VERSION_WITH_STATS`, 4).
4. Otherwise the slab is tiered without statistics (`SLAB_ENVELOPE_FORMAT_VERSION`, 3). It holds rows of several tables or generations, rows that several descriptors match, or tombstones beside live rows.

A record of another tenant, and a stored table id that cannot be read, stay hard errors. The verdict does not depend on the order of the records.

**D2. Tombstones.** A tombstone is a record of the table its stored id names. It matches no generation and never selects a descriptor.

**D3. Nothing else changes.** No format, pointer field or reader changes. Objects already tiered are not rewritten.

## Rationale

- The refusal protects against attributing statistics to the wrong table. An object without a block attributes nothing.
- Readers already handle a missing block. Pruning scans the slab, the aggregate shortcut declines, and the optimizer facts are withheld.
- Statistics over the live rows are not kept beside a tombstone. Skipping a slab that holds a tombstone has not been shown to be safe.
- One slab per table, or one block per table in a slab, would keep the statistics. Either is a larger change to the write path or to the format.

## Consequences

- Such a slab is never pruned, and its rows give no aggregate shortcut.
- Optimizer facts are withheld for **every** table of the tenant while one such object exists. A missing block is seen before its table is known (`load_tiered_optimizer_stats_contributor`).
  - For a PrimaryKey table this is no loss. Any row of the tenant in a local slab already withholds its facts (`has_uncovered_local_rows_for_descriptor`), so a slab that could not be offloaded withheld them for good.
  - For an AppendOnly or AppendOnlyContentHash table it is new. A sealed local slab withholds its facts only if it holds the table's rows or names no table.
- Once no descriptor describes the rows read so far, each row is checked against the descriptors until one matches. The one that matched the previous row is tried first.

## Not decided here

- **Retired descriptors and provisional objects.** `descriptors_for_tenant` lists neither, so their rows are unknown. A DROP unbinds the table's name first, and its descriptors stay listed until the drop is settled and they are retired. A slab that mixes them with rows of a published table is still refused.
- Statistics for mixed slabs.
- **Facts across generations.** A statistics block is decrypted under the asking table's schema generation, so an object of another table at another generation already withholds a table's optimizer facts. This ADR does not change that.

## Controls

1. **Offload, red before the change,** in each mode: a slab with rows and a delete, and one with rows of two tables. The local file goes. Reads are exact from the objects, a tombstone in one object hides an older row in another, and the same holds after a restart.
   - **ParentDecisions,** three members: every member offloads. Whole-table reads, and reads with a predicate on the key and on another column, at every member. A ParentDecisions store serves no aggregate request, so COUNT is not a separate path there.
   - **Today,** one node: COUNT with and without a predicate, and reads by key.
2. **Builder:** for each case of D1, whether there is a block, with the envelope version that says the same. Rows of two generations, of one schema in two generations, of two tables, and a tombstone beside rows give version 3. A homogeneous slab of the older generation, and an AppendOnly one after a schema-changing ADD, keep version 4. The pointers of controls 1 and 6 have all three statistics fields or none.
3. **Refusals, in both record orders:** a legacy row beside typed rows (`typed_table_stats_are_mandatory_when_any_row_matches_descriptor`), and an unknown or undecodable third row after two valid rows of different tables or generations.
4. **Unchanged:** legacy KV and tombstone-only slabs stay at version 3, without statistics.
5. **Optimizer:** the facts of another table of the tenant, before a mixed slab exists, while it is local and once it is an object, for a PrimaryKey and an AppendOnly table.
6. **Rewrap** of a mixed object keeps its rows readable, and the object and its pointer stay without statistics.
7. **Mutants:** rule 4 given to a slab with an unknown row; a tombstone ignored, so that statistics are kept; a tombstone of an unpublished table accepted; the scan stopped at the first row that no common descriptor matches; a row that only a descriptor outside the common ones matches counted as unknown.
