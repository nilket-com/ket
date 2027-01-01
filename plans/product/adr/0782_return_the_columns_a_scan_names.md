# ADR 0782 — Return the columns a scan names

Draft 3 for review, 2026-12-31. Provisional number. ADR 0771 part 1. Lands before 0775. Source inspected at `d4ab3fa560697ded86ffd860d1fafc602bb4be3c`.

## Problem

`LogicalPlan::Scan` and `LogicalPlan::ScanNamed` carry `projection: Option<Vec<String>>`. The binder resolves the names (`binder.rs:1126`, `1152`) and then loses them: `optimize_for_required` rebuilds the scan with `projection: _` and the columns the nodes above ask for, or all columns when nothing asks. Tables of `information_schema` do keep it.

A plan with such a scan at the root, or below Filter, Take or Distinct, returns every column. Two shapes give wrong rows without an error: Distinct over one named column compares whole rows, and Union over `[a, b]` and `[b, a]` pairs columns by the table's order. A filter can also read a column which the scan left out, though the outer-join pass already treats the scan as narrowed (`outer_join_demotion.rs:1509`).

The SQL planner is not affected: it writes `projection: None` and a Project. Plans built by hand are, and these are what embedded callers write.

## Decision

The binder binds a scan with named columns as a Project over the same scan without them. The existing pass then reads only the needed columns from storage. Order, repeated columns and an empty list work as they do for Project.

- `ScanNamed` keeps the scope of its table, so a name above may still be qualified. `Scan` keeps an unqualified scope.
- An unknown name is still `UnknownColumn`.
- `scan_plan` and `join_order_sources_for_scan` lose their projection argument, which nothing passes any more.
- `ExecutionPlan`, the wire format, storage and scans of `information_schema` do not change. A plan with `projection: None` binds as before, so no SQL plan changes and no timing is owed.
- A Filter directly above such a scan now meets a Project, so its predicate no longer reaches storage: the rows are right, but all rows are read, and the estimates from distinct counts and ranges do not apply. A caller who wants the filter in storage writes Project over Filter over a scan without names, as the SQL planner does. Passing a filter through a Project of plain columns would be its own change.

Keeping the list in `optimize_for_required` was considered. That pass works on a set of ordinals, so order and repetition would still be lost.

## Files

`nilket/crates/toron-core/src/binder.rs`, `binder/scan_columns.rs` (new; the root file is at its size limit), `binder/join_order.rs`, `binder/tests.rs`.

Two architecture checks look for the text `scan_plan(binding.clone(), None)` in `bind_update`: `adr070_update_without_where_scan_uses_no_append_identity` and `adr063_update_source_scan_does_not_request_append_identity`. They follow the removed argument and look for `scan_plan(binding.clone())`. What they guard, that an update asks for no append identity, is asserted by their other lines, which stay. `architecture/binder_decomposition.rs` lists the binder's files, so the new one is added to its two lists.

## Accept when

1. For both kinds of scan, each of these gives the names and rows of the same plan written with Project: at the root, reordered, repeated, no column (the row count stays), below Take, below Filter, a filter column dropped above, below Distinct, and a Union of two orders. The test fails on the base.
2. A qualified name works above `ScanNamed`; an unknown column is refused; a column the scan left out cannot be used above it.
3. The nilket lane passes with no test changed other than the two lines and two list entries above.
