# ADR 0772 — Refuse SQL wildcard options

Draft 1 for review, 2026-12-29. Provisional number. ADR 0771 part 1, L0a. Base `1a479e27ac915bc964ad98ed2656e0c1d82bfb64`.

## Decision

Toron's shared SQL planner must refuse a wildcard that requests a transformation it cannot perform. A request for `SELECT * EXCLUDE (secret) FROM t` can currently return the very column the caller excluded. The same omission can change the rows returned by a write. Reject the statement during planning, before any execution. This intentional change applies to embedded SQL, the server and Rune's `ctx.sql` where that entry accepts the statement kind.

Plain stars keep their current plan and restrictions. There is no wildcard expansion, schema lookup, parser change, new IR node, wire change or write support for the embedded engine.

## Evidence at the base

Toron uses sqlparser 0.62.0. Its `GenericDialect` admits ILIKE, EXCLUDE, EXCEPT, REPLACE and RENAME after the star. The parser stores them on `WildcardAdditionalOptions` (`src/parser/mod.rs` 18589–18635, `src/ast/query.rs` 928–949). The separate `Select.exclude` check in Toron's `sql_planner.rs` 3708–3710 does not see them. ADR 0771 records the observed EXCLUDE result. The other cases below are source findings to reproduce in tests.

| Entry in sql_planner.rs | Where the options disappear | Required action |
|---|---|---|
| `lower_select` 4120–4136 | The lone star returns its input with the existing DISTINCT handling. | Check the options before the scalar-subquery fence and return. Keep both the fence and DISTINCT handling. |
| `lower_returning_projection` 2600–2614 | The lone star becomes `ReturningProjection::Star`. Callers are at 2364, 2477 and 2583. | Check before constructing Star. Exercise INSERT SELECT, UPDATE and DELETE through the planner only. |
| `validate_exists_projection` 11486–11494 | Each star is accepted without inspection. Predicate and projected EXISTS call this validator at 5884 and 6972. | Check every star in the projection, including after another item. Keep both callers on this validator. |

## Implementation contract

1. Add one private `require_plain_wildcard` taking a borrowed `WildcardAdditionalOptions` and returning `Result<(), FrontendError>`. Destructure it exhaustively, with no rest pattern. Ignore only `wildcard_token`, whose span varies. Require `opt_ilike`, `opt_exclude`, `opt_except`, `opt_replace`, `opt_rename` and `opt_alias` all absent. A new field in a later parser must force a decision at compile time. Do not compare rendered SQL or rely on a default token.
2. For any present option, return the existing `unsupported` error with message `wildcard options are not supported`. Do not evaluate a REPLACE expression. In the two lone-star branches bind the options by borrowing the single slice item and propagate the check with `?`. In the EXISTS item match propagate the same check. Preserve every previously rejected shape, including qualified and mixed SELECT and RETURNING lists. A shape already refused before reaching these branches may retain its earlier error. Function arguments such as `COUNT(*)`, set difference and the separate select-level EXCLUDE check are untouched.
3. Update the SELECT architecture assertion at line 75 to require the single-item branch, its fallible check before success, and the existing scalar-subquery protection. Keep the projection-loop rejection and no-rest guard. Add a check for the validator's fallible wildcard arm. Strengthen the RETURNING guard at lines 96–118 to require the check before Star in that branch, keeping its vocabulary and rejection checks. Match within each body so an unrelated later rejection cannot satisfy the guard.

## Exact files

The plan commit contains only `plans/product/adr/0772_refuse_sql_wildcard_options.md`. The implementation commit contains exactly these paths, including tests.

- `nilket/crates/toron-core/src/sql_planner.rs`
- `nilket/crates/toron/tests/architecture/sql_planner_surface.rs`
- `nilket/crates/toron/tests/architecture/storage_wendelon_boundary/returning.rs`

The ADR 176 dirty-path check already covers these paths. L0b waits for L0a to land because both touch the planner.

## Proof

Write the planner regressions first. Record the pre-fix result and which successful plans lost options. Use `GenericDialect` to establish that each negative SQL fixture parses, then assert the typed `FrontendError::Unsupported` and the exact message. A syntax error or an unrelated refusal cannot pass.

- For each of `EXCLUDE (k)`, `EXCEPT (k)`, `REPLACE (1 AS k)`, `RENAME k AS other_k` and `ILIKE 'k%'`, put the suffix after the star in each template below. Use an otherwise supported plain-star twin. Run query relations through both `plan` and `plan_relation`. Use `plan` for DML.
  - `SELECT * FROM dim`
  - `DELETE FROM dim WHERE k = 1 RETURNING *`
  - `SELECT * FROM fact WHERE EXISTS (SELECT * FROM dim WHERE dim.k = fact.k)` (inner star)
  - `SELECT EXISTS (SELECT * FROM dim WHERE dim.k = fact.k) AS present FROM fact`
- Cover EXCLUDE also in DISTINCT, a nested SELECT, NOT EXISTS, a later star in an EXISTS list, UPDATE RETURNING and INSERT SELECT RETURNING. Test combined options and construct an AST with only `opt_alias` set, since this dialect does not enable the alias switch. Confirm the empty options case with a real star at a nonzero source offset.
- Positive controls check the ordinary scan, DISTINCT, Star returning, EXISTS and COUNT(*) plan shapes. Retain the mixed and qualified diagnostics and the rejection of a bare star that would expose pulled-up scalar columns. Check that EXCEPT used as a supported set operation still plans.

After review and file clearance run the following from `nilket/`, serially with the team's build slot. Record the exact base, diff digest, commands, results and failures in the review receipt.

```sh
cargo test --locked -p toron-core --lib adr0772
cargo test --locked -p toron-core --lib sql_planner
cargo test --locked -p toron --test architecture_test
cargo test --locked -p toron --test exists_decorrelation_test --test insert_test --test update_test --test delete_test --test rune_relation_handles_test
cargo fmt -p toron-core -p toron -- --check
git diff --check
```

Accept only with the option regressions, supported controls and existing guards green. Recheck after rebasing on the landing base. This plan authorizes no push.
