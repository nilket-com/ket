# ADR 0201 - A query that names its keys proves only their rows

## Status
Plan. It answers DC-389 in two parts: reads by key, and the limit of 65,536. It extends the point inventory of ADR 0699 (S4b) from a
DELETE's evaluation to a table query, and corrects a limit that ADR 0181 took for 2^20. Names are of main ff0bb061, under
`nilket/crates/wendelon/src`.

## Context
Under ParentDecisions a table query proves its answer before it runs (`proved_winners`, network/data_server/reader.rs):
1. it lists every accepted child of the table at the cut K;
2. it reads each child's manifest from the local index and checks it;
3. it adds the certified base;
4. it finds the stored copies of EVERY key's newest version, and reads and checks them;
5. then it runs the query over the proved rows. The filter is applied here.

So `SELECT n FROM t WHERE id = 3` and `UPDATE ... WHERE id = 3` prove the whole table and throw it away.

**Measured** (one uncounted run, release, three nodes on bigfoot, limit of step 1 lifted for it; `SELECT` of one row by its key):

| rows in the table | whole statement |
|---|---|
| 65,541 | 1.28 s |
| 131,077 | 2.57 s |
| 196,613 | 3.82 s |
| 262,149 | 5.11 s |

UPDATE of one row and COUNT(*) take the same. At 262,149 rows: step 1 0.15 ms, step 2 0.30 s, step 3 0.08 ms, step 4 2.96 s, and 1.84 s outside
the proof.

**And above 65,536 versions the query is refused** (`ReadRefusal::Budget`, status 11). Step 1 takes `budget.max_rows` as a total. But that is
the server's default, and ADR 541 says that a default caps no total: every other place asks `caller_totals` first, this one does not. It
counts versions, not rows: one row after 3,000 UPDATEs had 3,000 children, so by the code 65,536 updates of one row end there too.

**The point read exists.** `proved_point` evaluates a DELETE for one key: only children whose range covers the key's position, only
the versions of this key, `base_entry` for this key, the same proof of the winner.

## Decision
1. **The keys a query names.** From `Program::conjunctive_column_predicates`: the primary key column stands under `=` or `IN` with literals.
   Every row for which the program is true then has one of these keys. Several such terms are intersected. The identity is made from a
   batch of the literals by `table_row_identities`, which derives it as admission does, not by a second encoding. (A table has exactly one key
   column, and it is never NULL: `validate_primary_key`.)
2. **Only where a literal means exactly one key:** integer columns with a literal inside the column's type, and Utf8 and LargeUtf8 with a
   string literal. At most 64 keys. Everything else takes today's path: another type, a literal out of range, a cast, OR, no primary key,
   more keys.
3. **The position.** Under `TableSpreadProjection` and `IdentityProjection` the place follows the key alone. Then step 1 lists, as
   `proved_point` does, only children whose range covers the position of a named key. Under `ColumnProjection` a row's place can change
   with its columns, so there step 1 stays complete.
4. **Steps 2 to 4 for the named keys only:** manifests are checked whole as today, but only versions of named keys become winners; the
   base is asked with `base_entry`; only their copies are read. Repair, generations, the retention floor, the checks of the cut and the
   second proof of ADR 0181 are the same code.
5. **Step 5 is unchanged.** The filter still runs over the proved rows. So a key too many costs time and no correctness; only a key
   left out would be a fault, and decision 1 excludes it.
6. **The limit.** `max_versions` is the caller's `max_rows` only if `caller_totals`; otherwise `CHECKPOINT_MAX_VERSIONS`, 2^20, as
   `proved_point` and ADR 0181 have it. For a query by key it counts only the children listed in step 1.

## Algebra
Let V(K) be the accepted versions at K with order HLC, and w(k) the newest version of key k. The answer is filter({w(k) : k in keys(V)}).
If the filter is true only for rows with a key in N, then filter({w(k) : k in keys(V)}) = filter({w(k) : k in N}), since w(k) depends only on versions of k.
Every version of k lies in a child whose range covers the position of k (admission puts it there), so the children covering the positions of N hold all
of them. Absence is then shown as before: a complete inventory for k without a version of k.

## Consequences (The "Negatives")
- **Other reads stay slow.** COUNT(*), scans, ranges of keys and joins still prove the whole table, about 20 µs a row. Decision 6 makes a wait
  out of their refusal: about 20 s at 2^20 rows (extrapolated). I prefer that to a table that cannot be read; it is a point to vote on.
- **More memory for such a read.** Up to 2^20 winners are held instead of 65,536. Not measured yet; see V6.
- **Two parents with one key at the same full HLC** are refused today by every query of the table. A query by key sees it only for its keys.
- A key with many versions stays linear in them, about 10 µs each, until they are certified away; above 2^20 it is refused.
- Two paths through `proved_winners` have to stay the same answer. V2 holds them together.

## Verification
RED first, on main:
- **V1:** a table of 65,537 rows is read by key, counted, and one row updated. Today each is refused.
- **V2, the two paths agree:** over generated histories (writes, overwrites, deletes, re-inserts, an ALTER that adds a column, a certified base,
  a retention floor), each query by key answers the same with the key path and with it switched off in the test: rows, order of columns, absence.
- **V3, what is read:** in a table of 10,000 rows a query by key reads the stored copies of one version (`ProofReads` counts them in
  tests). RED today: 10,000.
- **V4, what does not count as a key:** OR, NOT, a literal out of range, a comparison with NULL, a float literal, a timestamp key, no primary key,
  65 keys: today's path, same answer.
- **V5, repair:** the named key's copy is missing here: it is repaired once and answered. Another key's copy is missing: the query by key does not touch it.
- **V6, measured, no verdict but told before the SOURCE vote:** the table above again; 2^20 rows by key and by COUNT(*), with time and the
  daemon's peak memory; one row after 20,000 UPDATEs.

Mutations, each to be caught: a key of an IN list dropped (V2); OR read as AND (V4); the position test also under ColumnProjection (V2, with a
changed clustering column); the base not asked (V2); the limit as on main (V1).

## As built
- **Fewer key types.** Int32, Int64, Utf8 and LargeUtf8. The filter does not evaluate Int8, Int16 and the unsigned integers at all (such a query
  ends with an error today, and still does), and an integer column against a float literal goes through f64, where two large numbers can be equal.
- **No limit of 64 keys.** A program's literals stand on its stack at once, and that holds 64 entries: a list has at most 63, a longer one does not load.
- **A retention floor does not meet a key.** It governs AppendOnly tables alone (`retention_governed`), and those have no primary key. V2 goes without.
- **V2 needs no switch in the product.** It asks `P` and `P OR P`: the same question, and the second names no key.
- **Terms that no key meets** (`id = 1 AND id = 2`) list nothing and read nothing.
- **Said at the plan vote:** if another term of the filter cannot be evaluated for a row, the query by key meets that only if the named row is there; the
  whole table's proof meets it with any row. And two parents at one full HLC stay unseen in a table that is only ever read by key.
- The mutation "the position also under ColumnProjection" cannot be made in one place, for `delete_row_position` has no answer there. In its stead: only the
  first place of several is listed, and versions of other keys are proved too.

## Open Questions
- Steps 4 and 5 both read the rows of a whole-table query. Reading them once could save much of the 1.84 s. Its own unit.
- Ranges of keys where the locality follows the columns: step 1 could be cut to the ranges of the query. Its own unit.
- One INSERT of the first measurement ended "storage client error" while the leader changed without a fault injected. Not explained; registered.

Files: network/data_server/reader.rs, a new file for decisions 1 to 3 beside it, tests; data_server.rs not (its line cap). No wire, no stored form
and no Toron code changes.
