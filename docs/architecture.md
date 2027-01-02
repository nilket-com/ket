# Architecture

Ket contains two Rust products in one Cargo workspace.

```text
baryon (terminal editor frontend) ──┐
                                     ├── libaryon (headless editor engine)
polariton (GUI, data, visualization) ─┘  [planned editor consumer]
```

`libaryon` is the shared editor core. It must not acquire terminal-frontend dependencies; the
`baryon` binary remains one consumer, and Polariton will become another through a workspace path
dependency. Integration should happen through a Polariton-specific adapter layer rather than by
placing GUI code in `libaryon`.

## The data engine: Rune first, SQL second

The data engine lives under `nilket/`. Toron plans and runs queries; Wendelon stores the data.

Toron takes a query in two languages, and they do not have the same standing.

- **Rune is the primary interface.** A Rune program builds a relation from typed verbs
  (`ctx.table("orders")`, `filter`, `inner_join`, `aggregate`, `sort`, `over`, and the rest), and
  Toron lowers it to its plan. The engine is designed for this surface, including the verbs with
  which an author prescribes how a query runs (`broadcast_join`, for one) and reads what the
  optimizer decided (`explain`, the `optimizer_*` readouts). Polariton sends Rune source to a local
  Toron.
- **SQL is a compatibility interface.** It is supported, and a wrong answer to a SQL statement is a
  defect like any other. It lowers to the same plan. It does not decide the shape of the engine: a
  capability is designed as a property of the engine, is offered in Rune, and SQL is translated to
  it where SQL has the words.

Both languages enter through the same authenticated transport and the same authorization. Neither
is a weaker door, and no server-internal plan crosses the process boundary for either.

What each can do today:

| | Rune | SQL |
|---|---|---|
| Read | yes | yes |
| Take a query of the other language | `ctx.sql("SELECT ...")`: one query, as a relation | no |
| Store a relation as a new table | `.materialize("name")` on the relation | `CREATE TABLE ... AS SELECT` |
| Create and drop tables; insert, update and delete rows | no: there is no verb, and the server refuses any other write of a Rune program as read-only | yes |

So ordinary writes exist in SQL only. That is a gap of what is built, not the design: writes for
Rune are to be planned as engine operations that both languages share.

The founding decision is Toron ADR 0001, section 2
(`nilket/crates/toron/plans/adr/0001_toron_foundation_and_engine_contract.md`); the Rune entry of
the client protocol is product ADR 0003 (`plans/product/adr/0003_rune_source_protocol.md`).
