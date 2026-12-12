# ADR 0761: Split the optimizer evidence wire tests at the evidence store

This is step S3-III-T2 of ADR 0748 (R0, toron-core), planned on main fa24eae6 (S3-III-T1, ADR 0760, pushed).

**Approval:** S3-III's scope r2 was approved 3/3 by Claude, Codex and Gemini: the order L, K, T, IO, F. T was then split 3/3 into T1 (ADR 0760) and T2 (this record: binder/runtime_evidence.rs's other 24 rows). T1's terms carry over: the private work stays in core, adapter tests inject the adapter piece through test-only helpers, and no production item is widened. This plan needs its own 3/3, and T2's build packet gets its own vote. Amendment 1 (below) adds D6 after build run 1.

## Context
**The 24 rows.** Every row of binder/runtime_evidence.rs in core_boundary_crossings.tsv (49 at main), all `test`:
- 22 to extern:wendelon: five `wendelon::client::` items, two `wendelon::network::core::`, `wendelon::network::server::HrftService`, `wendelon::network::tls::ActorIdentity`, seven `wendelon::network::transport::` and six `wendelon::schema::`;
- `wendelon_client::Client`;
- `crate::wendelon_evidence_store::DurableEvidenceBinding`, the `#[cfg(test)]` import at :11-12.

**Where they are.** All 22 Wendelon paths and `Client` are in one module of runtime_evidence.rs's tests, `conflicting_wire` (:2333-2576 with its doc comment). It is a fake transport, under the real Wendelon client, that answers every counter add with one status. Two constructors use it, each building `OptimizerRuntimeEvidence::with_wendelon(DurableEvidenceBinding::new(client, TenantId::new(7), Duration::from_secs(5)))`:
- `conflicting_evidence` (:2578-2590), which answers WRITE_KEY_CONFLICT;
- `evidence_answered(status)` (:2685-2699).

Six tests use those constructors:
- `verdict_`, `decision_`, `probe_linearity_` and `window_flush_write_key_conflict_drops_without_merging` (:2630-2684);
- `expired_flush_write_id_drops_ambiguous_and_degrades` (:2747);
- `invalid_flush_write_identity_drops_through_the_ambiguous_catch_all` (:2771).

**Why not a plain move.** The six tests seed and read `OptimizerRuntimeEvidence`'s private `state` (`pending`, `decision_pending`, `probe_linearity_pending`, `window_pending`, `circuit_open`, the in-flight sets and the durable caches), directly and through `flush_lane` and `assert_conflict_latched`. Moved to the adapter, they would need those production fields widened.

**The seam guard.** architecture::evidence_store_seam (ADR 0750) reads runtime_evidence.rs:
- it takes the production text as everything above `\nmod tests {`;
- it permits exactly two `#[cfg(test)]` imports there, the binding and `nilket_primitives::schema::{TenantId, WriteStatus}`;
- it reports any other Wendelon client name, `TenantId` or `WriteStatus` in a production line.

After the move `TenantId` is used only by the two constructors.

## Decision
- **D1. The six bodies stay in core as test-only checks.**
  - runtime_evidence.rs's test module becomes `#[cfg(test)]\npub(crate) mod tests {`.
  - Each of the six tests becomes a `pub(crate) async fn` with the same name and the same body, byte for byte. The `#[tokio::test]` attribute is dropped, and the function takes one parameter named after the helper it called:
    - `conflicting_evidence: impl Fn() -> EvidenceAndAdds` for the four write-key-conflict checks;
    - `evidence_answered: impl Fn(WriteStatus) -> EvidenceAndAdds` for the expired and invalid-identity checks.
  - A test-only alias, `pub(crate) type EvidenceAndAdds = (Arc<OptimizerRuntimeEvidence>, Arc<std::sync::atomic::AtomicUsize>)`, and a three-line comment naming the adapter file precede the first check.
  - `flush_lane`, `LANES`, `assert_conflict_latched` and `star_missed` stay private to the module.
  - `conflicting_wire` and the two constructors leave the file.
  - The two `#[cfg(test)]` imports become one: `use nilket_primitives::schema::WriteStatus;`.

  No production item changes.
- **D2. The route to the checks.** runtime_evidence is a private module of the binder, so binder/tests.rs (`pub(crate)` since ADR 0760) re-exports the checks' module, test-only: `pub(crate) use super::runtime_evidence::tests as runtime_evidence_tests;`, with a one-line doc comment, after its imports. binder.rs is unchanged (it stays at its 6484-line cap).
- **D3. The wire tests go to the adapter.**
  - A new `src/wendelon_evidence_store/wire_tests.rs` is mounted by `#[cfg(test)]\nmod wire_tests;` in wendelon_evidence_store.rs, before its `tests` module.
  - It holds `conflicting_wire` and the two constructors, moved unchanged except for one level less indentation (rustfmt re-wraps three places at the new depth).
  - It holds six `#[tokio::test]` tests with the old names; each calls its check with the old test's constructor.
  - Its imports are std's `Arc` and `Duration`, `TenantId` and `WriteStatus`, `super::DurableEvidenceBinding`, `crate::binder::OptimizerRuntimeEvidence` and `crate::binder::tests::runtime_evidence_tests`.
  - Test names: `binder::runtime_evidence::tests::X` becomes `wendelon_evidence_store::wire_tests::X`, for all six.
- **D4. The seam guard** keeps every check, retargeted to the new text:
  - the permitted test-only imports become the one `WriteStatus` import ([&str; 1]);
  - the production text is everything above `\npub(crate) mod tests {`;
  - its controls are unchanged, including the added ungated `DurableEvidenceBinding` import and the counter call off the store.

  `TenantId` stays in its forbidden-name list.
- **D5. The ratchet.** The 24 rows leave core_boundary_crossings.tsv: 49 rows go to 25, with no row added. No runtime_evidence.rs row remains. What is left: 20 prod rows, and the 5 IO test rows (spill.rs 2, spill_placement.rs 1, streaming.rs 2).
- **D6. Wendelon's provider census follows the moved provider (Amendment 1).**
  - The fake transport's `ConflictProvider` (`impl TransportProvider`) moves with `conflicting_wire`.
  - Wendelon's `pd25_provider_publication_requires_real_withdrawal_and_complete_census` records every `TransportProvider` impl in the workspace's crates by file. It compares them with its checked fixture, `wendelon/tests/fixtures/startup_provider_census.json`.
  - That fixture's `ConflictProvider` row changes one value: `file` goes from `crates/toron/src/binder/runtime_evidence.rs` to `crates/toron/src/wendelon_evidence_store/wire_tests.rs`. Its retention and withdrawal fields are unchanged, because the provider is unchanged.
  - The row keeps its place: the test sorts by file and implementation, and the new path sorts where the old one did.

## S4 handoff
ADR 0760's H1 grows by this step's items: the feature `adapter-test-support` also exports the six checks and `EvidenceAndAdds`. The wire tests are adapter tests and go with the adapter. H2 and H3 are unchanged; runtime_evidence's `counter_key_matrix_is_pinned_as_strings` is one of H3's moved FixtureFile cases.

## Verification
T2's build packet runs the same gate as T1's (ADR 0760). These checks are specific to T2:
- **The change set:** the plan record, 6 changed files and 1 new one.
  - The source files are runtime_evidence.rs, binder/tests.rs, wendelon_evidence_store.rs and the new wendelon_evidence_store/wire_tests.rs.
  - The toron test files are evidence_store_seam.rs and core_boundary_crossings.tsv; Wendelon's census fixture changes one line (D6).
  - binder.rs, lib.rs and the fixture support are unchanged, and no toron FixtureFile capture changes.
- **A static check, independent of the generator (check_t2.py).** It requires:
  - each check's body equal to the old test's body, byte for byte, under exactly D1's header, and no core test of that name left;
  - D1's alias, the `pub(crate)` module line and the one import, and no `wendelon::`, `wendelon_client`, `DurableEvidenceBinding`, `TenantId` or constructor left in runtime_evidence.rs;
  - every line main's file loses is in a moved block or a replaced header or import, and every line it gains is one of D1's;
  - each moved block equal in the adapter up to whitespace and a trailing comma before a closing bracket (rustfmt's re-wrap);
  - the six adapter tests exactly, each calling its check with its constructor;
  - D2's export as binder/tests.rs's only change, and the mount as wendelon_evidence_store.rs's only change;
  - D4's text, and 24 rows out with none added;
  - D6: the census changes exactly the one line, its rows stay in the test's sort order, and `impl TransportProvider for ConflictProvider` is in wire_tests.rs and not in runtime_evidence.rs.

  Rehearsed negative controls: a changed value in the moved wire module, and a changed value in a check's body. Each fails.
- **Regeneration:** the generator on main's tree, then rustfmt, gives the final files byte for byte.
- **The reader audit** over runtime_evidence.rs, binder/tests.rs and wendelon_evidence_store.rs finds two readers (ADR 229's two probe-linearity tests) and no literal change. It does not see tests that read a file through a parameterised helper (`source("…")`) or through `binder_source()`. So T2 adds:
- **The test-code audit (all_tests_audit.py), widened to the workspace (Amendment 1).** It reads every string literal in the nilket workspace's test code at main, in every crate under nilket/crates (nested crates included):
  - every .rs file under a tests/ directory;
  - every `#[cfg(test)]` item under src/, every file such an item mounts, and the modules those files declare;
  - every `#[test]` function outside them, macro-generated names (`fn $name`) included.

  It reads the code with a small Rust lexer: comments, char literals and lifetimes are skipped, raw and byte strings read by their own rules, and escapes and line continuations decoded. Attributes, braces and items are found only in code, so a test may carry other attributes (`#[ignore]`, `#[should_panic]`) between `#[test]` and its function.

  Each literal of length 3 or more is attributed to its outermost enclosing function: a test, a helper, or, outside any function, the item at its line. It is counted over every file under nilket/ that differs (the 7 changed files, the crossings list and the census fixture included), at main and at the final commit.
  - The audit covers 951 files, 12791 test functions and 11043 helper functions. 1456 rows change, 181 distinct literals; the packet classifies every row:
    - 133 src unit tests asserting on runtime values;
    - 771 runtime values in tests and helpers that read no file;
    - 392 rows whose holder reads files, none of them changed. Outside toron, only Wendelon's architecture_test reads toron: named files T2 does not change, three walkers of toron/src for tokens the moved code does not contain (runtime_evidence.rs keeps its 5), adr075 and pd25;
    - 87 toron rows whose count changes only in the crossings list or the census fixture, which their holders do not read.
  - The 73 rows whose holder can reach a changed file each carry a note:
    - toron's 65 rows of plan r2, with their notes;
    - core_boundary's scanner tokens, pinned by the committed list;
    - pd25 (D6);
    - adr075_no_toron_production_change, whose list of toron files allowed to name `counter_fetch_add` is an allowlist (the moved code names neither `counter_fetch_add` nor `COUNTER_ADD_REQ`).
  - Plan r1's audit matched only a function directly after its test attribute, and attributed everything up to the next test to the test before. Plan r2's covered toron only and counted only .rs files. This version replaces both; every row of r2's classification that is still produced keeps its class.
  - The walker audit of T1 is superseded here.
- **The reference search (reference_search.py, Amendment 1).** It searches the whole repository at main for each name the moved code defines and for each changed toron source file's path:
  - the names are every struct, enum, module, type, const, static, trait and free or inherent function in wire_tests.rs, nested types included (15), and they are matched as whole words;
  - methods of `impl Trait for Type` blocks implement another crate's trait and are left out.

  Hits in runtime_evidence.rs itself and in Markdown records are counted; every other hit is listed and accounted for in the packet.
  - `ConflictProvider` is found only in the census fixture (D6).
  - The two generic names, `client` and `BoxFuture`, match unrelated code; the moved items are private to a `#[cfg(test)]` module, so no other file can refer to them.
  - The old path is named by the crossings list (D5), the census fixture (D6), toron's architecture tests that read it (the test-code audit), and Wendelon's adr075 allowlist.
- **The crossing scan** (T1's scanner, unchanged): 49 at main, equal to the committed list; 25 at the final commit, equal to the committed list; exactly the 24 rows removed.
- **The nilket lane** with an empty allowlist. These required tests must each be reported ok exactly once:
  - the six `wendelon_evidence_store::wire_tests::` tests;
  - `architecture::evidence_store_seam::evidence_store_seam_keeps_runtime_evidence_off_the_client`;
  - the four core_boundary tests;
  - `binder::runtime_evidence::tests::counter_key_matrix_is_pinned_as_strings`;
  - the five existing `wendelon_evidence_store::tests::` tests.

  The six old `binder::runtime_evidence::tests::` names must be reported zero times.
- **Clippy, the diagnostic check and the fixture captures**, as in T1.

## Amendment 1 (after build run 1)
Build run 1 (packet toron-core-r0-t2-r1, final 9ae81470) was RED on one test. Every other check was clean: 17 required tests ok once each, the 6 retired names absent, and 12639 passed + 1 failed = T1's 12640.

The failing test was Wendelon's `pd25_provider_publication_requires_real_withdrawal_and_complete_census`. Its census fixture still named runtime_evidence.rs for `ConflictProvider`, which D3 had moved.
- The plan's audits covered toron's tests only, and its search for moved names covered toron only and missed nested types.
- The census reads a fixture, not a test literal, so it is found by the reference search above, not by a literal audit.

The amendment adds D6, check_t2's D6 conditions, the workspace-wide test-code audit and the reference search. D1-D5 and the implementation of D1-D5 are unchanged.

## Out of scope
- The IO rows (spill.rs, spill_placement.rs, streaming.rs) and the facade list (F1).
- Any change to the flush behaviour the checks pin, or to the wire fake.
- S4's wiring (the handoff above).
