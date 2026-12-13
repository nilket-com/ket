# ADR 0766: Open the core items the adapter calls without widening toron

This is step S4-A-I of ADR 0748 (R0, toron-core), planned on 72a64573, which is origin/main (ADR 0765 pushed). It prepares the S4 move on the production side: every core member the adapter calls gets a crate-internal route, and every free item it names behind a non-`pub` link becomes `pub`. D3's 28 declarations on all-`pub` chains are still due at B. Toron's public API gains one declared item.

**Approval:**
- The S4 scope r2 is 3/3 (D -> A -> B -> C, one combined B+C gate, B never pushed alone).
- The S4-D r4 diagnostic receipt a9610462 was accepted 3/3 (Codex 47890, Gemini 47893). It is the compiler inventory this plan is drawn from.
- The S4-A split plan was accepted 3/3 at r3 (df45fe7c; Codex 01a26de5-2c51, Gemini 01a26de5-4416), after CHANGES on r1 and r2. That vote fixed:
  - A as 0766 (this ADR), then 0767 (adapter test support), then 0768 (location-independent tests);
  - the crate-internal access module;
  - WriteOutcome::new as the only declared addition;
  - the 28 public-chain declarations left to B.
- Plan r2 (33339d7c, packet eea9a0fd) got 3/3 YES (Codex 47970, Gemini 47973). r3 adds Amendment 1 after the impl probe.
- Plan r1 (6e87b980, packet d5007e86) got CHANGES from both reviewers, limited to D6 and verification. Both supported D1-D5, D7, D8 and the 0767 deferral. This is r2.
  - Codex (47955): the `status_snapshot()` negatives miss the delegate form. Minor: `extension` is private today; the opening; the probe error codes.
  - Gemini (47958): the guard count; the change-set list (lib.rs, D5's call sites); the `status_snapshot()` rationale; toron_catalog_source() reads three files.

## Context

- **Why A exists.** At B the core files move into toron-core and toron depends on it. Every core item the adapter names must then be `pub` in toron-core. ADR 0748:7 still forbids a new public path in toron, and :378 puts any public API change beyond the StorageError payload under approval.
- **What S4-D found.** S4-D compiled a scratch move in two passes. Pass 2 made every adapter-named free item `pub` (87 edits) and left methods and fields alone, so the type checker would list them. Against main's module tree (the S4-A packet's chain_probe.py), the 87 split three ways:
  - 26 lie behind a non-`pub` module link, so `pub` there adds no toron path;
  - 33 lie on chains that are `pub` at every link, so `pub` anywhere in toron is a toron path;
  - 28 are test support.

  It also listed:
  - 13 crate-private methods on owners toron exports;
  - 3 on RuntimeFilterFragmentBuilder;
  - 5 crate-private fields;
  - 3 struct literals of `#[non_exhaustive]` types.
- **What the compiler had not reached.** The private-method errors stopped type checking of the closures behind them, so S4-D never listed CTAS's direct use of MockCatalogInner. ctas_catalog.rs reads and writes 7 of its fields (by_id ×6, by_ref ×6, descriptors ×3, provisional ×7, next_table_id ×3, materialization_certificates ×2, logical_types ×1), at :176-516.
  The same pass could not see signature leaks either. A widened method whose signature names a crate-private type fails `private_interfaces`: for_statement_with_clock names StatementClock, and with_extension* names MockCatalogInner.
- **The split vote's line.**
  - Inherent methods widened on an owner toron re-exports become toron API whenever they are widened, so none is widened. They are reached through one crate-internal module instead.
  - Free items on all-`pub` chains are widened at B, where toron's shims re-export explicit lists.
  - Free items behind a non-`pub` link are widened here.
- **The test-only line (new in this plan).** Pass 2 widened four of the 26 because binder.rs re-exports them (:84-87 cfg(test) alias, :95, :98), not because S4-D saw an adapter use. Their only adapter users are test modules (the plan packet's use scan):
  - JoinStrategyDecisionReason (join.rs:24): lib.rs's tests, 11 lines;
  - OptimizerDecisionOutcome (decision_log.rs:30), OptimizerProbeLinearityConsumer (:73) and ProbeLinearityFence (join.rs:221): wendelon_evidence_store.rs's tests :120-123, :293, :301-302.

  Widening them is also not closed. S4-D's lib build reports `private_interfaces` for HashByDefaultReason in JoinStrategyDecisionReason (join.rs:39, :49). ws-default reports it for OptimizerDecisionDeclineReason in OptimizerDecisionOutcome (decision_log.rs:34).
  - JoinStrategyDecisionReason is pinned crate-private by ADR 0133 D2 ("NOT `pub` … never a public API or wire type"). optimizer.rs:257-276 enforces that with a positive marker and a forbidden `pub enum JoinStrategyDecisionReason`. It is used only by lib.rs's binder-trace tests (lib.rs:59; 2 tests and 8 assertion helpers, none naming an adapter type).
  - This plan therefore keeps every test-only widening out of 0766. The four go to 0767, which decides between moving those tests into core (ADR 0133 D2 then stands) and exporting through the dev-only facade with a 0133 amendment.
  - This narrows the split's D1 from 26 to 22. It changes no other decision.

## Decision

- **D1. Widened in place, `pub(crate)` → `pub` on the declaration and nothing else.** 22 free items behind a non-`pub` link:
  - binder/aggregate_exchange.rs:108 aggregate_partition_decomposable;
  - binder/decision_log.rs:4 OptimizerDecisionKind, :38 OptimizerRuntimeVerdictClass, :47 OptimizerRuntimeVerdictProvenance, :59 OptimizerRuntimeVerdictKey;
  - canonical_expression.rs:211 seed_witnesses;
  - exec/expr.rs:3249 evaluate_cast;
  - exec/join/spill.rs:29 partition_bucket, :53 partition_bucket_with_scratch, and their re-export at exec/join.rs:96;
  - exec/runtime_filter.rs:28 build_runtime_filter_fragment, :86 RuntimeFilterFragmentBuilder, :275 descriptor_from_fragment, :317 merge_fragments, :410 runtime_filter_key_type;
  - scan_trace.rs:23 set_enabled, :60 storage_scan_trace_context, :88 span_id_from_hash;
  - sql_planner/script.rs:23 split_sql_script;
  - timestamp.rs:47 is_supported_utc_timestamp, :57 parse_session_timezone, :63 parse_explicit_timestamptz.

  Members on owners toron does not export:
  - RuntimeFilterFragmentBuilder::new (:97), push_batch (:110), finish (:132);
  - MeasuredLevelVerdict (binder/explain.rs:899; `mod explain` is private) and its fields kind (:900), verdict (:901), provenance (:902);
  - ExplainAnalyzeBinding's fields plan (binder.rs:479) and replay_ids (:480). The struct (:478) stays `pub(crate)`, because it is on an all-`pub` chain (D3).
- **D2. adapter_access.rs, one crate-internal access module.** It is a new core file.
  - **Declaration.** At A, lib.rs declares `pub(crate) mod adapter_access;`. At B, toron-core's new lib.rs declares `#[doc(hidden)] pub mod adapter_access;`, and toron never re-exports it, so B needs no token edit. Its module doc says it is the adapter's wiring into core, not toron-core API, with no stability promise.
    - doc(hidden) does not hide it from crates that depend on toron-core directly. The constraint this plan keeps is ADR 0748:7's, on toron. No toron path reaches the module.
  - **Delegates.** It holds 13 free functions, one per method. Each delegates to the existing method, which keeps its `pub(crate)` and its body:
    - Executor: filter_batches_with_bound_predicate (exec/expr.rs:28), open_scan (exec/scan_open.rs:23), storage_arc (exec.rs:386);
    - ExecutionContext: for_statement_with_clock (exec.rs:271);
    - MeteredScanStream: unmetered (scan_metering.rs:508), which is receiverless and takes `ScanStream` by value;
    - OptimizerRuntimeEvidence: record_verdict (binder/runtime_evidence.rs:319), status_snapshot (:432), flush_keys (:574);
    - TableRowIdentity: matches_create_identity (catalog.rs:64);
    - MockCatalog: tenant_id (:1468), with_tenant (:1473), with_extension_mut (:1484), with_extension (:1507).

    Every function except unmetered takes an explicit `&Owner` first. The generics, bounds and return types are copied exactly. For example, with_extension_mut takes `S: Any + Send + Sync + Default`, with_extension takes `S: Any + Send + Sync`, and flush_keys takes `impl IntoIterator<Item = OptimizerRuntimeVerdictKey>`.
  - **MockCatalogInner** moves from catalog.rs:1239 into adapter_access.rs as a `pub struct`. Its 7 CTAS fields become `pub`. `extension` is private today (catalog.rs:1253), and catalog.rs's MockCatalog methods must still reach it from the new module, so it becomes `pub(crate)`. That keeps ADR 0756's rule "a closure handed the core state cannot reach it" at B by the compiler, since toron-core's `pub(crate)` is invisible to toron. At A, D6's new extension guard keeps the rule. catalog.rs gains `use crate::adapter_access::MockCatalogInner;`, so MockCatalog's `inner: Arc<RwLock<MockCatalogInner>>` text is unchanged, and nothing else in catalog.rs changes. ADR 0756's doc comments move with it. They name adapter_access, and the one on `extension` names the guard.
  - **Type paths.** Every type a delegate names is reached through a crate-visible, non-test path:
    - binder.rs gains `#[cfg(not(test))] pub(crate) use self::decision_log::{OptimizerDecisionKind, OptimizerRuntimeVerdictClass, OptimizerRuntimeVerdictProvenance, OptimizerRuntimeVerdictKey};`. The cfg(test) alias at binder.rs:83-87 is unchanged, so test builds import each name once (Codex).
    - OptimizerEvidenceStatusSnapshot already has binder.rs:111-112.
    - StatementClock is `pub(crate)` at exec.rs:81.
    - BoundExprProgram is public (ir/execution.rs:136 via ir.rs:19).
    - D4 settles any further path.
  - **Callers.** The adapter's production callers change only their call paths: each caller file gains `use crate::adapter_access;` and calls `adapter_access::name(&owner, …)`. These are the S4-D sites: coordinator.rs :1872, :1878, :3003, :4553, :4645, :4649, :4661, :4667, :4717, :4797; coordinator/delete.rs:36; server/mod.rs :6615, :6797; network/observability.rs:445; wendelon_catalog.rs :1724, :1780; and ctas_catalog.rs's 26 (tenant_id ×20, with_tenant :149, with_extension_mut :156/:265, with_extension :478/:487/:514).
    - ctas_catalog.rs's field operations are unchanged.
    - The 12 adapter test call sites are re-pathed the same way: ctas_catalog.rs's tests :679, :683, :686, :690, :695, :713 (with_extension*, tenant_id) and wendelon_evidence_store.rs's tests :282 (record_verdict), :353 (flush_keys), :387, :393, :425, :431 (status_snapshot). The plan packet's call scan finds these, and apart from S4-D's production sites they are all the `.name(`/`::name(` calls of the 13 in adapter files. The one other match is audit.rs:843, which is `AuditEvent::with_tenant` on another type. S4-D's lib-only build did not reach them; at B they would fail exactly as the production sites did.
  - **Result.** Toron's public MockCatalog, ExecutionContext, Executor, MeteredScanStream, OptimizerRuntimeEvidence and TableRowIdentity gain nothing, and no mutable catalog internal is reachable from a toron path.
  - **Rejected: same-name extension traits.** These would keep every call's text, but at A the inherent `pub(crate)` method would shadow the trait method, so A would compile none of the paths B depends on. Free delegates are compiled and exercised at A.
- **D3. Left to B: 28 declarations on all-`pub` chains.** Each is listed by file:line for B's file-scoped 0748 amendment, and B's shims re-export explicit lists, so none becomes a toron path:
  - binder.rs: :320 bind_with_statement_timestamp, :478 ExplainAnalyzeBinding, :500 bind_explain_analyze_with_statement_timestamp, :517 render_explain_analyze, :524 measured_explain_analyze_verdicts;
  - catalog.rs: :279 descriptor_optimizer_facts_from_storage, :1784 wendelon_tenant_id, :1788 sorted_descriptors_for_tenant, :1802 table_name, :1830 create_table_descriptor, :1853 create_table_row_identity_policy;
  - distributed/downstream_cancellation.rs:16 MAX_DOWNSTREAM_CANCEL_FANOUTS;
  - error.rs: :374, :388, :414, :440, :456, :466, :473 (the 7 *_error_class functions);
  - exec.rs: :81 StatementClock, :86 SystemStatementClock, :1491 materialize_scalar_rows;
  - scan_metering.rs:581 materialize_scan_stream;
  - the module declarations binder.rs:60 aggregate_exchange and exec.rs:152 runtime_filter;
  - the re-exports exec.rs:148 evaluate_cast, :149 partition_bucket, and sql_planner.rs:3 split_sql_script.

  Each of the 28 lines reads `pub(crate) ` at 72a64573.
- **D4. Signature closure, proven for both stages here.**
  - **At A:** `cargo rustc -p toron --lib -- -D private_interfaces -D private_bounds`, and the same with `--profile test`. adapter_access's functions are crate-visible at A, so this checks D1's widenings.
  - **B's view, on a scratch tree that is never committed:** apply D3's 28 tokens, declare adapter_access `pub`, and run the same two builds. This proves StatementClock, MockCatalogInner's field types and the decision_log names as B will expose them.
  - **Resolving a failure:** add the named type to D1 if its chain is not `pub`, or to D3 if it is, and pin the result in the impl. The impl may not leave a failure for B.
- **D5. The declared public delta: WriteOutcome::new(rows: usize) -> Self.** It sits on storage.rs:155's `#[non_exhaustive]` struct, matching the existing public DeleteRowsOutcome::new (storage.rs:169).
  - wendelon_storage.rs:445 calls it.
  - coordinator/delete.rs:140 and wendelon_storage.rs:593 call DeleteRowsOutcome::new.
  - Both types keep `#[non_exhaustive]`.
- **D6. Guards updated in step.** Each pin of a D1 declaration's old text is updated to the new text, keeping its intent. No pin is deleted. They were found by the plan packet's pin_probe.py: 37 literals workspace-wide that contain `pub` and a name this ADR touches. These 7 pin a D1 declaration:
  - exec_decomposition.rs:768 (block marker) and :1126: `pub(crate) fn evaluate_cast(` → `pub fn evaluate_cast(`. :1125's re-export pin is unchanged, because the re-export is D3's.
  - observability_telemetry.rs:788 and :964: `pub(crate) fn storage_scan_trace_context(` → `pub fn …`. :789 (telemetry.rs's `pub(crate) use`) is unchanged.
  - wendelon tests/architecture_test.rs:8227: the same; :8231 is unchanged.
  - optimizer_accrual.rs:1468 (`pub(crate) enum OptimizerDecisionKind` block marker) and :1488 (`pub(crate) struct OptimizerRuntimeVerdictKey`): the marker text.

  The other 30 literals pin the 13 methods' declarations, whose text does not change. That includes optimizer_accrual.rs's three negative pins on decision_log.rs's `pub(crate) fn record_verdict` (:514, :1832, :2349). The rest name a different `tenant_id`: struct fields and parameters in 9 files. The plan packet lists all 30.

  D2's re-path changes adapter call text. A second probe (call_probe.py, every literal naming one of the 13 methods or MockCatalogInner; 38 literals) and Codex's r1 review find these guards:
  - **7 coordinator call-text guards:**
    - binder_decomposition.rs:125: `coordinator.contains("for_statement_with_clock(self.statement_clock.as_ref())")`;
    - optimizer_accrual.rs:518 `coordinator.contains(".record_verdict(")`, and :1907/:1908 `block.contains(".record_verdict(")` / `(".flush_keys(touched).await")`, both on coordinator.rs blocks;
    - optimizer_accrual.rs:2416 (positive `.flush_keys(touched).await;`) and its negatives :2417 (`…await?`) and :2418 (`…await.map_err`). Left alone, the negatives would pass whatever the code did.

    Each keeps its polarity and file. Its new literal is copied from the rustfmt-formatted impl, using the delegate form (for example `adapter_access::record_verdict(` and `runtime_evidence, touched).await;`).
  - **2 single-snapshot negatives on join_order.rs:** optimizer_accrual.rs:2140 `!report.contains("status_snapshot()")` and optimizer_memo_admission.rs:113 `!rows.contains("status_snapshot()")`.
    - They forbid a second snapshot read in optimizer_receipt_gate_rows and optimizer_memo_admission_rows.
    - After D2, `adapter_access::status_snapshot(ev)` is callable from both blocks and the old literal misses it.
    - Both become `status_snapshot(` under the same negation. That matches both forms, and is absent from both clean blocks and from `status_snapshot_from_state(`.
    - Today neither guard can fail: join_order.rs is core, and its calls are inherent methods (Gemini). They change because D2 adds the second route that the old literal misses (Codex).
    - optimizer_accrual.rs:1986's positive `runtime_evidence.status_snapshot()` is a core method call and stays.
  - **storage_wendelon_boundary/wendelon_catalog.rs:31-32** (`adr029_mock_catalog_is_interior_mutable`) read toron_catalog_source(), which joins catalog.rs, wendelon_catalog.rs and ctas_catalog.rs (support.rs:757-764):
    - `inner: Arc<RwLock<MockCatalogInner>>` holds, because catalog.rs imports the name;
    - `next_table_id: u64` would still pass after the move, but only on WendelonDescriptorState's field (wendelon_catalog.rs:447). MockCatalogInner's field (catalog.rs:1257) moves to adapter_access.rs. That one assertion is re-pointed at src/adapter_access.rs, so it keeps testing MockCatalog.
    - toron_catalog_source() itself is unchanged. It has 51 bindings and 41 negated checks; appending a file would need each re-proved.
  - **One new guard in core_boundary.rs:** ctas_catalog.rs contains no `.extension` field access. It has none at 72a64573, and `.with_extension` does not contain the text `.extension`. This keeps ADR 0756's extension rule at A (D2).

  The plan packet's mutation_check.py tests the two single-snapshot guards on their clean blocks and on two mutated copies (a method call, a delegate call). The old literal is blind to the delegate copy; the new one catches both. The build packet tests each other changed negative, and the new extension guard, the same way against the impl.

  These need no change:
  - scan_attribution.rs:89, whose file set (exec, exec/, server/) holds none of the re-pathed storage_arc calls (all in coordinator.rs);
  - row_identity.rs:826, still met by catalog.rs:1656's core call;
  - the catalog field guards descriptor_sync.rs:109-110, tenant_admission.rs:171-173 and descriptor_invalidation.rs:19, met by WendelonDescriptorState (wendelon_catalog.rs:436-438). Gemini checked this, and so did the plan packet's field_probe.py (12 declaration-shaped literals);
  - every negative on the bare name `record_verdict` (rune, recommend, pushdown, fragment, exec), which still matches the delegate form.

  Also:
  - core_boundary.rs: CORE_FILES (:17, 26 entries) gains adapter_access.rs, so D4 (every file has one class) holds. D1-D3 then read it as core. It names no adapter file, so no crossing.
  - The core_boundary error-class pin is untouched until B.
- **D7. The toron-query-id denylist amendment (the scope's Q1(a), doc-only, approved by this ADR's vote).** ADR 0748:234 denies "any toron package other than toron-core and the shared primitives crate". It gains one exception: toron-query-id may appear in the normal closure of toron-core and of toron-core-host-check.
  - S4-C runs toron-query-id's own three-mode tree proof against the same denylist.
  - nilket-primitives stays free of every toron crate.
  - toron-client keeps ADR 0751 D4 (no nilket-primitives, no Arrow).
- **D8. The amendment to ADR 0748 :7 and :378,** approved by this ADR's vote, as ADRs 0762, 0764 and 0765 did for theirs. ADR 0748's text is not edited.
  - :7's "no public path" and :378's approval rule gain exactly one declared addition, WriteOutcome::new.
  - Nothing else in this ADR changes toron's public API. D1's items stay unreachable from toron, and D2's module is crate-private in toron.

## Amendment 1

An unsealed probe of the impl on bigfoot (rustc 1.98.1) found two things the r2 plan did not list. The vote on this ADR approves this amendment.

- **D1 gains sql_planner/script.rs:8 SqlScriptError (struct declaration only), making D1 23 items.**
  - D4's B-view lint build applies D3's 28 tokens. It reports `private_interfaces`: "type `SqlScriptError` is more private than the item `split_sql_script`". That is because D3 widens the re-export at sql_planner.rs:3.
  - `mod script` is private (sql_planner.rs:1), so by D4's rule the type joins D1. Widening it adds no toron path.
  - Its fields and its Display impl are unchanged.
  - distributed_execution/sql_file_execution.rs:24 (`"Result<Vec<&str>, SqlScriptError>"`) still holds.
- **D6 gains binder_decomposition.rs's adr176_binder_root_is_bounded: the bound goes from 6,484 to 6,489 lines.**
  - binder.rs is at 6,484 lines at 72a64573. D2's non-test decision_log import, as voted, adds 5. ADR 0750 bumped the same bound for its re-exports.
  - A one-line comment beside the bound records the reason.
  - Rejected: making the four names unconditional and shrinking the cfg(test) alias to two. That would cost 1 line, still over the bound, and it would change the alias that D2 keeps unchanged.
- **Probe results with both changes:**
  - Before the changes, both A lint builds passed. Clippy failed only on pre-existing findings outside the change set (observability's root_trust.rs `chunks_exact_to_as_chunks`). The build packet compares clippy errors against the base, as F1's did.
  - The touched lib tests passed (78), and so did wendelon's adr074 guard (20).
  - The architecture binary failed only adr176_binder_root_is_bounded, plus adr176_no_runtime_or_wire_surface_change, which needs a git checkout that the probe tree lacked.
  - The B-view lint builds failed only on SqlScriptError.
- Verification adds nothing beyond D4 and the lanes, which cover both changes.

## S4 handoff
- **B:**
  - D3's 28 tokens, plus anything D4 pinned;
  - toron-core's lib.rs declaring adapter_access (`#[doc(hidden)] pub`);
  - adapter callers re-pathed from `crate::adapter_access` to `toron_core::adapter_access` (imports only).
- **0767:**
  - the four test-only items above, and ADR 0133 D2 (move or export);
  - every test-support export;
  - the coverage S4-D could not reach (toron:test-lib, toron/tests/*, the workspace dependents).

## Verification
- **No build** (the plan packet, then the build packet):
  - D1's 22 lines, and D3's 28, read `pub(crate) ` at the base;
  - the change set is exactly:
    - D1's declarations;
    - lib.rs's `pub(crate) mod adapter_access;`, and adapter_access.rs;
    - catalog.rs's MockCatalogInner removal and `use crate::adapter_access::MockCatalogInner;`;
    - binder.rs's non-test import;
    - D2's call re-paths, with their `use crate::adapter_access;` lines (42 production, 12 test sites);
    - storage.rs's WriteOutcome::new and D5's 3 constructor call sites (wendelon_storage.rs:445, :593; coordinator/delete.rs:140);
    - D6's edits: 7 declaration pins; 9 call-text literals (7 coordinator, 2 single-snapshot); the wendelon_catalog.rs:32 re-point; the new extension guard; CORE_FILES;
    - this record;
  - every non-declaration change is a call path, a type path or a moved definition, and a diff classifier proves it;
  - no D1 item is under ir.rs:19, ir.rs:20 or distributed/task.rs:13's public globs;
  - the line ceiling (ADR 077) holds.
- **Build** (bigfoot, one sealed packet):
  - D4's four lint builds (A, A test, B-view, B-view test);
  - compile-fail probes from a scratch downstream crate, each with one expected code per stage:
    - each D1 item, adapter_access and MockCatalogInner through `use` (E0603 private, or E0432 where the module does not exist, as adapter_access at the base) and through a qualified path (E0603, or E0433 where missing);
    - members through their owners: the 13 methods on the exported owners (E0624), and the D1 fields and RuntimeFilterFragmentBuilder's methods through an owner path that is itself unreachable (E0603);
    - at the base and at the impl;
  - a positive probe: the same crate constructs WriteOutcome::new(1) at the impl (E0599 at the base);
  - the nilket lane with the full toron, toron-tpch and wendelon suites, which include CTAS's tests and D6's guards;
  - fmt, clippy and the architecture tests;
  - the mutation checks for D6's changed negatives and the new extension guard.

## Out of scope
- Any test-support export, and the four test-only items (0767).
- Moving a file, adding a crate, or changing any public path except D5.
- B's shims, manifests and resolver.
