# ADR 0767: Route the adapter tests through a dev-only core facade

This is step S4-A-II of ADR 0748 (R0, toron-core), planned on 21d81f21, which is origin/main (ADR 0766 pushed). It prepares the S4 move on the test side. Every core item the adapter's tests reach becomes reachable through one explicit facade, compiled only for tests and under a dev-only feature. Tests that name no adapter item move into core. It also closes four production items the S4 move would still break, which 0766's inventory could not see. No Rust path is added to toron's public API. The one manifest addition, toron's `adapter-test-support` feature (D1), is transient: B moves it to toron-core.

**Revision 2** answers Codex 48105 and Gemini 48107, both CHANGES on r1 70021493 with Q1-Q4 agreed. The changes are to verification and wording only; the impl is unchanged (b5985846's tree):
- the change-set count (18 source files, not 17);
- the gating rationale for the `verdict_snapshot()` negatives (D11);
- split r3's downstream checks restored: a crate importing all 47 names from toron-core with the feature on, the facade absent with it off, both in an isolated workspace without dev-feature unification, and `--all-features`;
- E0624 probes for the three delegated methods, and toron-path probes for every D7 item, (a) and (b);
- the qualifying B shape named apart from the round-5 probe shape: toron's transient feature removed, the five A-only allows removed, and the generated private-module import cleaned. Round 6 ran that shape (Probe results).

**Approval:**
- The S4 scope r2 is 3/3 (D -> A -> B -> C, one combined B+C gate, B never pushed alone).
- The S4-A split plan was accepted 3/3 at r3 (df45fe7c; Codex 01a26de5-2c51, Gemini 01a26de5-4416). It fixed 0767 as the adapter test-support facade (ADR 0760 H1, extended by ADR 0761):
  - a crate-root facade that re-exports only from binder/test_helpers.rs;
  - runtime_evidence's checks in a child module, so they keep its private state;
  - the transient `adapter-test-support` feature.
- ADR 0766 (pushed, main 21d81f21) handed 0767 three things:
  - four test-only items, with the ADR 0133 D2 decision (move or export);
  - every test-support export;
  - the coverage S4-D could not reach (toron:test-lib, toron/tests/*, the workspace dependents).

## Context

- **Why a facade.** At B the core files move into toron-core and toron depends on it. Toron-core's `cfg(test)` and `pub(crate)` items are then invisible to toron's tests. Three kinds of reach break:
  - the binder fixtures (ADR 0760 H1);
  - runtime_evidence's flush checks (ADR 0761);
  - the core members and test-only items that adapter tests call directly.
- **Why a probe came first.** S4-D's feature-on build of the adapter never reached the adapter's test code: toron-core failed first, on 13 errors. So no inventory of the test side existed. This plan is drawn from an unsealed scoping probe on bigfoot (rustc 1.98.1). The probe tooling was S4-D r4's move generator, derived by asserted substitutions:
  - **Round 1:** a scratch move of main into toron-core with the known test support opened under the feature. The toron lib failed on 3 errors: `as_str` is private, at network/observability.rs:468 and :471. That blocked toron/tests/* and every dependent. The lib-test target failed on 54:
    - lib.rs: 31 reads of `trace.join_decisions`, 1 `verdict_snapshot` call, and 11 calls of Executor's test-only `execute`/`evaluate_expr`, which do not exist in a non-test toron-core;
    - wendelon_evidence_store.rs: 2 calls, `record_decision` and `record_probe_linearity_fence`;
    - 3 literals of `#[non_exhaustive]` structs.
  - **Rounds 2 to 5:** the same move applied to the draft impl, plus in-place builds and tests of the draft. Round 2 found that the B shape fails on `SeedWitnesses` and `TimestampParseError`. It also found that gating Executor's test-only methods drags a test-only interpreter into the feature build: 71 errors in exec.rs and exec/expr.rs. Rounds 3 to 5 settled the guards and warnings. Results are under Verification.
- **What 0766 could not see.** Four production items fail in B's shape and are not in 0766's lists:
  - OptimizerEvidenceMode::as_str and OptimizerEvidenceState::as_str (binder/runtime_evidence.rs:41, :59), called by network/observability.rs. S4-D listed `status_snapshot` as private, so the type of `status` was unknown and its `as_str` calls were never checked. That is the same masking 0766 found for CTAS.
  - SeedWitnesses (canonical_expression.rs:206), named by coordinator.rs:3161-3166, and TimestampParseError (timestamp.rs:17), named by daemon.rs:1251 and :1278. These are the types in the signatures of 0766's D1 items seed_witnesses, parse_session_timezone and parse_explicit_timestamptz. 0766's B-view lint ran in toron, where canonical_expression and timestamp are private root modules, so `private_interfaces` could not fire. At B both modules are `pub` in toron-core.

  By 0766's own rule (a non-`pub` link, so widening adds no toron path), all four belong to its D1. They are closed here (D7).

## Decision

- **D1. The feature.** toron's manifest gains `adapter-test-support = []`.
  - Nothing enables it at A except an explicit `--features` or the workspace feature matrix.
  - At B it moves to toron-core's manifest, and toron's `[dev-dependencies]` entry on toron-core enables it (the split's Q2).
- **D2. The facade, adapter_test_support.rs, a new core file.**
  - **At A:** lib.rs declares it behind the gate `#[cfg(any(test, feature = "adapter-test-support"))]`, as `pub(crate) mod adapter_test_support;` with `#[cfg_attr(not(test), allow(unused_imports))]`. In a feature-on non-test build nothing uses the crate-private facade.
  - **At B:** toron-core's lib.rs declares it behind the same gate as `pub mod`, without the allow. Toron's tests reach it through `#[cfg(test)] use toron_core::adapter_test_support;`. Toron never re-exports it.
  - **Its content:** a module doc saying it is adapter test wiring, not toron or toron-core API, with no stability promise; then one explicit `pub use crate::binder::test_helpers::{...}` of 47 names:
    - the 14 binder helpers adapter tests call (ADR 0760 H1);
    - the 9 evidence names wendelon_evidence_store's tests construct: OptimizerDecisionKind, OptimizerDecisionOutcome, OptimizerEvidenceMode, OptimizerEvidenceState, OptimizerProbeLinearityConsumer, OptimizerRuntimeVerdictClass, OptimizerRuntimeVerdictKey, OptimizerRuntimeVerdictProvenance and ProbeLinearityFence;
    - the 6 flush checks (ADR 0761);
    - 15 binder-trace items (D5);
    - 3 test-access functions (D3).
  - **Differences from the split's list, each because no adapter test names the item:**
    - representative_estimate_batches is called only by assert_estimates_cover_encoded_payload;
    - EvidenceAndAdds appears only in the checks' signatures;
    - bind_with_trace and JoinStrategyDecisionReason are D5's;
    - Executor's test-only methods are D6's.

    Exporting an unnamed item would warn `unused_imports` in every test build.
- **D3. binder/test_helpers.rs, a new child of binder.** binder.rs mounts it behind the gate as `pub(crate) mod test_helpers;`, with `#[cfg_attr(not(test), allow(dead_code))]` at A. As a child of binder it keeps binder's private items. It holds:
  - **27 items moved from binder/tests.rs, bodies unchanged:**
    - the 15 helpers: assert_estimates_cover_encoded_payload (:7719), auto_broadcast_config (:20625), representative_estimate_batches (:22290), optimizer_runtime_verdict_rows (:22397), optimizer_runtime_verdict_count (:22586), optimizer_runtime_verdict_kind_count (:22630), field_names (:23432), star_order_execution_fixture (:25431), snowflake_order_execution_fixture (:25449), execute_star_order_query (:25734), normalized_i64_rows (:25777), schema_signature (:25808), non_optimal_star_order_project_sql (:25879), non_optimal_snowflake_order_project_sql (:26149), preferred_star_order_project_sql (:26196);
    - the 12 private functions they call: seed_table_optimizer_facts, star_join_order_catalog, hash_star_join_order_catalog, snowflake_join_order_catalog, register_snowflake_join_order_tables, seed_snowflake_join_order_facts, seed_star_join_order_facts_with_bytes, star_order_storage_batches, snowflake_order_storage_batches, record_batch_i64, write_star_order_table, named_descriptor.

    Visibility: the 14 exported helpers are `pub` (a `pub use` cannot re-export a `pub(crate)` item, E0364). representative_estimate_batches and the 12 are `pub(super)`.

    binder/tests.rs stays `cfg(test)`. It gains `use super::test_helpers::*;` and drops 6 imports only the moved items used (QueryId, SessionId, StorageWrite, TenantId, WriteRequest, BinaryArray). It also drops ADR 0761's runtime_evidence_tests alias (:25-26), whose one user, wire_tests.rs, now names the facade.
  - **D5's binder-trace assertions.**
  - **Test access:** verdict_snapshot, record_decision and record_probe_linearity_fence. Each is a free function taking `&OptimizerRuntimeEvidence` and delegating to the method, which keeps its `pub(crate)` and its body. This is 0766's adapter_access pattern for test-only callers.
  - **Re-exports from their defining modules:** the 9 evidence names and the 6 checks. None goes through a `pub(crate)` alias.
  - **The gate flips** on the two `cfg(test)` binder methods the helpers call, Binder::new (binder.rs:659) and Binder::bind_plan (:1107). Each gets `allow(dead_code)` at A, as above. That is the whole cfg(test) closure. Split r3's lower bound also named local_only_with_window_id, but the feature-on build does not reach it (probe round 2), so it keeps its gate.
- **D4. binder/runtime_evidence/test_checks.rs, a new child of runtime_evidence.** runtime_evidence.rs mounts it behind the gate as `pub(super) mod test_checks;`, with the A-only `allow(dead_code)`.
  - It takes 11 items from runtime_evidence's inline tests, bodies unchanged: EvidenceAndAdds, the 6 checks, star_missed (:1786), assert_conflict_latched (:2333), flush_lane (:2436) and LANES (:2475).
  - EvidenceAndAdds and the checks are `pub`, and star_missed is `pub(super)`. The inline tests import star_missed back, and the other two helpers stay private.
  - OptimizerRuntimeEvidence's `state` stays private, and the inline tests stay `cfg(test)`.
  - runtime_evidence.rs's one test-only import, `use nilket_primitives::schema::WriteStatus;` (:8-9), stays where it is. Its gate goes from `#[cfg(test)]` to the 0767 gate, and test_checks reaches it through `use super::*`.
- **D5. ADR 0133 D2 stands: the binder-trace assertions move into core.** lib.rs's tests read OptimizerTrace's `join_decisions` and match JoinStrategyDecisionReason. Exporting them would make OptimizerTrace, DecisionReceipt, JoinStrategyDecisionReason and HashByDefaultReason toron-core API under the feature, against ADR 0133 D2 ("never a public API or wire type") and optimizer.rs:261 and :275's pins. Instead:
  - **8 assertion helpers move verbatim** into binder/test_helpers.rs from lib.rs's tests (:5785-5962):
    - assert_range_disjoint_child_join_binds_parent_as_estimated_broadcast;
    - assert_skewed_hot_key_binds_as_estimated_broadcast and assert_skewed_hot_key_binds_without_estimated_broadcast;
    - assert_range_skew_binds_as_estimated_broadcast and assert_range_distribution_binds_without_estimated_broadcast;
    - assert_multi_key_group_top_k_binds_without_estimated_broadcast, assert_multi_key_group_ndv_binds_without_estimated_broadcast and assert_multi_key_group_hot_cold_binds_without_estimated_broadcast.

    The 4 PlannerConfig functions they call move with them: range_distribution_hash_config, multi_key_group_top_k_hash_config, multi_key_group_ndv_hash_config and multi_key_group_hot_cold_hash_config. The execution halves of lib.rs's tests also use these 4, through the facade. Each helper takes `&LogicalPlan` and `&dyn Catalog`, both public.
  - **3 inline trace blocks become 3 new helpers** with the same statements, messages and order, now taking the plan, catalog and config as parameters:
    - assert_plan_mixes_broadcast_and_hash, from mixed_strategy_star_actuates_and_executes_distributed (:908-916);
    - assert_stale_uniform_parent_binds_as_left_estimated_broadcast and assert_co_hot_parent_hashes_without_estimated_broadcast, from co_hot_join_recovers_skew_and_hashes_without_replay (:1314-1329, :1349-1365).
  - **Unchanged:** lib.rs's distributed tests call the helpers where the blocks were. Their execution halves are untouched. bind_with_trace, OptimizerTrace and JoinStrategyDecisionReason stay `pub(crate)`.
  - **Rejected: export with a 0133 amendment.** It is larger: four types, their fields and an amendment. It also makes the trace's shape an API.
- **D6. The legacy executor's tests move into core.** Six lib.rs tests drive Executor::execute and Executor::evaluate_expr, which are `#[cfg(test)] pub` (exec.rs:440, exec/expr.rs:64). They name no adapter item:
  - single_process_ir_execution_counts_filtered_rows (:114), filter_null_semantics_count_expected_rows (:197) and morsel_execution_is_deterministic (:257);
  - experimental_linear_regression_kernel_executes_under_legacy_path (:6232), stable_quantile_refuses_the_legacy_equal_weight_execution_path (:6272) and experimental_time_bucket_kernel_executes_under_legacy_path (:6302).

  They move verbatim to exec/tests/legacy_executor.rs, mounted by one line, `mod legacy_executor;`, inside exec.rs's inline `mod tests`. exec.rs goes from 7,594 to 7,595 lines, under its 7,597 cap.
  - Their names become `exec::tests::legacy_executor::*`, and the lane's expected list changes by exactly these 6 paths.
  - Executor's two methods are unchanged.
  - **Rejected: gating them under the feature.** Their bodies reach exec.rs's test-only interpreter: `cfg(test)` imports, aggregate-state helpers, cast_to_f64, grouped_aggregate, legacy_scan_table_pin. That was 71 errors in probe round 2, so the feature would compile a second executor.
- **D7. Widened `pub(crate)` → `pub`, each on a declaration whose module is not `pub` in toron, so no toron path is added.**
  - **(a) Named by the facade's or the delegates' signatures:**
    - binder/decision_log.rs: :19 OptimizerDecisionDeclineReason (OptimizerDecisionOutcome::Declined's payload), :30 OptimizerDecisionOutcome, :66 OptimizerRuntimeDecisionKey, :73 OptimizerProbeLinearityConsumer, :79 OptimizerProbeLinearityFenceKey, :93 OptimizerRuntimeVerdictRow;
    - binder/join.rs:221 ProbeLinearityFence.

    Their fields keep their visibility.
  - **(b) Completing 0766's D1, production:**
    - OptimizerEvidenceMode::as_str (binder/runtime_evidence.rs:41) and OptimizerEvidenceState::as_str (:59). Their owners are `pub enum`s that toron does not export: binder.rs re-exports them only `pub(crate)` and only for tests.
    - SeedWitnesses (canonical_expression.rs:206) and TimestampParseError (timestamp.rs:17), struct declarations only.

    With these, the B-shaped toron lib build has no errors (Verification).
- **D8. binder.rs's crate-level test aliases go, because their users move to the facade.**
  - The `#[cfg(test)]` decision_log alias (:83-87) and the `#[cfg(not(test))]` block 0766 added (:88-92) merge into one unconditional `pub(crate) use self::decision_log::{…}` of 0766's 4 names, which adapter_access still needs.
  - `pub(crate) use self::join::JoinStrategyDecisionReason;` (:100) goes. Its one user was lib.rs's tests (D5).
  - The `#[cfg(test)]` ProbeLinearityFence alias (:102-103) and the OptimizerEvidenceMode/State alias (:114-115) go.

  Binder's own children still reach these names through binder's private globs. binder.rs goes from 6,489 to 6,484 lines, and adr176_binder_root_is_bounded's 6,489 is unchanged.

  This departs from split r3, which kept :84, :98 and :110 as `cfg(test)` aliases. Once their users import from the facade, the aliases have no user and would warn `unused_imports` in every test build.
- **D9. Three `#[non_exhaustive]` literals in adapter tests use the public constructors:**
  - coordinator/delete.rs's test (:241-246), DeleteRowsOutcome::new(0, 0, 0, 0);
  - coordinator_adr629_tests.rs: :67 WriteOutcome::new(rows), and :82 DeleteRowsOutcome::new(1, 1, 0, 0).
- **D10. Re-paths.** These change only call or import paths:
  - coordinator/binder_tests.rs imports from `crate::adapter_test_support` (and its module doc says so);
  - wendelon_evidence_store/wire_tests.rs has `use crate::adapter_test_support as runtime_evidence_tests;`, so its six call sites keep their text;
  - wendelon_evidence_store.rs's tests import the 9 names from the facade and call `adapter_test_support::record_decision(evidence, …)` and `record_probe_linearity_fence(evidence, …)`;
  - lib.rs's tests import D5's 15 items and verdict_snapshot. They drop the imports that only moved code used (JoinStrategyDecisionReason, bind_with_trace, Catalog, Float64Array, MorselId).
- **D11. Guards updated in step.** Each keeps its intent.
  - **binder_decomposition.rs, adr176_binder_source_concatenates_submodules.** Its exact file list gains src/binder/runtime_evidence/test_checks.rs (it sorts before runtime_evidence.rs) and src/binder/test_helpers.rs.
    - support.rs's binder_source_files classifies only tests.rs and tests/ as test files, so both new files are read as binder source. Every other binder-source guard passed with them in it (round 5).
  - **evidence_store_seam.rs.** Its permitted test-only import pair, `#[cfg(test)]` + the WriteStatus import, becomes TEST_SUPPORT_GATE + the same import (D4). It changes in three places: the pair check, its message, and the ungated-import control. The control still strips the gate and must still be caught.
  - **4 declaration markers that name D7's new text:**
    - optimizer.rs:1010 `pub(crate) fn assert_estimates_cover_encoded_payload` → `pub fn`;
    - optimizer_accrual.rs:250 `pub(crate) struct OptimizerRuntimeDecisionKey` and :1489 `pub(crate) struct OptimizerRuntimeVerdictRow` → `pub struct`;
    - optimizer_probe_linearity.rs:84 `binder.contains("pub(crate) enum ProbeLinearityFence")` → `pub enum`.
  - **core_boundary.rs's CORE_FILES** gains adapter_test_support.rs (27 → 28). The other three new files are under CORE_DIRS (binder/, exec/).
  - **The pin scan's other literals stand.** The scan covered every test literal naming a D7 item, a moved function, `record_decision`, `record_probe_linearity_fence`, `verdict_snapshot`, `WriteStatus` or `mod tests;` (139 lines). Those that pin text still hold, including optimizer_accrual.rs:2350's `pub(crate) fn record_decision`.
  - **The five `verdict_snapshot()` negatives keep their text.** They are optimizer_accrual.rs:541 (planning sources), :1655 (resolver) and :2135 (report), optimizer_decision_conflicts.rs:122 and optimizer_memo_admission.rs:112. Each reads a production block. A call of the new delegate there, `verdict_snapshot(&…)`, would not match them. But the delegate exists only under `#[cfg(any(test, feature = "adapter-test-support"))]`, and no normal edge enables the feature (Verification). So a production call fails toron's default build, which the packet runs; at B it fails toron-core's feature-off build too. Unlike 0766's status_snapshot, which is unconditional, the delegate needs no text guard. Rejected: tightening the five literals to `verdict_snapshot(`. That changes five guards to catch what the compiler already refuses.

## Probe results (unsealed, on the draft impl)

### Round 5
- **A-side, in place:**
  - `cargo check -p toron --lib`, `--lib --features adapter-test-support` and `--tests`: no errors. The only warnings are main's, in files this ADR does not touch: distributed/cancellation.rs, distributed/task.rs, exec/join/streaming.rs's adr589_plain_write, and three in tests/sql_listener_test.rs.
  - `cargo rustc -p toron --lib --features adapter-test-support -- -D private_interfaces -D private_bounds`: clean.
  - `cargo test -p toron --lib`: 2085 passed, 0 failed, 2 ignored. The 6 tests run as `exec::tests::legacy_executor::*`, and the wire and binder adapter tests run through the facade.
  - `cargo test -p toron --test architecture_test`: 2165 passed, 1 failed. The failure is adr176_no_runtime_or_wire_surface_change, which runs `git status` and fails in a tree without .git. The build packet runs it in the committed checkout.
- **B-shaped, scratch:**
  - `cargo rustc -p toron-core --lib --features adapter-test-support -- -D private_interfaces -D private_bounds`: no errors, no warnings.
  - `cargo check -p toron --lib`, `-p toron --tests` and `--workspace --all-targets`: no errors. The warnings are main's, plus one from the probe's own generated lib.rs: `use toron_core::{aggregate_kernel, cast_support, date32, scan_trace, similar_to, temporal_format, timestamp};` (lib.rs:33), of which only scan_trace and timestamp are used.
  - Round 5's B shape is not the qualifying shape: it kept toron's transient feature and the five A-only allows, and that uncleaned import.

### Round 6: the qualifying B shape
This is the shape the build packet repeats:
- round 5's B shape;
- toron's lib.rs imports only `use toron_core::{scan_trace, timestamp};`;
- toron's manifest no longer declares adapter-test-support (only its dev edge to toron-core enables it);
- the five A-only `cfg_attr(not(test), allow(…))` lines are removed (the facade mount's is never written in toron-core).

Results:
- **toron-core:** `cargo rustc -p toron-core --lib --features adapter-test-support -- -D private_interfaces -D private_bounds` and `cargo check -p toron-core --lib` (feature off): no errors, no warnings. So without the A-only allows, the feature-on non-test build has no dead code.
- **toron:** `cargo check -p toron --lib`, `--lib --all-features`, `--tests`, and `--workspace --all-targets`: no errors. Every warning is one of main's six, with streaming.rs's now reported in toron-core.
- **toron lib tests:** `cargo test -p toron --lib`: 628 passed, 0 failed. This includes the 6 coordinator::binder_tests, the 6 wire_tests, the 5 wendelon_evidence_store tests and lib.rs's distributed tests, all through toron-core's facade. It is informative: B's packet owns the B-side lanes.
- **A, `cargo check -p toron --lib --all-features`:** no errors; main's two warnings.
- **toron-core `--all-features`** fails in aws-lc-rs's build script: `fips` and `non-fips` are mutually exclusive. That is B's manifest (S4-D's shape), not this ADR's.
- **25 downstream probe crates.** Each is its own workspace with a copy of the lockfile, so no dev-dependency feature unifies into it. A probe counts only on errors in its own crate, with zero errors in dependencies, and the readout checks both:
  - toron-core with the feature: a `use` of all 47 names compiles;
  - toron-core without the feature: `adapter_test_support` is absent (E0432);
  - `toron_core::binder::test_helpers` is private with the feature (E0603) and absent without it (E0432);
  - verdict_snapshot, record_decision and record_probe_linearity_fence on OptimizerRuntimeEvidence: E0624 with the feature and without it;
  - B toron: `toron::adapter_test_support` and `toron::binder::test_helpers` are absent (E0432). Of the D7 items, the 9 under `toron::binder` are absent (E0432), and `toron::canonical_expression::SeedWitnesses` and `toron::timestamp::TimestampParseError` are private (E0603);
  - A toron: `toron::adapter_test_support` is private with toron's feature (E0603) and absent without it (E0432).

## S4 handoff
- **B:**
  - toron-core's lib.rs declares adapter_test_support behind the gate as `pub mod`;
  - toron gains `#[cfg(test)] use toron_core::adapter_test_support;`;
  - the feature moves to toron-core, and toron's [dev-dependencies] entry enables it;
  - B removes the A-only `cfg_attr(not(test), allow(…))` attributes: the facade mount, test_helpers, test_checks, Binder::new and Binder::bind_plan;
  - toron's private-module import names only the modules toron uses (round 6: scan_trace and timestamp);
  - B's packet proves toron no longer declares the feature (split r3), and runs this packet's qualifying B-shaped check and downstream probes on the real move.
- **0768:** core tests that read files by path, and core tests' fixture roots (H3). Unchanged from the split.

## Verification
- **No build** (the plan packet, then the build packet):
  - the change set is exactly:
    - the 25 paths of the draft: 1 manifest; 18 source files, 4 of them new and 14 changed; 6 architecture guards (D11);
    - this record;
  - every moved block is token-identical to its source, apart from:
    - its first line's visibility;
    - one indentation level where it leaves an inline module;
    - D5's three new helpers, whose statements match the blocks they replace.

    The build packet's classifier proves it.
  - the facade lists the 47 names and nothing else;
  - D7's declarations read `pub(crate) ` at the base;
  - no D7 item is under ir.rs:19, ir.rs:20 or distributed/task.rs:13's public globs;
  - the line ceilings hold: binder.rs 6,484/6,489 and exec.rs 7,595/7,597.
- **Build** (bigfoot, one sealed packet), with each probe result to reproduce:
  - **A-side:**
    - `cargo check -p toron --lib` (round 5: clean), and `--lib --all-features` (round 6: clean);
    - `-p toron --lib --features adapter-test-support`, a non-test build: no errors, and no warnings beyond main's;
    - `-p toron --tests`;
    - `cargo rustc -p toron --lib --features adapter-test-support -- -D private_interfaces -D private_bounds` (clean).
  - **B-shaped, the qualifying shape of round 6, on a scratch tree that is never committed:** the move generator, D3's 28 tokens of 0766 (bview), adapter_access `pub`, the facade `pub` in toron-core, the feature only in toron-core and enabled by toron's dev edge, toron's transient feature removed, the five A-only allows removed, and the cleaned private-module import. Then:
    - `cargo rustc -p toron-core --lib --features adapter-test-support -- -D private_interfaces -D private_bounds`, and `cargo check -p toron-core --lib` with the feature off;
    - `cargo check -p toron --lib`, `--lib --all-features`, `-p toron --tests`, and `--workspace --all-targets`.

    Each must show no error and no warning beyond main's (round 6).
  - **Downstream probes:** round 6's 25 crates, each in its own workspace, with its expected verdict: the 47-name import with the feature, absence without it, E0624 on the three delegated methods with and without it, and the toron-path probes for the facade, test_helpers and every D7 item, (a) and (b). One rule judges them all: only errors in the probe's own crate count, and a dependency error voids the probe. The packet also runs the A-side toron-path probes on A itself, for the facade, test_helpers and every D7 item, with toron's feature on and off.
  - **Feature edges:** `cargo metadata` shows no normal dependency edge enabling toron's adapter-test-support. The feature matrix gains toron/adapter-test-support. ws-matrix stays clean apart from its pinned error, and `cargo check -p toron --lib --all-features` passes.
  - **The nilket lane** with the full toron, toron-tpch and wendelon suites. The expected test list differs from main's by exactly D6's 6 renamed paths, and the totals are equal.
  - fmt, clippy (compared with the base, as 0766's packet did), and the architecture tests, including adr176_no_runtime_or_wire_surface_change, which needs a git checkout;
  - **the evidence-seam controls**, run by the guard itself: the ungated import, two added client imports, and a counter call off the store must each be caught.

## Out of scope
- Moving a file to another crate, adding a crate, or changing any public path.
- Core tests' location dependence (0768).
- B's shims, manifests and resolver.
