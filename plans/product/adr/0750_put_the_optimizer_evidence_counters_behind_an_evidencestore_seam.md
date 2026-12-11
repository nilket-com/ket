# ADR 0750: put the optimizer evidence counters behind an EvidenceStore seam

## Decision and scope

This is step S2 of ADR 0748 (extract toron-core with existing behaviour preserved). binder/runtime_evidence.rs is bound for toron-core, but today it calls the Wendelon client itself. After S2 its four flushes and its refresh call an `EvidenceStore` trait, and the counter-backed implementation lives in a new toron adapter file. Files stay in the toron crate; moving them is S4.

S2 changes no counter key byte, no call order, no delta, no error text, no classification and no status transition. It adds one declared public API delta (D4), which is additive except for one named inference break.

**Approval:** the step plan was reviewed in three rounds and approved 3/3 by Claude, Codex and Gemini (round 3, seal 58108b3d7d71). Amendment 1, after the first S2 run, was approved 3/3 (round 4, seal a3aa401830c7). S2 is one packet, with its own sealed build packet and its own vote.

Facts were read at main aac9f8c2. Those marked * were re-read by the author for a design decision.

## Corrections to ADR 0748's S2 facts
1. **The test count is 28, not 27.** S0 added `counter_key_matrix_is_pinned_as_strings`. The S1-C r2-run1 receipt (product-ci-nilket.log) lists 28 distinct `binder::runtime_evidence::tests::` cases, all ok*. S2's acceptance names all 28.
2. **The boundary today:**
   - runtime_evidence.rs imports `wendelon::schema::{TenantId, WriteStatus}` (:8*) and `wendelon_client::{Client, ClientError, WriteOptions}` (:9*).
   - `DurableEvidenceBinding` (:125-139*) holds an `Arc<Client>`, a TenantId and a flush timeout.
   - Each of the four flushes calls `binding.client.counter_fetch_add(tenant, key, delta, WriteOptions::default())` inside `tokio::time::timeout(binding.flush_timeout, ..)`. They are flush_decision_deltas :423, flush_probe_linearity_deltas :484, flush_window_deltas :545 and flush_keys :606*.
   - refresh_durable_cache (:668*) calls `counter_read` for the verdict, decision, probe-linearity and window key families, in that order, and stops at the first error.
3. **Classification today** is the same in all four flushes (:443-479*):
   - `Ok(receipt)`: acknowledge with `receipt.current_value`;
   - `WriteFailed { COUNTER_REPLICATION_UNSUPPORTED }`: latch replication-unsupported, with the text `counter fetch-add failed with status <status.as_str()>`;
   - `WriteFailed { WRITE_KEY_CONFLICT }`: drop as conflicting, with the same text form;
   - `MutationStopped { WRITE_OPERATION_EXPIRED, .. }`: drop as expired, with the same text form;
   - any other ClientError: drop as ambiguous, with ClientError's Display as the text;
   - a timeout: drop as ambiguous, with the text `counter fetch-add timed out`.

   In the refresh, any read error calls `mark_refresh_failed(Display)` and the report is failed. An absent counter maps to zero through `value.unwrap_or(0)`.
4. **The write id is allocated inside `Client::counter_fetch_add`** (wendelon-client lib.rs:1621-1622*), so the retries of one add share it. S0's transport recorder counts those retries in its `retries` case. All of that stays below the seam.
5. **Who builds the binding:**
   - daemon.rs:279-285*;
   - tests/wendelon_storage_execution_test.rs:1176*;
   - evidence_counter_boundary.rs:723*;
   - the unit tests' `conflicting_evidence` and `evidence_answered` (runtime_evidence.rs:2646 and :2753*), which build a real `Client` over a scripted transport.

   The public path is `toron::binder::DurableEvidenceBinding` (binder.rs:99*). No other workspace crate names it, `with_wendelon` or `OptimizerRuntimeEvidence`*.
6. **Eight architecture test files read runtime_evidence.rs as text*.**
   - Two needles name a Wendelon status inside flush_keys: optimizer_accrual.rs:1925* and :2362*, both `flush.contains("COUNTER_REPLICATION_UNSUPPORTED")`.
   - Every other needle S2 could touch stays true. These are:
     - `.counter_fetch_add(` and `.counter_read(` present (:1922-1923);
     - one `counter_fetch_add` per flush block (:1924, :2276-2278, :2330, optimizer_probe_linearity.rs:262, optimizer_decision_conflicts.rs:140);
     - `value.unwrap_or(0)` in the refresh (:1890, :2293);
     - the window-refresh needles (optimizer_evidence_window.rs:91-97);
     - the raw counter-frame guard over src/ (:1929-1942).
   - binder_decomposition.rs:30-47* pins the exact list of binder files.
7. **S0's counter fixtures were recorded at the transport.** They are tests/fixtures/behaviour/counter_{key_matrix,trace,refresh,readback,unavailable}.txt*, so they observe the counter-backed path whatever sits above it.
   - counter_trace.txt holds a `retries` case and seven `trace.N.<segment>` cases*.
   - counter_refresh.txt holds the refresh report and the three result digests*.

## Decisions
- **D1, the trait.** It is declared in runtime_evidence.rs, which is core-bound. No new binder file is added, so binder_decomposition's list holds.
  ```rust
  #[async_trait::async_trait]
  pub trait EvidenceStore: Send + Sync {
  	async fn counter_fetch_add(&self, key: &[u8], delta: u64) -> Result<u64, EvidenceStoreError>;
  	async fn counter_read(&self, key: &[u8]) -> Result<Option<u64>, EvidenceStoreError>;
  }
  ```
  - Fetch-add returns the counter's value after the add (today's `receipt.current_value`).
  - Read returns None for an absent counter, and runtime_evidence keeps `value.unwrap_or(0)`.
  - The tenant, the write options and write-id allocation belong to the adapter.
  - The keys are today's bytes from the `*_counter_key` functions, which are unchanged and pinned by S0.
  - async-trait is already a toron dependency (Cargo.toml:20*), and toron's storage traits already use it.
- **D2, the error is classified, not wrapped.**
  ```rust
  pub enum EvidenceStoreError {
  	ReplicationUnsupported { detail: String },
  	WriteKeyConflict { detail: String },
  	WriteOperationExpired { detail: String },
  	Other { detail: String },
  }
  ```
  - It derives `Debug, Clone, PartialEq, Eq` and `thiserror::Error` (toron already depends on thiserror 2), with `#[error("{detail}")]` on every variant, so Display is `detail` and `std::error::Error` is implemented.
  - The adapter decides which variant a ClientError is, because that is Wendelon's meaning. runtime_evidence decides what each variant does (latch, drop as conflicting, drop as expired, drop as ambiguous): today's policy, unchanged.
  - `detail` is exactly today's text:
    - `counter fetch-add failed with status <status.as_str()>` for the three named kinds;
    - ClientError's Display for Other;
    - every read error is Other with ClientError's Display.
  - No typed source chain is kept. Nothing downcasts an evidence error; only its text reaches `last_error`.
  - **Rejected:** a boxed `dyn Error`. Core would have to downcast it to classify it, and that needs ClientError.
- **D3, the timeout stays in core.** runtime_evidence keeps `tokio::time::timeout(flush_timeout, store.counter_fetch_add(..))` and its `counter fetch-add timed out` text. On a timeout, dropping the boxed future cancels the client call, just as dropping today's future does.
- **D4, the binding and the constructors.** This is S2's one declared public API delta. Every workspace caller (fact 5) compiles unchanged; one external call shape does not (below).
  - **Core:** `#[derive(Clone)] pub struct EvidenceStoreBinding { store: Arc<dyn EvidenceStore>, flush_timeout: Duration }`, with `pub fn new(store: Arc<dyn EvidenceStore>, flush_timeout: Duration) -> Self`. It derives Clone because the five existing `self.binding.clone()` paths (the four flushes and the refresh) stay as they are. `OptimizerRuntimeEvidence::binding` becomes `Option<EvidenceStoreBinding>`.
  - **Core:** `OptimizerRuntimeEvidence::with_store(binding: EvidenceStoreBinding) -> Arc<Self>`, with today's with_wendelon body.
  - `with_wendelon(binding: DurableEvidenceBinding)` becomes `with_wendelon(binding: impl Into<EvidenceStoreBinding>)`, which calls with_store. All the callers in fact 5 pass a `DurableEvidenceBinding` value and compile unchanged.
  - **The inference break, declared:** with the concrete parameter, `with_wendelon(x.into())` compiles because the expected type picks the target of `into()`. With `impl Into<EvidenceStoreBinding>`, that target is ambiguous, because DurableEvidenceBinding and EvidenceStoreBinding both qualify, so such a call no longer compiles. No workspace caller uses that shape (fact 5). The migration is to pass the value itself: `with_wendelon(binding)`.
  - **Adapter:** `DurableEvidenceBinding` moves to the adapter file and keeps its fields, its derive and `new(Arc<Client>, TenantId, Duration)`.
    - `impl From<DurableEvidenceBinding> for EvidenceStoreBinding` wraps the client and the tenant in a `WendelonEvidenceStore`.
    - binder.rs:99 re-exports DurableEvidenceBinding at today's path, and adds `EvidenceStore`, `EvidenceStoreError` and `EvidenceStoreBinding` to the public re-exports.
  - **Why:** in S4 runtime_evidence moves to toron-core, which cannot name Client. So a binding that holds a Client cannot be core's. A From impl from a toron type into a core type still satisfies the orphan rule after S4.
  - **Rejected:**
    - keeping with_wendelon concrete over the adapter type, because core would then import the adapter;
    - renaming or removing with_wendelon, which is a public path change ADR 0748 puts out of scope;
    - an extension trait carrying with_wendelon, because every caller would have to import it.
  - **ADR 0748 says out of scope:** "any API change beyond the declared StorageError payload delta". This decision amends that line with the delta above, including the inference break, and the vote on this ADR approves the amendment.
- **D5, the adapter: src/wendelon_evidence_store.rs, a private module of lib.rs.** It holds:
  - `pub(crate) struct WendelonEvidenceStore { client: Arc<Client>, tenant_id: TenantId }`, with its EvidenceStore impl, which calls with `WriteOptions::default()`;
  - `DurableEvidenceBinding` and the From impl;
  - `fn classify_counter_add_error(ClientError) -> EvidenceStoreError`, which holds fact 3's arms in today's order.

  ADR 0748 places "the counter-backed EvidenceStore implementation" in toron. S3's source guard will classify this file as adapter.
- **D6, runtime_evidence's imports and tests.** Its production items no longer import or name wendelon or wendelon_client. The only exceptions are the two `#[cfg(test)]` imports below, which compatibility check 7 permits by exact text.
  - Its unchanged tests reach DurableEvidenceBinding, TenantId and WriteStatus through `use super::*`, and production no longer uses them*. They come back as two `#[cfg(test)]` imports, each with its attribute on its own line, as rustfmt lays them out: `use crate::wendelon_evidence_store::DurableEvidenceBinding;` and `use wendelon::schema::{TenantId, WriteStatus};`. The latter goes through wendelon because toron does not depend on nilket-primitives. Clippy's unused-import lint under `-D warnings` fails on any extra one, and the compiler fails on any missing one.
  - The tests module, from `mod tests {` to the end of the file, is byte-identical to the base, and the packet checks this.
  - These 28 tests exercise core and the adapter together through a real Client. Their final home is for S3 or S4.

## Compatibility evidence (ADR 0748 item 4)
1. **The 28 runtime_evidence tests** pass by name, and the tests module is byte-identical (D6).
2. **At the transport:**
   - S0's `evidence_counter_boundary` test runs against the adapter with its existing lines unchanged;
   - the capture rerun into an empty root must equal counter_trace, counter_refresh, counter_readback and counter_unavailable byte for byte.

   That is the adapter's final-values equality and the unavailable-backend fixture.
3. **At the seam, a new test:** `evidence_store_sequence`. It is added to evidence_counter_boundary.rs, and only lines are added. It runs the same corpus and segments, inside one window with the same rollover retries, through `with_store` and a recording in-memory EvidenceStore fake:
   - **The fake:** BTreeMap counters. Fetch-add returns the new value, and read returns the stored value or None.
   - **Required:**
     - the setup refresh reads every matrix key;
     - each segment's recorded (operation, key name, delta) list equals the committed counter_trace.txt case `trace.N.<segment>`;
     - the fake's final value for every matrix key equals counter_readback.txt;
     - the refresh report and the result digests equal counter_refresh.txt.
   - **Not compared:** the `retries` case. Write ids and resends live below the seam.
   - **Read-only:** the test reads the committed files under tests/fixtures/behaviour/ by their path from `CARGO_MANIFEST_DIR`, whatever `NILKET_FIXTURE_CAPTURE_DIR` says. It writes no capture file and does not use `FixtureFile` or `read_fixture`, since in capture mode `read_fixture` reads the capture root that the S0 test is writing. So the S0 capture command, which runs every test in the module, has one writer.
4. **The adapter's classification, a new table test in the adapter file.** Each of these inputs must give its expected variant and detail text, the detail checked against today's literal format:
   - `WriteFailed` with COUNTER_REPLICATION_UNSUPPORTED, with WRITE_KEY_CONFLICT, and with any other status;
   - `MutationStopped` with WRITE_OPERATION_EXPIRED, and with any other status;
   - `Io`;
   - read errors, both `Io` and `WriteFailed` with COUNTER_REPLICATION_UNSUPPORTED, which must each map to Other with ClientError's Display. That proves reads do not go through `classify_counter_add_error`.
5. **The two flush arms no existing test drives.** Today's unit tests drive the conflict, expired and catch-all arms through the flushes, but they reach replication-unsupported and the timeout only by calling the latch and drop functions directly. A new `#[cfg(test)] mod tests` in src/wendelon_evidence_store.rs (outside the byte-identical module, and in no binder file, so binder_decomposition's exact list holds) builds handles through `with_store` over a scripted fake EvidenceStore. Each case uses its own fresh handle and seeds through one existing `record_*` call with ordinary (not demoted) provenance. Each such call queues exactly two deltas, a lifetime one and a window one (runtime_evidence.rs:286-384*), so `pending_deltas` starts at 2. Each case flushes one lane (verdict through flush_keys, decision, probe-linearity, or window) and requires:
   - **A fake answering `ReplicationUnsupported`:**
     - exactly one store call, for the attempted key;
     - `status_snapshot()` then shows mode Degraded and state ReplicationUnsupported;
     - `pending_deltas` 1 (the other lane's delta stays pending), `dropped_deltas` 1 and `ambiguous_deltas` 1;
     - `last_error` equal to the fake's detail.

     A second `record_*` call and a flush of the same lane then make no store call.
   - **A fake whose fetch-add never completes, with a 10 ms flush timeout:**
     - exactly one store call, for the attempted key;
     - state Unavailable, with mode still Durable: one failure is below the three-failure circuit breaker (UNAVAILABLE_CIRCUIT_BREAKER_FAILURES), so the circuit stays closed;
     - `pending_deltas` 1, `dropped_deltas` 1 and `ambiguous_deltas` 1;
     - `last_error` equal to `counter fetch-add timed out`.

     The delta is not retried: a second flush of the same lane makes no store call. Because the circuit is still closed, this shows the delta was dropped, not blocked.

   The expected values are those today's functions set: the replication latches (runtime_evidence.rs:1114-1180*) and drop_ambiguous_in_flight and its siblings (:930-1007*).
6. **Key bytes:** counter_key_matrix.txt and the pinned-strings test are unchanged.
7. **A new architecture test, `evidence_store_seam_keeps_runtime_evidence_off_the_client`,** in a new architecture module, tests/architecture/evidence_store_seam.rs (Amendment 1). The name is semantic, as adr076_architecture_modules_are_semantic_not_adr_numbered requires of modules. It checks runtime_evidence.rs's production items: the text above `mod tests {`, minus D6's permitted test-only imports.
   - **The permitted imports** are exactly two, each a `use` line directly after its own `#[cfg(test)]` line:
     - `use crate::wendelon_evidence_store::DurableEvidenceBinding;`
     - `use wendelon::schema::{TenantId, WriteStatus};`

     Each pair must be present exactly once. The test removes those two pairs, and only those; the same `use` line without its `#[cfg(test)]` is not removed.
   - **In what remains**, no line contains any of these: `wendelon::`, `wendelon_client`, `DurableEvidenceBinding`, `ClientError`, `WriteOptions`, `WriteStatus`, `TenantId`, or `Client` as a whole word.
   - **Every counter call is a store call.** Each `.counter_fetch_add(` and `.counter_read(` in what remains is a call on `binding.store`, and there is at least one of each. The receiver is matched with whitespace and newlines around `.` removed, so a receiver chain that rustfmt wraps across lines still matches.
   - **The adapter is the only file under src/** that calls `counter_fetch_add` or `counter_read` on a Client.
   - **Its controls,** run by the packet on modified copies of the file:
     - the S2 file as written must pass;
     - each permitted import with its `#[cfg(test)]` line removed must fail;
     - an added ungated `use wendelon_client::ClientError;` must fail;
     - an added ungated `use crate::wendelon_evidence_store::DurableEvidenceBinding;` must fail, whether or not the gated pair is also present;
     - a counter call on anything other than `binding.store` must fail.

## Other checks
These are S1's packet machinery, unchanged:
- fmt;
- clippy compare-exact against the base, with no new row;
- the full toron, toron-tpch and wendelon suites;
- all architecture tests;
- the seven S0 captures and the capture rerun;
- the dependency guards and the history checkers;
- the Product CI selection against the parent commit, which is this ADR's plan commit. The packet seals the dry run's selection and runs exactly those lanes.

## The test-change rule
S2 changes existing tests only in these ways. Each change is listed in a sealed table (test, file:line, old text, new text, reason) that the review reads line by line:
1. **optimizer_accrual.rs:1925 and :2362.**
   - `flush.contains("COUNTER_REPLICATION_UNSUPPORTED")` becomes `flush.contains("EvidenceStoreError::ReplicationUnsupported")`.
   - Each of the two tests also reads src/wendelon_evidence_store.rs and asserts that `classify_counter_add_error` maps `WriteStatus::COUNTER_REPLICATION_UNSUPPORTED` to `EvidenceStoreError::ReplicationUnsupported`.
   - The property is kept across the two files: a flush separates replication-unsupported from other failures, and the Wendelon status selects it.
2. **Additions only:** `evidence_store_sequence`, the adapter's classification table, the adapter's flush-arm tests, the new architecture module and its line in tests/architecture/mod.rs.
3. **Wendelon's adr075_no_toron_production_change** (Amendment 1): its allowlist gains `crates/toron/src/wendelon_evidence_store.rs`, and its comment names this ADR. runtime_evidence.rs stays on the list, since it names `counter_fetch_add` as the store's method.
4. **binder_decomposition.rs adr176_binder_root_is_bounded** (Amendment 1): the cap moves from 6,472 to 6,484, in the bound and its message. A comment line gives the reason: the seam's public re-exports (3 lines) and the test-only re-exports for the adapter's flush tests (9 lines).

No test is deleted and no assertion is weakened. A test that needs anything else stops S2 for a fresh decision.

## Sub-steps
One packet, S2. It changes runtime_evidence.rs, binder.rs (the re-exports, Amendment 1), lib.rs (one `mod` line) and the new adapter file, plus the tests above.

## Risks and notes
- **One boxed future per counter call on the flush path.** That path is awaited after a successful query (adr207_flush_is_awaited_post_success_not_background_queue), and each call is next to a counter round trip. No number is claimed; ADR 0748's R0 pair measures it.
- **binder.rs re-exports an adapter type at a core path.** S4 must keep `toron::binder::DurableEvidenceBinding` in toron's re-export module.
- **The flush and refresh bodies change only at the call and the match.** The packet shows each hunk.

## Out of scope
- The spill IO trait (S3-III), and moving files (S4).
- Any change to evidence policy, text, keys or window rules.
- Track 1.

## Amendment 1 (after S2 r2-run1)
The first S2 run (packet toron-core-r0-s2-r2, invocation f84c9e38, receipt SHA256SUMS fd900abd) was RED.
- Clippy compare-exact passed, the capture rerun matched, and all 40 required tests passed.
- The nilket lane ran with --no-fail-fast and failed exactly three tests. They are whole-tree guards this ADR had not accounted for:
  1. **adr077_no_architecture_module_exceeds_line_ceiling.**
     - Cause: check 7's test and its helpers (183 lines) took optimizer_accrual.rs to 2,654 lines, over the 2,500-line module ceiling.
     - Fix: the test and its helpers move unchanged into tests/architecture/evidence_store_seam.rs, with a module comment and a local `source` reader. The module is registered in tests/architecture/mod.rs in sorted order.
     - optimizer_accrual.rs keeps the two retargeted needles and their adapter helper: 2,487 lines.
  2. **Wendelon's adr075_no_toron_production_change.**
     - Cause: it allows only runtime_evidence.rs under toron/src to name `counter_fetch_add`. The adapter must call the client's `counter_fetch_add`, which is D5's placement.
     - Fix: test-change rule item 3.
  3. **adr176_binder_root_is_bounded.**
     - Cause: binder.rs is capped at 6,472 lines, which is main's exact count. S2 adds 12 lines:
       - the public re-export of the seam's three names (one line becomes three);
       - DurableEvidenceBinding's re-export from the adapter (one line);
       - the test-only re-exports, under `#[cfg(test)]` (nine lines). These are the decision_log, join and runtime_evidence types the adapter's flush tests use to call `record_*` and to read the status.
     - Fix: test-change rule item 4.
     - The cap's message says to bump it "only for real new IR nodes / passes". This bump is not one of those, so it is put to the vote as an exception. Three alternatives were weighed and rejected:
       - making decision_log, join and runtime_evidence `pub(crate)` modules: no lines, but production visibility widens;
       - moving the flush tests under src/binder/: their scripted store implements `counter_fetch_add`, which would add a third file to adr075's list and to check 7's caller list;
       - integration tests: `record_*` and the status are crate-private.
       The three public lines cannot be avoided under D4.
- Process note: the plan checked the change set against named tests, but not against whole-tree guards (line caps, module ceilings, other crates' allowlists). The S2 r3 packet must require each of the three guards above to report ok exactly once, by exact name.

