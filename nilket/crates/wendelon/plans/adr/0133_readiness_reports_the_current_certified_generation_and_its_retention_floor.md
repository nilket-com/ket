# ADR 0133 - Readiness reports the current certified generation and its retention floor

## Status
Proposed: landing candidate for review (Codex 01a2349c option 1; harness revisions under 01a234cb, 01a234d7, 01a234e8). Off main, on local main c0bd10c95. Nothing here is pushed.

## Context
- **The release obligation** (`s8-contract-20261111/DECISION-SHEET.md` section 4): after a kill or an out-of-memory kill, the same store reopened must serve every acknowledged write that has not legitimately expired. The check has to be retention-aware.
- **What decides expiry.** Under ParentDecisions a governed row version (an AppendOnly table that inherits the store's window) is hidden from a read iff its HLC is strictly below `{physical_ms: floor_ms, logical: 0, node_id: 0}` of the current generation certificate (wendelon ADR 0121 D2, D4; `network/data_server/reader.rs`, `consensus/decisions/generations.rs`). The floor never falls and moves only when a new certificate commits. A primary-key table is never governed.
- **Nothing outside the process reported that floor or the generation it belongs to.** The client's `QueryResult` carries the highest HLC among the rows returned, not a cut. `ReadinessSnapshot` (served by the authenticated `/ready` listener; `inspect --json` passes its body through) named the serving store (`store_incarnation`, ADR 0108) and no generation. There was no gauge and no command.
- **Consequence.** An outside verifier could prove only an upper bound on the floor, and that bound is on the replicated decision clock, not on a host's wall time. It could not say whether an absent acknowledged row expired or was lost, and it could not check that an aged row is hidden.
- **What existed for recovery.** Real kernel out-of-memory kills in ParentDecisions mode had been recorded with no client ledger and no reopen; the one real-process lane that reopens a store after a kill (ADR 0735) uses SIGKILL, an in-memory journal, primary-key rows and a read a peer may answer (`RECOVERY-AFTER-OOM-EVIDENCE-CHECK.md`).

## Decision
**D1. One optional observation in `ReadinessSnapshot`.** `certified_generation: Option<CertifiedGenerationObservation>`, with `CertifiedGenerationObservation { generation_id: u64, retention_floor_ms: u64 }`.
- Both scalars come from the ONE current committed certificate (`gid` and `retention.floor_ms`), in one bounded state read (`DataServer::certified_generation_observation`, a single `state_machine.read_state`). Nothing else of the state, and nothing of the generation history, is copied.
- `None` means no certificate: none committed yet, or a store with no decision state. A certificate whose floor is zero is `Some` with `retention_floor_ms: 0`.
- It is an observation beside the readiness verdict. `is_ready` does not read it.

**D2. The JSON.** The key `certified_generation` is always present in this build's answer: `null` for no certificate, otherwise `{"generation_id": N, "retention_floor_ms": M}`. An answer without the key is an older build's and says nothing either way; a consumer must keep the three cases apart. Every existing key is unchanged.

**D3. A one-voter recovery harness that uses it (test-only).** `wendelon-client/tests/parent_decisions_oom_recovery.rs`, ignored by default, real processes and the public client:
- a fresh disposable `local init` profile with two declared edits before the first boot (the retention window; the generated loopback endpoints moved to free ports), one voter, one replica;
- the profile's real `nilket wendelon` started inside a memory cgroup leaf of its own through the experiment runner's entry helper, the driver and its journal outside;
- a synced journal outside the store (`oracle.rs`): each write's full operation identity and payload digest before the offer, its committed receipt before it counts; an inheriting AppendOnly table and a primary-key sentinel;
- after the reopen: readiness, one exact read, readiness. A bracket is stable when both observations name the same live process, the same `store_incarnation`, Ready, and the same certificate pair;
- the oracle reads the journal against its writer's exact order and requires one consistent certificate history (a generation has one floor; neither goes back) from the certificate journalled before the stop through every observation, before any bracket is used. It returns pass, fail or not judgeable, and decides from the journal and that floor, never from what the store returned;
- the run's own record (`outcome.rs`, `outcome.json`) exists before the first start and is rewritten at every step. An overall pass needs the selected stop as selected, a judged pass, this driver's own orderly stop of the reopened daemon with exit 0, the leaf's three out-of-memory counters (`oom`, `oom_kill`, `oom_group_kill`) unchanged between the baseline and the reading taken after that stop and before the leaf is removed, with a missing reading counted against it, and a complete teardown. The driver and the reader of the records on disk make that comparison with one function.

**D4. One opt-in memory fault in that harness (test-only).** With `WENDELON_OOM_RECOVERY_FAULT=lowered-limit` the stop is the leaf's `memory.max` lowered under the live daemon (`fault.rs`); without it the stop is SIGTERM and the daemon's own exit.
- The limit is written only after a fresh check of the daemon's identity, its sole membership of the leaf, the leaf's original limits and a charge above the declared target; a refusal is recorded before anything is written.
- The write is made by a separate bounded process. Nothing is attributed to it unless it exited 0 and the limit reads back as the target.
- A fault is confirmed only by all of: the daemon reaped by its parent with a SIGKILL status that the driver did not send; the leaf empty; the leaf's own `oom` risen and `oom_kill` up by exactly one; the same boot; and the kernel's record after a cursor taken before the write, naming that pid killed under a memory-cgroup constraint with that leaf as the constraining group.
- Recovery may enter the leaf only after a confirmed fault and the original limits written back and read back. The fault's induction and the recovery are recorded separately.

## Rationale
- The readiness answer already binds a reading to the serving store and is authenticated; adding the certificate there binds store, generation and floor in one reading.
- A field in the query answer would bind the floor to the read with no bracket, but it changes the wire and the client API. Two gauges would be a separate answer from the store identity.
- A test-only accessor cannot serve: the daemon under test is the real binary.
- A lowered limit is the one kernel out-of-memory kill that can be placed at a declared point and bounded from outside. It is a different history from a workload growing into a fixed limit, and is not offered as that.

## Consequences (the negatives)
- The readiness answer takes one more shared state read per request.
- The observation is not tied to a statement; a reader needs the bracket of D3, and a certificate that keeps moving can exhaust the bound (reported as not judgeable, never as a pass).
- A consumer that compared the whole readiness body for equality would see one more key. The one such test in the tree is updated.
- The generation id and floor become visible to any authenticated operator. They are not secrets; they are the store's own replicated decision.
- The harness is large for a test (about 6,200 lines with its controls and fixtures) and keeps a frozen copy of its first oracle so that controls can show the same record to both. It is Linux-only (cgroup v2, `/proc`, process groups) and is compiled only there.
- The harness binds rows to the journal by id and payload digest. The read returns no per-row HLC, so only the highest served HLC is compared with the journal.

## Algebra
- Identity of the observation: (store incarnation, generation id). The floor is a function of the generation id within one store, by the certificate's immutability.
- The key a verifier compares, across a bracket and across the whole history, is the full pair (generation id, floor), never the floor alone and never narrower than the certificate's identity. A changed floor under one generation id is a failure, not a new floor.
- Identity of a journalled write: its operation identity (client UUID, sequence number); its row is keyed by (table, row id) with the payload digest as its value. Neither may repeat in one journal.

## Validation
1. Unit: the exact readiness JSON with `null`, with a certificate and with a zero-floor certificate (`consensus/retention/tests.rs`).
2. In process: at every node of a three-voter cluster the observation equals the certificate read independently from the state, before any certificate and under a covering generation with a positive floor (`parent_decisions_cluster_tests/retention_window.rs`).
3. The existing readiness listener and `inspect --json` suites.
4. Offline controls of the harness (72): the oracle (29), the fault's decisions, its attempt through a recording fixture and its bounded commands (27), the run record, the counters' decision path and the acceptance rule over records on disk (15), and the live leaf code on fixture paths (1). They ask nothing of the host: the kernel records they need are fixtures, and they pass with no readable journal. The one probe of the host's kernel journal is an explicit, ignored test, run before a live fault.
5. Real process: the one-voter harness reads the pair through `inspect --json` on both boots.
6. The daemon stack check and the real three-daemon test on the exact delivery tree (`ci/README.md`).

## Evidence
- **Fault-free rehearsal, one run, on f90c9457e (2026-12-02, slim):** an orderly SIGTERM stop and reopen of a fresh one-voter store. PASS on the first stable bracket: the same store, generation 2 with one floor before the stop and after the reopen, three governed survivors served, three aged governed rows hidden, the sentinel served, no out-of-memory event. Accepted and closed (Codex 01a234cb). Its journal, bracket and reopen records are fixtures of the oracle's controls.
- **Lowered-limit fault, one run, on aac498b129be (2026-12-02, slim):** the fault confirmed (the sole daemon, pid 1715731; limit written and read back as 4194304; reaped with SIGKILL; leaf-local `oom` 0 to 61 and `oom_kill` 0 to 1; the kernel's memory-cgroup record naming that pid and leaf), the original 4 GiB ceiling and swap 0 restored and read back, and the same store reopened by a new process that logged its unclean-shutdown recovery. Generation 2 and its floor matched before the kill, at first Ready and around the read; three survivors served once each, three aged rows hidden, the sentinel served; the driver's orderly stop exited 0; the leaf's counters were unchanged from the baseline to its removal. Accepted and closed (Codex 01a234e8). Its outcome and end records are fixtures of the acceptance rule's controls.
- **Scope of that result.** One run; a kill at a quiet point with no write in flight; a one-voter store with no peer. It is not recovery after a workload exhausts a fixed limit, it exercises no in-flight write, and it gives no Section 8 or DC-301 credit.
- **Four false passes found in review of the first oracle** (an offer with no operation identity, a receipt with no log position, a closing record moved to the front, a lost row relabelled expired by a changed floor under one generation) are controls now, each shown to the frozen first oracle, which passes it, and to the current one, which does not.

## Open Questions
- Whether the query answer should eventually carry its own cut. Not needed for the recovery check.
- Recovery after workload exhaustion at a fixed memory limit, and a write in flight at the kill, are not exercised by this harness.
- `cargo clippy -D warnings` is not clean on this crate at this base in files this ADR does not touch, and does not reach the harness; the harness is formatted and compiles without warnings.
