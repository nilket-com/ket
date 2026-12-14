# ADR 0748: extract toron-core with existing behaviour preserved

## Decision and scope

Split Toron's single-node query engine into a `toron-core` crate that an embedded host can use without Wendelon or the network stack. This is stage R0 of the Track 2 arc (an embedded Toron, then a durable local store, then a checked push into a cluster).

R0 changes no behaviour, no persisted byte and no public path. It adds no embedded API; that is R1. It makes one declared change to the public Rust API: the payload type of StorageError's backend-error variants (see "The error boundary").

**Approval:**
- The stage plan was reviewed in four rounds and approved 3/3 by Claude, Codex and Gemini (round 4, seal 2bf8ccbb17e1).
- The S0 step plan was approved 3/3 in round 2 (seal 7d794c2f2984).
- Each later step has its own step plan and its own sealed build packets, each with its own vote.

## Corrections found while planning S0

These were read at 08194da9 and replace the stage plan's text where the two differ.

1. **The counter baseline is recorded at the transport, in an integration test.** The binding holds a concrete `Arc<wendelon_client::Client>`. The adr207 guard forbids the counter request names under toron `src/`. So no test-only wrapper in `src/` is possible.
2. **Nothing classifies StorageError for retry or unknown outcome.** S0 pins, instead:
   - `dispatch_failure_kind` (server/mod.rs:8400);
   - `failure_retryable` (scheduler.rs:2244);
   - `map_sql_query_error` (daemon.rs:2418);
   - the drop outcomes:
     - SQL DROP TABLE (coordinator.rs:2950) and `drop_ctas_object_storage` (:3078) treat only TableNotFound as success;
     - `discard_losing_provisional_storage` (:3096) also consumes StorageTableMissing.
3. **The IPC envelope's metadata-length overflow can't be reached from public input on 64-bit,** so it has no fixture.
4. **TPC-H:** the strict oracles cover 21 queries, and Q21 only checks that a digest exists. S0 keeps the oracles and adds a 22-query digest fixture at sf 0.01.
5. **The descriptor fixtures use only admissible pairs** (table.rs:3037–3066): AppendOnly requires TableSpreadProjection, AppendOnlyContentHash rejects ColumnProjection, and both require MultiRow. The three inadmissible pairs are pinned as refusals.

## Facts at 08194da9
**Toron's modules**, by lines, with the external crates each uses:

| Module | Lines | External crates |
|---|---|---|
| exec/ | 93,911 | wendelon, aws-lc-rs |
| binder/ | 56,366 | wendelon, wendelon-client |
| distributed/ | 25,844 | wendelon, wendelon-client, toron-client, aws-lc-rs |
| sql_planner.rs | 13,567 | wendelon, wendelon-client, toron-client |
| server/ | 8,853 | |
| coordinator.rs | 8,133 | |
| exec.rs | 7,593 | |
| catalog.rs | 7,448 | wendelon, wendelon-client, aws-lc-rs |
| binder.rs | 6,472 | |
| lib.rs | 6,318 | |
| daemon.rs | 3,644 | quinn, rustls, observability, toron-client |
| ir/ | 2,883 | |
| rune_engine.rs | 2,764 | none |
| network/ | 2,382 | rustls, quinn, tls-pki, observability |
| cli.rs | 2,221 | |
| storage.rs | 2,012 | wendelon, wendelon-client |
| phase_ledger.rs | 1,990 | none |
| audit.rs | 1,880 | observability |
| ir.rs | 1,548 | |
| config.rs | 1,537 | |
| scan_metering.rs | 1,000 | none |
| pbc.rs | 726 | wendelon |
| error.rs | 711 | wendelon, wendelon-client |
| quic.rs | 644 | quinn, rustls, rcgen, toron-client |

Smaller files are omitted.

**What core-bound code imports from Wendelon.** wendelon-client is a re-export layer over wendelon (its only workspace dependency). Core-bound code reaches these Wendelon definitions:

| Item | Source | Lines | Its own crate edges |
|---|---|---|---|
| TableSchemaDescriptor, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy, LocalityPolicy, PhysicalDescriptorFingerprint, TableObjectId | schema/table.rs | 7,564 | client, hash::descriptor_fingerprint, metrics, schema::aggregate, schema::pbc, storage::content_hash, storage::ipc |
| TableOptimizerFacts, the column fact types, `encode_signed_optimizer_fact_scalar`, the ARROW_STATS_TAG_* constants | schema/optimizer_facts.rs | 827 | schema |
| The runtime filter key encoding, `RUNTIME_FILTER_HASH_SEED`, `RUNTIME_FILTER_KEY_ENCODING_VERSION`, bloom and exact set, `runtime_filter_might_contain` | schema/runtime_filter.rs | 918 | schema |
| PBC programs and `PbcRejectCode` | schema/pbc.rs | 2,759 | metrics |
| Aggregate state | schema/aggregate.rs | 944 | schema, schema::pbc |
| KllSketch, KllK | storage/sketch.rs | 1,220 | schema, schema::aggregate, storage, storage::stats |
| AlignedBuf, AsyncFileOps, BlockingFileOps, DirectoryEntry | storage/file_ops.rs | 1,896 | io_uring, ownership, finality_observation, metrics |
| blake3 helpers | hash | 888 | |

The STORAGE_ROW_* column names, ClientWriteId, TenantId, ReadStatus and WriteStatus are imported too.

**The distributed types exec and binder need.** exec/* and binder import `crate::distributed` in about 19 files:
- from task.rs: JoinSpillPath, TaskTelemetry, TaskTelemetryPhases, JoinInputReplayLedger, JoinSpillObservation, TaskPhaseReceipt, RuntimeFilterFragment, the route-label and batch-bucket constants;
- from budget.rs: QueryBudget, ByteCount, BudgetDimension;
- from determinism.rs: SortPolicy;
- from cancellation.rs.

Those files reach into the cluster side:
- **task.rs** uses identity, worker_registry, server::spill and wendelon::schema;
- **cancellation.rs** uses identity, namespace_lifecycle, partition_store, query_reliance, worker_registry and wendelon_client::Client;
- **budget.rs** uses identity;
- **determinism.rs** uses wendelon::hash::blake.

**The descriptor's inherent methods.** wendelon/src/schema/table.rs has five inherent impl blocks for the descriptor family, 19 methods in all:
- TableObjectId: new, as_bytes, into_bytes;
- TableSchemaDescriptor: new, new_with_layout, arrow_schema, primary_key_descriptor, is_append_only, supports_row_tombstones, compute_logical_schema_fingerprint, compute_physical_descriptor_fingerprint, refresh_descriptor_fingerprints, validate;
- PrimaryKeyDescriptor: single;
- RowIdentityPolicy: is_append_only, is_content_hash, supports_row_tombstones, primary_key;
- LocalityPolicy: default_table_spread.

**The correction from r2.** None of those methods names a `crate::` path in its own body, but they do reach Wendelon internals through calls:
- `TableSchemaDescriptor::arrow_schema` calls `decode_arrow_schema_ipc` (table.rs:2286);
- that function calls `storage::ipc::validate_ipc_stream_envelope` (ipc.rs:120, `pub(crate)`, at table.rs:2287) before it opens the Arrow reader;
- `validate()` calls `arrow_schema()`, and `new_with_layout()` calls `validate()`.

So the schema codec and its envelope validation must move with the descriptor:
- encode and decode_arrow_schema_ipc (table.rs:2267/2286);
- validate_ipc_stream_envelope (ipc.rs:120);
- its private helpers: read_message_prefix (ipc.rs:289), pad_to_alignment (ipc.rs:320), and declared_record_batch_rows (ipc.rs:165), if it shares them.

These are Arrow-only code, with no metrics or schema edge in their bodies. ipc.rs's metrics edge (:50) is in `encode_record_batch`, which stays. The descriptor's other imports (the fingerprint hash, the KLL validation in schema::aggregate, and PBC) move too.

The remaining Wendelon-internal references in table.rs are in free functions that no inherent method calls, and they stay in Wendelon:
- storage::content_hash (:882 and :7016–:7521);
- metrics (:1092, :1102);
- the client module.

S1's packet proves this with each moved method's call graph. If an inherent method reaches a function that stays in Wendelon, that is a defect in the packet.

**The non-backend error field types are defined in two places:**
- HeldDropProgress in wendelon/src/integration/compute.rs:204;
- TableReferenceIntegrityFailure in wendelon-client itself (lib.rs:533).

**Who uses StorageError's backend payloads.** The variants that carry `source: wendelon_client::ClientError` are ReadBoundUnavailable, TableWriteRejected, TableDeleteRejected, PermissionDenied, Unavailable, QueryFailed, TableReferenceIntegrity, UnsupportedUnderParentDecisions, BackupHoldActive and Client.
- `impl From<wendelon_client::ClientError> for StorageError` is at error.rs:126.
- Uses of those variant paths, by area:
  - core-bound files: 0;
  - adapter-side files (storage.rs, error.rs, catalog.rs, the coordinator, audit.rs, lib.rs, distributed/): 36;
  - toron tests, benches and toron-tpch: 2 (both BackupHoldActive).
- `ClientError` is named 13 times in core-bound files and 23 times in tests, benches and toron-tpch.

**Other facts:**
- **The release profile:** `lto = "fat"` and `codegen-units = 1` (nilket/Cargo.toml). The crate boundary does not by itself remove cross-crate inlining in measured builds.
- **The existing tests:**
  - 70 architecture test files under toron/tests/architecture;
  - about 50 integration test files (SQL, Rune relation handles and sandbox, joins, windows, runtime filter pushdown, Wendelon storage execution);
  - 27 tests in binder/runtime_evidence.rs.
  - audit.rs `storage_error_class` maps every StorageError variant to a stable string, tested only in audit.rs.
- **The nilket CLI** (crates/nilket) depends on toron, toron-client, wendelon and nilket-local. Its `main` is a synchronous dispatch; it calls `toron::cli::run`, `toron::config::*` and `toron_client::blocking_health_loopback`.

## The crate boundary
Three crates. Public paths stay stable: toron re-exports everything that moves, so nilket, toron-tpch, tests and polariton compile unchanged.

**The shared primitives crate** (name provisional: nilket-primitives). It is a leaf with no Wendelon or network dependency, holding only what R0's core needs, each item once:
1. optimizer_facts, complete;
2. runtime_filter, complete;
3. pbc;
4. aggregate state;
5. the KLL sketch;
6. the blake3 helpers core uses;
7. the neutral IDs and status enums (TableObjectId, TenantId, PhysicalDescriptorFingerprint, ClientWriteId, ReadStatus, WriteStatus);
8. the STORAGE_ROW_* names, and the StorageError field types HeldDropProgress (from Wendelon) and TableReferenceIntegrityFailure (from wendelon-client). Wendelon and wendelon-client re-export both;
9. the table-descriptor family: the structs and enums, their serde form, all 19 inherent methods, the descriptor-fingerprint hash, the schema IPC codec (encode and decode_arrow_schema_ipc) and the IPC stream envelope validation with its helpers.
   - Wendelon keeps every old entry point as a re-export or a thin wrapper. That includes `pub(crate) use` for validate_ipc_stream_envelope.
   - Trait impls move with the type when the trait is foreign to Wendelon (Display, serde, and so on).
   - Impls of Wendelon-owned traits stay in Wendelon.
   - S1's packet lists every impl and where it goes.

Wendelon depends on it and re-exports every item at its current path.

- **Where a moved item reaches into Wendelon internals**, the edge is resolved in one of three ways:
  - (a) the function stays in Wendelon as a free function or extension trait over the moved type;
  - (b) a narrow hook trait, which Wendelon implements;
  - (c) the dependency moves too, if it is itself pure.
- **Known edges:**
  - table.rs uses client, metrics, content_hash and ipc;
  - pbc uses metrics;
  - the sketch uses storage::stats.

  Each one is resolved by name in its step packet. The resolution is not left to implementation.
- **Not in R0:** `encode_row_canonical`, `canonical_schema` and the CTAS saga types. They belong to R2 and R3.
- **File IO is not moved.** core defines a spill IO trait. Wendelon's io_uring-backed `file_ops` stays in Wendelon, and the adapter wires it in.

**toron-core** has these parts:
- **Algebra, IR and binding:** ir/, ir.rs, binder/, binder.rs.
- **Frontends:** sql_planner.rs, sql_planner/, planner.rs, rune_engine.rs.
- **Execution:** exec/, exec.rs, aggregate_kernel.rs, canonical_expression.rs, cast_support.rs, date32.rs, timestamp.rs, temporal_format.rs, similar_to.rs, scan_metering.rs, phase_ledger.rs, pbc.rs.
- **The trait halves of shared files:**
  - the `Catalog` trait and MockCatalog (catalog.rs);
  - the storage traits, the request and outcome types, and InMemoryStorageScan and InMemoryTableStorage (storage.rs);
  - the `StorageError` enum and its pure `storage_error_class` (from error.rs and audit.rs).
- **The local-execution parts of distributed/:**
  - budget (QueryBudget, ByteCount, BudgetDimension);
  - SortPolicy;
  - the task telemetry, spill-path, replay-ledger and phase-receipt types;
  - a local cancellation token.
- **New traits:**
  - `EvidenceStore`: fetch-add and read for optimizer evidence windows;
  - a spill IO trait.
  - core also keeps a std-filesystem spill implementation.
- **aws-lc-rs** stays a dependency of core in R0, for spill encryption and SHA-256, so behaviour is unchanged. Whether to make it optional behind a crypto trait is an R1 decision.

**toron** (the clustered adapter, the daemon and the CLI) keeps:
- WendelonCatalog and WendelonTableStorage (with the ClientError → StorageError mapping);
- coordinator.rs and coordinator/, daemon.rs, quic.rs, server/, network/;
- cli.rs and cli/, config.rs, telemetry.rs, and audit export;
- bin/;
- the cluster parts of distributed/: scheduler, fragment, partition_store, worker_registry, identity, recovery, query_reliance, namespace_lifecycle, and distributed cancellation;
- the counter-backed EvidenceStore implementation;
- lib.rs's top-level wiring.

Any file not named above is classified in S3 by the source guard. It is not assigned silently.

## The error boundary
**The constraint.** The storage traits move to core, and their signatures name StorageError. Today StorageError's backend variants carry `wendelon_client::ClientError`. A Wendelon-free core cannot name that type. And the adapter cannot `impl From<ClientError> for StorageError` once both types are foreign to it.

**The proposal:** one enum, owned by core, and re-exported by toron at the same path.
- **What stays the same:** every variant name, field name and `#[error]` text, and every non-backend field type (TableId, PbcRejectCode, ReadStatus, HeldDropProgress, TableReferenceIntegrityFailure). Their types come from nilket-primitives where they move.
- **What changes:** the backend payload, `source`, changes from `ClientError` to `toron_core::BackendError`, a type alias for `Box<dyn std::error::Error + Send + Sync + 'static>`. The field stays marked `#[source]`.
  - `StorageError::source()` returns the boxed referent itself. So `err.source().unwrap().downcast_ref::<ClientError>()` succeeds exactly as today, and the rest of the chain (the ClientError's own causes) is unchanged.
  - No wrapper type enters the chain.
- **The adapter keeps Toron's mapping policy.** It owns:
  - `storage_error_from_client(ClientError) -> StorageError`, which is error.rs:126's body, unchanged, apart from wrapping the source;
  - a toron-local extension trait `ClientResultExt` for `Result<T, ClientError>`, with `.map_storage_err()`, to replace the `?` sites that relied on `From`;
  - a toron-local convenience function `client_error(&StorageError) -> Option<&ClientError>`, a downcast of the source, for call sites that inspect the payload.

  Local traits on foreign types satisfy the orphan rule.
- **The declared public API delta:**
  - constructing a backend variant takes `Box::new(client_error)` (or `.into()`);
  - matching on the payload's contents uses a downcast of `source` (or `client_error()`);
  - `?` from `ClientError` uses `.map_storage_err()?`.

  The variant paths, the matching on variants and fields, the classification and the text are unchanged.
- **The compile fixture** is a downstream test file in toron/tests. It:
  - constructs every StorageError variant;
  - matches every variant, including inspecting the payload;
  - converts a `Result<_, ClientError>` with `?`;
  - and asserts each case's class and Display text;
  - asserts its standard chain: `err.source().unwrap().downcast_ref::<ClientError>()` is Some and equal to the original, including a ClientError that has a nested cause, which must be reachable at the next `source()`.

  S0 writes it against today's API. In the error packet its diff is the API delta, reviewed line by line, and its assertions do not change.
- **Rejected alternatives:**
  - a backend type parameter on StorageError, which would spread through `dyn` storage traits and the executor;
  - putting StorageError in nilket-primitives with `From<ClientError>` implemented in Wendelon, which would move Toron's mapping policy into Wendelon.

## The dependency proof
The proof runs in every qualifying build (Rule C):
1. **The guard runs `cargo tree -p toron-core -e normal --target x86_64-unknown-linux-gnu`** three times: with the default features, with `--no-default-features` and with `--all-features`.
   - **None may contain:** wendelon, wendelon-client, toron-client, quinn, rustls, rcgen, tls-pki, observability, or any toron package other than toron-core and the shared primitives crate.
   - **The same denylist is checked on the shared crate,** which may also depend on no toron package.
   - **The rule:** a match on any denied name fails the build. The checked tree outputs are kept in the receipt.
2. **A test-only workspace crate, toron-core-host-check,** depends on toron-core and on tokio directly. Tokio is declared with only the `rt` feature, because the crate builds its runtime.
   - From a synchronous `main`, it builds its own current-thread Tokio runtime. It then parses, binds, plans and executes `SELECT k, SUM(v) FROM t GROUP BY k` over InMemoryTableStorage and MockCatalog, and checks the result batch.
   - It is shaped like the nilket CLI (a synchronous host owning its runtime). It is not the R1 command.
   - The denylist is applied to the host's resolved normal dependencies (`cargo tree -p toron-core-host-check -e normal --prefix none`) under the same three feature sets. So it proves an embedded host can link and run core without Wendelon or the network stack.
3. **A source guard in toron's architecture tests (S3 onwards).**
   - **The rule:** files assigned to core may import only core modules, the shared crate and the allowed external crates.
   - **Why it exists:** it catches an edge before the crate move makes it a compile error, and it names the file and the import.

## The compatibility evidence
**S0 captures all fixtures on the base tree,** before any source move. Every later step must pass them byte for byte. A fixture changes only with a reason stated in its step packet and reviewed; no fixture is regenerated to make a step pass.

1. **Persisted and wire bytes.** These are golden vectors, files committed with their generator, and the generator also runs on the base tree.
   - **Optimizer facts:**
     - `encode_signed_optimizer_fact_scalar` and the float64 encoder for each ARROW_STATS tag, including the boundary values;
     - the postcard bytes of TableOptimizerFacts and of each column fact type.
   - **Runtime filters:**
     - the key encoding (with its encoding version and hash seed) for each key type;
     - the bloom and exact-set bytes;
     - `runtime_filter_might_contain` answers.
   - **PBC:** program encodings and PbcRejectCode values.
   - **The table descriptor:** its postcard bytes and fingerprint for each row-identity, schema-evolution and locality policy.
   - **The schema IPC codec:**
     - encoded bytes for a fixed set of schemas;
     - identical decoding of valid inputs;
     - identical acceptance of a valid encoding followed by trailing bytes after the end marker. Both entry points decode it to the same schema, because base ipc.rs:118 documents that bytes after the first end marker are ignored;
     - identical rejection of malformed input before the marker: a truncated prefix, metadata past the end of the stream, length overflow, and an invalid flatbuffer. The expected ErrorKind and message for each are taken from S0's base-tree run.
     - Each case is asserted through both the old Wendelon entry point and the new one.
   - **The KLL sketch:** its bytes after a fixed insert sequence.
   - **The blake3 helpers:** their outputs.
   - **The counter key bytes** of runtime_evidence (`decision_counter_key` and the window keys).
   - **CtasIntentFingerprint.**
2. **SQL and Rune results.**
   - **Every existing toron integration test runs unchanged,** including the Rune relation-handle, sandbox and window tests.
   - **New:** a result-digest fixture over a fixed corpus of SQL and Rune queries on InMemoryTableStorage, run through both the old path (pre-move) and the new one.
   - **TPC-H:**
     - **Small scale:** a fixture of all 22 queries, recording each query's Toron result digest from the base tree. I have not found an existing small-scale digest test in toron-tpch at this pin. If review identifies one, S0 reuses it instead of adding a new one.
     - **SF8:** each cell's Toron digest must be equal across the paired arms.
3. **Error classifications.**
   - A table test over every StorageError variant pins `storage_error_class`, its Display text and its SQL-visible error code and message.
   - A table test over every arm of the adapter's ClientError and WendelonAdminError mapping pins the resulting StorageError variant and class. This includes UnsupportedUnderParentDecisions, BackupHoldActive, TableMissing and TableAlreadyDropped.
   - The retry and unknown-outcome classification of each variant is pinned too.
4. **Optimizer evidence through the counter-backed store.**
   - The 27 runtime_evidence tests pass unchanged.
   - **S0 captures today's counter boundary on the base tree.** It runs a fixed query corpus through the existing in-process Wendelon test harness and records two things:
     - the ordered `counter_fetch_add` and `counter_read` calls, keys and deltas, through a test-only recording wrapper around the binder's counter client handle (a test-cfg seam that adds no production change);
     - the final value of every counter key.
   - **S2 compares against it.** It runs the same corpus twice:
     - through a recording EvidenceStore fake, whose sequence must equal S0's;
     - through the counter-backed adapter against the in-process Wendelon, whose final counter values must equal S0's.
   - **Unavailable-backend behaviour is pinned:** a counter error gives the same fallback and the same classification as before.
   - **The counter-backed adapter** runs through the existing in-process Wendelon storage execution tests.
5. **Architecture tests.**
   - The 70 toron architecture test files and the full wendelon architecture_test run in every qualifying build.
   - Where a test reads source by path, its path is updated in the same step. The packet lists every changed assertion, and no assertion is removed or weakened.

## Extraction order
Each step has its own sealed build packet with 3/3 approval: fmt, clippy, the full toron, toron-tpch and wendelon test suites, all architecture tests, the fixtures, and the dependency guards from the step that introduces them. Each step is plan then impl, with commits per step. A step that fails is fixed within that step, and the next step does not start until it passes.

**S0: fixtures only.**
- Add every fixture above on the base tree, with no source change.
- **Accept when:** every fixture passes on the base tree, and the generators reproduce the committed vectors.

**S1: the shared primitives crate.**
- Create it, and move items 1 to 9 from Wendelon with each edge resolved by name. Wendelon re-exports every item at its old path.
- No Toron change.
- **Accept when:**
  - the golden vectors are equal;
  - wendelon's architecture_test and its full suite pass;
  - the shared crate passes the denylist;
  - **A compile test for each moved item:**
    - it assigns a value built at the new path to a binding typed at the old path, and back again;
    - it passes it to a function taking the old path;
    - it asserts that `TypeId::of` the old path equals `TypeId::of` the new.
  - `cargo test -p nilket-primitives` runs explicitly.

**S2: the EvidenceStore seam inside toron.**
- runtime_evidence calls the trait. The counter-backed implementation lives in the adapter part of toron.
- **Accept when:** the evidence sequence equality holds, the unavailable-backend fixture holds, and the 27 tests pass.

**S3: the in-crate core boundary, with files staying where they are.** S3 is three packets. Each runs the fixtures and architecture checks its seams affect, plus the full toron suite:
- **S3-I, the distributed split:**
  - local and cluster halves of budget, determinism and the task types;
  - a local cancellation token, separate from distributed cancellation.
- **S3-II, the storage, catalog and error split:**
  - the storage.rs traits and InMemory, separate from WendelonTableStorage;
  - the catalog.rs trait and MockCatalog, separate from WendelonCatalog;
  - the error boundary above, with its compile-fixture diff;
  - the error.rs and audit.rs classification, separate from export.
- **S3-III, the spill IO trait and the rest:** the trait with the std implementation in core and the Wendelon one in the adapter, then the remaining imports the source guard reports.
- **Accept when:** the source guard passes with the final core file list, every fixture is equal, and all suites pass.

**S4: the mechanical move.**
- `git mv` the guarded core files into crates/toron-core. toron depends on it and re-exports the old public paths. Add toron-core-host-check and the cargo-tree guard.
- Only moves, imports, re-exports and Cargo manifests change. The packet shows a rename-aware diff with no body changes beyond paths.
- **Accept when:**
  - all of the above;
  - both dependency guards pass;
  - the host check runs;
  - `cargo test -p nilket-primitives -p toron-core` runs explicitly;
  - every product CI lane the selection chooses passes.

**S5: qualification and the performance pair.**
- **The full qualifying build on the exact S4 tip:** S4's comprehensive receipt is reused when its inputs (the tree, toolchain, features and lane selection) match exactly. Otherwise it is rerun.
- The SF8 pair (next section).
- **Accept when** all criteria hold. Publication is the user's decision.

## The SF8 comparison, fixed before measuring
- **Workload.** The full 22-query TPC-H SF8 board on strix, at the ADR 622 board coordinate:
  - the same Parquet dataset fingerprint as the ADR 622 sealed manifest;
  - one thread;
  - 2 GiB task memory;
  - Toron only (no DuckDB arm).
- **Arms.**
  - **Control:** the toron-bench release executable built from the S0 tree. S0 adds tests only, so its production code equals the base.
  - **Treatment:** the same, built from the S4 tip.
  - **Both:** the same toron-bench build recipe and the same staging and hash verification.
- **Protocol** (ADR 597's, by reference). For each cell:
  - one unprofiled warmup per arm (control, then treatment);
  - then five pairs alternating the arm order (control first in pair 0);
  - ADR 595's launch separation;
  - strix kept quiet.
- **Metric:** each cell's execute_ms. For a cell's pairs i = 1..5:
  - d_i = treatment_ms_i − control_ms_i, so a slower treatment gives a positive d_i;
  - range_control = max(control_ms) − min(control_ms), over the five paired control samples (the warmups excluded).
- **Thresholds.** R0 fails on any of:
  1. **A regression in any cell:** all five d_i > 0, and median(d_i) > 2 × range_control.
     - This holds even if gains elsewhere cancel the board total. For example, 100 ms control and 110 ms treatment in every pair trips it, whenever 10 > 2 × range_control.
  2. **The board total:** Σ over cells of median(d_i) > 0.01 × Σ over cells of median(control_ms).
  3. **A differing result:** any row's Toron result digest, in any attempt, warmups included, differs from the cell's base digest.
- **Variability.**
  - **The cutoff:** a cell is over it when range_control > 0.04 × median(control_ms). This is ADR 593's bound, applied to the control arm as in ADR 597.
  - **The rerun:** such a cell is rerun once in full (both warmups and five pairs). The rerun's timing samples replace the first attempt's for thresholds 1 and 2. The first attempt is kept in the receipt.
  - **A result mismatch is never replaced.** Threshold 3 applies to every row of every attempt, warmups included. A digest mismatch observed anywhere fails R0, whatever the variability.
  - **If it is still over the cutoff,** the cell is reported `closed_on_variability`:
    - it is excluded from threshold 1;
    - its rerun timings still enter threshold 2;
    - threshold 3 still applies to every attempt.

## Out of scope
- **Later stages:** the R1 embedded session and command, R2 durable storage, R3 push limits, primary-key enforcement.
- **aws-lc-rs:** making it optional.
- **Public changes:** renaming any public path, or any API change beyond the declared StorageError payload delta.
- **Track 1** work.

## Risks
- **The descriptor extraction is the largest item** (table.rs is 7,564 lines, with client, metrics, content_hash and ipc edges). Moving its data types without its IO functions is the plan. If that cannot be done cleanly, the fallback is a core-owned descriptor translated at the adapter. That fallback costs the one-definition rule for the descriptor's persisted bytes, so it needs review before use.
- **Two trait objects enter hot paths:** spill IO and evidence. Both are bypassed by the SF8 cells that do not spill, and the pair measures it.
- **Tokio feature unification:** the guard uses per-package resolution. The host check proves a standalone link.
- **Architecture tests that read source by path** change their paths. Each change is listed, and none is weakened.

## Amendment 1: S4-B and S4-C as built (ADR 0769)
Planned on 7a0300df after S4-A (ADRs 0766-0768); ADR 0769's design r2 is 3/3. It replaces S4's text where the two differ.
- **S4-B's body changes go beyond paths in four declared classes,** checked file by file in the rename-aware diff: the 28 core items S4-A made reachable from the adapter become `pub` in toron-core (each was `pub(crate)`); the 7 facade statements leave the core files for toron's binder, catalog, error and storage shims; the 4 `#[cfg_attr(not(test), allow(dead_code))]` lines go; rustfmt rewraps what those touch.
- **toron re-exports by name, not by glob, in the 7 modules that hold those items,** so it re-exports none of the 28. toron's 19 uses of them name toron-core's path. Its public surface, read from rustdoc JSON with hidden items, loses and gains nothing.
- **The host check also depends on arrow and nilket-primitives,** because core's API takes their types (RecordBatch, TableSchemaDescriptor). The denylist applies to its whole resolved tree: toron-core's default tree plus the host itself.
- **The guard is nilket/scripts/core-dependency-guard.sh,** run by ci/nilket-check.sh after the workspace check. The shared crate keeps ADR 0749's stricter list (no toron package, key-guard or aws-lc-rs).
- **The source guard (core_boundary) keeps its four rules after the move, by owner:** toron-core's tree, toron's four shims, and `toron` added to the denylisted crates. The other tests that read a moved file by path follow it, as ADR 0769 lists; none is weakened.

## Amendment 2: S5's arms may differ in their build recipe only by the lock hash (ADR 0770)
- S5's control (76124c82) and treatment (4a0092f7) recipes may differ in `cargo_lock_sha256` alone: 9c9845bbefdc9b87… → 655f6772903587531…. That is nilket/Cargo.lock +68/−0: the nilket-primitives, toron-core, toron-core-host-check and toron-query-id packages and their edges, with no `source =` or `checksum =` change.
- ADR 0588's same-recipe gate is otherwise kept in full by ADR 0770's reader, which pins the exact lock diff and runs the pair outside the tree, so the treatment stays the S4 tip.
