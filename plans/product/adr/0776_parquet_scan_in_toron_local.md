# ADR 0776: Parquet scan in `toron-local` (ADR 0771 step L1b)

Draft 6, 2026-12-30, landing as a plan-only document on `main` at `90817714` (where ADR 0774 landed, ahead of 0777–0780 to keep ADR numbers ordered for `ci/commit_subjects.py`; implementation in `ket-r1-l1b` / `gemini/r1-l1b` follows 0774 and 0777 through 0780 on `main`, and then 0775). Draft 1 (`6aa4b7a0`): CHANGES from Claude (`01a2c3c9-4222`). Draft 2 (`0d1d7e63`): ACCEPT from Claude (`01a2c3e4-7ed4`), with `CROSS JOIN` refusal applied in draft 3 (`b24fe776`). Draft 4 (`7c6f260e`): ACCEPT from Codex (`seq 1120`) and Claude (`seq 1134`), incorporating scalar `CROSS JOIN` exemption and `row_limit` end-`fstat` timing. Drafts 5–6 update only the base and dependency notes for 0777–0780; all technical decisions, file list, and verification items are unchanged.

Step **L1b** of ADR 0771 (Part 1). Implementation follows **L0c1** (0773, local cancel token on `ScanRequest`), **L0c2** (0774, local retained-data memory limit, landed on `main` at `90817714`), **0777–0780** on `main` (local join partitions, spill lookups, filter handoff, window storage, and operator state/key accounting), and then **L1a** (0775, `toron-local` crate, session, `LocalCatalog`, D4 `types.rs`, shared `scan.rs`, `core-dependency-guard.sh`).

## Context and verified facts

Inspected directly in `parquet` 58.3.0 (already pinned in `nilket/Cargo.lock`, checksum `5dafa7d0...`) and `toron-core`:

1. **`parquet` 58.3.0 silently wraps out-of-range `INT96` timestamps.**
   - `parquet-58.3.0/src/arrow/schema/primitive.rs:126` maps `PhysicalType::INT96` to `DataType::Timestamp(TimeUnit::Nanosecond, None)`.
   - `parquet-58.3.0/src/data_type.rs:114-119` (`Int96::to_nanos`) computes:
     ```rust
     (day as i64 - JULIAN_DAY_OF_EPOCH)
         .wrapping_mul(NANOSECONDS_IN_DAY)
         .wrapping_add(nanos)
     ```
     and explicitly documents *"Will wrap around on overflow"*.
   - `parquet-58.3.0/src/arrow/array_reader/primitive_array.rs:63-83` (`IntoBuffer for Vec<Int96>`) calls `Int96::to_nanos()` unconditionally when materializing Arrow `TimestampNanosecondArray`.
   - Therefore `ParquetRecordBatchReader` will silently mangle Spark/Hive sentinel dates such as `1600-01-01` or `9999-12-31` (outside `1677-09-21..2262-04-11`). L1b must guard `INT96` columns explicitly so out-of-range values always fail with an error naming the column, never a null or wrapped integer.
2. **Parquet statistics, `ChunkReader`, and empty projections in `parquet` 58.3.0.**
   - `parquet-58.3.0/src/file/statistics.rs:406` exposes `pub fn is_min_max_deprecated(&self) -> bool`, alongside `null_count_opt()`, `min_is_exact()`, `max_is_exact()`, and typed `min_opt()`/`max_opt()`.
   - `parquet-58.3.0/src/file/reader.rs:90-104` implements `ChunkReader for File` via `self.try_clone()?` (`dup`) + `seek()`. Because `dup`ped descriptors share the kernel seek offset, concurrent `collect` calls (ADR 0775 D1) or lockstep `Int96ColumnReader` reads over one `File` would race on the offset. Wrapping `Arc<File>` in a small `PositionedFileReader` using Unix `FileExt::read_at` (`pread`) eliminates shared-offset races while keeping the registered inode open.
   - `parquet-58.3.0/src/arrow/arrow_reader/mod.rs:4447-4463` confirms `ProjectionMask` with an empty column list yields 0-column `RecordBatch`es preserving exact row counts (up to `batch_size`).
   - `parquet` 58.3.0's resolved dependency set in `nilket/Cargo.lock` contains only Arrow crates and compression/encoding helpers — zero crates on `core-dependency-guard.sh`'s denylist.
3. **`toron-core` scan and optimizer-facts contract.**
   - `TableOptimizerFacts` (`toron-core/src/catalog.rs:194-205`) has `row_upper_bound` and `byte_upper_bound` only (no `estimated_byte_size`; `binder.rs:810-819` initializes `PlanOptimizerFacts.estimated_byte_size` to `None`). `local_hash_join_admission` (`binder.rs:3542-3553`, `binder/join.rs:156-184`) checks `row_upper_bound`, `single_partition_execution`, and `local_hash_join_memory_per_task`, not `byte_upper_bound`.
   - `InMemoryTableStorage::scan` (`toron-core/src/storage.rs:633-646`) validates both `table_object_id` and `physical_descriptor_fingerprint` (returning `StorageError::DescriptorEvolved { table_id }`), refuses `update_fence` and unsupported `row_identity`, validates runtime filter descriptors fail-open (`storage.rs:816-828`), handles `morsel` and `row_limit`, and preserves row count on empty projections (`storage.rs:886-895`).
   - `nilket-primitives/src/schema/pbc.rs:242-248` exposes `Program::predicate_tree()` (handling `And`, `Or`, `Eq`/`Gt`/`Gte`/`Lt`/`Lte`, `IsNull`, `IsNotNull`) and `Program::conjunctive_column_predicates()` (additionally handling `InList`). `PbcCompiler` (`toron-core/src/pbc.rs:301-323`) declines `Date32`, `Timestamp`, and `Decimal128` literals, so R1 pruning operates on `Int32`/`Int64`, `Float32`/`Float64`, `Utf8`, and `IS NULL`/`IS NOT NULL`. PBC compares `NaN` as false (`nilket-primitives/src/schema/pbc.rs:1187`).

## Decision

### P1. Registration and catalog facts (`register_parquet`)

`LocalSession::register_parquet(name, path)` (plugging into L1a's crate-private `register_table` helper and `LocalTable` trait in `scan.rs`):
1. Opens `path` as an `Arc<File>`, records `(len, mtime)` from `file.metadata()` (`fstat`), wraps it in `PositionedFileReader` (Unix `pread` / `FileExt::read_at` implementing `parquet::file::reader::{Length, ChunkReader}`), reads footer metadata via `ParquetRecordBatchReaderBuilder::try_new`, and inspects both the Arrow schema (`builder.schema()`) and Parquet `SchemaDescriptor` (`builder.parquet_schema()`). Keeping the open `Arc<File>` and parsed `Arc<ParquetMetaData>` ensures a path replaced by `rename` still reads the registered inode, and `pread` allows concurrent `collect` calls on one session without seek-offset races.
2. Verifies a 1:1 mapping from top-level Arrow fields to flat Parquet leaf columns (consistent with D4 rejecting all nested types `List`/`Struct`/`Map`).
3. Passes the file's Arrow schema through L1a's `types::admit_schema`, which strips schema/field metadata, rejects duplicate/empty/reserved synthetic column names and empty schemas, preserves declared nullability, and refuses any unsupported type or invalid/empty timezone naming the table and column. Records per-column D4 conversion plans and `is_int96: Vec<bool>` from each column's Parquet `PhysicalType::INT96`.
4. Constructs `TableSchemaDescriptor` (`RowIdentityPolicy::AppendOnly`, `MultiRow`, `SchemaEvolutionPolicy::AdditiveOnly`) over the normalized Arrow schema and registers `Arc<ParquetTable>` via L1a's `register_table` with `TableOptimizerFacts`:
   - `row_upper_bound = Some(RowCount::new(exact_rows))` from `file_metadata().num_rows()` (rejecting negative row counts);
   - `byte_upper_bound = None` (left empty per ADR 0771 D7, since Parquet footer sizes do not hard-bound decoded Arrow bytes under dictionary/RLE expansion).
   - **Known cost of `byte_upper_bound = None`:** `TableOptimizerFacts` has no `estimated_byte_size` field (`toron-core/src/catalog.rs:194`), and L1b does not touch `toron-core`. Consequently, the binder has no byte-size fact for a Parquet table: size-based auto-broadcast declines, and **a non-scalar `CROSS JOIN` over Parquet tables with no broadcast hint is refused with a binding error (`binder/join.rs:888`) in R1** (scalar `CROSS JOIN` cases with `row_upper_bound <= 1` remain exempt per `binder/join.rs:821-842`; Verification 3 pins the refusal with two multi-row Parquet tables and no broadcast hint). Inner hash joins over Parquet tables are expected to admit `LocalHashJoin` on `row_upper_bound` alone (`binder.rs:3542-3553`, `binder/join.rs:156-184`); Verification 3 asserts this directly and returns a finding if admission declines.
5. Decoded Parquet batches are query-allocated data (unlike L1a D6's pre-resident Arrow table buffers) and count toward the local retained-data memory limit (0774, 0777–0780).

### P2. Execution model, file stability, cancellation, morsels, and `row_limit`

L1a's shared `StorageScan` wrapper (`scan.rs`) checks table lookup (`TableNotFound`), `table_object_id` and `physical_descriptor_fingerprint` (`DescriptorEvolved`), refuses `update_fence` and `RowIdentityProjection::Append`, checks `projected_columns` and `morsel` bounds, compiles `pbc_predicate`, validates `runtime_filter` fail-open, checks the local cancel token before opening, and enforces the empty-stream invariant (dropping 0-row batches and emitting one empty batch with `output_schema` when zero rows survive). Inside `ParquetTable::scan`:
1. **Inline synchronous decode (no `spawn_blocking`):** Decoding runs **inline in `Stream::poll_next`, one batch (up to `DEFAULT_PARQUET_BATCH_SIZE = 8_192` rows, never read from the environment) per poll**, with no `spawn_blocking` offload. Because nothing is offloaded, there is no background work to drain on cancellation or parent unwind and no async wait needing `cancelled()` wakeup; a cancel signaled from another thread is observed before scan start, before each row group, and before each batch, returning `Err(StorageError::Cancelled)`. **Documented trade-off:** each poll blocks the caller's runtime thread for the duration of decoding one batch (up to 8,192 rows).
2. **File stability check (start and end):** Verify `(len, mtime)` via `file.metadata()` against the values captured at registration at scan start (during `open`, before reading any row group) and at scan end:
   - On normal EOF, run the end `fstat` before completing the stream.
   - Because `exec/scan_open.rs` and the fused aggregate path stop polling as soon as `row_limit` is satisfied, run the end `fstat` **before yielding the limit-reaching batch** (so a mutation is never missed when the caller stops polling immediately after receiving that batch).
   - For `row_limit == Some(0)`, run **both start and end `fstat` checks during `open`**, since the caller may never poll the stream at all.
   If either check differs, fail with `StorageError::Internal` naming the table. **Documented limit:** an in-place overwrite that preserves both file length and `mtime` is not detected.
3. **PBC projection consistency:** if a compiled `pbc_predicate` carries `OP_PROJECT`, refuse when `projected_columns` is also set; otherwise honor `program.project_columns()`.
4. **Morsels (matching `InMemoryTableStorage` and L1a D4):** if `request.morsel` is `Some((morsel_id, total_morsels))`, compute the exact global row range `[start_row, end_row)` over `total_rows = file_metadata().num_rows()` using `rows_per_morsel = total_rows.div_ceil(total_morsels)`. Using each row group's `num_rows()` from footer metadata, skip row groups completely outside `[start_row, end_row)`, prune surviving row groups with P5, and slice only the at-most-two boundary row groups to `[rg_start, rg_end)` before filtering. This makes Arrow and Parquet morsels row-for-row identical even on single-row-group files.
5. **`row_limit`:** if `request.row_limit == Some(0)`, both `fstat` checks run during `open` and the stream yields no rows (L1a's shared wrapper emits one empty batch with `output_schema`). Otherwise track emitted post-filter rows, slice the final batch to `remaining`, run the end `fstat` **before** yielding that limit-reaching batch, and stop reading once `remaining == 0`.

### P3. Column pipeline (fixing all five `ParquetHarnessScan` faults)

1. **Runtime filter validation:** if `request.runtime_filter` is `Some(desc)`, validate it against `normalized_full_schema` and `request.physical_descriptor_fingerprint` using `validate_runtime_filter_descriptor`. Invalid descriptors fail open (`active_runtime_filter = None`), matching `InMemoryTableStorage`.
2. **Sorted, deduplicated `read_columns`:**
   - Start with `0..full_column_count` when `request.projected_columns` is `None`, or the caller's ordinals when `Some(cols)`.
   - Union `compiled_pbc.referenced_columns()` (if PBC present).
   - Union `active_runtime_filter.probe_key_columns` (if valid runtime filter present).
   - `sort_unstable()` and `dedup()`.
3. **Per-row-group decode + D4 normalization:**
   - Decode each surviving row group with `ProjectionMask::roots(parquet_schema, non_int96_read_columns)` (empty mask when all read columns are `INT96` or `read_columns` is empty).
   - Decode any `INT96` columns in `read_columns` via P4 in lockstep with batch row counts, and merge into `read_columns` order.
   - Normalize every decoded non-`INT96` column through L1a's `types::convert_column` (checked `Second -> Millisecond` multiply, `LargeUtf8`/`Utf8View`/`Dictionary(_, V)` -> normalized target, narrow/unsigned integer widening, `Timestamp` zone retag to `"UTC"`, and non-null check). Any value-dependent error aborts the stream naming the table and column.
4. **Inflation, filtering, and output projection:**
   - When `active_runtime_filter.is_some() || compiled_pbc.is_some()`:
     - Inflate the normalized `read_columns` batch to `normalized_full_schema` (filling unread columns with `new_null_array` marked nullable, only if `read_columns.len() < full_column_count`).
     - Apply `active_runtime_filter` via `build_runtime_filter_mask_for_batch` + `filter_record_batch` (failing open on kernel error).
     - Apply `compiled_pbc` via `nilket_primitives::schema::pbc::execute_program`.
     - Project from `normalized_full_schema` to the caller's exact `projected_columns` order (preserving unsorted and duplicate ordinals) or keep all columns when `projected_columns` is `None`.
   - When neither runtime filter nor PBC is present:
     - Project directly from the decoded `read_columns` batch to the caller's exact `projected_columns` order using a position map (no unnecessary inflation), or keep the full batch when `projected_columns` is `None`.
   - When `projected_columns == Some([])` (empty projection): emit `RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())))` so row counts survive for `SELECT COUNT(*)`.

### P4. Checked `INT96` decode

Because `parquet` 58.3.0 wraps out-of-range `INT96` values (`data_type.rs:114-119`), `ParquetScan` never uses `ParquetRecordBatchReader` for `PhysicalType::INT96` columns:
- Constants: `JULIAN_DAY_OF_EPOCH: i128 = 2_440_588`, `NANOS_PER_DAY: i128 = 86_400_000_000_000`.
- For each non-null raw `Int96`:
  - `julian_day = i128::from(raw.data()[2] as i32)`.
  - `nanos_of_day = u64::from(raw.data()[0]) | (u64::from(raw.data()[1]) << 32)`.
  - Reject if `nanos_of_day >= 86_400_000_000_000`.
  - Compute `total_nanos: i128 = (julian_day - JULIAN_DAY_OF_EPOCH) * NANOS_PER_DAY + i128::from(nanos_of_day)`.
  - Convert via `i64::try_from(total_nanos)`; on overflow return `Err(StorageError::Internal { message })` naming the column.
- For each surviving row group, open `SerializedFileReader::new(PositionedFileReader::clone(&self.file))?.get_row_group(rg)?.get_column_reader(leaf_idx)` (`ColumnReader::Int96ColumnReader`), which transparently decodes both `PLAIN` and dictionary-encoded pages via `pread` without touching any seek offset. Since all D4-admitted columns are flat top-level primitives (`max_rep_level == 0`, `max_def_level` in `0..=1`), read exact `batch_rows` records per batch, mapping `def_level == 0` (when optional) to `None` and checked `INT96` values to `Some(i64)`, and build `TimestampNanosecondArray::from(values).with_timezone("UTC")`.

### P5. Row-group pruning from statistics (`parquet_pruning.rs`)

For each candidate row group `rg`:
1. Evaluate `compiled_pbc.predicate_tree()` into `RowGroupDecision::{MayMatch, Pruned}`:
   - `And(branches)` -> `Pruned` if any branch is `Pruned`, else `MayMatch`.
   - `Or(branches)` -> `Pruned` iff every branch is `Pruned`, else `MayMatch`.
   - `AlwaysTrue` / `Unsupported` -> `MayMatch`.
   - `IsNull { column_index }` -> `Pruned` if `stats.null_count_opt() == Some(0)`.
   - `IsNotNull { column_index }` -> `Pruned` if `stats.null_count_opt() == Some(rg_rows)` (and `rg_rows > 0`).
   - `Comparison(pred)` -> `Pruned` if all-null (`null_count_opt() == Some(rg_rows)`), or if `!stats.is_min_max_deprecated()` and the column's physical statistics map exactly into its normalized D4 domain and the `[min, max]` interval is provably disjoint from `pred` (`Eq`, `Lt`, `Lte`, `Gt`, `Gte`):
     - `Int8`/`Int16`/`Int32` (`Statistics::Int32`) -> `i64`;
     - `UInt8`/`UInt16`/`UInt32` (`Statistics::Int32` with unsigned `LogicalType`) -> `i64::from(*v as u32)`;
     - `Int64` (`Statistics::Int64`) -> `i64`;
     - `Float32` (`Statistics::Float`) / `Float64` (`Statistics::Double`) -> `f64`, failing open (`MayMatch`) if `min`, `max`, or literal is `NaN`;
     - `Utf8` / `LargeUtf8` / `Utf8View` / `Dictionary(_, string)` (`Statistics::ByteArray`) -> unsigned byte-slice lexicographic comparison on `min_opt()`/`max_opt()` (by the Parquet format spec, current-format `min_value`/`max_value` are conservative bounds even when truncated; fail open if stats are absent or deprecated).
     - Any other type (`Boolean`, `Date32`, `Timestamp`, `Decimal128`, `INT96`) or type/literal mismatch -> `MayMatch` (fail open).
2. Secondary `InList` pass: if `predicate_tree()` returns `MayMatch`, also inspect `compiled_pbc.conjunctive_column_predicates()`; if any conjunctive `ColumnPredicateComparison::InList` (non-empty) has every list element provably outside `[min, max]`, prune the row group.
3. Expose a crate-visible `ParquetScanStats` / pruning counter hook for tests to assert row groups were skipped at metadata level, not merely post-filtered.

## Exact file list

All edits stay strictly inside `nilket/crates/toron-local` (plus the `toron-local -> parquet` dependency edge in `nilket/Cargo.lock`). Zero edits to `toron-core`, `toron`, `wendelon`, `nilket-primitives`, `toron-tpch`, or architecture guards.

- **Modified:**
  - `nilket/crates/toron-local/Cargo.toml` (add `parquet = "58.3.0"`)
  - `nilket/crates/toron-local/src/lib.rs` (export Parquet registration)
  - `nilket/crates/toron-local/src/session.rs` (add `register_parquet` calling L1a's crate-private `register_table`)
  - `nilket/Cargo.lock` (`toron-local` dependency edge to existing `parquet 58.3.0` entry; no new crate or version change)
- **Added:**
  - `nilket/crates/toron-local/src/parquet_table.rs`
  - `nilket/crates/toron-local/src/parquet_pruning.rs`
  - `nilket/crates/toron-local/tests/parquet_scan.rs`

## Verification

1. **Five `ParquetHarnessScan` fault tests (written first):**
   - `projected_columns = None` + `pbc_predicate = Some(_)` (returns all columns filtered; no panic).
   - `projected_columns = None` + `pbc_predicate = None` + `runtime_filter = Some(_)` (returns all columns with real values; no null placeholders).
   - Unsorted (`[2, 0]`) and duplicate (`[1, 1]`) `projected_columns` across all four `(pbc, runtime_filter)` combinations.
   - Request fields: wrong `physical_descriptor_fingerprint` and wrong `table_object_id` -> `DescriptorEvolved`; `row_identity = Append` and `update_fence = Some(_)` -> error; `row_limit = Some(0)` and `Some(k)` stop early with exact counts; `morsel` partitions multi-row-group files disjointly with no duplicates or missing rows.
   - Empty projection `projected_columns = Some([])` (`SELECT COUNT(*)`, with and without `WHERE` / runtime filter) preserves exact row count.
2. **D4 Parquet type matrix (Acceptance 4):**
   - Round-trip SQL queries over Parquet files covering every admitted row of D4, including nulls, pre-1970 timestamps (`Timestamp(s|ms|us|ns, None | "+00:00" | "America/New_York")` and `INT96`), `Int8`/`Int16`/`UInt8`/`UInt16`/`UInt32`, `LargeUtf8`, `Utf8View`, `Dictionary(_, Utf8|LargeUtf8|Utf8View|Int32)`, and `Decimal128(p, s)`.
   - Scan-time value errors naming the column (never null, never wrapped): `Timestamp(s, _)` overflow (`i64::MAX / 1000 + 1`, `i64::MIN / 1000 - 1`), `INT96` out-of-range (`1600-01-01`, `9999-12-31`, `nanos_of_day >= 86_400_000_000_000`), and `LargeUtf8` > 2 GiB offset error (unit test on normalization).
   - Registration-time refusals naming the column: `UInt64`, `Float16`, `Decimal256`, negative-scale decimal, `Date64`, `Time32`/`Time64`, `Binary`/`LargeBinary`/`FixedSizeBinary`/`BinaryView`, `List`, `Struct`, `Map`, `Null`, empty and invalid timezone strings.
3. **D7 Row-group pruning, facts, and file stability:**
   - Multi-row-group Parquet tests asserting `pruned_row_groups > 0` and exact results for `Eq`, `Lt`, `Lte`, `Gt`, `Gte`, `And`, `Or`, `IsNull`, `IsNotNull`, `InList`, widened ints (`Int8`, `UInt32`), `Float32`/`Float64`, `Utf8`/dictionary strings, and deprecated `min`/`max` fail-open.
   - **`Float64` `NaN` pruning parity:** a `Float64` column containing `NaN` gives the exact same rows with row-group pruning enabled and disabled (agreeing with `pbc.rs:1187`, which compares `NaN` as false).
   - `Date32`, `Timestamp`, and `Decimal128` predicates fail open on pruning and still return exact filtered rows.
   - **Dictionary-expansion test:** Parquet file with one long string repeated across many rows via dictionary encoding verifies `byte_upper_bound == None`, `row_upper_bound == Some(exact_rows)`, and triggers L0c2's local memory limit under a tight budget instead of trusting footer size.
   - **Local hash join admission & `CROSS JOIN` refusal:** an inner hash join over registered Parquet tables (with `byte_upper_bound == None`) is admitted as `LocalHashJoin` on `row_upper_bound` + `single_partition_execution` + `local_hash_join_memory_per_task` alone; a `CROSS JOIN` between two multi-row Parquet tables with no broadcast hint returns the binder's expected refusal error (`binder/join.rs:888`).
   - **File stability & concurrency:** test replacement of the path by `rename` (succeeds and reads original registered inode), truncation (fails naming the table), in-place rewrite changing length or `mtime` (fails naming the table — including when `row_limit` is reached on the last yielded batch and when `row_limit == Some(0)` at `open`), and two concurrent `collect` calls over the same registered Parquet table (verifying `pread` has no offset races).
4. **D6 Cancellation (Acceptance 5):**
   - Pre-cancelled token returns `StorageError::Cancelled` without reading row groups.
   - Token cancelled mid-scan across multiple row groups stops at the next row-group/batch boundary with `StorageError::Cancelled`, leaves the spill directory empty, and the next query succeeds.
5. **Acceptance 2 (SQL half) and Acceptance 6:**
   - The SQL parity corpus over Parquet-registered tables in `toron-local` vs 1-worker and 4-worker clusters runs in the post-L1b harness outside `toron-local` (keeping `toron-local` independent of `toron`, as in ADR 0775).
   - `nilket/scripts/core-dependency-guard.sh` passes with `toron-local` depending on `parquet = "58.3.0"`.
   - `cargo test -p toron-local`, `cargo clippy -p toron-local --all-targets -- -D warnings`, and `cargo fmt --check` pass cleanly.

## Out of scope

- Non-scalar `CROSS JOIN` over Parquet tables with no broadcast hint (refused by the binder at `binder/join.rs:888` in R1 because Parquet leaves `byte_upper_bound` empty and `TableOptimizerFacts` has no `estimated_byte_size`; scalar `CROSS JOIN` remains exempt per `binder/join.rs:821-842`).
- Extending `PbcCompiler` to push down `Date32`, `Timestamp`, or `Decimal128` literals.
- Page-level (`ColumnIndex`/`OffsetIndex`) skipping or async object-store Parquet IO.
- CSV ingestion, Parquet writes, multi-file globs, or schema evolution across files.
