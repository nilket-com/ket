//! Canonical SHA-256 Arrow IPC result digest (ADR 0769 D6).
//!
//! Every component is explicitly framed with fixed-width little-endian `u64` length prefixes
//! and explicit per-cell null flags so boundary shifts (`("ab", "c")` vs `("a", "bc")`),
//! null-vs-empty-string distinctions, row reordering, schema changes, and batch-boundary
//! differences are handled unambiguously.

use std::io::Cursor;

use arrow::array::{
	Array, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array, Float32Array,
	Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
	LargeStringArray, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
	TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
	UInt64Array,
};
use arrow::datatypes::{DataType, Schema, TimeUnit};
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;
use sha2::{Digest, Sha256};
use toron_client::QueryResult;

/// Canonical SHA-256 hex digest of a result-bearing `QueryResult`.
///
/// Asserts that total rows decoded across all Arrow IPC stream batches equal
/// `result.row_count`. Do not call on non-result-bearing DML (`DELETE`, `INSERT`) that
/// return affected `row_count` with empty `batches`.
pub fn digest_query_result(result: &QueryResult) -> String {
	let (schema, batches) = decode_query_result(result);
	let decoded_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
	assert_eq!(
		decoded_rows, result.row_count,
		"decoded Arrow IPC row count ({decoded_rows}) != QueryResult.row_count ({})",
		result.row_count
	);
	digest_batches(schema.as_ref(), &batches)
}

/// Decodes all Arrow IPC streams in `result.batches`, asserting consistent schemas across
/// every stream and batch.
pub fn decode_query_result(result: &QueryResult) -> (Option<Schema>, Vec<RecordBatch>) {
	let mut schema: Option<Schema> = None;
	let mut batches = Vec::new();
	for bytes in &result.batches {
		let reader = StreamReader::try_new(Cursor::new(bytes), None)
			.expect("decode Arrow IPC stream from QueryResult");
		let stream_schema = reader.schema().as_ref().clone();
		if let Some(ref expected) = schema {
			assert_eq!(
				expected, &stream_schema,
				"inconsistent Arrow schema across QueryResult streams"
			);
		} else {
			schema = Some(stream_schema);
		}
		for batch in reader {
			let batch = batch.expect("decode Arrow RecordBatch");
			if let Some(ref expected) = schema {
				assert_eq!(
					expected,
					batch.schema().as_ref(),
					"inconsistent Arrow schema across RecordBatches"
				);
			}
			batches.push(batch);
		}
	}
	(schema, batches)
}

/// Canonical SHA-256 hex digest over an optional schema and slice of `RecordBatch`es.
///
/// Batch boundaries are erased: splitting the same logical rows across different batch
/// sizes produces the exact same digest.
pub fn digest_batches(schema: Option<&Schema>, batches: &[RecordBatch]) -> String {
	let mut hasher = Sha256::new();
	hasher.update(b"nilket-e2e-canonical-arrow-v1\0");

	match schema {
		None => {
			assert!(
				batches.is_empty(),
				"non-empty batches require an Arrow schema"
			);
			hasher.update([0u8]);
		}
		Some(schema) => {
			hasher.update([1u8]);
			hash_u64(&mut hasher, schema.fields().len() as u64);
			for field in schema.fields() {
				hash_bytes(&mut hasher, field.name().as_bytes());
				let dtype = format!("{:?}", field.data_type());
				hash_bytes(&mut hasher, dtype.as_bytes());
				hasher.update([u8::from(field.is_nullable())]);
			}
		}
	}

	let total_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
	hash_u64(&mut hasher, total_rows);

	for batch in batches {
		let num_cols = batch.num_columns();
		for row in 0..batch.num_rows() {
			for col_idx in 0..num_cols {
				let col = batch.column(col_idx);
				hash_cell(&mut hasher, col.as_ref(), row);
			}
		}
	}

	format!("{:x}", hasher.finalize())
}

fn hash_u64(hasher: &mut Sha256, value: u64) {
	hasher.update(value.to_le_bytes());
}

fn hash_bytes(hasher: &mut Sha256, bytes: &[u8]) {
	hash_u64(hasher, bytes.len() as u64);
	hasher.update(bytes);
}

fn hash_cell(hasher: &mut Sha256, col: &dyn Array, row: usize) {
	if col.is_null(row) {
		hasher.update([0u8]);
		return;
	}
	hasher.update([1u8]);
	match col.data_type() {
		DataType::Boolean => {
			let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
			hasher.update([u8::from(arr.value(row))]);
		}
		DataType::Int8 => {
			let arr = col.as_any().downcast_ref::<Int8Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Int16 => {
			let arr = col.as_any().downcast_ref::<Int16Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Int32 => {
			let arr = col.as_any().downcast_ref::<Int32Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Int64 => {
			let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::UInt8 => {
			let arr = col.as_any().downcast_ref::<UInt8Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::UInt16 => {
			let arr = col.as_any().downcast_ref::<UInt16Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::UInt32 => {
			let arr = col.as_any().downcast_ref::<UInt32Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::UInt64 => {
			let arr = col.as_any().downcast_ref::<UInt64Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Float32 => {
			let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
			let v = arr.value(row);
			// Canonicalize -0.0 and NaN bit patterns for deterministic hashing.
			let bits = if v.is_nan() {
				f32::NAN.to_bits()
			} else if v == 0.0 {
				0.0f32.to_bits()
			} else {
				v.to_bits()
			};
			hasher.update(bits.to_le_bytes());
		}
		DataType::Float64 => {
			let arr = col.as_any().downcast_ref::<Float64Array>().unwrap();
			let v = arr.value(row);
			let bits = if v.is_nan() {
				f64::NAN.to_bits()
			} else if v == 0.0 {
				0.0f64.to_bits()
			} else {
				v.to_bits()
			};
			hasher.update(bits.to_le_bytes());
		}
		DataType::Utf8 => {
			let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
			hash_bytes(hasher, arr.value(row).as_bytes());
		}
		DataType::LargeUtf8 => {
			let arr = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
			hash_bytes(hasher, arr.value(row).as_bytes());
		}
		DataType::Binary => {
			let arr = col.as_any().downcast_ref::<BinaryArray>().unwrap();
			hash_bytes(hasher, arr.value(row));
		}
		DataType::LargeBinary => {
			let arr = col.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
			hash_bytes(hasher, arr.value(row));
		}
		DataType::Date32 => {
			let arr = col.as_any().downcast_ref::<Date32Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Date64 => {
			let arr = col.as_any().downcast_ref::<Date64Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Timestamp(TimeUnit::Second, _) => {
			let arr = col.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Timestamp(TimeUnit::Millisecond, _) => {
			let arr = col
				.as_any()
				.downcast_ref::<TimestampMillisecondArray>()
				.unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Timestamp(TimeUnit::Microsecond, _) => {
			let arr = col
				.as_any()
				.downcast_ref::<TimestampMicrosecondArray>()
				.unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Timestamp(TimeUnit::Nanosecond, _) => {
			let arr = col
				.as_any()
				.downcast_ref::<TimestampNanosecondArray>()
				.unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		DataType::Decimal128(_, _) => {
			let arr = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
			hasher.update(arr.value(row).to_le_bytes());
		}
		other => panic!("unsupported Arrow DataType in canonical digest: {other:?}"),
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use arrow::datatypes::Field;
	use arrow::ipc::writer::StreamWriter;

	use super::*;

	fn encode_ipc(batches: &[RecordBatch]) -> Vec<u8> {
		let mut buf = Vec::new();
		let schema = batches[0].schema();
		let mut writer = StreamWriter::try_new(&mut buf, &schema).unwrap();
		for batch in batches {
			writer.write(batch).unwrap();
		}
		writer.finish().unwrap();
		buf
	}

	fn make_batch(rows: &[(i64, Option<&str>)]) -> RecordBatch {
		let schema = Arc::new(Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]));
		RecordBatch::try_new(
			schema,
			vec![
				Arc::new(Int64Array::from(
					rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
				)),
				Arc::new(StringArray::from(
					rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
				)),
			],
		)
		.unwrap()
	}

	#[test]
	fn canonical_digest_erases_batch_boundaries() {
		let one = make_batch(&[(1, Some("a")), (2, None), (3, Some(""))]);
		let split_a = make_batch(&[(1, Some("a"))]);
		let split_b = make_batch(&[(2, None), (3, Some(""))]);

		let r1 = QueryResult {
			batches: vec![encode_ipc(&[one])],
			row_count: 3,
		};
		let r2 = QueryResult {
			batches: vec![encode_ipc(&[split_a]), encode_ipc(&[split_b])],
			row_count: 3,
		};
		assert_eq!(digest_query_result(&r1), digest_query_result(&r2));
	}

	#[test]
	fn canonical_digest_distinguishes_null_empty_value_order_and_framing() {
		let base = QueryResult {
			batches: vec![encode_ipc(&[make_batch(&[
				(1, Some("ab")),
				(2, Some("c")),
			])])],
			row_count: 2,
		};
		let boundary_shift = QueryResult {
			batches: vec![encode_ipc(&[make_batch(&[
				(1, Some("a")),
				(2, Some("bc")),
			])])],
			row_count: 2,
		};
		let reordered = QueryResult {
			batches: vec![encode_ipc(&[make_batch(&[
				(2, Some("c")),
				(1, Some("ab")),
			])])],
			row_count: 2,
		};
		let with_null = QueryResult {
			batches: vec![encode_ipc(&[make_batch(&[(1, None)])])],
			row_count: 1,
		};
		let with_empty = QueryResult {
			batches: vec![encode_ipc(&[make_batch(&[(1, Some(""))])])],
			row_count: 1,
		};

		let d_base = digest_query_result(&base);
		assert_ne!(d_base, digest_query_result(&boundary_shift));
		assert_ne!(d_base, digest_query_result(&reordered));
		assert_ne!(
			digest_query_result(&with_null),
			digest_query_result(&with_empty)
		);
	}

	#[test]
	#[should_panic(expected = "decoded Arrow IPC row count")]
	fn canonical_digest_rejects_row_count_mismatch() {
		let bad = QueryResult {
			batches: vec![encode_ipc(&[make_batch(&[(1, Some("x"))])])],
			row_count: 2,
		};
		let _ = digest_query_result(&bad);
	}
}
