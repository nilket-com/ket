use crate::exec::local;
use std::collections::HashSet;

use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
#[cfg(test)]
use nilket_primitives::schema::runtime_filter_might_contain as schema_runtime_filter_might_contain;
use nilket_primitives::schema::{
	PhysicalDescriptorFingerprint, RUNTIME_FILTER_HASH_SEED, RUNTIME_FILTER_KEY_ENCODING_VERSION,
	RuntimeFilterBloom, RuntimeFilterDescriptor, RuntimeFilterDropReason, RuntimeFilterKeyType,
	RuntimeFilterKind, encode_runtime_filter_key, insert_runtime_filter_encoded_key,
	insert_runtime_filter_exact_set_into_bloom, runtime_filter_exact_set_from_encoded_keys,
	runtime_filter_exact_set_keys, runtime_filter_key_type as schema_runtime_filter_key_type,
};

use crate::distributed::task_telemetry::RuntimeFilterFragment;
use crate::error::ExecutionError;
use crate::ir::{BoundExprProgram, ColumnOrdinal};

const TARGET_FP_RATE_BP: u16 = 100;
const MIN_FILTER_BYTES: usize = 16 * 1024;
// 4 MiB clears the optimal (9.585 bits/key) allocation for the largest measured
// build-side key counts (~2.63M keys want ~3.15 MiB); below the cap the sizing
// formula still allocates only the optimal bytes, so smaller filters are unchanged.
const MAX_FILTER_BYTES: usize = 4 * 1024 * 1024;
const EXACT_FILTER_MAX_BYTES: usize = MIN_FILTER_BYTES;

pub fn build_runtime_filter_fragment(
	batches: &[RecordBatch],
	key: &BoundExprProgram,
) -> Result<Option<RuntimeFilterFragment>, ExecutionError> {
	let Some((ordinal, key_type)) = single_supported_key(key) else {
		return Ok(None);
	};
	build_runtime_filter_fragment_for_ordinal(batches, ordinal, key_type)
}

pub(crate) fn build_runtime_filter_fragment_for_ordinal(
	batches: &[RecordBatch],
	ordinal: ColumnOrdinal,
	key_type: RuntimeFilterKeyType,
) -> Result<Option<RuntimeFilterFragment>, ExecutionError> {
	build_cancellable_fragment(batches, ordinal, key_type, None)
}

// A failed advisory filter is discarded before any request is opened.
pub(super) fn descriptor_charge(
	filter: &RuntimeFilterDescriptor,
	memory: local::memory::Memory<'_>,
) -> Result<local::memory::Charge, ExecutionError> {
	let payload = match &filter.kind {
		RuntimeFilterKind::Bloom(b) => b.payload.capacity(),
		RuntimeFilterKind::ExactSet(e) => e.encoded_keys.capacity(),
	};
	memory.reserve::<u8>(
		payload
			.saturating_add(
				filter
					.key_types
					.capacity()
					.saturating_mul(size_of::<RuntimeFilterKeyType>()),
			)
			.saturating_add(
				filter
					.probe_key_columns
					.capacity()
					.saturating_mul(size_of::<u32>()),
			),
		"runtime filter",
	)
}

#[derive(Default)]
struct FilterStorage {
	slots: local::memory::Charge,
	keys: local::memory::Charge,
}
impl FilterStorage {
	fn insert(
		&mut self,
		set: &mut HashSet<Vec<u8>>,
		key: Vec<u8>,
		memory: local::memory::Memory<'_>,
	) -> Result<bool, ExecutionError> {
		if memory.0.is_some() {
			if set.contains(&key) {
				return Ok(false);
			}
			if set.len() == set.capacity() {
				let width = size_of::<Vec<u8>>() + 16;
				let mut replacement = HashSet::new();
				let count = set.len().saturating_add(1);
				let mut next =
					memory.reserve::<u8>(count.saturating_mul(width), "runtime filter slots")?;
				replacement
					.try_reserve(count)
					.map_err(|e| ExecutionError::Kernel {
						message: e.to_string(),
					})?;
				next.resize(
					replacement.capacity().saturating_mul(width),
					"runtime filter slots",
				)?;
				replacement.extend(set.drain());
				*set = replacement;
				self.slots = next;
			}
			if !self.keys.active() {
				self.keys = memory.reserve::<u8>(0, "runtime filter keys")?;
			}
			self.keys.add(key.capacity(), "runtime filter keys")?;
		}
		Ok(set.insert(key))
	}
}
pub(super) fn build_cancellable_fragment(
	batches: &[RecordBatch],
	ordinal: ColumnOrdinal,
	key_type: RuntimeFilterKeyType,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<RuntimeFilterFragment>, ExecutionError> {
	local::check(cancel)?;
	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut storage = FilterStorage::default();
	let non_null_count = non_null_key_count(batches, ordinal, cancel)?;
	let exact_byte_budget =
		u32::try_from(EXACT_FILTER_MAX_BYTES).expect("exact filter byte budget fits u32");
	let mut exact_keys = HashSet::new();
	let mut exact_payload_bytes = 0usize;
	let mut exact_overflow = false;

	for batch in batches {
		local::check(cancel)?;

		let array = runtime_filter_key_array(batch, ordinal)?;
		for row in 0..batch.num_rows() {
			local::check_row(cancel, row)?;

			if let Some(encoded) =
				encode_runtime_filter_key(array.as_ref(), row).map_err(runtime_filter_error)?
				&& storage.insert(&mut exact_keys, encoded.clone(), memory)?
			{
				exact_payload_bytes = exact_payload_bytes
					.saturating_add(exact_payload_len(&encoded).map_err(runtime_filter_error)?);
				if exact_payload_bytes > EXACT_FILTER_MAX_BYTES {
					exact_overflow = true;
					break;
				}
			}
		}
		if exact_overflow {
			break;
		}
	}

	if !exact_overflow {
		let _encoded = memory.reserve::<u8>(exact_payload_bytes, "runtime filter output")?;
		let exact_set = runtime_filter_exact_set_from_encoded_keys(
			exact_keys.into_iter().collect(),
			exact_byte_budget,
		)
		.map_err(runtime_filter_error)?;
		return Ok(Some(RuntimeFilterFragment {
			key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
			key_types: vec![key_type],
			kind: RuntimeFilterKind::ExactSet(exact_set),
		}));
	}

	drop((exact_keys, storage));
	build_bloom_runtime_filter_fragment(batches, ordinal, key_type, non_null_count, cancel)
}

pub struct RuntimeFilterFragmentBuilder {
	ordinal: ColumnOrdinal,
	key_type: RuntimeFilterKeyType,
	encoded_keys: HashSet<Vec<u8>>,
	exact_payload_bytes: usize,
	exact_overflow: bool,
	non_null_count: usize,
	saw_batch: bool,
}

impl RuntimeFilterFragmentBuilder {
	pub fn new(key: &BoundExprProgram) -> Option<Self> {
		let (ordinal, key_type) = single_supported_key(key)?;
		Some(Self {
			ordinal,
			key_type,
			encoded_keys: HashSet::new(),
			exact_payload_bytes: 0,
			exact_overflow: false,
			non_null_count: 0,
			saw_batch: false,
		})
	}

	pub fn push_batch(&mut self, batch: &RecordBatch) -> Result<(), ExecutionError> {
		self.saw_batch = true;
		let array = runtime_filter_key_array(batch, self.ordinal)?;
		for row in 0..batch.num_rows() {
			let Some(encoded) =
				encode_runtime_filter_key(array.as_ref(), row).map_err(runtime_filter_error)?
			else {
				continue;
			};
			self.non_null_count = self.non_null_count.saturating_add(1);
			if self.encoded_keys.insert(encoded.clone()) && !self.exact_overflow {
				self.exact_payload_bytes = self
					.exact_payload_bytes
					.saturating_add(exact_payload_len(&encoded).map_err(runtime_filter_error)?);
				if self.exact_payload_bytes > EXACT_FILTER_MAX_BYTES {
					self.exact_overflow = true;
				}
			}
		}
		Ok(())
	}

	pub fn finish(self) -> Result<Option<RuntimeFilterFragment>, ExecutionError> {
		if !self.saw_batch {
			return Ok(None);
		}
		if !self.exact_overflow {
			let exact_set = runtime_filter_exact_set_from_encoded_keys(
				self.encoded_keys.into_iter().collect(),
				u32::try_from(EXACT_FILTER_MAX_BYTES).expect("exact filter byte budget fits u32"),
			)
			.map_err(runtime_filter_error)?;
			return Ok(Some(RuntimeFilterFragment {
				key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
				key_types: vec![self.key_type],
				kind: RuntimeFilterKind::ExactSet(exact_set),
			}));
		}

		let sizing_key_count = if self.non_null_count > cap_distinct_threshold() {
			self.non_null_count
		} else {
			self.encoded_keys.len()
		};
		let sizing = bloom_sizing(sizing_key_count);
		let mut payload = vec![0u8; sizing.byte_budget];
		for encoded in &self.encoded_keys {
			insert_key(&mut payload, sizing.bit_count, sizing.hash_count, encoded);
		}
		Ok(Some(RuntimeFilterFragment {
			key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
			key_types: vec![self.key_type],
			kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
				hash_seed: RUNTIME_FILTER_HASH_SEED,
				bit_count: sizing.bit_count,
				hash_count: sizing.hash_count,
				byte_budget: u32::try_from(sizing.byte_budget)
					.expect("filter byte budget fits u32"),
				target_fp_rate_bp: TARGET_FP_RATE_BP,
				payload,
			}),
		}))
	}
}

fn build_bloom_runtime_filter_fragment(
	batches: &[RecordBatch],
	ordinal: ColumnOrdinal,
	key_type: RuntimeFilterKeyType,
	non_null_count: usize,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<RuntimeFilterFragment>, ExecutionError> {
	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut storage = FilterStorage::default();
	local::check(cancel)?;
	if non_null_count > cap_distinct_threshold() {
		let sizing = bloom_sizing(non_null_count);
		let _payload = memory.reserve::<u8>(sizing.byte_budget, "runtime filter bloom")?;
		let mut payload = vec![0u8; sizing.byte_budget];
		for batch in batches {
			local::check(cancel)?;

			let array = runtime_filter_key_array(batch, ordinal)?;
			for row in 0..batch.num_rows() {
				local::check_row(cancel, row)?;

				if let Some(encoded) =
					encode_runtime_filter_key(array.as_ref(), row).map_err(runtime_filter_error)?
				{
					insert_key(&mut payload, sizing.bit_count, sizing.hash_count, &encoded);
				}
			}
		}
		return Ok(Some(RuntimeFilterFragment {
			key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
			key_types: vec![key_type],
			kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
				hash_seed: RUNTIME_FILTER_HASH_SEED,
				bit_count: sizing.bit_count,
				hash_count: sizing.hash_count,
				byte_budget: u32::try_from(sizing.byte_budget)
					.expect("filter byte budget fits u32"),
				target_fp_rate_bp: TARGET_FP_RATE_BP,
				payload,
			}),
		}));
	}

	let mut keys = HashSet::new();
	for batch in batches {
		local::check(cancel)?;

		let array = runtime_filter_key_array(batch, ordinal)?;
		for row in 0..batch.num_rows() {
			local::check_row(cancel, row)?;

			if let Some(encoded) =
				encode_runtime_filter_key(array.as_ref(), row).map_err(runtime_filter_error)?
			{
				storage.insert(&mut keys, encoded, memory)?;
			}
		}
	}

	let sizing = bloom_sizing(keys.len());
	let _payload = memory.reserve::<u8>(sizing.byte_budget, "runtime filter bloom")?;
	let mut payload = vec![0u8; sizing.byte_budget];
	for (checked_rows, encoded) in keys.iter().enumerate() {
		local::check_row(cancel, checked_rows)?;

		insert_key(&mut payload, sizing.bit_count, sizing.hash_count, encoded);
	}

	Ok(Some(RuntimeFilterFragment {
		key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
		key_types: vec![key_type],
		kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
			hash_seed: RUNTIME_FILTER_HASH_SEED,
			bit_count: sizing.bit_count,
			hash_count: sizing.hash_count,
			byte_budget: u32::try_from(sizing.byte_budget).expect("filter byte budget fits u32"),
			target_fp_rate_bp: TARGET_FP_RATE_BP,
			payload,
		}),
	}))
}

fn runtime_filter_key_array(
	batch: &RecordBatch,
	ordinal: ColumnOrdinal,
) -> Result<&ArrayRef, ExecutionError> {
	batch
		.columns()
		.get(ordinal.0 as usize)
		.ok_or_else(|| ExecutionError::InvalidExpression {
			message: format!("runtime filter key ordinal {} is out of bounds", ordinal.0),
		})
}

fn non_null_key_count(
	batches: &[RecordBatch],
	ordinal: ColumnOrdinal,
	cancel: Option<&local::LocalCancel>,
) -> Result<usize, ExecutionError> {
	local::check(cancel)?;
	let mut count = 0usize;
	for batch in batches {
		local::check(cancel)?;

		let array = runtime_filter_key_array(batch, ordinal)?;
		count = count.saturating_add(batch.num_rows().saturating_sub(array.null_count()));
	}
	Ok(count)
}

#[cfg(test)]
pub(crate) fn runtime_filter_might_contain(
	descriptor: &RuntimeFilterDescriptor,
	array: &ArrayRef,
	row: usize,
) -> Result<bool, ExecutionError> {
	schema_runtime_filter_might_contain(descriptor, array.as_ref(), row)
		.map_err(runtime_filter_error)
}

pub fn descriptor_from_fragment(
	fragment: &RuntimeFilterFragment,
	probe_key_columns: Vec<u32>,
	probe_descriptor_fingerprint: PhysicalDescriptorFingerprint,
) -> RuntimeFilterDescriptor {
	RuntimeFilterDescriptor {
		key_encoding_version: fragment.key_encoding_version,
		key_types: fragment.key_types.clone(),
		probe_key_columns,
		kind: fragment.kind.clone(),
		probe_descriptor_fingerprint,
	}
}

/// Returns true iff `left` and `right` can be unified by `merge_fragments`.
///
/// Same-kind pairs require parameter compatibility (Blooms must share
/// hash/bit/budget shape; ExactSets must share `byte_budget`). Mixed-kind
/// pairs (Bloom + ExactSet, in either order) are always reported compatible
/// — the merge unifies them by lowering the ExactSet keys into the Bloom
/// payload, producing a Bloom output per the contract's
/// "Bloom in → Bloom out" rule.
pub(crate) fn fragments_compatible(
	left: &RuntimeFilterFragment,
	right: &RuntimeFilterFragment,
) -> bool {
	if left.key_encoding_version != right.key_encoding_version || left.key_types != right.key_types
	{
		return false;
	}
	match (&left.kind, &right.kind) {
		(RuntimeFilterKind::Bloom(left), RuntimeFilterKind::Bloom(right)) => {
			blooms_compatible(left, right)
		}
		(RuntimeFilterKind::ExactSet(left), RuntimeFilterKind::ExactSet(right)) => {
			left.byte_budget == right.byte_budget
		}
		(RuntimeFilterKind::Bloom(_), RuntimeFilterKind::ExactSet(_))
		| (RuntimeFilterKind::ExactSet(_), RuntimeFilterKind::Bloom(_)) => true,
	}
}

pub fn merge_fragments(
	target: &mut RuntimeFilterFragment,
	fragment: &RuntimeFilterFragment,
) -> bool {
	if !fragments_compatible(target, fragment) {
		return false;
	}
	let next_kind = match (&target.kind, &fragment.kind) {
		(RuntimeFilterKind::Bloom(target), RuntimeFilterKind::Bloom(fragment)) => {
			let mut bloom = target.clone();
			merge_bloom_payload(&mut bloom, fragment);
			RuntimeFilterKind::Bloom(bloom)
		}
		(
			RuntimeFilterKind::ExactSet(target_exact),
			RuntimeFilterKind::ExactSet(fragment_exact),
		) => {
			let mut keys = match runtime_filter_exact_set_keys(target_exact) {
				Ok(keys) => keys,
				Err(_) => return false,
			};
			let fragment_keys = match runtime_filter_exact_set_keys(fragment_exact) {
				Ok(keys) => keys,
				Err(_) => return false,
			};
			keys.extend(fragment_keys);
			match runtime_filter_exact_set_from_encoded_keys(keys.clone(), target_exact.byte_budget)
			{
				Ok(exact) => RuntimeFilterKind::ExactSet(exact),
				Err(_) => match bloom_from_encoded_keys(keys) {
					Ok(bloom) => RuntimeFilterKind::Bloom(bloom),
					Err(_) => return false,
				},
			}
		}
		(RuntimeFilterKind::Bloom(target_bloom), RuntimeFilterKind::ExactSet(fragment_exact)) => {
			let mut bloom = target_bloom.clone();
			if insert_runtime_filter_exact_set_into_bloom(fragment_exact, &mut bloom).is_err() {
				return false;
			}
			RuntimeFilterKind::Bloom(bloom)
		}
		(RuntimeFilterKind::ExactSet(target_exact), RuntimeFilterKind::Bloom(fragment_bloom)) => {
			let mut bloom = fragment_bloom.clone();
			if insert_runtime_filter_exact_set_into_bloom(target_exact, &mut bloom).is_err() {
				return false;
			}
			RuntimeFilterKind::Bloom(bloom)
		}
	};
	target.kind = next_kind;
	true
}

fn blooms_compatible(left: &RuntimeFilterBloom, right: &RuntimeFilterBloom) -> bool {
	left.hash_seed == right.hash_seed
		&& left.bit_count == right.bit_count
		&& left.hash_count == right.hash_count
		&& left.byte_budget == right.byte_budget
		&& left.target_fp_rate_bp == right.target_fp_rate_bp
		&& left.payload.len() == right.payload.len()
}

fn merge_bloom_payload(target: &mut RuntimeFilterBloom, fragment: &RuntimeFilterBloom) {
	for (target_byte, fragment_byte) in target.payload.iter_mut().zip(&fragment.payload) {
		*target_byte |= *fragment_byte;
	}
}

fn bloom_from_encoded_keys(
	keys: Vec<Vec<u8>>,
) -> Result<RuntimeFilterBloom, RuntimeFilterDropReason> {
	let sizing = bloom_sizing(keys.len());
	let mut bloom = RuntimeFilterBloom {
		hash_seed: RUNTIME_FILTER_HASH_SEED,
		bit_count: sizing.bit_count,
		hash_count: sizing.hash_count,
		byte_budget: u32::try_from(sizing.byte_budget).expect("filter byte budget fits u32"),
		target_fp_rate_bp: TARGET_FP_RATE_BP,
		payload: vec![0u8; sizing.byte_budget],
	};
	for encoded in keys {
		insert_runtime_filter_encoded_key(
			&mut bloom.payload,
			bloom.bit_count,
			bloom.hash_count,
			bloom.hash_seed,
			&encoded,
		);
	}
	Ok(bloom)
}

pub fn runtime_filter_key_type(data_type: &DataType) -> Option<RuntimeFilterKeyType> {
	schema_runtime_filter_key_type(data_type)
}

pub(crate) fn single_supported_key(
	key: &BoundExprProgram,
) -> Option<(ColumnOrdinal, RuntimeFilterKeyType)> {
	let column = key.single_column_root()?;
	runtime_filter_key_type(&column.data_type).map(|key_type| (column.ordinal, key_type))
}

struct BloomSizing {
	bit_count: u32,
	hash_count: u8,
	byte_budget: usize,
}

fn bloom_sizing(distinct_keys: usize) -> BloomSizing {
	let optimal_bits = if distinct_keys == 0 {
		MIN_FILTER_BYTES * 8
	} else {
		((distinct_keys as f64) * 9.585_058).ceil() as usize
	};
	let byte_budget = optimal_bits
		.div_ceil(8)
		.clamp(MIN_FILTER_BYTES, MAX_FILTER_BYTES);
	let bit_count = u32::try_from(byte_budget * 8).expect("filter bit count fits u32");
	let hash_count = if distinct_keys == 0 {
		1
	} else {
		let hash_sizing_bits = optimal_bits.min(byte_budget * 8);
		let optimal =
			((hash_sizing_bits as f64 / distinct_keys as f64) * std::f64::consts::LN_2).round();
		(optimal as u8).max(1)
	};
	BloomSizing {
		bit_count,
		hash_count,
		byte_budget,
	}
}

fn cap_distinct_threshold() -> usize {
	((MAX_FILTER_BYTES * 8) as f64 / 9.585_058).floor() as usize
}

fn insert_key(payload: &mut [u8], bit_count: u32, hash_count: u8, encoded: &[u8]) {
	insert_runtime_filter_encoded_key(
		payload,
		bit_count,
		hash_count,
		RUNTIME_FILTER_HASH_SEED,
		encoded,
	);
}

fn exact_payload_len(encoded: &[u8]) -> Result<usize, RuntimeFilterDropReason> {
	let _ = u32::try_from(encoded.len()).map_err(|_| RuntimeFilterDropReason::UnsupportedShape)?;
	encoded
		.len()
		.checked_add(4)
		.ok_or(RuntimeFilterDropReason::UnsupportedShape)
}

fn runtime_filter_error(error: RuntimeFilterDropReason) -> ExecutionError {
	ExecutionError::InvalidExpression {
		message: format!("runtime filter {error}"),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use arrow::array::{Float64Array, Int32Array, Int64Array};
	use arrow::datatypes::{Field, Schema, TimeUnit};
	use nilket_primitives::schema::{
		LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy,
		TableObjectId, TableSchemaDescriptor,
	};
	use std::sync::Arc;

	#[test]
	fn adr461_bloom_cap_covers_measured_key_counts_without_small_filter_drift() {
		// 2.63M keys sat in the clamped band under the 1 MiB cap (~3.19 bits/key);
		// the raised cap must give them the designed allocation. Fails under the
		// old cap: 2_630_000 * 9.585 bits ≈ 3.15 MiB > 1 MiB.
		let large = bloom_sizing(2_630_000);
		assert!(
			(large.bit_count as f64) / 2_630_000.0 >= 9.0,
			"large filters must reach ~9.585 bits/key, got {} bits for 2.63M keys",
			large.bit_count
		);
		assert!(large.byte_budget <= MAX_FILTER_BYTES);
		// Below the old threshold, sizing is byte-identical to the pre-raise
		// formula: optimal bits, unclamped.
		let small = bloom_sizing(500_000);
		assert_eq!(
			small.byte_budget,
			((500_000.0f64 * 9.585_058).ceil() as usize).div_ceil(8)
		);
		// The minimum clamp is untouched.
		assert_eq!(bloom_sizing(0).byte_budget, MIN_FILTER_BYTES);
	}

	#[test]
	fn runtime_filter_generation_preserves_type_tag() {
		let int32 = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
		let int64 = Arc::new(Int64Array::from(vec![1])) as ArrayRef;

		assert_ne!(
			encode_runtime_filter_key(int32.as_ref(), 0).unwrap(),
			encode_runtime_filter_key(int64.as_ref(), 0).unwrap()
		);
	}

	#[test]
	fn runtime_filter_generation_no_false_negatives() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
		let batch = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef],
		)
		.unwrap();
		let key = key_expr(DataType::Int32, true);
		let fragment = build_runtime_filter_fragment(std::slice::from_ref(&batch), &key)
			.unwrap()
			.expect("fragment");
		let RuntimeFilterKind::ExactSet(exact_set) = &fragment.kind else {
			panic!("small build set should emit ExactSet");
		};
		assert_eq!(exact_set.encoded_key_count, 4);
		let descriptor =
			descriptor_from_fragment(&fragment, vec![0], runtime_filter_test_fingerprint());

		for row in 0..batch.num_rows() {
			assert!(runtime_filter_might_contain(&descriptor, batch.column(0), row).unwrap());
		}
	}

	#[test]
	fn runtime_filter_incremental_builder_matches_batch_builder() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let first = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from_iter_values(0_i64..2048)) as ArrayRef],
		)
		.unwrap();
		let second = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from_iter_values(2048_i64..4096)) as ArrayRef],
		)
		.unwrap();
		let batches = vec![first, second];
		let key = key_expr(DataType::Int64, true);
		let expected = build_runtime_filter_fragment(&batches, &key)
			.unwrap()
			.expect("fragment");
		let mut builder = RuntimeFilterFragmentBuilder::new(&key).expect("supported key");
		for batch in &batches {
			builder.push_batch(batch).unwrap();
		}

		assert_eq!(builder.finish().unwrap(), Some(expected));
	}

	#[test]
	fn runtime_filter_ordinal_builder_matches_program_builder() {
		let schema = Arc::new(Schema::new(vec![
			Field::new("join_key", DataType::Int64, false),
			Field::new("sibling_key", DataType::Int64, false),
		]));
		let batch = RecordBatch::try_new(
			schema,
			vec![
				Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
				Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
			],
		)
		.unwrap();
		let key = key_expr(DataType::Int64, true);
		let program_fragment = build_runtime_filter_fragment(std::slice::from_ref(&batch), &key)
			.unwrap()
			.expect("program fragment");
		let ordinal_fragment = build_runtime_filter_fragment_for_ordinal(
			std::slice::from_ref(&batch),
			ColumnOrdinal(0),
			RuntimeFilterKeyType::Int64,
		)
		.unwrap()
		.expect("ordinal fragment");
		assert_eq!(program_fragment, ordinal_fragment);
		let sibling_fragment = build_runtime_filter_fragment_for_ordinal(
			std::slice::from_ref(&batch),
			ColumnOrdinal(1),
			RuntimeFilterKeyType::Int64,
		)
		.unwrap()
		.expect("sibling fragment");
		assert_ne!(program_fragment, sibling_fragment);
	}

	#[test]
	fn runtime_filter_generation_fp_rate_within_target() {
		let build_values = (0_i64..4096).collect::<Vec<_>>();
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let build = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(build_values)) as ArrayRef],
		)
		.unwrap();
		let probes = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from_iter_values(100_000_i64..110_000)) as ArrayRef],
		)
		.unwrap();
		let key = key_expr(DataType::Int64, true);
		let fragment = build_runtime_filter_fragment(&[build], &key)
			.unwrap()
			.expect("fragment");
		let RuntimeFilterKind::Bloom(_) = &fragment.kind else {
			panic!("large build set should fall back to Bloom");
		};
		let descriptor =
			descriptor_from_fragment(&fragment, vec![0], runtime_filter_test_fingerprint());
		let false_positives = (0..probes.num_rows())
			.filter(|row| {
				runtime_filter_might_contain(&descriptor, probes.column(0), *row)
					.expect("membership")
			})
			.count();

		assert!(
			false_positives <= 150,
			"false positive count {false_positives} exceeded 1.5% noise bound"
		);
	}

	#[test]
	fn runtime_filter_fragment_merge_compatibility() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let left = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef],
		)
		.unwrap();
		let right = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from(vec![3, 4])) as ArrayRef],
		)
		.unwrap();
		let key = key_expr(DataType::Int64, true);
		let mut merged = build_runtime_filter_fragment(std::slice::from_ref(&left), &key)
			.unwrap()
			.expect("left fragment");
		let right_fragment = build_runtime_filter_fragment(std::slice::from_ref(&right), &key)
			.unwrap()
			.expect("right fragment");

		assert!(fragments_compatible(&merged, &right_fragment));
		assert!(merge_fragments(&mut merged, &right_fragment));
		let descriptor =
			descriptor_from_fragment(&merged, vec![0], runtime_filter_test_fingerprint());

		for batch in [&left, &right] {
			for row in 0..batch.num_rows() {
				assert!(runtime_filter_might_contain(&descriptor, batch.column(0), row).unwrap());
			}
		}

		let mut incompatible = bloom_fragment(vec![1, 2], RuntimeFilterKeyType::Int64);
		let mut incompatible_other = incompatible.clone();
		let RuntimeFilterKind::Bloom(bloom) = &mut incompatible_other.kind else {
			panic!("expected bloom fragment");
		};
		bloom.hash_count = bloom.hash_count.saturating_add(1);
		assert!(!merge_fragments(&mut incompatible, &incompatible_other));
	}

	#[test]
	fn runtime_filter_fragment_merge_lowers_exact_overflow_to_bloom() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let left = RecordBatch::try_new(
			schema.clone(),
			vec![Arc::new(Int64Array::from_iter_values(0_i64..1000)) as ArrayRef],
		)
		.unwrap();
		let right = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from_iter_values(1000_i64..2000)) as ArrayRef],
		)
		.unwrap();
		let key = key_expr(DataType::Int64, true);
		let mut merged = build_runtime_filter_fragment(std::slice::from_ref(&left), &key)
			.unwrap()
			.expect("left fragment");
		let right_fragment = build_runtime_filter_fragment(std::slice::from_ref(&right), &key)
			.unwrap()
			.expect("right fragment");

		assert!(matches!(merged.kind, RuntimeFilterKind::ExactSet(_)));
		assert!(matches!(
			right_fragment.kind,
			RuntimeFilterKind::ExactSet(_)
		));
		assert!(merge_fragments(&mut merged, &right_fragment));
		assert!(matches!(merged.kind, RuntimeFilterKind::Bloom(_)));

		let descriptor =
			descriptor_from_fragment(&merged, vec![0], runtime_filter_test_fingerprint());
		for batch in [&left, &right] {
			for row in [0, batch.num_rows() - 1] {
				assert!(runtime_filter_might_contain(&descriptor, batch.column(0), row).unwrap());
			}
		}
	}

	#[test]
	fn runtime_filter_generation_duplicate_heavy_can_emit_exact_set() {
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from(vec![42_i64; 100_000])) as ArrayRef],
		)
		.unwrap();
		let key = key_expr(DataType::Int64, true);

		let fragment = build_runtime_filter_fragment(&[batch], &key)
			.unwrap()
			.expect("fragment");
		let RuntimeFilterKind::ExactSet(exact_set) = &fragment.kind else {
			panic!("duplicate-heavy build should emit ExactSet");
		};
		assert_eq!(exact_set.encoded_key_count, 1);
	}

	#[test]
	fn runtime_filter_generation_unique_heavy_bloom_wins_baseline() {
		// R5 baseline. Unique-heavy build that overflows the ExactSet gate
		// (8192 distinct Int64 keys ≈ 106 KiB encoded, well above 16 KiB).
		// Today's implementation scans batches once during ExactSet
		// accumulation (early-exits at overflow), then re-scans for the
		// Bloom build — informational baseline for an eventual dual-
		// accumulator refactor. Prints wall time for the bench artifact;
		// no assertion so the test stays portable.
		let build_values = (0_i64..8192).collect::<Vec<_>>();
		let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
		let batch = RecordBatch::try_new(
			schema,
			vec![Arc::new(Int64Array::from(build_values)) as ArrayRef],
		)
		.unwrap();
		let key = key_expr(DataType::Int64, true);

		let start = std::time::Instant::now();
		let fragment = build_runtime_filter_fragment(std::slice::from_ref(&batch), &key)
			.unwrap()
			.expect("fragment");
		let elapsed = start.elapsed();
		let RuntimeFilterKind::Bloom(_) = &fragment.kind else {
			panic!("unique-heavy build should fall back to Bloom");
		};
		println!(
			"adr014_runtime_filter_unique_heavy_bloom_wins build_rows={} build_distinct={} elapsed_us={}",
			batch.num_rows(),
			batch.num_rows(),
			elapsed.as_micros(),
		);
	}

	#[test]
	fn runtime_filter_generation_eligibility_excludes_floats() {
		let schema = Arc::new(Schema::new(vec![Field::new(
			"id",
			DataType::Float64,
			false,
		)]));
		let batch = RecordBatch::try_new(
			schema,
			vec![Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef],
		)
		.unwrap();
		let key = key_expr(DataType::Float64, false);

		assert!(
			build_runtime_filter_fragment(&[batch], &key)
				.unwrap()
				.is_none()
		);
	}

	#[test]
	fn runtime_filter_generation_eligibility_excludes_composites() {
		let key = composite_key_expr();

		assert!(build_runtime_filter_fragment(&[], &key).unwrap().is_none());
	}

	#[test]
	fn runtime_filter_generation_eligibility_excludes_unsupported_types() {
		for data_type in [
			DataType::Date32,
			DataType::Date64,
			DataType::Timestamp(TimeUnit::Microsecond, None),
			DataType::Decimal128(10, 2),
		] {
			let key = key_expr(data_type, false);

			assert!(build_runtime_filter_fragment(&[], &key).unwrap().is_none());
		}
	}

	fn key_expr(data_type: DataType, pbc_eligible: bool) -> BoundExprProgram {
		let mut builder = crate::ir::BoundExprProgramBuilder::new();
		let id = builder.append_column(crate::ir::ResolvedColumn {
			name: crate::ir::ColumnName("id".to_string()),
			ordinal: ColumnOrdinal(0),
			data_type,
			nullable: false,
			pbc_eligible,
		});
		builder.push_root(id);
		builder.build()
	}

	fn composite_key_expr() -> BoundExprProgram {
		let mut builder = crate::ir::BoundExprProgramBuilder::new();
		let id = builder.append_column(crate::ir::ResolvedColumn {
			name: crate::ir::ColumnName("id".to_string()),
			ordinal: ColumnOrdinal(0),
			data_type: DataType::Int32,
			nullable: false,
			pbc_eligible: true,
		});
		let tenant = builder.append_column(crate::ir::ResolvedColumn {
			name: crate::ir::ColumnName("tenant".to_string()),
			ordinal: ColumnOrdinal(1),
			data_type: DataType::Int32,
			nullable: false,
			pbc_eligible: true,
		});
		builder.push_root(id);
		builder.push_root(tenant);
		builder.build()
	}

	fn runtime_filter_test_fingerprint() -> PhysicalDescriptorFingerprint {
		let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
		TableSchemaDescriptor::new(
			TableObjectId::new([6; 16]),
			1,
			"default",
			"runtime_filter_test",
			&schema,
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			LocalityPolicy::default_table_spread(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.expect("descriptor")
		.physical_descriptor_fingerprint
	}

	fn bloom_fragment(payload: Vec<u8>, key_type: RuntimeFilterKeyType) -> RuntimeFilterFragment {
		RuntimeFilterFragment {
			key_encoding_version: RUNTIME_FILTER_KEY_ENCODING_VERSION,
			key_types: vec![key_type],
			kind: RuntimeFilterKind::Bloom(RuntimeFilterBloom {
				hash_seed: RUNTIME_FILTER_HASH_SEED,
				bit_count: u32::try_from(payload.len() * 8).unwrap(),
				hash_count: 3,
				byte_budget: u32::try_from(payload.len()).unwrap(),
				target_fp_rate_bp: TARGET_FP_RATE_BP,
				payload,
			}),
		}
	}
}
