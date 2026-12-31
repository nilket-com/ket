use super::*;

use crate::ir::{
	ScalarLiteralKey, ScalarLiteralKeyClassification, ScalarValue, scalar_literal_key,
};
use arrow::array::Array;
use nilket_primitives::schema::optimizer_facts::{
	ARROW_STATS_TAG_FLOAT64, decode_float64_optimizer_fact_scalar,
	encode_float64_optimizer_fact_scalar,
};
use nilket_primitives::storage::sketch::KllSketch;
use std::collections::BTreeMap;

const IQR_GAUSSIAN_SCALE: f64 = 1.349;
const P90_P10_GAUSSIAN_SCALE: f64 = 2.563;
const SILVERMAN_FACTOR: f64 = 0.9;
const INV_SQRT_TWO_PI: f64 = 0.398_942_280_401_432_7;
const QUANTILE_BYTES_PER_GROUP: u64 = 5_601 * 8 + 512;

#[derive(Debug)]
struct DensityGroup {
	_entry: local::memory::Charge,
	samples: local::memory::Charge,
	label: ScalarValue,
	values: Vec<f64>,
	non_finite: bool,
}

fn density_identity(
	key: &Option<ScalarLiteralKey>,
	memory: Memory<'_>,
) -> Result<[u8; 32], ExecutionError> {
	Ok({
		let error = |error| ExecutionError::Kernel {
			message: format!("KERNEL_DENSITY group identity failed: {error}"),
		};
		if memory.0.is_some() {
			let len = postcard::experimental::serialized_size(key).map_err(error)?;
			let (mut encoded, _held) = aggregate::temporary_bytes(memory, len, "density identity")?;
			encoded.resize(len, 0);
			*blake3::hash(postcard::to_slice(key, &mut encoded).map_err(error)?).as_bytes()
		} else {
			*blake3::hash(&postcard::to_stdvec(key).map_err(error)?).as_bytes()
		}
	})
}

#[test]
fn adr0780_density_identity_matches_serialized_bytes() {
	let key = Some(ScalarLiteralKey::Utf8("q".repeat(70003)));
	let encoded = postcard::to_stdvec(&key).unwrap();
	let size = encoded.len() as u64;
	for limit in [size, size - 1] {
		let owner = local::memory::QueryMemory::new(limit);
		let result = density_identity(&key, Memory(Some(&owner)));
		if limit == size {
			assert_eq!(result.unwrap(), *blake3::hash(&encoded).as_bytes());
			assert_eq!(owner.snapshot().1, size);
		} else {
			super::expr::adr0778::refusal(result.unwrap_err(), "density identity", limit);
		}
		assert_eq!(owner.snapshot().0, 0);
	}
}

impl Executor {
	pub(in crate::exec) fn execute_kernel_density(
		&self,
		input_batches: &[RecordBatch],
		group_program: &BoundExprProgram,
		value_program: &BoundExprProgram,
		points: usize,
		output_schema: &SchemaRef,
	) -> Result<Batches, ExecutionError> {
		let memory = self.context.memory();
		let mut groups = BTreeMap::<Option<ScalarLiteralKey>, DensityGroup>::new();
		let group_type =
			group_program
				.root_type(0)
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "KERNEL_DENSITY group expression has no output".to_string(),
				})?;
		let value_type =
			value_program
				.root_type(0)
				.ok_or_else(|| ExecutionError::InvalidExpression {
					message: "KERNEL_DENSITY value expression has no output".to_string(),
				})?;

		for batch in input_batches {
			self.context.check()?;

			let mut leases = Vec::new();
			let group_array = Self::evaluate_program(
				group_program,
				batch,
				(self.context.cancel(), memory, &mut leases),
			)?
			.into_iter()
			.next()
			.ok_or_else(|| ExecutionError::InvalidExpression {
				message: "KERNEL_DENSITY group expression produced no array".to_string(),
			})?;
			let value_array = Self::evaluate_program(
				value_program,
				batch,
				(self.context.cancel(), memory, &mut leases),
			)?
			.into_iter()
			.next()
			.ok_or_else(|| ExecutionError::InvalidExpression {
				message: "KERNEL_DENSITY value expression produced no array".to_string(),
			})?;
			for row in 0..batch.num_rows() {
				local::check_row(self.context.cancel(), row)?;

				let width = if memory.0.is_some()
					&& !group_array.is_null(row)
					&& let Some(a) = group_array.as_any().downcast_ref::<StringArray>()
				{
					a.value(row).len()
				} else {
					0
				};
				let mut label_copy = aggregate::temporary_copy(memory, width, "density label")?;
				let label = super::scalar_value_from_array(&group_array, row, group_type, "group")?;
				let label_bytes = match &label {
					ScalarValue::Utf8(Some(v)) => v.capacity(),
					_ => 0,
				};
				label_copy.resize(label_bytes, "density label")?;
				let mut key_copy = aggregate::temporary_copy(memory, width, "density key")?;
				let key = match scalar_literal_key(&label) {
					ScalarLiteralKeyClassification::Key(key) => Some(key),
					ScalarLiteralKeyClassification::Null => None,
					ScalarLiteralKeyClassification::Unsupported => {
						return Err(ExecutionError::InvalidExpression {
							message: "KERNEL_DENSITY group value cannot be used as a key"
								.to_string(),
						});
					}
				};
				let key_bytes = match &key {
					Some(ScalarLiteralKey::Utf8(k)) => k.capacity(),
					_ => 0,
				};
				key_copy.resize(key_bytes, "density key")?;
				let entry = match groups.entry(key) {
					std::collections::btree_map::Entry::Occupied(e) => {
						drop((label, key_copy, label_copy));
						e.into_mut()
					}
					std::collections::btree_map::Entry::Vacant(e) => {
						let bytes = (size_of::<(Option<ScalarLiteralKey>, DensityGroup)>()
							- 2 * size_of::<local::memory::Charge>())
						.saturating_add(if key_copy.active() { 0 } else { key_bytes })
						.saturating_add(if label_copy.active() { 0 } else { label_bytes });
						let mut stored = memory.reserve::<u8>(bytes, "density group")?;
						stored.merge(label_copy);
						stored.merge(key_copy);
						e.insert(DensityGroup {
							label,
							values: Vec::new(),
							non_finite: false,
							_entry: stored,
							samples: local::memory::Charge::default(),
						})
					}
				};
				if value_array.is_null(row) {
					continue;
				}
				let value = numeric_value_from_array(&value_array, row, value_type)?;
				if value.is_finite() {
					memory.grow(&mut entry.values, &mut entry.samples, 1, "density samples")?;
					entry.values.push(value);
				} else {
					entry.non_finite = true;
				}
			}
		}

		let (mut extent_min, mut extent_max) = (f64::INFINITY, f64::NEG_INFINITY);
		for (index, group) in groups.values().enumerate() {
			local::check_row(self.context.cancel(), index)?;

			for (row, &value) in group.values.iter().enumerate() {
				local::check_row(self.context.cancel(), row)?;

				extent_min = extent_min.min(value);
				extent_max = extent_max.max(value);
			}
		}
		if !extent_min.is_finite() || !extent_max.is_finite() || extent_min == extent_max {
			return memory.single(
				super::materialize_scalar_rows(output_schema, &[])?,
				"empty density",
			);
		}
		let quantile_groups = groups
			.values()
			.filter(|group| group.values.len() >= 2)
			.count();
		if quantile_groups > self.context.quantile_state_allowance {
			return Err(super::aggregate::quantile_state_cap_error(quantile_groups));
		}
		let declared_bytes = (quantile_groups as u64).saturating_mul(QUANTILE_BYTES_PER_GROUP);
		if memory.0.is_none() && declared_bytes > self.context.task_budget.memory.get() {
			return Err(ExecutionError::BudgetExhausted {
				dimension: BudgetDimension::Memory,
				producer: "KERNEL_DENSITY declared accumulator footprint",
				requested: ByteCount::new(declared_bytes),
				available: self.context.task_budget.memory,
				detail: crate::error::BudgetExhaustedDetail::None,
			});
		}
		let quantile_reservation = super::aggregate::reserve_quantile_states(
			self.context.quantile_states_admitted.clone(),
			self.context.quantile_state_allowance,
			quantile_groups,
		)?;

		let step = (extent_max - extent_min) / (points - 1) as f64;
		let seed = self.context.quantile_execution_seed;
		let mut row_capacity = local::memory::Charge::default();
		let mut payload = memory.reserve::<u8>(0, "density output")?;
		let mut rows = Vec::new();
		for (index, (key, group)) in groups.into_iter().enumerate() {
			local::check_row(self.context.cancel(), index)?;

			if group.values.len() < 2 {
				continue;
			}
			let bandwidth = if group.non_finite {
				f64::NAN
			} else {
				let identity = density_identity(&key, memory)?;
				let _sketch =
					memory.reserve::<u8>(QUANTILE_BYTES_PER_GROUP as usize, "density sketch")?;
				let (first_quartile, third_quartile, p10, p90) =
					approximate_spans(&group.values, seed, identity)?;
				let spread = third_quartile - first_quartile;
				let spread = if spread > 0.0 {
					spread / IQR_GAUSSIAN_SCALE
				} else {
					(p90 - p10) / P90_P10_GAUSSIAN_SCALE
				};
				if spread <= 0.0 {
					continue;
				}
				SILVERMAN_FACTOR * spread * (group.values.len() as f64).powf(-0.2)
			};

			for point in 0..points {
				// Each evaluation can scan an entire group, unlike the extent pass above.
				self.context.check()?;

				let evaluation_value = extent_min + point as f64 * step;
				let density = if bandwidth.is_nan() {
					f64::NAN
				} else {
					let normalization = INV_SQRT_TWO_PI / (group.values.len() as f64 * bandwidth);
					group
						.values
						.iter()
						.map(|value| {
							let z = (evaluation_value - value) / bandwidth;
							normalization * (-0.5 * z * z).exp()
						})
						.sum()
				};
				memory.grow(&mut rows, &mut row_capacity, 1, "density rows")?;
				payload.add(
					3 * size_of::<ScalarValue>()
						+ match &group.label {
							ScalarValue::Utf8(Some(s)) => s.len(),
							_ => 0,
						},
					"density output",
				)?;
				rows.push(vec![
					group.label.clone(),
					ScalarValue::Float64(Some(evaluation_value)),
					ScalarValue::Float64(Some(density)),
				]);
			}
		}

		quantile_reservation.commit();
		let mut leases = Vec::new();
		memory.single(
			super::materialize_retained_rows(output_schema, &rows, memory, &mut leases)?,
			"density output",
		)
	}
}

fn numeric_value_from_array(
	array: &ArrayRef,
	row: usize,
	data_type: &DataType,
) -> Result<f64, ExecutionError> {
	match data_type {
		DataType::Int32 => Ok(array
			.as_any()
			.downcast_ref::<Int32Array>()
			.ok_or_else(|| type_mismatch(data_type))?
			.value(row) as f64),
		DataType::Int64 => Ok(array
			.as_any()
			.downcast_ref::<Int64Array>()
			.ok_or_else(|| type_mismatch(data_type))?
			.value(row) as f64),
		DataType::Float32 => Ok(f64::from(
			array
				.as_any()
				.downcast_ref::<Float32Array>()
				.ok_or_else(|| type_mismatch(data_type))?
				.value(row),
		)),
		DataType::Float64 => Ok(array
			.as_any()
			.downcast_ref::<Float64Array>()
			.ok_or_else(|| type_mismatch(data_type))?
			.value(row)),
		_ => Err(type_mismatch(data_type)),
	}
}

fn type_mismatch(data_type: &DataType) -> ExecutionError {
	ExecutionError::InvalidExpression {
		message: format!("KERNEL_DENSITY value array does not match {data_type:?}"),
	}
}

fn approximate_spans(
	values: &[f64],
	seed: [u8; 32],
	identity: [u8; 32],
) -> Result<(f64, f64, f64, f64), ExecutionError> {
	let mut sketch = KllSketch::new_with_randomness(
		ARROW_STATS_TAG_FLOAT64,
		super::aggregate::QUANTILE_K,
		seed,
		identity,
	)
	.map_err(|error| ExecutionError::Kernel {
		message: format!("KERNEL_DENSITY quantile initialization failed: {error}"),
	})?;
	for &value in values {
		let encoded = encode_float64_optimizer_fact_scalar(value).map_err(|error| {
			ExecutionError::Kernel {
				message: format!("KERNEL_DENSITY quantile encoding failed: {error}"),
			}
		})?;
		sketch.insert(encoded);
	}
	let query = |q| {
		let encoded = sketch
			.query_quantile(q)
			.map_err(|error| ExecutionError::Kernel {
				message: format!("KERNEL_DENSITY quantile query failed: {error}"),
			})?
			.ok_or_else(|| ExecutionError::Kernel {
				message: "KERNEL_DENSITY quantile query returned no value".to_string(),
			})?;
		decode_float64_optimizer_fact_scalar(&encoded).ok_or_else(|| ExecutionError::Kernel {
			message: "KERNEL_DENSITY quantile decode failed".to_string(),
		})
	};
	Ok((query(0.25)?, query(0.75)?, query(0.10)?, query(0.90)?))
}

#[test]
fn adr0780_density_duplicate_label_and_key_have_separate_bounds() {
	use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
	use arrow::datatypes::Field;
	let program = |ordinal, data_type| {
		let mut builder = BoundExprProgramBuilder::new();
		let column = builder.append_column(ResolvedColumn {
			name: ColumnName("k".into()),
			ordinal: ColumnOrdinal(ordinal),
			data_type,
			nullable: true,
			pbc_eligible: false,
		});
		builder.push_root(column);
		builder.build()
	};
	let schema = Arc::new(Schema::new(vec![
		Field::new("k", DataType::Utf8, false),
		Field::new("x", DataType::Float64, false),
		Field::new("d", DataType::Float64, false),
	]));
	let fixed = size_of::<(Option<ScalarLiteralKey>, DensityGroup)>()
		- 2 * size_of::<local::memory::Charge>();
	for n in [65535, 65536, 65537] {
		let key = "k".repeat(n);
		let input = RecordBatch::try_from_iter([
			(
				"k",
				Arc::new(StringArray::from(vec![key.as_str(); 2])) as ArrayRef,
			),
			(
				"v",
				Arc::new(Int64Array::from(vec![None::<i64>; 2])) as ArrayRef,
			),
		])
		.unwrap();
		// Both label and key remain in the map. The duplicate incurs two
		// fresh copies only above the threshold. NULL values avoid samples.
		let retained = fixed + 2 * n;
		let peak = (retained + 2 * n) as u64;
		for limit in [peak, peak - 1] {
			let mut ex = local::LocalExecution::test_limit(limit)
				.with_registered_batches([&input])
				.unwrap();
			let e = Executor::with_context(
				Arc::new(crate::storage::InMemoryStorageScan {
					table_data: input.clone(),
				}),
				ex.test_context().clone(),
			);
			let owner = e.context.memory().0.unwrap();
			let result = e.execute_kernel_density(
				std::slice::from_ref(&input),
				&program(0, DataType::Utf8),
				&program(1, DataType::Int64),
				3,
				&schema,
			);
			if n > 65536 && limit < peak {
				super::expr::adr0778::refusal(
					result.err().expect("wide duplicate admitted"),
					"density key",
					limit,
				);
			} else {
				let output = result.unwrap();
				assert_eq!(output[0].num_rows(), 0);
				let high = owner.snapshot().1;
				if n > 65536 {
					assert_eq!(high, peak);
				} else {
					assert!(high >= retained as u64 && high < (retained + n) as u64);
				}
			}
			let (used, _, refs) = owner.snapshot();
			assert_eq!((used, refs), (0, 0));
		}
	}
}

#[test]
fn adr0774_density_samples_and_one_live_sketch() {
	use crate::ir::{BoundExprProgramBuilder, ColumnName, ResolvedColumn};
	use arrow::datatypes::Field;
	let column = |index| {
		let mut b = BoundExprProgramBuilder::new();
		let expr = b.append_column(ResolvedColumn {
			name: ColumnName("k".into()),
			ordinal: ColumnOrdinal(index),
			data_type: DataType::Int64,
			nullable: false,
			pbc_eligible: false,
		});
		b.push_root(expr);
		b.build()
	};
	let input = RecordBatch::try_from_iter([
		("k", Arc::new(Int64Array::from(vec![1i64; 4])) as ArrayRef),
		(
			"v",
			Arc::new(Int64Array::from(vec![1i64, 2, 3, 4])) as ArrayRef,
		),
	])
	.unwrap();
	let schema = Arc::new(Schema::new(vec![
		Field::new("k", DataType::Int64, false),
		Field::new("x", DataType::Float64, false),
		Field::new("d", DataType::Float64, false),
	]));
	let group = size_of::<(Option<ScalarLiteralKey>, DensityGroup)>()
		- 2 * size_of::<local::memory::Charge>();
	let bytes = (group + 4 * size_of::<f64>()) as u64 + QUANTILE_BYTES_PER_GROUP;
	for limit in [bytes - 1, bytes] {
		let mut execution = local::LocalExecution::test_limit(limit)
			.with_registered_batches([&input])
			.unwrap();
		let executor = Executor::with_context(
			Arc::new(crate::storage::InMemoryStorageScan {
				table_data: input.clone(),
			}),
			execution.test_context().clone(),
		);
		let owner = executor.context.memory().0.unwrap();
		let result = executor.execute_kernel_density(
			std::slice::from_ref(&input),
			&column(0),
			&column(1),
			3,
			&schema,
		);
		if limit == bytes {
			let output = result.unwrap();
			assert_eq!(owner.snapshot().1, bytes);
			assert_eq!(output[0].num_rows(), 3);
		} else {
			assert!(
				matches!(result,Err(ExecutionError::BudgetExhausted{producer:"density sketch",dimension:BudgetDimension::Memory,requested,available,..}) if requested.get()==bytes&&available.get()==limit)
			);
		}
		let (used, high, refs) = owner.snapshot();
		assert_eq!((used, refs), (0, 0));
		assert!(high <= limit);
	}
}
