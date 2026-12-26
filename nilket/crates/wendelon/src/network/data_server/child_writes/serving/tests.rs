//! Wendelon ADR 0177: a source serves a child from the rows its verification read.
//!
//! The first controls hand rows to [`ServedRows`] themselves, as a verification does, and
//! read no store. The last ones verify a stored child and compare the answer with the one
//! the serving built before, from a second read of every row.

use super::generation_resolution::generation;
use super::verifier_semantics::{location_of, stored_child};
use super::*;
use crate::network::data_server::served_rows::ServedRows;
use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

/// A decoded frame of `rows` rows as a store holds one for generation `number` of the table, with a
/// column no generation has: `id` is the row's number, `v` is `width` bytes or NULL where
/// `null` says so.
fn frame(number: u64, rows: usize, width: usize, null: impl Fn(usize) -> bool) -> RecordBatch {
	let mut fields: Vec<Field> = generation(number)
		.arrow_schema()
		.unwrap()
		.fields()
		.iter()
		.map(|field| field.as_ref().clone())
		.collect();
	fields.push(Field::new("not_a_column", DataType::Int64, false));
	let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
	let text = |tag: &str| -> ArrayRef {
		Arc::new(StringArray::from_iter((0..rows).map(|row| {
			(!null(row)).then(|| format!("{tag}{row:06}{}", "x".repeat(width.saturating_sub(7))))
		})))
	};
	let mut columns = vec![ids.clone(), text("v")];
	if number >= 2 {
		columns.push(text("n"));
	}
	columns.push(ids);
	RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// The answer the serving built before: every row projected and the slices joined in the
/// manifest's order.
fn joined(descriptor: &TableSchemaDescriptor, frame: &RecordBatch, rows: &[usize]) -> RecordBatch {
	let resolved = ResolvedGeneration::assumed_for_test(descriptor);
	let slices: Vec<RecordBatch> = rows
		.iter()
		.map(|row| resolved.project(&frame.slice(*row, 1)).unwrap())
		.collect();
	arrow::compute::concat_batches(&Arc::new(descriptor.arrow_schema().unwrap()), &slices).unwrap()
}

fn encoded(batch: &RecordBatch) -> Vec<u8> {
	crate::storage::multirow::encode_batch(batch).unwrap()
}

fn refusal(served: ServedRows<'_>, generations: &SchemaGenerations) -> String {
	match served.into_answer(generations) {
		Err(ChildRefusal::Unverified(text)) => text,
		other => panic!(
			"not an Unverified refusal: {:?}",
			other.map(|(batch, _)| batch)
		),
	}
}

/// A row handed over is copied out: what is kept for three rows of a frame is those rows,
/// while a slice of the frame keeps all of it.
#[test]
fn a_row_handed_over_keeps_no_buffer_of_its_frame() {
	let descriptor = generation(1);
	let generations = SchemaGenerations::single(descriptor.clone());
	let resolved = ResolvedGeneration::assumed_for_test(generations.latest());
	let frame = frame(1, 512, 4096, |_| false);
	let frame_bytes = frame.get_array_memory_size();
	assert!(
		frame.slice(7, 1).get_array_memory_size() >= 512 * 4096,
		"premise: a one-row slice of the frame keeps the frame"
	);
	let mut served = ServedRows::new(3);
	for (position, row) in [300, 7, 5].into_iter().enumerate() {
		served.verified(position, resolved, &frame.slice(row, 1));
	}
	let kept = served.kept_bytes();
	assert!(
		kept <= 3 * 4 * 4096,
		"three rows of 4096 bytes kept {kept} bytes; their frame is {frame_bytes}"
	);
	let (answer, at) = served.into_answer(&generations).unwrap();
	assert_eq!(at.schema_generation, 1);
	assert_eq!(answer, joined(&descriptor, &frame, &[300, 7, 5]));
}

/// A keyed table with a nullable column `v` of the dictionary type `column`.
fn dictionary_table(column: DataType) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([6; 16]),
		1,
		"analytics",
		"events_types",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", column, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::TableSpreadProjection(TableSpreadLocalityDescriptor {
			spread_factor: 1,
			prefix_bits: 16,
		}),
		RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::new(4, 8, 1024 * 1024).unwrap()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.expect("a keyed table takes a dictionary column")
}

/// No frame's dictionary is kept for a dictionary column. One row from each of several
/// stored frames keeps those rows and the values they name, for a signed and an unsigned
/// key type, and the answer's rows are the stored rows: the same digest, a NULL key among
/// them. Found by Claude's review: `take` copies a dictionary column's keys and shares its
/// values.
#[test]
fn a_dictionary_row_handed_over_keeps_no_dictionary_of_its_frame() {
	use arrow::array::{DictionaryArray, PrimitiveArray};
	use arrow::datatypes::{ArrowDictionaryKeyType, ArrowNativeType, Int32Type, UInt8Type};
	const FRAMES: usize = 16;
	const ROWS: usize = 200;
	const WIDTH: usize = 1000;
	/// The frame's row that is served, and the one frame whose served row has a NULL key.
	const SERVED: usize = 7;
	const NULL_FRAME: usize = 3;
	fn column<K: ArrowDictionaryKeyType>(frame: usize) -> ArrayRef {
		let values = StringArray::from_iter_values(
			(0..ROWS).map(|row| format!("{frame:04}{row:04}{}", "x".repeat(WIDTH - 8))),
		);
		let keys =
			PrimitiveArray::<K>::from_iter((0..ROWS).map(|row| {
				(frame != NULL_FRAME || row != SERVED).then(|| K::Native::usize_as(row))
			}));
		Arc::new(DictionaryArray::new(keys, Arc::new(values)))
	}
	let cases: [(DataType, fn(usize) -> ArrayRef); 2] = [
		(DataType::Int32, column::<Int32Type>),
		(DataType::UInt8, column::<UInt8Type>),
	];
	for (key, column) in cases {
		let descriptor = dictionary_table(DataType::Dictionary(
			Box::new(key.clone()),
			Box::new(DataType::Utf8),
		));
		let schema = Arc::new(descriptor.arrow_schema().unwrap());
		let generations = SchemaGenerations::single(descriptor.clone());
		let resolved = ResolvedGeneration::assumed_for_test(generations.latest());
		let mut served = ServedRows::new(FRAMES);
		let mut digests = Vec::new();
		let mut texts = Vec::new();
		let mut frame_bytes = 0;
		for frame in 0..FRAMES {
			let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(
				(0..ROWS).map(|row| (frame * ROWS + row) as i64),
			));
			let written = RecordBatch::try_new(schema.clone(), vec![ids, column(frame)]).unwrap();
			// As a store holds it: encoded and decoded.
			let stored = crate::storage::multirow::decode_batch(&encoded(&written)).unwrap();
			frame_bytes = stored.get_array_memory_size();
			let row = stored.slice(SERVED, 1);
			digests.push(stored_row_digest_for_test(&descriptor, &row).expect("the row's digest"));
			texts.push(
				(frame != NULL_FRAME)
					.then(|| format!("{frame:04}{SERVED:04}{}", "x".repeat(WIDTH - 8))),
			);
			served.verified(frame, resolved, &row);
		}
		assert!(
			frame_bytes >= ROWS * WIDTH,
			"{key:?}: premise: a frame of {frame_bytes} bytes holds its dictionary"
		);
		let kept = served.kept_bytes();
		assert!(
			kept <= FRAMES * 4 * WIDTH,
			"{key:?}: {FRAMES} rows of {WIDTH} bytes kept {kept} bytes; one frame is {frame_bytes}"
		);
		let (answer, _) = served.into_answer(&generations).unwrap();
		assert_eq!(answer.schema(), schema, "{key:?}: the answer's schema");
		assert_eq!(answer.num_rows(), FRAMES);
		let text = arrow::compute::cast(answer.column(1), &DataType::Utf8).unwrap();
		let text = text.as_any().downcast_ref::<StringArray>().unwrap();
		for (frame, (expected, digest)) in texts.iter().zip(&digests).enumerate() {
			assert_eq!(
				&text.is_valid(frame).then(|| text.value(frame).to_owned()),
				expected,
				"{key:?}: row {frame}"
			);
			assert_eq!(
				stored_row_digest_for_test(&descriptor, &answer.slice(frame, 1)),
				Ok(*digest),
				"{key:?}: the digest of row {frame}"
			);
		}
	}
}

/// A child of `ROWS` rows in frames of 100, under key type `K`, whose rows name `different`
/// values of 1,000 bytes: row `g` names value `g % different`, and every 97th row has a NULL
/// key. Each frame is as a store holds it and has a dictionary of its own, of the values its
/// rows name. The rows are handed over in the frames' order for a manifest in the reverse
/// order. Answers the serving, each manifest position's text and stored digest, and the bytes
/// the serving keeps.
fn dictionary_child<'g, K: arrow::datatypes::ArrowDictionaryKeyType>(
	generations: &'g SchemaGenerations,
	different: usize,
) -> (ServedRows<'g>, Vec<Option<String>>, Vec<[u8; 32]>, usize) {
	use arrow::array::{DictionaryArray, PrimitiveArray};
	use arrow::datatypes::ArrowNativeType;
	const ROWS: usize = 8000;
	const FRAME: usize = 100;
	let descriptor = generations.latest();
	let schema = Arc::new(descriptor.arrow_schema().unwrap());
	let resolved = ResolvedGeneration::assumed_for_test(descriptor);
	let text = |value: usize| format!("{value:04}{}", "x".repeat(996));
	let null = |row: usize| row % 97 == 0;
	let mut served = ServedRows::new(ROWS);
	let mut texts = vec![None; ROWS];
	let mut digests = vec![[0; 32]; ROWS];
	for frame in 0..ROWS / FRAME {
		let rows = frame * FRAME..(frame + 1) * FRAME;
		// The frame's dictionary: the values its rows name, in the order they name them.
		let mut values: Vec<usize> = Vec::new();
		let keys = PrimitiveArray::<K>::from_iter(rows.clone().map(|row| {
			let value = row % different;
			let key = values.iter().position(|known| *known == value);
			let key = key.unwrap_or_else(|| {
				values.push(value);
				values.len() - 1
			});
			(!null(row)).then(|| K::Native::usize_as(key))
		}));
		let values = StringArray::from_iter_values(values.into_iter().map(text));
		let column: ArrayRef = Arc::new(DictionaryArray::new(keys, Arc::new(values)));
		let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(
			rows.clone().map(|row| row as i64),
		));
		let written = RecordBatch::try_new(schema.clone(), vec![ids, column]).unwrap();
		let stored = crate::storage::multirow::decode_batch(&encoded(&written)).unwrap();
		for row in rows {
			let position = ROWS - 1 - row;
			let slice = stored.slice(row % FRAME, 1);
			texts[position] = (!null(row)).then(|| text(row % different));
			digests[position] =
				stored_row_digest_for_test(descriptor, &slice).expect("the row's digest");
			served.verified(position, resolved, &slice);
		}
	}
	let kept = served.kept_bytes();
	(served, texts, digests, kept)
}

/// An answer is refused for a dictionary column only when its rows name more different
/// values than the column's key type can: 8,000 rows that name 128 values, and 256, all an
/// unsigned byte can name, are answered with the stored rows, each value once in the
/// answer's one dictionary and kept once on the way; one value more is refused. Found by
/// Claude's review: Arrow's own joining of dictionaries may repeat a value.
#[test]
fn a_dictionary_answer_holds_each_value_its_rows_name_once() {
	use arrow::array::AsArray;
	use arrow::datatypes::{ArrowDictionaryKeyType, Int8Type, UInt8Type};
	fn case<K: ArrowDictionaryKeyType>(different: usize, fits: bool) {
		let what = format!("{:?} keys, {different} values", K::DATA_TYPE);
		let descriptor = dictionary_table(DataType::Dictionary(
			Box::new(K::DATA_TYPE),
			Box::new(DataType::Utf8),
		));
		let generations = SchemaGenerations::single(descriptor.clone());
		let (served, texts, digests, kept) = dictionary_child::<K>(&generations, different);
		assert!(
			kept <= texts.len() * 1000 / 4,
			"{what}: {} rows of 1000 bytes kept {kept} bytes",
			texts.len()
		);
		let answer = served.into_answer(&generations);
		if !fits {
			match answer {
				Err(ChildRefusal::Storage(_)) => return,
				other => panic!("{what}: {:?}", other.map(|(batch, _)| batch.num_rows())),
			}
		}
		let (answer, _) = answer.unwrap_or_else(|refusal| panic!("{what}: {refusal:?}"));
		assert_eq!(
			answer.schema(),
			Arc::new(descriptor.arrow_schema().unwrap()),
			"{what}"
		);
		assert_eq!(answer.num_rows(), texts.len(), "{what}");
		let ids = answer
			.column(0)
			.as_primitive::<arrow::datatypes::Int64Type>();
		assert!(
			ids.values().iter().rev().copied().eq(0..texts.len() as i64),
			"{what}: the manifest's order"
		);
		let dictionary = answer.column(1).as_any_dictionary();
		assert_eq!(
			dictionary.values().len(),
			different,
			"{what}: one entry for each value"
		);
		assert_eq!(dictionary.values().null_count(), 0, "{what}: no NULL entry");
		assert!(
			(0..texts.len()).all(|row| dictionary.keys().is_null(row) == texts[row].is_none()),
			"{what}: a NULL key where the stored key is NULL, and nowhere else"
		);
		let text = arrow::compute::cast(answer.column(1), &DataType::Utf8).unwrap();
		let text = text.as_string::<i32>();
		for (position, (expected, digest)) in texts.iter().zip(&digests).enumerate() {
			assert_eq!(
				text.is_valid(position).then(|| text.value(position)),
				expected.as_deref(),
				"{what}: row {position}"
			);
			assert_eq!(
				stored_row_digest_for_test(&descriptor, &answer.slice(position, 1)),
				Ok(*digest),
				"{what}: the digest of row {position}"
			);
		}
	}
	case::<UInt8Type>(128, true);
	case::<UInt8Type>(256, true);
	case::<UInt8Type>(257, false);
	case::<Int8Type>(128, true);
	case::<Int8Type>(129, false);
}

/// No dictionary whose values are a dictionary reaches the serving. A table declared with one
/// has a dictionary of the innermost values, and a stored row whose column is the nested one
/// is not of its generation's type: it is refused at its projection.
#[test]
fn a_dictionary_of_dictionaries_does_not_reach_the_serving() {
	use arrow::array::{DictionaryArray, Int8Array, Int32Array};
	let flat = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
	let inner = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
	let nested = DataType::Dictionary(Box::new(DataType::Int32), Box::new(inner));
	let descriptor = dictionary_table(nested.clone());
	assert_eq!(
		descriptor.arrow_schema().unwrap().field(1).data_type(),
		&flat
	);
	let generations = SchemaGenerations::single(descriptor.clone());
	let resolved = ResolvedGeneration::assumed_for_test(generations.latest());
	let inner = DictionaryArray::new(
		Int8Array::from(vec![Some(0), Some(1)]),
		Arc::new(StringArray::from(vec!["a", "b"])),
	);
	let outer = DictionaryArray::new(Int32Array::from(vec![Some(1), Some(0)]), Arc::new(inner));
	let frame = RecordBatch::try_new(
		Arc::new(Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", nested, true),
		])),
		vec![
			Arc::new(Int64Array::from_iter_values(0..2)) as ArrayRef,
			Arc::new(outer),
		],
	)
	.unwrap();
	let mut served = ServedRows::new(2);
	for row in 0..2 {
		served.verified(row, resolved, &frame.slice(row, 1));
	}
	let refused = refusal(served, &generations);
	assert!(
		refused.contains("column types must match schema types"),
		"{refused}"
	);
}

/// The answer for a dictionary column depends on the manifest and the rows, and not on the
/// order the rows were handed over in: its dictionary holds the values the rows name, in the
/// order the manifest's rows first name them, and no value that no row names.
#[test]
fn a_dictionary_answer_does_not_depend_on_the_order_handed_over() {
	use arrow::array::{AsArray, DictionaryArray, Int8Array};
	let descriptor = dictionary_table(DataType::Dictionary(
		Box::new(DataType::Int8),
		Box::new(DataType::Utf8),
	));
	let schema = Arc::new(descriptor.arrow_schema().unwrap());
	let generations = SchemaGenerations::single(descriptor.clone());
	let resolved = ResolvedGeneration::assumed_for_test(generations.latest());
	// The frame's dictionary is d, c, b, a, NULL. Its rows name b, a, nothing (a NULL key), b,
	// d, a and the NULL value.
	let values = StringArray::from(vec![Some("d"), Some("c"), Some("b"), Some("a"), None]);
	let keys = Int8Array::from(vec![
		Some(2),
		Some(3),
		None,
		Some(2),
		Some(0),
		Some(3),
		Some(4),
	]);
	let column: ArrayRef = Arc::new(DictionaryArray::new(keys, Arc::new(values)));
	let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..7));
	let frame = RecordBatch::try_new(schema, vec![ids, column]).unwrap();
	let answer = |order: [usize; 7]| {
		let mut served = ServedRows::with_chunks_of(7, 4);
		for row in order {
			served.verified(row, resolved, &frame.slice(row, 1));
		}
		served.into_answer(&generations).unwrap().0
	};
	let forward = answer([0, 1, 2, 3, 4, 5, 6]);
	let column = forward.column(1).as_any_dictionary();
	assert_eq!(
		column
			.values()
			.as_string::<i32>()
			.iter()
			.collect::<Vec<_>>(),
		[Some("b"), Some("a"), Some("d")]
	);
	// A row that names no value has a NULL key, whether its stored key was NULL or named NULL.
	let null: Vec<bool> = (0..7).map(|row| column.keys().is_null(row)).collect();
	assert_eq!(null, [false, false, true, false, false, false, true]);
	for row in 0..7 {
		assert_eq!(
			stored_row_digest_for_test(&descriptor, &forward.slice(row, 1)),
			stored_row_digest_for_test(&descriptor, &frame.slice(row, 1)),
			"the digest of row {row}"
		);
	}
	for order in [[6, 5, 4, 3, 2, 1, 0], [4, 1, 5, 0, 6, 3, 2]] {
		assert_eq!(
			encoded(&answer(order)),
			encoded(&forward),
			"handed over as {order:?}"
		);
	}
}

/// The answer is the manifest's order, whatever order the rows were handed over in and
/// however they were joined on the way, and its encoded bytes are those of the answer built
/// from slices: with a NULL among the rows and with none.
#[test]
fn the_answer_is_in_the_manifests_order_and_encodes_as_the_joined_slices() {
	let descriptor = generation(1);
	let generations = SchemaGenerations::single(descriptor.clone());
	let resolved = ResolvedGeneration::assumed_for_test(generations.latest());
	// The frame row of each manifest position, and the order the verification met them in.
	let rows = [9, 2, 30, 4, 17, 0, 23, 11, 8, 31, 5];
	let order = [5, 1, 3, 10, 8, 0, 7, 4, 6, 2, 9];
	for nulls in [false, true] {
		let frame = frame(1, 32, 24, |row| nulls && row % 4 == 0);
		for chunk_rows in [1, 4, 11, 1024] {
			let mut served = ServedRows::with_chunks_of(rows.len(), chunk_rows);
			for position in order {
				served.verified(position, resolved, &frame.slice(rows[position], 1));
			}
			let (answer, _) = served.into_answer(&generations).unwrap();
			let expected = joined(&descriptor, &frame, &rows);
			assert_eq!(answer, expected, "chunks of {chunk_rows}, nulls {nulls}");
			assert_eq!(
				encoded(&answer),
				encoded(&expected),
				"chunks of {chunk_rows}, nulls {nulls}"
			);
		}
	}
}

/// What refuses an answer is decided in the manifest's order, as it was when each row was
/// read a second time in that order: the first position that is of another generation
/// than the rows before it, or that cannot be projected.
#[test]
fn an_answer_is_refused_by_the_first_manifest_position_that_refuses() {
	const TWO: &str = "a child's rows resolve at two generations";
	let generations = SchemaGenerations::new(vec![generation(2), generation(1)]).unwrap();
	let at = |number: u64| ResolvedGeneration::assumed_for_test(generations.at(number).unwrap());
	let (old, new) = (frame(1, 8, 16, |_| false), frame(2, 8, 16, |_| false));
	// A row of the newer generation whose frame lacks that generation's last column.
	let unprojected = "stored row lacks column note";
	// Each case: the generation of each manifest position (0 for a row that cannot be
	// projected at generation 2), handed over last position first.
	for (case, expected) in [
		(vec![1, 1, 2, 1], TWO),
		(vec![2, 1, 1, 1], TWO),
		(vec![2, 0, 1, 2], unprojected),
		(vec![2, 1, 0, 2], TWO),
		(vec![2, 2, 2, 0], unprojected),
		// A row that is of another generation and cannot be projected there: the generation
		// refuses first, as it did when the row was read a second time.
		(vec![1, 0, 1], TWO),
	] {
		let mut served = ServedRows::new(case.len());
		for (position, number) in case.iter().enumerate().rev() {
			match number {
				0 => served.verified(position, at(2), &old.slice(position, 1)),
				1 => served.verified(position, at(1), &old.slice(position, 1)),
				_ => served.verified(position, at(2), &new.slice(position, 1)),
			}
		}
		assert_eq!(refusal(served, &generations), expected, "{case:?}");
	}
	// A position the verification handed no row for, among rows, is a typed tombstone's.
	let mut served = ServedRows::new(3);
	served.verified(2, at(1), &old.slice(2, 1));
	served.verified(0, at(2), &new.slice(0, 1));
	assert_eq!(
		refusal(served, &generations),
		"a child holds rows and typed tombstones"
	);
}

/// A child of no rows is answered with no rows at the table's latest generation.
#[test]
fn no_rows_are_an_empty_answer_at_the_latest_generation() {
	let generations = SchemaGenerations::new(vec![generation(2), generation(1)]).unwrap();
	let (answer, at) = ServedRows::new(0).into_answer(&generations).unwrap();
	assert_eq!(at.schema_generation, 2);
	assert_eq!(answer.num_rows(), 0);
	assert_eq!(
		answer.schema().as_ref(),
		&generation(2).arrow_schema().unwrap()
	);
}

/// The answer the serving built before this ADR, from a second read of every row: each
/// version's stored copies read again, checked again, projected and joined.
async fn second_read_answer(
	slab: &SlabManager,
	intent: &crate::storage::index::parent_intents::ParentIntent,
	generations: &SchemaGenerations,
) -> RecordBatch {
	let mut rows = Vec::new();
	for version in &intent.manifest {
		let stored = slab
			.stored_rows_at_version(
				TENANT,
				Identity::new(version.key_identity),
				version.hlc,
				None,
			)
			.await
			.unwrap();
		let resolved = generations
			.resolve_copies(&stored, version.row_digest)
			.expect("the second read verifies");
		rows.push(resolved.project(&stored[0]).unwrap());
	}
	arrow::compute::concat_batches(
		&Arc::new(generations.latest().arrow_schema().unwrap()),
		&rows,
	)
	.unwrap()
}

/// A stored child is served from one decode of each of its frames, and the answer is, byte
/// for byte, the one a second read of every row built.
#[tokio::test]
async fn a_stored_child_is_served_from_one_decode_of_each_frame() {
	let (_dir, slab, r, _, intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	let index = slab.persistent_index().unwrap();
	let frames: std::collections::BTreeSet<_> = (0..intent.manifest.len())
		.map(|position| {
			let location = location_of(&slab, &intent, position);
			(location.slab_id, location.offset)
		})
		.collect();
	assert!(
		frames.len() < intent.manifest.len(),
		"premise: a frame holds several of the child's rows"
	);
	let decodes = crate::storage::multirow::DecodeCountGuard::start();
	let mut served = ServedRows::new(intent.manifest.len());
	verify_owned_rows_handing_over(&slab, &index, &intent, &generations, &mut served)
		.await
		.expect("the child verifies");
	let (answer, _) = served.into_answer(&generations).unwrap();
	assert_eq!(
		decodes.finish(),
		frames.len(),
		"one decode of each of the child's {} frames, for {} rows",
		frames.len(),
		intent.manifest.len()
	);
	let expected = second_read_answer(&slab, &intent, &generations).await;
	assert_eq!(answer, expected);
	assert_eq!(encoded(&answer), encoded(&expected));
}

/// A version listed twice goes the way of a version with several copies, which is read at once
/// and not in a run: it is served once, as the second read served it.
#[tokio::test]
async fn a_version_listed_twice_is_served_once() {
	let (_dir, slab, r, _, intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	let index = slab.persistent_index().unwrap();
	let version = intent.manifest[5];
	let location = location_of(&slab, &intent, 5);
	slab.list_location_for_test(TENANT, Identity::new(version.key_identity), location, false);
	assert_eq!(
		slab.version_locations(TENANT, Identity::new(version.key_identity), version.hlc)
			.unwrap()
			.len(),
		2,
		"premise: two listed copies"
	);
	let mut served = ServedRows::new(intent.manifest.len());
	verify_owned_rows_handing_over(&slab, &index, &intent, &generations, &mut served)
		.await
		.expect("the child verifies");
	let (answer, _) = served.into_answer(&generations).unwrap();
	assert_eq!(
		encoded(&answer),
		encoded(&second_read_answer(&slab, &intent, &generations).await)
	);
}

/// A child whose verification refuses hands over nothing that is served: the refusal is the
/// verification's, as it is for a caller that takes no rows.
#[tokio::test]
async fn a_refused_verification_is_the_same_refusal_with_and_without_the_rows() {
	let (_dir, slab, r, _, mut intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	let index = slab.persistent_index().unwrap();
	intent.manifest[20].row_digest[0] ^= 1;
	let mut served = ServedRows::new(intent.manifest.len());
	let handing_over =
		verify_owned_rows_handing_over(&slab, &index, &intent, &generations, &mut served).await;
	assert!(handing_over.is_err(), "premise: the child does not verify");
	assert_eq!(
		handing_over,
		verify_owned_rows(&slab, &index, &intent, &generations).await
	);
}
