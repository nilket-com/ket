//! Wendelon ADR 0156 Amendment 3: one page with rows of several generations, as a source
//! pads it and as the receiver keeps or refuses it, before anything is stored.
//!
//! The history every control uses: g1 (`id`, `v`), g2 appends a nullable `note`, g3 a NOT
//! NULL `score` with a default, and g4 changes no column (only the layout, where that moves
//! no position), so g3 and g4 have one Arrow schema.

use super::*;
use crate::network::data_server::child_writes::SchemaGenerations;
use crate::schema::table::TABLE_FIELD_DEFAULT_METADATA_KEY;
use crate::schema::{
	ClusteringColumnSpec, ColumnLocalityDescriptor, HybridTimestamp, LocalityPolicy,
	MultiRowLayoutDescriptor, PrimaryKeyDescriptor, ProjectionFunction, RecordLayoutPolicy,
	RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
};
use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

/// How a table's rows get their identity and their place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Placed {
	ByKey,
	BySpread,
	ByColumn,
	AppendOnly,
}

const EVERY: [Placed; 4] = [
	Placed::ByKey,
	Placed::BySpread,
	Placed::ByColumn,
	Placed::AppendOnly,
];

impl Placed {
	fn by_column(self) -> bool {
		self == Self::ByColumn
	}
}

fn table_of(placed: Placed, generation: u64, fields: Vec<Field>) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x7A; 16]),
		generation,
		"analytics",
		"paged",
		&Schema::new(fields),
		if placed == Placed::AppendOnly {
			RowIdentityPolicy::AppendOnly
		} else {
			RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id"))
		},
		match placed {
			Placed::ByKey => LocalityPolicy::IdentityProjection,
			Placed::BySpread | Placed::AppendOnly => LocalityPolicy::default_table_spread(),
			Placed::ByColumn => LocalityPolicy::ColumnProjection(ColumnLocalityDescriptor {
				columns: vec![ClusteringColumnSpec {
					name: "v".to_owned(),
					width_bits: 32,
					string_prefix_bytes: Some(4),
				}],
				projection: ProjectionFunction::ZOrder,
				spread_factor: 1,
				prefix_bits: 16,
			}),
		},
		if placed == Placed::AppendOnly || (placed == Placed::ByKey && generation >= 4) {
			RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default())
		} else {
			RecordLayoutPolicy::SingleRow
		},
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn defaulted(name: &str, data_type: DataType, default: &str) -> Field {
	Field::new(name, data_type, false).with_metadata(
		[(
			TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(),
			default.to_owned(),
		)]
		.into(),
	)
}

fn fields(generation: u64) -> Vec<Field> {
	let mut fields = vec![
		Field::new("id", DataType::Int64, false),
		Field::new("v", DataType::Utf8, false),
	];
	if generation >= 2 {
		fields.push(Field::new("note", DataType::Utf8, true));
	}
	if generation >= 3 {
		fields.push(defaulted("score", DataType::Int64, "-7"));
	}
	fields
}

/// `placed`'s generations 1 to `latest`.
fn retained(placed: Placed, latest: u64) -> SchemaGenerations {
	SchemaGenerations::new(
		(1..=latest)
			.rev()
			.map(|at| table_of(placed, at, fields(at)))
			.collect(),
	)
	.unwrap()
}

/// One entry as a correct source holds it, and its row in its own generation's schema.
#[derive(Clone)]
struct Held {
	entry: BaseEntry,
	row: Option<RecordBatch>,
}

fn at_ms(physical_ms: u64) -> HybridTimestamp {
	HybridTimestamp {
		physical_ms,
		logical: 1,
		node_id: 1,
	}
}

fn own_batch(descriptor: &TableSchemaDescriptor, id: i64) -> RecordBatch {
	let schema = descriptor.arrow_schema().unwrap();
	let columns = schema
		.fields()
		.iter()
		.enumerate()
		.map(|(at, field)| -> ArrayRef {
			match (at, field.data_type()) {
				(0, _) => Arc::new(Int64Array::from(vec![id])),
				(1, _) => Arc::new(StringArray::from(vec![format!("{:04}", id % 7)])),
				// A later column's value, as its generation's write gave it. The same name
				// twice is NULL in both, the only such row a write can commit.
				(_, DataType::Utf8) if field.name() == "v" => {
					arrow::array::new_null_array(field.data_type(), 1)
				}
				(_, DataType::Utf8) => Arc::new(StringArray::from(vec![format!("note-{id}")])),
				_ => Arc::new(Int64Array::from(vec![id * 10])),
			}
		})
		.collect();
	RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

fn live(descriptor: &TableSchemaDescriptor, id: i64) -> Held {
	let row = own_batch(descriptor, id);
	let hlc = at_ms(1_800_000_000_000 + id as u64);
	let mut meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
	meta.tenant_id = TenantId::ZERO;
	meta.table_object_id = descriptor.table_object_id;
	meta.schema_generation = descriptor.schema_generation;
	meta.client_hlc = hlc;
	meta.row_count = crate::schema::table::encode_table_write_row_count(1).unwrap();
	let synthesized = [Identity::new(*blake3::hash(&id.to_le_bytes()).as_bytes())];
	let keys = if descriptor.row_identity_policy == RowIdentityPolicy::AppendOnly {
		super::super::child_writes::RowKeys::Identities(&synthesized)
	} else {
		super::super::child_writes::RowKeys::Values
	};
	let (version, position) =
		super::super::child_writes::placed_versions_keyed(&meta, &row, descriptor, hlc, keys)
			.unwrap()[0];
	Held {
		entry: BaseEntry {
			tenant: TenantId::ZERO,
			table: descriptor.table_object_id,
			key_identity: version.key_identity,
			hlc,
			row_digest: version.row_digest,
			tombstone: false,
			position,
		},
		row: Some(row),
	}
}

/// The tombstone of `id`'s row, published at `descriptor`'s generation.
fn tombstone(descriptor: &TableSchemaDescriptor, id: i64) -> Held {
	let entry = live(descriptor, id).entry;
	Held {
		entry: BaseEntry {
			tombstone: true,
			row_digest: super::super::deletes::tombstone_digest(
				descriptor.table_object_id,
				descriptor.schema_generation,
				Identity::new(entry.key_identity),
			),
			..entry
		},
		row: None,
	}
}

fn in_key_order(mut held: Vec<Held>) -> Vec<Held> {
	held.sort_by_key(|held| held.entry.key());
	held
}

/// `held` as a source sends it, its rows in `schema`.
fn page_in(
	held: &[Held],
	schema: &arrow::datatypes::SchemaRef,
) -> (Vec<BaseEntry>, Option<RecordBatch>) {
	let rows: Vec<RecordBatch> = held
		.iter()
		.filter_map(|held| held.row.as_ref())
		.map(|row| padded(row, schema).expect("the row fits"))
		.collect();
	let payload =
		(!rows.is_empty()).then(|| arrow::compute::concat_batches(schema, &rows).unwrap());
	(held.iter().map(|held| held.entry).collect(), payload)
}

fn page(held: &[Held], generations: &SchemaGenerations) -> (Vec<BaseEntry>, Option<RecordBatch>) {
	page_in(held, &transport_schema(generations.latest()).unwrap())
}

fn request(with_rows: bool) -> BaseFetchRequest {
	BaseFetchRequest {
		token: 1,
		r_new: 2,
		birth: [3; 16],
		store: StoreIncarnation::from_raw(4),
		gid: 5,
		target_digest: [6; 32],
		after: None,
		max_rows: MAX_PAGE_ROWS,
		max_bytes: MAX_PAGE_BYTES,
		with_rows,
	}
}

fn check<'a>(
	(entries, rows): &(Vec<BaseEntry>, Option<RecordBatch>),
	generations: &'a SchemaGenerations,
) -> Result<Vec<CheckedRows<'a>>, PageRefusal> {
	check_page(&request(true), entries, &None, rows.as_ref(), generations)
}

fn refused_rows(result: Result<Vec<CheckedRows<'_>>, PageRefusal>, why: &str) {
	match result {
		Err(PageRefusal::RowsMismatch(said)) => {
			assert!(said.contains(why), "{why:?} is not why: {said}")
		}
		other => panic!("{why}: {other:?}"),
	}
}

/// The rows a page is kept as are exactly the ones held, each at the generation that wrote
/// it, in page order within it.
fn expect_kept(
	held: &[Held],
	generations: &SchemaGenerations,
	kept: &[CheckedRows<'_>],
	what: &str,
) {
	let mut expected = 0;
	for page in kept {
		let own = Arc::new(page.descriptor.arrow_schema().unwrap());
		assert_eq!(page.rows.schema(), own, "{what}");
		let of_generation: Vec<&Held> = held
			.iter()
			.filter(|held| {
				held.row.as_ref().is_some_and(|row| {
					generations
						.resolve(row, held.entry.row_digest)
						.is_some_and(|at| at.descriptor() == page.descriptor)
				})
			})
			.collect();
		let entries: Vec<BaseEntry> = of_generation.iter().map(|held| held.entry).collect();
		assert_eq!(page.entries, entries, "{what}");
		let rows = of_generation.iter().map(|held| held.row.as_ref().unwrap());
		assert_eq!(
			page.rows,
			arrow::compute::concat_batches(&own, rows).unwrap(),
			"{what}"
		);
		expected += entries.len();
	}
	let lives = held.iter().filter(|held| held.row.is_some()).count();
	assert_eq!(expected, lives, "{what}: every live row is kept once");
}

/// Twelve rows of every generation in one page, under every placement, with tombstones of
/// two generations where the table can have any. The two generations of one Arrow schema
/// are told apart.
#[test]
fn a_page_of_every_generation_is_kept_with_each_row_at_its_own() {
	for placed in EVERY {
		let generations = retained(placed, 4);
		let mut held: Vec<Held> = (1..=4)
			.flat_map(|at| {
				let descriptor = generations.at(at).unwrap().clone();
				(0..12).map(move |id| live(&descriptor, 100 * at as i64 + id))
			})
			.collect();
		if !placed.by_column() {
			for (at, id) in [(1, 900), (1, 901), (3, 902), (4, 903)] {
				held.push(tombstone(generations.at(at).unwrap(), id));
			}
		}
		let held = in_key_order(held);
		let kept = check(&page(&held, &generations), &generations)
			.unwrap_or_else(|refusal| panic!("{placed:?}: {refusal:?}"));
		let at: Vec<u64> = kept
			.iter()
			.map(|page| page.descriptor.schema_generation)
			.collect();
		assert_eq!(at, [1, 2, 3, 4], "{placed:?}");
		expect_kept(&held, &generations, &kept, &format!("{placed:?}"));
	}
}

/// A page's schema moved inside an unchanged frame, so only the exchange version tells the
/// builds apart (Landing). The frame reader refuses the request and the page of the preceding
/// and following versions, from the header alone: no byte of the body has arrived. The other
/// direction is `decision_mode`'s `the_previous_builds_receiver_rule_refuses_this_builds_frames`.
#[tokio::test]
async fn a_page_at_another_exchange_version_is_refused_before_its_body() {
	use crate::consensus::decision_mode::RAFT_FRAME_VERSION_PARENT_DECISIONS;
	use crate::network::core::{read_frame, write_frame};
	let generations = retained(Placed::ByKey, 4);
	let held: Vec<Held> = (1..=4)
		.map(|at| live(generations.at(at).unwrap(), 100 * at as i64))
		.collect();
	let (entries, rows) = page(&in_key_order(held), &generations);
	let answer = BaseFetchAnswer::Page {
		entries,
		next: None,
	};
	let payload = crate::storage::multirow::encode_batch(&rows.unwrap()).unwrap();
	let pool = crate::network::pool::BufPool::new(4, 1 << 20);
	for (msg_type, meta, rows) in [
		(
			MsgType::TABLE_BASE_FETCH_REQ,
			postcard::to_stdvec(&request(true)).unwrap(),
			None,
		),
		(
			MsgType::TABLE_BASE_FETCH_RESP,
			postcard::to_stdvec(&answer).unwrap(),
			Some(payload.as_slice()),
		),
	] {
		let mut header = FrameHeader {
			magic: HRFT_MAGIC,
			version: RAFT_FRAME_VERSION_PARENT_DECISIONS,
			msg_type: msg_type.0,
			flags: 0,
			stream_id: 1,
			meta_len: meta.len() as u32,
			arrow_len: rows.map_or(0, |rows| rows.len() as u32),
			trailing_len: 0,
		};
		let mut whole = Vec::new();
		write_frame(&mut whole, &header, &meta, rows, None)
			.await
			.unwrap();
		let read = read_frame(&mut whole.as_slice(), &pool).await.unwrap();
		assert_eq!(
			read.meta.as_ref(),
			meta,
			"premise: the frame is well formed"
		);
		let current = RAFT_FRAME_VERSION_PARENT_DECISIONS;
		for version in [current - 1, current + 1] {
			header.version = version;
			let refused = read_frame(&mut bytemuck::bytes_of(&header), &pool)
				.await
				.expect_err("refused");
			assert!(
				refused
					.to_string()
					.contains(&format!("unsupported HRFT envelope version {version}")),
				"{msg_type:?}: {refused}"
			);
		}
	}
}

/// A tombstone before an older row, and a page of tombstones only: that one has no payload,
/// and one of zero rows refuses it.
#[test]
fn tombstones_set_no_generation_and_carry_no_payload() {
	let generations = retained(Placed::ByKey, 4);
	let g1 = generations.at(1).unwrap();
	let old = live(g1, 1);
	let leading = (900..)
		.map(|id| tombstone(generations.latest(), id))
		.find(|tombstone| tombstone.entry.key() < old.entry.key())
		.unwrap();
	let held = [leading.clone(), old];
	let kept = check(&page(&held, &generations), &generations).unwrap();
	expect_kept(&held, &generations, &kept, "a leading tombstone");

	let held = in_key_order(vec![leading, tombstone(g1, 800)]);
	let (entries, payload) = page(&held, &generations);
	assert_eq!(payload, None);
	assert_eq!(
		check(&(entries.clone(), None), &generations),
		Ok(Vec::new())
	);
	let empty = RecordBatch::new_empty(transport_schema(generations.latest()).unwrap());
	refused_rows(
		check(&(entries, Some(empty)), &generations),
		"a payload of 0 rows for 0 entries",
	);
}

/// One defect refuses the whole page, whatever the other rows are.
#[test]
fn every_defect_of_a_mixed_page_refuses_it_whole() {
	for placed in EVERY {
		let generations = retained(placed, 4);
		let held = in_key_order(
			(1..=4)
				.flat_map(|at| {
					let descriptor = generations.at(at).unwrap().clone();
					(0..3).map(move |id| live(&descriptor, 100 * at as i64 + id))
				})
				.collect(),
		);
		let good = page(&held, &generations);
		check(&good, &generations).unwrap_or_else(|refusal| panic!("{placed:?}: {refusal:?}"));
		let last = held.len() - 1;

		// A row that resolves at no retained generation.
		let mut bad = good.clone();
		bad.0[last].row_digest[0] ^= 1;
		refused_rows(check(&bad, &generations), "at any retained generation");
		let without_g1 = SchemaGenerations::new(generations.newest_first()[..3].to_vec()).unwrap();
		refused_rows(check(&good, &without_g1), "at any retained generation");

		// Rows out of their entries' order.
		let rows = good.1.as_ref().unwrap();
		let order: arrow::array::UInt32Array = (0..rows.num_rows() as u32).rev().collect();
		let reversed = arrow::compute::take_record_batch(rows, &order).unwrap();
		refused_rows(
			check(&(good.0.clone(), Some(reversed)), &generations),
			"at any retained generation",
		);

		// A row more or fewer than the live entries, or none.
		refused_rows(
			check(&(good.0.clone(), Some(rows.slice(0, last))), &generations),
			"a payload of 11 rows for 12 entries",
		);
		refused_rows(check(&(good.0.clone(), None), &generations), "no rows");

		// A wrong position in the right chunk, for every placement.
		let mut bad = good.clone();
		bad.0[last].position ^= 1;
		assert_eq!(
			check(&bad, &generations),
			Err(PageRefusal::PositionMismatch),
			"{placed:?}"
		);

		// Another schema: the latest generation's own, and an older one's transport schema.
		let own = Arc::new(generations.latest().arrow_schema().unwrap());
		let newest: Vec<Held> = held
			.iter()
			.filter(|held| {
				generations
					.resolve(held.row.as_ref().unwrap(), held.entry.row_digest)
					.unwrap()
					.generation()
					== 4
			})
			.cloned()
			.collect();
		check(&page(&newest, &generations), &generations).unwrap();
		refused_rows(
			check(&page_in(&newest, &own), &generations),
			"the latest generation's transport schema",
		);
		let oldest: Vec<Held> = held
			.iter()
			.filter(|held| held.row.as_ref().unwrap().num_columns() == 2)
			.cloned()
			.collect();
		assert_eq!(oldest.len(), 3);
		let narrow = transport_schema(generations.at(1).unwrap()).unwrap();
		refused_rows(
			check(&page_in(&oldest, &narrow), &generations),
			"the latest generation's transport schema",
		);
	}
}

/// A tombstone's digest must be one of a retained generation's for its key, and a table
/// placed by a column has none at all.
#[test]
fn a_malformed_or_impossible_tombstone_refuses_the_page() {
	let generations = retained(Placed::ByKey, 3);
	let mut bad = tombstone(generations.latest(), 900);
	bad.entry.row_digest[0] ^= 1;
	let never = tombstone(&table_of(Placed::ByKey, 4, fields(4)), 901);
	for (what, tombstone) in [("another digest", bad), ("an unknown generation", never)] {
		let held = in_key_order(vec![tombstone, live(generations.latest(), 1)]);
		match check(&page(&held, &generations), &generations) {
			Err(PageRefusal::RowsMismatch(why)) => {
				assert!(why.contains("a tombstone's digest"), "{what}: {why}")
			}
			other => panic!("{what}: {other:?}"),
		}
	}
	let generations = retained(Placed::ByColumn, 3);
	let held = [tombstone(generations.latest(), 900)];
	for with_rows in [false, true] {
		let (entries, _) = page(&held, &generations);
		assert_eq!(
			check_page(&request(with_rows), &entries, &None, None, &generations),
			Err(PageRefusal::PositionMismatch)
		);
	}
}

/// A value where a row's generation has no column is not part of the row: it is neither
/// checked nor kept.
#[test]
fn a_value_in_a_column_the_rows_generation_lacks_is_dropped() {
	let generations = retained(Placed::ByKey, 3);
	let held = in_key_order(vec![
		live(generations.at(1).unwrap(), 1),
		live(generations.at(3).unwrap(), 2),
	]);
	let (entries, rows) = page(&held, &generations);
	let rows = rows.unwrap();
	let old = held
		.iter()
		.position(|held| held.row.as_ref().unwrap().num_columns() == 2)
		.unwrap();
	let note = rows
		.column(2)
		.as_any()
		.downcast_ref::<StringArray>()
		.unwrap();
	assert!(note.is_null(old), "premise: padded with NULL");
	let junk: StringArray = (0..2)
		.map(|at| {
			if at == old {
				Some("junk")
			} else {
				Some(note.value(at))
			}
		})
		.collect();
	let mut columns = rows.columns().to_vec();
	columns[2] = Arc::new(junk);
	let junked = RecordBatch::try_new(rows.schema(), columns).unwrap();
	let kept = check(&(entries, Some(junked)), &generations).unwrap();
	expect_kept(&held, &generations, &kept, "junk");
}

/// Only a page of exactly one entry may leave out the columns its row lacks, and only those.
#[test]
fn a_lone_row_may_travel_in_its_own_generations_transport_schema() {
	for placed in EVERY {
		let generations = retained(placed, 4);
		let g1 = generations.at(1).unwrap();
		let lone = [live(g1, 1)];
		let narrow = transport_schema(g1).unwrap();
		let kept = check(&page_in(&lone, &narrow), &generations).unwrap();
		expect_kept(
			&lone,
			&generations,
			&kept,
			"a lone row without its added columns",
		);
		let kept = check(&page(&lone, &generations), &generations).unwrap();
		expect_kept(&lone, &generations, &kept, "a lone row, padded");

		// Another generation's transport schema, and the row's own schema.
		for (what, schema) in [
			(
				"g2's",
				transport_schema(generations.at(2).unwrap()).unwrap(),
			),
			(
				"not a transport schema",
				Arc::new(g1.arrow_schema().unwrap()),
			),
		] {
			match check(&page_in(&lone, &schema), &generations) {
				Err(PageRefusal::RowsMismatch(why)) => {
					assert!(why.contains("a lone row"), "{placed:?}: {what}: {why}")
				}
				other => panic!("{placed:?}: {what}: {other:?}"),
			}
		}
		if !placed.by_column() {
			// A tombstone beside it makes two entries.
			let held = in_key_order(vec![lone[0].clone(), tombstone(g1, 900)]);
			refused_rows(
				check(&page_in(&held, &narrow), &generations),
				"the latest generation's transport schema",
			);
		}
	}
}

/// An added column the receiver has not applied yet: a page of two live entries in the
/// later transport schema is refused, and kept once the receiver has the generation. An
/// ALTER that leaves the transport schema as it was refuses nothing.
#[test]
fn a_page_past_the_receivers_generations_is_refused_until_it_has_them() {
	let source = retained(Placed::ByKey, 3);
	let behind = retained(Placed::ByKey, 2);
	let held = in_key_order(vec![
		live(source.at(1).unwrap(), 1),
		live(source.at(2).unwrap(), 2),
	]);
	let sent = page(&held, &source);
	refused_rows(
		check(&sent, &behind),
		"the latest generation's transport schema",
	);
	let kept = check(&sent, &source).unwrap();
	expect_kept(&held, &source, &kept, "caught up");

	// g4 is only a layout change: the rows of g1 to g3 are kept without it.
	let held = in_key_order(vec![
		live(source.at(1).unwrap(), 1),
		live(source.at(3).unwrap(), 2),
	]);
	let sent = page(&held, &retained(Placed::ByKey, 4));
	let kept = check(&sent, &source).unwrap();
	expect_kept(&held, &source, &kept, "one transport schema");
}

/// No default is read: an old row is sent and kept exactly when a later column's default
/// does not parse, and when a later column repeats a name.
#[test]
fn an_old_row_round_trips_across_a_bad_default_and_a_repeated_name() {
	let g1 = table_of(Placed::ByKey, 1, fields(1));
	for (what, added) in [
		(
			"a bad default",
			defaulted("score", DataType::Int64, "seven"),
		),
		("a repeated name", Field::new("v", DataType::Utf8, true)),
	] {
		let mut later = fields(1);
		later.push(added);
		let g2 = table_of(Placed::ByKey, 2, later);
		let generations = SchemaGenerations::new(vec![g2, g1.clone()]).unwrap();
		let held = in_key_order(vec![live(&g1, 1), live(&g1, 2), live(&g1, 3)]);
		let kept = check(&page(&held, &generations), &generations)
			.unwrap_or_else(|refusal| panic!("{what}: {refusal:?}"));
		expect_kept(&held, &generations, &kept, what);
	}
}

/// A source pads only a row whose columns are the latest's first ones, in order and type.
#[test]
fn a_row_whose_columns_the_latest_generation_does_not_continue_is_not_padded() {
	let g1 = table_of(Placed::ByKey, 1, fields(1));
	let row = own_batch(&g1, 1);
	let to = |fields: Vec<Field>| Arc::new(Schema::new(fields));
	let nullable = |name: &str, data_type| Field::new(name, data_type, true);
	let (id, v) = (
		nullable("id", DataType::Int64),
		nullable("v", DataType::Utf8),
	);
	let note = nullable("note", DataType::Utf8);
	assert!(padded(&row, &to(vec![id.clone(), v.clone(), note.clone()])).is_some());
	for (what, fields) in [
		("dropped", vec![id.clone()]),
		("renamed", vec![id.clone(), note.clone(), v.clone()]),
		("reordered", vec![v.clone(), id.clone(), note]),
		("retyped", vec![id, nullable("v", DataType::LargeUtf8)]),
	] {
		assert_eq!(padded(&row, &to(fields)), None, "{what}");
	}
}

/// An entries-only page settles every position that follows from a key. A live row's of a
/// table placed by a column it cannot, so that one waits for its row.
#[test]
fn an_entries_only_page_leaves_only_a_column_placed_position_open() {
	for placed in EVERY {
		let generations = retained(placed, 4);
		let entry = live(generations.at(2).unwrap(), 1).entry;
		let moved = BaseEntry {
			position: entry.position ^ 1,
			..entry
		};
		let entries_only = |entry| check_page(&request(false), &[entry], &None, None, &generations);
		assert_eq!(entries_only(entry), Ok(Vec::new()), "{placed:?}");
		assert_eq!(
			position_is_provisional(&entry, generations.latest()),
			placed.by_column(),
			"{placed:?}"
		);
		let expected = if placed.by_column() {
			Ok(Vec::new())
		} else {
			Err(PageRefusal::PositionMismatch)
		};
		assert_eq!(entries_only(moved), expected, "{placed:?}");
	}
}
