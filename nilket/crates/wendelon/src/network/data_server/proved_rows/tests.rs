//! Wendelon ADR 0156 D2 and D3: the projection of an older row to the read's schema, its
//! refusals, and what stays the same across generations (a row's size in memory, its
//! identity, its locality and its position).

use super::*;
use crate::schema::table::{partitioned_prefix_width, validate_table_schema_evolution};
use crate::schema::{
	ClusteringColumnSpec, ColumnLocalityDescriptor, MultiRowLayoutDescriptor, PrimaryKeyDescriptor,
	ProjectionFunction, RecordLayoutPolicy, SchemaEvolutionPolicy, TableSpreadLocalityDescriptor,
};

fn field(name: &str, data_type: DataType, nullable: bool) -> Field {
	Field::new(name, data_type, nullable)
}

fn defaulted(name: &str, data_type: DataType, nullable: bool, default: &str) -> Field {
	Field::new(name, data_type, nullable).with_metadata(
		[(
			TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(),
			default.to_owned(),
		)]
		.into(),
	)
}

/// How a test's table is keyed, placed and laid out.
#[derive(Clone)]
struct Shape {
	identity: RowIdentityPolicy,
	locality: LocalityPolicy,
	layout: RecordLayoutPolicy,
}

impl Shape {
	fn keyed(locality: LocalityPolicy, layout: RecordLayoutPolicy) -> Self {
		Self {
			identity: RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
			locality,
			layout,
		}
	}

	fn plain() -> Self {
		Self::keyed(
			LocalityPolicy::IdentityProjection,
			RecordLayoutPolicy::SingleRow,
		)
	}

	fn at(&self, generation: u64, fields: Vec<Field>) -> TableSchemaDescriptor {
		TableSchemaDescriptor::new_with_layout(
			TableObjectId::new([6; 16]),
			generation,
			"analytics",
			"events",
			&Schema::new(fields),
			self.identity.clone(),
			self.locality.clone(),
			self.layout.clone(),
			SchemaEvolutionPolicy::AdditiveOnly,
		)
		.unwrap()
	}
}

fn at(generation: u64, fields: Vec<Field>) -> TableSchemaDescriptor {
	Shape::plain().at(generation, fields)
}

/// The generations, given oldest first, each a valid additive evolution of the one before.
fn evolved(oldest_first: Vec<TableSchemaDescriptor>) -> SchemaGenerations {
	for pair in oldest_first.windows(2) {
		validate_table_schema_evolution(&pair[0], &pair[1]).expect("premise: an additive ALTER");
	}
	retained(oldest_first)
}

/// The generations, given oldest first, as a state read returns them.
fn retained(oldest_first: Vec<TableSchemaDescriptor>) -> SchemaGenerations {
	SchemaGenerations::new(oldest_first.into_iter().rev().collect()).unwrap()
}

/// The plans for a read at the latest generation.
fn at_latest(generations: &SchemaGenerations) -> GenerationProjections {
	GenerationProjections::new(generations, generations.latest()).expect("the plans build")
}

fn stored_at(projections: &GenerationProjections, generation: u64) -> StoredAt<'_> {
	StoredAt::Generation {
		plan: projections
			.plans
			.iter()
			.find(|plan| plan.generation == generation)
			.expect("a retained generation"),
		projections,
	}
}

/// `stored`, a row of `generation`, at the read's schema.
fn projected(
	projections: &GenerationProjections,
	generation: u64,
	stored: &RecordBatch,
) -> std::io::Result<RecordBatch> {
	stored_at(projections, generation).at_read_schema(stored.clone())
}

fn stored(columns: Vec<(Field, ArrayRef)>) -> RecordBatch {
	let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = columns.into_iter().unzip();
	RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn id_column(id: i64) -> (Field, ArrayRef) {
	(
		field("id", DataType::Int64, false),
		Arc::new(Int64Array::from(vec![id])),
	)
}

fn text(value: Option<&str>) -> ArrayRef {
	Arc::new(StringArray::from(vec![value]))
}

fn location() -> RecordLocation {
	RecordLocation {
		slab_id: SlabId::new(7),
		offset: 4096,
		length: 512,
		hlc: HybridTimestamp {
			physical_ms: 11,
			logical: 12,
			node_id: 13,
		},
		record_row_index: RecordRowIndex::new(3),
		is_tombstone: false,
		placement: PlacementSemantics::Partitioned,
		partition: Some(PartitionId::new(9)),
	}
}

/// The generation's index and the count of listings take padding: a proved row is its key,
/// its locality, its location and its committed digest (Wendelon ADR 0181: 32 bytes more than
/// before), and gives each of them back unchanged.
#[test]
fn a_proved_row_is_its_key_locality_location_and_digest() {
	let (before, after) = (
		std::mem::size_of::<(Identity, Locality, RecordLocation)>(),
		std::mem::size_of::<ProvedRow>(),
	);
	eprintln!("ADR 0181: {before} bytes per proved row before, {after} after");
	assert_eq!(after, before + 32);

	let (key, locality) = (Identity::new([5; 32]), Locality::new(77));
	let row = ProvedRow::new(key, locality, location(), 2, [6; 32]);
	assert_eq!((row.key, row.locality, row.resolved_at), (key, locality, 2));
	assert_eq!(row.version(), (key, location().hlc, [6; 32]));
	let (kept, given) = (row.location(), location());
	assert_eq!(kept, given);
	// Placement is outside a location's equality.
	assert_eq!(
		(kept.placement, kept.partition),
		(given.placement, given.partition)
	);
}

/// A column added with a default reads as that value in an older row, for every type the
/// default grammar supports, and without one as NULL.
#[test]
fn every_default_type_projects_as_its_value_and_no_default_as_null() {
	let cases: Vec<(DataType, &str, ArrayRef)> = vec![
		(
			DataType::Int8,
			"-128",
			Arc::new(Int8Array::from(vec![i8::MIN])),
		),
		(
			DataType::Int16,
			"-7",
			Arc::new(Int16Array::from(vec![-7_i16])),
		),
		(
			DataType::Int32,
			"2147483647",
			Arc::new(Int32Array::from(vec![i32::MAX])),
		),
		(
			DataType::Int64,
			"-9223372036854775808",
			Arc::new(Int64Array::from(vec![i64::MIN])),
		),
		(
			DataType::UInt8,
			"255",
			Arc::new(UInt8Array::from(vec![u8::MAX])),
		),
		(
			DataType::UInt16,
			"7",
			Arc::new(UInt16Array::from(vec![7_u16])),
		),
		(
			DataType::UInt32,
			"4294967295",
			Arc::new(UInt32Array::from(vec![u32::MAX])),
		),
		(
			DataType::UInt64,
			"18446744073709551615",
			Arc::new(UInt64Array::from(vec![u64::MAX])),
		),
		(
			DataType::Boolean,
			"true",
			Arc::new(BooleanArray::from(vec![true])),
		),
		(
			DataType::Utf8,
			"US",
			Arc::new(StringArray::from(vec!["US"])),
		),
		(
			DataType::LargeUtf8,
			"two words",
			Arc::new(LargeStringArray::from(vec!["two words"])),
		),
		(
			DataType::Float32,
			"-1.5",
			Arc::new(Float32Array::from(vec![-1.5_f32])),
		),
		(
			DataType::Float64,
			"2.25e3",
			Arc::new(Float64Array::from(vec![2250.0_f64])),
		),
	];
	let g1 = at(1, vec![field("id", DataType::Int64, false)]);
	let mut fields = vec![field("id", DataType::Int64, false)];
	for (at, (data_type, default, _)) in cases.iter().enumerate() {
		fields.push(defaulted(
			&format!("required_{at}"),
			data_type.clone(),
			false,
			default,
		));
		fields.push(defaulted(
			&format!("optional_{at}"),
			data_type.clone(),
			true,
			default,
		));
		fields.push(field(&format!("absent_{at}"), data_type.clone(), true));
	}
	let generations = evolved(vec![g1, at(2, fields)]);
	let row = projected(&at_latest(&generations), 1, &stored(vec![id_column(42)])).unwrap();
	assert_eq!(
		row.schema().as_ref(),
		&generations.latest().arrow_schema().unwrap(),
		"exactly the read's schema: order, types, nullability and metadata"
	);
	assert_eq!(row.num_rows(), 1);
	assert_eq!(
		row.column(0).as_ref(),
		&Int64Array::from(vec![42]) as &dyn Array
	);
	for (at, (data_type, _, value)) in cases.iter().enumerate() {
		for name in ["required", "optional"] {
			assert_eq!(
				row.column_by_name(&format!("{name}_{at}")).unwrap(),
				value,
				"{name} {data_type}"
			);
		}
		let absent = row.column_by_name(&format!("absent_{at}")).unwrap();
		assert!(absent.is_null(0), "no default, {data_type}");
	}
}

/// g2 adds NOT NULL `country` with default US and g3 relaxes it: rows of g1 read US, in
/// g3's nullable column; a g2 row keeps its value, and a g2 row's explicit NULL in another
/// nullable column with a default stays NULL.
#[test]
fn a_relaxed_column_keeps_its_introducing_default_and_an_explicit_null_stays_null() {
	let id = || field("id", DataType::Int64, false);
	let note = || defaulted("note", DataType::Utf8, true, "none");
	let country = |nullable| defaulted("country", DataType::Utf8, nullable, "US");
	let generations = evolved(vec![
		at(1, vec![id()]),
		at(2, vec![id(), note(), country(false)]),
		at(3, vec![id(), note(), country(true)]),
	]);
	let projections = at_latest(&generations);
	let old = projected(&projections, 1, &stored(vec![id_column(1)])).unwrap();
	assert_eq!(
		old.schema().as_ref(),
		&generations.latest().arrow_schema().unwrap()
	);
	assert_eq!(old.column(1), &text(Some("none")));
	assert_eq!(old.column(2), &text(Some("US")));
	let written = stored(vec![
		id_column(2),
		(note(), text(None)),
		(country(false), text(Some("CA"))),
	]);
	let newer = projected(&projections, 2, &written).unwrap();
	assert_eq!(newer.schema(), old.schema(), "g3's nullability");
	assert_eq!(newer.column(1), &text(None), "an explicit NULL");
	assert_eq!(newer.column(2), &text(Some("CA")));
}

/// The default is the introducing descriptor's, the lowest retained generation that has the
/// column. No ALTER can change a column's default (validation refuses it), so this history
/// is made by hand: g3 names another default for a column g2 introduced.
#[test]
fn the_default_is_the_introducing_descriptors_not_the_latest_ones() {
	let id = || field("id", DataType::Int64, false);
	let oldest_first = vec![
		at(1, vec![id()]),
		at(
			2,
			vec![id(), defaulted("country", DataType::Utf8, true, "US")],
		),
		at(
			3,
			vec![id(), defaulted("country", DataType::Utf8, true, "CA")],
		),
	];
	assert!(
		validate_table_schema_evolution(&oldest_first[1], &oldest_first[2]).is_err(),
		"premise: an ALTER cannot make this history"
	);
	let row = projected(
		&at_latest(&retained(oldest_first)),
		1,
		&stored(vec![id_column(1)]),
	)
	.unwrap();
	assert_eq!(row.column(1), &text(Some("US")));
}

/// Only the columns of the row's own generation are taken from it: a stored field named as
/// a later column, or as no column, never becomes visible, whatever the stored order.
#[test]
fn a_stored_field_outside_the_rows_generation_is_never_visible() {
	let id = || field("id", DataType::Int64, false);
	let v = || field("v", DataType::Utf8, true);
	let generations = evolved(vec![
		at(1, vec![id(), v()]),
		at(
			2,
			vec![
				id(),
				v(),
				defaulted("country", DataType::Utf8, false, "US"),
				field("note", DataType::Utf8, true),
			],
		),
	]);
	let stray = stored(vec![
		(field("note", DataType::Utf8, true), text(Some("stray"))),
		(v(), text(Some("value"))),
		(field("other", DataType::Utf8, true), text(Some("stray"))),
		id_column(1),
		(field("country", DataType::Utf8, true), text(Some("stray"))),
	]);
	let row = projected(&at_latest(&generations), 1, &stray).unwrap();
	assert_eq!(
		row.columns(),
		[
			Arc::new(Int64Array::from(vec![1])) as ArrayRef,
			text(Some("value")),
			text(Some("US")),
			text(None)
		]
	);
}

/// A row of the read's own generation, and a base scan's row, are handed on as they are
/// stored and take the planned projected execution; an earlier generation's row takes none.
/// Only a base scan's row may be skipped when it does not match the read's descriptor.
#[test]
fn only_an_older_row_leaves_the_fast_path_and_only_a_base_row_may_be_skipped() {
	let id = || field("id", DataType::Int64, false);
	let generations = evolved(vec![
		at(1, vec![id()]),
		at(2, vec![id(), field("note", DataType::Utf8, true)]),
	]);
	let projections = at_latest(&generations);
	let row = stored(vec![
		id_column(1),
		(field("note", DataType::Utf8, true), text(Some("kept"))),
	]);
	assert_eq!(projected(&projections, 2, &row).unwrap(), row);
	assert_eq!(
		StoredAt::Unresolved.at_read_schema(row.clone()).unwrap(),
		row
	);

	let program = pbc::Program::compile(&[]).unwrap();
	let planned = QueryProjectedExecution::Pbc {
		requirement: analyze_pbc_column_requirement(&program, 2).unwrap(),
		user_column_count: 2,
		runtime_filter: None,
	};
	for takes_it in [StoredAt::Unresolved, stored_at(&projections, 2)] {
		assert!(std::ptr::eq(takes_it.fast_path(&planned), &planned));
	}
	assert!(matches!(
		stored_at(&projections, 1).fast_path(&planned),
		QueryProjectedExecution::Disabled
	));

	assert!(StoredAt::Unresolved.skip_mismatch().is_ok());
	for generation in [1, 2] {
		let refusal = stored_at(&projections, generation)
			.skip_mismatch()
			.expect_err("a proved row is never skipped");
		assert!(
			refusal.to_string().contains(&format!(
				"table analytics.events: a proved row stored at generation {generation} cannot"
			)),
			"{refusal}"
		);
	}
}

/// A plan that cannot be built is a refusal naming the table. None of these histories
/// passes the ALTER validation and the servability check; each is made by hand.
#[test]
fn a_plan_that_cannot_be_built_is_refused() {
	let id = || field("id", DataType::Int64, false);
	let refused = |oldest_first: Vec<TableSchemaDescriptor>, why: &str| {
		let generations = retained(oldest_first);
		let error = GenerationProjections::new(&generations, generations.latest())
			.expect_err("the plan is refused");
		assert!(
			error.contains("analytics.events") && error.contains(why),
			"{why}: {error}"
		);
	};
	refused(
		vec![
			at(1, vec![id()]),
			at(2, vec![id(), field("note", DataType::Utf8, false)]),
		],
		"NOT NULL column note was introduced without a default",
	);
	refused(
		vec![
			at(1, vec![id()]),
			at(
				2,
				vec![id(), defaulted("count", DataType::Int32, true, "many")],
			),
		],
		"column count: the default is not an integer",
	);
	refused(
		vec![
			at(1, vec![id(), field("v", DataType::Utf8, true)]),
			at(2, vec![id(), field("v", DataType::LargeUtf8, true)]),
		],
		"generation 1: its columns are not the read's first ones",
	);
	refused(
		vec![
			at(1, vec![id(), field("v", DataType::Utf8, true)]),
			at(2, vec![id()]),
		],
		"generation 1: its columns are not the read's first ones",
	);
	// Amendment 2, D6 (d): a later column with an earlier one's name would take that one's
	// value or default, here NULL in place of `US`.
	let note = || field("note", DataType::Utf8, true);
	let renoted = || defaulted("note", DataType::Utf8, true, "US");
	refused(
		vec![
			at(1, vec![id(), note()]),
			at(2, vec![id(), note(), renoted()]),
		],
		"generation 2 has more than one column named \"note\"",
	);
	// One generation projects nothing, so the same columns read as they are stored.
	at_latest(&retained(vec![at(1, vec![id(), note(), renoted()])]));
	// A default on a column every retained generation has is never read.
	at_latest(&retained(vec![
		at(
			1,
			vec![id(), defaulted("count", DataType::Int32, true, "many")],
		),
		at(
			2,
			vec![id(), defaulted("count", DataType::Int32, true, "many")],
		),
	]));
	// The read's generation is not one of them, or not the same descriptor.
	let generations = retained(vec![at(1, vec![id()])]);
	for read in [
		at(2, vec![id()]),
		at(1, vec![id(), field("v", DataType::Utf8, true)]),
	] {
		let error = GenerationProjections::new(&generations, &read).expect_err("refused");
		assert!(
			error.contains("not the one the read was planned at"),
			"{error}"
		);
	}
}

/// A row that cannot be projected is a refusal naming the table and the row's generation,
/// never a skipped row.
#[test]
fn a_row_that_cannot_be_projected_is_refused_by_table_and_generation() {
	let id = || field("id", DataType::Int64, false);
	let generations = evolved(vec![
		at(1, vec![id(), field("v", DataType::Utf8, false)]),
		at(
			2,
			vec![
				id(),
				field("v", DataType::Utf8, false),
				field("note", DataType::Utf8, true),
			],
		),
	]);
	let projections = at_latest(&generations);
	let two_rows = RecordBatch::try_new(
		Arc::new(Schema::new(vec![id(), field("v", DataType::Utf8, false)])),
		vec![
			Arc::new(Int64Array::from(vec![1, 2])),
			Arc::new(StringArray::from(vec!["a", "b"])),
		],
	)
	.unwrap();
	let cases = [
		(stored(vec![id_column(1)]), "no stored column v"),
		(
			stored(vec![
				id_column(1),
				(field("v", DataType::Utf8, true), text(None)),
			]),
			"null",
		),
		(
			stored(vec![
				id_column(1),
				(
					field("v", DataType::Int64, false),
					Arc::new(Int64Array::from(vec![1])),
				),
			]),
			"Int64",
		),
		(two_rows, "2 stored rows, not one"),
	];
	for (row, why) in cases {
		let error = projected(&projections, 1, &row).expect_err(why);
		let message = error.to_string();
		assert_eq!(error.kind(), ErrorKind::InvalidData);
		assert!(
			message.contains("table analytics.events: a proved row stored at generation 1")
				&& message.contains("at generation 2")
				&& message.contains(why),
			"{why}: {message}"
		);
	}
}

/// Where the proof becomes executor input: each range's rows in frame order, `(slab, offset,
/// row index)`, each with its generation (Wendelon ADR 0180). A row repeated at one locality
/// refuses, wherever its two entries are stored; so does a row whose generation is not in
/// the list; a row above the read's generation is a refresh.
#[test]
fn proved_rows_are_ordered_and_a_repeated_or_unplanned_row_refuses() {
	let id = || field("id", DataType::Int64, false);
	let generations = evolved(vec![
		at(1, vec![id()]),
		at(2, vec![id(), field("note", DataType::Utf8, true)]),
	]);
	let row = |key: u8, locality: u64, resolved_at: usize| {
		ProvedRow::new(
			Identity::new([key; 32]),
			Locality::new(locality),
			location(),
			resolved_at,
			[key; 32],
		)
	};
	// A row stored at row `index` of the frame at `offset` of `slab`.
	let placed = |key: u8, locality: u64, resolved_at: usize, slab, offset, index| {
		ProvedRow::new(
			Identity::new([key; 32]),
			Locality::new(locality),
			RecordLocation {
				slab_id: SlabId::new(slab),
				offset,
				record_row_index: RecordRowIndex::new(index),
				..location()
			},
			resolved_at,
			[key; 32],
		)
	};
	let rows = ProvedRows::new(
		vec![
			vec![
				placed(3, 8, 1, 2, 0, 1),
				placed(2, 9, 0, 1, 4096, 0),
				placed(1, 9, 1, 2, 0, 0),
				placed(9, 1, 0, 1, 0, 5),
			],
			Vec::new(),
			vec![row(4, 20, 1)],
		],
		at_latest(&generations),
		TenantId::ZERO,
		generations.clone(),
	)
	.expect("distinct rows");
	let taken: Vec<Vec<(u8, u64, u64)>> = rows
		.ranges()
		.map(|range| {
			range
				.map(|(key, locality, _, stored_at)| {
					let StoredAt::Generation { plan, .. } = stored_at else {
						panic!("a proved row has its generation");
					};
					(key.as_bytes()[0], locality.get(), plan.generation)
				})
				.collect()
		})
		.collect();
	assert_eq!(
		taken,
		[
			vec![(9, 1, 2), (2, 9, 2), (1, 9, 1), (3, 8, 1)],
			vec![],
			vec![(4, 20, 1)]
		]
	);

	let refused = |bucket: Vec<ProvedRow>, read: &TableSchemaDescriptor| {
		ProvedRows::new(
			vec![Vec::new(), bucket],
			GenerationProjections::new(&generations, read).unwrap(),
			TenantId::ZERO,
			generations.clone(),
		)
		.err()
		.expect("refused")
	};
	// Repeated, with another row between the copies as they were given.
	let repeat = refused(
		vec![row(1, 9, 1), row(2, 9, 1), row(1, 9, 1)],
		generations.latest(),
	);
	assert!(
		matches!(&repeat, ReadRefusal::Final(why) if why == "table analytics.events: a proved row repeats"),
		"{repeat:?}"
	);
	// Repeated in two frames, with a row of a third frame between them in frame order: the
	// check runs before the rows are put in that order.
	let apart = refused(
		vec![
			placed(1, 9, 1, 1, 0, 0),
			placed(2, 9, 1, 2, 0, 0),
			placed(1, 9, 1, 3, 0, 0),
		],
		generations.latest(),
	);
	assert!(
		matches!(&apart, ReadRefusal::Final(why) if why == "table analytics.events: a proved row repeats"),
		"{apart:?}"
	);
	for unknown in [2, usize::MAX] {
		let refusal = refused(vec![row(1, 9, unknown)], generations.latest());
		assert!(
			matches!(&refusal, ReadRefusal::Final(why) if why.contains("is not retained")),
			"{refusal:?}"
		);
	}
	let newer = refused(vec![row(1, 9, 0)], generations.at(1).unwrap());
	assert!(
		matches!(
			newer,
			ReadRefusal::Status(ReadStatus::TABLE_DESCRIPTOR_EVOLVED)
		),
		"{newer:?}"
	);
}

fn multi_row() -> RecordLayoutPolicy {
	RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::default())
}

fn spread() -> LocalityPolicy {
	LocalityPolicy::TableSpreadProjection(TableSpreadLocalityDescriptor {
		spread_factor: 16,
		prefix_bits: 16,
	})
}

fn located_by_v() -> LocalityPolicy {
	LocalityPolicy::ColumnProjection(ColumnLocalityDescriptor {
		columns: vec![ClusteringColumnSpec {
			name: "v".to_owned(),
			width_bits: 32,
			string_prefix_bytes: Some(4),
		}],
		projection: ProjectionFunction::ZOrder,
		spread_factor: 1,
		prefix_bits: 16,
	})
}

/// The histories a table of one partition width can have, by name: its placement, and the
/// layout at each of its generations.
fn placements() -> Vec<(&'static str, LocalityPolicy, [RecordLayoutPolicy; 3])> {
	let single = || RecordLayoutPolicy::SingleRow;
	vec![
		(
			"identity, one layout",
			LocalityPolicy::IdentityProjection,
			[single(), single(), single()],
		),
		(
			"identity, SingleRow to MultiRow",
			LocalityPolicy::IdentityProjection,
			[single(), single(), multi_row()],
		),
		(
			"spread, SingleRow",
			spread(),
			[single(), single(), single()],
		),
		(
			"spread, MultiRow",
			spread(),
			[multi_row(), multi_row(), multi_row()],
		),
		(
			"column, SingleRow",
			located_by_v(),
			[single(), single(), single()],
		),
		(
			"column, MultiRow",
			located_by_v(),
			[multi_row(), multi_row(), multi_row()],
		),
	]
}

/// The three generations of a keyed table placed and laid out as given: g2 adds NOT NULL
/// `country` with a default, g3 relaxes it and adds a nullable `note`.
fn keyed_history(
	locality: &LocalityPolicy,
	layouts: &[RecordLayoutPolicy; 3],
) -> SchemaGenerations {
	let first = || {
		vec![
			field("id", DataType::Int64, false),
			field("v", DataType::Utf8, false),
		]
	};
	let country = |nullable| defaulted("country", DataType::Utf8, nullable, "US");
	let mut g2 = first();
	g2.push(country(false));
	let mut g3 = first();
	g3.extend([country(true), field("note", DataType::Utf8, true)]);
	evolved(
		[first(), g2, g3]
			.into_iter()
			.zip(layouts)
			.enumerate()
			.map(|(at, (fields, layout))| {
				Shape::keyed(locality.clone(), layout.clone()).at(at as u64 + 1, fields)
			})
			.collect(),
	)
}

/// The identity and locality admission gives `row` at `descriptor`.
fn admitted(descriptor: &TableSchemaDescriptor, row: &RecordBatch) -> (Identity, Locality) {
	let mut meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
	meta.tenant_id = TenantId::ZERO;
	meta.table_object_id = descriptor.table_object_id;
	meta.schema_generation = descriptor.schema_generation;
	meta.row_count = 1;
	let admission = validate_table_write_request_batch(
		&meta,
		row,
		descriptor,
		WriterNodeId::ZERO,
		HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		},
	)
	.unwrap();
	(admission.key_identities[0], admission.localities[0])
}

/// The executor's recheck of a projected row derives its identity and locality again at the
/// read's descriptor. They are the stored ones for a keyed table under every placement:
/// the policies and the columns they name cannot change, and a projection keeps those
/// columns' values. The row stays inside a scan range of the read's descriptor.
#[test]
fn a_projected_keyed_row_keeps_its_identity_its_locality_and_its_scan_range() {
	for (what, locality, layouts) in placements() {
		let generations = keyed_history(&locality, &layouts);
		let projections = at_latest(&generations);
		let latest = generations.latest();
		let ranges = table_query_scan_ranges(TenantId::ZERO, latest, None)
			.unwrap_or_else(|status| panic!("{what}: {status:?}"));
		for id in 0..64 {
			let row = stored(vec![
				id_column(id),
				(
					field("v", DataType::Utf8, false),
					text(Some(&format!("value-{id}"))),
				),
			]);
			let before = admitted(generations.at(1).unwrap(), &row);
			let after = admitted(latest, &projected(&projections, 1, &row).unwrap());
			assert_eq!(after, before, "{what}: row {id}");
			assert!(
				ranges
					.iter()
					.any(|range| range.start <= before.1 && before.1 <= range.end),
				"{what}: row {id} is in a range"
			);
		}
	}
}

/// A content-hash row's identity is its content, and a NULL is not part of it: a nullable
/// column added without a default (all such a table's ALTER may add) leaves it unchanged.
/// ParentDecisions writes no such table; this is the recheck's own rule.
#[test]
fn an_added_null_column_keeps_a_content_hash_rows_identity() {
	let shape = Shape {
		identity: RowIdentityPolicy::AppendOnlyContentHash,
		locality: spread(),
		layout: multi_row(),
	};
	let first = || {
		vec![
			field("id", DataType::Int64, false),
			field("v", DataType::Utf8, true),
		]
	};
	let mut second = first();
	second.push(field("note", DataType::Utf8, true));
	let generations = evolved(vec![shape.at(1, first()), shape.at(2, second)]);
	let row = stored(vec![
		id_column(1),
		(field("v", DataType::Utf8, true), text(Some("value"))),
	]);
	let projected = projected(&at_latest(&generations), 1, &row).unwrap();
	assert_eq!(
		admitted(generations.latest(), &projected).0,
		admitted(generations.at(1).unwrap(), &row).0
	);
	let mut defaulted_add = first();
	defaulted_add.push(defaulted("country", DataType::Utf8, true, "US"));
	assert!(
		validate_table_schema_evolution(generations.at(1).unwrap(), &shape.at(2, defaulted_add))
			.is_err(),
		"a default would change the content, and is refused"
	);
}

/// Wendelon ADR 0156 Amendment 1: a row's ring position depends on its locality and the
/// partition width alone, and a servable table has one width. So certification, which
/// places a survivor at its own child's generation, and a read or a DELETE at the latest
/// one compute the same position, whatever mixture of generations the children are.
#[test]
fn a_rows_position_is_the_same_at_every_generation_of_one_width() {
	for (what, locality, layouts) in placements() {
		let generations = keyed_history(&locality, &layouts);
		let widths: Vec<Option<u8>> = generations
			.newest_first()
			.iter()
			.map(partitioned_prefix_width)
			.collect();
		assert_eq!(widths, vec![widths[0]; 3], "{what}: premise, one width");
		for id in 0..64 {
			let row = stored(vec![
				id_column(id),
				(
					field("v", DataType::Utf8, false),
					text(Some(&format!("value-{id}"))),
				),
			]);
			let (key, locality) = admitted(generations.at(1).unwrap(), &row);
			let positions: Vec<_> = generations
				.newest_first()
				.iter()
				.map(|descriptor| {
					(
						coordinator::row_position(descriptor, locality).unwrap(),
						crate::consensus::decisions::delete_row_position(
							TenantId::ZERO,
							descriptor,
							key,
						),
					)
				})
				.collect();
			assert_eq!(positions, vec![positions[0]; 3], "{what}: row {id}");
		}
	}
}

/// A row of key `key` at row `index` of the frame at `offset` of slab `slab`, at locality 1.
fn row_at(key: u16, slab: u64, offset: u64, index: u32) -> ProvedRow {
	let mut identity = [0u8; 32];
	identity[..2].copy_from_slice(&key.to_be_bytes());
	ProvedRow::new(
		Identity::new(identity),
		Locality::new(1),
		RecordLocation {
			slab_id: SlabId::new(slab),
			offset,
			record_row_index: RecordRowIndex::new(index),
			..location()
		},
		0,
		identity,
	)
}

fn key_of(row: &(Identity, Locality, RecordLocation, StoredAt<'_>)) -> u16 {
	u16::from_be_bytes([row.0.as_bytes()[0], row.0.as_bytes()[1]])
}

/// One range of `rows`, at one generation.
fn one_range(rows: Vec<ProvedRow>) -> ProvedRows {
	let generations = evolved(vec![at(1, vec![field("id", DataType::Int64, false)])]);
	ProvedRows::new(
		vec![rows],
		at_latest(&generations),
		TenantId::ZERO,
		generations,
	)
	.expect("distinct rows")
}

/// `row` as a second proof found it at row `index` of the frame at `offset` of slab `slab`.
fn found_at(row: &ProvedRow, slab: u64, offset: u64, index: u32) -> ProvedRow {
	let location = RecordLocation {
		slab_id: SlabId::new(slab),
		offset,
		record_row_index: RecordRowIndex::new(index),
		..row.location()
	};
	row.proved_again(row.locality, location, Some(0), 1)
		.expect("the same row")
}

/// Wendelon ADR 0181 (validations 4 and 11). The row whose place left is taken with the
/// unanswered rows of its slab and no other. Put back, each is given once: the row at hand
/// is not given again (the caller reads it where it is now), the other rows of its new frame
/// come next, then the later frames in frame order, then the earlier ones, and then the rest
/// of the range. So a range of n rows gives n rows, whatever moved, and one held frame
/// reads each new frame once.
#[test]
fn rows_whose_place_left_are_taken_by_slab_and_each_given_once() {
	// Slab 1: a frame of four rows and a frame of two. Slab 2: a frame of two.
	let rows = one_range(vec![
		row_at(10, 1, 0, 0),
		row_at(11, 1, 0, 1),
		row_at(12, 1, 0, 2),
		row_at(13, 1, 0, 3),
		row_at(14, 1, 4096, 0),
		row_at(15, 1, 4096, 1),
		row_at(20, 2, 0, 0),
		row_at(21, 2, 0, 1),
	]);
	let mut range = rows.ranges().next().unwrap();
	let mut given = Vec::new();
	given.extend(range.next().as_ref().map(key_of));
	given.extend(range.next().as_ref().map(key_of));
	// Row 12 is at hand, in the middle of its frame, and its place has left.
	given.extend(range.next().as_ref().map(key_of));
	let moved = range.take_moved().expect("a proved range");
	let taken: Vec<u16> = moved
		.rows
		.iter()
		.map(|row| u16::from_be_bytes([row.key.as_bytes()[0], row.key.as_bytes()[1]]))
		.collect();
	assert_eq!(taken, [12, 13, 14, 15], "the row at hand, then its slab's");
	// In slab 9 now: 14 and 15 in the frame at 0; 13, then 12, in the frame at 8192.
	let first = found_at(&moved.rows[0], 9, 8192, 1);
	let others = vec![
		found_at(&moved.rows[3], 9, 0, 1),
		found_at(&moved.rows[1], 9, 8192, 0),
		found_at(&moved.rows[2], 9, 0, 0),
	];
	let now = range.put_back(first, others);
	assert_eq!(
		(now.slab_id, now.offset, now.record_row_index),
		(SlabId::new(9), 8192, RecordRowIndex::new(1)),
		"where the row at hand is now"
	);
	let after: Vec<(u16, u64, u64)> = range
		.by_ref()
		.map(|row| (key_of(&row), row.2.slab_id.get(), row.2.offset))
		.collect();
	assert_eq!(
		after,
		[
			// The other row of the frame the row at hand is in, which the caller holds.
			(13, 9, 8192),
			// No later frame; then the earlier one.
			(14, 9, 0),
			(15, 9, 0),
			// The rest of the range, where it was.
			(20, 2, 0),
			(21, 2, 0),
		]
	);
	given.extend(after.iter().map(|row| row.0));
	given.sort_unstable();
	assert_eq!(given, [10, 11, 12, 13, 14, 15, 20, 21], "each row once");
	assert!(range.take_moved().is_none(), "nothing at hand at the end");

	// A base scan has no proof to repeat.
	let mut base =
		RangeRows::Base(vec![(Identity::new([1; 32]), Locality::new(1), location())].into_iter());
	assert!(base.next().is_some());
	assert!(base.take_moved().is_none());
}

/// Wendelon ADR 0181. Rows put back stand by frame from the row at hand's on, so a slab's
/// rows among them can be two runs with another slab's between. When that slab leaves again
/// all of its rows are taken, from both runs: one proof for the slab. The other slab's rows
/// keep their order, and no row of the rest of the range is taken.
#[test]
fn rows_put_back_are_taken_by_slab_wherever_they_stand() {
	let rows = one_range(vec![
		row_at(10, 1, 0, 0),
		row_at(11, 1, 0, 1),
		row_at(12, 1, 0, 2),
		row_at(13, 1, 0, 3),
		row_at(14, 1, 0, 4),
		row_at(15, 1, 0, 5),
		// The rest of the range, in slab 8.
		row_at(30, 8, 0, 0),
	]);
	let mut range = rows.ranges().next().unwrap();
	assert_eq!(range.next().as_ref().map(key_of), Some(10));
	let moved = range.take_moved().unwrap();
	assert_eq!(moved.rows.len(), 6);
	// Now: 10 and 11 in slab 8 at 8192; 12 in slab 8 at 4096; 13 and 14 in slab 9; 15 in
	// slab 8 at 12288. Put back from 10's frame on: 11; 15; slab 9's 13, 14; then 12.
	let first = found_at(&moved.rows[0], 8, 8192, 0);
	let others = vec![
		found_at(&moved.rows[1], 8, 8192, 1),
		found_at(&moved.rows[2], 8, 4096, 0),
		found_at(&moved.rows[3], 9, 0, 0),
		found_at(&moved.rows[4], 9, 0, 1),
		found_at(&moved.rows[5], 8, 12288, 0),
	];
	range.put_back(first, others);
	// Slab 8 leaves while 10 is at hand.
	let again = range.take_moved().unwrap();
	let taken: Vec<u16> = again
		.rows
		.iter()
		.map(|row| u16::from_be_bytes([row.key.as_bytes()[0], row.key.as_bytes()[1]]))
		.collect();
	assert_eq!(
		taken,
		[10, 11, 15, 12],
		"every row put back in slab 8, and not row 30 of the rest of the range"
	);
	let mut found: Vec<ProvedRow> = again
		.rows
		.iter()
		.enumerate()
		.map(|(at, row)| found_at(row, 7, 0, at as u32))
		.collect();
	let first = found.remove(0);
	range.put_back(first, found);
	let after: Vec<(u16, u64)> = range
		.map(|row| (key_of(&row), row.2.slab_id.get()))
		.collect();
	assert_eq!(
		after,
		[(11, 7), (15, 7), (12, 7), (13, 9), (14, 9), (30, 8)],
		"the rows proved again, slab 9's in their order, then the rest of the range"
	);
}

/// Wendelon ADR 0181. One second proof takes at most `ROWS_PROVED_AGAIN` rows; the rest of
/// the slab's rows stay where they are in the range and are taken when one of them is at
/// hand. A row proved again whose new slab leaves too is taken with the rows proved with it
/// that lie in that slab, and with no row of the rest of the range: the rows held never
/// grow past one second proof's.
#[test]
fn a_second_proof_takes_a_bounded_number_of_rows() {
	let many = ROWS_PROVED_AGAIN + 100;
	let rows = one_range(
		(0..many)
			.map(|at| row_at(at as u16, 1, (at as u64 / 64) * 4096, at as u32 % 64))
			.chain([row_at(u16::MAX, 5, 0, 0)])
			.collect(),
	);
	let mut range = rows.ranges().next().unwrap();
	assert!(range.next().is_some());
	let moved = range.take_moved().unwrap();
	assert_eq!(moved.rows.len(), ROWS_PROVED_AGAIN);
	// All of them are in slab 5 now, where a row of the rest of the range is too.
	let mut found: Vec<ProvedRow> = moved
		.rows
		.iter()
		.enumerate()
		.map(|(at, row)| found_at(row, 5, 4096, at as u32))
		.collect();
	let first = found.remove(0);
	range.put_back(first, found);
	// The row at hand's new slab leaves as well: only rows proved again are taken with it.
	let again = range.take_moved().unwrap();
	assert_eq!(again.rows.len(), ROWS_PROVED_AGAIN);
	assert!(again.rows.iter().all(|row| row.slab_id == SlabId::new(5)));
	assert_eq!(again.rows[0].listings_left(), LISTINGS_AGAIN - 1);
	let mut found: Vec<ProvedRow> = again
		.rows
		.iter()
		.enumerate()
		.map(|(at, row)| found_at(row, 6, 0, at as u32))
		.collect();
	let first = found.remove(0);
	range.put_back(first, found);
	// The rows put back, then the hundred left of slab 1, then slab 5's own row.
	let rest: Vec<u64> = range.map(|row| row.2.slab_id.get()).collect();
	assert_eq!(rest.len(), ROWS_PROVED_AGAIN - 1 + 100 + 1);
	assert!(rest[..ROWS_PROVED_AGAIN - 1].iter().all(|slab| *slab == 6));
	assert!(
		rest[ROWS_PROVED_AGAIN - 1..many - 1]
			.iter()
			.all(|slab| *slab == 1)
	);
	assert_eq!(rest[many - 1], 5);
}

/// Wendelon ADR 0181 (validation 10, and the limit of validation 6). A second proof must
/// find what the first found: a live row at the same generation and locality. A tombstone,
/// another generation or another locality refuses, with the Transient refusal; nothing is
/// dropped. Each listing is counted on the row, and after `LISTINGS_AGAIN` none is left.
#[test]
fn a_second_proof_must_find_the_row_the_first_found() {
	let row = row_at(7, 1, 0, 0);
	let elsewhere = RecordLocation {
		slab_id: SlabId::new(2),
		..row.location()
	};
	let refused = |found: Result<ProvedRow, ReadRefusal>, why: &str| match found {
		Err(ReadRefusal::Transient(text)) => assert!(text.ends_with(why), "{text}"),
		other => panic!("not the Transient refusal: {other:?}"),
	};
	refused(
		row.proved_again(row.locality, elsewhere, None, 1),
		"its version is a tombstone",
	);
	let tombstone = RecordLocation {
		is_tombstone: true,
		..elsewhere
	};
	refused(
		row.proved_again(row.locality, tombstone, Some(0), 1),
		"its copy is a tombstone",
	);
	refused(
		row.proved_again(row.locality, elsewhere, Some(1), 1),
		"it resolves at another generation",
	);
	refused(
		row.proved_again(Locality::new(2), elsewhere, Some(0), 1),
		"it has another locality",
	);

	assert_eq!(row.listings_left(), LISTINGS_AGAIN);
	let once = row
		.proved_again(row.locality, elsewhere, Some(0), 1)
		.unwrap();
	assert_eq!(once.location(), elsewhere);
	assert_eq!(
		(once.version(), once.locality, once.resolved_at),
		(row.version(), row.locality, row.resolved_at),
		"the same version"
	);
	assert_eq!(once.listings_left(), LISTINGS_AGAIN - 1);
	// A second proof that listed the version twice counts two.
	let thrice = once
		.proved_again(row.locality, elsewhere, Some(0), 2)
		.unwrap();
	assert_eq!(thrice.listings_left(), 0, "the limit is {LISTINGS_AGAIN}");
}
