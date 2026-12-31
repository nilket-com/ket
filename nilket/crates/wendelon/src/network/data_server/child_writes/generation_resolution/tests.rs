//! Wendelon ADR 0156 D1: a stored row's generation, resolved from its committed digest
//! among the table's retained generations.
//!
//! The history every control here uses: g1 (`id`, `v`), g2 appends a nullable `note`,
//! g3 appends a NOT NULL `country` with a `wendelon.default.v1` default. Each is a valid
//! additive evolution of the one before.

use super::*;
use crate::schema::table::{TABLE_FIELD_DEFAULT_METADATA_KEY, validate_table_schema_evolution};
use crate::schema::{
	MultiRowLayoutDescriptor, PrimaryKeyDescriptor, RecordLayoutPolicy, RowIdentityPolicy,
	SchemaEvolutionPolicy, TableSpreadLocalityDescriptor,
};
use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

fn table() -> TableObjectId {
	TableObjectId::new([4; 16])
}

fn fields(generation: u64) -> Vec<Field> {
	let mut fields = vec![
		Field::new("id", DataType::Int64, false),
		Field::new("v", DataType::Utf8, true),
	];
	if generation >= 2 {
		fields.push(Field::new("note", DataType::Utf8, true));
	}
	if generation >= 3 {
		fields.push(Field::new("country", DataType::Utf8, false).with_metadata(
			[(TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(), "US".to_owned())].into(),
		));
	}
	fields
}

pub(super) fn generation(generation: u64) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		table(),
		generation,
		"analytics",
		"events",
		&Schema::new(fields(generation)),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::TableSpreadProjection(TableSpreadLocalityDescriptor {
			spread_factor: 1,
			prefix_bits: 16,
		}),
		RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::new(4, 8, 1024 * 1024).unwrap()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// The three retained generations, newest first, as one state read clones them.
fn retained() -> SchemaGenerations {
	let (g1, g2, g3) = (generation(1), generation(2), generation(3));
	validate_table_schema_evolution(&g1, &g2).expect("premise: g2 is a nullable add");
	validate_table_schema_evolution(&g2, &g3)
		.expect("premise: g3 is a NOT NULL add with a default");
	SchemaGenerations::new(vec![g3, g2, g1]).unwrap()
}

/// One stored row: the named columns, in this order, each a one-row array.
fn stored(columns: Vec<(Field, ArrayRef)>) -> RecordBatch {
	let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = columns.into_iter().unzip();
	RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn text(value: Option<&str>) -> ArrayRef {
	Arc::new(StringArray::from(vec![value]))
}

/// A row written at `at`: its columns exactly, `note` NULL and `country` "CA" when present.
pub(super) fn written(at: u64, id: i64) -> RecordBatch {
	let mut columns: Vec<(Field, ArrayRef)> = vec![
		(fields(at)[0].clone(), Arc::new(Int64Array::from(vec![id]))),
		(fields(at)[1].clone(), text(Some("value"))),
	];
	if at >= 2 {
		columns.push((fields(at)[2].clone(), text(None)));
	}
	if at >= 3 {
		columns.push((fields(at)[3].clone(), text(Some("CA"))));
	}
	stored(columns)
}

/// The digest a write at `at` committed for `row`.
fn committed(at: u64, row: &RecordBatch) -> [u8; 32] {
	stored_row_digest(&generation(at), row).expect("the row is a row of its generation")
}

#[test]
fn a_stored_row_resolves_at_exactly_the_generation_that_wrote_it() {
	let generations = retained();
	assert_eq!(generations.latest().schema_generation, 3, "the ceiling");
	for at in 1..=3 {
		let row = written(at, 10 + at as i64);
		let digest = committed(at, &row);
		let resolved = generations.resolve(&row, digest).expect("it resolves");
		assert_eq!(resolved.generation(), at);
		assert_eq!(resolved.descriptor(), &generation(at));
		// Unique: no other retained generation's digest of the row is the committed one.
		for other in (1..=3).filter(|other| *other != at) {
			assert!(
				!ResolvedGeneration::assumed_for_test(&generation(other)).verifies(&row, digest),
				"a g{at} row also verifies at g{other}"
			);
		}
		// Projected to its own generation's columns.
		let projected = resolved.project(&row).unwrap();
		assert_eq!(
			projected.schema().as_ref(),
			&generation(at).arrow_schema().unwrap()
		);
	}
	// A g1 row read through a g2 or g3 lens with the added columns NULL is still g1:
	// NULLs are not encoded, but the digest binds the generation.
	let g1_row = written(1, 1);
	let with_null_note = stored(vec![
		(fields(2)[0].clone(), Arc::new(Int64Array::from(vec![1]))),
		(fields(2)[1].clone(), text(Some("value"))),
		(fields(2)[2].clone(), text(None)),
	]);
	assert_eq!(
		generations
			.resolve(&with_null_note, committed(1, &g1_row))
			.map(|resolved| resolved.generation()),
		Some(1)
	);
}

#[test]
fn the_pre_filter_skips_a_generation_whose_columns_the_stored_row_lacks_or_mistypes() {
	let generations = retained();
	// The candidates are newest first: g3 at 0, g2 at 1, g1 at 2.
	let g3_row = written(3, 7);
	assert!(generations.admits(0, &g3_row));
	assert!(generations.admits(1, &g3_row));
	assert!(generations.admits(2, &g3_row));
	// Missing `country`: g3 is skipped, g2 and g1 are not.
	let g2_row = written(2, 7);
	assert!(!generations.admits(0, &g2_row));
	assert!(generations.admits(1, &g2_row));
	assert!(generations.admits(2, &g2_row));
	// `country` stored as Int64: g3 is skipped, whatever the digest would say.
	let mistyped = stored(vec![
		(fields(3)[0].clone(), Arc::new(Int64Array::from(vec![7]))),
		(fields(3)[1].clone(), text(Some("value"))),
		(fields(3)[2].clone(), text(None)),
		(
			Field::new("country", DataType::Int64, false),
			Arc::new(Int64Array::from(vec![1])),
		),
	]);
	assert!(!generations.admits(0, &mistyped));
	assert!(generations.admits(1, &mistyped));
	// `v` stored as Int64: every generation is skipped, so nothing resolves.
	let wrong_v = stored(vec![
		(fields(1)[0].clone(), Arc::new(Int64Array::from(vec![7]))),
		(
			Field::new("v", DataType::Int64, true),
			Arc::new(Int64Array::from(vec![1])),
		),
	]);
	assert!((0..3).all(|at| !generations.admits(at, &wrong_v)));
	assert!(
		generations
			.resolve(&wrong_v, committed(1, &written(1, 7)))
			.is_none()
	);
	// The pre-filter only skips: a g2 row with every g3 column but a g2 digest is g2.
	let g2_digest = committed(2, &g2_row);
	let g2_with_country = stored(vec![
		(fields(3)[0].clone(), Arc::new(Int64Array::from(vec![7]))),
		(fields(3)[1].clone(), text(Some("value"))),
		(fields(3)[2].clone(), text(None)),
		(fields(3)[3].clone(), text(Some("CA"))),
	]);
	assert_eq!(
		generations
			.resolve(&g2_with_country, g2_digest)
			.map(|resolved| resolved.generation()),
		Some(2)
	);
}

#[test]
fn a_row_no_retained_generation_committed_does_not_resolve() {
	let generations = retained();
	let row = written(2, 3);
	assert!(generations.resolve(&row, [0x5A; 32]).is_none());
	// Other content at its own generation.
	let other = written(2, 4);
	assert!(generations.resolve(&row, committed(2, &other)).is_none());
	// Another table's commitment for the same bytes.
	let mut elsewhere = generation(2);
	elsewhere.table_object_id = TableObjectId::new([5; 16]);
	let foreign = stored_row_digest(&elsewhere, &row).unwrap();
	assert!(generations.resolve(&row, foreign).is_none());
	// A g2 row's commitment, when only g1 is retained (no ceiling above it).
	let only_g1 = SchemaGenerations::new(vec![generation(1)]).unwrap();
	assert!(only_g1.resolve(&row, committed(2, &row)).is_none());
	// Copies: none, or one that differs, resolve nowhere; equal copies resolve together.
	let digest = committed(2, &row);
	assert!(generations.resolve_copies(&[], digest).is_none());
	assert!(
		generations
			.resolve_copies(&[row.clone(), other.clone()], digest)
			.is_none()
	);
	assert_eq!(
		generations
			.resolve_copies(&[row.clone(), row.clone()], digest)
			.map(|resolved| resolved.generation()),
		Some(2)
	);
	// Candidates that are not one table's strictly descending generations are refused.
	assert!(SchemaGenerations::new(Vec::new()).is_none());
	assert!(SchemaGenerations::new(vec![generation(1), generation(2)]).is_none());
	assert!(SchemaGenerations::new(vec![generation(2), generation(2)]).is_none());
	let mut foreign_g1 = generation(1);
	foreign_g1.table_object_id = TableObjectId::new([5; 16]);
	assert!(SchemaGenerations::new(vec![generation(2), foreign_g1]).is_none());
}

#[test]
fn a_stored_field_outside_the_resolved_generation_is_never_visible() {
	let generations = retained();
	// Committed at g1, stored with a g2 `note` carrying a value and an unknown field.
	let g1_digest = committed(1, &written(1, 5));
	let with_extras = stored(vec![
		(fields(1)[0].clone(), Arc::new(Int64Array::from(vec![5]))),
		(fields(1)[1].clone(), text(Some("value"))),
		(fields(2)[2].clone(), text(Some("not committed"))),
		(
			Field::new("secret", DataType::Utf8, true),
			text(Some("hidden")),
		),
	]);
	let resolved = generations
		.resolve(&with_extras, g1_digest)
		.expect("the commitment covers g1's columns only");
	assert_eq!(resolved.generation(), 1);
	let projected = resolved.project(&with_extras).unwrap();
	let names: Vec<String> = projected
		.schema()
		.fields()
		.iter()
		.map(|field| field.name().clone())
		.collect();
	assert_eq!(names, vec!["id".to_owned(), "v".to_owned()]);
	assert!(projected.column_by_name("note").is_none());
	assert!(projected.column_by_name("secret").is_none());
}

#[test]
fn a_tombstone_resolves_at_the_generation_its_digest_binds() {
	let generations = retained();
	let row = Identity::new([9; 32]);
	let hlc = HybridTimestamp {
		physical_ms: 1,
		logical: 0,
		node_id: 1,
	};
	let at = |generation: u64| OwnedVersion {
		table: table(),
		key_identity: *row.as_bytes(),
		hlc,
		row_digest: crate::network::data_server::deletes::tombstone_digest(
			table(),
			generation,
			row,
		),
	};
	for generation in 1..=3 {
		let version = at(generation);
		assert_eq!(
			generations
				.resolve_tombstone(&version)
				.map(|resolved| resolved.generation()),
			Some(generation)
		);
		assert!(generations.is_tombstone(&version));
	}
	// A generation no longer (or not yet) retained, another table's, or a live row's digest.
	assert!(!generations.is_tombstone(&at(4)));
	let foreign = OwnedVersion {
		row_digest: crate::network::data_server::deletes::tombstone_digest(
			TableObjectId::new([5; 16]),
			1,
			row,
		),
		..at(1)
	};
	assert!(!generations.is_tombstone(&foreign));
	let live = OwnedVersion {
		row_digest: committed(1, &written(1, 9)),
		..at(1)
	};
	assert!(!generations.is_tombstone(&live));
}

/// The ceiling: a delete that names g1 evaluates its row's winner among every retained
/// generation up to the newest, as the evaluation's state read at K clones them. A newer
/// g2 live winner and a newer g2 tombstone both resolve; the request's own descriptor
/// alone (the evaluation before this change) strands on both.
#[test]
fn a_stale_generation_delete_resolves_a_newer_winner_and_a_newer_tombstone() {
	let (g1, g2) = (generation(1), generation(2));
	let at_k = SchemaGenerations::new(vec![g2.clone(), g1.clone()]).unwrap();
	let requested = SchemaGenerations::single(g1);
	// A newer live winner: written at g2.
	let winner = written(2, 21);
	let winner_digest = committed(2, &winner);
	assert_eq!(
		at_k.resolve_copies(std::slice::from_ref(&winner), winner_digest)
			.map(|resolved| resolved.generation()),
		Some(2)
	);
	assert!(
		requested
			.resolve_copies(std::slice::from_ref(&winner), winner_digest)
			.is_none(),
		"premise: the request's generation alone strands on a g2 winner"
	);
	// A newer tombstone: published by a g2 delete.
	let row = Identity::new([21; 32]);
	let tombstone = OwnedVersion {
		table: table(),
		key_identity: *row.as_bytes(),
		hlc: HybridTimestamp {
			physical_ms: 2,
			logical: 0,
			node_id: 1,
		},
		row_digest: crate::network::data_server::deletes::tombstone_digest(
			table(),
			g2.schema_generation,
			row,
		),
	};
	assert!(at_k.is_tombstone(&tombstone));
	assert!(
		!requested.is_tombstone(&tombstone),
		"premise: the request's generation alone does not recognize a g2 tombstone"
	);
}

/// A version's stored locations prove a tombstone only under its key's tombstone digest
/// at a retained generation, and only when every location is a tombstone.
#[test]
fn tombstone_locations_prove_a_deletion_only_under_its_generation_bound_digest() {
	use crate::network::data_server::reader::{VersionKind, version_kind};
	let generations = retained();
	let row = Identity::new([11; 32]);
	let hlc = HybridTimestamp {
		physical_ms: 3,
		logical: 0,
		node_id: 1,
	};
	let tombstone_at = |generation: u64, of: Identity| {
		crate::network::data_server::deletes::tombstone_digest(table(), generation, of)
	};
	let kind = |digest: [u8; 32], flags: &[bool]| {
		version_kind(&generations, row, hlc, digest, flags.iter().copied())
	};
	// A real tombstone, including one an older generation's delete published.
	for generation in 1..=3 {
		assert_eq!(
			kind(tombstone_at(generation, row), &[true]),
			VersionKind::Tombstone
		);
		assert_eq!(
			kind(tombstone_at(generation, row), &[true, true]),
			VersionKind::Tombstone
		);
	}
	// A live row's digest over tombstone locations is no proof.
	let live = committed(1, &written(1, 11));
	assert_eq!(kind(live, &[true]), VersionKind::Unproved);
	assert_eq!(kind(live, &[true, true]), VersionKind::Unproved);
	// Another key's tombstone, or a generation that is not retained.
	assert_eq!(
		kind(tombstone_at(1, Identity::new([12; 32])), &[true]),
		VersionKind::Unproved
	);
	assert_eq!(kind(tombstone_at(4, row), &[true]), VersionKind::Unproved);
	// Both kinds of location, in either order and whatever the digest.
	for digest in [tombstone_at(2, row), live] {
		assert_eq!(kind(digest, &[true, false]), VersionKind::Unproved);
		assert_eq!(kind(digest, &[false, true]), VersionKind::Unproved);
	}
	// Row locations only: proved by the stored copies, not here.
	assert_eq!(kind(live, &[false]), VersionKind::Row);
	assert_eq!(kind(live, &[false, false]), VersionKind::Row);
}

/// A base page serves an entry's row only when every stored copy verifies at one retained
/// generation by the entry's digest, and serves it in that generation's schema (ADR 0156
/// Amendment 3): a divergent copy in either position, or no copy, answers nothing (the
/// source's NotReady).
#[test]
fn a_base_page_serves_a_row_only_when_every_copy_verifies_at_one_generation() {
	use crate::network::data_server::base_fetch::served_base_row;
	let generations = retained();
	let good = written(3, 31);
	let digest = committed(3, &good);
	let divergent = written(3, 32);
	let (at, served) = served_base_row(&generations, &[good.clone(), good.clone()], digest)
		.expect("two verifying copies serve");
	assert_eq!(at, generations.latest());
	assert_eq!(served.num_rows(), 1);
	assert_eq!(
		served.schema().as_ref(),
		&generations.latest().arrow_schema().unwrap()
	);
	assert!(served_base_row(&generations, &[good.clone(), divergent.clone()], digest).is_none());
	assert!(served_base_row(&generations, &[divergent, good], digest).is_none());
	assert!(served_base_row(&generations, &[], digest).is_none());
	// A row an older generation wrote is served as that generation's.
	let old = written(1, 33);
	let old_digest = committed(1, &old);
	let (at, served) = served_base_row(&generations, &[old.clone(), old.clone()], old_digest)
		.expect("an older row serves");
	assert_eq!(at.schema_generation, 1);
	assert_eq!(served.schema().as_ref(), &at.arrow_schema().unwrap());
	assert!(served_base_row(&generations, &[old, written(1, 34)], old_digest).is_none());
}

/// DC-369: the judgement from each copy's own mark is `resolve_copies`: for every list of one,
/// two and three copies out of a row written at each generation, a first-generation row read
/// with a later column NULL, and a foreign row, against each generation's digest.
#[test]
fn the_marks_of_a_versions_copies_judge_as_resolve_copies_does() {
	let generations = retained();
	let lens = stored(vec![
		(fields(2)[0].clone(), Arc::new(Int64Array::from(vec![1]))),
		(fields(2)[1].clone(), text(Some("value"))),
		(fields(2)[2].clone(), text(None)),
	]);
	let pool = [
		written(1, 1),
		written(2, 1),
		written(3, 1),
		lens,
		written(3, 2),
	];
	let digests: Vec<[u8; 32]> = (1..=3)
		.map(|at| committed(at, &pool[at as usize - 1]))
		.collect();
	let mut lists: Vec<Vec<usize>> = Vec::new();
	for a in 0..pool.len() {
		lists.push(vec![a]);
		for b in 0..pool.len() {
			lists.push(vec![a, b]);
			for c in 0..pool.len() {
				lists.push(vec![a, b, c]);
			}
		}
	}
	assert_eq!(lists.len(), 5 + 25 + 125);
	let (mut proved, mut by_order) = (0, 0);
	for list in &lists {
		for digest in &digests {
			let copies: Vec<RecordBatch> = list.iter().map(|at| pool[*at].clone()).collect();
			let whole = generations.resolve_copies(&copies, *digest);
			let marks: Vec<Option<CopyMark>> = copies
				.iter()
				.enumerate()
				.map(|(at, copy)| generations.copy_mark(at == 0, copy, *digest))
				.collect();
			assert_eq!(
				generations.marks_resolve(&marks),
				whole.is_some(),
				"copies {list:?}"
			);
			if let Some(whole) = &whole {
				proved += 1;
				assert_eq!(marks[0], Some(CopyMark::First(Some(whole.generation()))));
				let mut turned = copies.clone();
				turned.reverse();
				by_order += usize::from(generations.resolve_copies(&turned, *digest).is_none());
			}
		}
	}
	eprintln!("DC-369 marks: {proved} lists proved, {by_order} of them not when turned round");
	assert!(
		proved >= 3 * 3,
		"each generation's row proves alone, twice and three times"
	);
	// No copies: no first copy.
	assert!(!generations.marks_resolve(&[]));
	// A first copy's mark where another copy's stands does not prove.
	let row = written(1, 1);
	let digest = committed(1, &row);
	let other = generations.copy_mark(false, &row, digest);
	assert!(matches!(other, Some(CopyMark::Other(carried)) if carried != 0));
	assert!(!generations.marks_resolve(&[other]));
	assert!(!generations.marks_resolve(&[
		generations.copy_mark(true, &row, digest),
		generations.copy_mark(true, &row, digest),
	]));
}

/// DC-369: a mark has a bit for each of 64 generations. A table with more has no mark for
/// another copy, so such a version is not proved from marks (it is proved one entry at a time).
#[test]
fn a_table_of_more_generations_than_a_mark_has_bits_gives_no_mark() {
	let row = written(3, 1);
	let digest = committed(3, &row);
	for (count, marked) in [(64_u64, true), (65, false)] {
		let generations =
			SchemaGenerations::new((3..3 + count).rev().map(generation).collect()).unwrap();
		let first = generations.copy_mark(true, &row, digest);
		assert_eq!(first, Some(CopyMark::First(Some(3))));
		let other = generations.copy_mark(false, &row, digest);
		assert_eq!(other.is_some(), marked, "{count} generations");
		assert_eq!(generations.marks_resolve(&[first, other]), marked);
		assert!(
			generations
				.resolve_copies(&[row.clone(), row.clone()], digest)
				.is_some()
		);
	}
}

/// The byte range of the one item of `source` whose header is `header`, through its
/// matching closing brace.
fn item_span(source: &str, header: &str) -> std::ops::Range<usize> {
	assert_eq!(
		source.matches(header).count(),
		1,
		"guard: {header:?} is not one item"
	);
	let start = source.find(header).unwrap();
	let open = start + source[start..].find('{').expect("an item body");
	let mut depth = 0usize;
	for (at, ch) in source[open..].char_indices() {
		match ch {
			'{' => depth += 1,
			'}' => {
				depth -= 1;
				if depth == 0 {
					return start..open + at + 1;
				}
			}
			_ => {}
		}
	}
	panic!("guard: {header:?} has no closing brace");
}

/// Where `source` calls `name` (a call, not a definition and not a longer name).
fn calls_of(source: &str, name: &str) -> Vec<usize> {
	let call = format!("{name}(");
	source
		.match_indices(&call)
		.map(|(at, _)| at)
		.filter(|at| {
			let before = &source[..*at];
			!before.ends_with("fn ")
				&& !before
					.chars()
					.next_back()
					.is_some_and(|ch| ch.is_alphanumeric() || ch == '_')
		})
		.collect()
}

fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
	for entry in std::fs::read_dir(dir).unwrap() {
		let path = entry.unwrap().path();
		if path.is_dir() {
			rust_files(&path, out);
		} else if path.extension().is_some_and(|extension| extension == "rs") {
			out.push(path);
		}
	}
}

/// Wendelon ADR 0156 D1: outside the resolver and its tests, a stored row is digested or
/// projected only at a resolved generation. The two primitives are private to
/// `child_writes.rs`, called there only by themselves, the resolver
/// (`SchemaGenerations`) and a resolved generation (`ResolvedGeneration`), and named by
/// no other source file; their one test-only entry is used only by test modules.
#[test]
fn stored_rows_are_digested_and_projected_only_at_a_resolved_generation() {
	let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
	let home = src.join("network/data_server/child_writes.rs");
	let source = std::fs::read_to_string(&home).unwrap();
	// Private: no visibility on either definition, and each defined once.
	for name in ["stored_row_digest", "stored_row_projected"] {
		let definition = format!("fn {name}(");
		let lines: Vec<&str> = source
			.lines()
			.filter(|line| line.contains(&definition))
			.collect();
		assert_eq!(lines, vec![definition.as_str()], "{name} is not private");
	}
	assert!(
		source.contains("#[cfg(test)]\npub(crate) fn stored_row_digest_for_test(\n"),
		"the test entry is test-only"
	);
	let allowed = [
		item_span(&source, "\nfn stored_row_digest("),
		item_span(&source, "\npub(crate) fn stored_row_digest_for_test("),
		item_span(&source, "\nimpl SchemaGenerations {"),
		item_span(&source, "\nimpl<'a> ResolvedGeneration<'a> {"),
	];
	let mut seen = 0;
	for name in ["stored_row_digest", "stored_row_projected"] {
		for at in calls_of(&source, name) {
			assert!(
				allowed.iter().any(|span| span.contains(&at)),
				"child_writes.rs calls {name} outside the resolver at byte {at}: {:?}",
				&source[source[..at].rfind('\n').unwrap_or(0)..at + name.len()]
			);
			seen += 1;
		}
	}
	// Positive control: the resolver's own calls (resolve, verifies, project) and the
	// digest's projection were found.
	assert!(seen >= 4, "guard saw {seen} calls in child_writes.rs");

	let mut files = Vec::new();
	rust_files(&src, &mut files);
	let tests_of_home = src.join("network/data_server/child_writes");
	let test_entry_users = [
		src.join("network/data_server/child_writes/generation_resolution/tests.rs"),
		// Wendelon ADR 0177: a dictionary row's copy keeps its stored row's digest.
		src.join("network/data_server/child_writes/serving/tests.rs"),
		src.join("node/parent_decisions_cluster_tests/debt_before_append.rs"),
		src.join("node/parent_decisions_cluster_tests/offload.rs"),
	];
	let mut visited = std::collections::BTreeSet::new();
	let mut test_entry_seen = 0;
	for file in &files {
		let text = std::fs::read_to_string(file).unwrap();
		visited.insert(file.clone());
		test_entry_seen += calls_of(&text, "stored_row_digest_for_test").len();
		if !calls_of(&text, "stored_row_digest_for_test").is_empty() {
			assert!(
				test_entry_users.contains(file),
				"{} uses the test-only digest entry",
				file.display()
			);
		}
		if *file == home || file.starts_with(&tests_of_home) {
			continue;
		}
		for name in ["stored_row_digest", "stored_row_projected"] {
			assert!(
				calls_of(&text, name).is_empty(),
				"{} calls {name}: stored rows resolve their generation first",
				file.display()
			);
		}
	}
	for required in [
		"network/data_server/reader.rs",
		"network/data_server/certification.rs",
		"network/data_server/certification/survivor_proofs.rs",
		"network/data_server/cleanup.rs",
		"network/data_server/base_fetch.rs",
		"network/data_server/repair.rs",
		"network/data_server/deletes.rs",
		"node.rs",
		"node/replacement_recovery.rs",
	] {
		assert!(
			visited.contains(&src.join(required)),
			"guard did not visit {required}"
		);
	}
	assert!(
		test_entry_seen >= 3,
		"guard saw {test_entry_seen} uses of the test entry"
	);
}
