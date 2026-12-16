//! Wendelon ADR 0156 D7: the ParentDecisions admission refusals, and Today's admission
//! unchanged.

use super::*;
use crate::integration::compute::{
	COMPUTE_STORAGE_CONTRACT_VERSION, SchemaGeneration, SchemaIntentId, SchemaIntentOrigin,
	SchemaObjectRef, encode_schema_update_envelope_v1,
};
use crate::schema::{
	IndexObjectId, LocalityPolicy, PrimaryKeyDescriptor, RecordLayoutPolicy, RowIdentityPolicy,
	SchemaEvolutionPolicy, SecondaryIndexDescriptor, TABLE_FIELD_DEFAULT_METADATA_KEY,
	TableObjectId, TableSchemaDescriptor, TenantId, encode_secondary_index_descriptor,
	encode_secondary_index_drop_request, encode_table_schema_descriptor_v1,
};
use arrow::datatypes::{DataType, Field, Schema};

const TABLE: TableObjectId = TableObjectId::new([0x5a; 16]);
const SPREAD: TableObjectId = TableObjectId::new([0x5d; 16]);

fn with_default(field: Field, default: &str) -> Field {
	field.with_metadata(
		[(
			TABLE_FIELD_DEFAULT_METADATA_KEY.to_owned(),
			default.to_owned(),
		)]
		.into(),
	)
}

/// The fixture table at `generation`: `id`, `v`, then `added`.
fn table_at(generation: u64, added: &[Field]) -> TableSchemaDescriptor {
	let mut fields = vec![
		Field::new("id", DataType::Int64, false),
		Field::new("v", DataType::Utf8, true),
	];
	fields.extend(added.iter().cloned());
	TableSchemaDescriptor::new_with_layout(
		TABLE,
		generation,
		"analytics",
		"events",
		&Schema::new(fields),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::IdentityProjection,
		RecordLayoutPolicy::SingleRow,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// A primary-key table placed by the default table spread, distinct from [`TABLE`], at
/// `generation` in `layout`.
fn spread_at(generation: u64, layout: RecordLayoutPolicy) -> TableSchemaDescriptor {
	TableSchemaDescriptor::new_with_layout(
		SPREAD,
		generation,
		"analytics",
		"events_spread",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::default_table_spread(),
		layout,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// The fixture table at `generation` with its columns unchanged, in `layout`.
fn table_in(generation: u64, layout: RecordLayoutPolicy) -> TableSchemaDescriptor {
	let base = table_at(generation, &[]);
	TableSchemaDescriptor::new_with_layout(
		base.table_object_id,
		generation,
		&base.namespace,
		&base.table_name,
		&base.arrow_schema().unwrap(),
		base.row_identity_policy.clone(),
		base.locality_policy.clone(),
		layout,
		base.evolution_policy,
	)
	.unwrap()
}

fn multi_row() -> RecordLayoutPolicy {
	RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default())
}

/// A distinct intent for every envelope a test builds.
fn fresh_intent() -> [u8; 16] {
	static NEXT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(1);
	let mut intent = [0x56; 16];
	intent[15] = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
	intent
}

fn envelope(
	kind: SchemaObjectKind,
	name: &str,
	mutation: SchemaMutationKind,
	generations: (u64, u64),
	payload: Vec<u8>,
) -> SchemaUpdateEnvelope {
	SchemaUpdateEnvelope {
		contract_version: COMPUTE_STORAGE_CONTRACT_VERSION,
		origin: SchemaIntentOrigin::WendelonOperator,
		tenant_id: TenantId::ZERO,
		object: SchemaObjectRef {
			kind,
			namespace: "analytics".into(),
			name: name.into(),
		},
		expected_generation: SchemaGeneration::new(generations.0),
		requested_generation: SchemaGeneration::new(generations.1),
		intent_id: SchemaIntentId::new(fresh_intent()),
		mutation,
		payload,
	}
}

fn create(descriptor: &TableSchemaDescriptor) -> SchemaUpdateEnvelope {
	envelope(
		SchemaObjectKind::Table,
		&descriptor.table_name,
		SchemaMutationKind::Create,
		(0, descriptor.schema_generation),
		encode_table_schema_descriptor_v1(descriptor).unwrap(),
	)
}

fn alter(previous: &TableSchemaDescriptor, next: &TableSchemaDescriptor) -> SchemaUpdateEnvelope {
	envelope(
		SchemaObjectKind::Table,
		&next.table_name,
		SchemaMutationKind::Alter,
		(previous.schema_generation, next.schema_generation),
		encode_table_schema_descriptor_v1(next).unwrap(),
	)
}

fn index_of(table: &TableSchemaDescriptor) -> SecondaryIndexDescriptor {
	SecondaryIndexDescriptor::for_table_column(IndexObjectId::new([0x5b; 16]), "by_v", table, "v")
		.unwrap()
}

fn index_create(index: &SecondaryIndexDescriptor) -> SchemaUpdateEnvelope {
	envelope(
		SchemaObjectKind::Index,
		&index.index_name,
		SchemaMutationKind::Create,
		(0, 1),
		encode_secondary_index_descriptor(index).unwrap(),
	)
}

fn index_drop(index: &SecondaryIndexDescriptor) -> SchemaUpdateEnvelope {
	envelope(
		SchemaObjectKind::Index,
		&index.index_name,
		SchemaMutationKind::Drop,
		(1, 2),
		encode_secondary_index_drop_request(&crate::schema::SecondaryIndexDropRequest {
			index_object_id: index.index_object_id,
		})
		.unwrap(),
	)
}

fn state_with(generations: &[&TableSchemaDescriptor]) -> SmState {
	let mut state = SmState::default();
	for descriptor in generations {
		state
			.table_schemas
			.upsert(TenantId::ZERO, (*descriptor).clone())
			.unwrap();
	}
	state
}

fn named_refusal(refusal: Option<String>, what: &str) -> String {
	let message = refusal.unwrap_or_else(|| panic!("{what}: admitted"));
	assert!(
		message.starts_with(SCHEMA_UPDATE_REJECT_UNSERVABLE_UNDER_PARENT_DECISIONS),
		"{what}: {message}"
	);
	message
}

/// D7 (a): an ALTER of a table with an index row is refused, whatever the index's state;
/// the same ALTER of the same table without one is admitted.
#[test]
fn an_alter_of_an_indexed_table_is_refused_at_admission() {
	let first = table_at(1, &[]);
	let second = table_at(2, &[Field::new("note", DataType::Utf8, true)]);
	let mut state = state_with(&[&first]);
	assert_eq!(
		parent_decisions_schema_refusal(&state, &alter(&first, &second)),
		None,
		"no index"
	);
	let index = index_of(&first);
	state
		.secondary_indexes
		.create(TenantId::ZERO, index.clone(), &state.table_schemas.clone())
		.unwrap();
	let message = named_refusal(
		parent_decisions_schema_refusal(&state, &alter(&first, &second)),
		"Building",
	);
	assert!(message.contains("secondary index"), "{message}");
	state
		.secondary_indexes
		.mark_dropping(TenantId::ZERO, index.index_object_id)
		.unwrap();
	named_refusal(
		parent_decisions_schema_refusal(&state, &alter(&first, &second)),
		"Dropping",
	);
	// Recovery stays open: the drop itself is admitted.
	assert_eq!(
		parent_decisions_schema_refusal(&state, &index_drop(&index)),
		None
	);
}

/// D7 (b): an index Create on a table with more than one retained generation is refused;
/// on a single generation it is admitted.
#[test]
fn an_index_on_an_altered_table_is_refused_at_admission() {
	let first = table_at(1, &[]);
	let second = table_at(2, &[Field::new("note", DataType::Utf8, true)]);
	let index = index_of(&first);
	assert_eq!(
		parent_decisions_schema_refusal(&state_with(&[&first]), &index_create(&index)),
		None,
		"one generation"
	);
	let altered = state_with(&[&first, &second]);
	let message = named_refusal(
		parent_decisions_schema_refusal(&altered, &index_create(&index_of(&second))),
		"two generations",
	);
	assert!(
		message.contains("2 retained schema generations"),
		"{message}"
	);
}

/// D7 (c): an ALTER whose new column's default is outside the D5 grammar is refused; a
/// supported default, a nullable column without one, and any CREATE-time default are not.
#[test]
fn an_alter_with_an_unsupported_new_default_is_refused_at_admission() {
	let first = table_at(1, &[]);
	let state = state_with(&[&first]);
	for bad in ["1.5", " 7", "seven", "99999999999"] {
		let next = table_at(
			2,
			&[with_default(
				Field::new("count", DataType::Int32, false),
				bad,
			)],
		);
		let message = named_refusal(
			parent_decisions_schema_refusal(&state, &alter(&first, &next)),
			bad,
		);
		assert!(message.contains("\"count\""), "{message}");
	}
	let unsupported = table_at(
		2,
		&[with_default(
			Field::new("day", DataType::Date32, false),
			"1",
		)],
	);
	named_refusal(
		parent_decisions_schema_refusal(&state, &alter(&first, &unsupported)),
		"an unsupported type",
	);
	for good in [
		table_at(
			2,
			&[with_default(
				Field::new("count", DataType::Int32, false),
				"-7",
			)],
		),
		table_at(
			2,
			&[with_default(
				Field::new("country", DataType::Utf8, false),
				"US",
			)],
		),
		table_at(2, &[Field::new("note", DataType::Utf8, true)]),
	] {
		assert_eq!(
			parent_decisions_schema_refusal(&state, &alter(&first, &good)),
			None
		);
	}
	// A CREATE is never checked, whatever its defaults.
	let created = table_at(
		1,
		&[with_default(
			Field::new("count", DataType::Int32, false),
			" 1.5 ",
		)],
	);
	assert_eq!(
		parent_decisions_schema_refusal(&SmState::default(), &create(&created)),
		None
	);
}

/// Amendment 1, D7 (c): an ALTER that changes the table's partition prefix width (a
/// table-spread table moved from SingleRow to MultiRow, or back) is refused by name with
/// D6 (c)'s reason; an additive ALTER that keeps the width is admitted.
#[test]
fn an_alter_that_changes_the_partition_width_is_refused_at_admission() {
	let single = spread_at(1, RecordLayoutPolicy::SingleRow);
	let multi = spread_at(2, multi_row());
	let message = named_refusal(
		parent_decisions_schema_refusal(&state_with(&[&single]), &alter(&single, &multi)),
		"SingleRow to MultiRow",
	);
	assert!(message.contains("ring position differs"), "{message}");
	let first = spread_at(1, multi_row());
	let back = spread_at(2, RecordLayoutPolicy::SingleRow);
	named_refusal(
		parent_decisions_schema_refusal(&state_with(&[&first]), &alter(&first, &back)),
		"MultiRow to SingleRow",
	);
	// Compared with the latest retained generation, not the oldest.
	let third = spread_at(3, RecordLayoutPolicy::SingleRow);
	named_refusal(
		parent_decisions_schema_refusal(&state_with(&[&single, &multi]), &alter(&multi, &third)),
		"back to SingleRow",
	);
}

/// Amendment 2, D7 (d): an ALTER that leaves two columns with one name is refused by name,
/// also when the repeat was there at CREATE; a CREATE is never checked.
#[test]
fn an_alter_that_repeats_a_column_name_is_refused_at_admission() {
	let first = table_at(1, &[]);
	let name = first
		.arrow_schema()
		.unwrap()
		.fields()
		.last()
		.unwrap()
		.name()
		.clone();
	let again = with_default(Field::new(&name, DataType::Utf8, true), "US");
	let second = table_at(2, std::slice::from_ref(&again));
	crate::schema::table::validate_table_schema_evolution(&first, &second)
		.expect("premise: evolution allows it");
	let message = named_refusal(
		parent_decisions_schema_refusal(&state_with(&[&first]), &alter(&first, &second)),
		"a repeated column",
	);
	assert!(
		message.contains("two columns with one name") && message.contains(&format!("{name:?}")),
		"{message}"
	);
	let created = table_at(1, std::slice::from_ref(&again));
	assert_eq!(
		parent_decisions_schema_refusal(&SmState::default(), &create(&created)),
		None
	);
	let widened = table_at(2, &[again, Field::new("other", DataType::Utf8, true)]);
	named_refusal(
		parent_decisions_schema_refusal(&state_with(&[&created]), &alter(&created, &widened)),
		"a repeat from CREATE",
	);
}

/// Amendment 1, D7 (c) refuses only a change of width: a layout ALTER of an identity-placed
/// table (no partition at either layout) is admitted.
#[test]
fn an_identity_placed_layout_alter_is_admitted_at_admission() {
	let first = table_in(1, RecordLayoutPolicy::SingleRow);
	let second = table_in(2, multi_row());
	crate::schema::table::validate_table_schema_evolution(&first, &second)
		.expect("premise: a layout-only ALTER");
	assert_eq!(
		parent_decisions_schema_refusal(&state_with(&[&first]), &alter(&first, &second)),
		None
	);
}

/// Today's admission is unchanged: on a Today node all three D7 shapes are admitted and
/// applied, as before this ADR, and so are Amendment 1's partition-width ALTER and
/// Amendment 2's repeated column name.
#[tokio::test]
async fn today_admits_every_shape_parent_decisions_refuses() {
	use crate::network::core::{HRFT_MAGIC, HrftFrame};
	use crate::network::server::HrftService;
	use crate::network::tls::{ActorIdentity, ActorRole};
	use crate::node::{NodeBootstrapConfig, WendelonNode};
	use crate::schema::{FrameHeader, MsgType};

	let dir = crate::test_support::TestDir::new("adr0156-today-admission");
	let node = WendelonNode::bootstrap_single_node(NodeBootstrapConfig::dev(
		156,
		dir.to_path_buf(),
		"127.0.0.1:0".into(),
	))
	.await
	.unwrap();
	assert!(
		node.state_machine
			.read_state(|state| state.decisions.is_none())
			.await,
		"premise: a Today node"
	);
	let operator = ActorIdentity::new(
		ActorRole::Operator,
		None,
		None,
		vec!["cluster".to_owned()],
		b"adr0156-operator".to_vec(),
	)
	.unwrap();
	let submit = |envelope: SchemaUpdateEnvelope| {
		let router = node.router.clone();
		let context = crate::network::server::RequestContext {
			remote: Some(node.local_node),
			actor: operator.clone(),
		};
		async move {
			let meta = encode_schema_update_envelope_v1(&envelope).unwrap();
			let frame = HrftFrame {
				header: FrameHeader {
					magic: HRFT_MAGIC,
					version: 1,
					msg_type: MsgType::SCHEMA_UPDATE_REQ.0,
					flags: 0,
					stream_id: 156,
					meta_len: meta.len() as u32,
					arrow_len: 0,
					trailing_len: 0,
				},
				meta: crate::network::pool::PooledBuf::orphan(meta),
				arrow_payload: None,
				trailing: None,
			};
			let response = router
				.handle_frame(context, frame)
				.await
				.unwrap()
				.expect("a response frame");
			crate::network::wire::decode::<crate::network::control_server::SchemaUpdateResponseWire>(&response.meta)
				.unwrap()
		}
	};
	let admitted = |response: crate::network::control_server::SchemaUpdateResponseWire,
	                what: &str| {
		assert!(
			response.accepted,
			"{what}: {:?}",
			response.message.as_deref()
		);
	};

	let first = table_at(1, &[]);
	let second = table_at(2, &[Field::new("note", DataType::Utf8, true)]);
	let third = table_at(
		3,
		&[
			Field::new("note", DataType::Utf8, true),
			with_default(Field::new("count", DataType::Int32, false), "1.5"),
		],
	);
	admitted(submit(create(&first)).await, "the table");
	admitted(submit(index_create(&index_of(&first))).await, "its index");
	// (a) an ALTER of the indexed table.
	admitted(
		submit(alter(&first, &second)).await,
		"an ALTER of an indexed table",
	);
	// (c) an ALTER whose new column's default is outside the grammar.
	admitted(
		submit(alter(&second, &third)).await,
		"an unsupported new default",
	);
	// (b) an index on the now-altered table (another column, so no collision).
	let other = SecondaryIndexDescriptor::for_table_column(
		IndexObjectId::new([0x5c; 16]),
		"by_note",
		&third,
		"note",
	)
	.unwrap();
	admitted(
		submit(index_create(&other)).await,
		"an index on an altered table",
	);
	let generations = node
		.state_machine
		.read_state(|state| {
			(
				state
					.table_schemas
					.generations_of(TenantId::ZERO, TABLE)
					.len(),
				state
					.secondary_indexes
					.for_table(TenantId::ZERO, TABLE)
					.len(),
			)
		})
		.await;
	assert_eq!(generations, (3, 2), "every update applied");
	// Amendment 1 (c): an ALTER that changes a table-spread table's partition width.
	let single = spread_at(1, RecordLayoutPolicy::SingleRow);
	let multi = spread_at(2, multi_row());
	admitted(submit(create(&single)).await, "the table-spread table");
	admitted(
		submit(alter(&single, &multi)).await,
		"a partition-width ALTER",
	);
	let spread_generations = node
		.state_machine
		.read_state(|state| {
			state
				.table_schemas
				.generations_of(TenantId::ZERO, SPREAD)
				.len()
		})
		.await;
	assert_eq!(spread_generations, 2, "the partition-width ALTER applied");
	// Amendment 2 (d): an ALTER that adds a column under an earlier one's name.
	let mut fields: Vec<Field> = third
		.arrow_schema()
		.unwrap()
		.fields()
		.iter()
		.map(|field| field.as_ref().clone())
		.skip(table_at(1, &[]).arrow_schema().unwrap().fields().len())
		.collect();
	fields.push(Field::new("note", DataType::Utf8, true));
	let fourth = table_at(4, &fields);
	admitted(
		submit(alter(&third, &fourth)).await,
		"a repeated column name",
	);
	let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
}
