//! Wendelon ADR 0156: a ParentDecisions read after an additive ALTER answers the rows stored
//! before it, projected forward, at the latest generation alone.
//! `mixed_generation_reads` has the column shapes and histories.

use super::delete_update_across_generations::retained_at;
use super::mixed_generation_reads::{expect_rows, row, write};
use super::*;
use crate::schema::ReadStatus;

/// The fixture's table at generation 2: its columns, then a nullable `note`.
pub(super) fn with_nullable_note(descriptor: &TableSchemaDescriptor) -> TableSchemaDescriptor {
	let mut fields: Vec<Field> = descriptor
		.arrow_schema()
		.unwrap()
		.fields()
		.iter()
		.map(|field| field.as_ref().clone())
		.collect();
	fields.push(Field::new("note", DataType::Utf8, true));
	let next = TableSchemaDescriptor::new_with_layout(
		descriptor.table_object_id,
		descriptor.schema_generation + 1,
		&descriptor.namespace,
		&descriptor.table_name,
		&Schema::new(fields),
		descriptor.row_identity_policy.clone(),
		descriptor.locality_policy.clone(),
		descriptor.record_layout_policy.clone(),
		descriptor.evolution_policy,
	)
	.unwrap();
	crate::schema::table::validate_table_schema_evolution(descriptor, &next)
		.expect("premise: an additive nullable column");
	next
}

/// An ALTER of `previous` to `next`, as an operator's schema update carries it.
pub(super) fn alter_update(
	previous: &TableSchemaDescriptor,
	next: &TableSchemaDescriptor,
) -> Vec<u8> {
	let mut intent = *next.table_object_id.as_bytes();
	intent[0] ^= 0xA5;
	encode_schema_update_envelope_v1(&SchemaUpdateEnvelope {
		contract_version: COMPUTE_STORAGE_CONTRACT_VERSION,
		origin: SchemaIntentOrigin::ComputeClient,
		tenant_id: TenantId::ZERO,
		object: SchemaObjectRef {
			kind: SchemaObjectKind::Table,
			namespace: next.namespace.clone(),
			name: next.table_name.clone(),
		},
		expected_generation: SchemaGeneration::new(previous.schema_generation),
		requested_generation: SchemaGeneration::new(next.schema_generation),
		intent_id: SchemaIntentId::new(intent),
		mutation: SchemaMutationKind::Alter,
		payload: encode_table_schema_descriptor_v1(next).unwrap(),
	})
	.unwrap()
}

/// Every node refuses a read that names `earlier`, no longer the latest generation, as
/// evolved and before any row.
async fn expect_evolved(cluster: &Cluster, earlier: &TableSchemaDescriptor, what: &str) {
	for node in NODES {
		let answer = read_at(cluster, node, earlier).await;
		assert_eq!(
			answer.status,
			Some(ReadStatus::TABLE_DESCRIPTOR_EVOLVED),
			"{what}: the earlier generation at {node}: {answer:?}"
		);
		assert!(answer.batches.is_empty(), "{what}: at {node}");
	}
}

/// Create, insert, ALTER (append a nullable column), then a read at the latest generation
/// answers at every node: the old row with NULL in the new column, beside a row written
/// after the ALTER. Both generations stay retained. A request that still names the earlier
/// one is refused as evolved, before any row, so its client refreshes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_read_after_an_additive_alter_answers_old_and_new_rows_at_the_latest_generation() {
	let (cluster, leader, descriptor) = ready().await;
	let written = write_through(
		&cluster,
		leader,
		write_meta(&descriptor, 1, uuid_v7()),
		named_rows(&descriptor, &[(1, "before the alter")]),
	)
	.await;
	assert_committed(&written, "the row");
	let mut expected = Expected::new();
	expected.insert(1, "before the alter".into());
	expect_everywhere(&cluster, &descriptor, &expected, "before the alter").await;

	let altered = with_nullable_note(&descriptor);
	let leader = cluster.leader().await;
	let response = cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			alter_update(&descriptor, &altered),
		))
		.await
		.expect("the ALTER is submitted at the leader");
	assert_eq!(
		response.data,
		crate::consensus::WendelonResponse::Success,
		"the ALTER applies"
	);
	let table = descriptor.table_object_id;
	for node in NODES {
		let by = tokio::time::Instant::now() + BOUND;
		while retained_at(&cluster, node, table).await != [2, 1] {
			assert!(
				tokio::time::Instant::now() < by,
				"node {node} never retained both generations"
			);
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}

	let old = row([Some("1"), Some("before the alter"), None]);
	expect_rows(
		&cluster,
		&altered,
		std::slice::from_ref(&old),
		"the old row",
	)
	.await;
	// Also while every stored row is of the generation it names.
	expect_evolved(&cluster, &descriptor, "the old row alone").await;
	let new = row([Some("2"), Some("after the alter"), Some("a note")]);
	write(
		&cluster,
		&altered,
		std::slice::from_ref(&new),
		"a row after the ALTER",
	)
	.await;
	expect_rows(&cluster, &altered, &[old, new], "both rows").await;
	expect_evolved(&cluster, &descriptor, "both rows").await;
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}
