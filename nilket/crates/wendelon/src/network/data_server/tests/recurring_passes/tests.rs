//! Wendelon ADR 0202: the passes of the migration sweeper act on what the applied state says.
//! They read only the parts they use; a part left out would make a pass do nothing, in silence.
use super::*;
use crate::consensus::{MigratedRangeTombstone, MigrationLedgerEntry, MigrationState};
use crate::node::{NodeBootstrapConfig, WendelonNode};
use crate::schema::{MIN_RETENTION_WINDOW_MS, RetentionWindowMillis, TableRetentionPolicy};

/// One node whose background tasks are stopped, so that each pass runs when it is called.
async fn still_node(tag: &str) -> (crate::test_support::TestDir, WendelonNode) {
	let dir = bootstrap_tempdir(tag);
	let node = WendelonNode::bootstrap_single_node(NodeBootstrapConfig::dev(
		52,
		dir.to_path_buf(),
		"127.0.0.1:0".into(),
	))
	.await
	.unwrap();
	node.handles.abort();
	(dir, node)
}

#[tokio::test]
async fn only_this_nodes_unfinished_migrations_are_pending() {
	let (_dir, node) = still_node("recurring-migrations").await;
	let other = NodeId {
		id: node.local_node.id + 1,
		_reserved: 0,
	};
	let entry = |migration_id, to_epoch, logical_owner, state| MigrationLedgerEntry {
		migration_id,
		range_start: migration_id,
		range_end: migration_id,
		from_epoch: 1,
		to_epoch,
		logical_owner,
		upstream_migration_id: None,
		source_replicas: vec![other],
		migration_hlc_floor: hlc(1, 0, 0),
		state,
		completed_at_hlc: None,
		completed_by: None,
	};
	node.state_machine
		.edit_state_for_test(|state| {
			for entry in [
				entry(1, 3, node.local_node, MigrationState::Pending),
				entry(2, 2, node.local_node, MigrationState::Pending),
				entry(3, 2, node.local_node, MigrationState::Completed),
				entry(4, 2, other, MigrationState::Pending),
			] {
				state.migrations.insert(entry.migration_id, entry);
			}
		})
		.await;
	let pending = node.data_server.pending_owned_migrations().await;
	assert_eq!(
		pending.iter().map(|e| e.migration_id).collect::<Vec<_>>(),
		[2, 1],
		"its own, unfinished, the older epoch first"
	);
	shutdown_lease_node(node).await;
}

#[tokio::test]
async fn a_migrated_range_is_reclaimed_by_the_tombstone_in_the_applied_state() {
	let (_dir, node) = still_node("recurring-tombstones").await;
	let gone = Identity::new([0x10; 32]);
	node.slab
		.append_durable(tenant(), gone, hlc(10, 0, 0), b"moved away")
		.await
		.unwrap();
	node.slab.force_seal_active_for_test().await;
	let without = node
		.data_server
		.reclaim_tombstoned_ranges_once(1)
		.await
		.unwrap();
	assert_eq!(without.compacted_slabs, 0, "nothing was migrated");
	assert!(node.slab.lookup(tenant(), gone).unwrap().is_some());

	let position = crate::schema::Locality::from(gone).get();
	node.state_machine
		.edit_state_for_test(|state| {
			state.tombstones.push(MigratedRangeTombstone {
				migration_id: 1,
				range_start: position,
				range_end: position,
				to_epoch: 2,
				completed_by: node.local_node,
				completed_at_hlc: hlc(1, 0, 0),
				migration_hlc_floor: hlc(0, 0, 0),
			});
		})
		.await;
	let report = node
		.data_server
		.reclaim_tombstoned_ranges_once(1)
		.await
		.unwrap();
	assert_eq!(report.compacted_slabs, 1);
	assert!(node.slab.lookup(tenant(), gone).unwrap().is_none());
	shutdown_lease_node(node).await;
}

/// Two tables with rows of the same age in one slab, and a window for one of them. One pass shows
/// both: a slab that a pass found nothing in is left alone for a while, so a second would not.
#[tokio::test]
async fn a_tables_retention_window_in_the_applied_state_prunes_its_rows() {
	let (_dir, node) = still_node("recurring-retention").await;
	let windowed = append_only_table_descriptor();
	let kept = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x48; 16]),
		windowed.schema_generation,
		"analytics",
		"kept_events",
		&typed_table_schema(),
		windowed.row_identity_policy.clone(),
		windowed.locality_policy.clone(),
		windowed.record_layout_policy.clone(),
		windowed.evolution_policy,
	)
	.unwrap();
	let old = hlc(30, 0, 1);
	let pruned = append_append_only_rows_for_query(&node.slab, &windowed, vec![1, 2], old).await;
	let stay = append_append_only_rows_for_query(&node.slab, &kept, vec![3, 4], old).await;
	node.slab.force_seal_active_for_test().await;
	let window = RetentionWindowMillis::try_new(MIN_RETENTION_WINDOW_MS).unwrap();
	node.state_machine
		.edit_state_for_test(|state| {
			for descriptor in [&windowed, &kept] {
				state
					.table_schemas
					.upsert(tenant(), descriptor.clone())
					.unwrap();
			}
			state
				.table_lifecycle
				.set_next_generation(
					tenant(),
					windowed.table_object_id,
					crate::schema::PolicyGeneration::ZERO,
					TableRetentionPolicy::FixedWindow(window),
					hlc(1, 0, 0),
				)
				.unwrap();
		})
		.await;
	let report = node
		.data_server
		.reclaim_mvcc_retention_once(1)
		.await
		.unwrap();
	assert_eq!(report.pruned_versions, 2);
	for (key, there) in pruned
		.iter()
		.map(|key| (key, false))
		.chain(stay.iter().map(|key| (key, true)))
	{
		let found = node.slab.lookup(tenant(), *key).unwrap().is_some();
		assert_eq!(found, there, "{key:?}");
	}
	shutdown_lease_node(node).await;
}
