//! DC-351: the first large write has no installed BaseMeta row to decode.
//! No warm-up, retries, installed base, or reduced replication can hide that path.
use super::*;
use crate::schema::{Identity, table_row_identities};
use crate::storage::index::parent_intents::ParentIntentState;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

async fn assert_genesis(node: &WendelonNode) {
	assert!(
		node.state_machine
			.read_state(|state| {
				let generations = state.decisions.as_ref().unwrap().generations();
				generations.current_gid() == 0 && generations.pending.is_none()
			})
			.await,
		"DC351_LIVE_CONSENSUS_GENESIS node={}",
		node.local_node.id
	);
	let index = node.slab.persistent_index().unwrap();
	assert_eq!(
		index.dc351_metadata_presence_for_test().await.unwrap(),
		(true, false),
		"DC351_LIVE_METADATA_PREMISE node={}",
		node.local_node.id
	);
	assert_eq!(
		index.base_meta().await.unwrap().active_gid,
		0,
		"DC351_LIVE_GENESIS"
	);
	assert!(
		!index.pending_base_work().await.unwrap(),
		"DC351_LIVE_NO_RECLAIM"
	);
}

/// One real ParentDecisions write, RF=3, through the ordinary primary. The
/// retired path exceeded the admission deadline computing empty projections.
#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore = "DC-351 live 65,536-row, three-node first-write regression"]
async fn dc351_large_first_write_commits_at_genesis_on_three_nodes() {
	const ROWS: usize = 65_536;
	let mut cluster = Cluster::start_with(|_, cfg| {
		cfg.parent_decisions_retention_window = Duration::from_secs(604_800);
		None
	})
	.await;
	for node in &cluster.nodes {
		node.data_server.pause_generations_for_test(true);
	}
	let descriptor = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x74; 16]),
		1,
		"analytics",
		"dc351_genesis",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::TableSpreadProjection(
			crate::schema::TableSpreadLocalityDescriptor {
				spread_factor: 1,
				prefix_bits: 16,
			},
		),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap();
	let leader =
		setup_leadership::create_table(&cluster, &descriptor, tokio::time::Instant::now() + BOUND)
			.await;
	for node in &cluster.nodes {
		assert_eq!(cluster.configs[&node.local_node.id].rf, 3, "DC351_LIVE_RF3");
		assert_genesis(node).await;
	}
	let ids: Vec<i64> = (1..=ROWS as i64).collect();
	let batch = rows(&descriptor, &ids);
	let expected: BTreeSet<[u8; 32]> = table_row_identities(TenantId::ZERO, &descriptor, &batch)
		.unwrap()
		.into_iter()
		.map(|id| *id.as_bytes())
		.collect();
	assert_eq!(expected.len(), ROWS, "DC351_LIVE_UNIQUE_INPUT");
	let mut meta = write_meta(&descriptor, ROWS, uuid_v7());
	meta.parent_write_id.idempotency_ttl_ms = 120_000;
	let key = key_of(&descriptor, &meta);
	let primary = cluster
		.node(leader)
		.data_server
		.primary_for_test(TenantId::ZERO, &descriptor, &batch)
		.await
		.unwrap();
	let start = Instant::now();
	let response = tokio::time::timeout(
		Duration::from_secs(125),
		cluster.node(primary).data_server.coordinate_until_for_test(
			meta,
			batch,
			start + Duration::from_secs(120),
		),
	)
	.await
	.expect("DC351_LIVE_WRITE_BOUNDED");
	assert_committed(&response, "DC351_LIVE_FIRST_ATTEMPT");
	// Inspect the local intent and slab at every member, not a routed read
	// that could return another member's data. Waiting observes finalization;
	// it never retries the client write.
	for id in NODES {
		let node = cluster.node(id);
		let index = node.slab.persistent_index().unwrap();
		let deadline = Instant::now() + BOUND;
		let intents = loop {
			let body = node
				.state_machine
				.read_state(move |state| {
					state
						.decisions
						.as_ref()?
						.bodies()
						.values()
						.find(|body| body.claim.key == key)
						.cloned()
				})
				.await;
			let mut intents = Vec::new();
			if let Some(body) = body {
				assert!(
					matches!(body.status, ParentStatus::Accepted { .. }),
					"DC351_LIVE_ACCEPTED node={id}"
				);
				for ordinal in 0..body.claim.children.len() as u16 {
					if let Some(intent) = index.parent_intent(body.rsv, ordinal).await.unwrap() {
						intents.push(intent);
					}
				}
				if !intents.is_empty()
					&& intents.len() == body.claim.children.len()
					&& intents
						.iter()
						.all(|i| i.state == ParentIntentState::Complete)
				{
					break intents;
				}
			}
			assert!(Instant::now() < deadline, "DC351_LIVE_FINALIZED node={id}");
			tokio::time::sleep(Duration::from_millis(20)).await;
		};
		let mut actual = BTreeSet::new();
		let mut copies = 0;
		for intent in intents {
			for version in intent.manifest {
				assert_eq!(
					version.table, descriptor.table_object_id,
					"DC351_LIVE_TABLE"
				);
				assert!(
					actual.insert(version.key_identity),
					"DC351_LIVE_DUPLICATE node={id}"
				);
				assert!(
					!node
						.slab
						.version_locations(
							intent.tenant,
							Identity::new(version.key_identity),
							version.hlc
						)
						.unwrap()
						.is_empty(),
					"DC351_LIVE_PHYSICAL_VERSION node={id}"
				);
				copies += 1;
			}
		}
		assert_eq!(actual, expected, "DC351_LIVE_EXACT_ROWS node={id}");
		assert_eq!(copies, ROWS, "DC351_LIVE_COPIES node={id}");
		assert_genesis(node).await;
		eprintln!("DC351_LIVE node={id} rows={copies} gid=0 metadata_present=0 attempts=1");
	}
	for id in NODES {
		assert!(cluster.close(id).await, "DC351_LIVE_CLEAN_CLOSE node={id}");
	}
	eprintln!(
		"DC351_LIVE_PASS nodes=3 rows={ROWS} attempts=1 elapsed_ms={}",
		start.elapsed().as_millis()
	);
}
