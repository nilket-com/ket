//! ADR 0699 S3c: coordinator unit controls.

use super::*;
use crate::consensus::decisions::tests as fixture;
use crate::integration::compute::SchemaGeneration;
use crate::network::data_server::child_writes::child_versions;
use crate::schema::{
	MultiRowLayoutDescriptor, PrimaryKeyDescriptor, RecordLayoutPolicy, RowIdentityPolicy,
	SchemaEvolutionPolicy, TableSpreadLocalityDescriptor,
};
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

const TENANT: TenantId = TenantId(7);

fn descriptor(spread: bool) -> TableSchemaDescriptor {
	let (locality, layout) = if spread {
		(
			crate::schema::LocalityPolicy::IdentityProjection,
			RecordLayoutPolicy::SingleRow,
		)
	} else {
		(
			crate::schema::LocalityPolicy::TableSpreadProjection(TableSpreadLocalityDescriptor {
				spread_factor: 1,
				prefix_bits: 16,
			}),
			RecordLayoutPolicy::MultiRow(MultiRowLayoutDescriptor::new(4, 8, 1024 * 1024).unwrap()),
		)
	};
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([5; 16]),
		SchemaGeneration::new(1).get(),
		"analytics",
		"events",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		locality,
		layout,
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

fn batch(descriptor: &TableSchemaDescriptor, ids: impl Iterator<Item = i64>) -> RecordBatch {
	let ids: Vec<i64> = ids.collect();
	let values: Vec<String> = ids.iter().map(|id| format!("v{id}")).collect();
	RecordBatch::try_new(
		Arc::new(descriptor.arrow_schema().unwrap()),
		vec![
			Arc::new(Int64Array::from(ids)),
			Arc::new(StringArray::from(values)),
		],
	)
	.unwrap()
}

fn key(descriptor: &TableSchemaDescriptor) -> ParentKey {
	ParentKey {
		tenant: TENANT,
		namespace: ParentNamespace::Table(descriptor.table_object_id),
		client_uuid: fixture::uuid_v7(fixture::T0, 3),
		sequence_no: 1,
	}
}

const HLC: HybridTimestamp = HybridTimestamp {
	physical_ms: 1_800_000_000_000,
	logical: 0,
	node_id: 1,
};

fn positions(descriptor: &TableSchemaDescriptor, batch: &RecordBatch) -> Vec<u64> {
	let meta = child_request_meta(
		&key(descriptor),
		descriptor.table_object_id,
		descriptor.schema_generation,
		batch.num_rows(),
		HLC,
	)
	.unwrap();
	let admission = validate_table_write_request_batch(
		&meta,
		batch,
		descriptor,
		super::super::child_writes::writer_of(HLC),
		HLC,
	)
	.unwrap();
	admission
		.localities
		.iter()
		.map(|locality| row_position(descriptor, *locality).unwrap())
		.collect()
}

#[test]
fn a_rows_position_is_where_storage_places_its_record() {
	for spread in [false, true] {
		let descriptor = descriptor(spread);
		for id in 0..40 {
			let one = batch(&descriptor, std::iter::once(id));
			let meta = child_request_meta(
				&key(&descriptor),
				descriptor.table_object_id,
				descriptor.schema_generation,
				1,
				HLC,
			)
			.unwrap();
			let admission = validate_table_write_request_batch(
				&meta,
				&one,
				&descriptor,
				super::super::child_writes::writer_of(HLC),
				HLC,
			)
			.unwrap();
			let bifurcated =
				bifurcate_table_write_with_admission_and_row_group_encoding_and_chunk_layout_config(
					&meta,
					&one,
					&descriptor,
					&admission,
					HLC,
					&Default::default(),
					&Default::default(),
					&Default::default(),
				)
				.unwrap();
			assert_eq!(
				positions(&descriptor, &one),
				vec![super::super::child_writes::record_position(
					&bifurcated.children[0]
				)],
				"spread {spread} id {id}"
			);
		}
	}
}

#[test]
fn the_request_digest_ignores_order_and_time_but_not_content() {
	let descriptor = descriptor(true);
	let manifest_of = |ids: Vec<i64>, hlc: HybridTimestamp, value: &str| {
		let values: Vec<String> = ids.iter().map(|_| value.to_owned()).collect();
		let batch = RecordBatch::try_new(
			Arc::new(descriptor.arrow_schema().unwrap()),
			vec![
				Arc::new(Int64Array::from(ids.clone())),
				Arc::new(StringArray::from(values)),
			],
		)
		.unwrap();
		let meta = child_request_meta(
			&key(&descriptor),
			descriptor.table_object_id,
			descriptor.schema_generation,
			batch.num_rows(),
			hlc,
		)
		.unwrap();
		let (_, manifest) = child_versions(&meta, &batch, &descriptor, hlc).unwrap();
		request_digest(TENANT, &descriptor, &manifest)
	};
	let later = HybridTimestamp {
		physical_ms: HLC.physical_ms + 9,
		..HLC
	};
	let base = manifest_of(vec![1, 2, 3], HLC, "a");
	assert_eq!(base, manifest_of(vec![3, 1, 2], HLC, "a"));
	assert_eq!(base, manifest_of(vec![1, 2, 3], later, "a"));
	assert_ne!(base, manifest_of(vec![1, 2, 3], HLC, "b"));
	assert_ne!(base, manifest_of(vec![1, 2], HLC, "a"));
}

fn table_state(descriptor: &TableSchemaDescriptor) -> SmState {
	let mut state = fixture::base(3);
	fixture::grant_all(&mut state);
	state
		.table_schemas
		.upsert(TENANT, descriptor.clone())
		.unwrap();
	state
}

#[test]
fn a_non_holder_of_the_first_row_redirects_to_that_holder() {
	let descriptor = descriptor(false);
	let state = table_state(&descriptor);
	let rows = batch(&descriptor, 0..4);
	let positions = positions(&descriptor, &rows);
	let lineages = state.decisions.as_ref().unwrap().lineages();
	let holder = lineages
		.range(..=positions[0])
		.next_back()
		.unwrap()
		.1
		.holder;
	let stranger = fixture::signer(holder.id % 3 + 1);
	let result = build_claim(
		&state,
		stranger,
		key(&descriptor),
		[1; 32],
		&descriptor,
		&rows,
		&positions,
		HLC,
	);
	assert!(matches!(result, Err(ClaimStop::Settled(Settled::Redirect(node))) if node == holder));
}

#[test]
fn a_built_claim_is_one_the_reducer_reserves_and_its_rows_reassemble() {
	let descriptor = descriptor(true);
	let mut state = table_state(&descriptor);
	let rows = batch(&descriptor, 0..60);
	let positions = positions(&descriptor, &rows);
	let lineages = state.decisions.as_ref().unwrap().lineages();
	let first = lineages.range(..=positions[0]).next_back().unwrap().1;
	let local = Signer {
		node: first.holder.id,
		incarnation: first.incarnation,
	};
	let key = key(&descriptor);
	let built = build_claim(
		&state,
		local,
		key,
		[1; 32],
		&descriptor,
		&rows,
		&positions,
		HybridTimestamp {
			physical_ms: fixture::T0,
			logical: 0,
			node_id: local.node,
		},
	)
	.ok()
	.unwrap();
	let claim = built.clone();
	let child_rows = rows_of_claim(&claim, &positions).unwrap();
	assert!(
		claim.children.len() > 1,
		"60 spread rows cross several segments"
	);
	assert_eq!(
		child_rows.iter().map(Vec::len).sum::<usize>(),
		60,
		"every row in exactly one child"
	);
	assert!(child_rows[usize::from(claim.coordinator)].contains(&0));
	assert_eq!(claim.children[usize::from(claim.coordinator)].holder, local);
	assert!(
		child_rows
			.iter()
			.zip(&claim.children)
			.all(|(rows, child)| rows.len() == child.rows as usize),
		"each child's rows are the ones it claims"
	);
	// The reducer's own checks accept it: placement, lineages, plans, content.
	let result = fixture::decide(
		&mut state,
		crate::consensus::decisions::DecisionCommand::Reserve {
			claim: fixture::sign_for_test(claim, local),
			stamp_ms: fixture::T0,
		},
	);
	assert!(
		matches!(result, DecisionResult::Reserved { .. }),
		"{result:?}"
	);
}

/// The bound is the reducer's own: a claim at it fits, and one byte more does not.
#[test]
fn a_claim_fits_up_to_the_bound_at_which_reserve_refuses_it() {
	let most = crate::consensus::decisions::MAX_CLAIM_BYTES as usize;
	let signer = Signer {
		node: 1,
		incarnation: crate::storage::index::StoreIncarnation::from_raw(1),
	};
	let sized = |rows: usize, first_row_position: u64| Claim {
		read_cut: None,
		key: key(&descriptor(true)),
		request_digest: [1; 32],
		commit_hlc: HybridTimestamp {
			physical_ms: fixture::T0,
			logical: 0,
			node_id: 1,
		},
		coordinator: 0,
		first_row_position,
		children: vec![ChildClaim {
			buckets: Default::default(),
			range_start: 0,
			range_end: 1,
			lineage: LineageRef {
				range_start: 0,
				generation: 1,
			},
			holder: signer,
			plan: vec![signer; rows],
			rows: 1,
			content: [0; 32],
		}],
		operation: crate::consensus::decisions::Operation::Write,
	};
	let bytes = |claim: &Claim| postcard::to_stdvec(claim).unwrap().len();
	// A position's varint takes 1 to 10 bytes and closes what whole plan members leave.
	let member = bytes(&sized(20_001, 0)) - bytes(&sized(20_000, 0));
	let members = 20_000 + (most - bytes(&sized(20_000, 0))) / member;
	let exact = |size: usize| {
		(0..10)
			.map(|sevens| sized(members, (1u64 << (7 * sevens)) - 1 + u64::from(sevens > 0)))
			.find(|claim| bytes(claim) == size)
			.unwrap_or_else(|| panic!("no claim of {size} bytes"))
	};
	assert!(super::claim_fits(&exact(most)));
	assert!(!super::claim_fits(&exact(most + 1)));
}

/// ADR 0729: a redirect is for the request's own range. A holder with several
/// ranges is hinted for the one whose lease is live and not for the one whose
/// lease lapsed or is gone; a lease of another holder over the range, or of
/// another epoch, routes nowhere.
#[test]
fn a_redirect_follows_the_lease_of_the_requests_own_range_not_the_holders_others() {
	let mut state = fixture::base(3);
	fixture::grant_all(&mut state);
	// Two ranges of one holder.
	let universe = fixture::universe();
	let holder = universe[0].0;
	let ranges: Vec<(u64, u64)> = universe
		.iter()
		.filter(|(id, _)| *id == holder)
		.map(|(_, range)| *range)
		.take(2)
		.collect();
	let (target, other) = (ranges[0], ranges[1]);
	let node = |id: u32| NodeId { id, _reserved: 0 };
	// The fixture's leases run from 0 to 1_000.
	let live = 1_000 + crate::consensus::decisions::TAKEOVER_GRACE_MS;
	for position in [target.0, target.1, other.0, other.1] {
		assert_eq!(
			route_to_range_holder(&state, position, live),
			Some(node(holder))
		);
		assert_eq!(
			route_to_range_holder(&state, position, live + 1),
			None,
			"lapsed"
		);
	}
	// The other range renewed, the target not: only the other is routed.
	let mut renewed = state.leases[&other.0];
	renewed.lease_expiry.physical_ms = 50_000;
	state.leases.insert(other.0, renewed);
	assert_eq!(route_to_range_holder(&state, target.0, 10_000), None);
	assert_eq!(
		route_to_range_holder(&state, other.0, 10_000),
		Some(node(holder))
	);
	// No lease on record for the target at all.
	state.leases.remove(&target.0);
	assert_eq!(route_to_range_holder(&state, target.0, 0), None);
	assert_eq!(
		route_to_range_holder(&state, other.1, 10_000),
		Some(node(holder))
	);
	// A lease over the target by someone else, or of another epoch.
	let mut foreign = renewed;
	foreign.range_start = target.0;
	foreign.range_end = target.1;
	foreign.holder = node(if holder == 1 { 2 } else { 1 });
	state.leases.insert(target.0, foreign);
	assert_eq!(route_to_range_holder(&state, target.0, 10_000), None);
	let mut stale_epoch = foreign;
	stale_epoch.holder = node(holder);
	stale_epoch.epoch += 1;
	state.leases.insert(target.0, stale_epoch);
	assert_eq!(route_to_range_holder(&state, target.0, 10_000), None);
	// A position no lineage covers.
	let mut uncovered = fixture::base(3);
	assert_eq!(route_to_range_holder(&uncovered, target.0, 0), None);
	uncovered.decisions = None;
	assert_eq!(route_to_range_holder(&uncovered, target.0, 0), None);
}

/// ADR 0729: a Reserved parent is routed to its recorded coordinator only while
/// that coordinator's recorded lineage is open and leased. Once the lineage
/// has closed, no node is hinted: not the old coordinator, and not the new
/// holder, which can only resolve the parent, never drive it.
#[test]
fn a_reserved_parent_is_not_routed_to_a_coordinator_whose_lineage_closed() {
	let (mut state, claim, _rsv) = fixture::reserved_parent(1);
	let child = claim.children[usize::from(claim.coordinator)].clone();
	let start = child.lineage.range_start;
	let end = state.decisions.as_ref().unwrap().lineages()[&start].range_end;
	let node = |id: u32| NodeId { id, _reserved: 0 };
	// Open and leased (the fixture's leases run to 1_000).
	assert_eq!(
		route_to_recorded_coordinator(&state, child.lineage, child.holder, 500),
		Some(node(child.holder.node))
	);
	// Open, its lease lapsed: nobody.
	assert_eq!(
		route_to_recorded_coordinator(&state, child.lineage, child.holder, 1_000_000),
		None
	);
	// Closed by the holder's regrant after a gap: the same node holds the range
	// at a new generation with a live lease, and the recorded lineage is closed.
	let regrant = fixture::grant_request(
		&state,
		fixture::lease(child.holder.node, (start, end), 2_000, 9_000),
	);
	fixture::apply_next(&mut state, regrant);
	let current = state.decisions.as_ref().unwrap().lineages()[&start];
	assert_ne!(current.generation, child.lineage.generation);
	assert_eq!(
		route_to_range_holder(&state, start, 5_000),
		Some(node(child.holder.node)),
		"a fresh request for the range is routed"
	);
	assert_eq!(
		route_to_recorded_coordinator(&state, child.lineage, child.holder, 5_000),
		None,
		"the Reserved parent is not"
	);
}

/// Wendelon ADR 0119 D7: the client's ParentDecisions route for an append-only
/// write's row 0 is exactly the position the coordinator places that row at
/// (the masked partition the authority is chosen at), for many operations, so a
/// correct preview reaches the replica set of the holder the server picks.
#[test]
fn the_client_route_of_an_append_only_write_is_its_coordinators_row_zero_position() {
	let descriptor = crate::schema::TableSchemaDescriptor::new_with_layout(
		crate::schema::TableObjectId::new([0xA0; 16]),
		1,
		"analytics",
		"events_append",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		crate::schema::RowIdentityPolicy::AppendOnly,
		crate::schema::LocalityPolicy::default_table_spread(),
		crate::schema::RecordLayoutPolicy::MultiRow(
			crate::schema::MultiRowLayoutDescriptor::default(),
		),
		crate::schema::SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap();
	let batch = RecordBatch::try_new(
		Arc::new(descriptor.arrow_schema().unwrap()),
		vec![
			Arc::new(Int64Array::from(vec![1, 1])),
			Arc::new(StringArray::from(vec!["same", "same"])),
		],
	)
	.unwrap();
	let hlc = crate::schema::HybridTimestamp {
		physical_ms: fixture::T0,
		logical: 0,
		node_id: 1,
	};
	for sequence in 0..64u64 {
		let key = crate::consensus::decisions::ParentKey {
			tenant: crate::schema::TenantId::ZERO,
			namespace: crate::consensus::decisions::ParentNamespace::Table(
				descriptor.table_object_id,
			),
			client_uuid: fixture::uuid_v7(fixture::T0, sequence as u8),
			sequence_no: sequence,
		};
		let meta = child_request_meta(
			&key,
			descriptor.table_object_id,
			descriptor.schema_generation,
			batch.num_rows(),
			hlc,
		)
		.unwrap();
		let ordinals = [0u32, 1];
		let admission = crate::network::data_server::child_writes::keyed_admission(
			&meta,
			&batch,
			&descriptor,
			hlc,
			crate::network::data_server::child_writes::RowKeys::Ordinals(&ordinals),
		)
		.unwrap();
		let coordinator = row_position(&descriptor, admission.localities[0]).unwrap();
		let client =
			crate::client::core::parent_decisions_append_only_route(&meta, &descriptor).unwrap();
		assert_eq!(client.get(), coordinator, "operation {sequence}");
	}
}

#[path = "claim_split/tests.rs"]
mod claim_split;

#[test]
fn first_claim_checks_minimum_and_width_before_building_any_child() {
	use crate::network::update_fence::WriteRefusal;
	let descriptor = descriptor(false);
	let rows = batch(&descriptor, 0..4);
	let positions = positions(&descriptor, &rows);
	let mut state = table_state(&descriptor);
	let first = state
		.decisions
		.as_ref()
		.unwrap()
		.lineages()
		.range(..=positions[0])
		.next_back()
		.unwrap()
		.1;
	let local = fixture::signer(first.holder.id);
	let build = |state: &SmState| {
		build_claim(
			state,
			local,
			key(&descriptor),
			[1; 32],
			&descriptor,
			&rows,
			&positions,
			HLC,
		)
	};
	state.tenants.get_mut(&TENANT).unwrap().replication_factor = 1;
	let full = build(&state).ok().unwrap();
	assert!(full.children.iter().all(|child| child.plan.len() == 3));
	state.tenants.get_mut(&TENANT).unwrap().replication_factor = 4;
	assert!(matches!(
		build(&state),
		Err(ClaimStop::Settled(Settled::KnownNotCommitted(Some(
			WriteRefusal::BelowRequestedReplication
		))))
	));
	state.tenants.get_mut(&TENANT).unwrap().replication_factor = 3;
	let slots = (1..=17).collect::<Vec<u32>>();
	state.last_membership = fixture::formed_membership(&slots);
	let config = state.epoch_history.last_entry().unwrap().into_mut();
	for id in 4..=17 {
		let mut peer = config.peers[&1].clone();
		peer.node_id.id = id;
		config.peers.insert(id, peer);
	}
	assert!(matches!(
		build(&state),
		Err(ClaimStop::Settled(Settled::KnownNotCommitted(Some(
			WriteRefusal::PlacementBound
		))))
	));
}
