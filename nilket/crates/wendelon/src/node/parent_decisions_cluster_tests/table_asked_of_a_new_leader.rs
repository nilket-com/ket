//! DC-405: what the Control leader answers from its applied state. A node that has just become the
//! leader may not have applied all that was committed before it: a table whose CREATE was answered
//! is then missing from its state, and "not found" would be wrong. The same holds for a type, a
//! tenant and a revoked key, and for a DROP that is refused before it is proposed.
//!
//! Staged, not timed: the next leader's apply of a CREATE is held, and so of all that follows it.
use super::schema_unservable::apply_directly;
use super::silent_coordinator::client_at;
use super::table_just_made::unmade_table;
use super::*;
use crate::integration::compute::{
	DropOperationId, LOGICAL_TYPE_INTERNAL_NAMESPACE, LogicalTypeDefinitionCreate,
	LogicalTypePhysical, TableSchemaDropFields, TableSchemaDropRequest,
	encode_logical_type_definition_create,
};
use crate::network::control_server::{
	RevocationAdminRequestWire, RevocationAdminResponseWire, TableSchemaDropResponseWire,
	TenantAdminRequestWire, TenantAdminResponseWire,
};
use crate::network::core::{HRFT_MAGIC, HrftFrame};
use crate::network::server::{HrftService, RequestContext};
use crate::network::tls::{ActorIdentity, ActorRole, ActorTrustDomain};
use crate::schema::{FrameHeader, MsgType};

/// How long the new leader's apply stays held after it was asked.
const HELD: std::time::Duration = std::time::Duration::from_secs(1);

/// Makes `next` the leader that every node follows.
async fn elect(cluster: &Cluster, next: u32) {
	let raft = &cluster.node(next).raft;
	let instance = raft.metrics().borrow().id;
	let _others_do_not_stand = setup_leadership::guard_members(cluster, Some(next))
		.await
		.unwrap();
	tokio::time::timeout(BOUND, async {
		loop {
			let follow = |node: &u32| {
				cluster.node(*node).raft.metrics().borrow().current_leader == Some(instance)
			};
			if NODES.iter().all(follow) {
				return;
			}
			raft.trigger().elect().await.unwrap();
			tokio::time::sleep(std::time::Duration::from_secs(1)).await;
		}
	})
	.await
	.expect("the node becomes the leader");
}

/// A cluster whose table is made and answered, and whose leader is a node that has not applied
/// it yet, with the hold of that node's apply and the table.
async fn led_by_a_node_that_is_behind() -> (
	Cluster,
	u32,
	crate::consensus::raft_storage::LeaseApplyHold,
	TableSchemaDescriptor,
) {
	led_by_a_node_that_is_behind_on(async |_, _| {}).await
}

/// The same, with what `also` does through the old leader after the CREATE.
async fn led_by_a_node_that_is_behind_on(
	also: impl AsyncFnOnce(&Cluster, u32),
) -> (
	Cluster,
	u32,
	crate::consensus::raft_storage::LeaseApplyHold,
	TableSchemaDescriptor,
) {
	let (cluster, leader, first) = ready().await;
	let made = unmade_table(&first);
	let next = NODES.into_iter().find(|node| *node != leader).unwrap();
	let state_machine = cluster.node(next).state_machine.clone();
	let hold = state_machine.hold_next_schema_update_apply_for_test();
	apply_directly(&cluster, schema_update(&made), "the CREATE").await;
	tokio::time::timeout(BOUND, hold.entered.notified())
		.await
		.expect("the next leader's apply is held");
	also(&cluster, leader).await;
	elect(&cluster, next).await;
	let table = (made.table_object_id, made.schema_generation);
	let known = state_machine
		.read_state(move |state| {
			state
				.table_schemas
				.get(TenantId::ZERO, table.0, table.1)
				.is_some()
		})
		.await;
	assert!(!known, "premise: the leader does not know the table yet");
	(cluster, next, hold, made)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_that_was_made_is_found_at_a_new_leader_that_is_behind() {
	let (cluster, next, hold, made) = led_by_a_node_that_is_behind().await;
	let (client, _) = client_at(&cluster, next);
	let asked = tokio::spawn(async move {
		client
			.get_table_schema_descriptor(TenantId::ZERO, "analytics", "just_made")
			.await
	});
	tokio::time::sleep(HELD).await;
	hold.release.notify_one();
	let found = tokio::time::timeout(BOUND, asked).await.unwrap().unwrap();
	assert_eq!(found.unwrap(), Some(made), "the table that was made");
	write_deadline::shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_that_was_made_is_listed_by_a_new_leader_that_is_behind() {
	let (cluster, next, hold, made) = led_by_a_node_that_is_behind().await;
	let (client, _) = client_at(&cluster, next);
	let asked =
		tokio::spawn(async move { client.list_table_schema_descriptors(TenantId::ZERO).await });
	tokio::time::sleep(HELD).await;
	hold.release.notify_one();
	let listed = tokio::time::timeout(BOUND, asked).await.unwrap().unwrap();
	assert!(listed.unwrap().contains(&made), "the table that was made");
	write_deadline::shut_down(cluster).await;
}

/// The control: a table that nobody made is not found, soon, by a leader that is not behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_that_nobody_made_is_not_found_soon() {
	let (cluster, leader, _) = ready().await;
	let (client, _) = client_at(&cluster, leader);
	let found = tokio::time::timeout(
		std::time::Duration::from_secs(5),
		client.get_table_schema_descriptor(TenantId::ZERO, "analytics", "just_made"),
	)
	.await
	.expect("an answer soon");
	assert_eq!(found.unwrap(), None);
	write_deadline::shut_down(cluster).await;
}

/// One request to `node`'s router, as an operator, and its answer.
async fn ask<Q: serde::Serialize, R: serde::de::DeserializeOwned>(
	router: Arc<dyn HrftService>,
	kind: MsgType,
	request: &Q,
) -> R {
	let meta = crate::network::wire::encode(request).unwrap();
	let frame = HrftFrame {
		header: FrameHeader {
			magic: HRFT_MAGIC,
			version: 1,
			msg_type: kind.0,
			flags: 0,
			stream_id: 405,
			meta_len: meta.len() as u32,
			arrow_len: 0,
			trailing_len: 0,
		},
		meta: crate::network::pool::PooledBuf::orphan(meta),
		arrow_payload: None,
		trailing: None,
	};
	let actor = ActorIdentity::new(
		ActorRole::Operator,
		None,
		None,
		Vec::new(),
		b"dc405".to_vec(),
	)
	.unwrap();
	let context = RequestContext {
		remote: Some(crate::schema::NodeId {
			id: 99,
			_reserved: 0,
		}),
		actor,
	};
	let answer = router
		.handle_frame(context, frame)
		.await
		.unwrap()
		.expect("an answer");
	crate::network::wire::decode(&answer.meta).unwrap()
}

/// What `node`, asked while its apply is held, answers once it is released.
async fn asked_while_behind<Q, R>(
	cluster: &Cluster,
	node: u32,
	hold: &crate::consensus::raft_storage::LeaseApplyHold,
	kind: MsgType,
	request: Q,
) -> R
where
	Q: serde::Serialize + Send + Sync + 'static,
	R: serde::de::DeserializeOwned + Send + 'static,
{
	let router: Arc<dyn HrftService> = cluster.node(node).router.clone();
	let asked = tokio::spawn(async move { ask(router, kind, &request).await });
	tokio::time::sleep(HELD).await;
	hold.release.notify_one();
	tokio::time::timeout(BOUND, asked).await.unwrap().unwrap()
}

const TENANT: TenantId = TenantId::new(405);

/// Tenant 405, created through the old leader's own route and answered.
async fn create_tenant(cluster: &Cluster, leader: u32) {
	let request = TenantAdminRequestWire::Create {
		target_tenant_id: TENANT,
		quota_bytes: 1 << 20,
		replication_factor: 3,
	};
	let router: Arc<dyn HrftService> = cluster.node(leader).router.clone();
	let made: TenantAdminResponseWire = ask(router, MsgType::TENANT_ADMIN_REQ, &request).await;
	assert!(made.accepted, "premise: the tenant is made: {made:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tenant_that_was_made_is_found_at_a_new_leader_that_is_behind() {
	let (cluster, next, hold, _) = led_by_a_node_that_is_behind_on(create_tenant).await;
	let request = TenantAdminRequestWire::Get {
		target_tenant_id: TENANT,
	};
	let answer: TenantAdminResponseWire =
		asked_while_behind(&cluster, next, &hold, MsgType::TENANT_ADMIN_REQ, request).await;
	assert_eq!(
		answer.tenant.as_ref().map(|t| t.tenant_id),
		Some(TENANT),
		"{answer:?}"
	);
	write_deadline::shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_leader_that_is_behind_rotates_the_key_of_a_tenant_that_was_made() {
	let (cluster, next, hold, _) = led_by_a_node_that_is_behind_on(create_tenant).await;
	let request = TenantAdminRequestWire::RotateTenantKek {
		target_tenant_id: TENANT,
	};
	let answer: TenantAdminResponseWire =
		asked_while_behind(&cluster, next, &hold, MsgType::TENANT_ADMIN_REQ, request).await;
	assert!(answer.accepted, "{answer:?}");
	write_deadline::shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_revoked_key_is_listed_by_a_new_leader_that_is_behind() {
	let (cluster, next, hold, _) = led_by_a_node_that_is_behind_on(async |cluster, leader| {
		let request = RevocationAdminRequestWire::Revoke {
			trust_domain: ActorTrustDomain::Ops,
			key_id: b"revoked".to_vec(),
		};
		let router: Arc<dyn HrftService> = cluster.node(leader).router.clone();
		let revoked: RevocationAdminResponseWire =
			ask(router, MsgType::REVOCATION_ADMIN_REQ, &request).await;
		assert!(revoked.accepted, "premise: the key is revoked: {revoked:?}");
	})
	.await;
	let request = RevocationAdminRequestWire::List;
	let answer: RevocationAdminResponseWire = asked_while_behind(
		&cluster,
		next,
		&hold,
		MsgType::REVOCATION_ADMIN_REQ,
		request,
	)
	.await;
	assert!(
		answer
			.entries
			.iter()
			.any(|entry| entry.key_id == b"revoked"),
		"{answer:?}"
	);
	write_deadline::shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_leader_that_is_behind_drops_a_table_that_was_made() {
	let (cluster, next, hold, made) = led_by_a_node_that_is_behind().await;
	let generation = SchemaGeneration::new(made.schema_generation);
	let request = TableSchemaDropRequest::current(TableSchemaDropFields {
		tenant_id: TenantId::ZERO,
		table_object_id: made.table_object_id,
		expected_generation: generation,
		operation_id: DropOperationId {
			tenant_id: TenantId::ZERO,
			table_object_id: made.table_object_id,
			schema_generation: generation,
		},
	});
	let answer: TableSchemaDropResponseWire =
		asked_while_behind(&cluster, next, &hold, MsgType::SCHEMA_DROP_REQ, request).await;
	assert!(answer.accepted, "{answer:?}");
	write_deadline::shut_down(cluster).await;
}

/// Makes the type `CustomerId` before the leader changes; whether a new leader that is behind
/// names it, by its name or in the list.
async fn finds_the_type_that_was_made(listed: bool) -> bool {
	let (cluster, next, hold, _) = led_by_a_node_that_is_behind_on(async |cluster, _| {
		let create = LogicalTypeDefinitionCreate {
			name: "CustomerId".to_string(),
			physical: LogicalTypePhysical::Int64,
			refinement: None,
			unit: None,
		};
		let envelope = SchemaUpdateEnvelope::compute_client_intent(
			TenantId::ZERO,
			SchemaObjectRef {
				kind: SchemaObjectKind::LogicalType,
				namespace: LOGICAL_TYPE_INTERNAL_NAMESPACE.to_string(),
				name: "CustomerId".to_string(),
			},
			SchemaGeneration::ZERO,
			SchemaGeneration::new(1),
			SchemaIntentId::new([0x45; 16]),
			SchemaMutationKind::Create,
			encode_logical_type_definition_create(&create).unwrap(),
		);
		let envelope = encode_schema_update_envelope_v1(&envelope).unwrap();
		apply_directly(cluster, envelope, "the type").await;
	})
	.await;
	let (client, _) = client_at(&cluster, next);
	let asked = tokio::spawn(async move {
		if listed {
			client.list_logical_type_definitions(TenantId::ZERO).await
		} else {
			let one = client.get_logical_type_definition(TenantId::ZERO, "CustomerId");
			one.await.map(Vec::from_iter)
		}
	});
	tokio::time::sleep(HELD).await;
	hold.release.notify_one();
	let types = tokio::time::timeout(BOUND, asked).await.unwrap().unwrap();
	write_deadline::shut_down(cluster).await;
	types.unwrap().iter().any(|one| one.name == "CustomerId")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_type_that_was_made_is_found_at_a_new_leader_that_is_behind() {
	assert!(finds_the_type_that_was_made(false).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_type_that_was_made_is_listed_by_a_new_leader_that_is_behind() {
	assert!(finds_the_type_that_was_made(true).await);
}

/// Cuts `node` off from every other member; a client still reaches it.
fn cut_off(cluster: &Cluster, node: u32) {
	for other in NODES.into_iter().filter(|other| *other != node) {
		cluster
			.network
			.block_bidirectional(node_id(node), node_id(other));
	}
}

/// The leader that the members other than `old` agree on, once it is not `old`.
async fn leader_without(cluster: &Cluster, old: u32) -> u32 {
	tokio::time::timeout(BOUND, async {
		loop {
			let led: Vec<_> = NODES
				.into_iter()
				.filter(|node| *node != old)
				.map(|node| cluster.node(node).raft.metrics().borrow().current_leader)
				.collect();
			let new = NODES.into_iter().find(|node| {
				*node != old && Some(cluster.node(*node).raft.metrics().borrow().id) == led[0]
			});
			if let Some(new) = new
				&& led.iter().all(|one| *one == led[0])
			{
				return new;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("the others elect a leader")
}

/// A leader that was replaced and cannot learn of it still takes itself for the leader. A table
/// made since then is not "not there".
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_table_that_was_made_is_found_though_a_replaced_leader_is_asked_first() {
	let (cluster, old, first) = ready().await;
	let made = unmade_table(&first);
	cut_off(&cluster, old);
	let new = leader_without(&cluster, old).await;
	let applied = cluster
		.node(new)
		.raft
		.client_write(WendelonRequest::SchemaUpdate(schema_update(&made)))
		.await
		.unwrap();
	assert_eq!(applied.data, crate::consensus::WendelonResponse::Success);
	let believes = cluster.node(old).raft.metrics().borrow().clone();
	assert_eq!(
		believes.current_leader,
		Some(believes.id),
		"premise: the replaced leader takes itself for the leader"
	);
	let (client, _) = client_at(&cluster, old);
	let asked = client.get_table_schema_descriptor(TenantId::ZERO, "analytics", "just_made");
	let found = tokio::time::timeout(BOUND, asked).await.unwrap();
	assert_eq!(found.unwrap(), Some(made), "the table that was made");
	for other in NODES.into_iter().filter(|other| *other != old) {
		cluster
			.network
			.heal_bidirectional(node_id(old), node_id(other));
	}
	write_deadline::shut_down(cluster).await;
}

/// While no majority answers, nobody can say that a table is not there: an error, within a bound.
/// The client's next call asks the same leader again: no other node stands for election here.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn without_a_majority_a_missing_table_is_an_error_and_not_an_answer() {
	let (cluster, leader, _) = ready().await;
	let nobody_stands = setup_leadership::guard_members(&cluster, None)
		.await
		.unwrap();
	for node in NODES {
		cut_off(&cluster, node);
	}
	let (client, _) = client_at(&cluster, leader);
	let started = tokio::time::Instant::now();
	let asked = client.get_table_schema_descriptor(TenantId::ZERO, "analytics", "just_made");
	let answer = tokio::time::timeout(std::time::Duration::from_secs(20), asked)
		.await
		.expect("an end within 20 s");
	eprintln!(
		"without a majority: {answer:?} after {:?}",
		started.elapsed()
	);
	assert!(answer.is_err(), "{answer:?}");
	heal(&cluster);
	let again = client.get_table_schema_descriptor(TenantId::ZERO, "analytics", "just_made");
	let answer = tokio::time::timeout(BOUND, again).await.unwrap();
	assert_eq!(answer.unwrap(), None, "the same leader, confirmed again");
	drop(nobody_stands);
	write_deadline::shut_down(cluster).await;
}

fn heal(cluster: &Cluster) {
	for (at, node) in NODES.into_iter().enumerate() {
		for other in NODES.into_iter().skip(at + 1) {
			cluster
				.network
				.heal_bidirectional(node_id(node), node_id(other));
		}
	}
}

/// A lookup that begins while no majority answers is answered when one does again soon after.
/// No node stands for election meanwhile, so only the leader's own wait can bridge it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_short_loss_of_the_majority_is_waited_out() {
	let (cluster, leader, first) = ready().await;
	let nobody_stands = setup_leadership::guard_members(&cluster, None)
		.await
		.unwrap();
	for node in NODES {
		cut_off(&cluster, node);
	}
	let (client, _) = client_at(&cluster, leader);
	let name = first.table_name.clone();
	let asked = tokio::spawn(async move {
		client
			.get_table_schema_descriptor(TenantId::ZERO, &first.namespace, &name)
			.await
	});
	tokio::time::sleep(std::time::Duration::from_millis(500)).await;
	heal(&cluster);
	let found = tokio::time::timeout(BOUND, asked).await.unwrap().unwrap();
	assert!(found.unwrap().is_some());
	drop(nobody_stands);
	write_deadline::shut_down(cluster).await;
}
