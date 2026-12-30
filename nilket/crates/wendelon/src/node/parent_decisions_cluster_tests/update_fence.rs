use super::*;
use crate::client::UpdateFenceOutcome::*;
use crate::consensus::decisions::TableResolution;
use crate::network::tls::ActorIdentity;
use crate::schema::NodeId;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn update_fence_is_a_tenant_wide_lookup_before_the_catalog_check() {
	let (cluster, leader, d) = ready().await;
	let actor = ActorIdentity::data_node(NodeId {
		id: 99,
		_reserved: 0,
	});
	let client = backup_restore::client_advertised(&cluster, actor, 0).await;
	let meta = write_meta(&d, 1, uuid_v7());
	let id = meta.parent_write_id;
	let ask = |table, generation, id| client.update_fence(TenantId::ZERO, table, generation, id);
	let table = d.table_object_id;
	let generation = d.schema_generation;
	let cluster_id = bound_cluster(&cluster, leader).await;
	let Fresh(f) = ask(table, generation, id).await.unwrap() else {
		panic!("first fence")
	};
	assert_eq!(f.cluster_id(), cluster_id);
	assert_eq!(f.tenant_id(), TenantId::ZERO);
	assert_eq!(f.table_object_id(), table);
	assert_eq!(f.schema_generation(), generation);
	assert!(f.matches_operation(id));
	let mut another = id;
	another.sequence_no += 1;
	assert!(!f.matches_operation(another));
	let Fresh(again) = ask(table, generation, id).await.unwrap() else {
		panic!("lookup must not reserve")
	};
	assert!(again.applied_index() >= f.applied_index());
	assert_eq!(ask(table, generation + 1, id).await.unwrap(), TableChanged);
	let mut invalid = id;
	invalid.client_uuid = [0; 16];
	assert_eq!(
		ask(table, generation, invalid).await.unwrap(),
		InvalidIdentity
	);
	invalid.client_uuid = uuid_v7_at(0);
	assert_eq!(ask(table, generation, invalid).await.unwrap(), Retired);
	let a = write_through(&cluster, leader, meta, rows(&d, &[54])).await;
	assert_committed(&a, "between scans and zero-row lookup");
	assert!(again.applied_index() < a.write.log_index);
	for object in [table, TableObjectId::new([0x77; 16])] {
		let Recorded(TableResolution::Accepted { dec, .. }) =
			ask(object, generation, id).await.unwrap()
		else {
			panic!("a recorded operation takes precedence over the new scope")
		};
		assert_eq!(dec, a.write.log_index);
	}
	let Fresh(next) = ask(table, generation, another).await.unwrap() else {
		panic!("new sequence")
	};
	assert!(next.applied_index() >= a.write.log_index);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn update_fence_needs_a_write_actor_and_a_quorum() {
	use crate::network::{
		core::HrftFrame, pool::PooledBuf, router::DataRingServer, server::RequestContext,
		update_fence as wire,
	};
	use crate::schema::MsgType;
	let (mut cluster, leader, d) = ready().await;
	let node = NodeId {
		id: 99,
		_reserved: 0,
	};
	let id = write_meta(&d, 1, uuid_v7()).parent_write_id;
	let r = wire::Request::new(TenantId::ZERO, d.table_object_id, d.schema_generation, id);
	let frame = || {
		let raw = wire::encode(r).unwrap();
		HrftFrame {
			header: wire::header(MsgType::UPDATE_FENCE_REQ, 0, raw.len()),
			meta: PooledBuf::orphan(raw),
			arrow_payload: None,
			trailing: None,
		}
	};
	let context = |actor| RequestContext {
		remote: Some(node),
		actor,
	};
	let server = cluster.node(leader).data_server.clone();
	let other = ActorIdentity::new(
		crate::network::tls::ActorRole::DataNode,
		Some(node),
		Some("7".into()),
		vec!["cluster".to_string()],
		b"other-tenant".to_vec(),
	)
	.unwrap();
	let result = DataRingServer::handle_data_frame(server.as_ref(), context(other), frame()).await;
	assert!(matches!(result,Err(e) if e.kind()==std::io::ErrorKind::PermissionDenied));
	for n in NODES.into_iter().filter(|n| *n != leader) {
		cluster.stop(n, false).await;
	}
	let actor = ActorIdentity::data_node(node);
	let response = tokio::time::timeout(
		crate::network::data_server::PD_RESOLVE_READ_BUDGET + std::time::Duration::from_secs(2),
		DataRingServer::handle_data_frame(server.as_ref(), context(actor), frame()),
	)
	.await
	.unwrap()
	.unwrap()
	.unwrap();
	assert_eq!(r.answer(&response).unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn fenced_table_query_checks_the_cluster_and_cut_before_returning_rows() {
	use crate::client::{QueryStatusError, RowIdentityProjection, TableQueryRequest};
	let (cluster, leader, d) = ready().await;
	let client = backup_restore::client_advertised(
		&cluster,
		ActorIdentity::data_node(NodeId {
			id: 99,
			_reserved: 0,
		}),
		0,
	)
	.await;
	let write = write_through(
		&cluster,
		leader,
		write_meta(&d, 1, uuid_v7()),
		rows(&d, &[87]),
	)
	.await;
	assert_committed(&write, "before the fence");
	let id = write_meta(&d, 1, uuid_v7()).parent_write_id;
	let Fresh(f) = client
		.update_fence(TenantId::ZERO, d.table_object_id, d.schema_generation, id)
		.await
		.unwrap()
	else {
		panic!("fresh")
	};
	assert!(f.applied_index() >= write.write.log_index);
	let mut meta = query_meta(&cluster, leader, &d);
	meta.row_identity_projection = RowIdentityProjection::None.as_u8();
	meta.deadline_remaining_millis = 10_000;
	let request = TableQueryRequest {
		meta,
		descriptor: d,
		pbc: vec![],
		runtime_filter: None,
		row_identity: RowIdentityProjection::None,
	};
	let mut rows = client.fenced_table_query(request.clone(), f).await.unwrap();
	let mut seen = Vec::new();
	while let Some(batch) = rows.next_batch().await.unwrap() {
		let ids = batch
			.column_by_name("id")
			.unwrap()
			.as_any()
			.downcast_ref::<Int64Array>()
			.unwrap();
		seen.extend(ids.values().iter().copied());
	}
	assert_eq!(seen, [87]);
	let mut foreign = f.cluster_id();
	foreign[0] ^= 1;
	for bad in [
		f.at_bound_for_test(foreign, f.applied_index()),
		f.at_bound_for_test(f.cluster_id(), u64::MAX),
	] {
		let error = match client.fenced_table_query(request.clone(), bad).await {
			Err(e) => e,
			Ok(mut stream) => stream
				.next_batch()
				.await
				.expect_err("must refuse before a first batch or a successful empty end"),
		};
		assert_eq!(
			error
				.get_ref()
				.and_then(|e| e.downcast_ref::<QueryStatusError>())
				.map(|e| e.status),
			Some(crate::schema::ReadStatus::QUERY_INVALID_PROGRAM),
			"{error:?}"
		);
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn update_fence_at_a_held_follower_cannot_precede_a_completed_write() {
	use crate::network::{
		core::HrftFrame, pool::PooledBuf, router::DataRingServer, server::RequestContext,
		update_fence as wire,
	};
	use crate::schema::MsgType;
	let (cluster, leader, d) = ready().await;
	let batch = rows(&d, &[63]);
	let primary = cluster
		.node(leader)
		.data_server
		.primary_for_test(TenantId::ZERO, &d, &batch)
		.await
		.unwrap();
	let follower = NODES
		.into_iter()
		.find(|n| *n != leader && *n != primary)
		.unwrap();
	let server = cluster.node(follower).data_server.clone();
	let id = write_meta(&d, 1, uuid_v7()).parent_write_id;
	let r = wire::Request::new(TenantId::ZERO, d.table_object_id, d.schema_generation, id);
	let ask = || async {
		let node = NodeId {
			id: 99,
			_reserved: 0,
		};
		let ctx = RequestContext {
			remote: Some(node),
			actor: ActorIdentity::data_node(node),
		};
		let bytes = wire::encode(r).unwrap();
		let frame = HrftFrame {
			header: wire::header(MsgType::UPDATE_FENCE_REQ, 0, bytes.len()),
			meta: PooledBuf::orphan(bytes),
			arrow_payload: None,
			trailing: None,
		};
		let response = tokio::time::timeout(
			BOUND,
			DataRingServer::handle_data_frame(server.as_ref(), ctx, frame),
		)
		.await
		.unwrap()
		.unwrap()
		.unwrap();
		r.answer(&response).unwrap()
	};
	let Some(Fresh(before)) = ask().await else {
		panic!("available follower")
	};
	let guard = cluster
		.node(follower)
		.state_machine
		.hold_state_for_test()
		.await;
	let write = tokio::time::timeout(
		BOUND,
		write_through(&cluster, primary, write_meta(&d, 1, uuid_v7()), batch),
	)
	.await
	.unwrap();
	assert_committed(&write, "the other two nodes form a quorum");
	assert!(write.write.log_index > before.applied_index());
	assert_eq!(
		ask().await,
		None,
		"a lagging follower cannot supply an older fence"
	);
	drop(guard);
	until_applied(&cluster, follower, write.write.log_index).await;
	let Some(Fresh(after)) = ask().await else {
		panic!("caught up follower")
	};
	assert_eq!(before.cluster_id(), after.cluster_id());
	assert!(after.applied_index() >= write.write.log_index);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn conditional_table_write_replays_the_same_refusal_and_resolves_its_cause() {
	use crate::client::{MutationOutcomeRequest, TableWriteRequest, WriteRefusal};
	use crate::consensus::decisions::RefusalCause;
	use crate::schema::WriteStatus;
	let (cluster, leader, d) = ready().await;
	let client = backup_restore::client_advertised(
		&cluster,
		ActorIdentity::data_node(NodeId {
			id: 99,
			_reserved: 0,
		}),
		0,
	)
	.await;
	let make = |text: &str| TableWriteRequest {
		meta: write_meta(&d, 1, uuid_v7()),
		descriptor: d.clone(),
		payload: named_rows(&d, &[(67, text)]),
		deadline: Some(std::time::Instant::now() + BOUND),
	};
	let first = make("first");
	let other = make("other");
	let ask = |id| client.update_fence(TenantId::ZERO, d.table_object_id, d.schema_generation, id);
	let Fresh(a) = ask(first.meta.parent_write_id).await.unwrap() else {
		panic!("fresh")
	};
	let Fresh(b) = ask(other.meta.parent_write_id).await.unwrap() else {
		panic!("fresh")
	};
	assert_eq!(
		client
			.conditional_table_write(other.clone(), a)
			.await
			.unwrap_err()
			.kind(),
		std::io::ErrorKind::InvalidInput
	);
	let mut mismatched = other.clone();
	mismatched.meta.schema_generation += 1;
	assert_eq!(
		client
			.conditional_table_write(mismatched, b)
			.await
			.unwrap_err()
			.kind(),
		std::io::ErrorKind::InvalidInput
	);
	let committed = client
		.conditional_table_write(first.clone(), a)
		.await
		.unwrap()
		.response;
	assert_committed(&committed, "conditional winner");
	assert!(committed.write.log_index > b.applied_index());
	let again = client
		.conditional_table_write(first.clone(), a)
		.await
		.unwrap()
		.response;
	assert_committed(&again, "same result");
	assert_eq!(again.write.log_index, committed.write.log_index);
	assert_eq!(
		client
			.table_write(first.clone())
			.await
			.unwrap()
			.response
			.write
			.status,
		WriteStatus::WRITE_KEY_CONFLICT
	);
	let changed = a.at_bound_for_test(a.cluster_id(), committed.write.log_index);
	assert_eq!(
		client
			.conditional_table_write(first, changed)
			.await
			.unwrap()
			.response
			.write
			.status,
		WriteStatus::WRITE_KEY_CONFLICT
	);
	let why = Some(WriteRefusal::Recorded(RefusalCause::RowChanged));
	for _ in 0..2 {
		let r = client
			.conditional_table_write(other.clone(), b)
			.await
			.unwrap()
			.response
			.write;
		assert_eq!(r.status, WriteStatus::WRITE_REFUSED, "{r:?}");
		assert_eq!(r.write_refusal().unwrap(), why);
	}
	let id = other.meta.parent_write_id;
	let answer = client
		.resolve_mutation_outcome(MutationOutcomeRequest {
			tenant_id: TenantId::ZERO,
			operation_id: id,
		})
		.await
		.unwrap()
		.response;
	assert_eq!(answer.write.write_refusal().unwrap(), why);
	assert_eq!(answer.delete_counts(), None);
	assert_eq!(
		ask(id).await.unwrap(),
		Recorded(TableResolution::Refused {
			delete: false,
			cause: RefusalCause::RowChanged
		})
	);
	assert_eq!(
		answered(&read_at(&cluster, leader, &d).await),
		Expected::from([(67, String::from("first"))])
	);
}

// The advertised client starts on the leader. A redirect carries
// INDETERMINATE knowledge and would mask a later pre-Reserve refusal.
async fn direct_rows(cluster: &Cluster, leader: u32, d: &TableSchemaDescriptor) -> RecordBatch {
	for n in 100..300 {
		let batch = rows(d, &[n]);
		let holder = cluster
			.node(leader)
			.data_server
			.primary_for_test(TenantId::ZERO, d, &batch)
			.await;
		if holder == Some(leader) {
			return batch;
		}
	}
	panic!("no row is held by the leader")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn conditional_table_write_stale_generation_never_reserves() {
	use super::read_after_alter::{alter_update, with_nullable_note};
	use crate::client::{TableWriteRequest, WriteRefusal};
	let (cluster, leader, d) = ready().await;
	let client = backup_restore::client_advertised(
		&cluster,
		ActorIdentity::data_node(NodeId {
			id: 99,
			_reserved: 0,
		}),
		0,
	)
	.await;
	let meta = write_meta(&d, 1, uuid_v7());
	let Fresh(f) = client
		.update_fence(
			TenantId::ZERO,
			d.table_object_id,
			d.schema_generation,
			meta.parent_write_id,
		)
		.await
		.unwrap()
	else {
		panic!("fresh")
	};
	let changed = with_nullable_note(&d);
	let applied = cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			alter_update(&d, &changed),
		))
		.await
		.unwrap();
	assert_eq!(applied.data, crate::consensus::WendelonResponse::Success);
	let r = client
		.conditional_table_write(
			TableWriteRequest {
				meta,
				descriptor: d.clone(),
				payload: direct_rows(&cluster, leader, &d).await,
				deadline: Some(std::time::Instant::now() + BOUND),
			},
			f,
		)
		.await
		.unwrap()
		.response
		.write;
	assert_eq!(
		r.write_refusal().unwrap(),
		Some(WriteRefusal::ReserveTableChanged),
		"{r:?}"
	);
	assert!(matches!(
		client
			.update_fence(
				TenantId::ZERO,
				d.table_object_id,
				changed.schema_generation,
				meta.parent_write_id
			)
			.await
			.unwrap(),
		Fresh(_)
	));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn conditional_table_write_below_the_fold_is_refused_without_a_record() {
	use crate::client::{TableWriteRequest, WriteRefusal};
	let (cluster, leader, d) = ready().await;
	let client = backup_restore::client_advertised(
		&cluster,
		ActorIdentity::data_node(NodeId {
			id: 99,
			_reserved: 0,
		}),
		0,
	)
	.await;
	let meta = write_meta(&d, 1, uuid_v7());
	let key = key_of(&d, &meta);
	let floor = key.issued_ms().unwrap() - 1;
	let mut other = meta;
	other.parent_write_id.sequence_no += 1;
	let ask = |id| client.update_fence(TenantId::ZERO, d.table_object_id, d.schema_generation, id);
	let Fresh(f) = ask(meta.parent_write_id).await.unwrap() else {
		panic!("fresh")
	};
	let Fresh(g) = ask(other.parent_write_id).await.unwrap() else {
		panic!("fresh")
	};
	// Only the competitor retires. K expires, the new operation id does not.
	let old = write_meta(&d, 1, uuid_v7_at(floor - 1));
	let winner = write_through(&cluster, leader, old, rows(&d, &[60])).await;
	assert_committed(&winner, "pre-fold write");
	jump_floor(&cluster, floor).await;
	until_active(&cluster, 1).await;
	assert!(generations_at_leader(&cluster).await.fr() > f.applied_index());
	let r = client
		.conditional_table_write(
			TableWriteRequest {
				meta,
				descriptor: d.clone(),
				payload: direct_rows(&cluster, leader, &d).await,
				deadline: Some(std::time::Instant::now() + BOUND),
			},
			f,
		)
		.await
		.unwrap()
		.response
		.write;
	assert_eq!(
		r.write_refusal().unwrap(),
		Some(WriteRefusal::ReserveCutExpired),
		"{r:?}"
	);
	assert!(record_of(&cluster, key).await.is_none());
	assert!(matches!(ask(meta.parent_write_id).await.unwrap(), Fresh(_)));

	// Same expiry, but the first node redirects with uncertain knowledge.
	// A later pre-Reserve refusal cannot certify the whole call.
	assert!(generations_at_leader(&cluster).await.fr() > g.applied_index());
	let (id, _) = row_off_the_leader(&cluster, leader, &d, 301).await;
	let uncertain = client
		.conditional_table_write(
			TableWriteRequest {
				meta: other,
				descriptor: d.clone(),
				payload: rows(&d, &[id]),
				deadline: Some(std::time::Instant::now() + BOUND),
			},
			g,
		)
		.await
		.unwrap()
		.response
		.write;
	assert_eq!(uncertain.status, crate::schema::WriteStatus::WRITE_STALLED);
	assert_eq!(
		uncertain.mutation_commit_knowledge(),
		crate::schema::MutationCommitKnowledge::INDETERMINATE
	);
	assert_eq!(uncertain.write_refusal().unwrap(), None);
	assert!(record_of(&cluster, key_of(&d, &other)).await.is_none());
}

/// DC-395: UPDATEs begin while the leader stops in order. A node that has no barrier to give
/// while a new leader is elected is asked again, so each call has its answer in its ten seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn update_fences_begun_while_the_leader_stops_are_given() {
	const CALLS: u32 = 40;
	const EVERY: std::time::Duration = std::time::Duration::from_millis(25);
	let (mut cluster, leader, d) = ready().await;
	let actor = ActorIdentity::data_node(NodeId {
		id: 99,
		_reserved: 0,
	});
	let client = backup_restore::client_advertised(&cluster, actor, 0).await;
	let began = tokio::time::Instant::now();
	let calls: Vec<_> = (0..CALLS)
		.map(|call| {
			let (client, table, generation) =
				(client.clone(), d.table_object_id, d.schema_generation);
			let id = write_meta(&d, 1, uuid_v7()).parent_write_id;
			tokio::spawn(async move {
				tokio::time::sleep_until(began + EVERY * call).await;
				let asked = tokio::time::Instant::now();
				let answer = client
					.update_fence(TenantId::ZERO, table, generation, id)
					.await;
				(call, asked.elapsed(), answer)
			})
		})
		.collect();
	tokio::time::sleep_until(began + EVERY * 8).await;
	cluster.stop(leader, false).await;
	let mut without = Vec::new();
	let mut longest = std::time::Duration::ZERO;
	for call in calls {
		let (call, took, answer) = call.await.unwrap();
		longest = longest.max(took);
		if !matches!(answer, Ok(Fresh(_))) {
			without.push((call, took, answer));
		}
	}
	let after = cluster.leader().await;
	super::write_deadline::shut_down(cluster).await;
	println!(
		"DC395 longest {longest:?}, without an answer {}",
		without.len()
	);
	assert_ne!(after, leader, "another node leads");
	assert!(
		without.is_empty(),
		"{} of {CALLS} without a barrier: {without:?}",
		without.len()
	);
	assert!(
		longest < crate::client::core::MUTATION_RESOLVE_BUDGET,
		"{longest:?}"
	);
}
