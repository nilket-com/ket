//! Exercise both exact comparisons in the real holder, including the
//! distinction between a range overlap and a key in common.
use super::*;
use crate::consensus::decisions::{RefusalCause, conflicts::bucket, delete_row_position};
use crate::network::data_server::child_writes::PauseStage;

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn conditional_base_only_winner_reaches_the_holder_and_refuses_the_parent() {
	let (cluster, leader, d) = ready().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &d, 50).await;
	let server = &cluster.node(primary).data_server;
	// Pause before Reserve, so the open write cannot block the fold.
	// The competing identity predates the floor, the paused identity survives it.
	let held = write_meta(&d, 1, uuid_v7());
	let floor = key_of(&d, &held).issued_ms().unwrap() - 1;
	let (ready, release) = server.pause_coordinator_for_test(PauseStage::StampedBeforeReserve);
	let older = spawn_write(&cluster, primary, held, rows(&d, &[id]));
	tokio::time::timeout(BOUND, ready.notified()).await.unwrap();
	let m = write_meta(&d, 1, uuid_v7_at(floor - 1));
	let winner = write_through(&cluster, primary, m, named_rows(&d, &[(id, "winner")])).await;
	assert_committed(&winner, "pre-fold competitor");
	let key = key_of(&d, &m);
	let record = record_of(&cluster, key).await.unwrap();
	jump_floor(&cluster, floor).await;
	until_active(&cluster, 1).await;
	assert!(record_of(&cluster, key).await.is_none());
	assert!(generations_at_leader(&cluster).await.fr() >= record.status.dec().unwrap());
	release.notify_one();
	let reply = tokio::time::timeout(BOUND, older).await.unwrap().unwrap();
	let refused = record_of(&cluster, key_of(&d, &held)).await.unwrap();
	assert!(refused.claim.commit_hlc < record.claim.commit_hlc);
	assert_eq!(reply.write.status, WriteStatus::WRITE_REFUSED);
	let why = Some(crate::client::WriteRefusal::Recorded(
		RefusalCause::NewerVersion,
	));
	assert_eq!(reply.write.write_refusal().unwrap(), why);
	let replay = write_through(&cluster, primary, held, rows(&d, &[id])).await;
	assert_eq!(replay.write.write_refusal().unwrap(), why);
	let resolved = resolve::resolve_at(&cluster, leader, held.parent_write_id).await;
	assert_eq!(resolved.write.write_refusal().unwrap(), why);
	assert!(matches!(
		refused.status,
		ParentStatus::Refused {
			cause: RefusalCause::NewerVersion,
			..
		}
	));
}

// Identity placement uses a ring position independent of the bucket number.
// Choose an actual triple from one live lineage, sorted by ring position.
async fn colliding_triple(
	cluster: &Cluster,
	leader: u32,
	d: &TableSchemaDescriptor,
) -> (u32, [i64; 3]) {
	let lineages = cluster
		.node(leader)
		.state_machine
		.read_state(|s| s.decisions.as_ref().unwrap().lineages().clone())
		.await;
	let mut groups = std::collections::BTreeMap::new();
	for id in 1..=100_000i64 {
		let identity = crate::schema::table::table_row_identity(
			TenantId::ZERO,
			d.table_object_id,
			&id.to_le_bytes(),
		);
		let pos = delete_row_position(TenantId::ZERO, d, identity).unwrap();
		let (&start, lineage) = lineages.range(..=pos).next_back().unwrap();
		if pos > lineage.range_end {
			continue;
		}
		let triple = groups
			.entry((start, bucket(identity.as_bytes())))
			.or_insert_with(Vec::new);
		triple.push((pos, id));
		if triple.len() == 3 {
			triple.sort_unstable();
			return (lineage.holder.id, [triple[0].1, triple[1].1, triple[2].1]);
		}
	}
	panic!("no three distinct keys in the same bucket and lineage")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn conditional_range_spanning_the_held_key_in_its_bucket_is_not_a_conflict() {
	let (cluster, leader, d) = ready().await;
	let (primary, [lo, mid, hi]) = colliding_triple(&cluster, leader, &d).await;
	let server = &cluster.node(primary).data_server;
	let held = write_meta(&d, 1, uuid_v7());
	let (ready, release) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let older = spawn_write(&cluster, primary, held, rows(&d, &[mid]));
	tokio::time::timeout(BOUND, ready.notified()).await.unwrap();
	let new = write_meta(&d, 2, uuid_v7());
	assert_committed(
		&write_through(&cluster, primary, new, rows(&d, &[lo, hi])).await,
		"range",
	);
	let first = record_of(&cluster, key_of(&d, &held)).await.unwrap();
	let second = record_of(&cluster, key_of(&d, &new)).await.unwrap();
	assert!(second.claim.commit_hlc > first.claim.commit_hlc);
	let ([inside], [span]) = (
		first.claim.children.as_slice(),
		second.claim.children.as_slice(),
	) else {
		panic!("one child each")
	};
	assert_eq!(span.rows, 2);
	assert_eq!(inside.buckets, span.buckets);
	assert_eq!(span.buckets.ids().count(), 1);
	assert!(span.range_start < inside.range_start && inside.range_end < span.range_end);
	release.notify_one();
	assert_committed(
		&tokio::time::timeout(BOUND, older).await.unwrap().unwrap(),
		"no common key",
	);
}

// Two keys in the same child, in different buckets. Neither has a clock
// hit on the first pass. A late write must be found even on the second key.
async fn continued_gap(point: u8) {
	use crate::network::data_server::proof::{proof_fault, proof_passes};
	// jump_floor advances the replicated clock past the settlement grace.
	// This case needs the reservation still live after the generation change.
	let (cluster, leader, d) = ready_with(Cluster::start_with(move |_, cfg| {
		cfg.hold_settlement_at_start_for_test = point == 0;
		None
	}))
	.await;
	let (primary, [one, _, _]) = colliding_triple(&cluster, leader, &d).await;
	let (first, pos) = identity_position(&d, one);
	let lineages = cluster
		.node(leader)
		.state_machine
		.read_state(|s| s.decisions.as_ref().unwrap().lineages().clone())
		.await;
	let (&start, lineage) = lineages.range(..=pos).next_back().unwrap();
	let (two, bucket2) = (1..1_000_000)
		.find_map(|id| {
			let (b, p) = identity_position(&d, id);
			(b != first && (start..=lineage.range_end).contains(&p)).then_some((id, b))
		})
		.unwrap();
	let server = &cluster.node(primary).data_server;
	let held = write_meta(&d, 2, uuid_v7());
	let uuid = held.parent_write_id.client_uuid;
	let floor = key_of(&d, &held).issued_ms().unwrap() - 1;
	if point == 0 {
		let seed = write_meta(&d, 1, uuid_v7_at(floor - 1));
		assert_committed(
			&write_through(&cluster, leader, seed, rows(&d, &[-1])).await,
			"earlier generation",
		);
	}
	let (ready, finish) = server.pause_coordinator_for_test(PauseStage::BeforeFinalize);
	let pending = spawn_write(&cluster, primary, held, rows(&d, &[one, two]));
	tokio::time::timeout(BOUND, ready.notified()).await.unwrap();
	let key = key_of(&d, &held);
	let parent = record_of(&cluster, key).await.unwrap();
	assert_eq!(parent.claim.children.len(), 1);
	assert_eq!(parent.claim.children[0].rows, 2);
	until_applied(&cluster, primary, parent.rsv).await;
	cluster
		.node(primary)
		.state_machine
		.read_state(|s| {
			for b in [first, bucket2] {
				assert!(
					s.decisions.as_ref().unwrap().bucket_bound(&key, b).0 < parent.claim.commit_hlc
				);
			}
		})
		.await;
	let (read, advance) = server.pause_coordinator_for_test(PauseStage::AfterProofPass);
	proof_fault(uuid, point);
	let race = async {
		read.notified().await;
		let winner = write_meta(&d, 1, uuid_v7());
		assert_committed(
			&write_through(&cluster, primary, winner, rows(&d, &[two])).await,
			"second key",
		);
		let later = record_of(&cluster, key_of(&d, &winner)).await.unwrap();
		assert!(later.claim.commit_hlc > parent.claim.commit_hlc);
		let dec = later.status.dec().unwrap();
		until_applied(&cluster, primary, dec).await;
		if point == 0 {
			jump_floor(&cluster, floor).await;
			until_active(&cluster, 1).await;
			let g = generations_at_leader(&cluster).await;
			assert!(g.fr() > 0 && g.fr() < parent.rsv);
			assert_eq!(
				record_of(&cluster, key).await.unwrap().status,
				ParentStatus::Reserved
			);
		}
		advance.notify_one();
		dec
	};
	let (observed, dec) = tokio::time::timeout(BOUND, async {
		tokio::join!(server.prove_for_test(&parent), race)
	})
	.await
	.unwrap();
	let proof = if point == 4 {
		assert!(observed.is_none(), "missing child cannot yield a verdict");
		assert_eq!(proof_passes(uuid), 1);
		server.prove_for_test(&parent).await.unwrap()
	} else {
		assert_eq!(
			proof_passes(uuid),
			2,
			"new generation or activation requires a new full pass"
		);
		observed.expect("the same call must recheck")
	};
	assert!(proof.body.applied >= dec && !proof.body.clock_clear);
	finish.notify_one();
	let response = tokio::time::timeout(BOUND, pending).await.unwrap().unwrap();
	assert_eq!(response.write.status, WriteStatus::WRITE_REFUSED);
}

fn identity_position(d: &TableSchemaDescriptor, id: i64) -> (usize, u64) {
	let identity = crate::schema::table::table_row_identity(
		TenantId::ZERO,
		d.table_object_id,
		&id.to_le_bytes(),
	);
	(
		bucket(identity.as_bytes()),
		delete_row_position(TenantId::ZERO, d, identity).unwrap(),
	)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn continued_proof_generation_changed_in_gap() {
	continued_gap(0).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn continued_proof_activation_requires_a_new_cut() {
	continued_gap(3).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn continued_proof_missing_child_on_second_key_requires_renewal() {
	continued_gap(4).await
}
