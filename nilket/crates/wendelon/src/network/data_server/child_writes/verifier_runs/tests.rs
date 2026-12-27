//! ADR 0166. Exercise physical reordering against manifest-order failures,
//! and admission against live reads. Changes to the listing are test-only.
use super::verifier_semantics::{location_of, stored_child};
use super::*;
use crate::storage::index::parent_intents::ParentIntent;
use crate::storage::manager::verifier_calls;

const DIFFERS: &str = "a stored copy differs from the manifest";

async fn outcome(
	slab: &SlabManager,
	intent: &ParentIntent,
	generations: &SchemaGenerations,
) -> Result<(), String> {
	let index = slab.persistent_index().unwrap();
	let result = verify_owned_rows(slab, &index, intent, generations).await;
	assert_eq!(slab.verifier_frame_allowance().used(), 0);
	result.map_err(|error| match error {
		ChildRefusal::Unverified(text) => text,
		other => panic!("unexpected refusal {other:?}"),
	})
}

fn replace(slab: &SlabManager, v: OwnedVersion, location: RecordLocation) {
	let key = Identity::new(v.key_identity);
	slab.forget_version_for_test(TENANT, key, v.hlc);
	slab.list_location_for_test(TENANT, key, location, false);
}

// Compare to the store's own error on this filesystem, including direct I/O.
async fn unreadable(slab: &SlabManager, intent: &ParentIntent, pos: usize) -> String {
	let mut bad = location_of(slab, intent, pos);
	bad.offset += 8;
	let text = crate::storage::StorageEngine::read(slab, bad)
		.await
		.unwrap_err()
		.to_string();
	replace(slab, intent.manifest[pos], bad);
	text
}

#[tokio::test]
async fn earlier_manifest_failure_wins_in_reverse_frame_order() {
	let (_dir, slab, r, _, mut intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	// The second fault is physically first. Establish its refusal alone.
	let (early, late) = (0..48)
		.find_map(|a| {
			let l = location_of(&slab, &intent, a);
			(a + 1..48)
				.find(|&b| {
					let other = location_of(&slab, &intent, b);
					l.slab_id == other.slab_id && l.offset > other.offset + 8
				})
				.map(|b| (a, b))
		})
		.unwrap();
	let text = unreadable(&slab, &intent, late).await;
	assert_ne!(text, DIFFERS);
	assert_eq!(outcome(&slab, &intent, &generations).await, Err(text));
	intent.manifest[early].row_digest[0] ^= 1;
	assert_eq!(
		outcome(&slab, &intent, &generations).await,
		Err(DIFFERS.into())
	);
}

#[tokio::test]
async fn buffered_digest_precedes_a_later_owner_refusal() {
	let (_dir, slab, r, _, mut intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	slab.persistent_index()
		.unwrap()
		.set_version_owner_for_test(TENANT, intent.manifest[24], (r.rsv + 7, 0))
		.await
		.unwrap();
	assert_eq!(
		outcome(&slab, &intent, &generations).await,
		Err("a manifest version is not owned by this child".into())
	);
	intent.manifest[7].row_digest[0] ^= 1;
	assert_eq!(
		outcome(&slab, &intent, &generations).await,
		Err(DIFFERS.into())
	);
}

#[tokio::test]
async fn buffered_read_error_precedes_a_later_empty_list() {
	let (_dir, slab, r, _, intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	let missing = intent.manifest[24];
	slab.forget_version_for_test(TENANT, Identity::new(missing.key_identity), missing.hlc);
	assert_eq!(
		outcome(&slab, &intent, &generations).await,
		Err("a manifest version is not stored".into())
	);
	let text = unreadable(&slab, &intent, 7).await;
	assert_ne!(text, "a manifest version is not stored");
	assert_eq!(outcome(&slab, &intent, &generations).await, Err(text));
}

#[tokio::test]
async fn a_typed_tombstone_between_rows_checks_every_location() {
	let (_dir, slab, r, _, mut intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	let mut tomb = location_of(&slab, &intent, 24);
	let v = &mut intent.manifest[24];
	let key = Identity::new(v.key_identity);
	v.row_digest = crate::network::data_server::deletes::tombstone_digest(
		v.table,
		r.descriptor.schema_generation,
		key,
	);
	let version = *v;
	assert!(generations.is_tombstone(&version));
	let original = tomb;
	tomb.is_tombstone = true;
	replace(&slab, version, tomb);
	outcome(&slab, &intent, &generations).await.unwrap();
	slab.list_location_for_test(TENANT, key, original, false);
	assert_eq!(
		outcome(&slab, &intent, &generations).await,
		Err("a tombstone is not stored as owned".into())
	);
	intent.manifest[23].row_digest[0] ^= 1;
	assert_eq!(
		outcome(&slab, &intent, &generations).await,
		Err(DIFFERS.into())
	);
}

#[tokio::test]
async fn mixed_schema_copies_between_runs_follow_the_committed_generation() {
	let (_dir, slab, r, mut planned, mut intent) = stored_child().await;
	let g2 = generation_resolution::generation(2);
	let generations = SchemaGenerations::new(vec![g2.clone(), r.descriptor.clone()]).unwrap();
	let v = intent.manifest[24];
	let key = Identity::new(v.key_identity);
	let idx = planned
		.row_versions
		.iter()
		.position(|version| *version == v)
		.unwrap();
	// Store a genuine g2 row for the same key at a later timestamp. List
	// its location beside the g1 original in each order, as a test fixture.
	planned.descriptor = g2.clone();
	planned.intent.manifest[0].hlc.logical += 1;
	let row = generation_resolution::written(2, idx as i64 + 1);
	let split = bifurcate_child(&slab, &planned, &row, &[idx as u32]).unwrap();
	append_table_children_durable(
		&slab,
		TENANT,
		planned.ack_hlc(),
		&to_replica_children(&split),
		&planned.secondary_indexes,
	)
	.await
	.unwrap();
	let listed = slab
		.version_locations(TENANT, key, planned.ack_hlc())
		.unwrap();
	assert_eq!(listed.len(), 1);
	let mut extra = listed[0];
	extra.hlc = v.hlc;
	let original = location_of(&slab, &intent, 24);
	let g2_digest = stored_row_digest(&g2, &row).unwrap();
	assert_ne!(v.row_digest, g2_digest);
	for first in [false, true] {
		replace(&slab, v, original);
		slab.list_location_for_test(TENANT, key, extra, first);
		assert_eq!(slab.version_locations(TENANT, key, v.hlc).unwrap().len(), 2);
		intent.manifest[24].row_digest = v.row_digest;
		outcome(&slab, &intent, &generations).await.unwrap();
		// g1 cannot prove g2, whichever copy is listed first.
		intent.manifest[24].row_digest = g2_digest;
		assert_eq!(
			outcome(&slab, &intent, &generations).await,
			Err(DIFFERS.into())
		);
	}
	let earlier = unreadable(&slab, &intent, 7).await;
	assert_eq!(outcome(&slab, &intent, &generations).await, Err(earlier));
}

#[tokio::test]
async fn a_seal_after_listing_does_not_bypass_the_buffered_digest() {
	let (_dir, slab, r, _, mut intent) = stored_child().await;
	let allowance = slab.verifier_frame_allowance();
	allowance.reset_idle_peak_for_test();
	intent.manifest[3].row_digest[0] ^= 1;
	let listed = location_of(&slab, &intent, 3);
	let (reached, release) = verify_pause::arm(&slab, 24);
	let task = {
		let slab = slab.clone();
		tokio::spawn(async move {
			outcome(
				&slab,
				&intent,
				&SchemaGenerations::single(r.descriptor.clone()),
			)
			.await
		})
	};
	tokio::time::timeout(std::time::Duration::from_secs(30), reached.notified())
		.await
		.unwrap();
	assert_eq!(allowance.peak(), 0, "only the listing has run");
	let sealed = slab.force_seal_active_for_test().await;
	release.notify_one();
	assert_eq!(sealed, listed.slab_id);
	assert_eq!(task.await.unwrap(), Err(DIFFERS.into()));
	assert!(allowance.peak() > 0, "the flush read the sealed slab");
}

#[tokio::test]
async fn holder_flushes_bounded_runs_and_reservation_failure_falls_back() {
	let (_dir, slab, r, _, intent) = stored_child().await;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	let index = slab.persistent_index().unwrap();
	let allowance = slab.verifier_frame_allowance();
	assert_eq!(VERIFIER_RUN_ENTRIES, 65_536);
	// usize::MAX forces the checked reservation's capacity overflow.
	for (entries, expected) in [(48, 48), (11, 11), (1, 1), (usize::MAX, 0)] {
		allowance.reset_idle_peak_for_test();
		verifier_calls::watch(allowance);
		let wait =
			RetirementWait::until(tokio::time::Instant::now() + std::time::Duration::from_secs(30));
		let taken_before = slab.read_selections_and_pins_for_test();
		let spent_before = slab.read_budget_spent_for_test();
		verify_in_runs(
			&slab,
			&index,
			&intent,
			&generations,
			wait,
			entries,
			&mut NoRows,
		)
		.await
		.unwrap();
		let calls = verifier_calls::take(allowance);
		let [stats] = calls.as_slice() else {
			panic!("one verification expected")
		};
		assert_eq!(
			stats.scratch_bytes,
			(expected * size_of::<(RecordLocation, usize)>()) as u64
		);
		assert_eq!(stats.reads + stats.reused, 48);
		// Wendelon ADR 0182: the state lock and a pin once for each frame read, and every
		// other row spent the task's budget where the lock used to spend it.
		let taken = slab.read_selections_and_pins_for_test();
		let spent = slab.read_budget_spent_for_test();
		assert_eq!(
			(taken.0 - taken_before.0, taken.1 - taken_before.1),
			(stats.reads, stats.reads),
			"entries={entries}: {stats:?}"
		);
		// A row whose frame is not the one held spends it too, before it is resolved.
		assert!(
			(stats.reused..=stats.reused + stats.reads).contains(&(spent - spent_before)),
			"entries={entries}: {} budget spends, {stats:?}",
			spent - spent_before
		);
		assert_eq!(stats.not_kept, 0);
		assert!(allowance.peak() > 0);
		assert_eq!(allowance.used(), 0);
		eprintln!(
			"ADR0166 holder entries={entries} scratch={} reads={} allowance_peak={}",
			stats.scratch_bytes,
			stats.reads,
			allowance.peak()
		);
		if entries == 48 {
			assert_eq!(stats.reads, 12);
		} else {
			assert!(stats.reads > 12, "multiple flushes or immediate reads");
		}
	}
}

/// Stop before pass 1 examines the next version. The prefix is listed,
/// but none of its copies has been read. Use the production run limit.
async fn after_listing(
	slab: &Arc<SlabManager>,
	r: &Reserved,
	intent: &ParentIntent,
	next: usize,
) -> (
	Arc<tokio::sync::Notify>,
	tokio::task::JoinHandle<Result<(), String>>,
) {
	let allowance = slab.verifier_frame_allowance();
	allowance.reset_idle_peak_for_test();
	verifier_calls::watch(allowance);
	let (reached, release) = verify_pause::arm(slab, next);
	let task = {
		let slab = slab.clone();
		let intent = intent.clone();
		let generations = SchemaGenerations::single(r.descriptor.clone());
		tokio::spawn(async move { outcome(&slab, &intent, &generations).await })
	};
	tokio::time::timeout(std::time::Duration::from_secs(30), reached.notified())
		.await
		.expect("pass 1 reached the end of the prefix");
	assert_eq!(allowance.peak(), 0);
	(release, task)
}

#[tokio::test]
async fn tier_after_listing_reads_the_object_and_checks_every_index() {
	for promote_after in [0, 3] {
		check_tier_change(promote_after).await;
	}
}

async fn check_tier_change(promote_after: u32) {
	use crate::schema::{SupersessionMetadata, TombstoneMetadata};
	use crate::storage::l2::{LocalFsObjectStore, ObjectStore};
	use crate::storage::manager::TieredSlabPointer;
	use crate::test_support::TestDir;

	let local = TestDir::new("verify-tier-local");
	let remote = TestDir::new("verify-tier-object");
	let l2 = Arc::new(LocalFsObjectStore::new(&*remote).unwrap());
	let mut config = slab_config(local.to_path_buf(), test_crypto());
	config.l2 = Some(l2.clone());
	config.rehydration.promote_after_l2_reads = promote_after;
	let slab = SlabManager::initialize_new_store(config).await.unwrap();
	let rows = (1..=48).map(|id| (id, "value")).collect::<Vec<_>>();
	let r = reserved(&rows, 1);
	let planned = plan(&r, r.holder, r.holder.node, ChildRole::Holder).unwrap();
	persist_child(
		slab.clone(),
		machine(&r.state).await,
		Arc::new(ParentLocks::new()),
		admitted(&slab, planned).await,
		authority(&r, ChildRole::Holder),
	)
	.await
	.unwrap();
	let intent = slab
		.persistent_index()
		.unwrap()
		.parent_intent(r.rsv, 0)
		.await
		.unwrap()
		.unwrap();
	let slab_id = slab.force_seal_active_for_test().await;
	assert_eq!(location_of(&slab, &intent, 0).slab_id, slab_id);
	let raw = slab.read_sealed_raw(slab_id).await.unwrap();
	let object = slab.encrypt_tiered_object_blob(slab_id, &raw).unwrap();
	let l2_uri = l2.put("verify/tier.wnd", &object.bytes).await.unwrap();
	assert!(!slab.is_tiered(slab_id).await);
	let (release, task) = after_listing(&slab, &r, &intent, 24).await;
	slab.apply_tier_slab(TieredSlabPointer {
		slab_id,
		l2_uri,
		payload_hash: crate::hash::content::digest(&object.bytes),
		is_encrypted: true,
		tenant_id: Some(object.tenant_id),
		tenant_kek_id: Some(object.tenant_kek_id),
		stats_format_version: None,
		stats_block_len: None,
		stats_block_hash128: None,
		tombstone_metadata: TombstoneMetadata::None,
		supersession_metadata: SupersessionMetadata::None,
	})
	.await
	.unwrap();
	assert!(slab.is_tiered(slab_id).await);
	assert!(!slab.is_rehydrated(slab_id).await);
	assert_eq!(slab.sealed_count().await, 0, "no local sealed backing");
	release.notify_one();
	assert_eq!(task.await.unwrap(), Ok(()));
	let calls = verifier_calls::take(slab.verifier_frame_allowance());
	let [stats] = calls.as_slice() else {
		panic!("one verification expected")
	};
	// The third object read can install a local copy before returning
	// its first row. The other rows in that frame then need a fresh
	// read and index parse from the new backing (ADR 0166 D2).
	let rehydrated = slab.is_rehydrated(slab_id).await;
	assert_eq!(rehydrated, promote_after == 3);
	let reads = 12 + u64::from(rehydrated);
	assert_eq!(
		(stats.reads, stats.reused, stats.index_parses),
		(reads, 48 - reads, reads)
	);
	assert_eq!(stats.scratch_bytes, 48 * size_of::<VerifierEntry>() as u64);
	eprintln!(
		"ADR0166 tier after listing: rehydrated={rehydrated} reads={} index_parses={} scratch={}",
		stats.reads, stats.index_parses, stats.scratch_bytes
	);
}

#[tokio::test]
async fn rewrite_after_listing_refuses_the_moved_row_index() {
	let (_dir, slab, r, _, mut intent) = stored_child().await;
	let source = slab.force_seal_active_for_test().await;
	// Probe two versions in manifest order. Compact away one neighbour
	// of the first, so its old slot 3 no longer exists in the new frame.
	let locations = (0..48)
		.map(|i| location_of(&slab, &intent, i))
		.collect::<Vec<_>>();
	let first = locations
		.iter()
		.position(|loc| loc.record_row_index.get() == 3)
		.unwrap();
	let old = locations[first];
	assert_eq!(old.slab_id, source);
	let neighbour = locations
		.iter()
		.position(|loc| loc.offset == old.offset && loc.record_row_index.get() == 0)
		.unwrap();
	let next = (first + 1..48)
		.find(|&i| locations[i].offset != old.offset)
		.unwrap();
	let removed = intent.manifest[neighbour];
	let locality = slab
		.routing_locality_for_test(TENANT, Identity::new(removed.key_identity))
		.unwrap()
		.get();
	intent.manifest = vec![intent.manifest[first], intent.manifest[next]];
	let (release, task) = after_listing(&slab, &r, &intent, 1).await;
	let tombstone = crate::consensus::MigratedRangeTombstone {
		migration_id: 1,
		range_start: locality,
		range_end: locality,
		to_epoch: 2,
		completed_by: crate::schema::NodeId {
			id: 7,
			_reserved: 0,
		},
		completed_at_hlc: removed.hlc,
		migration_hlc_floor: removed.hlc,
	};
	let report = slab
		.reclaim_tombstoned_ranges(&[tombstone], &r.state.table_schemas, &Default::default(), 1)
		.await
		.unwrap();
	assert_eq!(report.compacted_slabs, 1);
	let current = location_of(&slab, &intent, 0);
	assert_ne!(current.slab_id, source);
	assert!(current.record_row_index.get() < 3);
	release.notify_one();
	let text = format!(
		"stale location in slab {}: row_index_moved",
		current.slab_id
	);
	assert_eq!(task.await.unwrap(), Err(text.clone()));
	// A fresh listing uses the new slot and still proves the same version.
	outcome(
		&slab,
		&intent,
		&SchemaGenerations::single(r.descriptor.clone()),
	)
	.await
	.unwrap();
	eprintln!("ADR0166 rewrite after listing: {text}, fresh listing verified");
}

#[tokio::test]
async fn fence_on_the_listed_slab_refuses_the_read_before_a_later_owner_error() {
	let (_dir, slab, r, _, intent) = stored_child().await;
	let target = location_of(&slab, &intent, 0).slab_id;
	let generations = SchemaGenerations::single(r.descriptor.clone());
	slab.persistent_index()
		.unwrap()
		.set_version_owner_for_test(TENANT, intent.manifest[1], (r.rsv + 7, 0))
		.await
		.unwrap();
	// Position 1 fails its owner check before any list admission. Only
	// the live read of buffered position 0 can observe this fence.
	let (release, task) = after_listing(&slab, &r, &intent, 1).await;
	slab.raise_retirement_fence_for_test(target);
	release.notify_one();
	let result = task.await.unwrap();
	slab.clear_retirement_fence_for_test(target);
	assert_eq!(result, Err("stale location in slab 0: fenced".into()));
	assert_eq!(slab.verifier_frame_allowance().peak(), 0);
	assert_eq!(
		outcome(&slab, &intent, &generations).await,
		Err("a manifest version is not owned by this child".into())
	);
	eprintln!("ADR0166 fence after listing: read 0 fenced, unfenced admission 1 not owned");
}
