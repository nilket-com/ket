//! Wendelon ADR 0166. Count cold verification of a stored, single-copy child.

use super::*;
use crate::storage::manager::verifier_calls;
use std::collections::{BTreeMap, BTreeSet};

const ROWS_PER_FRAME: usize = 4;

/// Put each successive group of manifest versions in its own frame. Only the
/// control uses this layout. The manifest itself always stays canonical.
async fn append_in_frame_order(slab: &SlabManager, planned: &ChildPlan) {
	slab.persistent_index()
		.unwrap()
		.begin_parent_intent(planned.intent.clone())
		.await
		.unwrap()
		.unwrap();
	let (groups, remainder) = planned.intent.manifest.as_chunks::<ROWS_PER_FRAME>();
	assert!(remainder.is_empty());
	for group in groups {
		let indices: Vec<u32> = group
			.iter()
			.map(|version| {
				planned
					.row_versions
					.iter()
					.position(|v| v == version)
					.unwrap() as u32
			})
			.collect();
		let rows = arrow::compute::take_record_batch(
			&planned.batch,
			&arrow::array::UInt32Array::from(indices.clone()),
		)
		.unwrap();
		let split = bifurcate_child(slab, planned, &rows, &indices).unwrap();
		append_table_children_durable(
			slab,
			TENANT,
			planned.ack_hlc(),
			&to_replica_children(&split),
			&planned.secondary_indexes,
		)
		.await
		.unwrap();
	}
}

async fn check_reads(frame_count: usize, grouped: bool) {
	let n = frame_count * ROWS_PER_FRAME;
	let rows: Vec<_> = (1..=n as i64).map(|id| (id, "value")).collect();
	let r = reserved(&rows, 1);
	let (_dir, slab) = manager().await;
	let planned = plan(&r, r.holder, r.holder.node, ChildRole::Holder).unwrap();
	if grouped {
		append_in_frame_order(&slab, &planned).await;
	}
	persist_child(
		slab.clone(),
		machine(&r.state).await,
		Arc::new(ParentLocks::new()),
		admitted(&slab, planned).await,
		authority(&r, ChildRole::Holder),
	)
	.await
	.unwrap();
	let index = slab.persistent_index().unwrap();
	let intent = index.parent_intent(r.rsv, 0).await.unwrap().unwrap();
	assert_eq!(intent.manifest.len(), n);
	assert!(crate::storage::index::parent_intents::manifest_is_canonical(&intent.manifest));

	// Count physical rows independently of verification. Every frame must
	// contain exactly the four different row indices of this child's layout.
	let mut frames = BTreeMap::new();
	let mut visit_order = Vec::new();
	for v in &intent.manifest {
		let locations = slab
			.version_locations(TENANT, Identity::new(v.key_identity), v.hlc)
			.unwrap();
		let [location] = locations.as_slice() else {
			panic!("expected one stored copy")
		};
		assert!(!location.is_tombstone);
		let key = (location.slab_id, location.offset, location.length);
		let indices = frames.entry(key).or_insert_with(BTreeSet::new);
		assert!(indices.insert(location.record_row_index.get() as usize));
		visit_order.push(key);
	}
	assert_eq!(frames.len(), frame_count);
	for indices in frames.values() {
		assert!(indices.iter().copied().eq(0..ROWS_PER_FRAME));
	}
	let physical_rows: usize = frames.values().map(BTreeSet::len).sum();
	visit_order.dedup();
	assert_eq!(visit_order.len() == frames.len(), grouped);

	// Only this verification call contributes. Its charged set starts empty
	// even though persist_child also verified the intent.
	let allowance = slab.verifier_frame_allowance();
	assert_eq!(allowance.used(), 0);
	verifier_calls::watch(allowance);
	verify_owned_rows(
		&slab,
		&index,
		&intent,
		&SchemaGenerations::single(r.descriptor.clone()),
	)
	.await
	.unwrap();
	let calls = verifier_calls::take(allowance);
	let [stats] = calls.as_slice() else {
		panic!("expected one verification")
	};
	assert_eq!(allowance.used(), 0);
	assert!(allowance.peak() > 0);
	assert_eq!(stats.not_kept, 0);
	assert_eq!(stats.reads + stats.reused, n as u64);
	eprintln!(
		"ADR0166 rows={n} grouped={grouped} frames={} runs={} reads={} reused={} decoded={} evicted={} not_kept={} allowance_now={}",
		frames.len(),
		visit_order.len(),
		stats.reads,
		stats.reused,
		stats.rows_decoded,
		stats.evicted,
		stats.not_kept,
		allowance.used()
	);
	assert_eq!(
		(stats.reads, stats.rows_decoded),
		(frames.len() as u64, physical_rows as u64),
		"cold verification must read and decode each full frame once"
	);
}

#[tokio::test]
async fn four_frames_fit_the_charged_set() {
	check_reads(4, false).await;
}

#[tokio::test]
async fn twelve_frames_already_grouped_by_location() {
	check_reads(12, true).await;
}

#[tokio::test]
async fn twelve_interleaved_frames_are_each_decoded_once() {
	check_reads(12, false).await;
}
