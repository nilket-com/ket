//! Wendelon ADR 0177: a source serves a child's repair fetch from the rows its verification
//! read. It decodes each stored frame of the child once, and the rows it holds for the answer
//! keep no frame alive.
//!
//! The controlled case: three nodes, every slab local, and one child of an AppendOnly
//! MultiRow table, so that one stored frame holds many of its rows. The child is written
//! while one replica refuses it; that replica then repairs it from a source over the wire.
//!
//! What is counted, at the source and for this child only: the frames the serving decoded
//! (its verification's included) and the bytes the rows held for the answer kept alive.
//! Counts, never time.

use super::append_only::{
	expect_multiset_everywhere, identity_of, single_child_append_only_descriptor,
};
use super::*;
use crate::network::data_server::repair::ServedFetch;

/// One child and what its sources served for it.
struct Repaired {
	rows: usize,
	/// The child's rows as the write encoded them, in bytes.
	write_bytes: usize,
	/// The distinct stored frames that hold the child's rows, at each node that took the
	/// write.
	frames: Vec<(u32, usize)>,
	served: Vec<ServedFetch>,
}

/// The distinct stored frames `(slab, offset)` that hold the table's rows at `node`.
async fn frames_at(cluster: &Cluster, node: u32, descriptor: &TableSchemaDescriptor) -> usize {
	let slab = &cluster.node(node).slab;
	let index = slab.persistent_index().unwrap();
	let mut frames = Vec::new();
	for intent in complete_intents(&index).await {
		for version in intent
			.manifest
			.iter()
			.filter(|version| version.table == descriptor.table_object_id)
		{
			let key = crate::schema::Identity::new(version.key_identity);
			for location in slab
				.version_locations(TenantId::ZERO, key, version.hlc)
				.unwrap()
			{
				let frame = (location.slab_id, location.offset);
				if !frames.contains(&frame) {
					frames.push(frame);
				}
			}
		}
	}
	frames.len()
}

/// Writes one child of `rows` rows of `width` bytes each while one replica refuses it, lets
/// that replica repair it over the wire, and checks that every node then reads the rows.
async fn repaired(rows: usize, width: usize) -> Repaired {
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, _) = ready_with(Cluster::start()).await;
	let descriptor = single_child_append_only_descriptor();
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&descriptor),
		))
		.await
		.unwrap();
	until_settled(&cluster, &descriptor).await;
	let values: Vec<String> = (0..rows)
		.map(|row| format!("{row:08}{}", "w".repeat(width - 8)))
		.collect();
	let rows: Vec<(i64, &str)> = values
		.iter()
		.enumerate()
		.map(|(id, value)| (id as i64, value.as_str()))
		.collect();
	let meta = write_meta(&descriptor, rows.len(), uuid_v7());
	let position = crate::consensus::decisions::delete_row_position(
		TenantId::ZERO,
		&descriptor,
		identity_of(&meta, 0),
	)
	.unwrap();
	let holder = cluster
		.node(leader)
		.state_machine
		.read_state(move |state| {
			state
				.decisions
				.as_ref()
				.unwrap()
				.lineages()
				.range(..=position)
				.next_back()
				.map(|(_, lineage)| lineage.holder.id)
				.unwrap()
		})
		.await;
	let lacking = *NODES.iter().find(|node| **node != holder).unwrap();
	let peer = |node: u32| cluster.node(node).data_server.decision_peer_for_test();
	peer(lacking).refuse_replicas.store(true, Release);
	let batch = named_rows(&descriptor, &rows);
	let write_bytes = crate::storage::multirow::encode_batch(&batch)
		.unwrap()
		.len();
	assert_committed(
		&write_through(&cluster, leader, meta, batch).await,
		"one child with one replica refusing",
	);
	let record = record_of(&cluster, key_of(&descriptor, &meta))
		.await
		.unwrap();
	assert_eq!(record.claim.children.len(), 1, "premise: one child");
	let mut frames = Vec::new();
	for node in NODES.into_iter().filter(|node| *node != lacking) {
		frames.push((node, frames_at(&cluster, node, &descriptor).await));
	}
	assert_eq!(
		frames_at(&cluster, lacking, &descriptor).await,
		0,
		"premise: the refusing replica stores nothing of the child"
	);
	// Only this child is armed, before the replica may repair, and its record is taken back.
	crate::network::data_server::repair::arm_served_fetch(record.claim_digest, 0);
	peer(lacking).refuse_replicas.store(false, Release);
	expect_multiset_everywhere(&cluster, &descriptor, &rows, "repaired over the wire").await;
	let served = crate::network::data_server::repair::take_served_fetch(record.claim_digest, 0);
	eprintln!(
		"repair serving: {} rows of {width} bytes, write {write_bytes} bytes, frames {frames:?}, served {served:?}",
		rows.len()
	);
	assert!(!served.is_empty(), "the lacking replica fetched this child");
	Repaired {
		rows: rows.len(),
		write_bytes,
		frames,
		served,
	}
}

/// A source decodes each frame of the child it serves once: its verification reads them, and
/// the serving reads none again, however many rows a frame holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_source_decodes_each_frame_of_the_child_it_serves_once() {
	let repaired = repaired(256, 2_000).await;
	let frames = repaired.frames[0].1;
	assert!(
		repaired.frames.iter().all(|(_, held)| *held == frames) && frames < repaired.rows,
		"premise: every source holds the child's {} rows in the same few frames: {:?}",
		repaired.rows,
		repaired.frames
	);
	for served in &repaired.served {
		assert_eq!(
			served.frame_decodes, frames,
			"the serving decoded {} frames for a child of {} rows in {frames} frame(s)",
			served.frame_decodes, repaired.rows
		);
	}
}

/// The rows a source holds for its answer are the child's own bytes: none of them keeps the
/// frame it was read from.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_rows_a_source_holds_for_its_answer_keep_no_frame() {
	let repaired = repaired(256, 2_000).await;
	let bound = 4 * repaired.write_bytes;
	for served in &repaired.served {
		assert!(
			served.kept_bytes <= bound,
			"the rows held for an answer of {} bytes kept {} bytes alive; four times the child's write is {bound}",
			served.row_bytes,
			served.kept_bytes
		);
	}
}

/// A child of many rows is repaired over the wire: 1,000 rows in a child near the section's
/// limit, which a source that reads a frame for each row does not serve within its bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_near_limit_child_of_many_rows_is_repaired_over_the_wire() {
	let repaired = repaired(1_000, 5_000).await;
	let section = crate::network::core::MAX_SECTION_BYTES as usize;
	assert!(
		repaired.write_bytes * 100 >= section * 95 && repaired.write_bytes <= section,
		"premise: a near-limit child ({} of {section})",
		repaired.write_bytes
	);
}
