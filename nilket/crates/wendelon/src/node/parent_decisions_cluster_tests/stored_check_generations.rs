//! DC-369: the chunk proof over a table with more than one recorded generation, and over a
//! version with two copies, where which copy is "the first" decides.
use super::delete_update_across_generations::alter;
use super::mixed_generation_reads::{Row, create, field, row, table, write};
use super::schema_unservable::with_column;
use super::stored_check_chunks::{key_of, one_by_one, together};
use super::*;

fn now_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64
}

/// A base over an altered table: rows written at the first generation, rows written at the
/// second, and rows of the first overwritten at the second. Proved together, as one by one.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_base_with_rows_of_two_generations_is_proved_together() {
	let (cluster, _, _) = ready().await;
	let g1 = table("stored_check", 0x6b);
	create(&cluster, &g1).await;
	let rows: Vec<Row> = (0..24)
		.map(|at| row([Some(&(100 + at).to_string()), Some("one")]))
		.collect();
	write(&cluster, &g1, &rows, "rows of the first generation").await;
	let g2 = with_column(&g1, field("note", DataType::Utf8, true));
	alter(&cluster, &g1, &g2).await;
	let rows: Vec<Row> = (0..24)
		.map(|at| row([Some(&(200 + at).to_string()), Some("two"), Some("n")]))
		.collect();
	write(&cluster, &g2, &rows, "rows of the second generation").await;
	// Updates over rows of the first generation, half with the new column NULL.
	let rows: Vec<Row> = (0..8)
		.map(|at| {
			let note = (at % 2 == 0).then_some("u");
			row([Some(&(100 + at).to_string()), Some("over"), note])
		})
		.collect();
	write(&cluster, &g2, &rows, "updates at the second generation").await;
	until_copies_sent(&cluster).await;
	jump_floor(&cluster, now_ms() + 60_000).await;
	until_active(&cluster, 1).await;
	let leader = cluster.leader().await;
	let node = NODES.into_iter().find(|node| *node != leader).unwrap();
	let index = cluster.node(node).slab.persistent_index().unwrap();
	let entries = index.base_entries(false).await.unwrap();
	assert_eq!(entries.len(), 48, "24 keys of each generation");
	assert_eq!(one_by_one(&cluster, node, &entries).await, Ok(()));
	let (answer, check) = together(&cluster, node, &entries).await;
	assert_eq!(answer, Ok(()));
	assert_eq!((check.chunks, check.chunks_one_by_one), (1, 0));
	assert_eq!(check.frames_read + check.copies_reused, 48);
	// And a refusal there is the one of one by one: an entry of each generation with another
	// digest.
	for at in [0, 47] {
		let mut other = entries.clone();
		other[at].row_digest[0] ^= 0xFF;
		let alone = one_by_one(&cluster, node, &other).await.unwrap_err();
		assert_eq!(alone, "a certified entry's stored content differs");
		let (answer, check) = together(&cluster, node, &other).await;
		assert_eq!(
			answer,
			Err(crate::network::data_server::certification::NotStored::Refused(alone))
		);
		assert_eq!((check.chunks, check.chunks_one_by_one), (1, 1));
	}
}

/// Two rows with equal content in a table without a primary key: each is listed as a second
/// copy of the other, before the version's own copy. Both copies carry the digest, so each
/// version is proved whichever copy is read first; for one of the two the copy listed first
/// lies behind the other. The rule of the first copy belongs to the copy listed first, not to
/// the copy read first.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_first_copy_is_the_first_listed_and_not_the_first_read() {
	let (cluster, leader, _) = ready().await;
	let appended = append_only::append_only_descriptor();
	cluster
		.node(leader)
		.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&appended),
		))
		.await
		.unwrap();
	until_settled(&cluster, &appended).await;
	let now = now_ms();
	for _ in 0..2 {
		let leader = cluster.leader().await;
		let meta = write_meta(&appended, 1, uuid_v7_at(now));
		assert_committed(
			&write_through(
				&cluster,
				leader,
				meta,
				named_rows(&appended, &[(7, "same")]),
			)
			.await,
			"one of two equal rows",
		);
	}
	until_copies_sent(&cluster).await;
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	let leader = cluster.leader().await;
	let node = NODES.into_iter().find(|node| *node != leader).unwrap();
	let slab = &cluster.node(node).slab;
	let entries = slab
		.persistent_index()
		.unwrap()
		.base_entries(false)
		.await
		.unwrap();
	assert_eq!(entries.len(), 2);
	assert_eq!(entries[0].row_digest, entries[1].row_digest, "equal rows");
	let own: Vec<_> = entries
		.iter()
		.map(|entry| {
			slab.version_locations(entry.tenant, key_of(entry), entry.hlc)
				.unwrap()[0]
		})
		.collect();
	assert_ne!(
		(own[0].slab_id, own[0].offset, own[0].record_row_index),
		(own[1].slab_id, own[1].offset, own[1].record_row_index),
		"two stored rows"
	);
	for (entry, other) in [(&entries[0], own[1]), (&entries[1], own[0])] {
		let mut listed = other;
		listed.hlc = entry.hlc;
		slab.list_location_for_test(entry.tenant, key_of(entry), listed, true);
	}
	assert_eq!(one_by_one(&cluster, node, &entries).await, Ok(()));
	let (answer, check) = together(&cluster, node, &entries).await;
	assert_eq!(answer, Ok(()));
	assert_eq!(
		(check.chunks, check.chunks_one_by_one),
		(1, 0),
		"proved together"
	);
	assert_eq!(check.frames_read + check.copies_reused, 4, "four copies");
}
