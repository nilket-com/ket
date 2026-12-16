//! Wendelon ADR 0156 Amendment 3: a lost store is rebuilt from the survivors when its tables
//! hold rows of several schema generations, or are placed by a column.
//!
//! Every check compares whole rows, or whole certified entries with their positions, and a
//! rebuilt store must answer as the survivors do.

use super::*;
use crate::network::data_server::base_fetch::{
	MAX_PAGE_BYTES, MAX_ROW_PAGE_BYTES, ROW_PAGES, RowPage, SOURCES_AHEAD, TAMPERED_SOURCES, Tamper,
};
use crate::node::parent_decisions_cluster_tests::delete_update_across_generations::{
	alter, shut_down,
};
use crate::node::parent_decisions_cluster_tests::mixed_generation_durability::{
	Written, base_of, every_placement, now_ms, three_generations,
};
use crate::node::parent_decisions_cluster_tests::mixed_generation_reads::{
	Asked, Row, create, expect_answer, expect_rows, field, null, row, rows_of, sorted, table, write,
};
use crate::node::parent_decisions_cluster_tests::mixed_slab_offload::offload_everywhere;
use crate::node::parent_decisions_cluster_tests::multi_row_delete::identity_of;
use crate::node::parent_decisions_cluster_tests::offload::offload_cluster;
use crate::node::parent_decisions_cluster_tests::schema_unservable::with_column;
use crate::node::replacement_recovery::{CorrectionSide, INTERRUPT_CORRECTION};

/// `lost` stopped with its disk gone, and its replacement recorded and provisioned.
async fn lose_and_begin(cluster: &mut Cluster, lost: u32) -> NodeBootstrapConfig {
	cluster.stop(lost, true).await;
	let cfg = cluster.configs[&lost].clone();
	lose_disk(&cfg.data_dir);
	crate::crypto::test_support::enroll_root_artifact(
		&cluster.configs[NODES.iter().find(|id| **id != lost).unwrap()].data_dir,
		&cfg.data_dir,
	)
	.unwrap();
	let begun = decide(
		cluster,
		DecisionCommand::BeginReplacement {
			token: TOKEN,
			slot: lost,
		},
	)
	.await;
	assert!(
		matches!(begun, DecisionResult::ReplacementRecorded { .. }),
		"{begun:?}"
	);
	crate::node::provision_replacement_token(&cfg.data_dir, TOKEN).unwrap();
	cfg
}

async fn start(cluster: &Cluster, cfg: &NodeBootstrapConfig, lost: u32) -> ControlOnlyNode {
	ControlOnlyNode::bootstrap_with_provider(cfg.clone(), provider(cluster, lost))
		.await
		.unwrap()
}

/// The rebuilt store's base is a survivor's, entry for entry and position for position, and
/// every entry is stored.
async fn expect_the_survivors_base(cluster: &Cluster, lost: u32, control: &ControlOnlyNode) {
	let slab = control.recovery_storage().await.unwrap();
	let entries = base_of(&slab).await;
	assert!(!entries.is_empty(), "the certified base has entries");
	let survivor = *NODES.iter().find(|id| **id != lost).unwrap();
	assert_eq!(entries, base_of(&cluster.node(survivor).slab).await);
	for entry in &entries {
		crate::network::data_server::certification::entry_is_stored(
			&slab,
			&control.state_machine,
			entry,
		)
		.await
		.unwrap_or_else(|why| panic!("{entry:?}: {why}"));
	}
}

/// A lost follower of tables `written`, whose rows one generation of the base certifies, is
/// replaced: its base is the survivors', it serves every row exactly as they do, also after
/// a restart, and the next generation commits, which needs its report.
async fn a_lost_store_is_rebuilt_and_serves(
	mut cluster: Cluster,
	named: TableSchemaDescriptor,
	written: Vec<Written>,
) {
	let leader = cluster.leader().await;
	let lost = *NODES[1..].iter().find(|id| **id != leader).unwrap();
	let now = now_ms();
	jump_floor(&cluster, now + 60_000).await;
	until_active(&cluster, 1).await;
	for table in &written {
		let what = format!("{} before the loss", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}

	let cfg = lose_and_begin(&mut cluster, lost).await;
	ACTIVATION_ENABLED
		.lock()
		.unwrap()
		.insert(cfg.data_dir.clone());
	let control = start(&cluster, &cfg, lost).await;
	let recorded = until_recorded(&cluster, &control).await;
	assert_eq!(recorded.gid, 1);
	expect_the_survivors_base(&cluster, lost, &control).await;
	until_activated(&control).await;
	let store = control
		.recovery_storage()
		.await
		.unwrap()
		.persistent_index()
		.unwrap()
		.store_incarnation();
	control.hand_over().await.unwrap();
	cluster.reopen(lost).await;
	until_ready_as(&cluster, lost, store).await;
	for table in &written {
		let what = format!("{} once rebuilt", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}

	cluster.stop(lost, false).await;
	cluster.reopen(lost).await;
	until_ready_as(&cluster, lost, store).await;
	write_current(&cluster, &named, now + 120_000, 100, "after").await;
	let before = current_certificate(&cluster).await.unwrap().gid;
	jump_floor(&cluster, now + 200_000).await;
	until_active(&cluster, before + 1).await;
	for table in &written {
		let what = format!("{} at the next generation", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}
	shut_down(cluster).await;
}

/// Certified rows of three and four generations come back under every placement, with
/// tombstones of two generations among them and two generations of one Arrow schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_store_recovers_certified_rows_of_every_retained_generation() {
	let (cluster, _, named) = ready().await;
	let written = every_placement(&cluster).await;
	a_lost_store_is_rebuilt_and_serves(cluster, named, written).await;
}

/// A table placed by a column comes back although no position of it follows from a key, also
/// when it never had a second generation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_store_recovers_a_column_placed_table_of_one_generation() {
	let (cluster, _, named) = ready().await;
	let g1 = column_located();
	create(&cluster, &g1).await;
	let rows: Vec<Row> = (0..24)
		.map(|at: i64| row([Some(&(100 + at).to_string()), Some(&format!("{at:04}"))]))
		.collect();
	write(&cluster, &g1, &rows, "one generation").await;
	let written = Written {
		generations: vec![g1],
		stored: rows.clone(),
		read: rows,
	};
	a_lost_store_is_rebuilt_and_serves(cluster, named, vec![written]).await;
}

/// One slab of rows of three generations is offloaded by every member, without statistics
/// (wendelon ADR 0158). From the objects alone every member reads them exactly, also by a column
/// the first generation lacks, and the survivors rebuild a lost store.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_store_recovers_rows_of_every_generation_offloaded_in_one_object() {
	let (cluster, _, named, _root) = offload_cluster("mixed-generations").await;
	let written = three_generations(&cluster, table("tiered", 0x73), false, false).await;
	for node in NODES {
		assert!(
			cluster.node(node).slab.sealed_slab_ids().await.is_empty(),
			"premise: {node} holds every row in one active slab"
		);
	}
	let offloaded = offload_everywhere(&cluster, "rows of three generations").await;
	for (node, slab, statistics) in offloaded {
		assert!(!statistics, "{node} {slab:?}");
		assert!(
			!cluster
				.node(node)
				.slab
				.sealed_slab_ids()
				.await
				.contains(&slab),
			"premise: {node} reads {slab:?} from its object"
		);
	}
	let latest = written.latest();
	for is_null in [true, false] {
		let expected: Vec<Row> = written
			.read
			.iter()
			.filter(|row| row[2].is_none() == is_null)
			.cloned()
			.collect();
		assert_eq!(expected.len(), if is_null { 24 } else { 12 });
		let asked = Asked::of(null(latest, "note", is_null));
		let what = format!("note is null: {is_null}");
		expect_answer(&cluster, latest, &asked, &expected, &what).await;
	}
	a_lost_store_is_rebuilt_and_serves(cluster, named, vec![written]).await;
}

/// With nothing certified, every row is an accepted child's: a replacement repairs the
/// children of every generation, each stored as it was written.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lost_store_repairs_uncertified_children_of_every_retained_generation() {
	let (mut cluster, leader, _) = ready().await;
	let written = every_placement(&cluster).await;
	assert!(
		current_certificate(&cluster).await.is_none(),
		"premise: nothing is certified"
	);
	let lost = *NODES[1..].iter().find(|id| **id != leader).unwrap();
	let cfg = lose_and_begin(&mut cluster, lost).await;
	let control = start(&cluster, &cfg, lost).await;
	let recorded = until_recorded(&cluster, &control).await;
	assert_eq!(recorded.gid, 0);
	let slab = control.recovery_storage().await.unwrap();
	until_children_held(&cluster, &slab, lost).await;
	drop(slab);
	control.shutdown().await.unwrap();
	for table in &written {
		let what = &table.latest().table_name;
		let found = crate::node::recovered_rows_across(&cfg, &table.retained())
			.await
			.unwrap();
		assert!(
			found.unverified.is_empty(),
			"{what}: {:?}",
			found.unverified
		);
		// A deleted row's own version is stored too, beside its tombstone.
		let live: Vec<Row> = rows_of(&found.rows)
			.into_iter()
			.filter(|row| !deleted(table, row))
			.collect();
		assert_eq!(live, sorted(&table.stored), "{what}");
	}
	shut_down(cluster).await;
}

/// Whether `row` is one of the two rows [`three_generations`] deletes from `table`.
fn deleted(table: &Written, row: &Row) -> bool {
	let id = row[0].as_deref();
	["100", "200"].contains(&id.unwrap())
		&& !table.stored.iter().any(|kept| kept[0].as_deref() == id)
}

/// The two members that keep their stores, the one a replacement asks first before the other.
fn survivors(lost: u32) -> [u32; 2] {
	let mut survivors = NODES.iter().copied().filter(|id| *id != lost);
	let mut pair = [survivors.next().unwrap(), survivors.next().unwrap()];
	pair.sort_unstable();
	pair
}

/// Every table of `written` certified in generation 1, then a follower lost. Both survivors
/// record the pages with rows they are asked for.
async fn certified_then_lost(cluster: &mut Cluster) -> (u32, NodeBootstrapConfig) {
	let leader = cluster.leader().await;
	let lost = *NODES[1..].iter().find(|id| **id != leader).unwrap();
	jump_floor(cluster, now_ms() + 60_000).await;
	until_active(cluster, 1).await;
	for source in survivors(lost) {
		ROW_PAGES
			.lock()
			.unwrap()
			.insert(cluster.configs[&source].data_dir.clone(), Vec::new());
	}
	(lost, lose_and_begin(cluster, lost).await)
}

/// What `source` was asked for so far.
fn asked(cluster: &Cluster, source: u32) -> Vec<RowPage> {
	ROW_PAGES.lock().unwrap()[&cluster.configs[&source].data_dir].clone()
}

async fn until_met(what: &str, mut met: impl FnMut() -> bool) {
	let deadline = tokio::time::Instant::now() + BOUND;
	while !met() {
		assert!(tokio::time::Instant::now() < deadline, "never: {what}");
		tokio::time::sleep(TICK).await;
	}
}

/// The recovery staging of the store `control` recovers, in key order.
async fn staging_of(
	control: &ControlOnlyNode,
) -> Vec<crate::storage::index::certified_base::BaseEntry> {
	let slab = control.recovery_storage().await.unwrap();
	slab.persistent_index()
		.unwrap()
		.recovered_page(None, 4096)
		.await
		.unwrap()
}

/// Generations interleave in a page: each table takes one, whatever its rows' generations.
/// The source asked first answers only the first of them, so the rest come from the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn each_table_takes_one_page_and_a_source_lost_between_two_is_replaced() {
	let (mut cluster, _, _) = ready().await;
	let written = every_placement(&cluster).await;
	let (lost, cfg) = certified_then_lost(&mut cluster).await;
	let [first, second] = survivors(lost);
	TAMPERED_SOURCES.lock().unwrap().insert(
		cluster.configs[&first].data_dir.clone(),
		Tamper::FirstRowsOnly,
	);
	let control = start(&cluster, &cfg, lost).await;
	until_recorded(&cluster, &control).await;
	expect_the_survivors_base(&cluster, lost, &control).await;
	let answered = |source| -> Vec<RowPage> {
		asked(&cluster, source)
			.into_iter()
			.filter(|page| page.answered.is_some())
			.collect()
	};
	let (from_first, from_second) = (answered(first), answered(second));
	assert_eq!(from_first.len(), 1, "{from_first:?}");
	assert_eq!(from_first[0].after, None);
	assert_eq!(from_second.len(), written.len() - 1, "{from_second:?}");
	let entries: usize = from_first
		.iter()
		.chain(&from_second)
		.map(|page| page.answered.unwrap().0)
		.sum();
	let survivor = base_of(&cluster.node(second).slab).await;
	assert_eq!(entries, survivor.len(), "each entry is sent once");
	control.shutdown().await.unwrap();
	shut_down(cluster).await;
}

/// The source asked first gives column-placed rows another position in their chunk, which the
/// certificate cannot tell. Whatever stops recovery around the correction, the base is
/// published with the positions the rows themselves have:
/// - while both sources are one added column ahead, every page with rows is refused, asked for
///   again at the same cursor, and neither the staging nor the store changes;
/// - stopped just before the correction, the staging is still wrong; just after, it is right.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_wrong_staged_position_is_corrected_whatever_stops_recovery() {
	let (mut cluster, _, _) = ready().await;
	three_generations(&cluster, column_located(), false, false).await;
	let (lost, cfg) = certified_then_lost(&mut cluster).await;
	let sources = survivors(lost);
	let right = base_of(&cluster.node(sources[1]).slab).await;
	TAMPERED_SOURCES.lock().unwrap().insert(
		cluster.configs[&sources[0]].data_dir.clone(),
		Tamper::MovedPosition,
	);
	let wrong: Vec<_> = right
		.iter()
		.map(|entry| crate::storage::index::certified_base::BaseEntry {
			position: entry.position ^ 1,
			..*entry
		})
		.collect();
	for source in sources {
		SOURCES_AHEAD
			.lock()
			.unwrap()
			.insert(cluster.configs[&source].data_dir.clone());
	}

	let control = start(&cluster, &cfg, lost).await;
	until_met("three passes over both sources", || {
		sources
			.iter()
			.all(|source| asked(&cluster, *source).len() >= 3)
	})
	.await;
	for source in sources {
		let asked = asked(&cluster, source);
		assert!(
			asked
				.iter()
				.all(|page| page.after.is_none() && page.answered.is_some()),
			"{asked:?}"
		);
	}
	assert_eq!(staging_of(&control).await, wrong);
	{
		let slab = control.recovery_storage().await.unwrap();
		for entry in &right {
			let key = crate::schema::Identity::new(entry.key_identity);
			let stored = slab
				.version_locations(entry.tenant, key, entry.hlc)
				.unwrap();
			assert!(stored.is_empty(), "nothing of a refused page is stored");
		}
	}
	assert!(recovery_record(&cluster).await.is_none());

	let interrupt = |side| {
		let reached = Arc::new(tokio::sync::Notify::new());
		INTERRUPT_CORRECTION
			.lock()
			.unwrap()
			.insert(cfg.data_dir.clone(), (side, reached.clone()));
		reached
	};
	let reached = interrupt(CorrectionSide::Before);
	for source in sources {
		SOURCES_AHEAD
			.lock()
			.unwrap()
			.remove(&cluster.configs[&source].data_dir);
	}
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the correction was reached");
	assert_eq!(staging_of(&control).await, wrong);
	control.shutdown().await.unwrap();

	let reached = interrupt(CorrectionSide::After);
	let control = start(&cluster, &cfg, lost).await;
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the correction was made");
	assert_eq!(staging_of(&control).await, right);
	control.shutdown().await.unwrap();

	INTERRUPT_CORRECTION.lock().unwrap().remove(&cfg.data_dir);
	let control = start(&cluster, &cfg, lost).await;
	until_recorded(&cluster, &control).await;
	expect_the_survivors_base(&cluster, lost, &control).await;
	control.shutdown().await.unwrap();
	let control = start(&cluster, &cfg, lost).await;
	expect_the_survivors_base(&cluster, lost, &control).await;
	control.shutdown().await.unwrap();
	shut_down(cluster).await;
}

/// Rows near the frame reader's section cap come back, through that reader:
/// - one over the normal page with others after it: its page is asked for again at the cap, at
///   the same cursor, and holds no more than fits;
/// - one of generation 1 that fits the cap only without the columns added since: it is sent by
///   itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rows_near_the_section_cap_are_recovered() {
	let (mut cluster, leader, _) = ready().await;
	let cap = crate::network::core::MAX_SECTION_BYTES as usize;
	let large = table("recovered_large", 0x72);
	create(&cluster, &large).await;
	// The row over a normal page is the first of its table, so others follow it.
	let mut ids: Vec<i64> = (1..=4).collect();
	ids.sort_by_key(|id| identity_of(&cluster, leader, &large, *id));
	for (at, id) in ids.iter().enumerate() {
		let bytes = if at == 0 {
			MAX_PAGE_BYTES as usize + 100 * 1024
		} else {
			1100 * 1024
		};
		let value = "x".repeat(bytes);
		write(
			&cluster,
			&large,
			&[row([Some(&id.to_string()), Some(&value)])],
			"a large row",
		)
		.await;
	}

	let narrow = table("recovered_widened", 0x73);
	create(&cluster, &narrow).await;
	// As sent alone it is just within the cap.
	let value = "y".repeat(cap - 2048);
	write(
		&cluster,
		&narrow,
		&[row([Some("1"), Some(&value)])],
		"a row just within the cap",
	)
	.await;
	let mut wide = narrow.clone();
	for added in 0..24 {
		let next = with_column(
			&wide,
			field(&format!("added_{added:02}"), DataType::Utf8, true),
		);
		alter(&cluster, &wide, &next).await;
		wide = next;
	}

	let (lost, cfg) = certified_then_lost(&mut cluster).await;
	let control = start(&cluster, &cfg, lost).await;
	until_recorded(&cluster, &control).await;
	expect_the_survivors_base(&cluster, lost, &control).await;
	let asked = asked(&cluster, survivors(lost)[0]);
	assert!(
		asked
			.iter()
			.filter_map(|page| page.answered)
			.all(|(_, bytes)| bytes <= cap),
		"{asked:?}"
	);
	// Each retry names the cursor of the refusal before it.
	let retried: Vec<_> = asked
		.windows(2)
		.filter(|pair| pair[0].answered.is_none())
		.collect();
	assert_eq!(retried.len(), 2, "{asked:?}");
	for pair in &retried {
		assert_eq!(pair[0].max_bytes, MAX_PAGE_BYTES);
		assert_eq!(pair[1].max_bytes, MAX_ROW_PAGE_BYTES);
		assert_eq!(pair[0].after, pair[1].after);
		assert!(pair[1].answered.is_some());
	}
	let sizes: Vec<usize> = retried
		.iter()
		.map(|pair| pair[1].answered.unwrap().1)
		.collect();
	assert!(sizes.iter().all(|bytes| *bytes > MAX_PAGE_BYTES as usize));
	control.shutdown().await.unwrap();
	shut_down(cluster).await;
}

/// The parents of `table`, counted in decision order, of which `node` owes a child it does
/// not hold complete.
async fn parents_lacking_at(cluster: &Cluster, node: u32, table: TableObjectId) -> Vec<usize> {
	let owed = cluster
		.node(node)
		.state_machine
		.read_state(move |state| {
			let mut parents: Vec<(u64, u64)> = state
				.decisions
				.as_ref()
				.unwrap()
				.bodies()
				.values()
				.filter(|body| {
					crate::network::data_server::child_writes::parent_table(
						body.claim.key.namespace,
					) == table
				})
				.filter_map(|body| match body.status {
					crate::consensus::decisions::ParentStatus::Accepted { dec } => {
						Some((dec, body.rsv))
					}
					_ => None,
				})
				.collect();
			parents.sort_unstable();
			crate::node::replacement_recovery::owed_children(state, node, 0, u64::MAX)
				.into_iter()
				.filter_map(|child| {
					let at = parents.iter().position(|(_, rsv)| *rsv == child.rsv)?;
					Some((at, child.rsv, child.ordinal))
				})
				.collect::<Vec<_>>()
		})
		.await;
	let index = cluster.node(node).slab.persistent_index().unwrap();
	let mut lacking = std::collections::BTreeSet::new();
	for (at, rsv, ordinal) in owed {
		let complete = index
			.parent_intent(rsv, ordinal)
			.await
			.unwrap()
			.is_some_and(|intent| {
				intent.state == crate::storage::index::parent_intents::ParentIntentState::Complete
			});
		if !complete {
			lacking.insert(at);
		}
	}
	lacking.into_iter().collect()
}

/// A running member that missed the writes of three generations, and a DELETE before the first
/// ALTER, repairs them all, although every caller names the table's latest generation: for two
/// tables a read repairs them, for the two others certification does, before anyone reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_running_member_repairs_children_of_every_retained_generation() {
	use std::sync::atomic::Ordering::Release;
	let (cluster, leader, _) = ready().await;
	let lacking = *NODES.iter().find(|id| **id != leader).unwrap();
	let refuse = cluster
		.node(lacking)
		.data_server
		.decision_peer_for_test()
		.refuse_replicas
		.clone();
	refuse.store(true, Release);
	let written = every_placement(&cluster).await;
	for table in &written {
		let lacks = parents_lacking_at(&cluster, lacking, table.latest().table_object_id).await;
		// Parent 0 is the write at generation 1, and parent 1 that table's DELETE at
		// generation 1 or the write at generation 2.
		assert!(
			lacks.starts_with(&[0, 1]),
			"premise: {} lacks {lacks:?}",
			table.latest().table_name
		);
	}
	refuse.store(false, Release);
	let (read, certified) = written.split_at(2);
	for table in read {
		let what = format!("{} repaired by reads", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
		let lacks = parents_lacking_at(&cluster, lacking, table.latest().table_object_id).await;
		assert_eq!(lacks, [0; 0], "{what}");
	}
	jump_floor(&cluster, now_ms() + 60_000).await;
	until_active(&cluster, 1).await;
	assert_eq!(
		base_of(&cluster.node(lacking).slab).await,
		base_of(&cluster.node(leader).slab).await
	);
	for table in certified.iter().chain(read) {
		let what = format!("{} once certified", table.latest().table_name);
		expect_rows(&cluster, table.latest(), &table.read, &what).await;
	}
	shut_down(cluster).await;
}
