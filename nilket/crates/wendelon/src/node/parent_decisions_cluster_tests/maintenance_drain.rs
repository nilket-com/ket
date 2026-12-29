//! DC-296: the decision maintenance pass across the maintenance stop.
//!
//! The loop checks the stop at its head, and a proposal's wait is cut by it (ADR 0707). A
//! certification build admitted before the stop observes it too: before it begins, between
//! its proofs and before it stages. Seeing it, the build returns nothing to report through
//! its step's ordinary path, so the lifecycle permit completes and the close is orderly.
//!
//! - a step admitted before the stop and released after it builds and stages nothing;
//! - a build stopped between two children's proofs proves nothing more and stages nothing;
//! - a step already at its report when the stop comes is not disturbed (it builds nothing
//!   more and submits nothing).
//!
//! The ordinary pass with no stop is `maintenance_step::a_certifying_pass_selects_its_phases_in_order`.
//!
//! DC-339: a stop that arrives inside a pass over the whole base. The pass is held at its
//! first row, the stop is set and seen, and the pass is released; it may then visit at most
//! `ROWS_AFTER_STOP` more rows:
//!
//! - the stage's read-back of its provisional rows;
//! - the hash of the whole base in `publish_overlap`.
//!
//! Each has a control with the same hold and no stop.

use super::*;
use crate::network::data_server::child_writes::PauseStage;

#[path = "maintenance_drain/passes.rs"]
mod passes;

const PROMPT_CLOSE: std::time::Duration = std::time::Duration::from_secs(10);

/// A multi-row table whose preload can form more than one certified-base page.
async fn dc339_large_ready() -> (Cluster, u32, TableSchemaDescriptor) {
	dc339_large_table(Cluster::start().await).await
}

async fn dc339_large_table(cluster: Cluster) -> (Cluster, u32, TableSchemaDescriptor) {
	let descriptor = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x73; 16]),
		1,
		"analytics",
		"dc339_large",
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
	(cluster, leader, descriptor)
}

/// DC-339: a stop observed between two durable stage pages must keep the
/// second page from committing and let the maintenance owner close cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_large_certify_stage_stops_between_pages() {
	use crate::storage::index::certified_base::BasePagePause;
	let (mut cluster, leader, descriptor) = dc339_large_ready().await;
	let server = cluster.node(leader).data_server.clone();
	let index = cluster.node(leader).slab.persistent_index().unwrap();
	let ids = (1..=3_072i64).collect::<Vec<_>>();
	for chunk in ids.chunks(1_024) {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, chunk.len(), uuid_v7()),
				rows(&descriptor, chunk),
			)
			.await,
			"DC-339 large stage rows",
		);
	}
	let pages_at_arm = index
		.write_tx_budget
		.snapshot()
		.iter()
		.filter(|row| row.phase == "stage")
		.count();
	let (reached, arrived) = std::sync::mpsc::channel();
	let (release, resume) = std::sync::mpsc::channel();
	*index.stage_page_pause.lock().unwrap() = Some(BasePagePause {
		reached,
		release: resume,
	});
	make_due_target(&cluster).await;
	let arrived = tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap();
	if arrived.is_err() {
		let _ = release.send(());
		panic!("DC-339 premise: stage did not pause after its first page");
	}
	let pages_before = index
		.write_tx_budget
		.snapshot()
		.iter()
		.filter(|row| row.phase == "stage")
		.count();
	let (cursor, provisional) = index.stage_progress_for_test().await.unwrap();
	eprintln!(
		"DC339_PAGE_PREMISE arm={pages_at_arm} first={pages_before} cursor={cursor} provisional={provisional} total={}",
		ids.len()
	);
	if pages_before <= pages_at_arm
		|| cursor == 0
		|| cursor >= ids.len() as u64
		|| provisional != cursor
	{
		let _ = release.send(());
		panic!("DC339 page-pause or remaining-page premise failed");
	}
	let mut stop = server.decision_maintenance_stop();
	drop(server);
	let node = take_node(&mut cluster, leader);
	let closing = tokio::spawn(node.shutdown());
	let visible = tokio::time::timeout(BOUND, stop.wait_for(|stopping| *stopping)).await;
	let _ = release.send(());
	visible.expect("DC-339 stop becomes visible").unwrap();
	let result = tokio::time::timeout(std::time::Duration::from_secs(30), closing)
		.await
		.expect("DC-339 close is bounded")
		.unwrap();
	let pages_after = index
		.write_tx_budget
		.snapshot()
		.iter()
		.filter(|row| row.phase == "stage")
		.count();
	eprintln!("DC339 stage pages before={pages_before} after={pages_after} close={result:?}");
	assert_eq!(
		pages_after, pages_before,
		"a stage page committed after stop"
	);
	result.expect("DC-339 close is clean");
	assert!(clean_shutdown_recorded(&cluster, leader));
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// DC-339: after the final page and readback verification, a visible stop
/// must prevent publication of the candidate and allow a clean close.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_large_certify_stage_stops_before_publication() {
	use crate::storage::index::certified_base::BasePagePause;
	let (mut cluster, leader, descriptor) = dc339_large_ready().await;
	let server = cluster.node(leader).data_server.clone();
	let index = cluster.node(leader).slab.persistent_index().unwrap();
	let ids = (1..=3_072i64).collect::<Vec<_>>();
	for chunk in ids.chunks(1_024) {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, chunk.len(), uuid_v7()),
				rows(&descriptor, chunk),
			)
			.await,
			"DC-339 publish stage rows",
		);
	}
	let publications_at_arm = index
		.write_tx_budget
		.snapshot()
		.iter()
		.filter(|row| row.phase == "stage" && row.publication)
		.count();
	let (reached, arrived) = std::sync::mpsc::channel();
	let (release, resume) = std::sync::mpsc::channel();
	*index.stage_publish_pause.lock().unwrap() = Some(BasePagePause {
		reached,
		release: resume,
	});
	make_due_target(&cluster).await;
	let arrived = tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap();
	if arrived.is_err() {
		let _ = release.send(());
		panic!("DC-339 premise: stage did not pause before publication");
	}
	let (cursor, provisional) = index.stage_progress_for_test().await.unwrap();
	let staged_before = index.base_meta().await.unwrap().staged;
	eprintln!(
		"DC339_PUBLISH_PREMISE cursor={cursor} provisional={provisional} total={} staged_before={}",
		ids.len(),
		staged_before.is_some()
	);
	if cursor != ids.len() as u64 || provisional != cursor || staged_before.is_some() {
		let _ = release.send(());
		panic!("DC339 complete-cursor or unpublished premise failed");
	}
	let mut stop = server.decision_maintenance_stop();
	drop(server);
	let node = take_node(&mut cluster, leader);
	let closing = tokio::spawn(node.shutdown());
	let visible = tokio::time::timeout(BOUND, stop.wait_for(|stopping| *stopping)).await;
	let _ = release.send(());
	visible.expect("DC-339 stop becomes visible").unwrap();
	let result = tokio::time::timeout(std::time::Duration::from_secs(30), closing)
		.await
		.expect("DC-339 close is bounded")
		.unwrap();
	let publications_after = index
		.write_tx_budget
		.snapshot()
		.iter()
		.filter(|row| row.phase == "stage" && row.publication)
		.count();
	eprintln!(
		"DC339_PUBLICATION before={publications_at_arm} after={publications_after} close={result:?}"
	);
	assert_eq!(
		publications_after, publications_at_arm,
		"candidate published after stop"
	);
	result.expect("DC-339 close is clean");
	assert!(clean_shutdown_recorded(&cluster, leader));
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// DC-339 acceptance limit, declared with the RED: once the maintenance stop is visible, a
/// pass over the whole base visits at most this many more rows.
const ROWS_AFTER_STOP: usize = 1_024;
/// The rows of the watched base: eight times the limit, so that a pass which runs to its end
/// is far past it.
const WATCHED_ROWS: usize = 8 * ROWS_AFTER_STOP;

fn stage_publications(index: &crate::storage::index::PersistentLocalIndex) -> usize {
	index
		.write_tx_budget
		.snapshot()
		.iter()
		.filter(|row| row.phase == "stage" && row.publication)
		.count()
}

fn stage_transactions(index: &crate::storage::index::PersistentLocalIndex) -> usize {
	index
		.write_tx_budget
		.snapshot()
		.iter()
		.filter(|row| row.phase == "stage")
		.count()
}

/// DC-339 RED: a stop that arrives while the stage reads its provisional rows back must end
/// the read-back within `ROWS_AFTER_STOP` rows, publish nothing and let the close be clean.
/// The read-back is held at its first row, whatever the size of the base.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_stage_readback_ends_it_within_the_row_limit() {
	stage_readback_under_watch(true).await;
}

/// Control: the same hold with no stop. The read-back visits every row and the candidate is
/// published, so the watch counts the real pass and the hold harms nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_held_stage_readback_with_no_stop_visits_every_row_and_publishes() {
	stage_readback_under_watch(false).await;
}

async fn stage_readback_under_watch(stop_it: bool) {
	let (mut cluster, leader, descriptor) = dc339_large_ready().await;
	let server = cluster.node(leader).data_server.clone();
	let index = cluster.node(leader).slab.persistent_index().unwrap();
	let ids = (1..=WATCHED_ROWS as i64).collect::<Vec<_>>();
	for chunk in ids.chunks(1_024) {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, chunk.len(), uuid_v7()),
				rows(&descriptor, chunk),
			)
			.await,
			"DC-339 read-back rows",
		);
	}
	let publications_at_arm = stage_publications(&index);
	let watch = index.stage_readback_watch.clone();
	let (arrived, release) = watch.arm();
	make_due_target(&cluster).await;
	let arrived = tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap();
	if arrived.is_err() {
		drop(release);
		panic!("DC-339 premise: the stage did not reach its read-back");
	}
	let (pass_rows, visits_at_hold) = (watch.rows(), watch.visits());
	let (cursor, provisional) = index.stage_progress_for_test().await.unwrap();
	let staged_before = index.base_meta().await.unwrap().staged;
	eprintln!(
		"DC339_READBACK_PREMISE rows={pass_rows} visits_at_hold={visits_at_hold} cursor={cursor} provisional={provisional} staged_before={} publications_at_arm={publications_at_arm}",
		staged_before.is_some()
	);
	if pass_rows != ids.len()
		|| visits_at_hold != 1
		|| cursor != pass_rows as u64
		|| provisional != cursor
		|| staged_before.is_some()
		|| stage_publications(&index) != publications_at_arm
	{
		drop(release);
		panic!("DC339 read-back premise failed");
	}
	if !stop_it {
		drop(server);
		release.send(()).unwrap();
		tokio::time::timeout(BOUND, async {
			while stage_publications(&index) == publications_at_arm {
				tokio::time::sleep(std::time::Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("DC-339 control: the candidate is published");
		let visited = watch.visits() - visits_at_hold;
		eprintln!("DC339_READBACK_CONTROL rows={pass_rows} visited_after_release={visited}");
		assert_eq!(
			visited,
			pass_rows - 1,
			"the watch counts every row of the read-back"
		);
		assert_eq!(stage_publications(&index), publications_at_arm + 1);
		drop(index);
		for node in cluster.nodes {
			let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
		}
		return;
	}
	let mut stop = server.decision_maintenance_stop();
	drop(server);
	let node = take_node(&mut cluster, leader);
	let closing = tokio::spawn(node.shutdown());
	let visible = tokio::time::timeout(BOUND, stop.wait_for(|stopping| *stopping)).await;
	let _ = release.send(());
	visible.expect("DC-339 stop becomes visible").unwrap();
	let result = tokio::time::timeout(std::time::Duration::from_secs(30), closing)
		.await
		.expect("DC-339 close is bounded")
		.unwrap();
	let visited = watch.visits() - visits_at_hold;
	let publications_after = stage_publications(&index);
	let clean = clean_shutdown_recorded(&cluster, leader);
	eprintln!(
		"DC339_READBACK_STOP rows={pass_rows} visited_after_stop={visited} limit={ROWS_AFTER_STOP} publications_before={publications_at_arm} publications_after={publications_after} close={result:?} clean={clean}"
	);
	drop(index);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
	assert_eq!(
		publications_after, publications_at_arm,
		"candidate published after stop"
	);
	result.expect("DC-339 close is clean");
	assert!(clean, "DC-339 close recorded clean");
	// Last, so that every assertion above has run before it.
	assert!(
		visited <= ROWS_AFTER_STOP,
		"DC339_READBACK_RAN_ON: the read-back visited {visited} more rows after the stop, of {pass_rows}; the limit is {ROWS_AFTER_STOP}"
	);
}

/// DC-339 RED: a stop that arrives while `publish_overlap` hashes the whole base must end
/// the hash within `ROWS_AFTER_STOP` rows, stage and report nothing and let the close be
/// clean. The hash is held at its first row, whatever the size of the base.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_overlap_hash_ends_it_within_the_row_limit() {
	overlap_hash_under_watch(true).await;
}

/// Control: the same hold with no stop. The hash visits every row and the candidate is
/// staged, so the watch counts the real pass and the hold harms nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_held_overlap_hash_with_no_stop_visits_every_row_and_stages() {
	overlap_hash_under_watch(false).await;
}

/// A follower activates a generation whose paged reclaim is parked, so the next target's
/// proof is the read-only one, made beside the reclaim and published by `publish_overlap`
/// once the reclaim has drained (the DC-347 fixture's order).
async fn overlap_hash_under_watch(stop_it: bool) {
	use crate::storage::index::certified_base::{BasePagePause, BaseReclaimLimits};
	let time = crate::node::test_time::TestTime::new();
	let cluster = {
		let time = time.clone();
		Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			cfg.parent_decisions_retention_window = std::time::Duration::from_secs(604_800);
			None
		})
		.await
	};
	let (mut cluster, leader, descriptor) = dc339_large_table(cluster).await;
	let id = *NODES.iter().find(|&&n| n != leader).unwrap();
	let index = cluster.node(id).slab.persistent_index().unwrap();
	index.set_base_reclaim_limits_for_test(BaseReclaimLimits {
		rows_per_page: 2_048,
		pages_per_burst: 1,
	});
	let ids = (1..=WATCHED_ROWS as i64).collect::<Vec<_>>();
	for chunk in ids.chunks(1_024) {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, chunk.len(), uuid_v7()),
				rows(&descriptor, chunk),
			)
			.await,
			"DC-339 overlap base rows",
		);
	}
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let floor = now + 60_000;
	jump_floor(&cluster, floor).await;
	// Every member holds the whole base under one settled generation, with no reclaim owed.
	let base_gid = tokio::time::timeout(BOUND, async {
		loop {
			let mut agreed = None;
			let mut settled = true;
			for member in NODES {
				let member_node = cluster.node(member);
				let member_index = member_node.slab.persistent_index().unwrap();
				let active = member_index.base_meta().await.unwrap().active_gid;
				let committed = member_node
					.state_machine
					.read_state(move |state| {
						state.decisions.as_ref().is_some_and(|decisions| {
							decisions.generations().pending.is_none()
								&& decisions.generations().current_gid() == active
						})
					})
					.await;
				if !committed
					|| active == 0
					|| member_index.base_entries(false).await.unwrap().len() != WATCHED_ROWS
					|| member_index.pending_base_work().await.unwrap()
					|| member_index.base_meta().await.unwrap().active_gid != active
					|| agreed.is_some_and(|gid| gid != active)
				{
					settled = false;
					break;
				}
				agreed = Some(active);
			}
			if let (true, Some(gid)) = (settled, agreed) {
				break gid;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC-339 premise: the whole base settles under one generation");
	let (reclaim_gid, overlap_gid) = (base_gid + 1, base_gid + 2);
	let (reached, parked) = std::sync::mpsc::channel();
	let (release_reclaim, resume) = std::sync::mpsc::channel();
	*index.reclaim_page_hold.lock().unwrap() = Some(BasePagePause {
		reached,
		release: resume,
	});
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 1)),
			named_rows(&descriptor, &[(1, "b")]),
		)
		.await,
		"DC-339 reclaim generation",
	);
	until_copies_sent(&cluster).await;
	jump_floor(&cluster, floor + 120_000).await;
	tokio::task::spawn_blocking(move || parked.recv_timeout(BOUND))
		.await
		.unwrap()
		.expect("DC-339 premise: a reclaim page is parked");
	until_active(&cluster, reclaim_gid).await;
	assert_eq!(
		index.base_meta().await.unwrap().active_gid,
		reclaim_gid,
		"DC-339 premise: the reclaim generation is active"
	);
	assert!(
		index.pending_base_work().await.unwrap(),
		"DC-339 premise: its reclaim is owed"
	);
	let server = cluster.node(id).data_server.clone();
	let watch = server.decision_peer_for_test().overlap_hash_watch.clone();
	let reports = server.decision_peer_for_test().dc341_reports.clone();
	let mut stop = server.decision_maintenance_stop();
	drop(server);
	let (arrived, release) = watch.arm();
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 120_001)),
			named_rows(&descriptor, &[(1, "c")]),
		)
		.await,
		"DC-339 successor",
	);
	until_copies_sent(&cluster).await;
	jump_floor(&cluster, floor + 240_000).await;
	tokio::time::timeout(BOUND, async {
		while !cluster
			.node(id)
			.state_machine
			.read_state(move |state| {
				state.decisions.as_ref().is_some_and(|decisions| {
					let gens = decisions.generations();
					gens.current_gid() == reclaim_gid
						&& gens.pending.as_ref().is_some_and(|pending| {
							pending.target.predecessor_gid == reclaim_gid
								&& pending.target.gid == overlap_gid
								&& !pending.reports.contains_key(&id)
						})
				})
			})
			.await
		{
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("DC-339 premise: the successor target is pending");
	assert!(
		index.pending_base_work().await.unwrap(),
		"DC-339 premise: the successor is admitted beside the reclaim"
	);
	release_reclaim
		.send(())
		.expect("DC-339 release the reclaim");
	let arrived = tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap();
	if arrived.is_err() {
		drop(release);
		panic!("DC-339 premise: publish_overlap did not reach its hash");
	}
	let (pass_rows, visits_at_hold) = (watch.rows(), watch.visits());
	let stage_at_hold = stage_transactions(&index);
	let reports_at_hold = reports.lock().unwrap().len();
	let meta = index.base_meta().await.unwrap();
	eprintln!(
		"DC339_HASH_PREMISE rows={pass_rows} visits_at_hold={visits_at_hold} active_gid={} staged_before={} stage_transactions={stage_at_hold} reports={reports_at_hold}",
		meta.active_gid,
		meta.staged.is_some()
	);
	if pass_rows < WATCHED_ROWS
		|| visits_at_hold != 1
		|| meta.active_gid != reclaim_gid
		|| meta.staged.is_some()
	{
		drop(release);
		panic!("DC339 overlap hash premise failed");
	}
	if !stop_it {
		release.send(()).unwrap();
		tokio::time::timeout(BOUND, async {
			while stage_transactions(&index) == stage_at_hold {
				tokio::time::sleep(std::time::Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("DC-339 control: the overlap candidate is staged");
		let visited = watch.visits() - visits_at_hold;
		eprintln!("DC339_HASH_CONTROL rows={pass_rows} visited_after_release={visited}");
		assert_eq!(
			visited,
			pass_rows - 1,
			"the watch counts every row of the hash"
		);
		drop(index);
		for node in cluster.nodes {
			let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
		}
		return;
	}
	let mut closing = Box::pin(cluster.close_with_result(id));
	tokio::select! {
		result = &mut closing => {
			drop(release);
			panic!("DC-339 premise: the close ended while the hash was held: {result:?}");
		},
		observed = stop.wait_for(|stopping| *stopping) => {
			observed.expect("DC-339 stop signal");
		},
	}
	let _ = release.send(());
	let (result, clean) = tokio::time::timeout(BOUND, closing)
		.await
		.expect("DC-339 close is bounded");
	let visited = watch.visits() - visits_at_hold;
	let stage_after = stage_transactions(&index);
	let reports_after = reports.lock().unwrap().len();
	eprintln!(
		"DC339_HASH_STOP rows={pass_rows} visited_after_stop={visited} limit={ROWS_AFTER_STOP} stage_transactions_before={stage_at_hold} stage_transactions_after={stage_after} reports_before={reports_at_hold} reports_after={reports_after} close={result:?} clean={clean}"
	);
	drop(index);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
	assert_eq!(stage_after, stage_at_hold, "a stage transaction after stop");
	assert_eq!(reports_after, reports_at_hold, "a report after stop");
	result.expect("DC-339 close is clean");
	assert!(clean, "DC-339 close recorded clean");
	// Last, so that every assertion above has run before it.
	assert!(
		visited <= ROWS_AFTER_STOP,
		"DC339_HASH_RAN_ON: the hash visited {visited} more rows after the stop, of {pass_rows}; the limit is {ROWS_AFTER_STOP}"
	);
}

/// `rows` single-row writes through the leader, then a floor jump that makes a generation
/// target due.
async fn rows_then_a_due_target(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	rows: i64,
) {
	rows_before_due_target(cluster, leader, descriptor, rows).await;
	make_due_target(cluster).await;
}

async fn rows_before_due_target(
	cluster: &Cluster,
	leader: u32,
	descriptor: &TableSchemaDescriptor,
	rows: i64,
) {
	for id in 1..=rows {
		assert_committed(
			&write_through(
				cluster,
				leader,
				write_meta(descriptor, 1, uuid_v7()),
				named_rows(descriptor, &[(id, "a")]),
			)
			.await,
			"a row",
		);
	}
}

async fn make_due_target(cluster: &Cluster) {
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	jump_floor(cluster, now + 60_000).await;
}

/// Whether any remaining member applied `leader`'s report for the pending target.
async fn report_applied_anywhere(cluster: &Cluster, leader: u32) -> bool {
	for node in &cluster.nodes {
		let applied = node
			.state_machine
			.read_state(move |state| {
				state
					.decisions
					.as_ref()
					.and_then(|decisions| decisions.generations().pending.as_ref())
					.is_some_and(|pending| pending.reports.contains_key(&leader))
			})
			.await;
		if applied {
			return true;
		}
	}
	false
}

fn clean_shutdown_recorded(cluster: &Cluster, leader: u32) -> bool {
	cluster.configs[&leader]
		.data_dir
		.join("CLEAN_SHUTDOWN")
		.exists()
}

/// The leader's step is held at its permit while a target waits for its report. The
/// maintenance stop is set and seen, and only then is the step released. It builds nothing
/// and stages nothing; its permit completes and the close is orderly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_certification_step_admitted_before_the_stop_builds_nothing_after_it() {
	admitted_before_stop(false).await;
}

/// The pending target can apply after the first held step's read. That step
/// must remain held while the fixture takes a fresh view of the target.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pending_target_applied_after_the_first_pause_read_does_not_escape() {
	admitted_before_stop(true).await;
}

async fn admitted_before_stop(force_stale_release: bool) {
	let (mut cluster, leader, descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let work = server.decision_peer_for_test().certification_work.clone();
	let mut stop = server.decision_maintenance_stop();
	let (mut reached, mut release) =
		server.pause_coordinator_for_test(PauseStage::CertificationStep);
	if force_stale_release {
		rows_before_due_target(&cluster, leader, &descriptor, 2).await;
	} else {
		rows_then_a_due_target(&cluster, leader, &descriptor, 2).await;
	}
	// Hold the first step that has a pending target without the leader's report.
	let deadline = tokio::time::Instant::now() + BOUND;
	let mut forced = false;
	let gid = loop {
		tokio::time::timeout_at(deadline, reached.notified())
			.await
			.expect("a certification step holds its permit");
		let generations = loop {
			let observed = generations_at_leader(&cluster).await;
			if force_stale_release && !forced {
				assert_eq!(observed.current_gid(), 0, "DC341_RED_PREMISE_CURRENT");
				assert!(observed.pending.is_none(), "DC341_RED_PREMISE_NO_TARGET");
				make_due_target(&cluster).await;
				let pending = tokio::time::timeout_at(deadline, async {
					loop {
						let seen = generations_at_leader(&cluster).await;
						if let Some(pending) = seen.pending {
							break pending;
						}
						tokio::time::sleep(std::time::Duration::from_millis(5)).await;
					}
				})
				.await
				.expect("DC341_RED_PREMISE_TARGET_NOT_APPLIED");
				assert_eq!(pending.target.gid, 1, "DC341_RED_PREMISE_TARGET_GID");
				assert!(
					!pending.reports.contains_key(&leader),
					"DC341_RED_PREMISE_LEADER_ALREADY_REPORTED"
				);
				assert_eq!(work.snapshot()[0], 0, "DC341_RED_PREMISE_EARLY_BUILD");
				eprintln!(
					"DC341_RED_PREMISE stale_read=current0/pending_none applied_gid=1 leader_report=false held_builds=0"
				);
				forced = true;
				// The RED fixture released on `observed`. Re-read before the
				// predicate so the step held here cannot see a newer target.
				continue;
			}
			if observed.pending.is_some() {
				break observed;
			}
			assert!(
				tokio::time::Instant::now() < deadline,
				"DC341_PENDING_TARGET_NOT_APPLIED"
			);
			tokio::time::sleep(std::time::Duration::from_millis(5)).await;
		};
		if let Some(pending) = generations
			.pending
			.as_ref()
			.filter(|pending| !pending.reports.contains_key(&leader))
		{
			break pending.target.gid;
		}
		let next = server.pause_coordinator_for_test(PauseStage::CertificationStep);
		release.notify_one();
		if force_stale_release && forced {
			let built = tokio::time::timeout_at(deadline, async {
				loop {
					let snapshot = work.snapshot();
					if snapshot[0] > 0 {
						break snapshot;
					}
					tokio::time::sleep(std::time::Duration::from_millis(5)).await;
				}
			})
			.await
			.expect("DC341_RED_PREMISE_RELEASED_STEP_NEVER_BUILT");
			assert_eq!(built[0], 0, "DC341_RED_STALE_RELEASE {built:?}");
		}
		(reached, release) = next;
	};
	let before = work.snapshot();
	drop(server);
	let node = take_node(&mut cluster, leader);
	let closing = tokio::spawn(node.shutdown());
	tokio::time::timeout(
		std::time::Duration::from_secs(5),
		stop.wait_for(|stopping| *stopping),
	)
	.await
	.expect("the stop is visible")
	.unwrap();
	assert_eq!(
		work.snapshot(),
		before,
		"held at its permit: nothing built before the release"
	);
	release.notify_one();
	let result = tokio::time::timeout(std::time::Duration::from_secs(30), closing)
		.await
		.expect("a bounded close")
		.unwrap();
	let after = work.snapshot();
	let (clean, reported) = (
		clean_shutdown_recorded(&cluster, leader),
		report_applied_anywhere(&cluster, leader).await,
	);
	eprintln!(
		"DC296 admitted-before-stop gid={gid} work (builds, base loaded, staged rows, activations, activation rows) before={before:?} after={after:?} close={result:?} CLEAN_SHUTDOWN={clean} report applied={reported}"
	);
	result.expect("an orderly close");
	assert_eq!(
		after, before,
		"a step released after the stop builds and stages nothing for gid {gid}"
	);
	assert!(
		clean,
		"its permit completed: the close recorded the directory clean"
	);
	assert!(!reported, "no report is submitted after the stop");
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// The build has begun and is held at the boundary between two children's proofs when the stop
/// comes. On release it proves nothing more (the next boundary is never reached), stages
/// nothing and reports nothing; its permit completes and the close is orderly.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_build_stopped_between_two_proofs_proves_nothing_more_and_stages_nothing() {
	let (mut cluster, leader, descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let work = server.decision_peer_for_test().certification_work.clone();
	let mut stop = server.decision_maintenance_stop();
	let (reached, release) =
		server.pause_coordinator_for_test(PauseStage::CertificationBetweenProofs);
	rows_then_a_due_target(&cluster, leader, &descriptor, 4).await;
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("a build is held between two children's proofs");
	let held = work.snapshot();
	assert!(held[0] >= 1, "premise: the build had begun: {held:?}");
	// Reached only if the build goes on to its next child after the release.
	let (next_reached, next_release) =
		server.pause_coordinator_for_test(PauseStage::CertificationBetweenProofs);
	drop(server);
	let node = take_node(&mut cluster, leader);
	let mut closing = tokio::spawn(node.shutdown());
	tokio::time::timeout(
		std::time::Duration::from_secs(5),
		stop.wait_for(|stopping| *stopping),
	)
	.await
	.expect("the stop is visible")
	.unwrap();
	release.notify_one();
	let mut went_on = false;
	let result = tokio::time::timeout(std::time::Duration::from_secs(30), async {
		loop {
			tokio::select! {
				done = &mut closing => break done.unwrap(),
				() = next_reached.notified(), if !went_on => {
					went_on = true;
					next_release.notify_one();
				}
			}
		}
	})
	.await
	.expect("a bounded close");
	let after = work.snapshot();
	let (clean, reported) = (
		clean_shutdown_recorded(&cluster, leader),
		report_applied_anywhere(&cluster, leader).await,
	);
	eprintln!(
		"DC296 stopped-between-proofs work held={held:?} after={after:?} next proof boundary reached={went_on} close={result:?} CLEAN_SHUTDOWN={clean} report applied={reported}"
	);
	assert!(
		!went_on,
		"no proof after the stop: the next boundary is never reached"
	);
	result.expect("an orderly close");
	assert_eq!(after, held, "nothing more is built and nothing is staged");
	assert!(
		clean,
		"its permit completed: the close recorded the directory clean"
	);
	assert!(!reported, "no report is submitted after the stop");
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// The leader's step had already built and durably staged its candidate, and is held before
/// proposing its report, when the stop comes. On release it submits nothing, builds nothing
/// more, and the close is prompt and orderly: a step past its build is not disturbed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_certification_step_at_its_report_when_the_stop_comes_builds_nothing_after_it() {
	let (mut cluster, leader, descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let work = server.decision_peer_for_test().certification_work.clone();
	let mut stop = server.decision_maintenance_stop();
	let (reached, release) =
		server.pause_coordinator_for_test(PauseStage::CertificationBeforeReport);
	rows_then_a_due_target(&cluster, leader, &descriptor, 2).await;
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the leader's report is held after durable staging");
	let index = cluster.node(leader).slab.persistent_index().unwrap();
	assert!(
		tokio::time::timeout(BOUND, index.published_slot_free_for_test())
			.await
			.expect("DC345_REPORT_PINNED_SLOT"),
		"DC345_REPORT_PINNED_SLOT"
	);
	drop(index);
	let held = work.snapshot();
	assert!(
		held[0] >= 1 && held[2] >= 1,
		"premise: the candidate was built and staged before the stop: {held:?}"
	);
	drop(server);
	let node = take_node(&mut cluster, leader);
	let began = tokio::time::Instant::now();
	let closing = tokio::spawn(node.shutdown());
	tokio::time::timeout(
		std::time::Duration::from_secs(5),
		stop.wait_for(|stopping| *stopping),
	)
	.await
	.expect("the stop is visible")
	.unwrap();
	release.notify_one();
	let result = tokio::time::timeout(std::time::Duration::from_secs(30), closing)
		.await
		.expect("a bounded close")
		.unwrap();
	let took = began.elapsed();
	let after = work.snapshot();
	let (clean, reported) = (
		clean_shutdown_recorded(&cluster, leader),
		report_applied_anywhere(&cluster, leader).await,
	);
	eprintln!(
		"DC296 at-report work held={held:?} after={after:?} took={took:?} close={result:?} CLEAN_SHUTDOWN={clean} report applied={reported}"
	);
	result.expect("an orderly close");
	assert!(took < PROMPT_CLOSE, "the close took {took:?}");
	assert_eq!(after, held, "nothing is built or staged after the stop");
	assert!(clean, "the close recorded the directory clean");
	assert!(
		!reported,
		"a report reached after the stop is never submitted"
	);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}
