//! DC-339: a stop inside each of the other passes over the whole base.
//!
//! As the two tests of the parent module: the pass is held at its first row, the stop is set
//! and seen, the pass is released, and it may visit at most `ROWS_AFTER_STOP` more rows (one
//! more for the pass whose row awaits a read). Nothing moves forward, and the close returns
//! `Ok`. The watch is the one every pass reaches through its stop (`PassStop::computed` and
//! `PassStop::awaited`), so a pass that does not take its rows through the stop is not held and
//! its test fails at its premise.

use super::*;
use crate::storage::index::certified_base::Pass;
use crate::storage::index::certified_base::pass_stop::PassWatches;

/// What a store had done by the time a pass of it was held: read again after the close.
struct Before {
	stage_transactions: usize,
	publications: usize,
	reports: usize,
	activations: u64,
}

/// What the close of a store did while one of its passes was held and then released.
struct Closed {
	result: std::io::Result<()>,
	clean: bool,
	/// Rows the pass visited after the stop was seen.
	visited: usize,
	before: Before,
	after: Before,
	validated: bool,
	behind: bool,
	active_gid: u64,
	staged_gid: Option<u64>,
}

async fn work_of(cluster: &Cluster, id: u32) -> Before {
	let node = cluster.node(id);
	let index = node.slab.persistent_index().unwrap();
	let peer = node.data_server.decision_peer_for_test();
	Before {
		stage_transactions: stage_transactions(&index),
		publications: stage_publications(&index),
		reports: peer.dc341_reports.lock().unwrap().len(),
		activations: peer
			.certification_work
			.activations
			.load(std::sync::atomic::Ordering::Relaxed),
	}
}

/// Waits for the armed pass of `id` to reach its first row, closes the node, lets the stop
/// become visible and only then releases the pass.
async fn close_while_held(
	cluster: &mut Cluster,
	id: u32,
	pass: Pass,
	arrived: std::sync::mpsc::Receiver<()>,
	release: std::sync::mpsc::Sender<()>,
) -> Closed {
	let arrived = tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap();
	if arrived.is_err() {
		drop(release);
		panic!("DC-339 premise: {pass:?} was not reached at node {id}");
	}
	let before = work_of(cluster, id).await;
	let server = cluster.node(id).data_server.clone();
	let index = cluster.node(id).slab.persistent_index().unwrap();
	let peer = server.decision_peer_for_test();
	let watches = peer.pass_watches.clone();
	let reports = peer.dc341_reports.clone();
	let (validated, behind) = (peer.base_validated.clone(), peer.behind_boundary.clone());
	let activations = peer.certification_work.clone();
	let visits_at_hold = watches.of(pass).visits();
	if visits_at_hold != 1 {
		drop(release);
		panic!("DC-339 premise: {pass:?} is held at its first row, not after {visits_at_hold}");
	}
	let mut stop = server.decision_maintenance_stop();
	drop(server);
	let node = take_node(cluster, id);
	let closing = tokio::spawn(node.shutdown());
	let visible = tokio::time::timeout(BOUND, stop.wait_for(|stopping| *stopping)).await;
	let _ = release.send(());
	visible.expect("DC-339 stop becomes visible").unwrap();
	let result = tokio::time::timeout(std::time::Duration::from_secs(30), closing)
		.await
		.expect("DC-339 close is bounded")
		.unwrap();
	let visited = watches.of(pass).visits() - visits_at_hold;
	// The closed store's own handle is closed with it: its metadata is read offline.
	let meta = {
		let offline = crate::storage::index::PersistentLocalIndex::open(
			crate::storage::index::persistent_index_path(&cluster.configs[&id].data_dir),
		)
		.await
		.unwrap();
		offline.base_meta().await.unwrap()
	};
	let after = Before {
		stage_transactions: stage_transactions(&index),
		publications: stage_publications(&index),
		reports: reports.lock().unwrap().len(),
		activations: activations
			.activations
			.load(std::sync::atomic::Ordering::Relaxed),
	};
	let closed = Closed {
		result,
		clean: clean_shutdown_recorded(cluster, id),
		visited,
		before,
		after,
		validated: validated.load(std::sync::atomic::Ordering::Acquire),
		behind: behind.load(std::sync::atomic::Ordering::Acquire),
		active_gid: meta.active_gid,
		staged_gid: meta.staged.map(|staged| staged.gid),
	};
	eprintln!(
		"DC339_PASS_STOP pass={pass:?} node={id} visited_after_stop={} stage_transactions={}->{} publications={}->{} reports={}->{} activations={}->{} validated={} behind={} active_gid={} staged_gid={:?} close={:?} clean={}",
		closed.visited,
		closed.before.stage_transactions,
		closed.after.stage_transactions,
		closed.before.publications,
		closed.after.publications,
		closed.before.reports,
		closed.after.reports,
		closed.before.activations,
		closed.after.activations,
		closed.validated,
		closed.behind,
		closed.active_gid,
		closed.staged_gid,
		closed.result,
		closed.clean,
	);
	closed
}

/// L1: the pass visited at most `limit` more rows after the stop. Every test asserts it first,
/// before anything it reads of the closed store, so that a pass that runs on fails here,
/// whatever it went on to do.
fn within_the_row_limit(closed: &Closed, pass: Pass, limit: usize) {
	assert!(
		closed.visited <= limit,
		"DC339_PASS_RAN_ON: {pass:?} visited {} more rows after the stop; the limit is {limit}",
		closed.visited
	);
}

/// L2 for a pass of a build, a report or a stage: nothing was staged, published, reported or
/// activated after the stop, the store is not behind the boundary, the close is `Ok` and clean.
fn nothing_moved_forward(closed: &Closed, pass: Pass) {
	assert_eq!(
		closed.after.stage_transactions, closed.before.stage_transactions,
		"{pass:?}: a stage transaction after the stop"
	);
	assert_eq!(
		closed.after.publications, closed.before.publications,
		"{pass:?}: a publication after the stop"
	);
	assert_eq!(
		closed.after.reports, closed.before.reports,
		"{pass:?}: a report after the stop"
	);
	assert_eq!(
		closed.after.activations, closed.before.activations,
		"{pass:?}: an activation after the stop"
	);
	assert!(!closed.behind, "{pass:?}: the store is behind the boundary");
	closed
		.result
		.as_ref()
		.unwrap_or_else(|error| panic!("{pass:?}: the close is clean: {error}"));
	assert!(
		closed.clean,
		"{pass:?}: the close recorded the directory clean"
	);
}

async fn close_the_rest(cluster: Cluster) {
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

async fn write_watched_rows(cluster: &Cluster, leader: u32, descriptor: &TableSchemaDescriptor) {
	let ids = (1..=WATCHED_ROWS as i64).collect::<Vec<_>>();
	for chunk in ids.chunks(1_024) {
		assert_committed(
			&write_through(
				cluster,
				leader,
				write_meta(descriptor, chunk.len(), uuid_v7()),
				rows(descriptor, chunk),
			)
			.await,
			"DC-339 watched rows",
		);
	}
}

fn now_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64
}

/// A pass of the first generation's serial build on the leader: no base yet, a candidate of
/// `WATCHED_ROWS` rows.
async fn first_generation_pass(pass: Pass, window: Option<std::time::Duration>) {
	let cluster = match window {
		None => Cluster::start().await,
		Some(window) => {
			Cluster::start_with(move |_, cfg| {
				cfg.parent_decisions_retention_window = window;
				None
			})
			.await
		}
	};
	let (mut cluster, leader, descriptor) = dc339_large_table(cluster).await;
	write_watched_rows(&cluster, leader, &descriptor).await;
	let (arrived, release) = cluster
		.node(leader)
		.data_server
		.decision_peer_for_test()
		.pass_watches
		.of(pass)
		.arm();
	make_due_target(&cluster).await;
	let closed = close_while_held(&mut cluster, leader, pass, arrived, release).await;
	within_the_row_limit(&closed, pass, ROWS_AFTER_STOP);
	close_the_rest(cluster).await;
	nothing_moved_forward(&closed, pass);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_report_hash_ends_it_within_the_row_limit() {
	first_generation_pass(Pass::ReportHash, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_order_check_before_a_stage_ends_it_within_the_row_limit() {
	first_generation_pass(Pass::StageOrder, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_collections_of_a_build_ends_them_within_the_row_limit() {
	first_generation_pass(Pass::BuildCandidate, None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_least_visible_row_ends_it_within_the_row_limit() {
	first_generation_pass(
		Pass::OldestVisible,
		Some(std::time::Duration::from_secs(604_800)),
	)
	.await;
}

/// Every member holds `WATCHED_ROWS` rows under one settled generation, with no reclaim owed.
/// Returns the floor the generation was made due with.
async fn settled_base(cluster: &Cluster, leader: u32, descriptor: &TableSchemaDescriptor) -> u64 {
	write_watched_rows(cluster, leader, descriptor).await;
	let floor = now_ms() + 60_000;
	jump_floor(cluster, floor).await;
	tokio::time::timeout(BOUND, async {
		loop {
			let mut settled = true;
			for member in NODES {
				let node = cluster.node(member);
				let index = node.slab.persistent_index().unwrap();
				let active = index.base_meta().await.unwrap().active_gid;
				let committed = node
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
					|| index.base_entries(false).await.unwrap().len() != WATCHED_ROWS
					|| index.pending_base_work().await.unwrap()
					|| !node
						.data_server
						.base_validated_for_test()
						.load(std::sync::atomic::Ordering::Acquire)
				{
					settled = false;
					break;
				}
			}
			if settled {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC-339 premise: the whole base settles under one generation");
	floor
}

/// The read of the whole active base at the start of the next generation's build.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_read_of_the_whole_base_ends_it_within_the_row_limit() {
	let pass = Pass::BaseEntries;
	// A controlled clock, as the overlap hash test has: the next generation's row is issued
	// after the first floor.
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
	let floor = settled_base(&cluster, leader, &descriptor).await;
	let id = *NODES.iter().find(|&&node| node != leader).unwrap();
	let (arrived, release) = cluster
		.node(id)
		.data_server
		.decision_peer_for_test()
		.pass_watches
		.of(pass)
		.arm();
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 1)),
			named_rows(&descriptor, &[(1, "b")]),
		)
		.await,
		"DC-339 the next generation's row",
	);
	jump_floor(&cluster, floor + 120_000).await;
	let closed = close_while_held(&mut cluster, id, pass, arrived, release).await;
	within_the_row_limit(&closed, pass, ROWS_AFTER_STOP);
	close_the_rest(cluster).await;
	nothing_moved_forward(&closed, pass);
}

/// A member restarts over a settled base of `WATCHED_ROWS` rows with `pass` of its validation
/// armed; `crashed` makes the start unclean. Returns what the close did, and the cluster with
/// the member closed.
async fn validation_pass(pass: Pass, crashed: bool) -> (Cluster, u32, Closed) {
	let (mut cluster, leader, descriptor) = dc339_large_ready().await;
	settled_base(&cluster, leader, &descriptor).await;
	let id = *NODES.iter().find(|&&node| node != leader).unwrap();
	cluster.stop(id, crashed).await;
	let (arrived, release) = PassWatches::arm_at_open(&cluster.configs[&id].data_dir, pass);
	cluster.reopen(id).await;
	assert_eq!(cluster.node(id).recovered_after_unclean_shutdown(), crashed);
	let closed = close_while_held(&mut cluster, id, pass, arrived, release).await;
	(cluster, id, closed)
}

/// After a stopped validation the next start validates the base from its beginning.
async fn validates_on_the_next_start(mut cluster: Cluster, id: u32, unclean: bool) {
	cluster.reopen(id).await;
	assert_eq!(cluster.node(id).recovered_after_unclean_shutdown(), unclean);
	let validated = cluster.node(id).data_server.base_validated_for_test();
	tokio::time::timeout(BOUND, async {
		while !validated.load(std::sync::atomic::Ordering::Acquire) {
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC-339 the next start validates the base");
	close_the_rest(cluster).await;
}

/// The hash of the active base against its recorded chunks, after a clean start.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_validation_hash_ends_it_within_the_row_limit() {
	let pass = Pass::ValidateHash;
	let (cluster, id, closed) = validation_pass(pass, false).await;
	within_the_row_limit(&closed, pass, ROWS_AFTER_STOP);
	validates_on_the_next_start(cluster, id, false).await;
	assert!(!closed.validated, "a stopped validation validates nothing");
	nothing_moved_forward(&closed, pass);
}

/// The stored-copy proofs after an unclean start: each row awaits a read, so the stop is seen
/// before the next row. The recovery stays owed: the close is `Ok` and not recorded clean.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_stored_copy_proofs_ends_them_at_the_next_row() {
	let pass = Pass::ValidateStored;
	let (cluster, id, closed) = validation_pass(pass, true).await;
	within_the_row_limit(&closed, pass, 1);
	validates_on_the_next_start(cluster, id, true).await;
	assert!(!closed.validated, "a stopped validation validates nothing");
	assert_eq!(closed.after.activations, closed.before.activations);
	assert!(!closed.behind, "the store is not behind the boundary");
	closed.result.as_ref().expect("the close is Ok");
	assert!(
		!closed.clean,
		"the base recovery is still owed: the close is not recorded clean"
	);
}

/// The verification before an activation that no published proof covers: a member staged and
/// reported a candidate of `WATCHED_ROWS` rows, stopped, and the generation committed while
/// it was down. On its next start it verifies the staged rows before installing them.
async fn activation_pass(crashed: bool) {
	let pass = Pass::VerifyStage;
	let (mut cluster, leader, descriptor) = dc339_large_ready().await;
	write_watched_rows(&cluster, leader, &descriptor).await;
	let followers: Vec<u32> = NODES.into_iter().filter(|node| *node != leader).collect();
	let (reporter, absent) = (followers[0], followers[1]);
	cluster.stop(absent, false).await;
	jump_floor(&cluster, now_ms() + 60_000).await;
	cluster
		.until("the leader and the reporter reported", move |state| {
			state
				.decisions
				.as_ref()
				.and_then(|decisions| decisions.generations().pending.as_ref())
				.is_some_and(|pending| {
					pending.reports.contains_key(&leader) && pending.reports.contains_key(&reporter)
				})
		})
		.await;
	cluster.stop(reporter, crashed).await;
	cluster.reopen(absent).await;
	cluster
		.until("committed while the reporter is down", |state| {
			state
				.decisions
				.as_ref()
				.is_some_and(|decisions| decisions.generations().current_gid() >= 1)
		})
		.await;
	let (arrived, release) = PassWatches::arm_at_open(&cluster.configs[&reporter].data_dir, pass);
	cluster.reopen(reporter).await;
	assert_eq!(
		cluster.node(reporter).recovered_after_unclean_shutdown(),
		crashed
	);
	let closed = close_while_held(&mut cluster, reporter, pass, arrived, release).await;
	within_the_row_limit(&closed, pass, ROWS_AFTER_STOP);
	// A real reopen: the store opens, activates the staged generation and serves it.
	cluster.reopen(reporter).await;
	let node = cluster.node(reporter);
	let index = node.slab.persistent_index().unwrap();
	let validated = node.data_server.base_validated_for_test();
	tokio::time::timeout(BOUND, async {
		while index.base_meta().await.unwrap().active_gid != 1
			|| !validated.load(std::sync::atomic::Ordering::Acquire)
		{
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC-339 the next start activates the staged generation");
	let entries = index.base_entries(false).await.unwrap().len();
	let behind_after_reopen = node
		.data_server
		.decision_peer_for_test()
		.behind_boundary
		.load(std::sync::atomic::Ordering::Acquire);
	let answer = read_at(&cluster, reporter, &descriptor).await;
	drop(index);
	close_the_rest(cluster).await;
	assert_eq!(entries, WATCHED_ROWS, "the activated base holds every row");
	assert!(
		!behind_after_reopen,
		"not behind the boundary after the reopen"
	);
	assert_eq!(
		answer.status,
		Some(crate::schema::ReadStatus::OK),
		"the reopened member serves: {answer:?}"
	);
	assert_eq!(
		closed.active_gid, 0,
		"nothing was installed by the stopped start"
	);
	assert_eq!(closed.staged_gid, Some(1), "the staged candidate stays");
	assert_eq!(closed.after.activations, closed.before.activations);
	assert!(
		!closed.behind,
		"a stopped verification is not damaged staging"
	);
	closed.result.as_ref().expect("the close is Ok");
	// After an unclean start the base recovery was required before the verification.
	assert_eq!(
		closed.clean, !crashed,
		"recorded clean only after a clean start"
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_verification_before_an_activation_ends_it_after_a_clean_start() {
	activation_pass(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_verification_before_an_activation_ends_it_after_an_unclean_start() {
	activation_pass(true).await;
}

/// The aged evidence of a recovered candidate, rebuilt before its report: a member staged and
/// reported a candidate that omits `WATCHED_ROWS` rows by age, and restarted before the
/// generation committed. On its next start it rebuilds the candidate and hashes the omitted
/// rows against the staged evidence.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_the_aged_evidence_of_a_recovered_candidate_ends_it_within_the_row_limit() {
	use super::super::retention_window::windowed_with;
	use super::super::time_advance::{Record, advance_to};
	// Longer than the bounded waits up to the stop of one member together, so that a slow machine
	// does not age the rows before the shared clock is moved.
	const WINDOW_MS: u64 = 180_000;
	// How far the first floor leads the clock. The row after the first cut is issued just past
	// it, so its key is not old enough to settle, and no generation is due for it, before the
	// rows have aged.
	const FLOOR_LEAD_MS: u64 = 600_000;
	let pass = Pass::RecoveredReport;
	let time = crate::node::test_time::TestTime::new();
	let (mut cluster, leader, _pk, append) =
		windowed_with(&time, std::time::Duration::from_millis(WINDOW_MS)).await;
	let t0 = time.clock.now_ms();
	let ids = (1..=WATCHED_ROWS as i64).collect::<Vec<_>>();
	// One write, so every row has one commit time and a floor hides all of them or none.
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&append, ids.len(), uuid_v7_at(t0)),
			rows(&append, &ids),
		)
		.await,
		"DC-339 rows that will age",
	);
	// The first generation certifies every row and hides none.
	let floor1 = time.clock.now_ms() + FLOOR_LEAD_MS;
	jump_floor(&cluster, floor1).await;
	until_active(&cluster, 1).await;
	tokio::time::timeout(BOUND, async {
		loop {
			let mut settled = true;
			for member in NODES {
				let index = cluster.node(member).slab.persistent_index().unwrap();
				if index.base_meta().await.unwrap().active_gid != 1
					|| index.base_entries(false).await.unwrap().len() != WATCHED_ROWS
					|| index.pending_base_work().await.unwrap()
				{
					settled = false;
				}
			}
			if settled {
				break;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC-339 premise: every member holds the rows under the first generation");
	let leader = cluster.leader().await;
	let followers: Vec<u32> = NODES.into_iter().filter(|node| *node != leader).collect();
	let (reporter, absent) = (followers[0], followers[1]);
	cluster.stop(absent, false).await;
	// One row after the first cut, for the next generation to cover.
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&append, 1, uuid_v7_at(floor1 + 1)),
			named_rows(&append, &[(WATCHED_ROWS as i64 + 1, "e")]),
		)
		.await,
		"DC-339 the row after the cut",
	);
	// The shared clock passes the rows' time by the window and a step.
	let full: std::collections::BTreeSet<u32> = [leader, reporter].into_iter().collect();
	let target_ms = time.clock.now_ms()
		+ WINDOW_MS
		+ crate::consensus::decisions::generations::retention_step_ms(WINDOW_MS)
		+ 1_000;
	advance_to(
		&cluster,
		&time,
		&full,
		target_ms,
		tokio::time::Instant::now() + std::time::Duration::from_secs(120),
		&mut Record::default(),
	)
	.await
	.unwrap();
	jump_floor(&cluster, floor1 + 60_000).await;
	let index = cluster.node(reporter).slab.persistent_index().unwrap();
	let staged = tokio::time::timeout(BOUND, async {
		loop {
			let reported = cluster
				.node(reporter)
				.state_machine
				.read_state(move |state| {
					state
						.decisions
						.as_ref()
						.and_then(|decisions| decisions.generations().pending.as_ref())
						.is_some_and(|pending| pending.reports.contains_key(&reporter))
				})
				.await;
			if reported && let Some(staged) = index.base_meta().await.unwrap().staged {
				break staged;
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC-339 premise: the reporter staged and reported the next generation");
	let aged = staged.aged.map(|aged| aged.count);
	eprintln!(
		"DC339_RECOVERED_PREMISE staged_gid={} aged={aged:?} rows={WATCHED_ROWS}",
		staged.gid
	);
	assert_eq!(
		aged,
		Some(WATCHED_ROWS as u64),
		"DC-339 premise: the staged candidate omits every watched row by age"
	);
	drop(index);
	cluster.stop(reporter, false).await;
	let (arrived, release) = PassWatches::arm_at_open(&cluster.configs[&reporter].data_dir, pass);
	cluster.reopen(reporter).await;
	let closed = close_while_held(&mut cluster, reporter, pass, arrived, release).await;
	within_the_row_limit(&closed, pass, ROWS_AFTER_STOP);
	close_the_rest(cluster).await;
	assert_eq!(
		closed.staged_gid,
		Some(staged.gid),
		"the staged candidate stays"
	);
	nothing_moved_forward(&closed, pass);
}

/// A successor proof worker's passes end at its own cancel as they do at the store's stop: the
/// stop a worker's build is given sees either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_workers_pass_stop_sees_its_cancel_and_the_stores_stop() {
	use crate::storage::index::certified_base::Stopped;
	let mut cluster = Cluster::start().await;
	let leader = cluster.leader().await;
	let server = cluster.node(leader).data_server.clone();
	let peer = server.decision_peer_for_test();
	let ended = |stop: &crate::storage::index::certified_base::PassStop| {
		stop.computed(Pass::BaseEntries, 0..3).collect::<Vec<_>>()
	};
	let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
	let stop = peer.worker_pass_stop(&cancel_rx);
	assert!(!stop.seen());
	assert_eq!(ended(&stop), vec![Ok(0), Ok(1), Ok(2)]);
	cancel_tx.send(true).unwrap();
	assert!(stop.seen(), "the worker's cancel is seen by its passes");
	assert_eq!(ended(&stop), vec![Err(Stopped)]);
	// Another worker, not cancelled: the store's stop ends its passes.
	let (_other_tx, other_rx) = tokio::sync::watch::channel(false);
	let other = peer.worker_pass_stop(&other_rx);
	assert!(!other.seen());
	drop(server);
	take_node(&mut cluster, leader).shutdown().await.unwrap();
	assert!(
		other.seen(),
		"the store's stop is seen by a worker's passes"
	);
	assert_eq!(ended(&other), vec![Err(Stopped)]);
	close_the_rest(cluster).await;
}
