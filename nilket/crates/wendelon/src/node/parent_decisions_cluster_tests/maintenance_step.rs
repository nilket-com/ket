//! DC-296 (Codex 01a20716): decision maintenance's selected step, captured by a drain that times
//! out. The capture is taken in the drain's timeout branch, before the abort, without waiting,
//! and published after the join.
//!
//! The controls:
//! - a held certification step: its permit and activation, and its report;
//! - another step: a finished pass's end;
//! - the certification phases, selected in order by the pass's own build;
//! - a clean close: no capture, and the word cleared when the task ends.

use super::*;
use crate::network::data_server::child_writes::PauseStage;
use crate::network::decision_proposals::MaintenanceStep;

/// Two rows through the leader, then a floor jump that makes a generation target due.
async fn rows_and_a_due_target(cluster: &Cluster, leader: u32, descriptor: &TableSchemaDescriptor) {
	for id in 1..=2 {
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
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	jump_floor(cluster, now + 60_000).await;
}

/// Closes `node` past a 2 s drain bound; requires the decision maintenance timeout, and returns
/// its one capture.
async fn close_past_the_bound(mut node: WendelonNode) -> DrainCapture {
	node.handles
		.set_lifecycle_drain_bound_for_test(std::time::Duration::from_secs(2));
	let captures = node.handles.drain_captures_for_test();
	let error = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown())
		.await
		.expect("a bounded close")
		.expect_err("an interrupted close is not orderly");
	assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
	assert!(
		error.to_string().contains("decision maintenance"),
		"{error}"
	);
	let captures = captures.lock().unwrap().clone();
	let [("decision maintenance", capture)] = captures.as_slice() else {
		panic!("exactly decision maintenance's capture: {captures:?}");
	};
	assert_eq!(capture.deadline_ms_after_drain_start, 2_000, "{capture:?}");
	assert!(
		capture.observed_ms_after_drain_start >= capture.deadline_ms_after_drain_start,
		"observed at or after the deadline: {capture:?}"
	);
	assert_eq!(
		(capture.selected_call, capture.tier),
		(None, TierDetail::NotApplicable),
		"no LSM call and no tier detail for this service"
	);
	*capture
}

fn selected(capture: &DrainCapture) -> MaintenanceStep {
	match capture.maintenance {
		MaintenanceDetail::Selected(step, since) => {
			assert!(
				since > 0,
				"the step carries its selection time: {capture:?}"
			);
			step
		}
		other => panic!("a selected step: {other:?}"),
	}
}

/// A certification step held at its permit (before its activation) past the bound: the capture
/// names the certification step's entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_certification_step_held_past_the_drain_bound_captures_its_entry() {
	let (mut cluster, leader, _descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let (reached, _never_released) =
		server.pause_coordinator_for_test(PauseStage::CertificationStep);
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("a certification step holds its permit");
	drop(server);
	let capture = close_past_the_bound(take_node(&mut cluster, leader)).await;
	assert!(
		!cluster.configs[&leader]
			.data_dir
			.join("CLEAN_SHUTDOWN")
			.exists(),
		"aborted permit revoked clean close"
	);
	assert_eq!(selected(&capture), MaintenanceStep::CertifyActivate);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// A step that built and staged its candidate, held before its report past the bound: the
/// capture names the report, not the build before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_certification_step_held_at_its_report_past_the_drain_bound_captures_the_report() {
	let (mut cluster, leader, descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let (reached, _never_released) =
		server.pause_coordinator_for_test(PauseStage::CertificationBeforeReport);
	rows_and_a_due_target(&cluster, leader, &descriptor).await;
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the leader's report is held after durable staging");
	drop(server);
	let capture = close_past_the_bound(take_node(&mut cluster, leader)).await;
	assert_eq!(selected(&capture), MaintenanceStep::CertifyReport);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// Another step: the owner held right after a finished pass past the bound. The capture names
/// the pass's end, not a certification phase.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pass_held_at_its_end_past_the_drain_bound_captures_the_pass_end() {
	let time = crate::node::test_time::TestTime::new();
	let mut cluster = {
		let time = time.clone();
		Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			None
		})
		.await
	};
	let _ = cluster.leader().await;
	let id = NODES[2];
	let wakes = time.wakes(id);
	let (entered, _never_released) = wakes.data.hold_after_next_pass();
	let _ = wakes.data.request();
	tokio::time::timeout(std::time::Duration::from_secs(30), entered.acquire())
		.await
		.expect("the owner reached the hold after a pass")
		.unwrap()
		.forget();
	let capture = close_past_the_bound(take_node(&mut cluster, id)).await;
	assert_eq!(selected(&capture), MaintenanceStep::PassEnd);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// The certification phases: a leader pass that builds, stages and reports a candidate selects
/// its entry, the closed-set read, the build, the stage and the report, in that order, then the
/// cleanup step.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_certifying_pass_selects_its_phases_in_order() {
	let (cluster, leader, descriptor) = ready().await;
	let word = cluster
		.node(leader)
		.handles
		.decision_maintenance_step_for_test()
		.expect("a ParentDecisions node has the word");
	word.record_for_test();
	let control = cluster
		.node(leader)
		.handles
		.decision_control_step
		.clone()
		.unwrap();
	control.record_for_test();
	rows_and_a_due_target(&cluster, leader, &descriptor).await;
	until_active(&cluster, 1).await;
	use MaintenanceStep as S;
	let order = [
		S::Signer,
		S::Retention,
		S::Floor,
		S::Takeover,
		S::Resolve,
		S::Settle,
		S::Ctas,
		S::Generation,
		S::Replacement,
		S::PassEnd,
	];
	// Recording can start mid-pass. Wait for a whole pass on this owner
	// instead of inferring its end from activation on the other owner.
	let control_trace = tokio::time::timeout(BOUND, async {
		loop {
			let trace = control.trace_for_test();
			if trace.windows(order.len()).any(|w| w == order) {
				break trace;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.unwrap_or_else(|_| panic!("incomplete control order: {:?}", control.trace_for_test()));
	let trace = word.trace_for_test();
	let data = [
		S::Head,
		S::RefusedIntents,
		S::ValidateBase,
		S::CertifyActivate,
	];
	assert!(trace.windows(data.len()).any(|w| w == data), "{trace:?}");
	assert!(!trace.contains(&S::Takeover) && !control_trace.contains(&S::RefusedIntents));
	let phases = [
		MaintenanceStep::CertifyActivate,
		MaintenanceStep::CertifyClosedSet,
		MaintenanceStep::CertifyBuild,
		MaintenanceStep::CertifyStage,
		MaintenanceStep::CertifyReport,
		MaintenanceStep::Cleanup,
		MaintenanceStep::DebtSweep,
		MaintenanceStep::PassEnd,
	];
	assert!(
		trace.windows(phases.len()).any(|window| window == phases),
		"a certifying pass selects its phases in order: {trace:?}"
	);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// A clean close: no capture is published, and the task's word is cleared when it ends (its
/// last selection was the stop winning at the loop's head).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_clean_close_captures_nothing_and_clears_the_step() {
	let (mut cluster, leader, _descriptor) = ready().await;
	let node = take_node(&mut cluster, leader);
	let word = node
		.handles
		.decision_maintenance_step_for_test()
		.expect("a ParentDecisions node has the word");
	assert!(
		word.selected().is_some(),
		"premise: the task selected steps"
	);
	let control = node.handles.decision_control_step.clone().unwrap();
	assert!(control.selected().is_some());
	let probe = node
		.handles
		.clock_probe_step
		.clone()
		.expect("the probe has its own word");
	assert!(probe.selected().is_some());
	probe.record_for_test();
	let captures = node.handles.drain_captures_for_test();
	tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown())
		.await
		.expect("a bounded close")
		.expect("an orderly close");
	assert!(captures.lock().unwrap().is_empty(), "no drain timed out");
	assert_eq!(probe.selected(), None, "probe ended");
	assert_eq!(control.selected(), None, "control ended");
	assert_eq!(word.selected(), None, "cleared when the task ended");
	assert_eq!(
		probe.trace_for_test().last(),
		Some(&MaintenanceStep::ProbeStop),
		"the stop won at the head, then the probe was joined"
	);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// Codex 01a2074a R1: a same-gid candidate this process already built and staged, whose report
/// was not recorded, is reused by the next pass: neither built nor staged again. Held at its
/// staged readback past the bound, the capture names the stage, and the build and staged-row
/// counts stay flat.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_reused_candidate_held_at_its_staged_readback_captures_the_stage() {
	let (mut cluster, leader, descriptor) = ready().await;
	let server = cluster.node(leader).data_server.clone();
	let work = server.decision_peer_for_test().certification_work.clone();
	server
		.decision_peer_for_test()
		.skip_next_report
		.store(true, std::sync::atomic::Ordering::Release);
	let (reached, _never_released) =
		server.pause_coordinator_for_test(PauseStage::CertificationReusedReadback);
	rows_and_a_due_target(&cluster, leader, &descriptor).await;
	tokio::time::timeout(BOUND, reached.notified())
		.await
		.expect("the next pass reuses the candidate and reaches its staged readback");
	let held = work.snapshot();
	assert_eq!(
		held[0], 1,
		"premise: built once, by the earlier pass: {held:?}"
	);
	assert!(held[2] > 0, "premise: and staged then: {held:?}");
	assert!(
		!server
			.decision_peer_for_test()
			.skip_next_report
			.load(std::sync::atomic::Ordering::Acquire),
		"premise: the earlier pass signed a report and did not propose it"
	);
	drop(server);
	let capture = close_past_the_bound(take_node(&mut cluster, leader)).await;
	assert_eq!(selected(&capture), MaintenanceStep::CertifyStage);
	assert_eq!(work.snapshot(), held, "the reuse built and staged nothing");
	for node in cluster.nodes {
		let _ = tokio::time::timeout(std::time::Duration::from_secs(30), node.shutdown()).await;
	}
}

/// A test pass holds the probe past the shared deadline. The captured word
/// belongs to the probe and is cleared even on cancellation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_clock_probe_timeout_names_the_probe_and_joins_its_owner() {
	let time = crate::node::test_time::TestTime::new();
	let mut cluster = Cluster::start_with(|_, cfg| {
		cfg.test_time = Some(time.clone());
		None
	})
	.await;
	let _ = cluster.leader().await;
	let id = NODES[2];
	let wake = time.wakes(id);
	let (entered, _held) = wake.probe.hold_after_next_pass();
	wake.probe.request();
	tokio::time::timeout(BOUND, entered.acquire())
		.await
		.unwrap()
		.unwrap()
		.forget();
	let mut node = take_node(&mut cluster, id);
	let owner = node.handles.clock_probe.as_ref().unwrap().abort_handle();
	let step = node.handles.clock_probe_step.clone().unwrap();
	let captures = node.handles.drain_captures_for_test();
	node.handles
		.set_lifecycle_drain_bound_for_test(std::time::Duration::from_secs(2));
	let error = tokio::time::timeout(BOUND, node.shutdown())
		.await
		.unwrap()
		.unwrap_err();
	assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
	assert!(error.to_string().contains("clock probe"), "{error}");
	assert!(owner.is_finished());
	assert_eq!(step.selected(), None);
	{
		let captures = captures.lock().unwrap();
		let [("clock probe", capture)] = captures.as_slice() else {
			panic!("expected a clock probe timeout only: {captures:?}");
		};
		assert_eq!(selected(capture), MaintenanceStep::PassEnd);
	}
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}

/// A test pass holds the control task past the shared deadline. The captured word
/// belongs to the control task and is cleared even on cancellation.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_control_timeout_names_the_control_task_and_joins_its_owner() {
	let time = crate::node::test_time::TestTime::new();
	let mut cluster = Cluster::start_with(|_, cfg| {
		cfg.test_time = Some(time.clone());
		None
	})
	.await;
	let _ = cluster.leader().await;
	let id = NODES[2];
	let wake = time.wakes(id);
	let (entered, _held) = wake.control.hold_after_next_pass();
	wake.control.request();
	tokio::time::timeout(BOUND, entered.acquire())
		.await
		.unwrap()
		.unwrap()
		.forget();
	let mut node = take_node(&mut cluster, id);
	let owner = node
		.handles
		.decision_control
		.as_ref()
		.unwrap()
		.abort_handle();
	let step = node.handles.decision_control_step.clone().unwrap();
	let captures = node.handles.drain_captures_for_test();
	node.handles
		.set_lifecycle_drain_bound_for_test(std::time::Duration::from_secs(2));
	let error = tokio::time::timeout(BOUND, node.shutdown())
		.await
		.unwrap()
		.unwrap_err();
	assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
	assert!(error.to_string().contains("decision control"), "{error}");
	assert!(owner.is_finished());
	assert!(
		cluster.configs[&id]
			.data_dir
			.join("CLEAN_SHUTDOWN")
			.exists(),
		"control cancellation alone does not interrupt a storage permit"
	);
	assert_eq!(step.selected(), None);
	{
		let captures = captures.lock().unwrap();
		let [("decision control", capture)] = captures.as_slice() else {
			panic!("expected a decision control timeout only: {captures:?}");
		};
		assert_eq!(selected(capture), MaintenanceStep::PassEnd);
	}
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}

/// DC-340 (Wendelon ADR 0168 D5): the paged reclaim of a parked base keeps going on the data
/// owner's own requeue, not on the 500 ms ticker. Test-only small limits (two rows a page, one
/// page a burst) make several reclaim passes from six base rows; the real page and burst
/// constants are proved by the data-server burst control. Every reclaiming pass after the first
/// is started by the owner's requeue or by this test's one request, never by a tick, so the
/// owner selects a pending requeue before a ready tick.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pending_base_reclaim_requeues_its_next_pass_without_a_tick() {
	use crate::node::test_time::PassTrigger;
	use crate::storage::index::certified_base::BaseReclaimLimits;
	const ROWS: i64 = 6;
	const NOT_A_TICK: [PassTrigger; 2] = [PassTrigger::Requeue, PassTrigger::TestRequest];
	let limits = BaseReclaimLimits {
		rows_per_page: 2,
		pages_per_burst: 1,
	};
	let time = crate::node::test_time::TestTime::new();
	let (mut cluster, leader, descriptor) = {
		let time = time.clone();
		ready_with(Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			None
		}))
		.await
	};
	for node in NODES {
		cluster
			.node(node)
			.slab
			.persistent_index()
			.unwrap()
			.set_base_reclaim_limits_for_test(limits);
	}
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	for key in 1..=ROWS {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, 1, uuid_v7()),
				named_rows(&descriptor, &[(key, "a")]),
			)
			.await,
			"a row",
		);
	}
	let floor = now + 60_000;
	jump_floor(&cluster, floor).await;
	until_active(&cluster, 1).await;
	let id = NODES[2];
	let index = cluster.node(id).slab.persistent_index().unwrap();
	assert_eq!(
		index.base_entries(false).await.unwrap().len(),
		ROWS as usize,
		"generation 1's base at node {id}"
	);
	let first_drain_deadline = tokio::time::Instant::now() + BOUND;
	while index.base_reclaim_progress_for_test().await.pending_pages != 0 {
		assert!(
			tokio::time::Instant::now() < first_drain_deadline,
			"generation 1's parked base drains before the generation 2 trace"
		);
		tokio::time::sleep(std::time::Duration::from_millis(10)).await;
	}
	let settle = time.wakes(id).data.request();
	time.wakes(id)
		.data
		.completed(settle, tokio::time::Instant::now() + BOUND)
		.await
		.unwrap();
	let leader = cluster.leader().await;
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 1)),
			named_rows(&descriptor, &[(1, "b")]),
		)
		.await,
		"an update over the base",
	);
	let wake = time.wakes(id);
	let passes = wake.data.watch_reclaim();
	passes.lock().unwrap().clear();
	jump_floor(&cluster, floor + 120_000).await;
	until_active(&cluster, 2).await;
	// A pass begun after this node's flip has run to its end.
	let ticket = wake.data.request();
	wake.data
		.completed(ticket, tokio::time::Instant::now() + BOUND)
		.await
		.unwrap();
	let progress = index.base_reclaim_progress_for_test().await;
	assert_eq!(
		progress.limits,
		Some(limits),
		"the small limits reached node {id}'s index"
	);
	let seen = passes.lock().unwrap().clone();
	assert!(
		seen.iter().any(|pass| pass.begun >= ticket),
		"the requested pass is recorded: {seen:?}"
	);
	let reclaimed: u64 = seen.iter().map(|pass| pass.pages()).sum();
	assert!(
		reclaimed + progress.pending_pages > 0,
		"DC340_REQUEUE_PENDING_PREMISE: generation 2 leaves generation 1's base parked for paged \
		 reclaim at node {id}: {progress:?}, passes {seen:?}"
	);
	let pages = (ROWS as usize).div_ceil(limits.rows_per_page) as u64;
	let bursts = pages.div_ceil(limits.pages_per_burst as u64) as usize;
	let deadline = tokio::time::Instant::now() + BOUND;
	let seen = loop {
		let drained = index.base_reclaim_progress_for_test().await.pending_pages == 0;
		let seen = passes.lock().unwrap().clone();
		if drained && seen.iter().map(|pass| pass.pages()).sum::<u64>() >= pages {
			break seen;
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"DC340_REQUEUE_DRAIN: the parked base drains at node {id}: {seen:?}"
		);
		tokio::time::sleep(std::time::Duration::from_millis(10)).await;
	};
	let reclaiming: Vec<_> = seen.iter().filter(|pass| pass.pages() > 0).collect();
	assert!(
		reclaiming.len() >= bursts,
		"one burst a pass: {reclaiming:?}"
	);
	for pass in &reclaiming {
		assert!(
			pass.pages() <= limits.pages_per_burst as u64,
			"a burst stays within its page limit: {pass:?}"
		);
	}
	for pair in reclaiming.windows(2) {
		assert!(
			pair[1].after.pending_pages < pair[0].after.pending_pages,
			"pending work only shrinks: {reclaiming:?}"
		);
	}
	for pass in &reclaiming[1..] {
		assert!(
			NOT_A_TICK.contains(&pass.trigger),
			"DC340_REQUEUE_NOT_TICK: a later burst waited for the ticker: {pass:?} in {reclaiming:?}"
		);
	}
	assert!(
		reclaiming[1..]
			.iter()
			.any(|pass| pass.trigger == PassTrigger::Requeue),
		"the owner requeued itself: {reclaiming:?}"
	);
	// A close requested while a page is held must stop the requeue loop after
	// this pass, leaving its remaining pages durable for the next open.
	let (reached, arrived) = std::sync::mpsc::channel();
	let (release, resume) = std::sync::mpsc::channel();
	*index.reclaim_page_hold.lock().unwrap() =
		Some(crate::storage::index::certified_base::BasePagePause {
			reached,
			release: resume,
		});
	let leader = cluster.leader().await;
	assert_committed(
		&write_through(
			&cluster,
			leader,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 120_001)),
			named_rows(&descriptor, &[(1, "c")]),
		)
		.await,
		"another update over the base",
	);
	passes.lock().unwrap().clear();
	jump_floor(&cluster, floor + 240_000).await;
	until_active(&cluster, 3).await;
	tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap()
		.expect("the third generation's reclaim page is held");
	let still_pending = index.base_reclaim_progress_for_test().await.pending_pages;
	assert!(
		still_pending >= 2,
		"stop premise: two or more pending pages: {still_pending}"
	);
	drop(index);
	let mut closing = Box::pin(cluster.close_with_result(id));
	tokio::select! {
		result = &mut closing => panic!("close finished before the held page was released: {result:?}"),
		_ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {},
	}
	let _ = release.send(());
	let (result, clean) = tokio::time::timeout(BOUND, closing)
		.await
		.expect("DC340_REQUEUE_STOP: close waited for more than one pass");
	result.unwrap();
	assert!(
		clean,
		"close records a clean shutdown with durable pending reclaim"
	);
	let after_stop = passes.lock().unwrap().clone();
	let reclaiming_after_stop: Vec<_> = after_stop.iter().filter(|pass| pass.pages() > 0).collect();
	assert_eq!(
		reclaiming_after_stop.len(),
		1,
		"DC340_REQUEUE_STOP: one reclaiming pass: {after_stop:?}"
	);
	assert!(
		reclaiming_after_stop[0].after.pending_pages >= 1,
		"DC340_REQUEUE_STOP: pending reclaim stays durable at close: {reclaiming_after_stop:?}"
	);
	assert!(
		!after_stop
			.iter()
			.any(|pass| pass.begun > reclaiming_after_stop[0].begun),
		"DC340_REQUEUE_STOP: requeue ignored stop: {after_stop:?}"
	);
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}

#[path = "maintenance_step/pending_successor.rs"]
mod pending_successor;
