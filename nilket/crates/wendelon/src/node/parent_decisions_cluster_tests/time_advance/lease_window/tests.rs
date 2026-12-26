use super::*;
use crate::node::test_time::lease_passes::{Chunk, Pass};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::{Acquire, Release};

async fn fixture() -> (TestTime, Cluster, BTreeSet<u32>, u32) {
	let time = TestTime::new();
	let (cluster, leader, descriptor) = ready_with({
		let time = time.clone();
		Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			None
		})
	})
	.await;
	let meta = write_meta(&descriptor, 1, uuid_v7_at(time.clock.now_ms()));
	assert_committed(
		&write_through(
			&cluster,
			leader,
			meta,
			named_rows(&descriptor, &[(1, "k9")]),
		)
		.await,
		"seal placement",
	);
	let full: BTreeSet<_> = NODES.into_iter().collect();
	for id in &full {
		time.wakes(*id).leases.watch_leases();
	}
	passes(
		&time,
		&full,
		|w| &w.leases,
		"initial lease",
		Instant::now() + BOUND,
	)
	.await
	.unwrap();
	let pre = view(&cluster, leader).await;
	let holder = pre
		.leases
		.values()
		.find(|l| renewal_required(&pre, &full, l, time.clock.now_ms()))
		.expect("a live lease with an established lineage")
		.holder
		.id;
	(time, cluster, full, holder)
}

async fn step(
	cluster: &Cluster,
	time: &TestTime,
	full: &BTreeSet<u32>,
) -> (Result<bool, String>, Window) {
	let mut record = Record {
		keep_lease_window: true,
		..Record::default()
	};
	let result = one_step(
		cluster,
		time,
		full,
		time.clock.now_ms() + 1500,
		Instant::now() + STEP_BOUND,
		&mut record,
	)
	.await;
	let window = record
		.lease_window
		.unwrap_or_else(|| panic!("step did not reach restoration: {result:?}"));
	(result, window)
}

fn history(time: &TestTime, holder: u32) -> History {
	time.wakes(holder)
		.leases
		.watch_leases()
		.lock()
		.unwrap()
		.clone()
}

fn answer(h: &History, t: Ticket, deadline: Instant) -> &Finished {
	h.records
		.iter()
		.find(|r| group(r, t, deadline) == Some(Group::Answering))
		.expect("retained answering pass")
}

/// D2: the holder's sample and then its owner task's state, against the bound that failed.
fn sampled(
	cluster: &Cluster,
	time: &TestTime,
	holder: u32,
	t: Ticket,
	bound: Instant,
	after: u64,
) -> String {
	let sample = time.wakes(holder).leases.sample_leases();
	let owner_finished = cluster.node(holder).handles.lease_manager.is_finished();
	render_sample(holder, t, bound, after, &sample, owner_finished)
}

fn render_sample(
	holder: u32,
	t: Ticket,
	bound: Instant,
	after: u64,
	sample: &Sample,
	owner_finished: bool,
) -> String {
	let mut out = String::new();
	sampled_report(
		&mut out,
		holder,
		Some(t),
		bound,
		sample,
		owner_finished,
		Some(after),
	);
	out
}

/// What a wait for a later all-target grant observed against its bound `by`.
enum Later {
	/// Ended by `by` and observed by `by`.
	Granted(Arc<Finished>),
	/// Found, but it ended after `by` or was observed after it.
	Late {
		record: Arc<Finished>,
		observed_at: Instant,
	},
	/// None observed by `by`.
	Missing,
}

impl Later {
	/// The failure reason, keeping the end and observation instants against `by`.
	fn reason(&self, by: Instant) -> String {
		match self {
			Later::Granted(_) => "granted in time".to_owned(),
			Later::Late {
				record,
				observed_at,
			} => format!(
				"late grant: seq {} ended {}, observed {}",
				record.seq,
				rel(record.end, by),
				rel(*observed_at, by)
			),
			Later::Missing => "Elapsed".to_owned(),
		}
	}
}

async fn later_grant(time: &TestTime, t: Ticket, after: u64, by: Instant) -> Later {
	tokio::time::timeout_at(by, async {
		loop {
			if let Some(record) = history(time, t.holder)
				.records
				.into_iter()
				.find(|r| r.seq > after && all_granted(r))
			{
				let observed_at = Instant::now();
				return if record.end <= by && observed_at <= by {
					Later::Granted(record)
				} else {
					Later::Late {
						record,
						observed_at,
					}
				};
			}
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	})
	.await
	.unwrap_or(Later::Missing)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_paused_holders_real_step_keeps_the_in_time_evidence_when_a_later_pass_grants() {
	let (time, cluster, full, holder) = fixture().await;
	let pause = &cluster
		.node(holder)
		.data_server
		.decision_peer_for_test()
		.pause_lease_refresh;
	pause.store(true, Release);
	let (result, window) = step(&cluster, &time, &full).await;
	let err = result.expect_err("missing live lease evidence must refuse the step");
	assert!(
		err.contains("failed in judgments") && err.contains("Answering") && err.contains("paused"),
		"{err}"
	);
	let j = window.last.as_ref().expect("an in-time judgment");
	assert!(
		!j.missing.is_empty()
			&& j.missing
				.iter()
				.all(|r| r.holder == holder && r.incarnation.is_some()),
		"{:?}",
		j.missing
	);
	for &t in &window.tickets {
		assert_eq!(
			answer(&history(&time, t.holder), t, window.deadline)
				.pass
				.stop
				== "paused",
			t.holder == holder
		);
	}
	let t = *window.tickets.iter().find(|t| t.holder == holder).unwrap();
	let in_time = |h: &History| {
		h.records
			.iter()
			.filter(|r| {
				r.end <= window.deadline
					&& matches!(
						group(r, t, window.deadline),
						Some(Group::Answering | Group::LaterInTime)
					)
			})
			.map(|r| (r.seq, r.pass.stop))
			.collect::<Vec<_>>()
	};
	let before = in_time(&history(&time, holder));
	assert!(!before.is_empty() && before.iter().all(|(_, s)| *s == "paused"));
	// The failed step has spent its slack. Request the context observation now;
	// waiting for another one-second tick would race the next replica's takeover.
	let by =
		window.deadline + Duration::from_millis(crate::consensus::decisions::TAKEOVER_GRACE_MS / 2);
	let wake = &time.wakes(holder).leases;
	pause.store(false, Release);
	let requested_at = Instant::now();
	if requested_at >= by {
		// No follow-up is requested; the sample is read against the step's own ticket.
		panic!(
			"context request missed its own pre-takeover bound{}",
			sampled(&cluster, &time, holder, t, by, before.last().unwrap().0)
		);
	}
	let followup = Ticket {
		holder,
		requested_at,
		number: wake.request(),
	};
	if let Err(why) = wake.completed(followup.number, by).await {
		panic!(
			"context ticket answered within its own bound: {why:?}{}",
			sampled(
				&cluster,
				&time,
				holder,
				followup,
				by,
				before.last().unwrap().0
			)
		);
	}
	let post = history(&time, holder);
	let granted = answer(&post, followup, by);
	assert!(
		all_granted(granted) && granted.seq > before.last().unwrap().0,
		"{granted:?}"
	);
	assert_eq!(group(granted, t, window.deadline), Some(Group::Context));
	assert_eq!(in_time(&history(&time, holder)), before);
	super::super::controls::shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_scheduled_grant_with_the_same_ticket_is_later_than_the_paused_answer() {
	let (time, cluster, _, holder) = fixture().await;
	let wake = &time.wakes(holder).leases;
	let pause = &cluster
		.node(holder)
		.data_server
		.decision_peer_for_test()
		.pause_lease_refresh;
	pause.store(true, Release);
	let prior = wake.begin();
	let requested_at = Instant::now();
	let t = Ticket {
		holder,
		requested_at,
		number: wake.request(),
	};
	assert_eq!(t.number, prior + 1);
	let deadline = requested_at + BOUND;
	wake.completed(t.number, deadline).await.unwrap();
	let h = history(&time, holder);
	let first = answer(&h, t, deadline);
	assert_eq!(first.pass.stop, "paused");
	assert!(first.pass.targets.is_some_and(|n| n > 0));
	assert_eq!(wake.begin(), t.number);
	pause.store(false, Release);
	let by = Instant::now() + cluster.configs[&holder].data_ring_lease_ttl;
	let later = match later_grant(&time, t, first.seq, by).await {
		Later::Granted(later) => later,
		failed => panic!(
			"later owner pass granted its targets in time: {}{}",
			failed.reason(by),
			sampled(&cluster, &time, holder, t, by, first.seq)
		),
	};
	assert_eq!(later.begun, first.begun);
	assert_eq!(group(&later, t, by), Some(Group::LaterInTime));
	assert_eq!(answer(&history(&time, holder), t, by).seq, first.seq);
	assert_eq!(wake.begin(), t.number);
	super::super::controls::shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_restored_step_has_a_grant_from_each_answering_holder() {
	let (time, cluster, full, _) = fixture().await;
	let (result, window) = step(&cluster, &time, &full).await;
	assert!(result.unwrap());
	let last = window.last.as_ref().unwrap();
	assert!(last.missing.is_empty() && window.pre_vote.is_some() && last.vote == window.pre_vote);
	assert_eq!(window.tickets.len(), full.len());
	for &t in &window.tickets {
		let h = history(&time, t.holder);
		let first = answer(&h, t, window.deadline);
		assert!(
			all_granted(first)
				&& first.end < last.started
				&& first.pass.leader == Some(window.leader)
				&& first.pass.chunks.iter().all(|c| c.leader == window.leader),
			"{first:?}"
		);
	}
	super::super::controls::shut_down(cluster).await;
}

#[test]
fn incomplete_identity_eviction_and_late_evidence_withhold_attribution() {
	let at = Instant::now();
	let deadline = at + Duration::from_secs(1);
	let t = Ticket {
		holder: 41,
		number: 2,
		requested_at: at,
	};
	let id = LeaseTarget {
		holder: 41,
		range: 7,
		generation: Some(2),
		incarnation: Some(crate::consensus::StoreIncarnation::from_raw(9)),
	};
	let mut missing = id;
	missing.range = 8;
	let mut w = Window {
		tickets: vec![t],
		leader: 42,
		pre_vote: None,
		deadline,
		last: Some(Judgment {
			started: deadline,
			vote: None,
			missing: vec![id, missing],
		}),
	};
	let mut h = History::default();
	for (seq, prior, begun, end) in [
		(0, 1, 1, at),
		(1, 1, 2, at),
		(2, 2, 2, deadline),
		(3, 2, 2, deadline + Duration::from_millis(1)),
	] {
		h.records.push_back(Arc::new(Finished {
			seq,
			prior,
			begun,
			start: at,
			end,
			pass: Pass {
				leader: Some(42),
				targets: Some(1),
				stop: if seq == 2 { "completed" } else { "unanswered" },
				chunks: vec![Chunk {
					leader: 42,
					selected_at: at,
					targets: vec![id],
					outcome: if seq == 2 {
						Outcome::Refused(crate::schema::LeaseStatus::DENIED_NOT_LEADER)
					} else {
						Outcome::Unanswered
					},
				}],
				..Pass::default()
			},
		}));
	}
	let mut report = String::new();
	w.holder_report(&mut report, t, &h);
	for text in [
		"BeforeTicket seq 0",
		"Answering seq 1",
		"whole-request refusal",
		"LaterInTime seq 2",
		"Context seq 3",
		"2 retained in-time",
		"unattributed (no matching chunk identity)",
		"may have committed later",
		"leader history or ordering not established",
	] {
		assert!(report.contains(text), "{report}");
	}
	assert_eq!(
		report
			.matches("missing identities by this pass's outcome")
			.count(),
		2
	);
	let vote = Some(Vote::new_committed(3, 42));
	w.pre_vote = vote;
	w.last.as_mut().unwrap().vote = vote;
	report.clear();
	w.holder_report(&mut report, t, &h);
	assert_eq!(
		report
			.matches("same committed leader, pass finished before judgment began")
			.count(),
		1,
		"{report}"
	);
	assert!(
		report.contains("pass did not finish before the last in-time judgment began"),
		"{report}"
	);
	let observed = w.last.take();
	report.clear();
	w.holder_report(&mut report, t, &h);
	assert!(
		report.contains("missing range identities unobserved")
			&& !report.contains("0 missing pre-step identities")
			&& !report.contains("missing identities by this pass's outcome"),
		"{report}"
	);
	w.last = observed;
	h.records.drain(..2);
	h.evicted = 2;
	report.clear();
	w.holder_report(&mut report, t, &h);
	assert!(
		report.contains("2 evicted")
			&& !report.contains("missing identities by this pass's outcome"),
		"{report}"
	);
}

use crate::node::test_time::PassWake;
use crate::node::test_time::lease_passes;
use tokio::sync::Notify;

/// D1: a scripted pass run through the real `observed` wrapper. `before` runs, the pass
/// signals `entered` and waits for `release`, then `after` runs.
fn hold(
	wake: &Arc<PassWake>,
	begun: u64,
	before: fn(),
	after: fn(),
) -> (tokio::task::JoinHandle<()>, Arc<Notify>, Arc<Notify>) {
	let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
	let (signal, wait) = (entered.clone(), release.clone());
	let handle = Some(wake.clone());
	let task = tokio::spawn(async move {
		lease_passes::observed(&handle, begun, async move {
			lease_passes::note(|p| {
				p.leader = Some(42);
				p.targets = Some(1);
			});
			before();
			signal.notify_one();
			wait.notified().await;
			after();
		})
		.await;
	});
	(task, entered, release)
}

/// A chunk selected and not yet polled: no submission has been observed.
fn select_chunk() {
	lease_passes::start_chunk(41, 42, &[(7, 8, Some(2))]);
}

fn chunk_unanswered() {
	lease_passes::finished_chunk(None);
}

/// The marker before a call whose await has already returned: the marker stays the last
/// point reached.
fn past_client_write() {
	lease_passes::marker("client_write");
}

fn nothing() {}

fn armed() -> Arc<PassWake> {
	let wake = Arc::new(PassWake::default());
	wake.watch_leases();
	wake
}

fn ticket(number: u64) -> Ticket {
	Ticket {
		holder: 41,
		number,
		requested_at: Instant::now(),
	}
}

fn render(s: &Sample, t: Ticket, bound: Instant) -> String {
	render_sample(41, t, bound, 0, s, false)
}

fn present(out: &str, texts: &[&str]) {
	for text in texts {
		assert!(out.contains(text), "missing {text:?}: {out}");
	}
}

fn absent(out: &str, texts: &[&str]) {
	for text in texts {
		assert!(!out.contains(text), "unexpected {text:?}: {out}");
	}
}

#[tokio::test]
async fn a_selected_chunk_reads_as_selected_and_its_pass_reads_running_only_until_it_completes() {
	let wake = armed();
	let t = ticket(wake.request());
	let (task, entered, release) = hold(&wake, wake.begin(), select_chunk, chunk_unanswered);
	entered.notified().await;
	let bound = Instant::now();
	tokio::time::sleep(Duration::from_millis(2)).await;
	let held = wake.sample_leases();
	let InFlight::Running {
		seq,
		begun,
		pass,
		read_at,
		..
	} = &held.in_flight
	else {
		panic!("{:?}", held.in_flight);
	};
	assert_eq!(
		(*seq, *begun, pass.marker.map(|(name, _)| name)),
		(1, 1, Some("chunk selected"))
	);
	assert!(*read_at > bound && held.history_at > bound && held.counters_at <= held.history_at);
	let out = render(&held, t, bound);
	present(
		&out,
		&[
			"ticket 1 not answered",
			"pass seq 1 begun 1 (began after ticket 1 was requested)",
			"last marker reached: chunk selected",
			"the pass spans the bound (started before it, read Running after it)",
			"[to remote leader 42, 1 targets from range Some(7)",
			"selected; no outcome observed yet (submission not observed)",
			"no completed pass after seq 0",
		],
	);
	absent(&out, &["sent", "pending", "Unanswered"]);
	release.notify_one();
	task.await.unwrap();
	wake.finish(t.number);
	let done = wake.sample_leases();
	assert!(matches!(done.in_flight, InFlight::None), "{done:?}");
	let r = &done.history.records[0];
	assert_eq!(
		(r.seq, r.prior, r.begun, r.pass.state),
		(1, 0, 1, State::Finished)
	);
	let out = render(&done, t, bound);
	present(
		&out,
		&[
			"ticket 1 answered",
			"no pass published as current at the history read",
			"seq 1 (0, 1]",
			"Unanswered within the pass budget (may have committed later)",
		],
	);
	absent(
		&out,
		&["read Running", "spans the bound", "no outcome observed yet"],
	);
}

#[tokio::test]
async fn a_marker_after_its_call_returned_is_the_last_point_reached_not_a_wait() {
	let wake = armed();
	let t = ticket(wake.request());
	let (task, entered, release) = hold(&wake, wake.begin(), past_client_write, nothing);
	entered.notified().await;
	let bound = Instant::now();
	tokio::time::sleep(Duration::from_millis(2)).await;
	let out = render(&wake.sample_leases(), t, bound);
	present(
		&out,
		&[
			"last marker reached: client_write",
			"(the last point reached, not a wait)",
			"the pass spans the bound",
		],
	);
	absent(&out, &["client_write spans", "selected", "[to "]);
	release.notify_one();
	task.await.unwrap();
}

#[tokio::test]
async fn an_older_running_pass_is_not_the_answer_to_a_newer_ticket() {
	let wake = armed();
	wake.request();
	let (task, entered, release) = hold(&wake, wake.begin(), select_chunk, chunk_unanswered);
	entered.notified().await;
	let newer = ticket(wake.request());
	let s = wake.sample_leases();
	assert_eq!((s.requested, s.completed, newer.number), (2, 0, 2));
	let out = render(&s, newer, Instant::now());
	present(
		&out,
		&[
			"ticket 2 not answered",
			"pass seq 1 begun 1 (began before ticket 2; no pass for ticket 2 had begun)",
		],
	);
	release.notify_one();
	task.await.unwrap();
	wake.finish(1);
	let s = wake.sample_leases();
	let far = Instant::now() + BOUND;
	assert_eq!(
		group(&s.history.records[0], newer, far),
		Some(Group::BeforeTicket)
	);
	assert!(s.completed < newer.number);
}

#[tokio::test]
async fn a_pass_published_at_the_history_read_reads_terminal_once_finished_or_cancelled() {
	let wake = armed();
	wake.request();
	// Finished after the history read and before the pass read.
	let (task, entered, release) = hold(&wake, 1, past_client_write, nothing);
	entered.notified().await;
	let captured = wake.capture_leases();
	release.notify_one();
	task.await.unwrap();
	let s = captured.read();
	assert!(
		matches!(
			s.in_flight,
			InFlight::Terminal {
				seq: 1,
				state: State::Finished,
				..
			}
		),
		"{s:?}"
	);
	let out = render(&s, ticket(1), Instant::now());
	present(
		&out,
		&[
			"was published as current at the history read",
			"under its lock was finished",
		],
	);
	absent(&out, &["read Running", "spans the bound"]);
	// Cancelled after the history read: no record, and the current entry is cleared.
	let (task, entered, _release) = hold(&wake, 1, select_chunk, nothing);
	entered.notified().await;
	let captured = wake.capture_leases();
	task.abort();
	assert!(task.await.unwrap_err().is_cancelled());
	let s = captured.read();
	assert!(
		matches!(
			s.in_flight,
			InFlight::Terminal {
				seq: 2,
				state: State::Cancelled,
				..
			}
		),
		"{s:?}"
	);
	let out = render(&s, ticket(1), Instant::now());
	present(&out, &["under its lock was cancelled"]);
	absent(&out, &["read Running", "spans the bound"]);
	let after = wake.sample_leases();
	assert!(matches!(after.in_flight, InFlight::None), "{after:?}");
	assert_eq!(
		(after.history.records.len(), after.history.last_seq),
		(1, 2)
	);
}

/// Not an owner's order (an owner runs one pass at a time): two overlapping passes on one
/// history check that a cancelled pass clears only its own current entry.
#[tokio::test]
async fn a_cancelled_pass_clears_only_its_own_current_entry() {
	let wake = armed();
	wake.request();
	let (older, entered, _keep_older) = hold(&wake, 1, nothing, nothing);
	entered.notified().await;
	let (newer, entered, _keep_newer) = hold(&wake, 1, nothing, nothing);
	entered.notified().await;
	older.abort();
	assert!(older.await.unwrap_err().is_cancelled());
	let s = wake.sample_leases();
	assert!(
		matches!(s.in_flight, InFlight::Running { seq: 2, .. }),
		"{s:?}"
	);
	newer.abort();
	assert!(newer.await.unwrap_err().is_cancelled());
	let s = wake.sample_leases();
	assert!(matches!(s.in_flight, InFlight::None), "{s:?}");
	assert!(s.history.records.is_empty());
}

/// K9b's late-success rejection goes through the same sample as its timeout, with the end
/// and observation instants against the bound. The clock is paused, so the observation
/// instant is exact.
#[tokio::test(start_paused = true)]
async fn a_late_observed_grant_is_refused_with_its_instants_and_the_sample() {
	let time = TestTime::new();
	let wake = &time.wakes(41).leases;
	wake.watch_leases();
	let t = ticket(wake.request());
	let by = Instant::now() + Duration::from_millis(50);
	let granted = LeaseTarget {
		holder: 41,
		range: 7,
		generation: Some(2),
		incarnation: None,
	};
	wake.watch_leases()
		.lock()
		.unwrap()
		.records
		.push_back(Arc::new(Finished {
			seq: 1,
			prior: 0,
			begun: t.number,
			start: by,
			end: by + Duration::from_millis(1),
			pass: Pass {
				leader: Some(42),
				targets: Some(1),
				stop: "completed",
				chunks: vec![Chunk {
					leader: 42,
					selected_at: by,
					targets: vec![granted],
					outcome: Outcome::Answered {
						granted: [7].into(),
						denied: BTreeSet::new(),
					},
				}],
				..Pass::default()
			},
		}));
	let later = later_grant(&time, t, 0, by).await;
	let Later::Late { observed_at, .. } = &later else {
		panic!("{}", later.reason(by));
	};
	assert_eq!(*observed_at + Duration::from_millis(50), by);
	assert_eq!(
		later.reason(by),
		"late grant: seq 1 ended 1ms after the bound, observed 50ms before the bound"
	);
	let message = format!(
		"{}{}",
		later.reason(by),
		render_sample(41, t, by, 0, &wake.sample_leases(), false)
	);
	present(
		&message,
		&[
			"holder 41: counters read",
			"seq 1 (0, 1] started",
			"granted 1 denied 0",
		],
	);
}

/// S1/S2: the real lease schedule on an armed wake, under the paused clock. Only each
/// refresh's result is scripted: a paused pass (its targets read, nothing proposed) or one
/// that grants its one target, noted as the real refresh notes them.
const TICK: Duration = Duration::from_secs(1);

/// The judgment loop's re-request interval after a missed in-time judgment.
const RE_REQUEST: Duration = Duration::from_millis(5);

fn scripted_refresh(grant: bool) {
	lease_passes::targets_read(Some(42));
	lease_passes::note(|p| {
		p.targets = Some(1);
		p.stop = "no leader";
	});
	if !grant {
		lease_passes::note(|p| p.stop = "paused");
		return;
	}
	lease_passes::start_chunk(41, 42, &[(7, 7, Some(2))]);
	let lease = crate::schema::LeaseDescriptor {
		range_start: 7,
		range_end: 7,
		..bytemuck::Zeroable::zeroed()
	};
	lease_passes::finished_chunk(Some(&Ok(vec![lease])));
	lease_passes::note(|p| p.stop = "completed");
}

struct Schedule {
	wake: Arc<PassWake>,
	grant: Arc<AtomicBool>,
	/// Kept alive for the schedule: dropping it ends the schedule at teardown.
	epoch: tokio::sync::watch::Sender<Arc<crate::network::transport::MembershipEpoch>>,
	task: tokio::task::JoinHandle<()>,
}

impl Schedule {
	/// Starts the schedule and observes its seed, begun 0, before any ticket is issued.
	async fn start() -> Self {
		let wake = armed();
		let grant = Arc::new(AtomicBool::new(false));
		let (epoch, mut epoch_rx) = tokio::sync::watch::channel(Arc::new(
			crate::network::transport::MembershipEpoch::empty(),
		));
		let handle = Some(wake.clone());
		let script = grant.clone();
		let task = tokio::spawn(async move {
			crate::network::data_server::run_lease_refresh_schedule(
				&mut epoch_rx,
				TICK,
				&handle,
				|| {
					let grant = script.load(Acquire);
					async move { scripted_refresh(grant) }
				},
			)
			.await;
		});
		let schedule = Self {
			wake,
			grant,
			epoch,
			task,
		};
		let seed = schedule.settle(1).await;
		assert_eq!(
			(seed.seq, seed.prior, seed.begun, seed.pass.stop),
			(1, 0, 0, "paused")
		);
		schedule
	}

	/// Lets the schedule run, without moving the paused clock, until pass `seq` is
	/// recorded; it must be the last one.
	async fn settle(&self, seq: u64) -> Arc<Finished> {
		for _ in 0..1000 {
			let h = self.wake.sample_leases().history;
			if let Some(r) = h.records.back().filter(|r| r.seq >= seq) {
				assert_eq!(r.seq, seq, "one pass per wake: {h:?}");
				return r.clone();
			}
			tokio::task::yield_now().await;
		}
		panic!(
			"pass {seq} was not recorded: {:?}",
			self.wake.sample_leases()
		);
	}

	fn request(&self) -> Ticket {
		ticket(self.wake.request())
	}

	/// Ends the schedule through its epoch channel and joins it.
	async fn stop(self) -> Sample {
		let sample = self.wake.sample_leases();
		drop(self.epoch);
		self.task
			.await
			.expect("the schedule ends when its epoch sender drops");
		sample
	}
}

fn same_record(a: &Finished, b: &Finished) -> bool {
	(a.seq, a.prior, a.begun, a.start, a.end, a.pass.stop)
		== (b.seq, b.prior, b.begun, b.start, b.end, b.pass.stop)
}

/// S1: a ticket answered while paused; a later tick, with no new request, grants every
/// target. The grant has the same begun ticket, a later sequence, and classifies as
/// LaterInTime; the answering record and the request count are unchanged.
#[tokio::test(start_paused = true)]
async fn a_tick_after_a_paused_answer_grants_with_the_same_begun_ticket() {
	let s = Schedule::start().await;
	let t = s.request();
	let deadline = t.requested_at + 2 * TICK;
	let first = s.settle(2).await;
	assert_eq!(
		(first.prior, first.begun, first.pass.stop),
		(0, t.number, "paused")
	);
	s.grant.store(true, Release);
	tokio::time::advance(TICK).await;
	let later = s.settle(3).await;
	let end = s.stop().await;
	assert!(all_granted(&later), "{later:?}");
	assert_eq!((later.begun, later.prior), (first.begun, t.number));
	assert!(later.seq > first.seq && later.end == t.requested_at + TICK);
	assert_eq!(group(&first, t, deadline), Some(Group::Answering));
	assert_eq!(group(&later, t, deadline), Some(Group::LaterInTime));
	assert!(same_record(answer(&end.history, t, deadline), &first));
	assert_eq!((end.requested, end.completed), (1, 1));
	assert_eq!(end.history.records.len(), 3);
}

/// S2: T0 and the re-requests are answered while paused up to a fixed deadline; a grant
/// strictly after it classifies as Context, and the answering record and in-time set stay
/// exactly as they were.
#[tokio::test(start_paused = true)]
async fn re_requests_answered_paused_to_the_deadline_leave_a_later_grant_as_context() {
	let s = Schedule::start().await;
	let t = s.request();
	let deadline = t.requested_at + 10 * RE_REQUEST;
	let first = s.settle(2).await;
	assert_eq!(
		(first.prior, first.begun, first.pass.stop),
		(0, t.number, "paused")
	);
	let mut seq = 2;
	while Instant::now() + RE_REQUEST <= deadline {
		tokio::time::advance(RE_REQUEST).await;
		s.request();
		seq += 1;
		s.settle(seq).await;
	}
	assert_eq!((seq, Instant::now()), (12, deadline));
	let in_time = |h: &History| {
		h.records
			.iter()
			.filter(|r| {
				r.end <= deadline
					&& matches!(
						group(r, t, deadline),
						Some(Group::Answering | Group::LaterInTime)
					)
			})
			.map(|r| (r.seq, r.prior, r.begun, r.pass.stop))
			.collect::<Vec<_>>()
	};
	let before = in_time(&s.wake.sample_leases().history);
	let expected: Vec<_> = (2..=seq).map(|n| (n, n - 2, n - 1, "paused")).collect();
	assert_eq!(before, expected);
	s.grant.store(true, Release);
	tokio::time::advance(Duration::from_millis(1)).await;
	let followup = s.request();
	let grant = s.settle(seq + 1).await;
	let end = s.stop().await;
	assert!(all_granted(&grant), "{grant:?}");
	assert!(grant.end > deadline);
	assert_eq!(group(&grant, t, deadline), Some(Group::Context));
	assert_eq!(
		group(&grant, followup, followup.requested_at + BOUND),
		Some(Group::Answering)
	);
	assert!(same_record(answer(&end.history, t, deadline), &first));
	assert_eq!(in_time(&end.history), before);
	assert_eq!((end.requested, end.completed), (12, 12));
}
