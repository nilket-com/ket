use super::*;
use crate::node::test_time::lease_passes::{Chunk, Pass};
use std::sync::Arc;
use std::sync::atomic::Ordering::Release;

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

async fn later_grant(time: &TestTime, t: Ticket, after: u64, by: Instant) -> Arc<Finished> {
	tokio::time::timeout_at(by, async {
		loop {
			if let Some(r) = history(time, t.holder)
				.records
				.into_iter()
				.find(|r| r.seq > after && all_granted(r))
			{
				assert!(r.end <= by && Instant::now() <= by, "late grant");
				return r;
			}
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	})
	.await
	.expect("later owner pass granted its targets in time")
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
				.stop == "paused",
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
	assert!(
		requested_at < by,
		"context request missed its own pre-takeover bound"
	);
	let followup = Ticket {
		holder,
		requested_at,
		number: wake.request(),
	};
	wake.completed(followup.number, by)
		.await
		.expect("context ticket answered within its own bound");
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
	let later = later_grant(&time, t, first.seq, by).await;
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
					targets: vec![id],
					outcome: if seq == 2 {
						Outcome::Refused(crate::schema::LeaseStatus::DENIED_NOT_LEADER)
					} else {
						Outcome::Unanswered
					},
				}],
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
