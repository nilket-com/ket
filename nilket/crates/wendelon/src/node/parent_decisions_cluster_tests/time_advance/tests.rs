//! ADR 0147 controls: a clock step is restored at one leadership.

use super::*;

/// A three-node cluster on one [`TestTime`] with a sealed placement, so lineages and leases
/// exist to renew: its time, the cluster, its leader slot and the Full members.
async fn written_cluster() -> (TestTime, Cluster, u32, BTreeSet<u32>) {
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
		&write_through(&cluster, leader, meta, named_rows(&descriptor, &[(1, "a")])).await,
		"a write",
	);
	(time, cluster, leader, NODES.into_iter().collect())
}

/// Moves leadership from slot `from` to slot `to` with the real OpenRaft election there, and
/// returns the new leadership once every member follows it.
///
/// A stand inside the voters' lease on the old leader is lost, yet deposes it, so `to` stands
/// again. The others may not stand meanwhile: each node draws its election timeout once, so one
/// that drew a short one could win every round. A member whose log is ahead of `to`'s refuses
/// it, so after `STANDS` lost ones the others are let stand, for one of them to lead and bring
/// `to` there.
async fn transfer_to(cluster: &Cluster, from: u32, to: u32) -> Leadership {
	const STANDS: u32 = 8;
	let node = cluster.node(to);
	let raft = &node.raft;
	let instance = raft.metrics().borrow().id;
	let lease = Duration::from_millis(node.consensus_timing.election_max_millis);
	let bound = Instant::now() + Duration::from_secs(30);
	let bar = || async {
		setup_leadership::guard_members(cluster, Some(to))
			.await
			.unwrap()
	};
	let mut barred = Some(bar().await);
	let mut stands = 0;
	let mut elected: Option<Instant> = None;
	loop {
		if let Some(now) = leadership(cluster, to)
			&& NODES.iter().all(|slot| {
				cluster.node(*slot).raft.metrics().borrow().current_leader == Some(instance)
			}) {
			return now;
		}
		assert!(
			Instant::now() < bound,
			"slot {to} did not take the leadership from slot {from}"
		);
		// Poll often, so the held step loses little of its slack; stand again at most every
		// 250 ms.
		if raft.metrics().borrow().current_leader != Some(instance)
			&& elected.is_none_or(|at| at.elapsed() >= Duration::from_millis(250))
		{
			if stands == STANDS {
				drop(barred.take());
				tokio::time::sleep(lease * 4).await;
				barred = Some(bar().await);
				stands = 0;
				continue;
			}
			raft.trigger().elect().await.unwrap();
			stands += 1;
			elected = Some(Instant::now());
		}
		tokio::time::sleep(Duration::from_millis(25)).await;
	}
}

/// Moves leadership away from slot `from` to another member.
async fn transfer(cluster: &Cluster, from: u32) -> Leadership {
	let to = *NODES.iter().find(|slot| **slot != from).unwrap();
	transfer_to(cluster, from, to).await
}

/// Advances the cluster's wall clock by one short step while a control holds it at `at` and
/// moves the leadership; returns the step's result, its record and the new leadership.
async fn step_across_a_transfer(
	cluster: &Cluster,
	time: &TestTime,
	full: &BTreeSet<u32>,
	leader: u32,
	at: Point,
	mut record: Record,
) -> (Result<(), String>, Record, Leadership) {
	let pause = Pause::new(at);
	record.pause = Some(pause.clone());
	let target = time.clock.now_ms() + 200;
	let (result, moved) = tokio::join!(
		advance_to(
			cluster,
			time,
			full,
			target,
			Instant::now() + Duration::from_secs(60),
			&mut record,
		),
		async {
			pause.reached().await;
			let moved = transfer(cluster, leader).await;
			pause.release();
			moved
		}
	);
	(result, record, moved)
}

/// The first step's wakes, which must run first at `from` and last at `to`, every one with the
/// step's one W, pre-step applied index, deadline and scan mark.
fn wakes_moved(record: &Record, from: Leadership, to: Leadership) {
	let wakes: Vec<&Wake> = record.wakes.iter().filter(|wake| wake.step == 1).collect();
	assert!(wakes.len() >= 2, "a second wake: {wakes:?}");
	assert_eq!(wakes[0].leadership, from, "{wakes:?}");
	assert_eq!(wakes[wakes.len() - 1].leadership, to, "{wakes:?}");
	for wake in &wakes[1..] {
		assert_eq!(
			(
				wake.w,
				wake.pre_applied,
				wake.deadline,
				wake.scanned_through
			),
			(
				wakes[0].w,
				wakes[0].pre_applied,
				wakes[0].deadline,
				wakes[0].scanned_through
			),
			"{wakes:?}"
		);
	}
}

/// The scripted cross-leadership control. Two observations at different leaderships, each
/// short of a different predicate: their inputs together would restore, neither restores
/// alone. Only a held observation is judged, so neither is credited; a later observation that
/// holds at the new leadership and passes in full restores the step. Expiry without one
/// credits nothing.
#[test]
fn an_observation_never_mixes_two_leaderships() {
	use super::controls::{MARGIN, W, entry, lease, lineage};
	let full: BTreeSet<u32> = [1, 2].into_iter().collect();
	let pre = super::controls::view(10, lease(W - 1_000, W + 2_000), lineage(4), W - 1);
	let renewed = lease(W + 5, W + 3_005);
	let entries = [entry(11, W + 5, renewed, 4)];
	let judged = |post: &View, samples: &[(u32, u64, Duration)]| {
		judge(
			&pre,
			post,
			&entries,
			samples,
			W + 5,
			W,
			MARGIN,
			&full,
			W - 1,
			&mut Vec::new(),
		)
	};
	// The old leadership: a post-step sample, but its applied decision clock is below W.
	let old_view = super::controls::view(12, renewed, lineage(4), W - 1);
	let old_samples = [(2, W + 1, Duration::ZERO)];
	// The new leadership: its decision clock is past W, but it holds no post-step sample yet.
	let new_view = super::controls::view(12, renewed, lineage(4), W + 5);
	let only_old = judged(&old_view, &old_samples);
	let only_new = judged(&new_view, &[]);
	assert!(
		only_old
			.iter()
			.any(|why| why.starts_with("the applied decision clock")),
		"{only_old:?}"
	);
	assert!(
		only_new
			.iter()
			.any(|why| why.contains("fresh post-step voter samples")),
		"{only_new:?}"
	);
	assert!(
		judged(&new_view, &old_samples).is_empty(),
		"the union of the two observations' inputs would restore"
	);

	// An observation is held only when the same leadership reports itself on both sides.
	let old = Leadership {
		slot: 1,
		instance: 1,
		term: 5,
	};
	let new_term = Leadership { term: 6, ..old };
	let new_slot = Leadership {
		slot: 2,
		instance: 2,
		..new_term
	};
	assert!(held(old, Some(old), Some(old)));
	assert!(
		!held(old, Some(old), Some(new_term)),
		"a new term at the same slot"
	);
	assert!(!held(old, Some(old), Some(new_slot)), "another slot");
	assert!(!held(old, Some(old), None), "no longer leading");
	assert!(!held(old, Some(new_term), Some(old)), "opened elsewhere");

	// Neither single-leadership observation restores; a full one at the new leadership does.
	let stepped = Instant::now();
	let deadline = stepped + Duration::from_secs(1);
	let mut restoration = Restoration::new(stepped, deadline);
	restoration.enter("judgments");
	assert_eq!(restoration.judged(only_old.clone(), stepped), None);
	assert_eq!(restoration.judged(only_new.clone(), stepped), None);
	let new_samples = [(2, W + 2, Duration::ZERO)];
	let full_new = judged(&new_view, &new_samples);
	assert!(full_new.is_empty(), "{full_new:?}");
	assert_eq!(restoration.judged(full_new, stepped), Some(Ok(())));

	// Expiry with no credited pass fails, whatever leadership any observation had.
	let mut expiring = Restoration::new(stepped, deadline);
	expiring.enter("judgments");
	assert_eq!(expiring.judged(only_old, stepped), None);
	assert!(matches!(
		expiring.judged(only_new, deadline + Duration::from_millis(1)),
		Some(Err(_))
	));
}

/// The forced-transfer control: a real OpenRaft election moves the leadership after the wake
/// and before the step's first judgment. The step runs its wake again at the new leadership
/// with the same W, baselines, scan mark and deadline, restores there and records the
/// transition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_step_restores_at_the_leadership_it_moved_to() {
	let (time, cluster, leader, full) = written_cluster().await;
	let before = leadership(&cluster, leader).expect("the leader reports itself");
	let (result, record, moved) = step_across_a_transfer(
		&cluster,
		&time,
		&full,
		leader,
		Point::Judging,
		Record::default(),
	)
	.await;
	result.unwrap_or_else(|why| panic!("{why}"));
	let transition = record
		.transitions
		.iter()
		.find(|transition| transition.to == moved)
		.unwrap_or_else(|| panic!("no transition to {moved:?}: {:?}", record.transitions));
	assert_eq!(transition.from, before, "{transition:?}");
	assert_eq!(transition.step, 1, "{transition:?}");
	assert!(!transition.discarded, "{transition:?}");
	assert_ne!(moved.slot, leader);
	wakes_moved(&record, before, moved);
	super::controls::shut_down(cluster).await;
}

/// The interrupted-observation control: the leadership moves between a judgment's view read
/// and its other reads, which stay pinned to the old leader. The observation is discarded:
/// its transition says so, the scan mark did not move for it, and the step restores at the new
/// leadership.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_observation_read_across_a_transfer_is_discarded() {
	let (time, cluster, leader, full) = written_cluster().await;
	let before = leadership(&cluster, leader).expect("the leader reports itself");
	let mut record = Record::default();
	record.scanned_through = view(&cluster, leader).await.applied;
	let mark = record.scanned_through;
	let (result, record, moved) =
		step_across_a_transfer(&cluster, &time, &full, leader, Point::BetweenReads, record).await;
	result.unwrap_or_else(|why| panic!("{why}"));
	let first = record
		.transitions
		.first()
		.unwrap_or_else(|| panic!("no transition: {:?}", record.transitions));
	assert!(
		first.discarded && first.stage == "an observation",
		"{first:?}"
	);
	assert_eq!(first.from, before, "{first:?}");
	assert_eq!(first.to, moved, "{first:?}");
	assert_eq!(
		first.scanned_through, mark,
		"the discarded observation moved no scan mark: {first:?}"
	);
	assert!(record.scanned_through > mark, "the restored step scanned");
	wakes_moved(&record, before, moved);
	super::controls::shut_down(cluster).await;
}

/// The same-slot control, with a scripted term: between a judgment's view read and its other
/// reads the leader slot starts reporting a later term ([`TermScript`]), while the cluster
/// serves it as before. The observation is discarded, and the step runs its wake again at the
/// new term with the same W, baselines, scan mark and deadline before it restores there.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_term_at_the_same_slot_restarts_the_wake() {
	let (time, cluster, leader, full) = written_cluster().await;
	let before = leadership(&cluster, leader).expect("the leader reports itself");
	let mut record = Record::default();
	record.scanned_through = view(&cluster, leader).await.applied;
	let mark = record.scanned_through;
	let pause = Pause::new(Point::BetweenReads);
	record.pause = Some(pause.clone());
	let script = Arc::new(TermScript::default());
	let target = time.clock.now_ms() + 200;
	let (result, ()) = SCRIPTED_TERMS
		.scope(script.clone(), async {
			tokio::join!(
				advance_to(
					&cluster,
					&time,
					&full,
					target,
					Instant::now() + Duration::from_secs(60),
					&mut record,
				),
				async {
					pause.reached().await;
					script.raise(leader, 1);
					pause.release();
				}
			)
		})
		.await;
	result.unwrap_or_else(|why| panic!("{why}"));
	let raised = Leadership {
		term: before.term + 1,
		..before
	};
	let first = record
		.transitions
		.first()
		.unwrap_or_else(|| panic!("no transition; wakes {:?}", record.wakes));
	assert!(
		first.discarded && first.stage == "an observation",
		"{first:?}"
	);
	assert_eq!((first.from, first.to), (before, raised), "{first:?}");
	assert_eq!(first.scanned_through, mark, "{first:?}");
	assert!(record.scanned_through > mark, "the restored step scanned");
	wakes_moved(&record, before, raised);
	super::controls::shut_down(cluster).await;
}

/// DC-297, ADR 0147: a first Cut is credited only while the selected leadership still reports
/// itself. Once the selected slot reports a later term, the Cut ends the sample as a
/// transition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_cut_after_a_new_term_is_a_transition() {
	use crate::consensus::monitor::PhysicalClock;
	let (time, cluster, leader, at_selection, follower) = super::controls::retry_cluster().await;
	let script = Arc::new(TermScript::default());
	let result = SCRIPTED_TERMS
		.scope(
			script.clone(),
			directed_sample(
				&cluster,
				follower,
				leader,
				Some(at_selection),
				time.clock.now_ms(),
				Instant::now() + Duration::from_secs(10),
				|_| {
					let (cluster, script) = (&cluster, &script);
					async move {
						let answer =
							super::controls::routed_cut(cluster, leader, follower, false).await;
						script.raise(leader, 1);
						answer
					}
				},
			),
		)
		.await;
	assert!(
		matches!(&result, Ok(Directed::Moved { first }) if first.starts_with("a first Cut; slot")),
		"{result:?}"
	);
	super::controls::shut_down(cluster).await;
}

/// DC-297, ADR 0147: under a stable selected leadership, a first Cut served by another slot is
/// refused, as the same retry is: the selected leader still reports itself, so the answer is a
/// misroute, never a credited sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_cut_from_another_slot_under_a_stable_leader_is_refused() {
	use crate::consensus::monitor::PhysicalClock;
	let (time, cluster, leader, at_selection, follower) = super::controls::retry_cluster().await;
	let other = *NODES.iter().find(|slot| **slot != leader).unwrap();
	let result = directed_sample(
		&cluster,
		follower,
		leader,
		Some(at_selection),
		time.clock.now_ms(),
		Instant::now() + Duration::from_secs(10),
		|_| std::future::ready((Some(other), CutResponse::Cut(0))),
	)
	.await;
	assert!(
		result.as_ref().is_err_and(|e| e.contains(&format!(
			"a first Cut served by slot Some({other}), not the step's leader slot {leader}"
		))),
		"{result:?}"
	);
	assert_eq!(leading(&cluster, leader), Some(at_selection));
	super::controls::shut_down(cluster).await;
}

/// DC-297, ADR 0147: a retry Cut served by a new leader after a real transfer is a transition,
/// not a misroute: the selected slot no longer reports the selected term, and that is checked
/// before the serving slot is.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_retry_cut_from_a_new_leader_is_a_transition() {
	use crate::consensus::monitor::PhysicalClock;
	let (time, cluster, leader, at_selection, follower) = super::controls::retry_cluster().await;
	let third = *NODES
		.iter()
		.find(|slot| **slot != leader && **slot != follower)
		.unwrap();
	let moved = std::sync::Mutex::new(None);
	let result = directed_sample(
		&cluster,
		follower,
		leader,
		Some(at_selection),
		time.clock.now_ms(),
		Instant::now() + Duration::from_secs(40),
		|n| {
			let (cluster, moved) = (&cluster, &moved);
			async move {
				if n == 2 {
					let now = transfer_to(cluster, leader, third).await;
					*moved.lock().unwrap() = Some(now);
				}
				super::controls::routed_cut(cluster, leader, follower, n == 1).await
			}
		},
	)
	.await;
	let moved = moved
		.lock()
		.unwrap()
		.take()
		.expect("the leadership moved before the retry");
	assert!(
		matches!(&result, Ok(Directed::Moved { first }) if first.contains(&format!(
			"its retry was a Cut served by slot Some({})",
			moved.slot
		))),
		"{result:?} after the move to {moved:?}"
	);
	super::controls::shut_down(cluster).await;
}
