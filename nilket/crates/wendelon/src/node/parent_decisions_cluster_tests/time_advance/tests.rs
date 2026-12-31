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

/// A hold of one member's data owner, as a long build is: the owner parks after the pass that
/// answers a ticket of its own, so the next ticket for it stays unanswered until `release`.
/// Returns once the owner is parked.
async fn park_data_owner(time: &TestTime, member: u32) -> Arc<tokio::sync::Semaphore> {
	let (_, entered, release) = time.wakes(member).data.request_and_hold();
	tokio::time::timeout(Duration::from_secs(30), entered.acquire())
		.await
		.unwrap_or_else(|_| panic!("node {member}'s data owner never parked"))
		.unwrap()
		.forget();
	release
}

/// Releases `holds` once `after` has passed, and returns when it did.
fn release_after(
	holds: Vec<Arc<tokio::sync::Semaphore>>,
	after: Duration,
) -> tokio::task::JoinHandle<Instant> {
	tokio::spawn(async move {
		tokio::time::sleep(after).await;
		let at = Instant::now();
		for hold in holds {
			hold.add_permits(1);
		}
		at
	})
}

/// A second of wall time, in as many steps as the lease slack asks for.
async fn one_short_step(
	cluster: &Cluster,
	time: &TestTime,
	full: &BTreeSet<u32>,
	record: &mut Record,
) -> Result<(), String> {
	use crate::consensus::monitor::PhysicalClock;
	let target = time.clock.now_ms() + 1_000;
	advance_to(
		cluster,
		time,
		full,
		target,
		Instant::now() + Duration::from_secs(60),
		record,
	)
	.await
}

/// The lease TTL of the cluster, and a hold longer than one whole lease and well inside a
/// step's bound.
fn ttl_and_hold(cluster: &Cluster, leader: u32) -> (Duration, Duration) {
	let ttl = cluster.configs[&leader].data_ring_lease_ttl;
	let hold = ttl + Duration::from_secs(1);
	assert!(
		hold + Duration::from_secs(2) < STEP_BOUND,
		"the hold fits a step: {hold:?}"
	);
	(ttl, hold)
}

/// The expiry of every Full member's lease at the leader, by range.
async fn lease_expiries(
	cluster: &Cluster,
	leader: u32,
	full: &BTreeSet<u32>,
) -> BTreeMap<u64, u64> {
	view(cluster, leader)
		.await
		.leases
		.iter()
		.filter(|(_, lease)| full.contains(&lease.holder.id))
		.map(|(range, lease)| (*range, lease.lease_expiry.physical_ms))
		.collect()
}

/// A data pass longer than a whole lease is no part of a step's restoration: the production
/// lease owners do not wait for a build, so the leases are renewed in time, the step is
/// restored, and it ends only when the data pass has. The step after it is restored as well:
/// the owners' own timers kept the leases alive through the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_data_pass_longer_than_a_lease_fails_no_step_whose_leases_were_renewed() {
	use crate::consensus::monitor::PhysicalClock;
	let (time, cluster, leader, full) = written_cluster().await;
	let (ttl, hold) = ttl_and_hold(&cluster, leader);
	let member = *NODES.iter().find(|id| **id != leader).unwrap();
	let before = lease_expiries(&cluster, leader, &full).await;
	assert!(!before.is_empty(), "leases to renew");
	let release = park_data_owner(&time, member).await;
	let held_from = Instant::now();
	let released = release_after(vec![release], hold);
	let mut record = Record::default();
	let first = one_short_step(&cluster, &time, &full, &mut record).await;
	let returned = Instant::now();
	first.unwrap_or_else(|why| panic!("the step with the long data pass: {why}"));
	let first_steps = record.steps;
	assert!(first_steps >= 1, "{record:?}");
	assert!(
		released.is_finished(),
		"the step ended before its data pass did"
	);
	let released = released.await.unwrap();
	assert!(released <= returned);
	assert!(released - held_from >= ttl, "held a whole lease");
	// The first step is the one the hold falls into.
	let wake = record.wakes.first().expect("the step's wake");
	assert!(
		wake.deadline < released,
		"the data pass outlasted the restoration's deadline: {:?} before its release",
		released - wake.deadline
	);
	assert!(
		record.restore_max < hold,
		"the restoration did not wait for the data pass: {record:?}"
	);
	// The owners' own timers renewed every lease during the wait: each is past its expiry of
	// before the hold and alive now.
	let now = time.clock.now_ms();
	let after = lease_expiries(&cluster, leader, &full).await;
	for (range, expiry) in &before {
		let renewed = after
			.get(range)
			.unwrap_or_else(|| panic!("range {range} has no lease"));
		assert!(
			renewed > expiry && *renewed > now,
			"range {range}: {expiry} before the hold, {renewed} after it, now {now}"
		);
	}
	one_short_step(&cluster, &time, &full, &mut record)
		.await
		.unwrap_or_else(|why| panic!("the step after the long data pass: {why}"));
	assert!(record.steps > first_steps, "{record:?}");
	assert!(
		time.abort.latched().is_empty(),
		"{:?}",
		time.abort.latched()
	);
	super::controls::shut_down(cluster).await;
}

/// What a step's data passes propose after its restoration was judged is in the step's
/// record: the leader's and one follower's data owners are parked while a generation's target
/// is created, so no report of theirs exists at the judgment, and the scan after the wait
/// records the reports they make once released.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_step_records_what_its_data_passes_proposed_after_the_judgment() {
	use crate::consensus::monitor::PhysicalClock;
	let (time, cluster, leader, full) = written_cluster().await;
	let (_, hold) = ttl_and_hold(&cluster, leader);
	let follower = *NODES.iter().find(|id| **id != leader).unwrap();
	let parked = [leader, follower];
	let mut holds = Vec::new();
	for member in parked {
		holds.push(park_data_owner(&time, member).await);
	}
	// A target for the next generation: only the third member's data owner can report on it.
	jump_floor(&cluster, time.clock.now_ms() + 60_000).await;
	let released = release_after(holds, hold);
	let mut record = Record::default();
	one_short_step(&cluster, &time, &full, &mut record)
		.await
		.unwrap_or_else(|why| panic!("the step with the parked data owners: {why}"));
	let released = released.await.unwrap();
	let reports: Vec<(u32, Duration)> = record
		.generations
		.iter()
		.filter_map(|(event, _, at)| match event {
			GenerationEvent::Report { reporter, .. } => Some((reporter.node, *at)),
			_ => None,
		})
		.collect();
	// The generation can commit on two reports, so one parked member's report is required,
	// and none of a parked member can have been scanned before its release.
	let begun = record.begun.expect("the record's first scan");
	let late: Vec<&(u32, Duration)> = reports
		.iter()
		.filter(|(node, _)| parked.contains(node))
		.collect();
	assert!(
		!late.is_empty(),
		"no report of a parked member in the step's record: {reports:?}"
	);
	for (node, at) in late {
		assert!(
			begun + *at >= released,
			"node {node}'s report was scanned before its data owner was released"
		);
	}
	super::controls::shut_down(cluster).await;
}

/// The guard: a lease renewal that does not come by the lease's lapse still fails the step,
/// at that lapse and not at the step's bound, with every data owner free.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lease_renewal_later_than_its_lapse_still_fails_the_step() {
	let (time, cluster, leader, full) = written_cluster().await;
	let (_, hold) = ttl_and_hold(&cluster, leader);
	let member = *NODES.iter().find(|id| **id != leader).unwrap();
	// The member's lease owner waits before its next refresh: its renewal does not come.
	let release = time.wakes(member).leases.hold_lease_passes();
	let released = release_after(vec![release], hold);
	let mut record = Record::default();
	let began = Instant::now();
	let why = one_short_step(&cluster, &time, &full, &mut record)
		.await
		.expect_err("a step whose lease renewal did not come");
	let took = began.elapsed();
	assert!(why.contains("lease pass"), "{why}");
	assert!(!why.contains("data pass"), "{why}");
	assert!(
		took < hold,
		"failed at the lease's lapse and not at the step's bound, after {took:?}: {why}"
	);
	assert_eq!(record.steps, 0, "{record:?}");
	released.await.unwrap();
	super::controls::shut_down(cluster).await;
}

/// A data pass that does not end within the step fails it, by the step's bound and under that
/// name, and the step is not counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_data_pass_longer_than_the_step_fails_it_by_the_steps_bound() {
	let (time, cluster, leader, full) = written_cluster().await;
	let member = *NODES.iter().find(|id| **id != leader).unwrap();
	let release = park_data_owner(&time, member).await;
	let released = release_after(vec![release], STEP_BOUND + Duration::from_secs(2));
	let mut record = Record::default();
	let began = Instant::now();
	let why = one_short_step(&cluster, &time, &full, &mut record)
		.await
		.expect_err("a step whose data pass did not end");
	let took = began.elapsed();
	assert!(
		why.contains("data pass") && why.contains("did not end within the step"),
		"{why}"
	);
	assert!(
		took + Duration::from_secs(1) >= STEP_BOUND,
		"failed at the step's bound, after {took:?}: {why}"
	);
	assert_eq!(record.steps, 0, "{record:?}");
	released.await.unwrap();
	super::controls::shut_down(cluster).await;
}
