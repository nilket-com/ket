//! DST stage 1 (Codex 01a1e607, 01a1e616, 01a1e61e): the wall-time advancer for an in-process
//! ParentDecisions cluster on one [`TestTime`]. Production E, lease TTL and skew bound are
//! unchanged; only the cluster's shared wall clock moves forward, one bounded step at a time,
//! and each step is restored by evidence the cluster itself produced before the next:
//!
//! - **Before the step**, every voter that no current Full owner refreshes (a ControlOnly
//!   replacement) has its sample at the leader observed past freshness (`age >
//!   CLOCK_SAMPLE_FRESHNESS`, the gate's own rule), while the healthy clock still renews leases.
//! - **The step** is no larger than half the TTL and leaves every live Full lease `margin`
//!   (renew interval + 500 ms) of wall life.
//! - **After it**, each Full follower without a post-step sample sends the ordinary
//!   authenticated CUT (the test-directed sampling entry); each current Full lifetime's
//!   control owner answers a fresh ticket, then its data owner is asked for one and, without
//!   waiting for it, its lease owner answers one. The production owners do not wait for each
//!   other, and a data pass has no bound of its own there, so a long build may not use up the
//!   time a renewal has.
//! - **Restoration**, all observed together in one observation at one leader (ADR 0147), no
//!   later than the step's one real deadline (clamped by the lease slack and the overall
//!   deadline):
//!   - every other voter's fresh sample has `remote_ms >= W`, at least `floor(n/2)` of them,
//!     and the leader's `clock_gate` passes;
//!   - the applied decision clock is `>= W` (a stamped command committed after the step);
//!   - every live Full lease has an applied renewal witness: a grant in an `AcquireLeases`
//!     entry past the pre-step applied index whose leader stamp is `>= W`, for the expected
//!     holder, incarnation, generation and range, continuing the pre-step lease, equal to the
//!     applied lease, expiring past `W + margin`;
//!   - no lineage of a Full holder changed (no takeover, regrant or new generation);
//!   - the cluster's abort latch is empty and every Full maintenance owner is running.
//! - **After the restoration** the step waits for the data tickets, no later than the step's
//!   own bound ([`STEP_BOUND`] and the overall deadline) and with no part in the verdict, so a
//!   step still ends with every Full data owner's pass done. What those passes proposed is
//!   scanned then, apart from the judged observation's scan.
//!
//! An observation belongs to one [`Leadership`]: a leader slot, its Raft instance and term,
//! with that node reporting itself leader immediately before and after every input is read
//! from it (the view, the applied entries, the samples and the generation-scan entries). A
//! change between those reads discards the observation whole: no verdict, no scan progress.
//! When the step's leadership changes, at selection, in the wake or in a judgment, only the
//! wake runs again at the new leadership, with the original `W`, pre-step baselines and
//! deadline. Every change is recorded as a [`Transition`] and printed, even on a pass.
//!
//! A pass ticket alone is evidence of nothing here. Nothing edits a cache, a sample or a floor.

#[path = "time_advance/lease_window.rs"]
mod lease_window;
#[cfg(test)]
#[path = "time_advance/tests.rs"]
mod tests;
use super::*;
use crate::consensus::decisions::{Certificate, DecisionCommand, Lineage, Signer, Target};
use crate::network::decision_proposals::{
	CLOCK_SAMPLE_FRESHNESS, CutResponse, clock_gate, current_voters,
};
use crate::node::test_time::TestTime;
use crate::node::test_time::lease_passes::Target as LeaseTarget;
use crate::schema::LeaseDescriptor;
use lease_window::{Judgment, Ticket, Window, leader_vote};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::Instant;

/// One step's whole real budget: an owner-less voter's age-out (at most the freshness bound)
/// plus restoration, which the lease slack bounds further.
pub(super) const STEP_BOUND: Duration = Duration::from_secs(10);

/// ADR 0147: whom an observation belongs to: a leader slot, the Raft instance in it and its
/// term, as that node reports itself leader. A new term at the same slot is another leadership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Leadership {
	pub(super) slot: u32,
	pub(super) instance: u32,
	pub(super) term: u64,
}

/// The leadership `slot` reports now: `None` unless it leads in its own view.
pub(super) fn leadership(cluster: &Cluster, slot: u32) -> Option<Leadership> {
	leading(cluster, slot).map(|(instance, term)| Leadership {
		slot,
		instance,
		term,
	})
}

/// ADR 0147: whether one observation's reads were all made under `current`: its leader
/// reported `current` both before (`opening`) and after (`closing`) them.
pub(super) fn held(
	current: Leadership,
	opening: Option<Leadership>,
	closing: Option<Leadership>,
) -> bool {
	opening == Some(current) && closing == Some(current)
}

/// The cluster's leadership as its named leader slot reports itself, by `deadline`.
async fn current_leadership(cluster: &Cluster, deadline: Instant) -> Result<Leadership, String> {
	loop {
		let slot = within(deadline, "the leader", cluster.leader()).await?;
		if let Some(own) = leadership(cluster, slot) {
			return Ok(own);
		}
		if Instant::now() >= deadline {
			return Err(format!(
				"slot {slot} was named leader but did not report itself leader by the deadline"
			));
		}
		tokio::time::sleep(Duration::from_millis(10)).await;
	}
}

/// ADR 0147: a change of a step's leadership: where it was seen, the scan mark then, how much
/// of the step's one deadline was left, and whether an observation read across it was
/// discarded.
#[derive(Clone, Debug)]
pub(super) struct Transition {
	pub(super) step: u64,
	pub(super) from: Leadership,
	pub(super) to: Leadership,
	pub(super) stage: String,
	pub(super) discarded: bool,
	pub(super) scanned_through: u64,
	pub(super) before_deadline: Duration,
}

/// ADR 0147: one run of a step's wake: the leadership it served and the step's own target,
/// baseline, deadline and scan mark when it began. Every wake of one step keeps them.
#[derive(Clone, Debug)]
pub(super) struct Wake {
	pub(super) step: u64,
	pub(super) leadership: Leadership,
	pub(super) w: u64,
	pub(super) pre_applied: u64,
	pub(super) deadline: Instant,
	pub(super) scanned_through: u64,
}

/// ADR 0147 controls: a named point inside a step where a control may act.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Point {
	/// After `W = advance(s)`, before the wake.
	Stepped,
	/// Before the step's first judgment reads anything.
	Judging,
	/// Inside the step's first judgment, between its view read and its other reads.
	BetweenReads,
}

/// ADR 0147 controls: holds the first step that reaches `at` until the control releases it.
/// The step's deadline keeps running meanwhile.
pub(super) struct Pause {
	at: Point,
	used: std::sync::atomic::AtomicBool,
	reached: tokio::sync::Notify,
	release: tokio::sync::Notify,
}

impl std::fmt::Debug for Pause {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.debug_struct("Pause")
			.field("at", &self.at)
			.field("used", &self.used)
			.finish()
	}
}

impl Pause {
	pub(super) fn new(at: Point) -> Arc<Self> {
		Arc::new(Self {
			at,
			used: std::sync::atomic::AtomicBool::new(false),
			reached: tokio::sync::Notify::new(),
			release: tokio::sync::Notify::new(),
		})
	}

	/// The control's side: waits until a step is held at the point.
	pub(super) async fn reached(&self) {
		self.reached.notified().await;
	}

	/// The control's side: lets the held step go on.
	pub(super) fn release(&self) {
		self.release.notify_one();
	}

	async fn hold(&self, here: Point) {
		if here == self.at && !self.used.swap(true, std::sync::atomic::Ordering::SeqCst) {
			self.reached.notify_one();
			self.release.notified().await;
		}
	}
}

/// Holds here if the record's control asked to.
async fn pause_at(pause: &Option<Arc<Pause>>, here: Point) {
	if let Some(pause) = pause {
		pause.hold(here).await;
	}
}

/// The leader's applied view, from one state read.
#[derive(Clone, Debug)]
pub(super) struct View {
	pub(super) leader: u32,
	pub(super) applied: u64,
	pub(super) voters: BTreeSet<u32>,
	pub(super) leases: BTreeMap<u64, LeaseDescriptor>,
	pub(super) lineages: BTreeMap<u64, Lineage>,
	pub(super) clock_ms: u64,
}

/// What a run of steps did, for the record.
#[derive(Clone, Debug, Default)]
pub(super) struct Record {
	// Retained only for controls which inspect the same classifier after the step.
	keep_lease_window: bool,
	lease_window: Option<Window>,
	pub(super) steps: u64,
	pub(super) wall_advanced_ms: u64,
	pub(super) directed_samples: u64,
	/// Directed samples whose first CUT was Indeterminate and whose one retry was a Cut in
	/// time from the step's leader (DC-297), with each first result.
	pub(super) directed_retries: Vec<String>,
	/// ADR 0147: every change of a step's leadership, in order, kept on a pass too.
	pub(super) transitions: Vec<Transition>,
	/// ADR 0147: every wake, in order, a repeated one at a new leadership included.
	pub(super) wakes: Vec<Wake>,
	/// ADR 0147 controls: where a control holds the next step, if anywhere.
	pub(super) pause: Option<Arc<Pause>>,
	pub(super) age_out_waits: u64,
	pub(super) sizing_waits: u64,
	pub(super) repeated_passes: u64,
	/// Applied renewal witnesses required and found, over all steps.
	pub(super) renewals: u64,
	/// The wall clock's whole movement over the run: the explicit steps (`wall_advanced_ms`)
	/// plus the real time that passed meanwhile, kept apart.
	pub(super) wall_span_ms: u64,
	/// The leader's applied log has been scanned for generation events through this index.
	pub(super) scanned_through: u64,
	/// Every generation event applied since the scan began: the event, the steps completed
	/// when it was seen, and the real time since the record's first scan.
	pub(super) generations: Vec<(GenerationEvent, u64, Duration)>,
	/// When this record's first scan ran.
	pub(super) begun: Option<Instant>,
	pub(super) restore_total: Duration,
	pub(super) restore_max: Duration,
	/// Real time from a step's judged restoration to the end of its data passes, over all
	/// steps, and the longest: kept apart from the restoration, which it is no part of.
	pub(super) data_wait_total: Duration,
	pub(super) data_wait_max: Duration,
	/// Real time per phase, over all steps: before the step (age-out and sizing), directed
	/// samples, maintenance passes, lease passes, and observation.
	pub(super) phases: [Duration; 5],
}

/// The renewal margin: the renew interval (TTL / 3) plus 500 ms.
pub(super) fn margin_ms(ttl_ms: u64) -> u64 {
	ttl_ms / 3 + 500
}

/// Voters other than the leader that no current Full owner refreshes (`full` names the slots
/// with a current Full lifetime) and whose sample is still fresh at the leader, with its age.
pub(super) fn ownerless_fresh(
	voters: &BTreeSet<u32>,
	leader: u32,
	full: &BTreeSet<u32>,
	samples: &[(u32, u64, Duration)],
) -> Vec<(u32, Duration)> {
	samples
		.iter()
		.filter(|(peer, _, age)| {
			*peer != leader
				&& voters.contains(peer)
				&& !full.contains(peer)
				&& *age <= CLOCK_SAMPLE_FRESHNESS
		})
		.map(|(peer, _, age)| (*peer, *age))
		.collect()
}

/// The next step: at most `remaining`, at most half the TTL, leaving every live Full lease
/// (`expiries`, physical ms) `margin_ms` of wall life. `None` when no step fits now.
pub(super) fn step_size(
	now_ms: u64,
	remaining: u64,
	ttl_ms: u64,
	margin_ms: u64,
	expiries: impl IntoIterator<Item = u64>,
) -> Option<u64> {
	let mut step = remaining.min(ttl_ms / 2);
	for expiry in expiries {
		step = step.min(expiry.saturating_sub(now_ms).saturating_sub(margin_ms));
	}
	(step > 0).then_some(step)
}

/// The live leases held by current Full members at `now_ms`.
pub(super) fn live_full_leases<'a>(
	view: &'a View,
	full: &'a BTreeSet<u32>,
	now_ms: u64,
) -> impl Iterator<Item = &'a LeaseDescriptor> + 'a {
	view.leases.values().filter(move |lease| {
		full.contains(&lease.holder.id) && lease.lease_expiry.physical_ms > now_ms
	})
}

/// Whether a pre-step lease must show a renewal: live, held by a Full member, under a lineage
/// of the same holder whose first grant is not pending.
fn renewal_required(
	view: &View,
	full: &BTreeSet<u32>,
	lease: &LeaseDescriptor,
	now_ms: u64,
) -> bool {
	full.contains(&lease.holder.id)
		&& lease.lease_expiry.physical_ms > now_ms
		&& view
			.lineages
			.get(&lease.range_start)
			.is_some_and(|lineage| lineage.holder == lease.holder && !lineage.first_grant_pending)
}

/// The applied renewal witness for `range_start` (see the module doc), or why there is none.
pub(super) fn renewal_witness(
	pre: &View,
	post: &View,
	entries: &[LogEntry],
	w: u64,
	margin_ms: u64,
	range_start: u64,
) -> Result<u64, String> {
	let before = pre
		.leases
		.get(&range_start)
		.ok_or_else(|| format!("range {range_start}: no pre-step lease"))?;
	let lineage = pre
		.lineages
		.get(&range_start)
		.ok_or_else(|| format!("range {range_start}: no pre-step lineage"))?;
	let after = post
		.leases
		.get(&range_start)
		.ok_or_else(|| format!("range {range_start}: no applied lease"))?;
	if post.lineages.get(&range_start) != Some(lineage) {
		return Err(format!(
			"range {range_start}: its lineage changed ({:?} -> {:?}); a takeover, regrant or new \
			 generation is no renewal",
			lineage,
			post.lineages.get(&range_start)
		));
	}
	let mut seen = Vec::new();
	for entry in entries {
		let index = entry.log_id.index;
		let openraft::EntryPayload::Normal(crate::consensus::WendelonRequest::AcquireLeases(batch)) =
			&entry.payload
		else {
			continue;
		};
		for grant in batch
			.grants()
			.iter()
			.filter(|grant| grant.lease.range_start == range_start)
		{
			let tenure = grant.lease.holder == lineage.holder
				&& grant.lease.range_end == lineage.range_end
				&& grant.lease.epoch == lineage.epoch
				&& grant.holder_incarnation == lineage.incarnation
				&& grant.expected_generation == Some(lineage.generation);
			let continues = before.lease_expiry > grant.lease.lease_start;
			let applied = grant.lease == *after;
			let accepted = index > pre.applied
				&& index <= post.applied
				&& batch.stamp_ms() >= w
				&& tenure
				&& continues
				&& applied;
			if accepted {
				if after.lease_expiry.physical_ms <= w.saturating_add(margin_ms) {
					return Err(format!(
						"range {range_start}: renewed at index {index} but expiring at {}, not past \
						 W {w} + margin {margin_ms}",
						after.lease_expiry.physical_ms
					));
				}
				return Ok(index);
			}
			seen.push(format!(
				"index {index} stamp {} start {} (past pre {} stamp>=W {} tenure {tenure} continues \
				 {continues} applied {applied})",
				batch.stamp_ms(),
				grant.lease.lease_start.physical_ms,
				index > pre.applied && index <= post.applied,
				batch.stamp_ms() >= w,
			));
		}
	}
	Err(format!(
		"range {range_start}: no applied post-step renewal (W {w}, pre-step applied {}); grants \
		 seen: {seen:?}",
		pre.applied
	))
}

/// Everything a step's restoration still lacks (empty: restored). Pure over what was read.
#[allow(clippy::too_many_arguments)]
pub(super) fn judge(
	pre: &View,
	post: &View,
	entries: &[LogEntry],
	samples: &[(u32, u64, Duration)],
	leader_now_ms: u64,
	w: u64,
	margin_ms: u64,
	full: &BTreeSet<u32>,
	pre_now_ms: u64,
	missing_ranges: &mut Vec<LeaseTarget>,
) -> Vec<String> {
	// ADR 0147: `post` is one observation at one leadership; whose it is, and whether it held
	// across the reads, is the caller's bracket, never a comparison with the pre-step slot.
	let mut missing = Vec::new();
	let mut post_step = 0usize;
	for voter in post.voters.iter().filter(|voter| **voter != post.leader) {
		let fresh = samples
			.iter()
			.find(|(peer, _, age)| peer == voter && *age <= CLOCK_SAMPLE_FRESHNESS);
		match fresh {
			Some((_, remote, _)) if *remote >= w => post_step += 1,
			Some((_, remote, age)) => missing.push(format!(
				"voter {voter}: a fresh pre-step sample at the leader (remote {remote} < W {w}, age \
				 {age:?})"
			)),
			None => {}
		}
	}
	let needed = post.voters.len() / 2;
	if post_step < needed {
		missing.push(format!(
			"{post_step} fresh post-step voter samples, {needed} needed"
		));
	}
	if let Err(refusal) = clock_gate(leader_now_ms, post.leader, Some(&post.voters), samples) {
		missing.push(format!("the leader's clock gate: {refusal:?}"));
	}
	if post.clock_ms < w {
		missing.push(format!(
			"the applied decision clock {} is below W {w}",
			post.clock_ms
		));
	}
	for lease in pre
		.leases
		.values()
		.filter(|lease| renewal_required(pre, full, lease, pre_now_ms))
	{
		if let Err(why) = renewal_witness(pre, post, entries, w, margin_ms, lease.range_start) {
			let lineage = &pre.lineages[&lease.range_start];
			missing_ranges.push(LeaseTarget {
				range: lease.range_start,
				holder: lineage.holder.id,
				generation: Some(lineage.generation),
				incarnation: Some(lineage.incarnation),
			});
			missing.push(why);
		}
	}
	for (start, lineage) in pre
		.lineages
		.iter()
		.filter(|(_, lineage)| full.contains(&lineage.holder.id))
	{
		if post
			.lineages
			.get(start)
			.map(|after| (after.holder, after.generation))
			!= Some((lineage.holder, lineage.generation))
		{
			missing.push(format!(
				"range {start}: the lineage of Full holder {} changed to {:?}",
				lineage.holder.id,
				post.lineages.get(start)
			));
		}
	}
	missing
}

/// A step's conclusion from one observation: `Some(Ok)` restored within its deadline,
/// `Some(Err)` observed after it (even if restored: a late success is refused), `None` not yet.
pub(super) fn conclude(
	missing: &[String],
	observed_at: Instant,
	deadline: Instant,
) -> Option<Result<(), String>> {
	if observed_at > deadline {
		return Some(Err(format!(
			"observed {:?} after its deadline; still missing: {missing:?}",
			observed_at.saturating_duration_since(deadline)
		)));
	}
	missing.is_empty().then_some(Ok(()))
}

/// DC-297 (Codex 01a23868): what a step's restoration had observed when it failed, from the
/// loop's own observations: the phase it was in, the last judgment observed by the original
/// deadline, and a judgment observed after it, kept apart. Nothing here reads state or changes
/// a deadline or a success condition.
pub(super) struct Restoration {
	stepped: Instant,
	deadline: Instant,
	phase: &'static str,
	judgments: u32,
	in_time: Option<(Instant, Vec<String>)>,
	later: Option<(Instant, Vec<String>)>,
}

impl Restoration {
	pub(super) fn new(stepped: Instant, deadline: Instant) -> Self {
		Self {
			stepped,
			deadline,
			phase: "directed samples",
			judgments: 0,
			in_time: None,
			later: None,
		}
	}

	pub(super) fn enter(&mut self, phase: &'static str) {
		self.phase = phase;
	}

	/// ADR 0147: the step moved to a new leadership. Judgments made at the one it left are
	/// forgotten, so a failure reports only the new leadership's own observations (or that it
	/// made none). The step's start and deadline are kept.
	pub(super) fn moved(&mut self) {
		self.judgments = 0;
		self.in_time = None;
		self.later = None;
	}

	/// One judgment, concluded as [`conclude`] does, and kept by when it was observed.
	pub(super) fn judged(
		&mut self,
		missing: Vec<String>,
		observed_at: Instant,
	) -> Option<Result<(), String>> {
		let concluded = conclude(&missing, observed_at, self.deadline);
		self.judgments += 1;
		if observed_at <= self.deadline {
			self.in_time = Some((observed_at, missing));
		} else {
			self.later = Some((observed_at, missing));
		}
		concluded
	}

	fn at(&self, t: Instant) -> String {
		if t <= self.deadline {
			format!(
				"+{:?} ({:?} before the deadline)",
				t.saturating_duration_since(self.stepped),
				self.deadline - t
			)
		} else {
			format!(
				"+{:?} ({:?} after the deadline)",
				t.saturating_duration_since(self.stepped),
				t - self.deadline
			)
		}
	}

	/// Missing predicates, bounded: every predicate other than a range's in full (a leader
	/// change among them), and the unrenewed ranges as a count and the first one.
	fn summary(missing: &[String]) -> String {
		let (ranges, other): (Vec<&String>, Vec<&String>) = missing
			.iter()
			.partition(|line| line.contains("no applied post-step renewal"));
		let mut out = format!("missing {} predicates: {other:?}", missing.len());
		if let Some(first) = ranges.first() {
			out.push_str(&format!(
				" and {} ranges without an applied post-step renewal, the first: {first:?}",
				ranges.len()
			));
		}
		out
	}

	/// The failure, as observed: `why`, the phase, the in-time judgment (or that none was
	/// made), and any later judgment apart.
	pub(super) fn failure(&self, why: &str) -> String {
		let judged = match &self.in_time {
			Some((at, missing)) => format!(
				"the last judgment by the deadline ({} of {}) at {}: {}",
				self.judgments - u32::from(self.later.is_some()),
				self.judgments,
				self.at(*at),
				Self::summary(missing)
			),
			None if self.judgments == 0 => "no restoration judgment was made".to_owned(),
			None => "no restoration judgment was observed by the deadline".to_owned(),
		};
		let later = match &self.later {
			Some((at, missing)) => format!(
				"; kept apart, a later judgment at {}: {}",
				self.at(*at),
				Self::summary(missing)
			),
			None => String::new(),
		};
		format!(
			"{why}; failed in {}, deadline +{:?}; {judged}{later}",
			self.phase,
			self.deadline.saturating_duration_since(self.stepped)
		)
	}
}

/// The leader's applied view.
pub(super) async fn view(cluster: &Cluster, leader: u32) -> View {
	let (applied, voters, leases, lineages, clock_ms) = cluster
		.node(leader)
		.state_machine
		.read_state(|state| {
			let decisions = state.decisions.as_ref().expect("a ParentDecisions state");
			(
				state.last_applied_log_id.map_or(0, |id| id.index),
				current_voters(state).unwrap_or_default(),
				state
					.leases
					.iter()
					.map(|(start, lease)| (*start, *lease))
					.collect::<BTreeMap<_, _>>(),
				decisions.lineages().clone(),
				decisions.clock_ms(),
			)
		})
		.await;
	View {
		leader,
		applied,
		voters,
		leases,
		lineages,
		clock_ms,
	}
}

/// The leader's recorded clock samples with their monotonic ages; read only.
fn samples_at(cluster: &Cluster, leader: u32) -> Vec<(u32, u64, Duration)> {
	cluster
		.node(leader)
		.data_server
		.decision_proposals_for_test()
		.clock_samples_for_test()
}

/// Requests one pass from each named owner (a fresh ticket each) and waits for all of them,
/// bounded by `deadline`.
async fn passes(
	time: &TestTime,
	members: &BTreeSet<u32>,
	which: fn(&crate::node::test_time::NodeWakes) -> &crate::node::test_time::PassWake,
	what: &str,
	deadline: Instant,
) -> Result<Vec<Ticket>, String> {
	let tickets = request_passes(time, members, which);
	await_passes(time, &tickets, which, what, deadline).await?;
	Ok(tickets)
}

/// One fresh ticket from each named owner, each with the instant just before its request.
fn request_passes(
	time: &TestTime,
	members: &BTreeSet<u32>,
	which: fn(&crate::node::test_time::NodeWakes) -> &crate::node::test_time::PassWake,
) -> Vec<Ticket> {
	members
		.iter()
		.map(|id| {
			let wakes = time.wakes(*id);
			let requested_at = Instant::now();
			let ticket = which(&wakes).request();
			Ticket {
				holder: *id,
				number: ticket,
				requested_at,
			}
		})
		.collect()
}

/// Waits for every ticket, bounded by `deadline`.
async fn await_passes(
	time: &TestTime,
	tickets: &[Ticket],
	which: fn(&crate::node::test_time::NodeWakes) -> &crate::node::test_time::PassWake,
	what: &str,
	deadline: Instant,
) -> Result<(), String> {
	for t in tickets {
		let id = t.holder;
		which(&time.wakes(id))
			.completed(t.number, deadline)
			.await
			.map_err(|why| format!("node {id}'s {what} pass: {why}"))?;
	}
	Ok(())
}

/// Advances the cluster's wall clock to `target_ms` in restored steps. `full` names the slots
/// whose current lifetimes are Full nodes in `cluster` (their owners are woken); every other
/// voter is owner-less here. Ends at the first unrestored step, with its observed state.
pub(super) async fn advance_to(
	cluster: &Cluster,
	time: &TestTime,
	full: &BTreeSet<u32>,
	target_ms: u64,
	overall: Instant,
	record: &mut Record,
) -> Result<(), String> {
	let wall_start = time.clock.now_ms();
	let retries_before = record.directed_retries.len();
	let transitions_before = record.transitions.len();
	if record.scanned_through == 0 {
		let leader = within(overall, "the leader", cluster.leader()).await?;
		record.scanned_through = within(overall, "the starting view", view(cluster, leader))
			.await?
			.applied;
	}
	let result = async {
		while time.clock.now_ms() < target_ms {
			let stepped = one_step(cluster, time, full, target_ms, overall, record)
				.await
				.map_err(|why| format!("step {}: {why}", record.steps + 1))?;
			if !stepped {
				break;
			}
		}
		Ok(())
	}
	.await;
	record.wall_span_ms += time.clock.now_ms().saturating_sub(wall_start);
	// DC-297: a retried directed sample's first result stays observable on a passing run.
	for retry in &record.directed_retries[retries_before..] {
		eprintln!("DC-297 directed sample retried: {retry}");
	}
	// ADR 0147: every change of a step's leadership stays observable on a passing run.
	for transition in &record.transitions[transitions_before..] {
		eprintln!("ADR 0147 leadership transition: {transition:?}");
	}
	result
}

/// One generation event from the leader's applied log (Codex 01a1e648): observed, never
/// inferred, so a certificate can be tied to its target, its reports and its commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum GenerationEvent {
	Target {
		index: u64,
		target: Target,
		digest: [u8; 32],
	},
	Report {
		index: u64,
		gid: u64,
		digest: [u8; 32],
		reporter: Signer,
		signer: Signer,
	},
	Commit {
		index: u64,
		gid: u64,
	},
}

/// The generation events among `entries`, in log order.
pub(super) fn generation_events(entries: &[LogEntry]) -> Vec<GenerationEvent> {
	entries
		.iter()
		.filter_map(|entry| {
			let index = entry.log_id.index;
			// The harness's own reader of a decision entry: this module matches no decision.
			let command = decision_of(entry)?;
			match command {
				DecisionCommand::ProposeTarget { target } => Some(GenerationEvent::Target {
					index,
					target: target.clone(),
					digest: crate::consensus::decisions::generations::target_digest(target),
				}),
				DecisionCommand::Report { report } => Some(GenerationEvent::Report {
					index,
					gid: report.body.gid,
					digest: report.body.target_digest,
					reporter: report.body.reporter,
					signer: report.signer,
				}),
				DecisionCommand::CommitGeneration { gid } => {
					Some(GenerationEvent::Commit { index, gid: *gid })
				}
				_ => None,
			}
		})
		.collect()
}

/// Scans the leader's applied log from the record's mark through `through` for generation
/// events, bounded by `deadline`; the mark only moves forward, so nothing is scanned twice
/// and nothing between scans is skipped.
pub(super) async fn scan_generations(
	cluster: &Cluster,
	leader: u32,
	record: &mut Record,
	deadline: Instant,
	through: u64,
) -> Result<(), String> {
	if through <= record.scanned_through {
		return Ok(());
	}
	let entries = within(
		deadline,
		"the generation scan",
		log_entries(cluster, leader, record.scanned_through + 1..=through),
	)
	.await?;
	record_generations(record, &entries, through)
}

/// Records the generation events of `entries`, which must be exactly the record's mark through
/// `through`; the mark moves only here, and not at all on an error.
pub(super) fn record_generations(
	record: &mut Record,
	entries: &[LogEntry],
	through: u64,
) -> Result<(), String> {
	if through <= record.scanned_through {
		return Ok(());
	}
	contiguous(
		entries.iter().map(|entry| entry.log_id.index),
		record.scanned_through,
		through,
	)?;
	let at = record.begun.get_or_insert_with(Instant::now).elapsed();
	let steps = record.steps;
	record.generations.extend(
		generation_events(entries)
			.into_iter()
			.map(|event| (event, steps, at)),
	);
	record.scanned_through = through;
	Ok(())
}

/// ADR 0147: the step's leadership `from` changed, seen at `stage`. Returns the new leadership,
/// recorded as a [`Transition`], or fails when no leader reports itself by the deadline or the
/// new leader is not a Full member here.
async fn transition(
	cluster: &Cluster,
	full: &BTreeSet<u32>,
	record: &mut Record,
	from: Leadership,
	stage: String,
	discarded: bool,
	deadline: Instant,
) -> Result<Leadership, String> {
	let to = current_leadership(cluster, deadline)
		.await
		.map_err(|why| format!("the leadership {from:?} changed at {stage}: {why}"))?;
	if !full.contains(&to.slot) {
		return Err(format!(
			"the leadership moved from {from:?} to {to:?} at {stage}; slot {} is not a Full \
			 member here",
			to.slot
		));
	}
	if to != from || discarded {
		record.transitions.push(Transition {
			step: record.steps + 1,
			from,
			to,
			stage,
			discarded,
			scanned_through: record.scanned_through,
			before_deadline: deadline.saturating_duration_since(Instant::now()),
		});
	}
	Ok(to)
}

/// Codex 01a1e655 R2: the scanned entries must be exactly `(after, through]`, in order, with
/// no hole or duplicate. A compacting log returns whatever remains of a range, so a purged
/// prefix or interior is INCOMPLETE EVIDENCE here, never silently skipped; the caller keeps
/// its mark unchanged on this error.
pub(super) fn contiguous(
	indices: impl IntoIterator<Item = u64>,
	after: u64,
	through: u64,
) -> Result<(), String> {
	let mut expected = after + 1;
	for index in indices {
		if index != expected {
			return Err(format!(
				"INCOMPLETE EVIDENCE: the scan of ({after}, {through}] found index {index} where 				 {expected} was due (purged or out of order)"
			));
		}
		expected += 1;
	}
	if expected != through + 1 {
		return Err(format!(
			"INCOMPLETE EVIDENCE: the scan of ({after}, {through}] ended before {expected}"
		));
	}
	Ok(())
}

/// Codex 01a1e655 R1: whether `current` is the certificate the pilot waits for: past `g`,
/// covering EVERY designated reservation by the inclusive cut rule, and with its EXACT commit
/// entry (gid and `committed_at`) already scanned. An intermediate certificate that does not
/// cover them, or one committed beyond the scan's mark, is not yet it.
pub(super) fn covering_certificate_ready(
	events: &[GenerationEvent],
	current: Option<&Certificate>,
	g: u64,
	designated: &[u64],
) -> bool {
	current.is_some_and(|current| {
		current.gid > g
			&& !designated.is_empty()
			&& designated.iter().all(|rsv| *rsv <= current.t)
			&& events.iter().any(|event| {
				matches!(event, GenerationEvent::Commit { index, gid }
					if *gid == current.gid && *index == current.committed_at)
			})
	})
}

/// The observed evidence that `certificate` was certified with `replacement` taking part and
/// covers the `designated` reservations (Codex 01a1e648): its target (same gid, digest and
/// cut) lists the replacement's current slot and incarnation; the replacement's own report
/// for that target was applied after the target and before the commit; the commit is the
/// certificate's `committed_at`; and every designated reservation is at or below its cut
/// (`covered` takes bodies `..=t`). Returns the indices (target, report, commit).
pub(super) fn certified_with(
	events: &[GenerationEvent],
	certificate: &Certificate,
	replacement: Signer,
	designated: &[u64],
) -> Result<(u64, u64, u64), String> {
	let gid = certificate.gid;
	let target_at = events
		.iter()
		.find_map(|event| match event {
			GenerationEvent::Target {
				index,
				target,
				digest,
			} if target.gid == gid
				&& *digest == certificate.target_digest
				&& target.t == certificate.t =>
			{
				Some((*index, target))
			}
			_ => None,
		})
		.ok_or_else(|| format!("no observed target for certificate {gid}"))?;
	if !target_at.1.members.contains(&replacement) {
		return Err(format!(
			"certificate {gid}'s target members {:?} do not list the replacement {replacement:?}",
			target_at.1.members
		));
	}
	// The commit is matched by gid AND index: an earlier refused or retried attempt for the
	// same gid is another entry.
	let commit_at = events
		.iter()
		.find_map(|event| match event {
			GenerationEvent::Commit {
				index,
				gid: committed,
			} if *committed == gid && *index == certificate.committed_at => Some(*index),
			_ => None,
		})
		.ok_or_else(|| {
			format!(
				"no observed commit of generation {gid} at its certificate's index {}",
				certificate.committed_at
			)
		})?;
	let report_at = events
		.iter()
		.find_map(|event| match event {
			GenerationEvent::Report {
				index,
				gid: reported,
				digest,
				reporter,
				signer,
			} if *reported == gid
				&& *digest == certificate.target_digest
				&& *reporter == replacement
				&& *signer == replacement
				&& *index > target_at.0
				&& *index < commit_at =>
			{
				Some(*index)
			}
			_ => None,
		})
		.ok_or_else(|| {
			format!("no report by the replacement {replacement:?} for generation {gid} between its target and commit")
		})?;
	if designated.is_empty() {
		return Err("no designated reservation to cover".to_owned());
	}
	if let Some(outside) = designated.iter().find(|rsv| **rsv > certificate.t) {
		return Err(format!(
			"reservation {outside} is past certificate {gid}'s cut {}",
			certificate.t
		));
	}
	Ok((target_at.0, report_at, commit_at))
}

/// Awaits `work` bounded by the absolute real `deadline`, and refuses a result OBSERVED after
/// it, even one that was ready at once (Codex 01a1e637 R2): `timeout_at` polls a ready future
/// before its timer, so the bound is checked again where the result is seen.
pub(super) async fn within<T>(
	deadline: Instant,
	what: &str,
	work: impl std::future::Future<Output = T>,
) -> Result<T, String> {
	let value = tokio::time::timeout_at(deadline, work)
		.await
		.map_err(|_| format!("{what}: not done by its deadline"))?;
	let observed_at = Instant::now();
	if observed_at > deadline {
		return Err(format!(
			"{what}: done, but observed {:?} after its deadline",
			observed_at.saturating_duration_since(deadline)
		));
	}
	Ok(value)
}

/// What the next step is, from one wall reading taken after every preparatory wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Plan {
	/// Real time already carried the wall clock to the target: done, with no step.
	Reached,
	Step(u64),
	/// No step fits the lease slack now.
	NoFit,
}

/// The plan at `now_ms` (Codex 01a1e637 R1): a reached target is completion, never an
/// underflowed or fabricated step.
pub(super) fn plan(
	now_ms: u64,
	target_ms: u64,
	ttl_ms: u64,
	margin_ms: u64,
	expiries: impl IntoIterator<Item = u64>,
) -> Plan {
	match target_ms
		.checked_sub(now_ms)
		.filter(|remaining| *remaining > 0)
	{
		None => Plan::Reached,
		Some(remaining) => match step_size(now_ms, remaining, ttl_ms, margin_ms, expiries) {
			Some(step) => Plan::Step(step),
			None => Plan::NoFit,
		},
	}
}

/// Codex 01a23a4d, 01a23a66: one witnessed directed attempt (ordinal `n`) from `follower` to
/// `leader`, recorded in `attempts` at entry.
pub(super) async fn witnessed_attempt(
	proposals: Arc<crate::network::decision_proposals::DecisionProposals>,
	follower: u32,
	leader: u32,
	n: u32,
	attempts: &crate::consensus::read_confirmation_witness::Attempts,
) -> (Option<u32>, CutResponse) {
	crate::consensus::read_confirmation_witness::attempt(
		attempts,
		n,
		follower,
		leader,
		proposals.test_directed_sample_routed(),
	)
	.await
}

/// How a step's directed sample for one follower succeeded.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Directed {
	/// The first CUT was a Cut.
	First,
	/// The first CUT was Indeterminate; its one retry was a Cut in time from the step's
	/// leader.
	Retried { first: String },
	/// ADR 0147: the step's leader slot stopped reporting the selected instance and term during
	/// this sample. The sample ends here, uncredited; the step moves to the new leadership,
	/// and no retry is granted for the one that was left.
	Moved { first: String },
}

/// The node in `slot`, as it reports itself: its instance and term if it leads in its own
/// view, `None` otherwise.
pub(super) fn leading(cluster: &Cluster, slot: u32) -> Option<(u32, u64)> {
	let metrics = cluster.node(slot).raft.metrics().borrow().clone();
	let raised = SCRIPTED_TERMS
		.try_with(|script| script.raised(slot))
		.unwrap_or(0);
	(metrics.current_leader == Some(metrics.id))
		.then_some((metrics.id, metrics.current_term + raised))
}

/// ADR 0147 controls: a scripted later term in one slot's own report, from when the control
/// raises it. Every identity read of the advancer goes through [`leading`], so a step driven
/// inside [`SCRIPTED_TERMS`] sees that slot lead in a new term while the cluster serves it as
/// before.
#[derive(Debug, Default)]
pub(super) struct TermScript(std::sync::Mutex<Option<(u32, u64)>>);

impl TermScript {
	pub(super) fn raise(&self, slot: u32, by: u64) {
		*self.0.lock().unwrap() = Some((slot, by));
	}

	fn raised(&self, slot: u32) -> u64 {
		match *self.0.lock().unwrap() {
			Some((raised, by)) if raised == slot => by,
			_ => 0,
		}
	}
}

tokio::task_local! {
	pub(super) static SCRIPTED_TERMS: Arc<TermScript>;
}

/// DC-297: one follower's directed sample, the ordinary authenticated read-only CUT, bounded by
/// the step's own absolute `deadline`. `attempt(n)` is that CUT (n is 1 or 2) and returns the
/// slot the call itself routed to, with its answer.
///
/// A first Cut observed by the deadline is the ordinary path. A first Indeterminate ("the
/// barrier did not complete; ask again") is retried once, only when all hold: the step's
/// leader slot reported itself leader when the step chose it (`at_selection`, its instance and
/// term), it still reports that same instance and term, it holds a fresh post-step sample
/// from this follower (`remote >= w`), and time remains. The retry succeeds only as a Cut that
/// this call sent to the step's leader slot, with that slot still reporting the selected
/// instance and term, observed by the deadline after that evidence. ADR 0147: after every
/// answer, first or retry, and before it is credited or classified as misrouted, the slot
/// selected as leader must still report the selected instance and term; otherwise the sample
/// ends as [`Directed::Moved`], uncredited. Anything else fails the step
/// and names both results: a refusal, NotLeader, a second Indeterminate, another responder or
/// a late result. A sample never stands in for the read, and nothing here requests a wake or
/// pass.
#[allow(clippy::too_many_arguments)]
pub(super) async fn directed_sample<F, Fut>(
	cluster: &Cluster,
	follower: u32,
	leader: u32,
	at_selection: Option<(u32, u64)>,
	w: u64,
	deadline: Instant,
	mut attempt: F,
) -> Result<Directed, String>
where
	F: FnMut(u32) -> Fut,
	Fut: std::future::Future<Output = (Option<u32>, CutResponse)>,
{
	let what = format!("node {follower}'s directed sample");
	let Ok((served, first)) = tokio::time::timeout_at(deadline, attempt(1)).await else {
		return Err(format!("{what} passed its deadline"));
	};
	let first = match first {
		CutResponse::Cut(_) => {
			let now_leading = leading(cluster, leader);
			if at_selection.is_some() && now_leading != at_selection {
				return Ok(Directed::Moved {
					first: format!(
						"a first Cut; slot {leader} now reports {now_leading:?}, not the \
						 selected {at_selection:?}"
					),
				});
			}
			if served != Some(leader) {
				return Err(format!(
					"{what}: a first Cut served by slot {served:?}, not the step's leader slot \
					 {leader}"
				));
			}
			let observed = Instant::now();
			if observed > deadline {
				return Err(format!(
					"{what}: a Cut observed {:?} after its deadline",
					observed - deadline
				));
			}
			return Ok(Directed::First);
		}
		CutResponse::Indeterminate(why) => format!(
			"Indeterminate({why:?}) {:?} before the deadline",
			deadline.saturating_duration_since(Instant::now())
		),
		other => {
			let now_leading = leading(cluster, leader);
			if at_selection.is_some() && now_leading != at_selection {
				return Ok(Directed::Moved {
					first: format!(
						"{other:?}; slot {leader} now reports {now_leading:?}, not the selected \
						 {at_selection:?}"
					),
				});
			}
			return Err(format!("{what}: {other:?}"));
		}
	};
	let now_leading = leading(cluster, leader);
	if at_selection.is_some() && now_leading != at_selection {
		return Ok(Directed::Moved {
			first: format!(
				"{first}; slot {leader} now reports {now_leading:?}, not the selected \
				 {at_selection:?}"
			),
		});
	}
	let sampled = samples_at(cluster, leader)
		.iter()
		.any(|(peer, remote, age)| {
			*peer == follower && *remote >= w && *age <= CLOCK_SAMPLE_FRESHNESS
		});
	let witnessed = at_selection.is_some();
	let same = witnessed && now_leading == at_selection;
	let left = Instant::now() < deadline;
	if !(sampled && same && left) {
		return Err(format!(
			"{what}: {first}; no retry: fresh post-step sample at the leader {sampled}, the \
			 leader self-reported at selection {witnessed}, same instance and term {same}, time \
			 remaining {left}"
		));
	}
	let Ok((to, second)) = tokio::time::timeout_at(deadline, attempt(2)).await else {
		return Err(format!("{what}: {first}; its retry passed the deadline"));
	};
	match second {
		CutResponse::Cut(_) => {
			let now_leading = leading(cluster, leader);
			if now_leading != at_selection {
				return Ok(Directed::Moved {
					first: format!(
						"{first}; its retry was a Cut served by slot {to:?}; slot {leader} now \
						 reports {now_leading:?}, not the selected {at_selection:?}"
					),
				});
			}
			if to != Some(leader) {
				return Err(format!(
					"{what}: {first}; its retry was a Cut served by slot {to:?}, not the step's \
					 leader slot {leader}"
				));
			}
			let observed = Instant::now();
			if observed > deadline {
				return Err(format!(
					"{what}: {first}; its retry was a Cut observed {:?} after the deadline",
					observed - deadline
				));
			}
			Ok(Directed::Retried { first })
		}
		other => {
			let now_leading = leading(cluster, leader);
			if now_leading != at_selection {
				return Ok(Directed::Moved {
					first: format!(
						"{first}; its retry: {other:?}; slot {leader} now reports \
						 {now_leading:?}, not the selected {at_selection:?}"
					),
				});
			}
			Err(format!("{what}: {first}; its retry: {other:?}"))
		}
	}
}

/// One step; `false` when the target was already reached (no step taken).
async fn one_step(
	cluster: &Cluster,
	time: &TestTime,
	full: &BTreeSet<u32>,
	target_ms: u64,
	overall: Instant,
	record: &mut Record,
) -> Result<bool, String> {
	let step_started = Instant::now();
	let step_deadline = overall.min(step_started + STEP_BOUND);
	// The step's leadership as its leader reported itself when chosen (DC-297, ADR 0147).
	let mut selected = current_leadership(cluster, step_deadline).await?;
	let mut leader = selected.slot;
	let pause = record.pause.clone();
	if !full.contains(&leader) {
		return Err(format!("the leader {leader} is not a Full member here"));
	}
	let mut ttl_ms = cluster.configs[&leader].data_ring_lease_ttl.as_millis() as u64;
	let mut margin = margin_ms(ttl_ms);
	let latched = |time: &TestTime| {
		let latched = time.abort.latched();
		if latched.is_empty() {
			Ok(())
		} else {
			Err(format!("the cluster's abort latched: {latched:?}"))
		}
	};
	// Before the step: owner-less samples age out, and a step must fit the lease slack.
	let mut aged = false;
	let mut sized = false;
	let (pre, pre_now, step, lapse_at, pre_vote) = loop {
		latched(time)?;
		if Instant::now() > step_deadline {
			return Err("no step fitted before its deadline".to_owned());
		}
		// ADR 0147: sizing reads belong to the selected leadership; a change before the step
		// discards them, and the step is selected and sized again.
		if leadership(cluster, leader) != Some(selected) {
			selected = transition(
				cluster,
				full,
				record,
				selected,
				"selection".to_owned(),
				false,
				step_deadline,
			)
			.await?;
			leader = selected.slot;
			ttl_ms = cluster.configs[&leader].data_ring_lease_ttl.as_millis() as u64;
			margin = margin_ms(ttl_ms);
			continue;
		}
		let voters = within(step_deadline, "the pre-step view", view(cluster, leader))
			.await?
			.voters;
		let fresh = ownerless_fresh(&voters, leader, full, &samples_at(cluster, leader));
		// The reads above close under the selection before anything acts on them.
		if leadership(cluster, leader) != Some(selected) {
			continue;
		}
		if let Some(left) = fresh
			.iter()
			.map(|(_, age)| CLOCK_SAMPLE_FRESHNESS.saturating_sub(*age))
			.max()
		{
			aged = true;
			if Instant::now() + left > step_deadline {
				return Err(format!(
					"owner-less voter samples {fresh:?} cannot age out before the step deadline"
				));
			}
			tokio::time::sleep(left + Duration::from_millis(1)).await;
			continue;
		}
		let pre_vote = leader_vote(cluster, leader);
		let pre = within(step_deadline, "the pre-step view", view(cluster, leader)).await?;
		let now = time.clock.now_ms();
		if leadership(cluster, leader) != Some(selected) {
			continue;
		}
		if let Some(lapsed) = pre.leases.values().find(|lease| {
			full.contains(&lease.holder.id)
				&& lease.lease_expiry.physical_ms <= now
				&& pre.lineages.get(&lease.range_start).is_some_and(|lineage| {
					lineage.holder == lease.holder && !lineage.first_grant_pending
				})
		}) {
			return Err(format!(
				"a Full member's lease lapsed before the step: {lapsed:?}"
			));
		}
		let expiries: Vec<u64> = live_full_leases(&pre, full, now)
			.map(|lease| lease.lease_expiry.physical_ms)
			.collect();
		match plan(now, target_ms, ttl_ms, margin, expiries.iter().copied()) {
			Plan::Reached => return Ok(false),
			Plan::Step(_) if leadership(cluster, leader) != Some(selected) => continue,
			Plan::Step(step) => break (pre, now, step, expiries.iter().copied().min(), pre_vote),
			Plan::NoFit => {
				sized = true;
				passes(time, full, |wakes| &*wakes.leases, "lease", step_deadline).await?;
			}
		}
	};
	let mut mark = step_started;
	let mut phase = |record: &mut Record, at: usize| {
		let now = Instant::now();
		record.phases[at] += now - mark;
		mark = now;
	};
	phase(record, 0);
	record.age_out_waits += u64::from(aged);
	record.sizing_waits += u64::from(sized);
	let w = time.clock.advance(step);
	let stepped = Instant::now();
	let restore_deadline = match lapse_at {
		Some(lapse_at) => {
			step_deadline.min(stepped + Duration::from_millis(lapse_at.saturating_sub(w)))
		}
		None => step_deadline,
	};
	let mut restoration = Restoration::new(stepped, restore_deadline);
	let mut window = Window {
		tickets: Vec::new(),
		leader,
		pre_vote,
		deadline: restore_deadline,
		last: None,
	};
	pause_at(&pause, Point::Stepped).await;
	let mut current = selected;
	// The data tickets of the last wake: asked for after its control passes, waited for only
	// after the restoration is judged.
	let mut data_tickets: Vec<Ticket> = Vec::new();
	let restored = async {
		// ADR 0147: one pass per leadership. A change moves the step to the new leadership and
		// runs only the wake again, with the same W, pre-step baselines and deadline.
		'leadership: loop {
			restoration.enter("directed samples");
			if Instant::now() > restore_deadline {
				return Err(format!(
					"the deadline passed while the step moved to leadership {current:?}"
				));
			}
			if leadership(cluster, current.slot) != Some(current) {
				current = transition(
					cluster,
					full,
					record,
					current,
					"the wake".to_owned(),
					false,
					restore_deadline,
				)
				.await?;
				window.leader = current.slot;
				window.pre_vote = leader_vote(cluster, current.slot);
				window.last = None;
				restoration.moved();
				continue 'leadership;
			}
			record.wakes.push(Wake {
				step: record.steps + 1,
				leadership: current,
				w,
				pre_applied: pre.applied,
				deadline: restore_deadline,
				scanned_through: record.scanned_through,
			});
			let at_selection = Some((current.instance, current.term));
			// Test-directed samples: each Full follower without a post-step sample at the
			// current leader.
			let samples = samples_at(cluster, current.slot);
			let mut moved = None;
			for follower in full
				.iter()
				.filter(|id| **id != current.slot && pre.voters.contains(id))
			{
				let post_step = samples.iter().any(|(peer, remote, age)| {
					peer == follower && *remote >= w && *age <= CLOCK_SAMPLE_FRESHNESS
				});
				if post_step {
					continue;
				}
				record.directed_samples += 1;
				let proposals = cluster
					.node(*follower)
					.data_server
					.decision_proposals_for_test();
				// Codex 01a23a4d, 01a23a66: armed, each attempt runs under its own token and its
				// account joins a failure; unarmed, the original directed sample runs.
				let sampled = if crate::consensus::read_confirmation_witness::armed() {
					let attempts = crate::consensus::read_confirmation_witness::Attempts::default();
					directed_sample(
						cluster,
						*follower,
						current.slot,
						at_selection,
						w,
						restore_deadline,
						|n| {
							witnessed_attempt(
								proposals.clone(),
								*follower,
								current.slot,
								n,
								&attempts,
							)
						},
					)
					.await
					.map_err(|why| {
						format!(
							"{why}{}",
							crate::consensus::read_confirmation_witness::report(&attempts)
						)
					})?
				} else {
					directed_sample(
						cluster,
						*follower,
						current.slot,
						at_selection,
						w,
						restore_deadline,
						|_| {
							let proposals = proposals.clone();
							async move { proposals.test_directed_sample_routed().await }
						},
					)
					.await?
				};
				match sampled {
					Directed::First => {}
					Directed::Retried { first } => record
						.directed_retries
						.push(format!("node {follower}: {first}")),
					Directed::Moved { first } => {
						moved = Some(format!("node {follower}'s directed sample: {first}"));
						break;
					}
				}
			}
			if let Some(stage) = moved {
				current = transition(
					cluster,
					full,
					record,
					current,
					stage,
					false,
					restore_deadline,
				)
				.await?;
				window.leader = current.slot;
				window.pre_vote = leader_vote(cluster, current.slot);
				window.last = None;
				restoration.moved();
				continue 'leadership;
			}
			phase(record, 1);
			restoration.enter("clock probe passes");
			passes(
				time,
				full,
				|wakes| &*wakes.probe,
				"clock probe",
				restore_deadline,
			)
			.await?;
			// A control pass may create a target. Issue the data tickets only
			// after that pass, without ordering the production loops.
			restoration.enter("control passes");
			passes(
				time,
				full,
				|wakes| &*wakes.control,
				"control",
				restore_deadline,
			)
			.await?;
			// Asked for here, after the control passes, and not waited for: the lease owners
			// do not wait for a build in production, and neither does the restoration. A wake
			// that runs again at a new leadership asks again; a pass's completions only rise,
			// so the last wake's tickets answered are every earlier one answered.
			data_tickets = request_passes(time, full, |wakes| &*wakes.data);
			phase(record, 2);
			restoration.enter("lease passes");
			for id in full {
				time.wakes(*id).leases.watch_leases();
			}
			// The issued tickets are kept even when their wait fails, so the report names them.
			window.tickets = request_passes(time, full, |wakes| &*wakes.leases);
			await_passes(
				time,
				&window.tickets,
				|wakes| &*wakes.leases,
				"lease",
				restore_deadline,
			)
			.await?;
			phase(record, 3);
			restoration.enter("judgments");
			pause_at(&pause, Point::Judging).await;
			loop {
				latched(time)?;
				for id in full {
					if cluster
						.node(*id)
						.handles
						.clock_probe
						.as_ref()
						.is_none_or(|task| task.is_finished())
					{
						return Err(format!("node {id}'s clock probe owner is not running"));
					}
					if cluster
						.node(*id)
						.handles
						.decision_control
						.as_ref()
						.is_none_or(|task| task.is_finished())
					{
						return Err(format!("node {id}'s control owner is not running"));
					}
					if cluster
						.node(*id)
						.handles
						.decision_maintenance
						.as_ref()
						.is_none_or(|task| task.is_finished())
					{
						return Err(format!("node {id}'s data owner is not running"));
					}
				}
				// One observation: every input from the current leader, bracketed by its own
				// report of the leadership before and after the reads.
				let opening = leadership(cluster, current.slot);
				if opening != Some(current) {
					current = transition(
						cluster,
						full,
						record,
						current,
						"a judgment".to_owned(),
						false,
						restore_deadline,
					)
					.await?;
					window.leader = current.slot;
					window.pre_vote = leader_vote(cluster, current.slot);
					window.last = None;
					restoration.moved();
					continue 'leadership;
				}
				let started = Instant::now();
				let post = within(
					restore_deadline,
					"the post-step view",
					view(cluster, current.slot),
				)
				.await?;
				pause_at(&pause, Point::BetweenReads).await;
				let entries = if post.applied > pre.applied {
					within(
						restore_deadline,
						"the post-step log entries",
						log_entries(cluster, current.slot, pre.applied + 1..=post.applied),
					)
					.await?
				} else {
					Vec::new()
				};
				let samples = samples_at(cluster, current.slot);
				let leader_now_ms = time.clock.now_ms();
				let mut missing_ranges = Vec::new();
				let missing = judge(
					&pre,
					&post,
					&entries,
					&samples,
					leader_now_ms,
					w,
					margin,
					full,
					pre_now,
					&mut missing_ranges,
				);
				// The generation-scan entries belong to the same observation; they are read
				// only for one that would restore, and recorded only once it is credited.
				let scan = if missing.is_empty() && post.applied > record.scanned_through {
					within(
						restore_deadline,
						"the generation scan",
						log_entries(
							cluster,
							current.slot,
							record.scanned_through + 1..=post.applied,
						),
					)
					.await?
				} else {
					Vec::new()
				};
				let vote = leader_vote(cluster, current.slot);
				let closing = leadership(cluster, current.slot);
				if !held(current, opening, closing) {
					// Read across a change of leadership: discarded whole, never judged.
					current = transition(
						cluster,
						full,
						record,
						current,
						"an observation".to_owned(),
						true,
						restore_deadline,
					)
					.await?;
					window.leader = current.slot;
					window.pre_vote = leader_vote(cluster, current.slot);
					window.last = None;
					restoration.moved();
					continue 'leadership;
				}
				let observed = Instant::now();
				if observed <= restore_deadline {
					window.last = Some(Judgment {
						started,
						vote,
						missing: missing_ranges,
					});
				}
				match restoration.judged(missing, observed) {
					Some(Ok(())) => break 'leadership Ok((post.applied, scan)),
					Some(Err(_)) => {
						return Err(
							"the post-step judgment was observed after its deadline".to_owned()
						);
					}
					None => {
						// Ask again where evidence is missing; never waited on past the deadline.
						record.repeated_passes += 1;
						for id in full {
							time.wakes(*id).leases.request();
						}
						time.wakes(current.slot).control.request();
						time.wakes(current.slot).data.request();
						tokio::time::sleep(Duration::from_millis(5)).await;
					}
				}
			}
		}
	}
	.await;
	let this_step = record.steps + 1;
	let restored = restored.map_err(|why| {
		let moved: Vec<&Transition> = record
			.transitions
			.iter()
			.filter(|t| t.step == this_step)
			.collect();
		let moved = if moved.is_empty() {
			String::new()
		} else {
			format!("; leadership transitions in this step: {moved:?}")
		};
		format!(
			"W {w}, step {step} ms: {}{moved}{}",
			restoration.failure(&why),
			window.report(time, cluster)
		)
	});
	if record.keep_lease_window {
		record.lease_window = Some(window);
	}
	let (restored_through, scan) = restored?;
	phase(record, 4);
	// Bookkeeping after the judged restoration: the generation events its own observation read.
	record_generations(record, &scan, restored_through)?;
	let restored = stepped.elapsed();
	// The data passes: no part of the verdict above. Bounded by the step, never by the lease.
	let judged_at = Instant::now();
	data_passes_end(cluster, time, full, &data_tickets, step_deadline, record)
		.await
		.map_err(|why| {
			format!(
				"W {w}, step {step} ms: {why}; the step was restored after {restored:?}, and its \
				 data passes did not end within the step ({:?} after it began)",
				step_started.elapsed()
			)
		})?;
	let data_wait = judged_at.elapsed();
	record.data_wait_total += data_wait;
	record.data_wait_max = record.data_wait_max.max(data_wait);
	record.renewals += pre
		.leases
		.values()
		.filter(|lease| renewal_required(&pre, full, lease, pre_now))
		.count() as u64;
	record.steps += 1;
	record.wall_advanced_ms += step;
	record.restore_total += restored;
	record.restore_max = record.restore_max.max(restored);
	Ok(true)
}

/// After a judged restoration: waits for the step's data tickets, no later than `deadline`
/// (the step's bound, not the lease's), checks the latch and the owners once more, and records
/// the generation events applied since the judged observation's scan.
///
/// The scan is one read at one leadership, bracketed as an observation is: the events are
/// recorded, and the mark moved, only if that node reported the same leadership before and
/// after the read. Across a change it is read again at the new leadership, since what is
/// applied is committed and the same at every member.
async fn data_passes_end(
	cluster: &Cluster,
	time: &TestTime,
	full: &BTreeSet<u32>,
	tickets: &[Ticket],
	deadline: Instant,
	record: &mut Record,
) -> Result<(), String> {
	await_passes(time, tickets, |wakes| &*wakes.data, "data", deadline).await?;
	let latched = time.abort.latched();
	if !latched.is_empty() {
		return Err(format!("the cluster's abort latched: {latched:?}"));
	}
	for id in full {
		if cluster
			.node(*id)
			.handles
			.decision_maintenance
			.as_ref()
			.is_none_or(|task| task.is_finished())
		{
			return Err(format!("node {id}'s data owner is not running"));
		}
	}
	loop {
		let opening = current_leadership(cluster, deadline).await?;
		let through = within(
			deadline,
			"the view after the data passes",
			view(cluster, opening.slot),
		)
		.await?
		.applied;
		let entries = if through > record.scanned_through {
			within(
				deadline,
				"the generation scan after the data passes",
				log_entries(cluster, opening.slot, record.scanned_through + 1..=through),
			)
			.await?
		} else {
			Vec::new()
		};
		// Read across a change of leadership: discarded whole, the mark unmoved.
		if leadership(cluster, opening.slot) != Some(opening) {
			if Instant::now() > deadline {
				return Err(
					"no leadership held through the generation scan after the data passes"
						.to_owned(),
				);
			}
			continue;
		}
		return record_generations(record, &entries, through);
	}
}

// ------------------------------------------------------------------
//  Focused protocol controls (Codex 01a1e61e)
// ------------------------------------------------------------------

#[cfg(test)]
mod controls {
	use super::*;
	use crate::consensus::decisions::{Certificate, Signer, Target};
	use crate::consensus::{LeaseBatch, LeaseBatchGrant, StoreIncarnation, WendelonRequest};
	use crate::schema::{HybridTimestamp, NodeId};
	use bytemuck::Zeroable;

	pub(super) const W: u64 = 1_000_000;
	pub(super) const MARGIN: u64 = 1_500;
	pub(super) const HOLDER: u32 = 2;
	pub(super) const RANGE: u64 = 100;

	pub(super) fn at(physical_ms: u64) -> HybridTimestamp {
		HybridTimestamp {
			physical_ms,
			logical: 0,
			node_id: HOLDER,
		}
	}

	pub(super) fn lease(start: u64, expiry: u64) -> LeaseDescriptor {
		let mut lease = LeaseDescriptor::zeroed();
		lease.epoch = 1;
		lease.holder = NodeId {
			id: HOLDER,
			_reserved: 0,
		};
		lease.range_start = RANGE;
		lease.range_end = RANGE + 99;
		lease.lease_start = at(start);
		lease.lease_expiry = at(expiry);
		lease
	}

	pub(super) fn lineage(generation: u64) -> Lineage {
		Lineage {
			range_end: RANGE + 99,
			epoch: 1,
			holder: NodeId {
				id: HOLDER,
				_reserved: 0,
			},
			incarnation: StoreIncarnation::from_raw(7),
			generation,
			floor_ms: 0,
			protected_until_ms: 0,
			first_grant_pending: false,
		}
	}

	pub(super) fn view(
		applied: u64,
		lease: LeaseDescriptor,
		lineage: Lineage,
		clock_ms: u64,
	) -> View {
		View {
			leader: 1,
			applied,
			voters: [1, 2, 3].into_iter().collect(),
			leases: [(RANGE, lease)].into_iter().collect(),
			lineages: [(RANGE, lineage)].into_iter().collect(),
			clock_ms,
		}
	}

	pub(super) fn entry(
		index: u64,
		stamp_ms: u64,
		lease: LeaseDescriptor,
		generation: u64,
	) -> LogEntry {
		LogEntry {
			log_id: openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
			payload: openraft::EntryPayload::Normal(WendelonRequest::AcquireLeases(
				LeaseBatch::new(
					stamp_ms,
					vec![LeaseBatchGrant {
						lease,
						expected_generation: Some(generation),
						holder_incarnation: StoreIncarnation::from_raw(7),
					}],
				)
				.unwrap(),
			)),
		}
	}

	/// The age-out boundary is the gate's own: a sample aged exactly the freshness bound
	/// still counts (so it blocks a step), one a millisecond older does not; Full members and
	/// the leader never block.
	#[test]
	fn an_ownerless_sample_blocks_a_step_until_observed_past_freshness() {
		let voters: BTreeSet<u32> = [1, 2, 3].into_iter().collect();
		let full: BTreeSet<u32> = [1, 2].into_iter().collect();
		let at_bound = [
			(3, W, CLOCK_SAMPLE_FRESHNESS),
			(2, W, Duration::ZERO),
			(1, W, Duration::ZERO),
		];
		assert_eq!(
			ownerless_fresh(&voters, 1, &full, &at_bound),
			vec![(3, CLOCK_SAMPLE_FRESHNESS)]
		);
		let past = [(3, W, CLOCK_SAMPLE_FRESHNESS + Duration::from_millis(1))];
		assert!(ownerless_fresh(&voters, 1, &full, &past).is_empty());
		// The gate agrees on both sides of the boundary (it projects a sample by its age, so an
		// agreeing reading aged the bound was taken that long before `W`).
		let bound_ms = CLOCK_SAMPLE_FRESHNESS.as_millis() as u64;
		assert!(
			clock_gate(
				W,
				1,
				Some(&voters),
				&[(3, W - bound_ms, CLOCK_SAMPLE_FRESHNESS)]
			)
			.is_ok()
		);
		assert!(
			clock_gate(
				W,
				1,
				Some(&voters),
				&[(
					3,
					W - bound_ms - 1,
					CLOCK_SAMPLE_FRESHNESS + Duration::from_millis(1)
				)]
			)
			.is_err()
		);
	}

	/// A step leaves every live Full lease its margin, is at most half the TTL and the
	/// remainder, and does not happen at all without slack.
	#[test]
	fn a_step_is_sized_under_the_lease_slack_and_refused_without_it() {
		assert_eq!(
			step_size(W, 10_000, 3_000, MARGIN, [W + 3_000]),
			Some(1_500)
		);
		assert_eq!(step_size(W, 10_000, 3_000, MARGIN, [W + 2_000]), Some(500));
		assert_eq!(step_size(W, 200, 3_000, MARGIN, [W + 3_000]), Some(200));
		assert_eq!(step_size(W, 10_000, 3_000, MARGIN, [W + MARGIN]), None);
		assert_eq!(step_size(W, 10_000, 3_000, MARGIN, []), Some(1_500));
	}

	/// Codex 01a1e637 R1: a target that real time reached while the step prepared is
	/// completion with no step; no remainder underflows and no step is fabricated.
	#[test]
	fn a_target_reached_while_a_step_prepares_ends_without_a_step() {
		assert_eq!(plan(W, W, 3_000, MARGIN, [W + 3_000]), Plan::Reached);
		assert_eq!(plan(W + 7, W, 3_000, MARGIN, [W + 3_000]), Plan::Reached);
		assert_eq!(
			plan(W - 200, W, 3_000, MARGIN, [W + 3_000]),
			Plan::Step(200)
		);
		// A live lease with no more than the margin left: no step fits.
		assert_eq!(
			plan(W - 200, W, 3_000, MARGIN, [W - 200 + MARGIN]),
			Plan::NoFit
		);
	}

	/// Codex 01a1e648: the certification evidence accepts a certificate whose observed target
	/// lists the replacement at its current incarnation, whose replacement report lies between
	/// target and commit, and whose cut covers the designated reservation; it refuses each
	/// lookalike.
	#[test]
	fn the_certification_evidence_requires_the_replacements_target_report_and_cut() {
		let replacement = Signer {
			node: 42,
			incarnation: StoreIncarnation::from_raw(9),
		};
		let old = Signer {
			node: 42,
			incarnation: StoreIncarnation::from_raw(8),
		};
		let other = Signer {
			node: 41,
			incarnation: StoreIncarnation::from_raw(1),
		};
		let target = Target {
			gid: 2,
			t: 500,
			predecessor_gid: 1,
			members: vec![other, replacement],
			chunk_bits: 0,
			survivor_policy: 0,
			retention: Default::default(),
		};
		let digest = crate::consensus::decisions::generations::target_digest(&target);
		let certificate = Certificate {
			gid: 2,
			target_digest: digest,
			t: 500,
			predecessor_gid: 1,
			chunks: Vec::new(),
			committed_at: 700,
			retention: Default::default(),
			oldest_visible: None,
		};
		let report = |index, reporter: Signer, digest| GenerationEvent::Report {
			index,
			gid: 2,
			digest,
			reporter,
			signer: reporter,
		};
		let events = vec![
			GenerationEvent::Target {
				index: 600,
				target: target.clone(),
				digest,
			},
			report(610, other, digest),
			report(620, replacement, digest),
			GenerationEvent::Commit { index: 700, gid: 2 },
		];
		assert_eq!(
			certified_with(&events, &certificate, replacement, &[450, 500]),
			Ok((600, 620, 700))
		);
		// The cut is inclusive; one past it is not covered.
		assert!(certified_with(&events, &certificate, replacement, &[501]).is_err());
		assert!(certified_with(&events, &certificate, replacement, &[]).is_err());
		// Another incarnation of the slot is not the replacement.
		assert!(certified_with(&events, &certificate, old, &[450]).is_err());
		// No report by the replacement, or one for another target, or after the commit.
		let without: Vec<_> = events
			.iter()
			.filter(|event| **event != report(620, replacement, digest))
			.cloned()
			.collect();
		assert!(certified_with(&without, &certificate, replacement, &[450]).is_err());
		let mut foreign = without.clone();
		foreign.push(report(630, replacement, [7; 32]));
		assert!(certified_with(&foreign, &certificate, replacement, &[450]).is_err());
		let mut late = without.clone();
		late.push(report(710, replacement, digest));
		assert!(certified_with(&late, &certificate, replacement, &[450]).is_err());
		// A target without the replacement, or a commit at another index.
		let mut absent = target.clone();
		absent.members = vec![other];
		let absent_digest = crate::consensus::decisions::generations::target_digest(&absent);
		let mut cert_absent = certificate.clone();
		cert_absent.target_digest = absent_digest;
		let events_absent = vec![
			GenerationEvent::Target {
				index: 600,
				target: absent,
				digest: absent_digest,
			},
			report(620, replacement, absent_digest),
			GenerationEvent::Commit { index: 700, gid: 2 },
		];
		assert!(certified_with(&events_absent, &cert_absent, replacement, &[450]).is_err());
		let mut moved = certificate.clone();
		moved.committed_at = 701;
		assert!(certified_with(&events, &moved, replacement, &[450]).is_err());
	}

	/// Codex 01a1e655 R2: a complete range passes; a purged prefix, an interior hole, a
	/// duplicate and a short range are INCOMPLETE EVIDENCE.
	#[test]
	fn a_scan_must_cover_its_range_exactly() {
		assert_eq!(contiguous(11..=15, 10, 15), Ok(()));
		assert_eq!(contiguous(std::iter::empty(), 10, 10), Ok(()));
		for (indices, why) in [
			(vec![13, 14, 15], "purged prefix"),
			(vec![11, 12, 14, 15], "interior hole"),
			(vec![11, 12, 12, 13, 14, 15], "duplicate"),
			(vec![11, 12, 13], "short"),
		] {
			let result = contiguous(indices, 10, 15);
			assert!(
				result
					.as_ref()
					.is_err_and(|error| error.starts_with("INCOMPLETE EVIDENCE")),
				"{why}: {result:?}"
			);
		}
	}

	/// Codex 01a1e655 R1: an earlier valid certificate that does not cover the designated
	/// reservation is not waited for; the later covering one is, once its exact commit is
	/// scanned; and its evidence takes the commit at the certificate's index, not an earlier
	/// same-gid attempt.
	#[test]
	fn the_pilot_waits_for_the_covering_certificate_and_its_exact_commit() {
		let replacement = Signer {
			node: 42,
			incarnation: StoreIncarnation::from_raw(9),
		};
		let other = Signer {
			node: 41,
			incarnation: StoreIncarnation::from_raw(1),
		};
		let target = |gid, t| Target {
			gid,
			t,
			predecessor_gid: gid - 1,
			members: vec![other, replacement],
			chunk_bits: 0,
			survivor_policy: 0,
			retention: Default::default(),
		};
		let certificate = |target: &Target, committed_at| Certificate {
			gid: target.gid,
			target_digest: crate::consensus::decisions::generations::target_digest(target),
			t: target.t,
			predecessor_gid: target.predecessor_gid,
			chunks: Vec::new(),
			committed_at,
			retention: Default::default(),
			oldest_visible: None,
		};
		let designated = [450];
		// Generation 2 is valid but its cut (400) does not cover reservation 450.
		let early = target(2, 400);
		let early_cert = certificate(&early, 520);
		let mut events = vec![GenerationEvent::Commit { index: 520, gid: 2 }];
		assert!(!covering_certificate_ready(
			&events,
			Some(&early_cert),
			1,
			&designated
		));
		// Generation 3 covers it; an earlier attempt to commit it (index 690) is not its commit.
		let covering = target(3, 500);
		let digest = crate::consensus::decisions::generations::target_digest(&covering);
		let covering_cert = certificate(&covering, 700);
		events.extend([
			GenerationEvent::Target {
				index: 600,
				target: covering.clone(),
				digest,
			},
			GenerationEvent::Report {
				index: 620,
				gid: 3,
				digest,
				reporter: replacement,
				signer: replacement,
			},
			GenerationEvent::Commit { index: 690, gid: 3 },
		]);
		assert!(
			!covering_certificate_ready(&events, Some(&covering_cert), 1, &designated),
			"its exact commit is not scanned yet"
		);
		events.push(GenerationEvent::Commit { index: 700, gid: 3 });
		assert!(covering_certificate_ready(
			&events,
			Some(&covering_cert),
			1,
			&designated
		));
		assert_eq!(
			certified_with(&events, &covering_cert, replacement, &designated),
			Ok((600, 620, 700))
		);
		// Not past G, or nothing designated: never ready.
		assert!(!covering_certificate_ready(
			&events,
			Some(&covering_cert),
			3,
			&designated
		));
		assert!(!covering_certificate_ready(
			&events,
			Some(&covering_cert),
			1,
			&[]
		));
		assert!(!covering_certificate_ready(&events, None, 1, &designated));
	}

	/// Codex 01a1e637 R2: a result observed after its absolute deadline is refused even when
	/// it was ready at once; within the deadline it is accepted; work that is not done by the
	/// deadline is refused there.
	#[tokio::test]
	async fn a_result_observed_after_the_workflow_deadline_is_refused() {
		let expired = Instant::now() - Duration::from_millis(1);
		let late = within(expired, "a ready result", async { 7 }).await;
		assert!(late.is_err_and(|why| why.contains("after its deadline")));
		let open = Instant::now() + Duration::from_secs(5);
		assert_eq!(within(open, "a ready result", async { 7 }).await, Ok(7));
		let soon = Instant::now() + Duration::from_millis(20);
		let never = within(soon, "pending work", std::future::pending::<()>()).await;
		assert!(never.is_err_and(|why| why.contains("not done by its deadline")));
	}

	/// The witness accepts exactly a post-step, leader-stamped renewal of the same tenure that
	/// the applied lease equals, expiring past the margin; and refuses each lookalike.
	#[test]
	fn the_renewal_witness_refuses_old_future_hlc_queued_and_new_lineage_grants() {
		let before = lease(W - 1_000, W + 2_000);
		let pre = view(10, before, lineage(4), W - 1);
		let renewed = lease(W + 5, W + 3_005);
		let post = view(12, renewed, lineage(4), W + 5);
		let good = entry(11, W + 5, renewed, 4);
		assert_eq!(
			renewal_witness(&pre, &post, &[good.clone()], W, MARGIN, RANGE),
			Ok(11)
		);
		// A grant already applied before the step (index at or below the pre-step mark).
		let old = entry(10, W + 5, renewed, 4);
		assert!(renewal_witness(&pre, &post, &[old], W, MARGIN, RANGE).is_err());
		// A future HLC: the holder's lease start is past W, but the leader stamped it before.
		let future = entry(11, W - 1, renewed, 4);
		assert!(renewal_witness(&pre, &post, &[future], W, MARGIN, RANGE).is_err());
		// A queued pre-step grant applying after the step: its stamp is pre-step.
		let queued_lease = lease(W - 10, W + 2_990);
		let queued = entry(11, W - 10, queued_lease, 4);
		let post_queued = view(12, queued_lease, lineage(4), W + 5);
		assert!(renewal_witness(&pre, &post_queued, &[queued], W, MARGIN, RANGE).is_err());
		// A new lineage (a regrant or a takeover is no renewal).
		let post_new = view(12, renewed, lineage(5), W + 5);
		assert!(
			renewal_witness(
				&pre,
				&post_new,
				&[entry(11, W + 5, renewed, 5)],
				W,
				MARGIN,
				RANGE
			)
			.is_err()
		);
		// The applied lease is not the witnessed grant (it was denied).
		let other = lease(W + 6, W + 3_006);
		assert!(
			renewal_witness(
				&pre,
				&view(12, other, lineage(4), W + 5),
				&[good.clone()],
				W,
				MARGIN,
				RANGE
			)
			.is_err()
		);
		// A renewal that does not reach past the margin.
		let short = lease(W + 5, W + MARGIN);
		assert!(
			renewal_witness(
				&pre,
				&view(12, short, lineage(4), W + 5),
				&[entry(11, W + 5, short, 4)],
				W,
				MARGIN,
				RANGE
			)
			.is_err()
		);
		// A grant that does not continue the pre-step lease (begins after it lapsed).
		let gap = lease(W + 2_500, W + 5_500);
		assert!(
			renewal_witness(
				&pre,
				&view(12, gap, lineage(4), W + 5),
				&[entry(11, W + 5, gap, 4)],
				W,
				MARGIN,
				RANGE
			)
			.is_err()
		);
	}

	/// After a step, an owner-less voter's fresh pre-step sample (a delayed reading) keeps the
	/// step unrestored; once the real lease slack is spent the step fails with that state, and
	/// a restoration observed after its deadline is refused even when nothing is missing.
	#[test]
	fn a_stale_sample_without_slack_fails_and_a_late_restoration_is_refused() {
		let full: BTreeSet<u32> = [1, 2].into_iter().collect();
		let before = lease(W - 1_000, W + 2_000);
		let pre = view(10, before, lineage(4), W - 1);
		let renewed = lease(W + 5, W + 3_005);
		let post = view(12, renewed, lineage(4), W + 5);
		let entries = [entry(11, W + 5, renewed, 4)];
		let samples = [
			(2, W + 1, Duration::ZERO),
			(3, W - 700, Duration::from_millis(100)),
		];
		let missing = judge(
			&pre,
			&post,
			&entries,
			&samples,
			W + 5,
			W,
			MARGIN,
			&full,
			W - 1,
			&mut Vec::new(),
		);
		assert!(
			missing
				.iter()
				.any(|why| why.starts_with("voter 3: a fresh pre-step sample")),
			"{missing:?}"
		);
		let deadline = Instant::now();
		assert_eq!(
			conclude(&missing, deadline, deadline),
			None,
			"not yet failed within its slack"
		);
		let late = deadline + Duration::from_millis(1);
		let failed = conclude(&missing, late, deadline).expect("concluded");
		assert!(failed.is_err_and(|why| why.contains("voter 3")));
		// Restored, but observed late: refused.
		let restored = [(2, W + 1, Duration::ZERO)];
		let nothing = judge(
			&pre,
			&post,
			&entries,
			&restored,
			W + 5,
			W,
			MARGIN,
			&full,
			W - 1,
			&mut Vec::new(),
		);
		assert!(nothing.is_empty(), "{nothing:?}");
		assert_eq!(conclude(&nothing, deadline, deadline), Some(Ok(())));
		assert!(conclude(&nothing, late, deadline).is_some_and(|result| result.is_err()));
	}

	/// The test-directed sampling entry is the ordinary authenticated CUT: after a step the
	/// leader holds the follower's pre-step sample; the entry records a post-step one; nothing
	/// else was edited.
	#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
	async fn a_test_directed_sample_is_recorded_at_the_leader_through_the_ordinary_cut() {
		let time = TestTime::new();
		let mut cluster = {
			let time = time.clone();
			Cluster::start_with(move |_, cfg| {
				cfg.test_time = Some(time.clone());
				None
			})
			.await
		};
		let leader = cluster.leader().await;
		let follower = *NODES.iter().find(|id| **id != leader).unwrap();
		let proposals = cluster
			.node(follower)
			.data_server
			.decision_proposals_for_test();
		assert!(matches!(
			proposals.test_directed_sample().await,
			CutResponse::Cut(_)
		));
		let w = time.clock.advance(1_000);
		let sample = |cluster: &Cluster| {
			samples_at(cluster, leader)
				.into_iter()
				.find(|(peer, _, _)| *peer == follower)
				.map(|(_, remote, _)| remote)
		};
		assert!(
			sample(&cluster).is_some_and(|remote| remote < w),
			"a pre-step sample first"
		);
		assert!(matches!(
			proposals.test_directed_sample().await,
			CutResponse::Cut(_)
		));
		assert!(
			sample(&cluster).is_some_and(|remote| remote >= w),
			"a post-step sample"
		);
		for node in cluster.nodes.drain(..) {
			let id = node.local_node.id;
			tokio::time::timeout(Duration::from_secs(30), node.shutdown())
				.await
				.unwrap_or_else(|_| panic!("node {id} did not shut down within its bound"))
				.unwrap_or_else(|error| panic!("node {id} shutdown: {error}"));
		}
		assert!(
			time.abort.latched().is_empty(),
			"{:?}",
			time.abort.latched()
		);
	}

	/// The protocol in a real three-node ParentDecisions cluster: twenty seconds of wall time
	/// in restored steps, each with its gate samples, a post-step stamped commit and applied
	/// renewals of every Full lease, no takeover and nothing latched.
	#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
	async fn restored_steps_advance_a_three_node_cluster_without_a_takeover() {
		let time = TestTime::new();
		let (mut cluster, leader, descriptor) = ready_with({
			let time = time.clone();
			Cluster::start_with(move |_, cfg| {
				cfg.test_time = Some(time.clone());
				None
			})
		})
		.await;
		// A write seals the placement, so lineages and leases exist to renew.
		let meta = write_meta(&descriptor, 1, uuid_v7_at(time.clock.now_ms()));
		assert_committed(
			&write_through(&cluster, leader, meta, named_rows(&descriptor, &[(1, "a")])).await,
			"a write",
		);
		let full: BTreeSet<u32> = NODES.into_iter().collect();
		let start = time.clock.now_ms();
		let mut record = Record::default();
		let result = advance_to(
			&cluster,
			&time,
			&full,
			start + 20_000,
			Instant::now() + Duration::from_secs(120),
			&mut record,
		)
		.await;
		eprintln!("DST control record: {record:?}");
		result.unwrap();
		assert!(record.steps >= 14, "{record:?}");
		assert!(
			record.renewals >= record.steps,
			"a renewal witnessed every step: {record:?}"
		);
		assert!(time.clock.now_ms() >= start + 20_000);
		assert!(record.wall_advanced_ms > 0 && record.wall_advanced_ms <= 20_000);
		for node in cluster.nodes.drain(..) {
			let id = node.local_node.id;
			tokio::time::timeout(Duration::from_secs(30), node.shutdown())
				.await
				.unwrap_or_else(|_| panic!("node {id} did not shut down within its bound"))
				.unwrap_or_else(|error| panic!("node {id} shutdown: {error}"));
		}
		assert!(
			time.abort.latched().is_empty(),
			"{:?}",
			time.abort.latched()
		);
	}

	/// DC-297: a healthy cluster for the directed-sample retry controls, its leader slot, that
	/// leader's own report of itself, and one follower.
	pub(super) async fn retry_cluster() -> (TestTime, Cluster, u32, (u32, u64), u32) {
		let time = TestTime::new();
		let cluster = {
			let time = time.clone();
			Cluster::start_with(move |_, cfg| {
				cfg.test_time = Some(time.clone());
				None
			})
			.await
		};
		// The members agree before each one has heard of the last to join, and a follower
		// cannot reach a peer it has not heard of.
		for node in &cluster.nodes {
			let mut known = node.epoch_tx.subscribe();
			let all = known.wait_for(|epoch| {
				NODES
					.iter()
					.all(|id| *id == node.local_node.id || epoch.peers.contains_key(&node_id(*id)))
			});
			tokio::time::timeout(Duration::from_secs(30), all)
				.await
				.expect("every member knows its peers within the bound")
				.expect("the node publishes its epochs");
		}
		let leader = cluster.leader().await;
		let bound = Instant::now() + Duration::from_secs(10);
		let at_selection = loop {
			if let Some(own) = leading(&cluster, leader) {
				break own;
			}
			assert!(Instant::now() < bound, "the leader never reported itself");
			tokio::time::sleep(Duration::from_millis(10)).await;
		};
		let follower = *NODES.iter().find(|id| **id != leader).unwrap();
		(time, cluster, leader, at_selection, follower)
	}

	pub(super) async fn shut_down(mut cluster: Cluster) {
		for node in cluster.nodes.drain(..) {
			let id = node.local_node.id;
			tokio::time::timeout(Duration::from_secs(30), node.shutdown())
				.await
				.unwrap_or_else(|_| panic!("node {id} did not shut down within its bound"))
				.unwrap_or_else(|error| panic!("node {id} shutdown: {error}"));
		}
	}

	/// The real CUT from `follower`, routed by that call itself. With `missed`, the leader's
	/// routes to both other members are blocked around it, so the follower's request reaches
	/// the leader (which records its sample) and the read barrier cannot reach a quorum.
	pub(super) async fn routed_cut(
		cluster: &Cluster,
		leader: u32,
		follower: u32,
		missed: bool,
	) -> (Option<u32>, CutResponse) {
		let others: Vec<u32> = NODES.into_iter().filter(|id| *id != leader).collect();
		if missed {
			for peer in &others {
				cluster.network.block_route(node_id(leader), node_id(*peer));
			}
		}
		let answer = cluster
			.node(follower)
			.data_server
			.decision_proposals_for_test()
			.test_directed_sample_routed()
			.await;
		if missed {
			for peer in &others {
				cluster.network.heal_route(node_id(leader), node_id(*peer));
			}
		}
		answer
	}

	/// Waits until `members` agree on one leader other than `not` in a term above `above`, and
	/// returns that leader's instance and the term.
	async fn agreed_leader(cluster: &Cluster, members: &[u32], not: u32, above: u64) -> (u32, u64) {
		let bound = Instant::now() + Duration::from_secs(30);
		loop {
			let seen: Vec<(u64, Option<u32>)> = members
				.iter()
				.map(|node| {
					let metrics = cluster.node(*node).raft.metrics().borrow().clone();
					(metrics.current_term, metrics.current_leader)
				})
				.collect();
			if seen.iter().all(|s| *s == seen[0])
				&& seen[0].0 > above
				&& seen[0].1.is_some_and(|known| known != not)
			{
				return (seen[0].1.unwrap(), seen[0].0);
			}
			assert!(
				Instant::now() < bound,
				"no agreed leader among {members:?}: {seen:?}"
			);
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	}

	/// DC-297 (Codex 01a23868): a restoration that fails before any judgment says so, with the
	/// phase it failed in.
	#[test]
	fn an_early_restoration_failure_reports_that_no_judgment_was_made() {
		let stepped = Instant::now();
		let mut restoration = Restoration::new(stepped, stepped + Duration::from_millis(1_500));
		assert_eq!(
			restoration.failure("node 43's directed sample: Indeterminate"),
			"node 43's directed sample: Indeterminate; failed in directed samples, deadline \
			 +1.5s; no restoration judgment was made"
		);
		restoration.enter("lease passes");
		assert_eq!(
			restoration.failure("node 42's lease pass: pass 7 not completed by its bound"),
			"node 42's lease pass: pass 7 not completed by its bound; failed in lease passes, \
			 deadline +1.5s; no restoration judgment was made"
		);
	}

	/// DC-297 (Codex 01a23868): after a judgment in time found evidence missing, a late read
	/// reports that judgment (its time, the leader change, the ranges bounded), and a late
	/// judgment is kept apart without replacing it.
	#[test]
	fn a_late_read_after_an_in_time_miss_reports_the_in_time_judgment_and_keeps_a_later_apart() {
		let stepped = Instant::now();
		let ms = Duration::from_millis;
		let deadline = stepped + ms(1_500);
		let range = |start: u64| {
			format!(
				"range {start}: no applied post-step renewal (W {W}, pre-step applied 246); \
				 grants seen: []"
			)
		};
		let in_time = vec![
			"leadership moved from 41 to 43".to_owned(),
			range(0),
			range(7),
			range(9),
		];
		let mut restoration = Restoration::new(stepped, deadline);
		restoration.enter("judgments");
		assert_eq!(restoration.judged(in_time, stepped + ms(1_497)), None);
		let judged = "the last judgment by the deadline (1 of 1) at +1.497s (3ms before the \
		              deadline): missing 4 predicates: [\"leadership moved from 41 to 43\"] and \
		              3 ranges without an applied post-step renewal, the first: \"range 0: no \
		              applied post-step renewal (W 1000000, pre-step applied 246); grants seen: \
		              []\"";
		assert_eq!(
			restoration.failure("the post-step view: done, but observed 4ms after its deadline"),
			format!(
				"the post-step view: done, but observed 4ms after its deadline; failed in \
				 judgments, deadline +1.5s; {judged}"
			)
		);
		let late = vec![range(9)];
		assert!(matches!(
			restoration.judged(late, deadline + ms(4)),
			Some(Err(_))
		));
		assert_eq!(
			restoration.failure("the post-step judgment was observed after its deadline"),
			format!(
				"the post-step judgment was observed after its deadline; failed in judgments, \
				 deadline +1.5s; {}; kept apart, a later judgment at +1.504s (4ms after the \
				 deadline): missing 1 predicates: [] and 1 ranges without an applied post-step \
				 renewal, the first: \"range 9: no applied post-step renewal (W 1000000, \
				 pre-step applied 246); grants seen: []\"",
				judged.replace("(1 of 1)", "(1 of 2)")
			)
		);
		// A first judgment observed late leaves no in-time judgment to report.
		let mut late_only = Restoration::new(stepped, deadline);
		late_only.enter("judgments");
		assert!(late_only.judged(vec![range(0)], deadline + ms(1)).is_some());
		assert!(
			late_only
				.failure("x")
				.contains("no restoration judgment was observed by the deadline; kept apart")
		);
	}

	/// DC-297: the directed sample's one bounded retry. A transient quorum miss then a real Cut
	/// from the step's leader is a retry; a persistent miss, a missing fresh sample, a leader
	/// that did not report itself at selection and a retry observed late all fail; an
	/// immediately ready first Cut observed after an already expired deadline fails too.
	#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
	async fn a_directed_sample_retries_one_quorum_miss_from_the_steps_leader() {
		use crate::consensus::monitor::PhysicalClock;
		let (time, cluster, leader, at_selection, follower) = retry_cluster().await;
		let elections = super::super::setup_leadership::guard_members(&cluster, Some(leader))
			.await
			.unwrap();
		assert_eq!(leading(&cluster, leader), Some(at_selection));
		let soon = || Instant::now() + Duration::from_secs(2);
		let run = |missed: &'static [u32], late: Option<Instant>| {
			let cluster = &cluster;
			move |n: u32| async move {
				let answer = routed_cut(cluster, leader, follower, missed.contains(&n)).await;
				if n == 2
					&& let Some(until) = late
				{
					// Blocks this poll past the deadline: the answer is in hand, observed late.
					std::thread::sleep(until.saturating_duration_since(Instant::now()));
				}
				answer
			}
		};
		let w = || time.clock.now_ms();

		let transient = directed_sample(
			&cluster,
			follower,
			leader,
			Some(at_selection),
			w(),
			soon(),
			run(&[1], None),
		)
		.await;
		assert!(
			matches!(&transient, Ok(Directed::Retried { first }) if first.starts_with("Indeterminate(")),
			"{transient:?}"
		);
		let persistent = directed_sample(
			&cluster,
			follower,
			leader,
			Some(at_selection),
			w(),
			soon(),
			run(&[1, 2], None),
		)
		.await;
		assert!(
			persistent
				.as_ref()
				.is_err_and(|e| e.contains("directed sample: Indeterminate(")
					&& e.contains("; its retry: Indeterminate(")),
			"{persistent:?}"
		);
		let unsampled = directed_sample(
			&cluster,
			follower,
			leader,
			Some(at_selection),
			w() + 600_000,
			soon(),
			run(&[1], None),
		)
		.await;
		assert!(
			unsampled.as_ref().is_err_and(|e| e.contains(
				"no retry: fresh post-step sample at the leader false, the leader self-reported \
				 at selection true, same instance and term true, time remaining true"
			)),
			"{unsampled:?}"
		);
		let unwitnessed = directed_sample(
			&cluster,
			follower,
			leader,
			None,
			w(),
			soon(),
			run(&[1], None),
		)
		.await;
		assert!(
			unwitnessed.as_ref().is_err_and(|e| e.contains(
				"the leader self-reported at selection false, same instance and term false"
			)),
			"{unwitnessed:?}"
		);
		let deadline = Instant::now() + Duration::from_millis(500);
		let late = directed_sample(
			&cluster,
			follower,
			leader,
			Some(at_selection),
			w(),
			deadline,
			run(&[1], Some(deadline + Duration::from_millis(20))),
		)
		.await;
		assert!(
			late.as_ref()
				.is_err_and(|e| e.contains("its retry was a Cut observed")
					&& e.contains("after the deadline")),
			"{late:?}"
		);
		let expired = Instant::now()
			.checked_sub(Duration::from_millis(1))
			.unwrap();
		let ready_late = directed_sample(
			&cluster,
			follower,
			leader,
			Some(at_selection),
			w(),
			expired,
			|_| std::future::ready((Some(leader), CutResponse::Cut(0))),
		)
		.await;
		assert!(
			ready_late
				.as_ref()
				.is_err_and(|e| e.contains("a Cut observed") && e.contains("after its deadline")),
			"{ready_late:?}"
		);
		assert_eq!(leading(&cluster, leader), Some(at_selection));
		drop(elections);
		shut_down(cluster).await;
	}

	/// DC-297: a retry served by another node is refused. Between the checks and the retry the
	/// step's leader is cut off both ways; the other two elect a leader in a later term while
	/// the old leader still reports itself at the selected term; the follower's retry is routed
	/// to the new leader and answered with a Cut, and that Cut is refused.
	#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
	async fn a_retry_answered_by_a_newer_leader_is_refused() {
		use crate::consensus::monitor::PhysicalClock;
		let (time, cluster, leader, at_selection, follower) = retry_cluster().await;
		let others: Vec<u32> = NODES.into_iter().filter(|id| *id != leader).collect();
		let deadline = Instant::now() + Duration::from_secs(40);
		let stale = std::sync::Mutex::new(None);
		let result = directed_sample(
			&cluster,
			follower,
			leader,
			Some(at_selection),
			time.clock.now_ms(),
			deadline,
			|n| {
				let (cluster, others, stale) = (&cluster, &others, &stale);
				async move {
					if n == 2 {
						for peer in others {
							cluster
								.network
								.block_bidirectional(node_id(leader), node_id(*peer));
						}
						let new =
							agreed_leader(cluster, others, at_selection.0, at_selection.1).await;
						*stale.lock().unwrap() = Some((new, leading(cluster, leader)));
					}
					routed_cut(cluster, leader, follower, n == 1).await
				}
			},
		)
		.await;
		let stale = stale.lock().unwrap().take();
		assert!(
			stale.is_some_and(|(_, old)| old == Some(at_selection)),
			"the old leader still reported itself at the selected term: {stale:?}"
		);
		assert!(
			result
				.as_ref()
				.is_err_and(|e| e.contains("its retry was a Cut served by slot")
					&& e.contains(&format!("not the step's leader slot {leader}"))),
			"{result:?} (new leader and old self-report {stale:?})"
		);
		for peer in &others {
			cluster.network.heal_route(node_id(leader), node_id(*peer));
			cluster.network.heal_route(node_id(*peer), node_id(leader));
		}
		shut_down(cluster).await;
	}

	/// DC-297, ADR 0147: a retry served by the step's own leader slot in a later term is not
	/// credited; it ends the sample as a transition. Between the checks and the retry that slot
	/// stands for election again and wins a later term (the followers cannot dial, so only it
	/// can win); the follower's retry is a Cut from that slot, the changed term makes it
	/// [`Directed::Moved`], and no further retry is attempted for the term that was left.
	#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
	async fn a_retry_answered_by_the_same_slot_in_a_later_term_is_a_transition() {
		use crate::consensus::monitor::PhysicalClock;
		let (time, cluster, leader, at_selection, follower) = retry_cluster().await;
		let others: Vec<u32> = NODES.into_iter().filter(|id| *id != leader).collect();
		let deadline = Instant::now() + Duration::from_secs(60);
		let regained = std::sync::Mutex::new(None);
		let result = directed_sample(
			&cluster,
			follower,
			leader,
			Some(at_selection),
			time.clock.now_ms(),
			deadline,
			|n| {
				let (cluster, others, regained) = (&cluster, &others, &regained);
				async move {
					if n == 2 {
						let net = &cluster.network;
						// The followers cannot dial anyone, so only the step's slot can win;
						// it stands again at once and stays terms ahead of any follower whose
						// own timer fires later, so a follower grants it once the lease from its
						// last heartbeat has run out.
						for from in others {
							for to in NODES.into_iter().filter(|to| to != from) {
								net.block_route(node_id(*from), node_id(to));
							}
						}
						cluster.node(leader).raft.trigger().elect().await.unwrap();
						let bound = Instant::now() + Duration::from_secs(30);
						let back = loop {
							if let Some(own) = leading(cluster, leader)
								&& own.1 > at_selection.1
							{
								break own;
							}
							assert!(
								Instant::now() < bound,
								"the step's slot did not win again: {:?}",
								NODES.map(|slot| {
									let m = cluster.node(slot).raft.metrics().borrow().clone();
									(slot, m.current_term, m.vote.to_string(), m.last_log_index)
								})
							);
							tokio::time::sleep(Duration::from_millis(20)).await;
						};
						for from in others {
							for to in NODES.into_iter().filter(|to| to != from) {
								net.heal_route(node_id(*from), node_id(to));
							}
						}
						let bound = Instant::now() + Duration::from_secs(30);
						while cluster
							.node(follower)
							.raft
							.metrics()
							.borrow()
							.current_leader
							!= Some(back.0)
						{
							assert!(
								Instant::now() < bound,
								"the follower never followed {back:?}"
							);
							tokio::time::sleep(Duration::from_millis(20)).await;
						}
						*regained.lock().unwrap() = Some(back);
					}
					routed_cut(cluster, leader, follower, n == 1).await
				}
			},
		)
		.await;
		let regained = regained.lock().unwrap().take();
		assert!(
			regained
				.is_some_and(|(instance, term)| instance == at_selection.0 && term > at_selection.1),
			"the step's slot led again, same instance, later term: {regained:?}"
		);
		assert!(
			matches!(&result, Ok(Directed::Moved { first }) if first.contains(&format!(
				"its retry was a Cut served by slot Some({leader}); slot {leader} now reports \
				 {regained:?}"
			))),
			"{result:?}"
		);
		shut_down(cluster).await;
	}
}
