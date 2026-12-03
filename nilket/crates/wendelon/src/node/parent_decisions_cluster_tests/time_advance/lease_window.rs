//! Evidence from the owners, joined to the original tickets and the last in-time judgment.
use super::*;
use crate::node::test_time::lease_passes::{Finished, History, Outcome, Target as LeaseTarget};
use openraft::{ServerState, Vote};
use std::fmt::Write;

pub(super) fn leader_vote(cluster: &Cluster, leader: u32) -> Option<Vote<u32>> {
	let metrics = cluster.node(leader).raft.metrics();
	let m = metrics.borrow();
	(m.current_leader == Some(m.id)
		&& m.state == ServerState::Leader
		&& m.vote.committed
		&& m.vote.leader_id.node_id == m.id)
		.then_some(m.vote)
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Ticket {
	pub holder: u32,
	pub number: u64,
	pub requested_at: Instant,
}

#[derive(Debug, Clone)]
pub(super) struct Judgment {
	pub started: Instant,
	pub vote: Option<Vote<u32>>,
	pub missing: Vec<LeaseTarget>,
}

#[derive(Clone, Debug)]
pub(super) struct Window {
	pub tickets: Vec<Ticket>,
	pub leader: u32,
	pub pre_vote: Option<Vote<u32>>,
	pub deadline: Instant,
	pub last: Option<Judgment>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Group {
	BeforeTicket,
	Answering,
	LaterInTime,
	Context,
}

pub(super) fn group(r: &Finished, t: Ticket, deadline: Instant) -> Option<Group> {
	if r.end < t.requested_at {
		return None;
	}
	if r.begun < t.number {
		return Some(Group::BeforeTicket);
	}
	if r.prior < t.number {
		return Some(Group::Answering);
	}
	Some(if r.end <= deadline {
		Group::LaterInTime
	} else {
		Group::Context
	})
}

pub(super) fn all_granted(r: &Finished) -> bool {
	let granted: usize = r
		.pass
		.chunks
		.iter()
		.filter_map(|c| match &c.outcome {
			Outcome::Answered { granted, .. } => Some(granted.len()),
			_ => None,
		})
		.sum();
	granted > 0 && r.pass.stop == "completed" && r.pass.targets == Some(granted)
}

impl Window {
	pub fn report(&self, time: &TestTime) -> String {
		let mut out = String::new();
		for &t in &self.tickets {
			let history = time
				.wakes(t.holder)
				.leases
				.watch_leases()
				.lock()
				.unwrap()
				.clone();
			self.holder_report(&mut out, t, &history);
		}
		out
	}

	fn holder_report(&self, out: &mut String, t: Ticket, history: &History) {
		let answer = history
			.records
			.iter()
			.find(|r| r.prior < t.number && t.number <= r.begun);
		let missing: Vec<_> = self
			.last
			.iter()
			.flat_map(|j| &j.missing)
			.filter(|id| id.holder == t.holder)
			.collect();
		write!(out, "\nholder {} ticket {}", t.holder, t.number).unwrap();
		if self.last.is_some() {
			write!(
				out,
				": {} missing pre-step identities (first {:?})",
				missing.len(),
				missing.first()
			)
			.unwrap();
		} else {
			out.push_str(": no in-time judgment; missing range identities unobserved");
		}
		let in_time = history
			.records
			.iter()
			.filter(|r| {
				r.end <= self.deadline
					&& matches!(
						group(r, t, self.deadline),
						Some(Group::Answering | Group::LaterInTime)
					)
			})
			.count();
		write!(
			out,
			"; {in_time} retained in-time passes including the answering pass when present"
		)
		.unwrap();
		if answer.is_none() {
			write!(out, "; answering pass not retained or not completed; {} evicted, oldest (seq, prior) {:?}; attribution withheld", history.evicted, history.records.front().map(|r|(r.seq,r.prior))).unwrap();
		}
		let mut window_outcomes = BTreeMap::<_, usize>::new();
		for r in &history.records {
			let Some(label) = group(r, t, self.deadline) else {
				continue;
			};
			let p = &r.pass;
			write!(out, "\n  {label:?} seq {} ({}, {}] end {:?} {}deadline, duration {:?}, leader {:?}, targets {:?}, {}", r.seq, r.prior, r.begun,
				if r.end <= self.deadline {self.deadline-r.end} else {r.end-self.deadline},
				if r.end <= self.deadline {"before "} else {"after "}, r.end-r.start,p.leader,p.targets,p.stop).unwrap();
			let mut reasons = BTreeMap::<String, (usize, LeaseTarget)>::new();
			for c in &p.chunks {
				match &c.outcome {
					Outcome::Answered { granted, denied } => write!(
						out,
						" [to {} granted {} denied {}]",
						c.leader,
						granted.len(),
						denied.len()
					),
					Outcome::Unanswered => write!(
						out,
						" [to {} Unanswered within the pass budget (may have committed later)]",
						c.leader
					),
					outcome => write!(out, " [to {} {outcome:?}]", c.leader),
				}
				.unwrap();
			}
			if answer.is_none()
				|| !matches!(label, Group::Answering | Group::LaterInTime)
				|| r.end > self.deadline
			{
				continue;
			}
			*window_outcomes.entry(p.stop).or_default() += 1;
			if self.last.is_none() {
				continue;
			}
			for id in &missing {
				let seen = p.chunks.iter().find(|c| {
					c.targets
						.iter()
						.any(|actual| actual.incarnation.is_some() && actual == *id)
				});
				let reason = match seen.map(|c| &c.outcome) {
					None => "unattributed (no matching chunk identity)".into(),
					Some(Outcome::Unanswered) => {
						"Unanswered within the pass budget (may have committed later)".into()
					}
					Some(Outcome::Error(e)) => format!("error {e}"),
					Some(Outcome::Refused(s)) => format!("whole-request refusal {s:?}"),
					Some(Outcome::Answered { granted, .. }) if granted.contains(&id.range) => {
						"granted".into()
					}
					Some(Outcome::Answered { denied, .. }) if denied.contains(&id.range) => {
						"denied".into()
					}
					_ => "unattributed".into(),
				};
				reasons.entry(reason).or_insert((0, **id)).0 += 1;
			}
			let leading = self.last.as_ref().is_some_and(|j| {
				self.pre_vote.is_some()
					&& self.pre_vote == j.vote
					&& r.end < j.started
					&& p.leader == Some(self.leader)
					&& !p.chunks.is_empty()
					&& p.chunks.iter().all(|c| c.leader == self.leader)
			});
			write!(
				out,
				"; missing identities by this pass's outcome {reasons:?}; {}",
				if self.last.as_ref().is_some_and(|j| r.end >= j.started) {
					"pass did not finish before the last in-time judgment began"
				} else if leading {
					"same committed leader, pass finished before judgment began"
				} else {
					"leader history or ordering not established"
				}
			)
			.unwrap();
		}
		if answer.is_some() {
			write!(
				out,
				"; in-time pass stops (includes answering): {window_outcomes:?}"
			)
			.unwrap();
		}
	}
}

#[cfg(test)]
#[path = "lease_window/tests.rs"]
mod tests;
