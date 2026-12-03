//! Construct the owner-led phase of the GC reopen fixture. An explicit trigger may
//! be repeated only after its own campaign demonstrably lost both remote voters.
use super::*;
use crate::consensus::raft_network::vote_observation::Recording;
use openraft::{LogId, ServerState, Vote};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

type Role = (ServerState, u64, Option<u32>);
fn election_failure(reason: &str, last: &str, attempts: &[String], report: &str) -> String {
	format!("the owner never led\n{reason}; {last}; attempts {attempts:?}\n{report}")
}

type Membership = (Option<LogId<u32>>, Vec<u32>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reply {
	Granted,
	Refused,
	Error,
}
#[derive(Debug, Clone, Copy)]
struct Ballot {
	serving: u32,
	target: u32,
	vote: Vote<u32>,
	reply: Option<Reply>,
}

#[derive(Debug)]
struct Campaign {
	first_seq: u64,
	vote: Option<Vote<u32>>,
	peers: [u32; 2],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
	Done,
	Wait(&'static str),
	NoRetry(&'static str),
	Trigger,
}

impl Campaign {
	fn action(
		&self,
		done: bool,
		disqualified: Option<&'static str>,
		membership_ok: bool,
		incomplete: bool,
		owner_vote: Vote<u32>,
		leader: Option<u32>,
		calls: &[Ballot],
	) -> Action {
		if done {
			return Action::Done;
		}
		if let Some(reason) = disqualified {
			return Action::NoRetry(reason);
		}
		if !membership_ok {
			return Action::NoRetry("membership changed");
		}
		let Some(v) = self.vote else {
			return Action::NoRetry("manual vote unbound");
		};
		if incomplete {
			return Action::NoRetry("vote evidence evicted");
		}
		let mut seen = [None; 2];
		for call in calls {
			if call.serving != v.leader_id.node_id || call.vote != v {
				return Action::NoRetry("ambiguous campaign");
			}
			let Some(i) = self.peers.iter().position(|id| *id == call.target) else {
				return Action::NoRetry("unexpected voter");
			};
			if seen[i].replace(call.reply).is_some() {
				return Action::NoRetry("duplicate voter");
			}
			if call.reply == Some(Reply::Error) {
				return Action::NoRetry("vote RPC failed");
			}
		}
		let superseded = owner_vote.committed
			&& owner_vote.leader_id.term > v.leader_id.term
			&& self.peers.contains(&owner_vote.leader_id.node_id)
			&& leader == Some(owner_vote.leader_id.node_id);
		if seen.contains(&Some(Some(Reply::Granted))) {
			return if superseded {
				Action::NoRetry("grant followed by another leader")
			} else {
				Action::Wait("grant in flight")
			};
		}
		if seen == [Some(Some(Reply::Refused)); 2] && superseded {
			return Action::Trigger;
		}
		if calls.is_empty() {
			Action::Wait("campaign unobserved")
		} else if seen == [Some(Some(Reply::Refused)); 2] {
			Action::Wait("waiting for later committed leader")
		} else {
			Action::Wait("vote pending")
		}
	}
}

struct Restore<F: Fn()>(F);
impl<F: Fn()> Drop for Restore<F> {
	fn drop(&mut self) {
		(self.0)();
	}
}

async fn without_tick_elections<T>(
	set: impl Fn(bool),
	work: impl std::future::Future<Output = T>,
) -> T {
	set(false);
	let _restore = Restore(|| set(true));
	work.await
}

#[derive(Debug)]
enum TriggerError {
	BeforeSend(String),
	Unbound(String),
}

fn record_trigger(
	result: Result<Campaign, TriggerError>,
	campaign: &mut Option<Campaign>,
	latched: &mut Option<&'static str>,
) -> String {
	match result {
		Ok(c) => {
			let message = format!("trigger {c:?}");
			*campaign = Some(c);
			message
		}
		Err(TriggerError::BeforeSend(reason)) => format!("no trigger sent: {reason}"),
		Err(TriggerError::Unbound(reason)) => {
			*latched = Some("manual vote unbound");
			format!("trigger binding inconclusive: {reason}")
		}
	}
}

fn same_follower(expected: Vote<u32>, actual: (Vote<u32>, ServerState)) -> bool {
	actual == (expected, ServerState::Follower)
}

/// Ticks use a separate queue. Disable their election action before the first core read,
/// then order the manual command and both reads on Raft's FIFO API queue.
async fn trigger(
	raft: &WendelonRaft,
	votes: &Recording,
	owner: u32,
	peers: [u32; 2],
	expected: Vote<u32>,
	deadline: Instant,
) -> Result<Campaign, TriggerError> {
	let pre = raft
		.with_raft_state(|st| (*st.vote_ref(), st.server_state))
		.await
		.map_err(|e| TriggerError::BeforeSend(e.to_string()))?;
	if !same_follower(expected, pre) || Instant::now() >= deadline {
		return Err(TriggerError::BeforeSend(format!(
			"owner no longer follows {expected:?} or trigger deadline reached: {pre:?}"
		)));
	}
	let first_seq = votes.lock().unwrap().next_sequence();
	raft.trigger()
		.elect()
		.await
		.map_err(|e| TriggerError::Unbound(e.to_string()))?;
	let after = raft
		.with_raft_state(|st| *st.vote_ref())
		.await
		.map_err(|e| TriggerError::Unbound(e.to_string()))?;
	let vote = (after.leader_id.node_id == owner && after.leader_id.term > pre.0.leader_id.term)
		.then_some(after);
	Ok(Campaign {
		first_seq,
		vote,
		peers,
	})
}

fn membership(node: &WendelonNode) -> Membership {
	let m = node.raft.metrics().borrow().membership_config.clone();
	(*m.log_id(), m.membership().voter_ids().collect())
}

pub(super) struct Observation {
	start: Instant,
	votes: Recording,
	histories: Vec<Arc<Mutex<VecDeque<(Instant, u32, Role, Vote<u32>)>>>>,
	_tasks: tokio::task::JoinSet<()>,
}

impl Observation {
	pub(super) fn new(cl: &Cluster, owner: u32) -> Self {
		let start = Instant::now();
		let mut histories = vec![];
		let mut tasks = tokio::task::JoinSet::new();
		for node in &cl.nodes {
			let mut rx = node.raft.metrics();
			let record = |m: &openraft::RaftMetrics<u32, openraft::BasicNode>| {
				(
					Instant::now(),
					m.id,
					(m.state, m.current_term, m.current_leader),
					m.vote,
				)
			};
			let first = record(&rx.borrow_and_update());
			let rows = Arc::new(Mutex::new(VecDeque::from([first])));
			histories.push(rows.clone());
			tasks.spawn(async move {
				while rx.changed().await.is_ok() {
					let row = record(&rx.borrow_and_update());
					let mut rows = rows.lock().unwrap();
					if rows.back().is_some_and(|v| (v.2, v.3) == (row.2, row.3)) {
						continue;
					}
					if rows.len() == 64 {
						rows.pop_front();
					}
					rows.push_back(row);
				}
			});
		}
		Self {
			start,
			votes: cl.node(owner).vote_observer.arm(),
			histories,
			_tasks: tasks,
		}
	}

	fn report(&self) -> String {
		let views: Vec<_> = self
			.histories
			.iter()
			.map(|rows| rows.lock().unwrap().clone())
			.collect();
		format!(
			"retained metrics changes (watch updates can coalesce): {views:?}\n{}",
			self.votes.lock().unwrap().report(self.start)
		)
	}

	fn ballots(&self, c: &Campaign) -> (bool, Vec<Ballot>) {
		let v = self.votes.lock().unwrap();
		(
			v.incomplete(),
			v.attempts
				.iter()
				.filter(|a| a.seq >= c.first_seq)
				.map(|a| Ballot {
					serving: a.serving,
					target: a.target,
					vote: a.request.vote,
					reply: a.returned.as_ref().map(|(_, r)| match r {
						Ok(r) if r.vote_granted => Reply::Granted,
						Ok(_) => Reply::Refused,
						Err(_) => Reply::Error,
					}),
				})
				.collect(),
		)
	}

	pub(super) async fn elect_owner(&self, cl: &Cluster, owner: u32, deadline: Instant) -> Role {
		let node = cl.node(owner);
		let instance = node.raft.metrics().borrow().id;
		let expected = membership(node);
		let mut ids: Vec<_> = cl
			.nodes
			.iter()
			.map(|n| n.raft.metrics().borrow().id)
			.collect();
		ids.sort_unstable();
		assert_eq!(expected.1, ids, "the owner never led: three-voter premise");
		let peers: [u32; 2] = ids
			.into_iter()
			.filter(|id| *id != instance)
			.collect::<Vec<_>>()
			.try_into()
			.unwrap();
		let mut campaign: Option<Campaign> = None;
		let mut latched = None;
		let mut prior_leader = None;
		let mut stable_from = Instant::now();
		let mut attempts = Vec::new();
		let mut last = String::new();
		let run = async {
			loop {
				let metrics = node.raft.metrics().borrow().clone();
				let role = (metrics.state, metrics.current_term, metrics.current_leader);
				let mapped = leader_slot_now(cl).await;
				let done = role.0 == ServerState::Leader
					&& role.2 == Some(instance)
					&& mapped == Some(owner);
				if done {
					return role;
				}
				let same = cl.nodes.iter().all(|n| membership(n) == expected);
				if !same {
					latched = Some("membership changed");
				}
				let action = match &campaign {
					None if latched.is_none() => Action::Trigger,
					None => {
						Action::NoRetry(latched.expect("a stopped initial election has a reason"))
					}
					Some(c) => {
						let (incomplete, calls) = self.ballots(c);
						c.action(
							done,
							latched,
							same,
							incomplete,
							metrics.vote,
							metrics.current_leader,
							&calls,
						)
					}
				};
				if let Action::NoRetry(reason) = action {
					latched = Some(reason);
				}
				let remote = mapped
					.filter(|id| *id != owner)
					.map(|id| cl.node(id).raft.metrics().borrow().clone());
				let current = remote
					.as_ref()
					.filter(|m| {
						m.state == ServerState::Leader
							&& m.current_leader == Some(m.id)
							&& metrics.current_leader == Some(m.id)
							&& metrics.vote == m.vote
					})
					.map(|m| m.vote);
				if current != prior_leader {
					prior_leader = current;
					stable_from = Instant::now();
				}
				let fresh = remote.as_ref().is_some_and(|m| {
					metrics.last_applied.is_some()
						&& m.last_applied == metrics.last_applied
						&& m.last_log_index == m.last_applied.map(|l| l.index)
						&& metrics.last_log_index == m.last_log_index
				});
				last = format!(
					"{action:?}, owner {role:?} {:?}/{:?}, other {:?}, fresh={fresh}, stable {:?}",
					metrics.last_log_index,
					metrics.last_applied,
					remote
						.as_ref()
						.map(|m| (m.id, m.vote, m.last_log_index, m.last_applied)),
					stable_from.elapsed()
				);
				if action == Action::Trigger
					&& current.is_some()
					&& stable_from.elapsed() >= std::time::Duration::from_secs(1)
					&& fresh
				{
					let result = without_tick_elections(
						|enabled| node.raft.runtime_config().elect(enabled),
						trigger(
							&node.raft,
							&self.votes,
							instance,
							peers,
							metrics.vote,
							deadline,
						),
					)
					.await;
					let outcome = record_trigger(result, &mut campaign, &mut latched);
					attempts.push(format!("{last}; {outcome}"));
					prior_leader = None;
				}
				tokio::time::sleep(std::time::Duration::from_millis(20)).await;
			}
		};
		match time_advance::within(deadline, "owner election", run).await {
			Ok(role) => role,
			Err(e) => panic!("{}", election_failure(&e, &last, &attempts, &self.report())),
		}
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stale_owner_receives_two_refusals_then_leads_after_catching_up() {
	let (cl, _, _) = ready().await;
	let deadline = Instant::now() + BOUND;
	let (elections, l) =
		setup_leadership::pin(&cl, None, std::time::Duration::from_secs(1), deadline)
			.await
			.unwrap();
	let mut followers = NODES.into_iter().filter(|id| *id != l);
	let o = followers.next().unwrap();
	let f = followers.next().unwrap();
	let observe = Observation::new(&cl, o);
	let node = cl.node(o);
	let peers = [
		cl.node(l).raft.metrics().borrow().id,
		cl.node(f).raft.metrics().borrow().id,
	];
	let instance = node.raft.metrics().borrow().id;
	let forced = async {
		cl.network.block_route(node_id(l), node_id(o));
		let _heal = Restore(|| cl.network.heal_route(node_id(l), node_id(o)));
		let descriptor = append_only::append_only_descriptor();
		let commit = cl
			.node(l)
			.raft
			.client_write(WendelonRequest::SchemaUpdate(schema_update(&descriptor)))
			.await
			.unwrap_or_else(|e| {
				panic!(
					"control not constructed: blocked write on leader {l} failed: {e:?}; {:?}",
					setup_leadership::views(&cl)
				)
			});
		assert_eq!(commit.data, crate::consensus::WendelonResponse::Success);
		let index = commit.log_id().index;
		phase_within(
			deadline,
			"control: the other voter applied the blocked write",
			|| async {
				(
					node.raft.metrics().borrow().last_log_index,
					cl.node(f).raft.metrics().borrow().last_applied,
				)
			},
			|(own, applied)| {
				own.is_some_and(|i| i < index) && applied.is_some_and(|l| l.index >= index)
			},
		)
		.await
		.unwrap();
		let expected = node.raft.metrics().borrow().vote;
		let c = trigger(
			&node.raft,
			&observe.votes,
			instance,
			peers,
			expected,
			deadline,
		)
		.await
		.unwrap();
		let v = c
			.vote
			.expect("control not constructed: manual owner campaign unbound");
		loop {
			{
				let votes = observe.votes.lock().unwrap();
				assert!(
					!votes.incomplete(),
					"incomplete control: {}",
					votes.report(observe.start)
				);
				let mut refusals = Vec::new();
				for a in votes.attempts.iter().filter(|a| a.seq >= c.first_seq) {
					assert_eq!(
						(a.serving, a.request.vote),
						(instance, v),
						"control not constructed: ambiguous campaign"
					);
					if let Some((_, r)) = &a.returned {
						let resp = r
							.as_ref()
							.expect("control not constructed: vote RPC failed");
						assert!(
							!resp.vote_granted && resp.last_log_id > a.request.last_log_id,
							"control needs a refusal with an older request log: {a:?}"
						);
						refusals.push(a.target);
					}
				}
				if peers.iter().all(|p| refusals.contains(p)) {
					assert_eq!(refusals.len(), 2);
					assert_ne!(raft_role(&cl, o).0, ServerState::Leader);
					break;
				}
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	};
	time_advance::within(deadline, "real stale campaign", forced)
		.await
		.unwrap_or_else(|e| panic!("control not constructed: {e}\n{}", observe.report()));
	drop(elections);
	observe.elect_owner(&cl, o, Instant::now() + BOUND).await;
	for node in cl.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}

#[tokio::test]
async fn only_the_bound_campaign_losing_both_voters_permits_a_second_trigger() {
	use Action::*;
	use Reply::*;
	let vote = Vote::new(8, 41);
	let same = Vote::new_committed(8, 42);
	let later = Vote::new_committed(9, 42);
	assert!(same_follower(later, (later, ServerState::Follower)));
	assert!(!same_follower(later, (same, ServerState::Follower)));
	assert!(!same_follower(later, (later, ServerState::Candidate)));
	let c = Campaign {
		first_seq: 0,
		vote: Some(vote),
		peers: [42, 43],
	};
	let ballot = |target, reply| Ballot {
		serving: 41,
		target,
		reply,
		vote,
	};
	let left = ballot(42, Some(Refused));
	let right = ballot(43, Some(Refused));
	let grant = ballot(42, Some(Granted));
	let rejected = [left, right];
	let pending = [ballot(42, None), ballot(43, None)];
	let classify = |calls: &[Ballot], state: Vote<u32>| {
		c.action(false, None, true, false, state, Some(42), calls)
	};
	assert_eq!(classify(&[], same), Wait("campaign unobserved"));
	assert_eq!(classify(&pending, same), Wait("vote pending"));
	assert_eq!(classify(&[left, pending[1]], later), Wait("vote pending"));
	assert_eq!(classify(&[left], later), Wait("vote pending"));
	assert_eq!(classify(&[grant], same), Wait("grant in flight"));
	assert_eq!(
		c.action(true, None, true, false, vote, Some(41), &[grant]),
		Done
	);
	assert_eq!(
		classify(&rejected, same),
		Wait("waiting for later committed leader")
	);
	assert_eq!(classify(&rejected, later), Trigger);
	assert_eq!(classify(&[left, left], later), NoRetry("duplicate voter"));
	let foreign = Ballot {
		vote: Vote::new(7, 41),
		..right
	};
	assert_eq!(
		classify(&[left, foreign], later),
		NoRetry("ambiguous campaign")
	);
	assert_eq!(
		classify(
			&[
				Ballot {
					target: 42,
					..foreign
				},
				foreign
			],
			later
		),
		NoRetry("ambiguous campaign")
	);
	assert_eq!(
		classify(&[ballot(42, Some(Error))], later),
		NoRetry("vote RPC failed")
	);
	assert_eq!(
		c.action(false, None, true, true, later, Some(42), &rejected),
		NoRetry("vote evidence evicted")
	);
	assert_eq!(
		c.action(false, None, false, false, later, Some(42), &rejected),
		NoRetry("membership changed")
	);
	assert_eq!(
		classify(&[grant], later),
		NoRetry("grant followed by another leader")
	);
	assert_eq!(
		c.action(
			false,
			Some("RPC failure"),
			true,
			false,
			later,
			Some(42),
			&rejected
		),
		NoRetry("RPC failure")
	);
	assert_eq!(
		c.action(true, Some("RPC failure"), true, false, vote, Some(41), &[]),
		Done
	);
	// Drive the same actions in time order. After the sole authorized retrigger the
	// outstanding manual campaign has a new vote and no responses of its own yet.
	let mut triggers = 1;
	for (calls, observation, done) in [
		(&pending[..], same, false),
		(&[left, pending[1]][..], later, false),
		(&rejected[..], later, false),
		(&[][..], Vote::new(10, 41), true),
	] {
		if c.action(done, None, true, false, observation, Some(42), calls) == Trigger {
			triggers += 1;
		}
	}
	assert_eq!(triggers, 2);
	for (calls, expected) in [
		(&[][..], "campaign unobserved"),
		(&pending[..], "vote pending"),
		(&[left, pending[1]][..], "vote pending"),
	] {
		let Wait(reason) = classify(calls, later) else {
			panic!("unanswered campaign unexpectedly retriggered")
		};
		assert_eq!(reason, expected);
		let failure = election_failure("deadline", reason, &[], "script");
		assert_eq!(failure.lines().next(), Some("the owner never led"));
		assert!(failure.contains(reason));
	}
	// A pre-send failure preserves the earlier campaign's evidence. Once the
	// premises return, that very campaign still has to qualify the next dispatch.
	let mut prior = Some(Campaign { first_seq: 15, ..c });
	let mut latched = None;
	record_trigger(
		Err(TriggerError::BeforeSend("follower changed".into())),
		&mut prior,
		&mut latched,
	);
	let prior_campaign = prior.as_ref().unwrap();
	assert_eq!(prior_campaign.first_seq, 15);
	assert_eq!(
		prior_campaign.action(false, latched, true, false, later, Some(42), &rejected),
		Trigger
	);
	record_trigger(
		Ok(Campaign {
			first_seq: 18,
			vote: Some(Vote::new(10, 41)),
			peers: [42, 43],
		}),
		&mut prior,
		&mut latched,
	);
	assert_eq!(prior.as_ref().unwrap().first_seq, 18);
	assert_eq!(latched, None);
	record_trigger(
		Err(TriggerError::Unbound("post-read failed".into())),
		&mut prior,
		&mut latched,
	);
	assert_eq!(latched, Some("manual vote unbound"));
	let unbound = Campaign { vote: None, ..c };
	assert_eq!(
		unbound.action(false, None, true, false, later, Some(42), &rejected),
		NoRetry("manual vote unbound")
	);
	assert_eq!(
		unbound.action(
			true,
			Some("manual vote unbound"),
			true,
			false,
			vote,
			Some(41),
			&[]
		),
		Done
	);
	let enabled = std::cell::Cell::new(true);
	let failure = without_tick_elections(|value| enabled.set(value), async {
		assert!(!enabled.get());
		Err::<(), _>("inconclusive core read")
	})
	.await;
	assert!(failure.is_err() && enabled.get());
}
