//! Codex 01a23a4d: a directed CUT is joined to its own leader handler and, for a quorum miss, to
//! the one read confirmation that handler's barrier created, with each voter's actual vote and
//! error. Faults are checked to have been consumed by the intended confirmation or attempt.
//!
//! A node's Raft network dials through `TransportProviderFactory`, which caches one session per
//! peer, so a read confirmation opens a stream on the cached session rather than dialing: its
//! faults are on `OpenBi`, matched only inside a read confirmation's per-voter span.

use super::time_advance::{
	TokenedAttempt, attempts_report, directed_sample, leading, tokened_attempt,
};
use super::*;
use crate::consensus::read_confirmation_witness::{self as witness, Join, Typed};
use crate::network::decision_proposals::CutResponse;
use crate::simulator::network::{
	InjectedSimulatedTransportFault as Fault, SimulatedTransportFaultAction as Action,
	SimulatedTransportFaultOp as Op,
};
use std::sync::Mutex;

fn id(node: u32) -> crate::schema::NodeId {
	crate::schema::NodeId {
		id: node,
		_reserved: 0,
	}
}

fn refused() -> Action {
	Action::Error {
		kind: std::io::ErrorKind::ConnectionRefused,
		message: "control: refused".into(),
	}
}

fn delayed() -> Action {
	Action::Delay(std::time::Duration::from_millis(300))
}

/// A fault on `leader`'s streams to `target`, consumed only by a read confirmation's voter.
fn confirming(action: Action, leader: u32, target: u32) -> Fault {
	Fault::on(Op::OpenBi, action)
		.from(id(leader))
		.to(id(target))
		.in_read_confirmation()
}

/// The faults consumed inside read confirmations created in `bracket`, by voter.
fn exposure(bracket: &witness::Bracket) -> Vec<(u32, String)> {
	witness::groups_in(bracket)
		.into_iter()
		.flat_map(|group| {
			group
				.voters
				.into_iter()
				.flat_map(|voter| {
					let target = voter.target;
					voter.faults.into_iter().map(move |fault| (target, fault))
				})
				.collect::<Vec<_>>()
		})
		.collect()
}

fn joined(attempt: &TokenedAttempt) -> (witness::Bracket, Option<witness::Group>, usize) {
	let (token, to, decoded) = attempt;
	match witness::join(*token, decoded) {
		Join::Joined {
			bracket,
			group,
			census,
		} => (bracket, group, census),
		other => panic!(
			"not joined: {other:?}{}",
			witness::report("attempt", *token, *to, decoded)
		),
	}
}

/// (1) An ordinary directed CUT is joined to its own handler and its read confirmation, whose
/// ancestry names the leader's RaftCore and whose voters are exactly the followers, each
/// sending the leader's vote with no entries; replication traffic is outside it.
/// (2) A deliberately mixed two-voter miss, run through `directed_sample` itself: its first
/// attempt and its one retry are joined separately, each to exactly one read confirmation, with
/// one voter refused at its stream (Unreachable) and the other delayed past the bound (Timeout)
/// under the same event message, the faults swapped between the two attempts and each consumed
/// by the intended confirmation. (3) A token naming another destination is never joined, and
/// (4) two attempts whose read confirmations overlap are not attributed to an ambiguous census.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_directed_cut_is_joined_to_its_own_read_confirmation() {
	witness::install().expect("the observer installs before the cluster");
	let (cluster, leader, _descriptor) = ready().await;
	let followers: Vec<u32> = NODES.iter().copied().filter(|n| *n != leader).collect();
	let (x, y) = (followers[0], followers[1]);
	let proposals = |node: u32| cluster.node(node).data_server.decision_proposals_for_test();
	let term = || leading(&cluster, leader).map(|(_, term)| term);
	let network = cluster.network.clone();

	// (1) An ordinary success.
	let attempts = Mutex::new(Vec::new());
	let (to, response) = tokened_attempt(proposals(x), x, leader, &attempts).await;
	assert_eq!(to, Some(leader));
	assert!(matches!(response, CutResponse::Cut(_)), "{response:?}");
	let first = attempts.lock().unwrap()[0].clone();
	let (bracket, _, census) = joined(&first);
	assert!(
		matches!(bracket.typed, Some(Typed::Granted(_))),
		"{bracket:?}"
	);
	let groups = witness::groups_in(&bracket);
	let [group] = groups.as_slice() else {
		panic!("one read confirmation in an idle bracket: {census} {groups:?}");
	};
	assert!(
		group.waiting && group.core.is_some() && group.node == Some(leader),
		"{group:?}"
	);
	let mut targets: Vec<u32> = group.voters.iter().map(|voter| voter.target).collect();
	targets.sort_unstable();
	assert_eq!(targets, followers, "{group:?}");
	let now = term().expect("the leader leads");
	for voter in &group.voters {
		assert!(
			!voter.sent.is_empty()
				&& voter.sent.iter().all(|(sent_term, sent_by, _, entries)| {
					*sent_term == now && *sent_by == leader && *entries == 0
				}),
			"{voter:?}"
		);
	}
	tokio::time::sleep(std::time::Duration::from_millis(300)).await;
	assert!(
		witness::unattached_appends() > 0,
		"replication traffic runs outside every read confirmation"
	);

	// (2) A mixed miss, first and retry, faults swapped between them.
	for fault in [
		confirming(refused(), leader, x),
		confirming(delayed(), leader, y),
		confirming(delayed(), leader, x),
		confirming(refused(), leader, y),
	] {
		network.inject(fault);
	}
	let attempts = Mutex::new(Vec::new());
	let sampled = directed_sample(
		&cluster,
		x,
		leader,
		leading(&cluster, leader),
		0,
		tokio::time::Instant::now() + std::time::Duration::from_secs(10),
		|_| tokened_attempt(proposals(x), x, leader, &attempts),
	)
	.await;
	let attempts = attempts.into_inner().unwrap();
	let report = attempts_report(&attempts);
	eprintln!("{report}");
	let why = match sampled {
		Err(why) => why,
		Ok(how) => panic!(
			"two quorum misses fail the sample, but it gave {how:?}: the control missed its \
			 exposure; faults {:?}{report}",
			witness::faults()
		),
	};
	assert!(why.contains("its retry: Indeterminate"), "{why}");
	assert_eq!(attempts.len(), 2, "first and retry: {report}");
	assert_ne!(attempts[0].0, attempts[1].0, "separate tokens");
	for (n, (refused_at, delayed_at)) in [(x, y), (y, x)].into_iter().enumerate() {
		let (bracket, group, census) = joined(&attempts[n]);
		let expected = [(refused_at, "Error"), (delayed_at, "Delay")];
		let exposed = exposure(&bracket);
		for (target, action) in expected {
			assert!(
				exposed
					.iter()
					.any(|(at, fault)| *at == target && fault.contains(action)),
				"attempt {n}: the control missed its exposure: {exposed:?}; all faults {:?}",
				witness::faults()
			);
		}
		assert_eq!(
			bracket.typed,
			Some(Typed::QuorumNotEnough { got: vec![leader] }),
			"attempt {n}: {report}"
		);
		let group = group.unwrap_or_else(|| panic!("attempt {n} attributed ({census}): {report}"));
		let voter = |target: u32| {
			group
				.voters
				.iter()
				.find(|voter| voter.target == target)
				.unwrap_or_else(|| panic!("voter {target}: {group:?}"))
		};
		assert!(
			voter(refused_at)
				.failures
				.iter()
				.any(|failure| failure.contains("Unreachable node")),
			"attempt {n}: {report}"
		);
		assert!(
			voter(delayed_at)
				.failures
				.iter()
				.any(|failure| failure.contains("timeout after")),
			"attempt {n}: {report}"
		);
		assert!(
			voter(delayed_at)
				.sent
				.iter()
				.all(|(sent_term, ..)| *sent_term == now),
			"attempt {n}: {report}"
		);
	}
	assert!(report.matches("attributed").count() == 2, "{report}");

	// (3) A token naming another destination opens no bracket: UNKNOWN.
	let token = witness::new_attempt(x, y);
	let (_, response) = witness::under(token, proposals(x).test_directed_sample_routed()).await;
	assert!(matches!(response, CutResponse::Cut(_)), "{response:?}");
	assert!(
		matches!(
			witness::join(token, &format!("{response:?}")),
			Join::Unknown(_)
		),
		"an unmatched attempt is not joined"
	);

	// (4) Two attempts whose read confirmations overlap: no ambiguous census is attributed.
	for target in [x, y, x, y] {
		network.inject(confirming(delayed(), leader, target));
	}
	let overlapping = Mutex::new(Vec::new());
	let _ = tokio::join!(
		tokened_attempt(proposals(x), x, leader, &overlapping),
		tokened_attempt(proposals(y), y, leader, &overlapping),
	);
	let overlapping = overlapping.into_inner().unwrap();
	let report = attempts_report(&overlapping);
	eprintln!("{report}");
	let mut ambiguous = 0;
	for attempt in &overlapping {
		let (bracket, group, census) = joined(attempt);
		match (census, group) {
			(1, Some(_)) => {}
			(n, None) if n > 1 => ambiguous += 1,
			other => panic!("census {:?} with {bracket:?}: {report}", other.0),
		}
	}
	assert!(
		ambiguous >= 1,
		"the control missed its exposure: the two brackets did not overlap: {report}"
	);
	assert!(
		report.contains("UNKNOWN: not exactly one multi-voter read confirmation"),
		"{report}"
	);
}
