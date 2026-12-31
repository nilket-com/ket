//! Codex 01a23a4d, 01a23a66: a directed CUT is joined to its own leader handler and, for a
//! quorum miss, to the one read confirmation that handler's barrier created on the serving Raft
//! core, with each voter's attempted vote and actual error. Faults are checked to have been
//! consumed by the intended confirmation. The ambiguous, unmatched and identity-mismatch cases
//! are the witness module's constructed-record controls.
//!
//! A node's Raft network dials through `TransportProviderFactory`, which caches one session per
//! peer, so a read confirmation opens a stream on the cached session rather than dialing: its
//! faults are on `OpenBi`, matched only inside a read confirmation's per-voter span.

use super::time_advance::{directed_sample, leading, witnessed_attempt};
use super::*;
use crate::consensus::read_confirmation_witness::{
	self as witness, Attempt, Attempts, Attribution, ClientOutcome, Join, Typed,
};
use crate::network::decision_proposals::{CLOCK_PROBE_TIMEOUT, CutResponse};
use crate::node::test_time::TestTime;
use crate::simulator::network::{
	InjectedSimulatedTransportFault as Fault, SimulatedTransportFaultAction as Action,
	SimulatedTransportFaultOp as Op,
};
use std::time::Duration;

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

fn delayed(by: Duration) -> Action {
	Action::Delay(by)
}

/// A fault on `leader`'s streams to `target`, consumed only by a read confirmation's voter.
fn confirming(action: Action, leader: u32, target: u32) -> Fault {
	Fault::on(Op::OpenBi, action)
		.from(id(leader))
		.to(id(target))
		.in_read_confirmation()
}

/// The attempt's join, which must have bound its handler.
fn joined(attempt: &Attempt) -> (witness::Bracket, Attribution) {
	let evidence = witness::evidence().expect("the observer's evidence is complete");
	match witness::attribute(&evidence, attempt) {
		Join::Joined {
			bracket,
			attribution,
		} => (bracket, attribution),
		other => panic!(
			"not joined: {other:?}{}",
			witness::account(&Ok(evidence), attempt)
		),
	}
}

fn attributed(attempt: &Attempt, report: &str) -> witness::Group {
	match joined(attempt).1 {
		Attribution::Attributed { group, .. } => group,
		other => panic!(
			"attempt {} not attributed: {other:?}{report}",
			attempt.ordinal
		),
	}
}

/// DC-387: ends the nodes' clock probes. A follower that was silent toward the leader for a while
/// sends it a cut of its own (ADR 0700), and such a cut inside an attempt's bracket makes the
/// attempt's confirmation ambiguous and takes the faults meant for it. A pass asked for after the
/// ticker's end and completed is the last that can start a probe, and a probe is bounded.
async fn without_clock_probes(time: &TestTime) {
	let by = tokio::time::Instant::now() + BOUND;
	for node in NODES {
		let probe = time.wakes(node).probe.clone();
		probe.suppress_ticker_for_test(true);
		let last = probe.request();
		probe.completed(last, by).await.expect("the last pass ends");
	}
	tokio::time::sleep(CLOCK_PROBE_TIMEOUT).await;
}

/// An ordinary cut, asked again until it is one. A loaded leader can miss its majority in one
/// round; that is a right answer and not what this test is about.
async fn until_cut(
	ask: impl AsyncFn(&Attempts) -> (Option<u32>, CutResponse),
) -> (Attempts, Option<u32>, CutResponse) {
	let by = tokio::time::Instant::now() + BOUND;
	loop {
		let attempts = Attempts::default();
		let (to, response) = ask(&attempts).await;
		let missed = matches!(response, CutResponse::Indeterminate(_));
		if !missed || tokio::time::Instant::now() > by {
			return (attempts, to, response);
		}
	}
}

/// (1) An ordinary directed CUT is joined to its own handler: typed Granted, decoded as the
/// handler's reply, one read confirmation on the serving core whose voters are the followers.
/// A successful majority can return before the other voter's task is polled, so only the votes
/// that were attempted are checked: each is the leader's vote with no entries. Replication
/// traffic stays outside every confirmation.
/// (2) A deliberately mixed two-voter miss through `directed_sample` itself: first and retry are
/// joined separately, each attributed to exactly one confirmation, one voter refused at its
/// stream (Unreachable) and the other delayed past the bound (Timeout) under the same event
/// message, the faults swapped between the attempts and each consumed by that attempt's own
/// confirmation. (3) A retry cancelled at the deadline keeps its ordinal and is UNKNOWN, while
/// the first stays attributed. (4) A token naming another destination is not joined.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_directed_cut_is_joined_to_its_own_read_confirmation() {
	// Codex 01a23a78: the observer claims the global subscriber, so this runs in its own child.
	let test = concat!(
		module_path!(),
		"::a_directed_cut_is_joined_to_its_own_read_confirmation"
	)
	.trim_start_matches("wendelon::");
	if !witness::isolated(test).await {
		return;
	}
	witness::install().expect("the observer installs before the cluster");
	let time = TestTime::new();
	let (cluster, _, _descriptor) = ready_with(Cluster::start_with(|_, cfg| {
		cfg.test_time = Some(time.clone());
		None
	}))
	.await;
	without_clock_probes(&time).await;
	let leader = cluster.leader().await;
	let followers: Vec<u32> = NODES.iter().copied().filter(|n| *n != leader).collect();
	let (x, y) = (followers[0], followers[1]);
	let proposals = |node: u32| cluster.node(node).data_server.decision_proposals_for_test();
	let network = cluster.network.clone();
	let now = leading(&cluster, leader)
		.map(|(_, term)| term)
		.expect("the leader leads");
	let leaders_vote = |vote: &witness::AttemptedVote| {
		vote.term == Some(now) && vote.leader == Some(leader) && vote.entries == Some(0)
	};

	// (1) An ordinary success.
	let (attempts, to, response) =
		until_cut(async |attempts| witnessed_attempt(proposals(x), x, leader, 1, attempts).await)
			.await;
	assert_eq!(to, Some(leader));
	assert!(matches!(response, CutResponse::Cut(_)), "{response:?}");
	let first = attempts.lock().unwrap()[0].clone();
	assert_eq!(
		first.client,
		Some(ClientOutcome::Decoded {
			slot: leader,
			response: response.clone()
		})
	);
	let (bracket, attribution) = joined(&first);
	assert!(matches!(attribution, Attribution::NotAQuorumMiss));
	assert!(
		matches!(bracket.typed, Some(Typed::Granted(_))),
		"{bracket:?}"
	);
	assert_eq!(bracket.serving_raft, leader);
	let evidence = witness::evidence().unwrap();
	let groups: Vec<_> = evidence
		.groups
		.values()
		.filter(|group| group.seq > bracket.start_seq && group.seq < bracket.end_seq)
		.collect();
	let [group] = groups.as_slice() else {
		panic!("one read confirmation in an idle bracket: {groups:?}");
	};
	assert!(
		group.waiting && group.node == Some(leader) && group.core.is_some(),
		"{group:?}"
	);
	let mut targets: Vec<u32> = group.voters.iter().map(|voter| voter.target).collect();
	targets.sort_unstable();
	assert_eq!(targets, followers, "{group:?}");
	let votes: Vec<_> = group.voters.iter().flat_map(|v| &v.attempted).collect();
	assert!(
		!votes.is_empty() && votes.iter().all(|vote| leaders_vote(vote)),
		"{group:?}"
	);
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert!(
		witness::unattached_appends() > 0,
		"replication traffic runs outside every read confirmation"
	);

	// (2) A mixed miss, first and retry, faults swapped between them.
	for fault in [
		confirming(refused(), leader, x),
		confirming(delayed(Duration::from_millis(300)), leader, y),
		confirming(delayed(Duration::from_millis(300)), leader, x),
		confirming(refused(), leader, y),
	] {
		network.inject(fault);
	}
	let attempts = Attempts::default();
	let sampled = directed_sample(
		&cluster,
		x,
		leader,
		leading(&cluster, leader),
		0,
		tokio::time::Instant::now() + Duration::from_secs(10),
		|n| witnessed_attempt(proposals(x), x, leader, n, &attempts),
	)
	.await;
	let report = witness::report(&attempts);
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
	let attempts = attempts.into_inner().unwrap();
	assert_eq!(
		attempts.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
		[1, 2],
		"{report}"
	);
	assert_ne!(attempts[0].token, attempts[1].token, "separate tokens");
	for (attempt, (refused_at, delayed_at)) in attempts.iter().zip([(x, y), (y, x)]) {
		let n = attempt.ordinal;
		let (bracket, _) = joined(attempt);
		assert_eq!(
			bracket.typed,
			Some(Typed::QuorumNotEnough { got: vec![leader] }),
			"attempt {n}: {report}"
		);
		let group = attributed(attempt, &report);
		let voter = |target: u32| {
			group
				.voters
				.iter()
				.find(|voter| voter.target == target)
				.unwrap_or_else(|| panic!("voter {target}: {group:?}"))
		};
		for (target, action) in [(refused_at, "Error"), (delayed_at, "Delay")] {
			assert!(
				voter(target)
					.faults
					.iter()
					.any(|fault| fault.contains(action)),
				"attempt {n}: the control missed its exposure at {target}; all faults {:?}{report}",
				witness::faults()
			);
		}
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
		for target in [refused_at, delayed_at] {
			assert!(
				!voter(target).attempted.is_empty()
					&& voter(target).attempted.iter().all(leaders_vote),
				"attempt {n}: {report}"
			);
		}
	}
	assert_eq!(report.matches("attributed:").count(), 2, "{report}");

	// (3) The retry is cancelled at the deadline: the follower's second witnessed stream to the
	// leader is held past it. The first is a two-voter timeout, attributed.
	for target in [x, y] {
		network.inject(confirming(
			delayed(Duration::from_millis(300)),
			leader,
			target,
		));
	}
	network.inject(
		Fault::on(Op::OpenBi, delayed(Duration::from_secs(5)))
			.from(id(x))
			.to(id(leader))
			.in_directed_attempt()
			.after_matches(1),
	);
	let attempts = Attempts::default();
	let sampled = directed_sample(
		&cluster,
		x,
		leader,
		leading(&cluster, leader),
		0,
		tokio::time::Instant::now() + Duration::from_secs(2),
		|n| witnessed_attempt(proposals(x), x, leader, n, &attempts),
	)
	.await;
	let report = witness::report(&attempts);
	eprintln!("{report}");
	let why = sampled.expect_err("a retry past its deadline fails the sample");
	assert!(
		why.contains("its retry passed the deadline"),
		"{why}{report}"
	);
	let attempts = attempts.into_inner().unwrap();
	assert_eq!(attempts.len(), 2, "{report}");
	let group = attributed(&attempts[0], &report);
	assert!(
		group.voters.iter().all(|voter| voter
			.failures
			.iter()
			.any(|failure| failure.contains("timeout after"))),
		"{report}"
	);
	assert!(
		!attempts[1].finished && attempts[1].ordinal == 2,
		"{report}"
	);
	assert!(
		report.contains("READ-CONFIRMATION retry") && report.contains("attempt 2 was cancelled"),
		"{report}"
	);

	// (4) A token naming another destination: routed elsewhere, no handler bracket, UNKNOWN.
	let (attempts, to, response) = until_cut(async |attempts| {
		let from = proposals(x);
		witness::attempt(attempts, 1, x, y, from.test_directed_sample_routed()).await
	})
	.await;
	assert_eq!(to, Some(leader));
	assert!(matches!(response, CutResponse::Cut(_)), "{response:?}");
	let report = witness::report(&attempts);
	assert!(
		report.contains(&format!(
			"UNKNOWN: routed to slot {leader}, not the token's destination {y}"
		)),
		"{report}"
	);
	let token = attempts.lock().unwrap()[0].token;
	assert!(
		witness::evidence()
			.unwrap()
			.brackets
			.iter()
			.all(|bracket| bracket.token != token),
		"no handler bracketed it"
	);
}
