//! A test can arm one network factory. Clients already created by that factory share
//! the same weak handle. An outstanding RPC holds no strong reference to the recording across its await.
use super::*;
use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock, Weak};
use tokio::time::Instant;

#[derive(Clone, Default)]
pub(crate) struct VoteObserver(Arc<OnceLock<Weak<Mutex<Votes>>>>);

pub(crate) type Recording = Arc<Mutex<Votes>>;

impl VoteObserver {
	pub(crate) fn arm(&self) -> Recording {
		let recording = Arc::new(Mutex::new(Votes::default()));
		assert!(
			self.0.set(Arc::downgrade(&recording)).is_ok(),
			"factory already armed"
		);
		recording
	}

	pub(super) fn begin(
		&self,
		serving: u32,
		target: u32,
		request: &VoteRequest<u32>,
	) -> Option<Attempt> {
		let recording = self.0.get()?.upgrade()?;
		let mut votes = recording.lock().unwrap_or_else(|e| e.into_inner());
		let seq = votes.next;
		votes.next += 1;
		if votes.attempts.len() == 128 {
			votes.attempts.pop_front();
			votes.dropped += 1;
		}
		votes.attempts.push_back(VoteCall {
			seq,
			serving,
			target,
			start: Instant::now(),
			request: request.clone(),
			returned: None,
		});
		drop(votes);
		Some(Attempt {
			recording: Arc::downgrade(&recording),
			seq,
		})
	}
}

#[derive(Default)]
pub(crate) struct Votes {
	next: u64,
	dropped: usize,
	returns_after_eviction: usize,
	pub(crate) attempts: VecDeque<VoteCall>,
}

#[derive(Clone, Debug)]
pub(crate) struct VoteCall {
	pub(crate) seq: u64,
	pub(crate) serving: u32,
	pub(crate) target: u32,
	start: Instant,
	pub(crate) request: VoteRequest<u32>,
	pub(crate) returned: Option<(Instant, Result<VoteResponse<u32>, String>)>,
}

pub(super) struct Attempt {
	recording: Weak<Mutex<Votes>>,
	seq: u64,
}

impl Attempt {
	pub(super) fn finish(
		self,
		result: &Result<VoteResponse<u32>, RPCError<u32, BasicNode, RaftError<u32>>>,
	) {
		let end = Instant::now();
		let Some(recording) = self.recording.upgrade() else {
			return;
		};
		let mut votes = recording.lock().unwrap_or_else(|e| e.into_inner());
		let Some(call) = votes.attempts.iter_mut().find(|c| c.seq == self.seq) else {
			votes.returns_after_eviction += 1;
			return;
		};
		let outcome = match result {
			Ok(resp) => Ok(resp.clone()),
			Err(RPCError::Unreachable(e)) => Err(format!(
				"unreachable {e}; transport, decode or receiver admission failure: not separated"
			)),
			Err(RPCError::RemoteError(e)) => Err(format!("remote Raft error {e}")),
			Err(e) => Err(format!("RPC error {e}")),
		};
		call.returned = Some((end, outcome));
	}
}

impl Votes {
	pub(crate) fn next_sequence(&self) -> u64 {
		self.next
	}
	pub(crate) fn incomplete(&self) -> bool {
		self.dropped != 0 || self.returns_after_eviction != 0
	}

	pub(crate) fn report(&self, start: Instant) -> String {
		use std::fmt::Write;
		let mut out = format!(
			"outgoing votes (routed calls on this factory only): {} retained, {} dropped, {} returns after eviction\n",
			self.attempts.len(),
			self.dropped,
			self.returns_after_eviction
		);
		for call in &self.attempts {
			let _ = write!(
				out,
				"  #{} +{:?} instance {} -> {} {:?}: ",
				call.seq,
				call.start.duration_since(start),
				call.serving,
				call.target,
				call.request
			);
			if let Some((time, outcome)) = &call.returned {
				let outcome = match outcome {
					Ok(resp) if resp.vote_granted => format!("wire grant {resp:?}"),
					Ok(resp) => format!(
						"not granted {resp:?}; receiver log greater={}; reason not determined",
						resp.last_log_id > call.request.last_log_id
					),
					Err(error) => error.clone(),
				};
				let _ = writeln!(
					out,
					"return #{} +{:?} {outcome}",
					call.seq,
					time.duration_since(start)
				);
			} else {
				out.push_str("completion unobserved\n");
			}
		}
		out
	}
}

#[test]
fn replacement_vote_witness_reports_ambiguous_refusals_delayed_grants_and_missing_returns() {
	use openraft::{CommittedLeaderId, LogId, Vote};
	let factory = VoteObserver::default();
	let other = VoteObserver::default();
	let origin = Instant::now();
	let recording = factory.arm();
	let independent = other.arm();
	let log = |i| Some(LogId::new(CommittedLeaderId::new(1, 41), i));
	let req = VoteRequest::new(Vote::new(2, 43), log(10));
	let refusal = VoteResponse {
		vote: Vote::new_committed(1, 41),
		last_log_id: log(11),
		vote_granted: false,
	};
	// An active lease and an expired lease with a behind log produce this identical wire reply.
	for _ in 0..2 {
		factory
			.begin(43, 41, &req)
			.unwrap()
			.finish(&Ok(refusal.clone()));
	}
	let delayed = factory.begin(43, 42, &req).unwrap();
	let later = VoteRequest::new(Vote::new(3, 43), log(12));
	let _unreturned = factory.begin(43, 42, &later).unwrap();
	delayed.finish(&Ok(VoteResponse {
		vote: req.vote,
		last_log_id: req.last_log_id,
		vote_granted: true,
	}));
	let report = recording.lock().unwrap().report(origin);
	let ambiguous: Vec<_> = report
		.lines()
		.filter_map(|l| l.split_once("not granted ").map(|(_, s)| s))
		.collect();
	assert_eq!(ambiguous.len(), 2);
	assert_eq!(ambiguous[0], ambiguous[1]);
	assert!(ambiguous[0].contains("receiver log greater=true; reason not determined"));
	assert!(
		report
			.lines()
			.any(|l| l.contains("#2 ") && l.contains("return #2 ") && l.contains("wire grant"))
	);
	assert!(
		report
			.lines()
			.any(|l| l.contains("#3 ") && l.contains("completion unobserved"))
	);
	assert!(!report.contains("elected"));
	assert!(independent.lock().unwrap().attempts.is_empty());
	// A late completion after eviction cannot attach to another attempt.
	let evicted = factory.begin(43, 41, &req).unwrap();
	for _ in 0..128 {
		factory.begin(43, 42, &req).unwrap();
	}
	evicted.finish(&Ok(refusal));
	let votes = recording.lock().unwrap();
	assert_eq!(votes.attempts.len(), 128);
	assert_eq!(votes.dropped, 5);
	assert_eq!(votes.returns_after_eviction, 1);
	assert!(votes.attempts.iter().all(|c| c.returned.is_none()));
	drop(votes);
	let pending = factory.begin(43, 41, &req).unwrap();
	let weak = Arc::downgrade(&recording);
	drop(recording);
	assert!(
		weak.upgrade().is_none(),
		"a pending RPC must not own the recording"
	);
	assert!(factory.begin(43, 42, &later).is_none());
	pending.finish(&Ok(VoteResponse {
		vote: req.vote,
		last_log_id: req.last_log_id,
		vote_granted: true,
	}));
}

impl VoteCall {
	pub(crate) fn has_return(&self) -> bool {
		self.returned.is_some()
	}
}
