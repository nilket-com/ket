//! Park only replication, before the actual limited read. The core and the
//! log map must stay available to the new leader throughout the pause.
use super::*;
use openraft::storage::LogFlushed;
use openraft::{CommittedLeaderId, LogId, LogState, OptionalSend, StorageError};
use std::{fmt::Debug, ops::RangeBounds, sync::Mutex};
use tokio::sync::Semaphore;

pub(super) async fn seed_tail(
	log: &mut WendelonLogStore,
	history: &history::History,
	through: u64,
) {
	assert_eq!(history.entries.len(), 65);
	// A previous leader on node 2 never got these retries to a majority.
	log.save_vote(&Vote::new_committed(2, 2)).await.unwrap();
	let retry = history.entries[64].payload.clone();
	log.blocking_append((65..=through).map(move |index| Entry::<Config> {
		log_id: LogId::new(CommittedLeaderId::new(2, 2), index),
		payload: retry.clone(),
	}))
	.await
	.unwrap();
}

#[derive(Default, Debug)]
struct Seen {
	created: Vec<Option<Vote<u32>>>,
	truncated: Vec<(u64, Option<Vote<u32>>)>,
	answers: Vec<Result<usize, String>>,
	exited: usize,
	panics: usize,
}

pub(super) struct Pause {
	seen: Mutex<Seen>,
	release: Semaphore,
}

impl Pause {
	/// One that parks nothing: for a ring that only wants this fixture's history and its silence
	/// between appends (no heartbeats, so that a lease can run out).
	pub(super) fn open() -> Arc<Self> {
		Arc::new(Self {
			seen: Mutex::default(),
			release: Semaphore::new(64),
		})
	}
}

/// Node 2 stands once, and its vote requests are lost: it saves a vote of its own that nobody
/// hears of. Returns that vote. The requests stay lost until `hear`.
pub(super) async fn stand(ring: &Ring) -> Vote<u32> {
	for i in FOLLOWERS {
		ring.peers[i].lock().unwrap().deaf_to_votes = true;
	}
	let node = ring.leader();
	let before = node.metrics().borrow().vote;
	let stood = Vote::new(before.leader_id.term + 1, 2);
	node.trigger().elect().await.unwrap();
	ring.wait(|| node.metrics().borrow().vote == stood).await;
	let mut store = ring.voters[1].log.clone();
	assert_eq!(
		store.read_vote().await.unwrap(),
		Some(stood),
		"premise: node 2 has saved a vote of its own that is not committed"
	);
	stood
}

/// Vote requests arrive again.
pub(super) fn hear(ring: &Ring) {
	for i in FOLLOWERS {
		ring.peers[i].lock().unwrap().deaf_to_votes = false;
	}
}

/// The ring goes on: under whoever comes to lead, a write is applied by all three.
pub(super) async fn goes_on(ring: &Ring) -> LogId<u32> {
	let at = || -> Vec<(Vote<u32>, Option<u32>)> {
		ring.voters[..3]
			.iter()
			.map(|v| {
				let metrics = v.raft.metrics();
				let m = metrics.borrow();
				(m.vote, m.current_leader)
			})
			.collect()
	};
	let applied = |id: LogId<u32>| {
		ring.voters[..3]
			.iter()
			.all(|v| v.raft.metrics().borrow().last_applied == Some(id))
	};
	tokio::time::timeout(WATCHDOG, async {
		loop {
			let now = at();
			match now[0].1 {
				// Only while node 1 knows no leader: an election on a sitting leader unseats it.
				None => {
					let _ = ring.voters[0].raft.trigger().elect().await;
				}
				Some(leader) => {
					let raft = &ring.voters[leader as usize - 1].raft;
					let write = raft.client_write(ring.next.clone());
					if let Ok(Ok(reply)) = tokio::time::timeout(Duration::from_secs(5), write).await
						&& tokio::time::timeout(Duration::from_secs(5), async {
							while !applied(reply.log_id) {
								tokio::time::sleep(Duration::from_millis(5)).await;
							}
						})
						.await
						.is_ok()
					{
						break reply.log_id;
					}
				}
			}
			tokio::time::sleep(Duration::from_millis(250)).await;
		}
	})
	.await
	.unwrap_or_else(|_| {
		panic!(
			"no write applied by all three: {:?}, peers {:?}",
			at(),
			ring.peers
		)
	})
}

pub(super) struct Store(pub(super) WendelonLogStore, pub(super) Arc<Pause>);
pub(super) struct Reader {
	inner: <WendelonLogStore as RaftLogStorage<Config>>::LogReader,
	vote: Option<Vote<u32>>,
	pause: Arc<Pause>,
	parked: bool,
}

type Stored<T> = Result<T, StorageError<u32>>;

impl RaftLogReader<Config> for Store {
	async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
		&mut self,
		range: RB,
	) -> Stored<Vec<Entry<Config>>> {
		self.0.try_get_log_entries(range).await
	}
}

impl RaftLogStorage<Config> for Store {
	type LogReader = Reader;
	async fn get_log_state(&mut self) -> Stored<LogState<Config>> {
		self.0.get_log_state().await
	}
	async fn get_log_reader(&mut self) -> Reader {
		Reader {
			vote: self.0.read_vote().await.unwrap(),
			inner: self.0.get_log_reader().await,
			pause: self.1.clone(),
			parked: false,
		}
	}
	async fn save_vote(&mut self, vote: &Vote<u32>) -> Stored<()> {
		self.0.save_vote(vote).await
	}
	async fn read_vote(&mut self) -> Stored<Option<Vote<u32>>> {
		self.0.read_vote().await
	}
	async fn save_committed(&mut self, id: Option<LogId<u32>>) -> Stored<()> {
		self.0.save_committed(id).await
	}
	async fn read_committed(&mut self) -> Stored<Option<LogId<u32>>> {
		self.0.read_committed().await
	}
	async fn append<I>(&mut self, entries: I, callback: LogFlushed<Config>) -> Stored<()>
	where
		I: IntoIterator<Item = Entry<Config>> + OptionalSend,
		I::IntoIter: OptionalSend,
	{
		self.0.append(entries, callback).await
	}
	async fn truncate(&mut self, id: LogId<u32>) -> Stored<()> {
		let vote = self.0.read_vote().await?;
		self.1.seen.lock().unwrap().truncated.push((id.index, vote));
		self.0.truncate(id).await
	}
	async fn purge(&mut self, id: LogId<u32>) -> Stored<()> {
		self.0.purge(id).await
	}
}

impl RaftLogReader<Config> for Reader {
	async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
		&mut self,
		range: RB,
	) -> Stored<Vec<Entry<Config>>> {
		self.inner.try_get_log_entries(range).await
	}
	async fn limited_get_log_entries(
		&mut self,
		start: u64,
		end: u64,
	) -> Stored<Vec<Entry<Config>>> {
		if self.parked || (start, end) != (128, 258) {
			return self.inner.limited_get_log_entries(start, end).await;
		}
		self.parked = true;
		self.pause.seen.lock().unwrap().created.push(self.vote);
		self.pause.release.acquire().await.unwrap().forget();
		let result = self.inner.limited_get_log_entries(start, end).await;
		let answer = result.as_ref().map(Vec::len).map_err(ToString::to_string);
		eprintln!(
			"old reader {:?} on {start}..{end} after truncation returned {answer:?}",
			self.vote
		);
		self.pause.seen.lock().unwrap().answers.push(answer);
		result
	}
}

impl Drop for Reader {
	fn drop(&mut self) {
		if self.parked {
			let mut seen = self.pause.seen.lock().unwrap();
			seen.exited += 1;
			seen.panics += usize::from(std::thread::panicking());
		}
	}
}

/// With `candidacy`, node 2 stands again after the cut and before its old reads go on (ADR 0190,
/// owed). Its saved vote is then an uncommitted one of its own, above the new leader's: only the
/// latest committed vote that the store has kept says that the old streams are over.
async fn replace_tail(refill: bool, candidacy: bool) {
	let pause = Arc::new(Pause {
		seen: Mutex::default(),
		release: Semaphore::new(0),
	});
	let ring = Ring::start_with(
		history::build(64, false),
		ConsensusTiming::from_base_millis(1000).unwrap(),
		false,
		Some(pause.clone()),
	)
	.await;
	let old = Vote::<u32>::new_committed(4, 2);
	let new = Vote::new_committed(5, 1);
	ring.wait(|| {
		pause.seen.lock().unwrap().created.len() == 2
			&& FOLLOWERS
				.iter()
				.all(|&i| ring.voters[i].raft.metrics().borrow().vote == Vote::new(4, 2))
	})
	.await;
	{
		let seen = pause.seen.lock().unwrap();
		assert!(
			seen.created
				.iter()
				.all(|v| v.map(|v| v.leader_id) == Some(old.leader_id)),
			"{seen:?}"
		);
	}
	// Neither short voter got the old blank or any term-2 entry. They
	// form a majority together, even though node 2 has a longer log.
	let current = &ring.voters[0].raft;
	current.trigger().elect().await.unwrap();
	let blank = LogId::new(CommittedLeaderId::new(5, 1), 65);
	ring.wait(|| {
		ring.voters.iter().all(|v| {
			let metrics = v.raft.metrics();
			let m = metrics.borrow();
			m.vote == new && m.last_log_index == Some(65) && m.last_applied == Some(blank)
		})
	})
	.await;
	let mut log = ring.voters[1].log.clone();
	assert_eq!(log.get_log_state().await.unwrap().last_log_id, Some(blank));
	assert_eq!(pause.seen.lock().unwrap().truncated, vec![(65, Some(new))]);
	let write = || async {
		let reply = tokio::time::timeout(WATCHDOG, current.client_write(ring.next.clone()))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(reply.data, terminal(66));
		reply.log_id
	};
	if refill {
		for index in 66..=128 {
			assert_eq!(write().await.index, index);
		}
		ring.wait(|| {
			ring.leader()
				.metrics()
				.borrow()
				.last_applied
				.is_some_and(|id| id.index == 128)
		})
		.await;
	}
	if candidacy {
		let stood = stand(&ring).await;
		assert!(stood.leader_id > new.leader_id && !stood.is_committed());
	}
	ring.network.clear_events();
	pause.release.add_permits(2);
	ring.wait(|| pause.seen.lock().unwrap().exited == 2).await;
	// Tokio can contain a task panic in an unwind build. Fail explicitly
	// even if both other voters keep making progress.
	{
		let seen = pause.seen.lock().unwrap();
		eprintln!("refill={refill}, {seen:?}");
		assert_eq!(seen.answers, vec![Ok(1), Ok(1)], "{seen:?}");
		assert_eq!(seen.panics, 0, "{seen:?}");
	}
	let events = ring.network.events();
	eprintln!("transport after releasing the old readers {events:?}");
	assert!(
		!events.iter().any(|e| e.source == Some(fixture::node(2))),
		"{events:?}"
	);
	for i in FOLLOWERS {
		assert_eq!(ring.peers[i].lock().unwrap().higher, vec![(old, new)]);
	}
	if candidacy {
		// Node 2 takes nothing more from a leader below its own vote, and that leader steps down
		// when it hears of it. With the vote requests arriving again the ring finds a leader.
		hear(&ring);
		let id = goes_on(&ring).await;
		assert!(id.index > if refill { 128 } else { 65 }, "{id:?}");
		ring.close().await;
		return;
	}
	let id = write().await;
	assert_eq!(id.index, if refill { 129 } else { 66 });
	ring.wait(|| {
		ring.voters
			.iter()
			.all(|v| v.raft.metrics().borrow().last_applied == Some(id))
	})
	.await;
	ring.close().await;
}

#[tokio::test]
async fn old_read_after_truncation_keeps_the_core_alive() {
	replace_tail(false, false).await;
}

#[tokio::test]
async fn old_read_must_not_send_a_replacement_entry() {
	replace_tail(true, false).await;
}

#[tokio::test]
async fn old_read_after_a_cut_and_another_candidacy_ends_with_the_one_notice() {
	replace_tail(false, true).await;
}

#[tokio::test]
async fn old_read_after_a_cut_a_refill_and_another_candidacy_sends_no_replacement_entry() {
	replace_tail(true, true).await;
}

/// DC-401. Node 4 is a learner with the old leader's tail up to 127 and has no vote, so the two
/// short voters still elect node 1. The old leader's task for it is parked before its read as
/// the others are. Nodes 1 and 3 do not reach it, so it has not heard the new vote when the old
/// task goes on. With `lasting`, node 3 leads afterwards, and its first probe of the learner
/// begins above the old tail.
async fn old_read_for_a_learner(lasting: bool) {
	use std::sync::atomic::Ordering;
	let pause = Arc::new(Pause {
		seen: Mutex::default(),
		release: Semaphore::new(0),
	});
	let ring = Ring::start_as(
		history::build_with_learner(64),
		ConsensusTiming::from_base_millis(1000).unwrap(),
		false,
		Some(pause.clone()),
		true,
	)
	.await;
	let learner = &ring.voters[3];
	let old_tail = CommittedLeaderId::new(2, 2);
	let new = Vote::new_committed(5, 1);
	ring.wait(|| {
		pause.seen.lock().unwrap().created.len() == 3
			&& FOLLOWERS
				.iter()
				.all(|&i| ring.voters[i].raft.metrics().borrow().vote == Vote::new(4, 2))
	})
	.await;
	ring.cut[0].store(true, Ordering::Release);
	ring.cut[2].store(true, Ordering::Release);
	let current = &ring.voters[0].raft;
	current.trigger().elect().await.unwrap();
	let blank = LogId::new(CommittedLeaderId::new(5, 1), 65);
	ring.wait(|| {
		ring.voters[..3].iter().all(|v| {
			let metrics = v.raft.metrics();
			let m = metrics.borrow();
			m.vote == new && m.last_log_index == Some(65) && m.last_applied == Some(blank)
		})
	})
	.await;
	let write = |leader: &WendelonRaft| {
		let leader = leader.clone();
		let next = ring.next.clone();
		async move {
			tokio::time::timeout(WATCHDOG, leader.client_write(next))
				.await
				.unwrap()
				.unwrap()
				.log_id
		}
	};
	// The old read asks for 128..258. With `lasting` it finds 73 entries of the new leader.
	let refilled = if lasting { 200 } else { 128 };
	for index in 66..=refilled {
		assert_eq!(write(current).await.index, index);
	}
	ring.wait(|| {
		ring.leader()
			.metrics()
			.borrow()
			.last_applied
			.is_some_and(|id| id.index == refilled)
	})
	.await;
	{
		let metrics = learner.raft.metrics();
		let m = metrics.borrow();
		assert!(
			m.vote != new && m.last_log_index == Some(127),
			"premise: the learner has the old tail and has not heard the new vote: {:?} {:?}",
			m.vote,
			m.last_log_index
		);
	}
	pause.release.add_permits(3);
	// Either the learner was sent something and has answered, or all three old tasks ended.
	ring.wait(|| {
		ring.peers[3].lock().unwrap().answered >= 1 || pause.seen.lock().unwrap().exited == 3
	})
	.await;
	let ids = |entries: &[Entry<Config>]| entries.iter().map(|e| e.log_id).collect::<Vec<_>>();
	let mut theirs = learner.log.clone();
	let held = ids(&theirs.try_get_log_entries(65..).await.unwrap());
	eprintln!(
		"DC401 learner after the old read: {} entries from 65, last {:?}, old readers {:?}, sent to it {:?}",
		held.len(),
		held.last(),
		pause.seen.lock().unwrap(),
		ring.peers[3].lock().unwrap().ranges
	);
	if !lasting {
		let later = held.iter().find(|id| id.leader_id != old_tail).copied();
		assert_eq!(
			later, None,
			"the learner took an entry of a later leadership above the old leader's 127"
		);
		ring.close().await;
		return;
	}
	// Node 1 goes on to 279. A progress entry made now begins at (280 / 16) * 8 = 136.
	for index in refilled + 1..=279 {
		assert_eq!(write(current).await.index, index);
	}
	let next = &ring.voters[2].raft;
	ring.wait(|| {
		next.metrics()
			.borrow()
			.last_log_index
			.is_some_and(|i| i == 279)
	})
	.await;
	ring.cut[2].store(false, Ordering::Release);
	// The others hold a committed vote; node 3 is elected once their leases have run out.
	tokio::time::timeout(WATCHDOG, async {
		while next.metrics().borrow().current_leader != Some(3) {
			let _ = next.trigger().elect().await;
			tokio::time::sleep(Duration::from_millis(250)).await;
		}
	})
	.await
	.expect("node 3 leads");
	ring.wait(|| {
		let leader = next.metrics();
		let leader = leader.borrow();
		let metrics = learner.raft.metrics();
		let m = metrics.borrow();
		leader.last_log_index.is_some_and(|i| i >= 280)
			&& m.vote == leader.vote
			&& m.last_log_index == leader.last_log_index
	})
	.await;
	eprintln!(
		"DC401 node 3 sent to the learner {:?}",
		ring.peers[3].lock().unwrap().ranges
	);
	let mut ours = ring.voters[2].log.clone();
	let leaders = ids(&ours.try_get_log_entries(65..=127).await.unwrap());
	assert_eq!(leaders.len(), 63, "premise: the leader still has 65..=127");
	let learners = ids(&theirs.try_get_log_entries(65..=127).await.unwrap());
	assert_eq!(
		learners, leaders,
		"the learner follows node 3 and its entries 65..=127 are not the leader's"
	);
	ring.close().await;
}

#[tokio::test]
async fn old_read_must_not_give_a_learner_an_entry_of_a_later_leader() {
	old_read_for_a_learner(false).await;
}

#[tokio::test]
async fn a_learner_that_took_the_old_read_has_the_leaders_log_afterwards() {
	old_read_for_a_learner(true).await;
}
