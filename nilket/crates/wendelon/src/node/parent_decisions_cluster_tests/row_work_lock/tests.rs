//! Wendelon ADR 0149: a lease apply on the same store does not wait for a dense write's row
//! work. Each control holds one 4,096-row write at a row-work site and proposes one lease batch
//! meanwhile; the store numbers its apply on the control's sequence.

use super::*;
use crate::consensus::decisions::{ParentRecord, ParentStatus, RefusalCause};
use crate::network::data_server::row_work_pause::{self, Event, PauseHandle, Sequence, Site};
use std::sync::Arc;

const ROWS: usize = 4_096;

/// How long the held row work leaves the observed apply to complete before it is released.
/// Only when to release, never what is credited; well inside the grant's 6,000 ms TTL, so the
/// renewal applied after a release still renews the same generation.
const APPLY_WINDOW: Duration = Duration::from_millis(2_000);

async fn until(what: &str, done: impl Fn() -> bool) {
	tokio::time::timeout(BOUND, async {
		while !done() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.unwrap_or_else(|_| panic!("control setup: {what}"));
}

fn at(sequence: &Sequence, matches: impl Fn(&Event) -> bool) -> Option<u64> {
	sequence.first(matches)
}

fn attempt(event: &Event) -> bool {
	matches!(event, Event::Attempt(_))
}

fn acquired(event: &Event) -> bool {
	matches!(event, Event::Acquired(_))
}

fn applied(event: &Event) -> bool {
	matches!(event, Event::Applied(_))
}

fn released(event: &Event) -> bool {
	matches!(event, Event::Released)
}

/// One proposal of a real one-voter grant, on its own task.
fn grant(node: &WendelonNode) -> tokio::task::JoinHandle<usize> {
	let (server, ring, clock) = (
		node.data_server.clone(),
		node.ring.clone(),
		node.clock.clone(),
	);
	tokio::spawn(async move { server.refresh_leases_once(&ring, &*clock, 6_000).await })
}

/// A one-voter store, renewal stopped, a live grant, and one write
/// of 4,096 rows on its own task, held where its row work at `site` begins.
struct Held {
	node: WendelonNode,
	key: ParentKey,
	meta: TableWriteRequestMeta,
	/// The stall trace's position before the write was submitted.
	watermark: u64,
	/// The grant live when the write started, read before the pause was armed: nothing reads
	/// applied state while the row work may hold it.
	granted: crate::schema::LeaseDescriptor,
	generation: u64,
	sequence: Arc<Sequence>,
	pause: PauseHandle,
	write: tokio::task::JoinHandle<TableWriteResponseMeta>,
	/// Last: the store's directory outlives the store.
	_dir: crate::test_support::TestDir,
}

/// `retry_reserve_gap`: the write retries only the traced Reserve refusal its own grant gap
/// caused, as every other control of this store does; without it, one attempt.
async fn held(site: Site, retry_reserve_gap: bool) -> Held {
	let (dir, node, descriptor) = store().await;
	stop_test_task(&node.handles.lease_manager).await;
	manual_grant(&node).await;
	let (granted, generation, floor) = applied_test_lease(&node).await;
	wait_for_lease_clock(&node, floor + 1).await;
	let mut meta = write_meta(&descriptor, ROWS, uuid_v7());
	meta.deadline_remaining_millis = u64::try_from(BOUND.as_millis()).unwrap();
	let key = key_of(&descriptor, &meta);
	let batch = lineitem_rows(&descriptor, 20_000_000, ROWS);
	let watermark = node
		.data_server
		.write_stall_trace()
		.expect("the verifier store enables tracing")
		.snapshot()
		.recorded;
	let sequence = Sequence::new();
	let pause = row_work_pause::arm(site, node.local_node.id, key, sequence.clone());
	let server = node.data_server.clone();
	let write = tokio::spawn(async move {
		if retry_reserve_gap {
			write_after_reserve_gap(&server, key, meta, batch).await
		} else {
			server.table_write_for_test(meta, batch).await.unwrap().0
		}
	});
	until("the row work was never held", || pause.announced()).await;
	eprintln!("ADR 0149 held {site:?}: key={key:?} generation={generation}");
	Held {
		node,
		key,
		meta,
		watermark,
		granted,
		generation,
		sequence,
		pause,
		write,
		_dir: dir,
	}
}

/// While the row work at `site` is held, a same-generation renewal reaches the store's state
/// write guard. It must take the guard and answer before the row work is released; the write
/// then commits.
async fn renewal_applies_while_row_work_is_held(site: Site) {
	let held = held(site, true).await;
	let (node, sequence) = (&held.node, &held.sequence);
	let observation = node
		.state_machine
		.observe_next_lease_apply_for_test(held.granted.range_start, sequence.clone());
	let renewal = grant(node);
	until("the renewal never reached the state write guard", || {
		at(sequence, attempt).is_some()
	})
	.await;
	let answered = tokio::time::timeout(APPLY_WINDOW, async {
		while at(sequence, applied).is_none() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.is_ok();
	// Not answered: the apply reached the guard and has not taken it. Probe the guard between
	// attempt and release.
	let waited = !answered;
	if waited {
		let before = at(sequence, acquired);
		let free = node.state_machine.state_write_free_for_test();
		let after = at(sequence, acquired);
		assert!(
			before.is_none() && after.is_none(),
			"control setup: the apply took the guard during the probe: {:?}",
			sequence.events()
		);
		assert!(
			!free,
			"control setup: nothing held the state guard while the apply waited: {:?}",
			sequence.events()
		);
	}
	held.pause.release();
	assert_eq!(
		renewal.await.unwrap(),
		1,
		"control setup: the renewal applied"
	);
	let events = sequence.events();
	eprintln!("ADR 0149 {site:?} sequence {events:?}");
	let event = |name: &str, matches: fn(&Event) -> bool| {
		at(sequence, matches)
			.unwrap_or_else(|| panic!("control setup: no {name} event: {events:?}"))
	};
	let (attempted, took, answered_at, freed) = (
		event("attempt", attempt),
		event("acquired", acquired),
		event("applied", applied),
		event("release", released),
	);
	let observed: Vec<_> = events
		.iter()
		.filter(|(_, event)| attempt(event) || acquired(event) || applied(event))
		.map(|(_, event)| event.lease_index())
		.collect();
	assert!(
		observed.len() == 3 && observed.windows(2).all(|pair| pair[0] == pair[1]),
		"control setup: one observed lease entry: {events:?}"
	);
	let (lease, generation, _) = applied_test_lease(node).await;
	assert_eq!(
		generation, held.generation,
		"control setup: a same-generation renewal"
	);
	assert_eq!(
		observation.grants.lock().unwrap().as_slice(),
		[lease],
		"control setup: the observed entry is the renewal"
	);
	assert_committed(&held.write.await.unwrap(), "the held write");
	let Held { node, _dir, .. } = held;
	close(node).await;
	if waited {
		assert!(
			attempted < freed && freed < took,
			"control setup: attempt, release, acquired out of order: {events:?}"
		);
		panic!(
			"ADR 0149 row work held the state guard: the lease apply waited from before release until after it"
		);
	}
	assert!(
		attempted < took && took < answered_at && answered_at < freed,
		"attempt, acquired, applied, release: {events:?}"
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_applies_while_a_child_hashes_its_rows() {
	renewal_applies_while_row_work_is_held(Site::ChildAdmission).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_applies_while_a_claim_hashes_its_rows() {
	renewal_applies_while_row_work_is_held(Site::ClaimConstruction).await;
}

async fn parent(node: &WendelonNode, key: ParentKey) -> Option<ParentRecord> {
	node.state_machine
		.read_state(move |state| {
			state
				.decisions
				.as_ref()
				.unwrap()
				.bodies()
				.values()
				.find(|record| record.claim.key == key)
				.cloned()
		})
		.await
}

/// While the row work at `site` is held, the grant lapses and a regrant past it opens a new
/// generation, closing the lineage the write selected. The regrant applies before release;
/// the checks after the row work stop the write.
async fn a_lineage_closed_during_row_work_stops_the_write(
	site: Site,
) -> (Held, TableWriteResponseMeta) {
	let mut held = held(site, false).await;
	let (node, sequence) = (&held.node, &held.sequence);
	wait_for_lease_clock(node, held.granted.lease_expiry.physical_ms + 1).await;
	let observation = node
		.state_machine
		.observe_next_lease_apply_for_test(held.granted.range_start, sequence.clone());
	let regrant = grant(node);
	until(
		"the regrant never applied while the row work was held",
		|| at(sequence, applied).is_some(),
	)
	.await;
	// Every wait while the row work is held is bounded, so a failure still releases it.
	let granted = tokio::time::timeout(BOUND, regrant)
		.await
		.expect("control setup: the regrant answered")
		.unwrap();
	assert_eq!(granted, 1, "control setup: the regrant applied");
	let (lease, generation, _) = tokio::time::timeout(BOUND, applied_test_lease(node))
		.await
		.expect("control setup: applied state was readable while the row work was held");
	assert!(
		generation > held.generation,
		"control setup: the regrant opened a new generation"
	);
	assert_eq!(
		observation.grants.lock().unwrap().as_slice(),
		[lease],
		"control setup: the observed entry is the regrant"
	);
	held.pause.release();
	let events = sequence.events();
	eprintln!("ADR 0149 {site:?} closed: sequence {events:?}");
	assert!(
		at(sequence, applied) < at(sequence, released),
		"the regrant applied before release: {events:?}"
	);
	let reply = (&mut held.write).await.unwrap();
	(held, reply)
}

/// A: the holder's lineage closes while its child hashes. The write is refused: its parent's
/// recorded status is a refusal for the closed lineage, decided by an entry after the regrant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_whose_lineage_closes_while_it_hashes_is_refused() {
	let (held, reply) =
		a_lineage_closed_during_row_work_stops_the_write(Site::ChildAdmission).await;
	let regrant = held
		.sequence
		.events()
		.into_iter()
		.find(|(_, event)| applied(event))
		.and_then(|(_, event)| event.lease_index())
		.expect("the regrant's applied index");
	let record = parent(&held.node, held.key)
		.await
		.expect("the write's reservation is recorded");
	eprintln!(
		"ADR 0149 ChildAdmission closed: reply {:?}, reservation {}, regrant index {regrant}, parent status {:?}",
		reply.write.status, record.rsv, record.status
	);
	assert_eq!(record.claim.key, held.key);
	assert!(
		record.rsv < regrant,
		"reserved before the regrant: {record:?}"
	);
	let ParentStatus::Refused { cause, dec } = record.status else {
		panic!("a terminal refusal, not {:?}", record.status);
	};
	assert_eq!(cause, RefusalCause::LineageClosed, "{record:?}");
	assert!(
		dec > regrant,
		"decided after the regrant at {regrant}: {record:?}"
	);
	assert_eq!(reply.write.status, WriteStatus::WRITE_REFUSED, "{reply:?}");
	let Held { node, _dir, .. } = held;
	close(node).await;
}

/// B: a selected child's lineage closes while the claim hashes, before its Reserve. Reserve
/// apply refuses the claim; the recorded cause is the closed lineage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_whose_lineage_closes_while_it_hashes_is_refused_at_reserve() {
	let (held, reply) =
		a_lineage_closed_during_row_work_stops_the_write(Site::ClaimConstruction).await;
	let trace = held.node.data_server.write_stall_trace().unwrap();
	let stalled = answered_stall(&trace.snapshot(), held.watermark, held.meta, reply);
	eprintln!(
		"ADR 0149 ClaimConstruction closed: {stalled:?}, parent {:?}",
		parent(&held.node, held.key).await
	);
	assert!(is_reserve_lineage_closed(stalled), "{stalled:?}");
	let Held { node, _dir, .. } = held;
	close(node).await;
}
