//! Wendelon ADR 0157: a fresh write orders above every commit reserved before its lookup.
//!
//! Every client HLC is the cluster's wall clock, as `wendelon-client` sends by default, and no
//! test chains one write's HLC into the next. Where an order is claimed across coordinators, the
//! two recorded claims must name two of them. What is expected is each key's exact value at
//! every node, not an HLC alone.
//!
//! Most controls hold the cluster's wall clock past every lineage's floor: no coordinator's
//! physical time then passes another's by itself, so what one node stamped ahead of that clock
//! stays ahead until something carries it to the next coordinator.

use super::ctas::{
	ROWS, SECRET, begin_chunks_in, chunk_meta_at, chunk_through, ctas_command, decided,
	pause_ctas_maintenance, publish_as_owner, read_multiset_everywhere, target,
};
use super::delete_update_across_generations::{restart_every_member, shut_down};
use super::multi_row_delete::{assert_delete_committed, delete_meta_of, identity_of};
use super::snapshot_catch_up::prepare;
use super::*;
use crate::consensus::decisions::reserve_witness::{self, AppliedRefusal};
use crate::consensus::decisions::{
	DECISION_COMMIT_HLC_LEAD_MS, DecisionRefusal, DecisionResult, Operation, delete_row_position,
};
use crate::consensus::monitor::PhysicalClock;
use crate::network::child_writes::PauseStage;
use crate::node::test_time::{TestTime, WallHold};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// How far ahead of the held clock a coordinator is put: inside the admission bound, so its
/// claims are admitted, and above anything another coordinator stamps by itself.
const AHEAD_MS: u64 = DECISION_COMMIT_HLC_LEAD_MS - 100;

fn at(physical_ms: u64) -> HybridTimestamp {
	HybridTimestamp {
		physical_ms,
		logical: 0,
		node_id: 0,
	}
}

/// A committed mutation: what it was stamped with, the node whose claim that was, and its
/// request for a replay.
struct Stamped<Meta> {
	hlc: HybridTimestamp,
	coordinator: u32,
	dec: u64,
	meta: Meta,
}

struct Fixture {
	cluster: Cluster,
	descriptor: TableSchemaDescriptor,
	time: TestTime,
}

impl Fixture {
	async fn start() -> Self {
		let time = TestTime::new();
		let (cluster, _, descriptor) = ready_with({
			let time = time.clone();
			Cluster::start_with(move |_, cfg| {
				cfg.test_time = Some(time.clone());
				None
			})
		})
		.await;
		Self {
			cluster,
			descriptor,
			time,
		}
	}

	/// The lineage holder of `position`, as the leader applied it.
	async fn holder_at(&self, position: u64) -> u32 {
		holder_at(&self.cluster, position).await
	}

	fn position(&self, id: i64) -> u64 {
		let node = self.cluster.nodes[0].local_node.id;
		let row = identity_of(&self.cluster, node, &self.descriptor, id);
		delete_row_position(TenantId::ZERO, &self.descriptor, row).expect("an identity-placed row")
	}

	/// Rows of the first 200 ids by the holder of their range, at most `each` per holder; at
	/// least two holders have one.
	async fn rows_by_holder(&self, each: usize) -> BTreeMap<u32, Vec<i64>> {
		let mut rows: BTreeMap<u32, Vec<i64>> = BTreeMap::new();
		for id in 1..=200 {
			let held = rows
				.entry(self.holder_at(self.position(id)).await)
				.or_default();
			if held.len() < each {
				held.push(id);
			}
		}
		assert!(rows.len() >= 2, "rows held by two nodes: {rows:?}");
		rows
	}

	/// The record's coordinator for `key`.
	async fn coordinator_of(&self, key: ParentKey) -> u32 {
		let claim = record_of(&self.cluster, key).await.expect("recorded").claim;
		claim.children[usize::from(claim.coordinator)].holder.node
	}

	/// A committed write of `rows`, entering at the leader.
	async fn write(&self, rows: &[(i64, &str)], what: &str) -> Stamped<TableWriteRequestMeta> {
		let now_ms = self.time.clock.now_ms();
		self.write_issued(now_ms, rows, what).await
	}

	/// [`Self::write`] under an identity issued at `issued_ms`.
	async fn write_issued(
		&self,
		issued_ms: u64,
		rows: &[(i64, &str)],
		what: &str,
	) -> Stamped<TableWriteRequestMeta> {
		let mut meta = write_meta(&self.descriptor, rows.len(), uuid_v7_at(issued_ms));
		meta.client_hlc = at(self.time.clock.now_ms());
		let response = write_through(
			&self.cluster,
			self.cluster.leader().await,
			meta,
			named_rows(&self.descriptor, rows),
		)
		.await;
		assert_committed(&response, what);
		Stamped {
			hlc: response.write.commit_hlc,
			coordinator: self.coordinator_of(key_of(&self.descriptor, &meta)).await,
			dec: response.write.log_index,
			meta,
		}
	}

	/// A committed DELETE of the live rows `ids`, entering at the leader.
	async fn delete(
		&self,
		ids: &[i64],
		what: &str,
	) -> Stamped<crate::schema::TableDeleteRowsRequestMeta> {
		let leader = self.cluster.leader().await;
		let mut keys: Vec<_> = ids
			.iter()
			.map(|id| identity_of(&self.cluster, leader, &self.descriptor, *id))
			.collect();
		keys.sort_unstable();
		let mut meta = delete_meta_of(&self.descriptor, ids.len());
		meta.client_hlc = at(self.time.clock.now_ms());
		let response = delete_through(&self.cluster, leader, meta, keys).await;
		assert_delete_committed(&response, what);
		assert_eq!(counts(&response), [ids.len() as u32, 0, 0], "{what}");
		let key = delete_key(&self.descriptor, &meta);
		Stamped {
			hlc: response.write.commit_hlc,
			coordinator: self.coordinator_of(key).await,
			dec: response.write.log_index,
			meta,
		}
	}

	/// A committed KV PUT, entering at the leader.
	async fn put(&self, key: &[u8], value: &[u8], what: &str) -> Stamped<()> {
		let (mut meta, payload) = kv_write_meta(key, value);
		meta.client_hlc = at(self.time.clock.now_ms());
		let response =
			kv_write_through(&self.cluster, self.cluster.leader().await, meta, payload).await;
		assert_eq!(response.status, WriteStatus::OK, "{what}: {response:?}");
		assert_eq!(
			response.mutation_commit_knowledge(),
			MutationCommitKnowledge::COMMITTED,
			"{what}: {response:?}"
		);
		let recorded = ParentKey {
			tenant: TenantId::ZERO,
			namespace: ParentNamespace::Kv,
			client_uuid: meta.write_id.client_uuid,
			sequence_no: meta.write_id.sequence_no,
		};
		Stamped {
			hlc: response.commit_hlc,
			coordinator: self.coordinator_of(recorded).await,
			dec: response.log_index,
			meta: (),
		}
	}

	/// A KV key whose range `node` holds.
	async fn kv_key_held_by(&self, node: u32) -> Vec<u8> {
		let server = &self.cluster.node(self.cluster.leader().await).data_server;
		for n in 0..500 {
			let key = format!("order-{n}").into_bytes();
			if server.kv_primary_for_test(TenantId::ZERO, &key).await.1 == node {
				return key;
			}
		}
		panic!("node {node} holds none of 500 KV keys");
	}

	/// Every node answers OK with exactly `expected`.
	async fn expect(&self, expected: &Expected, what: &str) {
		for node in NODES {
			let answer = self
				.cluster
				.read_once_validated(node, &self.descriptor)
				.await;
			assert_eq!(&answer, expected, "{what}: at {node}");
		}
	}

	/// Puts `node`'s coordinator clock at `ahead`, as a faster clock or an earlier merge does.
	fn push(&self, node: u32, ahead: HybridTimestamp) {
		self.cluster.node(node).hlc.merge(ahead);
	}

	/// Leadership moved to `next`. A round inside the voters' lease on the old leader is lost, yet
	/// deposes it, so `next` stands again once that lease has run out. The others may not stand
	/// meanwhile: each node draws its election timeout once, so one that drew a shorter one could
	/// win every round. A member whose log is ahead of `next`'s refuses it; the others are then
	/// let stand, for one of them to lead and bring `next` there.
	async fn elect(&self, next: u32) {
		const ROUNDS: u32 = 4;
		let candidate = self.cluster.node(next);
		let instance = candidate.raft.metrics().borrow().id;
		let follows =
			|node: &WendelonNode| node.raft.metrics().borrow().current_leader == Some(instance);
		let lease = Duration::from_millis(candidate.consensus_timing.election_max_millis);
		let deadline = tokio::time::Instant::now() + BOUND;
		loop {
			let barred = setup_leadership::guard_members(&self.cluster, Some(next))
				.await
				.unwrap();
			for _ in 0..ROUNDS {
				if self.cluster.nodes.iter().all(follows) {
					return;
				}
				if !follows(candidate) {
					candidate.raft.trigger().elect().await.unwrap();
				}
				tokio::time::sleep(lease).await;
			}
			drop(barred);
			assert!(
				tokio::time::Instant::now() < deadline,
				"node {next} never led: {:?}",
				setup_leadership::views(&self.cluster)
			);
			tokio::time::sleep(lease * ROUNDS).await;
		}
	}

	/// The lineages' range starts, holders and generations.
	async fn tenures(&self) -> Vec<(u64, u32, u64)> {
		self.cluster
			.node(self.cluster.leader().await)
			.state_machine
			.read_state(|state| {
				let lineages = state.decisions.as_ref().unwrap().lineages();
				lineages
					.iter()
					.map(|(start, lineage)| (*start, lineage.holder.id, lineage.generation))
					.collect()
			})
			.await
	}
}

fn delete_key(
	descriptor: &TableSchemaDescriptor,
	meta: &crate::schema::TableDeleteRowsRequestMeta,
) -> ParentKey {
	ParentKey {
		tenant: TenantId::ZERO,
		namespace: ParentNamespace::Table(descriptor.table_object_id),
		client_uuid: meta.parent_write_id.client_uuid,
		sequence_no: meta.parent_write_id.sequence_no,
	}
}

async fn holder_at(cluster: &Cluster, position: u64) -> u32 {
	cluster
		.node(cluster.leader().await)
		.state_machine
		.read_state(move |state| {
			let lineages = state.decisions.as_ref().unwrap().lineages();
			let (_, lineage) = lineages.range(..=position).next_back().unwrap();
			assert!(position <= lineage.range_end, "every position is leased");
			lineage.holder.id
		})
		.await
}

/// The greatest lineage floor: a clock past it stamps at its own physical time.
async fn greatest_floor(cluster: &Cluster) -> u64 {
	cluster
		.node(cluster.leader().await)
		.state_machine
		.read_state(|state| {
			let lineages = state.decisions.as_ref().unwrap().lineages();
			lineages.values().map(|lineage| lineage.floor_ms).max()
		})
		.await
		.expect("a leased ring")
}

/// Holds the shared clock at a time past every floor; that time.
async fn hold_past_floors<'a>(cluster: &Cluster, time: &'a TestTime) -> (WallHold<'a>, u64) {
	let floor = greatest_floor(cluster).await;
	let held = time.clock.hold();
	held.move_to_at_least(floor + 1);
	let now_ms = time.clock.now_ms();
	(held, now_ms)
}

fn named(id: i64, value: &str) -> (i64, String) {
	(id, value.to_owned())
}

/// The batch's coordinator and the others' rows: one holder's rows first, then every other
/// holder's.
fn led_by_one_holder(rows: &BTreeMap<u32, Vec<i64>>) -> (u32, Vec<i64>) {
	let (first, own) = rows.first_key_value().unwrap();
	let others = rows.iter().skip(1).flat_map(|(_, rows)| rows);
	(*first, own.iter().chain(others).copied().collect())
}

/// What decides the order between the batch's coordinator and the overwrites'.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Clocks {
	/// Nothing is controlled: the cluster's own clocks, just after its lineages began.
	AsTheyRun,
	/// One physical time everywhere: only the logical counter can decide.
	OnePhysicalTime,
	/// The batch's coordinator is ahead of the others by [`AHEAD_MS`].
	FirstAhead,
}

/// A batch spanning holders is committed through the first row's holder; each of its rows is then
/// overwritten on its own, through that row's holder. Each overwrite was sent after the batch
/// was acknowledged, so it must win, whatever the clocks. A replay of the batch then answers its
/// own record and changes nothing.
async fn overwrites_of_a_batch_win(clocks: Clocks) {
	let fixture = Fixture::start().await;
	let cluster = &fixture.cluster;
	let rows = fixture.rows_by_holder(2).await;
	let (first, ids) = led_by_one_holder(&rows);
	let held = match clocks {
		Clocks::AsTheyRun => None,
		Clocks::OnePhysicalTime | Clocks::FirstAhead => {
			let (held, now_ms) = hold_past_floors(cluster, &fixture.time).await;
			fixture.push(
				first,
				match clocks {
					Clocks::FirstAhead => at(now_ms + AHEAD_MS),
					_ => HybridTimestamp {
						logical: 1_000_000,
						..at(now_ms)
					},
				},
			);
			Some(held)
		}
	};

	let old: Vec<(i64, &str)> = ids.iter().map(|id| (*id, "batch")).collect();
	let batch = fixture.write(&old, "the batch").await;
	assert_eq!(batch.coordinator, first, "the first row's holder");
	let mut expected = Expected::new();
	let mut overwrites = Vec::new();
	for id in &ids {
		let value = format!("overwrite-{id}");
		let written = fixture.write(&[(*id, &value)], "an overwrite").await;
		overwrites.push((*id, written));
		expected.insert(*id, value);
	}
	let crossed: BTreeSet<u32> = overwrites
		.iter()
		.map(|(_, written)| written.coordinator)
		.filter(|coordinator| *coordinator != batch.coordinator)
		.collect();
	assert!(
		!crossed.is_empty(),
		"no overwrite went through another coordinator than the batch's"
	);
	for (id, written) in &overwrites {
		eprintln!(
			"ADR 0157 {clocks:?}: batch {:?}; overwrite of {id} {:?} through {}",
			batch.hlc, written.hlc, written.coordinator
		);
	}
	fixture
		.expect(&expected, "each overwrite, acknowledged last")
		.await;
	for (id, written) in &overwrites {
		assert!(
			written.hlc > batch.hlc,
			"the overwrite of {id}: {:?} is not above {:?}",
			written.hlc,
			batch.hlc
		);
		if clocks == Clocks::OnePhysicalTime {
			assert_eq!(
				written.hlc.physical_ms, batch.hlc.physical_ms,
				"premise: only the logical counter decides"
			);
		}
	}

	// D3: a recorded parent keeps its recorded HLC, so a replay moves nothing.
	let replay = write_through(
		cluster,
		cluster.leader().await,
		batch.meta,
		named_rows(&fixture.descriptor, &old),
	)
	.await;
	assert_committed(&replay, "the batch's replay");
	assert_eq!(
		(replay.write.commit_hlc, replay.write.log_index),
		(batch.hlc, batch.dec),
		"the recorded outcome"
	);
	fixture.expect(&expected, "after the replay").await;
	drop(held);
	shut_down(fixture.cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_wins_over_a_batch_another_coordinator_stamped() {
	overwrites_of_a_batch_win(Clocks::AsTheyRun).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_at_the_batchs_own_physical_time_wins_on_the_logical_counter() {
	overwrites_of_a_batch_win(Clocks::OnePhysicalTime).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_wins_over_a_batch_from_a_coordinator_whose_clock_is_ahead() {
	overwrites_of_a_batch_win(Clocks::FirstAhead).await;
}

/// A multi-row DELETE is stamped by the holder of its lowest row, ahead of the others here; each
/// of its keys is then inserted again through that key's own holder. No re-INSERT may stay
/// under the tombstone.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_reinsert_is_visible_over_a_tombstone_another_coordinator_stamped() {
	let fixture = Fixture::start().await;
	let rows = fixture.rows_by_holder(2).await;
	let (_, ids) = led_by_one_holder(&rows);
	let old: Vec<(i64, &str)> = ids.iter().map(|id| (*id, "old")).collect();
	fixture.write(&old, "the rows").await;

	let (held, now_ms) = hold_past_floors(&fixture.cluster, &fixture.time).await;
	let lowest = ids.iter().map(|id| fixture.position(*id)).min().unwrap();
	let signer = fixture.holder_at(lowest).await;
	fixture.push(signer, at(now_ms + AHEAD_MS));
	let deleted = fixture.delete(&ids, "one multi-row DELETE").await;
	assert_eq!(deleted.coordinator, signer, "the lowest row's holder");
	fixture.expect(&Expected::new(), "all deleted").await;

	let mut expected = Expected::new();
	let mut inserted = Vec::new();
	for id in &ids {
		let value = format!("again-{id}");
		inserted.push((*id, fixture.write(&[(*id, &value)], "a re-INSERT").await));
		expected.insert(*id, value);
	}
	assert!(
		inserted
			.iter()
			.any(|(_, written)| written.coordinator != deleted.coordinator),
		"no re-INSERT went through another coordinator than the DELETE's"
	);
	for (id, written) in &inserted {
		eprintln!(
			"ADR 0157 re-INSERT: tombstone {:?}; row {id} {:?} through {}",
			deleted.hlc, written.hlc, written.coordinator
		);
	}
	fixture
		.expect(&expected, "each re-INSERT, acknowledged after the DELETE")
		.await;
	for (id, written) in &inserted {
		assert!(
			written.hlc > deleted.hlc,
			"row {id}: {:?} is not above the tombstone {:?}",
			written.hlc,
			deleted.hlc
		);
	}
	drop(held);
	shut_down(fixture.cluster).await;
}

/// A DELETE's winner can be older than an unrelated write acknowledged before the DELETE was
/// sent. The tombstone orders above that write too, which merging the winner cannot give.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tombstone_orders_above_an_unrelated_write_of_another_coordinator() {
	let fixture = Fixture::start().await;
	let rows = fixture.rows_by_holder(1).await;
	let mut holders = rows.iter().map(|(holder, rows)| (*holder, rows[0]));
	let ((ahead, unrelated), (_, victim)) = (holders.next().unwrap(), holders.next().unwrap());
	let winner = fixture.write(&[(victim, "old")], "the older winner").await;

	let (held, now_ms) = hold_past_floors(&fixture.cluster, &fixture.time).await;
	fixture.push(ahead, at(now_ms + AHEAD_MS));
	let high = fixture
		.write(&[(unrelated, "high")], "an unrelated write")
		.await;
	assert_eq!(high.coordinator, ahead);
	assert!(winner.hlc < high.hlc, "premise: the winner is older");
	let deleted = fixture.delete(&[victim], "the DELETE").await;
	assert_ne!(
		deleted.coordinator, high.coordinator,
		"the DELETE went through another coordinator"
	);
	eprintln!(
		"ADR 0157 unrelated: winner {:?}; unrelated {:?}; tombstone {:?}",
		winner.hlc, high.hlc, deleted.hlc
	);
	assert!(
		deleted.hlc > high.hlc,
		"the tombstone {:?} is not above the unrelated write {:?}",
		deleted.hlc,
		high.hlc
	);
	let expected = Expected::from([named(unrelated, "high")]);
	fixture.expect(&expected, "only the deleted row left").await;
	drop(held);
	shut_down(fixture.cluster).await;
}

/// D3: a DELETE's winner can be reserved after the DELETE's lookup and before its cut, so above
/// the high-water that lookup answered, and by another coordinator. The tombstone orders above
/// that winner too, which the high-water alone cannot give, and the row is gone at every node.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tombstone_orders_above_a_winner_reserved_after_its_lookup() {
	let fixture = Fixture::start().await;
	let cluster = &fixture.cluster;
	let rows = fixture.rows_by_holder(1).await;
	let (ahead, own, other) = ahead_and_other(&rows);
	let (unrelated, victim) = (own[0], other[0]);
	let signer = fixture.holder_at(fixture.position(victim)).await;
	fixture.write(&[(victim, "old")], "an older version").await;
	let (held, now_ms) = hold_past_floors(cluster, &fixture.time).await;
	fixture.push(ahead, at(now_ms + AHEAD_MS));

	let server = cluster.node(signer).data_server.clone();
	let row = identity_of(cluster, signer, &fixture.descriptor, victim);
	let mut meta = delete_meta_of(&fixture.descriptor, 1);
	meta.client_hlc = at(now_ms);
	let key = delete_key(&fixture.descriptor, &meta);
	let watched = reserve_witness::watch(key);
	let (looked_up, release) = server.pause_coordinator_for_test(PauseStage::DeleteAfterAbsent);
	let deleting = tokio::spawn(async move { server.table_delete_for_test(meta, vec![row]).await });
	tokio::time::timeout(BOUND, looked_up.notified())
		.await
		.expect("the DELETE's lookup answered absent");
	let commit_high = cluster
		.node(cluster.leader().await)
		.state_machine
		.read_state(|state| state.decisions.as_ref().unwrap().commit_high())
		.await;
	let batch = fixture
		.write(&[(unrelated, "batch"), (victim, "batch")], "the batch")
		.await;
	assert_eq!(batch.coordinator, ahead);
	let behind = cluster.node(signer).hlc.current();
	assert!(
		commit_high < batch.hlc && behind < batch.hlc,
		"premise: neither the lookup's answer {commit_high:?} nor the signer's clock {behind:?} \
		 reaches the batch {:?}",
		batch.hlc
	);
	release.notify_one();
	let deleted = deleting.await.unwrap();

	let refused = watched.evidence().lowest;
	assert!(
		refused.is_none(),
		"the winner is {:?} and the tombstone's claim was refused: {refused:?}",
		batch.hlc
	);
	assert_delete_committed(&deleted, "the DELETE");
	assert_eq!(counts(&deleted), [1, 0, 0], "{deleted:?}");
	let claim = record_of(cluster, key).await.expect("recorded").claim;
	let Operation::Delete { selection, .. } = &claim.operation else {
		panic!("a DELETE's claim: {claim:?}");
	};
	assert_eq!(
		selection.max_deleted_winner(),
		Some(batch.hlc),
		"premise: the DELETE's cut saw the batch"
	);
	assert_eq!(fixture.coordinator_of(key).await, signer);
	assert_ne!(signer, batch.coordinator, "two coordinators");
	eprintln!(
		"ADR 0157 late winner: lookup {commit_high:?}; winner {:?} through {ahead}; tombstone {:?} \
		 through {signer}",
		batch.hlc, deleted.write.commit_hlc
	);
	assert!(
		deleted.write.commit_hlc > batch.hlc,
		"the tombstone {:?} is not above its winner {:?}",
		deleted.write.commit_hlc,
		batch.hlc
	);
	let expected = Expected::from([named(unrelated, "batch")]);
	fixture.expect(&expected, "only the deleted row left").await;
	drop(held);
	shut_down(fixture.cluster).await;
}

/// Two nodes with their rows: the one put ahead and another.
fn ahead_and_other(rows: &BTreeMap<u32, Vec<i64>>) -> (u32, Vec<i64>, Vec<i64>) {
	let (ahead, own) = rows.first_key_value().unwrap();
	let (_, other) = rows.iter().nth(1).unwrap();
	(*ahead, own.clone(), other.clone())
}

/// The first write's parent is erased before the overwrite: its body by a certified generation,
/// its key by the floor. Nothing retained names its commit HLC any more, and the overwrite still
/// orders above it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_wins_after_the_replaced_writes_parent_was_pruned() {
	let fixture = Fixture::start().await;
	let cluster = &fixture.cluster;
	let rows = fixture.rows_by_holder(1).await;
	let (ahead, own, other) = ahead_and_other(&rows);
	let (held, now_ms) = hold_past_floors(cluster, &fixture.time).await;
	fixture.push(ahead, at(now_ms + AHEAD_MS));
	let first = fixture
		.write(&[(own[0], "batch"), (other[0], "batch")], "the batch")
		.await;
	assert_eq!(first.coordinator, ahead);

	let floor = now_ms + 60_000;
	jump_floor(cluster, floor).await;
	until_active(cluster, 1).await;
	let (bodies, keys) = cluster
		.node(cluster.leader().await)
		.state_machine
		.read_state(|state| {
			let decisions = state.decisions.as_ref().unwrap();
			(decisions.retained_bodies(), decisions.retry_keys())
		})
		.await;
	assert_eq!((bodies, keys), (0, 0), "every trace of the batch is pruned");

	let second = fixture
		.write_issued(floor + 1, &[(other[0], "overwrite")], "the overwrite")
		.await;
	assert_ne!(second.coordinator, first.coordinator);
	let expected = Expected::from([named(own[0], "batch"), named(other[0], "overwrite")]);
	fixture
		.expect(&expected, "after the parent was pruned")
		.await;
	assert!(second.hlc > first.hlc, "{:?} {:?}", second.hlc, first.hlc);
	drop(held);
	shut_down(fixture.cluster).await;
}

/// Every member restarts uncleanly inside its unexpired leases: no lineage generation changes, so
/// no floor rises, and each holder's clock forgot what it stamped (DC-233). The same holder's
/// overwrite of its own row and KV key, and another holder's, still win.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_wins_after_a_full_restart_forgot_every_holders_clock() {
	let mut fixture = Fixture::start().await;
	let rows = fixture.rows_by_holder(1).await;
	let (ahead, own, other) = ahead_and_other(&rows);
	let kv_key = fixture.kv_key_held_by(ahead).await;
	let time = fixture.time.clone();
	let (held, now_ms) = hold_past_floors(&fixture.cluster, &time).await;
	fixture.push(ahead, at(now_ms + AHEAD_MS));
	let first = fixture
		.write(&[(own[0], "batch"), (other[0], "batch")], "the batch")
		.await;
	assert_eq!(first.coordinator, ahead);
	let put = fixture.put(&kv_key, b"first", "the first PUT").await;
	assert_eq!(put.coordinator, ahead);
	let tenures = fixture.tenures().await;

	restart_every_member(&mut fixture.cluster, &fixture.descriptor).await;
	assert_eq!(
		fixture.tenures().await,
		tenures,
		"premise: the same holders under the same generations"
	);
	for node in NODES {
		let clock = fixture.cluster.node(node).hlc.current();
		assert!(
			clock < first.hlc,
			"premise: node {node} forgot what was stamped: {clock:?}"
		);
	}

	// Each first in its form: the KV overwrite before any table write carried the HLC again.
	let put_again = fixture.put(&kv_key, b"second", "the second PUT").await;
	assert_eq!(
		put_again.coordinator, put.coordinator,
		"one key, one holder"
	);
	let same = fixture
		.write(&[(own[0], "overwrite")], "the same holder's overwrite")
		.await;
	assert_eq!(same.coordinator, first.coordinator);
	let cross = fixture
		.write(&[(other[0], "overwrite")], "another holder's overwrite")
		.await;
	assert_ne!(cross.coordinator, first.coordinator);
	eprintln!(
		"ADR 0157 restart: PUT {:?} then {:?}; batch {:?} then {:?} (its holder) and {:?} (another)",
		put.hlc, put_again.hlc, first.hlc, same.hlc, cross.hlc
	);
	kv_expect_everywhere(&fixture.cluster, &kv_key, Some(b"second"), "the second PUT").await;
	let expected = Expected::from([named(own[0], "overwrite"), named(other[0], "overwrite")]);
	fixture.expect(&expected, "after the restart").await;
	assert!(put_again.hlc > put.hlc, "{:?} {:?}", put_again.hlc, put.hlc);
	assert!(same.hlc > first.hlc, "{:?} {:?}", same.hlc, first.hlc);
	assert!(cross.hlc > first.hlc, "{:?} {:?}", cross.hlc, first.hlc);
	drop(held);
	shut_down(fixture.cluster).await;
}

/// Leadership moves to another voter between the two writes: the new leader answers the lookup.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_wins_after_a_leader_change() {
	let fixture = Fixture::start().await;
	let rows = fixture.rows_by_holder(1).await;
	let (ahead, own, other) = ahead_and_other(&rows);
	let (held, now_ms) = hold_past_floors(&fixture.cluster, &fixture.time).await;
	fixture.push(ahead, at(now_ms + AHEAD_MS));
	let first = fixture
		.write(&[(own[0], "batch"), (other[0], "batch")], "the batch")
		.await;
	let old = fixture.cluster.leader().await;
	let next = *NODES.iter().find(|id| **id != old).unwrap();
	fixture.elect(next).await;

	let second = fixture
		.write(&[(other[0], "overwrite")], "the overwrite")
		.await;
	assert_ne!(second.coordinator, first.coordinator);
	let expected = Expected::from([named(own[0], "batch"), named(other[0], "overwrite")]);
	fixture.expect(&expected, "after the leader change").await;
	assert!(second.hlc > first.hlc, "{:?} {:?}", second.hlc, first.hlc);
	drop(held);
	shut_down(fixture.cluster).await;
}

/// A voter that missed the first write catches up only by installing a snapshot, its log being
/// purged, and then leads: the overwrite's lookup is answered from the installed state.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_wins_when_the_lookup_is_answered_from_an_installed_snapshot() {
	let mut fixture = Fixture::start().await;
	let rows = fixture.rows_by_holder(1).await;
	let leader = fixture.cluster.leader().await;
	let installed = *NODES.iter().find(|id| **id != leader).unwrap();
	// A stopped holder answers for no child, so the batch spans the two others' ranges.
	let mut live = rows.iter().filter(|(id, _)| **id != installed);
	let (ahead, own) = live.next().map(|(id, rows)| (*id, rows[0])).unwrap();
	let (other, victim) = live.next().map(|(id, rows)| (*id, rows[0])).unwrap();
	let time = fixture.time.clone();
	let (held, now_ms) = hold_past_floors(&fixture.cluster, &time).await;
	fixture.cluster.stop(installed, false).await;
	fixture.push(ahead, at(now_ms + AHEAD_MS));
	let first = fixture
		.write(&[(own, "batch"), (victim, "batch")], "the batch")
		.await;
	assert_eq!(first.coordinator, ahead);

	let through = fixture
		.cluster
		.node(leader)
		.raft
		.metrics()
		.borrow()
		.last_applied
		.unwrap()
		.index;
	prepare(&fixture.cluster, through).await;
	fixture.cluster.reopen(installed).await;
	tokio::time::timeout(
		BOUND,
		fixture
			.cluster
			.node(installed)
			.raft
			.metrics()
			.wait_for(|metrics| metrics.snapshot.is_some_and(|log| log.index >= through)),
	)
	.await
	.expect("the snapshot is installed")
	.unwrap();
	until_settled(&fixture.cluster, &fixture.descriptor).await;
	fixture.elect(installed).await;

	let second = fixture
		.write(&[(victim, "overwrite")], "the overwrite")
		.await;
	assert_eq!(second.coordinator, other);
	assert_ne!(second.coordinator, first.coordinator);
	let expected = Expected::from([named(own, "batch"), named(victim, "overwrite")]);
	fixture.expect(&expected, "after the install").await;
	assert!(second.hlc > first.hlc, "{:?} {:?}", second.hlc, first.hlc);
	drop(held);
	shut_down(fixture.cluster).await;
}

/// The holder that stamped the first writes is lost and a replica takes its ranges over. The
/// successor's overwrites of its row and KV key, and another holder's of the batch's other row,
/// all win. Real time passes here: a lease has to lapse, which by itself takes every other clock
/// past what the lost holder stamped, as the new lineage's floor does for its range (ADR 0729).
/// So this pins the outcome of a takeover and not which of the rules gives it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_overwrite_wins_after_a_replica_took_the_holders_range_over() {
	let mut fixture = Fixture::start().await;
	let rows = fixture.rows_by_holder(1).await;
	let leader = fixture.cluster.leader().await;
	let lost = *rows.keys().find(|id| **id != leader).unwrap();
	let own = rows[&lost][0];
	let other = rows.iter().find(|(id, _)| **id != lost).unwrap().1[0];
	let kv_key = fixture.kv_key_held_by(lost).await;
	fixture.push(lost, at(fixture.time.clock.now_ms() + AHEAD_MS - 100));
	let first = fixture
		.write(&[(own, "batch"), (other, "batch")], "the batch")
		.await;
	assert_eq!(first.coordinator, lost);
	let put = fixture.put(&kv_key, b"first", "the first PUT").await;
	assert_eq!(put.coordinator, lost);

	fixture.cluster.stop(lost, true).await;
	let position = fixture.position(own);
	let kv_position = fixture
		.cluster
		.node(leader)
		.data_server
		.kv_primary_for_test(TenantId::ZERO, &kv_key)
		.await
		.0;
	fixture
		.cluster
		.until("a replica took both ranges over", move |state| {
			let lineages = state.decisions.as_ref().unwrap().lineages();
			[position, kv_position].iter().all(|position| {
				let (_, lineage) = lineages.range(..=*position).next_back().unwrap();
				lineage.holder.id != lost
			})
		})
		.await;

	let put_again = fixture.put(&kv_key, b"second", "the second PUT").await;
	assert_ne!(put_again.coordinator, put.coordinator);
	let taken = fixture
		.write(&[(own, "overwrite")], "the successor's overwrite")
		.await;
	assert_ne!(taken.coordinator, first.coordinator);
	let crossed = fixture
		.write(&[(other, "overwrite")], "another holder's overwrite")
		.await;
	assert_ne!(crossed.coordinator, first.coordinator);

	fixture.cluster.reopen(lost).await;
	until_settled(&fixture.cluster, &fixture.descriptor).await;
	let expected = Expected::from([named(own, "overwrite"), named(other, "overwrite")]);
	fixture.expect(&expected, "after the takeover").await;
	kv_expect_everywhere(&fixture.cluster, &kv_key, Some(b"second"), "the second PUT").await;
	assert!(put_again.hlc > put.hlc, "{:?} {:?}", put_again.hlc, put.hlc);
	for written in [&taken, &crossed] {
		assert!(written.hlc > first.hlc, "{:?} {:?}", written.hlc, first.hlc);
	}
	shut_down(fixture.cluster).await;
}

/// The order is one for the ring: a KV PUT through one holder is stamped above a table write
/// another holder stamped before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_kv_put_orders_above_a_table_write_of_another_coordinator() {
	let fixture = Fixture::start().await;
	let rows = fixture.rows_by_holder(1).await;
	let (ahead, own, _) = ahead_and_other(&rows);
	let other = *rows.keys().nth(1).unwrap();
	let kv_key = fixture.kv_key_held_by(other).await;
	let (held, now_ms) = hold_past_floors(&fixture.cluster, &fixture.time).await;
	fixture.push(ahead, at(now_ms + AHEAD_MS));
	let table = fixture.write(&[(own[0], "high")], "a table write").await;
	assert_eq!(table.coordinator, ahead);
	let put = fixture.put(&kv_key, b"value", "the PUT").await;
	assert_ne!(put.coordinator, table.coordinator);
	assert!(
		put.hlc > table.hlc,
		"the PUT {:?} is not above the table write {:?}",
		put.hlc,
		table.hlc
	);
	kv_expect_everywhere(&fixture.cluster, &kv_key, Some(b"value"), "the PUT").await;
	drop(held);
	shut_down(fixture.cluster).await;
}

/// A CTAS chunk is a fresh claim like any other: dispatched after a higher write through another
/// holder, it is stamped above it, and its chain publishes its exact rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_ctas_chunk_orders_above_a_write_of_another_coordinator() {
	let fixture = Fixture::start().await;
	let cluster = &fixture.cluster;
	let rows = fixture.rows_by_holder(1).await;
	pause_ctas_maintenance(cluster);
	let created = target(0xC7, "ordered_chunk");
	let op = uuid_v7();
	let mut meta = chunk_meta_at(&created, op, 1);
	let position = delete_row_position(
		TenantId::ZERO,
		&created,
		super::append_only::identity_of(&meta, 0),
	)
	.unwrap();
	let chunk_holder = fixture.holder_at(position).await;
	let (ahead, unrelated) = rows
		.iter()
		.find(|(holder, _)| **holder != chunk_holder)
		.map(|(holder, rows)| (*holder, rows[0]))
		.unwrap();
	let (held, now_ms) = hold_past_floors(cluster, &fixture.time).await;
	let leader = cluster.leader().await;
	let begun = ctas_command(
		cluster,
		leader,
		&begin_chunks_in(TenantId::ZERO, &created, op, &[&ROWS]),
	)
	.await;
	assert!(matches!(
		decided(begun, "Begin"),
		DecisionResult::CtasBegun { .. }
	));
	fixture.push(ahead, at(now_ms + AHEAD_MS));
	let high = fixture
		.write(&[(unrelated, "high")], "an ordinary write")
		.await;
	assert_eq!(high.coordinator, ahead);

	meta.client_hlc = at(fixture.time.clock.now_ms());
	let chunk = chunk_through(
		cluster,
		leader,
		meta,
		&named_rows(&created, &ROWS),
		op,
		SECRET,
	)
	.await;
	assert_committed(&chunk, "the chunk");
	let coordinator = fixture.coordinator_of(key_of(&created, &meta)).await;
	assert_ne!(coordinator, high.coordinator);
	assert!(
		chunk.write.commit_hlc > high.hlc,
		"the chunk {:?} is not above the write {:?}",
		chunk.write.commit_hlc,
		high.hlc
	);
	publish_as_owner(cluster, leader, op).await;
	read_multiset_everywhere(cluster, &created, &ROWS, "the published chunk").await;
	drop(held);
	shut_down(fixture.cluster).await;
}

/// Sends the write to its coordinator `holder`, one attempt at a time, until the reducer has
/// refused one: `CommitFromFuture`, with nothing recorded. An attempt can also stall before the
/// reducer, while a new leader's clock gate waits for the other voters' samples. Its caller is
/// answered the same either way: the retryable stall, the outcome unknown.
async fn refused_from_the_future(
	cluster: &Cluster,
	holder: u32,
	meta: TableWriteRequestMeta,
	batch: &RecordBatch,
	key: ParentKey,
) -> AppliedRefusal {
	let watched = reserve_witness::watch(key);
	let deadline = tokio::time::Instant::now() + BOUND;
	loop {
		let (stalled, _) = cluster
			.node(holder)
			.data_server
			.table_write_for_test(meta, batch.clone())
			.await
			.unwrap();
		assert_eq!(
			stalled.write.status,
			WriteStatus::WRITE_STALLED,
			"{stalled:?}"
		);
		assert_eq!(
			stalled.write.mutation_commit_knowledge(),
			MutationCommitKnowledge::INDETERMINATE,
			"{stalled:?}"
		);
		assert!(
			record_of(cluster, key).await.is_none(),
			"a refused Reserve records nothing"
		);
		if let Some(refused) = watched.evidence().lowest {
			assert_eq!(refused.refusal, DecisionRefusal::CommitFromFuture);
			// Each member's apply reports the refusal: all have, before this watch ends, so a
			// later watch of the key sees only a later one.
			for node in &cluster.nodes {
				let applied = |metrics: &openraft::RaftMetrics<u32, openraft::BasicNode>| {
					metrics
						.last_applied
						.is_some_and(|log| log.index >= refused.log_index)
				};
				tokio::time::timeout(BOUND, node.raft.metrics().wait_for(applied))
					.await
					.expect("every member applies the refused Reserve")
					.unwrap();
			}
			return refused;
		}
		assert!(
			tokio::time::Instant::now() < deadline,
			"no Reserve reached the reducer"
		);
	}
}

/// D4: leadership moves to a voter whose clock is behind the one that admitted the greatest commit
/// HLC. A fresh write then has to be stamped further ahead than that leader admits:
/// - the reducer refuses it `CommitFromFuture` and records no reservation;
/// - its caller is answered the retryable stall, its outcome unknown;
/// - once the leader's clock has caught up, the same identity is admitted, and wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_leader_with_a_slower_clock_stalls_a_fresh_write_until_it_catches_up() {
	/// How far the first leader's clock leads every other.
	const FASTER_MS: u64 = 300;
	let times: BTreeMap<u32, TestTime> =
		NODES.into_iter().map(|id| (id, TestTime::new())).collect();
	let (cluster, _, descriptor) = ready_with(Cluster::start_with({
		let times = times.clone();
		move |id, cfg| {
			cfg.test_time = Some(times[&id].clone());
			// The leader's decision clock gate is what is under test, not the process abort.
			cfg.drift_max_offset_ms = u64::MAX;
			None
		}
	}))
	.await;
	let leader = cluster.leader().await;
	let slower = *NODES.iter().find(|id| **id != leader).unwrap();
	let fixture = Fixture {
		time: times[&slower].clone(),
		cluster,
		descriptor,
	};
	let rows = fixture.rows_by_holder(1).await;
	let (ahead, own, other) = ahead_and_other(&rows);
	let floor = greatest_floor(&fixture.cluster).await;
	let holds: BTreeMap<u32, WallHold> = times
		.iter()
		.map(|(id, time)| (*id, time.clock.hold()))
		.collect();
	let now_ms = times
		.values()
		.map(|time| time.clock.now_ms())
		.max()
		.unwrap()
		.max(floor + 1);
	for (id, hold) in &holds {
		hold.move_to_at_least(now_ms + if *id == leader { FASTER_MS } else { 0 });
	}
	// The greatest HLC the first leader's stamp admits, less what its logical tick may need.
	fixture.push(
		ahead,
		at(now_ms + FASTER_MS + DECISION_COMMIT_HLC_LEAD_MS - 1),
	);
	let first = fixture
		.write(&[(own[0], "batch"), (other[0], "batch")], "the batch")
		.await;
	assert_eq!(first.coordinator, ahead);
	assert!(
		first.hlc.physical_ms > now_ms + DECISION_COMMIT_HLC_LEAD_MS,
		"premise: past what a slower leader admits: {:?} at {now_ms}",
		first.hlc
	);
	fixture.elect(slower).await;

	let mut meta = write_meta(&fixture.descriptor, 1, uuid_v7_at(now_ms));
	meta.client_hlc = at(now_ms);
	let batch = named_rows(&fixture.descriptor, &[(other[0], "overwrite")]);
	let key = key_of(&fixture.descriptor, &meta);
	let holder = fixture.holder_at(fixture.position(other[0])).await;
	assert_ne!(holder, first.coordinator);
	let refused = refused_from_the_future(&fixture.cluster, holder, meta, &batch, key).await;
	assert_eq!(refused.stamp_ms, now_ms, "the slower leader's own clock");
	assert!(
		refused.commit_hlc > first.hlc,
		"stamped above the batch: {refused:?}"
	);

	// The stall, measured on that clock: one millisecond before its end the same identity is
	// still refused, and at its end admitted.
	let admissible_ms = refused.commit_hlc.physical_ms - DECISION_COMMIT_HLC_LEAD_MS;
	let stall_ms = admissible_ms - now_ms;
	assert!((2..=FASTER_MS).contains(&stall_ms), "{stall_ms}");
	for hold in holds.values() {
		hold.move_to_at_least(admissible_ms - 1);
	}
	let refused = refused_from_the_future(&fixture.cluster, holder, meta, &batch, key).await;
	assert_eq!(refused.stamp_ms, admissible_ms - 1, "{refused:?}");
	for hold in holds.values() {
		hold.move_to_at_least(admissible_ms);
	}
	let second = write_through(&fixture.cluster, holder, meta, batch).await;
	eprintln!(
		"ADR 0157 D4: the first leader's clock led by {FASTER_MS} ms; a fresh write stalled for \
		 {stall_ms} ms of the slower leader's clock"
	);
	assert_committed(&second, "the same identity, once admissible");
	assert!(second.write.commit_hlc > first.hlc);
	assert_eq!(fixture.coordinator_of(key).await, holder);
	let expected = Expected::from([named(own[0], "batch"), named(other[0], "overwrite")]);
	fixture.expect(&expected, "the same identity wins").await;
	drop(holds);
	shut_down(fixture.cluster).await;
}
