//! Wendelon ADR 0128: a verification call keeps decoded frames while the node's allowance holds
//! them. On a real one-voter ParentDecisions store (rf 1, the local holder), through the real
//! write path:
//! - a dense child's live write reads each of its frames once, and the allowance is back to
//!   zero after it;
//! - four writes in flight share the allowance, at its default and at a size they contend for:
//!   every one commits, each call examines each of its copies, the peak charge stays under
//!   the allowance, and nothing is left charged;
//! - with no allowance, and with one too small for a frame, the same writes commit through the
//!   ordinary read, one per copy, with nothing ever charged.
//!
//! The table is a 16-column approximation of the dev `lineitem`.

use super::one_voter::{one_voter, open, until_settled};
use super::*;
use crate::consensus::decisions::{
	DecisionRefusal, DecisionResult, Signer, verifier_reserve_witness,
};
use crate::network::data_server::child_writes::PauseStage;
use crate::network::data_server::write_stall_trace::{
	AnswerKind, StallSite, WriteStallRecord, WriteStallSnapshot,
};
use crate::schema::{Identity, MutationStopReason, TableWriteResponseMeta};
use arrow::array::ArrayRef;
use std::time::{Duration, Instant};

pub(super) fn lineitem_like() -> TableSchemaDescriptor {
	let mut fields = Vec::new();
	for name in ["l_orderkey", "l_partkey", "l_suppkey", "l_linenumber"] {
		fields.push(Field::new(name, DataType::Int64, false));
	}
	for name in ["l_quantity", "l_extendedprice", "l_discount", "l_tax"] {
		fields.push(Field::new(name, DataType::Float64, false));
	}
	for name in [
		"l_returnflag",
		"l_linestatus",
		"l_shipdate",
		"l_commitdate",
		"l_receiptdate",
		"l_shipinstruct",
		"l_shipmode",
		"l_comment",
	] {
		fields.push(Field::new(name, DataType::Utf8, false));
	}
	TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0xD2; 16]),
		SchemaGeneration::new(1).get(),
		"tpch",
		"lineitem_like",
		&Schema::new(fields),
		RowIdentityPolicy::AppendOnly,
		crate::schema::LocalityPolicy::default_table_spread(),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap()
}

/// Rows `from..from + n` of the table.
pub(super) fn lineitem_rows(
	descriptor: &TableSchemaDescriptor,
	from: i64,
	n: usize,
) -> RecordBatch {
	let ids: Vec<i64> = (from..from + n as i64).collect();
	let int = |f: fn(i64) -> i64| -> ArrayRef {
		Arc::new(Int64Array::from(
			ids.iter().map(|i| f(*i)).collect::<Vec<_>>(),
		))
	};
	let float = |f: fn(i64) -> f64| -> ArrayRef {
		Arc::new(arrow::array::Float64Array::from(
			ids.iter().map(|i| f(*i)).collect::<Vec<_>>(),
		))
	};
	let text = |f: fn(i64) -> String| -> ArrayRef {
		Arc::new(StringArray::from(
			ids.iter().map(|i| f(*i)).collect::<Vec<_>>(),
		))
	};
	RecordBatch::try_new(
		Arc::new(descriptor.arrow_schema().unwrap()),
		vec![
			int(|i| i),
			int(|i| i * 7 % 200_000),
			int(|i| i * 13 % 10_000),
			int(|i| i % 7 + 1),
			float(|i| (i % 50 + 1) as f64),
			float(|i| (i % 90_000) as f64 + 0.25),
			float(|i| (i % 11) as f64 / 100.0),
			float(|i| (i % 9) as f64 / 100.0),
			text(|i| ["A", "N", "R"][(i % 3) as usize].to_owned()),
			text(|i| ["F", "O"][(i % 2) as usize].to_owned()),
			text(|i| format!("199{}-0{}-1{}", i % 8, i % 9 + 1, i % 9)),
			text(|i| format!("199{}-1{}-0{}", i % 8, i % 3, i % 9 + 1)),
			text(|i| format!("199{}-0{}-2{}", i % 8, i % 9 + 1, i % 9)),
			text(|i| {
				[
					"DELIVER IN PERSON",
					"COLLECT COD",
					"NONE",
					"TAKE BACK RETURN",
				][(i % 4) as usize]
					.to_owned()
			}),
			text(|i| {
				["TRUCK", "MAIL", "SHIP", "AIR", "RAIL", "FOB", "REG AIR"][(i % 7) as usize]
					.to_owned()
			}),
			text(|i| format!("carefully final deposits {i:08}")),
		],
	)
	.unwrap()
}

/// What the verification calls charged to this store's allowance did since the last take: each
/// call's own physical frame reads and copies served from a held frame, in the order the calls
/// ended. Scoped to the store, so no other reader's reads are counted.
fn calls(node: &WendelonNode) -> Vec<(u64, u64)> {
	crate::storage::manager::verifier_calls::take(node.slab.verifier_frame_allowance())
		.into_iter()
		.map(|stats| {
			eprintln!(
				"ADR0166 verifier call reads={} reused={} not_kept={}",
				stats.reads, stats.reused, stats.not_kept
			);
			(stats.reads, stats.reused)
		})
		.filter(|(reads, reused)| reads + reused > 0)
		.collect()
}

fn reads(calls: &[(u64, u64)]) -> u64 {
	calls.iter().map(|(reads, _)| reads).sum()
}

fn copies_examined(calls: &[(u64, u64)]) -> u64 {
	calls.iter().map(|(reads, reused)| reads + reused).sum()
}

/// A traced one-voter store with the table created and its first write made.
async fn store() -> (
	crate::test_support::TestDir,
	WendelonNode,
	TableSchemaDescriptor,
) {
	store_with(|_| {}).await
}

async fn store_with(
	configure: impl FnOnce(&mut NodeBootstrapConfig),
) -> (
	crate::test_support::TestDir,
	WendelonNode,
	TableSchemaDescriptor,
) {
	let (dir, mut cfg) = one_voter();
	cfg.write_stall_trace = true;
	configure(&mut cfg);
	let node = open(&cfg).await;
	until_settled(&node, None).await;
	let descriptor = lineitem_like();
	node.raft
		.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
			schema_update(&descriptor),
		))
		.await
		.unwrap();
	until_settled(&node, Some(descriptor.table_object_id)).await;
	let warm = write_meta(&descriptor, 1, uuid_v7());
	assert_committed(
		&write_retrying(
			&node.data_server,
			warm,
			lineitem_rows(&descriptor, 9_000_000, 1),
		)
		.await,
		"the warm write",
	);
	(dir, node, descriptor)
}

const ALLOWANCE_LEASE_TTL: Duration = Duration::from_secs(600);

#[derive(Debug, PartialEq, Eq)]
struct AllowanceLease {
	range: (u64, u64, u64),
	holder: Signer,
	generation: u64,
	expires: crate::schema::HybridTimestamp,
}

impl AllowanceLease {
	async fn applied(node: &WendelonNode) -> Option<Self> {
		node.state_machine
			.read_state(|state| {
				let mut leases = state.leases.values();
				let lease = leases.next()?;
				let lineage = state
					.decisions
					.as_ref()?
					.lineages()
					.get(&lease.range_start)?;
				let current = state.incarnations.get(&lease.holder.id)?.current?;
				if leases.next().is_some()
					|| lineage.range_end != lease.range_end
					|| lineage.holder != lease.holder
					|| lineage.epoch != lease.epoch
					|| lineage.incarnation != current
				{
					return None;
				}
				Some(Self {
					range: (lease.range_start, lease.range_end, lease.epoch),
					holder: Signer {
						node: lineage.holder.id,
						incarnation: lineage.incarnation,
					},
					generation: lineage.generation,
					expires: lease.lease_expiry,
				})
			})
			.await
	}

	async fn require_unchanged(&self, node: &WendelonNode) {
		let observed = Self::applied(node).await;
		let now = node.clock.now_ms();
		assert!(
			observed.as_ref() == Some(self) && now < self.expires.physical_ms,
			"ADR 0140 allowance lease continuity failure: expected {self:?}, observed {observed:?} at {now}"
		);
	}
}

async fn allowance_store(
	time: Option<crate::node::test_time::TestTime>,
) -> (
	crate::test_support::TestDir,
	WendelonNode,
	TableSchemaDescriptor,
	AllowanceLease,
) {
	// Keep formation on the normal renewal cadence. The long lease is for the
	// measured writes only, after the warm write and the renewal owner's exit.
	let (dir, node, descriptor) = store_with(|cfg| cfg.test_time = time).await;
	stop_test_task(&node.handles.lease_manager).await;
	assert_eq!(
		node.data_server
			.refresh_leases_once(
				&node.ring,
				&*node.clock,
				u32::try_from(ALLOWANCE_LEASE_TTL.as_millis()).unwrap(),
			)
			.await,
		1,
		"ADR 0140 allowance lease setup failure: expected one real long grant"
	);
	let lease = AllowanceLease::applied(&node)
		.await
		.expect("ADR 0140 allowance lease setup failure: expected one applied lease");
	assert!(
		lease.holder.node == node.local_node.id
			&& lease
				.expires
				.physical_ms
				.saturating_sub(node.clock.now_ms())
				>= 300_000,
		"ADR 0140 allowance lease setup failure: insufficient live local authority: {lease:?}"
	);
	(dir, node, descriptor, lease)
}

/// The copies and distinct physical frames of the child intents of the write `meta`.
async fn frames_of(
	node: &WendelonNode,
	descriptor: &TableSchemaDescriptor,
	meta: &TableWriteRequestMeta,
) -> (usize, usize) {
	let key = key_of(descriptor, meta);
	let body = node
		.state_machine
		.read_state(move |state| {
			state
				.decisions
				.as_ref()?
				.bodies()
				.values()
				.find(|body| body.claim.key == key)
				.cloned()
		})
		.await
		.expect("the parent's record");
	let index = node.slab.persistent_index().unwrap();
	let (mut copies, mut frames) = (0, std::collections::BTreeSet::new());
	for ordinal in 0..body.claim.children.len() as u16 {
		let intent = index
			.parent_intent(body.rsv, ordinal)
			.await
			.unwrap()
			.expect("the child's intent");
		for version in &intent.manifest {
			for location in node
				.slab
				.version_locations(
					intent.tenant,
					Identity::new(version.key_identity),
					version.hlc,
				)
				.unwrap()
			{
				copies += 1;
				frames.insert((location.slab_id, location.offset, location.length));
			}
		}
	}
	(copies, frames.len())
}

async fn close(node: WendelonNode) {
	tokio::time::timeout(Duration::from_secs(60), node.shutdown())
		.await
		.expect("a complete close")
		.unwrap();
}

/// The exact stall that produced this reply on this server, after submission's watermark.
fn answered_stall(
	snapshot: &WriteStallSnapshot,
	watermark: u64,
	sent: TableWriteRequestMeta,
	reply: TableWriteResponseMeta,
) -> WriteStallRecord {
	assert_eq!(reply.write.status, WriteStatus::WRITE_STALLED);
	assert_eq!(
		reply.write.mutation_commit_knowledge(),
		MutationCommitKnowledge::INDETERMINATE,
		"{reply:?}"
	);
	assert_eq!(
		reply.write.mutation_stop_reason(),
		MutationStopReason::NONE,
		"{reply:?}"
	);
	let echoed = reply.write.echoed_write_id;
	assert_eq!(
		(echoed.client_uuid, echoed.sequence_no),
		(
			sent.parent_write_id.client_uuid,
			sent.parent_write_id.sequence_no
		),
		"{reply:?}"
	);
	assert_eq!(
		snapshot.overwritten(),
		0,
		"the write stall trace lost evidence"
	);
	let mut matched = snapshot.records.iter().copied().filter(|record| {
		record.seq > watermark
			&& record.client_uuid == echoed.client_uuid
			&& record.sequence_no == echoed.sequence_no
			&& record.attempts_remaining == sent.attempts_remaining()
	});
	let record = matched
		.next()
		.expect("the attempt did not publish an exact stall record");
	assert!(
		matched.next().is_none(),
		"the attempt published ambiguous stall records"
	);
	record
}

fn is_reserve_lineage_closed(record: WriteStallRecord) -> bool {
	(record.site, record.answer.kind, record.answer.decision)
		== (
			StallSite::Reserve,
			AnswerKind::AppliedDecision,
			Some(DecisionResult::Refused(DecisionRefusal::LineageClosed)),
		)
}

/// Retry only the traced Reserve refusal caused by this claim's witnessed grant gap.
async fn write_after_reserve_gap(
	server: &WendelonDataServer,
	key: ParentKey,
	mut meta: TableWriteRequestMeta,
	batch: RecordBatch,
) -> TableWriteResponseMeta {
	let trace = server
		.write_stall_trace()
		.expect("the verifier store enables tracing");
	let deadline = tokio::time::Instant::now() + BOUND;
	loop {
		let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
		assert!(
			!remaining.is_zero(),
			"the verifier write exhausted its single budget: {key:?}"
		);
		meta.deadline_remaining_millis = u64::try_from(remaining.as_millis()).unwrap().max(1);
		let watermark = trace.snapshot().recorded;
		let (deadline_watermark, _) = trace.deadlines.snapshot();
		let watch = verifier_reserve_witness::Watch::new(key);
		let reply = watch
			.run(server.table_write_for_test(meta, batch.clone()))
			.await
			.unwrap()
			.0;
		if reply.write.status == WriteStatus::WRITE_DEADLINE_EXCEEDED {
			let (recorded, deadlines) = trace.deadlines.snapshot();
			let bound: Vec<_> = deadlines
				.into_iter()
				.filter(|record| {
					record.seq > deadline_watermark && record.identity == meta.parent_write_id
				})
				.collect();
			eprintln!(
				"ADR 0140 deadline for {key:?}: watermark {deadline_watermark}, recorded {recorded}, timeline {bound:?}"
			);
		}
		if reply.write.status != WriteStatus::WRITE_STALLED {
			return reply;
		}
		if reply.write.mutation_stop_reason() != MutationStopReason::NONE {
			eprintln!("ADR 0140 terminal stall for {key:?}: {reply:?}");
			return reply;
		}
		let record = answered_stall(&trace.snapshot(), watermark, meta, reply);
		if !is_reserve_lineage_closed(record) {
			eprintln!("ADR 0140 unhandled stall for {key:?}: {record:?}");
			return reply;
		}
		watch.require_lineage_gap();
		drop(watch);
		let retry = tokio::time::Instant::now() + Duration::from_millis(100);
		if retry >= deadline {
			return reply;
		}
		tokio::time::sleep_until(retry).await;
	}
}

/// One live write of `rows` rows from `from`: its metadata, its verification calls and its
/// elapsed time.
async fn live_write(
	node: &WendelonNode,
	descriptor: &TableSchemaDescriptor,
	lease: &AllowanceLease,
	from: i64,
	rows: usize,
) -> (TableWriteRequestMeta, Vec<(u64, u64)>, Duration) {
	let meta = write_meta(descriptor, rows, uuid_v7());
	crate::storage::manager::verifier_calls::watch(node.slab.verifier_frame_allowance());
	let started = Instant::now();
	let response = node
		.data_server
		.table_write_for_test(meta, lineitem_rows(descriptor, from, rows))
		.await;
	let elapsed = started.elapsed();
	lease.require_unchanged(node).await;
	let response = response.unwrap().0;
	assert_committed(&response, "a live write");
	(meta, calls(node), elapsed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dense_childs_live_write_reads_each_of_its_frames_once() {
	let (_dir, node, descriptor, lease) = allowance_store(None).await;
	let allowance = node.slab.verifier_frame_allowance().clone();
	let (meta, calls, elapsed) = live_write(&node, &descriptor, &lease, 0, 4096).await;
	let (copies, frames) = frames_of(&node, &descriptor, &meta).await;
	eprintln!(
		"ADR0128 dense live write: copies {copies} frames {frames} verifier calls (reads, hits) {calls:?} call_ms {:.1} allowance_peak {} allowance_now {}",
		elapsed.as_secs_f64() * 1000.0,
		allowance.peak(),
		allowance.used()
	);
	assert_eq!((copies, frames), (4096, 4));
	assert_eq!(calls.len(), 1, "one verification call for the one child");
	assert_eq!(
		calls[0],
		(frames as u64, (copies - frames) as u64),
		"one physical read a frame; every other copy from a held frame"
	);
	assert!(allowance.peak() > 0, "the frames were charged");
	assert!(
		allowance.peak() <= crate::storage::manager::VERIFIER_FRAME_ALLOWANCE_BYTES,
		"within the allowance"
	);
	assert_eq!(allowance.used(), 0, "nothing stays charged after the call");
	close(node).await;
}

/// Four writes of 4,096 rows in flight together share the allowance. Every write commits;
/// every call examines each of its copies, by a read or from a held frame; the charge never
/// exceeds the allowance; nothing is left charged. How many copies each call reads depends on
/// how the calls interleave, so the counts are reported and bounded, not fixed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_writes_in_flight_share_the_allowance_and_all_commit() {
	four_in_flight(None).await;
}

/// The same four writes with room for about one write's frames (2 MiB): the calls contend, a
/// frame without room is read and not kept, and every write still commits within the smaller
/// allowance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_writes_contending_for_a_small_allowance_all_commit() {
	four_in_flight(Some(2 * 1024 * 1024)).await;
}

async fn four_in_flight(limit: Option<u64>) {
	let (_dir, node, descriptor, lease) = allowance_store(None).await;
	let allowance = node.slab.verifier_frame_allowance().clone();
	let limit = match limit {
		Some(limit) => {
			allowance.set_limit_for_test(limit);
			limit
		}
		None => crate::storage::manager::VERIFIER_FRAME_ALLOWANCE_BYTES,
	};
	crate::storage::manager::verifier_calls::watch(&allowance);
	let started = Instant::now();
	let mut tasks = tokio::task::JoinSet::new();
	let mut metas = Vec::new();
	for w in 0..4i64 {
		let meta = write_meta(&descriptor, 4096, uuid_v7());
		metas.push(meta);
		let (server, batch) = (
			node.data_server.clone(),
			lineitem_rows(&descriptor, w * 4096, 4096),
		);
		tasks.spawn(async move {
			let started = Instant::now();
			let response = server.table_write_for_test(meta, batch).await;
			(response, started.elapsed())
		});
	}
	let mut replies = Vec::new();
	while let Some(result) = tasks.join_next().await {
		replies.push(result.unwrap());
	}
	lease.require_unchanged(&node).await;
	let mut times = Vec::new();
	for (response, elapsed) in replies {
		let response = response.unwrap().0;
		assert_committed(&response, "a write in flight");
		times.push(elapsed.as_secs_f64() * 1000.0);
	}
	let calls = calls(&node);
	let (mut copies, mut frames) = (0, 0);
	for meta in &metas {
		let (c, f) = frames_of(&node, &descriptor, meta).await;
		copies += c;
		frames += f;
	}
	times.sort_by(f64::total_cmp);
	eprintln!(
		"ADR0128 four in flight (allowance {limit}): copies {copies} frames {frames} verifier calls (reads, hits) {calls:?} reads {} call_ms {times:.1?} wall_ms {:.1} allowance_peak {} allowance_now {}",
		reads(&calls),
		started.elapsed().as_secs_f64() * 1000.0,
		allowance.peak(),
		allowance.used()
	);
	assert_eq!(copies, 4 * 4096);
	assert_eq!(calls.len(), 4, "one verification call a write");
	for (reads, hits) in &calls {
		assert_eq!(reads + hits, 4096, "each call examines each of its copies");
		assert!(*reads >= 4, "at least a read a frame");
	}
	assert_eq!(copies_examined(&calls), copies as u64);
	assert!(reads(&calls) >= frames as u64);
	assert!(allowance.peak() <= limit, "within the allowance");
	assert_eq!(
		allowance.used(),
		0,
		"nothing stays charged after quiescence"
	);
	close(node).await;
}

/// No allowance, and an allowance smaller than one decoded frame: the same write commits with
/// the ordinary read a copy, and nothing is ever charged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_room_for_a_frame_the_write_commits_through_the_ordinary_read() {
	for limit in [0u64, 4_096] {
		let (_dir, node, descriptor, lease) = allowance_store(None).await;
		let allowance = node.slab.verifier_frame_allowance().clone();
		allowance.set_limit_for_test(limit);
		// The store's first write was verified under the default allowance.
		let peak_before = allowance.peak();
		let (meta, calls, elapsed) = live_write(&node, &descriptor, &lease, 0, 4096).await;
		let (copies, frames) = frames_of(&node, &descriptor, &meta).await;
		eprintln!(
			"ADR0128 allowance {limit}: copies {copies} frames {frames} verifier calls (reads, hits) {calls:?} call_ms {:.1} allowance_peak {} (before the write {peak_before})",
			elapsed.as_secs_f64() * 1000.0,
			allowance.peak()
		);
		assert_eq!(
			calls,
			vec![(copies as u64, 0)],
			"a read a copy, as before, and no hit"
		);
		assert_eq!(
			(allowance.peak(), allowance.used()),
			(peak_before, 0),
			"nothing was charged by this write"
		);
		close(node).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn allowance_writes_require_the_original_applied_lease() {
	let time = crate::node::test_time::TestTime::new();
	let (_dir, node, descriptor, lease) = allowance_store(Some(time.clone())).await;
	let meta = write_meta(&descriptor, 1, uuid_v7());
	let response = node
		.data_server
		.table_write_for_test(meta, lineitem_rows(&descriptor, 0, 1))
		.await;
	lease.require_unchanged(&node).await;
	assert_committed(&response.unwrap().0, "the allowance lease control write");
	close(node).await;
	assert!(time.abort.latched().is_empty());
}

/// Drop also releases a coordinator whose owning fixture failed.
struct ReleasePause(Arc<tokio::sync::Notify>);

impl Drop for ReleasePause {
	fn drop(&mut self) {
		self.0.notify_one();
	}
}

async fn applied_test_lease(node: &WendelonNode) -> (crate::schema::LeaseDescriptor, u64, u64) {
	node.state_machine
		.read_state(|state| {
			assert_eq!(state.leases.len(), 1, "the control uses one applied range");
			let lease = *state.leases.values().next().unwrap();
			let lineage = state
				.decisions
				.as_ref()
				.unwrap()
				.lineages()
				.get(&lease.range_start)
				.unwrap();
			(lease, lineage.generation, lineage.floor_ms)
		})
		.await
}

async fn wait_for_lease_clock(node: &WendelonNode, at_ms: u64) {
	tokio::time::timeout(BOUND, async {
		while node.clock.now_ms() < at_ms {
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	})
	.await
	.expect("the lease clock reached the requested point");
}

async fn manual_grant(node: &WendelonNode) {
	manual_grant_for(node, 6_000).await;
}

async fn manual_grant_for(node: &WendelonNode, ttl_ms: u32) {
	assert_eq!(
		node.data_server
			.refresh_leases_once(&node.ring, &*node.clock, ttl_ms)
			.await,
		1,
		"the real one-voter lease grant applied"
	);
}

async fn stop_test_task(task: &tokio::task::JoinHandle<()>) {
	task.abort();
	tokio::time::timeout(BOUND, async {
		while !task.is_finished() {
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	})
	.await
	.expect("the control stopped its background task");
}

#[path = "verifier_lease_gap_controls_tests.rs"]
mod lease_gap_controls;
#[path = "row_work_lock/tests.rs"]
mod row_work_lock;

/// A write has selected a live lineage. A real same-store grant after expiration closes it
/// before Reserve: the fixture can recover only by submitting the same write identity again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn verifier_retries_the_exact_reserve_after_a_lineage_gap() {
	let (_dir, node, descriptor) = store().await;
	stop_test_task(&node.handles.lease_manager).await;
	manual_grant(&node).await;
	let (original, old_generation, floor) = applied_test_lease(&node).await;
	wait_for_lease_clock(&node, floor + 1).await;
	let (reached, release) = node
		.data_server
		.pause_coordinator_for_test(PauseStage::VerifierBeforeReserve);
	let release = ReleasePause(release);
	let meta = write_meta(&descriptor, 64, uuid_v7());
	let key = key_of(&descriptor, &meta);
	let batch = lineitem_rows(&descriptor, 0, 64);
	let trace = node.data_server.write_stall_trace().unwrap();
	let watermark = trace.snapshot().recorded;
	crate::storage::manager::verifier_calls::watch(node.slab.verifier_frame_allowance());
	let (reply, ()) = tokio::join!(
		write_after_reserve_gap(&node.data_server, key, meta, batch),
		async {
			super::write_deadline::until_reached("verifier claim selected", &reached).await;
			assert!(node.clock.now_ms() < original.lease_expiry.physical_ms);
			wait_for_lease_clock(&node, original.lease_expiry.physical_ms + 1).await;
			manual_grant(&node).await;
			let (new, new_generation, floor) = applied_test_lease(&node).await;
			assert!(new.lease_start >= original.lease_expiry);
			assert!(new_generation > old_generation);
			// Keep this control specific to LineageClosed. A fresh claim must not have
			// to advance its own clock across the newly installed tenure floor.
			wait_for_lease_clock(&node, floor + 1).await;
			drop(release);
		}
	);
	let stalls: Vec<_> = trace
		.snapshot()
		.records
		.into_iter()
		.filter(|record| {
			record.seq > watermark
				&& record.client_uuid == key.client_uuid
				&& record.sequence_no == key.sequence_no
		})
		.collect();
	let [first] = stalls.as_slice() else {
		panic!("exactly one Reserve refusal before commit: {stalls:?}");
	};
	assert!(is_reserve_lineage_closed(*first), "{first:?}");
	assert_committed(
		&reply,
		"ADR 0140 the same write after the bound Reserve refusal",
	);
	let (copies, frames) = frames_of(&node, &descriptor, &meta).await;
	assert_eq!(copies, 64);
	assert_eq!(
		calls(&node),
		vec![(frames as u64, (copies - frames) as u64)]
	);
	assert_eq!(node.slab.verifier_frame_allowance().used(), 0);
	close(node).await;
}
