//! DC-341. Let the control owner admit generation 3 while the data owner
//! still owes almost all of generation 2's reclaim. Observe actual passes.

use super::*;
use crate::node::test_time::{PassTrigger, PassWake, TestTime};
use crate::storage::index::certified_base::{
	BasePagePause, BaseReclaimLimits, StageAttempt, StageRefusal, StagedCandidate,
};
use std::sync::atomic::Ordering;
use tokio::sync::{Notify, Semaphore};

struct Release(Arc<Semaphore>);

impl Drop for Release {
	fn drop(&mut self) {
		self.0.add_permits(1);
	}
}

struct NotifyRelease(Arc<Notify>);

impl Drop for NotifyRelease {
	fn drop(&mut self) {
		self.0.notify_one();
	}
}

struct TickRelease(Arc<PassWake>);

impl Drop for TickRelease {
	fn drop(&mut self) {
		self.0.suppress_ticker_for_test(false);
	}
}

async fn successor(node: &WendelonNode, id: u32) -> Option<[u8; 32]> {
	node.state_machine
		.read_state(move |state| {
			let gens = state.decisions.as_ref()?.generations();
			let pending = gens.pending.as_ref()?;
			(gens.current_gid() == 2
				&& pending.target.predecessor_gid == 2
				&& pending.target.gid == 3
				&& !pending.reports.contains_key(&id))
			.then_some(pending.digest)
		})
		.await
}

// DC-347 RED. Each invocation is one fresh process and one fixed trial.
// The controller is this test body. The maintenance overlap and Raft apply run on
// the same eight-worker runtime. This test is ignored by ordinary full-lib runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "DC-347 real overlap/hash/apply RED trial"]
async fn dc347_a_queued_apply_waits_for_the_real_overlap_hash() {
	dc347_overlap_fixture(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "DC-347 setup only, no measured outcome"]
async fn dc347_overlap_setup_reaches_a_known_queued_apply() {
	dc347_overlap_fixture(true).await;
}

async fn dc347_overlap_fixture(setup_only: bool) {
	use crate::network::data_server::certification::dc347_probe;
	const ROWS: usize = 100_000;
	let stage_start = std::time::Instant::now();
	let stage_gid = std::cell::Cell::new(0u64);
	let stage = |name: &str| {
		if setup_only {
			eprintln!(
				"DC347_SETUP stage={name} base_gid={} elapsed_ms={}",
				stage_gid.get(),
				stage_start.elapsed().as_millis()
			);
		}
	};
	stage("start");
	let time = TestTime::new();
	let cluster = {
		let time = time.clone();
		Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			cfg.parent_decisions_retention_window = Duration::from_secs(604_800);
			None
		})
		.await
	};
	let descriptor = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x51; 16]),
		1,
		"analytics",
		"events",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::TableSpreadProjection(
			crate::schema::TableSpreadLocalityDescriptor {
				spread_factor: 1,
				prefix_bits: 16,
			},
		),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap();
	let leader = super::super::setup_leadership::create_table(
		&cluster,
		&descriptor,
		tokio::time::Instant::now() + BOUND,
	)
	.await;
	let id = *NODES.iter().find(|&&n| n != leader).unwrap();
	let node = cluster.node(id);
	assert_eq!(
		cluster.configs[&id].parent_decisions_retention_window_ms(),
		604_800_000
	);
	let index = node.slab.persistent_index().unwrap();
	index.set_base_reclaim_limits_for_test(BaseReclaimLimits {
		rows_per_page: 2048,
		pages_per_burst: 1,
	});
	for (batch_number, start) in (1..=ROWS).step_by(1024).enumerate() {
		let end = (start + 1024).min(ROWS + 1);
		let rows: Vec<_> = (start..end).map(|key| (key as i64, "a")).collect();
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, rows.len(), uuid_v7()),
				named_rows(&descriptor, &rows),
			)
			.await,
			"DC347 base batch",
		);
		if (batch_number + 1) % 25 == 0 {
			stage(&format!("seed_writes_{}", batch_number + 1));
		}
	}
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let floor = now + 60_000;
	stage("base_seeded");
	jump_floor(&cluster, floor).await;
	let base_gid = tokio::time::timeout(Duration::from_secs(300), async {
		loop {
			let mut agreed = None;
			let mut ready = true;
			for member in NODES {
				let member_node = cluster.node(member);
				let member_index = member_node.slab.persistent_index().unwrap();
				let before = member_index.base_meta().await.unwrap();
				if member_index.base_entries(false).await.unwrap().len() != ROWS
					|| member_index.pending_base_work().await.unwrap()
				{
					ready = false;
					break;
				}
				let expected = before.active_gid;
				let settled = member_node
					.state_machine
					.read_state(move |state| {
						state.decisions.as_ref().is_some_and(|decisions| {
							decisions.generations().pending.is_none()
								&& decisions.generations().current_gid() == expected
						})
					})
					.await;
				let after = member_index.base_meta().await.unwrap();
				if !settled
					|| after.active_gid != expected
					|| agreed.is_some_and(|gid| gid != expected)
				{
					ready = false;
					break;
				}
				agreed = Some(expected);
			}
			if ready {
				if let Some(gid) = agreed {
					break gid;
				}
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC347 full settled base not reached in 300s");
	stage_gid.set(base_gid);
	stage("base_settled");
	let reclaim_gid = base_gid.checked_add(1).unwrap();
	let overlap_gid = base_gid.checked_add(2).unwrap();
	if setup_only {
		let base = index.base_entries(false).await.unwrap();
		let hash_us = tokio::task::spawn_blocking(move || {
			let began = std::time::Instant::now();
			let sums = crate::storage::index::certified_base::chunk_sums(&base);
			std::hint::black_box(sums);
			began.elapsed().as_micros()
		})
		.await
		.unwrap();
		eprintln!(
			"DC347_SETUP stage=hash_premise base_gid={base_gid} hash_us={hash_us} elapsed_ms={}",
			stage_start.elapsed().as_millis()
		);
		assert!(hash_us >= 750_000, "DC347_SETUP_HASH_TOO_SHORT");
	}
	let (reached, arrived) = std::sync::mpsc::channel();
	let (release, resume) = std::sync::mpsc::channel();
	*index.reclaim_page_hold.lock().unwrap() = Some(BasePagePause {
		reached,
		release: resume,
	});
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 1)),
			named_rows(&descriptor, &[(1, "b")]),
		)
		.await,
		"DC347 generation 2",
	);
	jump_floor(&cluster, floor + 120_000).await;
	tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap()
		.expect("DC347 reclaim page parked");
	until_active(&cluster, reclaim_gid).await;
	assert_eq!(
		index.base_meta().await.unwrap().active_gid,
		reclaim_gid,
		"DC347 exact reclaim gid at arm"
	);
	assert!(
		index.pending_base_work().await.unwrap(),
		"DC347 reclaim premise"
	);
	stage("generation2_active");
	let pause = dc347_probe::arm(id, overlap_gid, setup_only);
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 120_001)),
			named_rows(&descriptor, &[(1, "c")]),
		)
		.await,
		"DC347 successor",
	);
	jump_floor(&cluster, floor + 240_000).await;
	tokio::time::timeout(BOUND, async {
		while !node
			.state_machine
			.read_state(move |state| {
				state.decisions.as_ref().is_some_and(|decisions| {
					let gens = decisions.generations();
					gens.current_gid() == reclaim_gid
						&& gens.pending.as_ref().is_some_and(|pending| {
							pending.target.predecessor_gid == reclaim_gid
								&& pending.target.gid == overlap_gid
								&& !pending.reports.contains_key(&id)
						})
				})
			})
			.await
		{
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("DC347 successor target missing");
	assert!(
		index.pending_base_work().await.unwrap(),
		"DC347 overlap admission premise"
	);
	stage("successor_pending");
	release.send(()).expect("DC347 release reclaim");

	let step = node.handles.decision_maintenance_step_for_test().unwrap();
	step.record_for_test();
	tokio::time::timeout(BOUND, async {
		while !pause.entered() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.expect("DC347 overlap read not reached");
	stage("overlap_read_held");
	let (machine, rt) = pause.identity().expect("DC347 held identity");
	assert_eq!(machine, node.state_machine.dc347_lock_id());
	// The one-entry SchemaUpdate is submitted through the real Raft leader.
	let raft = cluster.node(cluster.leader().await).raft.clone();
	let schema = schema_update(&descriptor);
	let applied = tokio::spawn(async move {
		raft.client_write(crate::consensus::WendelonRequest::SchemaUpdate(schema))
			.await
	});
	tokio::time::timeout(BOUND, async {
		while pause.queued().is_none() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.expect("DC347 apply never queued");
	let (queued_index, queued_entries, _, queued_rt) = pause.queued().unwrap();
	assert_eq!(queued_entries, 1, "DC347 one-entry apply premise");
	assert_eq!(queued_rt, rt, "DC347 apply and overlap runtime differ");
	if setup_only {
		// Disarm before releasing the worker. Hash and wait rows are suppressed.
		drop(pause);
		let response = tokio::time::timeout(BOUND, applied)
			.await
			.expect("DC347 setup answer timeout")
			.expect("DC347 setup task")
			.expect("DC347 setup answer");
		assert_eq!(
			response.log_id.index, queued_index,
			"DC347 queued a different entry"
		);
		stage("known_apply_validated");
		for node in cluster.nodes {
			tokio::time::timeout(BOUND, node.shutdown())
				.await
				.expect("DC347 setup shutdown timeout")
				.expect("DC347 setup shutdown");
		}
		stage("complete");
		return;
	}
	pause.release();
	tokio::time::timeout(BOUND, async {
		while !pause.read_released() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("DC347 read never released");
	let read_machine = node.state_machine.clone();
	let following = tokio::spawn(async move {
		let begin = dc347_probe::at_us();
		let runtime = format!("{:?}", tokio::runtime::Handle::current().id());
		eprintln!(
			"DC347_READER phase=start at_us={begin} machine={:x} rt={runtime}",
			read_machine.dc347_lock_id()
		);
		read_machine.read_state(|_| ()).await;
		let end = dc347_probe::at_us();
		eprintln!(
			"DC347_READER phase=end at_us={end} machine={:x} rt={runtime}",
			read_machine.dc347_lock_id()
		);
		(begin, end, runtime)
	});
	let response = tokio::time::timeout(BOUND, applied)
		.await
		.expect("DC347 apply timeout")
		.expect("DC347 apply task")
		.expect("DC347 apply answer");
	eprintln!(
		"DC347_APPLY phase=answered at_us={} machine={machine:x} rt={rt} index={} entries={queued_entries}",
		dc347_probe::at_us(),
		response.log_id.index
	);
	assert_eq!(
		response.log_id.index, queued_index,
		"DC347 queued a different entry"
	);
	let (reader_start, reader_end, reader_rt) = tokio::time::timeout(BOUND, following)
		.await
		.expect("DC347 reader timeout")
		.expect("DC347 reader task");
	assert_eq!(reader_rt, rt, "DC347 following reader runtime differs");
	tokio::time::timeout(BOUND, async {
		while pause.times().3.is_none() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("DC347 hash never ended");
	let (attempt, acquired, hash_begin, hash_end) = pause.times();
	let (attempt, acquired, hash_begin, hash_end) = (
		attempt.expect("DC347 attempt"),
		acquired.expect("DC347 acquired"),
		hash_begin.expect("DC347 hash begin"),
		hash_end.expect("DC347 hash end"),
	);
	let release_at = pause.read_release_at().expect("DC347 read release");
	assert!(
		attempt < release_at && release_at <= hash_begin && hash_begin < hash_end,
		"DC347 timing premise"
	);
	assert!(
		reader_start >= release_at && reader_start < hash_end && reader_end >= acquired,
		"DC347 following reader premise"
	);
	let hash = hash_end - hash_begin;
	let wait = acquired - release_at;
	eprintln!(
		"DC347_TRIAL machine={machine:x} rt={rt} gid={overlap_gid} index={queued_index} entries=1 hash_us={hash} apply_wait_us={wait} reader_start_us={reader_start} reader_end_us={reader_end}"
	);
	drop(release);
	drop(pause);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
	assert!(hash >= 500_000, "DC347_INCONCLUSIVE_SHORT_HASH");
	if wait * 100 >= hash * 80 {
		panic!("DC347_RED_APPLY_WAIT");
	}
	if wait * 100 < hash * 20 {
		eprintln!("DC347_REFUTED");
		return;
	}
	panic!("DC347_INCONCLUSIVE_MIXED");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "ADR 0170 zero-window overlap hash isolation"]
async fn dc347_zero_window_overlap_hash_releases_the_worker() {
	let adr0170_workers =
		crate::storage::sweeper::cpu_worker_observations::Capture::new(&["helper-01"]);

	let setup_only = false;
	use crate::network::data_server::certification::dc347_probe;
	const ROWS: usize = 100_000;
	let stage_start = std::time::Instant::now();
	let stage_gid = std::cell::Cell::new(0u64);
	let stage = |name: &str| {
		if setup_only {
			eprintln!(
				"DC347_SETUP stage={name} base_gid={} elapsed_ms={}",
				stage_gid.get(),
				stage_start.elapsed().as_millis()
			);
		}
	};
	stage("start");
	let time = TestTime::new();
	let cluster = {
		let time = time.clone();
		Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			cfg.parent_decisions_retention_window = Duration::ZERO;
			None
		})
		.await
	};
	let descriptor = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x51; 16]),
		1,
		"analytics",
		"events",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::TableSpreadProjection(
			crate::schema::TableSpreadLocalityDescriptor {
				spread_factor: 1,
				prefix_bits: 16,
			},
		),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap();
	let leader = super::super::setup_leadership::create_table(
		&cluster,
		&descriptor,
		tokio::time::Instant::now() + BOUND,
	)
	.await;
	let id = *NODES.iter().find(|&&n| n != leader).unwrap();
	let node = cluster.node(id);
	assert_eq!(
		cluster.configs[&id].parent_decisions_retention_window_ms(),
		0
	);
	let index = node.slab.persistent_index().unwrap();
	index.set_base_reclaim_limits_for_test(BaseReclaimLimits {
		rows_per_page: 2048,
		pages_per_burst: 1,
	});
	for (batch_number, start) in (1..=ROWS).step_by(1024).enumerate() {
		let end = (start + 1024).min(ROWS + 1);
		let rows: Vec<_> = (start..end).map(|key| (key as i64, "a")).collect();
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, rows.len(), uuid_v7()),
				named_rows(&descriptor, &rows),
			)
			.await,
			"DC347 base batch",
		);
		if (batch_number + 1) % 25 == 0 {
			stage(&format!("seed_writes_{}", batch_number + 1));
		}
	}
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let floor = now + 60_000;
	stage("base_seeded");
	jump_floor(&cluster, floor).await;
	let base_gid = tokio::time::timeout(Duration::from_secs(300), async {
		loop {
			let mut agreed = None;
			let mut ready = true;
			for member in NODES {
				let member_node = cluster.node(member);
				let member_index = member_node.slab.persistent_index().unwrap();
				let before = member_index.base_meta().await.unwrap();
				if member_index.base_entries(false).await.unwrap().len() != ROWS
					|| member_index.pending_base_work().await.unwrap()
				{
					ready = false;
					break;
				}
				let expected = before.active_gid;
				let settled = member_node
					.state_machine
					.read_state(move |state| {
						state.decisions.as_ref().is_some_and(|decisions| {
							decisions.generations().pending.is_none()
								&& decisions.generations().current_gid() == expected
						})
					})
					.await;
				let after = member_index.base_meta().await.unwrap();
				if !settled
					|| after.active_gid != expected
					|| agreed.is_some_and(|gid| gid != expected)
				{
					ready = false;
					break;
				}
				agreed = Some(expected);
			}
			if ready {
				if let Some(gid) = agreed {
					break gid;
				}
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC347 full settled base not reached in 300s");
	stage_gid.set(base_gid);
	stage("base_settled");
	let reclaim_gid = base_gid.checked_add(1).unwrap();
	let overlap_gid = base_gid.checked_add(2).unwrap();
	if setup_only {
		let base = index.base_entries(false).await.unwrap();
		let hash_us = tokio::task::spawn_blocking(move || {
			let began = std::time::Instant::now();
			let sums = crate::storage::index::certified_base::chunk_sums(&base);
			std::hint::black_box(sums);
			began.elapsed().as_micros()
		})
		.await
		.unwrap();
		eprintln!(
			"DC347_SETUP stage=hash_premise base_gid={base_gid} hash_us={hash_us} elapsed_ms={}",
			stage_start.elapsed().as_millis()
		);
		assert!(hash_us >= 750_000, "DC347_SETUP_HASH_TOO_SHORT");
	}
	let (reached, arrived) = std::sync::mpsc::channel();
	let (release, resume) = std::sync::mpsc::channel();
	*index.reclaim_page_hold.lock().unwrap() = Some(BasePagePause {
		reached,
		release: resume,
	});
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 1)),
			named_rows(&descriptor, &[(1, "b")]),
		)
		.await,
		"DC347 generation 2",
	);
	jump_floor(&cluster, floor + 120_000).await;
	tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap()
		.expect("DC347 reclaim page parked");
	until_active(&cluster, reclaim_gid).await;
	assert_eq!(
		index.base_meta().await.unwrap().active_gid,
		reclaim_gid,
		"DC347 exact reclaim gid at arm"
	);
	assert!(
		index.pending_base_work().await.unwrap(),
		"DC347 reclaim premise"
	);
	stage("generation2_active");
	let pause = dc347_probe::arm_zero(id, overlap_gid, false);
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 120_001)),
			named_rows(&descriptor, &[(1, "c")]),
		)
		.await,
		"DC347 successor",
	);
	jump_floor(&cluster, floor + 240_000).await;
	tokio::time::timeout(BOUND, async {
		while !node
			.state_machine
			.read_state(move |state| {
				state.decisions.as_ref().is_some_and(|decisions| {
					let gens = decisions.generations();
					gens.current_gid() == reclaim_gid
						&& gens.pending.as_ref().is_some_and(|pending| {
							pending.target.predecessor_gid == reclaim_gid
								&& pending.target.gid == overlap_gid
								&& !pending.reports.contains_key(&id)
						})
				})
			})
			.await
		{
			tokio::time::sleep(Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("DC347 successor target missing");
	assert!(
		index.pending_base_work().await.unwrap(),
		"DC347 overlap admission premise"
	);
	stage("successor_pending");
	release.send(()).expect("DC347 release reclaim");

	let step = node.handles.decision_maintenance_step_for_test().unwrap();
	step.record_for_test();
	tokio::time::timeout(BOUND, async {
		while !pause.entered() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.expect("DC347 overlap read not reached");
	stage("overlap_read_held");
	let (machine, rt) = pause.identity().expect("DC347 held identity");
	assert_eq!(machine, node.state_machine.dc347_lock_id());
	// The one-entry SchemaUpdate is submitted through the real Raft leader.
	let raft = cluster.node(cluster.leader().await).raft.clone();
	let schema = schema_update(&descriptor);
	let applied = tokio::spawn(async move {
		raft.client_write(crate::consensus::WendelonRequest::SchemaUpdate(schema))
			.await
	});
	tokio::time::timeout(BOUND, async {
		while pause.queued().is_none() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.expect("DC347 apply never queued");
	let (queued_index, queued_entries, _, queued_rt) = pause.queued().unwrap();
	assert_eq!(queued_entries, 1, "DC347 one-entry apply premise");
	assert_eq!(queued_rt, rt, "DC347 apply and overlap runtime differ");
	if setup_only {
		// Disarm before releasing the worker. Hash and wait rows are suppressed.
		drop(pause);
		let response = tokio::time::timeout(BOUND, applied)
			.await
			.expect("DC347 setup answer timeout")
			.expect("DC347 setup task")
			.expect("DC347 setup answer");
		assert_eq!(
			response.log_id.index, queued_index,
			"DC347 queued a different entry"
		);
		stage("known_apply_validated");
		for node in cluster.nodes {
			tokio::time::timeout(BOUND, node.shutdown())
				.await
				.expect("DC347 setup shutdown timeout")
				.expect("DC347 setup shutdown");
		}
		stage("complete");
		return;
	}
	pause.release();
	tokio::time::timeout(BOUND, async {
		while !pause.read_released() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("DC347 read never released");
	let read_machine = node.state_machine.clone();
	let following = tokio::spawn(async move {
		let begin = dc347_probe::at_us();
		let runtime = format!("{:?}", tokio::runtime::Handle::current().id());
		eprintln!(
			"DC347_READER phase=start at_us={begin} machine={:x} rt={runtime}",
			read_machine.dc347_lock_id()
		);
		read_machine.read_state(|_| ()).await;
		let end = dc347_probe::at_us();
		eprintln!(
			"DC347_READER phase=end at_us={end} machine={:x} rt={runtime}",
			read_machine.dc347_lock_id()
		);
		(begin, end, runtime)
	});
	let response = tokio::time::timeout(BOUND, applied)
		.await
		.expect("DC347 apply timeout")
		.expect("DC347 apply task")
		.expect("DC347 apply answer");
	eprintln!(
		"DC347_APPLY phase=answered at_us={} machine={machine:x} rt={rt} index={} entries={queued_entries}",
		dc347_probe::at_us(),
		response.log_id.index
	);
	assert_eq!(
		response.log_id.index, queued_index,
		"DC347 queued a different entry"
	);
	let (reader_start, reader_end, reader_rt) = tokio::time::timeout(BOUND, following)
		.await
		.expect("DC347 reader timeout")
		.expect("DC347 reader task");
	assert_eq!(reader_rt, rt, "DC347 following reader runtime differs");
	tokio::time::timeout(BOUND, async {
		while pause.times().3.is_none() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("DC347 hash never ended");
	let (attempt, acquired, hash_begin, hash_end) = pause.times();
	let (attempt, acquired, hash_begin, hash_end) = (
		attempt.expect("DC347 attempt"),
		acquired.expect("DC347 acquired"),
		hash_begin.expect("DC347 hash begin"),
		hash_end.expect("DC347 hash end"),
	);
	let release_at = pause.read_release_at().expect("DC347 read release");
	assert!(
		attempt < release_at && release_at <= hash_begin && hash_begin < hash_end,
		"DC347 timing premise"
	);
	assert!(
		reader_start >= release_at && reader_start < hash_end && reader_end >= acquired,
		"DC347 following reader premise"
	);
	let hash = hash_end - hash_begin;
	let wait = acquired - release_at;
	eprintln!(
		"DC347_TRIAL machine={machine:x} rt={rt} gid={overlap_gid} index={queued_index} entries=1 hash_us={hash} apply_wait_us={wait} reader_start_us={reader_start} reader_end_us={reader_end}"
	);
	drop(release);
	drop(pause);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
	assert!(hash >= 500_000, "DC347_INCONCLUSIVE_SHORT_HASH");
	if wait * 100 >= hash * 80 {
		panic!("DC347_RED_APPLY_WAIT");
	}
	if wait * 100 < hash * 20 {
		adr0170_workers.assert_handoffs();
		eprintln!("DC347_REFUTED");
		return;
	}
	panic!("DC347_INCONCLUSIVE_MIXED");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "ADR 0170 real serial hash/apply worker-progress control"]
async fn dc347_a_queued_apply_progresses_during_the_serial_hash() {
	dc347_serial_fixture(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "ADR 0170 zero-window serial hash isolation"]
async fn dc347_zero_window_serial_hash_releases_the_worker() {
	dc347_serial_fixture(true).await;
}
async fn dc347_serial_fixture(zero_window: bool) {
	let setup_only = false;
	let site_progress = zero_window
		.then(|| crate::storage::sweeper::cpu_worker_observations::Capture::new(&["helper-05"]));
	use crate::network::data_server::certification::dc347_probe;
	const ROWS: usize = 100_000;
	let stage_start = std::time::Instant::now();
	let stage_gid = std::cell::Cell::new(0u64);
	let stage = |name: &str| {
		if setup_only {
			eprintln!(
				"DC347_SETUP stage={name} base_gid={} elapsed_ms={}",
				stage_gid.get(),
				stage_start.elapsed().as_millis()
			);
		}
	};
	stage("start");
	let time = TestTime::new();
	let cluster = {
		let time = time.clone();
		Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			cfg.parent_decisions_retention_window = if zero_window {
				Duration::ZERO
			} else {
				Duration::from_secs(604_800)
			};
			None
		})
		.await
	};
	let descriptor = TableSchemaDescriptor::new_with_layout(
		TableObjectId::new([0x51; 16]),
		1,
		"analytics",
		"events",
		&Schema::new(vec![
			Field::new("id", DataType::Int64, false),
			Field::new("v", DataType::Utf8, true),
		]),
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		crate::schema::LocalityPolicy::TableSpreadProjection(
			crate::schema::TableSpreadLocalityDescriptor {
				spread_factor: 1,
				prefix_bits: 16,
			},
		),
		RecordLayoutPolicy::MultiRow(crate::schema::MultiRowLayoutDescriptor::default()),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.unwrap();
	let leader = super::super::setup_leadership::create_table(
		&cluster,
		&descriptor,
		tokio::time::Instant::now() + BOUND,
	)
	.await;
	let id = *NODES.iter().find(|&&n| n != leader).unwrap();
	let node = cluster.node(id);
	assert_eq!(
		cluster.configs[&id].parent_decisions_retention_window_ms(),
		if zero_window { 0 } else { 604_800_000 }
	);
	let index = node.slab.persistent_index().unwrap();
	index.set_base_reclaim_limits_for_test(BaseReclaimLimits {
		rows_per_page: 2048,
		pages_per_burst: 1,
	});
	for (batch_number, start) in (1..=ROWS).step_by(1024).enumerate() {
		let end = (start + 1024).min(ROWS + 1);
		let rows: Vec<_> = (start..end).map(|key| (key as i64, "a")).collect();
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, rows.len(), uuid_v7()),
				named_rows(&descriptor, &rows),
			)
			.await,
			"DC347 base batch",
		);
		if (batch_number + 1) % 25 == 0 {
			stage(&format!("seed_writes_{}", batch_number + 1));
		}
	}
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let floor = now + 60_000;
	stage("base_seeded");
	jump_floor(&cluster, floor).await;
	let base_gid = tokio::time::timeout(Duration::from_secs(300), async {
		loop {
			let mut agreed = None;
			let mut ready = true;
			for member in NODES {
				let member_node = cluster.node(member);
				let member_index = member_node.slab.persistent_index().unwrap();
				let before = member_index.base_meta().await.unwrap();
				if member_index.base_entries(false).await.unwrap().len() != ROWS
					|| member_index.pending_base_work().await.unwrap()
				{
					ready = false;
					break;
				}
				let expected = before.active_gid;
				let settled = member_node
					.state_machine
					.read_state(move |state| {
						state.decisions.as_ref().is_some_and(|decisions| {
							decisions.generations().pending.is_none()
								&& decisions.generations().current_gid() == expected
						})
					})
					.await;
				let after = member_index.base_meta().await.unwrap();
				if !settled
					|| after.active_gid != expected
					|| agreed.is_some_and(|gid| gid != expected)
				{
					ready = false;
					break;
				}
				agreed = Some(expected);
			}
			if ready {
				if let Some(gid) = agreed {
					break gid;
				}
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("DC347 full settled base not reached in 300s");
	stage_gid.set(base_gid);
	stage("base_settled");
	let reclaim_gid = base_gid.checked_add(1).unwrap();
	let overlap_gid = reclaim_gid;
	if setup_only {
		let base = index.base_entries(false).await.unwrap();
		let hash_us = tokio::task::spawn_blocking(move || {
			let began = std::time::Instant::now();
			let sums = crate::storage::index::certified_base::chunk_sums(&base);
			std::hint::black_box(sums);
			began.elapsed().as_micros()
		})
		.await
		.unwrap();
		eprintln!(
			"DC347_SETUP stage=hash_premise base_gid={base_gid} hash_us={hash_us} elapsed_ms={}",
			stage_start.elapsed().as_millis()
		);
		assert!(hash_us >= 750_000, "DC347_SETUP_HASH_TOO_SHORT");
	}
	assert_eq!(index.base_meta().await.unwrap().active_gid, base_gid);
	let pause = if zero_window {
		dc347_probe::arm_zero(id, reclaim_gid, true)
	} else {
		dc347_probe::arm(id, reclaim_gid, false)
	};
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 1)),
			named_rows(&descriptor, &[(1, "b")]),
		)
		.await,
		"DC347 serial successor",
	);
	jump_floor(&cluster, floor + 120_000).await;

	let step = node.handles.decision_maintenance_step_for_test().unwrap();
	step.record_for_test();
	tokio::time::timeout(BOUND, async {
		while !pause.entered() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.expect("DC347 overlap read not reached");
	stage("overlap_read_held");
	let (machine, rt) = pause.identity().expect("DC347 held identity");
	assert_eq!(machine, node.state_machine.dc347_lock_id());
	// The one-entry SchemaUpdate is submitted through the real Raft leader.
	let raft = cluster.node(cluster.leader().await).raft.clone();
	let schema = schema_update(&descriptor);
	let applied = tokio::spawn(async move {
		raft.client_write(crate::consensus::WendelonRequest::SchemaUpdate(schema))
			.await
	});
	tokio::time::timeout(BOUND, async {
		while pause.queued().is_none() {
			tokio::time::sleep(Duration::from_millis(2)).await;
		}
	})
	.await
	.expect("DC347 apply never queued");
	let (queued_index, queued_entries, _, queued_rt) = pause.queued().unwrap();
	assert_eq!(queued_entries, 1, "DC347 one-entry apply premise");
	assert_eq!(queued_rt, rt, "DC347 apply and overlap runtime differ");
	if setup_only {
		// Disarm before releasing the worker. Hash and wait rows are suppressed.
		drop(pause);
		let response = tokio::time::timeout(BOUND, applied)
			.await
			.expect("DC347 setup answer timeout")
			.expect("DC347 setup task")
			.expect("DC347 setup answer");
		assert_eq!(
			response.log_id.index, queued_index,
			"DC347 queued a different entry"
		);
		stage("known_apply_validated");
		for node in cluster.nodes {
			tokio::time::timeout(BOUND, node.shutdown())
				.await
				.expect("DC347 setup shutdown timeout")
				.expect("DC347 setup shutdown");
		}
		stage("complete");
		return;
	}
	pause.release();
	tokio::time::timeout(BOUND, async {
		while !pause.read_released() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("DC347 read never released");
	let read_machine = node.state_machine.clone();
	let following = tokio::spawn(async move {
		let begin = dc347_probe::at_us();
		let runtime = format!("{:?}", tokio::runtime::Handle::current().id());
		eprintln!(
			"DC347_READER phase=start at_us={begin} machine={:x} rt={runtime}",
			read_machine.dc347_lock_id()
		);
		read_machine.read_state(|_| ()).await;
		let end = dc347_probe::at_us();
		eprintln!(
			"DC347_READER phase=end at_us={end} machine={:x} rt={runtime}",
			read_machine.dc347_lock_id()
		);
		(begin, end, runtime)
	});
	let response = tokio::time::timeout(BOUND, applied)
		.await
		.expect("DC347 apply timeout")
		.expect("DC347 apply task")
		.expect("DC347 apply answer");
	eprintln!(
		"DC347_APPLY phase=answered at_us={} machine={machine:x} rt={rt} index={} entries={queued_entries}",
		dc347_probe::at_us(),
		response.log_id.index
	);
	assert_eq!(
		response.log_id.index, queued_index,
		"DC347 queued a different entry"
	);
	let (reader_start, reader_end, reader_rt) = tokio::time::timeout(BOUND, following)
		.await
		.expect("DC347 reader timeout")
		.expect("DC347 reader task");
	assert_eq!(reader_rt, rt, "DC347 following reader runtime differs");
	tokio::time::timeout(BOUND, async {
		while pause.times().3.is_none() {
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
	})
	.await
	.expect("DC347 hash never ended");
	let (attempt, acquired, hash_begin, hash_end) = pause.times();
	let (attempt, acquired, hash_begin, hash_end) = (
		attempt.expect("DC347 attempt"),
		acquired.expect("DC347 acquired"),
		hash_begin.expect("DC347 hash begin"),
		hash_end.expect("DC347 hash end"),
	);
	let release_at = pause.read_release_at().expect("DC347 read release");
	assert!(
		attempt < release_at && release_at <= hash_begin && hash_begin < hash_end,
		"DC347 timing premise"
	);
	assert!(
		reader_start >= release_at && reader_start < hash_end && reader_end >= acquired,
		"DC347 following reader premise"
	);
	let hash = hash_end - hash_begin;
	let wait = acquired - release_at;
	eprintln!(
		"DC347_TRIAL machine={machine:x} rt={rt} gid={overlap_gid} index={queued_index} entries=1 hash_us={hash} apply_wait_us={wait} reader_start_us={reader_start} reader_end_us={reader_end}"
	);
	drop(pause);
	for node in cluster.nodes {
		let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
	}
	assert!(hash >= 500_000, "DC347_INCONCLUSIVE_SHORT_HASH");
	if wait * 100 >= hash * 80 {
		panic!("DC347_SERIAL_APPLY_WAIT");
	}
	if wait * 100 < hash * 20 {
		if let Some(workers) = site_progress {
			workers.assert_handoffs();
		}
		eprintln!("DC347_REFUTED");
		return;
	}
	panic!("DC347_INCONCLUSIVE_MIXED");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pending_successor_builds_read_only_during_reclaim_and_stages_after_drain() {
	let adr0170_workers =
		crate::storage::sweeper::cpu_worker_observations::Capture::new(&["helper-14"]);
	tokio::spawn(async move {
		run_pending_successor(Scenario::Normal).await;
	})
	.await
	.expect("ADR0170 real path worker task");
	adr0170_workers.assert_handoffs();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_successor_build_starts_while_prior_base_reclaims() {
	run_pending_successor(Scenario::Red).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_held_manifest_allows_parked_pages_then_survivors_allow_intent_retirement() {
	run_pending_successor(Scenario::Phases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn revoked_validation_discards_a_completed_overlap_proof() {
	run_pending_successor(Scenario::Revoked).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_superseded_target_discards_a_completed_overlap_proof() {
	run_pending_successor(Scenario::Superseded).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_changed_active_proof_discards_a_completed_overlap_proof() {
	run_pending_successor(Scenario::ChangedBase).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_a_held_manifest_joins_the_overlap_worker() {
	run_pending_successor(Scenario::StopProof).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn aborting_the_data_owner_aborts_its_held_proof_worker() {
	run_pending_successor(Scenario::AbortProof).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_missing_manifest_refuses_read_only_and_repairs_only_after_drain() {
	run_pending_successor(Scenario::MissingManifest).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_unproved_survivor_refuses_read_only_and_repairs_only_after_drain() {
	run_pending_successor(Scenario::UnprovedSurvivor).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stop_during_pending_successor_keeps_the_reclaim_cursor() {
	run_pending_successor(Scenario::StopPage).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pending_marker_read_error_defers_the_successor_and_retries() {
	run_pending_successor(Scenario::MarkerError).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_live_reclaim_page_error_defers_the_successor_and_retries() {
	run_pending_successor(Scenario::PageError).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tuple_read_error_joins_the_worker_and_closes_cleanly() {
	run_pending_successor(Scenario::TupleErrorDrained).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_pending_tuple_error_joins_the_owned_worker_before_the_next_page() {
	run_pending_successor(Scenario::TupleErrorPending).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn revocation_while_the_marker_is_present_joins_the_owned_worker() {
	run_pending_successor(Scenario::RevokePending).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_released_manifest_wakes_the_paused_data_owner_without_a_ticker() {
	run_pending_successor(Scenario::WakeProof).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
	Normal,
	Red,
	Phases,
	Revoked,
	Superseded,
	ChangedBase,
	StopProof,
	AbortProof,
	MissingManifest,
	UnprovedSurvivor,
	StopPage,
	MarkerError,
	PageError,
	TupleErrorPending,
	TupleErrorDrained,
	RevokePending,
	WakeProof,
}

async fn run_pending_successor(scenario: Scenario) {
	use MaintenanceStep as Step;
	let stop_after_first = scenario == Scenario::StopPage;
	let fail_once = scenario == Scenario::MarkerError;
	let fail_page_once = scenario == Scenario::PageError;
	let overlap_red = scenario == Scenario::Red;
	let phase_controls = matches!(
		scenario,
		Scenario::Phases
			| Scenario::Revoked
			| Scenario::Superseded
			| Scenario::ChangedBase
			| Scenario::StopProof
			| Scenario::AbortProof
			| Scenario::TupleErrorPending
			| Scenario::TupleErrorDrained
			| Scenario::RevokePending
			| Scenario::WakeProof
	);
	let revoke_validation = scenario == Scenario::Revoked;
	let supersede_target = scenario == Scenario::Superseded;
	let changed_base = scenario == Scenario::ChangedBase;
	let stop_held_proof = scenario == Scenario::StopProof;
	let abort_held_proof = scenario == Scenario::AbortProof;
	let missing_manifest = scenario == Scenario::MissingManifest;
	let unproved_survivor = scenario == Scenario::UnprovedSurvivor;
	let needs_repair = missing_manifest || unproved_survivor;
	const ROWS: u64 = 12;
	let time = TestTime::new();
	let (mut cluster, leader, descriptor) = {
		let time = time.clone();
		ready_with(Cluster::start_with(move |_, cfg| {
			cfg.test_time = Some(time.clone());
			None
		}))
		.await
	};
	let id = *NODES.iter().find(|&&n| n != leader).unwrap();
	let node = cluster.node(id);
	let index = node.slab.persistent_index().unwrap();
	index.set_base_reclaim_limits_for_test(BaseReclaimLimits {
		rows_per_page: 2,
		pages_per_burst: 1,
	});
	let now = std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.unwrap()
		.as_millis() as u64;
	let floor = now + 60_000;
	for key in 1..=ROWS {
		assert_committed(
			&write_through(
				&cluster,
				leader,
				write_meta(&descriptor, 1, uuid_v7()),
				named_rows(&descriptor, &[(key as i64, "a")]),
			)
			.await,
			"a base row",
		);
	}
	jump_floor(&cluster, floor).await;
	until_active(&cluster, 1).await;
	until_base_reclaimed(&index).await;
	let wakes = time.wakes(id);
	let data = &wakes.data;
	data.completed(data.request(), tokio::time::Instant::now() + BOUND)
		.await
		.unwrap();
	assert_eq!(
		index.base_entries(false).await.unwrap().len(),
		ROWS as usize
	);

	// This one-shot pause runs outside the writer, after the flip and first
	// page commit. Dropping the sender on any failure also releases the page.
	let (reached, arrived) = std::sync::mpsc::channel();
	let (release, resume) = std::sync::mpsc::channel();
	*index.reclaim_page_hold.lock().unwrap() = Some(BasePagePause {
		reached,
		release: resume,
	});
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 1)),
			named_rows(&descriptor, &[(1, "b")]),
		)
		.await,
		"second generation",
	);
	jump_floor(&cluster, floor + 120_000).await;
	tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
		.await
		.unwrap()
		.expect("first parked page");
	until_active(&cluster, 2).await;
	let before_successor = index
		.dc345_visits
		.each_ref()
		.map(|v| v.load(Ordering::SeqCst));
	let cursor = index.parked_cursor_for_test().await.unwrap();
	assert_eq!(cursor, Some((1, 1, 2, ROWS - 2)), "DC341_PARKED_PREMISE");
	let builds_before = node.data_server.certification_work_for_test()[0];
	let joins_before = node
		.data_server
		.decision_peer_for_test()
		.certification_work
		.overlap_stop_joins
		.load(Ordering::Acquire);
	let needs_repair_before = node.data_server.overlap_needs_repair_for_test();
	let mut build_started = node.data_server.certification_build_started_for_test();
	let proof_holds = phase_controls.then(|| {
		let (manifest_reached, manifest_release) = node
			.data_server
			.pause_coordinator_for_test(PauseStage::CertificationBetweenProofs);
		let (survivor_reached, survivor_release) = node
			.data_server
			.pause_coordinator_for_test(PauseStage::CertificationEarlyProofsMade);
		(
			manifest_reached,
			NotifyRelease(manifest_release),
			survivor_reached,
			NotifyRelease(survivor_release),
		)
	});
	if unproved_survivor {
		// Isolate the new child in a slab so dropping its local proof does
		// not also remove the already validated active base.
		let _ = node.slab.force_seal_active_for_test().await;
	}
	assert_committed(
		&write_through(
			&cluster,
			cluster.leader().await,
			write_meta(&descriptor, 1, uuid_v7_at(floor + 120_001)),
			named_rows(&descriptor, &[(1, "c")]),
		)
		.await,
		"successor",
	);
	until_copies_sent(&cluster).await;
	let missing_child = if missing_manifest {
		let intent = super::super::complete_intents(&index)
			.await
			.into_iter()
			.max_by_key(|intent| intent.rsv)
			.expect("DC341_MISSING_MANIFEST_PREMISE");
		index
			.drop_parent_intent_for_test(intent.rsv, intent.ordinal)
			.await
			.unwrap();
		assert!(
			index
				.raw_parent_intent_for_test(intent.rsv, intent.ordinal)
				.await
				.unwrap()
				.is_none(),
			"DC341_MISSING_MANIFEST_REMOVED"
		);
		Some((intent.rsv, intent.ordinal))
	} else {
		None
	};
	if unproved_survivor {
		let intent = super::super::complete_intents(&index)
			.await
			.into_iter()
			.max_by_key(|intent| intent.rsv)
			.expect("DC341_UNPROVED_SURVIVOR_PREMISE");
		let version = intent.manifest[0];
		let _ = node.slab.force_seal_active_for_test().await;
		let locations = node
			.slab
			.version_locations(
				crate::schema::TenantId::ZERO,
				crate::schema::Identity::new(version.key_identity),
				version.hlc,
			)
			.unwrap();
		assert!(!locations.is_empty(), "DC341_SURVIVOR_LOCATION_PREMISE");
		let mut slabs = Vec::new();
		for location in locations {
			if !slabs.contains(&location.slab_id) {
				slabs.push(location.slab_id);
			}
		}
		for slab in slabs {
			assert!(
				node.slab.drop_sealed_store_for_test(slab).await,
				"DC341_SURVIVOR_BACKING_REMOVED"
			);
		}
	}
	jump_floor(&cluster, floor + 240_000).await;
	let target = tokio::time::timeout(BOUND, async {
		loop {
			if let Some(target) = successor(node, id).await {
				break target;
			}
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("DC341_SUCCESSOR_PREMISE");
	assert!(
		node.data_server
			.base_validated_for_test()
			.load(Ordering::Acquire)
	);
	assert!(
		!node
			.data_server
			.decision_peer_for_test()
			.hold_certification
			.load(Ordering::Acquire)
	);
	let meta = index.base_meta().await.unwrap();
	assert_eq!(meta.active_gid, 2);
	assert!(meta.staged.is_none());
	let direct = index
		.stage_base(
			StagedCandidate {
				gid: 3,
				target_digest: target,
				predecessor_gid: 2,
				chunks: Vec::new(),
				oldest_visible: None,
				aged: None,
			},
			Vec::new(),
			Vec::new(),
		)
		.await
		.unwrap();
	assert_eq!(
		direct,
		Err(StageRefusal::PendingReclaim),
		"DC341_DIRECT_STAGE_GUARD"
	);
	assert_eq!(index.base_meta().await.unwrap(), meta);
	assert_eq!(
		index.parked_cursor_for_test().await.unwrap(),
		Some((1, 1, 2, ROWS - 2))
	);
	let word = node.handles.decision_maintenance_step_for_test().unwrap();
	word.record_for_test();
	let outcomes = index
		.write_tx_budget
		.stage_attempts
		.get_or_init(Default::default);
	let passes = data.watch_reclaim();
	passes.lock().unwrap().clear();
	let (mut entered, gate) = data.hold_after_next_pass();
	let mut guard = Release(gate);
	release.send(()).unwrap();

	// The first window starts in activation. The next three are full requeues
	// in the overlap control, each committing another two parked rows.
	// A ticket can repeat, so use the ordinal of each held PassEnd.
	let mut start = 0;
	let mut attempts = 0;
	let observed_passes = if phase_controls {
		6
	} else if overlap_red {
		4
	} else {
		3
	};
	for ordinal in 1..=observed_passes {
		tokio::time::timeout(BOUND, entered.acquire())
			.await
			.expect("data pass ended")
			.unwrap()
			.forget();
		let trace = word.trace_for_test();
		let steps = &trace[start..];
		assert_eq!(steps.last(), Some(&Step::PassEnd));
		assert_eq!(steps.iter().filter(|&&s| s == Step::PassEnd).count(), 1);
		start = trace.len();
		if ordinal == 1 {
			if needs_repair {
				tokio::time::timeout(BOUND, async {
					while node.data_server.overlap_needs_repair_for_test() == needs_repair_before {
						tokio::task::yield_now().await;
					}
				})
				.await
				.expect("DC341_READ_ONLY_NEEDS_REPAIR");
				assert!(index.base_meta().await.unwrap().staged.is_none());
			}
			if let Some((manifest_reached, _, _, _)) = &proof_holds {
				tokio::time::timeout(BOUND, manifest_reached.notified())
					.await
					.expect("DC341_MANIFEST_HOLD_REACHED");
				if stop_held_proof {
					let (_, manifest_release, _, _) = proof_holds.as_ref().unwrap();
					let mut stop = node.data_server.decision_maintenance_stop();
					drop(guard);
					let mut closing = Box::pin(cluster.close_with_result(id));
					tokio::select! {
						result = &mut closing => panic!("DC341_HELD_PROOF_STOP_PREMATURE: {result:?}"),
						observed = stop.wait_for(|stopped| *stopped) => {
							observed.expect("stop signal");
						},
					}
					manifest_release.0.notify_one();
					let (result, clean) = tokio::time::timeout(BOUND, closing)
						.await
						.expect("DC341_HELD_PROOF_STOP_BOUNDED");
					result.unwrap();
					assert!(clean, "DC341_HELD_PROOF_STOP_CLEAN");
					assert!(
						index.try_retire_proofs().is_some(),
						"DC341_STOP_DROPS_PROOF_GUARDS"
					);
					drop(index);
					for node in cluster.nodes {
						tokio::time::timeout(BOUND, node.shutdown())
							.await
							.unwrap()
							.unwrap();
					}
					return;
				}
				assert_committed(
					&write_through(
						&cluster,
						cluster.leader().await,
						write_meta(&descriptor, 1, uuid_v7_at(floor + 240_001)),
						named_rows(&descriptor, &[(13, "fresh")]),
					)
					.await,
					"a fresh parent while manifest proof is held",
				);
			}
		}
		let pass = *passes.lock().unwrap().last().unwrap();
		if ordinal > 1 {
			assert_eq!(
				pass.trigger,
				if fail_page_once && ordinal == 3 {
					PassTrigger::Tick
				} else {
					PassTrigger::Requeue
				},
				"DC341_RECLAIM_ERROR_TICKER_FALLBACK"
			);
			assert_eq!(pass.pages(), u64::from(!fail_page_once || ordinal != 2));
			assert!(steps.contains(&Step::CertifyActivate));
		}
		let cursor = index.parked_cursor_for_test().await.unwrap();
		let page = ordinal - u64::from(fail_page_once && ordinal > 1);
		assert_eq!(cursor, Some((1, page, page * 2, ROWS - page * 2)));
		if abort_held_proof && ordinal == 4 {
			assert_eq!(cursor, Some((1, 4, 8, 4)), "DC341_ABORT_CHECKPOINT4");
			assert!(
				index.try_retire_proofs().is_none(),
				"DC341_ABORT_PROOF_HELD"
			);
			// The abort comes first: a released owner could commit another page before it.
			let owner = node
				.handles
				.decision_maintenance
				.as_ref()
				.expect("DC341_DATA_OWNER_TASK");
			owner.abort();
			drop(guard);
			tokio::time::timeout(BOUND, async {
				while !owner.is_finished() {
					tokio::task::yield_now().await;
				}
			})
			.await
			.expect("DC341_ABORT_OWNER_BOUNDED");
			tokio::time::timeout(BOUND, async {
				while index.try_retire_proofs().is_none() {
					tokio::task::yield_now().await;
				}
			})
			.await
			.expect("DC341_ABORT_DROPS_GUARDS");
			drop(index);
			let (result, clean) = tokio::time::timeout(BOUND, cluster.close_with_result(id))
				.await
				.expect("DC341_ABORT_CLOSE_BOUNDED");
			assert!(result.is_err() || !clean, "DC341_ABORT_CANNOT_CLOSE_CLEAN");
			let reopened = crate::storage::index::PersistentLocalIndex::open(
				crate::storage::index::persistent_index_path(&cluster.configs[&id].data_dir),
			)
			.await
			.unwrap();
			assert_eq!(reopened.base_meta().await.unwrap().active_gid, 2);
			assert_eq!(
				reopened.parked_cursor_for_test().await.unwrap(),
				cursor,
				"DC341_ABORT_REOPEN_DURABLE_CHECKPOINT"
			);
			assert!(reopened.pending_base_work().await.unwrap());
			drop(reopened);
			cluster.reopen(id).await;
			let restarted = cluster.node(id);
			assert!(
				restarted.recovered_after_unclean_shutdown(),
				"DC341_ABORT_REOPEN_UNCLEAN"
			);
			let reopened_index = restarted.slab.persistent_index().unwrap();
			until_base_reclaimed(&reopened_index).await;
			until_active(&cluster, 3).await;
			assert_eq!(
				reopened_index.base_meta().await.unwrap().active_gid,
				3,
				"DC341_ABORT_REOPEN_SUCCESSOR_CERTIFIED"
			);
			for node in cluster.nodes {
				let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
			}
			return;
		}
		assert_eq!(successor(node, id).await, Some(target));
		let meta = index.base_meta().await.unwrap();
		assert_eq!(meta.active_gid, 2);
		assert!(meta.staged.is_none());
		let phases: Vec<_> = steps
			.iter()
			.copied()
			.filter(|s| {
				matches!(
					s,
					Step::CertifyClosedSet
						| Step::CertifyBuild
						| Step::CertifyStage
						| Step::CertifyReport
				)
			})
			.collect();
		let result = std::mem::take(&mut *outcomes.lock().unwrap());
		eprintln!(
			"DC341_PASS node={id} pass={ordinal} active=2 successor=3 cursor={cursor:?} trigger={:?} phases={phases:?} results={result:?}",
			pass.trigger
		);
		if overlap_red || phase_controls {
			assert!(
				!phases.contains(&Step::CertifyStage)
					&& !phases.contains(&Step::CertifyReport)
					&& result.is_empty(),
				"DC341_OVERLAP_NO_PUBLICATION"
			);
		} else if !phases.is_empty() || !result.is_empty() {
			assert_eq!(
				phases,
				[
					Step::CertifyClosedSet,
					Step::CertifyBuild,
					Step::CertifyStage
				],
				"DC341_PHASE_PREMISE"
			);
			assert_eq!(
				result,
				[StageAttempt {
					gid: 3,
					target,
					result: Err(StageRefusal::PendingReclaim)
				}],
				"DC341_REFUSAL_PREMISE"
			);
			attempts += 1;
		}
		if stop_after_first {
			assert_eq!(ordinal, 1);
			let (held, arrived) = std::sync::mpsc::channel();
			let (release_page, resume) = std::sync::mpsc::channel();
			*index.reclaim_page_hold.lock().unwrap() = Some(BasePagePause {
				reached: held,
				release: resume,
			});
			let mut stop = node.data_server.decision_maintenance_stop();
			drop(guard);
			tokio::task::spawn_blocking(move || arrived.recv_timeout(BOUND))
				.await
				.unwrap()
				.expect("second reclaim page held");
			assert_eq!(
				index.parked_cursor_for_test().await.unwrap(),
				Some((1, 2, 4, 8)),
				"DC341_STOP_HELD_PAGE_COMMITTED"
			);
			drop(index);
			let mut closing = Box::pin(cluster.close_with_result(id));
			tokio::select! {
				result = &mut closing => panic!("DC341_STOP_PREMATURE: {result:?}"),
				observed = stop.wait_for(|stopped| *stopped) => {
					observed.expect("stop signal");
				},
			}
			assert!(*stop.borrow(), "DC341_STOP_WHILE_PAGE_HELD");
			tokio::select! {
				result = &mut closing => panic!("DC341_STOP_PREMATURE: {result:?}"),
				_ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {},
			}
			release_page.send(()).unwrap();
			let (result, clean) = tokio::time::timeout(BOUND, closing)
				.await
				.expect("DC341_STOP_BOUNDED");
			result.unwrap();
			assert!(clean, "DC341_STOP_CLEAN");
			let after = passes.lock().unwrap().clone();
			assert_eq!(after.len(), 2, "DC341_STOP_NO_NEXT_BURST");
			assert_eq!(after[1].trigger, PassTrigger::Requeue);
			assert_eq!(after[1].pages(), 1);
			assert!(after[1].after.pending_pages >= 1, "DC341_STOP_DURABLE_DEBT");
			let stopped_steps = word.trace_for_test();
			assert_eq!(
				stopped_steps
					.iter()
					.filter(|&&step| step == Step::PassEnd)
					.count(),
				2,
				"DC341_STOP_NO_FURTHER_PASS"
			);
			assert!(
				!stopped_steps[start..].iter().any(|step| matches!(
					step,
					Step::CertifyClosedSet
						| Step::CertifyBuild
						| Step::CertifyStage
						| Step::CertifyReport
				)),
				"DC341_STOP_NO_SUCCESSOR_PHASE"
			);
			eprintln!(
				"DC341_STOP node={id} held_page=2 stop_before_release=true clean=true passes=2 successor_phases=0"
			);
			let reopened = crate::storage::index::PersistentLocalIndex::open(
				crate::storage::index::persistent_index_path(&cluster.configs[&id].data_dir),
			)
			.await
			.unwrap();
			assert_eq!(reopened.base_meta().await.unwrap().active_gid, 2);
			assert_eq!(
				reopened.parked_cursor_for_test().await.unwrap(),
				Some((1, 2, 4, 8))
			);
			assert!(reopened.pending_base_work().await.unwrap());
			reopened.fail_reclaim_before_page.store(3, Ordering::SeqCst);
			assert!(
				reopened.reclaim_base_burst(1).await.is_err(),
				"DC341_RECLAIM_PAGE_ERROR"
			);
			assert_eq!(
				reopened.parked_cursor_for_test().await.unwrap(),
				Some((1, 2, 4, 8))
			);
			let deadline = tokio::time::Instant::now() + BOUND;
			while reopened.pending_base_work().await.unwrap() {
				assert!(tokio::time::Instant::now() < deadline, "DC341_REOPEN_DRAIN");
				reopened.reclaim_base_burst(1).await.unwrap();
			}
			assert_eq!(reopened.parked_cursor_for_test().await.unwrap(), None);
			drop(reopened);
			for node in cluster.nodes {
				tokio::time::timeout(BOUND, node.shutdown())
					.await
					.unwrap()
					.unwrap();
			}
			return;
		}
		if fail_page_once && ordinal == 1 {
			index.fail_reclaim_before_page.store(2, Ordering::SeqCst);
		}
		if fail_page_once && ordinal == 2 {
			assert_eq!(
				index.fail_reclaim_before_page.load(Ordering::SeqCst),
				0,
				"DC341_LIVE_PAGE_ERROR_REACHED"
			);
			assert!(
				phases.is_empty() && result.is_empty(),
				"DC341_PAGE_ERROR_NO_BUILD"
			);
			eprintln!("DC341_LIVE_PAGE_ERROR node={id} pass=2 cursor={cursor:?} no_build=true");
		}
		if fail_once && ordinal == 1 {
			node.data_server
				.decision_peer_for_test()
				.dc341_fail_pending_read_once
				.store(true, Ordering::Release);
		}
		if fail_once && ordinal == 2 {
			assert!(
				!node
					.data_server
					.decision_peer_for_test()
					.dc341_fail_pending_read_once
					.load(Ordering::Acquire),
				"DC341_MARKER_READ_ERROR_NOT_REACHED"
			);
			eprintln!("DC341_MARKER_READ_ERROR node={id} pass=2 cursor={cursor:?} no_build=true");
		}
		if ordinal == 1
			&& matches!(
				scenario,
				Scenario::TupleErrorPending | Scenario::RevokePending
			) {
			let (_, manifest_release, _, survivor_release) = proof_holds.as_ref().unwrap();
			if scenario == Scenario::RevokePending {
				manifest_release.0.notify_one();
				tokio::time::timeout(BOUND, proof_holds.as_ref().unwrap().2.notified())
					.await
					.expect("DC341_REVOKE_SURVIVOR_HELD");
			}
			let step_hold = (scenario == Scenario::RevokePending).then(|| {
				node.data_server
					.pause_coordinator_for_test(PauseStage::CertificationStep)
			});
			let next = data.hold_after_next_pass();
			let completed = next.0;
			let held = Release(next.1);
			assert!(index.pending_base_work().await.unwrap());
			assert!(
				index.try_retire_proofs().is_none(),
				"DC341_PENDING_PROOF_HELD"
			);
			if scenario == Scenario::TupleErrorPending {
				node.data_server
					.decision_peer_for_test()
					.dc341_fail_tuple_read_once
					.store(true, Ordering::Release);
			}
			drop(guard);
			if let Some((reached, release)) = step_hold {
				tokio::time::timeout(BOUND, reached.notified())
					.await
					.expect("DC341_PENDING_REVOKE_STEP");
				assert!(index.pending_base_work().await.unwrap());
				node.data_server
					.base_validated_for_test()
					.store(false, Ordering::Release);
				survivor_release.0.notify_one();
				release.notify_one();
			} else {
				manifest_release.0.notify_one();
				survivor_release.0.notify_one();
			}
			tokio::time::timeout(BOUND, completed.acquire())
				.await
				.expect("DC341_PENDING_PROOF_ERROR_PASS")
				.unwrap()
				.forget();
			assert!(
				index.pending_base_work().await.unwrap(),
				"DC341_PENDING_BRANCH_MARKER"
			);
			assert!(
				index.try_retire_proofs().is_some(),
				"DC341_PENDING_WORKER_JOINED"
			);
			assert_eq!(
				node.data_server
					.decision_peer_for_test()
					.certification_work
					.overlap_stop_joins
					.load(Ordering::Acquire),
				joins_before + 1,
				"DC341_PENDING_WORKER_STOP_JOIN_COMPLETED"
			);
			assert_eq!(
				node.data_server.certification_work_for_test()[0],
				builds_before + 1,
				"DC341_PENDING_NO_REPLACEMENT_WORKER"
			);
			if scenario == Scenario::TupleErrorPending {
				assert!(
					!node
						.data_server
						.decision_peer_for_test()
						.dc341_fail_tuple_read_once
						.load(Ordering::Acquire),
					"DC341_PENDING_TUPLE_ERROR_CONSUMED"
				);
			}
			drop(held);
			drop(index);
			assert!(cluster.close(id).await, "DC341_PENDING_PROOF_CLOSE_CLEAN");
			for node in cluster.nodes {
				tokio::time::timeout(BOUND, node.shutdown())
					.await
					.unwrap()
					.unwrap();
			}
			return;
		}
		if ordinal < observed_passes {
			let next = data.hold_after_next_pass();
			entered = next.0;
			guard = Release(next.1);
		}
	}
	if phase_controls {
		let (manifest_reached, manifest_release, survivor_reached, survivor_release) =
			proof_holds.as_ref().unwrap();
		let _ = manifest_reached;
		assert_eq!(
			index.parked_cursor_for_test().await.unwrap(),
			Some((1, 6, 12, 0))
		);
		let next = data.hold_after_next_pass();
		entered = next.0;
		guard = Release(next.1);
		tokio::time::timeout(BOUND, entered.acquire())
			.await
			.expect("DC341_PROOF_BLOCKED_PASS")
			.unwrap()
			.forget();
		let blocked = *passes.lock().unwrap().last().unwrap();
		assert_eq!(blocked.pages(), 0, "DC341_INTENT_LEASE_BLOCKS_RETIREMENT");
		assert!(index.pending_base_work().await.unwrap());
		assert!(
			index.try_retire_proofs().is_none(),
			"DC341_RESULT_GUARD_HELD"
		);
		if matches!(scenario, Scenario::TupleErrorDrained | Scenario::WakeProof) {
			manifest_release.0.notify_one();
			tokio::time::timeout(BOUND, survivor_reached.notified())
				.await
				.expect("DC341_SURVIVOR_HOLD_REACHED");
			data.suppress_ticker_for_test(true);
			let mut tick_release = Some(TickRelease(data.clone()));
			let (mut step_reached, mut step_release) = node
				.data_server
				.pause_coordinator_for_test(PauseStage::CertificationStep);
			let next = data.hold_after_next_pass();
			let mut completed = next.0;
			let mut held = Release(next.1);
			drop(guard);
			for pass in 0..8 {
				tokio::time::timeout(BOUND, step_reached.notified())
					.await
					.expect("DC341_PROOF_WAKE_WITH_TICKER_DISABLED");
				let cursor = index.parked_cursor_for_test().await.unwrap();
				assert!(
					index.try_retire_proofs().is_none(),
					"DC341_DRAINED_WORKER_OWNED"
				);
				let inject = scenario == Scenario::TupleErrorDrained && cursor.is_none();
				if inject {
					node.data_server
						.decision_peer_for_test()
						.dc341_fail_tuple_read_once
						.store(true, Ordering::Release);
				}
				if inject || scenario == Scenario::WakeProof {
					survivor_release.0.notify_one();
				}
				step_release.notify_one();
				tokio::time::timeout(BOUND, completed.acquire())
					.await
					.expect("DC341_PROOF_WAKE_PASS")
					.unwrap()
					.forget();
				if pass == 0 {
					assert_eq!(
						passes.lock().unwrap().last().unwrap().trigger,
						PassTrigger::ProofWake,
						"DC341_MANIFEST_NOTIFICATION_CAUSED_PASS"
					);
					drop(tick_release.take());
				}
				if inject {
					assert!(
						!node
							.data_server
							.decision_peer_for_test()
							.dc341_fail_tuple_read_once
							.load(Ordering::Acquire),
						"DC341_DRAINED_TUPLE_ERROR_CONSUMED"
					);
					assert!(
						index.try_retire_proofs().is_some(),
						"DC341_DRAINED_ERROR_JOINED"
					);
					assert_eq!(
						node.data_server
							.decision_peer_for_test()
							.certification_work
							.overlap_stop_joins
							.load(Ordering::Acquire),
						joins_before + 1,
						"DC341_DRAINED_WORKER_STOP_JOIN_COMPLETED"
					);
				}
				if inject || scenario == Scenario::WakeProof {
					break;
				}
				let next_step = node
					.data_server
					.pause_coordinator_for_test(PauseStage::CertificationStep);
				step_reached = next_step.0;
				step_release = next_step.1;
				let next_pass = data.hold_after_next_pass();
				completed = next_pass.0;
				let next_held = Release(next_pass.1);
				drop(held);
				held = next_held;
				data.request();
				assert!(pass < 7, "DC341_DRAINED_MARKER_BOUND");
			}
			drop(held);
			drop(tick_release);
			drop(index);
			assert!(cluster.close(id).await, "DC341_PROOF_WAKE_CLOSE_CLEAN");
			for node in cluster.nodes {
				tokio::time::timeout(BOUND, node.shutdown())
					.await
					.unwrap()
					.unwrap();
			}
			return;
		}
		drop(guard);
		manifest_release.0.notify_one();
		tokio::time::timeout(BOUND, survivor_reached.notified())
			.await
			.expect("DC341_SURVIVOR_HOLD_REACHED");
		until_base_reclaimed(&index).await;
		// The pass that cleared the marker validates the base, then waits for the held worker.
		// A validation revoked before that would only be made again, and rightly so.
		tokio::time::timeout(BOUND, async {
			while word.trace_for_test().last() != Some(&Step::CertifyActivate) {
				tokio::time::sleep(std::time::Duration::from_millis(5)).await;
			}
		})
		.await
		.expect("DC341_OWNER_WAITS_FOR_THE_HELD_WORKER");
		assert_eq!(index.parked_cursor_for_test().await.unwrap(), None);
		assert_eq!(successor(node, id).await, Some(target));
		assert!(index.base_meta().await.unwrap().staged.is_none());
		assert!(
			index.try_retire_proofs().is_none(),
			"DC341_RESULT_GUARD_AFTER_DRAIN"
		);
		let guarded_debt = index.debt_page(None, 1024).await.unwrap();
		assert!(!guarded_debt.is_empty(), "DC341_GUARDED_DEBT_PREMISE");
		let (mut retirable_key, mut retirable_record) = guarded_debt[0].clone();
		retirable_key.key_identity = [0xff; 32];
		retirable_record.row_digest = [0xf1; 32];
		retirable_record.source =
			crate::storage::index::certified_base::DebtSource::DisplacedBase { tombstone: false };
		index
			.seed_retirable_debt_for_test(retirable_key, retirable_record)
			.await
			.unwrap();
		assert!(
			index
				.debt_page(None, 1024)
				.await
				.unwrap()
				.iter()
				.any(|(key, _)| *key == retirable_key),
			"DC341_RETIRABLE_DEBT_SEEDED"
		);
		assert_eq!(
			node.data_server.certified_cleanup_step().await.unwrap(),
			0,
			"DC341_CLEANUP_WAITS_FOR_RESULT"
		);
		assert_eq!(
			node.data_server.debt_sweep_step().await.unwrap(),
			0,
			"DC341_DEBT_WAITS_FOR_RESULT"
		);
		assert_eq!(
			node.data_server.sweep_refused_intents().await.unwrap(),
			0,
			"DC341_REFUSED_SWEEP_WAITS_FOR_RESULT"
		);
		assert!(
			!word.trace_for_test()[start..]
				.iter()
				.any(|step| { matches!(step, Step::CertifyStage | Step::CertifyReport) }),
			"DC341_NO_PUBLICATION_WHILE_SURVIVOR_HELD"
		);
		eprintln!(
			"DC341_PHASE_CONTROL node={id} parked=6 manifest_blocked=true survivor_held=true marker_cleared=true staged=none"
		);
		if changed_base {
			let original = index.base_meta().await.unwrap().active_chunks;
			assert!(!original.is_empty(), "DC341_ACTIVE_PROOF_PREMISE");
			index.set_active_chunks_for_test(Vec::new()).await.unwrap();
			let next = data.hold_after_next_pass();
			let completed = next.0;
			let held = Release(next.1);
			survivor_release.0.notify_one();
			tokio::time::timeout(BOUND, completed.acquire())
				.await
				.expect("DC341_CHANGED_PROOF_CONSUMED")
				.unwrap()
				.forget();
			assert_eq!(
				node.data_server.certification_work_for_test()[0],
				builds_before + 2,
				"DC341_CHANGED_PROOF_MUST_REBUILD"
			);
			assert!(
				word.trace_for_test()[start..].contains(&Step::CertifyBuild),
				"DC341_CHANGED_PROOF_SERIAL_BUILD"
			);
			index.set_active_chunks_for_test(original).await.unwrap();
			drop(held);
			drop(index);
			for node in cluster.nodes {
				let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
			}
			return;
		}
		if revoke_validation || supersede_target {
			let expected_target = if supersede_target {
				let replacement = node
					.state_machine
					.supersede_pending_target_for_test()
					.await
					.expect("DC341_TARGET_SUPERSEDED");
				assert_ne!(replacement, target);
				replacement
			} else {
				node.data_server
					.base_validated_for_test()
					.store(false, Ordering::Release);
				target
			};
			let next = data.hold_after_next_pass();
			let completed = next.0;
			let held = Release(next.1);
			survivor_release.0.notify_one();
			tokio::time::timeout(BOUND, completed.acquire())
				.await
				.expect("DC341_REVOKED_PROOF_CONSUMED")
				.unwrap()
				.forget();
			if supersede_target {
				let meta = index.base_meta().await.unwrap();
				assert!(
					meta.staged.as_ref().is_none_or(|staged| {
						staged.gid == 4 && staged.target_digest == expected_target
					}),
					"DC341_STALE_TARGET_STAGED: {:?}",
					meta.staged
				);
				assert!(
					!outcomes
						.lock()
						.unwrap()
						.iter()
						.any(|attempt| { attempt.gid == 3 && attempt.target == target }),
					"DC341_STALE_TARGET_STAGE_ATTEMPT"
				);
				assert!(
					!node
						.data_server
						.decision_peer_for_test()
						.dc341_reports
						.lock()
						.unwrap()
						.iter()
						.any(|report| report.body.gid == 3 && report.body.target_digest == target),
					"DC341_STALE_TARGET_REPORTED"
				);
				let pending = node
					.state_machine
					.read_state(|state| {
						state
							.decisions
							.as_ref()
							.and_then(|decisions| decisions.generations().pending.as_ref())
							.map(|pending| pending.digest)
					})
					.await;
				assert_eq!(pending, Some(expected_target));
			} else {
				assert!(
					index.try_retire_proofs().is_some(),
					"DC341_REVOKED_WORKER_RELEASED_GUARDS"
				);
				let _ = node.data_server.sweep_refused_intents().await.unwrap();
				assert!(index.base_meta().await.unwrap().staged.is_none());
				assert_eq!(successor(node, id).await, Some(expected_target));
				assert!(
					!word.trace_for_test()[start..]
						.iter()
						.any(|step| matches!(step, Step::CertifyStage | Step::CertifyReport)),
					"DC341_REVOKED_PROOF_PUBLISHED"
				);
			}
			drop(held);
			drop(index);
			for node in cluster.nodes {
				let result = tokio::time::timeout(BOUND, node.shutdown()).await.unwrap();
				if !supersede_target {
					result.unwrap();
				}
			}
			return;
		}
		survivor_release.0.notify_one();
		until_active(&cluster, 3).await;
		assert_eq!(index.base_meta().await.unwrap().active_gid, 3);
		tokio::time::timeout(BOUND, async {
			loop {
				let after = index.debt_page(None, 1024).await.unwrap();
				if after.iter().all(|(key, _)| *key != retirable_key) {
					break;
				}
				let _ = node.data_server.certified_cleanup_step().await.unwrap();
				let _ = node.data_server.debt_sweep_step().await.unwrap();
				tokio::task::yield_now().await;
			}
		})
		.await
		.expect("DC341_GUARD_RELEASE_RETIRES_DEBT");
		drop(index);
		for node in cluster.nodes {
			tokio::time::timeout(BOUND, node.shutdown())
				.await
				.unwrap()
				.unwrap();
		}
		return;
	}
	if overlap_red {
		let cursor = index.parked_cursor_for_test().await.unwrap();
		assert_eq!(cursor, Some((1, 4, 8, 4)), "DC341_OVERLAP_DURABLE_PAGES");
		assert_eq!(successor(node, id).await, Some(target));
		let meta = index.base_meta().await.unwrap();
		assert_eq!(meta.active_gid, 2);
		assert!(meta.staged.is_none());
		let started = tokio::time::timeout(
			BOUND,
			build_started.wait_for(|count| *count > builds_before),
		)
		.await
		.is_ok();
		assert!(started, "DC341_OVERLAP_BUILD_PENDING");
		let builds_after = node.data_server.certification_work_for_test()[0];
		eprintln!(
			"DC341_OVERLAP node={id} active=2 target=3 cursor={cursor:?} builds_before={builds_before} builds_after={builds_after} staged=none"
		);
		assert!(builds_after > builds_before, "DC341_OVERLAP_BUILD_PENDING");
		drop(guard);
		drop(index);
		for node in cluster.nodes {
			tokio::time::timeout(BOUND, node.shutdown())
				.await
				.expect("DC341_OVERLAP_SHUTDOWN_BOUNDED")
				.unwrap();
		}
		return;
	}
	let mut succeeded = Vec::new();
	for ordinal in 4..=16 {
		let next = data.hold_after_next_pass();
		entered = next.0;
		guard = Release(next.1);
		tokio::time::timeout(BOUND, entered.acquire())
			.await
			.expect("DC341_POST_DRAIN_PASS")
			.unwrap()
			.forget();
		let trace = word.trace_for_test();
		let steps = &trace[start..];
		assert_eq!(steps.last(), Some(&Step::PassEnd));
		assert_eq!(
			steps.iter().filter(|&&step| step == Step::PassEnd).count(),
			1
		);
		start = trace.len();
		let marker = index.parked_cursor_for_test().await.unwrap();
		let pass = *passes.lock().unwrap().last().unwrap();
		let phases: Vec<_> = steps
			.iter()
			.copied()
			.filter(|step| {
				matches!(
					step,
					Step::CertifyClosedSet
						| Step::CertifyBuild
						| Step::CertifyStage
						| Step::CertifyReport
				)
			})
			.collect();
		let result = std::mem::take(&mut *outcomes.lock().unwrap());
		eprintln!(
			"DC341_DRAIN node={id} pass={ordinal} marker={marker:?} trigger={:?} pages={} phases={phases:?} result={result:?}",
			pass.trigger,
			pass.pages()
		);
		if marker.is_some() {
			assert_eq!(pass.trigger, PassTrigger::Requeue);
			assert_eq!(pass.pages(), 1);
			assert!(
				phases.is_empty() && result.is_empty(),
				"DC341_BUILD_WHILE_PENDING"
			);
		} else if unproved_survivor {
			assert_eq!(phases, [Step::CertifyClosedSet, Step::CertifyBuild]);
			assert!(result.is_empty(), "DC341_UNPROVED_NO_STAGE");
			assert!(index.base_meta().await.unwrap().staged.is_none());
			assert_eq!(
				node.data_server.certification_work_for_test()[0],
				builds_before + 2,
				"DC341_REPAIR_ONLY_AFTER_DRAIN"
			);
			drop(guard);
			drop(index);
			for node in cluster.nodes {
				let _ = tokio::time::timeout(BOUND, node.shutdown()).await;
			}
			return;
		} else {
			assert_eq!(
				phases,
				if needs_repair {
					vec![
						Step::CertifyClosedSet,
						Step::CertifyBuild,
						Step::CertifyStage,
						Step::CertifyReport,
					]
				} else {
					vec![Step::CertifyStage, Step::CertifyReport]
				}
			);
			assert_eq!(
				result,
				[StageAttempt {
					gid: 3,
					target,
					result: Ok(())
				}],
				"DC341_SAME_PASS_BUILD"
			);
			succeeded = result;
			break;
		}
	}
	if let Some((rsv, ordinal)) = missing_child {
		assert!(
			index
				.raw_parent_intent_for_test(rsv, ordinal)
				.await
				.unwrap()
				.is_some(),
			"DC341_OWNER_REPAIRED_AFTER_DRAIN"
		);
	}
	drop(guard);
	assert!(!succeeded.is_empty(), "DC341_SUCCESSOR_NOT_STAGED");
	assert_eq!(index.parked_cursor_for_test().await.unwrap(), None);
	assert_eq!(
		succeeded,
		[StageAttempt {
			gid: 3,
			target,
			result: Ok(())
		}]
	);
	until_active(&cluster, 3).await;
	assert_eq!(index.base_meta().await.unwrap().active_gid, 3);
	if scenario == Scenario::Normal {
		assert!(index.dc345_visits[0].load(Ordering::SeqCst) > before_successor[0]);
		assert_eq!(
			index.dc345_visits[2].load(Ordering::SeqCst),
			before_successor[2],
			"DC345_D9_BASE_RESCAN"
		);
		assert_eq!(
			index.dc345_visits[3].load(Ordering::SeqCst),
			before_successor[3],
			"DC345_D9_AGED_RESCAN"
		);
	}
	let submitted = node
		.data_server
		.decision_peer_for_test()
		.dc341_reports
		.lock()
		.unwrap()
		.clone();
	assert!(
		submitted.iter().any(|report| report.body.gid == 3
			&& report.body.target_digest == target
			&& report.body.reporter.node == id
			&& !report.signature.is_empty()),
		"DC341_SIGNED_REPORT"
	);
	let certified = node
		.state_machine
		.read_state(|state| {
			state
				.decisions
				.as_ref()
				.and_then(|decisions| decisions.generations().current.clone())
		})
		.await
		.unwrap();
	assert_eq!(certified.gid, 3);
	assert_eq!(certified.target_digest, target);
	assert_eq!(certified.predecessor_gid, 2);
	eprintln!("DC341_POST node={id} marker=none staged=ok signed_report=ok certified=3");
	assert_eq!(attempts, 0, "DC341_NO_PREDRAIN_STAGE");
	assert_eq!(
		node.data_server.certification_work_for_test()[0],
		builds_before + if needs_repair { 2 } else { 1 },
		"DC341_READ_ONLY_THEN_OPTIONAL_REPAIR_BUILD"
	);
	drop(index);
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "ADR 0170 positive-window overlap evidence site coverage"]
async fn adr0170_overlap_evidence_records_its_worker_handoff() {
	let workers = crate::storage::sweeper::cpu_worker_observations::Capture::new(&["helper-02"]);
	dc347_overlap_fixture(false).await;
	workers.assert_handoffs();
}
