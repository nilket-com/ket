//! Evidence for an unexpected operation fence after reopening a store.
use super::{SlabManager, StartupOpFenceWitness, StartupOpState};
use crate::consensus::slab_ops::OpKey;
use crate::storage::index::LoadedOp;
use crate::storage::manager::op_hooks::op_needs_receipt;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout_at};

#[derive(Clone, Debug)]
enum ReleaseRead {
	BitClear,
	LoadError(String),
	Loaded(Vec<StartupOpState>),
}

#[derive(Clone, Debug)]
struct Check {
	at: Instant,
	site: &'static str,
	bit_before: bool,
	read: ReleaseRead,
	stored_false: bool,
}

#[derive(Clone, Default)]
pub(crate) struct Trace {
	checks: VecDeque<Check>,
	dropped: u64,
	driver_entries: u64,
	last_driver_error: Option<(Instant, String)>,
}

impl Trace {
	pub(crate) fn record(
		&mut self,
		site: &'static str,
		bit_before: bool,
		rows: &std::io::Result<Option<Vec<LoadedOp>>>,
		stored_false: bool,
	) {
		if self.checks.len() == 256 {
			self.checks.pop_front();
			self.dropped += 1;
		}
		let read = match rows {
			Ok(None) => ReleaseRead::BitClear,
			Err(error) => ReleaseRead::LoadError(error.to_string()),
			Ok(Some(rows)) => ReleaseRead::Loaded(
				rows.iter()
					.filter(|row| op_needs_receipt(row))
					.map(StartupOpState::of)
					.collect(),
			),
		};
		self.checks.push_back(Check {
			at: Instant::now(),
			site,
			bit_before,
			read,
			stored_false,
		});
	}
}

impl SlabManager {
	pub(in crate::storage::manager) fn op_fence_trace_for_test(
		&self,
	) -> std::sync::MutexGuard<'_, Trace> {
		self.continuity_test_holds
			.op_fence_trace
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner)
	}

	pub(crate) fn record_op_driver_entry_for_test(&self) {
		self.op_fence_trace_for_test().driver_entries += 1;
	}
	pub(crate) fn record_op_driver_error_for_test(&self, error: &std::io::Error) {
		self.op_fence_trace_for_test().last_driver_error =
			Some((Instant::now(), error.to_string()));
	}
	pub(crate) async fn startup_receipt_rows_for_test(
		&self,
	) -> std::io::Result<Vec<(LoadedOp, bool)>> {
		let loaded = self.require_op_index()?.load_op_intents().await?;
		Ok(loaded
			.iter()
			.map(|op| (op.clone(), op_needs_receipt(op)))
			.collect())
	}

	pub(crate) fn raw_op_fence(&self) -> bool {
		self.tier_authority
			.unresolved_op_fence
			.load(Ordering::Acquire)
	}
}

/// What stands between a reopened store and the end of the work its stop cut (Wendelon ADR 0176).
/// Read from the state itself, not from the text of a readiness reason.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum StopLeftover {
	/// The store is ready, and no job that open seeded is unresolved in memory.
	Cleared,
	/// The ordinary resolver, or the end of the open, still clears it.
	Resolving(String),
	/// Nothing in this process clears it.
	Stuck(String),
}

impl SlabManager {
	pub(crate) fn stop_leftover(&self) -> StopLeftover {
		use StopLeftover::*;
		if let Some(reason) = self.owner_authority_fence.get() {
			return Stuck(format!("owner fence: {reason}"));
		}
		if let Some(error) = self.tier_authority.integrity_error() {
			return Stuck(format!("integrity error: {error}"));
		}
		if self.index_authority_unavailable.load(Ordering::Acquire) {
			return Stuck("index authority unavailable until a restart".into());
		}
		if let Err(error) = self.require_cleanup_authority() {
			return Stuck(format!("no cleanup authority until a restart: {error}"));
		}
		if self.has_orphaned_index_publications() {
			return Stuck("an index publication without its owner, until a restart".into());
		}
		if self.tier_authority.closed_for_test() {
			return Stuck("the tier authority is closed".into());
		}
		let seeded: BTreeSet<_> = self
			.startup_lsm_seed_for_test()
			.iter()
			.map(|seed| seed.job)
			.collect();
		let scopes = self.lsm_install_unresolved_for_test();
		if let Some(other) = scopes
			.iter()
			.find(|(job, in_flight, ..)| !in_flight && !seeded.contains(job))
		{
			return Stuck(format!(
				"a fenced LSM job that open did not seed: {other:?}"
			));
		}
		if self.raw_op_fence() {
			let open = self.startup_op_fence_witness_for_test();
			if !open.as_ref().is_some_and(|open| open.fenced) {
				return Stuck(format!(
					"an operation fence that open did not set: {open:?}"
				));
			}
		}
		let left: Vec<_> = scopes
			.iter()
			.filter(|(job, ..)| seeded.contains(job))
			.collect();
		match self.tier_authority_readiness_reason() {
			None if left.is_empty() => Cleared,
			reason => Resolving(format!("readiness {reason:?}, seeded jobs {left:?}")),
		}
	}

	/// Holds this store's next compaction install through the ring: right after the ring accepted
	/// it, or with its outputs renamed and the ring not yet asked. `entered` gets a permit when an
	/// install is held there; a node's task abort drops the held install.
	pub(crate) fn hold_compaction_install_for_test(
		&self,
		accepted: bool,
	) -> (
		std::sync::Arc<tokio::sync::Semaphore>,
		std::sync::Arc<tokio::sync::Semaphore>,
	) {
		use crate::storage::manager::lsm_driver::ControlLsmInstallCut::{
			AfterAcceptance, AfterRename,
		};
		let entered = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
		let release = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
		let cut = if accepted {
			AfterAcceptance
		} else {
			AfterRename
		};
		*self.lsm_control_install_hold.lock().unwrap() =
			Some((cut, entered.clone(), release.clone()));
		(entered, release)
	}
}

/// After a reopen, until the ordinary resolver has finished what the stop cut, of any kind
/// (Wendelon ADR 0176): the store is ready, and each job that open seeded is gone from memory and
/// from disk. Panics at once on what nothing in this process clears, and at `deadline` on
/// anything still there, with what open recorded. Every state it waits in is printed.
pub(crate) async fn wait_for_what_the_stop_left(slab: &SlabManager, deadline: Instant) {
	let seeded = slab.startup_lsm_seed_for_test();
	let recorded = || {
		format!(
			"seeded at open {seeded:?}; operations at open {:?}",
			slab.startup_op_fence_witness_for_test()
		)
	};
	let mut last = String::new();
	loop {
		let left = match slab.stop_leftover() {
			StopLeftover::Stuck(why) => {
				panic!(
					"the stop left what nothing here clears: {why}; {}",
					recorded()
				)
			}
			StopLeftover::Resolving(why) => why,
			StopLeftover::Cleared => {
				let durable = timeout_at(deadline, slab.durable_index_snapshot_for_test())
					.await
					.unwrap_or_else(|_| panic!("no durable snapshot in time; {}", recorded()));
				let on_disk: Vec<_> = durable
					.lsm_install_intents
					.iter()
					.map(|intent| intent.commit.job_id)
					.filter(|job| seeded.iter().any(|seed| seed.job == *job))
					.collect();
				if on_disk.is_empty() {
					assert!(
						Instant::now() <= deadline,
						"what the stop left was cleared too late; {}",
						recorded()
					);
					return;
				}
				format!("seeded jobs on disk {on_disk:?}")
			}
		};
		if left != last {
			eprintln!("the stop left, still to clear: {left}");
			last = left;
		}
		assert!(
			Instant::now() < deadline,
			"what the stop left is still there at the deadline: {last}; {}",
			recorded()
		);
		sleep_until(deadline.min(Instant::now() + Duration::from_millis(20))).await;
	}
}

#[derive(Debug, PartialEq, Eq)]
enum Row {
	Present {
		state: StartupOpState,
		needs_receipt: bool,
	},
	Absent,
	Unread(String),
}

#[derive(Debug, PartialEq, Eq)]
struct RowSample {
	row: Row,
	live_workflow: Option<bool>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
	Cleared,
	StillSet,
	Incomplete(String),
}

pub(crate) struct Report {
	pub(crate) outcome: Outcome,
	open: Option<StartupOpFenceWitness>,
	started: Instant,
	remaining: Duration,
	elapsed: Duration,
	events: String,
	rows: BTreeMap<OpKey, RowSample>,
	trace: Trace,
}

impl Report {
	pub(crate) fn held_pending(&self, key: OpKey) -> bool {
		matches!(
			self.rows.get(&key),
			Some(RowSample {
				row: Row::Present {
					needs_receipt: true,
					..
				},
				live_workflow: Some(true)
			})
		)
	}
	pub(crate) fn clearing_site(&self) -> Option<&'static str> {
		self.trace
			.checks
			.iter()
			.find(|c| {
				c.bit_before
					&& c.stored_false
					&& matches!(&c.read, ReleaseRead::Loaded(rows) if rows.is_empty())
			})
			.map(|c| c.site)
	}
}

impl std::fmt::Display for Report {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match &self.outcome {
			Outcome::Cleared => write!(f, "fence cleared by the observed sample")?,
			Outcome::StillSet => write!(f, "fence still set at the last observation")?,
			Outcome::Incomplete(why) => write!(f, "incomplete: {why}")?,
		}
		writeln!(
			f,
			"; remaining at Fail {:?}; observed for {:?}; sequential, not a snapshot",
			self.remaining, self.elapsed
		)?;
		writeln!(f, "open-time witness: {:?}", self.open)?;
		write!(f, "{}", self.events)?;
		self.trace.write_to(f, self.started)
	}
}

impl Trace {
	fn write_to(&self, f: &mut impl std::fmt::Write, started: Instant) -> std::fmt::Result {
		writeln!(
			f,
			"driver entries {}; last run-loop error {:?}; oldest checks dropped {}",
			self.driver_entries, self.last_driver_error, self.dropped
		)?;
		for c in &self.checks {
			let (sign, delta) = if c.at < started {
				("-", started - c.at)
			} else {
				("+", c.at - started)
			};
			write!(
				f,
				"release check {sign}{delta:?} {}: bit_before={}, stored_false={}, ",
				c.site, c.bit_before, c.stored_false
			)?;
			match &c.read {
				ReleaseRead::BitClear => writeln!(f, "not loaded (bit clear)")?,
				ReleaseRead::LoadError(error) => writeln!(f, "unread: {error}")?,
				ReleaseRead::Loaded(rows) => writeln!(f, "qualifying rows: {rows:?}")?,
			}
		}
		Ok(())
	}
}

pub(crate) async fn observe(
	manager: &SlabManager,
	started: Instant,
	deadline: Instant,
	checkpoint: Option<&tokio::sync::watch::Sender<String>>,
) -> Report {
	let remaining = deadline.saturating_duration_since(started);
	let end = deadline.min(started + Duration::from_secs(30));
	let open = manager.startup_op_fence_witness_for_test();
	let initial: BTreeSet<_> = open
		.iter()
		.flat_map(|w| &w.contributors)
		.map(|s| s.key)
		.collect();
	let mut keys = initial.clone();
	let mut history = BTreeMap::new();
	let mut events = String::new();
	let mut previous_fence = None;
	let mut saw_qualifying = !initial.is_empty();
	let outcome = loop {
		let begin = Instant::now();
		if end.saturating_duration_since(begin) < Duration::from_millis(1) {
			break Outcome::Incomplete(format!(
				"no time left for a sample; remaining {remaining:?} at Fail"
			));
		}
		let bit = manager.raw_op_fence();
		let reason = manager.tier_authority_readiness_reason();
		// Preserve already observed evidence outside the async read. If the outer
		// watchdog fires, a missing result here is an unread row, never an absent one.
		if let Some(checkpoint) = checkpoint {
			let mut evidence = format!(
				"open-time witness: {open:?}\n{events}\npending sequential sample at {:?}: raw bit {bit}, readiness {reason:?}; durable rows unread, tracked keys {keys:?}\n",
				begin - started
			);
			manager
				.op_fence_trace_for_test()
				.clone()
				.write_to(&mut evidence, started)
				.unwrap();
			checkpoint.send_replace(evidence);
		}
		let result = timeout_at(end, async {
			manager.require_op_index()?.load_op_intents().await
		})
		.await;
		let mut rows = BTreeMap::new();
		let mut unread = None;
		match result {
			Ok(Ok(loaded)) if Instant::now() < end => {
				for row in &loaded {
					let needed = op_needs_receipt(row);
					if needed {
						saw_qualifying = true;
						keys.insert(row.key());
					}
					if keys.contains(&row.key()) {
						rows.insert(
							row.key(),
							Row::Present {
								state: StartupOpState::of(row),
								needs_receipt: needed,
							},
						);
					}
				}
			}
			Ok(Err(error)) => unread = Some(error.to_string()),
			_ => unread = Some("durable rows not read by deadline".into()),
		}
		let mut samples = Vec::new();
		for key in &keys {
			let row = rows.remove(key).unwrap_or_else(|| match &unread {
				Some(why) => Row::Unread(why.clone()),
				None => Row::Absent,
			});
			let live_workflow = manager
				.require_op_index()
				.ok()
				.map(|idx| idx.op_held_for_test(key.op_seq));
			samples.push((*key, RowSample { row, live_workflow }));
		}
		let finish = Instant::now();
		let bracket = (
			begin.saturating_duration_since(started),
			finish.saturating_duration_since(started),
		);
		if finish >= end && unread.is_none() {
			unread = Some("sample did not finish by deadline".into());
		}
		if previous_fence.as_ref() != Some(&(bit, reason.clone())) {
			writeln!(
				events,
				"sample {bracket:?} raw bit {bit}, readiness {reason:?}"
			)
			.unwrap();
			previous_fence = Some((bit, reason));
		}
		for (key, sample) in samples {
			if history.get(&key) != Some(&sample) {
				let origin = if initial.contains(&key) {
					"at open"
				} else {
					"new contributor"
				};
				writeln!(events, "sample {bracket:?} {key:?} ({origin}): {sample:?}").unwrap();
				history.insert(key, sample);
			}
		}
		if let Some(why) = unread {
			writeln!(events, "sample {bracket:?}: unread: {why}").unwrap();
			break Outcome::Incomplete(if bit {
				why
			} else {
				format!("raw fence observed clear; {why}")
			});
		}
		if !bit || finish + Duration::from_millis(100) >= end {
			writeln!(events, "last sample {bracket:?}: raw bit {bit}").unwrap();
			break if !bit {
				Outcome::Cleared
			} else {
				Outcome::StillSet
			};
		}
		if timeout_at(end, sleep_until(finish + Duration::from_millis(100)))
			.await
			.is_err()
		{
			break Outcome::Incomplete("sample interval expired at deadline".into());
		}
	};
	let trace = manager.op_fence_trace_for_test().clone();
	let saw_release_rows = trace
		.checks
		.iter()
		.any(|c| matches!(&c.read, ReleaseRead::Loaded(rows) if !rows.is_empty()));
	let outcome =
		if !matches!(&outcome, Outcome::Incomplete(_)) && !saw_qualifying && !saw_release_rows {
			Outcome::Incomplete("no row explains the bit".into())
		} else {
			outcome
		};

	Report {
		outcome,
		open,
		started,
		remaining,
		elapsed: started.elapsed(),
		events,
		rows: history,
		trace,
	}
}

#[test]
fn dc283_only_a_submittable_removal_with_a_recorded_file_supplies_its_owner() {
	use crate::consensus::{
		OwnerRef,
		slab_ops::{GcRemove, RunIdentity, SlabCommand},
	};
	use crate::schema::{
		ByteCount, CompactionJobId, CompactionLevelIndex, HybridTimestamp, RowCount, SlabId,
	};
	use crate::storage::index::{GcFileIdentity, OpProgress};
	let owner = OwnerRef::for_test(38, 1);
	let command = SlabCommand::GcRemove(GcRemove {
		job_id: CompactionJobId::new(1),
		slab: owner.slab(SlabId::new(17)),
		expected_run: RunIdentity {
			compaction_level: CompactionLevelIndex::L0,
			size_bytes: ByteCount::new(8192),
			row_count: RowCount::new(2),
			min_row_hlc: HybridTimestamp {
				physical_ms: 1,
				logical: 0,
				node_id: 38,
			},
			max_row_hlc: HybridTimestamp {
				physical_ms: 1,
				logical: 0,
				node_id: 38,
			},
		},
	});
	let file = GcFileIdentity {
		length: 8192,
		digest: [0; 32],
		revision: 2,
		dev: 1,
		ino: 3,
	};
	let classify = |submitted, progress: Option<&OpProgress>| {
		StartupOpState::receipt_pending_removal(submitted, &command, progress)
	};
	use super::RemovalReceiptStep;
	for (phase, step) in [
		(
			OpProgress::RunDropped(Some(file.clone())),
			RemovalReceiptStep::RunDropped,
		),
		(
			OpProgress::PurgeAuthorized(file.clone()),
			RemovalReceiptStep::PurgeAuthorized,
		),
		(OpProgress::Purged(file.clone()), RemovalReceiptStep::Purged),
	] {
		assert_eq!(classify(true, Some(&phase)), Some((owner, step)));
		assert_eq!(classify(false, Some(&phase)), None);
	}
	assert_eq!(classify(true, Some(&OpProgress::RunDropped(None))), None);
	assert_eq!(
		classify(true, Some(&OpProgress::QuarantineRecorded(file.clone()))),
		None
	);
	assert_eq!(classify(true, None), None);

	// ADR 0152: only a Reserved removal at `RunDropped(Some)` supplies the other field.
	let reserved = |submitted, progress: Option<&OpProgress>| {
		StartupOpState::reserved_run_drop_removal(submitted, &command, progress)
	};
	assert_eq!(
		reserved(false, Some(&OpProgress::RunDropped(Some(file.clone())))),
		Some(owner)
	);
	assert_eq!(
		reserved(true, Some(&OpProgress::RunDropped(Some(file.clone())))),
		None
	);
	assert_eq!(reserved(false, Some(&OpProgress::RunDropped(None))), None);
	assert_eq!(
		reserved(false, Some(&OpProgress::QuarantineRecorded(file.clone()))),
		None
	);
	assert_eq!(
		reserved(false, Some(&OpProgress::PurgeAuthorized(file.clone()))),
		None
	);
	assert_eq!(reserved(false, Some(&OpProgress::Purged(file))), None);
	assert_eq!(reserved(false, None), None);
}
