//! A seeded, deterministic model test of the settlement reducer. Real signed commands are
//! applied through the pure apply path at strictly increasing log indices, on the decision
//! fixture's three-voter state, with explicit leader stamps around each parent's threshold
//! `T = reserved_ms + G`. A small named corpus runs first, then a bounded seed sweep.
//!
//! The oracle never calls the reducer's decision logic. From each parent's claim, reservation,
//! reservation clock, the lineage closures applied since its Reserve and its first terminal
//! status alone, it predicts after every step: the result, the first terminal cause and its
//! deciding index, the committed clock, the live count, the settleable index membership
//! (compared with the in-memory index, not the bytes) and the blocking point at two fixed
//! candidate cuts. A no-effect result must leave the encoded decision state and the settleable
//! index unchanged. Each history is then replayed from its initial state and must give the
//! same response and the same encoded state at every entry, and a decode rebuild of its final
//! state must derive the oracle's index.
//!
//! A Reserve's commit HLC is its stamp plus the gate lead, so after a gap regrant the oracle
//! also predicts the tenure floor's refusal. A generated Reserve can therefore be refused, and
//! a generated parent ordinal past the admitted parents names parent `n mod count`.
//!
//! Outside this unit: with parent commands only, the blocking point at a fixed cut is
//! asserted, not the cut's movement, which needs generation targets, reports and a commit
//! from the joined cluster fixture. The storage manager's tier deferral map is never reached
//! by a decision command and is not covered here.
//!
//! A failure names its history (seed or corpus case), its fixture, the action prefix up to
//! the failing step, the expected and actual values, and a command that replays it.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use crate::consensus::decisions::settlement::SettlementBody;
use crate::consensus::decisions::settlement::tests as unit;
use crate::consensus::decisions::tests as fixture;
use crate::consensus::decisions::{
	Claim, DecisionCommand, DecisionRefusal, DecisionResult, DecisionState, LineageRef,
	PARENT_SETTLEMENT_GRACE_MS, ParentStatus, RefusalCause, RetentionBinding, Signer,
};
use crate::consensus::raft_storage::{SmState, apply_request_at_index_for_test};
use crate::consensus::{WendelonRequest, WendelonResponse};
use fixture::T0;

/// The grace the contract fixes, written here so the oracle never reads the reducer's.
const GRACE_MS: u64 = 360_000;
/// The positive retention window of the `Windowed` fixture.
const WINDOW_MS: u64 = 15_000;
/// At most this many parents per history.
const MAX_PARENTS: usize = 4;
/// The sweep's fixed seed range.
const SWEEP_SEEDS: std::ops::Range<u64> = 0..128;
/// Selects one sweep seed, to replay it.
const SEED_VAR: &str = "WENDELON_SETTLEMENT_MODEL_SEED";
/// Selects one corpus case by name, to replay it.
const CASE_VAR: &str = "WENDELON_SETTLEMENT_MODEL_CASE";
const CORPUS_TEST: &str = "consensus::decisions::settlement::model_tests::a_named_boundary_corpus_matches_an_independent_model";
const SWEEP_TEST: &str = "consensus::decisions::settlement::model_tests::a_bounded_seed_sweep_matches_an_independent_model";

/// A tiny seeded generator (splitmix64), so every history is reproducible from its seed.
struct SplitMix(u64);

impl SplitMix {
	fn next(&mut self) -> u64 {
		self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
		let mut z = self.0;
		z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
		z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
		z ^ (z >> 31)
	}

	fn below(&mut self, n: usize) -> usize {
		(self.next() % n as u64) as usize
	}

	fn pick<T: Copy>(&mut self, items: &[T]) -> T {
		items[self.below(items.len())]
	}
}

/// The retention window the history's state binds before any write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fixture {
	/// Window 0, the decision fixture's own: every retained key blocks its cut.
	Disabled,
	/// A positive window: only a body not terminal by the cut blocks it.
	Windowed,
}

impl Fixture {
	fn window_ms(self) -> u64 {
		match self {
			Self::Disabled => 0,
			Self::Windowed => WINDOW_MS,
		}
	}
}

#[derive(Clone, Copy, Debug)]
enum Shape {
	/// One child, its coordinator.
	One,
	/// Two children with different primaries; `coordinator` is 0 or 1.
	Two { coordinator: u16 },
}

/// A leader stamp, resolved against the oracle when the step runs.
#[derive(Clone, Copy, Debug)]
enum Stamp {
	/// `T0 + ms`.
	Base(u64),
	/// Parent `of`'s threshold `reserved_ms + G`, moved by `by` milliseconds.
	Threshold { of: usize, by: i64 },
}

/// One log entry of a history. Parents are named by the order of their Reserves.
#[derive(Clone, Copy, Debug)]
enum Action {
	/// A new parent, admitted at the stamp.
	Reserve {
		shape: Shape,
		stamp: Stamp,
	},
	/// The identical claim again, at a fresh index.
	RetryReserve {
		parent: usize,
		stamp: Stamp,
	},
	/// A settlement the recorded coordinator signs from the oracle's facts.
	Settle {
		parent: usize,
		stamp: Stamp,
	},
	/// The parent's last settlement, the identical signed command, at a fresh index.
	DuplicateSettle {
		parent: usize,
	},
	/// A settlement whose `reserved_ms` is one past the recorded one.
	MisboundSettle {
		parent: usize,
		stamp: Stamp,
	},
	/// A quorum of acknowledgements for every child.
	Finalize {
		parent: usize,
	},
	/// The coordinator's signed Abort.
	Abort {
		parent: usize,
	},
	Resolve {
		parent: usize,
	},
	/// A gap regrant of the range of the parent's `child`, which closes its lineage.
	CloseLineage {
		parent: usize,
		child: usize,
	},
}

impl Action {
	fn name(self) -> &'static str {
		match self {
			Self::Reserve { .. } => "reserve",
			Self::RetryReserve { .. } => "reserve retry",
			Self::Settle { .. } => "settle",
			Self::DuplicateSettle { .. } => "duplicate settle",
			Self::MisboundSettle { .. } => "misbound settle",
			Self::Finalize { .. } => "finalize",
			Self::Abort { .. } => "abort",
			Self::Resolve { .. } => "resolve",
			Self::CloseLineage { .. } => "close lineage",
		}
	}
}

/// What a corpus step expects, checked against the oracle's prediction before the step runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Want {
	Reserved,
	Granted,
	NotYet,
	Mismatch,
	StillOpen,
	/// The recorded terminal status, decided at an earlier index.
	Existing,
	Accepted,
	Refused(RefusalCause),
	/// A Reserve at or below a regranted lineage's tenure floor.
	BelowFloor,
	Other,
}

/// The oracle's record of one parent.
struct Parent {
	claim: Claim,
	digest: [u8; 32],
	rsv: u64,
	reserved_ms: u64,
	/// Each child's lineage range and the closures of that range applied before the Reserve.
	bound: Vec<(u64, u32)>,
	status: ParentStatus,
	/// The command whose entry made the parent terminal.
	decided_by: Option<&'static str>,
	/// The last settlement and its stamp, for a duplicate.
	last_settle: Option<(DecisionCommand, u64)>,
	refused_early: bool,
}

impl Parent {
	fn coordinator(&self) -> (Signer, LineageRef) {
		let child = &self.claim.children[usize::from(self.claim.coordinator)];
		(child.holder, child.lineage)
	}

	fn threshold(&self) -> u64 {
		self.reserved_ms + GRACE_MS
	}

	fn terminal(&self) -> bool {
		self.status != ParentStatus::Reserved
	}

	fn existing(&self) -> DecisionResult {
		DecisionResult::Terminal {
			reservation: self.rsv,
			status: self.status,
		}
	}

	fn settlement(&self, reserved_ms: u64) -> SettlementBody {
		let (coordinator, lineage) = self.coordinator();
		SettlementBody {
			key: self.claim.key,
			reservation: self.rsv,
			claim_digest: self.digest,
			coordinator,
			lineage,
			reserved_ms,
		}
	}

	fn concluded(&self, cause: Option<RefusalCause>, dec: u64) -> ParentStatus {
		match cause {
			None => ParentStatus::Accepted { dec },
			Some(cause) => ParentStatus::Refused { cause, dec },
		}
	}
}

/// The independent oracle.
struct Model {
	window_ms: u64,
	clock_ms: u64,
	parents: Vec<Parent>,
	/// Gap regrants applied, by lineage range.
	closures: BTreeMap<u64, u32>,
	/// The committed clock at each range's last gap regrant. A Reserve binding that range is
	/// admitted only with a stamp above it: its commit HLC is the stamp plus the gate lead, and
	/// the new lineage's tenure floor is that clock plus the same lead.
	regranted_at: BTreeMap<u64, u64>,
}

impl Model {
	fn closures_of(&self, range_start: u64) -> u32 {
		self.closures.get(&range_start).copied().unwrap_or(0)
	}

	fn closed(&self, parent: &Parent) -> bool {
		parent
			.bound
			.iter()
			.any(|(range_start, seen)| self.closures_of(*range_start) != *seen)
	}

	fn stamp(&self, stamp: Stamp) -> u64 {
		match stamp {
			Stamp::Base(ms) => T0 + ms,
			Stamp::Threshold { of, by } => {
				self.parents[of].threshold().checked_add_signed(by).unwrap()
			}
		}
	}

	fn live(&self) -> u32 {
		self.parents.iter().filter(|p| !p.terminal()).count() as u32
	}

	/// Every Reserved parent, by its recorded coordinator, reservation clock and reservation.
	fn settleable(&self) -> BTreeSet<(Signer, u64, u64)> {
		self.parents
			.iter()
			.filter(|p| !p.terminal())
			.map(|p| (p.coordinator().0, p.reserved_ms, p.rsv))
			.collect()
	}

	/// The highest reservation at or below `cut` that keeps it open: not terminal by the cut,
	/// or (window 0) still holding its retry key, which only a floor retires and none runs.
	fn blocking_point(&self, cut: u64) -> Option<u64> {
		self.parents
			.iter()
			.filter(|p| p.rsv <= cut)
			.filter(|p| {
				let closed = match p.status {
					ParentStatus::Accepted { dec } | ParentStatus::Refused { dec, .. } => {
						dec <= cut && self.window_ms > 0
					}
					_ => false,
				};
				!closed
			})
			.map(|p| p.rsv)
			.max()
	}
}

enum Expect {
	Granted,
	Decision(DecisionResult),
}

enum Effect {
	None,
	Reserve(Parent),
	Conclude {
		parent: usize,
		status: ParentStatus,
		clock_ms: u64,
		by: &'static str,
	},
	Close {
		range_start: u64,
	},
}

/// Reached labels, by count.
#[derive(Default)]
struct Coverage {
	histories: u64,
	steps: u64,
	labels: BTreeMap<String, u64>,
}

impl Coverage {
	fn hit(&mut self, label: impl Into<String>) {
		*self.labels.entry(label.into()).or_default() += 1;
	}

	fn print(&self, what: &str, elapsed: std::time::Duration) {
		eprintln!(
			"settlement model {what}: {} histories, {} steps, {elapsed:?}",
			self.histories, self.steps
		);
		for (label, count) in &self.labels {
			eprintln!("  {label}: {count}");
		}
	}

	fn require(&self, what: &str, labels: &[&str]) {
		let missing: Vec<&str> = labels
			.iter()
			.copied()
			.filter(|label| !self.labels.contains_key(*label))
			.collect();
		assert!(missing.is_empty(), "{what} did not reach: {missing:?}");
	}
}

fn initial(fixture: Fixture) -> SmState {
	let mut state = fixture::base(3);
	state.decisions.as_mut().unwrap().retention = Some(RetentionBinding {
		cluster: crate::consensus::decisions::tests::FIXTURE_CLUSTER,
		window_ms: fixture.window_ms(),
	});
	state
}

fn decisions(state: &SmState) -> &DecisionState {
	state.decisions.as_ref().unwrap()
}

fn granted(response: &WendelonResponse) -> bool {
	matches!(response, WendelonResponse::LeaseResults(results)
		if results.results().iter().all(|result| result.granted))
}

fn want_of(expect: &Expect, index: u64) -> Want {
	let Expect::Decision(result) = expect else {
		return Want::Granted;
	};
	match result {
		DecisionResult::Reserved { .. } => Want::Reserved,
		DecisionResult::Terminal {
			status: ParentStatus::Accepted { dec },
			..
		} if *dec == index => Want::Accepted,
		DecisionResult::Terminal {
			status: ParentStatus::Refused { cause, dec },
			..
		} if *dec == index => Want::Refused(*cause),
		DecisionResult::Terminal { .. } => Want::Existing,
		DecisionResult::Refused(DecisionRefusal::NotYetSettleable) => Want::NotYet,
		DecisionResult::Refused(DecisionRefusal::EvidenceMismatch) => Want::Mismatch,
		DecisionResult::StillOpen => Want::StillOpen,
		DecisionResult::Refused(DecisionRefusal::BelowTenureFloor) => Want::BelowFloor,
		_ => Want::Other,
	}
}

struct History<'a> {
	state: SmState,
	model: Model,
	index: u64,
	gaps: Option<SplitMix>,
	log: Vec<(u64, WendelonRequest)>,
	observed: Vec<(WendelonResponse, Vec<u8>)>,
	cuts: [u64; 2],
	coverage: &'a mut Coverage,
}

impl History<'_> {
	/// The next entry's index: one past the last, or (sweep) up to three past it, as other
	/// entries of the log would take the indices between.
	fn next_index(&mut self) -> u64 {
		let gap = self.gaps.as_mut().map_or(1, |rng| 1 + rng.below(3) as u64);
		self.index + gap
	}

	fn apply(&mut self, index: u64, request: WendelonRequest) -> WendelonResponse {
		assert!(index > self.index, "indices are strictly increasing");
		self.index = index;
		let response = apply_request_at_index_for_test(&mut self.state, request.clone(), index);
		self.log.push((index, request));
		self.observed
			.push((response.clone(), unit::encoded(&self.state)));
		response
	}

	fn setup(&mut self) -> Result<(), String> {
		for (holder, range) in fixture::universe() {
			let request =
				fixture::grant_request(&self.state, fixture::lease(holder, range, 0, 1_000));
			let index = self.next_index();
			let response = self.apply(index, request);
			if !granted(&response) {
				return Err(format!("setup grant of {range:?}: {response:?}"));
			}
		}
		self.cuts = [self.index + 12, u64::MAX];
		self.check_state()
	}

	/// The step's request, the oracle's expected answer, and its effect on the oracle.
	fn expect(
		&mut self,
		action: Action,
		index: u64,
		labels: &mut Vec<String>,
	) -> Result<(WendelonRequest, Expect, Effect), String> {
		let decision = WendelonRequest::Decision;
		let model = &self.model;
		let parent_of = |n: usize| model.parents.get(n).ok_or_else(|| format!("no parent {n}"));
		let what = action.name();
		Ok(match action {
			Action::Reserve { shape, stamp } => {
				if model.parents.len() >= MAX_PARENTS {
					return Err("too many parents".into());
				}
				let stamp_ms = model.stamp(stamp);
				let (n, coordinator) = match shape {
					Shape::One => (1, 0),
					Shape::Two { coordinator } => (2, coordinator),
				};
				let sequence_no = model.parents.len() as u64 + 1;
				let mut claim = fixture::claim(
					fixture::key(T0, sequence_no),
					fixture::children(&self.state, n),
					coordinator,
				);
				// This model exercises settlement, including reverse finalization.
				// Give each parent its own bucket so it never needs a holder proof.
				const { assert!(MAX_PARENTS <= crate::consensus::decisions::conflicts::N) };
				for child in &mut claim.children {
					child.buckets =
						crate::consensus::decisions::conflicts::Buckets::from_ids([model
							.parents
							.len()]);
				}
				// A coordinator's HLC may lead the leader's stamp by the gate lead.
				claim.commit_hlc.physical_ms =
					stamp_ms + crate::consensus::decisions::DECISION_COMMIT_HLC_LEAD_MS;
				let holder = claim.children[usize::from(coordinator)].holder;
				let request = decision(DecisionCommand::Reserve {
					claim: fixture::sign_for_test(claim.clone(), holder),
					stamp_ms,
				});
				let below_floor = claim.children.iter().any(|child| {
					model
						.regranted_at
						.get(&child.lineage.range_start)
						.is_some_and(|clock_ms| stamp_ms <= *clock_ms)
				});
				if below_floor {
					labels.push(format!("{what} refused BelowTenureFloor"));
					return Ok((
						request,
						Expect::Decision(DecisionResult::Refused(
							DecisionRefusal::BelowTenureFloor,
						)),
						Effect::None,
					));
				}
				let bound = claim
					.children
					.iter()
					.map(|child| {
						let start = child.lineage.range_start;
						(start, model.closures_of(start))
					})
					.collect();
				let parent = Parent {
					digest: crate::consensus::decisions::claim_digest(&claim),
					claim,
					rsv: index,
					reserved_ms: model.clock_ms.max(stamp_ms),
					bound,
					status: ParentStatus::Reserved,
					decided_by: None,
					last_settle: None,
					refused_early: false,
				};
				(
					request,
					Expect::Decision(DecisionResult::Reserved { reservation: index }),
					Effect::Reserve(parent),
				)
			}
			Action::RetryReserve { parent, stamp } => {
				let p = parent_of(parent)?;
				let request = decision(DecisionCommand::Reserve {
					claim: fixture::sign_for_test(p.claim.clone(), p.coordinator().0),
					stamp_ms: model.stamp(stamp),
				});
				let expected = if p.terminal() {
					labels.push(format!("{what} answered existing"));
					p.existing()
				} else {
					labels.push(format!("{what} answered Reserved"));
					DecisionResult::Reserved { reservation: p.rsv }
				};
				(request, Expect::Decision(expected), Effect::None)
			}
			Action::Settle { parent, stamp } => {
				let p = parent_of(parent)?;
				let stamp_ms = model.stamp(stamp);
				let command = unit::settle_command(p.settlement(p.reserved_ms), stamp_ms);
				let (expected, effect) = self.settle(parent, stamp_ms, index, what, labels);
				self.model.parents[parent].last_settle = Some((command.clone(), stamp_ms));
				(decision(command), Expect::Decision(expected), effect)
			}
			Action::DuplicateSettle { parent } => {
				let (command, stamp_ms) = parent_of(parent)?
					.last_settle
					.clone()
					.ok_or_else(|| format!("parent {parent} has no settlement to duplicate"))?;
				let (expected, effect) = self.settle(parent, stamp_ms, index, what, labels);
				(decision(command), Expect::Decision(expected), effect)
			}
			Action::MisboundSettle { parent, stamp } => {
				let p = parent_of(parent)?;
				let command =
					unit::settle_command(p.settlement(p.reserved_ms + 1), model.stamp(stamp));
				let expected = if p.terminal() {
					labels.push(format!("{what} answered existing"));
					p.existing()
				} else {
					labels.push(format!("{what} refused EvidenceMismatch"));
					DecisionResult::Refused(DecisionRefusal::EvidenceMismatch)
				};
				(decision(command), Expect::Decision(expected), Effect::None)
			}
			Action::Finalize { parent } => {
				let p = parent_of(parent)?;
				let request = decision(DecisionCommand::Finalize {
					verdicts: Vec::new(),
					key: p.claim.key,
					request_digest: p.claim.request_digest,
					acks: fixture::quorum_acks(&p.claim, p.rsv),
				});
				if p.terminal() {
					labels.push(format!("{what} answered existing"));
					if matches!(
						p.status,
						ParentStatus::Refused {
							cause: RefusalCause::GraceElapsed,
							..
						}
					) {
						labels.push("order settle then finalize".into());
					}
					(request, Expect::Decision(p.existing()), Effect::None)
				} else {
					let cause = model.closed(p).then_some(RefusalCause::LineageClosed);
					let status = p.concluded(cause, index);
					(
						request,
						Expect::Decision(DecisionResult::Terminal {
							reservation: p.rsv,
							status,
						}),
						Effect::Conclude {
							parent,
							status,
							clock_ms: model.clock_ms,
							by: what,
						},
					)
				}
			}
			Action::Abort { parent } => {
				let p = parent_of(parent)?;
				let request = decision(fixture::abort_command(&p.claim, p.rsv));
				if p.terminal() {
					labels.push(format!("{what} answered existing"));
					(request, Expect::Decision(p.existing()), Effect::None)
				} else {
					let cause = if model.closed(p) {
						RefusalCause::LineageClosed
					} else {
						if model.clock_ms < p.threshold() {
							labels.push("abort concluded before T".into());
						}
						RefusalCause::Aborted
					};
					let status = p.concluded(Some(cause), index);
					(
						request,
						Expect::Decision(DecisionResult::Terminal {
							reservation: p.rsv,
							status,
						}),
						Effect::Conclude {
							parent,
							status,
							clock_ms: model.clock_ms,
							by: what,
						},
					)
				}
			}
			Action::Resolve { parent } => {
				let p = parent_of(parent)?;
				let request = decision(DecisionCommand::Resolve {
					key: p.claim.key,
					request_digest: p.claim.request_digest,
				});
				if p.terminal() {
					labels.push(format!("{what} answered existing"));
					(request, Expect::Decision(p.existing()), Effect::None)
				} else if model.closed(p) {
					let status = p.concluded(Some(RefusalCause::LineageClosed), index);
					(
						request,
						Expect::Decision(DecisionResult::Terminal {
							reservation: p.rsv,
							status,
						}),
						Effect::Conclude {
							parent,
							status,
							clock_ms: model.clock_ms,
							by: what,
						},
					)
				} else {
					labels.push(format!("{what} answered StillOpen"));
					(
						request,
						Expect::Decision(DecisionResult::StillOpen),
						Effect::None,
					)
				}
			}
			Action::CloseLineage { parent, child } => {
				let p = parent_of(parent)?;
				let range_start = p
					.claim
					.children
					.get(child)
					.ok_or_else(|| format!("parent {parent} has no child {child}"))?
					.lineage
					.range_start;
				let (holder, range) = fixture::universe()
					.into_iter()
					.find(|(_, range)| range.0 == range_start)
					.ok_or("no universe range")?;
				let expiry = self.state.leases[&range.0].lease_expiry.physical_ms;
				let request = fixture::grant_request(
					&self.state,
					fixture::lease(holder, range, expiry + 1, expiry + 1_000),
				);
				for other in &model.parents {
					if other.bound.iter().any(|(start, _)| *start == range_start) {
						if other.terminal() {
							labels.push("closure after terminal".into());
						} else if !model.closed(other) {
							labels.push("closure while reserved".into());
						}
					}
				}
				(request, Expect::Granted, Effect::Close { range_start })
			}
		})
	}

	/// The settlement rule, in the contract's order: a terminal parent answers its record; a
	/// closed bound lineage concludes LineageClosed with the clock untouched; otherwise
	/// `now = max(clock, stamp)` below `T` changes nothing, and at or past `T` the clock moves
	/// to `now` and the parent concludes GraceElapsed.
	fn settle(
		&mut self,
		parent: usize,
		stamp_ms: u64,
		index: u64,
		what: &'static str,
		labels: &mut Vec<String>,
	) -> (DecisionResult, Effect) {
		let model = &self.model;
		let p = &model.parents[parent];
		if p.terminal() {
			labels.push(format!("{what} answered existing"));
			if matches!(p.status, ParentStatus::Accepted { .. }) {
				labels.push("order finalize then settle".into());
			}
			if what == "duplicate settle" {
				labels.push("duplicate at a fresh index answered the original dec".into());
			}
			return (p.existing(), Effect::None);
		}
		if model.closed(p) {
			let status = p.concluded(Some(RefusalCause::LineageClosed), index);
			return (
				DecisionResult::Terminal {
					reservation: p.rsv,
					status,
				},
				Effect::Conclude {
					parent,
					status,
					clock_ms: model.clock_ms,
					by: what,
				},
			);
		}
		let now = model.clock_ms.max(stamp_ms);
		let threshold = p.threshold();
		let source = if stamp_ms >= model.clock_ms {
			"stamp"
		} else {
			"clock"
		};
		match now as i128 - threshold as i128 {
			-1 => labels.push(format!("edge {source} T-1")),
			0 => labels.push(format!("edge {source} T")),
			1 => labels.push(format!("edge {source} T+1")),
			_ => {}
		}
		if now < threshold {
			labels.push(format!("{what} refused NotYetSettleable"));
			self.model.parents[parent].refused_early = true;
			return (
				DecisionResult::Refused(DecisionRefusal::NotYetSettleable),
				Effect::None,
			);
		}
		if p.refused_early {
			labels.push("settlement concluded after an earlier NotYetSettleable".into());
		}
		let status = p.concluded(Some(RefusalCause::GraceElapsed), index);
		(
			DecisionResult::Terminal {
				reservation: p.rsv,
				status,
			},
			Effect::Conclude {
				parent,
				status,
				clock_ms: now,
				by: what,
			},
		)
	}

	/// Runs one action: predict, apply, compare, then check the whole state against the oracle.
	fn step(&mut self, action: Action, want: Option<Want>) -> Result<(), String> {
		let action = self.resolve(action);
		if let Action::DuplicateSettle { parent } = action
			&& self.model.parents[parent].last_settle.is_none()
		{
			if want.is_some() {
				return Err(format!("parent {parent} has no settlement to duplicate"));
			}
			self.coverage
				.hit("duplicate without an earlier settlement skipped");
			return Ok(());
		}
		self.step_resolved(action, want)
			.map_err(|error| format!("resolved as {action:?}: {error}"))
	}

	/// An ordinal past the admitted parents (a generated Reserve can be refused) names parent
	/// `n mod count`; a child past the parent's children names `child mod children`.
	fn resolve(&self, action: Action) -> Action {
		let count = self.model.parents.len().max(1);
		let stamp = |stamp: Stamp| match stamp {
			Stamp::Threshold { of, by } => Stamp::Threshold { of: of % count, by },
			base => base,
		};
		match action {
			Action::Reserve { shape, stamp: s } => Action::Reserve {
				shape,
				stamp: stamp(s),
			},
			Action::RetryReserve { parent, stamp: s } => Action::RetryReserve {
				parent: parent % count,
				stamp: stamp(s),
			},
			Action::Settle { parent, stamp: s } => Action::Settle {
				parent: parent % count,
				stamp: stamp(s),
			},
			Action::DuplicateSettle { parent } => Action::DuplicateSettle {
				parent: parent % count,
			},
			Action::MisboundSettle { parent, stamp: s } => Action::MisboundSettle {
				parent: parent % count,
				stamp: stamp(s),
			},
			Action::Finalize { parent } => Action::Finalize {
				parent: parent % count,
			},
			Action::Abort { parent } => Action::Abort {
				parent: parent % count,
			},
			Action::Resolve { parent } => Action::Resolve {
				parent: parent % count,
			},
			Action::CloseLineage { parent, child } => {
				let parent = parent % count;
				let children = self
					.model
					.parents
					.get(parent)
					.map_or(1, |p| p.claim.children.len());
				Action::CloseLineage {
					parent,
					child: child % children,
				}
			}
		}
	}

	fn step_resolved(&mut self, action: Action, want: Option<Want>) -> Result<(), String> {
		let bytes_before = unit::encoded(&self.state);
		let index_before = decisions(&self.state).settleable().clone();
		let far_before = self.model.blocking_point(self.cuts[1]);
		let index = self.next_index();
		let mut labels = Vec::new();
		let (request, expected, effect) = self.expect(action, index, &mut labels)?;
		let predicted = want_of(&expected, index);
		if let Some(want) = want
			&& want != predicted
		{
			return Err(format!(
				"the corpus wants {want:?}; the oracle predicts {predicted:?}"
			));
		}
		let response = self.apply(index, request);
		match (&expected, &response) {
			(Expect::Granted, response) if granted(response) => {}
			(Expect::Decision(expected), WendelonResponse::Decision(actual))
				if expected == actual => {}
			(Expect::Granted, actual) => {
				return Err(format!(
					"at index {index}: expected a granted regrant, actual {actual:?}"
				));
			}
			(Expect::Decision(expected), actual) => {
				return Err(format!(
					"at index {index}: expected {expected:?}, actual {actual:?}"
				));
			}
		}
		let no_effect = matches!(effect, Effect::None);
		match effect {
			Effect::None => {}
			Effect::Reserve(parent) => {
				self.model.clock_ms = parent.reserved_ms;
				self.model.parents.push(parent);
			}
			Effect::Conclude {
				parent,
				status,
				clock_ms,
				by,
			} => {
				let cause = match status {
					ParentStatus::Refused { cause, .. } => format!("{cause:?}"),
					_ => "Accepted".into(),
				};
				labels.push(format!("{by} concluded {cause}"));
				self.model.clock_ms = clock_ms;
				let p = &mut self.model.parents[parent];
				p.status = status;
				p.decided_by = Some(by);
				if self.model.blocking_point(self.cuts[1]) != far_before {
					labels.push("far-cut blocking point moved by a conclusion".into());
				}
			}
			Effect::Close { range_start } => {
				*self.model.closures.entry(range_start).or_default() += 1;
				self.model
					.regranted_at
					.insert(range_start, self.model.clock_ms);
			}
		}
		if no_effect {
			if unit::encoded(&self.state) != bytes_before {
				return Err(format!(
					"at index {index}: a no-effect result {response:?} changed the encoded state"
				));
			}
			if *decisions(&self.state).settleable() != index_before {
				return Err(format!(
					"at index {index}: a no-effect result {response:?} changed the settleable index"
				));
			}
		}
		self.coverage.steps += 1;
		for label in labels {
			self.coverage.hit(label);
		}
		self.check_state()
	}

	/// The recorded state against the oracle, read through accessors only.
	fn check_state(&self) -> Result<(), String> {
		let decided = decisions(&self.state);
		for (n, parent) in self.model.parents.iter().enumerate() {
			let Some(body) = decided.body(parent.rsv) else {
				return Err(format!("parent {n}: no body at rsv {}", parent.rsv));
			};
			if body.status != parent.status || body.reserved_ms != parent.reserved_ms {
				return Err(format!(
					"parent {n} (rsv {}): expected {:?} reserved at {}, actual {:?} reserved at {}",
					parent.rsv, parent.status, parent.reserved_ms, body.status, body.reserved_ms
				));
			}
		}
		if decided.clock_ms() != self.model.clock_ms {
			return Err(format!(
				"expected clock {}, actual {}",
				self.model.clock_ms,
				decided.clock_ms()
			));
		}
		if decided.live() != self.model.live() {
			return Err(format!(
				"expected live {}, actual {}",
				self.model.live(),
				decided.live()
			));
		}
		let expected = self.model.settleable();
		if *decided.settleable() != expected {
			return Err(format!(
				"expected settleable {expected:?}, actual {:?}",
				decided.settleable()
			));
		}
		for cut in self.cuts {
			let expected = self.model.blocking_point(cut);
			let actual =
				crate::consensus::decisions::generations::blocking_point_for_test(&self.state, cut);
			if actual != expected {
				return Err(format!(
					"cut {cut}: expected blocking point {expected:?}, actual {actual:?}"
				));
			}
		}
		// Wendelon ADR 0179: at every cut up to the last applied index, the one walk gives the
		// answer of the search it replaced, and reads no record twice.
		for last in 0..=self.index + 1 {
			use crate::consensus::decisions::generations;
			let (walked, read) = generations::records_read_for_test(|| {
				generations::highest_closed_cut_for_test(&self.state, last)
			});
			let searched = generations::highest_closed_cut_by_search_for_test(&self.state, last);
			if walked != searched {
				return Err(format!(
					"closed cut at or below {last}: the walk gives {walked:?}, the search {searched:?}"
				));
			}
			if read > (decided.bodies().len() + decided.noops().len()) as u64 {
				return Err(format!(
					"closed cut at or below {last}: the walk read {read} records"
				));
			}
		}
		decided.validate().map_err(|e| e.to_string())
	}

	/// The identical log from the same initial state: the same response and encoded state at
	/// every entry; then a decode rebuild of the final state derives the oracle's index.
	fn replay(&mut self, fixture: Fixture) -> Result<(), String> {
		let mut replayed = initial(fixture);
		for ((index, request), (response, bytes)) in self.log.iter().zip(&self.observed) {
			let again = apply_request_at_index_for_test(&mut replayed, request.clone(), *index);
			if again != *response {
				return Err(format!(
					"replay at index {index}: first {response:?}, again {again:?}"
				));
			}
			if unit::encoded(&replayed) != *bytes {
				return Err(format!(
					"replay at index {index}: the encoded state differs"
				));
			}
		}
		self.coverage.hit("replay identical");
		let mut decoded: DecisionState = postcard::from_bytes(&unit::encoded(&self.state))
			.map_err(|error| format!("decode: {error}"))?;
		decoded.restore_table_operations()?;
		decoded.validate().map_err(|e| e.to_string())?;
		if *decoded.settleable() != self.model.settleable() {
			return Err(format!(
				"decode rebuild: expected settleable {:?}, actual {:?}",
				self.model.settleable(),
				decoded.settleable()
			));
		}
		Ok(())
	}
}

/// Runs one history; on a failure, the step it failed at and why.
fn run_history(
	fixture: Fixture,
	steps: &[(Action, Option<Want>)],
	gap_seed: Option<u64>,
	coverage: &mut Coverage,
	progress: &Cell<usize>,
) -> Result<(), (usize, String)> {
	let mut history = History {
		state: initial(fixture),
		model: Model {
			window_ms: fixture.window_ms(),
			clock_ms: 0,
			parents: Vec::new(),
			closures: BTreeMap::new(),
			regranted_at: BTreeMap::new(),
		},
		index: 0,
		gaps: gap_seed.map(SplitMix),
		log: Vec::new(),
		observed: Vec::new(),
		cuts: [0, u64::MAX],
		coverage,
	};
	history
		.setup()
		.map_err(|error| (0, format!("setup: {error}")))?;
	for (n, (action, want)) in steps.iter().enumerate() {
		progress.set(n);
		history.step(*action, *want).map_err(|error| (n, error))?;
	}
	progress.set(steps.len());
	history
		.replay(fixture)
		.map_err(|error| (steps.len(), error))?;
	history.coverage.histories += 1;
	Ok(())
}

/// Runs one history and panics with a reproducible report on any failure, a product panic
/// included.
fn check(
	name: &str,
	replay: &str,
	fixture: Fixture,
	steps: &[(Action, Option<Want>)],
	gap_seed: Option<u64>,
	coverage: &mut Coverage,
) {
	let progress = Cell::new(0);
	let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
		run_history(fixture, steps, gap_seed, coverage, &progress)
	}));
	let (at, detail) = match outcome {
		Ok(Ok(())) => return,
		Ok(Err(failure)) => failure,
		Err(panic) => {
			let message = panic
				.downcast_ref::<String>()
				.cloned()
				.or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
				.unwrap_or_default();
			(progress.get(), format!("panicked: {message}"))
		}
	};
	let prefix: Vec<String> = steps
		.iter()
		.take(at + 1)
		.enumerate()
		.map(|(n, (action, want))| format!("    {n}: {action:?} want {want:?}"))
		.collect();
	panic!(
		"settlement model failure\n  history: {name}\n  fixture: {fixture:?}\n  index gaps: \
		 {gap_seed:?}\n  failing step: {at} of {}\n  action prefix:\n{}\n  {detail}\n  replay: \
		 {replay}",
		steps.len(),
		prefix.join("\n")
	);
}

fn replay_command(var: &str, value: &str, test: &str) -> String {
	format!(
		"cd nilket && {var}={value} scripts/cargo-cgroup nextest run -p wendelon --lib -E \
		 'test(={test})' --no-capture"
	)
}

/// One seed's history: a fixture, 8 to 24 actions over at most four parents, stamps at and
/// around the thresholds, and the index gaps' own seed.
fn generate(seed: u64) -> (Fixture, Vec<(Action, Option<Want>)>, u64) {
	let mut rng = SplitMix(seed);
	let fixture = rng.pick(&[Fixture::Disabled, Fixture::Windowed]);
	let length = 8 + rng.below(17);
	let shapes = [
		Shape::One,
		Shape::Two { coordinator: 0 },
		Shape::Two { coordinator: 1 },
	];
	let mut parents = vec![rng.pick(&shapes)];
	let mut settled = BTreeSet::new();
	let mut actions = vec![Action::Reserve {
		shape: parents[0],
		stamp: Stamp::Base(0),
	}];
	let half = (GRACE_MS / 2) as i64;
	while actions.len() < length {
		let parent = rng.below(parents.len());
		let stamp = match rng.below(6) {
			0 => Stamp::Base(rng.pick(&[0, 1, GRACE_MS / 2])),
			1 => Stamp::Threshold {
				of: rng.below(parents.len()),
				by: rng.pick(&[-1, 0, 1]),
			},
			2 => Stamp::Threshold {
				of: parent,
				by: rng.pick(&[-half, half]),
			},
			_ => Stamp::Threshold {
				of: parent,
				by: rng.pick(&[-1, 0, 1]),
			},
		};
		let action = match rng.below(16) {
			0 | 1 if parents.len() < MAX_PARENTS => {
				let shape = rng.pick(&shapes);
				parents.push(shape);
				let stamp = match rng.below(2) {
					0 => Stamp::Base(rng.pick(&[0, 1_000, GRACE_MS / 2])),
					_ => Stamp::Threshold {
						of: rng.below(parents.len() - 1),
						by: rng.pick(&[-1, 0, 1]),
					},
				};
				Action::Reserve { shape, stamp }
			}
			6 if settled.contains(&parent) => Action::DuplicateSettle { parent },
			7 => Action::MisboundSettle { parent, stamp },
			8 | 9 => Action::Finalize { parent },
			10 => Action::Abort { parent },
			11 => Action::Resolve { parent },
			12 => Action::RetryReserve { parent, stamp },
			13 => Action::CloseLineage {
				parent,
				child: match parents[parent] {
					Shape::One => 0,
					Shape::Two { .. } => rng.below(2),
				},
			},
			_ => {
				settled.insert(parent);
				Action::Settle { parent, stamp }
			}
		};
		actions.push(action);
	}
	let gap_seed = rng.next();
	(
		fixture,
		actions.into_iter().map(|action| (action, None)).collect(),
		gap_seed,
	)
}

const LOW: Stamp = Stamp::Base(0);
const ONE: Shape = Shape::One;
const TWO: Shape = Shape::Two { coordinator: 0 };
const TWO_BY_SECOND: Shape = Shape::Two { coordinator: 1 };

fn at(of: usize, by: i64) -> Stamp {
	Stamp::Threshold { of, by }
}

fn reserve(shape: Shape, stamp: Stamp) -> Action {
	Action::Reserve { shape, stamp }
}

fn retry(parent: usize, stamp: Stamp) -> Action {
	Action::RetryReserve { parent, stamp }
}

fn settle(parent: usize, stamp: Stamp) -> Action {
	Action::Settle { parent, stamp }
}

fn duplicate(parent: usize) -> Action {
	Action::DuplicateSettle { parent }
}

fn misbound(parent: usize, stamp: Stamp) -> Action {
	Action::MisboundSettle { parent, stamp }
}

fn finalize(parent: usize) -> Action {
	Action::Finalize { parent }
}

fn abort(parent: usize) -> Action {
	Action::Abort { parent }
}

fn resolve(parent: usize) -> Action {
	Action::Resolve { parent }
}

fn close(parent: usize, child: usize) -> Action {
	Action::CloseLineage { parent, child }
}

/// The named boundary corpus: each case's expected answer per step is written out, and the
/// oracle must predict it before the reducer is asked.
fn corpus() -> Vec<(&'static str, Fixture, Vec<(Action, Want)>)> {
	use Fixture::{Disabled, Windowed};
	use RefusalCause::{Aborted, GraceElapsed, LineageClosed};
	use Want::*;
	vec![
		(
			"stamp edges T-1 and T, then a late and a duplicate settlement",
			Disabled,
			vec![
				(reserve(TWO, LOW), Reserved),
				(settle(0, at(0, -1)), NotYet),
				(duplicate(0), NotYet),
				(settle(0, at(0, 0)), Refused(GraceElapsed)),
				(settle(0, at(0, 1)), Existing),
				(duplicate(0), Existing),
			],
		),
		(
			"stamp edge T+1, then the settlement before Finalize",
			Windowed,
			vec![
				(reserve(ONE, LOW), Reserved),
				(settle(0, at(0, 1)), Refused(GraceElapsed)),
				(finalize(0), Existing),
				(retry(0, at(0, 1)), Existing),
			],
		),
		(
			"committed clock edges T-1, T and T+1 under a stale stamp",
			Disabled,
			vec![
				(reserve(TWO, LOW), Reserved),
				(reserve(ONE, at(0, -1)), Reserved),
				(settle(0, LOW), NotYet),
				(reserve(TWO_BY_SECOND, at(0, 0)), Reserved),
				(settle(0, LOW), Refused(GraceElapsed)),
				(reserve(TWO, at(1, 1)), Reserved),
				(settle(1, LOW), Refused(GraceElapsed)),
				(settle(2, LOW), Refused(GraceElapsed)),
				(settle(3, LOW), NotYet),
			],
		),
		(
			"Finalize before the settlement",
			Windowed,
			vec![
				(reserve(TWO, LOW), Reserved),
				(finalize(0), Accepted),
				(settle(0, at(0, 0)), Existing),
				(duplicate(0), Existing),
				(misbound(0, at(0, 0)), Existing),
				(abort(0), Existing),
			],
		),
		(
			"the settlement before Finalize",
			Disabled,
			vec![
				(reserve(TWO_BY_SECOND, LOW), Reserved),
				(settle(0, at(0, 0)), Refused(GraceElapsed)),
				(finalize(0), Existing),
				(abort(0), Existing),
				(resolve(0), Existing),
			],
		),
		(
			"Abort before the horizon",
			Windowed,
			vec![
				(reserve(TWO, LOW), Reserved),
				(settle(0, at(0, -1)), NotYet),
				(abort(0), Refused(Aborted)),
				(settle(0, at(0, 0)), Existing),
				(finalize(0), Existing),
			],
		),
		(
			"a closure before the settlement takes precedence over the clock",
			Disabled,
			vec![
				(reserve(TWO, LOW), Reserved),
				(close(0, 1), Granted),
				(settle(0, at(0, -1)), Refused(LineageClosed)),
				(resolve(0), Existing),
				(settle(0, at(0, 0)), Existing),
			],
		),
		(
			"a closure before Abort",
			Windowed,
			vec![
				(reserve(ONE, LOW), Reserved),
				(close(0, 0), Granted),
				(abort(0), Refused(LineageClosed)),
				(settle(0, at(0, 0)), Existing),
			],
		),
		(
			"a closure after the terminal changes no outcome",
			Windowed,
			vec![
				(reserve(TWO, LOW), Reserved),
				(settle(0, at(0, 0)), Refused(GraceElapsed)),
				(close(0, 0), Granted),
				(resolve(0), Existing),
				(finalize(0), Existing),
				(duplicate(0), Existing),
			],
		),
		(
			"retries, and a duplicate that concludes once the committed clock reaches T",
			Disabled,
			vec![
				(reserve(TWO, LOW), Reserved),
				(settle(0, LOW), NotYet),
				(retry(0, at(0, 1)), Reserved),
				(settle(0, at(0, -1)), NotYet),
				(reserve(ONE, at(0, 0)), Reserved),
				(duplicate(0), Refused(GraceElapsed)),
				(duplicate(0), Existing),
				(retry(0, LOW), Existing),
			],
		),
		(
			"a misbound settlement changes nothing",
			Windowed,
			vec![
				(reserve(TWO_BY_SECOND, LOW), Reserved),
				(misbound(0, at(0, 0)), Mismatch),
				(settle(0, at(0, 0)), Refused(GraceElapsed)),
				(misbound(0, at(0, 0)), Existing),
			],
		),
		(
			"one closure, two parents: only the bound one concludes LineageClosed",
			Windowed,
			vec![
				(reserve(TWO_BY_SECOND, LOW), Reserved),
				(reserve(ONE, Stamp::Base(1_000)), Reserved),
				(close(0, 1), Granted),
				(settle(1, at(1, 0)), Refused(GraceElapsed)),
				(settle(0, at(0, 0)), Refused(LineageClosed)),
				(resolve(0), Existing),
			],
		),
		(
			"Resolve of an open parent changes nothing",
			Disabled,
			vec![
				(reserve(TWO, LOW), Reserved),
				(resolve(0), StillOpen),
				(settle(0, at(0, 0)), Refused(GraceElapsed)),
				(resolve(0), Existing),
			],
		),
		(
			"a Reserve after a closure binds the new lineage",
			Disabled,
			vec![
				(reserve(TWO, LOW), Reserved),
				(close(0, 0), Granted),
				(reserve(TWO, LOW), BelowFloor),
				(reserve(TWO, at(0, -1)), Reserved),
				(settle(1, at(1, 0)), Refused(GraceElapsed)),
				(finalize(0), Refused(LineageClosed)),
				(resolve(0), Existing),
			],
		),
		(
			"a stranded parent holds the blocking point until its settlement",
			Windowed,
			vec![
				(reserve(TWO, LOW), Reserved),
				(reserve(ONE, Stamp::Base(10)), Reserved),
				(reserve(TWO, Stamp::Base(20)), Reserved),
				(finalize(2), Accepted),
				(finalize(1), Accepted),
				(settle(0, at(0, -1)), NotYet),
				(settle(0, at(0, 0)), Refused(GraceElapsed)),
			],
		),
		(
			"a closed parent concluded by Resolve, then a settlement answers it",
			Disabled,
			vec![
				(reserve(TWO_BY_SECOND, LOW), Reserved),
				(close(0, 0), Granted),
				(resolve(0), Refused(LineageClosed)),
				(settle(0, at(0, 0)), Existing),
			],
		),
	]
}

#[test]
fn a_named_boundary_corpus_matches_an_independent_model() {
	assert_eq!(PARENT_SETTLEMENT_GRACE_MS, GRACE_MS);
	let only = std::env::var(CASE_VAR).ok();
	let started = std::time::Instant::now();
	let mut coverage = Coverage::default();
	let mut ran = 0;
	for (name, fixture, steps) in corpus() {
		if only.as_deref().is_some_and(|only| only != name) {
			continue;
		}
		ran += 1;
		let steps: Vec<(Action, Option<Want>)> = steps
			.into_iter()
			.map(|(action, want)| (action, Some(want)))
			.collect();
		let replay = replay_command(CASE_VAR, &format!("'{name}'"), CORPUS_TEST);
		check(name, &replay, fixture, &steps, None, &mut coverage);
	}
	assert!(ran > 0, "no corpus case is named {only:?}");
	coverage.print("corpus", started.elapsed());
	if only.is_none() {
		coverage.require(
			"the corpus",
			&[
				"edge stamp T-1",
				"edge stamp T",
				"edge stamp T+1",
				"edge clock T-1",
				"edge clock T",
				"edge clock T+1",
				"settle concluded GraceElapsed",
				"settle concluded LineageClosed",
				"duplicate settle concluded GraceElapsed",
				"finalize concluded Accepted",
				"finalize concluded LineageClosed",
				"abort concluded Aborted",
				"abort concluded LineageClosed",
				"abort concluded before T",
				"resolve concluded LineageClosed",
				"resolve answered StillOpen",
				"settle refused NotYetSettleable",
				"duplicate settle refused NotYetSettleable",
				"misbound settle refused EvidenceMismatch",
				"order finalize then settle",
				"order settle then finalize",
				"closure while reserved",
				"closure after terminal",
				"reserve retry answered Reserved",
				"reserve retry answered existing",
				"reserve refused BelowTenureFloor",
				"duplicate at a fresh index answered the original dec",
				"settlement concluded after an earlier NotYetSettleable",
				"far-cut blocking point moved by a conclusion",
				"replay identical",
			],
		);
	}
}

#[test]
fn a_bounded_seed_sweep_matches_an_independent_model() {
	let only = std::env::var(SEED_VAR)
		.ok()
		.map(|seed| seed.parse::<u64>().expect("a seed is a u64"));
	let started = std::time::Instant::now();
	let mut coverage = Coverage::default();
	let seeds: Vec<u64> = match only {
		Some(seed) => vec![seed],
		None => SWEEP_SEEDS.collect(),
	};
	for seed in seeds {
		let (fixture, steps, gap_seed) = generate(seed);
		let replay = replay_command(SEED_VAR, &seed.to_string(), SWEEP_TEST);
		check(
			&format!("seed {seed}"),
			&replay,
			fixture,
			&steps,
			Some(gap_seed),
			&mut coverage,
		);
	}
	coverage.print("sweep", started.elapsed());
	if only.is_none() {
		coverage.require(
			"the sweep",
			&[
				"order finalize then settle",
				"order settle then finalize",
				"settle concluded GraceElapsed",
				"settle concluded LineageClosed",
				"finalize concluded Accepted",
				"finalize concluded LineageClosed",
				"abort concluded Aborted",
				"settle refused NotYetSettleable",
				"closure while reserved",
				"closure after terminal",
				"duplicate at a fresh index answered the original dec",
				"replay identical",
			],
		);
	}
}
