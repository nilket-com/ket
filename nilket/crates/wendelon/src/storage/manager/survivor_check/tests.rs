//! ADR 0163: the checks of a slab rewrite answer as the pairwise rules they replace, in steps
//! that grow with the rows, and a large cleanup finishes.

use super::*;
use crate::storage::index::certified_base::{
	BaseEntry, CoherentFacts, DebtRecord, DebtSource, VersionFacts, VersionKey, VersionRef,
};
use crate::storage::manager::certified_cleanup::{
	CleanupCandidate, ContentEvidence, StoredCopy, reclaimed_candidates,
};
use crate::storage::manager::certified_lsm::LookupSteps;

/// A small deterministic generator: the sets below are the same in every run.
struct Draw(u64);

impl Draw {
	fn below(&mut self, bound: u64) -> u64 {
		self.0 = self
			.0
			.wrapping_mul(6_364_136_223_846_793_005)
			.wrapping_add(1_442_695_040_888_963_407);
		(self.0 >> 33) % bound
	}
}

/// The `row`th row of the frame at `frame`.
fn location(frame: u64, row: u32, at: u64, is_tombstone: bool) -> RecordLocation {
	RecordLocation {
		slab_id: SlabId::new(7),
		offset: frame * 4096,
		length: 4096,
		hlc: hlc(at),
		record_row_index: RecordRowIndex::new(row),
		is_tombstone,
		placement: PlacementSemantics::RawLocality,
		partition: None,
	}
}

fn record(key: u64, old_location: RecordLocation, reclaim: bool) -> CompactionRecord {
	CompactionRecord {
		tenant_id: tenant(),
		key_identity: id(key),
		routing_locality: Locality::new(key),
		old_location,
		reclaim,
		retention_ambiguous: false,
		retention_lag_seconds: 0,
	}
}

fn relocated(record: &CompactionRecord) -> RelocatedRecord {
	RelocatedRecord {
		tenant_id: record.tenant_id,
		key_identity: record.key_identity,
		routing_locality: record.routing_locality,
		old_location: record.old_location,
		new_location: RecordLocation {
			slab_id: SlabId::new(8),
			..record.old_location
		},
	}
}

fn survivors(records: &[CompactionRecord]) -> Vec<RelocatedRecord> {
	records
		.iter()
		.filter(|record| !record.reclaim)
		.map(relocated)
		.collect()
}

/// The rule as it stood before ADR 0163, word for word.
fn pairwise(records: &[CompactionRecord], relocations: &[RelocatedRecord]) -> bool {
	let survivor_count = records.iter().filter(|record| !record.reclaim).count();
	!(relocations.len() != survivor_count
		|| relocations.iter().any(|relocation| {
			records
				.iter()
				.any(|record| record.reclaim && record.old_location == relocation.old_location)
		}))
}

#[test]
fn the_survivor_check_equals_the_pairwise_rule() {
	// Two rows of one frame, two copies of one key, a tombstone, and reclaimed rows among them.
	let records = [
		record(1, location(0, 0, 10, false), false),
		record(2, location(0, 1, 10, false), true),
		record(3, location(1, 0, 11, false), false),
		record(3, location(2, 0, 12, false), true),
		record(4, location(3, 0, 13, true), false),
		record(5, location(4, 0, 14, true), true),
	];
	let whole = survivors(&records);
	let mut elsewhere_placed = whole.clone();
	elsewhere_placed[0].old_location.placement = PlacementSemantics::Partitioned;
	let mut reclaimed_elsewhere_placed = whole.clone();
	reclaimed_elsewhere_placed[0] = relocated(&records[1]);
	reclaimed_elsewhere_placed[0].old_location.placement = PlacementSemantics::Partitioned;
	let mut one_reclaimed = whole.clone();
	one_reclaimed[2] = relocated(&records[5]);
	let mut one_twice = whole.clone();
	one_twice[1] = one_twice[0];
	let mut too_many = whole.clone();
	too_many.push(whole[0]);
	let mut reversed = whole.clone();
	reversed.reverse();
	for (what, relocations, accepted) in [
		("the survivors", whole.clone(), true),
		("in another order", reversed, true),
		("one too few", whole[1..].to_vec(), false),
		("one too many", too_many, false),
		("none", Vec::new(), false),
		("a reclaimed row for a kept one", one_reclaimed, false),
		(
			"another placement, the same location",
			elsewhere_placed,
			true,
		),
		(
			"a reclaimed row under another placement",
			reclaimed_elsewhere_placed,
			false,
		),
		// Neither rule compares the sets one to one.
		("a kept row twice, another missing", one_twice, true),
	] {
		assert_eq!(
			pairwise(&records, &relocations),
			accepted,
			"premise: {what}"
		);
		assert_eq!(
			relocations_match_survivors(&records, &relocations),
			accepted,
			"{what}"
		);
	}
	assert!(relocations_match_survivors(&[], &[]));

	let mut draw = Draw(0x0163);
	let (mut accepted, mut refused) = (0, 0);
	for _ in 0..2_000 {
		// Few frames and rows, so that records share locations.
		let records: Vec<_> = (0..draw.below(12))
			.map(|_| {
				record(
					draw.below(4),
					location(draw.below(3), draw.below(3) as u32, 10, draw.below(4) == 0),
					draw.below(3) == 0,
				)
			})
			.collect();
		let mut relocations = survivors(&records);
		if !records.is_empty() {
			let other = relocated(&records[draw.below(records.len() as u64) as usize]);
			match draw.below(4) {
				0 => relocations.push(other),
				1 => drop(relocations.pop()),
				2 => {
					relocations.pop();
					relocations.push(other);
				}
				_ => {}
			}
		}
		let expected = pairwise(&records, &relocations);
		assert_eq!(
			relocations_match_survivors(&records, &relocations),
			expected
		);
		if expected {
			accepted += 1;
		} else {
			refused += 1;
		}
	}
	assert!(
		accepted > 200 && refused > 200,
		"premise: both answers occur ({accepted}, {refused})"
	);
}

#[test]
fn the_survivor_check_visits_each_row_once() {
	let steps_of = |rows: u64, reclaimed_every: Option<u64>| {
		let records: Vec<_> = (0..rows)
			.map(|n| {
				let reclaim = reclaimed_every.is_some_and(|every| n % every == 0);
				record(n, location(n / 1024, (n % 1024) as u32, 10, false), reclaim)
			})
			.collect();
		let relocations = survivors(&records);
		let mut steps = LookupSteps::default();
		assert!(relocations_match_survivors_counted(
			&records,
			&relocations,
			&mut steps
		));
		(steps.taken(), rows + relocations.len() as u64)
	};
	// Both sizes are measured before either is judged: a failure shows how the steps grow.
	let measured = [4_096, 8_192].map(|rows| (rows, steps_of(rows, Some(100))));
	println!("SURVIVOR_STEPS (rows, (steps, linear)) {measured:?}");
	for (rows, (steps, linear)) in measured {
		assert_eq!(
			steps, linear,
			"a step per record and per relocation, of {rows} rows"
		);
		// A recluster reclaims nothing: there is nothing to look up.
		assert_eq!(steps_of(rows, None).0, rows);
	}
}

/// One slab's candidates with the facts for exactly their versions, and evidence.
struct Cleanup {
	candidates: Vec<CleanupCandidate>,
	facts: CoherentFacts,
	evidence: Vec<ContentEvidence>,
}

const TABLE: TableObjectId = TableObjectId::new([0x63; 16]);
const OTHER_TABLE: TableObjectId = TableObjectId::new([0x64; 16]);

fn version(n: u64) -> VersionRef {
	VersionRef {
		tenant: tenant(),
		key_identity: *id(n).as_bytes(),
		hlc: hlc(100 + n % 3),
	}
}

fn version_key(n: u64) -> VersionKey {
	let version = version(n);
	VersionKey {
		tenant: version.tenant,
		table: TABLE,
		key_identity: version.key_identity,
		hlc: version.hlc,
	}
}

fn debt(n: u64, digest: u8, aged: bool) -> DebtRecord {
	DebtRecord {
		gid: 3,
		row_digest: [digest; 32],
		source: DebtSource::DisplacedBase {
			tombstone: n % 5 == 0,
		},
		aged,
	}
}

fn witness(n: u64, debt: &DebtRecord, tombstone: bool) -> ContentEvidence {
	ContentEvidence::check(
		version_key(n),
		debt,
		tombstone,
		&[StoredCopy {
			tombstone,
			row_digest: (!tombstone).then_some(debt.row_digest),
		}],
	)
	.expect("a witness")
}

/// The decision as it stood before ADR 0163, word for word.
fn existential(cleanup: &Cleanup) -> (Vec<bool>, Vec<bool>) {
	let Cleanup {
		candidates,
		facts,
		evidence,
	} = cleanup;
	let reclaim = candidates
		.iter()
		.map(|candidate| {
			let Ok(at) = facts.candidates().binary_search(&candidate.version) else {
				return false;
			};
			let fact = facts.get(at);
			let Some((key, debt)) = &fact.debt else {
				return false;
			};
			let key = *key;
			if fact.ambiguous
				|| candidate
					.frame_table
					.is_some_and(|table| table != key.table)
			{
				return false;
			}
			let protected_by_base = fact.base.as_ref().is_some_and(|base| base.hlc == key.hlc);
			let matched = evidence
				.iter()
				.any(|evidence| evidence.matches(key, debt, candidate.tombstone));
			!fact.owned && !protected_by_base && matched
		})
		.collect::<Vec<bool>>();
	let aged = candidates
		.iter()
		.zip(&reclaim)
		.map(|(candidate, reclaimed)| {
			*reclaimed
				&& facts
					.candidates()
					.binary_search(&candidate.version)
					.ok()
					.and_then(|at| facts.get(at).debt.as_ref().map(|(_, debt)| debt.aged))
					.unwrap_or(false)
		})
		.collect();
	(reclaim, aged)
}

fn drawn_cleanup(draw: &mut Draw) -> Cleanup {
	let versions = 1 + draw.below(8);
	let mut read: Vec<(VersionRef, VersionFacts)> = Vec::new();
	let mut evidence = Vec::new();
	for n in 0..versions {
		let debt_record = debt(n, draw.below(2) as u8, draw.below(2) == 0);
		read.push((
			version(n),
			VersionFacts {
				debt: (draw.below(8) != 0).then(|| (version_key(n), debt_record.clone())),
				ambiguous: draw.below(8) == 0,
				base: (draw.below(6) == 0).then(|| BaseEntry {
					tenant: tenant(),
					table: TABLE,
					key_identity: version(n).key_identity,
					hlc: hlc(100 + draw.below(3)),
					row_digest: [0; 32],
					tombstone: false,
					position: 0,
				}),
				owned: draw.below(8) == 0,
			},
		));
		// None, one or several witnesses: for this debt or another, of either kind.
		for _ in 0..draw.below(4) {
			let found = if draw.below(3) == 0 {
				debt(n, 0xEE, debt_record.aged)
			} else {
				debt_record.clone()
			};
			evidence.push(witness(n, &found, draw.below(3) == 0));
		}
	}
	// Evidence for a version that is not in the slab.
	evidence.push(witness(90, &debt(90, 0, false), false));
	for at in (1..evidence.len()).rev() {
		evidence.swap(at, draw.below(at as u64 + 1) as usize);
	}
	read.sort_by_key(|(version, _)| *version);
	let mut candidates = Vec::new();
	for n in 0..versions {
		// One to three copies of a version, of either kind.
		for _ in 0..=draw.below(3) {
			candidates.push(CleanupCandidate {
				version: version(n),
				frame_table: match draw.below(5) {
					0 => Some(OTHER_TABLE),
					1 | 2 => Some(TABLE),
					_ => None,
				},
				tombstone: draw.below(3) == 0,
			});
		}
	}
	let (references, facts) = read.into_iter().unzip();
	Cleanup {
		candidates,
		facts: CoherentFacts::for_test(3, references, facts),
		evidence,
	}
}

#[test]
fn a_cleanup_reclaims_exactly_as_the_existential_rule() {
	let mut draw = Draw(0x1630);
	let (mut reclaimed, mut kept, mut aged) = (0, 0, 0);
	for _ in 0..4_000 {
		let cleanup = drawn_cleanup(&mut draw);
		let expected = existential(&cleanup);
		assert_eq!(
			reclaimed_candidates(
				&cleanup.candidates,
				&cleanup.facts,
				&cleanup.evidence,
				&mut LookupSteps::default()
			),
			expected
		);
		reclaimed += expected.0.iter().filter(|reclaimed| **reclaimed).count();
		kept += expected.0.iter().filter(|reclaimed| !**reclaimed).count();
		aged += expected.1.iter().filter(|aged| **aged).count();
	}
	assert!(
		reclaimed > 2_000 && kept > 2_000 && aged > 500 && aged < reclaimed,
		"premise: every answer occurs ({reclaimed}, {kept}, {aged})"
	);
}

#[test]
fn a_cleanup_decision_does_not_compare_every_row_with_all_evidence() {
	let steps_of = |rows: u64| {
		let mut read: Vec<(VersionRef, VersionFacts)> = (0..rows)
			.map(|n| {
				let fact = VersionFacts {
					debt: Some((version_key(n), debt(n, 1, false))),
					ambiguous: false,
					base: None,
					owned: false,
				};
				(version(n), fact)
			})
			.collect();
		read.sort_by_key(|(version, _)| *version);
		let (references, facts) = read.into_iter().unzip();
		let facts = CoherentFacts::for_test(3, references, facts);
		let candidates: Vec<_> = (0..rows)
			.map(|n| CleanupCandidate {
				version: version(n),
				frame_table: None,
				tombstone: false,
			})
			.collect();
		let evidence: Vec<_> = (0..rows)
			.map(|n| witness(n, &debt(n, 1, false), false))
			.collect();
		let mut steps = LookupSteps::default();
		let (reclaimed, _) = reclaimed_candidates(&candidates, &facts, &evidence, &mut steps);
		assert!(reclaimed.iter().all(|reclaimed| *reclaimed));
		steps.taken()
	};
	let measured = [1_024_u64, 2_048, 4_096].map(|rows| (rows, steps_of(rows)));
	println!("DECISION_STEPS (rows, steps) {measured:?}");
	for (rows, steps) in measured {
		// Ordering and searching the evidence, and a few steps per row.
		let bound = rows * (4 * u64::from(rows.ilog2()) + 8);
		assert!(steps <= bound, "{steps} steps for {rows} rows");
		assert!(bound < rows * rows / 4, "premise: far below every pair");
	}
}

/// The whole rewrite of a large slab, in a release build: on main at 26673dad it took 80 s. The
/// bound was set before the first run with the new check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a release build and 200,000 rows; run by the gate of ADR 0163"]
async fn a_cleanup_of_two_hundred_thousand_rows_finishes_in_ten_seconds() {
	const ROWS: u64 = 200_000;
	let (fixture, mgr) = cleanup_fixture_with_rows("adr0163-large-cleanup", ROWS).await;
	let (job, plan) = cleanup_plan(&mgr, fixture.slab_id, fixture.keys[0]).await;
	assert_eq!(plan.reclaimed(), 1);
	let begun = std::time::Instant::now();
	let reclaimed = mgr
		.finish_certified_cleanup(
			job,
			&plan,
			&TableSchemaCatalog::default(),
			&SecondaryIndexCatalog::default(),
		)
		.await
		.unwrap();
	let took = begun.elapsed();
	println!("LARGE_CLEANUP rows={ROWS} rewrite_ms={}", took.as_millis());
	assert_eq!(reclaimed, Some(1));
	fixture.assert_rows(&mgr, false, "cleaned");
	for n in [0, 1, 1_023, 1_024, ROWS / 2, ROWS - 1] {
		let kept = mgr.lookup(tenant(), unlisted_row(n)).unwrap();
		let kept = kept.expect("an unlisted row stays");
		assert_ne!(kept.slab_id, fixture.slab_id, "row {n} was rewritten");
		assert!(mgr.read(kept).await.is_ok());
	}
	assert!(took < Duration::from_secs(10), "the rewrite took {took:?}");
}
