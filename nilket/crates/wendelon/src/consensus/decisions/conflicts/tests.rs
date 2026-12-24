//! Damage one fact at a time in a state written by the reducer. The digest,
//! accounting and snapshot checksum must let the damage reach the filter check.
use super::*;
use crate::consensus::decisions::tests as fixture;
use crate::consensus::raft_storage::decision_mode_tests::read_back;

fn example(kv: bool) -> SmState {
	let mut state = fixture::base(3);
	fixture::grant_all(&mut state);
	let mut key = fixture::key(fixture::T0, 1);
	if kv {
		key.namespace = ParentNamespace::Kv;
	}
	let mut claim = fixture::claim(key, fixture::children(&state, if kv { 1 } else { 2 }), 0);
	if kv {
		let only = &mut claim.children[0];
		only.rows = 1;
		only.range_end = only.range_start;
	}
	let DecisionResult::Reserved { reservation } =
		fixture::reserve(&mut state, &claim, fixture::T0)
	else {
		panic!("reserve");
	};
	let acks = fixture::quorum_acks(&claim, reservation);
	assert!(matches!(
		fixture::finalize(&mut state, &claim, acks),
		DecisionResult::Terminal {
			status: ParentStatus::Accepted { .. },
			..
		}
	));
	read_back(&state).unwrap();
	state
}

fn rejects(original: &SmState, reason: &str, change: impl FnOnce(&mut DecisionState)) {
	let mut s = original.clone();
	let d = s.decisions.as_mut().unwrap();
	change(d);
	let expected = format!("decisions: {reason}");
	assert_eq!(d.validate().unwrap_err().to_string(), expected);
	assert_eq!(read_back(&s).unwrap_err(), expected);
}

fn edit_claim(d: &mut DecisionState, edit: impl FnOnce(&mut Claim)) {
	let body = d.bodies.values_mut().next().unwrap();
	d.retained_claim_bytes -= body.claim_bytes;
	edit(&mut body.claim);
	body.claim_bytes = postcard::to_stdvec(&body.claim).unwrap().len() as u64;
	body.claim_digest = claim_digest(&body.claim);
	d.retained_claim_bytes += body.claim_bytes;
}

#[test]
fn corrupt_claims_reach_the_filter_validator() {
	let s = example(false);
	rejects(&s, "foreign read cut", |d| {
		edit_claim(d, |c| {
			c.read_cut = Some(ReadCut {
				cluster: [0x7f; 16],
				k: 0,
				schema_generation: 1,
			})
		})
	});
	rejects(&s, "empty conflict claim", |d| {
		edit_claim(d, |c| c.children.clear())
	});
	rejects(&example(true), "conflict buckets outside a table", |d| {
		edit_claim(d, |c| c.children[0].buckets = Buckets::from_ids([13]))
	});
	for i in [0, 1] {
		rejects(&s, "malformed conflict claim", |d| {
			edit_claim(d, |c| c.children[i].buckets = Buckets::default())
		});
	}
	rejects(&s, "malformed conflict claim", |d| {
		edit_claim(d, |c| {
			for kid in &mut c.children {
				kid.buckets = Buckets::default();
			}
			c.read_cut = Some(ReadCut {
				cluster: fixture::FIXTURE_CLUSTER,
				schema_generation: 1,
				k: 0,
			});
		})
	});
	rejects(&s, "malformed conflict claim", |d| {
		edit_claim(d, |c| c.children[0].buckets = Buckets(vec![1]))
	});
}

fn filter(d: &mut DecisionState) -> &mut Filter {
	d.conflicts.0.values_mut().next().unwrap()
}

#[test]
fn corruption_of_floor_membership_and_bounds_is_refused_on_decode() {
	let s = example(false);
	rejects(&s, "impossible conflict floor", |d| {
		filter(d).floor = d.commit_high
	});
	rejects(&s, "impossible conflict floor", |d| {
		filter(d).buckets.clear()
	});
	rejects(&s, "extraneous conflict bucket", |d| {
		let map = &mut filter(d).buckets;
		assert!(
			map.insert(N - 1, map.values().next().unwrap().clone())
				.is_none()
		);
	});
	rejects(&s, "missing conflict bucket", |d| {
		filter(d).buckets.pop_first();
	});
	rejects(&s, "missing conflict filter", |d| d.conflicts.0.clear());
	for damage in 0..5 {
		rejects(&s, "incorrect conflict bucket bound", |d| {
			let entry = filter(d).buckets.values_mut().next().unwrap();
			match damage {
				0 => entry.dec = 0,
				1 => entry.dec += 1,
				2 => entry.high = NO_COMMIT_HLC,
				3 => entry.high.logical += 1,
				_ => {
					// No fold could have hidden a stamp between live.high and commit_high.
					entry.high.logical += 1;
					d.commit_high.logical += 2;
				}
			}
		});
	}
}

pub(in crate::consensus::decisions) fn reject_damage_after_fold(s: &SmState, t: u64) {
	assert_ne!(t, 0);
	rejects(s, "impossible conflict floor", |d| {
		let mut high = d.commit_high;
		high.logical += 1;
		filter(d).floor = high;
	});
	rejects(s, "missing conflict bucket", |d| {
		filter(d).buckets.pop_first();
	});
	rejects(s, "incorrect conflict bucket bound", |d| {
		filter(d).buckets.values_mut().next().unwrap().dec = t;
	});
}
