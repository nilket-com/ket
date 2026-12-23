use super::*;

#[test]
fn plain_lower_hlc_is_not_accepted_without_proof() {
	let mut state = base(3);
	grant_all(&mut state);
	let kids = children(&state, 1);
	let mut first = claim(key(T0, 101), kids.clone(), 0);
	first.commit_hlc = hts(T0 + 100);
	let DecisionResult::Reserved {
		reservation: first_reservation,
	} = reserve(&mut state, &first, T0)
	else {
		panic!("first reserve must succeed")
	};
	assert!(matches!(
		finalize(&mut state, &first, quorum_acks(&first, first_reservation),),
		DecisionResult::Terminal {
			status: ParentStatus::Accepted { .. },
			..
		}
	));
	let mut second = claim(key(T0, 102), kids, 0);
	second.commit_hlc = hts(T0 + 50);
	let DecisionResult::Reserved {
		reservation: second_reservation,
	} = reserve(&mut state, &second, T0)
	else {
		panic!("second reserve must succeed")
	};
	let result = finalize(
		&mut state,
		&second,
		quorum_acks(&second, second_reservation),
	);
	assert!(
		!matches!(
			result,
			DecisionResult::Terminal {
				status: ParentStatus::Accepted { .. },
				..
			}
		),
		"a lower-clock plain write must wait for exact proof: {result:?}"
	);
	assert!(
		!matches!(&result, DecisionResult::Terminal { .. }),
		"a lower-clock plain write must remain undecided until proof: {result:?}"
	);
}
