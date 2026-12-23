//! Wendelon ADR 0171 reducer checks. The holder's row verdict is a fixture. Signatures,
//! authority, membership, quorum, the generation barrier and replay are real.
use super::conflicts::{Buckets, ReadCut, Verdict};
use super::*;
use crate::consensus::raft_storage::decision_mode_tests::read_back;

fn candidate(kids: Vec<ChildClaim>, seq: u64, ms: u64, k: Option<u64>) -> Claim {
	let mut c = claim(key(T0, seq), kids, 0);
	c.commit_hlc = hts(T0 + ms);
	c.read_cut = k.map(|k| ReadCut {
		cluster: FIXTURE_CLUSTER,
		schema_generation: 1,
		k,
	});
	for child in &mut c.children {
		child.rows = 1;
		child.buckets = Buckets::from_ids([17]);
	}
	c.request_digest = *blake3::hash(&postcard::to_stdvec(&(seq, c.read_cut)).unwrap()).as_bytes();
	c
}

fn admit_at(state: &mut SmState, c: &Claim, rsv: u64) {
	let cmd = DecisionCommand::Reserve {
		claim: sign_for_test(c.clone(), c.children[0].holder),
		stamp_ms: T0,
	};
	assert_eq!(
		apply(state, cmd, rsv),
		DecisionResult::Reserved { reservation: rsv }
	);
}

fn proof(
	c: &Claim,
	rsv: u64,
	ordinal: u16,
	at: u64,
	p1: bool,
	p2: Option<bool>,
) -> Signed<Verdict> {
	let child = &c.children[ordinal as usize];
	sign_for_test(
		Verdict {
			cluster: FIXTURE_CLUSTER,
			key: c.key,
			reservation: rsv,
			claim_digest: claim_digest(c),
			ordinal,
			lineage: child.lineage,
			holder: child.holder,
			applied: at,
			clock_clear: p1,
			read_clear: p2,
		},
		child.holder,
	)
}

fn finish(
	state: &mut SmState,
	c: &Claim,
	rsv: u64,
	at: u64,
	verdicts: Vec<Signed<Verdict>>,
) -> DecisionResult {
	let mut acks = Vec::new();
	for (i, child) in c.children.iter().enumerate() {
		for member in &child.plan {
			acks.push(ack(c, rsv, i as u16, member.node));
		}
	}
	apply(
		state,
		DecisionCommand::Finalize {
			key: c.key,
			request_digest: c.request_digest,
			acks,
			verdicts,
		},
		at,
	)
}

fn accepted(reservation: u64, dec: u64) -> DecisionResult {
	DecisionResult::Terminal {
		reservation,
		status: ParentStatus::Accepted { dec },
	}
}

fn refused_at(reservation: u64, dec: u64, cause: RefusalCause) -> DecisionResult {
	DecisionResult::Terminal {
		reservation,
		status: ParentStatus::Refused { dec, cause },
	}
}

#[test]
fn folded_x_then_colliding_y_cannot_hide_the_old_x_even_after_snapshot() {
	for reopen in [false, true] {
		let mut s = windowed_base();
		let kids = children(&s, 1);
		let (x, x100) = row_claim(kids[0].clone(), 1, 100, None, 1);
		let (_, d) = accept_claim(&mut s, &x, T0);
		settle_through(&mut s, d);
		assert!(decisions(&s).body(d - 1).is_none());
		assert_eq!(decisions(&s).bucket_bound(&x.key, 17), (hts(T0 + 100), 0));
		if reopen {
			s = read_back(&s).unwrap()
		}
		// y has a different content commitment but the same bucket.
		let (y, y50) = row_claim(kids[0].clone(), 2, 50, None, 2);

		let r = peek_index();
		admit_at(&mut s, &y, r);
		assert_eq!(
			finish(&mut s, &y, r, r + 1, vec![]),
			DecisionResult::MissingProof { children: 1 }
		);
		assert_eq!(
			finish(
				&mut s,
				&y,
				r,
				r + 2,
				vec![exact(&y, &y50, r, r + 1, &[(&x100, d)])]
			),
			accepted(r, r + 2)
		);
		if reopen {
			s = read_back(&s).unwrap()
		}
		let (late, x90) = row_claim(kids[0].clone(), 3, 90, None, 1);
		assert_eq!(
			decisions(&s).bucket_bound(&late.key, 17),
			(hts(T0 + 100), r + 2)
		);
		admit_at(&mut s, &late, r + 3);
		assert_eq!(
			finish(&mut s, &late, r + 3, r + 4, vec![]),
			DecisionResult::MissingProof { children: 1 }
		);
		let expected = refused_at(r + 3, r + 5, RefusalCause::NewerVersion);
		assert_eq!(
			finish(
				&mut s,
				&late,
				r + 3,
				r + 5,
				vec![exact(
					&late,
					&x90,
					r + 3,
					r + 4,
					&[(&x100, d), (&y50, r + 2)]
				)]
			),
			expected
		);
		assert_eq!(finish(&mut s, &late, r + 3, r + 6, vec![]), expected);
		assert_eq!(
			decisions(&s).bucket_bound(&late.key, 17),
			(hts(T0 + 100), r + 2)
		);
	}
}

// A single voter leaves room for the one signed generation report at 13.
fn single() -> (SmState, ChildClaim) {
	let mut s = base(1);
	bind_window(&mut s, WINDOW_MS);
	s.last_membership = formed_membership(&[1]);
	let config = s.epoch_history.get_mut(&EPOCH).unwrap();
	config.peers.retain(|_, p| p.node_id.id == 1);
	let ring = RingState::build(&membership_from_epoch_config(config), 1);
	let range = ring.primary_ranges_for(node(1))[0];
	assert_eq!(
		grant(&mut s, lease(1, range, 0, 1000)),
		WendelonResponse::Success
	);
	let seg = ring
		.replica_segments()
		.into_iter()
		.find(|seg| seg.start == range.0)
		.unwrap();
	let child = segment_child(&s, &seg, 1);
	(s, child)
}

#[test]
fn cut_10_read_11_proof_13_commit_16_checks_the_decision_at_15() {
	for intervening in [false, true] {
		let (mut s, kid) = single();
		// Seed a high folded bound, so the clean arm also *needs* the proof.
		let (seed, y100) = row_claim(kid.clone(), 1, 100, None, 2);

		admit_at(&mut s, &seed, 9);
		assert_eq!(finish(&mut s, &seed, 9, 10, vec![]), accepted(9, 10));
		let mut target = target(&s, 1, 10, 0);
		target.retention = cut(WINDOW_MS, 0, 0);
		assert_eq!(
			apply(&mut s, DecisionCommand::ProposeTarget { target }, 11),
			DecisionResult::TargetRecorded { gid: 1 }
		);
		let (update, x90) = row_claim(kid.clone(), 2, 90, Some(11), 1);
		admit_at(&mut s, &update, 12);
		let report = report_of(&s, signer(1), 3);
		assert!(matches!(
			apply(&mut s, report, 13),
			DecisionResult::ReportRecorded { .. }
		));
		let clear = exact(&update, &x90, 12, 13, &[(&y100, 10)]);
		let (write, x110) = row_claim(kid, 3, 110, None, 1);
		if intervening {
			admit_at(&mut s, &write, 14);
			assert_eq!(finish(&mut s, &write, 14, 15, vec![]), accepted(14, 15));
		}
		assert_eq!(
			apply(&mut s, DecisionCommand::CommitGeneration { gid: 1 }, 16),
			DecisionResult::GenerationCommitted { gid: 1 }
		);
		assert_eq!(decisions(&s).generations.fr(), 10);
		assert_eq!(decisions(&s).generations.k_min(), 16);
		for mut state in [s.clone(), read_back(&s).unwrap()] {
			assert_eq!(
				finish(&mut state, &update, 12, 17, vec![]),
				DecisionResult::MissingProof { children: 1 }
			);
			let answer = finish(&mut state, &update, 12, 18, vec![clear.clone()]);
			if intervening {
				assert_eq!(answer, DecisionResult::MissingProof { children: 1 });
				let conflict = exact(&update, &x90, 12, 18, &[(&y100, 10), (&x110, 15)]);
				assert_eq!(
					finish(&mut state, &update, 12, 19, vec![conflict]),
					refused_at(12, 19, RefusalCause::RowChanged)
				);
			} else {
				assert_eq!(answer, accepted(12, 18));
			}
		}
	}
}

#[test]
fn packed_buckets_are_canonical_at_the_crossover() {
	for n in [1, 63, 64, 1024] {
		let encoded = Buckets::from_ids((0..n).rev().chain([0]));
		assert_eq!(
			encoded.ids().collect::<Vec<_>>(),
			(0..n).collect::<Vec<_>>()
		);
		let wire = postcard::to_stdvec(&encoded).unwrap();
		assert_eq!(wire.len(), if n < 64 { 1 + 2 * n } else { 130 });
		assert_eq!(postcard::from_bytes::<Buckets>(&wire).unwrap(), encoded);
	}
}

#[test]
fn quorum_then_all_signatures_then_read_conflict_in_either_order() {
	let mut s = windowed_base();
	let r = peek_index();
	let c = candidate(children(&s, 2), 1, 50, Some(r - 1));
	admit_at(&mut s, &c, r);
	let before = decisions(&s).clone();
	let p1 = proof(&c, r, 0, r, false, Some(true));
	let p2 = proof(&c, r, 1, r, true, Some(false));
	let mut bad = p2.clone();
	bad.signature[0] ^= 1;
	let no_quorum = DecisionCommand::Finalize {
		key: c.key,
		request_digest: c.request_digest,
		acks: vec![],
		verdicts: vec![p1.clone(), bad.clone()],
	};
	assert_eq!(
		apply(&mut s, no_quorum, r + 1),
		DecisionResult::PendingEvidence
	);
	assert_eq!(
		finish(&mut s, &c, r, r + 2, vec![p1.clone(), bad]),
		DecisionResult::Refused(DecisionRefusal::Unverifiable)
	);
	for (i, invalid) in [
		p1.clone(),
		proof(&c, r, 1, r - 1, true, Some(false)),
		proof(&c, r, 1, r + 8, true, Some(false)),
		proof(&c, r, 1, r, true, None),
	]
	.into_iter()
	.enumerate()
	{
		assert_eq!(
			finish(&mut s, &c, r, r + 3 + i as u64, vec![p1.clone(), invalid]),
			DecisionResult::Refused(DecisionRefusal::EvidenceMismatch)
		);
	}
	assert_eq!(decisions(&s), &before);
	for order in [vec![p1.clone(), p2.clone()], vec![p2, p1]] {
		let mut arm = s.clone();
		assert_eq!(
			finish(&mut arm, &c, r, r + 7, order),
			refused_at(r, r + 7, RefusalCause::RowChanged)
		);
		assert_eq!(decisions(&arm).bucket_bound(&c.key, 17), (NO_COMMIT_HLC, 0));
	}
}

#[test]
fn a_cut_expired_at_reserve_is_unrecorded_but_expiry_at_finalize_is_durable() {
	let mut s = windowed_base();
	let kids = children(&s, 1);
	let seed = candidate(kids.clone(), 1, 100, None);
	let (a, d) = accept_claim(&mut s, &seed, T0);
	let early = candidate(kids.clone(), 2, 110, Some(a));
	let DecisionResult::Reserved { reservation: r } = reserve(&mut s, &early, T0) else {
		panic!("expected a live cut")
	};
	settle_through(&mut s, d);
	let before = decisions(&s).clone();
	let late = candidate(kids, 3, 110, Some(a));
	assert_eq!(
		reserve(&mut s, &late, T0),
		DecisionResult::Refused(DecisionRefusal::CutExpired)
	);
	assert_eq!(decisions(&s), &before);
	let conflict = proof(&early, r, 0, r, true, Some(false));
	let at = peek_index();
	let expected = refused_at(r, at, RefusalCause::CutExpired);
	assert_eq!(finish(&mut s, &early, r, at, vec![conflict]), expected);
	let mut reopened = read_back(&s).unwrap();
	assert_eq!(finish(&mut reopened, &early, r, at + 1, vec![]), expected);
}

#[test]
fn a_later_verdict_does_not_refresh_its_sibling() {
	let mut s = windowed_base();
	let kids = children(&s, 2);
	let r = peek_index();
	let update = candidate(kids.clone(), 1, 90, Some(r - 1));
	admit_at(&mut s, &update, r);
	let mut other = candidate(kids, 2, 100, None);
	other.children[0].content = [67; 32];
	other.children[1].content = [68; 32];
	admit_at(&mut s, &other, r + 1);
	assert_eq!(
		finish(&mut s, &other, r + 1, r + 2, vec![]),
		accepted(r + 1, r + 2)
	);
	let a = proof(&update, r, 0, r, true, Some(true));
	let b = proof(&update, r, 1, r + 2, true, Some(true));
	assert_eq!(
		finish(&mut s, &update, r, r + 3, vec![b.clone(), a]),
		DecisionResult::MissingProof { children: 1 }
	);
	let fresh = proof(&update, r, 0, r + 3, true, Some(true));
	assert_eq!(
		finish(&mut s, &update, r, r + 4, vec![fresh, b]),
		accepted(r, r + 4)
	);
	assert_eq!(
		decisions(&s).bucket_bound(&update.key, 17),
		(hts(T0 + 100), r + 4)
	);
}

#[test]
fn malformed_or_noncanonical_buckets_do_not_reserve() {
	let mut s = windowed_base();
	let before = decisions(&s).clone();
	let mut c = candidate(children(&s, 1), 1, 100, None);
	c.children[0].rows = 128;
	for bytes in [
		Vec::<u8>::new(),
		vec![0],
		vec![1, 0, 1, 0],
		vec![3, 0, 2, 0],
		vec![0, 4],
		vec![0; 128],
		vec![0xff; 130],
	] {
		let wire = postcard::to_stdvec(&bytes).unwrap();
		c.children[0].buckets = postcard::from_bytes(&wire).unwrap();
		assert_eq!(
			reserve(&mut s, &c, T0),
			DecisionResult::Refused(DecisionRefusal::MalformedClaim)
		);
	}
	assert_eq!(decisions(&s), &before);
}

#[test]
fn the_implicit_kv_table_is_out_of_scope_despite_its_primary_key() {
	let kv = crate::schema::table::default_kv_table_descriptor_v1().unwrap();
	assert!(!conflicts::eligible(&kv));
	assert!(conflicts::eligible(&fixture_table()));
}

#[test]
fn even_a_small_cut_pays_the_full_wire_cost() {
	for k in [0, 1, u64::MAX] {
		let cut = ReadCut {
			cluster: FIXTURE_CLUSTER,
			schema_generation: 1,
			k,
		};
		let bytes = postcard::to_stdvec(&cut).unwrap();
		assert_eq!(bytes.len(), 16 + 8 + 8);
		assert_eq!(postcard::from_bytes::<ReadCut>(&bytes).unwrap(), cut);
	}
}

#[test]
fn equal_hlc_needs_proof_and_a_plain_write_never_accepts_p2() {
	let mut s = windowed_base();
	let kids = children(&s, 1);
	let x = candidate(kids.clone(), 1, 100, None);
	accept_claim(&mut s, &x, T0);
	let late = candidate(kids, 2, 100, None);
	let r = peek_index();
	admit_at(&mut s, &late, r);
	assert_eq!(
		finish(&mut s, &late, r, r + 1, vec![]),
		DecisionResult::MissingProof { children: 1 }
	);
	let invalid = proof(&late, r, 0, r, false, Some(false));
	assert_eq!(
		finish(&mut s, &late, r, r + 2, vec![invalid]),
		DecisionResult::Refused(DecisionRefusal::EvidenceMismatch)
	);
	let conflict = proof(&late, r, 0, r, false, None);
	assert_eq!(
		finish(&mut s, &late, r, r + 3, vec![conflict]),
		refused_at(r, r + 3, RefusalCause::NewerVersion)
	);
}

// Two distinct identities collide in bucket 17. Exercise the same manifest
// commitment and bucket encoder as a replica.
use crate::storage::index::parent_intents::OwnedVersion;

fn row_claim(kid: ChildClaim, seq: u64, ms: u64, k: Option<u64>, tag: u8) -> (Claim, OwnedVersion) {
	let mut c = candidate(vec![kid], seq, ms, k);
	let mut key_identity = [0; 32];
	key_identity[0] = 17;
	key_identity[31] = tag;
	let v = OwnedVersion {
		table: TABLE,
		key_identity,
		hlc: c.commit_hlc,
		row_digest: [tag; 32],
	};
	let manifest = std::slice::from_ref(&v);
	c.children[0].content = crate::network::data_server::child_writes::manifest_content(manifest);
	c.children[0].buckets = Buckets::for_manifest(&fixture_table(), manifest);
	assert_eq!(c.children[0].buckets.ids().collect::<Vec<_>>(), vec![17]);
	(c, v)
}

// A reference holder for the two log histories, independent of the filter.
fn exact(
	c: &Claim,
	row: &OwnedVersion,
	rsv: u64,
	at: u64,
	accepted: &[(&OwnedVersion, u64)],
) -> Signed<Verdict> {
	let mut p1 = true;
	let mut p2 = true;
	for &(other, dec) in accepted {
		if dec <= at && row.key_identity == other.key_identity {
			p1 &= row.hlc > other.hlc;
			p2 &= c.read_cut.is_none_or(|cut| dec <= cut.k);
		}
	}
	proof(c, rsv, 0, at, p1, c.read_cut.map(|_| p2))
}

#[test]
fn plain_and_different_cuts_conflict_also_after_settlement() {
	let mut state = windowed_base();
	let mut c = candidate(children(&state, 1), 1, 100, Some(peek_index() - 1));
	let plain = [33; 32];
	let cut = c.read_cut.unwrap();
	let digest = |k| conflicts::request_digest(plain, Some(ReadCut { k, ..cut }));
	c.request_digest = digest(cut.k);
	let (_, dec) = accept_claim(&mut state, &c, T0);
	for settled in [false, true] {
		if settled {
			settle_through(&mut state, dec);
			assert!(decisions(&state).body(dec - 1).is_none())
		}
		for wrong in [conflicts::request_digest(plain, None), digest(cut.k + 1)] {
			assert!(matches!(
				lookup_parent(decisions(&state), &c.key, &wrong),
				Lookup::Conflict
			));
		}
		assert!(!matches!(
			lookup_parent(decisions(&state), &c.key, &digest(cut.k)),
			Lookup::Conflict
		));
	}
}

#[test]
fn dropped_table_loses_its_floor_only_when_the_certificate_covers_the_drop() {
	let mut s = windowed_base();
	let c = candidate(children(&s, 1), 1, 100, None);
	let (_, dec) = accept_claim(&mut s, &c, T0);
	let f = finalize_drop_of(&mut s, TABLE);
	assert!(f > dec);
	settle_through(&mut s, dec);
	assert_eq!(decisions(&s).bucket_bound(&c.key, 17), (c.commit_hlc, 0));
	let mut next = target(&s, 2, f, 1);
	next.retention = cut(decisions(&s).retention_window_ms(), 0, 0);
	next.survivor_policy = s.survivor_policy_at(f);
	assert_eq!(
		decide(&mut s, DecisionCommand::ProposeTarget { target: next }),
		DecisionResult::TargetRecorded { gid: 2 }
	);
	commit_with(&mut s, None);
	assert_eq!(decisions(&s).bucket_bound(&c.key, 17), (NO_COMMIT_HLC, 0));
	decisions(&s).validate().unwrap();
}

#[test]
fn snapshot_decode_requires_the_accepted_conflict_filter() {
	let mut s = windowed_base();
	let c = candidate(children(&s, 1), 1, 100, None);
	accept_claim(&mut s, &c, T0);
	read_back(&s).unwrap();
	s.decisions.as_mut().unwrap().conflicts = Default::default();
	let Err(error) = read_back(&s) else {
		panic!("accepted missing filter")
	};
	assert!(error.contains("missing conflict filter"), "{error}");
}

#[test]
fn reserve_distinguishes_stale_schema_from_malformed_cut_without_recording_either() {
	let mut s = windowed_base();
	let mut c = candidate(children(&s, 1), 1, 100, Some(peek_index() - 1));
	let before = decisions(&s).clone();
	for (generation, reason) in [
		(0, DecisionRefusal::StaleSchemaCut),
		(2, DecisionRefusal::MalformedClaim),
	] {
		c.read_cut.as_mut().unwrap().schema_generation = generation;
		assert_eq!(reserve(&mut s, &c, T0), DecisionResult::Refused(reason));
		assert_eq!(decisions(&s), &before);
	}
}

// Continue each history on the decoded state, including pending reports.
fn reopen(s: &mut SmState) {
	decisions(s).validate().unwrap();
	let decoded = read_back(s).unwrap();
	assert_eq!(decisions(s), decisions(&decoded));
	*s = decoded;
}

fn certify(s: &mut SmState, t: u64) {
	let d = decisions(s);
	let gid = d.generations.next_gid;
	let mut proposal = target(s, gid, t, d.generations.current_gid());
	proposal.retention = cut(d.retention_window_ms(), 0, 0);
	proposal.survivor_policy = s.survivor_policy_at(t);
	let members = proposal.members.clone();
	assert_eq!(
		decide(s, DecisionCommand::ProposeTarget { target: proposal }),
		DecisionResult::TargetRecorded { gid }
	);
	reopen(s);
	for member in members {
		let report = report_of(s, member, 3);
		assert!(matches!(
			decide(s, report),
			DecisionResult::ReportRecorded { .. }
		));
		reopen(s);
	}
	assert_eq!(
		decide(s, DecisionCommand::CommitGeneration { gid }),
		DecisionResult::GenerationCommitted { gid }
	);
	assert_eq!(decisions(s).generations.fr(), t);
	reopen(s);
}

#[test]
fn conflict_snapshot_survives_seeded_histories() {
	use rand::{RngExt, SeedableRng, rngs::StdRng, seq::SliceRandom};
	use settlement::tests::{body_for, settle_command};
	for seed in [0x163, 0x164, 0xf17e, 0xc0111de] {
		NEXT_INDEX.with(|next| next.set(1));
		eprintln!("conflict snapshot seed={seed:#x}");
		let mut rng = StdRng::seed_from_u64(seed);
		let mut s = windowed_base();
		reopen(&mut s);
		let mut seq = 0;
		for wave in 0..3 {
			let mut batch = Vec::new();
			for count in [1, 63, 64, 1024] {
				seq += 1;
				let kids = children(&s, rng.random_range(1..=3));
				let k = (count != 63).then(|| peek_index() - 1);
				let mut c = candidate(kids, seq, rng.random_range(1..=100), k);
				for child in &mut c.children {
					let start = rng.random_range(0..conflicts::N);
					child.rows = count as u32;
					child.buckets =
						Buckets::from_ids((start..start + count).map(|i| i % conflicts::N));
				}
				let r = peek_index();
				assert_eq!(
					reserve(&mut s, &c, T0),
					DecisionResult::Reserved { reservation: r }
				);
				batch.push((r, c));
				reopen(&mut s);
			}
			seq += 1;
			let delete = delete_claim(&s, seq, 1, T0 - 1);
			let r = peek_index();
			assert_eq!(
				reserve(&mut s, &delete, T0),
				DecisionResult::Reserved { reservation: r }
			);
			batch.push((r, delete));
			reopen(&mut s);
			let first = batch[0].0;
			batch.shuffle(&mut rng);
			// Guarantee an inversion even if the shuffle happened to give FIFO.
			if batch[0].0 == first {
				batch.swap(0, 1);
			}
			let deny = batch
				.iter()
				.enumerate()
				.filter(|(_, (_, c))| c.read_cut.is_some())
				.nth(rng.random_range(0..3))
				.unwrap()
				.0;
			for (j, (r, c)) in batch.into_iter().enumerate() {
				let at = peek_index();
				let verdicts = (0..c.children.len())
					.map(|i| proof(&c, r, i as u16, at - 1, true, c.read_cut.map(|_| j != deny)))
					.collect();
				let result = decide(
					&mut s,
					DecisionCommand::Finalize {
						key: c.key,
						request_digest: c.request_digest,
						acks: quorum_acks(&c, r),
						verdicts,
					},
				);
				let expected = if j == deny {
					refused_at(r, at, RefusalCause::RowChanged)
				} else {
					accepted(r, at)
				};
				assert_eq!(result, expected);
				reopen(&mut s);
			}
			// Draw from the entire closed range, including cuts between
			// batches. A cut through an undecided parent cannot be certified.
			let d = decisions(&s);
			let cuts = (d.generations.fr() + 1..peek_index())
				.filter(|&t| generations::covered(d, t).is_some())
				.collect::<Vec<_>>();
			let t = cuts[rng.random_range(0..cuts.len())];
			eprintln!("wave={wave} T={t}");
			certify(&mut s, t);
		}
		let pending = candidate(children(&s, 1), seq + 1, 30, None);
		let r = peek_index();
		assert_eq!(
			reserve(&mut s, &pending, T0),
			DecisionResult::Reserved { reservation: r }
		);
		reopen(&mut s);
		let cmd = settle_command(body_for(&s, r), T0 + PARENT_SETTLEMENT_GRACE_MS);
		let at = peek_index();
		assert_eq!(
			decide(&mut s, cmd),
			refused_at(r, at, RefusalCause::GraceElapsed)
		);
		reopen(&mut s);
		let dropped = finalize_drop_of(&mut s, TABLE);
		reopen(&mut s);
		certify(&mut s, dropped - 1);
		assert_ne!(
			decisions(&s).bucket_bound(&pending.key, 17).0,
			NO_COMMIT_HLC
		);
		certify(&mut s, dropped);
		assert_eq!(
			decisions(&s).bucket_bound(&pending.key, 17),
			(NO_COMMIT_HLC, 0)
		);
	}
}

#[test]
fn conflict_snapshot_at_every_closed_cut_across_an_inversion() {
	let mut s = windowed_base();
	let mut spans = Vec::new();
	for i in 1..=2 {
		let c = candidate(children(&s, 1), i, 10 * i, None);
		spans.push(accept_claim(&mut s, &c, T0));
	}
	let a = candidate(children(&s, 1), 3, 40, None);
	let b = candidate(children(&s, 1), 4, 30, None);
	let r = peek_index();
	for (c, reservation) in [(&a, r), (&b, r + 1)] {
		assert_eq!(
			reserve(&mut s, c, T0),
			DecisionResult::Reserved { reservation }
		);
		reopen(&mut s);
	}
	for (c, reservation) in [(&b, r + 1), (&a, r)] {
		let dec = peek_index();
		assert_eq!(
			finalize(&mut s, c, quorum_acks(c, reservation)),
			accepted(reservation, dec)
		);
		spans.push((reservation, dec));
		reopen(&mut s);
	}
	// Independently enumerate the cuts in the write interval. Each is
	// checked from the same prefix, including a cut with a nonempty tail.
	let end = peek_index();
	for t in spans[0].0 - 1..end {
		let closed = spans.iter().all(|&(r, d)| t < r || t >= d);
		assert_eq!(
			generations::covered(decisions(&s), t).is_some(),
			closed,
			"T={t}"
		);
		if closed {
			certify(&mut s.clone(), t);
		}
	}
}

#[test]
#[ignore = "diagnostic only, no timing bound"]
fn conflict_snapshot_decode_at_maximum_part_a_width() {
	let mut s = windowed_base();
	let kids = ring(3)
		.replica_segments()
		.into_iter()
		.take(64)
		.map(|seg| segment_child(&s, &seg, 1))
		.collect::<Vec<_>>();
	assert_eq!(kids.len(), 64);
	let mut c = candidate(kids, 1, 100, None);
	for kid in &mut c.children {
		kid.rows = 1024;
		kid.buckets = Buckets::from_ids(0..1024);
	}
	accept_claim(&mut s, &c, T0);
	measure_decode(&s);
	// This is a sizing fixture. Keep real signed reservations but skip
	// generating 999 sets of 64 quorums. Use the same terminal transition.
	for i in 2..=1000 {
		c.key = key(T0, i);
		// Keep physical time fixed under the fixture clock, advancing only the logical tick.
		c.commit_hlc.logical += 1;
		let r = peek_index();
		assert_eq!(
			reserve(&mut s, &c, T0),
			DecisionResult::Reserved { reservation: r }
		);
		let dec = NEXT_INDEX.with(|next| {
			let i = next.get();
			next.set(i + 1);
			i
		});
		assert_eq!(
			conclude(s.decisions.as_mut().unwrap(), r, None, dec).unwrap(),
			accepted(r, dec)
		);
	}
	assert_eq!(decisions(&s).retained_bodies(), 1000);
	measure_decode(&s);
}

fn measure_decode(s: &SmState) {
	use crate::consensus::raft_storage::decision_mode_tests::{
		read_snapshot_bytes, snapshot_artifact,
	};
	let bytes = postcard::to_stdvec(decisions(s)).unwrap().len();
	let snapshot = snapshot_artifact(s.clone()).0;
	let start = std::time::Instant::now();
	let decoded = read_snapshot_bytes(&snapshot).unwrap();
	let elapsed = start.elapsed().as_nanos();
	assert_eq!(decisions(&decoded), decisions(s));
	println!(
		"claims={} children=64 buckets_per_child=1024 decision_bytes={bytes} snapshot_bytes={} decode_validate_ns={elapsed}",
		decisions(s).retained_bodies(),
		snapshot.len()
	);
}

#[test]
fn the_first_binding_survives_replay_and_refuses_foreign_cuts_and_signed_verdicts() {
	let mut s = base(3);
	s.decisions.as_mut().unwrap().retention = None;
	let local = [0xa9; 16];
	for cluster in [local, FIXTURE_CLUSTER] {
		assert_eq!(
			decide(
				&mut s,
				DecisionCommand::BindRetention {
					window_ms: WINDOW_MS,
					cluster
				}
			),
			DecisionResult::RetentionBound {
				window_ms: WINDOW_MS
			}
		);
		reopen(&mut s);
		assert_eq!(decisions(&s).retention().unwrap().cluster, local);
	}
	grant_all(&mut s);
	let mut c = candidate(children(&s, 1), 1, 100, Some(peek_index() - 1));
	let before = decisions(&s).clone();
	assert_eq!(
		reserve(&mut s, &c, T0),
		DecisionResult::Refused(DecisionRefusal::MalformedClaim)
	);
	assert_eq!(decisions(&s), &before);

	c.read_cut.as_mut().unwrap().cluster = local;
	c.request_digest =
		*blake3::hash(&postcard::to_stdvec(&(1_u64, c.read_cut)).unwrap()).as_bytes();
	let r = peek_index();
	assert_eq!(
		reserve(&mut s, &c, T0),
		DecisionResult::Reserved { reservation: r }
	);
	reopen(&mut s);
	let before = decisions(&s).clone();
	let foreign = proof(&c, r, 0, r, true, Some(true));
	let mut body = foreign.body.clone();
	assert_eq!(
		finish(&mut s, &c, r, r + 1, vec![foreign]),
		DecisionResult::Refused(DecisionRefusal::EvidenceMismatch)
	);
	assert_eq!(decisions(&s), &before);
	body.cluster = local;
	let good = sign_for_test(body, c.children[0].holder);
	assert_eq!(finish(&mut s, &c, r, r + 2, vec![good]), accepted(r, r + 2));
	reopen(&mut s);
}

#[test]
fn mixed_masks_and_an_older_floor_survive_a_fold() {
	let mut s = windowed_base();
	let first = candidate(children(&s, 1), 1, 10, None);
	let (_, t) = accept_claim(&mut s, &first, T0);
	let mut second = candidate(children(&s, 3), 2, 20, None);
	// Include overlaps and exclusive ids at both ends of the bitmap.
	for (kid, ids) in
		second
			.children
			.iter_mut()
			.zip([vec![0, 31], (31..95).collect(), vec![33, 1023]])
	{
		kid.rows = ids.len() as u32;
		kid.buckets = Buckets::from_ids(ids);
	}
	let (_, dec) = accept_claim(&mut s, &second, T0);
	certify(&mut s, t);
	for i in 0..conflicts::N {
		let present = matches!(i, 0 | 31..=94 | 1023);
		let bound = if present {
			(second.commit_hlc, dec)
		} else {
			(first.commit_hlc, 0)
		};
		assert_eq!(
			decisions(&s).bucket_bound(&second.key, i),
			bound,
			"bucket {i}"
		);
	}
	conflicts::tests::reject_damage_after_fold(&s, t);
}
