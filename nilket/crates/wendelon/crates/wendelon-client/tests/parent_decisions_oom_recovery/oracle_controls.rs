//! Offline controls of the recovery oracle: one valid case, then one fault at a time; the
//! original fault-free rehearsal's own records replayed; and the four altered records that the
//! first oracle wrongly passed, shown to the first oracle (kept frozen) and to this one.

use serde_json::{Value, json};

use super::oracle::*;
use super::oracle_r1;

const STORE: &str = "000000000000000000000000000000aa";
const FLOOR: u64 = 1_000_000;
const CERT: Certificate = Certificate {
	generation_id: 7,
	retention_floor_ms: FLOOR,
};
const BEFORE: Certificate = Certificate {
	generation_id: 5,
	retention_floor_ms: FLOOR - 400,
};

fn digest(row_id: i64) -> String {
	format!("{row_id:064x}")
}

fn committed(seq: u64, table: Table, row_id: i64, commit_hlc: Hlc) -> Offer {
	Offer {
		seq,
		table,
		row_id,
		payload_sha256: digest(row_id),
		outcome: Some(Outcome::Committed { commit_hlc }),
	}
}

/// A sentinel far below the floor; governed rows 10 (aged), 11 (exactly at the floor), 12 and
/// 13 (above it).
fn journal() -> Journal {
	Journal {
		offers: vec![
			committed(0, Table::Sentinel, 1, (5, 0, 1)),
			committed(1, Table::Governed, 10, (FLOOR - 1, 9, 1)),
			committed(2, Table::Governed, 11, (FLOOR, 0, 0)),
			committed(3, Table::Governed, 12, (FLOOR, 0, 1)),
			committed(4, Table::Governed, 13, (FLOOR + 500, 3, 1)),
		],
		store: Some(STORE.into()),
		before_fault: Some(BEFORE),
		closed: true,
		problems: Vec::new(),
	}
}

fn readiness() -> Readiness {
	Readiness {
		pid: 4242,
		start_time: 99,
		ready: true,
		store: Some(STORE.into()),
		certificate: Observed::Certificate(CERT),
	}
}

fn row(table: Table, row_id: i64) -> ReadRow {
	ReadRow {
		table,
		row_id,
		payload_sha256: digest(row_id),
	}
}

fn attempt() -> Attempt {
	Attempt {
		before: readiness(),
		rows: vec![
			row(Table::Sentinel, 1),
			row(Table::Governed, 11),
			row(Table::Governed, 12),
			row(Table::Governed, 13),
		],
		governed_value_hlc: Some((FLOOR + 500, 3, 1)),
		after: readiness(),
	}
}

fn judged(journal: &Journal, attempts: &[Attempt]) -> Verdict {
	judge(journal, &[readiness()], attempts)
}

fn fails(verdict: Verdict, needle: &str) {
	match verdict {
		Verdict::Fail(reasons) => assert!(
			reasons.iter().any(|reason| reason.contains(needle)),
			"expected a failure naming {needle:?}: {reasons:?}"
		),
		other => panic!("expected a failure naming {needle:?}: {other:?}"),
	}
}

fn not_judgeable(verdict: Verdict, needle: &str) {
	match verdict {
		Verdict::NotJudgeable(reasons) => assert!(
			reasons.iter().any(|reason| reason.contains(needle)),
			"expected not judgeable naming {needle:?}: {reasons:?}"
		),
		other => panic!("expected not judgeable naming {needle:?}: {other:?}"),
	}
}

#[test]
fn the_valid_case_passes_with_the_row_at_the_floor_served() {
	assert_eq!(
		judged(&journal(), &[attempt()]),
		Verdict::Pass(Passed {
			attempt: 0,
			certificate: CERT,
			governed_survivors: 3,
			governed_aged_hidden: 1,
			sentinels: 1,
			ambiguous: Vec::new(),
		})
	);
}

#[test]
fn a_missing_retained_row_fails() {
	let mut read = attempt();
	read.rows.retain(|found| found.row_id != 12);
	fails(
		judged(&journal(), &[read]),
		"governed row 12 (offer 3): acknowledged",
	);
}

#[test]
fn a_hidden_row_exactly_at_the_floor_fails() {
	let mut read = attempt();
	read.rows.retain(|found| found.row_id != 11);
	fails(
		judged(&journal(), &[read]),
		"governed row 11 (offer 2): acknowledged",
	);
}

#[test]
fn an_altered_retained_row_fails() {
	let mut read = attempt();
	read.rows[2].payload_sha256 = "another".into();
	fails(judged(&journal(), &[read]), "not the journalled one");
}

#[test]
fn a_duplicated_retained_row_fails() {
	let mut read = attempt();
	read.rows.push(row(Table::Governed, 13));
	fails(
		judged(&journal(), &[read]),
		"governed row 13 (offer 4): served 2 times",
	);
}

#[test]
fn a_visible_aged_row_fails() {
	let mut read = attempt();
	read.rows.push(row(Table::Governed, 10));
	fails(judged(&journal(), &[read]), "strictly below the floor");
}

#[test]
fn a_missing_sentinel_fails_whatever_its_age() {
	let mut read = attempt();
	read.rows.retain(|found| found.table != Table::Sentinel);
	fails(
		judged(&journal(), &[read]),
		"sentinel row 1 (offer 0): acknowledged",
	);
}

#[test]
fn a_row_nobody_offered_fails() {
	let mut read = attempt();
	read.rows.push(row(Table::Governed, 77));
	fails(judged(&journal(), &[read]), "never offered");
}

#[test]
fn a_refused_write_that_is_served_fails() {
	let mut journal = journal();
	journal.offers.push(Offer {
		seq: 5,
		table: Table::Governed,
		row_id: 14,
		payload_sha256: digest(14),
		outcome: Some(Outcome::Refused),
	});
	let mut read = attempt();
	assert!(matches!(
		judged(&journal, &[read.clone()]),
		Verdict::Pass(_)
	));
	read.rows.push(row(Table::Governed, 14));
	fails(judged(&journal, &[read]), "refused, yet served");
}

#[test]
fn a_wrong_store_read_fails_wherever_it_is_seen() {
	let other = Some("000000000000000000000000000000bb".to_owned());
	let mut read = attempt();
	read.before.store = other.clone();
	read.after.store = other.clone();
	fails(judged(&journal(), &[read]), "the answering store is");
	// At the first Ready after the reopen, too.
	let mut first = readiness();
	first.store = other;
	fails(
		judge(&journal(), &[first], &[attempt()]),
		"the answering store is",
	);
}

#[test]
fn a_regressed_certificate_fails() {
	let mut journal = journal();
	journal.before_fault = Some(Certificate {
		generation_id: 8,
		retention_floor_ms: FLOOR,
	});
	fails(judged(&journal, &[attempt()]), "regressed");
	let mut journal = self::journal();
	journal.before_fault = Some(Certificate {
		generation_id: 6,
		retention_floor_ms: FLOOR + 1,
	});
	fails(judged(&journal, &[attempt()]), "regressed");
}

#[test]
fn one_generation_has_one_floor_from_before_the_stop_on() {
	// The store reports, after the reopen, the generation journalled before the stop with
	// another floor. A row below the new floor would be called expired by it; the history is
	// impossible, so the run fails whatever the read holds.
	let mut journal = journal();
	journal.before_fault = Some(Certificate {
		generation_id: 7,
		retention_floor_ms: FLOOR - 400,
	});
	fails(judged(&journal, &[attempt()]), "a generation has one floor");
	// The same break seen only at the first Ready after the reopen, with a healthy bracket
	// under a later generation afterwards: it stays visible.
	let mut first = readiness();
	first.certificate = Observed::Certificate(Certificate {
		generation_id: 5,
		retention_floor_ms: FLOOR - 300,
	});
	fails(
		judge(&self::journal(), &[first], &[attempt()]),
		"generation 5 is reported with floor",
	);
	// And seen only inside an earlier, unstable attempt.
	let mut odd = attempt();
	odd.after.certificate = Observed::Certificate(Certificate {
		generation_id: 7,
		retention_floor_ms: FLOOR + 1,
	});
	fails(
		judged(&self::journal(), &[odd, attempt()]),
		"a generation has one floor",
	);
}

#[test]
fn a_regression_in_any_observation_stays_visible() {
	// Lower than the journalled certificate at the first Ready, then a healthy bracket.
	let mut first = readiness();
	first.certificate = Observed::Certificate(Certificate {
		generation_id: 4,
		retention_floor_ms: FLOOR - 900,
	});
	fails(judge(&journal(), &[first], &[attempt()]), "regressed");
	// No certificate at all after one was committed.
	let mut none = readiness();
	none.certificate = Observed::NoCertificate;
	fails(
		judge(&journal(), &[none], &[attempt()]),
		"no certificate is reported after generation 5 was committed",
	);
	let mut lost = attempt();
	lost.before.certificate = Observed::NoCertificate;
	lost.after.certificate = Observed::NoCertificate;
	fails(judged(&journal(), &[lost]), "no certificate is reported");
	// A bracket that goes back after a later one was seen.
	let mut later = attempt();
	let ahead = Certificate {
		generation_id: 8,
		retention_floor_ms: FLOOR + 600,
	};
	later.before.certificate = Observed::Certificate(ahead);
	later.after.certificate = Observed::Certificate(ahead);
	later.rows.retain(|found| found.row_id == 1);
	later.governed_value_hlc = None;
	fails(judged(&journal(), &[later, attempt()]), "regressed");
}

#[test]
fn a_floor_from_another_generation_is_not_used() {
	// The certificate moved forward between the two observations: that bracket is not stable.
	let mut moved = attempt();
	moved.after.certificate = Observed::Certificate(Certificate {
		generation_id: 8,
		retention_floor_ms: FLOOR + 600,
	});
	not_judgeable(judged(&journal(), &[moved]), "the certificate moved");
}

#[test]
fn an_unstable_bracket_of_any_kind_is_not_judged() {
	let mut other_process = attempt();
	other_process.after.pid = 4243;
	not_judgeable(judged(&journal(), &[other_process]), "the process changed");
	let mut restarted = attempt();
	restarted.after.start_time = 100;
	not_judgeable(judged(&journal(), &[restarted]), "the process changed");
	let mut not_ready = attempt();
	not_ready.before.ready = false;
	not_judgeable(judged(&journal(), &[not_ready]), "not Ready");
	let mut no_store = attempt();
	no_store.before.store = None;
	not_judgeable(judged(&journal(), &[no_store]), "store identity");
	let mut old = attempt();
	old.before.certificate = Observed::NotReported;
	old.after.certificate = Observed::NotReported;
	not_judgeable(judged(&journal(), &[old]), "does not report");
	not_judgeable(judged(&journal(), &[]), "no stable bracket");
	// Without a first Ready observation after the reopen there is no history to stand on.
	not_judgeable(
		judge(&journal(), &[], &[attempt()]),
		"no readiness observation after the reopen",
	);
	let mut unready = readiness();
	unready.ready = false;
	not_judgeable(
		judge(&journal(), &[unready], &[attempt()]),
		"is not a Ready one",
	);
}

#[test]
fn every_survivor_aged_out_is_not_a_pass() {
	// The floor passed every governed row: the read is clean and proves no survival.
	let late = Certificate {
		generation_id: 9,
		retention_floor_ms: FLOOR + 10_000,
	};
	let mut read = attempt();
	read.before.certificate = Observed::Certificate(late);
	read.after.certificate = Observed::Certificate(late);
	read.rows.retain(|found| found.table == Table::Sentinel);
	read.governed_value_hlc = None;
	not_judgeable(judged(&journal(), &[read]), "every survivor aged out");
}

#[test]
fn no_aged_row_is_not_a_pass() {
	let mut journal = journal();
	journal.offers.retain(|offer| offer.row_id != 10);
	not_judgeable(judged(&journal, &[attempt()]), "expiry was not exercised");
}

#[test]
fn a_partial_journal_is_not_a_pass() {
	let mut open = journal();
	open.closed = false;
	not_judgeable(judged(&open, &[attempt()]), "no closing record");
	let mut pending = journal();
	pending.offers[4].outcome = None;
	not_judgeable(
		judged(&pending, &[attempt()]),
		"offer 4 has no recorded outcome",
	);
	let mut damaged = journal();
	damaged.problems.push("line 3: not a whole record".into());
	not_judgeable(judged(&damaged, &[attempt()]), "not a whole record");
	let mut nameless = journal();
	nameless.store = None;
	not_judgeable(judged(&nameless, &[attempt()]), "does not name the store");
	let mut uncertified = journal();
	uncertified.before_fault = None;
	not_judgeable(
		judged(&uncertified, &[attempt()]),
		"no certificate from before the fault",
	);
}

#[test]
fn an_ambiguous_write_is_reported_apart_and_never_twice() {
	let mut journal = journal();
	journal.offers.push(Offer {
		seq: 5,
		table: Table::Governed,
		row_id: 14,
		payload_sha256: digest(14),
		outcome: Some(Outcome::Unknown),
	});
	match judged(&journal, &[attempt()]) {
		Verdict::Pass(passed) => assert_eq!(passed.ambiguous, vec![(5, 0)]),
		other => panic!("{other:?}"),
	}
	let mut present = attempt();
	present.rows.push(row(Table::Governed, 14));
	match judged(&journal, &[present.clone()]) {
		Verdict::Pass(passed) => assert_eq!(passed.ambiguous, vec![(5, 1)]),
		other => panic!("{other:?}"),
	}
	let mut twice = present.clone();
	twice.rows.push(row(Table::Governed, 14));
	fails(
		judged(&journal, &[twice]),
		"an ambiguous write served 2 times",
	);
	let mut altered = present;
	altered.rows.last_mut().unwrap().payload_sha256 = "another".into();
	fails(judged(&journal, &[altered]), "not the journalled one");
}

#[test]
fn the_read_must_carry_the_journalled_highest_hlc() {
	let mut read = attempt();
	read.governed_value_hlc = Some((FLOOR + 501, 0, 1));
	not_judgeable(judged(&journal(), &[read]), "highest row HLC");
}

// ---- the journal file against its writer's order ----

/// A small whole journal, as the writer writes one: lines as JSON values.
fn lines() -> Vec<Value> {
	let offer = |seq: u64, table: &str, row: i64| {
		json!({"kind": "offer", "seq": seq, "table": table, "row_id": row,
			"payload_sha256": digest(row),
			"operation": {"client_uuid": format!("{:032x}", 0xabc0 + seq), "sequence_no": 0, "idempotency_ttl_ms": 60000},
			"offered_unix_ms": 1000 + seq})
	};
	let committed = |seq: u64, physical: u64| {
		json!({"kind": "committed", "seq": seq,
			"commit_hlc": {"physical_ms": physical, "logical": 1, "node_id": 1},
			"log_index": 70 + 2 * seq, "term": 0, "epoch": 1, "rows": 1, "duplicate": false})
	};
	vec![
		json!({"kind": "note", "text": "a rehearsal"}),
		json!({"kind": "store", "store_incarnation": STORE, "pid": 4242, "start_time": 99, "leaf": "/x"}),
		offer(0, "sentinel", 1),
		committed(0, 5),
		offer(1, "governed", 10),
		committed(1, FLOOR - 1),
		json!({"kind": "note", "text": "the floor passed the early rows"}),
		offer(2, "governed", 13),
		json!({"kind": "unknown", "seq": 2, "error": "no answer within the bound"}),
		json!({"kind": "certificate", "generation_id": 5, "retention_floor_ms": FLOOR - 400, "observed_unix_ms": 2000}),
		json!({"kind": "closed", "offers": 3}),
	]
}

fn text(lines: &[Value]) -> String {
	lines.iter().map(|line| format!("{line}\n")).collect()
}

fn broken(lines: &[Value], needle: &str) {
	let journal = Journal::parse(&text(lines));
	assert!(
		journal
			.problems
			.iter()
			.any(|problem| problem.contains(needle)),
		"expected a problem naming {needle:?}: {:?}",
		journal.problems
	);
	assert!(
		matches!(
			judge(&journal, &[readiness()], &[attempt()]),
			Verdict::NotJudgeable(_)
		),
		"broken evidence carries no verdict"
	);
}

#[test]
fn a_whole_journal_reads_back_with_no_problem() {
	let journal = Journal::parse(&text(&lines()));
	assert_eq!(journal.problems, Vec::<String>::new());
	assert!(journal.closed);
	assert_eq!(journal.store.as_deref(), Some(STORE));
	assert_eq!(journal.before_fault, Some(BEFORE));
	assert_eq!(journal.offers.len(), 3);
	assert_eq!(
		journal.offers[1].outcome,
		Some(Outcome::Committed {
			commit_hlc: (FLOOR - 1, 1, 1)
		})
	);
	assert_eq!(journal.offers[2].outcome, Some(Outcome::Unknown));
}

#[test]
fn an_offer_must_carry_its_full_identity_and_be_the_only_one_with_it() {
	for field in [
		"operation",
		"payload_sha256",
		"table",
		"row_id",
		"offered_unix_ms",
	] {
		let mut altered = lines();
		altered[4].as_object_mut().unwrap().remove(field);
		let journal = Journal::parse(&text(&altered));
		assert!(!journal.problems.is_empty(), "an offer without {field}");
	}
	for part in ["client_uuid", "sequence_no", "idempotency_ttl_ms"] {
		let mut altered = lines();
		altered[4]["operation"]
			.as_object_mut()
			.unwrap()
			.remove(part);
		broken(&altered, "without its full operation identity");
	}
	let mut same_operation = lines();
	same_operation[4]["operation"] = same_operation[2]["operation"].clone();
	broken(&same_operation, "an operation identity offered twice");
	let mut same_row = lines();
	same_row[7]["row_id"] = json!(10);
	same_row[7]["payload_sha256"] = json!(digest(10));
	broken(&same_row, "a row offered twice");
	let mut short_digest = lines();
	short_digest[4]["payload_sha256"] = json!("abc");
	broken(&short_digest, "not a SHA-256");
}

#[test]
fn a_committed_receipt_must_be_whole() {
	for field in ["log_index", "term", "epoch"] {
		let mut altered = lines();
		altered[5].as_object_mut().unwrap().remove(field);
		broken(&altered, "without its log position");
	}
	let mut no_hlc = lines();
	no_hlc[5].as_object_mut().unwrap().remove("commit_hlc");
	broken(&no_hlc, "without its commit HLC");
	let mut part = lines();
	part[5]["commit_hlc"]
		.as_object_mut()
		.unwrap()
		.remove("logical");
	broken(&part, "without its commit HLC");
	let mut two_rows = lines();
	two_rows[5]["rows"] = json!(2);
	broken(&two_rows, "not for exactly one row");
	let mut no_flag = lines();
	no_flag[5].as_object_mut().unwrap().remove("duplicate");
	broken(&no_flag, "without its duplicate flag");
	let mut no_error = lines();
	no_error[8].as_object_mut().unwrap().remove("error");
	broken(&no_error, "without what was seen");
}

#[test]
fn the_records_must_come_in_the_writers_order_and_count() {
	// The close first, counting nothing, and no close at the end.
	let mut close_first = lines();
	close_first.pop();
	close_first.insert(0, json!({"kind": "closed", "offers": 0}));
	broken(&close_first, "does not follow the certificate record");
	let journal = Journal::parse(&text(&close_first));
	assert!(!journal.closed, "a misplaced close closes nothing");
	assert!(journal.offers.is_empty(), "nothing after a close is taken");
	// A record after the close.
	let mut trailing = lines();
	trailing.push(json!({"kind": "note", "text": "late"}));
	broken(&trailing, "a record after the closing record");
	// A close that counts another number.
	let mut miscounted = lines();
	miscounted[10]["offers"] = json!(2);
	broken(&miscounted, "counts another number of offers");
	// No store, a second store, a store after an offer.
	let mut no_store = lines();
	no_store.remove(1);
	broken(&no_store, "an offer before the store record");
	let mut two_stores = lines();
	two_stores.insert(2, two_stores[1].clone());
	broken(&two_stores, "a second store record");
	let mut bad_store = lines();
	bad_store[1]["store_incarnation"] = json!("AA");
	broken(&bad_store, "no 32-digit identity");
	// Offers out of sequence, or two with no outcome between, or an outcome for no offer.
	let mut gap = lines();
	gap[4]["seq"] = json!(2);
	broken(&gap, "an offer out of sequence");
	let mut no_outcome = lines();
	no_outcome.remove(3);
	broken(&no_outcome, "while the previous offer has no outcome");
	let mut stray = lines();
	stray.insert(4, stray[3].clone());
	broken(&stray, "an outcome with no offer waiting for one");
	let mut other = lines();
	other[5]["seq"] = json!(0);
	broken(&other, "for another offer than the one waiting");
	// The certificate: none, two, or before the last outcome.
	let mut uncertified = lines();
	uncertified.remove(9);
	broken(&uncertified, "does not follow the certificate record");
	let mut twice = lines();
	twice.insert(9, twice[9].clone());
	broken(&twice, "a second certificate record");
	let mut early = lines();
	let certificate = early.remove(9);
	early.insert(8, certificate);
	broken(&early, "does not follow the last outcome");
	let mut late_offer = lines();
	let offer = late_offer[7].clone();
	late_offer.insert(10, offer);
	broken(&late_offer, "an offer after the certificate record");
	// A torn tail and an unknown kind.
	let torn = format!("{}{}", text(&lines()[..10]), r#"{"kind":"closed","off"#);
	let journal = Journal::parse(&torn);
	assert!(
		journal
			.problems
			.iter()
			.any(|problem| problem.contains("not a whole record"))
	);
	assert!(!journal.closed);
	let mut surprise = lines();
	surprise.insert(2, json!({"kind": "surprise"}));
	broken(&surprise, "a record of no known kind");
}

// ---- the original rehearsal's records, and the four altered records ----

const REHEARSAL_JOURNAL: &str = include_str!("fixtures/rehearsal-1/journal.jsonl");
const REHEARSAL_BRACKET: &str = include_str!("fixtures/rehearsal-1/bracket.json");
const REHEARSAL_REOPEN: &str = include_str!("fixtures/rehearsal-1/reopen.json");

fn rehearsal_lines() -> Vec<Value> {
	REHEARSAL_JOURNAL
		.lines()
		.map(|line| serde_json::from_str(line).expect("the rehearsal's journal"))
		.collect()
}

fn rehearsal_bracket() -> Vec<Value> {
	let bracket: Value = serde_json::from_str(REHEARSAL_BRACKET).expect("the rehearsal's bracket");
	bracket["attempts"].as_array().expect("attempts").clone()
}

/// Both oracles on one record: the corrected one's verdict, and whether the first one passed.
fn both(journal_lines: &[Value], bracket: &[Value]) -> (Verdict, bool) {
	let text = text(journal_lines);
	let reopen: Value = serde_json::from_str(REHEARSAL_REOPEN).expect("the rehearsal's reopen");
	let first_ready = Readiness::from_json(&reopen["readiness"]).expect("a readiness record");
	let attempts: Vec<Attempt> = bracket
		.iter()
		.map(|attempt| Attempt::from_json(attempt).expect("a bracket attempt"))
		.collect();
	let corrected = judge(&Journal::parse(&text), &[first_ready], &attempts);
	// The same evidence in the first oracle's own types.
	let old = |readiness: &Readiness| oracle_r1::Readiness {
		pid: readiness.pid,
		start_time: readiness.start_time,
		ready: readiness.ready,
		store: readiness.store.clone(),
		certificate: match readiness.certificate {
			Observed::NotReported => oracle_r1::Observed::NotReported,
			Observed::NoCertificate => oracle_r1::Observed::NoCertificate,
			Observed::Certificate(certificate) => {
				oracle_r1::Observed::Certificate(oracle_r1::Certificate {
					generation_id: certificate.generation_id,
					retention_floor_ms: certificate.retention_floor_ms,
				})
			}
		},
	};
	let old_attempts: Vec<oracle_r1::Attempt> = attempts
		.iter()
		.map(|attempt| oracle_r1::Attempt {
			before: old(&attempt.before),
			rows: attempt
				.rows
				.iter()
				.map(|row| oracle_r1::ReadRow {
					table: match row.table {
						Table::Governed => oracle_r1::Table::Governed,
						Table::Sentinel => oracle_r1::Table::Sentinel,
					},
					row_id: row.row_id,
					payload_sha256: row.payload_sha256.clone(),
				})
				.collect(),
			governed_value_hlc: attempt.governed_value_hlc,
			after: old(&attempt.after),
		})
		.collect();
	let first = oracle_r1::judge(&oracle_r1::Journal::parse(&text), &old_attempts);
	(corrected, matches!(first, oracle_r1::Verdict::Pass(_)))
}

#[test]
fn the_original_rehearsal_replays_as_a_pass_under_both_oracles() {
	let (corrected, first_passed) = both(&rehearsal_lines(), &rehearsal_bracket());
	assert!(first_passed);
	assert_eq!(
		corrected,
		Verdict::Pass(Passed {
			attempt: 0,
			certificate: Certificate {
				generation_id: 2,
				retention_floor_ms: 1_796_181_570_099,
			},
			governed_survivors: 3,
			governed_aged_hidden: 3,
			sentinels: 1,
			ambiguous: Vec::new(),
		})
	);
}

#[test]
fn offers_without_their_operation_passed_the_first_oracle_and_are_rejected_now() {
	let mut altered = rehearsal_lines();
	for line in &mut altered {
		if line["kind"] == "offer" {
			line.as_object_mut().unwrap().remove("operation");
		}
	}
	let (corrected, first_passed) = both(&altered, &rehearsal_bracket());
	assert!(first_passed, "the first oracle's false pass");
	not_judgeable(corrected, "without its full operation identity");
}

#[test]
fn receipts_without_their_log_position_passed_the_first_oracle_and_are_rejected_now() {
	let mut altered = rehearsal_lines();
	for line in &mut altered {
		if line["kind"] == "committed" {
			let receipt = line.as_object_mut().unwrap();
			receipt.remove("term");
			receipt.remove("log_index");
		}
	}
	let (corrected, first_passed) = both(&altered, &rehearsal_bracket());
	assert!(first_passed, "the first oracle's false pass");
	not_judgeable(corrected, "without its log position");
}

#[test]
fn a_close_moved_to_the_front_passed_the_first_oracle_and_is_rejected_now() {
	let mut altered = rehearsal_lines();
	assert_eq!(altered.pop().expect("a last record")["kind"], "closed");
	altered.insert(0, json!({"kind": "closed", "offers": 0}));
	let (corrected, first_passed) = both(&altered, &rehearsal_bracket());
	assert!(first_passed, "the first oracle's false pass");
	not_judgeable(corrected, "does not follow the certificate record");
}

#[test]
fn a_lost_row_relabelled_expired_by_a_changed_floor_passed_the_first_oracle_and_fails_now() {
	// Row 200 is missing from the read. Under the recorded floor both oracles fail it.
	let mut bracket = rehearsal_bracket();
	let rows = bracket[0]["rows"].as_array_mut().unwrap();
	let before = rows.len();
	rows.retain(|row| row[1] != 200);
	assert_eq!(rows.len(), before - 1);
	let (corrected, first_passed) = both(&rehearsal_lines(), &bracket);
	assert!(!first_passed);
	fails(corrected, "governed row 200 (offer 4): acknowledged");
	// Now generation 2 is kept and its floor raised, on both observations, to just above row
	// 200's commit: the first oracle calls the row expired and passes. Generation 2 was
	// journalled before the stop with another floor, so the history is impossible.
	for side in ["before", "after"] {
		bracket[0][side]["certificate"]["retention_floor_ms"] = json!(1_796_181_690_665_u64);
	}
	let (corrected, first_passed) = both(&rehearsal_lines(), &bracket);
	assert!(first_passed, "the first oracle's false pass");
	fails(
		corrected,
		"generation 2 is reported with floor 1796181690665",
	);
}
