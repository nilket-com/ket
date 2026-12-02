//! The recovery oracle: what a reopened one-voter store must serve, decided from the driver's
//! own journal and the store's certified retention floor, never from what the store returns.
//!
//! Inputs, all recorded outside the store:
//! - the journal, exactly as its one writer writes it: the store's identity; then each write as
//!   an offer (its full operation identity, table, row and payload digest, synced BEFORE the
//!   offer) followed at once by its outcome (a committed receipt with its commit HLC and log
//!   position, a refusal, or an unknown); then the last certificate observed before the stop;
//!   then the closing record, last. A journal that is not that sequence, whole, is broken
//!   evidence and carries no verdict;
//! - the readiness observations after the reopen, the first Ready one first;
//! - the bracket attempts: a readiness observation, the exact read, a second observation.
//!
//! The rule (wendelon ADR 0121): a governed row version is hidden from a read iff its HLC is
//! strictly below `{physical_ms: floor_ms, logical: 0, node_id: 0}` of the certificate the read
//! was validated against; a version at the floor is served; a primary-key row is never governed.
//!
//! The floor is evidence only as part of an immutable certificate. One generation has one
//! floor; generations and floors never go back. So every certificate observed for the store,
//! from the one journalled before the stop through the first Ready after the reopen and every
//! bracket observation, must be one consistent history: the same generation always with the
//! same floor, neither ever lower than before. A break anywhere fails the run, whatever a later
//! bracket looks like: a row may be called expired only under a floor that this history
//! carries. A bracket is stable when both observations name the same live process, the same
//! store, Ready, and the same certificate.
//!
//! Three results: `Pass`, `Fail` (the store served something the journal and floor forbid,
//! withheld something they require, or reported an impossible certificate history) and
//! `NotJudgeable` (the evidence cannot carry a verdict). `NotJudgeable` is never a pass.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

/// A hybrid timestamp in the product's own order: physical milliseconds, logical, node.
pub type Hlc = (u64, u32, u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Table {
	/// The inheriting AppendOnly table: governed by the store's retention window.
	Governed,
	/// The primary-key table holding the sentinel: never governed.
	Sentinel,
}

impl Table {
	pub fn name(self) -> &'static str {
		match self {
			Table::Governed => "governed",
			Table::Sentinel => "sentinel",
		}
	}

	fn parse(name: &str) -> Option<Self> {
		match name {
			"governed" => Some(Table::Governed),
			"sentinel" => Some(Table::Sentinel),
			_ => None,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Certificate {
	pub generation_id: u64,
	pub retention_floor_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
	/// A definitive committed receipt.
	Committed { commit_hlc: Hlc },
	/// A definitive refusal: known not committed.
	Refused,
	/// No definitive answer: the write may or may not be in the store.
	Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offer {
	pub seq: u64,
	pub table: Table,
	pub row_id: i64,
	pub payload_sha256: String,
	pub outcome: Option<Outcome>,
}

/// The journal as read back from its file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Journal {
	pub offers: Vec<Offer>,
	/// The store's identity at first boot.
	pub store: Option<String>,
	/// The last certificate observed before the fault (or the orderly stop).
	pub before_fault: Option<Certificate>,
	/// The closing record is present, and it is the last record.
	pub closed: bool,
	/// Every way the file is not what its writer writes. Any one makes the evidence broken.
	pub problems: Vec<String>,
}

fn is_hex(text: &str, len: usize) -> bool {
	text.len() == len
		&& text
			.bytes()
			.all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Journal {
	/// Reads the journal against its writer's own order: notes anywhere before the close; the
	/// store once, before any offer; offers numbered from 0 with no gap, each followed at once
	/// by its one outcome; the certificate once, after the last outcome; the close once, last,
	/// with the count of offers. Every departure is recorded, and a record that departs gives
	/// nothing to the expectation.
	pub fn parse(text: &str) -> Self {
		let mut journal = Journal::default();
		let mut operations = BTreeSet::new();
		let mut rows = BTreeSet::new();
		let mut certificate_seen = false;
		let mut after_close = false;
		for (at, line) in text.lines().enumerate() {
			if line.trim().is_empty() {
				continue;
			}
			let line_no = at + 1;
			if after_close {
				journal
					.problems
					.push(format!("line {line_no}: a record after the closing record"));
				continue;
			}
			let Ok(record) = serde_json::from_str::<Value>(line) else {
				journal
					.problems
					.push(format!("line {line_no}: not a whole record"));
				continue;
			};
			let number = |name: &str| record.get(name).and_then(Value::as_u64);
			let pending = journal
				.offers
				.last()
				.is_some_and(|offer| offer.outcome.is_none());
			let problem = match record.get("kind").and_then(Value::as_str) {
				Some("note") => None,
				Some("store") => (|| {
					if journal.store.is_some() {
						return Some("a second store record");
					}
					if !journal.offers.is_empty() {
						return Some("the store record follows an offer");
					}
					let store = record.get("store_incarnation").and_then(Value::as_str);
					let Some(store) = store.filter(|store| is_hex(store, 32)) else {
						return Some("the store record has no 32-digit identity");
					};
					if number("pid").is_none() || number("start_time").is_none() {
						return Some("the store record does not name its process");
					}
					journal.store = Some(store.to_owned());
					None
				})(),
				Some("offer") => (|| {
					if journal.store.is_none() {
						return Some("an offer before the store record");
					}
					if certificate_seen {
						return Some("an offer after the certificate record");
					}
					if pending {
						return Some("an offer while the previous offer has no outcome");
					}
					if number("seq") != Some(journal.offers.len() as u64) {
						return Some("an offer out of sequence");
					}
					let table = record
						.get("table")
						.and_then(Value::as_str)
						.and_then(Table::parse);
					let row_id = record.get("row_id").and_then(Value::as_i64);
					let digest = record.get("payload_sha256").and_then(Value::as_str);
					let (Some(table), Some(row_id), Some(digest)) = (table, row_id, digest) else {
						return Some("an offer without its table, row or payload digest");
					};
					if !is_hex(digest, 64) {
						return Some("an offer whose payload digest is not a SHA-256");
					}
					// The full operation identity: without it the offer names no operation.
					let operation = record.get("operation");
					let uuid = operation
						.and_then(|operation| operation.get("client_uuid"))
						.and_then(Value::as_str)
						.filter(|uuid| is_hex(uuid, 32));
					let fields = ["sequence_no", "idempotency_ttl_ms"].iter().all(|field| {
						operation
							.and_then(|operation| operation.get(*field))
							.and_then(Value::as_u64)
							.is_some()
					});
					let Some(uuid) = uuid.filter(|_| fields) else {
						return Some("an offer without its full operation identity");
					};
					if number("offered_unix_ms").is_none() {
						return Some("an offer without its time");
					}
					if !operations.insert(uuid.to_owned()) {
						return Some("an operation identity offered twice");
					}
					if !rows.insert((table, row_id)) {
						return Some("a row offered twice");
					}
					journal.offers.push(Offer {
						seq: journal.offers.len() as u64,
						table,
						row_id,
						payload_sha256: digest.to_owned(),
						outcome: None,
					});
					None
				})(),
				Some(kind @ ("committed" | "refused" | "unknown")) => (|| {
					if !pending {
						return Some("an outcome with no offer waiting for one");
					}
					if number("seq") != Some(journal.offers.len() as u64 - 1) {
						return Some("an outcome for another offer than the one waiting");
					}
					let outcome = match kind {
						"committed" => {
							let hlc = record.get("commit_hlc");
							let part = |name: &str| {
								hlc.and_then(|hlc| hlc.get(name)).and_then(Value::as_u64)
							};
							let (Some(physical), Some(logical), Some(node)) = (
								part("physical_ms"),
								part("logical").and_then(|v| u32::try_from(v).ok()),
								part("node_id").and_then(|v| u32::try_from(v).ok()),
							) else {
								return Some("a committed receipt without its commit HLC");
							};
							// The receipt's log position and what it committed: all of the receipt.
							if ["log_index", "term", "epoch"]
								.iter()
								.any(|field| number(field).is_none())
							{
								return Some("a committed receipt without its log position");
							}
							if number("rows") != Some(1) {
								return Some("a committed receipt that is not for exactly one row");
							}
							if record.get("duplicate").and_then(Value::as_bool).is_none() {
								return Some("a committed receipt without its duplicate flag");
							}
							Outcome::Committed {
								commit_hlc: (physical, logical, node),
							}
						}
						"refused" => Outcome::Refused,
						_ => {
							if record.get("error").and_then(Value::as_str).is_none() {
								return Some("an unknown outcome without what was seen");
							}
							Outcome::Unknown
						}
					};
					journal.offers.last_mut().expect("pending").outcome = Some(outcome);
					None
				})(),
				Some("certificate") => (|| {
					if certificate_seen {
						return Some("a second certificate record");
					}
					if journal.offers.is_empty() || pending {
						return Some("the certificate record does not follow the last outcome");
					}
					let (Some(generation_id), Some(retention_floor_ms), Some(_)) = (
						number("generation_id"),
						number("retention_floor_ms"),
						number("observed_unix_ms"),
					) else {
						return Some("a certificate record without its generation, floor or time");
					};
					certificate_seen = true;
					journal.before_fault = Some(Certificate {
						generation_id,
						retention_floor_ms,
					});
					None
				})(),
				Some("closed") => (|| {
					if !certificate_seen || pending {
						return Some("the closing record does not follow the certificate record");
					}
					if number("offers") != Some(journal.offers.len() as u64) {
						return Some("the closing record counts another number of offers");
					}
					journal.closed = true;
					None
				})(),
				_ => Some("a record of no known kind"),
			};
			// Whatever follows a closing record, placed rightly or not, is not the writer's.
			if record.get("kind").and_then(Value::as_str) == Some("closed") {
				after_close = true;
			}
			if let Some(problem) = problem {
				journal.problems.push(format!("line {line_no}: {problem}"));
			}
		}
		journal
	}
}

/// How one readiness answer reported the certificate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Observed {
	/// The answer has no such key: a build that does not report it.
	NotReported,
	/// The key is null: no certificate is committed.
	NoCertificate,
	Certificate(Certificate),
}

/// One readiness observation, with the identity of the process that was running.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Readiness {
	pub pid: u32,
	pub start_time: u64,
	pub ready: bool,
	pub store: Option<String>,
	pub certificate: Observed,
}

impl Readiness {
	/// As the driver records an observation in its evidence files.
	pub fn from_json(value: &Value) -> Option<Self> {
		Some(Self {
			pid: u32::try_from(value.get("pid")?.as_u64()?).ok()?,
			start_time: value.get("start_time")?.as_u64()?,
			ready: value.get("ready")?.as_bool()?,
			store: match value.get("store_incarnation")? {
				Value::Null => None,
				store => Some(store.as_str()?.to_owned()),
			},
			certificate: match value.get("certificate")? {
				Value::Null => Observed::NoCertificate,
				Value::String(text) if text == "not reported" => Observed::NotReported,
				pair => Observed::Certificate(Certificate {
					generation_id: pair.get("generation_id")?.as_u64()?,
					retention_floor_ms: pair.get("retention_floor_ms")?.as_u64()?,
				}),
			},
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReadRow {
	pub table: Table,
	pub row_id: i64,
	pub payload_sha256: String,
}

/// One bracket: readiness, the exact read, readiness.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempt {
	pub before: Readiness,
	pub rows: Vec<ReadRow>,
	/// The governed read's own highest row HLC, as the client reports it.
	pub governed_value_hlc: Option<Hlc>,
	pub after: Readiness,
}

impl Attempt {
	/// As the driver records a bracket attempt in its evidence files.
	pub fn from_json(value: &Value) -> Option<Self> {
		let mut rows = Vec::new();
		for row in value.get("rows")?.as_array()? {
			rows.push(ReadRow {
				table: Table::parse(row.get(0)?.as_str()?)?,
				row_id: row.get(1)?.as_i64()?,
				payload_sha256: row.get(2)?.as_str()?.to_owned(),
			});
		}
		let governed_value_hlc = match value.get("governed_value_hlc")? {
			Value::Null => None,
			hlc => Some((
				hlc.get(0)?.as_u64()?,
				u32::try_from(hlc.get(1)?.as_u64()?).ok()?,
				u32::try_from(hlc.get(2)?.as_u64()?).ok()?,
			)),
		};
		Some(Self {
			before: Readiness::from_json(value.get("before")?)?,
			rows,
			governed_value_hlc,
			after: Readiness::from_json(value.get("after")?)?,
		})
	}
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Passed {
	/// Which attempt (from 0) gave the stable bracket.
	pub attempt: usize,
	pub certificate: Certificate,
	pub governed_survivors: usize,
	pub governed_aged_hidden: usize,
	pub sentinels: usize,
	/// Writes with no definitive outcome, reported apart: (seq, copies found).
	pub ambiguous: Vec<(u64, usize)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
	Pass(Passed),
	Fail(Vec<String>),
	NotJudgeable(Vec<String>),
}

/// Why a bracket is not stable, or `None` when it is.
fn unstable(attempt: &Attempt) -> Option<String> {
	let (before, after) = (&attempt.before, &attempt.after);
	if (before.pid, before.start_time) != (after.pid, after.start_time) {
		return Some("the process changed inside the bracket".into());
	}
	if !before.ready || !after.ready {
		return Some("not Ready on both sides".into());
	}
	if before.store.is_none() || before.store != after.store {
		return Some("the store identity is missing or changed inside the bracket".into());
	}
	match (before.certificate, after.certificate) {
		(Observed::Certificate(a), Observed::Certificate(b)) if a == b => None,
		(Observed::Certificate(_), Observed::Certificate(_)) => {
			Some("the certificate moved inside the bracket".into())
		}
		(Observed::NotReported, _) | (_, Observed::NotReported) => {
			Some("the daemon does not report its certificate".into())
		}
		_ => Some("no certificate is committed".into()),
	}
}

/// The certificate history of one store, from the journalled certificate on: every break of
/// "one generation, one floor; neither ever lower", and every observation that reports no
/// certificate after one was committed.
fn certificate_history<'a>(
	before_fault: Certificate,
	observations: impl Iterator<Item = (String, &'a Readiness)>,
) -> Vec<String> {
	let mut breaks = Vec::new();
	let mut floors: BTreeMap<u64, u64> = BTreeMap::new();
	floors.insert(before_fault.generation_id, before_fault.retention_floor_ms);
	let mut latest = before_fault;
	for (which, observation) in observations {
		let certificate = match observation.certificate {
			Observed::Certificate(certificate) => certificate,
			Observed::NoCertificate => {
				breaks.push(format!(
					"{which}: no certificate is reported after generation {} was committed",
					latest.generation_id
				));
				continue;
			}
			Observed::NotReported => continue,
		};
		match floors.get(&certificate.generation_id) {
			Some(floor) if *floor != certificate.retention_floor_ms => breaks.push(format!(
				"{which}: generation {} is reported with floor {}, and it was {floor}: a generation has one floor",
				certificate.generation_id, certificate.retention_floor_ms
			)),
			Some(_) => {}
			None => {
				floors.insert(certificate.generation_id, certificate.retention_floor_ms);
			}
		}
		if certificate.generation_id < latest.generation_id
			|| certificate.retention_floor_ms < latest.retention_floor_ms
		{
			breaks.push(format!(
				"{which}: the certificate regressed: {latest:?} earlier, {certificate:?} now"
			));
		}
		if certificate.generation_id >= latest.generation_id {
			latest = Certificate {
				generation_id: certificate.generation_id,
				retention_floor_ms: latest
					.retention_floor_ms
					.max(certificate.retention_floor_ms),
			};
		}
	}
	breaks
}

/// The verdict. `reopened` holds the readiness observations taken after the reopen and before
/// the bracket, the first Ready one first.
pub fn judge(journal: &Journal, reopened: &[Readiness], attempts: &[Attempt]) -> Verdict {
	// The journal carries the expectation, so it must be whole and in its writer's order.
	let mut broken = journal.problems.clone();
	if !journal.closed {
		broken.push("the journal has no closing record as its last record".into());
	}
	for offer in &journal.offers {
		if offer.outcome.is_none() {
			broken.push(format!("offer {} has no recorded outcome", offer.seq));
		}
	}
	if journal.store.is_none() {
		broken.push("the journal does not name the store".into());
	}
	if journal.before_fault.is_none() {
		broken.push("the journal holds no certificate from before the fault".into());
	}
	let (Some(store), Some(before_fault)) = (journal.store.as_deref(), journal.before_fault) else {
		return Verdict::NotJudgeable(broken);
	};
	if !broken.is_empty() {
		return Verdict::NotJudgeable(broken);
	}

	// Every observation, in the order it was taken.
	let observations: Vec<(String, &Readiness)> = reopened
		.iter()
		.enumerate()
		.map(|(at, observation)| (format!("observation {at} after the reopen"), observation))
		.chain(attempts.iter().enumerate().flat_map(|(at, attempt)| {
			[
				(format!("attempt {at}, before the read"), &attempt.before),
				(format!("attempt {at}, after the read"), &attempt.after),
			]
		}))
		.collect();
	// A read answered by another store is never judged as this store's.
	for (which, observation) in &observations {
		if let Some(served) = observation.store.as_deref()
			&& served != store
		{
			return Verdict::Fail(vec![format!(
				"{which}: the answering store is {served}, not the journalled {store}"
			)]);
		}
	}
	// The certificate history must hold from before the stop through every observation,
	// whatever a later bracket looks like.
	let mut failures = certificate_history(before_fault, observations.iter().cloned());
	if !failures.is_empty() {
		return Verdict::Fail(failures);
	}
	let Some(first) = reopened.first() else {
		return Verdict::NotJudgeable(vec!["no readiness observation after the reopen".into()]);
	};
	if !first.ready
		|| first.store.is_none()
		|| !matches!(first.certificate, Observed::Certificate(_))
	{
		return Verdict::NotJudgeable(vec![
			"the first observation after the reopen is not a Ready one naming its store and certificate".into(),
		]);
	}

	let mut why_not = Vec::new();
	let mut stable = None;
	for (at, attempt) in attempts.iter().enumerate() {
		match unstable(attempt) {
			None => {
				stable = Some((at, attempt));
				break;
			}
			Some(why) => why_not.push(format!("attempt {at}: {why}")),
		}
	}
	let Some((at, attempt)) = stable else {
		why_not.push("no stable bracket within the bound".into());
		return Verdict::NotJudgeable(why_not);
	};
	let Observed::Certificate(certificate) = attempt.before.certificate else {
		unreachable!("a stable bracket has a certificate");
	};
	let floor: Hlc = (certificate.retention_floor_ms, 0, 0);

	// What the read returned, by row.
	let mut found: BTreeMap<(Table, i64), Vec<&str>> = BTreeMap::new();
	for row in &attempt.rows {
		found
			.entry((row.table, row.row_id))
			.or_default()
			.push(&row.payload_sha256);
	}
	let (mut survivors, mut aged, mut sentinels) = (0, 0, 0);
	let mut ambiguous = Vec::new();
	let mut highest_visible: Option<Hlc> = None;
	for offer in &journal.offers {
		let copies = found
			.remove(&(offer.table, offer.row_id))
			.unwrap_or_default();
		let what = format!(
			"{} row {} (offer {})",
			offer.table.name(),
			offer.row_id,
			offer.seq
		);
		if copies.iter().any(|digest| *digest != offer.payload_sha256) {
			failures.push(format!(
				"{what}: served with a payload that is not the journalled one"
			));
			continue;
		}
		match offer.outcome.as_ref().expect("checked above") {
			Outcome::Committed { commit_hlc } => {
				let hidden = offer.table == Table::Governed && *commit_hlc < floor;
				match (hidden, copies.len()) {
					(true, 0) => aged += 1,
					(true, n) => failures.push(format!(
						"{what}: committed at {commit_hlc:?}, strictly below the floor {floor:?}, yet served ({n} copies)"
					)),
					(false, 1) => {
						if offer.table == Table::Governed {
							survivors += 1;
							highest_visible = highest_visible.max(Some(*commit_hlc));
						} else {
							sentinels += 1;
						}
					}
					(false, 0) => failures.push(format!(
						"{what}: acknowledged at {commit_hlc:?}, not below the floor {floor:?}, and missing"
					)),
					(false, n) => failures.push(format!("{what}: served {n} times")),
				}
			}
			Outcome::Refused => {
				if !copies.is_empty() {
					failures.push(format!("{what}: refused, yet served"));
				}
			}
			Outcome::Unknown => {
				if copies.len() > 1 {
					failures.push(format!(
						"{what}: an ambiguous write served {} times",
						copies.len()
					));
				}
				ambiguous.push((offer.seq, copies.len()));
			}
		}
	}
	for ((table, row_id), copies) in &found {
		failures.push(format!(
			"{} row {row_id}: served ({} copies) and never offered",
			table.name(),
			copies.len()
		));
	}
	if !failures.is_empty() {
		return Verdict::Fail(failures);
	}

	// A clean read still needs to have exercised both halves of the claim.
	let mut thin = Vec::new();
	if survivors == 0 {
		thin.push(
			"no acknowledged governed row is at or above the floor: every survivor aged out".into(),
		);
	}
	if aged == 0 {
		thin.push(
			"no acknowledged governed row is below the floor: expiry was not exercised".into(),
		);
	}
	if sentinels == 0 {
		thin.push("no committed primary-key sentinel is journalled".into());
	}
	// The read's own highest row HLC binds the served rows to the journalled commit HLCs. An
	// ambiguous write that is present has no journalled HLC, so the comparison then says nothing.
	let ambiguous_present = ambiguous.iter().any(|(_, copies)| *copies > 0);
	if !ambiguous_present && survivors > 0 && attempt.governed_value_hlc != highest_visible {
		thin.push(format!(
			"the governed read's highest row HLC is {:?}; the journalled survivors' is {highest_visible:?}",
			attempt.governed_value_hlc
		));
	}
	if !thin.is_empty() {
		return Verdict::NotJudgeable(thin);
	}
	Verdict::Pass(Passed {
		attempt: at,
		certificate,
		governed_survivors: survivors,
		governed_aged_hidden: aged,
		sentinels,
		ambiguous,
	})
}
