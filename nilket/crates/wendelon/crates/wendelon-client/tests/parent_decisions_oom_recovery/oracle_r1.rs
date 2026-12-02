//! FROZEN: the first recovery oracle, exactly as it judged the fault-free rehearsal on
//! f90c9457e, kept only so the corrected oracle's controls can show the same evidence to both.
//! It accepts broken evidence (an offer with no identity, a receipt with no log position, a
//! closing record in the wrong place, a floor that changed under one generation). Do not use it
//! to judge anything.
#![allow(dead_code)]

use std::collections::BTreeMap;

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
	/// The closing record was written after the last outcome.
	pub closed: bool,
	/// A line that is not a whole record (a torn tail, or damage).
	pub malformed_lines: usize,
}

impl Journal {
	/// Reads the journal's lines. A line that is not a whole, known record is counted, not
	/// guessed at.
	pub fn parse(text: &str) -> Self {
		let mut journal = Journal::default();
		for line in text.lines().filter(|line| !line.trim().is_empty()) {
			if journal.absorb(line).is_none() {
				journal.malformed_lines += 1;
			}
		}
		journal
	}

	fn absorb(&mut self, line: &str) -> Option<()> {
		let record: serde_json::Value = serde_json::from_str(line).ok()?;
		let number = |name: &str| record.get(name)?.as_u64();
		match record.get("kind")?.as_str()? {
			"store" => self.store = Some(record.get("store_incarnation")?.as_str()?.to_owned()),
			"certificate" => {
				self.before_fault = Some(Certificate {
					generation_id: number("generation_id")?,
					retention_floor_ms: number("retention_floor_ms")?,
				});
			}
			"offer" => {
				let offer = Offer {
					seq: number("seq")?,
					table: Table::parse(record.get("table")?.as_str()?)?,
					row_id: record.get("row_id")?.as_i64()?,
					payload_sha256: record.get("payload_sha256")?.as_str()?.to_owned(),
					outcome: None,
				};
				if self.offers.iter().any(|known| known.seq == offer.seq) {
					return None;
				}
				self.offers.push(offer);
			}
			"committed" | "refused" | "unknown" => {
				let seq = number("seq")?;
				let outcome = match record.get("kind")?.as_str()? {
					"committed" => {
						let hlc = record.get("commit_hlc")?;
						Outcome::Committed {
							commit_hlc: (
								hlc.get("physical_ms")?.as_u64()?,
								u32::try_from(hlc.get("logical")?.as_u64()?).ok()?,
								u32::try_from(hlc.get("node_id")?.as_u64()?).ok()?,
							),
						}
					}
					"refused" => Outcome::Refused,
					_ => Outcome::Unknown,
				};
				let offer = self.offers.iter_mut().find(|offer| offer.seq == seq)?;
				// One outcome per offer: a second one is damage, not a correction.
				if offer.outcome.is_some() {
					return None;
				}
				offer.outcome = Some(outcome);
			}
			"closed" => {
				if number("offers")? != self.offers.len() as u64 {
					return None;
				}
				self.closed = true;
			}
			// Notes the driver keeps for a reader; they carry no expectation.
			"note" => {}
			_ => return None,
		}
		Some(())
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

/// The verdict for the first stable bracket.
pub fn judge(journal: &Journal, attempts: &[Attempt]) -> Verdict {
	// The journal carries the expectation, so it must be whole.
	let mut partial = Vec::new();
	if journal.malformed_lines > 0 {
		partial.push(format!(
			"the journal has {} line(s) that are not whole records",
			journal.malformed_lines
		));
	}
	if !journal.closed {
		partial.push("the journal has no closing record".into());
	}
	for offer in &journal.offers {
		if offer.outcome.is_none() {
			partial.push(format!("offer {} has no recorded outcome", offer.seq));
		}
	}
	let Some(store) = journal.store.as_deref() else {
		partial.push("the journal does not name the store".into());
		return Verdict::NotJudgeable(partial);
	};
	let Some(before_fault) = journal.before_fault else {
		partial.push("the journal holds no certificate from before the fault".into());
		return Verdict::NotJudgeable(partial);
	};
	if !partial.is_empty() {
		return Verdict::NotJudgeable(partial);
	}

	// A read answered by another store is never judged as this store's.
	for (at, attempt) in attempts.iter().enumerate() {
		for side in [&attempt.before, &attempt.after] {
			if side.store.as_deref().is_some_and(|served| served != store) {
				return Verdict::Fail(vec![format!(
					"attempt {at}: the answering store is {}, not the journalled {store}",
					side.store.as_deref().unwrap_or_default()
				)]);
			}
		}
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

	let mut failures = Vec::new();
	if certificate.generation_id < before_fault.generation_id
		|| certificate.retention_floor_ms < before_fault.retention_floor_ms
	{
		failures.push(format!(
			"the certificate regressed across the reopen: {before_fault:?} before, {certificate:?} after"
		));
	}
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
