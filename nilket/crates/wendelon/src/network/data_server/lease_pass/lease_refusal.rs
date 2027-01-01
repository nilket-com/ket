//! DC-410 (Wendelon ADR 0200): a holder that is refused its leases says so.
//!
//! A leader can refuse a whole lease request: it no longer leads, the epoch is stale, a target is
//! not the asker's, or it declines for a reason of its own (for one, ADR 0198: the asker's clock
//! is too far from the leader's). The holder used to take that as "nothing granted" and ask again
//! at the next pass without a word, until its leases ran out. Here is what it keeps and says
//! instead: one spell from the first refused request until a lease is granted again or the node
//! has no range left to ask for.
//!
//! The rule is one function without a clock or a log of its own, so that it is tested alone.
use crate::metrics::global as metrics;
use crate::network::data_server::WendelonDataServer;
use crate::schema::LeaseStatus;
use std::time::Duration;
use tokio::time::Instant;

/// While a spell lasts, the node speaks again after this long.
pub(crate) const REPEAT: Duration = Duration::from_secs(60);
/// A reason other than the one last named is said once the last line is this old.
pub(crate) const NEW_REASON: Duration = Duration::from_secs(10);

/// The ranges a refused pass asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Asked {
	pub ranges: usize,
	pub first: u64,
	pub last: u64,
}

impl Asked {
	/// Of a pass's targets by their range starts; `None` for a pass that asked for nothing.
	pub(crate) fn of(starts: impl Iterator<Item = u64>) -> Option<Self> {
		starts.fold(None, |asked: Option<Self>, start| {
			Some(match asked {
				None => Self {
					ranges: 1,
					first: start,
					last: start,
				},
				Some(asked) => Self {
					ranges: asked.ranges + 1,
					first: asked.first.min(start),
					last: asked.last.max(start),
				},
			})
		})
	}
}

/// What one renewal pass came to, judged once at its end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pass {
	/// A request of the pass was refused whole, whatever its other requests got. The reason is
	/// that of the last such request.
	Refused(LeaseStatus, Asked),
	/// No request was refused and a lease was granted.
	Granted,
	/// The node had no range to ask for.
	NoRange,
	/// Neither: no leader, no answer, an error, the budget, or nothing granted without a refusal.
	Unsettled,
}

impl Pass {
	/// From what a pass's requests got: the status of the last one refused whole, the ranges
	/// asked for, and the leases granted.
	pub(crate) fn of(refused: Option<LeaseStatus>, asked: Option<Asked>, granted: usize) -> Self {
		match (refused, asked) {
			(_, None) => Self::NoRange,
			(Some(reason), Some(asked)) => Self::Refused(reason, asked),
			(None, Some(_)) if granted > 0 => Self::Granted,
			(None, Some(_)) => Self::Unsettled,
		}
	}
}

/// One spell of refusals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Spell {
	since: Instant,
	reason: LeaseStatus,
	asked: Asked,
	spoke: Instant,
	named: LeaseStatus,
}

/// What the node writes after a pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Line {
	/// A warning: refused, for so long already.
	Refused {
		reason: LeaseStatus,
		ranges: usize,
		first: u64,
		last: u64,
		seconds: u64,
	},
	/// The spell is over: a lease was granted.
	GrantedAgain { reason: LeaseStatus, seconds: u64 },
	/// The spell is over without a grant: the node has no range left to ask for.
	AsksNoMore { reason: LeaseStatus, seconds: u64 },
}

/// The line to write, if any, and the value for the gauge, if it is to be written.
pub(crate) type Said = (Option<Line>, Option<u64>);

/// Whole seconds of a spell, never less than one: the gauge is 0 only without a spell.
fn seconds(since: Instant, now: Instant) -> u64 {
	now.saturating_duration_since(since).as_secs().max(1)
}

/// Takes one pass into the record.
pub(crate) fn judge(spell: &mut Option<Spell>, pass: Pass, now: Instant) -> Said {
	match (pass, spell.as_mut()) {
		(Pass::Refused(reason, asked), None) => {
			*spell = Some(Spell {
				since: now,
				reason,
				asked,
				spoke: now,
				named: reason,
			});
			(Some(refused(reason, asked, 1)), Some(1))
		}
		(Pass::Refused(reason, asked), Some(lasting)) => {
			lasting.reason = reason;
			lasting.asked = asked;
			let lasted = seconds(lasting.since, now);
			let silent = now.saturating_duration_since(lasting.spoke);
			let speak = silent >= REPEAT || (reason != lasting.named && silent >= NEW_REASON);
			if speak {
				lasting.spoke = now;
				lasting.named = reason;
			}
			(speak.then(|| refused(reason, asked, lasted)), Some(lasted))
		}
		(Pass::Granted, Some(lasting)) => {
			let line = Line::GrantedAgain {
				reason: lasting.reason,
				seconds: seconds(lasting.since, now),
			};
			*spell = None;
			(Some(line), Some(0))
		}
		(Pass::NoRange, Some(lasting)) => {
			let line = Line::AsksNoMore {
				reason: lasting.reason,
				seconds: seconds(lasting.since, now),
			};
			*spell = None;
			(Some(line), Some(0))
		}
		(Pass::Unsettled, Some(lasting)) => (None, Some(seconds(lasting.since, now))),
		(Pass::Granted | Pass::NoRange | Pass::Unsettled, None) => (None, None),
	}
}

fn refused(reason: LeaseStatus, asked: Asked, seconds: u64) -> Line {
	Line::Refused {
		reason,
		ranges: asked.ranges,
		first: asked.first,
		last: asked.last,
		seconds,
	}
}

/// The status in words, with what the operator can do as far as the status tells it. The status
/// does not say "clock", and neither does this.
pub(crate) fn in_words(reason: LeaseStatus) -> &'static str {
	match reason {
		LeaseStatus::DENIED_NOT_LEADER => "the node asked no longer leads",
		LeaseStatus::DENIED_EPOCH_STALE => {
			"the request names another membership epoch than the leader's"
		}
		LeaseStatus::DENIED_INVALID_TARGET => {
			"the leader does not take a requested range for this node's"
		}
		LeaseStatus::INTERNAL_ERROR => {
			"the leader refused the request; its log says why (for one, this node's clock too far from the leader's, ADR 0198)"
		}
		_ => "a status that is no refusal of a whole request",
	}
}

/// A node's spell, if it is in one.
#[derive(Default)]
pub(crate) struct Record {
	spell: Option<Spell>,
	/// Test seam: every line written and the gauge as last written, of this node alone. The
	/// metrics are one set for all nodes of a test process.
	#[cfg(test)]
	pub(crate) written: Vec<Line>,
	#[cfg(test)]
	pub(crate) gauge: Option<u64>,
	/// Test seam: the passes judged.
	#[cfg(test)]
	pub(crate) judged: usize,
}

impl WendelonDataServer {
	/// The end of one batched renewal pass: the record takes it, and the node writes what the
	/// rule gives. `leader` is the node the pass asked, if it had one.
	pub(crate) fn lease_pass_ended(&self, pass: Pass, leader: Option<u32>, epoch: u64) {
		let (line, gauge) = {
			let mut record = self
				.decisions
				.lease_refusal
				.lock()
				.unwrap_or_else(|poisoned| poisoned.into_inner());
			let said = judge(&mut record.spell, pass, Instant::now());
			#[cfg(test)]
			{
				record.written.extend(said.0);
				record.gauge = said.1.or(record.gauge);
				record.judged += 1;
			}
			said
		};
		if let Some(seconds) = gauge {
			metrics().data_ring_lease_refused_seconds.set(seconds);
		}
		match line {
			None => {}
			Some(Line::Refused {
				reason,
				ranges,
				first,
				last,
				seconds,
			}) => tracing::warn!(
				epoch,
				leader = ?leader,
				status = reason.0,
				ranges,
				first_range = first,
				last_range = last,
				refused_for_s = seconds,
				"lease manager: a lease request was refused whole, so the leases it asked for are not renewed: {}",
				in_words(reason)
			),
			Some(Line::GrantedAgain { reason, seconds }) => tracing::info!(
				epoch,
				leader = ?leader,
				status = reason.0,
				refused_for_s = seconds,
				"lease manager: granted again after refused lease requests"
			),
			Some(Line::AsksNoMore { reason, seconds }) => tracing::info!(
				epoch,
				status = reason.0,
				refused_for_s = seconds,
				"lease manager: this node asks for no lease any more after refused lease requests; its ranges are no longer its to renew"
			),
		}
	}

	/// Test seam: the lines this node has written about refused lease requests, and its gauge.
	#[cfg(test)]
	pub(crate) fn lease_refusal_written_for_test(&self) -> (Vec<Line>, Option<u64>) {
		let record = self.decisions.lease_refusal.lock().unwrap();
		(record.written.clone(), record.gauge)
	}

	/// Test seam: how many passes of this node were judged.
	#[cfg(test)]
	pub(crate) fn lease_passes_judged_for_test(&self) -> usize {
		self.decisions.lease_refusal.lock().unwrap().judged
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	const ERROR: LeaseStatus = LeaseStatus::INTERNAL_ERROR;
	const NOT_LEADER: LeaseStatus = LeaseStatus::DENIED_NOT_LEADER;
	const STALE: LeaseStatus = LeaseStatus::DENIED_EPOCH_STALE;
	const ASKED: Asked = Asked {
		ranges: 3,
		first: 10,
		last: 30,
	};

	fn after(start: Instant, seconds: u64) -> Instant {
		start + Duration::from_secs(seconds)
	}

	fn line(reason: LeaseStatus, seconds: u64) -> Option<Line> {
		Some(refused(reason, ASKED, seconds))
	}

	/// A spell that began at the instant returned, with its first line said.
	fn begun() -> (Option<Spell>, Instant) {
		let start = Instant::now();
		let mut spell = None;
		assert_eq!(
			judge(&mut spell, Pass::Refused(ERROR, ASKED), start),
			(line(ERROR, 1), Some(1))
		);
		(spell, start)
	}

	#[test]
	fn the_first_refusal_is_said_at_once() {
		let (spell, _) = begun();
		assert!(spell.is_some());
	}

	#[test]
	fn a_refusal_within_the_minute_is_not_said_again() {
		let (mut spell, start) = begun();
		for seconds in [1, 20, 59] {
			assert_eq!(
				judge(
					&mut spell,
					Pass::Refused(ERROR, ASKED),
					after(start, seconds)
				),
				(None, Some(seconds))
			);
		}
	}

	#[test]
	fn a_refusal_after_a_minute_is_said_with_its_time() {
		let (mut spell, start) = begun();
		assert_eq!(
			judge(&mut spell, Pass::Refused(ERROR, ASKED), after(start, 60)),
			(line(ERROR, 60), Some(60))
		);
		// The minute counts from the last line, not from the start.
		assert_eq!(
			judge(&mut spell, Pass::Refused(ERROR, ASKED), after(start, 119)),
			(None, Some(119))
		);
		assert_eq!(
			judge(&mut spell, Pass::Refused(ERROR, ASKED), after(start, 120)),
			(line(ERROR, 120), Some(120))
		);
	}

	#[test]
	fn another_reason_is_said_once_the_last_line_is_ten_seconds_old() {
		let (mut spell, start) = begun();
		assert_eq!(
			judge(
				&mut spell,
				Pass::Refused(NOT_LEADER, ASKED),
				after(start, 9)
			),
			(None, Some(9))
		);
		assert_eq!(
			judge(
				&mut spell,
				Pass::Refused(NOT_LEADER, ASKED),
				after(start, 10)
			),
			(line(NOT_LEADER, 10), Some(10))
		);
		// The reason last named is now this one: it is not said again before the minute.
		assert_eq!(
			judge(
				&mut spell,
				Pass::Refused(NOT_LEADER, ASKED),
				after(start, 25)
			),
			(None, Some(25))
		);
	}

	#[test]
	fn reasons_that_alternate_stay_one_spell_whose_time_does_not_go_back() {
		let (mut spell, start) = begun();
		let mut lines = 1;
		for second in 1..=120 {
			let reason = [ERROR, NOT_LEADER, STALE][second as usize % 3];
			let (said, gauge) = judge(
				&mut spell,
				Pass::Refused(reason, ASKED),
				after(start, second),
			);
			assert_eq!(gauge, Some(second), "the time of one spell");
			lines += usize::from(said.is_some());
		}
		// One line at the start and then at most one in ten seconds.
		assert!((3..=13).contains(&lines), "{lines} lines in two minutes");
		assert_eq!(
			judge(&mut spell, Pass::Granted, after(start, 121)).0,
			Some(Line::GrantedAgain {
				reason: [ERROR, NOT_LEADER, STALE][120 % 3],
				seconds: 121
			})
		);
	}

	#[test]
	fn a_grant_ends_the_spell_and_a_second_grant_says_nothing() {
		let (mut spell, start) = begun();
		assert_eq!(
			judge(&mut spell, Pass::Granted, after(start, 7)),
			(
				Some(Line::GrantedAgain {
					reason: ERROR,
					seconds: 7
				}),
				Some(0)
			)
		);
		assert_eq!(spell, None);
		assert_eq!(
			judge(&mut spell, Pass::Granted, after(start, 8)),
			(None, None)
		);
	}

	#[test]
	fn a_pass_with_no_range_ends_the_spell_with_its_own_line() {
		let (mut spell, start) = begun();
		assert_eq!(
			judge(&mut spell, Pass::NoRange, after(start, 7)),
			(
				Some(Line::AsksNoMore {
					reason: ERROR,
					seconds: 7
				}),
				Some(0)
			)
		);
		assert_eq!(spell, None);
		assert_eq!(
			judge(&mut spell, Pass::NoRange, after(start, 8)),
			(None, None)
		);
	}

	#[test]
	fn an_unsettled_pass_leaves_the_spell_and_its_time_goes_on() {
		let (mut spell, start) = begun();
		let before = spell;
		assert_eq!(
			judge(&mut spell, Pass::Unsettled, after(start, 90)),
			(None, Some(90))
		);
		assert_eq!(spell, before, "neither ended nor spoken");
		// The line that was due is said by the next refusal.
		assert_eq!(
			judge(&mut spell, Pass::Refused(ERROR, ASKED), after(start, 91)),
			(line(ERROR, 91), Some(91))
		);
	}

	#[test]
	fn without_a_spell_nothing_is_said_and_the_gauge_is_not_written() {
		for pass in [Pass::Granted, Pass::NoRange, Pass::Unsettled] {
			let mut spell = None;
			assert_eq!(judge(&mut spell, pass, Instant::now()), (None, None));
			assert_eq!(spell, None);
		}
	}

	#[test]
	fn the_gauge_is_never_zero_while_a_spell_lasts() {
		let (mut spell, start) = begun();
		let soon = start + Duration::from_millis(200);
		assert_eq!(
			judge(&mut spell, Pass::Refused(ERROR, ASKED), soon),
			(None, Some(1))
		);
		assert_eq!(judge(&mut spell, Pass::Unsettled, soon), (None, Some(1)));
	}

	#[test]
	fn a_pass_is_refused_when_one_request_was_whatever_the_others_got() {
		assert_eq!(
			Pass::of(Some(ERROR), Some(ASKED), 64),
			Pass::Refused(ERROR, ASKED)
		);
		assert_eq!(
			Pass::of(Some(ERROR), Some(ASKED), 0),
			Pass::Refused(ERROR, ASKED)
		);
		assert_eq!(Pass::of(None, Some(ASKED), 1), Pass::Granted);
		assert_eq!(Pass::of(None, Some(ASKED), 0), Pass::Unsettled);
		assert_eq!(Pass::of(None, None, 0), Pass::NoRange);
		// Pass after pass with one request granted and a later one refused: one spell, one line.
		let (mut spell, start) = begun();
		for second in 1..=30 {
			let pass = Pass::of(Some(ERROR), Some(ASKED), 64);
			assert_eq!(
				judge(&mut spell, pass, after(start, second)),
				(None, Some(second))
			);
		}
	}

	#[test]
	fn the_ranges_asked_are_counted_with_the_first_and_the_last() {
		assert_eq!(Asked::of([].into_iter()), None);
		assert_eq!(
			Asked::of([40, 10, 30].into_iter()),
			Some(Asked {
				ranges: 3,
				first: 10,
				last: 40
			})
		);
	}

	#[test]
	fn each_whole_refusal_has_words_of_its_own() {
		let words = [ERROR, NOT_LEADER, STALE, LeaseStatus::DENIED_INVALID_TARGET].map(in_words);
		for (i, a) in words.iter().enumerate() {
			assert!(!a.contains("no refusal"), "{a}");
			assert!(words[i + 1..].iter().all(|b| a != b), "{a}");
		}
		// Only the leader's own refusal points at its log, and none claims a cause.
		assert!(in_words(ERROR).contains("its log says why"));
	}
}
