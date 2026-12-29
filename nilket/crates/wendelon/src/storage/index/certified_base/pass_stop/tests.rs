use super::*;

fn visited(
	stop: &PassStop,
	rows: usize,
	awaited: bool,
	stop_at: usize,
	tx: &tokio::sync::watch::Sender<bool>,
) -> (usize, bool) {
	let mut seen = 0;
	let rows = 0..rows;
	let pass: Box<dyn Iterator<Item = Result<usize, Stopped>>> = if awaited {
		Box::new(stop.awaited(Pass::ValidateStored, rows))
	} else {
		Box::new(stop.computed(Pass::StageReadback, rows))
	};
	for row in pass {
		match row {
			Ok(row) => {
				seen += 1;
				if row == stop_at {
					tx.send(true).unwrap();
				}
			}
			Err(Stopped) => return (seen, true),
		}
	}
	(seen, false)
}

#[test]
fn a_computed_pass_stops_within_the_interval_and_an_awaited_one_at_the_next_row() {
	// The declared limits, as numbers: not the product's constant.
	for (awaited, limit) in [(false, 1_024), (true, 1)] {
		for stop_at in [0, 1, 1_023, 1_024, 1_025, 3_000] {
			let (tx, rx) = tokio::sync::watch::channel(false);
			let stop = PassStop::of(&rx);
			let (seen, stopped) = visited(&stop, 5_000, awaited, stop_at, &tx);
			assert!(stopped, "awaited={awaited} stop_at={stop_at}");
			let after = seen - (stop_at + 1);
			assert!(
				after < limit,
				"awaited={awaited} stop_at={stop_at}: {after} rows after the stop"
			);
		}
	}
}

#[test]
fn a_pass_with_no_stop_hands_out_every_row() {
	let (tx, rx) = tokio::sync::watch::channel(false);
	for stop in [PassStop::never(), PassStop::of(&rx)] {
		for rows in [0, 1, 1_023, 1_024, 1_025, 5_000] {
			assert_eq!(visited(&stop, rows, false, usize::MAX, &tx), (rows, false));
			assert_eq!(visited(&stop, rows, true, usize::MAX, &tx), (rows, false));
		}
	}
}

#[test]
fn a_stop_seen_before_the_first_row_hands_out_none_also_of_an_empty_pass() {
	let (tx, rx) = tokio::sync::watch::channel(false);
	tx.send(true).unwrap();
	let stop = PassStop::of(&rx);
	assert_eq!(stop.check(), Err(Stopped));
	for rows in [0, 5_000] {
		assert_eq!(visited(&stop, rows, false, usize::MAX, &tx), (0, true));
		assert_eq!(visited(&stop, rows, true, usize::MAX, &tx), (0, true));
	}
}

#[test]
fn the_workers_cancel_stops_a_pass_as_the_stop_does() {
	let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
	let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
	let stop = PassStop::of(&stop_rx).or_cancelled(&cancel_rx);
	assert!(!stop.seen());
	let (seen, stopped) = visited(&stop, 5_000, false, 10, &cancel_tx);
	assert!(stopped && seen <= 10 + 1_024, "{seen}");
	assert!(stop.seen());
	assert!(!PassStop::of(&stop_rx).seen());
}
