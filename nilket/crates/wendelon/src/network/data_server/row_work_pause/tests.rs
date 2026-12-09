use super::*;
use crate::consensus::decisions::ParentNamespace;
use crate::schema::{TableObjectId, TenantId};
use std::time::Duration;

fn key(byte: u8) -> ParentKey {
	ParentKey {
		tenant: TenantId::new(0),
		namespace: ParentNamespace::Table(TableObjectId::new([0xB9; 16])),
		client_uuid: [byte; 16],
		sequence_no: 0,
	}
}

fn until(what: &str, done: impl Fn() -> bool) {
	let deadline = std::time::Instant::now() + Duration::from_secs(10);
	while !done() {
		assert!(std::time::Instant::now() < deadline, "{what}");
		std::thread::sleep(Duration::from_millis(1));
	}
}

#[test]
fn a_pause_holds_its_own_row_work_until_released() {
	let sequence = Sequence::new();
	let pause = arm(Site::ClaimConstruction, 7, key(1), sequence.clone());
	// Another site, store or key passes straight through.
	reached(Site::ChildAdmission, 7, key(1));
	reached(Site::ClaimConstruction, 8, key(1));
	reached(Site::ClaimConstruction, 7, key(2));
	assert!(!pause.announced());
	let worker = std::thread::spawn(|| reached(Site::ClaimConstruction, 7, key(1)));
	until("the row work announced", || pause.announced());
	std::thread::sleep(Duration::from_millis(20));
	assert!(!worker.is_finished(), "held until released");
	pause.release();
	worker.join().unwrap();
	assert_eq!(
		sequence.events(),
		vec![(1, Event::Announced), (2, Event::Released)]
	);
	// Consumed: the same row work passes the second time.
	reached(Site::ClaimConstruction, 7, key(1));
}

#[test]
fn dropping_the_handle_releases_and_disarms() {
	let sequence = Sequence::new();
	let pause = arm(Site::ChildAdmission, 3, key(3), sequence.clone());
	let worker = std::thread::spawn(|| reached(Site::ChildAdmission, 3, key(3)));
	until("the row work announced", || pause.announced());
	drop(pause);
	worker.join().unwrap();
	assert_eq!(
		sequence.events(),
		vec![(1, Event::Announced), (2, Event::Released)]
	);
	let unheld = arm(Site::ChildAdmission, 3, key(4), Sequence::new());
	drop(unheld);
	reached(Site::ChildAdmission, 3, key(4));
}
