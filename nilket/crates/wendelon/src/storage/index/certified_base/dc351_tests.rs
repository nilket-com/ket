//! Deterministic DC-351 RED controls. The observer is scoped to one sync thread.
use super::*;
use crate::test_support::TestDir;
use std::cell::Cell;

thread_local! {
	static FULL_META_READS: Cell<Option<usize>> = const { Cell::new(None) };
}

pub(super) fn full_meta_read() {
	FULL_META_READS.with(|n| {
		if let Some(value) = n.get() {
			n.set(Some(value + 1));
		}
	});
}

struct Observe;
impl Observe {
	fn start() -> Self {
		FULL_META_READS.with(|n| assert!(n.replace(Some(0)).is_none(), "one observer per thread"));
		Self
	}
	fn count(&self) -> usize {
		FULL_META_READS.with(|n| n.get().unwrap())
	}
	fn clear(&self) {
		FULL_META_READS.with(|n| n.set(Some(0)));
	}
}
impl Drop for Observe {
	fn drop(&mut self) {
		FULL_META_READS.with(|n| n.set(None));
	}
}

fn database(meta: Option<&[u8]>, cut: Option<InstalledCut>) -> (TestDir, redb::Database) {
	let dir = TestDir::new("wendelon-dc351-cut-metadata");
	let db = redb::Database::create(dir.join("index.redb")).unwrap();
	let tx = db.begin_write().unwrap();
	{
		let mut table = tx.open_table(BASE_META_TABLE).unwrap();
		if let Some(meta) = meta {
			table.insert(BASE_META_KEY, meta).unwrap();
		}
		if let Some(cut) = cut {
			write_cut(&mut table, cut).unwrap();
		}
	}
	tx.commit().unwrap();
	(dir, db)
}

fn stored(gid: u64) -> Vec<u8> {
	encode(&BaseMeta {
		active_gid: gid,
		active_chunks: chunk_sums(std::iter::empty()),
		staged: None,
	})
	.unwrap()
}

#[test]
fn dc351_full_metadata_observer_detects_explicit_reads() {
	let (_dir, db) = database(None, None);
	let tx = db.begin_read().unwrap();
	let table = tx.open_table(BASE_META_TABLE).unwrap();
	let observe = Observe::start();
	assert_eq!(read_meta(&table).unwrap().active_gid, 0);
	assert_eq!(observe.count(), 1, "DC351_OBSERVER_ARMED");
	observe.clear();
	assert_eq!(observe.count(), 0);
	read_meta(&table).unwrap();
	assert_eq!(observe.count(), 1, "DC351_OBSERVER_ARMED");
}

fn check_logical_cut(installed: bool) {
	let bytes = stored(1);
	let cut = installed.then_some(InstalledCut { gid: 1, t: 17 });
	let (_dir, db) = database(installed.then_some(bytes.as_slice()), cut);
	let tx = db.begin_read().unwrap();
	let table = tx.open_table(BASE_META_TABLE).unwrap();
	let observe = Observe::start();
	read_meta(&table).unwrap();
	assert_eq!(observe.count(), 1, "DC351_OBSERVER_ARMED");
	observe.clear();
	let actual = logical_cut_in(&tx).unwrap();
	assert_eq!(actual, installed.then_some(17));
	assert_eq!(
		observe.count(),
		0,
		"DC351_LOGICAL_CUT_FULL_META installed={installed}"
	);
}

#[test]
fn dc351_logical_cut_genesis_avoids_full_metadata() {
	check_logical_cut(false);
}

#[test]
fn dc351_logical_cut_installed_avoids_full_metadata() {
	check_logical_cut(true);
}

fn check_active_gid(installed: bool) {
	let bytes = stored(1);
	let cut = installed.then_some(InstalledCut { gid: 1, t: 17 });
	let (_dir, db) = database(installed.then_some(bytes.as_slice()), cut);
	let tx = db.begin_write().unwrap();
	let table = tx.open_table(BASE_META_TABLE).unwrap();
	let observe = Observe::start();
	read_meta(&table).unwrap();
	assert_eq!(observe.count(), 1, "DC351_OBSERVER_ARMED");
	observe.clear();
	drop(table);
	assert_eq!(active_gid_in(&tx).unwrap(), u64::from(installed));
	assert_eq!(
		observe.count(),
		0,
		"DC351_ACTIVE_GID_FULL_META installed={installed}"
	);
}

#[test]
fn dc351_active_gid_genesis_avoids_full_metadata() {
	check_active_gid(false);
}

#[test]
fn dc351_active_gid_installed_avoids_full_metadata() {
	check_active_gid(true);
}

#[test]
fn dc351_narrow_reads_keep_the_installed_cut_authority() {
	// Missing table is a genuine genesis read, without creating that table.
	let dir = TestDir::new("wendelon-dc351-cut-metadata");
	let db = redb::Database::create(dir.join("absent.redb")).unwrap();
	assert_eq!(logical_cut_in(&db.begin_read().unwrap()).unwrap(), None);
	let bytes = stored(1);
	let newer = stored(2);
	for (meta, cut, expected) in [
		(None, None, Ok((0, None))),
		(Some(bytes.as_slice()), None, Ok((1, None))),
		(
			Some(newer.as_slice()),
			Some(InstalledCut { gid: 1, t: 17 }),
			Ok((2, None)),
		),
		(
			Some(bytes.as_slice()),
			Some(InstalledCut { gid: 1, t: 17 }),
			Ok((1, Some(17))),
		),
		(
			Some(bytes.as_slice()),
			Some(InstalledCut { gid: 2, t: 17 }),
			Err(ErrorKind::InvalidData),
		),
		(
			None,
			Some(InstalledCut { gid: 1, t: 17 }),
			Err(ErrorKind::InvalidData),
		),
		(Some(&[255u8][..]), None, Err(ErrorKind::InvalidData)),
	] {
		let (_dir, db) = database(meta, cut);
		let read = db.begin_read().unwrap();
		let logical = logical_cut_in(&read).map_err(|e| e.kind());
		let write = db.begin_write().unwrap();
		let active = active_gid_in(&write).map_err(|e| e.kind());
		match expected {
			Ok((gid, t)) => {
				assert_eq!(logical, Ok(t), "DC351_LOGICAL_AUTHORITY");
				assert_eq!(active, Ok(gid), "DC351_ACTIVE_AUTHORITY");
			}
			Err(kind) => {
				assert_eq!(logical, Err(kind), "DC351_LOGICAL_AUTHORITY");
				assert_eq!(active, Err(kind), "DC351_ACTIVE_AUTHORITY");
			}
		}
	}
	let (_dir, db) = database(Some(bytes.as_slice()), None);
	let write = db.begin_write().unwrap();
	{
		let mut table = write.open_table(BASE_META_TABLE).unwrap();
		table.insert(BASE_CUT_KEY, &[255u8][..]).unwrap();
	}
	write.commit().unwrap();
	assert_eq!(
		logical_cut_in(&db.begin_read().unwrap())
			.unwrap_err()
			.kind(),
		ErrorKind::InvalidData
	);
	assert_eq!(
		active_gid_in(&db.begin_write().unwrap())
			.unwrap_err()
			.kind(),
		ErrorKind::InvalidData
	);
}

#[test]
fn dc351_full_metadata_still_validates_its_payload() {
	let bytes = stored(1);
	let (_dir, db) = database(Some(&bytes[..1]), Some(InstalledCut { gid: 1, t: 17 }));
	let tx = db.begin_read().unwrap();
	let table = tx.open_table(BASE_META_TABLE).unwrap();
	assert_eq!(
		read_meta(&table).unwrap_err().kind(),
		ErrorKind::InvalidData
	);
}
