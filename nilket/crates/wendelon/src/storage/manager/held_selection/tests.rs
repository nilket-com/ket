//! Wendelon ADR 0182: a row of a held frame is served without the manager's state lock and
//! without a pin while the selection its frame was resolved under stands.
//! - The rows of one frame take the state lock and a pin once, and are the rows a fresh
//!   resolution reads.
//! - Every change of an input of the selection sends the next row back to a resolution, and the
//!   row's outcome is the one a fresh read has.
//! - What is checked for every row is still checked for every row: the conflict set, the read
//!   scope, the restart refusal, the redirects and the layout's row index.
//! - A frame of another manager is never served, the holder owns neither the layout nor the
//!   epoch, and a served row gives up its turn.

use super::super::local_file_ledger::CopyDisposition;
use super::super::lsm_driver::FrameReuse;
use super::super::redirect_store::SourceRedirects;
use super::super::tier_generation::TierLayout;
use super::verifier_frames_tests::{frames_in_one_slab, tier};
use super::*;

/// One slab of one frame, and a holder that has read the frame's first row.
struct Held {
	_dirs: [crate::test_support::TestDir; 2],
	mgr: Arc<SlabManager>,
	_l2: Arc<dyn ObjectStore>,
	slab_id: SlabId,
	rows: Vec<RecordLocation>,
	/// Each row as a holder of nothing read it while the slab was local. A fresh read of a
	/// tiered slab's row would be an object read, and the third of those installs a local
	/// copy, which is a change of the selection the case did not make.
	expected: Vec<RecordBatch>,
	set: FrameReuse,
}

/// The state lock takings and the pins reads made so far.
fn takings(mgr: &SlabManager) -> (u64, u64) {
	mgr.read_selections_and_pins_for_test()
}

impl Held {
	/// The frame is in a sealed local slab.
	async fn local(tag: &str) -> Self {
		Self::of(tag, false).await
	}

	/// The slab is tiered and the frame was read from its object.
	async fn tiered(tag: &str) -> Self {
		Self::of(tag, true).await
	}

	async fn of(tag: &str, tiered: bool) -> Self {
		let (dirs, mgr, l2, slab_id, _stored, mut locations) = frames_in_one_slab(tag, 1, 64).await;
		let rows = locations.remove(0);
		let mut expected = Vec::with_capacity(rows.len());
		for location in &rows {
			expected.push(
				mgr.stored_row_reusing_frame(*location, &mut FrameReuse::default())
					.await
					.unwrap(),
			);
		}
		if tiered {
			tier(&mgr, &l2, slab_id, &format!("{tag}/object.wnd")).await;
		}
		let mut held = Self {
			_dirs: dirs,
			mgr,
			_l2: l2,
			slab_id,
			rows,
			expected,
			set: FrameReuse::default(),
		};
		let (first, taken) = held.row(0).await;
		first.expect("the first row reads the frame");
		assert_eq!(taken, (1, 1), "premise: a frame not held is resolved");
		assert_eq!((held.set.stats.reads, held.set.stats.reused), (1, 0));
		held
	}

	/// Reads `location` through the holder: the row, and the state lock takings and pins the
	/// read made.
	async fn read(
		&mut self,
		location: RecordLocation,
	) -> (std::io::Result<RecordBatch>, (u64, u64)) {
		let before = takings(&self.mgr);
		let row = self
			.mgr
			.stored_row_reusing_frame(location, &mut self.set)
			.await;
		let after = takings(&self.mgr);
		(row, (after.0 - before.0, after.1 - before.1))
	}

	async fn row(&mut self, at: usize) -> (std::io::Result<RecordBatch>, (u64, u64)) {
		self.read(self.rows[at]).await
	}

	/// The row a holder of nothing reads at `location`: every check made, the frame resolved.
	async fn afresh(&self, location: RecordLocation) -> std::io::Result<RecordBatch> {
		self.mgr
			.stored_row_reusing_frame(location, &mut FrameReuse::default())
			.await
	}

	/// The premise of every case below: the next row of the held frame takes neither the lock
	/// nor a pin, and is the row a fresh resolution reads.
	async fn served_without_the_lock(&mut self, at: usize) {
		let (row, taken) = self.row(at).await;
		assert_eq!(
			taken,
			(0, 0),
			"a row of the held frame, its selection standing"
		);
		assert_eq!(row.unwrap(), self.expected[at]);
	}

	/// After a change: the next row is resolved again, once, and is a fresh read's row.
	async fn resolved_again(&mut self, at: usize, change: &str) {
		let (row, taken) = self.row(at).await;
		assert_eq!(taken, (1, 1), "{change}: the row is resolved again");
		assert_eq!(row.unwrap(), self.expected[at], "{change}");
		// And the frame serves again under the new selection.
		self.served_without_the_lock(at + 1).await;
	}

	/// A location of the held frame that names a version the frame does not hold: refused
	/// only where the copy is verified.
	fn forged(&self, at: usize) -> RecordLocation {
		let mut forged = self.rows[at];
		forged.hlc = hlc(999_999);
		forged
	}
}

fn text<T>(result: std::io::Result<T>) -> Result<(), String> {
	result.map(|_| ()).map_err(|error| error.to_string())
}

/// A pointer that gives a slab the tiered mark while its local file stays the backing.
fn never_read_pointer(slab_id: SlabId) -> TieredSlabPointer {
	TieredSlabPointer {
		slab_id,
		l2_uri: "held-selection/never-read.wnd".to_owned(),
		payload_hash: [7; 32],
		is_encrypted: true,
		tenant_id: Some(tenant()),
		tenant_kek_id: None,
		stats_format_version: None,
		stats_block_len: None,
		stats_block_hash128: None,
		tombstone_metadata: TombstoneMetadata::None,
		supersession_metadata: SupersessionMetadata::None,
	}
}

/// Validation 1 and 2, at the store: the rows of each frame, read in order through one
/// holder as a query's execution reads them, take the state lock once and a pin once for
/// each frame, and each row is the one a fresh resolution reads.
#[tokio::test]
async fn the_rows_of_a_frame_take_the_state_lock_and_a_pin_once() {
	let (_dirs, mgr, _l2, _slab, _stored, locations) =
		frames_in_one_slab("held-selection-takings", 3, 64).await;
	let tails = mgr.query_tails();
	let mut set = FrameReuse::default();
	let before = takings(&mgr);
	let asked = mgr.read_relocations_for_test();
	let mut rows = 0;
	for frame in &locations {
		for location in frame {
			let read = mgr
				.stored_frame_reusing_in_query(*location, &mut set, &tails)
				.await
				.unwrap();
			assert_eq!(read.row, location.record_row_index.get() as usize);
			rows += 1;
		}
	}
	let after = takings(&mgr);
	let taken = (after.0 - before.0, after.1 - before.1);
	eprintln!(
		"ADR0182 store: {rows} rows in {} frames took the state lock {} times and {} pins; {} frame reads, {} rows from a held frame",
		locations.len(),
		taken.0,
		taken.1,
		set.stats.reads,
		set.stats.reused
	);
	assert_eq!(
		taken,
		(3, 3),
		"once for each of the 3 frames, not for each row"
	);
	assert_eq!((set.stats.reads, set.stats.reused), (3, 3 * 63));
	assert_eq!(
		mgr.read_relocations_for_test() - asked,
		rows,
		"the redirects are asked once for each row, served from the frame or resolved"
	);
	// The rows, against a fresh resolution of each.
	let mut set = FrameReuse::default();
	for location in locations.iter().flatten() {
		let served = mgr
			.stored_row_reusing_frame(*location, &mut set)
			.await
			.unwrap();
		let afresh = mgr
			.stored_row_reusing_frame(*location, &mut FrameReuse::default())
			.await
			.unwrap();
		assert_eq!(served, afresh);
	}
}

/// Validation 3: the active slab is replaced.
#[tokio::test]
async fn a_replaced_active_slab_resolves_the_next_row_again() {
	let mut held = Held::local("held-selection-active").await;
	held.served_without_the_lock(1).await;
	{
		let mut state = held.mgr.state.lock().await;
		let same = state.active.clone();
		let _replaced = state.replace_active(same);
	}
	held.resolved_again(2, "active replaced").await;
	assert_eq!(held.set.stats.reads, 1, "the same store: the held frame");
}

/// Validation 3: a sealed store is installed.
#[tokio::test]
async fn an_installed_sealed_store_resolves_the_next_row_again() {
	let mut held = Held::local("held-selection-sealed-installed").await;
	held.served_without_the_lock(1).await;
	{
		let state = held.mgr.state.lock().await;
		let same = state.sealed.get(&held.slab_id).unwrap().value().clone();
		state.install_sealed(&held.mgr.tier_budget, held.slab_id, same);
	}
	held.resolved_again(2, "sealed installed").await;
	assert_eq!(held.set.stats.reads, 1, "the same store: the held frame");
}

/// Validation 3: a sealed store is removed. The frame in memory is not an answer: the row
/// is not found, as a fresh read's is not.
#[tokio::test]
async fn a_removed_sealed_store_resolves_the_next_row_again() {
	let mut held = Held::local("held-selection-sealed-removed").await;
	held.served_without_the_lock(1).await;
	let removed = held.mgr.state.lock().await.remove_sealed(held.slab_id);
	assert!(removed.is_some());
	let (row, taken) = held.row(2).await;
	assert_eq!(taken, (1, 1), "resolved again");
	let error = row.expect_err("no backing");
	assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
	assert_eq!(
		Err(error.to_string()),
		text(held.afresh(held.rows[2]).await),
		"a fresh read's refusal"
	);
}

/// Validation 3: a tier pointer is installed, and then removed. A local frame of a tiered
/// slab is verified against its version, an untiered one is not: the frame held from before
/// the change follows the selection of its row, not the one it was read under.
#[tokio::test]
async fn an_installed_and_a_removed_tier_pointer_resolve_the_next_row_again() {
	let mut held = Held::local("held-selection-pointer").await;
	held.served_without_the_lock(1).await;
	let forged = held.forged(2);
	let (unverified, taken) = held.read(forged).await;
	assert_eq!(taken, (0, 0));
	assert!(
		unverified.is_ok(),
		"premise: an untiered local copy is not verified"
	);
	held.mgr.state.lock().await.install_tiered(
		&held.mgr.tier_budget,
		held.slab_id,
		never_read_pointer(held.slab_id),
	);
	let (refused, taken) = held.read(forged).await;
	assert_eq!(taken, (1, 1), "pointer installed: resolved again");
	assert_eq!(
		text(refused),
		text(held.afresh(forged).await),
		"now verified, and refused as a fresh read refuses it"
	);
	assert!(held.afresh(forged).await.is_err());
	// The selection that verifies stands: the next rows are verified without the lock.
	held.served_without_the_lock(3).await;
	let (refused, taken) = held.read(forged).await;
	assert_eq!(taken, (0, 0), "refused from the held frame");
	assert!(refused.is_err());

	let removed = held.mgr.state.lock().await.remove_tiered(held.slab_id);
	assert!(removed.is_some());
	let (unverified, taken) = held.read(forged).await;
	assert_eq!(taken, (1, 1), "pointer removed: resolved again");
	assert!(unverified.is_ok(), "untiered again: not verified");
	assert_eq!(
		held.set.stats.reads, 1,
		"one store throughout: the held frame"
	);
}

/// Validation 3: an installed pointer is changed in place.
#[tokio::test]
async fn a_changed_tier_pointer_resolves_the_next_row_again() {
	let mut held = Held::tiered("held-selection-pointer-changed").await;
	held.served_without_the_lock(1).await;
	let changed = held
		.mgr
		.state
		.lock()
		.await
		.change_tier_pointer(held.slab_id, |pointer| {
			pointer.stats_format_version = None;
		});
	assert!(changed, "premise: a pointer is installed");
	held.resolved_again(2, "pointer changed").await;
	assert_eq!(
		held.set.stats.reads, 1,
		"the same generation: the held frame"
	);
}

/// Validation 3: an installed pointer's metadata is updated by its production caller
/// (`update_tier_pointer_metadata`), which writes the whole pointer again.
#[tokio::test]
async fn an_updated_tier_pointer_resolves_the_next_row_again() {
	let mut held = Held::tiered("held-selection-pointer-updated").await;
	held.served_without_the_lock(1).await;
	let before = held.mgr.tier_pointer(held.slab_id).await.unwrap();
	assert_ne!(
		before.tombstone_metadata,
		TombstoneMetadata::Untracked,
		"premise: the update changes the pointer"
	);
	let updated = held
		.mgr
		.update_tier_pointer_metadata(held.slab_id, None, None, |pointer| {
			pointer.tombstone_metadata = TombstoneMetadata::Untracked;
		})
		.await
		.unwrap();
	assert!(updated, "premise: the update was made");
	let after = held.mgr.tier_pointer(held.slab_id).await.unwrap();
	assert_eq!(after.tombstone_metadata, TombstoneMetadata::Untracked);
	assert_eq!(after.l2_uri, before.l2_uri, "the same generation");
	held.resolved_again(2, "pointer updated").await;
}

/// Validation 3: a change of a pointer that is not installed installs nothing.
#[tokio::test]
async fn a_change_of_an_absent_tier_pointer_installs_nothing() {
	let mut held = Held::local("held-selection-pointer-absent").await;
	let pointer = never_read_pointer(held.slab_id);
	let changed = held
		.mgr
		.state
		.lock()
		.await
		.change_tier_pointer(held.slab_id, |live| *live = pointer);
	assert!(!changed);
	assert!(held.mgr.tier_pointer(held.slab_id).await.is_none());
	assert!(
		!held
			.mgr
			.state
			.lock()
			.await
			.tiered
			.contains_key(&held.slab_id)
	);
	// Nothing changed, and nothing is resolved again.
	held.served_without_the_lock(1).await;
}

/// Validation 3: a rehydrated copy is taken, and installed. The frame of the object and the
/// frame of the copy are two backings: each change sends the next row to the backing the
/// selection names now.
#[tokio::test]
async fn a_taken_and_an_installed_rehydrated_copy_resolve_the_next_row_again() {
	let mut held = Held::tiered("held-selection-rehydrated").await;
	let pointer = held.mgr.tier_pointer(held.slab_id).await.unwrap();
	let plaintext = held.mgr.tiered_plaintext_from_l2(&pointer).await.unwrap();
	assert_eq!(
		held.mgr.rehydrate_for_test(&pointer, plaintext).await,
		Some(rehydration_install::InstallOutcome::Registered),
		"premise: a local copy"
	);
	let (row, _) = held.row(1).await;
	row.unwrap();
	assert!(matches!(
		held.mgr.resolve_backing(held.slab_id).await,
		SlabBacking::Rehydrated(_)
	));
	assert_eq!(held.set.stats.reads, 2, "premise: the copy's frame is held");
	held.served_without_the_lock(2).await;

	let copy = held
		.mgr
		.state
		.lock()
		.await
		.take_rehydrated(
			&held.mgr.local_files,
			held.slab_id,
			CopyDisposition::Evidence,
		)
		.expect("the copy");
	held.resolved_again(3, "copy taken").await;
	assert_eq!(held.set.stats.reads, 3, "the object's frame, read afresh");

	held.mgr.state.lock().await.install_rehydrated(
		&held.mgr.tier_budget,
		&held.mgr.local_files,
		held.slab_id,
		copy,
	);
	held.resolved_again(5, "copy installed").await;
	assert_eq!(held.set.stats.reads, 4, "the copy's frame, read afresh");
}

/// Validation 3 and 6: a layout is published, and removed. The holder keeps the layout its
/// frame was resolved with and does not own it: a replaced layout is released while the
/// holder lives.
#[tokio::test]
async fn a_published_and_a_removed_layout_resolve_the_next_row_again() {
	let mut held = Held::tiered("held-selection-layout").await;
	held.served_without_the_lock(1).await;
	let first = Arc::new(TierLayout::default());
	let kept = Arc::downgrade(&first);
	held.mgr
		.state
		.lock()
		.await
		.install_tier_layout(&held.mgr.tier_budget, held.slab_id, first);
	held.resolved_again(2, "layout published").await;
	assert!(kept.upgrade().is_some(), "premise: the manager's layout");

	held.mgr.state.lock().await.install_tier_layout(
		&held.mgr.tier_budget,
		held.slab_id,
		Arc::new(TierLayout::default()),
	);
	assert!(
		kept.upgrade().is_none(),
		"the holder resolved a row with the replaced layout and does not keep it alive"
	);
	held.resolved_again(4, "layout replaced").await;

	let removed = held
		.mgr
		.state
		.lock()
		.await
		.remove_tier_layout(&held.mgr.tier_budget, held.slab_id);
	assert!(removed.is_some());
	held.resolved_again(6, "layout removed").await;
	assert_eq!(held.set.stats.reads, 1, "one generation: the held frame");
}

/// Validation 3: disposal evidence is recorded, and cleared. Evidence stands only for a slab
/// with no backing, which no standing selection names; the rule has no exception for it.
#[tokio::test]
async fn recorded_and_cleared_disposal_evidence_resolve_the_next_row_again() {
	let mut held = Held::local("held-selection-evidence").await;
	held.served_without_the_lock(1).await;
	let gone = SlabId::new(held.slab_id.get() + 1_000);
	let recorded = held
		.mgr
		.state
		.lock()
		.await
		.record_disposal(&held.mgr.tier_budget, gone);
	assert!(recorded, "premise: room for the evidence");
	held.resolved_again(2, "evidence recorded").await;

	held.mgr.state.lock().await.clear_disposals();
	held.resolved_again(4, "evidence cleared").await;
	assert_eq!(held.set.stats.reads, 1);
}

/// Validation 4: the location of the next row is marked conflicted.
#[tokio::test]
async fn a_conflicted_row_of_a_held_frame_is_refused_without_a_resolution() {
	let mut held = Held::local("held-selection-conflict").await;
	held.served_without_the_lock(1).await;
	held.mgr.conflicted_locations.insert(held.rows[2]);
	let (row, taken) = held.row(2).await;
	assert_eq!(taken, (0, 0), "refused where it stands");
	let error = row.expect_err("conflicted");
	assert_eq!(
		stale_location(&error).map(|stale| stale.reason),
		Some(StaleLocationReason::ConflictingVersion)
	);
	assert_eq!(
		Err(error.to_string()),
		text(held.afresh(held.rows[2]).await)
	);
	held.served_without_the_lock(3).await;
}

/// Validation 4: the read scope closes.
#[tokio::test]
async fn a_closed_read_scope_refuses_a_row_of_a_held_frame() {
	let mut held = Held::local("held-selection-scope").await;
	held.served_without_the_lock(1).await;
	held.mgr.awaiting_cluster.store(true, Ordering::Release);
	let (row, taken) = held.row(2).await;
	assert_eq!(taken, (0, 0));
	let error = row.expect_err("no read scope");
	assert_eq!(
		Err(error.to_string()),
		text(held.afresh(held.rows[2]).await)
	);
	held.mgr.awaiting_cluster.store(false, Ordering::Release);
	held.served_without_the_lock(2).await;
}

/// Validation 4: a maintenance publication asks for a restart.
#[tokio::test]
async fn a_restart_owed_refuses_a_row_of_a_held_frame() {
	let mut held = Held::local("held-selection-restart").await;
	held.served_without_the_lock(1).await;
	held.mgr
		.maintenance_publication_restart_required
		.store(true, Ordering::Release);
	let (row, taken) = held.row(2).await;
	assert_eq!(taken, (0, 0));
	let error = row.expect_err("a restart is owed");
	assert_eq!(
		Err(error.to_string()),
		text(held.afresh(held.rows[2]).await)
	);
}

/// Validation 4: the next row's location is redirected to another slab. The redirect is
/// followed as a fresh read follows it; the held frame of the old slab is not an answer.
#[tokio::test]
async fn a_redirected_row_of_a_held_frame_follows_its_redirect() {
	let mut held = Held::local("held-selection-redirect").await;
	held.served_without_the_lock(1).await;
	let elsewhere = SlabId::new(held.slab_id.get() + 1_000);
	let mut moved = held.rows[2];
	moved.slab_id = elsewhere;
	let map = SourceRedirects::try_build(
		&held.mgr.tier_budget,
		held.slab_id,
		elsewhere,
		1,
		[(held.rows[2], moved)].into_iter(),
	)
	.unwrap();
	assert!(
		held.mgr.redirects.install(
			held.mgr
				.redirects
				.reserve_install(&held.mgr.tier_budget, map.clone())
				.unwrap()
		)
	);
	map.publish(&held.rows[2]);
	let (row, taken) = held.row(2).await;
	let error = row.expect_err("the redirect leads to a slab with no backing");
	assert_eq!(
		Err(error.to_string()),
		text(held.afresh(held.rows[2]).await),
		"as a fresh read"
	);
	assert!(
		error.to_string().contains(&elsewhere.to_string()),
		"the redirect's slab: {error}"
	);
	assert_eq!(taken, (1, 1), "another slab's row is resolved");
	// The rows that are not redirected are served as before.
	held.served_without_the_lock(3).await;
}

/// The redirects are asked once for a row. A location of a rewritten slab is redirected to
/// the row's new place; after the redirects answered for a read, the old slab is disposed:
/// its redirects are revoked and its disposal recorded. The read goes on from the answer it
/// has and reads the row, as it did before this ADR. Asked again, the redirects would give
/// the old slab, which is `Superseded` now. Once for a holder of nothing, and once for a
/// holder of the new slab's frame whose selection the disposal ended.
#[tokio::test]
async fn a_redirect_revoked_after_it_answered_still_reads_its_answer() {
	let mut held = Held::local("held-selection-redirect-revoked").await;
	held.served_without_the_lock(1).await;
	let mgr = held.mgr.clone();
	let mut sets = [Some(FrameReuse::default()), None];
	for (case, old_slab) in [(0, 1_000), (1, 2_000)] {
		let old_slab = SlabId::new(held.slab_id.get() + old_slab);
		let mut listed = held.rows[2];
		listed.slab_id = old_slab;
		let map = SourceRedirects::try_build(
			&mgr.tier_budget,
			old_slab,
			held.slab_id,
			1,
			[(listed, held.rows[2])].into_iter(),
		)
		.unwrap();
		assert!(
			mgr.redirects.install(
				mgr.redirects
					.reserve_install(&mgr.tier_budget, map.clone())
					.unwrap()
			)
		);
		map.publish(&listed);
		assert_eq!(
			held.afresh(listed).await.unwrap(),
			held.expected[2],
			"premise: the listed location reads through its redirect"
		);

		if case == 1 {
			// The first disposal ended the held frame's selection: it stands again.
			held.resolved_again(3, "the first disposal").await;
		}
		let set = sets[case].as_mut().unwrap_or(&mut held.set);
		let reads = set.stats.reads;
		let asked = mgr.read_relocations_for_test();
		let pause = mgr.pause_read_after_relocation_once();
		let read = mgr.stored_row_reusing_frame(listed, set);
		let dispose = async {
			pause.reached.notified().await;
			mgr.redirects.remove_touching(&mgr.tier_budget, old_slab);
			mgr.record_disposal_evidence(old_slab).await;
			pause.resume.notify_one();
		};
		let (row, ()) = tokio::join!(read, dispose);
		assert_eq!(
			row.expect("the answer the redirects gave is read"),
			held.expected[2],
			"case {case}"
		);
		assert_eq!(
			mgr.read_relocations_for_test() - asked,
			1,
			"case {case}: asked once"
		);
		let set = sets[case].as_ref().unwrap_or(&held.set);
		assert_eq!(
			set.stats.reads - reads,
			1 - case as u64,
			"case {case}: a holder of nothing reads the frame, a holder of it does not"
		);
		// The disposal is what a later read finds.
		let error = held
			.afresh(listed)
			.await
			.expect_err("the old slab is gone and its redirect with it");
		assert!(
			crate::storage::manager::stale_location(&error).is_some_and(|stale| {
				stale.reason == crate::storage::manager::StaleLocationReason::Superseded
			}),
			"case {case}: {error}"
		);
	}
}

/// Validation 4: the layout the frame was resolved with names another row index for the next
/// row's location.
#[tokio::test]
async fn a_row_index_the_layout_moved_is_refused_without_a_resolution() {
	let mut held = Held::tiered("held-selection-row-index").await;
	let mut layout = TierLayout::default();
	let mut moved = held.rows[2];
	moved.record_row_index = held.rows[3].record_row_index;
	layout.redirects.insert(held.rows[2], moved);
	held.mgr.state.lock().await.install_tier_layout(
		&held.mgr.tier_budget,
		held.slab_id,
		Arc::new(layout),
	);
	held.resolved_again(0, "layout published").await;
	let (row, taken) = held.row(2).await;
	assert_eq!(taken, (0, 0), "refused where it stands");
	let error = row.expect_err("the row index moved");
	assert_eq!(
		stale_location(&error).map(|stale| stale.reason),
		Some(StaleLocationReason::RowIndexMoved)
	);
	assert_eq!(
		Err(error.to_string()),
		text(held.afresh(held.rows[2]).await)
	);
	held.served_without_the_lock(4).await;
}

/// Validation 5: a holder with a frame of one manager, used on another manager with the same
/// slab id at an equal epoch value, resolves again and reads that manager's frame.
#[tokio::test]
async fn a_frame_of_another_manager_is_not_served() {
	let mut held = Held::local("held-selection-manager-a").await;
	let (_dirs, other, _l2, slab_id, _stored, locations) =
		frames_in_one_slab("held-selection-manager-b", 1, 64).await;
	assert_eq!(slab_id, held.slab_id, "premise: the same slab id");
	// Equal epoch values: whichever manager is behind is brought level.
	loop {
		let ours = held.mgr.state.lock().await.selection_epoch();
		let theirs = other.state.lock().await.selection_epoch();
		let behind = match ours.cmp(&theirs) {
			std::cmp::Ordering::Equal => break,
			std::cmp::Ordering::Less => &held.mgr,
			std::cmp::Ordering::Greater => &other,
		};
		let mut state = behind.state.lock().await;
		let same = state.active.clone();
		let _replaced = state.replace_active(same);
	}
	// The holder's frame is resolved at the epoch value the other manager has too.
	let (row, _) = held.row(1).await;
	row.unwrap();
	held.served_without_the_lock(2).await;
	assert_eq!(
		held.mgr.state.lock().await.selection_epoch(),
		other.state.lock().await.selection_epoch(),
		"premise: equal epoch values"
	);
	assert_eq!(
		(
			locations[0][3].slab_id,
			locations[0][3].offset,
			locations[0][3].length
		),
		(
			held.rows[3].slab_id,
			held.rows[3].offset,
			held.rows[3].length
		),
		"premise: the same coordinates"
	);
	let reads = held.set.stats.reads;
	let before = takings(&other);
	other
		.stored_row_reusing_frame(locations[0][3], &mut held.set)
		.await
		.unwrap();
	let after = takings(&other);
	assert_eq!(
		(after.0 - before.0, after.1 - before.1),
		(1, 1),
		"resolved by the manager that is asked"
	);
	assert_eq!(held.set.stats.reads, reads + 1, "its own frame, read");
}

/// Validation 8: on a one-thread runtime, while the rows of one held frame are served in a
/// loop that awaits nothing else, another task gets turns.
#[tokio::test]
async fn a_served_row_gives_up_its_turn() {
	let (_dirs, mgr, _l2, _slab, _stored, locations) =
		frames_in_one_slab("held-selection-turns", 1, 1_024).await;
	let turns = Arc::new(std::sync::atomic::AtomicU64::new(0));
	let other = tokio::spawn({
		let turns = turns.clone();
		async move {
			loop {
				turns.fetch_add(1, Ordering::Relaxed);
				tokio::task::yield_now().await;
			}
		}
	});
	let mut set = FrameReuse::default();
	mgr.stored_row_reusing_frame(locations[0][0], &mut set)
		.await
		.unwrap();
	let before = (turns.load(Ordering::Relaxed), takings(&mgr));
	for location in &locations[0][1..] {
		mgr.stored_row_reusing_frame(*location, &mut set)
			.await
			.unwrap();
	}
	let after = (turns.load(Ordering::Relaxed), takings(&mgr));
	other.abort();
	eprintln!(
		"ADR0182 turns: {} rows served from one held frame, the other task got {} turns",
		locations[0].len() - 1,
		after.0 - before.0
	);
	assert_eq!(
		after.1, before.1,
		"premise: every row served without the lock"
	);
	assert!(
		after.0 - before.0 >= 4,
		"the other task got {} turns in 1,023 served rows",
		after.0 - before.0
	);
}

/// Validation 8, through the certified evidence reader's loop
/// (`stored_copies_reusing_frames`): one frame's copies, read in a loop that awaits nothing
/// but the reads, give the other task its turns, and every copy either took the state lock
/// or spent the task's budget where the lock used to spend it.
#[tokio::test]
async fn the_evidence_readers_loop_gives_up_its_turn() {
	let (_dirs, mgr, _l2, _slab, _stored, locations) =
		frames_in_one_slab("held-selection-evidence-turns", 1, 1_024).await;
	let versions: Vec<Vec<RecordLocation>> = locations[0]
		.iter()
		.map(|location| vec![*location])
		.collect();
	let turns = Arc::new(std::sync::atomic::AtomicU64::new(0));
	let other = tokio::spawn({
		let turns = turns.clone();
		async move {
			loop {
				turns.fetch_add(1, Ordering::Relaxed);
				tokio::task::yield_now().await;
			}
		}
	});
	tokio::task::yield_now().await;
	let before = (
		turns.load(Ordering::Relaxed),
		takings(&mgr),
		mgr.read_budget_spent_for_test(),
	);
	let (copies, stats) = mgr
		.stored_copies_reusing_frames(&versions, |_, _, _, row| row.num_rows())
		.await;
	let after = (
		turns.load(Ordering::Relaxed),
		takings(&mgr),
		mgr.read_budget_spent_for_test(),
	);
	other.abort();
	assert_eq!(copies.expect("every copy reads").len(), 1_024);
	eprintln!(
		"ADR0182 evidence reader: 1,024 copies of one frame, {} frame reads, the state lock {} times, budget spent {} times, the other task got {} turns",
		stats.reads,
		after.1.0 - before.1.0,
		after.2 - before.2,
		after.0 - before.0
	);
	assert_eq!((stats.reads, stats.reused), (1, 1_023));
	assert_eq!(
		after.1.0 - before.1.0,
		1,
		"the state lock once, for the frame"
	);
	assert_eq!(
		after.2 - before.2,
		1_023,
		"every other copy spent the budget"
	);
	assert!(
		after.0 - before.0 >= 4,
		"the other task got {} turns in 1,023 served copies",
		after.0 - before.0
	);
}
