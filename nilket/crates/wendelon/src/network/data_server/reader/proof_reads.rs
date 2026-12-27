//! Wendelon ADR 0174: a table query's proof reads each stored frame once.
//!
//! The proof checks every stored copy of every winner against the winner's
//! committed digest. Read winner by winner, each copy costs a read and a decode
//! of its whole frame. Here the copies of all winners are read in frame order
//! through one [`FrameReuse`], so a frame is read and decoded once for all the
//! rows the statement takes from it.
//!
//! - Every copy is still resolved, pinned and verified against its own target;
//!   only the read and the decode are shared.
//! - A version's verdict is made at its last copy. Between its first and its
//!   last copy only the generation it resolved at is kept.
//! - The copies are held in pieces, in read order, and a piece is freed when it
//!   has been read, while the caller's proved rows grow.
//! - A copy whose listed location no longer reads is listed and read once more
//!   ([`listed_location_left`]); what a second failure gives is what a failure
//!   gave before.
//! - A slab that answered "not found" is not asked again in the same pass: its
//!   other copies are listed again unread, so what a missing slab or object
//!   costs does not grow with the rows it held.
//! - The runtime gets its turn after each frame, inside a frame of many rows,
//!   and while the winners are listed ([`Turns`]).
//!
//! Wendelon ADR 0181: the execution proves rows again through the same reads
//! (`proved_again`), with its clocks around each of them.

use super::*;
use crate::storage::manager::{FrameReuse, StaleLocationReason, stale_location};
use std::collections::{BTreeMap, HashMap, HashSet};

/// One stored copy still to read: its location, its winner's position among
/// the statement's winners, and how many copies its listing held.
#[derive(Clone, Copy)]
pub(super) struct CopyToRead {
	location: RecordLocation,
	winner: u32,
	copies: u32,
}

/// The copies a piece is planned to hold. A piece can hold more: the copies
/// that share one [`PIECE_SPAN_SHIFT`] span of a slab are never split.
const PIECE_COPIES: usize = 8_192;

/// Copies whose offsets share these high bits of one slab are counted together
/// when the pieces are planned.
const PIECE_SPAN_SHIFT: u32 = 20;

fn span_of(location: &RecordLocation) -> (SlabId, u64) {
	(location.slab_id, location.offset >> PIECE_SPAN_SHIFT)
}

/// When the proof gives the runtime its turn: after each frame, inside one
/// frame after every `every` copies, and after every `every` winners listed, so
/// that neither a frame of many rows nor the listing of many winners holds a
/// thread. `every` is the executor's own number for the same purpose (the
/// statement's `max_locations`).
pub(super) struct Turns {
	every: usize,
	frame: Option<(SlabId, u64)>,
	since: usize,
	listed: usize,
}

impl Turns {
	pub(super) fn new(every: usize) -> Self {
		Self {
			every: every.max(1),
			frame: None,
			since: 0,
			listed: 0,
		}
	}

	/// Whether a turn is due now that one more winner has been listed. A
	/// listing reads nothing and waits for nothing: without a turn, a statement
	/// of many winners would see neither a cancel nor its deadline for as long
	/// as all its listings take.
	pub(super) fn listed(&mut self) -> bool {
		self.listed += 1;
		let due = self.listed >= self.every;
		if due {
			self.listed = 0;
		}
		due
	}

	/// Whether a turn is due before the copy at `location` is read.
	pub(super) fn due(&mut self, location: &RecordLocation) -> bool {
		let frame = (location.slab_id, location.offset);
		let next_frame = self.frame.is_some_and(|held| held != frame);
		self.frame = Some(frame);
		self.since += 1;
		let due = next_frame || self.since >= self.every;
		if due {
			self.since = 0;
		}
		due
	}
}

/// What one version's listing makes of it.
pub(super) enum Listed {
	/// No location, or locations that prove nothing.
	Unproved,
	/// A typed tombstone: proved by its locations, reads nothing.
	Tombstone(RecordLocation),
	/// A row: proved only by its stored copies.
	Row(Vec<RecordLocation>),
}

/// The listing of one winner, as the per-winner proof made it.
pub(super) fn list_winner(
	slab: &SlabManager,
	tenant: TenantId,
	generations: &SchemaGenerations,
	key: Identity,
	winner: &Winner,
) -> Result<Listed, ReadRefusal> {
	let locations = slab
		.version_locations(tenant, key, winner.hlc)
		.map_err(|error| ReadRefusal::Transient(error.to_string()))?;
	let Some(first) = locations.first().copied() else {
		return Ok(Listed::Unproved);
	};
	Ok(
		match version_kind(
			generations,
			key,
			winner.hlc,
			winner.row_digest,
			locations.iter().map(|location| location.is_tombstone),
		) {
			VersionKind::Tombstone => Listed::Tombstone(first),
			VersionKind::Unproved => Listed::Unproved,
			VersionKind::Row => Listed::Row(locations),
		},
	)
}

/// Where the pieces begin: planned from a count of the copies by span, so that
/// each piece is allocated once, at its size.
pub(super) struct PiecePlan {
	/// The first span of each piece but the first, ascending.
	starts: Vec<(SlabId, u64)>,
	/// The copies counted for each piece.
	counted: Vec<usize>,
}

/// The count a [`PiecePlan`] is made from.
#[derive(Default)]
pub(super) struct SpanCounts(BTreeMap<(SlabId, u64), usize>);

impl SpanCounts {
	pub(super) fn count(&mut self, locations: &[RecordLocation]) {
		for location in locations {
			*self.0.entry(span_of(location)).or_default() += 1;
		}
	}

	pub(super) fn plan(self) -> PiecePlan {
		let (mut starts, mut counted) = (Vec::new(), vec![0usize]);
		for (span, copies) in self.0 {
			let last = counted.last_mut().expect("one piece at least");
			if *last != 0 && *last + copies > PIECE_COPIES {
				starts.push(span);
				counted.push(copies);
			} else {
				*last += copies;
			}
		}
		PiecePlan { starts, counted }
	}
}

/// One piece of the work list: copies that are read before any copy of the
/// next piece. It is freed when it has been read.
pub(super) struct Piece {
	copies: Vec<CopyToRead>,
	/// Test seam: one count for every piece of a work list that is still held.
	#[cfg(test)]
	held: std::sync::Arc<()>,
}

/// The copies to read, in pieces in read order.
pub(super) struct Pieces {
	plan: PiecePlan,
	pieces: Vec<Piece>,
}

impl Pieces {
	pub(super) fn new(plan: PiecePlan) -> Self {
		#[cfg(test)]
		let held = std::sync::Arc::new(());
		let pieces = plan
			.counted
			.iter()
			.map(|copies| Piece {
				copies: Vec::with_capacity(*copies),
				#[cfg(test)]
				held: held.clone(),
			})
			.collect();
		Self { plan, pieces }
	}

	/// Adds one version's listed copies. A listing made after the count may
	/// differ from it: a piece then grows, and nothing else changes.
	pub(super) fn add(&mut self, winner: u32, locations: &[RecordLocation]) {
		let copies = locations.len() as u32;
		for location in locations {
			let piece = self
				.plan
				.starts
				.partition_point(|start| *start <= span_of(location));
			self.pieces[piece].copies.push(CopyToRead {
				location: *location,
				winner,
				copies,
			});
		}
	}

	/// The pieces, first to last. Each is the caller's to drop when it is read.
	pub(super) fn into_pieces(self) -> impl Iterator<Item = Piece> {
		self.pieces.into_iter()
	}
}

/// What a test sees of one statement's proof.
#[cfg(test)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ProofObserved {
	/// The frames read.
	pub(crate) frames: u64,
	/// The times the runtime got its turn between and inside the frames read.
	pub(crate) turns: u64,
	/// The times the runtime got its turn while winners were listed.
	pub(crate) listing_turns: u64,
	/// The copies that were listed again without a read, because their slab had
	/// answered "not found" in the same pass.
	pub(crate) unread: u64,
	/// For each piece of the work list, in read order: the pieces still held
	/// when its read began, itself included.
	pub(crate) pieces_held: Vec<usize>,
	/// The versions that were listed a second time.
	pub(crate) listed_again: usize,
}

/// Whether a read's error says that the location, as it was listed, no longer
/// reads: the version moved, or its slab is being collected or is gone. The
/// index is moved before a slab may be collected, so one more listing finds the
/// version where it is now. Every other error (a fence, a conflict, an I/O
/// error) is what it was before: the listing would refuse or fail the same way.
pub(in crate::network::data_server) fn listed_location_left(error: &std::io::Error) -> bool {
	error.kind() == std::io::ErrorKind::NotFound
		|| matches!(
			stale_location(error).map(|stale| stale.reason),
			Some(
				StaleLocationReason::Superseded
					| StaleLocationReason::OutsideGeneration
					| StaleLocationReason::RowIndexMoved
			)
		)
}

/// A version with several copies, between its first and its last.
struct Between {
	/// The generation its first copy resolved at.
	generation: u64,
	/// Its copies still to read.
	left: u32,
}

/// One statement's proof reads.
pub(super) struct ProofReads<'a, Each> {
	pub(super) slab: &'a SlabManager,
	pub(super) tenant: TenantId,
	pub(super) generations: &'a SchemaGenerations,
	pub(super) winners: &'a [(Identity, Winner)],
	pub(super) tails: &'a QueryTails,
	pub(super) each: Each,
	frames: FrameReuse,
	between: HashMap<u32, Between>,
	/// Winners of several copies whose verdict in this pass is already made
	/// (not proved, or to be listed again): their later copies are not read.
	settled: HashSet<u32>,
	/// Winners that were listed a second time: once per statement.
	listed_again: HashSet<u32>,
	/// Slabs that answered "not found" in this pass. A slab or an object that is
	/// gone is gone for every row it held, so its other copies are not read in
	/// this pass: asking for each would cost a request a row.
	gone: HashSet<SlabId>,
	/// Winners whose listed location no longer read, to be listed again.
	pub(super) left: Vec<u32>,
	/// Winners not proved stored here with their content.
	pub(super) unproved: Vec<u32>,
	turns: Turns,
	/// Wendelon ADR 0181: the clocks of an execution that proves moved rows again. Each read
	/// is then bounded by them, as the execution's own frame reads are. A statement's first
	/// proof has none: it runs under the statement's deadline and cancellation alone.
	clocks: Option<&'a mut QueryClocks>,
	#[cfg(test)]
	observed: ProofObserved,
	/// Test seam: lives as long as this state, the frame set included.
	#[cfg(test)]
	_alive: Box<dyn Send + 'a>,
}

impl<'a, Each> ProofReads<'a, Each>
where
	Each: FnMut(Identity, &Winner, Locality, RecordLocation, Option<usize>) + Send,
{
	pub(super) fn new(
		slab: &'a SlabManager,
		tenant: TenantId,
		generations: &'a SchemaGenerations,
		winners: &'a [(Identity, Winner)],
		tails: &'a QueryTails,
		yield_every: usize,
		each: Each,
	) -> Self {
		Self {
			slab,
			tenant,
			generations,
			winners,
			tails,
			each,
			frames: FrameReuse::default(),
			between: HashMap::new(),
			settled: HashSet::new(),
			listed_again: HashSet::new(),
			gone: HashSet::new(),
			left: Vec::new(),
			unproved: Vec::new(),
			turns: Turns::new(yield_every),
			clocks: None,
			#[cfg(test)]
			observed: ProofObserved::default(),
			#[cfg(test)]
			_alive: slab.proof_alive_for_test(),
		}
	}

	/// Wendelon ADR 0181: these reads, each bounded by an execution's clocks.
	pub(super) fn under(mut self, clocks: &'a mut QueryClocks) -> Self {
		self.clocks = Some(clocks);
		self
	}

	/// Wendelon ADR 0181: `winner` is not listed a second time by these reads. Its listed
	/// location failing to read is then the read's error at once.
	pub(super) fn no_second_listing(&mut self, winner: u32) {
		self.listed_again.insert(winner);
	}

	/// What a test sees of this proof.
	#[cfg(test)]
	pub(super) fn observed(&self) -> ProofObserved {
		ProofObserved {
			frames: self.frames.stats.reads,
			listed_again: self.listed_again.len(),
			..self.observed.clone()
		}
	}

	/// Gives a typed tombstone to the caller: it reads nothing.
	pub(super) fn tombstone(&mut self, winner: u32, first: RecordLocation) {
		let (key, selected) = &self.winners[winner as usize];
		(self.each)(*key, selected, Locality::from(*key), first, None);
	}

	/// Gives the runtime its turn when the listing of one more winner makes it
	/// due.
	async fn listed(&mut self) {
		if self.turns.listed() {
			#[cfg(test)]
			{
				self.observed.listing_turns += 1;
			}
			tokio::task::yield_now().await;
		}
	}

	/// Lists every winner twice: once to count its copies, so that each piece of
	/// the work list is allocated once and freed when it has been read, and once
	/// to fill the pieces. A typed tombstone is given to the caller here, and a
	/// winner whose listing proves nothing is kept for the repair.
	pub(super) async fn list_into_pieces(&mut self) -> Result<Pieces, ReadRefusal> {
		let winners = self.winners;
		let mut counts = SpanCounts::default();
		for (key, winner) in winners {
			if let Listed::Row(locations) =
				list_winner(self.slab, self.tenant, self.generations, *key, winner)?
			{
				counts.count(&locations);
			}
			self.listed().await;
		}
		let mut pieces = Pieces::new(counts.plan());
		for (position, (key, winner)) in winners.iter().enumerate() {
			let position = position as u32;
			match list_winner(self.slab, self.tenant, self.generations, *key, winner)? {
				Listed::Unproved => self.unproved.push(position),
				Listed::Tombstone(first) => self.tombstone(position, first),
				Listed::Row(locations) => pieces.add(position, &locations),
			}
			self.listed().await;
		}
		Ok(pieces)
	}

	/// Lists these winners and reads their copies in frame order. A pass of its
	/// own: no copy of an earlier pass is mixed into a version's verdict, and a
	/// slab that answered "not found" before is asked again.
	pub(super) async fn list_and_read(&mut self, winners: &[u32]) -> Result<(), ReadRefusal> {
		let mut copies = Vec::new();
		for winner in winners {
			let (key, selected) = &self.winners[*winner as usize];
			match list_winner(self.slab, self.tenant, self.generations, *key, selected)? {
				Listed::Unproved => self.unproved.push(*winner),
				Listed::Tombstone(first) => self.tombstone(*winner, first),
				Listed::Row(locations) => {
					let listed = locations.len() as u32;
					copies.extend(locations.into_iter().map(|location| CopyToRead {
						location,
						winner: *winner,
						copies: listed,
					}));
				}
			}
			self.listed().await;
		}
		self.settled.clear();
		self.gone.clear();
		self.read(copies).await
	}

	/// Reads one piece of the work list, and frees it.
	pub(super) async fn read_piece(&mut self, piece: Piece) -> Result<(), ReadRefusal> {
		#[cfg(test)]
		self.observed
			.pieces_held
			.push(std::sync::Arc::strong_count(&piece.held));
		self.read(piece.copies).await
	}

	/// Reads these copies in frame order and makes each version's verdict at its
	/// last copy.
	async fn read(&mut self, mut copies: Vec<CopyToRead>) -> Result<(), ReadRefusal> {
		copies.sort_unstable_by_key(|copy| {
			(
				copy.location.slab_id,
				copy.location.offset,
				copy.location.record_row_index.get(),
				copy.winner,
			)
		});
		for copy in copies {
			if copy.copies > 1 && self.settled.contains(&copy.winner) {
				continue;
			}
			// A copy in a slab that answered "not found" in this pass is not read. Its
			// version is listed once more, as the copy that was read is. A version that
			// was listed again before is read: its failure is the statement's refusal.
			if self.gone.contains(&copy.location.slab_id) && self.listed_again.insert(copy.winner) {
				#[cfg(test)]
				{
					self.observed.unread += 1;
				}
				self.settle(&copy);
				self.left.push(copy.winner);
				continue;
			}
			if self.turns.due(&copy.location) {
				#[cfg(test)]
				{
					self.observed.turns += 1;
				}
				tokio::task::yield_now().await;
			}
			let read = self.slab.stored_row_reusing_frame_in_query(
				copy.location,
				&mut self.frames,
				self.tails,
			);
			let read = match self.clocks.as_deref_mut() {
				None => read.await,
				Some(clocks) => clocks.bound(read).await.map_err(ReadRefusal::Status)?,
			};
			let row = match read {
				Ok(row) => row,
				Err(error)
					if listed_location_left(&error) && self.listed_again.insert(copy.winner) =>
				{
					if error.kind() == std::io::ErrorKind::NotFound {
						self.gone.insert(copy.location.slab_id);
					}
					self.settle(&copy);
					self.left.push(copy.winner);
					continue;
				}
				Err(error) => return Err(ReadRefusal::Transient(error.to_string())),
			};
			self.check(&copy, &row)?;
		}
		Ok(())
	}

	/// Ends a version's part in this pass: what its earlier copies gave is
	/// dropped, and its later copies are not read.
	fn settle(&mut self, copy: &CopyToRead) {
		if copy.copies > 1 {
			self.between.remove(&copy.winner);
			self.settled.insert(copy.winner);
		}
	}

	/// One copy against its winner's committed digest: at the generation the
	/// version's first copy resolved at, every other copy equal at that one, as
	/// `SchemaGenerations::resolve_copies` checks a version's copies together.
	fn check(&mut self, copy: &CopyToRead, row: &RecordBatch) -> Result<(), ReadRefusal> {
		let (key, selected) = &self.winners[copy.winner as usize];
		let resolved = match self.between.get(&copy.winner) {
			None => self.generations.resolve(row, selected.row_digest),
			Some(between) => {
				self.generations
					.resolve_at(between.generation, row, selected.row_digest)
			}
		};
		let Some(resolved) = resolved else {
			self.settle(copy);
			self.unproved.push(copy.winner);
			return Ok(());
		};
		let left = match self.between.get_mut(&copy.winner) {
			Some(between) => {
				between.left -= 1;
				between.left
			}
			None => copy.copies - 1,
		};
		if left != 0 {
			self.between.entry(copy.winner).or_insert(Between {
				generation: resolved.generation(),
				left,
			});
			return Ok(());
		}
		// The last copy: the version is proved. Its locality is derived from
		// these bytes, which every copy was shown to equal.
		self.between.remove(&copy.winner);
		let generation = resolved.generation();
		let locality = version_locality(self.tenant, resolved, *key, selected.hlc, row)?;
		let resolved_at = self.generations.position(generation).ok_or_else(|| {
			ReadRefusal::Final(format!("generation {generation} is not retained"))
		})?;
		(self.each)(*key, selected, locality, copy.location, Some(resolved_at));
		Ok(())
	}
}

#[cfg(test)]
#[path = "proof_reads/tests.rs"]
mod tests;
