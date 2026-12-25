//! Wendelon ADR 0174: the proof's work list, its entry and its pieces.

use super::*;

fn location(slab: u64, offset: u64, row: u32) -> RecordLocation {
	RecordLocation {
		slab_id: SlabId::new(slab),
		offset,
		length: 64,
		hlc: HybridTimestamp {
			physical_ms: 11,
			logical: 12,
			node_id: 13,
		},
		record_row_index: RecordRowIndex::new(row),
		is_tombstone: false,
		placement: PlacementSemantics::RawLocality,
		partition: None,
	}
}

/// The entry's size is a decision: the proof holds one per stored copy until its piece is
/// read. A location is 64 bytes; the winner's position and the listing's count share 8.
#[test]
fn a_copy_to_read_is_72_bytes() {
	assert_eq!(std::mem::size_of::<RecordLocation>(), 64);
	assert_eq!(std::mem::size_of::<CopyToRead>(), 72);
}

/// The pieces are planned from the count: each is allocated once at its size, holds whole
/// spans in ascending order, and takes every copy of its spans.
#[test]
fn pieces_are_allocated_once_at_their_counted_size_in_read_order() {
	const SPAN: u64 = 1 << PIECE_SPAN_SHIFT;
	// Three spans of slab 1 and two of slab 2; the second span alone is larger than a piece.
	let spans: [(u64, u64, usize); 5] = [
		(1, 0, PIECE_COPIES / 2),
		(1, SPAN, PIECE_COPIES + 7),
		(1, 5 * SPAN, PIECE_COPIES / 2),
		(2, 0, PIECE_COPIES / 2 + 1),
		(2, 9 * SPAN, 3),
	];
	let listed: Vec<Vec<RecordLocation>> = spans
		.iter()
		.flat_map(|(slab, start, copies)| {
			(0..*copies)
				.map(move |at| vec![location(*slab, start + (at as u64 % 512) * 64, at as u32)])
		})
		.collect();
	let mut counts = SpanCounts::default();
	for locations in &listed {
		counts.count(locations);
	}
	let mut pieces = Pieces::new(counts.plan());
	// Added in another order than the read order.
	for (winner, locations) in listed.iter().enumerate().rev() {
		pieces.add(winner as u32, locations);
	}
	let pieces: Vec<Vec<CopyToRead>> = pieces.into_pieces().map(|piece| piece.copies).collect();
	let sizes: Vec<usize> = pieces.iter().map(Vec::len).collect();
	assert_eq!(
		sizes,
		[
			PIECE_COPIES / 2,
			PIECE_COPIES + 7,
			PIECE_COPIES / 2,
			PIECE_COPIES / 2 + 1 + 3
		],
		"a span is never split, and a piece is closed when the next span would overfill it"
	);
	for piece in &pieces {
		assert_eq!(piece.capacity(), piece.len(), "allocated once, at its size");
	}
	let spans_of = |piece: &Vec<CopyToRead>| {
		let mut spans: Vec<_> = piece.iter().map(|copy| span_of(&copy.location)).collect();
		spans.sort();
		(spans[0], spans[spans.len() - 1])
	};
	for pair in pieces.windows(2) {
		assert!(
			spans_of(&pair[0]).1 < spans_of(&pair[1]).0,
			"every copy of a piece is read before any copy of the next"
		);
	}
	assert_eq!(sizes.iter().sum::<usize>(), listed.len());
}

/// A listing made after the count can hold a copy the count did not see: it goes to the
/// piece its span belongs to, and that piece grows.
#[test]
fn a_copy_listed_after_the_count_joins_the_piece_of_its_span() {
	let mut counts = SpanCounts::default();
	counts.count(&[location(1, 0, 0), location(3, 0, 0)]);
	let mut pieces = Pieces::new(counts.plan());
	pieces.add(0, &[location(1, 0, 0)]);
	pieces.add(1, &[location(2, 4096, 7)]);
	pieces.add(2, &[location(3, 0, 0)]);
	let pieces: Vec<Vec<CopyToRead>> = pieces.into_pieces().map(|piece| piece.copies).collect();
	assert_eq!(pieces.len(), 1, "two copies make one piece");
	assert_eq!(pieces[0].len(), 3);
}

/// No table at all: one empty piece, nothing to read.
#[test]
fn no_copies_make_one_empty_piece() {
	let pieces: Vec<Vec<CopyToRead>> = Pieces::new(SpanCounts::default().plan())
		.into_pieces()
		.map(|piece| piece.copies)
		.collect();
	assert_eq!(pieces.len(), 1);
	assert!(pieces[0].is_empty());
}

/// The proof gives the runtime its turn after each frame, and inside one frame after every
/// `every` copies: a frame of many rows does not hold a thread until its last row.
#[test]
fn a_turn_is_due_after_each_frame_and_inside_a_frame_of_many_rows() {
	let mut turns = Turns::new(4);
	// One frame of ten rows, then the next frame.
	let copies = (0..10)
		.map(|row| location(1, 4096, row))
		.chain([location(1, 8192, 0)]);
	let due: Vec<bool> = copies.map(|copy| turns.due(&copy)).collect();
	assert_eq!(
		due,
		[
			false, false, false, true, false, false, false, true, false, false, true
		],
		"after the fourth and the eighth row of the frame, and at the next frame"
	);
	// A turn inside a frame starts the count again, and so does the next frame.
	let mut turns = Turns::new(4);
	let due: Vec<bool> = [(1, 0), (1, 0), (2, 0), (2, 0), (2, 0), (2, 0), (2, 0)]
		.iter()
		.map(|(slab, offset)| turns.due(&location(*slab, *offset, 0)))
		.collect();
	assert_eq!(due, [false, false, true, false, false, false, true]);
}

/// The proof gives the runtime its turn after every `every` winners it lists. The count goes
/// on from one listing loop to the next, and is apart from the count of copies read.
#[test]
fn a_turn_is_due_after_every_so_many_winners_listed() {
	let mut turns = Turns::new(4);
	let due: Vec<bool> = (0..10).map(|_| turns.listed()).collect();
	assert_eq!(
		due,
		[
			false, false, false, true, false, false, false, true, false, false
		],
		"after the fourth and the eighth winner"
	);
	// Three copies read in between do not count as listings.
	for row in 0..3 {
		assert!(!turns.due(&location(1, 4096, row)));
	}
	assert_eq!(
		[turns.listed(), turns.listed(), turns.listed()],
		[false, true, false],
		"the ninth and tenth were counted: the twelfth is due"
	);
}
