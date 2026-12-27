//! Wendelon ADR 0181: a table query whose proved rows moved proves them again and answers.
//!
//! A table query proves its rows and then reads them again to execute. A row is handed on at
//! the place its listing gave. When cleanup rewrites the row and the old slab is disposed of
//! before the execution reads it, that place no longer reads. The row is stored here, proved,
//! and nothing is wrong with it.
//!
//! - The execution takes the row and the unanswered rows of its slab, lists their versions
//!   once more and reads their copies through the proof's own reads ([`ProofReads`]): every
//!   copy against the digest the first proof checked, each frame once, each read under the
//!   execution's clocks.
//! - The second proof must find what the first found: a live row, at the same generation and
//!   locality. A tombstone, no copy, or a copy that does not match refuses the statement. A
//!   proved row is never dropped and never answered from other bytes.
//! - One version is listed again at most [`LISTINGS_AGAIN`] times by one execution, the
//!   second listing the reads make of their own accord counted. Then the statement gets the
//!   Transient refusal. So there is no loop, however often the store moves a row.
//! - No repair: a row that is not stored here with its content when the execution comes to
//!   it refuses. A new statement's proof repairs.

use super::proof_reads::ProofReads;
use super::*;
use crate::network::data_server::proved_rows::{LISTINGS_AGAIN, MovedRows};

pub(in crate::network::data_server) use super::proof_reads::listed_location_left;

/// What the projected read of a scan's row gave, as the scan takes it. For a proved scan
/// (`proved`) a place the proof listed that has left is "not served here", as a layout the
/// projected path does not read is: the row goes to the whole-frame read, the one place that
/// proves again. Every other answer, and every answer of a base scan, is what it was.
pub(in crate::network::data_server) fn projected_or_unserved<T>(
	read: std::io::Result<Option<T>>,
	proved: bool,
) -> std::io::Result<Option<T>> {
	match read {
		Err(error) if proved && listed_location_left(&error) => Ok(None),
		read => read,
	}
}

/// Proves `moved`'s rows again where they are stored now. Gives the row whose place left,
/// then the others, each at its new place.
pub(in crate::network::data_server) async fn prove_again(
	slab: &SlabManager,
	tails: &QueryTails,
	yield_every: usize,
	clocks: &mut QueryClocks,
	moved: MovedRows<'_>,
) -> Result<(ProvedRow, Vec<ProvedRow>), ReadRefusal> {
	let MovedRows { rows, proved } = moved;
	let (tenant, generations) = proved.proof_context();
	if rows.iter().any(|row| row.listings_left() == 0) {
		return Err(ReadRefusal::Transient(format!(
			"a proved row's place left again after {LISTINGS_AGAIN} listings of its version"
		)));
	}
	let winners: Vec<(Identity, Winner)> = rows
		.iter()
		.map(|row| {
			let (key, hlc, row_digest) = row.version();
			#[cfg(test)]
			let row_digest = slab.second_proof_digest_for_test(row_digest);
			let winner = Winner {
				hlc,
				row_digest,
				child: None,
				conflict: false,
			};
			(key, winner)
		})
		.collect();
	#[cfg(test)]
	slab.second_proof_digests_taken_for_test();
	// A range holds a key once (`ProvedRows::new`), so a key names one of these rows.
	let positions: HashMap<Identity, usize> = winners
		.iter()
		.enumerate()
		.map(|(at, (key, _))| (*key, at))
		.collect();
	// What the reads prove: a version whose copies all have its digest, once. A version with
	// no copy, or with a copy of other bytes, is given nothing.
	let mut found = vec![None; rows.len()];
	let mut reads = ProofReads::new(
		slab,
		tenant,
		generations,
		&winners,
		tails,
		yield_every,
		|key, _: &Winner, locality, location, resolved_at| {
			if let Some(at) = positions.get(&key) {
				found[*at] = Some((locality, location, resolved_at));
			}
		},
	)
	.under(clocks);
	for (at, row) in rows.iter().enumerate() {
		// This listing is one; the reads' own second listing would be another.
		if row.listings_left() < 2 {
			reads.no_second_listing(at as u32);
		}
	}
	let all: Vec<u32> = (0..rows.len() as u32).collect();
	reads.list_and_read(&all).await?;
	let mut listings = vec![1u8; rows.len()];
	let again = std::mem::take(&mut reads.left);
	if !again.is_empty() {
		for at in &again {
			listings[*at as usize] = 2;
		}
		// A place that leaves once more here is the read's error: the Transient refusal.
		reads.list_and_read(&again).await?;
	}
	#[cfg(test)]
	slab.note_second_proof_for_test(reads.observed().frames);
	drop(reads);
	let mut proved_again = Vec::with_capacity(rows.len());
	for ((row, found), listings) in rows.iter().zip(found).zip(listings) {
		// No repair here: a new statement's proof repairs.
		let Some((locality, location, resolved_at)) = found else {
			return Err(ReadRefusal::Transient(
				"a proved row is not stored here with its content now".into(),
			));
		};
		proved_again.push(row.proved_again(locality, location, resolved_at, listings)?);
	}
	let first = proved_again.remove(0);
	Ok((first, proved_again))
}

impl ReadRefusal {
	/// This refusal as a proved scan's execution ends with it: the statement's own end as
	/// its status, a Transient refusal as the error the stream answers BACKPRESSURED
	/// (`Interrupted`, as a read authority lost in the middle of a statement), and any
	/// other as an execution failure.
	pub(in crate::network::data_server) fn in_execution(self) -> Result<Error, ReadStatus> {
		let failure =
			|kind, why: &str| Ok(Error::new(kind, format!("ParentDecisions read: {why}")));
		match self {
			Self::Status(status) => Err(status),
			Self::Transient(why) => failure(ErrorKind::Interrupted, &why),
			Self::Final(why) => failure(ErrorKind::Unsupported, &why),
			Self::Budget => failure(ErrorKind::Unsupported, "a second proof has no budget"),
		}
	}
}

#[cfg(test)]
#[path = "proved_again/tests.rs"]
mod tests;
