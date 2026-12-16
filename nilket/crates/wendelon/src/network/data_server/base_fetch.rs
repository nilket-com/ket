//! ADR 0106 (wendelon): one page of the certified base for a recovering
//! replacement (`TABLE_BASE_FETCH`).
//!
//! The request carries the replacement's identity (token, instance, birth,
//! store), the certificate (gid, digest), a cursor and its bounds. A member
//! other than the replacement answers only when that identity is the slot's
//! CURRENT promoted replacement, the certificate is the current one, and its
//! own base is active at that gid, validated and not behind. A page is the
//! next entries in key order after the cursor, of one (tenant, table), with
//! the rows at exactly those versions (read through to this member's own
//! cold objects when needed) and the next cursor, or none at the end. The
//! receiver checks every page (`check_page`) and completeness at publication
//! (`publish_recovered`: the streamed sums equal the certificate's, counts
//! included). Nothing here writes.

use super::*;
use crate::consensus::StoreIncarnation;
use crate::consensus::decisions::instances::Birth;
use crate::storage::index::certified_base::BaseEntry;

/// Test-only: how a misbehaving source answers.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tamper {
	/// Every page carries one fabricated extra entry.
	ExtraEntry,
	/// A page with rows keeps only its first entry and claims to be the last.
	ShortRows,
	/// On every page, a live entry whose position its key does not settle names another one
	/// in its chunk (wendelon ADR 0156 Amendment 3).
	MovedPosition,
	/// It answers the first page with rows and none after it: a source lost between two.
	FirstRowsOnly,
}

/// Test-only: stores that send rows as if one more column had been added to every table,
/// an ALTER the receiver has not applied (wendelon ADR 0156 Amendment 3).
#[cfg(test)]
pub(crate) static SOURCES_AHEAD: std::sync::Mutex<std::collections::BTreeSet<std::path::PathBuf>> =
	std::sync::Mutex::new(std::collections::BTreeSet::new());

/// Test-only: one request for a page with rows, and the entries and payload bytes of its
/// answer, or none for a refusal.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RowPage {
	pub(crate) after: Option<Vec<u8>>,
	pub(crate) max_bytes: u32,
	pub(crate) answered: Option<(usize, usize)>,
}

/// Test-only: the requests for pages with rows each armed store was sent, in order.
#[cfg(test)]
pub(crate) static ROW_PAGES: std::sync::Mutex<
	std::collections::BTreeMap<std::path::PathBuf, Vec<RowPage>>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
fn record_row_page(
	dir: &std::path::Path,
	request: &BaseFetchRequest,
	result: &Result<(BaseFetchAnswer, Option<Vec<u8>>), BaseFetchRefusal>,
) {
	if !request.with_rows {
		return;
	}
	let mut recorded = ROW_PAGES.lock().unwrap();
	let Some((_, pages)) = recorded
		.iter_mut()
		.find(|(armed, _)| dir.starts_with(armed))
	else {
		return;
	};
	pages.push(RowPage {
		after: request.after.clone(),
		max_bytes: request.max_bytes,
		answered: match result {
			Ok((BaseFetchAnswer::Page { entries, .. }, payload)) => {
				Some((entries.len(), payload.as_ref().map_or(0, Vec::len)))
			}
			_ => None,
		},
	});
}

/// Test-only: stores (by data directory, unique per test cluster) that answer
/// base pages tampered.
#[cfg(test)]
pub(crate) static TAMPERED_SOURCES: std::sync::Mutex<
	std::collections::BTreeMap<std::path::PathBuf, Tamper>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Test-only: the tamper of the store at `dir`, if any.
#[cfg(test)]
fn tamper_of(dir: &std::path::Path) -> Option<Tamper> {
	TAMPERED_SOURCES
		.lock()
		.unwrap()
		.iter()
		.find(|(tampered, _)| dir.starts_with(tampered))
		.map(|(_, tamper)| *tamper)
}

/// Test-only: how many pages a tampered store has answered with its extra.
#[cfg(test)]
pub(crate) static TAMPERED_PAGES: std::sync::atomic::AtomicUsize =
	std::sync::atomic::AtomicUsize::new(0);

/// The most entries one page carries.
pub(crate) const MAX_PAGE_ROWS: u32 = 1024;
/// The bytes one page normally carries: its answer meta plus its encoded Arrow
/// payload, as sent.
pub(crate) const MAX_PAGE_BYTES: u32 = 4 << 20;
/// The largest page a request may ask for: what the frame reader admits in one
/// section (wendelon ADR 0156 Amendment 3). A row larger than the page asked for is
/// refused `RowTooLarge`, never sent over the bound, and asked again at this bound. A
/// stored row reached its replicas in one section, so it fits a page by itself.
pub(crate) const MAX_ROW_PAGE_BYTES: u32 = crate::network::core::MAX_SECTION_BYTES;
/// What the answer's meta may add beyond its rows' bytes, in the receiver's
/// check of the frame before it is read.
const META_ALLOWANCE: u32 = 1 << 20;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct BaseFetchRequest {
	pub token: u128,
	pub r_new: u32,
	pub birth: Birth,
	pub store: StoreIncarnation,
	pub gid: u64,
	pub target_digest: [u8; 32],
	/// The last base key received (56 bytes), or none for the first page.
	pub after: Option<Vec<u8>>,
	pub max_rows: u32,
	pub max_bytes: u32,
	/// Phase 1 asks for the entries only, to be checked whole against the
	/// certificate before any row is stored; phase 2 asks again with rows.
	pub with_rows: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum BaseFetchRefusal {
	/// Not the slot's current promoted replacement.
	NotAuthorized,
	/// Not the current certificate.
	WrongGeneration,
	/// This member's base is not active at that gid, validated and ahead.
	NotReady,
	/// The request does not decode or exceeds its bounds.
	Malformed,
	/// The next row alone exceeds the page's byte bound; ask again with a
	/// larger one (at most `MAX_ROW_PAGE_BYTES`).
	RowTooLarge,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum BaseFetchAnswer {
	/// Entries in key order after the cursor, all of one (tenant, table); the
	/// rows of its non-tombstone entries, in order, are the frame's Arrow
	/// payload. `next` is the cursor to ask from, none at the end.
	Page {
		entries: Vec<BaseEntry>,
		next: Option<Vec<u8>>,
	},
	Refused(BaseFetchRefusal),
}

impl WendelonDataServer {
	pub(super) async fn handle_base_fetch(
		&self,
		sender: u32,
		frame: HrftFrame,
	) -> std::io::Result<HrftFrame> {
		let (answer, rows) = match postcard::from_bytes::<BaseFetchRequest>(frame.meta.as_ref()) {
			Err(_) => (BaseFetchAnswer::Refused(BaseFetchRefusal::Malformed), None),
			Ok(request) => {
				#[cfg(test)]
				let asked = request.clone();
				let served = self.serve_base_page(sender, request).await;
				#[cfg(test)]
				record_row_page(self.slab.data_dir(), &asked, &served);
				match served {
					Ok((answer, rows)) => (answer, rows),
					Err(refusal) => (BaseFetchAnswer::Refused(refusal), None),
				}
			}
		};
		let bytes = postcard::to_stdvec(&answer).map_err(Error::other)?;
		let mut meta = self.pool.acquire();
		meta.as_mut_vec().extend_from_slice(&bytes);
		let arrow_payload = rows.map(|rows| {
			let mut buf = self.pool.acquire();
			buf.as_mut_vec().extend_from_slice(&rows);
			buf
		});
		Ok(HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: crate::consensus::decision_mode::RAFT_FRAME_VERSION_PARENT_DECISIONS,
				msg_type: MsgType::TABLE_BASE_FETCH_RESP.0,
				flags: 0,
				stream_id: frame.header.stream_id,
				meta_len: meta.len() as u32,
				arrow_len: arrow_payload.as_ref().map_or(0, |buf| buf.len() as u32),
				trailing_len: 0,
			},
			meta,
			arrow_payload,
			trailing: None,
		})
	}

	async fn serve_base_page(
		&self,
		sender: u32,
		request: BaseFetchRequest,
	) -> Result<(BaseFetchAnswer, Option<Vec<u8>>), BaseFetchRefusal> {
		use BaseFetchRefusal::*;
		if request.max_rows == 0
			|| request.max_rows > MAX_PAGE_ROWS
			|| request.max_bytes == 0
			|| request.max_bytes > MAX_ROW_PAGE_BYTES
		{
			return Err(Malformed);
		}
		let after: Option<[u8; 56]> = match &request.after {
			None => None,
			Some(after) => Some(after.as_slice().try_into().map_err(|_| Malformed)?),
		};
		let (token, r_new, birth, store) =
			(request.token, request.r_new, request.birth, request.store);
		let (authorized, current) = self
			.state_machine
			.read_state(move |state| {
				let authorized = crate::consensus::decisions::current_replacement(
					state, sender, token, r_new, birth, store,
				);
				let current = state
					.decisions
					.as_ref()
					.and_then(|decisions| decisions.generations().current.clone())
					.map(|certificate| (certificate.gid, certificate.target_digest));
				(authorized, current)
			})
			.await;
		if !authorized || sender == self.local_node.id {
			return Err(NotAuthorized);
		}
		if current != Some((request.gid, request.target_digest)) {
			return Err(WrongGeneration);
		}
		let ready = self
			.decisions
			.base_validated
			.load(std::sync::atomic::Ordering::Acquire)
			&& !self
				.decisions
				.behind_boundary
				.load(std::sync::atomic::Ordering::Acquire);
		let index = self.slab.persistent_index().ok_or(NotReady)?;
		let meta = index.base_meta().await.map_err(|_| NotReady)?;
		if !ready || meta.active_gid != request.gid {
			return Err(NotReady);
		}
		#[cfg(test)]
		if request.with_rows
			&& request.after.is_some()
			&& tamper_of(self.slab.data_dir()) == Some(Tamper::FirstRowsOnly)
		{
			return Err(NotReady);
		}
		let mut candidates = index
			.base_page(after, request.max_rows as usize + 1)
			.await
			.map_err(|_| NotReady)?;
		let more = candidates.len() > request.max_rows as usize;
		candidates.truncate(request.max_rows as usize);
		let Some(first) = candidates.first().copied() else {
			return Ok((
				BaseFetchAnswer::Page {
					entries: Vec::new(),
					next: None,
				},
				None,
			));
		};
		let (tenant, table) = (first.tenant, first.table);
		let generations = self
			.state_machine
			.read_state(move |state| {
				super::child_writes::recorded_table_generations(state, tenant, table)
			})
			.await
			.ok_or(NotReady)?;
		// Wendelon ADR 0156 Amendment 3: a page's rows travel as one batch, each padded to
		// the latest generation's columns. The receiver resolves each one's generation.
		let latest = generations.latest();
		let transport = transport_schema(latest).map_err(|_| NotReady)?;
		#[cfg(test)]
		let transport = if SOURCES_AHEAD
			.lock()
			.unwrap()
			.iter()
			.any(|ahead| self.slab.data_dir().starts_with(ahead))
		{
			let mut fields: Vec<_> = transport.fields().iter().cloned().collect();
			fields.push(Arc::new(arrow::datatypes::Field::new(
				"added_at_the_source",
				arrow::datatypes::DataType::Utf8,
				true,
			)));
			Arc::new(arrow::datatypes::Schema::new(fields))
		} else {
			transport
		};
		// The charge is what is sent: the answer's meta plus the encoded Arrow
		// payload. Rows are measured by their own encoding (a concatenated batch
		// is no larger than the sum of its rows' encodings).
		let mut entries = Vec::new();
		let mut rows = Vec::new();
		let mut row_bytes = 0_u64;
		for entry in &candidates {
			if (entry.tenant, entry.table) != (tenant, table) {
				break;
			}
			if request.with_rows && !entry.tombstone {
				let stored = self
					.slab
					.stored_rows_at_version(
						entry.tenant,
						Identity::new(entry.key_identity),
						entry.hlc,
						None,
					)
					.await
					.map_err(|_| NotReady)?;
				let (generation, row) =
					served_base_row(&generations, &stored, entry.row_digest).ok_or(NotReady)?;
				let encoded_len = |row: &RecordBatch| {
					crate::storage::multirow::encode_batch(row)
						.map(|encoded| encoded.len() as u64)
						.map_err(|_| NotReady)
				};
				let sent = padded(&row, &transport).ok_or(NotReady)?;
				let encoded = encoded_len(&sent)?;
				if row_bytes + encoded > u64::from(request.max_bytes) {
					if !entries.is_empty() {
						break;
					}
					// The columns the row lacks may alone put it over the largest page: then
					// it is sent by itself, without them.
					let own = transport_schema(generation).map_err(|_| NotReady)?;
					let alone = padded(&row, &own).ok_or(NotReady)?;
					if request.max_bytes < MAX_ROW_PAGE_BYTES
						|| encoded_len(&alone)? > u64::from(request.max_bytes)
					{
						return Err(RowTooLarge);
					}
					rows.push(alone);
					entries.push(*entry);
					break;
				}
				row_bytes += encoded;
				rows.push(sent);
			}
			entries.push(*entry);
		}
		#[allow(unused_mut)]
		let mut next = if more || entries.len() < candidates.len() {
			entries.last().map(|entry| entry.key().to_vec())
		} else {
			None
		};
		#[cfg(test)]
		if request.with_rows
			&& entries.len() > 1
			&& tamper_of(self.slab.data_dir()) == Some(Tamper::ShortRows)
		{
			// A misbehaving source: the first entry only, said to be the last.
			let kept = usize::from(!entries[0].tombstone);
			entries.truncate(1);
			rows.truncate(kept);
			next = None;
			TAMPERED_PAGES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
		}
		let payload = match rows.first() {
			None => None,
			Some(first) => {
				let batch =
					arrow::compute::concat_batches(&first.schema(), &rows).map_err(|_| NotReady)?;
				Some(crate::storage::multirow::encode_batch(&batch).map_err(|_| NotReady)?)
			}
		};
		#[cfg(test)]
		if tamper_of(self.slab.data_dir()) == Some(Tamper::ExtraEntry)
			&& let Some(last) = entries.last().copied()
		{
			// A misbehaving source: one fabricated extra entry, placed and
			// ordered so it passes the page checks.
			let mut extra = last;
			extra.key_identity = [0xFF; 32];
			extra.tombstone = true;
			extra.row_digest = [0; 32];
			extra.position = crate::consensus::decisions::delete_row_position(
				extra.tenant,
				latest,
				Identity::new(extra.key_identity),
			)
			.unwrap_or(extra.position);
			if extra.key() > last.key() {
				TAMPERED_PAGES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				entries.push(extra);
				if next.is_some() {
					next = Some(extra.key().to_vec());
				}
			}
		}
		#[cfg(test)]
		if tamper_of(self.slab.data_dir()) == Some(Tamper::MovedPosition) {
			for entry in entries
				.iter_mut()
				.filter(|entry| position_is_provisional(entry, latest))
			{
				entry.position ^= 1;
			}
		}
		let answer = BaseFetchAnswer::Page { entries, next };
		let meta = postcard::to_stdvec(&answer).map_err(|_| NotReady)?.len() as u64;
		let sent = meta + payload.as_ref().map_or(0, |payload| payload.len() as u64);
		if sent > u64::from(request.max_bytes) + u64::from(META_ALLOWANCE) {
			return Err(RowTooLarge);
		}
		Ok((answer, payload))
	}
}

/// ADR 0106 (wendelon): the most bytes the receiver reads for an answer to
/// `request`, checked from the frame header before its body is read.
pub(crate) fn answer_bound(request: &BaseFetchRequest) -> u64 {
	u64::from(request.max_bytes) + u64::from(META_ALLOWANCE)
}

/// Why a received page is not kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PageRefusal {
	OutOfOrder,
	OverBound,
	MixedTables,
	RowsMismatch(String),
	PositionMismatch,
	/// An empty page that is not the end.
	EmptyNotEnd,
}

/// The schema a page's rows travel in (wendelon ADR 0156 Amendment 3): `descriptor`'s
/// columns in order, with their types, all nullable and without field metadata. A row of an
/// older generation fits it with NULL in the columns it lacks; a later column's NOT NULL or
/// its default, even one that does not parse, takes no part.
fn transport_schema(
	descriptor: &TableSchemaDescriptor,
) -> Result<arrow::datatypes::SchemaRef, String> {
	let schema = descriptor
		.arrow_schema()
		.map_err(|error| error.to_string())?;
	Ok(Arc::new(arrow::datatypes::Schema::new(
		schema
			.fields()
			.iter()
			.map(|field| {
				arrow::datatypes::Field::new(field.name(), field.data_type().clone(), true)
			})
			.collect::<Vec<_>>(),
	)))
}

/// `row` in `schema`, NULL in the columns after its own. `None` unless its columns are
/// `schema`'s first ones, in order and of the same types.
fn padded(row: &RecordBatch, schema: &arrow::datatypes::SchemaRef) -> Option<RecordBatch> {
	let own = row.schema();
	let (first, added) = schema.fields().split_at_checked(own.fields().len())?;
	let continued = own
		.fields()
		.iter()
		.zip(first)
		.all(|(own, field)| own.name() == field.name() && own.data_type() == field.data_type());
	if !continued {
		return None;
	}
	let mut columns = row.columns().to_vec();
	columns.extend(
		added
			.iter()
			.map(|field| arrow::array::new_null_array(field.data_type(), row.num_rows())),
	);
	RecordBatch::try_new(schema.clone(), columns).ok()
}

/// Wendelon ADR 0156 Amendment 3: whether `entry`'s position does not follow from its key,
/// as for a live row of a table placed by a column. An entries-only page cannot settle it;
/// it is recomputed once the row is here.
pub(crate) fn position_is_provisional(entry: &BaseEntry, latest: &TableSchemaDescriptor) -> bool {
	!entry.tombstone
		&& crate::consensus::decisions::delete_row_position(
			entry.tenant,
			latest,
			Identity::new(entry.key_identity),
		)
		.is_none()
}

/// The live rows of a checked page that were written at one generation.
#[derive(Debug, PartialEq)]
pub(crate) struct CheckedRows<'a> {
	pub(crate) descriptor: &'a TableSchemaDescriptor,
	/// The rows in `descriptor`'s own schema.
	pub(crate) rows: RecordBatch,
	/// Row for row.
	pub(crate) entries: Vec<BaseEntry>,
}

/// The receiver's check of one page against its request, before any of it is
/// stored: keys ascend strictly after the cursor; the page is within its row
/// bound and of one (tenant, table); the rows are exactly the non-tombstone
/// entries' (identity and content digest); every position is the one the
/// row's identity places it at. Completeness and the chunk sums are checked at
/// publication.
///
/// Wendelon ADR 0156 Amendment 3: each live row is resolved by its certified digest among
/// the table's retained `generations`, and the answer is the rows by generation. A position
/// that follows from the key is checked in every page; every live row's is recomputed from
/// the row itself. One defect refuses the whole page.
pub(crate) fn check_page<'a>(
	request: &BaseFetchRequest,
	entries: &[BaseEntry],
	next: &Option<Vec<u8>>,
	rows: Option<&RecordBatch>,
	generations: &'a super::child_writes::SchemaGenerations,
) -> Result<Vec<CheckedRows<'a>>, PageRefusal> {
	let latest = generations.latest();
	if entries.len() > request.max_rows as usize {
		return Err(PageRefusal::OverBound);
	}
	if entries.is_empty() {
		return if next.is_none() && rows.is_none() {
			Ok(Vec::new())
		} else {
			Err(PageRefusal::EmptyNotEnd)
		};
	}
	let mut previous: Option<[u8; 56]> = match &request.after {
		None => None,
		Some(after) => Some(
			after
				.as_slice()
				.try_into()
				.map_err(|_| PageRefusal::OutOfOrder)?,
		),
	};
	let (tenant, table) = (entries[0].tenant, entries[0].table);
	for entry in entries {
		if (entry.tenant, entry.table) != (tenant, table) || table != latest.table_object_id {
			return Err(PageRefusal::MixedTables);
		}
		let key = entry.key();
		if previous.is_some_and(|previous| key <= previous) {
			return Err(PageRefusal::OutOfOrder);
		}
		previous = Some(key);
		let placed = crate::consensus::decisions::delete_row_position(
			tenant,
			latest,
			Identity::new(entry.key_identity),
		);
		if placed != Some(entry.position) && !position_is_provisional(entry, latest) {
			return Err(PageRefusal::PositionMismatch);
		}
	}
	if let Some(next) = next
		&& Some(next.as_slice()) != previous.as_ref().map(|key| key.as_slice())
	{
		return Err(PageRefusal::OutOfOrder);
	}
	let refuse = |why: &str| Err(PageRefusal::RowsMismatch(why.into()));
	if !request.with_rows {
		return if rows.is_none() {
			Ok(Vec::new())
		} else {
			refuse("rows in an entries-only page")
		};
	}
	for entry in entries.iter().filter(|entry| entry.tombstone) {
		let version = crate::storage::index::parent_intents::OwnedVersion {
			table,
			key_identity: entry.key_identity,
			hlc: entry.hlc,
			row_digest: entry.row_digest,
		};
		if !generations.is_tombstone(&version) {
			return refuse("a tombstone's digest is no retained generation's");
		}
	}
	let wanted: Vec<&BaseEntry> = entries.iter().filter(|entry| !entry.tombstone).collect();
	let Some(rows) = rows else {
		return if wanted.is_empty() {
			Ok(Vec::new())
		} else {
			refuse("no rows for a page of live entries")
		};
	};
	if wanted.is_empty() || rows.num_rows() != wanted.len() {
		return Err(PageRefusal::RowsMismatch(format!(
			"a payload of {} rows for {} entries",
			rows.num_rows(),
			wanted.len()
		)));
	}
	let travels_as = |descriptor: &TableSchemaDescriptor| {
		transport_schema(descriptor).is_ok_and(|schema| schema == rows.schema())
	};
	let padded_to_latest = travels_as(latest);
	if !padded_to_latest && entries.len() != 1 {
		return refuse("the rows are not in the latest generation's transport schema");
	}
	// Row i must be entry i: the rows are paired with their entries by position, and each
	// entry's HLC is assigned to its own row at ingestion. A permutation is refused here,
	// before anything is stored.
	let mut by_generation = std::collections::BTreeMap::new();
	for (at, entry) in (0_u32..).zip(wanted) {
		let Some(resolved) = generations.resolve(&rows.slice(at as usize, 1), entry.row_digest)
		else {
			return refuse("a row is not its entry's content at any retained generation");
		};
		// A page's only entry may travel without the columns its row lacks.
		if !padded_to_latest && !travels_as(resolved.descriptor()) {
			return refuse("a lone row is not in its own generation's transport schema");
		}
		let group = by_generation
			.entry(resolved.generation())
			.or_insert_with(|| (resolved, Vec::new(), Vec::new()));
		group.1.push(at);
		group.2.push(*entry);
	}
	by_generation
		.into_values()
		.map(|(resolved, indices, entries)| checked_rows(resolved, rows, indices, entries))
		.collect()
}

/// The page's rows at `indices`, each resolved at one generation, as that generation stores
/// them: their identities, digests and positions are their `entries`'.
fn checked_rows<'a>(
	resolved: super::child_writes::ResolvedGeneration<'a>,
	rows: &RecordBatch,
	indices: Vec<u32>,
	entries: Vec<BaseEntry>,
) -> Result<CheckedRows<'a>, PageRefusal> {
	let descriptor = resolved.descriptor();
	let mismatch = PageRefusal::RowsMismatch;
	let taken = arrow::compute::take_record_batch(rows, &arrow::array::UInt32Array::from(indices))
		.map_err(|error| mismatch(error.to_string()))?;
	// A value in a column this generation lacks ends here: it is neither checked nor stored.
	let rows = resolved.project(&taken).map_err(mismatch)?;
	let hlc = entries[0].hlc;
	let mut meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
	meta.tenant_id = entries[0].tenant;
	meta.table_object_id = descriptor.table_object_id;
	meta.schema_generation = descriptor.schema_generation;
	meta.client_hlc = hlc;
	meta.row_count = crate::schema::table::encode_table_write_row_count(rows.num_rows())
		.map_err(|error| mismatch(error.to_string()))?;
	// Wendelon ADR 0119 D3: an append-only table's rows are paired with their
	// verified entries' identities; their payload digests are checked below.
	let identities: Vec<Identity> = entries
		.iter()
		.map(|entry| Identity::new(entry.key_identity))
		.collect();
	let keys = if matches!(
		descriptor.row_identity_policy,
		crate::schema::RowIdentityPolicy::AppendOnly
	) {
		super::child_writes::RowKeys::Identities(&identities)
	} else {
		super::child_writes::RowKeys::Values
	};
	let placed = super::child_writes::placed_versions_keyed(&meta, &rows, descriptor, hlc, keys)
		.map_err(|error| mismatch(format!("{error:?}")))?;
	for ((version, position), entry) in placed.iter().zip(&entries) {
		if (version.key_identity, version.row_digest) != (entry.key_identity, entry.row_digest) {
			return Err(mismatch(
				"a row is not its entry's identity and content, in order".into(),
			));
		}
		if *position != entry.position {
			return Err(PageRefusal::PositionMismatch);
		}
	}
	Ok(CheckedRows {
		descriptor,
		rows,
		entries,
	})
}

/// Wendelon ADR 0156 D1: the row a base page serves for one entry, in the schema of the
/// generation it was written at, with that generation's descriptor: every stored copy
/// verifies at that one generation by the entry's digest. A copy that differs, in any
/// position, or no copy at all is not served.
pub(super) fn served_base_row<'a>(
	generations: &'a super::child_writes::SchemaGenerations,
	stored: &[RecordBatch],
	committed: [u8; 32],
) -> Option<(&'a TableSchemaDescriptor, RecordBatch)> {
	let resolved = generations.resolve_copies(stored, committed)?;
	let row = resolved.project(stored.first()?).ok()?;
	Some((resolved.descriptor(), row))
}

#[cfg(test)]
#[path = "base_fetch/mixed_page/tests.rs"]
mod mixed_page_tests;

#[cfg(test)]
mod tests {
	//! ADR 0106 (wendelon) control 3: what a received base page must be before
	//! any of it is stored. A page that is not is refused whole.

	use super::*;
	use arrow::array::{Int64Array, StringArray};

	fn descriptor() -> TableSchemaDescriptor {
		crate::consensus::decisions::tests::fixture_table()
	}

	fn rows(ids: &[i64]) -> RecordBatch {
		let descriptor = descriptor();
		RecordBatch::try_new(
			Arc::new(descriptor.arrow_schema().unwrap()),
			vec![
				Arc::new(Int64Array::from(ids.to_vec())),
				Arc::new(StringArray::from(
					ids.iter().map(|id| format!("v{id}")).collect::<Vec<_>>(),
				)),
			],
		)
		.unwrap()
	}

	fn retained() -> super::super::child_writes::SchemaGenerations {
		super::super::child_writes::SchemaGenerations::single(descriptor())
	}

	/// `batch` as a source sends it.
	fn sent(batch: RecordBatch) -> RecordBatch {
		padded(&batch, &transport_schema(&descriptor()).unwrap()).unwrap()
	}

	/// Whether the receiver keeps a page, or why not.
	fn kept(
		request: &BaseFetchRequest,
		entries: &[BaseEntry],
		next: &Option<Vec<u8>>,
		rows: Option<&RecordBatch>,
		generations: &super::super::child_writes::SchemaGenerations,
	) -> Result<(), PageRefusal> {
		check_page(request, entries, next, rows, generations).map(drop)
	}

	const HLC: crate::schema::HybridTimestamp = crate::schema::HybridTimestamp {
		physical_ms: 1_800_000_000_000,
		logical: 1,
		node_id: 1,
	};

	/// The entries a correct source sends for `batch`, in key order, with the
	/// rows reordered to match.
	fn page(ids: &[i64]) -> (Vec<BaseEntry>, RecordBatch) {
		let descriptor = descriptor();
		let tenant = TenantId::ZERO;
		let mut entries: Vec<(BaseEntry, i64)> = ids
			.iter()
			.map(|id| {
				let one = rows(&[*id]);
				let mut meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
				meta.tenant_id = tenant;
				meta.table_object_id = descriptor.table_object_id;
				meta.schema_generation = descriptor.schema_generation;
				meta.client_hlc = HLC;
				meta.row_count = crate::schema::table::encode_table_write_row_count(1).unwrap();
				let version =
					super::super::child_writes::child_manifest(&meta, &one, &descriptor, HLC)
						.unwrap()[0];
				let position = crate::consensus::decisions::delete_row_position(
					tenant,
					&descriptor,
					Identity::new(version.key_identity),
				)
				.unwrap();
				(
					BaseEntry {
						tenant,
						table: descriptor.table_object_id,
						key_identity: version.key_identity,
						hlc: HLC,
						row_digest: version.row_digest,
						tombstone: false,
						position,
					},
					*id,
				)
			})
			.collect();
		entries.sort_by_key(|(entry, _)| entry.key());
		let ordered: Vec<i64> = entries.iter().map(|(_, id)| *id).collect();
		(
			entries.into_iter().map(|(entry, _)| entry).collect(),
			sent(rows(&ordered)),
		)
	}

	fn request(after: Option<Vec<u8>>, max_rows: u32) -> BaseFetchRequest {
		BaseFetchRequest {
			token: 1,
			r_new: 2,
			birth: [3; 16],
			store: StoreIncarnation::from_raw(4),
			gid: 5,
			target_digest: [6; 32],
			after,
			max_rows,
			max_bytes: MAX_PAGE_BYTES,
			with_rows: true,
		}
	}

	#[test]
	fn a_checked_page_is_kept_and_every_defect_refuses_it_whole() {
		let generations = retained();
		let (entries, batch) = page(&[1, 2, 3]);
		let last = Some(entries[2].key().to_vec());
		assert_eq!(
			kept(
				&request(None, 1024),
				&entries,
				&None,
				Some(&batch),
				&generations
			),
			Ok(())
		);
		assert_eq!(
			kept(
				&request(None, 1024),
				&entries,
				&last,
				Some(&batch),
				&generations
			),
			Ok(()),
			"a page that continues names its last key"
		);
		// Over its row bound.
		assert_eq!(
			kept(
				&request(None, 2),
				&entries,
				&None,
				Some(&batch),
				&generations
			),
			Err(PageRefusal::OverBound)
		);
		// Not after the cursor, or not ascending.
		assert_eq!(
			kept(
				&request(Some(entries[1].key().to_vec()), 1024),
				&entries,
				&None,
				Some(&batch),
				&generations
			),
			Err(PageRefusal::OutOfOrder)
		);
		let mut swapped = entries.clone();
		swapped.swap(0, 1);
		assert_eq!(
			kept(
				&request(None, 1024),
				&swapped,
				&None,
				Some(&batch),
				&generations
			),
			Err(PageRefusal::OutOfOrder)
		);
		// A continuation cursor that is not the page's last key.
		assert_eq!(
			kept(
				&request(None, 1024),
				&entries,
				&Some(entries[0].key().to_vec()),
				Some(&batch),
				&generations
			),
			Err(PageRefusal::OutOfOrder)
		);
		// Another table in the page.
		let mut mixed = entries.clone();
		mixed[2].table = crate::schema::TableObjectId::DEFAULT_KV;
		assert_eq!(
			kept(
				&request(None, 1024),
				&mixed,
				&None,
				Some(&batch),
				&generations
			),
			Err(PageRefusal::MixedTables)
		);
		// A position the identity does not place.
		let mut placed = entries.clone();
		placed[1].position ^= 1;
		assert_eq!(
			kept(
				&request(None, 1024),
				&placed,
				&None,
				Some(&batch),
				&generations
			),
			Err(PageRefusal::PositionMismatch)
		);
		// A missing row, an extra row, or a row whose content differs.
		let (_, short) = page(&[1, 2]);
		assert!(matches!(
			kept(
				&request(None, 1024),
				&entries,
				&None,
				Some(&short),
				&generations
			),
			Err(PageRefusal::RowsMismatch(_))
		));
		let (_, long) = page(&[1, 2, 3, 4]);
		assert!(matches!(
			kept(
				&request(None, 1024),
				&entries,
				&None,
				Some(&long),
				&generations
			),
			Err(PageRefusal::RowsMismatch(_))
		));
		let mut digest = entries.clone();
		digest[0].row_digest[0] ^= 0xFF;
		assert!(matches!(
			kept(
				&request(None, 1024),
				&digest,
				&None,
				Some(&batch),
				&generations
			),
			Err(PageRefusal::RowsMismatch(_))
		));
		// An empty page is only the end, never a continuation or with rows.
		assert_eq!(
			kept(&request(None, 1024), &[], &None, None, &generations),
			Ok(())
		);
		assert_eq!(
			kept(&request(None, 1024), &[], &last, None, &generations),
			Err(PageRefusal::EmptyNotEnd)
		);
		// A tombstone carries no row.
		let mut tombstoned = entries.clone();
		tombstoned[1].tombstone = true;
		assert!(matches!(
			kept(
				&request(None, 1024),
				&tombstoned,
				&None,
				Some(&batch),
				&generations
			),
			Err(PageRefusal::RowsMismatch(_))
		));
	}

	/// R2: rows are paired with entries by position. Two entries at different
	/// HLCs with their rows swapped are refused, so no row is stored under the
	/// other's version.
	#[test]
	fn a_page_whose_rows_are_not_in_entry_order_is_refused() {
		let generations = retained();
		let (mut entries, _) = page(&[1, 2]);
		entries[1].hlc = crate::schema::HybridTimestamp { logical: 2, ..HLC };
		// The rows in entry order are kept; reversed, refused.
		let ids: Vec<i64> = [1_i64, 2]
			.into_iter()
			.filter(|id| page(&[*id]).0[0].key_identity == entries[0].key_identity)
			.chain(
				[1_i64, 2]
					.into_iter()
					.filter(|id| page(&[*id]).0[0].key_identity == entries[1].key_identity),
			)
			.collect();
		let ordered = sent(rows(&ids));
		let swapped = sent(rows(&[ids[1], ids[0]]));
		assert_eq!(
			kept(
				&request(None, 1024),
				&entries,
				&None,
				Some(&ordered),
				&generations
			),
			Ok(())
		);
		assert!(matches!(
			kept(
				&request(None, 1024),
				&entries,
				&None,
				Some(&swapped),
				&generations
			),
			Err(PageRefusal::RowsMismatch(_))
		));
		// An entries-only page carries no rows.
		let entries_only = BaseFetchRequest {
			with_rows: false,
			..request(None, 1024)
		};
		assert_eq!(
			kept(&entries_only, &entries, &None, None, &generations),
			Ok(())
		);
		assert!(matches!(
			kept(&entries_only, &entries, &None, Some(&ordered), &generations),
			Err(PageRefusal::RowsMismatch(_))
		));
	}
}
