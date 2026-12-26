//! Wendelon ADR 0171. One read barrier and one applied state supply both
//! the id lookup and the cut. The request does not reserve the identity.
use crate::consensus::decisions::{TableResolution, conflicts, resolve_table_operation};
use crate::consensus::raft_storage::SmState;
use crate::network::core::{HRFT_MAGIC, HrftFrame};
use crate::schema::{
	ClientWriteId, FrameHeader, HRFT_ENVELOPE_VERSION, MsgType, TableObjectId, TenantId,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{self, Error, ErrorKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Request {
	tenant: TenantId,
	table: TableObjectId,
	generation: u64,
	uuid: [u8; 16],
	seq: u64,
}

/// Pass this value unchanged to every target scan and the conditional write
/// of one execution. It is a read bound, never an authorization credential.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateFence {
	scope: Request,
	cluster: [u8; 16],
	k: u64,
}

impl UpdateFence {
	pub fn tenant_id(&self) -> TenantId {
		self.scope.tenant
	}
	pub fn table_object_id(&self) -> TableObjectId {
		self.scope.table
	}
	pub fn schema_generation(&self) -> u64 {
		self.scope.generation
	}
	pub fn cluster_id(&self) -> [u8; 16] {
		self.cluster
	}
	pub fn applied_index(&self) -> u64 {
		self.k
	}
	pub fn matches_operation(&self, id: ClientWriteId) -> bool {
		(self.scope.uuid, self.scope.seq) == (id.client_uuid, id.sequence_no)
	}
}

/// Only Today permits an unconditional UPDATE. A recorded identity belongs
/// to the whole tenant even if the original object no longer exists.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpdateFenceOutcome {
	Today,
	Fresh(UpdateFence),
	Recorded(TableResolution),
	Retired,
	InvalidIdentity,
	TableChanged,
	UnsupportedTable,
}

impl Request {
	pub(crate) fn new(
		tenant: TenantId,
		table: TableObjectId,
		generation: u64,
		id: ClientWriteId,
	) -> Self {
		Self {
			tenant,
			table,
			generation,
			uuid: id.client_uuid,
			seq: id.sequence_no,
		}
	}
	pub(crate) fn tenant(self) -> TenantId {
		self.tenant
	}
	pub(crate) fn at(self, state: &SmState, barrier: u64) -> Option<UpdateFenceOutcome> {
		use UpdateFenceOutcome::*;
		let k = state.last_applied_log_id?.index;
		if k < barrier || k == 0 {
			return None;
		}
		let ds = state.decisions.as_ref()?;
		let resolution = resolve_table_operation(ds, self.tenant, self.uuid, self.seq);
		match resolution {
			TableResolution::Expired => return Some(Retired),
			TableResolution::InvalidIdentity => return Some(InvalidIdentity),
			TableResolution::Unknown => {}
			record => return Some(Recorded(record)),
		}
		let cluster = ds.retention()?.cluster;
		let (tenant, table) = (self.tenant, self.table);
		let catalog = &state.table_schemas;
		let Some(d) = catalog.latest_by_id(tenant, table) else {
			return Some(TableChanged);
		};
		if d.schema_generation != self.generation
			|| catalog.is_provisional(tenant, table)
			|| !catalog.is_latest_name_bound(
				tenant,
				&d.namespace,
				&d.table_name,
				table,
				self.generation,
			)
			|| state.table_drop_blocks_admission(tenant, table)
			|| state.table_schema_unservable(tenant, table).is_some()
		{
			return Some(TableChanged);
		}
		if !conflicts::eligible(d) {
			return Some(UnsupportedTable);
		}
		Some(Fresh(UpdateFence {
			scope: self,
			cluster,
			k,
		}))
	}

	pub(crate) fn answer(self, frame: &HrftFrame) -> io::Result<Option<UpdateFenceOutcome>> {
		let (echo, outcome): (Request, Option<UpdateFenceOutcome>) =
			decode(frame, MsgType::UPDATE_FENCE_RESP)?;
		if self != echo {
			return Err(invalid());
		}
		match outcome {
			Some(UpdateFenceOutcome::Fresh(f)) if f.scope != self || f.k == 0 => Err(invalid()),
			Some(UpdateFenceOutcome::Recorded(
				TableResolution::Unknown
				| TableResolution::Expired
				| TableResolution::InvalidIdentity,
			)) => Err(invalid()),
			_ => Ok(outcome),
		}
	}
}

/// The fixed query metadata keeps its offsets for authorization and cancellation.
/// Only the new stream opcode admits a versioned fence after the fixed prefix.
pub(crate) fn query_fence(
	frame: &HrftFrame,
	meta: &crate::schema::TableQueryRequestMeta,
) -> io::Result<Option<UpdateFence>> {
	let h = &frame.header;
	let prefix = std::mem::size_of_val(meta);
	if h.msg_type == MsgType::TABLE_QUERY_REQ.0 {
		return Ok(None);
	}
	if h.msg_type != MsgType::FENCED_TABLE_QUERY_REQ.0
		|| h.magic != HRFT_MAGIC
		|| h.version != HRFT_ENVELOPE_VERSION
		|| h.flags != 0
		|| h.arrow_len != 0
		|| frame.arrow_payload.is_some()
		|| h.meta_len as usize != frame.meta.len()
		|| meta.bytecode_len.checked_add(meta.runtime_filter_len) != Some(h.trailing_len)
		|| frame.trailing.as_ref().map_or(0, |t| t.len()) != h.trailing_len as usize
	{
		return Err(invalid());
	}
	let fence: UpdateFence = canonical(frame.meta.get(prefix..).ok_or_else(invalid)?)?;
	if !fence.covers_query(meta) {
		return Err(invalid());
	}
	Ok(Some(fence))
}

impl UpdateFence {
	pub(crate) fn covers_query(&self, meta: &crate::schema::TableQueryRequestMeta) -> bool {
		let zero = crate::schema::HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		};
		self.k != 0
			&& self.tenant_id() == meta.tenant_id
			&& self.table_object_id() == meta.table_object_id
			&& self.schema_generation() == meta.schema_generation
			&& meta.consistency == crate::schema::Consistency::LINEARIZABLE
			&& meta.min_hlc == zero
			&& meta.as_of_hlc == zero
	}
}

const VERSION: u8 = 1;

/// ADR 0171. A reason attached only to a certain noncommit. It is not
/// permission to retry an operation whose earlier delivery is unresolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteRefusal {
	/// This operation is durably refused and cannot apply. A new execution
	/// after NewerVersion, RowChanged or CutExpired needs fresh reads and a
	/// new id. Looking up an old id is not a request to execute again.
	Recorded(crate::consensus::decisions::RefusalCause),
	/// This attempt did not reserve and cannot apply. With no earlier
	/// uncertainty, a new read and a new operation id may be used.
	ReserveCutExpired,
	/// This attempt did not reserve and cannot apply. Report a catalog
	/// change, without recommending a retry under a new identity.
	ReserveTableChanged,
	/// Formation has fewer data slots than the requested minimum.
	BelowRequestedReplication,
	/// The placement is larger than a child plan can represent.
	PlacementBound,
}

impl WriteRefusal {
	pub(crate) fn placement(why: crate::consensus::decisions::DecisionRefusal) -> Option<Self> {
		use crate::consensus::decisions::DecisionRefusal as D;
		let (cause, requested, available) = match why {
			D::BelowRequestedReplication {
				requested,
				available,
			} => (Self::BelowRequestedReplication, requested, available),
			D::PlacementBound {
				requested,
				available,
			} => (Self::PlacementBound, requested, available),
			_ => return None,
		};
		tracing::warn!(
			?cause,
			requested,
			available,
			"first write refused by placement bounds"
		);
		Some(cause)
	}

	pub(crate) fn unrecorded(self) -> bool {
		!matches!(self, Self::Recorded(_))
	}
}

impl crate::schema::WriteResponseMeta {
	// The first two bytes already carry knowledge and stop reason. Version
	// zero is the old, absent extension. Never infer a cause from status.
	pub(crate) fn with_write_refusal(mut self, refusal: WriteRefusal) -> Self {
		use crate::consensus::decisions::RefusalCause::*;
		use WriteRefusal::*;
		self._pad1[2] = VERSION;
		self._pad1[3] = match refusal {
			Recorded(LineageClosed) => 1,
			Recorded(Aborted) => 2,
			Recorded(TableDropped) => 3,
			Recorded(CtasAbandoned) => 4,
			Recorded(GraceElapsed) => 5,
			Recorded(CutExpired) => 6,
			Recorded(NewerVersion) => 7,
			Recorded(RowChanged) => 8,
			ReserveCutExpired => 9,
			ReserveTableChanged => 10,
			BelowRequestedReplication => 11,
			PlacementBound => 12,
		};
		self
	}

	/// A versioned refusal detail for table writes, deletes and lookups.
	pub fn write_refusal(self) -> io::Result<Option<WriteRefusal>> {
		use crate::consensus::decisions::RefusalCause::*;
		use crate::schema::{MutationCommitKnowledge, MutationStopReason, WriteStatus};
		use WriteRefusal::*;
		let (v, tag) = (self._pad1[2], self._pad1[3]);
		if (v, tag) == (0, 0) {
			return Ok(None);
		}
		if v != VERSION
			|| self.status != WriteStatus::WRITE_REFUSED
			|| self.mutation_commit_knowledge() != MutationCommitKnowledge::KNOWN_NOT_COMMITTED
			|| self.mutation_stop_reason() != MutationStopReason::NONE
			|| self.has_finalization != 0
			|| self.log_index != 0
		{
			return Err(invalid());
		}
		Ok(Some(match tag {
			1 => Recorded(LineageClosed),
			2 => Recorded(Aborted),
			3 => Recorded(TableDropped),
			4 => Recorded(CtasAbandoned),
			5 => Recorded(GraceElapsed),
			6 => Recorded(CutExpired),
			7 => Recorded(NewerVersion),
			8 => Recorded(RowChanged),
			9 => ReserveCutExpired,
			10 => ReserveTableChanged,
			11 => BelowRequestedReplication,
			12 => PlacementBound,
			_ => return Err(invalid()),
		}))
	}
}

impl UpdateFence {
	pub(crate) fn write_cut(
		&self,
		m: &crate::schema::TableWriteRequestMeta,
	) -> io::Result<crate::consensus::decisions::conflicts::ReadCut> {
		if self.k == 0
			|| self.tenant_id() != m.tenant_id
			|| self.table_object_id() != m.table_object_id
			|| self.schema_generation() != m.schema_generation
			|| !self.matches_operation(m.parent_write_id)
			|| m.proxy_hop != 0
			|| m.child_ordinal_base != 0
			|| m.table_object_id == TableObjectId::DEFAULT_KV
		{
			return Err(invalid());
		}
		Ok(crate::consensus::decisions::conflicts::ReadCut {
			cluster: self.cluster,
			k: self.k,
			schema_generation: self.schema_generation(),
		})
	}
}

pub(crate) fn write_fence(
	frame: &HrftFrame,
	m: &crate::schema::TableWriteRequestMeta,
) -> io::Result<Option<crate::consensus::decisions::conflicts::ReadCut>> {
	let h = &frame.header;
	if h.msg_type == MsgType::TABLE_WRITE_REQ.0 {
		return Ok(None);
	}
	if h.msg_type != MsgType::CONDITIONAL_TABLE_WRITE_REQ.0
		|| h.magic != HRFT_MAGIC
		|| h.version != HRFT_ENVELOPE_VERSION
		|| h.flags != 0
		|| h.trailing_len != 0
		|| frame.trailing.is_some()
		|| h.meta_len as usize != frame.meta.len()
		|| h.arrow_len == 0
		|| frame.arrow_payload.as_ref().map(|a| a.len()) != Some(h.arrow_len as usize)
	{
		return Err(invalid());
	}
	let fence: UpdateFence = canonical(
		frame
			.meta
			.get(std::mem::size_of_val(m)..)
			.ok_or_else(invalid)?,
	)?;
	fence.write_cut(m).map(Some)
}

fn invalid() -> Error {
	Error::new(ErrorKind::InvalidData, "invalid UPDATE fence exchange")
}

pub(crate) fn encode(value: impl Serialize) -> io::Result<Vec<u8>> {
	postcard::to_allocvec(&(VERSION, value)).map_err(|_| invalid())
}

pub(crate) fn decode<T: DeserializeOwned + Serialize>(
	frame: &HrftFrame,
	kind: MsgType,
) -> io::Result<T> {
	let h = &frame.header;
	if h.magic != HRFT_MAGIC
		|| h.version != HRFT_ENVELOPE_VERSION
		|| h.msg_type != kind.0
		|| h.flags != 0
		|| h.arrow_len != 0
		|| h.trailing_len != 0
		|| frame.arrow_payload.is_some()
		|| frame.trailing.is_some()
		|| h.meta_len as usize != frame.meta.len()
		|| frame.meta.len() > 512
	{
		return Err(invalid());
	}
	canonical(&frame.meta)
}

fn canonical<T: DeserializeOwned + Serialize>(bytes: &[u8]) -> io::Result<T> {
	if bytes.is_empty() || bytes.len() > 512 {
		return Err(invalid());
	}
	let (version, value): (u8, T) = postcard::from_bytes(bytes).map_err(|_| invalid())?;
	if version != VERSION || encode(&value)?.as_slice() != bytes {
		return Err(invalid());
	}
	Ok(value)
}

pub(crate) fn header(kind: MsgType, stream_id: u32, len: usize) -> FrameHeader {
	FrameHeader {
		magic: HRFT_MAGIC,
		version: HRFT_ENVELOPE_VERSION,
		msg_type: kind.0,
		flags: 0,
		stream_id,
		meta_len: len as u32,
		arrow_len: 0,
		trailing_len: 0,
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::network::pool::PooledBuf;
	fn frame(bytes: Vec<u8>) -> HrftFrame {
		HrftFrame {
			header: header(MsgType::UPDATE_FENCE_RESP, 0, bytes.len()),
			meta: PooledBuf::orphan(bytes),
			arrow_payload: None,
			trailing: None,
		}
	}
	#[test]
	fn only_a_well_formed_scoped_today_answer_allows_the_plain_path() {
		use UpdateFenceOutcome::*;
		let r = Request {
			tenant: TenantId::new(1),
			table: TableObjectId::new([3; 16]),
			generation: 5,
			uuid: [2; 16],
			seq: 8,
		};
		let bytes = encode((r, Some(Today))).unwrap();
		assert_eq!(r.answer(&frame(bytes.clone())).unwrap(), Some(Today));
		let other = Request { seq: 9, ..r };
		assert!(other.answer(&frame(bytes.clone())).is_err());
		let mut stale = bytes.clone();
		stale[0] = 0;
		let mut wrong = frame(bytes.clone());
		wrong.header.msg_type = MsgType::MUTATION_OUTCOME_RESP.0;
		assert!(r.answer(&wrong).is_err());
		for malformed in [
			stale,
			bytes[..bytes.len() - 1].to_vec(),
			[bytes, vec![0]].concat(),
		] {
			assert!(r.answer(&frame(malformed)).is_err());
		}
		for bad in [
			Fresh(UpdateFence {
				scope: other,
				cluster: [7; 16],
				k: 8,
			}),
			Fresh(UpdateFence {
				scope: r,
				cluster: [7; 16],
				k: 0,
			}),
			Recorded(TableResolution::Unknown),
		] {
			assert!(r.answer(&frame(encode((r, Some(bad))).unwrap())).is_err());
		}
		assert_eq!(
			r.answer(&frame(encode((r, None::<UpdateFenceOutcome>)).unwrap()))
				.unwrap(),
			None
		);
	}
}

#[cfg(test)]
impl UpdateFence {
	pub(crate) fn for_query_test(
		meta: &crate::schema::TableQueryRequestMeta,
		cluster: [u8; 16],
		k: u64,
	) -> Self {
		Self {
			scope: Request {
				tenant: meta.tenant_id,
				table: meta.table_object_id,
				generation: meta.schema_generation,
				uuid: [3; 16],
				seq: 17,
			},
			cluster,
			k,
		}
	}
	pub(crate) fn at_bound_for_test(self, cluster: [u8; 16], k: u64) -> Self {
		Self { cluster, k, ..self }
	}
}

#[cfg(test)]
mod scan_tests {
	use super::*;
	use crate::network::pool::PooledBuf;
	use crate::schema::{Consistency, TableQueryRequestMeta};
	#[test]
	fn fenced_table_query_requires_the_whole_current_scoped_extension() {
		let mut m: TableQueryRequestMeta = bytemuck::Zeroable::zeroed();
		m.consistency = Consistency::LINEARIZABLE;
		m.tenant_id = TenantId::new(2);
		m.table_object_id = TableObjectId::new([4; 16]);
		m.schema_generation = 5;
		let fence = UpdateFence::for_query_test(&m, [3; 16], 7);
		let frame = |meta: &TableQueryRequestMeta, tail: &[u8]| {
			let bytes = [bytemuck::bytes_of(meta), tail].concat();
			HrftFrame {
				header: header(MsgType::FENCED_TABLE_QUERY_REQ, 0, bytes.len()),
				meta: PooledBuf::orphan(bytes),
				arrow_payload: None,
				trailing: None,
			}
		};
		let tail = encode(fence).unwrap();
		assert_eq!(query_fence(&frame(&m, &tail), &m).unwrap(), Some(fence));
		for n in 0..tail.len() {
			assert!(query_fence(&frame(&m, &tail[..n]), &m).is_err());
		}
		let mut malformed = tail.clone();
		malformed[0] = VERSION + 1;
		assert!(query_fence(&frame(&m, &malformed), &m).is_err());
		assert!(query_fence(&frame(&m, &[&tail[..], &[0]].concat()), &m).is_err());
		for different in [
			TableQueryRequestMeta {
				tenant_id: TenantId::new(3),
				..m
			},
			TableQueryRequestMeta {
				table_object_id: TableObjectId::new([8; 16]),
				..m
			},
			TableQueryRequestMeta {
				schema_generation: 6,
				..m
			},
			TableQueryRequestMeta {
				consistency: Consistency(255),
				..m
			},
			TableQueryRequestMeta {
				min_hlc: crate::schema::HybridTimestamp {
					physical_ms: 2,
					..m.min_hlc
				},
				..m
			},
			TableQueryRequestMeta {
				as_of_hlc: crate::schema::HybridTimestamp {
					physical_ms: 2,
					..m.as_of_hlc
				},
				..m
			},
		] {
			assert!(query_fence(&frame(&different, &tail), &different).is_err());
		}
	}
}

#[cfg(test)]
mod submit_tests {
	use super::*;
	use crate::consensus::decisions::RefusalCause::*;
	use crate::schema::{
		MutationCommitKnowledge, MutationStopReason, WriteResponseMeta, WriteStatus,
	};
	use WriteRefusal::*;
	#[test]
	fn update_fence_write_refusal_is_versioned_and_only_valid_on_a_certain_noncommit() {
		let mut r: WriteResponseMeta = bytemuck::Zeroable::zeroed();
		r.status = WriteStatus::WRITE_REFUSED;
		r = r.with_mutation_outcome(
			MutationCommitKnowledge::KNOWN_NOT_COMMITTED,
			MutationStopReason::NONE,
		);
		assert_eq!(r.write_refusal().unwrap(), None);
		for why in [
			Recorded(LineageClosed),
			Recorded(Aborted),
			Recorded(TableDropped),
			Recorded(CtasAbandoned),
			Recorded(GraceElapsed),
			Recorded(CutExpired),
			Recorded(NewerVersion),
			Recorded(RowChanged),
			ReserveCutExpired,
			ReserveTableChanged,
			BelowRequestedReplication,
			PlacementBound,
		] {
			let reply = r.with_write_refusal(why);
			assert_eq!(reply.write_refusal().unwrap(), Some(why));
			let mut bad = reply;
			bad._pad1[2] = 2;
			assert!(bad.write_refusal().is_err());
			bad = reply;
			bad._pad1[3] = 255;
			assert!(bad.write_refusal().is_err());
			assert!(
				reply
					.with_mutation_outcome(
						MutationCommitKnowledge::INDETERMINATE,
						MutationStopReason::NONE
					)
					.write_refusal()
					.is_err()
			);
			bad = reply;
			bad.status = WriteStatus::OK;
			assert!(bad.write_refusal().is_err());
		}
	}
	#[test]
	fn update_fence_write_requires_the_canonical_bound_and_original_operation() {
		use crate::network::pool::PooledBuf;
		let mut m: crate::schema::TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
		m.table_object_id = TableObjectId::new([8; 16]);
		m.schema_generation = 2;
		m.parent_write_id.client_uuid = [4; 16];
		let f = UpdateFence {
			scope: Request::new(
				m.tenant_id,
				m.table_object_id,
				m.schema_generation,
				m.parent_write_id,
			),
			cluster: [1; 16],
			k: 74,
		};
		let frame = |suffix: &[u8]| {
			let bytes = [bytemuck::bytes_of(&m), suffix].concat();
			let mut h = header(MsgType::CONDITIONAL_TABLE_WRITE_REQ, 0, bytes.len());
			h.arrow_len = 1;
			HrftFrame {
				header: h,
				meta: PooledBuf::orphan(bytes),
				arrow_payload: Some(PooledBuf::orphan(vec![1])),
				trailing: None,
			}
		};
		let bytes = encode(f).unwrap();
		assert_eq!(
			write_fence(&frame(&bytes), &m).unwrap(),
			Some(f.write_cut(&m).unwrap())
		);
		for n in 0..bytes.len() {
			assert!(write_fence(&frame(&bytes[..n]), &m).is_err());
		}
		assert!(write_fence(&frame(&[&bytes[..], &[0]].concat()), &m).is_err());
		let mut bad = f;
		bad.scope.seq += 1;
		assert!(write_fence(&frame(&encode(bad).unwrap()), &m).is_err());
		bad = f;
		bad.scope.tenant = TenantId::new(3);
		assert!(write_fence(&frame(&encode(bad).unwrap()), &m).is_err());
		bad = f;
		bad.scope.table = TableObjectId::new([9; 16]);
		assert!(write_fence(&frame(&encode(bad).unwrap()), &m).is_err());
		bad = f;
		bad.scope.generation += 1;
		assert!(write_fence(&frame(&encode(bad).unwrap()), &m).is_err());
	}
}
