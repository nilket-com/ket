//! ADR 0173. Placement is an applied fact. Routing views never decide a child plan.
use super::*;
use crate::consensus::TenantLifecycleState;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementRecord {
	pub(super) version: u64,
	pub(super) placement: BTreeSet<(u32, bool)>,
	pub(super) shape_tag: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacementShape {
	FullCopy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnknownPlacementShape {
	pub tag: u8,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ValidationError {
	UnknownPlacementShape { tag: u8 },
	InvalidPlacementVersion(u64),
	MissingPlacementEpoch,
	PlacementSlotMismatch,
	PlacementDataFlagMismatch,
	InvalidDataCount(usize),
	ReplicationExceedsPlacement { requested: u32, available: u32 },
	Other(String),
}
impl std::fmt::Display for ValidationError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Other(message) => f.write_str(message),
			o => write!(f, "decisions: {o:?}"),
		}
	}
}

impl PlacementRecord {
	pub fn version(&self) -> u64 {
		self.version
	}
	pub fn placement(&self) -> &BTreeSet<(u32, bool)> {
		&self.placement
	}
	pub fn shape(&self) -> Result<PlacementShape, UnknownPlacementShape> {
		match self.shape_tag {
			0 => Ok(PlacementShape::FullCopy),
			tag => Err(UnknownPlacementShape { tag }),
		}
	}
	fn width(&self) -> usize {
		self.placement.iter().filter(|(_, data)| *data).count()
	}
	pub(super) fn first(placement: BTreeSet<(u32, bool)>) -> Self {
		Self {
			version: 1,
			placement,
			shape_tag: 0,
		}
	}
	pub(crate) fn check_request(&self, requested: u32) -> Result<(), DecisionRefusal> {
		let available = self.width() as u32;
		if requested > available {
			return Err(DecisionRefusal::BelowRequestedReplication {
				requested,
				available,
			});
		}
		Ok(())
	}
}

fn maximum_request(state: &SmState) -> u32 {
	state
		.tenants
		.values()
		.filter(|t| t.state != TenantLifecycleState::Deleted)
		.map(|t| t.replication_factor)
		.max()
		.unwrap_or(0)
}

impl DecisionState {
	pub(crate) fn validate(&self) -> Result<(), ValidationError> {
		if let Some(record) = &self.placement {
			record.shape().map_err(|UnknownPlacementShape { tag }| {
				ValidationError::UnknownPlacementShape { tag }
			})?;
			if record.version != 1 {
				return Err(ValidationError::InvalidPlacementVersion(record.version));
			}
		}
		self.validate_records().map_err(ValidationError::Other)
	}
	/// Earlier epochs and a joint membership can both legitimately differ.
	pub(crate) fn validate_placement(&self, state: &SmState) -> Result<(), ValidationError> {
		let Some(record) = &self.placement else {
			return Ok(());
		};
		let width = record.width();
		if !(1..=MAX_PLAN_MEMBERS).contains(&width) {
			return Err(ValidationError::InvalidDataCount(width));
		}
		let (_, epoch) = state
			.epoch_history
			.last_key_value()
			.ok_or(ValidationError::MissingPlacementEpoch)?;
		let latest = placement_of(epoch);
		if !latest
			.iter()
			.map(|p| p.0)
			.eq(record.placement.iter().map(|p| p.0))
		{
			return Err(ValidationError::PlacementSlotMismatch);
		}
		if latest != record.placement {
			return Err(ValidationError::PlacementDataFlagMismatch);
		}
		let requested = maximum_request(state);
		if requested > width as u32 {
			return Err(ValidationError::ReplicationExceedsPlacement {
				requested,
				available: width as u32,
			});
		}
		Ok(())
	}
}

/// The reducer has taken state.decisions at this point. Pass its authority
/// explicitly. The first candidate is kept private until Reserve commits.
fn candidate(
	state: &SmState,
	decisions: &DecisionState,
) -> Result<Option<PlacementRecord>, DecisionRefusal> {
	if decisions.placement.is_some() {
		return Ok(None);
	}
	let record = PlacementRecord::first(
		placement_under(state, Some(decisions)).ok_or(DecisionRefusal::FormationIncomplete)?,
	);
	let width = record.width();
	if width == 0 {
		return Err(DecisionRefusal::FormationIncomplete);
	}
	if width > MAX_PLAN_MEMBERS {
		return Err(DecisionRefusal::PlacementBound {
			requested: width as u32,
			available: MAX_PLAN_MEMBERS as u32,
		});
	}

	Ok(Some(record))
}

/// Admission is separate from ring construction. A drop or an unrelated
/// lease must not depend on a tenant's requested minimum.
pub(super) fn admission(
	state: &SmState,
	decisions: &DecisionState,
) -> Result<Option<PlacementRecord>, DecisionRefusal> {
	let first = candidate(state, decisions)?;
	if let Some(record) = &first {
		record.check_request(maximum_request(state))?;
	}
	Ok(first)
}

pub(crate) fn write_replicas(
	state: &SmState,
	decisions: &DecisionState,
) -> Result<RingState, DecisionRefusal> {
	let first = admission(state, decisions)?;
	replicas(state, decisions, first.as_ref())
}

pub(crate) fn placement_replicas(
	state: &SmState,
	decisions: &DecisionState,
) -> Result<RingState, DecisionRefusal> {
	let first = candidate(state, decisions)?;
	replicas(state, decisions, first.as_ref())
}

/// All purposes use exactly one walk. A candidate is admissible only when
/// no recorded placement exists.
pub(super) fn replicas(
	state: &SmState,
	decisions: &DecisionState,
	first: Option<&PlacementRecord>,
) -> Result<RingState, DecisionRefusal> {
	let record = decisions
		.placement
		.as_ref()
		.or(first)
		.ok_or(DecisionRefusal::FormationIncomplete)?;
	let (_, epoch) = state
		.epoch_history
		.last_key_value()
		.ok_or(DecisionRefusal::FormationIncomplete)?;
	match record
		.shape()
		.map_err(|_| DecisionRefusal::UnsupportedShape)?
	{
		PlacementShape::FullCopy => Ok(RingState::full_copy(epoch.epoch, &record.placement)),
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Holding {
	NamedInPlan,
	NotHeld,
}

pub(crate) fn holds(state: &SmState, child: &ChildClaim, local: Signer) -> Holding {
	if child.plan.iter().any(|member| {
		member.node == local.node
			&& in_recorded_ancestry(state, local.node, local.incarnation, member.incarnation)
	}) {
		Holding::NamedInPlan
	} else {
		Holding::NotHeld
	}
}
