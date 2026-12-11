use crate::schema::{TableObjectId, TenantId};
use serde::{Deserialize, Serialize};
use std::io::{Error, ErrorKind};

/// Wendelon ADR 0118 D5: how far a table drop a backup hold blocked had come,
/// as a caller acts on it (never an internal stage; ADR 039's boundary).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HeldDropProgress {
	/// Nothing was applied: the drop had no effect.
	NotBegun,
	/// The table is fenced (its Prepare is durable); the drop completes when the
	/// same operation is retried or rolled forward after the hold.
	Fenced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaGeneration(u64);

impl SchemaGeneration {
	pub const ZERO: Self = Self(0);

	pub const fn new(value: u64) -> Self {
		Self(value)
	}

	pub const fn get(self) -> u64 {
		self.0
	}
}

impl From<u64> for SchemaGeneration {
	fn from(value: u64) -> Self {
		Self::new(value)
	}
}

impl From<SchemaGeneration> for u64 {
	fn from(value: SchemaGeneration) -> Self {
		value.0
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DropOperationId {
	pub tenant_id: TenantId,
	pub table_object_id: TableObjectId,
	pub schema_generation: SchemaGeneration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaIntentId([u8; 16]);

impl SchemaIntentId {
	pub const ZERO: Self = Self([0; 16]);

	pub const fn new(bytes: [u8; 16]) -> Self {
		Self(bytes)
	}

	pub const fn as_bytes(&self) -> &[u8; 16] {
		&self.0
	}

	pub const fn into_bytes(self) -> [u8; 16] {
		self.0
	}
}

impl From<[u8; 16]> for SchemaIntentId {
	fn from(value: [u8; 16]) -> Self {
		Self::new(value)
	}
}

impl From<SchemaIntentId> for [u8; 16] {
	fn from(value: SchemaIntentId) -> Self {
		value.0
	}
}

pub const LOGICAL_TYPE_RESERVED_STATIC_MAX_ID: u32 = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalTypePhysical {
	Int64,
	Int32,
	Float64,
	Float32,
	Utf8,
	Boolean,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UnitScale {
	pub numerator: u64,
	pub denominator: u64,
}

impl UnitScale {
	pub fn validate(&self) -> std::io::Result<()> {
		if self.numerator == 0 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"logical type unit scale numerator must be nonzero",
			));
		}
		if self.denominator == 0 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"logical type unit scale denominator must be nonzero",
			));
		}
		Ok(())
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnitQuantityKind {
	Delta,
	Point,
}

impl Default for UnitQuantityKind {
	fn default() -> Self {
		Self::Delta
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UnitOffset {
	pub numerator: i64,
	pub denominator: u64,
}

impl UnitOffset {
	pub const ZERO: Self = Self {
		numerator: 0,
		denominator: 1,
	};

	pub fn is_zero(&self) -> bool {
		self.numerator == 0
	}

	pub fn validate(&self) -> std::io::Result<()> {
		if self.denominator == 0 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"logical type unit offset denominator must be nonzero",
			));
		}
		Ok(())
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LogicalTypeUnit {
	pub dimension: String,
	pub scale_to_base: UnitScale,
	pub quantity_kind: UnitQuantityKind,
	pub offset_to_base: UnitOffset,
	pub delta_unit: Option<String>,
}

impl LogicalTypeUnit {
	pub fn validate_for_physical(&self, physical: LogicalTypePhysical) -> std::io::Result<()> {
		if physical != LogicalTypePhysical::Float64 {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"logical type unit metadata requires Float64 physical carrier",
			));
		}
		validate_logical_type_unit_dimension(&self.dimension)?;
		self.scale_to_base.validate()?;
		self.offset_to_base.validate()?;
		if self.quantity_kind == UnitQuantityKind::Delta && !self.offset_to_base.is_zero() {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"logical type delta unit offset must be zero",
			));
		}
		if let Some(delta_unit) = &self.delta_unit {
			if self.quantity_kind != UnitQuantityKind::Point {
				return Err(Error::new(
					ErrorKind::InvalidData,
					"logical type delta_unit is legal only for point units",
				));
			}
			validate_logical_type_name(delta_unit)?;
		}
		Ok(())
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalTypeRefinementPredicate {
	Comparison {
		left: LogicalTypeRefinementValue,
		op: LogicalTypeRefinementComparisonOp,
		right: LogicalTypeRefinementValue,
	},
	And(Vec<LogicalTypeRefinementPredicate>),
}

impl LogicalTypeRefinementPredicate {
	pub fn validate_for_physical(&self, physical: LogicalTypePhysical) -> std::io::Result<()> {
		match self {
			LogicalTypeRefinementPredicate::Comparison { left, op, right } => {
				validate_logical_type_refinement_comparison(physical, left, *op, right)
			}
			LogicalTypeRefinementPredicate::And(predicates) => {
				if predicates.is_empty() {
					return Err(Error::new(
						ErrorKind::InvalidData,
						"logical type refinement AND must contain at least one predicate",
					));
				}
				for predicate in predicates {
					predicate.validate_for_physical(physical)?;
				}
				Ok(())
			}
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalTypeRefinementValue {
	Value,
	Int64(i64),
	Int32(i32),
	Float64(u64),
	Float32(u32),
	Utf8(String),
	Boolean(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalTypeRefinementComparisonOp {
	Eq,
	Ne,
	Lt,
	Le,
	Gt,
	Ge,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalTypeDefinitionCreate {
	pub name: String,
	pub physical: LogicalTypePhysical,
	pub refinement: Option<LogicalTypeRefinementPredicate>,
	#[serde(default)]
	pub unit: Option<LogicalTypeUnit>,
}

impl LogicalTypeDefinitionCreate {
	pub fn validate(&self) -> std::io::Result<()> {
		validate_logical_type_name(self.name.as_str())?;
		if let Some(refinement) = &self.refinement {
			refinement.validate_for_physical(self.physical)?;
		}
		if let Some(unit) = &self.unit {
			unit.validate_for_physical(self.physical)?;
		}
		Ok(())
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalTypeDefinition {
	pub logical_type_id: u32,
	pub name: String,
	pub physical: LogicalTypePhysical,
	pub refinement: Option<LogicalTypeRefinementPredicate>,
	#[serde(default)]
	pub unit: Option<LogicalTypeUnit>,
}

impl LogicalTypeDefinition {
	pub fn validate(&self) -> std::io::Result<()> {
		if self.logical_type_id <= LOGICAL_TYPE_RESERVED_STATIC_MAX_ID {
			return Err(Error::new(
				ErrorKind::InvalidData,
				"logical_type_id is in the reserved static seed range",
			));
		}
		validate_logical_type_name(self.name.as_str())?;
		if let Some(refinement) = &self.refinement {
			refinement.validate_for_physical(self.physical)?;
		}
		if let Some(unit) = &self.unit {
			unit.validate_for_physical(self.physical)?;
		}
		Ok(())
	}
}

fn validate_logical_type_refinement_comparison(
	physical: LogicalTypePhysical,
	left: &LogicalTypeRefinementValue,
	op: LogicalTypeRefinementComparisonOp,
	right: &LogicalTypeRefinementValue,
) -> std::io::Result<()> {
	let left_is_value = matches!(left, LogicalTypeRefinementValue::Value);
	let right_is_value = matches!(right, LogicalTypeRefinementValue::Value);
	if left_is_value == right_is_value {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"logical type refinement comparison must compare VALUE with a literal",
		));
	}
	let literal = if left_is_value { right } else { left };
	validate_logical_type_refinement_literal(physical, literal)?;
	if !logical_type_refinement_op_allowed(physical, op) {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"ordered logical type refinement comparisons require a numeric physical type",
		));
	}
	Ok(())
}

fn validate_logical_type_refinement_literal(
	physical: LogicalTypePhysical,
	literal: &LogicalTypeRefinementValue,
) -> std::io::Result<()> {
	let valid = match (physical, literal) {
		(LogicalTypePhysical::Int64, LogicalTypeRefinementValue::Int64(_)) => true,
		(LogicalTypePhysical::Int32, LogicalTypeRefinementValue::Int32(_)) => true,
		(LogicalTypePhysical::Float64, LogicalTypeRefinementValue::Float64(bits)) => {
			f64::from_bits(*bits).is_finite()
		}
		(LogicalTypePhysical::Float32, LogicalTypeRefinementValue::Float32(bits)) => {
			f32::from_bits(*bits).is_finite()
		}
		(LogicalTypePhysical::Utf8, LogicalTypeRefinementValue::Utf8(_)) => true,
		(LogicalTypePhysical::Boolean, LogicalTypeRefinementValue::Boolean(_)) => true,
		_ => false,
	};
	if valid {
		return Ok(());
	}
	Err(Error::new(
		ErrorKind::InvalidData,
		"logical type refinement literal must match the physical carrier type",
	))
}

fn logical_type_refinement_op_allowed(
	physical: LogicalTypePhysical,
	op: LogicalTypeRefinementComparisonOp,
) -> bool {
	match op {
		LogicalTypeRefinementComparisonOp::Eq | LogicalTypeRefinementComparisonOp::Ne => true,
		LogicalTypeRefinementComparisonOp::Lt
		| LogicalTypeRefinementComparisonOp::Le
		| LogicalTypeRefinementComparisonOp::Gt
		| LogicalTypeRefinementComparisonOp::Ge => matches!(
			physical,
			LogicalTypePhysical::Int64
				| LogicalTypePhysical::Int32
				| LogicalTypePhysical::Float64
				| LogicalTypePhysical::Float32
		),
	}
}

fn validate_logical_type_name(value: &str) -> std::io::Result<()> {
	validate_contract_name("logical type name", value)?;
	if value.eq_ignore_ascii_case("naked") {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"naked is a reserved logical type sentinel",
		));
	}
	Ok(())
}

fn validate_logical_type_unit_dimension(value: &str) -> std::io::Result<()> {
	if value.is_empty() || value.len() > 128 {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"logical type unit dimension length is out of bounds",
		));
	}
	if value.eq_ignore_ascii_case("naked") {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"naked is a reserved logical type unit dimension",
		));
	}
	if !value
		.bytes()
		.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
	{
		return Err(Error::new(
			ErrorKind::InvalidData,
			"logical type unit dimension must be a one-part ASCII identifier",
		));
	}
	Ok(())
}

pub(crate) fn validate_contract_name(label: &str, value: &str) -> std::io::Result<()> {
	if value.is_empty() || value.len() > 128 {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!("{label} length is out of bounds"),
		));
	}
	if !value
		.bytes()
		.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
	{
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!("{label} contains unsupported characters"),
		));
	}
	Ok(())
}
