//! The CTAS intent fingerprint, shared by Toron's core and Wendelon (ADR 0759). Only the
//! fingerprint lives here; the CTAS saga types stay in Wendelon (ADR 0748: R2 and R3).

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CtasIntentFingerprint([u8; 32]);

impl CtasIntentFingerprint {
	pub const fn new(bytes: [u8; 32]) -> Self {
		Self(bytes)
	}

	pub const fn into_bytes(self) -> [u8; 32] {
		self.0
	}
}
