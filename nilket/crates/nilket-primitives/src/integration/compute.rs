use serde::{Deserialize, Serialize};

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
