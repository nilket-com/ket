//! ADR 0769 (ADR 0748 S4-B): core's `storage` module lives in toron-core. This module re-exports it.
//! Whole. It keeps the adapter re-exports the core file held before the move (ADR 0765's facade).
pub use toron_core::storage::*;

pub use crate::wendelon_storage::{
	WendelonStorageAdmin, WendelonStorageDeleteRows, WendelonStorageScan, WendelonStorageWrite,
};
