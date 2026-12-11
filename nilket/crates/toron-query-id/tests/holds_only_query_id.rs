//! ADR 0751: this crate holds QueryId alone. Its source is one file, and that file's code is
//! exactly the QueryId definition, its inherent impl and Default, with their imports; any
//! other item, module or file fails this guard.

use std::path::Path;

const QUERY_ID_SOURCE: &str = r#"use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct QueryId(Uuid);

impl QueryId {
	pub fn new() -> Self {
		Self(Uuid::now_v7())
	}

	pub const fn from_uuid(value: Uuid) -> Self {
		Self(value)
	}

	pub const fn from_u128(value: u128) -> Self {
		Self(Uuid::from_u128(value))
	}

	pub const fn get(self) -> Uuid {
		self.0
	}
}

impl Default for QueryId {
	fn default() -> Self {
		Self::new()
	}
}
"#;

#[test]
fn toron_query_id_crate_holds_only_query_id() {
	let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
	let mut entries = std::fs::read_dir(&src)
		.expect("read toron-query-id src")
		.map(|entry| {
			entry
				.expect("read src entry")
				.file_name()
				.to_string_lossy()
				.into_owned()
		})
		.collect::<Vec<_>>();
	entries.sort();
	assert_eq!(entries, ["lib.rs"], "toron-query-id/src holds only lib.rs");

	let lib = std::fs::read_to_string(src.join("lib.rs")).expect("read lib.rs");
	let code = lib
		.lines()
		.skip_while(|line| line.starts_with("//!") || line.is_empty())
		.collect::<Vec<_>>()
		.join("\n");
	assert_eq!(code + "\n", QUERY_ID_SOURCE);
}
