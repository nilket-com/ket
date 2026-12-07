//! Test-only inventory read with metadata and rows from the same transaction.
use super::*;

impl PersistentLocalIndex {
	pub(crate) async fn base_snapshot_for_test(
		&self,
		matching_table: impl FnOnce(&BaseMeta) -> Option<bool> + Send + 'static,
	) -> std::io::Result<Option<Vec<BaseEntry>>> {
		self.db
			.run(move |db| {
				let tx = db.begin_read().map_err(redb_to_io)?;
				let meta_table = match tx.open_table(BASE_META_TABLE) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
					Err(error) => return Err(redb_to_io(error)),
				};
				let Some(staged) = matching_table(&read_meta(&meta_table)?) else {
					return Ok(None);
				};
				let definition = if staged {
					BASE_STAGED_TABLE
				} else {
					BASE_ACTIVE_TABLE
				};
				let table = match tx.open_table(definition) {
					Ok(table) => table,
					Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
					Err(error) => return Err(redb_to_io(error)),
				};
				table
					.iter()
					.map_err(redb_to_io)?
					.map(|row| decode_entry(row.map_err(redb_to_io)?.1.value()))
					.collect::<std::io::Result<Vec<_>>>()
					.map(Some)
			})
			.await
	}
}
