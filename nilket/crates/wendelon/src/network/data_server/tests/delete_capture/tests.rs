//! Test-only (stall-site diagnostic): one delete statement's stall sites, owned by the test
//! invocation that armed them.
//!
//! [`WendelonDataServer::table_delete_captured_for_test`] arms a recorder for one
//! statement's coordination, which runs in the caller's task, and returns it with the
//! answer. Each WRITE_STALLED return of `deletes.rs` records its site, a short branch label,
//! the typed value already in hand there (as `Debug`), the serving node and the statement's
//! key. Nothing outside the scope is recorded: an unscoped statement records nothing, and a
//! statement forwarded to another node runs outside it. Every observation is kept in order;
//! the first stall is the one the statement answered with.

use crate::consensus::decisions::{ParentKey, ParentNamespace};
use crate::network::data_server::WendelonDataServer;
use crate::schema::{Identity, TableDeleteRowsRequestMeta, TableDeleteRowsResponseMeta};
use std::sync::{Arc, Mutex};

/// The bound on one statement's observations.
const MAX_OBSERVATIONS: usize = 64;

/// What one delete statement met, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DeleteObservation {
	/// A WRITE_STALLED return: where, which branch, and what the branch acted on.
	Stalled {
		site: String,
		branch: &'static str,
		reason: String,
		serving_node: u32,
		/// `None` only where the statement's key is not in hand at the site (the redirect).
		key: Option<ParentKey>,
		/// The key of the statement the scope was armed for, recorded at every site.
		scoped_key: ParentKey,
	},
	/// An `evaluate_delete` step that failed; its caller collapses the cause to `()` and
	/// then records its own stall.
	EvaluationFailed {
		site: String,
		step: &'static str,
		cause: String,
		serving_node: u32,
	},
}

/// One armed statement's record.
pub(crate) struct DeleteCapture {
	key: ParentKey,
	observations: Mutex<Vec<DeleteObservation>>,
	overflow: Mutex<u64>,
}

tokio::task_local! {
	static CAPTURING: Arc<DeleteCapture>;
}

/// The statement's key, as `coordinate_delete` derives it from the request.
pub(crate) fn statement_key(meta: &TableDeleteRowsRequestMeta) -> ParentKey {
	ParentKey {
		tenant: meta.tenant_id,
		namespace: ParentNamespace::Table(meta.table_object_id),
		client_uuid: meta.parent_write_id.client_uuid,
		sequence_no: meta.parent_write_id.sequence_no,
	}
}

impl DeleteCapture {
	fn push(&self, observation: DeleteObservation) {
		let mut observations = self.observations.lock().unwrap();
		if observations.len() >= MAX_OBSERVATIONS {
			*self.overflow.lock().unwrap() += 1;
			return;
		}
		observations.push(observation);
	}

	/// The key of the statement this capture was armed for.
	pub(crate) fn key(&self) -> ParentKey {
		self.key
	}

	pub(crate) fn observations(&self) -> Vec<DeleteObservation> {
		self.observations.lock().unwrap().clone()
	}

	/// The first stall recorded in this scope.
	pub(crate) fn first_stall(&self) -> Option<DeleteObservation> {
		self.observations()
			.into_iter()
			.find(|observation| matches!(observation, DeleteObservation::Stalled { .. }))
	}

	/// For a failure message.
	pub(crate) fn report(&self) -> String {
		let mut out = format!("\nDELETE-CAPTURE key {:?}:", self.key);
		for observation in self.observations.lock().unwrap().iter() {
			out.push_str(&format!("\n  {observation:?}"));
		}
		out.push_str(&format!(
			"\n  dropped past the bound: {}",
			self.overflow.lock().unwrap()
		));
		out.push_str(&format!("\n  first stall: {:?}", self.first_stall()));
		out
	}
}

/// Records a stall return of the armed statement, if any; `reason` is formatted only then.
#[track_caller]
pub(crate) fn stalled(
	serving_node: u32,
	key: Option<ParentKey>,
	branch: &'static str,
	reason: impl FnOnce() -> String,
) {
	let site = std::panic::Location::caller();
	let _ = CAPTURING.try_with(|capture| {
		capture.push(DeleteObservation::Stalled {
			site: format!("{}:{}", site.file(), site.line()),
			branch,
			reason: reason(),
			serving_node,
			key,
			scoped_key: capture.key,
		})
	});
}

/// Records the failed `evaluate_delete` step of the armed statement, if any; `cause` is
/// formatted only then.
#[track_caller]
pub(crate) fn evaluation_failed(
	serving_node: u32,
	step: &'static str,
	cause: impl FnOnce() -> String,
) {
	let site = std::panic::Location::caller();
	let _ = CAPTURING.try_with(|capture| {
		capture.push(DeleteObservation::EvaluationFailed {
			site: format!("{}:{}", site.file(), site.line()),
			step,
			cause: cause(),
			serving_node,
		})
	});
}

impl WendelonDataServer {
	/// `table_delete_for_test` with a recorder armed for this statement alone, returned
	/// with its answer.
	pub(crate) async fn table_delete_captured_for_test(
		&self,
		meta: TableDeleteRowsRequestMeta,
		row_key_ids: Vec<Identity>,
	) -> (TableDeleteRowsResponseMeta, Arc<DeleteCapture>) {
		let capture = Arc::new(DeleteCapture {
			key: statement_key(&meta),
			observations: Mutex::new(Vec::new()),
			overflow: Mutex::new(0),
		});
		let answer = CAPTURING
			.scope(
				capture.clone(),
				self.table_delete_for_test(meta, row_key_ids),
			)
			.await;
		(answer, capture)
	}
}
