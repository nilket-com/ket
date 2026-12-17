//! The table reads that run at this node, by tenant and request: how a caller's cancel reaches
//! one (ADR 073), and how the node ends them all when it stops (ADR 0160). A cancel that comes
//! before its read, or after it, is remembered for a while.

use super::*;

const TABLE_QUERY_CANCEL_TOMBSTONE_TTL: Duration = Duration::from_secs(60);
const TABLE_QUERY_CANCEL_TOMBSTONE_CAP: usize = 1024;

type TableQueryCancellationKey = (TenantId, TableQueryRequestId);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableQueryTombstoneKind {
	Pending,
	Terminal,
}

#[derive(Clone, Copy, Debug)]
struct TableQueryTombstoneOrder {
	key: TableQueryCancellationKey,
	kind: TableQueryTombstoneKind,
	expires_at: Instant,
}

#[derive(Default)]
struct ActiveTableQueryRegistryState {
	active: HashMap<TableQueryCancellationKey, Arc<ActiveTableQuery>>,
	stop: ReadsStop,
	pending: HashMap<TableQueryCancellationKey, Instant>,
	terminal: HashMap<TableQueryCancellationKey, Instant>,
	order: VecDeque<TableQueryTombstoneOrder>,
}

#[derive(Default)]
pub(super) struct ActiveTableQueryRegistry {
	state: StdMutex<ActiveTableQueryRegistryState>,
}

/// ADR 0160: how far the node's stop has come for its table reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum ReadsStop {
	#[default]
	Serving,
	/// The drain has begun. The reads that run may go on for now.
	Draining,
	/// They were ended, and no further one is registered.
	Ended,
}

/// One read that runs: its cancellation, and whether the drain was the one to cancel it.
#[derive(Default)]
struct ActiveTableQuery {
	token: CancellationToken,
	drained: std::sync::atomic::AtomicBool,
}

pub(super) enum ActiveTableQueryRegistration {
	Active(ActiveTableQueryGuard),
	/// Refused with the status to answer.
	CancelledBeforeStart(ReadStatus),
}

pub(super) struct ActiveTableQueryGuard {
	registry: Arc<ActiveTableQueryRegistry>,
	key: TableQueryCancellationKey,
	query: Arc<ActiveTableQuery>,
}

impl ActiveTableQueryGuard {
	pub(super) fn token(&self) -> CancellationToken {
		self.query.token.clone()
	}

	/// What the read answers when it ended with `status`. ADR 0160: if the node's stop has
	/// cancelled it, or has taken away what it needed, the answer says so.
	pub(super) fn answer(&self, status: ReadStatus) -> ReadStatus {
		let drained = &self.query.drained;
		if status == ReadStatus::QUERY_CANCELLED
			&& drained.load(std::sync::atomic::Ordering::Acquire)
		{
			return ReadStatus::NODE_DRAINING;
		}
		self.registry.refusal(status)
	}
}

impl Drop for ActiveTableQueryGuard {
	fn drop(&mut self) {
		self.registry.finish(self.key, &self.query);
	}
}

impl ActiveTableQueryRegistry {
	/// What a read answers that is refused with `status`, registered or not. ADR 0160: "ask
	/// again" would bring its caller back to a node that is going away. So once the drain has
	/// begun the answer says that instead.
	pub(super) fn refusal(&self, status: ReadStatus) -> ReadStatus {
		if status == ReadStatus::BACKPRESSURED && self.stop() != ReadsStop::Serving {
			ReadStatus::NODE_DRAINING
		} else {
			status
		}
	}

	pub(super) fn register(
		self: &Arc<Self>,
		tenant_id: TenantId,
		request_id: TableQueryRequestId,
	) -> ActiveTableQueryRegistration {
		let key = (tenant_id, request_id);
		let now = Instant::now();
		let mut state = self.lock();
		Self::prune_locked(&mut state, now);
		state.terminal.remove(&key);
		if state.pending.remove(&key).is_some() {
			return ActiveTableQueryRegistration::CancelledBeforeStart(ReadStatus::QUERY_CANCELLED);
		}
		if state.stop == ReadsStop::Ended {
			return ActiveTableQueryRegistration::CancelledBeforeStart(ReadStatus::NODE_DRAINING);
		}
		let query = Arc::new(ActiveTableQuery::default());
		if let Some(previous) = state.active.insert(key, query.clone()) {
			previous.token.cancel();
		}
		ActiveTableQueryRegistration::Active(ActiveTableQueryGuard {
			registry: self.clone(),
			key,
			query,
		})
	}

	fn lock(&self) -> std::sync::MutexGuard<'_, ActiveTableQueryRegistryState> {
		self.state.lock().unwrap_or_else(|poisoned| {
			tracing::error!("recovering poisoned table-query cancellation registry");
			poisoned.into_inner()
		})
	}

	pub(super) fn stop(&self) -> ReadsStop {
		self.lock().stop
	}

	/// ADR 0160: the node's drain has begun.
	pub(super) fn begin_drain(&self) {
		let mut state = self.lock();
		if state.stop == ReadsStop::Serving {
			state.stop = ReadsStop::Draining;
		}
	}

	/// ADR 0160: ends every read that runs, and refuses those that come later. Returns how many
	/// it ended. A read that its caller has cancelled already stays that.
	pub(super) fn end_reads(&self) -> usize {
		let mut state = self.lock();
		state.stop = ReadsStop::Ended;
		let running = state
			.active
			.values()
			.filter(|query| !query.token.is_cancelled());
		let mut ended = 0;
		for query in running {
			query
				.drained
				.store(true, std::sync::atomic::Ordering::Release);
			query.token.cancel();
			ended += 1;
		}
		ended
	}

	pub(super) fn cancel(
		&self,
		tenant_id: TenantId,
		request_id: TableQueryRequestId,
	) -> TableQueryCancelStatus {
		let key = (tenant_id, request_id);
		let now = Instant::now();
		let mut state = self.lock();
		Self::prune_locked(&mut state, now);
		if let Some(query) = state.active.get(&key) {
			query.token.cancel();
			return TableQueryCancelStatus::ACCEPTED;
		}
		if state.terminal.contains_key(&key) {
			return TableQueryCancelStatus::TERMINAL;
		}
		Self::insert_tombstone_locked(&mut state, key, TableQueryTombstoneKind::Pending, now);
		TableQueryCancelStatus::ACCEPTED
	}

	fn finish(&self, key: TableQueryCancellationKey, query: &Arc<ActiveTableQuery>) {
		let now = Instant::now();
		let mut state = self.lock();
		let remove = state
			.active
			.get(&key)
			.is_some_and(|active| Arc::ptr_eq(active, query));
		if remove {
			state.active.remove(&key);
			Self::insert_tombstone_locked(&mut state, key, TableQueryTombstoneKind::Terminal, now);
		}
	}

	fn insert_tombstone_locked(
		state: &mut ActiveTableQueryRegistryState,
		key: TableQueryCancellationKey,
		kind: TableQueryTombstoneKind,
		now: Instant,
	) {
		let expires_at = now + TABLE_QUERY_CANCEL_TOMBSTONE_TTL;
		match kind {
			TableQueryTombstoneKind::Pending => {
				state.pending.insert(key, expires_at);
			}
			TableQueryTombstoneKind::Terminal => {
				state.terminal.insert(key, expires_at);
			}
		}
		state.order.push_back(TableQueryTombstoneOrder {
			key,
			kind,
			expires_at,
		});
		Self::prune_locked(state, now);
	}

	fn prune_locked(state: &mut ActiveTableQueryRegistryState, now: Instant) {
		while let Some(entry) = state.order.front().copied() {
			let over_cap = state.pending.len().saturating_add(state.terminal.len())
				> TABLE_QUERY_CANCEL_TOMBSTONE_CAP;
			if entry.expires_at > now && !over_cap {
				break;
			}
			let entry = state.order.pop_front().expect("front was present");
			match entry.kind {
				TableQueryTombstoneKind::Pending => {
					if state.pending.get(&entry.key) == Some(&entry.expires_at) {
						state.pending.remove(&entry.key);
					}
				}
				TableQueryTombstoneKind::Terminal => {
					if state.terminal.get(&entry.key) == Some(&entry.expires_at) {
						state.terminal.remove(&entry.key);
					}
				}
			}
		}
	}
}

#[cfg(test)]
mod tests;
