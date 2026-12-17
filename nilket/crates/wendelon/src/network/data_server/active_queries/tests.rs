use super::*;

#[test]
fn table_query_cancel_before_register_is_consumed_once() {
	let registry = Arc::new(ActiveTableQueryRegistry::default());
	let tenant_id = TenantId::new(7);
	let request_id = TableQueryRequestId::from_u128(11);

	assert_eq!(
		registry.cancel(tenant_id, request_id),
		TableQueryCancelStatus::ACCEPTED
	);
	assert!(matches!(
		registry.register(tenant_id, request_id),
		ActiveTableQueryRegistration::CancelledBeforeStart(ReadStatus::QUERY_CANCELLED)
	));
	let registration = registry.register(tenant_id, request_id);
	let ActiveTableQueryRegistration::Active(guard) = registration else {
		panic!("pending tombstone should be consumed by the first register");
	};
	assert!(!guard.token().is_cancelled());
}

#[test]
fn table_query_cancel_active_signals_then_terminal_after_guard_drop() {
	let registry = Arc::new(ActiveTableQueryRegistry::default());
	let tenant_id = TenantId::new(7);
	let request_id = TableQueryRequestId::from_u128(12);
	let registration = registry.register(tenant_id, request_id);
	let ActiveTableQueryRegistration::Active(guard) = registration else {
		panic!("fresh request should register active");
	};
	let token = guard.token();

	assert_eq!(
		registry.cancel(tenant_id, request_id),
		TableQueryCancelStatus::ACCEPTED
	);
	assert!(token.is_cancelled());
	drop(guard);
	assert_eq!(
		registry.cancel(tenant_id, request_id),
		TableQueryCancelStatus::TERMINAL
	);
}

/// ADR 0160: the drain ends what runs and refuses what comes, in its own name. What a caller
/// has cancelled stays that caller's.
#[test]
fn a_drain_ends_the_reads_that_run_and_refuses_later_ones() {
	let registry = Arc::new(ActiveTableQueryRegistry::default());
	let tenant_id = TenantId::new(7);
	let id = TableQueryRequestId::from_u128;
	let register = |request| match registry.register(tenant_id, id(request)) {
		ActiveTableQueryRegistration::Active(guard) => Ok(guard),
		ActiveTableQueryRegistration::CancelledBeforeStart(status) => Err(status),
	};
	let running = register(1).ok().unwrap();
	let cancelled = register(2).ok().unwrap();
	registry.cancel(tenant_id, id(2));
	registry.cancel(tenant_id, id(3));
	drop(register(4).ok().unwrap());

	let (busy, ended) = (ReadStatus::BACKPRESSURED, ReadStatus::QUERY_CANCELLED);
	let others = [
		ended,
		ReadStatus::QUERY_EXECUTION_FAILED,
		ReadStatus::AUTHORIZATION_FAILED,
	];
	assert_eq!(running.answer(busy), busy, "the node is serving");
	assert_eq!(registry.refusal(busy), busy);
	registry.begin_drain();
	assert_eq!(running.answer(busy), ReadStatus::NODE_DRAINING);
	assert_eq!(registry.refusal(busy), ReadStatus::NODE_DRAINING);
	assert_eq!(others.map(|status| registry.refusal(status)), others);
	assert!(!running.token().is_cancelled(), "it may go on for now");
	assert!(register(6).is_ok(), "and so may one that was on its way");

	assert_eq!(registry.end_reads(), 1, "only the one that still ran");
	assert_eq!(registry.refusal(busy), ReadStatus::NODE_DRAINING);
	assert!(running.token().is_cancelled());
	assert_eq!(running.answer(ended), ReadStatus::NODE_DRAINING);
	assert_eq!(running.answer(ReadStatus::OK), ReadStatus::OK);
	assert_eq!(cancelled.answer(ended), ended);
	assert_eq!(register(3).err(), Some(ended));
	assert_eq!(register(5).err(), Some(ReadStatus::NODE_DRAINING));
	registry.begin_drain();
	assert_eq!(registry.stop(), ReadsStop::Ended, "it does not go back");
	assert_eq!(registry.end_reads(), 0, "once");
}

#[test]
fn table_query_cancel_tombstones_prune_to_bounded_cap() {
	let registry = Arc::new(ActiveTableQueryRegistry::default());
	for i in 1..=(TABLE_QUERY_CANCEL_TOMBSTONE_CAP + 16) {
		let id = TableQueryRequestId::from_u128(i as u128);
		assert_eq!(
			registry.cancel(TenantId::new(7), id),
			TableQueryCancelStatus::ACCEPTED
		);
	}
	let state = registry.state.lock().expect("registry mutex");
	assert!(state.pending.len() <= TABLE_QUERY_CANCEL_TOMBSTONE_CAP);
	assert!(state.terminal.len() <= TABLE_QUERY_CANCEL_TOMBSTONE_CAP);
	assert!(
		state.pending.len().saturating_add(state.terminal.len())
			<= TABLE_QUERY_CANCEL_TOMBSTONE_CAP
	);
}
