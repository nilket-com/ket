//! Stall-site diagnostic controls for the executor's clocks: a query run in a TABLE_QUERY
//! capture receives the expiry its own clocks met, with the site of the clock check, and
//! nothing from a neighbouring query.
//!
//! The executor is the one a ParentDecisions read runs. The stalls come from the parent
//! module's delaying store on tokio's paused clock (a timed operation that never answers)
//! and from a caller deadline already past when the query starts (the between-unit poll).
//! A stall-bound expiry seen by the poll cannot be forced without changing the
//! executor's timing, so the poll is controlled with the caller-deadline clock.

use super::*;
use crate::network::data_server::reader::table_query_capture::{
	Attribution, ClientTerminal, ExpiredClock, ExpiryCheck, Observation, ResponsePath,
	TableQueryCapture, attribute,
};
use crate::schema::TableQueryRequestId;

/// The executor's source, to read the line a recorded site names.
const EXECUTOR: &str = include_str!("../../../../data_server.rs");

/// One encrypted tiered slab of two single-row frames over its own delaying store, as
/// `the_stall_bound_covers_a_locations_whole_read_and_is_the_nodes_setting` builds it,
/// with its first query already answered in real time. That query fills the per-slab
/// statistics cache, so later queries issue record reads only and touch no local file.
struct Tiered {
	l2: Arc<DelayingStore>,
	mgr: Arc<SlabManager>,
	descriptor: TableSchemaDescriptor,
	program: pbc::Program,
	_dir: crate::test_support::TestDir,
}

impl Tiered {
	async fn new() -> Self {
		let l2 = Arc::new(DelayingStore {
			inner: MockObjectStore::default(),
			delay_millis: AtomicU64::new(0),
			origin: tokio::time::Instant::now(),
			log: std::sync::Mutex::new(Vec::new()),
		});
		let (dir, mgr) = make_manager_with_l2(l2.clone()).await;
		let descriptor = typed_table_descriptor();
		let batch = typed_table_batch(vec![1, 2]);
		let mut write_meta: TableWriteRequestMeta = bytemuck::Zeroable::zeroed();
		write_meta.tenant_id = tenant();
		write_meta.table_object_id = descriptor.table_object_id;
		write_meta.schema_generation = descriptor.schema_generation;
		write_meta.row_count = encode_table_write_row_count(batch.num_rows()).unwrap();
		let admission = validate_table_write_request_batch(
			&write_meta,
			&batch,
			&descriptor,
			WriterNodeId::ZERO,
			write_meta.client_hlc,
		)
		.expect("typed rows should validate");
		for row in 0..batch.num_rows() {
			let frame = encode_batch(&batch.slice(row, 1)).unwrap();
			mgr.append_durable_with_locality(
				tenant(),
				admission.key_identities[row],
				admission.localities[row],
				hlc(10 + row as u64, 0, 1),
				&frame,
			)
			.await
			.unwrap();
		}
		let slab_id = mgr.force_seal_active_for_test().await;
		let raw = mgr.read_sealed_raw(slab_id).await.unwrap();
		let mut catalog = TableSchemaCatalog::default();
		catalog.upsert(tenant(), descriptor.clone()).unwrap();
		let encrypted = mgr
			.encrypt_tiered_object_blob_with_table_stats(slab_id, &raw, &catalog)
			.unwrap();
		let locator = encrypted.stats_locator.expect("stats locator");
		let l2_uri = l2
			.put(&format!("stall-site-{slab_id}.wnd"), &encrypted.bytes)
			.await
			.unwrap();
		mgr.apply_tier_slab(TieredSlabPointer {
			slab_id,
			l2_uri,
			payload_hash: payload_digest(&encrypted.bytes),
			is_encrypted: true,
			tenant_id: Some(encrypted.tenant_id),
			tenant_kek_id: Some(encrypted.tenant_kek_id),
			stats_format_version: Some(locator.stats_format_version),
			stats_block_len: Some(locator.stats_block_len),
			stats_block_hash128: Some(locator.stats_block_hash128),
			tombstone_metadata: TombstoneMetadata::None,
			supersession_metadata: SupersessionMetadata::None,
		})
		.await
		.unwrap();
		let tiered = Self {
			l2,
			mgr,
			descriptor,
			program: pbc::Program::compile(&[]).unwrap(),
			_dir: dir,
		};
		assert_eq!(
			tiered.query(default_budget()).await,
			(ReadStatus::OK, 2),
			"the real-time first query"
		);
		tiered
	}

	/// Every later read request waits `millis` (or never answers, for `NEVER`).
	fn delay(&self, millis: u64) {
		self.l2.delay_millis.store(millis, Ordering::SeqCst);
	}

	/// The executor's status and rows for the whole table.
	async fn query(&self, budget: QueryExecutionBudget) -> (ReadStatus, usize) {
		let ranges = [QueryScanRange {
			start: Locality::ZERO,
			end: Locality::MAX,
		}];
		let plan = plan_query_execution_for_ranges_with_program(
			&self.mgr,
			n(1),
			&base_meta(),
			&self.program,
			&ranges,
			budget,
			None,
			Some(&self.descriptor),
			QueryProjectedExecution::Disabled,
			RowIdentityProjection::None,
			None,
		)
		.await
		.unwrap();
		(
			plan.response.status,
			plan.batches.iter().map(RecordBatch::num_rows).sum(),
		)
	}
}

fn default_budget() -> QueryExecutionBudget {
	QueryExecutionBudget::server_default(QueryStallBound::DEFAULT)
}

fn capture(id: u128) -> Arc<TableQueryCapture> {
	Arc::new(TableQueryCapture::new(
		1,
		TableQueryRequestId::from_u128(id),
	))
}

/// The account of `capture` had the stream path written a planned terminal of `status`
/// with no batches (table_query.rs), as its client receives it.
fn attributed_as(capture: &TableQueryCapture, status: ReadStatus) -> Attribution {
	let mut observations = capture.observations();
	observations.push(Observation::Sent {
		path: ResponsePath::Planned,
		status,
		plan_status: Some(status),
		batches: 0,
	});
	attribute(
		&observations,
		Some(&ClientTerminal {
			served: Ok(()),
			status: Some(status),
			batches: 0,
		}),
	)
}

/// Whether `site` is a line of the executor's source that contains `check`.
fn executor_line_contains(site: &str, check: &str) -> bool {
	let Some((file, line)) = site.rsplit_once(':') else {
		return false;
	};
	let Ok(line) = line.parse::<usize>() else {
		return false;
	};
	file.ends_with("network/data_server.rs")
		&& line > 0
		&& EXECUTOR
			.lines()
			.nth(line - 1)
			.is_some_and(|text| text.contains(check))
}

/// R-own: a captured query whose record read never answers is refused as stalled by the
/// timed operation's timeout, and its capture holds exactly that expiry, at the
/// executor's `bound` call, attributed to that site.
#[tokio::test]
async fn a_captured_query_stalled_in_a_timed_operation_records_that_site() {
	let tiered = Tiered::new().await;
	let own = capture(1);
	tokio::time::pause();
	tiered.delay(NEVER);
	let answered = own.clone().serve(tiered.query(default_budget())).await;
	tiered.delay(0);
	tokio::time::resume();
	assert_eq!(
		answered,
		(ReadStatus::QUERY_STALLED, 0),
		"the outcome is kept"
	);
	let report = own.report();
	eprintln!("{report}");
	let observations = own.observations();
	let [
		Observation::ClockExpired {
			site,
			check,
			status,
			clock,
			limit_ms,
			..
		},
	] = observations.as_slice()
	else {
		panic!("exactly one expiry: {report}");
	};
	assert_eq!(
		(*check, *status, *clock, *limit_ms),
		(
			ExpiryCheck::TimedOperation,
			ReadStatus::QUERY_STALLED,
			ExpiredClock::StallSinceProgress,
			Some(QueryStallBound::DEFAULT_MILLIS as u128)
		),
		"{report}"
	);
	assert!(executor_line_contains(site, "bound("), "{report}");
	match attributed_as(&own, ReadStatus::QUERY_STALLED) {
		Attribution::Cause {
			path: ResponsePath::Planned,
			by,
		} if by.starts_with(&format!("TimedOperation at {site}, StallSinceProgress,")) => {}
		other => panic!("attributed to the site: {other:?}{report}"),
	}
}

/// R-poll: a captured query whose caller deadline passed before it started is refused at
/// the executor's first between-unit check, and its capture holds exactly that polled
/// expiry, attributed to that site.
#[tokio::test]
async fn a_captured_query_past_its_deadline_records_the_polled_site() {
	let tiered = Tiered::new().await;
	let own = capture(2);
	let passed = QueryExecutionBudget {
		caller_deadline: Some(
			Instant::now()
				.checked_sub(Duration::from_millis(1))
				.unwrap(),
		),
		..default_budget()
	};
	let answered = own.clone().serve(tiered.query(passed)).await;
	assert_eq!(
		answered,
		(ReadStatus::QUERY_DEADLINE_EXCEEDED, 0),
		"the outcome is kept"
	);
	let report = own.report();
	eprintln!("{report}");
	let observations = own.observations();
	let [
		Observation::ClockExpired {
			site,
			check,
			status,
			clock,
			limit_ms,
			..
		},
	] = observations.as_slice()
	else {
		panic!("exactly one expiry: {report}");
	};
	assert_eq!(
		(*check, *status, *clock, *limit_ms),
		(
			ExpiryCheck::Polled,
			ReadStatus::QUERY_DEADLINE_EXCEEDED,
			ExpiredClock::CallerDeadline,
			None
		),
		"{report}"
	);
	assert!(executor_line_contains(site, "expired()"), "{report}");
	match attributed_as(&own, ReadStatus::QUERY_DEADLINE_EXCEEDED) {
		Attribution::Cause {
			path: ResponsePath::Planned,
			by,
		} if by.starts_with(&format!("Polled at {site}, CallerDeadline,")) => {}
		other => panic!("attributed to the site: {other:?}{report}"),
	}
}

/// R-neighbour: in one task, a captured query is answered while an uncaptured query and a
/// differently captured one stall beside it, on another store. The first capture holds
/// no expiry, so a stalled terminal would stay unknown for it; the other capture holds
/// exactly its own; the uncaptured query is recorded nowhere.
#[tokio::test]
async fn a_neighbouring_querys_expiry_is_not_in_this_capture() {
	let own_store = Tiered::new().await;
	let neighbour_store = Tiered::new().await;
	let (own, other) = (capture(3), capture(4));
	let larger =
		|| QueryExecutionBudget::server_default(QueryStallBound::from_millis(1_000).unwrap());
	tokio::time::pause();
	own_store.delay(100);
	neighbour_store.delay(NEVER);
	let (answered, uncaptured, other_answered) = tokio::join!(
		own.clone().serve(own_store.query(larger())),
		neighbour_store.query(default_budget()),
		other.clone().serve(neighbour_store.query(default_budget())),
	);
	own_store.delay(0);
	neighbour_store.delay(0);
	tokio::time::resume();
	assert_eq!(answered, (ReadStatus::OK, 2), "the outcome is kept");
	assert_eq!(uncaptured, (ReadStatus::QUERY_STALLED, 0));
	assert_eq!(other_answered, (ReadStatus::QUERY_STALLED, 0));
	assert!(own.observations().is_empty(), "{}", own.report());
	assert!(
		matches!(
			attributed_as(&own, ReadStatus::QUERY_STALLED),
			Attribution::Unknown(_)
		),
		"{}",
		own.report()
	);
	let report = other.report();
	assert!(
		matches!(
			other.observations().as_slice(),
			[Observation::ClockExpired {
				check: ExpiryCheck::TimedOperation,
				status: ReadStatus::QUERY_STALLED,
				..
			}]
		),
		"exactly its own expiry: {report}"
	);
}
