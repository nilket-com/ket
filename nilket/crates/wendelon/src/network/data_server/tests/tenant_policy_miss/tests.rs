//! Wendelon ADR 0129: a tenant applied on a member after that member's last tenant policy
//! refresh is admitted from the member's applied state, inside the refresh interval.
//! - The order is staged and witnessed, not timed: the periodic refresh is stopped, the cache
//!   is refreshed, the tenant is created, its creation is read back as applied on this member,
//!   and only then is the request issued, with the cache still fresh and still without it.
//! - Reads and writes share the lookup: the point-read handler and a table write are both
//!   admitted, and the write's local charge lands on the admitted entry.
//! - A tenant this member has not applied is still refused, keeps nothing in the cache and
//!   causes no refresh. Suspended still reads and refuses writes as suspended.
//! - A refresh from an earlier applied state does not replace a later entry or its charge.
//! - Two requests around one miss, in both orders: a miss that lands after a charged write keeps
//!   the charge (the quota it filled refuses the next write), and a miss that reads an applied
//!   state already holding that write counts it once (a write the quota has room for is
//!   admitted), all before any refresh.
use crate::consensus::WendelonRequest;
use crate::consensus::core::TenantLifecycleState;
use crate::integration::compute::{
	COMPUTE_STORAGE_CONTRACT_VERSION, SchemaGeneration, SchemaIntentId, SchemaIntentOrigin,
	SchemaMutationKind, SchemaObjectKind, SchemaObjectRef, SchemaUpdateEnvelope,
	encode_schema_update_envelope_v1,
};
use crate::network::data_server::recover_rwlock_read;
use crate::network::data_server::recover_rwlock_write;
use crate::network::data_server::tests::{
	append_only_table_descriptor, bootstrap_tempdir, shutdown_lease_node, simple_read_meta,
	single_key_batch, typed_table_batch, typed_table_meta,
};
use crate::network::traits::DataRing;
use crate::node::{NodeBootstrapConfig, WendelonNode};
use crate::schema::{
	Consistency as SchemaConsistency, Identity, ReadStatus, TableSchemaDescriptor, TenantId,
	WriteStatus, encode_table_schema_descriptor_v1,
};
use std::time::{Duration, Instant};

/// A single-node store whose periodic tenant policy refresh is stopped: the cache then
/// refreshes only when a request finds it older than the interval.
async fn node(id: u32, tag: &str) -> (crate::test_support::TestDir, WendelonNode) {
	let dir = bootstrap_tempdir(tag);
	let node = WendelonNode::bootstrap_single_node(NodeBootstrapConfig::dev(
		id,
		dir.to_path_buf(),
		"127.0.0.1:0".into(),
	))
	.await
	.unwrap();
	let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
	while node.raft.current_leader().await != Some(node.local_node.id) {
		assert!(
			tokio::time::Instant::now() < deadline,
			"leader wait expired"
		);
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	node.data_server
		.refresh_leases_once(&node.ring, &*node.clock, 60_000)
		.await;
	node.handles.tenant_policy_reconciler.abort();
	(dir, node)
}

async fn create_table(
	node: &WendelonNode,
	tenant_id: TenantId,
	descriptor: &TableSchemaDescriptor,
) {
	let envelope = SchemaUpdateEnvelope {
		contract_version: COMPUTE_STORAGE_CONTRACT_VERSION,
		origin: SchemaIntentOrigin::ComputeClient,
		tenant_id,
		object: SchemaObjectRef {
			kind: SchemaObjectKind::Table,
			namespace: descriptor.namespace.clone(),
			name: descriptor.table_name.clone(),
		},
		expected_generation: SchemaGeneration::ZERO,
		requested_generation: SchemaGeneration::new(descriptor.schema_generation),
		intent_id: SchemaIntentId::new([tenant_id.get() as u8; 16]),
		mutation: SchemaMutationKind::Create,
		payload: encode_table_schema_descriptor_v1(descriptor).unwrap(),
	};
	node.raft
		.client_write(WendelonRequest::SchemaUpdate(
			encode_schema_update_envelope_v1(&envelope).unwrap(),
		))
		.await
		.unwrap();
}

/// The cache's last refresh and whether it holds `tenant`.
fn cache(node: &WendelonNode, tenant: TenantId) -> (Instant, bool) {
	let guard = recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache");
	(
		guard.last_refresh.expect("refreshed"),
		guard.policies.contains_key(&tenant),
	)
}

async fn applied(node: &WendelonNode, tenant: TenantId) -> Option<TenantLifecycleState> {
	node.state_machine
		.read_state(move |state| state.tenants.get(&tenant).map(|record| record.state))
		.await
}

/// Stages the order under test and returns the tenant and the refresh it was staged against:
/// the cache is refreshed; then a new tenant (with its table when `descriptor` is given) is
/// created; then its creation is witnessed applied on this member; and the cache is still
/// that refresh, without the tenant, with more than half its interval left. A slow machine
/// retries with a new tenant rather than weakening the premise.
async fn staged(
	node: &WendelonNode,
	first: u64,
	descriptor: Option<&TableSchemaDescriptor>,
	then: impl AsyncFn(&WendelonNode, TenantId),
) -> (TenantId, Instant) {
	let interval = node.data_server.tenant_cache_refresh_interval;
	for attempt in 0..40 {
		let tenant = TenantId::new(first + attempt);
		node.data_server.sync_tenant_policy_cache_once().await;
		node.create_tenant(tenant, u64::MAX, 1).await.unwrap();
		if let Some(descriptor) = descriptor {
			create_table(node, tenant, descriptor).await;
		}
		then(node, tenant).await;
		assert!(
			applied(node, tenant).await.is_some(),
			"witness: applied here"
		);
		let (refreshed, cached) = cache(node, tenant);
		assert!(
			!cached,
			"premise: nothing refreshed the cache after the creation"
		);
		if refreshed.elapsed() < interval / 2 {
			return (tenant, refreshed);
		}
	}
	panic!("the premise was never staged inside the interval");
}

fn read_meta(tenant: TenantId) -> crate::schema::ReadRequestMeta {
	let mut meta = simple_read_meta(1);
	meta.tenant_id = tenant;
	meta.key_identity = Identity::blake3_tenant(tenant, b"k");
	meta.consistency = SchemaConsistency::SERIALIZABLE;
	meta
}

#[tokio::test]
async fn a_read_for_a_tenant_applied_after_the_last_refresh_is_admitted_inside_the_interval() {
	let (_dir, node) = node(49, "tenant-policy-miss-read").await;
	let interval = node.data_server.tenant_cache_refresh_interval;
	let (tenant, refreshed) = staged(&node, 200, None, async |_, _| {}).await;
	assert_eq!(
		applied(&node, tenant).await,
		Some(TenantLifecycleState::Active)
	);
	let (response, _) = node
		.data_server
		.read(read_meta(tenant), single_key_batch())
		.await
		.unwrap();
	let (after, cached) = cache(&node, tenant);
	eprintln!(
		"ADR0129 read: {tenant:?} applied Active, cache refreshed {:?} before the read (interval {interval:?}) without it -> {:?}; refreshed again {}, entry now cached {cached}",
		refreshed.elapsed(),
		response.status,
		after != refreshed
	);
	assert_eq!(after, refreshed, "premise: the answer came with no refresh");
	assert_ne!(
		response.status,
		ReadStatus::TENANT_UNAVAILABLE,
		"a tenant this member has applied is not unavailable on it"
	);
	assert!(cached, "the admitted entry answers later calls");
	shutdown_lease_node(node).await;
}

#[tokio::test]
async fn a_write_for_such_a_tenant_is_admitted_and_its_charge_lands_on_the_entry() {
	let (_dir, node) = node(50, "tenant-policy-miss-write").await;
	let descriptor = append_only_table_descriptor();
	let (tenant, refreshed) = staged(&node, 300, Some(&descriptor), async |_, _| {}).await;
	let mut meta = typed_table_meta(&descriptor, 1);
	meta.tenant_id = tenant;
	meta.parent_write_id.sequence_no = 129_001;
	let (response, _) = node
		.data_server
		.table_write(meta, typed_table_batch(vec![7]))
		.await
		.unwrap();
	let entry = recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
		.policies
		.get(&tenant)
		.copied();
	let applied_used = node
		.state_machine
		.read_state(move |state| state.tenants.get(&tenant).map(|record| record.used_bytes))
		.await;
	eprintln!(
		"ADR0129 write: {tenant:?} -> {:?}; entry {entry:?}; applied used_bytes {applied_used:?}; cache refreshed again {}",
		response.write.status,
		cache(&node, tenant).0 != refreshed
	);
	assert_eq!(
		response.write.status,
		WriteStatus::OK,
		"a tenant this member has applied takes its write"
	);
	let entry = entry.expect("the admitted entry");
	if cache(&node, tenant).0 == refreshed {
		// No refresh replaced the entry: it carries this write's anticipated bytes and size.
		assert!(
			entry.used_bytes > 0 && entry.mean_write_size_bytes > 1,
			"the committed write's charge lands on the admitted entry: {entry:?}"
		);
	}
	shutdown_lease_node(node).await;
}

#[tokio::test]
async fn a_tenant_this_member_has_not_applied_is_refused_and_leaves_nothing() {
	let (_dir, node) = node(51, "tenant-policy-miss-unknown").await;
	let mut witnessed = 0;
	for round in 0..20u64 {
		node.data_server.sync_tenant_policy_cache_once().await;
		let before = {
			let guard =
				recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache");
			(guard.last_refresh, guard.policies.len())
		};
		for unknown in 0..50u64 {
			let tenant = TenantId::new(900_000 + round * 100 + unknown);
			assert_eq!(applied(&node, tenant).await, None);
			let (response, _) = node
				.data_server
				.read(read_meta(tenant), single_key_batch())
				.await
				.unwrap();
			assert_eq!(response.status, ReadStatus::TENANT_UNAVAILABLE);
		}
		let after = {
			let guard =
				recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache");
			assert!(
				guard.policies.keys().all(|tenant| tenant.get() < 900_000),
				"no entry is kept for a tenant that does not exist"
			);
			(guard.last_refresh, guard.policies.len())
		};
		assert_eq!(after.1, before.1, "the cache holds what it held");
		if after.0 == before.0 {
			// Fifty misses for fifty distinct unknown ids, and the cache was not rebuilt.
			witnessed += 1;
		}
	}
	eprintln!(
		"ADR0129 unknown ids: 20 rounds of 50 distinct ids, {witnessed} rounds with no refresh at all"
	);
	assert!(
		witnessed > 0,
		"a stream of unknown ids does not rebuild the cache"
	);
	shutdown_lease_node(node).await;
}

/// A tenant created and then suspended after this member's last refresh: its read misses, is
/// held at the miss and admitted there from the applied state (a suspended tenant reads), and a
/// write for it is then refused as suspended. Staged with the cache held fresh, not timed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_suspended_tenant_admitted_on_a_miss_reads_and_refuses_writes_as_suspended() {
	let (_dir, node) = node(52, "tenant-policy-miss-suspended").await;
	let descriptor = append_only_table_descriptor();
	let tenant = TenantId::new(400);
	let suspended = suspended_around_a_miss(&node, &descriptor, tenant, Duration::ZERO, false)
		.await
		.unwrap_or_else(|outcome| panic!("the order did not run: {outcome}"));
	eprintln!("ADR0129 suspended: {suspended:?}");
	assert_eq!(
		suspended.read,
		ReadStatus::KEY_NOT_FOUND,
		"the staged read's answer"
	);
	assert_eq!(suspended.write, WriteStatus::TENANT_SUSPENDED);
	assert_eq!(suspended.entry.state, TenantLifecycleState::Suspended);
	assert_eq!(
		cache(&node, tenant).0,
		suspended.refreshed,
		"no refresh throughout"
	);
	shutdown_lease_node(node).await;
}

#[tokio::test]
async fn a_refresh_from_an_earlier_applied_state_keeps_a_later_entry_and_its_charge() {
	let (_dir, node) = node(53, "tenant-policy-miss-refresh").await;
	let (tenant, _) = staged(&node, 500, None, async |_, _| {}).await;
	node.data_server
		.read(read_meta(tenant), single_key_batch())
		.await
		.unwrap();
	// The entry as a miss admits it, then marked as read at a later applied index than any
	// refresh's snapshot can have, with a local charge on it.
	let admitted = {
		let mut guard =
			recover_rwlock_write(&node.data_server.tenant_policy_cache, "tenant_policy_cache");
		let entry = guard.policies.get_mut(&tenant).expect("admitted");
		let admitted = *entry;
		entry.applied_index = Some(u64::MAX);
		entry.used_bytes = 4_096;
		entry.mean_write_size_bytes = 512;
		admitted
	};
	assert!(
		admitted.applied_index.is_some(),
		"an entry records its index"
	);
	node.data_server.sync_tenant_policy_cache_once().await;
	let kept = *recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
		.policies
		.get(&tenant)
		.unwrap();
	assert_eq!(
		(
			kept.applied_index,
			kept.used_bytes,
			kept.mean_write_size_bytes
		),
		(Some(u64::MAX), 4_096, 512),
		"an earlier snapshot does not replace the later entry"
	);
	// The same entry at the refresh's own index or earlier is the refresh's to replace, with
	// its mean write size carried as before.
	recover_rwlock_write(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
		.policies
		.get_mut(&tenant)
		.unwrap()
		.applied_index = admitted.applied_index;
	node.data_server.sync_tenant_policy_cache_once().await;
	let replaced =
		*recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
			.policies
			.get(&tenant)
			.unwrap();
	eprintln!("ADR0129 refresh: admitted {admitted:?} kept {kept:?} replaced {replaced:?}");
	assert_eq!(
		(replaced.used_bytes, replaced.mean_write_size_bytes),
		(0, 512),
		"the applied state's bytes, the entry's mean write size"
	);
	assert!(replaced.applied_index >= admitted.applied_index);
	shutdown_lease_node(node).await;
}

/// How long one step of a staging may take before the staging says where it stopped. Far
/// above anything a loaded machine needs for one single-node request or apply, and far below
/// a harness timeout. It names a stall; it is not evidence that an order ran.
const STAGE_BOUND: Duration = Duration::from_secs(60);

/// How a staging ended when it did not run the order under test.
#[derive(Debug, PartialEq)]
enum Outcome {
	/// Witnessed in full: a request ended properly, with the answer expected of it, without
	/// reaching the miss, while the cache was refreshed to a new stamp and holds the tenant;
	/// and whatever else the staging had started was released and ended properly too.
	AnsweredByARefresh(String),
	/// Anything else, at the stage it names.
	Failed(String),
}

impl std::fmt::Display for Outcome {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::AnsweredByARefresh(what) => write!(f, "answered by a refresh: {what}"),
			Self::Failed(stage) => write!(f, "{stage}"),
		}
	}
}

/// What a request that ended without reaching the miss says about its staging: how its task
/// ended, then what its own check made of its answer.
type EndedEarly = Result<Result<(), String>, String>;

/// Only one thing makes a request that never missed a hit: it ended properly, its answer is
/// the one expected, and the cache was refreshed since the staging (a new, real stamp) and
/// holds the tenant. A task that panicked or was cancelled, a request that failed, an answer
/// that is not the expected one, or no refresh to explain it, is a failure at this stage.
fn finished_without_a_miss(
	what: &str,
	ended: EndedEarly,
	staged: Instant,
	cache_now: (Option<Instant>, bool),
) -> Outcome {
	match ended {
		Err(abnormal) => {
			Outcome::Failed(format!("stage: {what} never reached the miss: {abnormal}"))
		}
		Ok(Err(answer)) => {
			Outcome::Failed(format!("stage: {what} never reached the miss and {answer}"))
		}
		Ok(Ok(())) => {
			let (stamp, installed) = cache_now;
			let refreshed = stamp.is_some_and(|stamp| stamp != staged && stamp <= Instant::now());
			if refreshed && installed {
				Outcome::AnsweredByARefresh(format!("{what} finished without reaching the miss"))
			} else {
				Outcome::Failed(format!(
					"stage: {what} finished without reaching the miss and no refresh explains it (refreshed since the staging: {refreshed}; the tenant in the cache: {installed})"
				))
			}
		}
	}
}

/// How a wait for a request to be held ended otherwise.
enum Early {
	/// The request ended instead.
	Finished(EndedEarly),
	/// The wait ran out, or its pause was gone. The request's task has been aborted and
	/// reaped, and the stage says so.
	Stage(String),
}

/// The one answer the staged write may give: OK.
fn staged_write_status(status: WriteStatus) -> Result<(), String> {
	if status == WriteStatus::OK {
		Ok(())
	} else {
		Err(format!("was answered {status:?}"))
	}
}

/// The one answer the staged read may give. It reads the key `k`, which no staging writes,
/// for a tenant this member has applied: KEY_NOT_FOUND. Any other status, a refusal such as
/// BACKPRESSURED among them, is not the staged read's answer, held or not.
fn staged_read_status(status: ReadStatus) -> Result<(), String> {
	if status == ReadStatus::KEY_NOT_FOUND {
		Ok(())
	} else {
		Err(format!("was answered {status:?}"))
	}
}

/// A spawned request, owned until its task is gone. What that guarantees, exactly:
/// - awaited to its end within a bound, its answer is checked by `check`;
/// - when a wait for it runs out, its task is aborted and then awaited for the same bound
///   again. If it is gone by then, the stage says "aborted and reaped". If it is not, the
///   stage says "aborted and NOT reaped within the bound": the task has been told to stop
///   and is no longer owned, and that report is the failure;
/// - dropped while still running (a panic in the test), its task is aborted and not
///   awaited: a destructor cannot wait.
struct Request<T> {
	what: &'static str,
	task: Option<tokio::task::JoinHandle<T>>,
	/// Whether its answer is the one this request is expected to give.
	check: Box<dyn Fn(&T) -> Result<(), String>>,
}

impl<T> Drop for Request<T> {
	fn drop(&mut self) {
		if let Some(task) = &self.task {
			task.abort();
		}
	}
}

impl<T: Send + 'static> Request<T> {
	fn spawn<F, C>(what: &'static str, request: F, check: C) -> Self
	where
		F: std::future::Future<Output = T> + Send + 'static,
		C: Fn(&T) -> Result<(), String> + 'static,
	{
		Self {
			what,
			task: Some(tokio::spawn(request)),
			check: Box::new(check),
		}
	}

	/// Aborts the task and waits up to `bound` for it to be gone, and says which happened.
	/// Either way the task is no longer owned afterwards.
	async fn abort_and_reap(&mut self, bound: Duration) -> &'static str {
		let Some(task) = self.task.take() else {
			return "its task had ended";
		};
		task.abort();
		match tokio::time::timeout(bound, task).await {
			Ok(_) => "its task was aborted and reaped",
			Err(_) => "its task was aborted and NOT reaped within the bound",
		}
	}

	/// Waits until this request is held at the miss and returns its resume handle. If the
	/// request ends instead, that end is returned, checked. If neither happens within
	/// `bound`, the task is aborted and reaped and the stage is returned.
	async fn held_at_the_miss(
		&mut self,
		armed: &mut crate::network::data_server::tenant_policy::miss_pause::Armed,
		bound: Duration,
	) -> Result<tokio::sync::oneshot::Sender<()>, Early> {
		let what = self.what;
		let task = self.task.as_mut().expect("the request is running");
		let waited = tokio::select! {
			biased;
			resume = armed.arrived.recv() => Some(Ok(resume)),
			joined = task => Some(Err(joined)),
			() = tokio::time::sleep(bound) => None,
		};
		match waited {
			Some(Ok(Some(resume))) => Ok(resume),
			Some(Ok(None)) => {
				let reaped = self.abort_and_reap(bound).await;
				Err(Early::Stage(format!(
					"stage: the pause {what} was staged behind is gone; {reaped}"
				)))
			}
			Some(Err(joined)) => {
				self.task = None;
				Err(Early::Finished(match joined {
					Ok(answer) => Ok((self.check)(&answer)),
					Err(error) => Err(format!("its task ended abnormally: {error}")),
				}))
			}
			None => {
				let reaped = self.abort_and_reap(bound).await;
				Err(Early::Stage(format!(
					"stage: {what} neither reached the miss nor finished within {bound:?}; {reaped}"
				)))
			}
		}
	}

	/// The request's answer, once its task has ended properly within `bound` with the answer
	/// expected of it. Otherwise the stage; a task that ran out of time is aborted and reaped.
	async fn finished(mut self, bound: Duration) -> Result<T, String> {
		let what = self.what;
		let task = self.task.as_mut().expect("the request is running");
		match tokio::time::timeout(bound, task).await {
			Ok(joined) => {
				self.task = None;
				let answer = joined
					.map_err(|error| format!("stage: {what}'s task ended abnormally: {error}"))?;
				(self.check)(&answer).map_err(|answer| format!("stage: {what} {answer}"))?;
				Ok(answer)
			}
			Err(_) => {
				let reaped = self.abort_and_reap(bound).await;
				Err(format!(
					"stage: {what} did not finish within {bound:?}; {reaped}"
				))
			}
		}
	}
}

/// Holds `request` at the miss, or says how its staging ends.
async fn hold<T: Send + 'static>(
	request: &mut Option<Request<T>>,
	armed: &mut crate::network::data_server::tenant_policy::miss_pause::Armed,
	staged: Instant,
	cache_now: impl Fn() -> (Option<Instant>, bool),
) -> Result<tokio::sync::oneshot::Sender<()>, Outcome> {
	let owned = request.as_mut().expect("the request was spawned");
	let what = owned.what;
	match owned.held_at_the_miss(armed, STAGE_BOUND).await {
		Ok(resume) => Ok(resume),
		Err(early) => {
			// Its task is gone either way: nothing of it is left to own.
			*request = None;
			Err(match early {
				Early::Finished(ended) => finished_without_a_miss(what, ended, staged, cache_now()),
				Early::Stage(stage) => Outcome::Failed(stage),
			})
		}
	}
}

/// One step of a staging, bounded and named.
async fn within<F: std::future::Future>(what: &str, step: F) -> Result<F::Output, Outcome> {
	tokio::time::timeout(STAGE_BOUND, step).await.map_err(|_| {
		Outcome::Failed(format!(
			"stage: {what} did not finish within {STAGE_BOUND:?}"
		))
	})
}

/// Everything one staging holds: its pause, its two requests and the resume handles it has
/// taken. Whatever is still here when the staging ends is released and reaped.
struct Staging<W, R> {
	armed: Option<crate::network::data_server::tenant_policy::miss_pause::Armed>,
	write: Option<Request<W>>,
	read: Option<Request<R>>,
	resume_write: Option<tokio::sync::oneshot::Sender<()>>,
	resume_read: Option<tokio::sync::oneshot::Sender<()>>,
}

impl<W: Send + 'static, R: Send + 'static> Staging<W, R> {
	/// On every way out that returns (not a panic): the pause is disarmed and the handles
	/// taken are dropped, which resumes what they held. Each request still owned is then
	/// waited for, up to the stage bound, to a proper end with its expected answer. One that
	/// ends otherwise is reported with its stage; one that does not end is aborted and waited
	/// for once more, and is reported as reaped or as NOT reaped within the bound. Returns
	/// those reports, or nothing when everything ended properly: any report fails the
	/// staging, whatever it had found before.
	async fn release_and_reap(&mut self) -> Option<String> {
		self.armed = None;
		self.resume_write = None;
		self.resume_read = None;
		let mut left = Vec::new();
		if let Some(request) = self.write.take()
			&& let Err(stage) = request.finished(STAGE_BOUND).await
		{
			left.push(format!("released: {stage}"));
		}
		if let Some(request) = self.read.take()
			&& let Err(stage) = request.finished(STAGE_BOUND).await
		{
			left.push(format!("released: {stage}"));
		}
		(!left.is_empty()).then(|| left.join("; "))
	}
}

/// What one staging observed: the entry after the write, the entry after the read, the read's
/// status, the tenant with a write meta to issue more writes from, and the refresh it was
/// staged against.
type Staged = (
	super::super::tenant_policy::CachedTenantPolicy,
	super::super::tenant_policy::CachedTenantPolicy,
	ReadStatus,
	TenantId,
	crate::schema::TableWriteRequestMeta,
	Instant,
);

/// One staging of two requests around a miss for one tenant, on a member whose cache was
/// refreshed before the tenant existed. `quota` is the tenant's; `first_held` is the request
/// that misses first and is held: `Held::Write` holds a write and then a read behind an
/// unrelated apply, and resumes the write first; `Held::Read` holds a read, then lets a write
/// run to its commit before the read resumes.
///
/// The order does not depend on how fast the machine is. A request refreshes the cache on
/// demand once the refresh interval has passed, and a refreshed cache holds the tenant, so
/// the request is a hit and never reaches the miss. The interval is 100 ms, and the staging
/// between this fixture's own refresh and its requests (two or three applies) can take longer
/// than that on a loaded machine. So the cache is held fresh for the staging: its last
/// refresh is set forward, which keeps the on-demand refresh from running. The witness is
/// unchanged and exact: any refresh at all replaces that instant. With the cache held fresh
/// the order runs at once, or the staging fails at the stage it names; it is not retried.
///
/// Every step is bounded and named. The requests are owned until their tasks are gone, and
/// on every way out the pause is disarmed, what was held is released, and each request ends
/// properly with its expected answer or is aborted and reaped.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Held {
	Write,
	Read,
}

/// Where a control lets the cache's interval run out, so that the next request refreshes it
/// on demand: the boundary at which a slow machine's refresh used to end the old fixture in
/// an endless wait.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Expire {
	Never,
	BeforeTheFirstRequest,
	BeforeTheSecondRequest,
}

/// Holds the cache fresh from now on: no request refreshes it on demand. Returns the instant
/// a refresh would replace.
fn hold_the_cache_fresh(node: &WendelonNode) -> Instant {
	let held = Instant::now() + Duration::from_secs(3_600);
	recover_rwlock_write(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
		.last_refresh = Some(held);
	held
}

/// Lets the cache's interval run out now: the next request refreshes it on demand.
fn expire_the_cache(node: &WendelonNode) {
	recover_rwlock_write(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
		.last_refresh = None;
}

/// The cache's last refresh, if it has one, and whether it holds `tenant`.
fn cache_now(node: &WendelonNode, tenant: TenantId) -> (Option<Instant>, bool) {
	let guard = recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache");
	(guard.last_refresh, guard.policies.contains_key(&tenant))
}

async fn two_requests_around_a_miss(
	node: &WendelonNode,
	descriptor: &TableSchemaDescriptor,
	attempt: u64,
	quota: u64,
	first_held: Held,
	expire: Expire,
) -> Result<Staged, Outcome> {
	use crate::network::data_server::tenant_policy::miss_pause;
	let failed = |stage: String| Outcome::Failed(stage);
	let entry_of = |tenant: TenantId| {
		recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
			.policies
			.get(&tenant)
			.copied()
	};
	let (tenant, other) = (TenantId::new(600 + attempt), TenantId::new(700 + attempt));
	let mut meta = typed_table_meta(descriptor, 1);
	meta.tenant_id = tenant;
	meta.parent_write_id.sequence_no = 129_100 + attempt;
	let write = || {
		let server = node.data_server.clone();
		Request::spawn(
			"the write",
			async move { server.table_write(meta, typed_table_batch(vec![1])).await },
			|answer| match answer {
				Ok((written, _)) => staged_write_status(written.write.status),
				Err(error) => Err(format!("failed: {error:?}")),
			},
		)
	};
	let read = || {
		let server = node.data_server.clone();
		Request::spawn(
			"the read",
			async move { server.read(read_meta(tenant), single_key_batch()).await },
			|answer| match answer {
				Ok((response, _)) => staged_read_status(response.status),
				Err(error) => Err(format!("failed: {error:?}")),
			},
		)
	};
	let mut staging = Staging {
		armed: None,
		write: None,
		read: None,
		resume_write: None,
		resume_read: None,
	};
	let staged: Result<Staged, Outcome> = async {
		within(
			"the staging's own refresh",
			node.data_server.sync_tenant_policy_cache_once(),
		)
		.await?;
		let refreshed = hold_the_cache_fresh(node);
		within("creating the tenant", node.create_tenant(tenant, quota, 1))
			.await?
			.map_err(|error| failed(format!("stage: creating the tenant failed: {error:?}")))?;
		within("creating its table", create_table(node, tenant, descriptor)).await?;
		if within("reading the tenant's applied state", applied(node, tenant))
			.await?
			.is_none()
		{
			return Err(failed("stage: witness: the tenant is not applied here".into()));
		}
		if cache_now(node, tenant) != (Some(refreshed), false) {
			return Err(failed(
				"stage: premise: a refresh happened during the staging, or the cache has seen the tenant".into(),
			));
		}
		staging.armed = Some(miss_pause::arm(node.local_node.id, tenant));
		// The first request, held at its miss; then the second, held at its own. Either may
		// end the staging here; what it leaves is released and reaped below.
		let first_expires = expire == Expire::BeforeTheFirstRequest;
		let second_expires = expire == Expire::BeforeTheSecondRequest;
		match first_held {
			Held::Write => {
				if first_expires {
					expire_the_cache(node);
				}
				staging.write = Some(write());
				staging.resume_write = Some(
					hold(
						&mut staging.write,
						staging.armed.as_mut().expect("armed"),
						refreshed,
						|| cache_now(node, tenant),
					)
					.await?,
				);
				// An unrelated apply moves the member's applied index on, while the write
				// is held.
				within(
					"the unrelated apply behind the held write",
					node.create_tenant(other, u64::MAX, 1),
				)
				.await?
				.map_err(|error| failed(format!("stage: the unrelated apply failed: {error:?}")))?;
				if second_expires {
					expire_the_cache(node);
				}
				staging.read = Some(read());
				staging.resume_read = Some(
					hold(
						&mut staging.read,
						staging.armed.as_mut().expect("armed"),
						refreshed,
						|| cache_now(node, tenant),
					)
					.await?,
				);
			}
			Held::Read => {
				if first_expires {
					expire_the_cache(node);
				}
				staging.read = Some(read());
				staging.resume_read = Some(
					hold(
						&mut staging.read,
						staging.armed.as_mut().expect("armed"),
						refreshed,
						|| cache_now(node, tenant),
					)
					.await?,
				);
				if second_expires {
					expire_the_cache(node);
				}
				staging.write = Some(write());
				staging.resume_write = Some(
					hold(
						&mut staging.write,
						staging.armed.as_mut().expect("armed"),
						refreshed,
						|| cache_now(node, tenant),
					)
					.await?,
				);
			}
		}
		// Both are held and neither has read the applied state. The pause is disarmed:
		// nothing else is to be held. The two handles taken above still hold their requests.
		staging.armed = None;
		if entry_of(tenant).is_some() {
			return Err(failed(
				"stage: premise: an entry was placed while both requests were held".into(),
			));
		}

		staging
			.resume_write
			.take()
			.expect("taken above")
			.send(())
			.map_err(|()| failed("stage: the held write was gone before it was resumed".into()))?;
		// `finished` has checked it: the write ended properly and was answered OK.
		let _written = staging
			.write
			.take()
			.expect("spawned above")
			.finished(STAGE_BOUND)
			.await
			.map_err(failed)?;
		let Some(charged) = entry_of(tenant) else {
			return Err(failed("stage: the resumed write placed no entry".into()));
		};
		// The read is still held here: a stall in this witness ends at its bound, and the
		// held read is then released and reaped like everything else.
		let applied_used = within(
			"reading the applied bytes behind the held read",
			node.state_machine.read_state(move |state| {
				state.tenants.get(&tenant).map(|record| record.used_bytes)
			}),
		)
		.await?;
		if !(charged.used_bytes > 0 && applied_used == Some(charged.used_bytes)) {
			return Err(failed(format!(
				"stage: witness: the write is not charged in the cache and applied alike: {charged:?}, applied {applied_used:?}"
			)));
		}

		staging
			.resume_read
			.take()
			.expect("taken above")
			.send(())
			.map_err(|()| failed("stage: the held read was gone before it was resumed".into()))?;
		let answered = staging
			.read
			.take()
			.expect("spawned above")
			.finished(STAGE_BOUND)
			.await
			.map_err(failed)?;
		let status = match &answered {
			Ok((response, _)) => response.status,
			Err(_) => unreachable!("a failed read is not a finished one"),
		};
		let Some(after) = entry_of(tenant) else {
			return Err(failed("stage: no entry after the resumed read".into()));
		};
		if cache_now(node, tenant).0 != Some(refreshed) {
			return Err(failed(
				"stage: a refresh happened although the cache was held fresh".into(),
			));
		}
		Ok((charged, after, status, tenant, meta, refreshed))
	}
	.await;
	// On every way out, nothing of this staging is left held or running.
	match (staged, staging.release_and_reap().await) {
		(staged, None) => staged,
		(Ok(_), Some(left)) => Err(Outcome::Failed(left)),
		(Err(outcome), Some(left)) => Err(Outcome::Failed(format!("{outcome}; and {left}"))),
	}
}

/// Both requests miss before either reads the applied state: a write, then (after an unrelated
/// apply) a read. The write resumes, is admitted, commits and is charged; the read resumes and
/// meets the write's entry. The charge must survive it: the bytes and the mean write size are
/// the write's, and the quota the write filled refuses the next write, before any refresh.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_miss_that_lands_after_a_charged_write_keeps_the_charge() {
	let (_dir, node) = node(54, "tenant-policy-miss-charge").await;
	let descriptor = append_only_table_descriptor();
	// A quota one write fills.
	let (charged, after, read, tenant, meta, refreshed) =
		two_requests_around_a_miss(&node, &descriptor, 0, 2_000, Held::Write, Expire::Never)
			.await
			.unwrap_or_else(|outcome| panic!("the order did not run: {outcome}"));
	let mut again = meta;
	again.parent_write_id.sequence_no = 129_200;
	let (second, _) = node
		.data_server
		.table_write(again, typed_table_batch(vec![2]))
		.await
		.unwrap();
	assert_eq!(cache(&node, tenant).0, refreshed, "no refresh throughout");
	eprintln!(
		"ADR0129 charge kept: the write's entry {charged:?}; after the later miss {after:?}; read {read:?}; the next write {:?}; no refresh throughout",
		second.write.status
	);
	assert_eq!(read, ReadStatus::KEY_NOT_FOUND, "the staged read's answer");
	assert_eq!(
		(after.used_bytes, after.mean_write_size_bytes),
		(charged.used_bytes, charged.mean_write_size_bytes),
		"the later miss keeps the charge and the mean write size"
	);
	assert_eq!(
		second.write.status,
		WriteStatus::QUOTA_EXCEEDED,
		"the quota the write filled refuses the next write"
	);
	shutdown_lease_node(node).await;
}

/// The complementary order: a read misses and is held before it reads the applied state; a
/// write then misses, is admitted, commits and is charged, in the cache and in the applied
/// state; the read resumes and reads an applied state that already includes that write. The
/// charge must be counted once: with a quota that has room for a second write, the second
/// write is admitted, and the third, which the quota has no room for, is refused, all before
/// any refresh.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_miss_that_reads_an_already_applied_write_counts_its_charge_once() {
	let (_dir, node) = node(55, "tenant-policy-miss-once").await;
	let descriptor = append_only_table_descriptor();
	// A quota with room for the first write and a second, and none for a third.
	let (charged, after, read, tenant, meta, refreshed) =
		two_requests_around_a_miss(&node, &descriptor, 0, 4_000, Held::Read, Expire::Never)
			.await
			.unwrap_or_else(|outcome| panic!("the order did not run: {outcome}"));
	let mut statuses = Vec::new();
	for extra in 1..=2u64 {
		let mut more = meta;
		more.parent_write_id.sequence_no = 129_300 + extra;
		let (response, _) = node
			.data_server
			.table_write(more, typed_table_batch(vec![extra as i64 + 1]))
			.await
			.unwrap();
		statuses.push(response.write.status);
	}
	assert_eq!(cache(&node, tenant).0, refreshed, "no refresh throughout");
	eprintln!(
		"ADR0129 charge once: the write's entry {charged:?}; after the miss that read it applied {after:?}; read {read:?}; the next two writes {statuses:?}; no refresh throughout"
	);
	assert_eq!(read, ReadStatus::KEY_NOT_FOUND, "the staged read's answer");
	assert_eq!(
		after.used_bytes, charged.used_bytes,
		"the write's bytes are counted once"
	);
	assert_eq!(
		statuses,
		vec![WriteStatus::OK, WriteStatus::QUOTA_EXCEEDED],
		"a write the quota has room for is admitted; the one it has no room for is refused"
	);
	shutdown_lease_node(node).await;
}

/// The boundary that used to end in an endless wait, made to happen: the cache's interval
/// runs out just before a request, so the request refreshes the cache, finds the tenant in it
/// and is answered without reaching the miss. In both orders and before either request, the
/// staging says which request that was, promptly, and only on the full witness: that request
/// ended properly with its expected answer, the cache carries a new stamp and holds the
/// tenant, and the request held before it was released and ended properly too. The pause is
/// disarmed, so it can be armed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_answered_by_a_refresh_ends_the_staging_at_once_and_holds_nothing() {
	use crate::network::data_server::tenant_policy::miss_pause;
	let (_dir, node) = node(56, "tenant-policy-miss-expired").await;
	let descriptor = append_only_table_descriptor();
	let cases = [
		(Held::Write, Expire::BeforeTheFirstRequest, "the write"),
		(Held::Write, Expire::BeforeTheSecondRequest, "the read"),
		(Held::Read, Expire::BeforeTheFirstRequest, "the read"),
		(Held::Read, Expire::BeforeTheSecondRequest, "the write"),
	];
	for (attempt, (first_held, expire, request)) in cases.into_iter().enumerate() {
		let started = Instant::now();
		let outcome = two_requests_around_a_miss(
			&node,
			&descriptor,
			attempt as u64,
			u64::MAX,
			first_held,
			expire,
		)
		.await;
		let took = started.elapsed();
		eprintln!("ADR0129 expired cache ({first_held:?}, {expire:?}): {outcome:?}; in {took:?}");
		assert_eq!(
			outcome.err(),
			Some(Outcome::AnsweredByARefresh(format!(
				"{request} finished without reaching the miss"
			))),
			"{first_held:?}, {expire:?}"
		);
		assert!(
			took < STAGE_BOUND,
			"{first_held:?}, {expire:?}: promptly, not at the bound: {took:?}"
		);
		// The refresh is on record: a real stamp, and the tenant in the cache.
		let tenant = TenantId::new(600 + attempt as u64);
		let (stamp, installed) = cache_now(&node, tenant);
		assert!(
			stamp.is_some_and(|stamp| stamp <= Instant::now()) && installed,
			"{first_held:?}, {expire:?}: refreshed, with the tenant"
		);
		// Nothing is left armed for this member and tenant.
		drop(miss_pause::arm(node.local_node.id, tenant));
	}
	shutdown_lease_node(node).await;
}

/// A request that ended without reaching the miss is a hit only on the full witness. Its task
/// panicking, the request failing, an answer that is not the expected one, or no refresh to
/// explain it, is a failure at that stage and is never called a hit: first on the decision
/// itself, then through real tasks waited for at a real pause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_witnessed_refresh_explains_a_request_that_never_missed() {
	use crate::network::data_server::tenant_policy::miss_pause;
	let staged = Instant::now() + Duration::from_secs(3_600);
	let fresh = Some(Instant::now());
	let decide = |ended: EndedEarly, cache_now| {
		finished_without_a_miss("the write", ended, staged, cache_now)
	};
	assert_eq!(
		decide(Ok(Ok(())), (fresh, true)),
		Outcome::AnsweredByARefresh("the write finished without reaching the miss".into())
	);
	for (case, ended, cache_now) in [
		(
			"its task panicked",
			Err("its task ended abnormally: task 7 panicked".to_owned()),
			(fresh, true),
		),
		(
			"the request failed",
			Ok(Err("failed: Other".to_owned())),
			(fresh, true),
		),
		(
			"an answer that is not the expected one",
			Ok(Err("was answered TENANT_UNAVAILABLE".to_owned())),
			(fresh, true),
		),
		(
			"no refresh: the staged stamp stands",
			Ok(Ok(())),
			(Some(staged), true),
		),
		("no refresh: no stamp at all", Ok(Ok(())), (None, true)),
		(
			"a refresh that did not install the tenant",
			Ok(Ok(())),
			(fresh, false),
		),
	] {
		let outcome = decide(ended, cache_now);
		eprintln!("ADR0129 never missed ({case}): {outcome}");
		assert!(matches!(outcome, Outcome::Failed(_)), "{case}: {outcome:?}");
	}

	// Through real tasks. The cache "was refreshed and holds the tenant" in each, so only
	// the request's own end stands between it and being called a hit.
	const BOUND: Duration = Duration::from_secs(30);
	let mut armed = miss_pause::arm(9_201, TenantId::new(9_301));
	let mut panics = Request::spawn(
		"a request that panics",
		async move {
			if Instant::now() <= staged {
				panic!("injected: the request's task panics");
			}
		},
		|()| Ok(()),
	);
	let mut fails = Request::spawn(
		"a request that fails",
		async { Err::<(), _>(std::io::Error::other("injected")) },
		|answer| {
			answer
				.as_ref()
				.map(|_| ())
				.map_err(|error| format!("failed: {error}"))
		},
	);
	let mut refused = Request::spawn(
		"a write that is refused",
		async { WriteStatus::TENANT_UNAVAILABLE },
		|status| staged_write_status(*status),
	);
	let mut backpressured = Request::spawn(
		"a read that is backpressured",
		async { ReadStatus::BACKPRESSURED },
		|status| staged_read_status(*status),
	);
	for (what, early) in [
		("panics", panics.held_at_the_miss(&mut armed, BOUND).await),
		("fails", fails.held_at_the_miss(&mut armed, BOUND).await),
		(
			"is refused",
			refused.held_at_the_miss(&mut armed, BOUND).await,
		),
		(
			"is backpressured",
			backpressured.held_at_the_miss(&mut armed, BOUND).await,
		),
	] {
		let Err(Early::Finished(ended)) = early else {
			panic!("a request that {what} ends; it is neither held nor timed out");
		};
		let outcome = finished_without_a_miss("the request", ended, staged, (fresh, true));
		eprintln!("ADR0129 never missed (a task that {what}): {outcome}");
		assert!(matches!(outcome, Outcome::Failed(_)), "{what}: {outcome:?}");
	}

	// The staged read's own validator, against a refreshed cache that holds the tenant: the
	// read's one answer makes it a hit, and a backpressured read is a failure that says its
	// status.
	for (status, expected) in [
		(
			ReadStatus::KEY_NOT_FOUND,
			Outcome::AnsweredByARefresh("the read finished without reaching the miss".into()),
		),
		(
			ReadStatus::BACKPRESSURED,
			Outcome::Failed(format!(
				"stage: the read never reached the miss and was answered {:?}",
				ReadStatus::BACKPRESSURED
			)),
		),
	] {
		let mut read = Request::spawn("the read", async move { status }, |status| {
			staged_read_status(*status)
		});
		let Err(Early::Finished(ended)) = read.held_at_the_miss(&mut armed, BOUND).await else {
			panic!("a read answered {status:?} ends; it is neither held nor timed out");
		};
		let outcome = finished_without_a_miss("the read", ended, staged, (fresh, true));
		eprintln!("ADR0129 never missed (the staged read answered {status:?}): {outcome}");
		assert_eq!(outcome, expected, "{status:?}");
	}
}

/// A wait that runs out does not leave its request running: the task is aborted and reaped
/// before the stage is returned, both while waiting for it to be held and while waiting for
/// it to finish; and a request dropped while running is aborted too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_wait_aborts_and_reaps_its_request() {
	use crate::network::data_server::tenant_policy::miss_pause;
	use std::sync::Arc;
	use std::sync::atomic::{AtomicBool, Ordering};
	struct Gone(Arc<AtomicBool>);
	impl Drop for Gone {
		fn drop(&mut self) {
			self.0.store(true, Ordering::SeqCst);
		}
	}
	// A request that never ends; `gone` turns true when its task's future is dropped.
	let never = |what: &'static str| {
		let gone = Arc::new(AtomicBool::new(false));
		let held = Gone(gone.clone());
		let request = Request::spawn(
			what,
			async move {
				let _held = held;
				std::future::pending::<()>().await;
			},
			|()| Ok(()),
		);
		(request, gone)
	};
	const SHORT: Duration = Duration::from_millis(200);
	let started = Instant::now();

	let mut armed = miss_pause::arm(9_202, TenantId::new(9_302));
	let (mut waiting, gone) = never("a request that never reaches the miss");
	let Err(Early::Stage(stage)) = waiting.held_at_the_miss(&mut armed, SHORT).await else {
		panic!("the wait ends at its bound");
	};
	eprintln!("ADR0129 expired wait: {stage}");
	assert!(
		stage.contains("neither reached the miss nor finished")
			&& stage.contains("its task was aborted and reaped"),
		"{stage}"
	);
	assert!(
		gone.load(Ordering::SeqCst) && waiting.task.is_none(),
		"reaped"
	);

	let (finishing, gone) = never("a request that never finishes");
	let stage = finishing
		.finished(SHORT)
		.await
		.expect_err("the wait ends at its bound");
	eprintln!("ADR0129 expired wait: {stage}");
	assert!(
		stage.contains("did not finish") && stage.contains("its task was aborted and reaped"),
		"{stage}"
	);
	assert!(gone.load(Ordering::SeqCst), "reaped");

	// Dropped while running, as a panic in a test drops it: aborted, and soon gone.
	let (dropped, gone) = never("a request dropped while running");
	drop(dropped);
	let deadline = Instant::now() + Duration::from_secs(30);
	while !gone.load(Ordering::SeqCst) {
		assert!(
			Instant::now() < deadline,
			"a dropped request's task is still running"
		);
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	assert!(started.elapsed() < Duration::from_secs(60));
}

/// Two pauses armed at once in one process, as tests that share a process arm them. Each
/// holds only the misses of its own member and tenant, in arrival order; a miss for another
/// member or tenant is not held; a pause that is dropped holds no later miss and resumes the
/// handles still queued in it, while a handle already taken holds until it is used or
/// dropped; the other pause is as it was; and the dropped pause's place can be armed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_armed_pauses_hold_only_their_own_misses() {
	use crate::network::data_server::tenant_policy::miss_pause;
	const BOUND: Duration = Duration::from_secs(30);
	let (one, other) = (TenantId::new(9_001), TenantId::new(9_002));
	let (here, there, elsewhere) = (9_101_u32, 9_102_u32, 9_103_u32);
	let mut first = miss_pause::arm(here, one);
	let mut second = miss_pause::arm(there, other);
	let miss = |node: u32, tenant: TenantId| tokio::spawn(miss_pause::missed(node, tenant));
	// Not held: another member, another tenant, and each pause's key crossed with the other's.
	for (node, tenant) in [(elsewhere, one), (here, other), (there, one)] {
		tokio::time::timeout(BOUND, miss(node, tenant))
			.await
			.unwrap_or_else(|_| panic!("a miss for {tenant:?} on {node} was held"))
			.unwrap();
	}
	// Held: three for the first pause, one for the second, each arriving at its own. Each
	// miss is started only after the one before it has arrived, so which handle belongs to
	// which miss is known, not a race between their tasks.
	let a = miss(here, one);
	let used = tokio::time::timeout(BOUND, first.arrived.recv())
		.await
		.expect("the first pause's first miss arrives")
		.unwrap();
	let b = miss(here, one);
	let taken = tokio::time::timeout(BOUND, first.arrived.recv())
		.await
		.expect("the first pause's second miss arrives")
		.unwrap();
	let c = miss(there, other);
	let third = tokio::time::timeout(BOUND, second.arrived.recv())
		.await
		.expect("the second pause's miss arrives")
		.unwrap();
	// The first pause's third handle is left queued in it: wait until it is there.
	let queued = miss(here, one);
	let deadline = Instant::now() + BOUND;
	while first.arrived.is_empty() {
		assert!(Instant::now() < deadline, "the third miss never arrived");
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	assert!(
		second.arrived.is_empty(),
		"the second pause got only its own"
	);
	assert!(
		!a.is_finished() && !b.is_finished() && !queued.is_finished() && !c.is_finished(),
		"held"
	);
	// Dropping the first pause resumes the handle still queued in it, and no more.
	used.send(()).unwrap();
	drop(first);
	for (task, what) in [
		(a, "the resumed miss"),
		(queued, "the miss queued in the pause"),
	] {
		tokio::time::timeout(BOUND, task)
			.await
			.unwrap_or_else(|_| panic!("{what} is still held"))
			.unwrap();
	}
	// The handle the test took still holds its miss, until it is dropped.
	tokio::time::sleep(Duration::from_millis(50)).await;
	assert!(
		!b.is_finished(),
		"a taken handle holds until its owner lets go"
	);
	drop(taken);
	tokio::time::timeout(BOUND, b)
		.await
		.expect("a dropped handle resumes its miss")
		.unwrap();
	// The second pause is as it was, and a miss for the dropped pause's key is no longer held.
	assert!(!c.is_finished(), "the other pause still holds its miss");
	tokio::time::timeout(BOUND, miss(here, one))
		.await
		.expect("a dropped pause holds nothing")
		.unwrap();
	third.send(()).unwrap();
	tokio::time::timeout(BOUND, c)
		.await
		.expect("the second pause's miss resumes")
		.unwrap();
	// The dropped pause's place can be armed again, while the other is still armed.
	drop(miss_pause::arm(here, one));
	drop(second);
}

/// What the suspended staging observed: the read's and then the write's answer, the entry the
/// read's miss placed, the instant a refresh would replace, and how long before the read this
/// member's last real refresh ran.
#[derive(Debug)]
struct Suspended {
	read: ReadStatus,
	write: WriteStatus,
	entry: super::super::tenant_policy::CachedTenantPolicy,
	refreshed: Instant,
	real_refresh_age: Duration,
}

/// The suspended order on a member whose cache was refreshed before the tenant existed: the
/// cache is refreshed and then held fresh; the tenant, its table and its suspension are
/// committed and witnessed applied here as Suspended; after `delay` the cache is witnessed
/// unchanged and without the tenant; the read is held at its miss with no entry placed, and
/// resumed; its answer, the entry its miss placed and the unchanged refresh are witnessed; and
/// then the write is issued. With `expire` the interval runs out just before the read, which
/// is then answered by a refresh and never reaches the miss: the staging says so. Every step
/// is bounded and named; nothing is retried, and on every way out what was held is released
/// and reaped.
async fn suspended_around_a_miss(
	node: &WendelonNode,
	descriptor: &TableSchemaDescriptor,
	tenant: TenantId,
	delay: Duration,
	expire: bool,
) -> Result<Suspended, Outcome> {
	use crate::network::data_server::tenant_policy::miss_pause;
	let failed = |stage: String| Outcome::Failed(stage);
	let entry_of = |tenant: TenantId| {
		recover_rwlock_read(&node.data_server.tenant_policy_cache, "tenant_policy_cache")
			.policies
			.get(&tenant)
			.copied()
	};
	let mut staging = Staging::<(), _> {
		armed: None,
		write: None,
		read: None,
		resume_write: None,
		resume_read: None,
	};
	let staged: Result<Suspended, Outcome> = async {
		within(
			"the staging's own refresh",
			node.data_server.sync_tenant_policy_cache_once(),
		)
		.await?;
		let Some(real_refresh) = cache_now(node, tenant).0 else {
			return Err(failed("stage: the staging's own refresh left no stamp".into()));
		};
		let refreshed = hold_the_cache_fresh(node);
		within("creating the tenant", node.create_tenant(tenant, u64::MAX, 1))
			.await?
			.map_err(|error| failed(format!("stage: creating the tenant failed: {error:?}")))?;
		within("creating its table", create_table(node, tenant, descriptor)).await?;
		within("suspending the tenant", node.suspend_tenant(tenant))
			.await?
			.map_err(|error| failed(format!("stage: suspending the tenant failed: {error:?}")))?;
		let applied_state = within("reading the tenant's applied state", applied(node, tenant)).await?;
		if applied_state != Some(TenantLifecycleState::Suspended) {
			return Err(failed(format!(
				"stage: witness: the tenant is not applied here as Suspended: {applied_state:?}"
			)));
		}
		tokio::time::sleep(delay).await;
		if cache_now(node, tenant) != (Some(refreshed), false) {
			return Err(failed(
				"stage: premise: a refresh happened during the staging, or the cache has seen the tenant".into(),
			));
		}
		staging.armed = Some(miss_pause::arm(node.local_node.id, tenant));
		if expire {
			expire_the_cache(node);
		}
		let real_refresh_age = real_refresh.elapsed();
		let server = node.data_server.clone();
		staging.read = Some(Request::spawn(
			"the read",
			async move { server.read(read_meta(tenant), single_key_batch()).await },
			|answer| match answer {
				Ok((response, _)) => staged_read_status(response.status),
				Err(error) => Err(format!("failed: {error:?}")),
			},
		));
		staging.resume_read = Some(
			hold(
				&mut staging.read,
				staging.armed.as_mut().expect("armed"),
				refreshed,
				|| cache_now(node, tenant),
			)
			.await?,
		);
		// Held at the miss, before it read the applied state: nothing placed, no refresh.
		staging.armed = None;
		if entry_of(tenant).is_some() || cache_now(node, tenant).0 != Some(refreshed) {
			return Err(failed(
				"stage: premise: an entry was placed, or the cache refreshed, while the read was held".into(),
			));
		}
		staging
			.resume_read
			.take()
			.expect("taken above")
			.send(())
			.map_err(|()| failed("stage: the held read was gone before it was resumed".into()))?;
		// `finished` has checked it: the read ended properly and was answered KEY_NOT_FOUND.
		let answered = staging
			.read
			.take()
			.expect("spawned above")
			.finished(STAGE_BOUND)
			.await
			.map_err(failed)?;
		let read = match &answered {
			Ok((response, _)) => response.status,
			Err(_) => unreachable!("a failed read is not a finished one"),
		};
		let Some(entry) = entry_of(tenant) else {
			return Err(failed("stage: the resumed read's miss placed no entry".into()));
		};
		if cache_now(node, tenant).0 != Some(refreshed) {
			return Err(failed(
				"stage: a refresh happened although the cache was held fresh".into(),
			));
		}
		let mut meta = typed_table_meta(descriptor, 1);
		meta.tenant_id = tenant;
		meta.parent_write_id.sequence_no = 129_002;
		let (written, _) = within(
			"the write",
			node.data_server.table_write(meta, typed_table_batch(vec![8])),
		)
		.await?
		.map_err(|error| failed(format!("stage: the write failed: {error:?}")))?;
		Ok(Suspended {
			read,
			write: written.write.status,
			entry,
			refreshed,
			real_refresh_age,
		})
	}
	.await;
	match (staged, staging.release_and_reap().await) {
		(staged, None) => staged,
		(Ok(_), Some(left)) => Err(Outcome::Failed(left)),
		(Err(outcome), Some(left)) => Err(Outcome::Failed(format!("{outcome}; and {left}"))),
	}
}

/// The suspended order with the staging made slow on purpose: twice the refresh interval passes
/// between the last real refresh and the read, past the half-interval at which the former
/// fixture gave up and past the interval itself. The order still runs as staged: the read is
/// held at its miss and admitted there, the write is refused as suspended, and no refresh ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_suspended_staging_still_runs_its_order() {
	let (_dir, node) = node(57, "tenant-policy-miss-suspended-slow").await;
	let descriptor = append_only_table_descriptor();
	let interval = node.data_server.tenant_cache_refresh_interval;
	let tenant = TenantId::new(410);
	let suspended = suspended_around_a_miss(&node, &descriptor, tenant, interval * 2, false)
		.await
		.unwrap_or_else(|outcome| panic!("the order did not run: {outcome}"));
	eprintln!("ADR0129 suspended, slow staging (interval {interval:?}): {suspended:?}");
	assert!(
		suspended.real_refresh_age >= interval,
		"the staging crossed the interval: {:?}",
		suspended.real_refresh_age
	);
	assert_eq!(
		suspended.read,
		ReadStatus::KEY_NOT_FOUND,
		"the staged read's answer"
	);
	assert_eq!(suspended.write, WriteStatus::TENANT_SUSPENDED);
	assert_eq!(suspended.entry.state, TenantLifecycleState::Suspended);
	assert_eq!(
		cache(&node, tenant).0,
		suspended.refreshed,
		"no refresh throughout"
	);
	shutdown_lease_node(node).await;
}

/// The premise lost: the interval runs out just before the read, which refreshes the cache,
/// finds the suspended tenant in it and is answered without reaching the miss. The staging
/// does not report the order as run; it says the read was answered by a refresh, promptly,
/// with nothing left held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_suspended_read_answered_by_a_refresh_is_not_reported_as_a_miss() {
	use crate::network::data_server::tenant_policy::miss_pause;
	let (_dir, node) = node(58, "tenant-policy-miss-suspended-expired").await;
	let descriptor = append_only_table_descriptor();
	let tenant = TenantId::new(420);
	let started = Instant::now();
	let outcome = suspended_around_a_miss(&node, &descriptor, tenant, Duration::ZERO, true).await;
	let took = started.elapsed();
	eprintln!("ADR0129 suspended, expired cache: {outcome:?}; in {took:?}");
	assert_eq!(
		outcome.err(),
		Some(Outcome::AnsweredByARefresh(
			"the read finished without reaching the miss".into()
		))
	);
	assert!(took < STAGE_BOUND, "promptly, not at the bound: {took:?}");
	let (stamp, installed) = cache_now(&node, tenant);
	assert!(
		stamp.is_some_and(|stamp| stamp <= Instant::now()) && installed,
		"refreshed, with the tenant"
	);
	drop(miss_pause::arm(node.local_node.id, tenant));
	shutdown_lease_node(node).await;
}
