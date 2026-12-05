//! A member's admission to the ring, on real nodes over the simulated
//! transport: a joiner or a reopened member configured with a ring replication
//! factor other than the cluster's, and a node's data listener before the
//! leader has admitted it. Today mode, except the ParentDecisions reopen.

use super::*;
use crate::network::control_server::admission_probe_tests::{applied_state, visible_epoch};
use crate::network::core::{HRFT_MAGIC, read_frame, write_frame};
use crate::network::pool::BufPool;
use crate::network::transport::{TransportProvider, TransportTier};
use crate::node::startup_ownership_tests::{StartupFault, StartupProbe};
use crate::schema::{
	ClientWriteId, Consistency, DurabilityLevel, FrameHeader, HybridTimestamp, Identity, Locality,
	MsgType, NodeId, ReadRequestMeta, ReadResponseMeta, ReadStatus, TenantId, WALRecordHeader,
	WriteRequestMeta, WriteResponseMeta, WriteStatus, read_key_schema, write_payload_schema,
};
use crate::simulator::network::{SimulatedTransportNetwork, SimulatedTransportProvider};
use crate::storage::StorageEngine;
use openraft::storage::RaftLogReader;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// The ring replication factor every cluster here is formed with.
const CLUSTER_RF: usize = 3;
/// A ring replication factor other than the cluster's.
const OTHER_RF: usize = 2;
const BOUND: Duration = Duration::from_secs(30);

fn n(id: u32) -> NodeId {
	NodeId { id, _reserved: 0 }
}

fn address(id: u32) -> String {
	format!("loopback://member-admission-{id}")
}

/// A member's configuration: the forming member when `seed` is `None`,
/// otherwise a joiner seeded with that member. Every node in `cluster` is a
/// trusted lease and transfer signer.
fn member(
	tag: &str,
	id: u32,
	rf: usize,
	seed: Option<u32>,
	cluster: &[u32],
) -> (crate::test_support::TestDir, NodeBootstrapConfig) {
	let dir = crate::test_support::TestDir::new(&format!("member-admission-{tag}-{id}"));
	let mut cfg = NodeBootstrapConfig::dev(id, dir.to_path_buf(), address(id));
	cfg.rf = rf;
	cfg.cluster = match seed {
		None => ClusterBootstrapConfig::Bootstrap,
		Some(seed) => ClusterBootstrapConfig::Join {
			seeds: vec![SeedNodeConfig {
				node_id: seed,
				address: address(seed),
			}],
		},
	};
	for trusted in cluster {
		cfg.trusted_lease_signers.insert(
			*trusted,
			lease_verifying_key_bytes(dev_lease_signing_secret(*trusted)),
		);
		cfg.trusted_transfer_signers.insert(
			*trusted,
			transfer_verifying_key_bytes(dev_transfer_signing_secret(*trusted)),
		);
	}
	(dir, cfg)
}

fn provider(id: u32, network: &Arc<SimulatedTransportNetwork>) -> Arc<dyn TransportProvider> {
	Arc::new(SimulatedTransportProvider::new(
		n(id),
		network.clone(),
		BufPool::new(64, 1024 * 1024),
		TransportTier::QuicIoUring,
	))
}

/// ADR 0726 enrollment: a joiner holds the forming member's root KEK artifact
/// before its first start.
fn enroll(forming: &NodeBootstrapConfig, joiner: &NodeBootstrapConfig) {
	crate::crypto::test_support::enroll_root_artifact(&forming.data_dir, &joiner.data_dir).unwrap();
}

async fn start(
	cfg: NodeBootstrapConfig,
	network: &Arc<SimulatedTransportNetwork>,
) -> std::io::Result<WendelonNode> {
	let id = cfg.node_id;
	WendelonNode::bootstrap_with_provider(cfg, provider(id, network)).await
}

/// The leader's view of who is in the ring: its epoch history and its recorded
/// Raft membership (voters and learners).
async fn ring_record(
	leader: &WendelonNode,
) -> (
	BTreeMap<u64, crate::consensus::EpochConfig>,
	openraft::StoredMembership<u32, openraft::BasicNode>,
) {
	let state = leader.state_machine.state_snapshot().await;
	(state.epoch_history, state.last_membership)
}

fn describe(history: &BTreeMap<u64, crate::consensus::EpochConfig>) -> String {
	history
		.iter()
		.map(|(epoch, config)| format!("{epoch}:{:?}", config.peers.keys().collect::<Vec<_>>()))
		.collect::<Vec<_>>()
		.join(" ")
}

/// A joiner configured with ring rf 2 asks an rf 3 cluster to admit it (a real
/// JOIN through its seed). Intended behaviour: the join is refused, and the
/// leader's epoch history and recorded Raft membership (voters and learners)
/// are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joiner_configured_with_another_replication_factor_is_refused_without_a_membership_change()
 {
	let network = Arc::new(SimulatedTransportNetwork::default());
	let cluster = [1, 2];
	let (_leader_dir, leader_cfg) = member("join-rf", 1, CLUSTER_RF, None, &cluster);
	let leader = start(leader_cfg.clone(), &network).await.unwrap();
	let (history_before, membership_before) = ring_record(&leader).await;
	assert_eq!(
		(
			history_before.values().next_back().map(|config| config
				.peers
				.keys()
				.copied()
				.collect::<Vec<_>>()),
			membership_before.voter_ids().collect::<Vec<_>>(),
			membership_before.membership().learner_ids().count(),
		),
		(Some(vec![1]), vec![1], 0),
		"premise: the rf {CLUSTER_RF} cluster is node 1 alone"
	);

	let (_joiner_dir, joiner_cfg) = member("join-rf", 2, OTHER_RF, Some(1), &cluster);
	enroll(&leader_cfg, &joiner_cfg);
	let joined = tokio::time::timeout(BOUND, start(joiner_cfg, &network))
		.await
		.expect("the join attempt completes within its bound");
	let (history_after, membership_after) = ring_record(&leader).await;
	let outcome = match &joined {
		Ok(_) => "admitted: the joiner started as a member".to_owned(),
		Err(error) => format!("refused: kind {:?}: {error}", error.kind()),
	};
	if let Ok(joiner) = &joined {
		joiner.handles.abort();
	}
	leader.handles.abort();
	let record = format!(
		"rf {OTHER_RF} joiner, rf {CLUSTER_RF} cluster: {outcome}\n\
		 epoch history before: {}\n\
		 epoch history after:  {}\n\
		 membership before: {membership_before:?}\n\
		 membership after:  {membership_after:?}",
		describe(&history_before),
		describe(&history_after),
	);
	assert!(
		joined.is_err(),
		"a joiner with another replication factor must be refused\n{record}"
	);
	assert_eq!(
		history_after, history_before,
		"the refused join leaves the epoch history unchanged\n{record}"
	);
	assert_eq!(
		membership_after, membership_before,
		"the refused join leaves the recorded Raft membership unchanged\n{record}"
	);
}

/// Store files that ownership bookkeeping writes on every acquisition or close,
/// excluded from the store digest: the `LOCK` sentinel (opened, created if
/// absent, by every owner) and the clean-shutdown record and its temp file
/// (consumed when an owner is acquired, before any recovery, and written by a
/// clean close).
const OWNERSHIP_BOOKKEEPING: [&str; 3] = ["LOCK", "CLEAN_SHUTDOWN", ".CLEAN_SHUTDOWN.tmp"];

/// Every entry under `root` but [`OWNERSHIP_BOOKKEEPING`] at the top level, by
/// relative path: a file's BLAKE3 digest, a directory, or a symlink's target.
fn store_digest(root: &Path) -> BTreeMap<PathBuf, String> {
	store_digest_excluding(root, &OWNERSHIP_BOOKKEEPING)
}

/// Every entry under `root` but the top-level names in `excluded`, by relative
/// path: a file's BLAKE3 digest, a directory, or a symlink's target.
fn store_digest_excluding(root: &Path, excluded: &[&str]) -> BTreeMap<PathBuf, String> {
	fn walk(root: &Path, dir: &Path, excluded: &[&str], out: &mut BTreeMap<PathBuf, String>) {
		for entry in std::fs::read_dir(dir).unwrap() {
			let path = entry.unwrap().path();
			let relative = path.strip_prefix(root).unwrap().to_path_buf();
			if dir == root && excluded.iter().any(|name| relative.as_os_str() == *name) {
				continue;
			}
			let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
			if kind.is_symlink() {
				let target = std::fs::read_link(&path).unwrap();
				out.insert(relative, format!("symlink -> {}", target.display()));
			} else if kind.is_dir() {
				out.insert(relative, "directory".to_owned());
				walk(root, &path, excluded, out);
			} else {
				let mut hasher = blake3::Hasher::new();
				let mut file = std::fs::File::open(&path).unwrap();
				let len = std::io::copy(&mut file, &mut hasher).unwrap();
				out.insert(
					relative,
					format!("{len} bytes {}", hasher.finalize().to_hex()),
				);
			}
		}
	}
	let mut out = BTreeMap::new();
	walk(root, root, excluded, &mut out);
	out
}

/// The entries added, removed and changed between two digests.
fn digest_delta(
	before: &BTreeMap<PathBuf, String>,
	after: &BTreeMap<PathBuf, String>,
) -> Vec<String> {
	let mut delta = Vec::new();
	for (path, digest) in before {
		match after.get(path) {
			None => delta.push(format!("removed {}", path.display())),
			Some(now) if now != digest => {
				delta.push(format!("changed {} ({digest} -> {now})", path.display()))
			}
			Some(_) => {}
		}
	}
	for path in after.keys().filter(|path| !before.contains_key(*path)) {
		delta.push(format!("added {}", path.display()));
	}
	delta
}

/// The store's numbered control WAL segments (`control.wal.<index>.seg`) that
/// are regular files, with their lengths.
fn control_wal_segments(root: &Path) -> Vec<(String, u64)> {
	let mut segments: Vec<(String, u64)> = std::fs::read_dir(root)
		.unwrap()
		.map(|entry| entry.unwrap())
		.filter_map(|entry| {
			let name = entry.file_name().into_string().ok()?;
			let digits = name.strip_prefix("control.wal.")?.strip_suffix(".seg")?;
			let metadata = std::fs::symlink_metadata(entry.path()).unwrap();
			if !digits.is_empty()
				&& digits.bytes().all(|b| b.is_ascii_digit())
				&& metadata.file_type().is_file()
			{
				Some((name.clone(), metadata.len()))
			} else {
				None
			}
		})
		.collect();
	segments.sort();
	segments
}

/// A member of an rf 3 ring is stopped cleanly and reopened on the same store
/// configured with rf 2. Intended behaviour: the reopen is refused with the
/// ring replication factor mismatch specifically (not any startup error),
/// before any mutable recovery; every store artifact (control WAL segments,
/// vote, storage index, slabs and the rest; all but [`OWNERSHIP_BOOKKEEPING`])
/// keeps its bytes; and the clean-shutdown record is kept, so the next start is
/// still clean. Positive control: the same store then reopens with rf 3 and
/// closes cleanly.
///
/// If the rf 2 reopen starts (as it may before the fix), its orderly close is
/// inside the digest interval, so the digest delta then cannot separate what
/// the start wrote from what the close wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_reopened_with_another_replication_factor_is_refused_with_its_store_unchanged() {
	let dir = crate::test_support::TestDir::new("member-admission-reopen-rf");
	let mut cfg = NodeBootstrapConfig::dev(1, dir.to_path_buf(), "127.0.0.1:0".into());
	cfg.rf = CLUSTER_RF;
	let node = WendelonNode::bootstrap_single_node(cfg.clone())
		.await
		.unwrap();
	let history = node.state_machine.state_snapshot().await.epoch_history;
	assert_eq!(
		history.keys().next_back().copied(),
		Some(1),
		"premise: the rf {CLUSTER_RF} ring recorded its genesis edge"
	);
	node.shutdown().await.unwrap();
	let clean_record = |dir: &Path| std::fs::read(dir.join("CLEAN_SHUTDOWN")).ok();
	let clean_before = clean_record(&dir);
	assert!(
		clean_before.is_some(),
		"premise: the member stopped cleanly"
	);
	let segments = control_wal_segments(&dir);
	assert!(
		segments.iter().any(|(_, len)| *len > 0),
		"premise: the store holds a populated, regular numbered control WAL segment; \
		 segments {segments:?}"
	);
	let before = store_digest(&dir);

	let mut other = cfg.clone();
	other.rf = OTHER_RF;
	let mismatched = tokio::time::timeout(BOUND, WendelonNode::bootstrap_single_node(other))
		.await
		.expect("the rf 2 reopen completes within its bound");
	let (mismatched_refusal, mismatched) = match mismatched {
		Ok(node) => (
			None,
			format!(
				"started; its clean close then returned {:?}",
				node.shutdown().await
			),
		),
		Err(error) => {
			let text = format!("refused: kind {:?}: {error}", error.kind());
			(Some(error), text)
		}
	};
	let clean_after = clean_record(&dir);
	let after = store_digest(&dir);
	let delta = digest_delta(&before, &after);

	let matching = tokio::time::timeout(BOUND, WendelonNode::bootstrap_single_node(cfg))
		.await
		.expect("the rf 3 reopen completes within its bound");
	let (matching_closed, matching) = match matching {
		Ok(node) => {
			let close = node.shutdown().await;
			(
				close.is_ok(),
				format!("started; its clean close returned {close:?}"),
			)
		}
		Err(error) => (false, format!("refused: kind {:?}: {error}", error.kind())),
	};
	let record = format!(
		"control WAL segments before: {segments:?}\n\
		 rf {OTHER_RF} reopen of an rf {CLUSTER_RF} store: {mismatched}\n\
		 store entries changed across it (excluding {OWNERSHIP_BOOKKEEPING:?}): {delta:#?}\n\
		 clean-shutdown record: before {clean_before:?}, after {clean_after:?}\n\
		 then rf {CLUSTER_RF} reopen: {matching}"
	);
	// The plan names the refusal `RingReplicationFactorMismatch { configured,
	// recorded }`. Until that type exists the refusal is matched by its name in
	// the error text; the implementation replaces this with a typed check of the
	// error's cause.
	assert!(
		mismatched_refusal
			.as_ref()
			.is_some_and(|error| error.to_string().contains("RingReplicationFactorMismatch")),
		"a reopen with another replication factor must be refused as a ring \
		 replication factor mismatch\n{record}"
	);
	assert!(
		delta.is_empty(),
		"the refused reopen leaves every store artifact's bytes unchanged\n{record}"
	);
	assert_eq!(
		clean_after, clean_before,
		"the refused reopen keeps the clean-shutdown record\n{record}"
	);
	assert!(
		matching_closed,
		"positive control: the store reopens with its own replication factor and closes \
		 cleanly\n{record}"
	);
}

/// A key whose primary on `ring` is `primary`.
fn key_with_primary(ring: &crate::network::ring::RingRouter, primary: NodeId) -> Vec<u8> {
	let ranges = ring.primary_ranges_for(primary);
	assert!(
		!ranges.is_empty(),
		"premise: node {} has primary ranges",
		primary.id
	);
	(0..200_000u64)
		.map(|i| format!("unadmitted-read-{i}").into_bytes())
		.find(|key| {
			let locality = Locality::from(Identity::blake3_tenant(TenantId::ZERO, key)).get();
			ranges
				.iter()
				.any(|(start, end)| *start <= locality && locality <= *end)
		})
		.expect("premise: a key lands on the primary's ranges")
}

/// One SERIALIZABLE point read of `key` in the default tenant, sent by a
/// client to `target`'s published data listener: the response's status, or
/// why there was none.
async fn read_once(
	network: &Arc<SimulatedTransportNetwork>,
	target: u32,
	expected_epoch: u64,
	key: &[u8],
) -> Result<ReadStatus, String> {
	let pool = BufPool::new(8, 1024 * 1024);
	let client = provider(0, network);
	let conn = client
		.connect(n(target), &address(target))
		.await
		.map_err(|error| format!("connect: {error}"))?;
	let mut stream = conn
		.open_bi()
		.await
		.map_err(|error| format!("open: {error}"))?;
	let meta = ReadRequestMeta {
		min_hlc: HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		},
		expected_epoch,
		tenant_id: TenantId::ZERO,
		consistency: Consistency::SERIALIZABLE,
		_pad: [0; 3],
		key_identity: Identity::blake3_tenant(TenantId::ZERO, key),
		key_len: key.len() as u32,
		_pad2: [0; 8],
		as_of_hlc: HybridTimestamp {
			physical_ms: 0,
			logical: 0,
			node_id: 0,
		},
	};
	let mut keys = arrow::array::LargeBinaryBuilder::new();
	keys.append_value(key);
	let batch = arrow::record_batch::RecordBatch::try_new(
		Arc::new(read_key_schema()),
		vec![Arc::new(keys.finish())],
	)
	.unwrap();
	let arrow_payload = crate::network::ipc::wire_encode_batch(&batch).unwrap();
	let header = FrameHeader {
		magic: HRFT_MAGIC,
		version: 1,
		msg_type: MsgType::READ_REQ.0,
		flags: 0,
		stream_id: 0,
		meta_len: std::mem::size_of::<ReadRequestMeta>() as u32,
		arrow_len: arrow_payload.len() as u32,
		trailing_len: 0,
	};
	write_frame(
		&mut *stream,
		&header,
		bytemuck::bytes_of(&meta),
		Some(arrow_payload.as_slice()),
		None,
	)
	.await
	.map_err(|error| format!("send: {error}"))?;
	stream
		.finish()
		.await
		.map_err(|error| format!("finish: {error}"))?;
	let response = read_frame(&mut *stream, &pool)
		.await
		.map_err(|error| format!("no answer: {error}"))?;
	if response.header.msg_type != MsgType::READ_RESP.0 {
		return Err(format!(
			"answered with message type 0x{:02x}",
			response.header.msg_type
		));
	}
	let size = std::mem::size_of::<ReadResponseMeta>();
	if response.meta.len() < size {
		return Err(format!("READ_RESP meta of {} bytes", response.meta.len()));
	}
	let meta: ReadResponseMeta = bytemuck::pod_read_unaligned(&response.meta[..size]);
	Ok(meta.status)
}

/// Whether a read was served: answered with the key's value or its absence.
fn served(outcome: &Result<ReadStatus, String>) -> bool {
	matches!(outcome, Ok(status) if *status == ReadStatus::OK || *status == ReadStatus::KEY_NOT_FOUND)
}

async fn wait_for_default_tenant(node: &WendelonNode) {
	tokio::time::timeout(BOUND, async {
		while !node
			.state_machine
			.state_snapshot()
			.await
			.tenants
			.contains_key(&TenantId::ZERO)
		{
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.unwrap_or_else(|_| {
		panic!(
			"premise: node {} holds the default tenant",
			node.local_node.id
		)
	});
}

/// A fresh joiner whose listener is up but which the leader has not admitted:
/// its startup is held at the step just before it sends JOIN (the
/// `before_cluster` startup checkpoint, after its transport listeners are
/// adopted and its service is published). A client sends it one real data
/// operation, a SERIALIZABLE point read in the default tenant, through its
/// published data listener.
///
/// Intended behaviour: the unadmitted joiner does not serve the read (no value
/// and no "key not found" answer); a read has no effect to check. Positive
/// control: the same read (same tenant, key, consistency and expected epoch),
/// sent to an identically configured joiner that the same leader did admit, is
/// served. The held joiner's constructor cannot resume past the checkpoint, so
/// the admitted joiner is a second node (id 3) rather than the held one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joiner_does_not_serve_a_data_read_before_it_is_admitted() {
	let network = Arc::new(SimulatedTransportNetwork::default());
	let cluster = [1, 2, 3];
	let (_leader_dir, leader_cfg) = member("unadmitted-read", 1, CLUSTER_RF, None, &cluster);
	let leader = start(leader_cfg.clone(), &network).await.unwrap();
	let (_admitted_dir, admitted_cfg) = member("unadmitted-read", 3, CLUSTER_RF, Some(1), &cluster);
	enroll(&leader_cfg, &admitted_cfg);
	let admitted = start(admitted_cfg, &network).await.unwrap();
	wait_for_default_tenant(&leader).await;
	wait_for_default_tenant(&admitted).await;

	let (_held_dir, mut held_cfg) = member("unadmitted-read", 2, CLUSTER_RF, Some(1), &cluster);
	enroll(&leader_cfg, &held_cfg);
	let fault = StartupFault::parked_at("before_cluster");
	held_cfg.startup_fault = Some(fault.clone());
	let held = tokio::spawn(WendelonNode::bootstrap_with_provider(
		held_cfg,
		provider(2, &network),
	));
	tokio::time::timeout(BOUND, fault.entered())
		.await
		.expect("premise: the joiner reached the step before it sends JOIN");

	let (history, membership) = ring_record(&leader).await;
	let cluster_epoch = leader.epoch_tx.borrow().epoch;
	let admitted_epoch = admitted.epoch_tx.borrow().epoch;
	let latest_peers: Vec<u32> = history
		.values()
		.next_back()
		.map(|config| config.peers.keys().copied().collect())
		.unwrap_or_default();
	let raft_members: Vec<u32> = membership.membership().nodes().map(|(id, _)| *id).collect();
	assert!(
		latest_peers == vec![1, 3] && raft_members == vec![1, 3] && admitted_epoch == cluster_epoch,
		"premise: the ring is nodes 1 and 3 at epoch {cluster_epoch} (node 3 sees \
		 {admitted_epoch}); the held joiner is in neither the epoch history nor the Raft \
		 membership; latest epoch peers {latest_peers:?}, Raft members {raft_members:?}"
	);
	let key = key_with_primary(&admitted.ring, n(1));

	let unadmitted = read_once(&network, 2, cluster_epoch, &key).await;
	let admitted_read = read_once(&network, 3, cluster_epoch, &key).await;
	let raft_members_after: Vec<u32> = ring_record(&leader)
		.await
		.1
		.membership()
		.nodes()
		.map(|(id, _)| *id)
		.collect();

	// Cancelling the held constructor starts its cleanup on this runtime; it
	// completes before the runtime or the joiner's directory goes away.
	let owner = fault.take_parked_owner();
	held.abort();
	let held_outcome = tokio::time::timeout(BOUND, async {
		let outcome = match held.await {
			Err(error) if error.is_cancelled() => "cancelled at the checkpoint".to_owned(),
			Err(error) => format!("join error: {error}"),
			Ok(Err(error)) => format!("returned an error: {error}"),
			Ok(Ok(node)) => {
				node.handles.abort();
				"started past the held checkpoint".to_owned()
			}
		};
		let cleanup = owner
			.latest_startup_cleanup()
			.expect("the held joiner registered its cleanup");
		(outcome, cleanup.wait().await)
	})
	.await
	.expect("the held joiner's cleanup completes within its bound");
	admitted.handles.abort();
	leader.handles.abort();

	let record = format!(
		"cluster epoch {cluster_epoch}; key {:?} (primary node 1 on node 3's ring)\n\
		 unadmitted joiner (node 2, held before JOIN): {unadmitted:?}\n\
		 admitted joiner (node 3): {admitted_read:?}\n\
		 Raft members after the reads: {raft_members_after:?}\n\
		 held joiner: {held_outcome:?}",
		String::from_utf8_lossy(&key),
	);
	assert!(
		!served(&unadmitted),
		"a joiner the leader has not admitted must not serve a data read\n{record}"
	);
	assert!(
		served(&admitted_read),
		"positive control: the admitted joiner serves the same read\n{record}"
	);
}

/// The read status a node that is not a member of a recorded ring epoch answers
/// a client read with: `ReadStatus::NODE_NOT_ADMITTED`, provisional value 20 in
/// the plan. Test-local until the implementation names it; the named status
/// must keep this value or this constant changes with it.
const NODE_NOT_ADMITTED_READ: ReadStatus = ReadStatus(20);
/// The write status for the same refusal: `WriteStatus::NODE_NOT_ADMITTED`,
/// provisional value 27 in the plan. Test-local in the same way.
const NODE_NOT_ADMITTED_WRITE: WriteStatus = WriteStatus(27);

/// An answer that was never asked for, and why.
fn unanswered<T>(why: &str) -> Result<T, String> {
	Err(why.to_owned())
}

/// Writes `text` to `$TMPDIR/dc319-<test>.status`, kept whatever the test's
/// outcome, and returns the path.
fn persist_status(test: &str, text: &str) -> PathBuf {
	let path = std::env::temp_dir().join(format!("dc319-{test}.status"));
	std::fs::write(&path, text).unwrap();
	path
}

/// The first key with `prefix` whose primary on `ring` is `primary`, if it has
/// primary ranges and one is found.
fn find_key_with_primary(
	ring: &crate::network::ring::RingRouter,
	primary: NodeId,
	prefix: &str,
) -> Option<Vec<u8>> {
	let ranges = ring.primary_ranges_for(primary);
	(0..200_000u64)
		.map(|i| format!("{prefix}{i}").into_bytes())
		.find(|key| {
			let locality = Locality::from(Identity::blake3_tenant(TenantId::ZERO, key)).get();
			ranges
				.iter()
				.any(|(start, end)| *start <= locality && locality <= *end)
		})
}

/// Whether no epoch of `history` contains `id`.
fn no_epoch_contains(history: &BTreeMap<u64, crate::consensus::EpochConfig>, id: u32) -> bool {
	history
		.values()
		.all(|config| !config.peers.contains_key(&id))
}

/// Whether the leader's epoch history (every epoch) and its recorded Raft
/// membership (voters and learners) both leave `id` out, and what they hold.
async fn outside_the_ring(leader: &WendelonNode, id: u32) -> (bool, String) {
	let (history, membership) = ring_record(leader).await;
	let members: Vec<u32> = membership.membership().nodes().map(|(id, _)| *id).collect();
	let voters: Vec<u32> = membership.voter_ids().collect();
	(
		no_epoch_contains(&history, id) && !members.contains(&id),
		format!(
			"epoch history {}; Raft members {members:?}, voters {voters:?}",
			describe(&history)
		),
	)
}

/// One request frame from a client to `target`'s published data listener, and
/// the one response frame it gets back within [`BOUND`]: the response's message
/// type, meta and Arrow payload, or why there was none.
async fn exchange(
	network: &Arc<SimulatedTransportNetwork>,
	target: u32,
	msg_type: MsgType,
	meta: &[u8],
	arrow_payload: &[u8],
) -> Result<(u8, Vec<u8>, Option<Vec<u8>>), String> {
	tokio::time::timeout(BOUND, async {
		let pool = BufPool::new(8, 4 * 1024 * 1024);
		let client = provider(0, network);
		let conn = client
			.connect(n(target), &address(target))
			.await
			.map_err(|error| format!("connect: {error}"))?;
		let mut stream = conn
			.open_bi()
			.await
			.map_err(|error| format!("open: {error}"))?;
		let header = FrameHeader {
			magic: HRFT_MAGIC,
			version: 1,
			msg_type: msg_type.0,
			flags: 0,
			stream_id: 0,
			meta_len: meta.len() as u32,
			arrow_len: arrow_payload.len() as u32,
			trailing_len: 0,
		};
		write_frame(&mut *stream, &header, meta, Some(arrow_payload), None)
			.await
			.map_err(|error| format!("send: {error}"))?;
		stream
			.finish()
			.await
			.map_err(|error| format!("finish: {error}"))?;
		let response = read_frame(&mut *stream, &pool)
			.await
			.map_err(|error| format!("no answer: {error}"))?;
		Ok((
			response.header.msg_type,
			response.meta.to_vec(),
			response
				.arrow_payload
				.as_ref()
				.map(|payload| payload.to_vec()),
		))
	})
	.await
	.unwrap_or_else(|_| Err(format!("no answer within {BOUND:?}")))
}

/// A well-formed `READ_RESP`: its status and, when the status is `OK`, the value.
#[derive(Debug)]
struct ReadAnswer {
	status: ReadStatus,
	status_name: &'static str,
	value: Option<Vec<u8>>,
}

impl ReadAnswer {
	fn summary(&self) -> String {
		format!(
			"READ_RESP status {} {}, value {:?}",
			self.status.0,
			self.status_name,
			self.value.as_deref().map(String::from_utf8_lossy)
		)
	}
}

/// An answer's summary, or why there was none.
fn summarize<T>(answer: &Result<T, String>, summary: impl Fn(&T) -> String) -> String {
	match answer {
		Ok(answer) => summary(answer),
		Err(why) => format!("no well-formed answer: {why}"),
	}
}

/// One SERIALIZABLE point read of `key` in the default tenant at
/// `expected_epoch`, sent to `target`'s published data listener: a well-formed
/// `READ_RESP`, or why there was none.
async fn read_at(
	network: &Arc<SimulatedTransportNetwork>,
	target: u32,
	expected_epoch: u64,
	key: &[u8],
) -> Result<ReadAnswer, String> {
	let zero = HybridTimestamp {
		physical_ms: 0,
		logical: 0,
		node_id: 0,
	};
	let meta = ReadRequestMeta {
		min_hlc: zero,
		expected_epoch,
		tenant_id: TenantId::ZERO,
		consistency: Consistency::SERIALIZABLE,
		_pad: [0; 3],
		key_identity: Identity::blake3_tenant(TenantId::ZERO, key),
		key_len: key.len() as u32,
		_pad2: [0; 8],
		as_of_hlc: zero,
	};
	let mut keys = arrow::array::LargeBinaryBuilder::new();
	keys.append_value(key);
	let batch = arrow::record_batch::RecordBatch::try_new(
		Arc::new(read_key_schema()),
		vec![Arc::new(keys.finish())],
	)
	.unwrap();
	let payload = crate::network::ipc::wire_encode_batch(&batch).unwrap();
	let (msg_type, meta_bytes, arrow_payload) = exchange(
		network,
		target,
		MsgType::READ_REQ,
		bytemuck::bytes_of(&meta),
		&payload,
	)
	.await?;
	if msg_type != MsgType::READ_RESP.0 {
		return Err(format!("answered with message type 0x{msg_type:02x}"));
	}
	let size = std::mem::size_of::<ReadResponseMeta>();
	if meta_bytes.len() < size {
		return Err(format!("READ_RESP meta of {} bytes", meta_bytes.len()));
	}
	let response: ReadResponseMeta = bytemuck::pod_read_unaligned(&meta_bytes[..size]);
	let value = if response.status == ReadStatus::OK {
		use arrow::array::Array;
		let bytes = arrow_payload.ok_or("an OK READ_RESP without a value payload")?;
		let batch = crate::network::ipc::wire_decode_batch(&bytes)
			.map_err(|error| format!("READ_RESP value payload: {error}"))?;
		let values = batch
			.column(0)
			.as_any()
			.downcast_ref::<arrow::array::LargeBinaryArray>()
			.ok_or("READ_RESP value column is not LargeBinary")?;
		(values.len() == 1 && !values.is_null(0)).then(|| values.value(0).to_vec())
	} else {
		None
	};
	Ok(ReadAnswer {
		status: response.status,
		status_name: response.status.as_str(),
		value,
	})
}

/// A well-formed `WRITE_RESP`: its status, and whether it echoes the write id.
#[derive(Debug)]
struct WriteAnswer {
	status: WriteStatus,
	status_name: &'static str,
	echoes_write_id: bool,
}

impl WriteAnswer {
	fn summary(&self) -> String {
		format!(
			"WRITE_RESP status {} {}, echoes the write id: {}",
			self.status.0, self.status_name, self.echoes_write_id
		)
	}
}

fn write_id(client_uuid: [u8; 16], sequence_no: u64) -> ClientWriteId {
	ClientWriteId {
		client_uuid,
		sequence_no,
		idempotency_ttl_ms: 60_000,
		_pad: 0,
	}
}

/// One QUORUM write of `key` = `value` in the default tenant at
/// `expected_epoch` under `write_id`, sent to `target`'s published data
/// listener: a well-formed `WRITE_RESP`, or why there was none.
async fn write_at(
	network: &Arc<SimulatedTransportNetwork>,
	target: u32,
	expected_epoch: u64,
	write_id: ClientWriteId,
	key: &[u8],
	value: &[u8],
) -> Result<WriteAnswer, String> {
	let meta = WriteRequestMeta {
		write_id,
		client_hlc: HybridTimestamp {
			physical_ms: 100 + write_id.sequence_no,
			logical: 0,
			node_id: 99,
		},
		expected_epoch,
		tenant_id: TenantId::ZERO,
		proxy_hop: 0,
		durability: DurabilityLevel::QUORUM,
		await_finalization: 0,
		_pad1: [0; 5],
		proxy_source: n(0),
		key_identity: Identity::blake3_tenant(TenantId::ZERO, key),
		key_len: key.len() as u32,
		value_len: value.len() as u32,
	};
	let mut keys = arrow::array::LargeBinaryBuilder::new();
	keys.append_value(key);
	let mut values = arrow::array::LargeBinaryBuilder::new();
	values.append_value(value);
	let batch = arrow::record_batch::RecordBatch::try_new(
		Arc::new(write_payload_schema()),
		vec![Arc::new(keys.finish()), Arc::new(values.finish())],
	)
	.unwrap();
	let payload = crate::network::ipc::wire_encode_batch(&batch).unwrap();
	let (msg_type, meta_bytes, _) = exchange(
		network,
		target,
		MsgType::WRITE_REQ,
		bytemuck::bytes_of(&meta),
		&payload,
	)
	.await?;
	if msg_type != MsgType::WRITE_RESP.0 {
		return Err(format!("answered with message type 0x{msg_type:02x}"));
	}
	let size = std::mem::size_of::<WriteResponseMeta>();
	if meta_bytes.len() < size {
		return Err(format!("WRITE_RESP meta of {} bytes", meta_bytes.len()));
	}
	let response: WriteResponseMeta = bytemuck::pod_read_unaligned(&meta_bytes[..size]);
	Ok(WriteAnswer {
		status: response.status,
		status_name: response.status.as_str(),
		echoes_write_id: response.echoed_write_id == write_id,
	})
}

/// The positive controls' write: `key` = `value` written at `node`, its
/// primary, retried under a new write id at the node's then-current epoch while
/// the answer is one a member gives before its ring and leases settle
/// (`LEASE_EXPIRED`, `NOT_LEADER`, `EPOCH_STALE`, `BACKPRESSURED`), within
/// [`BOUND`]. The last answer, and every answer in order with repeats counted.
async fn write_until_settled(
	network: &Arc<SimulatedTransportNetwork>,
	node: &WendelonNode,
	client_uuid: [u8; 16],
	key: &[u8],
	value: &[u8],
) -> (Result<WriteAnswer, String>, Vec<String>) {
	let settling = [
		WriteStatus::LEASE_EXPIRED,
		WriteStatus::NOT_LEADER,
		WriteStatus::EPOCH_STALE,
		WriteStatus::BACKPRESSURED,
	];
	let deadline = tokio::time::Instant::now() + BOUND;
	let mut answers: Vec<(String, usize)> = Vec::new();
	let mut sequence_no = 0;
	loop {
		sequence_no += 1;
		let epoch = node.epoch_tx.borrow().epoch;
		let answer = write_at(
			network,
			node.local_node.id,
			epoch,
			write_id(client_uuid, sequence_no),
			key,
			value,
		)
		.await;
		let seen = match &answer {
			Ok(answer) => format!(
				"{} {} at epoch {epoch}",
				answer.status.0, answer.status_name
			),
			Err(error) => format!("{error} at epoch {epoch}"),
		};
		match answers.last_mut() {
			Some((last, count)) if *last == seen => *count += 1,
			_ => answers.push((seen, 1)),
		}
		let settles = matches!(&answer, Ok(answer) if settling.contains(&answer.status));
		if !settles || tokio::time::Instant::now() >= deadline {
			let answers = answers
				.into_iter()
				.map(|(seen, count)| format!("{seen} x{count}"))
				.collect();
			return (answer, answers);
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
}

/// The slab files (`slab_<id>.wnd`) and the storage index
/// (`storage_index.redb`) of a store digest, wherever they sit in the store.
fn slab_and_index(digest: &BTreeMap<PathBuf, String>) -> BTreeMap<PathBuf, String> {
	digest
		.iter()
		.filter(|(path, _)| {
			path.file_name()
				.and_then(|name| name.to_str())
				.is_some_and(|name| {
					name == "storage_index.redb"
						|| (name.starts_with("slab_") && name.ends_with(".wnd"))
				})
		})
		.map(|(path, digest)| (path.clone(), digest.clone()))
		.collect()
}

/// The unadmitted-joiner controls' cluster: node 1 forms it at rf 3, node 3
/// joins and is admitted, and node 2, a fresh joiner of the same rf, is held at
/// the `before_cluster` startup checkpoint: its transport listeners are adopted
/// and its service is published, and it has not sent JOIN. The held node's
/// slab manager and control server come from its startup probe.
struct HeldJoiner {
	network: Arc<SimulatedTransportNetwork>,
	dirs: [crate::test_support::TestDir; 3],
	leader: WendelonNode,
	admitted: WendelonNode,
	held: tokio::task::JoinHandle<std::io::Result<WendelonNode>>,
	fault: StartupFault,
	probe: StartupProbe,
}

async fn hold_a_fresh_joiner(tag: &str) -> HeldJoiner {
	let network = Arc::new(SimulatedTransportNetwork::default());
	let cluster = [1, 2, 3];
	let (leader_dir, leader_cfg) = member(tag, 1, CLUSTER_RF, None, &cluster);
	let leader = start(leader_cfg.clone(), &network).await.unwrap();
	let (admitted_dir, admitted_cfg) = member(tag, 3, CLUSTER_RF, Some(1), &cluster);
	enroll(&leader_cfg, &admitted_cfg);
	let admitted = start(admitted_cfg, &network).await.unwrap();
	wait_for_default_tenant(&leader).await;
	wait_for_default_tenant(&admitted).await;

	let (held_dir, mut held_cfg) = member(tag, 2, CLUSTER_RF, Some(1), &cluster);
	enroll(&leader_cfg, &held_cfg);
	let fault = StartupFault::parked_at("before_cluster");
	let probe = StartupProbe::default();
	held_cfg.startup_fault = Some(fault.clone());
	held_cfg.startup_probe = Some(probe.clone());
	let held = tokio::spawn(WendelonNode::bootstrap_with_provider(
		held_cfg,
		provider(2, &network),
	));
	tokio::time::timeout(BOUND, fault.entered())
		.await
		.expect("premise: the joiner reached the step before it sends JOIN");
	HeldJoiner {
		network,
		dirs: [leader_dir, held_dir, admitted_dir],
		leader,
		admitted,
		held,
		fault,
		probe,
	}
}

impl HeldJoiner {
	fn held_dir(&self) -> PathBuf {
		self.dirs[1].to_path_buf()
	}

	/// The held node's slab manager and control server, from its probe.
	fn held_parts(&self) -> (Arc<SlabManager>, Arc<WendelonControlServer>) {
		let (_raft, slab, control) = self
			.probe
			.recorded()
			.expect("premise: the held joiner's probe holds its slab manager and control server");
		(slab, control)
	}

	/// Cancels the held start and waits for its cleanup, then stops the members.
	/// What the held start did and its cleanup's outcome.
	async fn stop(self) -> String {
		let HeldJoiner {
			leader,
			admitted,
			held,
			fault,
			probe,
			dirs,
			network: _,
		} = self;
		let owner = fault.take_parked_owner();
		held.abort();
		drop(probe);
		let outcome = tokio::time::timeout(BOUND, async {
			let outcome = match held.await {
				Err(error) if error.is_cancelled() => "cancelled at the checkpoint".to_owned(),
				Err(error) => format!("join error: {error}"),
				Ok(Err(error)) => format!("returned an error: {error}"),
				Ok(Ok(node)) => {
					node.handles.abort();
					"started past the held checkpoint".to_owned()
				}
			};
			let cleanup = match owner.latest_startup_cleanup() {
				Some(cleanup) => format!("{:?}", cleanup.wait().await),
				None => "no cleanup registered".to_owned(),
			};
			format!("{outcome}; cleanup {cleanup}")
		})
		.await
		.unwrap_or_else(|_| format!("cleanup did not complete within {BOUND:?}"));
		admitted.handles.abort();
		leader.handles.abort();
		drop(dirs);
		outcome
	}
}

/// Whether node 1 is the Raft leader: its own metrics say it leads, and its
/// leader view names itself.
async fn node_1_leads(leader: &WendelonNode) -> (bool, String) {
	let metrics = leader.raft.metrics().borrow().clone();
	let current = leader.raft.current_leader().await;
	(
		metrics.state == openraft::ServerState::Leader
			&& metrics.current_leader == Some(1)
			&& current == Some(1),
		format!(
			"node 1 state {:?}, its metrics' leader {:?}, its current leader {current:?}",
			metrics.state, metrics.current_leader
		),
	)
}

/// A key with `prefix` whose primary is node 1 on node 1's ring, and the
/// key's owner on node 1's and on node 3's ring.
fn key_owned_by_node_1(
	fixture: &HeldJoiner,
	prefix: &str,
) -> (Option<Vec<u8>>, Option<NodeId>, Option<NodeId>) {
	let key = find_key_with_primary(&fixture.leader.ring, n(1), prefix);
	let owner = |ring: &crate::network::ring::RingRouter| {
		key.as_ref()
			.and_then(|key| ring.owner_of_identity(Identity::blake3_tenant(TenantId::ZERO, key)))
	};
	let (on_leader, on_admitted) = (owner(&fixture.leader.ring), owner(&fixture.admitted.ring));
	(key, on_leader, on_admitted)
}

/// What an admitted member's read says about a key's absence: `absent` on
/// `KEY_NOT_FOUND`, `PRESENT` on `OK`; anything else (a migration in progress,
/// a redirect, an error) is inconclusive for absence.
fn absence(read: &Result<ReadAnswer, String>) -> &'static str {
	match read {
		Ok(answer) if answer.status == ReadStatus::KEY_NOT_FOUND => "absent",
		Ok(answer) if answer.status == ReadStatus::OK => "PRESENT",
		_ => "inconclusive",
	}
}

/// A fresh joiner held before it sends JOIN (see [`HeldJoiner`]) is sent one
/// SERIALIZABLE point read in the default tenant, at the epoch the held node
/// itself holds visible (its fallback single-node epoch, read through its
/// startup probe), through its published data listener. The key's primary is
/// node 1, the Raft leader (both asserted as premises), and the key is written
/// there before the held read.
///
/// Intended behaviour: a well-formed `READ_RESP` whose status is exactly
/// `NODE_NOT_ADMITTED` ([`NODE_NOT_ADMITTED_READ`]); a transport error or a
/// timeout fails the control. The held node is outside the leader's epoch
/// history and Raft membership before and after. Positive control: the same
/// key written at node 1 returns `OK`, and node 1 reads back its exact value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unadmitted_joiner_refuses_a_read_with_the_admission_status() {
	const TEST: &str = "an_unadmitted_joiner_refuses_a_read_with_the_admission_status";
	let fixture = hold_a_fresh_joiner("admission-read").await;
	let (outside_before, ring_before) = outside_the_ring(&fixture.leader, 2).await;
	let (leads_before, leadership_before) = node_1_leads(&fixture.leader).await;
	let cluster_epoch = fixture.leader.epoch_tx.borrow().epoch;
	let (held_epoch, held_peers, held_tenant) = {
		let (_slab, control) = fixture.held_parts();
		let visible = visible_epoch(&control);
		let mut peers: Vec<u32> = visible.peers.keys().map(|node| node.id).collect();
		peers.sort();
		let tenant = applied_state(&control)
			.await
			.tenants
			.contains_key(&TenantId::ZERO);
		(visible.epoch, peers, tenant)
	};
	let (key, owner_on_leader, owner_on_admitted) =
		key_owned_by_node_1(&fixture, "admission-read-");
	let value = b"admission-read-value".to_vec();

	let (written, write_answers, unadmitted, readback) = match &key {
		Some(key) => {
			let (written, write_answers) =
				write_until_settled(&fixture.network, &fixture.leader, [0xa1; 16], key, &value)
					.await;
			let unadmitted = read_at(&fixture.network, 2, held_epoch, key).await;
			let leader_epoch = fixture.leader.epoch_tx.borrow().epoch;
			let readback = read_at(&fixture.network, 1, leader_epoch, key).await;
			(written, write_answers, unadmitted, readback)
		}
		None => {
			let why = "no key with primary node 1";
			(
				unanswered(why),
				Vec::new(),
				unanswered(why),
				unanswered(why),
			)
		}
	};
	let (leads_after, leadership_after) = node_1_leads(&fixture.leader).await;
	let (outside_after, ring_after) = outside_the_ring(&fixture.leader, 2).await;
	let held_outcome = fixture.stop().await;

	let status = format!(
		"held node 2 read: {}\n\
		 request epoch {held_epoch} (the held node's visible epoch, peers {held_peers:?}); \
		 cluster epoch {cluster_epoch}\n",
		summarize(&unadmitted, ReadAnswer::summary)
	);
	let status_file = persist_status(TEST, &status);
	let record = format!(
		"{status}\
		 status file: {}\n\
		 held node holds the default tenant: {held_tenant}\n\
		 leadership before: {leadership_before}; after: {leadership_after}\n\
		 ring before the read: {ring_before}\n\
		 ring after the read: {ring_after}\n\
		 key {:?}: owner on node 1's ring {owner_on_leader:?}, on node 3's ring \
		 {owner_on_admitted:?}\n\
		 positive control write at node 1: {}; answers {write_answers:?}\n\
		 positive control readback at node 1: {}\n\
		 held joiner: {held_outcome}",
		status_file.display(),
		key.as_deref().map(String::from_utf8_lossy),
		summarize(&written, WriteAnswer::summary),
		summarize(&readback, ReadAnswer::summary),
	);
	assert!(
		outside_before
			&& leads_before
			&& leads_after
			&& key.is_some()
			&& owner_on_leader == Some(n(1))
			&& owner_on_admitted == Some(n(1)),
		"premise: the held node is in neither the epoch history nor the Raft membership, node 1 \
		 is the Raft leader throughout, and the key's primary is node 1 on node 1's and node 3's \
		 rings\n{record}"
	);
	assert!(
		matches!(&written, Ok(answer) if answer.status == WriteStatus::OK)
			&& matches!(&readback, Ok(answer) if answer.value.as_deref() == Some(value.as_slice())),
		"positive control: the key written at node 1 returns OK and node 1 reads back its exact \
		 value\n{record}"
	);
	assert!(
		unadmitted.is_ok(),
		"the held node must answer the read with a well-formed READ_RESP (a transport error or a \
		 timeout fails the control)\n{record}"
	);
	assert!(
		matches!(&unadmitted, Ok(answer) if answer.status == NODE_NOT_ADMITTED_READ),
		"a node no recorded epoch contains refuses the read with NODE_NOT_ADMITTED (read status \
		 {})\n{record}",
		NODE_NOT_ADMITTED_READ.0
	);
	assert!(
		outside_after,
		"the held node stays outside the epoch history and the Raft membership\n{record}"
	);
}

/// A fresh joiner held before it sends JOIN (see [`HeldJoiner`]) is sent one
/// QUORUM write of a key unique to this test, at the epoch the held node itself
/// holds visible, through its published data listener. The key's primary is
/// node 1, the Raft leader (both asserted as premises).
///
/// Intended behaviour: a well-formed `WRITE_RESP` whose status is exactly
/// `NODE_NOT_ADMITTED` ([`NODE_NOT_ADMITTED_WRITE`]), and no effect, all
/// observed before the positive control's write:
/// - local: the held node's slab index has no entry for the key identity;
/// - durable: the held store's slab files and storage index keep their digests;
/// - forwarded: no leader log entry appended across the write names its write
///   id or its key identity, and both admitted members read `KEY_NOT_FOUND`
///   (any other answer is inconclusive for absence and reported as such).
///
/// Positive control: the same key written at node 1 under a distinct write id
/// returns `OK`, and node 1 reads back its exact value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unadmitted_joiner_refuses_a_write_without_any_effect() {
	const TEST: &str = "an_unadmitted_joiner_refuses_a_write_without_any_effect";
	let fixture = hold_a_fresh_joiner("admission-write").await;
	let (outside_before, ring_before) = outside_the_ring(&fixture.leader, 2).await;
	let (leads_before, leadership_before) = node_1_leads(&fixture.leader).await;
	let cluster_epoch = fixture.leader.epoch_tx.borrow().epoch;
	let (slab, control) = fixture.held_parts();
	let visible = visible_epoch(&control);
	let held_epoch = visible.epoch;
	let held_tenant = applied_state(&control)
		.await
		.tenants
		.contains_key(&TenantId::ZERO);
	drop(control);
	let (key, owner_on_leader, owner_on_admitted) =
		key_owned_by_node_1(&fixture, "admission-write-");
	let key_found = key.is_some();
	let key = key.unwrap_or_else(|| b"admission-write-without-primary".to_vec());
	let identity = Identity::blake3_tenant(TenantId::ZERO, &key);
	let value = b"admission-write-value".to_vec();
	let held_write_id = write_id([0xd2; 16], 1);
	let held_dir = fixture.held_dir();

	let local_before = slab
		.lookup(TenantId::ZERO, identity)
		.map_err(|e| e.to_string());
	let durable_before = slab_and_index(&store_digest_excluding(&held_dir, &["LOCK"]));
	let leader_before = fixture
		.leader
		.raft
		.metrics()
		.borrow()
		.last_log_index
		.unwrap_or(0);
	let unadmitted = write_at(&fixture.network, 2, held_epoch, held_write_id, &key, &value).await;
	let local_after = slab
		.lookup(TenantId::ZERO, identity)
		.map_err(|e| e.to_string());
	drop(slab);
	let durable_after = slab_and_index(&store_digest_excluding(&held_dir, &["LOCK"]));
	let durable_delta = digest_delta(&durable_before, &durable_after);
	let member_reads = [
		read_at(&fixture.network, 1, cluster_epoch, &key).await,
		read_at(&fixture.network, 3, cluster_epoch, &key).await,
	];
	let absences = [absence(&member_reads[0]), absence(&member_reads[1])];
	let leader_after = fixture
		.leader
		.raft
		.metrics()
		.borrow()
		.last_log_index
		.unwrap_or(0);
	let interval = if leader_after > leader_before {
		let mut reader = fixture.leader.log_store.clone();
		reader
			.try_get_log_entries(leader_before + 1..=leader_after)
			.await
			.map_err(|error| error.to_string())
	} else {
		Ok(Vec::new())
	};
	let uuid = format!("{:?}", held_write_id.client_uuid);
	let (interval_entries, naming): (Vec<String>, Vec<String>) = match &interval {
		Ok(entries) => {
			let naming = entries
				.iter()
				.filter(|entry| {
					matches!(
						&entry.payload,
						openraft::EntryPayload::Normal(
							crate::consensus::core::WendelonRequest::Finalize(finalization)
						) if finalization.key_identity == identity
					) || format!("{:?}", entry.payload).contains(&uuid)
				})
				.map(|entry| format!("{}: {:?}", entry.log_id.index, entry.payload))
				.collect();
			let described = entries
				.iter()
				.map(|entry| {
					let text = format!("{:?}", entry.payload);
					format!(
						"{}: {}",
						entry.log_id.index,
						text.split(['(', ' ', '{']).next().unwrap_or_default()
					)
				})
				.collect();
			(described, naming)
		}
		Err(error) => (vec![format!("unreadable: {error}")], Vec::new()),
	};

	let (written, write_answers) =
		write_until_settled(&fixture.network, &fixture.leader, [0xd3; 16], &key, &value).await;
	let leader_epoch = fixture.leader.epoch_tx.borrow().epoch;
	let readback = read_at(&fixture.network, 1, leader_epoch, &key).await;
	let (leads_after, leadership_after) = node_1_leads(&fixture.leader).await;
	let (outside_after, ring_after) = outside_the_ring(&fixture.leader, 2).await;
	let held_outcome = fixture.stop().await;

	let status = format!(
		"held node 2 write: {}\n\
		 request epoch {held_epoch} (the held node's visible epoch); cluster epoch \
		 {cluster_epoch}\n",
		summarize(&unadmitted, WriteAnswer::summary)
	);
	let status_file = persist_status(TEST, &status);
	let record = format!(
		"{status}\
		 status file: {}\n\
		 held node holds the default tenant: {held_tenant}\n\
		 leadership before: {leadership_before}; after: {leadership_after}\n\
		 key {:?}: owner on node 1's ring {owner_on_leader:?}, on node 3's ring \
		 {owner_on_admitted:?}; held write id {held_write_id:?}\n\
		 local: held slab index entry before {local_before:?}, after {local_after:?}\n\
		 durable: held slab and index files before {durable_before:#?}\n\
		 durable delta across the write: {durable_delta:?}\n\
		 forwarded: leader log {leader_before}..={leader_after}: {interval_entries:?}; entries \
		 naming the write: {naming:?}\n\
		 admitted member absence reads: node 1 {} ({absence_1}), node 3 {} ({absence_3})\n\
		 ring before: {ring_before}\n\
		 ring after: {ring_after}\n\
		 positive control write at node 1 (distinct write id): {}; answers {write_answers:?}\n\
		 positive control readback at node 1: {}\n\
		 held joiner: {held_outcome}",
		status_file.display(),
		String::from_utf8_lossy(&key),
		summarize(&member_reads[0], ReadAnswer::summary),
		summarize(&member_reads[1], ReadAnswer::summary),
		summarize(&written, WriteAnswer::summary),
		summarize(&readback, ReadAnswer::summary),
		absence_1 = absences[0],
		absence_3 = absences[1],
	);
	assert!(
		outside_before
			&& leads_before
			&& leads_after
			&& key_found
			&& owner_on_leader == Some(n(1))
			&& owner_on_admitted == Some(n(1))
			&& matches!(local_before, Ok(None))
			&& !durable_before.is_empty()
			&& interval.is_ok(),
		"premise: the held node is outside the ring, node 1 is the Raft leader throughout, the \
		 key's primary is node 1 on node 1's and node 3's rings, the held slab index has no entry \
		 for it, the held store has slab or index files, and the leader's log interval is \
		 readable\n{record}"
	);
	assert!(
		matches!(&written, Ok(answer) if answer.status == WriteStatus::OK)
			&& matches!(&readback, Ok(answer) if answer.value.as_deref() == Some(value.as_slice())),
		"positive control: the same key written at node 1 returns OK and node 1 reads back its \
		 exact value\n{record}"
	);
	assert!(
		unadmitted.is_ok(),
		"the held node must answer the write with a well-formed WRITE_RESP (a transport error or \
		 a timeout fails the control)\n{record}"
	);
	assert!(
		matches!(&unadmitted, Ok(answer) if answer.status == NODE_NOT_ADMITTED_WRITE),
		"a node no recorded epoch contains refuses the write with NODE_NOT_ADMITTED (write status \
		 {})\n{record}",
		NODE_NOT_ADMITTED_WRITE.0
	);
	assert!(
		matches!(local_after, Ok(None)),
		"no local effect: the held slab index has no entry for the key\n{record}"
	);
	assert!(
		durable_delta.is_empty(),
		"no durable effect: the held slab and index files keep their digests\n{record}"
	);
	assert!(
		!absences.contains(&"inconclusive"),
		"inconclusive for absence: an admitted member's read did not answer KEY_NOT_FOUND or \
		 OK\n{record}"
	);
	assert!(
		naming.is_empty() && absences == ["absent", "absent"],
		"no forwarded effect: no leader log entry names the write and both admitted members read \
		 KEY_NOT_FOUND\n{record}"
	);
	assert!(
		outside_after,
		"the held node stays outside the epoch history and the Raft membership\n{record}"
	);
}

/// The fixed bound on node 2's range readiness after its admission: its
/// visible epoch contains it and its ring is installed at that epoch.
#[cfg(feature = "test-support")]
const READINESS: Duration = Duration::from_secs(10);

/// The tenant-bearing fixture for a node that holds tenant records but is in
/// no recorded epoch. It is NOT evidence about a real replacement restore.
///
/// Node 2 joins an rf 3 cluster formed by node 1, whose JOIN handling is parked
/// by the join gate at `AfterPromotion`: node 2 is already a Raft voter
/// (intentionally, that is the stage) and has applied the leader's log, so its
/// applied state holds the default tenant and its policy; the leader has not
/// yet advanced the epoch, so no recorded epoch contains node 2.
///
/// Before the probes, one key is chosen whose primary on the ring of the
/// admitted membership (node 1's epoch plus node 2 with the capabilities of its
/// JOIN request) is node 1, with node 2 a replica: a range node 2 can serve
/// once admitted, with no migration to it. No member ever writes the key, so
/// its known state is absent. A client sends node 2, at the epoch it holds
/// visible, one SERIALIZABLE point read and one QUORUM write of that key.
///
/// Intended behaviour: both are refused with `NODE_NOT_ADMITTED`
/// ([`NODE_NOT_ADMITTED_READ`], [`NODE_NOT_ADMITTED_WRITE`]), and the write
/// leaves node 2's slab index without an entry for the key. Same-node,
/// read-only positive control: the gate is released; within [`READINESS`]
/// node 2's visible epoch contains it and its ring is installed at that epoch
/// with node 1 the key's primary and node 2 a replica; then the same read
/// (same tenant, key and consistency) on node 2 at its then-visible epoch
/// answers `KEY_NOT_FOUND`, the served result for an absent key. No leadership
/// transfer.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_joiner_holding_tenant_records_refuses_data_until_its_epoch_is_recorded() {
	use crate::network::control_server::join_test_support::{JoinGateStage, JoinPromotionGate};
	use crate::network::ring::{RingRouter, RingState};
	use crate::network::transport::{
		NodeCapabilitySet, NodeRoleSet, PeerCapabilities, TransportTierSet,
	};
	const TEST: &str =
		"a_promoted_joiner_holding_tenant_records_refuses_data_until_its_epoch_is_recorded";
	let network = Arc::new(SimulatedTransportNetwork::default());
	let cluster = [1, 2];
	let gate = JoinPromotionGate::new(2, JoinGateStage::AfterPromotion);
	let release_on_drop = gate.release_on_drop();
	let (_leader_dir, mut leader_cfg) = member("promoted", 1, CLUSTER_RF, None, &cluster);
	leader_cfg.join_promotion_gate = Some(gate.clone());
	let leader = start(leader_cfg.clone(), &network).await.unwrap();
	wait_for_default_tenant(&leader).await;
	let (_joiner_dir, mut joiner_cfg) = member("promoted", 2, CLUSTER_RF, Some(1), &cluster);
	enroll(&leader_cfg, &joiner_cfg);
	let probe = StartupProbe::default();
	joiner_cfg.startup_probe = Some(probe.clone());
	let joiner = tokio::spawn(WendelonNode::bootstrap_with_provider(
		joiner_cfg,
		provider(2, &network),
	));
	tokio::time::timeout(BOUND, gate.wait_promoted())
		.await
		.expect("premise: the leader promoted node 2 and parked before advancing the epoch");

	let (leader_history, leader_membership) = ring_record(&leader).await;
	let leader_voters: Vec<u32> = leader_membership.voter_ids().collect();
	let (slab, control) = {
		let (_raft, slab, control) = probe
			.recorded()
			.expect("premise: node 2's probe holds its slab manager and control server");
		(slab, control)
	};
	// Node 2 caught up as a learner before its promotion; this only waits for
	// the apply to be visible, bounded well inside the gate's own 30 s hold.
	let applied = tokio::time::timeout(Duration::from_secs(10), async {
		loop {
			let state = applied_state(&control).await;
			if state.tenants.contains_key(&TenantId::ZERO) {
				return state;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await;
	let (joiner_tenant, joiner_history) = match &applied {
		Ok(state) => (
			state
				.tenants
				.get(&TenantId::ZERO)
				.map(|tenant| format!("{tenant:?}")),
			Some(state.epoch_history.clone()),
		),
		Err(_) => (None, None),
	};
	let visible = visible_epoch(&control);
	let mut visible_peers: Vec<u32> = visible.peers.keys().map(|node| node.id).collect();
	visible_peers.sort();

	// The key, chosen before the probes on the ring of the admitted membership.
	let request = gate.promoted_request();
	let mut admitted_membership = leader.epoch_tx.borrow().as_ref().clone();
	admitted_membership.epoch += 1;
	admitted_membership.peers.insert(
		n(2),
		PeerCapabilities {
			address: request.advertise_address.clone(),
			tiers: TransportTierSet::from_u8(request.tier_bits),
			roles: NodeRoleSet::from_u8(request.role_bits),
			capabilities: NodeCapabilitySet::from_u8(request.capability_bits),
		},
	);
	let predicted = RingRouter::new(RingState::build(&admitted_membership, CLUSTER_RF));
	let placed = |ring: &RingRouter, key: &[u8]| {
		let identity = Identity::blake3_tenant(TenantId::ZERO, key);
		(
			ring.owner_of_identity(identity),
			ring.replicas_for_locality(Locality::from(identity)),
		)
	};
	let key = (0..200_000u64)
		.map(|i| format!("promoted-joiner-key-{i}").into_bytes())
		.find(|key| {
			let (owner, replicas) = placed(&predicted, key);
			owner == Some(n(1)) && replicas.contains(&n(2))
		});
	let key_found = key.is_some();
	let key = key.unwrap_or_else(|| b"promoted-joiner-key-without-placement".to_vec());
	let identity = Identity::blake3_tenant(TenantId::ZERO, &key);
	let value = b"promoted-joiner-value".to_vec();

	let held_read = read_at(&network, 2, visible.epoch, &key).await;
	let held_write = write_at(
		&network,
		2,
		visible.epoch,
		write_id([0xe2; 16], 1),
		&key,
		&value,
	)
	.await;
	let held_local = slab
		.lookup(TenantId::ZERO, identity)
		.map_err(|e| e.to_string());
	drop((slab, control));

	gate.release();
	drop(release_on_drop);
	let joined = match tokio::time::timeout(BOUND, joiner).await {
		Err(_) => Err(format!("node 2's start did not finish within {BOUND:?}")),
		Ok(Err(error)) => Err(format!("join error: {error}")),
		Ok(Ok(Err(error))) => Err(format!("node 2's start returned an error: {error}")),
		Ok(Ok(Ok(node))) => Ok(node),
	};
	drop(probe);
	let mut readiness = "node 2 did not start".to_owned();
	let mut admitted_placement = None;
	let admitted_read = match &joined {
		Ok(node) => {
			let ready = tokio::time::timeout(READINESS, async {
				loop {
					let visible = node.epoch_tx.borrow().clone();
					if visible.peers.contains_key(&n(2))
						&& node.ring.current_epoch() == visible.epoch
					{
						return visible.epoch;
					}
					tokio::time::sleep(Duration::from_millis(20)).await;
				}
			})
			.await;
			match ready {
				Ok(epoch) => {
					readiness = format!(
						"ready within {READINESS:?}: visible epoch {epoch} contains node 2 and its \
						 ring is installed at it"
					);
					admitted_placement = Some(placed(&node.ring, &key));
					Some((epoch, read_at(&network, 2, epoch, &key).await))
				}
				Err(_) => {
					readiness = format!("not ready within {READINESS:?}");
					None
				}
			}
		}
		Err(_) => None,
	};
	let (history_after, _) = ring_record(&leader).await;
	let mutation_paths = gate.mutation_path_calls();
	if let Ok(node) = &joined {
		node.handles.abort();
	}
	leader.handles.abort();

	let admitted_text = match &admitted_read {
		Some((epoch, read)) => format!("{} at epoch {epoch}", summarize(read, ReadAnswer::summary)),
		None => "not sent".to_owned(),
	};
	let status = format!(
		"promoted node 2 read: {}\n\
		 promoted node 2 write: {}\n\
		 request epoch {} (node 2's visible epoch, peers {visible_peers:?})\n\
		 same read on node 2 once admitted: {admitted_text}\n",
		summarize(&held_read, ReadAnswer::summary),
		summarize(&held_write, WriteAnswer::summary),
		visible.epoch
	);
	let status_file = persist_status(TEST, &status);
	let record = format!(
		"{status}\
		 status file: {}\n\
		 leader at the gate: voters {leader_voters:?}, epoch history {}\n\
		 node 2 applied: default tenant {joiner_tenant:?}, epoch history {}\n\
		 key {:?} (never written by a member): predicted owner and replicas {:?}; after \
		 admission {admitted_placement:?}\n\
		 node 2 slab index entry for the key after the held write: {held_local:?}\n\
		 node 2 start after release: {}\n\
		 readiness: {readiness}\n\
		 leader epoch history after: {}\n\
		 join gate mutation path calls: {mutation_paths}",
		status_file.display(),
		describe(&leader_history),
		joiner_history
			.as_ref()
			.map(describe)
			.unwrap_or_else(|| "unread".to_owned()),
		String::from_utf8_lossy(&key),
		placed(&predicted, &key),
		joined
			.as_ref()
			.map(|_| "started")
			.unwrap_or_else(|error| error.as_str()),
		describe(&history_after),
	);
	assert!(
		leader_voters.contains(&2)
			&& no_epoch_contains(&leader_history, 2)
			&& joiner_tenant.is_some()
			&& joiner_history
				.as_ref()
				.is_some_and(|history| no_epoch_contains(history, 2))
			&& key_found,
		"premise: node 2 is a voter holding the default tenant, no recorded epoch contains it, \
		 and a key was found whose admitted primary is node 1 with node 2 a replica\n{record}"
	);
	assert!(
		admitted_read.is_some()
			&& admitted_placement
				.as_ref()
				.is_some_and(|(owner, replicas)| *owner == Some(n(1)) && replicas.contains(&n(2))),
		"premise: node 2 was admitted and ready within {READINESS:?}, with node 1 the key's \
		 primary and node 2 a replica on its ring\n{record}"
	);
	assert!(
		matches!(&admitted_read, Some((_, Ok(answer))) if answer.status == ReadStatus::KEY_NOT_FOUND),
		"same-node positive control: once admitted, node 2 serves the same read of the absent key \
		 with KEY_NOT_FOUND\n{record}"
	);
	assert!(
		matches!(&held_read, Ok(answer) if answer.status == NODE_NOT_ADMITTED_READ),
		"a node holding tenant records that no recorded epoch contains refuses the read with \
		 NODE_NOT_ADMITTED (read status {})\n{record}",
		NODE_NOT_ADMITTED_READ.0
	);
	assert!(
		matches!(&held_write, Ok(answer) if answer.status == NODE_NOT_ADMITTED_WRITE),
		"a node holding tenant records that no recorded epoch contains refuses the write with \
		 NODE_NOT_ADMITTED (write status {})\n{record}",
		NODE_NOT_ADMITTED_WRITE.0
	);
	assert!(
		matches!(held_local, Ok(None)),
		"the refused write leaves node 2's slab index without an entry for the key\n{record}"
	);
}

/// One start of a stopped single-node store under `cfg`: refused with its
/// error, or started (whether in recovery after an unclean stop, and its
/// restore validation status at start) and then closed.
struct StartAttempt {
	refusal: Option<std::io::Error>,
	recovering: Option<bool>,
	validation: Option<RestoreValidationStatus>,
	closed: Option<Result<(), String>>,
	text: String,
}

async fn start_stopped_store(cfg: NodeBootstrapConfig) -> StartAttempt {
	match tokio::time::timeout(BOUND, WendelonNode::bootstrap_single_node(cfg)).await {
		Err(_) => StartAttempt {
			refusal: None,
			recovering: None,
			validation: None,
			closed: None,
			text: format!("no outcome within {BOUND:?}"),
		},
		Ok(Err(error)) => StartAttempt {
			text: format!("refused: kind {:?}: {error}", error.kind()),
			refusal: Some(error),
			recovering: None,
			validation: None,
			closed: None,
		},
		Ok(Ok(node)) => {
			let recovering = node.recovered_after_unclean_shutdown();
			let validation = node.restore_validation.borrow().clone();
			let closed = node.shutdown().await.map_err(|error| error.to_string());
			StartAttempt {
				text: format!(
					"started (recovering after an unclean stop: {recovering}; restore validation \
					 {validation:?}); its close returned {closed:?}"
				),
				refusal: None,
				recovering: Some(recovering),
				validation: Some(validation),
				closed: Some(closed),
			}
		}
	}
}

/// Whether `attempt` was refused as the ring replication factor mismatch: the
/// plan's `RingReplicationFactorMismatch`, of kind `InvalidInput`. Until that
/// type exists it is matched by its name in the error text; the implementation
/// replaces this with a typed downcast of the error's cause.
fn refused_as_rf_mismatch(attempt: &StartAttempt) -> bool {
	attempt.refusal.as_ref().is_some_and(|error| {
		error.kind() == std::io::ErrorKind::InvalidInput
			&& error.to_string().contains("RingReplicationFactorMismatch")
	})
}

/// The A5 oracle for a cleanly stopped member of an rf 3 ring reopened on the
/// same store with rf 2, in `mode`. Intended behaviour: refused with the ring
/// replication factor mismatch; every entry of the store but `LOCK` keeps its
/// bytes and no entry is added or removed; `CLEAN_SHUTDOWN` is present before
/// and after and byte-equal (asserted on its own, not excluded). Positive
/// control: the rf 3 reopen of the same store then starts clean (not in
/// recovery; restore validation `Complete`) and closes `Ok`.
async fn a_clean_reopen_with_another_rf(
	test: &str,
	tag: &str,
	mode: crate::consensus::decision_mode::DecisionMode,
) {
	let dir = crate::test_support::TestDir::new(&format!("member-admission-{tag}"));
	let mut cfg = NodeBootstrapConfig::dev(1, dir.to_path_buf(), "127.0.0.1:0".into());
	cfg.rf = CLUSTER_RF;
	cfg.decision_mode = mode;
	if mode == crate::consensus::decision_mode::DecisionMode::ParentDecisions {
		crate::node::provision_formation_intent(&cfg.data_dir).unwrap();
	}
	let node = WendelonNode::bootstrap_single_node(cfg.clone())
		.await
		.unwrap();
	let history = node.state_machine.state_snapshot().await.epoch_history;
	node.shutdown().await.unwrap();
	let clean_record = |dir: &Path| std::fs::read(dir.join("CLEAN_SHUTDOWN")).ok();
	let clean_before = clean_record(&dir);
	let segments = control_wal_segments(&dir);
	let before = store_digest_excluding(&dir, &["LOCK"]);
	assert!(
		history.keys().next_back().copied() == Some(1)
			&& clean_before.is_some()
			&& segments.iter().any(|(_, len)| *len > 0),
		"premise: the rf {CLUSTER_RF} {mode:?} member recorded its genesis edge, stopped cleanly \
		 and holds a populated numbered control WAL segment; epoch history {}, clean record \
		 {clean_before:?}, segments {segments:?}",
		describe(&history)
	);

	let mut other = cfg.clone();
	other.rf = OTHER_RF;
	let mismatched = start_stopped_store(other).await;
	let clean_after = clean_record(&dir);
	let after = store_digest_excluding(&dir, &["LOCK"]);
	let delta = digest_delta(&before, &after);
	let matching = start_stopped_store(cfg).await;

	let status = format!(
		"rf {OTHER_RF} reopen of a cleanly stopped rf {CLUSTER_RF} {mode:?} store: {}\n",
		mismatched.text
	);
	let status_file = persist_status(test, &status);
	let record = format!(
		"{status}\
		 status file: {}\n\
		 control WAL segments before: {segments:?}\n\
		 store entries changed across it (all but LOCK): {delta:#?}\n\
		 CLEAN_SHUTDOWN before {clean_before:?}, after {clean_after:?}\n\
		 then rf {CLUSTER_RF} reopen: {}",
		status_file.display(),
		matching.text
	);
	assert!(
		matching.recovering == Some(false)
			&& matching.validation == Some(RestoreValidationStatus::Complete)
			&& matches!(matching.closed, Some(Ok(()))),
		"positive control: the rf {CLUSTER_RF} reopen starts clean (not in recovery, restore \
		 validation Complete) and closes Ok\n{record}"
	);
	assert!(
		refused_as_rf_mismatch(&mismatched),
		"the rf {OTHER_RF} reopen is refused as RingReplicationFactorMismatch, kind \
		 InvalidInput\n{record}"
	);
	assert!(
		delta.is_empty(),
		"the refused reopen changes no entry of the store but LOCK\n{record}"
	);
	assert!(
		clean_after.is_some(),
		"the clean-shutdown record is present after the refused reopen\n{record}"
	);
	assert_eq!(
		clean_after, clean_before,
		"the clean-shutdown record is byte-equal across the refused reopen\n{record}"
	);
}

/// A cleanly stopped Today member of an rf 3 ring reopened with rf 2; the
/// oracle is [`a_clean_reopen_with_another_rf`]'s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cleanly_stopped_member_reopened_with_another_replication_factor_is_refused_with_every_byte_kept()
 {
	a_clean_reopen_with_another_rf(
		"a_cleanly_stopped_member_reopened_with_another_replication_factor_is_refused_with_every_byte_kept",
		"clean-reopen-rf",
		crate::consensus::decision_mode::DecisionMode::Today,
	)
	.await;
}

/// The same reopen on a ParentDecisions store: a cleanly stopped
/// ParentDecisions member of an rf 3 ring reopened with rf 2; the oracle is
/// [`a_clean_reopen_with_another_rf`]'s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_decisions_member_reopened_with_another_replication_factor_is_refused_with_every_byte_kept()
 {
	a_clean_reopen_with_another_rf(
		"a_parent_decisions_member_reopened_with_another_replication_factor_is_refused_with_every_byte_kept",
		"parent-decisions-reopen-rf",
		crate::consensus::decision_mode::DecisionMode::ParentDecisions,
	)
	.await;
}

/// The page-aligned records of a control WAL segment walked by their headers:
/// each record's offset and length (header, body and checksum), and the offset
/// the walk stopped at (the segment's length when every record is whole).
fn wal_records(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
	let header_size = std::mem::size_of::<WALRecordHeader>();
	let align = crate::storage::io_uring::DIRECT_IO_ALIGN;
	let mut records = Vec::new();
	let mut offset = 0;
	while offset + header_size <= bytes.len() {
		let header: WALRecordHeader =
			bytemuck::pod_read_unaligned(&bytes[offset..offset + header_size]);
		let total = header_size
			.saturating_add(header.body_len as usize)
			.saturating_add(4);
		let padded = total.div_ceil(align).saturating_mul(align);
		if offset.saturating_add(padded) > bytes.len() {
			break;
		}
		records.push((offset, total));
		offset += padded;
	}
	(records, offset)
}

/// A member of an rf 3 ring stopped uncleanly with a torn control WAL tail,
/// reopened on the same store with rf 2. Today mode.
///
/// Method: the member is closed in order, then its clean-shutdown record is
/// removed (the stop is unclean to the next owner, as a crash leaves it), and a
/// torn record is appended to its last numbered control WAL segment: a copy of
/// the segment's last record's header and the first half of its body, short of
/// the record's checksum and page (the shape a write cut off mid-record leaves,
/// which open treats as a torn tail and truncates). No committed entry is lost.
///
/// Intended behaviour: refused with the ring replication factor mismatch, with
/// no recovery repair: every entry of the store but `LOCK` keeps its bytes, the
/// torn tail included (not truncated), and `CLEAN_SHUTDOWN` stays absent.
/// Positive control: the rf 3 reopen then starts in recovery (the unclean stop
/// was kept), its open leaves no partial record in the segment, and it closes
/// `Ok`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_uncleanly_stopped_member_reopened_with_another_replication_factor_keeps_its_torn_tail()
{
	const TEST: &str =
		"an_uncleanly_stopped_member_reopened_with_another_replication_factor_keeps_its_torn_tail";
	let dir = crate::test_support::TestDir::new("member-admission-torn-reopen-rf");
	let mut cfg = NodeBootstrapConfig::dev(1, dir.to_path_buf(), "127.0.0.1:0".into());
	cfg.rf = CLUSTER_RF;
	let node = WendelonNode::bootstrap_single_node(cfg.clone())
		.await
		.unwrap();
	let history = node.state_machine.state_snapshot().await.epoch_history;
	node.shutdown().await.unwrap();
	std::fs::remove_file(dir.join("CLEAN_SHUTDOWN")).unwrap();
	let segments = control_wal_segments(&dir);
	let (last_segment, whole_len) = segments.last().cloned().unwrap_or_default();
	let segment_path = dir.join(&last_segment);
	let whole = std::fs::read(&segment_path).unwrap_or_default();
	let (records, walked_to) = wal_records(&whole);
	let header_size = std::mem::size_of::<WALRecordHeader>();
	let torn = records.last().map(|(offset, total)| {
		let body_len = total - header_size - 4;
		whole[*offset..*offset + header_size + body_len / 2].to_vec()
	});
	if let Some(torn) = &torn {
		use std::io::Write;
		let mut file = std::fs::OpenOptions::new()
			.append(true)
			.open(&segment_path)
			.unwrap();
		file.write_all(torn).unwrap();
		file.sync_all().unwrap();
	}
	let torn_len = std::fs::metadata(&segment_path).map(|meta| meta.len()).ok();
	assert!(
		history.keys().next_back().copied() == Some(1)
			&& !dir.join("CLEAN_SHUTDOWN").exists()
			&& whole_len > 0
			&& !records.is_empty()
			&& walked_to == whole.len()
			&& torn.is_some()
			&& torn_len == Some(whole_len + torn.as_ref().map_or(0, |t| t.len() as u64)),
		"premise: the rf {CLUSTER_RF} member recorded its genesis edge, has no clean-shutdown \
		 record, and its last segment {last_segment} ({whole_len} bytes, {} whole records, walk \
		 stopped at {walked_to}) now ends with a {}-byte torn record ({torn_len:?} bytes)",
		records.len(),
		torn.as_ref().map_or(0, Vec::len)
	);
	let before = store_digest_excluding(&dir, &["LOCK"]);

	let mut other = cfg.clone();
	other.rf = OTHER_RF;
	let mismatched = start_stopped_store(other).await;
	let clean_after = dir.join("CLEAN_SHUTDOWN").exists();
	let after = store_digest_excluding(&dir, &["LOCK"]);
	let delta = digest_delta(&before, &after);
	let segment_after_mismatched = std::fs::metadata(&segment_path).map(|meta| meta.len()).ok();
	let matching = start_stopped_store(cfg).await;
	let reopened = std::fs::read(&segment_path).unwrap_or_default();
	let (reopened_records, reopened_walk) = wal_records(&reopened);

	let status = format!(
		"rf {OTHER_RF} reopen of an uncleanly stopped rf {CLUSTER_RF} store with a torn tail: {}\n",
		mismatched.text
	);
	let status_file = persist_status(TEST, &status);
	let record = format!(
		"{status}\
		 status file: {}\n\
		 last segment {last_segment}: {whole_len} bytes whole, {} records; {torn_len:?} bytes \
		 with the {}-byte torn record; {segment_after_mismatched:?} bytes after the rf \
		 {OTHER_RF} reopen\n\
		 store entries changed across it (all but LOCK): {delta:#?}\n\
		 CLEAN_SHUTDOWN present after it: {clean_after}\n\
		 then rf {CLUSTER_RF} reopen: {}\n\
		 segment after that reopen: {} bytes, {} whole records, walk stopped at \
		 {reopened_walk}",
		status_file.display(),
		records.len(),
		torn.as_ref().map_or(0, Vec::len),
		matching.text,
		reopened.len(),
		reopened_records.len(),
	);
	assert!(
		matching.refusal.is_none()
			&& matches!(matching.closed, Some(Ok(())))
			&& reopened_walk == reopened.len(),
		"positive control: the rf {CLUSTER_RF} reopen starts, leaves no partial record in the \
		 segment, and closes Ok\n{record}"
	);
	assert!(
		refused_as_rf_mismatch(&mismatched),
		"the rf {OTHER_RF} reopen is refused as RingReplicationFactorMismatch, kind \
		 InvalidInput\n{record}"
	);
	assert!(
		delta.is_empty(),
		"the refused reopen changes no entry of the store but LOCK, the torn tail \
		 included\n{record}"
	);
	assert!(
		!clean_after,
		"the refused reopen leaves the clean-shutdown record absent\n{record}"
	);
	assert_eq!(
		matching.recovering,
		Some(true),
		"the rf {CLUSTER_RF} reopen after the refusal still finds the unclean stop and starts in \
		 recovery\n{record}"
	);
}
