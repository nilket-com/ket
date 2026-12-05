//! A member's admission to the ring, on real nodes over the simulated
//! transport: a joiner or a reopened member configured with a ring replication
//! factor other than the cluster's, and a fresh joiner's data listener before
//! the leader has admitted it. Today mode.

use super::*;
use crate::network::core::{HRFT_MAGIC, read_frame, write_frame};
use crate::network::pool::BufPool;
use crate::network::transport::{TransportProvider, TransportTier};
use crate::node::startup_ownership_tests::StartupFault;
use crate::schema::{
	Consistency, FrameHeader, HybridTimestamp, Identity, Locality, MsgType, NodeId,
	ReadRequestMeta, ReadResponseMeta, ReadStatus, TenantId, read_key_schema,
};
use crate::simulator::network::{SimulatedTransportNetwork, SimulatedTransportProvider};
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
	fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, String>) {
		for entry in std::fs::read_dir(dir).unwrap() {
			let path = entry.unwrap().path();
			let relative = path.strip_prefix(root).unwrap().to_path_buf();
			if dir == root
				&& OWNERSHIP_BOOKKEEPING
					.iter()
					.any(|name| relative.as_os_str() == *name)
			{
				continue;
			}
			let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
			if kind.is_symlink() {
				let target = std::fs::read_link(&path).unwrap();
				out.insert(relative, format!("symlink -> {}", target.display()));
			} else if kind.is_dir() {
				out.insert(relative, "directory".to_owned());
				walk(root, &path, out);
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
	walk(root, root, &mut out);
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
