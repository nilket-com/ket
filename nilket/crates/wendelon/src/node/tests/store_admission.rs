use std::collections::BTreeMap;
use std::fs;

use super::*;
use crate::consensus::decision_mode::DecisionMode;

// Include the relative name and type of every entry, including empty directories.
fn contents(root: &std::path::Path) -> BTreeMap<PathBuf, Option<blake3::Hash>> {
	let mut result = BTreeMap::new();
	let mut pending = vec![root.to_path_buf()];
	while let Some(dir) = pending.pop() {
		for entry in fs::read_dir(dir).unwrap() {
			let entry = entry.unwrap();
			let path = entry.path();
			let name = path.strip_prefix(root).unwrap().to_path_buf();
			let ty = entry.file_type().unwrap();
			let content = if ty.is_dir() {
				pending.push(path);
				None
			} else {
				assert!(ty.is_file(), "unexpected fixture entry {path:?}");
				Some(
					blake3::Hasher::new()
						.update_reader(fs::File::open(path).unwrap())
						.unwrap()
						.finalize(),
				)
			};
			result.insert(name, content);
		}
	}
	result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pd_refusal_preserves_a_populated_today_store_and_its_clean_reopen() {
	let dir = tempdir("rt1-today");
	let today = NodeBootstrapConfig::dev(7018, dir.to_path_buf(), "127.0.0.1:0".into());
	let node = WendelonNode::bootstrap_single_node(today.clone())
		.await
		.unwrap();
	wait_for_local_leader(&node).await;
	wait_for_default_tenant_kek(&node).await;
	let key = Identity::blake3(b"rt1-key");
	let payload = b"survives a refused start";
	node.slab
		.append(
			TenantId::ZERO,
			key,
			HybridTimestamp {
				physical_ms: 1,
				logical: 0,
				node_id: node.local_node.id,
			},
			payload,
		)
		.await
		.unwrap();
	node.slab.fsync_all_local_slabs().await.unwrap();
	node.shutdown().await.unwrap();
	assert!(dir.join("CLEAN_SHUTDOWN").is_file());
	assert!(!dir.join("PARENT_DECISIONS").exists());
	let before = contents(&dir);

	let mut pd = today.clone();
	pd.decision_mode = DecisionMode::ParentDecisions;
	let error = WendelonNode::bootstrap_single_node(pd)
		.await
		.err()
		.expect("authority mismatch");
	assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
	let after = contents(&dir);
	let node = WendelonNode::bootstrap_single_node(today).await.unwrap();
	let was_clean = !node.recovered_after_unclean_shutdown();
	let location = node.slab.lookup(TenantId::ZERO, key).unwrap().unwrap();
	assert_eq!(node.slab.read(location).await.unwrap(), payload);
	node.shutdown().await.unwrap();
	assert_eq!(
		after, before,
		"refusal changed directory contents; next Today start clean={was_clean}, refusal={error}"
	);
	assert!(was_clean);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pd_admits_a_freshly_initialized_clean_store_without_a_marker() {
	let dir = tempdir("rt1-init");
	let mut pd = NodeBootstrapConfig::dev(7019, dir.to_path_buf(), "127.0.0.1:0".into());
	pd.decision_mode = DecisionMode::ParentDecisions;
	provision_formation_intent(&dir).unwrap();
	let owner = DataDirectoryOwner::acquire_existing(&dir).unwrap();
	owner.close(Duration::from_secs(5)).await.unwrap();
	drop(owner);
	assert!(dir.join("CLEAN_SHUTDOWN").is_file());
	assert!(!dir.join("PARENT_DECISIONS").exists());
	let node = WendelonNode::bootstrap_single_node(pd).await.unwrap();
	assert!(!node.recovered_after_unclean_shutdown());
	node.shutdown().await.unwrap();
	assert!(dir.join("PARENT_DECISIONS").is_file());
}
