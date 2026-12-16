//! Per-cluster mTLS PKI generation for Wendelon and Toron trust domains (ADR 0769 D3).

use std::collections::BTreeMap;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use rcgen::{CertificateParams, DnType, ExtendedKeyUsagePurpose, KeyUsagePurpose, SanType};
use uuid::Uuid;

pub const DOMAIN: &str = "cluster.local";
pub const NODES: [u32; 3] = [1, 2, 3];

/// Non-member node indices used for tenant storage credentials (disjoint from `NODES`).
pub fn storage_node_index(tenant_id: u64) -> u32 {
	let idx = 10 + u32::try_from(tenant_id).expect("tenant id fits u32");
	assert!(
		!NODES.contains(&idx),
		"storage node index {idx} must be disjoint from cluster members {NODES:?}"
	);
	idx
}

pub fn write_private(path: &Path, contents: &[u8]) {
	std::fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.mode(0o600)
		.open(path)
		.and_then(|mut file| file.write_all(contents))
		.unwrap_or_else(|error| panic!("write private {}: {error}", path.display()));
}

#[derive(Clone, Debug)]
pub struct CertPair {
	pub cert: PathBuf,
	pub key: PathBuf,
}

#[derive(Clone, Debug)]
pub struct ClusterPki {
	pub dir: PathBuf,
	pub node_ca: PathBuf,
	pub operator_ca: PathBuf,
	pub operator: CertPair,
	/// Tenant storage credentials (`tenant_id -> CertPair`), signed by `node_ca`.
	pub storage: BTreeMap<u64, CertPair>,
	/// Toron mTLS CA (`toron_ca`), independent of Wendelon's CAs.
	pub toron_ca: PathBuf,
	/// Toron listener cert/key per worker UUID (`toron-<uuid>.cluster.local`).
	pub toron_listeners: BTreeMap<Uuid, CertPair>,
	/// Toron SQL client cert/key per tenant (`client-<tenant>.cluster.local`).
	pub sql_clients: BTreeMap<u64, CertPair>,
	/// Toron observability monitor cert/key (`monitor-e2e.cluster.local`).
	pub toron_monitor: CertPair,
}

impl ClusterPki {
	/// Generates fresh Wendelon (`node_ca`, `operator_ca`) and Toron (`toron_ca`) CAs and
	/// leaf certificates for `NODES`, the operator, every tenant in `tenants`, and every
	/// Toron worker UUID in `toron_workers`.
	pub fn generate(dir: &Path, label: &str, tenants: &[u64], toron_workers: &[Uuid]) -> Self {
		std::fs::create_dir_all(dir).expect("create PKI directory");

		let node_ca_pem = tls_pki::generate_ca(&format!("{label}-node-ca")).unwrap();
		let operator_ca_pem = tls_pki::generate_ca(&format!("{label}-operator-ca")).unwrap();
		let toron_ca_pem = tls_pki::generate_ca(&format!("{label}-toron-ca")).unwrap();

		let node_ca =
			tls_pki::load_ca(&node_ca_pem.cert, node_ca_pem.key.as_deref().unwrap()).unwrap();
		let operator_ca = tls_pki::load_ca(
			&operator_ca_pem.cert,
			operator_ca_pem.key.as_deref().unwrap(),
		)
		.unwrap();
		let toron_ca =
			tls_pki::load_ca(&toron_ca_pem.cert, toron_ca_pem.key.as_deref().unwrap()).unwrap();

		let node_ca_path = dir.join("node-ca.crt");
		let operator_ca_path = dir.join("operator-ca.crt");
		let toron_ca_path = dir.join("toron-ca.crt");
		std::fs::write(&node_ca_path, &node_ca_pem.cert).unwrap();
		std::fs::write(&operator_ca_path, &operator_ca_pem.cert).unwrap();
		std::fs::write(&toron_ca_path, &toron_ca_pem.cert).unwrap();

		for id in NODES {
			let leaf = tls_pki::claimed_leaf(
				&format!("{label}-node-{id}"),
				Some(format!("node-{id}.{DOMAIN}")),
				"data_node",
				None,
				id.to_le_bytes().to_vec(),
			)
			.unwrap();
			std::fs::write(
				dir.join(format!("node-{id}.crt")),
				leaf.serialize_pem_with_signer(&node_ca).unwrap(),
			)
			.unwrap();
			write_private(
				&dir.join(format!("node-{id}.key")),
				leaf.serialize_private_key_pem().as_bytes(),
			);
		}

		let op = tls_pki::issue_operator(
			&operator_ca,
			&format!("{label}-operator"),
			format!("{label}-operator").as_bytes(),
		)
		.unwrap();
		let operator = write_pair(dir, "operator", &op.cert, op.key.as_deref().unwrap());

		let mut storage = BTreeMap::new();
		let mut sql_clients = BTreeMap::new();
		for &tenant in tenants {
			assert!(tenant > 0, "tenant id must be positive");
			let st = tls_pki::issue_storage(
				&node_ca,
				&tenant.to_string(),
				DOMAIN,
				storage_node_index(tenant),
			)
			.unwrap();
			storage.insert(
				tenant,
				write_pair(
					dir,
					&format!("storage-t{tenant}"),
					&st.cert,
					st.key.as_deref().unwrap(),
				),
			);

			let client = issue_dns_leaf(
				&toron_ca,
				&format!("{label}-sql-client-{tenant}"),
				&format!("client-{tenant}.{DOMAIN}"),
				ExtendedKeyUsagePurpose::ClientAuth,
			);
			sql_clients.insert(
				tenant,
				write_pair(dir, &format!("sql-client-t{tenant}"), &client.0, &client.1),
			);
		}

		let mut toron_listeners = BTreeMap::new();
		for &worker_id in toron_workers {
			let worker_str = worker_id.to_string();
			let listener = tls_pki::issue_listener(&toron_ca, &worker_str, DOMAIN).unwrap();
			toron_listeners.insert(
				worker_id,
				write_pair(
					dir,
					&format!("toron-listener-{worker_id}"),
					&listener.cert,
					listener.key.as_deref().unwrap(),
				),
			);
		}

		let monitor = issue_dns_leaf(
			&toron_ca,
			&format!("{label}-monitor"),
			&format!("monitor-e2e.{DOMAIN}"),
			ExtendedKeyUsagePurpose::ClientAuth,
		);
		let toron_monitor = write_pair(dir, "toron-monitor", &monitor.0, &monitor.1);

		Self {
			dir: dir.to_path_buf(),
			node_ca: node_ca_path,
			operator_ca: operator_ca_path,
			operator,
			storage,
			toron_ca: toron_ca_path,
			toron_listeners,
			sql_clients,
			toron_monitor,
		}
	}

	pub fn toron_server_name(worker_id: Uuid) -> String {
		format!("toron-{worker_id}.{DOMAIN}")
	}

	pub fn storage_for(&self, tenant: u64) -> &CertPair {
		self.storage
			.get(&tenant)
			.unwrap_or_else(|| panic!("no storage cert generated for tenant {tenant}"))
	}

	pub fn sql_client_for(&self, tenant: u64) -> &CertPair {
		self.sql_clients
			.get(&tenant)
			.unwrap_or_else(|| panic!("no SQL client cert generated for tenant {tenant}"))
	}

	pub fn toron_listener_for(&self, worker_id: Uuid) -> &CertPair {
		self.toron_listeners
			.get(&worker_id)
			.unwrap_or_else(|| panic!("no Toron listener cert generated for worker {worker_id}"))
	}
}

fn write_pair(dir: &Path, stem: &str, cert_pem: &str, key_pem: &str) -> CertPair {
	let cert = dir.join(format!("{stem}.crt"));
	let key = dir.join(format!("{stem}.key"));
	std::fs::write(&cert, cert_pem).unwrap();
	write_private(&key, key_pem.as_bytes());
	CertPair { cert, key }
}

fn issue_dns_leaf(
	ca: &rcgen::Certificate,
	common_name: &str,
	dns_san: &str,
	eku: ExtendedKeyUsagePurpose,
) -> (String, String) {
	let mut params = CertificateParams::default();
	params
		.distinguished_name
		.push(DnType::CommonName, common_name);
	params.subject_alt_names = vec![SanType::DnsName(dns_san.to_owned())];
	params.key_usages = vec![
		KeyUsagePurpose::DigitalSignature,
		KeyUsagePurpose::KeyEncipherment,
	];
	params.extended_key_usages = vec![eku];
	let leaf = rcgen::Certificate::from_params(params).expect("generate DNS leaf cert");
	let cert = leaf
		.serialize_pem_with_signer(ca)
		.expect("sign DNS leaf cert");
	let key = leaf.serialize_private_key_pem();
	(cert, key)
}

#[cfg(test)]
mod tests {
	use std::os::unix::fs::PermissionsExt as _;

	use super::*;

	#[test]
	fn generated_pki_has_distinct_trust_domains_and_owner_only_keys() {
		let tmp = std::env::temp_dir().join(format!("nilket-e2e-pki-unit-{}", Uuid::new_v4()));
		let w1 = Uuid::new_v4();
		let w2 = Uuid::new_v4();
		let pki_a = ClusterPki::generate(&tmp.join("a"), "alpha", &[1, 2], &[w1]);
		let pki_b = ClusterPki::generate(&tmp.join("b"), "beta", &[1], &[w2]);

		assert_ne!(
			std::fs::read(&pki_a.node_ca).unwrap(),
			std::fs::read(&pki_b.node_ca).unwrap()
		);
		assert_ne!(
			std::fs::read(&pki_a.toron_ca).unwrap(),
			std::fs::read(&pki_b.toron_ca).unwrap()
		);
		for key in [
			&pki_a.operator.key,
			&pki_a.storage_for(1).key,
			&pki_a.storage_for(2).key,
			&pki_a.sql_client_for(1).key,
			&pki_a.toron_listener_for(w1).key,
			&pki_a.toron_monitor.key,
		] {
			let mode = std::fs::metadata(key).unwrap().permissions().mode() & 0o777;
			assert_eq!(mode, 0o600, "key {} must be 0600", key.display());
		}

		// Verify SQL client cert passes tls_pki client loader cleanly.
		let mat = tls_pki::TlsMaterial::load_client(
			&pki_a.sql_client_for(1).cert,
			&pki_a.sql_client_for(1).key,
			&pki_a.toron_ca,
		)
		.expect("load SQL client material");
		let sans = tls_pki::extract_dns_sans(&mat.cert_chain[0]).expect("extract DNS SAN");
		assert_eq!(sans, vec!["client-1.cluster.local"]);

		let _ = std::fs::remove_dir_all(&tmp);
	}
}
