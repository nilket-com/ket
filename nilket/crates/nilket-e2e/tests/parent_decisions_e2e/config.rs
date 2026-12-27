//! Config renderers, port reservation, and fail-closed binary resolution (ADR 0769 D2-D4).

use std::ffi::OsString;
use std::fmt::Write as _;
use std::io::Read as _;
use std::os::linux::net::SocketAddrExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::{SocketAddr, UnixListener};
use std::path::{Path, PathBuf};

use uuid::Uuid;

use super::pki::{ClusterPki, DOMAIN, NODES};

pub const NILKET_E2E_BIN_ENV: &str = "NILKET_E2E_BIN";
pub const PARENT_DECISIONS_MARKER_FILE: &str = "PARENT_DECISIONS";
pub const PARENT_DECISIONS_MARKER_BYTES: &[u8] = b"parent-decisions-v30\n";

/// Resolves `NILKET_E2E_BIN` from the environment, failing closed (never skipping) when
/// unset, empty, missing, or non-executable.
pub fn nilket_bin() -> PathBuf {
	resolve_nilket_bin_from(std::env::var_os(NILKET_E2E_BIN_ENV))
		.unwrap_or_else(|error| panic!("{error}"))
}

pub fn resolve_nilket_bin_from(raw: Option<OsString>) -> Result<PathBuf, String> {
	let Some(raw) = raw.filter(|value| !value.is_empty()) else {
		return Err(format!(
			"{NILKET_E2E_BIN_ENV} is not set or empty: live ADR 0769 tests require the built nilket binary and never skip"
		));
	};
	let path = PathBuf::from(raw);
	let meta = std::fs::metadata(&path).map_err(|error| {
		format!(
			"{NILKET_E2E_BIN_ENV}={} is not accessible: {error}",
			path.display()
		)
	})?;
	if !meta.is_file() {
		return Err(format!(
			"{NILKET_E2E_BIN_ENV}={} is not a regular file",
			path.display()
		));
	}
	if meta.permissions().mode() & 0o111 == 0 {
		return Err(format!(
			"{NILKET_E2E_BIN_ENV}={} is not executable (mode {:o})",
			path.display(),
			meta.permissions().mode() & 0o777
		));
	}
	Ok(path)
}

pub fn random32() -> [u8; 32] {
	let mut bytes = [0u8; 32];
	std::fs::File::open("/dev/urandom")
		.and_then(|mut file| file.read_exact(&mut bytes))
		.expect("read OS randomness from /dev/urandom");
	bytes
}

pub fn hex32(bytes: [u8; 32]) -> String {
	bytes.iter().fold(String::new(), |mut out, byte| {
		write!(out, "{byte:02x}").unwrap();
		out
	})
}

/// A port for which `free` succeeds and which no test process has claimed. The caller's daemon
/// binds it later, and until then two others could take it:
/// - The kernel gives any socket bound to port 0, and any outgoing connection, a port of its
///   automatic range. The ports here lie below that range.
/// - Another test process could choose the same one. So each is claimed by an abstract socket
///   of its name, which one process can hold, for as long as this process lives.
pub fn pick_port(free: impl Fn(u16) -> std::io::Result<()>) -> u16 {
	static CLAIMS: std::sync::Mutex<Vec<UnixListener>> = std::sync::Mutex::new(Vec::new());
	const FIRST: u16 = 20_000;
	let end = automatic_ports_start().min(32_000);
	assert!(
		end > FIRST,
		"no fixture ports below the automatic range at {end}"
	);
	let width = end - FIRST;
	let random = random32();
	let start = u16::from_le_bytes([random[0], random[1]]) % width;
	for offset in 0..width {
		let port = FIRST + (start + offset) % width;
		let taken = claim_port(port).and_then(|claim| free(port).map(|()| claim));
		match taken {
			Ok(claim) => {
				CLAIMS.lock().unwrap().push(claim);
				return port;
			}
			Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {}
			Err(error) => panic!("reserve port {port}: {error}"),
		}
	}
	panic!("no free fixture port from {FIRST} to {end}");
}

/// Claims `port` among all test processes, until the claim is dropped or the process ends.
pub fn claim_port(port: u16) -> std::io::Result<UnixListener> {
	UnixListener::bind_addr(&SocketAddr::from_abstract_name(format!(
		"nilket-e2e-port-{port}"
	))?)
}

/// The first port of the range from which the kernel gives ports by itself.
pub fn automatic_ports_start() -> u16 {
	std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
		.expect("read the automatic port range")
		.split_whitespace()
		.next()
		.expect("the automatic port range has a start")
		.parse()
		.expect("the automatic port range starts with a port")
}

/// Reserves one loopback port unused on both UDP and TCP (Wendelon QUIC + TCP-TLS listeners
/// share the node's advertised port). Released immediately before daemon spawn.
pub fn reserve_shared_port() -> u16 {
	pick_port(|port| {
		let _udp = std::net::UdpSocket::bind(("127.0.0.1", port))?;
		std::net::TcpListener::bind(("127.0.0.1", port)).map(drop)
	})
}

pub fn reserve_tcp_port() -> u16 {
	pick_port(|port| std::net::TcpListener::bind(("127.0.0.1", port)).map(drop))
}

/// Free on every address: Toron's SQL listener binds all of them.
pub fn reserve_udp_port() -> u16 {
	pick_port(|port| std::net::UdpSocket::bind(("0.0.0.0", port)).map(drop))
}

#[derive(Clone)]
pub struct NodeSecrets {
	pub lease: [u8; 32],
	pub transfer: [u8; 32],
	pub audit: [u8; 32],
	pub decision: [u8; 32],
}

impl NodeSecrets {
	pub fn generate_for_cluster() -> Vec<Self> {
		NODES
			.iter()
			.map(|_| Self {
				lease: random32(),
				transfer: random32(),
				audit: random32(),
				decision: random32(),
			})
			.collect()
	}
}

pub struct TrustedSignerTables {
	pub lease: String,
	pub transfer: String,
	pub audit: String,
	pub decision: String,
}

impl TrustedSignerTables {
	pub fn from_secrets(secrets: &[NodeSecrets]) -> Self {
		let mut lease = String::new();
		let mut transfer = String::new();
		let mut audit = String::new();
		let mut decision = String::new();
		for (id, secret) in NODES.iter().zip(secrets) {
			writeln!(
				lease,
				"\"{id}\" = \"{}\"",
				hex32(wendelon::network::lease_verifying_key_bytes(secret.lease))
			)
			.unwrap();
			writeln!(
				transfer,
				"\"{id}\" = \"{}\"",
				hex32(wendelon::network::transfer_verifying_key_bytes(
					secret.transfer
				))
			)
			.unwrap();
			writeln!(
				audit,
				"\"{id}\" = \"{}\"",
				hex32(wendelon::network::audit_root_verifying_key_bytes(
					secret.audit
				))
			)
			.unwrap();
			writeln!(
				decision,
				"\"{id}\" = \"{}\"",
				hex32(
					wendelon::consensus::decisions::decision_verifying_key_bytes(secret.decision)
				)
			)
			.unwrap();
		}
		Self {
			lease,
			transfer,
			audit,
			decision,
		}
	}
}

pub struct WendelonNodeConfigParams<'a> {
	pub node_id: u32,
	pub advertise_address: &'a str,
	pub seed_node_id: u32,
	pub seed_address: &'a str,
	pub health_addr: &'a str,
	pub ready_addr: &'a str,
	pub metrics_addr: &'a str,
	pub secret: &'a NodeSecrets,
	pub trusted: &'a TrustedSignerTables,
	pub pki: &'a ClusterPki,
}

/// Renders one `wendelon.toml` for Phase 0 (`cluster.decision_authority = "parent-decisions"`,
/// `time.mvcc_retention_window_secs = 0`, exact trusted signer tables per ADR 0721).
pub fn render_wendelon_config(params: &WendelonNodeConfigParams<'_>) -> String {
	let cluster_section = if params.node_id == params.seed_node_id {
		"mode = \"bootstrap\"".to_owned()
	} else {
		format!(
			"mode = \"join\"\nseed_nodes = [{{ node_id = {}, address = \"{}\" }}]",
			params.seed_node_id, params.seed_address
		)
	};
	format!(
		r#"[node]
node_id = {id}
advertise_address = "{address}"

[cluster]
{cluster_section}
decision_authority = "parent-decisions"

[storage]
data_dir = "data"

[tuning]
replication_factor = 3
storage_shutdown_timeout_seconds = 5

[time]
mvcc_retention_window_secs = 0

[identity]
allow_dev_keys = false
lease_signing_secret = "{lease}"
transfer_signing_secret = "{transfer}"
audit_root_signing_secret = "{audit}"
decision_signing_secret = "{decision}"

[identity.trusted_lease_signers]
{trusted_lease}
[identity.trusted_transfer_signers]
{trusted_transfer}
[identity.trusted_audit_root_keys]
{trusted_audit}
[identity.trusted_decision_signers]
{trusted_decision}
[crypto]
root_kek_provider = {{ kind = "local-sealed", unlock_secret_file = "kek-unlock" }}

[transport.tls]
cert_path = "{pki}/node-{id}.crt"
key_path = "{pki}/node-{id}.key"
node_ca_path = "{node_ca}"
operator_ca_path = "{operator_ca}"
cluster_domain = "{DOMAIN}"

[observability.listeners]
health = "{health}"
ready = "{ready}"
metrics = "{metrics}"
"#,
		id = params.node_id,
		address = params.advertise_address,
		lease = hex32(params.secret.lease),
		transfer = hex32(params.secret.transfer),
		audit = hex32(params.secret.audit),
		decision = hex32(params.secret.decision),
		trusted_lease = params.trusted.lease,
		trusted_transfer = params.trusted.transfer,
		trusted_audit = params.trusted.audit,
		trusted_decision = params.trusted.decision,
		pki = params.pki.dir.display(),
		node_ca = params.pki.node_ca.display(),
		operator_ca = params.pki.operator_ca.display(),
		health = params.health_addr,
		ready = params.ready_addr,
		metrics = params.metrics_addr,
	)
}

pub struct ToronNodeConfigParams<'a> {
	pub worker_id: Uuid,
	pub tenant_id: u64,
	pub sql_listener_bind: &'a str,
	pub health_addr: &'a str,
	pub ready_addr: &'a str,
	pub metrics_addr: &'a str,
	pub wendelon_peers: &'a [(u32, String)],
	pub pki: &'a ClusterPki,
}

/// Renders one `toron.toml` wired to all three Wendelon bootstrap peers over mTLS with
/// an authenticated mTLS SQL QUIC listener and mTLS observability listeners.
pub fn render_toron_config(params: &ToronNodeConfigParams<'_>) -> String {
	let mut peers_toml = String::new();
	for (node_id, addr) in params.wendelon_peers {
		writeln!(
			peers_toml,
			"  {{ node_id = {node_id}, address = \"{addr}\" }},"
		)
		.unwrap();
	}
	let storage = params.pki.storage_for(params.tenant_id);
	let listener = params.pki.toron_listener_for(params.worker_id);
	format!(
		r#"[node]
worker_id = "{worker_id}"
tenant_id = {tenant_id}
drain_timeout_seconds = 15

[worker]
task_listener_bind = "127.0.0.1:0"
memory_budget_bytes = 67108864

[storage.wendelon]
bootstrap_peers = [
{peers_toml}]
client_bind = "127.0.0.1:0"
tls_cert_path = "{storage_cert}"
tls_key_path = "{storage_key}"
tls_ca_path = "{node_ca}"
cluster_domain = "{DOMAIN}"
pool_max_retained = 64
pool_max_cap_bytes = 8388608

[catalog]

[sql]
transport = "quic"
listener_bind = "{sql_bind}"
statement_timeout_seconds = 60
max_concurrent_connections = 0
max_request_frame_bytes = 4194304
max_statement_bytes = 4194304

[coordinator]
include_self_worker = true

[tls]
listener_cert = "{listener_cert}"
listener_key = "{listener_key}"
peer_ca = "{toron_ca}"
cluster_domain = "{DOMAIN}"

[observability]
level = "info"
format = "pretty"

[observability.listeners]
health = "{health}"
ready = "{ready}"
metrics = "{metrics}"
"#,
		worker_id = params.worker_id,
		tenant_id = params.tenant_id,
		storage_cert = storage.cert.display(),
		storage_key = storage.key.display(),
		node_ca = params.pki.node_ca.display(),
		sql_bind = params.sql_listener_bind,
		listener_cert = listener.cert.display(),
		listener_key = listener.key.display(),
		toron_ca = params.pki.toron_ca.display(),
		health = params.health_addr,
		ready = params.ready_addr,
		metrics = params.metrics_addr,
	)
}

/// Positive ParentDecisions disk marker check (ADR 0769 D4).
pub fn assert_parent_decisions_marker(data_dir: &Path, label: &str) {
	let path = data_dir.join(PARENT_DECISIONS_MARKER_FILE);
	let bytes = std::fs::read(&path).unwrap_or_else(|error| {
		panic!(
			"{label}: missing positive ParentDecisions marker {}: {error}",
			path.display()
		)
	});
	assert_eq!(
		bytes,
		PARENT_DECISIONS_MARKER_BYTES,
		"{label}: unexpected ParentDecisions marker content at {}",
		path.display()
	);
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn resolve_nilket_bin_fails_closed_on_missing_empty_or_non_executable() {
		assert!(resolve_nilket_bin_from(None).is_err());
		assert!(resolve_nilket_bin_from(Some(OsString::from(""))).is_err());
		assert!(
			resolve_nilket_bin_from(Some(OsString::from("/nonexistent/nilket-e2e-bin"))).is_err()
		);

		let tmp = std::env::temp_dir().join(format!("nilket-e2e-bin-unit-{}", Uuid::new_v4()));
		std::fs::create_dir_all(&tmp).unwrap();
		let non_exec = tmp.join("plain");
		std::fs::write(&non_exec, b"#!/bin/sh\n").unwrap();
		std::fs::set_permissions(&non_exec, std::fs::Permissions::from_mode(0o644)).unwrap();
		assert!(resolve_nilket_bin_from(Some(non_exec.clone().into_os_string())).is_err());

		let exec = tmp.join("runnable");
		std::fs::write(&exec, b"#!/bin/sh\n").unwrap();
		std::fs::set_permissions(&exec, std::fs::Permissions::from_mode(0o755)).unwrap();
		assert_eq!(
			resolve_nilket_bin_from(Some(exec.clone().into_os_string())).unwrap(),
			exec
		);

		let _ = std::fs::remove_dir_all(&tmp);
	}

	#[test]
	fn rendered_wendelon_and_toron_configs_contain_required_pd_and_mtls_fields() {
		let tmp = std::env::temp_dir().join(format!("nilket-e2e-cfg-unit-{}", Uuid::new_v4()));
		let worker = Uuid::new_v4();
		let pki = ClusterPki::generate(&tmp.join("pki"), "unit", &[1], &[worker]);
		let secrets = NodeSecrets::generate_for_cluster();
		let trusted = TrustedSignerTables::from_secrets(&secrets);

		let w_toml = render_wendelon_config(&WendelonNodeConfigParams {
			node_id: 1,
			advertise_address: "127.0.0.1:17001",
			seed_node_id: 1,
			seed_address: "127.0.0.1:17001",
			health_addr: "127.0.0.1:17101",
			ready_addr: "127.0.0.1:17201",
			metrics_addr: "127.0.0.1:17301",
			secret: &secrets[0],
			trusted: &trusted,
			pki: &pki,
		});
		for token in [
			"decision_authority = \"parent-decisions\"",
			"mvcc_retention_window_secs = 0",
			"[identity.trusted_lease_signers]",
			"[identity.trusted_transfer_signers]",
			"[identity.trusted_audit_root_keys]",
			"[identity.trusted_decision_signers]",
			"root_kek_provider = { kind = \"local-sealed\", unlock_secret_file = \"kek-unlock\" }",
		] {
			assert!(w_toml.contains(token), "wendelon.toml missing {token}");
		}

		let t_toml = render_toron_config(&ToronNodeConfigParams {
			worker_id: worker,
			tenant_id: 1,
			sql_listener_bind: "127.0.0.1:17742",
			health_addr: "127.0.0.1:17801",
			ready_addr: "127.0.0.1:17802",
			metrics_addr: "127.0.0.1:17803",
			wendelon_peers: &[
				(1, "127.0.0.1:17001".to_owned()),
				(2, "127.0.0.1:17002".to_owned()),
				(3, "127.0.0.1:17003".to_owned()),
			],
			pki: &pki,
		});
		for token in [
			"node_id = 1",
			"node_id = 2",
			"node_id = 3",
			"[tls]",
			"listener_cert =",
			"peer_ca =",
			"[observability.listeners]",
		] {
			assert!(t_toml.contains(token), "toron.toml missing {token}");
		}

		let _ = std::fs::remove_dir_all(&tmp);
	}
}
