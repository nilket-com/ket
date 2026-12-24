#[path = "../../../src/test_support/test_dir.rs"]
mod test_dir;
#[path = "../../../tests/support/tls_pki.rs"]
mod tls_pki;

use std::{collections::BTreeMap, path::Path, time::Duration};
use wendelon::node::{
	ClusterBootstrapConfig, NodeBootstrapConfig, SeedNodeConfig, TransportTlsConfig, WendelonNode,
};
use wendelon::schema::{Locality, NodeId, TenantId};
use wendelon_client::{BootstrapPeer, Client, ClientConfig, ReadOptions, TlsPaths};

fn fresh_dir(tag: &str) -> test_dir::TestDir {
	test_dir::TestDir::new(&format!("adr629-p1-{tag}"))
}
struct ReservedSocketAddr {
	address: String,
	_udp: std::net::UdpSocket,
	_tcp: std::net::TcpListener,
}

fn reserve_socket_addr() -> ReservedSocketAddr {
	// The node binds QUIC and TCP at the same advertised port. Keep ownership of
	// both until that node's single bootstrap. Stay below the automatic port
	// pool so a concurrent :0 bind cannot take it during the handoff gap.
	use std::hash::BuildHasher;
	let low = ephemeral_port_low();
	let end = low.min(32_001);
	assert!(end > 20_000, "no fixture ports below the ephemeral range");
	let width = u32::from(end - 20_000);
	let start = std::collections::hash_map::RandomState::new().hash_one(std::process::id())
		% u64::from(width);
	for offset in 0..width {
		let port = 20_000 + ((start as u32 + offset) % width) as u16;
		let udp = match std::net::UdpSocket::bind(("127.0.0.1", port)) {
			Ok(udp) => udp,
			Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => continue,
			Err(e) => panic!("reserve QUIC: {e}"),
		};
		let address = udp.local_addr().unwrap();
		match std::net::TcpListener::bind(address) {
			Ok(tcp) => {
				return ReservedSocketAddr {
					address: address.to_string(),
					_udp: udp,
					_tcp: tcp,
				};
			}
			Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => continue,
			Err(e) => panic!("reserve TCP beside QUIC: {e}"),
		}
	}
	panic!("could not reserve a shared QUIC/TCP port below the ephemeral range");
}

fn ephemeral_port_low() -> u16 {
	std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
		.unwrap()
		.split_whitespace()
		.next()
		.unwrap()
		.parse()
		.unwrap()
}

#[test]
fn node_addresses_hold_both_protocols_until_their_own_bootstrap() {
	let first = reserve_socket_addr();
	let second = reserve_socket_addr();
	assert_ne!(first.address, second.address);
	for reservation in [&first, &second] {
		let port = reservation
			.address
			.parse::<std::net::SocketAddr>()
			.unwrap()
			.port();
		assert!(port < ephemeral_port_low(), "DC355_NON_EPHEMERAL_PORT");
		assert!(
			matches!(std::net::TcpListener::bind(&reservation.address),
				Err(e) if e.kind() == std::io::ErrorKind::AddrInUse),
			"DC355_TCP_RESERVATION: a competing TCP listener acquired the node port"
		);
		assert!(
			matches!(std::net::UdpSocket::bind(&reservation.address),
				Err(e) if e.kind() == std::io::ErrorKind::AddrInUse),
			"DC355_UDP_RESERVATION: a competing QUIC socket acquired the node port"
		);
	}
	let address = first.address.clone();
	drop(first);
	let _udp = std::net::UdpSocket::bind(&address).unwrap();
	let _tcp = std::net::TcpListener::bind(&address).unwrap();
	assert!(std::net::TcpListener::bind(&second.address).is_err());
}
fn bootstrap_cfg(
	tag: &str,
	node_id: u32,
	advertise_address: String,
	rf: usize,
	trusted_nodes: &[u32],
	cluster: ClusterBootstrapConfig,
	cert_path: &Path,
	key_path: &Path,
	node_ca_path: &Path,
	operator_ca_path: &Path,
) -> (test_dir::TestDir, NodeBootstrapConfig) {
	let scratch = fresh_dir(tag);
	let lease_signing_secret = wendelon::network::dev_lease_signing_secret(node_id);
	let transfer_signing_secret = wendelon::network::dev_transfer_signing_secret(node_id);
	let mut trusted_lease_signers = BTreeMap::new();
	let mut trusted_transfer_signers = BTreeMap::new();
	for trusted_node in trusted_nodes {
		let lease_secret = wendelon::network::dev_lease_signing_secret(*trusted_node);
		let transfer_secret = wendelon::network::dev_transfer_signing_secret(*trusted_node);
		trusted_lease_signers.insert(
			*trusted_node,
			wendelon::network::lease_verifying_key_bytes(lease_secret),
		);
		trusted_transfer_signers.insert(
			*trusted_node,
			wendelon::network::transfer_verifying_key_bytes(transfer_secret),
		);
	}
	let mut cfg = NodeBootstrapConfig::dev(node_id, scratch.to_path_buf(), advertise_address);
	cfg.rf = rf;
	cfg.lease_signing_secret = lease_signing_secret;
	cfg.trusted_lease_signers = trusted_lease_signers;
	cfg.transfer_signing_secret = transfer_signing_secret;
	cfg.trusted_transfer_signers = trusted_transfer_signers;
	cfg.cluster = cluster;
	cfg.transport_tls = Some(TransportTlsConfig {
		cert_path: cert_path.to_path_buf(),
		key_path: key_path.to_path_buf(),
		node_ca_path: node_ca_path.to_path_buf(),
		operator_ca_path: operator_ca_path.to_path_buf(),
		cluster_domain: tls_pki::CLUSTER_DOMAIN.into(),
	});
	(scratch, cfg)
}

#[tokio::test]
async fn adr629_p1_production_client_authenticates_a_discovered_data_route() {
	let root = fresh_dir("production-client");
	let pki = tls_pki::write_test_pki(&root.join("pki"));
	let reserved_a = reserve_socket_addr();
	let reserved_b = reserve_socket_addr();
	let a = reserved_a.address.clone();
	let b = reserved_b.address.clone();
	let (_scratch_1, cfg_1) = bootstrap_cfg(
		"node1",
		1,
		a.clone(),
		2,
		&[1, 2],
		ClusterBootstrapConfig::Bootstrap,
		&pki.server_cert,
		&pki.server_key,
		&pki.ca_cert,
		&pki.ops_ca_cert,
	);
	drop(reserved_a);
	let node1 = WendelonNode::bootstrap(cfg_1).await.unwrap();
	let (_scratch_2, cfg_2) = bootstrap_cfg(
		"node2",
		2,
		b,
		2,
		&[1, 2],
		ClusterBootstrapConfig::Join {
			seeds: vec![SeedNodeConfig {
				node_id: 1,
				address: a.clone(),
			}],
		},
		&pki.data_client_cert,
		&pki.data_client_key,
		&pki.ca_cert,
		&pki.ops_ca_cert,
	);
	// ADR 0726 enrollment: the joiner is given the forming member's root KEK.
	wendelon::crypto::test_support::enroll_root_artifact(
		&_scratch_1.to_path_buf(),
		&cfg_2.data_dir,
	)
	.unwrap();
	drop(reserved_b);
	let node2 = WendelonNode::bootstrap(cfg_2).await.unwrap();
	let mut config = ClientConfig::new(
		"0.0.0.0:0".parse().unwrap(),
		vec![BootstrapPeer {
			node_id: 1,
			address: a,
		}],
		TlsPaths {
			cert_path: pki.data_client_cert.clone(),
			key_path: pki.data_client_key.clone(),
			ca_path: pki.ca_cert.clone(),
		},
	);
	config.cluster_domain = tls_pki::CLUSTER_DOMAIN.into();
	let client = tokio::time::timeout(Duration::from_secs(5), Client::connect_quic(config.clone()))
		.await
		.unwrap()
		.unwrap();
	assert!(
		client.epoch() >= 2,
		"topology must come from the real control path"
	);
	let key = (0..10000)
		.map(|i| format!("adr629-p1-missing-{i}").into_bytes())
		.find(|key| {
			client
				.inner()
				.replicas_for_locality(Locality::from(Client::identity_for_key(
					TenantId::ZERO,
					key,
				)))
				.first()
				.map(|node| node.id)
				== Some(2)
		})
		.expect("key owned by the discovered, non-bootstrap node");
	// This is a routing/authentication pin, not a placement/finalization oracle.
	// A range still converging may answer NOT_LEADER: keep that typed response rather
	// than claim that a topology reply made it ready for customer writes.
	let result = tokio::time::timeout(
		Duration::from_secs(5),
		client.read(TenantId::ZERO, &key, ReadOptions::default()),
	)
	.await
	.unwrap();
	let reply = match result {
		Ok(None) => "KEY_NOT_FOUND",
		Err(wendelon_client::ClientError::ReadFailed { status })
			if status == wendelon::schema::ReadStatus::NOT_LEADER =>
		{
			"NOT_LEADER"
		}
		other => panic!("unexpected discovered data route result: {other:?}"),
	};
	let connection = client
		.inner()
		.factory()
		.get_connection(NodeId {
			id: 2,
			_reserved: 0,
		})
		.await
		.unwrap();
	assert_eq!(
		connection.remote_id(),
		Some(NodeId {
			id: 2,
			_reserved: 0
		})
	);
	println!(
		"ADR629_P1 production_client bind=wildcard outbound=true discovered_owner=2 data_reply={reply} placement_readiness=not_claimed"
	);
	for field in 0..3 {
		let mut invalid = config.clone();
		let missing = root.join("missing");
		match field {
			0 => invalid.tls.cert_path = missing,
			1 => invalid.tls.key_path = missing,
			_ => invalid.tls.ca_path = missing,
		}
		assert!(
			matches!(
				Client::connect_quic(invalid).await,
				Err(wendelon_client::ClientError::Io(_))
			),
			"missing TLS input must fail without fallback"
		);
	}
	drop(connection);
	drop(client);
	// This pin owns both nodes inside the test runtime. Stop their producers,
	// then let runtime teardown retire the owned transport tasks. Graceful
	// daemon shutdown is not claimed by this routing/authentication test.
	node2.lifecycle.begin_drain();
	node1.lifecycle.begin_drain();
	node2.handles.abort();
	node1.handles.abort();
	drop(node2);
	drop(node1);
}
