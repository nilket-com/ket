//! Three-daemon ParentDecisions cluster + Toron compute harness (ADR 0769 D2-D5).

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use toron_client::{ToronClient, ToronClientTls};
use uuid::Uuid;

use super::config::{
	NodeSecrets, ToronNodeConfigParams, TrustedSignerTables, WendelonNodeConfigParams,
	assert_parent_decisions_marker, nilket_bin, random32, render_toron_config,
	render_wendelon_config, reserve_shared_port, reserve_tcp_port, reserve_udp_port,
};
use super::pki::{ClusterPki, DOMAIN, NODES, write_private};
use super::process::{CommandOutput, ManagedProcess, STOP_BOUND, run_bounded};

pub const READY_BOUND: Duration = Duration::from_secs(60);
pub const INSPECT_BOUND: Duration = Duration::from_secs(10);
pub const CLIENT_BOUND: Duration = Duration::from_secs(30);
pub const BACKUP_CMD_BOUND: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct WendelonMember {
	pub id: u32,
	pub data_dir: PathBuf,
	pub config: PathBuf,
	pub address: String,
	pub ready: String,
	pub log: PathBuf,
}

#[derive(Clone, Debug)]
pub struct ToronMember {
	pub worker_id: Uuid,
	pub config: PathBuf,
	pub sql_endpoint: String,
	pub ready: String,
	pub log: PathBuf,
}

#[derive(Debug)]
pub struct WendelonInspection {
	pub ready: bool,
	pub body: Option<serde_json::Value>,
	pub raw: String,
}

impl WendelonInspection {
	pub fn node_ids(&self, field: &str) -> Option<Vec<u32>> {
		self.body
			.as_ref()?
			.get(field)?
			.as_array()?
			.iter()
			.map(|member| parse_node_id(member.as_str()?))
			.collect()
	}

	pub fn leader(&self) -> Option<u32> {
		parse_node_id(self.body.as_ref()?.get("leader_id")?.as_str()?)
			.filter(|id| NODES.contains(id))
	}
}

fn parse_node_id(text: &str) -> Option<u32> {
	text.strip_prefix("n-")?.parse().ok()
}

pub struct LiveCluster {
	pub root: PathBuf,
	pub pki: ClusterPki,
	pub members: Vec<WendelonMember>,
	pub wendelon_procs: BTreeMap<u32, ManagedProcess>,
	pub torons: BTreeMap<String, ToronMember>,
	pub toron_procs: BTreeMap<String, ManagedProcess>,
	pub started_at: Instant,
}

impl LiveCluster {
	pub fn log_phase(&self, phase: &str) {
		eprintln!(
			"nilket-e2e: PHASE {phase} at +{} ms",
			self.started_at.elapsed().as_millis()
		);
	}

	/// Forms a fresh three-daemon `ParentDecisions` cluster using the operator enrollment
	/// procedure (FORMATION_INTENT on node 1, signed trusted peer signer tables, 104-byte
	/// sealed root KEK copy to nodes 2 and 3 per ADR 0726).
	pub fn form_wendelon(
		label: &str,
		tenants: &[u64],
		toron_workers: &[Uuid],
		deadline: Instant,
	) -> Self {
		Self::form_with_authority(label, tenants, toron_workers, deadline, true)
	}

	/// ADR 0632 uses matched RF1 authority controls and separate RF3 PD cases.
	pub fn form_with_authority(
		label: &str,
		tenants: &[u64],
		toron_workers: &[Uuid],
		deadline: Instant,
		pd: bool,
	) -> Self {
		Self::form_with_size(label, tenants, toron_workers, deadline, pd, 3)
	}

	pub fn form_with_size(
		label: &str,
		tenants: &[u64],
		toron_workers: &[Uuid],
		deadline: Instant,
		pd: bool,
		count: usize,
	) -> Self {
		assert!(count == 1 || count == 3);
		let nodes = &NODES[..count];
		let started_at = Instant::now();
		let root = std::env::temp_dir().join(format!(
			"nilket-e2e-{label}-{}-{}",
			std::process::id(),
			Uuid::new_v4()
		));
		std::fs::create_dir_all(&root).expect("create E2E run root");
		std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
			.expect("chmod 0700 E2E run root");
		eprintln!("nilket-e2e: run directory {} ({label})", root.display());

		let pki = ClusterPki::generate(&root.join("pki"), label, tenants, toron_workers);
		let secrets = NodeSecrets::generate_for_cluster();
		let trusted = TrustedSignerTables::from_secrets(&secrets);
		let unlock_secret = random32();

		let placed: Vec<(String, [String; 3])> = nodes
			.iter()
			.map(|_| {
				(
					format!("127.0.0.1:{}", reserve_shared_port()),
					[(); 3].map(|()| format!("127.0.0.1:{}", reserve_tcp_port())),
				)
			})
			.collect();
		let seed_address = placed[0].0.clone();

		let mut members = Vec::with_capacity(nodes.len());
		for ((&id, secret), (address, [health, ready, metrics])) in
			nodes.iter().zip(&secrets).zip(&placed)
		{
			let dir = root.join(format!("node-{id}"));
			let data_dir = dir.join("data");
			std::fs::create_dir_all(&data_dir).expect("create node data dir");
			write_private(&dir.join("kek-unlock"), &unlock_secret);
			if pd && id == nodes[0] {
				std::fs::write(data_dir.join("FORMATION_INTENT"), b"")
					.expect("write FORMATION_INTENT");
			}
			let toml = render_wendelon_config(&WendelonNodeConfigParams {
				node_id: id,
				advertise_address: address,
				seed_node_id: nodes[0],
				seed_address: &seed_address,
				health_addr: health,
				ready_addr: ready,
				metrics_addr: metrics,
				secret,
				trusted: &trusted,
				pki: &pki,
			});
			let toml = toml.replace(
				"replication_factor = 3",
				&format!("replication_factor = {count}"),
			);
			let toml = if pd {
				toml
			} else {
				let key = "decision_authority = \"parent-decisions\"";
				assert_eq!(toml.matches(key).count(), 1);
				let today = toml.replace(key, "decision_authority = \"today\"");
				let mut in_decisions = false;
				today
					.lines()
					.filter(|line| {
						if line.starts_with('[') {
							in_decisions = *line == "[identity.trusted_decision_signers]";
						}
						!in_decisions && !line.starts_with("decision_signing_secret =")
					})
					.collect::<Vec<_>>()
					.join("\n")
					+ "\n"
			};
			let config = dir.join("wendelon.toml");
			write_private(&config, toml.as_bytes());
			members.push(WendelonMember {
				id,
				data_dir,
				config,
				address: address.clone(),
				ready: ready.clone(),
				log: dir.join("daemon.log"),
			});
		}

		let mut cluster = Self {
			root,
			pki,
			members,
			wendelon_procs: BTreeMap::new(),
			torons: BTreeMap::new(),
			toron_procs: BTreeMap::new(),
			started_at,
		};

		// ADR 0726 enrollment: start node 1 first, copy its complete 104-byte sealed root KEK
		// owner-only into nodes 2 and 3's empty data directories, then start nodes 2 and 3.
		cluster.start_wendelon_node(nodes[0]);
		let sealed_rel = Path::new(".wendelon").join("local-sealed-root-kek.bin");
		let forming_root = cluster.member(nodes[0]).data_dir.join(&sealed_rel);
		let sealed = loop {
			if let Some(exited) = cluster.check_unexpected_exit(&[]) {
				panic!("formation: {exited} while waiting for sealed root KEK");
			}
			if let Ok(bytes) = std::fs::read(&forming_root)
				&& bytes.len() == 104
			{
				break bytes;
			}
			assert!(
				Instant::now() < deadline,
				"forming node 1 never wrote complete 104-byte sealed root KEK"
			);
			std::thread::sleep(Duration::from_millis(50));
		};
		for &id in &nodes[1..] {
			let target = cluster.member(id).data_dir.join(&sealed_rel);
			std::fs::create_dir_all(target.parent().unwrap()).expect("create .wendelon dir");
			write_private(&target, &sealed);
		}
		for &id in &nodes[1..] {
			cluster.start_wendelon_node(id);
		}

		for &id in nodes {
			cluster.wait_wendelon_ready(id, deadline, "formation");
		}
		if pd {
			cluster.assert_all_pd_markers("formation");
		} else {
			cluster.assert_today();
		}
		cluster
	}

	pub fn member(&self, id: u32) -> &WendelonMember {
		self.members
			.iter()
			.find(|m| m.id == id)
			.unwrap_or_else(|| panic!("unknown Wendelon node {id}"))
	}

	pub fn wendelon_peers(&self) -> Vec<(u32, String)> {
		self.members
			.iter()
			.map(|m| (m.id, m.address.clone()))
			.collect()
	}

	pub fn start_wendelon_node(&mut self, id: u32) {
		assert!(
			!self.wendelon_procs.contains_key(&id),
			"Wendelon node {id} is already running"
		);
		let member = self.member(id).clone();
		let bin = nilket_bin();
		// wendelon/src/cli.rs:182 — `nilket wendelon <path/to/wendelon.toml>` (no `start` verb).
		let proc = ManagedProcess::spawn(
			format!("wendelon-{id}"),
			&bin,
			&[OsString::from("wendelon"), member.config.into_os_string()],
			&member.log,
		);
		self.wendelon_procs.insert(id, proc);
	}

	pub fn sigkill_wendelon_node(&mut self, id: u32) -> u32 {
		let proc = self
			.wendelon_procs
			.remove(&id)
			.unwrap_or_else(|| panic!("Wendelon node {id} is not running"));
		let expected_pid = proc.pid();
		let (killed_pid, _status) = proc.sigkill_verified(Duration::from_secs(10));
		assert_eq!(killed_pid, expected_pid);
		killed_pid
	}

	pub fn stop_wendelon_node(&mut self, id: u32) {
		if let Some(proc) = self.wendelon_procs.remove(&id) {
			proc.stop_graceful_with(libc::SIGTERM, STOP_BOUND);
		}
	}

	pub fn start_toron(&mut self, label: &str, worker_id: Uuid, tenant_id: u64, deadline: Instant) {
		assert!(
			!self.toron_procs.contains_key(label),
			"Toron {label} is already running"
		);
		let member = if let Some(existing) = self.torons.get(label) {
			existing.clone()
		} else {
			let dir = self.root.join(format!("toron-{label}"));
			std::fs::create_dir_all(&dir).expect("create toron dir");
			let sql_port = reserve_udp_port();
			let sql_listener_bind = format!("0.0.0.0:{sql_port}");
			let sql_endpoint = format!("127.0.0.1:{sql_port}");
			let health = format!("127.0.0.1:{}", reserve_tcp_port());
			let ready = format!("127.0.0.1:{}", reserve_tcp_port());
			let metrics = format!("127.0.0.1:{}", reserve_tcp_port());
			let peers = self.wendelon_peers();
			let toml = render_toron_config(&ToronNodeConfigParams {
				worker_id,
				tenant_id,
				sql_listener_bind: &sql_listener_bind,
				health_addr: &health,
				ready_addr: &ready,
				metrics_addr: &metrics,
				wendelon_peers: &peers,
				pki: &self.pki,
			});
			let config = dir.join("toron.toml");
			write_private(&config, toml.as_bytes());
			let member = ToronMember {
				worker_id,
				config,
				sql_endpoint,
				ready,
				log: dir.join("daemon.log"),
			};
			self.torons.insert(label.to_owned(), member.clone());
			member
		};

		let bin = nilket_bin();
		// toron/src/cli.rs:178 — `nilket toron start <path/to/toron.toml>`.
		let proc = ManagedProcess::spawn(
			format!("toron-{label}"),
			&bin,
			&[
				OsString::from("toron"),
				OsString::from("start"),
				member.config.into_os_string(),
			],
			&member.log,
		);
		self.toron_procs.insert(label.to_owned(), proc);
		self.wait_toron_ready(label, deadline);
	}

	pub fn stop_toron(&mut self, label: &str) {
		if let Some(proc) = self.toron_procs.remove(label) {
			// toron/src/daemon.rs:603 awaits `tokio::signal::ctrl_c()` (SIGINT) for graceful drain.
			proc.stop_graceful_with(libc::SIGINT, STOP_BOUND);
		}
	}

	pub fn stop_all_gracefully(&mut self) {
		let toron_labels: Vec<String> = self.toron_procs.keys().cloned().collect();
		for label in toron_labels {
			self.stop_toron(&label);
		}
		for id in self.members.iter().map(|m| m.id).collect::<Vec<_>>() {
			self.stop_wendelon_node(id);
		}
	}

	pub fn check_unexpected_exit(&mut self, allowed_stopped_nodes: &[u32]) -> Option<String> {
		for (&id, proc) in &mut self.wendelon_procs {
			if allowed_stopped_nodes.contains(&id) {
				continue;
			}
			if let Some(msg) = proc.try_exited() {
				return Some(msg);
			}
		}
		for proc in self.toron_procs.values_mut() {
			if let Some(msg) = proc.try_exited() {
				return Some(msg);
			}
		}
		None
	}

	pub fn assert_today(&self) {
		for member in &self.members {
			assert!(
				!member
					.data_dir
					.join(super::config::PARENT_DECISIONS_MARKER_FILE)
					.try_exists()
					.unwrap()
			);
		}
	}

	pub fn assert_all_pd_markers(&self, phase: &str) {
		for member in &self.members {
			assert_parent_decisions_marker(
				&member.data_dir,
				&format!("{phase} node-{}", member.id),
			);
		}
	}

	pub fn inspect_wendelon(&self, id: u32) -> WendelonInspection {
		self.inspect_wendelon_with_creds(
			id,
			&self.pki.operator.cert,
			&self.pki.operator.key,
			&self.pki.node_ca,
		)
	}

	pub fn inspect_wendelon_with_creds(
		&self,
		id: u32,
		cert: &Path,
		key: &Path,
		ca: &Path,
	) -> WendelonInspection {
		let member = self.member(id);
		let args: Vec<OsString> = vec![
			"wendelon".into(),
			"inspect".into(),
			"--endpoint".into(),
			member.ready.clone().into(),
			"--server-name".into(),
			format!("node-{id}.{DOMAIN}").into(),
			"--cert".into(),
			cert.into(),
			"--key".into(),
			key.into(),
			"--ca".into(),
			ca.into(),
			"--json".into(),
		];
		let out = run_bounded(&nilket_bin(), &args, INSPECT_BOUND);
		WendelonInspection {
			ready: out.succeeded(),
			body: serde_json::from_str(out.stdout.trim()).ok(),
			raw: out.summary(),
		}
	}

	pub fn wait_wendelon_ready(&mut self, id: u32, deadline: Instant, what: &str) {
		let bound =
			Instant::now() + READY_BOUND.min(deadline.saturating_duration_since(Instant::now()));
		loop {
			if let Some(exited) = self.check_unexpected_exit(&[]) {
				panic!("{what}: {exited} while waiting for Wendelon node {id}");
			}
			let insp = self.inspect_wendelon(id);
			if insp.ready
				&& insp.node_ids("cluster_members")
					== Some(self.members.iter().map(|m| m.id).collect())
			{
				return;
			}
			assert!(
				Instant::now() < bound,
				"{what}: Wendelon node {id} not ready with 3 members; last inspect: {}",
				insp.raw
			);
			std::thread::sleep(Duration::from_millis(300));
		}
	}

	/// Waits until every listed node agrees on one observed control leader (and optionally
	/// asserts that the leader differs from `excluded_leader`).
	pub fn wait_agreed_leader(
		&mut self,
		nodes: &[u32],
		excluded_leader: Option<u32>,
		allowed_stopped: &[u32],
		deadline: Instant,
		what: &str,
	) -> u32 {
		let bound =
			Instant::now() + READY_BOUND.min(deadline.saturating_duration_since(Instant::now()));
		loop {
			if let Some(exited) = self.check_unexpected_exit(allowed_stopped) {
				panic!("{what}: {exited} while waiting for agreed leader");
			}
			let inspections: Vec<(u32, WendelonInspection)> = nodes
				.iter()
				.map(|&id| (id, self.inspect_wendelon(id)))
				.collect();
			let leaders: Vec<Option<u32>> = inspections.iter().map(|(_, i)| i.leader()).collect();
			if let Some(Some(first)) = leaders.first().copied()
				&& leaders.iter().all(|l| *l == Some(first))
				&& excluded_leader != Some(first)
			{
				return first;
			}
			assert!(
				Instant::now() < bound,
				"{what}: nodes {nodes:?} did not agree on leader (excluded={excluded_leader:?}); last: {:?}",
				inspections
					.iter()
					.map(|(id, i)| (*id, i.leader(), i.raw.clone()))
					.collect::<Vec<_>>()
			);
			std::thread::sleep(Duration::from_millis(300));
		}
	}

	pub fn inspect_toron(&self, label: &str) -> CommandOutput {
		let toron = &self.torons[label];
		let args: Vec<OsString> = vec![
			"toron".into(),
			"inspect".into(),
			"--endpoint".into(),
			toron.ready.clone().into(),
			"--server-name".into(),
			ClusterPki::toron_server_name(toron.worker_id).into(),
			"--cert".into(),
			self.pki.toron_monitor.cert.clone().into(),
			"--key".into(),
			self.pki.toron_monitor.key.clone().into(),
			"--ca".into(),
			self.pki.toron_ca.clone().into(),
			"--json".into(),
		];
		run_bounded(&nilket_bin(), &args, INSPECT_BOUND)
	}

	pub fn wait_toron_ready(&mut self, label: &str, deadline: Instant) {
		let bound =
			Instant::now() + READY_BOUND.min(deadline.saturating_duration_since(Instant::now()));
		loop {
			if let Some(exited) = self.check_unexpected_exit(&[]) {
				panic!("toron-{label} readiness: {exited}");
			}
			let out = self.inspect_toron(label);
			if out.succeeded() {
				return;
			}
			assert!(
				Instant::now() < bound,
				"toron-{label} never became ready; last inspect: {}",
				out.summary()
			);
			std::thread::sleep(Duration::from_millis(300));
		}
	}

	pub fn toron_client(&self, label: &str, tenant: u64) -> ToronClient {
		let toron = &self.torons[label];
		let cert = self.pki.sql_client_for(tenant);
		self.toron_client_with_tls(
			label,
			&ToronClientTls {
				server_name: ClusterPki::toron_server_name(toron.worker_id),
				cert_path: cert.cert.clone(),
				key_path: cert.key.clone(),
				ca_path: self.pki.toron_ca.clone(),
			},
		)
		.expect("build authenticated ToronClient")
	}

	pub fn toron_client_with_tls(
		&self,
		label: &str,
		tls: &ToronClientTls,
	) -> Result<ToronClient, toron_client::ClientError> {
		let toron = &self.torons[label];
		ToronClient::authenticated(&toron.sql_endpoint, tls)
	}

	pub fn run_toron_sql_cli(&self, label: &str, tenant: u64, statement: &str) -> CommandOutput {
		let toron = &self.torons[label];
		let cert = self.pki.sql_client_for(tenant);
		let args: Vec<OsString> = vec![
			"toron".into(),
			"sql".into(),
			"--endpoint".into(),
			toron.sql_endpoint.clone().into(),
			"--server-name".into(),
			ClusterPki::toron_server_name(toron.worker_id).into(),
			"--cert".into(),
			cert.cert.clone().into(),
			"--key".into(),
			cert.key.clone().into(),
			"--ca".into(),
			self.pki.toron_ca.clone().into(),
			statement.into(),
		];
		run_bounded(&nilket_bin(), &args, CLIENT_BOUND)
	}

	pub fn create_tenant(&self, tenant_id: u64) {
		let tenant_str = tenant_id.to_string();
		let rf = self.members.len().to_string();
		let out = self.tenant_command(
			NODES[0],
			&[
				"create",
				"--tenant",
				&tenant_str,
				"--replication-factor",
				&rf,
			],
		);
		assert!(
			out.succeeded(),
			"tenant create {tenant_id}: {}",
			out.summary()
		);
		for id in self.members.iter().map(|m| m.id).collect::<Vec<_>>() {
			let get = self.tenant_command(id, &["get", "--tenant", &tenant_str]);
			assert!(
				get.succeeded(),
				"tenant get {tenant_id} on node {id}: {}",
				get.summary()
			);
		}
	}

	pub fn tenant_command(&self, node_id: u32, extra: &[&str]) -> CommandOutput {
		let member = self.member(node_id);
		let mut args: Vec<OsString> = vec!["wendelon".into(), "tenant".into()];
		for arg in extra {
			args.push((*arg).into());
		}
		args.extend([
			"--bootstrap".into(),
			format!("{}@{}", member.id, member.address).into(),
			"--cert".into(),
			self.pki.operator.cert.clone().into(),
			"--key".into(),
			self.pki.operator.key.clone().into(),
			"--ca".into(),
			self.pki.node_ca.clone().into(),
			"--cluster-domain".into(),
			DOMAIN.into(),
		]);
		run_bounded(&nilket_bin(), &args, CLIENT_BOUND)
	}

	pub async fn wendelon_client_operator(&self, node_id: u32) -> wendelon_client::Client {
		self.connect_wendelon_client(node_id, &self.pki.operator.cert, &self.pki.operator.key)
			.await
	}

	pub async fn wendelon_client_storage(
		&self,
		node_id: u32,
		tenant_id: u64,
	) -> wendelon_client::Client {
		let st = self.pki.storage_for(tenant_id);
		self.connect_wendelon_client(node_id, &st.cert, &st.key)
			.await
	}

	async fn connect_wendelon_client(
		&self,
		node_id: u32,
		cert: &Path,
		key: &Path,
	) -> wendelon_client::Client {
		let member = self.member(node_id);
		let cfg = wendelon_client::ClientConfig::new(
			"127.0.0.1:0".parse().unwrap(),
			vec![wendelon_client::BootstrapPeer {
				node_id: member.id,
				address: member.address.clone(),
			}],
			wendelon_client::TlsPaths {
				cert_path: cert.to_path_buf(),
				key_path: key.to_path_buf(),
				ca_path: self.pki.node_ca.clone(),
			},
		);
		tokio::time::timeout(CLIENT_BOUND, wendelon_client::Client::connect_quic(cfg))
			.await
			.expect("wendelon_client connect timed out")
			.expect("wendelon_client connect failed")
	}

	pub fn backup_export(
		&self,
		node_id: u32,
		artifact_dir: &Path,
		passphrase_file: &Path,
		tenants: &[u64],
	) -> CommandOutput {
		let member = self.member(node_id);
		let mut args: Vec<OsString> = vec![
			"wendelon".into(),
			"backup".into(),
			"export".into(),
			"--to".into(),
			artifact_dir.into(),
			"--passphrase-file".into(),
			passphrase_file.into(),
			"--bootstrap".into(),
			format!("{}@{}", member.id, member.address).into(),
			"--cert".into(),
			self.pki.operator.cert.clone().into(),
			"--key".into(),
			self.pki.operator.key.clone().into(),
			"--ca".into(),
			self.pki.node_ca.clone().into(),
			"--cluster-domain".into(),
			DOMAIN.into(),
		];
		for &t in tenants {
			let st = self.pki.storage_for(t);
			args.push("--storage".into());
			args.push(format!("{t}={},{}", st.cert.display(), st.key.display()).into());
		}
		run_bounded(&nilket_bin(), &args, BACKUP_CMD_BOUND)
	}

	pub fn backup_verify(artifact_dir: &Path, passphrase_file: &Path) -> CommandOutput {
		let args: Vec<OsString> = vec![
			"wendelon".into(),
			"backup".into(),
			"verify".into(),
			artifact_dir.into(),
			"--passphrase-file".into(),
			passphrase_file.into(),
		];
		run_bounded(&nilket_bin(), &args, BACKUP_CMD_BOUND)
	}

	pub fn backup_restore(
		&self,
		node_id: u32,
		artifact_dir: &Path,
		passphrase_file: &Path,
		tenants: &[u64],
	) -> CommandOutput {
		let member = self.member(node_id);
		let mut args: Vec<OsString> = vec![
			"wendelon".into(),
			"backup".into(),
			"restore".into(),
			artifact_dir.into(),
			"--passphrase-file".into(),
			passphrase_file.into(),
			"--bootstrap".into(),
			format!("{}@{}", member.id, member.address).into(),
			"--cert".into(),
			self.pki.operator.cert.clone().into(),
			"--key".into(),
			self.pki.operator.key.clone().into(),
			"--ca".into(),
			self.pki.node_ca.clone().into(),
			"--cluster-domain".into(),
			DOMAIN.into(),
		];
		for &t in tenants {
			let st = self.pki.storage_for(t);
			args.push("--storage".into());
			args.push(format!("{t}={},{}", st.cert.display(), st.key.display()).into());
		}
		run_bounded(&nilket_bin(), &args, BACKUP_CMD_BOUND)
	}

	pub fn backup_hold_status(&self, node_id: u32) -> CommandOutput {
		let member = self.member(node_id);
		let args: Vec<OsString> = vec![
			"wendelon".into(),
			"backup".into(),
			"hold-status".into(),
			"--bootstrap".into(),
			format!("{}@{}", member.id, member.address).into(),
			"--cert".into(),
			self.pki.operator.cert.clone().into(),
			"--key".into(),
			self.pki.operator.key.clone().into(),
			"--ca".into(),
			self.pki.node_ca.clone().into(),
			"--cluster-domain".into(),
			DOMAIN.into(),
		];
		run_bounded(&nilket_bin(), &args, CLIENT_BOUND)
	}
}

/// Recursively copies `src` to `dst` and flips one byte in a deterministic regular file
/// inside `dst`, returning the tampered file's relative path.
pub fn tamper_backup_copy(src: &Path, dst: &Path) -> PathBuf {
	copy_dir_recursive(src, dst);
	let mut files = Vec::new();
	collect_files_sorted(dst, dst, &mut files);
	let target = files
		.iter()
		.find(|rel| {
			let full = dst.join(rel);
			std::fs::metadata(&full).is_ok_and(|m| m.len() > 0)
		})
		.expect("backup artifact contains at least one non-empty file to tamper")
		.clone();
	let full = dst.join(&target);
	let mut bytes = std::fs::read(&full).expect("read target file for tamper");
	let mid = bytes.len() / 2;
	bytes[mid] ^= 0x01;
	std::fs::write(&full, &bytes).expect("write tampered byte");
	target
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
	std::fs::create_dir_all(dst).expect("create copy destination dir");
	for entry in std::fs::read_dir(src).expect("read source dir") {
		let entry = entry.expect("dir entry");
		let from = entry.path();
		let to = dst.join(entry.file_name());
		let ty = entry.file_type().expect("file type");
		if ty.is_dir() {
			copy_dir_recursive(&from, &to);
		} else {
			std::fs::copy(&from, &to).expect("copy file");
		}
	}
}

fn collect_files_sorted(root: &Path, cur: &Path, out: &mut Vec<PathBuf>) {
	let mut entries: Vec<_> = std::fs::read_dir(cur)
		.expect("read dir")
		.map(|e| e.expect("entry"))
		.collect();
	entries.sort_by_key(|e| e.file_name());
	for entry in entries {
		let path = entry.path();
		if entry.file_type().expect("file type").is_dir() {
			collect_files_sorted(root, &path, out);
		} else {
			out.push(path.strip_prefix(root).unwrap().to_path_buf());
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn tamper_backup_copy_flips_exactly_one_byte_leaving_original_intact() {
		let tmp = std::env::temp_dir().join(format!("nilket-e2e-tamper-unit-{}", Uuid::new_v4()));
		let src = tmp.join("orig");
		let dst = tmp.join("tampered");
		std::fs::create_dir_all(src.join("nested")).unwrap();
		std::fs::write(src.join("nested/payload.bin"), b"abcdef0123456789").unwrap();

		let rel = tamper_backup_copy(&src, &dst);
		assert_eq!(rel, PathBuf::from("nested/payload.bin"));
		let orig_bytes = std::fs::read(src.join(&rel)).unwrap();
		let tampered_bytes = std::fs::read(dst.join(&rel)).unwrap();
		assert_eq!(orig_bytes, b"abcdef0123456789");
		let diffs = orig_bytes
			.iter()
			.zip(&tampered_bytes)
			.filter(|(a, b)| a != b)
			.count();
		assert_eq!(diffs, 1);

		let _ = std::fs::remove_dir_all(&tmp);
	}
}
