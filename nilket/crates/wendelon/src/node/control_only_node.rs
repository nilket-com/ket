//! ADR 0104 (wendelon): a control-only member.
//!
//! A replacement's process holds only what keeps its Raft obligations: its data
//! directory owner, its log store, its state machine (with its checkpoint
//! observer and the revocation snapshot), a Raft object constructed with
//! elections disabled, and a Raft-only router. It constructs no data server,
//! control server, slab manager or decision proposals, so no data, signing,
//! lease, takeover, generation or reclaim duty can run here. It votes, catches
//! up and never leads. Its role is durable in its store's page and holds after
//! Done and across restarts, until a later explicitly authorized activation.

use super::*;
use crate::consensus::decisions::instances::RaftIdentity;

pub struct ControlOnlyNode {
	pub local_node: NodeId,
	pub identity: RaftIdentity,
	pub raft: WendelonRaft,
	pub state_machine: WendelonStateMachine,
	provider: Arc<dyn TransportProvider>,
	lifecycle: ServerLifecycle,
	servers: Vec<NodeTransportServer>,
	checkpoint_emitter: tokio::task::JoinHandle<()>,
	/// ADR 0108 (wendelon): the log store and its checkpoints, for the
	/// handoff's durable authority check and role rewrite.
	log_store: WendelonLogStore,
	checkpoints: Arc<crate::consensus::raft_storage::CheckpointCoordinator>,
	owner: DataDirectoryOwner,
	/// ADR 0105 (wendelon): the replacement's preparation and its task.
	preparation: Arc<super::replacement_preparation::Preparation>,
	preparing: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
	shutdown_bound: std::time::Duration,
}

impl ControlOnlyNode {
	/// Starts from configuration over its configured TLS transport.
	pub async fn bootstrap(cfg: NodeBootstrapConfig) -> std::io::Result<Self> {
		let (revocation_tx, _) = watch::channel(Arc::new(RevocationSnapshot::default()));
		let Some((providers, listeners)) = configured_transport(&cfg, &revocation_tx).await? else {
			return Err(Error::new(
				ErrorKind::Unsupported,
				"a control-only member needs its configured transport_tls",
			));
		};
		let provider = providers
			.get(&TransportTier::QuicIoUring)
			.cloned()
			.ok_or_else(|| Error::other("the configured transport has no QUIC provider"))?;
		Self::start(cfg, provider, listeners, revocation_tx).await
	}

	/// Starts over a caller's transport (in-process clusters).
	pub async fn bootstrap_with_provider(
		cfg: NodeBootstrapConfig,
		provider: Arc<dyn TransportProvider>,
	) -> std::io::Result<Self> {
		let (revocation_tx, _) = watch::channel(Arc::new(RevocationSnapshot::default()));
		Self::start(cfg, provider, Vec::new(), revocation_tx).await
	}

	async fn start(
		cfg: NodeBootstrapConfig,
		provider: Arc<dyn TransportProvider>,
		listeners: Vec<BootstrapListener>,
		revocation_tx: watch::Sender<Arc<RevocationSnapshot>>,
	) -> std::io::Result<Self> {
		cfg.validate()?;
		if cfg.decision_mode != crate::consensus::decision_mode::DecisionMode::ParentDecisions {
			return Err(Error::new(
				ErrorKind::Unsupported,
				"only a ParentDecisions member runs control-only",
			));
		}
		if !instance_startup::starts_control_only(&cfg)? {
			return Err(Error::new(
				ErrorKind::PermissionDenied,
				"RaftRoleMismatch: this data directory holds no control-only identity and no replacement token",
			));
		}
		let owner = DataDirectoryOwner::acquire_or_create_admitted(&cfg.data_dir, |dir| {
			cfg.decision_mode.refuse_foreign_marker(dir)
		})?;
		let wal_io = spawn_io_thread_named_for_class(
			cfg.wal_io_depth,
			"wendelon-io-uring-wal",
			IoUringClass::Wal,
		)?
		.with_data_directory_owner(owner.clone());
		let (wal_path, vote_path, snapshot_path) = control_artifact_paths(&cfg.data_dir);
		let retention = RetentionGuard::new(cfg.control_retention);
		let log_store = WendelonLogStore::open_with_retention_and_owner(
			&wal_path,
			&vote_path,
			&snapshot_path,
			wal_io,
			retention.clone(),
			owner.clone(),
			cfg.decision_mode,
		)
		.await?;
		let pool = BufPool::new(256, 1024 * 1024);
		let identity =
			instance_startup::establish_identity(&cfg, &log_store, &provider, &pool, true).await?;
		let checkpoints = CheckpointCoordinator::new(log_store.clone());
		let state_machine = log_store
			.recovered_state_machine()
			.await?
			.with_checkpoint_observer(checkpoints.clone())
			.with_external_revocation_snapshot(revocation_tx.clone());
		let checkpoint_emitter = checkpoints.clone().spawn();
		let network = WendelonRaftNetworkFactory::new(provider.clone(), pool.clone())
			.with_decision_mode(cfg.decision_mode)
			.with_instance_routing(crate::consensus::raft_network::InstanceRouting {
				local_instance: identity.instance,
				local_slot: cfg.node_id,
				state: state_machine.clone(),
			});
		// Elections are disabled before construction: this member never
		// campaigns, so it never leads, coordinates or holds a lineage.
		let mut config = (*control_raft_config(&cfg)?).clone();
		config.enable_elect = false;
		let raft = WendelonRaft::new(
			identity.instance,
			Arc::new(config),
			network,
			log_store.clone(),
			state_machine.clone(),
		)
		.await
		.map_err(|error| Error::other(format!("Raft::new: {error}")))?;
		let raft_server = Arc::new(
			WendelonRaftInternalServer::new(raft.clone(), pool.clone(), retention)
				.with_decision_mode(cfg.decision_mode),
		);
		// ADR 0105 (wendelon): a data request that reaches this member
		// gets its family's typed refusal, never a dropped stream; nothing here
		// serves, stores or acknowledges data.
		let router = Arc::new(
			MsgRouterBuilder::default()
				.with_raft_internal(raft_server)
				.with_data_ring(Arc::new(
					crate::network::data_server::not_serving::NotServing::new(pool.clone()),
				))
				.build(),
		);
		let lifecycle = ServerLifecycle::new();
		let service: Arc<dyn HrftService> =
			Arc::new(LifecycleService::new(router, lifecycle.clone()));
		let local_node = NodeId {
			id: cfg.node_id,
			_reserved: 0,
		};
		provider.publish_local(local_node, &cfg.advertise_address, service.clone())?;
		let servers = listeners
			.into_iter()
			.map(|listener| {
				spawn_listener(
					listener,
					service.clone(),
					pool.clone(),
					lifecycle.clone(),
					cfg.transport_admission.clone(),
					revocation_tx.subscribe(),
				)
			})
			.collect();
		// ADR 0105 (wendelon): after Done, admit this store and bind its key.
		let (secret, _) = identity::resolve_decision_keys(&cfg)?;
		let key = ed25519_dalek::SigningKey::from_bytes(&secret)
			.verifying_key()
			.to_bytes();
		let preparation = Arc::new(super::replacement_preparation::Preparation::new(
			cfg.node_id,
			identity.instance,
			cfg.decision_mode,
			raft.clone(),
			state_machine.clone(),
			provider.clone(),
			pool.clone(),
			owner.clone(),
			cfg.data_dir.clone(),
			key,
			cfg.clone(),
			secret,
		));
		let preparing = tokio::spawn(preparation.clone().run());
		tracing::info!(
			slot = cfg.node_id,
			instance = identity.instance,
			"started control-only: votes and catches up, runs no data duty"
		);
		Ok(Self {
			local_node,
			identity,
			raft,
			state_machine,
			provider,
			lifecycle,
			servers,
			checkpoint_emitter,
			log_store: log_store.clone(),
			checkpoints: checkpoints.clone(),
			owner,
			preparation,
			preparing: std::sync::Mutex::new(Some(preparing)),
			shutdown_bound: cfg.storage_shutdown_timeout,
		})
	}

	/// ADR 0105 (wendelon): this member's data incarnation J, from its own
	/// store index (see `Preparation::store_incarnation`).
	#[cfg(test)]
	pub(crate) async fn store_incarnation(
		&self,
		may_create: bool,
	) -> std::io::Result<crate::consensus::StoreIncarnation> {
		self.preparation.store_incarnation(may_create).await
	}

	/// Test-only: the preparation proposals this node sent.
	#[cfg(test)]
	pub(crate) fn preparation_proposals_for_test(&self) -> u64 {
		self.preparation.sent_for_test()
	}

	/// ADR 0106 (wendelon): the promoted store's restricted storage, opened by
	/// the preparation task (the one owner of the store's index) once the
	/// replacement is promoted and bound and the cluster's root is enrolled.
	/// Test-only: the product reads it only through its own task.
	#[cfg(test)]
	pub(crate) async fn recovery_storage(&self) -> std::io::Result<Arc<SlabManager>> {
		loop {
			if let Some(slab) = self.preparation.recovery_slab() {
				return Ok(slab);
			}
			if self.preparation_ended() {
				return Err(Error::other(
					"the replacement's preparation ended without its storage",
				));
			}
			tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		}
	}

	/// Test-only: a local write that keeps the data directory's close from completing.
	#[cfg(test)]
	pub(crate) fn write_permit_for_test(&self) -> impl Drop + use<> {
		self.owner.write_permit().unwrap()
	}

	/// Test-only: adds work that does not end, and a server beside it; the stop's bound is
	/// `bound`.
	#[cfg(test)]
	pub(crate) fn hold_open_for_test(
		&mut self,
		bound: std::time::Duration,
	) -> crate::network::server::LifecycleGuard {
		self.shutdown_bound = bound;
		let server = super::QuicServerHandle::idle_for_test(&self.lifecycle);
		self.servers.push(NodeTransportServer::Quic(server));
		self.lifecycle.track_work()
	}

	/// Whether this member's store is promoted and bound (gate 2 done).
	pub fn prepared(&self) -> bool {
		self.preparation.prepared()
	}

	/// Whether the preparation task (gate 2, then the recovery) has ended:
	/// stopped on a refusal or a fault, or shut down.
	pub fn preparation_ended(&self) -> bool {
		self.preparing
			.lock()
			.unwrap()
			.as_ref()
			.is_none_or(|task| task.is_finished())
	}

	/// Stops the preparation task after its current step (never aborted, see
	/// `recovery_storage`) and waits for it to end.
	async fn stop_preparation(&self) {
		self.preparation.request_stop();
		let task = self.preparing.lock().unwrap().take();
		if let Some(task) = task {
			let _ = task.await;
		}
	}

	/// ADR 0108 (wendelon): true once this member's activation is applied
	/// here; its preparation task has then ended.
	pub fn activated(&self) -> tokio::sync::watch::Receiver<bool> {
		self.preparation.activated()
	}

	/// ADR 0108 (wendelon) D3: closes this ControlOnly member for a Full start
	/// of the same directory. Every part must close: the preparation (awaited),
	/// the index, the listeners and servers, Raft, and the checkpoint emitter.
	/// The latest checkpoint is then written, and the start authority is judged
	/// on the state recovered from the log store, the source a Full start
	/// reads; only then is the role rewritten to Full and the owner closed. Any
	/// failure returns it, with the page unchanged if it came first.
	/// ADR 0160: one that fails before the checkpoint emitter is ended closes this member as a
	/// stop does. The emitter never ends by itself, and it would keep the directory held.
	pub async fn hand_over(mut self) -> std::io::Result<()> {
		// The recovery storage is never bound to a control node, so its store is
		// read from its own index (the incarnation ADR 0105 minted there), never
		// through `owner_ref`, whose unbound answer differs by build (owning run
		// pd-replace-20261116T114842Z: "store is not bound to a control node").
		let store = match self.preparation.recovery_slab() {
			None => Err("the activated replacement has no recovery storage"),
			Some(slab) => slab
				.persistent_index()
				.map(|index| index.store_incarnation())
				.ok_or("the activated replacement's storage has no index"),
		}
		.map_err(Error::other);
		// Codex 01a1e41e R4: a failed preparation task is not a clean stop, and no
		// Full start follows a producer whose shutdown is unproven.
		self.preparation.request_stop();
		let task = self.preparing.lock().unwrap().take();
		let prepared = match task {
			Some(task) => task
				.await
				.map_err(|error| Error::other(format!("the preparation task failed: {error}"))),
			None => Ok(()),
		};
		let released = self.preparation.release().await;
		let stopped = self.stop_serving().await;
		let store =
			match store.and_then(|store| prepared.and(released).and(stopped).map(|()| store)) {
				Ok(store) => store,
				Err(failure) => return self.close_directory(Err(failure)).await,
			};
		// The emitter's cancellation is requested here and is no error; any other
		// end of that task is.
		self.checkpoint_emitter.abort();
		match self.checkpoint_emitter.await {
			Ok(()) => {}
			Err(error) if error.is_cancelled() => {}
			Err(error) => {
				return Err(Error::other(format!(
					"the checkpoint emitter failed: {error}"
				)));
			}
		}
		self.checkpoints.flush_now().await?;
		let recovered = self
			.log_store
			.recovered_state_machine()
			.await?
			.state_snapshot()
			.await;
		let birth = self
			.log_store
			.birth()
			.await
			.ok_or_else(|| Error::other("the replacement's store has no birth"))?;
		crate::consensus::decisions::replacement_start_authority(
			&recovered,
			self.identity,
			birth,
			store,
		)
		.map_err(|why| Error::new(ErrorKind::PermissionDenied, why))?;
		self.log_store.activate_identity(self.identity).await?;
		drop(recovered);
		drop(self.provider);
		drop(self.state_machine);
		drop(self.preparation);
		drop(self.checkpoints);
		drop(self.log_store);
		self.owner.close(self.shutdown_bound).await
	}

	/// Stops serving, shuts Raft down and closes the data directory.
	pub async fn shutdown(mut self) -> std::io::Result<()> {
		self.stop_preparation().await;
		// A failed early close leaves the index to the owner's close below.
		let _ = self.preparation.release().await;
		let stopped = self.stop_serving().await;
		self.close_directory(stopped).await
	}

	/// The drain, Raft's end, the one bounded wait for the work in flight and the servers' end.
	/// Each step is taken whatever the ones before it answered; the first failure is returned.
	async fn stop_serving(&mut self) -> std::io::Result<()> {
		self.lifecycle.begin_drain();
		for server in &self.servers {
			server.begin_drain();
		}
		let raft = self.raft.shutdown().await.map_err(Error::other);
		let quiet = super::quiesce_within(&self.lifecycle, self.shutdown_bound, || 0).await;
		let mut stopped = raft.and(quiet);
		for server in std::mem::take(&mut self.servers) {
			stopped = stopped.and(server.close().await);
		}
		stopped
	}

	/// Ends the checkpoint emitter, which holds the log store, and closes the data directory.
	/// An incomplete close outranks what `stopped` says: it decides what the next start finds.
	async fn close_directory(self, stopped: std::io::Result<()>) -> std::io::Result<()> {
		self.checkpoint_emitter.abort();
		let _ = self.checkpoint_emitter.await;
		drop(self.provider);
		drop(self.state_machine);
		drop(self.preparation);
		self.owner.close(self.shutdown_bound).await.and(stopped)
	}
}
