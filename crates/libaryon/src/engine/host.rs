use super::EditorCommand;
use super::core::Engine;
use super::language::{LanguageInfo, LanguageRegistry};
use super::request::{CommandSender, InputSender, InternalEvent, InternalSender};
use super::settings::EngineSettings;
use crate::core::expand_path;
use crate::core::{SavedSession, Writable};
use crate::ecs::registry::UastRegistry;
use crate::engine::viewport_channel::ViewportReceiver;
use crate::svp::bash_provider::BashProvider;
use crate::svp::csv_provider::{CsvProvider, TsvProvider};
use crate::svp::fs_provider::FsProvider;
use crate::svp::html_provider::HtmlProvider;
use crate::svp::json_provider::JsonProvider;
use crate::svp::markdown_provider::MarkdownProvider;
use crate::svp::python_provider::PythonProvider;
use crate::svp::resolver::SvpResolver;
use crate::svp::rune_provider::RuneProvider;
use crate::svp::rust_provider::RustProvider;
use crate::svp::sql_provider::SqlProvider;
use crate::svp::toml_provider::TomlProvider;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;

#[derive(Debug, Clone, PartialEq, Eq)]
/// Settings and optional initial document used to start an engine instance.
pub struct EngineConfig {
	pub settings: EngineSettings,
	/// Runtime-only pane-divider reservation selected by this frontend.
	pub divider_reservation: super::PaneDividerReservation,
	pub initial_file: Option<String>,
	/// Frontend viewport available during startup, before the command loop can
	/// receive its first [`EditorCommand::Resize`].
	///
	/// Embedders that already know their surface size should set this so an
	/// init-script or initial-file render never exposes the engine's fallback
	/// 80-column geometry.
	pub initial_viewport: Option<(u16, u16)>,
	/// Load and append the user's command and search history. Hosts running
	/// disposable engines, such as tests, turn this off so they never read or
	/// write the real history file.
	pub persistent_history: bool,
	/// Optional Rune startup script. Library embedders must opt in explicitly.
	pub init_script: Option<PathBuf>,
	/// Function within `init_script` that configures the editor host.
	///
	/// Embedders may share one Rune file with their own application
	/// configuration by giving Libaryon a separate entrypoint.
	pub init_entrypoint: String,
}

impl Default for EngineConfig {
	fn default() -> Self {
		Self::from(EngineSettings::default())
	}
}

impl From<EngineSettings> for EngineConfig {
	fn from(settings: EngineSettings) -> Self {
		Self {
			settings,
			divider_reservation: super::PaneDividerReservation::default(),
			initial_file: None,
			initial_viewport: None,
			persistent_history: true,
			init_script: None,
			init_entrypoint: "main".to_string(),
		}
	}
}

/// Owns a running engine thread and its command/projection channels.
///
/// A viewport receiver has one consumer, so [`Self::take_viewports`] transfers it to the host.
/// Call [`Self::shutdown`] for deterministic graceful shutdown. Dropping the handle requests a
/// non-destructive termination without waiting, preserving recovery state on abnormal host exits.
pub struct EngineHandle {
	commands: CommandSender,
	input: InputSender,
	internal: InternalSender,
	viewports: Option<ViewportReceiver>,
	host_events: Option<mpsc::Receiver<super::host_event::HostEvent>>,
	engine_thread: Option<thread::JoinHandle<()>>,
	bridge_thread: Option<thread::JoinHandle<()>>,
	terminate: Arc<AtomicBool>,
	terminate_on_drop: bool,
}

impl EngineHandle {
	pub fn spawn(config: EngineConfig) -> Self {
		Self::spawn_inner(config, None, None)
			.expect("ephemeral engine construction has no saved-session failure path")
	}

	pub fn spawn_saved(
		config: EngineConfig,
		saved: SavedSession<Writable>,
	) -> Result<Self, super::session_checkpoint::SessionRestoreError> {
		if config.initial_file.is_some() {
			return Err(super::session_checkpoint::SessionRestoreError::InitialFileConflict);
		}
		Self::spawn_inner(config, Some(saved), None)
	}

	/// Start a saved engine whose checkpoints must atomically include one
	/// registered opaque application owner.
	pub fn spawn_saved_with_application_owner(
		config: EngineConfig,
		saved: SavedSession<Writable>,
		owner: super::session_checkpoint::ApplicationOwnerId,
	) -> Result<Self, super::session_checkpoint::SessionRestoreError> {
		if config.initial_file.is_some() {
			return Err(super::session_checkpoint::SessionRestoreError::InitialFileConflict);
		}
		if let Some((_, bytes)) = saved.owner_payload(owner.owner_id())
			&& bytes.len() as u64 > super::session_checkpoint::APPLICATION_OWNER_BUDGET
		{
			return Err(super::session_checkpoint::SessionRestoreError::Refused(
				format!(
					"registered application owner is {} bytes (limit is {})",
					bytes.len(),
					super::session_checkpoint::APPLICATION_OWNER_BUDGET
				),
			));
		}
		Self::spawn_inner(config, Some(saved), Some(owner))
	}

	fn spawn_inner(
		config: EngineConfig,
		saved: Option<SavedSession<Writable>>,
		application_owner: Option<super::session_checkpoint::ApplicationOwnerId>,
	) -> Result<Self, super::session_checkpoint::SessionRestoreError> {
		let (commands, input, internal, rx_request) = super::request::channel();
		let (tx_view, rx_view) = crate::engine::viewport_channel::channel();
		let (tx_host_events, rx_host_events) = super::host_event::channel();
		let (tx_io_notify, rx_io_notify) =
			mpsc::channel::<crate::svp::resolver::ResolverNotification>();

		// Component pages allocate lazily, so this is address-space headroom rather
		// than an up-front multi-million-node allocation.
		let registry = Arc::new(UastRegistry::new(16_000_000));
		let resident_mib = std::env::var("BARYON_RESIDENT_MIB")
			.ok()
			.and_then(|value| value.parse::<u64>().ok())
			.unwrap_or(64)
			.max(4);
		let resident_high = resident_mib.saturating_mul(1024 * 1024);
		registry.set_resident_budget(resident_high, resident_high.saturating_mul(3) / 4);
		let resolver = Arc::new(SvpResolver::new_with_notifications(
			registry.clone(),
			tx_io_notify,
		));
		let lang_registry = Arc::new(build_language_registry());
		let mut initial_session = saved
			.map(|saved| {
				super::session_checkpoint::restore_saved_session(
					&registry,
					&lang_registry,
					&config.settings,
					saved,
				)
			})
			.transpose()?;
		if let Some(session) = initial_session.as_mut() {
			session.application_owner = application_owner;
		}
		let internal_bridge = internal.clone();
		let bridge_thread = thread::Builder::new()
			.name("svp-refresh-bridge".into())
			.spawn(move || {
				while let Ok(notification) = rx_io_notify.recv() {
					let event = match notification {
						crate::svp::resolver::ResolverNotification::Refresh => {
							InternalEvent::Refresh
						}
						crate::svp::resolver::ResolverNotification::HydrationCompleted(buffer) => {
							InternalEvent::HydrationCompleted(buffer)
						}
					};
					if internal_bridge.send(event).is_err() {
						break;
					}
				}
			})
			.expect("failed to spawn SVP refresh bridge");
		let EngineConfig {
			settings,
			divider_reservation,
			initial_file,
			initial_viewport,
			persistent_history,
			init_script,
			init_entrypoint,
		} = config;
		let initial_file = initial_file.map(|path| {
			let expanded = expand_path(&path);
			expanded.to_string_lossy().into_owned()
		});
		let mut engine =
			Engine::new(
				registry,
				resolver,
				rx_request,
				internal.clone(),
				tx_view,
				lang_registry,
				settings.theme_name,
				settings.minimap_enabled,
				settings.wrap_enabled,
				settings.line_numbers_enabled,
				settings.relative_line_numbers_enabled,
				settings.visible_whitespace,
				settings.reload_enabled,
				settings.save_durability,
				settings.ui_colors,
				settings.language_themes,
			)
			.with_initial_file(initial_file)
			.with_initial_viewport(initial_viewport)
			.with_persistent_history(persistent_history)
			.with_divider_reservation(divider_reservation)
			.with_host_events(tx_host_events)
			.with_rune_host_config(init_script.map(|path| {
				super::rune_host::RuneHostConfig::with_entrypoint(path, init_entrypoint)
			}));
		if let Some(initial_session) = initial_session {
			engine = engine.with_initial_session(initial_session);
		}
		let terminate = engine.termination_handle();
		let engine_thread = thread::spawn(move || engine.run());

		Ok(Self {
			commands,
			input,
			internal,
			viewports: Some(rx_view),
			host_events: Some(rx_host_events),
			engine_thread: Some(engine_thread),
			bridge_thread: Some(bridge_thread),
			terminate,
			terminate_on_drop: true,
		})
	}

	pub fn command_sender(&self) -> CommandSender {
		self.commands.clone()
	}

	/// Publish one ordered saved-session checkpoint synchronously.
	pub fn checkpoint(&self) -> Result<(), super::session_checkpoint::SessionCheckpointError> {
		super::request::checkpoint(&self.commands)
	}

	/// Publish documents, logical layout, and the registered opaque application
	/// owner as one ordered generation.
	pub fn checkpoint_with_application_owner(
		&self,
		schema_version: u32,
		bytes: Vec<u8>,
		witness: super::session_checkpoint::ApplicationCheckpointWitness,
	) -> Result<(), super::session_checkpoint::SessionCheckpointError> {
		if bytes.len() as u64 > super::session_checkpoint::APPLICATION_OWNER_BUDGET {
			return Err(super::session_checkpoint::SessionCheckpointError::Refused(
				format!(
					"application payload is {} bytes (limit is {})",
					bytes.len(),
					super::session_checkpoint::APPLICATION_OWNER_BUDGET
				),
			));
		}
		super::request::checkpoint_with_application_owner(
			&self.commands,
			super::session_checkpoint::ApplicationCheckpoint {
				schema_version,
				bytes,
				witness,
			},
		)
	}

	#[cfg(all(test, unix))]
	fn checkpoint_with_fault(
		&self,
		fault: super::session_checkpoint::CheckpointFault,
	) -> Result<(), super::session_checkpoint::SessionCheckpointError> {
		super::request::checkpoint_with_fault(&self.commands, fault)
	}

	#[cfg(all(test, unix))]
	fn checkpoint_with_application_owner_and_fault(
		&self,
		fault: super::session_checkpoint::CheckpointFault,
		schema_version: u32,
		bytes: Vec<u8>,
		witness: super::session_checkpoint::ApplicationCheckpointWitness,
	) -> Result<(), super::session_checkpoint::SessionCheckpointError> {
		super::request::checkpoint_with_application_owner_and_fault(
			&self.commands,
			fault,
			super::session_checkpoint::ApplicationCheckpoint {
				schema_version,
				bytes,
				witness,
			},
		)
	}

	pub fn input_sender(&self) -> InputSender {
		self.input.clone()
	}

	pub fn take_viewports(&mut self) -> Option<ViewportReceiver> {
		self.viewports.take()
	}

	/// Ordered, non-coalescing engine-to-frontend events. Unlike
	/// [`Self::take_viewports`], this stream must not be coalesced: it carries
	/// occurrences that must be observed exactly once and in order. Drain it
	/// frequently. Has one consumer, so it transfers on first call.
	pub fn take_host_events(&mut self) -> Option<mpsc::Receiver<super::host_event::HostEvent>> {
		self.host_events.take()
	}

	pub fn shutdown(mut self) -> thread::Result<()> {
		self.terminate_on_drop = false;
		let _ = self.commands.send(EditorCommand::Quit);
		let engine_result = self
			.engine_thread
			.take()
			.map_or(Ok(()), thread::JoinHandle::join);
		let bridge_result = self
			.bridge_thread
			.take()
			.map_or(Ok(()), thread::JoinHandle::join);
		engine_result.and(bridge_result)
	}

	/// Detach the engine without waiting for queued work.
	///
	/// The caller is responsible for having already requested termination. This matches the
	/// standalone TUI's historical process-owned engine behavior.
	pub fn detach(mut self) {
		self.terminate_on_drop = false;
	}
}

impl Drop for EngineHandle {
	fn drop(&mut self) {
		if self.terminate_on_drop {
			self.terminate.store(true, Ordering::Release);
			// A full queue already guarantees that the engine will wake. Never let
			// handle destruction wait for capacity merely to enqueue the wake-up.
			let _ = self.internal.try_send(InternalEvent::Refresh);
		}
	}
}

pub(crate) fn build_language_registry() -> LanguageRegistry {
	let mut registry = LanguageRegistry::new();
	registry.register(BashProvider);
	registry.register(RustProvider::new());
	registry.register(PythonProvider);
	registry.register(RuneProvider);
	registry.register(SqlProvider);
	registry.register(TomlProvider);
	registry.register(MarkdownProvider);
	registry.register(HtmlProvider);
	registry.register(JsonProvider);
	registry.register(CsvProvider);
	registry.register(TsvProvider);
	registry.register_internal(FsProvider);
	registry
}

/// Languages available to user documents in the default Baryon engine.
///
/// This is built from the same provider registrations used when the engine
/// starts, keeping front-end help pages synchronized with runtime support.
pub fn supported_languages() -> Vec<LanguageInfo> {
	build_language_registry().supported_languages()
}

#[cfg(test)]
mod tests {
	use super::{EngineConfig, EngineHandle, build_language_registry, supported_languages};
	use crate::core::{DocByte, RequestId};
	use crate::engine::{
		DocumentEditOutcome, DocumentEditRefusal, DocumentTextEdit, HostEvent, SplitDirection,
	};

	fn document_reply(
		viewports: &crate::engine::viewport_channel::ViewportReceiver,
	) -> crate::uast::Viewport {
		let deadline = Instant::now() + Duration::from_secs(10);
		loop {
			let remaining = deadline.saturating_duration_since(Instant::now());
			let viewport = viewports
				.recv_timeout(remaining)
				.expect("document-text viewport reply");
			if viewport.document_text.is_some() {
				return viewport;
			}
		}
	}

	#[test]
	fn host_event_stream_transfers_to_a_single_consumer() {
		let mut handle = EngineHandle::spawn(EngineConfig::default());
		// The stream is exposed alongside viewports and, like them, has one
		// consumer: it transfers on first call and is absent afterwards.
		let events = handle.take_host_events();
		assert!(events.is_some(), "engine exposes a host-event stream");
		assert!(
			handle.take_host_events().is_none(),
			"host-event stream has a single consumer"
		);
		// No producer exists yet, so an idle engine emits nothing.
		let events = events.expect("host event receiver");
		assert!(
			events.try_recv().is_err(),
			"idle engine emits no host events"
		);
		handle.shutdown().expect("engine thread");
	}

	#[test]
	fn atomic_document_edits_acknowledge_an_unfocused_buffer_and_undo_once() {
		let mut handle = EngineHandle::spawn(EngineConfig::default());
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport stream");
		let events = handle.take_host_events().expect("host-event stream");
		let original = "title(\"Old\")\npadding(4.0)\n";
		commands
			.send(EditorCommand::ReplaceDocument {
				text: original.to_owned(),
				language: Some("rune".to_owned()),
				virtual_path: Some("plot.rn".to_owned()),
			})
			.expect("install source");
		commands
			.send(EditorCommand::QueryDocumentText)
			.expect("query source generation");
		let baseline = document_reply(&viewports);
		let buffer_id = baseline
			.document_text_buffer_id
			.expect("source buffer identity");
		let generation = baseline.document_text_state_id.expect("source generation");

		// Move focus to another fresh buffer: targeting is by BufferId, not by
		// whichever pane happens to own editor focus when the request arrives.
		commands
			.send(EditorCommand::NewPane {
				direction: SplitDirection::Vertical,
				language: None,
			})
			.expect("open another focused pane");
		let request_id = RequestId::new(91);
		commands
			.send(EditorCommand::ApplyDocumentEdits {
				request_id,
				buffer_id,
				expected_generation: generation,
				edits: vec![
					DocumentTextEdit {
						start: DocByte::new(6),
						end: DocByte::new(11),
						replacement: "\"New\"".to_owned(),
					},
					DocumentTextEdit {
						start: DocByte::new(21),
						end: DocByte::new(24),
						replacement: "8.0".to_owned(),
					},
				],
			})
			.expect("apply source transaction");
		let applied = events
			.recv_timeout(Duration::from_secs(10))
			.expect("correlated edit acknowledgement");
		let new_generation = match applied {
			HostEvent::DocumentEditResult(result) => {
				assert_eq!(result.request_id, request_id);
				assert_eq!(result.buffer_id, buffer_id);
				match result.outcome {
					DocumentEditOutcome::Applied { new_generation } => new_generation,
					other => panic!("expected applied acknowledgement, got {other:?}"),
				}
			}
			other => panic!("expected document edit result, got {other:?}"),
		};
		assert!(new_generation > generation);

		commands
			.send(EditorCommand::FocusPane(baseline.focused_pane_id))
			.expect("return to source pane");
		commands
			.send(EditorCommand::QueryDocumentText)
			.expect("query edited source");
		assert_eq!(
			document_reply(&viewports).document_text.as_deref(),
			Some("title(\"New\")\npadding(8.0)\n")
		);

		commands
			.send(EditorCommand::Undo)
			.expect("undo transaction");
		commands
			.send(EditorCommand::QueryDocumentText)
			.expect("query undo result");
		assert_eq!(
			document_reply(&viewports).document_text.as_deref(),
			Some(original),
			"both edits belong to one undo unit"
		);

		let invalid_request = RequestId::new(92);
		commands
			.send(EditorCommand::ApplyDocumentEdits {
				request_id: invalid_request,
				buffer_id,
				expected_generation: generation,
				edits: vec![
					DocumentTextEdit {
						start: DocByte::ZERO,
						end: DocByte::new(1),
						replacement: "T".to_owned(),
					},
					DocumentTextEdit {
						start: DocByte::new(999),
						end: DocByte::new(999),
						replacement: "bad".to_owned(),
					},
				],
			})
			.expect("send invalid atomic edit");
		match events
			.recv_timeout(Duration::from_secs(10))
			.expect("invalid edit acknowledgement")
		{
			HostEvent::DocumentEditResult(result) => assert_eq!(
				result.outcome,
				DocumentEditOutcome::Refused {
					reason: DocumentEditRefusal::InvalidRange,
				}
			),
			other => panic!("expected invalid document edit result, got {other:?}"),
		}
		commands
			.send(EditorCommand::QueryDocumentText)
			.expect("query after atomic refusal");
		assert_eq!(
			document_reply(&viewports).document_text.as_deref(),
			Some(original),
			"one invalid span refuses the complete edit plan"
		);

		let stale_request = RequestId::new(93);
		commands
			.send(EditorCommand::ApplyDocumentEdits {
				request_id: stale_request,
				buffer_id,
				expected_generation: new_generation,
				edits: vec![DocumentTextEdit {
					start: DocByte::ZERO,
					end: DocByte::ZERO,
					replacement: "// stale\n".to_owned(),
				}],
			})
			.expect("send stale edit");
		match events
			.recv_timeout(Duration::from_secs(10))
			.expect("stale edit acknowledgement")
		{
			HostEvent::DocumentEditResult(result) => assert_eq!(
				result.outcome,
				DocumentEditOutcome::Refused {
					reason: DocumentEditRefusal::GenerationMismatch {
						actual_generation: generation,
					},
				}
			),
			other => panic!("expected stale document edit result, got {other:?}"),
		}
		handle.shutdown().expect("engine thread");
	}
	use crate::core::DocLine;
	#[cfg(unix)]
	use crate::core::SessionStore;
	use crate::engine::shadow::{discard_shadow_session, load_shadow_session, shadow_dir_for_path};
	use crate::engine::{
		CommandRange, EditorCommand, EditorMode, InputEvent, KeyCode, Modifiers, SubstituteFlags,
	};
	use crate::uast::projection::Viewport;
	use std::fmt::Write as _;
	use std::fs;
	use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

	fn visible_text(viewport: &Viewport) -> Vec<u8> {
		viewport
			.focused_pane()
			.expect("focused pane")
			.tokens
			.iter()
			.flat_map(|token| token.text.iter().copied())
			.collect()
	}

	fn recv_viewport_until(
		viewports: &crate::engine::viewport_channel::ViewportReceiver,
		description: &str,
		predicate: impl FnMut(&Viewport) -> bool,
	) -> Viewport {
		recv_viewport_until_with_timeout(viewports, description, Duration::from_secs(20), predicate)
	}

	fn recv_viewport_until_with_timeout(
		viewports: &crate::engine::viewport_channel::ViewportReceiver,
		description: &str,
		timeout: Duration,
		mut predicate: impl FnMut(&Viewport) -> bool,
	) -> Viewport {
		let deadline = Instant::now() + timeout;
		let mut last_status: Option<String> = None;
		loop {
			let viewport = viewports
				.recv_timeout(deadline.saturating_duration_since(Instant::now()))
				.unwrap_or_else(|_| {
					panic!("timed out waiting for {description}; last status={last_status:?}")
				});
			if predicate(&viewport) {
				return viewport;
			}
			last_status = viewport.status_message.clone();
			assert!(
				Instant::now() < deadline,
				"timed out waiting for {description}; last status={last_status:?}"
			);
		}
	}

	fn multi_extent_fixture(marker: &str, line_count: usize) -> Vec<u8> {
		let mut contents = String::with_capacity(line_count * 40);
		for line in 0..line_count {
			writeln!(&mut contents, "{marker}-{line:06}-{marker}").expect("write fixture line");
		}
		contents.into_bytes()
	}

	#[cfg(unix)]
	#[test]
	fn product_0060_saved_engine_checkpoints_an_ordered_prefix_and_restores_it() {
		let root = temp_path("saved-engine-prefix", "sessions");
		let store = SessionStore::at(root.clone());
		let saved = store.create().expect("create saved session");
		let session_id = saved.snapshot().session_id();
		let mut handle =
			EngineHandle::spawn_saved(EngineConfig::default(), saved).expect("start saved engine");
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let initial = viewports.recv_timeout(Duration::from_secs(2)).unwrap();
		let document_id = initial.document_id.expect("durable scratch identity");

		commands
			.send(EditorCommand::InsertText("A".to_owned()))
			.unwrap();
		handle.checkpoint().expect("publish A");
		commands
			.send(EditorCommand::InsertText("B".to_owned()))
			.unwrap();
		commands.send(EditorCommand::QueryDocumentText).unwrap();
		let live = recv_viewport_until(&viewports, "live A plus B", |viewport| {
			viewport.document_text.as_deref() == Some("AB")
		});
		assert_eq!(live.document_id, Some(document_id));
		handle.shutdown().expect("stop first engine");

		let saved = store.open_writable(session_id).expect("reopen checkpoint");
		let mut restored = EngineHandle::spawn_saved(EngineConfig::default(), saved)
			.expect("restore saved engine");
		let commands = restored.command_sender();
		let viewports = restored.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		commands.send(EditorCommand::QueryDocumentText).unwrap();
		let reopened = recv_viewport_until(&viewports, "checkpointed prefix A", |viewport| {
			viewport.document_text.as_deref() == Some("A")
		});
		assert_eq!(reopened.document_id, Some(document_id));
		assert!(
			reopened.is_dirty,
			"checkpointing must not mark the file state clean"
		);
		restored.shutdown().expect("stop restored engine");
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0061_coupled_checkpoint_restores_layout_and_orders_panel_event() {
		use crate::engine::{
			ApplicationCheckpointWitness, ApplicationOwnerId, HostEvent, HostPanelId,
			HostPanelPlacement, SplitDirection,
		};

		let root = temp_path("saved-engine-layout", "sessions");
		let store = SessionStore::at(root.clone());
		let saved = store.create().expect("create saved session");
		let session_id = saved.snapshot().session_id();
		let owner = ApplicationOwnerId::new("polariton_workspace").unwrap();
		let mut handle = EngineHandle::spawn_saved_with_application_owner(
			EngineConfig::default(),
			saved,
			owner.clone(),
		)
		.expect("start coupled engine");
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(120, 40)).unwrap();
		let initial = viewports.recv_timeout(Duration::from_secs(2)).unwrap();
		let document_id = initial.document_id.expect("durable scratch");
		commands
			.send(EditorCommand::SplitPane(SplitDirection::Horizontal))
			.unwrap();
		recv_viewport_until(&viewports, "duplicate document view", |viewport| {
			viewport.panes.len() == 2
		});
		let panel_id = HostPanelId::new(1);
		commands
			.send(EditorCommand::OpenHostPanel {
				panel_id,
				kind: "results".to_owned(),
				title: "Query results".to_owned(),
				placement: HostPanelPlacement::Split {
					direction: SplitDirection::Vertical,
				},
				focus: false,
			})
			.unwrap();
		let before = recv_viewport_until(&viewports, "split host panel", |viewport| {
			viewport.panes.iter().any(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|panel| panel.panel_id == panel_id)
			})
		});
		assert_eq!(before.panes.len(), 3);
		let before_census = before
			.shared_identity_census
			.clone()
			.expect("saved viewport projects shared identities");
		assert_eq!(before_census.documents, [document_id].into_iter().collect());
		assert_eq!(before_census.host_panels, [panel_id].into_iter().collect());
		assert!(before_census.host_panel_groups.is_empty());
		assert!(
			handle
				.checkpoint()
				.unwrap_err()
				.to_string()
				.contains("requires"),
			"a coupled engine may never silently publish without its application owner"
		);
		handle
			.checkpoint_with_application_owner(
				7,
				b"opaque-polariton-state".to_vec(),
				ApplicationCheckpointWitness::new([document_id], [panel_id], []),
			)
			.expect("publish coupled generation");
		handle.shutdown().unwrap();

		let saved = store.open_writable(session_id).unwrap();
		assert_eq!(
			saved.owner_payload(owner.owner_id()),
			Some((7, b"opaque-polariton-state".as_slice()))
		);
		let mut restored =
			EngineHandle::spawn_saved_with_application_owner(EngineConfig::default(), saved, owner)
				.expect("restore coupled engine");
		let events = restored.take_host_events().unwrap();
		let commands = restored.command_sender();
		let viewports = restored.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(360, 120)).unwrap();
		assert_eq!(
			events.recv_timeout(Duration::from_secs(2)).unwrap(),
			HostEvent::PanelRestored {
				panel_id,
				descriptor: crate::engine::HostPanelDescriptor {
					kind: "results".to_owned(),
					title: "Query results".to_owned(),
				},
			},
			"PanelRestored must precede the viewport exposing its placeholder"
		);
		let reopened = recv_viewport_until(&viewports, "restored split host panel", |viewport| {
			viewport.panes.iter().any(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|panel| panel.panel_id == panel_id)
			})
		});
		assert_eq!(reopened.panes.len(), 3);
		assert_eq!(
			reopened.shared_identity_census.as_ref(),
			Some(&before_census),
			"PRODUCT-0061 census is head-neutral across a 3x viewport change"
		);
		assert_ne!(
			reopened.panes[0].rect, before.panes[0].rect,
			"geometry must actually change so census equality is not a same-frame oracle"
		);
		let documents = reopened
			.panes
			.iter()
			.filter(|pane| pane.document_id == Some(document_id))
			.collect::<Vec<_>>();
		assert_eq!(
			documents.len(),
			2,
			"duplicate document views survive restore"
		);
		assert_eq!(
			documents[0].buffer_id, documents[1].buffer_id,
			"duplicate views share one restored document buffer"
		);
		assert_ne!(
			documents[0].view_id, documents[1].view_id,
			"each restored occurrence receives a fresh view identity"
		);
		restored.shutdown().unwrap();
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0061_application_namespace_is_reserved_only_at_mutation_boundary() {
		use crate::engine::ApplicationOwnerId;

		for name in ["libaryon_documents", "libaryon_layout", "libaryon_future"] {
			assert!(
				ApplicationOwnerId::new(name).is_err(),
				"application mutation must refuse reserved owner {name}"
			);
			assert!(
				crate::core::OwnerId::new(name).is_ok(),
				"generic owner parsing must preserve forward-compatible owner {name}"
			);
		}
		assert!(ApplicationOwnerId::new("polariton_workspace").is_ok());

		let root = temp_path("future-layout-owner", "sessions");
		let store = SessionStore::at(root.clone());
		let mut saved = store.create().unwrap();
		let session_id = saved.snapshot().session_id();
		let owner =
			crate::core::OwnerId::new(crate::engine::layout_checkpoint::LAYOUT_OWNER_ID).unwrap();
		let opaque = vec![0, 0xff, 6, 1];
		saved.set_owner_payload(
			owner.clone(),
			crate::engine::layout_checkpoint::LAYOUT_OWNER_SCHEMA_VERSION + 1,
			opaque.clone(),
		);
		saved.commit().unwrap();
		let error = EngineHandle::spawn_saved(EngineConfig::default(), saved)
			.err()
			.expect("future logical layout refuses before startup")
			.to_string();
		assert!(error.contains("unsupported logical-layout schema"));
		let generic = store.open_read_only(session_id).unwrap();
		assert_eq!(
			generic.owner_payload(&owner),
			Some((
				crate::engine::layout_checkpoint::LAYOUT_OWNER_SCHEMA_VERSION + 1,
				opaque.as_slice(),
			)),
			"generic owner parsing preserves unknown future layout bytes"
		);
		drop(generic);
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0061_each_application_witness_census_refuses_independently() {
		use crate::core::DocumentId;
		use crate::engine::{
			ApplicationCheckpointWitness, ApplicationOwnerId, HostPanelGroupId,
			HostPanelGroupLayout, HostPanelGroupMember, HostPanelGroupShape, HostPanelId,
		};

		let root = temp_path("saved-engine-witness", "sessions");
		let store = SessionStore::at(root.clone());
		let saved = store.create().unwrap();
		let session_id = saved.snapshot().session_id();
		let owner = ApplicationOwnerId::new("polariton_workspace").unwrap();
		let mut handle = EngineHandle::spawn_saved_with_application_owner(
			EngineConfig::default(),
			saved,
			owner.clone(),
		)
		.unwrap();
		let commands = handle.command_sender();
		let views = handle.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(160, 60)).unwrap();
		let initial = views.recv_timeout(Duration::from_secs(2)).unwrap();
		let document = initial.document_id.unwrap();
		let anchor = initial.focused_pane_id;
		let group = HostPanelGroupId::new(70);
		let panels = [HostPanelId::new(1), HostPanelId::new(2)];
		commands
			.send(EditorCommand::EnsureHostPanelGroup {
				group_id: group,
				anchor: Some(anchor),
				members: panels
					.into_iter()
					.enumerate()
					.map(|(index, panel_id)| HostPanelGroupMember {
						panel_id,
						kind: "fixed-role".to_owned(),
						title: format!("fixed-{index}"),
						shape: HostPanelGroupShape::Compact,
					})
					.collect(),
				layout: HostPanelGroupLayout::RowMajorTile,
			})
			.unwrap();
		recv_viewport_until(&views, "complete group", |viewport| {
			viewport
				.panes
				.iter()
				.filter(|pane| pane.host_panel.is_some())
				.count()
				== 2
		});

		let exact = ApplicationCheckpointWitness::new([document], panels, [group]);
		handle
			.checkpoint_with_application_owner(1, b"old".to_vec(), exact.clone())
			.unwrap();
		let cases = [
			ApplicationCheckpointWitness::new([], panels, [group]),
			ApplicationCheckpointWitness::new(
				[document, DocumentId::new(999).unwrap()],
				panels,
				[group],
			),
			ApplicationCheckpointWitness::new([document], [panels[0]], [group]),
			ApplicationCheckpointWitness::new(
				[document],
				[panels[0], panels[1], HostPanelId::new(999)],
				[group],
			),
			ApplicationCheckpointWitness::new([document], panels, []),
			ApplicationCheckpointWitness::new(
				[document],
				panels,
				[group, HostPanelGroupId::new(999)],
			),
		];
		for (index, stale) in cases.into_iter().enumerate() {
			let error = handle
				.checkpoint_with_application_owner(1, format!("stale-{index}").into_bytes(), stale)
				.unwrap_err()
				.to_string();
			assert!(
				error.contains("stale application snapshot"),
				"witness mismatch {index} must refuse before staging: {error}"
			);
		}
		handle
			.checkpoint_with_application_owner(2, b"new".to_vec(), exact)
			.expect("a rebuilt exact witness succeeds");
		handle.shutdown().unwrap();

		let reopened = store.open_read_only(session_id).unwrap();
		assert_eq!(
			reopened.owner_payload(owner.owner_id()),
			Some((2, b"new".as_slice())),
			"six stale payloads must never replace the last complete application owner"
		);
		drop(reopened);
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0061_coupled_publication_faults_never_mix_owners() {
		use crate::engine::session_checkpoint::CheckpointFault;
		use crate::engine::{
			ApplicationCheckpointWitness, ApplicationOwnerId, HostPanelId, HostPanelPlacement,
			SplitDirection,
		};

		for (label, fault, expect_new) in [
			("before-current", CheckpointFault::BeforeCurrent, false),
			("after-current", CheckpointFault::AfterCurrent, true),
		] {
			let root = temp_path(&format!("coupled-{label}"), "sessions");
			let store = SessionStore::at(root.clone());
			let saved = store.create().unwrap();
			let session_id = saved.snapshot().session_id();
			let owner = ApplicationOwnerId::new("polariton_workspace").unwrap();
			let mut handle = EngineHandle::spawn_saved_with_application_owner(
				EngineConfig::default(),
				saved,
				owner.clone(),
			)
			.unwrap();
			let commands = handle.command_sender();
			let views = handle.take_viewports().unwrap();
			commands.send(EditorCommand::Resize(100, 30)).unwrap();
			let initial = views.recv_timeout(Duration::from_secs(2)).unwrap();
			let document = initial.document_id.unwrap();
			handle
				.checkpoint_with_application_owner(
					1,
					b"old".to_vec(),
					ApplicationCheckpointWitness::new([document], [], []),
				)
				.unwrap();

			let panel = HostPanelId::new(44);
			commands
				.send(EditorCommand::OpenHostPanel {
					panel_id: panel,
					kind: "fixture".to_owned(),
					title: "new layout".to_owned(),
					placement: HostPanelPlacement::Split {
						direction: SplitDirection::Vertical,
					},
					focus: false,
				})
				.unwrap();
			recv_viewport_until(&views, "fault candidate panel", |viewport| {
				viewport.panes.iter().any(|pane| pane.host_panel.is_some())
			});
			let error = handle
				.checkpoint_with_application_owner_and_fault(
					fault,
					2,
					b"new".to_vec(),
					ApplicationCheckpointWitness::new([document], [panel], []),
				)
				.unwrap_err()
				.to_string();
			if expect_new {
				assert!(
					error.contains("injected fault after CURRENT rename"),
					"post-CURRENT injection must report the injected publication failure: {error}"
				);
				assert!(
					handle
						.checkpoint_with_application_owner(
							2,
							b"later".to_vec(),
							ApplicationCheckpointWitness::new([document], [panel], []),
						)
						.unwrap_err()
						.to_string()
						.contains("publication is uncertain"),
					"post-CURRENT failure poisons later coupled checkpoints"
				);
			}
			handle.shutdown().unwrap();

			let saved = store.open_writable(session_id).unwrap();
			assert_eq!(
				saved.owner_payload(owner.owner_id()),
				Some(if expect_new {
					(2, b"new".as_slice())
				} else {
					(1, b"old".as_slice())
				}),
				"application owner and engine owners must cross CURRENT together"
			);
			let mut reopened = EngineHandle::spawn_saved_with_application_owner(
				EngineConfig::default(),
				saved,
				owner,
			)
			.unwrap();
			let commands = reopened.command_sender();
			let views = reopened.take_viewports().unwrap();
			commands.send(EditorCommand::Resize(100, 30)).unwrap();
			let viewport = views.recv_timeout(Duration::from_secs(2)).unwrap();
			assert_eq!(
				viewport.panes.iter().any(|pane| pane.host_panel.is_some()),
				expect_new,
				"layout owner and application owner must both be old or both be new"
			);
			reopened.shutdown().unwrap();
			let _ = fs::remove_dir_all(root);
		}
	}

	#[cfg(unix)]
	#[test]
	fn product_0061_fifo_lifecycle_races_refuse_stale_application_snapshots() {
		use crate::engine::{
			ApplicationCheckpointWitness, ApplicationOwnerId, HostPanelGroupId,
			HostPanelGroupLayout, HostPanelGroupMember, HostPanelGroupShape, HostPanelId,
			HostPanelPlacement, SplitDirection,
		};

		let root = temp_path("coupled-fifo-races", "sessions");
		let store = SessionStore::at(root.clone());
		let saved = store.create().unwrap();
		let owner = ApplicationOwnerId::new("polariton_workspace").unwrap();
		let mut handle =
			EngineHandle::spawn_saved_with_application_owner(EngineConfig::default(), saved, owner)
				.unwrap();
		let commands = handle.command_sender();
		let views = handle.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(160, 60)).unwrap();
		let initial = views.recv_timeout(Duration::from_secs(2)).unwrap();
		let first_document = initial.document_id.unwrap();

		commands
			.send(EditorCommand::NewPane {
				direction: SplitDirection::Horizontal,
				language: None,
			})
			.unwrap();
		assert!(
			handle
				.checkpoint_with_application_owner(
					1,
					b"before-document-open".to_vec(),
					ApplicationCheckpointWitness::new([first_document], [], []),
				)
				.unwrap_err()
				.to_string()
				.contains("documents"),
			"queued document creation must win the FIFO and stale the earlier witness"
		);
		let after_document = recv_viewport_until(&views, "second durable document", |viewport| {
			viewport
				.panes
				.iter()
				.filter_map(|pane| pane.document_id)
				.collect::<std::collections::BTreeSet<_>>()
				.len()
				== 2
		});
		let documents = after_document
			.panes
			.iter()
			.filter_map(|pane| pane.document_id)
			.collect::<std::collections::BTreeSet<_>>();
		let anchor = after_document.focused_pane_id;
		let panel = HostPanelId::new(88);
		commands
			.send(EditorCommand::OpenHostPanel {
				panel_id: panel,
				kind: "race".to_owned(),
				title: "panel".to_owned(),
				placement: HostPanelPlacement::Split {
					direction: SplitDirection::Vertical,
				},
				focus: false,
			})
			.unwrap();
		assert!(
			handle
				.checkpoint_with_application_owner(
					1,
					b"before-panel-open".to_vec(),
					ApplicationCheckpointWitness::new(documents.clone(), [], []),
				)
				.unwrap_err()
				.to_string()
				.contains("host panels"),
			"queued panel creation must win the FIFO and stale the earlier witness"
		);
		recv_viewport_until(&views, "new host panel", |viewport| {
			viewport.panes.iter().any(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|candidate| candidate.panel_id == panel)
			})
		});
		let group = HostPanelGroupId::new(99);
		commands
			.send(EditorCommand::EnsureHostPanelGroup {
				group_id: group,
				anchor: Some(anchor),
				members: vec![HostPanelGroupMember {
					panel_id: panel,
					kind: "race".to_owned(),
					title: "panel".to_owned(),
					shape: HostPanelGroupShape::Compact,
				}],
				layout: HostPanelGroupLayout::RowMajorTile,
			})
			.unwrap();
		assert!(
			handle
				.checkpoint_with_application_owner(
					1,
					b"before-group-open".to_vec(),
					ApplicationCheckpointWitness::new(documents.clone(), [panel], []),
				)
				.unwrap_err()
				.to_string()
				.contains("host panel groups"),
			"queued group creation must win the FIFO and stale the earlier witness"
		);
		handle
			.checkpoint_with_application_owner(
				2,
				b"complete".to_vec(),
				ApplicationCheckpointWitness::new(documents, [panel], [group]),
			)
			.expect("rebuilt application snapshot publishes");
		handle.shutdown().unwrap();
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0061_projected_census_makes_collected_group_refusal_actionable() {
		use crate::engine::{
			ApplicationCheckpointWitness, ApplicationOwnerId, HostPanelGroupId,
			HostPanelGroupLayout, HostPanelGroupMember, HostPanelGroupShape, HostPanelId,
			SplitDirection,
		};

		let root = temp_path("projected-shared-census", "sessions");
		let store = SessionStore::at(root.clone());
		let saved = store.create().unwrap();
		let owner = ApplicationOwnerId::new("polariton_workspace").unwrap();
		let mut handle =
			EngineHandle::spawn_saved_with_application_owner(EngineConfig::default(), saved, owner)
				.unwrap();
		let commands = handle.command_sender();
		let views = handle.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(160, 60)).unwrap();
		let initial = views.recv_timeout(Duration::from_secs(2)).unwrap();
		let producer_pane = initial.focused_pane_id;
		let producer_document = initial.document_id.unwrap();

		commands
			.send(EditorCommand::NewPane {
				direction: SplitDirection::Horizontal,
				language: None,
			})
			.unwrap();
		let two_documents = recv_viewport_until(&views, "surviving second document", |viewport| {
			viewport
				.shared_identity_census
				.as_ref()
				.is_some_and(|census| census.documents.len() == 2)
		});
		let survivor = two_documents
			.panes
			.iter()
			.find(|pane| pane.document_id != Some(producer_document))
			.expect("second durable document")
			.pane_id;

		let group = HostPanelGroupId::new(91);
		let panel = HostPanelId::new(1_u64 << 63);
		commands
			.send(EditorCommand::EnsureHostPanelGroup {
				group_id: group,
				anchor: Some(producer_pane),
				members: vec![HostPanelGroupMember {
					panel_id: panel,
					kind: "rune-view-plot".to_owned(),
					title: "temporary".to_owned(),
					shape: HostPanelGroupShape::Expansive,
				}],
				layout: HostPanelGroupLayout::RowMajorTile,
			})
			.unwrap();
		let grouped = recv_viewport_until(&views, "projected group census", |viewport| {
			viewport
				.shared_identity_census
				.as_ref()
				.is_some_and(|census| census.host_panel_groups.contains(&group))
		});
		let stale = ApplicationCheckpointWitness::from_census(
			grouped.shared_identity_census.as_ref().unwrap(),
		);
		let panel_pane = grouped
			.panes
			.iter()
			.find(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|candidate| candidate.panel_id == panel)
			})
			.expect("group panel is placed")
			.pane_id;

		commands.send(EditorCommand::FocusPane(panel_pane)).unwrap();
		commands.send(EditorCommand::ClosePane).unwrap();
		commands
			.send(EditorCommand::FocusPane(producer_pane))
			.unwrap();
		commands.send(EditorCommand::ClosePane).unwrap();
		let error = handle
			.checkpoint_with_application_owner(1, b"stale".to_vec(), stale)
			.unwrap_err()
			.to_string();
		assert!(
			error.contains("stale application snapshot")
				&& error.contains("documents")
				&& error.contains("host panels")
				&& error.contains("host panel groups"),
			"queued collection must make every old identity class visibly stale: {error}"
		);

		let rebuilt = recv_viewport_until(&views, "collected group census", |viewport| {
			viewport
				.shared_identity_census
				.as_ref()
				.is_some_and(|census| {
					census.documents.len() == 1
						&& !census.documents.contains(&producer_document)
						&& census.host_panels.is_empty()
						&& census.host_panel_groups.is_empty()
				})
		});
		assert_eq!(rebuilt.focused_pane_id, survivor);
		handle
			.checkpoint_with_application_owner(
				2,
				b"rebuilt".to_vec(),
				ApplicationCheckpointWitness::from_census(
					rebuilt.shared_identity_census.as_ref().unwrap(),
				),
			)
			.expect("the next projected census makes retry converge");
		handle.shutdown().unwrap();
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0061_registered_application_owner_is_bounded_before_startup() {
		use crate::engine::{APPLICATION_OWNER_BUDGET, ApplicationOwnerId};

		assert_eq!(APPLICATION_OWNER_BUDGET, 16 * 1024 * 1024);
		let root = temp_path("oversized-application-owner", "sessions");
		let store = SessionStore::at(root.clone());
		let mut saved = store.create().unwrap();
		let session_id = saved.snapshot().session_id();
		let owner = ApplicationOwnerId::new("polariton_workspace").unwrap();
		saved.set_owner_payload(
			owner.owner_id().clone(),
			1,
			vec![0; APPLICATION_OWNER_BUDGET as usize + 1],
		);
		saved.commit().unwrap();
		let error =
			EngineHandle::spawn_saved_with_application_owner(EngineConfig::default(), saved, owner)
				.err()
				.expect("oversized registered owner refuses before engine startup")
				.to_string();
		assert!(error.contains("registered application owner"));
		drop(
			store
				.open_writable(session_id)
				.expect("pre-start refusal releases the session lock"),
		);
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0060_saved_engine_rejects_initial_file_before_start_and_releases_lock() {
		let root = temp_path("saved-engine-initial-file", "sessions");
		let store = SessionStore::at(root.clone());
		let saved = store.create().unwrap();
		let session_id = saved.snapshot().session_id();
		let error = EngineHandle::spawn_saved(
			EngineConfig {
				initial_file: Some("competing.txt".to_owned()),
				..EngineConfig::default()
			},
			saved,
		)
		.err()
		.expect("authorities must conflict");
		assert!(error.to_string().contains("initial_file"));
		let reopened = store
			.open_writable(session_id)
			.expect("refusal must drop the exclusive handle");
		drop(reopened);
		let _ = fs::remove_dir_all(root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0060_saved_engine_refuses_incomplete_and_future_document_images_pre_start() {
		use crate::engine::session_checkpoint::{DOCUMENT_OWNER_ID, DOCUMENT_OWNER_SCHEMA_VERSION};

		let missing_root = temp_path("saved-engine-missing-owner", "sessions");
		let missing_store = SessionStore::at(missing_root.clone());
		let mut missing = missing_store.create().unwrap();
		missing.mint_document(None).unwrap();
		missing.commit().unwrap();
		let missing_id = missing.snapshot().session_id();
		let missing_error = EngineHandle::spawn_saved(EngineConfig::default(), missing)
			.err()
			.unwrap()
			.to_string();
		assert!(missing_error.contains("has no libaryon document payload"));
		drop(missing_store.open_writable(missing_id).unwrap());

		let future_root = temp_path("saved-engine-future-owner", "sessions");
		let future_store = SessionStore::at(future_root.clone());
		let mut future = future_store.create().unwrap();
		let owner = crate::core::OwnerId::new(DOCUMENT_OWNER_ID).unwrap();
		let opaque = vec![0, 0xff, 4, 2];
		future.set_owner_payload(
			owner.clone(),
			DOCUMENT_OWNER_SCHEMA_VERSION + 1,
			opaque.clone(),
		);
		future.commit().unwrap();
		let future_id = future.snapshot().session_id();
		let future_error = EngineHandle::spawn_saved(EngineConfig::default(), future)
			.err()
			.unwrap()
			.to_string();
		assert!(future_error.contains("unsupported libaryon document owner schema"));
		let generic = future_store.open_read_only(future_id).unwrap();
		assert_eq!(
			generic.owner_payload(&owner),
			Some((DOCUMENT_OWNER_SCHEMA_VERSION + 1, opaque.as_slice())),
			"the generic store must preserve an unknown owner byte-for-byte"
		);
		drop(generic);
		let _ = fs::remove_dir_all(missing_root);
		let _ = fs::remove_dir_all(future_root);
	}

	#[cfg(unix)]
	#[test]
	fn product_0060_checkpoint_faults_preserve_atomic_publication_boundary() {
		use crate::engine::session_checkpoint::CheckpointFault;

		let pre_root = temp_path("saved-engine-pre-current-fault", "sessions");
		let pre_store = SessionStore::at(pre_root.clone());
		let pre_saved = pre_store.create().unwrap();
		let pre_id = pre_saved.snapshot().session_id();
		let mut pre = EngineHandle::spawn_saved(EngineConfig::default(), pre_saved).unwrap();
		let pre_commands = pre.command_sender();
		let pre_views = pre.take_viewports().unwrap();
		pre_commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = pre_views.recv_timeout(Duration::from_secs(2)).unwrap();
		pre_commands
			.send(EditorCommand::InsertText("A".to_owned()))
			.unwrap();
		pre.checkpoint().unwrap();
		pre_commands
			.send(EditorCommand::InsertText("B".to_owned()))
			.unwrap();
		assert!(
			pre.checkpoint_with_fault(CheckpointFault::BeforeCurrent)
				.is_err()
		);
		pre.shutdown().unwrap();
		let pre_saved = pre_store.open_writable(pre_id).unwrap();
		let mut pre_reopened =
			EngineHandle::spawn_saved(EngineConfig::default(), pre_saved).unwrap();
		let pre_commands = pre_reopened.command_sender();
		let pre_views = pre_reopened.take_viewports().unwrap();
		pre_commands.send(EditorCommand::Resize(80, 24)).unwrap();
		pre_commands.send(EditorCommand::QueryDocumentText).unwrap();
		recv_viewport_until(&pre_views, "pre-pointer generation A", |viewport| {
			viewport.document_text.as_deref() == Some("A")
		});
		pre_reopened.shutdown().unwrap();

		let post_root = temp_path("saved-engine-post-current-fault", "sessions");
		let post_store = SessionStore::at(post_root.clone());
		let mut post_saved = post_store.create().unwrap();
		let sibling = crate::core::OwnerId::new("synthetic_sibling").unwrap();
		post_saved.set_owner_payload(sibling.clone(), 77, vec![0, 0xff, 7]);
		post_saved.commit().unwrap();
		let post_id = post_saved.snapshot().session_id();
		let mut post = EngineHandle::spawn_saved(EngineConfig::default(), post_saved).unwrap();
		let post_commands = post.command_sender();
		let post_views = post.take_viewports().unwrap();
		post_commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = post_views.recv_timeout(Duration::from_secs(2)).unwrap();
		post_commands
			.send(EditorCommand::InsertText("A".to_owned()))
			.unwrap();
		post.checkpoint().unwrap();
		post_commands
			.send(EditorCommand::InsertText("B".to_owned()))
			.unwrap();
		assert!(
			post.checkpoint_with_fault(CheckpointFault::AfterCurrent)
				.is_err()
		);
		post_commands
			.send(EditorCommand::InsertText("C".to_owned()))
			.unwrap();
		let poisoned = post.checkpoint().unwrap_err().to_string();
		assert!(poisoned.contains("later edits are not session-checkpointable"));
		post_commands
			.send(EditorCommand::QueryDocumentText)
			.unwrap();
		recv_viewport_until(&post_views, "live post-fault bytes", |viewport| {
			viewport.document_text.as_deref() == Some("ABC") && viewport.is_dirty
		});
		post.shutdown().unwrap();

		let post_saved = post_store.open_writable(post_id).unwrap();
		assert_eq!(
			post_saved.owner_payload(&sibling),
			Some((77, &[0, 0xff, 7][..])),
			"document checkpoint must preserve an unknown sibling owner"
		);
		let mut post_reopened =
			EngineHandle::spawn_saved(EngineConfig::default(), post_saved).unwrap();
		let commands = post_reopened.command_sender();
		let views = post_reopened.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		commands.send(EditorCommand::QueryDocumentText).unwrap();
		recv_viewport_until(&views, "post-pointer complete AB generation", |viewport| {
			viewport.document_text.as_deref() == Some("AB")
		});
		post_reopened.shutdown().unwrap();
		let _ = fs::remove_dir_all(pre_root);
		let _ = fs::remove_dir_all(post_root);
	}

	// APFS rejects file names that are not UTF-8 (EILSEQ), so the fixture cannot exist on macOS.
	#[cfg(all(unix, not(target_os = "macos")))]
	#[test]
	fn product_0060_saved_engine_restores_and_saves_exact_non_utf8_paths() {
		use crate::engine::session::{FileStamp, LanguageSelection};
		use crate::engine::session_checkpoint::{
			DOCUMENT_OWNER_ID, DOCUMENT_OWNER_SCHEMA_VERSION, DocumentCheckpoint,
			encode_document_owner,
		};
		use std::ffi::OsString;
		use std::os::unix::ffi::OsStringExt;

		let root = temp_path("saved-engine-non-utf8", "fixture");
		fs::create_dir_all(&root).unwrap();
		let first = root.join(OsString::from_vec(vec![
			b'd', b'o', b'c', b'-', 0xff, b'.', b't', b'x', b't',
		]));
		let second = root.join(OsString::from_vec(vec![
			b'd', b'o', b'c', b'-', 0xfe, b'.', b't', b'x', b't',
		]));
		fs::write(&first, b"first").unwrap();
		fs::write(&second, b"second").unwrap();
		assert_eq!(first.to_string_lossy(), second.to_string_lossy());

		let store = SessionStore::at(root.join("sessions"));
		let mut saved = store.create().unwrap();
		let first_id = saved.mint_document(Some(first.clone())).unwrap();
		let second_id = saved.mint_document(Some(second.clone())).unwrap();
		let checkpoint = |document_id, path: &std::path::Path, bytes: &[u8]| DocumentCheckpoint {
			document_id,
			bytes: bytes.to_vec(),
			dirty: false,
			virtual_path: None,
			language_selection: LanguageSelection::Auto,
			file_stamp: Some(FileStamp::from_metadata(&fs::metadata(path).unwrap())),
		};
		let payload = encode_document_owner(
			&[
				checkpoint(first_id, &first, b"first"),
				checkpoint(second_id, &second, b"second"),
			],
			64,
		)
		.unwrap();
		saved.set_owner_payload(
			crate::core::OwnerId::new(DOCUMENT_OWNER_ID).unwrap(),
			DOCUMENT_OWNER_SCHEMA_VERSION,
			payload,
		);
		saved.commit().unwrap();

		let mut handle = EngineHandle::spawn_saved(EngineConfig::default(), saved).unwrap();
		let commands = handle.command_sender();
		let views = handle.take_viewports().unwrap();
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let opened = recv_viewport_until(&views, "exact non-UTF-8 file", |viewport| {
			viewport.document_id == Some(first_id) && visible_text(viewport).starts_with(b"first")
		});
		assert_eq!(opened.tabs.len(), 2, "lossy-equal names must not alias");
		commands
			.send(EditorCommand::InsertText("X".to_owned()))
			.unwrap();
		commands.send(EditorCommand::WriteFile).unwrap();
		recv_viewport_until(&views, "exact non-UTF-8 save", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("written"))
		});
		handle.shutdown().unwrap();
		assert_eq!(fs::read(&first).unwrap(), b"Xfirst");
		assert_eq!(fs::read(&second).unwrap(), b"second");
		let lossy_sibling = std::path::PathBuf::from(first.to_string_lossy().into_owned());
		assert!(
			!lossy_sibling.exists(),
			"the rendered replacement-character spelling must never become an I/O path"
		);
		let _ = fs::remove_dir_all(root);
	}

	fn temp_path(name: &str, extension: &str) -> std::path::PathBuf {
		let nonce = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.expect("system clock")
			.as_nanos();
		std::env::temp_dir().join(format!(
			"baryon-{name}-{}-{nonce}.{extension}",
			std::process::id()
		))
	}

	fn type_ex_command(input: &super::InputSender, command: &str) {
		for code in std::iter::once(KeyCode::Char(':'))
			.chain(command.chars().map(KeyCode::Char))
			.chain(std::iter::once(KeyCode::Enter))
		{
			input
				.send(InputEvent::Key {
					code,
					modifiers: Modifiers::NONE,
				})
				.expect("type ex command");
		}
	}

	/// Reloads `source` as malformed Rune and waits for the compiler's fatal
	/// diagnostic. `SourceRune` first shows a pending status that also names
	/// Rune; the compiler's result arrives later on the engine's request stream
	/// and would replace any status a command produced in between.
	fn request_broken_rune_reload(
		commands: &super::CommandSender,
		viewports: &crate::engine::viewport_channel::ViewportReceiver,
		source: &std::path::Path,
	) {
		fs::write(source, "pub fn main(").expect("write broken reload");
		commands
			.send(EditorCommand::SourceRune(
				source.to_string_lossy().into_owned(),
			))
			.expect("request broken reload");
		recv_viewport_until(viewports, "broken reload diagnostic", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(crate::engine::rune_host::is_fatal_diagnostic_status)
		});
	}

	/// Types `:{command}` and returns how it ended: the callback's own status
	/// (`generation-…`) or the prompt's unknown-command refusal.
	fn typed_rune_callback_outcome(
		input: &super::InputSender,
		viewports: &crate::engine::viewport_channel::ViewportReceiver,
		command: &str,
	) -> String {
		type_ex_command(input, command);
		recv_viewport_until(viewports, "typed Rune command outcome", |viewport| {
			viewport.status_message.as_deref().is_some_and(|status| {
				status.starts_with("generation-") || status.starts_with("Unknown command")
			})
		})
		.status_message
		.expect("typed command outcome status")
	}

	/// A throwaway repository whose `file_name` receives one commit per entry
	/// of `committed`, then `worktree` as the final uncommitted content.
	fn git_fixture_repo(
		name: &str,
		file_name: &str,
		committed: &[&str],
		worktree: &str,
	) -> std::path::PathBuf {
		let dir = temp_path(name, "d");
		std::fs::create_dir_all(&dir).expect("create repo dir");
		let run_git = |args: &[&str]| {
			let status = std::process::Command::new("git")
				.args(args)
				.current_dir(&dir)
				.status()
				.expect("run git");
			assert!(status.success(), "git {args:?}");
		};
		run_git(&["init", "-q"]);
		let file = dir.join(file_name);
		for (index, contents) in committed.iter().enumerate() {
			fs::write(&file, contents).expect("write committed version");
			run_git(&["add", file_name]);
			run_git(&[
				"-c",
				"user.email=test@example.com",
				"-c",
				"user.name=Test",
				"commit",
				"-q",
				"-m",
				&format!("v{index}"),
			]);
		}
		fs::write(&file, worktree).expect("write worktree version");
		dir
	}

	fn load_fixture_file(
		engine: &mut EngineHandle,
		dir: &std::path::Path,
		file_name: &str,
		worktree: &[u8],
	) -> (
		super::CommandSender,
		crate::engine::viewport_channel::ViewportReceiver,
	) {
		let commands = engine.command_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::LoadFile(
				dir.join(file_name).to_string_lossy().into_owned(),
			))
			.expect("load file");
		recv_viewport_until(&viewports, "worktree document", |viewport| {
			visible_text(viewport) == worktree
		});
		(commands, viewports)
	}

	#[test]
	fn uast_inspector_projects_live_provider_kinds_and_exports_dot() {
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let commands = engine.command_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::ReplaceDocument {
				text: "fn main() { let answer = 42; }\n".to_string(),
				language: Some("rust".to_string()),
				virtual_path: Some("inspected.rs".to_string()),
			})
			.expect("replace source");
		recv_viewport_until(&viewports, "Rust source", |viewport| {
			visible_text(viewport) == b"fn main() { let answer = 42; }\n"
		});
		commands
			.send(EditorCommand::OpenUastInspector { mode: None })
			.expect("open UAST inspector");
		let viewport = recv_viewport_until(&viewports, "current UAST inspector", |viewport| {
			viewport.panes.iter().any(|pane| {
				pane.tabs[pane.active_doctab_index].title == "uast" && {
					let text = pane
						.tokens
						.iter()
						.flat_map(|token| token.text.iter().copied())
						.collect::<Vec<_>>();
					text.windows(b"current".len())
						.any(|window| window == b"current")
						&& text
							.windows(b"SOURCE_FILE".len())
							.any(|window| window == b"SOURCE_FILE")
						&& text
							.windows(b"IDENT".len())
							.any(|window| window == b"IDENT")
						&& text
							.windows(b"orphaned-payload=0 B".len())
							.any(|window| window == b"orphaned-payload=0 B")
						&& text
							.windows(b"reclaim-heads=0".len())
							.any(|window| window == b"reclaim-heads=0")
				}
			})
		});
		assert_eq!(viewport.panes.len(), 2);
		let inspector_pane = viewport
			.panes
			.iter()
			.find(|pane| pane.tabs[pane.active_doctab_index].title == "uast")
			.expect("UAST inspector pane");
		let source_pane = viewport
			.panes
			.iter()
			.find(|pane| pane.tabs[pane.active_doctab_index].title != "uast")
			.expect("source pane");
		assert_eq!(source_pane.rect.screen_row, inspector_pane.rect.screen_row);
		assert_eq!(source_pane.rect.height, inspector_pane.rect.height);
		assert!(source_pane.rect.screen_col < inspector_pane.rect.screen_col);
		let inspector_text = viewport
			.panes
			.iter()
			.find(|pane| pane.tabs[pane.active_doctab_index].title == "uast")
			.into_iter()
			.flat_map(|pane| pane.tokens.iter())
			.flat_map(|token| token.text.iter().copied())
			.collect::<Vec<_>>();
		assert!(
			!inspector_text
				.windows(b"WHITESPACE".len())
				.any(|window| window == b"WHITESPACE"),
			"semantic mode should collapse Rust trivia without hiding syntax tokens"
		);
		assert!(
			inspector_text
				.windows(b"owner-nodes: live=".len())
				.any(|window| window == b"owner-nodes: live=")
		);
		assert!(
			inspector_text
				.windows(b"slots=".len())
				.any(|window| window == b"slots=")
		);
		assert!(
			inspector_text
				.windows(b"reclaimed=31 B".len())
				.any(|window| window == b"reclaimed=31 B"),
			"the automatic follow-up frame must reclaim the flat source payload"
		);
		assert!(
			inspector_text
				.windows(b"roots=2".len())
				.any(|window| window == b"roots=2"),
			"ReplaceDocument should retain the BufferId lineage across its new root"
		);
		commands
			.send(EditorCommand::OpenUastInspector {
				mode: Some(crate::engine::UastInspectorMode::Graph),
			})
			.expect("switch UAST inspector to graph mode");
		let graph_viewport = recv_viewport_until(&viewports, "UAST graph payload", |viewport| {
			viewport.panes.iter().any(|pane| {
				pane.uast_graph
					.as_ref()
					.is_some_and(|graph| graph.nodes.iter().any(|node| node.label == "SOURCE_FILE"))
			})
		});
		assert!(graph_viewport.panes.iter().any(|pane| {
			pane.uast_graph
				.as_ref()
				.is_some_and(|graph| graph.nodes.len() <= 96)
		}));

		let dot_path = temp_path("uast-inspector", "dot");
		commands
			.send(EditorCommand::ExportUastDot {
				path: Some(dot_path.to_string_lossy().into_owned()),
			})
			.expect("export DOT");
		recv_viewport_until(&viewports, "DOT export status", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message.starts_with("Wrote UAST DOT"))
		});
		let dot = fs::read_to_string(&dot_path).expect("read DOT");
		assert!(dot.starts_with("digraph uast"));
		assert!(dot.contains("SOURCE_FILE"));

		engine.shutdown().expect("engine shutdown");
		let _ = fs::remove_file(dot_path);
	}

	#[test]
	fn uast_index_modes_project_existing_treap_and_sumtree_without_parallel_panels() {
		let path = temp_path("uast-index", "txt");
		fs::write(&path, b"alpha\nbeta\ngamma\n").expect("write index fixture");
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let commands = engine.command_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::LoadFile(path.to_string_lossy().into_owned()))
			.expect("load source");
		recv_viewport_until(&viewports, "index source", |viewport| {
			visible_text(viewport) == b"alpha\nbeta\ngamma\n"
		});

		commands
			.send(EditorCommand::OpenUastInspector {
				mode: Some(crate::engine::UastInspectorMode::Index(
					crate::engine::protocol::PositionalIndexKind::Treap,
				)),
			})
			.expect("open treap mode");
		let treap = recv_viewport_until(&viewports, "treap index", |viewport| {
			viewport.panes.iter().any(|pane| {
				pane.tabs[pane.active_doctab_index].title == "uast"
					&& pane
						.tokens
						.iter()
						.flat_map(|token| token.text.iter().copied())
						.collect::<Vec<_>>()
						.windows(b"extents=".len())
						.any(|window| window == b"extents=")
			})
		});
		assert_eq!(
			treap
				.panes
				.iter()
				.filter(|pane| pane.tabs[pane.active_doctab_index].title == "uast")
				.count(),
			1
		);
		commands
			.send(EditorCommand::GotoLine(DocLine::new(1)))
			.expect("move source cursor within the treap's single extent");
		recv_viewport_until(
			&viewports,
			"treap query follows cursor within one unchanged extent",
			|viewport| {
				viewport.panes.iter().any(|pane| {
					if pane.tabs[pane.active_doctab_index].title != "uast" {
						return false;
					}
					let text = pane
						.tokens
						.iter()
						.flat_map(|token| token.text.iter().copied())
						.collect::<Vec<_>>();
					text.windows(b"query-byte=6".len())
						.any(|window| window == b"query-byte=6")
						&& text
							.windows(b"local=6/17".len())
							.any(|window| window == b"local=6/17")
						&& text
							.windows(b"focus-rank=0".len())
							.any(|window| window == b"focus-rank=0")
				})
			},
		);

		commands
			.send(EditorCommand::OpenUastInspector {
				mode: Some(crate::engine::UastInspectorMode::Index(
					crate::engine::protocol::PositionalIndexKind::SumTree,
				)),
			})
			.expect("switch to SumTree mode");
		recv_viewport_until(&viewports, "sumtree index", |viewport| {
			viewport.panes.iter().any(|pane| {
				if pane.tabs[pane.active_doctab_index].title != "uast" {
					return false;
				}
				let text = pane
					.tokens
					.iter()
					.flat_map(|token| token.text.iter().copied())
					.collect::<Vec<_>>();
				text.windows(b"sumtree".len())
					.any(|window| window == b"sumtree")
					&& text
						.windows("bytes-check=✓".len())
						.any(|window| window == "bytes-check=✓".as_bytes())
			})
		});
		commands
			.send(EditorCommand::GotoLine(DocLine::new(2)))
			.expect("move source cursor while inspecting the SumTree");
		recv_viewport_until(&viewports, "SumTree query follows cursor", |viewport| {
			viewport.panes.iter().any(|pane| {
				if pane.tabs[pane.active_doctab_index].title != "uast" {
					return false;
				}
				let text = pane
					.tokens
					.iter()
					.flat_map(|token| token.text.iter().copied())
					.collect::<Vec<_>>();
				text.windows(b"query-byte=11".len())
					.any(|window| window == b"query-byte=11")
			})
		});

		engine.shutdown().expect("engine shutdown");
		let _ = fs::remove_file(path);
	}

	#[test]
	fn markdown_uast_cursor_follows_adr_section_and_list_item() {
		const ADR: &str = include_str!("../../plans/adr/0001-ecs-memory-reclamation.md");
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let commands = engine.command_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::ReplaceDocument {
				text: ADR.to_string(),
				language: Some("markdown".to_string()),
				virtual_path: Some("0001-ecs-memory-reclamation.md".to_string()),
			})
			.expect("replace Markdown source");
		recv_viewport_until(&viewports, "Markdown ADR source", |viewport| {
			visible_text(viewport)
				.windows(b"ADR 0001".len())
				.any(|window| window == b"ADR 0001")
		});

		// Line 33 (one-based) is the first numbered item beneath `## Decision`.
		commands
			.send(EditorCommand::GotoLine(DocLine::new(32)))
			.expect("move into Decision list item");
		commands
			.send(EditorCommand::OpenUastInspector { mode: None })
			.expect("open Markdown UAST inspector");
		let semantic = recv_viewport_until(&viewports, "Markdown Decision ancestry", |viewport| {
			viewport.panes.iter().any(|pane| {
				if pane.tabs[pane.active_doctab_index].title != "uast" {
					return false;
				}
				let text = pane
					.tokens
					.iter()
					.flat_map(|token| token.text.iter().copied())
					.collect::<Vec<_>>();
				[
					b"semantic: current".as_slice(),
					b"scope: cursor".as_slice(),
					b"DOCUMENT".as_slice(),
					b"H2".as_slice(),
					b"LIST_ITEM".as_slice(),
				]
				.into_iter()
				.all(|needle| text.windows(needle.len()).any(|window| window == needle))
					&& !text.windows(b"GAP".len()).any(|window| window == b"GAP")
			})
		});
		assert_eq!(semantic.panes.len(), 2);

		commands
			.send(EditorCommand::GotoLine(DocLine::new(8)))
			.expect("move into Context paragraph");
		recv_viewport_until(
			&viewports,
			"Markdown cursor crosses into Context",
			|viewport| {
				viewport.panes.iter().any(|pane| {
					if pane.tabs[pane.active_doctab_index].title != "uast" {
						return false;
					}
					let text = pane
						.tokens
						.iter()
						.flat_map(|token| token.text.iter().copied())
						.collect::<Vec<_>>();
					text.windows(b"PARAGRAPH".len())
						.any(|window| window == b"PARAGRAPH")
						&& !text
							.windows(b"LIST_ITEM".len())
							.any(|window| window == b"LIST_ITEM")
				})
			},
		);

		// Put the source cursor on the blank line immediately before Decision.
		// Semantic mode hides that GAP; raw mode must expose the exact storage
		// partition when the cursor scopes the inspector to it.
		commands
			.send(EditorCommand::GotoLine(DocLine::new(29)))
			.expect("move onto inter-section trivia");
		commands
			.send(EditorCommand::OpenUastInspector {
				mode: Some(crate::engine::UastInspectorMode::Raw),
			})
			.expect("switch Markdown inspector to raw mode");
		recv_viewport_until(&viewports, "raw Markdown gap trivia", |viewport| {
			viewport.panes.iter().any(|pane| {
				pane.tabs[pane.active_doctab_index].title == "uast"
					&& pane
						.tokens
						.iter()
						.flat_map(|token| token.text.iter().copied())
						.collect::<Vec<_>>()
						.windows(b"GAP".len())
						.any(|window| window == b"GAP")
			})
		});

		engine.shutdown().expect("engine shutdown");
	}

	#[test]
	fn uast_inspector_detaches_cleanly_when_its_source_view_closes() {
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let commands = engine.command_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::ReplaceDocument {
				text: "fn source() {}\n".to_string(),
				language: Some("rust".to_string()),
				virtual_path: Some("detached.rs".to_string()),
			})
			.expect("replace source");
		recv_viewport_until(&viewports, "Rust source", |viewport| {
			visible_text(viewport) == b"fn source() {}\n"
		});
		commands
			.send(EditorCommand::OpenUastInspector { mode: None })
			.expect("open UAST inspector");
		recv_viewport_until(&viewports, "open inspector", |viewport| {
			viewport
				.panes
				.iter()
				.any(|pane| pane.tabs[pane.active_doctab_index].title == "uast")
		});

		commands
			.send(EditorCommand::ClosePane)
			.expect("close source pane");
		recv_viewport_until(&viewports, "detached inspector", |viewport| {
			viewport.panes.iter().any(|pane| {
				if pane.tabs[pane.active_doctab_index].title != "uast" {
					return false;
				}
				let text = pane
					.tokens
					.iter()
					.flat_map(|token| token.text.iter().copied())
					.collect::<Vec<_>>();
				text.windows(b"source buffer has closed".len())
					.any(|window| window == b"source buffer has closed")
			})
		});
		engine.shutdown().expect("engine shutdown");
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_diffs_the_focused_file_against_head() {
		let dir = git_fixture_repo(
			"panediff-git",
			"main.rs",
			&["fn main() { old(); }\n"],
			"fn main() { new(); }\n",
		);
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) =
			load_fixture_file(&mut engine, &dir, "main.rs", b"fn main() { new(); }\n");

		// The empty target means HEAD; the snapshot pane arrives when the
		// asynchronous fetch completes and takes focus like a file diff.
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("start revision diff");
		let viewport = recv_viewport_until(&viewports, "HEAD snapshot pane", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"fn main() { old(); }\n"
		});
		let snapshot_pane = viewport.focused_pane().expect("focused pane");
		assert_eq!(
			snapshot_pane.tabs[snapshot_pane.active_doctab_index].title,
			"main.rs@HEAD"
		);
		assert!(
			snapshot_pane.diff_pair.is_some(),
			"snapshot pane must be paired with the worktree pane"
		);
		// The completion render replaces the taken "Diffing against HEAD…"
		// progress message with the snapshot title.
		assert_eq!(viewport.status_message.as_deref(), Some("main.rs@HEAD"));

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_colors_follow_chronology_when_the_worktree_has_the_lower_pane_id() {
		let dir = git_fixture_repo(
			"panediff-chronology",
			"main.rs",
			&["old_only();\nstable_one();\nstable_two();\n"],
			"stable_one();\nstable_two();\nnew_only();\n",
		);
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(
			&mut engine,
			&dir,
			"main.rs",
			b"stable_one();\nstable_two();\nnew_only();\n",
		);

		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("start revision diff");
		let viewport = recv_viewport_until(&viewports, "chronological diff", |viewport| {
			viewport.panes.len() == 2
				&& viewport
					.panes
					.iter()
					.any(|pane| pane.tabs[pane.active_doctab_index].title == "main.rs@HEAD")
		});
		let snapshot_pane_id = viewport
			.panes
			.iter()
			.find(|pane| pane.tabs[pane.active_doctab_index].title == "main.rs@HEAD")
			.expect("snapshot pane")
			.pane_id;
		let worktree_pane_id = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id != snapshot_pane_id)
			.expect("worktree pane")
			.pane_id;
		assert!(
			worktree_pane_id.get() < snapshot_pane_id.get(),
			"fixture must reproduce the screenshot's misleading PaneId order"
		);

		let worktree_blocks = &viewport
			.pane(worktree_pane_id)
			.expect("worktree pane")
			.diff_pair
			.as_ref()
			.expect("worktree diff pair")
			.blocks;
		assert!(
			worktree_blocks.iter().any(|block| {
				block.kind == crate::uast::projection::DiffKind::Added
					&& block.range.0 < block.range.1
			}),
			"worktree-only content must be Added: {worktree_blocks:?}"
		);

		let snapshot_blocks = &viewport
			.pane(snapshot_pane_id)
			.expect("snapshot pane")
			.diff_pair
			.as_ref()
			.expect("snapshot diff pair")
			.blocks;
		assert!(
			snapshot_blocks.iter().any(|block| {
				block.kind == crate::uast::projection::DiffKind::Removed
					&& block.range.0 < block.range.1
			}),
			"HEAD-only content must be Removed: {snapshot_blocks:?}"
		);

		// Force the ordinary per-frame recomputation path after pairing. It
		// may use pane ids to deduplicate the reciprocal entries, but must
		// recover Before/After from their persistent roles.
		commands
			.send(EditorCommand::FocusPane(worktree_pane_id))
			.expect("focus worktree");
		commands
			.send(EditorCommand::InsertText("fresh();\n".to_string()))
			.expect("edit worktree");
		recv_viewport_until(&viewports, "recomputed chronological diff", |viewport| {
			pane_text(viewport, worktree_pane_id).starts_with(b"fresh();\n")
				&& viewport
					.pane(worktree_pane_id)
					.and_then(|pane| pane.diff_pair.as_ref())
					.is_some_and(|pair| {
						pair.blocks.iter().any(|block| {
							block.kind == crate::uast::projection::DiffKind::Added
								&& block.range.0 < block.range.1
						})
					})
		});

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_snapshots_plain_text_documents_without_a_language() {
		// A .txt buffer has no recognized language: materialization success
		// must not be conflated with having a language id.
		let dir = git_fixture_repo("panediff-txt", "notes.txt", &["old notes\n"], "new notes\n");
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) =
			load_fixture_file(&mut engine, &dir, "notes.txt", b"new notes\n");

		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("start revision diff");
		let viewport = recv_viewport_until(&viewports, "plain-text snapshot pane", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"old notes\n"
		});
		let snapshot_pane = viewport.focused_pane().expect("focused pane");
		assert_eq!(
			snapshot_pane.tabs[snapshot_pane.active_doctab_index].title,
			"notes.txt@HEAD"
		);

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	fn pane_text(viewport: &Viewport, pane_id: crate::core::PaneId) -> Vec<u8> {
		viewport
			.pane(pane_id)
			.expect("pane")
			.tokens
			.iter()
			.flat_map(|token| token.text.iter().copied())
			.collect()
	}

	fn pane_title(viewport: &Viewport, pane_id: crate::core::PaneId) -> String {
		let pane = viewport.pane(pane_id).expect("pane");
		pane.tabs[pane.active_doctab_index].title.clone()
	}

	fn fixture_git_stdout(dir: &std::path::Path, args: &[&str]) -> String {
		let output = std::process::Command::new("git")
			.args(args)
			.current_dir(dir)
			.output()
			.expect("run git");
		assert!(output.status.success(), "git {args:?}");
		String::from_utf8(output.stdout).expect("utf-8 git output")
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_walks_older_and_newer_with_boundaries() {
		let dir = git_fixture_repo(
			"diffstep-walk",
			"main.rs",
			&["one\n", "two\n", "three\n"],
			"wt\n",
		);
		let short = |rev: &str| {
			fixture_git_stdout(&dir, &["rev-parse", rev])
				.trim()
				.chars()
				.take(8)
				.collect::<String>()
		};
		let (short_c1, short_c2) = (short("HEAD~2"), short("HEAD~1"));

		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "main.rs", b"wt\n");
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire HEAD snapshot");
		let viewport = recv_viewport_until(&viewports, "HEAD snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"three\n"
		});
		let snap = viewport.focused_pane_id;
		let left = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id != snap)
			.expect("worktree pane")
			.pane_id;

		// Older twice from the snapshot pane, then hit the oldest boundary.
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("step older");
		let viewport = recv_viewport_until(&viewports, "older step to two", |viewport| {
			pane_text(viewport, snap) == b"two\n"
		});
		assert_eq!(pane_title(&viewport, snap), format!("main.rs@{short_c2}"));
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("step older again");
		let viewport = recv_viewport_until(&viewports, "older step to one", |viewport| {
			pane_text(viewport, snap) == b"one\n"
		});
		assert_eq!(pane_title(&viewport, snap), format!("main.rs@{short_c1}"));
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("step past oldest");
		let viewport = recv_viewport_until(&viewports, "oldest boundary", |viewport| {
			viewport.status_message.as_deref()
				== Some("Already at the oldest revision for this file")
		});
		assert_eq!(pane_text(&viewport, snap), b"one\n");

		// Newer works from the worktree side of the pair too.
		commands
			.send(EditorCommand::FocusPane(left))
			.expect("focus worktree pane");
		commands
			.send(EditorCommand::DiffStep(1))
			.expect("step newer");
		recv_viewport_until(&viewports, "newer step to two", |viewport| {
			pane_text(viewport, snap) == b"two\n"
		});
		commands
			.send(EditorCommand::DiffStep(1))
			.expect("step newer again");
		recv_viewport_until(&viewports, "newer step to three", |viewport| {
			pane_text(viewport, snap) == b"three\n"
		});
		commands
			.send(EditorCommand::DiffStep(1))
			.expect("step past newest");
		let viewport = recv_viewport_until(&viewports, "newest boundary", |viewport| {
			viewport.status_message.as_deref()
				== Some("Already at the newest revision for this file")
		});
		assert_eq!(pane_text(&viewport, snap), b"three\n");

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_keeps_the_snapshot_before_and_the_worktree_after() {
		let dir = git_fixture_repo(
			"diffstep-chronology",
			"main.rs",
			&["base();\n", "base();\nmiddle();\n"],
			"base();\nmiddle();\nnew();\n",
		);
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(
			&mut engine,
			&dir,
			"main.rs",
			b"base();\nmiddle();\nnew();\n",
		);
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire HEAD snapshot");
		let viewport = recv_viewport_until(&viewports, "HEAD chronological diff", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"base();\nmiddle();\n"
		});
		let snapshot_pane_id = viewport.focused_pane_id;
		let worktree_pane_id = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id != snapshot_pane_id)
			.expect("worktree pane")
			.pane_id;
		let has_worktree_addition = |viewport: &Viewport| {
			viewport
				.pane(worktree_pane_id)
				.and_then(|pane| pane.diff_pair.as_ref())
				.is_some_and(|pair| {
					pair.blocks.iter().any(|block| {
						block.kind == crate::uast::projection::DiffKind::Added
							&& block.range.0 < block.range.1
					})
				})
		};
		assert!(has_worktree_addition(&viewport));

		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("step snapshot older");
		let viewport = recv_viewport_until(&viewports, "older chronological diff", |viewport| {
			pane_text(viewport, snapshot_pane_id) == b"base();\n" && has_worktree_addition(viewport)
		});
		assert!(has_worktree_addition(&viewport));

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_follows_renames_in_both_directions() {
		// A large mostly-stable body keeps rename similarity high while the
		// first line marks each version.
		let body: String = (2..=50).map(|n| format!("{n}\n")).collect();
		let dir = temp_path("diffstep-rename", "d");
		std::fs::create_dir_all(&dir).expect("create repo dir");
		let run_git = |args: &[&str]| {
			let status = std::process::Command::new("git")
				.args(args)
				.current_dir(&dir)
				.status()
				.expect("run git");
			assert!(status.success(), "git {args:?}");
		};
		run_git(&["init", "-q"]);
		let commit = |message: &str| {
			run_git(&["add", "-A"]);
			run_git(&[
				"-c",
				"user.email=t@t",
				"-c",
				"user.name=t",
				"commit",
				"-q",
				"-m",
				message,
			]);
		};
		// The historical name contains a TAB: the line-oriented log protocol
		// C-quotes it even under core.quotepath=false, so only the `-z`
		// framing parses it correctly end to end.
		fs::write(dir.join("old\tname.txt"), format!("one\n{body}")).expect("v1");
		commit("c1");
		fs::write(dir.join("old\tname.txt"), format!("two\n{body}")).expect("v2");
		commit("c2");
		run_git(&["mv", "old\tname.txt", "new name.txt"]);
		fs::write(dir.join("new name.txt"), format!("three\n{body}")).expect("v3");
		commit("c3-rename");
		fs::write(dir.join("new name.txt"), format!("four\n{body}")).expect("v4");
		commit("c4");
		fs::write(dir.join("new name.txt"), format!("wt\n{body}")).expect("worktree");

		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(
			&mut engine,
			&dir,
			"new name.txt",
			format!("wt\n{body}").as_bytes(),
		);
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire HEAD snapshot");
		let viewport = recv_viewport_until(&viewports, "HEAD snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport).starts_with(b"four\n")
		});
		let snap = viewport.focused_pane_id;

		// Two older steps cross the rename; the title's basename is the
		// visible proof that the path followed history.
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("older to rename commit");
		let viewport = recv_viewport_until(&viewports, "rename commit snapshot", |viewport| {
			pane_text(viewport, snap).starts_with(b"three\n")
		});
		assert!(pane_title(&viewport, snap).starts_with("new name.txt@"));
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("older across the rename");
		let viewport = recv_viewport_until(&viewports, "pre-rename snapshot", |viewport| {
			pane_text(viewport, snap).starts_with(b"two\n")
		});
		assert!(
			pane_title(&viewport, snap).starts_with("old\tname.txt@"),
			"stepping across a rename must adopt the raw historical path: {}",
			pane_title(&viewport, snap)
		);

		// Newer crosses the rename upward through the HEAD-rooted walk.
		commands
			.send(EditorCommand::DiffStep(1))
			.expect("newer across the rename");
		let viewport = recv_viewport_until(&viewports, "post-rename snapshot", |viewport| {
			pane_text(viewport, snap).starts_with(b"three\n")
		});
		assert!(pane_title(&viewport, snap).starts_with("new name.txt@"));

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_skips_deletion_records() {
		// A → D → A history: stepping older from the newest incarnation must
		// land on the previous CONTENT, not on the blob-less deletion.
		let dir = temp_path("diffstep-ada", "d");
		std::fs::create_dir_all(&dir).expect("create repo dir");
		let run_git = |args: &[&str]| {
			let status = std::process::Command::new("git")
				.args(args)
				.current_dir(&dir)
				.status()
				.expect("run git");
			assert!(status.success(), "git {args:?}");
		};
		run_git(&["init", "-q"]);
		let commit = |message: &str| {
			run_git(&["add", "-A"]);
			run_git(&[
				"-c",
				"user.email=t@t",
				"-c",
				"user.name=t",
				"commit",
				"-q",
				"-m",
				message,
			]);
		};
		fs::write(dir.join("f.txt"), "first life\n").expect("v1");
		commit("a1");
		run_git(&["rm", "-q", "f.txt"]);
		commit("d1");
		fs::write(dir.join("f.txt"), "second life\n").expect("v2");
		commit("a2");
		fs::write(dir.join("f.txt"), "wt\n").expect("worktree");

		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "f.txt", b"wt\n");
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire HEAD snapshot");
		let viewport = recv_viewport_until(&viewports, "HEAD snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"second life\n"
		});
		let snap = viewport.focused_pane_id;

		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("step over the deletion");
		recv_viewport_until(&viewports, "pre-deletion snapshot", |viewport| {
			pane_text(viewport, snap) == b"first life\n"
		});

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_treats_merges_as_first_parent_timeline_positions() {
		// A conflict-resolution merge authors content different from both
		// parents. Default path simplification omits such merges entirely;
		// the explicit first-parent policy makes the merge a real timeline
		// position: older lands on the first parent, newer returns to the
		// merge.
		let dir = temp_path("diffstep-merge", "d");
		std::fs::create_dir_all(&dir).expect("create repo dir");
		let run_git = |args: &[&str]| {
			let status = std::process::Command::new("git")
				.args(args)
				.current_dir(&dir)
				.status()
				.expect("run git");
			assert!(status.success(), "git {args:?}");
		};
		let git_allow_fail = |args: &[&str]| {
			let _ = std::process::Command::new("git")
				.args(args)
				.current_dir(&dir)
				.output()
				.expect("run git");
		};
		let commit = |message: &str| {
			run_git(&["add", "-A"]);
			run_git(&[
				"-c",
				"user.email=t@t",
				"-c",
				"user.name=t",
				"commit",
				"-q",
				"-m",
				message,
			]);
		};
		run_git(&["init", "-qb", "main"]);
		fs::write(dir.join("f.txt"), "base\n").expect("base");
		commit("A");
		run_git(&["checkout", "-qb", "feat"]);
		fs::write(dir.join("f.txt"), "feat-side\n").expect("feat side");
		commit("C");
		run_git(&["checkout", "-q", "main"]);
		fs::write(dir.join("f.txt"), "main-side\n").expect("main side");
		commit("B");
		// The merge conflicts; resolve to content unlike either parent.
		git_allow_fail(&["merge", "-q", "feat"]);
		fs::write(dir.join("f.txt"), "merged\n").expect("resolution");
		commit("M");
		fs::write(dir.join("f.txt"), "wt\n").expect("worktree");

		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "f.txt", b"wt\n");
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire merge snapshot");
		let viewport = recv_viewport_until(&viewports, "merge snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"merged\n"
		});
		let snap = viewport.focused_pane_id;

		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("older to first parent");
		recv_viewport_until(&viewports, "first-parent snapshot", |viewport| {
			pane_text(viewport, snap) == b"main-side\n"
		});
		commands
			.send(EditorCommand::DiffStep(1))
			.expect("newer back to the merge");
		recv_viewport_until(&viewports, "merge version again", |viewport| {
			pane_text(viewport, snap) == b"merged\n"
		});

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_reaches_across_deletion_heavy_history() {
		// Eleven incarnations separated by ten deletions: a deep older step
		// must page past every blob-less record instead of manufacturing a
		// false oldest boundary from a fixed output cap.
		let dir = temp_path("diffstep-deep-ada", "d");
		std::fs::create_dir_all(&dir).expect("create repo dir");
		let run_git = |args: &[&str]| {
			let status = std::process::Command::new("git")
				.args(args)
				.current_dir(&dir)
				.status()
				.expect("run git");
			assert!(status.success(), "git {args:?}");
		};
		run_git(&["init", "-q"]);
		let commit = |message: &str| {
			run_git(&["add", "-A"]);
			run_git(&[
				"-c",
				"user.email=t@t",
				"-c",
				"user.name=t",
				"commit",
				"-q",
				"-m",
				message,
			]);
		};
		for incarnation in 1..=11u32 {
			fs::write(dir.join("f.txt"), format!("life {incarnation}\n")).expect("incarnation");
			commit(&format!("a{incarnation}"));
			if incarnation < 11 {
				run_git(&["rm", "-q", "f.txt"]);
				commit(&format!("d{incarnation}"));
			}
		}
		fs::write(dir.join("f.txt"), "wt\n").expect("worktree");

		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "f.txt", b"wt\n");
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire HEAD snapshot");
		let viewport = recv_viewport_until(&viewports, "HEAD snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"life 11\n"
		});
		let snap = viewport.focused_pane_id;

		commands
			.send(EditorCommand::DiffStep(-10))
			.expect("deep older step");
		recv_viewport_until(&viewports, "first incarnation", |viewport| {
			pane_text(viewport, snap) == b"life 1\n"
		});
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("step past oldest");
		recv_viewport_until(&viewports, "true oldest boundary", |viewport| {
			viewport.status_message.as_deref()
				== Some("Already at the oldest revision for this file")
		});

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_cancels_when_the_worktree_identity_changes_mid_step() {
		let dir = git_fixture_repo("diffstep-witness", "main.rs", &["one\n", "two\n"], "wt\n");
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "main.rs", b"wt\n");
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire HEAD snapshot");
		let viewport = recv_viewport_until(&viewports, "HEAD snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"two\n"
		});
		let snap = viewport.focused_pane_id;
		let left = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id != snap)
			.expect("worktree pane")
			.pane_id;

		// The step's walk runs asynchronously; the write-as lands on the
		// ordered command queue before the completion is delivered, so the
		// worktree document is renamed mid-step deterministically.
		let renamed = dir.join("renamed.rs");
		commands
			.send(EditorCommand::FocusPane(left))
			.expect("focus worktree pane");
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("start step");
		commands
			.send(EditorCommand::WriteFileAs(
				renamed.to_string_lossy().into_owned(),
			))
			.expect("rename worktree document mid-step");
		let viewport = recv_viewport_until(&viewports, "mid-step cancellation", |viewport| {
			viewport.status_message.as_deref() == Some("Diff context changed; step cancelled")
		});
		// The snapshot must be untouched: still the HEAD blob, still paired.
		assert_eq!(pane_text(&viewport, snap), b"two\n");

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn diffstep_refuses_a_dirty_snapshot() {
		let dir = git_fixture_repo("diffstep-dirty", "main.rs", &["one\n", "two\n"], "wt\n");
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "main.rs", b"wt\n");
		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("acquire HEAD snapshot");
		recv_viewport_until(&viewports, "HEAD snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"two\n"
		});

		// Edit the focused snapshot, then try to step: the in-place
		// replacement would silently discard the edit, so it must refuse.
		commands
			.send(EditorCommand::InsertText("edited ".to_string()))
			.expect("edit snapshot");
		recv_viewport_until(&viewports, "edited snapshot", |viewport| {
			visible_text(viewport) == b"edited two\n"
		});
		commands
			.send(EditorCommand::DiffStep(-1))
			.expect("attempt step");
		let viewport = recv_viewport_until(&viewports, "dirty refusal", |viewport| {
			viewport.status_message.as_deref()
				== Some("Snapshot has unsaved edits; :diffstep would discard them")
		});
		assert_eq!(visible_text(&viewport), b"edited two\n");

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_snapshot_identity_survives_the_ref_moving() {
		// Two commits; `mark` is a movable symbolic ref pinned at the first.
		let dir = git_fixture_repo(
			"panediff-refmove",
			"main.rs",
			&["version one\n", "version two\n"],
			"version two\n",
		);
		fixture_git_stdout(&dir, &["branch", "mark", "HEAD~1"]);
		let expected = fixture_git_stdout(&dir, &["rev-parse", "mark^{commit}", "mark:main.rs"]);
		let mut expected_lines = expected.lines();
		let expected_commit = expected_lines.next().expect("commit oid").to_string();
		let expected_blob = expected_lines.next().expect("blob oid").to_string();

		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) =
			load_fixture_file(&mut engine, &dir, "main.rs", b"version two\n");
		commands
			.send(EditorCommand::DiffSplit("mark".to_string()))
			.expect("start revision diff");
		let viewport = recv_viewport_until(&viewports, "mark snapshot pane", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"version one\n"
		});
		let identity = |viewport: &Viewport| {
			let pane = viewport.focused_pane().expect("focused pane");
			pane.tabs[pane.active_doctab_index]
				.snapshot
				.clone()
				.expect("snapshot identity")
		};
		let acquired = identity(&viewport);
		assert_eq!(acquired.revision, "mark");
		assert_eq!(acquired.commit_oid, expected_commit);
		assert_eq!(acquired.blob_oid, expected_blob);

		// Move the ref. The open snapshot was acquired as an immutable
		// object: neither its content nor its recorded identity may follow.
		fixture_git_stdout(&dir, &["branch", "-f", "mark", "HEAD"]);
		commands
			.send(EditorCommand::Resize(121, 40))
			.expect("force a fresh projection");
		let viewport = recv_viewport_until(&viewports, "post-move projection", |viewport| {
			viewport.panes.len() == 2
		});
		assert_eq!(visible_text(&viewport), b"version one\n");
		let retained = identity(&viewport);
		assert_eq!(retained.commit_oid, expected_commit);
		assert_eq!(retained.blob_oid, expected_blob);
		assert_eq!(retained.revision, "mark");

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_reacquiring_a_moved_ref_yields_distinct_identities() {
		let dir = git_fixture_repo(
			"panediff-reacquire",
			"main.rs",
			&["version one\n", "version two\n"],
			"worktree\n",
		);
		fixture_git_stdout(&dir, &["branch", "mark", "HEAD~1"]);
		let commit_before = fixture_git_stdout(&dir, &["rev-parse", "mark^{commit}"])
			.trim()
			.to_string();

		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "main.rs", b"worktree\n");
		commands
			.send(EditorCommand::DiffSplit("mark".to_string()))
			.expect("first acquisition");
		let viewport = recv_viewport_until(&viewports, "first mark snapshot", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"version one\n"
		});
		let left_pane_id = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id != viewport.focused_pane_id)
			.expect("worktree pane")
			.pane_id;

		// Move the ref, then acquire the SAME symbolic revision again from
		// the worktree pane: the two open snapshots hold different blobs and
		// must carry distinct identities everywhere — provenance and the
		// provider-facing virtual path alike.
		fixture_git_stdout(&dir, &["branch", "-f", "mark", "HEAD"]);
		let commit_after = fixture_git_stdout(&dir, &["rev-parse", "mark^{commit}"])
			.trim()
			.to_string();
		assert_ne!(commit_before, commit_after);
		commands
			.send(EditorCommand::FocusPane(left_pane_id))
			.expect("refocus worktree pane");
		commands
			.send(EditorCommand::DiffSplit("mark".to_string()))
			.expect("second acquisition");
		let viewport = recv_viewport_until(&viewports, "second mark snapshot", |viewport| {
			viewport.panes.len() == 3 && visible_text(viewport) == b"version two\n"
		});

		let mut snapshot_commits: Vec<String> = viewport
			.panes
			.iter()
			.filter_map(|pane| pane.tabs[pane.active_doctab_index].snapshot.clone())
			.map(|identity| {
				assert_eq!(identity.revision, "mark");
				identity.commit_oid
			})
			.collect();
		snapshot_commits.sort();
		let mut expected = vec![commit_before, commit_after.clone()];
		expected.sort();
		assert_eq!(snapshot_commits, expected);

		// Pairing topology: the worktree pane and the NEW snapshot reference
		// each other; the abandoned first snapshot stays open but unpaired —
		// a stale one-way pair would desync scrolling by focused pane.
		let new_snapshot_pane_id = viewport.focused_pane_id;
		let old_snapshot_pane = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id != left_pane_id && pane.pane_id != new_snapshot_pane_id)
			.expect("first snapshot pane");
		let partner_of = |pane_id| {
			viewport
				.pane(pane_id)
				.expect("pane")
				.diff_pair
				.as_ref()
				.map(|pair| pair.partner_pane_id)
		};
		assert_eq!(partner_of(left_pane_id), Some(new_snapshot_pane_id));
		assert_eq!(partner_of(new_snapshot_pane_id), Some(left_pane_id));
		assert_eq!(
			partner_of(old_snapshot_pane.pane_id),
			None,
			"the abandoned snapshot must not keep a one-way pair"
		);
		let old_identity = old_snapshot_pane.tabs[old_snapshot_pane.active_doctab_index]
			.snapshot
			.clone()
			.expect("old snapshot identity");
		assert_ne!(old_identity.commit_oid, commit_after);

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_snapshot_identity_clears_on_write_as() {
		let dir = git_fixture_repo("panediff-writeas", "main.rs", &["old\n"], "new\n");
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "main.rs", b"new\n");

		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("start revision diff");
		recv_viewport_until(&viewports, "HEAD snapshot pane", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"old\n"
		});

		// Saving the focused snapshot to a real path converts it into an
		// ordinary file document: the `name@revision` identity must not stick.
		let saved = dir.join("saved.rs");
		commands
			.send(EditorCommand::WriteFileAs(
				saved.to_string_lossy().into_owned(),
			))
			.expect("write snapshot as file");
		recv_viewport_until(&viewports, "snapshot converted by write-as", |viewport| {
			viewport
				.focused_pane()
				.is_some_and(|pane| pane.tabs[pane.active_doctab_index].title == "saved.rs")
		});
		assert_eq!(fs::read(&saved).expect("read saved snapshot"), b"old\n");

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_diffs_against_an_explicit_revision() {
		let dir = git_fixture_repo(
			"panediff-rev",
			"main.rs",
			&["first version\n", "second version\n"],
			"worktree version\n",
		);
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) =
			load_fixture_file(&mut engine, &dir, "main.rs", b"worktree version\n");

		commands
			.send(EditorCommand::DiffSplit("HEAD~1".to_string()))
			.expect("start revision diff");
		let viewport = recv_viewport_until(&viewports, "HEAD~1 snapshot pane", |viewport| {
			viewport.panes.len() == 2 && visible_text(viewport) == b"first version\n"
		});
		let snapshot_pane = viewport.focused_pane().expect("focused pane");
		assert_eq!(
			snapshot_pane.tabs[snapshot_pane.active_doctab_index].title,
			"main.rs@HEAD~1"
		);

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_reports_unknown_revisions_without_creating_a_pane() {
		let dir = git_fixture_repo("panediff-unknown", "main.rs", &["content\n"], "content\n");
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "main.rs", b"content\n");

		commands
			.send(EditorCommand::DiffSplit("nosuchref".to_string()))
			.expect("start revision diff");
		let viewport = recv_viewport_until(&viewports, "unknown revision failure", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message.starts_with("Not a file or Git revision"))
		});
		assert_eq!(viewport.panes.len(), 1, "no snapshot pane on failure");

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	#[ignore = "requires a git binary; run explicitly with -- --ignored"]
	fn panediff_refuses_snapshots_beyond_the_capture_budget() {
		// One byte past MAX_JOB_CAPTURE_BYTES: the capture truncates and the
		// snapshot must be refused rather than diffed partially.
		let oversized = "x".repeat(crate::engine::jobs::MAX_JOB_CAPTURE_BYTES + 1);
		let dir = git_fixture_repo(
			"panediff-oversized",
			"main.rs",
			&[oversized.as_str()],
			"tiny\n",
		);
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let (commands, viewports) = load_fixture_file(&mut engine, &dir, "main.rs", b"tiny\n");

		commands
			.send(EditorCommand::DiffSplit(String::new()))
			.expect("start revision diff");
		let viewport = recv_viewport_until(&viewports, "oversized snapshot refusal", |viewport| {
			viewport.status_message.as_deref() == Some("Git snapshot is too large to diff")
		});
		assert_eq!(viewport.panes.len(), 1, "no snapshot pane on refusal");

		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_dir_all(dir);
	}

	#[test]
	fn default_registry_includes_bash_names() {
		let registry = build_language_registry();
		for name in ["bash", "sh", "bats"] {
			assert_eq!(
				registry
					.resolve_language_id(name)
					.map(crate::engine::LanguageId::as_str),
				Some("bash")
			);
			assert!(registry.completion_candidates().contains(&name.to_string()));
		}
	}

	#[test]
	fn password_prompt_is_masked_and_lock_is_session_scoped() {
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let input = engine.input_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		type_ex_command(&input, "password");
		let prompt = recv_viewport_until(&viewports, "password prompt", |viewport| {
			matches!(viewport.input.mode, EditorMode::Password)
		});
		assert_eq!(
			prompt.input.prompt_label.as_deref(),
			Some("New session password:")
		);
		assert!(prompt.input.prompt_masked);
		assert!(prompt.input.prompt_buffer.is_empty());

		for code in "not-in-history"
			.chars()
			.map(KeyCode::Char)
			.chain(std::iter::once(KeyCode::Enter))
		{
			input
				.send(InputEvent::Key {
					code,
					modifiers: Modifiers::NONE,
				})
				.expect("password key");
		}
		let unlocked = recv_viewport_until(&viewports, "unlock", |viewport| {
			viewport.status_message.as_deref() == Some("Encryption session unlocked")
		});
		assert!(!unlocked.input.prompt_buffer.contains("not-in-history"));
		type_ex_command(&input, "lock");
		recv_viewport_until(&viewports, "lock", |viewport| {
			viewport.status_message.as_deref() == Some("Encryption session locked")
		});
		engine.shutdown().expect("engine shutdown");
	}

	#[test]
	fn encrypted_ex_commands_keep_plaintext_out_of_the_filesystem() {
		let path = temp_path("encrypted-ex-command", "sql.enc");
		let path_name = path.to_string_lossy().into_owned();
		let plaintext = "select * from payroll;";
		let mut engine = EngineHandle::spawn(EngineConfig::default());
		let commands = engine.command_sender();
		let input = engine.input_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::ReplaceDocument {
				text: plaintext.to_owned(),
				language: Some("sql".to_owned()),
				virtual_path: Some("statement.sql".to_owned()),
			})
			.expect("replace document");
		recv_viewport_until(&viewports, "initial document", |viewport| {
			visible_text(viewport) == plaintext.as_bytes()
		});

		type_ex_command(&input, "password");
		recv_viewport_until(&viewports, "password prompt", |viewport| {
			matches!(viewport.input.mode, EditorMode::Password)
		});
		for code in "correct horse battery staple"
			.chars()
			.map(KeyCode::Char)
			.chain(std::iter::once(KeyCode::Enter))
		{
			input
				.send(InputEvent::Key {
					code,
					modifiers: Modifiers::NONE,
				})
				.expect("password key");
		}
		recv_viewport_until(&viewports, "unlock", |viewport| {
			viewport.status_message.as_deref() == Some("Encryption session unlocked")
		});
		type_ex_command(&input, &format!("wenc {path_name}"));
		recv_viewport_until(&viewports, "encrypted write", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message == format!("\"{}\" encrypted", path_name))
		});
		let encrypted = std::fs::read(&path).expect("encrypted file");
		assert!(
			!encrypted
				.windows(plaintext.len())
				.any(|window| window == plaintext.as_bytes())
		);

		commands
			.send(EditorCommand::ReplaceDocument {
				text: String::new(),
				language: Some("sql".to_owned()),
				virtual_path: Some("blank.sql".to_owned()),
			})
			.expect("clear document");
		type_ex_command(&input, &format!("eenc {path_name}"));
		recv_viewport_until(&viewports, "encrypted load", |viewport| {
			visible_text(viewport) == plaintext.as_bytes()
		});
		// Once a buffer is encrypted-backed, ordinary :w must remain encrypted;
		// it is never allowed to downgrade the file to plaintext.
		type_ex_command(&input, "w");
		recv_viewport_until(&viewports, "encrypted ordinary write", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message == format!("\"{}\" encrypted", path_name))
		});
		let rewritten = std::fs::read(&path).expect("rewritten encrypted file");
		assert!(
			!rewritten
				.windows(plaintext.len())
				.any(|window| window == plaintext.as_bytes())
		);
		type_ex_command(&input, "lock");
		recv_viewport_until(&viewports, "lock", |viewport| {
			viewport.status_message.as_deref() == Some("Encryption session locked")
		});
		type_ex_command(&input, "w");
		recv_viewport_until(&viewports, "locked write refusal", |viewport| {
			viewport.status_message.as_deref() == Some("encrypted files are locked; use :unlock")
		});
		// :eenc has no plaintext file_path, so :wq must still save the encrypted
		// backing and request quit instead of reporting "No file name".
		type_ex_command(&input, "password");
		recv_viewport_until(&viewports, "second password prompt", |viewport| {
			matches!(viewport.input.mode, EditorMode::Password)
		});
		for code in "correct horse battery staple"
			.chars()
			.map(KeyCode::Char)
			.chain(std::iter::once(KeyCode::Enter))
		{
			input
				.send(InputEvent::Key {
					code,
					modifiers: Modifiers::NONE,
				})
				.expect("second password key");
		}
		recv_viewport_until(&viewports, "second unlock", |viewport| {
			viewport.status_message.as_deref() == Some("Encryption session unlocked")
		});
		commands
			.send(EditorCommand::WriteAndQuit)
			.expect("encrypted write and quit");
		recv_viewport_until(&viewports, "encrypted write and quit", |viewport| {
			viewport.should_quit
				&& viewport
					.status_message
					.as_deref()
					.is_some_and(|message| message == format!("\"{}\" encrypted", path_name))
		});
		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_file(path);
	}

	#[test]
	fn write_and_quit_keeps_an_encrypted_backing_encrypted() {
		let plaintext_path = temp_path("encrypted-write-and-quit-source", "sql");
		let encrypted_path = temp_path("encrypted-write-and-quit-target", "sql.enc");
		let original = "select 'old value';\n";
		let updated = "select 'new secret value';\n";
		std::fs::write(&plaintext_path, original).expect("write plaintext fixture");
		let plaintext_name = plaintext_path.to_string_lossy().into_owned();
		let encrypted_name = encrypted_path.to_string_lossy().into_owned();
		let mut engine = EngineHandle::spawn(EngineConfig {
			initial_file: Some(plaintext_name.clone()),
			..EngineConfig::default()
		});
		let commands = engine.command_sender();
		let input = engine.input_sender();
		let viewports = engine.take_viewports().expect("viewport receiver");
		recv_viewport_until(&viewports, "plaintext fixture loaded", |viewport| {
			viewport.file_name.as_deref() == Some(plaintext_name.as_str())
				&& visible_text(viewport) == original.as_bytes()
		});

		type_ex_command(&input, "password");
		recv_viewport_until(&viewports, "password prompt", |viewport| {
			matches!(viewport.input.mode, EditorMode::Password)
		});
		for code in "correct horse battery staple"
			.chars()
			.map(KeyCode::Char)
			.chain(std::iter::once(KeyCode::Enter))
		{
			input
				.send(InputEvent::Key {
					code,
					modifiers: Modifiers::NONE,
				})
				.expect("password key");
		}
		recv_viewport_until(&viewports, "unlock", |viewport| {
			viewport.status_message.as_deref() == Some("Encryption session unlocked")
		});
		commands
			.send(EditorCommand::WriteEncryptedFileAs(encrypted_name.clone()))
			.expect("write encrypted fixture");
		recv_viewport_until(&viewports, "encrypted fixture", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message == format!("\"{}\" encrypted", encrypted_name))
		});

		commands
			.send(EditorCommand::InsertText(updated.to_owned()))
			.expect("update encrypted document");
		recv_viewport_until(&viewports, "encrypted document updated", |viewport| {
			visible_text(viewport)
				.windows(updated.len())
				.any(|window| window == updated.as_bytes())
		});
		commands
			.send(EditorCommand::WriteAndQuit)
			.expect("write encrypted document and quit");
		recv_viewport_until(&viewports, "encrypted write and quit", |viewport| {
			viewport.should_quit
				&& viewport
					.status_message
					.as_deref()
					.is_some_and(|message| message == format!("\"{}\" encrypted", encrypted_name))
		});
		assert_eq!(
			std::fs::read_to_string(&plaintext_path).expect("read original plaintext fixture"),
			original,
			"write-and-quit must not update the plaintext source after :wenc"
		);
		let encrypted = std::fs::read(&encrypted_path).expect("read encrypted fixture");
		assert!(
			!encrypted
				.windows(updated.len())
				.any(|window| window == updated.as_bytes()),
			"encrypted backing must never contain the edited plaintext"
		);
		engine.shutdown().expect("engine shutdown");
		let _ = std::fs::remove_file(plaintext_path);
		let _ = std::fs::remove_file(encrypted_path);
	}

	#[test]
	fn default_registry_exposes_only_document_languages() {
		let languages = supported_languages();
		assert!(
			languages
				.iter()
				.any(|language| language.id.as_str() == "rust")
		);
		assert!(
			languages
				.iter()
				.any(|language| language.id.as_str() == "markdown")
		);
		assert!(
			!languages
				.iter()
				.any(|language| language.id.as_str() == "fs")
		);
	}

	#[test]
	fn rune_init_output_is_projected_without_touching_stdout() {
		let init = temp_path("rune-init-output", "rn");
		fs::write(
			&init,
			"pub fn main(editor) { println!(\"hello from init.rn\"); }",
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("render initialized engine");
		let viewport = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("initialized viewport");
		assert_eq!(
			viewport.status_message.as_deref(),
			Some("hello from init.rn")
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn configured_viewport_sizes_the_first_init_script_projection() {
		let init = temp_path("initial-viewport", "rn");
		fs::write(
			&init,
			r#"pub fn main(editor) {
	let config = editor.config();
	config.set("wrap", false)?;
	Ok(())
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_viewport: Some((173, 47)),
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let viewports = handle.take_viewports().expect("viewport receiver");

		let viewport = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("startup viewport");
		assert_eq!(viewport.panes.len(), 1);
		assert_eq!(
			viewport.panes[0].rect.width.get(),
			173,
			"the first frame must not expose the 80-column fallback"
		);

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_init_file_tree_theme_survives_into_a_new_browser() {
		let init = temp_path("file-tree-theme", "rn");
		fs::write(
			&init,
			r#"pub fn main(editor) {
	let config = editor.config();
	config.language_theme("files", "glowmax")?;
	Ok(())
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");

		commands
			.send(EditorCommand::OpenFileBrowser)
			.expect("open file browser");
		let viewport = recv_viewport_until(&viewports, "themed file browser", |viewport| {
			viewport
				.focused_pane()
				.is_some_and(|pane| pane.is_file_browser)
		});
		assert_eq!(
			viewport.focused_pane().expect("browser").theme_colors,
			crate::engine::Theme::try_new("glowmax")
				.expect("theme")
				.syntax_colors
		);

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn embedder_can_select_an_editor_entrypoint_in_a_shared_init_script() {
		let init = temp_path("shared-rune-init", "rn");
		fs::write(
			&init,
			r#"pub fn main(config) {
	config.window_size(1600, 900)?;
}

pub fn editor(editor) {
	println!("editor entrypoint");
	Ok(())
}
"#,
		)
		.expect("write shared Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			init_entrypoint: "editor".to_string(),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("render initialized engine");
		let viewport = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("initialized viewport");
		assert_eq!(
			viewport.status_message.as_deref(),
			Some("editor entrypoint")
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn absent_custom_entrypoint_is_a_clean_no_op() {
		let init = temp_path("app-only-rune-init", "rn");
		fs::write(
			&init,
			r#"pub fn main(config) {
	config.window_size(1600, 900)?;
}
"#,
		)
		.expect("write application-only Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			init_entrypoint: "editor".to_string(),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("render initialized engine");
		let viewport = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("initialized viewport");
		assert_eq!(viewport.status_message, None);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn init_reset_uses_the_embedder_path_and_preserves_other_entrypoints() {
		let init = temp_path("embedded-init-reset", "rn");
		let application = r#"pub fn main(config) {
	config.window_size(1600, 900)?;
}
"#;
		fs::write(
			&init,
			format!(
				"{application}\npub fn editor(editor) {{\n\tlet config = editor.config();\n\tconfig.set(\"theme\", \"gruvbox\")?;\n\tOk(())\n}}\n"
			),
		)
		.expect("write shared Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			init_entrypoint: "editor".to_string(),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::WriteDefaultInit { force: false })
			.expect("reset embedded editor init");
		recv_viewport_until(&viewports, "embedded init reset", |viewport| {
			viewport.status_message.as_deref().is_some_and(|status| {
				status.contains("Reset Rune configuration to defaults")
					&& status.contains(init.to_string_lossy().as_ref())
			})
		});
		let reset = fs::read_to_string(&init).expect("read reset shared init");
		assert!(reset.contains(application));
		assert!(reset.contains("pub fn editor(editor)"));
		assert!(reset.contains("config.set(\"theme\", \"onedark\")?;"));
		assert!(!reset.contains("gruvbox"));
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn persistent_set_updates_the_configured_init_script() {
		let init = temp_path("persistent-set-init", "rn");
		fs::write(
			&init,
			r#"pub fn main(editor) {
	let config = editor.config();
	config.set("wrap", false)?;
	println!("keep me");
	Ok(())
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(init.to_string_lossy().into_owned()),
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::PersistWrap(true))
			.expect("set persistent wrap");
		let viewport = recv_viewport_until(&viewports, "persistent setting status", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("init.rn updated"))
		});
		assert!(
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("Wrap enabled"))
		);
		let pane = viewport.focused_pane().expect("open init pane");
		assert!(!pane.is_dirty);
		let updated = fs::read_to_string(&init).expect("read updated init");
		assert_eq!(pane.file_size, updated.len() as u64);
		assert!(updated.contains("config.set(\"wrap\", true)?;"));
		assert!(updated.contains("println!(\"keep me\");"));
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn persistent_set_does_not_overwrite_dirty_open_init_script() {
		let init = temp_path("persistent-set-dirty-init", "rn");
		let original = r#"pub fn main(editor) {
	let config = editor.config();
	config.set("wrap", false)?;
	Ok(())
}
"#;
		fs::write(&init, original).expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(init.to_string_lossy().into_owned()),
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::InsertChar('/'))
			.expect("dirty init");
		recv_viewport_until(&viewports, "dirty init buffer", |viewport| {
			viewport.focused_pane().is_some_and(|pane| pane.is_dirty)
		});
		commands
			.send(EditorCommand::PersistWrap(true))
			.expect("set persistent wrap");
		recv_viewport_until(&viewports, "session-only setting status", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("session only: init.rn has unsaved edits"))
		});
		assert_eq!(
			fs::read_to_string(&init).expect("read protected init"),
			original
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_init_runs_before_the_initial_file_load() {
		let init = temp_path("rune-init-order", "rn");
		let initial_file = temp_path("rune-init-order-target", "txt");
		fs::write(&initial_file, "loaded afterward\n").expect("write initial file");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::test_assert_init_before_file(editor);
    println!("init-before-file");
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(initial_file.to_string_lossy().into_owned()),
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let viewport = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		assert_eq!(viewport.status_message.as_deref(), Some("init-before-file"));
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
		let _ = fs::remove_file(initial_file);
	}

	#[test]
	fn rune_buffer_handles_use_the_explicit_guarded_editor_abi() {
		let init = temp_path("rune-buffer-abi", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    let buffer = match baryon::focused_buffer(editor) {
        Ok(value) => value,
        Err(_) => panic("focused buffer"),
    };
    let view = match baryon::focused_view(editor) {
        Ok(value) => value,
        Err(_) => panic("focused view"),
    };
    let same = match view.buffer(editor) {
        Ok(value) => value,
        Err(_) => panic("view buffer"),
    };
    if buffer != same || buffer.clone() != same {
        panic("handle equality or clone failed");
    }
    let bytes = match buffer.total_bytes(editor) {
        Ok(value) => value,
        Err(_) => panic("total bytes"),
    };
    let version = match buffer.version(editor) {
        Ok(value) => value,
        Err(_) => panic("version"),
    };
    if bytes != 0 || version != version.clone() {
        panic("initial buffer contract failed");
    }
    let views = match buffer.views(editor) {
        Ok(value) => value,
        Err(_) => panic("buffer views"),
    };
    if views.len() != 1 {
        panic("buffer view traversal failed");
    }
    println!("buffer-abi-ok");
}
"#,
		)
		.expect("write Rune buffer ABI init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let viewport = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		assert_eq!(viewport.status_message.as_deref(), Some("buffer-abi-ok"));
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_buffer_reads_cursors_and_declarative_edits_run_end_to_end() {
		let init = temp_path("rune-buffer-data", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    let buffer = match baryon::focused_buffer(editor) {
        Ok(value) => value,
        Err(_) => panic("focused buffer"),
    };
    let view = match baryon::focused_view(editor) {
        Ok(value) => value,
        Err(_) => panic("focused view"),
    };
    match view.replace_text(editor, 1, 0, "x") {
        Err(error) => {
            match error.kind() {
                baryon::BufferErrorKind::Edit(baryon::EditErrorKind::RangeInvalid) => (),
                _ => panic("wrong invalid-range error kind"),
            }
            if error.detail() != Some(1) || error.maximum() != Some(0) {
                panic("invalid-range details were lost");
            }
        },
        Ok(_) => panic("reversed edit range was accepted"),
    }
    let before = match buffer.version(editor) {
        Ok(value) => value,
        Err(_) => panic("version before"),
    };
    let edits = [baryon::Edit::text(0, 0, "alpha\nbeta\n")];
    let after = match view.edit_if(editor, before.clone(), edits) {
        Ok(value) => value,
        Err(_) => panic("edit batch"),
    };
    if after == before {
        panic("edit did not advance the version");
    }
    match view.replace_text_if(editor, before.clone(), (0, 99), "stale") {
        Err(error) => match error.kind() {
            baryon::BufferErrorKind::StaleVersion => (),
            _ => panic("stale optimistic edit lost error precedence"),
        },
        Ok(_) => panic("stale optimistic edit was accepted"),
    }
    let text = match buffer.read_text(editor, 0, 11, baryon::OnInvalid::Strict) {
        Ok(value) => value,
        Err(_) => panic("strict text read"),
    };
    if text != "alpha\nbeta\n" {
        panic("text round trip");
    }
    let chunks = match buffer.read_chunks(editor, 0, 11, 5) {
        Ok(value) => value,
        Err(_) => panic("chunk cursor"),
    };
    let first = match chunks.next(editor) {
        Ok(Some(value)) => value,
        _ => panic("first chunk"),
    };
    if first.len() != 5 {
        panic("chunk size");
    }
    let lines = match buffer.lines(editor, 3) {
        Ok(value) => value,
        Err(_) => panic("line cursor"),
    };
    let first_line = match lines.next(editor) {
        Ok(Some(value)) => value,
        _ => panic("first line"),
    };
    if first_line.start != 0 || first_line.end != 6 || first_line.bytes.len() != 3 || !first_line.truncated {
        panic("line page");
    }
    match lines.next(editor) {
        Ok(Some(_)) => (),
        _ => panic("second line"),
    }
    let final_line = match lines.next(editor) {
        Ok(Some(value)) => value,
        _ => panic("trailing empty line"),
    };
    if final_line.start != 11 || final_line.end != 11 || final_line.bytes.len() != 0 || final_line.truncated {
        panic("trailing empty line page");
    }
    match lines.next(editor) {
        Ok(None) => (),
        _ => panic("line cursor exhaustion"),
    }
    let caret = match view.primary_caret(editor) {
        Ok(value) => value,
        Err(_) => panic("primary caret"),
    };
    if caret.byte != 11 {
        panic("caret fanout");
    }
    match view.replace_bytes(editor, 0, 1, b"\xff") {
        Ok(_) => (),
        Err(_) => panic("byte replacement"),
    }
    let raw = match buffer.read_bytes(editor, 0, 1) {
        Ok(value) => value,
        Err(_) => panic("byte read"),
    };
    if raw[0] != 255 {
        panic("byte-exact round trip");
    }
    match buffer.read_text(editor, 0, 1, baryon::OnInvalid::Strict) {
        Err(error) => {
            match error.kind() {
                baryon::BufferErrorKind::Read(baryon::ReadErrorKind::InvalidUtf8) => (),
                _ => panic("wrong strict decode error kind"),
            }
            if error.detail() != Some(0) {
                panic("wrong strict decode offset");
            }
        },
        Ok(_) => panic("strict decoding accepted invalid UTF-8"),
    }
    let byte_version = match buffer.version(editor) {
        Ok(value) => value,
        Err(_) => panic("byte version"),
    };
    match view.replace_text_if(editor, byte_version, (0, 1), "z") {
        Ok(_) => (),
        Err(_) => panic("optimistic replacement convenience"),
    }
    println!("buffer-data-ok");
}
"#,
		)
		.expect("write Rune buffer data init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let viewports = handle.take_viewports().expect("viewport receiver");
		let viewport = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("Rune buffer data result");
		assert_eq!(viewport.status_message.as_deref(), Some("buffer-data-ok"));
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_buffer_reads_trip_the_aggregate_host_quota_before_an_extra_read() {
		let init = temp_path("rune-buffer-quota", "rn");
		let initial_file = temp_path("rune-buffer-quota-target", "txt");
		fs::write(&initial_file, vec![b'x'; 1024 * 1024]).expect("write quota fixture");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::command(editor, "readquota", |editor, args, bang| {
        let buffer = match baryon::focused_buffer(editor) {
            Ok(value) => value,
            Err(_) => panic("focused buffer"),
        };
        let i = 0;
        while i < 33 {
            match buffer.read_bytes(editor, 0, 1048576) {
                Ok(_) => (),
                Err(_) => panic("engine read unexpectedly failed"),
            };
            i += 1;
        }
    });
}
"#,
		)
		.expect("write Rune quota init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(initial_file.to_string_lossy().into_owned()),
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		type_ex_command(&input, "readquota");
		// This deliberately moves 33 MiB through the real host boundary. Under
		// the full parallel workspace suite it competes with every language and
		// renderer fixture, so its timeout measures completion rather than the
		// ordinary low-latency viewport expectation.
		let viewport = recv_viewport_until_with_timeout(
			&viewports,
			"Rune read quota error",
			Duration::from_secs(60),
			|viewport| {
				viewport
					.status_message
					.as_deref()
					.is_some_and(|message| message.contains("read-byte quota exhausted"))
			},
		);
		assert!(
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message.contains("read-byte quota exhausted")),
			"unexpected status: {:?}",
			viewport.status_message
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
		let _ = fs::remove_file(initial_file);
	}

	#[test]
	fn broken_rune_init_reports_diagnostics_but_editor_starts() {
		let init = temp_path("rune-init-broken", "rn");
		fs::write(&init, "pub fn main(").expect("write broken Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("render initialized engine");
		let viewport = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("editor starts after Rune compile failure");
		assert!(
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message.contains("Rune")),
			"unexpected status: {:?}",
			viewport.status_message
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_init_can_publish_and_invoke_a_command_callback() {
		let init = temp_path("rune-init-command", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::command(editor, "runehello", |editor, args, bang| {
		baryon::test_set_status(editor, "mutated-by-stored-callback");
    });
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("render initialized engine");
		let initialized = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("initialized viewport");
		assert_eq!(initialized.status_message, None, "Rune init must publish");
		type_ex_command(&input, "runehello payload");
		let viewport = recv_viewport_until(&viewports, "Rune callback result", |viewport| {
			viewport.status_message.as_deref() == Some("mutated-by-stored-callback")
		});
		assert_eq!(
			viewport.status_message.as_deref(),
			Some("mutated-by-stored-callback")
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	// Spawns /bin/echo.
	#[cfg(unix)]
	#[test]
	fn rune_job_callback_runs_through_the_real_loop() {
		let init = temp_path("rune-job", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::command(editor, "runejob", |editor, args, bang| {
        let spec = match baryon::JobSpec::new("/bin/echo", ["job-output"]) {
            Ok(spec) => spec,
            Err(_) => panic("job spec"),
        };
        let job = match baryon::spawn(editor, spec, |editor, job, result| {
            let output = match result.stdout(editor) {
                Ok(output) => output,
                Err(_) => panic("job output"),
            };
            if output != b"job-output\n" {
                panic("job output mismatch");
            }
            baryon::test_set_status(editor, "rune-job-done");
        }) {
            Ok(job) => job,
            Err(_) => panic("spawn job"),
        };
        if job != job.clone() {
            panic("job clone/equality contract");
        }
    });
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let initialized = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		assert_eq!(
			initialized.status_message, None,
			"Rune job script must compile"
		);
		type_ex_command(&input, "runejob");
		recv_viewport_until(&viewports, "Rune job callback", |viewport| {
			viewport.status_message.as_deref() == Some("rune-job-done")
		});
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_job_can_cancel_a_callback_local_reservation() {
		let init = temp_path("rune-job-cancel", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::command(editor, "runejobcancel", |editor, args, bang| {
        let spec = match baryon::JobSpec::new("/bin/sh", ["-c", "sleep 1"]) {
            Ok(spec) => spec,
            Err(_) => panic("job spec"),
        };
        let job = match baryon::spawn(editor, spec, |editor, job, result| {
            panic("cancelled reservation must not complete");
        }) {
            Ok(job) => job,
            Err(_) => panic("spawn job"),
        };
        match job.status(editor) {
            Ok(baryon::JobStatus::Queued) => (),
            _ => panic("reserved job must be queued"),
        }
        match job.cancel(editor) {
            Ok(()) => (),
            Err(_) => panic("cancel reservation"),
        }
        if job.status(editor).is_ok() {
            panic("cancelled reservation must become stale");
        }
        baryon::test_set_status(editor, "rune-job-cancelled");
    });
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let initialized = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		assert_eq!(
			initialized.status_message, None,
			"Rune job script must compile"
		);
		type_ex_command(&input, "runejobcancel");
		recv_viewport_until(&viewports, "Rune job cancellation", |viewport| {
			viewport.status_message.as_deref() == Some("rune-job-cancelled")
		});
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_callback_error_discards_all_staged_jobs() {
		let init = temp_path("rune-job-error", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::command(editor, "runejoberror", |editor, args, bang| {
        let spec = match baryon::JobSpec::new("/usr/bin/true", []) {
            Ok(spec) => spec,
            Err(_) => panic("job spec"),
        };
        match baryon::spawn(editor, spec, |editor, job, result| {
            baryon::test_set_status(editor, "staged-job-ran-after-vm-error");
        }) {
            Ok(_) => (),
            Err(_) => panic("spawn job"),
        }
        panic("intentional callback error");
    });
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let initialized = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		assert_eq!(
			initialized.status_message, None,
			"Rune job script must compile"
		);
		type_ex_command(&input, "runejoberror");
		let reported = recv_viewport_until(&viewports, "Rune callback error", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|message| message.contains("intentional callback error"))
		});
		assert!(
			reported.status_message.is_some(),
			"the callback error must be reported"
		);
		assert!(
			viewports.recv_timeout(Duration::from_millis(500)).is_err(),
			"a discarded staged job must not deliver after its callback errors"
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_autocmd_initializes_and_delivers_through_the_real_loop() {
		let init = temp_path("rune-init-autocmd", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::autocmd(
        editor,
        [baryon::EventKind::BufferEdited],
        |editor, baseline| {
            if baseline.buffers(editor).len() != 1 ||
                baseline.views(editor).len() != 1 ||
                baseline.focused() == None || baseline.sources(editor).len() != 1 {
                panic("wrong startup baseline");
            }
            let view = match baryon::focused_view(editor) {
                Ok(value) => value,
                Err(_) => panic("focused view"),
            };
            match view.replace_text(editor, 0, 0, "A") {
                Ok(_) => (),
                Err(_) => panic("autocmd initialize edit"),
            }
        },
        |editor, event| {
            if event.kind() != baryon::EventKind::BufferEdited ||
                event.buffer() == None || event.acting_view() == None ||
                event.old_version() == event.new_version() ||
                event.delta_count() != Some(1) || event.inserted_bytes() != Some(1) {
                panic("wrong typed autocmd event");
            }
            let buffer = match baryon::focused_buffer(editor) {
                Ok(value) => value,
                Err(_) => panic("focused buffer in autocmd"),
            };
            let total = match buffer.total_bytes(editor) {
                Ok(value) => value,
                Err(_) => panic("autocmd buffer length"),
            };
            if total == 1 {
                let view = match baryon::focused_view(editor) {
                    Ok(value) => value,
                    Err(_) => panic("focused view in autocmd"),
                };
                match view.replace_text(editor, 1, 1, "B") {
                    Ok(_) => (),
                    Err(_) => panic("callback-raised edit"),
                }
            } else if total == 2 {
                baryon::test_set_status(editor, "rune-autocmd-delivered");
            } else {
                panic("callback-raised event chain did not advance by one pass");
            }
        },
    );
}
"#,
		)
		.expect("write Rune autocmd init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let viewport = recv_viewport_until(&viewports, "Rune autocmd delivery", |viewport| {
			viewport.status_message.as_deref() == Some("rune-autocmd-delivered")
		});
		assert_eq!(
			viewport.status_message.as_deref(),
			Some("rune-autocmd-delivered")
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_autocmd_rebuilds_from_baseline_after_events_are_lost() {
		let init = temp_path("rune-autocmd-overflow", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::autocmd(
        editor,
        [baryon::EventKind::BufferOpened],
        |editor, baseline| {
            if baryon::test_seed_event_overflow_once(editor) {
                ()
            } else {
                if baseline.buffers(editor).len() != 1 {
                    panic("replacement baseline is wrong");
                }
                baryon::test_set_status(editor, "rune-autocmd-rebuilt");
            }
        },
        |editor, event| { panic("loss marker leaked as an ordinary event"); },
    );
}
"#,
		)
		.expect("write Rune overflow init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let viewport = recv_viewport_until(&viewports, "Rune autocmd rebuild", |viewport| {
			viewport.status_message.as_deref() == Some("rune-autocmd-rebuilt")
		});
		assert_eq!(
			viewport.status_message.as_deref(),
			Some("rune-autocmd-rebuilt")
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_autocmd_exposes_opaque_source_owner_pairs_in_baselines_and_events() {
		let init = temp_path("rune-autocmd-source-event", "rn");
		let sourced = temp_path("rune-autocmd-source-target", "rn");
		fs::write(&sourced, "pub fn main(editor) { let _ = editor; }")
			.expect("write sourced Rune file");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::autocmd(
        editor,
        [baryon::EventKind::SourceLoaded],
        |editor, baseline| {
            let sources = baseline.sources(editor);
            if sources.len() != 1 || sources[0].0 != sources[0].0.clone() ||
                sources[0].1 != sources[0].1.clone() {
                panic("source baseline identity is wrong");
            }
        },
        |editor, event| {
            if event.kind() != baryon::EventKind::SourceLoaded ||
                event.source() == None || event.owner() == None {
                panic("source event identity is wrong");
            }
            baryon::test_set_status(editor, "rune-source-event-delivered");
        },
    );
}
"#,
		)
		.expect("write Rune source-event init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		commands
			.send(EditorCommand::SourceRune(
				sourced.to_string_lossy().into_owned(),
			))
			.unwrap();
		let viewport = recv_viewport_until(&viewports, "Rune source autocmd", |viewport| {
			viewport.status_message.as_deref() == Some("rune-source-event-delivered")
		});
		assert_eq!(
			viewport.status_message.as_deref(),
			Some("rune-source-event-delivered")
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
		let _ = fs::remove_file(sourced);
	}

	#[test]
	fn rune_autocmd_reload_atomically_replaces_the_owner_generation() {
		let configured_init = temp_path("rune-autocmd-reload-init", "rn");
		let source = temp_path("rune-autocmd-reload-source", "rn");
		let write_source = |label: &str| {
			fs::write(
				&source,
				format!(
					r#"
pub fn main(editor) {{
    baryon::autocmd(
        editor,
        [baryon::EventKind::BufferEdited],
        |editor, baseline| {{}},
        |editor, event| {{ baryon::test_set_status(editor, "{label}"); }},
    );
}}
"#,
				),
			)
			.expect("write Rune autocmd generation");
		};
		write_source("autocmd-generation-one");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(configured_init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();

		commands
			.send(EditorCommand::SourceRune(
				source.to_string_lossy().into_owned(),
			))
			.unwrap();
		recv_viewport_until(&viewports, "first autocmd generation", |viewport| {
			viewport.status_message.as_deref() == Some("Rune source loaded")
		});
		commands
			.send(EditorCommand::InsertText("a".to_string()))
			.unwrap();
		recv_viewport_until(&viewports, "first autocmd callback", |viewport| {
			viewport.status_message.as_deref() == Some("autocmd-generation-one")
		});

		write_source("autocmd-generation-two");
		commands
			.send(EditorCommand::SourceRune(
				source.to_string_lossy().into_owned(),
			))
			.unwrap();
		recv_viewport_until(&viewports, "replacement autocmd generation", |viewport| {
			viewport.status_message.as_deref() == Some("Rune source loaded")
		});
		commands
			.send(EditorCommand::InsertText("b".to_string()))
			.unwrap();
		let viewport =
			recv_viewport_until(&viewports, "replacement autocmd callback", |viewport| {
				viewport.status_message.as_deref() == Some("autocmd-generation-two")
			});
		assert_eq!(
			viewport.status_message.as_deref(),
			Some("autocmd-generation-two")
		);

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(source);
	}

	#[test]
	fn rune_autocmd_can_defer_unloading_its_own_generation() {
		let init = temp_path("rune-autocmd-self-unload", "rn");
		let escaped = init
			.to_string_lossy()
			.replace('\\', "\\\\")
			.replace('"', "\\\"");
		fs::write(
			&init,
			format!(
				r#"
pub fn main(editor) {{
    baryon::autocmd(
        editor,
        [baryon::EventKind::BufferEdited],
        |editor, baseline| {{}},
        |editor, event| {{
            baryon::unload(editor, "{escaped}");
            baryon::test_set_status(editor, "autocmd-self-unloaded");
        }},
    );
}}
"#,
			),
		)
		.expect("write self-unloading autocmd");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		commands
			.send(EditorCommand::InsertText("a".to_string()))
			.unwrap();
		recv_viewport_until(&viewports, "self-unloading autocmd", |viewport| {
			viewport.status_message.as_deref() == Some("autocmd-self-unloaded")
		});

		commands
			.send(EditorCommand::UnloadRune(
				init.to_string_lossy().into_owned(),
			))
			.unwrap();
		let retired = recv_viewport_until(&viewports, "retired autocmd source", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("not loaded"))
		});
		assert!(retired.status_message.unwrap().contains("not loaded"));
		commands
			.send(EditorCommand::InsertText("b".to_string()))
			.unwrap();
		let after = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("post-unload edit render");
		assert_ne!(
			after.status_message.as_deref(),
			Some("autocmd-self-unloaded"),
			"retired autocmd fired again"
		);

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_autocmd_buffer_filter_skips_other_buffers_without_entering_the_vm() {
		let init = temp_path("rune-autocmd-buffer-filter", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    let buffer = match baryon::focused_buffer(editor) {
        Ok(value) => value,
        Err(_) => panic("focused buffer"),
    };
    baryon::autocmd_for_buffer(
        editor,
        buffer,
        [baryon::EventKind::BufferEdited],
        |editor, baseline| {},
        |editor, event| { baryon::test_set_status(editor, "filtered-buffer-fired"); },
    );
}
"#,
		)
		.expect("write filtered autocmd");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();

		commands.send(EditorCommand::DocTabNew).unwrap();
		commands
			.send(EditorCommand::InsertText("other-buffer".to_string()))
			.unwrap();
		let other = recv_viewport_until(&viewports, "other buffer edit", |viewport| {
			viewport
				.tokens
				.iter()
				.flat_map(|token| token.text.iter().copied())
				.eq(b"other-buffer".iter().copied())
		});
		assert_ne!(
			other.status_message.as_deref(),
			Some("filtered-buffer-fired"),
			"buffer filter entered the callback for another buffer"
		);

		commands.send(EditorCommand::DocTabPrev).unwrap();
		commands
			.send(EditorCommand::InsertText("owned-buffer".to_string()))
			.unwrap();
		let owned = recv_viewport_until(&viewports, "filtered buffer edit", |viewport| {
			viewport.status_message.as_deref() == Some("filtered-buffer-fired")
		});
		assert_eq!(
			owned.status_message.as_deref(),
			Some("filtered-buffer-fired")
		);

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_autocmd_rejects_buffer_filters_for_bufferless_kinds() {
		let init = temp_path("rune-autocmd-invalid-filter", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    let buffer = match baryon::focused_buffer(editor) {
        Ok(value) => value,
        Err(_) => panic("focused buffer"),
    };
    baryon::autocmd_for_buffer(
        editor,
        buffer,
        [baryon::EventKind::SourceLoaded],
        |editor, baseline| {},
        |editor, event| {},
    );
}
"#,
		)
		.expect("write invalid filtered autocmd");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let viewport = recv_viewport_until(&viewports, "invalid autocmd filter", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("buffer-less"))
		});
		assert!(viewport.status_message.unwrap().contains("buffer-less"));
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_options_and_mappings_use_their_fixed_callback_abis() {
		let init = temp_path("rune-init-option-map", "rn");
		fs::write(
			&init,
			r#"
pub fn main(editor) {
    baryon::option(editor, "runeoption", "string", |editor, call| { "option-value" });
    baryon::map(editor, "normal", "Q", |editor| { "mapping-fired" });
}
"#,
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let initialized = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		assert_eq!(initialized.status_message, None);

		type_ex_command(&input, "set runeoption?");
		recv_viewport_until(&viewports, "Rune option query", |viewport| {
			viewport.status_message.as_deref() == Some("option-value")
		});
		input
			.send(InputEvent::Key {
				code: KeyCode::Char('Q'),
				modifiers: Modifiers::NONE,
			})
			.unwrap();
		recv_viewport_until(&viewports, "Rune mapping callback", |viewport| {
			viewport.status_message.as_deref() == Some("mapping-fired")
		});
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn rune_source_reload_is_atomic_and_unload_retires_the_generation() {
		let configured_init = temp_path("rune-configured-init", "rn");
		let source = temp_path("rune-live-source", "rn");
		let write_source = |result: &str| {
			fs::write(
				&source,
				format!(
					r#"
pub fn main(editor) {{
    baryon::command(editor, "livecallback", |editor, args, bang| {{ "{result}" }});
}}
"#
				),
			)
			.expect("write Rune source");
		};
		write_source("generation-one");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(configured_init),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("render engine");
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();

		commands
			.send(EditorCommand::SourceRune(
				source.to_string_lossy().into_owned(),
			))
			.expect("source first generation");
		recv_viewport_until(&viewports, "first Rune source", |viewport| {
			viewport.status_message.as_deref() == Some("Rune source loaded")
		});
		type_ex_command(&input, "livecallback");
		recv_viewport_until(&viewports, "first Rune callback", |viewport| {
			viewport.status_message.as_deref() == Some("generation-one")
		});

		write_source("generation-two");
		commands
			.send(EditorCommand::SourceRune(
				source.to_string_lossy().into_owned(),
			))
			.expect("reload Rune source");
		recv_viewport_until(&viewports, "second Rune source", |viewport| {
			viewport.status_message.as_deref() == Some("Rune source loaded")
		});
		type_ex_command(&input, "livecallback");
		recv_viewport_until(&viewports, "replacement Rune callback", |viewport| {
			viewport.status_message.as_deref() == Some("generation-two")
		});

		request_broken_rune_reload(&commands, &viewports, &source);
		assert_eq!(
			typed_rune_callback_outcome(&input, &viewports, "livecallback"),
			"generation-two",
			"a failed reload must keep the last good generation's callback"
		);

		commands
			.send(EditorCommand::UnloadRune(
				source.to_string_lossy().into_owned(),
			))
			.expect("unload Rune source");
		recv_viewport_until(&viewports, "Rune source unload", |viewport| {
			viewport.status_message.as_deref() == Some("Rune source unloaded")
		});
		type_ex_command(&input, "livecallback");
		recv_viewport_until(&viewports, "retired Rune command", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("Unknown command"))
		});

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(source);
	}

	/// How the control below loses `livecallback` before the failed reload.
	#[derive(Clone, Copy, Debug)]
	enum LostRuneCallback {
		/// The second generation never registers it.
		Omitted,
		/// The source is unloaded after the failed reload.
		Unloaded,
	}

	/// Control for the reload test's last-good check: with the same waits,
	/// a callback that is not retained ends in a refusal, not `generation-two`.
	#[test]
	fn a_lost_rune_callback_fails_the_last_good_check_after_a_failed_reload() {
		for lost in [LostRuneCallback::Omitted, LostRuneCallback::Unloaded] {
			let source = temp_path("rune-lost-callback", "rn");
			let write_source = |name: &str, result: &str| {
				fs::write(
					&source,
					format!(
						r#"
pub fn main(editor) {{
    baryon::command(editor, "{name}", |editor, args, bang| {{ "{result}" }});
}}
"#
					),
				)
				.expect("write Rune source");
			};
			let mut handle = EngineHandle::spawn(EngineConfig {
				init_script: Some(temp_path("rune-lost-callback-init", "rn")),
				..EngineConfig::default()
			});
			let commands = handle.command_sender();
			let input = handle.input_sender();
			let viewports = handle.take_viewports().expect("viewport receiver");
			commands
				.send(EditorCommand::Resize(80, 24))
				.expect("render engine");
			let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
			let load = |description: &str| {
				commands
					.send(EditorCommand::SourceRune(
						source.to_string_lossy().into_owned(),
					))
					.expect("source Rune");
				recv_viewport_until(&viewports, description, |viewport| {
					viewport.status_message.as_deref() == Some("Rune source loaded")
				});
			};

			write_source("livecallback", "generation-one");
			load("first Rune source");
			match lost {
				LostRuneCallback::Omitted => write_source("othercallback", "generation-two"),
				LostRuneCallback::Unloaded => write_source("livecallback", "generation-two"),
			}
			load("second Rune source");
			request_broken_rune_reload(&commands, &viewports, &source);
			if let LostRuneCallback::Unloaded = lost {
				commands
					.send(EditorCommand::UnloadRune(
						source.to_string_lossy().into_owned(),
					))
					.expect("unload Rune source");
				recv_viewport_until(&viewports, "Rune source unload", |viewport| {
					viewport.status_message.as_deref() == Some("Rune source unloaded")
				});
			}
			let outcome = typed_rune_callback_outcome(&input, &viewports, "livecallback");
			assert_ne!(outcome, "generation-two", "{lost:?}");
			assert!(
				outcome.starts_with("Unknown command"),
				"{lost:?}: {outcome}"
			);

			handle.shutdown().expect("join engine");
			let _ = fs::remove_file(source);
		}
	}

	#[test]
	fn rune_callback_defers_unloading_its_own_generation_until_return() {
		let init = temp_path("rune-self-unload", "rn");
		let path = init
			.to_string_lossy()
			.replace('\\', "\\\\")
			.replace('"', "\\\"");
		fs::write(
			&init,
			format!(
				r#"
pub fn main(editor) {{
    baryon::command(editor, "selfunload", |editor, args, bang| {{
        baryon::unload(editor, "{path}");
        "callback-returned"
    }});
}}
"#
			),
		)
		.expect("write self-unloading Rune source");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();

		type_ex_command(&input, "selfunload");
		recv_viewport_until(&viewports, "self-unloading callback return", |viewport| {
			viewport.status_message.as_deref() == Some("callback-returned")
		});
		type_ex_command(&input, "selfunload");
		recv_viewport_until(&viewports, "self-unloaded Rune command", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("Unknown command"))
		});

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn sourcing_the_configured_init_path_replaces_its_generation() {
		let init = temp_path("rune-init-identity", "rn");
		let write_init = |result: &str| {
			fs::write(
				&init,
				format!(
					r#"
pub fn main(editor) {{
    baryon::command(editor, "initidentity", |editor, args, bang| {{ "{result}" }});
}}
"#
				),
			)
			.expect("write configured Rune init");
		};
		write_init("initial-generation");
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		type_ex_command(&input, "initidentity");
		recv_viewport_until(&viewports, "initial init generation", |viewport| {
			viewport.status_message.as_deref() == Some("initial-generation")
		});

		write_init("replacement-generation");
		commands
			.send(EditorCommand::SourceRune(
				init.to_string_lossy().into_owned(),
			))
			.unwrap();
		recv_viewport_until(&viewports, "configured init replacement", |viewport| {
			viewport.status_message.as_deref() == Some("Rune source loaded")
		});
		type_ex_command(&input, "initidentity");
		recv_viewport_until(&viewports, "replacement init generation", |viewport| {
			viewport.status_message.as_deref() == Some("replacement-generation")
		});

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
	}

	#[test]
	fn stale_rune_compile_is_rejected_across_unload_and_same_path_request() {
		let configured_init = temp_path("rune-aba-init", "rn");
		let source = temp_path("rune-aba-source", "rn");
		let script = |result: &str, padding: usize| {
			let mut source = format!(
				r#"
pub fn main(editor) {{
    baryon::command(editor, "abacallback", |editor, args, bang| {{ "{result}" }});
}}
"#
			);
			source.push_str(&"// compile padding\n".repeat(padding));
			source
		};
		fs::write(&source, script("stale-generation", 50_000)).unwrap();
		let mut handle = EngineHandle::spawn(EngineConfig {
			init_script: Some(configured_init),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let input = handle.input_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands.send(EditorCommand::Resize(80, 24)).unwrap();
		let _ = viewports.recv_timeout(Duration::from_secs(10)).unwrap();
		let path = source.to_string_lossy().into_owned();
		commands
			.send(EditorCommand::SourceRune(path.clone()))
			.unwrap();
		commands
			.send(EditorCommand::UnloadRune(path.clone()))
			.unwrap();
		fs::write(&source, script("fresh-generation", 0)).unwrap();
		commands.send(EditorCommand::SourceRune(path)).unwrap();
		recv_viewport_until(&viewports, "fresh post-ABA source", |viewport| {
			viewport.status_message.as_deref() == Some("Rune source loaded")
		});
		type_ex_command(&input, "abacallback");
		recv_viewport_until(&viewports, "fresh post-ABA callback", |viewport| {
			viewport.status_message.as_deref() == Some("fresh-generation")
		});
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(source);
	}

	#[cfg(unix)]
	#[test]
	fn initial_file_error_wins_over_rune_init_output() {
		let init = temp_path("rune-init-priority", "rn");
		let loop_path = temp_path("rune-initial-symlink-loop", "txt");
		std::os::unix::fs::symlink(&loop_path, &loop_path).expect("create symlink loop");
		fs::write(
			&init,
			"pub fn main(editor) { println!(\"lower-priority init output\"); }",
		)
		.expect("write Rune init");
		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(loop_path.to_string_lossy().into_owned()),
			init_script: Some(init.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("render initialized engine");
		let viewport = viewports
			.recv_timeout(Duration::from_secs(10))
			.expect("viewport after failed initial load");
		assert_ne!(
			viewport.status_message.as_deref(),
			Some("lower-priority init output")
		);
		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(init);
		let _ = fs::remove_file(loop_path);
	}

	#[test]
	fn public_host_loads_and_projects_a_file() {
		let path = std::env::temp_dir().join(format!(
			"baryon-headless-{}-{}.txt",
			std::process::id(),
			SystemTime::now()
				.duration_since(UNIX_EPOCH)
				.expect("system clock")
				.as_nanos()
		));
		fs::write(&path, "alpha beta\n").expect("write fixture");

		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(path.to_string_lossy().into_owned()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("resize engine");

		let deadline = Instant::now() + Duration::from_secs(10);
		loop {
			let viewport = viewports
				.recv_timeout(deadline.saturating_duration_since(Instant::now()))
				.expect("projected viewport");
			let text = viewport
				.focused_pane()
				.expect("focused pane")
				.tokens
				.iter()
				.flat_map(|token| token.text.iter().copied())
				.collect::<Vec<_>>();
			if text == b"alpha beta\n" {
				break;
			}
			assert!(Instant::now() < deadline, "loaded viewport not projected");
		}

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(path);
	}

	#[test]
	fn saving_a_loaded_file_keeps_the_top_line_visible() {
		let path = std::env::temp_dir().join(format!(
			"baryon-save-top-line-{}-{}.txt",
			std::process::id(),
			SystemTime::now()
				.duration_since(UNIX_EPOCH)
				.expect("system clock")
				.as_nanos()
		));
		let source = b"first line\nsecond line\nthird line\n";
		fs::write(&path, source).expect("write fixture");

		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(path.to_string_lossy().into_owned()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("resize engine");
		recv_viewport_until(&viewports, "source text", |viewport| {
			visible_text(viewport) == source
		});

		commands.send(EditorCommand::WriteFile).expect("save file");
		let saved = recv_viewport_until(&viewports, "saved source text", |viewport| {
			viewport
				.status_message
				.as_deref()
				.is_some_and(|status| status.contains("written"))
		});
		assert_eq!(visible_text(&saved), source);

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(path);
	}

	#[test]
	fn public_host_edits_and_saves_an_unnamed_document() {
		let path = std::env::temp_dir().join(format!(
			"baryon-headless-unnamed-{}-{}.txt",
			std::process::id(),
			SystemTime::now()
				.duration_since(UNIX_EPOCH)
				.expect("system clock")
				.as_nanos()
		));
		let mut handle = EngineHandle::spawn(EngineConfig::default());
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("resize engine");

		let initial = viewports
			.recv_timeout(Duration::from_secs(2))
			.expect("initial unnamed viewport");
		assert_eq!(initial.file_name, None);
		assert_eq!(initial.file_size, 0);

		commands
			.send(EditorCommand::InsertText("hello from baryon".to_string()))
			.expect("edit unnamed document");
		let edited = viewports
			.recv_timeout(Duration::from_secs(2))
			.expect("edited unnamed viewport");
		let text = edited
			.focused_pane()
			.expect("focused unnamed pane")
			.tokens
			.iter()
			.flat_map(|token| token.text.iter().copied())
			.collect::<Vec<_>>();
		assert_eq!(text, b"hello from baryon");
		assert!(edited.is_dirty);

		commands
			.send(EditorCommand::WriteFile)
			.expect("try unnamed write");
		let deadline = Instant::now() + Duration::from_secs(2);
		let unnamed_write = loop {
			let viewport = viewports
				.recv_timeout(deadline.saturating_duration_since(Instant::now()))
				.expect("unnamed write response");
			if !viewport.busy {
				break viewport;
			}
		};
		assert_eq!(
			unnamed_write.status_message.as_deref(),
			Some("No file name")
		);

		let path_name = path.to_string_lossy().into_owned();
		commands
			.send(EditorCommand::WriteFileAs(path_name.clone()))
			.expect("write unnamed document as file");
		let deadline = Instant::now() + Duration::from_secs(2);
		let saved = loop {
			let viewport = viewports
				.recv_timeout(deadline.saturating_duration_since(Instant::now()))
				.expect("saved unnamed viewport");
			if !viewport.busy && viewport.file_name.as_deref() == Some(path_name.as_str()) {
				break viewport;
			}
		};
		assert_eq!(fs::read(&path).expect("read saved document"), text);
		assert!(!saved.is_dirty);

		handle.shutdown().expect("join engine");
		let _ = fs::remove_file(path);
	}

	#[test]
	fn saving_multiple_documents_keeps_their_cold_backings_isolated() {
		const LINE_COUNT: usize = 50_000;
		const TARGET_LINE: u64 = 40_000;
		const A_MARKER: &str = "AAAA-alpha-AAAA";
		const B_MARKER: &str = "BBBB-bravo-BBBB";

		let nonce = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.expect("system clock")
			.as_nanos();
		let temp = std::env::temp_dir();
		let path_a = temp.join(format!(
			"baryon-device-isolation-a-{}-{nonce}.txt",
			std::process::id()
		));
		let path_b = temp.join(format!(
			"baryon-device-isolation-b-{}-{nonce}.txt",
			std::process::id()
		));
		let contents_a = multi_extent_fixture(A_MARKER, LINE_COUNT);
		let contents_b = multi_extent_fixture(B_MARKER, LINE_COUNT);
		assert_eq!(contents_a.len(), contents_b.len());
		fs::write(&path_a, &contents_a).expect("write document A");
		fs::write(&path_b, &contents_b).expect("write document B");

		let path_a_name = path_a.to_string_lossy().into_owned();
		let path_b_name = path_b.to_string_lossy().into_owned();
		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(path_a_name.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(100, 30))
			.expect("resize engine");

		recv_viewport_until(&viewports, "document A to load", |viewport| {
			viewport.file_name.as_deref() == Some(path_a_name.as_str())
				&& visible_text(viewport)
					.windows(A_MARKER.len())
					.any(|window| window == A_MARKER.as_bytes())
		});
		commands
			.send(EditorCommand::WriteFile)
			.expect("save document A");
		recv_viewport_until(&viewports, "document A to save", |viewport| {
			viewport.file_name.as_deref() == Some(path_a_name.as_str())
				&& viewport
					.status_message
					.as_deref()
					.is_some_and(|status| status.contains("written"))
		});

		commands
			.send(EditorCommand::DocTabEdit(path_b_name.clone()))
			.expect("open document B");
		recv_viewport_until(&viewports, "document B to load", |viewport| {
			viewport.file_name.as_deref() == Some(path_b_name.as_str())
				&& visible_text(viewport)
					.windows(B_MARKER.len())
					.any(|window| window == B_MARKER.as_bytes())
		});
		commands
			.send(EditorCommand::WriteFile)
			.expect("save document B");
		recv_viewport_until(&viewports, "document B to save", |viewport| {
			viewport.file_name.as_deref() == Some(path_b_name.as_str())
				&& viewport
					.status_message
					.as_deref()
					.is_some_and(|status| status.contains("written"))
		});

		commands
			.send(EditorCommand::DocTabPrev)
			.expect("return to document A");
		recv_viewport_until(&viewports, "document A tab to reactivate", |viewport| {
			viewport.file_name.as_deref() == Some(path_a_name.as_str())
		});
		commands
			.send(EditorCommand::ScrollViewportToLine(DocLine::new(
				TARGET_LINE,
			)))
			.expect("read a cold extent from document A");
		let cold_a = recv_viewport_until(&viewports, "document A cold extent", |viewport| {
			if viewport.file_name.as_deref() != Some(path_a_name.as_str())
				|| viewport.viewport_start_line < DocLine::new(TARGET_LINE.saturating_sub(30))
			{
				return false;
			}
			let text = visible_text(viewport);
			text.windows(A_MARKER.len())
				.any(|window| window == A_MARKER.as_bytes())
				|| text
					.windows(B_MARKER.len())
					.any(|window| window == B_MARKER.as_bytes())
		});

		commands
			.send(EditorCommand::WriteFile)
			.expect("save document A after its cold read");
		recv_viewport_until(&viewports, "document A second save", |viewport| {
			viewport.file_name.as_deref() == Some(path_a_name.as_str())
				&& viewport
					.status_message
					.as_deref()
					.is_some_and(|status| status.contains("written"))
		});
		handle.shutdown().expect("join engine");

		assert!(
			visible_text(&cold_a)
				.windows(A_MARKER.len())
				.any(|window| window == A_MARKER.as_bytes()),
			"document A resolved bytes from another saved document"
		);
		assert_eq!(
			fs::read(&path_a).expect("read document A after second save"),
			contents_a,
			"saving A after a cold read must not write B's cached bytes into A"
		);

		let _ = fs::remove_file(path_a);
		let _ = fs::remove_file(path_b);
	}

	/// Opening a non-UTF-8 document and letting its semantic graft run must not
	/// change the document's bytes, and saving it must write the original bytes back.
	///
	/// The semantic pipeline used to send the reactor a `String::from_utf8_lossy` of
	/// the live bytes and graft the reactor's (lossy) bytes back in, so a latin-1 CSV
	/// was silently rewritten to U+FFFD and truncated — on screen and, on the next
	/// save, on disk.
	#[test]
	fn semantic_graft_preserves_a_non_utf8_document_on_screen_and_on_disk() {
		// A latin-1 CSV: "José" and "Zürich" are not valid UTF-8. `.csv` selects the
		// CSV provider, whose structural topology is what triggers the graft.
		let mut original = b"name,city\n".to_vec();
		original.extend_from_slice(b"Jos\xe9,Z\xfcrich\n");
		original.extend_from_slice(b"Ana,M\xe1laga\n");

		let nonce = SystemTime::now()
			.duration_since(UNIX_EPOCH)
			.expect("system clock")
			.as_nanos();
		let path = std::env::temp_dir().join(format!(
			"baryon-graft-non-utf8-{}-{nonce}.csv",
			std::process::id()
		));
		fs::write(&path, &original).expect("write non-UTF-8 csv");
		let path_name = path.to_string_lossy().into_owned();

		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(path_name.clone()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(100, 30))
			.expect("resize engine");

		// The corrupt bytes, had they been grafted: é -> U+FFFD, ü -> U+FFFD.
		let replacement = "\u{FFFD}".as_bytes();
		let names_a_row = |text: &[u8]| {
			text.windows(3).any(|w| w == b"Jos") && text.windows(2).any(|w| w == b"Z\xfc")
		};

		// Wait for the load, then drain refreshes through a settle window well past the
		// reactor's latency. Every loaded frame is checked: if the graft corrupts the
		// document, the frame it lands on carries U+FFFD and fails here immediately.
		recv_viewport_until(&viewports, "non-UTF-8 csv to load", |viewport| {
			viewport.file_name.as_deref() == Some(path_name.as_str())
				&& names_a_row(&visible_text(viewport))
		});
		let settle = Instant::now() + Duration::from_secs(2);
		while Instant::now() < settle {
			match viewports.recv_timeout(settle.saturating_duration_since(Instant::now())) {
				Ok(viewport) if viewport.file_name.as_deref() == Some(path_name.as_str()) => {
					let text = visible_text(&viewport);
					assert!(
						!text.windows(replacement.len()).any(|w| w == replacement),
						"semantic graft rewrote the on-screen bytes to U+FFFD"
					);
				}
				Ok(_) => {}
				Err(_) => break,
			}
		}

		commands
			.send(EditorCommand::WriteFile)
			.expect("save non-UTF-8 csv");
		recv_viewport_until(&viewports, "non-UTF-8 csv to save", |viewport| {
			viewport.file_name.as_deref() == Some(path_name.as_str())
				&& viewport
					.status_message
					.as_deref()
					.is_some_and(|status| status.contains("written"))
		});
		handle.shutdown().expect("join engine");

		assert_eq!(
			fs::read(&path).expect("read saved non-UTF-8 csv"),
			original,
			"saving a grafted non-UTF-8 document must write its original bytes"
		);
		let _ = fs::remove_file(path);
	}

	#[test]
	fn corrupt_startup_shadow_falls_back_to_an_editable_unnamed_document() {
		let path = std::env::temp_dir().join(format!(
			"baryon-headless-corrupt-shadow-{}-{}.txt",
			std::process::id(),
			SystemTime::now()
				.duration_since(UNIX_EPOCH)
				.expect("system clock")
				.as_nanos()
		));
		fs::write(&path, "original contents\n").expect("write original document");
		let shadow_dir = shadow_dir_for_path(&path).expect("shadow directory");
		fs::create_dir_all(&shadow_dir).expect("create corrupt shadow directory");
		fs::write(
			shadow_dir.join("manifest"),
			"version\t1\ncurrent_index\t0\nnext_generation_id\t1\ngeneration\t0\t0\tmissing\n",
		)
		.expect("write corrupt shadow manifest");

		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(path.to_string_lossy().into_owned()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("resize engine");

		let fallback = viewports
			.recv_timeout(Duration::from_secs(2))
			.expect("fallback viewport");
		assert_eq!(fallback.file_name, None);
		assert_eq!(fallback.file_size, 0);
		assert_eq!(
			fallback.status_message.as_deref(),
			Some("Shadow manifest missing original_path")
		);

		commands
			.send(EditorCommand::InsertText("editable fallback".to_string()))
			.expect("edit fallback document");
		let edited = viewports
			.recv_timeout(Duration::from_secs(2))
			.expect("edited fallback viewport");
		let text = edited
			.focused_pane()
			.expect("focused fallback pane")
			.tokens
			.iter()
			.flat_map(|token| token.text.iter().copied())
			.collect::<Vec<_>>();
		assert_eq!(text, b"editable fallback");

		handle.shutdown().expect("join engine");
		let _ = fs::remove_dir_all(shadow_dir);
		let _ = fs::remove_file(path);
	}

	#[test]
	fn dropping_a_host_never_waits_for_engine_threads() {
		let handle = EngineHandle::spawn(EngineConfig::default());
		let started = Instant::now();
		drop(handle);
		assert!(
			started.elapsed() < Duration::from_millis(100),
			"dropping an engine host must be non-blocking"
		);
	}

	#[test]
	fn dropping_a_host_preserves_unsaved_shadow_recovery() {
		let path = std::env::temp_dir().join(format!(
			"baryon-headless-shadow-{}-{}.txt",
			std::process::id(),
			SystemTime::now()
				.duration_since(UNIX_EPOCH)
				.expect("system clock")
				.as_nanos()
		));
		fs::write(&path, "Chase,Account,North\n".repeat(80)).expect("write fixture");

		let mut handle = EngineHandle::spawn(EngineConfig {
			initial_file: Some(path.to_string_lossy().into_owned()),
			..EngineConfig::default()
		});
		let commands = handle.command_sender();
		let viewports = handle.take_viewports().expect("viewport receiver");
		commands
			.send(EditorCommand::Resize(80, 24))
			.expect("resize engine");

		let deadline = Instant::now() + Duration::from_secs(10);
		loop {
			let viewport = viewports
				.recv_timeout(deadline.saturating_duration_since(Instant::now()))
				.expect("initial viewport");
			if viewport.focused_pane().is_some_and(|pane| {
				pane.tokens
					.iter()
					.any(|token| token.text.starts_with(b"Chase"))
			}) {
				break;
			}
		}

		commands
			.send(EditorCommand::SubstituteAll {
				pattern: "Chase".to_string(),
				replacement: "Bank".to_string(),
				range: CommandRange::WholeFile,
				flags: SubstituteFlags::default(),
			})
			.expect("substitute engine document");
		loop {
			let viewport = viewports
				.recv_timeout(deadline.saturating_duration_since(Instant::now()))
				.expect("substituted viewport");
			if viewport.focused_pane().is_some_and(|pane| {
				pane.tokens
					.iter()
					.any(|token| token.text.starts_with(b"Bank"))
			}) {
				break;
			}
		}

		drop(handle);
		while commands.refresh_for_test().is_ok() {
			assert!(
				Instant::now() < deadline,
				"engine did not terminate after dropping its host"
			);
			std::thread::yield_now();
		}

		let shadow = load_shadow_session(&path)
			.expect("load recovery shadow")
			.expect("abnormal host drop must preserve recovery shadow");
		discard_shadow_session(&shadow).expect("clean recovery shadow");
		let _ = fs::remove_file(path);
	}
}
