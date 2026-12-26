//! Thin Iced host for the headless libaryon engine.
//!
//! This deliberately owns no document state. The engine is authoritative; this
//! module only forwards portable input, coalesces projected viewports, and
//! renders the focused pane's projection: syntax, gutter, cursor, selection,
//! diagnostics, folds, engine-owned wrap rows and scrolling, and the minimap.

#[path = "editor/markdown_table.rs"]
mod markdown_table;
#[path = "editor/notebook_surface.rs"]
mod notebook_surface;

use crate::gui::plot_pane::{self, HostPlotState, PlotPaneMsg};
use crate::gui::{
	table::{Table, TableScroll},
	table_skin::{TableSkin, TableSkinCascade, TableSkinSpec},
};
use crate::plot::common::{PlotKernel, PlotRenderLayer, PlotWidget, ResolvedPlotSettings};
use crate::plot::composition::PlotComposition;
use crate::plot::spec::{Override, Presence};
use crate::plot::theme::PlotSettingsLayer;
use crate::result_artifact::ResultArtifact;
use crate::rune_view::{LocalViewIdentity, ViewContentKind, ViewPresentation};
#[cfg(feature = "toron")]
use crate::session_persistence::{
	self, DurableMeanings, RuntimeColours, RuntimeMeanings, SessionPersistenceError,
};
use iced::keyboard::{self, Key};
use iced::mouse;
use iced::widget::{
	Space, button, canvas, column, container, mouse_area, responsive, rich_text, row, span, stack,
	text,
};
use iced::{Background, Color, Element, Event, Length, Subscription, Task, Theme, event, time};
use libaryon::core::{CursorPosition, DocLine, PaneRect, Rgb, ViewId};
#[cfg(feature = "toron")]
use libaryon::core::{SavedSession, Writable};
use libaryon::engine::viewport_channel::{self, ViewportReceiver};
#[cfg(feature = "toron")]
use libaryon::engine::{ApplicationCheckpointWitness, ApplicationOwnerId, SessionCheckpointError};
use libaryon::engine::{
	EditorCommand, EditorMode, EngineConfig, EngineHandle, InputEvent, KeyCode, LanguageId,
	Modifiers,
};
use libaryon::engine::{
	HostEvent, HostPanelId, HostPanelPlacement, MinimapSnapshot, PaneDividerReservation,
	PaneDropEdge, PanelRevision, SplitDirection, UiPalette, VisualKind,
	minimap_click_viewport_start_line,
};
use libaryon::engine::{
	HostPanelGroupId, HostPanelGroupLayout, HostPanelGroupMember, HostPanelGroupShape,
};
use libaryon::svp::markdown_blocks::{
	ListMarker, MarkdownBlock, MarkdownInlineText, line_start_byte, parse_markdown_blocks,
};
use libaryon::svp::markdown_highlight::{MarkdownConstruct, markdown_construct_color};
use libaryon::svp::rust_highlight::{HighlightSpan, default_text_color};
use libaryon::uast::Viewport;
use libaryon::uast::projection::{
	MarkdownCellCodeVisibility, MarkdownCellIdentity, MarkdownCellPresentation, PaneDividerViewport,
};
use polars::frame::DataFrame;
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, mpsc::Receiver};
use std::time::Duration;

/// The single query-results surface. One stable identity reused for every run,
/// so results replace in place instead of opening a pane per query.
const RESULT_PANEL: HostPanelId = HostPanelId::new(1);
/// Migration tombstone for sessions written before PRODUCT-0075. No producer
/// may open this identity; restored occurrences are closed after meanings
/// reconciliation reaches a terminal outcome.
#[cfg(feature = "toron")]
const RETIRED_DASHBOARD_PANEL: HostPanelId = HostPanelId::new(2);
const DYNAMIC_VIEW_PANEL_BASE: u64 = 1_u64 << 63;

#[cfg(feature = "toron")]
type RuntimeDocumentBindings = (
	HashMap<libaryon::core::BufferId, libaryon::core::DocumentId>,
	HashMap<libaryon::core::DocumentId, libaryon::core::BufferId>,
);

fn rune_view_chrome_title(identity: &LocalViewIdentity, presentation: &ViewPresentation) -> String {
	match identity {
		LocalViewIdentity::Named(name) => name.clone(),
		LocalViewIdentity::Anonymous(position) => {
			let label = match &presentation.authored_title {
				Presence::Show(title) => title.as_str(),
				Presence::Inherit | Presence::Hide => &presentation.display_label,
			};
			format!("{label} {}", position + 1)
		}
	}
}

const INITIAL_COLUMNS: u16 = 120;
const INITIAL_ROWS: u16 = 40;
/// A visible, low-friction workspace drag handle. It also establishes the
/// natural home for pane titles and close buttons; those can grow here without
/// leaking pane chrome back into Polariton's old outer grid.
const PANE_HEADER_HEIGHT: f32 = 22.0;
/// Keep the leading drag target comfortably clickable without painting a grip
/// glyph. The tab-strip surface already distinguishes workspace chrome from
/// document content.
const PANE_DRAG_HANDLE_WIDTH: f32 = 30.0;
/// Maximum pixel distance from engine-published divider geometry at which a
/// press may become a resize. This narrows the engine's cell-quantized hit
/// rectangle; it never creates or widens one.
const DIVIDER_GRAB_PROXIMITY_PX: f32 = 10.0;
/// Pointer travel required before a pending press becomes a drag. This is
/// intentionally independent of divider candidacy: tuning drag feel must not
/// change how much live pane content is ambiguous.
const DRAG_ACTIVATION_DEADBAND_PX: f32 = 8.0;
const DOUBLE_CLICK_INTERVAL: Duration = Duration::from_millis(500);
/// A plot needs more room than a tabular result, but remains a document block
/// rather than a workspace pane. Width stays responsive to the preview.
const NOTEBOOK_PLOT_HEIGHT: f32 = 360.0;
/// Proportional face for prose. Markdown preview is the one surface that is not
/// a grid of cells, so it does not use the editor's monospace font.
const HEADING_FONT: iced::Font = iced::Font {
	weight: iced::font::Weight::Bold,
	..iced::Font::DEFAULT
};
const MARKDOWN_BODY_SIZE: f32 = 17.0;
const MARKDOWN_BODY_LINE_HEIGHT: f32 = 24.0;
/// Horizontal step per list nesting level.
const MARKDOWN_LIST_INDENT: f32 = 20.0;

/// The registered application monospace font. Named explicitly (rather than
/// `Font::MONOSPACE`, which resolves to the platform default) so
/// `metrics::CELL_WIDTH` describes the same glyphs on every machine.
const EDITOR_FONT: iced::Font = iced::Font::with_name("DejaVu Sans Mono");

/// Shared text geometry. Layout (`view`), click mapping, scroll conversion,
/// and cell-grid sizing must all agree on these values, so they live in one
/// place. `CELL_WIDTH` is an estimate of `EDITOR_FONT`'s advance at
/// `TEXT_SIZE`; exact per-glyph metrics arrive with the custom
/// `advanced::Widget`, until then click columns can drift on very long lines.
mod metrics {
	pub const TEXT_SIZE: f32 = 15.0;
	pub const CELL_WIDTH: f32 = 9.6;
	pub const LINE_HEIGHT: f32 = 22.0;
	pub const GUTTER_WIDTH: f32 = 54.0;
}

fn viewport_cells(size: iced::Size) -> (u16, u16) {
	let columns = (size.width / metrics::CELL_WIDTH)
		.floor()
		.clamp(1.0, u16::MAX as f32) as u16;
	let rows = (size.height / metrics::LINE_HEIGHT)
		.floor()
		.clamp(1.0, u16::MAX as f32) as u16;
	(columns, rows)
}

#[derive(Clone, Copy)]
pub enum PaneTabAction {
	NewPane(SplitDirection),
	NewTab,
}

#[derive(Clone)]
pub enum EditorMsg {
	EngineReady,
	CursorBlinkTick(time::Instant),
	BusySpinnerTick(time::Instant),
	WindowFocused(bool),
	ActivateDocTab {
		pane_id: libaryon::core::PaneId,
		view_id: ViewId,
	},
	CloseDocTab {
		pane_id: libaryon::core::PaneId,
		view_id: ViewId,
	},
	PaneTabAction {
		pane_id: libaryon::core::PaneId,
		action: PaneTabAction,
	},
	HostPlot {
		panel_id: HostPanelId,
		message: PlotPaneMsg,
	},
	Input(InputEvent),
	Paste(String),
	Scroll(i32),
	MinimapGoto {
		pane_id: libaryon::core::PaneId,
		line: DocLine,
	},
	UastGraphNode {
		inspector_view_id: ViewId,
		selection: libaryon::uast::UastGraphSelection,
	},
	/// Editor-local pointer motion from the workspace mouse_area.
	PointerMoved(iced::Point),
	/// Raw window-space pointer motion from the root subscription. Reaches us
	/// even while a table/plot widget captures its own move events, but in
	/// window coordinates — converted to editor-local via `pointer_offset`.
	RawCursorMoved(iced::Point),
	Click,
	/// Pointer released; ends a divider drag.
	Release,
	/// A pane header captured the press. Header-local handling is important:
	/// native table/plot widgets may capture pointer events before the
	/// workspace-wide mouse area sees them.
	PaneDragStarted(libaryon::core::PaneId),
	/// A message from one inline notebook plot. Identity keeps interactive
	/// state local to its cell rather than leaking into a host panel.
	NotebookPlot {
		identity: MarkdownCellIdentity,
		message: crate::gui::messages::PlotMessage,
	},
	HostTableSelection {
		panel_id: HostPanelId,
		event: crate::gui::table::TableSelectionEvent,
	},
	NotebookTableSelection {
		identity: MarkdownCellIdentity,
		event: crate::gui::table::TableSelectionEvent,
	},
	HostTableRebuilt {
		panel_id: HostPanelId,
		completion: crate::selection::TableRebuildCompletion,
	},
	NotebookTableRebuilt {
		identity: MarkdownCellIdentity,
		completion: crate::selection::TableRebuildCompletion,
	},
}

#[cfg(feature = "toron")]
#[derive(Clone, Debug)]
pub(crate) enum PlotWritebackGesture {
	Preview {
		panel_id: HostPanelId,
		key: crate::presentation_registry::SettingKey,
		value: String,
	},
	Commit {
		panel_id: HostPanelId,
		key: crate::presentation_registry::SettingKey,
		displayed_pane_value: Option<String>,
	},
	Reset {
		panel_id: HostPanelId,
		key: crate::presentation_registry::SettingKey,
	},
	Cancel {
		panel_id: HostPanelId,
	},
}

#[cfg(feature = "toron")]
#[derive(Clone)]
pub(crate) struct PlotWritebackContext {
	pub(crate) attachment: crate::presentation_registry::PlotSourceAttachment,
	pub(crate) settings: crate::plot::theme::PlotSettings,
	pub(crate) drafts: std::collections::HashMap<crate::presentation_registry::SettingKey, String>,
}

#[derive(Clone)]
struct EngineWake {
	id: usize,
	receiver: Arc<Mutex<Option<iced::futures::channel::mpsc::UnboundedReceiver<()>>>>,
}

impl PartialEq for EngineWake {
	fn eq(&self, other: &Self) -> bool {
		self.id == other.id
	}
}

impl Eq for EngineWake {}

impl Hash for EngineWake {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.id.hash(state);
	}
}

fn engine_wake_stream(wake: &EngineWake) -> iced::futures::stream::BoxStream<'static, ()> {
	use iced::futures::StreamExt;
	wake.receiver
		.lock()
		.expect("engine wake receiver mutex poisoned")
		.take()
		.map_or_else(
			|| iced::futures::stream::pending().boxed(),
			iced::futures::StreamExt::boxed,
		)
}

/// An authoritative document snapshot requested specifically for execution.
///
/// Unlike [`CodeEditor::cached_content`], this text was read by the engine
/// after every input event that preceded the user's Run command.
pub struct ExecutionSnapshot {
	pub buffer_id: libaryon::core::BufferId,
	pub state_id: libaryon::core::StateId,
	pub text: String,
}

#[derive(Clone, Copy)]
enum TextQuery {
	Cache,
	Execution(u64),
}

const CURSOR_BLINK_INTERVAL: time::Duration = time::Duration::from_millis(500);
const CURSOR_BLINK_TICK: time::Duration = time::Duration::from_millis(125);
const BUSY_SPINNER_INTERVAL: time::Duration = time::Duration::from_millis(80);

struct CursorBlink {
	last_activity: time::Instant,
	now: time::Instant,
	window_focused: bool,
}

impl CursorBlink {
	fn new() -> Self {
		let now = time::Instant::now();
		Self {
			last_activity: now,
			now,
			window_focused: true,
		}
	}

	fn note_activity(&mut self, now: time::Instant) {
		self.last_activity = now;
		self.now = now;
	}

	fn advance(&mut self, now: time::Instant) {
		self.now = now;
	}

	fn set_window_focused(&mut self, focused: bool, now: time::Instant) {
		self.window_focused = focused;
		self.note_activity(now);
	}

	fn visible(&self) -> bool {
		if !self.window_focused {
			return true;
		}
		let elapsed = self
			.now
			.checked_duration_since(self.last_activity)
			.unwrap_or_default();
		(elapsed.as_millis() / CURSOR_BLINK_INTERVAL.as_millis()).is_multiple_of(2)
	}
}

struct BusySpinner {
	phase: usize,
	last_tick: time::Instant,
}

impl BusySpinner {
	fn new() -> Self {
		Self {
			phase: 0,
			last_tick: time::Instant::now(),
		}
	}

	fn restart(&mut self, now: time::Instant) {
		self.phase = 0;
		self.last_tick = now;
	}

	fn advance(&mut self, now: time::Instant) {
		let elapsed = now
			.checked_duration_since(self.last_tick)
			.unwrap_or_default();
		let steps = elapsed.as_millis() / BUSY_SPINNER_INTERVAL.as_millis();
		if steps > 0 {
			self.phase = self.phase.wrapping_add(steps as usize);
			self.last_tick = now;
		}
	}
}

/// Long-lived owner of Polariton's libaryon session.
pub struct CodeEditor {
	engine: Option<EngineHandle>,
	commands: libaryon::engine::CommandSender,
	input: libaryon::engine::InputSender,
	/// Ordered, never coalesced; see `take_host_events`.
	engine_events: Receiver<HostEvent>,
	/// Latest-wins, like the engine's own stream, so a stalled update path
	/// holds one projection rather than every one since it stalled.
	engine_viewports: ViewportReceiver,
	engine_wake: EngineWake,
	viewport: Option<Viewport>,
	/// Latest complete text snapshot for each buffer the host has observed.
	/// Keeping these attributed prevents a focus projection for one pane from
	/// being paired with a still-in-flight text reply from another.
	document_texts: HashMap<libaryon::core::BufferId, String>,
	/// Generation paired atomically with each cached document snapshot.
	document_state_ids: HashMap<libaryon::core::BufferId, libaryon::core::StateId>,
	/// Exact acknowledgements for source-writeback transactions. AppState drains
	/// these after each editor poll; unlike viewports they are never coalesced.
	document_edit_results: VecDeque<libaryon::engine::DocumentEditResult>,
	#[cfg(feature = "toron")]
	plot_writeback_gestures: VecDeque<PlotWritebackGesture>,
	/// Buffers still projected by the engine. Historical view-panel mappings do
	/// not establish this liveness fact.
	live_buffer_ids: std::collections::HashSet<libaryon::core::BufferId>,
	/// The exact view identities produced by the latest successful compilation
	/// of each live Rune buffer. Unlike `view_panel_ids`, this set is replaced.
	current_rune_view_identities:
		HashMap<libaryon::core::BufferId, std::collections::HashSet<LocalViewIdentity>>,
	/// Queries and input share one engine FIFO. Retaining the matching host
	/// intent lets a Run-specific reply bypass the eventually-consistent cache.
	text_queries: VecDeque<TextQuery>,
	next_execution_query: u64,
	execution_snapshots: HashMap<u64, ExecutionSnapshot>,
	cursor_blink: CursorBlink,
	busy_spinner: BusySpinner,
	/// Input was forwarded after the pending text query was issued, so the
	/// in-flight reply is already stale and another query must follow it.
	content_dirty: bool,
	last_pointer: Option<iced::Point>,
	/// Last file-tree or Git-status row pressed, used to reproduce Baryon's
	/// deliberate same-pane, same-row double-click contract.
	last_navigation_click: Option<(libaryon::core::PaneId, DocLine, time::Instant)>,
	/// Latest raw window-space cursor, from the root subscription.
	last_raw_window: Option<iced::Point>,
	/// window_coord - editor_local_coord, learned whenever both the mouse_area
	/// and the subscription report the same move. Lets subscription-only motion
	/// (over a capturing widget) be converted back to editor-local space, so
	/// `last_pointer` is always one coordinate system.
	pointer_offset: Option<iced::Vector>,
	/// Latest engine status line (`:w` outcomes, search wraps, command
	/// errors). Retained until the next forwarded input, vim-style: each
	/// command's outcome replaces the previous one.
	status_message: Option<String>,
	selection_status_message: Option<String>,
	/// The engine accepted `:q` and has emitted its final viewport. Further
	/// editor traffic must stay local while the application closes its window.
	quit_requested: bool,
	quit_notified: bool,
	/// Table presentation remains Polariton-owned even when the table lives in
	/// a Baryon-managed HostPanel.
	show_column_types: bool,
	panels: PanelRegistry,
	selection_contexts: crate::selection::SelectionContexts,
	pending_selection_tasks: Vec<Task<EditorMsg>>,
	result_panel_input: crate::selection::InputIdentity,
	#[cfg(feature = "toron")]
	rune_input_identities: HashMap<
		(
			libaryon::core::BufferId,
			crate::rune_relation_envelope::RelationLineage,
		),
		crate::selection::InputIdentity,
	>,
	notebook_input_identities: HashMap<MarkdownCellIdentity, crate::selection::InputIdentity>,
	/// Session-local realization of semantic view identities. Dynamic ids live
	/// in the upper half of the namespace; fixed application panels stay below.
	///
	/// PRODUCT-0061's cross-owner checkpoint witness depends on this mapping
	/// being append-only: removing, recycling, or rebinding an existing entry
	/// can preserve the same ID census while changing its meaning. Stale entries
	/// therefore remain until a stronger relational witness supersedes that
	/// record.
	view_panel_ids: HashMap<(libaryon::core::BufferId, LocalViewIdentity), HostPanelId>,
	next_view_panel_id: u64,
	/// Placement identity is producer-scoped and intentionally separate from
	/// semantic view-panel identity.
	view_group_ids: HashMap<libaryon::core::BufferId, HostPanelGroupId>,
	next_view_group_id: u64,
	/// Decoded application meanings remain inert until the first complete saved
	/// projection can join all three relations atomically.
	#[cfg(feature = "toron")]
	pending_session_meanings: Option<DurableMeanings>,
	#[cfg(feature = "toron")]
	restored_colour_meanings: Option<RuntimeColours>,
	#[cfg(feature = "toron")]
	session_restore_error: Option<String>,
	/// Legacy dashboard views already queued for ordinary engine closure. The
	/// set suppresses duplicate close traffic while a projection is catching up.
	#[cfg(feature = "toron")]
	retired_dashboard_closures:
		std::collections::HashSet<(libaryon::core::PaneId, libaryon::core::ViewId)>,
	/// Monotonic revision for the results panel, so each run supersedes the
	/// last.
	result_revision: u64,
	/// Divider drag in progress, if any.
	drag: Option<DividerDrag>,
	/// A press close enough to an engine-published divider to become a resize.
	/// Until pointer travel crosses the drag deadband, release resolves it as
	/// an ordinary click at `origin`.
	divider_candidate: Option<DividerCandidate>,
	/// Workspace pane rearrangement in progress. The engine receives one drop
	/// command on release; it remains the sole owner of the split tree.
	pane_drag: Option<PaneDrag>,
	/// Output state belongs to the native notebook preview, keyed by the
	/// engine-projected identity of its Markdown fence.
	notebook_outputs: HashMap<MarkdownCellIdentity, NotebookCellOutput>,
	/// Successful SQL results are execution state, not presentation state.
	/// A cell with `output=none` must still be addressable by a later Rune cell.
	notebook_cell_data: HashMap<MarkdownCellIdentity, Arc<ResultArtifact>>,
	/// Parsed Markdown structure per previewed source buffer. `view` runs on
	/// every frame while the source text only changes with a projection, so
	/// parsing happens when a viewport arrives and the result is reused.
	preview_blocks: HashMap<libaryon::core::BufferId, CachedPreviewBlocks>,
}

struct CachedPreviewBlocks {
	source_digest: u64,
	blocks: Vec<MarkdownBlock>,
}

#[cfg(feature = "toron")]
#[derive(Debug)]
pub(crate) enum PolaritonCheckpointError {
	NotReady(&'static str),
	Persistence(SessionPersistenceError),
	Engine(SessionCheckpointError),
}

#[cfg(feature = "toron")]
impl PolaritonCheckpointError {
	#[cfg(toron_local)]
	pub(crate) fn is_stale(&self) -> bool {
		matches!(
			self,
			Self::Engine(SessionCheckpointError::StaleApplicationSnapshot(_))
		)
	}
}

#[cfg(feature = "toron")]
impl std::fmt::Display for PolaritonCheckpointError {
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::NotReady(reason) => formatter.write_str(reason),
			Self::Persistence(error) => error.fmt(formatter),
			Self::Engine(error) => error.fmt(formatter),
		}
	}
}

#[cfg(feature = "toron")]
impl std::error::Error for PolaritonCheckpointError {
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Persistence(error) => Some(error),
			Self::Engine(error) => Some(error),
			Self::NotReady(_) => None,
		}
	}
}

/// A runnable fenced SQL cell selected by the engine's cursor projection.
pub struct MarkdownCellExecution {
	pub identity: MarkdownCellIdentity,
	pub presentation: MarkdownCellPresentation,
	pub language_id: String,
	pub code: String,
	/// One-based source-document line where `code` begins.
	pub source_start_line: usize,
}

enum NotebookCellOutput {
	Running,
	Table(TableArtifact),
	Plot { surface: Box<NotebookPlotSurface> },
	Failed(String),
}

/// Native interaction state for a plot embedded in the Markdown preview.
/// It deliberately shares the existing plot kernel and settings model with
/// host-panel plots, but has its own identity and hover state.
struct NotebookPlotSurface {
	composition: PlotComposition,
	kernel: Arc<dyn PlotKernel + Send + Sync>,
	settings: ResolvedPlotSettings,
	settings_model: crate::plot::theme::PlotSettings,
	hovered_info: Option<String>,
	structured_hit: Option<crate::plot::common::PlotHit>,
	render_revision: u64,
	raster_coordinator: crate::plot::raster::RasterCoordinator,
	viewport_motion: crate::plot::common::ViewportMotion,
	viewport_stamp: crate::plot::common::ViewportStamp,
	recipe: Option<crate::plot::recipe::PlotRecipe>,
	publication: Option<crate::selection::Publication>,
	selection_revision: crate::selection::SelectionRevision,
	displayed_selection_revision: crate::selection::SelectionRevision,
	displayed_filter_predicate: crate::selection::Predicate,
	selection_display: crate::selection::SelectionDisplay,
	surface_incarnation: crate::selection::SurfaceIncarnation,
	selection_predicate: crate::selection::Predicate,
	emphasis_anchors: Vec<Arc<dyn crate::plot::common::EmphasisAnchor>>,
	composite_emphasis: Option<Arc<crate::plot::common::CompositeEmphasisProjection>>,
	selection_axis_fields: crate::selection::SelectionAxisFields,
}

const VIEWPORT_QUIET_SETTLE: std::time::Duration = std::time::Duration::from_millis(150);

#[cfg(test)]
mod product_0156_notebook_tests {
	use super::*;

	#[test]
	fn product_0156_notebook_actions_are_pane_only_and_idempotent() {
		use crate::plot::series::SeriesVisibilityAction;
		let frame =
			polars::df!("series" => ["a", "b"], "x" => [0.0, 1.0], "y" => [0.0, 1.0]).unwrap();
		let kernel: Arc<dyn PlotKernel + Send + Sync> =
			Arc::new(crate::plot::kernels::line::LinePlotKernel::new(Arc::new(
				crate::plot::kernels::line::prepare_line_data(&frame, "series", "x", "y"),
			)));
		let ids = kernel.series_identities();
		let mut surface = NotebookPlotSurface::new(
			PlotComposition::single(crate::plot::core::PlotType::Line),
			kernel,
		);
		let revision = surface.render_revision;
		let hide = || {
			crate::gui::messages::PlotMessage::SeriesVisibility(SeriesVisibilityAction::Hide(
				ids[0].clone(),
			))
		};
		surface.update(hide());
		assert_eq!(surface.render_revision, revision + 1);
		assert!(surface.settings.hidden_series.contains(&ids[0]));
		surface.update(hide());
		assert_eq!(surface.render_revision, revision + 1);
		surface.update(crate::gui::messages::PlotMessage::SeriesVisibility(
			SeriesVisibilityAction::RestoreAll,
		));
		assert!(matches!(
			surface.settings_model.pane_override.hidden_series,
			crate::plot::spec::Override::Inherit
		));
	}
}

impl NotebookPlotSurface {
	fn new(composition: PlotComposition, kernel: Arc<dyn PlotKernel + Send + Sync>) -> Self {
		let settings_model = crate::plot::theme::PlotSettings::default();
		let settings = settings_model.resolve();
		Self {
			composition,
			kernel,
			settings,
			settings_model,
			hovered_info: None,
			structured_hit: None,
			render_revision: 0,
			raster_coordinator: crate::plot::raster::RasterCoordinator::new(),
			viewport_motion: crate::plot::common::ViewportMotion::Settled,
			viewport_stamp: crate::plot::common::ViewportStamp::mint(),
			recipe: None,
			publication: None,
			selection_revision: crate::selection::SelectionRevision::ZERO,
			displayed_selection_revision: crate::selection::SelectionRevision::ZERO,
			displayed_filter_predicate: crate::selection::Predicate::default(),
			selection_display: crate::selection::SelectionDisplay::Ready,
			surface_incarnation: crate::selection::SurfaceIncarnation::mint(),
			selection_predicate: crate::selection::Predicate::default(),
			emphasis_anchors: Vec::new(),
			composite_emphasis: None,
			selection_axis_fields: crate::selection::SelectionAxisFields::default(),
		}
	}

	fn new_with_recipe(
		composition: PlotComposition,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		recipe: crate::plot::recipe::PlotRecipe,
	) -> Self {
		let mut surface = Self::new(composition, kernel);
		if recipe.artifact.input_identity_is_bound() {
			surface.selection_axis_fields = crate::selection::SelectionAxisFields::from_recipe(
				&recipe,
				surface.kernel.as_ref(),
			);
			surface.publication = Some(recipe.publication);
		}
		surface.recipe = Some(recipe);
		surface
	}

	fn update(
		&mut self,
		message: crate::gui::messages::PlotMessage,
	) -> Option<crate::plot::raster::RasterJob> {
		match message {
			crate::gui::messages::PlotMessage::SelectionRequested { .. }
			| crate::gui::messages::PlotMessage::SelectionStarted
			| crate::gui::messages::PlotMessage::SelectionRefused(_) => {}
			crate::gui::messages::PlotMessage::SeriesVisibility(action) => {
				let mut hidden = self.settings.hidden_series.clone();
				if hidden.apply(&action, &self.kernel.series_identities()) {
					self.settings_model.pane_override.hidden_series = if hidden.is_empty() {
						crate::plot::spec::Override::Inherit
					} else {
						crate::plot::spec::Override::Set(hidden)
					};
					self.settings = self.settings_model.resolve();
					self.structured_hit = None;
					self.hovered_info = None;
					self.render_revision = self.render_revision.wrapping_add(1);
				}
			}
			crate::gui::messages::PlotMessage::SelectionRebuilt(completion) => {
				let expected = crate::selection::RebuildStamp {
					publication: self.publication?,
					surface_incarnation: self.surface_incarnation,
					selection_revision: self.selection_revision,
				};
				if completion.stamp == expected {
					self.selection_display = crate::selection::SelectionDisplay::Ready;
					self.render_revision = self.render_revision.wrapping_add(1);
					let predicate = completion.predicate;
					if let Ok(kernel) = completion.result {
						self.kernel = kernel;
						self.settings_model.pane_override.hidden_series =
							crate::plot::spec::Override::Inherit;
						self.settings = self.settings_model.resolve();
						self.displayed_selection_revision = self.selection_revision;
						self.displayed_filter_predicate = predicate;
						let emphasis = crate::plot::common::project_selection_emphasis(
							self.kernel.as_ref(),
							&self.selection_predicate,
							&self.selection_axis_fields,
						);
						self.emphasis_anchors = emphasis.anchors;
						self.composite_emphasis = emphasis.composite;
						self.selection_display = crate::selection::SelectionDisplay::Ready;
						self.viewport_stamp = self.viewport_stamp.next();
						self.viewport_motion = crate::plot::common::ViewportMotion::Settled;
						self.raster_coordinator.invalidate();
					}
				}
			}
			crate::gui::messages::PlotMessage::UpdateStructuredHit { hit, hover } => {
				self.structured_hit = hit;
				self.hovered_info = hover;
			}
			crate::gui::messages::PlotMessage::RasterRequested(wants) => {
				return self.raster_coordinator.request(wants);
			}
			crate::gui::messages::PlotMessage::RasterCompleted(completion) => {
				let update = self.raster_coordinator.complete(completion);
				if update.published {
					self.render_revision = self.render_revision.wrapping_add(1);
				}
				return update.next_job;
			}
			crate::gui::messages::PlotMessage::ToggleSettingsInspector => {
				// Notebook plots do not render the host-panel inspector control.
			}
			crate::gui::messages::PlotMessage::SettingChanged(..)
			| crate::gui::messages::PlotMessage::SettingSubmitted(..)
			| crate::gui::messages::PlotMessage::SettingReset(_)
			| crate::gui::messages::PlotMessage::CancelSettingPreview => {
				// PRODUCT-0142 explicitly refuses notebook-cell span rebasing.
			}
			crate::gui::messages::PlotMessage::ViewportStarted(stamp) => {
				if stamp == self.viewport_stamp.next() {
					self.viewport_stamp = stamp;
					self.viewport_motion = crate::plot::common::ViewportMotion::Moving;
					self.hovered_info = None;
					self.render_revision = self.render_revision.wrapping_add(1);
				}
			}
			crate::gui::messages::PlotMessage::ViewportChanged { stamp, domains, .. } => {
				if stamp == self.viewport_stamp.next() {
					self.viewport_stamp = stamp;
					self.settings_model.pane_override.domains =
						crate::plot::spec::Override::Set(domains);
					self.settings = self.settings_model.resolve();
					self.viewport_motion = crate::plot::common::ViewportMotion::Moving;
					self.hovered_info = None;
					self.render_revision = self.render_revision.wrapping_add(1);
				}
			}
			crate::gui::messages::PlotMessage::ViewportReset(stamp) => {
				if stamp == self.viewport_stamp.next() {
					self.settings_model.pane_override.domains =
						crate::plot::spec::Override::Inherit;
					self.settings = self.settings_model.resolve();
					self.viewport_stamp = stamp.next();
					self.viewport_motion = crate::plot::common::ViewportMotion::Settled;
					self.hovered_info = None;
					self.render_revision = self.render_revision.wrapping_add(1);
				}
			}
			crate::gui::messages::PlotMessage::ViewportSettled(stamp) => {
				if stamp == self.viewport_stamp {
					self.viewport_stamp = stamp.next();
					self.viewport_motion = crate::plot::common::ViewportMotion::Settled;
					self.render_revision = self.render_revision.wrapping_add(1);
				}
			}
		}
		None
	}

	fn begin_selection_rebuild(
		&mut self,
		revision: crate::selection::SelectionRevision,
		predicate: crate::selection::Predicate,
	) -> Option<crate::selection::SelectionRebuildJob> {
		if self.selection_display == crate::selection::SelectionDisplay::Ready
			&& predicate == self.displayed_filter_predicate
		{
			self.selection_revision = revision;
			self.displayed_selection_revision = revision;
			return None;
		}
		let recipe = self.recipe.clone()?;
		let publication = self.publication?;
		self.selection_revision = revision;
		self.selection_display = crate::selection::SelectionDisplay::Pending;
		self.render_revision = self.render_revision.wrapping_add(1);
		Some(crate::selection::SelectionRebuildJob {
			stamp: crate::selection::RebuildStamp {
				publication,
				surface_incarnation: self.surface_incarnation,
				selection_revision: revision,
			},
			recipe,
			predicate,
		})
	}
}

#[derive(Clone, Copy)]
struct DividerDrag {
	before: libaryon::core::PaneId,
	after: libaryon::core::PaneId,
	axis: SplitDirection,
	/// Distance from the grabbed point to the boundary, so the divider tracks
	/// the cursor instead of jumping to it.
	grab_offset: u32,
}

#[derive(Clone, Copy)]
struct DividerCandidate {
	divider: PaneDividerViewport,
	origin: iced::Point,
}

fn distance_to_interval(value: f32, start: f32, extent: f32) -> f32 {
	if extent <= 0.0 {
		return (value - start).abs();
	}
	let end = start + extent;
	if value < start {
		start - value
	} else if value > end {
		value - end
	} else {
		0.0
	}
}

fn divider_visual_distance_px(divider: &PaneDividerViewport, point: iced::Point) -> f32 {
	let visual = pane_pixel_rect(divider.visual_rect);
	match divider.axis {
		SplitDirection::Vertical => distance_to_interval(point.x, visual.x, visual.width),
		SplitDirection::Horizontal => distance_to_interval(point.y, visual.y, visual.height),
	}
}

fn divider_press_is_candidate(
	divider: &PaneDividerViewport,
	point: iced::Point,
	proximity: f32,
) -> bool {
	let column = (point.x.max(0.0) / metrics::CELL_WIDTH) as u32;
	let row = (point.y.max(0.0) / metrics::LINE_HEIGHT) as u32;
	let hit = divider.hit_rect;
	column >= hit.screen_col.get()
		&& column < hit.right().get()
		&& row >= hit.screen_row.get()
		&& row < hit.bottom().get()
		&& divider_visual_distance_px(divider, point) <= proximity
}

fn divider_candidate_at(
	dividers: &[PaneDividerViewport],
	point: iced::Point,
	proximity: f32,
) -> Option<PaneDividerViewport> {
	dividers
		.iter()
		.find(|divider| divider_press_is_candidate(divider, point, proximity))
		.copied()
}

/// Exact pixel region in which the coarse engine hit rectangle and the GUI's
/// proximity rule agree. This is also the rendered pointer affordance: the
/// resize cursor must describe the same region that a press can activate.
fn divider_candidate_rect_px(divider: &PaneDividerViewport, proximity: f32) -> iced::Rectangle {
	let hit = pane_pixel_rect(divider.hit_rect);
	let visual = pane_pixel_rect(divider.visual_rect);
	match divider.axis {
		SplitDirection::Vertical => {
			let start = hit.x.max(visual.x - proximity);
			let end = (hit.x + hit.width).min(visual.x + visual.width + proximity);
			iced::Rectangle {
				x: start,
				y: hit.y,
				width: (end - start).max(0.0),
				height: hit.height,
			}
		}
		SplitDirection::Horizontal => {
			let start = hit.y.max(visual.y - proximity);
			let end = (hit.y + hit.height).min(visual.y + visual.height + proximity);
			iced::Rectangle {
				x: hit.x,
				y: start,
				width: hit.width,
				height: (end - start).max(0.0),
			}
		}
	}
}

fn drag_activation_reached(origin: iced::Point, pointer: iced::Point, deadband: f32) -> bool {
	(pointer.x - origin.x).hypot(pointer.y - origin.y) >= deadband
}

fn divider_drag_from_candidate(candidate: DividerCandidate) -> DividerDrag {
	let boundary = match candidate.divider.axis {
		SplitDirection::Vertical => candidate.divider.visual_rect.screen_col.get(),
		SplitDirection::Horizontal => candidate.divider.visual_rect.screen_row.get(),
	};
	let (column, row) = CodeEditor::cell_at(candidate.origin);
	let position = match candidate.divider.axis {
		SplitDirection::Vertical => column,
		SplitDirection::Horizontal => row,
	};
	DividerDrag {
		before: candidate.divider.before,
		after: candidate.divider.after,
		axis: candidate.divider.axis,
		grab_offset: position.saturating_sub(boundary),
	}
}

#[derive(Clone, Copy)]
struct PaneDrag {
	source: libaryon::core::PaneId,
	origin: iced::Point,
	target: Option<(libaryon::core::PaneId, PaneDropEdge)>,
}

impl CodeEditor {
	#[cfg(test)]
	pub fn new(text: &str) -> Self {
		Self::spawn(
			EngineConfig {
				divider_reservation: PaneDividerReservation::NONE,
				..EngineConfig::default()
			},
			Some(text),
		)
	}

	/// Start an embedded editor whose durable settings live alongside the
	/// Polariton application configuration.
	pub fn new_with_init(
		text: &str,
		divider_reservation: PaneDividerReservation,
		init_script: Option<std::path::PathBuf>,
		viewport: iced::Size,
	) -> Self {
		Self::spawn(
			polariton_engine_config(
				None,
				divider_reservation,
				init_script,
				Some(viewport_cells(viewport)),
			),
			Some(text),
		)
	}

	/// Start directly on a real file. Unlike [`Self::new`], this leaves
	/// Libaryon's startup document intact so it retains path identity,
	/// language detection, reload, save, and recovery behavior.
	#[cfg(test)]
	pub fn open_initial_file(path: String) -> Self {
		Self::spawn(
			EngineConfig {
				initial_file: Some(path),
				divider_reservation: PaneDividerReservation::NONE,
				..EngineConfig::default()
			},
			None,
		)
	}

	pub fn open_initial_file_with_init(
		path: String,
		divider_reservation: PaneDividerReservation,
		init_script: Option<std::path::PathBuf>,
		viewport: iced::Size,
	) -> Self {
		Self::spawn(
			polariton_engine_config(
				Some(path),
				divider_reservation,
				init_script,
				Some(viewport_cells(viewport)),
			),
			None,
		)
	}

	fn spawn(mut config: EngineConfig, replacement: Option<&str>) -> Self {
		config
			.initial_viewport
			.get_or_insert((INITIAL_COLUMNS, INITIAL_ROWS));
		// Test engines must never touch the user's real command history.
		config.persistent_history &= !cfg!(test);
		let engine = EngineHandle::spawn(config);
		Self::from_engine(engine, replacement, None)
	}

	/// Start a durable libaryon session with Polariton registered as its one
	/// coupled application owner. Decoding happens before ownership transfers;
	/// installation waits for the first complete projected census.
	#[cfg(feature = "toron")]
	pub fn open_saved_with_init(
		saved: SavedSession<Writable>,
		divider_reservation: PaneDividerReservation,
		init_script: Option<std::path::PathBuf>,
		viewport: iced::Size,
	) -> Result<Self, String> {
		let config = polariton_engine_config(
			None,
			divider_reservation,
			init_script,
			Some(viewport_cells(viewport)),
		);
		let owner = ApplicationOwnerId::new(session_persistence::OWNER_NAME)
			.map_err(|error| error.to_string())?;
		let meanings = match saved.owner_payload(owner.owner_id()) {
			Some((schema, bytes)) => {
				DurableMeanings::decode(schema, bytes).map_err(|error| error.to_string())?
			}
			None => DurableMeanings {
				panels: HashMap::new(),
				groups: HashMap::new(),
				colours: HashMap::new(),
				next_view_panel_id: DYNAMIC_VIEW_PANEL_BASE,
				next_view_group_id: 1,
			},
		};
		let engine = EngineHandle::spawn_saved_with_application_owner(config, saved, owner)
			.map_err(|error| error.to_string())?;
		Ok(Self::from_engine(engine, None, Some(meanings)))
	}

	fn from_engine(
		mut engine: EngineHandle,
		replacement: Option<&str>,
		#[cfg(feature = "toron")] pending_session_meanings: Option<DurableMeanings>,
		#[cfg(not(feature = "toron"))] _pending_session_meanings: Option<()>,
	) -> Self {
		let commands = engine.command_sender();
		let input = engine.input_sender();
		let viewports = engine
			.take_viewports()
			.expect("new engine owns viewport receiver");
		let host_events = engine
			.take_host_events()
			.expect("new engine owns host event receiver");
		let (event_tx, engine_events) = std::sync::mpsc::channel();
		let (viewport_tx, engine_viewports) = viewport_channel::channel();
		let (wake_tx, wake_rx) = iced::futures::channel::mpsc::unbounded();
		let viewport_wake_tx = wake_tx.clone();
		std::thread::spawn(move || {
			while let Ok(viewport) = viewports.recv() {
				if viewport_tx.send(viewport).is_err() {
					break;
				}
				let _ = viewport_wake_tx.unbounded_send(());
			}
		});
		std::thread::spawn(move || {
			while let Ok(event) = host_events.recv() {
				if event_tx.send(event).is_err() {
					break;
				}
				let _ = wake_tx.unbounded_send(());
			}
		});
		let wake_receiver = Arc::new(Mutex::new(Some(wake_rx)));
		let engine_wake = EngineWake {
			id: Arc::as_ptr(&wake_receiver) as usize,
			receiver: wake_receiver,
		};
		let mut editor = Self {
			engine: Some(engine),
			commands,
			input,
			engine_events,
			engine_viewports,
			engine_wake,
			viewport: None,
			document_texts: HashMap::new(),
			document_state_ids: HashMap::new(),
			document_edit_results: VecDeque::new(),
			#[cfg(feature = "toron")]
			plot_writeback_gestures: VecDeque::new(),
			live_buffer_ids: std::collections::HashSet::new(),
			current_rune_view_identities: HashMap::new(),
			text_queries: VecDeque::new(),
			next_execution_query: 0,
			execution_snapshots: HashMap::new(),
			cursor_blink: CursorBlink::new(),
			busy_spinner: BusySpinner::new(),
			content_dirty: false,
			last_pointer: None,
			last_navigation_click: None,
			last_raw_window: None,
			pointer_offset: None,
			status_message: None,
			selection_status_message: None,
			quit_requested: false,
			quit_notified: false,
			show_column_types: false,
			panels: PanelRegistry::default(),
			selection_contexts: crate::selection::SelectionContexts::default(),
			pending_selection_tasks: Vec::new(),
			result_panel_input: crate::selection::InputIdentity::mint(),
			#[cfg(feature = "toron")]
			rune_input_identities: HashMap::new(),
			notebook_input_identities: HashMap::new(),
			view_panel_ids: HashMap::new(),
			next_view_panel_id: DYNAMIC_VIEW_PANEL_BASE,
			view_group_ids: HashMap::new(),
			next_view_group_id: 1,
			#[cfg(feature = "toron")]
			pending_session_meanings,
			#[cfg(feature = "toron")]
			restored_colour_meanings: None,
			#[cfg(feature = "toron")]
			session_restore_error: None,
			#[cfg(feature = "toron")]
			retired_dashboard_closures: std::collections::HashSet::new(),
			result_revision: 0,
			drag: None,
			divider_candidate: None,
			pane_drag: None,
			notebook_outputs: HashMap::new(),
			notebook_cell_data: HashMap::new(),
			preview_blocks: HashMap::new(),
		};
		if let Some(text) = replacement {
			editor.send(EditorCommand::ReplaceDocument {
				text: text.to_owned(),
				language: Some("sql".to_owned()),
				// File-path-shaped identity so libaryon's language services
				// (semantic highlighting, diagnostics) run for this unsaved
				// in-memory document.
				virtual_path: Some("statement.sql".to_owned()),
			});
		}
		editor.request_content();
		editor
	}

	/// Last complete document text received from the engine.
	pub fn cached_content(&self) -> &str {
		self.active_buffer_id()
			.and_then(|buffer_id| self.document_texts.get(&buffer_id))
			.map_or("", String::as_str)
	}

	/// Stable execution language of the focused text buffer.
	pub fn active_language_id(&self) -> Option<LanguageId> {
		self.viewport.as_ref()?.focused_pane()?.language_id
	}

	/// Stable identity of the focused document, independent of which view is
	/// showing it. Async SQL publications and Rune plot surfaces capture this
	/// before dispatch so later focus changes cannot reroute their output.
	pub fn active_buffer_id(&self) -> Option<libaryon::core::BufferId> {
		Some(self.viewport.as_ref()?.focused_pane()?.buffer_id)
	}

	#[cfg(feature = "toron")]
	fn projected_document_bindings(
		viewport: &Viewport,
	) -> Result<RuntimeDocumentBindings, SessionPersistenceError> {
		let mut by_buffer = HashMap::new();
		let mut by_document = HashMap::new();
		for pane in &viewport.panes {
			for tab in &pane.tabs {
				let Some(document) = tab.document_id else {
					continue;
				};
				if by_buffer
					.insert(tab.buffer_id, document)
					.is_some_and(|old| old != document)
					|| by_document
						.insert(document, tab.buffer_id)
						.is_some_and(|old| old != tab.buffer_id)
				{
					return Err(SessionPersistenceError::Refused(
						"projected document bindings are not one-to-one".to_owned(),
					));
				}
			}
		}
		Ok((by_buffer, by_document))
	}

	/// Publish libaryon's documents/layout and Polariton's semantic meanings as
	/// one generation. An ephemeral viewport has no census and cannot publish a
	/// coupled owner.
	#[cfg(feature = "toron")]
	pub(crate) fn checkpoint_session(
		&self,
		colours: &RuntimeColours,
	) -> Result<(), PolaritonCheckpointError> {
		let viewport = self
			.viewport
			.as_ref()
			.ok_or(PolaritonCheckpointError::NotReady(
				"saved-session viewport is not ready",
			))?;
		let census =
			viewport
				.shared_identity_census
				.as_ref()
				.ok_or(PolaritonCheckpointError::NotReady(
					"ephemeral engine has no application owner to checkpoint",
				))?;
		let (buffer_documents, _) = Self::projected_document_bindings(viewport)
			.map_err(PolaritonCheckpointError::Persistence)?;
		let projected_documents = buffer_documents
			.values()
			.copied()
			.collect::<std::collections::BTreeSet<_>>();
		if projected_documents != census.documents {
			return Err(PolaritonCheckpointError::Persistence(
				SessionPersistenceError::Refused(
					"projected document bindings do not equal the shared census".to_owned(),
				),
			));
		}
		let meanings = session_persistence::capture_runtime(
			&self.view_panel_ids,
			&self.view_group_ids,
			colours,
			&buffer_documents,
			census,
			self.next_view_panel_id,
			self.next_view_group_id,
		)
		.map_err(PolaritonCheckpointError::Persistence)?;
		let bytes = meanings
			.encode()
			.map_err(PolaritonCheckpointError::Persistence)?;
		self.engine
			.as_ref()
			.ok_or(PolaritonCheckpointError::NotReady(
				"editor engine is no longer running",
			))?
			.checkpoint_with_application_owner(
				session_persistence::SCHEMA_VERSION,
				bytes,
				ApplicationCheckpointWitness::from_census(census),
			)
			.map_err(PolaritonCheckpointError::Engine)
	}

	#[cfg(feature = "toron")]
	fn reconcile_pending_session_meanings(&mut self) -> bool {
		let Some(meanings) = self.pending_session_meanings.take() else {
			return false;
		};
		let Some(viewport) = self.viewport.as_ref() else {
			self.pending_session_meanings = Some(meanings);
			return false;
		};
		let Some(census) = viewport.shared_identity_census.as_ref() else {
			self.session_restore_error = Some(
				"saved Polariton meanings arrived without a shared identity census".to_owned(),
			);
			return true;
		};
		let (_, document_bindings) = match Self::projected_document_bindings(viewport) {
			Ok(bindings) => bindings,
			Err(error) => {
				self.session_restore_error = Some(error.to_string());
				return true;
			}
		};
		let runtime = match meanings.join_runtime(&document_bindings, census) {
			Ok(runtime) => runtime,
			Err(error) => {
				self.session_restore_error = Some(error.to_string());
				return true;
			}
		};
		let RuntimeMeanings {
			panels,
			groups,
			colours,
			next_view_panel_id,
			next_view_group_id,
		} = runtime;
		// One assignment point is the atomic-install boundary. No relation or
		// allocator moves if any join above refuses.
		self.view_panel_ids = panels;
		self.view_group_ids = groups;
		self.next_view_panel_id = next_view_panel_id;
		self.next_view_group_id = next_view_group_id;
		self.restored_colour_meanings = Some(colours);
		true
	}

	#[cfg(feature = "toron")]
	pub(crate) fn take_restored_colour_meanings(&mut self) -> Option<RuntimeColours> {
		self.restored_colour_meanings.take()
	}

	#[cfg(feature = "toron")]
	pub(crate) fn take_session_restore_error(&mut self) -> Option<String> {
		self.session_restore_error.take()
	}

	/// Code to run from the focused editor context: an active visual selection,
	/// or the cursor's logical line when no selection exists.
	pub fn selected_or_current_line(&self) -> Option<String> {
		let pane = self.viewport.as_ref()?.focused_pane()?;
		let source = self.cached_content().as_bytes();
		if !pane.selection_ranges.is_empty() {
			let mut fragments = Vec::with_capacity(pane.selection_ranges.len());
			for (start, end) in &pane.selection_ranges {
				let start = usize::try_from(start.get()).ok()?;
				let end = usize::try_from(end.get()).ok()?.saturating_add(1);
				let fragment = std::str::from_utf8(source.get(start..end)?).ok()?;
				fragments.push(fragment);
			}
			return Some(fragments.join("\n"));
		}

		let start = usize::try_from(pane.cursor_line_start_byte.get()).ok()?;
		let tail = std::str::from_utf8(source.get(start..)?).ok()?;
		Some(
			tail.split_once('\n')
				.map_or(tail, |(line, _)| line)
				.to_owned(),
		)
	}

	/// PRODUCT-0161 uses the ordinary engine document and preview path.
	pub(crate) fn open_welcome_notebook(&mut self, source: &str) {
		self.send(EditorCommand::ReplaceDocument {
			text: source.into(),
			language: Some("markdown".into()),
			virtual_path: Some("welcome.md".into()),
		});
		self.send(EditorCommand::MarkdownPreview { serif: false });
		self.request_content();
	}
	#[cfg(toron_local)]
	pub(crate) fn open_welcome_rune(&mut self, source: &str) {
		self.send(EditorCommand::NewPane {
			direction: SplitDirection::Vertical,
			language: Some("rune".into()),
		});
		self.send(EditorCommand::ReplaceDocument {
			text: source.into(),
			language: Some("rune".into()),
			virtual_path: Some("welcome.rn".into()),
		});
		self.request_content();
	}
	pub(crate) fn welcome_cell(&self, name: &str) -> Option<MarkdownCellExecution> {
		let source = self.notebook_source(self.viewport.as_ref()?)?;
		let cell = source
			.markdown_cells
			.iter()
			.find(|c| matches!(&c.identity, MarkdownCellIdentity::Explicit { id } if id == name))?;
		let text = self.document_texts.get(&source.buffer_id)?;
		Some(MarkdownCellExecution {
			identity: cell.identity.clone(),
			presentation: cell.presentation,
			language_id: cell.language_id.clone(),
			code: text
				.get(cell.body_range.start.get() as usize..cell.body_range.end.get() as usize)?
				.into(),
			source_start_line: text
				.get(..cell.body_range.start.get() as usize)?
				.bytes()
				.filter(|b| *b == b'\n')
				.count()
				+ 1,
		})
	}
	/// The executable fenced cell containing the focused source cursor, if that source has a
	/// paired Markdown preview. The fence ranges and identities are projected by
	/// libaryon; Polariton only slices the authoritative source bytes.
	pub fn selected_markdown_cell(&self) -> Option<MarkdownCellExecution> {
		// A snippet run wants exactly the selected text, so a live selection
		// suppresses whole-cell dispatch. Cursor-in-cell with no selection runs
		// the cell.
		if self
			.viewport
			.as_ref()
			.and_then(Viewport::focused_pane)
			.is_some_and(|pane| !pane.selection_ranges.is_empty())
		{
			return None;
		}
		self.markdown_cell_at_cursor()
	}

	/// The SQL fence containing the focused cursor, ignoring any selection.
	/// `Run` uses this so pressing it mid-selection still runs the cell rather
	/// than falling through to dispatching the whole Markdown document as SQL.
	pub fn markdown_cell_at_cursor(&self) -> Option<MarkdownCellExecution> {
		let viewport = self.viewport.as_ref()?;
		let source = self.notebook_source(viewport)?;
		let cursor = source.cursor_abs_byte;
		let cell = source.markdown_cells.iter().find(|cell| {
			matches!(cell.language_id.as_str(), "sql" | "rune")
				&& cell.body_range.start <= cursor
				&& cursor < cell.body_range.end
		})?;
		let code = self
			.document_texts
			.get(&source.buffer_id)?
			.get(cell.body_range.start.get() as usize..cell.body_range.end.get() as usize)?
			.to_owned();
		let source_start_line = self
			.document_texts
			.get(&source.buffer_id)?
			.get(..cell.body_range.start.get() as usize)?
			.bytes()
			.filter(|byte| *byte == b'\n')
			.count()
			+ 1;
		Some(MarkdownCellExecution {
			identity: cell.identity.clone(),
			presentation: cell.presentation,
			language_id: cell.language_id.clone(),
			code,
			source_start_line,
		})
	}

	/// Whether the focused source is a notebook — i.e. it has a paired Markdown
	/// preview. `Run` uses this to refuse dispatching raw Markdown as SQL when
	/// the cursor is not inside a cell.
	pub fn is_notebook(&self) -> bool {
		self.viewport
			.as_ref()
			.and_then(|viewport| self.notebook_source(viewport))
			.is_some()
	}

	/// Resolve the Markdown source that owns notebook execution.
	/// Workspace focus can be on a result or Rune host panel while the
	/// source retains the cursor that identifies the executable cell.
	fn notebook_source<'a>(
		&self,
		viewport: &'a Viewport,
	) -> Option<&'a libaryon::uast::projection::PaneViewport> {
		let focused = viewport.focused_pane()?;
		if !focused.markdown_cells.is_empty() {
			return Some(focused);
		}
		if let Some(preview) = focused.markdown_preview.as_ref() {
			let source = viewport
				.panes
				.iter()
				.find(|pane| pane.view_id == preview.source_view_id)?;
			return (!source.markdown_cells.is_empty()).then_some(source);
		}

		// A focused source buffer owns its own Run action. Only native
		// output panes may borrow the notebook's execution context.
		focused.host_panel.as_ref()?;
		// Native output panes have no document identity. The Markdown source
		// remains the execution context even when its preview is closed.
		viewport
			.panes
			.iter()
			.find(|pane| !pane.markdown_cells.is_empty())
	}

	pub fn begin_markdown_cell(&mut self, identity: MarkdownCellIdentity) {
		if let Some(publication) =
			self.notebook_outputs
				.get(&identity)
				.and_then(|output| match output {
					NotebookCellOutput::Table(table) => Some(table.publication),
					NotebookCellOutput::Plot { surface } => surface.publication,
					_ => None,
				}) {
			self.retire_selection_publication(publication);
		}
		self.notebook_cell_data.remove(&identity);
		self.notebook_outputs
			.insert(identity, NotebookCellOutput::Running);
	}

	pub(crate) fn bind_notebook_artifact(
		&mut self,
		identity: &MarkdownCellIdentity,
		artifact: &ResultArtifact,
	) {
		let input = *self
			.notebook_input_identities
			.entry(identity.clone())
			.or_insert_with(crate::selection::InputIdentity::mint);
		artifact.bind_input_identity(input);
	}

	pub(crate) fn bind_result_panel_artifact(&self, artifact: &ResultArtifact) {
		artifact.bind_input_identity(self.result_panel_input);
	}

	#[cfg(feature = "toron")]
	pub(crate) fn bind_rune_artifact(
		&mut self,
		buffer: libaryon::core::BufferId,
		lineage: Option<&crate::rune_relation_envelope::RelationLineage>,
		artifact: &ResultArtifact,
	) {
		let Some(lineage) = lineage else { return };
		let input = *self
			.rune_input_identities
			.entry((buffer, lineage.clone()))
			.or_insert_with(crate::selection::InputIdentity::mint);
		artifact.bind_input_identity(input);
	}

	/// Retire a SQL cell's prior data product without replacing it with
	/// operational UI. A later table may claim the output surface; completion
	/// messages and diagnostics belong to the application status channel.
	pub fn clear_markdown_cell_artifact(&mut self, identity: &MarkdownCellIdentity) {
		if let Some(publication) =
			self.notebook_outputs
				.get(identity)
				.and_then(|output| match output {
					NotebookCellOutput::Table(table) => Some(table.publication),
					NotebookCellOutput::Plot { surface } => surface.publication,
					_ => None,
				}) {
			self.retire_selection_publication(publication);
		}
		self.notebook_cell_data.remove(identity);
		self.notebook_outputs.remove(identity);
	}

	pub fn set_markdown_cell_table(&mut self, identity: MarkdownCellIdentity, frame: DataFrame) {
		self.set_markdown_cell_table_with_skin(identity, frame, TableSkinCascade::library_floor());
	}

	fn set_markdown_cell_table_with_skin(
		&mut self,
		identity: MarkdownCellIdentity,
		frame: DataFrame,
		skin: TableSkin,
	) {
		self.retain_markdown_cell_table(identity.clone(), &frame);
		let artifact = self
			.notebook_cell_data
			.get(&identity)
			.cloned()
			.expect("retained notebook artifact");
		let publication = artifact.publication();
		let fields = crate::selection::frame_scalar_types(&frame);
		self.notebook_outputs.insert(
			identity.clone(),
			NotebookCellOutput::Table(TableArtifact::from_artifact(frame, skin, artifact)),
		);
		self.selection_contexts.register(
			crate::selection::SourceView::NotebookCell(identity),
			crate::selection::LiveSelectionView {
				publication,
				fields,
			},
		);
	}

	pub fn retain_markdown_cell_table(
		&mut self,
		identity: MarkdownCellIdentity,
		frame: &DataFrame,
	) {
		let artifact = ResultArtifact::from_polars(Arc::new(frame.clone()));
		self.bind_notebook_artifact(&identity, &artifact);
		self.notebook_cell_data.insert(identity, artifact);
	}

	pub fn retain_markdown_cell_artifact(
		&mut self,
		identity: MarkdownCellIdentity,
		artifact: Arc<ResultArtifact>,
	) {
		self.bind_notebook_artifact(&identity, &artifact);
		self.notebook_cell_data.insert(identity, artifact);
	}

	pub fn set_markdown_cell_error(&mut self, identity: MarkdownCellIdentity, message: String) {
		self.notebook_cell_data.remove(&identity);
		self.notebook_outputs
			.insert(identity, NotebookCellOutput::Failed(message));
	}

	#[cfg(test)]
	pub fn set_markdown_cell_plot(
		&mut self,
		identity: MarkdownCellIdentity,
		composition: PlotComposition,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
	) {
		self.notebook_outputs.insert(
			identity,
			NotebookCellOutput::Plot {
				surface: Box::new(NotebookPlotSurface::new(composition, kernel)),
			},
		);
	}

	pub fn set_markdown_cell_plot_with_recipe(
		&mut self,
		identity: MarkdownCellIdentity,
		composition: PlotComposition,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		recipe: crate::plot::recipe::PlotRecipe,
	) {
		let publication = recipe.publication;
		let fields = recipe
			.artifact
			.projection()
			.ok()
			.map(|frame| crate::selection::frame_scalar_types(&frame))
			.unwrap_or_default();
		self.notebook_outputs.insert(
			identity.clone(),
			NotebookCellOutput::Plot {
				surface: Box::new(NotebookPlotSurface::new_with_recipe(
					composition,
					kernel,
					recipe,
				)),
			},
		);
		self.selection_contexts.register(
			crate::selection::SourceView::NotebookCell(identity),
			crate::selection::LiveSelectionView {
				publication,
				fields,
			},
		);
	}

	#[cfg(test)]
	pub(crate) fn markdown_cell_is_plot(&self, identity: &MarkdownCellIdentity) -> bool {
		matches!(
			self.notebook_outputs.get(identity),
			Some(NotebookCellOutput::Plot { .. })
		)
	}

	/// Explicit SQL-cell snapshots available to a Rune notebook cell.
	///
	/// Values are owned `Arc`s, so the Rune VM never borrows editor state. An
	/// unnamed SQL fence remains useful for presentation, but cannot be named
	/// from Rune; that is precisely the purpose of `{#cell-name}`.
	pub fn named_notebook_cell_data(&self) -> HashMap<String, Arc<ResultArtifact>> {
		self.notebook_cell_data
			.iter()
			.filter_map(|(identity, frame)| match identity {
				MarkdownCellIdentity::Explicit { id } => Some((id.clone(), frame.clone())),
				MarkdownCellIdentity::Implicit { .. } => None,
			})
			.collect()
	}

	/// Announce that a query started: open the results panel on first run, and
	/// on later runs reuse the same identity with a fresh revision so results
	/// replace in place rather than multiplying panes.
	pub fn begin_query(&mut self) {
		// A panel awaiting disposal is already gone from the engine even though
		// the registry still holds it until a projection agrees, so refreshing
		// it would address a pane that no longer exists. Reopening is correct
		// in that window; unconditional reopening is not, because the engine
		// focuses an existing panel and every rerun would steal focus.
		let known = self.panels.panels.contains_key(&RESULT_PANEL)
			&& !self.panels.pending_disposal.contains(&RESULT_PANEL);
		let revision = PanelRevision::new(self.result_revision.saturating_add(1));
		self.result_revision = revision.get();
		if known {
			self.send(EditorCommand::RefreshHostPanel {
				panel_id: RESULT_PANEL,
				revision,
			});
		} else {
			self.send(EditorCommand::OpenHostPanel {
				panel_id: RESULT_PANEL,
				kind: "result".to_owned(),
				title: "Results".to_owned(),
				placement: HostPanelPlacement::Split {
					direction: SplitDirection::Horizontal,
				},
				focus: false,
			});
		}
		self.panels.set_content(RESULT_PANEL, PanelContent::Running);
	}

	/// Resolve one buffer revision's semantic view identities and establish its
	/// ordinary host panels in presentation order before any query completes.
	pub fn prepare_rune_view_panels<P>(
		&mut self,
		producer: libaryon::core::BufferId,
		views: &[(LocalViewIdentity, P)],
		revision: u64,
	) where
		P: Clone + Into<ViewPresentation>,
	{
		let retired = self
			.view_panel_ids
			.iter()
			.filter(|((buffer, _), _)| *buffer == producer)
			.filter_map(|(_, panel_id)| self.panels.panels.get(panel_id))
			.filter_map(|entry| match &entry.content {
				PanelContent::Table(table) => Some(table.publication),
				PanelContent::Plot(plot) => plot.publication,
				_ => None,
			})
			.collect::<Vec<_>>();
		for publication in retired {
			self.retire_selection_publication(publication);
		}
		let active = views
			.iter()
			.map(|(identity, _)| identity.clone())
			.collect::<std::collections::HashSet<_>>();
		self.current_rune_view_identities
			.insert(producer, active.clone());
		let orphaned = self
			.view_panel_ids
			.iter()
			.filter_map(|((buffer, identity), panel_id)| {
				(*buffer == producer && !active.contains(identity)).then_some(*panel_id)
			})
			.collect::<Vec<_>>();
		for panel_id in orphaned {
			self.panels.mark_orphaned(panel_id);
		}

		let resolved = views
			.iter()
			.map(|(identity, presentation)| {
				(
					identity,
					presentation.clone().into(),
					self.resolve_rune_view_panel(producer, identity.clone()),
				)
			})
			.collect::<Vec<_>>();
		let anchor = self.viewport.as_ref().and_then(|viewport| {
			viewport
				.panes
				.iter()
				.find(|pane| pane.buffer_id == producer)
				.map(|pane| pane.pane_id)
		});
		let group_id = self.resolve_rune_view_group(producer);
		let mut group_members = Vec::with_capacity(resolved.len());
		for (identity, presentation, panel_id) in resolved {
			let known = self.panels.panels.contains_key(&panel_id)
				&& !self.panels.pending_disposal.contains(&panel_id);
			if known {
				self.send(EditorCommand::RefreshHostPanel {
					panel_id,
					revision: PanelRevision::new(revision),
				});
			}
			let title = rune_view_chrome_title(identity, &presentation);
			group_members.push(HostPanelGroupMember {
				panel_id,
				kind: match presentation.content_kind {
					ViewContentKind::Table => "rune-view-table",
					ViewContentKind::Plot => "rune-view-plot",
				}
				.to_owned(),
				title,
				shape: match presentation.content_kind {
					ViewContentKind::Table => HostPanelGroupShape::Compact,
					ViewContentKind::Plot => HostPanelGroupShape::Expansive,
				},
			});
			self.panels.mark_running(panel_id);
		}
		self.send(EditorCommand::EnsureHostPanelGroup {
			group_id,
			anchor,
			members: group_members,
			layout: HostPanelGroupLayout::RowMajorTile,
		});
	}

	fn resolve_rune_view_group(&mut self, producer: libaryon::core::BufferId) -> HostPanelGroupId {
		if let Some(group_id) = self.view_group_ids.get(&producer) {
			return *group_id;
		}
		let group_id = HostPanelGroupId::new(self.next_view_group_id);
		self.next_view_group_id = self
			.next_view_group_id
			.checked_add(1)
			.expect("HostPanelGroupId namespace exhausted");
		self.view_group_ids.insert(producer, group_id);
		group_id
	}

	fn resolve_rune_view_panel(
		&mut self,
		producer: libaryon::core::BufferId,
		identity: LocalViewIdentity,
	) -> HostPanelId {
		let key = (producer, identity);
		if let Some(panel_id) = self.view_panel_ids.get(&key) {
			return *panel_id;
		}
		let value = self.next_view_panel_id;
		self.next_view_panel_id = self
			.next_view_panel_id
			.checked_add(1)
			.expect("dynamic HostPanelId namespace exhausted");
		let panel_id = HostPanelId::new(value);
		self.view_panel_ids.insert(key, panel_id);
		panel_id
	}

	pub fn rune_view_panel_id(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<HostPanelId> {
		self.view_panel_ids
			.get(&(producer, identity.clone()))
			.copied()
	}

	#[cfg(all(test, toron_local))]
	pub(crate) fn rune_view_producer_for_panel(
		&self,
		panel_id: HostPanelId,
		identity: &LocalViewIdentity,
	) -> Option<libaryon::core::BufferId> {
		self.view_panel_ids
			.iter()
			.find_map(|((producer, candidate), panel)| {
				(*panel == panel_id && candidate == identity).then_some(*producer)
			})
	}

	#[cfg(all(test, feature = "toron"))]
	pub fn set_rune_view_table(&mut self, panel_id: HostPanelId, frame: DataFrame) {
		self.set_rune_view_table_with_skin(panel_id, frame, TableSkinCascade::library_floor());
	}

	#[cfg(all(test, feature = "toron"))]
	pub fn set_rune_view_table_with_skin(
		&mut self,
		panel_id: HostPanelId,
		frame: DataFrame,
		skin: TableSkin,
	) {
		self.set_rune_view_table_with_presentation(panel_id, frame, skin, Override::Inherit);
	}

	#[cfg(all(test, feature = "toron"))]
	pub fn set_rune_view_table_with_presentation(
		&mut self,
		panel_id: HostPanelId,
		frame: DataFrame,
		skin: TableSkin,
		authored_show_column_types: Override<bool>,
	) {
		let artifact = ResultArtifact::from_polars(Arc::new(frame.clone()));
		self.set_rune_view_table_with_presentation_from_artifact(
			panel_id,
			frame,
			skin,
			authored_show_column_types,
			artifact,
		);
	}

	#[cfg(feature = "toron")]
	pub fn set_rune_view_table_with_presentation_from_artifact(
		&mut self,
		panel_id: HostPanelId,
		frame: DataFrame,
		skin: TableSkin,
		authored_show_column_types: Override<bool>,
		artifact: Arc<ResultArtifact>,
	) {
		let selectable = artifact.input_identity_is_bound();
		let publication = artifact.publication();
		let fields = crate::selection::frame_scalar_types(&frame);
		self.panels.set_content(
			panel_id,
			PanelContent::Table(TableArtifact::with_artifact_and_column_types(
				frame,
				skin,
				authored_show_column_types,
				artifact,
			)),
		);
		if selectable {
			self.selection_contexts.register(
				crate::selection::SourceView::HostPanel(panel_id.get()),
				crate::selection::LiveSelectionView {
					publication,
					fields,
				},
			);
		}
	}

	#[cfg(all(test, toron_local))]
	pub fn set_rune_view_plot(
		&mut self,
		panel_id: HostPanelId,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		authored_settings: PlotSettingsLayer,
	) {
		self.panels
			.set_plot(panel_id, display_label, kernel, authored_settings);
	}

	pub fn set_rune_view_plot_with_recipe(
		&mut self,
		panel_id: HostPanelId,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		authored_settings: PlotSettingsLayer,
		recipe: crate::plot::recipe::PlotRecipe,
	) {
		let selectable = recipe.artifact.input_identity_is_bound();
		let publication = recipe.publication;
		let fields = recipe
			.artifact
			.projection()
			.ok()
			.map(|frame| crate::selection::frame_scalar_types(&frame))
			.unwrap_or_default();
		self.panels.set_plot_with_recipe(
			panel_id,
			display_label,
			kernel,
			authored_settings,
			recipe,
		);
		if selectable {
			self.selection_contexts.register(
				crate::selection::SourceView::HostPanel(panel_id.get()),
				crate::selection::LiveSelectionView {
					publication,
					fields,
				},
			);
		}
	}

	#[cfg(feature = "toron")]
	pub fn set_rune_view_plot_with_source_and_recipe(
		&mut self,
		panel_id: HostPanelId,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		authored_settings: PlotSettingsLayer,
		source_attachment: Option<crate::presentation_registry::PlotSourceAttachment>,
		plot_type: Option<crate::plot::core::PlotType>,
		recipe: crate::plot::recipe::PlotRecipe,
	) {
		let selectable = recipe.artifact.input_identity_is_bound();
		let publication = recipe.publication;
		let fields = recipe
			.artifact
			.projection()
			.ok()
			.map(|frame| crate::selection::frame_scalar_types(&frame))
			.unwrap_or_default();
		self.panels.set_plot_with_source(
			panel_id,
			display_label,
			kernel,
			authored_settings,
			source_attachment,
			plot_type,
		);
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			..
		}) = self.panels.panels.get_mut(&panel_id)
		{
			plot.install_recipe(recipe);
		}
		if selectable {
			self.selection_contexts.register(
				crate::selection::SourceView::HostPanel(panel_id.get()),
				crate::selection::LiveSelectionView {
					publication,
					fields,
				},
			);
		}
	}

	#[cfg(feature = "toron")]
	pub fn fail_rune_view(&mut self, panel_id: HostPanelId) {
		self.panels.fail_or_stale(panel_id);
	}

	pub fn mark_rune_view_producer_stale(&mut self, producer: libaryon::core::BufferId) {
		let panels = self
			.view_panel_ids
			.iter()
			.filter_map(|((buffer, _), panel_id)| (*buffer == producer).then_some(*panel_id))
			.collect::<Vec<_>>();
		for panel_id in panels {
			self.panels.fail_or_stale(panel_id);
		}
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_is_table(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> bool {
		self.rune_view_panel_id(producer, identity)
			.and_then(|panel_id| self.panels.panels.get(&panel_id))
			.is_some_and(|entry| matches!(entry.content, PanelContent::Table(_)))
	}

	#[cfg(test)]
	pub(crate) fn rune_view_panel_is_plot(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> bool {
		self.rune_view_panel_id(producer, identity)
			.and_then(|panel_id| self.panels.panels.get(&panel_id))
			.is_some_and(|entry| matches!(entry.content, PanelContent::Plot(_)))
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_display_label(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<&str> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let entry = self.panels.panels.get(&panel_id)?;
		let PanelContent::Plot(plot) = &entry.content else {
			return None;
		};
		Some(plot.display_label.as_str())
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_projected_title(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<&str> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		self.viewport
			.as_ref()?
			.panes
			.iter()
			.filter_map(|pane| pane.host_panel.as_ref())
			.find(|panel| panel.panel_id == panel_id)
			.map(|panel| panel.title.as_str())
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_plot_svg(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<String> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let entry = self.panels.panels.get(&panel_id)?;
		let PanelContent::Plot(plot) = &entry.content else {
			return None;
		};
		let widget = PlotWidget::new(
			plot.kernel.as_ref(),
			plot.display_label.clone(),
			0.0,
			plot.plot_settings_model.clone(),
			plot.render_revision,
			false,
			PlotRenderLayer::Full,
		);
		let mut backend = crate::plot::export::SvgBackend::new(800.0, 480.0);
		widget.render(
			&mut backend,
			iced::Rectangle::new([0.0, 0.0].into(), [800.0, 480.0].into()),
		);
		Some(backend.finish())
	}

	#[cfg(all(test, toron_local))]
	pub(crate) fn rune_view_panel_plot_hover(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
		bounds: iced::Rectangle,
		point: iced::Point,
	) -> Option<String> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let entry = self.panels.panels.get(&panel_id)?;
		let PanelContent::Plot(plot) = &entry.content else {
			return None;
		};
		// PRODUCT-0139 §6: geometry from the kernel's own resolution, which is
		// the same value `hover_with_settings` resolves below.
		let layout = plot
			.kernel
			.layout(plot.kernel.resolve_settings(&plot.plot_settings_model));
		let transform = crate::plot::common::CoordinateTransformer::new(&layout, bounds);
		plot.kernel.hover_with_settings(
			&transform,
			iced::advanced::mouse::Cursor::Available(point),
			&plot.plot_settings_model,
		)
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_layout_signature(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<(
		HostPanelGroupId,
		libaryon::core::PaneId,
		PaneRect,
		Vec<ViewId>,
		usize,
		libaryon::core::PaneId,
	)> {
		let group_id = self.view_group_ids.get(&producer).copied()?;
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let viewport = self.viewport.as_ref()?;
		let pane = viewport.panes.iter().find(|pane| {
			pane.host_panel
				.as_ref()
				.is_some_and(|panel| panel.panel_id == panel_id)
		})?;
		Some((
			group_id,
			pane.pane_id,
			pane.rect,
			pane.tabs.iter().map(|tab| tab.view_id).collect(),
			pane.active_doctab_index,
			viewport.focused_pane_id,
		))
	}

	#[cfg(all(test, toron_local))]
	pub(crate) fn rune_view_panel_persistence_signature(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<(HostPanelGroupId, PaneRect, usize, usize, bool)> {
		let group_id = self.view_group_ids.get(&producer).copied()?;
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let viewport = self.viewport.as_ref()?;
		let pane = viewport.panes.iter().find(|pane| {
			pane.host_panel
				.as_ref()
				.is_some_and(|panel| panel.panel_id == panel_id)
		})?;
		Some((
			group_id,
			pane.rect,
			pane.tabs.len(),
			pane.active_doctab_index,
			pane.pane_id == viewport.focused_pane_id,
		))
	}

	#[cfg(test)]
	pub(crate) fn rune_view_panel_count(&self, producer: libaryon::core::BufferId) -> usize {
		self.view_panel_ids
			.keys()
			.filter(|(buffer, _)| *buffer == producer)
			.count()
	}

	#[cfg(all(test, toron_local))]
	pub(crate) fn rune_view_panel_is_failed(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> bool {
		self.rune_view_panel_id(producer, identity)
			.and_then(|panel_id| self.panels.panels.get(&panel_id))
			.is_some_and(|entry| matches!(entry.content, PanelContent::Failed))
	}

	#[cfg(test)]
	pub(crate) fn rune_view_panel_status(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<&'static str> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let entry = self.panels.panels.get(&panel_id)?;
		Some(match entry.status {
			PanelStatus::Fresh => "fresh",
			PanelStatus::Running => "running",
			PanelStatus::Stale => "stale",
			PanelStatus::Orphaned => "orphaned",
		})
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_table(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<&DataFrame> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let entry = self.panels.panels.get(&panel_id)?;
		match &entry.content {
			PanelContent::Table(artifact) => Some(artifact.frame.as_ref()),
			_ => None,
		}
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_table_skin(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<TableSkin> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let entry = self.panels.panels.get(&panel_id)?;
		match &entry.content {
			PanelContent::Table(artifact) => Some(artifact.skin),
			_ => None,
		}
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn rune_view_panel_table_draw_skin(
		&self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) -> Option<TableSkin> {
		let panel_id = self.rune_view_panel_id(producer, identity)?;
		let entry = self.panels.panels.get(&panel_id)?;
		match &entry.content {
			PanelContent::Table(artifact) => {
				Some(self.panels.table_skin_at_draw(panel_id, artifact.skin))
			}
			_ => None,
		}
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn set_test_rune_view_pane_table_skin(
		&mut self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
		skin: TableSkinSpec,
	) {
		let panel_id = self
			.rune_view_panel_id(producer, identity)
			.expect("prepared Rune table panel");
		self.panels.set_test_pane_table_skin(panel_id, skin);
	}

	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn clear_test_rune_view_pane_table_skin(
		&mut self,
		producer: libaryon::core::BufferId,
		identity: &LocalViewIdentity,
	) {
		let panel_id = self
			.rune_view_panel_id(producer, identity)
			.expect("prepared Rune table panel");
		self.panels.clear_test_pane_table_skin(panel_id);
	}

	#[cfg(test)]
	pub(crate) fn has_query_surface(&self) -> bool {
		self.panels.panels.contains_key(&RESULT_PANEL)
	}

	/// Attach a completed result set to the panel.
	#[cfg(test)]
	pub fn set_query_result(&mut self, frame: DataFrame) {
		self.set_query_result_with_skin(frame, TableSkinCascade::library_floor());
	}

	pub fn set_query_result_from_artifact(
		&mut self,
		frame: DataFrame,
		artifact: Arc<ResultArtifact>,
	) {
		self.set_query_result_with_skin_and_artifact(
			frame,
			TableSkinCascade::library_floor(),
			artifact,
		);
	}

	#[cfg(test)]
	pub fn set_query_plot(
		&mut self,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
	) {
		self.panels.set_plot(
			RESULT_PANEL,
			display_label,
			kernel,
			PlotSettingsLayer::default(),
		);
	}

	pub fn set_query_plot_with_recipe(
		&mut self,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		recipe: crate::plot::recipe::PlotRecipe,
	) {
		let publication = recipe.publication;
		let fields = recipe
			.artifact
			.projection()
			.ok()
			.map(|frame| crate::selection::frame_scalar_types(&frame))
			.unwrap_or_default();
		self.panels.set_plot_with_recipe(
			RESULT_PANEL,
			display_label,
			kernel,
			PlotSettingsLayer::default(),
			recipe,
		);
		self.selection_contexts.register(
			crate::selection::SourceView::HostPanel(RESULT_PANEL.get()),
			crate::selection::LiveSelectionView {
				publication,
				fields,
			},
		);
	}

	#[cfg(test)]
	fn set_query_result_with_skin(&mut self, frame: DataFrame, skin: TableSkin) {
		let artifact = ResultArtifact::from_polars(Arc::new(frame.clone()));
		self.bind_result_panel_artifact(&artifact);
		self.set_query_result_with_skin_and_artifact(frame, skin, artifact);
	}

	fn set_query_result_with_skin_and_artifact(
		&mut self,
		frame: DataFrame,
		skin: TableSkin,
		artifact: Arc<ResultArtifact>,
	) {
		let publication = artifact.publication();
		let fields = crate::selection::frame_scalar_types(&frame);
		self.panels.set_content(
			RESULT_PANEL,
			PanelContent::Table(TableArtifact::from_artifact(frame, skin, artifact)),
		);
		self.selection_contexts.register(
			crate::selection::SourceView::HostPanel(RESULT_PANEL.get()),
			crate::selection::LiveSelectionView {
				publication,
				fields,
			},
		);
	}

	/// Complete a non-row SQL command in the results pane. A pane-targeted
	/// `CREATE` or `INSERT` has no table to attach, but it must still replace
	/// the panel's transient `running…` state.
	pub fn set_query_message(&mut self, message: String) {
		self.panels
			.set_content(RESULT_PANEL, PanelContent::Message(message));
	}

	/// Snapshot each unique plot the current host-panel projection visibly
	/// renders. Export follows the window, including a stale last-good plot, and
	/// never reaches into producer or persisted state.
	pub(crate) fn host_plot_exports(&self) -> Vec<HostPlotExport> {
		self.host_plot_exports_with_identity()
			.into_iter()
			.map(|(_, _, export)| export)
			.collect()
	}

	/// PRODUCT-0158 §2: the same exports, each with the pane it came from and
	/// the figure incarnation minted when its kernel was installed. One walk
	/// produces both, so a describe cannot pair an export with the wrong pane.
	/// Incarnations remain alive while offscreen; returning to the viewport
	/// must not replace their original load baseline.
	pub(crate) fn open_source_paths(&self) -> Vec<std::path::PathBuf> {
		let mut paths: Vec<_> = self
			.viewport
			.iter()
			.flat_map(|v| &v.panes)
			.flat_map(|p| &p.tabs)
			.filter_map(|tab| tab.source_path.as_deref())
			.map(|path| crate::live::discovery::normalize(std::path::Path::new(path)))
			.collect();
		paths.sort();
		paths.dedup();
		paths
	}

	/// The incarnation of the plot a host panel holds now, if it holds one.
	pub(crate) fn host_plot_incarnation(&self, panel_id: HostPanelId) -> Option<u64> {
		match &self.panels.panels.get(&panel_id)?.content {
			PanelContent::Plot(plot) => Some(plot.surface_incarnation.token()),
			_ => None,
		}
	}

	pub(crate) fn host_plot_incarnations(&self) -> std::collections::HashSet<u64> {
		self.panels
			.panels
			.values()
			.filter_map(|entry| match &entry.content {
				PanelContent::Plot(plot) => Some(plot.surface_incarnation.token()),
				_ => None,
			})
			.collect()
	}

	pub(crate) fn host_plot_exports_with_identity(
		&self,
	) -> Vec<(
		HostPanelId,
		crate::selection::SurfaceIncarnation,
		HostPlotExport,
	)> {
		let Some(viewport) = self.viewport.as_ref() else {
			return Vec::new();
		};
		self.host_plot_exports_for(
			viewport
				.panes
				.iter()
				.filter_map(|pane| Some((pane.host_panel.as_ref()?.panel_id, pane.rect))),
		)
	}

	/// PRODUCT-0158 §3: resize one host pane to a plot area of about the given
	/// pixel size through the engine's own divider drag, the command a pointer
	/// on a split boundary sends. The pane's right and bottom boundaries move
	/// when a neighbour shares them; otherwise its left or top. A pane with no
	/// neighbour on an axis cannot change on that axis and says so. Returns
	/// whether any boundary had to move: a request the pane already satisfies
	/// sends nothing and is complete.
	pub(crate) fn resize_host_pane(
		&self,
		panel_id: HostPanelId,
		width: f32,
		height: f32,
	) -> Result<bool, String> {
		let Some(viewport) = self.viewport.as_ref() else {
			return Err("no viewport is projected".to_owned());
		};
		let pane = viewport
			.panes
			.iter()
			.find(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|host| host.panel_id == panel_id)
			})
			.ok_or_else(|| format!("panel {} is not in the viewport", panel_id.get()))?;
		let columns = ((width + 8.0) / metrics::CELL_WIDTH).ceil().max(1.0) as u32;
		let rows = ((height + PANE_HEADER_HEIGHT + 8.0) / metrics::LINE_HEIGHT)
			.ceil()
			.max(1.0) as u32;
		let rect = pane.rect;
		let left = rect.screen_col.get();
		let top = rect.screen_row.get();
		let right = left + rect.width.get();
		let bottom = top + rect.height.get();
		let mut commands = Vec::new();
		if rect.width.get() != columns {
			let at_right = viewport.panes.iter().find(|other| {
				other.pane_id != pane.pane_id
					&& other.rect.screen_col.get() == right
					&& other.rect.screen_row.get() < bottom
					&& other.rect.screen_row.get() + other.rect.height.get() > top
			});
			let at_left = viewport.panes.iter().find(|other| {
				other.pane_id != pane.pane_id
					&& other.rect.screen_col.get() + other.rect.width.get() == left
					&& other.rect.screen_row.get() < bottom
					&& other.rect.screen_row.get() + other.rect.height.get() > top
			});
			commands.push(match (at_right, at_left) {
				(Some(other), _) => EditorCommand::ResizePaneBoundary {
					before: pane.pane_id,
					after: other.pane_id,
					axis: SplitDirection::Vertical,
					target: left.saturating_add(columns),
				},
				(None, Some(other)) => EditorCommand::ResizePaneBoundary {
					before: other.pane_id,
					after: pane.pane_id,
					axis: SplitDirection::Vertical,
					target: right.saturating_sub(columns),
				},
				(None, None) => {
					return Err("the pane has no horizontal neighbour to resize against".to_owned());
				}
			});
		}
		if rect.height.get() != rows {
			let below = viewport.panes.iter().find(|other| {
				other.pane_id != pane.pane_id
					&& other.rect.screen_row.get() == bottom
					&& other.rect.screen_col.get() < right
					&& other.rect.screen_col.get() + other.rect.width.get() > left
			});
			let above = viewport.panes.iter().find(|other| {
				other.pane_id != pane.pane_id
					&& other.rect.screen_row.get() + other.rect.height.get() == top
					&& other.rect.screen_col.get() < right
					&& other.rect.screen_col.get() + other.rect.width.get() > left
			});
			commands.push(match (below, above) {
				(Some(other), _) => EditorCommand::ResizePaneBoundary {
					before: pane.pane_id,
					after: other.pane_id,
					axis: SplitDirection::Horizontal,
					target: top.saturating_add(rows),
				},
				(None, Some(other)) => EditorCommand::ResizePaneBoundary {
					before: other.pane_id,
					after: pane.pane_id,
					axis: SplitDirection::Horizontal,
					target: bottom.saturating_sub(rows),
				},
				(None, None) => {
					return Err("the pane has no vertical neighbour to resize against".to_owned());
				}
			});
		}
		let moved = !commands.is_empty();
		for (index, command) in commands.into_iter().enumerate() {
			if !self.send(command) {
				// A prior axis was already dispatched. Its outcome must be
				// observed, never labelled a refusal that ran nothing.
				if index > 0 {
					return Ok(true);
				}
				return Err("the editor engine refused the resize".to_owned());
			}
		}
		Ok(moved)
	}

	fn host_plot_exports_for(
		&self,
		projected: impl IntoIterator<Item = (HostPanelId, PaneRect)>,
	) -> Vec<(
		HostPanelId,
		crate::selection::SurfaceIncarnation,
		HostPlotExport,
	)> {
		let mut seen = std::collections::HashSet::new();
		let documents = self.durable_documents_by_buffer();
		projected
			.into_iter()
			.filter_map(|(panel_id, rect)| {
				if !seen.insert(panel_id) {
					return None;
				}
				let entry = self.panels.panels.get(&panel_id)?;
				let PanelContent::Plot(plot) = &entry.content else {
					return None;
				};
				let width = rect.width.get() as f32 * metrics::CELL_WIDTH - 8.0;
				let height =
					rect.height.get() as f32 * metrics::LINE_HEIGHT - PANE_HEADER_HEIGHT - 8.0;
				(width >= 1.0 && height >= 1.0).then(|| {
					(
						panel_id,
						plot.surface_incarnation,
						HostPlotExport {
							status: match entry.status {
								PanelStatus::Fresh => "fresh",
								PanelStatus::Running => "running",
								PanelStatus::Stale => "stale",
								PanelStatus::Orphaned => "orphaned",
							},
							title: plot.display_label.clone(),
							kernel: Arc::clone(&plot.kernel),
							settings_model: plot.plot_settings_model.clone(),
							render_revision: plot.render_revision,
							resize_render_suspended: plot.resize_render_suspended,
							width,
							height,
							recipe: plot.recipe.clone(),
							predicate: plot.publication.map_or_else(
								crate::selection::Predicate::default,
								|publication| {
									self.selection_contexts.predicate_for(
										publication.input,
										&crate::selection::SourceView::HostPanel(panel_id.get()),
									)
								},
							),
							selection_revision: plot
								.publication
								.and_then(|publication| {
									self.selection_contexts.revision(publication.input)
								})
								.unwrap_or(crate::selection::SelectionRevision::ZERO),
							displayed_selection_revision: plot.displayed_selection_revision,
							layout: crate::publication::GridRect {
								col: rect.screen_col.get(),
								row: rect.screen_row.get(),
								width: rect.width.get(),
								height: rect.height.get(),
							},
							// The authored view name: from the source attachment, or, for
							// a view with none (a local source's), from the identity its
							// panel is registered under.
							view_name: plot
								.source_attachment
								.as_ref()
								.map(|attachment| &attachment.identity)
								.or_else(|| {
									self.view_panel_ids
										.iter()
										.find(|(_, candidate)| **candidate == panel_id)
										.map(|((_, identity), _)| identity)
								})
								.and_then(|identity| match identity {
									crate::rune_view::LocalViewIdentity::Named(name) => {
										Some(name.clone())
									}
									crate::rune_view::LocalViewIdentity::Anonymous(_) => None,
								}),
							plot_type: plot.plot_type,
							publication: plot.publication,
							authored_expression: plot
								.source_attachment
								.as_ref()
								.and_then(|attachment| attachment.expression.clone()),
							document: plot.source_attachment.as_ref().and_then(|attachment| {
								documents
									.get(&attachment.source.buffer_id)
									.map(|document| document.get())
							}),
						},
					)
				})
			})
			.collect()
	}

	/// PRODUCT-0010 §5's durable document identity for each live buffer that has
	/// one. The reduced head projects no document bindings and returns none.
	#[cfg(feature = "toron")]
	fn durable_documents_by_buffer(
		&self,
	) -> HashMap<libaryon::core::BufferId, libaryon::core::DocumentId> {
		self.viewport
			.as_ref()
			.and_then(|viewport| Self::projected_document_bindings(viewport).ok())
			.map(|bindings| bindings.0)
			.unwrap_or_default()
	}

	#[cfg(not(feature = "toron"))]
	fn durable_documents_by_buffer(
		&self,
	) -> HashMap<libaryon::core::BufferId, libaryon::core::DocumentId> {
		HashMap::new()
	}

	/// PRODUCT-0158 §2: host panels the run has prepared but not yet filled.
	/// A headless run is finished only when this is zero.
	#[cfg(feature = "toron")]
	pub(crate) fn host_panels_running(&self) -> usize {
		self.panels
			.panels
			.values()
			.filter(|entry| matches!(entry.content, PanelContent::Running))
			.count()
	}

	/// PRODUCT-0154 §7: the publications behind every visible plot, in export
	/// order, captured before the exports are taken so a figure that
	/// republishes in between is refused rather than mixed.
	pub(crate) fn host_plot_publications(&self) -> Vec<Option<crate::selection::Publication>> {
		self.host_plot_exports()
			.into_iter()
			.map(|export| export.publication)
			.collect()
	}

	pub fn set_show_column_types(&mut self, show_column_types: bool) {
		self.show_column_types = show_column_types;
	}

	/// Latest engine status line, if one arrived since the last input.
	pub fn status_message(&self) -> Option<&str> {
		self.status_message.as_deref()
	}

	pub fn take_selection_status(&mut self) -> Option<String> {
		self.selection_status_message.take()
	}

	/// Animation phase while libaryon is performing foreground I/O or semantic
	/// analysis. `None` keeps the application status bar completely idle.
	pub fn busy_spinner_phase(&self) -> Option<usize> {
		self.viewport
			.as_ref()
			.is_some_and(|viewport| viewport.busy)
			.then_some(self.busy_spinner.phase)
	}

	/// Returns the engine's one-shot `:q` request exactly once.
	pub fn take_quit_request(&mut self) -> bool {
		if !self.quit_requested || self.quit_notified {
			return false;
		}
		self.quit_notified = true;
		true
	}

	/// Request a fresh document snapshot. The next projected `document_text`
	/// updates [`Self::cached_content`]. Calls coalesce while a request is
	/// live, but a request issued while one is pending marks the reply stale so
	/// [`Self::poll`] immediately re-queries — the cache always converges on
	/// the state after the last forwarded input.
	pub fn request_content(&mut self) {
		if !self.text_queries.is_empty() {
			self.content_dirty = true;
		} else if self.send(EditorCommand::QueryDocumentText) {
			self.text_queries.push_back(TextQuery::Cache);
			self.content_dirty = false;
		} else {
			// The query never left; retry from the next request or reply.
			self.content_dirty = true;
		}
	}

	pub(crate) fn document_snapshot(
		&self,
		buffer_id: libaryon::core::BufferId,
	) -> Option<(&str, libaryon::core::StateId)> {
		Some((
			self.document_texts.get(&buffer_id)?.as_str(),
			*self.document_state_ids.get(&buffer_id)?,
		))
	}

	/// Split a new empty pane beside the focused one, as the pane menu does.
	#[cfg(test)]
	pub(crate) fn split_new_pane(&mut self) {
		self.send(EditorCommand::NewPane {
			direction: SplitDirection::Vertical,
			language: None,
		});
		self.request_content();
	}

	/// Close every tab showing `buffer_id`, as the tab close action does.
	#[cfg(test)]
	pub(crate) fn close_buffer_tabs(&self, buffer_id: libaryon::core::BufferId) {
		let tabs: Vec<_> = self
			.viewport
			.iter()
			.flat_map(|viewport| viewport.panes.iter())
			.flat_map(|pane| {
				pane.tabs
					.iter()
					.filter(|tab| tab.buffer_id == buffer_id)
					.map(move |tab| (pane.pane_id, tab.view_id))
			})
			.collect();
		for (pane_id, view_id) in tabs {
			self.send(EditorCommand::CloseDocTab { pane_id, view_id });
		}
	}

	pub(crate) fn apply_document_edits(
		&self,
		request_id: libaryon::core::RequestId,
		buffer_id: libaryon::core::BufferId,
		expected_generation: libaryon::core::StateId,
		edits: Vec<libaryon::engine::DocumentTextEdit>,
	) -> bool {
		self.send(EditorCommand::ApplyDocumentEdits {
			request_id,
			buffer_id,
			expected_generation,
			edits,
		})
	}

	pub(crate) fn take_document_edit_results(
		&mut self,
	) -> impl Iterator<Item = libaryon::engine::DocumentEditResult> + '_ {
		self.document_edit_results.drain(..)
	}

	#[cfg(feature = "toron")]
	pub(crate) fn take_plot_writeback_gestures(
		&mut self,
	) -> impl Iterator<Item = PlotWritebackGesture> + '_ {
		self.plot_writeback_gestures.drain(..)
	}

	#[cfg(feature = "toron")]
	pub(crate) fn plot_writeback_context(
		&self,
		panel_id: HostPanelId,
	) -> Option<PlotWritebackContext> {
		let entry = self.panels.panels.get(&panel_id)?;
		let PanelContent::Plot(plot) = &entry.content else {
			return None;
		};
		let attachment = plot.writeback_attachment()?.clone();
		let status = plot_source_attachment_status(
			Some(&attachment),
			matches!(entry.status, PanelStatus::Fresh),
			&self.live_buffer_ids,
			&self.document_state_ids,
			&self.current_rune_view_identities,
		);
		(status == crate::presentation_registry::SourceAttachmentStatus::Attached).then(|| {
			PlotWritebackContext {
				attachment,
				settings: plot.writeback_settings_model().clone(),
				drafts: plot.setting_drafts.clone(),
			}
		})
	}

	#[cfg(feature = "toron")]
	pub(crate) fn show_plot_source_preview(
		&mut self,
		panel_id: HostPanelId,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		authored_settings: PlotSettingsLayer,
		attachment: crate::presentation_registry::PlotSourceAttachment,
		plot_type: Option<crate::plot::core::PlotType>,
	) {
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			..
		}) = self.panels.panels.get_mut(&panel_id)
		{
			plot.show_source_preview(
				display_label,
				kernel,
				authored_settings,
				attachment,
				plot_type,
			);
		}
	}

	#[cfg(feature = "toron")]
	pub(crate) fn discard_plot_source_preview(&mut self, panel_id: HostPanelId) {
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			..
		}) = self.panels.panels.get_mut(&panel_id)
		{
			plot.discard_source_preview();
		}
	}

	#[cfg(feature = "toron")]
	pub(crate) fn promote_plot_source_preview(
		&mut self,
		panel_id: HostPanelId,
		new_generation: libaryon::core::StateId,
		candidate_source: String,
	) -> bool {
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			..
		}) = self.panels.panels.get_mut(&panel_id)
		{
			if !plot.promote_source_preview(new_generation) {
				return false;
			}
			if let Some(attachment) = &plot.source_attachment {
				self.document_texts
					.insert(attachment.source.buffer_id, candidate_source);
				self.document_state_ids
					.insert(attachment.source.buffer_id, new_generation);
			}
			return true;
		}
		false
	}

	/// The note a plot panel's settings inspector shows, if any.
	#[cfg(all(test, feature = "toron"))]
	pub(crate) fn plot_writeback_status(&self, panel_id: HostPanelId) -> Option<String> {
		match &self.panels.panels.get(&panel_id)?.content {
			PanelContent::Plot(plot) => plot.writeback_status.clone(),
			_ => None,
		}
	}

	#[cfg(feature = "toron")]
	pub(crate) fn set_plot_writeback_status(
		&mut self,
		panel_id: HostPanelId,
		status: Option<String>,
	) {
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			..
		}) = self.panels.panels.get_mut(&panel_id)
		{
			plot.writeback_status = status;
		}
	}

	/// Queue an execution barrier after all input already forwarded to the
	/// engine. This deliberately does not coalesce with ordinary cache queries:
	/// its own reply is the proof that Run has crossed the last edit.
	pub fn request_execution_snapshot(&mut self) -> Option<u64> {
		self.active_buffer_id()?;
		self.next_execution_query = self.next_execution_query.saturating_add(1);
		let request = self.next_execution_query;
		if !self.send(EditorCommand::QueryDocumentText) {
			return None;
		}
		self.text_queries.push_back(TextQuery::Execution(request));
		Some(request)
	}

	/// Take a completed execution snapshot. Until this returns `Some`, Run must
	/// remain queued rather than falling back to [`Self::cached_content`].
	pub fn take_execution_snapshot(&mut self, request: u64) -> Option<ExecutionSnapshot> {
		self.execution_snapshots.remove(&request)
	}

	#[cfg(test)]
	pub fn replace_content(&mut self, text: &str) {
		// Optimistic: the engine confirms via the queued query, but Run/Save
		// must never observe a cleared document in the interim.
		if let Some(buffer_id) = self.active_buffer_id() {
			self.document_texts.insert(buffer_id, text.to_owned());
		}
		self.send(EditorCommand::ReplaceDocument {
			text: text.to_owned(),
			language: Some("sql".to_owned()),
			// File-path-shaped identity so libaryon's language services
			// (semantic highlighting, diagnostics) run for this unsaved
			// in-memory document.
			virtual_path: Some("statement.sql".to_owned()),
		});
		self.request_content();
	}

	/// Translate the code pane's pixel size into the engine's cell grid.
	/// Callers pass the actual workspace rectangle (see `sync_workspace_viewport`).
	pub fn resize(&self, width: f32, height: f32) {
		let (columns, rows) = viewport_cells(iced::Size::new(width, height));
		self.send(EditorCommand::Resize(columns, rows));
	}

	pub fn subscription(&self) -> Subscription<EditorMsg> {
		let blink = if self.cursor_blink.window_focused
			&& self.viewport.as_ref().is_some_and(|viewport| {
				prompt_has_cursor(&viewport.input.mode)
					|| viewport.focused_pane().is_some_and(|pane| {
						pane.host_panel.is_none() && pane.markdown_preview.is_none()
					})
			}) {
			time::every(CURSOR_BLINK_TICK).map(EditorMsg::CursorBlinkTick)
		} else {
			Subscription::none()
		};
		let busy_spinner = if self.busy_spinner_phase().is_some() {
			time::every(BUSY_SPINNER_INTERVAL).map(EditorMsg::BusySpinnerTick)
		} else {
			Subscription::none()
		};
		Subscription::batch([
			event::listen_with(|event, status, _window| editor_input_for(&event, status)),
			Subscription::run_with(self.engine_wake.clone(), engine_wake_stream)
				.map(|()| EditorMsg::EngineReady),
			blink,
			busy_spinner,
		])
	}

	/// Drain every available projection and retain only the latest one.
	/// This is deliberately called from Iced's update path, never blocking it.
	pub fn poll(&mut self) -> bool {
		let mut changed = false;
		let mut events = Vec::new();
		while let Ok(event) = self.engine_events.try_recv() {
			if let HostEvent::DocumentEditResult(result) = &event {
				self.document_edit_results.push_back(result.clone());
			}
			events.push(event);
		}
		// No order between the two streams is relied on: events are applied
		// below, after the latest projection, and edit results queue apart.
		while let Ok(viewport) = self.engine_viewports.try_recv() {
			let was_busy = self.viewport.as_ref().is_some_and(|viewport| viewport.busy);
			if viewport.busy && !was_busy {
				self.busy_spinner.restart(time::Instant::now());
			}
			self.quit_requested |= viewport.should_quit;
			if let Some(message) = viewport.status_message.as_ref() {
				self.status_message = Some(message.clone());
			}
			if let (Some(document_text), Some(buffer_id), Some(state_id)) = (
				viewport.document_text.as_ref(),
				viewport.document_text_buffer_id,
				viewport.document_text_state_id,
			) {
				self.document_texts.insert(buffer_id, document_text.clone());
				self.document_state_ids.insert(buffer_id, state_id);
				if let Some(TextQuery::Execution(request)) = self.text_queries.pop_front() {
					self.execution_snapshots.insert(
						request,
						ExecutionSnapshot {
							buffer_id,
							state_id,
							text: document_text.clone(),
						},
					);
				}
				if self.text_queries.is_empty() && self.content_dirty {
					// Input landed after this query was issued; chase
					// it so the cache converges on the latest state.
					self.request_content();
				}
			}
			let live_buffers = viewport
				.panes
				.iter()
				.flat_map(|pane| pane.tabs.iter().map(|tab| tab.buffer_id))
				.collect::<std::collections::HashSet<_>>();
			self.document_texts
				.retain(|buffer_id, _| live_buffers.contains(buffer_id));
			self.document_state_ids
				.retain(|buffer_id, _| live_buffers.contains(buffer_id));
			self.current_rune_view_identities
				.retain(|buffer_id, _| live_buffers.contains(buffer_id));
			self.live_buffer_ids = live_buffers;
			self.reconcile_notebook_outputs(&viewport);
			self.reconcile_preview_blocks(&viewport);
			self.viewport = Some(viewport);
			changed = true;
		}
		// Ordered causality, drained whole every poll: unlike projections these
		// must never be coalesced. Reconciliation runs after the viewport above
		// is current, so a disposal that outruns its projection cannot blank a
		// pane that is still on screen.
		changed |= !events.is_empty();
		self.panels.reconcile(&events, self.viewport.as_ref());
		#[cfg(feature = "toron")]
		{
			changed |= self.reconcile_pending_session_meanings();
			changed |= self.retire_legacy_dashboard_panel();
		}
		changed
	}

	/// Remove every projected occurrence of the retired nested-dashboard role
	/// through libaryon's normal close protocol. This runs after application
	/// meanings reached a terminal reconciliation outcome for the projection.
	#[cfg(feature = "toron")]
	fn retire_legacy_dashboard_panel(&mut self) -> bool {
		let occurrences = self
			.viewport
			.as_ref()
			.into_iter()
			.flat_map(|viewport| viewport.panes.iter())
			.filter(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|panel| panel.panel_id == RETIRED_DASHBOARD_PANEL)
			})
			.map(|pane| (pane.pane_id, pane.view_id))
			.collect::<std::collections::HashSet<_>>();
		self.retired_dashboard_closures
			.retain(|occurrence| occurrences.contains(occurrence));
		let pending = occurrences
			.into_iter()
			.filter(|occurrence| self.retired_dashboard_closures.insert(*occurrence))
			.collect::<Vec<_>>();
		for (pane_id, view_id) in &pending {
			self.send(EditorCommand::CloseDocTab {
				pane_id: *pane_id,
				view_id: *view_id,
			});
		}
		!pending.is_empty()
	}

	fn reconcile_notebook_outputs(&mut self, viewport: &Viewport) {
		let preview_cells = viewport
			.panes
			.iter()
			.filter_map(|pane| pane.markdown_preview.as_ref())
			.flat_map(|preview| preview.cells.iter().map(|cell| cell.identity.clone()))
			.collect::<std::collections::HashSet<_>>();
		self.notebook_outputs
			.retain(|identity, _| preview_cells.contains(identity));
		let source_cells = viewport
			.panes
			.iter()
			.flat_map(|pane| pane.markdown_cells.iter().map(|cell| cell.identity.clone()))
			.collect::<std::collections::HashSet<_>>();
		self.notebook_cell_data
			.retain(|identity, _| source_cells.contains(identity));
	}

	/// Reparse each previewed document whose text actually changed, and forget
	/// the previews that closed.
	fn reconcile_preview_blocks(&mut self, viewport: &Viewport) {
		let previews: Vec<&libaryon::uast::projection::MarkdownPreviewSnapshot> = viewport
			.panes
			.iter()
			.filter_map(|pane| pane.markdown_preview.as_ref())
			.collect();
		let live: std::collections::HashSet<libaryon::core::BufferId> = previews
			.iter()
			.map(|preview| preview.source_buffer_id)
			.collect();
		self.preview_blocks
			.retain(|buffer_id, _| live.contains(buffer_id));
		for preview in previews {
			let digest = {
				let mut hasher = std::collections::hash_map::DefaultHasher::new();
				preview.source_text.hash(&mut hasher);
				hasher.finish()
			};
			let entry = self.preview_blocks.get(&preview.source_buffer_id);
			if entry.is_some_and(|cached| cached.source_digest == digest) {
				continue;
			}
			self.preview_blocks.insert(
				preview.source_buffer_id,
				CachedPreviewBlocks {
					source_digest: digest,
					blocks: parse_markdown_blocks(&preview.source_text),
				},
			);
		}
	}

	fn refresh_selection_emphasis(
		&mut self,
		input: crate::selection::InputIdentity,
		view: &crate::selection::SourceView,
	) {
		let predicate = self
			.selection_contexts
			.own_predicate(input, view)
			.cloned()
			.unwrap_or_default();
		match view {
			crate::selection::SourceView::HostPanel(raw) => {
				let panel_id = HostPanelId::new(*raw);
				if let Some(entry) = self.panels.panels.get_mut(&panel_id) {
					match &mut entry.content {
						PanelContent::Plot(plot) => {
							plot.selection_predicate = predicate;
							let emphasis = crate::plot::common::project_selection_emphasis(
								plot.kernel.as_ref(),
								&plot.selection_predicate,
								&plot.selection_axis_fields,
							);
							plot.emphasis_anchors = emphasis.anchors;
							plot.composite_emphasis = emphasis.composite;
							plot.render_revision = plot.render_revision.wrapping_add(1);
						}
						PanelContent::Table(table) => table.selection_predicate = predicate,
						_ => {}
					}
				}
			}
			crate::selection::SourceView::NotebookCell(identity) => {
				if let Some(output) = self.notebook_outputs.get_mut(identity) {
					match output {
						NotebookCellOutput::Plot { surface } => {
							surface.selection_predicate = predicate;
							let emphasis = crate::plot::common::project_selection_emphasis(
								surface.kernel.as_ref(),
								&surface.selection_predicate,
								&surface.selection_axis_fields,
							);
							surface.emphasis_anchors = emphasis.anchors;
							surface.composite_emphasis = emphasis.composite;
							surface.render_revision = surface.render_revision.wrapping_add(1);
						}
						NotebookCellOutput::Table(table) => table.selection_predicate = predicate,
						_ => {}
					}
				}
			}
		}
	}

	fn selection_rebuild_tasks(
		&mut self,
		change: crate::selection::SelectionChange,
	) -> Task<EditorMsg> {
		if let Some(source) = change.emphasize.as_ref() {
			self.refresh_selection_emphasis(change.input, source);
		}
		let mut tasks = Vec::new();
		for view in change.rebuild {
			let predicate = self.selection_contexts.predicate_for(change.input, &view);
			match view {
				crate::selection::SourceView::HostPanel(raw) => {
					let panel_id = HostPanelId::new(raw);
					if let Some(entry) = self.panels.panels.get_mut(&panel_id) {
						match &mut entry.content {
							PanelContent::Plot(plot) => {
								if let Some(job) =
									plot.begin_selection_rebuild(change.revision, predicate)
								{
									tasks.push(Task::perform(
										crate::selection::run_selection_rebuild(job),
										move |completion| EditorMsg::HostPlot {
											panel_id,
											message: PlotPaneMsg::SelectionRebuilt(completion),
										},
									));
								}
							}
							PanelContent::Table(table) => {
								if let Some(job) =
									table.begin_selection_rebuild(change.revision, predicate)
								{
									tasks.push(Task::perform(
										crate::selection::run_table_rebuild(job),
										move |completion| EditorMsg::HostTableRebuilt {
											panel_id,
											completion,
										},
									));
								}
							}
							_ => {}
						}
					}
				}
				crate::selection::SourceView::NotebookCell(identity) => {
					if let Some(output) = self.notebook_outputs.get_mut(&identity) {
						match output {
							NotebookCellOutput::Plot { surface } => {
								if let Some(job) =
									surface.begin_selection_rebuild(change.revision, predicate)
								{
									let target = identity.clone();
									tasks.push(Task::perform(
										crate::selection::run_selection_rebuild(job),
										move |completion| EditorMsg::NotebookPlot {
											identity: target.clone(),
											message: PlotPaneMsg::SelectionRebuilt(completion),
										},
									));
								}
							}
							NotebookCellOutput::Table(table) => {
								if let Some(job) =
									table.begin_selection_rebuild(change.revision, predicate)
								{
									let target = identity.clone();
									tasks.push(Task::perform(
										crate::selection::run_table_rebuild(job),
										move |completion| EditorMsg::NotebookTableRebuilt {
											identity: target.clone(),
											completion,
										},
									));
								}
							}
							_ => {}
						}
					}
				}
			}
		}
		Task::batch(tasks)
	}

	fn retire_selection_publication(&mut self, publication: crate::selection::Publication) {
		if let Some(change) = self.selection_contexts.retire(publication) {
			let task = self.selection_rebuild_tasks(change);
			self.pending_selection_tasks.push(task);
		}
	}

	pub(crate) fn retire_result_panel_publication(&mut self) {
		let publication =
			self.panels
				.panels
				.get(&RESULT_PANEL)
				.and_then(|entry| match &entry.content {
					PanelContent::Table(table) => Some(table.publication),
					PanelContent::Plot(plot) => plot.publication,
					_ => None,
				});
		if let Some(publication) = publication {
			self.retire_selection_publication(publication);
		}
	}

	pub(crate) fn retire_publication(&mut self, publication: crate::selection::Publication) {
		self.retire_selection_publication(publication);
	}

	pub(crate) fn take_selection_tasks(&mut self) -> Task<EditorMsg> {
		Task::batch(std::mem::take(&mut self.pending_selection_tasks))
	}

	fn apply_selection_intent(
		&mut self,
		intent: crate::selection::SelectionIntent,
	) -> Task<EditorMsg> {
		match self.selection_contexts.apply(intent) {
			Ok(change) => {
				self.selection_status_message = None;
				self.selection_rebuild_tasks(change)
			}
			Err(error) => {
				self.selection_status_message = Some(error.to_string());
				Task::none()
			}
		}
	}

	pub fn update(&mut self, message: EditorMsg) -> Task<EditorMsg> {
		if self.quit_requested {
			return Task::none();
		}
		match message {
			EditorMsg::EngineReady => {
				self.poll();
			}
			EditorMsg::CursorBlinkTick(now) => {
				self.cursor_blink.advance(now);
			}
			EditorMsg::BusySpinnerTick(now) => {
				self.busy_spinner.advance(now);
			}
			EditorMsg::WindowFocused(focused) => {
				self.cursor_blink
					.set_window_focused(focused, time::Instant::now());
			}
			EditorMsg::ActivateDocTab { pane_id, view_id } => {
				self.cursor_blink.note_activity(time::Instant::now());
				self.send(EditorCommand::ActivateDocTab { pane_id, view_id });
				self.request_content();
			}
			EditorMsg::CloseDocTab { pane_id, view_id } => {
				self.cursor_blink.note_activity(time::Instant::now());
				self.send(EditorCommand::CloseDocTab { pane_id, view_id });
				self.request_content();
			}
			EditorMsg::PaneTabAction { pane_id, action } => {
				self.cursor_blink.note_activity(time::Instant::now());
				self.send(EditorCommand::FocusPane(pane_id));
				self.send(match action {
					PaneTabAction::NewPane(direction) => EditorCommand::NewPane {
						direction,
						language: None,
					},
					PaneTabAction::NewTab => EditorCommand::DocTabNew,
				});
				self.request_content();
			}
			EditorMsg::HostPlot { panel_id, message } => {
				let quiet_settle = message.quiet_settle_stamp();
				if let PlotPaneMsg::SelectionRebuilt(completion) = &message
					&& let Err(error) = &completion.result
				{
					self.selection_status_message =
						Some(format!("Selection · rebuild refused: {error}"));
				}
				if let PlotPaneMsg::SelectionRefused(message) = &message {
					self.selection_status_message = Some(message.clone());
					return Task::none();
				}
				if let PlotPaneMsg::SelectionRequested {
					predicate,
					operation,
				} = &message
				{
					let publication =
						self.panels
							.panels
							.get(&panel_id)
							.and_then(|entry| match &entry.content {
								PanelContent::Plot(plot) => plot.publication,
								_ => None,
							});
					let Some(publication) = publication else {
						self.selection_status_message = Some(
							"Selection · this view has no attributable input publication"
								.to_owned(),
						);
						return Task::none();
					};
					return self.apply_selection_intent(crate::selection::SelectionIntent {
						publication,
						source_view: crate::selection::SourceView::HostPanel(panel_id.get()),
						predicate: predicate.clone(),
						operation: *operation,
					});
				}
				if matches!(
					&message,
					PlotPaneMsg::ViewportStarted(_)
						| PlotPaneMsg::ViewportReset(_)
						| PlotPaneMsg::SelectionStarted
				) {
					// PRODUCT-0150 captures a plot press so the workspace mouse
					// area cannot also begin a pane drag. Preserve the focus half of
					// that formerly shared click explicitly at the routed panel id.
					let pane_id = self.viewport.as_ref().and_then(|viewport| {
						viewport
							.panes
							.iter()
							.find(|pane| {
								pane.host_panel
									.as_ref()
									.is_some_and(|panel| panel.panel_id == panel_id)
							})
							.map(|pane| pane.pane_id)
					});
					if let Some(pane_id) = pane_id {
						self.cursor_blink.note_activity(time::Instant::now());
						self.send(EditorCommand::FocusPane(pane_id));
						self.request_content();
					}
				}
				#[cfg(feature = "toron")]
				match &message {
					PlotPaneMsg::SettingChanged(key, value) => {
						self.plot_writeback_gestures
							.push_back(PlotWritebackGesture::Preview {
								panel_id,
								key: *key,
								value: value.clone(),
							});
					}
					PlotPaneMsg::SettingSubmitted(key, displayed_pane_value) => {
						self.plot_writeback_gestures
							.push_back(PlotWritebackGesture::Commit {
								panel_id,
								key: *key,
								displayed_pane_value: displayed_pane_value.clone(),
							});
					}
					PlotPaneMsg::SettingReset(key) => {
						self.plot_writeback_gestures
							.push_back(PlotWritebackGesture::Reset {
								panel_id,
								key: *key,
							});
					}
					PlotPaneMsg::CancelSettingPreview => {
						self.plot_writeback_gestures
							.push_back(PlotWritebackGesture::Cancel { panel_id });
					}
					PlotPaneMsg::UpdateStructuredHit { .. }
					| PlotPaneMsg::SeriesVisibility(_)
					| PlotPaneMsg::SelectionRequested { .. }
					| PlotPaneMsg::SelectionStarted
					| PlotPaneMsg::SelectionRefused(_)
					| PlotPaneMsg::SelectionRebuilt(_)
					| PlotPaneMsg::RasterRequested(_)
					| PlotPaneMsg::RasterCompleted(_)
					| PlotPaneMsg::ToggleSettingsInspector
					| PlotPaneMsg::ViewportStarted(_)
					| PlotPaneMsg::ViewportChanged { .. }
					| PlotPaneMsg::ViewportReset(_)
					| PlotPaneMsg::ViewportSettled(_) => {}
				}
				if let Some(job) = self.panels.update_plot(panel_id, message) {
					return Task::perform(
						crate::plot::raster::run_raster_job(job),
						move |completion| EditorMsg::HostPlot {
							panel_id,
							message: PlotPaneMsg::RasterCompleted(completion),
						},
					);
				}
				if let Some(stamp) = quiet_settle {
					return Task::perform(
						async move {
							tokio::time::sleep(VIEWPORT_QUIET_SETTLE).await;
							stamp
						},
						move |stamp| EditorMsg::HostPlot {
							panel_id,
							message: PlotPaneMsg::ViewportSettled(stamp),
						},
					);
				}
			}
			EditorMsg::NotebookPlot { identity, message } => {
				let quiet_settle = message.quiet_settle_stamp();
				if let PlotPaneMsg::SelectionRebuilt(completion) = &message
					&& let Err(error) = &completion.result
				{
					self.selection_status_message =
						Some(format!("Selection · rebuild refused: {error}"));
				}
				if let PlotPaneMsg::SelectionRefused(message) = &message {
					self.selection_status_message = Some(message.clone());
					return Task::none();
				}
				if let PlotPaneMsg::SelectionRequested {
					predicate,
					operation,
				} = &message
				{
					let publication =
						self.notebook_outputs
							.get(&identity)
							.and_then(|output| match output {
								NotebookCellOutput::Plot { surface } => surface.publication,
								_ => None,
							});
					let Some(publication) = publication else {
						self.selection_status_message = Some(
							"Selection · this view has no attributable input publication"
								.to_owned(),
						);
						return Task::none();
					};
					return self.apply_selection_intent(crate::selection::SelectionIntent {
						publication,
						source_view: crate::selection::SourceView::NotebookCell(identity),
						predicate: predicate.clone(),
						operation: *operation,
					});
				}
				let job =
					self.notebook_outputs
						.get_mut(&identity)
						.and_then(|output| match output {
							NotebookCellOutput::Plot { surface } => surface.update(message),
							_ => None,
						});
				if let Some(job) = job {
					return Task::perform(
						crate::plot::raster::run_raster_job(job),
						move |completion| EditorMsg::NotebookPlot {
							identity: identity.clone(),
							message: PlotPaneMsg::RasterCompleted(completion),
						},
					);
				}
				if let Some(stamp) = quiet_settle {
					return Task::perform(
						async move {
							tokio::time::sleep(VIEWPORT_QUIET_SETTLE).await;
							stamp
						},
						move |stamp| EditorMsg::NotebookPlot {
							identity: identity.clone(),
							message: PlotPaneMsg::ViewportSettled(stamp),
						},
					);
				}
			}
			EditorMsg::HostTableSelection { panel_id, event } => {
				let resolved =
					self.panels
						.panels
						.get(&panel_id)
						.and_then(|entry| match &entry.content {
							PanelContent::Table(table) => Some((
								table.publication,
								crate::selection::table_event_predicate(&table.frame, &event),
							)),
							_ => None,
						});
				let Some((publication, result)) = resolved else {
					return Task::none();
				};
				match result {
					Ok((predicate, operation)) => {
						return self.apply_selection_intent(crate::selection::SelectionIntent {
							publication,
							source_view: crate::selection::SourceView::HostPanel(panel_id.get()),
							predicate,
							operation,
						});
					}
					Err(error) => self.selection_status_message = Some(error.to_string()),
				}
			}
			EditorMsg::NotebookTableSelection { identity, event } => {
				let resolved =
					self.notebook_outputs
						.get(&identity)
						.and_then(|output| match output {
							NotebookCellOutput::Table(table) => Some((
								table.publication,
								crate::selection::table_event_predicate(&table.frame, &event),
							)),
							_ => None,
						});
				let Some((publication, result)) = resolved else {
					return Task::none();
				};
				match result {
					Ok((predicate, operation)) => {
						return self.apply_selection_intent(crate::selection::SelectionIntent {
							publication,
							source_view: crate::selection::SourceView::NotebookCell(identity),
							predicate,
							operation,
						});
					}
					Err(error) => self.selection_status_message = Some(error.to_string()),
				}
			}
			EditorMsg::HostTableRebuilt {
				panel_id,
				completion,
			} => {
				if let Err(error) = &completion.result {
					self.selection_status_message =
						Some(format!("Selection · rebuild refused: {error}"));
				}
				if let Some(PanelEntry {
					content: PanelContent::Table(table),
					..
				}) = self.panels.panels.get_mut(&panel_id)
				{
					table.complete_selection_rebuild(completion);
				}
			}
			EditorMsg::NotebookTableRebuilt {
				identity,
				completion,
			} => {
				if let Err(error) = &completion.result {
					self.selection_status_message =
						Some(format!("Selection · rebuild refused: {error}"));
				}
				if let Some(NotebookCellOutput::Table(table)) =
					self.notebook_outputs.get_mut(&identity)
				{
					table.complete_selection_rebuild(completion);
				}
			}
			EditorMsg::Input(InputEvent::Key {
				code: KeyCode::Char('v'),
				modifiers,
			}) if modifiers.contains(Modifiers::CONTROL) && self.is_insert_mode() => {
				self.cursor_blink.note_activity(time::Instant::now());
				return iced::clipboard::read()
					.map(|text| EditorMsg::Paste(text.unwrap_or_default()));
			}
			EditorMsg::Input(input) => {
				self.cursor_blink.note_activity(time::Instant::now());
				if std::env::var_os("POLARITON_INPUT_TRACE").is_some() {
					eprintln!("[input-trace] forwarding to engine: {input:?}");
				}
				match self.input.try_send(input) {
					Ok(()) => {}
					Err(std::sync::mpsc::TrySendError::Disconnected(_)) => return Task::none(),
					Err(error) => {
						eprintln!("Editor engine rejected input: {error}");
						return Task::none();
					}
				}
				self.status_message = None;
				self.request_content();
			}
			EditorMsg::Paste(text) => {
				self.cursor_blink.note_activity(time::Instant::now());
				match self.input.try_send(InputEvent::Paste(text)) {
					Ok(()) => {}
					Err(std::sync::mpsc::TrySendError::Disconnected(_)) => return Task::none(),
					Err(error) => {
						eprintln!("Editor engine rejected paste: {error}");
						return Task::none();
					}
				}
				self.status_message = None;
				self.request_content();
			}
			EditorMsg::Scroll(delta) => {
				self.send(EditorCommand::ScrollViewport(delta));
			}
			EditorMsg::MinimapGoto { pane_id, line } => {
				self.send(EditorCommand::FocusPane(pane_id));
				self.send(EditorCommand::ScrollViewportToLine(line));
			}
			EditorMsg::UastGraphNode {
				inspector_view_id,
				selection,
			} => {
				self.send(EditorCommand::ActivateUastGraphNode {
					inspector_view_id,
					selection,
				});
			}
			EditorMsg::PointerMoved(position) => {
				// The mouse_area is anchored at the editor origin, so this is
				// authoritative editor-local space. Learn the window offset from
				// it while we can.
				if let Some(raw) = self.last_raw_window {
					self.pointer_offset =
						Some(iced::Vector::new(raw.x - position.x, raw.y - position.y));
				}
				self.apply_pointer(position);
			}
			EditorMsg::RawCursorMoved(window) => {
				self.last_raw_window = Some(window);
				// Only useful once the offset is known; until then the
				// mouse_area is the source of truth.
				if let Some(offset) = self.pointer_offset {
					self.apply_pointer(iced::Point::new(window.x - offset.x, window.y - offset.y));
				}
			}
			EditorMsg::Click => {
				self.cursor_blink.note_activity(time::Instant::now());
				// A pane header may publish its more specific press before the
				// workspace-wide mouse area publishes this generic click. Do not let
				// the divider hit band steal a drag the header already owns.
				if self.pane_drag.is_none() && !self.begin_divider_candidate() {
					self.click_at_pointer();
					self.begin_pane_drag();
				}
			}
			EditorMsg::PaneDragStarted(pane_id) => {
				self.cursor_blink.note_activity(time::Instant::now());
				self.drag = None;
				self.divider_candidate = None;
				self.send(EditorCommand::FocusPane(pane_id));
				self.request_content();
				self.begin_pane_drag_for(pane_id);
			}
			EditorMsg::Release => {
				if let Some(candidate) = self.divider_candidate.take() {
					self.click_at(candidate.origin);
				}
				self.drag = None;
				self.finish_pane_drag();
			}
		}
		Task::none()
	}

	pub fn view(&self) -> Element<'_, EditorMsg> {
		let Some(viewport) = self.viewport.as_ref() else {
			return container(
				text("Starting editor…")
					.font(EDITOR_FONT)
					.size(metrics::TEXT_SIZE),
			)
			.padding(12)
			.width(Length::Fill)
			.height(Length::Fill)
			.into();
		};
		let palette = viewport.ui_palette;
		let editor_background = color(palette.editor_background);
		// Every projected pane is drawn at its engine-assigned rect: layout
		// topology is Baryon's, pixels are Polariton's.
		let mut layers: Vec<Element<'_, EditorMsg>> = Vec::with_capacity(viewport.panes.len() + 2);
		layers.push(
			container(Space::new())
				.width(Length::Fill)
				.height(Length::Fill)
				.style(move |_| container::Style {
					background: Some(Background::Color(editor_background)),
					..Default::default()
				})
				.into(),
		);
		for pane in &viewport.panes {
			let focused = pane.pane_id == viewport.focused_pane_id;
			let content = if let Some(graph) = pane.uast_graph.as_ref() {
				uast_graph_surface(graph, pane.view_id, palette)
			} else if let Some(preview) = pane.markdown_preview.as_ref() {
				markdown_preview_surface(
					preview,
					self.preview_blocks
						.get(&preview.source_buffer_id)
						.map_or(&[][..], |cached| cached.blocks.as_slice()),
					palette,
					&self.notebook_outputs,
					self.show_column_types,
				)
			} else {
				match pane.host_panel.as_ref() {
					Some(panel) => self.panels.surface(
						panel,
						palette,
						self.show_column_types,
						&self.live_buffer_ids,
						&self.document_state_ids,
						&self.current_rune_view_identities,
					),
					None => {
						text_pane_surface(pane, palette, focused && self.cursor_blink.visible())
					}
				}
			};
			let content = pane_surface(pane, focused, palette, content);
			layers.push(positioned(
				pane.rect.screen_col.get() as f32 * metrics::CELL_WIDTH,
				pane.rect.screen_row.get() as f32 * metrics::LINE_HEIGHT,
				pane.rect.width.get() as f32 * metrics::CELL_WIDTH,
				pane.rect.height.get() as f32 * metrics::LINE_HEIGHT,
				content,
			));
		}
		// Put the exact pixel candidate strip above pane content: otherwise a child
		// editor/table captures presses in the engine's expanded hit cells and
		// makes the promised grab area unreachable. The resize cursor makes that
		// invisible strip discoverable without widening layout space.
		for divider in &viewport.dividers {
			let candidate = divider_candidate_rect_px(divider, DIVIDER_GRAB_PROXIMITY_PX);
			if candidate.width <= 0.0 || candidate.height <= 0.0 {
				continue;
			}
			let interaction = match divider.axis {
				SplitDirection::Vertical => mouse::Interaction::ResizingHorizontally,
				SplitDirection::Horizontal => mouse::Interaction::ResizingVertically,
			};
			layers.push(positioned(
				candidate.x,
				candidate.y,
				candidate.width,
				candidate.height,
				// Capture the press only. `mouse_area::on_move` reports
				// coordinates relative to *this* overlay's bounds, which sit at
				// the divider's offset — publishing them would corrupt
				// `last_pointer` into the wrong coordinate space. The outer
				// mouse_area, anchored at the editor origin, owns pointer
				// tracking and reports correct cell-space coordinates.
				mouse_area(
					container(Space::new())
						.width(Length::Fill)
						.height(Length::Fill),
				)
				.on_press(EditorMsg::Click)
				.interaction(interaction)
				.into(),
			));
		}
		if let Some(drag) = self.pane_drag
			&& let Some((target, edge)) = drag.target
			&& let Some(pane) = viewport.panes.iter().find(|pane| pane.pane_id == target)
		{
			let bounds = pane_pixel_rect(pane.rect);
			let overlay = drop_overlay_rect(bounds, edge);
			let accent = color(palette.accent);
			layers.push(positioned(
				overlay.x,
				overlay.y,
				overlay.width,
				overlay.height,
				container(Space::new())
					.width(Length::Fill)
					.height(Length::Fill)
					.style(move |_| container::Style {
						background: Some(Background::Color(Color { a: 0.18, ..accent })),
						border: iced::Border {
							color: accent,
							width: 2.0,
							radius: 0.0.into(),
						},
						..Default::default()
					})
					.into(),
			));
		}
		let panes = mouse_area(stack(layers).width(Length::Fill).height(Length::Fill))
			.on_move(EditorMsg::PointerMoved)
			.on_press(EditorMsg::Click)
			.on_release(EditorMsg::Release)
			.on_scroll(|delta| {
				let lines = match delta {
					mouse::ScrollDelta::Lines { y, .. } => (y * 3.0).round() as i32,
					mouse::ScrollDelta::Pixels { y, .. } => {
						(y / metrics::LINE_HEIGHT).round() as i32
					}
				};
				EditorMsg::Scroll(-lines)
			});
		let content: Element<'_, EditorMsg> = match prompt_line(viewport, self.status_message()) {
			Some(prompt) => stack![
				panes,
				container(command_bar(
					prompt,
					prompt_cursor_byte(viewport),
					self.cursor_blink.visible(),
					palette,
				))
				.width(Length::Fill)
				.height(Length::Fill)
				.align_y(iced::alignment::Vertical::Bottom),
			]
			.into(),
			None => panes.into(),
		};
		container(content)
			.width(Length::Fill)
			.height(Length::Fill)
			.into()
	}

	pub fn shutdown(&mut self) {
		if let Some(engine) = self.engine.take() {
			let _ = engine.shutdown();
		}
	}

	/// Relinquish the engine when the owning GUI process is already exiting.
	///
	/// Joining here can make language-worker teardown part of the user's
	/// perceived close latency. Baryon's frontend deliberately uses the same
	/// process-owned lifetime: the engine has either accepted `:q`, or process
	/// termination is about to reclaim it. Ordinary `CodeEditor` drops still
	/// use [`Self::shutdown`] so tests and non-process owners remain tidy.
	pub fn detach_for_process_exit(&mut self) {
		if let Some(engine) = self.engine.take() {
			engine.detach();
		}
	}

	fn send(&self, command: EditorCommand) -> bool {
		if self.quit_requested {
			return false;
		}
		match self.commands.try_send(command) {
			Ok(()) => true,
			Err(std::sync::mpsc::TrySendError::Disconnected(_)) => false,
			Err(error) => {
				eprintln!("Editor engine rejected command: {error}");
				false
			}
		}
	}

	/// Pointer pixel position -> engine cell coordinates.
	fn cell_at(point: iced::Point) -> (u32, u32) {
		(
			(point.x.max(0.0) / metrics::CELL_WIDTH) as u32,
			(point.y.max(0.0) / metrics::LINE_HEIGHT) as u32,
		)
	}

	/// Start a drag when the press lands in an engine-published divider hit
	/// rectangle. Returns false when it did not, so the press falls through to
	/// cursor placement.
	/// Route an editor-local pointer position into any active drag. Shared by
	/// the mouse_area (editor-local) and the subscription (window, converted),
	/// so `last_pointer` only ever holds editor-local coordinates.
	fn apply_pointer(&mut self, position: iced::Point) {
		self.last_pointer = Some(position);
		if self.update_pane_drag() {
			return;
		}
		self.update_divider_gesture();
	}

	fn begin_divider_candidate(&mut self) -> bool {
		let (Some(viewport), Some(point)) = (self.viewport.as_ref(), self.last_pointer) else {
			return false;
		};
		let Some(divider) =
			divider_candidate_at(&viewport.dividers, point, DIVIDER_GRAB_PROXIMITY_PX)
		else {
			return false;
		};
		self.divider_candidate = Some(DividerCandidate {
			divider,
			origin: point,
		});
		true
	}

	fn update_divider_gesture(&mut self) -> bool {
		if let Some(candidate) = self.divider_candidate {
			let Some(pointer) = self.last_pointer else {
				return true;
			};
			if !drag_activation_reached(candidate.origin, pointer, DRAG_ACTIVATION_DEADBAND_PX) {
				return true;
			}
			self.drag = Some(divider_drag_from_candidate(candidate));
			self.divider_candidate = None;
		}

		// Continuous resize: every sample after promotion becomes a boundary
		// target, so the split tracks the cursor.
		if let Some(command) = self.divider_drag_command() {
			self.send(command);
			return true;
		}
		false
	}

	fn divider_drag_command(&self) -> Option<EditorCommand> {
		let drag = self.drag?;
		let (column, row) = Self::cell_at(self.last_pointer?);
		let position = match drag.axis {
			SplitDirection::Vertical => column,
			SplitDirection::Horizontal => row,
		};
		Some(EditorCommand::ResizePaneBoundary {
			before: drag.before,
			after: drag.after,
			axis: drag.axis,
			target: position.saturating_sub(drag.grab_offset),
		})
	}

	fn begin_pane_drag(&mut self) {
		let (Some(viewport), Some(pointer)) = (self.viewport.as_ref(), self.last_pointer) else {
			return;
		};
		let pane = viewport.panes.iter().find(|pane| {
			let rect = pane_pixel_rect(pane.rect);
			rect.contains(pointer) && pointer.y < rect.y + PANE_HEADER_HEIGHT
		});
		if let Some(pane) = pane {
			self.begin_pane_drag_for(pane.pane_id);
		}
	}

	fn begin_pane_drag_for(&mut self, source: libaryon::core::PaneId) {
		let Some(origin) = self.last_pointer else {
			return;
		};
		self.pane_drag = Some(PaneDrag {
			source,
			origin,
			target: None,
		});
	}

	/// Recompute the drop target from the current projected pane rectangles.
	/// Polariton describes only a geometric intention; the engine owns the
	/// topology mutation that happens when the mouse is released.
	fn update_pane_drag(&mut self) -> bool {
		let Some(mut drag) = self.pane_drag else {
			return false;
		};
		let Some(pointer) = self.last_pointer else {
			return true;
		};
		if !drag_activation_reached(drag.origin, pointer, DRAG_ACTIVATION_DEADBAND_PX) {
			return true;
		}
		let Some(viewport) = self.viewport.as_ref() else {
			return true;
		};
		drag.target = viewport
			.panes
			.iter()
			.filter(|pane| pane.pane_id != drag.source)
			.find(|pane| pane_pixel_rect(pane.rect).contains(pointer))
			.map(|pane| (pane.pane_id, drop_edge(pane_pixel_rect(pane.rect), pointer)));
		self.pane_drag = Some(drag);
		true
	}

	fn finish_pane_drag(&mut self) {
		let Some(drag) = self.pane_drag.take() else {
			return;
		};
		let Some(pointer) = self.last_pointer else {
			return;
		};
		if !drag_activation_reached(drag.origin, pointer, DRAG_ACTIVATION_DEADBAND_PX) {
			return;
		}
		if let Some((target, edge)) = drag.target {
			self.send(EditorCommand::MovePane {
				source: drag.source,
				target,
				edge,
			});
		}
	}

	fn click_at_pointer(&mut self) {
		let Some(pointer) = self.last_pointer else {
			return;
		};
		self.click_at(pointer);
	}

	fn click_at(&mut self, pointer: iced::Point) {
		let Some(viewport) = self.viewport.as_ref() else {
			return;
		};
		let (column, row) = Self::cell_at(pointer);
		let Some(pane) = viewport.panes.iter().find(|pane| {
			column >= pane.rect.screen_col.get()
				&& column < pane.rect.right().get()
				&& row >= pane.rect.screen_row.get()
				&& row < pane.rect.bottom().get()
		}) else {
			return;
		};
		self.send(EditorCommand::FocusPane(pane.pane_id));
		let pane_top = pane.rect.screen_row.get() as f32 * metrics::LINE_HEIGHT;
		if pane.host_panel.is_some() || pointer.y < pane_top + PANE_HEADER_HEIGHT {
			self.request_content();
			return;
		}
		let local_y = pointer.y - pane_top - PANE_HEADER_HEIGHT;
		let local_x = pointer.x - pane.rect.screen_col.get() as f32 * metrics::CELL_WIDTH;
		let row = (local_y.max(0.0) / metrics::LINE_HEIGHT).floor() as usize;
		// `visible_rows` is `render_rows` minus the wrapped rows scrolled off
		// above the viewport, matching what `view` actually laid out.
		let Some(visible_row) = pane.visible_rows.get(row) else {
			return;
		};
		let column =
			((local_x - pane_gutter_width(pane)).max(0.0) / metrics::CELL_WIDTH).floor() as u32;
		let target =
			CursorPosition::new(visible_row.line, click_column_for_row(visible_row, column));
		if pane.is_file_browser || pane.is_git_status_panel {
			let now = time::Instant::now();
			let double_click = self.last_navigation_click.is_some_and(
				|(previous_pane, previous_line, previous_at)| {
					previous_pane == pane.pane_id
						&& previous_line == visible_row.line
						&& now.saturating_duration_since(previous_at) <= DOUBLE_CLICK_INTERVAL
				},
			);
			if !double_click {
				self.last_navigation_click = Some((pane.pane_id, visible_row.line, now));
			}
			if pane.is_file_browser {
				self.send(EditorCommand::ClickBrowserEntry {
					line: visible_row.line,
					double_click,
				});
			} else if double_click {
				self.send(EditorCommand::OpenGitStatusEntry(visible_row.line));
			} else {
				self.send(EditorCommand::ClickCursor(target));
			}
			self.request_content();
			return;
		}
		self.send(EditorCommand::ClickCursor(target));
		self.request_content();
	}

	fn is_insert_mode(&self) -> bool {
		self.viewport
			.as_ref()
			.is_some_and(|viewport| viewport.input.mode == EditorMode::Insert)
	}
}

fn polariton_engine_config(
	initial_file: Option<String>,
	divider_reservation: PaneDividerReservation,
	init_script: Option<std::path::PathBuf>,
	initial_viewport: Option<(u16, u16)>,
) -> EngineConfig {
	EngineConfig {
		initial_file,
		initial_viewport,
		init_script,
		init_entrypoint: "editor".to_string(),
		divider_reservation,
		// Test engines must never touch the user's real command history.
		persistent_history: !cfg!(test),
		..EngineConfig::default()
	}
}

impl Drop for CodeEditor {
	fn drop(&mut self) {
		self.shutdown();
	}
}

struct ProjectedLine {
	doc_line: u64,
	fragments: Vec<StyledFragment>,
	show_gutter: bool,
}

#[derive(Clone)]
struct StyledFragment {
	text: String,
	foreground: Color,
	background: Option<Color>,
	underline: bool,
}

/// Match Baryon's deliberately theme-independent whitespace ink. Whitespace
/// must remain visible even when a syntax theme maps its whitespace token to
/// the editor background.
const VISIBLE_WHITESPACE_COLOR: Rgb = Rgb::new(76, 86, 106);

fn highlight_span_at(
	spans: &[HighlightSpan],
	byte: libaryon::core::DocByte,
) -> Option<HighlightSpan> {
	let before = spans.partition_point(|span| span.start <= byte);
	spans[..before]
		.iter()
		.rev()
		.find(|span| byte < span.end)
		.copied()
}

fn project_lines(
	pane: &libaryon::uast::projection::PaneViewport,
	default_foreground: Rgb,
	cursor_color: Rgb,
	show_cursor: bool,
) -> Vec<ProjectedLine> {
	use libaryon::core::TAB_SIZE;

	let mut lines = Vec::new();
	let mut current: Option<ProjectedLine> = None;
	let mut cursor_rendered = false;
	let initial_window = pane
		.row_window
		.filter(|window| window.line.get() == pane.viewport_start_line.get());
	let mut display_column = initial_window.map_or(0, |window| window.start_offset.get());
	let mut line_has_content = initial_window.is_some()
		&& pane
			.visible_rows
			.first()
			.is_some_and(|row| row.line == pane.viewport_start_line && row.start_byte.is_none());
	let fallback_first_line = pane.viewport_start_line.get();
	let fallback_last_line = fallback_first_line
		.saturating_add(u64::from(pane.viewport_line_count.max(1)))
		.saturating_sub(1);
	let last_visible_line = pane
		.visible_rows
		.iter()
		.map(|row| row.line.get())
		.max()
		.unwrap_or(fallback_last_line);
	let line_is_visible = |line: u64| {
		if pane.visible_rows.is_empty() {
			(fallback_first_line..=fallback_last_line).contains(&line)
		} else {
			pane.visible_rows.iter().any(|row| row.line.get() == line)
		}
	};
	'tokens: for token in &pane.tokens {
		if token.text.is_empty() {
			continue;
		}
		let token_line = token.absolute_start_line.get();
		if token_line > last_visible_line {
			break;
		}
		if current
			.as_ref()
			.is_none_or(|line| line.doc_line != token_line)
		{
			if let Some(line) = current.take() {
				lines.push(line);
			}
			current = line_is_visible(token_line).then_some(ProjectedLine {
				doc_line: token_line,
				fragments: Vec::new(),
				show_gutter: true,
			});
		}
		let mut byte = token.absolute_start_byte.get();
		let mut line_number = token_line;
		let mut line_visible = line_is_visible(line_number);
		let token_text = String::from_utf8_lossy(&token.text);
		for cell in libaryon::core::text::display_cells(token_text.as_bytes()) {
			let grapheme = &token_text[cell.byte_start..cell.byte_end];
			let byte_len = (cell.byte_end - cell.byte_start) as u64;
			if line_number > last_visible_line {
				break 'tokens;
			}
			if !line_visible {
				if grapheme == "\n" {
					line_number = line_number.saturating_add(1);
					line_visible = line_is_visible(line_number);
					current = line_visible.then_some(ProjectedLine {
						doc_line: line_number,
						fragments: Vec::new(),
						show_gutter: true,
					});
					display_column = 0;
					line_has_content = false;
				}
				byte = byte.saturating_add(byte_len);
				continue;
			}
			let foreground =
				highlight_span_at(&pane.highlights, libaryon::core::DocByte::new(byte))
					.and_then(|highlight| pane.theme_colors[highlight.category as usize])
					.unwrap_or(default_foreground);
			let foreground = if token.is_folded {
				cursor_color
			} else {
				foreground
			};
			let selected = pane.selection_ranges.iter().any(|(start, end)| {
				start.get() <= byte.saturating_add(byte_len).saturating_sub(1) && end.get() >= byte
			});
			let cursor = show_cursor && pane.cursor_abs_byte.get() == byte;
			cursor_rendered |= cursor;
			let underline = pane.diagnostics.iter().any(|diagnostic| {
				diagnostic.start.get() < byte.saturating_add(byte_len)
					&& diagnostic.end.get() > byte
			});
			let content_background = if selected {
				Some(Color::from_rgb8(55, 78, 104))
			} else if token.is_folded {
				Some(Color {
					a: 0.22,
					..color(cursor_color)
				})
			} else {
				None
			};
			let background = if cursor {
				Some(color(cursor_color))
			} else {
				content_background
			};
			if grapheme == "\n" {
				if pane.visible_whitespace {
					push_fragment(
						current.as_mut().expect("line initialized"),
						"¬".to_owned(),
						color(VISIBLE_WHITESPACE_COLOR),
						background,
						underline,
					);
				}
				if let Some(line) = current.take() {
					lines.push(line);
				}
				line_number = line_number.saturating_add(1);
				line_visible = line_is_visible(line_number);
				current = line_visible.then_some(ProjectedLine {
					doc_line: line_number,
					fragments: Vec::new(),
					show_gutter: true,
				});
				byte = byte.saturating_add(1);
				display_column = 0;
				line_has_content = false;
				continue;
			}

			let trailing = line_has_content
				&& token_text[cell.byte_end..]
					.split_once('\n')
					.is_some_and(|(rest, _)| {
						rest.chars()
							.all(|character| matches!(character, ' ' | '\t'))
					});
			let (text, foreground) = match grapheme {
				"\t" => {
					let width = TAB_SIZE as u64 - (display_column % u64::from(TAB_SIZE));
					let head = if pane.visible_whitespace {
						if trailing { '~' } else { '▸' }
					} else {
						' '
					};
					let mut text = String::with_capacity(width as usize);
					text.push(head);
					text.extend(std::iter::repeat_n(' ', width.saturating_sub(1) as usize));
					(
						text,
						if pane.visible_whitespace {
							VISIBLE_WHITESPACE_COLOR
						} else {
							foreground
						},
					)
				}
				" " if pane.visible_whitespace => (
					if trailing { "~" } else { "␣" }.to_owned(),
					VISIBLE_WHITESPACE_COLOR,
				),
				"\u{00a0}" if pane.visible_whitespace => ("⍽".to_owned(), VISIBLE_WHITESPACE_COLOR),
				text if pane.visible_whitespace && text.chars().all(char::is_whitespace) => {
					("␣".to_owned(), VISIBLE_WHITESPACE_COLOR)
				}
				_ => (grapheme.to_owned(), foreground),
			};
			if !grapheme.chars().all(char::is_whitespace) {
				line_has_content = true;
			}
			let line = current.as_mut().expect("line initialized");
			if cursor && grapheme == "\t" {
				let first_end = text
					.char_indices()
					.nth(1)
					.map_or(text.len(), |(offset, _)| offset);
				push_fragment(
					line,
					text[..first_end].to_owned(),
					color(foreground),
					background,
					underline,
				);
				if first_end < text.len() {
					push_fragment(
						line,
						text[first_end..].to_owned(),
						color(foreground),
						content_background,
						underline,
					);
				}
			} else {
				push_fragment(line, text, color(foreground), background, underline);
			}
			display_column = display_column.saturating_add(if grapheme == "\t" {
				TAB_SIZE as u64 - (display_column % u64::from(TAB_SIZE))
			} else {
				u64::from(cell.width.max(1))
			});
			byte = byte.saturating_add(byte_len);
		}
	}
	if let Some(line) = current {
		lines.push(line);
	}
	// The placeholder must exist before the cursor fallback runs: an empty
	// document has no tokens, and the cursor still needs a line to land on.
	if lines.is_empty() {
		lines.push(ProjectedLine {
			doc_line: pane.viewport_start_line.get(),
			fragments: Vec::new(),
			show_gutter: true,
		});
	}
	if show_cursor && !cursor_rendered {
		let cursor_line = pane.cursor_abs_pos.line.get();
		if let Some(line) = lines.iter_mut().find(|line| line.doc_line == cursor_line) {
			push_fragment(
				line,
				" ".to_owned(),
				color(default_foreground),
				Some(color(cursor_color)),
				false,
			);
		}
	}
	lines
}

/// Split physical lines using the engine's visual-row projection. This keeps
/// Iced's text output aligned with libaryon's wrapping and scroll anchor rather
/// than letting the frontend independently decide where a line wraps.
///
/// `visible_rows` (not `render_rows`) drives the split: when the viewport
/// starts partway through a wrapped line, that line's scrolled-off rows are
/// absent and their characters must be dropped, not rendered.
fn wrap_projected_lines(
	lines: Vec<ProjectedLine>,
	pane: &libaryon::uast::projection::PaneViewport,
) -> Vec<ProjectedLine> {
	lines
		.into_iter()
		.flat_map(|line| {
			let window = pane
				.row_window
				.filter(|window| window.line.get() == line.doc_line);
			let mut starts = pane
				.visible_rows
				.iter()
				.filter(|row| row.line.get() == line.doc_line)
				.map(|row| {
					let absolute = row
						.start_offset
						.map_or(u64::from(row.start_col.get()), |offset| offset.get());
					absolute.saturating_sub(window.map_or(0, |window| window.start_offset.get()))
				})
				.collect::<Vec<_>>();
			starts.sort_unstable();
			starts.dedup();
			let width = ((pane.rect.width.get() as f32 * metrics::CELL_WIDTH
				- pane_gutter_width(pane)
				- 8.0)
				/ metrics::CELL_WIDTH)
				.floor()
				.max(1.0) as u64;
			wrap_line_at_starts(line, &starts, width, window.is_some())
		})
		.collect()
}

fn wrap_line_at_starts(
	line: ProjectedLine,
	starts: &[u64],
	row_width: u64,
	windowed: bool,
) -> Vec<ProjectedLine> {
	if starts.is_empty() {
		return vec![line];
	}
	let mut wrapped = starts
		.iter()
		.map(|start| ProjectedLine {
			doc_line: line.doc_line,
			fragments: Vec::new(),
			// A row starting mid-line is a wrap continuation (or a scrolled
			// partial line); only the physical line start carries the number.
			show_gutter: line.show_gutter && !windowed && *start == 0,
		})
		.collect::<Vec<_>>();
	let mut column = 0u64;
	for fragment in line.fragments {
		for cell in libaryon::core::text::display_cells(fragment.text.as_bytes()) {
			let grapheme = &fragment.text[cell.byte_start..cell.byte_end];
			let index = starts.partition_point(|start| *start <= column);
			if let Some(index) = index.checked_sub(1) {
				let row_end = starts[index].saturating_add(row_width);
				if column < row_end {
					push_fragment(
						&mut wrapped[index],
						grapheme.to_owned(),
						fragment.foreground,
						fragment.background,
						fragment.underline,
					);
				}
			}
			// Columns before the first visible row are scrolled off above the
			// viewport; skip them without emitting anything.
			column = column.saturating_add(u64::from(cell.width.max(1)));
		}
	}
	wrapped
}

fn push_fragment(
	line: &mut ProjectedLine,
	text: String,
	foreground: Color,
	background: Option<Color>,
	underline: bool,
) {
	if let Some(previous) = line.fragments.last_mut()
		&& previous.foreground == foreground
		&& previous.background == background
		&& previous.underline == underline
	{
		previous.text.push_str(&text);
	} else {
		line.fragments.push(StyledFragment {
			text,
			foreground,
			background,
			underline,
		});
	}
}

fn gutter_number(pane: &libaryon::uast::projection::PaneViewport, line: u64) -> String {
	pane.gutter_line_numbers
		.iter()
		.find(|entry| entry.line.get() == line)
		.map(|entry| entry.number.to_string())
		.unwrap_or_else(|| (line + 1).to_string())
}

fn pane_gutter_width(pane: &libaryon::uast::projection::PaneViewport) -> f32 {
	if pane.gutter_numbering.is_some() {
		metrics::GUTTER_WIDTH
	} else {
		0.0
	}
}

fn click_column_for_row(
	row: &libaryon::engine::VisibleRow,
	local_column: u32,
) -> libaryon::core::DocDisplayCol {
	row.start_offset
		.unwrap_or(row.start_col)
		.saturating_add(u64::from(local_column))
}

fn color(color: Rgb) -> Color {
	Color::from_rgb8(color.r, color.g, color.b)
}

/// Polariton's side of the host-panel seam.
///
/// Two inputs with different guarantees are reconciled here. The viewport is
/// *state*: `panes[*].host_panel` is the current set of visible references, and
/// is authoritative for what exists. The host-event stream is *ordered
/// causality*: it says what happened, exactly once, and is never coalesced.
///
/// Backing objects (DataFrames, plot kernels) live here and never enter
/// libaryon.
#[derive(Default)]
pub struct PanelRegistry {
	panels: std::collections::HashMap<HostPanelId, PanelEntry>,
	/// PRODUCT-0045's draw-time tier. No production surface writes it yet;
	/// retaining the intent here makes a future pane producer a local change.
	pane_table_skins: std::collections::HashMap<HostPanelId, TableSkinSpec>,
	/// Disposals observed but not yet confirmed by a projection. Releasing
	/// immediately would blank the pane for a frame whenever the event arrives
	/// before the viewport that stops referencing it.
	pending_disposal: std::collections::HashSet<HostPanelId>,
	/// Monotonic across all panels, so each declined key applies exactly once.
	scroll_sequence: u64,
}

pub(crate) struct HostPlotExport {
	pub(crate) title: String,
	pub(crate) kernel: Arc<dyn PlotKernel + Send + Sync>,
	/// PRODUCT-0139 §6: the model is the only settings carried across this
	/// seam; the resolved value is derived by `PlotWidget::new` at the point of
	/// use, so an export cannot ship a geometry that disagrees with its marks.
	pub(crate) settings_model: crate::plot::theme::PlotSettings,
	pub(crate) render_revision: u64,
	pub(crate) resize_render_suspended: bool,
	pub(crate) width: f32,
	pub(crate) height: f32,
	pub(crate) recipe: Option<crate::plot::recipe::PlotRecipe>,
	pub(crate) predicate: crate::selection::Predicate,
	pub(crate) selection_revision: crate::selection::SelectionRevision,
	pub(crate) displayed_selection_revision: crate::selection::SelectionRevision,
	/// PRODUCT-0154 §5: the figure's grid rectangle in cells, the named view
	/// behind it when one exists, its mark family, and the publication whose
	/// token is the assembly witness. None of these is placement authority.
	pub(crate) layout: crate::publication::GridRect,
	pub(crate) view_name: Option<String>,
	/// The panel's status: `fresh`, `running`, `stale`, or `orphaned` (kept
	/// on screen after its producer stopped publishing it).
	pub(crate) status: &'static str,
	pub(crate) plot_type: Option<crate::plot::core::PlotType>,
	pub(crate) publication: Option<crate::selection::Publication>,
	/// PRODUCT-0154 §5: the view expression as authored, and the durable
	/// document identity of PRODUCT-0010 §5 when the source buffer has one.
	pub(crate) authored_expression: Option<String>,
	pub(crate) document: Option<u64>,
}

struct PanelEntry {
	revision: PanelRevision,
	content: PanelContent,
	status: PanelStatus,
	/// Latest keyboard-driven scroll, with a sequence the widget uses to apply
	/// it exactly once rather than on every frame.
	scroll: Option<(u64, TableScroll)>,
	/// User-resized column widths, surviving the widget-tree state that dies
	/// whenever panel content swaps variants (every rerun passes `Running`).
	col_widths: std::cell::RefCell<Option<Vec<f32>>>,
}

struct TableArtifact {
	frame: Box<DataFrame>,
	artifact: Arc<ResultArtifact>,
	publication: crate::selection::Publication,
	selection_enabled: bool,
	selection_revision: crate::selection::SelectionRevision,
	selection_pending: bool,
	displayed_filter_predicate: crate::selection::Predicate,
	surface_incarnation: crate::selection::SurfaceIncarnation,
	selection_predicate: crate::selection::Predicate,
	content_revision: u64,
	skin: TableSkin,
	authored_show_column_types: Override<bool>,
}

impl TableArtifact {
	#[cfg(test)]
	fn with_authored_column_types(
		frame: DataFrame,
		skin: TableSkin,
		authored_show_column_types: Override<bool>,
	) -> Self {
		let artifact = ResultArtifact::from_polars(Arc::new(frame.clone()));
		Self::with_artifact_and_column_types(frame, skin, authored_show_column_types, artifact)
	}

	fn from_artifact(frame: DataFrame, skin: TableSkin, artifact: Arc<ResultArtifact>) -> Self {
		Self::with_artifact_and_column_types(frame, skin, Override::Inherit, artifact)
	}

	fn with_artifact_and_column_types(
		frame: DataFrame,
		skin: TableSkin,
		authored_show_column_types: Override<bool>,
		artifact: Arc<ResultArtifact>,
	) -> Self {
		Self {
			frame: Box::new(frame),
			publication: artifact.publication(),
			selection_enabled: artifact.input_identity_is_bound(),
			artifact,
			selection_revision: crate::selection::SelectionRevision::ZERO,
			selection_pending: false,
			displayed_filter_predicate: crate::selection::Predicate::default(),
			surface_incarnation: crate::selection::SurfaceIncarnation::mint(),
			selection_predicate: crate::selection::Predicate::default(),
			content_revision: 0,
			skin,
			authored_show_column_types,
		}
	}

	fn resolve_show_column_types(&self, application: bool) -> bool {
		match self.authored_show_column_types {
			Override::Inherit => application,
			Override::Set(authored) => authored,
		}
	}

	fn begin_selection_rebuild(
		&mut self,
		revision: crate::selection::SelectionRevision,
		predicate: crate::selection::Predicate,
	) -> Option<crate::selection::TableRebuildJob> {
		if !self.selection_pending && predicate == self.displayed_filter_predicate {
			self.selection_revision = revision;
			return None;
		}
		self.selection_revision = revision;
		self.selection_pending = true;
		Some(crate::selection::TableRebuildJob {
			stamp: crate::selection::RebuildStamp {
				publication: self.publication,
				surface_incarnation: self.surface_incarnation,
				selection_revision: revision,
			},
			artifact: Arc::clone(&self.artifact),
			predicate,
		})
	}

	fn complete_selection_rebuild(
		&mut self,
		completion: crate::selection::TableRebuildCompletion,
	) -> bool {
		if completion.stamp
			!= (crate::selection::RebuildStamp {
				publication: self.publication,
				surface_incarnation: self.surface_incarnation,
				selection_revision: self.selection_revision,
			}) {
			return false;
		}
		self.selection_pending = false;
		let Ok(frame) = completion.result else {
			return false;
		};
		*self.frame = frame;
		self.displayed_filter_predicate = completion.predicate;
		self.content_revision = self.content_revision.wrapping_add(1);
		true
	}
}

/// Host-owned backing state for a panel. None of this is representable in
/// libaryon: the engine only knows the panel exists.
enum PanelContent {
	/// Projected or restored, but the frontend has no content for it — either
	/// a panel from a persisted layout or one seen before its object exists.
	Unresolved,
	Running,
	Table(TableArtifact),
	Plot(Box<HostPlotState>),
	Message(String),
	Failed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum PanelStatus {
	#[default]
	Fresh,
	Running,
	Stale,
	Orphaned,
}

fn plot_source_attachment_status(
	attachment: Option<&crate::presentation_registry::PlotSourceAttachment>,
	panel_is_fresh: bool,
	live_buffers: &std::collections::HashSet<libaryon::core::BufferId>,
	document_state_ids: &HashMap<libaryon::core::BufferId, libaryon::core::StateId>,
	current_views: &HashMap<libaryon::core::BufferId, std::collections::HashSet<LocalViewIdentity>>,
) -> crate::presentation_registry::SourceAttachmentStatus {
	use crate::presentation_registry::SourceAttachmentStatus;

	let Some(attachment) = attachment else {
		return SourceAttachmentStatus::Detached;
	};
	let buffer_id = attachment.source.buffer_id;
	if !live_buffers.contains(&buffer_id) {
		return SourceAttachmentStatus::Detached;
	}
	let generation_matches = document_state_ids
		.get(&buffer_id)
		.is_some_and(|generation| *generation == attachment.source.document_generation);
	let identity_is_current = current_views
		.get(&buffer_id)
		.is_some_and(|identities| identities.contains(&attachment.identity));
	if panel_is_fresh && generation_matches && identity_is_current {
		SourceAttachmentStatus::Attached
	} else {
		SourceAttachmentStatus::OutOfDate
	}
}

impl PanelRegistry {
	/// Apply ordered events, then reconcile against the latest projection.
	/// Called from `poll`, after the viewport has been updated.
	fn reconcile(&mut self, events: &[HostEvent], viewport: Option<&Viewport>) {
		for event in events {
			match event {
				HostEvent::DocumentEditResult(_) => {
					// Consumed by CodeEditor as an application-level correlated
					// acknowledgement; panel reconciliation has no state projection
					// for it.
				}
				HostEvent::PanelRebound { panel_id, revision } => {
					// Only the revision syncs here. Polariton is the sole
					// producer of RefreshHostPanel and sets the new content
					// itself, so clobbering it would race its own request.
					self.panels
						.entry(*panel_id)
						.or_insert(PanelEntry {
							revision: *revision,
							content: PanelContent::Unresolved,
							status: PanelStatus::Fresh,
							scroll: None,
							col_widths: std::cell::RefCell::new(None),
						})
						.revision = *revision;
				}
				HostEvent::PanelDisposed { panel_id } => {
					self.pending_disposal.insert(*panel_id);
				}
				HostEvent::PanelRestored {
					panel_id,
					descriptor: _,
				} => {
					self.panels.insert(
						*panel_id,
						PanelEntry {
							revision: PanelRevision::new(0),
							content: PanelContent::Unresolved,
							status: PanelStatus::Fresh,
							scroll: None,
							col_widths: std::cell::RefCell::new(None),
						},
					);
				}
				HostEvent::UnhandledInput { panel_id, input } => {
					// Baryon already decided this is not workspace control, so
					// the panel interprets it however its content sees fit.
					self.handle_panel_input(*panel_id, input);
				}
			}
		}

		let Some(viewport) = viewport else {
			return;
		};
		let visible = viewport
			.panes
			.iter()
			.filter_map(|pane| pane.host_panel.as_ref())
			.map(|panel| panel.panel_id)
			.collect::<std::collections::HashSet<_>>();

		// Release only once the projection agrees the panel is gone, so a
		// disposal that outruns its viewport never blanks a live pane.
		self.pending_disposal.retain(|panel_id| {
			if visible.contains(panel_id) {
				return true;
			}
			self.panels.remove(panel_id);
			self.pane_table_skins.remove(panel_id);
			false
		});

		// A projected id we have never seen is restore-like: render a
		// placeholder rather than nothing. An explicit `PanelRestored` can make
		// this deliberate later.
		for pane in &viewport.panes {
			if let Some(panel) = pane.host_panel.as_ref() {
				self.panels.entry(panel.panel_id).or_insert(PanelEntry {
					revision: panel.revision,
					content: PanelContent::Unresolved,
					status: PanelStatus::Fresh,
					scroll: None,
					col_widths: std::cell::RefCell::new(None),
				});
			}
		}
	}

	/// Route input the engine declined to the panel that has workspace focus.
	/// What a key means is Polariton's business — the engine has only said it
	/// is not a workspace command.
	fn handle_panel_input(&mut self, panel_id: HostPanelId, input: &InputEvent) {
		let InputEvent::Key { code, modifiers } = input else {
			return;
		};
		if !modifiers.is_empty() {
			return;
		}
		let Some(entry) = self.panels.get_mut(&panel_id) else {
			return;
		};
		if !matches!(entry.content, PanelContent::Table(_)) {
			return;
		}
		let action = match code {
			KeyCode::Char('j') | KeyCode::Down => TableScroll::LineDown,
			KeyCode::Char('k') | KeyCode::Up => TableScroll::LineUp,
			KeyCode::PageDown => TableScroll::PageDown,
			KeyCode::PageUp => TableScroll::PageUp,
			KeyCode::Home => TableScroll::Top,
			KeyCode::End => TableScroll::Bottom,
			_ => return,
		};
		self.scroll_sequence = self.scroll_sequence.saturating_add(1);
		let sequence = self.scroll_sequence;
		if let Some(entry) = self.panels.get_mut(&panel_id) {
			entry.scroll = Some((sequence, action));
		}
	}

	fn set_content(&mut self, panel_id: HostPanelId, content: PanelContent) {
		let entry = self.panels.entry(panel_id).or_insert(PanelEntry {
			revision: PanelRevision::new(0),
			content: PanelContent::Unresolved,
			status: PanelStatus::Fresh,
			scroll: None,
			col_widths: std::cell::RefCell::new(None),
		});
		entry.content = content;
		entry.status = PanelStatus::Fresh;
	}

	fn table_skin_at_draw(&self, panel_id: HostPanelId, baked: TableSkin) -> TableSkin {
		self.pane_table_skins
			.get(&panel_id)
			.map(|spec| {
				spec.resolve()
					.expect("pane table-skin intents are validated by their producer")
			})
			.unwrap_or(baked)
	}

	#[cfg(all(test, feature = "toron"))]
	fn set_test_pane_table_skin(&mut self, panel_id: HostPanelId, skin: TableSkinSpec) {
		self.pane_table_skins.insert(panel_id, skin);
	}

	#[cfg(all(test, feature = "toron"))]
	fn clear_test_pane_table_skin(&mut self, panel_id: HostPanelId) {
		self.pane_table_skins.remove(&panel_id);
	}

	fn mark_running(&mut self, panel_id: HostPanelId) {
		let entry = self.panels.entry(panel_id).or_insert(PanelEntry {
			revision: PanelRevision::new(0),
			content: PanelContent::Unresolved,
			status: PanelStatus::Fresh,
			scroll: None,
			col_widths: std::cell::RefCell::new(None),
		});
		if matches!(
			entry.content,
			PanelContent::Unresolved | PanelContent::Running | PanelContent::Failed
		) {
			entry.content = PanelContent::Running;
		}
		entry.status = PanelStatus::Running;
	}

	fn fail_or_stale(&mut self, panel_id: HostPanelId) {
		let entry = self.panels.entry(panel_id).or_insert(PanelEntry {
			revision: PanelRevision::new(0),
			content: PanelContent::Unresolved,
			status: PanelStatus::Fresh,
			scroll: None,
			col_widths: std::cell::RefCell::new(None),
		});
		if matches!(
			entry.content,
			PanelContent::Table(_) | PanelContent::Plot(_) | PanelContent::Message(_)
		) {
			entry.status = PanelStatus::Stale;
		} else {
			entry.content = PanelContent::Failed;
			entry.status = PanelStatus::Fresh;
		}
	}

	fn mark_orphaned(&mut self, panel_id: HostPanelId) {
		if let Some(entry) = self.panels.get_mut(&panel_id) {
			entry.status = PanelStatus::Orphaned;
		}
	}

	fn update_plot(
		&mut self,
		panel_id: HostPanelId,
		message: PlotPaneMsg,
	) -> Option<crate::plot::raster::RasterJob> {
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			..
		}) = self.panels.get_mut(&panel_id)
		{
			return plot.update(message);
		}
		None
	}

	fn set_plot(
		&mut self,
		panel_id: HostPanelId,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		authored_settings: PlotSettingsLayer,
	) {
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			status,
			..
		}) = self.panels.get_mut(&panel_id)
		{
			plot.replace(display_label, kernel, authored_settings);
			*status = PanelStatus::Fresh;
			return;
		}
		self.set_content(
			panel_id,
			PanelContent::Plot(Box::new(HostPlotState::new(
				display_label,
				kernel,
				authored_settings,
			))),
		);
	}

	fn set_plot_with_recipe(
		&mut self,
		panel_id: HostPanelId,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		authored_settings: PlotSettingsLayer,
		recipe: crate::plot::recipe::PlotRecipe,
	) {
		self.set_plot(panel_id, display_label, kernel, authored_settings);
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			..
		}) = self.panels.get_mut(&panel_id)
		{
			plot.install_recipe(recipe);
		}
	}

	#[cfg(feature = "toron")]
	fn set_plot_with_source(
		&mut self,
		panel_id: HostPanelId,
		display_label: String,
		kernel: Arc<dyn PlotKernel + Send + Sync>,
		authored_settings: PlotSettingsLayer,
		source_attachment: Option<crate::presentation_registry::PlotSourceAttachment>,
		plot_type: Option<crate::plot::core::PlotType>,
	) {
		if let Some(PanelEntry {
			content: PanelContent::Plot(plot),
			status,
			..
		}) = self.panels.get_mut(&panel_id)
		{
			plot.replace_with_source(
				display_label,
				kernel,
				authored_settings,
				source_attachment,
				plot_type,
			);
			*status = PanelStatus::Fresh;
			return;
		}
		self.set_content(
			panel_id,
			PanelContent::Plot(Box::new(HostPlotState::new_with_source(
				display_label,
				kernel,
				authored_settings,
				source_attachment,
				plot_type,
			))),
		);
	}

	/// Native surface for a host panel. Backing objects will replace the
	/// placeholder without touching the topology seam.
	fn surface<'a>(
		&'a self,
		panel: &'a libaryon::uast::projection::HostPanelViewport,
		palette: UiPalette,
		show_column_types: bool,
		live_buffers: &std::collections::HashSet<libaryon::core::BufferId>,
		document_state_ids: &HashMap<libaryon::core::BufferId, libaryon::core::StateId>,
		current_views: &HashMap<
			libaryon::core::BufferId,
			std::collections::HashSet<LocalViewIdentity>,
		>,
	) -> Element<'a, EditorMsg> {
		let entry = self.panels.get(&panel.panel_id);
		let content = entry
			.map(|entry| &entry.content)
			.unwrap_or(&PanelContent::Unresolved);

		let inner: Element<'a, EditorMsg> = match content {
			PanelContent::Table(artifact) => {
				let table: Table<'a, EditorMsg> = Table::new(
					artifact.frame.as_ref(),
					0,
					self.table_skin_at_draw(panel.panel_id, artifact.skin),
				)
				.show_column_types(artifact.resolve_show_column_types(show_column_types))
				.emphasis(&artifact.selection_predicate)
				.data_revision(artifact.content_revision)
				.scroll_request(
					self.panels
						.get(&panel.panel_id)
						.and_then(|entry| entry.scroll),
				)
				.width_store(
					self.panels
						.get(&panel.panel_id)
						.map(|entry| &entry.col_widths),
				);
				let table = if artifact.selection_enabled {
					table.on_selection({
						let panel_id = panel.panel_id;
						move |event| EditorMsg::HostTableSelection { panel_id, event }
					})
				} else {
					table
				};
				let table: Element<'a, EditorMsg> = table.into();
				if artifact.selection_pending {
					stack![
						table,
						container(text("preparing…").size(12))
							.padding([6, 10])
							.align_x(iced::alignment::Horizontal::Left)
							.align_y(iced::alignment::Vertical::Top),
					]
					.into()
				} else {
					table
				}
			}
			PanelContent::Plot(plot) => {
				let attachment_status = plot_source_attachment_status(
					plot.source_attachment.as_ref(),
					entry.is_some_and(|entry| matches!(entry.status, PanelStatus::Fresh)),
					live_buffers,
					document_state_ids,
					current_views,
				);
				plot_pane::host_view(plot, attachment_status).map(move |message| {
					EditorMsg::HostPlot {
						panel_id: panel.panel_id,
						message,
					}
				})
			}
			PanelContent::Running => {
				panel_message("running…".to_owned(), color(palette.preview_text))
			}
			PanelContent::Message(message) => {
				panel_message(message.clone(), color(palette.preview_text))
			}
			PanelContent::Failed => panel_message(
				"failed · see status bar".to_owned(),
				color(palette.status_text),
			),
			PanelContent::Unresolved => panel_message(
				format!(
					"{} unavailable (revision {})\nrerun to populate",
					panel.kind,
					panel.revision.get()
				),
				color(palette.preview_text),
			),
		};
		let marker = entry.and_then(|entry| match &entry.status {
			PanelStatus::Fresh => None,
			PanelStatus::Running => Some(("refreshing…".to_owned(), palette.preview_text)),
			PanelStatus::Stale => Some(("stale".to_owned(), palette.status_text)),
			PanelStatus::Orphaned => Some(("orphaned".to_owned(), palette.status_text)),
		});
		let inner = if let Some((label, tint)) = marker {
			stack![
				inner,
				container(
					text(label)
						.font(EDITOR_FONT)
						.size(metrics::TEXT_SIZE - 2.0)
						.color(color(tint)),
				)
				.padding(4)
				.align_x(iced::alignment::Horizontal::Right)
			]
			.into()
		} else {
			inner
		};
		host_panel_content_frame(inner, palette)
	}
}

fn host_panel_content_frame<'a, Renderer>(
	inner: Element<'a, EditorMsg, Theme, Renderer>,
	palette: UiPalette,
) -> Element<'a, EditorMsg, Theme, Renderer>
where
	Renderer: iced::advanced::Renderer + 'a,
{
	let surface = color(palette.preview_surface);
	container(inner)
		.padding(4)
		.width(Length::Fill)
		.height(Length::Fill)
		.style(move |_| host_panel_content_style(surface, palette))
		.into()
}

fn host_panel_content_style(surface: Color, palette: UiPalette) -> container::Style {
	container::Style {
		background: Some(Background::Color(surface)),
		border: iced::Border {
			color: color(palette.divider_surface),
			width: 1.0,
			radius: 0.0.into(),
		},
		..Default::default()
	}
}

fn panel_message<'a>(body: String, tint: Color) -> Element<'a, EditorMsg> {
	container(
		text(body)
			.font(EDITOR_FONT)
			.size(metrics::TEXT_SIZE)
			.color(tint),
	)
	.padding(8)
	.into()
}

#[cfg(test)]
fn pane_title(pane: &libaryon::uast::projection::PaneViewport) -> &str {
	pane.markdown_preview.as_ref().map_or_else(
		|| {
			pane.host_panel
				.as_ref()
				.map_or(pane.language_label, |panel| panel.title.as_str())
		},
		|preview| preview.source_path.as_deref().unwrap_or("Markdown Preview"),
	)
}

fn tab_label(tab: &libaryon::uast::projection::DocTabSummary) -> String {
	format!("{}{}", tab.title, if tab.is_dirty { " +" } else { "" })
}

fn tab_button_style(
	active: bool,
	pane_focused: bool,
	palette: UiPalette,
	status: button::Status,
) -> button::Style {
	let base_surface = if pane_focused {
		palette.tab_surface
	} else {
		palette.tab_active_surface
	};
	let active_surface = if pane_focused {
		palette.tab_active_surface
	} else {
		palette.tab_surface
	};
	let background =
		if active || matches!(status, button::Status::Hovered | button::Status::Pressed) {
			active_surface
		} else {
			base_surface
		};
	button::Style {
		background: Some(Background::Color(color(background))),
		text_color: color(if active {
			palette.tab_accent
		} else {
			palette.tab_text
		}),
		..button::Style::default()
	}
}

fn pane_tab_bar<'a>(
	pane: &'a libaryon::uast::projection::PaneViewport,
	focused: bool,
	palette: UiPalette,
) -> Element<'a, EditorMsg> {
	let header_background = color(if focused {
		palette.tab_surface
	} else {
		palette.tab_active_surface
	});
	let drag_handle = mouse_area(
		Space::new()
			.width(Length::Fixed(PANE_DRAG_HANDLE_WIDTH))
			.height(Length::Fixed(PANE_HEADER_HEIGHT)),
	)
	.on_press(EditorMsg::PaneDragStarted(pane.pane_id))
	.on_release(EditorMsg::Release);

	let mut tabs = row![drag_handle]
		.spacing(1)
		.height(Length::Fixed(PANE_HEADER_HEIGHT));
	for (index, tab) in pane.tabs.iter().enumerate() {
		let active = index == pane.active_doctab_index;
		let label = tab_label(tab);
		let font = iced::Font {
			weight: if active {
				iced::font::Weight::Bold
			} else {
				iced::font::Weight::Normal
			},
			..EDITOR_FONT
		};
		let pane_id = pane.pane_id;
		let view_id = tab.view_id;
		let title = button(text(label).font(font).size(13.0))
			.padding([2, 6])
			.height(Length::Fixed(PANE_HEADER_HEIGHT))
			.style(move |_theme: &Theme, status| tab_button_style(active, focused, palette, status))
			.on_press(EditorMsg::ActivateDocTab { pane_id, view_id });
		let previous_view_id = pane.tabs[(index + pane.tabs.len() - 1) % pane.tabs.len()].view_id;
		let next_view_id = pane.tabs[(index + 1) % pane.tabs.len()].view_id;
		let control = |label: &'static str, message| {
			button(text(label).font(font).size(13.0))
				.padding([2, 4])
				.height(Length::Fixed(PANE_HEADER_HEIGHT))
				.style(move |_theme: &Theme, status| {
					tab_button_style(active, focused, palette, status)
				})
				.on_press(message)
		};
		let controls = row![
			control(
				"❮",
				EditorMsg::ActivateDocTab {
					pane_id,
					view_id: previous_view_id,
				}
			),
			control(
				"—",
				EditorMsg::PaneTabAction {
					pane_id,
					action: PaneTabAction::NewPane(SplitDirection::Horizontal),
				}
			),
			control(
				"|",
				EditorMsg::PaneTabAction {
					pane_id,
					action: PaneTabAction::NewPane(SplitDirection::Vertical),
				}
			),
			control(
				"+",
				EditorMsg::PaneTabAction {
					pane_id,
					action: PaneTabAction::NewTab,
				}
			),
			control("✕", EditorMsg::CloseDocTab { pane_id, view_id }),
			control(
				"❯",
				EditorMsg::ActivateDocTab {
					pane_id,
					view_id: next_view_id,
				}
			),
		]
		.spacing(0);
		tabs = tabs.push(row![title, controls].spacing(0));
	}
	tabs = tabs.push(
		mouse_area(Space::new().width(Length::Fill).height(Length::Fill))
			.on_press(EditorMsg::PaneDragStarted(pane.pane_id))
			.on_release(EditorMsg::Release),
	);

	container(tabs)
		.width(Length::Fill)
		.height(Length::Fixed(PANE_HEADER_HEIGHT))
		.style(move |_| container::Style {
			background: Some(Background::Color(header_background)),
			..Default::default()
		})
		.into()
}

/// Common workspace chrome. Libaryon owns tab order, active identity, titles,
/// and dirty state; Polariton renders those projections as compact controls.
fn pane_surface<'a>(
	pane: &'a libaryon::uast::projection::PaneViewport,
	focused: bool,
	palette: UiPalette,
	content: Element<'a, EditorMsg>,
) -> Element<'a, EditorMsg> {
	let surface: Element<'a, EditorMsg> = container(pane_content_stack(
		pane_tab_bar(pane, focused, palette),
		content,
	))
	.width(Length::Fill)
	.height(Length::Fill)
	.into();
	pane_focus_frame(surface, focused, palette)
}

fn pane_content_stack<'a, Renderer>(
	header: Element<'a, EditorMsg, Theme, Renderer>,
	content: Element<'a, EditorMsg, Theme, Renderer>,
) -> Element<'a, EditorMsg, Theme, Renderer>
where
	Renderer: iced::advanced::Renderer + 'a,
{
	column![header, content]
		.width(Length::Fill)
		.height(Length::Fill)
		.into()
}

const FOCUSED_PANE_BORDER_WIDTH: f32 = 1.0;

fn focused_pane_border(palette: UiPalette) -> iced::Border {
	iced::Border {
		color: color(palette.accent),
		width: FOCUSED_PANE_BORDER_WIDTH,
		radius: 0.0.into(),
	}
}

/// Paint focus over the complete pane, after its header and body. Keeping the
/// overlay at this fixed-size boundary prevents a shrink-sized editor body
/// from placing its bottom edge through the final rendered text row.
fn pane_focus_frame<'a>(
	pane: Element<'a, EditorMsg>,
	focused: bool,
	palette: UiPalette,
) -> Element<'a, EditorMsg> {
	if !focused {
		return pane;
	}
	stack![
		pane,
		container(Space::new())
			.width(Length::Fill)
			.height(Length::Fill)
			.style(move |_| container::Style {
				border: focused_pane_border(palette),
				..Default::default()
			}),
	]
	.width(Length::Fill)
	.height(Length::Fill)
	.into()
}

fn pane_pixel_rect(rect: PaneRect) -> iced::Rectangle {
	iced::Rectangle {
		x: rect.screen_col.get() as f32 * metrics::CELL_WIDTH,
		y: rect.screen_row.get() as f32 * metrics::LINE_HEIGHT,
		width: rect.width.get() as f32 * metrics::CELL_WIDTH,
		height: rect.height.get() as f32 * metrics::LINE_HEIGHT,
	}
}

struct UastGraphWidget<'a> {
	snapshot: &'a libaryon::uast::UastGraphSnapshot,
	inspector_view_id: ViewId,
	palette: UiPalette,
}

fn uast_graph_surface<'a>(
	snapshot: &'a libaryon::uast::UastGraphSnapshot,
	inspector_view_id: ViewId,
	palette: UiPalette,
) -> Element<'a, EditorMsg> {
	container(
		canvas(UastGraphWidget {
			snapshot,
			inspector_view_id,
			palette,
		})
		.width(Length::Fill)
		.height(Length::Fill),
	)
	.width(Length::Fill)
	.height(Length::Fill)
	.style(move |_| container::Style {
		background: Some(Background::Color(color(palette.editor_background))),
		..Default::default()
	})
	.into()
}

fn uast_graph_layout(
	snapshot: &libaryon::uast::UastGraphSnapshot,
	size: iced::Size,
) -> HashMap<u32, iced::Rectangle> {
	if snapshot.nodes.is_empty() {
		return HashMap::new();
	}
	let min_depth = snapshot
		.nodes
		.iter()
		.map(|node| node.depth)
		.min()
		.unwrap_or(0);
	let max_depth = snapshot
		.nodes
		.iter()
		.map(|node| node.depth)
		.max()
		.unwrap_or(min_depth);
	let level_count = f32::from(max_depth.saturating_sub(min_depth)) + 1.0;
	let mut levels = HashMap::<u16, Vec<u32>>::new();
	for node in &snapshot.nodes {
		levels.entry(node.depth).or_default().push(node.id);
	}
	let mut layout = HashMap::new();
	for (depth, ids) in levels {
		let count = ids.len().max(1) as f32;
		let slot_width = size.width / count;
		let box_width = (slot_width - 12.0).clamp(58.0, 180.0);
		let slot_height = size.height / level_count.max(1.0);
		let box_height = (slot_height - 14.0).clamp(34.0, 58.0);
		let y = f32::from(depth.saturating_sub(min_depth)) * slot_height
			+ (slot_height - box_height) / 2.0;
		for (index, id) in ids.into_iter().enumerate() {
			let x = index as f32 * slot_width + (slot_width - box_width) / 2.0;
			layout.insert(
				id,
				iced::Rectangle::new(
					iced::Point::new(x.max(0.0), y.max(0.0)),
					iced::Size::new(box_width.min(size.width), box_height.min(size.height)),
				),
			);
		}
	}
	layout
}

impl canvas::Program<EditorMsg> for UastGraphWidget<'_> {
	type State = ();

	fn draw(
		&self,
		_state: &Self::State,
		renderer: &iced::Renderer,
		_theme: &iced::Theme,
		bounds: iced::Rectangle,
		_cursor: mouse::Cursor,
	) -> Vec<canvas::Geometry> {
		let mut frame = canvas::Frame::new(renderer, bounds.size());
		let layout = uast_graph_layout(self.snapshot, bounds.size());
		for node in &self.snapshot.nodes {
			let (Some(parent), Some(child)) = (
				node.parent.and_then(|parent| layout.get(&parent)),
				layout.get(&node.id),
			) else {
				continue;
			};
			frame.stroke(
				&canvas::Path::line(
					iced::Point::new(parent.center_x(), parent.y + parent.height),
					iced::Point::new(child.center_x(), child.y),
				),
				canvas::Stroke::default()
					.with_width(1.5)
					.with_color(color(self.palette.divider_surface)),
			);
		}
		for node in &self.snapshot.nodes {
			let Some(rect) = layout.get(&node.id).copied() else {
				continue;
			};
			let fill = match node.semantic_kind {
				libaryon::uast::SemanticKind::RelationalTable => self.palette.tab_active_surface,
				libaryon::uast::SemanticKind::RelationalRow => self.palette.gutter_surface,
				libaryon::uast::SemanticKind::None => self.palette.tab_surface,
				libaryon::uast::SemanticKind::Token => self.palette.editor_background,
			};
			let path = canvas::Path::rectangle(rect.position(), rect.size());
			frame.fill(&path, color(fill));
			frame.stroke(
				&path,
				canvas::Stroke::default()
					.with_width(if node.selected { 2.5 } else { 1.0 })
					.with_color(color(if node.selected {
						self.palette.accent
					} else {
						self.palette.tab_text
					})),
			);
			frame.fill_text(canvas::Text {
				content: node.label.chars().take(22).collect(),
				position: iced::Point::new(rect.x + 7.0, rect.y + 8.0),
				color: color(self.palette.editor_text),
				size: iced::Pixels(13.0),
				font: EDITOR_FONT,
				..Default::default()
			});
			frame.fill_text(canvas::Text {
				content: format!("#{} [{}..{})", node.id, node.start_byte, node.end_byte),
				position: iced::Point::new(rect.x + 7.0, rect.y + 25.0),
				color: color(self.palette.gutter_text),
				size: iced::Pixels(10.0),
				font: EDITOR_FONT,
				..Default::default()
			});
		}
		vec![frame.into_geometry()]
	}

	fn update(
		&self,
		_state: &mut Self::State,
		event: &Event,
		bounds: iced::Rectangle,
		cursor: mouse::Cursor,
	) -> Option<canvas::Action<EditorMsg>> {
		let Event::Mouse(mouse::Event::ButtonPressed(mouse::Button::Left)) = event else {
			return None;
		};
		let position = cursor.position_in(bounds)?;
		let layout = uast_graph_layout(self.snapshot, bounds.size());
		let node = self.snapshot.nodes.iter().rev().find(|node| {
			layout
				.get(&node.id)
				.is_some_and(|rect| rect.contains(position))
		})?;
		Some(
			canvas::Action::publish(EditorMsg::UastGraphNode {
				inspector_view_id: self.inspector_view_id,
				selection: self.snapshot.selection(node),
			})
			.and_capture(),
		)
	}

	fn mouse_interaction(
		&self,
		_state: &Self::State,
		bounds: iced::Rectangle,
		cursor: mouse::Cursor,
	) -> mouse::Interaction {
		let Some(position) = cursor.position_in(bounds) else {
			return mouse::Interaction::default();
		};
		if uast_graph_layout(self.snapshot, bounds.size())
			.values()
			.any(|rect| rect.contains(position))
		{
			mouse::Interaction::Pointer
		} else {
			mouse::Interaction::default()
		}
	}
}

fn drop_edge(bounds: iced::Rectangle, pointer: iced::Point) -> PaneDropEdge {
	let x = (pointer.x - bounds.x) / bounds.width;
	let y = (pointer.y - bounds.y) / bounds.height;
	if (0.3..0.7).contains(&x) && (0.3..0.7).contains(&y) {
		return PaneDropEdge::Center;
	}
	let left = x;
	let right = 1.0 - x;
	let top = y;
	let bottom = 1.0 - y;
	let nearest = left.min(right).min(top).min(bottom);
	if nearest == left {
		PaneDropEdge::Left
	} else if nearest == right {
		PaneDropEdge::Right
	} else if nearest == top {
		PaneDropEdge::Top
	} else {
		PaneDropEdge::Bottom
	}
}

fn drop_overlay_rect(bounds: iced::Rectangle, edge: PaneDropEdge) -> iced::Rectangle {
	match edge {
		PaneDropEdge::Center => bounds,
		PaneDropEdge::Left => iced::Rectangle {
			width: bounds.width / 2.0,
			..bounds
		},
		PaneDropEdge::Right => iced::Rectangle {
			x: bounds.x + bounds.width / 2.0,
			width: bounds.width / 2.0,
			..bounds
		},
		PaneDropEdge::Top => iced::Rectangle {
			height: bounds.height / 2.0,
			..bounds
		},
		PaneDropEdge::Bottom => iced::Rectangle {
			y: bounds.y + bounds.height / 2.0,
			height: bounds.height / 2.0,
			..bounds
		},
	}
}

/// One text pane's surface: gutter, styled rows, and minimap. Positioned by the
/// caller at the engine's rect.
fn text_pane_surface<'a>(
	pane: &'a libaryon::uast::projection::PaneViewport,
	palette: UiPalette,
	show_cursor: bool,
) -> Element<'a, EditorMsg> {
	// Text no highlighter claimed is `BodyText`, the same value the Markdown
	// preview paints prose with, so a themed body color reaches both panes.
	let lines = wrap_projected_lines(
		project_lines(
			pane,
			default_text_color(&pane.theme_colors, palette.editor_text),
			palette.accent,
			show_cursor,
		),
		pane,
	);
	let gutter_background = color(palette.gutter_surface);
	let gutter_text = color(palette.gutter_text);
	let cursor_lines = &pane.cursor_lines;
	let show_gutter = pane.gutter_numbering.is_some();
	let rows = column(lines.into_iter().map(|line| {
		let number = if line.show_gutter {
			gutter_number(pane, line.doc_line)
		} else {
			String::new()
		};
		let number_color = if cursor_lines
			.iter()
			.any(|cursor| cursor.get() == line.doc_line)
		{
			color(palette.gutter_accent)
		} else {
			gutter_text
		};
		let fragments = line
			.fragments
			.into_iter()
			.map(|fragment| {
				let StyledFragment {
					text,
					foreground,
					background,
					underline,
				} = fragment;
				let fragment = span::<(), iced::Font>(text)
					.color(foreground)
					.underline(underline);
				match background {
					Some(background) => fragment.background(Background::Color(background)),
					None => fragment,
				}
			})
			.collect::<Vec<_>>();
		let editor_text = rich_text(fragments)
			.font(EDITOR_FONT)
			.size(metrics::TEXT_SIZE)
			.height(Length::Fixed(metrics::LINE_HEIGHT))
			// `Pixels`, not a bare f32: `From<f32> for LineHeight` is
			// Relative (a multiplier of the font size), which made every
			// line 22× tall and clipped all glyphs out of the fixed row.
			.line_height(iced::Pixels(metrics::LINE_HEIGHT));
		if show_gutter {
			row![
				container(
					text(number)
						.font(EDITOR_FONT)
						.size(metrics::TEXT_SIZE)
						.color(number_color)
				)
				.width(Length::Fixed(metrics::GUTTER_WIDTH))
				// `container` makes its child fluid by default. Pinning this
				// prevents the enclosing column from distributing the pane's
				// spare height across every projected editor row.
				.height(Length::Fixed(metrics::LINE_HEIGHT))
				.padding([0, 8])
				.style(move |_| container::Style {
					background: Some(Background::Color(gutter_background)),
					..Default::default()
				}),
				editor_text,
			]
			.spacing(0)
			.height(Length::Fixed(metrics::LINE_HEIGHT))
			.into()
		} else {
			row![editor_text]
				.height(Length::Fixed(metrics::LINE_HEIGHT))
				.into()
		}
	}))
	.width(Length::Fill)
	.height(Length::Shrink);
	// No `on_move` here: pointer tracking must have exactly one owner. A
	// per-pane mouse_area reports coordinates relative to *its* bounds (the
	// pane's offset), so publishing PointerMoved from here would corrupt
	// `last_pointer` into pane-local space whenever the cursor is over pane
	// content — which is precisely the horizontal-divider grab band. The outer
	// wrapper, anchored at the editor origin, owns pointer tracking; this pane
	// mouse_area only claims clicks and scrolls over its own content.
	let editor_rows = mouse_area(container(rows).width(Length::Fill).height(Length::Fill))
		.on_press(EditorMsg::Click)
		.on_scroll(|delta| {
			let lines = match delta {
				mouse::ScrollDelta::Lines { y, .. } => (y * 3.0).round() as i32,
				mouse::ScrollDelta::Pixels { y, .. } => (y / metrics::LINE_HEIGHT).round() as i32,
			};
			EditorMsg::Scroll(-lines)
		});
	let editor_content: Element<'_, EditorMsg> = if let Some(minimap) = pane.minimap.as_ref() {
		row![
			editor_rows,
			minimap_view(pane.pane_id, minimap, pane.theme_colors, palette)
		]
		.height(Length::Fill)
		.into()
	} else {
		editor_rows.into()
	};
	editor_content
}

/// Native, read-only Markdown projection. The engine owns parsing, cell
/// identity, and code highlighting: this surface receives blocks plus the same
/// palette a text pane receives, then only paints those pixels.
///
/// The window is anchored on the source line the preview mirrors and bounded by
/// [`preview_row_budget`], so a long document costs the same as a short one.
fn markdown_preview_surface<'a>(
	preview: &'a libaryon::uast::projection::MarkdownPreviewSnapshot,
	blocks: &'a [MarkdownBlock],
	palette: UiPalette,
	outputs: &'a HashMap<MarkdownCellIdentity, NotebookCellOutput>,
	show_column_types: bool,
) -> Element<'a, EditorMsg> {
	let source = preview.source_text.as_str();
	let colors = MarkdownPreviewColors::new(preview.theme_colors, palette);
	let window = preview_source_window(
		source,
		preview.source_scroll_line.get(),
		preview.source_viewport_line_count,
	);

	let mut rows: Vec<Element<'_, EditorMsg>> = Vec::new();
	for block in visible_blocks(blocks, window) {
		let range = block.source_range();
		if let MarkdownBlock::CodeBlock { text, .. } = block {
			rows.extend(markdown_code_block_rows(
				preview,
				source,
				range,
				text,
				palette,
				outputs,
				show_column_types,
			));
			continue;
		}
		rows.push(preview_row(markdown_block_surface(block, colors)));
	}

	container(column(rows))
		.padding(20)
		.width(Length::Fill)
		.height(Length::Fill)
		.into()
}

/// The colors the preview draws Markdown in.
///
/// Every entry comes from [`markdown_construct_color`], the same table the
/// source highlighter classifies its tokens with. A construct therefore cannot
/// be one color in a document and another in its preview — and Baryon, reading
/// the same table, cannot disagree with either.
///
/// Bold and italic are not in the table's gift: on the left only the `*`
/// markers take the emphasis color, and the preview draws no markers, so an
/// emphasized run stays prose-colored and lets weight and slant carry it.
/// Coloring the run here would show more than the document says.
#[derive(Clone, Copy)]
struct MarkdownPreviewColors {
	body: Rgb,
	heading: Rgb,
	inline_code: Rgb,
	bullet: Rgb,
	ordered_marker: Rgb,
	quote: Rgb,
	rule: Rgb,
	row_alt: Rgb,
}

impl MarkdownPreviewColors {
	fn new(
		theme_colors: [Option<Rgb>; libaryon::svp::rust_highlight::CATEGORY_COUNT],
		palette: UiPalette,
	) -> Self {
		let resolved = |construct: MarkdownConstruct| -> Rgb {
			markdown_construct_color(construct, &theme_colors, palette.editor_text)
		};
		Self {
			body: resolved(MarkdownConstruct::Body),
			heading: resolved(MarkdownConstruct::Heading),
			inline_code: resolved(MarkdownConstruct::InlineCode),
			bullet: resolved(MarkdownConstruct::BulletMarker),
			ordered_marker: resolved(MarkdownConstruct::OrderedMarker),
			quote: resolved(MarkdownConstruct::Quote),
			rule: resolved(MarkdownConstruct::Rule),
			// Banding is chrome, not syntax: no construct produces it.
			row_alt: palette.preview_surface,
		}
	}
}

/// Byte range of the source the preview draws: the window its source pane
/// shows, anchored on the line the two panes share.
fn preview_source_window(
	source: &str,
	first_line: u64,
	source_viewport_line_count: u32,
) -> std::ops::Range<usize> {
	let last_line = first_line.saturating_add(preview_row_budget(source_viewport_line_count));
	line_start_byte(source, first_line)..line_start_byte(source, last_line)
}

/// Blocks overlapping the window. A block that merely straddles an edge is
/// drawn: a paragraph half in view is still half in view.
fn visible_blocks(
	blocks: &[MarkdownBlock],
	window: std::ops::Range<usize>,
) -> impl Iterator<Item = &MarkdownBlock> {
	blocks.iter().filter(move |block| {
		let range = block.source_range();
		range.end > window.start && range.start < window.end
	})
}

/// Vertical gap between preview rows, in pixels.
const PREVIEW_ROW_GAP: f32 = 8.0;

/// How many source lines the preview renders below its anchor line.
///
/// The preview mirrors the source pane's window, but its rows are not a fixed
/// height — a blank line is half a row, a heading or an inline cell output is
/// several — so the count that fills the pane is not the source's line count.
/// Overshooting is what keeps the pane full when short rows dominate; blocks
/// past the bottom edge cost a measure and draw nothing. It stays proportional
/// to the pane so the budget cannot outgrow the space that has to absorb it.
fn preview_row_budget(source_viewport_line_count: u32) -> u64 {
	u64::from(source_viewport_line_count).saturating_mul(2)
}

/// Wrap a preview row in its own bottom padding.
///
/// The gap between rows is deliberately not column spacing: iced subtracts a
/// column's entire spacing budget from the available height *before* laying out
/// any child, so with enough rows the first child is measured against a
/// negative height and every row collapses to nothing. Padding is measured per
/// row, so rows that do fit always render.
fn preview_row<'a>(content: Element<'a, EditorMsg>) -> Element<'a, EditorMsg> {
	container(content)
		.padding(iced::padding::bottom(PREVIEW_ROW_GAP))
		.width(Length::Fill)
		.into()
}

fn markdown_block_surface<'a>(
	block: &'a MarkdownBlock,
	colors: MarkdownPreviewColors,
) -> Element<'a, EditorMsg> {
	match block {
		MarkdownBlock::Heading {
			level, text: title, ..
		} => {
			let heading = text(title.as_str())
				.font(HEADING_FONT)
				.size(heading_text_size(*level))
				.color(color(colors.heading));
			// A rule under the top two levels is the document's own sectioning,
			// which is why it is drawn for those levels and no others.
			if *level <= 2 {
				column![heading, markdown_rule(colors.rule, 0.45)]
					.spacing(4)
					.into()
			} else {
				heading.into()
			}
		}
		MarkdownBlock::Paragraph { text: body, .. } => {
			markdown_inline_surface(body, colors, colors.body)
		}
		MarkdownBlock::Quote { text: body, .. } => {
			container(markdown_inline_surface(body, colors, colors.quote))
				.padding([2, 12])
				.width(Length::Fill)
				.into()
		}
		MarkdownBlock::ListItem {
			depth,
			marker,
			checked,
			text: body,
			..
		} => {
			let marker_color = match marker {
				ListMarker::Ordered(_) => colors.ordered_marker,
				ListMarker::Unordered => colors.bullet,
			};
			row![
				text(list_item_marker(*marker, *checked))
					.font(iced::Font::DEFAULT)
					.size(MARKDOWN_BODY_SIZE)
					.color(color(marker_color)),
				markdown_inline_surface(body, colors, colors.body),
			]
			.spacing(8)
			.padding(iced::padding::left(
				MARKDOWN_LIST_INDENT * f32::from(*depth),
			))
			.into()
		}
		MarkdownBlock::Rule { .. } => markdown_rule(colors.rule, 0.35),
		MarkdownBlock::Table { rows: cells, .. } => markdown_table_surface(cells, colors),
		MarkdownBlock::Html { text: raw, .. } => text(raw.as_str())
			.font(EDITOR_FONT)
			.size(metrics::TEXT_SIZE)
			.color(color(colors.quote))
			.into(),
		// Fences are rendered by `markdown_code_block_rows`, which needs source
		// coordinates this function does not carry.
		MarkdownBlock::CodeBlock { text: code, .. } => text(code.as_str())
			.font(EDITOR_FONT)
			.size(metrics::TEXT_SIZE)
			.color(color(colors.body))
			.into(),
	}
}

/// Inline runs, styled by the shared model: bold, italic, and inline code are
/// document semantics, so they are honored rather than shown as their markers.
///
/// Emphasis carries weight and slant only, matching what the source pane shows
/// for the same text; see [`MarkdownPreviewColors`]. Inline code keeps its
/// color when a run is both — a bold `identifier` is still an identifier.
fn markdown_inline_surface<'a>(
	inline: &'a MarkdownInlineText,
	colors: MarkdownPreviewColors,
	foreground: Rgb,
) -> Element<'a, EditorMsg> {
	rich_text(markdown_inline_spans(
		inline,
		colors,
		foreground,
		iced::Font::DEFAULT,
	))
	.size(MARKDOWN_BODY_SIZE)
	.line_height(iced::Pixels(MARKDOWN_BODY_LINE_HEIGHT))
	.into()
}

/// The styled spans of one inline run: prose in `prose_font`, inline code in
/// the editor's monospace face, with weight and slant from the run's style.
fn markdown_inline_spans<'a>(
	inline: &'a MarkdownInlineText,
	colors: MarkdownPreviewColors,
	foreground: Rgb,
	prose_font: iced::Font,
) -> Vec<iced::widget::text::Span<'a, EditorMsg, iced::Font>> {
	inline
		.spans()
		.iter()
		.map(|inline_span| {
			let style = inline_span.style;
			let mut font = if style.code { EDITOR_FONT } else { prose_font };
			if style.strong {
				font.weight = iced::font::Weight::Bold;
			}
			if style.emphasis {
				font.style = iced::font::Style::Italic;
			}
			let span_color = if style.code {
				colors.inline_code
			} else {
				foreground
			};
			span::<EditorMsg, iced::Font>(inline_span.text.as_str())
				.font(font)
				.color(color(span_color))
		})
		.collect()
}

/// A table cell's text: prose in the bundled Polariton Plot Sans, so its width
/// can be estimated (polariton ADR 0001); a word wider than its column breaks.
fn markdown_table_cell_text<'a>(
	cell: &'a MarkdownInlineText,
	colors: MarkdownPreviewColors,
	foreground: Rgb,
) -> Element<'a, EditorMsg> {
	rich_text(markdown_inline_spans(
		cell,
		colors,
		foreground,
		crate::fonts::PLOT_TEXT_FONT,
	))
	.size(MARKDOWN_BODY_SIZE)
	.line_height(iced::Pixels(MARKDOWN_BODY_LINE_HEIGHT))
	.wrapping(iced::widget::text::Wrapping::WordOrGlyph)
	.into()
}

/// A table sized to its pane: column widths are chosen from the cells'
/// content for the width `responsive` reports, and recomputed on resize.
fn markdown_table_surface<'a>(
	rows: &'a [Vec<MarkdownInlineText>],
	colors: MarkdownPreviewColors,
) -> Element<'a, EditorMsg> {
	responsive(move |size| markdown_table_rows(rows, colors, size.width))
		.height(Length::Shrink)
		.into()
}

fn markdown_table_rows<'a>(
	rows: &'a [Vec<MarkdownInlineText>],
	colors: MarkdownPreviewColors,
	pane_width: f32,
) -> Element<'a, EditorMsg> {
	let pixels = markdown_table::table_column_pixels(rows, pane_width, MARKDOWN_BODY_SIZE);
	let padding = markdown_table::TABLE_CELL_PADDING_X;
	let mut laid_out: Vec<Element<'_, EditorMsg>> = Vec::with_capacity(rows.len() + 1);
	for (index, cells) in rows.iter().enumerate() {
		let foreground = if index == 0 {
			colors.heading
		} else {
			colors.body
		};
		// One width vector for every row, a missing cell included, keeps the
		// columns aligned.
		let row_cells = pixels
			.text
			.iter()
			.enumerate()
			.map(|(column, &text_px)| {
				let content = match cells.get(column) {
					Some(cell) => markdown_table_cell_text(cell, colors, foreground),
					None => Space::new().into(),
				};
				container(content)
					.padding([2, padding as u16])
					.width(Length::Fixed((text_px + 2 * padding) as f32))
					.into()
			})
			.collect::<Vec<Element<'_, EditorMsg>>>();
		// Banding is what makes a wide row readable across; it is chrome, so it
		// comes from the UI palette rather than a syntax category.
		let row_alt = colors.row_alt;
		laid_out.push(
			container(row(row_cells))
				.width(Length::Fill)
				.style(move |_| container::Style {
					background: (index % 2 == 1).then(|| Background::Color(color(row_alt))),
					..Default::default()
				})
				.into(),
		);
		if index == 0 {
			laid_out.push(markdown_rule(colors.rule, 0.45));
		}
	}
	column(laid_out).into()
}

fn markdown_rule<'a>(rule_color: Rgb, alpha: f32) -> Element<'a, EditorMsg> {
	container(Space::new().height(Length::Fixed(1.0)))
		.width(Length::Fill)
		.style(move |_| container::Style {
			background: Some(Background::Color(Color {
				a: alpha,
				..color(rule_color)
			})),
			..Default::default()
		})
		.into()
}

fn list_item_marker(marker: ListMarker, checked: Option<bool>) -> String {
	match (checked, marker) {
		(Some(true), _) => "\u{2611}".to_string(),
		(Some(false), _) => "\u{2610}".to_string(),
		(None, ListMarker::Unordered) => "\u{25aa}".to_string(),
		(None, ListMarker::Ordered(number)) => format!("{number}."),
	}
}

fn heading_text_size(level: u8) -> f32 {
	match level {
		1 => 28.0,
		2 => 22.0,
		3 => 18.0,
		_ => MARKDOWN_BODY_SIZE,
	}
}

/// Render one fence: its highlighted body, then its output when the engine
/// gave the fence a cell identity and the host has run it.
///
/// Highlight spans are in source coordinates, so the body's own byte offset is
/// recovered from the fence's source range rather than tracked line by line.
fn markdown_code_block_rows<'a>(
	preview: &'a libaryon::uast::projection::MarkdownPreviewSnapshot,
	source: &'a str,
	range: &std::ops::Range<usize>,
	body: &'a str,
	palette: UiPalette,
	outputs: &'a HashMap<MarkdownCellIdentity, NotebookCellOutput>,
	show_column_types: bool,
) -> Vec<Element<'a, EditorMsg>> {
	let mut produced = Vec::new();
	let body_start = fence_body_start(source, range);
	let cell = preview
		.cells
		.iter()
		.find(|cell| cell.body_range.start.get() == body_start as u64);
	let hidden =
		cell.is_some_and(|cell| cell.presentation.code == MarkdownCellCodeVisibility::Hide);

	if !hidden {
		let mut lines: Vec<Element<'_, EditorMsg>> = Vec::new();
		let mut byte = body_start as u64;
		for line in body.split('\n') {
			lines.push(
				rich_text(markdown_code_fragments(
					line,
					byte,
					&preview.code_highlights,
					preview.theme_colors,
					palette.editor_text,
				))
				.font(EDITOR_FONT)
				.size(metrics::TEXT_SIZE)
				.line_height(iced::Pixels(metrics::LINE_HEIGHT))
				.into(),
			);
			byte = byte.saturating_add(line.len() as u64).saturating_add(1);
		}
		produced.push(preview_row(
			container(column(lines))
				.padding([6, 12])
				.width(Length::Fill)
				.style(move |_| container::Style {
					background: Some(Background::Color(color(palette.gutter_surface))),
					..Default::default()
				})
				.into(),
		));
	}

	if let Some(cell) = cell
		&& let Some(output) = outputs.get(&cell.identity)
		&& cell.presentation.output == libaryon::uast::projection::MarkdownCellOutputTarget::Inline
	{
		produced.push(preview_row(markdown_cell_output_surface(
			cell.identity.clone(),
			output,
			palette,
			show_column_types,
		)));
	}
	produced
}

/// Byte offset of a fence body: the line after the opening fence. An indented
/// code block has no info line, so its body starts where the block does.
fn fence_body_start(source: &str, range: &std::ops::Range<usize>) -> usize {
	let opening = &source[range.clone()];
	if !opening.starts_with("```") && !opening.starts_with("~~~") {
		return range.start;
	}
	opening
		.find('\n')
		.map_or(range.end, |newline| range.start + newline + 1)
}

fn markdown_cell_output_surface<'a>(
	identity: MarkdownCellIdentity,
	output: &'a NotebookCellOutput,
	palette: UiPalette,
	show_column_types: bool,
) -> Element<'a, EditorMsg> {
	let content: Element<'a, EditorMsg> = match output {
		NotebookCellOutput::Running => text("running…")
			.font(EDITOR_FONT)
			.size(metrics::TEXT_SIZE)
			.color(color(palette.preview_text))
			.into(),
		NotebookCellOutput::Table(artifact) => {
			let table: Table<'a, EditorMsg> = Table::new(artifact.frame.as_ref(), 0, artifact.skin)
				.show_column_types(artifact.resolve_show_column_types(show_column_types))
				.emphasis(&artifact.selection_predicate)
				.data_revision(artifact.content_revision);
			let table = if artifact.selection_enabled {
				table.on_selection({
					let identity = identity.clone();
					move |event| EditorMsg::NotebookTableSelection {
						identity: identity.clone(),
						event,
					}
				})
			} else {
				table
			};
			let table: Element<'a, EditorMsg> = table.into();
			if artifact.selection_pending {
				stack![
					table,
					container(text("preparing…").size(12))
						.padding([6, 10])
						.align_x(iced::alignment::Horizontal::Left)
						.align_y(iced::alignment::Vertical::Top),
				]
				.into()
			} else {
				table
			}
		}
		NotebookCellOutput::Plot { surface } => {
			let plot: Element<'_, crate::gui::messages::PlotMessage> = canvas(
				PlotWidget::new(
					surface.kernel.as_ref(),
					surface.composition.title(),
					20.0,
					surface.settings_model.clone(),
					surface.render_revision,
					false,
					PlotRenderLayer::Full,
				)
				.with_raster_coordinator(&surface.raster_coordinator)
				.with_viewport_state(surface.viewport_stamp, surface.viewport_motion)
				.with_selection_state(
					surface.selection_display == crate::selection::SelectionDisplay::Pending,
					&surface.emphasis_anchors,
				)
				.with_composite_emphasis(surface.composite_emphasis.as_deref())
				.with_selection_interaction(
					surface.publication.is_some(),
					&surface.selection_axis_fields,
					&surface.selection_predicate,
				),
			)
			.width(Length::Fill)
			.height(Length::Fill)
			.into();
			let mut layers = stack![plot.map({
				let identity = identity.clone();
				move |message| EditorMsg::NotebookPlot {
					identity: identity.clone(),
					message,
				}
			})];
			if let Some(info) = surface.hovered_info.as_deref() {
				layers = layers.push(
					container(text(info).size(metrics::TEXT_SIZE))
						.padding(6)
						.style(move |_| container::Style {
							background: Some(Background::Color(Color {
								a: 0.85,
								..surface.settings.surrounding_background_color
							})),
							border: iced::Border {
								color: surface.settings.surrounding_decoration_color,
								width: 1.0,
								radius: 2.0.into(),
							},
							text_color: Some(surface.settings.surrounding_decoration_color),
							..Default::default()
						}),
				);
			}
			container(layers)
				.width(Length::Fill)
				.height(Length::Fixed(NOTEBOOK_PLOT_HEIGHT))
				.into()
		}
		NotebookCellOutput::Failed(message) => text(message)
			.font(EDITOR_FONT)
			.size(metrics::TEXT_SIZE)
			.color(color(palette.status_text))
			.into(),
	};
	container(content)
		.padding(8)
		.width(Length::Fill)
		.height(if matches!(output, NotebookCellOutput::Plot { .. }) {
			Length::Fixed(NOTEBOOK_PLOT_HEIGHT)
		} else {
			Length::Fixed(260.0)
		})
		.style(move |_| container::Style {
			background: Some(Background::Color(color(palette.preview_surface))),
			border: iced::Border {
				color: color(palette.divider_surface),
				width: 1.0,
				radius: 0.0.into(),
			},
			..Default::default()
		})
		.into()
}

fn markdown_code_fragments(
	line: &str,
	line_start: u64,
	highlights: &[libaryon::svp::rust_highlight::HighlightSpan],
	theme_colors: [Option<Rgb>; libaryon::svp::rust_highlight::CATEGORY_COUNT],
	default_foreground: Rgb,
) -> Vec<iced::widget::text::Span<'static, EditorMsg, iced::Font>> {
	let mut fragments = Vec::new();
	let mut byte = line_start;
	for ch in line.chars() {
		let foreground = highlights
			.iter()
			.rev()
			.find(|highlight| highlight.start.get() <= byte && byte < highlight.end.get())
			.and_then(|highlight| theme_colors[highlight.category as usize])
			.unwrap_or(default_foreground);
		fragments.push(span::<EditorMsg, iced::Font>(ch.to_string()).color(color(foreground)));
		byte = byte.saturating_add(ch.len_utf8() as u64);
	}
	fragments
}

/// Place a fixed-size element at a pixel offset within the workspace.
fn positioned<'a>(
	x: f32,
	y: f32,
	width: f32,
	height: f32,
	content: Element<'a, EditorMsg>,
) -> Element<'a, EditorMsg> {
	column![
		Space::new().height(Length::Fixed(y)),
		row![
			Space::new().width(Length::Fixed(x)),
			container(content)
				.width(Length::Fixed(width))
				.height(Length::Fixed(height)),
		],
	]
	.into()
}

/// Which window events become editor input.
///
/// **Ordering invariant.** Iced dispatches events to the widget tree first and
/// only then broadcasts them to subscriptions, tagged with whether a widget
/// consumed them. Captured keys are dropped here so typing into app chrome — a
/// connection name, a statement title — does not also edit the SQL document.
///
/// The consequence, which is a real constraint rather than an accident: a
/// native host panel **must not capture keyboard events**, or it would swallow
/// `:` and pane navigation before Baryon ever sees them and the workspace would
/// stop responding while that panel had focus. The result table is safe because
/// it handles only pointer input; keyboard scrolling reaches it the correct way,
/// as `HostEvent::UnhandledInput` that the engine declined.
///
/// A panel that genuinely needs keyboard capture — a Rune console, a native text
/// input — cannot simply capture: it needs a root-level arbiter that forwards to
/// Baryon before children see the key, which is a deliberate architectural
/// change and not a local one. See `plans/wip/notebook-with-panes.md`.
fn editor_input_for(event: &Event, status: event::Status) -> Option<EditorMsg> {
	// Pointer motion/release is observed at the root so a workspace pane drag
	// begun in a header continues while the cursor crosses native table or plot
	// widgets that capture their own pointer events. These messages
	// are inert unless the editor has an active drag.
	match event {
		Event::Window(iced::window::Event::Focused) => {
			return Some(EditorMsg::WindowFocused(true));
		}
		Event::Window(iced::window::Event::Unfocused) => {
			return Some(EditorMsg::WindowFocused(false));
		}
		Event::Mouse(mouse::Event::CursorMoved { position }) => {
			return Some(EditorMsg::RawCursorMoved(*position));
		}
		Event::Mouse(mouse::Event::ButtonReleased(mouse::Button::Left)) => {
			return Some(EditorMsg::Release);
		}
		_ => {}
	}
	if status != event::Status::Ignored {
		return None;
	}
	if let Event::InputMethod(iced::advanced::input_method::Event::Commit(committed)) = event
		&& !committed.is_empty()
	{
		return Some(EditorMsg::Input(InputEvent::Paste(committed.clone())));
	}
	let Event::Keyboard(keyboard::Event::KeyPressed {
		modified_key,
		modifiers,
		text,
		..
	}) = event
	else {
		return None;
	};
	if std::env::var_os("POLARITON_INPUT_TRACE").is_some() {
		eprintln!(
			"[input-trace] modified_key={modified_key:?} modifiers={modifiers:?} status={status:?}"
		);
	}
	// `text` is the compositor's committed-text payload. Emoji pickers, input
	// methods, and composed graphemes can produce text that has no portable key
	// identity, or more than one Unicode scalar. Turning `modified_key` into a
	// `KeyCode::Char` would either drop that input or keep only its first scalar.
	// Route those commits through the engine's existing modal-safe paste path.
	// Ordinary single-character keys stay key events so Normal-mode mappings and
	// command modifiers retain their exact behavior.
	let command_modified = modifiers.control() || modifiers.alt() || modifiers.logo();
	if !command_modified
		&& let Some(committed) = text.as_ref().filter(|value| !value.is_empty())
		&& (committed.chars().nth(1).is_some()
			|| key_code(modified_key).is_none()
			|| matches!(modified_key, Key::Character(value) if value != committed))
	{
		return Some(EditorMsg::Input(InputEvent::Paste(committed.to_string())));
	}
	if !command_modified
		&& let Key::Character(committed) = modified_key
		&& committed.chars().nth(1).is_some()
	{
		return Some(EditorMsg::Input(InputEvent::Paste(committed.to_string())));
	}
	// `modified_key`, not `key`: iced's `key` is the unshifted layout key
	// (Shift+; arrives as ';'), while the engine's keymap expects the produced
	// character (':', 'A', '"', …) with Ctrl kept as a modifier flag — which is
	// exactly `modified_key`'s contract.
	key_code(modified_key).map(|code| {
		EditorMsg::Input(InputEvent::Key {
			code,
			modifiers: map_modifiers(*modifiers),
		})
	})
}

/// The bottom-bar text for the current engine state: `:` command, `/` search,
/// and pending confirm questions all use the same line. Non-Normal modes
/// without a prompt still announce themselves vim-style, since the block cursor
/// is otherwise the only modal feedback. An active prompt outranks the engine's
/// latest status line, which outranks the mode indicator — the vim cmdline
/// ordering.
fn prompt_line(viewport: &Viewport, status_message: Option<&str>) -> Option<String> {
	match viewport.input.mode {
		EditorMode::Command => Some(format!(":{}", viewport.input.prompt_buffer)),
		EditorMode::Search => Some(format!("/{}", viewport.input.prompt_buffer)),
		EditorMode::Password => Some(format!(
			"{} {}",
			viewport
				.input
				.prompt_label
				.as_deref()
				.unwrap_or("Encryption password:"),
			viewport.input.prompt_buffer
		)),
		EditorMode::Confirm => Some(
			viewport
				.confirm_prompt
				.clone()
				.unwrap_or_else(|| "Confirm? [y/n]".to_owned()),
		),
		EditorMode::Insert | EditorMode::Visual { .. } | EditorMode::Normal
			if status_message.is_some() =>
		{
			status_message.map(str::to_owned)
		}
		EditorMode::Insert => Some("-- INSERT --".to_owned()),
		EditorMode::Visual { kind, .. } => Some(
			match kind {
				VisualKind::Char => "-- VISUAL --",
				VisualKind::Line => "-- VISUAL LINE --",
				VisualKind::Block => "-- VISUAL BLOCK --",
			}
			.to_owned(),
		),
		EditorMode::Normal => None,
	}
}

fn prompt_has_cursor(mode: &EditorMode) -> bool {
	matches!(
		mode,
		EditorMode::Command | EditorMode::Search | EditorMode::Password
	)
}

fn clamp_utf8_boundary(text: &str, byte: usize) -> usize {
	let mut byte = byte.min(text.len());
	while !text.is_char_boundary(byte) {
		byte = byte.saturating_sub(1);
	}
	byte
}

/// Translate libaryon's prompt-local insertion index into the displayed
/// command-bar string, whose `:`/`/`/password label is frontend decoration.
fn prompt_cursor_byte(viewport: &Viewport) -> Option<usize> {
	let input = &viewport.input;
	match input.mode {
		EditorMode::Command | EditorMode::Search => {
			Some(1 + clamp_utf8_boundary(&input.prompt_buffer, input.prompt_cursor))
		}
		EditorMode::Password => {
			let label = input
				.prompt_label
				.as_deref()
				.unwrap_or("Encryption password:");
			let buffer_byte = input
				.prompt_buffer
				.char_indices()
				.nth(input.prompt_cursor)
				.map_or(input.prompt_buffer.len(), |(byte, _)| byte);
			Some(label.len() + 1 + buffer_byte)
		}
		_ => None,
	}
}

fn command_bar_fragments(
	prompt: String,
	cursor_byte: Option<usize>,
	cursor_visible: bool,
	palette: UiPalette,
) -> Vec<StyledFragment> {
	let foreground = color(palette.editor_text);
	let Some(cursor_byte) = cursor_byte else {
		return vec![StyledFragment {
			text: prompt,
			foreground,
			background: None,
			underline: false,
		}];
	};
	let cursor_byte = clamp_utf8_boundary(&prompt, cursor_byte);
	let cursor_end = prompt[cursor_byte..]
		.chars()
		.next()
		.map_or(cursor_byte, |character| cursor_byte + character.len_utf8());
	let mut fragments = Vec::with_capacity(3);
	let mut push = |text: String, cursor: bool| {
		if text.is_empty() {
			return;
		}
		fragments.push(StyledFragment {
			text,
			foreground: if cursor && cursor_visible {
				color(palette.editor_background)
			} else {
				foreground
			},
			background: (cursor && cursor_visible).then_some(color(palette.accent)),
			underline: false,
		});
	};
	push(prompt[..cursor_byte].to_owned(), false);
	push(
		if cursor_end == cursor_byte {
			" ".to_owned()
		} else {
			prompt[cursor_byte..cursor_end].to_owned()
		},
		true,
	);
	push(prompt[cursor_end..].to_owned(), false);
	fragments
}

/// Project libaryon's prompt line (`:` command, `/` search, or a confirm
/// question). The engine remains responsible for editing and executing the
/// buffer; this is intentionally display-only so its modal key handling
/// continues to flow through the normal subscription.
fn command_bar(
	prompt: String,
	cursor_byte: Option<usize>,
	cursor_visible: bool,
	palette: UiPalette,
) -> Element<'static, EditorMsg> {
	let fragments = command_bar_fragments(prompt, cursor_byte, cursor_visible, palette)
		.into_iter()
		.map(|fragment| {
			let StyledFragment {
				text,
				foreground,
				background,
				..
			} = fragment;
			let text_span = span::<(), iced::Font>(text).color(foreground);
			match background {
				Some(background) => text_span.background(Background::Color(background)),
				None => text_span,
			}
		})
		.collect::<Vec<_>>();
	container(
		rich_text(fragments)
			.font(EDITOR_FONT)
			.size(metrics::TEXT_SIZE)
			.line_height(iced::Pixels(metrics::LINE_HEIGHT)),
	)
	.width(Length::Fill)
	.height(Length::Fixed(metrics::LINE_HEIGHT))
	.padding([0, 8])
	.style(move |_| container::Style {
		background: Some(Background::Color(color(palette.gutter_surface))),
		..Default::default()
	})
	.into()
}

const MINIMAP_WIDTH: f32 = 80.0;
/// Search-marker gutter on the minimap's right edge, in logical pixels.
const MINIMAP_MARKER_WIDTH: u32 = 3;
/// Oversampling factor: the ink image is rendered at this multiple of the
/// canvas's logical size so hidpi surfaces get sharp per-column detail.
const MINIMAP_SCALE: u32 = 2;

/// Canvas-backed minimap. The engine's `PreviewSnapshot` carries per-column
/// token bins for every source row; this widget projects them through the same
/// shared samplers baryon uses (`sample_preview_bin_range` /
/// `dominant_preview_bin_for_rows`) into a syntax-colored pixel image, then
/// draws the viewport frame, cursor line, and search markers on top.
struct MinimapWidget<'a> {
	pane_id: libaryon::core::PaneId,
	snapshot: &'a MinimapSnapshot,
	theme_colors: [Option<Rgb>; libaryon::svp::rust_highlight::CATEGORY_COUNT],
	palette: UiPalette,
}

fn minimap_view<'a>(
	pane_id: libaryon::core::PaneId,
	snapshot: &'a MinimapSnapshot,
	theme_colors: [Option<Rgb>; libaryon::svp::rust_highlight::CATEGORY_COUNT],
	palette: UiPalette,
) -> Element<'a, EditorMsg> {
	canvas(MinimapWidget {
		pane_id,
		snapshot,
		theme_colors,
		palette,
	})
	.width(Length::Fixed(MINIMAP_WIDTH))
	.height(Length::Fill)
	.into()
}

fn minimap_blend(base: Rgb, accent: Rgb, accent_weight: u32, total_weight: u32) -> Rgb {
	let base_weight = total_weight - accent_weight;
	let channel = |base: u8, accent: u8| {
		((u32::from(base) * base_weight + u32::from(accent) * accent_weight) / total_weight) as u8
	};
	Rgb::new(
		channel(base.r, accent.r),
		channel(base.g, accent.g),
		channel(base.b, accent.b),
	)
}

struct MinimapPixels {
	width: u32,
	height: u32,
	rgba: Vec<u8>,
}

impl MinimapPixels {
	fn new(width: u32, height: u32, base: Rgb) -> Self {
		let rgba = [base.r, base.g, base.b, 255].repeat((width * height) as usize);
		Self {
			width,
			height,
			rgba,
		}
	}

	fn put(&mut self, x: u32, y: u32, color: Rgb) {
		if x >= self.width || y >= self.height {
			return;
		}
		let idx = ((y * self.width + x) * 4) as usize;
		self.rgba[idx..idx + 3].copy_from_slice(&[color.r, color.g, color.b]);
	}

	fn fill(&mut self, x0: u32, y0: u32, x1: u32, y1: u32, color: Rgb) {
		for y in y0..y1.min(self.height) {
			for x in x0..x1.min(self.width) {
				self.put(x, y, color);
			}
		}
	}
}

impl MinimapWidget<'_> {
	fn token_color(&self, bin: libaryon::core::TokenBin, base: Rgb) -> Option<Rgb> {
		use libaryon::engine::EMPTY_PREVIEW_BIN;
		if bin == EMPTY_PREVIEW_BIN {
			return None;
		}
		let accent = self
			.theme_colors
			.get(bin.index())
			.and_then(|color| *color)
			.unwrap_or(self.palette.editor_text);
		Some(minimap_blend(base, accent, 5, 6))
	}

	/// Vertical pixels of image actually covered by document content. Short
	/// files top-align at 2px per line instead of stretching to fill.
	fn content_height(&self, image_height: u32) -> u32 {
		let total_rows = self.total_rows();
		if total_rows == 0 {
			return 0;
		}
		let line_px = self.sparse_line_px();
		(total_rows as u32)
			.saturating_mul(line_px)
			.min(image_height)
	}

	fn total_rows(&self) -> usize {
		match self.snapshot {
			MinimapSnapshot::Preview(preview) => preview.rows.len(),
			MinimapSnapshot::Overview(_) | MinimapSnapshot::ByteFallback(_) => {
				usize::try_from(self.snapshot.overlay().doc_line_count.get()).unwrap_or(usize::MAX)
			}
		}
	}

	fn sparse_line_px(&self) -> u32 {
		if self.total_rows() <= 64 {
			2 * MINIMAP_SCALE
		} else {
			MINIMAP_SCALE
		}
	}

	fn click_target(&self, position_y: f32, bounds_height: f32) -> Option<DocLine> {
		let image_height = (bounds_height.max(1.0) as u32) * MINIMAP_SCALE;
		let content_height = self.content_height(image_height);
		let local_row = (position_y.max(0.0) * MINIMAP_SCALE as f32) as u32;
		let overlay = self.snapshot.overlay();
		let max_doc_line = DocLine::new(overlay.doc_line_count.get().saturating_sub(1));
		minimap_click_viewport_start_line(
			local_row,
			max_doc_line,
			content_height,
			overlay.viewport_line_count,
		)
	}

	fn render_ink(&self, image: &mut MinimapPixels, content_width: u32, content_height: u32) {
		let base = self.palette.minimap_surface;
		match self.snapshot {
			MinimapSnapshot::Preview(preview) => {
				use libaryon::engine::{dominant_preview_bin_for_rows, sample_preview_bin_range};
				let total_rows = preview.rows.len();
				if total_rows == 0 {
					return;
				}
				let line_px = self.sparse_line_px();
				if (total_rows as u32).saturating_mul(line_px) <= image.height {
					// Sparse: one band per source line, width from the line's
					// logical width, per-column dominant token color.
					let max_columns = u32::from(preview.max_columns.max(1));
					for (row_idx, row) in preview.rows.iter().enumerate() {
						if row.logical_width == 0 {
							continue;
						}
						let row_width = (u32::from(row.logical_width)
							.saturating_mul(content_width))
						.div_ceil(max_columns)
						.clamp(1, content_width);
						let y0 = row_idx as u32 * line_px;
						let y1 = (y0 + line_px).min(image.height);
						let ink_top = if line_px > 2 { y0 + 1 } else { y0 };
						let ink_bottom = if line_px > 2 {
							y1.saturating_sub(1)
						} else {
							y1
						};
						for x in 0..row_width {
							let bin = sample_preview_bin_range(
								row,
								x.saturating_sub(1) as usize,
								(x + 2).min(row_width) as usize,
								row_width as usize,
							);
							let Some(color) = self.token_color(bin, base) else {
								continue;
							};
							image.fill(x, ink_top, x + 1, ink_bottom.max(ink_top + 1), color);
						}
					}
				} else {
					// Dense: each pixel row aggregates a slice of source rows;
					// coverage modulates how far the token color leans off the
					// surface so sparse regions read lighter.
					for y in 0..content_height {
						let row_start = (y as usize * total_rows) / content_height.max(1) as usize;
						let row_end = ((y as usize + 1) * total_rows)
							.div_ceil(content_height.max(1) as usize)
							.max(row_start + 1)
							.min(total_rows);
						let rows = &preview.rows[row_start.min(total_rows - 1)..row_end];
						for x in 0..content_width {
							let Some((bin, non_empty, sampled)) = dominant_preview_bin_for_rows(
								rows,
								x as usize,
								x as usize + 1,
								content_width as usize,
								preview.max_columns,
							) else {
								continue;
							};
							let Some(token) = self.token_color(bin, base) else {
								continue;
							};
							let coverage =
								(2 + (u32::from(non_empty) * 6) / u32::from(sampled.max(1))).min(8);
							image.put(x, y, minimap_blend(base, token, coverage, 8));
						}
					}
				}
			}
			MinimapSnapshot::Overview(overview) | MinimapSnapshot::ByteFallback(overview) => {
				if overview.bands.is_empty() {
					return;
				}
				let accent = self.palette.minimap_accent;
				for y in 0..content_height {
					let band = (y as usize * overview.bands.len()) / content_height.max(1) as usize;
					let density = overview.bands[band.min(overview.bands.len() - 1)];
					if density == 0 {
						continue;
					}
					let line_width = (u32::from(density) * content_width / 255).max(1);
					image.fill(0, y, line_width.min(content_width), y + 1, accent);
				}
			}
		}
	}

	fn render_search_markers(&self, image: &mut MinimapPixels, content_height: u32) {
		let overlay = self.snapshot.overlay();
		if content_height == 0 || overlay.search_bands.is_empty() {
			return;
		}
		let active = self.palette.search_highlight;
		let inactive = minimap_blend(self.palette.minimap_surface, active, 3, 5);
		let marker_x = image
			.width
			.saturating_sub(MINIMAP_MARKER_WIDTH * MINIMAP_SCALE);
		let bands = overlay.search_bands.len() as u32;
		for (band_idx, intensity) in overlay.search_bands.iter().copied().enumerate() {
			if intensity == 0 {
				continue;
			}
			let y0 = (band_idx as u32 * content_height) / bands;
			let y1 = (((band_idx as u32 + 1) * content_height) / bands).max(y0 + 1);
			let color = if overlay.active_search_band == Some(band_idx) {
				active
			} else {
				inactive
			};
			image.fill(marker_x, y0, image.width, y1, color);
		}
	}
}

/// Cached ink image. The app polls the engine on a 16ms tick, so `draw` runs
/// at frame rate; regenerating the pixel buffer (and minting a fresh
/// `image::Handle`, which defeats iced's texture cache) every frame pins a
/// core. The ink only changes on edits, theme swaps, or resizes — everything
/// else (viewport frame, cursor, hover) is drawn as vector overlays — so the
/// handle is reused until the fingerprint of its actual inputs changes.
#[derive(Default)]
struct MinimapInkCache {
	ink: std::cell::RefCell<Option<(u64, iced::advanced::image::Handle)>>,
	swatches: std::cell::RefCell<
		Option<(
			Rgb,
			iced::advanced::image::Handle,
			iced::advanced::image::Handle,
		)>,
	>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MinimapOverlayTone {
	Frame,
	Cursor,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct MinimapOverlayImage {
	bounds: iced::Rectangle,
	tone: MinimapOverlayTone,
}

fn minimap_live_overlays(
	overlay: &libaryon::engine::MinimapOverlay,
	content_height: f32,
	size: iced::Size,
) -> Vec<MinimapOverlayImage> {
	if content_height <= 0.0 {
		return Vec::new();
	}
	let doc_lines = overlay.doc_line_count.get().max(1);
	let y_of = |line: u64| (line as f32 / doc_lines as f32) * content_height;
	let top = y_of(overlay.viewport_start_line.get());
	let bottom = y_of(overlay.viewport_end_line.get()).max(top + 1.0);
	let cursor_y = y_of(overlay.cursor_line.get());
	vec![
		MinimapOverlayImage {
			bounds: iced::Rectangle::new(
				iced::Point::new(0.0, top),
				iced::Size::new(size.width, 1.0),
			),
			tone: MinimapOverlayTone::Frame,
		},
		MinimapOverlayImage {
			bounds: iced::Rectangle::new(
				iced::Point::new(0.0, bottom - 1.0),
				iced::Size::new(size.width, 1.0),
			),
			tone: MinimapOverlayTone::Frame,
		},
		MinimapOverlayImage {
			bounds: iced::Rectangle::new(
				iced::Point::new(0.0, top),
				iced::Size::new(1.0, bottom - top),
			),
			tone: MinimapOverlayTone::Frame,
		},
		MinimapOverlayImage {
			bounds: iced::Rectangle::new(
				iced::Point::new(size.width - 1.0, top),
				iced::Size::new(1.0, bottom - top),
			),
			tone: MinimapOverlayTone::Frame,
		},
		// Cursor comes last so it remains the final pixel at intersections with
		// the viewport frame.
		MinimapOverlayImage {
			bounds: iced::Rectangle::new(
				iced::Point::new(0.0, cursor_y),
				iced::Size::new(size.width, 1.0),
			),
			tone: MinimapOverlayTone::Cursor,
		},
	]
}

impl MinimapWidget<'_> {
	/// Hash of everything `render_ink` + `render_search_markers` read. The
	/// engine's content revision names the shared immutable rows/bands without
	/// rescanning them on every 16ms Iced redraw.
	///
	/// The overlay's viewport/cursor fields are deliberately excluded: they
	/// change on every scroll and keystroke but never touch the ink image.
	fn ink_fingerprint(&self, width: u32, height: u32) -> u64 {
		use std::hash::{Hash, Hasher};
		let mut hasher = std::collections::hash_map::DefaultHasher::new();
		width.hash(&mut hasher);
		height.hash(&mut hasher);
		match self.snapshot {
			MinimapSnapshot::Preview(_) => 0u8.hash(&mut hasher),
			MinimapSnapshot::Overview(_) => 1u8.hash(&mut hasher),
			MinimapSnapshot::ByteFallback(_) => 2u8.hash(&mut hasher),
		}
		self.snapshot.revision().hash(&mut hasher);
		let overlay = self.snapshot.overlay();
		overlay.search_bands.hash(&mut hasher);
		overlay.active_search_band.hash(&mut hasher);
		for color in self.theme_colors.iter().flatten().chain([
			&self.palette.minimap_surface,
			&self.palette.minimap_accent,
			&self.palette.search_highlight,
			&self.palette.editor_text,
		]) {
			(color.r, color.g, color.b).hash(&mut hasher);
		}
		hasher.finish()
	}

	fn ink_handle(
		&self,
		cache: &MinimapInkCache,
		width: u32,
		height: u32,
	) -> iced::advanced::image::Handle {
		let fingerprint = self.ink_fingerprint(width, height);
		let mut slot = cache.ink.borrow_mut();
		if let Some((cached_fingerprint, handle)) = slot.as_ref()
			&& *cached_fingerprint == fingerprint
		{
			return handle.clone();
		}
		let trace_started = std::env::var_os("KET_MINIMAP_TRACE").map(|_| time::Instant::now());
		let mut image = MinimapPixels::new(width, height, self.palette.minimap_surface);
		let content_width = width.saturating_sub(MINIMAP_MARKER_WIDTH * MINIMAP_SCALE);
		let content_height = self.content_height(height);
		self.render_ink(&mut image, content_width, content_height);
		self.render_search_markers(&mut image, content_height);
		let handle =
			iced::advanced::image::Handle::from_rgba(image.width, image.height, image.rgba);
		if let Some(started) = trace_started {
			eprintln!(
				"[minimap] polariton-raster width={width} height={height} revision={:?} elapsed={:?}",
				self.snapshot.revision(),
				started.elapsed(),
			);
		}
		*slot = Some((fingerprint, handle.clone()));
		handle
	}

	fn overlay_swatches(
		&self,
		cache: &MinimapInkCache,
	) -> (iced::advanced::image::Handle, iced::advanced::image::Handle) {
		let accent = self.palette.minimap_accent;
		let mut slot = cache.swatches.borrow_mut();
		if let Some((cached_accent, frame, cursor)) = slot.as_ref()
			&& *cached_accent == accent
		{
			return (frame.clone(), cursor.clone());
		}
		let pixel = |alpha| {
			iced::advanced::image::Handle::from_rgba(
				1,
				1,
				vec![accent.r, accent.g, accent.b, alpha],
			)
		};
		let frame = pixel(217);
		let cursor = pixel(255);
		*slot = Some((accent, frame.clone(), cursor.clone()));
		(frame, cursor)
	}
}

impl canvas::Program<EditorMsg> for MinimapWidget<'_> {
	type State = MinimapInkCache;

	fn draw(
		&self,
		state: &Self::State,
		renderer: &iced::Renderer,
		_theme: &iced::Theme,
		bounds: iced::Rectangle,
		_cursor: mouse::Cursor,
	) -> Vec<canvas::Geometry> {
		let mut frame = canvas::Frame::new(renderer, bounds.size());
		let width = (bounds.width.max(1.0) as u32) * MINIMAP_SCALE;
		let height = (bounds.height.max(1.0) as u32) * MINIMAP_SCALE;
		let content_height = self.content_height(height);
		frame.draw_image(
			iced::Rectangle::new(iced::Point::ORIGIN, bounds.size()),
			iced::advanced::image::Image::new(self.ink_handle(state, width, height)),
		);

		// Iced's WGPU canvas batches meshes before images regardless of call
		// order. These live marks therefore use cached 1×1 raster swatches:
		// ink and overlays stay in one image batch, whose insertion order is
		// preserved in both debug and release builds.
		let overlay = self.snapshot.overlay();
		let content_height_logical = content_height as f32 / MINIMAP_SCALE as f32;
		let (frame_swatch, cursor_swatch) = self.overlay_swatches(state);
		for live in minimap_live_overlays(overlay, content_height_logical, bounds.size()) {
			let swatch = match live.tone {
				MinimapOverlayTone::Frame => frame_swatch.clone(),
				MinimapOverlayTone::Cursor => cursor_swatch.clone(),
			};
			frame.draw_image(live.bounds, iced::advanced::image::Image::new(swatch));
		}
		vec![frame.into_geometry()]
	}

	fn update(
		&self,
		_state: &mut Self::State,
		event: &Event,
		bounds: iced::Rectangle,
		cursor: mouse::Cursor,
	) -> Option<canvas::Action<EditorMsg>> {
		let Event::Mouse(mouse::Event::ButtonPressed(mouse::Button::Left)) = event else {
			return None;
		};
		let position = cursor.position_in(bounds)?;
		Some(
			canvas::Action::publish(EditorMsg::MinimapGoto {
				pane_id: self.pane_id,
				line: self.click_target(position.y, bounds.height)?,
			})
			.and_capture(),
		)
	}

	fn mouse_interaction(
		&self,
		_state: &Self::State,
		bounds: iced::Rectangle,
		cursor: mouse::Cursor,
	) -> mouse::Interaction {
		if cursor.is_over(bounds) {
			mouse::Interaction::Pointer
		} else {
			mouse::Interaction::default()
		}
	}
}

fn map_modifiers(modifiers: keyboard::Modifiers) -> Modifiers {
	let mut mapped = Modifiers::NONE;
	if modifiers.shift() {
		mapped |= Modifiers::SHIFT;
	}
	if modifiers.control() {
		mapped |= Modifiers::CONTROL;
	}
	if modifiers.alt() {
		mapped |= Modifiers::ALT;
	}
	if modifiers.logo() {
		mapped |= Modifiers::SUPER;
	}
	mapped
}

fn key_code(key: &Key) -> Option<KeyCode> {
	use iced::keyboard::key::Named;
	Some(match key.as_ref() {
		Key::Character(value) => KeyCode::Char(value.chars().next()?),
		Key::Named(Named::Space) => KeyCode::Char(' '),
		Key::Named(Named::Backspace) => KeyCode::Backspace,
		Key::Named(Named::Enter) => KeyCode::Enter,
		Key::Named(Named::ArrowLeft) => KeyCode::Left,
		Key::Named(Named::ArrowRight) => KeyCode::Right,
		Key::Named(Named::ArrowUp) => KeyCode::Up,
		Key::Named(Named::ArrowDown) => KeyCode::Down,
		Key::Named(Named::Home) => KeyCode::Home,
		Key::Named(Named::End) => KeyCode::End,
		Key::Named(Named::PageUp) => KeyCode::PageUp,
		Key::Named(Named::PageDown) => KeyCode::PageDown,
		Key::Named(Named::Tab) => KeyCode::Tab,
		Key::Named(Named::Delete) => KeyCode::Delete,
		Key::Named(Named::Insert) => KeyCode::Insert,
		Key::Named(Named::Escape) => KeyCode::Esc,
		_ => return None,
	})
}

#[cfg(test)]
mod tests {
	use super::{
		BUSY_SPINNER_INTERVAL, BusySpinner, CodeEditor, DIVIDER_GRAB_PROXIMITY_PX,
		DRAG_ACTIVATION_DEADBAND_PX, EditorCommand, EditorMsg, HostPanelPlacement, HostPlotState,
		INITIAL_ROWS, InputEvent, KeyCode, LanguageId, MarkdownBlock, MarkdownPreviewColors,
		Modifiers, PANE_HEADER_HEIGHT, PREVIEW_ROW_GAP, PaneDividerReservation, PaneTabAction,
		PanelContent, PanelStatus, PlotPaneMsg, Rgb, SplitDirection, UiPalette,
		command_bar_fragments, divider_candidate_at, divider_candidate_rect_px,
		divider_press_is_candidate, drag_activation_reached, fence_body_start, highlight_span_at,
		host_panel_content_frame, host_panel_content_style, markdown_code_fragments, metrics,
		pane_content_stack, pane_gutter_width, pane_title, parse_markdown_blocks,
		plot_source_attachment_status, polariton_engine_config, preview_row_budget,
		preview_source_window, prompt_cursor_byte, viewport_cells, visible_blocks,
	};
	use crate::gui::table_skin::{TableRgba, TableSkin};
	use libaryon::svp::markdown_highlight::MarkdownConstruct;

	#[test]
	fn product_0141_attachment_requires_live_generation_and_current_view_identity() {
		use crate::presentation_registry::{
			PlotSourceAttachment, PresentationSourceModel, SourceAttachmentStatus,
			StampedPresentationSourceModel,
		};
		use crate::rune_view::LocalViewIdentity;
		use libaryon::core::{BufferId, StateId};
		use std::collections::{HashMap, HashSet};
		use std::sync::Arc;

		let buffer_id = BufferId::new(7);
		let generation = StateId::new(11);
		let identity = LocalViewIdentity::Named("plot".to_owned());
		let attachment = PlotSourceAttachment {
			identity: identity.clone(),
			source: StampedPresentationSourceModel {
				buffer_id,
				document_generation: generation,
				model: Arc::new(PresentationSourceModel::default()),
			},
			expression: None,
		};
		let live = HashSet::from([buffer_id]);
		let generations = HashMap::from([(buffer_id, generation)]);
		let views = HashMap::from([(buffer_id, HashSet::from([identity.clone()]))]);

		assert_eq!(
			plot_source_attachment_status(Some(&attachment), true, &live, &generations, &views,),
			SourceAttachmentStatus::Attached
		);
		assert_eq!(
			plot_source_attachment_status(
				Some(&attachment),
				true,
				&live,
				&HashMap::from([(buffer_id, StateId::new(12))]),
				&views,
			),
			SourceAttachmentStatus::OutOfDate
		);
		assert_eq!(
			plot_source_attachment_status(
				Some(&attachment),
				true,
				&live,
				&generations,
				&HashMap::from([(buffer_id, HashSet::new())]),
			),
			SourceAttachmentStatus::OutOfDate,
			"the append-only panel map is not a current-view witness"
		);
		assert_eq!(
			plot_source_attachment_status(
				Some(&attachment),
				true,
				&HashSet::new(),
				&generations,
				&views,
			),
			SourceAttachmentStatus::Detached
		);
	}
	use libaryon::svp::rust_highlight::TokenCategory;
	use std::thread;
	use std::time::{Duration, Instant};

	fn product_0075_test_plot() -> (
		crate::plot::request::ResolvedPlot,
		std::sync::Arc<dyn crate::plot::common::PlotKernel + Send + Sync>,
	) {
		let resolved = crate::plot::request::plan(crate::plot::request::PlotRequest {
			source: crate::plot::request::PlotSource::Materialized {
				name: "PRODUCT-0075 fixture".to_owned(),
				data: crate::result_artifact::ResultArtifact::test_frame(
					polars::df!("x" => [1.0_f64, 2.0], "y" => [2.0_f64, 4.0]).expect("plot frame"),
				),
			},
			authored_spec: crate::plot::spec::AuthoredPlotSpec::xy(
				crate::plot::composition::PlotComposition::single(
					crate::plot::core::PlotType::Line,
				),
				"x",
				"y",
			),
		})
		.expect("resolved line");
		let kernel =
			crate::plot::factory::create_plot(&resolved.resolved_spec, &resolved.data, 800, 480);
		(resolved, kernel)
	}

	#[test]
	fn product_0141_settings_inspector_is_collapsed_and_toggles_per_pane() {
		let (_, kernel) = product_0075_test_plot();
		let mut plot = HostPlotState::new(
			"plot.line".to_owned(),
			std::sync::Arc::clone(&kernel),
			crate::plot::theme::PlotSettingsLayer::default(),
		);
		assert!(!plot.settings_inspector_open);
		plot.update(PlotPaneMsg::ToggleSettingsInspector);
		assert!(plot.settings_inspector_open);

		plot.replace(
			"plot.line rerun".to_owned(),
			kernel,
			crate::plot::theme::PlotSettingsLayer::default(),
		);
		assert!(
			plot.settings_inspector_open,
			"a rerun preserves the pane-local disclosure choice"
		);
		plot.update(PlotPaneMsg::ToggleSettingsInspector);
		assert!(!plot.settings_inspector_open);
	}

	#[test]
	fn product_0142_preview_discards_or_promotes_without_a_durable_override() {
		use crate::presentation_registry::{
			PlotSourceAttachment, PresentationSourceModel, StampedPresentationSourceModel,
		};
		use crate::rune_view::LocalViewIdentity;
		use libaryon::core::{BufferId, StateId};
		use std::sync::Arc;

		let (_, kernel) = product_0075_test_plot();
		let attachment = |generation| PlotSourceAttachment {
			identity: LocalViewIdentity::Anonymous(0),
			source: StampedPresentationSourceModel {
				buffer_id: BufferId::new(7),
				document_generation: generation,
				model: Arc::new(PresentationSourceModel::default()),
			},
			expression: None,
		};
		let mut plot = HostPlotState::new_with_source(
			"authoritative".to_owned(),
			Arc::clone(&kernel),
			crate::plot::theme::PlotSettingsLayer::default(),
			Some(attachment(StateId::new(3))),
			Some(crate::plot::core::PlotType::Line),
		);
		plot.show_source_preview(
			"candidate".to_owned(),
			Arc::clone(&kernel),
			crate::plot::theme::PlotSettingsLayer::default(),
			attachment(StateId::new(3)),
			Some(crate::plot::core::PlotType::Line),
		);
		assert_eq!(plot.display_label, "candidate");
		plot.discard_source_preview();
		assert_eq!(plot.display_label, "authoritative");
		assert_eq!(
			plot.writeback_attachment()
				.unwrap()
				.source
				.document_generation,
			StateId::new(3)
		);

		plot.show_source_preview(
			"committed".to_owned(),
			kernel,
			crate::plot::theme::PlotSettingsLayer::default(),
			attachment(StateId::new(3)),
			Some(crate::plot::core::PlotType::Line),
		);
		let preview_viewport = plot.viewport_stamp.next();
		plot.update(PlotPaneMsg::ViewportChanged {
			stamp: preview_viewport,
			domains: crate::plot::theme::PlotDomainOverrides {
				x_min: Some(0.25),
				x_max: Some(0.75),
				y_min: Some(0.25),
				y_max: Some(0.75),
			},
			quiet_settle: false,
		});
		assert!(matches!(
			plot.plot_settings_model.pane_override.domains,
			crate::plot::spec::Override::Set(_)
		));
		assert!(plot.promote_source_preview(StateId::new(4)));
		assert!(matches!(
			plot.plot_settings_model.pane_override.domains,
			crate::plot::spec::Override::Inherit
		));
		assert_eq!(
			plot.viewport_motion,
			crate::plot::common::ViewportMotion::Settled
		);
		plot.discard_source_preview();
		assert_eq!(plot.display_label, "committed");
		assert_eq!(
			plot.writeback_attachment()
				.unwrap()
				.source
				.document_generation,
			StateId::new(4),
			"promotion envelopes the candidate source model with the acknowledged generation"
		);

		plot.show_source_preview(
			"superseded candidate".to_owned(),
			Arc::clone(&plot.kernel),
			crate::plot::theme::PlotSettingsLayer::default(),
			attachment(StateId::new(4)),
			Some(crate::plot::core::PlotType::Line),
		);
		plot.setting_drafts.insert(
			crate::presentation_registry::SettingKey::Title,
			"draft".to_owned(),
		);
		plot.replace_with_source(
			"fresh rerun".to_owned(),
			Arc::clone(&plot.kernel),
			crate::plot::theme::PlotSettingsLayer::default(),
			Some(attachment(StateId::new(4))),
			Some(crate::plot::core::PlotType::Line),
		);
		plot.discard_source_preview();
		assert_eq!(plot.display_label, "fresh rerun");
		assert!(plot.setting_drafts.is_empty());
		assert!(
			!plot.promote_source_preview(StateId::new(5)),
			"an acknowledgement cannot promote after a rerun supersedes its preview"
		);
		assert_eq!(
			plot.writeback_attachment()
				.unwrap()
				.source
				.document_generation,
			StateId::new(4),
			"a superseded candidate must not restamp the rerun source model"
		);
	}

	fn product_0074_framed_host_panel() -> iced::Element<'static, EditorMsg, iced::Theme, ()> {
		let header: iced::Element<'static, EditorMsg, iced::Theme, ()> = iced::widget::Space::new()
			.width(iced::Length::Fill)
			.height(iced::Length::Fixed(PANE_HEADER_HEIGHT))
			.into();
		let content: iced::Element<'static, EditorMsg, iced::Theme, ()> =
			iced::widget::Space::new()
				.width(iced::Length::Fill)
				.height(iced::Length::Fill)
				.into();
		pane_content_stack(
			header,
			host_panel_content_frame(content, UiPalette::default()),
		)
	}

	fn product_0074_leaf_bounds(node: &iced::advanced::layout::Node) -> Vec<iced::Rectangle> {
		fn collect(layout: iced::advanced::Layout<'_>, leaves: &mut Vec<iced::Rectangle>) {
			let children = layout.children().collect::<Vec<_>>();
			if children.is_empty() {
				leaves.push(layout.bounds());
			} else {
				for child in children {
					collect(child, leaves);
				}
			}
		}
		let mut leaves = Vec::new();
		collect(iced::advanced::Layout::new(node), &mut leaves);
		leaves
	}

	fn product_0074_compact_editor(text: &str) -> CodeEditor {
		CodeEditor::spawn(
			polariton_engine_config(None, PaneDividerReservation::NONE, None, Some((120, 40))),
			Some(text),
		)
	}

	fn product_0111_editor(reservation: PaneDividerReservation, text: &str) -> CodeEditor {
		CodeEditor::spawn(
			polariton_engine_config(None, reservation, None, Some((120, 40))),
			Some(text),
		)
	}

	#[cfg(feature = "toron")]
	#[test]
	fn product_0050_canvas_hide_keeps_anonymous_and_named_panel_chrome_identifiable() {
		use crate::plot::spec::Presence;
		use crate::rune_relation_envelope::{LocalViewIdentity, ViewContentKind, ViewPresentation};

		let mut presentation = ViewPresentation {
			content_kind: ViewContentKind::Plot,
			display_label: "plot.line".to_owned(),
			authored_title: Presence::Hide,
		};
		assert_eq!(
			super::rune_view_chrome_title(&LocalViewIdentity::Anonymous(1), &presentation),
			"plot.line 2"
		);
		presentation.authored_title = Presence::Inherit;
		assert_eq!(
			super::rune_view_chrome_title(&LocalViewIdentity::Anonymous(1), &presentation),
			"plot.line 2"
		);
		presentation.authored_title =
			Presence::Show(std::sync::Arc::new("Canvas title".to_owned()));
		assert_eq!(
			super::rune_view_chrome_title(&LocalViewIdentity::Anonymous(1), &presentation),
			"Canvas title 2"
		);
		assert_eq!(
			super::rune_view_chrome_title(
				&LocalViewIdentity::Named("stable-view".to_owned()),
				&presentation,
			),
			"stable-view"
		);
	}

	#[test]
	fn highlight_lookup_preserves_nested_span_priority() {
		use libaryon::core::DocByte;
		use libaryon::svp::rust_highlight::{HighlightSpan, TokenCategory};

		let spans = [
			HighlightSpan::new(DocByte::new(0), DocByte::new(100), TokenCategory::BodyText),
			HighlightSpan::new(DocByte::new(20), DocByte::new(30), TokenCategory::Keyword),
		];
		assert_eq!(
			highlight_span_at(&spans, DocByte::new(25)).map(|span| span.category),
			Some(TokenCategory::Keyword)
		);
		assert_eq!(
			highlight_span_at(&spans, DocByte::new(35)).map(|span| span.category),
			Some(TokenCategory::BodyText)
		);
		assert_eq!(highlight_span_at(&spans, DocByte::new(100)), None);
	}

	#[test]
	fn startup_viewport_uses_the_actual_workspace_pixels() {
		assert_eq!(viewport_cells(iced::Size::new(1900.0, 967.0)), (197, 43));
	}

	#[test]
	fn busy_spinner_advances_at_baryons_cadence_and_restarts() {
		let start = Instant::now();
		let mut spinner = BusySpinner::new();
		spinner.restart(start);

		spinner.advance(start + BUSY_SPINNER_INTERVAL - Duration::from_millis(1));
		assert_eq!(spinner.phase, 0);
		spinner.advance(start + BUSY_SPINNER_INTERVAL * 3);
		assert_eq!(spinner.phase, 3);

		spinner.restart(start + Duration::from_secs(1));
		assert_eq!(spinner.phase, 0);
	}

	fn wait_for_content(editor: &mut CodeEditor, expected: &str) {
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.cached_content() != expected && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(editor.cached_content(), expected);
	}

	fn send_keys(editor: &mut CodeEditor, keys: impl IntoIterator<Item = char>) {
		for key in keys {
			let _ = editor.update(EditorMsg::Input(InputEvent::Key {
				code: KeyCode::Char(key),
				modifiers: Modifiers::NONE,
			}));
		}
	}

	fn navigation_fixture(label: &str) -> std::path::PathBuf {
		let nonce = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.expect("time should move forward")
			.as_nanos();
		// Git reports resolved paths; macOS temp dirs sit behind `/var` → `/private/var`.
		// Windows canonical paths carry a `\\?\` prefix Git never prints, so resolve on Unix only.
		let temp = std::env::temp_dir();
		#[cfg(unix)]
		let temp = temp.canonicalize().unwrap_or(temp);
		temp.join(format!(
			"polariton-file-browser-{label}-{}-{nonce}",
			std::process::id()
		))
	}

	fn wait_for_file_browser(editor: &mut CodeEditor) {
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|viewport| !viewport.panes.iter().any(|pane| pane.is_file_browser))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.is_some_and(|viewport| viewport.panes.iter().any(|pane| pane.is_file_browser)),
			"file browser should be projected"
		);
	}

	#[test]
	fn minimap_ink_handle_is_cached_until_content_changes() {
		use super::{MinimapInkCache, MinimapWidget};
		use libaryon::core::{DocLine, PaneId, TokenBin};
		use libaryon::engine::{
			MinimapContentRevision, MinimapOverlay, MinimapSnapshot, PREVIEW_BIN_COLUMNS,
			PreviewRow, PreviewSnapshot, UiPalette,
		};
		use libaryon::svp::rust_highlight::{CATEGORY_COUNT, TokenCategory};

		let make_snapshot = |category: TokenCategory| {
			MinimapSnapshot::Preview(PreviewSnapshot::new(
				MinimapOverlay::new(DocLine::ZERO, 2, DocLine::ZERO),
				MinimapContentRevision::new(
					libaryon::core::BufferId::ZERO,
					libaryon::core::StateId::ZERO,
					category as u64,
				),
				8,
				vec![PreviewRow {
					logical_width: 8,
					bins: vec![TokenBin::new(category as u8); PREVIEW_BIN_COLUMNS]
						.into_boxed_slice(),
				}],
			))
		};
		let snapshot = make_snapshot(TokenCategory::Keyword);
		let widget = MinimapWidget {
			pane_id: PaneId::new(1),
			snapshot: &snapshot,
			theme_colors: [None; CATEGORY_COUNT],
			palette: UiPalette::default(),
		};
		let cache = MinimapInkCache::default();
		let first = widget.ink_handle(&cache, 64, 64);
		let second = widget.ink_handle(&cache, 64, 64);
		assert_eq!(
			first.id(),
			second.id(),
			"unchanged content must reuse the handle"
		);

		let mut searched = snapshot.clone();
		searched.overlay_mut().search_bands[0] = 255;
		let searched_widget = MinimapWidget {
			pane_id: PaneId::new(1),
			snapshot: &searched,
			theme_colors: [None; CATEGORY_COUNT],
			palette: UiPalette::default(),
		};
		let searched_handle = searched_widget.ink_handle(&cache, 64, 64);
		assert_ne!(
			first.id(),
			searched_handle.id(),
			"search bands must invalidate ink independently of content revision"
		);

		let edited = make_snapshot(TokenCategory::Function);
		let widget = MinimapWidget {
			pane_id: PaneId::new(1),
			snapshot: &edited,
			theme_colors: [None; CATEGORY_COUNT],
			palette: UiPalette::default(),
		};
		let third = widget.ink_handle(&cache, 64, 64);
		assert_ne!(first.id(), third.id(), "edits must rebuild the ink image");
	}

	#[test]
	fn minimap_click_centers_the_hit_with_leading_context() {
		use super::{EditorMsg, MinimapInkCache, MinimapWidget};
		use iced::widget::canvas::{self, Program as _};
		use iced::{Point, Rectangle, Size, event, mouse};
		use libaryon::core::{DocLine, DocLineCount, PaneId};
		use libaryon::engine::{
			MinimapContentRevision, MinimapOverlay, MinimapSnapshot, OverviewSnapshot, UiPalette,
		};
		use libaryon::svp::rust_highlight::CATEGORY_COUNT;

		let mut overlay = MinimapOverlay::new(DocLine::ZERO, 40, DocLine::ZERO);
		overlay.doc_line_count = DocLineCount::new(10_001);
		let snapshot = MinimapSnapshot::Overview(OverviewSnapshot::new(
			overlay,
			MinimapContentRevision::ZERO,
			vec![1],
		));
		let pane_id = PaneId::new(1);
		let widget = MinimapWidget {
			pane_id,
			snapshot: &snapshot,
			theme_colors: [None; CATEGORY_COUNT],
			palette: UiPalette::default(),
		};

		assert_eq!(widget.click_target(0.0, 80.0), Some(DocLine::ZERO));
		assert_eq!(
			widget.click_target(40.0, 80.0),
			Some(DocLine::new(5_011)),
			"the interpolated line is shifted up by half the 40-line viewport"
		);
		assert_eq!(
			widget.click_target(79.5, 80.0),
			Some(DocLine::new(9_980)),
			"the bottom of a 10k-line minimap must request the document tail"
		);

		let bounds = Rectangle::new(Point::new(100.0, 200.0), Size::new(80.0, 80.0));
		let action = widget
			.update(
				&mut MinimapInkCache::default(),
				&canvas::Event::Mouse(mouse::Event::ButtonPressed(mouse::Button::Left)),
				bounds,
				mouse::Cursor::Available(Point::new(140.0, 279.5)),
			)
			.expect("minimap press action");
		let (message, _, status) = action.into_inner();
		assert_eq!(
			status,
			event::Status::Captured,
			"the editor surface must not reinterpret the minimap press as a text click"
		);
		assert!(matches!(
			message,
			Some(EditorMsg::MinimapGoto {
				pane_id: clicked_pane,
				line,
			}) if clicked_pane == pane_id && line == DocLine::new(9_980)
		));
	}

	#[test]
	fn minimap_live_images_finish_with_cursor_over_viewport_frame() {
		use super::{MinimapInkCache, MinimapOverlayTone, MinimapWidget, minimap_live_overlays};
		use libaryon::core::{DocLine, DocLineCount};
		use libaryon::engine::{
			MinimapContentRevision, MinimapOverlay, MinimapSnapshot, OverviewSnapshot, UiPalette,
		};
		use libaryon::svp::rust_highlight::CATEGORY_COUNT;

		let mut overlay = MinimapOverlay::new(DocLine::new(20), 10, DocLine::new(20));
		overlay.doc_line_count = DocLineCount::new(100);
		let layers = minimap_live_overlays(&overlay, 100.0, iced::Size::new(80.0, 100.0));
		assert_eq!(layers.len(), 5);
		assert!(
			layers[..4]
				.iter()
				.all(|layer| layer.tone == MinimapOverlayTone::Frame)
		);
		assert_eq!(layers[4].tone, MinimapOverlayTone::Cursor);
		let intersection = iced::Point::new(40.0, 20.5);
		assert_eq!(
			layers
				.iter()
				.rfind(|layer| layer.bounds.contains(intersection))
				.map(|layer| layer.tone),
			Some(MinimapOverlayTone::Cursor),
			"the cursor must own the final pixel where it meets the frame"
		);

		let snapshot = MinimapSnapshot::Overview(OverviewSnapshot::new(
			overlay,
			MinimapContentRevision::ZERO,
			vec![1],
		));
		let widget = MinimapWidget {
			pane_id: libaryon::core::PaneId::new(1),
			snapshot: &snapshot,
			theme_colors: [None; CATEGORY_COUNT],
			palette: UiPalette::default(),
		};
		let cache = MinimapInkCache::default();
		let first = widget.overlay_swatches(&cache);
		let second = widget.overlay_swatches(&cache);
		assert_eq!(first.0.id(), second.0.id());
		assert_eq!(first.1.id(), second.1.id());
	}

	#[test]
	fn focused_pane_frame_is_a_single_accent_pixel() {
		use super::focused_pane_border;

		let palette = libaryon::engine::UiPalette::default();
		let border = focused_pane_border(palette);
		assert_eq!(border.width, 1.0);
		assert_eq!(border.color, super::color(palette.accent));
	}

	#[test]
	fn cursor_blink_stays_solid_after_activity_and_while_unfocused() {
		use super::{CURSOR_BLINK_INTERVAL, CursorBlink};

		let start = iced::time::Instant::now();
		let mut blink = CursorBlink {
			last_activity: start,
			now: start,
			window_focused: true,
		};
		assert!(blink.visible());

		blink.advance(start + CURSOR_BLINK_INTERVAL);
		assert!(!blink.visible(), "the first idle phase hides the cursor");
		blink.advance(start + CURSOR_BLINK_INTERVAL * 2);
		assert!(blink.visible(), "the next phase restores the cursor");

		let activity = start + CURSOR_BLINK_INTERVAL * 3;
		blink.note_activity(activity);
		assert!(
			blink.visible(),
			"activity immediately restores a solid cursor"
		);
		blink.advance(activity + CURSOR_BLINK_INTERVAL - iced::time::Duration::from_millis(1));
		assert!(
			blink.visible(),
			"the cursor stays solid for a complete interval after activity"
		);

		blink.set_window_focused(false, activity + CURSOR_BLINK_INTERVAL);
		blink.advance(activity + CURSOR_BLINK_INTERVAL * 2);
		assert!(
			blink.visible(),
			"an unfocused window keeps a steady location marker"
		);
		blink.set_window_focused(true, activity + CURSOR_BLINK_INTERVAL * 2);
		assert!(blink.visible(), "refocusing restarts the solid phase");
	}

	#[test]
	fn minimap_ink_uses_per_column_token_colors() {
		use super::{MinimapPixels, MinimapWidget};
		use libaryon::core::DocLine;
		use libaryon::core::Rgb;
		use libaryon::engine::{
			EMPTY_PREVIEW_BIN, MinimapContentRevision, MinimapOverlay, MinimapSnapshot,
			PREVIEW_BIN_COLUMNS, PreviewRow, PreviewSnapshot, UiPalette,
		};
		use libaryon::svp::rust_highlight::{CATEGORY_COUNT, TokenCategory};

		let keyword = libaryon::core::TokenBin::new(TokenCategory::Keyword as u8);
		let function = libaryon::core::TokenBin::new(TokenCategory::Function as u8);
		// Row 0: left half keywords, right half functions. Row 1: empty.
		let mut bins = vec![keyword; PREVIEW_BIN_COLUMNS];
		for bin in bins.iter_mut().skip(PREVIEW_BIN_COLUMNS / 2) {
			*bin = function;
		}
		let rows = vec![
			PreviewRow {
				logical_width: 8,
				bins: bins.into_boxed_slice(),
			},
			PreviewRow {
				logical_width: 0,
				bins: vec![EMPTY_PREVIEW_BIN; PREVIEW_BIN_COLUMNS].into_boxed_slice(),
			},
		];
		let snapshot = MinimapSnapshot::Preview(PreviewSnapshot::new(
			MinimapOverlay::new(DocLine::ZERO, 2, DocLine::ZERO),
			MinimapContentRevision::ZERO,
			8,
			rows,
		));
		let mut theme_colors = [None; CATEGORY_COUNT];
		theme_colors[TokenCategory::Keyword as usize] = Some(Rgb::new(255, 0, 0));
		theme_colors[TokenCategory::Function as usize] = Some(Rgb::new(0, 255, 0));
		let widget = MinimapWidget {
			pane_id: libaryon::core::PaneId::new(1),
			snapshot: &snapshot,
			theme_colors,
			palette: UiPalette::default(),
		};

		let base = widget.palette.minimap_surface;
		let mut image = MinimapPixels::new(64, 64, base);
		let content_height = widget.content_height(64);
		widget.render_ink(&mut image, 64, content_height);

		let pixel = |x: u32, y: u32| {
			let idx = ((y * 64 + x) * 4) as usize;
			(image.rgba[idx], image.rgba[idx + 1], image.rgba[idx + 2])
		};
		// Row 0 spans the top band: left ink leans red, right ink leans green.
		let (lr, lg, _) = pixel(8, 1);
		let (rr, rg, _) = pixel(56, 1);
		assert!(lr > lg, "left half should carry the keyword color");
		assert!(rg > rr, "right half should carry the function color");
		// The empty row leaves the surface untouched.
		let empty_y = widget.sparse_line_px() + 1;
		assert_eq!(pixel(8, empty_y), (base.r, base.g, base.b));
	}

	#[test]
	fn minimap_dense_ink_preserves_short_line_widths() {
		use super::{MinimapPixels, MinimapWidget};
		use libaryon::core::{DocLine, Rgb};
		use libaryon::engine::{
			MinimapContentRevision, MinimapOverlay, MinimapSnapshot, PREVIEW_BIN_COLUMNS,
			PreviewRow, PreviewSnapshot, UiPalette,
		};
		use libaryon::svp::rust_highlight::{CATEGORY_COUNT, TokenCategory};

		let keyword = libaryon::core::TokenBin::new(TokenCategory::Keyword as u8);
		let rows = (0..400)
			.map(|_| PreviewRow {
				logical_width: 8,
				bins: vec![keyword; PREVIEW_BIN_COLUMNS].into_boxed_slice(),
			})
			.collect();
		let snapshot = MinimapSnapshot::Preview(PreviewSnapshot::new(
			MinimapOverlay::new(DocLine::ZERO, 20, DocLine::ZERO),
			MinimapContentRevision::ZERO,
			32,
			rows,
		));
		let mut theme_colors = [None; CATEGORY_COUNT];
		theme_colors[TokenCategory::Keyword as usize] = Some(Rgb::new(255, 0, 0));
		let widget = MinimapWidget {
			pane_id: libaryon::core::PaneId::new(1),
			snapshot: &snapshot,
			theme_colors,
			palette: UiPalette::default(),
		};

		let base = widget.palette.minimap_surface;
		let mut image = MinimapPixels::new(64, 64, base);
		widget.render_ink(&mut image, 64, widget.content_height(64));
		let pixel = |x: u32, y: u32| {
			let idx = ((y * 64 + x) * 4) as usize;
			(image.rgba[idx], image.rgba[idx + 1], image.rgba[idx + 2])
		};

		assert_ne!(pixel(8, 32), (base.r, base.g, base.b));
		assert_eq!(
			pixel(32, 32),
			(base.r, base.g, base.b),
			"quarter-width rows must not become full-width rainbow bands"
		);
	}

	#[test]
	fn minimap_realistic_dense_raster_reuses_its_handle() {
		use super::{MinimapInkCache, MinimapWidget};
		use libaryon::core::{DocLine, Rgb};
		use libaryon::engine::{
			MinimapContentRevision, MinimapOverlay, MinimapSnapshot, PREVIEW_BIN_COLUMNS,
			PreviewRow, PreviewSnapshot, UiPalette,
		};
		use libaryon::svp::rust_highlight::{CATEGORY_COUNT, TokenCategory};

		let keyword = libaryon::core::TokenBin::new(TokenCategory::Keyword as u8);
		let rows = (0..5_900)
			.map(|_| PreviewRow {
				logical_width: 80,
				bins: vec![keyword; PREVIEW_BIN_COLUMNS].into_boxed_slice(),
			})
			.collect();
		let snapshot = MinimapSnapshot::Preview(PreviewSnapshot::new(
			MinimapOverlay::new(DocLine::ZERO, 40, DocLine::ZERO),
			MinimapContentRevision::ZERO,
			120,
			rows,
		));
		let mut theme_colors = [None; CATEGORY_COUNT];
		theme_colors[TokenCategory::Keyword as usize] = Some(Rgb::new(255, 0, 0));
		let widget = MinimapWidget {
			pane_id: libaryon::core::PaneId::new(1),
			snapshot: &snapshot,
			theme_colors,
			palette: UiPalette::default(),
		};
		let cache = MinimapInkCache::default();

		let first = widget.ink_handle(&cache, 160, 4_000);
		let second = widget.ink_handle(&cache, 160, 4_000);
		assert_eq!(first.id(), second.id());
	}

	#[test]
	fn cached_content_converges_via_engine_wake_alone() {
		let mut editor = CodeEditor::new("");
		// Simulate the GUI: typing forwards input + requests content; the wake
		// subscription then delivers EngineReady, which polls.
		send_keys(&mut editor, "i".chars());
		send_keys(&mut editor, "select 1 as x".chars());
		let deadline = std::time::Instant::now() + Duration::from_secs(10);
		while std::time::Instant::now() < deadline {
			let _ = editor.update(EditorMsg::EngineReady);
			if editor.cached_content().contains("select 1 as x") {
				break;
			}
			thread::sleep(Duration::from_millis(10));
		}
		assert!(
			editor.cached_content().contains("select 1 as x"),
			"cached_content: {:?}",
			editor.cached_content()
		);
	}

	#[test]
	fn execution_snapshot_crosses_edits_still_waiting_on_the_display_cache() {
		let original = "select 1 as x";
		let expected = "select 1 as x union all select 2";
		let mut editor = CodeEditor::new(original);
		wait_for_content(&mut editor, original);

		// Each inserted character asks for an eventually-consistent display
		// snapshot. Request Run immediately, before pumping any of those
		// replies, to reproduce edit-then-Ctrl-Enter.
		send_keys(&mut editor, "A union all select 2".chars());
		let request = editor
			.request_execution_snapshot()
			.expect("execution snapshot request");
		let deadline = Instant::now() + Duration::from_secs(10);
		let snapshot = loop {
			editor.poll();
			if let Some(snapshot) = editor.take_execution_snapshot(request) {
				break snapshot;
			}
			assert!(
				Instant::now() < deadline,
				"execution snapshot did not complete"
			);
			thread::sleep(Duration::from_millis(5));
		};

		assert_eq!(snapshot.buffer_id, editor.active_buffer_id().unwrap());
		assert_eq!(snapshot.text, expected);
	}

	#[test]
	fn document_text_replies_survive_a_stalled_poll_in_request_order() {
		let original = "select 1";
		let mut editor = CodeEditor::new(original);
		wait_for_content(&mut editor, original);

		// Edits, cache queries and execution barriers queue while nothing
		// polls, so the engine renders many frames no one reads. Every reply
		// must still arrive and pair with its own request.
		let first = editor.request_execution_snapshot().expect("first request");
		send_keys(&mut editor, "A, 2".chars());
		let second = editor.request_execution_snapshot().expect("second request");
		send_keys(&mut editor, ", 3".chars());
		let third = editor.request_execution_snapshot().expect("third request");
		thread::sleep(Duration::from_millis(500));

		let deadline = Instant::now() + Duration::from_secs(10);
		let mut snapshots = [None, None, None];
		while snapshots.iter().any(Option::is_none) {
			editor.poll();
			for (slot, request) in snapshots.iter_mut().zip([first, second, third]) {
				if slot.is_none() {
					*slot = editor.take_execution_snapshot(request);
				}
			}
			assert!(
				Instant::now() < deadline,
				"every execution snapshot completes"
			);
			thread::sleep(Duration::from_millis(5));
		}
		let texts = snapshots.map(|snapshot| snapshot.expect("snapshot").text);
		assert_eq!(texts, ["select 1", "select 1, 2", "select 1, 2, 3"]);
	}

	#[test]
	fn cached_content_tracks_typing_in_new_independent_pane() {
		let mut editor = CodeEditor::new("");
		let pump = |editor: &mut CodeEditor| {
			let deadline = std::time::Instant::now() + Duration::from_millis(500);
			while std::time::Instant::now() < deadline {
				let _ = editor.update(EditorMsg::EngineReady);
				thread::sleep(Duration::from_millis(5));
			}
		};
		// Open an independent vertical pane, then type into it.
		send_keys(&mut editor, ":pv".chars());
		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Enter,
			modifiers: Modifiers::NONE,
		}));
		pump(&mut editor);
		send_keys(&mut editor, "i".chars());
		send_keys(&mut editor, "select 1 as x".chars());
		let deadline = std::time::Instant::now() + Duration::from_secs(10);
		while std::time::Instant::now() < deadline {
			let _ = editor.update(EditorMsg::EngineReady);
			if editor.cached_content().contains("select 1 as x") {
				break;
			}
			thread::sleep(Duration::from_millis(10));
		}
		assert!(
			editor.cached_content().contains("select 1 as x"),
			"cached_content after :pv: {:?}",
			editor.cached_content()
		);
		assert_eq!(
			editor.selected_or_current_line().as_deref(),
			Some("select 1 as x")
		);
	}

	#[test]
	fn cached_content_stays_attributed_when_focus_changes_between_languages() {
		let sql = "select 1 as x, 2 as y";
		let mut editor = CodeEditor::new(sql);
		wait_for_content(&mut editor, sql);
		let sql_pane = editor.viewport.as_ref().unwrap().focused_pane_id;
		let sql_buffer = editor.active_buffer_id().expect("SQL buffer");

		send_keys(&mut editor, ":pv rune".chars());
		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Enter,
			modifiers: Modifiers::NONE,
		}));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.active_language_id().map(LanguageId::as_str) != Some("rune")
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let rune_pane = editor.viewport.as_ref().unwrap().focused_pane_id;
		let rune_buffer = editor.active_buffer_id().expect("Rune buffer");
		assert_ne!(sql_buffer, rune_buffer);

		send_keys(&mut editor, "i40 + 2".chars());
		wait_for_content(&mut editor, "40 + 2");

		// Reproduce the GUI race: focus changes and its viewport is consumed,
		// but no new document-text query has completed yet. Language and text
		// must still come from the same SQL buffer.
		editor.send(EditorCommand::FocusPane(sql_pane));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.active_buffer_id() != Some(sql_buffer) && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(
			editor.active_language_id().map(LanguageId::as_str),
			Some("sql")
		);
		assert_eq!(editor.cached_content(), sql);

		editor.send(EditorCommand::FocusPane(rune_pane));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.active_buffer_id() != Some(rune_buffer) && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(
			editor.active_language_id().map(LanguageId::as_str),
			Some("rune")
		);
		assert_eq!(editor.cached_content(), "40 + 2");
	}

	#[test]
	fn text_pane_title_tracks_the_active_language() {
		let mut editor = CodeEditor::new("# Markdown\n");
		wait_for_content(&mut editor, "# Markdown\n");
		editor.send(EditorCommand::SetLanguage(Some("markdown".to_owned())));
		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport
				.panes
				.iter()
				.find(|pane| pane.pane_id == viewport.focused_pane_id)
				.is_none_or(|pane| pane.language_label != "Markdown")
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}

		let viewport = editor.viewport.as_ref().expect("viewport");
		let pane = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id == viewport.focused_pane_id)
			.expect("focused pane");
		assert_eq!(pane_title(pane), "Markdown");
		assert_eq!(
			editor.active_language_id().map(LanguageId::as_str),
			Some("markdown")
		);
	}

	#[test]
	fn projected_tabs_keep_compact_labels_and_distinct_active_style() {
		use super::{tab_button_style, tab_label};
		use iced::widget::button;
		use libaryon::core::{BufferId, ViewId};
		use libaryon::uast::projection::DocTabSummary;

		let clean = DocTabSummary {
			source_path: None,
			buffer_id: BufferId::new(1),
			document_id: None,
			view_id: ViewId::new(1),
			title: "query.sql".to_owned(),
			is_dirty: false,
			snapshot: None,
		};
		let dirty = DocTabSummary {
			source_path: None,
			is_dirty: true,
			..clean.clone()
		};
		let unnamed = DocTabSummary {
			source_path: None,
			title: "_".to_owned(),
			..clean.clone()
		};
		assert_eq!(tab_label(&clean), "query.sql");
		assert_eq!(tab_label(&dirty), "query.sql +");
		assert_eq!(tab_label(&unnamed), "_");

		let palette = libaryon::engine::UiPalette::default();
		let active = tab_button_style(true, true, palette, button::Status::Active);
		let inactive = tab_button_style(false, true, palette, button::Status::Active);
		assert_eq!(active.text_color, super::color(palette.tab_accent));
		assert_eq!(
			active.background,
			Some(iced::Background::Color(super::color(
				palette.tab_active_surface
			)))
		);
		assert_eq!(inactive.text_color, super::color(palette.tab_text));
		assert_eq!(
			inactive.background,
			Some(iced::Background::Color(super::color(palette.tab_surface)))
		);
	}

	#[test]
	fn projected_tab_controls_activate_and_close_exact_views() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let pane_id = editor.viewport.as_ref().unwrap().focused_pane_id;
		let first_view = editor
			.viewport
			.as_ref()
			.unwrap()
			.focused_pane()
			.unwrap()
			.tabs[0]
			.view_id;

		let _ = editor.update(EditorMsg::PaneTabAction {
			pane_id,
			action: PaneTabAction::NewTab,
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| pane.tabs.len() != 2)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let second_view = {
			let pane = editor.viewport.as_ref().unwrap().focused_pane().unwrap();
			assert_eq!(pane.active_doctab_index, 1);
			pane.tabs[1].view_id
		};

		let _ = editor.update(EditorMsg::ActivateDocTab {
			pane_id,
			view_id: first_view,
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| pane.tabs[pane.active_doctab_index].view_id != first_view)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let pane = editor.viewport.as_ref().unwrap().focused_pane().unwrap();
		assert_eq!(pane.tabs[pane.active_doctab_index].view_id, first_view);

		let _ = editor.update(EditorMsg::CloseDocTab {
			pane_id,
			view_id: second_view,
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| pane.tabs.len() != 1)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let pane = editor.viewport.as_ref().unwrap().focused_pane().unwrap();
		assert_eq!(pane.tabs.len(), 1);
		assert_eq!(pane.tabs[0].view_id, first_view);
	}

	#[test]
	fn markdown_fence_fragments_resolve_engine_categories_through_its_palette() {
		use libaryon::core::{DocByte, Rgb};
		use libaryon::svp::rust_highlight::{CATEGORY_COUNT, HighlightSpan, TokenCategory};

		let mut palette = [None; CATEGORY_COUNT];
		palette[TokenCategory::Keyword as usize] = Some(Rgb::new(153, 0, 255));
		let fragments = markdown_code_fragments(
			"select 1",
			100,
			&[HighlightSpan::new(
				DocByte::new(100),
				DocByte::new(106),
				TokenCategory::Keyword,
			)],
			palette,
			Rgb::new(255, 255, 255),
		);

		assert_eq!(fragments.len(), 8);
		assert_eq!(
			fragments[0].color,
			Some(iced::Color::from_rgb8(153, 0, 255))
		);
		assert_eq!(
			fragments[6].color,
			Some(iced::Color::from_rgb8(255, 255, 255))
		);
	}

	#[test]
	fn prompt_line_orders_prompt_above_status_above_mode() {
		use super::prompt_line;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let viewport = editor.viewport.as_ref().expect("viewport");

		// Normal mode, no status: nothing to show.
		assert_eq!(prompt_line(viewport, None), None);
		// A status line outranks the (absent) mode indicator.
		assert_eq!(
			prompt_line(viewport, Some("No file name")).as_deref(),
			Some("No file name")
		);

		// An active `:` prompt outranks a pending status message.
		send_keys(&mut editor, [':', 'w']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|v| prompt_line(v, Some("stale")).as_deref() != Some(":w"))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("viewport");
		assert_eq!(prompt_line(viewport, Some("stale")).as_deref(), Some(":w"));
		assert_eq!(
			prompt_cursor_byte(viewport),
			Some(2),
			"the frontend prefix shifts libaryon's command-local insertion index"
		);

		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Left,
			modifiers: Modifiers::NONE,
		}));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|viewport| viewport.input.prompt_cursor != 0)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("viewport");
		assert_eq!(prompt_cursor_byte(viewport), Some(1));
	}

	#[test]
	fn command_bar_cursor_marks_unicode_and_preserves_end_width_while_blinking() {
		let palette = UiPalette::default();
		let prompt = ":edit café.rs";
		let cursor_byte = ":edit caf".len();
		let visible = command_bar_fragments(prompt.to_owned(), Some(cursor_byte), true, palette);
		assert_eq!(
			visible
				.iter()
				.map(|fragment| fragment.text.as_str())
				.collect::<String>(),
			prompt
		);
		let cursor = visible
			.iter()
			.find(|fragment| fragment.background.is_some())
			.expect("visible prompt cursor");
		assert_eq!(cursor.text, "é");
		assert_eq!(cursor.background, Some(super::color(palette.accent)));

		let hidden = command_bar_fragments(prompt.to_owned(), Some(prompt.len()), false, palette);
		assert!(
			hidden.iter().all(|fragment| fragment.background.is_none()),
			"the hidden blink phase must not paint a cursor"
		);
		assert_eq!(
			hidden
				.iter()
				.map(|fragment| fragment.text.as_str())
				.collect::<String>(),
			format!("{prompt} "),
			"an end cursor reserves one cell in both blink phases"
		);
	}

	#[test]
	fn pane_drop_edges_make_center_a_swap_and_edges_a_split_intent() {
		use super::{PaneDropEdge, drop_edge};
		let bounds = iced::Rectangle {
			x: 100.0,
			y: 200.0,
			width: 400.0,
			height: 300.0,
		};
		assert_eq!(
			drop_edge(bounds, iced::Point::new(300.0, 350.0)),
			PaneDropEdge::Center
		);
		assert_eq!(
			drop_edge(bounds, iced::Point::new(105.0, 350.0)),
			PaneDropEdge::Left
		);
		assert_eq!(
			drop_edge(bounds, iced::Point::new(495.0, 350.0)),
			PaneDropEdge::Right
		);
		assert_eq!(
			drop_edge(bounds, iced::Point::new(300.0, 205.0)),
			PaneDropEdge::Top
		);
		assert_eq!(
			drop_edge(bounds, iced::Point::new(300.0, 495.0)),
			PaneDropEdge::Bottom
		);
	}

	fn wait_for_host_panel(editor: &mut CodeEditor) {
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|v| !v.panes.iter().any(|pane| pane.host_panel.is_some()))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
	}

	#[test]
	fn host_panels_render_as_unresolved_until_content_arrives() {
		use super::PanelContent;
		use libaryon::engine::HostPanelId;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.send(EditorCommand::OpenHostPanel {
			panel_id: HostPanelId::new(1),
			kind: "result-table".to_string(),
			title: "Results".to_string(),
			placement: HostPanelPlacement::Split {
				direction: SplitDirection::Vertical,
			},
			focus: false,
		});
		wait_for_host_panel(&mut editor);

		// A panel projected before its backing object exists is restore-like:
		// the registry adopts it and renders a placeholder rather than nothing.
		// Assert adoption explicitly — `is_unresolved` alone is true for ids
		// the registry has never seen, so it would pass vacuously.
		assert!(
			editor.panels.panels.contains_key(&HostPanelId::new(1)),
			"the registry adopts an unknown projected panel"
		);
		assert!(matches!(
			editor.panels.panels[&HostPanelId::new(1)].content,
			PanelContent::Unresolved
		));
		let viewport = editor.viewport.as_ref().expect("viewport");
		let panel = viewport
			.panes
			.iter()
			.find_map(|pane| pane.host_panel.as_ref())
			.expect("panel projected");
		assert_eq!(panel.kind, "result-table");
	}

	#[test]
	fn product_0075_results_replace_table_plot_and_message_under_one_panel() {
		use super::RESULT_PANEL;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		editor.set_query_result(polars::df!("value" => [1_i64]).expect("result table"));
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Table(_)
		));

		let first_revision = editor.panels.panels[&RESULT_PANEL].revision;
		let (_, kernel) = product_0075_test_plot();
		editor.begin_query();
		editor.set_query_plot("plot.line".to_owned(), kernel);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.panels.panels[&RESULT_PANEL].revision <= first_revision
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Plot(_)
		));
		assert!(
			editor.panels.panels[&RESULT_PANEL].revision > first_revision,
			"replacing Results refreshes its one durable host identity"
		);

		editor.begin_query();
		editor.set_query_message("done".to_owned());
		assert!(matches!(
			&editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Message(message) if message == "done"
		));
		editor.begin_query();
		editor.set_query_result(polars::df!("value" => [2_i64]).expect("replacement table"));
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Table(_)
		));
		assert_eq!(
			editor
				.viewport
				.as_ref()
				.expect("results viewport")
				.panes
				.iter()
				.filter(|pane| {
					pane.host_panel
						.as_ref()
						.is_some_and(|panel| panel.panel_id == RESULT_PANEL)
				})
				.count(),
			1,
			"table and plot results replace one panel rather than multiplying panes"
		);
		editor.shutdown();
	}

	#[test]
	fn product_0075_export_reads_visible_plot_geometry_and_keeps_stale_last_good() {
		use super::RESULT_PANEL;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		let (_, kernel) = product_0075_test_plot();
		editor.set_query_plot("same/title ☃".to_owned(), kernel);
		let pane = editor
			.viewport
			.as_ref()
			.expect("plot viewport")
			.panes
			.iter()
			.find(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|panel| panel.panel_id == RESULT_PANEL)
			})
			.expect("visible plot pane");
		let expected_width = pane.rect.width.get() as f32 * metrics::CELL_WIDTH - 8.0;
		let expected_height =
			pane.rect.height.get() as f32 * metrics::LINE_HEIGHT - PANE_HEADER_HEIGHT - 8.0;

		let exports = editor.host_plot_exports();
		assert_eq!(exports.len(), 1);
		assert_eq!(exports[0].title, "same/title ☃");
		assert_eq!(exports[0].width, expected_width);
		assert_eq!(exports[0].height, expected_height);

		editor.panels.panels.get_mut(&RESULT_PANEL).unwrap().status = PanelStatus::Stale;
		assert_eq!(
			editor.host_plot_exports().len(),
			1,
			"export describes the stale last-good plot the window still shows"
		);
		editor.set_query_message("not a plot".to_owned());
		assert!(
			editor.host_plot_exports().is_empty(),
			"visible non-plot results are excluded"
		);
		editor.shutdown();
	}

	#[test]
	fn product_0075_export_order_deduplicates_identity_not_titles() {
		use libaryon::core::PaneRect;
		use libaryon::engine::HostPanelId;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let rect = editor
			.viewport
			.as_ref()
			.expect("viewport")
			.focused_pane()
			.expect("pane")
			.rect;
		let (_, first) = product_0075_test_plot();
		let (_, second) = product_0075_test_plot();
		editor.panels.set_plot(
			HostPanelId::new(17),
			"same/title".to_owned(),
			first,
			crate::plot::theme::PlotSettingsLayer::default(),
		);
		editor.panels.set_content(
			HostPanelId::new(18),
			PanelContent::Message("not a plot".to_owned()),
		);
		editor.panels.set_plot(
			HostPanelId::new(19),
			"same/title".to_owned(),
			second,
			crate::plot::theme::PlotSettingsLayer::default(),
		);

		let exports = editor.host_plot_exports_for([
			(HostPanelId::new(17), rect),
			(HostPanelId::new(17), rect),
			(HostPanelId::new(18), rect),
			(HostPanelId::new(19), rect),
		]);
		assert_eq!(exports.len(), 2, "one visible identity yields one artifact");
		assert_eq!(
			exports
				.iter()
				.map(|(_, _, plot)| plot.title.as_str())
				.collect::<Vec<_>>(),
			["same/title", "same/title"],
			"first viewport occurrence orders export; titles neither deduplicate nor name files"
		);
		assert!(
			editor
				.host_plot_exports_for([(HostPanelId::new(17), PaneRect::default())])
				.is_empty(),
			"an undersized pane never constructs a zero-sized renderer"
		);
		editor.shutdown();
	}

	#[cfg(feature = "toron")]
	#[test]
	fn product_0075_retired_dashboard_role_closes_once_without_touching_results() {
		use super::{RESULT_PANEL, RETIRED_DASHBOARD_PANEL};

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.session_restore_error = Some("PRODUCT-0075 terminal owner refusal".to_owned());
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		editor.send(EditorCommand::OpenHostPanel {
			panel_id: RETIRED_DASHBOARD_PANEL,
			kind: "retired-dashboard".to_owned(),
			title: "Dashboard".to_owned(),
			placement: HostPanelPlacement::Split {
				direction: SplitDirection::Vertical,
			},
			focus: false,
		});

		let deadline = Instant::now() + Duration::from_secs(10);
		let mut cleanup_was_armed = false;
		while Instant::now() < deadline {
			editor.poll();
			cleanup_was_armed |= !editor.retired_dashboard_closures.is_empty();
			let dashboard_is_visible = editor.viewport.as_ref().is_some_and(|viewport| {
				viewport.panes.iter().any(|pane| {
					pane.host_panel
						.as_ref()
						.is_some_and(|panel| panel.panel_id == RETIRED_DASHBOARD_PANEL)
				})
			});
			if cleanup_was_armed && !dashboard_is_visible {
				break;
			}
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			cleanup_was_armed,
			"the migration tombstone observed panel 2 before proving its absence"
		);
		let viewport = editor.viewport.as_ref().expect("cleaned viewport");
		assert!(viewport.panes.iter().all(|pane| {
			pane.host_panel
				.as_ref()
				.is_none_or(|panel| panel.panel_id != RETIRED_DASHBOARD_PANEL)
		}));
		assert!(
			viewport.panes.iter().any(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|panel| panel.panel_id == RESULT_PANEL)
			}),
			"retiring panel 2 leaves the ordinary Results role untouched"
		);
		assert_eq!(
			editor.session_restore_error.as_deref(),
			Some("PRODUCT-0075 terminal owner refusal"),
			"the panel-2 tombstone follows terminal reconciliation without interpreting or replacing its refusal"
		);
		editor.shutdown();
	}

	#[cfg(feature = "toron")]
	#[test]
	fn rune_view_collection_tiles_one_forward_producer_group_without_tabs() {
		use crate::rune_relation_envelope::{LocalViewIdentity, ViewContentKind, ViewPresentation};

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let source_pane = editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.expect("source pane")
			.pane_id;
		let producer = editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.expect("source pane")
			.buffer_id;
		let views = [
			(
				LocalViewIdentity::Named("first-data".to_owned()),
				ViewPresentation {
					content_kind: ViewContentKind::Table,
					display_label: "table".to_owned(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
			(
				LocalViewIdentity::Named("overlay".to_owned()),
				ViewPresentation {
					content_kind: ViewContentKind::Plot,
					display_label: "Line + Scatter".to_owned(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
			(
				LocalViewIdentity::Named("second-data".to_owned()),
				ViewPresentation {
					content_kind: ViewContentKind::Table,
					display_label: "table".to_owned(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
			(
				LocalViewIdentity::Named("totals".to_owned()),
				ViewPresentation {
					content_kind: ViewContentKind::Plot,
					display_label: "plot.bar".to_owned(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
		];
		editor.prepare_rune_view_panels(producer, &views, 1);

		let expected = ["first-data", "overlay", "second-data", "totals"];
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport
				.panes
				.iter()
				.filter(|pane| pane.host_panel.is_some())
				.count()
				< expected.len()
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}

		let viewport = editor.viewport.as_ref().expect("view collection projected");
		assert_eq!(viewport.panes.len(), 5, "four views require four new panes");
		assert_eq!(
			viewport
				.focused_pane()
				.expect("source focus retained")
				.pane_id,
			source_pane
		);
		let view_panes = viewport
			.panes
			.iter()
			.filter(|pane| pane.host_panel.is_some())
			.collect::<Vec<_>>();
		assert_eq!(
			view_panes
				.iter()
				.filter_map(|pane| pane.host_panel.as_ref())
				.map(|panel| panel.title.as_str())
				.collect::<Vec<_>>(),
			expected
		);
		assert!(
			view_panes.iter().all(|pane| pane.tabs.len() == 1),
			"independent views must not be hidden in inferred tab stacks"
		);
		assert_eq!(
			view_panes
				.iter()
				.map(|pane| pane.rect.screen_row.get())
				.collect::<std::collections::HashSet<_>>()
				.len(),
			2,
			"four members tile as two visible rows"
		);
		assert!(view_panes[1].rect.width.get() > view_panes[0].rect.width.get());
		assert!(view_panes[3].rect.width.get() > view_panes[2].rect.width.get());
		let first_projection = view_panes
			.iter()
			.map(|pane| {
				(
					pane.pane_id,
					pane.rect,
					pane.tabs.iter().map(|tab| tab.view_id).collect::<Vec<_>>(),
					pane.active_doctab_index,
				)
			})
			.collect::<Vec<_>>();
		assert!(editor.view_group_ids.contains_key(&producer));
		assert!(editor.view_group_ids.contains_key(&producer));
		let first_panel = editor
			.rune_view_panel_id(producer, &views[0].0)
			.expect("first view panel");
		editor.fail_rune_view(first_panel);
		editor.mark_rune_view_producer_stale(producer);
		assert_eq!(
			editor
				.viewport
				.as_ref()
				.expect("completion-local projection")
				.panes
				.iter()
				.filter(|pane| pane.host_panel.is_some())
				.map(|pane| (
					pane.pane_id,
					pane.rect,
					pane.tabs.iter().map(|tab| tab.view_id).collect::<Vec<_>>(),
					pane.active_doctab_index,
				))
				.collect::<Vec<_>>(),
			first_projection,
			"failure and stale completion state emit no placement"
		);
		editor.prepare_rune_view_panels(producer, &views, 2);
		let deadline = Instant::now() + Duration::from_secs(10);
		while Instant::now() < deadline {
			editor.poll();
			let current = editor
				.viewport
				.as_ref()
				.expect("rerun projection")
				.panes
				.iter()
				.filter(|pane| pane.host_panel.is_some())
				.map(|pane| {
					(
						pane.pane_id,
						pane.rect,
						pane.tabs.iter().map(|tab| tab.view_id).collect::<Vec<_>>(),
						pane.active_doctab_index,
					)
				})
				.collect::<Vec<_>>();
			if current == first_projection {
				break;
			}
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("stable rerun");
		assert_eq!(viewport.focused_pane_id, source_pane);
		assert_eq!(
			viewport
				.panes
				.iter()
				.filter(|pane| pane.host_panel.is_some())
				.map(|pane| (
					pane.pane_id,
					pane.rect,
					pane.tabs.iter().map(|tab| tab.view_id).collect::<Vec<_>>(),
					pane.active_doctab_index,
				))
				.collect::<Vec<_>>(),
			first_projection,
			"unchanged reruns preserve identity, geometry, tabs, and activation"
		);
	}

	#[cfg(toron_local)]
	#[test]
	fn product_0070_saved_restart_preserves_product_0062_views_groups_and_colours_before_rerun() {
		const CHILD: &str = "POLARITON_PRODUCT_0062_0070_RESTART_CHILD";
		if std::env::var_os(CHILD).is_none() {
			let state_home = std::env::temp_dir().join(format!(
				"polariton-product-0062-{}-{}",
				std::process::id(),
				std::time::SystemTime::now()
					.duration_since(std::time::UNIX_EPOCH)
					.unwrap()
					.as_nanos()
			));
			let status = std::process::Command::new(std::env::current_exe().unwrap())
				.args([
					"--exact",
					"editor::tests::product_0070_saved_restart_preserves_product_0062_views_groups_and_colours_before_rerun",
					"--nocapture",
				])
				.env(CHILD, "1")
				.env("XDG_STATE_HOME", &state_home)
				.env("HOME", &state_home)
				.status()
				.expect("spawn isolated saved-session fixture");
			let _ = std::fs::remove_dir_all(&state_home);
			assert!(status.success(), "isolated restart fixture failed");
			return;
		}

		use crate::plot::core::PlotType;
		use crate::plot::spec::{
			AllocationSpaceSnapshot, ColorAssignmentSnapshot, ColorIdentity, ColorIdentitySnapshot,
			ColorLayerIdentity, ColorSpaceSnapshot, LayerIdentity,
		};
		use crate::rune_relation_envelope::{LocalViewIdentity, ViewContentKind, ViewPresentation};
		use libaryon::core::SessionStore;

		fn wait_for_saved_projection(editor: &mut CodeEditor) {
			let deadline = Instant::now() + Duration::from_secs(10);
			while editor.viewport.as_ref().is_none_or(|viewport| {
				viewport.shared_identity_census.is_none()
					|| viewport
						.focused_pane()
						.is_none_or(|pane| pane.document_id.is_none())
			}) && Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}
			assert!(
				editor
					.viewport
					.as_ref()
					.and_then(|viewport| viewport.shared_identity_census.as_ref())
					.is_some(),
				"saved projection and census arrive"
			);
		}

		let store = SessionStore::platform_default().unwrap();
		let saved = store.create().unwrap();
		let session_id = saved.snapshot().session_id();
		let mut editor = CodeEditor::open_saved_with_init(
			saved,
			PaneDividerReservation::NONE,
			None,
			iced::Size::new(900.0, 600.0),
		)
		.unwrap();
		wait_for_saved_projection(&mut editor);
		assert!(
			editor.engine.as_ref().unwrap().checkpoint().is_err(),
			"a registered application owner makes ordinary checkpoints refuse"
		);
		let producer = editor.active_buffer_id().unwrap();
		let document = editor
			.viewport
			.as_ref()
			.unwrap()
			.focused_pane()
			.unwrap()
			.document_id
			.unwrap();
		let named = LocalViewIdentity::Named("bars".into());
		let anonymous = LocalViewIdentity::Anonymous(0);
		let histogram = LocalViewIdentity::Named("histogram".into());
		let views = [
			(
				named.clone(),
				ViewPresentation {
					content_kind: ViewContentKind::Plot,
					display_label: "plot.bar".into(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
			(
				anonymous.clone(),
				ViewPresentation {
					content_kind: ViewContentKind::Plot,
					display_label: "plot.line".into(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
			(
				histogram.clone(),
				ViewPresentation {
					content_kind: ViewContentKind::Plot,
					display_label: "plot.histogram".into(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
		];
		editor.prepare_rune_view_panels(producer, &views, 1);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport
				.shared_identity_census
				.as_ref()
				.is_none_or(|census| {
					census.host_panels.len() < 3 || census.host_panel_groups.is_empty()
				})
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let named_panel = editor.rune_view_panel_id(producer, &named).unwrap();
		let anonymous_panel = editor.rune_view_panel_id(producer, &anonymous).unwrap();
		let histogram_panel = editor.rune_view_panel_id(producer, &histogram).unwrap();
		let group = editor.view_group_ids[&producer];
		let identity = ColorIdentity::from_persistence_snapshot(ColorIdentitySnapshot {
			assignments: vec![ColorAssignmentSnapshot {
				field: "product".into(),
				layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
					ordinal: 0,
					plot_type: PlotType::HorizontalBar,
				}),
				category: "Atlas".into(),
				position: 2,
			}],
			spaces: vec![ColorSpaceSnapshot {
				field: "product".into(),
				layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
					ordinal: 0,
					plot_type: PlotType::HorizontalBar,
				}),
				space: AllocationSpaceSnapshot::CategoricalPalette { len: 4 },
			}],
		})
		.unwrap();
		let grouped_identity = ColorIdentity::from_persistence_snapshot(ColorIdentitySnapshot {
			assignments: vec![ColorAssignmentSnapshot {
				field: "product".into(),
				layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
					ordinal: 0,
					plot_type: PlotType::Bar,
				}),
				category: "Atlas".into(),
				position: 2,
			}],
			spaces: vec![ColorSpaceSnapshot {
				field: "product".into(),
				layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
					ordinal: 0,
					plot_type: PlotType::Bar,
				}),
				space: AllocationSpaceSnapshot::Legacy { len: 12 },
			}],
		})
		.unwrap();
		let stacked_persistence_view = LocalViewIdentity::Named("stacked-persistence".into());
		let area_persistence_view = LocalViewIdentity::Named("area-persistence".into());
		let area_identity = ColorIdentity::from_persistence_snapshot(ColorIdentitySnapshot {
			assignments: ["Atlas", "Beacon", "Cinder"]
				.into_iter()
				.enumerate()
				.map(|(position, category)| ColorAssignmentSnapshot {
					field: "product".into(),
					layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
						ordinal: 0,
						plot_type: PlotType::StackedArea,
					}),
					category: category.into(),
					position,
				})
				.collect(),
			spaces: vec![ColorSpaceSnapshot {
				field: "product".into(),
				layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
					ordinal: 0,
					plot_type: PlotType::StackedArea,
				}),
				space: AllocationSpaceSnapshot::CategoricalPalette { len: 4 },
			}],
		})
		.unwrap();
		let colours = [
			((producer, named.clone(), 4), identity.clone()),
			(
				(producer, stacked_persistence_view.clone(), 12),
				grouped_identity,
			),
			(
				(producer, area_persistence_view.clone(), 4),
				area_identity.clone(),
			),
		]
		.into_iter()
		.collect();
		editor
			.checkpoint_session(&crate::session_persistence::RuntimeColours::new(colours))
			.unwrap();
		editor.shutdown();

		let saved = store.open_writable(session_id).unwrap();
		let mut reopened = CodeEditor::open_saved_with_init(
			saved,
			PaneDividerReservation::NONE,
			None,
			iced::Size::new(900.0, 600.0),
		)
		.unwrap();
		wait_for_saved_projection(&mut reopened);
		let reopened_buffer = reopened.active_buffer_id().unwrap();
		// BufferId is runtime-only and may coincidentally reuse the same integer;
		// the durable join below is proved by DocumentId and semantic meaning.
		assert_eq!(
			reopened
				.viewport
				.as_ref()
				.unwrap()
				.focused_pane()
				.unwrap()
				.document_id,
			Some(document)
		);
		assert_eq!(
			reopened.rune_view_panel_id(reopened_buffer, &named),
			Some(named_panel)
		);
		assert_eq!(
			reopened.rune_view_panel_id(reopened_buffer, &anonymous),
			Some(anonymous_panel)
		);
		assert_eq!(
			reopened.rune_view_panel_id(reopened_buffer, &histogram),
			Some(histogram_panel)
		);
		assert!(matches!(
			reopened.panels.panels[&anonymous_panel].content,
			PanelContent::Unresolved
		));
		assert!(matches!(
			reopened.panels.panels[&histogram_panel].content,
			PanelContent::Unresolved
		));
		let (_, plain_kernel) = product_0075_test_plot();
		reopened.set_rune_view_plot(
			anonymous_panel,
			"plot.line".to_owned(),
			plain_kernel,
			crate::plot::theme::PlotSettingsLayer::default(),
		);
		assert_eq!(
			reopened.rune_view_panel_id(reopened_buffer, &LocalViewIdentity::Anonymous(0)),
			Some(anonymous_panel),
			"PRODUCT-0075 reruns a restored plain scratch plot in its exact host panel"
		);
		assert!(reopened.rune_view_panel_is_plot(reopened_buffer, &anonymous));
		assert_eq!(reopened.view_group_ids[&reopened_buffer], group);
		let restored_colours = reopened.take_restored_colour_meanings().unwrap();
		let canonical_identity = ColorIdentity::from_persistence_snapshot(ColorIdentitySnapshot {
			assignments: vec![ColorAssignmentSnapshot {
				field: "product".into(),
				layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
					ordinal: 0,
					plot_type: PlotType::Bar,
				}),
				category: "Atlas".into(),
				position: 2,
			}],
			spaces: vec![ColorSpaceSnapshot {
				field: "product".into(),
				layer: ColorLayerIdentity::from_authored_layer(&LayerIdentity {
					ordinal: 0,
					plot_type: PlotType::Bar,
				}),
				space: AllocationSpaceSnapshot::CategoricalPalette { len: 4 },
			}],
		})
		.unwrap();
		assert_eq!(
			restored_colours
				.as_map()
				.get(&(reopened_buffer, named.clone(), 4)),
			Some(&canonical_identity),
			"resolved horizontal geometry restores the authored bar family"
		);
		let restored_grouped_identity = restored_colours
			.as_map()
			.get(&(reopened_buffer, stacked_persistence_view, 12))
			.expect("grouped Bar identity restores")
			.clone();
		assert_eq!(
			restored_colours
				.as_map()
				.get(&(reopened_buffer, area_persistence_view, 4)),
			Some(&area_identity),
			"a three-series Area restores every exact palette position through the area-closed family policy"
		);
		let frame = crate::plot::spec::StampedResult {
			data: crate::result_artifact::ResultArtifact::test_frame(
				polars::df!(
					"region" => ["East", "East"],
					"revenue" => [40.0, 60.0],
					"product" => ["Atlas", "Beacon"],
				)
				.unwrap(),
			),
			provenance: crate::plot::spec::PlotProvenance {
				source_name: "restored".into(),
				revision: Some(1),
			},
		};
		let grouped = crate::plot::spec::AuthoredPlotSpec::xy_color(
			crate::plot::composition::PlotComposition::single(PlotType::Bar),
			"region",
			"revenue",
			Some("product".into()),
		);
		let stacked = grouped.clone().with_stacked_bar();
		let percent = stacked.clone().with_percent();
		let projected = frame.data.projection().expect("fixture projection");
		let grouped_binding =
			crate::plot::spec::resolve_channels(&grouped, projected.schema().as_ref()).unwrap();
		let stacked_binding =
			crate::plot::spec::resolve_channels(&stacked, projected.schema().as_ref()).unwrap();
		let percent_binding =
			crate::plot::spec::resolve_channels(&percent, projected.schema().as_ref()).unwrap();
		let (grouped_resolved, _) =
			crate::plot::spec::resolve_domains(grouped_binding, &frame, &restored_grouped_identity)
				.unwrap();
		let (stacked_resolved, _) =
			crate::plot::spec::resolve_domains(stacked_binding, &frame, &restored_grouped_identity)
				.unwrap();
		let (percent_resolved, _) =
			crate::plot::spec::resolve_domains(percent_binding, &frame, &restored_grouped_identity)
				.unwrap();
		assert_eq!(
			grouped_resolved
				.channel(crate::plot::spec::Channel::Color)
				.unwrap()
				.colors,
			stacked_resolved
				.channel(crate::plot::spec::Channel::Color)
				.unwrap()
				.colors,
			"a grouped Bar payload restores onto stacked geometry with exact colours"
		);
		assert_eq!(
			stacked_resolved
				.channel(crate::plot::spec::Channel::Color)
				.unwrap()
				.colors,
			percent_resolved
				.channel(crate::plot::spec::Channel::Color)
				.unwrap()
				.colors,
			"the same durable Bar meaning restores onto percent scale with exact colours"
		);
		assert_eq!(
			percent_resolved.stack_normalization,
			crate::plot::spec::StackNormalization::Percent
		);
		let before_count = reopened.view_panel_ids.len();
		reopened.prepare_rune_view_panels(reopened_buffer, &views, 2);
		assert_eq!(
			reopened.rune_view_panel_id(reopened_buffer, &named),
			Some(named_panel)
		);
		assert_eq!(
			reopened.rune_view_panel_id(reopened_buffer, &histogram),
			Some(histogram_panel),
			"a histogram rerun rejoins its unresolved restored panel"
		);
		assert_eq!(
			reopened.view_panel_ids.len(),
			before_count,
			"rerun resolves in place"
		);
		let fresh = LocalViewIdentity::Named("fresh".into());
		let fresh_id = reopened.resolve_rune_view_panel(reopened_buffer, fresh);
		assert!(
			fresh_id.get() > anonymous_panel.get(),
			"allocator resumes above restored identities"
		);
		reopened.shutdown();
	}

	#[cfg(feature = "toron")]
	#[test]
	fn rune_view_groups_are_distinct_and_one_producer_does_not_retile_another() {
		use crate::rune_relation_envelope::{LocalViewIdentity, ViewContentKind, ViewPresentation};

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let first_producer = editor.active_buffer_id().expect("first producer");
		let first_views = [
			(
				LocalViewIdentity::Named("a-table".to_owned()),
				ViewPresentation {
					content_kind: ViewContentKind::Table,
					display_label: "table".to_owned(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
			(
				LocalViewIdentity::Named("a-plot".to_owned()),
				ViewPresentation {
					content_kind: ViewContentKind::Plot,
					display_label: "plot.line".to_owned(),
					authored_title: crate::plot::spec::Presence::Inherit,
				},
			),
		];
		editor.prepare_rune_view_panels(first_producer, &first_views, 1);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport
				.panes
				.iter()
				.filter(|pane| pane.host_panel.is_some())
				.count()
				< 2
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let first_panels = first_views
			.iter()
			.map(|(identity, _)| editor.rune_view_panel_id(first_producer, identity).unwrap())
			.collect::<std::collections::HashSet<_>>();
		let first_layout = editor
			.viewport
			.as_ref()
			.unwrap()
			.panes
			.iter()
			.filter_map(|pane| {
				pane.host_panel
					.as_ref()
					.filter(|panel| first_panels.contains(&panel.panel_id))
					.map(|_| (pane.pane_id, pane.rect))
			})
			.collect::<Vec<_>>();

		editor.send(EditorCommand::NewPane {
			direction: SplitDirection::Horizontal,
			language: Some("rune".to_owned()),
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		let mut second_producer = None;
		while Instant::now() < deadline {
			editor.poll();
			if let Some(candidate) = editor.active_buffer_id()
				&& candidate != first_producer
			{
				second_producer = Some(candidate);
				break;
			}
			thread::sleep(Duration::from_millis(5));
		}
		let second_producer = second_producer.expect("second producer");
		let second_views = [(
			LocalViewIdentity::Named("b-table".to_owned()),
			ViewPresentation {
				content_kind: ViewContentKind::Table,
				display_label: "table".to_owned(),
				authored_title: crate::plot::spec::Presence::Inherit,
			},
		)];
		editor.prepare_rune_view_panels(second_producer, &second_views, 1);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport
				.panes
				.iter()
				.filter(|pane| pane.host_panel.is_some())
				.count()
				< 3
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_ne!(
			editor.view_group_ids[&first_producer],
			editor.view_group_ids[&second_producer]
		);
		assert_eq!(
			editor
				.viewport
				.as_ref()
				.unwrap()
				.panes
				.iter()
				.filter_map(|pane| {
					pane.host_panel
						.as_ref()
						.filter(|panel| first_panels.contains(&panel.panel_id))
						.map(|_| (pane.pane_id, pane.rect))
				})
				.collect::<Vec<_>>(),
			first_layout,
			"establishing a sibling producer preserves the first group"
		);
	}

	#[cfg(feature = "toron")]
	#[test]
	fn product_0061_rune_semantic_panel_identity_is_append_only() {
		use crate::rune_relation_envelope::{LocalViewIdentity, ViewContentKind, ViewPresentation};

		let presentation = || ViewPresentation {
			content_kind: ViewContentKind::Plot,
			display_label: "plot.line".to_owned(),
			authored_title: crate::plot::spec::Presence::Inherit,
		};
		let survivor = LocalViewIdentity::Named("survivor".to_owned());
		let removed = LocalViewIdentity::Named("removed".to_owned());
		let anonymous = LocalViewIdentity::Anonymous(2);
		let added = LocalViewIdentity::Named("added".to_owned());
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let producer = editor.active_buffer_id().expect("producer");
		editor.prepare_rune_view_panels(
			producer,
			&[
				(survivor.clone(), presentation()),
				(removed.clone(), presentation()),
				(anonymous.clone(), presentation()),
			],
			1,
		);
		let survivor_id = editor.rune_view_panel_id(producer, &survivor).unwrap();
		let removed_id = editor.rune_view_panel_id(producer, &removed).unwrap();
		let anonymous_id = editor.rune_view_panel_id(producer, &anonymous).unwrap();
		let old_high_water = editor
			.view_panel_ids
			.values()
			.map(|panel| panel.get())
			.max()
			.unwrap();
		let group_id = editor.view_group_ids[&producer];

		editor.prepare_rune_view_panels(
			producer,
			&[
				(survivor.clone(), presentation()),
				(anonymous.clone(), presentation()),
				(added.clone(), presentation()),
			],
			2,
		);
		assert_eq!(
			editor.rune_view_panel_id(producer, &survivor),
			Some(survivor_id),
			"PRODUCT-0061 witness requires surviving semantic panels never to rebind"
		);
		assert_eq!(
			editor.rune_view_panel_id(producer, &anonymous),
			Some(anonymous_id),
			"PRODUCT-0061 witness requires surviving anonymous identity to remain exact"
		);
		assert_eq!(
			editor.rune_view_panel_id(producer, &removed),
			Some(removed_id),
			"PRODUCT-0061 witness requires removed semantic mappings to remain stale, not recycle"
		);
		assert!(
			editor.rune_view_panel_id(producer, &added).unwrap().get() > old_high_water,
			"PRODUCT-0061 witness requires new panels above the prior high-water mark"
		);
		assert_eq!(
			editor.view_group_ids[&producer], group_id,
			"PRODUCT-0061 witness requires producer group identity to remain stable"
		);
		assert!(
			editor
				.view_panel_ids
				.values()
				.all(|panel| !matches!(panel.get(), 1 | 2)),
			"PRODUCT-0061 semantic map excludes fixed results and retired dashboard roles"
		);
	}

	#[test]
	fn disposal_releases_only_after_the_projection_agrees() {
		use libaryon::engine::{HostEvent, HostPanelId};

		let panel_id = HostPanelId::new(17);
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.send(EditorCommand::OpenHostPanel {
			panel_id,
			kind: "test-panel".to_string(),
			title: "Test Panel".to_string(),
			placement: HostPanelPlacement::Split {
				direction: SplitDirection::Vertical,
			},
			focus: true,
		});
		wait_for_host_panel(&mut editor);
		assert!(editor.panels.panels.contains_key(&panel_id));

		// A disposal that outruns its projection must not release yet: the
		// pane is still on screen, and dropping backing state here would blank
		// it for a frame.
		let viewport = editor.viewport.take().expect("viewport");
		editor
			.panels
			.reconcile(&[HostEvent::PanelDisposed { panel_id }], Some(&viewport));
		assert!(
			editor.panels.panels.contains_key(&panel_id),
			"release must wait for the projection to stop referencing the panel"
		);
		editor.viewport = Some(viewport);

		// Once the projection no longer shows it, the backing state goes.
		editor.send(EditorCommand::ClosePane);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.panels.panels.contains_key(&panel_id) && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			!editor.panels.panels.contains_key(&panel_id),
			"the panel is released once no pane references it"
		);
	}

	#[test]
	fn a_rerun_during_pending_disposal_reopens_rather_than_refreshing() {
		use super::{PanelContent, RESULT_PANEL};
		use libaryon::engine::HostEvent;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.begin_query();
		wait_for_host_panel(&mut editor);

		// Reproduce the window the deferred-release rule opens: the disposal
		// event has been drained, but the projection still shows the panel, so
		// the registry still holds it.
		let viewport = editor.viewport.take().expect("viewport");
		editor.panels.reconcile(
			&[HostEvent::PanelDisposed {
				panel_id: RESULT_PANEL,
			}],
			Some(&viewport),
		);
		editor.viewport = Some(viewport);
		assert!(editor.panels.panels.contains_key(&RESULT_PANEL));
		assert!(editor.panels.pending_disposal.contains(&RESULT_PANEL));

		// A rerun here must reopen, not refresh a pane the engine has dropped.
		editor.begin_query();
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|v| !v.panes.iter().any(|pane| pane.host_panel.is_some()))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.is_some_and(|v| v.panes.iter().any(|pane| pane.host_panel.is_some())),
			"the results panel exists after a rerun during pending disposal"
		);
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Running
		));
	}

	#[test]
	fn opening_query_results_keeps_workspace_focus_in_the_source_pane() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let source_pane = editor
			.viewport
			.as_ref()
			.expect("initial viewport")
			.focused_pane_id;

		editor.begin_query();
		wait_for_host_panel(&mut editor);

		assert_eq!(
			editor
				.viewport
				.as_ref()
				.expect("result viewport")
				.focused_pane_id,
			source_pane,
			"running a query must not make the source editor stop accepting text"
		);
		let viewport = editor.viewport.as_ref().expect("result viewport");
		let source = viewport.pane(source_pane).expect("source pane");
		let results = viewport
			.panes
			.iter()
			.find(|pane| pane.host_panel.is_some())
			.expect("result pane");
		assert_eq!(
			results.rect.screen_col, source.rect.screen_col,
			"results retain the source column"
		);
		assert!(
			results.rect.screen_row > source.rect.screen_row,
			"results open below their source rather than in a right-hand split"
		);
	}

	#[test]
	fn clicking_a_host_panel_moves_workspace_focus_to_its_pane() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		let panel = editor
			.viewport
			.as_ref()
			.expect("result viewport")
			.panes
			.iter()
			.find(|pane| pane.host_panel.is_some())
			.expect("result pane");
		let panel_id = panel.pane_id;
		let point = iced::Point::new(
			(panel.rect.screen_col.get() + 1) as f32 * metrics::CELL_WIDTH,
			(panel.rect.screen_row.get() + 1) as f32 * metrics::LINE_HEIGHT,
		);
		let _ = editor.update(EditorMsg::PointerMoved(point));
		let _ = editor.update(EditorMsg::Click);

		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|viewport| viewport.focused_pane_id != panel_id)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(
			editor
				.viewport
				.as_ref()
				.expect("focused viewport")
				.focused_pane_id,
			panel_id,
			"a host-panel click must update Baryon's workspace focus"
		);
	}

	#[test]
	fn product_0150_captured_plot_pan_press_still_focuses_its_host_pane() {
		use super::RESULT_PANEL;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let source_pane = editor
			.viewport
			.as_ref()
			.expect("source viewport")
			.focused_pane_id;
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		let (_, kernel) = product_0075_test_plot();
		editor.set_query_plot("plot.line".to_owned(), kernel);
		let result_pane = editor
			.viewport
			.as_ref()
			.expect("result viewport")
			.panes
			.iter()
			.find(|pane| {
				pane.host_panel
					.as_ref()
					.is_some_and(|panel| panel.panel_id == RESULT_PANEL)
			})
			.expect("result host pane")
			.pane_id;
		assert_eq!(
			editor
				.viewport
				.as_ref()
				.expect("result viewport")
				.focused_pane_id,
			source_pane,
			"opening a result still does not steal source focus"
		);
		let stamp = match &editor.panels.panels[&RESULT_PANEL].content {
			PanelContent::Plot(plot) => plot.viewport_stamp,
			_ => panic!("expected plot result"),
		};

		let _ = editor.update(EditorMsg::HostPlot {
			panel_id: RESULT_PANEL,
			message: PlotPaneMsg::ViewportStarted(stamp.next()),
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|viewport| viewport.focused_pane_id != result_pane)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(
			editor
				.viewport
				.as_ref()
				.expect("focused viewport")
				.focused_pane_id,
			result_pane,
			"capturing the pan press must not suppress workspace focus"
		);
	}

	#[test]
	fn subscription_window_coords_convert_to_editor_local() {
		use iced::Point;
		use libaryon::engine::SplitDirection;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.resize(1200.0, 800.0);
		editor.send(EditorCommand::SplitPane(SplitDirection::Horizontal));
		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|v| {
			!v.dividers
				.iter()
				.any(|d| d.axis == SplitDirection::Horizontal)
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let divider = editor
			.viewport
			.as_ref()
			.unwrap()
			.dividers
			.iter()
			.find(|d| d.axis == SplitDirection::Horizontal)
			.expect("horizontal divider")
			.to_owned();
		// A point squarely inside the hit band, in editor-local pixels.
		let local_y = divider.visual_rect.screen_row.get() as f32 * metrics::LINE_HEIGHT
			- DIVIDER_GRAB_PROXIMITY_PX / 2.0;
		let local = Point::new(300.0, local_y);

		// Simulate the workspace chrome: the subscription reports window
		// coordinates offset from editor-local by 69px (menu bar + header).
		const CHROME: f32 = 69.0;
		let window = Point::new(local.x, local.y + CHROME);

		// The offset is learned when both sources report the same move.
		let _ = editor.update(EditorMsg::RawCursorMoved(window));
		let _ = editor.update(EditorMsg::PointerMoved(local));
		assert_eq!(editor.last_pointer, Some(local));

		// A subscription-only move (as when the cursor is over a capturing
		// table) must convert back to editor-local, not corrupt last_pointer
		// with the window value.
		editor.drag = None;
		let _ = editor.update(EditorMsg::RawCursorMoved(window));
		let lp = editor.last_pointer.expect("last pointer");
		assert!(
			(lp.y - local.y).abs() < 1.0,
			"subscription window coords convert to editor-local: got {lp:?}, want ~{local:?}"
		);
		assert!(
			editor.begin_divider_candidate(),
			"the converted point still resolves the divider"
		);
		assert_eq!(
			editor
				.divider_candidate
				.map(|candidate| candidate.divider.axis),
			Some(SplitDirection::Horizontal)
		);
		assert!(editor.drag.is_none(), "a press alone is not a resize");
	}

	#[test]
	fn horizontal_divider_grab_band_keeps_one_preceding_row_at_zero_reservation() {
		use libaryon::engine::SplitDirection;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.resize(1200.0, 800.0);
		editor.send(EditorCommand::SplitPane(SplitDirection::Horizontal));
		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|v| {
			!v.dividers
				.iter()
				.any(|d| d.axis == SplitDirection::Horizontal)
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}

		let divider = editor
			.viewport
			.as_ref()
			.unwrap()
			.dividers
			.iter()
			.find(|d| d.axis == SplitDirection::Horizontal)
			.expect("a horizontal split projects a horizontal divider")
			.to_owned();

		// The compact profile has no visual row. The engine nevertheless retains
		// one preceding row as its horizontal hit band, leaving the lower pane's
		// title bar exclusively for pane reordering.
		assert_eq!(divider.visual_rect.height.get(), 0);
		assert_eq!(divider.hit_rect.height.get(), 1);
		assert!(divider.hit_rect.screen_row.get() < divider.visual_rect.screen_row.get());
		assert_eq!(divider.hit_rect.bottom(), divider.visual_rect.bottom());

		// Only the nearest eight pixels of preceding live content are ambiguous.
		let boundary_y = divider.visual_rect.screen_row.get() as f32 * metrics::LINE_HEIGHT;
		for y in [
			boundary_y - 1.0,
			boundary_y - DIVIDER_GRAB_PROXIMITY_PX / 2.0,
		] {
			editor.last_pointer = Some(iced::Point::new(300.0, y));
			editor.divider_candidate = None;
			editor.drag = None;
			assert!(editor.begin_divider_candidate(), "y={y} must be eligible");
			assert!(editor.drag.is_none(), "eligibility is not promotion");
		}

		editor.last_pointer = Some(iced::Point::new(
			300.0,
			boundary_y - DIVIDER_GRAB_PROXIMITY_PX - 2.0,
		));
		editor.divider_candidate = None;
		assert!(
			!editor.begin_divider_candidate(),
			"live content beyond pixel proximity must remain an ordinary click"
		);

		let lower_pane = editor
			.viewport
			.as_ref()
			.unwrap()
			.panes
			.iter()
			.find(|pane| pane.pane_id == divider.after)
			.expect("lower pane");
		let header_point = iced::Point::new(
			300.0,
			lower_pane.rect.screen_row.get() as f32 * metrics::LINE_HEIGHT
				+ PANE_HEADER_HEIGHT / 2.0,
		);
		editor.last_pointer = Some(header_point);
		editor.drag = None;
		assert!(
			!editor.begin_divider_candidate(),
			"the lower pane header must not start divider resizing"
		);
		editor.begin_pane_drag();
		assert_eq!(
			editor.pane_drag.map(|drag| drag.source),
			Some(divider.after),
			"the lower pane header starts pane reordering"
		);
	}

	#[test]
	fn product_0074_default_overlap_release_places_cursor_without_resizing() {
		use libaryon::engine::SplitDirection;

		let source = (0..100)
			.map(|index| format!("line{index:03}"))
			.collect::<Vec<_>>()
			.join("\n");
		let mut editor = CodeEditor::new(&source);
		wait_for_content(&mut editor, &source);
		editor.resize(1200.0, 800.0);
		editor.send(EditorCommand::SplitPane(SplitDirection::Horizontal));
		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			!viewport
				.dividers
				.iter()
				.any(|divider| divider.axis == SplitDirection::Horizontal)
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}

		let (press, expected_pane, expected_line, expected_col, rects_before) = {
			let viewport = editor.viewport.as_ref().expect("split viewport");
			let divider = viewport
				.dividers
				.iter()
				.find(|divider| divider.axis == SplitDirection::Horizontal)
				.expect("horizontal divider");
			assert_eq!(
				divider.visual_rect.height.get(),
				0,
				"test convenience constructors match Polariton's compact profile"
			);
			let pane = viewport.pane(divider.before).expect("pane above divider");
			let boundary_y = divider.visual_rect.screen_row.get() as f32 * metrics::LINE_HEIGHT;
			let press = iced::Point::new(
				pane.rect.screen_col.get() as f32 * metrics::CELL_WIDTH
					+ pane_gutter_width(pane)
					+ metrics::CELL_WIDTH * 2.5,
				boundary_y - DIVIDER_GRAB_PROXIMITY_PX / 2.0,
			);
			let pane_top = pane.rect.screen_row.get() as f32 * metrics::LINE_HEIGHT;
			let local_row =
				((press.y - pane_top - PANE_HEADER_HEIGHT) / metrics::LINE_HEIGHT).floor() as usize;
			let visible = pane
				.visible_rows
				.get(local_row)
				.expect("the overlapped row contains live document content");
			(
				press,
				pane.pane_id,
				visible.line,
				visible.start_col.get() + 2,
				viewport
					.panes
					.iter()
					.map(|pane| (pane.pane_id, pane.rect))
					.collect::<Vec<_>>(),
			)
		};

		let _ = editor.update(EditorMsg::PointerMoved(press));
		let _ = editor.update(EditorMsg::Click);
		assert!(
			editor.divider_candidate.is_some(),
			"press in the overlap is pending rather than an immediate drag"
		);
		assert!(editor.drag.is_none(), "the legacy immediate drag is absent");
		editor.apply_pointer(iced::Point::new(
			press.x + DRAG_ACTIVATION_DEADBAND_PX / 2.0,
			press.y,
		));
		assert!(
			editor.divider_candidate.is_some(),
			"sub-deadband wobble stays pending"
		);
		assert!(editor.drag.is_none());
		let _ = editor.update(EditorMsg::Release);
		assert!(editor.divider_candidate.is_none());
		assert!(editor.drag.is_none());

		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport.focused_pane_id != expected_pane
				|| viewport.pane(expected_pane).is_none_or(|pane| {
					pane.cursor_abs_pos.line != expected_line
						|| pane.cursor_abs_pos.col.get() != expected_col
				})
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("clicked viewport");
		let cursor = viewport
			.pane(expected_pane)
			.expect("clicked pane")
			.cursor_abs_pos;
		assert_eq!(
			(cursor.line, cursor.col.get()),
			(expected_line, expected_col)
		);
		assert_eq!(
			viewport
				.panes
				.iter()
				.map(|pane| (pane.pane_id, pane.rect))
				.collect::<Vec<_>>(),
			rects_before,
			"release-resolved click must not move topology"
		);
	}

	#[test]
	fn product_0074_proximity_and_activation_deadband_are_independent() {
		use libaryon::core::{PaneCol, PaneId, PaneRect, PaneRow, ScreenCol, ScreenRow};
		use libaryon::uast::projection::PaneDividerViewport;

		let divider = PaneDividerViewport {
			before: PaneId::new(1),
			after: PaneId::new(2),
			axis: SplitDirection::Vertical,
			visual_rect: PaneRect::new(
				ScreenCol::new(20),
				ScreenRow::ZERO,
				PaneCol::ZERO,
				PaneRow::new(10),
			),
			hit_rect: PaneRect::new(
				ScreenCol::new(19),
				ScreenRow::ZERO,
				PaneCol::new(1),
				PaneRow::new(10),
			),
		};
		let six_pixels_left = iced::Point::new(20.0 * metrics::CELL_WIDTH - 6.0, 30.0);
		assert!(divider_press_is_candidate(&divider, six_pixels_left, 8.0));
		assert!(!divider_press_is_candidate(&divider, six_pixels_left, 4.0));
		assert_eq!(
			divider_candidate_at(&[], six_pixels_left, 8.0),
			None,
			"a viewport publishing no divider has no candidate anywhere"
		);
		let boundary_but_outside_hit = iced::Point::new(20.0 * metrics::CELL_WIDTH, 30.0);
		assert_eq!(
			divider_candidate_at(&[divider], boundary_but_outside_hit, 8.0),
			None,
			"pixel proximity may never widen engine-published hit authority"
		);

		let origin = iced::Point::ORIGIN;
		let six_pixels_moved = iced::Point::new(6.0, 0.0);
		assert!(!drag_activation_reached(origin, six_pixels_moved, 8.0));
		assert!(drag_activation_reached(origin, six_pixels_moved, 4.0));
		assert!(
			divider_press_is_candidate(&divider, six_pixels_left, 8.0)
				&& !drag_activation_reached(origin, six_pixels_moved, 8.0),
			"candidacy and promotion may disagree because they are independent"
		);

		let vertical_affordance = divider_candidate_rect_px(&divider, 10.0);
		assert!((vertical_affordance.width - metrics::CELL_WIDTH).abs() < 0.001);
		assert!(
			(vertical_affordance.x + vertical_affordance.width - 20.0 * metrics::CELL_WIDTH).abs()
				< 0.001,
			"the visible affordance consumes the full published column and never widens it"
		);
		let horizontal = PaneDividerViewport {
			axis: SplitDirection::Horizontal,
			visual_rect: PaneRect::new(
				ScreenCol::ZERO,
				ScreenRow::new(10),
				PaneCol::new(20),
				PaneRow::ZERO,
			),
			hit_rect: PaneRect::new(
				ScreenCol::ZERO,
				ScreenRow::new(9),
				PaneCol::new(20),
				PaneRow::new(1),
			),
			..divider
		};
		let horizontal_affordance = divider_candidate_rect_px(&horizontal, 10.0);
		assert!((horizontal_affordance.height - 10.0).abs() < 0.001);
		assert!(
			(horizontal_affordance.y + horizontal_affordance.height - 10.0 * metrics::LINE_HEIGHT)
				.abs()
				< 0.001,
			"the horizontal affordance ends at the zero-height boundary"
		);
	}

	#[test]
	fn product_0074_rendered_host_canvas_separation_is_eight_by_thirty_pixels() {
		use iced::advanced::layout::Limits;
		use iced::advanced::widget::Tree;

		fn layout(
			mut element: iced::Element<'static, EditorMsg, iced::Theme, ()>,
		) -> Vec<iced::Rectangle> {
			let mut tree = Tree::new(element.as_widget());
			let node = element.as_widget_mut().layout(
				&mut tree,
				&(),
				&Limits::new(iced::Size::ZERO, iced::Size::new(200.0, 200.0)),
			);
			product_0074_leaf_bounds(&node)
		}

		let side_by_side: iced::Element<'static, EditorMsg, iced::Theme, ()> =
			iced::widget::Row::new()
				.push(product_0074_framed_host_panel())
				.push(product_0074_framed_host_panel())
				.width(iced::Length::Fill)
				.height(iced::Length::Fill)
				.into();
		let side_leaves = layout(side_by_side);
		assert_eq!(side_leaves.len(), 4, "two headers and two plot canvases");
		let side_gap = side_leaves[3].x - (side_leaves[1].x + side_leaves[1].width);
		assert_eq!(
			side_gap, 8.0,
			"actual widget layout measures the canvas gutter"
		);

		let stacked: iced::Element<'static, EditorMsg, iced::Theme, ()> =
			iced::widget::Column::new()
				.push(product_0074_framed_host_panel())
				.push(product_0074_framed_host_panel())
				.width(iced::Length::Fill)
				.height(iced::Length::Fill)
				.into();
		let stacked_leaves = layout(stacked);
		assert_eq!(stacked_leaves.len(), 4, "two headers and two plot canvases");
		let stacked_gap = stacked_leaves[3].y - (stacked_leaves[1].y + stacked_leaves[1].height);
		assert_eq!(stacked_gap, 30.0);
		assert_eq!(
			stacked_gap - side_gap,
			PANE_HEADER_HEIGHT,
			"the sole asymmetry is one rendered pane header"
		);

		let style = host_panel_content_style(
			super::color(UiPalette::default().preview_surface),
			UiPalette::default(),
		);
		assert_eq!(style.border.width, 1.0);
		assert!(
			2.0 * style.border.width < side_gap,
			"the two-pixel painted seam lies inside the measured eight-pixel layout gutter"
		);
	}

	#[test]
	fn product_0074_zero_reservation_keeps_both_axes_grabbable_and_headers_first() {
		let mut editor = product_0074_compact_editor("one\ntwo\nthree\n");
		wait_for_content(&mut editor, "one\ntwo\nthree\n");
		editor.resize(1200.0, 800.0);
		editor.send(EditorCommand::SplitPane(SplitDirection::Vertical));
		editor.send(EditorCommand::SplitPane(SplitDirection::Horizontal));
		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			![SplitDirection::Vertical, SplitDirection::Horizontal]
				.into_iter()
				.all(|axis| viewport.dividers.iter().any(|divider| divider.axis == axis))
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}

		let vertical = *editor
			.viewport
			.as_ref()
			.expect("compact split viewport")
			.dividers
			.iter()
			.find(|divider| divider.axis == SplitDirection::Vertical)
			.expect("zero-width vertical boundary");
		assert_eq!(vertical.visual_rect.width.get(), 0);
		let boundary_x = vertical.visual_rect.screen_col.get() as f32 * metrics::CELL_WIDTH;
		let header_press = iced::Point::new(
			boundary_x - DIVIDER_GRAB_PROXIMITY_PX / 2.0,
			vertical.visual_rect.screen_row.get() as f32 * metrics::LINE_HEIGHT
				+ PANE_HEADER_HEIGHT / 2.0,
		);
		assert!(divider_press_is_candidate(
			&vertical,
			header_press,
			DIVIDER_GRAB_PROXIMITY_PX,
		));
		editor.last_pointer = Some(header_press);
		let _ = editor.update(EditorMsg::PaneDragStarted(vertical.before));
		let _ = editor.update(EditorMsg::Click);
		assert_eq!(
			editor.pane_drag.map(|drag| drag.source),
			Some(vertical.before)
		);
		assert!(editor.divider_candidate.is_none());
		assert!(
			editor.drag.is_none(),
			"pane header ownership wins the press"
		);
		let _ = editor.update(EditorMsg::Release);

		fn boundary(
			viewport: &libaryon::uast::Viewport,
			before: libaryon::core::PaneId,
			after: libaryon::core::PaneId,
			axis: SplitDirection,
		) -> u32 {
			let divider = viewport
				.dividers
				.iter()
				.find(|divider| {
					divider.before == before && divider.after == after && divider.axis == axis
				})
				.expect("same logical divider survives resize");
			match axis {
				SplitDirection::Vertical => divider.visual_rect.screen_col.get(),
				SplitDirection::Horizontal => divider.visual_rect.screen_row.get(),
			}
		}

		for axis in [SplitDirection::Vertical, SplitDirection::Horizontal] {
			let divider = *editor
				.viewport
				.as_ref()
				.unwrap()
				.dividers
				.iter()
				.find(|divider| divider.axis == axis)
				.expect("axis boundary");
			let before_boundary = boundary(
				editor.viewport.as_ref().unwrap(),
				divider.before,
				divider.after,
				axis,
			);
			let press = match axis {
				SplitDirection::Vertical => iced::Point::new(
					before_boundary as f32 * metrics::CELL_WIDTH - DIVIDER_GRAB_PROXIMITY_PX / 2.0,
					(divider.visual_rect.screen_row.get() + divider.visual_rect.height.get() / 2)
						as f32
						* metrics::LINE_HEIGHT,
				),
				SplitDirection::Horizontal => iced::Point::new(
					(divider.visual_rect.screen_col.get() + divider.visual_rect.width.get() / 2)
						as f32
						* metrics::CELL_WIDTH,
					before_boundary as f32 * metrics::LINE_HEIGHT - DIVIDER_GRAB_PROXIMITY_PX / 2.0,
				),
			};
			editor.last_pointer = Some(press);
			assert!(editor.begin_divider_candidate());
			let moved = match axis {
				SplitDirection::Vertical => {
					iced::Point::new(press.x + 2.0 * metrics::CELL_WIDTH, press.y)
				}
				SplitDirection::Horizontal => {
					iced::Point::new(press.x, press.y + 2.0 * metrics::LINE_HEIGHT)
				}
			};
			editor.apply_pointer(moved);
			assert_eq!(editor.drag.map(|drag| drag.axis), Some(axis));
			let deadline = Instant::now() + Duration::from_secs(5);
			while boundary(
				editor.viewport.as_ref().unwrap(),
				divider.before,
				divider.after,
				axis,
			) == before_boundary
				&& Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}
			assert_ne!(
				boundary(
					editor.viewport.as_ref().unwrap(),
					divider.before,
					divider.after,
					axis,
				),
				before_boundary,
				"zero-reservation {axis:?} boundary moves on its own axis"
			);
			let _ = editor.update(EditorMsg::Release);
		}
	}

	#[test]
	fn product_0111_configured_reservation_couples_panes_visuals_and_hits() {
		let reservation = PaneDividerReservation::new(4, 1);
		let mut editor = product_0111_editor(reservation, "one\ntwo\nthree\n");
		wait_for_content(&mut editor, "one\ntwo\nthree\n");
		editor.resize(1200.0, 800.0);
		editor.send(EditorCommand::SplitPane(SplitDirection::Vertical));
		editor.send(EditorCommand::SplitPane(SplitDirection::Horizontal));
		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			![SplitDirection::Vertical, SplitDirection::Horizontal]
				.into_iter()
				.all(|axis| viewport.dividers.iter().any(|divider| divider.axis == axis))
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("configured split viewport");

		let vertical = viewport
			.dividers
			.iter()
			.find(|divider| divider.axis == SplitDirection::Vertical)
			.expect("vertical divider");
		let vertical_before = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id == vertical.before)
			.expect("vertical preceding pane");
		let vertical_after = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id == vertical.after)
			.expect("vertical following pane");
		assert_eq!(vertical.visual_rect.width.get(), 4);
		assert_eq!(vertical.hit_rect, vertical.visual_rect);
		assert_eq!(
			vertical_after.rect.screen_col.get() - vertical_before.rect.right().get(),
			4,
			"one configured reservation separates panes, visual divider, and vertical hit"
		);

		let horizontal = viewport
			.dividers
			.iter()
			.find(|divider| divider.axis == SplitDirection::Horizontal)
			.expect("horizontal divider");
		let horizontal_before = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id == horizontal.before)
			.expect("horizontal preceding pane");
		let horizontal_after = viewport
			.panes
			.iter()
			.find(|pane| pane.pane_id == horizontal.after)
			.expect("horizontal following pane");
		assert_eq!(horizontal.visual_rect.height.get(), 1);
		assert_eq!(horizontal.hit_rect.height.get(), 2);
		assert_eq!(
			horizontal.hit_rect.screen_row.get() + 1,
			horizontal.visual_rect.screen_row.get(),
			"the pre-existing horizontal hit row precedes its visual reservation"
		);
		assert_eq!(
			horizontal_after.rect.screen_row.get() - horizontal_before.rect.bottom().get(),
			1,
			"one configured row separates the horizontal panes"
		);
	}

	#[test]
	fn product_0111_columns_and_rows_remain_independent() {
		let mut editor = product_0111_editor(PaneDividerReservation::new(7, 2), "one\ntwo\n");
		wait_for_content(&mut editor, "one\ntwo\n");
		editor.resize(1200.0, 800.0);
		editor.send(EditorCommand::SplitPane(SplitDirection::Vertical));
		editor.send(EditorCommand::SplitPane(SplitDirection::Horizontal));
		let deadline = Instant::now() + Duration::from_secs(5);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			![SplitDirection::Vertical, SplitDirection::Horizontal]
				.into_iter()
				.all(|axis| viewport.dividers.iter().any(|divider| divider.axis == axis))
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("independent-axis viewport");
		let vertical = viewport
			.dividers
			.iter()
			.find(|divider| divider.axis == SplitDirection::Vertical)
			.expect("vertical divider");
		let horizontal = viewport
			.dividers
			.iter()
			.find(|divider| divider.axis == SplitDirection::Horizontal)
			.expect("horizontal divider");
		assert_eq!(vertical.visual_rect.width.get(), 7);
		assert_eq!(vertical.hit_rect.width.get(), 7);
		assert_eq!(horizontal.visual_rect.height.get(), 2);
		assert_eq!(horizontal.hit_rect.height.get(), 3);
	}

	#[test]
	fn divider_drag_uses_engine_published_hit_rects() {
		use libaryon::engine::HostPanelId;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.send(EditorCommand::OpenHostPanel {
			panel_id: HostPanelId::new(3),
			kind: "result-table".to_string(),
			title: "Results".to_string(),
			placement: HostPanelPlacement::Split {
				direction: SplitDirection::Vertical,
			},
			focus: false,
		});
		wait_for_host_panel(&mut editor);

		let (before, after, column, row) = {
			let viewport = editor.viewport.as_ref().expect("viewport");
			let divider = viewport.dividers.first().expect("split projects a divider");
			(
				divider.before,
				divider.after,
				divider.hit_rect.screen_col.get(),
				divider.hit_rect.screen_row.get() + 1,
			)
		};
		let point = |column: u32, row: u32| {
			iced::Point::new(
				column as f32 * metrics::CELL_WIDTH,
				row as f32 * metrics::LINE_HEIGHT,
			)
		};
		editor.last_pointer = Some(iced::Point::new(
			(column as f32 + 0.5) * metrics::CELL_WIDTH,
			(row as f32 + 0.5) * metrics::LINE_HEIGHT,
		));
		assert!(
			editor.begin_divider_candidate(),
			"a press inside the published hit rect starts a candidate"
		);
		assert!(editor.drag.is_none(), "press alone cannot resize");
		let origin = editor.last_pointer.expect("candidate origin");
		editor.apply_pointer(iced::Point::new(
			origin.x + DRAG_ACTIVATION_DEADBAND_PX + metrics::CELL_WIDTH,
			origin.y,
		));
		let EditorCommand::ResizePaneBoundary {
			before: dragged_before,
			after: dragged_after,
			target,
			..
		} = editor.divider_drag_command().expect("dragging")
		else {
			panic!("divider drag must produce a boundary resize");
		};
		assert_eq!((dragged_before, dragged_after), (before, after));

		editor.last_pointer = Some(point(column - 8, row));
		let EditorCommand::ResizePaneBoundary { target: moved, .. } =
			editor.divider_drag_command().expect("still dragging")
		else {
			panic!("divider drag must produce a boundary resize");
		};
		assert!(moved < target, "moving left must lower the boundary target");
		assert_eq!(
			moved,
			(column - 8).saturating_sub(editor.drag.expect("active drag").grab_offset)
		);

		// Away from any divider, a press falls through to cursor placement.
		editor.drag = None;
		editor.divider_candidate = None;
		editor.last_pointer = Some(point(2, row));
		assert!(!editor.begin_divider_candidate());
	}

	#[test]
	fn repeated_runs_reuse_one_result_panel_and_replace_its_contents() {
		use super::{PanelContent, RESULT_PANEL};

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");

		// First run opens the panel and shows it running.
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		let panes_after_first = editor
			.viewport
			.as_ref()
			.map(|v| v.panes.len())
			.expect("viewport");
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Running
		));

		// Completion attaches the table.
		let frame = polars::df!("n" => [1i64, 2, 3]).expect("frame");
		editor.set_query_result(frame);
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Table(_)
		));

		// A second run reuses the identity: revision advances, no pane
		// explosion, and the surface returns to running.
		let first_revision = editor.result_revision;
		editor.begin_query();
		for _ in 0..40 {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(editor.result_revision > first_revision);
		assert_eq!(
			editor.viewport.as_ref().map(|v| v.panes.len()),
			Some(panes_after_first),
			"reusing the panel identity must not open another pane"
		);
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Running
		));

		// Non-row commands must complete the pane too; otherwise a notebook
		// `output=pane` CREATE/INSERT would leave it stuck on `running…`.
		editor.begin_query();
		editor.set_query_message("Rows affected: 3".to_owned());
		let PanelContent::Message(message) = &editor.panels.panels[&RESULT_PANEL].content else {
			panic!("a completed non-row query replaces the running panel state");
		};
		assert_eq!(message, "Rows affected: 3");
	}

	#[cfg(feature = "toron")]
	#[test]
	fn product_0023_completed_table_artifacts_replace_and_stale_as_atomic_pairs() {
		use libaryon::engine::HostPanelId;
		use libaryon::uast::projection::MarkdownCellIdentity;

		let alternate_skin = TableSkin {
			body_background: TableRgba::opaque(9, 8, 7),
			..TableSkin::DEFAULT
		};
		let first = polars::df!("n" => [1_i64]).expect("first frame");
		let second = polars::df!("n" => [2_i64, 3]).expect("second frame");
		let assert_pair = |content: &PanelContent, first_value, height, skin, types| {
			let PanelContent::Table(artifact) = content else {
				panic!("completed table content must retain one table artifact")
			};
			assert_eq!(artifact.frame.height(), height);
			assert_eq!(
				artifact
					.frame
					.column("n")
					.expect("n column")
					.i64()
					.expect("i64 column")
					.get(0),
				Some(first_value)
			);
			assert_eq!(artifact.skin, skin);
			assert_eq!(artifact.authored_show_column_types, types);
		};

		let mut editor = CodeEditor::new("select 1;");
		editor.set_query_result_with_skin(first.clone(), TableSkin::DEFAULT);
		assert_pair(
			&editor.panels.panels[&super::RESULT_PANEL].content,
			1,
			1,
			TableSkin::DEFAULT,
			crate::plot::spec::Override::Inherit,
		);
		editor.set_query_result_with_skin(second.clone(), alternate_skin);
		assert_pair(
			&editor.panels.panels[&super::RESULT_PANEL].content,
			2,
			2,
			alternate_skin,
			crate::plot::spec::Override::Inherit,
		);
		editor.panels.fail_or_stale(super::RESULT_PANEL);
		assert_pair(
			&editor.panels.panels[&super::RESULT_PANEL].content,
			2,
			2,
			alternate_skin,
			crate::plot::spec::Override::Inherit,
		);
		assert_eq!(
			editor.panels.panels[&super::RESULT_PANEL].status,
			PanelStatus::Stale
		);

		let rune_panel = HostPanelId::new(99);
		editor.set_rune_view_table_with_skin(rune_panel, first.clone(), TableSkin::DEFAULT);
		editor.set_rune_view_table_with_presentation(
			rune_panel,
			second.clone(),
			alternate_skin,
			crate::plot::spec::Override::Set(true),
		);
		editor.panels.fail_or_stale(rune_panel);
		assert_pair(
			&editor.panels.panels[&rune_panel].content,
			2,
			2,
			alternate_skin,
			crate::plot::spec::Override::Set(true),
		);
		assert_eq!(editor.panels.panels[&rune_panel].status, PanelStatus::Stale);

		let identity = MarkdownCellIdentity::Explicit {
			id: "table-skin".to_owned(),
		};
		editor.set_markdown_cell_table_with_skin(identity.clone(), first, TableSkin::DEFAULT);
		editor.set_markdown_cell_table_with_skin(identity.clone(), second, alternate_skin);
		let Some(super::NotebookCellOutput::Table(artifact)) =
			editor.notebook_outputs.get(&identity)
		else {
			panic!("markdown completion must retain one table artifact")
		};
		assert_eq!(artifact.frame.height(), 2);
		assert_eq!(artifact.skin, alternate_skin);
		assert_eq!(
			artifact.authored_show_column_types,
			crate::plot::spec::Override::Inherit
		);
	}

	#[cfg(feature = "toron")]
	#[test]
	fn product_0052_completed_tables_preserve_the_live_application_authority() {
		use libaryon::engine::HostPanelId;
		use libaryon::uast::projection::MarkdownCellIdentity;

		let frame = polars::df!("value" => [1_i64]).expect("table frame");
		let mut editor = CodeEditor::new("select 1;");
		editor.set_query_result(frame.clone());
		let PanelContent::Table(query) = &editor.panels.panels[&super::RESULT_PANEL].content else {
			panic!("SQL result must complete as a table");
		};
		assert!(!query.resolve_show_column_types(false));
		assert!(query.resolve_show_column_types(true));

		let markdown_identity = MarkdownCellIdentity::Explicit {
			id: "types".to_owned(),
		};
		editor.set_markdown_cell_table(markdown_identity.clone(), frame.clone());
		let Some(super::NotebookCellOutput::Table(markdown)) =
			editor.notebook_outputs.get(&markdown_identity)
		else {
			panic!("Markdown result must complete as a table");
		};
		assert!(!markdown.resolve_show_column_types(false));
		assert!(markdown.resolve_show_column_types(true));

		let inherited_panel = HostPanelId::new(150);
		editor.set_rune_view_table_with_presentation(
			inherited_panel,
			frame.clone(),
			TableSkin::DEFAULT,
			crate::plot::spec::Override::Inherit,
		);
		let PanelContent::Table(inherited) = &editor.panels.panels[&inherited_panel].content else {
			panic!("bare Rune sink must complete as a table");
		};
		assert!(!inherited.resolve_show_column_types(false));
		assert!(inherited.resolve_show_column_types(true));

		let authored_panel = HostPanelId::new(151);
		editor.set_rune_view_table_with_presentation(
			authored_panel,
			frame,
			TableSkin::DEFAULT,
			crate::plot::spec::Override::Set(true),
		);
		let PanelContent::Table(authored) = &editor.panels.panels[&authored_panel].content else {
			panic!("authored Rune sink must complete as a table");
		};
		assert!(authored.resolve_show_column_types(false));
		assert!(authored.resolve_show_column_types(true));

		let synthetic_hidden = super::TableArtifact::with_authored_column_types(
			polars::df!("value" => [1_i64]).expect("synthetic frame"),
			TableSkin::DEFAULT,
			crate::plot::spec::Override::Set(false),
		);
		assert!(!synthetic_hidden.resolve_show_column_types(true));
	}

	#[test]
	fn product_0023_skin_only_replacement_does_not_mutate_host_panel_layout() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		let frame = polars::df!("n" => [1_i64]).expect("frame");
		editor.set_query_result_with_skin(frame.clone(), TableSkin::DEFAULT);

		let panel_snapshot = |editor: &CodeEditor| {
			let viewport = editor.viewport.as_ref().expect("viewport");
			let pane = viewport
				.panes
				.iter()
				.find(|pane| {
					pane.host_panel
						.as_ref()
						.is_some_and(|panel| panel.panel_id == super::RESULT_PANEL)
				})
				.expect("result panel");
			(
				viewport.focused_pane_id,
				pane.pane_id,
				pane.rect,
				pane.host_panel.clone(),
				pane.tabs.clone(),
				pane.active_doctab_index,
			)
		};
		let before = panel_snapshot(&editor);
		let alternate_skin = TableSkin {
			body_background: TableRgba::opaque(9, 8, 7),
			..TableSkin::DEFAULT
		};
		editor.set_query_result_with_skin(frame, alternate_skin);
		let after = panel_snapshot(&editor);
		assert_eq!(before, after);
	}

	#[test]
	fn running_again_after_closing_the_result_pane_recreates_it() {
		use super::{PanelContent, RESULT_PANEL};

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		editor.set_query_result(polars::df!("n" => [1i64]).expect("frame"));

		// Close the results pane specifically — `ClosePane` acts on the focused
		// pane, and opening a panel does not steal focus, so focus it first or
		// this closes the editor instead and proves nothing.
		let panel_pane = editor
			.viewport
			.as_ref()
			.and_then(|v| {
				v.panes
					.iter()
					.find(|pane| pane.host_panel.is_some())
					.map(|pane| pane.pane_id)
			})
			.expect("panel pane");
		editor.send(EditorCommand::FocusPane(panel_pane));
		editor.send(EditorCommand::ClosePane);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|v| v.panes.iter().any(|pane| pane.host_panel.is_some()))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.is_some_and(|v| !v.panes.iter().any(|pane| pane.host_panel.is_some())),
			"the results pane is actually closed"
		);

		// Disposal is deferred until a projection agrees, so a rerun issued
		// before reconciliation may still see the panel in the registry — the
		// case where a naive "refresh if known" would address a pane the engine
		// has already dropped.
		editor.begin_query();

		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|v| !v.panes.iter().any(|pane| pane.host_panel.is_some()))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.is_some_and(|v| v.panes.iter().any(|pane| pane.host_panel.is_some())),
			"a rerun after closing the pane must recreate it"
		);
		assert!(matches!(
			editor.panels.panels[&RESULT_PANEL].content,
			PanelContent::Running
		));
	}

	#[test]
	fn declined_keys_scroll_the_focused_result_table() {
		use super::{PanelContent, RESULT_PANEL};
		use crate::gui::table::TableScroll;
		use libaryon::engine::HostEvent;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.begin_query();
		wait_for_host_panel(&mut editor);
		editor.set_query_result(polars::df!("n" => [1i64, 2, 3]).expect("frame"));

		let key = |code| HostEvent::UnhandledInput {
			panel_id: RESULT_PANEL,
			input: InputEvent::Key {
				code,
				modifiers: Modifiers::NONE,
			},
		};
		// Baryon has already decided these are not workspace commands; what
		// they mean inside the panel is Polariton's business.
		for (code, expected) in [
			(KeyCode::Char('j'), TableScroll::LineDown),
			(KeyCode::Char('k'), TableScroll::LineUp),
			(KeyCode::Down, TableScroll::LineDown),
			(KeyCode::PageDown, TableScroll::PageDown),
			(KeyCode::Home, TableScroll::Top),
			(KeyCode::End, TableScroll::Bottom),
		] {
			editor.panels.reconcile(&[key(code)], None);
			let (_, action) = editor.panels.panels[&RESULT_PANEL]
				.scroll
				.expect("a declined key produces a scroll action");
			assert_eq!(action, expected, "{code:?} scrolls the table");
		}

		// Each key applies once: the sequence advances so the widget cannot
		// re-apply a stale request every frame.
		let (first, _) = editor.panels.panels[&RESULT_PANEL].scroll.expect("scroll");
		editor.panels.reconcile(&[key(KeyCode::Char('j'))], None);
		let (second, _) = editor.panels.panels[&RESULT_PANEL].scroll.expect("scroll");
		assert!(second > first, "each declined key gets a fresh sequence");

		// Keys the table has no meaning for are ignored rather than guessed at.
		editor.panels.reconcile(&[key(KeyCode::Char('z'))], None);
		let (third, _) = editor.panels.panels[&RESULT_PANEL].scroll.expect("scroll");
		assert_eq!(third, second, "an unmapped key leaves the panel untouched");

		// A panel with no table ignores input entirely.
		editor
			.panels
			.set_content(RESULT_PANEL, PanelContent::Running);
		editor.panels.reconcile(&[key(KeyCode::Char('j'))], None);
		let (fourth, _) = editor.panels.panels[&RESULT_PANEL].scroll.expect("scroll");
		assert_eq!(fourth, third, "input is inert while the panel has no table");
	}

	#[test]
	fn a_capturing_widget_would_hide_workspace_keys_from_baryon() {
		use super::editor_input_for;
		use iced::keyboard::key::Named;
		use iced::{Event, event, keyboard};

		let colon = Event::Keyboard(keyboard::Event::KeyPressed {
			key: keyboard::Key::Character(";".into()),
			modified_key: keyboard::Key::Character(":".into()),
			physical_key: keyboard::key::Physical::Unidentified(
				keyboard::key::NativeCode::Unidentified,
			),
			location: keyboard::Location::Standard,
			modifiers: keyboard::Modifiers::SHIFT,
			text: Some(":".into()),
			repeat: false,
		});

		// Unconsumed keys reach the engine, which is how `:` opens the prompt.
		assert!(
			matches!(
				editor_input_for(&colon, event::Status::Ignored),
				Some(EditorMsg::Input(InputEvent::Key {
					code: KeyCode::Char(':'),
					modifiers: Modifiers::SHIFT,
				}))
			),
			"an ordinary unconsumed key retains its exact mapping"
		);

		// Consumed keys are dropped so app chrome (connection name, statement
		// title) does not also edit the SQL document. The same rule means a
		// host panel that captured keyboard input would swallow `:` and pane
		// navigation before Baryon saw them — so native panels must not
		// capture, and adding one that must needs a root-level arbiter rather
		// than a local change. This assertion exists to make that trade-off
		// impossible to change silently.
		assert!(
			editor_input_for(&colon, event::Status::Captured).is_none(),
			"a captured key never reaches Baryon: host panels must not capture"
		);

		let arrow = Event::Keyboard(keyboard::Event::KeyPressed {
			key: keyboard::Key::Named(Named::ArrowDown),
			modified_key: keyboard::Key::Named(Named::ArrowDown),
			physical_key: keyboard::key::Physical::Unidentified(
				keyboard::key::NativeCode::Unidentified,
			),
			location: keyboard::Location::Standard,
			modifiers: keyboard::Modifiers::empty(),
			text: None,
			repeat: false,
		});
		assert!(editor_input_for(&arrow, event::Status::Ignored).is_some());
	}

	#[test]
	fn committed_unicode_text_uses_the_modal_safe_paste_path() {
		use super::editor_input_for;
		use iced::{Event, event, keyboard};

		fn key_event(modified_key: keyboard::Key, text: Option<&str>) -> Event {
			Event::Keyboard(keyboard::Event::KeyPressed {
				key: modified_key.clone(),
				modified_key,
				physical_key: keyboard::key::Physical::Unidentified(
					keyboard::key::NativeCode::Unidentified,
				),
				location: keyboard::Location::Standard,
				modifiers: keyboard::Modifiers::empty(),
				text: text.map(Into::into),
				repeat: false,
			})
		}

		let emoji = key_event(keyboard::Key::Unidentified, Some("👩‍💻"));
		assert!(matches!(
			editor_input_for(&emoji, event::Status::Ignored),
			Some(EditorMsg::Input(InputEvent::Paste(text))) if text == "👩‍💻"
		));

		let replacement_key = key_event(keyboard::Key::Character("�".into()), Some("🚀"));
		assert!(matches!(
			editor_input_for(&replacement_key, event::Status::Ignored),
			Some(EditorMsg::Input(InputEvent::Paste(text))) if text == "🚀"
		));

		let composed = key_event(keyboard::Key::Character("👩‍💻".into()), None);
		assert!(matches!(
			editor_input_for(&composed, event::Status::Ignored),
			Some(EditorMsg::Input(InputEvent::Paste(text))) if text == "👩‍💻"
		));

		let ime_commit = Event::InputMethod(iced::advanced::input_method::Event::Commit(
			"📈🚀".to_owned(),
		));
		assert!(matches!(
			editor_input_for(&ime_commit, event::Status::Ignored),
			Some(EditorMsg::Input(InputEvent::Paste(text))) if text == "📈🚀"
		));
		assert!(
			editor_input_for(&ime_commit, event::Status::Captured).is_none(),
			"IME commits captured by application chrome must not edit the document"
		);
	}

	#[test]
	fn engine_status_messages_surface_and_clear_on_the_next_input() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");

		// `:w` on an in-memory statement is refused by the engine; the refusal
		// must reach the bridge's status line.
		send_keys(&mut editor, [':', 'w']);
		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Enter,
			modifiers: Modifiers::NONE,
		}));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.status_message() != Some("No file name") && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(editor.status_message(), Some("No file name"));

		// The next input retires the message, vim-style.
		send_keys(&mut editor, ['i']);
		assert_eq!(editor.status_message(), None);
	}

	#[test]
	fn quit_request_is_observable_once_and_stops_editor_input() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		send_keys(&mut editor, [':', 'q']);
		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Enter,
			modifiers: Modifiers::NONE,
		}));

		let deadline = Instant::now() + Duration::from_secs(10);
		while !editor.take_quit_request() && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor.quit_requested,
			"`:q` must reach the Polariton bridge"
		);
		assert!(
			editor.quit_notified,
			"the close request must be consumed once"
		);
		assert!(!editor.take_quit_request(), "quit requests are one-shot");

		// The engine has already exited, so this must be ignored locally rather
		// than attempting to send on its closed input channel.
		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Char('x'),
			modifiers: Modifiers::NONE,
		}));
	}

	#[test]
	fn process_exit_detach_never_joins_the_engine() {
		let mut editor = CodeEditor::new("select 1;");
		let commands = editor.commands.clone();
		let started = Instant::now();

		editor.detach_for_process_exit();

		assert!(
			started.elapsed() < Duration::from_millis(100),
			"process-final teardown must not wait for engine workers"
		);
		assert!(
			editor.engine.is_none(),
			"the ordinary Drop path must have no engine left to join"
		);

		// This test process continues after the GUI-style detach, unlike the
		// real application process. Retire its engine asynchronously so it does
		// not leave a live worker behind for the rest of the suite.
		let _ = commands.send(EditorCommand::Quit);
	}

	#[test]
	fn empty_document_still_renders_a_cursor_block() {
		use super::project_lines;

		let mut editor = CodeEditor::new("");
		wait_for_content(&mut editor, "");
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none()
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("viewport");
		let pane = viewport.focused_pane().expect("focused pane");
		let palette = viewport.ui_palette;
		let lines = project_lines(pane, palette.editor_text, palette.accent, true);
		assert!(
			lines
				.iter()
				.any(|line| line.fragments.iter().any(|f| f.background.is_some())),
			"an empty document must still project a cursor block"
		);
	}

	/// Replicates `view`'s projection pipeline (project + wrap) and returns the
	/// concatenated visible text per line, so tests can assert what the widget
	/// tree would actually display.
	fn rendered_lines(editor: &CodeEditor) -> Vec<String> {
		use super::{project_lines, wrap_projected_lines};
		let viewport = editor.viewport.as_ref().expect("viewport");
		let pane = viewport.focused_pane().expect("focused pane");
		let palette = viewport.ui_palette;
		wrap_projected_lines(
			project_lines(pane, palette.editor_text, palette.accent, true),
			pane,
		)
		.into_iter()
		.map(|line| {
			line.fragments
				.into_iter()
				.map(|fragment| fragment.text)
				.collect::<String>()
		})
		.collect()
	}

	#[test]
	fn viz_and_noviz_project_distinct_whitespace_without_changing_text() {
		let source = "\tlet value = 1; \t\n\u{00a0}";
		let mut editor = CodeEditor::new(source);
		wait_for_content(&mut editor, source);

		editor.send(EditorCommand::SetVisibleWhitespace(false));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.status_message() != Some("Whitespace hidden") && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(editor.status_message(), Some("Whitespace hidden"));
		let hidden = rendered_lines(&editor);
		assert!(hidden[0].starts_with("    let value = 1;"));
		assert!(
			hidden
				.iter()
				.all(|line| !line.contains(['▸', '␣', '~', '¬', '⍽']))
		);

		editor.send(EditorCommand::SetVisibleWhitespace(true));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.status_message() != Some("Whitespace visible") && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(editor.status_message(), Some("Whitespace visible"));
		let visible = rendered_lines(&editor);
		assert!(
			visible[0].starts_with("▸   let␣value␣=␣1;"),
			"leading tabs and interior spaces should be distinct: {visible:?}"
		);
		assert!(
			visible[0].contains('~'),
			"trailing spaces and tabs should be unmistakable: {visible:?}"
		);
		assert!(visible[0].ends_with('¬'), "line endings should be visible");
		assert!(
			visible[1].contains('⍽'),
			"NBSP must not masquerade as an ordinary space"
		);
		let viewport = editor.viewport.as_ref().expect("viewport");
		let pane = viewport.focused_pane().expect("focused pane");
		let cursor_color = super::color(viewport.ui_palette.accent);
		let cursor_cells = super::project_lines(
			pane,
			viewport.ui_palette.editor_text,
			viewport.ui_palette.accent,
			true,
		)
		.iter()
		.flat_map(|line| &line.fragments)
		.filter(|fragment| fragment.background == Some(cursor_color))
		.map(|fragment| fragment.text.chars().count())
		.sum::<usize>();
		assert_eq!(
			cursor_cells, 1,
			"a tab keeps its visual width but the cursor paints one cell"
		);
		assert_eq!(
			editor.cached_content(),
			source,
			"projection is display-only"
		);
	}

	#[test]
	fn typed_text_survives_the_full_render_pipeline() {
		let mut editor = CodeEditor::new("");
		wait_for_content(&mut editor, "");
		send_keys(&mut editor, ['i', 'a', 'b']);
		wait_for_content(&mut editor, "ab");
		let deadline = Instant::now() + Duration::from_secs(10);
		while !rendered_lines(&editor)
			.iter()
			.any(|line| line.contains("ab"))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let lines = rendered_lines(&editor);
		assert!(
			lines.iter().any(|line| line.contains("ab")),
			"typed text must reach the rendered projection, got: {lines:?}"
		);
	}

	#[test]
	fn committed_emoji_survive_the_full_render_pipeline() {
		let mut editor = CodeEditor::new("");
		wait_for_content(&mut editor, "");
		send_keys(&mut editor, ['i']);
		let _ = editor.update(EditorMsg::Input(InputEvent::Paste("👩‍💻📈".to_owned())));
		wait_for_content(&mut editor, "👩‍💻📈");
		let deadline = Instant::now() + Duration::from_secs(10);
		while !rendered_lines(&editor)
			.iter()
			.any(|line| line.contains("👩‍💻📈"))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let lines = rendered_lines(&editor);
		assert!(
			lines.iter().any(|line| line.contains("👩‍💻📈")),
			"committed emoji must reach the rendered projection intact, got: {lines:?}"
		);
	}

	#[test]
	fn backspacing_an_in_memory_document_to_empty_keeps_it_editable() {
		let mut editor = CodeEditor::new("");
		wait_for_content(&mut editor, "");
		send_keys(&mut editor, ['i', 's', 'e', 'l', 'e', 'c', 't']);
		wait_for_content(&mut editor, "select");

		for _ in 0..6 {
			let _ = editor.update(EditorMsg::Input(InputEvent::Key {
				code: KeyCode::Backspace,
				modifiers: Modifiers::NONE,
			}));
		}
		wait_for_content(&mut editor, "");
		assert_ne!(editor.status_message(), Some("Loading cursor extent"));

		send_keys(&mut editor, ['x']);
		wait_for_content(&mut editor, "x");
	}

	#[test]
	fn in_memory_content_round_trips_through_the_engine() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		editor.replace_content("select 2;");
		wait_for_content(&mut editor, "select 2;");
	}

	#[test]
	fn initial_file_keeps_real_path_content_and_detected_language() {
		let path = std::env::temp_dir().join(format!(
			"polariton-initial-file-{}-{}.rs",
			std::process::id(),
			std::thread::current()
				.name()
				.unwrap_or("test")
				.replace("::", "-")
		));
		let source = "pub fn opened_from_cli() -> bool { true }\n";
		std::fs::write(&path, source).expect("write initial file fixture");

		let mut editor = CodeEditor::open_initial_file(path.to_string_lossy().into_owned());
		wait_for_content(&mut editor, source);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.active_language_id().map(LanguageId::as_str) != Some("rust")
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(editor.cached_content(), source);
		assert_eq!(
			editor.active_language_id().map(LanguageId::as_str),
			Some("rust")
		);
		let pane = editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.expect("focused initial-file pane");
		assert_eq!(
			pane.file_name.as_deref(),
			Some(path.to_string_lossy().as_ref())
		);

		editor.shutdown();
		let _ = std::fs::remove_file(path);
	}

	#[test]
	fn large_extent_projects_only_the_viewports_lines() {
		let path = std::env::temp_dir().join(format!(
			"polariton-large-projection-{}-{}.txt",
			std::process::id(),
			std::thread::current()
				.name()
				.unwrap_or("test")
				.replace("::", "-")
		));
		let source = (0..500)
			.map(|line| format!("line{line:03}\n"))
			.collect::<String>();
		std::fs::write(&path, &source).expect("write large projection fixture");

		let mut editor = CodeEditor::open_initial_file(path.to_string_lossy().into_owned());
		wait_for_content(&mut editor, &source);
		let deadline = Instant::now() + Duration::from_secs(10);
		let rendered = loop {
			let rendered = rendered_lines(&editor);
			if rendered
				.first()
				.is_some_and(|line| line.contains("line000"))
				|| Instant::now() >= deadline
			{
				break rendered;
			}
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		};
		assert!(
			rendered.len() <= INITIAL_ROWS as usize,
			"a viewport must not build widgets for all {} document lines",
			source.lines().count()
		);
		assert!(
			rendered
				.first()
				.is_some_and(|line| line.contains("line000")),
			"unexpected projected viewport: {rendered:?}"
		);
		assert!(!rendered.iter().any(|line| line.contains("line499")));

		editor.shutdown();
		let _ = std::fs::remove_file(path);
	}

	#[test]
	fn rapid_input_still_converges_the_cached_content() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		// Enter insert mode, then type without polling in between: the second
		// key lands while the first key's text query is in flight, so the
		// cache only converges if the stale reply is chased with a re-query.
		for ch in ['i', 'x'] {
			let _ = editor.update(EditorMsg::Input(InputEvent::Key {
				code: KeyCode::Char(ch),
				modifiers: Modifiers::NONE,
			}));
		}
		wait_for_content(&mut editor, "xselect 1;");
	}

	#[test]
	fn immediate_typing_after_replacing_an_in_memory_document_never_waits_for_extent() {
		let mut editor = CodeEditor::new("");
		for index in 0..32 {
			let statement = format!("select {index};");
			editor.replace_content(&statement);
			send_keys(&mut editor, ['i', 'x']);
			wait_for_content(&mut editor, &format!("x{statement}"));
			let _ = editor.update(EditorMsg::Input(InputEvent::Key {
				code: KeyCode::Esc,
				modifiers: Modifiers::NONE,
			}));
			assert_ne!(
				editor.status_message(),
				Some("Loading cursor extent"),
				"replacement {index} left the in-memory cursor unresolved"
			);
		}
	}

	#[test]
	fn viewport_scroll_and_minimap_navigation_stay_engine_owned() {
		use super::EditorMsg;
		use libaryon::core::DocLine;

		let text = (0..80)
			.map(|line| format!("select {line};\n"))
			.collect::<String>();
		let mut editor = CodeEditor::new(&text);
		editor.resize(960.0, 110.0);
		wait_for_content(&mut editor, &text);

		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| pane.minimap.is_none())
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.and_then(|viewport| viewport.focused_pane())
				.is_some_and(|pane| pane.minimap.is_some())
		);

		let _ = editor.update(EditorMsg::Scroll(3));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| pane.viewport_start_line == DocLine::ZERO)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.and_then(|viewport| viewport.focused_pane())
				.is_some_and(|pane| pane.viewport_start_line > DocLine::ZERO)
		);

		let pane_id = editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.map(|pane| pane.pane_id)
			.expect("focused minimap pane");
		let _ = editor.update(EditorMsg::MinimapGoto {
			pane_id,
			line: DocLine::new(40),
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| pane.viewport_start_line.get() < 35)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.and_then(|viewport| viewport.focused_pane())
				.is_some_and(|pane| pane.viewport_start_line.get() >= 35)
		);

		editor.send(EditorCommand::SplitPane(SplitDirection::Horizontal));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|viewport| viewport.panes.len() < 2 || viewport.focused_pane_id == pane_id)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_ne!(
			editor
				.viewport
				.as_ref()
				.expect("split viewport")
				.focused_pane_id,
			pane_id,
			"the split should leave another pane focused before the minimap click"
		);

		let _ = editor.update(EditorMsg::MinimapGoto {
			pane_id,
			line: DocLine::new(10),
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport.focused_pane_id != pane_id
				|| viewport
					.panes
					.iter()
					.find(|pane| pane.pane_id == pane_id)
					.is_none_or(|pane| pane.viewport_start_line.get() > 15)
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let viewport = editor.viewport.as_ref().expect("minimap viewport");
		assert_eq!(
			viewport.focused_pane_id, pane_id,
			"a minimap click must focus the pane that owns the minimap"
		);
		assert!(
			viewport
				.panes
				.iter()
				.find(|pane| pane.pane_id == pane_id)
				.is_some_and(|pane| pane.viewport_start_line.get() <= 15),
			"the scroll command must be applied to the clicked pane"
		);
	}

	#[test]
	fn engine_visual_rows_split_wrapped_text_without_repeating_the_gutter() {
		use super::{Color, ProjectedLine, StyledFragment, wrap_line_at_starts};

		let line = ProjectedLine {
			doc_line: 8,
			fragments: vec![StyledFragment {
				text: "select 123".to_owned(),
				foreground: Color::WHITE,
				background: None,
				underline: false,
			}],
			show_gutter: true,
		};
		let wrapped = wrap_line_at_starts(line, &[0, 4, 8], 4, false);
		assert_eq!(wrapped.len(), 3);
		assert_eq!(wrapped[0].fragments[0].text, "sele");
		assert_eq!(wrapped[1].fragments[0].text, "ct 1");
		assert_eq!(wrapped[2].fragments[0].text, "23");
		assert!(wrapped[0].show_gutter);
		assert!(!wrapped[1].show_gutter);
		assert!(!wrapped[2].show_gutter);
	}

	#[test]
	fn row_window_origin_sets_the_tab_phase() {
		let mut editor = CodeEditor::new("x");
		wait_for_content(&mut editor, "x");
		let viewport = editor.viewport.as_mut().expect("viewport");
		let palette = viewport.ui_palette;
		let pane = viewport.focused_pane_mut().expect("focused pane");
		pane.viewport_start_line = libaryon::core::DocLine::ZERO;
		pane.visible_whitespace = false;
		pane.row_window = Some(libaryon::engine::RowWindow {
			line: libaryon::core::DocLine::ZERO,
			start_byte: libaryon::core::DocByte::new(100),
			start_offset: libaryon::core::DocDisplayCol::new(101),
			tab_phase: 1,
		});
		pane.visible_rows = vec![libaryon::engine::VisibleRow {
			line: libaryon::core::DocLine::ZERO,
			start_col: libaryon::core::DocDisplayCol::new(101),
			start_byte: Some(libaryon::core::DocByte::new(100)),
			start_offset: Some(libaryon::core::DocDisplayCol::new(101)),
		}];
		pane.render_rows.clone_from(&pane.visible_rows);
		pane.tokens.truncate(1);
		let token = pane.tokens.first_mut().expect("one physical token");
		token.text = b"\tX".to_vec();
		token.absolute_start_line = libaryon::core::DocLine::ZERO;
		token.absolute_start_byte = libaryon::core::DocByte::new(100);

		let lines = super::project_lines(pane, palette.editor_text, palette.accent, false);
		let projected = lines
			.iter()
			.flat_map(|line| &line.fragments)
			.map(|fragment| fragment.text.as_str())
			.collect::<String>();
		assert_eq!(projected, "   X", "tab expansion starts at offset 101");
		let wrapped = super::wrap_projected_lines(lines, pane);
		assert!(
			wrapped.iter().all(|line| !line.show_gutter),
			"a row window never claims the physical line's gutter"
		);

		pane.visible_whitespace = true;
		pane.row_window = Some(libaryon::engine::RowWindow {
			line: libaryon::core::DocLine::ZERO,
			start_byte: libaryon::core::DocByte::new(100),
			start_offset: libaryon::core::DocDisplayCol::new(100),
			tab_phase: 0,
		});
		pane.visible_rows[0].start_col = libaryon::core::DocDisplayCol::new(104);
		pane.visible_rows[0].start_byte = None;
		pane.visible_rows[0].start_offset = Some(libaryon::core::DocDisplayCol::new(104));
		pane.render_rows.clone_from(&pane.visible_rows);
		let token = pane.tokens.first_mut().expect("one physical token");
		token.text = b"        \n".to_vec();
		token.absolute_start_byte = libaryon::core::DocByte::new(100);
		let lines = super::project_lines(pane, palette.editor_text, palette.accent, false);
		let wrapped = super::wrap_projected_lines(lines, pane);
		let visible = wrapped
			.iter()
			.flat_map(|line| &line.fragments)
			.map(|fragment| fragment.text.as_str())
			.collect::<String>();
		assert_eq!(visible, "~~~~¬", "the window keeps trailing-space styling");
	}

	#[test]
	fn windowed_text_click_uses_the_rows_absolute_offset() {
		let row = libaryon::engine::VisibleRow {
			line: libaryon::core::DocLine::new(7),
			start_col: libaryon::core::DocDisplayCol::new(100),
			start_byte: Some(libaryon::core::DocByte::new(100)),
			start_offset: Some(libaryon::core::DocDisplayCol::new(100)),
		};
		assert_eq!(
			super::click_column_for_row(&row, 3),
			libaryon::core::DocDisplayCol::new(103)
		);
	}

	#[test]
	fn wrapped_text_keeps_emoji_sequences_atomic_and_uses_their_width() {
		use super::{Color, ProjectedLine, StyledFragment, wrap_line_at_starts};

		let line = ProjectedLine {
			doc_line: 8,
			fragments: vec![StyledFragment {
				text: "a☠️b".to_owned(),
				foreground: Color::WHITE,
				background: None,
				underline: false,
			}],
			show_gutter: true,
		};
		let wrapped = wrap_line_at_starts(line, &[0, 3], 3, false);
		assert_eq!(wrapped.len(), 2);
		assert_eq!(wrapped[0].fragments[0].text, "a☠️");
		assert_eq!(wrapped[1].fragments[0].text, "b");
	}

	#[test]
	fn columns_scrolled_off_above_the_viewport_are_dropped_not_prepended() {
		use super::{Color, ProjectedLine, StyledFragment, wrap_line_at_starts};

		// The viewport starts partway through this wrapped line: its first two
		// visual rows (cols 0..4) are scrolled off, so `visible_rows` only
		// carries starts 4 and 8.
		let line = ProjectedLine {
			doc_line: 8,
			fragments: vec![StyledFragment {
				text: "select 123".to_owned(),
				foreground: Color::WHITE,
				background: None,
				underline: false,
			}],
			show_gutter: true,
		};
		let wrapped = wrap_line_at_starts(line, &[4, 8], 4, false);
		assert_eq!(wrapped.len(), 2);
		assert_eq!(wrapped[0].fragments[0].text, "ct 1");
		assert_eq!(wrapped[1].fragments[0].text, "23");
		// A mid-line row is never the physical line start, so no gutter number.
		assert!(!wrapped[0].show_gutter);
		assert!(!wrapped[1].show_gutter);
	}

	#[test]
	fn wrapped_rows_stop_at_their_right_bound() {
		use super::{Color, ProjectedLine, StyledFragment, wrap_line_at_starts};

		let line = ProjectedLine {
			doc_line: 8,
			fragments: vec![StyledFragment {
				text: "abcdefghijklmnop".to_owned(),
				foreground: Color::WHITE,
				background: None,
				underline: false,
			}],
			show_gutter: false,
		};
		let wrapped = wrap_line_at_starts(line, &[4, 8], 4, false);
		let text: Vec<String> = wrapped
			.iter()
			.map(|line| {
				line.fragments
					.iter()
					.map(|fragment| fragment.text.as_str())
					.collect()
			})
			.collect();
		assert_eq!(text, ["efgh", "ijkl"]);
	}

	#[test]
	fn file_browser_omits_editor_gutter_and_minimap() {
		let root = navigation_fixture("file-browser-chrome");
		std::fs::create_dir_all(&root).expect("create browser fixture");
		std::fs::write(root.join("main.rs"), "fn main() {}\n").expect("write browser fixture");

		{
			let mut editor = CodeEditor::new("select 1;");
			wait_for_content(&mut editor, "select 1;");
			editor.send(EditorCommand::OpenFileBrowserAt(
				root.to_string_lossy().into_owned(),
			));
			wait_for_file_browser(&mut editor);

			let browser = editor
				.viewport
				.as_ref()
				.expect("browser viewport")
				.panes
				.iter()
				.find(|pane| pane.is_file_browser)
				.expect("browser pane");
			assert!(browser.gutter_numbering.is_none());
			assert!(browser.gutter_line_numbers.is_empty());
			assert_eq!(pane_gutter_width(browser), 0.0);
			assert!(
				browser.minimap.is_none(),
				"file tree keeps its width for paths even when editor minimaps are enabled"
			);
		}

		let _ = std::fs::remove_dir_all(root);
	}

	#[test]
	fn double_clicking_file_browser_row_opens_the_file() {
		let root = navigation_fixture("file-browser-double-click");
		std::fs::create_dir_all(&root).expect("create browser fixture");
		let file = root.join("main.rs");
		std::fs::write(&file, "fn main() {}\n").expect("write browser fixture");
		let expected = file.to_string_lossy().into_owned();

		{
			let mut editor = CodeEditor::new("select 1;");
			wait_for_content(&mut editor, "select 1;");
			editor.send(EditorCommand::OpenFileBrowserAt(
				root.to_string_lossy().into_owned(),
			));
			wait_for_file_browser(&mut editor);

			let (browser_pane, point) = {
				let browser = editor
					.viewport
					.as_ref()
					.expect("browser viewport")
					.panes
					.iter()
					.find(|pane| pane.is_file_browser)
					.expect("browser pane");
				(
					browser.pane_id,
					iced::Point::new(
						browser.rect.screen_col.get() as f32 * metrics::CELL_WIDTH
							+ metrics::CELL_WIDTH / 2.0,
						browser.rect.screen_row.get() as f32 * metrics::LINE_HEIGHT
							+ PANE_HEADER_HEIGHT
							+ metrics::LINE_HEIGHT / 2.0,
					),
				)
			};
			let _ = editor.update(EditorMsg::PointerMoved(point));
			let _ = editor.update(EditorMsg::Click);
			let _ = editor.update(EditorMsg::Click);

			let deadline = Instant::now() + Duration::from_secs(10);
			while editor.viewport.as_ref().is_none_or(|viewport| {
				let focused = viewport.focused_pane();
				focused.is_none_or(|pane| {
					pane.is_file_browser || pane.file_name.as_deref() != Some(expected.as_str())
				})
			}) && Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}
			let viewport = editor.viewport.as_ref().expect("opened file viewport");
			let focused = viewport.focused_pane().expect("focused editor pane");
			assert!(!focused.is_file_browser);
			assert_eq!(focused.file_name.as_deref(), Some(expected.as_str()));
			assert!(
				viewport
					.pane(browser_pane)
					.is_some_and(|pane| pane.is_file_browser),
				"opening a tree entry keeps the browser sidebar alive"
			);
		}

		let _ = std::fs::remove_dir_all(root);
	}

	#[test]
	fn git_status_omits_editor_chrome_and_double_click_opens_the_file() {
		let repo = navigation_fixture("git-status");
		std::fs::create_dir_all(&repo).expect("create Git fixture");
		let initialized = std::process::Command::new("git")
			.args(["init", "--quiet"])
			.current_dir(&repo)
			.status()
			.expect("run git init");
		assert!(initialized.success(), "git init failed");
		let file = repo.join("untracked.txt");
		std::fs::write(&file, "untracked\n").expect("write Git fixture");
		let source = repo.join("main.rs");
		std::fs::write(&source, "fn main() {}\n").expect("write source fixture");
		let expected = file.to_string_lossy().into_owned();

		{
			let mut editor = CodeEditor::open_initial_file(source.to_string_lossy().into_owned());
			wait_for_content(&mut editor, "fn main() {}\n");
			editor.send(EditorCommand::GitStatus);

			let deadline = Instant::now() + Duration::from_secs(10);
			while editor.viewport.as_ref().is_none_or(|viewport| {
				!viewport.panes.iter().any(|pane| {
					pane.is_git_status_panel
						&& String::from_utf8_lossy(
							&pane
								.tokens
								.iter()
								.flat_map(|token| token.text.iter().copied())
								.collect::<Vec<_>>(),
						)
						.contains("?? untracked.txt")
				})
			}) && Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}

			let (git_pane, point) = {
				let pane = editor
					.viewport
					.as_ref()
					.expect("Git status viewport")
					.panes
					.iter()
					.find(|pane| pane.is_git_status_panel)
					.expect("Git status pane");
				let text = String::from_utf8_lossy(
					&pane
						.tokens
						.iter()
						.flat_map(|token| token.text.iter().copied())
						.collect::<Vec<_>>(),
				)
				.into_owned();
				let line = text
					.lines()
					.position(|line| line == "?? untracked.txt")
					.expect("untracked Git row") as u64;
				let visible_row = pane
					.visible_rows
					.iter()
					.position(|row| row.line.get() == line)
					.expect("visible untracked Git row");
				assert!(pane.gutter_numbering.is_none());
				assert_eq!(pane_gutter_width(pane), 0.0);
				assert!(pane.minimap.is_none());
				(
					pane.pane_id,
					iced::Point::new(
						pane.rect.screen_col.get() as f32 * metrics::CELL_WIDTH
							+ metrics::CELL_WIDTH / 2.0,
						pane.rect.screen_row.get() as f32 * metrics::LINE_HEIGHT
							+ PANE_HEADER_HEIGHT
							+ (visible_row as f32 + 0.5) * metrics::LINE_HEIGHT,
					),
				)
			};
			let _ = editor.update(EditorMsg::PointerMoved(point));
			let _ = editor.update(EditorMsg::Click);
			let _ = editor.update(EditorMsg::Click);

			let deadline = Instant::now() + Duration::from_secs(10);
			while editor.viewport.as_ref().is_none_or(|viewport| {
				viewport.focused_pane().is_none_or(|pane| {
					pane.is_git_status_panel || pane.file_name.as_deref() != Some(expected.as_str())
				})
			}) && Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}
			let viewport = editor.viewport.as_ref().expect("opened Git entry viewport");
			assert_eq!(
				viewport
					.focused_pane()
					.expect("focused editor pane")
					.file_name
					.as_deref(),
				Some(expected.as_str())
			);
			assert!(
				viewport
					.pane(git_pane)
					.is_some_and(|pane| pane.is_git_status_panel),
				"opening a Git entry keeps the status pane alive"
			);
		}

		let _ = std::fs::remove_dir_all(repo);
	}

	#[test]
	fn git_observer_updates_an_open_status_pane() {
		let repo = navigation_fixture("git-refresh");
		std::fs::create_dir_all(&repo).expect("create Git fixture");
		let initialized = std::process::Command::new("git")
			.args(["init", "--quiet"])
			.current_dir(&repo)
			.status()
			.expect("run git init");
		assert!(initialized.success(), "git init failed");
		let source = repo.join("main.rs");
		std::fs::write(&source, "fn main() {}\n").expect("write source fixture");
		std::fs::create_dir_all(repo.join("logs")).expect("create ignored-content directory");
		std::fs::write(repo.join(".gitignore"), "*.log\n").expect("write ignore fixture");
		std::fs::write(repo.join("logs/current.log"), "ignored\n").expect("write ignored fixture");

		{
			let mut editor = CodeEditor::open_initial_file(source.to_string_lossy().into_owned());
			wait_for_content(&mut editor, "fn main() {}\n");
			editor.send(EditorCommand::GitStatus);

			let pane_text = |editor: &CodeEditor| {
				editor
					.viewport
					.as_ref()
					.and_then(|viewport| {
						viewport.panes.iter().find(|pane| pane.is_git_status_panel)
					})
					.map(|pane| {
						String::from_utf8_lossy(
							&pane
								.tokens
								.iter()
								.flat_map(|token| token.text.iter().copied())
								.collect::<Vec<_>>(),
						)
						.into_owned()
					})
			};
			let deadline = Instant::now() + Duration::from_secs(10);
			while pane_text(&editor).is_none_or(|text| !text.contains("?? main.rs"))
				&& Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}
			editor.send(EditorCommand::SetGitRefresh(
				libaryon::engine::GitRefreshMode::Watch,
			));
			let deadline = Instant::now() + Duration::from_secs(10);
			while editor.viewport.as_ref().is_none_or(|viewport| {
				viewport.git_refresh_mode != libaryon::engine::GitRefreshMode::Watch
			}) && Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}

			std::fs::write(repo.join("logs/README.md"), "dirty\n").expect("dirty Git fixture");
			let deadline = Instant::now() + Duration::from_secs(10);
			while pane_text(&editor).is_none_or(|text| !text.contains("logs/"))
				&& Instant::now() < deadline
			{
				editor.poll();
				thread::sleep(Duration::from_millis(5));
			}
			assert!(
				pane_text(&editor).is_some_and(|text| text.contains("logs/")),
				"an all-ignored-content directory must observe its first relevant file"
			);
		}

		let _ = std::fs::remove_dir_all(repo);
	}

	#[test]
	fn local_mouse_coordinates_become_engine_cursor_positions() {
		use super::{EditorMsg, PANE_HEADER_HEIGHT};
		use iced::Point;

		let mut editor = CodeEditor::new("select 1;\nselect 2;\nselect 3;");
		wait_for_content(&mut editor, "select 1;\nselect 2;\nselect 3;");
		let _ = editor.update(EditorMsg::PointerMoved(Point::new(
			54.0 + 9.6 * 3.0,
			PANE_HEADER_HEIGHT + 22.0,
		)));
		let _ = editor.update(EditorMsg::Click);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| {
				pane.cursor_abs_pos.line.get() != 1 || pane.cursor_abs_pos.col.get() < 3
			})
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.and_then(|viewport| viewport.focused_pane())
				.is_some_and(|pane| pane.cursor_abs_pos.line.get() == 1
					&& pane.cursor_abs_pos.col.get() >= 3)
		);
	}

	#[test]
	fn execution_text_uses_the_current_line_or_visual_selection() {
		let mut editor = CodeEditor::new("select 1;\nselect 2;");
		wait_for_content(&mut editor, "select 1;\nselect 2;");
		assert_eq!(
			editor.selected_or_current_line().as_deref(),
			Some("select 1;")
		);

		send_keys(&mut editor, ['j']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| pane.cursor_abs_pos.line.get() != 1)
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(
			editor.selected_or_current_line().as_deref(),
			Some("select 2;")
		);

		send_keys(&mut editor, ['v', 'l']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|viewport| viewport.focused_pane())
			.is_none_or(|pane| {
				pane.selection_ranges
					.first()
					.is_none_or(|(start, end)| end.get().saturating_sub(start.get()) < 1)
			})
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(editor.selected_or_current_line().as_deref(), Some("se"));
	}

	/// Build a notebook editor with a Markdown preview and wait for its cells.
	fn notebook_with_preview(markdown: &str) -> CodeEditor {
		let mut editor = CodeEditor::new("");
		wait_for_content(&mut editor, "");
		editor.send(EditorCommand::ReplaceDocument {
			text: markdown.to_owned(),
			language: Some("markdown".to_owned()),
			virtual_path: Some("notebook.md".to_owned()),
		});
		editor.request_content();
		wait_for_content(&mut editor, markdown);
		editor.send(EditorCommand::MarkdownPreview { serif: false });
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|v| {
			!v.panes.iter().any(|p| {
				p.markdown_preview
					.as_ref()
					.is_some_and(|preview| !preview.cells.is_empty())
			})
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		editor
	}

	/// Iced charges a column's whole inter-row gap budget against the available
	/// height before it measures a single row, so a budget that can reach the
	/// pane's height leaves nothing to lay out in and the preview renders
	/// empty. Row gaps are per-row padding now, but the row budget must stay
	/// proportional to the pane for the same reason: gap total below pane
	/// height, at every pane size.
	#[test]
	fn preview_row_gaps_never_consume_the_pane_height() {
		for viewport_lines in [1_u32, 8, 40, 120, 400] {
			let gap_total = preview_row_budget(viewport_lines) as f32 * PREVIEW_ROW_GAP;
			let pane_height = viewport_lines as f32 * metrics::LINE_HEIGHT;
			assert!(
				gap_total < pane_height,
				"{viewport_lines} lines: {gap_total}px of gaps in a {pane_height}px pane"
			);
		}
	}

	/// A long document must still render its visible window: the budget is
	/// counted from the anchor line, not from the top of the document.
	#[test]
	fn preview_row_budget_covers_more_than_the_source_window() {
		let viewport_lines = 40_u32;
		let budget = preview_row_budget(viewport_lines);
		assert!(
			budget >= u64::from(viewport_lines),
			"the preview must not show fewer lines than the source pane"
		);
		assert_eq!(preview_row_budget(0), 0, "an empty pane renders no rows");
	}

	/// The preview draws the window its source pane shows. A block that begins
	/// above the anchor but reaches into view is part of that window.
	#[test]
	fn the_visible_window_follows_the_source_anchor() {
		let source = "# One\n\npara one\n\n# Two\n\npara two\n\n# Three\n\npara three\n";
		let blocks = parse_markdown_blocks(source);
		let headings = |window: std::ops::Range<usize>| -> Vec<String> {
			visible_blocks(&blocks, window)
				.filter_map(|block| match block {
					MarkdownBlock::Heading { text, .. } => Some(text.clone()),
					_ => None,
				})
				.collect()
		};

		// Two source lines of budget: one viewport line, doubled.
		assert_eq!(headings(preview_source_window(source, 0, 1)), vec!["One"]);
		assert_eq!(headings(preview_source_window(source, 4, 1)), vec!["Two"]);
		assert_eq!(
			headings(preview_source_window(source, 0, 100)),
			vec!["One", "Two", "Three"],
			"a budget past the end of the document still stops at the end"
		);
	}

	/// Scrolling into the middle of a long paragraph must not blank it: the
	/// block starts above the anchor but is still on screen.
	#[test]
	fn a_block_straddling_the_window_start_is_drawn() {
		let source = "first line of a paragraph\nsecond line of it\nthird line of it\n\nlater\n";
		let blocks = parse_markdown_blocks(source);

		let visible: Vec<String> = visible_blocks(&blocks, preview_source_window(source, 1, 1))
			.map(|block| match block {
				MarkdownBlock::Paragraph { text, .. } => text.plain_text(),
				other => panic!("expected paragraphs, got {other:?}"),
			})
			.collect();
		assert_eq!(
			visible,
			vec!["first line of a paragraph second line of it third line of it".to_string()],
			"the paragraph the anchor sits inside must still be drawn"
		);
	}

	/// The preview and the source pane must color the same construct the same
	/// way, which they do by reading the same theme category rather than by
	/// keeping a second palette in sync.
	#[test]
	fn preview_colors_come_from_the_panes_own_theme_categories() {
		let mut theme_colors = [None; libaryon::svp::rust_highlight::CATEGORY_COUNT];
		let heading = Rgb::new(10, 20, 30);
		let string = Rgb::new(40, 50, 60);
		let operator = Rgb::new(70, 80, 90);
		let number = Rgb::new(100, 110, 120);
		let comment = Rgb::new(130, 140, 150);
		let punctuation = Rgb::new(160, 170, 180);
		theme_colors[TokenCategory::Type as usize] = Some(heading);
		theme_colors[TokenCategory::String as usize] = Some(string);
		theme_colors[TokenCategory::Operator as usize] = Some(operator);
		theme_colors[TokenCategory::Number as usize] = Some(number);
		theme_colors[TokenCategory::Comment as usize] = Some(comment);
		theme_colors[TokenCategory::Punctuation as usize] = Some(punctuation);
		let palette = UiPalette::default();

		let colors = MarkdownPreviewColors::new(theme_colors, palette);

		assert_eq!(colors.heading, heading, "headings are Type, as on the left");
		assert_eq!(colors.inline_code, string);
		assert_eq!(colors.bullet, operator);
		assert_eq!(colors.ordered_marker, number);
		assert_eq!(colors.quote, comment);
		assert_eq!(colors.rule, punctuation);
		// Prose has no category on either side, so it stays at the default
		// foreground rather than picking up a color the document lacks.
		assert_eq!(colors.body, palette.editor_text);
	}

	/// The preview must not invent a color the source pane does not show for
	/// the same construct, in either direction.
	#[test]
	fn preview_colors_match_the_source_highlighter_category_for_category() {
		let mut theme_colors = [None; libaryon::svp::rust_highlight::CATEGORY_COUNT];
		for (index, slot) in theme_colors.iter_mut().enumerate() {
			*slot = Some(Rgb::new(index as u8, 0, 0));
		}
		let palette = UiPalette::default();

		let colors = MarkdownPreviewColors::new(theme_colors, palette);
		let source_color = |construct| {
			libaryon::svp::markdown_highlight::markdown_construct_color(
				construct,
				&theme_colors,
				palette.editor_text,
			)
		};

		assert_eq!(colors.heading, source_color(MarkdownConstruct::Heading));
		assert_eq!(
			colors.inline_code,
			source_color(MarkdownConstruct::InlineCode)
		);
		assert_eq!(colors.bullet, source_color(MarkdownConstruct::BulletMarker));
		assert_eq!(
			colors.ordered_marker,
			source_color(MarkdownConstruct::OrderedMarker)
		);
		assert_eq!(colors.quote, source_color(MarkdownConstruct::Quote));
		assert_eq!(colors.rule, source_color(MarkdownConstruct::Rule));
		assert_eq!(colors.body, source_color(MarkdownConstruct::Body));
	}

	/// A theme that leaves a category unset must not black out the text that
	/// would have used it. Everything falls back to the one default foreground
	/// the source pane also falls back to.
	#[test]
	fn preview_colors_fall_back_to_the_default_foreground() {
		let palette = UiPalette::default();

		let colors = MarkdownPreviewColors::new(
			[None; libaryon::svp::rust_highlight::CATEGORY_COUNT],
			palette,
		);

		for resolved in [
			colors.heading,
			colors.inline_code,
			colors.bullet,
			colors.ordered_marker,
			colors.quote,
			colors.rule,
			colors.body,
		] {
			assert_eq!(resolved, palette.editor_text);
		}
	}

	#[test]
	fn fence_bodies_start_after_their_info_line() {
		let backticks = "```rust\nfn main() {}\n```\n";
		assert_eq!(fence_body_start(backticks, &(0..backticks.len())), 8);

		let tildes = "~~~\ncode\n~~~\n";
		assert_eq!(fence_body_start(tildes, &(0..tildes.len())), 4);

		// An indented block has no info line, so its body is where it starts.
		let indented = "    code\n";
		assert_eq!(fence_body_start(indented, &(0..indented.len())), 0);
	}

	/// Parsing happens when a projection arrives, not per frame, so the cache
	/// must actually be populated for the preview to have anything to draw.
	#[test]
	fn preview_blocks_are_parsed_when_the_projection_arrives() {
		let markdown = "# Title\n\nsome **bold** text\n";
		let editor = notebook_with_preview(markdown);
		let preview = editor
			.viewport
			.as_ref()
			.unwrap()
			.panes
			.iter()
			.find_map(|pane| pane.markdown_preview.as_ref())
			.expect("preview");

		let cached = editor
			.preview_blocks
			.get(&preview.source_buffer_id)
			.expect("blocks parsed for the previewed buffer");
		assert!(matches!(
			cached.blocks.first(),
			Some(MarkdownBlock::Heading { level: 1, .. })
		));
		assert!(
			cached.blocks.iter().any(|block| matches!(
				block,
				MarkdownBlock::Paragraph { text, .. }
					if text.spans().iter().any(|span| span.style.strong)
			)),
			"emphasis reaches the host as style, not as literal asterisks"
		);
	}

	#[test]
	fn cell_extraction_is_exact_across_implicit_and_explicit_fences() {
		// The last cell reproduces the shape that once looked like a `test` ->
		// `tes` truncation. Extraction must be byte-exact, never dropping the
		// final character of the fence body, on both identity tiers.
		let markdown = concat!(
			"# Notebook\n\n",
			"```sql\n",
			"create table if not exists test (x int32);\n",
			"```\n\n",
			"```sql {#trips, output=pane, code=hide}\n",
			"select y, z from test;\n",
			"```\n",
		);
		let editor = notebook_with_preview(markdown);
		let preview = editor
			.viewport
			.as_ref()
			.unwrap()
			.panes
			.iter()
			.find_map(|p| p.markdown_preview.as_ref())
			.expect("preview");
		let codes: Vec<String> = preview
			.cells
			.iter()
			.map(|cell| {
				editor
					.document_texts
					.get(&preview.source_buffer_id)
					.expect("source text cached")
					.get(cell.body_range.start.get() as usize..cell.body_range.end.get() as usize)
					.expect("cell range in bounds")
					.to_owned()
			})
			.collect();
		assert_eq!(
			codes,
			vec![
				"create table if not exists test (x int32);\n".to_owned(),
				"select y, z from test;\n".to_owned(),
			],
			"fence bodies extract byte-exact on both identity tiers"
		);
		// Identity tiers: bare fence is Implicit, `{#trips}` is Explicit.
		use libaryon::uast::projection::MarkdownCellIdentity;
		assert!(matches!(
			preview.cells[0].identity,
			MarkdownCellIdentity::Implicit { .. }
		));
		assert!(matches!(
			&preview.cells[1].identity,
			MarkdownCellIdentity::Explicit { id } if id == "trips"
		));
		assert_eq!(
			preview.cells[1].presentation.output,
			libaryon::uast::projection::MarkdownCellOutputTarget::Pane
		);
		assert_eq!(
			preview.cells[1].presentation.code,
			libaryon::uast::projection::MarkdownCellCodeVisibility::Hide
		);
	}

	#[test]
	fn rune_cells_dispatch_and_named_sql_results_ignore_presentation() {
		let markdown = concat!(
			"```sql {#trips, output=none}\n",
			"select x, y from trips;\n",
			"```\n\n",
			"```rune {#trips-plot, output=inline, code=hide}\n",
			"viz.plot(workspace.cell(\"trips\")?).scatter().line().show()?;\n",
			"```\n",
		);
		let mut editor = notebook_with_preview(markdown);
		let source = editor
			.viewport
			.as_ref()
			.and_then(|viewport| editor.notebook_source(viewport))
			.expect("Markdown source projection");
		let sql = source
			.markdown_cells
			.iter()
			.find(|cell| cell.language_id == "sql")
			.expect("SQL cell");
		let rune = source
			.markdown_cells
			.iter()
			.find(|cell| cell.language_id == "rune")
			.expect("Rune cell");
		assert!(matches!(
			sql.presentation.output,
			libaryon::uast::projection::MarkdownCellOutputTarget::None
		));
		assert!(matches!(
			rune.presentation.output,
			libaryon::uast::projection::MarkdownCellOutputTarget::Inline
		));
		let sql_identity = sql.identity.clone();

		let frame = polars::df!("x" => [1_i32], "y" => [2_i32]).expect("frame");
		editor.retain_markdown_cell_table(sql_identity.clone(), &frame);
		let first_token = editor
			.named_notebook_cell_data()
			.get("trips")
			.expect("named notebook artifact")
			.artifact_token();
		assert_eq!(
			editor
				.named_notebook_cell_data()
				.get("trips")
				.map(|snapshot| snapshot.height()),
			Some(1),
			"output=none controls presentation, not Rune data availability"
		);
		assert_eq!(
			first_token,
			editor
				.named_notebook_cell_data()
				.get("trips")
				.expect("named notebook artifact remains bound")
				.artifact_token(),
			"reading an unchanged notebook cell must not mint a new publication token"
		);
		editor.begin_markdown_cell(sql_identity);
		assert!(
			!editor.named_notebook_cell_data().contains_key("trips"),
			"rerunning a SQL cell retires its prior snapshot before Rune can read stale data"
		);

		// Ctrl+Enter dispatch resolves the language structurally from the
		// engine-projected fence, never by re-parsing Markdown in Polariton.
		send_keys(&mut editor, ['g', 'g', 'j', 'j', 'j', 'j', 'j']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.markdown_cell_at_cursor()
			.is_none_or(|cell| cell.language_id != "rune")
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert_eq!(
			editor
				.markdown_cell_at_cursor()
				.map(|cell| cell.language_id),
			Some("rune".to_owned())
		);
	}

	#[test]
	fn inline_plot_hover_is_scoped_to_its_cell_identity() {
		use crate::gui::messages::PlotMessage;
		use crate::plot::{composition::PlotComposition, core::PlotType};
		use libaryon::uast::projection::MarkdownCellIdentity;

		let frame = polars::df!("x" => [1_i32, 2], "y" => [2_i32, 4]).expect("frame");
		let composition = PlotComposition::single(PlotType::Scatter);
		let kernel =
			crate::plot::factory::create_automatic_plot(composition.clone(), &frame, 600, 360)
				.expect("resolved plot");
		let identity = MarkdownCellIdentity::Explicit {
			id: "trips-plot".to_owned(),
		};
		let mut editor = CodeEditor::new("");
		editor.set_markdown_cell_plot(identity.clone(), composition, kernel);
		let _ = editor.update(EditorMsg::NotebookPlot {
			identity: identity.clone(),
			message: PlotMessage::UpdateStructuredHit {
				hit: None,
				hover: Some("x: 1, y: 2".to_owned()),
			},
		});

		let Some(super::NotebookCellOutput::Plot { surface }) =
			editor.notebook_outputs.get(&identity)
		else {
			panic!("the inline plot remains attached to its source cell");
		};
		assert_eq!(surface.hovered_info.as_deref(), Some("x: 1, y: 2"));
	}

	#[test]
	fn run_targets_the_cell_at_the_cursor_even_mid_selection() {
		let markdown = concat!(
			"# Notebook\n\n",
			"```sql\n",
			"select y, z from test;\n",
			"```\n",
		);
		let mut editor = notebook_with_preview(markdown);

		// Cursor into the fence body: down past heading, blank, and fence open.
		send_keys(&mut editor, ['g', 'g', 'j', 'j', 'j']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.markdown_cell_at_cursor().is_none() && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let cell = editor
			.markdown_cell_at_cursor()
			.expect("cursor is inside the SQL fence");
		assert_eq!(cell.code, "select y, z from test;\n");

		// A visual-line selection suppresses whole-cell dispatch for a snippet
		// run, but Run (markdown_cell_at_cursor) must still resolve the cell —
		// this is the fix for Run sending the whole Markdown document as SQL.
		send_keys(&mut editor, ['V']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.and_then(|v| v.focused_pane())
			.is_none_or(|pane| pane.selection_ranges.is_empty())
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor.selected_markdown_cell().is_none(),
			"a live selection suppresses whole-cell snippet dispatch"
		);
		assert_eq!(
			editor.selected_or_current_line().as_deref(),
			Some("select y, z from test;\n"),
			"a visual-line snippet inside a cell excludes the fence metadata"
		);
		assert_eq!(
			editor
				.markdown_cell_at_cursor()
				.map(|cell| cell.code)
				.as_deref(),
			Some("select y, z from test;\n"),
			"Run resolves the cell at the cursor regardless of selection"
		);
		assert!(
			editor.is_notebook(),
			"a document with a preview is a notebook"
		);
	}

	#[test]
	fn notebook_run_keeps_the_source_context_when_an_output_pane_is_focused() {
		use libaryon::engine::HostPanelId;

		let markdown = "```sql\nselect y, z from test;\n```\n";
		let mut editor = notebook_with_preview(markdown);
		send_keys(&mut editor, ['j']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.markdown_cell_at_cursor().is_none() && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor.markdown_cell_at_cursor().is_some(),
			"the source cursor starts inside the SQL cell"
		);

		editor.send(EditorCommand::OpenHostPanel {
			panel_id: HostPanelId::new(99),
			kind: "result-table".to_owned(),
			title: "Results".to_owned(),
			placement: HostPanelPlacement::Split {
				direction: SplitDirection::Vertical,
			},
			focus: true,
		});
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			viewport
				.focused_pane()
				.and_then(|pane| pane.host_panel.as_ref())
				.is_none()
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}

		assert_eq!(
			editor.markdown_cell_at_cursor().map(|cell| cell.code),
			Some("select y, z from test;\n".to_owned()),
			"an output pane cannot make Run fall back to the raw Markdown document"
		);
	}

	#[test]
	fn markdown_cells_remain_runnable_without_a_preview_pane() {
		let markdown = "```sql {#create, output=none}\ncreate table test (x int32);\n```\n";
		let mut editor = CodeEditor::new("");
		wait_for_content(&mut editor, "");
		editor.send(EditorCommand::ReplaceDocument {
			text: markdown.to_owned(),
			language: Some("markdown".to_owned()),
			virtual_path: Some("notebook.md".to_owned()),
		});
		editor.request_content();
		wait_for_content(&mut editor, markdown);
		send_keys(&mut editor, ['j']);

		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.markdown_cell_at_cursor().is_none() && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let cell = editor
			.markdown_cell_at_cursor()
			.expect("fenced SQL remains executable without a preview pane");
		assert_eq!(cell.code, "create table test (x int32);\n");
		assert_eq!(
			cell.presentation.output,
			libaryon::uast::projection::MarkdownCellOutputTarget::None
		);
	}

	#[test]
	fn markdown_sql_fence_runs_as_one_cell() {
		let markdown = "# Notebook\n\n```sql {#trips}\nselect id\nfrom trips;\n```\n";
		let mut editor = CodeEditor::new("");
		wait_for_content(&mut editor, "");
		editor.send(EditorCommand::ReplaceDocument {
			text: markdown.to_owned(),
			language: Some("markdown".to_owned()),
			virtual_path: Some("notebook.md".to_owned()),
		});
		editor.request_content();
		wait_for_content(&mut editor, markdown);
		editor.send(EditorCommand::MarkdownPreview { serif: false });

		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.viewport.as_ref().is_none_or(|viewport| {
			!viewport
				.panes
				.iter()
				.any(|pane| pane.markdown_preview.is_some())
		}) && Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(editor.viewport.as_ref().is_some_and(|viewport| {
			viewport
				.panes
				.iter()
				.any(|pane| pane.markdown_preview.is_some())
		}));

		send_keys(&mut editor, ['j', 'j', 'j']);
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor.selected_markdown_cell().is_none() && Instant::now() < deadline {
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		let cell = editor
			.selected_markdown_cell()
			.expect("cursor is in SQL fence");
		assert_eq!(cell.code, "select id\nfrom trips;\n");
		assert_eq!(cell.source_start_line, 4);
		assert!(matches!(
			cell.identity,
			libaryon::uast::projection::MarkdownCellIdentity::Explicit { ref id } if id == "trips"
		));
		let identity = cell.identity.clone();
		editor.clear_markdown_cell_artifact(&identity);
		assert!(
			!editor.notebook_outputs.contains_key(&identity),
			"SQL operational state belongs to the status bar, not inline output"
		);
	}

	#[test]
	fn insert_mode_paste_uses_the_engine_paste_protocol() {
		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Char('i'),
			modifiers: Modifiers::NONE,
		}));
		let _ = editor.update(EditorMsg::Paste("-- pasted\n".to_owned()));
		wait_for_content(&mut editor, "-- pasted\nselect 1;");
	}

	#[test]
	fn modal_sql_editing_preserves_operator_undo_and_linewise_put_behavior() {
		let original = "one two\nthree\n";
		let mut editor = CodeEditor::new(original);
		wait_for_content(&mut editor, original);

		send_keys(&mut editor, ['d', 'w']);
		wait_for_content(&mut editor, "two\nthree\n");

		send_keys(&mut editor, ['u']);
		wait_for_content(&mut editor, original);

		send_keys(&mut editor, ['y', 'y', 'p']);
		wait_for_content(&mut editor, "one two\none two\nthree\n");
	}

	#[test]
	fn ctrl_v_keeps_normal_mode_visual_block_binding_while_insert_paste_is_separate() {
		use libaryon::engine::EditorMode;

		let mut editor = CodeEditor::new("select 1;");
		wait_for_content(&mut editor, "select 1;");
		let _ = editor.update(EditorMsg::Input(InputEvent::Key {
			code: KeyCode::Char('v'),
			modifiers: Modifiers::CONTROL,
		}));
		let deadline = Instant::now() + Duration::from_secs(10);
		while editor
			.viewport
			.as_ref()
			.is_none_or(|viewport| !matches!(viewport.input.mode, EditorMode::Visual { .. }))
			&& Instant::now() < deadline
		{
			editor.poll();
			thread::sleep(Duration::from_millis(5));
		}
		assert!(
			editor
				.viewport
				.as_ref()
				.is_some_and(|viewport| matches!(viewport.input.mode, EditorMode::Visual { .. }))
		);
		assert_eq!(editor.cached_content(), "select 1;");
	}

	#[test]
	fn product_0150_product_0151_notebook_surface_owns_a_model_and_dedupes_ready_selection() {
		use crate::plot::common::{
			AxisType, CoordinateTransformer, PlotBackend, PlotHit, PlotKernel, PlotLayout,
			ResolvedPlotSettings, ViewportMotion,
		};
		use crate::plot::composition::PlotComposition;
		use crate::plot::core::PlotType;
		use iced::Rectangle;
		use iced::advanced::mouse::Cursor;
		use std::sync::Arc;

		struct Kernel;
		impl PlotKernel for Kernel {
			fn layout(&self, settings: ResolvedPlotSettings) -> PlotLayout {
				PlotLayout::Cartesian {
					x_range: (settings.x_min.unwrap_or(0.0), settings.x_max.unwrap_or(1.0)),
					y_range: (settings.y_min.unwrap_or(0.0), settings.y_max.unwrap_or(1.0)),
					x_axis_type: AxisType::Linear,
					y_axis_type: AxisType::Linear,
					x_temporal_domain: None,
					y_temporal_domain: None,
				}
			}
			fn plot(
				&self,
				_backend: &mut dyn PlotBackend,
				_bounds: Rectangle,
				_transform: &CoordinateTransformer,
				_cursor: Cursor,
				_settings: ResolvedPlotSettings,
			) {
			}
			fn hit(&self, _transform: &CoordinateTransformer, _cursor: Cursor) -> Option<PlotHit> {
				None
			}
		}

		let composition = PlotComposition::single(PlotType::Line);
		let mut predecessor =
			super::NotebookPlotSurface::new(composition.clone(), Arc::new(Kernel));
		let stale = predecessor.viewport_stamp.next();
		predecessor.update(PlotPaneMsg::ViewportStarted(stale));
		assert_eq!(predecessor.viewport_motion, ViewportMotion::Moving);

		let mut replacement = super::NotebookPlotSurface::new(composition, Arc::new(Kernel));
		assert_ne!(replacement.viewport_stamp.incarnation, stale.incarnation);
		let current = replacement.viewport_stamp;
		replacement.update(PlotPaneMsg::ViewportSettled(stale));
		assert_eq!(replacement.viewport_stamp, current);
		assert_eq!(replacement.viewport_motion, ViewportMotion::Settled);

		let changed = current.next();
		replacement.update(PlotPaneMsg::ViewportChanged {
			stamp: changed,
			domains: crate::plot::theme::PlotDomainOverrides {
				x_min: Some(0.25),
				x_max: Some(0.75),
				y_min: Some(0.25),
				y_max: Some(0.75),
			},
			quiet_settle: false,
		});
		assert!(matches!(
			replacement.settings_model.pane_override.domains,
			crate::plot::spec::Override::Set(_)
		));

		let selection_revision = crate::selection::SelectionRevision::ZERO.next();
		assert!(
			replacement
				.begin_selection_rebuild(selection_revision, crate::selection::Predicate::default(),)
				.is_none(),
			"a ready notebook plot schedules no unchanged filter rebuild"
		);
		assert_eq!(replacement.selection_revision, selection_revision);
		assert_eq!(replacement.displayed_selection_revision, selection_revision);
	}

	#[test]
	fn product_0151_ready_table_dedupes_an_unchanged_filter_predicate() {
		let mut table = super::TableArtifact::with_authored_column_types(
			polars::df!("value" => [1_i64]).expect("table frame"),
			crate::gui::table_skin::TableSkin::DEFAULT,
			crate::plot::spec::Override::Inherit,
		);
		let revision = crate::selection::SelectionRevision::ZERO.next();
		assert!(
			table
				.begin_selection_rebuild(revision, crate::selection::Predicate::default())
				.is_none(),
			"a ready table schedules no unchanged filter rebuild"
		);
		assert_eq!(table.selection_revision, revision);
		assert!(!table.selection_pending);
	}

	#[test]
	#[cfg(feature = "toron")]
	fn product_0151_logical_bindings_keep_input_identity_and_republish_tokens() {
		use crate::rune_relation_envelope::{RelationLineage, RelationLineageLiteral};
		use libaryon::core::BufferId;
		use libaryon::uast::projection::MarkdownCellIdentity;

		let artifact = || {
			crate::result_artifact::ResultArtifact::from_polars(std::sync::Arc::new(
				polars::df!("x" => [1_i64]).expect("identity frame"),
			))
		};
		let mut editor = CodeEditor::new("select 1;");
		let query_first = artifact();
		let query_second = artifact();
		editor.bind_result_panel_artifact(&query_first);
		editor.bind_result_panel_artifact(&query_second);
		assert_eq!(
			query_first.publication().input,
			query_second.publication().input
		);
		assert_ne!(
			query_first.publication().token,
			query_second.publication().token
		);

		let cell = MarkdownCellIdentity::Explicit { id: "sales".into() };
		let notebook_first = artifact();
		let notebook_second = artifact();
		editor.bind_notebook_artifact(&cell, &notebook_first);
		editor.bind_notebook_artifact(&cell, &notebook_second);
		assert_eq!(
			notebook_first.publication().input,
			notebook_second.publication().input
		);
		assert_ne!(
			notebook_first.publication().token,
			notebook_second.publication().token
		);

		let buffer = BufferId::new(77);
		let sales = RelationLineage {
			method: "table".into(),
			arguments: vec![RelationLineageLiteral::String("sales".into())],
		};
		let costs = RelationLineage {
			method: "table".into(),
			arguments: vec![RelationLineageLiteral::String("costs".into())],
		};
		let rune_first = artifact();
		let rune_second = artifact();
		let rune_other = artifact();
		editor.bind_rune_artifact(buffer, Some(&sales), &rune_first);
		editor.bind_rune_artifact(buffer, Some(&sales), &rune_second);
		editor.bind_rune_artifact(buffer, Some(&costs), &rune_other);
		assert_eq!(
			rune_first.publication().input,
			rune_second.publication().input
		);
		assert_ne!(
			rune_first.publication().token,
			rune_second.publication().token
		);
		assert_ne!(
			rune_first.publication().input,
			rune_other.publication().input
		);

		let dynamic = artifact();
		editor.bind_rune_artifact(buffer, None, &dynamic);
		assert!(!dynamic.input_identity_is_bound());
	}
}
