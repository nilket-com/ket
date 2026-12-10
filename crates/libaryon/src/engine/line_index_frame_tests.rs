//! ADR 0014's decisive control: a line-index sidecar save parked by a test must not hold back
//! the frame of a command issued after the save began.

use crate::engine::protocol::EditorCommand;
use crate::engine::settings::EngineSettings;
use crate::engine::test_support::temp_test_path;
use crate::engine::viewport_channel::ViewportReceiver;
use crate::engine::{EngineConfig, EngineHandle};
use crate::svp::backing_store::BackingIdentity;
use crate::svp::line_index::{SparseLineIndex, cache_path_for_backing};
use crate::svp::line_index_save_gate::park;
use crate::uast::Viewport;
use std::time::{Duration, Instant};

struct Observation {
	/// The command's settled frame arrived while the save was parked.
	while_parked: bool,
	/// It arrived by the end, after the release at the latest.
	by_the_end: bool,
	saves_before_release: usize,
}

fn received_within(
	rx_view: &ViewportReceiver,
	window: Duration,
	settled: impl Fn(&Viewport) -> bool,
) -> bool {
	let deadline = Instant::now() + window;
	while let Some(left) = deadline.checked_duration_since(Instant::now()) {
		match rx_view.recv_timeout(left) {
			Ok(view) if settled(&view) => return true,
			Ok(_) => {}
			Err(_) => return false,
		}
	}
	false
}

/// Opens a file whose sidecar is absent, parks its first sidecar save, and once the save has
/// begun issues `SetWrap` to the opposite of the default: a settled frame showing it can only
/// come from that command, whatever the file's hydration. It watches for that frame for
/// `parked_window` before releasing the save; the sidecar must then load validated.
///
/// The engine is a real `EngineHandle`, whose resolver bridge wakes the run loop when the cold
/// scan completes, so the inflation that triggers the save is rendered without help.
fn observe_a_command_while_the_save_is_parked(name: &str, parked_window: Duration) -> Observation {
	let path = temp_test_path(name);
	std::fs::write(&path, "parked line one\nsecond line\n").expect("write scratch file");
	let sidecar = cache_path_for_backing(&path);
	let _ = std::fs::remove_file(&sidecar);
	assert!(!sidecar.exists(), "the control starts without a sidecar");
	let gate = park(sidecar.clone());
	let mut engine = EngineHandle::spawn(EngineConfig {
		persistent_history: false,
		..EngineConfig::default()
	});
	let tx_cmd = engine.command_sender();
	let rx_view = engine.take_viewports().expect("viewport stream");
	tx_cmd
		.send(EditorCommand::LoadFile(path.to_string_lossy().into_owned()))
		.expect("load file");
	assert!(
		gate.wait_entered(Duration::from_secs(30)),
		"the sidecar save never began"
	);

	// Only frames produced after the save parked are considered.
	while rx_view.try_recv().is_ok() {}
	let wrapped = !EngineSettings::default().wrap_enabled;
	tx_cmd
		.send(EditorCommand::SetWrap(wrapped))
		.expect("set wrap");
	tx_cmd.refresh_for_test().expect("refresh");
	let settled = |view: &Viewport| !view.busy && view.wrap_enabled == wrapped;
	let while_parked = received_within(&rx_view, parked_window, settled);
	let saves_before_release = gate.saves_completed();
	gate.release();
	let by_the_end = while_parked || received_within(&rx_view, Duration::from_secs(10), settled);

	assert!(
		gate.wait_saved(Duration::from_secs(30)),
		"the released save never finished"
	);
	let identity = BackingIdentity::for_path(&path).expect("backing identity");
	SparseLineIndex::load_validated(&sidecar, identity).expect("a validated sidecar");
	engine.shutdown().expect("engine thread");
	drop(gate);
	let _ = std::fs::remove_file(&sidecar);
	let _ = std::fs::remove_file(&path);
	Observation {
		while_parked,
		by_the_end,
		saves_before_release,
	}
}

#[test]
fn a_parked_line_index_save_does_not_hold_back_the_next_frame() {
	let seen = observe_a_command_while_the_save_is_parked(
		"line-index-parked-green",
		Duration::from_secs(10),
	);
	assert_eq!(seen.saves_before_release, 0, "the save stayed parked");
	assert!(
		seen.while_parked,
		"the command's frame was held back by the parked save"
	);
	assert!(seen.by_the_end);
}
