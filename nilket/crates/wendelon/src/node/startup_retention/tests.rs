use super::{HRFT_MAGIC, NodeBootstrapConfig, WendelonNode};
use crate::consensus::decision_mode::DecisionMode;
use crate::metrics::observability::{ReadinessReporter, ReadinessSnapshot};
use crate::network::decision_proposals::DecisionProposals;
use crate::test_support::TestDir;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;
use tokio::time::Instant;

const STARTUP_BOUND: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);

struct RetentionHold(Arc<DecisionProposals>);

impl RetentionHold {
	fn is_armed(&self) -> bool {
		self.0.retention_bind_paused.load(Ordering::Acquire)
	}

	fn release(&self) {
		self.0.retention_bind_paused.store(false, Ordering::Release);
	}
}

impl Drop for RetentionHold {
	fn drop(&mut self) {
		self.release();
	}
}

#[derive(Debug)]
enum StartupWaitError {
	Unexpected(Option<String>),
	Deadline(Box<ReadinessSnapshot>),
}

impl StartupWaitError {
	fn fail(self) -> ! {
		match self {
			Self::Unexpected(reason) => panic!("unexpected readiness {reason:?}"),
			Self::Deadline(snapshot) => panic!("never ready: {snapshot:?}"),
		}
	}
}

fn startup_transient(reason: Option<&str>) -> bool {
	matches!(
		reason,
		Some(
			"CertifiedBaseUnvalidated"
				| "DecisionSignerUnbound"
				// Wendelon ADR 0121 D1: the maintenance pass still owes the retention bind.
				| "RetentionUnbound"
				| "IncarnationNotCurrent"
				| "PrimaryRangeNotLeased"
		)
	)
}

async fn wait_until_ready(
	node: &WendelonNode,
	budget: Duration,
	mut observe_retention_unbound: impl FnMut(bool),
) -> Result<(), StartupWaitError> {
	let deadline = Instant::now() + budget;
	loop {
		let snapshot = node.readiness_reporter().snapshot().await;
		if snapshot.is_ready() {
			return Ok(());
		}
		let reason = snapshot.degraded_reason.as_deref();
		let transient = startup_transient(reason);
		let in_time = Instant::now() < deadline;
		if reason == Some("RetentionUnbound") {
			observe_retention_unbound(transient && in_time);
		}
		if !transient {
			return Err(StartupWaitError::Unexpected(snapshot.degraded_reason));
		}
		if !in_time {
			return Err(StartupWaitError::Deadline(Box::new(snapshot)));
		}
		tokio::time::sleep(POLL_INTERVAL).await;
	}
}

fn startup_config(dir: &TestDir, hold_retention: bool) -> NodeBootstrapConfig {
	let mut cfg = NodeBootstrapConfig::dev(7004, dir.to_path_buf(), "127.0.0.1:0".into());
	cfg.decision_mode = DecisionMode::ParentDecisions;
	cfg.hold_retention_at_start_for_test = hold_retention;
	super::provision_formation_intent(&cfg.data_dir).unwrap();
	cfg
}

pub(super) async fn assert_startup_surfaces(hold_retention: bool) {
	let tag = if hold_retention {
		"wendelon-bootstrap-node-parent-decisions-held-retention"
	} else {
		"wendelon-bootstrap-node-parent-decisions"
	};
	let dir = TestDir::new(tag);
	let mut cfg = startup_config(&dir, hold_retention);
	let node = WendelonNode::bootstrap_single_node(cfg.clone())
		.await
		.unwrap();
	let hold =
		hold_retention.then(|| RetentionHold(node.data_server.decision_proposals_for_test()));
	let mut witnessed = false;
	let mut released = false;
	let ready = wait_until_ready(&node, STARTUP_BOUND, |accepted| {
		if let Some(hold) = &hold
			&& hold.is_armed()
			&& !witnessed
		{
			witnessed = true;
			println!("ADR0144 premise: degraded RetentionUnbound while the bind was skipped");
			if accepted {
				hold.release();
				released = true;
				println!("ADR0144 release: the readiness wait accepted RetentionUnbound");
			}
		}
	})
	.await;
	if let Err(error) = ready {
		node.shutdown().await.unwrap();
		error.fail();
	}
	if hold_retention {
		if !released {
			node.shutdown().await.unwrap();
			panic!("ready before the readiness wait observed and released the retention hold");
		}
		println!("ADR0144 ready: the node reached Ready after the release");
	}
	drop(hold);
	cfg.hold_retention_at_start_for_test = false;

	// ADR 0700: no CDC heartbeat producer runs in this mode.
	assert!(node.handles.cdc_locality_heartbeat.is_finished());
	let refuse = |msg_type: u8, version: u8| {
		use crate::network::tls::ActorIdentity;
		let router = node.router.clone();
		async move {
			let local = crate::schema::NodeId {
				id: 7004,
				_reserved: 0,
			};
			let context = crate::network::server::RequestContext {
				remote: Some(local),
				actor: ActorIdentity::data_node(local),
			};
			let frame = crate::network::core::HrftFrame {
				header: crate::schema::FrameHeader {
					magic: HRFT_MAGIC,
					version,
					msg_type,
					flags: 0,
					stream_id: 1,
					meta_len: 0,
					arrow_len: 0,
					trailing_len: 0,
				},
				meta: crate::network::pool::PooledBuf::orphan(Vec::new()),
				arrow_payload: None,
				trailing: None,
			};
			crate::network::server::HrftService::handle_frame(&*router, context, frame)
				.await
				.err()
				.map(|error| error.kind())
		}
	};
	// Surfaces outside the checkpoint are refused at dispatch, by a real
	// frame through the router; a served one passes the restriction (this
	// empty frame then fails on its own terms, not as Unsupported).
	assert_eq!(
		refuse(crate::schema::MsgType::BULK_WRITE_REQ.0, 1).await,
		Some(std::io::ErrorKind::Unsupported),
	);
	assert_eq!(
		refuse(crate::schema::MsgType::COUNTER_ADD_REQ.0, 1).await,
		Some(std::io::ErrorKind::Unsupported),
	);
	assert_ne!(
		refuse(crate::schema::MsgType::READ_REQ.0, 1).await,
		Some(std::io::ErrorKind::Unsupported),
	);
	// A Raft frame on the other authority's envelope is refused before decode.
	assert_eq!(
		refuse(crate::schema::MsgType::VOTE_REQ.0, 1).await,
		Some(std::io::ErrorKind::PermissionDenied),
	);
	// The other envelope on a non-Raft frame is refused where frames are read,
	// which these in-memory frames skip: `decision_mode::tests` covers it.
	node.shutdown().await.unwrap();

	// Its own authority reopens it. The other is refused, leaving it usable.
	let mut other = cfg.clone();
	other.decision_mode = DecisionMode::Today;
	assert!(WendelonNode::bootstrap_single_node(other).await.is_err());
	let node = WendelonNode::bootstrap_single_node(cfg.clone())
		.await
		.unwrap();
	node.shutdown().await.unwrap();

	// A store with data whose marker has gone is never adopted, by either
	// authority. The interrupted-creation state, which holds only the first
	// control-log record, is covered where admission and the log store are tested.
	std::fs::remove_file(dir.join("PARENT_DECISIONS")).unwrap();
	let mut today = cfg.clone();
	today.decision_mode = DecisionMode::Today;
	assert!(WendelonNode::bootstrap_single_node(today).await.is_err());
	assert!(
		WendelonNode::bootstrap_single_node(cfg.clone())
			.await
			.is_err()
	);
	assert!(!dir.join("PARENT_DECISIONS").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_parent_decisions_startup_waits_through_unbound_retention() {
	assert_startup_surfaces(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_parent_decisions_startup_deadline_expires_while_retention_remains_unbound() {
	let dir = TestDir::new("wendelon-bootstrap-node-parent-decisions-retention-deadline");
	let node = WendelonNode::bootstrap_single_node(startup_config(&dir, true))
		.await
		.unwrap();
	let hold = RetentionHold(node.data_server.decision_proposals_for_test());
	let premise = tokio::time::timeout(STARTUP_BOUND, async {
		loop {
			let snapshot = node.readiness_reporter().snapshot().await;
			let reason = snapshot.degraded_reason.as_deref();
			if reason == Some("RetentionUnbound") {
				return Ok(());
			}
			if !startup_transient(reason) {
				return Err(Box::new(snapshot));
			}
			tokio::time::sleep(POLL_INTERVAL).await;
		}
	})
	.await;
	if !matches!(&premise, Ok(Ok(()))) || !hold.is_armed() {
		node.shutdown().await.unwrap();
		panic!("deadline control did not witness the held RetentionUnbound premise: {premise:?}");
	}
	println!("ADR0144 deadline premise: degraded RetentionUnbound before the shortened budget");

	// Only this second wait charges the shortened budget. Bootstrap and the premise
	// observation above have a separate startup budget.
	let outcome = tokio::time::timeout(
		STARTUP_BOUND,
		wait_until_ready(&node, Duration::from_millis(250), |_| {}),
	)
	.await;
	let still_armed = hold.is_armed();
	node.shutdown().await.unwrap();
	assert!(
		still_armed,
		"the deadline control released the retention hold"
	);
	match outcome {
		Ok(Err(StartupWaitError::Deadline(snapshot)))
			if snapshot.degraded_reason.as_deref() == Some("RetentionUnbound") =>
		{
			println!("ADR0144 deadline: never ready while RetentionUnbound");
		}
		other => panic!("expected the readiness deadline while retention was held: {other:?}"),
	}
}
