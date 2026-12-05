//! Test-only (Codex 01a239fe, 01a23a20): one table query's observations, owned by the test
//! invocation that armed them.
//!
//! [`capture`] arms a recorder for one invocation's serving and reading futures (joined in
//! one task) and returns it with the invocation's result. Nothing outside that scope is
//! recorded, and nothing is kept after the invocation: a cancelled or failed invocation drops
//! its recorder with it. A cause is attributed only when exactly one server terminal was
//! observed and it agrees with what the client received; anything else is unknown, with the
//! branch observations kept as observations.

use crate::schema::{ReadStatus, TableQueryRequestId};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// The bound on one invocation's observations.
const MAX_OBSERVATIONS: usize = 256;

/// Which response the server wrote as the statement's terminal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResponsePath {
	AuthorizationFailed,
	AdmissionRefused,
	IntegrityAtStart,
	CancelledBeforeStart,
	IntegrityAfterPlanError,
	PlanError,
	IntegrityAfterPlan,
	Planned,
}

/// What one table query met, in order. The observation-only fields are read through `Debug`.
#[derive(Clone, Debug)]
#[allow(
	dead_code,
	reason = "observation fields are read through Debug in reports"
)]
pub(crate) enum Observation {
	AdmissionRefused {
		status: ReadStatus,
		reason: String,
	},
	CutOverridden,
	Cut(String),
	ActivationLag {
		k: u64,
		committed: u64,
		active: u64,
	},
	ActivationAdmitted {
		k: u64,
	},
	/// A `ReadRefusal` answered by its caller's line.
	Refusal {
		line: u32,
		refusal: String,
	},
	PlanError {
		kind: String,
		text: String,
	},
	TerminalReadCheck {
		error: String,
	},
	/// One of the query's two clocks expired (stall-site diagnostic). `site` is the
	/// caller of `QueryClocks::expired` or `QueryClocks::bound`; `since_progress_ms` is
	/// the time elapsed since the last progress mark; `limit_ms` is the timeout a timed
	/// operation actually ran under. The slab and tier are not known to the clocks.
	ClockExpired {
		site: String,
		check: ExpiryCheck,
		status: ReadStatus,
		clock: ExpiredClock,
		since_progress_ms: u128,
		progress_marks: u64,
		limit_ms: Option<u128>,
	},
	/// The terminal the server is about to write: its path, its status, the plan's status
	/// (planned path only) and the batches written before it.
	Sent {
		path: ResponsePath,
		status: ReadStatus,
		plan_status: Option<ReadStatus>,
		batches: usize,
	},
}

/// How an expired clock was seen: the between-unit poll, or a timed operation's timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExpiryCheck {
	Polled,
	TimedOperation,
}

/// Which of the two clocks expired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExpiredClock {
	CallerDeadline,
	StallSinceProgress,
}

/// What the client side of the invocation received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClientTerminal {
	pub(crate) served: Result<(), String>,
	pub(crate) status: Option<ReadStatus>,
	pub(crate) batches: usize,
}

/// A one-shot barrier in the server task for one real export attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum QueryPoint {
	AfterCut,
	AfterFirstBatch,
}

pub(crate) struct QueryHold {
	pub(crate) at: QueryPoint,
	pub(crate) reached: tokio::sync::oneshot::Sender<()>,
	pub(crate) release: tokio::sync::oneshot::Receiver<()>,
}

/// Only the server executing the matching request inherits this scope.
pub(crate) async fn pause_at(point: QueryPoint) {
	let hold = ARMED.try_with(|watch| {
		let mut hold = watch.hold.lock().unwrap();
		if hold.as_ref().is_some_and(|hold| hold.at == point) {
			hold.take()
		} else {
			None
		}
	});
	if let Ok(Some(hold)) = hold {
		let _ = hold.reached.send(());
		let _ = hold.release.await;
	}
}

impl crate::network::data_server::WendelonDataServer {
	pub(crate) fn watch_query_attempt(
		&self,
		id: TableQueryRequestId,
		hold: Option<QueryHold>,
	) -> Arc<TableQueryCapture> {
		let record = Arc::new(TableQueryCapture::new(self.local_node.id, id));
		*record.hold.lock().unwrap() = hold;
		let mut watches = self.decisions.watched_queries.lock().unwrap();
		watches.retain(|watch| watch.strong_count() != 0);
		assert!(watches.len() < 64, "too many explicitly watched queries");
		watches.push(Arc::downgrade(&record));
		record
	}

	pub(crate) fn watched_attempt(
		&self,
		id: TableQueryRequestId,
	) -> Option<Arc<TableQueryCapture>> {
		self.decisions
			.watched_queries
			.lock()
			.unwrap()
			.iter()
			.filter_map(std::sync::Weak::upgrade)
			.find(|watch| watch.request_id == id && watch.node == self.local_node.id)
	}
}

/// One armed invocation's record.
pub(crate) struct TableQueryCapture {
	override_next_cut: AtomicBool,
	hold: Mutex<Option<QueryHold>>,
	node: u32,
	request_id: TableQueryRequestId,
	observations: Mutex<Vec<(u64, Observation)>>,
	foreign: Mutex<u64>,
	overflow: Mutex<u64>,
	client: Mutex<Option<ClientTerminal>>,
}

tokio::task_local! {
	static ARMED: Arc<TableQueryCapture>;
}

fn unix_ms() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map_or(0, |since| since.as_millis() as u64)
}

impl TableQueryCapture {
	pub(crate) fn new(node: u32, request_id: TableQueryRequestId) -> Self {
		Self {
			node,
			request_id,
			override_next_cut: AtomicBool::new(false),
			hold: Mutex::new(None),
			observations: Mutex::new(Vec::new()),
			foreign: Mutex::new(0),
			overflow: Mutex::new(0),
			client: Mutex::new(None),
		}
	}

	fn push(&self, observation: Observation) {
		let mut observations = self.observations.lock().unwrap();
		if observations.len() >= MAX_OBSERVATIONS {
			*self.overflow.lock().unwrap() += 1;
			return;
		}
		observations.push((unix_ms(), observation));
	}

	pub(crate) fn observations(&self) -> Vec<Observation> {
		self.observations
			.lock()
			.unwrap()
			.iter()
			.map(|(_, observation)| observation.clone())
			.collect()
	}

	pub(crate) fn client(&self) -> Option<ClientTerminal> {
		self.client.lock().unwrap().clone()
	}

	pub(crate) fn attribution(&self) -> Attribution {
		if *self.foreign.lock().unwrap() > 0 {
			return Attribution::Unknown("a different request was observed in this scope".into());
		}
		if *self.overflow.lock().unwrap() > 0 {
			return Attribution::Unknown("observations past the bound were dropped".into());
		}
		attribute(&self.observations(), self.client().as_ref())
	}

	pub(crate) async fn serve<T>(self: Arc<Self>, f: impl std::future::Future<Output = T>) -> T {
		ARMED.scope(self, f).await
	}

	pub(crate) fn terminal_for(&self, status: ReadStatus, batches: usize) -> Option<String> {
		if *self.foreign.lock().unwrap() != 0 || *self.overflow.lock().unwrap() != 0 {
			return None;
		}
		let observations = self.observations();
		match attribute_status(&observations, status, batches) {
			Attribution::Cause { path, by } => Some(format!("{path:?}: {by}")),
			Attribution::Answered(_) => Some("OK".to_string()),
			Attribution::Unknown(_) => None,
		}
	}

	pub(crate) fn arm_leaderless_cut(&self) {
		self.override_next_cut.store(true, Ordering::Relaxed);
	}

	pub(crate) fn cut_was_overridden(&self) -> bool {
		self.observations()
			.iter()
			.any(|o| matches!(o, Observation::CutOverridden))
	}

	/// Only the complete pre-acquisition refusal witnessed in S1c qualifies.
	/// The real control additionally requires the injection receipt on its first attempt.
	pub(crate) fn refused_at_leaderless_cut(&self, require_override: bool) -> bool {
		let observations = self.observations();
		let sequence = match (require_override, observations.as_slice()) {
			(true, [Observation::CutOverridden, rest @ ..]) => rest,
			(false, sequence) => sequence,
			_ => return false,
		};
		matches!(sequence, [
			Observation::Cut(cut),
			Observation::Refusal { refusal, .. },
			Observation::Sent { path: ResponsePath::Planned, status: ReadStatus::BACKPRESSURED, plan_status: Some(ReadStatus::BACKPRESSURED), batches: 0 }
		] if cut == r#"Indeterminate("has to forward request to: None, None")"# && refusal == r#"Transient("no cut")"#)
			&& self.client()
				== Some(ClientTerminal {
					served: Ok(()),
					status: Some(ReadStatus::BACKPRESSURED),
					batches: 0,
				}) && matches!(self.attribution(), Attribution::Cause { path: ResponsePath::Planned, by } if by.ends_with(r#" Transient("no cut")"#))
	}

	/// An invalid projection ends the plan before the read cut. This branch
	/// sends a terminal without recording a ReadRefusal.
	pub(crate) fn rejected_invalid_program_before_cut(&self) -> bool {
		matches!(
			self.observations().as_slice(),
			[Observation::Sent {
				path: ResponsePath::Planned,
				status: ReadStatus::QUERY_INVALID_PROGRAM,
				plan_status: Some(ReadStatus::QUERY_INVALID_PROGRAM),
				batches: 0,
			}]
		) && *self.foreign.lock().unwrap() == 0
			&& *self.overflow.lock().unwrap() == 0
			&& self.client()
				== Some(ClientTerminal {
					served: Ok(()),
					status: Some(ReadStatus::QUERY_INVALID_PROGRAM),
					batches: 0,
				})
	}

	pub(crate) fn admission_refused_because(&self, reason: &str) -> bool {
		self.attribution()
			== Attribution::Cause {
				path: ResponsePath::AdmissionRefused,
				by: format!(
					"{:?}: read admission refused: {reason}",
					ReadStatus::BACKPRESSURED
				),
			}
	}

	/// For a failure message.
	pub(crate) fn report(&self) -> String {
		let mut out = format!(
			"\nTABLE-QUERY-CAPTURE node {} request {:?}:",
			self.node, self.request_id
		);
		for (at_ms, observation) in self.observations.lock().unwrap().iter() {
			out.push_str(&format!("\n  {at_ms} ms {observation:?}"));
		}
		out.push_str(&format!("\n  client: {:?}", self.client()));
		out.push_str(&format!("\n  attribution: {:?}", self.attribution()));
		out
	}
}

/// K7 changes the cut only in the armed request's task and only after its ordinary
/// read barrier succeeded. The reader still constructs and sends the real terminal.
pub(crate) fn apply_cut_override(
	node: u32,
	id: TableQueryRequestId,
	cut: crate::network::decision_proposals::CutResponse,
) -> crate::network::decision_proposals::CutResponse {
	use crate::network::decision_proposals::CutResponse;
	if matches!(cut, CutResponse::Cut(_))
		&& ARMED
			.try_with(|watch| {
				if watch.node == node
					&& watch.request_id == id
					&& watch.override_next_cut.swap(false, Ordering::Relaxed)
				{
					watch.push(Observation::CutOverridden);
					true
				} else {
					false
				}
			})
			.unwrap_or(false)
	{
		CutResponse::Indeterminate("has to forward request to: None, None".into())
	} else {
		cut
	}
}

/// Whether the current task serves an armed invocation.
pub(crate) fn armed() -> bool {
	ARMED.try_with(|_| ()).is_ok()
}

/// Records an observation of the armed invocation, if any.
pub(crate) fn observe(make: impl FnOnce() -> Observation) {
	let _ = ARMED.try_with(|capture| capture.push(make()));
}

/// Records an observation of the request `(node, request_id)`, if it is the armed one.
pub(crate) fn observe_request(
	node: u32,
	request_id: TableQueryRequestId,
	make: impl FnOnce() -> Observation,
) {
	let _ = ARMED.try_with(|capture| {
		if capture.node == node && capture.request_id == request_id {
			capture.push(make());
		} else {
			*capture.foreign.lock().unwrap() += 1;
		}
	});
}

/// The root's TABLE_QUERY authorization terminal: its AUTHORIZATION_FAILED answer.
pub(crate) fn authorization_failed(
	server: &crate::network::data_server::WendelonDataServer,
	meta: &crate::schema::TableQueryRequestMeta,
) {
	observe_request(server.local_node.id, meta.request_id, || {
		Observation::Sent {
			path: ResponsePath::AuthorizationFailed,
			status: ReadStatus::AUTHORIZATION_FAILED,
			plan_status: None,
			batches: 0,
		}
	});
}

/// The root's TABLE_QUERY admission terminal: the refusal and the answer it sends.
pub(crate) fn admission_refused(
	server: &crate::network::data_server::WendelonDataServer,
	meta: &crate::schema::TableQueryRequestMeta,
	status: ReadStatus,
	reason: &str,
) {
	let node = server.local_node.id;
	observe_request(node, meta.request_id, || Observation::AdmissionRefused {
		status,
		reason: reason.to_owned(),
	});
	observe_request(node, meta.request_id, || Observation::Sent {
		path: ResponsePath::AdmissionRefused,
		status,
		plan_status: None,
		batches: 0,
	});
}

/// Runs `invocation` for `(node, request_id)` with a recorder armed for it alone.
pub(crate) async fn capture<T>(
	server: &crate::network::data_server::WendelonDataServer,
	request_id: TableQueryRequestId,
	invocation: impl std::future::Future<Output = std::io::Result<T>>,
	client: impl FnOnce(&T) -> (Option<ReadStatus>, usize),
) -> (std::io::Result<T>, Arc<TableQueryCapture>) {
	let armed = server
		.watched_attempt(request_id)
		.unwrap_or_else(|| Arc::new(TableQueryCapture::new(server.local_node.id, request_id)));
	let result = ARMED.scope(armed.clone(), invocation).await;
	let terminal = match &result {
		Ok(answer) => {
			let (status, batches) = client(answer);
			ClientTerminal {
				served: Ok(()),
				status,
				batches,
			}
		}
		Err(error) => ClientTerminal {
			served: Err(error.to_string()),
			status: None,
			batches: 0,
		},
	};
	*armed.client.lock().unwrap() = Some(terminal);
	(result, armed)
}

/// What answered one invocation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Attribution {
	/// A success terminal, consistent on both sides.
	Answered(ReadStatus),
	/// A refusal, by the server path that wrote it and what that path observed.
	Cause { path: ResponsePath, by: String },
	/// No single consistent account.
	Unknown(String),
}

/// The account of one invocation from its observations and its client terminal.
pub(crate) fn attribute(
	observations: &[Observation],
	client: Option<&ClientTerminal>,
) -> Attribution {
	use Attribution::Unknown;
	let Some(client) = client else {
		return Unknown("no client terminal: the invocation did not complete".into());
	};
	if let Err(error) = &client.served {
		return Unknown(format!("the serving side failed: {error}"));
	}
	let Some(status) = client.status else {
		return Unknown("the client received no terminal".into());
	};
	attribute_status(observations, status, client.batches)
}

fn attribute_status(
	observations: &[Observation],
	status: ReadStatus,
	batches: usize,
) -> Attribution {
	use Attribution::{Answered, Cause, Unknown};
	let sent: Vec<_> = observations
		.iter()
		.filter_map(|observation| match observation {
			Observation::Sent {
				path,
				status,
				plan_status,
				batches,
			} => Some((*path, *status, *plan_status, *batches)),
			_ => None,
		})
		.collect();
	let (path, sent_status, plan_status, sent_batches) = match sent.as_slice() {
		[one] => *one,
		[] => return Unknown("no server terminal observed".into()),
		many => return Unknown(format!("{} server terminals observed", many.len())),
	};
	if sent_status != status || sent_batches != batches {
		return Unknown(format!(
			"inconsistent: the server wrote {sent_status:?} after {sent_batches} batches, the \
			 client received {status:?} after {}",
			batches
		));
	}
	if status == ReadStatus::OK {
		return Answered(status);
	}
	let only = |pick: &dyn Fn(&Observation) -> Option<String>, what: &str| {
		let found: Vec<String> = observations.iter().filter_map(pick).collect();
		match found.as_slice() {
			[one] => Cause {
				path,
				by: one.clone(),
			},
			[] => Unknown(format!(
				"{path:?} wrote {status:?}, but no {what} was observed"
			)),
			many => Unknown(format!(
				"{path:?} wrote {status:?}; {} {what}s observed",
				many.len()
			)),
		}
	};
	match path {
		ResponsePath::AdmissionRefused => only(
			&|observation| match observation {
				Observation::AdmissionRefused { status, reason } => {
					Some(format!("{status:?}: {reason}"))
				}
				_ => None,
			},
			"admission refusal",
		),
		ResponsePath::PlanError => only(
			&|observation| match observation {
				Observation::PlanError { kind, text } => Some(format!("{kind}: {text}")),
				_ => None,
			},
			"plan error",
		),
		ResponsePath::Planned if plan_status != Some(status) => only(
			&|observation| match observation {
				Observation::TerminalReadCheck { error } => Some(error.clone()),
				_ => None,
			},
			"terminal read check",
		),
		// Stall-site diagnostic: a clock's status is attributed to the one expiry of that
		// status observed in this invocation before its terminal, and only when no reader
		// refusal competes with it; with no such expiry, the account is as before.
		ResponsePath::Planned
			if observations.iter().any(|observation| {
				matches!(observation, Observation::ClockExpired { status: expired, .. } if *expired == status)
			}) =>
		{
			clock_expiry_cause(observations, status, path)
		}
		ResponsePath::Planned => only(
			&|observation| match observation {
				Observation::Refusal { line, refusal } => {
					Some(format!("reader.rs:{line} {refusal}"))
				}
				_ => None,
			},
			"refusal",
		),
		path => Cause {
			path,
			by: format!("{path:?}"),
		},
	}
}

/// Stall-site diagnostic: the cause of a planned terminal of a clock's `status`. An expiry
/// observed after the terminal, a second expiry, or a reader refusal in the same invocation
/// leaves the account Unknown.
fn clock_expiry_cause(
	observations: &[Observation],
	status: ReadStatus,
	path: ResponsePath,
) -> Attribution {
	use Attribution::{Cause, Unknown};
	let sent_at = observations
		.iter()
		.position(|observation| matches!(observation, Observation::Sent { .. }));
	let expiries: Vec<(usize, String)> = observations
		.iter()
		.enumerate()
		.filter_map(|(at, observation)| match observation {
			Observation::ClockExpired {
				site,
				check,
				status: expired,
				clock,
				since_progress_ms,
				progress_marks,
				limit_ms,
			} if *expired == status => Some((
				at,
				format!(
					"{check:?} at {site}, {clock:?}, {since_progress_ms} ms elapsed since the last \
					 progress mark, {progress_marks} progress marks{}",
					limit_ms.map_or(String::new(), |limit| format!(", limit {limit} ms"))
				),
			)),
			_ => None,
		})
		.collect();
	let refusals = observations
		.iter()
		.filter(|observation| matches!(observation, Observation::Refusal { .. }))
		.count();
	if refusals > 0 {
		return Unknown(format!(
			"{path:?} wrote {status:?}; {} clock expiries and {refusals} refusals compete",
			expiries.len()
		));
	}
	match (expiries.as_slice(), sent_at) {
		([(at, by)], Some(sent)) if *at < sent => Cause {
			path,
			by: by.clone(),
		},
		([(at, _)], _) => Unknown(format!(
			"{path:?} wrote {status:?}, but its only clock expiry (observation {at}) was not \
			 observed before the terminal"
		)),
		(many, _) => Unknown(format!(
			"{path:?} wrote {status:?}; {} clock expiries observed",
			many.len()
		)),
	}
}

#[test]
fn the_capture_attributes_only_a_consistent_terminal() {
	use Attribution::{Answered, Cause, Unknown};
	let backpressured = ReadStatus::BACKPRESSURED;
	let client = |status: Option<ReadStatus>, batches| ClientTerminal {
		served: Ok(()),
		status,
		batches,
	};
	let sent = |path, status, plan_status, batches| Observation::Sent {
		path,
		status,
		plan_status,
		batches,
	};
	let refusal = Observation::Refusal {
		line: 7,
		refusal: "Transient(\"x\")".into(),
	};
	let planned = sent(ResponsePath::Planned, backpressured, Some(backpressured), 0);
	let unknown = |attribution: Attribution| matches!(attribution, Unknown(_));

	// The consistent cases.
	assert_eq!(
		attribute(
			&[refusal.clone(), planned.clone()],
			Some(&client(Some(backpressured), 0))
		),
		Cause {
			path: ResponsePath::Planned,
			by: "reader.rs:7 Transient(\"x\")".into()
		}
	);
	assert_eq!(
		attribute(
			&[
				Observation::TerminalReadCheck {
					error: "lost".into()
				},
				sent(
					ResponsePath::Planned,
					backpressured,
					Some(ReadStatus::OK),
					2
				)
			],
			Some(&client(Some(backpressured), 2))
		),
		Cause {
			path: ResponsePath::Planned,
			by: "lost".into()
		}
	);
	assert_eq!(
		attribute(
			&[
				Observation::AdmissionRefused {
					status: backpressured,
					reason: "saturated".into()
				},
				sent(ResponsePath::AdmissionRefused, backpressured, None, 0)
			],
			Some(&client(Some(backpressured), 0))
		),
		Cause {
			path: ResponsePath::AdmissionRefused,
			by: format!("{backpressured:?}: saturated")
		}
	);
	assert_eq!(
		attribute(
			&[sent(
				ResponsePath::Planned,
				ReadStatus::OK,
				Some(ReadStatus::OK),
				1
			)],
			Some(&client(Some(ReadStatus::OK), 1))
		),
		Answered(ReadStatus::OK)
	);

	// Missing or inconsistent terminals, and unobserved or ambiguous branches.
	assert!(unknown(attribute(
		&[refusal.clone(), planned.clone()],
		None
	)));
	assert!(unknown(attribute(
		&[refusal.clone(), planned.clone()],
		Some(&ClientTerminal {
			served: Err("transport".into()),
			status: None,
			batches: 0
		})
	)));
	assert!(unknown(attribute(
		&[refusal.clone(), planned.clone()],
		Some(&client(None, 0))
	)));
	assert!(unknown(attribute(
		&[refusal.clone(), planned.clone()],
		Some(&client(Some(ReadStatus::OK), 0))
	)));
	assert!(unknown(attribute(
		&[refusal.clone(), planned.clone()],
		Some(&client(Some(backpressured), 1))
	)));
	assert!(unknown(attribute(
		std::slice::from_ref(&refusal),
		Some(&client(Some(backpressured), 0))
	)));
	assert!(unknown(attribute(
		&[refusal.clone(), planned.clone(), planned.clone()],
		Some(&client(Some(backpressured), 0))
	)));
	assert!(unknown(attribute(
		std::slice::from_ref(&planned),
		Some(&client(Some(backpressured), 0))
	)));
	assert!(unknown(attribute(
		&[refusal.clone(), refusal.clone(), planned.clone()],
		Some(&client(Some(backpressured), 0))
	)));
}

#[test]
fn only_the_sealed_leaderless_cut_permits_a_fresh_completed_query() {
	use Observation::*;
	use ReadStatus as S;
	let cut = Cut(r#"Indeterminate("has to forward request to: None, None")"#.into());
	let refusal = Refusal {
		line: 1218,
		refusal: r#"Transient("no cut")"#.into(),
	};
	let sent = |path, status, batches| Sent {
		path,
		status,
		plan_status: Some(status),
		batches,
	};
	let planned = sent(ResponsePath::Planned, S::BACKPRESSURED, 0);
	let client = ClientTerminal {
		served: Ok(()),
		status: Some(S::BACKPRESSURED),
		batches: 0,
	};
	let record = |observations: Vec<Observation>, client: Option<ClientTerminal>| {
		let c = TableQueryCapture::new(41, TableQueryRequestId::from_u128(1));
		for o in observations {
			c.push(o);
		}
		*c.client.lock().unwrap() = client;
		c
	};
	let exact = vec![cut.clone(), refusal.clone(), planned.clone()];
	let c = record(exact.clone(), Some(client.clone()));
	assert!(c.refused_at_leaderless_cut(false));
	assert!(!c.refused_at_leaderless_cut(true));
	for flag in [&c.foreign, &c.overflow] {
		*flag.lock().unwrap() = 1;
		assert!(!c.refused_at_leaderless_cut(false));
		*flag.lock().unwrap() = 0;
	}
	let marked = record(
		[vec![CutOverridden], exact.clone()].concat(),
		Some(client.clone()),
	);
	assert!(!marked.refused_at_leaderless_cut(false));
	assert!(marked.refused_at_leaderless_cut(true));
	for other in [
		r#"Indeterminate("incorrect response frame")"#,
		r#"Indeterminate("not enough for a quorum")"#,
		"NotLeader { leader_hint: None }",
		"Cut(12)",
	] {
		assert!(
			!record(
				vec![Cut(other.into()), refusal.clone(), planned.clone()],
				Some(client.clone())
			)
			.refused_at_leaderless_cut(false),
			"{other}"
		);
	}
	for bad in [
		vec![planned.clone()],
		vec![
			cut.clone(),
			Refusal {
				line: 1225,
				refusal: r#"Transient("wait applied")"#.into(),
			},
			planned.clone(),
		],
		vec![
			cut.clone(),
			ActivationLag {
				k: 2,
				committed: 2,
				active: 1,
			},
			refusal.clone(),
			planned.clone(),
		],
		vec![
			cut.clone(),
			refusal.clone(),
			planned.clone(),
			planned.clone(),
		],
		vec![
			cut.clone(),
			PlanError {
				kind: "plan".into(),
				text: "error".into(),
			},
			sent(ResponsePath::PlanError, S::BACKPRESSURED, 0),
		],
		vec![
			AdmissionRefused {
				status: S::BACKPRESSURED,
				reason: "limit".into(),
			},
			sent(ResponsePath::AdmissionRefused, S::BACKPRESSURED, 0),
		],
	] {
		assert!(!record(bad, Some(client.clone())).refused_at_leaderless_cut(false));
	}
	for status in [S::EPOCH_STALE, S::OK] {
		assert!(
			!record(
				vec![sent(ResponsePath::Planned, status, 0)],
				Some(ClientTerminal {
					status: Some(status),
					..client.clone()
				})
			)
			.refused_at_leaderless_cut(false)
		);
	}
	let nonempty = record(
		vec![
			cut,
			refusal,
			sent(ResponsePath::Planned, S::BACKPRESSURED, 1),
		],
		Some(ClientTerminal {
			batches: 1,
			..client.clone()
		}),
	);
	assert!(!nonempty.refused_at_leaderless_cut(false));
	for terminal in [
		None,
		Some(ClientTerminal {
			served: Err("transport".into()),
			..client
		}),
	] {
		assert!(!record(exact.clone(), terminal).refused_at_leaderless_cut(false));
	}
}

/// Stall-site diagnostic: a planned 17 or 18 is attributed to the one clock expiry of that
/// status observed before the terminal; none, two, one of the other status, one observed
/// only after the terminal, or one beside a reader refusal leave it unknown.
#[test]
fn a_clock_expiry_is_attributed_only_to_its_own_status() {
	use Attribution::{Cause, Unknown};
	let expiry = |status, check, limit_ms| Observation::ClockExpired {
		site: "data_server.rs:7".into(),
		check,
		status,
		clock: if status == ReadStatus::QUERY_DEADLINE_EXCEEDED {
			ExpiredClock::CallerDeadline
		} else {
			ExpiredClock::StallSinceProgress
		},
		since_progress_ms: 3,
		progress_marks: 2,
		limit_ms,
	};
	let planned = |status| Observation::Sent {
		path: ResponsePath::Planned,
		status,
		plan_status: Some(status),
		batches: 0,
	};
	let client = |status| ClientTerminal {
		served: Ok(()),
		status: Some(status),
		batches: 0,
	};
	let stalled = ReadStatus::QUERY_STALLED;
	let deadline = ReadStatus::QUERY_DEADLINE_EXCEEDED;
	let timed = expiry(stalled, ExpiryCheck::TimedOperation, Some(250));
	let polled = expiry(deadline, ExpiryCheck::Polled, None);
	assert_eq!(
		attribute(&[timed.clone(), planned(stalled)], Some(&client(stalled))),
		Cause {
			path: ResponsePath::Planned,
			by: "TimedOperation at data_server.rs:7, StallSinceProgress, 3 ms elapsed since the \
			     last progress mark, 2 progress marks, limit 250 ms"
				.into()
		}
	);
	assert_eq!(
		attribute(
			&[polled.clone(), planned(deadline)],
			Some(&client(deadline))
		),
		Cause {
			path: ResponsePath::Planned,
			by: "Polled at data_server.rs:7, CallerDeadline, 3 ms elapsed since the last \
			     progress mark, 2 progress marks"
				.into()
		}
	);
	let unknown = |attribution: Attribution| matches!(attribution, Unknown(_));
	assert!(unknown(attribute(
		&[planned(stalled)],
		Some(&client(stalled))
	)));
	assert!(unknown(attribute(
		&[polled.clone(), planned(stalled)],
		Some(&client(stalled))
	)));
	assert!(unknown(attribute(
		&[timed.clone(), timed.clone(), planned(stalled)],
		Some(&client(stalled))
	)));
	// An expiry observed only after the terminal does not account for it.
	assert!(unknown(attribute(
		&[planned(stalled), timed.clone()],
		Some(&client(stalled))
	)));
	// A reader refusal competing with the expiry withholds a unique clock cause.
	assert!(unknown(attribute(
		&[
			timed.clone(),
			Observation::Refusal {
				line: 1220,
				refusal: "Transient(\"no cut\")".into(),
			},
			planned(stalled),
		],
		Some(&client(stalled))
	)));
}
