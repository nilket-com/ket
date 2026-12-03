//! Test-only (Codex 01a23a41, 01a23a4d): which read confirmation answered one directed CUT, and
//! what each voter did in it.
//!
//! **Groups.** OpenRaft 0.9.24 runs each read confirmation in its own TRACE span,
//! `handle_check_is_leader_request`, under its RaftCore's span. Its per-voter `spawn_is_leader`
//! spans and its `spawn_is_leader_waiting` span are created inside it. An opt-in global
//! [`Layer`] ([`install`], before the fixture builds its Raft cores) enables only those spans and
//! the waiting span's two error events, and groups them by observed ancestry and concrete RaftCore
//! span instance. Our `append_entries` emits the vote it is asked to send (attempted: observed
//! before the stream opens) and the call's outcome inside the per-voter span; the simulator emits each fault it applies, so a fault's exposure is
//! bound to the group, or to the attempt, that consumed it. Missing ancestry, an incompatible
//! subscriber or a dropped observation makes the join unavailable.
//!
//! **Attempts.** A directed attempt runs under an [`AttemptToken`] (source, destination). The
//! simulator's `open_bi` carries it into the stream's service future, and the leader's CUT
//! handler opens a [`bracket`] for it only when the token names this CUT's source and
//! destination, recording the global sequence at its start and end, the typed
//! `ensure_linearizable` result and the response it encoded. An attempt is joined to one handler
//! only when exactly one bracket carries its token and the client decoded that response; a
//! QuorumNotEnough is attributed to a read confirmation only when exactly one multi-voter group
//! was created on that core inside the bracket. Anything else is UNKNOWN.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock};
use tracing::field::{Field, Visit};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber, span};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::prelude::*;
use tracing_subscriber::registry::LookupSpan;

/// The target of this module's own events.
pub(crate) const TARGET: &str = "wendelon::read_confirmation";
const MAX_GROUPS: usize = 8192;
const MAX_ROWS: usize = 64;
const MAX_FAULTS: usize = 1024;
const MAX_BRACKETS: usize = 1024;

const SPANS: [&str; 5] = [
	"RaftCore",
	"main",
	"handle_check_is_leader_request",
	"spawn_is_leader",
	"spawn_is_leader_waiting",
];
const CONFIRM_FAILED: &str = "timeout while confirming leadership for read request";
const JOIN_FAILED: &str = "fail to join task";

static SEQ: AtomicU64 = AtomicU64::new(1);

fn next_seq() -> u64 {
	SEQ.fetch_add(1, SeqCst)
}

/// The vote of one AppendEntries our network was asked to send. It is observed from the call's
/// arguments before the stream opens, so it was attempted, not necessarily transmitted: the
/// call's outcome says whether it went out. An absent field is unavailable, never zero.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AttemptedVote {
	pub(crate) term: Option<u64>,
	pub(crate) leader: Option<u32>,
	pub(crate) committed: Option<bool>,
	pub(crate) entries: Option<u64>,
}

/// One voter's observations in a group.
#[derive(Clone, Debug, Default)]
pub(crate) struct Voter {
	pub(crate) target: u32,
	/// Each AppendEntries attempted in this voter's span.
	pub(crate) attempted: Vec<AttemptedVote>,
	/// The call's own result, when it returned (a future dropped at the outer bound has none).
	pub(crate) outcome: Vec<String>,
	/// The waiting span's error events for this target: the actual error, or a join failure.
	pub(crate) failures: Vec<String>,
	/// Faults the simulator applied inside this voter's span.
	pub(crate) faults: Vec<String>,
}

/// One read confirmation (one `handle_check_is_leader_request` span).
#[derive(Clone, Debug, Default)]
pub(crate) struct Group {
	pub(crate) seq: u64,
	pub(crate) node: Option<u32>,
	pub(crate) core: Option<u64>,
	pub(crate) waiting: bool,
	pub(crate) voters: Vec<Voter>,
	/// Waiting-span error events whose target names no voter span of this group.
	pub(crate) stray: Vec<String>,
}

/// A fault the simulator applied, with where it was consumed (read through `Debug`).
#[derive(Clone, Debug)]
#[allow(dead_code, reason = "read through Debug in control reports")]
pub(crate) struct AppliedFault {
	pub(crate) detail: String,
	pub(crate) group: Option<(u64, u32)>,
	pub(crate) token: Option<u64>,
}

/// One RaftCore span instance and its lifetime, in the observer's global sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Core {
	/// The Raft node id in the span's `id` field.
	pub(crate) node: u32,
	pub(crate) opened: u64,
	pub(crate) closed: Option<u64>,
}

#[derive(Default)]
struct State {
	/// RaftCore instance (its opening sequence) -> core.
	cores: BTreeMap<u64, Core>,
	groups: BTreeMap<u64, Group>,
	faults: Vec<AppliedFault>,
	/// Relevant spans whose expected ancestor was not observed.
	orphans: u64,
	/// Observations dropped at a bound.
	dropped: u64,
	/// AppendEntries sent outside any read confirmation (replication, heartbeats).
	unattached_appends: u64,
}

static STATE: Mutex<Option<State>> = Mutex::new(None);
static INSTALLED: OnceLock<Result<(), String>> = OnceLock::new();

/// The environment variable naming the one observer fixture a child process runs.
const CHILD: &str = "WENDELON_READ_CONFIRMATION_CHILD";
/// The child's hang bound: nextest's own terminate bound for one test (20 x 60 s), so the
/// isolation adds no tighter deadline. The fixture's own deadlines are unchanged inside it.
const CHILD_BOUND: std::time::Duration = std::time::Duration::from_secs(1200);

/// Codex 01a23a78: an observer fixture claims the global subscriber, so it runs alone in a child
/// process of this test binary (`test`, the exact libtest name), never in a process that libtest
/// shares with other fixtures. Returns `true` in that child: the caller then runs its body. In
/// the parent it runs the child, fails with the child's whole output unless the child ran
/// exactly that one test and passed, prints the output otherwise, and returns `false`.
pub(crate) async fn isolated(test: &str) -> bool {
	if std::env::var_os(CHILD).is_some_and(|named| named == test) {
		return true;
	}
	let exe = std::env::current_exe().expect("the test binary's own path");
	let mut command = std::process::Command::new(exe);
	command
		.args([test, "--exact", "--nocapture"])
		.env(CHILD, test);
	let output = crate::test_support::run_test_child(&mut command, CHILD_BOUND)
		.await
		.unwrap_or_else(|error| panic!("the observer child for {test} did not finish: {error}"));
	let stdout = String::from_utf8_lossy(&output.stdout);
	let stderr = String::from_utf8_lossy(&output.stderr);
	assert!(
		output.status.success() && stdout.contains("test result: ok. 1 passed;"),
		"the observer child for {test} failed ({}):\n--- child stdout ---\n{stdout}\n--- child \
		 stderr ---\n{stderr}",
		output.status
	);
	eprintln!("--- observer child for {test} ---\n{stdout}{stderr}");
	false
}

/// Installs the observer as this process's global subscriber, once. Call it before the fixture
/// builds its Raft cores, and only in an [`isolated`] child.
pub(crate) fn install() -> Result<(), String> {
	INSTALLED
		.get_or_init(|| {
			*STATE.lock().unwrap() = Some(State::default());
			let installed = tracing::subscriber::set_global_default(
				tracing_subscriber::registry().with(Observer),
			)
			.map_err(|error| format!("another global subscriber is set: {error}"));
			if installed.is_err() {
				*STATE.lock().unwrap() = None;
			}
			installed
		})
		.clone()
}

/// Whether this process's observer is installed and is the global subscriber. Nothing is
/// tokened, bracketed or stored otherwise.
pub(crate) fn armed() -> bool {
	matches!(INSTALLED.get(), Some(Ok(())))
}

fn availability() -> Result<(), String> {
	match INSTALLED.get() {
		None => Err("the read-confirmation observer is not installed in this process".into()),
		Some(Err(why)) => Err(why.clone()),
		Some(Ok(())) => Ok(()),
	}
}

fn with_state<T>(f: impl FnOnce(&mut State) -> T) -> Option<T> {
	STATE.lock().unwrap().as_mut().map(f)
}

#[derive(Clone, Copy)]
enum Tag {
	Core(u64),
	Handler(u64),
	Voter(u64, u32),
	Waiting(u64),
}

#[derive(Default)]
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
	fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
		self.0.insert(field.name().to_owned(), format!("{value:?}"));
	}

	fn record_str(&mut self, field: &Field, value: &str) {
		self.0.insert(field.name().to_owned(), value.to_owned());
	}

	fn record_u64(&mut self, field: &Field, value: u64) {
		self.0.insert(field.name().to_owned(), value.to_string());
	}

	fn record_bool(&mut self, field: &Field, value: bool) {
		self.0.insert(field.name().to_owned(), value.to_string());
	}
}

impl Fields {
	fn number<T: std::str::FromStr>(&self, name: &str) -> Option<T> {
		self.0.get(name)?.trim_matches('"').parse().ok()
	}
}

fn relevant(metadata: &Metadata<'_>) -> bool {
	if metadata.target() == TARGET {
		return true;
	}
	if !metadata.target().starts_with("openraft") {
		return false;
	}
	if metadata.is_span() {
		SPANS.contains(&metadata.name())
	} else {
		*metadata.level() == Level::ERROR
	}
}

struct Observer;

impl<S> Layer<S> for Observer
where
	S: Subscriber + for<'a> LookupSpan<'a>,
{
	fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
		if relevant(metadata) {
			Interest::always()
		} else {
			Interest::never()
		}
	}

	fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, S>) -> bool {
		relevant(metadata)
	}

	fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
		let Some(span) = ctx.span(id) else {
			return;
		};
		let mut fields = Fields::default();
		attrs.record(&mut fields);
		let parent_tag = || {
			span.parent()
				.and_then(|parent| parent.extensions().get::<Tag>().copied())
		};
		let tag = match attrs.metadata().name() {
			"RaftCore" => {
				let instance = next_seq();
				let node = fields.number::<u32>("id");
				with_state(|state| match node {
					Some(node) => {
						state.cores.insert(
							instance,
							Core {
								node,
								opened: instance,
								closed: None,
							},
						);
					}
					None => state.orphans += 1,
				});
				Tag::Core(instance)
			}
			"handle_check_is_leader_request" => {
				let seq = next_seq();
				let core = span.scope().skip(1).find_map(|ancestor| {
					match ancestor.extensions().get::<Tag>() {
						Some(Tag::Core(instance)) => Some(*instance),
						_ => None,
					}
				});
				with_state(|state| {
					if core.is_none() {
						state.orphans += 1;
					}
					if state.groups.len() >= MAX_GROUPS {
						state.dropped += 1;
						return;
					}
					let node = core.and_then(|core| state.cores.get(&core).map(|core| core.node));
					state.groups.insert(
						seq,
						Group {
							seq,
							node,
							core,
							..Group::default()
						},
					);
				});
				Tag::Handler(seq)
			}
			"spawn_is_leader" => {
				let Some(Tag::Handler(group)) = parent_tag() else {
					with_state(|state| state.orphans += 1);
					return;
				};
				let Some(target) = fields.number::<u32>("target") else {
					with_state(|state| state.orphans += 1);
					return;
				};
				with_state(|state| match state.groups.get_mut(&group) {
					Some(group) if group.voters.len() < MAX_ROWS => group.voters.push(Voter {
						target,
						..Voter::default()
					}),
					_ => state.dropped += 1,
				});
				Tag::Voter(group, target)
			}
			"spawn_is_leader_waiting" => {
				let Some(Tag::Handler(group)) = parent_tag() else {
					with_state(|state| state.orphans += 1);
					return;
				};
				with_state(|state| match state.groups.get_mut(&group) {
					Some(group) => group.waiting = true,
					None => state.dropped += 1,
				});
				Tag::Waiting(group)
			}
			_ => return,
		};
		span.extensions_mut().insert(tag);
	}

	fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
		let mut fields = Fields::default();
		event.record(&mut fields);
		let enclosing = ctx.event_scope(event).and_then(|scope| {
			scope
				.into_iter()
				.find_map(|span| span.extensions().get::<Tag>().copied())
		});
		let message = fields.0.get("message").cloned().unwrap_or_default();
		if event.metadata().target() == TARGET {
			let kind = fields.0.get("kind").cloned().unwrap_or_default();
			with_state(|state| {
				let voter = match enclosing {
					Some(Tag::Voter(group, target)) => state
						.groups
						.get_mut(&group)
						.and_then(|group| group.voters.iter_mut().find(|v| v.target == target))
						.map(|voter| (voter, group, target)),
					_ => None,
				};
				match kind.as_str() {
					"attempted" => match voter {
						Some((voter, ..)) if voter.attempted.len() < MAX_ROWS => {
							voter.attempted.push(AttemptedVote {
								term: fields.number("term"),
								leader: fields.number("leader"),
								committed: fields.number("committed"),
								entries: fields.number("entries"),
							})
						}
						Some(_) => state.dropped += 1,
						None => state.unattached_appends += 1,
					},
					"outcome" => match voter {
						Some((voter, ..)) if voter.outcome.len() < MAX_ROWS => voter
							.outcome
							.push(fields.0.get("outcome").cloned().unwrap_or_default()),
						Some(_) => state.dropped += 1,
						None => {}
					},
					"fault" => {
						let detail = fields.0.get("detail").cloned().unwrap_or_default();
						let token = fields.number::<u64>("token").filter(|token| *token != 0);
						let group = voter.map(|(voter, group, target)| {
							voter.faults.push(detail.clone());
							(group, target)
						});
						if state.faults.len() < MAX_FAULTS {
							state.faults.push(AppliedFault {
								detail,
								group,
								token,
							});
						} else {
							state.dropped += 1;
						}
					}
					_ => {}
				}
			});
			return;
		}
		// OpenRaft's waiting-span error events: the actual error is in `error`.
		let Some(Tag::Waiting(group)) = enclosing else {
			return;
		};
		let join = message.starts_with(JOIN_FAILED);
		if message != CONFIRM_FAILED && !join {
			return;
		}
		let target = fields.number::<u32>("target");
		let detail = if join {
			format!("join failure: {message}")
		} else {
			format!(
				"error: {}",
				fields.0.get("error").cloned().unwrap_or_default()
			)
		};
		with_state(|state| {
			let Some(group) = state.groups.get_mut(&group) else {
				state.dropped += 1;
				return;
			};
			match target.and_then(|target| group.voters.iter_mut().find(|v| v.target == target)) {
				Some(voter) if voter.failures.len() < MAX_ROWS => voter.failures.push(detail),
				Some(_) => state.dropped += 1,
				None => group.stray.push(format!("{target:?} {detail}")),
			}
		});
	}

	fn on_close(&self, id: span::Id, ctx: Context<'_, S>) {
		let Some(span) = ctx.span(&id) else {
			return;
		};
		if let Some(Tag::Core(instance)) = span.extensions().get::<Tag>().copied() {
			let closed = next_seq();
			with_state(|state| {
				if let Some(core) = state.cores.get_mut(&instance) {
					core.closed = Some(closed);
				}
			});
		}
	}
}

// ---- Attempts and brackets ----

use crate::network::decision_proposals::CutResponse;

/// One directed attempt's identity, carried to the handler that serves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AttemptToken {
	pub(crate) id: u64,
	pub(crate) source: u32,
	pub(crate) destination: u32,
}

/// How the client's routed CUT ended, typed, before `routed_cut` turns a failure into text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ClientOutcome {
	/// This node led and answered itself: no handler ran.
	Local,
	/// No leader slot was known: nothing was sent.
	NotRouted,
	/// A reply from `slot` decoded as `response`.
	Decoded { slot: u32, response: CutResponse },
	/// The round trip to `slot` failed in transport or decode.
	Failed { slot: u32, error: String },
}

tokio::task_local! {
	static ATTEMPT: AttemptToken;
	static CLIENT: Arc<Mutex<Option<ClientOutcome>>>;
	static TYPED: Arc<Mutex<Option<Typed>>>;
}

static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);

/// The attempt the current task runs under, if any.
pub(crate) fn current_attempt() -> Option<AttemptToken> {
	ATTEMPT.try_with(|token| *token).ok()
}

/// Runs `future` under the current task's token, if any (the simulator's stream service).
pub(crate) async fn carried<F: std::future::Future>(
	token: Option<AttemptToken>,
	future: F,
) -> F::Output {
	match token {
		Some(token) => ATTEMPT.scope(token, future).await,
		None => future.await,
	}
}

/// At the client: records how the routed CUT ended for the attempt the current task is in.
/// `outcome` is evaluated only inside an attempt.
pub(crate) fn record_client(outcome: impl FnOnce() -> ClientOutcome) {
	let _ = CLIENT.try_with(|slot| *slot.lock().unwrap() = Some(outcome()));
}

/// One armed directed attempt, recorded at entry with its ordinal (1 first, 2 retry), so an
/// attempt cancelled before its response is still accounted for.
#[derive(Clone, Debug)]
pub(crate) struct Attempt {
	pub(crate) ordinal: u32,
	pub(crate) token: AttemptToken,
	pub(crate) finished: bool,
	pub(crate) client: Option<ClientOutcome>,
}

/// The attempts of one directed sample.
pub(crate) type Attempts = Mutex<Vec<Attempt>>;

/// Runs one directed attempt from `source` to `destination`. Armed, it runs under a fresh token
/// recorded in `attempts` before it starts; unarmed, `future` runs plainly and nothing is stored.
pub(crate) async fn attempt<F: std::future::Future>(
	attempts: &Attempts,
	ordinal: u32,
	source: u32,
	destination: u32,
	future: F,
) -> F::Output {
	if !armed() {
		return future.await;
	}
	let token = AttemptToken {
		id: NEXT_TOKEN.fetch_add(1, SeqCst),
		source,
		destination,
	};
	let index = {
		let mut attempts = attempts.lock().unwrap();
		attempts.push(Attempt {
			ordinal,
			token,
			finished: false,
			client: None,
		});
		attempts.len() - 1
	};
	let slot = Arc::new(Mutex::new(None));
	let output = CLIENT
		.scope(slot.clone(), ATTEMPT.scope(token, future))
		.await;
	let mut attempts = attempts.lock().unwrap();
	attempts[index].finished = true;
	attempts[index].client = slot.lock().unwrap().take();
	output
}

/// The typed `ensure_linearizable` result at the leader, before it becomes text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Typed {
	Granted(Option<u64>),
	QuorumNotEnough { got: Vec<u32> },
	ForwardToLeader(Option<u32>),
	Other(String),
}

/// At the leader: records the barrier's typed result for the bracket the current task is in.
/// `typed` is evaluated only inside a bracket.
pub(crate) fn record_typed(typed: impl FnOnce() -> Typed) {
	let _ = TYPED.try_with(|slot| *slot.lock().unwrap() = Some(typed()));
}

/// One CUT handler run under an attempt token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Bracket {
	pub(crate) token: AttemptToken,
	/// The serving node's own Raft id, read at the handler.
	pub(crate) serving_raft: u32,
	pub(crate) start_seq: u64,
	pub(crate) end_seq: u64,
	pub(crate) typed: Option<Typed>,
	pub(crate) response: CutResponse,
}

static BRACKETS: Mutex<Vec<Bracket>> = Mutex::new(Vec::new());
static BRACKETS_DROPPED: AtomicU64 = AtomicU64::new(0);

/// At the leader's CUT handler: when armed and the current task carries a token naming this
/// CUT's `source` and `destination`, runs `cut` in a bracket with the serving Raft id;
/// otherwise runs it plainly and stores nothing.
pub(crate) async fn bracket<F>(
	source: u32,
	destination: u32,
	serving_raft: u32,
	cut: F,
) -> CutResponse
where
	F: std::future::Future<Output = CutResponse>,
{
	let token = current_attempt()
		.filter(|token| armed() && token.source == source && token.destination == destination);
	let Some(token) = token else {
		return cut.await;
	};
	let start_seq = next_seq();
	let slot = Arc::new(Mutex::new(None));
	let response = TYPED.scope(slot.clone(), cut).await;
	let end_seq = next_seq();
	let typed = slot.lock().unwrap().take();
	let mut brackets = BRACKETS.lock().unwrap();
	if brackets.len() < MAX_BRACKETS {
		brackets.push(Bracket {
			token,
			serving_raft,
			start_seq,
			end_seq,
			typed,
			response: response.clone(),
		});
	} else {
		BRACKETS_DROPPED.fetch_add(1, SeqCst);
	}
	response
}

/// Whether the current task runs inside a read confirmation's per-voter span. Only the
/// observer's spans are enabled, so the innermost entered span is that one when it applies.
pub(crate) fn in_read_confirmation() -> bool {
	tracing::Span::current()
		.metadata()
		.is_some_and(|metadata| metadata.name() == "spawn_is_leader")
}

/// The faults applied so far.
pub(crate) fn faults() -> Vec<AppliedFault> {
	with_state(|state| state.faults.clone()).unwrap_or_default()
}

/// AppendEntries attempted outside any read confirmation so far.
pub(crate) fn unattached_appends() -> u64 {
	with_state(|state| state.unattached_appends).unwrap_or(0)
}

// ---- Attribution ----

/// A snapshot of everything an attribution reads.
#[derive(Clone, Debug, Default)]
pub(crate) struct Evidence {
	pub(crate) cores: BTreeMap<u64, Core>,
	pub(crate) groups: BTreeMap<u64, Group>,
	pub(crate) brackets: Vec<Bracket>,
}

/// The observer's evidence, or why it is unavailable.
pub(crate) fn evidence() -> Result<Evidence, String> {
	availability()?;
	let brackets_dropped = BRACKETS_DROPPED.load(SeqCst);
	let snapshot = with_state(|state| {
		(
			state.orphans,
			state.dropped,
			state.cores.clone(),
			state.groups.clone(),
		)
	});
	let Some((orphans, dropped, cores, groups)) = snapshot else {
		return Err("the observer's state is absent".into());
	};
	if orphans > 0 || dropped > 0 || brackets_dropped > 0 {
		return Err(format!(
			"observations incomplete: {orphans} without ancestry, {dropped} dropped, \
			 {brackets_dropped} brackets dropped"
		));
	}
	Ok(Evidence {
		cores,
		groups,
		brackets: BRACKETS.lock().unwrap().clone(),
	})
}

/// Which read confirmation a joined QuorumNotEnough came from.
#[derive(Clone, Debug)]
pub(crate) enum Attribution {
	/// The handler's barrier did not report QuorumNotEnough: nothing to attribute.
	NotAQuorumMiss,
	Attributed {
		core: u64,
		group: Group,
	},
	Unknown(String),
}

/// The account of one attempt.
#[derive(Clone, Debug)]
pub(crate) enum Join {
	Unavailable(String),
	Unknown(String),
	Joined {
		bracket: Bracket,
		attribution: Attribution,
	},
}

/// Joins `attempt` to its handler and, for a QuorumNotEnough, to the one read confirmation
/// created inside that handler on the serving Raft core. Supported only where the serving Raft
/// id is the destination slot (the fixed-membership fixture); anything else is UNKNOWN.
pub(crate) fn attribute(evidence: &Evidence, attempt: &Attempt) -> Join {
	let token = attempt.token;
	if !attempt.finished {
		return Join::Unknown(format!(
			"attempt {} was cancelled before its response (its bound passed)",
			attempt.ordinal
		));
	}
	let decoded = match &attempt.client {
		None => return Join::Unknown("no client outcome was recorded".into()),
		Some(ClientOutcome::Local) => {
			return Join::Unknown("served by the client's own node: no handler ran".into());
		}
		Some(ClientOutcome::NotRouted) => {
			return Join::Unknown("no leader slot was known: nothing was sent".into());
		}
		Some(ClientOutcome::Failed { slot, error }) => {
			return Join::Unknown(format!(
				"the round trip to slot {slot} failed in transport or decode: {error}"
			));
		}
		Some(ClientOutcome::Decoded { slot, response }) => {
			if *slot != token.destination {
				return Join::Unknown(format!(
					"routed to slot {slot}, not the token's destination {}",
					token.destination
				));
			}
			response
		}
	};
	let brackets: Vec<&Bracket> = evidence
		.brackets
		.iter()
		.filter(|bracket| bracket.token == token)
		.collect();
	let bracket = match brackets.as_slice() {
		[one] => (*one).clone(),
		[] => return Join::Unknown("no handler recorded this attempt".into()),
		many => return Join::Unknown(format!("{} handlers recorded this attempt", many.len())),
	};
	if &bracket.response != decoded {
		return Join::Unknown(format!(
			"the client decoded {decoded:?}, but its handler answered {:?}",
			bracket.response
		));
	}
	let attribution = match &bracket.typed {
		Some(Typed::QuorumNotEnough { .. }) => confirmation_in(evidence, &bracket),
		Some(_) => Attribution::NotAQuorumMiss,
		None => Attribution::Unknown("the handler recorded no typed result".into()),
	};
	Join::Joined {
		bracket,
		attribution,
	}
}

fn confirmation_in(evidence: &Evidence, bracket: &Bracket) -> Attribution {
	let raft = bracket.serving_raft;
	if raft != bracket.token.destination {
		return Attribution::Unknown(format!(
			"the serving Raft id {raft} is not slot {}: that mapping is unproven here",
			bracket.token.destination
		));
	}
	let (start, end) = (bracket.start_seq, bracket.end_seq);
	let overlapping: Vec<(u64, Core)> = evidence
		.cores
		.iter()
		.filter(|(_, core)| {
			core.node == raft
				&& core.opened < end
				&& core.closed.is_none_or(|closed| closed > start)
		})
		.map(|(instance, core)| (*instance, *core))
		.collect();
	let core = match overlapping.as_slice() {
		[(instance, core)]
			if core.opened < start && core.closed.is_none_or(|closed| closed > end) =>
		{
			*instance
		}
		[(instance, core)] => {
			return Attribution::Unknown(format!(
				"RaftCore {instance} of Raft id {raft} did not live through the bracket: {core:?}"
			));
		}
		[] => return Attribution::Unknown(format!("no RaftCore of Raft id {raft} was observed")),
		many => {
			return Attribution::Unknown(format!(
				"{} RaftCores of Raft id {raft} overlap the bracket",
				many.len()
			));
		}
	};
	let eligible: Vec<&Group> = evidence
		.groups
		.values()
		.filter(|group| {
			group.seq > start && group.seq < end && group.core == Some(core) && group.waiting
		})
		.collect();
	match eligible.as_slice() {
		[one] => Attribution::Attributed {
			core,
			group: (*one).clone(),
		},
		other => Attribution::Unknown(format!(
			"{} multi-voter read confirmations were created on RaftCore {core} in the bracket, \
			 not exactly one",
			other.len()
		)),
	}
}

fn label(ordinal: u32) -> String {
	match ordinal {
		1 => "first".into(),
		2 => "retry".into(),
		n => format!("attempt {n}"),
	}
}

/// A failure message's account of one attempt, given the evidence.
pub(crate) fn account(evidence: &Result<Evidence, String>, attempt: &Attempt) -> String {
	let token = attempt.token;
	let mut out = format!(
		"\nREAD-CONFIRMATION {}: token {} from {} to {}; client {}",
		label(attempt.ordinal),
		token.id,
		token.source,
		token.destination,
		match (&attempt.finished, &attempt.client) {
			(false, _) => "cancelled before a response".to_string(),
			(true, client) => format!("{client:?}"),
		}
	);
	let join = match evidence {
		Err(why) => Join::Unavailable(why.clone()),
		Ok(evidence) => attribute(evidence, attempt),
	};
	match join {
		Join::Unavailable(why) => out.push_str(&format!("\n  UNAVAILABLE: {why}")),
		Join::Unknown(why) => out.push_str(&format!("\n  UNKNOWN: {why}")),
		Join::Joined {
			bracket,
			attribution,
		} => {
			out.push_str(&format!(
				"\n  handler on Raft id {}: typed {:?}",
				bracket.serving_raft, bracket.typed
			));
			match attribution {
				Attribution::NotAQuorumMiss => {}
				Attribution::Unknown(why) => out.push_str(&format!("\n  UNKNOWN: {why}")),
				Attribution::Attributed { core, group } => {
					out.push_str(&format!(
						"\n  attributed: read confirmation {} on RaftCore {core}",
						group.seq
					));
					for voter in &group.voters {
						out.push_str(&format!(
							"\n    voter {}: attempted votes {:?}; call outcome {:?}; waiting-span \
							 {:?}; faults {:?}",
							voter.target,
							voter.attempted,
							voter.outcome,
							voter.failures,
							voter.faults
						));
					}
					if !group.stray.is_empty() {
						out.push_str(&format!("\n    unmatched events {:?}", group.stray));
					}
				}
			}
		}
	}
	out
}

/// Every attempt's account, in order of entry.
pub(crate) fn report(attempts: &Attempts) -> String {
	let attempts = attempts.lock().unwrap().clone();
	if attempts.is_empty() {
		return String::new();
	}
	let evidence = evidence();
	attempts
		.iter()
		.map(|attempt| account(&evidence, attempt))
		.collect()
}

#[cfg(test)]
mod tests {
	use super::*;

	const SLOT: u32 = 41;

	fn token() -> AttemptToken {
		AttemptToken {
			id: 7,
			source: 42,
			destination: SLOT,
		}
	}

	fn miss() -> CutResponse {
		CutResponse::Indeterminate("not enough for a quorum".into())
	}

	fn finished(client: ClientOutcome) -> Attempt {
		Attempt {
			ordinal: 1,
			token: token(),
			finished: true,
			client: Some(client),
		}
	}

	fn decoded() -> Attempt {
		finished(ClientOutcome::Decoded {
			slot: SLOT,
			response: miss(),
		})
	}

	fn core(node: u32, opened: u64, closed: Option<u64>) -> Core {
		Core {
			node,
			opened,
			closed,
		}
	}

	fn group(seq: u64, core: u64, node: u32) -> Group {
		Group {
			seq,
			node: Some(node),
			core: Some(core),
			waiting: true,
			..Group::default()
		}
	}

	/// One core of Raft id 41 live from 1, a bracket 10..20 answering a quorum miss, and one
	/// eligible read confirmation (seq 15) on that core.
	fn base() -> Evidence {
		Evidence {
			cores: BTreeMap::from([(1, core(SLOT, 1, None))]),
			groups: BTreeMap::from([(15, group(15, 1, SLOT))]),
			brackets: vec![Bracket {
				token: token(),
				serving_raft: SLOT,
				start_seq: 10,
				end_seq: 20,
				typed: Some(Typed::QuorumNotEnough { got: vec![SLOT] }),
				response: miss(),
			}],
		}
	}

	fn unknown(evidence: &Evidence, attempt: &Attempt) -> String {
		match attribute(evidence, attempt) {
			Join::Unknown(why) => why,
			Join::Joined {
				attribution: Attribution::Unknown(why),
				..
			} => why,
			other => panic!("expected UNKNOWN, got {other:?}"),
		}
	}

	/// Codex 01a23a66: constructed records, no cluster. Exactly one eligible confirmation on the
	/// one live core of the serving Raft id is attributed; every other shape is UNKNOWN.
	#[test]
	fn only_a_unique_confirmation_on_the_serving_core_is_attributed() {
		let evidence = base();
		assert!(matches!(
			attribute(&evidence, &decoded()),
			Join::Joined {
				attribution: Attribution::Attributed { core: 1, .. },
				..
			}
		));

		// Ambiguous: two eligible confirmations on that core inside the bracket.
		let mut two = base();
		two.groups.insert(16, group(16, 1, SLOT));
		assert!(unknown(&two, &decoded()).contains("2 multi-voter"));

		// A confirmation outside the bracket, or without a waiting span, is not eligible.
		let mut outside = base();
		outside.groups.insert(25, group(25, 1, SLOT));
		outside.groups.insert(
			16,
			Group {
				waiting: false,
				..group(16, 1, SLOT)
			},
		);
		assert!(matches!(
			attribute(&outside, &decoded()),
			Join::Joined {
				attribution: Attribution::Attributed { .. },
				..
			}
		));

		// None in the bracket (an early exit) is UNKNOWN, not attributed to a later one.
		let mut none = base();
		none.groups.clear();
		none.groups.insert(25, group(25, 1, SLOT));
		assert!(unknown(&none, &decoded()).contains("0 multi-voter"));

		// Codex's counterexample: the serving Raft id is not the slot, while a group of Raft
		// node 41 exists. The slot-to-Raft mapping is unproven, so nothing is attributed.
		let mut instance = base();
		instance.brackets[0].serving_raft = 2_147_483_689;
		instance.cores.insert(2, core(2_147_483_689, 2, None));
		instance.groups.insert(14, group(14, 2, 2_147_483_689));
		assert!(unknown(&instance, &decoded()).contains("unproven"));

		// Two live cores of the serving Raft id, or one that closed or opened in the bracket.
		let mut cores = base();
		cores.cores.insert(3, core(SLOT, 3, None));
		assert!(unknown(&cores, &decoded()).contains("2 RaftCores"));
		let mut closed = base();
		closed.cores.insert(1, core(SLOT, 1, Some(18)));
		assert!(unknown(&closed, &decoded()).contains("did not live through"));
		let mut opened = base();
		opened.cores = BTreeMap::from([(12, core(SLOT, 12, None))]);
		opened.groups = BTreeMap::from([(15, group(15, 12, SLOT))]);
		assert!(unknown(&opened, &decoded()).contains("did not live through"));
		let mut earlier = base();
		earlier.cores.insert(0, core(SLOT, 0, Some(5)));
		assert!(matches!(
			attribute(&earlier, &decoded()),
			Join::Joined {
				attribution: Attribution::Attributed { core: 1, .. },
				..
			}
		));
	}

	/// The client side binds by typed outcome, never by text: a cancelled attempt, a transport
	/// or decode failure, a local answer, another routed slot, a different decoded reply, or a
	/// token no handler (or several) recorded is UNKNOWN.
	#[test]
	fn an_attempt_joins_only_its_own_decoded_reply() {
		let evidence = base();
		let cancelled = Attempt {
			ordinal: 2,
			token: token(),
			finished: false,
			client: None,
		};
		assert!(unknown(&evidence, &cancelled).contains("attempt 2 was cancelled"));
		assert!(
			unknown(
				&evidence,
				&finished(ClientOutcome::Failed {
					slot: SLOT,
					error: "decode".into()
				})
			)
			.contains("transport or decode")
		);
		assert!(unknown(&evidence, &finished(ClientOutcome::Local)).contains("own node"));
		assert!(unknown(&evidence, &finished(ClientOutcome::NotRouted)).contains("no leader"));
		assert!(
			unknown(
				&evidence,
				&finished(ClientOutcome::Decoded {
					slot: 43,
					response: miss()
				})
			)
			.contains("routed to slot 43")
		);
		assert!(
			unknown(
				&evidence,
				&finished(ClientOutcome::Decoded {
					slot: SLOT,
					response: CutResponse::Cut(3)
				})
			)
			.contains("but its handler answered")
		);
		let mut twice = base();
		twice.brackets.push(twice.brackets[0].clone());
		assert!(unknown(&twice, &decoded()).contains("2 handlers"));
		let mut never = base();
		never.brackets.clear();
		assert!(unknown(&never, &decoded()).contains("no handler"));
		let mut untyped = base();
		untyped.brackets[0].typed = None;
		assert!(unknown(&untyped, &decoded()).contains("no typed result"));
	}

	/// Unarmed (no test installs the observer outside its own child process), an attempt runs
	/// plainly and a tokened handler stores no bracket.
	#[tokio::test]
	async fn an_unarmed_attempt_stores_nothing() {
		assert!(
			INSTALLED.get().is_none(),
			"no fixture installs the observer in a shared test process"
		);
		let attempts = Attempts::default();
		let response = attempt(&attempts, 1, 42, SLOT, async {
			assert!(current_attempt().is_none(), "no token is set unarmed");
			let served = ATTEMPT
				.scope(
					token(),
					bracket(42, SLOT, SLOT, async { CutResponse::Cut(1) }),
				)
				.await;
			record_client(|| unreachable!("no client slot is set unarmed"));
			served
		})
		.await;
		assert_eq!(response, CutResponse::Cut(1));
		assert!(attempts.lock().unwrap().is_empty());
		assert!(BRACKETS.lock().unwrap().is_empty());
		assert_eq!(report(&attempts), "");
	}

	/// Codex 01a23a78: the shared-process orderings. A subscriber another fixture installed
	/// first (the sweeper fixtures' fmt `try_init`) stays this process's, an unrelated caller
	/// here stays unarmed and stores nothing, and the observer still installs and records in
	/// its own child process, after which this process is still unarmed.
	#[tokio::test]
	async fn a_prior_subscriber_and_an_unrelated_caller_leave_the_observer_to_its_child() {
		let test = concat!(
			module_path!(),
			"::a_prior_subscriber_and_an_unrelated_caller_leave_the_observer_to_its_child"
		)
		.trim_start_matches("wendelon::");
		if std::env::var_os(CHILD).is_some_and(|named| named == test) {
			install().expect("the child process's own global subscriber");
			assert!(armed());
			let stored = ATTEMPT
				.scope(
					token(),
					bracket(42, SLOT, SLOT, async { CutResponse::Cut(1) }),
				)
				.await;
			assert_eq!(stored, CutResponse::Cut(1));
			assert_eq!(
				BRACKETS.lock().unwrap().len(),
				1,
				"armed, the child records"
			);
			return;
		}
		let _ = tracing_subscriber::fmt().with_test_writer().try_init();
		assert!(tracing::dispatcher::has_been_set());
		let unrelated = |label: &'static str| async move {
			let attempts = Attempts::default();
			let served = attempt(&attempts, 1, 42, SLOT, async {
				ATTEMPT
					.scope(
						token(),
						bracket(42, SLOT, SLOT, async { CutResponse::Cut(2) }),
					)
					.await
			})
			.await;
			assert_eq!(served, CutResponse::Cut(2));
			assert!(!armed(), "{label}: this process is unarmed");
			assert!(attempts.lock().unwrap().is_empty(), "{label}");
			assert!(BRACKETS.lock().unwrap().is_empty(), "{label}");
		};
		unrelated("before the child").await;
		assert!(
			!isolated(test).await,
			"the parent does not run the child's body"
		);
		unrelated("after the child").await;
		assert!(
			INSTALLED.get().is_none(),
			"nothing installed the observer here"
		);
	}
}
