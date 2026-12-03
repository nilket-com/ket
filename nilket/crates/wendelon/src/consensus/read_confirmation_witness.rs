//! Test-only (Codex 01a23a41, 01a23a4d): which read confirmation answered one directed CUT, and
//! what each voter did in it.
//!
//! **Groups.** OpenRaft 0.9.24 runs each read confirmation in its own TRACE span,
//! `handle_check_is_leader_request`, under its RaftCore's span. Its per-voter `spawn_is_leader`
//! spans and its `spawn_is_leader_waiting` span are created inside it. An opt-in global
//! [`Layer`] ([`install`], before the fixture builds its Raft cores) enables only those spans and
//! the waiting span's two error events, and groups them by observed ancestry and concrete RaftCore
//! span instance. Our `append_entries` emits the vote it actually sends (and its outcome) inside
//! the per-voter span; the simulator emits each fault it applies, so a fault's exposure is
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

/// One voter's observations in a group.
#[derive(Clone, Debug, Default)]
pub(crate) struct Voter {
	pub(crate) target: u32,
	/// `(term, leader node, committed, entries)` of each AppendEntries sent in this span.
	pub(crate) sent: Vec<(u64, u32, bool, usize)>,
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

#[derive(Default)]
struct State {
	/// RaftCore instance -> (node, open).
	cores: BTreeMap<u64, (u32, bool)>,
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

/// Installs the observer as this process's global subscriber, once. Call it before the fixture
/// builds its Raft cores.
pub(crate) fn install() -> Result<(), String> {
	INSTALLED
		.get_or_init(|| {
			*STATE.lock().unwrap() = Some(State::default());
			tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Observer))
				.map_err(|error| format!("another global subscriber is set: {error}"))
		})
		.clone()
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
						state.cores.insert(instance, (node, true));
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
					let node = core.and_then(|core| state.cores.get(&core).map(|(node, _)| *node));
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
					"sent" => match voter {
						Some((voter, ..)) if voter.sent.len() < MAX_ROWS => voter.sent.push((
							fields.number("term").unwrap_or(0),
							fields.number("leader").unwrap_or(0),
							fields.number("committed").unwrap_or(false),
							fields.number("entries").unwrap_or(0),
						)),
						Some(_) => state.dropped += 1,
						None => state.unattached_appends += 1,
					},
					"outcome" => {
						if let Some((voter, ..)) = voter
							&& voter.outcome.len() < MAX_ROWS
						{
							voter
								.outcome
								.push(fields.0.get("outcome").cloned().unwrap_or_default());
						}
					}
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
			with_state(|state| {
				if let Some(core) = state.cores.get_mut(&instance) {
					core.1 = false;
				}
			});
		}
	}
}

// ---- Attempts and brackets ----

/// One directed attempt's identity, carried to the handler that serves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AttemptToken {
	pub(crate) id: u64,
	pub(crate) source: u32,
	pub(crate) destination: u32,
}

tokio::task_local! {
	static ATTEMPT: AttemptToken;
	static TYPED: Arc<Mutex<Option<Typed>>>;
}

static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);

/// A fresh token for an attempt from `source` to `destination`.
pub(crate) fn new_attempt(source: u32, destination: u32) -> AttemptToken {
	AttemptToken {
		id: NEXT_TOKEN.fetch_add(1, SeqCst),
		source,
		destination,
	}
}

/// The attempt the current task runs under, if any.
pub(crate) fn current_attempt() -> Option<AttemptToken> {
	ATTEMPT.try_with(|token| *token).ok()
}

/// Runs `future` under `token`.
pub(crate) async fn under<F: std::future::Future>(token: AttemptToken, future: F) -> F::Output {
	ATTEMPT.scope(token, future).await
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

/// The typed `ensure_linearizable` result at the leader, before it becomes text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Typed {
	Granted(Option<u64>),
	QuorumNotEnough { got: Vec<u32> },
	ForwardToLeader(Option<u32>),
	Other(String),
}

/// At the leader: records the barrier's typed result for the bracket the current task is in.
pub(crate) fn record_typed(typed: Typed) {
	let _ = TYPED.try_with(|slot| *slot.lock().unwrap() = Some(typed));
}

/// One CUT handler run under an attempt token.
#[derive(Clone, Debug)]
pub(crate) struct Bracket {
	pub(crate) token: AttemptToken,
	pub(crate) start_seq: u64,
	pub(crate) end_seq: u64,
	pub(crate) typed: Option<Typed>,
	pub(crate) response: String,
}

static BRACKETS: Mutex<Vec<Bracket>> = Mutex::new(Vec::new());
static BRACKETS_DROPPED: AtomicU64 = AtomicU64::new(0);

/// At the leader's CUT handler: runs `cut` in a bracket when the current task carries a token
/// naming this CUT's `source` and `destination`; otherwise runs it plainly.
pub(crate) async fn bracket<F, R>(source: u32, destination: u32, cut: F) -> R
where
	F: std::future::Future<Output = R>,
	R: std::fmt::Debug,
{
	let Some(token) = current_attempt()
		.filter(|token| token.source == source && token.destination == destination)
	else {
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
			start_seq,
			end_seq,
			typed,
			response: format!("{response:?}"),
		});
	} else {
		BRACKETS_DROPPED.fetch_add(1, SeqCst);
	}
	response
}

/// The brackets recorded for `token`.
pub(crate) fn brackets_of(token: AttemptToken) -> Vec<Bracket> {
	BRACKETS
		.lock()
		.unwrap()
		.iter()
		.filter(|bracket| bracket.token.id == token.id)
		.cloned()
		.collect()
}

/// Every read confirmation created on a RaftCore of the bracket's destination node inside it.
pub(crate) fn groups_in(bracket: &Bracket) -> Vec<Group> {
	with_state(|state| {
		state
			.groups
			.values()
			.filter(|group| {
				group.seq > bracket.start_seq
					&& group.seq < bracket.end_seq
					&& group.node == Some(bracket.token.destination)
			})
			.cloned()
			.collect()
	})
	.unwrap_or_default()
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

/// AppendEntries sent outside any read confirmation so far.
pub(crate) fn unattached_appends() -> u64 {
	with_state(|state| state.unattached_appends).unwrap_or(0)
}

/// The account of one attempt.
#[derive(Clone, Debug)]
pub(crate) enum Join {
	Unavailable(String),
	Unknown(String),
	/// Joined to its handler; `group` is the attributed read confirmation, when attributed.
	Joined {
		bracket: Bracket,
		group: Option<Group>,
		census: usize,
	},
}

/// Joins the attempt `token`, whose client decoded `decoded`, to its handler and read
/// confirmation.
pub(crate) fn join(token: AttemptToken, decoded: &str) -> Join {
	if let Err(why) = availability() {
		return Join::Unavailable(why);
	}
	let (orphans, dropped) = with_state(|state| (state.orphans, state.dropped)).unwrap_or((0, 0));
	if orphans > 0 || dropped > 0 || BRACKETS_DROPPED.load(SeqCst) > 0 {
		return Join::Unavailable(format!(
			"observations incomplete: {orphans} without ancestry, {dropped} dropped, {} brackets \
			 dropped",
			BRACKETS_DROPPED.load(SeqCst)
		));
	}
	let brackets = brackets_of(token);
	let bracket = match brackets.as_slice() {
		[one] => one.clone(),
		[] => {
			return Join::Unknown(
				"no handler recorded this attempt: it may not have reached the server".into(),
			);
		}
		many => return Join::Unknown(format!("{} handlers recorded this attempt", many.len())),
	};
	if bracket.response != decoded {
		return Join::Unknown(format!(
			"the client did not decode its handler's response: decoded {decoded}, the handler \
			 answered {}",
			bracket.response
		));
	}
	let census = groups_in(&bracket);
	let eligible: Vec<&Group> = census.iter().filter(|group| group.waiting).collect();
	let group = match (&bracket.typed, eligible.as_slice()) {
		(Some(Typed::QuorumNotEnough { .. }), [one]) => Some((*one).clone()),
		_ => None,
	};
	Join::Joined {
		census: census.len(),
		bracket,
		group,
	}
}

/// A failure message's account of one attempt.
pub(crate) fn report(
	label: &str,
	token: AttemptToken,
	routed: Option<u32>,
	decoded: &str,
) -> String {
	let mut out = format!(
		"\nREAD-CONFIRMATION {label}: token {} from {} to {}, routed to {routed:?}, decoded \
		 {decoded}",
		token.id, token.source, token.destination
	);
	match join(token, decoded) {
		Join::Unavailable(why) => out.push_str(&format!("\n  UNAVAILABLE: {why}")),
		Join::Unknown(why) => out.push_str(&format!("\n  UNKNOWN: {why}")),
		Join::Joined {
			bracket,
			group,
			census,
		} => {
			out.push_str(&format!(
				"\n  handler: typed {:?}; {census} read confirmation(s) created on node {} in its \
				 bracket",
				bracket.typed, token.destination
			));
			match (&bracket.typed, group) {
				(Some(Typed::QuorumNotEnough { got }), Some(group)) => {
					out.push_str(&format!(
						"\n  attributed: read confirmation {} on RaftCore instance {:?}; granted \
						 {got:?}",
						group.seq, group.core
					));
					for voter in &group.voters {
						out.push_str(&format!(
							"\n    voter {}: sent {:?}; outcome {:?}; waiting-span {:?}; faults \
							 {:?}",
							voter.target, voter.sent, voter.outcome, voter.failures, voter.faults
						));
					}
					if !group.stray.is_empty() {
						out.push_str(&format!("\n    unmatched events {:?}", group.stray));
					}
				}
				(Some(Typed::QuorumNotEnough { .. }), None) => out.push_str(
					"\n  UNKNOWN: not exactly one multi-voter read confirmation in the bracket",
				),
				_ => {}
			}
		}
	}
	out
}
