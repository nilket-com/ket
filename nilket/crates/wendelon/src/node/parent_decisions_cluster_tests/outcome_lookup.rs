//! Wendelon ADR 0155: the public lookup of a mutation's outcome while a Data node does not
//! answer. Three scripted nodes, asked in order of their IDs, on the simulated network and
//! Tokio's paused clock. No server code runs.

use super::*;
use crate::client::core::{MUTATION_RESOLVE_BUDGET, MutationOutcomeRequest, MutationOutcomeResult};
use crate::schema::{
	ClientWriteId, MutationOutcomeRequestMeta, MutationOutcomeResponseMeta,
	MutationResolutionStatus as Status,
};
use std::io::ErrorKind;

/// What one node does with a lookup.
#[derive(Clone, Copy, Debug)]
enum Does {
	Says(Status),
	SaysAfter(Duration, Status),
	/// Receives the lookup and never answers.
	Holds,
	/// Never completes a connect, so it receives nothing.
	Unconnected,
	/// Receives the lookup and ends the stream with no answer.
	Fails,
	/// Answers with a frame of another size.
	Malformed,
}
use Does::*;

/// One lookup a node received, and how long after the fixture was made.
struct Received {
	node: u32,
	at: Duration,
	meta: MutationOutcomeRequestMeta,
}

struct Scenario {
	client: Arc<WendelonClient>,
	provider: Arc<PendingAt>,
	received: Arc<std::sync::Mutex<Vec<Received>>>,
	request: MutationOutcomeRequest,
	_network: Arc<SimulatedTransportNetwork>,
}

struct OutcomeNode {
	id: u32,
	does: Does,
	made: tokio::time::Instant,
	received: Arc<std::sync::Mutex<Vec<Received>>>,
}

#[async_trait::async_trait]
impl HrftService for OutcomeNode {
	async fn handle_frame(
		&self,
		_context: RequestContext,
		frame: HrftFrame,
	) -> std::io::Result<Option<HrftFrame>> {
		assert_eq!(frame.header.msg_type, MsgType::MUTATION_OUTCOME_REQ.0);
		self.received.lock().unwrap().push(Received {
			node: self.id,
			at: self.made.elapsed(),
			meta: bytemuck::pod_read_unaligned(&frame.meta),
		});
		let resolution = match self.does {
			Says(resolution) => resolution,
			SaysAfter(delay, resolution) => {
				tokio::time::sleep(delay).await;
				resolution
			}
			Holds => std::future::pending().await,
			Unconnected => unreachable!("no connect to this node completes"),
			Fails => return Err(std::io::Error::other("scripted: no answer")),
			Malformed => Status::UNKNOWN,
		};
		let mut response: MutationOutcomeResponseMeta = bytemuck::Zeroable::zeroed();
		response.resolution = resolution;
		let mut meta = bytemuck::bytes_of(&response).to_vec();
		if matches!(self.does, Malformed) {
			meta.truncate(8);
		}
		Ok(Some(HrftFrame {
			header: FrameHeader {
				magic: HRFT_MAGIC,
				version: 1,
				msg_type: MsgType::MUTATION_OUTCOME_RESP.0,
				flags: 0,
				stream_id: frame.header.stream_id,
				meta_len: meta.len() as u32,
				arrow_len: 0,
				trailing_len: 0,
			},
			meta: PooledBuf::orphan(meta),
			arrow_payload: None,
			trailing: None,
		}))
	}
}

impl Scenario {
	fn new(does: [Does; 3]) -> Self {
		let received: Arc<std::sync::Mutex<Vec<Received>>> = Default::default();
		let made = tokio::time::Instant::now();
		let network = Arc::new(SimulatedTransportNetwork::default());
		let mut pending = u32::MAX;
		for (id, does) in NODES.into_iter().zip(does) {
			if matches!(does, Unconnected) {
				assert_eq!(pending, u32::MAX, "the provider holds one node's connects");
				pending = id;
			}
			let service = Arc::new(OutcomeNode {
				id,
				does,
				made,
				received: received.clone(),
			});
			network.publish(node(id), &address(id), service);
		}
		let provider = Arc::new(PendingAt {
			inner: SimulatedTransportProvider::new(
				node(99),
				network.clone(),
				crate::network::pool::BufPool::new(64, 1024 * 1024),
				TIER,
			),
			pending: std::sync::atomic::AtomicU32::new(pending),
			dials: AtomicUsize::new(0),
			slow: std::sync::atomic::AtomicU32::new(u32::MAX),
		});
		let client = WendelonClient::new(WendelonClientConfig {
			local_tiers: TransportTierSet::empty().with(TIER),
			providers: [(TIER, provider.clone() as Arc<dyn TransportProvider>)].into(),
			bootstrap: status_of(ENTER),
			topology: static_topology(),
			pool_max_retained: 64,
			pool_max_cap_bytes: 1024 * 1024,
		});
		Self {
			client,
			provider,
			received,
			request: MutationOutcomeRequest {
				tenant_id: TenantId::new(7),
				operation_id: ClientWriteId {
					client_uuid: uuid_v7(),
					sequence_no: 1,
					idempotency_ttl_ms: 30_000,
					_pad: 0,
				},
			},
			_network: network,
		}
	}

	/// The lookup's answer and how long it took.
	async fn look_up(&self) -> (std::io::Result<MutationOutcomeResult>, Duration) {
		let started = tokio::time::Instant::now();
		let answer = self
			.client
			.resolve_mutation_outcome(self.request.clone())
			.await;
		(answer, started.elapsed())
	}

	/// The nodes that received the lookup, in order. Each was asked for this operation.
	fn asked(&self) -> Vec<u32> {
		let received = self.received.lock().unwrap();
		for lookup in received.iter() {
			assert_eq!(lookup.meta.operation_id, self.request.operation_id);
			assert_eq!(lookup.meta.tenant_id, self.request.tenant_id);
		}
		received.iter().map(|lookup| lookup.node).collect()
	}
}

/// Whether `took` is `expected`, give or take the timers' granularity.
fn about(took: Duration, expected: Duration) -> bool {
	took.abs_diff(expected) < Duration::from_millis(50)
}

const SHARE: Duration = MUTATION_RESOLVE_BUDGET.checked_div(3).unwrap();

/// The outcome is at the last node, and the first one is silent: as a killed leader is, it
/// either received the lookup or never completes a connect. The first node gets a third of
/// the budget, and the outcome is found while it is still silent.
#[tokio::test(start_paused = true)]
async fn a_silent_first_node_does_not_hide_the_outcome_a_later_node_has() {
	for (silent, asked) in [
		(Holds, vec![NODES[0], NODES[1], NODES[2]]),
		(Unconnected, vec![NODES[1], NODES[2]]),
	] {
		let scenario = Scenario::new([silent, Says(Status::UNKNOWN), Says(Status::PRESENT)]);
		let (answer, took) = scenario.look_up().await;
		assert_eq!(scenario.asked(), asked, "{silent:?}: {answer:?}");
		let answer = answer.unwrap_or_else(|error| panic!("{silent:?}: {error}"));
		assert_eq!(answer.response.resolution, Status::PRESENT, "{silent:?}");
		assert!(about(took, SHARE), "{silent:?}: {took:?}");
	}
}

/// What three nodes' answers come to. PRESENT ends the lookup. EXPIRED outranks a node
/// without an answer, and a node without an answer outranks UNKNOWN: it may be the one that
/// holds the outcome.
#[tokio::test(start_paused = true)]
async fn the_answers_of_three_nodes_keep_their_precedence() {
	let (unknown, present, expired) = (
		Says(Status::UNKNOWN),
		Says(Status::PRESENT),
		Says(Status::EXPIRED),
	);
	let unavailable = Says(Status::UNAVAILABLE);
	let invalid = Says(Status::INVALID_REQUEST);
	let no_such_status = Says(Status(99));
	// The nodes, the answer, and how many of them received the lookup.
	let cases: [([Does; 3], Result<Status, ErrorKind>, usize); 26] = [
		([unknown, unknown, unknown], Ok(Status::UNKNOWN), 3),
		([present, Holds, Holds], Ok(Status::PRESENT), 1),
		([expired, unknown, present], Ok(Status::PRESENT), 3),
		([unavailable, unknown, present], Ok(Status::PRESENT), 3),
		([unavailable, Holds, present], Ok(Status::PRESENT), 3),
		([Holds, expired, present], Ok(Status::PRESENT), 3),
		([Malformed, Fails, present], Ok(Status::PRESENT), 3),
		([expired, unknown, unknown], Ok(Status::EXPIRED), 3),
		([unavailable, unknown, expired], Ok(Status::EXPIRED), 3),
		([expired, Holds, unknown], Ok(Status::EXPIRED), 3),
		([Holds, unknown, expired], Ok(Status::EXPIRED), 3),
		([Unconnected, expired, unknown], Ok(Status::EXPIRED), 2),
		// Two UNKNOWN answers and one node that gave none.
		([Holds, unknown, unknown], Err(ErrorKind::TimedOut), 3),
		([unknown, Holds, unknown], Err(ErrorKind::TimedOut), 3),
		([unknown, unknown, Holds], Err(ErrorKind::TimedOut), 3),
		([Unconnected, unknown, unknown], Err(ErrorKind::TimedOut), 2),
		([Fails, unknown, unknown], Err(ErrorKind::UnexpectedEof), 3),
		([unknown, unknown, Fails], Err(ErrorKind::UnexpectedEof), 3),
		([unavailable, unknown, unknown], Err(ErrorKind::TimedOut), 3),
		([unknown, unknown, unavailable], Err(ErrorKind::TimedOut), 3),
		(
			[Malformed, unknown, unknown],
			Err(ErrorKind::InvalidData),
			3,
		),
		// The first node without an answer is the one the error is about.
		([Malformed, Holds, unknown], Err(ErrorKind::InvalidData), 3),
		// These end the lookup where they are found.
		([unknown, invalid, present], Err(ErrorKind::InvalidInput), 2),
		([Holds, invalid, present], Err(ErrorKind::InvalidInput), 2),
		(
			[unknown, no_such_status, present],
			Err(ErrorKind::InvalidData),
			2,
		),
		(
			[Holds, no_such_status, present],
			Err(ErrorKind::InvalidData),
			2,
		),
	];
	let mut wrong = Vec::new();
	for (does, expected, received) in cases {
		let scenario = Scenario::new(does);
		let (answer, took) = scenario.look_up().await;
		let answer = answer
			.map(|answer| answer.response.resolution)
			.map_err(|error| error.kind());
		let asked = scenario.asked().len();
		if (answer, asked) != (expected, received) || took > MUTATION_RESOLVE_BUDGET + SHARE {
			wrong.push(format!(
				"{does:?}: {answer:?} from {asked} nodes in {took:?}, not {expected:?} from {received}"
			));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Nobody answers: each node is asked once, in its own third of the budget, and the lookup
/// ends at the budget with no outcome.
#[tokio::test(start_paused = true)]
async fn when_every_node_is_silent_each_is_asked_once_within_the_one_budget() {
	let scenario = Scenario::new([Holds; 3]);
	let (answer, took) = scenario.look_up().await;
	let error = answer.expect_err("no outcome is asserted");
	assert_eq!(error.kind(), ErrorKind::TimedOut);
	assert!(
		error.to_string().ends_with(&format!("node {}", NODES[0])),
		"{error}"
	);
	assert_eq!(scenario.asked(), NODES);
	for (turn, lookup) in (0..).zip(scenario.received.lock().unwrap().iter()) {
		assert!(about(lookup.at, SHARE * turn), "{turn}: {:?}", lookup.at);
	}
	assert!(about(took, MUTATION_RESOLVE_BUDGET), "{took:?}");
}

/// A node that answers at once leaves its time to the ones after it: the second of three then
/// has half of the budget, not a third.
#[tokio::test(start_paused = true)]
async fn a_quick_answer_leaves_its_time_to_the_nodes_after_it() {
	let slow = SHARE + Duration::from_secs(1);
	for (does, expected) in [
		(
			[
				Says(Status::UNKNOWN),
				SaysAfter(slow, Status::PRESENT),
				Holds,
			],
			Ok(Status::PRESENT),
		),
		// Control: the first of three has a third.
		(
			[
				SaysAfter(slow, Status::PRESENT),
				Says(Status::UNKNOWN),
				Says(Status::UNKNOWN),
			],
			Err(ErrorKind::TimedOut),
		),
	] {
		let (answer, took) = Scenario::new(does).look_up().await;
		let answer = answer
			.map(|answer| answer.response.resolution)
			.map_err(|error| error.kind());
		assert_eq!(answer, expected, "{does:?} in {took:?}");
	}
}

/// A caller that stops waiting ends the lookup there: no later node is asked.
#[tokio::test(start_paused = true)]
async fn a_lookup_its_caller_gave_up_asks_no_further_node() {
	let scenario = Scenario::new([Holds, Says(Status::UNKNOWN), Says(Status::PRESENT)]);
	let patience = SHARE / 2;
	tokio::time::timeout(patience, scenario.look_up())
		.await
		.expect_err("the first node is still silent");
	assert_eq!(scenario.asked(), [NODES[0]]);
	tokio::time::sleep(MUTATION_RESOLVE_BUDGET * 2).await;
	assert_eq!(scenario.asked(), [NODES[0]], "nothing was left running");
}

/// The caller is not scheduled again until after the whole budget, while the first node holds
/// or answers the lookup. No connect to the second node is started then. A reply that came in
/// time for the caller to find it is kept, and an UNKNOWN is still not the answer: two nodes
/// were not asked.
#[tokio::test(start_paused = true)]
async fn a_caller_resumed_after_the_budget_asks_no_further_node() {
	let soon = Duration::from_secs(1);
	for (first, expected) in [
		(Holds, Err(NODES[0])),
		(SaysAfter(soon, Status::UNKNOWN), Err(NODES[1])),
		(SaysAfter(soon, Status::EXPIRED), Ok(Status::EXPIRED)),
		(SaysAfter(soon, Status::PRESENT), Ok(Status::PRESENT)),
	] {
		let scenario = Scenario::new([first, Unconnected, Says(Status::PRESENT)]);
		let mut lookup = std::pin::pin!(scenario.look_up());
		tokio::time::timeout(soon / 2, &mut lookup)
			.await
			.expect_err("the first node has not answered yet");
		assert_eq!(scenario.asked(), [NODES[0]], "{first:?}");
		// Everything but the lookup runs on.
		tokio::time::sleep(MUTATION_RESOLVE_BUDGET + soon).await;
		let (answer, _) = lookup.await;
		assert_eq!(
			scenario.provider.dials.load(Ordering::SeqCst),
			0,
			"{first:?}: a connect after the budget, {answer:?}"
		);
		assert_eq!(scenario.asked(), [NODES[0]], "{first:?}");
		match (answer, expected) {
			(Ok(answer), Ok(status)) => {
				assert_eq!(answer.response.resolution, status, "{first:?}")
			}
			(Err(error), Err(named)) => {
				assert_eq!(error.kind(), ErrorKind::TimedOut, "{first:?}");
				assert!(
					error.to_string().ends_with(&format!("node {named}")),
					"{first:?}: {error}"
				);
			}
			(answer, _) => panic!("{first:?}: {answer:?}, not {expected:?}"),
		}
	}
}
