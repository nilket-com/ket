//! ADR 0155. Drive the public CTAS clients through real frames with a scripted ring.
mod mutation_transport;

use std::collections::VecDeque;
use std::io::ErrorKind;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};
use wendelon::client::{ClusterPeerWire, ClusterStatusWire};
use wendelon::network::control_server::{CtasSagaRequestWire, CtasSagaResponseWire};
use wendelon::network::transport::{NodeRole, NodeRoleSet, TransportTier, TransportTierSet};
use wendelon::network::wire;
use wendelon::schema::{MsgType, TenantId};
use wendelon_client::{
	Client, ClientError, CtasDecisionResponseWire, CtasOperationId, CtasProposal, CtasSagaReject,
	CtasSagaResponse, ProposalResponse,
};

const OP: [u8; 16] = [42; 16];
const SAGA: u8 = MsgType::CTAS_SAGA_REQ.0;
const PD: u8 = MsgType::CTAS_DECISION_REQ.0;
const STATUS: u8 = MsgType::STATUS_REQ.0;

fn snapshot(leader: Option<u32>) -> ClusterStatusWire {
	ClusterStatusWire {
		epoch: 1,
		leader,
		replication_factor: 1,
		peers: (1..=4)
			.map(|node_id| {
				let roles = NodeRoleSet::empty().with(NodeRole::Data);
				ClusterPeerWire {
					node_id,
					address: format!("127.0.0.1:{}", 9000 + node_id),
					tier_bits: TransportTierSet::empty()
						.with(TransportTier::QuicIoUring)
						.as_u8(),
					role_bits: if node_id == 4 {
						roles
					} else {
						roles.with(NodeRole::Control)
					}
					.as_u8(),
					capability_bits: 0,
				}
			})
			.collect(),
	}
}

fn resolve() -> CtasProposal {
	CtasProposal::Resolve {
		tenant: TenantId::new(7),
		op: OP,
	}
}

fn saga() -> CtasSagaRequestWire {
	CtasSagaRequestWire::Resolve {
		tenant_id: TenantId::new(7),
		operation_id: CtasOperationId::new(OP),
	}
}

enum Answer {
	Denied,
	Disconnect,
	Malformed,
	Hold,
	Status(Option<u32>),
	Saga(CtasSagaReject, Option<u32>),
	Decision(Vec<u8>),
}

fn decision(response: ProposalResponse) -> Answer {
	Answer::Decision(wire::encode(&CtasDecisionResponseWire { response }).unwrap())
}

fn resolved() -> Answer {
	decision(ProposalResponse::CtasResolved {
		chain: None,
		visible_from: None,
		log_index: 123,
	})
}

struct Step(u32, u8, Answer, u64);

#[derive(Default)]
struct Script {
	steps: VecDeque<Step>,
	sends: Vec<(u32, u8)>,
	active: usize,
}

struct InFlight(Arc<Mutex<Script>>);
impl Drop for InFlight {
	fn drop(&mut self) {
		self.0.lock().unwrap().active -= 1;
	}
}

fn ring(leader: Option<u32>, steps: Vec<Step>) -> (Client, Arc<Mutex<Script>>) {
	let script = Arc::new(Mutex::new(Script {
		steps: steps.into(),
		..Default::default()
	}));
	let log = script.clone();
	let inner = mutation_transport::routed_client(
		snapshot(leader),
		Arc::new(move |node, kind, payload| {
			let mut state = log.lock().unwrap();
			state.sends.push((node.id, kind));
			let Step(target, expected, reply, delay_ms) =
				state.steps.pop_front().expect("unexpected send");
			assert_eq!((node.id, kind), (target, expected));
			match kind {
				PD => assert_eq!(payload, wire::encode(&resolve()).unwrap()),
				SAGA => assert_eq!(payload, wire::encode(&saga()).unwrap()),
				STATUS => assert!(payload.is_empty()),
				_ => panic!("unexpected request"),
			}
			state.active += 1;
			let guard = InFlight(log.clone());
			Box::pin(async move {
				let _guard = guard;
				if delay_ms > 0 {
					sleep(Duration::from_millis(delay_ms)).await;
				}
				Ok(Some(match reply {
					Answer::Denied => return Err(ErrorKind::PermissionDenied.into()),
					Answer::Hold => std::future::pending().await,
					Answer::Disconnect => return Ok(None),
					Answer::Malformed => (MsgType::CTAS_DECISION_RESP.0, vec![255]),
					Answer::Status(id) => {
						(MsgType::STATUS_RESP.0, wire::encode(&snapshot(id)).unwrap())
					}
					Answer::Saga(reason, leader_hint) => (
						MsgType::CTAS_SAGA_RESP.0,
						wire::encode(&CtasSagaResponseWire {
							response: CtasSagaResponse::Rejected(reason),
							leader_hint,
						})
						.unwrap(),
					),
					Answer::Decision(bytes) => (MsgType::CTAS_DECISION_RESP.0, bytes),
				}))
			})
		}),
	);
	(Client::from_inner(inner), script)
}

fn done(script: &Mutex<Script>) {
	let state = script.lock().unwrap();
	assert_eq!(state.active, 0);
	assert!(state.steps.is_empty(), "sends {:?}", state.sends);
}

#[tokio::test(start_paused = true)]
async fn saga_survives_a_held_cached_leader() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(1, SAGA, Answer::Hold, 0),
			Step(2, STATUS, Answer::Status(Some(2)), 0),
			Step(
				2,
				SAGA,
				Answer::Saga(CtasSagaReject::WrongDecisionMode, None),
				5000,
			),
			Step(2, PD, resolved(), 0),
		],
	);
	let start = Instant::now();
	let result = timeout(
		Duration::from_secs(10),
		client.resolve_ctas_saga(TenantId::new(7), CtasOperationId::new(OP)),
	)
	.await;
	assert_eq!(log.lock().unwrap().sends.first(), Some(&(1, SAGA)));
	assert_eq!(
		result.expect("saga stalled on node 1").unwrap(),
		CtasSagaResponse::Rejected(CtasSagaReject::WrongDecisionMode)
	);
	assert_eq!(start.elapsed(), Duration::from_secs(7));
	assert_eq!(client.inner().leader().unwrap().id, 2);
	assert!(matches!(
		client.ctas_decision(&resolve()).await.unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn pd_survives_a_held_cached_leader() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(1, PD, Answer::Hold, 0),
			Step(2, STATUS, Answer::Status(Some(2)), 0),
			Step(2, PD, resolved(), 5000),
		],
	);
	let start = Instant::now();
	let result = timeout(Duration::from_secs(10), client.ctas_decision(&resolve())).await;
	assert_eq!(log.lock().unwrap().sends.first(), Some(&(1, PD)));
	assert!(matches!(
		result.expect("PD stalled on node 1").unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
	assert_eq!(start.elapsed(), Duration::from_secs(7));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn a_stale_snapshot_and_a_hint_cycle_never_revisit_the_first_rpc() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(
				1,
				PD,
				decision(ProposalResponse::NotLeader {
					leader_hint: Some(2),
				}),
				0,
			),
			Step(
				2,
				PD,
				decision(ProposalResponse::NotLeader {
					leader_hint: Some(1),
				}),
				0,
			),
			Step(3, STATUS, Answer::Status(Some(1)), 0),
			Step(3, PD, resolved(), 0),
		],
	);
	assert!(matches!(
		client.ctas_decision(&resolve()).await.unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn saga_hint_alone_does_not_change_the_next_lookup() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(
				1,
				SAGA,
				Answer::Saga(CtasSagaReject::StaleOwner, Some(3)),
				0,
			),
			Step(3, SAGA, Answer::Saga(CtasSagaReject::NotFound, Some(3)), 0),
			Step(1, PD, Answer::Disconnect, 0),
			Step(2, STATUS, Answer::Status(Some(2)), 0),
			Step(2, PD, resolved(), 0),
		],
	);
	assert_eq!(
		client
			.resolve_ctas_saga(TenantId::new(7), CtasOperationId::new(OP))
			.await
			.unwrap(),
		CtasSagaResponse::Rejected(CtasSagaReject::NotFound)
	);
	assert_eq!(client.inner().leader().unwrap().id, 1);
	assert!(matches!(
		client.ctas_decision(&resolve()).await.unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn no_cached_leader_and_a_silent_bootstrap_peer_leave_time_for_apply() {
	let (client, log) = ring(
		None,
		vec![
			Step(1, STATUS, Answer::Hold, 0),
			Step(2, STATUS, Answer::Status(None), 0),
			Step(
				2,
				PD,
				decision(ProposalResponse::NotLeader { leader_hint: None }),
				0,
			),
			Step(3, STATUS, Answer::Status(Some(3)), 0),
			Step(3, PD, resolved(), 5000),
		],
	);
	let start = Instant::now();
	assert!(matches!(
		client.ctas_decision(&resolve()).await.unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
	assert_eq!(start.elapsed(), Duration::from_millis(5400));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn data_only_hint_is_ineligible_and_failed_discovery_still_allows_redirect() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(
				1,
				PD,
				decision(ProposalResponse::NotLeader {
					leader_hint: Some(4),
				}),
				0,
			),
			Step(2, STATUS, Answer::Hold, 0),
			Step(3, STATUS, Answer::Hold, 0),
			// Node 1 is also a bootstrap peer and must stay excluded.
			Step(4, STATUS, Answer::Hold, 0),
			Step(
				2,
				PD,
				decision(ProposalResponse::NotLeader {
					leader_hint: Some(3),
				}),
				0,
			),
			Step(3, PD, resolved(), 5000),
		],
	);
	let start = Instant::now();
	assert!(matches!(
		client.ctas_decision(&resolve()).await.unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
	assert_eq!(start.elapsed(), Duration::from_secs(6));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn all_held_is_one_nine_second_failure_with_no_surviving_work() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(1, PD, Answer::Hold, 0),
			Step(2, STATUS, Answer::Hold, 0),
			Step(3, STATUS, Answer::Hold, 0),
			Step(4, STATUS, Answer::Hold, 0),
			Step(2, PD, Answer::Hold, 0),
			Step(3, PD, Answer::Hold, 0),
		],
	);
	let start = Instant::now();
	assert!(
		matches!(client.ctas_decision(&resolve()).await, Err(ClientError::Io(e)) if e.kind() == ErrorKind::TimedOut)
	);
	assert_eq!(start.elapsed(), Duration::from_secs(9));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn discovery_shares_one_second_across_refreshes_and_preserves_a_slow_rpc() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(1, PD, Answer::Hold, 0),
			Step(2, STATUS, Answer::Hold, 0),
			Step(3, STATUS, Answer::Status(None), 350),
			Step(3, PD, Answer::Hold, 0),
			// Node 2 failed STATUS but is still eligible for an operation answer.
			Step(4, STATUS, Answer::Hold, 0),
			Step(2, PD, resolved(), 4500),
		],
	);
	let start = Instant::now();
	assert!(matches!(
		client.ctas_decision(&resolve()).await.unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
	assert_eq!(start.elapsed(), Duration::from_millis(8500));
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn caller_cancellation_drops_an_inflight_refresh() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(1, SAGA, Answer::Saga(CtasSagaReject::StaleOwner, None), 0),
			Step(2, STATUS, Answer::Hold, 0),
		],
	);
	assert!(
		timeout(
			Duration::from_millis(50),
			client.resolve_ctas_saga(TenantId::new(7), CtasOperationId::new(OP))
		)
		.await
		.is_err()
	);
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn semantic_and_codec_results_are_terminal() {
	use wendelon_client::ProposalRefusal;
	let (client, log) = ring(
		Some(1),
		vec![
			Step(
				1,
				SAGA,
				Answer::Saga(CtasSagaReject::InvalidOperationId, Some(2)),
				0,
			),
			Step(
				1,
				PD,
				decision(ProposalResponse::Indeterminate("pending".into())),
				0,
			),
			Step(
				1,
				PD,
				decision(ProposalResponse::Refused(ProposalRefusal::ModeToday)),
				0,
			),
			Step(1, PD, Answer::Malformed, 0),
			Step(1, PD, Answer::Denied, 0),
		],
	);
	assert_eq!(
		client
			.resolve_ctas_saga(TenantId::new(7), CtasOperationId::new(OP))
			.await
			.unwrap(),
		CtasSagaResponse::Rejected(CtasSagaReject::InvalidOperationId)
	);
	assert!(
		matches!(client.ctas_decision(&resolve()).await.unwrap(), ProposalResponse::Indeterminate(s) if s == "pending")
	);
	assert!(matches!(
		client.ctas_decision(&resolve()).await.unwrap(),
		ProposalResponse::Refused(ProposalRefusal::ModeToday)
	));
	assert!(
		matches!(client.ctas_decision(&resolve()).await, Err(ClientError::Io(e)) if e.kind() == ErrorKind::InvalidData)
	);
	// finish wraps its underlying PermissionDenied in BrokenPipe.
	assert!(
		matches!(client.ctas_decision(&resolve()).await, Err(ClientError::Io(e)) if e.kind() == ErrorKind::PermissionDenied)
	);
	done(&log);
}

#[tokio::test(start_paused = true)]
async fn lost_mutation_replies_never_trigger_read_retries() {
	let wire = mutation_transport::MutationWire::answering(Arc::new(|_, _| None));
	let client = Client::from_inner(mutation_transport::inner_client(&wire));
	client.inner().apply_snapshot(&snapshot(Some(1)));
	let tenant = TenantId::new(7);
	let decision = CtasProposal::Conclude {
		tenant,
		op: OP,
		epoch: 1,
	};
	let mutation = wendelon_client::CtasSagaMutation::MarkChainPinsReleased {
		tenant_id: tenant,
		operation_id: CtasOperationId::new(OP),
		owner_epoch: 1,
	};
	assert!(client.ctas_decision(&decision).await.is_err());
	assert!(client.mutate_ctas_saga(mutation.clone()).await.is_err());
	assert_eq!(
		wire.requests(),
		vec![
			(PD, wire::encode(&decision).unwrap()),
			(
				SAGA,
				wire::encode(&CtasSagaRequestWire::Mutate(mutation)).unwrap()
			),
		]
	);
}

#[tokio::test(start_paused = true)]
async fn three_redirects_are_failure_even_if_the_last_one_has_a_hint() {
	let steps = [(1, 2), (2, 3), (3, 1)]
		.into_iter()
		.map(|(peer, next)| {
			Step(
				peer,
				PD,
				decision(ProposalResponse::NotLeader {
					leader_hint: Some(next),
				}),
				0,
			)
		})
		.collect();
	let (client, log) = ring(Some(1), steps);
	assert!(
		matches!(client.ctas_decision(&resolve()).await,Err(ClientError::Io(e)) if e.kind() == ErrorKind::NotConnected)
	);
	done(&log);
}

// Tokio polls the inner future first. A completed reply wins a tie with the timer.
#[tokio::test(start_paused = true)]
async fn a_ready_answer_at_the_lookup_deadline_is_preserved() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(
				1,
				PD,
				decision(ProposalResponse::NotLeader {
					leader_hint: Some(2),
				}),
				0,
			),
			Step(2, PD, resolved(), 9000),
		],
	);
	let start = Instant::now();
	let reply = client.ctas_decision(&resolve()).await;
	assert_eq!(start.elapsed(), Duration::from_secs(9));
	done(&log);
	assert!(matches!(
		reply.unwrap(),
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
}

#[tokio::test(start_paused = true)]
async fn a_ready_snapshot_at_the_discovery_deadline_is_installed() {
	let (client, log) = ring(
		Some(1),
		vec![
			Step(1, PD, Answer::Disconnect, 0),
			Step(2, STATUS, Answer::Hold, 0),
			Step(3, STATUS, Answer::Hold, 0),
			Step(4, STATUS, Answer::Status(Some(2)), 200),
			Step(2, PD, resolved(), 0),
		],
	);
	let start = Instant::now();
	let reply = client.ctas_decision(&resolve()).await.unwrap();
	assert_eq!(start.elapsed(), Duration::from_secs(1));
	done(&log);
	assert_eq!(client.inner().leader().unwrap().id, 2);
	assert!(matches!(
		reply,
		ProposalResponse::CtasResolved { log_index: 123, .. }
	));
}
