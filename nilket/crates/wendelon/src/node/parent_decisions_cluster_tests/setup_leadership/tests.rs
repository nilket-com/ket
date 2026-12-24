//! Establish a leader for fixture setup, before creating a schema, partitioning a
//! route or arming the GC owner's compaction pause.
use super::*;
use openraft::{ServerState, Vote};
use tokio::time::Instant;

tokio::task_local! {
	// A control may observe real setter calls made by this fixture helper. The
	// observer neither changes the Raft configuration nor drives an election.
	pub(super) static ELECTION_CHANGES: std::sync::Arc<std::sync::Mutex<Vec<(u32, bool)>>>;
}

pub(super) struct ElectionGuard<'a>(Box<dyn Fn(bool) + Send + Sync + 'a>);

impl Drop for ElectionGuard<'_> {
	fn drop(&mut self) {
		(self.0)(true);
	}
}

/// The guard already owns restoration when the first election is disabled.
/// Dropping the acquisition future at a core barrier therefore restores it too.
async fn guard_all<'a>(
	set_elect: impl Fn(bool) + Send + Sync + 'a,
	barriers: impl std::future::Future<Output = Result<(), String>>,
) -> Result<ElectionGuard<'a>, String> {
	let guard = ElectionGuard(Box::new(set_elect));
	(guard.0)(false);
	barriers.await?;
	Ok(guard)
}

pub(super) async fn guard_members(
	cl: &Cluster,
	owner: Option<u32>,
) -> Result<ElectionGuard<'_>, String> {
	let members = move || {
		cl.nodes
			.iter()
			.filter(move |n| Some(n.local_node.id) != owner)
	};
	guard_all(
		move |enabled| {
			for node in members() {
				node.raft.runtime_config().elect(enabled);
				let _ = ELECTION_CHANGES.try_with(|changes| {
					changes.lock().unwrap().push((node.local_node.id, enabled));
				});
			}
		},
		async {
			for node in members() {
				node.raft
					.with_raft_state(|_| ())
					.await
					.map_err(|e| format!("election barrier: {e}"))?;
			}
			Ok(())
		},
	)
	.await
}

pub(super) fn views(cl: &Cluster) -> Vec<(u32, u32, ServerState, u64, Option<u32>, Vote<u32>)> {
	cl.nodes
		.iter()
		.map(|n| {
			let m = n.raft.metrics().borrow().clone();
			(
				n.local_node.id,
				m.id,
				m.state,
				m.current_term,
				m.current_leader,
				m.vote,
			)
		})
		.collect()
}

/// One point observation. A mapped slot and its core must agree with all three
/// role reports. If the reports straddle a leadership change, wait for convergence.
async fn agreed(cl: &Cluster) -> Option<(u32, Vote<u32>)> {
	let slot = leader_slot_now(cl).await?;
	let node = cl.node(slot);
	let instance = node.raft.metrics().borrow().id;
	let (state, vote) = node
		.raft
		.with_raft_state(|st| (st.server_state, *st.vote_ref()))
		.await
		.ok()?;
	if state != ServerState::Leader || !vote.committed || vote.leader_id.node_id != instance {
		return None;
	}
	cl.nodes
		.iter()
		.all(|n| {
			let m = n.raft.metrics().borrow().clone();
			let expected = if n.local_node.id == slot {
				ServerState::Leader
			} else {
				ServerState::Follower
			};
			m.state == expected && m.current_leader == Some(instance) && m.vote == vote
		})
		.then_some((slot, vote))
}

/// A specified owner already has leader-local work to do. In that case guard its
/// followers and refuse a different leader. Without a specified owner, guard
/// all slots before choosing one. Each caller starts with ordinary elections enabled.
pub(super) async fn pin(
	cl: &Cluster,
	owner: Option<u32>,
	stable: std::time::Duration,
	deadline: Instant,
) -> Result<(ElectionGuard<'_>, u32), String> {
	let establish = async {
		let guard = guard_members(cl, owner).await?;
		let mut prior = None;
		let mut since = Instant::now();
		loop {
			let current = agreed(cl).await;
			if current != prior {
				prior = current;
				since = Instant::now();
			}
			if let Some((slot, _)) = current {
				if owner.is_some_and(|expected| expected != slot) {
					return Err(format!(
						"setup not constructed: leader moved before pin: expected {owner:?}, observed {slot}; {:?}",
						views(cl)
					));
				}
				if since.elapsed() >= stable {
					return Ok((guard, slot));
				}
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	};
	time_advance::within(deadline, "establish setup leader", establish)
		.await
		.map_err(|e| format!("setup not constructed: {e}; {:?}", views(cl)))?
}

type LeaderVote = (u32, Vote<u32>);

#[derive(Debug, PartialEq, Eq)]
enum SchemaStep {
	Acquiring(LeaderVote),
	Released(Option<LeaderVote>),
	Accepted(LeaderVote),
}

/// Only observations may repeat. Once the schema submission starts its result
/// is final, including a redirect or an ambiguous timeout.
async fn submit_schema_once<G, O, A, S>(
	deadline: Instant,
	steps: &mut Vec<SchemaStep>,
	mut observe: impl FnMut() -> O,
	mut acquire: impl FnMut() -> A,
	submit: impl FnOnce(u32) -> S,
) -> Result<u32, String>
where
	O: std::future::Future<Output = Option<LeaderVote>>,
	A: std::future::Future<Output = Result<G, String>>,
	S: std::future::Future<Output = Result<(), String>>,
{
	let establish = async {
		loop {
			let Some(observed) = observe().await else {
				tokio::time::sleep(std::time::Duration::from_millis(20)).await;
				continue;
			};
			steps.push(SchemaStep::Acquiring(observed));
			let guard = acquire().await?;
			let guarded = observe().await;
			if guarded == Some(observed) {
				steps.push(SchemaStep::Accepted(observed));
				return Ok::<_, String>((guard, observed.0));
			}
			drop(guard);
			steps.push(SchemaStep::Released(guarded));
			tokio::time::sleep(std::time::Duration::from_millis(100)).await;
		}
	};
	let (guard, slot) = time_advance::within(deadline, "no agreed guarded leader", establish)
		.await
		.map_err(|e| format!("setup not constructed: {e}"))??;
	if Instant::now() >= deadline {
		return Err("setup not constructed: deadline before submission".into());
	}
	let result = time_advance::within(deadline, "schema Create", submit(slot))
		.await
		.map_err(|e| format!("setup not constructed: uncertain schema submission: {e}"))?;
	result?;
	drop(guard);
	Ok(slot)
}

/// Submit the fixture's schema once at an established leader, then verify its
/// catalog identity at every voter with ordinary elections restored.
pub(super) async fn create_table(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	deadline: Instant,
) -> u32 {
	// All callers enter with ordinary runtime elections enabled. The Raft config
	// records the construction setting; the runtime handle has no getter.
	assert!(
		cluster.nodes.iter().all(|n| n.raft.config().enable_elect),
		"setup not constructed: elections disabled by configuration"
	);
	let mut steps = Vec::new();
	let leader = submit_schema_once(
		deadline,
		&mut steps,
		|| agreed(cluster),
		|| guard_members(cluster, None),
		|slot| async move {
			let response = cluster
				.node(slot)
				.raft
				.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
					schema_update(descriptor),
				))
				.await
				.map_err(|e| {
					format!("setup not constructed: uncertain schema submission: {e:?}")
				})?;
			assert_eq!(
				response.data,
				crate::consensus::WendelonResponse::Success,
				"schema Create application response"
			);
			Ok(())
		},
	)
	.await
	.unwrap_or_else(|e| panic!("{e}; schema setup {steps:?}; {:?}", views(cluster)));
	until_settled(cluster, descriptor).await;
	let applied_by = tokio::time::Instant::now() + BOUND;
	for node in &cluster.nodes {
		phase_within(
			applied_by,
			"each voter applies the requested table",
			|| {
				node.state_machine.read_state(|state| {
					state
						.table_schemas
						.latest_by_id(TenantId::ZERO, descriptor.table_object_id)
						.map(|d| {
							(
								d.table_object_id,
								d.namespace.clone(),
								d.table_name.clone(),
								d.schema_generation,
							)
						})
				})
			},
			|actual| {
				actual.as_ref().is_some_and(|(id, ns, name, gen_no)| {
					*id == descriptor.table_object_id
						&& ns == &descriptor.namespace
						&& name == &descriptor.table_name
						&& *gen_no == descriptor.schema_generation
				})
			},
		)
		.await
		.unwrap_or_else(|e| panic!("slot {} schema: {e}", node.local_node.id));
	}
	leader
}

pub(super) fn lsm_sample(cl: &Cluster, owner: u32) -> String {
	let control = &cl.node(owner).handles.lsm_compaction_control;
	format!(
		"roles(slot, instance, state, term, leader, vote) {:?}; slot {owner}: tick_call {:?}, paused {}, stopped {}, admitted {}",
		views(cl),
		control.tick_call(),
		control.is_paused(),
		control.is_stopped(),
		control.admitted_ticks()
	)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_observed_new_leader_disqualifies_the_previous_gc_owner_at_setup() {
	let (cl, _, _) = ready().await;
	let deadline = Instant::now() + BOUND;
	let (guard, old) = pin(&cl, None, std::time::Duration::ZERO, deadline)
		.await
		.unwrap();
	drop(guard);
	let next = NODES.into_iter().find(|slot| *slot != old).unwrap();
	let raft = &cl.node(next).raft;
	let instance = raft.metrics().borrow().id;
	let make_change = async {
		let mut pause = std::time::Duration::from_millis(200);
		loop {
			if agreed(&cl).await.is_some_and(|(slot, _)| slot == next) {
				break;
			}
			if raft.metrics().borrow().current_leader != Some(instance) {
				raft.trigger().elect().await.unwrap();
			}
			tokio::time::sleep(pause).await;
			pause = (pause * 2).min(std::time::Duration::from_millis(3200));
		}
	};
	time_advance::within(
		deadline,
		"control: observe a new committed leader",
		make_change,
	)
	.await
	.unwrap_or_else(|e| panic!("control not constructed: {e}; {:?}", views(&cl)));
	match pin(&cl, Some(old), std::time::Duration::ZERO, deadline).await {
		Err(e) => assert!(
			e.starts_with("setup not constructed: leader moved before pin"),
			"{e}"
		),
		Ok(_) => panic!("the previous owner passed the leadership recheck"),
	}
	for node in cl.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}

/// K8. The scripted clock controls the observation order and the deadline. The
/// election guard and the single-submission path are the ones used by create_table.
#[tokio::test(start_paused = true)]
async fn schema_setup_rechecks_the_vote_and_restores_elections_before_retry_or_timeout() {
	use std::collections::VecDeque;
	use std::sync::Mutex;

	let a = (41, Vote::new_committed(2, 41));
	let b = (43, Vote::new_committed(3, 43));
	let newer_a = (41, Vote::new_committed(4, 41));
	for (name, samples, block_barrier, expected_steps, expected_setters, expected_slot) in [
		(
			"leader lost between observations",
			vec![
				(true, None),
				(true, Some(a)),
				(false, None),
				(true, Some(b)),
				(false, Some(b)),
			],
			false,
			vec![
				SchemaStep::Acquiring(a),
				SchemaStep::Released(None),
				SchemaStep::Acquiring(b),
				SchemaStep::Accepted(b),
			],
			vec![false, true, false, true],
			Some(43),
		),
		("no elected leader", vec![], false, vec![], vec![], None),
		(
			"deadline while waiting for the election barrier",
			vec![(true, Some(a))],
			true,
			vec![SchemaStep::Acquiring(a)],
			vec![false, true],
			None,
		),
		(
			"same slot but newer committed vote",
			vec![
				(true, Some(a)),
				(false, Some(newer_a)),
				(true, Some(newer_a)),
				(false, Some(newer_a)),
			],
			false,
			vec![
				SchemaStep::Acquiring(a),
				SchemaStep::Released(Some(newer_a)),
				SchemaStep::Acquiring(newer_a),
				SchemaStep::Accepted(newer_a),
			],
			vec![false, true, false, true],
			Some(41),
		),
	] {
		let setters = Mutex::new(Vec::new());
		let mut steps = Vec::new();
		let mut submissions = Vec::new();
		let mut samples = VecDeque::from(samples);
		let result = submit_schema_once(
			Instant::now() + std::time::Duration::from_millis(250),
			&mut steps,
			|| {
				let (ordinary, observed) = samples.pop_front().unwrap_or((true, None));
				assert_eq!(
					setters.lock().unwrap().last().copied().unwrap_or(true),
					ordinary,
					"{name}: election setting when observing {observed:?}"
				);
				std::future::ready(observed)
			},
			|| {
				guard_all(|on| setters.lock().unwrap().push(on), async {
					if block_barrier {
						std::future::pending::<()>().await;
					}
					Ok(())
				})
			},
			|slot| {
				assert_eq!(
					setters.lock().unwrap().last(),
					Some(&false),
					"{name}: guarded submission"
				);
				submissions.push(slot);
				std::future::ready(Ok(()))
			},
		)
		.await;
		if let Some(slot) = expected_slot {
			assert_eq!(result, Ok(slot), "{name}");
		} else {
			assert!(
				result.unwrap_err().contains("no agreed guarded leader"),
				"{name}"
			);
		}
		assert!(samples.is_empty(), "{name}: unused scripted observation");
		assert_eq!(steps, expected_steps, "{name}");
		assert_eq!(*setters.lock().unwrap(), expected_setters, "{name}");
		assert_eq!(
			submissions,
			expected_slot.into_iter().collect::<Vec<_>>(),
			"{name}"
		);
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_first_schema_can_be_created_directly_after_cluster_start() {
	let cluster = Cluster::start().await;
	let slot = create_table(&cluster, &descriptor(), Instant::now() + BOUND).await;
	assert!(NODES.contains(&slot));
	for node in cluster.nodes {
		tokio::time::timeout(BOUND, node.shutdown())
			.await
			.unwrap()
			.unwrap();
	}
}
