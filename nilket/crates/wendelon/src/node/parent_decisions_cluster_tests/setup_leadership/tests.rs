//! Establish a leader for fixture setup, before creating a schema, partitioning a
//! route or arming the GC owner's compaction pause.
use super::*;
use openraft::{ServerState, Vote};
use tokio::time::Instant;

pub(super) struct ElectionGuard<'a>(Vec<&'a WendelonRaft>);

impl Drop for ElectionGuard<'_> {
	fn drop(&mut self) {
		for raft in &self.0 {
			raft.runtime_config().elect(true);
		}
	}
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
	let guard = ElectionGuard(
		cl.nodes
			.iter()
			.filter(|n| Some(n.local_node.id) != owner)
			.map(|n| &n.raft)
			.collect(),
	);
	for raft in &guard.0 {
		raft.runtime_config().elect(false);
	}
	let establish = async {
		for raft in &guard.0 {
			raft.with_raft_state(|_| ())
				.await
				.map_err(|e| format!("election barrier: {e}"))?;
		}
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
					return Ok(slot);
				}
			}
			tokio::time::sleep(std::time::Duration::from_millis(20)).await;
		}
	};
	let slot = time_advance::within(deadline, "establish setup leader", establish)
		.await
		.map_err(|e| format!("setup not constructed: {e}; {:?}", views(cl)))??;
	Ok((guard, slot))
}

/// Submit the fixture's schema once at an established leader, then verify its
/// catalog identity at every voter with ordinary elections restored.
pub(super) async fn create_table(
	cluster: &Cluster,
	descriptor: &TableSchemaDescriptor,
	deadline: Instant,
) -> u32 {
	let (elections, leader) = pin(cluster, None, std::time::Duration::ZERO, deadline)
		.await
		.unwrap();
	let create =
		cluster
			.node(leader)
			.raft
			.client_write(crate::consensus::WendelonRequest::SchemaUpdate(
				schema_update(descriptor),
			));
	let submitted = time_advance::within(deadline, "schema Create", create)
		.await
		.unwrap_or_else(|e| {
			panic!(
				"setup not constructed: uncertain schema submission: {e}; {:?}",
				views(cluster)
			)
		})
		.unwrap_or_else(|e| {
			panic!(
				"setup not constructed: uncertain schema submission: {e:?}; {:?}",
				views(cluster)
			)
		});
	assert_eq!(
		submitted.data,
		crate::consensus::WendelonResponse::Success,
		"schema Create application response"
	);
	drop(elections);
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
