//! A retained log and its applied control state. The delete coordinator attests to
//! the selection. The real reducer checks each signed record, as on a follower.

use super::*;
use crate::consensus::decisions::{
	DecisionCommand, DeleteOutcome, DeleteRequest, DeleteSelection, LineageRef, MAX_CLAIM_BYTES,
	MAX_DELETE_ROWS, NoopBody, delete_request_digest, delete_row_position,
};
use crate::consensus::raft_storage::apply_at_leader_for_test;
use crate::schema::{HybridTimestamp, Identity};
use openraft::{CommittedLeaderId, LogId};

fn statement(rows: usize) -> (DeleteRequest, u64) {
	let request = DeleteRequest {
		table: fixture::TABLE,
		schema_generation: 1,
		rows: (0..rows)
			.map(|n| {
				let mut bytes = [0; 32];
				bytes[..2].copy_from_slice(&(n as u16).to_be_bytes());
				Identity::new(bytes)
			})
			.collect(),
	};
	assert!(request.is_canonical());
	let table = fixture::fixture_table();
	let position = request
		.rows
		.iter()
		.map(|row| delete_row_position(fixture::TENANT, &table, *row).unwrap())
		.min()
		.unwrap();
	(request, position)
}

fn record(
	state: &SmState,
	statement: &(DeleteRequest, u64),
	sequence: u64,
	cut: u64,
) -> WendelonRequest {
	let (request, position) = statement;
	let (&range_start, lineage) = state
		.decisions
		.as_ref()
		.unwrap()
		.lineages()
		.range(..=*position)
		.next_back()
		.unwrap();
	assert!(*position <= lineage.range_end);
	let coordinator = fixture::signer(lineage.holder.id);
	let body = NoopBody {
		key: fixture::key(fixture::T0, sequence),
		request_digest: delete_request_digest(fixture::TENANT, request),
		request: request.clone(),
		selection: DeleteSelection {
			cut,
			outcomes: vec![
				DeleteOutcome::AlreadyDeleted {
					winner_rsv: 0, // a certified base winner
					winner_hlc: HybridTimestamp {
						physical_ms: fixture::T0 - 1,
						logical: 0,
						node_id: 1
					},
				};
				request.rows.len()
			],
		},
		position: *position,
		coordinator,
		lineage: LineageRef {
			range_start,
			generation: lineage.generation,
		},
	};
	assert!(postcard::to_stdvec(&body).unwrap().len() as u64 <= MAX_CLAIM_BYTES);
	WendelonRequest::Decision(DecisionCommand::RecordNoop {
		noop: fixture::sign_for_test(body, coordinator),
		stamp_ms: fixture::T0,
	})
}

pub(super) struct History {
	pub(super) state: SmState,
	pub(super) entries: Vec<Entry<Config>>,
	pub(super) next: WendelonRequest,
}

pub(super) fn build(last: u64, large: bool) -> History {
	build_in(last, large, false)
}

/// The same history in a ring whose membership has node 4 as a learner.
pub(super) fn build_with_learner(last: u64) -> History {
	build_in(last, false, true)
}

fn build_in(last: u64, large: bool, learner: bool) -> History {
	let mut state = fixture::base(3);
	if learner {
		state.last_membership = fixture::membership_of(&[&[1, 2, 3]], &[4]);
	}
	let id = |index| LogId::new(CommittedLeaderId::new(1, 1), index);
	let mut entries = vec![
		Entry {
			log_id: LogId::default(),
			payload: EntryPayload::Blank,
		},
		Entry {
			log_id: id(1),
			payload: EntryPayload::Membership(state.last_membership.membership().clone()),
		},
	];
	let small = statement(1);
	let wide = statement(MAX_DELETE_ROWS);
	// Only the two coordinating positions need leases. This keeps the exact
	// log indices independent of the number of virtual nodes in the ring.
	for (holder, range) in fixture::universe() {
		if ![small.1, wide.1]
			.iter()
			.any(|&p| range.0 <= p && p <= range.1)
		{
			continue;
		}
		let grant = fixture::grant_request(&state, fixture::lease(holder, range, 0, 1000));
		let index = entries.len() as u64;
		assert!(
			matches!(apply_at_leader_for_test(&mut state,grant.clone(),index,1),
            WendelonResponse::LeaseResults(r) if r.results()[0].granted)
		);
		entries.push(Entry {
			log_id: id(index),
			payload: EntryPayload::Normal(grant),
		});
	}
	let filler_index = entries.len() as u64;
	let filler = record(&state, &small, 1, filler_index - 1);
	for index in filler_index..=last {
		// Use a recorded retry as the small filler. Each wide entry has a fresh key.
		let (request, expected) = if large && (512..812).contains(&index) {
			(record(&state, &wide, index, index - 1), index)
		} else {
			(filler.clone(), filler_index)
		};
		assert_eq!(
			apply_at_leader_for_test(&mut state, request.clone(), index, 1),
			terminal(expected)
		);
		let entry = Entry::<Config> {
			log_id: id(index),
			payload: EntryPayload::Normal(request),
		};
		assert!(
			postcard::experimental::serialized_size(&entry).unwrap() + 128
				< MAX_SECTION_BYTES as usize
		);
		entries.push(entry);
	}
	state.last_applied_log_id = Some(id(last));
	let next = record(&state, &small, last + 2, last);
	History {
		state,
		entries,
		next,
	}
}
