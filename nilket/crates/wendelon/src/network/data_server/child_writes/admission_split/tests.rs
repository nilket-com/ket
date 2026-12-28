//! Wendelon ADR 0149: a child planned from facts read under the state guard and rows hashed
//! after it is the child the one-pass planner planned: the same plan, or the same refusal.

use super::*;
use crate::consensus::decisions::{DeleteRequest, Operation};

/// The planner as it was before ADR 0149, kept verbatim as the oracle.
#[allow(clippy::too_many_arguments)]
fn old_plan_child_keyed(
	state: &SmState,
	local: crate::consensus::decisions::Signer,
	sender: u32,
	role: ChildRole,
	meta: &ChildWriteMeta,
	batch: RecordBatch,
	given: GivenKeys,
	lease_covers: impl Fn(u64, u64) -> bool,
) -> Result<ChildPlan, ChildRefusal> {
	use crate::consensus::decisions::{ChildAckBody, lineage_is_open};
	let decisions = state.decisions.as_ref().ok_or(ChildRefusal::ModeToday)?;
	let body = decisions
		.body(meta.rsv)
		.ok_or(ChildRefusal::UnknownReservation)?;
	if body.claim_digest != meta.claim_digest {
		return Err(ChildRefusal::ClaimMismatch);
	}
	let claim = &body.claim;
	let child = claim
		.children
		.get(usize::from(meta.ordinal))
		.ok_or(ChildRefusal::ClaimMismatch)?;
	let table = parent_table(claim.key.namespace);
	let expected_sender = match role {
		ChildRole::Holder => claim
			.children
			.get(usize::from(claim.coordinator))
			.map(|coordinator| coordinator.holder.node),
		ChildRole::Replica => Some(child.holder.node),
		ChildRole::Repair => child
			.plan
			.iter()
			.map(|member| member.node)
			.find(|member| *member == sender && *member != local.node),
	};
	if expected_sender != Some(sender) {
		return Err(ChildRefusal::WrongSender);
	}
	let current = state
		.incarnations
		.get(&local.node)
		.and_then(|registry| registry.current);
	// ADR 0106 (wendelon): a repair may copy a child naming an ancestor of this
	// store (its recorded promotion chain); it never acknowledges for it.
	let named = child.plan.contains(&local)
		|| (role == ChildRole::Repair
			&& child.plan.iter().any(|member| {
				member.node == local.node
					&& crate::consensus::decisions::in_recorded_ancestry(
						state,
						local.node,
						local.incarnation,
						member.incarnation,
					)
			}));
	if current != Some(local.incarnation) || !named {
		return Err(ChildRefusal::NotInPlan);
	}
	if role == ChildRole::Holder {
		if child.holder != local {
			return Err(ChildRefusal::WrongSender);
		}
		if !lineage_is_open(state, child.lineage, child.holder) {
			return Err(ChildRefusal::LineageClosed);
		}
		if !lease_covers(child.range_start, child.range_end) {
			return Err(ChildRefusal::LeaseMissing);
		}
	}
	let descriptor =
		recorded_table_descriptor(state, claim.key.tenant, table, meta.schema_generation)
			.ok_or(ChildRefusal::SchemaUnknown)?;
	// ADR 0699 S4b, wendelon ADR 0112: a delete child's versions are derived from
	// the recorded claim; its payload only names its rows, which must be exactly
	// the claim's matched rows in this child's range, in identity order.
	let (row_versions, manifest, tombstone) =
		if let crate::consensus::decisions::Operation::Delete { request, selection } =
			&claim.operation
		{
			let rows = crate::network::data_server::deletes::child_rows(
				claim.key.tenant,
				&descriptor,
				request,
				selection,
				child,
			)
			.ok_or(ChildRefusal::ContentMismatch)?;
			if crate::network::data_server::deletes::row_ids_of(&batch).as_ref() != Some(&rows)
				|| request.schema_generation != meta.schema_generation
			{
				return Err(ChildRefusal::ContentMismatch);
			}
			if given != GivenKeys::None {
				return Err(ChildRefusal::Rows(ManifestRefusal::RowKeys(
					"a delete child carries no row keys",
				)));
			}
			let manifest = crate::network::data_server::deletes::child_manifest(
				request,
				&rows,
				claim.commit_hlc,
			);
			let targets = rows.iter().map(|row| request.target(*row)).collect();
			(manifest.clone(), manifest, Some(targets))
		} else {
			let request = child_request_meta(
				&claim.key,
				table,
				meta.schema_generation,
				batch.num_rows(),
				claim.commit_hlc,
			)
			.map_err(|_| ChildRefusal::Rows(ManifestRefusal::Admission("row count".into())))?;
			let append_only = matches!(
				descriptor.row_identity_policy,
				crate::schema::RowIdentityPolicy::AppendOnly
			);
			// Wendelon ADR 0119 D4/D5: the section is decoded only here, once the
			// operation (a write), the policy and the role fix what it holds, and
			// only after the rows are bounded: the batch has exactly this child's
			// count, and the write's N (the checked sum of the claim's child
			// counts) is within the AppendOnly write bound.
			let section = match &given {
				GivenKeys::None => None,
				GivenKeys::Section(bytes) => Some(bytes.as_slice()),
			};
			let refused = |why: &'static str| ChildRefusal::Rows(ManifestRefusal::RowKeys(why));
			let ordinals: Vec<u32>;
			let identities: Vec<crate::schema::Identity>;
			let keys = match (append_only, section) {
				(false, None) => RowKeys::Values,
				(true, Some(bytes)) => {
					let rows = claim_rows(claim).ok_or(ChildRefusal::ClaimMismatch)?;
					if rows > crate::schema::table::TABLE_WRITE_MAX_ROWS as u64 {
						return Err(refused("the write exceeds its row bound"));
					}
					if batch.num_rows() != child.rows as usize {
						return Err(ChildRefusal::ContentMismatch);
					}
					match role {
						ChildRole::Holder | ChildRole::Replica => {
							ordinals = decode_ordinals(bytes, batch.num_rows())
								.map_err(|_| refused("the ordinals do not match the rows"))?;
							// D4: each ordinal lies inside the write of N rows.
							if ordinals.iter().any(|ordinal| u64::from(*ordinal) >= rows) {
								return Err(refused("an ordinal lies outside the write"));
							}
							RowKeys::Ordinals(&ordinals)
						}
						ChildRole::Repair => {
							identities = decode_identities(bytes, batch.num_rows())
								.map_err(|_| refused("the identities do not match the rows"))?;
							RowKeys::Identities(&identities)
						}
					}
				}
				_ => return Err(refused("the row keys do not match the table and role")),
			};
			let (row_versions, manifest) =
				child_versions_keyed(&request, &batch, &descriptor, claim.commit_hlc, keys)
					.map_err(ChildRefusal::Rows)?;
			(row_versions, manifest, None)
		};
	if manifest.len() != child.rows as usize || manifest_content(&manifest) != child.content {
		return Err(ChildRefusal::ContentMismatch);
	}
	let secondary_indexes = WendelonDataServer::secondary_index_admission_descriptors(
		&state.secondary_indexes,
		claim.key.tenant,
		&descriptor,
	);
	Ok(ChildPlan {
		holder: child.holder,
		intent: crate::storage::index::parent_intents::ParentIntent {
			tenant: claim.key.tenant,
			rsv: meta.rsv,
			ordinal: meta.ordinal,
			claim_digest: meta.claim_digest,
			range_start: child.range_start,
			range_end: child.range_end,
			content: child.content,
			manifest,
			state: crate::storage::index::parent_intents::ParentIntentState::Intent,
		},
		descriptor,
		secondary_indexes,
		batch,
		row_versions,
		tombstone,
		ack: ChildAckBody {
			key: claim.key,
			reservation: meta.rsv,
			claim_digest: meta.claim_digest,
			ordinal: meta.ordinal,
			range_start: child.range_start,
			range_end: child.range_end,
			lineage: child.lineage,
			holder_incarnation: child.holder.incarnation,
			rows: child.rows,
			content: child.content,
			acker: local,
		},
	})
}

#[allow(clippy::too_many_arguments)]
fn same(
	what: &str,
	state: &SmState,
	local: Signer,
	sender: u32,
	role: ChildRole,
	meta: &ChildWriteMeta,
	batch: &RecordBatch,
	given: GivenKeys,
) -> Result<ChildPlan, ChildRefusal> {
	let split = plan_child_keyed(
		state,
		local,
		sender,
		role,
		meta,
		batch.clone(),
		given.clone(),
		|_, _| true,
	);
	let whole = old_plan_child_keyed(
		state,
		local,
		sender,
		role,
		meta,
		batch.clone(),
		given,
		|_, _| true,
	);
	assert_eq!(format!("{split:?}"), format!("{whole:?}"), "{what}");
	assert_eq!(split.as_ref().err(), whole.as_ref().err(), "{what}");
	split
}

fn holder(what: &str, r: &Reserved, given: GivenKeys) -> Result<ChildPlan, ChildRefusal> {
	same(
		what,
		&r.state,
		r.holder,
		r.holder.node,
		ChildRole::Holder,
		&r.meta,
		&r.batch,
		given,
	)
}

#[test]
fn a_write_child_plans_the_same_split() {
	let r = reserved(&[(1, "a"), (2, "b"), (3, "c")], 1);
	assert!(holder("a holder write", &r, GivenKeys::None).is_ok());
	let replica = r.claim.children[0]
		.plan
		.iter()
		.copied()
		.find(|member| *member != r.holder)
		.expect("a replica");
	let replicated = same(
		"a replica write",
		&r.state,
		replica,
		r.holder.node,
		ChildRole::Replica,
		&r.meta,
		&r.batch,
		GivenKeys::None,
	);
	assert!(replicated.is_ok());
	// A facts refusal, and a rows refusal.
	let wrong_sender = same(
		"a wrong sender",
		&r.state,
		replica,
		replica.node,
		ChildRole::Replica,
		&r.meta,
		&r.batch,
		GivenKeys::None,
	);
	assert_eq!(wrong_sender.err(), Some(ChildRefusal::WrongSender));
	let other = reserved(&[(1, "a"), (2, "b"), (3, "x")], 1);
	let mismatch = same(
		"other rows",
		&r.state,
		r.holder,
		r.holder.node,
		ChildRole::Holder,
		&r.meta,
		&other.batch,
		GivenKeys::None,
	);
	assert_eq!(mismatch.err(), Some(ChildRefusal::ContentMismatch));
}

#[test]
fn a_delete_child_plans_the_same_split() {
	let mut state = fixture::base(3);
	fixture::grant_all(&mut state);
	let descriptor = fixture::fixture_table();
	state
		.table_schemas
		.upsert(fixture::TENANT, descriptor.clone())
		.unwrap();
	let mut claim = fixture::delete_claim(&state, 1, 1, fixture::T0 - 1);
	let Operation::Delete { request, .. } = &claim.operation else {
		unreachable!("a delete claim");
	};
	let request: DeleteRequest = request.clone();
	let rows = request.rows.clone();
	let manifest =
		crate::network::data_server::deletes::child_manifest(&request, &rows, claim.commit_hlc);
	claim.children[0].content = manifest_content(&manifest);
	let DecisionResult::Reserved { reservation } =
		fixture::reserve(&mut state, &claim, fixture::T0)
	else {
		panic!("reserve the delete");
	};
	let meta = ChildWriteMeta {
		rsv: reservation,
		ordinal: 0,
		claim_digest: crate::consensus::decisions::claim_digest(&claim),
		schema_generation: request.schema_generation,
	};
	let holder = claim.children[0].holder;
	let named = crate::network::data_server::deletes::row_id_batch(&rows).unwrap();
	let plan = same(
		"a delete",
		&state,
		holder,
		holder.node,
		ChildRole::Holder,
		&meta,
		&named,
		GivenKeys::None,
	);
	assert!(plan.is_ok_and(|plan| plan.tombstone.is_some()));
	let other =
		crate::network::data_server::deletes::row_id_batch(&[crate::schema::Identity::new(
			[9; 32],
		)])
		.unwrap();
	let mismatch = same(
		"a delete naming other rows",
		&state,
		holder,
		holder.node,
		ChildRole::Holder,
		&meta,
		&other,
		GivenKeys::None,
	);
	assert_eq!(mismatch.err(), Some(ChildRefusal::ContentMismatch));
	let keyed = same(
		"a delete with row keys",
		&state,
		holder,
		holder.node,
		ChildRole::Holder,
		&meta,
		&named,
		section(encode_ordinals(&[0])),
	);
	assert!(matches!(
		keyed.err(),
		Some(ChildRefusal::Rows(ManifestRefusal::RowKeys(_)))
	));
}

#[test]
fn an_append_only_child_plans_the_same_split_with_its_ordinals() {
	let r = reserved_append_only(&[(1, "a"), (2, "b"), (3, "c")], 1);
	assert!(holder("its own ordinals", &r, section(encode_ordinals(&[0, 1, 2]))).is_ok());
	assert!(
		holder(
			"a repeated ordinal",
			&r,
			section(encode_ordinals(&[0, 0, 2]))
		)
		.is_err()
	);
	assert!(holder("an ordinal at N", &r, section(encode_ordinals(&[0, 1, 3]))).is_err());
}

#[test]
fn a_repair_answer_plans_the_same_split_with_its_identities() {
	let r = reserved_append_only(&[(1, "a"), (2, "b"), (3, "c")], 1);
	let table = r.descriptor.table_object_id;
	let request = child_request_meta(
		&r.claim.key,
		table,
		r.descriptor.schema_generation,
		r.batch.num_rows(),
		r.claim.commit_hlc,
	)
	.unwrap();
	let (in_order, _) = child_versions_keyed(
		&request,
		&r.batch,
		&r.descriptor,
		r.claim.commit_hlc,
		RowKeys::Ordinals(&[0, 1, 2]),
	)
	.unwrap();
	let identities: Vec<_> = in_order
		.iter()
		.map(|version| crate::schema::Identity::new(version.key_identity))
		.collect();
	let repairer = r.claim.children[0]
		.plan
		.iter()
		.copied()
		.find(|member| *member != r.holder)
		.expect("a replica");
	let repaired = same(
		"a repair answer",
		&r.state,
		repairer,
		r.holder.node,
		ChildRole::Repair,
		&r.meta,
		&r.batch,
		section(encode_identities(&identities)),
	);
	assert!(repaired.is_ok(), "{repaired:?}");
	let mut swapped = identities.clone();
	swapped.swap(0, 1);
	assert!(
		same(
			"swapped identities",
			&r.state,
			repairer,
			r.holder.node,
			ChildRole::Repair,
			&r.meta,
			&r.batch,
			section(encode_identities(&swapped)),
		)
		.is_err()
	);
}

#[test]
fn the_off_diagonal_sections_refuse_the_same_split() {
	let append_only = reserved_append_only(&[(1, "a"), (2, "b")], 1);
	assert!(matches!(
		holder(
			"an append-only write without a section",
			&append_only,
			GivenKeys::None
		)
		.err(),
		Some(ChildRefusal::Rows(ManifestRefusal::RowKeys(_)))
	));
	let pk = reserved(&[(1, "a"), (2, "b")], 2);
	assert!(matches!(
		holder(
			"a section on a primary-key table",
			&pk,
			section(encode_ordinals(&[0, 1]))
		)
		.err(),
		Some(ChildRefusal::Rows(ManifestRefusal::RowKeys(_)))
	));
}
