//! Wendelon ADR 0149: a claim built from facts read under the state guard and rows hashed
//! after it is the claim the one-pass builder built, or the same stop, in the same order.

use super::*;

/// The builder as it was before ADR 0149, kept verbatim as the oracle.
#[allow(clippy::too_many_arguments)]
fn old_build_claim(
	state: &SmState,
	local: Signer,
	key: ParentKey,
	request_digest: [u8; 32],
	descriptor: &TableSchemaDescriptor,
	batch: &RecordBatch,
	positions: &[u64],
	commit_hlc: HybridTimestamp,
) -> Result<Claim, ClaimStop> {
	use crate::network::data_server::write_stall_trace::ClaimCheck as Check;
	let stalled = ClaimStop::Stalled;
	let refused = || ClaimStop::Settled(Settled::Refused(WriteStatus::INTERNAL_ERROR));
	let decisions = state
		.decisions
		.as_ref()
		.ok_or(stalled(Check::NoDecisions))?;
	let lineage_at = |position: u64| {
		decisions
			.lineages()
			.range(..=position)
			.next_back()
			.filter(|(_, lineage)| position <= lineage.range_end)
			.map(|(start, lineage)| (*start, *lineage))
	};
	let first = *positions.first().ok_or_else(refused)?;
	let (_, first_lineage) = lineage_at(first).ok_or(stalled(Check::FirstLineage))?;
	if first_lineage.holder.id != local.node || first_lineage.incarnation != local.incarnation {
		return Err(ClaimStop::Settled(Settled::Redirect(first_lineage.holder)));
	}
	let (_, config) = state
		.epoch_history
		.last_key_value()
		.ok_or(stalled(Check::Epoch))?;
	state
		.tenants
		.get(&key.tenant)
		.ok_or(stalled(Check::Tenant))?;
	// ADR 0173: every data member, counted here from the epoch and not taken from the
	// placement code this function checks.
	let membership = crate::network::ring::membership_from_epoch_config(config);
	let ring = crate::network::ring::RingState::build(&membership, membership.data_width());
	let segments = ring.replica_segments();
	let mut groups: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
	for (row, position) in positions.iter().enumerate() {
		let segment = segments
			.iter()
			.find(|segment| segment.start <= *position && *position <= segment.end)
			.ok_or(stalled(Check::Segment))?;
		groups.entry(segment.start).or_default().push(row as u32);
	}
	let mut children = Vec::with_capacity(groups.len());
	let mut coordinator = None;
	for (segment_start, rows) in groups {
		let segment = segments
			.iter()
			.find(|segment| segment.start == segment_start)
			.expect("grouped by an existing segment");
		let low = rows
			.iter()
			.map(|row| positions[*row as usize])
			.min()
			.expect("a non-empty group");
		let high = rows
			.iter()
			.map(|row| positions[*row as usize])
			.max()
			.expect("a non-empty group");
		let (lineage_start, lineage) = lineage_at(low).ok_or(stalled(Check::ChildLineage))?;
		let current = |node: u32| {
			state
				.incarnations
				.get(&node)
				.and_then(|registry| registry.current)
				.map(|incarnation| Signer { node, incarnation })
		};
		let plan = segment
			.replicas
			.iter()
			.map(|node| current(node.id))
			.collect::<Option<Vec<_>>>()
			.ok_or(stalled(Check::Plan))?;
		let sub = arrow::compute::take_record_batch(
			batch,
			&arrow::array::UInt32Array::from(rows.clone()),
		)
		.map_err(|_| Settled::Refused(WriteStatus::INTERNAL_ERROR))?;
		let request = child_request_meta(
			&key,
			descriptor.table_object_id,
			descriptor.schema_generation,
			sub.num_rows(),
			commit_hlc,
		)
		.map_err(|_| Settled::Refused(WriteStatus::INTERNAL_ERROR))?;
		let (_, manifest) = crate::network::data_server::child_writes::child_versions_keyed(
			&request,
			&sub,
			descriptor,
			commit_hlc,
			crate::network::data_server::child_writes::RowKeys::of_request(descriptor, &rows),
		)
		.map_err(|_| Settled::Refused(WriteStatus::INTERNAL_ERROR))?;
		if rows.contains(&0) {
			coordinator = Some(children.len() as u16);
		}
		children.push(ChildClaim {
			buckets: crate::consensus::decisions::conflicts::Buckets::for_manifest(
				descriptor, &manifest,
			),
			range_start: low,
			range_end: high,
			lineage: LineageRef {
				range_start: lineage_start,
				generation: lineage.generation,
			},
			holder: Signer {
				node: lineage.holder.id,
				incarnation: lineage.incarnation,
			},
			plan,
			rows: manifest.len() as u32,
			content: crate::network::data_server::child_writes::manifest_content(&manifest),
		});
	}
	Ok(Claim {
		read_cut: None,
		key,
		request_digest,
		commit_hlc,
		coordinator: coordinator.ok_or(stalled(Check::Coordinator))?,
		first_row_position: first,
		children,
		operation: crate::consensus::decisions::Operation::Write,
	})
}

fn same(
	what: &str,
	state: &SmState,
	local: Signer,
	batch: &RecordBatch,
	positions: &[u64],
) -> Result<Claim, ClaimStop> {
	let descriptor = descriptor(true);
	let key = key(&descriptor);
	let split = build_claim(
		state,
		local,
		key,
		[1; 32],
		&descriptor,
		batch,
		positions,
		HLC,
	);
	let whole = old_build_claim(
		state,
		local,
		key,
		[1; 32],
		&descriptor,
		batch,
		positions,
		HLC,
	);
	assert_eq!(split, whole, "{what}");
	if let (Ok(split), Ok(whole)) = (&split, &whole) {
		assert_eq!(
			crate::consensus::decisions::claim_digest(split),
			crate::consensus::decisions::claim_digest(whole),
			"{what}"
		);
	}
	split
}

fn holder_of(state: &SmState, position: u64) -> Signer {
	let lineage = state
		.decisions
		.as_ref()
		.unwrap()
		.lineages()
		.range(..=position)
		.next_back()
		.unwrap()
		.1;
	Signer {
		node: lineage.holder.id,
		incarnation: lineage.incarnation,
	}
}

#[test]
fn a_claim_over_several_segments_builds_the_same_split() {
	let descriptor = descriptor(true);
	let state = table_state(&descriptor);
	let rows = batch(&descriptor, 0..60);
	let positions = positions(&descriptor, &rows);
	let local = holder_of(&state, positions[0]);
	let built = same("60 spread rows", &state, local, &rows, &positions).unwrap();
	assert!(built.children.len() > 1, "several groups");
	let stranger = fixture::signer(local.node % 3 + 1);
	assert!(matches!(
		same("a stranger", &state, stranger, &rows, &positions),
		Err(ClaimStop::Settled(Settled::Redirect(_)))
	));
}

/// Two groups on segments of different primaries. The first group's rows repeat a key, so it
/// fails in hashing; the second group's range was never granted, so it has no lineage and
/// fails in its facts. The first group's failure is returned, as it always was. The missing
/// grant is the second group's alone: since ADR 0173 every group's plan names every member,
/// so a member without an incarnation would fail the first group too.
#[test]
fn an_earlier_groups_hashing_error_wins_over_a_later_groups_facts() {
	let descriptor = descriptor(true);
	let mut segments = crate::network::ring::RingState::build(
		&crate::network::ring::membership_from_epoch_config(&fixture::epoch_config(fixture::EPOCH)),
		1,
	)
	.replica_segments();
	segments.sort_by_key(|segment| segment.start);
	let first = segments[0].clone();
	let second = segments
		.iter()
		.find(|segment| segment.replicas != first.replicas)
		.expect("a later segment of another node")
		.clone();
	let (one, two) = (first.start, second.start);
	// The same state with and without the grant that covers `two`.
	let granted = |skip: Option<u64>| {
		let mut state = fixture::base(1);
		let mut skipped = 0;
		for (holder, range) in fixture::universe() {
			if skip.is_some_and(|position| range.0 <= position && position <= range.1) {
				skipped += 1;
				continue;
			}
			let request = fixture::grant_request(&state, fixture::lease(holder, range, 0, 1_000));
			fixture::apply_next(&mut state, request);
		}
		assert_eq!(skipped, usize::from(skip.is_some()));
		state
			.table_schemas
			.upsert(TENANT, descriptor.clone())
			.unwrap();
		state
	};
	let state = granted(None);
	let local = holder_of(&state, one);
	assert_eq!(first.replicas[0].id, local.node);
	assert_ne!(second.replicas[0].id, local.node);

	let unique = batch(&descriptor, [5, 6, 7].into_iter());
	let repeated = batch(&descriptor, [5, 5, 7].into_iter());
	let positions = [one, one, two];
	// Each failure alone.
	assert!(same("both groups pass", &state, local, &unique, &positions).is_ok());
	assert_eq!(
		same(
			"the first group's hashing",
			&state,
			local,
			&repeated,
			&positions
		),
		Err(ClaimStop::Settled(Settled::Refused(
			WriteStatus::INTERNAL_ERROR
		)))
	);
	let state = granted(Some(two));
	assert_eq!(holder_of(&state, one), local);
	assert_eq!(
		same(
			"the second group's facts",
			&state,
			local,
			&unique,
			&positions
		),
		Err(ClaimStop::Stalled(
			crate::network::data_server::write_stall_trace::ClaimCheck::ChildLineage
		))
	);
	// Both: the earlier group's hashing error wins.
	assert_eq!(
		same("both failures", &state, local, &repeated, &positions),
		Err(ClaimStop::Settled(Settled::Refused(
			WriteStatus::INTERNAL_ERROR
		)))
	);
}
