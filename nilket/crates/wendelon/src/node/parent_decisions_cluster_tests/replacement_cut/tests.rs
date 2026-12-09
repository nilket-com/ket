//! Wendelon ADR 0150: the swap control's cut covers its joint configuration.

use super::*;

/// The swap's joint configuration with `leader` kept and `lost` replaced by the
/// replacement, as the control drives it.
fn joint(leader: u32, lost: u32) -> Vec<std::collections::BTreeSet<u32>> {
	let old: std::collections::BTreeSet<u32> = NODES.into_iter().collect();
	let mut new: std::collections::BTreeSet<u32> =
		NODES.into_iter().filter(|id| *id != lost).collect();
	new.insert(ALLOCATED_BASE);
	assert!(new.contains(&leader));
	vec![old, new]
}

fn pairs() -> Vec<(u32, u32)> {
	NODES
		.into_iter()
		.flat_map(|leader| {
			NODES[1..]
				.iter()
				.copied()
				.filter(move |lost| *lost != leader)
				.map(move |lost| (leader, lost))
		})
		.collect()
}

#[test]
fn the_swap_cut_is_every_other_joint_member() {
	for (leader, lost) in pairs() {
		assert_eq!(
			uncut_joint_members(&swap_cut(leader), &joint(leader, lost), leader),
			Vec::<u32>::new(),
			"leader {leader}, lost {lost}"
		);
	}
}

/// The cut before this ADR, the full members other than the leader, leaves
/// exactly the replacement out. The check names it.
#[test]
fn a_cut_of_the_full_members_alone_leaves_the_replacement_out() {
	for (leader, lost) in pairs() {
		let full: Vec<crate::schema::NodeId> = NODES
			.into_iter()
			.filter(|id| *id != leader)
			.map(|id| crate::schema::NodeId { id, _reserved: 0 })
			.collect();
		assert_eq!(
			uncut_joint_members(&full, &joint(leader, lost), leader),
			vec![ALLOCATED_BASE],
			"leader {leader}, lost {lost}"
		);
	}
}
