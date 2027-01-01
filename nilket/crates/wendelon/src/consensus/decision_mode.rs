//! Which write-decision authority a store and its cluster run under.
//!
//! `Today` is the default path: bytes, frames and behaviour are unchanged.
//! `ParentDecisions` is selected for a fresh store, by a daemon's configuration
//! (`cluster.decision_authority`, ADR 0721) or programmatically, and a store
//! keeps the authority it was created under. It has its own control-log and
//! snapshot format versions and its own envelope version for Raft frames and
//! forwarded decision proposals, so a binary or peer on the other authority
//! refuses at a boundary before state is applied.
//!
//! It is a fresh, disposable checkpoint, not a durable deployment: it has no
//! backup, no member replacement and no resizing (its membership is fixed at
//! the first admitted write, ADR 0720), and it serves a limited surface. Real
//! signing keys do not change that.

use std::fs::{self, File, OpenOptions};
use std::io::{Error, ErrorKind, Read, Write};
use std::path::Path;

use crate::schema::{
	SNAPSHOT_FORMAT_VERSION, SNAPSHOT_FORMAT_VERSION_PARENT_DECISIONS, WAL_FORMAT_VERSION,
	WAL_FORMAT_VERSION_PARENT_DECISIONS,
};

/// Written by the log store after its first format-10 record is durable and
/// verified, and before any other artifact. It lets a current binary refuse early;
/// older binaries do not read it, and for them that record is the boundary.
const MODE_MARKER: &str = "PARENT_DECISIONS";
const MODE_MARKER_TMP: &str = ".PARENT_DECISIONS.tmp";
const MODE_MARKER_BYTES: &[u8] = b"parent-decisions-v31\n";
/// S1's development marker. Its stores hold format-9 records, whose bodies were
/// today's; no conversion exists, so both authorities refuse it as malformed.
#[cfg(test)]
const RETIRED_MARKER_BYTES_S1: &[u8] = b"parent-decisions-v1\n";
/// S2's marker, for stores holding format-10 records (no signer registry,
/// stand-in signatures). Refused like S1's.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V2: &[u8] = b"parent-decisions-v2\n";
/// S3's marker, for stores holding format-11 records (claims without an
/// operation, no noops). Refused like S1's and S2's.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V3: &[u8] = b"parent-decisions-v3\n";
/// S4b's marker, for stores holding format-12 records (no generations).
#[cfg(test)]
const RETIRED_MARKER_BYTES_V4: &[u8] = b"parent-decisions-v4\n";
/// ADR 0699 S5a to ADR 0700's marker, for stores holding format-13 records (no
/// batched lease renewals, ADR 0701). Refused like the earlier ones; an
/// untouched v5 store stays readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V5: &[u8] = b"parent-decisions-v5\n";
/// ADR 0701 to ADR 0702's marker, for stores whose LSM installs carry no
/// certificates (ADR 0703). A pre-0703 binary refuses the v7 marker, so it never
/// recovers a certified install; this binary refuses v6 like the earlier ones.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V6: &[u8] = b"parent-decisions-v6\n";
/// ADR 0703's marker, for stores holding format-14 records (no certified tier
/// provenance, ADR 0704). Refused like the earlier ones; an untouched v7 store
/// stays readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V7: &[u8] = b"parent-decisions-v7\n";
/// ADR 0704 to ADR 0719's marker, for stores holding format-16 records, whose
/// decision state records no sealed membership (ADR 0720). Such a store may have
/// admitted writes that it no longer holds a record of, so it is refused whole,
/// never read as unsealed; it stays readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V8: &[u8] = b"parent-decisions-v8\n";
/// ADR 0720 to ADR 0724's marker, for stores holding format-17 records, whose
/// slab operations are bare (ADR 0725 takes only owner-signed ones). Such a log
/// would replay to another state under the new rule, so it is refused whole; it
/// stays readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V9: &[u8] = b"parent-decisions-v9\n";
/// ADR 0725's marker, for stores holding format-18 records, whose tenant KEKs
/// no root check preceded (ADR 0726). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V10: &[u8] = b"parent-decisions-v10\n";
/// ADR 0726 to ADR 0727's marker, for stores holding format-20 records, whose
/// log may hold an applied tier publication naming an absent tenant KEK (ADR
/// 0728). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V11: &[u8] = b"parent-decisions-v11\n";
/// ADR 0728's marker, for stores holding format-22 records, whose lineages
/// have no floor and whose leases name no generation (ADR 0729). Refused
/// whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V12: &[u8] = b"parent-decisions-v12\n";
/// ADR 0729 to ADR 0735's marker, for stores holding format-23 records, whose
/// decision state has no backup hold (ADR 0736). Refused whole; readable by its
/// own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V13: &[u8] = b"parent-decisions-v13\n";
/// ADR 0736 to wendelon ADR 0103's marker, for stores holding format-24
/// records, whose vote page holds no birth or identity and whose decision state
/// has no Raft instance records (wendelon ADR 0104). Refused whole; readable by
/// its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V14: &[u8] = b"parent-decisions-v14\n";
/// Wendelon ADR 0104's marker, for stores holding format-25 records, whose
/// replacements record no promotion and whose leases ignore a replacement
/// (wendelon ADR 0105). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V15: &[u8] = b"parent-decisions-v15\n";
/// Wendelon ADR 0105's marker, for stores holding format-26 records, whose
/// replacements record no recovery and whose decisions have no recovery
/// statement (wendelon ADR 0106). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V16: &[u8] = b"parent-decisions-v16\n";
/// Wendelon ADR 0106's marker, for stores holding format-27 records, whose
/// replacements record no activation, whose decisions hold no index receipts
/// and whose lease grants carry no holder store (wendelon ADR 0108). Refused
/// whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V17: &[u8] = b"parent-decisions-v17\n";
/// Wendelon ADR 0108 to ADR 0111's marker, for stores holding format-28 records,
/// whose deletes name exactly one row (wendelon ADR 0112 makes one statement of
/// up to 512). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V18: &[u8] = b"parent-decisions-v18\n";
/// Wendelon ADR 0112's marker, for stores holding format-29 records, whose table
/// operation identities are per table (wendelon ADR 0113 makes them tenant-wide).
/// Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V19: &[u8] = b"parent-decisions-v19\n";
/// Wendelon ADR 0113 to ADR 0117's marker, for stores holding format-30 records,
/// whose ParentDecisions drop was test-admitted only (wendelon ADR 0118 makes it
/// one replicated rule). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V20: &[u8] = b"parent-decisions-v20\n";
/// Wendelon ADR 0118's marker, for stores holding format-31 records, whose
/// ParentDecisions AppendOnly tables were refused (wendelon ADR 0119 admits them,
/// with identities and placement by operation and position). Refused whole;
/// readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V21: &[u8] = b"parent-decisions-v21\n";
/// Wendelon ADR 0119's marker, for stores holding format-32 records, whose
/// ParentDecisions decision state has no CTAS chains (wendelon ADR 0120 adds
/// them). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V22: &[u8] = b"parent-decisions-v22\n";
/// Wendelon ADR 0120's marker, for stores holding format-33 records, whose
/// ParentDecisions decision state binds no retention window (wendelon ADR 0121
/// adds it). Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V23: &[u8] = b"parent-decisions-v23\n";
/// Wendelon ADR 0121's marker, for stores holding format-34 records, whose
/// staged candidates and debt carry no aged evidence (wendelon ADR 0122 adds it).
/// Refused whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V24: &[u8] = b"parent-decisions-v24\n";
/// Wendelon ADR 0122's marker, for stores holding format-35 records, whose
/// retry keys hold no settled receipts (wendelon ADR 0123 adds them). Refused
/// whole; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V25: &[u8] = b"parent-decisions-v25\n";
/// Wendelon ADR 0123 to ADR 0738's marker, for stores holding format-36 records, whose
/// parent records carry no reservation clock or admission (wendelon ADR 0739 adds them).
/// Refused whole, without mutation; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V26: &[u8] = b"parent-decisions-v26\n";
/// Wendelon ADR 0739 to ADR 0156's marker, for stores holding format-37 records, whose
/// decision state keeps no commit high-water (wendelon ADR 0157 adds it). Refused whole,
/// without mutation; readable by its own binary.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V27: &[u8] = b"parent-decisions-v27\n";
/// Format 38 predates the replicated cluster identity and conflict state.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V28: &[u8] = b"parent-decisions-v28\n";

/// Format 39 lacks a tagged placement.
#[cfg(test)]
const RETIRED_MARKER_BYTES_V29: &[u8] = b"parent-decisions-v29\n";

/// Format 40's builds refuse a takeover before the first admitted write (wendelon ADR 0199).
const RETIRED_MARKER_BYTES_V30: &[u8] = b"parent-decisions-v30\n";

/// The envelope version of Raft frames between Today nodes. ADR 0726: 13, its
/// own, because tenant creation and tenant KEK install carry a root check id
/// and a root check request exists: an earlier Today peer's Raft bodies decode
/// differently, and the WAL format is no boundary on the wire. Until then
/// Today's Raft frames carried the one HRFT envelope version, 1, which every
/// other frame still uses; a version-1 Raft frame is now refused before
/// decode, and an earlier peer refuses 13. (2 to 12 are `ParentDecisions`
/// versions, so a number is never reused.) ADR 0728: 15, because a peer of
/// either rule must not replicate a tier publication the other decides
/// differently; 13 is refused before decode (14 is `ParentDecisions`').
pub(crate) const RAFT_FRAME_VERSION_TODAY: u8 = 15;
/// The envelope version of Raft frames between `ParentDecisions` nodes. Older
/// binaries refuse it when reading the frame. Version 2 was S1's development
/// envelope, 3 was S2's, 4 was S3's, 5 was S4b's, 6 was S5a to ADR 0700's
/// (no batched lease renewals), 7 was ADR 0701 to ADR 0703's (no certified
/// tier provenance, ADR 0704), 8 was ADR 0704 to ADR 0719's (no sealed
/// membership, ADR 0720) and 9 was ADR 0720's (a forwarded signer binding
/// without the sender's key, and forwarded proposals outside this envelope,
/// ADR 0721) and 10 was ADR 0721 to ADR 0724's (bare slab operations, and no
/// forwarded owner operation, ADR 0725) and 11 was ADR 0725's (no root check
/// request, and tenant KEK requests without a root check id, ADR 0726); their
/// peers decode other encodings, so every build refuses them. ADR 0728: 14,
/// since a version-12 peer decides a tier publication naming an absent tenant
/// KEK differently and its forwarded receipts lack the new rejections (13 was
/// Today's).
///
/// ADR 0729: 16. A takeover is a decision and a forwarded proposal; the lease
/// batch's request and response, which now name lineage generations, join this
/// envelope; a version-14 peer decodes other bodies and admits grants by other
/// rules (15 is Today's).
///
/// ADR 0736: 17. The backup hold's two commands are decisions; a version-16
/// peer decodes other bodies and would replicate reservations and mutations the
/// hold refuses.
///
/// Wendelon ADR 0104: 18. A Raft request carries its route (sender instance,
/// sender slot, target instance) ahead of its body, and the decisions include
/// the instance grants; a version-17 peer decodes other bodies and counts a
/// reused node id as one voter.
///
/// Wendelon ADR 0105: 19. A replacement's promotion is an entry and a forwarded
/// proposal, and a slot being replaced takes no lease at apply; a version-18
/// peer would grant that slot's leases.
///
/// Wendelon ADR 0106: 20. A replacement's recovery statement is a decision and
/// a forwarded proposal; a version-19 peer decodes neither.
///
/// Wendelon ADR 0108: 21. The activation and the index receipt are decisions
/// and forwarded proposals, and a lease request and grant carry the holder's
/// store; a version-20 peer decodes neither and would stamp a grant with the
/// slot's current store.
///
/// Wendelon ADR 0112: 22. A claim, a noop and their forwarded proposals carry a
/// delete statement of up to 512 rows; a version-21 peer decodes other bodies.
///
/// Wendelon ADR 0113: 23. A Reserve or RecordNoop whose table operation identity is
/// recorded under another table conflicts at apply; a version-22 peer would apply
/// it.
///
/// Wendelon ADR 0118: 24. A ParentDecisions table drop Prepare applies as one
/// replicated rule; a version-23 peer would refuse it.
///
/// Wendelon ADR 0119: 25. A named AppendOnly table's rows carry identities by
/// operation and position, and the child, repair and base-fetch frames travel in
/// this envelope.
///
/// Wendelon ADR 0120: 26. Decision commands, results and refusals carry CTAS
/// chains (Begin, Renew, Recover, Publish, Conclude, Abandon).
///
/// Wendelon ADR 0121: 27. Decision commands, results and refusals bind a
/// retention window, and targets, reports and certificates carry its cut.
///
/// Wendelon ADR 0122: 28. Generation targets carry the signed aged survivor
/// policies (3 and 4).
///
/// Wendelon ADR 0123: 29. A retry key may hold a settled receipt and, on a
/// positive window, a cut covers records whose keys are live; the decision
/// lookup and its answer (which may be `Lookup::Settled`) join this envelope, so
/// a version-28 peer's lookup is refused before decode.
///
/// Wendelon ADR 0739: 30. A parent record carries its reservation clock and admission (a
/// decision lookup's `Lookup::Recorded` carries one), and a settlement is a decision and a
/// forwarded proposal; a version-29 peer decodes other bodies.
///
/// Wendelon ADR 0157: 31. A decision lookup's `Lookup::Absent` carries the commit high-water;
/// a version-30 peer decodes other bodies.
///
/// Wendelon ADR 0171 adds the cluster binding, buckets, read cut and holder verdicts.
/// Wendelon ADR 0173: 33. The same claim now has different apply semantics.
/// Wendelon ADR 0199: 34. A takeover before the first admitted write is applied; a version-33
/// peer refuses it.
pub(crate) const RAFT_FRAME_VERSION_PARENT_DECISIONS: u8 = 34;

/// ADR 0721: the frames that may carry the `ParentDecisions` envelope: the Raft
/// frames and a forwarded decision proposal with its answer. This classifies an
/// envelope family for the frame reader; it dispatches nothing, and a decision
/// proposal is never handled as a Raft frame. The frame reader is the same in
/// both modes, so which version a node accepts on these types is decided by
/// the mode-aware handler and client, before any body is decoded.
/// Wendelon ADR 0119 D6: the ParentDecisions peer exchanges whose rows carry
/// identities by operation and position: child write, replicate and fetch, and a
/// replacement's base fetch, request and response. They travel in the decision
/// envelope, and each boundary checks its exact version before decoding.
pub(crate) fn is_peer_exchange_frame(msg_type: u8) -> bool {
	use crate::schema::MsgType;
	[
		MsgType::TABLE_CHILD_WRITE_REQ,
		MsgType::TABLE_CHILD_WRITE_RESP,
		MsgType::TABLE_CHILD_REPLICATE_REQ,
		MsgType::TABLE_CHILD_REPLICATE_RESP,
		MsgType::TABLE_CHILD_PROOF_REQ,
		MsgType::TABLE_CHILD_PROOF_RESP,
		MsgType::TABLE_CHILD_FETCH_REQ,
		MsgType::TABLE_CHILD_FETCH_RESP,
		MsgType::TABLE_BASE_FETCH_REQ,
		MsgType::TABLE_BASE_FETCH_RESP,
	]
	.iter()
	.any(|known| known.0 == msg_type)
}

/// Wendelon ADR 0119 D6: a peer exchange frame carries exactly this build's
/// ParentDecisions envelope version; any other (v1 included, which the generic
/// reader admits) is refused before its body is decoded.
pub(crate) fn check_peer_exchange_version(version: u8) -> std::io::Result<()> {
	check_frame_version(RAFT_FRAME_VERSION_PARENT_DECISIONS, version).map_err(|_| {
		Error::new(
			ErrorKind::PermissionDenied,
			format!(
				"peer exchange frame version {version} is not this build's \
				 {RAFT_FRAME_VERSION_PARENT_DECISIONS}"
			),
		)
	})
}

pub(crate) fn carries_decision_envelope(msg_type: u8) -> bool {
	use crate::schema::MsgType;
	is_raft_frame(msg_type)
		|| msg_type == MsgType::DECISION_PROPOSE_REQ.0
		|| msg_type == MsgType::DECISION_PROPOSE_RESP.0
		// ADR 0729: the lease batch names lineage generations; its request and
		// response travel in this envelope and their handlers require it.
		|| msg_type == MsgType::LEASES_REQ.0
		|| msg_type == MsgType::LEASES_RESP.0
		// Wendelon ADR 0123 D6: the decision lookup and its answer, whose body may be a
		// settled receipt, are fenced at this version before decode, both ways.
		|| msg_type == MsgType::DECISION_LOOKUP_REQ.0
		|| msg_type == MsgType::DECISION_LOOKUP_RESP.0
		|| is_peer_exchange_frame(msg_type)
}

/// The Raft request and response types.
pub(crate) fn is_raft_frame(msg_type: u8) -> bool {
	use crate::schema::MsgType;
	[
		MsgType::APPEND_ENTRIES_REQ,
		MsgType::APPEND_ENTRIES_RESP,
		MsgType::INSTALL_SNAPSHOT_REQ,
		MsgType::INSTALL_SNAPSHOT_RESP,
		MsgType::VOTE_REQ,
		MsgType::VOTE_RESP,
		MsgType::CLOCK_OBSERVE_REQ,
		MsgType::CLOCK_OBSERVE_RESP,
	]
	.iter()
	.any(|raft| raft.0 == msg_type)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DecisionMode {
	#[default]
	Today,
	ParentDecisions,
}

impl DecisionMode {
	pub(crate) const fn wal_format(self) -> u8 {
		match self {
			Self::Today => WAL_FORMAT_VERSION,
			Self::ParentDecisions => WAL_FORMAT_VERSION_PARENT_DECISIONS,
		}
	}

	pub(crate) const fn snapshot_format(self) -> u8 {
		match self {
			Self::Today => SNAPSHOT_FORMAT_VERSION,
			Self::ParentDecisions => SNAPSHOT_FORMAT_VERSION_PARENT_DECISIONS,
		}
	}

	pub(crate) const fn raft_frame_version(self) -> u8 {
		match self {
			Self::Today => RAFT_FRAME_VERSION_TODAY,
			Self::ParentDecisions => RAFT_FRAME_VERSION_PARENT_DECISIONS,
		}
	}

	/// Refuses a Raft frame from a peer on the other authority, before decode.
	pub(crate) fn check_raft_frame(self, version: u8) -> std::io::Result<()> {
		check_frame_version(self.raft_frame_version(), version).map_err(|_| {
			Error::new(
				ErrorKind::PermissionDenied,
				format!(
					"raft frame version {version} is from a peer on another decision authority; \
					 this node runs {self:?}"
				),
			)
		})
	}

	/// A Raft response must carry this node's envelope and the expected type.
	pub(crate) fn check_raft_response(
		self,
		version: u8,
		msg_type: u8,
		expected: u8,
	) -> std::io::Result<()> {
		self.check_raft_frame(version)?;
		if msg_type != expected {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!("raft response msg_type=0x{msg_type:02x}, expected 0x{expected:02x}"),
			));
		}
		Ok(())
	}

	/// Refuses a joiner on the other authority, or of another `ParentDecisions`
	/// version, before it becomes a learner. ADR 0701: this version advertises
	/// `ParentDecisions`, `ParentDecisionsBatchedLeases` and `PlacementShapes`; a joiner with
	/// only the first (an earlier version) is refused. An earlier cluster checks
	/// only the first bit, so it may admit this version's joiner; their Raft
	/// frames are refused both ways before decode.
	pub(crate) fn check_joiner(
		self,
		joiner: crate::network::transport::NodeCapabilitySet,
	) -> std::io::Result<()> {
		use crate::network::transport::NodeCapability::{
			ParentDecisions, ParentDecisionsBatchedLeases, PlacementShapes,
		};
		let this_version = joiner.contains(ParentDecisions)
			&& joiner.contains(ParentDecisionsBatchedLeases)
			&& joiner.contains(PlacementShapes);
		let any_mode_bit = joiner.contains(ParentDecisions)
			|| joiner.contains(ParentDecisionsBatchedLeases)
			|| joiner.contains(PlacementShapes);
		let admitted = match self {
			Self::ParentDecisions => this_version,
			Self::Today => !any_mode_bit,
		};
		if admitted {
			return Ok(());
		}
		Err(Error::new(
			ErrorKind::PermissionDenied,
			format!("joiner is on another decision authority; this cluster runs {self:?}"),
		))
	}

	/// True for the mode whose data server serves only its own surfaces: every
	/// message type outside them is refused `ParentDecisionsIncomplete`.
	pub(crate) const fn refuses_service(self) -> bool {
		matches!(self, Self::ParentDecisions)
	}

	pub(crate) fn service_refusal(self) -> Error {
		Error::new(ErrorKind::Unsupported, "ParentDecisionsIncomplete")
	}

	/// Run before the control log opens, under the directory owner. An existing
	/// store never changes authority. A new-mode store starts with a format-10
	/// control-log record, written by the log store, before the marker exists, so
	/// an older binary has a record to refuse at every point after the first write.
	/// The part of admission a daemon start runs while it takes ownership, before the
	/// clean-shutdown record is consumed: a marker that is malformed, of another
	/// version, or the other authority's under Today refuses here, so that refusal
	/// changes no byte. An absent marker is judged later by [`Self::admit_store`]: a
	/// store made by init can hold its clean-shutdown record before its first marker.
	pub(crate) fn refuse_foreign_marker(self, data_dir: &Path) -> std::io::Result<()> {
		if read_marker(data_dir)? && self == Self::Today {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"store {} belongs to the ParentDecisions authority",
					data_dir.display()
				),
			));
		}
		Ok(())
	}

	pub(crate) fn admit_store(self, data_dir: &Path) -> std::io::Result<()> {
		let marked = read_marker(data_dir)?;
		match (self, marked) {
			(Self::Today, false) | (Self::ParentDecisions, true) => Ok(()),
			(Self::Today, true) => Err(Error::new(
				ErrorKind::InvalidData,
				format!(
					"store {} belongs to the ParentDecisions authority",
					data_dir.display()
				),
			)),
			// Fresh, or a creation interrupted before its marker. Anything but setup
			// files and control-log segments refuses. A segment of the other format is
			// refused by the log store before it writes anything.
			(Self::ParentDecisions, false) => {
				for entry in fs::read_dir(data_dir)? {
					let name = entry?.file_name();
					let name = name.to_string_lossy();
					// ADR 0104 (wendelon): a formation intent or a replacement token
					// is provisioning beside a fresh store, not data.
					let setup = name == "LOCK"
						|| name == ".CLEAN_SHUTDOWN.tmp"
						|| name == MODE_MARKER_TMP
						|| name == "FORMATION_INTENT"
						|| name == "REPLACEMENT_TOKEN";
					let control_log = name.starts_with("control.wal.")
						&& (name.ends_with(".seg") || name.ends_with(".staging"));
					// ADR 0726: a member is enrolled by placing the cluster's sealed
					// root KEK before its first start, and a forming node persists
					// its root before its first record. That directory, holding
					// nothing but root KEK artifacts, is setup, not data.
					let enrolled_root =
						crate::crypto::is_root_kek_artifact_dir(&data_dir.join(&*name))?;
					if !setup && !control_log && !enrolled_root {
						return Err(Error::new(
							ErrorKind::InvalidData,
							format!(
								"store {} has data and no ParentDecisions marker; only a fresh \
								 store can enter that mode",
								data_dir.display()
							),
						));
					}
				}
				Ok(())
			}
		}
	}

	/// Called by the log store once replay has verified that every control-log
	/// record is this authority's, and before it creates the vote file.
	pub(crate) fn bind_store(self, data_dir: &Path) -> std::io::Result<()> {
		if self == Self::Today || read_marker(data_dir)? {
			return Ok(());
		}
		write_marker(data_dir)
	}
}

/// The receive-side rule for a Raft or forwarded-proposal frame: its version is
/// exactly this node's. The previous build (539691785) ran the same equality,
/// inline, against its constant 23 (wendelon ADR 0118 D2).
pub(crate) fn check_frame_version(expected: u8, received: u8) -> Result<(), ()> {
	if received == expected {
		Ok(())
	} else {
		Err(())
	}
}

/// ADR 0703: whether `data_dir` is durably a ParentDecisions store, read by the
/// slab store's open before it reconciles any install. A marker it cannot
/// read refuses; it is never taken for Today.
pub(crate) fn store_is_marked(data_dir: &Path) -> std::io::Result<bool> {
	read_marker(data_dir)
}

/// A well-formed marker from the next version, even after a format bump.
#[cfg(test)]
pub(crate) fn future_marker_for_test() -> String {
	let current = std::str::from_utf8(MODE_MARKER_BYTES).unwrap().trim_end();
	let (prefix, version) = current.rsplit_once('v').unwrap();
	let next = version.parse::<u32>().unwrap() + 1;
	format!("{prefix}v{next}\n")
}

/// Test-only: marks `data_dir` as a ParentDecisions store.
#[cfg(test)]
pub(crate) fn write_mode_marker_for_test(data_dir: &Path) {
	write_marker(data_dir).unwrap();
}

/// `Ok(true)` only for a regular file with exactly the expected bytes. Absence is
/// `Ok(false)`. Anything else, including an unreadable path, refuses.
fn read_marker(dir: &Path) -> std::io::Result<bool> {
	let path = dir.join(MODE_MARKER);
	let metadata = match fs::symlink_metadata(&path) {
		Ok(metadata) => metadata,
		Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
		Err(error) => return Err(error),
	};
	if !metadata.file_type().is_file() {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"decision mode marker {} is not a regular file",
				path.display()
			),
		));
	}
	let mut bytes = Vec::new();
	open_no_follow(&path, false)?.read_to_end(&mut bytes)?;
	if bytes == RETIRED_MARKER_BYTES_V30 {
		return Err(Error::new(
			ErrorKind::InvalidData,
			"ParentDecisions marker v30 (format 40), supported v31 (format 41). The binary that wrote the store can still read it.",
		));
	}
	if bytes != MODE_MARKER_BYTES {
		return Err(Error::new(
			ErrorKind::InvalidData,
			format!(
				"decision mode marker {} is malformed or of another version",
				path.display()
			),
		));
	}
	Ok(true)
}

fn open_no_follow(path: &Path, create: bool) -> std::io::Result<File> {
	use std::os::unix::fs::OpenOptionsExt;
	let mut options = OpenOptions::new();
	if create {
		options.write(true).create_new(true).mode(0o600);
	} else {
		options.read(true);
	}
	options
		.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
		.open(path)
}

fn write_marker(dir: &Path) -> std::io::Result<()> {
	let tmp = dir.join(MODE_MARKER_TMP);
	match fs::symlink_metadata(&tmp) {
		Ok(metadata) if metadata.file_type().is_file() => fs::remove_file(&tmp)?,
		Ok(_) => {
			return Err(Error::new(
				ErrorKind::InvalidData,
				format!("{} is not a regular file", tmp.display()),
			));
		}
		Err(error) if error.kind() == ErrorKind::NotFound => {}
		Err(error) => return Err(error),
	}
	{
		let mut file = open_no_follow(&tmp, true)?;
		file.write_all(MODE_MARKER_BYTES)?;
		file.sync_all()?;
	}
	fs::rename(&tmp, dir.join(MODE_MARKER))?;
	File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
	use super::*;

	fn fresh_dir(tag: &str) -> crate::test_support::TestDir {
		crate::test_support::TestDir::new(tag)
	}

	#[test]
	fn today_keeps_its_formats_and_frame_version() {
		assert_eq!(DecisionMode::default(), DecisionMode::Today);
		assert_eq!(DecisionMode::Today.wal_format(), WAL_FORMAT_VERSION);
		assert_eq!(
			DecisionMode::Today.snapshot_format(),
			SNAPSHOT_FORMAT_VERSION
		);
		// ADR 0726: Today's Raft frames have a version of their own; every
		// other Today frame keeps the one HRFT envelope version.
		assert_eq!(DecisionMode::Today.raft_frame_version(), 15);
		assert_ne!(
			DecisionMode::Today.raft_frame_version(),
			crate::schema::HRFT_ENVELOPE_VERSION
		);
		assert!(!DecisionMode::Today.refuses_service());
	}

	#[test]
	fn the_new_mode_has_formats_an_older_binary_refuses() {
		let mode = DecisionMode::ParentDecisions;
		assert!(mode.wal_format() > WAL_FORMAT_VERSION);
		assert_eq!(
			(mode.wal_format(), mode.snapshot_format()),
			(41, 41),
			"S1's 9, S2's 10, S3's 11, S4b's 12, S5a to ADR 0700's 13, ADR 0701 to ADR \
			 0703's 14, ADR 0704 to ADR 0719's 16, ADR 0720 to ADR 0724's 17 and ADR \
			 0725's 18 and ADR 0726 to ADR 0727's 20, ADR 0728's 22, ADR 0729 to \
			 ADR 0735's 23, ADR 0736 to wendelon ADR 0103's 24, wendelon ADR 0104's 25, \
			 wendelon ADR 0105's 26, wendelon ADR 0106's 27 and wendelon ADR 0108 to ADR \
			 0111's 28 and wendelon ADR 0112's 29 and wendelon ADR 0113 to ADR 0117's 30 and wendelon ADR 0118's 31 and wendelon ADR 0119's 32 and wendelon ADR 0120's 33 and wendelon ADR 0121's 34 and wendelon ADR 0122's 35 and wendelon ADR 0123 to ADR 0738's 36 and wendelon ADR 0739 to ADR 0156's 37 and ADR 0157 to 0163's 38 and ADR 0171's 39 and ADR 0173's 40 are retired; 15 and 19 \
			 were Today's and 21 is"
		);
		assert_eq!(mode.raft_frame_version(), 34);
		assert!(mode.snapshot_format() > SNAPSHOT_FORMAT_VERSION);
		assert_ne!(mode.raft_frame_version(), 1);
		assert!(mode.refuses_service());
	}

	#[test]
	fn a_frame_or_joiner_from_the_other_authority_is_refused_both_ways() {
		let (today, new) = (DecisionMode::Today, DecisionMode::ParentDecisions);
		today.check_raft_frame(15).unwrap();
		new.check_raft_frame(34).unwrap();
		assert!(new.check_raft_frame(33).is_err());
		assert!(new.check_raft_frame(32).is_err());
		assert!(new.check_raft_frame(31).is_err());
		// Wendelon ADR 0157: a version-30 peer's frames are refused before decode.
		assert!(new.check_raft_frame(30).is_err());
		// Wendelon ADR 0739: a version-29 peer's frames are refused before decode.
		assert!(new.check_raft_frame(29).is_err());
		// Wendelon ADR 0123: a version-28 peer's frames are refused before decode.
		assert!(new.check_raft_frame(28).is_err());
		// Wendelon ADR 0122: a version-27 peer's frames are refused before decode.
		assert!(new.check_raft_frame(27).is_err());
		// Wendelon ADR 0121: a version-26 peer's frames are refused before decode.
		assert!(new.check_raft_frame(26).is_err());
		// Wendelon ADR 0120: a version-25 peer's frames are refused before decode.
		assert!(new.check_raft_frame(25).is_err());
		// Wendelon ADR 0112: a version-21 peer's frames are refused before decode.
		assert!(new.check_raft_frame(21).is_err());
		// Wendelon ADR 0108: a version-20 peer's frames are refused before decode.
		assert!(new.check_raft_frame(20).is_err());
		// Wendelon ADR 0106: a version-19 peer's frames are refused before decode.
		assert!(new.check_raft_frame(19).is_err());
		// Wendelon ADR 0105: a version-18 peer's frames are refused before decode.
		assert!(new.check_raft_frame(18).is_err());
		// Wendelon ADR 0104: a version-17 peer's frames are refused before decode.
		assert!(new.check_raft_frame(17).is_err());
		// ADR 0736: an ADR 0735 peer's version-16 frames are refused before decode.
		assert!(new.check_raft_frame(16).is_err());
		// ADR 0729: an ADR 0728 peer's version-14 frames are refused before decode.
		assert!(new.check_raft_frame(14).is_err());
		assert!(today.check_raft_frame(34).is_err());
		// ADR 0728: an ADR 0726 to ADR 0727 peer of either mode decides a tier
		// publication naming an absent tenant KEK differently; its frames are
		// refused before decode.
		assert!(today.check_raft_frame(13).is_err());
		assert!(new.check_raft_frame(12).is_err());
		assert!(new.check_raft_frame(15).is_err());
		// ADR 0726: an earlier Today peer's version-1 Raft frames, whose tenant
		// bodies carry no root check id, are refused before decode.
		assert_eq!(
			today.check_raft_frame(1).unwrap_err().kind(),
			ErrorKind::PermissionDenied
		);
		assert!(new.check_raft_frame(13).is_err());
		// ADR 0701: an ADR 0700 peer's version-6 frames are refused before decode;
		// ADR 0704: so are an ADR 0701 to ADR 0703 peer's version-7 frames; ADR
		// 0720: so are an ADR 0704 to ADR 0719 peer's version-8 frames.
		assert!(new.check_raft_frame(6).is_err());
		assert!(new.check_raft_frame(7).is_err());
		assert!(new.check_raft_frame(8).is_err());
		// ADR 0721: and an ADR 0720 peer's version-9 frames.
		assert!(new.check_raft_frame(9).is_err());
		// ADR 0725: and an ADR 0721 to ADR 0724 peer's version-10 frames.
		assert!(new.check_raft_frame(10).is_err());
		// ADR 0726: and an ADR 0725 peer's version-11 frames.
		assert!(new.check_raft_frame(11).is_err());
		for retired in [2, 3, 4, 5] {
			assert!(
				new.check_raft_frame(retired).is_err(),
				"S1's and S2's envelopes"
			);
		}
		for other in (1..=34).filter(|other| *other != 15) {
			assert!(today.check_raft_frame(other).is_err(), "{other}");
		}
		assert_eq!(
			today.check_raft_frame(34).unwrap_err().kind(),
			ErrorKind::PermissionDenied
		);
		assert_eq!(
			new.check_raft_frame(1).unwrap_err().kind(),
			ErrorKind::PermissionDenied
		);
		use crate::network::transport::{NodeCapability, NodeCapabilitySet};
		let none = NodeCapabilitySet::empty();
		let earlier = none.with(NodeCapability::ParentDecisions);
		let batched_only = none.with(NodeCapability::ParentDecisionsBatchedLeases);
		let previous = earlier.with(NodeCapability::ParentDecisionsBatchedLeases);
		let this_version = previous.with(NodeCapability::PlacementShapes);
		assert!(new.check_joiner(previous).is_err());
		today.check_joiner(none).unwrap();
		new.check_joiner(this_version).unwrap();
		// ADR 0701: an earlier ParentDecisions version, a Today node and a
		// half-advertised node are refused before they become learners.
		for (mode, joiner) in [
			(today, earlier),
			(today, batched_only),
			(today, this_version),
			(new, none),
			(new, earlier),
			(new, batched_only),
		] {
			assert!(mode.check_joiner(joiner).is_err(), "{mode:?} {joiner:?}");
		}
	}

	#[test]
	fn the_other_envelope_is_valid_only_on_raft_frames() {
		use crate::network::wire::validate_frame_version;
		use crate::schema::MsgType;
		validate_frame_version(1, MsgType::READ_RESP.0).unwrap();
		// ADR 0726: Today's Raft version rides Raft frames only, not a forwarded
		// proposal and not any data or admin frame.
		for raft in [
			MsgType::APPEND_ENTRIES_REQ,
			MsgType::APPEND_ENTRIES_RESP,
			MsgType::INSTALL_SNAPSHOT_REQ,
			MsgType::INSTALL_SNAPSHOT_RESP,
			MsgType::VOTE_REQ,
			MsgType::VOTE_RESP,
		] {
			validate_frame_version(15, raft.0).unwrap();
		}
		for other in [
			MsgType::READ_RESP,
			MsgType::TABLE_WRITE_REQ,
			MsgType::LEASES_REQ,
			MsgType::DECISION_PROPOSE_REQ,
			MsgType::DECISION_PROPOSE_RESP,
			MsgType::DECISION_LOOKUP_REQ,
		] {
			assert!(validate_frame_version(15, other.0).is_err());
		}
		validate_frame_version(34, MsgType::VOTE_REQ.0).unwrap();
		validate_frame_version(34, MsgType::APPEND_ENTRIES_RESP.0).unwrap();
		// ADR 0721: a forwarded decision proposal and its answer carry it too.
		validate_frame_version(34, MsgType::DECISION_PROPOSE_REQ.0).unwrap();
		validate_frame_version(34, MsgType::DECISION_PROPOSE_RESP.0).unwrap();
		assert!(validate_frame_version(34, MsgType::READ_RESP.0).is_err());
		assert!(validate_frame_version(34, MsgType::TABLE_WRITE_REQ.0).is_err());
		// ADR 0729: the lease batch travels in this envelope, both ways; the
		// generic reader also admits envelope 1 for it, which its handlers refuse.
		validate_frame_version(34, MsgType::LEASES_REQ.0).unwrap();
		validate_frame_version(34, MsgType::LEASES_RESP.0).unwrap();
		validate_frame_version(1, MsgType::LEASES_REQ.0).unwrap();
		assert!(carries_decision_envelope(MsgType::LEASES_REQ.0));
		assert!(carries_decision_envelope(MsgType::LEASES_RESP.0));
		// Wendelon ADR 0123 D6: the lookup and its answer travel in this envelope too; the
		// generic reader still admits envelope 1 for them, which the handler and the
		// client refuse before decode. The cut, unchanged in its contract, does not.
		validate_frame_version(34, MsgType::DECISION_LOOKUP_REQ.0).unwrap();
		validate_frame_version(34, MsgType::DECISION_LOOKUP_RESP.0).unwrap();
		assert!(validate_frame_version(30, MsgType::DECISION_LOOKUP_REQ.0).is_err());
		assert!(validate_frame_version(34, MsgType::DECISION_CUT_REQ.0).is_err());
		for retired in [
			2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26,
			27, 28, 29, 30, 31, 32, 33,
		] {
			assert!(
				validate_frame_version(retired, MsgType::DECISION_PROPOSE_REQ.0).is_err(),
				"retired envelope {retired} on a forwarded proposal"
			);
			assert!(
				validate_frame_version(retired, MsgType::VOTE_REQ.0).is_err(),
				"retired envelope {retired}"
			);
		}
		assert!(validate_frame_version(35, MsgType::VOTE_REQ.0).is_err());
		// The classifier is an envelope family, not Raft dispatch.
		assert!(!is_raft_frame(MsgType::DECISION_PROPOSE_REQ.0));
		assert!(carries_decision_envelope(MsgType::DECISION_PROPOSE_REQ.0));
		assert!(carries_decision_envelope(MsgType::DECISION_LOOKUP_REQ.0));
		assert!(carries_decision_envelope(MsgType::DECISION_LOOKUP_RESP.0));
		assert!(!carries_decision_envelope(MsgType::DECISION_CUT_REQ.0));
	}

	#[test]
	fn a_raft_response_must_match_the_mode_and_the_request() {
		use crate::schema::MsgType;
		let (today, new) = (DecisionMode::Today, DecisionMode::ParentDecisions);
		let vote = MsgType::VOTE_RESP.0;
		today.check_raft_response(15, vote, vote).unwrap();
		assert!(today.check_raft_response(1, vote, vote).is_err());
		assert!(today.check_raft_response(13, vote, vote).is_err());
		assert!(new.check_raft_response(15, vote, vote).is_err());
		new.check_raft_response(34, vote, vote).unwrap();
		assert!(new.check_raft_response(33, vote, vote).is_err());
		assert!(new.check_raft_response(32, vote, vote).is_err());
		assert!(new.check_raft_response(31, vote, vote).is_err());
		assert!(new.check_raft_response(30, vote, vote).is_err());
		assert!(new.check_raft_response(29, vote, vote).is_err());
		assert!(new.check_raft_response(28, vote, vote).is_err());
		assert!(new.check_raft_response(27, vote, vote).is_err());
		assert!(new.check_raft_response(26, vote, vote).is_err());
		assert!(new.check_raft_response(25, vote, vote).is_err());
		assert!(new.check_raft_response(21, vote, vote).is_err());
		assert!(new.check_raft_response(20, vote, vote).is_err());
		assert!(new.check_raft_response(18, vote, vote).is_err());
		assert!(new.check_raft_response(17, vote, vote).is_err());
		assert!(new.check_raft_response(16, vote, vote).is_err());
		assert!(new.check_raft_response(14, vote, vote).is_err());
		assert!(new.check_raft_response(12, vote, vote).is_err());
		assert!(new.check_raft_response(6, vote, vote).is_err());
		assert!(new.check_raft_response(7, vote, vote).is_err());
		assert!(new.check_raft_response(8, vote, vote).is_err());
		assert!(new.check_raft_response(9, vote, vote).is_err());
		assert!(new.check_raft_response(10, vote, vote).is_err());
		assert!(new.check_raft_response(11, vote, vote).is_err());
		assert!(today.check_raft_response(14, vote, vote).is_err());
		for retired in [1, 2, 3, 4, 5] {
			assert!(new.check_raft_response(retired, vote, vote).is_err());
		}
		assert!(
			new.check_raft_response(34, MsgType::APPEND_ENTRIES_RESP.0, vote)
				.is_err()
		);
	}

	#[test]
	fn a_fresh_store_is_admitted_and_marked_only_after_its_log_opens() {
		let dir = fresh_dir("mode-fresh");
		fs::write(dir.join("LOCK"), b"").unwrap();
		DecisionMode::ParentDecisions.admit_store(&dir).unwrap();
		assert!(!dir.join(MODE_MARKER).exists(), "admission writes nothing");
		DecisionMode::ParentDecisions.bind_store(&dir).unwrap();
		assert_eq!(fs::read(dir.join(MODE_MARKER)).unwrap(), MODE_MARKER_BYTES);
		DecisionMode::ParentDecisions.admit_store(&dir).unwrap();
		DecisionMode::ParentDecisions.bind_store(&dir).unwrap();
	}

	#[test]
	fn a_creation_interrupted_before_its_marker_resumes() {
		let dir = fresh_dir("mode-interrupted");
		fs::write(dir.join("LOCK"), b"").unwrap();
		fs::write(dir.join("control.wal.00000000000000000000.seg"), b"holder").unwrap();
		fs::write(
			dir.join("control.wal.00000000000000000000.staging"),
			b"torn",
		)
		.unwrap();
		fs::write(dir.join(MODE_MARKER_TMP), b"torn").unwrap();
		DecisionMode::ParentDecisions.admit_store(&dir).unwrap();
		DecisionMode::ParentDecisions.bind_store(&dir).unwrap();
		assert_eq!(fs::read(dir.join(MODE_MARKER)).unwrap(), MODE_MARKER_BYTES);
		assert!(!dir.join(MODE_MARKER_TMP).exists());
	}

	#[test]
	fn an_unmarked_store_with_a_saved_vote_is_not_an_interrupted_creation() {
		let dir = fresh_dir("mode-saved-vote");
		fs::write(dir.join("control.wal.00000000000000000000.seg"), b"holder").unwrap();
		fs::write(dir.join("vote.wnd"), b"vote").unwrap();
		assert!(DecisionMode::ParentDecisions.admit_store(&dir).is_err());
		assert!(!dir.join(MODE_MARKER).exists());
	}

	#[test]
	fn an_existing_store_never_changes_authority() {
		let dir = fresh_dir("mode-existing");
		fs::write(dir.join("storage_index.redb"), b"x").unwrap();
		DecisionMode::Today.admit_store(&dir).unwrap();
		let error = DecisionMode::ParentDecisions.admit_store(&dir).unwrap_err();
		assert_eq!(error.kind(), ErrorKind::InvalidData);
		assert!(!dir.join(MODE_MARKER).exists(), "a refusal writes nothing");

		let dir = fresh_dir("mode-marked");
		DecisionMode::ParentDecisions.bind_store(&dir).unwrap();
		assert!(DecisionMode::Today.admit_store(&dir).is_err());
	}

	#[test]
	fn a_malformed_marker_refuses_both_authorities_and_is_left_alone() {
		for (tag, make) in [
			("empty", 0u8),
			("other-version", 1),
			("s1-v1", 4),
			("s2-v2", 5),
			("s3-v3", 6),
			("s4b-v4", 7),
			("adr0700-v5", 8),
			("adr0702-v6", 9),
			("adr0703-v7", 10),
			("adr0719-v8", 11),
			("adr0724-v9", 12),
			("adr0725-v10", 13),
			("adr0727-v11", 14),
			("adr0728-v12", 15),
			("adr0735-v13", 16),
			("wendelon0103-v14", 17),
			("wendelon0104-v15", 18),
			("wendelon0105-v16", 19),
			("wendelon0106-v17", 20),
			("wendelon0111-v18", 21),
			("wendelon0112-v19", 22),
			("wendelon0117-v20", 23),
			("wendelon0118-v21", 24),
			("wendelon0119-v22", 25),
			("wendelon0120-v23", 26),
			("wendelon0121-v24", 27),
			("wendelon0122-v25", 28),
			("wendelon0738-v26", 29),
			("wendelon0156-v27", 30),
			("wendelon0163-v28", 31),
			("wendelon0170-v29", 32),
			("wendelon0173-v30", 33),
			("directory", 2),
			("symlink", 3),
		] {
			let dir = fresh_dir(&format!("mode-malformed-{tag}"));
			let marker = dir.join(MODE_MARKER);
			match make {
				0 => fs::write(&marker, b"").unwrap(),
				1 => fs::write(&marker, future_marker_for_test()).unwrap(),
				4 => fs::write(&marker, RETIRED_MARKER_BYTES_S1).unwrap(),
				5 => fs::write(&marker, RETIRED_MARKER_BYTES_V2).unwrap(),
				6 => fs::write(&marker, RETIRED_MARKER_BYTES_V3).unwrap(),
				7 => fs::write(&marker, RETIRED_MARKER_BYTES_V4).unwrap(),
				8 => fs::write(&marker, RETIRED_MARKER_BYTES_V5).unwrap(),
				9 => fs::write(&marker, RETIRED_MARKER_BYTES_V6).unwrap(),
				10 => fs::write(&marker, RETIRED_MARKER_BYTES_V7).unwrap(),
				11 => fs::write(&marker, RETIRED_MARKER_BYTES_V8).unwrap(),
				12 => fs::write(&marker, RETIRED_MARKER_BYTES_V9).unwrap(),
				13 => fs::write(&marker, RETIRED_MARKER_BYTES_V10).unwrap(),
				14 => fs::write(&marker, RETIRED_MARKER_BYTES_V11).unwrap(),
				15 => fs::write(&marker, RETIRED_MARKER_BYTES_V12).unwrap(),
				16 => fs::write(&marker, RETIRED_MARKER_BYTES_V13).unwrap(),
				17 => fs::write(&marker, RETIRED_MARKER_BYTES_V14).unwrap(),
				18 => fs::write(&marker, RETIRED_MARKER_BYTES_V15).unwrap(),
				19 => fs::write(&marker, RETIRED_MARKER_BYTES_V16).unwrap(),
				20 => fs::write(&marker, RETIRED_MARKER_BYTES_V17).unwrap(),
				21 => fs::write(&marker, RETIRED_MARKER_BYTES_V18).unwrap(),
				22 => fs::write(&marker, RETIRED_MARKER_BYTES_V19).unwrap(),
				23 => fs::write(&marker, RETIRED_MARKER_BYTES_V20).unwrap(),
				24 => fs::write(&marker, RETIRED_MARKER_BYTES_V21).unwrap(),
				25 => fs::write(&marker, RETIRED_MARKER_BYTES_V22).unwrap(),
				26 => fs::write(&marker, RETIRED_MARKER_BYTES_V23).unwrap(),
				27 => fs::write(&marker, RETIRED_MARKER_BYTES_V24).unwrap(),
				28 => fs::write(&marker, RETIRED_MARKER_BYTES_V25).unwrap(),
				29 => fs::write(&marker, RETIRED_MARKER_BYTES_V26).unwrap(),
				30 => fs::write(&marker, RETIRED_MARKER_BYTES_V27).unwrap(),
				31 => fs::write(&marker, RETIRED_MARKER_BYTES_V28).unwrap(),
				32 => fs::write(&marker, RETIRED_MARKER_BYTES_V29).unwrap(),
				33 => fs::write(&marker, RETIRED_MARKER_BYTES_V30).unwrap(),
				2 => fs::create_dir(&marker).unwrap(),
				_ => {
					fs::write(dir.join("target"), MODE_MARKER_BYTES).unwrap();
					std::os::unix::fs::symlink(dir.join("target"), &marker).unwrap();
				}
			}
			let before = fs::symlink_metadata(&marker).unwrap().modified().unwrap();
			for mode in [DecisionMode::Today, DecisionMode::ParentDecisions] {
				assert!(mode.admit_store(&dir).is_err(), "{tag}: {mode:?}");
				assert!(
					mode.bind_store(&dir).is_err() || mode == DecisionMode::Today,
					"{tag}"
				);
			}
			assert_eq!(
				fs::symlink_metadata(&marker).unwrap().modified().unwrap(),
				before
			);
		}
	}

	/// Wendelon ADR 0118 D2, then wendelon ADR 0119 D6, ADR 0120 D9, ADR 0121 D1 and ADR 0123 D6:
	/// a store of the previous ParentDecisions format (wendelon ADR 0173: the v30 marker, with control-log bytes
	/// beside it) is refused by both modes, and
	/// every byte under its directory is unchanged by the refused open.
	#[test]
	fn a_previous_format_parent_decisions_store_refuses_without_mutation() {
		let dir = fresh_dir("adr0118-previous-format");
		fs::write(dir.join(MODE_MARKER), RETIRED_MARKER_BYTES_V30).unwrap();
		fs::write(
			dir.join("control.wal.00000000000000000000.seg"),
			[0x5a_u8; 4096],
		)
		.unwrap();
		let snapshot = || {
			let mut files: Vec<_> = fs::read_dir(&*dir)
				.unwrap()
				.map(|entry| {
					let path = entry.unwrap().path();
					(path.clone(), fs::read(&path).unwrap())
				})
				.collect();
			files.sort();
			files
		};
		let before = snapshot();
		for mode in [DecisionMode::Today, DecisionMode::ParentDecisions] {
			assert!(
				mode.admit_store(&dir).is_err(),
				"{mode:?} refuses the v30 store"
			);
			// Today's bind is a no-op by design; its admission is the refusal.
			assert!(
				mode.bind_store(&dir).is_err() || mode == DecisionMode::Today,
				"{mode:?} refuses to bind it"
			);
		}
		assert_eq!(snapshot(), before, "no byte changed");
	}

	/// Wendelon ADR 0118 D2, then wendelon ADR 0119 D6 and ADR 0120 D9, ADR 0121 D1, ADR 0122 D2 and ADR 0123 D6, the reverse
	/// direction, BY SOURCE INFERENCE (the executed check is the mixed-binary
	/// control): the previous build (wendelon ADR 0173, envelope 33) checks a received frame with this same
	/// `check_frame_version`, at its constant 33. With that constant, a version-34
	/// frame of this build is refused, and its own 33 is accepted.
	#[test]
	fn the_previous_builds_receiver_rule_refuses_this_builds_frames() {
		const PREVIOUS: u8 = 33;
		assert!(check_frame_version(PREVIOUS, RAFT_FRAME_VERSION_PARENT_DECISIONS).is_err());
		assert!(check_frame_version(PREVIOUS, PREVIOUS).is_ok());
		assert_eq!(RAFT_FRAME_VERSION_PARENT_DECISIONS, 34);
	}

	/// Wendelon ADR 0118 D2, then wendelon ADR 0119 D6: across the version fence,
	/// every frame on the ParentDecisions envelope (Raft append, vote and
	/// install-snapshot, a forwarded decision proposal with its answer, and (wendelon
	/// ADR 0123) the decision lookup with its answer) is refused before decode at
	/// the previous version 33 and at 35, and accepted at 34 (wendelon ADR 0199). The rule is
	/// equality, so a version-33 node refuses version-34 frames by the same
	/// check.
	#[test]
	fn every_parent_decisions_frame_is_refused_across_the_version_fence() {
		use crate::network::wire::validate_frame_version;
		use crate::schema::MsgType;
		let mode = DecisionMode::ParentDecisions;
		assert_eq!(mode.raft_frame_version(), 34);
		for version in [33_u8, 35] {
			assert!(mode.check_raft_frame(version).is_err(), "version {version}");
		}
		mode.check_raft_frame(34).unwrap();
		for frame in [
			MsgType::APPEND_ENTRIES_REQ,
			MsgType::APPEND_ENTRIES_RESP,
			MsgType::INSTALL_SNAPSHOT_REQ,
			MsgType::INSTALL_SNAPSHOT_RESP,
			MsgType::VOTE_REQ,
			MsgType::VOTE_RESP,
			MsgType::DECISION_PROPOSE_REQ,
			MsgType::DECISION_PROPOSE_RESP,
			MsgType::DECISION_LOOKUP_REQ,
			MsgType::DECISION_LOOKUP_RESP,
		] {
			validate_frame_version(34, frame.0).unwrap();
			assert!(
				validate_frame_version(35, frame.0).is_err(),
				"{frame:?} at 35"
			);
		}
		// Today's Raft version is unchanged.
		assert_eq!(DecisionMode::Today.raft_frame_version(), 15);
	}

	/// Wendelon ADR 0119 D6: every peer exchange (child write, replicate and
	/// fetch, base fetch; request and response) travels in the decision envelope,
	/// and each boundary admits exactly this build's version: not the previous
	/// build's 33, not 35, and not the v1 the generic reader admits.
	#[test]
	fn every_peer_exchange_is_fenced_at_its_exact_envelope_version() {
		use crate::network::wire::validate_frame_version;
		use crate::schema::MsgType;
		for frame in [
			MsgType::TABLE_CHILD_WRITE_REQ,
			MsgType::TABLE_CHILD_WRITE_RESP,
			MsgType::TABLE_CHILD_REPLICATE_REQ,
			MsgType::TABLE_CHILD_REPLICATE_RESP,
			MsgType::TABLE_CHILD_PROOF_REQ,
			MsgType::TABLE_CHILD_PROOF_RESP,
			MsgType::TABLE_CHILD_FETCH_REQ,
			MsgType::TABLE_CHILD_FETCH_RESP,
			MsgType::TABLE_BASE_FETCH_REQ,
			MsgType::TABLE_BASE_FETCH_RESP,
		] {
			assert!(is_peer_exchange_frame(frame.0), "{frame:?}");
			assert!(carries_decision_envelope(frame.0), "{frame:?}");
			validate_frame_version(34, frame.0).unwrap();
		}
		check_peer_exchange_version(34).unwrap();
		for version in [1_u8, 33, 35] {
			assert!(
				check_peer_exchange_version(version).is_err(),
				"version {version}"
			);
		}
		assert!(!is_peer_exchange_frame(MsgType::TABLE_WRITE_REQ.0));
		assert!(!is_peer_exchange_frame(MsgType::READ_RESP.0));
	}
}
