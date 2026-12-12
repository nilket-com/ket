# ADR 0759: Move the CTAS intent fingerprint into the shared primitives

This is step S3-III-K1 of ADR 0748 (R0, toron-core), planned on main c34fc478 (S3-III-L, ADR 0758, pushed).

**Approval:** S3-III's scope r2 was approved 3/3 by Claude, Codex and Gemini: the order L, K, T, IO, F. Its terms for K1:
- ADR 0748's "Not in R0: ... the CTAS saga types" gets an explicit carve-out for CtasIntentFingerprint alone;
- the type moves to nilket-primitives, and Wendelon re-exports it at wendelon::schema::ctas::, wendelon::schema:: and wendelon_client::;
- the pins: S1-style TypeId and binding pins at every old path; S0's golden bytes stay equal (wendelon/tests/primitive_encoding_goldens.rs:1955); the type identity of ExecutionPlan::CreateTableAsSelect.intent_fingerprint.

This plan needs its own 3/3, and K1's build packet gets its own vote.

## Context
**The three rows.** K1 takes these rows of core_boundary_crossings.tsv (63 at main), all prod, target extern:wendelon_client:

| Core file | Line | Path |
|---|---|---|
| binder.rs | :3984 | `wendelon_client::CtasIntentFingerprint` (the return type of `ctas_intent_fingerprint`) |
| binder.rs | :4007 | `wendelon_client::CtasIntentFingerprint::new` |
| ir/execution.rs | :372 | `wendelon_client::CtasIntentFingerprint` (the field of `ExecutionPlan::CreateTableAsSelect`) |

**The type** is wendelon/src/schema/ctas.rs:35-47, 13 lines:
- `#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]`, `#[serde(transparent)]`, `pub struct CtasIntentFingerprint([u8; 32]);`;
- one inherent impl with `pub const fn new` and `pub const fn into_bytes`.

It has no other impl anywhere in the tree: a search for impls naming it finds only the inherent one. So no Wendelon-owned trait impl stays behind, and the orphan rule does not arise. It depends only on serde, which nilket-primitives already has, with derive.

**Its users:**
- Toron's core:
  - binder.rs computes it (ctas_intent_fingerprint, whose bytes binder::tests::ctas_intent_fingerprint_bytes_are_pinned pins);
  - ir/execution.rs carries it.
- Toron outside core:
  - ctas_catalog.rs imports it from wendelon_client (:15) for the CTAS catalog request;
  - tests/ctas_test.rs:1358 builds an ExecutionPlan with `wendelon_client::CtasIntentFingerprint::new`.
- Wendelon: raft_storage.rs (8 mentions) and network/data_server/tests.rs (2), through crate::schema; tests/primitive_encoding_goldens.rs:37 and :1955, through wendelon::schema::ctas.
- wendelon-client re-exports it in its list at lib.rs:106.

**The saga types stay.** CtasOperationId, CtasExpectedBinding, the saga phase and entry types, and the two constants stay in Wendelon. The carve-out is this one type.

## Decision
- **D1. The move.** The 13 lines move byte for byte to a new nilket-primitives/src/schema/ctas.rs. It gets a two-line module doc and `use serde::{Deserialize, Serialize};`. nilket-primitives/src/schema/mod.rs gets `pub mod ctas;` and `pub use ctas::*;`, in the order of its other modules. So the new paths are nilket_primitives::schema::ctas::CtasIntentFingerprint and nilket_primitives::schema::CtasIntentFingerprint.
- **D2. Wendelon keeps every path.**
  - wendelon/src/schema/ctas.rs gets `pub use nilket_primitives::schema::ctas::CtasIntentFingerprint;`, with a one-line doc, after its imports. That keeps wendelon::schema::ctas::.
  - The existing `pub use ctas::*;` in wendelon/src/schema/mod.rs keeps wendelon::schema::.
  - wendelon-client's re-export list keeps wendelon_client::.

  No Wendelon or wendelon-client user changes.
- **D3. Toron's core.** The three sites name the type as `nilket_primitives::schema::CtasIntentFingerprint`, in place. Each is one line, and binder.rs stays at 6484 lines, its cap. ctas_catalog.rs (adapter) and ctas_test.rs keep the wendelon_client path; they are binding evidence for the old path.
- **D4. The one guard over the changed text.** architecture::storage_wendelon_boundary::ddl_admin::adr033_execution_ctas_has_no_precreate_identity requires the CTAS body to contain `intent_fingerprint: wendelon_client::CtasIntentFingerprint,`. It now requires `intent_fingerprint: nilket_primitives::schema::CtasIntentFingerprint,`. Its other required and forbidden entries are unchanged.
- **D5. The ratchet.** The three rows leave core_boundary_crossings.tsv: 63 rows go to 60, with no row added.
- **D6. The pins**, in tests/core_split_path_identity.rs (toron depends on wendelon, wendelon-client and nilket-primitives):
  - ctas_intent_fingerprint_is_one_type_at_every_path: the TypeId at wendelon::schema::ctas::, wendelon::schema::, wendelon_client:: and nilket_primitives::schema:: each equals nilket_primitives::schema::ctas::'s.
  - ctas_intent_fingerprint_binds_at_old_and_new_paths:
    - ExecutionPlan::CreateTableAsSelect's field binds as nilket_primitives::schema::CtasIntentFingerprint, and through it as wendelon_client::CtasIntentFingerprint;
    - a value made at the new path is assigned through the old Wendelon path, the client path and the new module path;
    - its bytes come back unchanged, and it equals the value made at wendelon::schema::.
  - The golden bytes: wendelon's error_field_types_keep_their_forms already checks `ctas_intent_fingerprint.postcard` (fixtures/primitive_encodings/error_field_types.txt:1) through wendelon::schema::ctas. It is unchanged and must pass.
  - binder::tests::ctas_intent_fingerprint_bytes_are_pinned keeps the fingerprint's computed bytes.

## Verification
K1's build packet runs the same gate as L's (ADR 0758). These checks are specific to K1:
- **The change set:** the plan record and 8 files. The source files are binder.rs, ir/execution.rs, wendelon/src/schema/ctas.rs, nilket-primitives/src/schema/mod.rs and the new nilket-primitives/src/schema/ctas.rs. The test files are the crossing list, ddl_admin.rs and core_split_path_identity.rs. No fixture changes.
- **A static check, independent of the generator:**
  - the 13 lines at main's wendelon ctas.rs equal the block in the new file;
  - Wendelon's ctas.rs no longer defines the type and has the one re-export line;
  - the two mod.rs lines are present;
  - no core file names `wendelon_client::CtasIntentFingerprint`;
  - the needle in D4 holds.

  Negative controls run on the regenerated tree: one changed byte in the moved block, and a restored wendelon_client path in a core file.
- **Regeneration:** the generator on main's tree, then rustfmt, gives the final files byte for byte.
- **The reader audit** over binder.rs and ir/execution.rs: every test that reads them, and every literal whose count changes. The only change is D4's needle (1 -> 0 at the old text).
- **A literal audit for Wendelon and nilket-primitives.** Every string literal in Wendelon's tests is compared between main and the final commit: its total count over Wendelon src plus nilket-primitives src, and the set of files containing it. Each changed row is classified. This covers the whole-tree guards that scan both trees (for example mutation_visibility_architecture_test.rs's wendelon_src_scan_roots).

  On the prototype, 42 of 21,836 literals change, and all 42 are incidental. Most are generic tokens (`fn `, `Self`, `impl`, `use`, `and`); the others are `pub use `, `pub mod `, `//!`, `serde`, `Serialize` and `Fingerprint`. Where the tests use them:
  - test_mod_rs_files_are_manifests_only reads only Wendelon's own mod.rs files, and K1 changes none of them. The two lines added to nilket-primitives' schema/mod.rs are manifest lines in any case;
  - the serde and Serialize lists in mutation_visibility_architecture_test.rs are scoped to the mutation-visibility subtree;
  - the seven wendelon_src_scan_roots scans match markers that K1 does not touch (`from_source(`, `mark_store`, `grant_permission2(` and others). Their `use`, `impl`, `self` and `derive` are syn identifier comparisons on named files.
- **The crossing scan:** 63 at main, equal to the committed list; 60 at the final commit, equal to the committed list; exactly the three rows removed.
- **nilket-primitives' dependency denylist** under its three feature sets (ADR 0749), unchanged.
- **The nilket lane** with an empty allowlist, and these required tests, each reported ok exactly once:
  - the two new pins;
  - error_field_types_keep_their_forms;
  - binder::tests::ctas_intent_fingerprint_bytes_are_pinned;
  - adr033_execution_ctas_has_no_precreate_identity;
  - executor_and_fragmenter_reject_direct_ctas_execution;
  - S1's three primitives_path_identity tests;
  - the existing core_split_path_identity tests;
  - wendelon's adr0094_write_cap_and_legacy_replay_have_one_authority, which lists src/schema/ctas.rs;
  - the core_boundary tests.
- **Clippy, the diagnostic check and the fixture captures**, as in L.

## Out of scope
- The CTAS saga types (R2 and R3, as ADR 0748 says).
- ctas_catalog.rs's import path. It is adapter code, and F and S4 decide adapter imports.
- Any change to the fingerprint's recipe or bytes.
