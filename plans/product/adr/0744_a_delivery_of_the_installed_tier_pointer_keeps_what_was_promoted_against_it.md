# ADR 0744: a delivery of the installed tier pointer keeps what was promoted against it

Status: proposed, with its implementation, for landing review (Codex 01a23727). Off main, on the repair base bac584d6106f. It changes one clause of Wendelon ADR 0131 (C1) and the trigger of the DC-304 stale-attempt tests; neither document is edited.

## Why
- **One offload delivers its pointer twice at the node that tiered the slab.** First the state machine applies the commit (`ManagerTierObserver::on_slab_tiered`). Then the sweeper, once its proposal has returned, applies the same pointer itself (`SlabSweeper::tier_one_admitted_slab`, `LocalCaller::SweeperFirstTier`). Its comment calls that apply idempotent, and `publish_committed_tier_pointer` asserts that "identical tier pointer replay must remain a no-op" for the row plan.
- **For promotion it was not.** Every publication, the identical one included, took the slab's registered local copy and released its file, erased the slab's counted reads, and removed its admission.
- **What that did** (ext4, the node-level test `a_node_shutdown_disposes_of_a_promoted_copy_and_the_reopened_node_promotes_again`, twelve copies at once):
  - The test failed its premise in 3 of 36, 2 of 72 and 3 of 120 runs, and twice in full gates.
  - With the second delivery held: the threshold reads registered a copy; the delivery, let go, took it (3 of 3 runs).
  - Unheld, traced: the second delivery arrived while the threshold read's installer was working. It removed the admission, the installer's registration was refused and its file removed, and three further reads promoted the slab.
- **Cost.** A whole-object fetch and an install thrown away, and reads of the current publication uncounted. No wrong answer was observed: the slab keeps serving from the object store. The extra object I/O is shown in this schedule; how often a fleet meets it is not measured.

## Decisions
**D1. A delivery of the pointer already installed is not a transition.** In `publish_committed_tier_pointer`, under the state lock that every admission and registration takes, the delivered pointer is compared, whole, with the one installed for the slab. If they are equal, the delivery leaves three things as they were:
- the reads counted for the slab;
- the slab's admission, whether its attempt is fetching or installing;
- a registered copy, with its ledger registration and its file.

**D2. Any other pointer is a transition, as before.** It takes a registered copy and records its release, erases the counted reads, and removes the admission. That includes the first pointer installed again after another (A, B, A): each step compares with what is installed at that moment, so both are transitions.

**D3. An attempt is named by its token, never by its pointer.** Nothing here lets an attempt finish because pointers are equal. The handoff still requires the exact-token admission, and registration still requires `Installing(attempt)` for the record's own attempt and the record's pointer installed. An attempt whose admission a transition removed stays revoked when an equal pointer is installed later: its entry is gone, and no token is issued twice. The capacity token and the file identities are checked as before.

**D4. The delivery itself is not skipped.** Only the three effects of D1 are conditional. A duplicate delivery still persists the pointer row under the delivery's control index, resolves its proposal token, clears the retired-cleanup candidate, completes its publication, releases a sealed backing if one is still there, and retries an unlink that an earlier release left owed.

**D5. Nothing durable changes.** No format, phase or recovery path is touched. The comparison reads only in-memory state.

## The contract this changes
- **ADR 0131 C1** required a same-pointer replay, with an installer held, to revoke the installer's right to register: the candidate was removed and the next eligible read admitted again. Under this ADR the replay leaves the admission, and the released installer registers its candidate. The rest of C1 stands: the replay never waits on the installer, the installer keeps its names, and reads meanwhile start no second installer.
- **Why C1 no longer needs the revocation.** ADR 0131 D1's exclusion (no admission, eviction or release for a slab while an installer's record exists) is what keeps a second installer off the names. It does not depend on the replay revoking anything.
- **DC-304 and DC-305 stale-attempt tests, C8, C10 and the ADR 0132 D5 census** used an identical pointer as the event that ends an admission or takes a copy. They now use a real transition (to a successor and back), and assert the same outcomes.

## Algebra
- **Identity of a publication, for promotion:** the whole installed `TieredSlabPointer`. Two deliveries are the same publication exactly when the delivered pointer equals the installed one at the delivery's own critical section.
- **Identity of an attempt:** its `RehydrationAttempt` token, issued once at admission.
- **Key versus identity:** pointer equality is narrower than attempt identity (A, B, A gives two equal pointers and two different epochs of admission). It is used only to decide whether a delivery is a transition. It never authorizes a registration; D3 keeps that on the token.
- **The counted reads' key** is the slab id. It is sound only between transitions, and every transition erases it.

## Tests (with the implementation)
1. **Storage, exact delivery** (new): the count below the threshold is kept and the next read is the threshold read; a fetch held at the threshold keeps its admission and its one fetch installs the copy; a registered copy keeps its file and registration while the delivery's control index becomes durable; an owed release is still finished by the delivery.
2. **C1, rewritten:** with the installer held, the replay returns, the admission and the record stay, reads start no second promotion, and the released installer registers.
3. **A, B, A with the installer held** (new): both transitions return; the old candidate is removed by identity and never registered; the next eligible read promotes.
4. **Converted to a real transition:** the three DC-304/DC-305 stale-attempt tests, C8 (cleanup failure), C10 (capacity across a publication) and the ADR 0132 D5 census.
5. **Node, the path that showed it** (new): the sweeper's second delivery is held while the threshold reads register a copy; let go, and followed by a third delivery of the same pointer, the copy and its file are still there. The original node-level test is unchanged, with its threshold and its assertions after the reopen.
6. **Red and green:** with the product change removed and the tests kept, the three exact-delivery tests that depend on it, the rewritten C1 and the node control fail; with it, all pass.

## Residuals and out of scope
- The sweeper still makes its second apply. Removing it is a separate question: other wirings have no observer, and its other work (D4) is wanted.
- How often a fleet meets the discarded promotion was not measured.
- A registered copy is still released by every transition, also one whose object holds the same bytes under another name.

## Rejected
- **Wait in the test until the sweeper's pass is over.** It makes the test pass and leaves the product discarding promotions on every offload that is read early.
- **Skip the whole apply when the pointer is installed.** It would also skip the control index, the token, an owed unlink and the publication's completion (D4).
- **Compare a generation or the object name only.** A pointer differing in any field is another publication; the whole value is compared.
