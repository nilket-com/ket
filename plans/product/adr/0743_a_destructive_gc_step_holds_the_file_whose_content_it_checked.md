# ADR 0743: a destructive GC step holds the file whose content it checked

Status: proposed, with its implementation, for landing review (Codex 01a2359d; revised after review 01a235da). Off main, on c0bd10c95. It enforces ADR 0697 section 6.1; that ADR is not edited.

## Why
- **The rule (ADR 0697 section 6.1):** every local phase of a terminal workflow is identity-exact for the file its intent recorded; an identity mismatch in any phase is fenced, and nothing is unlinked.
- **How it was checked.** One function opened the path, compared device and inode number with the record, hashed the bytes, compared length and digest, and closed the file. Later, under the lease and the locks, another stat-ed the path and compared device, inode number and length. The comments called the second "the same inode rechecked".
- **Why that was not the same inode.** An inode number names a file only while a name or an open descriptor holds the inode. Between the two checks nothing of the workflow's did. If the last name is removed there, the number is free, and ext4 hands it to the next file created (12 of 12 trials on the fixture host; tmpfs 0 of 12).
- **What it let through** (test `a_reservation_cleanup_refuses_other_bytes_of_the_recorded_length_after_its_validation` on the unchanged product, ext4, the swap placed by the existing test hold; commit e01bd8879c9b): a file with other bytes of exactly the recorded length, swapped in after the content check. At the disposal it was linked into quarantine, unlinked from its name, and Complete was sent for it. At the purge it was unlinked. On tmpfs both steps fenced.
- **The recurring gate failure was beside this.** `a_replaced_original_or_entry_at_quarantine_fences_and_is_kept` removed the entry's last name and wrote the same bytes back. On ext4 every recorded field matched again and the removal went on. That fixture did not make another inode; the file disposed of had the recorded length and digest.

## Decisions
**D1. One value proves a recorded file, and it holds the file.** `RecordedFile` owns the descriptor the content was read through, and the identity that content has. It has two constructors and no other: `read`, for a record (one descriptor gives the device, the inode number and the bytes), and `verify`, against a record (device and inode number as recorded, then length and digest, through the descriptor that is kept). Both open the name itself: a symlink there is refused, not followed, and the open does not block on a FIFO. Both refuse what cannot be the file before a byte is read: anything that is not a regular file; for `read`, a file that is not the one the store already owns a descriptor for, when it owns one; for `verify`, another device, inode number or length.

**D2. A name is compared with the held file.** `RecordedFile::require_at(path)` stats the path and compares device and inode number with the HELD descriptor's own `fstat`, and the length with the recorded one. While the descriptor is open the inode cannot be freed, so an equal number is the same file. `present_at` is the same, with absence as an answer.

**D3. Every local step on a recorded file is given the held file and compares the name immediately before its I/O,** under the exclusion the step already takes (the claim, the canonical lease, the maintenance gate and the tier lock, as each path had them):
- the link into quarantine, and then the entry just made, before anything further is done to either name;
- the unlink of the original;
- the unlink of the quarantine entry, and again after the progress write that precedes it.
This covers the LSM removal (`gc_dispose_run`, `gc_resume_disposal`, `gc_finish_removal`) and the reservation cleanup (`cleanup_dispose`, `cleanup_resume_disposal`, `cleanup_finish`). A resumed LSM disposal settles an earlier release of the same file before it drops the run, and that release may be the original's own unlink: whether the original is still at its name is decided after the settlement, under the same exclusion. Gone, the removal goes on from its entry; there, it must be the held file; the entry is compared again either way. The free-standing comparison of recorded numbers stays only to choose which name to read; it is private to the module and authorizes nothing.

**D4. Complete is sent for an entry that is still the one validated.** All four sends go through one function, `gc_submit_complete`, which compares the quarantine entry's name with the held file after everything the send needs has been prepared (the preflight, the transition to submission) and immediately before the send. The caller keeps the held file until the send has returned. No lock spans the ring await.
- On the two live routes (the LSM sweep and `run_cleanup`) the held file is the one the disposal returns.
- On the two recovery routes at `RunDropped` (a reopen, or a pass that failed after the run was dropped) nothing is held: the entry's content is verified again first, and that entry is the held file.
- An intent with no file is unchanged: there is nothing to bind, and its order (claim, local work, Complete) is the same.

**D5. The purge acts only on what it validated.** From `PurgeAuthorized` an absent entry is still an unlink that already happened, and its directory sync and `Purged` record follow as before. An entry that appears where none was there to read is not removed: the purge is refused.

**D6. A record's identity comes from one descriptor.** The original's identity for an LSM removal, and the identity recorded for an abandoned output (relocated, found at its abandoned name, or found at its slab path), are read through `RecordedFile::read`. A relocation holds that file while it is given its new name and loses the old one.

**D7. Nothing durable changes.** `GcFileIdentity` and its encoding, the phases, their order, and what an ordinary resume does are as they were. Evidence does not outlive its open: a reopened store reads the content again before it acts.

## Scope and limits of the holder
- A descriptor pins the inode. It does not pin a name. Name stability through the actual I/O is the store's exclusion, which every step here holds; the comparison is made immediately before each call to narrow what is left.
- A writer that bypasses the store's exclusion can still change a name between a comparison and the system call after it, and can change bytes in place, through the same inode, after they were read. Neither is closed here.
- Hashing stays outside the canonical lease and the locks, as before. Holding a descriptor is not holding a lock: it is carried across the Complete submission on the live routes, and nothing else is.

## Algebra
- **Identity of the file a step acts on:** the open file description held by `RecordedFile`. Device and inode number are its locator while it is held, and only then.
- **Identity of the recorded file across a reopen:** length and digest (ADR 0697), with the recorded device and inode number as a necessary condition at the moment the content is read. The revision is a per-open counter and is compared only within the open that recorded it.
- **Key versus identity:** the key compared under the lease (device, inode number and length of a name) is narrower than the content identity, and is sound only because the holder pins the inode. Without the holder it is a HOLD; that was the defect.
- **Not decided here:** a file with the same bytes whose inode number returned across a reopen is indistinguishable from the recorded one by anything the record holds. It is accepted today. This ADR does not make that acceptance a requirement, and a later, stronger identity may refuse it.

## Tests (with the implementation)
1. The reservation cleanup's product case, with the two stages asserted independently: before disposal the other file is kept at its name, nothing is linked or recorded, and Complete is withheld; before the purge the entry and the `RunDropped` record are kept although Complete has applied.
2. The same swap on a GC removal after a reopen: the resumed disposal at P2, and the purge from P3c and from `PurgeAuthorized`. And with nothing held: after a reopen at `RunDropped` with Complete not yet sent, other bytes of the recorded length under the entry's name are refused before Complete goes.
2a. An entry that loses its name at the send (moved away, or another file with the same bytes renamed over it) after it was validated: no Complete goes out, counted at the committer, on the LSM recovery route and on the reservation cleanup's live and recovery routes; with the name back the ordinary recovery sends Complete and finishes.
2b. A resumed LSM disposal whose settled release unlinks the original, with the original at its name when the resume starts: the removal goes on. With another file at that name it fences and the file is kept. The existing sync-only case is unchanged.
3. An entry appearing at a purge that validated none is kept and fences; with it gone again the absent-entry recovery finishes.
4. The live LSM route: other bytes of the recorded length at the original, at the disposal's entry hold, are refused before any link, and Complete is not sent.
5. A genuine other inode with the same bytes (written beside, renamed over) fences at P1 and P2; a name removed and rewritten with its bytes fences when its number changes. When its number returns, what happened is recorded with what was on disk, and only safety is required: a valid resume to the end, or a fence that leaves the entry and the recovery state as they were.
6. Mutation controls, never committed: with the value not holding its file and a name compared with the recorded numbers, as the old recheck did, the held-file cases of tests 1 and 2 fail on ext4; with the send not binding the name, and the original's presence decided before the settlement, tests 2a and the first case of 2b fail.
7. The storage manager module, with every per-phase resume, on ext4 and on tmpfs.

## Residuals and out of scope
- The two limits above (a writer outside the store's exclusion; bytes changed in place after validation).
- Refusing a same-bytes file whose inode number returned across a reopen. It needs an identity the record can carry across a reopen (ext4 has an inode generation; tmpfs does not answer that query) and a format change.
- Device numbers are not promised stable across a restart, and a store restored by copying files has new inode numbers. Either would fence every unfinished removal. Not examined here.
- The first disposal and the purge each still read the whole file once, as before; the held file saves no read.

## Rejected
- **Repair only the fixture.** It makes the recurring gate failure pass and leaves the product case.
- **Hash again under the lease.** Correct, but a whole slab would be read while the lease and the locks are held; the design reads content outside them on purpose.
- **Add the inode generation to the record now.** Not uniform across the supported filesystems, a format change, and not needed for the stated rule.
