# ADR 0193 - A dropped run whose Complete is refused holds the reopen fence again

## Status
Built on main 90817714 and landed with ADRs 0190 to 0192 and 0194 to 0195. It closes DC-398, which Fable found by reading
in ADR 0188's code. Changes ADR 0188: a confirmation is no longer for good.

## Context
A store that is opened again holds a fence while rows of its cleanup are open. ADR 0188 lets a member that follows confirm
a row at `RunDropped` against the applied state, and a confirmed row does not hold the fence. But the confirmation stayed
when its reason went: the row's Complete could be refused later, and the message said "it remains fenced" while the store
was open. A store that had led all along kept its fence in the same case.

## Decision
A confirmation excuses a row from the reopen fence only while nothing contradicts it.
1. When the fence is lifted past a confirmed row, the store remembers that row as excused.
2. A pass that reads something against the row takes the confirmation back: its Complete refused, another digest, the claim
   gone, a prefix below the acknowledged one, applied without its submission. The fence stands again **if it had been lifted
   past this row**.
3. Lifting and raising the fence share one lock, so a check that is under way cannot clear a fence that was just raised.
4. From the send of a Complete on, its row is not confirmed any more, whatever the answer. That it was excused is kept, so a
   refusal still raises the fence. A member that follows again confirms anew.
5. **A leading member that cannot check the row's quarantined file again takes the confirmation back,** for any failure: the
   read of the whole file at both callers, and the check of its name just before the send. A read error counts like a lost
   file.
6. A member that follows reports a Complete that is recorded as Cancelled at `QuarantineRecorded`. It was silent. That row
   holds no reopen fence on any member, so only the report changes.

## Rationale
The measure for 2 and 5 is the store that was opened again and has led all along. Its row was never confirmed, so its fence
stands. A member that followed in between is now neither laxer nor stricter. The condition in 2 is for the same reason: only
an open raises this fence, and a store that was never opened again holds none for a refused Complete.
To tell a lost file from a read error was considered for 5. It would need a list of errors that someone keeps right, and it
would make the member that followed laxer again.

## Consequences
- A member that followed and leads again is not ready while the file cannot be read. A passing error costs one pass.
- A confirmation speaks for the moment in which it was made. A member that goes on following does not read the file again; it
  finds a loss when it leads.
- A leader whose own removal is refused raises the fence in the next pass, not in the same one. An output cleanup raises it
  in the same pass.

## Verification
- RED (ba0c82a1): of 7 tests 5 fail on main in three rounds of three; two are controls. With the fix all 44 tests of
  `following_owner` pass, three rounds.
- A removal that was never sent and whose claim is gone (daaac874): 10 of 10 fail without the fix and pass with it.
- Decision 5 (tests 7606876c, fix 904fd3d3): three tests, a file that is lost, one that is back, one lost just before the
  send. All fail without it. With it 48 tests pass, three rounds, and `storage::manager` has 1,344 passed, 0 failed.
- Mutations, each caught: the fence not raised; raised without its condition; the confirmation kept at a contradiction; kept
  at the send; the silent report; and decision 5 left out at each of its three places.
- Not run: a cluster of daemons in this state. A Complete that is cancelled at `QuarantineRecorded` is made by hand in its
  test; no workflow leaves such a row.
