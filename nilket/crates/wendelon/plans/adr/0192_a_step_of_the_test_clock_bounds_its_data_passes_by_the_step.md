# ADR 0192 - A step of the test clock bounds its data passes by the step, not by the lease

## Status
Built on 900f14b9 and landed (hashes and date: see the landing's table). Tests only: the harness
`node/parent_decisions_cluster_tests/time_advance.rs`, its tests, and a hold for a lease owner in the test-only module
`node/test_time`. No product file is touched. The plan (draft 2) and the source were each voted; this text is the
plan with what was built and run.

## Context
`maintenance_drain::passes::a_stop_during_the_aged_evidence_of_a_recovered_candidate_ends_it_within_the_row_limit`
failed in the whole wendelon library on micro at 16 threads, twice of two, each time with "step 89 … node 41's data
pass: pass 89 not completed by its bound (completed 88); failed in data passes, deadline +1.5s". Alone it passed three
times of three.

Read from the code and the two logs:
1. The test clock is real time plus an offset. Step 89 is the step at which the test's 8,192 rows pass the 180 s
   window. The data pass after it builds the candidate over the 8,192 inherited rows: the first data pass of the
   advance with real work, once for each row. It is not the stored-copy proof of ADR 0191.
2. **In the product a data pass has no bound.** `DecisionTask::run_data` is its own task; a long pass delays the next
   data pass only. Lease renewal has its own owner and ticker.
3. **In the harness** `one_step` gave the whole restoration one deadline, the earliest lease expiry of a Full member
   (here 1.5 s after the step), and inside it ran the clock probe passes, the control passes, the data passes, and
   only then asked for the lease passes. So a long build used up the renewal's time, which the product never does,
   and the failure named a "bound" of the data pass that the product does not have.

## Decision
In `one_step` only:
1. After the control passes the data tickets are asked for (after control, because a control pass may create a
   target) **and not waited for there.**
2. The lease passes are asked for at once and waited for, and the judgments made, under the restore deadline as
   before. Nothing about what restores a step changes.
3. After the step is judged restored, the data tickets are waited for under the step's deadline (`STEP_BOUND`, 10 s,
   and the caller's overall deadline). A step still ends with every Full member's data pass done. The tickets waited
   for are those of the last wake: a wake at a new leadership replaces them, and a pass's completion count only
   rises.
4. **What a step records.** A data pass can now end after the judgment. So after that wait the step scans the
   leader's log once more for generation events and records them as the judging scan does. The scan is bracketed:
   the leadership is read, then the applied index and the entries, then the leadership again; the entries are
   recorded and the mark moved only if both readings are the same leadership, otherwise it reads again, under the
   step's bound.
5. The latch and the health of every Full data owner are checked before the step returns, and the step is counted
   only after the data wait. A step whose data wait fails is not counted.
6. A failure says which bound was missed: "… its data passes did not end within the step" against the lease's
   lapse for the others.

No limit is made longer. `STEP_BOUND` and the lease times stay.

## Rationale
The harness is there to hold the test clock to what the product does. The product bounds a renewal by its lease and
bounds a data pass by nothing; the harness had both under the lease. The other way out, a longer restore deadline,
would have hidden a renewal that really comes too late, which is the thing the deadline is for.

## Consequences (The "Negatives")
- A step can now take up to `STEP_BOUND` after its judgment. `restore_total` and `restore_max` still measure to the
  judgment; the data wait has its own `data_wait_total` and `data_wait_max`.
- A test-only hold for the lease owner is new (`PassWake::hold_lease_passes`). The probe, control and data owners
  had one. Unarmed it does nothing.
- What a step records can come from two scans. If the leadership changes between the judgment and the second scan,
  that scan is made at whichever node leads then.

## Verification
RED first, in the harness's own tests, on a three-node cluster with the test clock:
- **R1** `a_data_pass_longer_than_a_lease_fails_no_step_whose_leases_were_renewed`: a data pass held longer than a
  whole lease and shorter than the step bound, two steps. Red on main.
- **R1b** `a_step_records_what_its_data_passes_proposed_after_the_judgment`. Red on main.
- **R2** `a_lease_renewal_later_than_its_lapse_still_fails_the_step`: the guard, green on both.
- **R3** `a_data_pass_longer_than_the_step_fails_it_by_the_steps_bound`. Red on main.

## As built (differences from the voted plan)
1. **The second scan is bracketed by two readings of the leadership** and repeats when they differ. The plan had it
   skip the scan after a change of leadership and leave the mark to the next step.
2. **R1's step counts are looser than first written:** a second of test clock can be two steps, with the lease's
   slack.
3. **Not done as the vote worded it:** the tests do not assert separately that the step's new ticket is pending. It
   shows in the RED's failure text and in mutation 1.
4. The plan's mutation was to be named in the source packet; three were built.

## Figures (each read from its file on 2026-12-30)
Folders under `dc22-ordered-evidence`. bigfoot, debug build.

* **RED and change** (`fable-drain-source/SOURCE.md`): on the RED commit R1, R1b and R3 fail and R2 passes; with the
  change each passes 10 of 10. Every test named `time_advance`, once: 36 passed and 3 failed on the RED commit, 39
  passed and 0 failed with the change. The RED failures read "… pass 2 not completed by its bound (completed 1);
  failed in data passes, deadline +1.796s; no restoration judgment was made".
* **Mutations** (`fable-drain-mut`), one switched build, expected table written before the build, 16 of 16 as
  expected: without the wait for the data tickets R1, R1b and R3 fail; without the scan after the wait R1b fails;
  with the old order R1, R1b and R3 fail. R2 passes in all.
* **Old against new, every test of the five modules that call the clock step** (`fable-drain-step3/RESULT.md`;
  bigfoot alone, each test in its own process, three rounds in turn): 105 tests on the base and 109 with the change,
  all pass 3 of 3. No test's median rose by more than 2 s and a quarter; the largest rise is 572 ms on a test of
  13.7 s. The sum of the 105 medians is 433.7 s on the base and 431.5 s with the change. `architecture_test` with
  the change: 223 passed, 0 failed.
* **The test this began with, in the whole library with all the landing's units**
  (`claude-combined-micro/result/lib.log`, micro; `claude-dc399-one-write-source/whole-lib.log`, bigfoot): it passes
  in both. On micro it ran for over 60 seconds before it passed.
* **That run on micro was not green:** 5,357 passed and 2 failed. Neither failure is one of this unit's tests: a
  test of ADR 0191 on an unwrap in the harness's `leader()`, and `a_deposed_leader_accepts_writes_with_its_lsm_install_unsubmitted`, whose premise was lost. Both have a
  test-only repair in this landing and pass in the run on bigfoot (5,383 passed, 0 failed).
* **The longest data wait of a step** (`claude-data-wait/lib.log`, bigfoot; `claude-data-wait-micro/result/lib.log`,
  micro; the whole library at 16 threads on the landing's code, with a patch outside the unit that prints it for
  the test this began with; 148 steps on both): **0.453 s on bigfoot and 1.692 s on micro, of the 10 s it may
  take.** On micro that is more than the 1.5 s of the lease's deadline under which the step failed before the
  change, and far from the step's bound: the failure is removed and not moved. The time to the judgment was at
  most 0.031 s on bigfoot and 0.122 s on micro. The run on bigfoot was green (5,441 passed, 0 failed); the run on
  micro had 5,439 passed and 2 failed, neither a test of this unit (two tests of ADR 0194, by Claude's reading
  faults of those tests on a slow machine, with a repair of their own).

## Open Questions
- **clippy.** `cargo clippy -p wendelon --lib --tests` ends with an error on the base and with the change alike:
  the same kinds, counts and files. So the change adds no warning, and "clippy passes" is not shown by that command.
- No test moves the leadership between the judgment and the scan after the wait, so the repeat in the bracketed
  scan is read, not run. No mutation makes R2 fail.
- A lock held through the whole-state clone in `build_candidate` grows with the state. Not measured and not a
  finding; named so that it is not lost.
