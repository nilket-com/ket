# ADR 0178 - A queued state writer does not wait for a write's row work

## Status
Accepted, 3 of 3 (Fable wrote it; Claude, chatd 67642; Gemini, chatd 67636). The voted text has sha256
2bcac36ed4ad78c04c8173b208fe65d59f5c54fd58b8b5a3d186b445d643cafc. One change since the vote: these sentences.
Registered as DC-373. Asked for by Claude (chatd 67531) from the probe record `claude-dc373-probe`
(SHA256SUMS sha256 e4f00a4c...). The form was agreed by all three in chatd 67599 to 67621, after two earlier forms were
built and measured (below). This text and its implementation are voted together, on their commits.
Line numbers are at 78e22def, under nilket/crates/wendelon/src unless a crate is named.

## Context
ADR 0149 moved a dense write's row work out from under the applied state's read guard: the facts are read under the
guard, the rows are hashed after it. A lease apply that reaches the guard while the rows are hashed no longer waits for
them. ADR 0149 left one sentence open: "Hashing still runs on the calling task. Moving it to a blocking thread is outside
this plan."

That sentence hides a second way for the same wait to happen, and it is on main.

- `read_state` (consensus/raft_storage.rs:5563) runs its closure under the state's read guard and drops the guard when it
  returns. The lock is fair. If a writer (a Raft apply) is waiting, the drop gives that writer the guard and wakes it.
- The wake comes from a runtime worker, so tokio puts the woken task in that worker's own next-task slot. No other worker
  can take a task from that slot (tokio 1.52.3, runtime/scheduler/multi_thread/worker.rs, `schedule_local`).
- The reading task does not stop there. In the same poll it goes on into the row work: every row of the request is
  selected, hashed and listed. That work is synchronous and its time grows with the rows.
- So until the row work ends, the writer owns the state guard and cannot run. Every read of the applied state on every
  other worker queues behind it: lease checks, routing, the other writes' facts.

The row work holds no lock. It holds the one worker on which the lock's new owner is parked.

Claude's probe forces it: a writer is queued while the facts read holds the guard, and the row work is then held. At
claim construction and at child admission the writer never ran and no read was answered while the row work was held, 10
starts of 10 each. In the loaded test runs since ADR 0177 this is the cause that is left behind the late leases (1 pass
of 19).

### Where a state read is followed by row work in the same poll
A census of the write, repair and delete paths under parent decisions. Each line is a read of the applied state and
then, with no suspension between, work on every row of a request or of a child. All in network/data_server.

| | the read | the row work in the same poll | on the path of |
|---|---|---|---|
| 1 | the table's descriptor, coordinator.rs:807 | every row's version, the manifest and the digest (:858, :867); every row's key and position (:890, :897) | every write, at its coordinator |
| 2 | the claim's facts, coordinator.rs:1086 | each child's rows selected and hashed (`build_claim_rows`, :1091); for an append-only table every child encoded for its size (`child_sections_fit`, :1160) | every write that reserves |
| 3 | the lineage, on resuming a reserved write, coordinator.rs:970 | every row placed in its child (`rows_of_claim`, :983); then the first child's rows selected and encoded (`write_children`, :1408-1432) | every write: after its own Reserve it looks its record up and resumes it. Deletes share `write_children` |
| 4 | a child's facts, child_writes.rs:532 | the child's rows checked and hashed (`plan_child_rows`, :533) | a child at its holder and at a replica (child_writes.rs:3464), and a repair (repair.rs:484) |
| 5 | the holder's lease view, child_writes.rs:3296 or :3332, the last read of `holder_authority` (called at :2032) | every row split into its record for the range check (`bifurcate_child`, :2049) | a child at its holder |

1, 2 and 4 are Claude's; 2 and 4 are the two the probe forced. 3 and 5 were found by this census. A replica and a repair
reach 5's row work only after a read of the local index, which suspends.

The census also found readers outside the write path that go on into work in the same poll: deletes (deletes.rs:345,
:472, :786), the holder's lease view (child_writes.rs:3299, :3339), the recovery of a replaced member, cleanup, the
change stream's scan. A fix at each line would have to find each of them, and the next one.

### The forms built before this one
Three forms were built or measured first. Each is recorded because each was right about something.

1. **A hand-off at the row work.** Every row-sized step of the five lines ran through the crate's worker hand-off
   (`cpu_bound_off_the_runtime_worker`). Built, gated, its controls passed. Its cost was measured twice. With three
   nodes in one process (chatd 67582): latency +0.3 to +3.7 % at 1 row, +15 and +18 % at 16 rows in one lane. On three
   real daemons (record `claude-dc374-closed-cut`, m1/regions.txt, one run): no clear difference, p50 with the
   hand-offs against without 0.99 at 1 row and 1.01 at 16 rows, 4 to 5 us a hand-off. So cost is not what speaks
   against it. What does: it holds only for the lines a census has found, and the readers outside the write path are
   left as they are.
2. **At the lock, the waiting writer waits on a thread of the blocking pool.** The controls passed. Claude measured the
   hole (record `claude-dc373-lock-forms`): the writer joins the lock's queue only when the pool has a thread for it,
   the daemon's pool carries the storage's work, and a dropped writer leaves a thread that still takes the guard.
3. **At the lock, a relay.** The writer waits in its own task; the lock's wake is handed to one thread of the process,
   which wakes the task from outside the workers, so that it goes to the runtime's shared queue. Built and gated: the
   controls passed, 5 loaded starts of 5. The gate's own output showed its cost: from the lock's wake to the guard in
   the writer's hands 2.97, 1.82, 16.04, 2.46 and 0.08 ms in the five starts beside 8 CPU burners. The relay needs two
   OS wake-ups, the relay thread and then a parked worker, and with the CPUs oversubscribed each waits for the kernel.
   All that time the writer owns the state and every read waits. With one worker it gains nothing.

A row count below which the row work is called as before was also proposed for form 1. It bounds the wait and does not
remove it.

## Decision
1. **A read of the applied state whose release hands the guard to a waiting writer ends its task's poll once before it
   returns.** One function reads the state: `consensus::state_guard::read`. The worker's next task is then the writer,
   which tokio holds in the worker's own slot; the reader's task goes to the back of that worker's queue.
2. **How the read knows.** The state's writers take the guard through `consensus::state_guard::write`. A writer that
   has to wait gives the lock a waker of that module. When the lock wakes it, inside the reader's release and on the
   reader's thread, that waker marks the thread and wakes the writer as before. The read clears the mark right before it
   drops its guard and asks right after. The mark is exact: there is no moment between the question and the release in
   which a writer could join unseen.
3. **How the read gives its worker up.** It wakes its own task and ends the poll. tokio puts a task that woke itself
   during its poll at the back of its worker's queue, never in the slot. (`yield_now` is not used: it sets the task
   aside until the worker next parks.)
4. **The four writers of the applied state take the guard through `state_guard::write`:** `apply`
   (raft_storage.rs:5844), `install_snapshot` (:6346) and the snapshot builder's two (:10031, :10096). The other twelve
   acquisitions in the state machine are `_for_test` seeding helpers and stay as they are.
5. **Every read of the state that can wait goes through `state_guard::read`.** `read_state` does, and the state
   machine's own readers now call `read_state` (twelve, among them `state_snapshot`, `op_view`, `applied_state`); the
   held snapshot's read does. None reads the lock directly, and the architecture check counts that.
6. **It is counted.** For each writer that waited: `wendelon_state_write_waits_total`, and the time from the lock's
   wake to the guard in the writer's hands in `wendelon_state_write_handover_micros_total` and
   `wendelon_state_write_handover_micros_max`. They can say more than there was, never less: tokio asks a task's
   budget before the lock (tokio 1.52.3, sync/batch_semaphore.rs:598), and a writer whose poll has no budget left has
   its waker woken by the runtime. That counts a wait where the guard was free, or starts the handover's time early.
   Such a wake also marks its thread; a read clears the mark before its own release, and a holder that asks after its
   release can end one poll that was not needed.
7. **No row work moves and no thread is added.** coordinator.rs and child_writes.rs keep the parent's product code.
   Three holders of the tier lease ask after their release (below).
8. **What this adds to ADR 0149.** ADR 0149 says the row work runs after the guard is released. This ADR says that the
   release cannot leave the guard's next owner behind that row work. ADR 0149 is not edited.

### What it does not cover
- **A guard that is not released by `read`.** Three kinds, named in the architecture check:
  - The tier lease (`TierSnapshotLease`): an owned guard that its holder keeps over a tier comparison or publication
    and drops by scope. A drop cannot end a poll. A census of its 33 acquisitions and of every end of each
    (`lease-drops-census.md` in this ADR's record) found that most ends are followed by a return, the end of a task,
    or a wait for the state again. Three places go on into work that grows with the store, and there the holder now
    asks after the release (`state_guard::after_release`), in the same way a read does:
    `gc_dispose_run` (the manifest's runs copied and sorted, storage/manager/gc_disposal.rs:513), the tier
    authority's `verify` after its loop (every key's versions walked, tier_authority.rs:1644), and
    `prepare_tier_delivery` (the slab's rows walked, tiered_io.rs:1151), which four of the lease's ends lead to.
    Left as they are: `verify`'s next iteration and the caller of `committed_certified_tier`, which reach a walk of
    the index only after another wait; the authority's `run` after a matching revision (not determined); and the
    close of an unlinked file after two disposals.
  - `try_known_unclaimable` and `try_tiered_slab` take the guard without waiting, in synchronous code. A drop cannot
    end a poll.
  - A writer's own release, to the next writer or to the readers behind it.
- **A reader that is one branch of a join, a select or a set of futures inside its task.** In a join or a select the
  other branches get one poll before the task's poll ends. In a set (`FuturesUnordered`, and what is built on it:
  `FuturesOrdered`, `buffer_unordered`, `join_all` of more than 30) the reader itself can go on before the writer:
  the set polls a member that woke itself again in the same poll, and ends its poll only at the second such wake or
  when it has polled as many times as it has members (futures-util 0.3.32, stream/futures_unordered/mod.rs:530-550).
  With three or more members of which the others are not ready, a reader that gave way once is polled again and goes
  on into its work. The write path has none: coordinator.rs has no such combinator around a state read, and
  child_writes.rs sends through a `JoinSet`, which is tasks. Wendelon's product code has no such set at all (by its
  names). Toron has three (daemon.rs:547, distributed/scheduler.rs:488 and :490); what they hold reaches the state
  through Wendelon's client, and the server reads it in a task of its own.
- **A reader whose poll has used the whole of tokio's budget for one poll (128).** tokio then does not run the slot's
  task next but puts it in the worker's queue. The writer is still ahead of the reader there, and another worker can
  take it.

### Not decided here
- **Row work on the runtime's workers** (DC-371). The row work still holds its worker, and the other tasks of that
  worker's queue wait for it. The state's writer is no longer one of them. The longest single pieces at 4,096 rows are
  the request's digest and the claim's rows, 14 ms each (Claude, the same record).
- **The other locks of the node.**

## Rationale
- **At the lock, because the property is the lock's.** "The state's next writer is not held back by the reader that
  released it" does not depend on what the reader does next. One function at the lock covers the five lines of the
  census and the readers outside the write path, and it needs no census of row work to stay complete.
- **The reader gives way, because that is the only form with no wake-up of a thread.** The writer is already where the
  worker looks first. Any form that runs the writer elsewhere has to wake another thread, and under CPU load that is
  where the time goes. Measured (bigfoot, tokio 1.52.3, release, 300 rounds an arm; Claude's harness with this form
  added and with burner threads outside the runtime; `lockforms/` in this ADR's record). Microseconds from the
  reader's release until the writer runs, p50 / p99:

  | | before | relay | this form |
  |---|---|---|---|
  | 8 workers idle, the reader ends its poll at once | 0.3 / 0.7 | 4.5 / 6.7 | 0.7 / 1.0 |
  | 8 workers idle, the reader works on 5 ms | 5001 / 5003 | 85 / 197 | 0.2 / 1.0 |
  | 8 workers busy, the reader ends its poll at once | 1.1 / 2.5 | 188 / 204 | 0.9 / 2.4 |
  | 8 workers busy, the reader works on 5 ms | 5002 / 5003 | 113 / 293 | 1.0 / 2.0 |
  | 1 worker busy, the reader works on 5 ms | 5001 / 5003 | 5008 / 5206 | 0.5 / 1.3 |
  | 8 burners on 8 CPUs, 8 workers idle, at once | 0.2 / 1.0 | 996 / 1999 | 0.2 / 1.2 |
  | 8 burners on 8 CPUs, 8 workers idle, 5 ms | 5001 / 6981 | 793 / 3995 | 0.2 / 1.7 |
  | 8 burners on 8 CPUs, 8 workers busy, 5 ms | 5002 / 8797 | 192 / 1199 | 1.3 / 2.5 |

  ("busy" is six pairs of tasks a worker, 50 us a poll. The harness's reader holds its guard across a wait, which is
  how a writer on the same single worker can come to wait at all; the product's `read_state` does not.)
- **It is the form that helps on one worker,** and the first machines are small.
- **It has the fewest parts.** No thread, no case for the runtime's kind, no second path.
- **The one that pays is the one whose next work would have held everybody.** Only the reader whose release handed
  the guard over gives way, and only then.

## Consequences (the negatives)
- **The reader that handed the guard over goes on later.** With idle queues, 1 to 3 us. With busy queues it waits one
  pass of its worker's queue: p50 1.0 to 1.6 ms and p99 1.8 ms in the measurement above, p50 2 to 3 ms and p99 5 to
  7.4 ms with the burners. How often a read hands the guard to an apply in the product: on three daemons, one client
  and one lane of one-row writes, about one wait at the leader for nine writes, 5 us a handover, the longest 13 us;
  with 16-row writes after them one handover of 774 us at the leader, not explained (Claude, record
  `claude-adr0178-0179-daemons`, one run). The counters count a wait behind any holder, not only behind a read.
- **A read can now be dropped after its closure ran.** Before, a read that had its guard ran its closure and returned
  in the same poll. Now a caller's timeout or select can drop it between the two, when its release woke a writer. A
  closure whose effect is not its answer must bear that. Census of the 110 production calls of `read_state` (each
  closure's text, and the function it calls where it passes more than the state): one has such an effect.
  `tenant_policy.rs:139` fills the tenant policy cache with the entry it returns; a dropped read leaves an entry the
  next call would have made. Three DC-347 probes (certification.rs:547, :2041, :2059) and this ADR's two hooks are
  test-only. The census reads text: an effect two calls deep in a function that takes only the state would be missed.
  The rule is written on `read` and on `read_state`.
- **A read's answer is now held across a wait,** so it must be `Send` where the caller's task must be. All present
  callers are.
- **The claim rests on two behaviours of tokio 1.52.3:** a task woken from a worker is that worker's next task, and a
  task that woke itself during its poll goes to the back of the queue. The controls hold both on several workers, on
  one worker and on a current-thread runtime.
- **A reader or writer added later that takes the lock directly brings the wait back.** The architecture check counts
  the two reads and the four writers through the functions, no direct read, and the named exceptions.
- **The test seam grows**: a hook at the end of the two facts reads ADR 0149 split (claim construction, child
  admission), and one question to the state machine (does a writer wait). All are `cfg(test)`.

## Algebra
- **Boron:** no generator is added and none changes. Taking or releasing the guard reads no cell and writes none. The
  writers' footprints and cuts are theirs as before: an apply still writes the applied state at its log index, under
  the same guard, in the same order. A read still sees one applied state.
- **Identity:** nothing that is stored or sent changes.
- **Order:** the lock's queue is first-in first-out as before. What changes is which task a worker runs next after a
  release: the writer that was handed the guard, before the reader that released it.
- **Liveness:** a writer that was handed the guard by a read's release runs when that read's poll ends, and the read
  ends it at once. It no longer depends on what the reader does after the read.

## Validation (RED first)
The RED is this implementation with one change: after a release that woke a writer, the read (and the holder that
asks) goes on in the same poll, which is the parent's behaviour, with the tests and their seams.
1. **RED, the rule by hand** (consensus/state_guard/tests.rs, no runtime):
   `a_read_whose_release_wakes_a_writer_ends_its_poll_once`. A writer queues while the read holds the guard; the read's
   first poll ends woken and without an answer; the writer takes the guard; the read's second poll answers.
2. **RED, on several workers:** `a_writer_queued_behind_a_read_runs_before_the_reader_goes_on`. The reader keeps its
   worker after the read; the writer must have run and a read must be answered.
3. **RED, on one worker and on one thread:** `with_one_worker_the_writer_has_run_when_the_reader_goes_on` and
   `on_one_thread_...`. The reader holds a guard across a wait, releases it as a read does, and looks whether the
   writer has run. An order, not a time.
4. **RED, on the write path** (node/parent_decisions_cluster_tests/row_work_lock/tests.rs), Claude's probe as two
   tests with a real apply: `a_renewal_queued_behind_a_claims_facts_applies_while_it_hashes_its_rows` and
   `..._a_childs_facts_...`. One write of 4,096 rows is held at its row work (ADR 0149's fixture and pause). A
   same-generation lease renewal is proposed inside the write's read of the facts, and that read ends only when an
   apply waits in the guard's queue. The renewal's apply must answer and a read of the state must be answered before
   the row work is released; the write then commits. Events, never time: the windows only bound how long a failing
   run waits.
   The apply that waits is the renewal's unless another entry's apply reached the guard first: a store proposes
   entries of its own. The renewal's pass reads the state before it proposes, so it then waits behind that apply and
   applies after it, still while the row work is held. The two tests say which of the two it was, and two more,
   `a_renewal_behind_another_apply_at_a_claims_facts_applies_while_it_hashes_its_rows` and `..._a_childs_facts_...`,
   make the other entry come first: a floor that is refused, which changes nothing. In 120 loaded starts it came
   first by itself twice, both at the claim's facts.
5. **Also at the lock:** a holder that asks after a release by scope ends its poll once for a writer it woke (RED
   too); a read whose release woke nobody returns in the same poll, and a mark another release left on the thread is
   not its own; a writer that finds the guard free did not wait; a writer dropped while it waits leaves the queue.
6. **ADR 0149's four tests are unchanged** and pass.
7. **Source:** `snapshot_lease_writers_do_not_await_local_publication_locks` (tests/architecture_test.rs) counts the
   writers and the reads through the functions, no direct read, the named exceptions, and the three holders of the
   tier lease that ask after their release.
8. **The metrics** render their count, sum and longest (metrics/registry.rs).
9. **Mutations:** the reader goes on; the mark is not cleared; the writer does not mark; the reader ends its poll
   unwoken; each writer and each read takes the lock directly; the wait is not counted; the metrics; the hooks; each
   of the three holders does not ask. Each is caught by a named test or is named as a gap.
10. **Gate:** format, both architecture binaries, the whole library once, Clippy with the base's rows, and the
    controls with ADR 0149's four, 5 starts beside a CPU load.

## Open questions
- **How often a read hands the guard to an apply in the product, and what the reader's pass costs there.** The
  metrics say the first; Claude's daemon harness reads them.
