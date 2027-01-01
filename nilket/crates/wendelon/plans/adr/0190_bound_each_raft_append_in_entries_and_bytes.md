# ADR 0190 - Bound each Raft append in entries and bytes

## Status

Built for DC-399 and DC-401 on 900f14b9 and landed (hashes and date: see the landing's table). The plan
below is the text that was voted (draft 3, Codex), unchanged; Amendment 1 and "As built" follow it and say
where the code differs and what is still owed. **DC-399 stays open:** the bounds are in, and they do not keep
an append under the sender's call time-out. DC-401 is a condition of the switch to ParentDecisions; two of
its tests are owed before that switch.

## Context

A new leader can win the election and then be unable to commit even its first blank entry. It has to find a
matching log position on a majority. Even a follower missing just the blank may be asked to read hundreds of
entries it already holds.

OpenRaft 0.9.24 starts a peer with no known match and the candidate's last index plus one as the search end.
With no purge, the first start is eight times the integer quotient of that end by sixteen. The leader appends
its blank and sends from that start up to the tail, at most 300 entries. See `proposer/leader.rs`,
`engine/engine_impl.rs::establish_leader` and `progress/entry/mod.rs::next_send`.

Two failures follow.

* **Too many bytes.** Wendelon encodes one request in HRFT meta, with the route in ParentDecisions.
  `consensus/raft_network.rs::send_request` writes the frame without splitting it. In `network/core.rs`,
  `read_frame_header` rejects meta over 5 MiB before reading its body. The receiver never reaches Raft.
  A stream error becomes Unreachable and backs off. An outer timeout starts no backoff. Neither shrinks the
  request. With the same match, search end and retained log, every retry includes the same prefix. New entries
  can only extend it to the count limit. No amount of spare CPU or disk bandwidth can deliver that prefix.
* **Too much time.** After reading the log the leader allows one heartbeat interval for the entire RPC,
  normally 50 ms. It needs the answer. The server may have accepted the request before its caller leaves.
  The follower skips matching IDs and only writes the new suffix, but each attempt still pays to encode,
  transfer, decode and check the entries. The next call also discards the suspect connection. Even without
  a growing queue, every answer can be late.

In the failed `install_after_deposition` run on 90817714 (Wendelon as on 900f14b9), term 31 began at
18:33:14.617620 UTC. Node 42 won with index 256. Node 41 had 256 and node 43 had 241. The first request
therefore covered 128 through 257, 130 entries. The consecutive timeouts were 1 through 457 to 41 and
1 through 491 to 43. The first leg recovered around 18:33:39, the second around 18:33:41. The log does
not show the byte sizes or which stage ran late. Earlier fast vote refusals did no vote sync. This run
motivates the timing test. It does not establish that any frame exceeded 5 MiB.

### A range that cannot pass

64 KiB is an admission ceiling on the encoded claim or noop body. The ceiling alone
says little about achievable sizes or total entry length. A smaller example suffices. Delete 512 distinct rows, then
repeat that delete with fresh parent keys while all winners are still tombstones. Each signed `RecordNoop`
contains 512 identities of 32 bytes and 512 `AlreadyDeleted` outcomes. Each outcome takes at least five
bytes in postcard, one each for the variant, reservation and three HLC fields. Thus the rows and outcomes
alone take at least 18,944 bytes per entry and 5,683,200 bytes for 300, above 5,242,880. See
`consensus/decisions.rs` and `network/data_server/{reader,deletes}.rs`. Check actual admission and sizes
in RED. No need to fill claims with padding.

If all electable nodes have this same range at the first search position, each can win votes but neither
follower can accept that data RPC. Empty heartbeats cannot carry the blank. This is a loss of commit
progress while the range remains in the way. A later election at a different index, different retained
history or a different leader log can change the probe. A permanent stop across all possible histories
does not follow.

## Decision

1. Override `RaftLogReader::limited_get_log_entries(start, end)` for replication for both modes.
   Keep `try_get_log_entries` whole for recovery, apply, snapshots and other readers. Keep OpenRaft, its
   300-entry logical ranges, heartbeat, election times, WAL and wire formats unchanged.
2. Supply the longest consecutive prefix from `start` below `end` with at most **32 entries** and
   **256 KiB including a 128-byte allowance** for the envelope. These are constants. Thirty-two splits
   the observed 130 into five calls while preserving ordinary small batches. A quarter MiB is one twentieth
   of the section cap and allows nearly 8 KiB per entry at 32. It also limits large statements independently
   of count. These are starting choices to check against the release measurements.
3. Sum `postcard::experimental::serialized_size` of the actual OpenRaft entries, including their log IDs
   and payload tags. Reserve once per RPC. At maximum varint widths the optional route costs at most 15
   bytes, the vote 16, two present optional log IDs 52 together and the vector length at most 10. Postcard
   adds no tuple or struct framing. Even counting the separate 24-byte HRFT header gives 117 bytes. Test
   the allowance against the real encoders, including both optional IDs and maximum fields in both modes.
4. A valid nonempty range always yields at least its first entry. If the first alone exceeds the working
   budget, return it alone. Never skip it, split it, or use an empty response as a retry signal. This
   exception cannot make an entry that exceeds the receiver's hard cap deliverable. No claim here that
   every request type fits alone. Check the largest admitted forms before landing. Treat any legal singleton
   over the hard cap as a separate blocker requiring admission or protocol work.
5. Scan lazily under a consistent read of the existing entry map. Use checked arithmetic and clone only
   the chosen entries. Do not serialize the full requested range or await I/O under the guard. Empty
   `start == end` returns empty. A short contiguous tail gives the available prefix. A genuine hole,
   sizing failure or absent start on a live stream is a storage read error. **An obsolete stream is
   different.** Use the following rules before selecting the prefix.

### A read outstanding at step-down

`QuitLeader` drops leader data. It does not join the replication tasks. An old task can have a request
queued behind backoff, be about to take the map lock, or continue after its first prefix succeeded.
For example, let the committed end be 64 with an uncommitted tail to 256. A leader sends from 128.
A new leader can replace the uncommitted suffix starting at 65 with its blank. The old task now asks for
128 when the last index is 65. Even a successful send of a prefix to a minority can be followed by a read
past the new end. A search starting inside committed history can cross that end too. Equal indices do
not identify the same entries after replacement.

The old reader can return empty here on the baseline. OpenRaft unwraps the first and last entries for
a nonempty range in `replication/mod.rs::send_log_entries`. A panic aborts a release process. An error
reaches `Response::StorageError`, which ends the core even for an obsolete session. Waiting for a new
entry can deadlock `remove_all_replication`, which joins the old task. More reads per range expose this
window more often.

* **Identify the stream.** At `get_log_reader` copy the stored leader ID under the map guard. In
  0.9.24 an election saves the candidate vote before SendVote. Establishment can rebuild streams
  before saving its committed bit. At startup or an ordinary membership rebuild the committed vote
  is already present. Assert equality of the ID at creation with the RPC leader ID on these paths.
  Recovery uses the ordinary reader.
* **Keep the latest committed vote.** In the map retain one process-local copy of the most recent
  committed vote seen in `save_vote`, initialized from a committed vote on open if present. Publish it
  with the vote under the same guard. Never clear it on a later candidacy. No reader survives a restart.
  On every nonempty limited read check this value **first**. If its leader ID is greater than the
  creation ID, retire the stream locally, regardless of whether its range survived, disappeared or
  was refilled. Otherwise do the purge and live-range checks. No cut history is needed.
* **Why committed.** An explicit election on a sitting leader can leave it leading with its old vote
  while it also has a newer uncommitted self-vote. Followers within their lease may refuse that election.
  The vote handler keeps the old leader, and `Engine::leader_handler` still accepts writes under its
  committed vote. It takes such a write and sends it, but does not commit it while the candidacy
  lasts, so the write returns only when the candidacy has ended (seen in the test ring with every
  vote request lost: the entry reached both others under the old vote and stayed uncommitted).
  Killing both streams could strand those writes. A membership change in this window
  can even rebuild streams for the older leader under the newer self-vote. Thus the creation ID is an
  upper bound on the RPC leader ID for that same node. Winning the new election joins and rebuilds
  streams before the new blank. Losing to another leader requires a higher committed ID before a cut.
  Looking only at the current vote's committed bit would miss a cut followed by another candidacy.
* **End a superseded read locally.** Return one internal marker at the requested start. Carry the
  observed committed vote and the creation ID in it, copied under the map guard. No second lookup,
  waiting for the core or Raft API call. This is an in-process signal to the paired network adapter, never a log record. Use a distinct
  last `WendelonRequest` variant with a private constructor and `#[serde(skip)]` so postcard cannot encode
  or decode it. Keep every old discriminant. Reject it on proposal, WAL and apply paths. Never substitute
  a blank or a serializable sentinel.
* **Before routing, encoding, dialing or tracing the call as sent**, the client consumes that singleton
  only for a committed RPC from the same node as the creation ID, with RPC leader ID at most the
  creation ID and an observed committed ID strictly above both. Return
  `Ok(AppendEntriesResponse::HigherVote(observed))`. No remote vote is invented. The task reports the
  higher vote and exits. The core checks the sender vote before acting. Reject a mixed, malformed or
  mismatched marker locally with a diagnostic and no transmit or success. There is no storage-error
  return from the network interface. The reader must report a real live hole as a storage error itself.
* **Purging.** ParentDecisions can use Compacting too. Full refuses purge. A current leader defers purge
  across in-flight data (`ReplicationHandler::try_purge_log`). Once following, the engine can purge without
  that check. Installing a snapshot can remove both a conflicting suffix and the covered prefix. Use the
  higher-vote rule for these obsolete reads. Do not assume every purge changes the vote. A committed
  membership removing the leader can also end leadership without a higher vote. For a start proved
  purged by the published boundary without a higher committed ID, use a distinct non-encodable purged marker and return
  `RPCError::Network` locally, without claiming a higher vote. Obsolete progress is discarded, the task
  waits for its channel and a later rebuild can join it. A current session would reevaluate the purge
  boundary and snapshot path. Never use this exception for a hole above the purge boundary.

**Ordering to preserve.** For an append from an elected leader, `Engine::append_entries` updates the vote before
checking prev and finding the first conflict. A greater vote queues SaveVote before DeleteConflictLog.
On equal vote the prior save already precedes the cut. Snapshot acceptance likewise precedes conflict
truncation and purge. The engine pushes commands at the back, postpones at the front and the core awaits
each in order. The store sets its in-memory vote before the vote write, and a failed save stops the core
before the cut. Conflicting replication and snapshot installation require a committed leader vote. A
normal compaction purge has no such new-vote prerequisite. Recheck these assumptions
on OpenRaft upgrades.

## Progress and cost

OpenRaft reads the limited prefix, puts its actual last ID in the sending range and on success acknowledges
only that ID. `replication/mod.rs::finish_success_append` sends the remainder under the same request ID.
`progress/inflight::ack` keeps the suffix in flight. There is no second binary search inside that range.
Once the range ends the next search can jump forward over matching history. A timeout can restart search
from the progress already acknowledged. No change to conflict handling, quorum rules or durability.

For a known matching position with 10,000 missing entries, a fixed tail and no failures, the present cost
is 34 data round trips per follower. For small entries the new cost is **334**, since each of 33 full
300-entry ranges needs ten calls and the final 100 need four. A continuous ceiling division by 32 would
miss the short last call of each range. For entries of exactly 64 KiB, three fit and it takes 3,334 calls.
The bound is 10,000 successful calls if each goes alone. Add search, retries, any snapshot and final
commit notification separately. Followers progress in parallel.

For a new leader with peers already caught up, the cost to acknowledge the blank depends on history.
With no purge, conflict, retry or further proposal, the small-entry counts are as follows.

| Old last index | Entries in successive logical ranges | RPCs per peer | At 50 ms per RPC |
| ---: | --- | ---: | ---: |
| 256 | 130 | 5 | 250 ms |
| 1,023 | 300, 109 | 14 | 700 ms |
| 9,999 | 300, 300, 300, 300, 41 | 42 | 2,100 ms |
| 99,999 | seven times 300, then 101 | 74 | 3,700 ms |

The last column is arithmetic on nominal deadlines. It excludes local reads, scheduling, election and
leader persistence. Timeouts are cooperative. At index 256 the RPCs alone fit nominally under OpenRaft's
default 300 ms leader lease. There is **no general one-lease guarantee**. Accepted prefixes refresh the
follower's vote time and replies advance the leader's quorum clock before the blank commits. A data-ring
lease is different. Its default is 3 s and renewal needs a committed decision. At 9,999 the mean allowance
for 42 calls is under 71.5 ms before other costs, at 99,999 under 40.6 ms. Existing leases can have less
time left. Measure election to first commit and to renewal, including a long retained log.

DC-338 can get worse in total catch-up time. Smaller suffixes do less per call, but a follower that needs
new entries can pay many more WAL syncs (`raft_storage.rs::append` syncs touched handles per batch).
Matching replays pay no new log sync. One slow sync, a slow legal singleton, scheduler stalls and slow
connections can still exceed one heartbeat. A longer timeout alone cannot fix oversized frames. A network
size hint after encoding also pays for the large encode and cannot recover time already spent on it.

## Verification before implementation

1. **RED first, receiver limit.** Use three synchronized ParentDecisions voters with a retained log
   through index 1,023, identical membership, no competing proposals and no purge. Generate valid signed
   noops as above with new keys. Verify each body fits 64 KiB, each entry fits in a singleton request,
   each result is terminal Noop, and the encoded routed request for 512 through 811 actually exceeds
   `MAX_SECTION_BYTES`. Seed that consecutive run at those positions by committing one at a time under
   the old leader, or use the validated log in an isolated three-node fixture. Keep the original leader
   up during seeding. Verify every voter has applied the tail. Force another voter to win, then suppress
   competing elections. Verify the new term, blank at 1,024 and first start 512.

   Require a quorum to acknowledge the blank and commit a subsequent write. On the baseline witness the
   header rejection on both legs and the same oversized prefix on the next attempts before failing the
   progress assertion. Count attempts, with a watchdog only for a hung test. No delay injection or latency
   threshold. Check the actual receiver error so a generic timeout cannot pass as this RED. With the change,
   require every transmitted section to fit and both logs to agree through the write. As a control keep the
   log length and replace the heavy run with small entries. Check that the election and commit succeed.
2. **RED second, late answers.** Start three matching logs through 256 with small entries. Force a change
   as above. On both followers gate only data RPCs of 128 entries or more, after Raft has answered and
   before writing the response. Allow votes and empty RPCs. Keep each gated response until its caller
   times out. Record term, target, prev, last, count, bytes, follower result, WAL suffix and timeout.
   Require the new blank to commit while the gate is armed. On the baseline witness repeated prev 127,
   durable 257 once on each follower and no leader commit of 257. In a control release one leg, let the
   next call answer and observe commit. With the change expect 32, 32, 32, 32 and 2 on an undisturbed
   leg and exactly one new blank. Release all waits on teardown.
3. **Measure unmodified batching in release mode.** Run the isolated `dc399_append_sizes_and_matching_rtt`
   probe on 900f14b9. It writes 192 separate keyed rows through the three-node fixture, counts all log
   entries and encoded bytes by kind, checks that both followers have applied the sample and times real
   routed duplicate requests to each. It rotates 32, 130 and 300 entries, five warmups and 100 samples per
   size and target. Report meta bytes, log read and RPC p50, p95, p99, maximum and count at or above the
   heartbeat. Its five-second watchdog lets late answers be measured. Elapsed time alone cannot tell
   whether the cooperative production timeout would fire. This measures simulated streams, warm matching
   entries and no fault. It does not measure QUIC reconnect or fresh WAL cost. Keep the patch and output
   outside the landing. Bring the numbers back to the plan vote before fixing the constants in source.

### Outstanding-read control on main and candidate

Hold the two original replication reads at 128 before the store lookup. Depose the leader with a higher
committed vote and a conflicting suffix. Check the stored vote at truncation and the shortened tail.
Release the reads. Observe the reader results, the network outcome and task exit directly. Require no
panic, no stale frame, a responsive core and a later committed append. Keep this control isolated on main
because a replication panic can escape a normal test verdict. Record any baseline failure separately
(DC-401). Repeat with a held continuation on the candidate and with refill at the same indices.

## Verification of the change

* Force an election on a leader, reject it under the lease and require old streams to keep working.
  Check a membership rebuild during candidacy and a subsequent win. Test a cut followed by another
  candidacy before the old read resumes. Check creation IDs against actual RPCs on startup and rebuild.
* Exercise partially surviving ranges, two truncations, committed membership removal, compaction under
  each decision mode, a deferred in-flight purge and snapshot installation. A same-session interior
  hole must still fail loudly. Prove the markers cannot be encoded by either wire path or the WAL, a
  malformed marker never transmits, and valid cancellation bypasses dial, route lookup and core waits.
  Confirm old serialized discriminants and round trips. Run the reader and client together, including
  immediate stream recreation, and show a new leader can rebuild and join the old tasks.

* Reader tests cover empty and one-entry ranges, holes, nonzero starts, 31/32/33 entries, bytes just under,
  at and over the budget, an over-budget first entry followed by a small one and the reverse. Force bytes
  to bind below 32. Include mixed payloads, blank and membership entries. Check each prefix against the
  actual routed and unrouted wire encodings. Concatenating successive prefixes recovers the exact original
  range, in order, once. The unrestricted reader still returns it in one call. Removing each bound alone
  must fail its own test.
* Trace a conflict followed by catch-up, a timeout after partial progress, a purge boundary and snapshot
  fallback. Verify the acknowledged ID never exceeds the last entry actually sent. Include both retention
  modes and ordinary small writes. Repeat both RED cases and the failed deposition test, separating later
  clock refusals from replication failure.
* Compare baseline and candidate on matched long logs and a follower missing 10,000 entries. Record calls,
  bytes, read and lock times, WAL syncs, time to first current-term commit, gap between renewals and time
  to reach the fixed tail. Repeat on real transport and the slow-disk control as well as tmpfs. Revisit
  the bounds if replay still stalls, normal renewals lose a lease, or catch-up fails to drain. No switch
  clearance follows from a synthetic gate alone.

## Steady writes on disk

The same cap governs ordinary replication with no failure. One follower has one data RPC in flight.
When the writer gets ahead, the number of new entries carried by each sync can limit the sustained rate.
Before accepting constants, compare the baseline and candidate on the same three voters, real transport
and real ext4 storage with sync enabled. Keep the release profile, CPU set, device, voter placement,
lease settings, table layout, row width, writer count and key sequence fixed. Use fresh stores, no
competing job and no injected failures.

* Run separate streams of one-row and 512-row keyed statements, 16 concurrent writers with disjoint
  keys, one outstanding statement per writer. Give each process 30 s of warmup then measure for 120 s.
  Run three pairs per size, alternating which build goes first. Count committed statements per second
  and rows per second, retries and failures. Record encoded bytes and entries per data RPC, new entries
  per follower sync, syncs per second on each follower, sync times and the fraction of calls hitting
  either limit. Record p50, p95, p99 and maximum time writers wait to acquire the log map's write guard
  on each build, separately from the WAL gate and time holding the guard. Row count alone does
  not establish encoded size.
* Every 100 ms record the leader's last index and each follower's matched index. Report lag in entries
  separately per peer, its p95 and maximum, and the time both take to match the fixed end index after
  writers stop. A missing match is an unknown sample, never zero. Keep the raw series and any election
  or lapse in renewal.
* For each size require median paired candidate/baseline committed statements per second at least 0.95.
  For each follower require median paired p95 lag increase at most the greater of 32 entries and 25% of
  the median baseline p95. Require every candidate run to drain within one default data-ring lease (3 s)
  and no new failed statements, elections or lost renewals. A baseline that cannot sustain the workload
  or an incomplete series leaves the comparison open. Report the failed run and diagnose before repeating.
  These are proposed regression limits set before measurement, not service guarantees.
* If fewer entries per sync cost too much, first compare larger constants, up to 128 entries and 1 MiB,
  under the same rules. Retain headroom under the receiver cap. Recheck the 50 ms tail on both legs,
  rerun both reproductions and adjust boundary cases to the proposed constants. A 128-entry cap would
  itself hit the 128-entry delay gate. Do not raise the gate to pass it. If the measurements conflict,
  reopen the choice of bounds before landing.

## Amendment 1 (DC-401): the receiver refuses a frame of a later leadership than its vote

A receiver refuses an AppendEntries whose previous log id, or any of whose entries, has a leader id above the
leader id of the frame's own vote, compared as the pair (term, node). It does so after admission and before
OpenRaft sees the frame, and before the leader's contact is counted.

* **It refuses nothing valid.** A leader sends under its vote only entries of its own leadership and of earlier
  ones, and names such an entry as the one before them.
* **Why beside the sender's rule.** The sender's rule (the superseded read ends locally) depends on the sender's
  code. This one holds against a sender on older code, during an upgrade, and against a second fault of the
  same kind.
* **The answer** is the stream's error (`InvalidData`), as for every other frame the server does not accept.
  Not `HigherVote`: the receiver may not have heard one, and the answer would make a sender give up its lead on
  a statement that is not true of this receiver. Not `Conflict`: it would send a stale task searching downward.
* **Cost at the sender.** OpenRaft takes the error as `Unreachable`: it sets a backoff, reports the error to its
  core and waits for its channel (replication/mod.rs:282-311). It does not repeat the frame. The client's
  session to that receiver is marked suspect and is discarded at that client's next call (ADR 0735), as after
  any call that ends without a valid answer.
* **Not included:** that the leader ids inside one frame never go down, and a like check of a snapshot's last
  log id. A snapshot holds applied state only and its installation leaves no older entry under it; read in
  part, not tested here.

**What DC-401 is.** The plan's outstanding-read control found it on main. An old replication task that reads
after its node was deposed and its log replaced reads the later leader's entries at its old indices and sends
them under its old vote. A receiver checks the vote and that it holds the entry before the frame, and then
takes the entries. So a receiver that still holds the old leader's entry at that place takes entries of a
leadership it has not heard of, from a sender that never had them as its own. Among three voters no such
receiver exists; a learner or one of five voters can be one. It stays when the next leader's first matching
probe starts above it.

## As built (differences from the voted text)

1. **No check at proposal.** The plan says "Reject it on proposal, WAL and apply paths". The marker's
   constructors are closed to everything outside `consensus`, so no proposal can hold one; that stands for the
   sentence. The WAL refuses a marker (which ends the core), apply answers it with an error, and the audit
   gives it no record.
2. **The rule for the frame's vote.** The plan says to assert that the creation id equals the RPC's leader id.
   Built as the plan's later sentence has it: the marker is taken only for a committed frame of the same node
   whose leader id is at most the creation id (a stream rebuilt during a candidacy sends under the older
   vote). Every other marker ends as a local network error and nothing is sent.
3. **One guard.** The comparison with the latest committed vote and the read of the entries happen under one
   read guard of the entry map. The plan asks for a consistent read; a test now forces it, with a hold inside
   the limited read that exists in test builds only and does nothing unless a test arms it.
4. **A missing start on a live stream ends the core, and with ADR 0195 the daemon.** On main OpenRaft's unwrap
   panicked there and the process aborted. Now the read gives a storage error, the core ends, and the daemon
   says `RaftCoreEnded` and exits with 87 (ADR 0195). A start that the purge boundary covers is not an error:
   it gives the purged marker and a local network error, as planned.
5. **`select` stops at a full run** before it looks at the next index, so a hole after 32 chosen entries is
   left to the next read, which finds it.
6. **The constants are 32 entries, 256 KiB and 128 bytes of allowance, and the plan's reason for the count
   did not hold.** The plan calls them "starting choices to check against the release measurements". The
   measurement (below) showed that the count does not keep an append under the 50 ms call time-out, and that
   a single entry does not either beside a flushing writer. By vote the bounds stay as a bound against large
   sections and frames, and say nothing of the time-out. **The count stays undecided.** It was to be decided
   again after the one-write unit (one append of the log is one write for each segment; voted, not landed).
   That unit's measurement missed one of its three rules, on the quiet disk
   (`claude-dc399-runs/append-ab/RESULT.md`), so it is left out of this landing and the count with it.
7. **Two test-only commits** beside the plan: the one-guard test (point 3) and a test that no bytes decode
   to the marker.

## Figures (each read from its file on 2026-12-30)

Runs by Claude on bigfoot; folders under `dc22-ordered-evidence`.

* **DC-401 on main** (`claude-dc399-runs/dc401`): the two learner tests fail, as written before the run.
* **Marker and guard, with a switch that takes each out** (`claude-dc399-runs/fix12/out.log`): with both in,
  the four stale-read tests pass; with the sender's comparison out the two learner tests still pass (the
  guard holds them) and the two sender tests fail; with the guard out all four pass; with both out all four
  fail. On that head `consensus::` has 639 passed and 2 failed: the plan's two RED tests of the bound, which
  the bounded read was still to cure.
* **With the bounded read** (`claude-dc399-runs/fix3/out.log`): `consensus::` 648 passed, 0 failed, 3 ignored.
* **The one-guard test** (`claude-dc399-runs/one-guard/out.log`), three rounds: it passes; with the guard
  dropped before the hold and taken again after it, the read gives the later leader's entries 128 to 140 and
  the test fails at its first assertion; with the comparison out it fails at its last.
* **The append's cost** (`claude-dc399-runs/append-cost/RESULT.md`; release, bigfoot alone, two rounds;
  milliseconds of the whole append, writes and flush):

  | entries in one append | condition | p50 | p99 | over 50 ms |
  |---|---|---|---|---|
  | 32 small | disk, quiet | 5.2 / 5.2 | 6.0 / 5.9 | 0 / 0 |
  | 32 small | disk, beside a flushing writer | 26.9 / 9.0 | 390.6 / 228.5 | 40.8 % / 2.4 % |
  | 32 small | short of CPU, disk | 42.0 / 41.8 | 138.0 / 134.9 | 17.1 % / 11.6 % |
  | 32 small | short of CPU, tmpfs | 0.5 / 0.7 | 140.0 / 158.0 | 22.7 % / 35.4 % |
  | 1 small | disk, beside a flushing writer | 6.2 / 2.1 | 61.1 / 41.9 | 9 % / 0 |
  | 1 small | short of CPU, tmpfs | 0.03 / 0.04 | 12.0 / 10.0 | 0 / 0 |
  | 300 small | short of CPU, tmpfs | 26.5 / 27.6 | 759.8 / 1421.0 | 27 % / 39 % |

  The time followed the number of writes, not the bytes. The price of the bound on the quiet disk: 300
  entries in ten appends took 51.8 ms at the median against 11.6 ms in one, 4.5 times, in both rounds.

## Owed

* **Before the switch to ParentDecisions,** through a ring: a rebuild of the streams during a candidacy, and a
  cut followed by another candidacy before the old read resumes.
* **For the bounded read:** a test of the purged start; the allowance against the real routed and unrouted
  encoders; each bound with its own mutation; mixed payloads.
* **Of "Verification of the change" and "Steady writes on disk":** none of the traces, the comparison with a
  follower missing 10,000 entries, or the steady-write lanes has been run. The plan's limits for them stand.
  The plan's measurement 3 was replaced by the append-cost probe above; its own probe was not run.
* **The count,** after the one-write unit has a measurement of the quiet disk that its rules accept.
