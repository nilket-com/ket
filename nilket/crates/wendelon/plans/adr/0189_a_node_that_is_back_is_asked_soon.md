# ADR 0189 - A node that is back is asked soon

## Status
Built on main a50d25c1 with ADRs 0186 to 0188 and landed with them on 2026-12-30 as 1a2945d8 (plan 8d0422e6, tests
29e32ef9). It closes DC-397. Changes decision 5 of ADR 0185, and takes back note 9 of its "As built".

## Context
A client keeps the nodes that gave it no stream or no answer (`SilentNodes`, client/write_route.rs). A write passes
over them, redirects included, while another replica is left. One task, `ask_the_silent`, asks them all for STATUS
every `STATUS_AGAIN`, 5 s, and a node that answers leaves the list. ADR 0185 called the list "a preference and the
answers are the same". That is wrong for a row whose range the passed-over node holds: the others only name it.

**Seen.** A rehearsal of the landing of ADRs 0186 to 0188 stopped in `each_node_stops_clean_while_rows_are_written`: no
INSERT was under way when node 3 was asked to stop. In 19 of the 22 rounds of ADR 0185's own landing packets 16 to 340
INSERTs had failed; before it at most 17 a round.

**Shown** (`dc22-ordered-evidence/claude-stopping-writes`). The test stops and starts three nodes one after the other.
A half second between a node's "ready" and the next stop fails with 3 or more failed INSERTs; an interval fails with
two such.
- Before ADR 0185: 0 of 16 intervals. Main, in four batches: 7 of 16, 13 of 32, 6 of 24, 11 of 24. In one round of the
  last one main itself had no INSERT under way at a stop, so the test that stopped the rehearsal fails on main too.
- Main with the list asked every 100 ms and nothing else changed, beside the third of those batches: 0 of 24 (p =
  0.022). With one failing half second as the measure it is 4 of 24: 3 to 6 INSERTs each, all in the half second in
  which node 1 came back. In one more round of these twelve 29 INSERTs failed while node 3 was away (3.7 s). That is
  DC-391 and not this.
- With 40 s between the stops the failing ends by itself, 4 to 6 s after the stop.
- A failed INSERT takes some 5 ms: three attempts, WRITE_ATTEMPTS_EXHAUSTED, INDETERMINATE. Why it is INDETERMINATE and
  not "not committed" is not known: one of the three was answered so, and no log says by which node.
- No round lost or doubled an acknowledged row.

DC-391's code does not end such a write; it waits for the list. In 5 of 48 intervals with it no INSERT was acknowledged
for 2 to 3.5 s. In 24 with the list asked every 100 ms there was none. These numbers alone do not show the difference.

**With the draft of this unit** (12 rounds each, beside the fourth batch): 0 of 24 intervals, the landing head without
it 9 of 24 (p = 0.002). 229 INSERTs failed in all, 180 of them before the node was ready, which is DC-391's case; 20 in
the first second after that and 29 later. On main it was 595, 374 and 1,093. Every round passed, the check for lost and
doubled rows included. With one failing half second as the measure it is 5 of 24, all after node 1 came back: 3 or 4
INSERTs in the half second from 0.24 s after it was ready (three rounds), and 13 and 16 in the one from 1.24 s (two
rounds). What these last two were is not known; in one of them an INSERT was refused at the same moment because the
lineage was closed.

Two more faults of the one task: a node that falls silent while the task sleeps for another one waits for that sleep,
and the round ends only with its slowest node, which can take 1 s for the dial and 1 s for the STATUS.

## Decision
1. **Each node on the list is asked in its own time.** Its task starts when it is put on the list and ends when it
   leaves, by an answer, with the membership, or with the client.
2. **The pause before each ask is a quarter of the time that the node has been on the list, at least 100 ms and at most
   1 s.** A node that was away for t and fails its asks at once is seen within t/4, but not sooner than 100 ms and not
   later than 1 s. One that takes a dial or a STATUS without an answer costs each ask up to 1 s or 2 s more, and is
   seen that much later.
3. **All else of ADR 0185 stays:** what puts a node on the list, what takes it off, that a write passes over it, that
   an ask goes through the shared probe on a new connection, and `STATUS_AGAIN` for a node that is slow and answers.

## Algebra
- **State:** the same set of nodes, in one client process, with one task for each member instead of one for all. The
  set has the same laws: putting a node on it twice is putting it once, and it changes which node is asked, never what
  is decided.
- **Bound:** as many tasks as silent members. A task holds no lock while it waits. A node that stays silent gets at
  most 14 asks in its first 4 s and 60 a minute after that, from each client; one that takes the connection and says
  nothing 30 a minute. Before, it was 12 a minute.

## What this does not do
- A write to a node that is really away still ends after three attempts. That is DC-391.
- A redirect to a node on the list is still not followed. Asking the node at once when another one names it was
  considered: it would have the write wait for a dial of up to 1 s, or need a second kind of ask beside the task. With
  decision 2 the longest wait after a short absence is a few hundred ms, so it is not worth it.
- A fixed 100 ms was considered: 600 asks a minute at a node that is gone for hours, from every client.
- Doubling the pause was considered: a node that is back after 0.76 s, which is this test's usual restart, would be
  seen at 1.5 s.

## Verification
RED on 58001196, on scripted nodes with a paused clock (client/read_route/tests/silent_write/back_soon.rs). T1 to T5
fail there, T1 with the status that the live INSERTs ended with. The tests call `found_silent`, which becomes visible
to the client's modules.
- T1 a node back after 1 s, which the others name as the holder, gets the next write, and it commits at once.
- T2 a node that fails its asks at once is seen within decision 2's bound, after 50 ms, 0.76, 2 and 30 s of absence.
- T3 a node whose dial hangs is off the list 2.05 s after it is back, after 0 to 100 s of absence.
- T4 a node that takes each STATUS and says nothing is asked at 100 ms and then by decision 2, and between 25 and 33
  times in a minute.
- T5 a node found silent while another one has been silent for 20 s and more is asked 100 ms later.
- T6, a guard, green before and after: a node that is off the list is not asked, and the other one still is.
- ADR 0185's tests stay green, unchanged (all 123 tests of the client pass with the draft). Mutations, each caught by a
  named test: the pause fixed at 5 s; no lower bound; no upper bound; one task for all nodes; a task that goes on after
  its node has left. Live: the runs of the Context are of the draft. If the code of the SOURCE differs from it in more
  than names and comments, the 12 rounds are run again, with the same bar: no failing interval of two half seconds. The
  landing's own lane then runs the test ten times.

**The landing's receipt.** judge.py prints the failed INSERTs of every stopping round beside the prior landing's, and
the RESULT names both. That number had shown this defect at ADR 0185's landing, and nobody looked.

## As built (differences from the voted text)
The voted text is above, draft 1, its lines wrapped anew, its Status brought up to date and one sentence added to the
Context: the short tail with this unit. The decisions are built as voted, in `client/write_route.rs` only. `Silent`
keeps each node with the handle of its task, `ask_the_silent` serves one node, and `SOONEST_ASK` and `LATEST_ASK` are
the two bounds. After the SOURCE vote the comment on `SilentNodes` was corrected, which still said that the allowed
answers are the same with any content of the list.

**Shown before the SOURCE vote** (bigfoot, debug): T1 to T5 fail on 58001196 and T6 passes; with the code all 123 tests
of the client pass, and the write route's 32 in 20 of 20 rounds. The five mutations were each caught by a test that the
Verification names. The live figures are in the Context.

**Known and left:** a task whose ask was just answered can take its node off the list after another exchange has put it
there anew. The node did answer a moment before, and the next write finds out.

**Not shown:** a machine that drops packets, on a live cluster. The INSERTs that fail while a node is away stay until
DC-391.

**In the landing's counted lane** (bigfoot, ten rounds of the stopping tests) 2 to 13 INSERTs failed in a round, 85 in
all; in the ten rounds of the landing before it 5 to 343, 1,353 in all. That test prints no timeline, so it does not
show whether the bursts 1.24 s after a node is back came again.
