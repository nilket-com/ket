# ADR 630 - Toron drains on SIGTERM

**Status:** PROPOSED against main 243f7f59. A CLI repair with no change to what a drain does.

## Context
- ADR 045 says drain begins "when the daemon receives `SIGTERM` (or `ToronDaemon::shutdown()` is called)"
  (0045_toron_daemon_observability_listeners.md:325). The CLI does not do that: `run_start_async` waits only on
  `tokio::signal::ctrl_c()` (src/daemon.rs:603). SIGTERM, the default stop signal of systemd and Kubernetes, therefore
  ends the process by the default action: readiness never reports `draining`, listeners and connections are not drained,
  telemetry is not flushed, and the exit is the signal's, not Toron's.
- `nilket local` stops Toron with SIGINT for that reason; its comment records the intent to switch to SIGTERM once Toron
  handles it (nilket/crates/nilket/src/local.rs:50-54).
- Wendelon already drains on SIGINT or SIGTERM (nilket/crates/wendelon/src/cli.rs:961-984).
- The three-daemon database audit found this as its defect 3: a service manager's stop or restart of a Toron node skips
  the drain.

## Decision
1. **D1 (src/daemon.rs):** after `ToronDaemon::start` succeeds and before the first readiness line, `run_start_async`
   installs the stop signals; after the readiness lines it waits for the first of them, then drains exactly as now
   (`toron: draining`, `shutdown()`, `toron: shutdown complete` or `toron: shutdown failed: …`, the same exit codes).
   - On unix both SIGINT and SIGTERM are registered at install (tokio's unix signal streams), so a signal that arrives
     at any time after `READY` drains; registering after the readiness lines would leave a window where SIGTERM still
     kills.
   - If SIGTERM cannot be registered, Toron prints `toron: SIGTERM handler unavailable (<error>); draining on SIGINT
     only` and keeps SIGINT, as Wendelon does. If SIGINT cannot be registered as a stream, it falls back to
     `tokio::signal::ctrl_c()`, today's behavior. Off unix, `ctrl_c()` as today.
   - The streams stay registered until the drain ends, so a second signal during the drain is absorbed by them.
     `shutdown()` is unchanged: it awaits the listener tasks, waits on
     the connections for at most `drain_timeout`, then flushes telemetry within its own `export_timeout`
     (src/daemon.rs:517-559). A supervisor escalates with SIGKILL as it does today.
2. **D2 (nilket local):** `GRACEFUL_STOP_SIGNAL` becomes SIGTERM and its comment says both roles drain on SIGINT or
   SIGTERM. Wendelon's doc comment on `wait_for_stop_signal` (cli.rs:961), which names SIGINT as what `nilket local`
   sends, says SIGTERM; a comment only. The tests that send SIGINT explicitly keep doing so, which keeps SIGINT covered.
3. **D3 (tests, nilket/crates/nilket/tests/cli_integration.rs):** `toron_daemon_drains_on_sigterm` and
   `toron_daemon_drains_on_sigint` each start `nilket toron start` with the existing minimal config
   (`drain_timeout_seconds = 1`). Each waits at most 60 s for `READY` (read on a thread that hands the reader back,
   so stdout stays open until the child exits), sends its signal at once, and waits at most 20 s. It then requires
   exit status 0 and, in order on stderr, `toron: draining` then `toron: shutdown complete`. A guard kills and reaps
   the child if the test fails before it has exited.

## Verification
- **No build:** the change set is this record, src/daemon.rs, local.rs, Wendelon's cli.rs (comment) and
  cli_integration.rs. At main 243f7f59 a whole-tree scan finds the three drain lines only in src/daemon.rs and in two
  historical impl records (0042 and 0534), which stay as written. The change adds two of them only in
  cli_integration.rs (D3's assertions) and in this record.
- **Build (bigfoot, one sealed packet):**
  - fmt; Clippy at main and final compared exactly; the nilket lane, whose passed list is main's plus the two new tests;
  - each new test selected alone reports exactly 1 passed;
  - control: on main's source with only the two tests added, the SIGTERM test fails because the process ends by
    signal 15 and the SIGINT test passes;
  - D2: cli_integration's 11 local-profile tests drive the supervisor's stop. They are `#[ignore]` (Linux io_uring and
    the fixed local-profile ports), so the lane skips them: the packet runs them with `--ignored --test-threads 1` and
    requires 11 passed. parent_decisions_profile_test's two ignored tests need prebuilt binaries named by environment
    and are not part of this gate.

## Probe results (bigfoot, unsealed, rustc 1.98.1, at the impl)
- The two new tests: 2 passed. Control on main's source with only the impl's cli_integration.rs: the SIGTERM test
  FAILED, "toron exit after SIGTERM: signal: 15 (SIGTERM)"; the SIGINT test passed.
- cli_integration 26 passed, 11 ignored; with `--ignored --test-threads 1`, the 11 local-profile tests passed (261 s).
  No `nilket` process outlived the runs.
- nilket lib 32 passed; toron architecture_test 2170 passed; wendelon architecture_test 214 passed.
- Clippy with `--keep-going` (toron, nilket, wendelon; lib and tests): 784 diagnostics at the impl and on main's source,
  identical with positions removed. Both fail the same way in wendelon's unchanged quic_transport and lib-test targets.

## Out of scope
SIGHUP or reload, escalation on a second signal, what `shutdown()` drains and its timeouts, and Wendelon's handling.
