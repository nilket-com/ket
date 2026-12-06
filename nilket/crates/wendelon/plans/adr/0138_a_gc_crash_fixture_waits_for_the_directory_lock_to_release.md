# ADR 0138. A GC crash fixture waits for the directory lock to release

## Status

Accepted for test implementation. Based on released main e4134e78398f.

## Context

The loaded S1f baseline on released main recorded a typed
`DataDirectoryBusy` in the local GC crash child while it reopened its
dropped manager's directory. The same site failed in the folded gate.
A manager weak reference can stop upgrading before every directory
owner clone releases the sentinel lock. The lock correctly refuses a
second owner while any clone still holds it.

The six other weak-wait reopens in the storage fixture census use
owner-free open. The GC crash parent's immediate acquisition follows
a joined child process. Both paths retain their existing behavior.

## Decision

D1. The local GC crash child keeps its bounded wait for the manager
reference to expire. It then attempts to acquire the directory owner
through a second bounded wait and moves the acquired owner into the
existing raw reopen. Dropping the first manager remains an unclean
shutdown. The ten crash boundaries and their recovery assertions stay
in place.

D2. A test-local helper retries only `WouldBlock` with a typed
`DataDirectoryBusy` for this exact canonical directory. It derives the
canonical path only after the typed refusal. Other acquisition errors
return unchanged. It sleeps on wall time off the async executor and
checks its deadline before each retry. The 30-second bound governs
retry admission. An expired wait reports the last typed refusal and
elapsed time. The helper never writes a clean-shutdown record.

## Evidence and validation

- C1 holds a directory owner across the manager's drop and observes
  the released one-shot acquisition report a typed Busy.
- C2 releases the owner after the waiting acquisition observes its
  own first typed Busy. A one-shot helper fails on attempt one.
  The bounded helper obtains the owner after a retry and reopens.
- C3 holds the owner past the deadline and checks the timeout, the
  retained typed Busy and the elapsed lower bound.
- C4 checks missing-directory and sentinel-permission errors with
  exactly one acquisition attempt. C5 rejects wrong-path Busy.
- Seal the first C2 failure from a one-shot control, then verify the
  candidate with Rust 1.98.1 formatting, Clippy with keep-going,
  Wendelon architecture tests and five focused loaded starts with all
  six test IDs passing in each. The daemon's state is descriptive in
  this lane. Each execution is reviewed separately.

The helper and controls are test-only. A future owned reopen joins
this scope only if its ownership and release path are witnessed.
Evidence of a lock surviving a joined close warrants a separate
production investigation.
