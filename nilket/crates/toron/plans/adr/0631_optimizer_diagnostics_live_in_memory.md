# ADR 0631 - Toron keeps optimizer diagnostics in memory

**Proposed** on 07086ac0, 2026-12-16. The operator chose per-server counts for the
ParentDecisions cutover. This supersedes the daemon durability and counter-adapter
commitments of Toron ADRs 0207, 0216, 0222 and 0229. Their historical text stands.

## Why

Toron's optimizer records verdicts, decisions and probe-linearity observations.
The daemon uses Manual join-order margins. Persisting those diagnostics currently
requires Wendelon counters that ParentDecisions refuses. The operator accepts that
each Toron sees only its own counts and starts from zero after restart. Queries
continue to use the configured manual policy. This choice applies on both store
kinds, without a fallback, configuration switch or stored-count migration.

## Decisions

1. Construct one local-only evidence handle per daemon and share it between planning
   and observability. Remove the daemon's Wendelon evidence binding, initial refresh,
   periodic flush/refresh and their timeouts. No replacement worker or shutdown write.
   On integration with Wendelon 0159 D10, retire only the refresh task and its
   cancellation test. Preserve admission stop, task collection after panic, bounded
   drain and shared deadline coverage for surviving tasks.
2. For local evidence use fixed-domain lifetime counters and at most two minute
   buckets per key. Under the state mutex, on recording and on window snapshots,
   sample whole minutes elapsed since handle creation with Instant. A delayed
   writer counts at lock time. Wall-clock corrections in either direction have no
   effect. On advance discard buckets older than the preceding minute, including
   after long idle periods. Minute zero has no predecessor and counts once.
   Never prune lifetime totals. No background timer is needed when idle.
3. Report mode local_only and state ok together. Local increments have no outgoing
   writes, so pending_deltas is zero. Preserve SQL and Rune mode reporting and expose
   a mode gauge beside the existing durable-enabled gauge. Memo admission requires durable, healthy evidence
   before reporting Admissible. Preserve cold, stale and blocked-shape explanations.
   This diagnostic does not select a plan.
4. Pin the daemon to Manual and guard its actual planner construction. Enabling
   ApplyAdvisory there requires a new reviewed durable store and its recovery
   contract first. Keep Rust embedders' explicit advisory opt-in.
5. Remove the public DurableEvidenceBinding, OptimizerRuntimeEvidence::with_wendelon
   forwarding constructor and built-in Wendelon adapter.
   This is a Rust API break. Callers should use OptimizerRuntimeEvidence::local_only
   or supply their own EvidenceStore through EvidenceStoreBinding and with_store.
   Keep the generic interface, key formats, flush, refresh, pending/in-flight and
   error semantics for those stores. The two-bucket memory policy applies to local
   diagnostics only. Expiry must never discard an embedder's outstanding writes.
   Shared stores retain Unix-minute keys. An embedder's window_durable_cache can
   still grow with acknowledged windows. Changing that cache and its behavior
   across wall-clock rollback is deferred and outside the local memory bound.
   Existing database counts are neither imported nor erased. The Wendelon counter
   protocol remains until Today retirement. Tenant visibility is a separate review.

## Verification

- Exercise all three lanes across many minutes, idle jumps, immunity to wall-clock
  rollback, delayed recording
  and epoch zero. Check actual map bounds, recent and lifetime counts, zero local
  backlog, isolation across handles and reset on a new daemon handle.
- Check SQL, Rune and metrics for local scope. Exercise the admission gate with a
  candidate-ready shape and guard the daemon against an advisory configuration.
- Retain generic store tests including failed flushes and stale refreshes. Replace
  obsolete adapter-only and daemon refresh assertions with local contract checks.
  Update source inventories, facade and architecture checks to reject reintroduction
  of the adapter or its worker. Keep Wendelon's protocol tests.
- Run affected Toron and toron-core suites, architecture, formatting and history
  checks. Qualify the integrated revision after 0159 with separate run, acceptance
  and publication votes. This ADR alone does not change the default store.
