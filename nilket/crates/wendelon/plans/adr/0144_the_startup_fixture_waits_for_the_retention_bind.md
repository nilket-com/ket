# ADR 0144: the startup fixture waits for the retention bind

The first ADR 0143 Product CI run on `ca0475a2bad8` failed in `node::tests::the_parent_decisions_mode_serves_only_its_surfaces_and_binds_its_store`. The sealed receipt `6e0d2266069c` records the sole failure, `unexpected readiness Some("RetentionUnbound")`, at `node.rs:5816`. DC-294 records the same failure on unmodified main. This plan is based on released main `228aa390d917` and the agreed DC-294 desk `222ce636761f` with addendum `52a5012f922e`.

## Readiness during bootstrap

ADR 0121 D1 requires an applied retention binding before a ParentDecisions node can serve. The readiness view gives local degradation and `CertifiedBaseUnvalidated` precedence over `RetentionUnbound`. A maintenance pass can reach certified-base validation after its Retention step finishes without applying a binding. The node can then report `RetentionUnbound` until a leader commits the bind. At this base, `Step::Generation` precedes the explicit `Step::ValidateBase` call to `validate_certified_base`. The CI receipt establishes the reported reason and leaves the exact pass interleaving unknown.

The fixture accepts `RetentionUnbound` alongside `CertifiedBaseUnvalidated`, `DecisionSignerUnbound`, `IncarnationNotCurrent` and `PrimaryRangeNotLeased`. The regular fixture still polls the real readiness view every 100 ms within its existing 30-second deadline. Any other degraded reason is still fatal. Ready still leads to the existing CDC, dispatch, authority and reopen checks. All production readiness, retention binding, command admission and maintenance ordering stay as they are.

The census searched the Wendelon source and tests for `degraded_reason.as_deref()`, `unexpected readiness`, `CertifiedBaseUnvalidated`, `DecisionSignerUnbound` and `PrimaryRangeNotLeased`. The fixture in `node.rs` is the only ParentDecisions startup waiter with an allow-list. The other matches report readiness or assert specific snapshots and keep their existing expectations.

## Deterministic fixture

Add the cfg(test) `hold_retention_at_start_for_test` bootstrap setting, defaulting to false wherever the config is constructed, following the existing settlement hold. Set a per-node test flag before the maintenance task starts. An armed flag skips only the call to `ensure_retention_once` at `Step::Retention`. The task continues through generation work and base validation. The fixture owns clearing the flag. The skip takes no lock and leaves no parked task or pending responder for cancellation to strand. Each control uses a fresh single-node store and arms the flag before bootstrap.

The regular fixture and the controls share the same readiness wait and the same successful surface and reopen assertions. Preserve the regular test ID and its unheld startup. Keep test helpers and added cases in a `tests.rs` module. Use an observation from the actual readiness wait to witness a degraded `RetentionUnbound` snapshot before allowing the positive control to release the skip. Expected failure paths shut the node down before surfacing the original diagnostic. The hold is scoped to the control's node and is released on cleanup.

- **RED.** On `228aa390d917` plus the test seam, the held fixture must log the degraded `RetentionUnbound` observation and fail through the original readiness classifier with `unexpected readiness Some("RetentionUnbound")`. A setup timeout, another reason, or missing premise fails attribution.
- **GREEN.** The same held fixture accepts that exact degraded observation, releases the skip, reaches Ready through the same wait and completes the existing assertions. A Ready result before the observation or release fails the control.
- **Deadline.** First establish the real degraded premise under the normal setup budget. With the skip still armed, run the same wait with a shortened deadline. The credited outcome is `never ready` with `RetentionUnbound` still visible. This control owns its shorter budget. The regular fixture keeps 30 seconds.

## Evidence and landing

Commit the plan first for review. On acceptance, prepare a RED test commit and a GREEN implementation pin on this base. Qualify with fmt, the existing Clippy oracle, the complete architecture lanes and the exact RED/GREEN controls, then at least five focused loaded rounds on slim of the original fixture and the added controls. Retain the first outcome of each lane.

Keep ADR 0143's sealed RED Product CI result. After ADR 0144 qualifies, prepare the combined 0143 and 0144 stack for Product CI. The combined run, publication and the single loaded S1f gate on main each require a separate vote. The subsequent five-green requirement for the held fold still applies.
