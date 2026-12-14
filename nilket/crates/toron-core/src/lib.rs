//! toron-core (ADR 0748): the embeddable query core, SQL planning, binding, execution and the storage traits,
//! with no network, Wendelon or daemon dependency. toron re-exports it. `#[doc(hidden)]` modules are the adapter's
//! wiring and carry no stability promise.
#[doc(hidden)]
pub mod adapter_access;
#[cfg(any(test, feature = "adapter-test-support"))]
pub mod adapter_test_support;
mod aggregate_kernel;
pub mod binder;
// PRODUCT-0137's materialization companion is the sole production consumer.
#[allow(dead_code, reason = "KET-0006 lands before that companion")]
#[doc(hidden)]
pub mod canonical_expression;
mod cast_support;
pub mod catalog;
mod date32;
pub mod distributed;
pub mod error;
pub mod exec;
pub mod ir;
pub mod pbc;
pub mod phase_ledger;
pub mod planner;
pub mod rune_engine;
pub mod scan_metering;
#[doc(hidden)]
pub mod scan_trace;
mod similar_to;
pub mod sql_planner;
pub mod storage;
mod temporal_format;
#[doc(hidden)]
pub mod timestamp;

#[cfg(test)]
#[path = "../../toron/tests/support/fixture_file.rs"]
pub(crate) mod fixture_file;
