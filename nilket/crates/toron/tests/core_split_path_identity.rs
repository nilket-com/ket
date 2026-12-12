//! ADR 0751 moved Toron's task telemetry types to distributed::task_telemetry, the generic
//! downstream cancellation registry to distributed::downstream_cancellation, and QueryId to the
//! toron-query-id crate. ADR 0752 moved FragmentError to error.rs. ADR 0754 moved the Wendelon
//! storage adapter to wendelon_storage.rs. ADR 0755 moved the Wendelon catalog adapter to
//! wendelon_catalog.rs, ADR 0756 the CTAS catalog capability to ctas_catalog.rs, and ADR 0757 the error
//! classification to error.rs. Each moved item is one item at every path it is
//! reachable by: the same type, the same constant value, the same function item.

use std::any::TypeId;

use toron::distributed::{cancellation, downstream_cancellation, task, task_telemetry};

fn item_type_id<T: 'static>(_: &T) -> TypeId {
	TypeId::of::<T>()
}

macro_rules! same_type {
	($($old:ty => $new:ty),+ $(,)?) => {
		$(assert_eq!(
			TypeId::of::<$old>(),
			TypeId::of::<$new>(),
			"{} and {} are different types",
			stringify!($old),
			stringify!($new)
		);)+
	};
}

#[test]
fn moved_task_telemetry_types_are_one_type_at_both_paths() {
	same_type!(
		task::ArrowIpcDigest => task_telemetry::ArrowIpcDigest,
		task::RowCount => task_telemetry::RowCount,
		task::PartitionCount => task_telemetry::PartitionCount,
		task::AttemptLimit => task_telemetry::AttemptLimit,
		task::TraceContext => task_telemetry::TraceContext,
		task::TaskTelemetry => task_telemetry::TaskTelemetry,
		task::JoinSelectionLocality => task_telemetry::JoinSelectionLocality,
		task::JoinSelectionLocalitySides => task_telemetry::JoinSelectionLocalitySides,
		task::JoinInputShape => task_telemetry::JoinInputShape,
		task::JoinInputShapeSides => task_telemetry::JoinInputShapeSides,
		task::JoinInputReplaySideLedger => task_telemetry::JoinInputReplaySideLedger,
		task::JoinInputReplayLedger => task_telemetry::JoinInputReplayLedger,
		task::TaskPhaseReceipt => task_telemetry::TaskPhaseReceipt,
		task::RuntimeFilterProbeTarget => task_telemetry::RuntimeFilterProbeTarget,
		task::ShuffleRoutingObservationMode => task_telemetry::ShuffleRoutingObservationMode,
		task::ShuffleRoutingRole => task_telemetry::ShuffleRoutingRole,
		task::ShuffleRoutingObservation => task_telemetry::ShuffleRoutingObservation,
		task::JoinSpillPath => task_telemetry::JoinSpillPath,
		task::JoinSpillObservation => task_telemetry::JoinSpillObservation,
		task::PartitionWorkConcurrencyPath => task_telemetry::PartitionWorkConcurrencyPath,
		task::PartitionWorkConcurrencyObservation => task_telemetry::PartitionWorkConcurrencyObservation,
		task::JoinRuntimeObservation => task_telemetry::JoinRuntimeObservation,
		task::JoinBuildProfile => task_telemetry::JoinBuildProfile,
		task::ExistenceSummaryProfile => task_telemetry::ExistenceSummaryProfile,
		task::JoinRuntimeObservationMode => task_telemetry::JoinRuntimeObservationMode,
		task::TaskTelemetryLabels => task_telemetry::TaskTelemetryLabels,
		task::TaskTelemetryCounters => task_telemetry::TaskTelemetryCounters,
		task::TaskTelemetryPhases => task_telemetry::TaskTelemetryPhases,
		task::RuntimeFilterFragment => task_telemetry::RuntimeFilterFragment,
	);
}

#[test]
fn moved_task_telemetry_constants_keep_their_values() {
	assert_eq!(task::RUN_LENGTH_BUCKETS, task_telemetry::RUN_LENGTH_BUCKETS);
	assert_eq!(
		task::RUN_LENGTH_BUCKET_MINIMUMS,
		task_telemetry::RUN_LENGTH_BUCKET_MINIMUMS
	);
	assert_eq!(
		task::INPUT_BATCH_COUNT_BUCKETS,
		task_telemetry::INPUT_BATCH_COUNT_BUCKETS
	);
	assert_eq!(
		task::INPUT_BATCH_COUNT_BUCKET_MINIMUMS,
		task_telemetry::INPUT_BATCH_COUNT_BUCKET_MINIMUMS
	);
	assert_eq!(
		task::MAX_TASK_ROUTE_LABELS,
		task_telemetry::MAX_TASK_ROUTE_LABELS
	);
}

#[test]
fn record_bounded_route_is_one_function_item_at_both_paths() {
	assert_eq!(
		item_type_id(&task::record_bounded_route),
		item_type_id(&task_telemetry::record_bounded_route)
	);
}

#[test]
fn moved_downstream_cancellation_types_are_one_type_at_both_paths() {
	same_type!(
		cancellation::DownstreamCancellationTrigger => downstream_cancellation::DownstreamCancellationTrigger,
		cancellation::DownstreamCancellationOutcome => downstream_cancellation::DownstreamCancellationOutcome,
		cancellation::DownstreamCancellationMetrics => downstream_cancellation::DownstreamCancellationMetrics,
		cancellation::DownstreamRegistrationError => downstream_cancellation::DownstreamRegistrationError,
		cancellation::DownstreamCancellationContext => downstream_cancellation::DownstreamCancellationContext,
		cancellation::DownstreamAttemptRegistry => downstream_cancellation::DownstreamAttemptRegistry,
		cancellation::DownstreamAttemptGuard => downstream_cancellation::DownstreamAttemptGuard,
	);
	let at_old_path: cancellation::DownstreamCancellationContext =
		downstream_cancellation::DownstreamAttemptRegistry::with_default_limits(None).context();
	let at_new_path: downstream_cancellation::DownstreamCancellationContext = at_old_path;
	assert!(!at_new_path.is_cancelled());
}

#[test]
fn query_id_is_one_type_at_every_path() {
	same_type!(
		toron_query_id::QueryId => toron_client::QueryId,
		toron_query_id::QueryId => toron::distributed::identity::QueryId,
		toron_query_id::QueryId => toron::ir::QueryId,
	);
	let from_client: toron_client::QueryId = toron::ir::QueryId::from_u128(7);
	let from_leaf: toron_query_id::QueryId = from_client;
	let from_identity: toron::distributed::identity::QueryId = from_leaf;
	assert_eq!(from_identity.get().as_u128(), 7);
}

#[test]
fn fragment_error_is_one_type_at_both_paths() {
	same_type!(toron::distributed::fragment::FragmentError => toron::error::FragmentError);
	let at_old_path = toron::distributed::fragment::FragmentError::ZeroPartitionCount;
	let at_new_path: toron::error::FragmentError = at_old_path;
	assert_eq!(
		at_new_path.to_string(),
		"exchange partition count must be greater than zero"
	);
}

#[test]
fn storage_adapter_types_are_one_type_at_both_paths() {
	same_type!(
		toron::storage::WendelonStorageAdmin => toron::wendelon_storage::WendelonStorageAdmin,
		toron::storage::WendelonStorageDeleteRows => toron::wendelon_storage::WendelonStorageDeleteRows,
		toron::storage::WendelonStorageScan => toron::wendelon_storage::WendelonStorageScan,
		toron::storage::WendelonStorageWrite => toron::wendelon_storage::WendelonStorageWrite,
	);
}

/// ADR 0755: the Wendelon catalog adapter's public items keep their catalog
/// paths through re-exports.
#[test]
fn catalog_adapter_items_are_one_item_at_both_paths() {
	same_type!(
		toron::catalog::DescriptorSyncMetricSnapshot => toron::wendelon_catalog::DescriptorSyncMetricSnapshot,
		toron::catalog::DescriptorSyncMetrics => toron::wendelon_catalog::DescriptorSyncMetrics,
		toron::catalog::FinalizedDropCompletion => toron::wendelon_catalog::FinalizedDropCompletion,
		toron::catalog::WendelonCatalog => toron::wendelon_catalog::WendelonCatalog,
		toron::catalog::WendelonDescriptorRegistry => toron::wendelon_catalog::WendelonDescriptorRegistry,
	);
	assert_eq!(
		toron::catalog::PD_CTAS_RENEW_EVERY,
		toron::wendelon_catalog::PD_CTAS_RENEW_EVERY
	);
}

/// ADR 0756: the CTAS catalog capability's public items keep their catalog paths
/// through re-exports.
#[test]
fn ctas_catalog_items_are_one_item_at_both_paths() {
	same_type!(
		toron::catalog::CtasProvisionOutcome => toron::ctas_catalog::CtasProvisionOutcome,
		toron::catalog::CtasProvisionRequest => toron::ctas_catalog::CtasProvisionRequest,
		toron::catalog::PdCtasOutcome => toron::ctas_catalog::PdCtasOutcome,
		toron::catalog::PdCtasRequest => toron::ctas_catalog::PdCtasRequest,
		dyn toron::catalog::CtasCatalog => dyn toron::ctas_catalog::CtasCatalog,
	);
}

#[test]
fn error_classification_is_one_function_item_at_both_paths() {
	assert_eq!(
		item_type_id(&toron::audit::worker_task_error_class),
		item_type_id(&toron::error::worker_task_error_class)
	);
	assert_eq!(
		item_type_id(&toron::audit::task_failure_error_class),
		item_type_id(&toron::error::task_failure_error_class)
	);
}
