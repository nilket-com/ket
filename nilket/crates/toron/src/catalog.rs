//! ADR 0769 (ADR 0748 S4-B): core's `catalog` module lives in toron-core. This module re-exports it.
//! By name: the public items it had here. It keeps the adapter re-exports the core file held before the move (ADR 0765's facade).
pub use toron_core::catalog::{
	Catalog, ColumnGroupTopKFact, ColumnHeavyHitterFact, ColumnRangeDistributionFact,
	CreateTableOutcome, DescriptorColumnGroupNdvFact, DescriptorColumnGroupTopKFact,
	DescriptorColumnHeavyHitterFact, DescriptorColumnNdvFact,
	DescriptorColumnRangeDistributionFact, DescriptorColumnRangeFact, DescriptorOptimizerFacts,
	DescriptorRefreshMetricSnapshot, DescriptorRefreshMetrics, DistinctCountFact,
	InvalidatedDescriptor, MockCatalog, RangeDistributionBucket, RangeFact, TableBinding,
	TableOptimizerFacts, TableRef, TableRowIdentity, UniqueKeyProof, UniqueKeyProofProvenance,
};

pub use crate::ctas_catalog::{
	CtasCatalog, CtasProvisionOutcome, CtasProvisionRequest, PdCtasOutcome, PdCtasRequest,
};
pub use crate::wendelon_catalog::{
	DescriptorSyncMetricSnapshot, DescriptorSyncMetrics, FinalizedDropCompletion,
	PD_CTAS_RENEW_EVERY, WendelonCatalog, WendelonDescriptorRegistry,
};
