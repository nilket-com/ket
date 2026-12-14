use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use uuid::Uuid;

use crate::adapter_access;
use crate::catalog::{Catalog, MockCatalog, TableBinding, TableRef};
use crate::error::CatalogError;
use crate::ir::{CreateTableRowIdentity, LogicalTypeResolver, TableId};
use crate::storage::TenantId;
use nilket_primitives::schema::TableObjectId;
use toron_core::catalog::{create_table_descriptor, wendelon_tenant_id};
use wendelon_client::{
	CtasExpectedBinding, CtasIntentFingerprint, CtasOperationId, CtasSagaEntry, CtasSagaMutation,
	CtasSagaPhase, CtasTerminalCause,
};

#[derive(Clone)]
/// Wendelon ADR 0120: a ParentDecisions CTAS over its materialized, non-empty
/// chunks (an empty result has none).
pub struct PdCtasRequest {
	pub op: [u8; 16],
	pub fingerprint: [u8; 32],
	pub name: TableRef,
	pub schema: SchemaRef,
	pub chunks: Vec<arrow::record_batch::RecordBatch>,
	/// The originating caller's absolute deadline: every fresh effect is checked
	/// against it, and chunk writes carry it.
	pub deadline: Option<std::time::Instant>,
	/// How often the owner renews its lease while it dispatches.
	pub renew_every: std::time::Duration,
}

/// Wendelon ADR 0120: how a ParentDecisions CTAS ended without an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PdCtasOutcome {
	/// This statement published its rows.
	Published,
	/// Another client holding this operation won its Begin; its publication is
	/// adopted, and this statement dispatched nothing.
	AdoptedPublished,
	/// The target name was bound first (at Begin, or at Publish as a conflict).
	NameBound,
}

pub struct CtasProvisionRequest {
	pub operation_id: CtasOperationId,
	pub intent_fingerprint: CtasIntentFingerprint,
	pub name: TableRef,
	pub schema: SchemaRef,
	pub row_identity: CreateTableRowIdentity,
	pub expected_binding: CtasExpectedBinding,
	pub prior_descriptor: Option<nilket_primitives::schema::TableSchemaDescriptor>,
	pub row_write_id: nilket_primitives::schema::ClientWriteId,
	pub owner_epoch: u64,
	pub observed_now_ms: u64,
	pub owner_lease_expires_at_ms: u64,
	/// ADR 572: the materialization certificate, set only by the materialize
	/// verb; plain CTAS provisions None.
	pub certificate: Option<Vec<u8>>,
}

#[derive(Clone)]
pub struct CtasProvisionOutcome {
	pub entry: CtasSagaEntry,
	pub binding: TableBinding,
}

#[async_trait::async_trait]
pub trait CtasCatalog: Catalog {
	/// ADR 0756: this catalog scoped to `tenant_id`, keeping its CTAS capability. Each implementation mirrors
	/// its own `scoped`; there is no default.
	fn scoped_ctas(self: Arc<Self>, tenant_id: TenantId) -> Arc<dyn CtasCatalog>;

	async fn provision_ctas(
		&self,
		_request: CtasProvisionRequest,
	) -> Result<CtasProvisionOutcome, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS staged publication requires a saga-capable catalog".to_string(),
		})
	}

	async fn mutate_ctas_saga(
		&self,
		_mutation: CtasSagaMutation,
	) -> Result<CtasSagaEntry, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS staged publication requires a saga-capable catalog".to_string(),
		})
	}

	async fn resolve_ctas_saga(
		&self,
		_operation_id: CtasOperationId,
	) -> Result<Option<CtasSagaEntry>, CatalogError> {
		Ok(None)
	}

	/// Wendelon ADR 0120: the ParentDecisions chain of CTAS operation `op` in this
	/// catalog's tenant, read at the leader after a linearizable barrier.
	async fn resolve_pd_ctas(
		&self,
		_op: [u8; 16],
	) -> Result<Option<wendelon_client::CtasChain>, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "a ParentDecisions CTAS requires a Wendelon catalog".to_string(),
		})
	}

	/// Wendelon ADR 0120: runs a ParentDecisions CTAS over its materialized
	/// chunks: Begin, the owner's chunk writes, then Publish (or Abandon).
	async fn run_pd_ctas(&self, _request: PdCtasRequest) -> Result<PdCtasOutcome, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "a ParentDecisions CTAS requires a Wendelon catalog".to_string(),
		})
	}

	/// Resolve a saga-owned object by durable identity, including provisional or
	/// retired objects that are deliberately not name-resolvable.
	async fn resolve_ctas_object(
		&self,
		_table_object_id: TableObjectId,
	) -> Result<TableBinding, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS object resolution requires a saga-capable catalog".to_string(),
		})
	}

	fn descriptor_for_ctas_binding(
		&self,
		_binding: &TableBinding,
	) -> Result<nilket_primitives::schema::TableSchemaDescriptor, CatalogError> {
		Err(CatalogError::AdminFailed {
			message: "CTAS descriptor capture requires a saga-capable catalog".to_string(),
		})
	}
}

/// ADR 0756: MockCatalog's CTAS sagas, kept in its extension slot. The key keeps the tenant, and scoped
/// views share the slot.
#[derive(Default)]
pub(crate) struct MockCtasSagas(HashMap<(TenantId, CtasOperationId), CtasSagaEntry>);

#[async_trait::async_trait]
impl CtasCatalog for MockCatalog {
	fn scoped_ctas(self: Arc<Self>, tenant_id: TenantId) -> Arc<dyn CtasCatalog> {
		Arc::new(adapter_access::with_tenant(&self, tenant_id))
	}

	async fn provision_ctas(
		&self,
		request: CtasProvisionRequest,
	) -> Result<CtasProvisionOutcome, CatalogError> {
		adapter_access::with_extension_mut::<MockCtasSagas, _>(
			self,
			|inner, sagas| -> Result<CtasProvisionOutcome, CatalogError> {
				if request.certificate.as_ref().is_some_and(|bytes| {
					bytes.len() > wendelon_client::MATERIALIZATION_CERTIFICATE_MAX_BYTES
				}) {
					return Err(CatalogError::AdminFailed {
						message: "CTAS provision rejected: certificate_too_large".to_string(),
					});
				}
				if let Some(entry) = sagas
					.0
					.get(&(adapter_access::tenant_id(self), request.operation_id))
					.cloned()
				{
					if entry.intent_fingerprint != request.intent_fingerprint {
						return Err(CatalogError::AdminFailed {
							message: "CTAS provision rejected: intent_mismatch".to_string(),
						});
					}
					let binding = inner
						.provisional
						.values()
						.find_map(|(binding, _)| {
							(binding.table == entry.descriptor.table_object_id)
								.then(|| binding.clone())
						})
						.ok_or_else(|| CatalogError::AdminFailed {
							message: "CTAS replay lost its provisional binding".to_string(),
						})?;
					return Ok(CtasProvisionOutcome { entry, binding });
				}
				let observed = inner
					.by_ref
					.get(&(adapter_access::tenant_id(self), request.name.clone()))
					.and_then(|id| inner.by_id.get(&(adapter_access::tenant_id(self), *id)));
				let matches_expected = match (request.expected_binding, observed) {
					(CtasExpectedBinding::Absent, None) => true,
					(
						CtasExpectedBinding::Bound {
							table_object_id,
							schema_generation,
						},
						Some(binding),
					) => {
						binding.table == table_object_id
							&& binding.schema_generation == schema_generation.get()
					}
					_ => false,
				};
				if !matches_expected {
					return Err(CatalogError::AdminFailed {
						message: "CTAS provision rejected: binding_changed".to_string(),
					});
				}
				let local_table_id = TableId(inner.next_table_id);
				inner.next_table_id = inner.next_table_id.saturating_add(1);
				let table_object_id = TableObjectId::new(*Uuid::new_v4().as_bytes());
				let descriptor = create_table_descriptor(
					&request.name,
					request.schema.as_ref(),
					&request.row_identity,
					table_object_id,
				)?;
				let logical_types = inner
					.logical_types
					.get(&adapter_access::tenant_id(self))
					.cloned()
					.unwrap_or_default();
				let binding = TableBinding::from_descriptor_with_logical_types(
					local_table_id,
					&descriptor,
					LogicalTypeResolver::with_registry(&logical_types),
				)?;
				let entry = CtasSagaEntry {
					tenant_id: wendelon_tenant_id(adapter_access::tenant_id(self)),
					operation_id: request.operation_id,
					intent_fingerprint: request.intent_fingerprint,
					descriptor: descriptor.clone(),
					expected_binding: request.expected_binding,
					row_write_id: request.row_write_id,
					prior_descriptor: request.prior_descriptor,
					row_count: None,
					chunk_count: None,
					chain_pins_released: true,
					phase: CtasSagaPhase::Provisioned,
					terminal_cause: None,
					owner_epoch: request.owner_epoch,
					owner_lease_expires_at_ms: request.owner_lease_expires_at_ms,
					retry_debt: 0,
					terminal_at_ms: None,
					certificate: request.certificate,
				};
				inner.provisional.insert(
					(adapter_access::tenant_id(self), local_table_id),
					(binding.clone(), descriptor),
				);
				sagas.0.insert(
					(adapter_access::tenant_id(self), request.operation_id),
					entry.clone(),
				);
				Ok(CtasProvisionOutcome { entry, binding })
			},
		)?
	}

	async fn mutate_ctas_saga(
		&self,
		mutation: CtasSagaMutation,
	) -> Result<CtasSagaEntry, CatalogError> {
		let operation_id = mutation.operation_id();
		adapter_access::with_extension_mut::<MockCtasSagas, _>(
			self,
			|inner, sagas| -> Result<CtasSagaEntry, CatalogError> {
				let mut entry = sagas
					.0
					.get(&(adapter_access::tenant_id(self), operation_id))
					.cloned()
					.ok_or_else(|| CatalogError::AdminFailed {
						message: "CTAS saga transition rejected: not_found".to_string(),
					})?;
				match mutation {
					CtasSagaMutation::DeclareChain {
						owner_epoch,
						row_count,
						chunk_count,
						..
					} if owner_epoch == entry.owner_epoch
						&& matches!(entry.phase, CtasSagaPhase::Provisioned)
						&& entry.row_count.is_none() =>
					{
						entry.row_count = Some(row_count);
						entry.chunk_count = Some(chunk_count);
						entry.chain_pins_released = false;
					}
					CtasSagaMutation::MarkRowDispatched {
						owner_epoch,
						row_count,
						..
					} if owner_epoch == entry.owner_epoch
						&& matches!(entry.phase, CtasSagaPhase::Provisioned) =>
					{
						if entry.row_count != Some(row_count) || entry.chunk_count.is_none() {
							return Err(CatalogError::AdminFailed {
								message: "CTAS saga transition rejected: invalid_transition"
									.to_string(),
							});
						}
						entry.phase = CtasSagaPhase::RowDispatched;
					}
					CtasSagaMutation::MarkChainPinsReleased { owner_epoch, .. }
						if owner_epoch == entry.owner_epoch =>
					{
						entry.chain_pins_released = true;
					}
					CtasSagaMutation::AttestRowsCommitted {
						owner_epoch,
						row_count,
						..
					} if owner_epoch == entry.owner_epoch
						&& matches!(entry.phase, CtasSagaPhase::RowDispatched)
						&& entry.row_count == Some(row_count) =>
					{
						entry.phase = CtasSagaPhase::RowsCommitted { row_count };
					}
					CtasSagaMutation::Publish { owner_epoch, .. }
						if owner_epoch == entry.owner_epoch
							&& matches!(entry.phase, CtasSagaPhase::RowsCommitted { .. })
							&& entry.chain_pins_released =>
					{
						let name = TableRef::with_schema(
							&entry.descriptor.namespace,
							&entry.descriptor.table_name,
						);
						let observed = inner
							.by_ref
							.get(&(adapter_access::tenant_id(self), name.clone()))
							.or_else(|| {
								inner.by_ref.get(&(
									adapter_access::tenant_id(self),
									TableRef::new(name.table.clone()),
								))
							})
							.and_then(|id| {
								inner.by_id.get(&(adapter_access::tenant_id(self), *id))
							});
						let matches_expected = match (entry.expected_binding, observed) {
							(CtasExpectedBinding::Absent, None) => true,
							(
								CtasExpectedBinding::Bound {
									table_object_id,
									schema_generation,
								},
								Some(binding),
							) => {
								binding.table == table_object_id
									&& binding.schema_generation == schema_generation.get()
							}
							_ => false,
						};
						if !matches_expected {
							return Err(CatalogError::AdminFailed {
								message: format!(
									"CTAS saga transition rejected: binding_changed expected={:?} observed={:?}",
									entry.expected_binding,
									observed
										.map(|binding| (binding.table, binding.schema_generation))
								),
							});
						}
						let certificate_key = (
							adapter_access::tenant_id(self),
							entry.descriptor.table_object_id,
						);
						if entry.certificate.is_some()
							&& inner
								.materialization_certificates
								.contains_key(&certificate_key)
						{
							return Err(CatalogError::AdminFailed {
								message:
									"CTAS saga transition rejected: foreign_provisional_object"
										.to_string(),
							});
						}
						let key = inner
							.provisional
							.iter()
							.find_map(|(key, (binding, _))| {
								(binding.table == entry.descriptor.table_object_id).then_some(*key)
							})
							.expect("mock CTAS provisional exists");
						let (binding, descriptor) = inner.provisional.remove(&key).unwrap();
						inner.by_id.insert(key, binding);
						inner.descriptors.insert(key, descriptor);
						inner
							.by_ref
							.insert((adapter_access::tenant_id(self), name.clone()), key.1);
						if name.schema.is_some() {
							inner.by_ref.insert(
								(adapter_access::tenant_id(self), TableRef::new(name.table)),
								key.1,
							);
						}
						if let Some(certificate) = entry.certificate.clone() {
							inner
								.materialization_certificates
								.insert(certificate_key, certificate);
						}
						entry.phase = CtasSagaPhase::Published;
					}
					CtasSagaMutation::MarkRetiringOld { owner_epoch, .. }
						if owner_epoch == entry.owner_epoch =>
					{
						entry.phase = CtasSagaPhase::RetiringOld;
					}
					CtasSagaMutation::Complete {
						owner_epoch,
						completed_at_ms,
						..
					} if owner_epoch == entry.owner_epoch => {
						if let CtasExpectedBinding::Bound {
							table_object_id, ..
						} = entry.expected_binding
							&& let Some(old_key) = inner.by_id.iter().find_map(|(key, binding)| {
								(key.0 == adapter_access::tenant_id(self)
									&& binding.table == table_object_id)
									.then_some(*key)
							}) {
							inner.by_id.remove(&old_key);
							inner.descriptors.remove(&old_key);
							inner.by_ref.retain(|_, table_id| *table_id != old_key.1);
						}
						entry.phase = CtasSagaPhase::Complete;
						entry.terminal_at_ms = Some(completed_at_ms);
					}
					CtasSagaMutation::Reclaim {
						owner_epoch,
						cause,
						completed_at_ms,
						..
					} if owner_epoch == entry.owner_epoch => {
						entry.phase = CtasSagaPhase::Reclaimed;
						entry.terminal_cause = Some(cause);
						entry.terminal_at_ms = Some(completed_at_ms);
						inner.provisional.retain(|_, (binding, _)| {
							binding.table != entry.descriptor.table_object_id
						});
					}
					CtasSagaMutation::RecordPublicationConflict {
						owner_epoch,
						completed_at_ms,
						..
					} if owner_epoch == entry.owner_epoch => {
						entry.phase = CtasSagaPhase::Conflict;
						entry.terminal_cause = Some(CtasTerminalCause::PublicationConflict);
						entry.terminal_at_ms = Some(completed_at_ms);
						inner.provisional.retain(|_, (binding, _)| {
							binding.table != entry.descriptor.table_object_id
						});
					}
					CtasSagaMutation::RecordRetryDebt { owner_epoch, .. }
						if owner_epoch == entry.owner_epoch =>
					{
						entry.retry_debt = entry.retry_debt.saturating_add(1);
						entry.owner_lease_expires_at_ms = 0;
					}
					CtasSagaMutation::Claim {
						expected_owner_epoch,
						new_owner_epoch,
						lease_expires_at_ms,
						..
					} if expected_owner_epoch == entry.owner_epoch => {
						entry.owner_epoch = new_owner_epoch;
						entry.owner_lease_expires_at_ms = lease_expires_at_ms;
					}
					_ => {
						return Err(CatalogError::AdminFailed {
							message: "CTAS saga transition rejected: invalid_transition"
								.to_string(),
						});
					}
				}
				sagas.0.insert(
					(adapter_access::tenant_id(self), operation_id),
					entry.clone(),
				);
				Ok(entry)
			},
		)?
	}

	async fn resolve_ctas_saga(
		&self,
		operation_id: CtasOperationId,
	) -> Result<Option<CtasSagaEntry>, CatalogError> {
		adapter_access::with_extension::<MockCtasSagas, _>(self, |_inner, sagas| {
			sagas.and_then(|sagas| {
				sagas
					.0
					.get(&(adapter_access::tenant_id(self), operation_id))
					.cloned()
			})
		})
	}

	async fn resolve_ctas_object(
		&self,
		table_object_id: TableObjectId,
	) -> Result<TableBinding, CatalogError> {
		adapter_access::with_extension::<MockCtasSagas, _>(self, |inner, _sagas| {
			inner
				.by_id
				.iter()
				.find_map(|((tenant_id, _), binding)| {
					(*tenant_id == adapter_access::tenant_id(self)
						&& binding.table == table_object_id)
						.then(|| binding.clone())
				})
				.or_else(|| {
					inner
						.provisional
						.iter()
						.find_map(|((tenant_id, _), (binding, _))| {
							(*tenant_id == adapter_access::tenant_id(self)
								&& binding.table == table_object_id)
								.then(|| binding.clone())
						})
				})
				.ok_or_else(|| CatalogError::TableNotFound {
					table: format!("{table_object_id:?}"),
				})
		})?
	}

	fn descriptor_for_ctas_binding(
		&self,
		binding: &TableBinding,
	) -> Result<nilket_primitives::schema::TableSchemaDescriptor, CatalogError> {
		adapter_access::with_extension::<MockCtasSagas, _>(self, |inner, _sagas| {
			inner
				.descriptors
				.get(&(adapter_access::tenant_id(self), binding.local_table_id))
				.cloned()
				.ok_or_else(|| CatalogError::TableNotFound {
					table: format!("{:?}", binding.local_table_id),
				})
		})?
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use arrow::datatypes::{DataType, Field, Schema};
	use nilket_primitives::schema::ClientWriteId;

	const OWNER_EPOCH: u64 = 7;

	fn request(op: u8, table: &str) -> CtasProvisionRequest {
		CtasProvisionRequest {
			operation_id: CtasOperationId::new([op; 16]),
			intent_fingerprint: CtasIntentFingerprint::new([op; 32]),
			name: TableRef::new(table),
			schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
			row_identity: CreateTableRowIdentity::AppendOnly,
			expected_binding: CtasExpectedBinding::Absent,
			prior_descriptor: None,
			row_write_id: ClientWriteId {
				client_uuid: [op; 16],
				sequence_no: 1,
				idempotency_ttl_ms: 1_000,
				_pad: 0,
			},
			owner_epoch: OWNER_EPOCH,
			observed_now_ms: 1,
			owner_lease_expires_at_ms: 1_000_000,
			certificate: None,
		}
	}

	/// ADR 0756 D9 (C-Q3): the slot keeps the tenant in its key, so one operation id in two tenants is two sagas.
	#[tokio::test]
	async fn same_operation_id_in_two_tenants_is_two_sagas() {
		let base = Arc::new(MockCatalog::new());
		let one = Arc::clone(&base).scoped_ctas(TenantId(1));
		let two = Arc::clone(&base).scoped_ctas(TenantId(2));
		let first = one
			.provision_ctas(request(3, "left"))
			.await
			.expect("tenant 1 provisions");
		let second = two
			.provision_ctas(request(3, "right"))
			.await
			.expect("tenant 2 provisions");
		let op = CtasOperationId::new([3; 16]);
		assert_eq!(first.entry.operation_id, op);
		assert_eq!(second.entry.operation_id, op);
		assert_ne!(first.entry, second.entry);
		assert_eq!(
			one.resolve_ctas_saga(op).await.expect("tenant 1 resolves"),
			Some(first.entry.clone())
		);
		assert_eq!(
			two.resolve_ctas_saga(op).await.expect("tenant 2 resolves"),
			Some(second.entry.clone())
		);

		let declared = one
			.mutate_ctas_saga(CtasSagaMutation::DeclareChain {
				tenant_id: wendelon_tenant_id(TenantId(1)),
				operation_id: op,
				owner_epoch: OWNER_EPOCH,
				row_count: 1,
				chunk_count: 1,
			})
			.await
			.expect("tenant 1 declares its chain");
		assert_eq!(declared.row_count, Some(1));
		assert_eq!(
			two.resolve_ctas_saga(op).await.expect("tenant 2 resolves"),
			Some(second.entry)
		);
	}

	/// ADR 0756 D9 (C-Q3): a provisional table is invisible through the `scoped` and `scoped_ctas` views of its
	/// tenant alike, and once its saga publishes, both views resolve the same binding.
	#[tokio::test]
	async fn provisional_table_is_published_to_both_views() {
		let base = Arc::new(MockCatalog::new());
		let catalog_view = Arc::clone(&base).scoped(TenantId(2));
		let ctas_view = Arc::clone(&base).scoped_ctas(TenantId(2));
		let name = TableRef::new("published");
		let provisioned = ctas_view
			.provision_ctas(request(5, "published"))
			.await
			.expect("provision");
		assert!(matches!(
			catalog_view.resolve_table(&name).await,
			Err(CatalogError::TableNotFound { .. })
		));
		assert!(matches!(
			ctas_view.resolve_table(&name).await,
			Err(CatalogError::TableNotFound { .. })
		));

		let op = CtasOperationId::new([5; 16]);
		for mutation in [
			CtasSagaMutation::DeclareChain {
				tenant_id: wendelon_tenant_id(TenantId(2)),
				operation_id: op,
				owner_epoch: OWNER_EPOCH,
				row_count: 1,
				chunk_count: 1,
			},
			CtasSagaMutation::MarkRowDispatched {
				tenant_id: wendelon_tenant_id(TenantId(2)),
				operation_id: op,
				owner_epoch: OWNER_EPOCH,
				row_count: 1,
			},
			CtasSagaMutation::AttestRowsCommitted {
				tenant_id: wendelon_tenant_id(TenantId(2)),
				operation_id: op,
				owner_epoch: OWNER_EPOCH,
				row_count: 1,
			},
			CtasSagaMutation::MarkChainPinsReleased {
				tenant_id: wendelon_tenant_id(TenantId(2)),
				operation_id: op,
				owner_epoch: OWNER_EPOCH,
			},
			CtasSagaMutation::Publish {
				tenant_id: wendelon_tenant_id(TenantId(2)),
				operation_id: op,
				owner_epoch: OWNER_EPOCH,
			},
		] {
			ctas_view
				.mutate_ctas_saga(mutation)
				.await
				.expect("saga transition");
		}

		let via_catalog = catalog_view
			.resolve_table(&name)
			.await
			.expect("published through scoped");
		let via_ctas = ctas_view
			.resolve_table(&name)
			.await
			.expect("published through scoped_ctas");
		assert_eq!(via_catalog.table, provisioned.binding.table);
		assert_eq!(via_ctas.table, provisioned.binding.table);
		assert_eq!(via_catalog.local_table_id, via_ctas.local_table_id);
	}

	/// ADR 0756 D9 (C-Q3): an absent slot reads as `None`; a slot holding another type is an error from both
	/// hooks, and its value survives them.
	#[test]
	fn extension_slot_absent_and_wrong_type() {
		let catalog = MockCatalog::new();
		assert!(
			adapter_access::with_extension::<MockCtasSagas, _>(&catalog, |_, sagas| sagas
				.is_none())
			.expect("an absent slot reads")
		);
		adapter_access::with_extension_mut::<u64, _>(&catalog, |_, value| *value = 41)
			.expect("install another type");
		assert!(matches!(
			adapter_access::with_extension_mut::<MockCtasSagas, _>(&catalog, |_, _| ()),
			Err(CatalogError::AdminFailed { .. })
		));
		assert!(matches!(
			adapter_access::with_extension::<MockCtasSagas, _>(&catalog, |_, _| ()),
			Err(CatalogError::AdminFailed { .. })
		));
		assert_eq!(
			adapter_access::with_extension::<u64, _>(&catalog, |_, value| value.copied())
				.expect("the other type still reads"),
			Some(41)
		);
	}

	/// ADR 0756 D9 (Codex, r2): a transition MockCatalog rejects inside the write hook leaves the saga as it was,
	/// so the slot is put back when the closure fails.
	#[tokio::test]
	async fn rejected_transition_keeps_the_saga() {
		let catalog = MockCatalog::new();
		let provisioned = catalog
			.provision_ctas(request(9, "kept"))
			.await
			.expect("provision");
		let op = CtasOperationId::new([9; 16]);
		let rejected = catalog
			.mutate_ctas_saga(CtasSagaMutation::MarkRowDispatched {
				tenant_id: wendelon_tenant_id(adapter_access::tenant_id(&catalog)),
				operation_id: op,
				owner_epoch: OWNER_EPOCH,
				row_count: 1,
			})
			.await;
		match rejected {
			Err(CatalogError::AdminFailed { message }) => {
				assert_eq!(message, "CTAS saga transition rejected: invalid_transition");
			}
			other => panic!("expected the invalid transition, got {other:?}"),
		}
		assert_eq!(
			catalog.resolve_ctas_saga(op).await.expect("resolve"),
			Some(provisioned.entry)
		);
	}
}
