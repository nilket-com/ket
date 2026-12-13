//! runtime_evidence.rs's flush checks over the real Wendelon client and wire: a fake
//! transport answers every counter add with one status (ADR 0761). The checks, and the
//! evidence state they read, stay in the core binder's tests; these tests pass them evidence
//! bound through `DurableEvidenceBinding`.

use std::sync::Arc;
use std::time::Duration;

use nilket_primitives::schema::{TenantId, WriteStatus};

use super::DurableEvidenceBinding;
use crate::adapter_test_support as runtime_evidence_tests;
use crate::binder::OptimizerRuntimeEvidence;

/// A Wendelon client whose every counter add is answered with one status:
/// `WRITE_KEY_CONFLICT` (this flush's write id already names another add)
/// unless a test names another.
mod conflicting_wire {
	use std::collections::HashMap;
	use std::future::Future;
	use std::pin::Pin;
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::task::{Context, Poll};

	use nilket_primitives::schema::WriteStatus;
	use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
	use wendelon::client::{
		ClusterPeerWire, ClusterStatusWire, StaticTopologySource, WendelonClient,
		WendelonClientConfig,
	};
	use wendelon::network::core::{HRFT_MAGIC, write_frame};
	use wendelon::network::tls::ActorIdentity;
	use wendelon::network::transport::{
		NodeRole, NodeRoleSet, TransportConnection, TransportProvider, TransportStream,
		TransportTier, TransportTierSet,
	};
	use wendelon::schema::{
		CounterAddResponseMeta, FrameHeader, MsgType, MutationCommitKnowledge, MutationStopReason,
		NodeId,
	};
	use wendelon_client::Client;

	type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

	struct ConflictStream {
		reply: Vec<u8>,
		read_at: usize,
		adds: Arc<AtomicUsize>,
		status: WriteStatus,
	}

	impl AsyncRead for ConflictStream {
		fn poll_read(
			mut self: Pin<&mut Self>,
			_cx: &mut Context<'_>,
			buf: &mut ReadBuf<'_>,
		) -> Poll<std::io::Result<()>> {
			let at = self.read_at;
			let n = buf.remaining().min(self.reply.len() - at);
			buf.put_slice(&self.reply[at..at + n]);
			self.read_at += n;
			Poll::Ready(Ok(()))
		}
	}

	impl AsyncWrite for ConflictStream {
		fn poll_write(
			self: Pin<&mut Self>,
			_cx: &mut Context<'_>,
			buf: &[u8],
		) -> Poll<std::io::Result<usize>> {
			Poll::Ready(Ok(buf.len()))
		}

		fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
			Poll::Ready(Ok(()))
		}

		fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
			Poll::Ready(Ok(()))
		}
	}

	impl TransportStream for ConflictStream {
		fn stream_id(&self) -> u64 {
			0
		}

		fn finish<'life0, 'async_trait>(
			&'life0 mut self,
		) -> BoxFuture<'async_trait, std::io::Result<()>>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			Box::pin(async move {
				self.adds.fetch_add(1, Ordering::SeqCst);
				let mut response: CounterAddResponseMeta = bytemuck::Zeroable::zeroed();
				response.status = self.status;
				if self.status == WriteStatus::WRITE_OPERATION_EXPIRED {
					response = response.with_mutation_outcome(
						MutationCommitKnowledge::INDETERMINATE,
						MutationStopReason::NONE,
					);
				}
				let meta = bytemuck::bytes_of(&response);
				let header = FrameHeader {
					magic: HRFT_MAGIC,
					version: 1,
					msg_type: MsgType::COUNTER_ADD_RESP.0,
					flags: 0,
					stream_id: 0,
					meta_len: meta.len() as u32,
					arrow_len: 0,
					trailing_len: 0,
				};
				let mut reply = Vec::new();
				write_frame(&mut reply, &header, meta, None, None).await?;
				self.reply = reply;
				Ok(())
			})
		}
	}

	struct ConflictConnection {
		remote: NodeId,
		actor: ActorIdentity,
		adds: Arc<AtomicUsize>,
		status: WriteStatus,
	}

	impl TransportConnection for ConflictConnection {
		fn open_bi<'life0, 'async_trait>(
			&'life0 self,
		) -> BoxFuture<'async_trait, std::io::Result<Box<dyn TransportStream>>>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			let stream: Box<dyn TransportStream> = Box::new(ConflictStream {
				reply: Vec::new(),
				read_at: 0,
				adds: self.adds.clone(),
				status: self.status,
			});
			Box::pin(async move { Ok(stream) })
		}

		fn accept_bi<'life0, 'async_trait>(
			&'life0 self,
		) -> BoxFuture<'async_trait, std::io::Result<Box<dyn TransportStream>>>
		where
			'life0: 'async_trait,
			Self: 'async_trait,
		{
			unimplemented!("the client never accepts inbound streams")
		}

		fn remote_id(&self) -> Option<NodeId> {
			Some(self.remote)
		}

		fn actor_identity(&self) -> &ActorIdentity {
			&self.actor
		}

		fn transport_type(&self) -> TransportTier {
			TransportTier::QuicIoUring
		}

		fn is_closed(&self) -> bool {
			false
		}
	}

	struct ConflictProvider {
		adds: Arc<AtomicUsize>,
		status: WriteStatus,
	}

	impl TransportProvider for ConflictProvider {
		fn withdraw_local(
			&self,
			_node_id: wendelon::schema::NodeId,
			_address: &str,
			_service: &std::sync::Arc<dyn wendelon::network::server::HrftService>,
		) -> std::io::Result<()> {
			// This provider does not retain publish_local registrations.
			Ok(())
		}

		fn connect<'life0, 'life1, 'async_trait>(
			&'life0 self,
			target: NodeId,
			_address: &'life1 str,
		) -> BoxFuture<'async_trait, std::io::Result<Arc<dyn TransportConnection>>>
		where
			'life0: 'async_trait,
			'life1: 'async_trait,
			Self: 'async_trait,
		{
			let connection: Arc<dyn TransportConnection> = Arc::new(ConflictConnection {
				remote: target,
				actor: ActorIdentity::data_node(target),
				adds: self.adds.clone(),
				status: self.status,
			});
			Box::pin(async move { Ok(connection) })
		}
	}

	/// The client, and a count of the counter adds that reached the wire.
	pub(super) fn client() -> (Arc<Client>, Arc<AtomicUsize>) {
		client_answering(WriteStatus::WRITE_KEY_CONFLICT)
	}

	/// A client whose every counter add is answered with `status`.
	pub(super) fn client_answering(status: WriteStatus) -> (Arc<Client>, Arc<AtomicUsize>) {
		let adds = Arc::new(AtomicUsize::new(0));
		let tiers = TransportTierSet::empty().with(TransportTier::QuicIoUring);
		let snapshot = ClusterStatusWire {
			epoch: 1,
			leader: Some(1),
			replication_factor: 1,
			peers: vec![ClusterPeerWire {
				node_id: 1,
				address: "127.0.0.1:9001".to_string(),
				tier_bits: tiers.as_u8(),
				role_bits: NodeRoleSet::empty().with(NodeRole::Data).as_u8(),
				capability_bits: 0,
			}],
		};
		let mut providers: HashMap<TransportTier, Arc<dyn TransportProvider>> = HashMap::new();
		providers.insert(
			TransportTier::QuicIoUring,
			Arc::new(ConflictProvider {
				adds: adds.clone(),
				status,
			}),
		);
		let inner = WendelonClient::new(WendelonClientConfig {
			local_tiers: tiers,
			providers,
			bootstrap: snapshot.clone(),
			topology: Arc::new(StaticTopologySource::new(snapshot)),
			pool_max_retained: 4,
			pool_max_cap_bytes: 64 * 1024,
		});
		(Arc::new(Client::from_inner(inner)), adds)
	}
}

/// A durable evidence handle whose every flush meets a write-key conflict.
fn conflicting_evidence() -> (
	Arc<OptimizerRuntimeEvidence>,
	Arc<std::sync::atomic::AtomicUsize>,
) {
	let (client, adds) = conflicting_wire::client();
	let evidence = OptimizerRuntimeEvidence::with_wendelon(DurableEvidenceBinding::new(
		client,
		TenantId::new(7),
		Duration::from_secs(5),
	));
	(evidence, adds)
}

/// A durable evidence handle whose every flush is answered with `status`.
fn evidence_answered(
	status: WriteStatus,
) -> (
	Arc<OptimizerRuntimeEvidence>,
	Arc<std::sync::atomic::AtomicUsize>,
) {
	let (client, adds) = conflicting_wire::client_answering(status);
	let evidence = OptimizerRuntimeEvidence::with_wendelon(DurableEvidenceBinding::new(
		client,
		TenantId::new(7),
		Duration::from_secs(5),
	));
	(evidence, adds)
}

#[tokio::test]
async fn verdict_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::verdict_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn decision_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::decision_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn probe_linearity_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::probe_linearity_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn window_flush_write_key_conflict_drops_without_merging() {
	runtime_evidence_tests::window_flush_write_key_conflict_drops_without_merging(
		conflicting_evidence,
	)
	.await;
}

#[tokio::test]
async fn expired_flush_write_id_drops_ambiguous_and_degrades() {
	runtime_evidence_tests::expired_flush_write_id_drops_ambiguous_and_degrades(evidence_answered)
		.await;
}

#[tokio::test]
async fn invalid_flush_write_identity_drops_through_the_ambiguous_catch_all() {
	runtime_evidence_tests::invalid_flush_write_identity_drops_through_the_ambiguous_catch_all(
		evidence_answered,
	)
	.await;
}
