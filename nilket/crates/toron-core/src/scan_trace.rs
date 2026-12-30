//! ADR 0758: the trace identity and the storage-scan span that core code emits. telemetry.rs
//! (the adapter) installs the subscriber and the OTLP export, sets the enabled switch here, and
//! re-exports these items at their `crate::telemetry` paths. The scan span keeps the
//! `toron::telemetry` target it had in telemetry.rs, so `TORON_LOG` filtering is unchanged.

use std::sync::atomic::{AtomicBool, Ordering};

use tracing::{Span, field};

use crate::distributed::identity::QueryId;
use crate::storage::{ScanRequest, TraceContext};

const TRACE_ID_DOMAIN: &[u8] = b"toron.trace.v1";
const STORAGE_SCAN_SPAN_DOMAIN: &[u8] = b"toron.storage.scan.span.v1";

static TELEMETRY_ENABLED: AtomicBool = AtomicBool::new(false);

pub fn enabled() -> bool {
	TELEMETRY_ENABLED.load(Ordering::Relaxed)
}

/// telemetry.rs sets the switch when its subscriber is installed and clears it at shutdown.
pub fn set_enabled(enabled: bool) {
	TELEMETRY_ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn storage_scan_span(request: &ScanRequest) -> Span {
	storage_scan_span_with_enabled(request, enabled())
}

fn storage_scan_span_with_enabled(request: &ScanRequest, enabled: bool) -> Span {
	if !enabled {
		return Span::none();
	}
	let span_id = hex_span_id(&storage_scan_span_id(request));
	let Some(parent) = request.trace_context else {
		let trace_id = hex_trace_id(&trace_id_for_query(request.query_id));
		return tracing::info_span!(
			target: "toron::telemetry",
			"toron.storage.scan",
			otel.trace_id = %trace_id,
			otel.span_id = %span_id,
			otel.sampled = false,
			toron.error_class = field::Empty,
		);
	};
	let trace_id = hex_trace_id(&parent.trace_id);
	let parent_span_id = hex_span_id(&parent.span_id);
	tracing::info_span!(
		target: "toron::telemetry",
		"toron.storage.scan",
		otel.trace_id = %trace_id,
		otel.parent_span_id = %parent_span_id,
		otel.span_id = %span_id,
		otel.sampled = true,
		toron.error_class = field::Empty,
	)
}

pub fn storage_scan_trace_context(request: &ScanRequest) -> Option<TraceContext> {
	request.trace_context.map(|parent| TraceContext {
		trace_id: parent.trace_id,
		span_id: storage_scan_span_id(request),
	})
}

pub fn trace_id_for_query(query_id: QueryId) -> [u8; 16] {
	let mut hasher = blake3::Hasher::new();
	hasher.update(TRACE_ID_DOMAIN);
	hasher.update(query_id.get().as_bytes());
	let mut trace_id = [0u8; 16];
	trace_id.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
	nonzero_trace_id(trace_id)
}

fn storage_scan_span_id(request: &ScanRequest) -> [u8; 8] {
	let mut hasher = blake3::Hasher::new();
	hasher.update(STORAGE_SCAN_SPAN_DOMAIN);
	hasher.update(request.query_id.get().as_bytes());
	hasher.update(&request.table_id.0.to_be_bytes());
	if let Some((morsel, worker_count)) = request.morsel {
		hasher.update(&morsel.0.to_be_bytes());
		hasher.update(&worker_count.to_be_bytes());
	}
	span_id_from_hash(hasher)
}

pub fn span_id_from_hash(hasher: blake3::Hasher) -> [u8; 8] {
	let mut span_id = [0u8; 8];
	span_id.copy_from_slice(&hasher.finalize().as_bytes()[..8]);
	nonzero_span_id(span_id)
}

fn nonzero_trace_id(mut trace_id: [u8; 16]) -> [u8; 16] {
	if trace_id.iter().all(|byte| *byte == 0) {
		trace_id[15] = 1;
	}
	trace_id
}

fn nonzero_span_id(mut span_id: [u8; 8]) -> [u8; 8] {
	if span_id.iter().all(|byte| *byte == 0) {
		span_id[7] = 1;
	}
	span_id
}

pub fn hex_trace_id(trace_id: &[u8; 16]) -> String {
	hex_bytes(trace_id)
}

pub fn hex_span_id(span_id: &[u8; 8]) -> String {
	hex_bytes(span_id)
}

fn hex_bytes(bytes: &[u8]) -> String {
	let mut out = String::with_capacity(bytes.len() * 2);
	for byte in bytes {
		out.push(hex_digit(byte >> 4));
		out.push(hex_digit(byte & 0x0f));
	}
	out
}

fn hex_digit(nibble: u8) -> char {
	match nibble {
		0..=9 => char::from(b'0' + nibble),
		10..=15 => char::from(b'a' + nibble - 10),
		_ => unreachable!("nibble is masked to 4 bits"),
	}
}

#[cfg(test)]
mod tests {
	use std::sync::{Arc, Mutex};

	use nilket_primitives::schema::{PhysicalDescriptorFingerprint, TableObjectId};
	use tracing::field::{Field, Visit};
	use tracing::span::{Attributes, Id, Record};
	use tracing::{Event, Metadata, Subscriber};

	use super::*;
	use crate::ir::{MorselId, SessionId, TableId};
	use crate::storage::{HlcBound, RowIdentityProjection, TenantId};

	const PARENT: TraceContext = TraceContext {
		trace_id: [0x11; 16],
		span_id: [0x22; 8],
	};

	fn scan_request(
		trace_context: Option<TraceContext>,
		morsel: Option<(MorselId, u32)>,
	) -> ScanRequest {
		let fingerprint: PhysicalDescriptorFingerprint =
			postcard::from_bytes(&[7; 32]).expect("fingerprint");
		ScanRequest {
			update_fence: None,
			session_id: SessionId(1),
			query_id: QueryId::from_u128(2),
			tenant_id: TenantId(3),
			table_id: TableId(4),
			table_object_id: TableObjectId::new([5; 16]),
			physical_descriptor_fingerprint: fingerprint,
			read_bound: HlcBound(0),
			projected_columns: None,
			pbc_predicate: None,
			runtime_filter: None,
			row_identity: RowIdentityProjection::None,
			profile_hint: None,
			trace_context,
			morsel,
			row_limit: None,
			local_cancel: None,
			downstream_cancellation: None,
			deadline: None,
		}
	}

	/// The values were computed from the recipe at main 5c30f9c5, before ADR 0758 moved it here:
	/// BLAKE3 over the domain, the query id's bytes, the table id and the morsel, truncated and
	/// made nonzero.
	#[test]
	fn storage_scan_ids_keep_the_base_recipe() {
		assert_eq!(
			hex_trace_id(&trace_id_for_query(QueryId::from_u128(2))),
			"a903ed660a9f91c1eb1bea3728b7b0bd"
		);
		assert_eq!(
			hex_span_id(&storage_scan_span_id(&scan_request(None, None))),
			"48281331cdf4c7f0"
		);
		assert_eq!(
			hex_span_id(&storage_scan_span_id(&scan_request(
				None,
				Some((MorselId(3), 4))
			))),
			"aff45c6e81c78f0e"
		);
		assert_eq!(storage_scan_trace_context(&scan_request(None, None)), None);
		let context = storage_scan_trace_context(&scan_request(Some(PARENT), None))
			.expect("scan trace context");
		assert_eq!(context.trace_id, PARENT.trace_id);
		assert_eq!(hex_span_id(&context.span_id), "48281331cdf4c7f0");
	}

	struct CapturedSpan {
		target: &'static str,
		name: &'static str,
		fields: Vec<&'static str>,
		values: Vec<(&'static str, String)>,
	}

	struct Values(Vec<(&'static str, String)>);

	impl Visit for Values {
		fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
			self.0.push((field.name(), format!("{value:?}")));
		}
	}

	struct Capture(Arc<Mutex<Vec<CapturedSpan>>>);

	impl Subscriber for Capture {
		fn enabled(&self, _: &Metadata<'_>) -> bool {
			true
		}

		fn new_span(&self, attributes: &Attributes<'_>) -> Id {
			let mut values = Values(Vec::new());
			attributes.record(&mut values);
			let metadata = attributes.metadata();
			let mut spans = self.0.lock().expect("capture lock");
			spans.push(CapturedSpan {
				target: metadata.target(),
				name: metadata.name(),
				fields: metadata.fields().iter().map(|field| field.name()).collect(),
				values: values.0,
			});
			Id::from_u64(u64::try_from(spans.len()).expect("span count fits u64"))
		}

		fn record(&self, _: &Id, _: &Record<'_>) {}

		fn record_follows_from(&self, _: &Id, _: &Id) {}

		fn event(&self, _: &Event<'_>) {}

		fn enter(&self, _: &Id) {}

		fn exit(&self, _: &Id) {}
	}

	fn capture(request: &ScanRequest, enabled: bool) -> (bool, Vec<CapturedSpan>) {
		let spans = Arc::new(Mutex::new(Vec::new()));
		let is_none = tracing::subscriber::with_default(Capture(Arc::clone(&spans)), || {
			storage_scan_span_with_enabled(request, enabled).is_none()
		});
		let captured = std::mem::take(&mut *spans.lock().expect("capture lock"));
		(is_none, captured)
	}

	fn owned(values: &[(&'static str, &str)]) -> Vec<(&'static str, String)> {
		values
			.iter()
			.map(|(name, value)| (*name, (*value).to_owned()))
			.collect()
	}

	/// ADR 0758: the scan span keeps the target `tracing` derived for it in telemetry.rs, and
	/// its name, fields and values.
	#[test]
	fn storage_scan_span_keeps_the_telemetry_target_and_fields() {
		let (is_none, spans) = capture(&scan_request(Some(PARENT), None), true);
		assert!(!is_none);
		let [span] = spans.as_slice() else {
			panic!("one sampled scan span, got {}", spans.len());
		};
		assert_eq!(span.target, "toron::telemetry");
		assert_eq!(span.name, "toron.storage.scan");
		assert_eq!(
			span.fields,
			[
				"otel.trace_id",
				"otel.parent_span_id",
				"otel.span_id",
				"otel.sampled",
				"toron.error_class",
			]
		);
		assert_eq!(
			span.values,
			owned(&[
				("otel.trace_id", "11111111111111111111111111111111"),
				("otel.parent_span_id", "2222222222222222"),
				("otel.span_id", "48281331cdf4c7f0"),
				("otel.sampled", "true"),
			])
		);

		let (is_none, spans) = capture(&scan_request(None, None), true);
		assert!(!is_none);
		let [span] = spans.as_slice() else {
			panic!("one unsampled scan span, got {}", spans.len());
		};
		assert_eq!(span.target, "toron::telemetry");
		assert_eq!(span.name, "toron.storage.scan");
		assert_eq!(
			span.fields,
			[
				"otel.trace_id",
				"otel.span_id",
				"otel.sampled",
				"toron.error_class"
			]
		);
		assert_eq!(
			span.values,
			owned(&[
				("otel.trace_id", "a903ed660a9f91c1eb1bea3728b7b0bd"),
				("otel.span_id", "48281331cdf4c7f0"),
				("otel.sampled", "false"),
			])
		);

		for trace_context in [Some(PARENT), None] {
			let (is_none, spans) = capture(&scan_request(trace_context, None), false);
			assert!(is_none);
			assert!(spans.is_empty());
		}
	}
}
