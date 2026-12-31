use crate::exec::local;

use std::collections::HashMap;
use std::time::Instant;

use ahash::RandomState;
use arrow::array::{Array, ArrayRef, Int32Array, Int64Array};

use crate::error::ExecutionError;

use super::{
	InMemoryProbeProfile, JoinKey, JoinKeyPlan, JoinKind, JoinMatchResidual,
	append_join_matches_for_kind, append_unmatched_probe_row, join_key_bytes,
	join_key_bytes_null_safe,
};

/// One lookup key. Drop the encoding before its reservation. Larger keys
/// transfer their reservation on insertion.
pub(super) struct TemporaryKey {
	pub(super) key: JoinKey,
	pub(super) charge: local::memory::Charge,
}

impl TemporaryKey {
	pub(super) fn plain(key: JoinKey) -> Self {
		Self {
			key,
			charge: Default::default(),
		}
	}

	// Consume the key here so neither it nor its reservation can
	// survive into match expansion. The result may borrow the table.
	#[inline]
	pub(super) fn lookup<R>(self, get: impl FnOnce(&JoinKey) -> R) -> R {
		get(&self.key)
	}

	pub(super) fn retain(
		&mut self,
		destination: &mut local::memory::Charge,
		site: &'static str,
	) -> Result<(), ExecutionError> {
		if let JoinKey::Generic(bytes) = &self.key {
			if self.charge.active() {
				destination.merge(std::mem::take(&mut self.charge));
			} else {
				destination.add(bytes.capacity(), site)?;
			}
		}
		Ok(())
	}

	pub(super) fn encoded(&self) -> &[u8] {
		let JoinKey::Generic(bytes) = &self.key else {
			unreachable!("encoded lookup needs a generic key")
		};
		bytes
	}
}

#[inline]
pub(super) fn temporary_key(
	plan: JoinKeyPlan,
	arrays: &[ArrayRef],
	row: usize,
	safe: bool,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<TemporaryKey>, ExecutionError> {
	if cancel.is_none() || plan != JoinKeyPlan::Generic {
		return Ok(join_key_at(plan, arrays, row, safe)?.map(TemporaryKey::plain));
	}
	let Some(width) = super::spill::local_key_width(arrays, row, !safe)? else {
		return Ok(None);
	};
	const SITE: &str = "temporary join key";
	// Even upgrading the weak ledger handle is unnecessary on small hits.
	let reserve =
		|bytes| local::memory::Memory(local::ledger(cancel).as_ref()).reserve::<u8>(bytes, SITE);
	let mut charge = if width > crate::exec::aggregate::TEMPORARY_COPY_LIMIT {
		reserve(width)?
	} else {
		Default::default()
	};
	let mut bytes = Vec::new();
	bytes
		.try_reserve_exact(width)
		.map_err(|error| ExecutionError::Kernel {
			message: error.to_string(),
		})?;
	if bytes.capacity() != width && bytes.capacity() > crate::exec::aggregate::TEMPORARY_COPY_LIMIT
	{
		if charge.active() {
			charge.resize(bytes.capacity(), SITE)?;
		} else {
			charge = reserve(bytes.capacity())?;
		}
	}
	for array in arrays {
		crate::exec::encode_partition_key_value(array.as_ref(), row, &mut bytes)?;
	}
	debug_assert_eq!(bytes.len(), width);
	Ok(Some(TemporaryKey {
		key: JoinKey::Generic(bytes),
		charge,
	}))
}

pub(in crate::exec) fn join_key_at(
	join_key_plan: JoinKeyPlan,
	key_arrays: &[ArrayRef],
	row: usize,
	null_safe_keys: bool,
) -> Result<Option<JoinKey>, ExecutionError> {
	Ok(match join_key_plan {
		JoinKeyPlan::Int32 => {
			let values = single_join_key_array::<Int32Array>(key_arrays, "Int32")?;
			if values.is_null(row) {
				None
			} else {
				Some(JoinKey::Int32(values.value(row)))
			}
		}

		JoinKeyPlan::Int64 => {
			let values = single_join_key_array::<Int64Array>(key_arrays, "Int64")?;
			if values.is_null(row) {
				None
			} else {
				Some(JoinKey::Int64(values.value(row)))
			}
		}

		JoinKeyPlan::Generic if null_safe_keys => {
			Some(JoinKey::Generic(join_key_bytes_null_safe(key_arrays, row)?))
		}

		JoinKeyPlan::Generic => join_key_bytes(key_arrays, row)?.map(JoinKey::Generic),
	})
}

/// ADR 497: drive one primitive-key probe arm through the staged batch window
/// (or the historical one-key-at-a-time lookup under the ablation), leaving
/// per-row match handling identical to the scalar loop it replaces.
pub(super) fn probe_primitive_key_rows<'table, K: Copy>(
	kind: JoinKind,
	rows: usize,
	key_at: impl Fn(usize) -> Option<K>,
	lookup_scalar: impl Fn(K) -> Option<&'table BuildRowList>,
	lookup_window: impl Fn(&[Option<K>], &mut Vec<Option<&'table BuildRowList>>),
	matched_build_rows: &mut Option<Vec<u64>>,
	selection: &mut crate::exec::join::Selection,
	residual: &mut JoinMatchResidual,
	mut profile: Option<&mut InMemoryProbeProfile>,
	cancel: Option<&local::LocalCancel>,
) -> Result<(), ExecutionError> {
	local::check(cancel)?;
	let batched = batched_probe_prefetch_enabled();
	let window = if batched { PROBE_BATCH_WINDOW } else { 1 };
	let mut window_keys = Vec::with_capacity(window);
	let mut window_lookups = Vec::with_capacity(window);
	let mut row = 0usize;
	while row < rows {
		local::check(cancel)?;
		let end = (row + window).min(rows);
		window_lookups.clear();
		let scalar_key = (!batched).then(|| key_at(row));
		if batched {
			window_keys.clear();
			window_keys.extend((row..end).map(&key_at));
		}

		if let Some(profile) = profile.as_deref_mut() {
			let keys = if batched {
				window_keys.iter().filter(|key| key.is_some()).count()
			} else {
				usize::from(scalar_key.flatten().is_some())
			};
			profile.record_lookup_window(keys);
		}

		let lookup_started = profile.as_ref().map(|_| Instant::now());
		if batched {
			lookup_window(&window_keys, &mut window_lookups);
		} else {
			window_lookups.push(scalar_key.flatten().and_then(&lookup_scalar));
		}

		if let (Some(profile), Some(started)) = (profile.as_deref_mut(), lookup_started) {
			profile.record_lookup_duration(started.elapsed());
		}

		let match_started = profile.as_ref().map(|_| Instant::now());
		for (offset, lookup) in window_lookups.iter().enumerate() {
			let row = row + offset;
			let matched = if let Some(matches) = lookup {
				append_join_matches_for_kind(
					kind,
					row,
					matches.rows(),
					matched_build_rows.as_deref_mut(),
					selection,
					residual,
					cancel,
				)?
			} else {
				false
			};
			if !matched {
				append_unmatched_probe_row(kind, row, selection)?;
			}
		}

		if let (Some(profile), Some(started)) = (profile.as_deref_mut(), match_started) {
			profile.record_match_expand_duration(started.elapsed());
		}

		row = end;
	}

	Ok(())
}

pub(in crate::exec) fn single_join_key_array<'a, T: 'static>(
	key_arrays: &'a [ArrayRef],
	label: &'static str,
) -> Result<&'a T, ExecutionError> {
	key_arrays[0]
		.as_any()
		.downcast_ref::<T>()
		.ok_or_else(|| ExecutionError::InvalidExpression {
			message: format!("join key array is not {label}"),
		})
}

#[inline(always)]
pub(in crate::exec) fn insert_join_build_row(
	build_rows: &mut JoinBuildRows,
	key: JoinKey,
	row: u32,
) {
	build_rows.insert(key, row);
}

#[derive(Debug, Clone)]
pub(in crate::exec) struct BuildRowList {
	first: u32,
	overflow: BuildRowOverflow,
}

/// ADR 621: how a `Generic` in-memory build stores its keys. `Owned` keeps one heap `Vec<u8>` per
/// entry (`JoinKey::Generic`); `Inline` stores an eligible build's keys in a fixed 32-byte array
/// (Generic, not null-safe, every key column fixed-width, at most 32 encoded bytes). The probe is
/// unchanged under both, and the hash input is the same.
// A `const` token builds with one variant constructed; the other is the measured alternative.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::exec) enum GenericBuildKeyStorage {
	Owned,
	Inline,
}

pub(in crate::exec) const GENERIC_BUILD_KEY_STORAGE: GenericBuildKeyStorage =
	GenericBuildKeyStorage::Inline;

/// The widest encoded key stored inline.
pub(in crate::exec) const INLINE_JOIN_KEY_BYTES: usize = 32;

/// An encoded `Generic` key stored inline. Equality compares only `len` and `bytes[..len]`; every
/// constructor zero-fills the unused tail. `Hash` feeds exactly what `JoinKey::Generic`'s derived
/// `Hash` feeds: the `Generic` discriminant, then the byte slice as a `Vec<u8>` hashes it.
#[derive(Clone, Copy)]
pub(in crate::exec) struct InlineJoinKey {
	len: u8,
	bytes: [u8; INLINE_JOIN_KEY_BYTES],
}

impl InlineJoinKey {
	pub(in crate::exec) fn from_slice(encoded: &[u8]) -> Option<Self> {
		if encoded.len() > INLINE_JOIN_KEY_BYTES {
			return None;
		}
		let mut bytes = [0u8; INLINE_JOIN_KEY_BYTES];
		bytes[..encoded.len()].copy_from_slice(encoded);
		Some(Self {
			len: encoded.len() as u8,
			bytes,
		})
	}

	pub(in crate::exec) fn as_slice(&self) -> &[u8] {
		&self.bytes[..usize::from(self.len)]
	}
}

impl PartialEq for InlineJoinKey {
	fn eq(&self, other: &Self) -> bool {
		self.len == other.len && self.as_slice() == other.as_slice()
	}
}

impl Eq for InlineJoinKey {}

impl std::hash::Hash for InlineJoinKey {
	fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
		std::mem::discriminant(&JoinKey::Generic(Vec::new())).hash(state);
		<[u8] as std::hash::Hash>::hash(self.as_slice(), state);
	}
}

impl std::fmt::Debug for InlineJoinKey {
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		formatter
			.debug_tuple("InlineJoinKey")
			.field(&self.as_slice())
			.finish()
	}
}

/// Whether a build's keys qualify for inline storage: not null-safe, every key column fixed-width
/// under the encoder, and a total encoded width of at most [`INLINE_JOIN_KEY_BYTES`].
pub(in crate::exec) fn generic_inline_eligible(
	key_arrays: &[ArrayRef],
	null_safe_keys: bool,
) -> bool {
	if null_safe_keys || key_arrays.is_empty() {
		return false;
	}
	let mut total = 0usize;
	for array in key_arrays {
		let Some(width) = crate::exec::encoded_join_key_width(array.data_type()) else {
			return false;
		};
		total = total.saturating_add(width);
	}
	total <= INLINE_JOIN_KEY_BYTES
}

pub(in crate::exec) fn new_join_build_rows(capacity: usize) -> JoinBuildRows {
	JoinBuildRows::new_hash(capacity)
}

// Executor-internal join maps are private, per-task structures, but their keys still come from
// table data. Use a per-map keyed fast hasher here rather than a fixed hash function.
// The random hash seed is safe for determinism: join output is emitted in probe-row order,
// never by iterating the build map.
pub(in crate::exec) fn new_int64_join_build_rows(capacity: usize) -> JoinBuildRows {
	JoinBuildRows::new_int64(capacity)
}

pub(in crate::exec) fn new_int32_join_build_rows(capacity: usize) -> JoinBuildRows {
	JoinBuildRows::new_int32(capacity)
}

pub(in crate::exec) struct JoinBuildRows {
	charge: local::memory::Charge,
	inner: JoinBuildRowsInner,
	inline_eligible: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct JoinBuildProfileShape {
	pub(super) representation: &'static str,
	pub(super) distinct_keys: u64,
	pub(super) entry_capacity: u64,
	pub(super) bucket_capacity: u64,
	pub(super) index_accounted_bytes: u64,
}

enum JoinBuildRowsInner {
	Hash(HashMap<JoinKey, BuildRowList, RandomState>),
	InlineGeneric(HashMap<InlineJoinKey, BuildRowList, RandomState>),
	Int32(PrimitiveBuildTable<i32>),
	Int64(PrimitiveBuildTable<i64>),
}

struct PrimitiveBuildTable<K> {
	buckets: Vec<usize>,
	entries: Vec<PrimitiveBuildEntry<K>>,
	hasher: RandomState,
}

struct PrimitiveBuildEntry<K> {
	key: K,
	rows: BuildRowList,
}

const EMPTY_PRIMITIVE_BUCKET: usize = usize::MAX;

/// ADR 497: how many probe keys are staged together so their bucket/entry
/// loads are in flight concurrently instead of each probe paying its two
/// dependent misses serially.
pub(in crate::exec) const PROBE_BATCH_WINDOW: usize = 64;

const BATCHED_PROBE_PREFETCH_ENV: &str = "TORON_BATCHED_PROBE_PREFETCH";

pub(super) fn batched_probe_prefetch_enabled_from_env(value: Option<&str>) -> bool {
	!matches!(value, Some("0"))
}

/// ADR 497 ablation: `=0` restores the one-key-at-a-time probe. Default on.
pub(super) fn batched_probe_prefetch_enabled() -> bool {
	static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
	*ENABLED.get_or_init(|| {
		batched_probe_prefetch_enabled_from_env(
			std::env::var(BATCHED_PROBE_PREFETCH_ENV).ok().as_deref(),
		)
	})
}

const BATCHED_BUILD_PREFETCH_ENV: &str = "TORON_BATCHED_BUILD_PREFETCH";

pub(super) fn batched_build_prefetch_enabled_from_env(value: Option<&str>) -> bool {
	!matches!(value, Some("0"))
}

/// ADR 503 ablation: `=0` restores the one-key-at-a-time insert. Default on.
pub(super) fn batched_build_prefetch_enabled() -> bool {
	static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
	*ENABLED.get_or_init(|| {
		batched_build_prefetch_enabled_from_env(
			std::env::var(BATCHED_BUILD_PREFETCH_ENV).ok().as_deref(),
		)
	})
}

/// How a primitive build feeds its keys to the table: staged through a prefetch window, or one key
/// at a time. Passed into the driver rather than read inside it because the environment answer is
/// latched in a `OnceLock` — a process can only ever observe one arm, which would leave the ablation
/// path permanently unexercisable from a test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::exec) enum BuildInsertMode {
	Windowed,
	Scalar,
}

impl BuildInsertMode {
	/// How many keys are staged before a flush. `Scalar` is window 1, which is what makes it the
	/// true one-key-at-a-time path rather than a smaller batch.
	fn window(self) -> usize {
		match self {
			BuildInsertMode::Windowed => PROBE_BATCH_WINDOW,
			BuildInsertMode::Scalar => 1,
		}
	}
}

/// The mode production runs in, from the latched ablation env.
pub(in crate::exec) fn build_insert_mode() -> BuildInsertMode {
	if batched_build_prefetch_enabled() {
		BuildInsertMode::Windowed
	} else {
		BuildInsertMode::Scalar
	}
}

/// Best-effort prefetch of the cache line holding `value`. Additive over the
/// batching itself; on non-x86_64 targets the staged loads alone provide the
/// memory-level parallelism and results are byte-identical.
#[inline(always)]
fn prefetch_read<T>(value: *const T) {
	#[cfg(target_arch = "x86_64")]
	// SAFETY: prefetch is a hint; it has no effect on program semantics and
	// tolerates any address.
	unsafe {
		core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_T0 }>(value as *const i8);
	}
	#[cfg(not(target_arch = "x86_64"))]
	let _ = value;
}

/// ADR 503: windows primitive build keys through the batched-prefetch insert, mirroring
/// `probe_primitive_key_rows`. `TORON_BATCHED_BUILD_PREFETCH=0` (window=1, scalar insert)
/// restores the true one-key-at-a-time path. Returns `Ok(None)` on the memory bail so the
/// caller can propagate it.
pub(in crate::exec) fn build_primitive_key_rows<K: Copy>(
	build_rows: &mut JoinBuildRows,
	rows: usize,
	memory_cap: u64,
	left_key_arrays: &[ArrayRef],
	inserted_rows: &mut usize,
	mode: BuildInsertMode,
	key_at: impl Fn(usize) -> Option<K>,
	insert_window: impl Fn(&mut JoinBuildRows, &[K], &[u32]),
	insert_scalar: impl Fn(&mut JoinBuildRows, K, u32),
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<()>, ExecutionError> {
	local::check(cancel)?;
	let window = mode.window();
	let mut key_window: Vec<K> = Vec::with_capacity(window);
	let mut row_window: Vec<u32> = Vec::with_capacity(window);
	let flush = |build_rows: &mut JoinBuildRows, keys: &[K], row_ids: &[u32]| match mode {
		BuildInsertMode::Windowed => insert_window(build_rows, keys, row_ids),
		BuildInsertMode::Scalar => insert_scalar(build_rows, keys[0], row_ids[0]),
	};
	for row in 0..rows {
		local::check_row(cancel, row)?;

		let Some(key) = key_at(row) else {
			continue;
		};
		if !super::join_build_memory_fits(
			left_key_arrays,
			inserted_rows.saturating_add(1),
			memory_cap,
		) {
			// The pending (un-flushed) window is intentionally dropped: every caller discards the
			// partial table on `None` (build_in_memory_join_rows → streaming.rs `let Some(..) else`
			// fallbacks), so the counted-but-uninserted rows are never observed.
			return Ok(None);
		}
		key_window.push(key);
		row_window.push(super::join_build_row_index(row)?);
		*inserted_rows = inserted_rows.saturating_add(1);
		if key_window.len() == window {
			flush(build_rows, &key_window, &row_window);
			key_window.clear();
			row_window.clear();
		}
	}
	// The tail is only ever non-empty in `Windowed` mode — `Scalar` flushes on every key — but it
	// dispatches on the mode anyway so there is exactly one notion of "flush" in this driver.
	if !key_window.is_empty() {
		flush(build_rows, &key_window, &row_window);
	}
	Ok(Some(()))
}

pub(super) fn try_build_in_memory_join_rows(
	join_key_plan: JoinKeyPlan,
	left_key_arrays: &[ArrayRef],
	rows: usize,
	memory_cap: u64,
	null_safe_keys: bool,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<JoinBuildRows>, ExecutionError> {
	let result = build_in_memory_join_rows(
		join_key_plan,
		left_key_arrays,
		rows,
		memory_cap,
		null_safe_keys,
		cancel,
	);
	if local::ledger(cancel).is_some() {
		return local::memory::optional(result).map(Option::flatten);
	}
	result
}

pub(in crate::exec) fn build_in_memory_join_rows(
	join_key_plan: JoinKeyPlan,
	left_key_arrays: &[ArrayRef],
	rows: usize,
	memory_cap: u64,
	null_safe_keys: bool,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<JoinBuildRows>, ExecutionError> {
	local::check(cancel)?;
	build_in_memory_join_rows_with_insert_mode(
		join_key_plan,
		left_key_arrays,
		rows,
		memory_cap,
		null_safe_keys,
		build_insert_mode(),
		cancel,
	)
}

/// The build with its insert mode named by the caller. Production goes through
/// [`build_in_memory_join_rows`], which supplies the latched ablation answer; naming the mode here
/// is what lets a test drive both arms of ADR 503 in one process and compare their tables.
pub(in crate::exec) fn build_in_memory_join_rows_with_insert_mode(
	join_key_plan: JoinKeyPlan,
	left_key_arrays: &[ArrayRef],
	rows: usize,
	memory_cap: u64,
	null_safe_keys: bool,
	insert_mode: BuildInsertMode,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<JoinBuildRows>, ExecutionError> {
	local::check(cancel)?;
	build_in_memory_join_rows_with_storage_with_cancel(
		join_key_plan,
		left_key_arrays,
		rows,
		memory_cap,
		null_safe_keys,
		insert_mode,
		GENERIC_BUILD_KEY_STORAGE,
		cancel,
	)
}

/// ADR 621: the build with the `Generic` key storage named by the caller, so a test can build both
/// forms in one process. Production goes through the latched token above.
#[cfg(test)]
pub(in crate::exec) fn build_in_memory_join_rows_with_storage(
	join_key_plan: JoinKeyPlan,
	left_key_arrays: &[ArrayRef],
	rows: usize,
	memory_cap: u64,
	null_safe_keys: bool,
	insert_mode: BuildInsertMode,
	storage: GenericBuildKeyStorage,
) -> Result<Option<JoinBuildRows>, ExecutionError> {
	build_in_memory_join_rows_with_storage_with_cancel(
		join_key_plan,
		left_key_arrays,
		rows,
		memory_cap,
		null_safe_keys,
		insert_mode,
		storage,
		None,
	)
}

pub(in crate::exec) fn build_in_memory_join_rows_with_storage_with_cancel(
	join_key_plan: JoinKeyPlan,
	left_key_arrays: &[ArrayRef],
	rows: usize,
	memory_cap: u64,
	null_safe_keys: bool,
	insert_mode: BuildInsertMode,
	storage: GenericBuildKeyStorage,
	cancel: Option<&local::LocalCancel>,
) -> Result<Option<JoinBuildRows>, ExecutionError> {
	local::check(cancel)?;
	let inline_eligible = matches!(join_key_plan, JoinKeyPlan::Generic)
		&& generic_inline_eligible(left_key_arrays, null_safe_keys);
	let inline = inline_eligible && storage == GenericBuildKeyStorage::Inline;
	let owner = local::ledger(cancel);
	let memory = local::memory::Memory(owner.as_ref());
	let mut charge = if owner.is_some() {
		let fixed = match (join_key_plan, null_safe_keys) {
			(JoinKeyPlan::Int32, false) => primitive_build_bytes::<i32>(rows),
			(JoinKeyPlan::Int64, false) => primitive_build_bytes::<i64>(rows),
			_ if inline => rows.saturating_mul(size_of::<(InlineJoinKey, BuildRowList)>() + 16),
			_ => rows.saturating_mul(size_of::<(JoinKey, BuildRowList)>() + 16),
		};
		memory.reserve::<u8>(fixed, "join build table")?
	} else {
		local::memory::Charge::default()
	};
	let mut build_rows = if charge.active() {
		let allocation = |e: std::collections::TryReserveError| ExecutionError::Kernel {
			message: e.to_string(),
		};
		let inner = match (join_key_plan, null_safe_keys) {
			(JoinKeyPlan::Int32, false) => {
				JoinBuildRowsInner::Int32(PrimitiveBuildTable::try_with_capacity(rows)?)
			}
			(JoinKeyPlan::Int64, false) => {
				JoinBuildRowsInner::Int64(PrimitiveBuildTable::try_with_capacity(rows)?)
			}
			_ if inline => {
				let mut map = HashMap::with_hasher(RandomState::new());
				map.try_reserve(rows).map_err(allocation)?;
				JoinBuildRowsInner::InlineGeneric(map)
			}
			_ => {
				let mut map = HashMap::with_hasher(RandomState::new());
				map.try_reserve(rows).map_err(allocation)?;
				JoinBuildRowsInner::Hash(map)
			}
		};
		JoinBuildRows {
			inner,
			charge: Default::default(),
			inline_eligible,
		}
	} else {
		match (join_key_plan, null_safe_keys) {
			(JoinKeyPlan::Int32, false) => new_int32_join_build_rows(rows),
			(JoinKeyPlan::Int64, false) => new_int64_join_build_rows(rows),
			_ if inline => JoinBuildRows::new_inline_generic(rows),
			_ => new_join_build_rows(rows),
		}
	};
	build_rows.inline_eligible = inline_eligible;
	if charge.active() {
		charge.set(build_rows.accounted_bytes(), "join build table")?;
		build_rows.charge = charge;
		let window = if inline || null_safe_keys || join_key_plan == JoinKeyPlan::Generic {
			1
		} else {
			insert_mode.window()
		};
		for first in (0..rows).step_by(window) {
			let mut staged: [Option<TemporaryKey>; PROBE_BATCH_WINDOW] =
				std::array::from_fn(|_| None);
			let count = window.min(rows - first);
			for (offset, slot) in staged[..count].iter_mut().enumerate() {
				let row = first + offset;
				local::check_row(cancel, row)?;
				*slot = temporary_key(join_key_plan, left_key_arrays, row, null_safe_keys, cancel)?;
				if window > 1 {
					match (&build_rows.inner, slot.as_ref().map(|k| &k.key)) {
						(JoinBuildRowsInner::Int32(t), Some(JoinKey::Int32(k))) => {
							prefetch_read(&t.buckets[t.bucket_for_key(*k)])
						}
						(JoinBuildRowsInner::Int64(t), Some(JoinKey::Int64(k))) => {
							prefetch_read(&t.buckets[t.bucket_for_key(*k)])
						}
						_ => {}
					}
				}
			}
			for (offset, key) in staged[..count].iter_mut().enumerate() {
				if let Some(key) = key.take() {
					build_rows
						.insert_retained(key, super::join_build_row_index(first + offset)?)?;
				}
			}
		}
		return Ok(Some(build_rows));
	}
	let mut inserted_rows = 0usize;

	match join_key_plan {
		JoinKeyPlan::Int32 => {
			let values = super::single_join_key_array::<Int32Array>(left_key_arrays, "Int32")?;
			if build_primitive_key_rows(
				&mut build_rows,
				rows,
				memory_cap,
				left_key_arrays,
				&mut inserted_rows,
				insert_mode,
				|row| (!values.is_null(row)).then(|| values.value(row)),
				|build_rows, keys, rows| build_rows.insert_int32_batch(keys, rows),
				|build_rows, key, row| {
					super::insert_join_build_row(build_rows, JoinKey::Int32(key), row)
				},
				cancel,
			)?
			.is_none()
			{
				return Ok(None);
			}
		}
		JoinKeyPlan::Int64 => {
			let values = super::single_join_key_array::<Int64Array>(left_key_arrays, "Int64")?;
			if build_primitive_key_rows(
				&mut build_rows,
				rows,
				memory_cap,
				left_key_arrays,
				&mut inserted_rows,
				insert_mode,
				|row| (!values.is_null(row)).then(|| values.value(row)),
				|build_rows, keys, rows| build_rows.insert_int64_batch(keys, rows),
				|build_rows, key, row| {
					super::insert_join_build_row(build_rows, JoinKey::Int64(key), row)
				},
				cancel,
			)?
			.is_none()
			{
				return Ok(None);
			}
		}
		JoinKeyPlan::Generic if inline => {
			// The production per-column encoding into one reused buffer, then copied inline. A null
			// key column skips the row, exactly as `join_key_bytes` does for a non-null-safe build.
			let mut scratch = Vec::with_capacity(INLINE_JOIN_KEY_BYTES);
			'rows: for row in 0..rows {
				local::check_row(cancel, row)?;

				scratch.clear();
				for array in left_key_arrays {
					if array.is_null(row) {
						continue 'rows;
					}
					crate::exec::encode_partition_key_value(array.as_ref(), row, &mut scratch)?;
				}
				let Some(key) = InlineJoinKey::from_slice(&scratch) else {
					return Err(ExecutionError::Kernel {
						message: format!(
							"inline join key of {} bytes exceeds {INLINE_JOIN_KEY_BYTES}",
							scratch.len()
						),
					});
				};
				if !super::join_build_memory_fits(
					left_key_arrays,
					inserted_rows.saturating_add(1),
					memory_cap,
				) {
					return Ok(None);
				}
				build_rows.insert_inline(key, super::join_build_row_index(row)?);
				inserted_rows = inserted_rows.saturating_add(1);
			}
		}
		JoinKeyPlan::Generic => {
			for row in 0..rows {
				local::check_row(cancel, row)?;

				let key = if null_safe_keys {
					super::join_key_bytes_null_safe(left_key_arrays, row)?
				} else {
					let Some(key) = super::join_key_bytes(left_key_arrays, row)? else {
						continue;
					};
					key
				};
				if !super::join_build_memory_fits(
					left_key_arrays,
					inserted_rows.saturating_add(1),
					memory_cap,
				) {
					return Ok(None);
				}
				super::insert_join_build_row(
					&mut build_rows,
					JoinKey::Generic(key),
					super::join_build_row_index(row)?,
				);
				inserted_rows = inserted_rows.saturating_add(1);
			}
		}
	}

	Ok(Some(build_rows))
}

fn primitive_build_bytes<K>(rows: usize) -> usize {
	let buckets = rows
		.checked_mul(2)
		.and_then(usize::checked_next_power_of_two)
		.unwrap_or(usize::MAX);
	rows.saturating_mul(size_of::<PrimitiveBuildEntry<K>>())
		.saturating_add(buckets.saturating_mul(size_of::<usize>()))
}

impl JoinBuildRows {
	// The outer table is sized for every input row. A hit can grow only its
	// duplicate list. A miss can acquire only an owned generic key.
	fn insert_retained(&mut self, mut fresh: TemporaryKey, row: u32) -> Result<(), ExecutionError> {
		let list = match (&mut self.inner, &fresh.key) {
			(JoinBuildRowsInner::Int32(t), JoinKey::Int32(k)) => t.list_mut(*k),
			(JoinBuildRowsInner::Int64(t), JoinKey::Int64(k)) => t.list_mut(*k),
			(JoinBuildRowsInner::Hash(t), key) => t.get_mut(key),
			(JoinBuildRowsInner::InlineGeneric(t), JoinKey::Generic(key)) => {
				InlineJoinKey::from_slice(key).and_then(|k| t.get_mut(&k))
			}
			_ => None,
		};
		let Some(list) = list else {
			if matches!(self.inner, JoinBuildRowsInner::Hash(_)) {
				fresh.retain(&mut self.charge, "join key")?;
			}
			self.insert(fresh.key, row);
			return Ok(());
		};
		// This duplicate no longer participates in the lookup. Release it
		// before old and new row buffers overlap.
		drop(fresh);
		let growth = match &list.overflow {
			BuildRowOverflow::Inline { len, .. }
				if usize::from(*len) == BUILD_ROW_INLINE_OVERFLOW_CAP =>
			{
				Some((0, 2 * BUILD_ROW_INLINE_OVERFLOW_CAP))
			}
			BuildRowOverflow::Heap(rows) if rows.len() == rows.capacity() => {
				Some((rows.capacity(), rows.capacity().saturating_mul(2)))
			}
			_ => None,
		};
		if let Some((old, new)) = growth {
			let mut pending = self
				.charge
				.memory()
				.reserve::<u32>(new, "join duplicates")?;
			let mut heap = Vec::new();
			heap.try_reserve_exact(new)
				.map_err(|error| ExecutionError::Kernel {
					message: error.to_string(),
				})?;
			pending.resize(
				heap.capacity().saturating_mul(size_of::<u32>()),
				"join duplicates",
			)?;
			heap.extend(list.rows().skip(1));
			heap.push(row);
			list.overflow = BuildRowOverflow::Heap(heap);
			self.charge.merge(pending);
			self.charge.release(old * size_of::<u32>());
		} else {
			list.push(row);
		}
		Ok(())
	}

	fn new_hash(capacity: usize) -> Self {
		Self {
			charge: local::memory::Charge::default(),
			inner: JoinBuildRowsInner::Hash(HashMap::with_capacity_and_hasher(
				capacity,
				RandomState::new(),
			)),
			inline_eligible: false,
		}
	}

	fn new_inline_generic(capacity: usize) -> Self {
		Self {
			charge: local::memory::Charge::default(),
			inner: JoinBuildRowsInner::InlineGeneric(HashMap::with_capacity_and_hasher(
				capacity,
				RandomState::new(),
			)),
			inline_eligible: true,
		}
	}

	fn new_int32(capacity: usize) -> Self {
		Self {
			charge: local::memory::Charge::default(),
			inner: JoinBuildRowsInner::Int32(PrimitiveBuildTable::with_capacity(capacity)),
			inline_eligible: false,
		}
	}

	fn new_int64(capacity: usize) -> Self {
		Self {
			charge: local::memory::Charge::default(),
			inner: JoinBuildRowsInner::Int64(PrimitiveBuildTable::with_capacity(capacity)),
			inline_eligible: false,
		}
	}

	/// ADR 621: whether this build's keys qualified for inline storage (reported by the profile).
	pub(in crate::exec) fn inline_eligible(&self) -> bool {
		self.inline_eligible
	}

	fn insert_inline(&mut self, key: InlineJoinKey, row: u32) {
		match &mut self.inner {
			JoinBuildRowsInner::InlineGeneric(rows) => match rows.entry(key) {
				std::collections::hash_map::Entry::Occupied(mut entry) => {
					entry.get_mut().push(row);
				}
				std::collections::hash_map::Entry::Vacant(entry) => {
					entry.insert(BuildRowList::new(row));
				}
			},
			_ => panic!("inline key inserted into a non-inline join build table"),
		}
	}

	pub(in crate::exec) fn insert(&mut self, key: JoinKey, row: u32) {
		match (&mut self.inner, key) {
			(JoinBuildRowsInner::Int32(table), JoinKey::Int32(key)) => {
				table.insert(key, row);
			}
			(JoinBuildRowsInner::Int64(table), JoinKey::Int64(key)) => {
				table.insert(key, row);
			}
			(JoinBuildRowsInner::Hash(rows), key) => match rows.entry(key) {
				std::collections::hash_map::Entry::Occupied(mut entry) => {
					entry.get_mut().push(row);
				}
				std::collections::hash_map::Entry::Vacant(entry) => {
					entry.insert(BuildRowList::new(row));
				}
			},
			(JoinBuildRowsInner::Int32(_), key) => {
				panic!("non-Int32 key inserted into Int32 join build table: {key:?}");
			}
			(JoinBuildRowsInner::Int64(_), key) => {
				panic!("non-Int64 key inserted into Int64 join build table: {key:?}");
			}
			(JoinBuildRowsInner::InlineGeneric(_), JoinKey::Generic(bytes)) => {
				let key = InlineJoinKey::from_slice(&bytes)
					.expect("an inline join build table holds keys of at most 32 bytes");
				self.insert_inline(key, row);
			}
			(JoinBuildRowsInner::InlineGeneric(_), key) => {
				panic!("non-Generic key inserted into inline Generic join build table: {key:?}");
			}
		}
	}

	pub(in crate::exec) fn get(&self, key: &JoinKey) -> Option<&BuildRowList> {
		match (&self.inner, key) {
			(JoinBuildRowsInner::Int32(table), JoinKey::Int32(key)) => table.get(*key),
			(JoinBuildRowsInner::Int64(table), JoinKey::Int64(key)) => table.get(*key),
			(JoinBuildRowsInner::Hash(rows), key) => rows.get(key),
			// The probe's key bytes are already allocated; a stack key adapts them to the table.
			(JoinBuildRowsInner::InlineGeneric(rows), JoinKey::Generic(bytes)) => {
				InlineJoinKey::from_slice(bytes).and_then(|key| rows.get(&key))
			}
			(
				JoinBuildRowsInner::Int32(_)
				| JoinBuildRowsInner::Int64(_)
				| JoinBuildRowsInner::InlineGeneric(_),
				_,
			) => None,
		}
	}

	pub(in crate::exec) fn get_int32(&self, key: i32) -> Option<&BuildRowList> {
		match &self.inner {
			JoinBuildRowsInner::Int32(table) => table.get(key),
			JoinBuildRowsInner::Hash(rows) => rows.get(&JoinKey::Int32(key)),
			JoinBuildRowsInner::Int64(_) | JoinBuildRowsInner::InlineGeneric(_) => None,
		}
	}

	pub(in crate::exec) fn get_int64(&self, key: i64) -> Option<&BuildRowList> {
		match &self.inner {
			JoinBuildRowsInner::Int64(table) => table.get(key),
			JoinBuildRowsInner::Hash(rows) => rows.get(&JoinKey::Int64(key)),
			JoinBuildRowsInner::Int32(_) | JoinBuildRowsInner::InlineGeneric(_) => None,
		}
	}

	/// ADR 497: batched Int64 probe window (≤ [`PROBE_BATCH_WINDOW`] keys).
	/// Falls back to per-key lookups on non-Int64 tables.
	pub(in crate::exec) fn get_int64_batch<'table>(
		&'table self,
		keys: &[Option<i64>],
		out: &mut Vec<Option<&'table BuildRowList>>,
	) {
		match &self.inner {
			JoinBuildRowsInner::Int64(table) => table.get_batch(keys, out),
			_ => out.extend(
				keys.iter()
					.map(|key| key.and_then(|key| self.get_int64(key))),
			),
		}
	}

	/// ADR 497: batched Int32 probe window (≤ [`PROBE_BATCH_WINDOW`] keys).
	pub(in crate::exec) fn get_int32_batch<'table>(
		&'table self,
		keys: &[Option<i32>],
		out: &mut Vec<Option<&'table BuildRowList>>,
	) {
		match &self.inner {
			JoinBuildRowsInner::Int32(table) => table.get_batch(keys, out),
			_ => out.extend(
				keys.iter()
					.map(|key| key.and_then(|key| self.get_int32(key))),
			),
		}
	}

	/// ADR 503: batched Int64 insert window. Per-key insert on non-Int64 tables.
	pub(in crate::exec) fn insert_int64_batch(&mut self, keys: &[i64], rows: &[u32]) {
		if let JoinBuildRowsInner::Int64(table) = &mut self.inner {
			table.insert_batch(keys, rows);
		} else {
			for (key, row) in keys.iter().zip(rows) {
				self.insert(JoinKey::Int64(*key), *row);
			}
		}
	}

	/// ADR 503: batched Int32 insert window. Per-key insert on non-Int32 tables.
	pub(in crate::exec) fn insert_int32_batch(&mut self, keys: &[i32], rows: &[u32]) {
		if let JoinBuildRowsInner::Int32(table) = &mut self.inner {
			table.insert_batch(keys, rows);
		} else {
			for (key, row) in keys.iter().zip(rows) {
				self.insert(JoinKey::Int32(*key), *row);
			}
		}
	}

	pub(in crate::exec) fn values(&self) -> Box<dyn Iterator<Item = &BuildRowList> + '_> {
		match &self.inner {
			JoinBuildRowsInner::Hash(rows) => Box::new(rows.values()),
			JoinBuildRowsInner::InlineGeneric(rows) => Box::new(rows.values()),
			JoinBuildRowsInner::Int32(table) => Box::new(table.values()),
			JoinBuildRowsInner::Int64(table) => Box::new(table.values()),
		}
	}

	pub(in crate::exec) fn len(&self) -> usize {
		match &self.inner {
			JoinBuildRowsInner::Hash(rows) => rows.len(),
			JoinBuildRowsInner::InlineGeneric(rows) => rows.len(),
			JoinBuildRowsInner::Int32(table) => table.len(),
			JoinBuildRowsInner::Int64(table) => table.len(),
		}
	}

	pub(in crate::exec) fn accounted_bytes(&self) -> u64 {
		match &self.inner {
			JoinBuildRowsInner::Hash(rows) => {
				let buckets = rows.capacity().saturating_mul(
					std::mem::size_of::<(JoinKey, BuildRowList)>().saturating_add(16),
				);
				rows.iter().fold(
					u64::try_from(buckets).unwrap_or(u64::MAX),
					|total, (key, row_list)| {
						let key_bytes = match key {
							JoinKey::Generic(bytes) => bytes.capacity(),
							JoinKey::Int32(_) | JoinKey::Int64(_) => 0,
						};
						total.saturating_add(
							u64::try_from(
								key_bytes.saturating_add(
									row_list
										.heap_capacity_rows()
										.saturating_mul(std::mem::size_of::<u32>()),
								),
							)
							.unwrap_or(u64::MAX),
						)
					},
				)
			}
			// ADR 621: engine accounting, as the owned formula but with the key inline in the entry
			// and no per-entry key buffer.
			JoinBuildRowsInner::InlineGeneric(rows) => {
				let buckets = rows.capacity().saturating_mul(
					std::mem::size_of::<(InlineJoinKey, BuildRowList)>().saturating_add(16),
				);
				rows.values().fold(
					u64::try_from(buckets).unwrap_or(u64::MAX),
					|total, row_list| {
						total.saturating_add(
							u64::try_from(
								row_list
									.heap_capacity_rows()
									.saturating_mul(std::mem::size_of::<u32>()),
							)
							.unwrap_or(u64::MAX),
						)
					},
				)
			}
			JoinBuildRowsInner::Int32(table) => table.accounted_bytes(),
			JoinBuildRowsInner::Int64(table) => table.accounted_bytes(),
		}
	}

	pub(super) fn capacity(&self) -> usize {
		match &self.inner {
			JoinBuildRowsInner::Hash(rows) => rows.capacity(),
			JoinBuildRowsInner::InlineGeneric(rows) => rows.capacity(),
			JoinBuildRowsInner::Int32(table) => table.capacity(),
			JoinBuildRowsInner::Int64(table) => table.capacity(),
		}
	}

	/// The table's representation label, in O(1) (no walk of the table).
	pub(in crate::exec) fn representation(&self) -> &'static str {
		match &self.inner {
			JoinBuildRowsInner::Hash(_) => "generic_hash",
			JoinBuildRowsInner::InlineGeneric(_) => "generic_inline",
			JoinBuildRowsInner::Int32(_) => "int32_primitive",
			JoinBuildRowsInner::Int64(_) => "int64_primitive",
		}
	}

	pub(super) fn profile_shape(&self) -> JoinBuildProfileShape {
		let bucket_capacity = match &self.inner {
			JoinBuildRowsInner::Hash(rows) => rows.capacity(),
			JoinBuildRowsInner::InlineGeneric(rows) => rows.capacity(),
			JoinBuildRowsInner::Int32(table) => table.bucket_capacity(),
			JoinBuildRowsInner::Int64(table) => table.bucket_capacity(),
		};
		JoinBuildProfileShape {
			representation: self.representation(),
			distinct_keys: u64::try_from(self.len()).unwrap_or(u64::MAX),
			entry_capacity: u64::try_from(self.capacity()).unwrap_or(u64::MAX),
			bucket_capacity: u64::try_from(bucket_capacity).unwrap_or(u64::MAX),
			index_accounted_bytes: self.accounted_bytes(),
		}
	}

	#[cfg(test)]
	pub(super) fn is_int32_table(&self) -> bool {
		matches!(self.inner, JoinBuildRowsInner::Int32(_))
	}

	#[cfg(test)]
	pub(super) fn is_int64_table(&self) -> bool {
		matches!(self.inner, JoinBuildRowsInner::Int64(_))
	}

	#[cfg(test)]
	pub(super) fn int32_bucket_capacity(&self) -> Option<usize> {
		match &self.inner {
			JoinBuildRowsInner::Int32(table) => Some(table.bucket_capacity()),
			JoinBuildRowsInner::Hash(_)
			| JoinBuildRowsInner::InlineGeneric(_)
			| JoinBuildRowsInner::Int64(_) => None,
		}
	}

	#[cfg(test)]
	pub(super) fn int64_bucket_capacity(&self) -> Option<usize> {
		match &self.inner {
			JoinBuildRowsInner::Int64(table) => Some(table.bucket_capacity()),
			JoinBuildRowsInner::Hash(_)
			| JoinBuildRowsInner::InlineGeneric(_)
			| JoinBuildRowsInner::Int32(_) => None,
		}
	}
}

impl<K> PrimitiveBuildTable<K>
where
	K: Copy + Eq + std::hash::Hash,
{
	fn try_with_capacity(capacity: usize) -> Result<Self, ExecutionError> {
		let count = capacity
			.checked_mul(2)
			.and_then(usize::checked_next_power_of_two)
			.ok_or_else(|| ExecutionError::Kernel {
				message: "join bucket count overflow".into(),
			})?;
		let allocation = |e: std::collections::TryReserveError| ExecutionError::Kernel {
			message: e.to_string(),
		};
		let mut buckets = Vec::new();
		buckets.try_reserve_exact(count).map_err(allocation)?;
		buckets.resize(count, EMPTY_PRIMITIVE_BUCKET);
		let mut entries = Vec::new();
		entries.try_reserve_exact(capacity).map_err(allocation)?;
		Ok(Self {
			entries,
			buckets,
			hasher: RandomState::new(),
		})
	}

	fn with_capacity(capacity: usize) -> Self {
		let bucket_count = capacity.saturating_mul(2).next_power_of_two().max(1);
		Self {
			buckets: vec![EMPTY_PRIMITIVE_BUCKET; bucket_count],
			entries: Vec::with_capacity(capacity),
			hasher: RandomState::new(),
		}
	}

	fn list_mut(&mut self, key: K) -> Option<&mut BuildRowList> {
		let bucket = self.find_bucket(key);
		self.entries
			.get_mut(self.buckets[bucket])
			.map(|e| &mut e.rows)
	}
	fn insert(&mut self, key: K, row: u32) {
		let bucket = self.find_bucket(key);
		let entry_index = self.buckets[bucket];
		if entry_index == EMPTY_PRIMITIVE_BUCKET {
			let entry_index = self.entries.len();
			self.entries.push(PrimitiveBuildEntry {
				key,
				rows: BuildRowList::new(row),
			});
			self.buckets[bucket] = entry_index;
		} else {
			self.entries[entry_index].rows.push(row);
		}
	}

	/// ADR 503: batched insert, the mirror of [`Self::get_batch`]. Stages a window —
	/// hash + bucket-slot prefetch, then entry-line prefetch for occupied slots — then
	/// runs the *serial* insert-resolve, re-walking `buckets[]` fresh from each key's
	/// home slot. The prefetch is only a hint; the resolve reads the live table and
	/// processes keys in slot order, so a within-window key that collides with an
	/// earlier same-window insert resolves to exactly the slot `find_bucket` + `insert`
	/// would choose. Output is byte-identical to the one-key-at-a-time path.
	fn insert_batch(&mut self, keys: &[K], rows: &[u32]) {
		debug_assert!(keys.len() <= PROBE_BATCH_WINDOW);
		debug_assert_eq!(keys.len(), rows.len());
		let mut staged_buckets = [0usize; PROBE_BATCH_WINDOW];
		for (slot, key) in keys.iter().enumerate() {
			let bucket = self.bucket_for_key(*key);
			staged_buckets[slot] = bucket;
			prefetch_read(&self.buckets[bucket]);
		}
		for slot in 0..keys.len() {
			let entry_index = self.buckets[staged_buckets[slot]];
			if entry_index != EMPTY_PRIMITIVE_BUCKET {
				prefetch_read(&self.entries[entry_index]);
			}
		}
		let mask = self.buckets.len() - 1;
		for (slot, (key, row)) in keys.iter().zip(rows).enumerate() {
			let mut bucket = staged_buckets[slot];
			loop {
				let entry_index = self.buckets[bucket];
				if entry_index == EMPTY_PRIMITIVE_BUCKET {
					let entry_index = self.entries.len();
					self.entries.push(PrimitiveBuildEntry {
						key: *key,
						rows: BuildRowList::new(*row),
					});
					self.buckets[bucket] = entry_index;
					break;
				}
				if self.entries[entry_index].key == *key {
					self.entries[entry_index].rows.push(*row);
					break;
				}
				bucket = (bucket + 1) & mask;
			}
		}
	}

	fn get(&self, key: K) -> Option<&BuildRowList> {
		let bucket = self.find_bucket(key);
		let entry_index = self.buckets[bucket];
		if entry_index == EMPTY_PRIMITIVE_BUCKET {
			None
		} else {
			Some(&self.entries[entry_index].rows)
		}
	}

	/// ADR 497: batched probe. Stages a window of keys — hash + bucket-slot
	/// prefetch, then entry prefetch, then resolution — so the two dependent
	/// out-of-cache loads of independent probes overlap. A key whose first
	/// probed slot neither hits nor is empty falls to the scalar linear-probe
	/// tail, so every key resolves to exactly the bucket `find_bucket` would
	/// have chosen. `out[i]` corresponds to `keys[i]`; `None` keys are probe
	/// nulls and resolve to `None`.
	fn get_batch<'table>(
		&'table self,
		keys: &[Option<K>],
		out: &mut Vec<Option<&'table BuildRowList>>,
	) {
		debug_assert!(keys.len() <= PROBE_BATCH_WINDOW);
		let mut staged_buckets = [0usize; PROBE_BATCH_WINDOW];
		for (slot, key) in keys.iter().enumerate() {
			if let Some(key) = key {
				let bucket = self.bucket_for_key(*key);
				staged_buckets[slot] = bucket;
				prefetch_read(&self.buckets[bucket]);
			}
		}
		let mut staged_entries = [EMPTY_PRIMITIVE_BUCKET; PROBE_BATCH_WINDOW];
		for (slot, key) in keys.iter().enumerate() {
			if key.is_some() {
				let entry_index = self.buckets[staged_buckets[slot]];
				staged_entries[slot] = entry_index;
				if entry_index != EMPTY_PRIMITIVE_BUCKET {
					prefetch_read(&self.entries[entry_index]);
				}
			}
		}
		for (slot, key) in keys.iter().enumerate() {
			out.push(key.and_then(|key| {
				let entry_index = staged_entries[slot];
				if entry_index == EMPTY_PRIMITIVE_BUCKET {
					return None;
				}
				if self.entries[entry_index].key == key {
					return Some(&self.entries[entry_index].rows);
				}
				// Collision: continue the scalar linear probe from the next
				// slot, exactly as the unbatched path would.
				let mask = self.buckets.len() - 1;
				let mut bucket = (staged_buckets[slot] + 1) & mask;
				loop {
					let entry_index = self.buckets[bucket];
					if entry_index == EMPTY_PRIMITIVE_BUCKET {
						return None;
					}
					if self.entries[entry_index].key == key {
						return Some(&self.entries[entry_index].rows);
					}
					bucket = (bucket + 1) & mask;
				}
			}));
		}
	}

	fn values(&self) -> impl Iterator<Item = &BuildRowList> {
		self.entries.iter().map(|entry| &entry.rows)
	}

	fn len(&self) -> usize {
		self.entries.len()
	}

	fn capacity(&self) -> usize {
		self.entries.capacity()
	}

	fn bucket_capacity(&self) -> usize {
		self.buckets.len()
	}

	fn find_bucket(&self, key: K) -> usize {
		let mask = self.buckets.len() - 1;
		let mut bucket = self.bucket_for_key(key);
		loop {
			let entry_index = self.buckets[bucket];
			if entry_index == EMPTY_PRIMITIVE_BUCKET || self.entries[entry_index].key == key {
				return bucket;
			}
			bucket = (bucket + 1) & mask;
		}
	}

	fn bucket_for_key(&self, key: K) -> usize {
		(self.hasher.hash_one(key) as usize) & (self.buckets.len() - 1)
	}

	fn accounted_bytes(&self) -> u64 {
		let fixed = self
			.buckets
			.capacity()
			.saturating_mul(std::mem::size_of::<usize>())
			.saturating_add(
				self.entries
					.capacity()
					.saturating_mul(std::mem::size_of::<PrimitiveBuildEntry<K>>()),
			);
		self.entries
			.iter()
			.fold(u64::try_from(fixed).unwrap_or(u64::MAX), |total, entry| {
				total.saturating_add(
					u64::try_from(
						entry
							.rows
							.heap_capacity_rows()
							.saturating_mul(std::mem::size_of::<u32>()),
					)
					.unwrap_or(u64::MAX),
				)
			})
	}
}

// The common TPC-H duplicate-key shape has up to six rows after the first row; keeping that
// overflow inline avoids per-key heap churn while preserving a small fixed row-list footprint.
const BUILD_ROW_INLINE_OVERFLOW_CAP: usize = 6;

#[derive(Debug, Clone)]
enum BuildRowOverflow {
	Empty,
	Inline {
		len: u8,
		rows: [u32; BUILD_ROW_INLINE_OVERFLOW_CAP],
	},
	Heap(Vec<u32>),
}

impl BuildRowList {
	#[inline(always)]
	pub(super) fn new(first: u32) -> Self {
		Self {
			first,
			overflow: BuildRowOverflow::Empty,
		}
	}

	#[inline(always)]
	pub(super) fn push(&mut self, row: u32) {
		match &mut self.overflow {
			BuildRowOverflow::Empty => {
				let mut rows = [0; BUILD_ROW_INLINE_OVERFLOW_CAP];
				rows[0] = row;
				self.overflow = BuildRowOverflow::Inline { len: 1, rows };
			}
			BuildRowOverflow::Inline { len, rows }
				if usize::from(*len) < BUILD_ROW_INLINE_OVERFLOW_CAP =>
			{
				rows[usize::from(*len)] = row;
				*len = len.saturating_add(1);
			}
			BuildRowOverflow::Inline { len, rows } => {
				let mut heap = Vec::with_capacity(BUILD_ROW_INLINE_OVERFLOW_CAP.saturating_mul(2));
				heap.extend_from_slice(&rows[..usize::from(*len)]);
				heap.push(row);
				self.overflow = BuildRowOverflow::Heap(heap);
			}
			BuildRowOverflow::Heap(rows) => rows.push(row),
		}
	}

	#[inline(always)]
	pub(super) fn rows(&self) -> BuildRowListRows<'_> {
		BuildRowListRows {
			first: Some(self.first),
			overflow: match &self.overflow {
				BuildRowOverflow::Empty => BuildRowOverflowRows::Empty,
				BuildRowOverflow::Inline { len, rows } => BuildRowOverflowRows::Inline {
					rows,
					len: usize::from(*len),
					index: 0,
				},
				BuildRowOverflow::Heap(rows) => BuildRowOverflowRows::Heap(rows.iter()),
			},
		}
	}

	#[inline(always)]
	pub(super) fn len(&self) -> usize {
		1usize.saturating_add(match &self.overflow {
			BuildRowOverflow::Empty => 0,
			BuildRowOverflow::Inline { len, .. } => usize::from(*len),
			BuildRowOverflow::Heap(rows) => rows.len(),
		})
	}

	#[inline(always)]
	pub(super) fn heap_capacity_rows(&self) -> usize {
		match &self.overflow {
			BuildRowOverflow::Heap(rows) => rows.capacity(),
			BuildRowOverflow::Empty | BuildRowOverflow::Inline { .. } => 0,
		}
	}

	#[cfg(test)]
	pub(super) fn overflow_len(&self) -> usize {
		match &self.overflow {
			BuildRowOverflow::Empty => 0,
			BuildRowOverflow::Inline { len, .. } => usize::from(*len),
			BuildRowOverflow::Heap(rows) => rows.len(),
		}
	}
}

pub(in crate::exec) struct BuildRowListRows<'a> {
	first: Option<u32>,
	overflow: BuildRowOverflowRows<'a>,
}

enum BuildRowOverflowRows<'a> {
	Empty,
	Inline {
		rows: &'a [u32; BUILD_ROW_INLINE_OVERFLOW_CAP],
		len: usize,
		index: usize,
	},
	Heap(std::slice::Iter<'a, u32>),
}

impl ExactSizeIterator for BuildRowListRows<'_> {}

impl Iterator for BuildRowListRows<'_> {
	type Item = u32;

	fn size_hint(&self) -> (usize, Option<usize>) {
		let remaining = usize::from(self.first.is_some())
			+ match &self.overflow {
				BuildRowOverflowRows::Empty => 0,
				BuildRowOverflowRows::Inline { len, index, .. } => len - index,
				BuildRowOverflowRows::Heap(rows) => rows.len(),
			};
		(remaining, Some(remaining))
	}

	#[inline(always)]
	fn next(&mut self) -> Option<Self::Item> {
		if let Some(first) = self.first.take() {
			return Some(first);
		}
		match &mut self.overflow {
			BuildRowOverflowRows::Empty => None,
			BuildRowOverflowRows::Inline { rows, len, index } => {
				if *index >= *len {
					None
				} else {
					let row = rows[*index];
					*index = index.saturating_add(1);
					Some(row)
				}
			}
			BuildRowOverflowRows::Heap(rows) => rows.next().copied(),
		}
	}
}

#[cfg(test)]
mod join_table_size_scaling;

#[cfg(test)]
mod inline_generic_keys;

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, StringArray};
	use arrow::datatypes::{DataType, Field, Schema};
	use arrow::record_batch::RecordBatch;

	use crate::exec::join::build_rows::new_join_build_rows;
	use crate::exec::join::{
		InMemoryProbeProfile, JoinBuildRows, JoinKey, JoinKeyPlan, JoinOutputRow,
		build_in_memory_join_rows, estimated_build_hash_bytes, insert_join_build_row,
		join_key_bytes, probe_in_memory_join_rows, probe_in_memory_join_rows_profiled,
	};
	use crate::ir::JoinKind;

	#[test]
	fn adr0774_build_overflow_matches_accounted_bytes() {
		use super::*;
		use crate::distributed::budget::BudgetDimension;
		let rows = 14;
		let values = vec![Arc::new(Int64Array::from(vec![5i64; rows])) as ArrayRef];
		for (plan, storage) in [
			(JoinKeyPlan::Int64, GenericBuildKeyStorage::Owned),
			(JoinKeyPlan::Generic, GenericBuildKeyStorage::Owned),
			(JoinKeyPlan::Generic, GenericBuildKeyStorage::Inline),
		] {
			for mode in [BuildInsertMode::Scalar, BuildInsertMode::Windowed] {
				let run = |cancel: Option<local::LocalCancel>| {
					build_in_memory_join_rows_with_storage_with_cancel(
						plan,
						&values,
						rows,
						u64::MAX,
						false,
						mode,
						storage,
						cancel.as_ref(),
					)
				};
				let control = run(None).unwrap().unwrap();
				// The server grows the owned key incrementally. Local builds
				// reserve its exact encoded length before encoding.
				let spare = match &control.inner {
					JoinBuildRowsInner::Hash(table) => match table.keys().next().unwrap() {
						JoinKey::Generic(key) => key.capacity() - key.len(),
						_ => 0,
					},
					_ => 0,
				};
				let current = control.accounted_bytes() - spare as u64;
				// Row 14 replaces the twelve-element overflow with 24 slots.
				let peak = current + 12 * size_of::<u32>() as u64;
				for limit in [peak - 1, peak] {
					let owner = local::memory::QueryMemory::new(limit);
					let token = local::LocalCancel::with_memory(&owner);
					match run(Some(token)) {
						Ok(Some(table)) => {
							assert_eq!(limit, peak);
							assert_eq!(table.accounted_bytes(), current);
							assert_eq!(owner.snapshot(), (current, peak, 0));
							assert_eq!(
								table.values().next().unwrap().rows().collect::<Vec<_>>(),
								(0..14).collect::<Vec<u32>>()
							);
						}
						Err(ExecutionError::BudgetExhausted {
							producer: "join duplicates",
							requested,
							available,
							dimension: BudgetDimension::Memory,
							..
						}) => {
							assert_eq!((requested.get(), available.get()), (peak, peak - 1));
						}
						_ => panic!("unexpected build outcome"),
					}
					assert_eq!(owner.snapshot().0, 0);
				}
			}
		}
	}
	#[test]
	fn adr497_batched_probe_ablation_defaults_on() {
		use super::batched_probe_prefetch_enabled_from_env;
		assert!(batched_probe_prefetch_enabled_from_env(None));
		assert!(batched_probe_prefetch_enabled_from_env(Some("1")));
		assert!(!batched_probe_prefetch_enabled_from_env(Some("0")));
	}

	#[test]
	fn adr497_batched_probe_matches_scalar_across_collisions_nulls_and_misses() {
		use crate::exec::join::build_rows::new_int64_join_build_rows;

		// Small table → few buckets → dense collision chains; keys straddle
		// multiple windows and include duplicates, absent keys, and nulls.
		let mut rows = new_int64_join_build_rows(8);
		for (row, key) in [3i64, 11, 19, 27, 35, 43, 51, 59, 3, 27].iter().enumerate() {
			insert_join_build_row(&mut rows, JoinKey::Int64(*key), row as u32);
		}
		let probes: Vec<Option<i64>> = (0..(super::PROBE_BATCH_WINDOW as i64 * 2 + 7))
			.map(|i| match i % 5 {
				0 => None,
				1 => Some(i % 64),
				_ => Some((i * 8) % 64 + 3),
			})
			.collect();
		for window in probes.chunks(super::PROBE_BATCH_WINDOW) {
			let mut batched = Vec::new();
			rows.get_int64_batch(window, &mut batched);
			assert_eq!(batched.len(), window.len());
			for (key, lookup) in window.iter().zip(batched) {
				let scalar = key.and_then(|key| rows.get_int64(key));
				assert_eq!(
					scalar.map(|list| list.rows().collect::<Vec<_>>()),
					lookup.map(|list| list.rows().collect::<Vec<_>>()),
					"batched lookup diverged from scalar for key {key:?}"
				);
			}
		}
	}

	#[test]
	fn adr516_primitive_probe_profile_preserves_selection_and_counts_windows() {
		let build = int64_batch(vec![Some(7), Some(7), Some(9), Some(11)]);
		let probe_keys: Vec<Option<i64>> = (0..(super::PROBE_BATCH_WINDOW + 5))
			.map(|row| match row % 4 {
				0 => None,
				1 => Some(7),
				2 => Some(9),
				_ => Some(404),
			})
			.collect();
		let probe = int64_batch(probe_keys.clone());
		let rows = build_in_memory_join_rows(
			JoinKeyPlan::Int64,
			&key_arrays(&build),
			build.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build")
		.expect("in-memory build");
		let expected = probe_in_memory_join_rows(
			JoinKind::Inner,
			JoinKeyPlan::Int64,
			&rows,
			build.num_rows(),
			&key_arrays(&probe),
			probe.num_rows(),
			None,
			&build,
			&probe,
			false,
		)
		.expect("unprofiled probe");
		let mut profile = InMemoryProbeProfile::default();
		let observed = probe_in_memory_join_rows_profiled(
			JoinKind::Inner,
			JoinKeyPlan::Int64,
			&rows,
			build.num_rows(),
			&key_arrays(&probe),
			probe.num_rows(),
			None,
			&build,
			&probe,
			false,
			Some(&mut profile),
			None,
		)
		.expect("profiled probe");

		assert_eq!(observed, expected, "profiling must not alter the selection");
		assert!(profile.supported);
		assert_eq!(profile.lookup_windows, 2, "one full window plus a tail");
		assert_eq!(
			profile.non_null_keys,
			probe_keys.iter().filter(|key| key.is_some()).count() as u64
		);
	}

	#[test]
	fn adr516_int32_probe_profile_preserves_selection_and_exact_counts() {
		let build = int32_batch(vec![Some(7), Some(7), Some(9)]);
		let probe = int32_batch(vec![Some(7), None, Some(9), Some(404)]);
		let rows = build_in_memory_join_rows(
			JoinKeyPlan::Int32,
			&key_arrays(&build),
			build.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build")
		.expect("in-memory build");
		let expected = probe_in_memory_join_rows(
			JoinKind::Inner,
			JoinKeyPlan::Int32,
			&rows,
			build.num_rows(),
			&key_arrays(&probe),
			probe.num_rows(),
			None,
			&build,
			&probe,
			false,
		)
		.expect("unprofiled probe");
		let mut profile = InMemoryProbeProfile::default();
		let observed = probe_in_memory_join_rows_profiled(
			JoinKind::Inner,
			JoinKeyPlan::Int32,
			&rows,
			build.num_rows(),
			&key_arrays(&probe),
			probe.num_rows(),
			None,
			&build,
			&probe,
			false,
			Some(&mut profile),
			None,
		)
		.expect("profiled probe");

		assert_eq!(observed, expected, "profiling must not alter the selection");
		assert!(profile.supported);
		assert_eq!(profile.lookup_windows, 1);
		assert_eq!(profile.non_null_keys, 3);
	}

	#[test]
	fn adr516_generic_probe_declines_timing_without_changing_selection() {
		let build = RecordBatch::try_new(
			Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)])),
			vec![Arc::new(StringArray::from(vec![
				Some("a"),
				Some("a"),
				Some("b"),
			]))],
		)
		.expect("generic build");
		let probe = RecordBatch::try_new(
			build.schema(),
			vec![Arc::new(StringArray::from(vec![
				Some("a"),
				None,
				Some("z"),
			]))],
		)
		.expect("generic probe");
		let rows = build_in_memory_join_rows(
			JoinKeyPlan::Generic,
			&key_arrays(&build),
			build.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build")
		.expect("in-memory build");
		let mut profile = InMemoryProbeProfile::default();
		let observed = probe_in_memory_join_rows_profiled(
			JoinKind::Inner,
			JoinKeyPlan::Generic,
			&rows,
			build.num_rows(),
			&key_arrays(&probe),
			probe.num_rows(),
			None,
			&build,
			&probe,
			false,
			Some(&mut profile),
			None,
		)
		.expect("profiled generic probe");
		let expected = probe_in_memory_join_rows(
			JoinKind::Inner,
			JoinKeyPlan::Generic,
			&rows,
			build.num_rows(),
			&key_arrays(&probe),
			probe.num_rows(),
			None,
			&build,
			&probe,
			false,
		)
		.expect("unprofiled generic probe");

		assert_eq!(observed, expected);
		assert!(!profile.supported);
		assert_eq!(profile.lookup_windows, 0);
	}

	#[test]
	fn adr503_batched_insert_ablation_defaults_on() {
		use super::batched_build_prefetch_enabled_from_env;
		assert!(batched_build_prefetch_enabled_from_env(None));
		assert!(batched_build_prefetch_enabled_from_env(Some("1")));
		assert!(!batched_build_prefetch_enabled_from_env(Some("0")));
	}

	#[test]
	fn adr503_batched_insert_matches_scalar_across_collisions_and_duplicates() {
		use crate::exec::join::build_rows::new_int64_join_build_rows;

		// 40 distinct keys sized into 128 buckets (capacity 64) — the open-addressing table
		// is pre-sized with no resize, so it must hold every distinct key with headroom.
		// 40/128 ≈ 31% occupancy (near production's 37.5%) gives real hash collisions; keys
		// span multiple windows with duplicates and within-window repeats, so the batched
		// insert must re-walk the live table and preserve insertion order in every row list.
		let n = super::PROBE_BATCH_WINDOW * 2 + 7;
		let keys: Vec<i64> = (0..n as i64).map(|i| (i * 13) % 40).collect();
		let row_ids: Vec<u32> = (0..n as u32).collect();

		let mut scalar = new_int64_join_build_rows(64);
		for (key, row) in keys.iter().zip(&row_ids) {
			insert_join_build_row(&mut scalar, JoinKey::Int64(*key), *row);
		}

		let mut batched = new_int64_join_build_rows(64);
		for (kw, rw) in keys
			.chunks(super::PROBE_BATCH_WINDOW)
			.zip(row_ids.chunks(super::PROBE_BATCH_WINDOW))
		{
			batched.insert_int64_batch(kw, rw);
		}

		let mut distinct = keys.clone();
		distinct.sort_unstable();
		distinct.dedup();
		for key in distinct {
			let s = scalar.get_int64(key).map(|l| l.rows().collect::<Vec<_>>());
			let b = batched.get_int64(key).map(|l| l.rows().collect::<Vec<_>>());
			assert_eq!(s, b, "batched insert diverged from scalar for key {key}");
		}
		assert!(scalar.get_int64(9_999).is_none());
		assert!(batched.get_int64(9_999).is_none());
	}

	/// ADR 503's driver — the windowing, null-skip and bail logic in `build_primitive_key_rows` —
	/// as opposed to `insert_int64_batch`, which the ablation test above drives with hand-chunked
	/// keys and so never enters the driver at all. Every case here crosses a window boundary; the
	/// pre-existing `build_in_memory_join_rows` tests all pass fewer than `PROBE_BATCH_WINDOW` rows,
	/// so the full-window flush had no coverage.
	mod adr503_driver {
		use super::*;
		use crate::exec::join::build_rows::{
			BuildInsertMode, PROBE_BATCH_WINDOW, build_in_memory_join_rows_with_insert_mode,
		};
		use crate::exec::join::{estimated_build_hash_bytes, join_build_memory_fits};

		/// Keys spanning two full windows plus a partial tail, with nulls at an interval coprime to
		/// the window so null-skipping desynchronizes window packing from the row index — the case
		/// where a driver that staged by row rather than by admitted key would drift.
		fn keys_across_windows() -> Vec<Option<i64>> {
			(0..(PROBE_BATCH_WINDOW * 2 + 7))
				.map(|row| {
					if row % 7 == 3 {
						None
					} else {
						Some((row as i64 * 13) % 40)
					}
				})
				.collect()
		}

		fn int64_key_arrays(keys: &[Option<i64>]) -> Vec<ArrayRef> {
			vec![Arc::new(Int64Array::from(keys.to_vec())) as ArrayRef]
		}

		fn table_by_key(rows: &JoinBuildRows, keys: &[Option<i64>]) -> Vec<(i64, Vec<u32>)> {
			let mut distinct: Vec<i64> = keys.iter().flatten().copied().collect();
			distinct.sort_unstable();
			distinct.dedup();
			distinct
				.into_iter()
				.map(|key| {
					let list = rows
						.get(&JoinKey::Int64(key))
						.unwrap_or_else(|| panic!("key {key} absent from build table"));
					(key, list.rows().collect::<Vec<_>>())
				})
				.collect()
		}

		#[test]
		fn windowed_and_scalar_agree_across_boundaries_nulls_and_tail() {
			let keys = keys_across_windows();
			let key_arrays = int64_key_arrays(&keys);
			let rows = keys.len();
			assert!(
				rows > PROBE_BATCH_WINDOW * 2,
				"the fixture must cross more than one full window flush"
			);
			assert!(
				rows % PROBE_BATCH_WINDOW != 0,
				"the fixture must leave a partial tail to flush"
			);

			let windowed = build_in_memory_join_rows_with_insert_mode(
				JoinKeyPlan::Int64,
				&key_arrays,
				rows,
				u64::MAX,
				false,
				BuildInsertMode::Windowed,
				None,
			)
			.expect("windowed build")
			.expect("windowed build fits in memory");
			let scalar = build_in_memory_join_rows_with_insert_mode(
				JoinKeyPlan::Int64,
				&key_arrays,
				rows,
				u64::MAX,
				false,
				BuildInsertMode::Scalar,
				None,
			)
			.expect("scalar build")
			.expect("scalar build fits in memory");

			assert_eq!(
				table_by_key(&windowed, &keys),
				table_by_key(&scalar, &keys),
				"windowed insert diverged from the one-key-at-a-time path"
			);
			assert_eq!(windowed.len(), scalar.len());

			// The row ids are the *source* row indices, so a null-skip that shifted packing would
			// show up here as an off-by-one even though both arms agreed with each other.
			let expected_rows_for_first_key: Vec<u32> = keys
				.iter()
				.enumerate()
				.filter(|(_, key)| **key == keys.iter().flatten().next().copied())
				.map(|(row, _)| row as u32)
				.collect();
			let first_key = keys.iter().flatten().next().copied().expect("a live key");
			assert_eq!(
				windowed
					.get(&JoinKey::Int64(first_key))
					.expect("first key present")
					.rows()
					.collect::<Vec<_>>(),
				expected_rows_for_first_key,
				"row ids must index source rows, skipping nulls rather than renumbering"
			);
		}

		#[test]
		fn nulls_are_skipped_not_inserted() {
			let keys = keys_across_windows();
			let key_arrays = int64_key_arrays(&keys);
			let live = keys.iter().flatten().count();
			assert!(keys.len() > live, "the fixture must contain nulls");

			let rows = build_in_memory_join_rows_with_insert_mode(
				JoinKeyPlan::Int64,
				&key_arrays,
				keys.len(),
				u64::MAX,
				false,
				BuildInsertMode::Windowed,
				None,
			)
			.expect("build")
			.expect("fits in memory");

			let inserted: usize = table_by_key(&rows, &keys)
				.iter()
				.map(|(_, row_ids)| row_ids.len())
				.sum();
			assert_eq!(
				inserted, live,
				"exactly the non-null rows are inserted; nulls never reach the table"
			);
		}

		/// The bail is checked before the key is staged, so a cap that admits `admitted` rows must
		/// refuse the next one — landing mid-window, with staged-but-unflushed keys pending.
		#[test]
		fn mid_window_memory_bail_discards_the_partial_table() {
			let keys: Vec<Option<i64>> = (0..(PROBE_BATCH_WINDOW as i64 * 3))
				.map(|row| Some(row % 40))
				.collect();
			let key_arrays = int64_key_arrays(&keys);
			let admitted = PROBE_BATCH_WINDOW + PROBE_BATCH_WINDOW / 2;
			let cap = estimated_build_hash_bytes(&key_arrays, admitted);

			// Pin the boundary the driver is being held to, so a change in the estimator surfaces
			// here rather than silently turning this into a test that never bails.
			assert!(join_build_memory_fits(&key_arrays, admitted, cap));
			assert!(!join_build_memory_fits(&key_arrays, admitted + 1, cap));
			assert!(
				admitted % PROBE_BATCH_WINDOW != 0,
				"the bail must land mid-window, with keys staged but not yet flushed"
			);

			for mode in [BuildInsertMode::Windowed, BuildInsertMode::Scalar] {
				let bailed = build_in_memory_join_rows_with_insert_mode(
					JoinKeyPlan::Int64,
					&key_arrays,
					keys.len(),
					cap,
					false,
					mode,
					None,
				)
				.expect("bail is not an error");
				assert!(
					bailed.is_none(),
					"{mode:?} must hand the caller None, never a partially-built table"
				);
			}
		}

		#[test]
		fn a_cap_that_admits_every_row_builds_the_whole_table() {
			let keys: Vec<Option<i64>> = (0..(PROBE_BATCH_WINDOW as i64 * 3))
				.map(|row| Some(row % 40))
				.collect();
			let key_arrays = int64_key_arrays(&keys);
			let cap = estimated_build_hash_bytes(&key_arrays, keys.len());

			let rows = build_in_memory_join_rows_with_insert_mode(
				JoinKeyPlan::Int64,
				&key_arrays,
				keys.len(),
				cap,
				false,
				BuildInsertMode::Windowed,
				None,
			)
			.expect("build")
			.expect("a cap sized for every row must not bail");

			let inserted: usize = table_by_key(&rows, &keys)
				.iter()
				.map(|(_, row_ids)| row_ids.len())
				.sum();
			assert_eq!(inserted, keys.len());
		}

		/// Answer-level parity: the two arms must not merely build equal tables, they must produce
		/// the same join output when probed.
		#[test]
		fn probing_both_arms_yields_identical_join_output() {
			let keys = keys_across_windows();
			let left_batch = int64_batch(keys.clone());
			let key_arrays = key_arrays(&left_batch);
			let right_batch = int64_batch(
				(0..(PROBE_BATCH_WINDOW as i64 + 11))
					.map(|row| match row % 6 {
						0 => None,
						1 => Some(row % 97),
						_ => Some((row * 13) % 40),
					})
					.collect(),
			);

			let mut outputs = Vec::new();
			for mode in [BuildInsertMode::Windowed, BuildInsertMode::Scalar] {
				let rows = build_in_memory_join_rows_with_insert_mode(
					JoinKeyPlan::Int64,
					&key_arrays,
					keys.len(),
					u64::MAX,
					false,
					mode,
					None,
				)
				.expect("build")
				.expect("fits in memory");
				outputs.push(probe_int64(
					JoinKind::Inner,
					&rows,
					left_batch.num_rows(),
					&left_batch,
					&right_batch,
				));
			}

			assert!(!outputs[0].is_empty(), "the fixture must produce matches");
			assert_eq!(
				outputs[0], outputs[1],
				"windowed and scalar builds answered the same probe differently"
			);
		}
	}

	#[test]
	fn join_build_row_list_stores_unique_row_inline() {
		let mut rows = new_join_build_rows(0);

		insert_join_build_row(&mut rows, JoinKey::Int64(7), 11);

		let stored = rows.get(&JoinKey::Int64(7)).expect("row list");
		assert_eq!(stored.rows().collect::<Vec<_>>(), vec![11]);
		assert_eq!(stored.overflow_len(), 0);
	}

	#[test]
	fn join_build_row_list_allocates_overflow_for_duplicates() {
		let mut rows = new_join_build_rows(0);

		insert_join_build_row(&mut rows, JoinKey::Int64(7), 11);
		insert_join_build_row(&mut rows, JoinKey::Int64(7), 12);
		insert_join_build_row(&mut rows, JoinKey::Int64(7), 13);

		let stored = rows.get(&JoinKey::Int64(7)).expect("row list");
		assert_eq!(stored.rows().collect::<Vec<_>>(), vec![11, 12, 13]);
		assert_eq!(stored.overflow_len(), 2);
	}

	#[test]
	fn join_build_rows_preallocates_for_input_rows() {
		let key_arrays =
			vec![Arc::new(Int64Array::from((0_i64..32).collect::<Vec<_>>())) as ArrayRef];

		let rows =
			build_in_memory_join_rows(JoinKeyPlan::Int64, &key_arrays, 32, u64::MAX, false, None)
				.expect("build rows")
				.expect("in memory rows");

		assert!(rows.is_int64_table());
		assert!(rows.capacity() >= 32);
		assert!(rows.values().all(|list| list.overflow_len() == 0));
	}

	#[test]
	fn join_build_rows_skip_int32_nulls_and_preserve_duplicate_order() {
		let key_arrays =
			vec![Arc::new(Int32Array::from(vec![Some(1), None, Some(1), Some(2)])) as ArrayRef];

		let rows =
			build_in_memory_join_rows(JoinKeyPlan::Int32, &key_arrays, 4, u64::MAX, false, None)
				.expect("build rows")
				.expect("in memory rows");

		assert!(rows.is_int32_table());
		assert_eq!(
			rows.get(&JoinKey::Int32(1))
				.expect("duplicate key")
				.rows()
				.collect::<Vec<_>>(),
			vec![0, 2]
		);
		assert_eq!(
			rows.get(&JoinKey::Int32(2))
				.expect("unique key")
				.rows()
				.collect::<Vec<_>>(),
			vec![3]
		);
		assert_eq!(rows.len(), 2);
	}

	#[test]
	fn join_build_rows_preserve_generic_key_order() {
		let key_arrays =
			vec![Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("a")])) as ArrayRef];
		let a_key = JoinKey::Generic(
			join_key_bytes(&key_arrays, 0)
				.expect("encode key")
				.expect("non-null key"),
		);
		let b_key = JoinKey::Generic(
			join_key_bytes(&key_arrays, 1)
				.expect("encode key")
				.expect("non-null key"),
		);

		let rows =
			build_in_memory_join_rows(JoinKeyPlan::Generic, &key_arrays, 3, u64::MAX, false, None)
				.expect("build rows")
				.expect("in memory rows");

		assert_eq!(
			rows.get(&a_key)
				.expect("duplicate generic key")
				.rows()
				.collect::<Vec<_>>(),
			vec![0, 2]
		);
		assert_eq!(
			rows.get(&b_key)
				.expect("unique generic key")
				.rows()
				.collect::<Vec<_>>(),
			vec![1]
		);
	}

	#[test]
	fn int32_join_build_rows_are_fenced_to_non_null_safe_int32_plan() {
		let key_arrays = vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)])) as ArrayRef];

		let int32_rows =
			build_in_memory_join_rows(JoinKeyPlan::Int32, &key_arrays, 2, u64::MAX, false, None)
				.expect("build rows")
				.expect("in memory rows");
		assert!(int32_rows.is_int32_table());

		let null_safe_rows =
			build_in_memory_join_rows(JoinKeyPlan::Int32, &key_arrays, 2, u64::MAX, true, None)
				.expect("build rows")
				.expect("in memory rows");
		assert!(!null_safe_rows.is_int32_table());

		let generic_rows =
			build_in_memory_join_rows(JoinKeyPlan::Generic, &key_arrays, 2, u64::MAX, false, None)
				.expect("build rows")
				.expect("in memory rows");
		assert!(!generic_rows.is_int32_table());
	}

	#[test]
	fn int32_join_build_rows_preserve_duplicate_probe_order_and_null_routing() {
		let left = int32_batch(vec![Some(1), Some(1), Some(2), None, Some(1)]);
		let right = int32_batch(vec![Some(1), None, Some(2), Some(1)]);
		let left_keys = key_arrays(&left);

		let rows = build_in_memory_join_rows(
			JoinKeyPlan::Int32,
			&left_keys,
			left.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build rows")
		.expect("in memory rows");
		assert!(rows.is_int32_table());

		let selection = probe_int32(JoinKind::Inner, &rows, left.num_rows(), &left, &right);

		assert_eq!(
			selection,
			vec![
				JoinOutputRow::Paired { left: 0, right: 0 },
				JoinOutputRow::Paired { left: 1, right: 0 },
				JoinOutputRow::Paired { left: 4, right: 0 },
				JoinOutputRow::Paired { left: 2, right: 2 },
				JoinOutputRow::Paired { left: 0, right: 3 },
				JoinOutputRow::Paired { left: 1, right: 3 },
				JoinOutputRow::Paired { left: 4, right: 3 },
			]
		);
	}

	#[test]
	fn int32_join_build_rows_match_hash_fallback_for_join_kinds() {
		let left = int32_batch(vec![Some(1), Some(1), Some(2), Some(4), None]);
		let right = int32_batch(vec![Some(1), Some(3), Some(2), Some(1), None]);
		let left_values = left
			.column(0)
			.as_any()
			.downcast_ref::<Int32Array>()
			.expect("left int32 values");
		let left_keys = key_arrays(&left);

		let primitive = build_in_memory_join_rows(
			JoinKeyPlan::Int32,
			&left_keys,
			left.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build rows")
		.expect("in memory rows");
		assert!(primitive.is_int32_table());

		let hash = hash_int32_rows(left_values);
		assert!(!hash.is_int32_table());

		for kind in [
			JoinKind::Inner,
			JoinKind::LeftOuter,
			JoinKind::RightOuter,
			JoinKind::FullOuter,
			JoinKind::LeftSemi,
			JoinKind::LeftAnti,
			JoinKind::RightSemi,
			JoinKind::RightAnti,
		] {
			assert_eq!(
				probe_int32(kind, &primitive, left.num_rows(), &left, &right),
				probe_int32(kind, &hash, left.num_rows(), &left, &right),
				"{kind:?} selection differs between primitive and hash join rows"
			);
		}
	}

	#[test]
	fn int32_join_build_rows_preserve_memory_guard_decision() {
		let key_arrays =
			vec![Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3)])) as ArrayRef];
		let two_row_cap = estimated_build_hash_bytes(&key_arrays, 2);

		let accepted =
			build_in_memory_join_rows(JoinKeyPlan::Int32, &key_arrays, 2, two_row_cap, false, None)
				.expect("build rows")
				.expect("two rows fit");
		assert!(accepted.is_int32_table());

		assert!(
			build_in_memory_join_rows(JoinKeyPlan::Int32, &key_arrays, 3, two_row_cap, false, None)
				.expect("build rows")
				.is_none(),
			"Int32 primitive table must keep the existing hash-estimate guard decision"
		);
	}

	#[test]
	fn int32_join_build_rows_keep_spare_bucket_for_absent_probe() {
		let left = int32_batch(vec![Some(1), Some(2), Some(3), Some(4)]);
		let right = int32_batch(vec![Some(9)]);
		let left_keys = key_arrays(&left);

		let rows = build_in_memory_join_rows(
			JoinKeyPlan::Int32,
			&left_keys,
			left.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build rows")
		.expect("in memory rows");

		assert!(rows.int32_bucket_capacity().expect("int32 buckets") > rows.len());
		assert_eq!(
			probe_int32(JoinKind::Inner, &rows, left.num_rows(), &left, &right),
			Vec::<JoinOutputRow>::new()
		);
	}

	#[test]
	fn int64_join_build_rows_are_fenced_to_non_null_safe_int64_plan() {
		let key_arrays = vec![Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef];

		let int64_rows =
			build_in_memory_join_rows(JoinKeyPlan::Int64, &key_arrays, 2, u64::MAX, false, None)
				.expect("build rows")
				.expect("in memory rows");
		assert!(int64_rows.is_int64_table());

		let null_safe_rows =
			build_in_memory_join_rows(JoinKeyPlan::Int64, &key_arrays, 2, u64::MAX, true, None)
				.expect("build rows")
				.expect("in memory rows");
		assert!(!null_safe_rows.is_int64_table());

		let generic_rows =
			build_in_memory_join_rows(JoinKeyPlan::Generic, &key_arrays, 2, u64::MAX, false, None)
				.expect("build rows")
				.expect("in memory rows");
		assert!(!generic_rows.is_int64_table());
	}

	#[test]
	fn int64_join_build_rows_preserve_duplicate_probe_order_and_null_routing() {
		let left = int64_batch(vec![Some(1), Some(1), Some(2), None, Some(1)]);
		let right = int64_batch(vec![Some(1), None, Some(2), Some(1)]);
		let left_keys = key_arrays(&left);

		let rows = build_in_memory_join_rows(
			JoinKeyPlan::Int64,
			&left_keys,
			left.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build rows")
		.expect("in memory rows");
		assert!(rows.is_int64_table());

		let selection = probe_int64(JoinKind::Inner, &rows, left.num_rows(), &left, &right);

		assert_eq!(
			selection,
			vec![
				JoinOutputRow::Paired { left: 0, right: 0 },
				JoinOutputRow::Paired { left: 1, right: 0 },
				JoinOutputRow::Paired { left: 4, right: 0 },
				JoinOutputRow::Paired { left: 2, right: 2 },
				JoinOutputRow::Paired { left: 0, right: 3 },
				JoinOutputRow::Paired { left: 1, right: 3 },
				JoinOutputRow::Paired { left: 4, right: 3 },
			]
		);
	}

	#[test]
	fn int64_join_build_rows_match_hash_fallback_for_join_kinds() {
		let left = int64_batch(vec![Some(1), Some(1), Some(2), Some(4), None]);
		let right = int64_batch(vec![Some(1), Some(3), Some(2), Some(1), None]);
		let left_values = left
			.column(0)
			.as_any()
			.downcast_ref::<Int64Array>()
			.expect("left int64 values");
		let left_keys = key_arrays(&left);

		let primitive = build_in_memory_join_rows(
			JoinKeyPlan::Int64,
			&left_keys,
			left.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build rows")
		.expect("in memory rows");
		assert!(primitive.is_int64_table());

		let hash = hash_int64_rows(left_values);
		assert!(!hash.is_int64_table());

		for kind in [
			JoinKind::Inner,
			JoinKind::LeftOuter,
			JoinKind::RightOuter,
			JoinKind::FullOuter,
			JoinKind::LeftSemi,
			JoinKind::LeftAnti,
			JoinKind::RightSemi,
			JoinKind::RightAnti,
		] {
			assert_eq!(
				probe_int64(kind, &primitive, left.num_rows(), &left, &right),
				probe_int64(kind, &hash, left.num_rows(), &left, &right),
				"{kind:?} selection differs between primitive and hash join rows"
			);
		}
	}

	#[test]
	fn int64_join_build_rows_preserve_memory_guard_decision() {
		let key_arrays =
			vec![Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])) as ArrayRef];
		let two_row_cap = estimated_build_hash_bytes(&key_arrays, 2);

		let accepted =
			build_in_memory_join_rows(JoinKeyPlan::Int64, &key_arrays, 2, two_row_cap, false, None)
				.expect("build rows")
				.expect("two rows fit");
		assert!(accepted.is_int64_table());

		assert!(
			build_in_memory_join_rows(JoinKeyPlan::Int64, &key_arrays, 3, two_row_cap, false, None)
				.expect("build rows")
				.is_none(),
			"Int64 primitive table must keep the existing hash-estimate guard decision"
		);
	}

	#[test]
	fn int64_join_build_rows_keep_spare_bucket_for_absent_probe() {
		let left = int64_batch(vec![Some(1), Some(2), Some(3), Some(4)]);
		let right = int64_batch(vec![Some(9)]);
		let left_keys = key_arrays(&left);

		let rows = build_in_memory_join_rows(
			JoinKeyPlan::Int64,
			&left_keys,
			left.num_rows(),
			u64::MAX,
			false,
			None,
		)
		.expect("build rows")
		.expect("in memory rows");

		assert!(rows.int64_bucket_capacity().expect("int64 buckets") > rows.len());
		assert_eq!(
			probe_int64(JoinKind::Inner, &rows, left.num_rows(), &left, &right),
			Vec::<JoinOutputRow>::new()
		);
	}

	fn int64_batch(values: Vec<Option<i64>>) -> RecordBatch {
		let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
		RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values)) as ArrayRef])
			.expect("int64 batch")
	}

	fn key_arrays(batch: &RecordBatch) -> Vec<ArrayRef> {
		vec![batch.column(0).clone()]
	}

	fn int32_batch(values: Vec<Option<i32>>) -> RecordBatch {
		let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
		RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values)) as ArrayRef])
			.expect("int32 batch")
	}

	fn hash_int32_rows(values: &Int32Array) -> JoinBuildRows {
		let mut rows = new_join_build_rows(values.len());
		for row in 0..values.len() {
			if values.is_null(row) {
				continue;
			}
			insert_join_build_row(&mut rows, JoinKey::Int32(values.value(row)), row as u32);
		}
		rows
	}

	fn hash_int64_rows(values: &Int64Array) -> JoinBuildRows {
		let mut rows = new_join_build_rows(values.len());
		for row in 0..values.len() {
			if values.is_null(row) {
				continue;
			}
			insert_join_build_row(&mut rows, JoinKey::Int64(values.value(row)), row as u32);
		}
		rows
	}

	fn probe_int32(
		kind: JoinKind,
		build_rows: &JoinBuildRows,
		left_rows: usize,
		left_batch: &RecordBatch,
		right_batch: &RecordBatch,
	) -> Vec<JoinOutputRow> {
		probe_in_memory_join_rows(
			kind,
			JoinKeyPlan::Int32,
			build_rows,
			left_rows,
			&key_arrays(right_batch),
			right_batch.num_rows(),
			None,
			left_batch,
			right_batch,
			false,
		)
		.expect("probe rows")
		.into_vec()
	}

	fn probe_int64(
		kind: JoinKind,
		build_rows: &JoinBuildRows,
		left_rows: usize,
		left_batch: &RecordBatch,
		right_batch: &RecordBatch,
	) -> Vec<JoinOutputRow> {
		probe_in_memory_join_rows(
			kind,
			JoinKeyPlan::Int64,
			build_rows,
			left_rows,
			&key_arrays(right_batch),
			right_batch.num_rows(),
			None,
			left_batch,
			right_batch,
			false,
		)
		.expect("probe rows")
		.into_vec()
	}
}

#[cfg(test)]
mod adr0773 {
	use super::*;
	use crate::error::StorageError;
	use arrow::record_batch::RecordBatch;
	use std::cell::Cell;

	#[test]
	fn serial_build_observes_stop_within_one_interval() {
		let token = local::LocalCancel::new();
		let visited = Cell::new(0);
		let mut table = new_int64_join_build_rows(2048);
		let result = build_primitive_key_rows(
			&mut table,
			2048,
			u64::MAX,
			&[],
			&mut 0,
			BuildInsertMode::Scalar,
			|row| {
				visited.set(row + 1);
				if row == 1 {
					token.cancel();
				}
				Some(row as i64)
			},
			|_, _, _| unreachable!(),
			|table, key, row| table.insert(JoinKey::Int64(key), row),
			Some(&token),
		);
		assert!(matches!(
			result,
			Err(ExecutionError::Storage(StorageError::Cancelled))
		));
		assert_eq!(visited.get(), local::CHECK_INTERVAL);
	}

	#[test]
	fn duplicate_expansion_counts_iterations_even_for_repeated_row_ids() {
		let token = local::LocalCancel::new();
		let batch = RecordBatch::new_empty(std::sync::Arc::new(arrow::datatypes::Schema::empty()));
		let mut residual = JoinMatchResidual::new(None, &batch, &batch);
		let mut selection = crate::exec::join::Selection::new(Some(&token), "join selection");
		let rows = (0..4096).map(|n| {
			if n == 2 {
				token.cancel();
			}
			7u32
		});
		let result = append_join_matches_for_kind(
			JoinKind::Inner,
			0,
			rows,
			None,
			&mut selection,
			&mut residual,
			Some(&token),
		);
		assert!(matches!(
			result,
			Err(ExecutionError::Storage(StorageError::Cancelled))
		));
		assert_eq!(selection.len(), local::CHECK_INTERVAL);
	}
}

#[test]
fn adr0774_duplicate_run_reserves_before_expansion() {
	use super::JoinOutputRow;
	use local::memory::{QueryMemory, RetainedVec};
	let mut rows = BuildRowList::new(0);
	for row in 1..64 {
		rows.push(row);
		let mut iter = rows.rows();
		for i in 0..=row {
			assert_eq!(iter.len(), (row + 1 - i) as usize);
			assert_eq!(iter.next(), Some(i));
		}
		assert_eq!(iter.len(), 0);
	}
	let width = size_of::<JoinOutputRow>() as u64;
	let peak = 192 * width;
	for limit in [peak - 1, peak] {
		let owner = QueryMemory::new(limit);
		let cancel = local::LocalCancel::with_memory(&owner);
		let mut pairs = RetainedVec::new(Some(&cancel), "join selection");
		let run = |right| {
			rows.rows()
				.map(move |left| JoinOutputRow::Paired { left, right })
		};
		pairs.extend_checked(run(0), Some(&cancel)).unwrap();
		let result = pairs.extend_checked(run(1), Some(&cancel));
		if limit == peak {
			result.unwrap();
			assert_eq!(owner.snapshot(), (128 * width, peak, 0));
			assert_eq!(pairs.len(), 128);
			assert_eq!(pairs[127], JoinOutputRow::Paired { left: 63, right: 1 });
		} else {
			assert!(
				matches!(result, Err(ExecutionError::BudgetExhausted { producer: "join selection", requested, available, .. }) if requested.get()==peak && available.get()==limit)
			);
			assert_eq!(pairs.len(), 64);
			assert_eq!(owner.snapshot(), (64 * width, 64 * width, 0));
		}
		drop(pairs);
		assert_eq!(owner.snapshot().0, 0);
	}
}

#[test]
fn adr0774_duplicate_run_checks_cancellation_by_iteration() {
	let owner = local::memory::QueryMemory::new(1 << 20);
	let cancel = local::LocalCancel::with_memory(&owner);
	let mut pairs = local::memory::RetainedVec::new(Some(&cancel), "join selection");
	let rows = (0..4096usize).map(|i| {
		if i == 2 {
			cancel.cancel();
		}
		7u32
	});
	let result = pairs.extend_checked(rows, Some(&cancel));
	assert!(matches!(
		result,
		Err(ExecutionError::Storage(
			crate::error::StorageError::Cancelled
		))
	));
	assert_eq!(pairs.len(), local::CHECK_INTERVAL);
}

#[test]
fn adr0774_full_outer_reserves_before_marking_and_preserves_unmatched_rows() {
	use super::{JoinOutputRow, Selection, append_build_side_after_probe_rows};
	use arrow::record_batch::RecordBatch;
	let batch = RecordBatch::new_empty(std::sync::Arc::new(arrow::datatypes::Schema::empty()));
	let mut residual = JoinMatchResidual::new(None, &batch, &batch);
	let kind = JoinKind::FullOuter;
	let exact = 4 * size_of::<JoinOutputRow>() as u64;
	for limit in [exact - 1, exact, 3 * exact] {
		let owner = local::memory::QueryMemory::new(limit);
		let token = local::LocalCancel::with_memory(&owner);
		let mut selection = Selection::new(Some(&token), "join selection");
		let mut bitmap = [0u64];
		let rows = [0u32, 0, 2, 2];
		let result = append_join_matches_for_kind(
			kind,
			3,
			rows.into_iter(),
			Some(&mut bitmap),
			&mut selection,
			&mut residual,
			Some(&token),
		);
		if limit < exact {
			assert!(matches!(
				result,
				Err(ExecutionError::BudgetExhausted { .. })
			));
			assert!(selection.is_empty());
			assert_eq!(bitmap, [0]);
		} else {
			assert!(result.unwrap());
			assert_eq!(owner.snapshot().0, exact);
			assert_eq!(bitmap, [0b101]);
			assert_eq!(
				&*selection,
				&rows.map(|left| JoinOutputRow::Paired { left, right: 3 })
			);
			if limit > exact {
				append_unmatched_probe_row(kind, 4, &mut selection).unwrap();
				append_build_side_after_probe_rows(
					kind,
					3,
					Some(&bitmap),
					&mut selection,
					Some(&token),
				)
				.unwrap();
				assert_eq!(
					&selection[4..],
					&[
						JoinOutputRow::RightFillNull { right: 4 },
						JoinOutputRow::LeftFillNull { left: 1 }
					]
				);
			}
		}
		drop(selection);
		assert_eq!(owner.snapshot().0, 0);
	}
}

#[cfg(test)]
mod adr0780_keys {
	use super::*;
	use crate::exec::expr::adr0778::refusal;
	use crate::exec::join::probe_in_memory_join_rows_profiled;
	use arrow::array::StringArray;
	use arrow::record_batch::RecordBatch;
	use std::sync::Arc;

	fn composite(width: usize, rows: usize, safe: bool) -> RecordBatch {
		let text = "k".repeat(width - if safe { 6 } else { 10 });
		let a = StringArray::from(vec![text.as_str(); rows]);
		let b = StringArray::from(vec![(!safe).then_some(""); rows]);
		RecordBatch::try_from_iter([
			("a", Arc::new(a) as ArrayRef),
			("b", Arc::new(b) as ArrayRef),
		])
		.unwrap()
	}
	#[test]
	fn generic_misses_at_copy_limit_and_null_safe_routing() {
		for safe in [false, true] {
			for width in [65535, 65536, 65537] {
				let batch = composite(width, 9, safe);
				let table = new_join_build_rows(0);
				let other = 137;
				let peak = other + if width > 65536 { width as u64 } else { 0 };
				for limit in peak.saturating_sub(1).max(other)..=peak {
					let owner = local::memory::QueryMemory::new(limit);
					let cancel = local::LocalCancel::with_memory(&owner);
					let _worker = local::memory::Memory(Some(&owner))
						.reserve::<u8>(other as usize, "other worker")
						.unwrap();
					let result = probe_in_memory_join_rows_profiled(
						JoinKind::Inner,
						JoinKeyPlan::Generic,
						&table,
						0,
						batch.columns(),
						batch.num_rows(),
						None,
						&batch,
						&batch,
						safe,
						None,
						Some(&cancel),
					);
					if limit == peak {
						assert!(result.unwrap().is_empty());
						assert_eq!(owner.snapshot(), (other, peak, 0));
					} else {
						refusal(
							result.err().expect("wide probe was free"),
							"temporary join key",
							limit,
						);
						assert_eq!(owner.snapshot().0, other);
					}
				}
			}
		}
	}
	#[test]
	fn wide_hit_releases_key_before_expanding_matches() {
		let batch = composite(65537, 1, false);
		let mut rows = new_join_build_rows(1);
		let key = join_key_at(JoinKeyPlan::Generic, batch.columns(), 0, false)
			.unwrap()
			.unwrap();
		insert_join_build_row(&mut rows, key, 0);
		let owner = local::memory::QueryMemory::new(65537);
		let cancel = local::LocalCancel::with_memory(&owner);
		let result = probe_in_memory_join_rows_profiled(
			JoinKind::Inner,
			JoinKeyPlan::Generic,
			&rows,
			1,
			batch.columns(),
			1,
			None,
			&batch,
			&batch,
			false,
			None,
			Some(&cancel),
		)
		.unwrap();
		assert_eq!(result.len(), 1);
		assert_eq!(owner.snapshot().1, 65537);
		drop(result);
		assert_eq!(owner.snapshot().0, 0);
	}
	#[test]
	fn widest_insert_stages_only_one_generic_or_null_safe_key() {
		let n = BuildInsertMode::Windowed.window();
		assert!(n > 1);
		let slots = HashMap::<JoinKey, BuildRowList>::with_capacity(n).capacity()
			* (size_of::<(JoinKey, BuildRowList)>() + 16);
		for safe in [false, true] {
			let width = 65537;
			let input = composite(width, n, safe);
			// One retained key plus one fresh duplicate. Old/new overflow lists are smaller.
			let mut heap = BUILD_ROW_INLINE_OVERFLOW_CAP;
			while heap < n - 2 {
				heap *= 2;
			}
			let cap = (slots + 2 * width + heap * size_of::<u32>()) as u64;
			for limit in [cap, cap - 1] {
				let owner = local::memory::QueryMemory::new(limit);
				let cancel = local::LocalCancel::with_memory(&owner);
				let result = build_in_memory_join_rows_with_storage_with_cancel(
					JoinKeyPlan::Generic,
					input.columns(),
					n,
					limit,
					safe,
					BuildInsertMode::Windowed,
					GenericBuildKeyStorage::Owned,
					Some(&cancel),
				);
				if limit == cap {
					let rows = result.unwrap().unwrap();
					assert_eq!(owner.snapshot().1, cap);
					assert_eq!(owner.snapshot().0, rows.accounted_bytes());
					let key = join_key_at(JoinKeyPlan::Generic, input.columns(), 0, safe)
						.unwrap()
						.unwrap();
					assert_eq!(rows.get(&key).unwrap().rows().count(), n);
					drop(rows);
				} else {
					refusal(
						result.err().expect("duplicate key not held"),
						"temporary join key",
						limit,
					);
				}
				assert_eq!(owner.snapshot().0, 0);
			}
		}
	}
	#[test]
	fn small_key_is_paid_when_stored() {
		let width = 65536;
		let input = composite(width, 1, false);
		let slots = HashMap::<JoinKey, BuildRowList>::with_capacity(1).capacity()
			* (size_of::<(JoinKey, BuildRowList)>() + 16);
		let cap = (slots + width) as u64;
		for limit in [cap, cap - 1] {
			let owner = local::memory::QueryMemory::new(limit);
			let cancel = local::LocalCancel::with_memory(&owner);
			let result = build_in_memory_join_rows_with_storage_with_cancel(
				JoinKeyPlan::Generic,
				input.columns(),
				1,
				limit,
				false,
				BuildInsertMode::Windowed,
				GenericBuildKeyStorage::Owned,
				Some(&cancel),
			);
			if limit == cap {
				let rows = result.unwrap().unwrap();
				assert_eq!(owner.snapshot(), (cap, cap, 0));
				drop(rows);
			} else {
				refusal(
					result.err().expect("retained key not paid"),
					"join key",
					limit,
				);
			}
			assert_eq!(owner.snapshot().0, 0);
		}
	}
}
