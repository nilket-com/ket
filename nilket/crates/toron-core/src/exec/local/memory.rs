//! Retained data for a single collect. No accounting work for a server context.
use super::*;
use arrow::buffer::Buffer;
use std::collections::hash_map::Entry;
use std::ops::Deref;

type Key = (usize, usize);
type Pins = HashMap<Key, Buffer>;
pub(in crate::exec) type ColumnLeases = Vec<Option<Arc<Lease>>>;
type Site = &'static str;
type Result<T> = std::result::Result<T, ExecutionError>;

#[derive(Default, Debug)]
struct State {
	registered: Option<Pins>,
	live: HashMap<Key, (usize, Buffer)>,
	used: u64,
	#[cfg(test)]
	peak: u64,
}

#[derive(Debug)]
pub(in crate::exec) struct QueryMemory {
	limit: u64,
	state: Mutex<State>,
}

// Declining an optional route is safe only before the first externally
// visible fold or emission. Propagate cancellation and substantive errors.
pub(in crate::exec) fn optional<T>(result: Result<T>) -> Result<Option<T>> {
	match result {
		Err(ExecutionError::BudgetExhausted {
			dimension: BudgetDimension::Memory,
			..
		}) => Ok(None),
		other => other.map(Some),
	}
}

impl Memory<'_> {
	pub(in crate::exec) fn cache_bytes(self, capacity: usize) -> Result<Charge> {
		let Some(owner) = self.0 else {
			return Ok(Charge::default());
		};
		let bytes = capacity as u64;
		owner.admit(
			&mut owner.state.lock().unwrap(),
			bytes,
			"encoded spill cache",
			owner.cache_ceiling(),
		)?;
		Ok(Charge {
			owner: Some(owner.clone()),
			bytes,
		})
	}
	pub(in crate::exec) fn cache_batch(self, batch: &RecordBatch) -> Result<Option<Arc<Lease>>> {
		let Some(owner) = self.0 else { return Ok(None) };
		owner.hold_transferring(
			batch.columns().iter().map(|a| a.as_ref()),
			"decoded spill cache",
			&mut Charge::default(),
			owner.cache_ceiling(),
		)
	}

	pub(in crate::exec) fn try_local<T>(self, result: Result<T>) -> Result<Option<T>> {
		if self.0.is_some() {
			optional(result)
		} else {
			result.map(Some)
		}
	}

	pub(in crate::exec) fn remaining(self, server_cap: u64) -> u64 {
		self.0.map_or(server_cap, |owner| {
			owner.limit - owner.state.lock().unwrap().used
		})
	}
}

impl QueryMemory {
	pub(in crate::exec) fn new(limit: u64) -> Arc<Self> {
		Arc::new(Self {
			limit,
			state: Mutex::default(),
		})
	}

	fn exhausted(&self, site: Site, requested: u64) -> ExecutionError {
		join::budget_exhausted(BudgetDimension::Memory, site, requested, self.limit)
	}

	// A local cache insertion must leave at least one quarter of the
	// query limit for required work. Check under the admission lock.
	fn cache_ceiling(&self) -> u64 {
		self.limit - self.limit.div_ceil(4)
	}

	fn admit(&self, state: &mut State, bytes: u64, site: Site, ceiling: u64) -> Result<()> {
		let total = state
			.used
			.checked_add(bytes)
			.ok_or_else(|| self.exhausted(site, u64::MAX))?;
		if total > ceiling {
			return Err(self.exhausted(site, total));
		}
		state.used = total;
		#[cfg(test)]
		{
			state.peak = state.peak.max(total);
		}
		Ok(())
	}

	fn visit(&self, pins: &mut Pins, buf: &Buffer, site: Site) -> Result<()> {
		let capacity = buf.capacity();
		if buf
			.ptr_offset()
			.checked_add(buf.len())
			.is_none_or(|end| end > capacity)
		{
			return Err(self.exhausted(site, u64::MAX));
		}
		if capacity != 0 {
			pins.entry((buf.data_ptr().as_ptr() as usize, capacity))
				.or_insert_with(|| buf.clone());
		}
		Ok(())
	}

	fn walk(&self, pins: &mut Pins, column: &dyn Array, site: Site) -> Result<()> {
		// to_data may omit a physical all-valid bitmap.
		if let Some(nulls) = column.nulls() {
			self.visit(pins, nulls.buffer(), site)?;
		}
		let data = column.to_data();
		let mut pending = vec![&data];
		while let Some(data) = pending.pop() {
			if let Some(nulls) = data.nulls() {
				self.visit(pins, nulls.buffer(), site)?;
			}
			for buf in data.buffers() {
				self.visit(pins, buf, site)?;
			}
			pending.extend(data.child_data());
		}
		Ok(())
	}

	pub(super) fn register<'a>(
		&self,
		batches: impl IntoIterator<Item = &'a RecordBatch>,
		cancel: &LocalCancel,
	) -> Result<()> {
		let mut pins = Pins::new();
		check(Some(cancel))?;
		for batch in batches {
			check(Some(cancel))?;
			for column in batch.columns() {
				self.walk(&mut pins, column.as_ref(), "registered batches")?;
			}
		}
		check(Some(cancel))?;
		let mut state = self.state.lock().unwrap();
		if state.registered.is_some() {
			return Err(ExecutionError::InvalidExpression {
				message: "registered batches already supplied".into(),
			});
		}
		state.registered = Some(pins);
		Ok(())
	}

	fn hold<'a>(
		self: &Arc<Self>,
		arrays: impl IntoIterator<Item = &'a dyn Array>,
		site: Site,
	) -> Result<Option<Arc<Lease>>> {
		self.hold_transferring(arrays, site, &mut Charge::default(), self.limit)
	}

	fn hold_transferring<'a>(
		self: &Arc<Self>,
		arrays: impl IntoIterator<Item = &'a dyn Array>,
		site: Site,
		credit: &mut Charge,
		ceiling: u64,
	) -> Result<Option<Arc<Lease>>> {
		let mut pins = Pins::new();
		for array in arrays {
			self.walk(&mut pins, array, site)?;
		}
		let mut keys = Vec::with_capacity(pins.len());
		let mut state = self.state.lock().unwrap();
		let mut bytes = 0u64;
		for &key in pins.keys() {
			if state
				.registered
				.as_ref()
				.is_some_and(|set| set.contains_key(&key))
			{
				continue;
			}
			if let Some((count, _)) = state.live.get(&key) {
				count
					.checked_add(1)
					.ok_or_else(|| self.exhausted(site, u64::MAX))?;
			} else {
				bytes = u64::try_from(key.1)
					.ok()
					.and_then(|n| bytes.checked_add(n))
					.ok_or_else(|| self.exhausted(site, u64::MAX))?;
			}
			keys.push(key);
		}
		if keys.is_empty() {
			return Ok(None);
		}
		// Transfer owned vector backing into Arrow without briefly releasing
		// the budget to a worker or charging the same allocation twice.
		let moved = credit.bytes.min(bytes);
		self.admit(&mut state, bytes - moved, site, ceiling)?;
		credit.bytes -= moved;
		for &key in &keys {
			match state.live.entry(key) {
				Entry::Occupied(mut e) => e.get_mut().0 += 1,
				Entry::Vacant(e) => {
					e.insert((1, pins[&key].clone()));
				}
			}
		}
		drop(state);
		Ok(Some(Arc::new(Lease {
			owner: self.clone(),
			keys,
		})))
	}
}

#[derive(Debug)]
pub(in crate::exec) struct Lease {
	owner: Arc<QueryMemory>,
	keys: Vec<Key>,
}

impl Drop for Lease {
	fn drop(&mut self) {
		let mut retired = Vec::with_capacity(self.keys.len());
		let mut state = self.owner.state.lock().unwrap();
		for key in &self.keys {
			let (count, _) = state.live.get_mut(key).expect("live allocation");
			*count -= 1;
			if *count == 0 {
				retired.push(state.live.remove(key).expect("last holder").1);
				state.used -= key.1 as u64;
			}
		}
		drop(state);
		drop(retired);
	}
}

#[derive(Default, Debug)]
pub(in crate::exec) struct Charge {
	owner: Option<Arc<QueryMemory>>,
	bytes: u64,
}

impl Charge {
	pub(in crate::exec) fn tree_value<'a, K: Ord, V>(
		&mut self,
		map: &'a mut std::collections::BTreeMap<K, V>,
		key: K,
		init: impl FnOnce() -> V,
		site: Site,
	) -> Result<&'a mut V> {
		match map.entry(key) {
			std::collections::btree_map::Entry::Occupied(slot) => Ok(slot.into_mut()),
			std::collections::btree_map::Entry::Vacant(slot) => {
				self.add(size_of::<(K, V)>(), site)?;
				Ok(slot.insert(init()))
			}
		}
	}
	fn transfer<'a>(
		mut self,
		arrays: impl IntoIterator<Item = &'a dyn Array>,
		site: Site,
	) -> Result<Option<Arc<Lease>>> {
		let Some(owner) = self.owner.clone() else {
			return Ok(None);
		};
		owner.hold_transferring(arrays, site, &mut self, owner.limit)
	}

	pub(in crate::exec) fn into_array(
		self,
		array: &dyn Array,
		site: Site,
	) -> Result<Option<Arc<Lease>>> {
		self.transfer([array], site)
	}

	pub(in crate::exec) fn into_batch(self, batch: RecordBatch, site: Site) -> Result<Batches> {
		if !self.active() {
			return Memory(None).single(batch, site);
		}
		let lease = self.transfer(batch.columns().iter().map(|a| a.as_ref()), site)?;
		Ok(Batches {
			batches: vec![batch],
			leases: vec![lease],
		})
	}

	pub(in crate::exec) fn release(&mut self, bytes: usize) {
		if bytes != 0
			&& let Some(owner) = &self.owner
		{
			self.bytes -= bytes as u64;
			owner.state.lock().unwrap().used -= bytes as u64;
		}
	}

	pub(in crate::exec) fn memory(&self) -> Memory<'_> {
		Memory(self.owner.as_ref())
	}
	pub(in crate::exec) fn active(&self) -> bool {
		self.owner.is_some()
	}
	pub(in crate::exec) fn add(&mut self, bytes: usize, site: Site) -> Result<()> {
		let Some(owner) = &self.owner else {
			return Ok(());
		};
		let total = usize::try_from(self.bytes)
			.ok()
			.and_then(|n| n.checked_add(bytes))
			.ok_or_else(|| owner.exhausted(site, u64::MAX))?;
		self.resize(total, site)
	}
	// Both reservations have already been admitted by the same ledger.
	pub(in crate::exec) fn merge(&mut self, mut other: Self) {
		if let (Some(a), Some(b)) = (&self.owner, &other.owner) {
			debug_assert!(Arc::ptr_eq(a, b));
		}
		if self.owner.is_none() {
			self.owner = other.owner.take();
		}
		self.bytes += std::mem::take(&mut other.bytes);
	}

	// Move an already charged payload into a container on this ledger.
	pub(in crate::exec) fn take_from(&mut self, source: &mut Self, bytes: usize) {
		if let (Some(a), Some(b)) = (&self.owner, &source.owner) {
			debug_assert!(Arc::ptr_eq(a, b));
			source.bytes -= bytes as u64;
			self.bytes += bytes as u64;
		}
	}
	pub(in crate::exec) fn set(&mut self, bytes: u64, site: Site) -> Result<()> {
		self.resize(usize::try_from(bytes).unwrap_or(usize::MAX), site)
	}

	pub(in crate::exec) fn resize(&mut self, bytes: usize, site: Site) -> Result<()> {
		let Some(owner) = &self.owner else {
			return Ok(());
		};
		let bytes = u64::try_from(bytes).map_err(|_| owner.exhausted(site, u64::MAX))?;
		if bytes > self.bytes {
			owner.admit(
				&mut owner.state.lock().unwrap(),
				bytes - self.bytes,
				site,
				owner.limit,
			)?;
		} else if bytes < self.bytes {
			owner.state.lock().unwrap().used -= self.bytes - bytes;
		}
		self.bytes = bytes;
		Ok(())
	}
}

impl Drop for Charge {
	fn drop(&mut self) {
		if self.bytes != 0
			&& let Some(owner) = &self.owner
		{
			owner.state.lock().unwrap().used -= self.bytes;
		}
	}
}

#[derive(Clone, Copy, Default)]
pub(in crate::exec) struct Memory<'a>(pub(in crate::exec) Option<&'a Arc<QueryMemory>>);

impl ExecutionContext {
	pub(in crate::exec) fn memory(&self) -> Memory<'_> {
		Memory(self.local.as_ref().map(|s| &s.memory))
	}
}

impl Memory<'_> {
	pub(in crate::exec) fn hash_capacity<K, V, S: std::hash::BuildHasher + Clone>(
		self,
		map: &mut HashMap<K, V, S>,
		charge: &mut Charge,
		site: Site,
	) -> Result<()>
	where
		K: Eq + std::hash::Hash,
	{
		let Some(owner) = self.0 else { return Ok(()) };
		if map.len() < map.capacity() {
			return Ok(());
		}
		let n = map
			.len()
			.checked_add(1)
			.ok_or_else(|| owner.exhausted(site, u64::MAX))?;
		let width = size_of::<(K, V)>() + 16;
		let mut next = self.reserve::<u8>(n.saturating_mul(width), site)?;
		let mut replacement = HashMap::with_hasher(map.hasher().clone());
		replacement
			.try_reserve(n)
			.map_err(|_| owner.exhausted(site, u64::MAX))?;
		next.resize(replacement.capacity().saturating_mul(width), site)?;
		replacement.extend(map.drain());
		*map = replacement;
		*charge = next;
		Ok(())
	}
	pub(in crate::exec) fn grow_shared<T>(
		self,
		vec: &mut Vec<T>,
		charge: &mut Charge,
		site: Site,
	) -> Result<()> {
		if self.0.is_none() || vec.len() < vec.capacity() {
			return Ok(());
		}
		let old = vec.capacity().saturating_mul(size_of::<T>());
		let mut pending = Charge::default();
		self.grow(vec, &mut pending, 1, site)?;
		charge.merge(pending);
		charge.release(old);
		Ok(())
	}

	// A replacement is fully paid for while the old allocation is still live.
	pub(in crate::exec) fn grow<T>(
		self,
		vec: &mut Vec<T>,
		charge: &mut Charge,
		additional: usize,
		site: Site,
	) -> Result<()> {
		let Some(owner) = self.0 else { return Ok(()) };
		if additional <= vec.capacity() - vec.len() {
			return Ok(());
		}
		let needed = vec
			.len()
			.checked_add(additional)
			.ok_or_else(|| owner.exhausted(site, u64::MAX))?;
		let capacity = needed.max(vec.capacity().saturating_mul(2)).max(4);
		let mut next = self.reserve::<T>(capacity, site)?;
		let mut replacement = Vec::new();
		replacement
			.try_reserve_exact(capacity)
			.map_err(|_| owner.exhausted(site, u64::MAX))?;
		next.resize(
			replacement
				.capacity()
				.checked_mul(size_of::<T>())
				.ok_or_else(|| owner.exhausted(site, u64::MAX))?,
			site,
		)?;
		replacement.append(vec);
		*vec = replacement;
		*charge = next;
		Ok(())
	}
	pub(in crate::exec) fn keep(
		self,
		leases: &mut Vec<Option<Arc<Lease>>>,
		array: &ArrayRef,
		site: Site,
	) -> Result<()> {
		if self.0.is_some() {
			leases.push(self.array(array.as_ref(), site)?);
		}
		Ok(())
	}
	pub(in crate::exec) fn reserve<T>(self, count: usize, site: Site) -> Result<Charge> {
		let Some(owner) = self.0 else {
			return Ok(Charge::default());
		};
		let mut charge = Charge {
			owner: Some(owner.clone()),
			bytes: 0,
		};
		charge.resize(
			count
				.checked_mul(size_of::<T>())
				.ok_or_else(|| owner.exhausted(site, u64::MAX))?,
			site,
		)?;
		Ok(charge)
	}

	pub(in crate::exec) fn batch(
		self,
		batch: &RecordBatch,
		site: Site,
	) -> Result<Option<Arc<Lease>>> {
		match self.0 {
			Some(owner) => owner.hold(batch.columns().iter().map(|a| a.as_ref()), site),
			None => Ok(None),
		}
	}

	pub(in crate::exec) fn array(
		self,
		array: &dyn Array,
		site: Site,
	) -> Result<Option<Arc<Lease>>> {
		match self.0 {
			Some(owner) => owner.hold([array], site),
			None => Ok(None),
		}
	}

	pub(in crate::exec) fn single(self, batch: RecordBatch, site: Site) -> Result<Batches> {
		let mut out = Batches::default();
		out.push(batch, self, site)?;
		Ok(out)
	}

	pub(in crate::exec) fn wrap(self, batches: Vec<RecordBatch>, site: Site) -> Result<Batches> {
		let mut leases = Vec::new();
		if self.0.is_some() {
			for batch in &batches {
				leases.push(self.batch(batch, site)?);
			}
		}
		Ok(Batches { batches, leases })
	}
}

// Server lists have no side vector allocation. Each local slot follows its
// batch through moves and shares an identical holder on shallow clone.
#[derive(Clone, Debug, Default)]
pub(in crate::exec) struct Batches {
	batches: Vec<RecordBatch>,
	leases: Vec<Option<Arc<Lease>>>,
}

#[cfg(test)]
impl PartialEq for Batches {
	fn eq(&self, other: &Self) -> bool {
		self.batches == other.batches
	}
}
impl Deref for Batches {
	type Target = [RecordBatch];
	fn deref(&self) -> &Self::Target {
		&self.batches
	}
}

impl Batches {
	pub(in crate::exec) fn capacity(&self) -> usize {
		self.batches.capacity()
	}
	pub(in crate::exec) fn take(
		self,
		mut limit: usize,
		cancel: Option<&LocalCancel>,
		memory: Memory<'_>,
	) -> Result<Self> {
		let mut out = Self::default();
		for (batch, lease) in self.consume() {
			check(cancel)?;
			if limit == 0 {
				break;
			}
			if batch.num_rows() == 0 {
				continue;
			}
			if batch.num_rows() > limit {
				out.push(batch.slice(0, limit), memory, "take")?;
				break;
			}
			limit -= batch.num_rows();
			out.batches.push(batch);
			if memory.0.is_some() {
				out.leases.push(lease);
			}
		}
		Ok(out)
	}
	pub(in crate::exec) fn push(
		&mut self,
		batch: RecordBatch,
		memory: Memory<'_>,
		site: Site,
	) -> Result<()> {
		if memory.0.is_some() {
			self.leases.push(memory.batch(&batch, site)?);
		}
		self.batches.push(batch);
		Ok(())
	}
	pub(in crate::exec) fn append(&mut self, mut other: Self) {
		self.batches.append(&mut other.batches);
		self.leases.append(&mut other.leases);
	}
	pub(in crate::exec) fn consume(
		self,
	) -> impl Iterator<Item = (RecordBatch, Option<Arc<Lease>>)> {
		let mut leases = self.leases.into_iter();
		self.batches
			.into_iter()
			.map(move |batch| (batch, leases.next().flatten()))
	}
	pub(in crate::exec) fn handoff(self) -> Vec<RecordBatch> {
		self.batches
	}
}

impl<'a> IntoIterator for &'a Batches {
	type Item = &'a RecordBatch;
	type IntoIter = std::slice::Iter<'a, RecordBatch>;
	fn into_iter(self) -> Self::IntoIter {
		self.iter()
	}
}
#[cfg(test)]
impl From<Vec<RecordBatch>> for Batches {
	fn from(batches: Vec<RecordBatch>) -> Self {
		Self {
			batches,
			leases: Vec::new(),
		}
	}
}

#[derive(Debug)]
pub(in crate::exec) struct RetainedVec<T> {
	data: Vec<T>,
	charge: Charge,
	site: Site,
}
impl<T> RetainedVec<T> {
	pub(in crate::exec) fn with_capacity(
		n: usize,
		cancel: Option<&LocalCancel>,
		site: Site,
	) -> Result<Self> {
		let mut result = Self::new(cancel, site);
		result
			.charge
			.resize(n.saturating_mul(size_of::<T>()), site)?;
		result
			.data
			.try_reserve_exact(n)
			.map_err(|err| ExecutionError::Kernel {
				message: err.to_string(),
			})?;
		result
			.charge
			.resize(result.data.capacity().saturating_mul(size_of::<T>()), site)?;
		Ok(result)
	}
	pub(in crate::exec) fn new(cancel: Option<&LocalCancel>, site: Site) -> Self {
		Self {
			data: Vec::new(),
			charge: Charge {
				owner: super::ledger(cancel),
				bytes: 0,
			},
			site,
		}
	}
	// The caller knows the number of matches before expansion. Keep the
	// old charge through reserve, even when the allocator can grow in place.
	#[cold]
	fn reserve_run(&mut self, additional: usize) -> Result<()> {
		let Some(owner) = self.charge.owner.as_ref() else {
			return Ok(());
		};
		let needed = self
			.data
			.len()
			.checked_add(additional)
			.ok_or_else(|| owner.exhausted(self.site, u64::MAX))?;
		let capacity = needed.max(self.data.capacity().saturating_mul(2)).max(4);
		let mut next = Memory(Some(owner)).reserve::<T>(capacity, self.site)?;
		self.data
			.try_reserve_exact(capacity - self.data.len())
			.map_err(|_| owner.exhausted(self.site, u64::MAX))?;
		// Even reserve_exact may return excess capacity. On refusal do not
		// retain a buffer that exceeds the charge while propagating the error.
		if let Err(error) = next.resize(
			self.data.capacity().saturating_mul(size_of::<T>()),
			self.site,
		) {
			self.data = Vec::new();
			self.charge.resize(0, self.site)?;
			return Err(error);
		}
		self.charge = next;
		Ok(())
	}

	pub(in crate::exec) fn extend_checked(
		&mut self,
		mut items: impl ExactSizeIterator<Item = T>,
		cancel: Option<&LocalCancel>,
	) -> Result<()> {
		let count = items.len();
		if count > self.data.capacity() - self.data.len() && self.charge.active() {
			super::check(cancel)?;
			self.reserve_run(count)?;
		}
		for i in 0..count {
			super::check_row(cancel, i)?;
			self.data
				.push(items.next().expect("exact-size match iterator"));
		}
		Ok(())
	}

	#[inline]
	pub(in crate::exec) fn push(&mut self, item: T) -> Result<()> {
		if self.data.len() == self.data.capacity() && self.charge.active() {
			self.reserve_run(1)?;
		}
		self.data.push(item);
		Ok(())
	}
	pub(in crate::exec) fn clear(&mut self) {
		self.data.clear();
	}
	#[cfg(test)]
	pub(in crate::exec) fn into_vec(self) -> Vec<T> {
		self.data
	}
}
#[cfg(test)]
impl<T: PartialEq> PartialEq for RetainedVec<T> {
	fn eq(&self, other: &Self) -> bool {
		self.data == other.data
	}
}
impl<T> Deref for RetainedVec<T> {
	type Target = [T];
	fn deref(&self) -> &Self::Target {
		&self.data
	}
}
impl<T> std::ops::DerefMut for RetainedVec<T> {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.data
	}
}
impl<'a, T> IntoIterator for &'a RetainedVec<T> {
	type Item = &'a T;
	type IntoIter = std::slice::Iter<'a, T>;
	fn into_iter(self) -> Self::IntoIter {
		self.iter()
	}
}

#[cfg(test)]
impl QueryMemory {
	pub(in crate::exec) fn snapshot(&self) -> (u64, u64, usize) {
		let state = self.state.lock().unwrap();
		(
			state.used,
			state.peak,
			state.live.values().map(|(n, _)| n).sum(),
		)
	}
}

#[cfg(test)]
mod adr0774 {
	use super::*;
	use arrow::buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
	use std::sync::Barrier;

	fn budget(error: ExecutionError, site: Site, total: u64, limit: u64) {
		assert!(
			matches!(error,ExecutionError::BudgetExhausted{dimension:BudgetDimension::Memory,producer,requested,available,..}
   if producer==site && requested.get()==total && available.get()==limit),
			"{error:?}"
		);
	}

	#[test]
	fn optional_cache_leaves_a_quarter_for_required_work() {
		let owner = QueryMemory::new(1024);
		let memory = Memory(Some(&owner));
		let batch = RecordBatch::try_from_iter([(
			"k",
			Arc::new(Int64Array::from(vec![1; 32])) as ArrayRef,
		)])
		.unwrap();
		let cache = memory.cache_bytes(512).unwrap();
		let page = memory.cache_batch(&batch).unwrap();
		assert_eq!(owner.snapshot().0, 768);
		assert!(optional(memory.cache_bytes(1)).unwrap().is_none());
		let required = memory.reserve::<u8>(256, "required").unwrap();
		drop(page);
		assert!(optional(memory.cache_batch(&batch)).unwrap().is_none());
		drop((cache, required));
		assert_eq!(owner.snapshot(), (0, 1024, 0));
	}

	#[test]
	fn prepaid_array_transfer_is_atomic_and_keeps_shared_buffers() {
		let array = Int64Array::from(vec![1; 32]);
		assert!(
			Charge::default()
				.into_array(&array, "transfer")
				.unwrap()
				.is_none()
		);
		for (limit, shared) in [(256, false), (287, false), (512, true)] {
			let owner = QueryMemory::new(limit);
			let memory = Memory(Some(&owner));
			let prior = if shared {
				memory.array(&array, "prior").unwrap()
			} else {
				None
			};
			let paid = memory
				.reserve::<u8>(if shared { 256 } else { limit as usize }, "prepaid")
				.unwrap();
			assert_eq!(owner.snapshot().0, limit);
			let held = paid.into_array(&array, "transfer").unwrap().unwrap();
			assert_eq!(owner.snapshot(), (256, limit, if shared { 2 } else { 1 }));
			drop(prior);
			assert_eq!(owner.snapshot(), (256, limit, 1));
			drop(held);
			assert_eq!(owner.snapshot(), (0, limit, 0));
		}
		let owner = QueryMemory::new(255);
		let paid = Memory(Some(&owner)).reserve::<u8>(255, "prepaid").unwrap();
		budget(
			paid.into_array(&array, "transfer").unwrap_err(),
			"transfer",
			256,
			255,
		);
		assert_eq!(owner.snapshot(), (0, 255, 0));
	}

	#[test]
	fn key_transfer_and_merge_keep_the_owner() {
		let owner = QueryMemory::new(256);
		let memory = Memory(Some(&owner));
		let mut source = memory.reserve::<u8>(256, "keys").unwrap();
		let mut target = memory.reserve::<u8>(0, "index").unwrap();
		target.take_from(&mut source, 200);
		assert_eq!(owner.snapshot(), (256, 256, 0));
		let mut empty = Charge::default();
		empty.merge(target);
		drop(source);
		assert_eq!(owner.snapshot(), (200, 256, 0));
		drop(empty);
		assert_eq!(owner.snapshot(), (0, 256, 0));
	}

	#[test]
	fn sliced_allocation_is_atomic_and_released_in_either_order() {
		let a = Int64Array::from(vec![42; 512]);
		let b = Int64Array::from(vec![1; 128]);
		let first = a.slice(11, 1);
		let second = a.slice(233, 1);
		for reverse in [false, true] {
			let owner = QueryMemory::new(5000);
			let memory = Memory(Some(&owner));
			let one = memory.array(&first, "slice").unwrap();
			let two = memory.array(&second, "slice").unwrap();
			let empty = memory.array(&a.slice(500, 0), "empty").unwrap();
			assert_eq!(owner.snapshot(), (4096, 4096, 3));
			let err = owner
				.hold([&a as &dyn Array, &b, &first], "multi")
				.unwrap_err();
			budget(err, "multi", 5120, 5000);
			assert_eq!(owner.snapshot(), (4096, 4096, 3));
			drop(empty);
			let (one, two) = if reverse { (one, two) } else { (two, one) };
			drop(one);
			assert_eq!(owner.snapshot(), (4096, 4096, 1));
			drop(two);
			let retry = memory.array(&b, "retry").unwrap();
			assert_eq!(owner.snapshot(), (1024, 4096, 1));
			drop(retry);
			budget(
				memory.reserve::<u64>(usize::MAX, "overflow").unwrap_err(),
				"overflow",
				u64::MAX,
				5000,
			);
			assert_eq!(owner.snapshot(), (0, 4096, 0));
		}
	}

	#[test]
	fn retained_columns_and_partial_iteration() {
		let wide = RecordBatch::try_from_iter([
			("a", Arc::new(Int64Array::from(vec![1; 8])) as ArrayRef),
			("b", Arc::new(Int64Array::from(vec![2; 8])) as ArrayRef),
		])
		.unwrap();
		let owner = QueryMemory::new(128);
		let memory = Memory(Some(&owner));
		let batches = memory
			.wrap(vec![wide.clone(), wide.clone()], "wide")
			.unwrap();
		let mut iter = batches.consume();
		let (source, lease) = iter.next().unwrap();
		let projected = memory
			.single(source.project(&[1, 1]).unwrap(), "project")
			.unwrap();
		drop((source, lease, iter));
		assert_eq!(owner.snapshot(), (64, 128, 1));
		let other = memory.reserve::<u64>(8, "other").unwrap();
		let copy = projected.clone();
		drop(projected);
		assert_eq!(owner.snapshot(), (128, 128, 1));
		drop((other, copy));
		assert_eq!(owner.snapshot(), (0, 128, 0));
	}

	#[test]
	fn validity_boolean_offsets_utf8_and_registration() {
		let values = ScalarBuffer::from(vec![1i64; 16]);
		let nulls = NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(vec![255u8; 2]), 0, 16));
		let registered = RecordBatch::try_from_iter([(
			"k",
			Arc::new(Int64Array::new(values.clone(), None)) as ArrayRef,
		)])
		.unwrap();
		let owner = QueryMemory::new(2);
		owner.register([&registered], &LocalCancel::new()).unwrap();
		drop(registered);
		let all_valid = Int64Array::new(values, Some(nulls.clone()));
		let bits = BooleanArray::new(nulls.inner().clone(), Some(nulls)).slice(3, 9);
		let held = owner
			.hold([&all_valid as &dyn Array, &bits], "bitmap")
			.unwrap();
		assert_eq!(owner.snapshot(), (2, 2, 1));
		drop(held);
		let strings = StringArray::from(vec![Some("hello"), None, Some("world")]);
		let bytes = strings
			.to_data()
			.buffers()
			.iter()
			.map(Buffer::capacity)
			.sum::<usize>()
			+ strings.nulls().unwrap().buffer().capacity();
		let owner = QueryMemory::new(bytes as u64);
		let held = owner
			.hold([&strings as &dyn Array, &strings.slice(1, 1)], "string")
			.unwrap();
		assert_eq!(owner.snapshot(), (bytes as u64, bytes as u64, 3));
		drop(held);
		assert_eq!(owner.snapshot().0, 0);
	}

	#[test]
	fn concurrent_first_and_last_holders() {
		let owner = QueryMemory::new(64);
		let values = Int64Array::from(vec![7; 8]);
		let barrier = Barrier::new(3);
		std::thread::scope(|scope| {
			for _ in 0..2 {
				scope.spawn(|| {
					barrier.wait();
					let _lease = Memory(Some(&owner)).array(&values, "shared").unwrap();
					barrier.wait();
					barrier.wait();
				});
			}
			barrier.wait();
			barrier.wait();
			assert_eq!(owner.snapshot(), (64, 64, 2));
			barrier.wait();
		});
		assert_eq!(owner.snapshot(), (0, 64, 0));
	}

	#[test]
	fn replacement_overlap_and_rollback() {
		for limit in [47, 48] {
			let owner = QueryMemory::new(limit);
			let memory = Memory(Some(&owner));
			let mut charge = Charge::default();
			let mut vec = Vec::<u32>::new();
			memory.grow(&mut vec, &mut charge, 1, "grow").unwrap();
			vec.extend(0..4);
			let next = memory.grow(&mut vec, &mut charge, 1, "grow");
			if limit == 47 {
				budget(next.unwrap_err(), "grow", 48, 47);
				assert_eq!(owner.snapshot(), (16, 16, 0));
			} else {
				next.unwrap();
				assert_eq!(owner.snapshot(), (32, 48, 0));
			}
			assert_eq!(vec, [0, 1, 2, 3]);
			drop((vec, charge));
			assert_eq!(owner.snapshot().0, 0);
		}
	}
}
