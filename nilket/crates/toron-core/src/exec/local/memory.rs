//! Retained data for a single collect. No accounting work for a server context.
use super::*;
use arrow::buffer::Buffer;
use std::collections::hash_map::Entry;
use std::ops::Deref;

type Key = (usize, usize);
type Pins = HashMap<Key, Buffer>;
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

impl QueryMemory {
	pub(super) fn new(limit: u64) -> Arc<Self> {
		Arc::new(Self {
			limit,
			state: Mutex::default(),
		})
	}

	fn exhausted(&self, site: Site, requested: u64) -> ExecutionError {
		join::budget_exhausted(BudgetDimension::Memory, site, requested, self.limit)
	}

	fn admit(&self, state: &mut State, bytes: u64, site: Site) -> Result<()> {
		let total = state
			.used
			.checked_add(bytes)
			.ok_or_else(|| self.exhausted(site, u64::MAX))?;
		if total > self.limit {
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
		self.admit(&mut state, bytes, site)?;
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
	pub(in crate::exec) fn resize(&mut self, bytes: usize, site: Site) -> Result<()> {
		let Some(owner) = &self.owner else {
			return Ok(());
		};
		let bytes = u64::try_from(bytes).map_err(|_| owner.exhausted(site, u64::MAX))?;
		if bytes > self.bytes {
			owner.admit(&mut owner.state.lock().unwrap(), bytes - self.bytes, site)?;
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
		next.resize(replacement.capacity().saturating_mul(size_of::<T>()), site)?;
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

impl Deref for Batches {
	type Target = [RecordBatch];
	fn deref(&self) -> &Self::Target {
		&self.batches
	}
}

impl Batches {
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
