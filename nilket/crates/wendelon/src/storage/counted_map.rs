//! A concurrent map that knows without a walk that it is empty (wendelon ADR 0175).
//!
//! A `DashMap` learns that it is empty by locking and reading every shard. A caller that asks for
//! every row it reads, of a map that is nearly always empty, pays for all of those locks and
//! shares them with every other reader. This type keeps a count beside the map and answers from
//! the count.
//!
//! The count is never below the number of entries: it is raised before an entry is inserted where
//! there was none, and lowered after an entry has been removed. A replacement, a change in place
//! and a removal that found nothing leave it as it is. So a count of 0 says that the map has no
//! entry. A count above 0 with no entry to be found is possible only between the two steps of one
//! write, and reads as "not empty": the answer a caller would have got a moment earlier or later.
//!
//! The map is private to this file. Nothing else can insert into it or remove from it.

use std::fmt;
use std::hash::Hash;
use std::sync::atomic::{AtomicUsize, Ordering};

use dashmap::DashMap;
use dashmap::mapref::multiple::RefMulti;
use dashmap::mapref::one::{Ref, RefMut};

#[cfg(test)]
pub(crate) mod tests;

pub(crate) struct CountedMap<K, V> {
	entries: DashMap<K, V>,
	/// Never below the number of entries in `entries`.
	count: AtomicUsize,
}

impl<K: Eq + Hash, V> Default for CountedMap<K, V> {
	fn default() -> Self {
		Self {
			entries: DashMap::new(),
			count: AtomicUsize::new(0),
		}
	}
}

impl<K: Eq + Hash + fmt::Debug, V: fmt::Debug> fmt::Debug for CountedMap<K, V> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.entries.fmt(f)
	}
}

impl<K: Eq + Hash, V> CountedMap<K, V> {
	/// One load. True only when the map has no entry.
	pub(crate) fn is_empty(&self) -> bool {
		self.count.load(Ordering::SeqCst) == 0
	}

	pub(crate) fn get(&self, key: &K) -> Option<Ref<'_, K, V>> {
		if self.is_empty() {
			return None;
		}
		self.entries.get(key)
	}

	/// For a change to the value in place. The entry stays, so the count does.
	pub(crate) fn get_mut(&self, key: &K) -> Option<RefMut<'_, K, V>> {
		if self.is_empty() {
			return None;
		}
		self.entries.get_mut(key)
	}

	pub(crate) fn contains_key(&self, key: &K) -> bool {
		!self.is_empty() && self.entries.contains_key(key)
	}

	/// Every entry. An empty map is not visited, and nothing is allocated for it.
	pub(crate) fn iter(&self) -> impl Iterator<Item = RefMulti<'_, K, V>> {
		(!self.is_empty())
			.then(|| self.entries.iter())
			.into_iter()
			.flatten()
	}

	/// The key's entry, held for a write until it is dropped.
	pub(crate) fn entry(&self, key: K) -> Entry<'_, K, V> {
		match self.entries.entry(key) {
			dashmap::Entry::Occupied(entry) => Entry::Occupied(OccupiedEntry(entry)),
			dashmap::Entry::Vacant(entry) => Entry::Vacant(VacantEntry {
				entry,
				count: &self.count,
			}),
		}
	}

	/// Inserts or replaces, and returns the value replaced.
	pub(crate) fn insert(&self, key: K, value: V) -> Option<V> {
		match self.entry(key) {
			Entry::Occupied(mut entry) => Some(entry.insert(value)),
			Entry::Vacant(entry) => {
				entry.insert(value);
				None
			}
		}
	}

	pub(crate) fn remove(&self, key: &K) -> Option<(K, V)> {
		let removed = self.entries.remove(key);
		if removed.is_some() {
			self.count.fetch_sub(1, Ordering::SeqCst);
		}
		removed
	}

	/// Removes the key's entry only when `matches` holds for it.
	pub(crate) fn remove_if(
		&self,
		key: &K,
		matches: impl FnOnce(&K, &V) -> bool,
	) -> Option<(K, V)> {
		let removed = self.entries.remove_if(key, matches);
		if removed.is_some() {
			self.count.fetch_sub(1, Ordering::SeqCst);
		}
		removed
	}

	#[cfg(test)]
	pub(crate) fn len(&self) -> usize {
		self.entries.len()
	}

	#[cfg(test)]
	pub(crate) fn count_for_test(&self) -> usize {
		self.count.load(Ordering::SeqCst)
	}
}

/// A key's place in the map, held for a write.
pub(crate) enum Entry<'a, K, V> {
	Occupied(OccupiedEntry<'a, K, V>),
	Vacant(VacantEntry<'a, K, V>),
}

/// An entry that exists. It can be read and replaced here, and not removed: a removal goes
/// through the map, which counts it.
pub(crate) struct OccupiedEntry<'a, K, V>(dashmap::mapref::entry::OccupiedEntry<'a, K, V>);

impl<K: Eq + Hash, V> OccupiedEntry<'_, K, V> {
	pub(crate) fn get(&self) -> &V {
		self.0.get()
	}

	pub(crate) fn get_mut(&mut self) -> &mut V {
		self.0.get_mut()
	}

	/// Replaces the value and returns the old one. One entry before, one after.
	pub(crate) fn insert(&mut self, value: V) -> V {
		self.0.insert(value)
	}
}

/// A key with no entry. Dropped, it inserts nothing and counts nothing.
pub(crate) struct VacantEntry<'a, K, V> {
	entry: dashmap::mapref::entry::VacantEntry<'a, K, V>,
	count: &'a AtomicUsize,
}

impl<K: Eq + Hash, V> VacantEntry<'_, K, V> {
	/// Counts the entry, then inserts it, both while this key's part of the map is held.
	pub(crate) fn insert(self, value: V) {
		self.count.fetch_add(1, Ordering::SeqCst);
		self.entry.insert(value);
	}
}
