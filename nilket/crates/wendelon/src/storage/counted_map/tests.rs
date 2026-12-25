//! Wendelon ADR 0175: the count beside the map.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::{CountedMap, Entry};

/// How long a check may wait for a map before a test says that it visited the map. A check that
/// does not visit it answers at once, so the passing side does not depend on this.
const ANSWER_WAIT: Duration = Duration::from_secs(5);

/// What `check` answered on another thread while `held` was held here, or `None` when it had not
/// answered after the wait. `held` is released before the thread is joined.
pub(crate) fn answered_while_held<Held, Answer: Send>(
	held: Held,
	check: impl FnOnce() -> Answer + Send,
) -> Option<Answer> {
	std::thread::scope(|scope| {
		let (sender, receiver) = std::sync::mpsc::channel();
		scope.spawn(move || {
			let _ = sender.send(check());
		});
		let answer = receiver.recv_timeout(ANSWER_WAIT).ok();
		drop(held);
		answer
	})
}

/// The count, the entries, and whether the map says that it is empty.
fn counted(map: &CountedMap<u32, &'static str>) -> (usize, usize, bool) {
	(map.count_for_test(), map.len(), map.is_empty())
}

#[test]
fn the_count_is_the_number_of_entries_after_every_kind_of_write() {
	let map = CountedMap::default();
	assert_eq!(counted(&map), (0, 0, true), "a new map");

	assert_eq!(map.insert(1, "a"), None);
	assert_eq!(counted(&map), (1, 1, false), "an insert of a new key");
	assert_eq!(map.insert(1, "b"), Some("a"));
	assert_eq!(counted(&map), (1, 1, false), "an insert that replaces");

	match map.entry(2) {
		Entry::Vacant(entry) => entry.insert("c"),
		Entry::Occupied(_) => panic!("key 2 has no entry yet"),
	}
	assert_eq!(counted(&map), (2, 2, false), "a vacant entry filled");
	match map.entry(2) {
		Entry::Occupied(mut entry) => {
			assert_eq!(*entry.get(), "c");
			assert_eq!(entry.insert("d"), "c");
			*entry.get_mut() = "e";
		}
		Entry::Vacant(_) => panic!("key 2 has an entry"),
	}
	assert_eq!(counted(&map), (2, 2, false), "an occupied entry replaced");
	drop(map.entry(3));
	assert_eq!(counted(&map), (2, 2, false), "a vacant entry dropped");
	assert!(!map.contains_key(&3), "and it inserted nothing");

	*map.get_mut(&1).unwrap() = "f";
	assert_eq!(counted(&map), (2, 2, false), "a change in place");
	assert_eq!(map.get(&1).map(|entry| *entry.value()), Some("f"));
	assert_eq!(map.get(&2).map(|entry| *entry.value()), Some("e"));

	assert_eq!(map.remove(&3), None);
	assert_eq!(map.remove_if(&3, |_, _| true), None);
	assert_eq!(counted(&map), (2, 2, false), "a removal that found nothing");
	assert_eq!(map.remove_if(&1, |_, _| false), None);
	assert_eq!(counted(&map), (2, 2, false), "a removal that did not match");
	assert_eq!(map.remove_if(&1, |_, _| true), Some((1, "f")));
	assert_eq!(counted(&map), (1, 1, false), "a removal that matched");
	assert_eq!(map.remove(&2), Some((2, "e")));
	assert_eq!(counted(&map), (0, 0, true), "the last entry removed");
	assert_eq!(map.remove(&2), None);
	assert_eq!(map.remove_if(&1, |_, _| true), None);
	assert_eq!(counted(&map), (0, 0, true), "a removal repeated");

	assert_eq!(map.insert(1, "g"), None);
	assert_eq!(counted(&map), (1, 1, false), "and a key inserted again");
	let mut entries: Vec<_> = map
		.iter()
		.map(|entry| (*entry.key(), *entry.value()))
		.collect();
	entries.sort_unstable();
	assert_eq!(entries, vec![(1, "g")]);
}

/// One part of an empty map is held for a write, as an insert in flight holds it. No read visits
/// the map: each answers "nothing" from the count, on the key that is held too.
#[test]
fn every_read_of_an_empty_map_answers_while_a_part_of_it_is_held_for_a_write() {
	let map = CountedMap::<u32, &'static str>::default();
	let answers = [
		answered_while_held(map.entry(7), || map.is_empty()),
		answered_while_held(map.entry(7), || map.get(&7).is_none()),
		answered_while_held(map.entry(7), || map.get_mut(&7).is_none()),
		answered_while_held(map.entry(7), || !map.contains_key(&7)),
		answered_while_held(map.entry(7), || map.iter().next().is_none()),
	];
	assert_eq!(
		answers,
		[Some(true); 5],
		"is_empty, get, get_mut, contains_key and iter, in that order"
	);
	assert_eq!(counted(&map), (0, 0, true), "and nothing was inserted");
}

/// A conditional removal asks its condition while the entry is still there, so the count is not
/// lowered yet: the map does not say that it is empty before the entry is gone.
#[test]
fn the_count_is_lowered_after_the_entry_is_removed_and_not_before() {
	let map = CountedMap::default();
	map.insert(1, "a");
	let mut empty_while_asked = None;
	let removed = map.remove_if(&1, |_, _| {
		empty_while_asked = Some(map.is_empty());
		true
	});
	assert_eq!(removed, Some((1, "a")));
	assert_eq!(
		empty_while_asked,
		Some(false),
		"while the condition was asked"
	);
	assert_eq!(counted(&map), (0, 0, true), "after the removal");
}

/// How often the readers must have met the entry before the writer stops.
const MEETINGS: usize = 20_000;
/// The writer gives up after this many rounds if the readers have not met the entry that often.
const MOST_ROUNDS: usize = 50_000_000;

/// One thread inserts and removes one key. Three others take the key's entry; while they hold it
/// occupied, no write to it is between its two steps, so the map must not say that it is empty.
/// The order of the count and the map inside a write can only be seen by writers that run.
#[test]
fn the_map_never_says_empty_while_its_entry_is_held_and_writers_run() {
	let map = CountedMap::<u32, usize>::default();
	let met = AtomicUsize::new(0);
	let said_empty = AtomicUsize::new(0);
	let done = AtomicBool::new(false);
	let rounds = std::thread::scope(|scope| {
		for _ in 0..3 {
			scope.spawn(|| {
				while !done.load(Ordering::SeqCst) {
					if let Entry::Occupied(_held) = map.entry(7) {
						if map.is_empty() {
							said_empty.fetch_add(1, Ordering::SeqCst);
						}
						met.fetch_add(1, Ordering::SeqCst);
					}
				}
			});
		}
		let mut rounds = 0;
		while met.load(Ordering::SeqCst) < MEETINGS && rounds < MOST_ROUNDS {
			assert_eq!(map.insert(7, rounds), None);
			assert_eq!(map.remove(&7), Some((7, rounds)));
			rounds += 1;
		}
		done.store(true, Ordering::SeqCst);
		rounds
	});
	let met = met.load(Ordering::SeqCst);
	eprintln!("ADR0175 order: {rounds} rounds, the entry met {met} times");
	assert!(
		met >= MEETINGS,
		"premise: the readers met the entry {met} times in {rounds} rounds"
	);
	assert_eq!(
		said_empty.load(Ordering::SeqCst),
		0,
		"the map said that it was empty while its entry was held"
	);
	assert_eq!(counted_usize(&map), (0, 0, true), "and it ends empty");
}

fn counted_usize(map: &CountedMap<u32, usize>) -> (usize, usize, bool) {
	(map.count_for_test(), map.len(), map.is_empty())
}
