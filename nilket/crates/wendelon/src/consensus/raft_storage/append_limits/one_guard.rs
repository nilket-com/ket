//! DC-401: whether a replication read is of an ended leadership, and what it reads, is decided
//! in one step. If the log could be replaced between the two, a read that was judged current
//! would hand out the later leader's entries under the old stream.
use super::*;
use openraft::{CommittedLeaderId, LogId};

#[tokio::test]
async fn a_read_judged_current_gives_no_entry_of_a_later_leader() {
	let dir = TestDir::new("dc401-one-guard");
	let mut log = WendelonLogStore::open_in_mode_for_test(&dir, 128 * 1024 * 1024, MODE)
		.await
		.unwrap();
	let history = history::build(64, false);
	log.blocking_append(history.entries.clone()).await.unwrap();
	// Node 2's own tail 65..=256 of an earlier term, then it leads under (4, 2).
	stale::seed_tail(&mut log, &history, 256).await;
	let old_tail = CommittedLeaderId::new(2, 2);
	log.save_vote(&Vote::new_committed(4, 2)).await.unwrap();
	let mut reader = log.get_log_reader().await;
	let (entered, release) = log.hold_limited_read_for_test();
	let read = tokio::spawn(async move {
		let got = reader.limited_get_log_entries(128, 258).await;
		(reader, got)
	});
	tokio::time::timeout(WATCHDOG, entered.acquire())
		.await
		.expect("premise: the read was judged current and is held")
		.unwrap()
		.forget();
	// A later leader: its committed vote, the cut, and its own entries at the same indices.
	let mut writer = log.clone();
	let mut replaced = tokio::spawn(async move {
		writer.save_vote(&Vote::new_committed(5, 1)).await.unwrap();
		writer.truncate(LogId::new(old_tail, 65)).await.unwrap();
		writer
			.blocking_append((65..=140).map(|index| Entry::<Config> {
				log_id: LogId::new(CommittedLeaderId::new(5, 1), index),
				payload: EntryPayload::Blank,
			}))
			.await
			.unwrap();
	});
	// The replacement has a second to finish while the read is held. It must not be able to.
	let replaced_meanwhile = tokio::time::timeout(Duration::from_secs(1), &mut replaced)
		.await
		.is_ok();
	release.add_permits(1);
	let (mut reader, got) = read.await.unwrap();
	let got = got.unwrap();
	if !replaced_meanwhile {
		replaced.await.unwrap();
	}
	let later = got
		.iter()
		.map(|entry| entry.log_id)
		.filter(|id| id.leader_id != old_tail)
		.collect::<Vec<_>>();
	assert!(
		!got.is_empty() && later.is_empty(),
		"a read judged before the later leader's vote was saved gave {} entries, of which these are the later leader's: {later:?}",
		got.len()
	);
	assert!(
		!replaced_meanwhile,
		"the log was replaced while a read that was already judged had not read yet"
	);
	// The same handle, asked again, is judged anew.
	let next = reader.limited_get_log_entries(128, 258).await.unwrap();
	assert!(
		matches!(
			next.as_slice(),
			[Entry {
				payload: EntryPayload::Normal(WendelonRequest::ObsoleteRead(_)),
				..
			}]
		),
		"{next:?}"
	);
}
