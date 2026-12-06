use super::*;
use crate::network::data_server::write_stall_trace::deadlines::{DeadlineRecord, DeadlineTrace};

const TIMELINE_DEADLINE_MS: u64 = 2_000;

async fn traced_cluster() -> (Cluster, u32, TableSchemaDescriptor) {
	ready_with(Cluster::start_with(|_, config| {
		config.write_stall_trace = true;
		config.data_ring_lease_ttl = std::time::Duration::from_secs(60);
		None
	}))
	.await
}

fn only_deadline(
	trace: &DeadlineTrace,
	watermark: u64,
	meta: &TableWriteRequestMeta,
) -> DeadlineRecord {
	let (recorded, records) = trace.snapshot();
	assert!(recorded - watermark <= records.len() as u64);
	let records: Vec<_> = records
		.into_iter()
		.filter(|record| record.seq > watermark && record.identity == meta.parent_write_id)
		.collect();
	let [record] = records.as_slice() else {
		panic!("ADR 0140 expected one deadline observation of the sent identity: {records:?}");
	};
	assert_eq!(record.attempts_remaining, meta.attempts_remaining());
	assert_eq!(record.budget_ms, meta.deadline_remaining_millis);
	assert!(record.entered < record.answered);
	*record
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn verifier_deadline_timeline_records_expiry_before_claim() {
	let (cluster, leader, descriptor) = traced_cluster().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
	let node = cluster.node(primary);
	let mut meta = write_meta(&descriptor, 1, uuid_v7());
	meta.deadline_remaining_millis = TIMELINE_DEADLINE_MS;
	let key = key_of(&descriptor, &meta);
	let trace = &node.data_server.write_stall_trace().unwrap().deadlines;
	let (watermark, _) = trace.snapshot();
	let (reached, release) = node
		.data_server
		.pause_coordinator_for_test(PauseStage::AfterAbsent);
	let held = ReleaseOnDrop(release);

	let mut write =
		StreamedWrite::send(&cluster, primary, meta, rows(&descriptor, &[id]), false).await;
	until_reached("before the attempt claims Reserve", &reached).await;
	let answer = answer_while_held("before claim", &mut write, &node.pool).await;
	assert_deadline_answer(&answer, "before claim");
	assert_eq!(answer.write.echoed_write_id, meta.parent_write_id);
	handler_end("before claim", &mut write).await.unwrap();
	let record = only_deadline(trace, watermark, &meta);
	assert!(!record.claimed);
	assert_eq!(record.children_started, None);
	assert_eq!(record.children_done, None);
	assert_eq!(record.completed_after_answer, None);
	drop(held);
	assert!(record_of(&cluster, key).await.is_none());
	shut_down(cluster).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn verifier_deadline_timeline_separates_the_owned_answer_and_completion() {
	let (cluster, leader, descriptor) = traced_cluster().await;
	let (id, primary) = row_off_the_leader(&cluster, leader, &descriptor, 1).await;
	let node = cluster.node(primary);
	let mut meta = write_meta(&descriptor, 1, uuid_v7());
	meta.deadline_remaining_millis = TIMELINE_DEADLINE_MS;
	let key = key_of(&descriptor, &meta);
	let trace = &node.data_server.write_stall_trace().unwrap().deadlines;
	let (watermark, _) = trace.snapshot();
	let (reached, release) = node
		.data_server
		.pause_coordinator_for_test(PauseStage::BeforeHolderWrite);
	let held = ReleaseOnDrop(release);

	let mut write =
		StreamedWrite::send(&cluster, primary, meta, rows(&descriptor, &[id]), false).await;
	until_reached("during claimed child work", &reached).await;
	let answer = answer_while_held("during claimed child work", &mut write, &node.pool).await;
	assert_deadline_answer(&answer, "during claimed child work");
	assert_eq!(answer.write.echoed_write_id, meta.parent_write_id);
	assert!(!write.handler.is_finished());
	let before_release = only_deadline(trace, watermark, &meta);
	assert!(before_release.claimed);
	let (children_started, children) = before_release.children_started.expect("DC-290 child start");
	assert_eq!(children, 1);
	assert!(
		before_release.entered <= children_started && children_started <= before_release.answered
	);
	assert_eq!(before_release.children_done, None);
	assert_eq!(before_release.completed_after_answer, None);
	let reserved = record_of(&cluster, key).await.unwrap();
	assert_eq!(reserved.status, ParentStatus::Reserved);

	drop(held);
	handler_end("after claimed child work", &mut write)
		.await
		.unwrap();
	let completed = only_deadline(trace, watermark, &meta);
	assert!(
		completed
			.completed_after_answer
			.expect("the owned attempt ended")
			> completed.answered
	);
	assert_eq!(
		DeadlineRecord {
			completed_after_answer: None,
			..completed
		},
		before_release,
		"completion cannot change the answer's snapshot"
	);
	let records = records_of(&cluster, key).await;
	assert_eq!(records.len(), 1);
	assert_eq!(records[0].rsv, reserved.rsv);
	assert_eq!(records[0].claim, reserved.claim);
	assert!(matches!(records[0].status, ParentStatus::Accepted { .. }));
	shut_down(cluster).await;
}
