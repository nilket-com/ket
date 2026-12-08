#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn snapshot_catch_up_survives_a_change_of_source() {
	super::super::control_only::control_only_catch_up(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn snapshot_catch_up_waits_for_the_purge_before_reopen() {
	super::super::retention_window::installed_with_another_window(true).await;
}
