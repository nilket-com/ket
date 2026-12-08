#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_positive_control_grant_is_reestablished_after_adjudication() {
	super::classify_dense_lease_lapse(false, true).await;
}
