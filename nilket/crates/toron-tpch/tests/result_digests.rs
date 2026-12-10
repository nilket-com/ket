//! The 22 strict TPC-H queries at sf 0.01: each result's canonical digest and row count,
//! pinned in `tests/fixtures/result_digests/tpch_sf_0_01.txt`.
//!
//! Each query runs once through `run_perf_query` in `strict` mode. That is the same SQL, the
//! same strict table constructors and the same load, plan, bind and execute function
//! (`execute_query_with_tables_timed`) that the `run_strict_*` and `check_strict_*` rails use,
//! and it is the one public entry that returns both the full-row-lex digest and the row count
//! of a single execution.

#[path = "support/fixture_file.rs"]
mod fixture_file;

use fixture_file::{FixtureFile, Outcome, hex};
use toron_tpch::run_perf_query;
use toron_tpch::telemetry::{PerfAttempt, Status};

const SCALE_FACTOR: f64 = 0.01;

const QUERIES: [&str; 22] = [
	"q01", "q02", "q03", "q04", "q05", "q06", "q07", "q08", "q09", "q10", "q11", "q12", "q13",
	"q14", "q15", "q16", "q17", "q18", "q19", "q20", "q21", "q22",
];

/// The harness formats a digest with `{:?}`, which renders `ArrowIpcDigest([b0, b1, ...])`
/// in decimal. The fixture stores the 32 bytes as lowercase hex.
fn digest_hex(debug: &str) -> String {
	let inner = debug
		.strip_prefix("ArrowIpcDigest([")
		.and_then(|rest| rest.strip_suffix("])"))
		.unwrap_or_else(|| panic!("unexpected digest form {debug:?}"));
	let bytes: Vec<u8> = inner
		.split(", ")
		.map(|byte| {
			byte.parse::<u8>()
				.unwrap_or_else(|error| panic!("digest byte {byte:?} in {debug:?}: {error}"))
		})
		.collect();
	assert_eq!(bytes.len(), 32, "digest {debug:?} is not 32 bytes");
	hex(&bytes)
}

fn observed(attempt: &PerfAttempt) -> Result<String, String> {
	if attempt.status != Status::Pass {
		return Err(format!(
			"phase={} status={} reason={}",
			attempt.phase.as_str(),
			attempt.status.as_str(),
			attempt.reason.as_deref().unwrap_or("none")
		));
	}
	let digest = attempt
		.digest
		.as_deref()
		.ok_or_else(|| "a pass without a digest".to_string())?;
	let rows = attempt
		.output_row_count
		.ok_or_else(|| "a pass without a row count".to_string())?;
	Ok(format!("digest={} rows={rows}", digest_hex(digest)))
}

#[test]
fn strict_tpch_result_digests_at_sf_0_01() {
	std::thread::Builder::new()
		.stack_size(64 * 1024 * 1024)
		.spawn(|| {
			let runtime = tokio::runtime::Builder::new_current_thread()
				.enable_all()
				.build()
				.expect("tokio runtime");
			runtime.block_on(async {
				let declared: Vec<(&str, Outcome)> =
					QUERIES.iter().map(|query| (*query, Outcome::Ok)).collect();
				let mut fixture = FixtureFile::new(
					env!("CARGO_MANIFEST_DIR"),
					env!("CARGO_PKG_NAME"),
					"result_digests/tpch_sf_0_01.txt",
					&declared,
				);
				for query in QUERIES {
					let attempt = run_perf_query(query, "strict", SCALE_FACTOR, 0, false)
						.await
						.unwrap_or_else(|error| panic!("{query} spec: {error}"));
					assert_eq!(attempt.query, query, "the harness names the query it ran");
					fixture.result(query, observed(&attempt), |value| value, |error| error);
				}
				fixture.finish();
			});
		})
		.expect("spawn result digest thread")
		.join()
		.expect("result digest thread");
}
