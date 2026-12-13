//! ADR 0768 (ADR 0748 S4-A-III): error.rs's four self-scanning guards, moved here so that core's tests do not
//! depend on where the crate lives. Their bodies are unchanged but for reading Toron's tree through the logical
//! resolver (support.rs).

use super::support::*;

#[test]
pub(crate) fn architecture_guard_no_public_result_string_boundaries() {
	let mut files = Vec::new();
	for tree in toron_src_trees("src") {
		collect_rs_files(&tree, &mut files);
	}

	let result_marker = ["Result", "<"].concat();
	let string_marker = ["String", ">"].concat();
	let mut offenders = Vec::new();

	for file in files {
		let source = std::fs::read_to_string(&file).expect("read source file");
		for (line_idx, line) in source.lines().enumerate() {
			if line.contains("pub ")
				&& line.contains(&result_marker)
				&& line.contains(&string_marker)
			{
				offenders.push(format!(
					"{}:{}: {}",
					toron_display(&file),
					line_idx + 1,
					line.trim()
				));
			}
		}
	}

	assert!(
		offenders.is_empty(),
		"public Result<_, String> boundaries found:\n{}",
		offenders.join("\n")
	);
}

#[test]
pub(crate) fn architecture_guard_no_record_batch_name_lookup() {
	let mut files = Vec::new();
	for tree in toron_src_trees("src") {
		collect_rs_files(&tree, &mut files);
	}

	let forbidden = ["column", "_by_", "name"].concat();
	let mut offenders = Vec::new();

	for file in files {
		let source = std::fs::read_to_string(&file).expect("read source file");
		for (line_idx, line) in source.lines().enumerate() {
			if line.contains(&forbidden) {
				offenders.push(format!(
					"{}:{}: {}",
					toron_display(&file),
					line_idx + 1,
					line.trim()
				));
			}
		}
	}

	assert!(
		offenders.is_empty(),
		"RecordBatch column-name runtime lookups found:\n{}",
		offenders.join("\n")
	);
}

#[test]
pub(crate) fn architecture_guard_scan_request_requires_descriptor_pin() {
	let source = std::fs::read_to_string(toron_src("src/storage.rs")).expect("read storage source");
	let scan_request = source
		.split_once("pub struct ScanRequest {")
		.and_then(|(_, rest)| rest.split_once("\n}"))
		.map(|(body, _)| body)
		.expect("ScanRequest source body");

	assert!(scan_request.contains("pub table_object_id: TableObjectId,"));
	assert!(
		scan_request
			.contains("pub physical_descriptor_fingerprint: PhysicalDescriptorFingerprint,")
	);
	assert!(!scan_request.contains("table_object_id: Option<"));
	assert!(!scan_request.contains("physical_descriptor_fingerprint: Option<"));
}

#[test]
pub(crate) fn architecture_guard_scan_stream_collection_localized() {
	let mut files = Vec::new();
	for tree in toron_src_trees("src") {
		collect_rs_files(&tree, &mut files);
	}
	let mut offenders = Vec::new();
	let try_collect_marker = ["try", "_", "collect"].concat();
	let scan_stream_collect_marker = ["ScanStream", "::", "collect"].concat();
	let batches_collect_marker = [".batches", ".", "collect"].concat();

	for file in files {
		if toron_is(&file, "src/error.rs") {
			continue;
		}
		let source = std::fs::read_to_string(&file).expect("read source file");
		for (line_idx, line) in source.lines().enumerate() {
			let stream_collection = line.contains(&try_collect_marker)
				|| line.contains(&scan_stream_collect_marker)
				|| line.contains(&batches_collect_marker);
			if stream_collection && !toron_is(&file, "src/scan_metering.rs") {
				offenders.push(format!(
					"{}:{}: {}",
					toron_display(&file),
					line_idx + 1,
					line.trim()
				));
			}
		}
	}

	assert!(
		offenders.is_empty(),
		"ScanStream collection outside scan_metering:\n{}",
		offenders.join("\n")
	);
	// ADR 0758: the one collection site is scan_metering::materialize_scan_stream, which the
	// executor and the coordinator both call. It moved there from coordinator.rs.
	let metering = std::fs::read_to_string(toron_src("src/scan_metering.rs"))
		.expect("read scan_metering source");
	assert_eq!(
		metering
			.lines()
			.filter(|line| {
				line.contains(&try_collect_marker)
					|| line.contains(&scan_stream_collect_marker)
					|| line.contains(&batches_collect_marker)
			})
			.count(),
		1
	);
}

fn collect_rs_files(dir: &Path, files: &mut Vec<PathBuf>) {
	for entry in std::fs::read_dir(dir).expect("read source directory") {
		let entry = entry.expect("source directory entry");
		let path = entry.path();
		if path.is_dir() {
			collect_rs_files(&path, files);
		} else if path.extension().is_some_and(|ext| ext == "rs") {
			files.push(path);
		}
	}
}
