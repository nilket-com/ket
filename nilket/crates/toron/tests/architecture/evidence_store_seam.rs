//! The EvidenceStore seam: runtime_evidence.rs reaches counters only through the store,
//! and Toron ships no database-backed adapter.

use super::support::*;

fn source(relative: &str) -> String {
	std::fs::read_to_string(toron_crate_path(relative)).expect("read Toron source")
}

/// The test-only import runtime_evidence.rs keeps for its tests and its test_checks child, directly after
/// TEST_SUPPORT_GATE. ADR 0761: the Wendelon binding and the tenant left with the wire tests.
/// ADR 0767: runtime_evidence's test support compiles for tests and under `adapter-test-support`.
const TEST_SUPPORT_GATE: &str = "#[cfg(any(test, feature = \"adapter-test-support\"))]";

const RUNTIME_EVIDENCE_TEST_ONLY_IMPORTS: [&str; 1] =
	["use nilket_primitives::schema::WriteStatus;"];

/// Names that belong to the Wendelon client side of the evidence store seam.
const EVIDENCE_CLIENT_NAMES: [&str; 7] = [
	"wendelon::",
	"wendelon_client",
	"DurableEvidenceBinding",
	"ClientError",
	"WriteOptions",
	"WriteStatus",
	"TenantId",
];

fn names_word(line: &str, word: &str) -> bool {
	line.match_indices(word).any(|(start, _)| {
		let before = line[..start].chars().next_back();
		let after = line[start + word.len()..].chars().next();
		!before.is_some_and(|c| c.is_alphanumeric() || c == '_')
			&& !after.is_some_and(|c| c.is_alphanumeric() || c == '_')
	})
}

/// What in runtime_evidence.rs's production items (the text above `pub(crate) mod tests {`)
/// reaches the Wendelon client. The permitted test-only import pair is removed first, and only
/// that.
fn evidence_seam_violations(source: &str) -> Vec<String> {
	let Some(tests_start) = source.find("\npub(crate) mod tests {") else {
		return vec!["runtime_evidence.rs has no `pub(crate) mod tests {`".to_string()];
	};
	let lines = source[..tests_start].lines().collect::<Vec<_>>();
	let mut removed = vec![false; lines.len()];
	let mut violations = Vec::new();
	for import in RUNTIME_EVIDENCE_TEST_ONLY_IMPORTS {
		let pairs = (1..lines.len())
			.filter(|&index| lines[index] == import && lines[index - 1] == TEST_SUPPORT_GATE)
			.collect::<Vec<_>>();
		if pairs.len() != 1 {
			violations.push(format!(
				"expected `{TEST_SUPPORT_GATE}` + `{import}` exactly once, found {}",
				pairs.len()
			));
		}
		for index in pairs {
			removed[index - 1] = true;
			removed[index] = true;
		}
	}
	let remaining = lines
		.iter()
		.zip(&removed)
		.filter(|(_, removed)| !**removed)
		.map(|(line, _)| *line)
		.collect::<Vec<_>>();
	for line in &remaining {
		for name in EVIDENCE_CLIENT_NAMES {
			if line.contains(name) {
				violations.push(format!("production line names `{name}`: {line}"));
			}
		}
		if names_word(line, "Client") {
			violations.push(format!("production line names `Client`: {line}"));
		}
	}

	let compact = remaining
		.join("\n")
		.chars()
		.filter(|c| !c.is_whitespace())
		.collect::<String>();
	for call in [".counter_fetch_add(", ".counter_read("] {
		let starts = compact
			.match_indices(call)
			.map(|(start, _)| start)
			.collect::<Vec<_>>();
		if starts.is_empty() {
			violations.push(format!("no `{call}` call on the evidence store"));
		}
		for start in starts {
			if !compact[..start].ends_with("binding.store") {
				let from = compact[..start]
					.char_indices()
					.rev()
					.nth(40)
					.map_or(0, |(index, _)| index);
				violations.push(format!(
					"`{call}` is not called on `binding.store`: {}",
					&compact[from..start + call.len()]
				));
			}
		}
	}
	violations
}

#[test]
pub(crate) fn evidence_store_seam_keeps_runtime_evidence_off_the_client() {
	let runtime_evidence = source("src/binder/runtime_evidence.rs");
	let violations = evidence_seam_violations(&runtime_evidence);
	assert!(
		violations.is_empty(),
		"runtime_evidence.rs reaches the Wendelon client:\n{}",
		violations.join("\n")
	);

	// ADR 0631. The scripted store is compiled only for unit tests.
	let lib = source("src/lib.rs");
	assert!(lib.contains("#[cfg(test)]\nmod evidence_store_tests;"));
	assert!(!lib.contains("wendelon_evidence_store"));
	assert!(!runtime_evidence.contains("fn with_wendelon("));
	let mut callers = toron_source_files("src")
		.into_iter()
		.filter(|path| {
			let text = std::fs::read_to_string(path).expect("read Toron source");
			text.contains("counter_fetch_add(") || text.contains("counter_read(")
		})
		.map(|path| toron_owner(&path).1.to_string_lossy().replace('\\', "/"))
		.collect::<Vec<_>>();
	callers.sort();
	assert_eq!(
		callers,
		[
			"src/binder/runtime_evidence.rs",
			"src/evidence_store_tests.rs"
		],
		"counter facade callers"
	);

	// Controls: each altered copy must be caught.
	let mut controls = Vec::new();
	for import in RUNTIME_EVIDENCE_TEST_ONLY_IMPORTS {
		let gated = format!("{TEST_SUPPORT_GATE}\n{import}\n");
		assert_eq!(runtime_evidence.matches(&gated).count(), 1, "{import}");
		controls.push((
			format!("ungated {import}"),
			runtime_evidence.replacen(&gated, &format!("{import}\n"), 1),
		));
	}
	let first_use = runtime_evidence.find("\nuse ").expect("a use item") + 1;
	for added in [
		"use wendelon_client::ClientError;\n",
		"use crate::wendelon_evidence_store::DurableEvidenceBinding;\n",
	] {
		let mut altered = runtime_evidence.clone();
		altered.insert_str(first_use, added);
		controls.push((format!("added ungated {}", added.trim_end()), altered));
	}
	let store_call = "binding.store.counter_fetch_add(";
	assert!(runtime_evidence.contains(store_call));
	controls.push((
		"a counter call off the store".to_string(),
		runtime_evidence.replacen(store_call, "binding.other.counter_fetch_add(", 1),
	));
	for (name, altered) in controls {
		assert!(
			!evidence_seam_violations(&altered).is_empty(),
			"control `{name}` was not caught"
		);
	}
}
