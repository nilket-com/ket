//! The toron-core boundary, closed at its facade (ADR 0765). A core file reaches a non-core file,
//! or a crate the core denylist bars, only inside a facade statement: a root-level `pub use` that
//! core_boundary_facade.tsv lists and FACADE_CEILING allows. Core files mount only core files and
//! name no facade export outside its statement, and every source file is either core or listed in
//! ADAPTER_FILES.
//!
//! A crossing is a `crate::`, `super::` or `self::` path that resolves to a non-core file, or a
//! path rooted at a denylisted crate, in a `use` tree or inline, with comments stripped. It is
//! `test` inside a `#[cfg(test)]` item or module, or in a file a `#[cfg(test)] mod name;`
//! declares. The packet's scanners (core_crossings.py and f1_guard.py) apply the same rules.

use std::collections::{BTreeMap, BTreeSet};

use super::support::*;

const CORE_DIRS: [&str; 4] = ["ir/", "binder/", "sql_planner/", "exec/"];
const CORE_FILES: [&str; 28] = [
	"ir.rs",
	"binder.rs",
	"sql_planner.rs",
	"planner.rs",
	"rune_engine.rs",
	"exec.rs",
	"aggregate_kernel.rs",
	"canonical_expression.rs",
	"cast_support.rs",
	"date32.rs",
	"timestamp.rs",
	"temporal_format.rs",
	"similar_to.rs",
	"scan_metering.rs",
	"scan_trace.rs",
	"phase_ledger.rs",
	"pbc.rs",
	"catalog.rs",
	"storage.rs",
	"error.rs",
	"distributed/budget.rs",
	"distributed/determinism.rs",
	"distributed/identity.rs",
	"distributed/task_telemetry.rs",
	"distributed/downstream_cancellation.rs",
	"fixture_file.rs",
	"adapter_access.rs",
	"adapter_test_support.rs",
];
const FORBIDDEN_EXTERNAL: [&str; 8] = [
	"wendelon",
	"wendelon_client",
	"toron_client",
	"quinn",
	"rustls",
	"rcgen",
	"tls_pki",
	"observability",
];
const PATH_ROOTS: [&str; 11] = [
	"crate",
	"super",
	"self",
	"wendelon",
	"wendelon_client",
	"toron_client",
	"quinn",
	"rustls",
	"rcgen",
	"tls_pki",
	"observability",
];
/// ADR 0765 D4: the files that are not core, by name; with the core list, every source file has one
/// class.
const ADAPTER_FILES: [&str; 49] = [
	"audit.rs",
	"bin/toron_fixture_worker.rs",
	"cli.rs",
	"cli/maintenance.rs",
	"cli/pki.rs",
	"config.rs",
	"coordinator.rs",
	"coordinator/binder_tests.rs",
	"coordinator/delete.rs",
	"coordinator/write.rs",
	"coordinator_adr629_tests.rs",
	"ctas_catalog.rs",
	"daemon.rs",
	"distributed/arrow_ipc.rs",
	"distributed/cancellation.rs",
	"distributed/context.rs",
	"distributed/fragment.rs",
	"distributed/mod.rs",
	"distributed/namespace_lifecycle.rs",
	"distributed/partition_store.rs",
	"distributed/query_reliance.rs",
	"distributed/recovery.rs",
	"distributed/scheduler.rs",
	"distributed/task.rs",
	"distributed/task_state.rs",
	"distributed/worker_registry.rs",
	"error/distributed.rs",
	"lib.rs",
	"network/connection.rs",
	"network/mod.rs",
	"network/observability.rs",
	"network/observability_http.rs",
	"network/tls.rs",
	"query_error.rs",
	"quic.rs",
	"server/memory.rs",
	"server/mod.rs",
	"server/spill.rs",
	"server/transport.rs",
	"sql_wire.rs",
	"telemetry.rs",
	"test_support/test_dir.rs",
	"wendelon_catalog.rs",
	"wendelon_evidence_store.rs",
	"wendelon_evidence_store/wire_tests.rs",
	"wendelon_storage.rs",
	"wendelon_storage_error.rs",
	"wendelon_storage_error/test_errors.rs",
	"wire.rs",
];
const FACADE_LIST: &str = "tests/architecture/core_boundary_facade.tsv";
/// ADR 0765 D1: the facade statements as approved. The list may hold each at most once.
const FACADE_CEILING: [(&str, &str); 7] = [
	(
		"binder.rs",
		"pub use crate::wendelon_evidence_store::DurableEvidenceBinding;",
	),
	(
		"catalog.rs",
		"pub use crate::ctas_catalog::{CtasCatalog,CtasProvisionOutcome,CtasProvisionRequest,PdCtasOutcome,PdCtasRequest};",
	),
	(
		"catalog.rs",
		"pub use crate::wendelon_catalog::{DescriptorSyncMetricSnapshot,DescriptorSyncMetrics,FinalizedDropCompletion,PD_CTAS_RENEW_EVERY,WendelonCatalog,WendelonDescriptorRegistry};",
	),
	(
		"error.rs",
		"pub use crate::query_error::distributed::{EstablishmentFailure,PartitionMissingReason,RuntimeError,TaskFailureKind};",
	),
	("error.rs", "pub use crate::query_error::distributed;"),
	(
		"error.rs",
		"pub use crate::query_error::{QueryError,task_failure_error_class,worker_task_error_class};",
	),
	(
		"storage.rs",
		"pub use crate::wendelon_storage::{WendelonStorageAdmin,WendelonStorageDeleteRows,WendelonStorageScan,WendelonStorageWrite};",
	),
];

/// A facade row: the file and its statement, normalised.
type Row = (String, String);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Crossing {
	file: String,
	kind: &'static str,
	target: String,
	path: String,
}

impl Crossing {
	fn row(&self) -> String {
		format!(
			"{}\t{}\t{}\t{}",
			self.file, self.kind, self.target, self.path
		)
	}
}

fn is_core(rel: &str) -> bool {
	CORE_FILES.contains(&rel) || CORE_DIRS.iter().any(|dir| rel.starts_with(dir))
}

fn module_of(rel: &str) -> Vec<String> {
	let mut parts: Vec<String> = rel[..rel.len() - 3].split('/').map(str::to_owned).collect();
	if parts.last().map(String::as_str) == Some("mod") {
		parts.pop();
	}
	if parts == ["lib"] {
		return Vec::new();
	}
	parts
}

fn is_ident_start(byte: u8) -> bool {
	byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_ident_byte(byte: u8) -> bool {
	byte.is_ascii_alphanumeric() || byte == b'_'
}

/// The length of the identifier starting at `at`, or 0.
fn ident_len(bytes: &[u8], at: usize) -> usize {
	if at >= bytes.len() || !is_ident_start(bytes[at]) {
		return 0;
	}
	bytes[at..]
		.iter()
		.take_while(|byte| is_ident_byte(**byte))
		.count()
}

fn is_space(byte: u8) -> bool {
	matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

fn skip_spaces(bytes: &[u8], mut at: usize) -> usize {
	while at < bytes.len() && is_space(bytes[at]) {
		at += 1;
	}
	at
}

/// Where the rest of a declaration may start after an optional `pub` or `pub(…)` (on one line, with
/// no `)` inside, as `pub(in crate::exec)`) and its whitespace: with the visibility first, then
/// without it.
fn after_optional_pub(bytes: &[u8], at: usize) -> Vec<usize> {
	let mut starts = Vec::new();
	if bytes[at..].starts_with(b"pub") {
		let mut cursor = at + 3;
		if bytes.get(cursor) == Some(&b'(') {
			let word = bytes[cursor + 1..]
				.iter()
				.take_while(|byte| **byte != b')' && **byte != b'\n')
				.count();
			if word > 0 && bytes.get(cursor + 1 + word) == Some(&b')') {
				let after = cursor + 2 + word;
				if after < bytes.len() && is_space(bytes[after]) {
					starts.push(skip_spaces(bytes, after));
				}
			}
		}
		if cursor < bytes.len() && is_space(bytes[cursor]) {
			cursor = skip_spaces(bytes, cursor);
			starts.push(cursor);
		}
	}
	starts.push(at);
	starts
}

fn strip_comments(text: &str) -> String {
	let bytes = text.as_bytes();
	let mut out = Vec::with_capacity(bytes.len());
	let mut at = 0;
	let mut in_string = false;
	while at < bytes.len() {
		let byte = bytes[at];
		if in_string {
			out.push(byte);
			if byte == b'\\' && at + 1 < bytes.len() {
				out.push(bytes[at + 1]);
				at += 2;
				continue;
			}
			if byte == b'"' {
				in_string = false;
			}
			at += 1;
			continue;
		}
		if byte == b'"' {
			in_string = true;
			out.push(byte);
			at += 1;
			continue;
		}
		if bytes[at..].starts_with(b"//") {
			at = bytes[at..]
				.iter()
				.position(|byte| *byte == b'\n')
				.map_or(bytes.len(), |offset| at + offset);
			continue;
		}
		if bytes[at..].starts_with(b"/*") {
			let end = bytes[at + 2..]
				.windows(2)
				.position(|pair| pair == b"*/")
				.map_or(bytes.len(), |offset| at + 2 + offset + 2);
			out.extend(std::iter::repeat_n(
				b'\n',
				bytes[at..end].iter().filter(|byte| **byte == b'\n').count(),
			));
			at = end;
			continue;
		}
		out.push(byte);
		at += 1;
	}
	String::from_utf8(out).expect("comment stripping keeps UTF-8")
}

/// Blanks string literals, then char literals, so braces inside them are not counted.
fn blank_literals(line: &str) -> String {
	let blank_strings = {
		let bytes = line.as_bytes();
		let mut out = Vec::new();
		let mut at = 0;
		while at < bytes.len() {
			if bytes[at] == b'"' {
				let mut cursor = at + 1;
				let mut end = None;
				while cursor < bytes.len() {
					match bytes[cursor] {
						b'\\' if cursor + 1 < bytes.len() => cursor += 2,
						b'\\' => break,
						b'"' => {
							end = Some(cursor + 1);
							break;
						}
						_ => cursor += 1,
					}
				}
				if let Some(end) = end {
					out.extend_from_slice(b"\"\"");
					at = end;
					continue;
				}
			}
			out.push(bytes[at]);
			at += 1;
		}
		out
	};
	let bytes = blank_strings.as_slice();
	let mut out = Vec::new();
	let mut at = 0;
	while at < bytes.len() {
		if bytes[at] == b'\'' {
			let len = match bytes.get(at + 1) {
				Some(b'\\') if bytes.len() > at + 2 => Some(4),
				Some(byte) if *byte != b'\'' && *byte != b'\\' => Some(3),
				_ => None,
			};
			if let Some(len) = len.filter(|len| bytes.get(at + len - 1) == Some(&b'\'')) {
				out.extend_from_slice(b"''");
				at += len;
				continue;
			}
		}
		out.push(bytes[at]);
		at += 1;
	}
	String::from_utf8_lossy(&out).into_owned()
}

fn mod_block_name(stripped: &str) -> Option<String> {
	// Read as D2 reads declarations, so same-line attributes (`#[allow(…)] mod x {`) keep the name.
	match declaration(stripped, 0) {
		Some((_, name, false)) => Some(name),
		_ => None,
	}
}

/// `use` statements as (start, end, tree): the statement starts a line and ends at its `;`.
fn use_statements(clean: &str) -> Vec<(usize, usize, String)> {
	let bytes = clean.as_bytes();
	let line_starts = std::iter::once(0).chain(
		bytes
			.iter()
			.enumerate()
			.filter(|(_, byte)| **byte == b'\n')
			.map(|(at, _)| at + 1),
	);
	let mut statements = Vec::new();
	let mut resume = 0;
	for line_start in line_starts {
		if line_start < resume || line_start > bytes.len() {
			continue;
		}
		let mut at = line_start;
		while at < bytes.len() && matches!(bytes[at], b' ' | b'\t') {
			at += 1;
		}
		for start in after_optional_pub(bytes, at) {
			if !bytes[start..].starts_with(b"use")
				|| !bytes.get(start + 3).is_some_and(|b| is_space(*b))
			{
				continue;
			}
			let tree_at = skip_spaces(bytes, start + 3);
			let Some(semicolon) = bytes[tree_at..].iter().position(|byte| *byte == b';') else {
				continue;
			};
			let semicolon = tree_at + semicolon;
			if semicolon == tree_at && tree_at - (start + 3) < 2 {
				continue;
			}
			statements.push((
				line_start,
				semicolon + 1,
				clean[tree_at..semicolon].to_owned(),
			));
			resume = semicolon + 1;
			break;
		}
	}
	statements
}

fn normalize_tree(tree: &str) -> String {
	let mut tree = tree.split_whitespace().collect::<Vec<_>>().join(" ");
	for (spaced, tight) in [
		(" ::", "::"),
		(":: ", "::"),
		(" {", "{"),
		("{ ", "{"),
		(" }", "}"),
		("} ", "}"),
		(" ,", ","),
		(", ", ","),
	] {
		tree = tree.replace(spaced, tight);
	}
	tree.trim_start_matches(':').replace(",}", "}")
}

fn split_top(group: &str) -> Vec<String> {
	let mut parts = Vec::new();
	let mut depth = 0;
	let mut current = String::new();
	for ch in group.chars() {
		match ch {
			'{' => depth += 1,
			'}' => depth -= 1,
			_ => {}
		}
		if ch == ',' && depth == 0 {
			parts.push(std::mem::take(&mut current));
		} else {
			current.push(ch);
		}
	}
	if !current.is_empty() {
		parts.push(current);
	}
	parts
}

fn expand_use(prefix: &[String], tree: &str) -> Vec<Vec<String>> {
	expand_use_named(prefix, tree)
		.into_iter()
		.map(|(segments, _)| segments)
		.collect()
}

/// A use tree's paths, each with the name it brings into scope: its alias, or its last segment.
fn expand_use_named(prefix: &[String], tree: &str) -> Vec<(Vec<String>, String)> {
	if tree.is_empty() {
		return Vec::new();
	}
	if tree.starts_with('{') {
		return split_top(tree.get(1..tree.len().saturating_sub(1)).unwrap_or(""))
			.iter()
			.flat_map(|part| expand_use_named(prefix, part))
			.collect();
	}
	if let Some(split) = tree.find("::{") {
		let mut longer = prefix.to_vec();
		longer.extend(tree[..split].split("::").map(str::to_owned));
		return expand_use_named(&longer, &format!("{{{}", &tree[split + 3..]));
	}
	let mut leaf = tree;
	let mut alias = None;
	if let Some(at) = leaf.rfind(" as ") {
		let name = &leaf[at + 4..];
		if ident_len(name.as_bytes(), 0) == name.len() && !name.is_empty() {
			alias = Some(name.to_owned());
			leaf = &leaf[..at];
		}
	}
	let mut segments = prefix.to_vec();
	segments.extend(leaf.trim().split("::").map(str::to_owned));
	let name = alias.unwrap_or_else(|| segments.last().cloned().unwrap_or_default());
	vec![(segments, name)]
}

/// Paths written outside the `use` statements, rooted at one of `roots`, each with where it starts.
fn inline_paths(
	clean: &str,
	roots: &[&str],
	statements: &[(usize, usize, String)],
) -> Vec<(usize, Vec<String>)> {
	let bytes = clean.as_bytes();
	let mut out = Vec::new();
	let mut at = 0;
	while at < bytes.len() {
		let boundary = at == 0 || !(is_ident_byte(bytes[at - 1]) || bytes[at - 1] == b':');
		let mut matched = None;
		if boundary {
			for root in roots {
				if !bytes[at..].starts_with(root.as_bytes()) {
					continue;
				}
				let mut cursor = at + root.len();
				let mut segments = vec![(*root).to_owned()];
				while bytes[cursor..].starts_with(b"::") && ident_len(bytes, cursor + 2) > 0 {
					let len = ident_len(bytes, cursor + 2);
					segments.push(clean[cursor + 2..cursor + 2 + len].to_owned());
					cursor += 2 + len;
				}
				if segments.len() > 1 {
					matched = Some((segments, cursor));
					break;
				}
			}
		}
		match matched {
			Some((segments, end)) => {
				if !statements
					.iter()
					.any(|(start, stop, _)| *start <= at && at < *stop)
				{
					out.push((at, segments));
				}
				at = end;
			}
			None => at += 1,
		}
	}
	out
}

/// One source line's place: its inline modules, whether it is test, and the brace depth before it.
struct LineContext {
	inline: Vec<String>,
	is_test: bool,
	depth: i64,
}

/// A core file's scan: its text with comments stripped, each line's place, its `use` statements
/// and each crossing with where it occurs.
struct FileScan {
	clean: String,
	lines: Vec<LineContext>,
	uses: Vec<(usize, usize, String)>,
	crossings: Vec<(Crossing, usize)>,
}

struct Tree {
	files: BTreeMap<String, String>,
	test_files: BTreeSet<String>,
}

impl Tree {
	fn new(files: BTreeMap<String, String>) -> Self {
		let test_files = test_module_files(&files);
		Self { files, test_files }
	}

	/// The deepest file a `crate::`, `super::` or `self::` path reaches, and the segments after it.
	fn locate(&self, segments: &[String], here: &[String]) -> Option<(String, Vec<String>)> {
		let (module, rest): (Vec<String>, &[String]) = match segments[0].as_str() {
			"crate" => (Vec::new(), &segments[1..]),
			"super" | "self" => {
				let mut module = here.to_vec();
				let mut rest = segments;
				while let Some(first) = rest.first().filter(|s| *s == "super" || *s == "self") {
					if first == "super" {
						module.pop();
					}
					rest = &rest[1..];
				}
				(module, rest)
			}
			_ => return None,
		};
		let mut best = None;
		for take in 0..=rest.len() {
			let candidate = module
				.iter()
				.chain(&rest[..take])
				.cloned()
				.collect::<Vec<_>>();
			let joined = candidate.join("/");
			let as_file = if candidate.is_empty() {
				"lib.rs".to_owned()
			} else {
				format!("{joined}.rs")
			};
			for file in [as_file, format!("{joined}/mod.rs")] {
				if self.files.contains_key(&file) {
					best = Some((file, rest[take..].to_vec()));
				}
			}
		}
		best
	}

	fn resolve(&self, segments: &[String], here: &[String]) -> Option<String> {
		let root = segments[0].as_str();
		if FORBIDDEN_EXTERNAL.contains(&root) {
			return Some(format!("extern:{root}"));
		}
		self.locate(segments, here)
			.map(|(file, _)| file)
			.filter(|file| !is_core(file))
	}

	fn scan_file(&self, rel: &str, text: &str) -> Vec<Crossing> {
		self.scan_detail(rel, text)
			.crossings
			.into_iter()
			.map(|(crossing, _)| crossing)
			.collect()
	}

	fn scan_detail(&self, rel: &str, text: &str) -> FileScan {
		let clean = strip_comments(text);
		let file_test = self.test_files.contains(rel);
		let file_module = module_of(rel);

		let mut lines = Vec::new();
		let mut depth: i64 = 0;
		let mut frames: Vec<(Option<String>, i64, bool)> = Vec::new();
		let mut pending_test = false;
		for line in clean.split('\n') {
			let stripped = line.trim();
			let bare = blank_literals(line);
			let inside_test = file_test || frames.iter().any(|frame| frame.2);
			if stripped.starts_with("#[cfg(test)]") {
				pending_test = true;
			}
			lines.push(LineContext {
				inline: frames.iter().filter_map(|frame| frame.0.clone()).collect(),
				is_test: inside_test || pending_test,
				depth,
			});
			let opens = bare.matches('{').count() as i64;
			let closes = bare.matches('}').count() as i64;
			if opens > closes {
				frames.push((mod_block_name(stripped), depth, inside_test || pending_test));
			}
			depth += opens - closes;
			while frames.last().is_some_and(|frame| depth <= frame.1) {
				frames.pop();
			}
			if !stripped.is_empty() && !stripped.starts_with('#') {
				pending_test = false;
			}
		}

		let newlines = clean
			.match_indices('\n')
			.map(|(at, _)| at)
			.collect::<Vec<_>>();
		let line_of = |at: usize| newlines.partition_point(|newline| *newline < at);
		let mut crossings = Vec::new();
		let mut record = |segments: Vec<String>, at: usize| {
			let context = &lines[line_of(at)];
			let here = file_module
				.iter()
				.chain(&context.inline)
				.cloned()
				.collect::<Vec<_>>();
			if let Some(target) = self.resolve(&segments, &here) {
				crossings.push((
					Crossing {
						file: rel.to_owned(),
						kind: if context.is_test { "test" } else { "prod" },
						target,
						path: segments.join("::"),
					},
					at,
				));
			}
		};

		let uses = use_statements(&clean);
		for (start, _, tree) in &uses {
			for segments in expand_use(&[], &normalize_tree(tree)) {
				record(segments, *start);
			}
		}
		for (at, segments) in inline_paths(&clean, &PATH_ROOTS, &uses) {
			record(segments, at);
		}
		FileScan {
			clean,
			lines,
			uses,
			crossings,
		}
	}

	fn scan(&self) -> BTreeSet<Crossing> {
		self.files
			.iter()
			.filter(|(rel, _)| is_core(rel))
			.flat_map(|(rel, text)| self.scan_file(rel, text))
			.collect()
	}
}

/// Files a `#[cfg(test)] mod name;` declares, and everything under them.
fn test_module_files(files: &BTreeMap<String, String>) -> BTreeSet<String> {
	let mut out = BTreeSet::new();
	for (rel, text) in files {
		let clean = strip_comments(text);
		let bytes = clean.as_bytes();
		for (gate, _) in clean.match_indices("#[cfg(test)]") {
			let mut at = skip_spaces(bytes, gate + "#[cfg(test)]".len());
			while bytes[at..].starts_with(b"#[") {
				let Some(close) = bytes[at..].iter().position(|byte| *byte == b']') else {
					break;
				};
				at = skip_spaces(bytes, at + close + 1);
			}
			let name = after_optional_pub(bytes, at).into_iter().find_map(|start| {
				if !bytes[start..].starts_with(b"mod")
					|| !bytes.get(start + 3).is_some_and(|b| is_space(*b))
				{
					return None;
				}
				let name_at = skip_spaces(bytes, start + 3);
				let len = ident_len(bytes, name_at);
				(len > 0 && bytes.get(skip_spaces(bytes, name_at + len)) == Some(&b';'))
					.then(|| clean[name_at..name_at + len].to_owned())
			});
			let Some(name) = name else {
				continue;
			};
			let base = &rel[..rel.len() - 3];
			let parent = if rel == "lib.rs" {
				""
			} else {
				base.strip_suffix("/mod").unwrap_or(base)
			};
			let prefix = if parent.is_empty() {
				name
			} else {
				format!("{parent}/{name}")
			};
			let (as_file, as_mod, under) = (
				format!("{prefix}.rs"),
				format!("{prefix}/mod.rs"),
				format!("{prefix}/"),
			);
			for file in files.keys() {
				if *file == as_file || *file == as_mod || file.starts_with(&under) {
					out.insert(file.clone());
				}
			}
		}
	}
	out
}

/// lib.rs mounts the fixture support, test-only, from outside `src` (ADR 0760).
const FIXTURE_FILE_MOUNT: &str =
	"#[cfg(test)]\n#[path = \"../tests/support/fixture_file.rs\"]\npub(crate) mod fixture_file;\n";

/// Adds the fixture support to the tree as `fixture_file.rs`, the file its module path names, after
/// checking lib.rs mounts it exactly once as ADR 0760 binds it and no `src` file shadows it.
fn mount_fixture_file(files: &mut BTreeMap<String, String>, text: String) -> Result<(), String> {
	let lib = files.get("lib.rs").ok_or("no lib.rs")?;
	if lib.matches(FIXTURE_FILE_MOUNT).count() != 1 || lib.matches("mod fixture_file").count() != 1
	{
		return Err("lib.rs does not mount fixture_file exactly as bound".to_owned());
	}
	if files
		.keys()
		.any(|file| file == "fixture_file.rs" || file.starts_with("fixture_file/"))
	{
		return Err("a src file shadows the fixture_file mount".to_owned());
	}
	files.insert("fixture_file.rs".to_owned(), text);
	Ok(())
}

/// The `use` paths in a file that do not start at std, core or the file's own module.
fn foreign_uses(text: &str) -> Vec<String> {
	let clean = strip_comments(text);
	let mut out = Vec::new();
	for (_, _, tree) in use_statements(&clean) {
		for segments in expand_use(&[], &normalize_tree(&tree)) {
			if !matches!(segments[0].as_str(), "std" | "core" | "super" | "self") {
				out.push(segments.join("::"));
			}
		}
	}
	out
}

fn toron_source_tree() -> BTreeMap<String, String> {
	let mut files = src_tree();
	let fixture = std::fs::read_to_string(manifest_dir().join("tests/support/fixture_file.rs"))
		.expect("read the fixture support");
	mount_fixture_file(&mut files, fixture).expect("the fixture_file mount");
	files
}

fn src_tree() -> BTreeMap<String, String> {
	let src = manifest_dir().join("src");
	let mut paths = Vec::new();
	collect_rs_files(&src, &mut paths);
	paths
		.into_iter()
		.map(|path| {
			let rel = path
				.strip_prefix(&src)
				.expect("source under src")
				.to_string_lossy()
				.replace('\\', "/");
			let text = std::fs::read_to_string(&path).expect("read Toron source");
			(rel, text)
		})
		.collect()
}

fn listed_facade() -> Vec<Row> {
	let list = std::fs::read_to_string(manifest_dir().join(FACADE_LIST))
		.expect("read the core boundary facade list");
	list.lines()
		.filter(|line| !line.is_empty())
		.map(|line| {
			let (file, statement) = line
				.split_once('\t')
				.unwrap_or_else(|| panic!("malformed facade row: {line}"));
			assert!(!statement.contains('\t'), "malformed facade row: {line}");
			(file.to_owned(), statement.to_owned())
		})
		.collect()
}

/// The file lib.rs mounts from tests/support: core, virtual, and a leaf. No core `mod` may mount
/// it, and it mounts nothing (ADR 0765 D2).
const VIRTUAL_FILE: &str = "fixture_file.rs";

/// One past the string literal whose opening quote is at `at`, or None if it does not close.
fn string_end(bytes: &[u8], at: usize) -> Option<usize> {
	let mut cursor = at + 1;
	while cursor < bytes.len() {
		match bytes[cursor] {
			b'\\' => cursor += 2,
			b'"' => return Some(cursor + 1),
			_ => cursor += 1,
		}
	}
	None
}

/// Whether a raw string literal (`r"…"`, `r#"…"#`) starts at `at`.
fn raw_string_start(bytes: &[u8], at: usize) -> bool {
	if bytes[at] != b'r' || (at > 0 && is_ident_byte(bytes[at - 1])) {
		return false;
	}
	let hashes = bytes[at + 1..]
		.iter()
		.take_while(|byte| **byte == b'#')
		.count();
	bytes.get(at + 1 + hashes) == Some(&b'"')
}

/// One past the raw string literal starting at `at`, or None if it does not close.
fn raw_string_end(bytes: &[u8], at: usize) -> Option<usize> {
	let hashes = bytes[at + 1..]
		.iter()
		.take_while(|byte| **byte == b'#')
		.count();
	let open = at + 1 + hashes;
	let mut close = vec![b'"'];
	close.extend(std::iter::repeat_n(b'#', hashes));
	bytes[open + 1..]
		.windows(close.len())
		.position(|window| window == close.as_slice())
		.map(|offset| open + 1 + offset + close.len())
}

/// One past the `]` closing the `[` at `open`, skipping string and raw string literals; None if
/// it does not close.
fn bracket_end(bytes: &[u8], open: usize) -> Option<usize> {
	let mut depth = 0usize;
	let mut at = open;
	while at < bytes.len() {
		match bytes[at] {
			b'"' => at = string_end(bytes, at)?,
			b'r' if raw_string_start(bytes, at) => at = raw_string_end(bytes, at)?,
			b'[' => {
				depth += 1;
				at += 1;
			}
			b']' => {
				depth -= 1;
				at += 1;
				if depth == 0 {
					return Some(at);
				}
			}
			_ => at += 1,
		}
	}
	None
}

/// `at` moved past spaces and tabs.
fn skip_blanks(bytes: &[u8], mut at: usize) -> usize {
	while bytes
		.get(at)
		.is_some_and(|byte| *byte == b' ' || *byte == b'\t')
	{
		at += 1;
	}
	at
}

/// Outer attributes: each `#[…]` that starts a line (after indentation) or follows another on
/// its line, bracket-balanced across lines.
fn attribute_spans(clean: &str) -> Vec<(usize, usize)> {
	let bytes = clean.as_bytes();
	let starts = std::iter::once(0).chain(clean.match_indices('\n').map(|(at, _)| at + 1));
	let mut spans = Vec::new();
	let mut resume = 0;
	for line_start in starts {
		if line_start < resume {
			continue;
		}
		let mut at = skip_blanks(bytes, line_start);
		while bytes[at..].starts_with(b"#[") {
			let Some(end) = bracket_end(bytes, at + 1) else {
				break;
			};
			spans.push((at, end));
			resume = end;
			at = skip_blanks(bytes, end);
		}
	}
	spans
}

/// The `[vis] mod NAME;` (a mount) or `[vis] mod NAME {` (inline) declaration on the line that
/// starts at `line_start`, after any attributes on that line: where its visibility or `mod`
/// starts, its name, and whether it is a mount.
fn declaration(clean: &str, line_start: usize) -> Option<(usize, String, bool)> {
	let bytes = clean.as_bytes();
	let mut at = skip_blanks(bytes, line_start);
	while bytes[at..].starts_with(b"#[") {
		let end = bracket_end(bytes, at + 1)?;
		if bytes[at..end].contains(&b'\n') {
			return None;
		}
		at = skip_blanks(bytes, end);
	}
	let start = at;
	if bytes[at..].starts_with(b"pub")
		&& !bytes.get(at + 3).is_some_and(|byte| is_ident_byte(*byte))
	{
		let mut cursor = at + 3;
		if bytes.get(cursor) == Some(&b'(') {
			let close = cursor + bytes[cursor..].iter().position(|byte| *byte == b')')?;
			if bytes[cursor..close].contains(&b'\n') {
				return None;
			}
			cursor = close + 1;
		}
		if !matches!(bytes.get(cursor), Some(b' ' | b'\t')) {
			return None;
		}
		at = skip_blanks(bytes, cursor);
	}
	if !bytes[at..].starts_with(b"mod") || !matches!(bytes.get(at + 3), Some(b' ' | b'\t')) {
		return None;
	}
	let name_at = skip_blanks(bytes, at + 3);
	let len = ident_len(bytes, name_at);
	if len == 0 {
		return None;
	}
	let name = clean[name_at..name_at + len].to_owned();
	match bytes.get(skip_blanks(bytes, name_at + len)) {
		Some(b';') => Some((start, name, true)),
		Some(b'{') => Some((start, name, false)),
		_ => None,
	}
}

/// The attribute spans attached to the item that starts at `item`: each ends where only
/// whitespace (comments are already stripped) separates it from the next.
fn attached(spans: &[(usize, usize)], item: usize, bytes: &[u8]) -> Vec<(usize, usize)> {
	let mut out = Vec::new();
	let mut at = item;
	loop {
		let mut before = at;
		while before > 0 && is_space(bytes[before - 1]) {
			before -= 1;
		}
		match spans.iter().find(|(_, end)| *end == before) {
			Some(&span) => {
				out.push(span);
				at = span.0;
			}
			None => return out,
		}
	}
}

/// Whether `path` appears in the attribute outside its string literals.
fn names_path(attribute: &str) -> bool {
	let bytes = attribute.as_bytes();
	let mut bare = Vec::new();
	let mut at = 0;
	while at < bytes.len() {
		let end = if bytes[at] == b'"' {
			Some(string_end(bytes, at))
		} else if bytes[at] == b'r' && raw_string_start(bytes, at) {
			Some(raw_string_end(bytes, at))
		} else {
			None
		};
		match end {
			Some(end) => {
				bare.extend_from_slice(b"\"\"");
				at = end.unwrap_or(bytes.len());
			}
			None => {
				bare.push(bytes[at]);
				at += 1;
			}
		}
	}
	let mut at = 0;
	while at < bare.len() {
		let len = ident_len(&bare, at);
		if len > 0 && (at == 0 || !is_ident_byte(bare[at - 1])) && bare[at..at + len] == *b"path" {
			return true;
		}
		at += len.max(1);
	}
	false
}

/// The value of an attribute that is exactly `#[path = "…"]`, its string plain (no escape), or
/// None.
fn path_value(attribute: &str) -> Option<&str> {
	let bytes = attribute.as_bytes();
	let skip = |mut at: usize| {
		while bytes.get(at).is_some_and(|byte| is_space(*byte)) {
			at += 1;
		}
		at
	};
	if !attribute.starts_with("#[") || !attribute.ends_with(']') {
		return None;
	}
	let mut at = skip(2);
	if !bytes[at..].starts_with(b"path") {
		return None;
	}
	at = skip(at + 4);
	if bytes.get(at) != Some(&b'=') {
		return None;
	}
	at = skip(at + 1);
	if bytes.get(at) != Some(&b'"') {
		return None;
	}
	let close = at + 1 + bytes[at + 1..].iter().position(|byte| *byte == b'"')?;
	let value = &attribute[at + 1..close];
	(!value.contains('\\') && skip(close + 1) == bytes.len() - 1).then_some(value)
}

/// How many `mod` keywords a line (comments stripped, literals blanked) holds.
fn mod_tokens(masked: &str) -> usize {
	let bytes = masked.as_bytes();
	let mut count = 0;
	let mut at = 0;
	while at < bytes.len() {
		let len = ident_len(bytes, at);
		if len > 0 && (at == 0 || !is_ident_byte(bytes[at - 1])) && bytes[at..at + len] == *b"mod" {
			count += 1;
		}
		at += len.max(1);
	}
	count
}

/// Whether a line (comments stripped, literals blanked) invokes `include!`.
fn has_include(masked: &str) -> bool {
	let bytes = masked.as_bytes();
	masked.match_indices("include").any(|(at, _)| {
		(at == 0 || !is_ident_byte(bytes[at - 1]))
			&& bytes.get(skip_spaces(bytes, at + "include".len())) == Some(&b'!')
	})
}

/// `path` with `.` and `..` resolved, or None when it is absolute or leaves the source root.
fn normalize_relative(path: &str) -> Option<String> {
	if path.starts_with('/') {
		return None;
	}
	let mut parts: Vec<&str> = Vec::new();
	for part in path.split('/') {
		match part {
			"" | "." => {}
			".." => {
				parts.pop()?;
			}
			_ => parts.push(part),
		}
	}
	Some(parts.join("/"))
}

/// The file Rust reads for `mod name;` in `rel` inside the inline modules `inline` (ADR 0765 D2),
/// or the reason there is none.
fn mod_target(
	files: &BTreeMap<String, String>,
	rel: &str,
	inline: &[String],
	name: &str,
	path: Option<&str>,
) -> String {
	if path.is_some_and(|path| path.starts_with('/')) {
		return "<out of tree>".to_owned();
	}
	let (dir, file) = rel.rsplit_once('/').unwrap_or(("", rel));
	let stem = &file[..file.len() - 3];
	let mut nested = vec![dir.to_owned()];
	if stem != "mod" && rel != "lib.rs" {
		nested.push(stem.to_owned());
	}
	nested.extend(inline.iter().cloned());
	let join = |parts: &[String]| {
		parts
			.iter()
			.filter(|part| !part.is_empty())
			.cloned()
			.collect::<Vec<_>>()
			.join("/")
	};
	let candidates = match path {
		Some(path) if inline.is_empty() => vec![join(&[dir.to_owned(), path.to_owned()])],
		Some(path) => vec![join(&[join(&nested), path.to_owned()])],
		None => vec![
			join(&[join(&nested), format!("{name}.rs")]),
			join(&[join(&nested), name.to_owned(), "mod.rs".to_owned()]),
		],
	};
	let mut resolved = Vec::new();
	for candidate in candidates {
		match normalize_relative(&candidate) {
			Some(path) => resolved.push(path),
			None => return "<out of tree>".to_owned(),
		}
	}
	let hits = resolved
		.into_iter()
		.filter(|path| files.contains_key(path) && *path != VIRTUAL_FILE)
		.collect::<Vec<_>>();
	match hits.as_slice() {
		[one] => one.clone(),
		[] => "<unresolved>".to_owned(),
		_ => "<ambiguous>".to_owned(),
	}
}

/// What ADR 0765's rules find in a tree, by rule; a rule passes when its list is empty.
#[derive(Debug)]
struct Findings {
	facade: Vec<String>,
	mounts: Vec<String>,
	names: Vec<String>,
	classes: Vec<String>,
}

impl Findings {
	fn failing(&self) -> Vec<&'static str> {
		[
			("facade", &self.facade),
			("mounts", &self.mounts),
			("names", &self.names),
			("classes", &self.classes),
		]
		.into_iter()
		.filter(|(_, found)| !found.is_empty())
		.map(|(rule, _)| rule)
		.collect()
	}

	fn all(&self) -> Vec<&String> {
		[&self.facade, &self.mounts, &self.names, &self.classes]
			.into_iter()
			.flatten()
			.collect()
	}
}

/// ADR 0765's four rules over `files`, with `listed` as the facade list and `adapter` as the adapter
/// file list.
fn findings(files: BTreeMap<String, String>, listed: &[Row], adapter: &[&str]) -> Findings {
	let tree = Tree::new(files);
	let mut scans = BTreeMap::new();
	let mut spans: BTreeMap<String, Vec<(usize, usize)>> = BTreeMap::new();
	let mut facades: Vec<Row> = Vec::new();
	let mut facade = Vec::new();
	// D1: a crossing occurs only inside a facade statement, and the statements are the list.
	for (rel, text) in tree.files.iter().filter(|(rel, _)| is_core(rel)) {
		let scan = tree.scan_detail(rel, text);
		let newlines = scan
			.clean
			.match_indices('\n')
			.map(|(at, _)| at)
			.collect::<Vec<_>>();
		let attributes = attribute_spans(&scan.clean);
		let mut file_spans = Vec::new();
		for (start, end, use_tree) in &scan.uses {
			let context = &scan.lines[newlines.partition_point(|newline| newline < start)];
			let head = scan.clean[*start..*end].trim_start();
			if !context.inline.is_empty()
				|| context.is_test
				|| context.depth != 0
				// An attached attribute, on its line or before it across blank lines and comments.
				|| !attached(
					&attributes,
					skip_blanks(scan.clean.as_bytes(), *start),
					scan.clean.as_bytes(),
				)
				.is_empty()
				|| !head.starts_with("pub use ")
				|| !scan
					.crossings
					.iter()
					.any(|(_, at)| start <= at && at < end)
			{
				continue;
			}
			file_spans.push((*start, *end));
			facades.push((
				rel.clone(),
				format!("pub use {};", normalize_tree(use_tree)),
			));
		}
		for (crossing, at) in &scan.crossings {
			if !file_spans
				.iter()
				.any(|(start, end)| start <= at && at < end)
			{
				facade.push(format!("unexcepted {}", crossing.row()));
			}
		}
		spans.insert(rel.clone(), file_spans);
		scans.insert(rel.clone(), scan);
	}
	facades.sort();
	let mut listed = listed.to_vec();
	listed.sort();
	let count = |rows: &[Row], row: &Row| rows.iter().filter(|other| *other == row).count();
	for row in facades.iter().chain(&listed).collect::<BTreeSet<_>>() {
		let (found, list) = (count(&facades, row), count(&listed, row));
		let ceiling = FACADE_CEILING
			.iter()
			.filter(|(file, statement)| *file == row.0 && *statement == row.1)
			.count();
		if found > list {
			facade.push(format!("unlisted {}\t{}", row.0, row.1));
		}
		if list > found {
			facade.push(format!("stale {}\t{}", row.0, row.1));
		}
		if list > ceiling {
			facade.push(format!("over ceiling {}\t{}", row.0, row.1));
		}
	}

	// D2: every `mod` keyword in a core file starts a one-line declaration; a mount's attached
	// attributes name its path plainly or not at all; it resolves to a core file; the virtual
	// fixture_file.rs mounts nothing and is mounted by none; no core file uses include!.
	let mut mounts = Vec::new();
	for (rel, scan) in &scans {
		let bytes = scan.clean.as_bytes();
		let attributes = attribute_spans(&scan.clean);
		let mut line_start = 0;
		for (index, line) in scan.clean.split('\n').enumerate() {
			let start = line_start;
			line_start += line.len() + 1;
			let number = index + 1;
			let masked = blank_literals(line);
			if has_include(&masked) {
				mounts.push(format!("{rel}:{number}: include!"));
			}
			let declared = declaration(&scan.clean, start);
			if mod_tokens(&masked) != usize::from(declared.is_some()) {
				mounts.push(format!("{rel}:{number}: unrecognised mod"));
				continue;
			}
			let Some((item, name, mount)) = declared else {
				continue;
			};
			if !mount {
				// A path attribute on an inline module redirects its child mounts: none may carry one.
				if attached(&attributes, item, bytes)
					.iter()
					.any(|(from, to)| names_path(&scan.clean[*from..*to]))
				{
					mounts.push(format!(
						"{rel}:{number}: mod {name} {{ with a path attribute"
					));
				}
				continue;
			}
			if rel.as_str() == VIRTUAL_FILE {
				mounts.push(format!(
					"{rel}:{number}: mod {name} in the virtual {VIRTUAL_FILE}"
				));
				continue;
			}
			let mut paths = Vec::new();
			let mut unparsed = false;
			for (from, to) in attached(&attributes, item, bytes) {
				let attribute = &scan.clean[from..to];
				if names_path(attribute) {
					match path_value(attribute) {
						Some(value) => paths.push(value),
						None => unparsed = true,
					}
				}
			}
			let inline = &scan.lines[index].inline;
			let target = if unparsed || paths.len() > 1 {
				"<unparsed path attribute>".to_owned()
			} else if !paths.is_empty() && !inline.is_empty() {
				"<path in an inline module>".to_owned()
			} else {
				mod_target(&tree.files, rel, inline, &name, paths.first().copied())
			};
			if !tree.files.contains_key(&target) || target == VIRTUAL_FILE || !is_core(&target) {
				mounts.push(format!("{rel}:{number}: mod {name} -> {target}"));
			}
		}
	}

	// D3: no core file names a facade export outside the facade statements.
	let mut exports: BTreeMap<String, Vec<(Vec<String>, String)>> = BTreeMap::new();
	for (rel, statement) in &facades {
		let use_tree = &statement["pub use ".len()..statement.len() - 1];
		exports
			.entry(rel.clone())
			.or_default()
			.extend(expand_use_named(&[], use_tree));
	}
	let mut items = BTreeSet::new();
	let mut modules: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
	// Module or item is decided by the ceiling's paths, so removing a statement never turns a
	// module into an item.
	for (rel, file_exports) in &exports {
		let ceiling_paths = FACADE_CEILING
			.iter()
			.filter(|(file, _)| *file == rel.as_str())
			.flat_map(|(_, statement)| {
				expand_use_named(&[], &statement["pub use ".len()..statement.len() - 1])
			})
			.map(|(segments, _)| segments.join("::"))
			.collect::<Vec<_>>();
		for (segments, name) in file_exports {
			let prefix = format!("{}::", segments.join("::"));
			if ceiling_paths.iter().any(|path| path.starts_with(&prefix)) {
				modules.entry(name.clone()).or_default().insert(rel.clone());
			} else {
				items.insert(name.clone());
			}
		}
	}
	let mut names = Vec::new();
	for (rel, scan) in &scans {
		let mut blanked = scan.clean.clone().into_bytes();
		for (start, end) in &spans[rel] {
			for byte in &mut blanked[*start..*end] {
				if *byte != b'\n' {
					*byte = b' ';
				}
			}
		}
		let masked = String::from_utf8(blanked)
			.expect("blanking keeps UTF-8")
			.split('\n')
			.map(blank_literals)
			.collect::<Vec<_>>()
			.join("\n");
		let newlines = masked
			.match_indices('\n')
			.map(|(at, _)| at)
			.collect::<Vec<_>>();
		let line_number = |at: usize| newlines.partition_point(|newline| *newline < at) + 1;
		let bytes = masked.as_bytes();
		let mut at = 0;
		while at < bytes.len() {
			let len = ident_len(bytes, at);
			if len == 0 || (at > 0 && is_ident_byte(bytes[at - 1])) {
				at += len.max(1);
				continue;
			}
			let name = &masked[at..at + len];
			if items.contains(name) {
				names.push(format!("{rel}:{}: item {name}", line_number(at)));
			} else if modules.contains_key(name)
				&& !masked[..at].ends_with("::")
				&& masked[at + len..].starts_with("::")
			{
				names.push(format!(
					"{rel}:{}: module {name} as a path root",
					line_number(at)
				));
			}
			at += len;
		}
		for (name, owners) in &modules {
			for owner in owners {
				let module = module_of(owner).last().cloned().unwrap_or_default();
				let literal = format!("{module}::{name}");
				for (found, _) in masked.match_indices(&literal) {
					let before = found == 0 || !is_ident_byte(bytes[found - 1]);
					let after = bytes
						.get(found + literal.len())
						.is_none_or(|byte| !is_ident_byte(*byte));
					if before && after {
						names.push(format!("{rel}:{}: {literal}", line_number(found)));
					}
				}
			}
		}
		let statements = use_statements(&masked);
		let mut paths = Vec::new();
		for (start, _, use_tree) in &statements {
			for segments in expand_use(&[], &normalize_tree(use_tree)) {
				paths.push((*start, segments));
			}
		}
		paths.extend(inline_paths(
			&masked,
			&["crate", "super", "self"],
			&statements,
		));
		for (at, segments) in paths {
			let here = module_of(rel)
				.into_iter()
				.chain(scan.lines[line_number(at) - 1].inline.iter().cloned())
				.collect::<Vec<_>>();
			let Some((file, rest)) = tree.locate(&segments, &here) else {
				continue;
			};
			let (Some(next), Some(file_exports)) = (rest.first(), exports.get(&file)) else {
				continue;
			};
			if file_exports.iter().any(|(_, name)| name == next) {
				names.push(format!(
					"{rel}:{}: path {} -> {file} {next}",
					line_number(at),
					segments.join("::")
				));
			}
		}
	}

	// D4: every source file is core or adapter, not both.
	let mut classes = Vec::new();
	for rel in tree.files.keys().filter(|rel| *rel != "fixture_file.rs") {
		let (core, listed) = (is_core(rel), adapter.contains(&rel.as_str()));
		if core && listed {
			classes.push(format!("both {rel}"));
		}
		if !core && !listed {
			classes.push(format!("neither {rel}"));
		}
	}
	for rel in adapter {
		if !tree.files.contains_key(*rel) {
			classes.push(format!("missing {rel}"));
		}
	}
	if !is_core("fixture_file.rs") || adapter.contains(&"fixture_file.rs") {
		classes.push("fixture_file.rs is not core alone".to_owned());
	}
	if adapter.iter().collect::<BTreeSet<_>>().len() != adapter.len() {
		classes.push("the adapter list repeats a file".to_owned());
	}
	Findings {
		facade,
		mounts,
		names,
		classes,
	}
}

/// ADR 0765 D1: core reaches non-core files and denylisted crates only through the listed facade.
#[test]
pub(crate) fn core_files_import_only_core() {
	let found = findings(toron_source_tree(), &listed_facade(), &ADAPTER_FILES);
	assert!(
		found.facade.is_empty(),
		"core files cross the boundary outside the facade, or {FACADE_LIST} does not match it:\n{}",
		found.facade.join("\n")
	);
}

/// ADR 0765 D2.
#[test]
pub(crate) fn core_files_mount_only_core() {
	let found = findings(toron_source_tree(), &listed_facade(), &ADAPTER_FILES);
	assert!(
		found.mounts.is_empty(),
		"core files mount files that are not core:\n{}",
		found.mounts.join("\n")
	);
}

/// ADR 0765 D3.
#[test]
pub(crate) fn core_files_name_no_facade_export() {
	let found = findings(toron_source_tree(), &listed_facade(), &ADAPTER_FILES);
	assert!(
		found.names.is_empty(),
		"core files name facade exports outside the facade statements:\n{}",
		found.names.join("\n")
	);
}

/// ADR 0765 D4 (ADR 0748:197).
#[test]
pub(crate) fn every_source_file_has_one_class() {
	let found = findings(toron_source_tree(), &listed_facade(), &ADAPTER_FILES);
	assert!(
		found.classes.is_empty(),
		"source files without exactly one class:\n{}",
		found.classes.join("\n")
	);
}

#[test]
pub(crate) fn core_boundary_guard_catches_each_control() {
	let real = toron_source_tree();
	let base = Tree::new(real.clone()).scan();
	let crossing = |file: &str, kind: &'static str, target: &str, path: &str| Crossing {
		file: file.to_owned(),
		kind,
		target: target.to_owned(),
		path: path.to_owned(),
	};
	let altered = |file: &str, edit: &dyn Fn(&str) -> String| {
		let mut files = real.clone();
		let text = edit(&files[file]);
		files.insert(file.to_owned(), text);
		Tree::new(files).scan()
	};
	let assert_adds = |name: &str, scan: BTreeSet<Crossing>, expected: Vec<Crossing>| {
		let added = scan.difference(&base).cloned().collect::<Vec<_>>();
		let removed = base.difference(&scan).count();
		assert_eq!(added, expected, "control not caught as stated: {name}");
		assert_eq!(removed, 0, "control removed crossings: {name}");
	};

	assert_adds(
		"an added crate::coordinator import",
		altered("exec.rs", &|text| {
			format!("use crate::coordinator::CoreBoundaryControl;\n{text}")
		}),
		vec![crossing(
			"exec.rs",
			"prod",
			"coordinator.rs",
			"crate::coordinator::CoreBoundaryControl",
		)],
	);
	assert_adds(
		"use wendelon_client::ClientError",
		altered("exec.rs", &|text| {
			format!("use wendelon_client::ClientError;\n{text}")
		}),
		vec![crossing(
			"exec.rs",
			"prod",
			"extern:wendelon_client",
			"wendelon_client::ClientError",
		)],
	);
	assert_adds(
		"a grouped crate::{distributed::{scheduler::X}}",
		altered("exec.rs", &|text| {
			format!("use crate::{{distributed::{{scheduler::CoreBoundaryControl}}}};\n{text}")
		}),
		vec![crossing(
			"exec.rs",
			"prod",
			"distributed/scheduler.rs",
			"crate::distributed::scheduler::CoreBoundaryControl",
		)],
	);
	assert_adds(
		"an inline crate::distributed::fragment path",
		altered("exec.rs", &|text| {
			format!(
				"{text}\nfn core_boundary_control() -> crate::distributed::fragment::CoreBoundaryControl {{\n\ttodo!()\n}}\n"
			)
		}),
		vec![crossing(
			"exec.rs",
			"prod",
			"distributed/fragment.rs",
			"crate::distributed::fragment::CoreBoundaryControl",
		)],
	);
	assert_adds(
		"use super::scheduler::X in distributed/budget.rs",
		altered("distributed/budget.rs", &|text| {
			format!("use super::scheduler::CoreBoundaryControl;\n{text}")
		}),
		vec![crossing(
			"distributed/budget.rs",
			"prod",
			"distributed/scheduler.rs",
			"super::scheduler::CoreBoundaryControl",
		)],
	);
	assert_adds(
		"use quinn::Endpoint",
		altered("exec.rs", &|text| format!("use quinn::Endpoint;\n{text}")),
		vec![crossing(
			"exec.rs",
			"prod",
			"extern:quinn",
			"quinn::Endpoint",
		)],
	);
	assert_adds(
		"an aliased import keeps its path",
		altered("exec.rs", &|text| {
			format!("use crate::coordinator::CoreBoundaryControl as Renamed;\n{text}")
		}),
		vec![crossing(
			"exec.rs",
			"prod",
			"coordinator.rs",
			"crate::coordinator::CoreBoundaryControl",
		)],
	);
	assert_adds(
		"a path in a #[cfg(test)] fn body is test",
		altered("exec.rs", &|text| {
			format!(
				"{text}\n#[cfg(test)]\nfn core_boundary_control() {{\n\tlet _ = crate::coordinator::CoreBoundaryControl;\n}}\n"
			)
		}),
		vec![crossing(
			"exec.rs",
			"test",
			"coordinator.rs",
			"crate::coordinator::CoreBoundaryControl",
		)],
	);

	// A test-gated import is a test crossing; moved out of its gate it becomes a production crossing.
	// ADR 0762: no test row is left to borrow, so the control writes its own, in a fixed file.
	let gated_file = "exec/join/spill.rs";
	let gated_import = "use wendelon::storage::AlignedBuf;";
	let gate = "#[cfg(test)]\nmod tests {\n";
	assert_eq!(
		real[gated_file].matches(gate).count(),
		1,
		"one test gate in {gated_file}"
	);
	assert_adds(
		"an added #[cfg(test)] import",
		altered(gated_file, &|text| {
			text.replacen(gate, &format!("{gate}{gated_import}\n"), 1)
		}),
		vec![crossing(
			gated_file,
			"test",
			"extern:wendelon",
			"wendelon::storage::AlignedBuf",
		)],
	);
	assert_adds(
		"a #[cfg(test)] import moved out of its gate",
		altered(gated_file, &|text| format!("{gated_import}\n{text}")),
		vec![crossing(
			gated_file,
			"prod",
			"extern:wendelon",
			"wendelon::storage::AlignedBuf",
		)],
	);

	// ADR 0760: the fixture support is scanned as a core file; it is test-only, so its rows are test.
	assert_adds(
		"an added crate::coordinator import in the fixture support",
		altered("fixture_file.rs", &|text| {
			format!("use crate::coordinator::CoreBoundaryControl;\n{text}")
		}),
		vec![crossing(
			"fixture_file.rs",
			"test",
			"coordinator.rs",
			"crate::coordinator::CoreBoundaryControl",
		)],
	);
	assert_adds(
		"an inline wendelon path in the fixture support",
		altered("fixture_file.rs", &|text| {
			format!(
				"{text}\nfn core_boundary_control() -> wendelon::CoreBoundaryControl {{\n\ttodo!()\n}}\n"
			)
		}),
		vec![crossing(
			"fixture_file.rs",
			"test",
			"extern:wendelon",
			"wendelon::CoreBoundaryControl",
		)],
	);
	let fixture = real["fixture_file.rs"].clone();
	let mut moved_mount = src_tree();
	let lib = moved_mount["lib.rs"].replace(
		"\"../tests/support/fixture_file.rs\"",
		"\"../tests/support/other_fixture_file.rs\"",
	);
	moved_mount.insert("lib.rs".to_owned(), lib);
	assert!(mount_fixture_file(&mut moved_mount, fixture.clone()).is_err());
	let mut shadowed = src_tree();
	shadowed.insert("fixture_file.rs".to_owned(), String::new());
	assert!(mount_fixture_file(&mut shadowed, fixture).is_err());

	assert_adds(
		"a path in a comment is not a crossing",
		altered("exec.rs", &|text| {
			format!(
				"{text}\n// crate::coordinator::CoreBoundaryControl\n/* wendelon::CoreBoundaryControl */\n"
			)
		}),
		Vec::new(),
	);

	// ADR 0765: the facade, mount, name and class rules. The tree passes as it is, and each control
	// fails only its own rule, with the finding stated.
	let rows = listed_facade();
	assert_eq!(
		findings(real.clone(), &rows, &ADAPTER_FILES).failing(),
		Vec::<&str>::new()
	);
	let edited = |file: &str, edit: &dyn Fn(&str) -> String| {
		let mut files = real.clone();
		let text = edit(&files[file]);
		files.insert(file.to_owned(), text);
		files
	};
	let assert_fails = |name: &str,
	                    files: BTreeMap<String, String>,
	                    rows: &[Row],
	                    adapter: &[&str],
	                    rule: &str,
	                    finding: &str| {
		let found = findings(files, rows, adapter);
		assert_eq!(
			found.failing(),
			vec![rule],
			"control not caught by its rule alone: {name}: {found:?}"
		);
		assert!(
			found.all().iter().any(|line| line.contains(finding)),
			"control not caught as stated: {name}: {found:?}"
		);
	};
	let evidence = "pub use crate::wendelon_evidence_store::DurableEvidenceBinding;";
	let added = "pub use crate::coordinator::CoreBoundaryControl;";
	assert_fails(
		"an unlisted facade-shaped statement",
		edited("exec.rs", &|text| format!("{added}\n{text}")),
		&rows,
		&ADAPTER_FILES,
		"facade",
		&format!("unlisted exec.rs\t{added}"),
	);
	assert_fails(
		"a listed statement altered",
		edited("storage.rs", &|text| {
			let admin = if text.contains("WendelonStorageAdmin, ") {
				"WendelonStorageAdmin, "
			} else {
				"WendelonStorageAdmin,"
			};
			text.replacen(admin, "", 1)
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		"stale storage.rs\tpub use crate::wendelon_storage::{WendelonStorageAdmin,",
	);
	for (name, statement) in [
		(
			"a private use crossing",
			"use crate::coordinator::CoreBoundaryControl;",
		),
		(
			"a pub(crate) use crossing",
			"pub(crate) use crate::coordinator::CoreBoundaryControl;",
		),
	] {
		assert_fails(
			name,
			edited("exec.rs", &|text| format!("{statement}\n{text}")),
			&rows,
			&ADAPTER_FILES,
			"facade",
			"unexcepted exec.rs\tprod\tcoordinator.rs\tcrate::coordinator::CoreBoundaryControl",
		);
	}
	assert_fails(
		"an inline path crossing",
		edited("exec.rs", &|text| {
			format!(
				"{text}\nfn core_boundary_control() -> crate::distributed::fragment::CoreBoundaryControl {{\n\ttodo!()\n}}\n"
			)
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		"unexcepted exec.rs\tprod\tdistributed/fragment.rs\tcrate::distributed::fragment::CoreBoundaryControl",
	);
	assert_fails(
		"a listed statement moved into an inline module",
		edited("binder.rs", &|text| {
			text.replacen(
				&format!("{evidence}\n"),
				&format!("mod core_boundary_control {{\n{evidence}\n}}\n"),
				1,
			)
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		&format!("stale binder.rs\t{evidence}"),
	);
	assert_fails(
		"a listed statement gated by #[cfg]",
		edited("binder.rs", &|text| {
			text.replacen(
				&format!("{evidence}\n"),
				&format!("#[cfg(feature = \"core_boundary_control\")]\n{evidence}\n"),
				1,
			)
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		"unexcepted binder.rs\tprod\twendelon_evidence_store.rs\tcrate::wendelon_evidence_store::DurableEvidenceBinding",
	);
	let mut with_added = rows.clone();
	with_added.push(("exec.rs".to_owned(), added.to_owned()));
	assert_fails(
		"a statement added to the source and to the list together",
		edited("exec.rs", &|text| format!("{added}\n{text}")),
		&with_added,
		&ADAPTER_FILES,
		"facade",
		&format!("over ceiling exec.rs\t{added}"),
	);
	let mut with_twice = rows.clone();
	with_twice.push(("binder.rs".to_owned(), evidence.to_owned()));
	assert_fails(
		"a listed statement duplicated in the source and in the list",
		edited("binder.rs", &|text| {
			text.replacen(
				&format!("{evidence}\n"),
				&format!("{evidence}\n{evidence}\n"),
				1,
			)
		}),
		&with_twice,
		&ADAPTER_FILES,
		"facade",
		&format!("over ceiling binder.rs\t{evidence}"),
	);
	assert_fails(
		"a listed statement deleted from its source leaves its row stale",
		edited("binder.rs", &|text| {
			text.replacen(&format!("{evidence}\n"), "", 1)
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		&format!("stale binder.rs\t{evidence}"),
	);
	assert_fails(
		"the facade module through a grouped alias",
		edited("exec.rs", &|text| {
			format!("use crate::error::{{distributed as core_boundary_control}};\n{text}")
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		"unexcepted exec.rs\tprod\terror/distributed.rs\tcrate::error::distributed",
	);
	assert_fails(
		"the facade module through self:: in error.rs",
		edited("error.rs", &|text| {
			format!(
				"{text}\nfn core_boundary_control(_: self::distributed::CoreBoundaryControl) {{}}\n"
			)
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		"unexcepted error.rs\tprod\terror/distributed.rs\tself::distributed::CoreBoundaryControl",
	);
	for (name, mount, finding) in [
		(
			"a core #[path] mount of a non-core file",
			"#[path = \"coordinator.rs\"]\nmod core_boundary_control;",
			"mod core_boundary_control -> coordinator.rs",
		),
		(
			"a core #[path] mount outside the source tree",
			"#[path = \"../tests/support/wait_events.rs\"]\nmod core_boundary_control;",
			"mod core_boundary_control -> <out of tree>",
		),
		(
			"a core mod with no file",
			"mod core_boundary_control;",
			"mod core_boundary_control -> <unresolved>",
		),
	] {
		assert_fails(
			name,
			edited("exec.rs", &|text| format!("{text}\n{mount}\n")),
			&rows,
			&ADAPTER_FILES,
			"mounts",
			finding,
		);
	}
	// ADR 0764's pin, retired into the name rule.
	assert_fails(
		"WendelonCatalog through the catalog facade",
		edited("binder/tests.rs", &|text| {
			format!("use crate::catalog::WendelonCatalog;\n{text}")
		}),
		&rows,
		&ADAPTER_FILES,
		"names",
		"binder/tests.rs:1: item WendelonCatalog",
	);
	assert_fails(
		"the facade module as a bare path root in error.rs",
		edited("error.rs", &|text| {
			format!("{text}\nfn core_boundary_control(_: distributed::RuntimeError) {{}}\n")
		}),
		&rows,
		&ADAPTER_FILES,
		"names",
		"module distributed as a path root",
	);
	assert_fails(
		"the facade module through its facade path",
		edited("exec.rs", &|text| {
			format!(
				"{text}\nuse crate::error;\nfn core_boundary_control(_: error::distributed::TaskFailureKind) {{}}\n"
			)
		}),
		&rows,
		&ADAPTER_FILES,
		"names",
		": error::distributed",
	);
	assert_fails(
		"a facade item named in a core body",
		edited("exec.rs", &|text| {
			format!("{text}\nfn core_boundary_control() -> Option<QueryError> {{\n\tNone\n}}\n")
		}),
		&rows,
		&ADAPTER_FILES,
		"names",
		"item QueryError",
	);
	// Plan r2 (Codex 47636, Gemini 47644): attributes attached across blank lines, comments and
	// lines of a multi-line attribute; path forms that cannot be read fail closed; pub(in …); the
	// virtual fixture_file.rs; include!.
	let execution = "#[path = \"ir/execution.rs\"]\npub mod execution;\n";
	assert_eq!(real["ir.rs"].matches(execution).count(), 1);
	let ir_mount = |attributes: &str| {
		edited("ir.rs", &|text| {
			text.replacen(execution, &format!("{attributes}pub mod execution;\n"), 1)
		})
	};
	assert_fails(
		"a multi-line #[cfg] before a listed statement",
		edited("binder.rs", &|text| {
			text.replacen(
				&format!("{evidence}\n"),
				&format!("#[cfg(\n\tfeature = \"core_boundary_control\"\n)]\n{evidence}\n"),
				1,
			)
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		"unexcepted binder.rs\tprod\twendelon_evidence_store.rs\tcrate::wendelon_evidence_store::DurableEvidenceBinding",
	);
	assert_fails(
		"a pub(in) use crossing",
		edited("exec.rs", &|text| {
			format!("pub(in crate::exec) use crate::{{coordinator::CoreBoundaryControl}};\n{text}")
		}),
		&rows,
		&ADAPTER_FILES,
		"facade",
		"unexcepted exec.rs\tprod\tcoordinator.rs\tcrate::coordinator::CoreBoundaryControl",
	);
	for (name, attributes, finding) in [
		(
			"a #[path] separated from its mod by a blank line",
			"#[path = \"query_error.rs\"]\n\n",
			"mod execution -> query_error.rs",
		),
		(
			"a #[path] separated from its mod by a comment line",
			"#[path = \"query_error.rs\"]\n// core_boundary_control\n",
			"mod execution -> query_error.rs",
		),
		(
			"a multi-line #[path]",
			"#[path =\n\t\"query_error.rs\"\n]\n",
			"mod execution -> query_error.rs",
		),
		(
			"a #[path] before a multi-line #[cfg]",
			"#[path = \"query_error.rs\"]\n#[cfg(\n\tall()\n)]\n",
			"mod execution -> query_error.rs",
		),
		(
			"a raw-string #[path]",
			"#[path = r\"query_error.rs\"]\n",
			"mod execution -> <unparsed path attribute>",
		),
		(
			"a conditional #[path]",
			"#[cfg_attr(test, path = \"query_error.rs\")]\n",
			"mod execution -> <unparsed path attribute>",
		),
	] {
		assert_fails(
			name,
			ir_mount(attributes),
			&rows,
			&ADAPTER_FILES,
			"mounts",
			finding,
		);
	}
	for (name, file, appended, finding) in [
		(
			"a pub(in) mod with a #[path]",
			"exec.rs",
			"\n#[path = \"coordinator.rs\"]\npub(in crate::exec) mod pub_in_control;\n",
			"mod pub_in_control -> coordinator.rs",
		),
		(
			"a mod split across lines",
			"exec.rs",
			"\nmod\ncore_boundary_control;\n",
			"unrecognised mod",
		),
		(
			"a mod in the virtual fixture_file.rs",
			"fixture_file.rs",
			"\n#[path = \"../../src/coordinator.rs\"]\nmod adapter;\n",
			"mod adapter in the virtual fixture_file.rs",
		),
		(
			"a core #[path] to the virtual fixture_file.rs",
			"ir.rs",
			"\n#[path = \"fixture_file.rs\"]\nmod fixture_file_control;\n",
			"mod fixture_file_control -> <unresolved>",
		),
		(
			"a #[path] mount inside an inline module",
			"exec.rs",
			"\nmod inline_control {\n\t#[path = \"exec/join.rs\"]\n\tmod nested;\n}\n",
			"mod nested -> <path in an inline module>",
		),
		(
			"a #[path] mount inside an inline module with a same-line attribute",
			"exec.rs",
			"\n#[allow(dead_code)] mod inline_control {\n\t#[path = \"exec/join.rs\"]\n\tmod nested;\n}\n",
			"mod nested -> <path in an inline module>",
		),
		(
			"include! in a core file",
			"exec.rs",
			"\ninclude!(\"coordinator.rs\");\n",
			"include!",
		),
	] {
		assert_fails(
			name,
			edited(file, &|text| format!("{text}{appended}")),
			&rows,
			&ADAPTER_FILES,
			"mounts",
			finding,
		);
	}
	assert_eq!(real["exec.rs"].matches("\nmod join;\n").count(), 1);
	for (name, inline) in [
		(
			"a #[path] on an inline module",
			"\n#[path = \"server\"]\nmod join {\n\tmod spill;\n}\n",
		),
		(
			"a cfg_attr path on an inline module",
			"\n#[cfg_attr(all(), path = \"server\")]\nmod join {\n\tmod spill;\n}\n",
		),
	] {
		assert_fails(
			name,
			edited("exec.rs", &|text| text.replacen("\nmod join;\n", inline, 1)),
			&rows,
			&ADAPTER_FILES,
			"mounts",
			"mod join { with a path attribute",
		);
	}
	let mut unclassified = real.clone();
	unclassified.insert("core_boundary_control.rs".to_owned(), "\n".to_owned());
	assert_fails(
		"an unclassified source file",
		unclassified,
		&rows,
		&ADAPTER_FILES,
		"classes",
		"neither core_boundary_control.rs",
	);
	let mut without_quic = real.clone();
	without_quic.remove("quic.rs");
	assert_fails(
		"an adapter file that does not exist",
		without_quic,
		&rows,
		&ADAPTER_FILES,
		"classes",
		"missing quic.rs",
	);
	let mut both = ADAPTER_FILES.to_vec();
	both.push("exec.rs");
	assert_fails(
		"a file in both classes",
		real.clone(),
		&rows,
		&both,
		"classes",
		"both exec.rs",
	);
	assert_eq!(
		findings(
			edited("exec.rs", &|text| {
				format!(
					"{text}\n// WendelonCatalog crate::coordinator::X\nconst _CORE_BOUNDARY_CONTROL: &str = \"QueryError error::distributed\";\n"
				)
			}),
			&rows,
			&ADAPTER_FILES
		)
		.failing(),
		Vec::<&str>::new(),
		"names in comments and literals name nothing"
	);
	assert_eq!(
		findings(
			ir_mount("#[path = \"ir/execution.rs\"]\n\n"),
			&rows,
			&ADAPTER_FILES
		)
		.failing(),
		Vec::<&str>::new(),
		"a blank line between a #[path] and its mod keeps the core target"
	);
	let shrunk_row = FACADE_CEILING
		.iter()
		.filter(|(file, statement)| *file == "error.rs" && statement.contains("distributed::{"))
		.collect::<Vec<_>>();
	assert_eq!(shrunk_row.len(), 1);
	let error = &real["error.rs"];
	let start = error
		.find("pub use crate::query_error::distributed::{")
		.expect("the distributed facade statement");
	let end = start + error[start..].find(';').expect("its end") + 2;
	let mut shrunk = real.clone();
	shrunk.insert(
		"error.rs".to_owned(),
		format!("{}{}", &error[..start], &error[end..]),
	);
	let shrunk_rows = rows
		.iter()
		.filter(|(file, statement)| {
			!(file.as_str() == shrunk_row[0].0 && statement.as_str() == shrunk_row[0].1)
		})
		.cloned()
		.collect::<Vec<_>>();
	assert_eq!(
		findings(shrunk, &shrunk_rows, &ADAPTER_FILES).failing(),
		Vec::<&str>::new(),
		"the facade shrunk by error.rs's distributed::{{...}} statement passes"
	);
}

/// ADR 0766 D6: CTAS reaches MockCatalog's extension slot only through `with_extension_mut` and
/// `with_extension`. The slot is crate-visible so catalog.rs reaches it in adapter_access.rs; at S4-B
/// toron-core's visibility hides it from the adapter, and until then this guard does.
#[test]
pub(crate) fn ctas_reaches_the_extension_slot_only_through_its_accessors() {
	let ctas = std::fs::read_to_string(manifest_dir().join("src/ctas_catalog.rs"))
		.expect("read the CTAS catalog source");
	assert!(
		!ctas.contains(".extension"),
		"ctas_catalog.rs reads MockCatalog's extension slot only through its accessors"
	);
}

/// ADR 0760: the fixture support's `use` declarations name only std and its own module; a
/// third-party import (which the core denylist alone would pass) is reported.
#[test]
pub(crate) fn fixture_support_uses_only_std() {
	let files = toron_source_tree();
	assert_eq!(
		foreign_uses(&files["fixture_file.rs"]),
		Vec::<String>::new()
	);
	let with_arrow = format!("use arrow::array::ArrayRef;\n{}", files["fixture_file.rs"]);
	assert_eq!(
		foreign_uses(&with_arrow),
		vec!["arrow::array::ArrayRef".to_owned()]
	);
}

#[test]
pub(crate) fn error_classification_lives_in_core_error_module() {
	let error =
		std::fs::read_to_string(manifest_dir().join("src/error.rs")).expect("read error source");
	let audit =
		std::fs::read_to_string(manifest_dir().join("src/audit.rs")).expect("read audit source");
	// ADR 0763: the query classifiers moved with QueryError to the adapter's query_error.rs; the
	// seven that classify core errors stay in error.rs, crate-visible for query_error.rs.
	let query_error = std::fs::read_to_string(manifest_dir().join("src/query_error.rs"))
		.expect("read query error source");
	for name in [
		"execution_error_class",
		"storage_error_class",
		"binding_error_class",
		"catalog_error_class",
		"frontend_error_class",
		"wire_error_class",
		"spill_error_class",
	] {
		let definition = format!("fn {name}(");
		assert_eq!(
			error.matches(&format!("pub(crate) fn {name}(")).count(),
			1,
			"error.rs defines {name} once, crate-visible"
		);
		assert_eq!(
			error.matches(&definition).count(),
			1,
			"error.rs defines {name} once"
		);
		assert!(
			!query_error.contains(&definition),
			"query_error.rs defines {name}"
		);
		assert!(!audit.contains(&definition), "audit.rs defines {name}");
	}
	for name in [
		"worker_task_error_class",
		"runtime_error_class",
		"task_failure_error_class",
	] {
		let definition = format!("fn {name}(");
		assert_eq!(
			query_error.matches(&definition).count(),
			1,
			"query_error.rs defines {name} once"
		);
		assert!(!error.contains(&definition), "error.rs defines {name}");
		assert!(!audit.contains(&definition), "audit.rs defines {name}");
	}
	let error_imports = audit
		.lines()
		.filter(|line| line.contains("crate::error"))
		.collect::<Vec<_>>();
	assert_eq!(
		error_imports,
		["pub use crate::error::{task_failure_error_class, worker_task_error_class};"]
	);
}
