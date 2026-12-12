//! The toron-core boundary as a ratchet. Every path that leaves a core-assigned file for a
//! non-core file, or for a crate the core denylist bars, is listed in
//! core_boundary_crossings.tsv; the guard fails on an unlisted crossing and on a listed one
//! that no longer occurs, so the list only shrinks until the core files import only core.
//!
//! The rule matches the packet's independent scanner (core_crossings.py) line for line: a
//! crossing is a `crate::`, `super::` or `self::` path that resolves to a non-core file, or a
//! path rooted at a denylisted crate, in a `use` tree or inline, with comments stripped. It is
//! `test` inside a `#[cfg(test)]` item or module, or in a file a `#[cfg(test)] mod name;`
//! declares; a test row never matches a production occurrence.

use std::collections::{BTreeMap, BTreeSet};

use super::support::*;

const CORE_DIRS: [&str; 4] = ["ir/", "binder/", "sql_planner/", "exec/"];
const CORE_FILES: [&str; 26] = [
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
const CROSSINGS_LIST: &str = "tests/architecture/core_boundary_crossings.tsv";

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

/// Where the rest of a declaration may start after an optional `pub` or `pub(word)` and its
/// whitespace: with the visibility first, then without it.
fn after_optional_pub(bytes: &[u8], at: usize) -> Vec<usize> {
	let mut starts = Vec::new();
	if bytes[at..].starts_with(b"pub") {
		let mut cursor = at + 3;
		if bytes.get(cursor) == Some(&b'(') {
			let word = bytes[cursor + 1..]
				.iter()
				.take_while(|byte| byte.is_ascii_lowercase())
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
	let bytes = stripped.as_bytes();
	for start in after_optional_pub(bytes, 0) {
		if !bytes[start..].starts_with(b"mod")
			|| !bytes.get(start + 3).is_some_and(|b| is_space(*b))
		{
			continue;
		}
		let name_at = skip_spaces(bytes, start + 3);
		let len = ident_len(bytes, name_at);
		if len > 0 && bytes.get(skip_spaces(bytes, name_at + len)) == Some(&b'{') {
			return Some(stripped[name_at..name_at + len].to_owned());
		}
	}
	None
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
	tree.trim_start_matches(':').to_owned()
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
	if tree.is_empty() {
		return Vec::new();
	}
	if tree.starts_with('{') {
		return split_top(tree.get(1..tree.len().saturating_sub(1)).unwrap_or(""))
			.iter()
			.flat_map(|part| expand_use(prefix, part))
			.collect();
	}
	if let Some(split) = tree.find("::{") {
		let mut longer = prefix.to_vec();
		longer.extend(tree[..split].split("::").map(str::to_owned));
		return expand_use(&longer, &format!("{{{}", &tree[split + 3..]));
	}
	let mut leaf = tree;
	if let Some(alias) = leaf.rfind(" as ") {
		let name = &leaf[alias + 4..];
		if ident_len(name.as_bytes(), 0) == name.len() && !name.is_empty() {
			leaf = &leaf[..alias];
		}
	}
	let mut segments = prefix.to_vec();
	segments.extend(leaf.trim().split("::").map(str::to_owned));
	vec![segments]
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

	fn resolve(&self, segments: &[String], here: &[String]) -> Option<String> {
		let root = segments[0].as_str();
		let (module, rest): (Vec<String>, &[String]) = match root {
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
			_ if FORBIDDEN_EXTERNAL.contains(&root) => return Some(format!("extern:{root}")),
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
					best = Some(file);
				}
			}
		}
		best.filter(|file| !is_core(file))
	}

	fn scan_file(&self, rel: &str, text: &str) -> Vec<Crossing> {
		let clean = strip_comments(text);
		let file_test = self.test_files.contains(rel);
		let file_module = module_of(rel);

		let mut context = Vec::new();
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
			let inline = frames
				.iter()
				.filter_map(|frame| frame.0.clone())
				.collect::<Vec<_>>();
			context.push((inline, inside_test || pending_test));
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

		let line_of = |at: usize| clean[..at].matches('\n').count();
		let mut found = Vec::new();
		let mut record = |segments: Vec<String>, at: usize| {
			let (inline, is_test) = &context[line_of(at)];
			let here = file_module
				.iter()
				.chain(inline)
				.cloned()
				.collect::<Vec<_>>();
			if let Some(target) = self.resolve(&segments, &here) {
				found.push(Crossing {
					file: rel.to_owned(),
					kind: if *is_test { "test" } else { "prod" },
					target,
					path: segments.join("::"),
				});
			}
		};

		let statements = use_statements(&clean);
		for (start, _, tree) in &statements {
			for segments in expand_use(&[], &normalize_tree(tree)) {
				record(segments, *start);
			}
		}
		let bytes = clean.as_bytes();
		let mut at = 0;
		while at < bytes.len() {
			let boundary = at == 0 || !(is_ident_byte(bytes[at - 1]) || bytes[at - 1] == b':');
			let in_use = statements
				.iter()
				.any(|(start, end, _)| *start <= at && at < *end);
			let mut matched = None;
			if boundary {
				for root in PATH_ROOTS {
					if !bytes[at..].starts_with(root.as_bytes()) {
						continue;
					}
					let mut cursor = at + root.len();
					let mut segments = vec![root.to_owned()];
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
					if !in_use {
						record(segments, at);
					}
					at = end;
				}
				None => at += 1,
			}
		}
		found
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

fn listed_crossings() -> BTreeSet<Crossing> {
	let list = std::fs::read_to_string(manifest_dir().join(CROSSINGS_LIST))
		.expect("read the core boundary crossing list");
	list.lines()
		.filter(|line| !line.is_empty())
		.map(|line| {
			let fields = line.split('\t').collect::<Vec<_>>();
			assert_eq!(fields.len(), 4, "malformed crossing row: {line}");
			let kind = match fields[1] {
				"prod" => "prod",
				"test" => "test",
				other => panic!("crossing kind must be prod or test, got {other}: {line}"),
			};
			Crossing {
				file: fields[0].to_owned(),
				kind,
				target: fields[2].to_owned(),
				path: fields[3].to_owned(),
			}
		})
		.collect()
}

fn rows(crossings: &BTreeSet<&Crossing>) -> String {
	crossings
		.iter()
		.map(|crossing| crossing.row())
		.collect::<Vec<_>>()
		.join("\n")
}

#[test]
pub(crate) fn core_files_import_only_core() {
	let found = Tree::new(toron_source_tree()).scan();
	let listed = listed_crossings();
	let unlisted = found.difference(&listed).collect::<BTreeSet<_>>();
	let stale = listed.difference(&found).collect::<BTreeSet<_>>();
	assert!(
		unlisted.is_empty(),
		"core files gained crossings that {CROSSINGS_LIST} does not list:\n{}",
		rows(&unlisted)
	);
	assert!(
		stale.is_empty(),
		"{CROSSINGS_LIST} lists crossings that no longer occur; remove them:\n{}",
		rows(&stale)
	);
}

#[test]
pub(crate) fn core_boundary_guard_catches_each_control() {
	let real = toron_source_tree();
	let base = Tree::new(real.clone()).scan();
	let listed = listed_crossings();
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

	// A listed crossing deleted from its source leaves the list stale.
	let prod_row = listed
		.iter()
		.find(|row| row.kind == "prod" && real[&row.file].contains(&row.path))
		.expect("a listed production crossing written in full");
	let without = altered(&prod_row.file, &|text| {
		text.replace(&prod_row.path, "core_boundary_control_removed")
	});
	assert!(
		!without.contains(prod_row) && listed.difference(&without).any(|row| row == prod_row),
		"a deleted crossing must leave its listed row stale: {}",
		prod_row.row()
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

/// ADR 0764: the binder's tests build their catalogs with MockCatalog, not with the adapter's
/// WendelonCatalog through catalog.rs's re-export, an edge the crossing scan does not see.
/// F1 (ADR 0765) subsumes this with its facade-use rule.
#[test]
pub(crate) fn binder_tests_name_no_adapter_catalog() {
	let names_adapter_catalog = |text: &str| text.contains("WendelonCatalog");
	let binder_tests = std::fs::read_to_string(manifest_dir().join("src/binder/tests.rs"))
		.expect("read binder test source");
	assert!(
		!names_adapter_catalog(&binder_tests),
		"src/binder/tests.rs names WendelonCatalog"
	);
	let control = format!("use crate::catalog::WendelonCatalog;\n{binder_tests}");
	assert!(
		names_adapter_catalog(&control),
		"control not caught: a WendelonCatalog import"
	);
}
